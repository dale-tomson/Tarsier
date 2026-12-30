package alert

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dale-tomson/Tarsier/internal/config"
	"github.com/dale-tomson/Tarsier/internal/db"
)

// Notification represents an alert delivery payload for outbound notifiers.
type Notification struct {
	EventID  int64 // Optional alert_event.id for updating notify_status in config.db
	Rule     string
	Target   string
	Severity string // "info" | "warning" | "critical"
	State    string // "firing" | "resolved"
	Summary  string
	Details  map[string]string
	At       time.Time
}

// Notifier defines the common interface for notification delivery targets.
type Notifier interface {
	Name() string
	Send(ctx context.Context, n Notification) error
}

// PermanentError indicates a non-retryable error (e.g. bad credentials, 401/403/404).
type PermanentError struct {
	Err error
}

func (p PermanentError) Error() string {
	return p.Err.Error()
}

func (p PermanentError) Unwrap() error {
	return p.Err
}

// RateLimitError indicates an HTTP 429 or provider rate limit with a suggested delay.
type RateLimitError struct {
	RetryAfter time.Duration
	Err        error
}

func (r RateLimitError) Error() string {
	return fmt.Sprintf("rate limited (retry after %v): %v", r.RetryAfter, r.Err)
}

func (r RateLimitError) Unwrap() error {
	return r.Err
}

// DispatcherOption allows customizing Dispatcher behavior (e.g. in tests).
type DispatcherOption func(*Dispatcher)

// WithRetryBackoffs overrides default retry backoff delays.
func WithRetryBackoffs(backoffs []time.Duration) DispatcherOption {
	return func(d *Dispatcher) {
		if len(backoffs) > 0 {
			d.backoffs = backoffs
		}
	}
}

// WithAttemptTimeout overrides the default per-attempt timeout (15s).
func WithAttemptTimeout(timeout time.Duration) DispatcherOption {
	return func(d *Dispatcher) {
		if timeout > 0 {
			d.attemptTimeout = timeout
		}
	}
}

// WithNotifier registers or replaces a named notifier.
func WithNotifier(name string, n Notifier) DispatcherOption {
	return func(d *Dispatcher) {
		d.customNotifiers[name] = n
	}
}

// WithJobTimeout overrides the per-job total delivery timeout (default 60s).
func WithJobTimeout(timeout time.Duration) DispatcherOption {
	return func(d *Dispatcher) {
		if timeout > 0 {
			d.jobTimeout = timeout
		}
	}
}

// WithOutboxInterval overrides the outbox retry loop interval (useful for tests).
func WithOutboxInterval(interval time.Duration) DispatcherOption {
	return func(d *Dispatcher) {
		if interval > 0 {
			d.outboxInterval = interval
		}
	}
}

type dispatchJob struct {
	notification Notification
	completion   func(channel string, err error)
}

type channelWorker struct {
	name     string
	notifier Notifier
	queue    chan dispatchJob
	dropped  atomic.Uint64
	wg       sync.WaitGroup
	ctx      context.Context
	cancel   context.CancelFunc
}

// Dispatcher manages asynchronous bounded fan-out delivery across configured channels.
type Dispatcher struct {
	channels        map[string]*channelWorker
	customNotifiers map[string]Notifier
	backoffs        []time.Duration
	attemptTimeout  time.Duration
	jobTimeout      time.Duration
	outboxInterval  time.Duration
	store           *db.Store
	inflight        map[int64]struct{}
	bgCtx           context.Context
	bgCancel        context.CancelFunc
	bgWG            sync.WaitGroup
	mu              sync.RWMutex
	closed          bool
}

// NewDispatcher initializes notifiers and per-channel worker queues from configuration.
func NewDispatcher(cfg config.NotifiersConfig, store *db.Store, opts ...DispatcherOption) (*Dispatcher, error) {
	d := &Dispatcher{
		channels:        make(map[string]*channelWorker),
		customNotifiers: make(map[string]Notifier),
		backoffs:        []time.Duration{1 * time.Second, 4 * time.Second, 15 * time.Second},
		attemptTimeout:  15 * time.Second,
		jobTimeout:      60 * time.Second,
		outboxInterval:  15 * time.Second,
		store:           store,
		inflight:        make(map[int64]struct{}),
	}
	d.bgCtx, d.bgCancel = context.WithCancel(context.Background())

	for _, opt := range opts {
		opt(d)
	}

	// Register Discord if enabled or customized
	if dn, ok := d.customNotifiers["discord"]; ok {
		d.registerChannelWorker("discord", dn)
	} else if cfg.Discord.Enabled && strings.TrimSpace(cfg.Discord.WebhookURL) != "" {
		dn := NewDiscordNotifier(cfg.Discord)
		d.registerChannelWorker("discord", dn)
	}

	// Register Email if enabled or customized
	if en, ok := d.customNotifiers["email"]; ok {
		d.registerChannelWorker("email", en)
	} else if cfg.Email.Enabled && strings.TrimSpace(cfg.Email.SMTPHost) != "" {
		en := NewSMTPNotifier(cfg.Email)
		d.registerChannelWorker("email", en)
	}

	// Register any remaining custom notifiers
	for name, n := range d.customNotifiers {
		if _, exists := d.channels[name]; !exists {
			d.registerChannelWorker(name, n)
		}
	}

	if d.store != nil && d.store.Config != nil {
		d.bgWG.Add(1)
		go d.retryLoop()
	}

	return d, nil
}

func (d *Dispatcher) registerChannelWorker(name string, n Notifier) {
	ctx, cancel := context.WithCancel(context.Background())
	worker := &channelWorker{
		name:     name,
		notifier: n,
		queue:    make(chan dispatchJob, 128),
		ctx:      ctx,
		cancel:   cancel,
	}

	worker.wg.Add(1)
	go d.runWorker(worker)
	d.channels[name] = worker
}

func (d *Dispatcher) drainWorkerWith(w *channelWorker, first *dispatchJob) {
	drainCtx, drainCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer drainCancel()
	if first != nil {
		d.deliverJob(drainCtx, w, *first)
	}
	for {
		select {
		case job, ok := <-w.queue:
			if !ok {
				return
			}
			d.deliverJob(drainCtx, w, job)
		default:
			return
		}
	}
}

func (d *Dispatcher) runWorker(w *channelWorker) {
	defer w.wg.Done()

	for {
		select {
		case <-w.ctx.Done():
			// Drain remaining jobs with a fresh bounded context so reload does not fail them.
			d.drainWorkerWith(w, nil)
			return
		case job, ok := <-w.queue:
			if !ok {
				return
			}
			if w.ctx.Err() != nil {
				d.drainWorkerWith(w, &job)
				return
			}
			d.deliverJob(w.ctx, w, job)
		}
	}
}

func (d *Dispatcher) deliverJob(parent context.Context, w *channelWorker, job dispatchJob) {
	timeout := d.jobTimeout
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	jobCtx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	err := d.sendWithRetries(jobCtx, w.notifier, job.notification)
	if job.completion != nil {
		job.completion(w.name, err)
	}
}

func (d *Dispatcher) sendWithRetries(ctx context.Context, n Notifier, notif Notification) error {
	var lastErr error
	maxAttempts := len(d.backoffs) + 1
	if maxAttempts < 1 {
		maxAttempts = 1
	}

	for attempt := 0; attempt < maxAttempts; attempt++ {
		start := time.Now()
		log.Printf("[alert] [%s] dispatching notification for rule %q (target=%s, severity=%s, state=%s) attempt %d/%d...",
			n.Name(), notif.Rule, notif.Target, notif.Severity, notif.State, attempt+1, maxAttempts)

		attemptCtx, cancel := context.WithTimeout(ctx, d.attemptTimeout)
		err := n.Send(attemptCtx, notif)
		cancel()

		if err == nil {
			log.Printf("[alert] [%s] notification successfully delivered in %v", n.Name(), time.Since(start))
			return nil
		}
		lastErr = err
		log.Printf("[alert] [%s] notification attempt %d/%d failed: %v", n.Name(), attempt+1, maxAttempts, err)

		// Permanent errors are not retried
		var permErr PermanentError
		if errors.As(err, &permErr) {
			log.Printf("[alert] [%s] permanent error encountered, aborting retries", n.Name())
			return lastErr
		}

		if attempt == maxAttempts-1 {
			break
		}

		// Calculate backoff delay
		var delay time.Duration
		var rateErr RateLimitError
		if errors.As(err, &rateErr) && rateErr.RetryAfter > 0 {
			delay = rateErr.RetryAfter
			if delay > 30*time.Second {
				delay = 30 * time.Second
			}
		} else if attempt < len(d.backoffs) {
			base := d.backoffs[attempt]
			jitter := time.Duration(rand.Int63n(int64(base / 4))) // up to 25% jitter
			delay = base + jitter
		}

		log.Printf("[alert] [%s] waiting %v before next attempt...", n.Name(), delay)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}

	return lastErr
}

// deliveryTracker aggregates multi-channel results for a Notification with EventID > 0.
type deliveryTracker struct {
	eventID int64
	store   *db.Store
	mu      sync.Mutex
	pending int
	results map[string]error
}

func (dt *deliveryTracker) onComplete(channel string, err error) {
	dt.mu.Lock()
	dt.results[channel] = err
	dt.pending--
	done := dt.pending <= 0
	dt.mu.Unlock()

	if done && dt.store != nil && dt.store.Config != nil && dt.eventID > 0 {
		status := dt.formatStatus()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_ = dt.store.Config.ExecWrite(ctx, func(ctx context.Context, tx *sql.Tx) error {
			_, execErr := tx.ExecContext(ctx,
				"UPDATE alert_event SET notify_status = ? WHERE id = ?",
				status, dt.eventID)
			return execErr
		})
	}
}

func (dt *deliveryTracker) formatStatus() string {
	dt.mu.Lock()
	defer dt.mu.Unlock()

	var sent []string
	var failed []string

	for ch, err := range dt.results {
		if err == nil {
			sent = append(sent, ch)
		} else {
			failed = append(failed, fmt.Sprintf("%s (%s)", ch, err.Error()))
		}
	}

	if len(failed) == 0 {
		return "sent: " + strings.Join(sent, ", ")
	}
	if len(sent) == 0 {
		return "failed: " + strings.Join(failed, "; ")
	}
	return fmt.Sprintf("sent: %s; failed: %s", strings.Join(sent, ", "), strings.Join(failed, "; "))
}

func (d *Dispatcher) retryLoop() {
	defer d.bgWG.Done()
	ticker := time.NewTicker(d.outboxInterval)
	defer ticker.Stop()

	d.retryOutboxOnce(true)

	for {
		select {
		case <-d.bgCtx.Done():
			return
		case <-ticker.C:
			d.retryOutboxOnce(false)
		}
	}
}

func (d *Dispatcher) retryOutboxOnce(ignoreDue bool) {
	if d.store == nil || d.store.Config == nil {
		return
	}
	rows, err := claimDueOutbox(d.bgCtx, d.store.Config, time.Now().UTC().Unix(), maxOutboxEntries, ignoreDue)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			log.Printf("[alert] failed to claim notification outbox rows: %v", err)
		}
		return
	}

	for _, row := range rows {
		var n Notification
		if err := json.Unmarshal([]byte(row.PayloadJSON), &n); err != nil {
			d.rescheduleOutboxBestEffort(row.ID, maxOutboxAttempts, row.EventID, "invalid payload: "+err.Error())
			continue
		}

		d.mu.Lock()
		if d.closed {
			d.mu.Unlock()
			return
		}
		if _, busy := d.inflight[row.ID]; busy {
			d.mu.Unlock()
			continue
		}
		w, ok := d.channels[strings.ToLower(strings.TrimSpace(row.Channel))]
		if !ok {
			d.mu.Unlock()
			d.rescheduleOutboxBestEffort(row.ID, row.Attempts+1, row.EventID, "channel not configured")
			continue
		}
		d.inflight[row.ID] = struct{}{}
		job := dispatchJob{
			notification: n,
			completion:   d.outboxCompletion(row.ID, row.EventID, row.Channel, row.Attempts, nil),
		}
		select {
		case w.queue <- job:
			d.mu.Unlock()
		default:
			delete(d.inflight, row.ID)
			w.dropped.Add(1)
			d.mu.Unlock()
			d.rescheduleOutboxBestEffort(row.ID, row.Attempts+1, row.EventID, "dropped: queue full")
		}
	}
}

func (d *Dispatcher) rescheduleOutboxBestEffort(outboxID int64, attempts int, eventID int64, errMsg string) {
	if d.store == nil || d.store.Config == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	next := time.Now().UTC().Add(outboxBackoff(attempts)).Unix()
	if err := rescheduleOutbox(ctx, d.store.Config, outboxID, attempts, next, errMsg); err != nil {
		log.Printf("[alert] failed to reschedule outbox row %d: %v", outboxID, err)
	}
}

func (d *Dispatcher) clearInflight(id int64) {
	d.mu.Lock()
	delete(d.inflight, id)
	d.mu.Unlock()
}

func (d *Dispatcher) outboxCompletion(outboxID, eventID int64, channel string, attempts int, base func(string, error)) func(string, error) {
	manageEventStatus := base == nil
	return func(ch string, err error) {
		statusEventID := int64(0)
		if manageEventStatus {
			statusEventID = eventID
		}
		d.finishOutbox(outboxID, statusEventID, ch, attempts, err)
		if base != nil {
			base(ch, err)
		}
	}
}

func (d *Dispatcher) finishOutbox(outboxID, eventID int64, channel string, attempts int, err error) {
	if outboxID <= 0 || d.store == nil || d.store.Config == nil {
		return
	}
	// Keep the row marked inflight until the outbox write completes so the retry
	// loop cannot claim it while it is still being delivered.
	defer d.clearInflight(outboxID)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err == nil {
		if dbErr := markOutboxDelivered(ctx, d.store.Config, outboxID, eventID, channel); dbErr != nil {
			log.Printf("[alert] failed to mark outbox row %d delivered: %v", outboxID, dbErr)
		}
		return
	}

	newAttempts := attempts + 1
	var permErr PermanentError
	if errors.As(err, &permErr) {
		newAttempts = maxOutboxAttempts
	}
	next := time.Now().UTC().Add(outboxBackoff(newAttempts)).Unix()
	if dbErr := rescheduleOutbox(ctx, d.store.Config, outboxID, newAttempts, next, err.Error()); dbErr != nil {
		log.Printf("[alert] failed to reschedule outbox row %d: %v", outboxID, dbErr)
	}
}

// ConfiguredChannels returns the sorted list of currently enabled notification channel names.
func (d *Dispatcher) ConfiguredChannels() []string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]string, 0, len(d.channels))
	for name := range d.channels {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// Reload dynamically reconfigures built-in notification channels from new config.
func (d *Dispatcher) Reload(cfg config.NotifiersConfig) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.closed {
		return
	}

	// Update Discord
	if _, custom := d.customNotifiers["discord"]; !custom {
		if existing, ok := d.channels["discord"]; ok {
			existing.cancel()
			delete(d.channels, "discord")
		}
		if cfg.Discord.Enabled && strings.TrimSpace(cfg.Discord.WebhookURL) != "" {
			d.registerChannelWorker("discord", NewDiscordNotifier(cfg.Discord))
		}
	}

	// Update Email
	if _, custom := d.customNotifiers["email"]; !custom {
		if existing, ok := d.channels["email"]; ok {
			existing.cancel()
			delete(d.channels, "email")
		}
		if cfg.Email.Enabled && strings.TrimSpace(cfg.Email.SMTPHost) != "" {
			d.registerChannelWorker("email", NewSMTPNotifier(cfg.Email))
		}
	}
}

// Dispatch executes non-blocking fan-out of the notification across requested channels.
func (d *Dispatcher) Dispatch(channels []string, n Notification) {
	d.mu.RLock()
	if d.closed || len(channels) == 0 {
		d.mu.RUnlock()
		return
	}
	var names []string
	seen := make(map[string]bool)
	for _, name := range channels {
		norm := strings.TrimSpace(strings.ToLower(name))
		if _, ok := d.channels[norm]; ok && !seen[norm] {
			seen[norm] = true
			names = append(names, norm)
		}
	}
	d.mu.RUnlock()

	if len(names) == 0 {
		if n.EventID > 0 && d.store != nil && d.store.Config != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = d.store.Config.ExecWrite(ctx, func(ctx context.Context, tx *sql.Tx) error {
				_, err := tx.ExecContext(ctx,
					"UPDATE alert_event SET notify_status = ? WHERE id = ?",
					"unconfigured: no enabled channels", n.EventID)
				return err
			})
		}
		return
	}

	type targetJob struct {
		name     string
		outboxID int64
	}
	// Enqueue and mark inflight under the dispatcher lock so the outbox retry
	// loop cannot claim rows that are about to be delivered by this dispatch.
	jobs := make([]targetJob, 0, len(names))
	d.mu.Lock()
	if !d.closed {
		for _, name := range names {
			var outboxID int64
			if d.store != nil && d.store.Config != nil {
				enqCtx, enqCancel := context.WithTimeout(context.Background(), 2*time.Second)
				id, err := enqueueOutbox(enqCtx, d.store.Config, n.EventID, name, n)
				enqCancel()
				if err != nil {
					log.Printf("[alert] failed to persist notification to outbox: %v", err)
				} else {
					outboxID = id
					d.inflight[id] = struct{}{}
				}
			}
			jobs = append(jobs, targetJob{name: name, outboxID: outboxID})
		}
	} else {
		for _, name := range names {
			jobs = append(jobs, targetJob{name: name})
		}
	}
	d.mu.Unlock()

	var tracker *deliveryTracker
	if n.EventID > 0 && d.store != nil {
		tracker = &deliveryTracker{
			eventID: n.EventID,
			store:   d.store,
			pending: len(jobs),
			results: make(map[string]error),
		}
	}

	for _, tj := range jobs {
		var base func(string, error)
		if tracker != nil {
			base = tracker.onComplete
		}
		job := dispatchJob{notification: n}
		if tj.outboxID > 0 {
			job.completion = d.outboxCompletion(tj.outboxID, n.EventID, tj.name, 0, base)
		} else {
			job.completion = base
		}

		d.mu.RLock()
		if d.closed {
			d.mu.RUnlock()
			if job.completion != nil {
				job.completion(tj.name, errors.New("dispatcher closed"))
			}
			continue
		}
		w, ok := d.channels[tj.name]
		if !ok {
			d.mu.RUnlock()
			if job.completion != nil {
				job.completion(tj.name, errors.New("channel not configured"))
			}
			continue
		}
		select {
		case w.queue <- job:
			d.mu.RUnlock()
		default:
			d.mu.RUnlock()
			w.dropped.Add(1)
			if job.completion != nil {
				job.completion(w.name, errors.New("dropped: queue full"))
			}
		}
	}
}

// SendTest sends an immediate test notification synchronously over the specified channel.
func (d *Dispatcher) SendTest(ctx context.Context, channel string) error {
	d.mu.RLock()
	w, ok := d.channels[strings.TrimSpace(strings.ToLower(channel))]
	d.mu.RUnlock()

	if !ok {
		return fmt.Errorf("channel %q is disabled or not configured", channel)
	}

	testNotif := Notification{
		Rule:     "Test Notification",
		Target:   "system",
		Severity: "info",
		State:    "firing",
		Summary:  "This is a test notification from Tarsier to verify connectivity and credentials.",
		Details: map[string]string{
			"channel": channel,
			"source":  "manual test",
		},
		At: time.Now().UTC(),
	}

	return w.notifier.Send(ctx, testNotif)
}

// DroppedCount returns the count of dropped notifications for a channel.
func (d *Dispatcher) DroppedCount(channel string) uint64 {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if w, ok := d.channels[channel]; ok {
		return w.dropped.Load()
	}
	return 0
}

// HasChannel returns true if the channel is registered.
func (d *Dispatcher) HasChannel(channel string) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	_, ok := d.channels[strings.TrimSpace(strings.ToLower(channel))]
	return ok
}

// Close gracefully closes all worker queues and waits for in-flight deliveries to drain.
func (d *Dispatcher) Close(ctx context.Context) error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	if d.bgCancel != nil {
		d.bgCancel()
	}

	workers := make([]*channelWorker, 0, len(d.channels))
	for _, w := range d.channels {
		workers = append(workers, w)
		close(w.queue)
	}
	d.mu.Unlock()

	done := make(chan struct{})
	go func() {
		for _, w := range workers {
			w.wg.Wait()
		}
		d.bgWG.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		for _, w := range workers {
			w.cancel()
		}
		return ctx.Err()
	}
}
