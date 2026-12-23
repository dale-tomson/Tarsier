package update

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/dale-tomson/Tarsier/internal/db"
	"github.com/dale-tomson/Tarsier/internal/model"
)

const (
	kvUpdateStatus = "update_status"

	defaultAPIBaseURL = "https://api.github.com"
	maxResponseBytes  = 64 << 10
	requestTimeout    = 10 * time.Second
	firstCheckDelay   = 30 * time.Second
	manualRateLimit   = time.Minute
	maxRedirects      = 3
)

var (
	// ErrRateLimited is returned when CheckNow is called again within one minute.
	ErrRateLimited = errors.New("update check rate limited")
	// ErrDisabled is returned when the checker is not enabled.
	ErrDisabled = errors.New("update check disabled")
	// ErrInvalidVersion is returned when the running version cannot be compared.
	ErrInvalidVersion = errors.New("running version is not comparable")
	// ErrInvalidRepo is returned when the configured GitHub repo is not owner/repo.
	ErrInvalidRepo = errors.New("invalid update_check.repo")
)

// Status is the persisted result of the most recent update check.
type Status struct {
	Current         string    `json:"current"`
	Latest          string    `json:"latest"`
	URL             string    `json:"url"`
	UpdateAvailable bool      `json:"update_available"`
	CheckedAt       time.Time `json:"checked_at"`
	Error           string    `json:"error,omitempty"`
}

// Options configures a Checker.
type Options struct {
	Version  string
	Repo     string
	Interval time.Duration
	Enabled  bool
	ConfigDB *db.Handle
	Client   *http.Client
	Clock    model.Clock
}

// Checker polls the GitHub releases API and records whether a newer version exists.
// It never downloads or executes anything.
type Checker struct {
	version     semver
	current     string
	versionOK   bool
	repo        string
	apiBaseURL  string
	interval    time.Duration
	enabled     bool
	db          *db.Handle
	client      *http.Client
	clock       model.Clock
	checkMu     sync.Mutex
	mu          sync.Mutex
	status      Status
	etag        string
	lastAttempt time.Time
	lastLogErr  string
	started     bool
}

// New constructs a checker, loading any previously persisted status from config.db.
func New(ctx context.Context, opts Options) *Checker {
	clock := opts.Clock
	if clock == nil {
		clock = model.SystemClock{}
	}
	client := opts.Client
	if client == nil {
		client = &http.Client{}
	}
	interval := opts.Interval
	if interval <= 0 {
		interval = 24 * time.Hour
	}
	current := normalizeVersion(opts.Version)
	v, ok := parseSemver(opts.Version)
	c := &Checker{
		version:    v,
		current:    current,
		versionOK:  ok,
		repo:       strings.TrimSpace(opts.Repo),
		apiBaseURL: defaultAPIBaseURL,
		interval:   interval,
		enabled:    opts.Enabled,
		db:         opts.ConfigDB,
		client:     client,
		clock:      clock,
	}
	c.status.Current = current
	c.load(ctx)
	return c
}

func validRepo(repo string) bool {
	parts := strings.Split(repo, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return false
	}
	for _, p := range parts {
		for i := 0; i < len(p); i++ {
			ch := p[i]
			ok := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
				(ch >= '0' && ch <= '9') || ch == '-' || ch == '_' || ch == '.'
			if !ok {
				return false
			}
		}
	}
	return true
}

func validReleaseURL(u string) bool {
	return strings.HasPrefix(u, "https://github.com/") && !strings.ContainsAny(u, " \t\r\n")
}

func (c *Checker) load(ctx context.Context) {
	if c.db == nil || c.db.RO == nil {
		return
	}
	var raw string
	err := c.db.RO.QueryRowContext(ctx, "SELECT value FROM kv WHERE key = ?", kvUpdateStatus).Scan(&raw)
	if err != nil {
		return
	}
	var st Status
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		return
	}
	c.status = st
	c.status.Current = c.current
	c.status.UpdateAvailable = c.isNewerLocked(st.Latest)
}

func (c *Checker) isNewerLocked(latest string) bool {
	if !c.versionOK {
		return false
	}
	v, ok := parseSemver(latest)
	if !ok {
		return false
	}
	return compareSemver(v, c.version) > 0
}

func (c *Checker) persistLocked(ctx context.Context, st Status) {
	if c.db == nil || c.db.Writer == nil {
		return
	}
	raw, err := json.Marshal(st)
	if err != nil {
		return
	}
	err = c.db.ExecWrite(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			"INSERT INTO kv (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
			kvUpdateStatus, string(raw))
		return err
	})
	if err != nil {
		c.recordLogLocked("persist update_status: " + err.Error())
	}
}

func (c *Checker) recordLogLocked(msg string) {
	if msg == "" {
		c.lastLogErr = ""
		return
	}
	if msg == c.lastLogErr {
		return
	}
	c.lastLogErr = msg
	log.Printf("[update] %s", msg)
}

// Status returns a copy of the latest update status.
func (c *Checker) Status() Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.status
}

// Start loads saved status and starts the periodic checker goroutine when enabled.
// It is a no-op for disabled configs, "dev" builds, or unparsable versions.
func (c *Checker) Start(ctx context.Context) {
	if c.enabled && c.versionOK && validRepo(c.repo) {
		c.mu.Lock()
		if c.started {
			c.mu.Unlock()
			return
		}
		c.started = true
		c.mu.Unlock()
		go c.loop(ctx)
	}
}

func (c *Checker) loop(ctx context.Context) {
	timer := time.NewTimer(firstCheckDelay)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			c.runScheduled(ctx)
			timer.Reset(c.jitteredInterval())
		}
	}
}

func (c *Checker) jitteredInterval() time.Duration {
	extra := time.Duration(rand.Float64() * 0.10 * float64(c.interval))
	return c.interval + extra
}

func (c *Checker) runScheduled(ctx context.Context) {
	c.checkMu.Lock()
	defer c.checkMu.Unlock()
	c.runCheck(ctx)
}

func (c *Checker) readyErr() error {
	if !c.enabled {
		return ErrDisabled
	}
	if !c.versionOK {
		return ErrInvalidVersion
	}
	if !validRepo(c.repo) {
		return ErrInvalidRepo
	}
	return nil
}

// CheckNow performs an immediate check, rate-limited to once per minute.
func (c *Checker) CheckNow(ctx context.Context) (Status, error) {
	if err := c.readyErr(); err != nil {
		return c.Status(), err
	}
	c.checkMu.Lock()
	defer c.checkMu.Unlock()

	now := c.clock.Now()
	c.mu.Lock()
	if !c.lastAttempt.IsZero() && now.Sub(c.lastAttempt) < manualRateLimit {
		st := c.status
		c.mu.Unlock()
		return st, ErrRateLimited
	}
	c.lastAttempt = now
	c.mu.Unlock()

	return c.runCheck(ctx), nil
}

type releasePayload struct {
	TagName    string `json:"tag_name"`
	HTMLURL    string `json:"html_url"`
	Draft      bool   `json:"draft"`
	Prerelease bool   `json:"prerelease"`
}

func (c *Checker) runCheck(ctx context.Context) Status {
	now := c.clock.Now()
	url := c.apiBaseURL + "/repos/" + c.repo + "/releases/latest"

	reqCtx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	c.mu.Lock()
	etag := c.etag
	c.mu.Unlock()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	if err != nil {
		return c.finishError(ctx, now, "build request: "+err.Error())
	}
	req.Header.Set("User-Agent", "tarsier/"+c.current)
	req.Header.Set("Accept", "application/vnd.github+json")
	if etag != "" {
		req.Header.Set("If-None-Match", etag)
	}

	client := *c.client
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) > maxRedirects {
			return errors.New("stopped after 3 redirects")
		}
		return nil
	}
	resp, err := client.Do(req)
	if err != nil {
		return c.finishError(ctx, now, "request failed: "+err.Error())
	}
	defer resp.Body.Close()

	switch {
	case resp.StatusCode == http.StatusNotModified:
		c.mu.Lock()
		c.status.Current = c.current
		c.status.CheckedAt = now
		c.status.Error = ""
		if newETag := resp.Header.Get("ETag"); newETag != "" {
			c.etag = newETag
		}
		c.status.UpdateAvailable = c.isNewerLocked(c.status.Latest)
		st := c.status
		c.recordLogLocked("")
		c.persistLocked(ctx, st)
		c.mu.Unlock()
		return st
	case resp.StatusCode != http.StatusOK:
		return c.finishError(ctx, now, fmt.Sprintf("github api returned %d", resp.StatusCode))
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return c.finishError(ctx, now, "read response: "+err.Error())
	}
	if len(body) > maxResponseBytes {
		return c.finishError(ctx, now, "response exceeds 64 KiB")
	}

	var rel releasePayload
	if err := json.Unmarshal(body, &rel); err != nil {
		return c.finishError(ctx, now, "decode response: "+err.Error())
	}
	latest := normalizeVersion(rel.TagName)
	parsed, ok := parseSemver(rel.TagName)
	if rel.Draft || rel.Prerelease || !ok || parsed.prerelease {
		// Drafts and pre-releases are ignored; keep the previous known latest.
		c.mu.Lock()
		c.status.Current = c.current
		c.status.CheckedAt = now
		c.status.Error = ""
		c.status.UpdateAvailable = c.isNewerLocked(c.status.Latest)
		st := c.status
		c.recordLogLocked("")
		c.persistLocked(ctx, st)
		c.mu.Unlock()
		return st
	}

	releaseURL := ""
	if validReleaseURL(rel.HTMLURL) {
		releaseURL = rel.HTMLURL
	}

	c.mu.Lock()
	c.status.Current = c.current
	c.status.Latest = latest
	c.status.URL = releaseURL
	c.status.UpdateAvailable = compareSemver(parsed, c.version) > 0
	c.status.CheckedAt = now
	c.status.Error = ""
	if newETag := resp.Header.Get("ETag"); newETag != "" {
		c.etag = newETag
	}
	st := c.status
	c.recordLogLocked("")
	c.persistLocked(ctx, st)
	c.mu.Unlock()
	return st
}

func (c *Checker) finishError(ctx context.Context, now time.Time, msg string) Status {
	c.mu.Lock()
	c.status.Current = c.current
	c.status.CheckedAt = now
	c.status.Error = msg
	c.recordLogLocked(msg)
	st := c.status
	c.persistLocked(ctx, st)
	c.mu.Unlock()
	return st
}
