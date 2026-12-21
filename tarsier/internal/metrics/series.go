package metrics

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dale-tomson/Tarsier/internal/db"
)

var (
	// ErrMaxSeriesExceeded is returned when the series registry reaches its configured maximum capacity.
	ErrMaxSeriesExceeded = errors.New("maximum series limit exceeded")
)

// SeriesKey uniquely identifies a telemetry time series by entity and metric name.
type SeriesKey struct {
	Entity string
	Metric string
}

// SeriesRegistry provides a thread-safe in-memory cache and SQLite persistence layer for series IDs.
type SeriesRegistry struct {
	handle       *db.Handle
	mu           sync.RWMutex
	series       map[SeriesKey]int64
	lastUsed     map[SeriesKey]uint64
	useSeq       uint64
	maxSeries    int
	dropped      atomic.Uint64
	evicted      atomic.Uint64
	lastWarnUnix atomic.Int64
}

// NewSeriesRegistry constructs a SeriesRegistry backed by the given metrics database handle.
func NewSeriesRegistry(handle *db.Handle, maxSeries int) *SeriesRegistry {
	if maxSeries <= 0 {
		maxSeries = 10000
	}
	return &SeriesRegistry{
		handle:    handle,
		series:    make(map[SeriesKey]int64),
		lastUsed:  make(map[SeriesKey]uint64),
		maxSeries: maxSeries,
	}
}

// LoadSeries warms the in-memory cache at startup from the SQLite series table using the read-only connection.
func (r *SeriesRegistry) LoadSeries(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	rows, err := r.handle.RO.QueryContext(ctx, "SELECT id, entity, metric FROM series;")
	if err != nil {
		return fmt.Errorf("load series: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var id int64
		var entity, metric string
		if err := rows.Scan(&id, &entity, &metric); err != nil {
			return fmt.Errorf("scan series: %w", err)
		}
		key := SeriesKey{Entity: entity, Metric: metric}
		r.series[key] = id
		r.touchLocked(key)
	}

	return rows.Err()
}

// Lookup returns the series ID if already cached without acquiring a write lock or touching SQLite.
func (r *SeriesRegistry) Lookup(entity, metric string) (int64, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	id, ok := r.series[SeriesKey{Entity: entity, Metric: metric}]
	return id, ok
}

// GetOrCreate returns the series ID from cache or creates a new row in metrics.db inside a single-writer transaction.
func (r *SeriesRegistry) GetOrCreate(ctx context.Context, entity, metric string) (int64, error) {
	key := SeriesKey{Entity: entity, Metric: metric}

	// Fast path: RLock
	r.mu.RLock()
	if id, ok := r.series[key]; ok {
		r.mu.RUnlock()
		return id, nil
	}
	r.mu.RUnlock()

	var newID int64
	staged := make(map[SeriesKey]int64, 1)
	err := r.handle.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		var txErr error
		newID, txErr = r.GetOrCreateWithTxStaged(txCtx, tx, entity, metric, staged)
		return txErr
	})
	if err != nil {
		return 0, err
	}
	r.CommitStaged(staged)
	return newID, nil
}

// GetOrCreateWithTxStaged resolves or creates a series ID within an existing SQLite
// transaction, recording newly created IDs in staged instead of mutating the cache.
// Callers must call CommitStaged only after the transaction commits.
func (r *SeriesRegistry) GetOrCreateWithTxStaged(ctx context.Context, tx *sql.Tx, entity, metric string, staged map[SeriesKey]int64) (int64, error) {
	key := SeriesKey{Entity: entity, Metric: metric}

	// Fast path: RLock
	r.mu.RLock()
	if id, ok := r.series[key]; ok {
		r.mu.RUnlock()
		return id, nil
	}
	r.mu.RUnlock()

	if id, ok := staged[key]; ok {
		return id, nil
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if id, ok := r.series[key]; ok {
		r.touchLocked(key)
		return id, nil
	}
	if id, ok := staged[key]; ok {
		return id, nil
	}

	if len(r.series)+len(staged) >= r.maxSeries {
		if !r.evictOldestLocked() {
			r.dropped.Add(1)
			r.warnRateLimited("series registry at capacity, dropping new series")
			return 0, ErrMaxSeriesExceeded
		}
	}

	var newID int64
	query := `INSERT INTO series (entity, metric) VALUES (?, ?)
ON CONFLICT(entity, metric) DO UPDATE SET entity = excluded.entity
RETURNING id;`
	if err := tx.QueryRowContext(ctx, query, entity, metric).Scan(&newID); err != nil {
		return 0, fmt.Errorf("insert series (%s, %s): %w", entity, metric, err)
	}

	staged[key] = newID
	return newID, nil
}

// CommitStaged publishes staged series IDs into the in-memory cache after a successful commit.
func (r *SeriesRegistry) CommitStaged(staged map[SeriesKey]int64) {
	if len(staged) == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, id := range staged {
		if _, exists := r.series[key]; !exists && len(r.series) >= r.maxSeries {
			r.evictOldestLocked()
		}
		r.series[key] = id
		r.touchLocked(key)
	}
}

// touchLocked marks key as most recently used. Caller must hold r.mu.
func (r *SeriesRegistry) touchLocked(key SeriesKey) {
	r.useSeq++
	r.lastUsed[key] = r.useSeq
}

// evictOldestLocked removes the least-recently-used in-memory series. The SQLite row
// is kept so historical samples remain intact and future lookups re-resolve the same ID.
// Caller must hold r.mu.
func (r *SeriesRegistry) evictOldestLocked() bool {
	var victim SeriesKey
	var oldest uint64
	found := false
	for k := range r.series {
		used := r.lastUsed[k]
		if !found || used < oldest {
			victim, oldest, found = k, used, true
		}
	}
	if !found {
		return false
	}
	delete(r.series, victim)
	delete(r.lastUsed, victim)
	r.evicted.Add(1)
	r.warnRateLimited("series registry at capacity, evicting least-recently-used series from memory")
	return true
}

// warnRateLimited logs msg at most once per minute.
func (r *SeriesRegistry) warnRateLimited(msg string) {
	now := time.Now().Unix()
	last := r.lastWarnUnix.Load()
	if now-last < 60 || !r.lastWarnUnix.CompareAndSwap(last, now) {
		return
	}
	log.Printf("metrics: warning: %s (max_series=%d)", msg, r.maxSeries)
}

// Count returns the number of active series cached in memory.
func (r *SeriesRegistry) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.series)
}

// Dropped returns the total number of series rejected due to hitting maxSeries capacity.
func (r *SeriesRegistry) Dropped() uint64 {
	return r.dropped.Load()
}

// Evicted returns the total number of series evicted from memory due to capacity pressure.
func (r *SeriesRegistry) Evicted() uint64 {
	return r.evicted.Load()
}
