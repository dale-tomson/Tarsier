package alert

import (
	"context"
	"database/sql"
	"sync"
	"sync/atomic"
)

// DefaultSourceCacheCap is the fixed upper bound for cached source ID lookups.
const DefaultSourceCacheCap = 1024

// CachedSourceResolver resolves source IDs against config.db with a bounded,
// hit-only FIFO cache. Misses and query errors are never cached so newly
// registered sources resolve on subsequent calls.
type CachedSourceResolver struct {
	ctx      context.Context
	ro       *sql.DB
	capLimit int

	mu      sync.RWMutex
	entries map[string]string
	ring    []string
	head    int
	gen     uint64

	queries atomic.Uint64
}

// NewCachedSourceResolver initializes a hit-only CachedSourceResolver bounded to capLimit entries.
func NewCachedSourceResolver(ctx context.Context, ro *sql.DB, capLimit int) *CachedSourceResolver {
	if ctx == nil {
		ctx = context.Background()
	}
	if capLimit <= 0 {
		capLimit = DefaultSourceCacheCap
	}
	return &CachedSourceResolver{
		ctx:      ctx,
		ro:       ro,
		capLimit: capLimit,
		entries:  make(map[string]string),
	}
}

// ResolveSource returns the formatted source name ("kind:name") for sourceID,
// using the cached hit when present or querying config.db on a miss.
// On sql.ErrNoRows or any query error, it returns sourceID without caching.
func (r *CachedSourceResolver) ResolveSource(sourceID string) string {
	r.mu.RLock()
	if val, ok := r.entries[sourceID]; ok {
		r.mu.RUnlock()
		return val
	}
	gen := r.gen
	r.mu.RUnlock()

	if r.ro == nil {
		return sourceID
	}

	r.queries.Add(1)
	var kind, name string
	err := r.ro.QueryRowContext(r.ctx,
		"SELECT kind, name FROM source WHERE id = ? OR name = ? LIMIT 1", sourceID, sourceID).
		Scan(&kind, &name)
	if err != nil {
		return sourceID
	}

	resolved := formatSourceName(kind, name)

	r.mu.Lock()
	// Discard stale insert if Reset() ran while the query was in flight.
	if r.gen != gen {
		r.mu.Unlock()
		return resolved
	}
	if existing, ok := r.entries[sourceID]; ok {
		r.mu.Unlock()
		return existing
	}
	if len(r.ring) >= r.capLimit {
		oldest := r.ring[r.head]
		delete(r.entries, oldest)
		r.ring[r.head] = ""
		r.ring[r.head] = sourceID
		r.head = (r.head + 1) % r.capLimit
	} else {
		r.ring = append(r.ring, sourceID)
	}
	r.entries[sourceID] = resolved
	r.mu.Unlock()

	return resolved
}

// Reset clears all cached entries and resets FIFO ring tracking.
func (r *CachedSourceResolver) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.gen++
	clear(r.entries)
	clear(r.ring)
	r.ring = r.ring[:0]
	r.head = 0
}

// Len returns the current number of cached entries.
func (r *CachedSourceResolver) Len() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.entries)
}

// QueryCount returns the total number of SQL lookups executed on cache misses.
func (r *CachedSourceResolver) QueryCount() uint64 {
	return r.queries.Load()
}

func formatSourceName(kind, name string) string {
	if kind == "container" {
		return "container:" + name
	}
	return kind + ":" + name
}
