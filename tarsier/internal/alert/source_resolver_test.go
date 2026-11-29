package alert

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/db"
)

func insertTestSource(t *testing.T, store *db.Store, id int64, kind, name string) {
	t.Helper()
	_, err := store.Config.RW.Exec(
		`INSERT INTO source (id, kind, name, host_id, first_seen, last_seen) VALUES (?, ?, ?, 1, 100, 100)`,
		id, kind, name,
	)
	if err != nil {
		t.Fatalf("insert source %d (%s:%s): %v", id, kind, name, err)
	}
}

func TestCachedSourceResolver_HitCachesZeroExtraQueries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	store, err := db.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer store.Close()

	insertTestSource(t, store, 1, "container", "api")
	insertTestSource(t, store, 2, "file", "/var/log/syslog")

	resolver := NewCachedSourceResolver(ctx, store.Config.RO, DefaultSourceCacheCap)

	// First resolve queries DB once.
	if got := resolver.ResolveSource("1"); got != "container:api" {
		t.Fatalf("first resolve = %q; want %q", got, "container:api")
	}
	if got := resolver.QueryCount(); got != 1 {
		t.Fatalf("QueryCount after first resolve = %d; want 1", got)
	}

	// Delete row from DB so any uncached lookup would fail to resolve "container:api".
	if _, err := store.Config.RW.Exec(`DELETE FROM source WHERE id = 1`); err != nil {
		t.Fatalf("delete source 1: %v", err)
	}

	for i := 0; i < 10; i++ {
		if got := resolver.ResolveSource("1"); got != "container:api" {
			t.Fatalf("cached resolve #%d = %q; want %q", i, got, "container:api")
		}
	}
	if got := resolver.QueryCount(); got != 1 {
		t.Fatalf("QueryCount after 10 cached hits = %d; want 1", got)
	}

	// Non-container kind formats as kind:name.
	if got := resolver.ResolveSource("2"); got != "file:/var/log/syslog" {
		t.Fatalf("file source resolve = %q; want %q", got, "file:/var/log/syslog")
	}
	if got := resolver.ResolveSource("/var/log/syslog"); got != "file:/var/log/syslog" {
		t.Fatalf("lookup by name = %q; want %q", got, "file:/var/log/syslog")
	}
	if got := resolver.QueryCount(); got != 3 {
		t.Fatalf("QueryCount after distinct lookups = %d; want 3", got)
	}
}

func TestCachedSourceResolver_MissNotCachedResolvesLater(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	store, err := db.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer store.Close()

	resolver := NewCachedSourceResolver(ctx, store.Config.RO, DefaultSourceCacheCap)

	// Missing source falls back to sourceID and is not cached.
	if got := resolver.ResolveSource("42"); got != "42" {
		t.Fatalf("missing resolve #1 = %q; want %q", got, "42")
	}
	if resolver.Len() != 0 {
		t.Fatalf("cache Len after miss = %d; want 0", resolver.Len())
	}
	if got := resolver.ResolveSource("42"); got != "42" {
		t.Fatalf("missing resolve #2 = %q; want %q", got, "42")
	}
	if got := resolver.QueryCount(); got != 2 {
		t.Fatalf("QueryCount after 2 misses = %d; want 2 (misses must not cache)", got)
	}

	// Insert source row; subsequent resolve succeeds and caches.
	insertTestSource(t, store, 42, "container", "worker")
	if got := resolver.ResolveSource("42"); got != "container:worker" {
		t.Fatalf("resolve after insert = %q; want %q", got, "container:worker")
	}
	if resolver.Len() != 1 {
		t.Fatalf("cache Len after hit = %d; want 1", resolver.Len())
	}
	if got := resolver.QueryCount(); got != 3 {
		t.Fatalf("QueryCount = %d; want 3", got)
	}

	// Query error (cancelled context) must not cache.
	canceledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	errResolver := NewCachedSourceResolver(canceledCtx, store.Config.RO, DefaultSourceCacheCap)
	if got := errResolver.ResolveSource("42"); got != "42" {
		t.Fatalf("resolve on canceled ctx = %q; want %q", got, "42")
	}
	if errResolver.Len() != 0 {
		t.Fatalf("cache Len after query error = %d; want 0", errResolver.Len())
	}
}

func TestCachedSourceResolver_BoundedCap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	store, err := db.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer store.Close()

	defaultResolver := NewCachedSourceResolver(ctx, store.Config.RO, 0)
	if defaultResolver.capLimit != DefaultSourceCacheCap {
		t.Fatalf("default capLimit = %d; want %d", defaultResolver.capLimit, DefaultSourceCacheCap)
	}

	const capLimit = 16
	const total = capLimit + 50
	for i := 1; i <= total; i++ {
		insertTestSource(t, store, int64(i), "container", fmt.Sprintf("svc-%d", i))
	}

	resolver := NewCachedSourceResolver(ctx, store.Config.RO, capLimit)
	for i := 1; i <= total; i++ {
		id := strconv.Itoa(i)
		want := fmt.Sprintf("container:svc-%d", i)
		if got := resolver.ResolveSource(id); got != want {
			t.Fatalf("ResolveSource(%q) = %q; want %q", id, got, want)
		}
	}

	if resolver.Len() > capLimit {
		t.Fatalf("cache Len = %d; must be <= %d", resolver.Len(), capLimit)
	}
	if resolver.Len() != capLimit {
		t.Fatalf("cache Len = %d; want %d", resolver.Len(), capLimit)
	}

	// Remove all DB rows so only cached entries resolve to formatted names.
	if _, err := store.Config.RW.Exec(`DELETE FROM source`); err != nil {
		t.Fatalf("delete all sources: %v", err)
	}

	// Oldest 50 entries must have been evicted FIFO.
	for i := 1; i <= 50; i++ {
		id := strconv.Itoa(i)
		if got := resolver.ResolveSource(id); got != id {
			t.Fatalf("expected evicted id %q to fall back to %q, got %q", id, id, got)
		}
	}

	// Most recent capLimit entries must still be cached.
	queriesBeforeHits := resolver.QueryCount()
	for i := 51; i <= total; i++ {
		id := strconv.Itoa(i)
		want := fmt.Sprintf("container:svc-%d", i)
		if got := resolver.ResolveSource(id); got != want {
			t.Fatalf("expected retained id %q -> %q, got %q", id, want, got)
		}
	}
	if resolver.QueryCount() != queriesBeforeHits {
		t.Fatalf("expected 0 extra queries for retained entries, got %d", resolver.QueryCount()-queriesBeforeHits)
	}

	// Reset clears map and zeroes ring slice backing slots.
	resolver.Reset()
	if resolver.Len() != 0 {
		t.Fatalf("Len after Reset = %d; want 0", resolver.Len())
	}
	if len(resolver.ring) != 0 {
		t.Fatalf("len(ring) after Reset = %d; want 0", len(resolver.ring))
	}
	backing := resolver.ring[:cap(resolver.ring)]
	for idx, slot := range backing {
		if slot != "" {
			t.Fatalf("ring backing slot %d not zeroed after Reset: %q", idx, slot)
		}
	}
}

func TestCachedSourceResolver_ConcurrencyAndReset(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	store, err := db.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer store.Close()

	const numSources = 100
	for i := 1; i <= numSources; i++ {
		insertTestSource(t, store, int64(i), "container", fmt.Sprintf("svc-%d", i))
	}

	resolver := NewCachedSourceResolver(ctx, store.Config.RO, 32)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				idNum := ((workerID*31 + i) % (numSources + 20)) + 1
				id := strconv.Itoa(idNum)
				got := resolver.ResolveSource(id)
				if idNum <= numSources {
					want := fmt.Sprintf("container:svc-%d", idNum)
					if got != want {
						t.Errorf("ResolveSource(%q) = %q; want %q", id, got, want)
						return
					}
				} else if got != id {
					t.Errorf("ResolveSource(%q) = %q; want %q", id, got, id)
					return
				}
			}
		}(g)
	}

	for g := 0; g < 2; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				resolver.Reset()
				time.Sleep(100 * time.Microsecond)
			}
		}()
	}

	wg.Wait()

	// Update a row and verify Reset clears stale cache entry.
	if _, err := store.Config.RW.Exec(`UPDATE source SET name = 'api-v2' WHERE id = 1`); err != nil {
		t.Fatalf("update source 1: %v", err)
	}
	resolver.Reset()
	if got := resolver.ResolveSource("1"); got != "container:api-v2" {
		t.Fatalf("ResolveSource(\"1\") after Reset = %q; want %q", got, "container:api-v2")
	}
}
