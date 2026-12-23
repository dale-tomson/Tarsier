package ingest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"github.com/dale-tomson/Tarsier/internal/db"
)

func TestDictSourceCap(t *testing.T) {
	d := newDict(3, 2, 2)
	var ids []int64
	for i := 0; i < 3; i++ {
		id, err := d.InternSource(fmt.Sprintf("src-%d", i))
		if err != nil {
			t.Fatalf("InternSource(src-%d) error: %v", i, err)
		}
		if id != int64(i+1) {
			t.Fatalf("InternSource(src-%d) = %d, want %d", i, id, i+1)
		}
		ids = append(ids, id)
	}
	if _, err := d.InternSource("src-overflow"); !errors.Is(err, ErrSourceLimit) {
		t.Fatalf("overflow error = %v, want ErrSourceLimit", err)
	}
	if id, err := d.InternSource("src-0"); err != nil || id != ids[0] {
		t.Fatalf("existing source after cap = (%d, %v), want (%d, nil)", id, err, ids[0])
	}
	if len(d.Pending()) != 3 {
		t.Fatalf("pending entries = %d, want 3", len(d.Pending()))
	}
}

func TestDictRouteCapAndOverflow(t *testing.T) {
	d := newDict(10, 3, 10)
	src, err := d.InternSource("checkout")
	if err != nil {
		t.Fatal(err)
	}
	otherSrc, err := d.InternSource("billing")
	if err != nil {
		t.Fatal(err)
	}

	r1 := d.InternRoute(src, []byte("/orders"))
	r2 := d.InternRoute(src, []byte("/cart"))
	if r1 == r2 {
		t.Fatalf("distinct routes share id %d", r1)
	}

	// Cap of 3 reserves one slot for the overflow route.
	overflow := d.InternRoute(src, []byte("/payments"))
	if got := d.InternRoute(src, []byte("/refunds")); got != overflow {
		t.Fatalf("overflow route id = %d, want %d", got, overflow)
	}
	if got := d.InternRoute(src, []byte(overflowRoute)); got != overflow {
		t.Fatalf("literal other id = %d, want %d", got, overflow)
	}
	if got := d.InternRoute(src, []byte("/orders")); got != r1 {
		t.Fatalf("existing route id = %d, want %d", got, r1)
	}
	if len(d.routes[src]) != 3 {
		t.Fatalf("route map size = %d, want 3", len(d.routes[src]))
	}

	// Routes are scoped per source.
	if got := d.InternRoute(otherSrc, []byte("/orders")); got == r1 {
		t.Fatalf("route id %d shared across sources", got)
	}
	if len(d.routes[otherSrc]) != 1 {
		t.Fatalf("other source route map size = %d, want 1", len(d.routes[otherSrc]))
	}

	var foundOverflow bool
	for _, e := range d.Pending() {
		if e.Kind == KindRoute && e.SourceID == src && e.Value == overflowRoute {
			foundOverflow = true
			if e.ID != overflow {
				t.Fatalf("pending overflow id = %d, want %d", e.ID, overflow)
			}
		}
	}
	if !foundOverflow {
		t.Fatalf("pending entries missing overflow route")
	}
}

func TestDictUALabelCapAndOverflow(t *testing.T) {
	d := newDict(10, 10, 3)
	l1 := d.InternUALabel([]byte("browser:chrome:120"))
	l2 := d.InternUALabel([]byte("cli:curl:8.5"))
	if l1 == l2 {
		t.Fatalf("distinct labels share id %d", l1)
	}

	// Cap of 3 reserves one slot for the overflow label.
	overflow := d.InternUALabel([]byte("bot:googlebot"))
	if got := d.InternUALabel([]byte("mobile:android:pixel")); got != overflow {
		t.Fatalf("overflow label id = %d, want %d", got, overflow)
	}
	if got := d.InternUALabel([]byte(overflowUALabel)); got != overflow {
		t.Fatalf("literal overflow label id = %d, want %d", got, overflow)
	}
	if got := d.InternUALabel([]byte("browser:chrome:120")); got != l1 {
		t.Fatalf("existing label id = %d, want %d", got, l1)
	}
	if len(d.uaLabels) != 3 {
		t.Fatalf("label map size = %d, want 3", len(d.uaLabels))
	}
}

func TestDictStableAcrossRestart(t *testing.T) {
	ctx := context.Background()
	store, err := db.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	}()

	d, err := LoadDict(ctx, store.Metrics.RO, 10)
	if err != nil {
		t.Fatal(err)
	}

	srcID, err := d.InternSource("checkout")
	if err != nil {
		t.Fatal(err)
	}
	routeA := d.InternRoute(srcID, []byte("/users/:id"))
	label := d.InternUALabel([]byte("browser:chrome:120"))
	src2, err := d.InternSource("billing")
	if err != nil {
		t.Fatal(err)
	}
	routeB := d.InternRoute(src2, []byte("/users/:id"))

	if err := store.Metrics.ExecWrite(ctx, func(ctx context.Context, tx *sql.Tx) error {
		for _, e := range d.Pending() {
			if _, err := tx.ExecContext(ctx,
				`INSERT OR IGNORE INTO req_dict (id, kind, source_id, value) VALUES (?, ?, ?, ?);`,
				e.ID, e.Kind, e.SourceID, e.Value); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("persist pending dict: %v", err)
	}
	d.ClearPending()
	if len(d.Pending()) != 0 {
		t.Fatalf("pending entries after clear = %d, want 0", len(d.Pending()))
	}

	var count int
	if err := store.Metrics.RO.QueryRowContext(ctx, `SELECT COUNT(*) FROM req_dict;`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 5 {
		t.Fatalf("req_dict rows = %d, want 5", count)
	}

	reloaded, err := LoadDict(ctx, store.Metrics.RO, 10)
	if err != nil {
		t.Fatal(err)
	}
	if id, err := reloaded.InternSource("checkout"); err != nil || id != srcID {
		t.Fatalf("reloaded source id = (%d, %v), want (%d, nil)", id, err, srcID)
	}
	if got := reloaded.InternRoute(srcID, []byte("/users/:id")); got != routeA {
		t.Fatalf("reloaded route id = %d, want %d", got, routeA)
	}
	if got := reloaded.InternUALabel([]byte("browser:chrome:120")); got != label {
		t.Fatalf("reloaded label id = %d, want %d", got, label)
	}
	if got := reloaded.InternRoute(src2, []byte("/users/:id")); got != routeB {
		t.Fatalf("reloaded scoped route id = %d, want %d", got, routeB)
	}
	if len(reloaded.Pending()) != 0 {
		t.Fatalf("reloaded pending entries = %d, want 0", len(reloaded.Pending()))
	}

	if got := reloaded.InternRoute(srcID, []byte("/orders")); got <= routeB {
		t.Fatalf("new route id = %d, want greater than %d", got, routeB)
	}
}

func TestLoadDictEnforcesCaps(t *testing.T) {
	ctx := context.Background()
	store, err := db.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	}()

	if err := store.Metrics.ExecWrite(ctx, func(ctx context.Context, tx *sql.Tx) error {
		rows := []struct {
			id       int64
			kind     int
			sourceID int64
			value    string
		}{
			{1, KindSource, 0, "checkout"},
			{2, KindRoute, 1, "/a"},
			{3, KindRoute, 1, "/b"},
			{4, KindRoute, 1, "/c"},
		}
		for _, r := range rows {
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO req_dict (id, kind, source_id, value) VALUES (?, ?, ?, ?);`,
				r.id, r.kind, r.sourceID, r.value); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	d, err := LoadDict(ctx, store.Metrics.RO, 3)
	if err != nil {
		t.Fatal(err)
	}
	if id, err := d.InternSource("checkout"); err != nil || id != 1 {
		t.Fatalf("source id = (%d, %v), want (1, nil)", id, err)
	}
	if got := d.InternRoute(1, []byte("/a")); got != 2 {
		t.Fatalf("route /a id = %d, want 2", got)
	}
	if got := d.InternRoute(1, []byte("/b")); got != 3 {
		t.Fatalf("route /b id = %d, want 3", got)
	}
	// Loaded /c exceeded the cap, so it now maps to the reserved overflow route.
	if got := d.InternRoute(1, []byte("/c")); got != 5 {
		t.Fatalf("route /c id = %d, want 5", got)
	}
	if len(d.Pending()) != 1 || d.Pending()[0].Value != overflowRoute {
		t.Fatalf("pending = %+v, want one overflow route", d.Pending())
	}
}
