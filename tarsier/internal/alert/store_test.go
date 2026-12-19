package alert

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/db"
)

func TestParseEventCursor(t *testing.T) {
	tests := []struct {
		name      string
		raw       string
		wantSec   int64
		wantID    int64
		wantError bool
	}{
		{name: "empty cursor", raw: "", wantSec: 0, wantID: 0},
		{name: "legacy integer cursor", raw: "1700000000", wantSec: 1700000000, wantID: 0},
		{name: "composite keyset cursor", raw: "1700000000:42", wantSec: 1700000000, wantID: 42},
		{name: "zero timestamp", raw: "0", wantError: true},
		{name: "negative timestamp", raw: "-5", wantError: true},
		{name: "non-numeric", raw: "abc", wantError: true},
		{name: "float timestamp", raw: "1700000000.5", wantError: true},
		{name: "whitespace", raw: " 1700000000 ", wantError: true},
		{name: "missing id after colon", raw: "1700000000:", wantError: true},
		{name: "missing timestamp before colon", raw: ":42", wantError: true},
		{name: "colon only", raw: ":", wantError: true},
		{name: "composite zero id", raw: "1700000000:0", wantError: true},
		{name: "composite negative id", raw: "1700000000:-1", wantError: true},
		{name: "composite zero timestamp", raw: "0:12", wantError: true},
		{name: "composite non-numeric id", raw: "1700000000:xyz", wantError: true},
		{name: "too many colons", raw: "1700000000:42:1", wantError: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sec, id, err := ParseEventCursor(tc.raw)
			if tc.wantError {
				if err == nil {
					t.Fatalf("ParseEventCursor(%q) expected error, got sec=%d id=%d", tc.raw, sec, id)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseEventCursor(%q) unexpected error: %v", tc.raw, err)
			}
			if sec != tc.wantSec || id != tc.wantID {
				t.Fatalf("ParseEventCursor(%q) = (%d, %d), want (%d, %d)", tc.raw, sec, id, tc.wantSec, tc.wantID)
			}
		})
	}
}

func TestRuleStore_ListAlertEventsPagination(t *testing.T) {
	tmpDir := t.TempDir()
	dbStore, err := db.Open(context.Background(), tmpDir)
	if err != nil {
		t.Fatalf("db.Open failed: %v", err)
	}
	defer dbStore.Close()

	store := NewRuleStore(dbStore.Config)
	ctx := context.Background()

	const (
		olderTS = int64(1700000050)
		sameTS  = int64(1700000100)
		newerTS = int64(1700000200)
	)

	// Insert events in mixed timestamp order; 4 events share sameTS.
	seedTimestamps := []int64{olderTS, sameTS, sameTS, sameTS, sameTS, newerTS}
	seededIDs := make([]int64, 0, len(seedTimestamps))
	for i, ts := range seedTimestamps {
		id, err := store.InsertAlertEvent(ctx, AlertEvent{
			RuleID:       1,
			RuleName:     fmt.Sprintf("Rule %d", i+1),
			Target:       "host",
			Severity:     "warning",
			State:        "firing",
			Started:      ts,
			Summary:      fmt.Sprintf("event %d", i+1),
			NotifyStatus: "delivered",
			CreatedAt:    time.Unix(ts, 0).UTC(),
		})
		if err != nil {
			t.Fatalf("InsertAlertEvent[%d] failed: %v", i, err)
		}
		seededIDs = append(seededIDs, id)
	}

	// Expected full order: created_at DESC, id DESC
	// seededIDs[5] (newerTS), seededIDs[4..1] (sameTS descending), seededIDs[0] (olderTS)
	expectedOrder := []int64{
		seededIDs[5],
		seededIDs[4],
		seededIDs[3],
		seededIDs[2],
		seededIDs[1],
		seededIDs[0],
	}

	t.Run("composite cursor pages same-second events with limit 2", func(t *testing.T) {
		var collected []int64
		var cursorSec, cursorID int64

		for page := 0; page < 10; page++ {
			events, err := store.ListAlertEvents(ctx, EventFilter{
				Cursor:   cursorSec,
				CursorID: cursorID,
				Limit:    2,
			})
			if err != nil {
				t.Fatalf("page %d ListAlertEvents failed: %v", page, err)
			}
			if len(events) == 0 {
				break
			}
			for _, ev := range events {
				collected = append(collected, ev.ID)
			}
			last := events[len(events)-1]
			cursorSec = last.CreatedAt.UTC().Unix()
			cursorID = last.ID
		}

		if len(collected) != len(expectedOrder) {
			t.Fatalf("collected %d events %v, want %d events %v", len(collected), collected, len(expectedOrder), expectedOrder)
		}
		seen := make(map[int64]int)
		for i, id := range collected {
			seen[id]++
			if seen[id] > 1 {
				t.Fatalf("duplicate event ID %d in %v", id, collected)
			}
			if id != expectedOrder[i] {
				t.Fatalf("collected[%d] = %d, want %d (full=%v)", i, id, expectedOrder[i], collected)
			}
		}
	})

	t.Run("legacy integer cursor compatibility", func(t *testing.T) {
		events, err := store.ListAlertEvents(ctx, EventFilter{
			Cursor: sameTS,
			Limit:  10,
		})
		if err != nil {
			t.Fatalf("ListAlertEvents failed: %v", err)
		}
		if len(events) != 1 || events[0].ID != seededIDs[0] {
			t.Fatalf("expected only older event ID %d, got %+v", seededIDs[0], events)
		}
	})

	t.Run("invalid EventFilter cursors return error", func(t *testing.T) {
		invalidFilters := []EventFilter{
			{Cursor: -1},
			{Cursor: sameTS, CursorID: -1},
			{Cursor: 0, CursorID: 1},
		}
		for _, f := range invalidFilters {
			if _, err := store.ListAlertEvents(ctx, f); err == nil {
				t.Fatalf("expected error for invalid filter %+v", f)
			}
		}
	})
}

func makeValidMetricRule(name string) AlertRule {
	return AlertRule{
		Name:          name,
		Kind:          "metric",
		Enabled:       true,
		Severity:      "warning",
		Target:        "host",
		ConditionJSON: `{"metric":"host_cpu_pct","operator":">","threshold":85}`,
		ForSec:        0,
		CooldownSec:   300,
		Channels:      []string{"email"},
	}
}

func TestRuleStore_ImportRules_AtomicRollback(t *testing.T) {
	tmpDir := t.TempDir()
	dbStore, err := db.Open(context.Background(), tmpDir)
	if err != nil {
		t.Fatalf("db.Open failed: %v", err)
	}
	defer dbStore.Close()

	store := NewRuleStore(dbStore.Config)
	ctx := context.Background()
	if _, err := store.CreateRule(ctx, makeValidMetricRule("existing")); err != nil {
		t.Fatalf("seed rule failed: %v", err)
	}

	bad := makeValidMetricRule("bad")
	bad.Name = ""
	_, err = store.ImportRules(ctx, []AlertRule{
		makeValidMetricRule("new-1"),
		bad,
		makeValidMetricRule("new-2"),
	}, "upsert")
	if !errors.Is(err, ErrRuleValidation) {
		t.Fatalf("expected ErrRuleValidation, got %v", err)
	}

	rules, err := store.ListRules(ctx)
	if err != nil {
		t.Fatalf("ListRules failed: %v", err)
	}
	if len(rules) != 1 || rules[0].Name != "existing" {
		t.Fatalf("expected only original rule after rollback, got %+v", rules)
	}
}

func TestRuleStore_ImportRules_CapRollback(t *testing.T) {
	tmpDir := t.TempDir()
	dbStore, err := db.Open(context.Background(), tmpDir)
	if err != nil {
		t.Fatalf("db.Open failed: %v", err)
	}
	defer dbStore.Close()

	store := NewRuleStore(dbStore.Config)
	ctx := context.Background()
	for i := 0; i < MaxRulesCount-1; i++ {
		if _, err := store.CreateRule(ctx, makeValidMetricRule(fmt.Sprintf("seed-%d", i))); err != nil {
			t.Fatalf("seed rule %d failed: %v", i, err)
		}
	}

	_, err = store.ImportRules(ctx, []AlertRule{
		makeValidMetricRule("cap-1"),
		makeValidMetricRule("cap-2"),
	}, "upsert")
	if !errors.Is(err, ErrRuleCapExceeded) {
		t.Fatalf("expected ErrRuleCapExceeded, got %v", err)
	}

	rules, err := store.ListRules(ctx)
	if err != nil {
		t.Fatalf("ListRules failed: %v", err)
	}
	if len(rules) != MaxRulesCount-1 {
		t.Fatalf("expected %d rules after rollback, got %d", MaxRulesCount-1, len(rules))
	}
}

func TestRuleStore_ImportRules_SkipAndUpsertModes(t *testing.T) {
	for _, mode := range []string{"skip", "upsert"} {
		t.Run(mode, func(t *testing.T) {
			tmpDir := t.TempDir()
			dbStore, err := db.Open(context.Background(), tmpDir)
			if err != nil {
				t.Fatalf("db.Open failed: %v", err)
			}
			defer dbStore.Close()

			store := NewRuleStore(dbStore.Config)
			ctx := context.Background()
			if _, err := store.CreateRule(ctx, makeValidMetricRule("existing")); err != nil {
				t.Fatalf("seed rule failed: %v", err)
			}
			updated := makeValidMetricRule("existing")
			updated.Severity = "critical"

			res, err := store.ImportRules(ctx, []AlertRule{updated, makeValidMetricRule("added")}, mode)
			if err != nil {
				t.Fatalf("ImportRules failed: %v", err)
			}
			if mode == "skip" {
				if res.Imported != 1 || res.Skipped != 1 {
					t.Fatalf("skip result = %+v, want imported=1 skipped=1", res)
				}
			} else if res.Imported != 2 || res.Skipped != 0 {
				t.Fatalf("upsert result = %+v, want imported=2 skipped=0", res)
			}

			rules, err := store.ListRules(ctx)
			if err != nil {
				t.Fatalf("ListRules failed: %v", err)
			}
			if len(rules) != 2 {
				t.Fatalf("expected 2 rules, got %d", len(rules))
			}
			for _, r := range rules {
				if r.Name == "existing" {
					wantSev := "warning"
					if mode == "upsert" {
						wantSev = "critical"
					}
					if r.Severity != wantSev {
						t.Errorf("existing severity = %q, want %q", r.Severity, wantSev)
					}
				}
			}
		})
	}
}

func TestRuleStore_ImportRules_DuplicateNamesInBundle(t *testing.T) {
	tmpDir := t.TempDir()
	dbStore, err := db.Open(context.Background(), tmpDir)
	if err != nil {
		t.Fatalf("db.Open failed: %v", err)
	}
	defer dbStore.Close()
	store := NewRuleStore(dbStore.Config)

	_, err = store.ImportRules(context.Background(), []AlertRule{
		makeValidMetricRule("dup"),
		makeValidMetricRule("dup"),
	}, "upsert")
	if !errors.Is(err, ErrRuleValidation) {
		t.Fatalf("expected ErrRuleValidation, got %v", err)
	}
}
