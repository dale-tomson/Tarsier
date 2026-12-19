package alert

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/db"
)

func TestCompileRule_ValidationAndLimits(t *testing.T) {
	validMetricJSON := `{"metric":"cpu_pct","operator":">","threshold":85.5}`
	validLogSubJSON := `{"pattern":"error: connection refused","is_regex":false,"ignore_case":true,"threshold":5,"window_sec":60}`
	validLogRegJSON := `{"pattern":"timeout after \\d+ms","is_regex":true,"ignore_case":true,"threshold":2,"window_sec":30}`
	validContainerJSON := `{"events":["die","oom"],"threshold":1,"window_sec":0}`

	t.Run("Valid Rules", func(t *testing.T) {
		tests := []struct {
			name string
			rule AlertRule
		}{
			{
				name: "Valid Metric Rule",
				rule: AlertRule{
					Name:          "High CPU",
					Kind:          "metric",
					Enabled:       true,
					Severity:      "critical",
					Target:        "host",
					ConditionJSON: validMetricJSON,
					ForSec:        60,
					CooldownSec:   300,
					Channels:      []string{"discord"},
				},
			},
			{
				name: "Valid Log Substring Rule",
				rule: AlertRule{
					Name:          "Log Connection Refused",
					Kind:          "log",
					Enabled:       true,
					Severity:      "warning",
					Target:        "api-service",
					ConditionJSON: validLogSubJSON,
					ForSec:        0,
					CooldownSec:   600,
					Channels:      []string{"email", "discord"},
				},
			},
			{
				name: "Valid Log Regex Rule",
				rule: AlertRule{
					Name:          "Log Timeout Regex",
					Kind:          "log",
					Enabled:       true,
					Severity:      "warning",
					Target:        "*",
					ConditionJSON: validLogRegJSON,
					ForSec:        0,
					CooldownSec:   300,
					Channels:      []string{"discord"},
				},
			},
			{
				name: "Valid Container Event Rule",
				rule: AlertRule{
					Name:          "Container OOM or Die",
					Kind:          "container",
					Enabled:       true,
					Severity:      "critical",
					Target:        "container:*",
					ConditionJSON: validContainerJSON,
					ForSec:        0,
					CooldownSec:   300,
					Channels:      []string{"email"},
				},
			},
			{
				name: "Valid Custom Metric And Max ForSec",
				rule: AlertRule{
					Name:          "Custom Queue Depth",
					Kind:          "metric",
					Enabled:       true,
					Severity:      "warning",
					Target:        "custom-worker-pool",
					ConditionJSON: `{"metric":"custom_queue_depth","operator":">","threshold":500}`,
					ForSec:        MaxForSec,
					CooldownSec:   0,
					Channels:      []string{"discord"},
				},
			},
			{
				name: "Valid Freeform Target With Mid-String Wildcard And Max CooldownSec",
				rule: AlertRule{
					Name:          "Freeform Target",
					Kind:          "log",
					Enabled:       true,
					Severity:      "info",
					Target:        "worker-*-blue",
					ConditionJSON: validLogSubJSON,
					ForSec:        0,
					CooldownSec:   MaxCooldownSec,
					Channels:      []string{"email"},
				},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				compiled, err := CompileRule(tc.rule)
				if err != nil {
					t.Fatalf("unexpected compile error: %v", err)
				}
				if compiled == nil {
					t.Fatal("expected non-nil CompiledRule")
				}
				if compiled.Name != tc.rule.Name {
					t.Errorf("expected name %q, got %q", tc.rule.Name, compiled.Name)
				}
			})
		}
	})

	t.Run("Rejection Traps", func(t *testing.T) {
		tests := []struct {
			name        string
			rule        AlertRule
			errContains string
		}{
			{
				name: "Empty Name",
				rule: AlertRule{
					Name:          "",
					Kind:          "metric",
					Severity:      "critical",
					Target:        "host",
					ConditionJSON: validMetricJSON,
					Channels:      []string{"discord"},
				},
				errContains: "name cannot be empty",
			},
			{
				name: "Oversized Name",
				rule: AlertRule{
					Name:          strings.Repeat("A", MaxRuleNameLen+1),
					Kind:          "metric",
					Severity:      "critical",
					Target:        "host",
					ConditionJSON: validMetricJSON,
					Channels:      []string{"discord"},
				},
				errContains: "name exceeds maximum length",
			},
			{
				name: "Invalid Kind",
				rule: AlertRule{
					Name:          "Bad Kind",
					Kind:          "telemetry",
					Severity:      "critical",
					Target:        "host",
					ConditionJSON: validMetricJSON,
					Channels:      []string{"discord"},
				},
				errContains: "invalid rule kind",
			},
			{
				name: "Invalid Severity",
				rule: AlertRule{
					Name:          "Bad Severity",
					Kind:          "metric",
					Severity:      "urgent",
					Target:        "host",
					ConditionJSON: validMetricJSON,
					Channels:      []string{"discord"},
				},
				errContains: "invalid severity",
			},
			{
				name: "Negative ForSec",
				rule: AlertRule{
					Name:          "Negative ForSec",
					Kind:          "metric",
					Severity:      "critical",
					Target:        "host",
					ConditionJSON: validMetricJSON,
					ForSec:        -1,
					Channels:      []string{"discord"},
				},
				errContains: "for_sec -1 out of range (0..86400 seconds / 24 hours)",
			},
			{
				name: "ForSec Above Max",
				rule: AlertRule{
					Name:          "ForSec Above Max",
					Kind:          "metric",
					Severity:      "critical",
					Target:        "host",
					ConditionJSON: validMetricJSON,
					ForSec:        MaxForSec + 1,
					Channels:      []string{"discord"},
				},
				errContains: "for_sec 86401 out of range (0..86400 seconds / 24 hours)",
			},
			{
				name: "Negative CooldownSec",
				rule: AlertRule{
					Name:          "Negative CooldownSec",
					Kind:          "metric",
					Severity:      "critical",
					Target:        "host",
					ConditionJSON: validMetricJSON,
					CooldownSec:   -5,
					Channels:      []string{"discord"},
				},
				errContains: "cooldown_sec -5 out of range (0..604800 seconds / 7 days)",
			},
			{
				name: "CooldownSec Above Max",
				rule: AlertRule{
					Name:          "CooldownSec Above Max",
					Kind:          "metric",
					Severity:      "critical",
					Target:        "host",
					ConditionJSON: validMetricJSON,
					CooldownSec:   MaxCooldownSec + 1,
					Channels:      []string{"discord"},
				},
				errContains: "cooldown_sec 604801 out of range (0..604800 seconds / 7 days)",
			},
			{
				name: "No Channels",
				rule: AlertRule{
					Name:          "No Channels",
					Kind:          "metric",
					Severity:      "critical",
					Target:        "host",
					ConditionJSON: validMetricJSON,
					Channels:      []string{},
				},
				errContains: "at least one notification channel",
			},
			{
				name: "Invalid Channel",
				rule: AlertRule{
					Name:          "Slack Channel",
					Kind:          "metric",
					Severity:      "critical",
					Target:        "host",
					ConditionJSON: validMetricJSON,
					Channels:      []string{"slack"},
				},
				errContains: "unsupported notification channel",
			},
			{
				name: "Metric Unknown Operator",
				rule: AlertRule{
					Name:          "Bad Operator",
					Kind:          "metric",
					Severity:      "critical",
					Target:        "host",
					ConditionJSON: `{"metric":"cpu_pct","operator":"~=","threshold":50}`,
					Channels:      []string{"discord"},
				},
				errContains: "invalid operator",
			},
			{
				name: "Log Invalid Regex",
				rule: AlertRule{
					Name:          "Broken Regex",
					Kind:          "log",
					Severity:      "critical",
					Target:        "host",
					ConditionJSON: `{"pattern":"[unclosed","is_regex":true,"threshold":1,"window_sec":60}`,
					Channels:      []string{"discord"},
				},
				errContains: "invalid regex pattern",
			},
			{
				name: "Log Oversized Pattern",
				rule: AlertRule{
					Name:          "Huge Pattern",
					Kind:          "log",
					Severity:      "critical",
					Target:        "host",
					ConditionJSON: fmt.Sprintf(`{"pattern":%q,"is_regex":false,"threshold":1,"window_sec":60}`, strings.Repeat("x", MaxPatternLen+1)),
					Channels:      []string{"discord"},
				},
				errContains: "pattern exceeds maximum length",
			},
			{
				name: "Container Invalid Event",
				rule: AlertRule{
					Name:          "Bad Container Event",
					Kind:          "container",
					Severity:      "critical",
					Target:        "*",
					ConditionJSON: `{"events":["crash"],"threshold":1,"window_sec":0}`,
					Channels:      []string{"discord"},
				},
				errContains: "invalid event \"crash\"",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				_, err := CompileRule(tc.rule)
				if err == nil {
					t.Fatalf("expected error containing %q, got nil", tc.errContains)
				}
				if !strings.Contains(err.Error(), tc.errContains) {
					t.Errorf("expected error containing %q, got %q", tc.errContains, err.Error())
				}
			})
		}
	})

	t.Run("Target and Log Matching", func(t *testing.T) {
		// Target matcher
		wildcardRule, _ := CompileRule(AlertRule{
			Name: "All", Kind: "metric", Severity: "info", Target: "*", ConditionJSON: validMetricJSON, Channels: []string{"discord"},
		})
		if !wildcardRule.MatchesTarget("host") || !wildcardRule.MatchesTarget("disk:/data") {
			t.Error("wildcard target should match anything")
		}

		diskRule, _ := CompileRule(AlertRule{
			Name: "Disks", Kind: "metric", Severity: "info", Target: "disk:*", ConditionJSON: validMetricJSON, Channels: []string{"discord"},
		})
		if !diskRule.MatchesTarget("disk:/mnt") || !diskRule.MatchesTarget("disk:/") {
			t.Error("disk:* should match disk:/mnt and disk:/")
		}
		if diskRule.MatchesTarget("container:api") || diskRule.MatchesTarget("host") {
			t.Error("disk:* should not match container:api or host")
		}

		// Bare container target matching container: prefix
		containerRule, _ := CompileRule(AlertRule{
			Name: "App", Kind: "metric", Severity: "critical", Target: "spell-app-admin", ConditionJSON: validMetricJSON, Channels: []string{"discord"},
		})
		if !containerRule.MatchesTarget("container:spell-app-admin") {
			t.Error("bare container target 'spell-app-admin' should match 'container:spell-app-admin'")
		}
		if !containerRule.MatchesTarget("spell-app-admin") {
			t.Error("bare container target 'spell-app-admin' should match 'spell-app-admin'")
		}
		if containerRule.MatchesTarget("container:other-app") {
			t.Error("should not match container:other-app")
		}

		// Wildcard without colon e.g. api-*
		wildcardNoColon, _ := CompileRule(AlertRule{
			Name: "API Wildcard", Kind: "metric", Severity: "warning", Target: "api-*", ConditionJSON: validMetricJSON, Channels: []string{"discord"},
		})
		if !wildcardNoColon.MatchesTarget("container:api-worker") {
			t.Error("api-* should match container:api-worker")
		}
		if !wildcardNoColon.MatchesTarget("api-worker") {
			t.Error("api-* should match api-worker")
		}
		if wildcardNoColon.MatchesTarget("container:web-worker") {
			t.Error("api-* should not match container:web-worker")
		}

		// Mid-string wildcard stays permissive at compile time and matches literally
		midWildcard, err := CompileRule(AlertRule{
			Name: "Mid Wildcard", Kind: "metric", Severity: "info", Target: "worker-*-blue", ConditionJSON: validMetricJSON, Channels: []string{"discord"},
		})
		if err != nil {
			t.Fatalf("mid-string wildcard should compile without error, got: %v", err)
		}
		if !midWildcard.MatchesTarget("worker-*-blue") {
			t.Error("worker-*-blue should match literally")
		}
		if midWildcard.MatchesTarget("worker-1-blue") {
			t.Error("worker-*-blue should not expand mid-string wildcard")
		}

		// Substring matching (case-insensitive)
		subRule, _ := CompileRule(AlertRule{
			Name: "Sub", Kind: "log", Severity: "info", Target: "*",
			ConditionJSON: `{"pattern":"Connection Refused","is_regex":false,"ignore_case":true,"threshold":1,"window_sec":30}`,
			Channels:      []string{"discord"},
		})
		if !subRule.MatchLogLine([]byte("WARN: [db] connection refused at socket")) {
			t.Error("case-insensitive substring should match")
		}
		if subRule.MatchLogLine([]byte("INFO: [db] connection accepted")) {
			t.Error("substring should not match")
		}

		// Regex matching
		regRule, _ := CompileRule(AlertRule{
			Name: "Reg", Kind: "log", Severity: "info", Target: "*",
			ConditionJSON: `{"pattern":"status=(4\\d\\d|5\\d\\d)","is_regex":true,"threshold":1,"window_sec":30}`,
			Channels:      []string{"discord"},
		})
		if !regRule.MatchLogLine([]byte("POST /api/v1/checkout status=503 latency=12ms")) {
			t.Error("regex should match 503")
		}
		if regRule.MatchLogLine([]byte("GET /healthz status=200 latency=1ms")) {
			t.Error("regex should not match 200")
		}
	})
}

func TestRuleStore_CRUDAndCap(t *testing.T) {
	tmpDir := t.TempDir()
	dbStore, err := db.Open(context.Background(), tmpDir)
	if err != nil {
		t.Fatalf("db.Open failed: %v", err)
	}
	defer dbStore.Close()

	store := NewRuleStore(dbStore.Config)
	ctx := context.Background()

	// 1. Create Rule
	created, err := store.CreateRule(ctx, AlertRule{
		Name:          "CPU Spike",
		Kind:          "metric",
		Enabled:       true,
		Severity:      "warning",
		Target:        "host",
		ConditionJSON: `{"metric":"cpu_pct","operator":">","threshold":90}`,
		ForSec:        60,
		CooldownSec:   300,
		Channels:      []string{"email"},
	})
	if err != nil {
		t.Fatalf("CreateRule failed: %v", err)
	}
	if created.ID <= 0 {
		t.Fatalf("expected positive rule ID, got %d", created.ID)
	}

	// 2. Get Rule
	fetched, err := store.GetRule(ctx, created.ID)
	if err != nil {
		t.Fatalf("GetRule failed: %v", err)
	}
	if fetched.Name != "CPU Spike" || fetched.Severity != "warning" || !fetched.Enabled {
		t.Errorf("unexpected fetched rule: %+v", fetched)
	}

	// 3. Update Rule
	fetched.Severity = "critical"
	fetched.ForSec = 120
	updated, err := store.UpdateRule(ctx, fetched)
	if err != nil {
		t.Fatalf("UpdateRule failed: %v", err)
	}
	if updated.Severity != "critical" || updated.ForSec != 120 {
		t.Errorf("unexpected updated rule: %+v", updated)
	}

	// 4. Toggle Enabled
	if err := store.SetRuleEnabled(ctx, created.ID, false); err != nil {
		t.Fatalf("SetRuleEnabled failed: %v", err)
	}
	toggled, _ := store.GetRule(ctx, created.ID)
	if toggled.Enabled {
		t.Error("expected rule to be disabled")
	}

	// 5. List Rules
	rules, err := store.ListRules(ctx)
	if err != nil {
		t.Fatalf("ListRules failed: %v", err)
	}
	if len(rules) != 1 {
		t.Fatalf("expected 1 rule, got %d", len(rules))
	}

	// 6. Alert Events CRUD
	eventID, err := store.InsertAlertEvent(ctx, AlertEvent{
		RuleID:      created.ID,
		RuleName:    "CPU Spike",
		Target:      "host",
		Severity:    "critical",
		State:       "firing",
		Started:     1700000000,
		Summary:     "host CPU exceeded 90%",
		DetailsJSON: `{"cpu_pct":"92%"}`,
		CreatedAt:   time.Unix(1700000000, 0).UTC(),
	})
	if err != nil {
		t.Fatalf("InsertAlertEvent failed: %v", err)
	}
	if eventID <= 0 {
		t.Fatalf("expected positive event ID, got %d", eventID)
	}

	if err := store.UpdateAlertEventNotifyStatus(ctx, eventID, "sent: email"); err != nil {
		t.Fatalf("UpdateAlertEventNotifyStatus: %v", err)
	}
	if err := store.UpdateAlertEventResolved(ctx, eventID, 1700000060); err != nil {
		t.Fatalf("UpdateAlertEventResolved: %v", err)
	}

	events, err := store.ListAlertEvents(ctx, EventFilter{RuleID: created.ID})
	if err != nil {
		t.Fatalf("ListAlertEvents failed: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if events[0].State != "resolved" || events[0].NotifyStatus != "sent: email" {
		t.Errorf("unexpected event: %+v", events[0])
	}

	// 7. Delete Rule
	if err := store.DeleteRule(ctx, created.ID); err != nil {
		t.Fatalf("DeleteRule failed: %v", err)
	}
	_, err = store.GetRule(ctx, created.ID)
	if !errors.Is(err, ErrRuleNotFound) {
		t.Fatalf("expected ErrRuleNotFound after deletion, got %v", err)
	}

	// 8. Enforce 250 rule cap
	for i := 0; i < MaxRulesCount; i++ {
		_, err := store.CreateRule(ctx, AlertRule{
			Name:          fmt.Sprintf("Rule %03d", i),
			Kind:          "metric",
			Enabled:       true,
			Severity:      "info",
			Target:        "host",
			ConditionJSON: `{"metric":"load_1m","operator":">","threshold":5}`,
			Channels:      []string{"discord"},
		})
		if err != nil {
			t.Fatalf("create rule %d: %v", i, err)
		}
	}

	_, capErr := store.CreateRule(ctx, AlertRule{
		Name:          "One Too Many",
		Kind:          "metric",
		Severity:      "info",
		Target:        "host",
		ConditionJSON: `{"metric":"load_1m","operator":">","threshold":5}`,
		Channels:      []string{"discord"},
	})
	if !errors.Is(capErr, ErrRuleCapExceeded) {
		t.Fatalf("expected ErrRuleCapExceeded, got %v", capErr)
	}
}

func TestRuleCache_AtomicSwapAndConcurrency(t *testing.T) {
	tmpDir := t.TempDir()
	dbStore, err := db.Open(context.Background(), tmpDir)
	if err != nil {
		t.Fatalf("db.Open failed: %v", err)
	}
	defer dbStore.Close()

	store := NewRuleStore(dbStore.Config)
	ctx := context.Background()

	// Seed 3 rules (1 metric, 1 log, 1 container)
	_, _ = store.CreateRule(ctx, AlertRule{
		Name:          "M1",
		Kind:          "metric",
		Enabled:       true,
		Severity:      "info",
		Target:        "host",
		ConditionJSON: `{"metric":"cpu_pct","operator":">","threshold":50}`,
		Channels:      []string{"discord"},
	})
	_, _ = store.CreateRule(ctx, AlertRule{
		Name:          "L1",
		Kind:          "log",
		Enabled:       true,
		Severity:      "warning",
		Target:        "*",
		ConditionJSON: `{"pattern":"error","is_regex":false,"threshold":5,"window_sec":60}`,
		Channels:      []string{"email"},
	})
	_, _ = store.CreateRule(ctx, AlertRule{
		Name:          "C1",
		Kind:          "container",
		Enabled:       true,
		Severity:      "critical",
		Target:        "container:*",
		ConditionJSON: `{"events":["oom"],"threshold":1,"window_sec":0}`,
		Channels:      []string{"discord"},
	})

	var swapCount atomic.Int32
	cache := NewRuleCache(store, WithOnSwap(func(oldSet, newSet *RuleSet) {
		swapCount.Add(1)
	}))

	// Initial reload
	if err := cache.Reload(ctx); err != nil {
		t.Fatalf("cache.Reload: %v", err)
	}

	snap := cache.Snapshot()
	if snap.Version != 1 {
		t.Errorf("expected version 1, got %d", snap.Version)
	}
	if len(snap.All) != 3 {
		t.Errorf("expected 3 total rules, got %d", len(snap.All))
	}
	if len(snap.MetricRules) != 1 || len(snap.LogRules) != 1 || len(snap.ContainerRules) != 1 {
		t.Errorf("unexpected categorized rule counts: M=%d, L=%d, C=%d",
			len(snap.MetricRules), len(snap.LogRules), len(snap.ContainerRules))
	}

	// Concurrency test: 8 reader goroutines continuously snapshotting while 2 writer goroutines reload
	var wg sync.WaitGroup
	stopChan := make(chan struct{})

	// Readers
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopChan:
					return
				default:
					s := cache.Snapshot()
					if s == nil || s.Version == 0 {
						t.Errorf("snapshot was nil or zero version")
						return
					}
				}
			}
		}()
	}

	// Writers
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				_ = cache.Reload(ctx)
				time.Sleep(2 * time.Millisecond)
			}
		}()
	}

	// Run for a short window then stop
	time.Sleep(100 * time.Millisecond)
	close(stopChan)
	wg.Wait()

	finalSnap := cache.Snapshot()
	if finalSnap.Version < 2 {
		t.Errorf("expected version >= 2 after reloads, got %d", finalSnap.Version)
	}
	if swapCount.Load() < 2 {
		t.Errorf("expected at least 2 swaps, got %d", swapCount.Load())
	}
}

func TestValidateRuleWrite(t *testing.T) {
	tests := []struct {
		name        string
		rule        AlertRule
		wantErr     bool
		errContains []string
	}{
		{
			name: "host_cpu_pct threshold 150 fails",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"host_cpu_pct","operator":">","threshold":150}`,
			},
			wantErr:     true,
			errContains: []string{"host_cpu_pct", "0", "100"},
		},
		{
			name: "host_cpu_pct threshold -1 fails",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"host_cpu_pct","operator":">","threshold":-1}`,
			},
			wantErr:     true,
			errContains: []string{"host_cpu_pct", "0", "100"},
		},
		{
			name: "host_cpu_pct NaN fails",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"host_cpu_pct","operator":">","threshold":NaN}`,
			},
			wantErr: true,
		},
		{
			name: "host_cpu_pct Inf fails",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"host_cpu_pct","operator":">","threshold":Inf}`,
			},
			wantErr: true,
		},
		{
			name: "host_cpu_pct overflow Inf fails",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"host_cpu_pct","operator":">","threshold":1e500}`,
			},
			wantErr: true,
		},
		{
			name: "host_cpu_pct threshold 0 passes",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"host_cpu_pct","operator":">=","threshold":0}`,
			},
			wantErr: false,
		},
		{
			name: "host_cpu_pct threshold 50 passes",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"host_cpu_pct","operator":">","threshold":50}`,
			},
			wantErr: false,
		},
		{
			name: "host_cpu_pct threshold 100 passes",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"host_cpu_pct","operator":"==","threshold":100}`,
			},
			wantErr: false,
		},
		{
			name: "container_cpu_pct threshold 101 fails",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"container_cpu_pct","operator":">","threshold":101}`,
			},
			wantErr:     true,
			errContains: []string{"container_cpu_pct", "0", "100"},
		},
		{
			name: "container_mem_pct threshold -5 fails",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"container_mem_pct","operator":">","threshold":-5}`,
			},
			wantErr:     true,
			errContains: []string{"container_mem_pct", "0", "100"},
		},
		{
			name: "host_mem_used_pct threshold 100.5 fails",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"host_mem_used_pct","operator":">","threshold":100.5}`,
			},
			wantErr:     true,
			errContains: []string{"host_mem_used_pct", "0", "100"},
		},
		{
			name: "host_disk_used_pct threshold 85 passes",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"host_disk_used_pct","operator":">=","threshold":85}`,
			},
			wantErr: false,
		},
		{
			name: "byte metric mem_used negative fails",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"mem_used","operator":">","threshold":-1}`,
			},
			wantErr:     true,
			errContains: []string{"mem_used", ">= 0"},
		},
		{
			name: "byte metric disk_used_bytes negative fails",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"disk_used_bytes","operator":">","threshold":-1024}`,
			},
			wantErr:     true,
			errContains: []string{"disk_used_bytes", ">= 0"},
		},
		{
			name: "rate metric net_rx_bps negative fails",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"net_rx_bps","operator":">","threshold":-0.5}`,
			},
			wantErr:     true,
			errContains: []string{"net_rx_bps", ">= 0"},
		},
		{
			name: "byte metric mem_used zero passes",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"mem_used","operator":">=","threshold":0}`,
			},
			wantErr: false,
		},
		{
			name: "load metric load_1m negative fails",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"load_1m","operator":">","threshold":-0.1}`,
			},
			wantErr:     true,
			errContains: []string{"load_1m", ">= 0"},
		},
		{
			name: "unknown metric rejected",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"custom_temperature_c","operator":"<","threshold":-10}`,
			},
			wantErr:     true,
			errContains: []string{"unknown metric", "custom_temperature_c"},
		},
		{
			name: "unknown metric above 100 rejected",
			rule: AlertRule{
				Kind:          "metric",
				ConditionJSON: `{"metric":"custom_queue_depth","operator":">","threshold":500}`,
			},
			wantErr:     true,
			errContains: []string{"unknown metric", "custom_queue_depth"},
		},
		{
			name: "non-metric rule skips threshold validation",
			rule: AlertRule{
				Kind:          "log",
				ConditionJSON: `{"pattern":"error","is_regex":false,"threshold":5,"window_sec":60}`,
			},
			wantErr: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateRuleWrite(tc.rule)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				for _, substr := range tc.errContains {
					if !strings.Contains(err.Error(), substr) {
						t.Errorf("expected error %q to contain %q", err.Error(), substr)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}

	t.Run("non-finite float64 thresholds", func(t *testing.T) {
		nonFinite := []struct {
			name      string
			metric    string
			threshold float64
		}{
			{name: "NaN", metric: "host_cpu_pct", threshold: math.NaN()},
			{name: "PosInf", metric: "host_cpu_pct", threshold: math.Inf(1)},
			{name: "NegInf", metric: "host_cpu_pct", threshold: math.Inf(-1)},
		}
		for _, tc := range nonFinite {
			t.Run(tc.name, func(t *testing.T) {
				err := validateMetricThreshold(tc.metric, tc.threshold)
				if err == nil {
					t.Fatalf("expected error for %s, got nil", tc.name)
				}
				if !strings.Contains(err.Error(), tc.metric) {
					t.Errorf("expected error %q to mention metric %q", err.Error(), tc.metric)
				}
			})
		}
	})
}

func TestRuleCache_Reload_PreservesLegacyOutOfRangeRule(t *testing.T) {
	tmpDir := t.TempDir()
	dbStore, err := db.Open(context.Background(), tmpDir)
	if err != nil {
		t.Fatalf("db.Open failed: %v", err)
	}
	defer dbStore.Close()

	ctx := context.Background()
	nowSec := time.Now().UTC().Unix()

	// Insert legacy out-of-range rule directly into SQLite bypassing RuleStore write validation.
	var legacyID int64
	err = dbStore.Config.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		res, execErr := tx.ExecContext(txCtx, `
			INSERT INTO alert_rule (
				name, kind, enabled, severity, target, condition_json,
				for_sec, cooldown_sec, channels_json, notify_recovery, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`,
			"Legacy Out Of Range CPU", "metric", 1, "warning", "host",
			`{"metric":"host_cpu_pct","operator":">","threshold":150}`,
			0, 300, `["discord"]`, 1, nowSec, nowSec,
		)
		if execErr != nil {
			return execErr
		}
		legacyID, execErr = res.LastInsertId()
		return execErr
	})
	if err != nil {
		t.Fatalf("direct insert failed: %v", err)
	}

	store := NewRuleStore(dbStore.Config)
	cache := NewRuleCache(store)
	if err := cache.Reload(ctx); err != nil {
		t.Fatalf("cache.Reload failed: %v", err)
	}

	snap := cache.Snapshot()
	if len(snap.All) != 1 || len(snap.MetricRules) != 1 {
		t.Fatalf("expected 1 legacy metric rule loaded, got All=%d MetricRules=%d", len(snap.All), len(snap.MetricRules))
	}
	loaded, ok := snap.ByID[legacyID]
	if !ok {
		t.Fatalf("expected legacy rule ID %d in RuleCache snapshot", legacyID)
	}
	if loaded.MetricCond == nil || loaded.MetricCond.Threshold != 150 {
		t.Fatalf("expected threshold 150 preserved, got %+v", loaded.MetricCond)
	}
}

func TestRuleCache_ReloadSkipsInvalidRowWithWarning(t *testing.T) {
	dbStore, err := db.Open(context.Background(), t.TempDir())
	if err != nil {
		t.Fatalf("db.Open failed: %v", err)
	}
	defer dbStore.Close()

	ctx := context.Background()
	store := NewRuleStore(dbStore.Config)
	validRule, err := store.CreateRule(ctx, AlertRule{
		Name:          "Valid Metric Rule",
		Kind:          "metric",
		Enabled:       true,
		Severity:      "warning",
		Target:        "host",
		ConditionJSON: `{"metric":"cpu_pct","operator":">","threshold":85}`,
		Channels:      []string{"discord"},
	})
	if err != nil {
		t.Fatalf("CreateRule failed: %v", err)
	}

	nowSec := time.Now().UTC().Unix()
	var badID int64
	err = dbStore.Config.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		res, execErr := tx.ExecContext(txCtx, `
			INSERT INTO alert_rule (
				name, kind, enabled, severity, target, condition_json,
				for_sec, cooldown_sec, channels_json, notify_recovery, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`,
			"Corrupted Rule", "metric", 1, "warning", "host",
			`{not-valid-json`,
			0, 300, `["discord"]`, 1, nowSec, nowSec,
		)
		if execErr != nil {
			return execErr
		}
		badID, execErr = res.LastInsertId()
		return execErr
	})
	if err != nil {
		t.Fatalf("direct insert corrupted rule failed: %v", err)
	}

	var logBuf bytes.Buffer
	prevWriter := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(prevWriter)

	cache := NewRuleCache(store)
	if err := cache.Reload(ctx); err != nil {
		t.Fatalf("cache.Reload should succeed when skipping invalid row, got: %v", err)
	}

	snap := cache.Snapshot()
	if len(snap.All) != 1 || snap.ByID[validRule.ID] == nil {
		t.Fatalf("expected only valid rule %d loaded, got %+v", validRule.ID, snap.All)
	}
	if snap.ByID[badID] != nil {
		t.Fatalf("expected invalid rule %d to be skipped", badID)
	}

	logged := logBuf.String()
	if !strings.Contains(logged, "skipping uncompilable rule") || !strings.Contains(logged, "Corrupted Rule") {
		t.Fatalf("expected warning log for skipped rule, got: %q", logged)
	}
}

func TestRuleIDsToPurge(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	mkCompiled := func(id int64, enabled bool, forSec int, updated time.Time) *CompiledRule {
		return &CompiledRule{
			AlertRule: AlertRule{
				ID:            id,
				Name:          fmt.Sprintf("rule-%d", id),
				Kind:          "metric",
				Enabled:       enabled,
				Severity:      "warning",
				Target:        "host",
				ConditionJSON: `{"metric":"cpu_pct","operator":">","threshold":80}`,
				ForSec:        forSec,
				CooldownSec:   300,
				UpdatedAt:     updated,
			},
		}
	}

	tests := []struct {
		name   string
		oldSet *RuleSet
		newSet *RuleSet
		want   []int64
	}{
		{
			name:   "nil oldSet returns nil",
			oldSet: nil,
			newSet: &RuleSet{ByID: map[int64]*CompiledRule{1: mkCompiled(1, true, 0, t0)}},
			want:   nil,
		},
		{
			name: "deleted disabled and changed purged while untouched preserved",
			oldSet: &RuleSet{
				ByID: map[int64]*CompiledRule{
					1: mkCompiled(1, true, 0, t0),  // deleted
					2: mkCompiled(2, true, 0, t0),  // disabled
					3: mkCompiled(3, true, 0, t0),  // updated ForSec
					4: mkCompiled(4, true, 0, t0),  // updated UpdatedAt
					5: mkCompiled(5, true, 30, t0), // untouched
				},
			},
			newSet: &RuleSet{
				ByID: map[int64]*CompiledRule{
					2: mkCompiled(2, false, 0, t0),
					3: mkCompiled(3, true, 60, t0),
					4: mkCompiled(4, true, 0, t0.Add(time.Second)),
					5: mkCompiled(5, true, 30, t0),
					6: mkCompiled(6, true, 0, t0), // newly added
				},
			},
			want: []int64{1, 2, 3},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := RuleIDsToPurge(tc.oldSet, tc.newSet)
			if len(got) != len(tc.want) {
				t.Fatalf("RuleIDsToPurge = %v, want %v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("RuleIDsToPurge = %v, want %v", got, tc.want)
				}
			}
		})
	}

	// UpdatedAt/severity/cooldown-only changes must not purge active state.
	oldSet := &RuleSet{ByID: map[int64]*CompiledRule{1: mkCompiled(1, true, 0, t0)}}
	newRule := mkCompiled(1, true, 0, t0.Add(time.Minute))
	newRule.Severity = "critical"
	newRule.CooldownSec = 60
	newSet := &RuleSet{ByID: map[int64]*CompiledRule{1: newRule}}
	if got := RuleIDsToPurge(oldSet, newSet); len(got) != 0 {
		t.Fatalf("metadata-only edit purged state: %v", got)
	}
}

func TestValidateRuleWriteRejectsUnknownMetrics(t *testing.T) {
	valid := []string{"cpu_pct", "host_cpu_pct", "container_mem_pct", "load_1m", "net_rx_bps", "log_evaluator_dropped_total"}
	for _, m := range valid {
		rule := AlertRule{Kind: "metric", ConditionJSON: fmt.Sprintf(`{"metric":%q,"operator":">","threshold":1}`, m)}
		if err := ValidateRuleWrite(rule); err != nil {
			t.Errorf("metric %q should be valid, got %v", m, err)
		}
	}
	invalid := []string{"cpu_percent", "foo_bar"}
	for _, m := range invalid {
		rule := AlertRule{Kind: "metric", ConditionJSON: fmt.Sprintf(`{"metric":%q,"operator":">","threshold":1}`, m)}
		err := ValidateRuleWrite(rule)
		if err == nil || !strings.Contains(err.Error(), "unknown metric") {
			t.Errorf("metric %q: expected unknown metric error, got %v", m, err)
		}
	}
}
