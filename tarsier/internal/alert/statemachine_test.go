package alert

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/db"
)

type mockDispatcher struct {
	mu            sync.Mutex
	notifications []Notification
}

func (m *mockDispatcher) Dispatch(channels []string, n Notification) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.notifications = append(m.notifications, n)
}

func (m *mockDispatcher) Notifications() []Notification {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Notification, len(m.notifications))
	copy(out, m.notifications)
	return out
}

func (m *mockDispatcher) Clear() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.notifications = nil
}

func TestStateMachine_PendingHoldAndTransientBlipReset(t *testing.T) {
	tmpDir := t.TempDir()
	dbStore, err := db.Open(context.Background(), tmpDir)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer dbStore.Close()

	ruleStore := NewRuleStore(dbStore.Config)
	ctx := context.Background()

	// Rule with for_sec: 30
	r, err := ruleStore.CreateRule(ctx, AlertRule{
		Name:          "Sustained CPU",
		Kind:          "metric",
		Enabled:       true,
		Severity:      "critical",
		Target:        "host",
		ConditionJSON: `{"metric":"cpu_pct","operator":">","threshold":90.0}`,
		ForSec:        30,
		CooldownSec:   300,
		Channels:      []string{"discord"},
	})
	if err != nil {
		t.Fatalf("create rule: %v", err)
	}

	ruleCache := NewRuleCache(ruleStore)
	_ = ruleCache.Reload(ctx)
	compiledRule := ruleCache.Snapshot().ByID[r.ID]

	t0 := time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC)
	clock := newFakeClock(t0)
	disp := &mockDispatcher{}

	sm := NewStateMachine(ruleCache, ruleStore, dbStore.Config, disp, clock)

	// Step 1: t=0, Breached: true -> enters StatePending, 0 notifications
	sm.Observe(ctx, EvalObservation{
		Rule:     compiledRule,
		Target:   "host",
		Breached: true,
		Value:    92.0,
		Summary:  "cpu 92%",
		At:       t0,
	})

	if len(disp.Notifications()) != 0 {
		t.Fatalf("expected 0 notifications on pending, got %d", len(disp.Notifications()))
	}
	states := sm.AllStates()
	if len(states) != 1 || states[0].State != StatePending {
		t.Fatalf("expected 1 pending state, got %+v", states)
	}

	// Step 2: t=20s (before 30s elapsed), Breached: false -> transient blip resets to OK
	clock.Advance(20 * time.Second)
	sm.Observe(ctx, EvalObservation{
		Rule:     compiledRule,
		Target:   "host",
		Breached: false,
		Value:    50.0,
		Summary:  "cpu 50%",
		At:       clock.Now(),
	})

	if len(disp.Notifications()) != 0 {
		t.Fatalf("expected 0 notifications on transient recovery, got %d", len(disp.Notifications()))
	}
	if len(sm.AllStates()) != 0 {
		t.Fatalf("expected 0 active states after transient reset, got %+v", sm.AllStates())
	}

	// Check DB: 0 alert_event rows
	events, _ := ruleStore.ListAlertEvents(ctx, EventFilter{})
	if len(events) != 0 {
		t.Fatalf("expected 0 alert_event rows, got %d", len(events))
	}

	// Step 3: t=30s breach begins again, feeds at t=30, t=45, t=60 (sustained for 30s)
	clock.Advance(10 * time.Second) // now t=30s
	tBreachStart := clock.Now()
	sm.Observe(ctx, EvalObservation{
		Rule:     compiledRule,
		Target:   "host",
		Breached: true,
		Value:    93.0,
		Summary:  "cpu 93%",
		At:       tBreachStart,
	})

	clock.Advance(15 * time.Second) // t=45s (15s elapsed, still pending)
	sm.Observe(ctx, EvalObservation{
		Rule:     compiledRule,
		Target:   "host",
		Breached: true,
		Value:    94.0,
		Summary:  "cpu 94%",
		At:       clock.Now(),
	})
	if len(disp.Notifications()) != 0 {
		t.Fatalf("t=45s: expected 0 notifications, got %d", len(disp.Notifications()))
	}

	clock.Advance(15 * time.Second) // t=60s (30s elapsed >= for_sec) -> transitions to StateFiring!
	sm.Observe(ctx, EvalObservation{
		Rule:     compiledRule,
		Target:   "host",
		Breached: true,
		Value:    95.0,
		Summary:  "cpu 95%",
		At:       clock.Now(),
	})

	notifs := disp.Notifications()
	if len(notifs) != 1 {
		t.Fatalf("expected 1 firing notification at t=60s, got %d", len(notifs))
	}
	if notifs[0].State != "firing" || notifs[0].Rule != "Sustained CPU" {
		t.Errorf("unexpected notification: %+v", notifs[0])
	}

	firing := sm.ActiveAlerts()
	if len(firing) != 1 || firing[0].State != StateFiring {
		t.Fatalf("expected 1 active alert, got %+v", firing)
	}

	events, _ = ruleStore.ListAlertEvents(ctx, EventFilter{})
	if len(events) != 1 || events[0].State != "firing" {
		t.Fatalf("expected 1 open alert_event, got %+v", events)
	}
}

func TestStateMachine_CooldownSuppressionAndSeverityEscalation(t *testing.T) {
	tmpDir := t.TempDir()
	dbStore, err := db.Open(context.Background(), tmpDir)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer dbStore.Close()

	ruleStore := NewRuleStore(dbStore.Config)
	ctx := context.Background()

	// Rule: for_sec: 0, cooldown_sec: 300, severity: warning
	r, err := ruleStore.CreateRule(ctx, AlertRule{
		Name:          "Memory Warning",
		Kind:          "metric",
		Enabled:       true,
		Severity:      "warning",
		Target:        "host",
		ConditionJSON: `{"metric":"mem_used_pct","operator":">","threshold":80.0}`,
		ForSec:        0,
		CooldownSec:   300,
		Channels:      []string{"discord"},
	})
	if err != nil {
		t.Fatalf("create rule: %v", err)
	}

	ruleCache := NewRuleCache(ruleStore)
	_ = ruleCache.Reload(ctx)
	compiledRule := ruleCache.Snapshot().ByID[r.ID]

	t0 := time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC)
	clock := newFakeClock(t0)
	disp := &mockDispatcher{}
	sm := NewStateMachine(ruleCache, ruleStore, dbStore.Config, disp, clock)

	// 1. Fire at t=100s -> notifies (count == 1)
	clock.Advance(100 * time.Second)
	sm.Observe(ctx, EvalObservation{
		Rule:     compiledRule,
		Target:   "host",
		Breached: true,
		Value:    82.0,
		Summary:  "mem 82%",
		At:       clock.Now(),
	})
	if len(disp.Notifications()) != 1 {
		t.Fatalf("expected 1 notification at t=100s, got %d", len(disp.Notifications()))
	}

	// 2. Continues breaching at t=160s and t=280s (within 300s cooldown) -> suppressed (count == 1)
	clock.Advance(60 * time.Second) // t=160s
	sm.Observe(ctx, EvalObservation{
		Rule:     compiledRule,
		Target:   "host",
		Breached: true,
		Value:    84.0,
		Summary:  "mem 84%",
		At:       clock.Now(),
	})

	clock.Advance(120 * time.Second) // t=280s
	sm.Observe(ctx, EvalObservation{
		Rule:     compiledRule,
		Target:   "host",
		Breached: true,
		Value:    85.0,
		Summary:  "mem 85%",
		At:       clock.Now(),
	})

	if len(disp.Notifications()) != 1 {
		t.Fatalf("expected notification to be suppressed within cooldown, count=%d", len(disp.Notifications()))
	}

	// 3. Escalate severity to critical at t=310s (still within 300s cooldown since t=100s) -> bypasses cooldown!
	clock.Advance(30 * time.Second) // t=310s (210s since last notification < 300s)
	escalatedRule := *compiledRule
	escalatedRule.Severity = "critical"

	sm.Observe(ctx, EvalObservation{
		Rule:     &escalatedRule,
		Target:   "host",
		Breached: true,
		Value:    95.0,
		Summary:  "mem 95% (critical)",
		At:       clock.Now(),
	})

	if len(disp.Notifications()) != 2 {
		t.Fatalf("expected severity escalation to bypass cooldown, count=%d", len(disp.Notifications()))
	}
	if disp.Notifications()[1].Severity != "critical" {
		t.Errorf("expected escalated severity critical, got %s", disp.Notifications()[1].Severity)
	}

	// 4. Continue breaching at t=620s (> 300s since t=310s) -> notifies again!
	clock.Advance(310 * time.Second) // t=620s (310s since last notification)
	sm.Observe(ctx, EvalObservation{
		Rule:     &escalatedRule,
		Target:   "host",
		Breached: true,
		Value:    96.0,
		Summary:  "mem 96%",
		At:       clock.Now(),
	})

	if len(disp.Notifications()) != 3 {
		t.Fatalf("expected repeat notification after cooldown expired, count=%d", len(disp.Notifications()))
	}
}

func TestStateMachine_RecoveryNotificationAndDBSync(t *testing.T) {
	tmpDir := t.TempDir()
	dbStore, err := db.Open(context.Background(), tmpDir)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer dbStore.Close()

	ruleStore := NewRuleStore(dbStore.Config)
	ctx := context.Background()

	// Rule with notify_recovery: true
	r, err := ruleStore.CreateRule(ctx, AlertRule{
		Name:           "Disk Full Alert",
		Kind:           "metric",
		Enabled:        true,
		Severity:       "critical",
		Target:         "disk:/",
		ConditionJSON:  `{"metric":"disk_used_pct","operator":">=","threshold":90.0}`,
		ForSec:         0,
		CooldownSec:    300,
		Channels:       []string{"email"},
		NotifyRecovery: true,
	})
	if err != nil {
		t.Fatalf("create rule: %v", err)
	}

	ruleCache := NewRuleCache(ruleStore)
	_ = ruleCache.Reload(ctx)
	compiledRule := ruleCache.Snapshot().ByID[r.ID]

	t0 := time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC)
	clock := newFakeClock(t0)
	disp := &mockDispatcher{}
	sm := NewStateMachine(ruleCache, ruleStore, dbStore.Config, disp, clock)

	// Fire alert
	sm.Observe(ctx, EvalObservation{
		Rule:     compiledRule,
		Target:   "disk:/",
		Breached: true,
		Value:    92.0,
		Summary:  "disk 92%",
		At:       t0,
	})

	events, _ := ruleStore.ListAlertEvents(ctx, EventFilter{})
	if len(events) != 1 || events[0].State != "firing" || events[0].Resolved != 0 {
		t.Fatalf("expected firing event in DB, got %+v", events)
	}

	// Send Breached: false (recovery)
	clock.Advance(60 * time.Second)
	sm.Observe(ctx, EvalObservation{
		Rule:     compiledRule,
		Target:   "disk:/",
		Breached: false,
		Value:    75.0,
		Summary:  "disk returned to 75%",
		At:       clock.Now(),
	})

	notifs := disp.Notifications()
	if len(notifs) != 2 {
		t.Fatalf("expected 2 notifications (1 firing, 1 resolved), got %d", len(notifs))
	}
	if notifs[1].State != "resolved" {
		t.Errorf("expected resolved notification, got %s", notifs[1].State)
	}

	// Assert alert_event was updated to resolved
	events, _ = ruleStore.ListAlertEvents(ctx, EventFilter{})
	if len(events) != 1 || events[0].State != "resolved" || events[0].Resolved == 0 {
		t.Fatalf("expected resolved alert_event in DB, got %+v", events)
	}

	// Assert active alerts empty
	if len(sm.ActiveAlerts()) != 0 {
		t.Errorf("expected 0 active alerts, got %+v", sm.ActiveAlerts())
	}
}

func TestStateMachine_StartupRestoreAndRuleEditReset(t *testing.T) {
	tmpDir := t.TempDir()
	dbStore, err := db.Open(context.Background(), tmpDir)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer dbStore.Close()

	ruleStore := NewRuleStore(dbStore.Config)
	ctx := context.Background()

	r, err := ruleStore.CreateRule(ctx, AlertRule{
		Name:          "CPU Alert",
		Kind:          "metric",
		Enabled:       true,
		Severity:      "critical",
		Target:        "host",
		ConditionJSON: `{"metric":"cpu_pct","operator":">","threshold":80.0}`,
		Channels:      []string{"discord"},
	})
	if err != nil {
		t.Fatalf("create rule: %v", err)
	}

	ruleCache := NewRuleCache(ruleStore)
	_ = ruleCache.Reload(ctx)
	compiledRule := ruleCache.Snapshot().ByID[r.ID]

	t0 := time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC)
	clock := newFakeClock(t0)
	disp := &mockDispatcher{}
	sm := NewStateMachine(ruleCache, ruleStore, dbStore.Config, disp, clock)

	// Fire alert
	sm.Observe(ctx, EvalObservation{
		Rule:     compiledRule,
		Target:   "host",
		Breached: true,
		Value:    90.0,
		Summary:  "cpu 90%",
		At:       t0,
	})
	disp.Clear()

	// Instantiate fresh StateMachine backed by same DB
	freshDisp := &mockDispatcher{}
	freshSM := NewStateMachine(ruleCache, ruleStore, dbStore.Config, freshDisp, clock)
	if err := freshSM.Restore(ctx); err != nil {
		t.Fatalf("Restore: %v", err)
	}

	active := freshSM.ActiveAlerts()
	if len(active) != 1 || active[0].State != StateFiring || active[0].RuleID != r.ID {
		t.Fatalf("expected restored active firing alert, got %+v", active)
	}
	if len(freshDisp.Notifications()) != 0 {
		t.Errorf("restore should not re-dispatch firing notification")
	}

	// Update rule -> triggers OnRulesSwapped -> resets state cleanly
	r.UpdatedAt = r.UpdatedAt.Add(1 * time.Minute)
	r.ForSec = 60
	updatedRule, err := ruleStore.UpdateRule(ctx, r)
	if err != nil {
		t.Fatalf("UpdateRule: %v", err)
	}

	// Reload ruleCache which triggers OnRulesSwapped
	_ = ruleCache.Reload(ctx)

	// Verify state was reset
	if len(freshSM.ActiveAlerts()) != 0 {
		t.Errorf("expected active alerts to be purged on rule swap, got %+v", freshSM.ActiveAlerts())
	}
	_ = updatedRule
}

func TestStateMachine_EphemeralTargetNoMapLeak(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC)
	clock := newFakeClock(t0)
	disp := &mockDispatcher{}
	sm := NewStateMachine(nil, nil, nil, disp, clock)

	rule := &CompiledRule{
		AlertRule: AlertRule{
			ID:             42,
			Name:           "Container Restart Alert",
			Kind:           "container",
			Enabled:        true,
			Severity:       "warning",
			Target:         "container:*",
			ForSec:         0,
			CooldownSec:    300,
			Channels:       []string{"discord"},
			NotifyRecovery: true,
		},
	}

	// Simulate 5,000 healthy container events with unique ephemeral IDs.
	for i := 0; i < 5000; i++ {
		sm.Observe(ctx, EvalObservation{
			Rule:     rule,
			Target:   fmt.Sprintf("container:ephemeral-%04d", i),
			Breached: false,
			Value:    0,
			Summary:  "container healthy",
			At:       clock.Now(),
		})
	}

	sm.mu.RLock()
	statesCount := len(sm.states)
	sm.mu.RUnlock()
	if statesCount != 0 {
		t.Fatalf("expected 0 entries in sm.states after 5,000 healthy events, got %d", statesCount)
	}

	// Keep one target actively firing.
	sm.Observe(ctx, EvalObservation{
		Rule:     rule,
		Target:   "container:active-firing",
		Breached: true,
		Value:    1,
		Summary:  "container down",
		At:       clock.Now(),
	})

	// Simulate 100 ephemeral targets that breach and then recover.
	for i := 0; i < 100; i++ {
		target := fmt.Sprintf("container:flapping-%03d", i)
		sm.Observe(ctx, EvalObservation{
			Rule:     rule,
			Target:   target,
			Breached: true,
			Value:    1,
			Summary:  "container flapping",
			At:       clock.Now(),
		})
		sm.Observe(ctx, EvalObservation{
			Rule:     rule,
			Target:   target,
			Breached: false,
			Value:    0,
			Summary:  "container recovered",
			At:       clock.Now(),
		})
	}

	sm.mu.RLock()
	statesCount = len(sm.states)
	for k, st := range sm.states {
		if st.State == StateOK {
			sm.mu.RUnlock()
			t.Fatalf("found orphaned StateOK entry in sm.states for key %+v", k)
		}
	}
	sm.mu.RUnlock()

	if statesCount != 1 {
		t.Fatalf("expected len(sm.states) == 1 (only active firing target), got %d", statesCount)
	}
}

func TestStateMachine_TableTransitionsAndExecWriteCount(t *testing.T) {
	type step struct {
		advance       time.Duration
		breached      bool
		val           float64
		overrideSev   string
		wantState     AlertState
		wantActive    int
		wantNotifs    int
		wantLastState string
		wantMaxWrites uint64
	}

	tests := []struct {
		name           string
		forSec         int
		cooldownSec    int
		severity       string
		notifyRecovery bool
		steps          []step
	}{
		{
			name:           "instant fire and recover with notify_recovery",
			forSec:         0,
			cooldownSec:    300,
			severity:       "warning",
			notifyRecovery: true,
			steps: []step{
				{advance: 0, breached: true, val: 95, wantState: StateFiring, wantActive: 1, wantNotifs: 1, wantLastState: "firing", wantMaxWrites: 1},
				{advance: 30 * time.Second, breached: false, val: 40, wantState: StateOK, wantActive: 0, wantNotifs: 2, wantLastState: "resolved", wantMaxWrites: 1},
			},
		},
		{
			name:           "cooldown_sec 0 suppresses repeat notifications unless escalated",
			forSec:         0,
			cooldownSec:    0,
			severity:       "warning",
			notifyRecovery: false,
			steps: []step{
				{advance: 0, breached: true, val: 91, wantState: StateFiring, wantActive: 1, wantNotifs: 1, wantLastState: "firing", wantMaxWrites: 1},
				{advance: 120 * time.Second, breached: true, val: 92, wantState: StateFiring, wantActive: 1, wantNotifs: 1, wantLastState: "firing", wantMaxWrites: 1},
				{advance: 3600 * time.Second, breached: true, val: 93, wantState: StateFiring, wantActive: 1, wantNotifs: 1, wantLastState: "firing", wantMaxWrites: 1},
				{advance: 10 * time.Second, breached: true, val: 99, overrideSev: "critical", wantState: StateFiring, wantActive: 1, wantNotifs: 2, wantLastState: "firing", wantMaxWrites: 1},
				{advance: 10 * time.Second, breached: false, val: 30, wantState: StateOK, wantActive: 0, wantNotifs: 2, wantLastState: "firing", wantMaxWrites: 1},
			},
		},
		{
			name:           "cooldown_sec > 0 suppresses then repeats after cooldown and escalation",
			forSec:         30,
			cooldownSec:    120,
			severity:       "info",
			notifyRecovery: true,
			steps: []step{
				{advance: 0, breached: true, val: 88, wantState: StatePending, wantActive: 0, wantNotifs: 0, wantMaxWrites: 1},
				{advance: 30 * time.Second, breached: true, val: 89, wantState: StateFiring, wantActive: 1, wantNotifs: 1, wantLastState: "firing", wantMaxWrites: 1},
				{advance: 60 * time.Second, breached: true, val: 90, wantState: StateFiring, wantActive: 1, wantNotifs: 1, wantLastState: "firing", wantMaxWrites: 1},
				{advance: 70 * time.Second, breached: true, val: 91, wantState: StateFiring, wantActive: 1, wantNotifs: 2, wantLastState: "firing", wantMaxWrites: 1},
				{advance: 10 * time.Second, breached: true, val: 95, overrideSev: "warning", wantState: StateFiring, wantActive: 1, wantNotifs: 3, wantLastState: "firing", wantMaxWrites: 1},
				{advance: 10 * time.Second, breached: false, val: 50, wantState: StateOK, wantActive: 0, wantNotifs: 4, wantLastState: "resolved", wantMaxWrites: 1},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dbStore, err := db.Open(context.Background(), t.TempDir())
			if err != nil {
				t.Fatalf("db.Open: %v", err)
			}
			defer dbStore.Close()

			ctx := context.Background()
			ruleStore := NewRuleStore(dbStore.Config)
			created, err := ruleStore.CreateRule(ctx, AlertRule{
				Name:           "Table Transition Rule",
				Kind:           "metric",
				Enabled:        true,
				Severity:       tc.severity,
				Target:         "host",
				ConditionJSON:  `{"metric":"cpu_pct","operator":">","threshold":80.0}`,
				ForSec:         tc.forSec,
				CooldownSec:    tc.cooldownSec,
				Channels:       []string{"discord"},
				NotifyRecovery: tc.notifyRecovery,
			})
			if err != nil {
				t.Fatalf("CreateRule: %v", err)
			}

			cache := NewRuleCache(ruleStore)
			if err := cache.Reload(ctx); err != nil {
				t.Fatalf("Reload: %v", err)
			}
			baseRule := cache.Snapshot().ByID[created.ID]

			clock := newFakeClock(time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC))
			disp := &mockDispatcher{}
			sm := NewStateMachine(cache, ruleStore, dbStore.Config, disp, clock)

			for i, st := range tc.steps {
				clock.Advance(st.advance)
				obsRule := *baseRule
				if st.overrideSev != "" {
					obsRule.Severity = st.overrideSev
				}

				beforeWrites := dbStore.Config.Writer.Stats().Executed
				sm.Observe(ctx, EvalObservation{
					Rule:     &obsRule,
					Target:   "host",
					Breached: st.breached,
					Value:    st.val,
					Summary:  fmt.Sprintf("step %d value %.1f", i, st.val),
					At:       clock.Now(),
				})
				writeDelta := dbStore.Config.Writer.Stats().Executed - beforeWrites
				if writeDelta > st.wantMaxWrites {
					t.Fatalf("step %d: expected <= %d ExecWrite, got %d", i, st.wantMaxWrites, writeDelta)
				}

				active := sm.ActiveAlerts()
				if len(active) != st.wantActive {
					t.Fatalf("step %d: expected %d active alerts, got %d (%+v)", i, st.wantActive, len(active), active)
				}

				all := sm.AllStates()
				if st.wantState == StateOK {
					if len(all) != 0 {
						t.Fatalf("step %d: expected 0 tracked states, got %+v", i, all)
					}
				} else if len(all) != 1 || all[0].State != st.wantState {
					t.Fatalf("step %d: expected state %s, got %+v", i, st.wantState, all)
				}

				notifs := disp.Notifications()
				if len(notifs) != st.wantNotifs {
					t.Fatalf("step %d: expected %d notifications, got %d", i, st.wantNotifs, len(notifs))
				}
				if st.wantNotifs > 0 && st.wantLastState != "" && notifs[len(notifs)-1].State != st.wantLastState {
					t.Fatalf("step %d: expected last notification state %q, got %q", i, st.wantLastState, notifs[len(notifs)-1].State)
				}
			}
		})
	}
}

func TestStateMachine_FailedExecWriteLeavesMemoryUnchangedAndNoNotification(t *testing.T) {
	tests := []struct {
		name        string
		forSec      int
		cooldownSec int
		setupSteps  []struct {
			advance  time.Duration
			breached bool
			val      float64
		}
		failAdvance  time.Duration
		failBreached bool
		failVal      float64
		wantState    AlertState
		wantVal      float64
		wantCount    int
	}{
		{
			name:         "pending transition write fails",
			forSec:       60,
			cooldownSec:  300,
			failBreached: true,
			failVal:      92,
			wantCount:    0,
		},
		{
			name:         "instant fire write fails",
			forSec:       0,
			cooldownSec:  300,
			failBreached: true,
			failVal:      95,
			wantCount:    0,
		},
		{
			name:        "pending to firing transition write fails",
			forSec:      30,
			cooldownSec: 300,
			setupSteps: []struct {
				advance  time.Duration
				breached bool
				val      float64
			}{
				{advance: 0, breached: true, val: 88},
			},
			failAdvance:  35 * time.Second,
			failBreached: true,
			failVal:      96,
			wantState:    StatePending,
			wantVal:      88,
			wantCount:    1,
		},
		{
			name:        "ongoing cooldown notify write fails",
			forSec:      0,
			cooldownSec: 60,
			setupSteps: []struct {
				advance  time.Duration
				breached bool
				val      float64
			}{
				{advance: 0, breached: true, val: 91},
			},
			failAdvance:  70 * time.Second,
			failBreached: true,
			failVal:      99,
			wantState:    StateFiring,
			wantVal:      91,
			wantCount:    1,
		},
		{
			name:        "recovery from pending write fails",
			forSec:      60,
			cooldownSec: 300,
			setupSteps: []struct {
				advance  time.Duration
				breached bool
				val      float64
			}{
				{advance: 0, breached: true, val: 85},
			},
			failAdvance:  10 * time.Second,
			failBreached: false,
			failVal:      40,
			wantState:    StatePending,
			wantVal:      85,
			wantCount:    1,
		},
		{
			name:        "recovery from firing write fails",
			forSec:      0,
			cooldownSec: 300,
			setupSteps: []struct {
				advance  time.Duration
				breached bool
				val      float64
			}{
				{advance: 0, breached: true, val: 91},
			},
			failAdvance:  20 * time.Second,
			failBreached: false,
			failVal:      40,
			wantState:    StateFiring,
			wantVal:      91,
			wantCount:    1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dbStore, err := db.Open(context.Background(), t.TempDir())
			if err != nil {
				t.Fatalf("db.Open: %v", err)
			}
			defer dbStore.Close()

			ctx := context.Background()
			ruleStore := NewRuleStore(dbStore.Config)
			created, err := ruleStore.CreateRule(ctx, AlertRule{
				Name:           "Write Fail Rule",
				Kind:           "metric",
				Enabled:        true,
				Severity:       "critical",
				Target:         "host",
				ConditionJSON:  `{"metric":"cpu_pct","operator":">","threshold":80.0}`,
				ForSec:         tc.forSec,
				CooldownSec:    tc.cooldownSec,
				Channels:       []string{"discord"},
				NotifyRecovery: true,
			})
			if err != nil {
				t.Fatalf("CreateRule: %v", err)
			}

			cache := NewRuleCache(ruleStore)
			if err := cache.Reload(ctx); err != nil {
				t.Fatalf("Reload: %v", err)
			}
			compiled := cache.Snapshot().ByID[created.ID]

			clock := newFakeClock(time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC))
			disp := &mockDispatcher{}
			sm := NewStateMachine(cache, ruleStore, dbStore.Config, disp, clock)

			for _, step := range tc.setupSteps {
				clock.Advance(step.advance)
				sm.Observe(ctx, EvalObservation{
					Rule:     compiled,
					Target:   "host",
					Breached: step.breached,
					Value:    step.val,
					Summary:  "setup",
					At:       clock.Now(),
				})
			}
			disp.Clear()

			// Force subsequent ExecWrite calls to fail by closing the single-writer queue.
			if err := dbStore.Config.Writer.Close(ctx); err != nil {
				t.Fatalf("Writer.Close: %v", err)
			}

			clock.Advance(tc.failAdvance)
			sm.Observe(ctx, EvalObservation{
				Rule:     compiled,
				Target:   "host",
				Breached: tc.failBreached,
				Value:    tc.failVal,
				Summary:  "failed write",
				At:       clock.Now(),
			})

			if len(disp.Notifications()) != 0 {
				t.Fatalf("expected 0 notifications when ExecWrite fails, got %+v", disp.Notifications())
			}

			states := sm.AllStates()
			if len(states) != tc.wantCount {
				t.Fatalf("expected %d states after failed ExecWrite, got %+v", tc.wantCount, states)
			}
			if tc.wantCount > 0 {
				if states[0].State != tc.wantState || states[0].LastValue != tc.wantVal {
					t.Fatalf("expected unchanged state=%s val=%.1f, got state=%s val=%.1f",
						tc.wantState, tc.wantVal, states[0].State, states[0].LastValue)
				}
			}
		})
	}
}

func TestStateMachine_OnRulesSwappedBatchPurge(t *testing.T) {
	dbStore, err := db.Open(context.Background(), t.TempDir())
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer dbStore.Close()

	ctx := context.Background()
	ruleStore := NewRuleStore(dbStore.Config)

	mkRule := func(name, target string, forSec int) AlertRule {
		r, err := ruleStore.CreateRule(ctx, AlertRule{
			Name:          name,
			Kind:          "metric",
			Enabled:       true,
			Severity:      "critical",
			Target:        target,
			ConditionJSON: `{"metric":"cpu_pct","operator":">","threshold":80.0}`,
			ForSec:        forSec,
			CooldownSec:   300,
			Channels:      []string{"discord"},
		})
		if err != nil {
			t.Fatalf("CreateRule(%s): %v", name, err)
		}
		return r
	}

	rDeleted := mkRule("Deleted Rule", "container:*", 0)
	rDisabled := mkRule("Disabled Rule", "host", 0)
	rUpdated := mkRule("Updated Rule", "disk:*", 60)
	rUntouched := mkRule("Untouched Rule", "host", 0)

	cache := NewRuleCache(ruleStore)
	if err := cache.Reload(ctx); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	snap := cache.Snapshot()

	clock := newFakeClock(time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC))
	disp := &mockDispatcher{}
	sm := NewStateMachine(cache, ruleStore, dbStore.Config, disp, clock)

	// Fire two targets on deleted rule, one on disabled rule, pending on updated rule, firing on untouched rule.
	sm.Observe(ctx, EvalObservation{Rule: snap.ByID[rDeleted.ID], Target: "container:a", Breached: true, Value: 90, At: clock.Now()})
	sm.Observe(ctx, EvalObservation{Rule: snap.ByID[rDeleted.ID], Target: "container:b", Breached: true, Value: 91, At: clock.Now()})
	sm.Observe(ctx, EvalObservation{Rule: snap.ByID[rDisabled.ID], Target: "host", Breached: true, Value: 92, At: clock.Now()})
	sm.Observe(ctx, EvalObservation{Rule: snap.ByID[rUpdated.ID], Target: "disk:/", Breached: true, Value: 93, At: clock.Now()})
	sm.Observe(ctx, EvalObservation{Rule: snap.ByID[rUntouched.ID], Target: "host", Breached: true, Value: 94, At: clock.Now()})

	if len(sm.AllStates()) != 5 {
		t.Fatalf("expected 5 tracked states before swap, got %d", len(sm.AllStates()))
	}

	// Mutate DB rules directly via DeleteRule / SetRuleEnabled / UpdateRule without triggering Reload yet.
	if err := ruleStore.DeleteRule(ctx, rDeleted.ID); err != nil {
		t.Fatalf("DeleteRule: %v", err)
	}
	if err := ruleStore.SetRuleEnabled(ctx, rDisabled.ID, false); err != nil {
		t.Fatalf("SetRuleEnabled: %v", err)
	}
	rUpdated.ForSec = 120
	if _, err := ruleStore.UpdateRule(ctx, rUpdated); err != nil {
		t.Fatalf("UpdateRule: %v", err)
	}

	// Reload triggers OnRulesSwapped, which must batch all 4 purged states + 3 event resolves into ONE ExecWrite.
	beforeWrites := dbStore.Config.Writer.Stats().Executed
	if err := cache.Reload(ctx); err != nil {
		t.Fatalf("Reload after mutations: %v", err)
	}
	writeDelta := dbStore.Config.Writer.Stats().Executed - beforeWrites
	if writeDelta != 1 {
		t.Fatalf("expected exactly 1 batched ExecWrite in OnRulesSwapped, got %d", writeDelta)
	}

	remaining := sm.AllStates()
	if len(remaining) != 1 || remaining[0].RuleID != rUntouched.ID {
		t.Fatalf("expected only untouched rule %d remaining, got %+v", rUntouched.ID, remaining)
	}

	events, err := ruleStore.ListAlertEvents(ctx, EventFilter{})
	if err != nil {
		t.Fatalf("ListAlertEvents: %v", err)
	}
	var openCount, resolvedCount int
	for _, ev := range events {
		switch ev.State {
		case "firing":
			openCount++
			if ev.RuleID != rUntouched.ID {
				t.Errorf("unexpected still-firing event for rule %d", ev.RuleID)
			}
		case "resolved":
			resolvedCount++
		}
	}
	if openCount != 1 || resolvedCount != 3 {
		t.Fatalf("expected 1 open and 3 resolved events, got open=%d resolved=%d", openCount, resolvedCount)
	}
}

func TestStateMachine_StaleObservationDropped(t *testing.T) {
	tests := []struct {
		name         string
		mutateCache  func(t *testing.T, ctx context.Context, store *RuleStore, cache *RuleCache, rule AlertRule, stale *CompiledRule) *CompiledRule
		wantAccepted bool
	}{
		{
			name: "deleted rule observation dropped",
			mutateCache: func(t *testing.T, ctx context.Context, store *RuleStore, cache *RuleCache, rule AlertRule, stale *CompiledRule) *CompiledRule {
				if err := store.DeleteRule(ctx, rule.ID); err != nil {
					t.Fatalf("DeleteRule: %v", err)
				}
				if err := cache.Reload(ctx); err != nil {
					t.Fatalf("Reload: %v", err)
				}
				return stale
			},
			wantAccepted: false,
		},
		{
			name: "disabled rule observation dropped",
			mutateCache: func(t *testing.T, ctx context.Context, store *RuleStore, cache *RuleCache, rule AlertRule, stale *CompiledRule) *CompiledRule {
				if err := store.SetRuleEnabled(ctx, rule.ID, false); err != nil {
					t.Fatalf("SetRuleEnabled: %v", err)
				}
				if err := cache.Reload(ctx); err != nil {
					t.Fatalf("Reload: %v", err)
				}
				return stale
			},
			wantAccepted: false,
		},
		{
			name: "older UpdatedAt observation dropped",
			mutateCache: func(t *testing.T, ctx context.Context, store *RuleStore, cache *RuleCache, rule AlertRule, stale *CompiledRule) *CompiledRule {
				rule.ForSec = 10
				if _, err := store.UpdateRule(ctx, rule); err != nil {
					t.Fatalf("UpdateRule: %v", err)
				}
				if err := cache.Reload(ctx); err != nil {
					t.Fatalf("Reload: %v", err)
				}
				olderCopy := *stale
				olderCopy.UpdatedAt = cache.Snapshot().ByID[rule.ID].UpdatedAt.Add(-2 * time.Second)
				return &olderCopy
			},
			wantAccepted: false,
		},
		{
			name: "matching live rule accepted",
			mutateCache: func(t *testing.T, ctx context.Context, store *RuleStore, cache *RuleCache, rule AlertRule, stale *CompiledRule) *CompiledRule {
				return stale
			},
			wantAccepted: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dbStore, err := db.Open(context.Background(), t.TempDir())
			if err != nil {
				t.Fatalf("db.Open: %v", err)
			}
			defer dbStore.Close()

			ctx := context.Background()
			ruleStore := NewRuleStore(dbStore.Config)
			rule, err := ruleStore.CreateRule(ctx, AlertRule{
				Name:          "Stale Check Rule",
				Kind:          "metric",
				Enabled:       true,
				Severity:      "critical",
				Target:        "host",
				ConditionJSON: `{"metric":"cpu_pct","operator":">","threshold":80.0}`,
				ForSec:        0,
				CooldownSec:   300,
				Channels:      []string{"discord"},
			})
			if err != nil {
				t.Fatalf("CreateRule: %v", err)
			}

			cache := NewRuleCache(ruleStore)
			if err := cache.Reload(ctx); err != nil {
				t.Fatalf("Reload: %v", err)
			}
			staleRule := cache.Snapshot().ByID[rule.ID]

			clock := newFakeClock(time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC))
			disp := &mockDispatcher{}
			sm := NewStateMachine(cache, ruleStore, dbStore.Config, disp, clock)

			obsRule := tc.mutateCache(t, ctx, ruleStore, cache, rule, staleRule)
			sm.Observe(ctx, EvalObservation{
				Rule:     obsRule,
				Target:   "host",
				Breached: true,
				Value:    95,
				Summary:  "cpu 95%",
				At:       clock.Now(),
			})

			gotCount := len(sm.AllStates())
			gotNotifs := len(disp.Notifications())
			if tc.wantAccepted {
				if gotCount != 1 || gotNotifs != 1 {
					t.Fatalf("expected observation accepted (1 state, 1 notif), got states=%d notifs=%d", gotCount, gotNotifs)
				}
			} else {
				if gotCount != 0 || gotNotifs != 0 {
					t.Fatalf("expected stale observation dropped (0 states, 0 notifs), got states=%d notifs=%d", gotCount, gotNotifs)
				}
			}
		})
	}
}

func TestCrashLoopNotificationSuppressedWithinCooldown(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC)
	clock := newFakeClock(t0)
	disp := &mockDispatcher{}
	sm := NewStateMachine(nil, nil, nil, disp, clock)

	rule := &CompiledRule{
		AlertRule: AlertRule{
			ID:             501,
			Name:           "Container Down / Exited",
			Kind:           "container",
			Enabled:        true,
			Severity:       "critical",
			Target:         "container:*",
			ForSec:         0,
			CooldownSec:    300,
			Channels:       []string{"discord"},
			NotifyRecovery: true,
		},
		ContainerCond: &ContainerCondition{Events: []string{"die", "down"}, Threshold: 1, WindowSec: 0},
	}

	observe := func(breached bool, summary string) {
		sm.Observe(ctx, EvalObservation{
			Rule:     rule,
			Target:   "container:app",
			Breached: breached,
			Value:    1,
			Summary:  summary,
			At:       clock.Now(),
		})
	}

	// t=0: die -> firing notification.
	observe(true, "container app received die event")
	if len(disp.Notifications()) != 1 || disp.Notifications()[0].State != "firing" {
		t.Fatalf("t=0 expected 1 firing notification, got %+v", disp.Notifications())
	}

	// t=10: start -> resolved notification.
	clock.Advance(10 * time.Second)
	observe(false, "container app started")
	if len(disp.Notifications()) != 2 || disp.Notifications()[1].State != "resolved" {
		t.Fatalf("t=10 expected 1 resolved notification, got %+v", disp.Notifications())
	}

	// t=20: die within cooldown -> state fires but no notification.
	clock.Advance(10 * time.Second)
	observe(true, "container app received die event")
	if len(disp.Notifications()) != 2 {
		t.Fatalf("t=20 expected notification suppressed within cooldown, got %+v", disp.Notifications())
	}
	if len(sm.ActiveAlerts()) != 1 {
		t.Fatalf("t=20 expected alert tracked as firing, got %+v", sm.ActiveAlerts())
	}

	// t=30: start -> suppressed incident sends no recovery notification.
	clock.Advance(10 * time.Second)
	observe(false, "container app started")
	if len(disp.Notifications()) != 2 {
		t.Fatalf("t=30 expected suppressed recovery notification, got %+v", disp.Notifications())
	}

	// t=350: cooldown elapsed -> next die notifies again.
	clock.Advance(320 * time.Second)
	observe(true, "container app received die event")
	if len(disp.Notifications()) != 3 || disp.Notifications()[2].State != "firing" {
		t.Fatalf("t=350 expected firing notification after cooldown, got %+v", disp.Notifications())
	}
}

func TestOnRulesSwappedSendsRecoveryWhenNotifyRecoveryEnabled(t *testing.T) {
	ctx := context.Background()
	dbStore, err := db.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer dbStore.Close()

	ruleStore := NewRuleStore(dbStore.Config)
	rule, err := ruleStore.CreateRule(ctx, AlertRule{
		Name:           "disk full recovery on disable",
		Kind:           "metric",
		Enabled:        true,
		Severity:       "critical",
		Target:         "disk:/",
		ConditionJSON:  `{"metric":"disk_used_pct","operator":">=","threshold":90.0}`,
		ForSec:         0,
		CooldownSec:    300,
		Channels:       []string{"discord"},
		NotifyRecovery: true,
	})
	if err != nil {
		t.Fatalf("create rule: %v", err)
	}
	cache := NewRuleCache(ruleStore)
	if err := cache.Reload(ctx); err != nil {
		t.Fatalf("cache.Reload: %v", err)
	}

	t0 := time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC)
	clock := newFakeClock(t0)
	disp := &mockDispatcher{}
	sm := NewStateMachine(cache, ruleStore, dbStore.Config, disp, clock)
	compiled := cache.Snapshot().ByID[rule.ID]

	sm.Observe(ctx, EvalObservation{
		Rule:     compiled,
		Target:   "disk:/",
		Breached: true,
		Value:    95,
		Summary:  "disk full",
		At:       t0,
	})
	if len(disp.Notifications()) != 1 || len(sm.ActiveAlerts()) != 1 {
		t.Fatalf("expected firing alert before disable, got notifs=%d active=%d", len(disp.Notifications()), len(sm.ActiveAlerts()))
	}

	rule.Enabled = false
	if _, err := ruleStore.UpdateRule(ctx, rule); err != nil {
		t.Fatalf("UpdateRule: %v", err)
	}
	if err := cache.Reload(ctx); err != nil {
		t.Fatalf("cache.Reload: %v", err)
	}

	notifs := disp.Notifications()
	if len(notifs) != 2 || notifs[1].State != "resolved" {
		t.Fatalf("expected recovery notification on rule disable, got %+v", notifs)
	}
	if len(sm.ActiveAlerts()) != 0 {
		t.Fatalf("expected active alert purged, got %+v", sm.ActiveAlerts())
	}
	events, err := ruleStore.ListAlertEvents(ctx, EventFilter{RuleID: rule.ID})
	if err != nil {
		t.Fatalf("ListAlertEvents: %v", err)
	}
	if len(events) != 1 || events[0].State != "resolved" || events[0].Resolved == 0 {
		t.Fatalf("expected resolved alert_event, got %+v", events)
	}
}

func TestSeverityEscalationPreservesStateOnRuleEdit(t *testing.T) {
	ctx := context.Background()
	dbStore, err := db.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer dbStore.Close()

	ruleStore := NewRuleStore(dbStore.Config)
	rule, err := ruleStore.CreateRule(ctx, AlertRule{
		Name:          "cpu escalation",
		Kind:          "metric",
		Enabled:       true,
		Severity:      "warning",
		Target:        "host",
		ConditionJSON: `{"metric":"cpu_pct","operator":">","threshold":85.0}`,
		ForSec:        0,
		CooldownSec:   300,
		Channels:      []string{"discord"},
	})
	if err != nil {
		t.Fatalf("create rule: %v", err)
	}
	cache := NewRuleCache(ruleStore)
	if err := cache.Reload(ctx); err != nil {
		t.Fatalf("cache.Reload: %v", err)
	}

	t0 := time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC)
	clock := newFakeClock(t0)
	disp := &mockDispatcher{}
	sm := NewStateMachine(cache, ruleStore, dbStore.Config, disp, clock)

	sm.Observe(ctx, EvalObservation{
		Rule:     cache.Snapshot().ByID[rule.ID],
		Target:   "host",
		Breached: true,
		Value:    90,
		Summary:  "cpu 90",
		At:       t0,
	})
	before := sm.ActiveAlerts()
	if len(before) != 1 || before[0].State != StateFiring || before[0].ActiveEventID == 0 {
		t.Fatalf("expected firing alert with event ID, got %+v", before)
	}
	initialEventID := before[0].ActiveEventID

	rule.Severity = "critical"
	if _, err := ruleStore.UpdateRule(ctx, rule); err != nil {
		t.Fatalf("UpdateRule: %v", err)
	}
	if err := cache.Reload(ctx); err != nil {
		t.Fatalf("cache.Reload: %v", err)
	}

	afterEdit := sm.ActiveAlerts()
	if len(afterEdit) != 1 || afterEdit[0].ActiveEventID != initialEventID {
		t.Fatalf("expected state preserved across severity edit, got %+v", afterEdit)
	}

	clock.Advance(10 * time.Second)
	sm.Observe(ctx, EvalObservation{
		Rule:     cache.Snapshot().ByID[rule.ID],
		Target:   "host",
		Breached: true,
		Value:    95,
		Summary:  "cpu 95",
		At:       clock.Now(),
	})

	notifs := disp.Notifications()
	if len(notifs) != 2 || notifs[1].State != "firing" || notifs[1].Severity != "critical" {
		t.Fatalf("expected escalation notification at critical, got %+v", notifs)
	}
	final := sm.ActiveAlerts()
	if len(final) != 1 || final[0].ActiveEventID != initialEventID || final[0].NotifiedSev != "critical" {
		t.Fatalf("expected same incident escalated to critical, got %+v", final)
	}
}
