package alert

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dale-tomson/Tarsier/internal/db"
	"github.com/dale-tomson/Tarsier/internal/model"
)

const (
	stateWriteTimeout      = 5 * time.Second
	maxRecentNotifyEntries = MaxRulesCount * 32
)

func withWriteTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithTimeout(ctx, stateWriteTimeout)
}

// AlertState defines the lifecycle state of a rule target.
type AlertState string

const (
	StateOK       AlertState = "ok"
	StatePending  AlertState = "pending"
	StateFiring   AlertState = "firing"
	StateResolved AlertState = "resolved"
)

// StateKey identifies a tracked alert state uniquely by rule ID and target.
type StateKey struct {
	RuleID int64
	Target string
}

// RuleTargetState encapsulates the live in-memory state of an alert rule target.
type RuleTargetState struct {
	RuleID        int64             `json:"rule_id"`
	RuleName      string            `json:"rule_name"`
	Target        string            `json:"target"`
	State         AlertState        `json:"state"`
	Severity      string            `json:"severity"`
	Since         int64             `json:"since"`
	LastFired     int64             `json:"last_fired"`
	LastNotified  int64             `json:"last_notified"`
	NotifiedSev   string            `json:"notified_sev"`
	ActiveEventID int64             `json:"active_event_id"`
	LastValue     float64           `json:"last_value"`
	LastSummary   string            `json:"last_summary"`
	LastDetails   map[string]string `json:"last_details"`
}

// ActiveStateProvider exposes currently tracked non-OK alert states for evaluator reconciliation.
type ActiveStateProvider interface {
	AllStates() []RuleTargetState
}

// NotificationDispatcher defines the interface for dispatching notifications.
type NotificationDispatcher interface {
	Dispatch(channels []string, n Notification)
}

type activeStateChecker interface {
	HasActiveState(ruleID int64, target string) bool
}

// StateMachine manages the lifecycle transitions, cooldown suppressions,
// and database persistence for alert observations.
type StateMachine struct {
	ruleCache      *RuleCache
	ruleStore      *RuleStore
	dbHandle       *db.Handle
	dispatcher     NotificationDispatcher
	clock          model.Clock
	mu             sync.RWMutex
	states         map[StateKey]*RuleTargetState
	recentNotify   map[StateKey]int64
	fireSuppressed map[StateKey]bool
}

// NewStateMachine creates a new Alert State Machine.
func NewStateMachine(cache *RuleCache, store *RuleStore, dbHandle *db.Handle, disp NotificationDispatcher, clock model.Clock) *StateMachine {
	if clock == nil {
		clock = model.SystemClock{}
	}
	sm := &StateMachine{
		ruleCache:      cache,
		ruleStore:      store,
		dbHandle:       dbHandle,
		dispatcher:     disp,
		clock:          clock,
		states:         make(map[StateKey]*RuleTargetState),
		recentNotify:   make(map[StateKey]int64),
		fireSuppressed: make(map[StateKey]bool),
	}

	// Wire OnSwap callback into ruleCache if provided
	if cache != nil {
		cache.AddOnSwap(sm.OnRulesSwapped)
	}

	return sm
}

// Observe implements ObservationSink. It processes an evaluation observation and transitions state.
func (sm *StateMachine) Observe(ctx context.Context, obs EvalObservation) {
	if obs.Rule == nil {
		return
	}

	nowSec := obs.At.UTC().Unix()
	if nowSec <= 0 {
		nowSec = sm.clock.Now().UTC().Unix()
	}

	key := StateKey{
		RuleID: obs.Rule.ID,
		Target: obs.Target,
	}

	sm.mu.Lock()
	defer sm.mu.Unlock()

	if sm.ruleCache != nil {
		snap := sm.ruleCache.Snapshot()
		if snap == nil {
			return
		}
		liveRule, exists := snap.ByID[obs.Rule.ID]
		if !exists || liveRule == nil || liveRule.ID != obs.Rule.ID || !liveRule.Enabled {
			return
		}
		if obs.Rule.UpdatedAt.Before(liveRule.UpdatedAt) {
			return
		}
	}

	st, exists := sm.states[key]
	if !exists && !obs.Breached {
		// Target is healthy and has no pending/firing state; do not store StateOK.
		return
	}

	var base RuleTargetState
	if exists {
		base = *st
	} else {
		base = RuleTargetState{
			RuleID:   obs.Rule.ID,
			RuleName: obs.Rule.Name,
			Target:   obs.Target,
			State:    StateOK,
			Severity: obs.Rule.Severity,
			Since:    nowSec,
		}
	}

	if obs.Breached {
		sm.handleBreach(ctx, obs, base, nowSec, key)
	} else {
		sm.handleRecovery(ctx, obs, base, nowSec, key)
	}
}

func (sm *StateMachine) commitState(key StateKey, next *RuleTargetState) {
	if existing, ok := sm.states[key]; ok {
		*existing = *next
		return
	}
	copied := *next
	sm.states[key] = &copied
}

func (sm *StateMachine) handleBreach(ctx context.Context, obs EvalObservation, next RuleTargetState, nowSec int64, key StateKey) {
	next.RuleName = obs.Rule.Name
	next.Severity = obs.Rule.Severity
	next.LastValue = obs.Value
	next.LastSummary = obs.Summary
	next.LastDetails = obs.Details

	switch next.State {
	case StateOK:
		if obs.Rule.ForSec > 0 {
			// Transition to Pending
			next.State = StatePending
			next.Since = nowSec
			if err := sm.persistState(ctx, &next); err != nil {
				log.Printf("[alert] failed to persist pending state for rule %d target %s: %v", key.RuleID, key.Target, err)
				return
			}
			sm.commitState(key, &next)
		} else {
			// Instant fire
			sm.transitionToFiring(ctx, obs, &next, nowSec, key)
		}

	case StatePending:
		// Check if sustained duration condition satisfied
		if nowSec-next.Since >= int64(obs.Rule.ForSec) {
			sm.transitionToFiring(ctx, obs, &next, nowSec, key)
		} else {
			if err := sm.persistState(ctx, &next); err != nil {
				log.Printf("[alert] failed to persist pending state update for rule %d target %s: %v", key.RuleID, key.Target, err)
				return
			}
			sm.commitState(key, &next)
		}

	case StateFiring:
		// Ongoing breach: check cooldown & severity escalation
		cooldownSatisfied := obs.Rule.CooldownSec > 0 && (nowSec-next.LastNotified) >= int64(obs.Rule.CooldownSec)
		severityEscalated := severityRank(obs.Rule.Severity) > severityRank(next.NotifiedSev)
		shouldNotify := cooldownSatisfied || severityEscalated

		if shouldNotify {
			next.LastNotified = nowSec
			next.NotifiedSev = obs.Rule.Severity
		}

		if err := sm.persistState(ctx, &next); err != nil {
			log.Printf("[alert] failed to persist firing state update for rule %d target %s: %v", key.RuleID, key.Target, err)
			return
		}
		sm.commitState(key, &next)

		if shouldNotify {
			sm.dispatchNotification(obs, &next, "firing")
		}
	}
}

func (sm *StateMachine) transitionToFiring(ctx context.Context, obs EvalObservation, next *RuleTargetState, nowSec int64, key StateKey) {
	next.State = StateFiring
	next.Since = nowSec
	next.LastFired = nowSec
	next.LastNotified = nowSec
	next.NotifiedSev = obs.Rule.Severity

	if sm.dbHandle != nil {
		detailsBytes, err := json.Marshal(obs.Details)
		if err != nil {
			detailsBytes = []byte("{}")
		}

		writeCtx, cancel := withWriteTimeout(ctx)
		defer cancel()

		err = sm.dbHandle.ExecWrite(writeCtx, func(ctx context.Context, tx *sql.Tx) error {
			if sm.ruleStore != nil {
				eventID, err := insertAlertEventTx(ctx, tx, AlertEvent{
					RuleID:       obs.Rule.ID,
					RuleName:     obs.Rule.Name,
					Target:       obs.Target,
					Severity:     obs.Rule.Severity,
					State:        "firing",
					Started:      nowSec,
					Resolved:     0,
					Summary:      obs.Summary,
					DetailsJSON:  string(detailsBytes),
					NotifyStatus: "pending",
					CreatedAt:    time.Unix(nowSec, 0).UTC(),
				})
				if err != nil {
					return err
				}
				next.ActiveEventID = eventID
			}
			return upsertAlertRuleStateTx(ctx, tx, next)
		})
		if err != nil {
			log.Printf("[alert] failed to persist firing transition for rule %d target %s: %v", key.RuleID, key.Target, err)
			return
		}
	}

	sm.commitState(key, next)

	suppressed := false
	if obs.Rule.CooldownSec > 0 {
		if prevTS, ok := sm.recentNotify[key]; ok && (nowSec-prevTS) < int64(obs.Rule.CooldownSec) {
			suppressed = true
		}
	}
	if suppressed {
		sm.fireSuppressed[key] = true
		return
	}
	delete(sm.fireSuppressed, key)
	sm.recordRecentNotify(key, nowSec)
	sm.dispatchNotification(obs, next, "firing")
}

func (sm *StateMachine) handleRecovery(ctx context.Context, obs EvalObservation, st RuleTargetState, nowSec int64, key StateKey) {
	switch st.State {
	case StatePending:
		// Transient blip cleared before for_sec: reset to OK with zero notifications
		if err := sm.deleteStateDB(ctx, key); err != nil {
			log.Printf("[alert] failed to delete pending state for rule %d target %s: %v", key.RuleID, key.Target, err)
			return
		}
		delete(sm.states, key)

	case StateFiring:
		if sm.dbHandle != nil {
			writeCtx, cancel := withWriteTimeout(ctx)
			defer cancel()

			err := sm.dbHandle.ExecWrite(writeCtx, func(ctx context.Context, tx *sql.Tx) error {
				if sm.ruleStore != nil && st.ActiveEventID > 0 {
					if err := updateAlertEventResolvedTx(ctx, tx, st.ActiveEventID, nowSec); err != nil {
						return err
					}
				}
				return deleteAlertRuleStateTx(ctx, tx, key)
			})
			if err != nil {
				log.Printf("[alert] failed to persist recovery for rule %d target %s: %v", key.RuleID, key.Target, err)
				return
			}
		}

		delete(sm.states, key)
		suppressed := sm.fireSuppressed[key]
		delete(sm.fireSuppressed, key)
		if obs.Rule.NotifyRecovery && !suppressed {
			sm.recordRecentNotify(key, nowSec)
			sm.dispatchNotification(obs, &st, "resolved")
		}

	case StateOK:
		// Prune any orphaned healthy state from memory and DB
		if err := sm.deleteStateDB(ctx, key); err != nil {
			log.Printf("[alert] failed to delete ok state for rule %d target %s: %v", key.RuleID, key.Target, err)
			return
		}
		delete(sm.states, key)
	}
}

func (sm *StateMachine) dispatchNotification(obs EvalObservation, st *RuleTargetState, stateStr string) {
	if sm.dispatcher == nil || len(obs.Rule.Channels) == 0 {
		return
	}

	n := Notification{
		EventID:  st.ActiveEventID,
		Rule:     obs.Rule.Name,
		Target:   obs.Target,
		Severity: obs.Rule.Severity,
		State:    stateStr,
		Summary:  obs.Summary,
		Details:  obs.Details,
		At:       time.Unix(obs.At.UTC().Unix(), 0).UTC(),
	}

	sm.dispatcher.Dispatch(obs.Rule.Channels, n)
}

func (sm *StateMachine) persistState(ctx context.Context, st *RuleTargetState) error {
	if sm.dbHandle == nil {
		return nil
	}

	writeCtx, cancel := withWriteTimeout(ctx)
	defer cancel()

	return sm.dbHandle.ExecWrite(writeCtx, func(ctx context.Context, tx *sql.Tx) error {
		return upsertAlertRuleStateTx(ctx, tx, st)
	})
}

func (sm *StateMachine) deleteStateDB(ctx context.Context, key StateKey) error {
	if sm.dbHandle == nil {
		return nil
	}

	writeCtx, cancel := withWriteTimeout(ctx)
	defer cancel()

	return sm.dbHandle.ExecWrite(writeCtx, func(ctx context.Context, tx *sql.Tx) error {
		return deleteAlertRuleStateTx(ctx, tx, key)
	})
}

func upsertAlertRuleStateTx(ctx context.Context, tx *sql.Tx, st *RuleTargetState) error {
	detailsBytes, err := json.Marshal(st.LastDetails)
	if err != nil {
		detailsBytes = []byte("{}")
	}

	query := `
		INSERT INTO alert_rule_state (
			rule_id, target, state, since, last_fired, last_notified,
			notified_sev, active_event_id, value, summary, details_json
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(rule_id, target) DO UPDATE SET
			state = excluded.state,
			since = excluded.since,
			last_fired = excluded.last_fired,
			last_notified = excluded.last_notified,
			notified_sev = excluded.notified_sev,
			active_event_id = excluded.active_event_id,
			value = excluded.value,
			summary = excluded.summary,
			details_json = excluded.details_json
	`
	_, execErr := tx.ExecContext(ctx, query,
		st.RuleID, st.Target, string(st.State), st.Since, st.LastFired, st.LastNotified,
		st.NotifiedSev, st.ActiveEventID, st.LastValue, st.LastSummary, string(detailsBytes),
	)
	return execErr
}

func deleteAlertRuleStateTx(ctx context.Context, tx *sql.Tx, key StateKey) error {
	_, err := tx.ExecContext(ctx,
		"DELETE FROM alert_rule_state WHERE rule_id = ? AND target = ?",
		key.RuleID, key.Target,
	)
	return err
}

// Restore loads persistent alert states from config.db on startup.
func (sm *StateMachine) Restore(ctx context.Context) error {
	if sm.dbHandle == nil {
		return nil
	}

	query := `
		SELECT rule_id, target, state, since, last_fired, last_notified,
		       notified_sev, active_event_id, value, summary, details_json
		FROM alert_rule_state
	`
	rows, err := sm.dbHandle.QueryRO().QueryContext(ctx, query)
	if err != nil {
		return fmt.Errorf("restore alert states: %w", err)
	}
	defer rows.Close()

	var snap *RuleSet
	if sm.ruleCache != nil {
		snap = sm.ruleCache.Snapshot()
	}

	sm.mu.Lock()
	defer sm.mu.Unlock()

	for rows.Next() {
		var st RuleTargetState
		var stateStr string
		var detailsJSON string

		if err := rows.Scan(
			&st.RuleID, &st.Target, &stateStr, &st.Since, &st.LastFired, &st.LastNotified,
			&st.NotifiedSev, &st.ActiveEventID, &st.LastValue, &st.LastSummary, &detailsJSON,
		); err != nil {
			return fmt.Errorf("scan alert state: %w", err)
		}

		st.State = AlertState(stateStr)
		if st.State == StateOK {
			continue
		}
		if len(detailsJSON) > 0 {
			_ = json.Unmarshal([]byte(detailsJSON), &st.LastDetails)
		}

		// Filter out rules no longer active or enabled
		if snap != nil {
			rule := snap.ByID[st.RuleID]
			if rule == nil || !rule.Enabled {
				continue
			}
			st.RuleName = rule.Name
			st.Severity = rule.Severity
		}

		key := StateKey{RuleID: st.RuleID, Target: st.Target}
		sm.states[key] = &st
	}

	return rows.Err()
}

type swapPurgeItem struct {
	key           StateKey
	activeEventID int64
	channels      []string
	notification  *Notification
}

// OnRulesSwapped cleans up any stale state when rules are updated, disabled, or deleted.
func (sm *StateMachine) OnRulesSwapped(oldSet, newSet *RuleSet) {
	if newSet == nil {
		return
	}

	nowSec := sm.clock.Now().UTC().Unix()

	sm.mu.Lock()

	var toPurge []swapPurgeItem
	for key, st := range sm.states {
		newRule, exists := newSet.ByID[key.RuleID]
		shouldPurge := false

		if !exists || newRule == nil || !newRule.Enabled {
			shouldPurge = true
		} else if oldSet != nil {
			if oldRule, oldExists := oldSet.ByID[key.RuleID]; oldExists && ruleChanged(oldRule, newRule) {
				shouldPurge = true
			}
		}

		if shouldPurge {
			var eventID int64
			if st.State == StateFiring && st.ActiveEventID > 0 && sm.ruleStore != nil {
				eventID = st.ActiveEventID
			}
			item := swapPurgeItem{
				key:           key,
				activeEventID: eventID,
			}
			if st.State == StateFiring && oldSet != nil {
				if oldRule := oldSet.ByID[key.RuleID]; oldRule != nil && oldRule.NotifyRecovery {
					item.channels = oldRule.Channels
					item.notification = &Notification{
						EventID:  eventID,
						Rule:     oldRule.Name,
						Target:   key.Target,
						Severity: oldRule.Severity,
						State:    "resolved",
						Summary:  fmt.Sprintf("alert %q resolved (rule updated or disabled)", oldRule.Name),
						At:       time.Unix(nowSec, 0).UTC(),
					}
				}
			}
			toPurge = append(toPurge, item)
		}
	}

	if len(toPurge) == 0 {
		sm.mu.Unlock()
		return
	}

	var dbErr error
	if sm.dbHandle != nil {
		ctx, cancel := context.WithTimeout(context.Background(), stateWriteTimeout)
		defer cancel()

		dbErr = sm.dbHandle.ExecWrite(ctx, func(ctx context.Context, tx *sql.Tx) error {
			for _, item := range toPurge {
				if err := deleteAlertRuleStateTx(ctx, tx, item.key); err != nil {
					return err
				}
				if item.activeEventID > 0 {
					if err := updateAlertEventResolvedTx(ctx, tx, item.activeEventID, nowSec); err != nil {
						return err
					}
				}
			}
			return nil
		})
	}
	if dbErr == nil {
		for _, item := range toPurge {
			delete(sm.states, item.key)
			delete(sm.recentNotify, item.key)
			delete(sm.fireSuppressed, item.key)
		}
	}
	sm.mu.Unlock()

	if dbErr != nil {
		log.Printf("[alert] failed to purge swapped rule states: %v", dbErr)
		return
	}

	if sm.dispatcher != nil {
		for _, item := range toPurge {
			if item.notification != nil && len(item.channels) > 0 {
				sm.dispatcher.Dispatch(item.channels, *item.notification)
			}
		}
	}
}

// recordRecentNotify stores the last notification timestamp for key, keeping the map bounded.
func (sm *StateMachine) recordRecentNotify(key StateKey, ts int64) {
	if len(sm.recentNotify) >= maxRecentNotifyEntries {
		cutoff := ts - int64(MaxCooldownSec)
		for k, v := range sm.recentNotify {
			if v < cutoff {
				delete(sm.recentNotify, k)
			}
		}
		if len(sm.recentNotify) >= maxRecentNotifyEntries {
			var oldestKey StateKey
			oldestTS := int64(math.MaxInt64)
			for k, v := range sm.recentNotify {
				if v < oldestTS {
					oldestTS = v
					oldestKey = k
				}
			}
			delete(sm.recentNotify, oldestKey)
		}
	}
	sm.recentNotify[key] = ts
}

// ActiveAlerts returns all currently firing alert states ordered newest LastFired first.
func (sm *StateMachine) ActiveAlerts() []RuleTargetState {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	var firing []RuleTargetState
	for _, st := range sm.states {
		if st.State == StateFiring {
			firing = append(firing, *st)
		}
	}

	sort.Slice(firing, func(i, j int) bool {
		return firing[i].LastFired > firing[j].LastFired
	})

	return firing
}

// AllStates returns a copy of all tracked rule target states (excluding StateOK).
func (sm *StateMachine) AllStates() []RuleTargetState {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	var nonOK []RuleTargetState
	for _, st := range sm.states {
		if st.State != StateOK {
			nonOK = append(nonOK, *st)
		}
	}
	return nonOK
}

// HasActiveState returns true if (ruleID, target) currently has a pending or firing state.
func (sm *StateMachine) HasActiveState(ruleID int64, target string) bool {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	st, ok := sm.states[StateKey{RuleID: ruleID, Target: target}]
	return ok && st.State != StateOK
}

func severityRank(s string) int {
	switch strings.ToLower(s) {
	case "critical":
		return 3
	case "warning":
		return 2
	case "info":
		return 1
	default:
		return 0
	}
}
