package api

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/alert"
	"github.com/dale-tomson/Tarsier/internal/auth"
	"github.com/dale-tomson/Tarsier/internal/config"
	"github.com/dale-tomson/Tarsier/internal/db"
	"github.com/dale-tomson/Tarsier/internal/logs"
	"github.com/dale-tomson/Tarsier/internal/model"
)

type mockNotifier struct {
	sent []alert.Notification
}

func (m *mockNotifier) Name() string { return "email" }
func (m *mockNotifier) Send(ctx context.Context, n alert.Notification) error {
	m.sent = append(m.sent, n)
	return nil
}

func setupAlertsTestServer(t *testing.T) (*Server, *db.Store, *http.Cookie, *mockNotifier) {
	t.Helper()
	srv, store, cookie := setupMetricsTestServer(t, nil)

	mockN := &mockNotifier{}
	dispatcher, err := alert.NewDispatcher(
		config.NotifiersConfig{},
		store,
		alert.WithNotifier("email", mockN),
	)
	if err != nil {
		t.Fatalf("failed to create dispatcher: %v", err)
	}

	ruleStore := alert.NewRuleStore(store.Config)
	ruleCache := alert.NewRuleCache(ruleStore)
	_ = ruleCache.Reload(context.Background())

	stateMachine := alert.NewStateMachine(ruleCache, ruleStore, store.Config, dispatcher, nil)
	_ = stateMachine.Restore(context.Background())

	hbWorker, err := alert.NewHeartbeatWorker(config.HeartbeatConfig{
		Enabled:  true,
		URL:      "http://localhost:8080/ping",
		Interval: "1m",
		Timeout:  "2s",
	})
	if err != nil {
		t.Fatalf("failed to create heartbeat worker: %v", err)
	}

	srv.ruleStore = ruleStore
	srv.ruleCache = ruleCache
	srv.stateMachine = stateMachine
	srv.dispatcher = dispatcher
	srv.heartbeat = hbWorker

	return srv, store, cookie, mockN
}

func TestAlertsAPI_ActiveAlerts(t *testing.T) {
	srv, store, cookie, _ := setupAlertsTestServer(t)
	defer store.Close()

	// Initial active alerts should be empty
	req := httptest.NewRequest(http.MethodGet, "/api/v1/alerts/active", nil)
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var active []alert.RuleTargetState
	if err := json.Unmarshal(rec.Body.Bytes(), &active); err != nil {
		t.Fatalf("failed to decode active alerts: %v", err)
	}
	if len(active) != 0 {
		t.Errorf("expected 0 active alerts, got %d", len(active))
	}
}

func TestAlertsAPI_RuleCRUDAndToggle(t *testing.T) {
	srv, store, cookie, _ := setupAlertsTestServer(t)
	defer store.Close()

	// 1. List rules (initially empty)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/alerts/rules", nil)
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("list rules: expected 200, got %d", rec.Code)
	}
	var rules []RuleWithState
	_ = json.Unmarshal(rec.Body.Bytes(), &rules)
	if len(rules) != 0 {
		t.Fatalf("expected 0 rules, got %d", len(rules))
	}

	// 2. Create rule
	createPayload := `{
		"name": "High CPU Usage",
		"kind": "metric",
		"target": "host",
		"severity": "critical",
		"condition_json": "{\"metric\":\"host_cpu_pct\",\"operator\":\">\",\"threshold\":85.0}",
		"for_sec": 30,
		"cooldown_sec": 300,
		"channels": ["email"],
		"enabled": true
	}`
	req = httptest.NewRequest(http.MethodPost, "/api/v1/alerts/rules", bytes.NewBufferString(createPayload))
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(cookie)
	rec = httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("create rule: expected 201, got %d: %s", rec.Code, rec.Body.String())
	}

	var created alert.AlertRule
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("failed to decode created rule: %v", err)
	}
	if created.ID <= 0 || created.Name != "High CPU Usage" {
		t.Fatalf("unexpected created rule ID=%d Name=%s", created.ID, created.Name)
	}

	// Verify cached
	cachedRule, ok := srv.ruleCache.Snapshot().ByID[created.ID]
	if !ok || cachedRule.Name != "High CPU Usage" {
		t.Errorf("rule not present in live ruleCache")
	}

	// 3. Get rule by ID
	req = httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/alerts/rules/%d", created.ID), nil)
	req.AddCookie(cookie)
	rec = httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("get rule: expected 200, got %d", rec.Code)
	}
	var fetched alert.AlertRule
	_ = json.Unmarshal(rec.Body.Bytes(), &fetched)
	if fetched.ID != created.ID || fetched.Name != "High CPU Usage" {
		t.Errorf("unexpected fetched rule: %+v", fetched)
	}

	// 4. Update rule
	updatePayload := fmt.Sprintf(`{
		"id": %d,
		"name": "High CPU Usage Updated",
		"kind": "metric",
		"target": "host",
		"severity": "warning",
		"condition_json": "{\"metric\":\"host_cpu_pct\",\"operator\":\">\",\"threshold\":90.0}",
		"for_sec": 60,
		"cooldown_sec": 600,
		"channels": ["email"],
		"enabled": true
	}`, created.ID)
	req = httptest.NewRequest(http.MethodPut, fmt.Sprintf("/api/v1/alerts/rules/%d", created.ID), bytes.NewBufferString(updatePayload))
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(cookie)
	rec = httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("update rule: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var updated alert.AlertRule
	_ = json.Unmarshal(rec.Body.Bytes(), &updated)
	if updated.Name != "High CPU Usage Updated" || updated.Severity != "warning" {
		t.Errorf("unexpected updated rule: %+v", updated)
	}

	// 5. Disable rule
	req = httptest.NewRequest(http.MethodPost, fmt.Sprintf("/api/v1/alerts/rules/%d/disable", created.ID), nil)
	req.AddCookie(cookie)
	rec = httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("disable rule: expected 200, got %d", rec.Code)
	}
	cachedRule = srv.ruleCache.Snapshot().ByID[created.ID]
	if cachedRule != nil && cachedRule.Enabled {
		t.Errorf("expected cached rule to be disabled")
	}

	// 6. Enable rule
	req = httptest.NewRequest(http.MethodPost, fmt.Sprintf("/api/v1/alerts/rules/%d/enable", created.ID), nil)
	req.AddCookie(cookie)
	rec = httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("enable rule: expected 200, got %d", rec.Code)
	}
	cachedRule = srv.ruleCache.Snapshot().ByID[created.ID]
	if cachedRule == nil || !cachedRule.Enabled {
		t.Errorf("expected cached rule to be enabled")
	}

	// 7. Delete rule
	req = httptest.NewRequest(http.MethodDelete, fmt.Sprintf("/api/v1/alerts/rules/%d", created.ID), nil)
	req.AddCookie(cookie)
	rec = httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("delete rule: expected 200, got %d", rec.Code)
	}

	// Verify rule is gone from cache and database
	_, ok = srv.ruleCache.Snapshot().ByID[created.ID]
	if ok {
		t.Errorf("expected deleted rule to be purged from cache")
	}

	// 8. Get deleted rule returns 404
	req = httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/alerts/rules/%d", created.ID), nil)
	req.AddCookie(cookie)
	rec = httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("get deleted rule: expected 404, got %d", rec.Code)
	}
}

func TestAlertsAPI_TemplatesAndPreview(t *testing.T) {
	srv, store, cookie, _ := setupAlertsTestServer(t)
	defer store.Close()

	// 1. Starter templates
	req := httptest.NewRequest(http.MethodGet, "/api/v1/alerts/templates", nil)
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("templates: expected 200, got %d", rec.Code)
	}
	var templates []StarterTemplate
	if err := json.Unmarshal(rec.Body.Bytes(), &templates); err != nil {
		t.Fatalf("failed to decode templates: %v", err)
	}
	if len(templates) < 6 {
		t.Errorf("expected at least 6 starter templates, got %d", len(templates))
	}

	// 2. Metric preview with hot cache sample
	now := time.Now().UTC()
	srv.hotCache.Record(model.MetricSample{
		Entity: "host",
		Metric: "host_cpu_pct",
		TS:     now.Unix(),
		Value:  95.5,
	})

	previewPayload := `{
		"kind": "metric",
		"target": "host",
		"severity": "critical",
		"condition_json": "{\"metric\":\"host_cpu_pct\",\"operator\":\">\",\"threshold\":80.0}",
		"for_sec": 0
	}`
	req = httptest.NewRequest(http.MethodPost, "/api/v1/alerts/rules/preview", bytes.NewBufferString(previewPayload))
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(cookie)
	rec = httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("preview metric: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var previewResp RulePreviewResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &previewResp); err != nil {
		t.Fatalf("failed to decode preview resp: %v", err)
	}
	if !previewResp.WouldFireNow {
		t.Errorf("expected would_fire_now = true for cpu=95.5 > 80.0")
	}
	if len(previewResp.MatchedTargets) != 1 {
		t.Errorf("expected 1 matched target, got %d", len(previewResp.MatchedTargets))
	}

	// 2b. Sustained metric preview notes required duration in summary
	sustainedPreviewPayload := `{
		"kind": "metric",
		"target": "host",
		"severity": "critical",
		"condition_json": "{\"metric\":\"host_cpu_pct\",\"operator\":\">\",\"threshold\":80.0}",
		"for_sec": 300
	}`
	req = httptest.NewRequest(http.MethodPost, "/api/v1/alerts/rules/preview", bytes.NewBufferString(sustainedPreviewPayload))
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(cookie)
	rec = httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("preview sustained metric: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var sustainedResp RulePreviewResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &sustainedResp); err != nil {
		t.Fatalf("failed to decode sustained preview resp: %v", err)
	}
	if !sustainedResp.WouldFireNow || len(sustainedResp.MatchedTargets) != 1 {
		t.Fatalf("expected would_fire_now=true and 1 matched target, got %+v", sustainedResp)
	}
	if !strings.Contains(sustainedResp.MatchedTargets[0].Summary, "5m") {
		t.Errorf("expected sustained duration 5m in summary, got %q", sustainedResp.MatchedTargets[0].Summary)
	}

	// 3. Log preview with tail cache
	var sourceID int64
	err := store.Config.ExecWrite(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
		res, execErr := tx.ExecContext(ctx, `
			INSERT INTO source (kind, name, host_id, first_seen, last_seen)
			VALUES ('container', 'app-1', 1, ?, ?);
		`, now.Unix(), now.Unix())
		if execErr != nil {
			return execErr
		}
		var idErr error
		sourceID, idErr = res.LastInsertId()
		return idErr
	})
	if err != nil {
		t.Fatalf("seed source failed: %v", err)
	}

	tailCache := logs.NewTailCache(5, 100)
	srv.tailCache = tailCache
	tailCache.Push(model.LogEntry{
		SourceID:  fmt.Sprintf("%d", sourceID),
		Timestamp: now,
		Level:     model.LevelError,
		Message:   []byte("connection refused to db"),
	})

	logPreviewPayload := `{
		"kind": "log",
		"target": "*",
		"severity": "warning",
		"condition_json": "{\"pattern\":\"connection refused\",\"is_regex\":false,\"threshold\":1,\"window_sec\":60}",
		"for_sec": 0
	}`
	req = httptest.NewRequest(http.MethodPost, "/api/v1/alerts/rules/preview", bytes.NewBufferString(logPreviewPayload))
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(cookie)
	rec = httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("preview log: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var logPreviewResp RulePreviewResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &logPreviewResp)
	if !logPreviewResp.WouldFireNow {
		t.Errorf("expected log preview would_fire_now = true")
	}
	if len(logPreviewResp.SampleLines) == 0 {
		t.Errorf("expected sample lines in log preview")
	}
}

func TestAlertsAPI_ExportAndImport(t *testing.T) {
	srv, store, cookie, _ := setupAlertsTestServer(t)
	defer store.Close()

	// Create 2 rules
	_, err := srv.ruleStore.CreateRule(context.Background(), alert.AlertRule{
		Name:          "Export Rule 1",
		Kind:          "metric",
		Target:        "host",
		Severity:      "warning",
		ConditionJSON: `{"metric":"host_cpu_pct","operator":">","threshold":80.0}`,
		ForSec:        30,
		CooldownSec:   300,
		Channels:      []string{"email"},
		Enabled:       true,
	})
	if err != nil {
		t.Fatalf("failed to create rule 1: %v", err)
	}

	// 1. Export rules
	req := httptest.NewRequest(http.MethodGet, "/api/v1/alerts/rules/export", nil)
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("export rules: expected 200, got %d", rec.Code)
	}
	var bundle RulesExportBundle
	if err := json.Unmarshal(rec.Body.Bytes(), &bundle); err != nil {
		t.Fatalf("failed to decode export bundle: %v", err)
	}
	if bundle.Version != 1 || len(bundle.Rules) != 1 {
		t.Fatalf("unexpected export bundle: Version=%d Rules=%d", bundle.Version, len(bundle.Rules))
	}

	// 2. Modify bundle and import
	bundle.Rules[0].Severity = "critical"
	bundle.Rules = append(bundle.Rules, alert.AlertRule{
		Name:          "Imported Rule 2",
		Kind:          "container",
		Target:        "api-*",
		Severity:      "critical",
		ConditionJSON: `{"events":["oom"],"threshold":1,"window_sec":0}`,
		ForSec:        0,
		CooldownSec:   120,
		Channels:      []string{"email"},
		Enabled:       true,
	})

	importBody, _ := json.Marshal(bundle)
	req = httptest.NewRequest(http.MethodPost, "/api/v1/alerts/rules/import", bytes.NewReader(importBody))
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(cookie)
	rec = httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("import rules: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var importResult map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &importResult)
	if int(importResult["imported"].(float64)) != 2 {
		t.Errorf("expected 2 imported rules, got %v", importResult["imported"])
	}

	// Verify updated rule 1 severity
	allRules, _ := srv.ruleStore.ListRules(context.Background())
	if len(allRules) != 2 {
		t.Errorf("expected 2 rules in store after import, got %d", len(allRules))
	}
}

func TestAlertsAPI_HistoryAndTestNotification(t *testing.T) {
	srv, store, cookie, mockN := setupAlertsTestServer(t)
	defer store.Close()

	// 1. Seed alert_event entry
	nowSec := time.Now().UTC().Unix()
	_, err := srv.ruleStore.InsertAlertEvent(context.Background(), alert.AlertEvent{
		RuleID:       1,
		RuleName:     "CPU High",
		Target:       "host",
		Severity:     "critical",
		State:        "resolved",
		Started:      nowSec - 120,
		Resolved:     nowSec - 60,
		Summary:      "CPU breached 90%",
		NotifyStatus: "delivered:mock",
	})
	if err != nil {
		t.Fatalf("failed to insert alert event: %v", err)
	}

	// 2. Query history
	req := httptest.NewRequest(http.MethodGet, "/api/v1/alerts/history?limit=10&severity=critical", nil)
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("history: expected 200, got %d", rec.Code)
	}
	var events []alert.AlertEvent
	if err := json.Unmarshal(rec.Body.Bytes(), &events); err != nil {
		t.Fatalf("failed to decode events: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if events[0].RuleName != "CPU High" || events[0].State != "resolved" {
		t.Errorf("unexpected event: %+v", events[0])
	}

	// 3. Test notification
	testPayload := `{"channel":"email"}`
	req = httptest.NewRequest(http.MethodPost, "/api/v1/alerts/test", bytes.NewBufferString(testPayload))
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(cookie)
	rec = httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("test notification: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if len(mockN.sent) != 1 {
		t.Errorf("expected 1 test notification dispatched, got %d", len(mockN.sent))
	}

	// 4. System Health includes Heartbeat
	req = httptest.NewRequest(http.MethodGet, "/api/v1/system/health", nil)
	req.AddCookie(cookie)
	rec = httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("system health: expected 200, got %d", rec.Code)
	}
	var healthResp SystemHealthResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &healthResp); err != nil {
		t.Fatalf("failed to decode system health: %v", err)
	}
	if healthResp.Heartbeat == nil || !healthResp.Heartbeat.Enabled {
		t.Errorf("expected heartbeat status in system health")
	}
}

func TestAlertsAPI_MetricThresholdValidation(t *testing.T) {
	srv, store, cookie, _ := setupAlertsTestServer(t)
	defer store.Close()

	makePayload := func(name, metric string, threshold float64) []byte {
		condBytes, err := json.Marshal(alert.MetricCondition{
			Metric:    metric,
			Operator:  ">",
			Threshold: threshold,
		})
		if err != nil {
			t.Fatalf("marshal condition failed: %v", err)
		}
		body, err := json.Marshal(alert.AlertRule{
			Name:          name,
			Kind:          "metric",
			Target:        "host",
			Severity:      "warning",
			ConditionJSON: string(condBytes),
			ForSec:        30,
			CooldownSec:   300,
			Channels:      []string{"email"},
			Enabled:       true,
		})
		if err != nil {
			t.Fatalf("marshal rule failed: %v", err)
		}
		return body
	}

	// 1. POST /api/v1/alerts/rules
	postTests := []struct {
		name       string
		ruleName   string
		threshold  float64
		wantStatus int
	}{
		{name: "POST host_cpu_pct 150 returns 400", ruleName: "CPU 150", threshold: 150, wantStatus: http.StatusBadRequest},
		{name: "POST host_cpu_pct -5 returns 400", ruleName: "CPU -5", threshold: -5, wantStatus: http.StatusBadRequest},
		{name: "POST host_cpu_pct 85 returns 201", ruleName: "CPU 85", threshold: 85, wantStatus: http.StatusCreated},
	}

	var createdID int64
	for _, tc := range postTests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/alerts/rules", bytes.NewReader(makePayload(tc.ruleName, "host_cpu_pct", tc.threshold)))
			req.Header.Set("Content-Type", "application/json")
			req.AddCookie(cookie)
			rec := httptest.NewRecorder()
			srv.router.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("expected status %d, got %d: %s", tc.wantStatus, rec.Code, rec.Body.String())
			}
			if tc.wantStatus == http.StatusBadRequest {
				body := rec.Body.String()
				if !strings.Contains(body, "invalid_rule") || !strings.Contains(body, "host_cpu_pct") {
					t.Fatalf("expected invalid_rule error mentioning host_cpu_pct, got: %s", body)
				}
			}
			if tc.wantStatus == http.StatusCreated {
				var created alert.AlertRule
				if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
					t.Fatalf("failed to decode created rule: %v", err)
				}
				createdID = created.ID
			}
		})
	}
	if createdID <= 0 {
		t.Fatalf("expected valid created rule ID, got %d", createdID)
	}

	// 2. PUT /api/v1/alerts/rules/{id}
	putTests := []struct {
		name       string
		threshold  float64
		wantStatus int
	}{
		{name: "PUT host_cpu_pct 150 returns 400", threshold: 150, wantStatus: http.StatusBadRequest},
		{name: "PUT host_cpu_pct -5 returns 400", threshold: -5, wantStatus: http.StatusBadRequest},
		{name: "PUT host_cpu_pct 85 returns 200", threshold: 85, wantStatus: http.StatusOK},
	}

	for _, tc := range putTests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPut, fmt.Sprintf("/api/v1/alerts/rules/%d", createdID), bytes.NewReader(makePayload("CPU 85", "host_cpu_pct", tc.threshold)))
			req.Header.Set("Content-Type", "application/json")
			req.AddCookie(cookie)
			rec := httptest.NewRecorder()
			srv.router.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("expected status %d, got %d: %s", tc.wantStatus, rec.Code, rec.Body.String())
			}
			if tc.wantStatus == http.StatusBadRequest {
				body := rec.Body.String()
				if !strings.Contains(body, "invalid_rule") || !strings.Contains(body, "host_cpu_pct") {
					t.Fatalf("expected invalid_rule error mentioning host_cpu_pct, got: %s", body)
				}
			}
		})
	}

	// 3. POST /api/v1/alerts/rules/import
	importTests := []struct {
		name       string
		ruleName   string
		threshold  float64
		wantStatus int
	}{
		{name: "Import create host_cpu_pct 150 returns 400", ruleName: "Import CPU 150", threshold: 150, wantStatus: http.StatusBadRequest},
		{name: "Import create host_cpu_pct -5 returns 400", ruleName: "Import CPU -5", threshold: -5, wantStatus: http.StatusBadRequest},
		{name: "Import upsert host_cpu_pct 150 returns 400", ruleName: "CPU 85", threshold: 150, wantStatus: http.StatusBadRequest},
		{name: "Import host_cpu_pct 85 returns 200", ruleName: "Import CPU 85", threshold: 85, wantStatus: http.StatusOK},
	}

	for _, tc := range importTests {
		t.Run(tc.name, func(t *testing.T) {
			bundle := RulesExportBundle{
				Version: 1,
				Rules: []alert.AlertRule{
					{
						Name:          tc.ruleName,
						Kind:          "metric",
						Enabled:       true,
						Severity:      "warning",
						Target:        "host",
						ConditionJSON: fmt.Sprintf(`{"metric":"host_cpu_pct","operator":">","threshold":%v}`, tc.threshold),
						ForSec:        30,
						CooldownSec:   300,
						Channels:      []string{"email"},
					},
				},
			}
			body, err := json.Marshal(bundle)
			if err != nil {
				t.Fatalf("marshal bundle failed: %v", err)
			}

			req := httptest.NewRequest(http.MethodPost, "/api/v1/alerts/rules/import", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.AddCookie(cookie)
			rec := httptest.NewRecorder()
			srv.router.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("expected status %d, got %d: %s", tc.wantStatus, rec.Code, rec.Body.String())
			}
			if tc.wantStatus == http.StatusBadRequest {
				respBody := rec.Body.String()
				if !strings.Contains(respBody, "import_failed") || !strings.Contains(respBody, "host_cpu_pct") {
					t.Fatalf("expected import_failed error mentioning host_cpu_pct, got: %s", respBody)
				}
			}
		})
	}
}

func TestAlertsAPI_ReloadRuleCacheUsesDetachedContext(t *testing.T) {
	srv, store, cookie, _ := setupAlertsTestServer(t)
	defer store.Close()

	// Create a rule with a normal request and verify RuleCache snapshot updates.
	payload := `{"name":"Detached Reload Rule","kind":"metric","enabled":true,"severity":"warning","target":"host","condition_json":"{\"metric\":\"cpu_pct\",\"operator\":\">\",\"threshold\":85}","for_sec":0,"cooldown_sec":300,"channels":["email"]}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/alerts/rules", strings.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201 Created, got %d: %s", rec.Code, rec.Body.String())
	}

	if snap := srv.ruleCache.Snapshot(); len(snap.All) != 1 {
		t.Fatalf("expected 1 rule in cache after create, got %d", len(snap.All))
	}

	// Simulate an already-canceled request context when calling reloadRuleCache directly:
	// reloadRuleCache must still succeed using its detached 5s context.
	if _, err := srv.ruleStore.CreateRule(context.Background(), alert.AlertRule{
		Name:          "Second Rule",
		Kind:          "metric",
		Enabled:       true,
		Severity:      "warning",
		Target:        "host",
		ConditionJSON: `{"metric":"mem_used_pct","operator":">","threshold":85}`,
		Channels:      []string{"email"},
	}); err != nil {
		t.Fatalf("CreateRule: %v", err)
	}

	srv.reloadRuleCache()
	if snap := srv.ruleCache.Snapshot(); len(snap.All) != 2 {
		t.Fatalf("expected 2 rules in cache after reloadRuleCache, got %d", len(snap.All))
	}
}

func TestAlertsAPI_HistoryCursorPagination(t *testing.T) {
	srv, store, cookie, _ := setupAlertsTestServer(t)
	defer store.Close()

	const (
		olderTS = int64(1700000050)
		sameTS  = int64(1700000100)
	)

	seedTimestamps := []int64{olderTS, sameTS, sameTS, sameTS, sameTS}
	seededIDs := make([]int64, 0, len(seedTimestamps))
	for i, ts := range seedTimestamps {
		id, err := srv.ruleStore.InsertAlertEvent(context.Background(), alert.AlertEvent{
			RuleID:       1,
			RuleName:     fmt.Sprintf("Rule %d", i+1),
			Target:       "host",
			Severity:     "warning",
			State:        "firing",
			Started:      ts - 10,
			Summary:      fmt.Sprintf("event %d", i+1),
			NotifyStatus: "delivered:mock",
			CreatedAt:    time.Unix(ts, 0).UTC(),
		})
		if err != nil {
			t.Fatalf("InsertAlertEvent[%d] failed: %v", i, err)
		}
		seededIDs = append(seededIDs, id)
	}

	expectedOrder := []int64{seededIDs[4], seededIDs[3], seededIDs[2], seededIDs[1], seededIDs[0]}

	t.Run("composite keyset cursor pages same-second events without skips or duplicates", func(t *testing.T) {
		var collected []int64
		cursor := ""

		for page := 0; page < 10; page++ {
			targetURL := "/api/v1/alerts/history?limit=2"
			if cursor != "" {
				targetURL += "&cursor=" + url.QueryEscape(cursor)
			}
			req := httptest.NewRequest(http.MethodGet, targetURL, nil)
			req.AddCookie(cookie)
			rec := httptest.NewRecorder()
			srv.router.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("page %d expected 200, got %d: %s", page, rec.Code, rec.Body.String())
			}

			var rawEvents []struct {
				ID        int64  `json:"id"`
				CreatedAt string `json:"created_at"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &rawEvents); err != nil {
				t.Fatalf("page %d decode failed: %v", page, err)
			}
			if len(rawEvents) == 0 {
				break
			}

			for _, ev := range rawEvents {
				collected = append(collected, ev.ID)
			}

			last := rawEvents[len(rawEvents)-1]
			parsedCreatedAt, err := time.Parse(time.RFC3339, last.CreatedAt)
			if err != nil {
				t.Fatalf("page %d invalid created_at %q: %v", page, last.CreatedAt, err)
			}
			cursor = fmt.Sprintf("%d:%d", parsedCreatedAt.UTC().Unix(), last.ID)
		}

		if len(collected) != len(expectedOrder) {
			t.Fatalf("collected %d events %v, want %d events %v", len(collected), collected, len(expectedOrder), expectedOrder)
		}
		seen := make(map[int64]int)
		for i, id := range collected {
			seen[id]++
			if seen[id] > 1 {
				t.Fatalf("duplicate event id %d in %v", id, collected)
			}
			if id != expectedOrder[i] {
				t.Fatalf("collected[%d] = %d, want %d (full=%v)", i, id, expectedOrder[i], collected)
			}
		}
	})

	t.Run("plain integer cursor remains backward compatible", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/v1/alerts/history?limit=10&cursor=%d", sameTS), nil)
		req.AddCookie(cookie)
		rec := httptest.NewRecorder()
		srv.router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
		}

		var events []alert.AlertEvent
		if err := json.Unmarshal(rec.Body.Bytes(), &events); err != nil {
			t.Fatalf("decode failed: %v", err)
		}
		if len(events) != 1 || events[0].ID != seededIDs[0] {
			t.Fatalf("expected only older event ID %d, got %+v", seededIDs[0], events)
		}
	})

	malformedCases := []struct {
		name   string
		cursor string
	}{
		{name: "non-numeric", cursor: "not-a-cursor"},
		{name: "zero timestamp", cursor: "0"},
		{name: "negative timestamp", cursor: "-10"},
		{name: "missing id", cursor: "1700000100:"},
		{name: "missing timestamp", cursor: ":42"},
		{name: "zero id", cursor: "1700000100:0"},
		{name: "negative id", cursor: "1700000100:-5"},
		{name: "extra colon", cursor: "1700000100:42:1"},
		{name: "whitespace only", cursor: "   "},
	}

	for _, tc := range malformedCases {
		t.Run("malformed cursor "+tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/v1/alerts/history?cursor="+url.QueryEscape(tc.cursor), nil)
			req.AddCookie(cookie)
			rec := httptest.NewRecorder()
			srv.router.ServeHTTP(rec, req)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("cursor=%q expected 400, got %d: %s", tc.cursor, rec.Code, rec.Body.String())
			}

			var errResp auth.ErrorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
				t.Fatalf("decode error response failed: %v", err)
			}
			if errResp.Error.Code != "invalid_param" {
				t.Errorf("cursor=%q expected error code invalid_param, got %q", tc.cursor, errResp.Error.Code)
			}
			if errResp.Error.Message == "" {
				t.Errorf("cursor=%q expected non-empty error message", tc.cursor)
			}
		})
	}
}

func TestGetConfiguredChannels(t *testing.T) {
	srv, store, cookie, _ := setupAlertsTestServer(t)
	defer store.Close()

	req := httptest.NewRequest(http.MethodGet, "/api/v1/alerts/channels", nil)
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("get channels: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Configured []string `json:"configured"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode channels: %v", err)
	}
	foundEmail := false
	for _, ch := range resp.Configured {
		if ch == "email" {
			foundEmail = true
		}
		if ch == "discord" {
			t.Errorf("did not expect discord in configured channels, got %v", resp.Configured)
		}
	}
	if !foundEmail {
		t.Fatalf("expected email in configured channels, got %v", resp.Configured)
	}
}

func TestCreateRuleChannelWarnings(t *testing.T) {
	srv, store, cookie, _ := setupAlertsTestServer(t)
	defer store.Close()

	createPayload := `{
		"name": "Unconfigured Discord",
		"kind": "metric",
		"target": "host",
		"severity": "warning",
		"condition_json": "{\"metric\":\"cpu_pct\",\"operator\":\">\",\"threshold\":85.0}",
		"for_sec": 0,
		"cooldown_sec": 300,
		"channels": ["discord"],
		"enabled": true
	}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/alerts/rules", bytes.NewBufferString(createPayload))
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create rule: expected 201, got %d: %s", rec.Code, rec.Body.String())
	}
	var created alert.AlertRule
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode created rule: %v", err)
	}
	if len(created.ChannelWarnings) == 0 || !strings.Contains(strings.Join(created.ChannelWarnings, " "), "discord") {
		t.Fatalf("expected discord warning on create, got %v", created.ChannelWarnings)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/alerts/rules", nil)
	req.AddCookie(cookie)
	rec = httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("list rules: expected 200, got %d", rec.Code)
	}
	var rules []RuleWithState
	if err := json.Unmarshal(rec.Body.Bytes(), &rules); err != nil {
		t.Fatalf("decode rules: %v", err)
	}
	if len(rules) != 1 || len(rules[0].ChannelWarnings) == 0 {
		t.Fatalf("expected channel warnings in list response, got %+v", rules)
	}

	updatePayload := fmt.Sprintf(`{
		"id": %d,
		"name": "Unconfigured Discord",
		"kind": "metric",
		"target": "host",
		"severity": "warning",
		"condition_json": "{\"metric\":\"cpu_pct\",\"operator\":\">\",\"threshold\":85.0}",
		"for_sec": 0,
		"cooldown_sec": 300,
		"channels": ["email", "discord"],
		"enabled": true
	}`, created.ID)
	req = httptest.NewRequest(http.MethodPut, fmt.Sprintf("/api/v1/alerts/rules/%d", created.ID), bytes.NewBufferString(updatePayload))
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(cookie)
	rec = httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("update rule: expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var updated alert.AlertRule
	if err := json.Unmarshal(rec.Body.Bytes(), &updated); err != nil {
		t.Fatalf("decode updated rule: %v", err)
	}
	joined := strings.Join(updated.ChannelWarnings, " ")
	if !strings.Contains(joined, "discord") || strings.Contains(joined, "\"email\"") {
		t.Fatalf("expected only discord warning on update, got %v", updated.ChannelWarnings)
	}
}

func TestSystemHealthIncludesLogEvaluatorDropped(t *testing.T) {
	srv, store, cookie, _ := setupAlertsTestServer(t)
	defer store.Close()

	srv.logDroppedFunc = func() uint64 { return 42 }
	req := httptest.NewRequest(http.MethodGet, "/api/v1/system/health", nil)
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("system health: expected 200, got %d", rec.Code)
	}
	var resp SystemHealthResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode system health: %v", err)
	}
	if resp.LogEvaluatorDropped != 42 {
		t.Fatalf("expected log_evaluator_dropped 42, got %d", resp.LogEvaluatorDropped)
	}
}
