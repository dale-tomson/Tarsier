package api

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/alert"
	"github.com/dale-tomson/Tarsier/internal/logs"
	"github.com/dale-tomson/Tarsier/internal/model"
)

func seedTestSource(t *testing.T, srv *Server, kind, name string) int64 {
	t.Helper()
	var sourceID int64
	nowSec := time.Now().UTC().Unix()
	err := srv.configDB.ExecWrite(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
		res, execErr := tx.ExecContext(ctx, `
			INSERT INTO source (kind, name, host_id, first_seen, last_seen)
			VALUES (?, ?, 1, ?, ?);
		`, kind, name, nowSec, nowSec)
		if execErr != nil {
			return execErr
		}
		id, idErr := res.LastInsertId()
		if idErr != nil {
			return idErr
		}
		sourceID = id
		return nil
	})
	if err != nil {
		t.Fatalf("seedTestSource(%s, %s): %v", kind, name, err)
	}
	return sourceID
}

func postRulePreview(t *testing.T, srv *Server, cookie *http.Cookie, payload RulePreviewRequest) RulePreviewResponse {
	t.Helper()
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal preview payload: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/alerts/rules/preview", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()
	srv.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("preview returned HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var resp RulePreviewResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode preview response: %v", err)
	}
	return resp
}

func TestPreviewLogRule_WindowEnforcement(t *testing.T) {
	srv, store, cookie, _ := setupAlertsTestServer(t)
	defer store.Close()

	sid := seedTestSource(t, srv, "container", "api-svc")
	tailCache := logs.NewTailCache(10, 200)
	srv.tailCache = tailCache

	now := time.Now().UTC()

	// Push 6 matching lines spread over 10 minutes (2 minutes apart), so at most 1 hit in any 60s window
	for i := 0; i < 6; i++ {
		tailCache.Push(model.LogEntry{
			SourceID:  fmt.Sprintf("%d", sid),
			Timestamp: now.Add(-time.Duration(i*2+2) * time.Minute),
			Level:     model.LevelError,
			Message:   []byte(fmt.Sprintf("ERROR: database connection failed #%d", i)),
		})
	}

	resp := postRulePreview(t, srv, cookie, RulePreviewRequest{
		Kind:          "log",
		Target:        "container:*",
		Severity:      "critical",
		ConditionJSON: `{"pattern":"error","is_regex":false,"ignore_case":true,"threshold":5,"window_sec":60}`,
		ForSec:        0,
		Channels:      []string{"email"},
	})

	if resp.WouldFireNow {
		t.Errorf("expected would_fire_now=false when matches are spread outside window_sec, got true")
	}
	if resp.RecentMatches24h != 6 {
		t.Errorf("expected recent_matches_24h=6, got %d", resp.RecentMatches24h)
	}
	if len(resp.MatchedTargets) != 0 {
		t.Errorf("expected 0 matched targets, got %+v", resp.MatchedTargets)
	}
	if len(resp.SampleLines) == 0 {
		t.Errorf("expected diagnostic sample lines from tail")
	}
}

func TestPreviewLogRule_WithinWindowAndSustainedNote(t *testing.T) {
	srv, store, cookie, _ := setupAlertsTestServer(t)
	defer store.Close()

	sid := seedTestSource(t, srv, "container", "worker-1")
	tailCache := logs.NewTailCache(10, 200)
	srv.tailCache = tailCache

	now := time.Now().UTC()

	// Push 5 matching lines within the last 30 seconds
	for i := 0; i < 5; i++ {
		tailCache.Push(model.LogEntry{
			SourceID:  fmt.Sprintf("%d", sid),
			Timestamp: now.Add(-time.Duration(i*5) * time.Second),
			Level:     model.LevelError,
			Message:   []byte(fmt.Sprintf("ERROR: timeout talking to upstream #%d", i)),
		})
	}

	resp := postRulePreview(t, srv, cookie, RulePreviewRequest{
		Kind:          "log",
		Target:        "container:*",
		Severity:      "critical",
		ConditionJSON: `{"pattern":"timeout","is_regex":false,"ignore_case":true,"threshold":5,"window_sec":60}`,
		ForSec:        300,
		Channels:      []string{"email"},
	})

	if !resp.WouldFireNow {
		t.Fatalf("expected would_fire_now=true when 5 matches are within 60s window")
	}
	if resp.RecentMatches24h != 5 {
		t.Errorf("expected recent_matches_24h=5, got %d", resp.RecentMatches24h)
	}
	if len(resp.MatchedTargets) != 1 {
		t.Fatalf("expected 1 matched target, got %d (%+v)", len(resp.MatchedTargets), resp.MatchedTargets)
	}
	mt := resp.MatchedTargets[0]
	if mt.Target != "container:worker-1" {
		t.Errorf("expected matched target container:worker-1, got %q", mt.Target)
	}
	if mt.Value != 5 {
		t.Errorf("expected matched target value 5, got %v", mt.Value)
	}
	if !strings.Contains(mt.Summary, "requires 5m sustained") {
		t.Errorf("expected sustained duration note in summary, got %q", mt.Summary)
	}
}

func TestPreviewLogRule_TargetFilteringAndPerSourceThreshold(t *testing.T) {
	srv, store, cookie, _ := setupAlertsTestServer(t)
	defer store.Close()

	sidAPI := seedTestSource(t, srv, "container", "api-1")
	sidWorker := seedTestSource(t, srv, "container", "worker-1")
	sidFile := seedTestSource(t, srv, "file", "/var/log/syslog")

	tailCache := logs.NewTailCache(10, 200)
	srv.tailCache = tailCache

	now := time.Now().UTC()

	// 3 matches in api-1, 3 matches in worker-1 (total 6, but each < threshold 5), 10 matches in file source
	for i := 0; i < 3; i++ {
		tailCache.Push(model.LogEntry{
			SourceID:  fmt.Sprintf("%d", sidAPI),
			Timestamp: now.Add(-time.Duration(i) * time.Second),
			Level:     model.LevelError,
			Message:   []byte("ERROR: panic in api"),
		})
		tailCache.Push(model.LogEntry{
			SourceID:  fmt.Sprintf("%d", sidWorker),
			Timestamp: now.Add(-time.Duration(i) * time.Second),
			Level:     model.LevelError,
			Message:   []byte("ERROR: panic in worker"),
		})
	}
	for i := 0; i < 10; i++ {
		tailCache.Push(model.LogEntry{
			SourceID:  fmt.Sprintf("%d", sidFile),
			Timestamp: now.Add(-time.Duration(i) * time.Second),
			Level:     model.LevelError,
			Message:   []byte("ERROR: panic in syslog"),
		})
	}

	// 1. Target container:* must ignore file:/var/log/syslog and not aggregate api-1 + worker-1 across sources
	resp := postRulePreview(t, srv, cookie, RulePreviewRequest{
		Kind:          "log",
		Target:        "container:*",
		Severity:      "critical",
		ConditionJSON: `{"pattern":"panic","is_regex":false,"ignore_case":true,"threshold":5,"window_sec":60}`,
		ForSec:        0,
		Channels:      []string{"email"},
	})
	if resp.WouldFireNow {
		t.Errorf("expected would_fire_now=false when file source is excluded and each container has 3 < 5 hits")
	}
	if resp.RecentMatches24h != 6 {
		t.Errorf("expected recent_matches_24h=6 (only matching container targets), got %d", resp.RecentMatches24h)
	}

	// 2. Mismatched specific target must return 0 matches and would_fire_now=false
	respMismatch := postRulePreview(t, srv, cookie, RulePreviewRequest{
		Kind:          "log",
		Target:        "container:nonexistent",
		Severity:      "critical",
		ConditionJSON: `{"pattern":"panic","is_regex":false,"ignore_case":true,"threshold":1,"window_sec":60}`,
		ForSec:        0,
		Channels:      []string{"email"},
	})
	if respMismatch.WouldFireNow {
		t.Errorf("expected would_fire_now=false for mismatched target")
	}
	if respMismatch.RecentMatches24h != 0 {
		t.Errorf("expected recent_matches_24h=0 for mismatched target, got %d", respMismatch.RecentMatches24h)
	}
	if len(respMismatch.MatchedTargets) != 0 {
		t.Errorf("expected 0 matched targets for mismatched target, got %+v", respMismatch.MatchedTargets)
	}
}

type countingConnector struct {
	drv           driver.Driver
	dsn           string
	totalCount    *atomic.Int64
	sourceCount   *atomic.Int64
}

func (c *countingConnector) Connect(_ context.Context) (driver.Conn, error) {
	inner, err := c.drv.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return &countingConn{
		inner:       inner,
		totalCount:  c.totalCount,
		sourceCount: c.sourceCount,
	}, nil
}

func (c *countingConnector) Driver() driver.Driver {
	return c.drv
}

type countingConn struct {
	inner       driver.Conn
	totalCount  *atomic.Int64
	sourceCount *atomic.Int64
}

func (c *countingConn) recordQuery(query string) {
	c.totalCount.Add(1)
	if strings.Contains(query, "FROM source") {
		c.sourceCount.Add(1)
	}
}

func (c *countingConn) Prepare(query string) (driver.Stmt, error) {
	c.recordQuery(query)
	return c.inner.Prepare(query)
}

func (c *countingConn) Close() error {
	return c.inner.Close()
}

func (c *countingConn) Begin() (driver.Tx, error) {
	return c.inner.Begin()
}

func (c *countingConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	qc, ok := c.inner.(driver.QueryerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	c.recordQuery(query)
	return qc.QueryContext(ctx, query, args)
}

func wrapROWithQueryCounter(t *testing.T, srv *Server) (totalCount *atomic.Int64, sourceCount *atomic.Int64) {
	t.Helper()
	origRO := srv.configDB.RO
	var seq int
	var dbName, dbFile string
	if err := origRO.QueryRow("PRAGMA database_list").Scan(&seq, &dbName, &dbFile); err != nil {
		t.Fatalf("PRAGMA database_list failed: %v", err)
	}
	var total, source atomic.Int64
	countedRO := sql.OpenDB(&countingConnector{
		drv:         origRO.Driver(),
		dsn:         dbFile,
		totalCount:  &total,
		sourceCount: &source,
	})
	srv.configDB.RO = countedRO
	t.Cleanup(func() {
		_ = countedRO.Close()
		srv.configDB.RO = origRO
	})
	return &total, &source
}

func TestPreviewMatchedTargetsCap(t *testing.T) {
	tests := []struct {
		name               string
		kind               string
		totalTargets       int
		breachingTargets   int
		wantWouldFire      bool
		wantMatchedCount   int
		wantRecentMatches  int
		wantTruncatedNote  bool
		wantFirstTarget    string
		wantLastTarget     string
		wantTruncationText string
	}{
		{
			name:              "metric exactly 25 breaching targets not truncated",
			kind:              "metric",
			totalTargets:      25,
			breachingTargets:  25,
			wantWouldFire:     true,
			wantMatchedCount:  25,
			wantTruncatedNote: false,
			wantFirstTarget:   "container:svc-01",
			wantLastTarget:    "container:svc-25",
		},
		{
			name:               "metric 30 breaching targets capped at 25 with truncation note",
			kind:               "metric",
			totalTargets:       30,
			breachingTargets:   30,
			wantWouldFire:      true,
			wantMatchedCount:   25,
			wantTruncatedNote:  true,
			wantFirstTarget:    "container:svc-01",
			wantLastTarget:     "container:svc-25",
			wantTruncationText: "showing 25 of 30 matching targets",
		},
		{
			name:               "metric 31 targets with last 26 breaching capped at 25",
			kind:               "metric",
			totalTargets:       31,
			breachingTargets:   26,
			wantWouldFire:      true,
			wantMatchedCount:   25,
			wantTruncatedNote:  true,
			wantFirstTarget:    "container:svc-06",
			wantLastTarget:     "container:svc-30",
			wantTruncationText: "showing 25 of 26 matching targets",
		},
		{
			name:              "log exactly 25 breaching sources not truncated",
			kind:              "log",
			totalTargets:      25,
			breachingTargets:  25,
			wantWouldFire:     true,
			wantMatchedCount:  25,
			wantRecentMatches: 50,
			wantTruncatedNote: false,
			wantFirstTarget:   "container:svc-01",
			wantLastTarget:    "container:svc-25",
		},
		{
			name:               "log 30 breaching sources capped at 25 with full recent_matches_24h",
			kind:               "log",
			totalTargets:       30,
			breachingTargets:   30,
			wantWouldFire:      true,
			wantMatchedCount:   25,
			wantRecentMatches:  60,
			wantTruncatedNote:  true,
			wantFirstTarget:    "container:svc-01",
			wantLastTarget:     "container:svc-25",
			wantTruncationText: "showing 25 of 30 matching targets",
		},
		{
			name:               "log 30 sources with 4 non-breaching and 26 breaching capped at 25",
			kind:               "log",
			totalTargets:       30,
			breachingTargets:   26,
			wantWouldFire:      true,
			wantMatchedCount:   25,
			wantRecentMatches:  56,
			wantTruncatedNote:  true,
			wantFirstTarget:    "container:svc-05",
			wantLastTarget:     "container:svc-29",
			wantTruncationText: "showing 25 of 26 matching targets",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv, store, cookie, _ := setupAlertsTestServer(t)
			defer store.Close()

			now := time.Now().UTC()
			nonBreaching := tc.totalTargets - tc.breachingTargets

			var reqPayload RulePreviewRequest
			if tc.kind == "metric" {
				// Record in reverse order so sorting by target name is exercised.
				for i := tc.totalTargets; i >= 1; i-- {
					val := 50.0
					if i > nonBreaching {
						val = 95.0
					}
					srv.hotCache.Record(model.MetricSample{
						Entity: fmt.Sprintf("container:svc-%02d", i),
						Metric: "container_cpu_pct",
						TS:     now.Unix(),
						Value:  val,
					})
				}
				reqPayload = RulePreviewRequest{
					Kind:          "metric",
					Target:        "container:*",
					Severity:      "critical",
					ConditionJSON: `{"metric":"container_cpu_pct","operator":">","threshold":80.0}`,
					ForSec:        0,
					Channels:      []string{"email"},
				}
			} else {
				tailCache := logs.NewTailCache(tc.totalTargets+10, 50)
				srv.tailCache = tailCache
				// Seed sources in reverse order so deterministic target sorting is exercised.
				for i := tc.totalTargets; i >= 1; i-- {
					sid := seedTestSource(t, srv, "container", fmt.Sprintf("svc-%02d", i))
					hits := 1
					if i > nonBreaching {
						hits = 2
					}
					for h := 0; h < hits; h++ {
						tailCache.Push(model.LogEntry{
							SourceID:  fmt.Sprintf("%d", sid),
							Timestamp: now.Add(-time.Duration(h) * time.Second),
							Level:     model.LevelError,
							Message:   []byte(fmt.Sprintf("ERROR: upstream failure on svc-%02d #%d", i, h)),
						})
					}
				}
				reqPayload = RulePreviewRequest{
					Kind:          "log",
					Target:        "container:*",
					Severity:      "critical",
					ConditionJSON: `{"pattern":"upstream failure","is_regex":false,"threshold":2,"window_sec":60}`,
					ForSec:        0,
					Channels:      []string{"email"},
				}
			}

			body, err := json.Marshal(reqPayload)
			if err != nil {
				t.Fatalf("marshal preview payload: %v", err)
			}
			req := httptest.NewRequest(http.MethodPost, "/api/v1/alerts/rules/preview", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.AddCookie(cookie)
			rec := httptest.NewRecorder()
			srv.router.ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("preview returned HTTP %d: %s", rec.Code, rec.Body.String())
			}

			var raw map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
				t.Fatalf("decode raw preview json: %v", err)
			}
			if _, hasExtra := raw["total_matched_count"]; hasExtra {
				t.Fatalf("unexpected total_matched_count field in RulePreviewResponse JSON: %s", rec.Body.String())
			}

			var resp RulePreviewResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode preview response: %v", err)
			}

			if resp.WouldFireNow != tc.wantWouldFire {
				t.Errorf("would_fire_now = %v, want %v", resp.WouldFireNow, tc.wantWouldFire)
			}
			if len(resp.MatchedTargets) != tc.wantMatchedCount {
				t.Fatalf("len(matched_targets) = %d, want %d", len(resp.MatchedTargets), tc.wantMatchedCount)
			}
			for i := 1; i < len(resp.MatchedTargets); i++ {
				if resp.MatchedTargets[i-1].Target >= resp.MatchedTargets[i].Target {
					t.Errorf("matched_targets not strictly sorted at index %d: %q >= %q",
						i, resp.MatchedTargets[i-1].Target, resp.MatchedTargets[i].Target)
				}
			}
			if resp.MatchedTargets[0].Target != tc.wantFirstTarget {
				t.Errorf("first matched target = %q, want %q", resp.MatchedTargets[0].Target, tc.wantFirstTarget)
			}
			if resp.MatchedTargets[len(resp.MatchedTargets)-1].Target != tc.wantLastTarget {
				t.Errorf("last matched target = %q, want %q", resp.MatchedTargets[len(resp.MatchedTargets)-1].Target, tc.wantLastTarget)
			}
			if tc.kind == "log" && resp.RecentMatches24h != tc.wantRecentMatches {
				t.Errorf("recent_matches_24h = %d, want %d", resp.RecentMatches24h, tc.wantRecentMatches)
			}

			joinedSamples := strings.Join(resp.SampleLines, "\n")
			hasTruncNote := strings.Contains(joinedSamples, "truncated")
			if hasTruncNote != tc.wantTruncatedNote {
				t.Errorf("sample_lines truncation note present = %v, want %v (lines: %v)", hasTruncNote, tc.wantTruncatedNote, resp.SampleLines)
			}
			if tc.wantTruncatedNote && !strings.Contains(joinedSamples, tc.wantTruncationText) {
				t.Errorf("expected truncation note %q in sample_lines, got %v", tc.wantTruncationText, resp.SampleLines)
			}
		})
	}
}

func TestPreviewLogRule_BatchedSourceLookup(t *testing.T) {
	tests := []struct {
		name              string
		seededSources     []string
		unseededTailID    int64
		idleDBOnlySource  string
		wantMatchedTarget []string
		wantRecentMatches int
		wantMaxQueries    int64
	}{
		{
			name:              "many sources resolved in one query and sorted deterministically",
			seededSources:     []string{"z-api", "a-api", "m-api", "c-api", "b-api"},
			unseededTailID:    99999,
			idleDBOnlySource:  "idle-api",
			wantMatchedTarget: []string{"container:a-api", "container:b-api", "container:c-api", "container:m-api", "container:z-api"},
			wantRecentMatches: 5,
			wantMaxQueries:    1,
		},
		{
			name:              "30 sources resolved in one query without N+1",
			seededSources:     func() []string {
				out := make([]string, 30)
				for i := 0; i < 30; i++ {
					out[i] = fmt.Sprintf("node-%02d", 30-i)
				}
				return out
			}(),
			wantMatchedTarget: func() []string {
				out := make([]string, 25)
				for i := 0; i < 25; i++ {
					out[i] = fmt.Sprintf("container:node-%02d", i+1)
				}
				return out
			}(),
			wantRecentMatches: 30,
			wantMaxQueries:    1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv, store, cookie, _ := setupAlertsTestServer(t)
			defer store.Close()

			now := time.Now().UTC()
			tailCache := logs.NewTailCache(len(tc.seededSources)+5, 50)
			srv.tailCache = tailCache

			for _, name := range tc.seededSources {
				sid := seedTestSource(t, srv, "container", name)
				tailCache.Push(model.LogEntry{
					SourceID:  fmt.Sprintf("%d", sid),
					Timestamp: now,
					Level:     model.LevelError,
					Message:   []byte("ERROR: batched lookup boom"),
				})
			}
			if tc.idleDBOnlySource != "" {
				_ = seedTestSource(t, srv, "container", tc.idleDBOnlySource)
			}
			if tc.unseededTailID > 0 {
				tailCache.Push(model.LogEntry{
					SourceID:  fmt.Sprintf("%d", tc.unseededTailID),
					Timestamp: now,
					Level:     model.LevelError,
					Message:   []byte("ERROR: batched lookup boom from unknown source"),
				})
			}

			totalQueries, sourceQueries := wrapROWithQueryCounter(t, srv)

			resp := postRulePreview(t, srv, cookie, RulePreviewRequest{
				Kind:          "log",
				Target:        "container:*",
				Severity:      "critical",
				ConditionJSON: `{"pattern":"batched lookup boom","is_regex":false,"threshold":1,"window_sec":60}`,
				ForSec:        0,
				Channels:      []string{"email"},
			})

			if got := sourceQueries.Load(); got != tc.wantMaxQueries {
				t.Errorf("expected %d batched source SQL query, got %d (total RO queries: %d)", tc.wantMaxQueries, got, totalQueries.Load())
			}
			if !resp.WouldFireNow {
				t.Errorf("expected would_fire_now=true")
			}
			if resp.RecentMatches24h != tc.wantRecentMatches {
				t.Errorf("recent_matches_24h = %d, want %d", resp.RecentMatches24h, tc.wantRecentMatches)
			}
			if len(resp.MatchedTargets) != len(tc.wantMatchedTarget) {
				t.Fatalf("len(matched_targets) = %d, want %d", len(resp.MatchedTargets), len(tc.wantMatchedTarget))
			}
			for i, want := range tc.wantMatchedTarget {
				if resp.MatchedTargets[i].Target != want {
					t.Errorf("matched_targets[%d] = %q, want %q", i, resp.MatchedTargets[i].Target, want)
				}
			}
		})
	}
}

func TestPreviewRule_CancelledContext(t *testing.T) {
	tests := []struct {
		name          string
		kind          string
		target        string
		conditionJSON string
	}{
		{
			name:          "metric rule preview stops on cancelled context",
			kind:          "metric",
			target:        "host",
			conditionJSON: `{"metric":"host_cpu_pct","operator":">","threshold":80.0}`,
		},
		{
			name:          "log rule preview stops on cancelled context",
			kind:          "log",
			target:        "container:*",
			conditionJSON: `{"pattern":"error","is_regex":false,"threshold":1,"window_sec":60}`,
		},
		{
			name:          "container rule preview stops on cancelled context",
			kind:          "container",
			target:        "container:*",
			conditionJSON: `{"events":["oom"],"threshold":1,"window_sec":60}`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv, store, _, _ := setupAlertsTestServer(t)
			defer store.Close()

			now := time.Now().UTC()
			srv.hotCache.Record(model.MetricSample{
				Entity: "host",
				Metric: "host_cpu_pct",
				TS:     now.Unix(),
				Value:  99.0,
			})
			sid := seedTestSource(t, srv, "container", "api-svc")
			tailCache := logs.NewTailCache(10, 50)
			srv.tailCache = tailCache
			tailCache.Push(model.LogEntry{
				SourceID:  fmt.Sprintf("%d", sid),
				Timestamp: now,
				Level:     model.LevelError,
				Message:   []byte("ERROR: cancelled context should stop before matching"),
			})

			canceledCtx, cancel := context.WithCancel(context.Background())
			cancel()

			compiled, err := alert.CompileRule(alert.AlertRule{
				Name:          "cancel-test",
				Kind:          tc.kind,
				Enabled:       true,
				Severity:      "critical",
				Target:        tc.target,
				ConditionJSON: tc.conditionJSON,
				Channels:      []string{"email"},
			})
			if err != nil {
				t.Fatalf("compile rule: %v", err)
			}

			directResp := RulePreviewResponse{
				MatchedTargets: []MatchedTarget{},
				SampleLines:    []string{},
			}
			switch tc.kind {
			case "metric":
				srv.previewMetricRule(canceledCtx, &directResp, compiled)
			case "log":
				srv.previewLogRule(canceledCtx, &directResp, compiled)
			case "container":
				srv.previewContainerRule(canceledCtx, &directResp, compiled)
			}
			if directResp.WouldFireNow || len(directResp.MatchedTargets) != 0 || directResp.RecentMatches24h != 0 || len(directResp.SampleLines) != 0 {
				t.Errorf("expected empty response on cancelled context, got %+v", directResp)
			}

			body, err := json.Marshal(RulePreviewRequest{
				Kind:          tc.kind,
				Target:        tc.target,
				Severity:      "critical",
				ConditionJSON: tc.conditionJSON,
				Channels:      []string{"email"},
			})
			if err != nil {
				t.Fatalf("marshal payload: %v", err)
			}
			req := httptest.NewRequest(http.MethodPost, "/api/v1/alerts/rules/preview", bytes.NewReader(body)).WithContext(canceledCtx)
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			srv.handlePreviewRule(rec, req)

			if rec.Code != http.StatusRequestTimeout {
				t.Fatalf("expected HTTP %d for cancelled preview request, got %d: %s", http.StatusRequestTimeout, rec.Code, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), "preview_canceled") {
				t.Errorf("expected preview_canceled error code, got %s", rec.Body.String())
			}
		})
	}
}
