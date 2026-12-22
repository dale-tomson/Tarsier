package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/model"
)

func TestContainersAPI_ListMergesLiveAndDailyStats(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 15, 14, 0, 0, 0, time.UTC)
	clock := &mockClock{now: now}

	srv, store, cookie := setupMetricsTestServer(t, clock)
	defer store.Close()

	// 1. Seed container records in config.db
	recentLastSeen := now.Unix() - 1000
	err := store.Config.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(txCtx, `
			INSERT INTO container (id, name, image, first_seen, last_seen, last_status, restart_count)
			VALUES
				('id-green', 'service-green', 'alpine:3.18', 1700000000, 1700001000, 'running', 0),
				('id-amber', 'service-amber', 'redis:7', 1700000000, 1700001000, 'running', 2),
				('id-red', 'service-red', 'postgres:16', 1700000000, ?, 'exited', 0);
		`, recentLastSeen)
		return err
	})
	if err != nil {
		t.Fatalf("seed containers failed: %v", err)
	}

	// 2. Push live metrics into HotCache for service-green
	srv.hotCache.Record(
		model.MetricSample{Entity: "container:service-green", Metric: "cpu_pct", TS: now.Unix(), Value: 12.5},
		model.MetricSample{Entity: "container:service-green", Metric: "mem_used", TS: now.Unix(), Value: 52428800},
		model.MetricSample{Entity: "container:service-green", Metric: "mem_limit", TS: now.Unix(), Value: 268435456},
		model.MetricSample{Entity: "container:service-green", Metric: "net_rx_bps", TS: now.Unix(), Value: 1024.0},
		model.MetricSample{Entity: "container:service-green", Metric: "net_tx_bps", TS: now.Unix(), Value: 2048.0},
	)

	// 3. Seed today's sample_1m aggregates in metrics.db
	todayStart := (now.Unix() / 86400) * 86400
	err = store.Metrics.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		res, err := tx.ExecContext(txCtx, `INSERT INTO series (entity, metric) VALUES ('container:service-green', 'cpu_pct');`)
		if err != nil {
			return err
		}
		cpuSeriesID, _ := res.LastInsertId()

		res, err = tx.ExecContext(txCtx, `INSERT INTO series (entity, metric) VALUES ('container:service-green', 'mem_used');`)
		if err != nil {
			return err
		}
		memSeriesID, _ := res.LastInsertId()

		// Insert 1m rollup sample
		_, err = tx.ExecContext(txCtx, `
			INSERT INTO sample_1m (series_id, ts, avg, min, max)
			VALUES
				(?, ?, 10.0, 5.0, 30.0),
				(?, ?, 50000000.0, 40000000.0, 60000000.0);
		`, cpuSeriesID, todayStart+60, memSeriesID, todayStart+60)
		return err
	})
	if err != nil {
		t.Fatalf("seed metrics failed: %v", err)
	}

	// 4. Query GET /api/v1/containers
	req := httptest.NewRequest(http.MethodGet, "/api/v1/containers", nil)
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()

	srv.Router().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp ContainersListResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response failed: %v", err)
	}

	if !resp.DockerConnected {
		t.Errorf("expected DockerConnected to be true")
	}

	if len(resp.Containers) != 3 {
		t.Fatalf("expected 3 containers, got %d", len(resp.Containers))
	}

	// Verify health mappings
	containerMap := make(map[string]ContainerListItem)
	for _, c := range resp.Containers {
		containerMap[c.Name] = c
	}

	green := containerMap["service-green"]
	if green.Health != "green" {
		t.Errorf("expected service-green health 'green', got %q", green.Health)
	}
	if green.Metrics.CPUPct != 12.5 {
		t.Errorf("expected live CPU 12.5, got %.2f", green.Metrics.CPUPct)
	}
	if green.Metrics.MemUsed != 52428800 {
		t.Errorf("expected live MemUsed 52428800, got %d", green.Metrics.MemUsed)
	}
	if green.Today.CPU.AvgPct != 10.0 || green.Today.CPU.PeakPct != 30.0 {
		t.Errorf("expected today CPU avg 10.0 / peak 30.0, got avg %.2f / peak %.2f", green.Today.CPU.AvgPct, green.Today.CPU.PeakPct)
	}
	if green.Today.RAM.AvgBytes != 50000000 || green.Today.RAM.PeakBytes != 60000000 {
		t.Errorf("expected today RAM avg 50000000 / peak 60000000, got avg %d / peak %d", green.Today.RAM.AvgBytes, green.Today.RAM.PeakBytes)
	}

	amber := containerMap["service-amber"]
	if amber.Health != "amber" {
		t.Errorf("expected service-amber health 'amber', got %q", amber.Health)
	}

	red := containerMap["service-red"]
	if red.Health != "red" {
		t.Errorf("expected service-red health 'red', got %q", red.Health)
	}
}

func TestContainersAPI_DetailAndNotFound(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 15, 14, 0, 0, 0, time.UTC)
	clock := &mockClock{now: now}

	srv, store, cookie := setupMetricsTestServer(t, clock)
	defer store.Close()

	// Seed container and events
	err := store.Config.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(txCtx, `
			INSERT INTO container (id, name, image, first_seen, last_seen, last_status, restart_count)
			VALUES ('cid-100', 'api-service', 'api:v2', 1700000000, 1700005000, 'running', 1);

			INSERT INTO container_event (container_id, ts, type, detail)
			VALUES
				('cid-100', 1700001000, 'start', ''),
				('cid-100', 1700002000, 'oom', 'oom=true'),
				('cid-100', 1700003000, 'die', 'exit_code=137 oom=true');
		`)
		return err
	})
	if err != nil {
		t.Fatalf("seed config failed: %v", err)
	}

	// Seed sample_1d historical daily metrics
	day1 := (now.Unix()/86400)*86400 - 86400
	day2 := day1 - 86400
	err = store.Metrics.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		res, err := tx.ExecContext(txCtx, `INSERT INTO series (entity, metric) VALUES ('container:api-service', 'cpu_pct');`)
		if err != nil {
			return err
		}
		sID, _ := res.LastInsertId()

		_, err = tx.ExecContext(txCtx, `
			INSERT INTO sample_1d (series_id, ts, avg, min, max)
			VALUES
				(?, ?, 5.5, 1.0, 22.0),
				(?, ?, 7.0, 2.0, 35.0);
		`, sID, day2, sID, day1)
		return err
	})
	if err != nil {
		t.Fatalf("seed sample_1d failed: %v", err)
	}

	// 1. Successful container detail
	req := httptest.NewRequest(http.MethodGet, "/api/v1/containers/api-service?days=7", nil)
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()

	srv.Router().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
	}

	var detail ContainerDetailResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &detail); err != nil {
		t.Fatalf("decode detail response failed: %v", err)
	}

	if detail.Container.Name != "api-service" {
		t.Errorf("expected container name 'api-service', got %q", detail.Container.Name)
	}
	if len(detail.RecentEvents) != 3 {
		t.Errorf("expected 3 recent events, got %d", len(detail.RecentEvents))
	}
	if len(detail.DailyHistory) != 2 {
		t.Errorf("expected 2 daily history entries, got %d", len(detail.DailyHistory))
	}

	// 2. 404 Not Found for non-existing container
	req404 := httptest.NewRequest(http.MethodGet, "/api/v1/containers/nonexistent", nil)
	req404.AddCookie(cookie)
	rec404 := httptest.NewRecorder()

	srv.Router().ServeHTTP(rec404, req404)

	if rec404.Code != http.StatusNotFound {
		t.Fatalf("expected 404 Not Found, got %d", rec404.Code)
	}

	var errResp map[string]map[string]string
	_ = json.Unmarshal(rec404.Body.Bytes(), &errResp)
	if errResp["error"]["code"] != "not_found" {
		t.Errorf("expected error code 'not_found', got %v", errResp)
	}
}

func TestContainersAPI_RequiresAuth(t *testing.T) {
	srv, store, _ := setupMetricsTestServer(t, nil)
	defer store.Close()

	req := httptest.NewRequest(http.MethodGet, "/api/v1/containers", nil)
	rec := httptest.NewRecorder()

	srv.Router().ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 Unauthorized, got %d", rec.Code)
	}
}

func TestContainersAPI_DeduplicatesMultipleIDsPerName(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 15, 14, 0, 0, 0, time.UTC)
	clock := &mockClock{now: now}

	srv, store, cookie := setupMetricsTestServer(t, clock)
	defer store.Close()

	// Seed multiple rows for same container name across restarts/recreations
	recentLastSeen := now.Unix() - 1000
	err := store.Config.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(txCtx, `
			INSERT INTO container (id, name, image, first_seen, last_seen, last_status, restart_count)
			VALUES
				('old-id', 'recreated-app', 'nginx:alpine', 1700000000, 1700001000, 'running', 0),
				('new-id', 'recreated-app', 'nginx:alpine', 1700001000, 1700002000, 'running', 1),
				('exited-id', 'other-app', 'redis:7', 1700000500, ?, 'exited', 0);
		`, recentLastSeen)
		return err
	})
	if err != nil {
		t.Fatalf("seed containers failed: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/containers", nil)
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()

	srv.Router().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rec.Code)
	}

	var resp ContainersListResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode list response failed: %v", err)
	}

	// Must contain exactly 2 containers: 1 for recreated-app and 1 for other-app
	if len(resp.Containers) != 2 {
		t.Fatalf("expected 2 deduplicated containers, got %d: %+v", len(resp.Containers), resp.Containers)
	}

	for _, c := range resp.Containers {
		if c.Name == "recreated-app" {
			if c.ID != "new-id" {
				t.Errorf("expected active container ID 'new-id', got %q", c.ID)
			}
			if c.RestartCount != 1 {
				t.Errorf("expected restart count 1, got %d", c.RestartCount)
			}
		}
	}
}

func TestContainersAPI_ExcludesExpiredExitedContainers(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 15, 14, 0, 0, 0, time.UTC)
	clock := &mockClock{now: now}

	srv, store, cookie := setupMetricsTestServer(t, clock)
	defer store.Close()

	nowUnix := now.Unix()
	err := store.Config.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(txCtx, `
			INSERT INTO container (id, name, image, first_seen, last_seen, last_status, restart_count)
			VALUES
				('id-active', 'active-app', 'nginx:alpine', ?, ?, 'running', 0),
				('id-recent-exited', 'recent-job', 'alpine:3.18', ?, ?, 'exited', 0),
				('id-old-exited', 'old-runner-1', 'alpine:3.18', ?, ?, 'exited', 0),
				('id-old-dead', 'old-runner-2', 'alpine:3.18', ?, ?, 'dead', 0),
				('id-recent-destroyed', 'destroyed-job', 'alpine:3.18', ?, ?, 'destroyed', 0);
		`,
			nowUnix-48*3600, nowUnix-36*3600,
			nowUnix-3*3600, nowUnix-2*3600,
			nowUnix-10*3600, nowUnix-7*3600,
			nowUnix-10*3600, nowUnix-7*3600,
			nowUnix-60, nowUnix-10,
		)
		return err
	})
	if err != nil {
		t.Fatalf("seed containers failed: %v", err)
	}

	// 1. Listing should only include active-app and recent-job (2h exited < 6h horizon);
	// expired exited/dead (7h ago) and destroyed (even 10s ago) must be excluded.
	req := httptest.NewRequest(http.MethodGet, "/api/v1/containers", nil)
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()
	srv.Router().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp ContainersListResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response failed: %v", err)
	}

	if len(resp.Containers) != 2 {
		t.Fatalf("expected 2 containers, got %d: %+v", len(resp.Containers), resp.Containers)
	}

	names := map[string]bool{}
	for _, c := range resp.Containers {
		names[c.Name] = true
	}
	if !names["active-app"] || !names["recent-job"] {
		t.Errorf("expected active-app and recent-job, got %v", names)
	}

	// 2. Detail endpoint for expired exited container should return 404
	reqExpired := httptest.NewRequest(http.MethodGet, "/api/v1/containers/old-runner-1", nil)
	reqExpired.AddCookie(cookie)
	recExpired := httptest.NewRecorder()
	srv.Router().ServeHTTP(recExpired, reqExpired)

	if recExpired.Code != http.StatusNotFound {
		t.Errorf("expected 404 Not Found for expired exited container, got %d", recExpired.Code)
	}

	// 3. Detail endpoint for destroyed container should return 404 immediately
	reqDestroyed := httptest.NewRequest(http.MethodGet, "/api/v1/containers/destroyed-job", nil)
	reqDestroyed.AddCookie(cookie)
	recDestroyed := httptest.NewRecorder()
	srv.Router().ServeHTTP(recDestroyed, reqDestroyed)

	if recDestroyed.Code != http.StatusNotFound {
		t.Errorf("expected 404 Not Found for destroyed container, got %d", recDestroyed.Code)
	}

	// 4. Detail endpoint for recent exited container should return 200
	reqRecent := httptest.NewRequest(http.MethodGet, "/api/v1/containers/recent-job", nil)
	reqRecent.AddCookie(cookie)
	recRecent := httptest.NewRecorder()
	srv.Router().ServeHTTP(recRecent, reqRecent)

	if recRecent.Code != http.StatusOK {
		t.Errorf("expected 200 OK for recent exited container, got %d: %s", recRecent.Code, recRecent.Body.String())
	}
}

func TestContainersAPI_DetailIncludesRecreatedContainerEvents(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 15, 14, 0, 0, 0, time.UTC)
	clock := &mockClock{now: now}

	srv, store, cookie := setupMetricsTestServer(t, clock)
	defer store.Close()

	err := store.Config.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(txCtx, `
			INSERT INTO container (id, name, image, first_seen, last_seen, last_status, restart_count)
			VALUES
				('old-id', 'web-api', 'api:v1', 1700000000, 1700001000, 'exited', 1),
				('new-id', 'web-api', 'api:v2', 1700002000, 1700003000, 'running', 0);

			INSERT INTO container_event (container_id, ts, type, detail)
			VALUES
				('old-id', 1700000500, 'die', 'exit_code=1'),
				('new-id', 1700002000, 'start', '');
		`)
		return err
	})
	if err != nil {
		t.Fatalf("seed config failed: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/containers/web-api", nil)
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()

	srv.Router().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
	}

	var detail ContainerDetailResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &detail); err != nil {
		t.Fatalf("decode detail failed: %v", err)
	}

	if detail.Container.ID != "new-id" {
		t.Errorf("expected latest container ID 'new-id', got %q", detail.Container.ID)
	}
	if len(detail.RecentEvents) != 2 {
		t.Fatalf("expected 2 events across old and new container IDs, got %d: %+v", len(detail.RecentEvents), detail.RecentEvents)
	}
	if detail.RecentEvents[0].Type != "start" || detail.RecentEvents[1].Type != "die" {
		t.Errorf("unexpected recent events order/types: %+v", detail.RecentEvents)
	}
}

func TestContainersAPI_DetailMatchesListWhenMultipleIncarnationsExist(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 15, 14, 0, 0, 0, time.UTC)
	clock := &mockClock{now: now}

	srv, store, cookie := setupMetricsTestServer(t, clock)
	defer store.Close()

	nowUnix := now.Unix()
	err := store.Config.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(txCtx, `
			INSERT INTO container (id, name, image, first_seen, last_seen, last_status, restart_count)
			VALUES
				('cid-running', '/quilltab', '/quillstone/quilltab:684d2b2e', ?, ?, 'running', 0),
				('cid-exited', 'quilltab', 'quillstone/quilltab:a42c0746', ?, ?, 'exited', 1);

			INSERT INTO container_event (container_id, ts, type, detail)
			VALUES
				('cid-exited', ?, 'die', 'exit_code=0'),
				('cid-running', ?, 'start', '');
		`,
			nowUnix-3600, nowUnix-1000,
			nowUnix-4000, nowUnix-500,
			nowUnix-500,
			nowUnix-3600,
		)
		return err
	})
	if err != nil {
		t.Fatalf("seed config failed: %v", err)
	}

	// 1. Listing endpoint must return cid-running with normalized name and image
	listReq := httptest.NewRequest(http.MethodGet, "/api/v1/containers", nil)
	listReq.AddCookie(cookie)
	listRec := httptest.NewRecorder()
	srv.Router().ServeHTTP(listRec, listReq)

	if listRec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK from list, got %d: %s", listRec.Code, listRec.Body.String())
	}

	var listResp ContainersListResponse
	if err := json.Unmarshal(listRec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode list response failed: %v", err)
	}

	if len(listResp.Containers) != 1 {
		t.Fatalf("expected 1 deduplicated container in list, got %d: %+v", len(listResp.Containers), listResp.Containers)
	}
	listed := listResp.Containers[0]
	if listed.ID != "cid-running" {
		t.Errorf("expected listed container ID 'cid-running', got %q", listed.ID)
	}
	if listed.Name != "quilltab" {
		t.Errorf("expected normalized listed name 'quilltab', got %q", listed.Name)
	}
	if listed.Image != "quillstone/quilltab:684d2b2e" {
		t.Errorf("expected normalized listed image 'quillstone/quilltab:684d2b2e', got %q", listed.Image)
	}

	// 2. Detail endpoint must select the exact same active incarnation and normalized fields
	detailPaths := []string{
		"/api/v1/containers/quilltab",
		"/api/v1/containers/%2Fquilltab",
		"/api/v1/containers//quilltab",
	}
	for _, path := range detailPaths {
		t.Run(path, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.AddCookie(cookie)
			rec := httptest.NewRecorder()
			srv.Router().ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s expected 200 OK, got %d: %s", path, rec.Code, rec.Body.String())
			}

			var detail ContainerDetailResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &detail); err != nil {
				t.Fatalf("decode detail response failed: %v", err)
			}

			if detail.Container.ID != listed.ID {
				t.Errorf("expected detail ID %q to match list ID %q", detail.Container.ID, listed.ID)
			}
			if detail.Container.Name != "quilltab" {
				t.Errorf("expected normalized detail name 'quilltab', got %q", detail.Container.Name)
			}
			if detail.Container.Image != listed.Image {
				t.Errorf("expected detail image %q to match list image %q", detail.Container.Image, listed.Image)
			}
			if detail.Container.State != "running" {
				t.Errorf("expected detail state 'running', got %q", detail.Container.State)
			}
			if len(detail.RecentEvents) != 2 {
				t.Errorf("expected 2 recent events across incarnations, got %d", len(detail.RecentEvents))
			}
		})
	}
}

func TestContainersAPI_DetailExpiredExitedDoesNotShadowActive(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 15, 14, 0, 0, 0, time.UTC)
	clock := &mockClock{now: now}

	srv, store, cookie := setupMetricsTestServer(t, clock)
	defer store.Close()

	nowUnix := now.Unix()
	err := store.Config.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(txCtx, `
			INSERT INTO container (id, name, image, first_seen, last_seen, last_status, restart_count)
			VALUES
				('cid-expired', 'quilltab', 'quillstone/quilltab:old', ?, ?, 'exited', 0),
				('cid-active', 'quilltab', '/quillstone/quilltab:new', ?, ?, 'running', 0),
				('cid-only-expired', 'retired-svc', 'quillstone/retired:v1', ?, ?, 'exited', 0);
		`,
			nowUnix-48*3600, nowUnix-30*3600,
			nowUnix-36*3600, nowUnix-35*3600,
			nowUnix-48*3600, nowUnix-30*3600,
		)
		return err
	})
	if err != nil {
		t.Fatalf("seed config failed: %v", err)
	}

	cases := []struct {
		name           string
		path           string
		expectedStatus int
		expectedID     string
		expectedImage  string
	}{
		{
			name:           "active container not shadowed by expired exited record",
			path:           "/api/v1/containers/quilltab",
			expectedStatus: http.StatusOK,
			expectedID:     "cid-active",
			expectedImage:  "quillstone/quilltab:new",
		},
		{
			name:           "only expired exited record returns 404",
			path:           "/api/v1/containers/retired-svc",
			expectedStatus: http.StatusNotFound,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			req.AddCookie(cookie)
			rec := httptest.NewRecorder()
			srv.Router().ServeHTTP(rec, req)

			if rec.Code != tc.expectedStatus {
				t.Fatalf("GET %s expected status %d, got %d: %s", tc.path, tc.expectedStatus, rec.Code, rec.Body.String())
			}

			if tc.expectedStatus == http.StatusOK {
				var detail ContainerDetailResponse
				if err := json.Unmarshal(rec.Body.Bytes(), &detail); err != nil {
					t.Fatalf("decode detail failed: %v", err)
				}
				if detail.Container.ID != tc.expectedID {
					t.Errorf("expected ID %q, got %q", tc.expectedID, detail.Container.ID)
				}
				if detail.Container.Image != tc.expectedImage {
					t.Errorf("expected image %q, got %q", tc.expectedImage, detail.Container.Image)
				}
			}
		})
	}
}

func TestContainersAPI_DetailMemPct(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 15, 14, 0, 0, 0, time.UTC)
	clock := &mockClock{now: now}
	srv, store, cookie := setupMetricsTestServer(t, clock)
	defer store.Close()

	if err := store.Config.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(txCtx, `
			INSERT INTO container (id, name, image, first_seen, last_seen, last_status, restart_count)
			VALUES
				('id-explicit', 'explicit-pct', 'alpine:3.18', 1700000000, 1700001000, 'running', 0),
				('id-fallback', 'fallback-pct', 'alpine:3.18', 1700000000, 1700001000, 'running', 0);
		`)
		return err
	}); err != nil {
		t.Fatalf("seed containers: %v", err)
	}

	srv.hotCache.Record(
		model.MetricSample{Entity: "container:explicit-pct", Metric: "mem_used", TS: now.Unix(), Value: 100},
		model.MetricSample{Entity: "container:explicit-pct", Metric: "mem_limit", TS: now.Unix(), Value: 200},
		model.MetricSample{Entity: "container:explicit-pct", Metric: "mem_pct", TS: now.Unix(), Value: 42.5},
		model.MetricSample{Entity: "container:fallback-pct", Metric: "mem_used", TS: now.Unix(), Value: 50},
		model.MetricSample{Entity: "container:fallback-pct", Metric: "mem_limit", TS: now.Unix(), Value: 200},
	)

	cases := []struct {
		name string
		want float64
	}{
		{name: "explicit-pct", want: 42.5},
		{name: "fallback-pct", want: 25.0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/v1/containers/"+tc.name, nil)
			req.AddCookie(cookie)
			rec := httptest.NewRecorder()
			srv.Router().ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("expected 200, got %d (body: %s)", rec.Code, rec.Body.String())
			}
			var resp ContainerDetailResponse
			if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
				t.Fatalf("decode: %v", err)
			}
			if resp.Container.Metrics.MemPct != tc.want {
				t.Errorf("mem_pct = %v, want %v", resp.Container.Metrics.MemPct, tc.want)
			}
		})
	}
}

func TestHandleContainerDetail_InvalidDays(t *testing.T) {
	srv, store, cookie := setupMetricsTestServer(t, &mockClock{now: time.Date(2026, 11, 15, 14, 0, 0, 0, time.UTC)})
	defer store.Close()

	for _, query := range []string{"?days=abc", "?days=0", "?days=99"} {
		t.Run(query, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/v1/containers/app"+query, nil)
			req.AddCookie(cookie)
			rec := httptest.NewRecorder()
			srv.Router().ServeHTTP(rec, req)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("expected 400, got %d (body: %s)", rec.Code, rec.Body.String())
			}
			var errResp struct {
				Error struct {
					Code string `json:"code"`
				} `json:"error"`
			}
			if err := json.NewDecoder(rec.Body).Decode(&errResp); err != nil {
				t.Fatalf("decode error body: %v", err)
			}
			if errResp.Error.Code != "invalid_param" {
				t.Errorf("error code = %q, want invalid_param", errResp.Error.Code)
			}
		})
	}
}
