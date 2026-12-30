package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/ingest"
)

func requestAPIRequest(t *testing.T, srv *Server, cookie *http.Cookie, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "http://localhost:8080"+path, nil)
	if cookie != nil {
		req.AddCookie(cookie)
	}
	rec := httptest.NewRecorder()
	srv.Router().ServeHTTP(rec, req)
	return rec
}

func seedRequestDict(t *testing.T, srv *Server) {
	t.Helper()
	err := srv.metricsDB.ExecWrite(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO req_dict (id, kind, source_id, value) VALUES
			(1, 1, 0, 'checkout'),
			(2, 2, 1, '/a'),
			(3, 2, 1, '/b'),
			(4, 3, 0, 'browser:chrome:120'),
			(5, 3, 0, 'bot:bot');`)
		return err
	})
	if err != nil {
		t.Fatalf("seed req_dict: %v", err)
	}
}

func seedRawRequests(t *testing.T, srv *Server, rows []struct {
	ts       int64
	method   int
	routeID  int64
	status   int
	duration int64
	ip       string
	uaID     int64
}) {
	t.Helper()
	err := srv.metricsDB.ExecWrite(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
		stmt, err := tx.PrepareContext(ctx, `
			INSERT INTO req_raw (ts, source_id, method, route_id, status, duration_ms, ip, ua_id)
			VALUES (?, 1, ?, ?, ?, ?, ?, ?);`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, row := range rows {
			if _, err := stmt.ExecContext(ctx, row.ts, row.method, row.routeID, row.status, row.duration, row.ip, row.uaID); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("seed req_raw: %v", err)
	}
}

func TestSelectRequestTier_AutoTable(t *testing.T) {
	now := int64(1_800_000_000)
	rawRet := 7 * 24 * time.Hour
	hourlyRet := 30 * 24 * time.Hour

	cases := []struct {
		name     string
		tier     string
		span     int64
		fromAgo  int64
		wantTier string
	}{
		{"short range inside raw retention", "auto", 3 * 3600, 3 * 3600, "raw"},
		{"exactly six hours raw", "auto", 6 * 3600, 6 * 3600, "raw"},
		{"over six hours uses hourly", "auto", 6*3600 + 1, 6*3600 + 1, "hourly"},
		{"raw retention boundary", "auto", 3600, 7 * 86400, "raw"},
		{"beyond raw retention but within hourly", "auto", 2 * 3600, 8 * 86400, "hourly"},
		{"at hourly retention boundary", "auto", 3600, 30 * 86400, "hourly"},
		{"beyond hourly retention uses daily", "auto", 2 * 3600, 31 * 86400, "daily"},
		{"explicit raw override", "raw", 10 * 86400, 10 * 86400, "raw"},
		{"explicit hourly override", "hourly", 3600, 60 * 86400, "hourly"},
		{"explicit daily override", "daily", 3600, 3600, "daily"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			from := now - tc.fromAgo
			to := from + tc.span
			if got := selectRequestTier(tc.tier, from, to, now, rawRet, hourlyRet); got != tc.wantTier {
				t.Errorf("selectRequestTier(%q, span=%d, ago=%d) = %q, want %q", tc.tier, tc.span, tc.fromAgo, got, tc.wantTier)
			}
		})
	}
}

func TestRequestsAPI_GroupByWeekMonthYear(t *testing.T) {
	now := time.Date(2027, 2, 2, 12, 0, 0, 0, time.UTC)
	clock := &mockClock{now: now}
	srv, store, cookie := setupMetricsTestServer(t, clock)
	defer store.Close()
	seedRequestDict(t, srv)

	seedSummary := func(day string, count, errCount, durSum, durMin, durMax int64) {
		t.Helper()
		ts, err := time.ParseInLocation("2006-01-02", day, time.UTC)
		if err != nil {
			t.Fatalf("parse day: %v", err)
		}
		hist := [12]uint32{}
		hist[ingest.DurationBucket(durMax)] = uint32(count - errCount)
		hist[ingest.DurationBucket(durMin)] += uint32(errCount)
		if hist[0]+hist[1]+hist[2]+hist[3]+hist[4]+hist[5]+hist[6]+hist[7]+hist[8]+hist[9]+hist[10]+hist[11] == 0 {
			hist[0] = uint32(count)
		}
		err = store.Metrics.ExecWrite(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, `
				INSERT INTO req_1d (source_id, method, route_id, status_class, ua_family, ts,
					count, err_count, dur_sum, dur_min, dur_max, hist)
				VALUES (1, 1, 2, 2, 1, ?, ?, ?, ?, ?, ?, ?);`,
				ts.Unix(), count, errCount, durSum, durMin, durMax, ingest.EncodeHistogram(hist))
			return err
		})
		if err != nil {
			t.Fatalf("seed req_1d %s: %v", day, err)
		}
	}
	seedSummary("2026-01-05", 10, 1, 1000, 50, 200)
	seedSummary("2026-01-06", 5, 0, 500, 60, 150)
	seedSummary("2026-02-02", 7, 2, 700, 40, 300)
	seedSummary("2027-01-04", 3, 0, 300, 30, 100)

	base := "/api/v1/requests/summary?source=checkout&tier=daily&from=2026-01-01T00:00:00Z&to=2027-02-01T00:00:00Z&group="
	cases := []struct {
		group string
		want  map[int64]int64
	}{
		{
			group: "week",
			want: map[int64]int64{
				time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC).Unix(): 15,
				time.Date(2026, 2, 2, 0, 0, 0, 0, time.UTC).Unix(): 7,
				time.Date(2027, 1, 4, 0, 0, 0, 0, time.UTC).Unix(): 3,
			},
		},
		{
			group: "month",
			want: map[int64]int64{
				time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Unix(): 15,
				time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC).Unix(): 7,
				time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC).Unix(): 3,
			},
		},
		{
			group: "year",
			want: map[int64]int64{
				time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Unix(): 22,
				time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC).Unix(): 3,
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.group, func(t *testing.T) {
			rec := requestAPIRequest(t, srv, cookie, base+tc.group)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
			}
			var resp RequestSummaryResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode: %v", err)
			}
			if resp.Tier != "daily" || resp.Group != tc.group {
				t.Fatalf("tier/group = %q/%q, want daily/%s", resp.Tier, resp.Group, tc.group)
			}
			if len(resp.Buckets) != len(tc.want) {
				t.Fatalf("buckets = %+v, want %d buckets %v", resp.Buckets, len(tc.want), tc.want)
			}
			for _, bucket := range resp.Buckets {
				wantCount, ok := tc.want[bucket.TS]
				if !ok {
					t.Errorf("unexpected bucket ts=%d (%s)", bucket.TS, time.Unix(bucket.TS, 0).UTC())
					continue
				}
				if bucket.Count != wantCount {
					t.Errorf("bucket %s count = %d, want %d", time.Unix(bucket.TS, 0).UTC(), bucket.Count, wantCount)
				}
			}
		})
	}
}

func TestRequestsAPI_RawHourlyRoutesClientsRecent(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	clock := &mockClock{now: now}
	srv, store, cookie := setupMetricsTestServer(t, clock)
	defer store.Close()
	seedRequestDict(t, srv)

	baseTS := time.Date(2026, 12, 30, 11, 0, 0, 0, time.UTC).Unix()
	seedRawRequests(t, srv, []struct {
		ts       int64
		method   int
		routeID  int64
		status   int
		duration int64
		ip       string
		uaID     int64
	}{
		{baseTS + 10, ingest.MethodGet, 2, 200, 4, "203.0.113.1", 4},
		{baseTS + 20, ingest.MethodGet, 2, 500, 120, "203.0.113.1", 4},
		{baseTS + 30, ingest.MethodPost, 3, 404, 40, "198.51.100.7", 5},
	})

	// Raw summary
	rec := requestAPIRequest(t, srv, cookie, "/api/v1/requests/summary?source=checkout&tier=raw&group=hour&from=2026-12-30T11:00:00Z&to=2026-12-30T12:00:00Z")
	if rec.Code != http.StatusOK {
		t.Fatalf("raw summary status = %d: %s", rec.Code, rec.Body.String())
	}
	var summary RequestSummaryResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &summary); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	if summary.Tier != "raw" || summary.Group != "hour" || len(summary.Buckets) != 1 {
		t.Fatalf("summary = %+v", summary)
	}
	b := summary.Buckets[0]
	if b.TS != baseTS || b.Count != 3 || b.ErrCount != 2 || b.Min != 4 || b.Max != 120 {
		t.Fatalf("bucket = %+v", b)
	}
	if b.Avg <= 0 || b.P50 <= 0 || b.P95 < b.P50 || b.P99 < b.P95 {
		t.Fatalf("unexpected percentiles/stats: %+v", b)
	}
	if len(summary.Sources) != 1 || summary.Sources[0] != "checkout" {
		t.Fatalf("sources = %v", summary.Sources)
	}

	// Hourly summary from req_1h.
	err := store.Metrics.ExecWrite(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO req_1h (source_id, method, route_id, status_class, ua_family, ts,
				count, err_count, dur_sum, dur_min, dur_max, hist)
			VALUES (1, 1, 2, 2, 1, ?, 4, 1, 400, 50, 150, ?);`,
			baseTS-3600, ingest.EncodeHistogram([12]uint32{4}))
		return err
	})
	if err != nil {
		t.Fatalf("seed req_1h: %v", err)
	}
	rec = requestAPIRequest(t, srv, cookie, "/api/v1/requests/summary?source=checkout&tier=hourly&group=hour&from=2026-12-30T09:00:00Z&to=2026-12-30T12:00:00Z")
	if rec.Code != http.StatusOK {
		t.Fatalf("hourly summary status = %d: %s", rec.Code, rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &summary); err != nil {
		t.Fatalf("decode hourly summary: %v", err)
	}
	if len(summary.Buckets) != 1 || summary.Buckets[0].Count != 4 || summary.Buckets[0].ErrCount != 1 || summary.Buckets[0].Max != 150 {
		t.Fatalf("hourly summary buckets = %+v", summary.Buckets)
	}

	// Routes sorted by count and errors.
	rec = requestAPIRequest(t, srv, cookie, "/api/v1/requests/routes?source=checkout&from=2026-12-30T11:00:00Z&to=2026-12-30T12:00:00Z&limit=10&sort=count")
	if rec.Code != http.StatusOK {
		t.Fatalf("routes status = %d: %s", rec.Code, rec.Body.String())
	}
	var routes RequestRoutesResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &routes); err != nil {
		t.Fatalf("decode routes: %v", err)
	}
	if routes.Tier != "raw" || len(routes.Routes) != 2 || routes.Routes[0].Route != "/a" || routes.Routes[0].Count != 2 || routes.Routes[0].ErrCount != 1 {
		t.Fatalf("routes = %+v", routes)
	}

	// Clients from raw rows only.
	rec = requestAPIRequest(t, srv, cookie, "/api/v1/requests/clients?source=checkout&from=2026-12-30T11:00:00Z&to=2026-12-30T12:00:00Z&limit=10")
	if rec.Code != http.StatusOK {
		t.Fatalf("clients status = %d: %s", rec.Code, rec.Body.String())
	}
	var clients RequestClientsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &clients); err != nil {
		t.Fatalf("decode clients: %v", err)
	}
	if len(clients.Families) != 2 || len(clients.UALabels) != 2 || len(clients.IPs) != 2 {
		t.Fatalf("clients = %+v", clients)
	}
	if clients.IPs[0].IP != "203.0.113.1" || clients.IPs[0].Count != 2 {
		t.Fatalf("top ips = %+v", clients.IPs)
	}

	// Recent with status class filter and newest-first order.
	rec = requestAPIRequest(t, srv, cookie, "/api/v1/requests/recent?source=checkout&status_class=4xx&limit=10")
	if rec.Code != http.StatusOK {
		t.Fatalf("recent status = %d: %s", rec.Code, rec.Body.String())
	}
	var recent RequestRecentResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &recent); err != nil {
		t.Fatalf("decode recent: %v", err)
	}
	if len(recent.Rows) != 1 || recent.Rows[0].Status != 404 || recent.Rows[0].Route != "/b" || recent.Rows[0].Method != "POST" {
		t.Fatalf("recent rows = %+v", recent.Rows)
	}
}

func TestRequestsAPI_EmptyRanges(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	clock := &mockClock{now: now}
	srv, store, cookie := setupMetricsTestServer(t, clock)
	defer store.Close()
	seedRequestDict(t, srv)

	rec := requestAPIRequest(t, srv, cookie, "/api/v1/requests/summary?source=checkout&from=2026-01-01T00:00:00Z&to=2026-01-02T00:00:00Z")
	if rec.Code != http.StatusOK {
		t.Fatalf("summary empty status = %d: %s", rec.Code, rec.Body.String())
	}
	var summary RequestSummaryResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &summary); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	if summary.Buckets == nil || len(summary.Buckets) != 0 {
		t.Fatalf("summary buckets = %#v, want empty non-nil", summary.Buckets)
	}

	rec = requestAPIRequest(t, srv, cookie, "/api/v1/requests/routes?source=checkout&from=2026-01-01T00:00:00Z&to=2026-01-02T00:00:00Z")
	if rec.Code != http.StatusOK {
		t.Fatalf("routes empty status = %d: %s", rec.Code, rec.Body.String())
	}
	var routes RequestRoutesResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &routes); err != nil {
		t.Fatalf("decode routes: %v", err)
	}
	if routes.Routes == nil || len(routes.Routes) != 0 {
		t.Fatalf("routes = %#v, want empty non-nil", routes.Routes)
	}

	rec = requestAPIRequest(t, srv, cookie, "/api/v1/requests/clients?source=checkout&from=2026-01-01T00:00:00Z&to=2026-01-02T00:00:00Z")
	if rec.Code != http.StatusOK {
		t.Fatalf("clients empty status = %d: %s", rec.Code, rec.Body.String())
	}
	var clients RequestClientsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &clients); err != nil {
		t.Fatalf("decode clients: %v", err)
	}
	if clients.Families == nil || clients.UALabels == nil || clients.IPs == nil {
		t.Fatalf("clients empty slices should be non-nil: %+v", clients)
	}
	if len(clients.Families)+len(clients.UALabels)+len(clients.IPs) != 0 {
		t.Fatalf("clients should be empty: %+v", clients)
	}

	rec = requestAPIRequest(t, srv, cookie, "/api/v1/requests/recent?source=checkout")
	if rec.Code != http.StatusOK {
		t.Fatalf("recent empty status = %d: %s", rec.Code, rec.Body.String())
	}
	var recent RequestRecentResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &recent); err != nil {
		t.Fatalf("decode recent: %v", err)
	}
	if recent.Rows == nil || len(recent.Rows) != 0 {
		t.Fatalf("recent rows = %#v, want empty non-nil", recent.Rows)
	}
}

func TestRequestsAPI_LimitCapsAndValidation(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	clock := &mockClock{now: now}
	srv, store, cookie := setupMetricsTestServer(t, clock)
	defer store.Close()
	seedRequestDict(t, srv)

	for _, path := range []string{
		"/api/v1/requests/routes?limit=201",
		"/api/v1/requests/clients?limit=201",
		"/api/v1/requests/recent?limit=201",
	} {
		rec := requestAPIRequest(t, srv, cookie, path)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s status = %d, want 400", path, rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "limit exceeds maximum of 200") {
			t.Errorf("%s body = %s, want limit error", path, rec.Body.String())
		}
	}
	for _, path := range []string{
		"/api/v1/requests/summary?tier=daily&group=hour&from=2026-01-01T00:00:00Z&to=2026-01-02T00:00:00Z",
		"/api/v1/requests/summary?tier=daily&from=2020-01-01T00:00:00Z&to=2026-01-01T00:00:00Z",
		"/api/v1/requests/summary?tier=raw&group=week&from=2026-12-30T11:00:00Z&to=2026-12-30T12:00:00Z",
		"/api/v1/requests/recent?status_class=9xx",
		"/api/v1/requests/routes?sort=invalid",
	} {
		rec := requestAPIRequest(t, srv, cookie, path)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s status = %d, want 400 (body: %s)", path, rec.Code, rec.Body.String())
		}
	}
	// Default caps allow exactly the maximum.
	for _, path := range []string{
		"/api/v1/requests/routes?limit=200",
		"/api/v1/requests/clients?limit=200",
		"/api/v1/requests/recent?limit=200",
	} {
		rec := requestAPIRequest(t, srv, cookie, path)
		if rec.Code != http.StatusOK {
			t.Errorf("%s status = %d, want 200 (body: %s)", path, rec.Code, rec.Body.String())
		}
	}
}

func TestRequestsAPI_AuthRequired(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	clock := &mockClock{now: now}
	srv, store, _ := setupMetricsTestServer(t, clock)
	defer store.Close()

	for _, path := range []string{
		"/api/v1/requests/summary",
		"/api/v1/requests/routes",
		"/api/v1/requests/clients",
		"/api/v1/requests/recent",
	} {
		rec := requestAPIRequest(t, srv, nil, path)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s unauthenticated status = %d, want 401", path, rec.Code)
		}
	}
}
