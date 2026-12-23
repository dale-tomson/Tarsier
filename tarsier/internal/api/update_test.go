package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/update"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func releaseTransport(tag string) roundTripFunc {
	return func(r *http.Request) (*http.Response, error) {
		body := `{"tag_name":"` + tag + `","html_url":"https://github.com/owner/repo/releases/tag/` + tag + `","draft":false,"prerelease":false}`
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(body)),
			Request:    r,
		}, nil
	}
}

func attachUpdateChecker(t *testing.T, srv *Server, clock *mockClock, enabled bool, rt http.RoundTripper) *update.Checker {
	t.Helper()
	srv.mu.Lock()
	srv.cfg.UpdateCheck.Enabled = &enabled
	srv.cfg.UpdateCheck.Repo = "owner/repo"
	srv.mu.Unlock()
	checker := update.New(context.Background(), update.Options{
		Version:  "1.3.2",
		Repo:     "owner/repo",
		Interval: time.Hour,
		Enabled:  enabled,
		Client:   &http.Client{Transport: rt},
		Clock:    clock,
	})
	srv.mu.Lock()
	srv.updateChecker = checker
	srv.mu.Unlock()
	return checker
}

func doUpdateRequest(t *testing.T, srv *Server, method, path string, cookie *http.Cookie) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, "http://localhost:8080"+path, nil)
	if cookie != nil {
		req.AddCookie(cookie)
	}
	rec := httptest.NewRecorder()
	srv.Router().ServeHTTP(rec, req)
	return rec
}

func TestSystemHealth_UpdateBlockIncludedAndOmitted(t *testing.T) {
	clock := &mockClock{now: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}
	srv, store, cookie := setupMetricsTestServer(t, clock)
	t.Cleanup(func() { _ = store.Close() })

	attachUpdateChecker(t, srv, clock, true, releaseTransport("v1.4.0"))
	if _, err := srv.updateChecker.CheckNow(context.Background()); err != nil {
		t.Fatalf("CheckNow: %v", err)
	}

	rec := doUpdateRequest(t, srv, http.MethodGet, "/api/v1/system/health", cookie)
	if rec.Code != http.StatusOK {
		t.Fatalf("health = %d (body: %s)", rec.Code, rec.Body.String())
	}
	var resp SystemHealthResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode health: %v", err)
	}
	if resp.Update == nil {
		t.Fatal("health update block missing when enabled")
	}
	if resp.Update.Latest != "1.4.0" || !resp.Update.UpdateAvailable {
		t.Errorf("health update = %+v", resp.Update)
	}

	srv.mu.Lock()
	disabled := false
	srv.cfg.UpdateCheck.Enabled = &disabled
	srv.mu.Unlock()

	rec = doUpdateRequest(t, srv, http.MethodGet, "/api/v1/system/health", cookie)
	if rec.Code != http.StatusOK {
		t.Fatalf("disabled health = %d (body: %s)", rec.Code, rec.Body.String())
	}
	resp = SystemHealthResponse{}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode disabled health: %v", err)
	}
	if resp.Update != nil {
		t.Errorf("health update block present when disabled: %+v", resp.Update)
	}
}

func TestUpdateCheck_AuthAndRateLimit(t *testing.T) {
	clock := &mockClock{now: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}
	srv, store, cookie := setupMetricsTestServer(t, clock)
	t.Cleanup(func() { _ = store.Close() })
	attachUpdateChecker(t, srv, clock, true, releaseTransport("v1.4.0"))

	rec := doUpdateRequest(t, srv, http.MethodPost, "/api/v1/system/update-check", nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated update-check = %d, want 401", rec.Code)
	}

	rec = doUpdateRequest(t, srv, http.MethodPost, "/api/v1/system/update-check", cookie)
	if rec.Code != http.StatusOK {
		t.Fatalf("first update-check = %d (body: %s)", rec.Code, rec.Body.String())
	}
	var st update.Status
	if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if st.Latest != "1.4.0" || !st.UpdateAvailable {
		t.Errorf("status = %+v", st)
	}

	rec = doUpdateRequest(t, srv, http.MethodPost, "/api/v1/system/update-check", cookie)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second update-check = %d, want 429 (body: %s)", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Retry-After"); got != "60" {
		t.Errorf("Retry-After = %q, want 60", got)
	}
}

func TestUpdateCheck_Disabled(t *testing.T) {
	clock := &mockClock{now: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}
	srv, store, cookie := setupMetricsTestServer(t, clock)
	t.Cleanup(func() { _ = store.Close() })
	attachUpdateChecker(t, srv, clock, false, releaseTransport("v1.4.0"))

	rec := doUpdateRequest(t, srv, http.MethodPost, "/api/v1/system/update-check", cookie)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("disabled update-check = %d, want 503 (body: %s)", rec.Code, rec.Body.String())
	}
}
