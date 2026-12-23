package update

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/db"
)

type fakeClock struct {
	now time.Time
}

func (f *fakeClock) Now() time.Time { return f.now }

func newTestChecker(t *testing.T, version string, handler http.HandlerFunc, clock *fakeClock) (*Checker, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	if clock == nil {
		clock = &fakeClock{now: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}
	}
	c := New(context.Background(), Options{
		Version:  version,
		Repo:     "owner/repo",
		Interval: time.Hour,
		Enabled:  true,
		Client:   &http.Client{},
		Clock:    clock,
	})
	c.apiBaseURL = srv.URL
	return c, srv
}

func TestParseAndCompareSemver(t *testing.T) {
	parseCases := []struct {
		name string
		raw  string
		ok   bool
		pre  bool
	}{
		{"plain", "1.2.3", true, false},
		{"v prefix", "v1.2.3", true, false},
		{"prerelease", "1.2.3-rc1", true, true},
		{"build metadata", "1.2.3+build.5", true, false},
		{"dev", "dev", false, false},
		{"empty", "", false, false},
		{"two parts", "1.2", false, false},
		{"non numeric", "1.two.3", false, false},
		{"negative", "1.-2.3", false, false},
	}
	for _, tc := range parseCases {
		t.Run("parse_"+tc.name, func(t *testing.T) {
			v, ok := parseSemver(tc.raw)
			if ok != tc.ok {
				t.Fatalf("parseSemver(%q) ok=%v, want %v", tc.raw, ok, tc.ok)
			}
			if ok && v.prerelease != tc.pre {
				t.Fatalf("parseSemver(%q) prerelease=%v, want %v", tc.raw, v.prerelease, tc.pre)
			}
		})
	}

	compareCases := []struct {
		name string
		a, b string
		want int
	}{
		{"minor numeric ordering", "1.10.0", "1.9.0", 1},
		{"major", "2.0.0", "1.99.99", 1},
		{"patch lower", "1.2.3", "1.2.4", -1},
		{"equal with v", "v1.2.3", "1.2.3", 0},
	}
	for _, tc := range compareCases {
		t.Run("compare_"+tc.name, func(t *testing.T) {
			a, ok := parseSemver(tc.a)
			if !ok {
				t.Fatalf("parse %q failed", tc.a)
			}
			b, ok := parseSemver(tc.b)
			if !ok {
				t.Fatalf("parse %q failed", tc.b)
			}
			if got := compareSemver(a, b); got != tc.want {
				t.Fatalf("compareSemver(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
			}
		})
	}
}

func TestCheckLatestRelease(t *testing.T) {
	cases := []struct {
		name      string
		current   string
		tag       string
		wantAvail bool
		wantLast  string
	}{
		{"newer", "1.3.2", "v1.4.0", true, "1.4.0"},
		{"same", "1.3.2", "1.3.2", false, "1.3.2"},
		{"older", "1.3.2", "v1.2.9", false, "1.2.9"},
		{"minor numeric", "1.9.0", "1.10.0", true, "1.10.0"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clock := &fakeClock{now: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}
			handler := func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/repos/owner/repo/releases/latest" {
					t.Errorf("unexpected path %q", r.URL.Path)
				}
				if got := r.Header.Get("User-Agent"); got != "tarsier/"+tc.current {
					t.Errorf("User-Agent = %q", got)
				}
				if got := r.Header.Get("Accept"); got != "application/vnd.github+json" {
					t.Errorf("Accept = %q", got)
				}
				w.Header().Set("ETag", `"etag-1"`)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"tag_name":   tc.tag,
					"html_url":   "https://github.com/owner/repo/releases/tag/" + tc.tag,
					"draft":      false,
					"prerelease": false,
				})
			}
			c, _ := newTestChecker(t, tc.current, handler, clock)
			st, err := c.CheckNow(context.Background())
			if err != nil {
				t.Fatalf("CheckNow error: %v", err)
			}
			if st.Current != tc.current {
				t.Errorf("Current = %q, want %q", st.Current, tc.current)
			}
			if st.Latest != tc.wantLast {
				t.Errorf("Latest = %q, want %q", st.Latest, tc.wantLast)
			}
			if st.UpdateAvailable != tc.wantAvail {
				t.Errorf("UpdateAvailable = %v, want %v", st.UpdateAvailable, tc.wantAvail)
			}
			if st.Error != "" {
				t.Errorf("Error = %q, want empty", st.Error)
			}
			if !st.CheckedAt.Equal(clock.now) {
				t.Errorf("CheckedAt = %v, want %v", st.CheckedAt, clock.now)
			}
			if !strings.HasPrefix(st.URL, "https://github.com/") {
				t.Errorf("URL = %q, want github release URL", st.URL)
			}
		})
	}
}

func TestCheckNotModified(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}
	var calls atomic.Int32
	handler := func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n == 1 {
			w.Header().Set("ETag", `"etag-v1"`)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tag_name": "v1.4.0",
				"html_url": "https://github.com/owner/repo/releases/tag/v1.4.0",
			})
			return
		}
		if got := r.Header.Get("If-None-Match"); got != `"etag-v1"` {
			t.Errorf("If-None-Match = %q, want etag-v1", got)
		}
		w.WriteHeader(http.StatusNotModified)
	}
	c, _ := newTestChecker(t, "1.3.2", handler, clock)
	if _, err := c.CheckNow(context.Background()); err != nil {
		t.Fatalf("first CheckNow: %v", err)
	}
	clock.now = clock.now.Add(2 * time.Minute)
	st, err := c.CheckNow(context.Background())
	if err != nil {
		t.Fatalf("second CheckNow: %v", err)
	}
	if st.Latest != "1.4.0" || !st.UpdateAvailable {
		t.Errorf("304 changed status: %+v", st)
	}
	if st.Error != "" {
		t.Errorf("Error = %q, want empty", st.Error)
	}
	if !st.CheckedAt.Equal(clock.now) {
		t.Errorf("CheckedAt = %v, want %v", st.CheckedAt, clock.now)
	}
}

func TestCheckErrorsKeepPreviousLatest(t *testing.T) {
	cases := []struct {
		name     string
		handler  http.HandlerFunc
		wantText string
	}{
		{
			name: "403 rate limit",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusForbidden)
			},
			wantText: "403",
		},
		{
			name: "500",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusInternalServerError)
			},
			wantText: "500",
		},
		{
			name: "malformed json",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, `{"tag_name":`)
			},
			wantText: "decode response",
		},
		{
			name: "oversized body",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, strings.Repeat("a", maxResponseBytes+10))
			},
			wantText: "exceeds 64 KiB",
		},
		{
			name: "prerelease ignored",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"tag_name":   "v2.0.0-rc1",
					"html_url":   "https://github.com/owner/repo/releases/tag/v2.0.0-rc1",
					"prerelease": true,
				})
			},
			wantText: "",
		},
		{
			name: "draft ignored",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"tag_name": "v2.0.0",
					"html_url": "https://github.com/owner/repo/releases/tag/v2.0.0",
					"draft":    true,
				})
			},
			wantText: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clock := &fakeClock{now: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}
			c, _ := newTestChecker(t, "1.3.2", tc.handler, clock)
			c.mu.Lock()
			c.status.Latest = "1.3.5"
			c.status.URL = "https://github.com/owner/repo/releases/tag/v1.3.5"
			c.status.UpdateAvailable = true
			c.mu.Unlock()

			st, err := c.CheckNow(context.Background())
			if err != nil {
				t.Fatalf("CheckNow error: %v", err)
			}
			if tc.wantText == "" {
				if st.Error != "" {
					t.Fatalf("Error = %q, want empty", st.Error)
				}
			} else if !strings.Contains(st.Error, tc.wantText) {
				t.Fatalf("Error = %q, want containing %q", st.Error, tc.wantText)
			}
			if st.Latest != "1.3.5" {
				t.Errorf("Latest = %q, want previous 1.3.5", st.Latest)
			}
			if st.URL != "https://github.com/owner/repo/releases/tag/v1.3.5" {
				t.Errorf("URL = %q, want previous URL", st.URL)
			}
			if !st.UpdateAvailable {
				t.Errorf("UpdateAvailable = false, want previous true")
			}
		})
	}
}

func TestCheckNowRateLimit(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}
	var calls atomic.Int32
	handler := func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"tag_name": "v1.4.0"})
	}
	c, _ := newTestChecker(t, "1.3.2", handler, clock)
	if _, err := c.CheckNow(context.Background()); err != nil {
		t.Fatalf("first CheckNow: %v", err)
	}
	clock.now = clock.now.Add(30 * time.Second)
	if _, err := c.CheckNow(context.Background()); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("second CheckNow err = %v, want ErrRateLimited", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("handler calls = %d, want 1", calls.Load())
	}
	clock.now = clock.now.Add(31 * time.Second)
	if _, err := c.CheckNow(context.Background()); err != nil {
		t.Fatalf("third CheckNow: %v", err)
	}
	if calls.Load() != 2 {
		t.Fatalf("handler calls = %d, want 2", calls.Load())
	}
}

func TestStartSkippedWhenDisabledOrDev(t *testing.T) {
	cases := []struct {
		name    string
		enabled bool
		version string
	}{
		{"disabled", false, "1.3.2"},
		{"dev", true, "dev"},
		{"unparsable", true, "nightly"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := New(context.Background(), Options{
				Version:  tc.version,
				Repo:     "owner/repo",
				Interval: time.Hour,
				Enabled:  tc.enabled,
			})
			c.Start(context.Background())
			c.mu.Lock()
			started := c.started
			c.mu.Unlock()
			if started {
				t.Fatalf("Start launched goroutine for %s", tc.name)
			}
		})
	}
}

func TestStatusPersistedInKV(t *testing.T) {
	dir := t.TempDir()
	store, err := db.Open(context.Background(), dir)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	clock := &fakeClock{now: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}
	handler := func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"tag_name": "v1.4.0",
			"html_url": "https://github.com/owner/repo/releases/tag/v1.4.0",
		})
	}
	srv := httptest.NewServer(http.HandlerFunc(handler))
	t.Cleanup(srv.Close)

	c := New(context.Background(), Options{
		Version:  "1.3.2",
		Repo:     "owner/repo",
		Interval: time.Hour,
		Enabled:  true,
		ConfigDB: store.Config,
		Clock:    clock,
	})
	c.apiBaseURL = srv.URL
	if _, err := c.CheckNow(context.Background()); err != nil {
		t.Fatalf("CheckNow: %v", err)
	}

	reloaded := New(context.Background(), Options{
		Version:  "1.3.2",
		Repo:     "owner/repo",
		Interval: time.Hour,
		Enabled:  true,
		ConfigDB: store.Config,
		Clock:    clock,
	})
	st := reloaded.Status()
	if st.Latest != "1.4.0" || !st.UpdateAvailable || st.URL != "https://github.com/owner/repo/releases/tag/v1.4.0" {
		t.Fatalf("reloaded status = %+v", st)
	}
}
