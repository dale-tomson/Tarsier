package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/alert"
	"github.com/dale-tomson/Tarsier/internal/db"
	"github.com/dale-tomson/Tarsier/internal/docker"
)

func TestParseDurationOrDefault(t *testing.T) {
	tests := []struct {
		name       string
		val        string
		defaultVal time.Duration
		expected   time.Duration
	}{
		{
			name:       "valid duration",
			val:        "30m",
			defaultVal: 15 * time.Minute,
			expected:   30 * time.Minute,
		},
		{
			name:       "empty string returns default",
			val:        "",
			defaultVal: 24 * time.Hour,
			expected:   24 * time.Hour,
		},
		{
			name:       "invalid format returns default",
			val:        "invalid",
			defaultVal: 10 * time.Second,
			expected:   10 * time.Second,
		},
		{
			name:       "zero duration returns default",
			val:        "0s",
			defaultVal: 5 * time.Minute,
			expected:   5 * time.Minute,
		},
		{
			name:       "negative duration returns default",
			val:        "-10m",
			defaultVal: 1 * time.Hour,
			expected:   1 * time.Hour,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := parseDurationOrDefault(tt.val, tt.defaultVal)
			if got != tt.expected {
				t.Errorf("parseDurationOrDefault(%q, %v) = %v; want %v", tt.val, tt.defaultVal, got, tt.expected)
			}
		})
	}
}

func TestReloadAlertingOnSIGHUP_ResetsSourceResolver(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	store, err := db.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer store.Close()

	if _, err := store.Config.RW.Exec(
		`INSERT INTO source (id, kind, name, host_id, first_seen, last_seen) VALUES (1, 'container', 'api-v1', 1, 100, 100)`,
	); err != nil {
		t.Fatalf("insert source: %v", err)
	}

	resolver := alert.NewCachedSourceResolver(ctx, store.Config.RO, alert.DefaultSourceCacheCap)
	if got := resolver.ResolveSource("1"); got != "container:api-v1" {
		t.Fatalf("initial ResolveSource = %q; want %q", got, "container:api-v1")
	}
	if resolver.Len() != 1 {
		t.Fatalf("cache Len = %d; want 1", resolver.Len())
	}

	if _, err := store.Config.RW.Exec(`UPDATE source SET name = 'api-v2' WHERE id = 1`); err != nil {
		t.Fatalf("update source: %v", err)
	}

	// Still cached prior to SIGHUP reset.
	if got := resolver.ResolveSource("1"); got != "container:api-v1" {
		t.Fatalf("cached ResolveSource before SIGHUP = %q; want %q", got, "container:api-v1")
	}

	reloadAlertingOnSIGHUP(&alertingComponents{sourceResolver: resolver}, nil)
	if resolver.Len() != 0 {
		t.Fatalf("cache Len after SIGHUP reload = %d; want 0", resolver.Len())
	}

	if got := resolver.ResolveSource("1"); got != "container:api-v2" {
		t.Fatalf("ResolveSource after SIGHUP reload = %q; want %q", got, "container:api-v2")
	}
}

func TestParseContainersExitedRetention(t *testing.T) {
	tests := []struct {
		name     string
		val      string
		expected time.Duration
	}{
		{name: "default when empty", val: "", expected: 6 * time.Hour},
		{name: "hours duration", val: "12h", expected: 12 * time.Hour},
		{name: "days duration", val: "7d", expected: 7 * 24 * time.Hour},
		{name: "zero falls back to 6h", val: "0s", expected: 6 * time.Hour},
		{name: "negative falls back to 6h", val: "-1h", expected: 6 * time.Hour},
		{name: "invalid falls back to 6h", val: "invalid", expected: 6 * time.Hour},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := parseContainersExitedRetention(tc.val); got != tc.expected {
				t.Errorf("parseContainersExitedRetention(%q) = %v; want %v", tc.val, got, tc.expected)
			}
		})
	}
}

func TestReconcileDockerContainers_MarksAbsentDestroyed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	store, err := db.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer store.Close()

	if err := docker.SyncContainers(ctx, store.Config, []docker.ContainerInfo{
		{ID: "c-keep", Name: "web", Image: "nginx:alpine", State: "running"},
		{ID: "c-gone", Name: "ephemeral", Image: "alpine", State: "running"},
	}, 50, 6*time.Hour); err != nil {
		t.Fatalf("seed SyncContainers: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/containers/json", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("all") != "1" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"Id":"c-keep","Names":["/web"],"Image":"nginx:alpine","State":"running"}]`))
	})

	socketPath := filepath.Join("/tmp", fmt.Sprintf("td-boot-%d.sock", time.Now().UnixNano()))
	_ = os.Remove(socketPath)
	ln, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatalf("listen unix socket: %v", err)
	}
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = ln.Close()
		_ = os.Remove(socketPath)
	})

	client := docker.NewClient(socketPath)
	reconcileDockerContainers(ctx, client, store.Config, 50, 6*time.Hour)

	var keepStatus, goneStatus string
	if err := store.Config.RO.QueryRowContext(ctx, `SELECT last_status FROM container WHERE id = 'c-keep'`).Scan(&keepStatus); err != nil {
		t.Fatalf("query c-keep: %v", err)
	}
	if err := store.Config.RO.QueryRowContext(ctx, `SELECT last_status FROM container WHERE id = 'c-gone'`).Scan(&goneStatus); err != nil {
		t.Fatalf("query c-gone: %v", err)
	}
	if keepStatus != "running" {
		t.Errorf("expected c-keep status 'running', got %q", keepStatus)
	}
	if goneStatus != "destroyed" {
		t.Errorf("expected c-gone status 'destroyed', got %q", goneStatus)
	}
}
