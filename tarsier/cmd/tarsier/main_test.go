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
	"github.com/dale-tomson/Tarsier/internal/api"
	"github.com/dale-tomson/Tarsier/internal/config"
	"github.com/dale-tomson/Tarsier/internal/db"
	"github.com/dale-tomson/Tarsier/internal/docker"
	"github.com/dale-tomson/Tarsier/internal/logs"
	"github.com/dale-tomson/Tarsier/internal/metrics"
	"github.com/dale-tomson/Tarsier/internal/model"
	"github.com/klauspost/compress/zstd"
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
		{
			name:       "day duration 7d parses as seven days",
			val:        "7d",
			defaultVal: 24 * time.Hour,
			expected:   7 * 24 * time.Hour,
		},
		{
			name:       "day duration 1d parses as 24 hours",
			val:        "1d",
			defaultVal: 15 * time.Minute,
			expected:   24 * time.Hour,
		},
		{
			name:       "zero day duration returns default",
			val:        "0d",
			defaultVal: 5 * time.Minute,
			expected:   5 * time.Minute,
		},
		{
			name:       "negative day duration returns default",
			val:        "-1d",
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

func TestServerReload_ResetsSourceResolver(t *testing.T) {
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

	reloaded := config.NewDefaultConfig()
	srv, err := api.NewServer(api.ServerConfig{
		Config: config.NewDefaultConfig(),
		OnReload: func(*config.Config) {
			resolver.Reset()
		},
	})
	if err != nil {
		t.Fatalf("api.NewServer: %v", err)
	}
	srv.Reload(reloaded)
	if resolver.Len() != 0 {
		t.Fatalf("cache Len after reload = %d; want 0", resolver.Len())
	}

	if got := resolver.ResolveSource("1"); got != "container:api-v2" {
		t.Fatalf("ResolveSource after reload = %q; want %q", got, "container:api-v2")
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

func TestHeartbeatHealthCheck(t *testing.T) {
	ctx := context.Background()
	store, err := db.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = store.Close()
		}
	}()

	ing, err := metrics.NewIngestor(store.Metrics, metrics.IngestOptions{})
	if err != nil {
		t.Fatalf("NewIngestor: %v", err)
	}
	hostEnabled := true
	cfg := &config.Config{Host: config.HostConfig{Enabled: &hostEnabled}}
	ing.Cache().Record(model.MetricSample{
		Entity: "host",
		Metric: "cpu_pct",
		Value:  10.0,
		TS:     time.Now().UTC().Unix(),
	})

	eval := alert.NewMetricEvaluator(nil, nil, nil, nil)
	eval.EvalOnce(ctx)
	startedAt := time.Now().UTC().Add(-5 * time.Minute)
	check := heartbeatHealthCheck(cfg, store, ing, eval, startedAt)
	if !check() {
		t.Fatal("expected healthy check to pass")
	}

	// Stale evaluator run beyond 60s grace fails.
	staleClock := fixedClock{now: time.Now().UTC().Add(-90 * time.Second)}
	staleEval := alert.NewMetricEvaluator(nil, nil, nil, staleClock)
	staleEval.EvalOnce(ctx)
	if heartbeatHealthCheck(cfg, store, ing, staleEval, startedAt)() {
		t.Fatal("expected stale metric evaluator to fail health check")
	}

	// Stale host metrics beyond 120s grace fail.
	staleIng, err := metrics.NewIngestor(store.Metrics, metrics.IngestOptions{})
	if err != nil {
		t.Fatalf("NewIngestor stale: %v", err)
	}
	staleIng.Cache().Record(model.MetricSample{
		Entity: "host",
		Metric: "cpu_pct",
		Value:  10.0,
		TS:     time.Now().UTC().Add(-200 * time.Second).Unix(),
	})
	if heartbeatHealthCheck(cfg, store, staleIng, eval, startedAt)() {
		t.Fatal("expected stale host metrics to fail health check")
	}

	// Closed DB fails.
	if err := store.Close(); err != nil {
		t.Fatalf("store.Close: %v", err)
	}
	closed = true
	if heartbeatHealthCheck(cfg, store, ing, eval, startedAt)() {
		t.Fatal("expected closed DB to fail health check")
	}
}

type fixedClock struct {
	now time.Time
}

func (c fixedClock) Now() time.Time { return c.now }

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

func TestWarnInsecureListen(t *testing.T) {
	cases := []struct {
		listen  string
		baseURL string
		want    bool
	}{
		{"127.0.0.1:8080", "", false},
		{"[::1]:8080", "", false},
		{":8080", "https://tarsier.example.com", false},
		{":8080", "", true},
		{"0.0.0.0:8080", "http://example.com", true},
	}
	for _, tc := range cases {
		got := warnInsecureListen(tc.listen, tc.baseURL)
		if (got != "") != tc.want {
			t.Errorf("warnInsecureListen(%q, %q) = %q, want warning=%v", tc.listen, tc.baseURL, got, tc.want)
		}
	}
}

func TestBootstrapLogs_RunsStartupRepair(t *testing.T) {
	tmp := t.TempDir()
	srcDir := filepath.Join(tmp, "logs", "1")
	if err := os.MkdirAll(srcDir, 0750); err != nil {
		t.Fatal(err)
	}

	baseTime := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)
	raw := make([]byte, logs.BlockHeaderSize)
	raw = logs.EncodeRecord(raw, model.LogEntry{
		Timestamp: baseTime,
		SourceID:  "1",
		Level:     model.LevelInfo,
		Message:   []byte("unindexed startup block"),
	})
	logs.EncodeBlockHeader(raw[:logs.BlockHeaderSize], 1, uint32(len(raw)))
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	compressed := enc.EncodeAll(raw, nil)
	enc.Close()
	if err := os.WriteFile(filepath.Join(srcDir, "2026-11-15.chunk"), compressed, 0640); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		Storage: config.StorageConfig{Path: tmp},
		Cache:   config.CacheConfig{MaxSources: 10, LogTailLines: 50},
	}
	sub, cleanup, err := bootstrapLogs(context.Background(), cfg, nil, nil)
	if err != nil {
		t.Fatalf("bootstrapLogs failed: %v", err)
	}
	defer cleanup()

	idxInfo, err := os.Stat(filepath.Join(srcDir, "2026-11-15.idx"))
	if err != nil {
		t.Fatalf("expected repaired idx file: %v", err)
	}
	if idxInfo.Size() != logs.IndexRecordSize {
		t.Fatalf("idx size: got %d, want %d", idxInfo.Size(), logs.IndexRecordSize)
	}

	res, err := sub.logEngine.Search(context.Background(), logs.LogQuery{
		SourceID: 1,
		FromTS:   baseTime.UnixNano() - int64(time.Hour),
		ToTS:     baseTime.UnixNano() + int64(time.Hour),
		Limit:    10,
	})
	if err != nil {
		t.Fatalf("Search failed: %v", err)
	}
	if len(res.Entries) != 1 || res.Entries[0].Line != "unindexed startup block" {
		t.Fatalf("expected repaired block to be searchable, got %+v", res.Entries)
	}
}
