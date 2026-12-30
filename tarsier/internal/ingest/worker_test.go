package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/db"
)

type workerTestEnv struct {
	store    *db.Store
	spool    *Spool
	spoolDir string
}

func newWorkerTestEnv(t *testing.T, segmentMaxBytes int64) *workerTestEnv {
	t.Helper()
	dir := t.TempDir()
	store, err := db.Open(context.Background(), dir)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	spoolDir := filepath.Join(dir, "spool")
	if segmentMaxBytes <= 0 {
		segmentMaxBytes = 1 << 20
	}
	spool, err := OpenSpool(SpoolConfig{
		Dir:             spoolDir,
		SegmentMaxBytes: segmentMaxBytes,
		MaxSpoolBytes:   64 << 20,
	})
	if err != nil {
		_ = store.Close()
		t.Fatalf("OpenSpool: %v", err)
	}
	t.Cleanup(func() {
		if err := spool.Close(); err != nil {
			t.Errorf("spool.Close: %v", err)
		}
		if err := store.Close(); err != nil {
			t.Errorf("store.Close: %v", err)
		}
	})
	return &workerTestEnv{store: store, spool: spool, spoolDir: spoolDir}
}

func recordLine(t *testing.T, rec Record) []byte {
	t.Helper()
	line, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	return line
}

func makeRecordLines(t *testing.T, baseTS int64, start, count int) [][]byte {
	t.Helper()
	lines := make([][]byte, count)
	for i := 0; i < count; i++ {
		lines[i] = recordLine(t, Record{
			TS:         baseTS + int64(start+i),
			Source:     "checkout",
			Method:     "GET",
			Path:       "/users/123?x=1",
			Status:     200,
			DurationMS: int64(10 + i%50),
			IP:         "2001:0db8::1",
			UserAgent:  "curl/8.4.0",
		})
	}
	return lines
}

func appendLines(t *testing.T, spool *Spool, lines [][]byte) {
	t.Helper()
	if err := spool.Append(lines); err != nil {
		t.Fatalf("spool.Append: %v", err)
	}
}

func appendLinesOneByOne(t *testing.T, spool *Spool, lines [][]byte) {
	t.Helper()
	for i, line := range lines {
		if err := spool.Append([][]byte{line}); err != nil {
			t.Fatalf("spool.Append line %d: %v", i, err)
		}
	}
}

func drainTestWorker(t *testing.T, w *Worker, maxPasses int) {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < maxPasses; i++ {
		full, err := w.RunOnce(ctx)
		if err != nil {
			t.Fatalf("RunOnce pass %d: %v", i, err)
		}
		stats := w.Stats()
		if !full && stats.LagBytes == 0 {
			return
		}
	}
	t.Fatalf("worker did not drain after %d passes (stats=%+v)", maxPasses, w.Stats())
}

func queryCount(t *testing.T, handle *db.Handle, query string, args ...any) int64 {
	t.Helper()
	var count int64
	if err := handle.RO.QueryRowContext(context.Background(), query, args...).Scan(&count); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return count
}

func readCursor(t *testing.T, handle *db.Handle) (int64, int64) {
	t.Helper()
	var seg, off int64
	if err := handle.RO.QueryRowContext(context.Background(),
		`SELECT segment, offset FROM ingest_cursor WHERE id = 1;`).Scan(&seg, &off); err != nil {
		t.Fatalf("read cursor: %v", err)
	}
	return seg, off
}

func TestWorker_EndToEndDrain5000Records(t *testing.T) {
	env := newWorkerTestEnv(t, 4<<20)
	baseTS := time.Now().Add(-24 * time.Hour).Unix()
	lines := makeRecordLines(t, baseTS, 0, 5000)
	appendLines(t, env.spool, lines)

	w, err := NewWorker(context.Background(), WorkerConfig{
		Spool:      env.spool,
		MetricsDB:  env.store.Metrics,
		MaxRawRows: 2_000_000,
		MaxRoutes:  500,
		BatchSize:  500,
	})
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	drainTestWorker(t, w, 50)

	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(*) FROM req_raw;`); got != 5000 {
		t.Fatalf("req_raw count = %d, want 5000", got)
	}
	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(DISTINCT ts) FROM req_raw;`); got != 5000 {
		t.Fatalf("distinct req_raw ts = %d, want 5000", got)
	}
	stats := w.Stats()
	if stats.Accepted != 5000 || stats.RowsWritten != 5000 || stats.Poison != 0 || stats.RejectedFull != 0 || stats.LagBytes != 0 {
		t.Fatalf("stats = %+v, want accepted=5000 rows_written=5000 poison=0 lag=0", stats)
	}
	seg, off := readCursor(t, env.store.Metrics)
	if seg != 1 {
		t.Fatalf("cursor segment = %d, want 1", seg)
	}
	if off != env.spool.Bytes() {
		t.Fatalf("cursor offset = %d, want spool bytes %d", off, env.spool.Bytes())
	}

	var ts int64
	var method, status int
	var durationMS int64
	var ip, source, route, ua string
	if err := env.store.Metrics.RO.QueryRowContext(context.Background(), `
		SELECT r.ts, r.method, r.status, r.duration_ms, r.ip, s.value, rt.value, u.value
		FROM req_raw r
		JOIN req_dict s ON s.id = r.source_id
		JOIN req_dict rt ON rt.id = r.route_id
		JOIN req_dict u ON u.id = r.ua_id
		ORDER BY r.id ASC LIMIT 1;`).
		Scan(&ts, &method, &status, &durationMS, &ip, &source, &route, &ua); err != nil {
		t.Fatalf("query joined row: %v", err)
	}
	if ts != baseTS {
		t.Fatalf("first ts = %d, want %d", ts, baseTS)
	}
	if method != MethodGet || status != 200 || durationMS != 10 {
		t.Fatalf("row fields = method %d status %d duration %d", method, status, durationMS)
	}
	if ip != "2001:db8::1" {
		t.Fatalf("ip = %q, want canonical 2001:db8::1", ip)
	}
	if source != "checkout" || route != "/users/:id" || !strings.HasPrefix(ua, "cli:curl") {
		t.Fatalf("dictionary values = source %q route %q ua %q", source, route, ua)
	}
	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(*) FROM req_dict;`); got != 3 {
		t.Fatalf("req_dict count = %d, want 3", got)
	}
}

func TestWorker_CrashSimulationNoDuplicateOrLoss(t *testing.T) {
	env := newWorkerTestEnv(t, 4<<20)
	baseTS := time.Now().Add(-48 * time.Hour).Unix()
	lines := make([][]byte, 1200)
	for i := range lines {
		rec := Record{
			TS:         baseTS + int64(i),
			Source:     "checkout",
			Method:     "GET",
			Path:       "/users/123?x=1",
			Status:     200,
			DurationMS: int64(i % 100),
			IP:         "203.0.113.5",
			UserAgent:  "curl/8.4.0",
		}
		if i >= 500 {
			rec.Source = "billing"
			rec.Path = "/orders/42?y=2"
		}
		lines[i] = recordLine(t, rec)
	}
	appendLines(t, env.spool, lines)

	cfg := WorkerConfig{
		Spool:      env.spool,
		MetricsDB:  env.store.Metrics,
		MaxRawRows: 2_000_000,
		MaxRoutes:  500,
		BatchSize:  500,
	}
	w1, err := NewWorker(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	crashErr := errors.New("injected crash between read and commit")
	commits := 0
	w1.beforeCommit = func() error {
		commits++
		if commits == 2 {
			return crashErr
		}
		return nil
	}

	full, err := w1.RunOnce(context.Background())
	if err != nil || !full {
		t.Fatalf("first batch: full=%v err=%v, want full=true err=nil", full, err)
	}
	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(*) FROM req_raw;`); got != 500 {
		t.Fatalf("rows after first batch = %d, want 500", got)
	}
	_, offAfterFirst := readCursor(t, env.store.Metrics)
	var wantFirstOffset int64
	for _, line := range lines[:500] {
		wantFirstOffset += int64(len(line) + 1)
	}
	if offAfterFirst != wantFirstOffset {
		t.Fatalf("cursor offset after first batch = %d, want %d", offAfterFirst, wantFirstOffset)
	}

	if _, err := w1.RunOnce(context.Background()); !errors.Is(err, crashErr) {
		t.Fatalf("second batch error = %v, want injected crash", err)
	}
	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(*) FROM req_raw;`); got != 500 {
		t.Fatalf("rows after rollback = %d, want 500", got)
	}
	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(*) FROM req_dict;`); got != 3 {
		t.Fatalf("req_dict after rollback = %d, want 3 (batch 2 dictionary entries rolled back)", got)
	}
	_, offAfterCrash := readCursor(t, env.store.Metrics)
	if offAfterCrash != wantFirstOffset {
		t.Fatalf("cursor after crash = %d, want unchanged %d", offAfterCrash, wantFirstOffset)
	}

	// Restart from the persisted cursor and dictionary.
	w2, err := NewWorker(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewWorker restart: %v", err)
	}
	drainTestWorker(t, w2, 20)

	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(*) FROM req_raw;`); got != 1200 {
		t.Fatalf("final req_raw count = %d, want 1200", got)
	}
	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(DISTINCT ts) FROM req_raw;`); got != 1200 {
		t.Fatalf("final distinct ts = %d, want 1200", got)
	}
	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(*) FROM req_dict;`); got != 5 {
		t.Fatalf("final req_dict count = %d, want 5", got)
	}
	if stats := w2.Stats(); stats.LagBytes != 0 || stats.Poison != 0 {
		t.Fatalf("restarted worker stats = %+v", stats)
	}
}

func TestWorker_PoisonLinesAndPartialTailWait(t *testing.T) {
	env := newWorkerTestEnv(t, 4<<20)
	baseTS := time.Now().Add(-time.Hour).Unix()
	valid1 := recordLine(t, Record{TS: baseTS, Source: "checkout", Method: "GET", Path: "/a", Status: 200, DurationMS: 1})
	valid2 := recordLine(t, Record{TS: baseTS + 1, Source: "checkout", Method: "POST", Path: "/b", Status: 201, DurationMS: 2})
	valid3 := recordLine(t, Record{TS: baseTS + 2, Source: "checkout", Method: "GET", Path: "/c", Status: 200, DurationMS: 3})
	badJSON := []byte(`{"source":`)
	invalidRecord := []byte(`{"source":"","method":"GET","path":"/","status":200,"duration_ms":1}`)

	lines := [][]byte{valid1, badJSON, invalidRecord, valid2}
	appendLines(t, env.spool, lines)

	w, err := NewWorker(context.Background(), WorkerConfig{
		Spool:      env.spool,
		MetricsDB:  env.store.Metrics,
		MaxRawRows: 2_000_000,
		MaxRoutes:  500,
		BatchSize:  500,
	})
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}

	full, err := w.RunOnce(context.Background())
	if err != nil || full {
		t.Fatalf("first pass: full=%v err=%v, want false nil", full, err)
	}
	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(*) FROM req_raw;`); got != 2 {
		t.Fatalf("rows after poison pass = %d, want 2", got)
	}
	stats := w.Stats()
	if stats.Poison != 2 || stats.Accepted != 2 || stats.RowsWritten != 2 {
		t.Fatalf("stats after poison pass = %+v, want poison=2 accepted=2 rows=2", stats)
	}
	_, offBeforePartial := readCursor(t, env.store.Metrics)
	var wantCompleteOffset int64
	for _, line := range lines {
		wantCompleteOffset += int64(len(line) + 1)
	}
	if offBeforePartial != wantCompleteOffset {
		t.Fatalf("cursor offset = %d, want complete offset %d", offBeforePartial, wantCompleteOffset)
	}

	path := filepath.Join(env.spoolDir, "seg-000001.ndjson")
	half := len(valid3) / 2
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		t.Fatalf("open segment for partial write: %v", err)
	}
	if _, err := f.Write(valid3[:half]); err != nil {
		_ = f.Close()
		t.Fatalf("write partial line: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close partial write: %v", err)
	}

	full, err = w.RunOnce(context.Background())
	if err != nil || full {
		t.Fatalf("partial-tail pass: full=%v err=%v, want false nil", full, err)
	}
	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(*) FROM req_raw;`); got != 2 {
		t.Fatalf("rows while tail is partial = %d, want 2", got)
	}
	_, offWhilePartial := readCursor(t, env.store.Metrics)
	if offWhilePartial != wantCompleteOffset {
		t.Fatalf("cursor while partial = %d, want unchanged %d", offWhilePartial, wantCompleteOffset)
	}

	f, err = os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		t.Fatalf("open segment to finish part: %v", err)
	}
	if _, err := f.Write(append(append([]byte{}, valid3[half:]...), '\n')); err != nil {
		_ = f.Close()
		t.Fatalf("finish partial line: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close finished line: %v", err)
	}

	full, err = w.RunOnce(context.Background())
	if err != nil || full {
		t.Fatalf("completed-tail pass: full=%v err=%v, want false nil", full, err)
	}
	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(*) FROM req_raw;`); got != 3 {
		t.Fatalf("rows after tail completion = %d, want 3", got)
	}
	_, offComplete := readCursor(t, env.store.Metrics)
	if want := wantCompleteOffset + int64(len(valid3)+1); offComplete != want {
		t.Fatalf("cursor after tail completion = %d, want %d", offComplete, want)
	}
	if stats := w.Stats(); stats.Poison != 2 || stats.Accepted != 3 || stats.RowsWritten != 3 {
		t.Fatalf("final stats = %+v, want poison=2 accepted=3 rows=3", stats)
	}
}

func TestWorker_SegmentAdvanceAndDeletion(t *testing.T) {
	env := newWorkerTestEnv(t, 100)
	baseTS := time.Now().Add(-time.Hour).Unix()
	const total = 12
	lines := makeRecordLines(t, baseTS, 0, total)
	appendLinesOneByOne(t, env.spool, lines)

	w, err := NewWorker(context.Background(), WorkerConfig{
		Spool:      env.spool,
		MetricsDB:  env.store.Metrics,
		MaxRawRows: 2_000_000,
		MaxRoutes:  500,
		BatchSize:  500,
	})
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	drainTestWorker(t, w, 100)

	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(*) FROM req_raw;`); got != total {
		t.Fatalf("req_raw count = %d, want %d", got, total)
	}
	entries, err := os.ReadDir(env.spoolDir)
	if err != nil {
		t.Fatalf("ReadDir spool: %v", err)
	}
	var segments []string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "seg-") && strings.HasSuffix(entry.Name(), ".ndjson") {
			segments = append(segments, entry.Name())
		}
	}
	if len(segments) != 1 || segments[0] != "seg-000012.ndjson" {
		t.Fatalf("remaining segments = %v, want only seg-000012.ndjson", segments)
	}
	seg, off := readCursor(t, env.store.Metrics)
	if seg != total || off != int64(len(lines[total-1])+1) {
		t.Fatalf("cursor = (%d, %d), want (%d, %d)", seg, off, total, len(lines[total-1])+1)
	}
	if stats := w.Stats(); stats.LagBytes != 0 || stats.Accepted != total || stats.RowsWritten != total {
		t.Fatalf("stats = %+v", stats)
	}
}

func TestWorker_MaxRawRowsTrimmingThrottled(t *testing.T) {
	env := newWorkerTestEnv(t, 4<<20)
	baseTS := int64(1700000000)
	clock := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	w, err := NewWorker(context.Background(), WorkerConfig{
		Spool:      env.spool,
		MetricsDB:  env.store.Metrics,
		MaxRawRows: 50,
		MaxRoutes:  500,
		BatchSize:  500,
		Now:        func() time.Time { return clock },
	})
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}

	appendLines(t, env.spool, makeRecordLines(t, baseTS, 0, 120))
	if _, err := w.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce first batch: %v", err)
	}
	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(*) FROM req_raw;`); got != 50 {
		t.Fatalf("rows after first trim = %d, want 50", got)
	}
	var minTS, maxTS int64
	if err := env.store.Metrics.RO.QueryRowContext(context.Background(),
		`SELECT MIN(ts), MAX(ts) FROM req_raw;`).Scan(&minTS, &maxTS); err != nil {
		t.Fatal(err)
	}
	if minTS != baseTS+70 || maxTS != baseTS+119 {
		t.Fatalf("ts range after first trim = %d..%d, want %d..%d", minTS, maxTS, baseTS+70, baseTS+119)
	}

	// A second batch within the same minute must not re-check.
	appendLines(t, env.spool, makeRecordLines(t, baseTS, 120, 60))
	if _, err := w.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce second batch: %v", err)
	}
	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(*) FROM req_raw;`); got != 110 {
		t.Fatalf("rows before throttle expires = %d, want 110", got)
	}

	clock = clock.Add(61 * time.Second)
	appendLines(t, env.spool, makeRecordLines(t, baseTS, 180, 1))
	if _, err := w.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce third batch: %v", err)
	}
	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(*) FROM req_raw;`); got != 50 {
		t.Fatalf("rows after second trim = %d, want 50", got)
	}
	if err := env.store.Metrics.RO.QueryRowContext(context.Background(),
		`SELECT MIN(ts), MAX(ts) FROM req_raw;`).Scan(&minTS, &maxTS); err != nil {
		t.Fatal(err)
	}
	if minTS != baseTS+131 || maxTS != baseTS+180 {
		t.Fatalf("ts range after second trim = %d..%d, want %d..%d", minTS, maxTS, baseTS+131, baseTS+180)
	}
}

func TestWorker_MaxRawRowsTrimsAtMost5000(t *testing.T) {
	env := newWorkerTestEnv(t, 4<<20)
	baseTS := int64(1700000000)
	ctx := context.Background()
	if err := env.store.Metrics.ExecWrite(ctx, func(ctx context.Context, tx *sql.Tx) error {
		stmt, err := tx.PrepareContext(ctx,
			`INSERT INTO req_raw (ts, source_id, method, route_id, status, duration_ms, ip, ua_id)
			 VALUES (?, 1, 1, 1, 200, 1, '', 1);`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for i := 1; i <= 6000; i++ {
			if _, err := stmt.ExecContext(ctx, baseTS+int64(i)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("preload req_raw: %v", err)
	}

	clock := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	w, err := NewWorker(ctx, WorkerConfig{
		Spool:      env.spool,
		MetricsDB:  env.store.Metrics,
		MaxRawRows: 100,
		MaxRoutes:  500,
		BatchSize:  500,
		Now:        func() time.Time { return clock },
	})
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	appendLines(t, env.spool, makeRecordLines(t, baseTS, 10000, 1))
	if _, err := w.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce first trim: %v", err)
	}
	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(*) FROM req_raw;`); got != 1001 {
		t.Fatalf("rows after capped trim = %d, want 1001 (only 5000 oldest deleted)", got)
	}

	clock = clock.Add(61 * time.Second)
	appendLines(t, env.spool, makeRecordLines(t, baseTS, 10001, 1))
	if _, err := w.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce second trim: %v", err)
	}
	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(*) FROM req_raw;`); got != 100 {
		t.Fatalf("rows after next-minute trim = %d, want 100", got)
	}
}

func TestWorker_GracefulShutdownFinishesBatch(t *testing.T) {
	env := newWorkerTestEnv(t, 4<<20)
	baseTS := time.Now().Add(-time.Hour).Unix()
	lines := makeRecordLines(t, baseTS, 0, 2000)
	appendLines(t, env.spool, lines)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := NewWorker(ctx, WorkerConfig{
		Spool:        env.spool,
		MetricsDB:    env.store.Metrics,
		MaxRawRows:   2_000_000,
		MaxRoutes:    500,
		BatchSize:    500,
		PollInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	w.beforeCommit = func() error {
		cancel()
		return nil
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Run(ctx)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return promptly after cancellation")
	}

	if got := queryCount(t, env.store.Metrics, `SELECT COUNT(*) FROM req_raw;`); got != 500 {
		t.Fatalf("rows after shutdown = %d, want 500 (current batch committed only)", got)
	}
	var wantOffset int64
	for _, line := range lines[:500] {
		wantOffset += int64(len(line) + 1)
	}
	_, off := readCursor(t, env.store.Metrics)
	if off != wantOffset {
		t.Fatalf("cursor offset = %d, want %d", off, wantOffset)
	}
	stats := w.Stats()
	if stats.Accepted != 500 || stats.RowsWritten != 500 || stats.LagBytes <= 0 {
		t.Fatalf("stats after shutdown = %+v, want accepted=500 rows=500 lag>0", stats)
	}
}

func readProcessRSS() uint64 {
	data, err := os.ReadFile("/proc/self/statm")
	if err == nil {
		fields := strings.Fields(string(data))
		if len(fields) >= 2 {
			if pages, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
				return pages * uint64(os.Getpagesize())
			}
		}
	}
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

func BenchmarkWorker_Drain10000(b *testing.B) {
	ctx := context.Background()
	const total = 10000
	lines := make([][]byte, total)
	baseTS := time.Now().Add(-24 * time.Hour).Unix()
	for i := 0; i < total; i++ {
		line, err := json.Marshal(Record{
			TS:         baseTS + int64(i),
			Source:     "checkout",
			Method:     "GET",
			Path:       fmt.Sprintf("/users/%d?x=1", 1000+i),
			Status:     200,
			DurationMS: int64(i % 100),
			IP:         "203.0.113.5",
			UserAgent:  "curl/8.4.0",
		})
		if err != nil {
			b.Fatalf("marshal record %d: %v", i, err)
		}
		lines[i] = line
	}

	var totalDrain time.Duration
	var maxRSSDelta uint64
	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		b.StopTimer()
		dir := b.TempDir()
		store, err := db.Open(ctx, dir)
		if err != nil {
			b.Fatalf("db.Open: %v", err)
		}
		spool, err := OpenSpool(SpoolConfig{
			Dir:             filepath.Join(dir, "spool"),
			SegmentMaxBytes: 4 << 20,
			MaxSpoolBytes:   64 << 20,
		})
		if err != nil {
			_ = store.Close()
			b.Fatalf("OpenSpool: %v", err)
		}
		if err := spool.Append(lines); err != nil {
			_ = spool.Close()
			_ = store.Close()
			b.Fatalf("Append: %v", err)
		}
		w, err := NewWorker(ctx, WorkerConfig{
			Spool:      spool,
			MetricsDB:  store.Metrics,
			MaxRawRows: 2_000_000,
			MaxRoutes:  500,
			BatchSize:  500,
		})
		if err != nil {
			_ = spool.Close()
			_ = store.Close()
			b.Fatalf("NewWorker: %v", err)
		}
		runtime.GC()
		beforeRSS := readProcessRSS()
		start := time.Now()
		b.StartTimer()
		for {
			full, err := w.RunOnce(ctx)
			if err != nil {
				b.Fatalf("RunOnce: %v", err)
			}
			if !full && w.Stats().LagBytes == 0 {
				break
			}
		}
		elapsed := time.Since(start)
		b.StopTimer()
		totalDrain += elapsed

		var count int
		if err := store.Metrics.RO.QueryRowContext(ctx, `SELECT COUNT(*) FROM req_raw;`).Scan(&count); err != nil {
			b.Fatalf("count req_raw: %v", err)
		}
		if count != total {
			b.Fatalf("req_raw count = %d, want %d", count, total)
		}
		runtime.GC()
		afterRSS := readProcessRSS()
		if afterRSS > beforeRSS {
			delta := afterRSS - beforeRSS
			if delta > maxRSSDelta {
				maxRSSDelta = delta
			}
		}
		if err := spool.Close(); err != nil {
			b.Fatalf("spool.Close: %v", err)
		}
		if err := store.Close(); err != nil {
			b.Fatalf("store.Close: %v", err)
		}
	}

	if totalDrain > 0 {
		b.ReportMetric(float64(b.N*total)/totalDrain.Seconds(), "records/s")
	}
	b.ReportMetric(float64(maxRSSDelta)/(1024*1024), "rss_delta_MiB")
	if maxRSSDelta > 20*1024*1024 {
		b.Fatalf("RSS delta = %d bytes, want under 20 MiB", maxRSSDelta)
	}
}
