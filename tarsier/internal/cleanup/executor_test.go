package cleanup

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/config"
	"github.com/dale-tomson/Tarsier/internal/db"
	"github.com/dale-tomson/Tarsier/internal/logs"
	"github.com/dale-tomson/Tarsier/internal/model"
	"github.com/klauspost/compress/zstd"
)

func TestExecutor_O1ChunkDeletionAndSizeCap(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	logsDir := filepath.Join(dataDir, "logs")

	idxMgr := logs.NewIndexManager(logsDir)
	defer idxMgr.Close()

	var currentNow time.Time
	chunkCfg := logs.ChunkWriterConfig{
		BaseDir:          logsDir,
		Now:              func() time.Time { return currentNow },
		BlockTargetBytes: 1024,
		FlushInterval:    100 * time.Millisecond,
		ZstdLevel:        zstd.SpeedFastest,
		OnBlockFlushed: func(meta logs.BlockMeta) {
			_ = idxMgr.AppendBlock(meta)
		},
	}
	chunkMgr, err := logs.NewChunkWriterManager(chunkCfg)
	if err != nil {
		t.Fatalf("NewChunkWriterManager: %v", err)
	}

	todayUTC := time.Now().UTC().Format("2006-01-02")
	dates := []string{
		"2026-11-01", // Expired 1
		"2026-11-02", // Expired 2
		"2026-11-03", // Expired 3
		"2026-11-10", // Active 1
		todayUTC,     // Active 2 (Today)
	}

	// 3 sources across 5 days = 15 day-chunks
	for sID := 1; sID <= 3; sID++ {
		for _, dStr := range dates {
			dTime, _ := time.Parse("2006-01-02", dStr)
			currentNow = dTime.Add(12 * time.Hour)
			for l := 0; l < 10; l++ {
				_ = chunkMgr.Write(model.LogEntry{
					Timestamp: dTime.Add(time.Duration(l) * time.Minute),
					SourceID:  fmt.Sprintf("%d", sID),
					Level:     model.LevelInfo,
					Stream:    model.StreamStdout,
					Message:   []byte(fmt.Sprintf("log line from source %d on date %s", sID, dStr)),
				})
			}
			_ = chunkMgr.Flush()
		}
	}

	_ = chunkMgr.Close(ctx)
	_ = idxMgr.Sync()

	// 1. Discover chunks strictly older than 2026-11-05
	cutoffTS := time.Date(2026, 11, 05, 0, 0, 0, 0, time.UTC).UnixNano()
	expired, err := DiscoverExpiredChunks(logsDir, cutoffTS, nil)
	if err != nil {
		t.Fatalf("DiscoverExpiredChunks: %v", err)
	}

	// 3 sources * 3 expired dates = 9 expired chunks
	if len(expired) != 9 {
		t.Fatalf("expected 9 expired chunk files, got %d", len(expired))
	}

	executor := NewRetentionExecutor(dataDir, nil, nil, 5000, 10*time.Millisecond)

	// Execute O(1) unlinks
	deletedLines, reclaimedBytes, err := executor.DeleteExpiredChunks(expired)
	if err != nil {
		t.Fatalf("DeleteExpiredChunks: %v", err)
	}

	// 9 files * 10 lines = 90 lines
	if deletedLines != 90 {
		t.Errorf("expected 90 deleted lines, got %d", deletedLines)
	}
	if reclaimedBytes <= 0 {
		t.Errorf("expected positive reclaimed bytes, got %d", reclaimedBytes)
	}

	// Assert expired files no longer exist
	for _, chunk := range expired {
		if _, err := os.Stat(chunk.ChunkPath); !os.IsNotExist(err) {
			t.Errorf("expected %s to be deleted, but still exists", chunk.ChunkPath)
		}
		if _, err := os.Stat(chunk.IdxPath); !os.IsNotExist(err) {
			t.Errorf("expected %s to be deleted, but still exists", chunk.IdxPath)
		}
	}

	// Assert active files remain intact
	activeChunk := filepath.Join(logsDir, "1", "2026-11-10.chunk")
	if _, err := os.Stat(activeChunk); os.IsNotExist(err) {
		t.Errorf("active chunk %s was unexpectedly deleted", activeChunk)
	}

	// 2. Test Emergency Size-Cap Eviction
	// Measure remaining log bytes
	var remainingBytes int64
	_ = filepath.Walk(logsDir, func(_ string, info os.FileInfo, _ error) error {
		if info != nil && !info.IsDir() {
			remainingBytes += info.Size()
		}
		return nil
	})

	// Set logs_max_size smaller than current remainingBytes
	tightCap := remainingBytes / 2
	deletedFiles, capReclaimed, _, err := executor.EnforceLogsSizeCap(tightCap, todayUTC)
	if err != nil {
		t.Fatalf("EnforceLogsSizeCap: %v", err)
	}

	if deletedFiles == 0 {
		t.Errorf("expected size-cap eviction to delete files, got 0")
	}
	if capReclaimed <= 0 {
		t.Errorf("expected size-cap eviction to reclaim bytes, got %d", capReclaimed)
	}

	// Today's active UTC chunk must NEVER be deleted
	todayChunk := filepath.Join(logsDir, "1", todayUTC+".chunk")
	if _, err := os.Stat(todayChunk); os.IsNotExist(err) {
		t.Errorf("CRITICAL: today's active UTC chunk %s was deleted by size-cap!", todayChunk)
	}
}

func TestExecutor_ChunkedSQLitePruningNonBlocking(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	store, err := db.Open(ctx, tmpDir)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer store.Close()

	// Seed series
	_ = store.Metrics.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(txCtx, `INSERT INTO series (id, entity, metric) VALUES (1, 'host', 'cpu');`)
		return err
	})

	// Seed 25,000 expired rows (ts 1..25000) + 2,000 active rows (ts 30000..32000)
	err = store.Metrics.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		stmt, err := tx.PrepareContext(txCtx, `INSERT INTO sample_raw (series_id, ts, v) VALUES (1, ?, 50.0);`)
		if err != nil {
			return err
		}
		defer stmt.Close()

		for ts := 1; ts <= 25000; ts++ {
			if _, err := stmt.ExecContext(txCtx, ts); err != nil {
				return err
			}
		}
		for ts := 30000; ts < 32000; ts++ {
			if _, err := stmt.ExecContext(txCtx, ts); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("failed seeding sample_raw: %v", err)
	}

	executor := NewRetentionExecutor(tmpDir, store.Metrics, store.Config, 5000, 5*time.Millisecond)

	// Launch concurrent live writer continuously writing new samples
	stopWriter := make(chan struct{})
	var writerErrors atomic.Int64
	var writerWrites atomic.Int64

	go func() {
		liveTS := 40000
		for {
			select {
			case <-stopWriter:
				return
			default:
				liveTS++
				wErr := store.Metrics.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
					_, err := tx.ExecContext(txCtx, `INSERT INTO sample_raw (series_id, ts, v) VALUES (1, ?, 99.0);`, liveTS)
					return err
				})
				if wErr != nil {
					writerErrors.Add(1)
				} else {
					writerWrites.Add(1)
				}
				time.Sleep(1 * time.Millisecond)
			}
		}
	}()

	// Prune rows where ts < 26000 (the 25,000 expired rows)
	stats, err := executor.PruneTableChunked(ctx, store.Metrics, "sample_raw", "ts", true, 26000)
	close(stopWriter)

	if err != nil {
		t.Fatalf("PruneTableChunked failed: %v", err)
	}

	if stats.RowsDeleted != 25000 {
		t.Errorf("expected 25,000 deleted rows, got %d", stats.RowsDeleted)
	}
	if stats.Batches != 5 {
		t.Errorf("expected 5 batches (5000 rows each), got %d", stats.Batches)
	}

	if writerErrors.Load() > 0 {
		t.Errorf("concurrent writer hit %d database errors during pruning!", writerErrors.Load())
	}
	if writerWrites.Load() == 0 {
		t.Errorf("concurrent writer was starved and completed 0 writes during pruning")
	}

	// Verify all 2,000 active rows remain
	var activeCount int
	_ = store.Metrics.RO.QueryRow("SELECT COUNT(*) FROM sample_raw WHERE ts >= 30000 AND ts < 35000;").Scan(&activeCount)
	if activeCount != 2000 {
		t.Errorf("expected 2,000 active rows, got %d", activeCount)
	}
}

func TestCleanupManager_DryRunAndStrictBlock(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	store, err := db.Open(ctx, tmpDir)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer store.Close()

	// Seed source and container event
	_ = store.Config.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(txCtx, `
			INSERT INTO source (id, kind, name, first_seen, last_seen) VALUES (1, 'docker', 'api', 1000, 2000);
			INSERT INTO container_event (id, container_id, ts, type) VALUES (1, 'c1', 100, 'restart');
		`)
		return err
	})

	cfg := config.NewDefaultConfig()
	cfg.Storage.Path = tmpDir
	cfg.Retention.Logs = "1d"
	cfg.Retention.MetricsRaw = "1d"
	cfg.Retention.Metrics1m = "1d"
	cfg.Retention.Metrics5m = "1d"

	reportBuilder, _ := NewReportBuilder(ReportBuilderConfig{
		DataDir:   tmpDir,
		MetricsRO: store.Metrics.RO,
		ConfigRO:  store.Config.RO,
	})
	tmplEngine, _ := NewTemplateEngine("", "")

	// 1. Dry Run test
	mgr, err := NewCleanupManager(CleanupManagerConfig{
		Config:         cfg,
		Store:          store,
		ReportBuilder:  reportBuilder,
		TemplateEngine: tmplEngine,
	})
	if err != nil {
		t.Fatalf("NewCleanupManager: %v", err)
	}

	resDry, err := mgr.Run(ctx, "manual", true)
	if err != nil {
		t.Fatalf("Dry run failed: %v", err)
	}

	if !resDry.DryRun {
		t.Errorf("expected DryRun=true in result")
	}
	if resDry.Status != "completed" {
		t.Errorf("expected status 'completed', got %q", resDry.Status)
	}

	// Verify dry_run = 1 row recorded in cleanup_run
	var dryRunRecorded int
	_ = store.Config.RO.QueryRow("SELECT dry_run FROM cleanup_run WHERE id = ?", resDry.ID).Scan(&dryRunRecorded)
	if dryRunRecorded != 1 {
		t.Errorf("expected cleanup_run.dry_run = 1 in database, got %d", dryRunRecorded)
	}

	// Verify container_event row was NOT deleted during dry run
	var eventCount int
	_ = store.Config.RO.QueryRow("SELECT COUNT(*) FROM container_event;").Scan(&eventCount)
	if eventCount != 1 {
		t.Errorf("dry run deleted event rows! expected 1, got %d", eventCount)
	}

	// 2. Strict OnFailure: block mode test
	failingSender := &mockSender{name: "discord", failCount: 10}
	reportCfg := config.CleanupReportConfig{
		Enabled:     config.NewDefaultConfig().Cleanup.Report.Enabled,
		Channels:    []string{"discord"},
		MinAttempts: 2,
		OnFailure:   "block",
	}
	deliverer := NewReportDeliverer(reportCfg, []ReportSender{failingSender},
		WithDelivererSleeper(func(ctx context.Context, d time.Duration) error { return nil }),
	)

	mgrStrict, _ := NewCleanupManager(CleanupManagerConfig{
		Config:         cfg,
		Store:          store,
		ReportBuilder:  reportBuilder,
		TemplateEngine: tmplEngine,
		Deliverer:      deliverer,
	})

	resStrict, err := mgrStrict.Run(ctx, "manual", false)
	if err != nil {
		t.Fatalf("Strict run returned unexpected error: %v", err)
	}

	if resStrict.Status != "blocked" {
		t.Errorf("expected status 'blocked', got %q", resStrict.Status)
	}

	// Verify status = 'blocked' recorded in database
	var dbStatus string
	_ = store.Config.RO.QueryRow("SELECT status FROM cleanup_run WHERE id = ?", resStrict.ID).Scan(&dbStatus)
	if dbStatus != "blocked" {
		t.Errorf("expected db status 'blocked', got %q", dbStatus)
	}
}

type payloadCapturingSender struct {
	name    string
	payload ReportPayload
	called  bool
}

func (s *payloadCapturingSender) Name() string { return s.name }
func (s *payloadCapturingSender) SendReport(_ context.Context, payload ReportPayload) error {
	s.called = true
	s.payload = payload
	return nil
}

func TestCleanupManager_Run_TextDeliveryPayload(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	store, err := db.Open(ctx, tmpDir)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer store.Close()

	cfg := config.NewDefaultConfig()
	cfg.Storage.Path = tmpDir
	cfg.Cleanup.Report.Channels = []string{"discord"}

	reportBuilder, _ := NewReportBuilder(ReportBuilderConfig{
		DataDir:   tmpDir,
		MetricsRO: store.Metrics.RO,
		ConfigRO:  store.Config.RO,
	})
	tmplEngine, err := NewTemplateEngine("", "")
	if err != nil {
		t.Fatalf("NewTemplateEngine: %v", err)
	}

	capSender := &payloadCapturingSender{name: "discord"}
	deliverer := NewReportDeliverer(cfg.Cleanup.Report, []ReportSender{capSender})

	mgr, err := NewCleanupManager(CleanupManagerConfig{
		Config:         cfg,
		Store:          store,
		ReportBuilder:  reportBuilder,
		TemplateEngine: tmplEngine,
		Deliverer:      deliverer,
	})
	if err != nil {
		t.Fatalf("NewCleanupManager: %v", err)
	}

	res, err := mgr.Run(ctx, "manual", false)
	if err != nil {
		t.Fatalf("mgr.Run failed: %v", err)
	}
	if res.ReportFormat != "text" {
		t.Errorf("expected ReportFormat 'text', got %q", res.ReportFormat)
	}
	if !capSender.called {
		t.Fatal("expected sender to be called")
	}
	if capSender.payload.Format != "text" {
		t.Errorf("expected payload format 'text', got %q", capSender.payload.Format)
	}
	if !strings.HasSuffix(capSender.payload.Filename, ".txt") {
		t.Errorf("expected .txt filename, got %q", capSender.payload.Filename)
	}
	if !strings.Contains(capSender.payload.SummaryBody, "Mode : Manual") {
		t.Errorf("expected Mode : Manual in SummaryBody, got:\n%s", capSender.payload.SummaryBody)
	}
	if capSender.payload.BodyText != capSender.payload.SummaryBody {
		t.Errorf("expected BodyText to equal SummaryBody")
	}
	if !strings.Contains(string(capSender.payload.Attachment), "Tarsier Pre-Cleanup Report") {
		t.Errorf("expected full report in Attachment, got:\n%s", string(capSender.payload.Attachment))
	}
}

func TestExecutor_PruneExitedContainers(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	store, err := db.Open(ctx, tmpDir)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer store.Close()

	now := time.Date(2026, 11, 15, 14, 0, 0, 0, time.UTC).Unix()
	cutoffTS := now - 24*3600

	err = store.Config.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(txCtx, `
			INSERT INTO container (id, name, image, first_seen, last_seen, last_status, restart_count)
			VALUES
				('c-expired-exited', 'runner-1', 'alpine:3.18', ?, ?, 'exited', 0),
				('c-expired-dead', 'runner-2', 'alpine:3.18', ?, ?, 'dead', 0),
				('c-expired-destroyed', 'runner-3', 'alpine:3.18', ?, ?, 'destroyed', 0),
				('c-recent-exited', 'recent-job', 'alpine:3.18', ?, ?, 'exited', 0),
				('c-running-old', 'long-running', 'nginx:alpine', ?, ?, 'running', 0);

			INSERT INTO container_event (container_id, ts, type, detail)
			VALUES
				('c-expired-exited', ?, 'die', 'exit_code=0'),
				('c-expired-dead', ?, 'die', 'exit_code=1'),
				('c-expired-destroyed', ?, 'destroy', ''),
				('c-recent-exited', ?, 'die', 'exit_code=0'),
				('c-running-old', ?, 'start', '');
		`,
			now-26*3600, now-25*3600,
			now-30*3600, now-28*3600,
			now-26*3600, now-25*3600,
			now-14*3600, now-12*3600,
			now-72*3600, now-48*3600,
			now-25*3600,
			now-28*3600,
			now-25*3600,
			now-12*3600,
			now-72*3600,
		)
		return err
	})
	if err != nil {
		t.Fatalf("seed containers and events failed: %v", err)
	}

	executor := NewRetentionExecutor(tmpDir, store.Metrics, store.Config, 5000, 10*time.Millisecond)
	pruned, err := executor.PruneExitedContainers(ctx, cutoffTS)
	if err != nil {
		t.Fatalf("PruneExitedContainers failed: %v", err)
	}
	if pruned != 3 {
		t.Fatalf("expected 3 pruned containers, got %d", pruned)
	}

	var remainingContainers int
	if err := store.Config.RO.QueryRowContext(ctx, `SELECT COUNT(*) FROM container;`).Scan(&remainingContainers); err != nil {
		t.Fatalf("count remaining containers: %v", err)
	}
	if remainingContainers != 2 {
		t.Errorf("expected 2 remaining containers, got %d", remainingContainers)
	}

	var remainingEvents int
	if err := store.Config.RO.QueryRowContext(ctx, `SELECT COUNT(*) FROM container_event;`).Scan(&remainingEvents); err != nil {
		t.Fatalf("count remaining container_event: %v", err)
	}
	if remainingEvents != 2 {
		t.Errorf("expected 2 remaining container_event rows, got %d", remainingEvents)
	}

	// Verify specific kept container IDs
	for _, keptID := range []string{"c-recent-exited", "c-running-old"} {
		var count int
		_ = store.Config.RO.QueryRowContext(ctx, `SELECT COUNT(*) FROM container WHERE id = ?;`, keptID).Scan(&count)
		if count != 1 {
			t.Errorf("expected container %s to be kept", keptID)
		}
	}
}

func TestExecutor_PruneOrphanedContainerSources(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	logsDir := filepath.Join(tmpDir, "logs")

	store, err := db.Open(ctx, tmpDir)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer store.Close()

	// Seed sources, source_offsets, and containers:
	// id=1: orphaned container source, no log directory -> prune
	// id=2: orphaned container source, empty log directory (no .chunk) -> prune
	// id=3: orphaned container source, has .chunk file -> keep (retention.logs protection)
	// id=4: container source with matching container via TRIM(name, '/') -> keep
	// id=5: file source with no container and no log directory -> keep
	err = store.Config.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(txCtx, `
			INSERT INTO source (id, kind, name, host_id, first_seen, last_seen)
			VALUES
				(1, 'container', 'orphan-no-dir', 1, 1000, 2000),
				(2, 'container', '/orphan-empty-dir', 1, 1000, 2000),
				(3, 'container', 'orphan-with-chunks', 1, 1000, 2000),
				(4, 'container', 'active-web', 1, 1000, 2000),
				(5, 'file', '/var/log/syslog', 1, 1000, 2000);

			INSERT INTO source_offset (source_id, inode, offset, last_ts)
			VALUES
				(1, 0, 100, 2000),
				(2, 0, 200, 2000),
				(3, 0, 300, 2000),
				(4, 0, 400, 2000),
				(5, 123, 500, 2000);

			INSERT INTO container (id, name, image, first_seen, last_seen, last_status, restart_count)
			VALUES
				('cid-web', '/active-web', 'nginx:alpine', 1000, 2000, 'running', 0);
		`)
		return err
	})
	if err != nil {
		t.Fatalf("seed sources failed: %v", err)
	}

	// Create empty dir for source 2 and chunk file for source 3
	if err := os.MkdirAll(filepath.Join(logsDir, "2"), 0750); err != nil {
		t.Fatalf("MkdirAll source 2: %v", err)
	}
	src3Dir := filepath.Join(logsDir, "3")
	if err := os.MkdirAll(src3Dir, 0750); err != nil {
		t.Fatalf("MkdirAll source 3: %v", err)
	}
	if err := os.WriteFile(filepath.Join(src3Dir, "2026-11-15.chunk"), []byte("chunk"), 0640); err != nil {
		t.Fatalf("WriteFile source 3 chunk: %v", err)
	}

	executor := NewRetentionExecutor(tmpDir, store.Metrics, store.Config, 5000, 10*time.Millisecond)
	pruned, err := executor.PruneOrphanedContainerSources(ctx, logsDir)
	if err != nil {
		t.Fatalf("PruneOrphanedContainerSources failed: %v", err)
	}
	if pruned != 2 {
		t.Fatalf("expected 2 pruned orphaned sources, got %d", pruned)
	}

	// Verify sources 1 and 2 are deleted from both source and source_offset
	for _, deletedID := range []int64{1, 2} {
		var srcCount, offCount int
		_ = store.Config.RO.QueryRowContext(ctx, `SELECT COUNT(*) FROM source WHERE id = ?;`, deletedID).Scan(&srcCount)
		_ = store.Config.RO.QueryRowContext(ctx, `SELECT COUNT(*) FROM source_offset WHERE source_id = ?;`, deletedID).Scan(&offCount)
		if srcCount != 0 || offCount != 0 {
			t.Errorf("expected source %d to be deleted (srcCount=%d, offCount=%d)", deletedID, srcCount, offCount)
		}
	}

	// Verify sources 3, 4, and 5 remain in both source and source_offset
	for _, keptID := range []int64{3, 4, 5} {
		var srcCount, offCount int
		_ = store.Config.RO.QueryRowContext(ctx, `SELECT COUNT(*) FROM source WHERE id = ?;`, keptID).Scan(&srcCount)
		_ = store.Config.RO.QueryRowContext(ctx, `SELECT COUNT(*) FROM source_offset WHERE source_id = ?;`, keptID).Scan(&offCount)
		if srcCount != 1 || offCount != 1 {
			t.Errorf("expected source %d to be kept (srcCount=%d, offCount=%d)", keptID, srcCount, offCount)
		}
	}
}

func writeTestIdxRecords(t *testing.T, path string, recordCounts []uint32, trailing []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		t.Fatalf("MkdirAll %s: %v", filepath.Dir(path), err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0640)
	if err != nil {
		t.Fatalf("OpenFile %s: %v", path, err)
	}
	defer f.Close()

	var rec [logs.IndexRecordSize]byte
	for i, rc := range recordCounts {
		logs.MarshalIndexRecord(&rec, logs.BlockMeta{
			MinTS:         int64(i + 1),
			MaxTS:         int64(i + 2),
			FileOffset:    int64(i * 128),
			CompressedLen: 128,
			RecordCount:   rc,
		})
		if _, err := f.Write(rec[:]); err != nil {
			t.Fatalf("Write record %d to %s: %v", i, path, err)
		}
	}
	if len(trailing) > 0 {
		if _, err := f.Write(trailing); err != nil {
			t.Fatalf("Write trailing bytes to %s: %v", path, err)
		}
	}
}

func legacyCountIdxLines(path string) int64 {
	idxData, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	var total int64
	numBlocks := len(idxData) / logs.IndexRecordSize
	for i := 0; i < numBlocks; i++ {
		recBytes := idxData[i*logs.IndexRecordSize : (i+1)*logs.IndexRecordSize]
		if meta, err := logs.UnmarshalIndexRecord(recBytes); err == nil {
			total += int64(meta.RecordCount)
		}
	}
	return total
}

func TestCountIdxLines_EquivalenceAndEdgeCases(t *testing.T) {
	largeCounts := make([]uint32, 12005)
	var largeExpected int64
	for i := range largeCounts {
		rc := uint32((i % 97) + 1)
		largeCounts[i] = rc
		largeExpected += int64(rc)
	}

	tests := []struct {
		name         string
		createFile   bool
		recordCounts []uint32
		trailing     []byte
		bufSize      int
		wantLines    int64
	}{
		{
			name:       "empty",
			createFile: true,
			bufSize:    idxReadBufferSize,
			wantLines:  0,
		},
		{
			name:         "exact_N_records",
			createFile:   true,
			recordCounts: []uint32{1, 5, 10, 0, 250, 1000, 42},
			bufSize:      idxReadBufferSize,
			wantLines:    1308,
		},
		{
			name:         "partial_tail_N_36_plus_17",
			createFile:   true,
			recordCounts: []uint32{12, 34, 56, 78, 90},
			trailing:     []byte("0123456789abcdefg"), // 17 partial bytes
			bufSize:      idxReadBufferSize,
			wantLines:    270,
		},
		{
			name:       "missing_file",
			createFile: false,
			bufSize:    idxReadBufferSize,
			wantLines:  0,
		},
		{
			name:         "large_over_10k_records",
			createFile:   true,
			recordCounts: largeCounts,
			bufSize:      idxReadBufferSize,
			wantLines:    largeExpected,
		},
		{
			name:         "large_with_small_unaligned_buffer_and_partial_tail",
			createFile:   true,
			recordCounts: largeCounts,
			trailing:     []byte("12345678901234567"), // 17 partial bytes
			bufSize:      100,
			wantLines:    largeExpected,
		},
		{
			name:         "nil_buffer_fallback",
			createFile:   true,
			recordCounts: []uint32{11, 22, 33},
			bufSize:      0,
			wantLines:    66,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			idxPath := filepath.Join(t.TempDir(), "2026-11-01.idx")
			if tc.createFile {
				writeTestIdxRecords(t, idxPath, tc.recordCounts, tc.trailing)
			}

			var buf []byte
			if tc.bufSize > 0 {
				buf = make([]byte, tc.bufSize)
			}

			got, err := countIdxLines(idxPath, buf)
			if err != nil {
				t.Fatalf("countIdxLines returned unexpected error: %v", err)
			}
			if got != tc.wantLines {
				t.Errorf("countIdxLines = %d, want %d", got, tc.wantLines)
			}

			legacy := legacyCountIdxLines(idxPath)
			if got != legacy {
				t.Errorf("countIdxLines (%d) != legacyCountIdxLines (%d)", got, legacy)
			}
		})
	}
}

func TestDeleteExpiredChunks_MissingAndLargeIdx(t *testing.T) {
	largeCounts := make([]uint32, 11000)
	var largeExpected int64
	for i := range largeCounts {
		rc := uint32((i % 50) + 1)
		largeCounts[i] = rc
		largeExpected += int64(rc)
	}

	tests := []struct {
		name string
		prep func(t *testing.T, logsDir string) ([]ExpiredChunkFile, int64, int64)
	}{
		{
			name: "missing_idx_still_removes_chunk",
			prep: func(t *testing.T, logsDir string) ([]ExpiredChunkFile, int64, int64) {
				sourceDir := filepath.Join(logsDir, "1")
				if err := os.MkdirAll(sourceDir, 0750); err != nil {
					t.Fatal(err)
				}
				chunkPath := filepath.Join(sourceDir, "2026-11-01.chunk")
				idxPath := filepath.Join(sourceDir, "2026-11-01.idx")
				chunkData := []byte("compressed-chunk-payload")
				if err := os.WriteFile(chunkPath, chunkData, 0640); err != nil {
					t.Fatal(err)
				}
				return []ExpiredChunkFile{{
					SourceID:  1,
					Date:      "2026-11-01",
					ChunkPath: chunkPath,
					IdxPath:   idxPath,
				}}, 0, int64(len(chunkData))
			},
		},
		{
			name: "large_idx_over_10k_records",
			prep: func(t *testing.T, logsDir string) ([]ExpiredChunkFile, int64, int64) {
				sourceDir := filepath.Join(logsDir, "2")
				if err := os.MkdirAll(sourceDir, 0750); err != nil {
					t.Fatal(err)
				}
				chunkPath := filepath.Join(sourceDir, "2026-11-01.chunk")
				idxPath := filepath.Join(sourceDir, "2026-11-01.idx")
				chunkData := make([]byte, 2048)
				if err := os.WriteFile(chunkPath, chunkData, 0640); err != nil {
					t.Fatal(err)
				}
				writeTestIdxRecords(t, idxPath, largeCounts, nil)
				idxInfo, err := os.Stat(idxPath)
				if err != nil {
					t.Fatal(err)
				}
				return []ExpiredChunkFile{{
					SourceID:  2,
					Date:      "2026-11-01",
					ChunkPath: chunkPath,
					IdxPath:   idxPath,
				}}, largeExpected, int64(len(chunkData)) + idxInfo.Size()
			},
		},
		{
			name: "unreadable_idx_still_removes_chunk_and_idx",
			prep: func(t *testing.T, logsDir string) ([]ExpiredChunkFile, int64, int64) {
				if os.Geteuid() == 0 {
					t.Skip("chmod 0000 remains readable when running as root")
				}
				sourceDir := filepath.Join(logsDir, "4")
				if err := os.MkdirAll(sourceDir, 0750); err != nil {
					t.Fatal(err)
				}
				chunkPath := filepath.Join(sourceDir, "2026-11-01.chunk")
				idxPath := filepath.Join(sourceDir, "2026-11-01.idx")
				chunkData := make([]byte, 512)
				if err := os.WriteFile(chunkPath, chunkData, 0640); err != nil {
					t.Fatal(err)
				}
				writeTestIdxRecords(t, idxPath, []uint32{10, 20}, nil)
				idxInfo, err := os.Stat(idxPath)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(idxPath, 0000); err != nil {
					t.Fatal(err)
				}
				return []ExpiredChunkFile{{
					SourceID:  4,
					Date:      "2026-11-01",
					ChunkPath: chunkPath,
					IdxPath:   idxPath,
				}}, 0, int64(len(chunkData)) + idxInfo.Size()
			},
		},
		{
			name: "mixed_batch_missing_and_large_idx",
			prep: func(t *testing.T, logsDir string) ([]ExpiredChunkFile, int64, int64) {
				sourceDir := filepath.Join(logsDir, "3")
				if err := os.MkdirAll(sourceDir, 0750); err != nil {
					t.Fatal(err)
				}
				chunk1 := filepath.Join(sourceDir, "2026-11-01.chunk")
				idx1 := filepath.Join(sourceDir, "2026-11-01.idx")
				if err := os.WriteFile(chunk1, make([]byte, 512), 0640); err != nil {
					t.Fatal(err)
				}

				chunk2 := filepath.Join(sourceDir, "2026-11-02.chunk")
				idx2 := filepath.Join(sourceDir, "2026-11-02.idx")
				if err := os.WriteFile(chunk2, make([]byte, 1024), 0640); err != nil {
					t.Fatal(err)
				}
				writeTestIdxRecords(t, idx2, largeCounts, []byte("partialtail"))
				idx2Info, err := os.Stat(idx2)
				if err != nil {
					t.Fatal(err)
				}

				return []ExpiredChunkFile{
					{SourceID: 3, Date: "2026-11-01", ChunkPath: chunk1, IdxPath: idx1},
					{SourceID: 3, Date: "2026-11-02", ChunkPath: chunk2, IdxPath: idx2},
				}, largeExpected, 512 + 1024 + idx2Info.Size()
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			logsDir := filepath.Join(dataDir, "logs")
			chunks, wantLines, wantBytes := tc.prep(t, logsDir)

			executor := NewRetentionExecutor(dataDir, nil, nil, 5000, 10*time.Millisecond)
			gotLines, gotBytes, err := executor.DeleteExpiredChunks(chunks)
			if err != nil {
				t.Fatalf("DeleteExpiredChunks returned unexpected error: %v", err)
			}
			if gotLines != wantLines {
				t.Errorf("deletedLines = %d, want %d", gotLines, wantLines)
			}
			if gotBytes != wantBytes {
				t.Errorf("bytesReclaimed = %d, want %d", gotBytes, wantBytes)
			}

			for _, ch := range chunks {
				if _, err := os.Stat(ch.ChunkPath); !os.IsNotExist(err) {
					t.Errorf("expected chunk %s to be deleted", ch.ChunkPath)
				}
				if _, err := os.Stat(ch.IdxPath); !os.IsNotExist(err) {
					t.Errorf("expected idx %s to be deleted", ch.IdxPath)
				}
			}
		})
	}
}

func TestDeleteExpiredChunks_RemoveFailureNotCounted(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission checks are bypassed when running as root")
	}
	dataDir := t.TempDir()
	logsDir := filepath.Join(dataDir, "logs")
	sourceDir := filepath.Join(logsDir, "1")
	if err := os.MkdirAll(sourceDir, 0750); err != nil {
		t.Fatal(err)
	}
	chunkPath := filepath.Join(sourceDir, "2026-11-01.chunk")
	idxPath := filepath.Join(sourceDir, "2026-11-01.idx")
	if err := os.WriteFile(chunkPath, make([]byte, 512), 0640); err != nil {
		t.Fatal(err)
	}
	writeTestIdxRecords(t, idxPath, []uint32{10, 20}, nil)
	if err := os.Chmod(sourceDir, 0555); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(sourceDir, 0755)

	executor := NewRetentionExecutor(dataDir, nil, nil, 5000, 10*time.Millisecond)
	lines, bytes, err := executor.DeleteExpiredChunks([]ExpiredChunkFile{{
		SourceID:  1,
		Date:      "2026-11-01",
		ChunkPath: chunkPath,
		IdxPath:   idxPath,
	}})
	if err != nil {
		t.Fatal(err)
	}
	if lines != 0 || bytes != 0 {
		t.Fatalf("failed deletion must not count lines/bytes: lines=%d bytes=%d", lines, bytes)
	}
}

func TestEnforceLogsSizeCap_RemoveFailureNotCounted(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission checks are bypassed when running as root")
	}
	dataDir := t.TempDir()
	logsDir := filepath.Join(dataDir, "logs")
	oldDir := filepath.Join(logsDir, "1")
	newDir := filepath.Join(logsDir, "2")
	for _, dir := range []string{oldDir, newDir} {
		if err := os.MkdirAll(dir, 0750); err != nil {
			t.Fatal(err)
		}
	}
	oldChunk := filepath.Join(oldDir, "2026-11-01.chunk")
	oldIdx := filepath.Join(oldDir, "2026-11-01.idx")
	if err := os.WriteFile(oldChunk, make([]byte, 1000), 0640); err != nil {
		t.Fatal(err)
	}
	writeTestIdxRecords(t, oldIdx, []uint32{10}, nil)
	newChunk := filepath.Join(newDir, "2026-11-02.chunk")
	newIdx := filepath.Join(newDir, "2026-11-02.idx")
	if err := os.WriteFile(newChunk, make([]byte, 1000), 0640); err != nil {
		t.Fatal(err)
	}
	writeTestIdxRecords(t, newIdx, []uint32{5}, nil)
	newIdxInfo, err := os.Stat(newIdx)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(oldDir, 0555); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(oldDir, 0755)

	executor := NewRetentionExecutor(dataDir, nil, nil, 5000, 10*time.Millisecond)
	deletedFiles, reclaimed, deletedLines, err := executor.EnforceLogsSizeCap(1500, "2026-11-02")
	if err != nil {
		t.Fatal(err)
	}
	wantReclaimed := int64(1000) + newIdxInfo.Size()
	if reclaimed != wantReclaimed {
		t.Fatalf("reclaimed = %d, want %d", reclaimed, wantReclaimed)
	}
	if deletedFiles != 1 {
		t.Fatalf("deletedFiles = %d, want 1", deletedFiles)
	}
	if deletedLines != 5 {
		t.Fatalf("deletedLines = %d, want 5", deletedLines)
	}
	if _, err := os.Stat(newChunk); !os.IsNotExist(err) {
		t.Fatalf("expected removable newer chunk to be evicted")
	}
	if _, err := os.Stat(oldChunk); err != nil {
		t.Fatalf("unremovable old chunk should remain: %v", err)
	}
}

func TestEnforceLogsSizeCap_CountsOnlyEvictedIdx(t *testing.T) {
	const todayUTC = "2026-11-15"

	type fileSpec struct {
		sourceID     int64
		date         string
		chunkBytes   int
		recordCounts []uint32
		fifoIdx      bool
		expectKept   bool
	}

	tests := []struct {
		name             string
		files            []fileSpec
		logsMaxSize      int64
		wantDeletedFiles int
		wantDeletedLines int64
	}{
		{
			name: "evicts_oldest_only_and_ignores_kept_idx_lines",
			files: []fileSpec{
				{sourceID: 1, date: "2026-11-01", chunkBytes: 1000, recordCounts: []uint32{10, 15}, expectKept: false},
				{sourceID: 1, date: "2026-11-02", chunkBytes: 1000, recordCounts: []uint32{200, 300}, expectKept: true},
				{sourceID: 1, date: todayUTC, chunkBytes: 1000, recordCounts: []uint32{400, 500}, expectKept: true},
			},
			// Total: (1000+72)*3 = 3216. Cap 3000 -> target 2700.
			// Evicting 2026-11-01 leaves 2144 <= 2700, so 2026-11-02 and today are kept.
			logsMaxSize:      3000,
			wantDeletedFiles: 1,
			wantDeletedLines: 25,
		},
		{
			name: "kept_idx_size_counted_via_stat_not_opened",
			files: []fileSpec{
				{sourceID: 1, date: "2026-11-01", chunkBytes: 2000, recordCounts: []uint32{7, 10}, expectKept: false},
				{sourceID: 1, date: todayUTC, chunkBytes: 2000, fifoIdx: true, expectKept: true},
			},
			// Total: 2072 + 2000 = 4072. Cap 3500 -> target 3150.
			// Evicting 2026-11-01 leaves 2000 <= 3150; today's FIFO .idx is never opened.
			logsMaxSize:      3500,
			wantDeletedFiles: 1,
			wantDeletedLines: 17,
		},
		{
			name: "large_kept_idx_stat_triggers_eviction_of_older_without_reading_kept",
			files: []fileSpec{
				{sourceID: 1, date: "2026-11-01", chunkBytes: 200, recordCounts: []uint32{4, 8}, expectKept: false},
				{sourceID: 1, date: todayUTC, chunkBytes: 200, recordCounts: make([]uint32, 12000), expectKept: true},
			},
			// 2026-11-01 = 272 bytes; today = 200 + 432000 = 432200 bytes; total = 432472.
			// Cap 432300: evicting 2026-11-01 leaves 432200 <= 432300, stopping at today guard.
			logsMaxSize:      432300,
			wantDeletedFiles: 1,
			wantDeletedLines: 12,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			logsDir := filepath.Join(dataDir, "logs")

			var wantReclaimed int64
			var fifoPaths []string
			type createdPair struct {
				chunkPath  string
				idxPath    string
				expectKept bool
			}
			var created []createdPair

			for _, f := range tc.files {
				sourceDir := filepath.Join(logsDir, fmt.Sprintf("%d", f.sourceID))
				if err := os.MkdirAll(sourceDir, 0750); err != nil {
					t.Fatal(err)
				}
				chunkPath := filepath.Join(sourceDir, f.date+".chunk")
				idxPath := filepath.Join(sourceDir, f.date+".idx")

				if err := os.WriteFile(chunkPath, make([]byte, f.chunkBytes), 0640); err != nil {
					t.Fatal(err)
				}
				var idxSize int64
				if f.fifoIdx {
					if err := syscall.Mkfifo(idxPath, 0600); err != nil {
						t.Fatalf("Mkfifo %s: %v", idxPath, err)
					}
					fifoPaths = append(fifoPaths, idxPath)
				} else {
					writeTestIdxRecords(t, idxPath, f.recordCounts, nil)
					info, err := os.Stat(idxPath)
					if err != nil {
						t.Fatal(err)
					}
					idxSize = info.Size()
				}

				if !f.expectKept {
					wantReclaimed += int64(f.chunkBytes) + idxSize
				}
				created = append(created, createdPair{
					chunkPath:  chunkPath,
					idxPath:    idxPath,
					expectKept: f.expectKept,
				})
			}

			executor := NewRetentionExecutor(dataDir, nil, nil, 5000, 10*time.Millisecond)

			type capResult struct {
				deletedFiles   int
				reclaimedBytes int64
				deletedLines   int64
				err            error
			}
			done := make(chan capResult, 1)
			go func() {
				df, rb, dl, err := executor.EnforceLogsSizeCap(tc.logsMaxSize, todayUTC)
				done <- capResult{df, rb, dl, err}
			}()

			var res capResult
			select {
			case res = <-done:
			case <-time.After(2 * time.Second):
				for _, p := range fifoPaths {
					if wf, err := os.OpenFile(p, os.O_WRONLY, 0); err == nil {
						_ = wf.Close()
					}
				}
				<-done
				t.Fatal("EnforceLogsSizeCap blocked opening a non-evicted .idx file")
			}

			if res.err != nil {
				t.Fatalf("EnforceLogsSizeCap returned unexpected error: %v", res.err)
			}
			if res.deletedFiles != tc.wantDeletedFiles {
				t.Errorf("deletedFiles = %d, want %d", res.deletedFiles, tc.wantDeletedFiles)
			}
			if res.reclaimedBytes != wantReclaimed {
				t.Errorf("reclaimedBytes = %d, want %d", res.reclaimedBytes, wantReclaimed)
			}
			if res.deletedLines != tc.wantDeletedLines {
				t.Errorf("deletedLines = %d, want %d", res.deletedLines, tc.wantDeletedLines)
			}

			for _, cp := range created {
				_, chunkErr := os.Stat(cp.chunkPath)
				_, idxErr := os.Stat(cp.idxPath)
				if cp.expectKept {
					if chunkErr != nil {
						t.Errorf("expected kept chunk %s to exist: %v", cp.chunkPath, chunkErr)
					}
					if idxErr != nil {
						t.Errorf("expected kept idx %s to exist: %v", cp.idxPath, idxErr)
					}
				} else {
					if !os.IsNotExist(chunkErr) {
						t.Errorf("expected evicted chunk %s to be deleted", cp.chunkPath)
					}
					if !os.IsNotExist(idxErr) {
						t.Errorf("expected evicted idx %s to be deleted", cp.idxPath)
					}
				}
			}
		})
	}
}

func TestCleanupManager_PrunesExpiredSessions(t *testing.T) {
	cfg := config.NewDefaultConfig()
	mgr, err := NewCleanupManager(CleanupManagerConfig{
		Config: cfg,
		PruneSessions: func(ctx context.Context) error {
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewCleanupManager failed: %v", err)
	}
	mgr.executor = nil

	called := 0
	mgr.pruneSessions = func(ctx context.Context) error {
		called++
		return nil
	}

	// Non-zero minute must not prune.
	mgr.runHourlyMaintenance(context.Background(), time.Date(2026, 11, 15, 12, 15, 0, 0, time.UTC))
	if called != 0 {
		t.Fatalf("expected no prune at minute 15, got %d calls", called)
	}
	mgr.runHourlyMaintenance(context.Background(), time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC))
	if called != 1 {
		t.Fatalf("expected prune at minute 0 without executor, got %d calls", called)
	}
}

func TestEnforceLogsSizeCap_ReleasesOpenChunkAndIdxHandles(t *testing.T) {
	dataDir := t.TempDir()
	logsDir := filepath.Join(dataDir, "logs")
	idxMgr := logs.NewIndexManager(logsDir)
	defer idxMgr.Close()

	chunkMgr, err := logs.NewChunkWriterManager(logs.ChunkWriterConfig{
		BaseDir:          logsDir,
		BlockTargetBytes: 65536,
		FlushInterval:    time.Hour,
		OnBlockFlushed: func(meta logs.BlockMeta) {
			_ = idxMgr.AppendBlock(meta)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer chunkMgr.Close(context.Background())

	ts := time.Now().UTC()
	date := ts.Format("2006-01-02")
	write := func(msg string) {
		if err := chunkMgr.Write(model.LogEntry{
			Timestamp: ts,
			SourceID:  "1",
			Message:   []byte(msg),
		}); err != nil {
			t.Fatal(err)
		}
		if err := chunkMgr.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	write("before cleanup deletion")

	executor := NewRetentionExecutor(dataDir, nil, nil, 5000, 10*time.Millisecond)
	executor.SetLogFileReleasers(chunkMgr, idxMgr)
	deleted, _, _, err := executor.EnforceLogsSizeCap(1, date)
	if err != nil {
		t.Fatal(err)
	}
	if deleted == 0 {
		t.Fatalf("expected today's chunk to be deleted with tiny cap")
	}
	write("after cleanup deletion")

	chunkPath := filepath.Join(logsDir, "1", date+".chunk")
	idxPath := filepath.Join(logsDir, "1", date+".idx")
	if info, err := os.Stat(chunkPath); err != nil || info.Size() == 0 {
		t.Fatalf("expected fresh chunk file: %v", err)
	}
	if info, err := os.Stat(idxPath); err != nil || info.Size() != logs.IndexRecordSize {
		t.Fatalf("expected fresh idx file: %v", err)
	}
}

func TestPruneMetrics_IncludesSample1d(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	store, err := db.Open(ctx, tmpDir)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer store.Close()

	if _, err := store.Metrics.RW.ExecContext(ctx,
		`INSERT INTO sample_1d (series_id, ts, avg, min, max, count) VALUES (1, 1000, 1, 1, 1, 1), (1, 5000, 1, 1, 1, 1)`); err != nil {
		t.Fatalf("insert sample_1d: %v", err)
	}

	executor := NewRetentionExecutor(tmpDir, store.Metrics, store.Config, 5000, time.Millisecond)
	pruned, err := executor.PruneMetrics(ctx, RetentionPlan{Rollup1dCutoff: 2000})
	if err != nil {
		t.Fatalf("PruneMetrics: %v", err)
	}
	if pruned != 1 {
		t.Errorf("pruned = %d, want 1", pruned)
	}

	var remaining int
	if err := store.Metrics.RO.QueryRowContext(ctx, "SELECT COUNT(*) FROM sample_1d;").Scan(&remaining); err != nil {
		t.Fatalf("count sample_1d: %v", err)
	}
	if remaining != 1 {
		t.Errorf("remaining sample_1d rows = %d, want 1", remaining)
	}
}

func TestEnforceMetricsSizeCap(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	store, err := db.Open(ctx, tmpDir)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer store.Close()

	if _, err := store.Metrics.RW.ExecContext(ctx, `INSERT INTO series (id, entity, metric) VALUES (1, 'host', 'cpu_pct');`); err != nil {
		t.Fatalf("insert series: %v", err)
	}
	tx, err := store.Metrics.RW.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO sample_raw (series_id, ts, v) VALUES (1, ?, 1.0);`)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	for i := 0; i < 3000; i++ {
		if _, err := stmt.ExecContext(ctx, int64(1000+i)); err != nil {
			t.Fatalf("insert raw %d: %v", i, err)
		}
	}
	stmt.Close()
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	executor := NewRetentionExecutor(tmpDir, store.Metrics, store.Config, 200, time.Millisecond)
	initialSize, err := executor.metricsLogicalSize(ctx)
	if err != nil {
		t.Fatalf("metricsLogicalSize: %v", err)
	}
	if initialSize <= 64*1024 {
		t.Fatalf("expected initial size > 64KiB, got %d", initialSize)
	}

	pruned, err := executor.EnforceMetricsSizeCap(ctx, 64*1024)
	if err != nil {
		t.Fatalf("EnforceMetricsSizeCap: %v", err)
	}
	if pruned == 0 {
		t.Fatalf("expected oldest rows to be pruned")
	}

	var remaining, minTS int64
	if err := store.Metrics.RO.QueryRowContext(ctx, "SELECT COUNT(*), COALESCE(MIN(ts), 0) FROM sample_raw;").Scan(&remaining, &minTS); err != nil {
		t.Fatalf("query sample_raw: %v", err)
	}
	if remaining == 3000 {
		t.Errorf("expected some rows pruned, all remain")
	}
	if minTS != 0 && minTS <= 1000 {
		t.Errorf("min remaining ts = %d, expected oldest rows pruned", minTS)
	}
	finalSize, err := executor.metricsLogicalSize(ctx)
	if err != nil {
		t.Fatalf("metricsLogicalSize after: %v", err)
	}
	if finalSize >= initialSize {
		t.Errorf("expected logical size to shrink: initial=%d final=%d", initialSize, finalSize)
	}
}
