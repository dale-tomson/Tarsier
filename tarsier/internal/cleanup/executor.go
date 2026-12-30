package cleanup

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dale-tomson/Tarsier/internal/db"
	"github.com/dale-tomson/Tarsier/internal/logs"
)

const idxReadBufferSize = 1024 * logs.IndexRecordSize

// PruneStats captures metrics from a chunked table prune execution.
type PruneStats struct {
	RowsDeleted int64
	Batches     int
	Duration    time.Duration
}

// LogFileReleaser closes cached open file handles for a source/date before deletion.
type LogFileReleaser interface {
	ReleaseFile(sourceID int64, date string) error
}

// RetentionExecutor manages O(1) filesystem unlinks and non-blocking chunked SQLite pruning.
type RetentionExecutor struct {
	dataDir    string
	logsDir    string
	metricsDB  *db.Handle
	configDB   *db.Handle
	batchSize  int
	batchPause time.Duration
	sleeper    func(context.Context, time.Duration) error
	releasers  []LogFileReleaser
}

// NewRetentionExecutor creates an initialized RetentionExecutor.
func NewRetentionExecutor(dataDir string, metricsDB, configDB *db.Handle, batchSize int, batchPause time.Duration) *RetentionExecutor {
	if batchSize <= 0 {
		batchSize = 5000
	}
	if batchPause <= 0 {
		batchPause = 50 * time.Millisecond
	}
	return &RetentionExecutor{
		dataDir:    dataDir,
		logsDir:    filepath.Join(dataDir, "logs"),
		metricsDB:  metricsDB,
		configDB:   configDB,
		batchSize:  batchSize,
		batchPause: batchPause,
		sleeper: func(ctx context.Context, d time.Duration) error {
			timer := time.NewTimer(d)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
				return nil
			}
		},
	}
}

// SetSleeper overrides the pause sleeper function (e.g. for accelerated testing).
func (e *RetentionExecutor) SetSleeper(sleeper func(context.Context, time.Duration) error) {
	if sleeper != nil {
		e.sleeper = sleeper
	}
}

// SetLogFileReleasers registers managers that cache open log file handles.
func (e *RetentionExecutor) SetLogFileReleasers(releasers ...LogFileReleaser) {
	e.releasers = e.releasers[:0]
	for _, r := range releasers {
		if r != nil {
			e.releasers = append(e.releasers, r)
		}
	}
}

func (e *RetentionExecutor) releaseHandles(sourceID int64, date string) {
	for _, r := range e.releasers {
		if err := r.ReleaseFile(sourceID, date); err != nil {
			log.Printf("[cleanup] failed to release handles for source %d date %s: %v", sourceID, date, err)
		}
	}
}

// countIdxLines streams an .idx file in fixed-size chunks using buf and sums RecordCount
// across complete IndexRecordSize records, ignoring trailing partial bytes.
// Missing files return 0, nil.
func countIdxLines(path string, buf []byte) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	defer f.Close()

	if len(buf) < logs.IndexRecordSize {
		buf = make([]byte, idxReadBufferSize)
	} else {
		usable := (len(buf) / logs.IndexRecordSize) * logs.IndexRecordSize
		buf = buf[:usable]
	}

	var totalLines int64
	carry := 0
	for {
		n, readErr := f.Read(buf[carry:])
		valid := carry + n
		fullBytes := (valid / logs.IndexRecordSize) * logs.IndexRecordSize
		for off := 0; off < fullBytes; off += logs.IndexRecordSize {
			meta, uErr := logs.UnmarshalIndexRecord(buf[off : off+logs.IndexRecordSize])
			if uErr == nil {
				totalLines += int64(meta.RecordCount)
			}
		}

		rem := valid - fullBytes
		if rem > 0 {
			copy(buf[:rem], buf[fullBytes:valid])
		}
		carry = rem

		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return totalLines, nil
			}
			return 0, readErr
		}
	}
}

// DeleteExpiredChunks deletes expired .chunk and .idx files in O(1) time via os.Remove.
func (e *RetentionExecutor) DeleteExpiredChunks(chunks []ExpiredChunkFile) (int64, int64, error) {
	if len(chunks) == 0 {
		return 0, 0, nil
	}

	var totalLines int64
	var bytesReclaimed int64
	buf := make([]byte, idxReadBufferSize)

	for _, chunk := range chunks {
		// Calculate lines and bytes from .idx before removing
		var chunkBytes, idxBytes int64
		if info, err := os.Stat(chunk.ChunkPath); err == nil && info != nil {
			chunkBytes = info.Size()
		}
		if info, err := os.Stat(chunk.IdxPath); err == nil && info != nil {
			idxBytes = info.Size()
		}

		lines, linesErr := countIdxLines(chunk.IdxPath, buf)
		if linesErr != nil {
			log.Printf("[cleanup] failed to count idx lines %s: %v", chunk.IdxPath, linesErr)
			lines = 0
		}

		// Release cached handles before unlinking so writers do not keep orphaned inodes open.
		e.releaseHandles(chunk.SourceID, chunk.Date)

		// Remove chunk and idx files, counting only bytes actually deleted.
		chunkDeleted, err := removeFileChecked(chunk.ChunkPath)
		if err != nil {
			log.Printf("[cleanup] failed to remove chunk %s: %v", chunk.ChunkPath, err)
		} else if chunkDeleted {
			bytesReclaimed += chunkBytes
		}
		idxDeleted, err := removeFileChecked(chunk.IdxPath)
		if err != nil {
			log.Printf("[cleanup] failed to remove idx %s: %v", chunk.IdxPath, err)
		} else if idxDeleted {
			bytesReclaimed += idxBytes
			totalLines += lines
		}

		// Clean up parent source directory if empty
		sourceDir := filepath.Dir(chunk.ChunkPath)
		if entries, err := os.ReadDir(sourceDir); err == nil && len(entries) == 0 {
			_ = os.Remove(sourceDir)
		}
	}

	return totalLines, bytesReclaimed, nil
}

type dayPair struct {
	sourceID   int64
	date       string
	chunkPath  string
	idxPath    string
	chunkBytes int64
	idxBytes   int64
}

// removeFileChecked removes path and reports whether this call actually deleted it.
func removeFileChecked(path string) (bool, error) {
	err := os.Remove(path)
	if err == nil {
		return true, nil
	}
	if os.IsNotExist(err) {
		return false, nil
	}
	return false, err
}

// EnforceLogsSizeCap evicts oldest closed chunks until total log storage drops below 90% of logsMaxSize.
func (e *RetentionExecutor) EnforceLogsSizeCap(logsMaxSize int64, todayUTC string) (int, int64, int64, error) {
	if logsMaxSize <= 0 {
		return 0, 0, 0, nil
	}

	var totalBytes int64
	var pairs []dayPair

	entries, err := os.ReadDir(e.logsDir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, 0, 0, nil
		}
		return 0, 0, 0, err
	}

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		sourceID, err := strconv.ParseInt(entry.Name(), 10, 64)
		if err != nil {
			continue
		}
		sourceDir := filepath.Join(e.logsDir, entry.Name())
		files, err := os.ReadDir(sourceDir)
		if err != nil {
			continue
		}

		dateFiles := make(map[string]bool)
		for _, f := range files {
			if !f.IsDir() && filepath.Ext(f.Name()) == ".chunk" {
				date := f.Name()[:len(f.Name())-6]
				dateFiles[date] = true
			}
		}

		for date := range dateFiles {
			chunkPath := filepath.Join(sourceDir, date+".chunk")
			idxPath := filepath.Join(sourceDir, date+".idx")

			var chunkBytes, idxBytes int64
			if info, err := os.Stat(chunkPath); err == nil && info != nil {
				chunkBytes = info.Size()
			}
			if info, err := os.Stat(idxPath); err == nil && info != nil {
				idxBytes = info.Size()
			}

			pairBytes := chunkBytes + idxBytes
			totalBytes += pairBytes

			pairs = append(pairs, dayPair{
				sourceID:   sourceID,
				date:       date,
				chunkPath:  chunkPath,
				idxPath:    idxPath,
				chunkBytes: chunkBytes,
				idxBytes:   idxBytes,
			})
		}
	}

	if totalBytes <= logsMaxSize {
		return 0, 0, 0, nil
	}

	// 90% hysteresis target watermark
	targetWatermark := int64(float64(logsMaxSize) * 0.90)

	// Sort oldest date first. Put today's active UTC chunk last.
	sort.Slice(pairs, func(i, j int) bool {
		isTodayI := (pairs[i].date == todayUTC)
		isTodayJ := (pairs[j].date == todayUTC)
		if isTodayI != isTodayJ {
			return !isTodayI // Non-today files first
		}
		if pairs[i].date != pairs[j].date {
			return pairs[i].date < pairs[j].date
		}
		return pairs[i].sourceID < pairs[j].sourceID
	})

	var deletedFiles int
	var reclaimedBytes int64
	var deletedLines int64
	buf := make([]byte, idxReadBufferSize)

	for _, p := range pairs {
		if totalBytes <= targetWatermark {
			break
		}

		// Don't delete today's active chunk unless no older chunks remain and still over max size
		if p.date == todayUTC && totalBytes <= logsMaxSize {
			break
		}

		lines, linesErr := countIdxLines(p.idxPath, buf)
		if linesErr != nil {
			log.Printf("[cleanup] failed to count idx lines %s: %v", p.idxPath, linesErr)
			lines = 0
		}

		e.releaseHandles(p.sourceID, p.date)

		chunkDeleted, err := removeFileChecked(p.chunkPath)
		if err != nil {
			log.Printf("[cleanup] failed to remove chunk %s: %v", p.chunkPath, err)
		} else if chunkDeleted {
			totalBytes -= p.chunkBytes
			reclaimedBytes += p.chunkBytes
		}
		idxDeleted, err := removeFileChecked(p.idxPath)
		if err != nil {
			log.Printf("[cleanup] failed to remove idx %s: %v", p.idxPath, err)
		} else if idxDeleted {
			totalBytes -= p.idxBytes
			reclaimedBytes += p.idxBytes
			deletedLines += lines
		}
		if chunkDeleted || idxDeleted {
			deletedFiles++
		}

		sourceDir := filepath.Dir(p.chunkPath)
		if remEntries, err := os.ReadDir(sourceDir); err == nil && len(remEntries) == 0 {
			_ = os.Remove(sourceDir)
		}
	}

	return deletedFiles, reclaimedBytes, deletedLines, nil
}

// PruneTableChunked deletes rows older than cutoffTS in bounded transactions separated by yields.
func (e *RetentionExecutor) PruneTableChunked(
	ctx context.Context,
	handle *db.Handle,
	table string,
	tsCol string,
	withoutRowID bool,
	cutoffTS int64,
) (PruneStats, error) {
	start := time.Now()
	stats := PruneStats{}

	if handle == nil || cutoffTS <= 0 {
		return stats, nil
	}

	for {
		if ctx.Err() != nil {
			return stats, ctx.Err()
		}

		var rowsAffected int64
		err := handle.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
			var query string
			if withoutRowID {
				// Composite primary key for metrics WITHOUT ROWID tables
				query = fmt.Sprintf(`
					DELETE FROM %s
					WHERE (series_id, ts) IN (
						SELECT series_id, ts FROM %s
						WHERE %s < ?
						ORDER BY %s ASC
						LIMIT ?
					);
				`, table, table, tsCol, tsCol)
			} else {
				// Standard rowid table
				query = fmt.Sprintf(`
					DELETE FROM %s
					WHERE rowid IN (
						SELECT rowid FROM %s
						WHERE %s < ?
						ORDER BY %s ASC
						LIMIT ?
					);
				`, table, table, tsCol, tsCol)
			}

			res, execErr := tx.ExecContext(txCtx, query, cutoffTS, e.batchSize)
			if execErr != nil {
				return execErr
			}
			rowsAffected, execErr = res.RowsAffected()
			return execErr
		})

		if err != nil {
			stats.Duration = time.Since(start)
			return stats, fmt.Errorf("prune table %s: %w", table, err)
		}

		stats.RowsDeleted += rowsAffected
		if rowsAffected > 0 {
			stats.Batches++
		}

		// If batch deleted fewer rows than limit, all expired rows have been pruned
		if rowsAffected < int64(e.batchSize) {
			break
		}

		// Yield single-writer connection to live writers
		if err := e.sleeper(ctx, e.batchPause); err != nil {
			stats.Duration = time.Since(start)
			return stats, err
		}
	}

	stats.Duration = time.Since(start)
	return stats, nil
}

const ingestRolled1hKVKey = "ingest_rolled_1h"

// effectiveRawCutoff clamps the raw retention cutoff to the completed hourly rollup
// watermark. Without a watermark no raw rows may be deleted.
func effectiveRawCutoff(ctx context.Context, configRO *sql.DB, cutoffTS int64) int64 {
	if cutoffTS <= 0 || configRO == nil {
		return 0
	}
	var raw string
	if err := configRO.QueryRowContext(ctx, `SELECT value FROM kv WHERE key = ?;`, ingestRolled1hKVKey).Scan(&raw); err != nil {
		return 0
	}
	watermark, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil || watermark <= 0 {
		return 0
	}
	rolledThrough := watermark + 3600
	if cutoffTS > rolledThrough {
		return rolledThrough
	}
	return cutoffTS
}

// PruneRequestTiers prunes expired req_raw, req_1h, and req_1d rows and removes
// dictionary entries left unused after the daily purge.
func (e *RetentionExecutor) PruneRequestTiers(ctx context.Context, plan RetentionPlan) (int64, error) {
	if e.metricsDB == nil {
		return 0, nil
	}

	var total int64
	rawCutoff := plan.RequestRawCutoffTS
	if rawCutoff > 0 {
		var configRO *sql.DB
		if e.configDB != nil {
			configRO = e.configDB.RO
		}
		rawCutoff = effectiveRawCutoff(ctx, configRO, rawCutoff)
	}
	if rawCutoff > 0 {
		stats, err := e.PruneTableChunked(ctx, e.metricsDB, "req_raw", "ts", false, rawCutoff)
		if err != nil && !strings.Contains(err.Error(), "no such table") {
			return total, err
		}
		total += stats.RowsDeleted
	}
	if plan.Request1hCutoffTS > 0 {
		deleted, err := e.pruneRequestSummaryTable(ctx, "req_1h", plan.Request1hCutoffTS)
		if err != nil && !strings.Contains(err.Error(), "no such table") {
			return total, err
		}
		total += deleted
	}
	if plan.Request1dCutoffTS > 0 {
		deleted, err := e.pruneRequestSummaryTable(ctx, "req_1d", plan.Request1dCutoffTS)
		if err != nil && !strings.Contains(err.Error(), "no such table") {
			return total, err
		}
		total += deleted

		dictDeleted, err := e.pruneUnusedRequestDict(ctx)
		if err != nil && !strings.Contains(err.Error(), "no such table") {
			return total, err
		}
		total += dictDeleted
	}
	return total, nil
}

func (e *RetentionExecutor) pruneRequestSummaryTable(ctx context.Context, table string, cutoffTS int64) (int64, error) {
	var total int64
	query := fmt.Sprintf(`
		DELETE FROM %s
		WHERE (source_id, method, route_id, status_class, ua_family, ts) IN (
			SELECT source_id, method, route_id, status_class, ua_family, ts FROM %s
			WHERE ts < ?
			ORDER BY ts ASC
			LIMIT ?
		);`, table, table)

	for {
		if ctx.Err() != nil {
			return total, ctx.Err()
		}
		var rowsAffected int64
		err := e.metricsDB.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
			res, execErr := tx.ExecContext(txCtx, query, cutoffTS, e.batchSize)
			if execErr != nil {
				return execErr
			}
			rowsAffected, execErr = res.RowsAffected()
			return execErr
		})
		if err != nil {
			return total, fmt.Errorf("prune table %s: %w", table, err)
		}
		total += rowsAffected
		if rowsAffected < int64(e.batchSize) {
			break
		}
		if err := e.sleeper(ctx, e.batchPause); err != nil {
			return total, err
		}
	}
	return total, nil
}

func (e *RetentionExecutor) pruneUnusedRequestDict(ctx context.Context) (int64, error) {
	var deleted int64
	err := e.metricsDB.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		res, err := tx.ExecContext(txCtx, `
			DELETE FROM req_dict
			WHERE id NOT IN (
				SELECT source_id FROM req_raw
				UNION SELECT route_id FROM req_raw
				UNION SELECT ua_id FROM req_raw
				UNION SELECT source_id FROM req_1h
				UNION SELECT route_id FROM req_1h
				UNION SELECT source_id FROM req_1d
				UNION SELECT route_id FROM req_1d
			);`)
		if err != nil {
			return err
		}
		deleted, err = res.RowsAffected()
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("prune req_dict: %w", err)
	}
	return deleted, nil
}

// PruneMetrics prunes expired rows from sample_* and req_* tables in metrics.db.
func (e *RetentionExecutor) PruneMetrics(ctx context.Context, plan RetentionPlan) (int64, error) {
	if e.metricsDB == nil {
		return 0, nil
	}

	var totalPruned int64

	// 1. sample_raw
	if plan.RawCutoffTS > 0 {
		stats, err := e.PruneTableChunked(ctx, e.metricsDB, "sample_raw", "ts", true, plan.RawCutoffTS)
		if err != nil && !strings.Contains(err.Error(), "no such table") {
			return totalPruned, err
		}
		totalPruned += stats.RowsDeleted
	}

	// 2. sample_1m
	if plan.Rollup1mCutoff > 0 {
		stats, err := e.PruneTableChunked(ctx, e.metricsDB, "sample_1m", "ts", true, plan.Rollup1mCutoff)
		if err != nil && !strings.Contains(err.Error(), "no such table") {
			return totalPruned, err
		}
		totalPruned += stats.RowsDeleted
	}

	// 3. sample_5m
	if plan.Rollup5mCutoff > 0 {
		stats, err := e.PruneTableChunked(ctx, e.metricsDB, "sample_5m", "ts", true, plan.Rollup5mCutoff)
		if err != nil && !strings.Contains(err.Error(), "no such table") {
			return totalPruned, err
		}
		totalPruned += stats.RowsDeleted
	}

	// 4. sample_1d
	if plan.Rollup1dCutoff > 0 {
		stats, err := e.PruneTableChunked(ctx, e.metricsDB, "sample_1d", "ts", true, plan.Rollup1dCutoff)
		if err != nil && !strings.Contains(err.Error(), "no such table") {
			return totalPruned, err
		}
		totalPruned += stats.RowsDeleted
	}

	reqPruned, err := e.PruneRequestTiers(ctx, plan)
	if err != nil {
		return totalPruned, err
	}
	totalPruned += reqPruned

	return totalPruned, nil
}

// EnforceMetricsSizeCap deletes the oldest sample_raw rows in bounded chunks until
// the metrics database's logical size (page_count * page_size) is within maxBytes.
func (e *RetentionExecutor) EnforceMetricsSizeCap(ctx context.Context, maxBytes int64) (int64, error) {
	if e.metricsDB == nil || maxBytes <= 0 {
		return 0, nil
	}
	size, err := e.metricsLogicalSize(ctx)
	if err != nil || size <= maxBytes {
		return 0, err
	}

	var total int64
	for size > maxBytes {
		if ctx.Err() != nil {
			return total, ctx.Err()
		}
		var deleted int64
		err := e.metricsDB.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
			res, execErr := tx.ExecContext(txCtx, `
				DELETE FROM sample_raw
				WHERE (series_id, ts) IN (
					SELECT series_id, ts FROM sample_raw
					ORDER BY ts ASC
					LIMIT ?
				);`, e.batchSize)
			if execErr != nil {
				return execErr
			}
			deleted, execErr = res.RowsAffected()
			return execErr
		})
		if err != nil {
			if strings.Contains(err.Error(), "no such table") {
				return total, nil
			}
			return total, fmt.Errorf("enforce metrics size cap: %w", err)
		}
		if deleted == 0 {
			break
		}
		total += deleted

		// Reclaim freed pages so the logical size reflects the deletions.
		_ = e.metricsDB.ExecRawWrite(ctx, func(rawCtx context.Context, conn *sql.Conn) error {
			_, vErr := conn.ExecContext(rawCtx, "PRAGMA incremental_vacuum;")
			return vErr
		})
		if size, err = e.metricsLogicalSize(ctx); err != nil {
			return total, err
		}
	}
	return total, nil
}

func (e *RetentionExecutor) metricsLogicalSize(ctx context.Context) (int64, error) {
	var pages, pageSize int64
	if err := e.metricsDB.RO.QueryRowContext(ctx, "PRAGMA page_count;").Scan(&pages); err != nil {
		return 0, err
	}
	if err := e.metricsDB.RO.QueryRowContext(ctx, "PRAGMA page_size;").Scan(&pageSize); err != nil {
		return 0, err
	}
	return pages * pageSize, nil
}

// PruneEvents prunes expired container_event and alert_event rows in config.db.
func (e *RetentionExecutor) PruneEvents(ctx context.Context, plan RetentionPlan) (int64, error) {
	if e.configDB == nil || plan.EventsCutoffTS <= 0 {
		return 0, nil
	}

	var totalPruned int64

	// 1. container_event
	stats1, err := e.PruneTableChunked(ctx, e.configDB, "container_event", "ts", false, plan.EventsCutoffTS)
	if err == nil {
		totalPruned += stats1.RowsDeleted
	}

	// 2. alert_event
	stats2, err := e.PruneTableChunked(ctx, e.configDB, "alert_event", "created_at", false, plan.EventsCutoffTS)
	if err == nil {
		totalPruned += stats2.RowsDeleted
	}

	return totalPruned, nil
}

// PruneExitedContainers deletes exited, dead, or destroyed container records (and their container_event rows)
// that have not restarted since cutoffTS.
func (e *RetentionExecutor) PruneExitedContainers(ctx context.Context, cutoffTS int64) (int64, error) {
	if e.configDB == nil || cutoffTS <= 0 {
		return 0, nil
	}

	var deletedCount int64
	err := e.configDB.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(txCtx, `
			DELETE FROM container_event
			WHERE container_id IN (
				SELECT id FROM container
				WHERE last_status IN ('exited', 'dead', 'destroyed') AND last_seen < ?
			);
		`, cutoffTS); err != nil {
			return fmt.Errorf("delete container_event: %w", err)
		}

		res, err := tx.ExecContext(txCtx, `
			DELETE FROM container
			WHERE last_status IN ('exited', 'dead', 'destroyed') AND last_seen < ?;
		`, cutoffTS)
		if err != nil {
			return fmt.Errorf("delete container: %w", err)
		}

		affected, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("rows affected: %w", err)
		}
		deletedCount = affected
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("prune exited containers: %w", err)
	}

	return deletedCount, nil
}

// PruneOrphanedContainerSources removes container source and source_offset rows
// that have no matching container record and no remaining .chunk log files on disk.
func (e *RetentionExecutor) PruneOrphanedContainerSources(ctx context.Context, logsDir string) (int64, error) {
	if e.configDB == nil {
		return 0, nil
	}
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if logsDir == "" {
		logsDir = e.logsDir
	}

	rows, err := e.configDB.RO.QueryContext(ctx, `
		SELECT s.id
		FROM source s
		WHERE s.kind = 'container'
		  AND NOT EXISTS (
			  SELECT 1 FROM container c
			  WHERE TRIM(s.name, '/') = TRIM(c.name, '/')
		  );
	`)
	if err != nil {
		return 0, fmt.Errorf("query orphaned container sources: %w", err)
	}

	var candidateIDs []int64
	for rows.Next() {
		var id int64
		if scanErr := rows.Scan(&id); scanErr != nil {
			rows.Close()
			return 0, fmt.Errorf("scan orphaned container source: %w", scanErr)
		}
		candidateIDs = append(candidateIDs, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("iterate orphaned container sources: %w", err)
	}
	rows.Close()

	if len(candidateIDs) == 0 {
		return 0, nil
	}

	var toDelete []int64
	for _, id := range candidateIDs {
		sourceLogDir := filepath.Join(logsDir, strconv.FormatInt(id, 10))
		entries, readErr := os.ReadDir(sourceLogDir)
		if readErr != nil {
			if os.IsNotExist(readErr) {
				toDelete = append(toDelete, id)
			}
			continue
		}
		hasChunk := false
		for _, entry := range entries {
			if !entry.IsDir() && filepath.Ext(entry.Name()) == ".chunk" {
				hasChunk = true
				break
			}
		}
		if !hasChunk {
			toDelete = append(toDelete, id)
		}
	}

	if len(toDelete) == 0 {
		return 0, nil
	}

	var deletedCount int64
	err = e.configDB.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		delSourceStmt, err := tx.PrepareContext(txCtx, `
			DELETE FROM source
			WHERE id = ?
			  AND kind = 'container'
			  AND NOT EXISTS (
				  SELECT 1 FROM container c
				  WHERE TRIM(source.name, '/') = TRIM(c.name, '/')
			  );
		`)
		if err != nil {
			return fmt.Errorf("prepare delete source: %w", err)
		}
		defer delSourceStmt.Close()

		delOffsetStmt, err := tx.PrepareContext(txCtx, `DELETE FROM source_offset WHERE source_id = ?;`)
		if err != nil {
			return fmt.Errorf("prepare delete source_offset: %w", err)
		}
		defer delOffsetStmt.Close()

		for _, id := range toDelete {
			res, execErr := delSourceStmt.ExecContext(txCtx, id)
			if execErr != nil {
				return fmt.Errorf("delete source %d: %w", id, execErr)
			}
			affected, affErr := res.RowsAffected()
			if affErr != nil {
				return fmt.Errorf("rows affected %d: %w", id, affErr)
			}
			if affected > 0 {
				if _, offErr := delOffsetStmt.ExecContext(txCtx, id); offErr != nil {
					return fmt.Errorf("delete source_offset %d: %w", id, offErr)
				}
				deletedCount += affected
			}
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("prune orphaned container sources: %w", err)
	}

	return deletedCount, nil
}
