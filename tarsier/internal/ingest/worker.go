package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"sync/atomic"
	"time"

	"github.com/dale-tomson/Tarsier/internal/db"
)

const (
	defaultWorkerPollInterval = 2 * time.Second
	defaultWorkerBatchSize    = 500
	maxRawTrimBatch           = 5000
	rawTrimCheckInterval      = time.Minute
)

// WorkerConfig configures the spool-to-metrics.db worker.
type WorkerConfig struct {
	Spool        *Spool
	MetricsDB    *db.Handle
	MaxRawRows   int64
	MaxRoutes    int
	PollInterval time.Duration
	BatchSize    int
	Now          func() time.Time
}

// WorkerStats reports ingest worker counters for /api/v1/system/health.
type WorkerStats struct {
	Accepted     uint64 `json:"accepted"`
	RejectedFull uint64 `json:"rejected_full"`
	Poison       uint64 `json:"poison"`
	RowsWritten  uint64 `json:"rows_written"`
	LagBytes     int64  `json:"lag_bytes"`
}

type reqRawRow struct {
	ts         int64
	sourceID   int64
	method     int
	routeID    int64
	status     int
	durationMS int64
	ip         string
	uaID       int64
}

// Worker drains the request spool into metrics.db with an exactly-once cursor.
// It is not safe to call RunOnce concurrently with Run.
type Worker struct {
	spool        *Spool
	metricsDB    *db.Handle
	maxRawRows   int64
	pollInterval time.Duration
	batchSize    int
	now          func() time.Time
	dict         *Dict

	pathInput []byte
	uaInput   []byte
	uaBuf     []byte
	routeBuf  []byte

	lastTrim time.Time

	accepted    atomic.Uint64
	poison      atomic.Uint64
	rowsWritten atomic.Uint64
	cursorOff   atomic.Int64

	// beforeCommit is a test hook invoked before the batch transaction commits.
	beforeCommit func() error
}

// NewWorker loads the persisted dictionary and cursor and returns a spool worker.
func NewWorker(ctx context.Context, cfg WorkerConfig) (*Worker, error) {
	if cfg.Spool == nil {
		return nil, errors.New("ingest: worker spool is required")
	}
	if cfg.MetricsDB == nil || cfg.MetricsDB.RO == nil {
		return nil, errors.New("ingest: worker metrics.db is required")
	}
	if cfg.MaxRawRows < 0 {
		return nil, errors.New("ingest: max_raw_rows must not be negative")
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultWorkerPollInterval
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultWorkerBatchSize
	}
	if cfg.BatchSize > defaultWorkerBatchSize {
		cfg.BatchSize = defaultWorkerBatchSize
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}

	dict, err := LoadDict(ctx, cfg.MetricsDB.RO, cfg.MaxRoutes)
	if err != nil {
		return nil, fmt.Errorf("load ingest dictionary: %w", err)
	}
	seg, off, err := loadCursor(ctx, cfg.MetricsDB.RO)
	if err != nil {
		return nil, fmt.Errorf("load ingest cursor: %w", err)
	}

	w := &Worker{
		spool:        cfg.Spool,
		metricsDB:    cfg.MetricsDB,
		maxRawRows:   cfg.MaxRawRows,
		pollInterval: cfg.PollInterval,
		batchSize:    cfg.BatchSize,
		now:          cfg.Now,
		dict:         dict,
		pathInput:    make([]byte, 0, MaxPathBytes),
		uaInput:      make([]byte, 0, MaxUserAgentBytes),
		uaBuf:        make([]byte, 0, maxUALabelBytes),
		routeBuf:     make([]byte, 0, maxRouteBytes),
	}
	w.cursorOff.Store(off)
	if seg > 1 {
		// A crash after cursor advance but before segment removal can leave one stale segment.
		_ = w.spool.Remove(seg - 1)
	}
	return w, nil
}

// Stats returns a snapshot of the worker counters and unconsumed spool bytes.
func (w *Worker) Stats() WorkerStats {
	if w == nil {
		return WorkerStats{}
	}
	lag := w.spool.Bytes() - w.cursorOff.Load()
	if lag < 0 {
		lag = 0
	}
	return WorkerStats{
		Accepted:     w.accepted.Load(),
		RejectedFull: w.spool.RejectedFull(),
		Poison:       w.poison.Load(),
		RowsWritten:  w.rowsWritten.Load(),
		LagBytes:     lag,
	}
}

// Run polls the spool every configured interval and immediately continues while
// batches are full. On context cancellation it finishes and commits the current
// batch before returning.
func (w *Worker) Run(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		full, err := w.RunOnce(context.WithoutCancel(ctx))
		if err != nil && ctx.Err() == nil {
			log.Printf("[ingest] worker pass failed: %v", err)
		}
		if ctx.Err() != nil {
			return
		}
		if err == nil && full {
			continue
		}

		timer := time.NewTimer(w.pollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// RunOnce processes at most one batch of complete spool lines and persists the
// new cursor in the same transaction as the rows. It reports whether the batch
// read the full batch size.
func (w *Worker) RunOnce(ctx context.Context) (bool, error) {
	seg, off, err := loadCursor(ctx, w.metricsDB.RO)
	if err != nil {
		return false, fmt.Errorf("load ingest cursor: %w", err)
	}
	w.cursorOff.Store(off)

	reader, err := w.spool.OpenReader(seg, off)
	if err != nil {
		return false, fmt.Errorf("open spool segment %d: %w", seg, err)
	}
	defer func() {
		if closeErr := reader.Close(); closeErr != nil {
			log.Printf("[ingest] close spool reader segment %d: %v", seg, closeErr)
		}
	}()

	now := w.now()
	rows := make([]reqRawRow, 0, w.batchSize)
	linesRead := 0
	poisonCount := 0
	reachedEOF := false

	for linesRead < w.batchSize {
		line, readErr := reader.ReadLine()
		if errors.Is(readErr, io.EOF) {
			reachedEOF = true
			break
		}
		if readErr != nil {
			return false, fmt.Errorf("read spool line: %w", readErr)
		}
		linesRead++
		row, ok := w.buildRow(line, now)
		if !ok {
			poisonCount++
			continue
		}
		rows = append(rows, row)
	}

	newSeg := seg
	newOff := reader.Offset()
	advanced := false
	if reachedEOF && w.spool.HasNewerSegment(seg) {
		newSeg = w.spool.NextSegment(seg)
		newOff = 0
		advanced = true
	}
	if linesRead == 0 && !advanced {
		return false, nil
	}

	trimDue := w.maxRawRows > 0 && (w.lastTrim.IsZero() || now.Sub(w.lastTrim) >= rawTrimCheckInterval)
	pendingDict := w.dict.Pending()

	err = w.metricsDB.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		if len(pendingDict) > 0 {
			stmt, err := tx.PrepareContext(txCtx, `INSERT INTO req_dict (id, kind, source_id, value) VALUES (?, ?, ?, ?);`)
			if err != nil {
				return fmt.Errorf("prepare req_dict insert: %w", err)
			}
			for _, entry := range pendingDict {
				if _, err := stmt.ExecContext(txCtx, entry.ID, entry.Kind, entry.SourceID, entry.Value); err != nil {
					_ = stmt.Close()
					return fmt.Errorf("insert req_dict %d: %w", entry.ID, err)
				}
			}
			if err := stmt.Close(); err != nil {
				return fmt.Errorf("close req_dict insert: %w", err)
			}
		}

		if len(rows) > 0 {
			stmt, err := tx.PrepareContext(txCtx,
				`INSERT INTO req_raw (ts, source_id, method, route_id, status, duration_ms, ip, ua_id)
				 VALUES (?, ?, ?, ?, ?, ?, ?, ?);`)
			if err != nil {
				return fmt.Errorf("prepare req_raw insert: %w", err)
			}
			for _, row := range rows {
				if _, err := stmt.ExecContext(txCtx,
					row.ts, row.sourceID, row.method, row.routeID, row.status, row.durationMS, row.ip, row.uaID); err != nil {
					_ = stmt.Close()
					return fmt.Errorf("insert req_raw: %w", err)
				}
			}
			if err := stmt.Close(); err != nil {
				return fmt.Errorf("close req_raw insert: %w", err)
			}
		}

		if _, err := tx.ExecContext(txCtx,
			`INSERT INTO ingest_cursor (id, segment, offset) VALUES (1, ?, ?)
			 ON CONFLICT(id) DO UPDATE SET segment = excluded.segment, offset = excluded.offset;`,
			newSeg, newOff); err != nil {
			return fmt.Errorf("update ingest cursor: %w", err)
		}

		if trimDue {
			if err := trimReqRaw(txCtx, tx, w.maxRawRows); err != nil {
				return err
			}
		}

		if w.beforeCommit != nil {
			if err := w.beforeCommit(); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return false, err
	}

	if len(pendingDict) > 0 {
		w.dict.ClearPending()
	}
	if trimDue {
		w.lastTrim = now
	}
	w.accepted.Add(uint64(len(rows)))
	w.rowsWritten.Add(uint64(len(rows)))
	w.poison.Add(uint64(poisonCount))

	if advanced {
		if removeErr := w.spool.Remove(seg); removeErr != nil && !errors.Is(removeErr, ErrSegmentActive) {
			log.Printf("[ingest] remove consumed segment %d: %v", seg, removeErr)
		}
		w.cursorOff.Store(0)
	} else {
		w.cursorOff.Store(newOff)
	}

	return linesRead == w.batchSize, nil
}

func (w *Worker) buildRow(line []byte, now time.Time) (reqRawRow, bool) {
	var rec Record
	if err := json.Unmarshal(line, &rec); err != nil {
		return reqRawRow{}, false
	}
	if err := rec.Validate(now, 0); err != nil {
		return reqRawRow{}, false
	}
	sourceID, err := w.dict.InternSource(rec.Source)
	if err != nil {
		return reqRawRow{}, false
	}
	w.pathInput = append(w.pathInput[:0], rec.Path...)
	route := NormalizeRoute(w.pathInput, w.routeBuf)
	routeID := w.dict.InternRoute(sourceID, route)
	w.uaInput = append(w.uaInput[:0], rec.UserAgent...)
	label, _ := ClassifyUA(w.uaInput, w.uaBuf)
	uaID := w.dict.InternUALabel(label)
	return reqRawRow{
		ts:         rec.TS,
		sourceID:   sourceID,
		method:     MethodCode(rec.Method),
		routeID:    routeID,
		status:     rec.Status,
		durationMS: rec.DurationMS,
		ip:         rec.IP,
		uaID:       uaID,
	}, true
}

func trimReqRaw(ctx context.Context, tx *sql.Tx, maxRows int64) error {
	var count int64
	rows, err := tx.QueryContext(ctx, `SELECT COUNT(*) FROM req_raw;`)
	if err != nil {
		return fmt.Errorf("count req_raw: %w", err)
	}
	if rows.Next() {
		err = rows.Scan(&count)
	} else if rows.Err() == nil {
		err = sql.ErrNoRows
	}
	closeErr := rows.Close()
	if err == nil {
		err = rows.Err()
	}
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return fmt.Errorf("count req_raw: %w", err)
	}
	if count <= maxRows {
		return nil
	}
	excess := count - maxRows
	if excess > maxRawTrimBatch {
		excess = maxRawTrimBatch
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM req_raw WHERE id IN (
			SELECT id FROM req_raw ORDER BY ts ASC, id ASC LIMIT ?
		);`, excess); err != nil {
		return fmt.Errorf("trim req_raw: %w", err)
	}
	return nil
}

func loadCursor(ctx context.Context, db *sql.DB) (int64, int64, error) {
	var seg, off int64
	err := db.QueryRowContext(ctx, `SELECT segment, offset FROM ingest_cursor WHERE id = 1;`).Scan(&seg, &off)
	if errors.Is(err, sql.ErrNoRows) {
		return 1, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	if seg < 1 {
		seg = 1
	}
	if off < 0 {
		off = 0
	}
	return seg, off, nil
}
