package ingest

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/dale-tomson/Tarsier/internal/db"
)

const (
	// KVKeyIngestRolled1h is the config.db kv key storing the last completed hourly bucket start.
	KVKeyIngestRolled1h = "ingest_rolled_1h"
	// KVKeyIngestRolled1d is the config.db kv key storing the last completed daily bucket start.
	KVKeyIngestRolled1d = "ingest_rolled_1d"

	rollupHourSeconds int64 = 3600
	histogramBuckets        = 12
)

// Histogram upper bounds in milliseconds. Index 11 is the +inf overflow bucket.
var histogramUpperBounds = [histogramBuckets]int64{
	5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 0,
}

// DurationBucket returns the 12-bucket histogram index for a duration in milliseconds.
func DurationBucket(ms int64) int {
	for i := 0; i < histogramBuckets-1; i++ {
		if ms <= histogramUpperBounds[i] {
			return i
		}
	}
	return histogramBuckets - 1
}

// EncodeHistogram serializes a histogram as 12 little-endian uint32 values.
func EncodeHistogram(hist [histogramBuckets]uint32) []byte {
	buf := make([]byte, histogramBuckets*4)
	for i, count := range hist {
		binary.LittleEndian.PutUint32(buf[i*4:], count)
	}
	return buf
}

// DecodeHistogram deserializes a 12-bucket histogram blob. Short blobs are zero-padded.
func DecodeHistogram(buf []byte) [histogramBuckets]uint32 {
	var hist [histogramBuckets]uint32
	for i := 0; i < histogramBuckets && (i+1)*4 <= len(buf); i++ {
		hist[i] = binary.LittleEndian.Uint32(buf[i*4:])
	}
	return hist
}

// MergeHistogram returns the element-wise sum of two histograms.
func MergeHistogram(a, b [histogramBuckets]uint32) [histogramBuckets]uint32 {
	var out [histogramBuckets]uint32
	for i := range out {
		out[i] = a[i] + b[i]
	}
	return out
}

// Percentile estimates a quantile from a 12-bucket latency histogram using linear
// interpolation inside the selected bucket. The +inf overflow bucket returns its lower bound.
func Percentile(hist [histogramBuckets]uint32, q float64) float64 {
	var total uint64
	for _, count := range hist {
		total += uint64(count)
	}
	if total == 0 {
		return 0
	}
	if q <= 0 {
		q = 0
	}
	if q > 1 {
		q = 1
	}

	rank := q * float64(total)
	var cum uint64
	for i, count := range hist {
		if count == 0 {
			continue
		}
		next := cum + uint64(count)
		if rank <= float64(next) || i == histogramBuckets-1 {
			lower := 0.0
			if i > 0 {
				lower = float64(histogramUpperBounds[i-1])
			}
			upper := lower
			if i < histogramBuckets-1 {
				upper = float64(histogramUpperBounds[i])
			}
			frac := (rank - float64(cum)) / float64(count)
			if frac < 0 {
				frac = 0
			}
			if frac > 1 {
				frac = 1
			}
			return lower + frac*(upper-lower)
		}
		cum = next
	}
	return 0
}

// RollupEngine aggregates req_raw into req_1h and req_1h into req_1d.
type RollupEngine struct {
	metricsDB *db.Handle
	configDB  *db.Handle
	now       func() time.Time
	loc       *time.Location
	mu        sync.Mutex
}

// NewRollupEngine creates a rollup engine. Progress watermarks are stored in config.db kv.
func NewRollupEngine(metricsDB, configDB *db.Handle, now func() time.Time) *RollupEngine {
	if now == nil {
		now = time.Now
	}
	return &RollupEngine{
		metricsDB: metricsDB,
		configDB:  configDB,
		now:       now,
		loc:       time.UTC,
	}
}

// SetLocation configures the timezone used for daily request buckets.
func (r *RollupEngine) SetLocation(loc *time.Location) {
	if loc != nil {
		r.loc = loc
	}
}

type rollupGroup struct {
	sourceID    int64
	method      int
	routeID     int64
	statusClass int
	uaFamily    int
}

type rollupRow struct {
	group    rollupGroup
	count    int64
	errCount int64
	durSum   int64
	durMin   int64
	durMax   int64
	hist     [histogramBuckets]uint32
}

const aggregateRawHourSQL = `
SELECT source_id, method, route_id, status_class, ua_family,
       COUNT(*),
       SUM(CASE WHEN status >= 400 THEN 1 ELSE 0 END),
       SUM(duration_ms),
       MIN(duration_ms),
       MAX(duration_ms),
       SUM(CASE WHEN duration_ms <= 5 THEN 1 ELSE 0 END),
       SUM(CASE WHEN duration_ms > 5 AND duration_ms <= 10 THEN 1 ELSE 0 END),
       SUM(CASE WHEN duration_ms > 10 AND duration_ms <= 25 THEN 1 ELSE 0 END),
       SUM(CASE WHEN duration_ms > 25 AND duration_ms <= 50 THEN 1 ELSE 0 END),
       SUM(CASE WHEN duration_ms > 50 AND duration_ms <= 100 THEN 1 ELSE 0 END),
       SUM(CASE WHEN duration_ms > 100 AND duration_ms <= 250 THEN 1 ELSE 0 END),
       SUM(CASE WHEN duration_ms > 250 AND duration_ms <= 500 THEN 1 ELSE 0 END),
       SUM(CASE WHEN duration_ms > 500 AND duration_ms <= 1000 THEN 1 ELSE 0 END),
       SUM(CASE WHEN duration_ms > 1000 AND duration_ms <= 2500 THEN 1 ELSE 0 END),
       SUM(CASE WHEN duration_ms > 2500 AND duration_ms <= 5000 THEN 1 ELSE 0 END),
       SUM(CASE WHEN duration_ms > 5000 AND duration_ms <= 10000 THEN 1 ELSE 0 END),
       SUM(CASE WHEN duration_ms > 10000 THEN 1 ELSE 0 END)
FROM (
    SELECT r.source_id AS source_id,
           r.method AS method,
           r.route_id AS route_id,
           r.status / 100 AS status_class,
           CASE
               WHEN d.value LIKE 'bot:%' THEN 4
               WHEN d.value LIKE 'mobile:%' THEN 2
               WHEN d.value LIKE 'browser:%' THEN 1
               WHEN d.value LIKE 'cli:%' THEN 3
               ELSE 5
           END AS ua_family,
           r.status AS status,
           r.duration_ms AS duration_ms
    FROM req_raw r
    LEFT JOIN req_dict d ON d.id = r.ua_id
    WHERE r.ts >= ? AND r.ts < ?
)
GROUP BY source_id, method, route_id, status_class, ua_family;`

const aggregateHourlyDaySQL = `
SELECT source_id, method, route_id, status_class, ua_family,
       count, err_count, dur_sum, dur_min, dur_max, hist
FROM req_1h
WHERE ts >= ? AND ts < ?;`

const insertRollupSQL = `
INSERT INTO %s (
    source_id, method, route_id, status_class, ua_family, ts,
    count, err_count, dur_sum, dur_min, dur_max, hist
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);`

// RunOnce performs a complete hourly then daily rollup catch-up pass.
func (r *RollupEngine) RunOnce(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.rollupHourlyLocked(ctx); err != nil {
		return fmt.Errorf("rollup raw to 1h: %w", err)
	}
	if err := r.rollupDailyLocked(ctx); err != nil {
		return fmt.Errorf("rollup 1h to 1d: %w", err)
	}
	return nil
}

// RollupHourly rolls all closed hours not yet rolled up from req_raw into req_1h.
func (r *RollupEngine) RollupHourly(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.rollupHourlyLocked(ctx)
}

// RollupDaily rolls closed days not yet rolled up from req_1h into req_1d.
func (r *RollupEngine) RollupDaily(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.rollupDailyLocked(ctx)
}

func (r *RollupEngine) rollupHourlyLocked(ctx context.Context) error {
	if r.metricsDB == nil || r.metricsDB.RO == nil {
		return errors.New("rollup: metrics.db is required")
	}
	if r.configDB == nil || r.configDB.RO == nil {
		return errors.New("rollup: config.db is required")
	}

	last, ok, err := readRollupWatermark(ctx, r.configDB, KVKeyIngestRolled1h)
	if err != nil {
		return err
	}

	currentHour := floorHour(r.now().Unix())
	lastClosed := currentHour - rollupHourSeconds
	if lastClosed <= 0 {
		return nil
	}

	var start int64
	if ok && last > 0 {
		start = last + rollupHourSeconds
	} else {
		var minTS sql.NullInt64
		if err := r.metricsDB.RO.QueryRowContext(ctx, `SELECT MIN(ts) FROM req_raw;`).Scan(&minTS); err != nil {
			return fmt.Errorf("query min req_raw ts: %w", err)
		}
		if !minTS.Valid || minTS.Int64 <= 0 {
			return nil
		}
		start = floorHour(minTS.Int64)
	}

	for hour := start; hour <= lastClosed; hour += rollupHourSeconds {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := r.rollupHour(ctx, hour); err != nil {
			return err
		}
		if err := writeRollupWatermark(ctx, r.configDB, KVKeyIngestRolled1h, hour); err != nil {
			return err
		}
	}
	return nil
}

func (r *RollupEngine) rollupHour(ctx context.Context, hourStart int64) error {
	return r.metricsDB.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		rows, err := aggregateRawHour(txCtx, tx, hourStart)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(txCtx, `DELETE FROM req_1h WHERE ts = ?;`, hourStart); err != nil {
			return fmt.Errorf("delete req_1h hour %d: %w", hourStart, err)
		}
		return insertRollupRows(txCtx, tx, "req_1h", hourStart, rows)
	})
}

func aggregateRawHour(ctx context.Context, tx *sql.Tx, hourStart int64) ([]rollupRow, error) {
	rows, err := tx.QueryContext(ctx, aggregateRawHourSQL, hourStart, hourStart+rollupHourSeconds)
	if err != nil {
		return nil, fmt.Errorf("aggregate req_raw hour %d: %w", hourStart, err)
	}
	defer rows.Close()

	var out []rollupRow
	for rows.Next() {
		var row rollupRow
		var b [histogramBuckets]int64
		if err := rows.Scan(
			&row.group.sourceID,
			&row.group.method,
			&row.group.routeID,
			&row.group.statusClass,
			&row.group.uaFamily,
			&row.count,
			&row.errCount,
			&row.durSum,
			&row.durMin,
			&row.durMax,
			&b[0], &b[1], &b[2], &b[3], &b[4], &b[5],
			&b[6], &b[7], &b[8], &b[9], &b[10], &b[11],
		); err != nil {
			return nil, fmt.Errorf("scan req_raw hour %d: %w", hourStart, err)
		}
		for i, v := range b {
			if v < 0 {
				v = 0
			}
			if v > math.MaxUint32 {
				v = math.MaxUint32
			}
			row.hist[i] = uint32(v)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate req_raw hour %d: %w", hourStart, err)
	}
	return out, nil
}

func (r *RollupEngine) rollupDailyLocked(ctx context.Context) error {
	if r.metricsDB == nil || r.metricsDB.RO == nil {
		return errors.New("rollup: metrics.db is required")
	}
	if r.configDB == nil || r.configDB.RO == nil {
		return errors.New("rollup: config.db is required")
	}

	last, ok, err := readRollupWatermark(ctx, r.configDB, KVKeyIngestRolled1d)
	if err != nil {
		return err
	}

	todayStart := dayStartUnix(r.now(), r.loc)
	var start int64
	if ok && last > 0 {
		start = nextDayStartUnix(last, r.loc)
	} else {
		var minTS sql.NullInt64
		if err := r.metricsDB.RO.QueryRowContext(ctx, `SELECT MIN(ts) FROM req_1h;`).Scan(&minTS); err != nil {
			return fmt.Errorf("query min req_1h ts: %w", err)
		}
		if !minTS.Valid || minTS.Int64 <= 0 {
			return nil
		}
		start = dayStartUnix(time.Unix(minTS.Int64, 0), r.loc)
	}

	for day := start; day < todayStart; {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		next := nextDayStartUnix(day, r.loc)
		if next <= day {
			return fmt.Errorf("rollup: day boundary did not advance from %d", day)
		}
		if err := r.rollupDay(ctx, day, next); err != nil {
			return err
		}
		if err := writeRollupWatermark(ctx, r.configDB, KVKeyIngestRolled1d, day); err != nil {
			return err
		}
		day = next
	}
	return nil
}

func (r *RollupEngine) rollupDay(ctx context.Context, dayStart, dayEnd int64) error {
	return r.metricsDB.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		rows, err := aggregateHourlyDay(txCtx, tx, dayStart, dayEnd)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(txCtx, `DELETE FROM req_1d WHERE ts = ?;`, dayStart); err != nil {
			return fmt.Errorf("delete req_1d day %d: %w", dayStart, err)
		}
		return insertRollupRows(txCtx, tx, "req_1d", dayStart, rows)
	})
}

func aggregateHourlyDay(ctx context.Context, tx *sql.Tx, dayStart, dayEnd int64) ([]rollupRow, error) {
	rows, err := tx.QueryContext(ctx, aggregateHourlyDaySQL, dayStart, dayEnd)
	if err != nil {
		return nil, fmt.Errorf("aggregate req_1h day %d: %w", dayStart, err)
	}
	defer rows.Close()

	byGroup := make(map[rollupGroup]rollupRow)
	for rows.Next() {
		var row rollupRow
		var histBuf []byte
		if err := rows.Scan(
			&row.group.sourceID,
			&row.group.method,
			&row.group.routeID,
			&row.group.statusClass,
			&row.group.uaFamily,
			&row.count,
			&row.errCount,
			&row.durSum,
			&row.durMin,
			&row.durMax,
			&histBuf,
		); err != nil {
			return nil, fmt.Errorf("scan req_1h day %d: %w", dayStart, err)
		}
		row.hist = DecodeHistogram(histBuf)
		if existing, found := byGroup[row.group]; found {
			existing.count += row.count
			existing.errCount += row.errCount
			existing.durSum += row.durSum
			if row.durMin < existing.durMin {
				existing.durMin = row.durMin
			}
			if row.durMax > existing.durMax {
				existing.durMax = row.durMax
			}
			existing.hist = MergeHistogram(existing.hist, row.hist)
			byGroup[row.group] = existing
		} else {
			byGroup[row.group] = row
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate req_1h day %d: %w", dayStart, err)
	}

	out := make([]rollupRow, 0, len(byGroup))
	for _, row := range byGroup {
		out = append(out, row)
	}
	return out, nil
}

func insertRollupRows(ctx context.Context, tx *sql.Tx, table string, bucketTS int64, rows []rollupRow) error {
	if len(rows) == 0 {
		return nil
	}
	stmt, err := tx.PrepareContext(ctx, fmt.Sprintf(insertRollupSQL, table))
	if err != nil {
		return fmt.Errorf("prepare insert %s: %w", table, err)
	}
	defer stmt.Close()

	for _, row := range rows {
		if _, err := stmt.ExecContext(ctx,
			row.group.sourceID,
			row.group.method,
			row.group.routeID,
			row.group.statusClass,
			row.group.uaFamily,
			bucketTS,
			row.count,
			row.errCount,
			row.durSum,
			row.durMin,
			row.durMax,
			EncodeHistogram(row.hist),
		); err != nil {
			return fmt.Errorf("insert %s bucket %d: %w", table, bucketTS, err)
		}
	}
	return nil
}

func floorHour(ts int64) int64 {
	if ts < 0 {
		return (ts - rollupHourSeconds + 1) / rollupHourSeconds * rollupHourSeconds
	}
	return (ts / rollupHourSeconds) * rollupHourSeconds
}

func dayStartUnix(t time.Time, loc *time.Location) int64 {
	local := t.In(loc)
	y, m, d := local.Date()
	return time.Date(y, m, d, 0, 0, 0, 0, loc).Unix()
}

func nextDayStartUnix(dayStart int64, loc *time.Location) int64 {
	local := time.Unix(dayStart, 0).In(loc)
	y, m, d := local.Date()
	return time.Date(y, m, d+1, 0, 0, 0, 0, loc).Unix()
}

func readRollupWatermark(ctx context.Context, handle *db.Handle, key string) (int64, bool, error) {
	var raw string
	err := handle.RO.QueryRowContext(ctx, `SELECT value FROM kv WHERE key = ?;`, key).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("read kv %s: %w", key, err)
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, false, fmt.Errorf("parse kv %s value %q: %w", key, raw, err)
	}
	return value, true, nil
}

func writeRollupWatermark(ctx context.Context, handle *db.Handle, key string, value int64) error {
	return handle.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(txCtx,
			`INSERT INTO kv (key, value) VALUES (?, ?)
			 ON CONFLICT(key) DO UPDATE SET value = excluded.value;`,
			key, strconv.FormatInt(value, 10))
		if err != nil {
			return fmt.Errorf("write kv %s: %w", key, err)
		}
		return nil
	})
}

// Start runs an initial catch-up pass, then raw-to-hourly every 5 minutes and
// hourly-to-daily every hour.
func (r *RollupEngine) Start(ctx context.Context) {
	if err := r.RunOnce(ctx); err != nil && ctx.Err() == nil {
		log.Printf("[ingest] rollup initial pass failed: %v", err)
	}

	hourlyTick := time.NewTicker(5 * time.Minute)
	defer hourlyTick.Stop()
	dailyTick := time.NewTicker(time.Hour)
	defer dailyTick.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-hourlyTick.C:
			if err := r.RollupHourly(ctx); err != nil && ctx.Err() == nil {
				log.Printf("[ingest] hourly rollup failed: %v", err)
			}
		case <-dailyTick.C:
			if err := r.RollupDaily(ctx); err != nil && ctx.Err() == nil {
				log.Printf("[ingest] daily rollup failed: %v", err)
			}
		}
	}
}
