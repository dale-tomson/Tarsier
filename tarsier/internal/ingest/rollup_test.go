package ingest

import (
	"context"
	"database/sql"
	"math"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/cleanup"
	"github.com/dale-tomson/Tarsier/internal/config"
	"github.com/dale-tomson/Tarsier/internal/db"
)

type rollupEnv struct {
	t     *testing.T
	store *db.Store
	now   time.Time
	loc   *time.Location
	eng   *RollupEngine
}

func newRollupEnv(t *testing.T, now time.Time, loc *time.Location) *rollupEnv {
	t.Helper()
	store, err := db.Open(context.Background(), t.TempDir())
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("store.Close: %v", err)
		}
	})
	if loc == nil {
		loc = time.UTC
	}
	env := &rollupEnv{t: t, store: store, now: now, loc: loc}
	env.eng = NewRollupEngine(store.Metrics, store.Config, func() time.Time { return env.now })
	env.eng.SetLocation(loc)
	env.seedDict()
	return env
}

func (e *rollupEnv) seedDict() {
	e.t.Helper()
	err := e.store.Metrics.ExecWrite(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO req_dict (id, kind, source_id, value) VALUES
			(1, 1, 0, 'checkout'),
			(2, 2, 1, '/a'),
			(3, 3, 0, 'browser:chrome:120');
		`)
		return err
	})
	if err != nil {
		e.t.Fatalf("seed req_dict: %v", err)
	}
}

type rawReqSeed struct {
	ts       int64
	sourceID int64
	method   int
	routeID  int64
	status   int
	duration int64
	uaID     int64
}

func (e *rollupEnv) seedRaw(rows ...rawReqSeed) {
	e.t.Helper()
	err := e.store.Metrics.ExecWrite(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
		stmt, err := tx.PrepareContext(ctx, `
			INSERT INTO req_raw (ts, source_id, method, route_id, status, duration_ms, ip, ua_id)
			VALUES (?, ?, ?, ?, ?, ?, '', ?);`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, row := range rows {
			if _, err := stmt.ExecContext(ctx,
				row.ts, row.sourceID, row.method, row.routeID, row.status, row.duration, row.uaID); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		e.t.Fatalf("seed req_raw: %v", err)
	}
}

func insertSummaryRow(t *testing.T, handle *db.Handle, table string, ts int64, count, errCount, durSum, durMin, durMax int64, hist [12]uint32) {
	t.Helper()
	err := handle.ExecWrite(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
		cols := `source_id, method, route_id, status_class, ua_family, ts, count, err_count, dur_sum, dur_min, dur_max, hist`
		if table == "req_1d" {
			cols = `source_id, method, route_id, status_class, ua_family, ts, count, err_count, dur_sum, dur_min, dur_max, hist`
		}
		_, err := tx.ExecContext(ctx,
			`INSERT INTO `+table+` (`+cols+`) VALUES (1, 1, 2, 2, 1, ?, ?, ?, ?, ?, ?, ?);`,
			ts, count, errCount, durSum, durMin, durMax, EncodeHistogram(hist))
		return err
	})
	if err != nil {
		t.Fatalf("insert %s ts=%d: %v", table, ts, err)
	}
}

func queryKV(t *testing.T, handle *db.Handle, key string) (string, bool) {
	t.Helper()
	var value string
	err := handle.RO.QueryRowContext(context.Background(), `SELECT value FROM kv WHERE key = ?;`, key).Scan(&value)
	if err == sql.ErrNoRows {
		return "", false
	}
	if err != nil {
		t.Fatalf("query kv %s: %v", key, err)
	}
	return value, true
}

type summaryRow struct {
	sourceID, method, routeID, statusClass, uaFamily int64
	ts                                               int64
	count, errCount, durSum, durMin, durMax          int64
	hist                                             [12]uint32
}

func querySummaryRows(t *testing.T, handle *db.Handle, table string) []summaryRow {
	t.Helper()
	rows, err := handle.RO.QueryContext(context.Background(),
		`SELECT source_id, method, route_id, status_class, ua_family, ts, count, err_count, dur_sum, dur_min, dur_max, hist
		 FROM `+table+` ORDER BY source_id, method, route_id, status_class, ua_family, ts;`)
	if err != nil {
		t.Fatalf("query %s: %v", table, err)
	}
	defer rows.Close()
	var out []summaryRow
	for rows.Next() {
		var row summaryRow
		var hist []byte
		if err := rows.Scan(&row.sourceID, &row.method, &row.routeID, &row.statusClass, &row.uaFamily,
			&row.ts, &row.count, &row.errCount, &row.durSum, &row.durMin, &row.durMax, &hist); err != nil {
			t.Fatalf("scan %s: %v", table, err)
		}
		row.hist = DecodeHistogram(hist)
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate %s: %v", table, err)
	}
	return out
}

func TestRollup_HourBoundary(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 30, 12, 5, 0, 0, time.UTC)
	env := newRollupEnv(t, now, time.UTC)
	hour10 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC).Unix()
	hour11 := time.Date(2026, 12, 30, 11, 0, 0, 0, time.UTC).Unix()
	env.seedRaw(
		rawReqSeed{ts: hour10 + 3599, sourceID: 1, method: MethodGet, routeID: 2, status: 200, duration: 3, uaID: 3},
		rawReqSeed{ts: hour11, sourceID: 1, method: MethodGet, routeID: 2, status: 503, duration: 12, uaID: 3},
		rawReqSeed{ts: hour11 + 3599, sourceID: 1, method: MethodGet, routeID: 2, status: 201, duration: 7, uaID: 3},
		rawReqSeed{ts: hour11 + 3600, sourceID: 1, method: MethodGet, routeID: 2, status: 200, duration: 1, uaID: 3},
	)

	if err := env.eng.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}

	rows := querySummaryRows(t, env.store.Metrics, "req_1h")
	if len(rows) != 3 {
		t.Fatalf("req_1h rows = %d, want 3: %+v", len(rows), rows)
	}
	byTSStatus := map[int64]map[int64]summaryRow{}
	for _, row := range rows {
		if byTSStatus[row.ts] == nil {
			byTSStatus[row.ts] = map[int64]summaryRow{}
		}
		byTSStatus[row.ts][row.statusClass] = row
	}
	if _, ok := byTSStatus[hour11+3600]; ok {
		t.Fatalf("open hour 12 was rolled up")
	}
	r10 := byTSStatus[hour10][2]
	if r10.count != 1 || r10.errCount != 0 || r10.durSum != 3 || r10.durMin != 3 || r10.durMax != 3 || r10.hist[0] != 1 {
		t.Fatalf("hour10 row = %+v", r10)
	}
	r11Err := byTSStatus[hour11][5]
	if r11Err.count != 1 || r11Err.errCount != 1 || r11Err.durSum != 12 || r11Err.hist[2] != 1 {
		t.Fatalf("hour11 error row = %+v", r11Err)
	}
	r11OK := byTSStatus[hour11][2]
	if r11OK.count != 1 || r11OK.errCount != 0 || r11OK.durSum != 7 || r11OK.hist[1] != 1 {
		t.Fatalf("hour11 ok row = %+v", r11OK)
	}
	if got, ok := queryKV(t, env.store.Config, KVKeyIngestRolled1h); !ok || got != strconv.FormatInt(hour11, 10) {
		t.Fatalf("rolled_1h watermark = %q ok=%v, want %d", got, ok, hour11)
	}
	if rows1d := querySummaryRows(t, env.store.Metrics, "req_1d"); len(rows1d) != 0 {
		t.Fatalf("current day should not be rolled up, got %+v", rows1d)
	}
}

func TestRollup_DayBoundaryTimezoneDST(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("LoadLocation: %v", err)
	}
	cases := []struct {
		name       string
		loc        *time.Location
		dayStart   time.Time
		daySeconds int64
	}{
		{
			name:       "fall-back 25h",
			loc:        ny,
			dayStart:   time.Date(2026, 11, 1, 0, 0, 0, 0, ny),
			daySeconds: 25 * 3600,
		},
		{
			name:       "spring-forward 23h",
			loc:        ny,
			dayStart:   time.Date(2026, 3, 8, 0, 0, 0, 0, ny),
			daySeconds: 23 * 3600,
		},
		{
			name:       "fixed UTC+5:30",
			loc:        time.FixedZone("UTC+5:30", 5*3600+30*60),
			dayStart:   time.Date(2026, 11, 1, 0, 0, 0, 0, time.FixedZone("UTC+5:30", 5*3600+30*60)),
			daySeconds: 24 * 3600,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dayStart := tc.dayStart.Unix()
			dayEnd := nextDayStartUnix(dayStart, tc.loc)
			if dayEnd-dayStart != tc.daySeconds {
				t.Fatalf("day duration = %d, want %d", dayEnd-dayStart, tc.daySeconds)
			}
			now := time.Unix(dayEnd, 0).In(tc.loc).Add(30 * time.Minute)
			env := newRollupEnv(t, now, tc.loc)

			// Three hourly rows inside the local day and one belonging to the next day.
			insertSummaryRow(t, env.store.Metrics, "req_1h", dayStart, 1, 0, 5, 5, 5, [12]uint32{1})
			insertSummaryRow(t, env.store.Metrics, "req_1h", dayStart+3600, 2, 1, 30, 10, 20, [12]uint32{0, 1, 1})
			insertSummaryRow(t, env.store.Metrics, "req_1h", dayEnd-3600, 3, 0, 90, 20, 40, [12]uint32{0, 2, 1})
			insertSummaryRow(t, env.store.Metrics, "req_1h", dayEnd, 100, 0, 100, 1, 1, [12]uint32{100})

			if err := env.eng.RollupDaily(ctx); err != nil {
				t.Fatalf("RollupDaily: %v", err)
			}
			rows := querySummaryRows(t, env.store.Metrics, "req_1d")
			if len(rows) != 1 {
				t.Fatalf("req_1d rows = %d, want 1: %+v", len(rows), rows)
			}
			row := rows[0]
			if row.ts != dayStart {
				t.Fatalf("req_1d ts = %d, want local day start %d", row.ts, dayStart)
			}
			if row.count != 6 || row.errCount != 1 || row.durSum != 125 || row.durMin != 5 || row.durMax != 40 {
				t.Fatalf("req_1d aggregates = %+v, want count=6 err=1 sum=125 min=5 max=40", row)
			}
			if row.hist != ([12]uint32{1, 3, 2}) {
				t.Fatalf("req_1d hist = %v, want [1 3 2 0 ...]", row.hist[:3])
			}
			if got, ok := queryKV(t, env.store.Config, KVKeyIngestRolled1d); !ok || got != strconv.FormatInt(dayStart, 10) {
				t.Fatalf("rolled_1d watermark = %q ok=%v, want %d", got, ok, dayStart)
			}
		})
	}
}

func TestRollup_TwiceIsIdempotent(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 30, 1, 5, 0, 0, time.UTC)
	env := newRollupEnv(t, now, time.UTC)
	base := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC).Unix()
	env.seedRaw(
		rawReqSeed{ts: base + 10, sourceID: 1, method: MethodGet, routeID: 2, status: 200, duration: 3, uaID: 3},
		rawReqSeed{ts: base + 3600 + 20, sourceID: 1, method: MethodGet, routeID: 2, status: 500, duration: 120, uaID: 3},
		rawReqSeed{ts: base + 7200 + 30, sourceID: 1, method: MethodPost, routeID: 2, status: 200, duration: 30, uaID: 3},
	)

	if err := env.eng.RunOnce(ctx); err != nil {
		t.Fatalf("first RunOnce: %v", err)
	}
	first1h := querySummaryRows(t, env.store.Metrics, "req_1h")
	first1d := querySummaryRows(t, env.store.Metrics, "req_1d")
	if len(first1h) != 3 || len(first1d) != 3 {
		t.Fatalf("first pass rows 1h=%d 1d=%d, want 3 and 3", len(first1h), len(first1d))
	}

	if err := env.store.Config.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(txCtx, `DELETE FROM kv WHERE key IN (?, ?);`, KVKeyIngestRolled1h, KVKeyIngestRolled1d)
		return err
	}); err != nil {
		t.Fatalf("reset watermarks: %v", err)
	}
	if err := env.eng.RunOnce(ctx); err != nil {
		t.Fatalf("second RunOnce: %v", err)
	}
	second1h := querySummaryRows(t, env.store.Metrics, "req_1h")
	second1d := querySummaryRows(t, env.store.Metrics, "req_1d")
	if !reflect.DeepEqual(first1h, second1h) {
		t.Fatalf("req_1h changed after rerun:\nfirst=%+v\nsecond=%+v", first1h, second1h)
	}
	if !reflect.DeepEqual(first1d, second1d) {
		t.Fatalf("req_1d changed after rerun:\nfirst=%+v\nsecond=%+v", first1d, second1d)
	}
}

func TestHistogramBucketsMergeAndDirectComputation(t *testing.T) {
	bucketCases := []struct {
		ms   int64
		want int
	}{
		{0, 0}, {5, 0}, {6, 1}, {10, 1}, {11, 2}, {25, 2}, {26, 3}, {50, 3}, {51, 4},
		{100, 4}, {101, 5}, {250, 5}, {251, 6}, {500, 6}, {501, 7}, {1000, 7},
		{1001, 8}, {2500, 8}, {2501, 9}, {5000, 9}, {5001, 10}, {10000, 10}, {10001, 11},
	}
	for _, tc := range bucketCases {
		if got := DurationBucket(tc.ms); got != tc.want {
			t.Errorf("DurationBucket(%d) = %d, want %d", tc.ms, got, tc.want)
		}
	}

	durationsA := []int64{1, 3, 5, 7, 12, 30, 120, 600}
	durationsB := []int64{2, 9, 25, 50, 101, 2500, 10000, 20000}
	var direct, a, b [12]uint32
	for _, ms := range durationsA {
		a[DurationBucket(ms)]++
		direct[DurationBucket(ms)]++
	}
	for _, ms := range durationsB {
		b[DurationBucket(ms)]++
		direct[DurationBucket(ms)]++
	}
	if merged := MergeHistogram(a, b); merged != direct {
		t.Fatalf("MergeHistogram = %v, want direct %v", merged, direct)
	}
	if roundTrip := DecodeHistogram(EncodeHistogram(direct)); roundTrip != direct {
		t.Fatalf("histogram round trip = %v, want %v", roundTrip, direct)
	}

	// Integration: two hourly rows in one local day merge into the same req_1d histogram.
	ctx := context.Background()
	now := time.Date(2026, 12, 30, 2, 0, 0, 0, time.UTC)
	env := newRollupEnv(t, now, time.UTC)
	base := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC).Unix()
	seeds := make([]rawReqSeed, 0, len(durationsA)+len(durationsB))
	for i, ms := range durationsA {
		seeds = append(seeds, rawReqSeed{ts: base + int64(i), sourceID: 1, method: MethodGet, routeID: 2, status: 200, duration: ms, uaID: 3})
	}
	for i, ms := range durationsB {
		status := 200
		if i%2 == 0 {
			status = 502
		}
		seeds = append(seeds, rawReqSeed{ts: base + 3600 + int64(i), sourceID: 1, method: MethodGet, routeID: 2, status: status, duration: ms, uaID: 3})
	}
	env.seedRaw(seeds...)
	if err := env.eng.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	rows := querySummaryRows(t, env.store.Metrics, "req_1d")
	if len(rows) != 2 {
		t.Fatalf("req_1d rows = %d, want 2 (one per status class)", len(rows))
	}
	var totalCount, totalErr, totalDur, minDur, maxDur int64
	var totalHist [12]uint32
	minDur = math.MaxInt64
	for _, row := range rows {
		totalCount += row.count
		totalErr += row.errCount
		totalDur += row.durSum
		if row.durMin < minDur {
			minDur = row.durMin
		}
		if row.durMax > maxDur {
			maxDur = row.durMax
		}
		totalHist = MergeHistogram(totalHist, row.hist)
	}
	all := append(append([]int64{}, durationsA...), durationsB...)
	var wantSum, wantMin, wantMax int64
	wantMin = math.MaxInt64
	for _, ms := range all {
		wantSum += ms
		if ms < wantMin {
			wantMin = ms
		}
		if ms > wantMax {
			wantMax = ms
		}
	}
	wantErr := int64((len(durationsB) + 1) / 2)
	if totalCount != int64(len(all)) || totalErr != wantErr || totalDur != wantSum || minDur != wantMin || maxDur != wantMax {
		t.Fatalf("daily totals count=%d err=%d sum=%d min=%d max=%d", totalCount, totalErr, totalDur, minDur, maxDur)
	}
	if totalHist != direct {
		t.Fatalf("daily merged hist = %v, want direct %v", totalHist, direct)
	}
}

func TestPercentileTable(t *testing.T) {
	cases := []struct {
		name string
		hist [12]uint32
		q    float64
		want float64
	}{
		{name: "empty", hist: [12]uint32{}, q: 0.5, want: 0},
		{name: "single bucket median", hist: [12]uint32{10}, q: 0.5, want: 2.5},
		{name: "single bucket p90", hist: [12]uint32{10}, q: 0.9, want: 4.5},
		{name: "single bucket max", hist: [12]uint32{10}, q: 1, want: 5},
		{name: "bucket boundary", hist: [12]uint32{5, 5}, q: 0.5, want: 5},
		{name: "second bucket p75", hist: [12]uint32{5, 5}, q: 0.75, want: 7.5},
		{name: "second bucket max", hist: [12]uint32{1, 1}, q: 1, want: 10},
		{name: "skipped buckets", hist: [12]uint32{1, 0, 0, 0, 1}, q: 0.75, want: 75},
		{name: "only later bucket zero quantile", hist: [12]uint32{0, 10}, q: 0, want: 5},
		{name: "clamp high", hist: [12]uint32{2}, q: 2, want: 5},
		{name: "overflow", hist: [12]uint32{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2}, q: 0.5, want: 10000},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Percentile(tc.hist, tc.q); math.Abs(got-tc.want) > 1e-9 {
				t.Fatalf("Percentile(%v, %v) = %v, want %v", tc.hist, tc.q, got, tc.want)
			}
		})
	}
}

func TestRetentionRawWatermarkAndTierPruning(t *testing.T) {
	ctx := context.Background()
	store, err := db.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	hour10 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC).Unix()
	if err := store.Config.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(txCtx, `INSERT INTO kv (key, value) VALUES (?, ?);`,
			KVKeyIngestRolled1h, strconv.FormatInt(hour10, 10))
		return err
	}); err != nil {
		t.Fatalf("seed watermark: %v", err)
	}
	if err := store.Metrics.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(txCtx, `
			INSERT INTO req_dict (id, kind, source_id, value) VALUES
			(1, 1, 0, 'checkout'),
			(2, 2, 1, '/keep'),
			(3, 3, 0, 'browser:chrome:120'),
			(4, 1, 0, 'unused'),
			(5, 2, 1, '/old-only');
		`); err != nil {
			return err
		}
		stmt, err := tx.PrepareContext(txCtx, `
			INSERT INTO req_raw (ts, source_id, method, route_id, status, duration_ms, ip, ua_id)
			VALUES (?, 1, 1, ?, 200, 1, '', 3);`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, ts := range []int64{hour10 + 60, hour10 + 120, hour10 + 180} {
			if _, err := stmt.ExecContext(txCtx, ts, 2); err != nil {
				return err
			}
		}
		if _, err := stmt.ExecContext(txCtx, hour10+240, 5); err != nil {
			return err
		}
		// Rows at/after the completed rollup boundary are in the unrolled window.
		if _, err := stmt.ExecContext(txCtx, hour10+3600, 2); err != nil {
			return err
		}
		if _, err := stmt.ExecContext(txCtx, hour10+5400, 2); err != nil {
			return err
		}
		if _, err := tx.ExecContext(txCtx, `
			INSERT INTO req_1h (source_id, method, route_id, status_class, ua_family, ts, count, err_count, dur_sum, dur_min, dur_max, hist) VALUES
			(1, 1, 2, 2, 1, ?, 1, 0, 1, 1, 1, ?),
			(1, 1, 2, 2, 1, ?, 1, 0, 1, 1, 1, ?);
		`, 50, EncodeHistogram([12]uint32{1}), 200, EncodeHistogram([12]uint32{1})); err != nil {
			return err
		}
		if _, err := tx.ExecContext(txCtx, `
			INSERT INTO req_1d (source_id, method, route_id, status_class, ua_family, ts, count, err_count, dur_sum, dur_min, dur_max, hist) VALUES
			(1, 1, 2, 2, 1, ?, 1, 0, 1, 1, 1, ?),
			(1, 1, 2, 2, 1, ?, 1, 0, 1, 1, 1, ?);
		`, 50, EncodeHistogram([12]uint32{1}), 200, EncodeHistogram([12]uint32{1})); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("seed metrics: %v", err)
	}

	plan := cleanup.RetentionPlan{
		RequestRawCutoffTS: hour10 + 5400, // clamped to hour10 + 3600 by watermark
		Request1hCutoffTS:  100,
		Request1dCutoffTS:  100,
	}
	executor := cleanup.NewRetentionExecutor(t.TempDir(), store.Metrics, store.Config, 2, time.Millisecond)
	sleeps := 0
	executor.SetSleeper(func(ctx context.Context, _ time.Duration) error {
		sleeps++
		return ctx.Err()
	})

	deleted, err := executor.PruneMetrics(ctx, plan)
	if err != nil {
		t.Fatalf("PruneMetrics: %v", err)
	}
	if deleted != 8 {
		// 4 old raw + 1 old 1h + 1 old 1d + 2 unused dict entries.
		t.Fatalf("pruned = %d, want 8", deleted)
	}
	if sleeps == 0 {
		t.Fatalf("expected chunked pruning to yield between batches")
	}

	var rawCount, rawMinTS, rawMaxTS int64
	if err := store.Metrics.RO.QueryRowContext(ctx,
		`SELECT COUNT(*), MIN(ts), MAX(ts) FROM req_raw;`).Scan(&rawCount, &rawMinTS, &rawMaxTS); err != nil {
		t.Fatal(err)
	}
	if rawCount != 2 || rawMinTS != hour10+3600 || rawMaxTS != hour10+5400 {
		t.Fatalf("remaining req_raw = count %d min %d max %d", rawCount, rawMinTS, rawMaxTS)
	}
	for _, table := range []string{"req_1h", "req_1d"} {
		var count int64
		var minTS int64
		if err := store.Metrics.RO.QueryRowContext(ctx, `SELECT COUNT(*), MIN(ts) FROM `+table+`;`).Scan(&count, &minTS); err != nil {
			t.Fatal(err)
		}
		if count != 1 || minTS != 200 {
			t.Fatalf("remaining %s = count %d min %d, want 1 row at 200", table, count, minTS)
		}
	}
	var dictCount int64
	if err := store.Metrics.RO.QueryRowContext(ctx, `SELECT COUNT(*) FROM req_dict;`).Scan(&dictCount); err != nil {
		t.Fatal(err)
	}
	if dictCount != 3 {
		t.Fatalf("remaining req_dict rows = %d, want 3", dictCount)
	}
	var unused int64
	if err := store.Metrics.RO.QueryRowContext(ctx, `SELECT COUNT(*) FROM req_dict WHERE id IN (4, 5);`).Scan(&unused); err != nil {
		t.Fatal(err)
	}
	if unused != 0 {
		t.Fatalf("unused req_dict entries remained: %d", unused)
	}

	// Without a rollup watermark raw retention must not delete anything.
	store2, err := db.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("db.Open second: %v", err)
	}
	defer func() { _ = store2.Close() }()
	if err := store2.Metrics.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(txCtx, `INSERT INTO req_raw (ts, source_id, method, route_id, status, duration_ms, ip, ua_id)
			VALUES (1, 1, 1, 1, 200, 1, '', 1);`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	exec2 := cleanup.NewRetentionExecutor(t.TempDir(), store2.Metrics, store2.Config, 2, time.Millisecond)
	if _, err := exec2.PruneRequestTiers(ctx, cleanup.RetentionPlan{RequestRawCutoffTS: 100}); err != nil {
		t.Fatalf("PruneRequestTiers without watermark: %v", err)
	}
	var survived int64
	if err := store2.Metrics.RO.QueryRowContext(ctx, `SELECT COUNT(*) FROM req_raw;`).Scan(&survived); err != nil {
		t.Fatal(err)
	}
	if survived != 1 {
		t.Fatalf("raw row deleted without rollup watermark: %d survived", survived)
	}
}

func TestRetentionReportDryRunRequestTierCounts(t *testing.T) {
	ctx := context.Background()
	store, err := db.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	hour10 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC).Unix()
	if err := store.Config.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(txCtx, `INSERT INTO kv (key, value) VALUES (?, ?);`,
			KVKeyIngestRolled1h, strconv.FormatInt(hour10, 10))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Metrics.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(txCtx, `
			INSERT INTO req_raw (ts, source_id, method, route_id, status, duration_ms, ip, ua_id) VALUES
			(?, 1, 1, 1, 200, 1, '', 1), (?, 1, 1, 1, 200, 1, '', 1), (?, 1, 1, 1, 200, 1, '', 1);
		`, hour10+10, hour10+20, hour10+3600); err != nil {
			return err
		}
		if _, err := tx.ExecContext(txCtx, `
			INSERT INTO req_1h (source_id, method, route_id, status_class, ua_family, ts, count, err_count, dur_sum, dur_min, dur_max, hist) VALUES
			(1, 1, 1, 2, 1, 10, 1, 0, 1, 1, 1, ?), (1, 1, 1, 2, 1, 20, 1, 0, 1, 1, 1, ?);
		`, EncodeHistogram([12]uint32{1}), EncodeHistogram([12]uint32{1})); err != nil {
			return err
		}
		if _, err := tx.ExecContext(txCtx, `
			INSERT INTO req_1d (source_id, method, route_id, status_class, ua_family, ts, count, err_count, dur_sum, dur_min, dur_max, hist) VALUES
			(1, 1, 1, 2, 1, 10, 1, 0, 1, 1, 1, ?);
		`, EncodeHistogram([12]uint32{1})); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	builder, err := cleanup.NewReportBuilder(cleanup.ReportBuilderConfig{
		DataDir:   t.TempDir(),
		MetricsRO: store.Metrics.RO,
		ConfigRO:  store.Config.RO,
	})
	if err != nil {
		t.Fatal(err)
	}
	plan := cleanup.RetentionPlan{
		GeneratedAt:        time.Now().UTC(),
		DryRun:             true,
		EventsCutoffTS:     0,
		RequestRawCutoffTS: hour10 + 7200,
		Request1hCutoffTS:  100,
		Request1dCutoffTS:  100,
	}
	report, err := builder.Build(ctx, plan)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if report.RequestRawRows != 2 || report.Request1hRows != 2 || report.Request1dRows != 1 {
		t.Fatalf("report request rows raw=%d 1h=%d 1d=%d, want 2/2/1",
			report.RequestRawRows, report.Request1hRows, report.Request1dRows)
	}
	engine, err := cleanup.NewTemplateEngine("", "")
	if err != nil {
		t.Fatal(err)
	}
	text, _, err := engine.RenderText(report, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(text), "REQUEST TIER PURGE") {
		t.Fatalf("text report missing request tier section: %s", text)
	}
	html, _, err := engine.RenderHTML(report, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(html), "Request Tier Purge") {
		t.Fatalf("html report missing request tier section")
	}
}

func TestCleanupManagerComputesRequestRetentionCutoffs(t *testing.T) {
	tmp := t.TempDir()
	cfg := config.NewDefaultConfig()
	cfg.Storage.Path = tmp
	cfg.Ingest.Retention.Raw = "2h"
	cfg.Ingest.Retention.Hourly = "48h"
	cfg.Ingest.Retention.Daily = "90d"
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

	mgr, err := cleanup.NewCleanupManager(cleanup.CleanupManagerConfig{Config: cfg})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := mgr.ComputeRetentionPlan(now, true)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Request1hCutoffTS != now.Add(-48*time.Hour).Unix() {
		t.Fatalf("1h cutoff = %d, want %d", plan.Request1hCutoffTS, now.Add(-48*time.Hour).Unix())
	}
	if plan.Request1dCutoffTS != now.Add(-90*24*time.Hour).Unix() {
		t.Fatalf("1d cutoff = %d, want %d", plan.Request1dCutoffTS, now.Add(-90*24*time.Hour).Unix())
	}
	if plan.RequestRawCutoffTS != 0 {
		t.Fatalf("raw cutoff without watermark = %d, want 0", plan.RequestRawCutoffTS)
	}
}

func TestRollup_LargeHourMemoryBounded(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 30, 12, 5, 0, 0, time.UTC)
	env := newRollupEnv(t, now, time.UTC)
	hourStart := time.Date(2026, 12, 30, 11, 0, 0, 0, time.UTC).Unix()

	// Add enough dictionary routes to create many groups in the aggregate.
	const routeGroups = 20
	if err := env.store.Metrics.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		stmt, err := tx.PrepareContext(txCtx, `INSERT INTO req_dict (id, kind, source_id, value) VALUES (?, 2, 1, ?);`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for i := 0; i < routeGroups; i++ {
			if _, err := stmt.ExecContext(txCtx, 10+i, "/route-"+strconv.Itoa(i)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed routes: %v", err)
	}

	const totalRows = 500_000
	if err := env.store.Metrics.ExecWrite(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		stmt, err := tx.PrepareContext(txCtx, `
			INSERT INTO req_raw (ts, source_id, method, route_id, status, duration_ms, ip, ua_id)
			VALUES (?, 1, ?, ?, ?, ?, '', 3);`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for i := 0; i < totalRows; i++ {
			ts := hourStart + int64(i%3600)
			method := 1 + (i % 7)
			routeID := int64(10 + i%routeGroups)
			status := 200 + (i%4)*100
			duration := int64(i % 1000)
			if _, err := stmt.ExecContext(txCtx, ts, method, routeID, status, duration); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("seed 500k req_raw: %v", err)
	}

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	stopSampling := make(chan struct{})
	peakCh := make(chan uint64, 1)
	go func() {
		var peak uint64
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopSampling:
				peakCh <- peak
				return
			case <-ticker.C:
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				if m.HeapAlloc > peak {
					peak = m.HeapAlloc
				}
			}
		}
	}()

	if err := env.eng.RollupHourly(ctx); err != nil {
		close(stopSampling)
		t.Fatalf("RollupHourly: %v", err)
	}
	close(stopSampling)
	peakHeap := <-peakCh
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	var peakDelta uint64
	if peakHeap > before.HeapAlloc {
		peakDelta = peakHeap - before.HeapAlloc
	}
	totalAllocDelta := after.TotalAlloc - before.TotalAlloc
	if peakDelta > 30<<20 || totalAllocDelta > 30<<20 {
		t.Fatalf("large-hour rollup allocations peak delta=%d bytes total delta=%d bytes, want under 30 MiB",
			peakDelta, totalAllocDelta)
	}

	var sumCount int64
	if err := env.store.Metrics.RO.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(count), 0) FROM req_1h WHERE ts = ?;`, hourStart).Scan(&sumCount); err != nil {
		t.Fatalf("sum req_1h count: %v", err)
	}
	if sumCount != totalRows {
		t.Fatalf("rolled up count = %d, want %d", sumCount, totalRows)
	}
}
