package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/dale-tomson/Tarsier/internal/auth"
	"github.com/dale-tomson/Tarsier/internal/config"
	"github.com/dale-tomson/Tarsier/internal/ingest"
)

const (
	maxRequestLimit            = 200
	defaultRequestRouteLimit   = 20
	defaultRequestClientLimit  = 20
	defaultRequestRecentLimit  = 50
	maxRequestBuckets          = 2000
	maxRequestRawHourSpanSec   = int64(maxRequestBuckets) * 3600
	maxRequestDailySpanSec     = int64(5*366) * 86400
	maxRequestAggregateRows    = 200000
	maxRequestRouteGroups      = 5000
	maxRequestSources          = 1000
	requestQueryCacheTTL       = 2 * time.Second
	requestQueryComputeTimeout = 15 * time.Second
)

var errRequestResultTooLarge = errors.New("request query result exceeds the row limit; narrow the time range")

const rawHistogramColumnsSQL = `
       SUM(CASE WHEN r.duration_ms <= 5 THEN 1 ELSE 0 END),
       SUM(CASE WHEN r.duration_ms > 5 AND r.duration_ms <= 10 THEN 1 ELSE 0 END),
       SUM(CASE WHEN r.duration_ms > 10 AND r.duration_ms <= 25 THEN 1 ELSE 0 END),
       SUM(CASE WHEN r.duration_ms > 25 AND r.duration_ms <= 50 THEN 1 ELSE 0 END),
       SUM(CASE WHEN r.duration_ms > 50 AND r.duration_ms <= 100 THEN 1 ELSE 0 END),
       SUM(CASE WHEN r.duration_ms > 100 AND r.duration_ms <= 250 THEN 1 ELSE 0 END),
       SUM(CASE WHEN r.duration_ms > 250 AND r.duration_ms <= 500 THEN 1 ELSE 0 END),
       SUM(CASE WHEN r.duration_ms > 500 AND r.duration_ms <= 1000 THEN 1 ELSE 0 END),
       SUM(CASE WHEN r.duration_ms > 1000 AND r.duration_ms <= 2500 THEN 1 ELSE 0 END),
       SUM(CASE WHEN r.duration_ms > 2500 AND r.duration_ms <= 5000 THEN 1 ELSE 0 END),
       SUM(CASE WHEN r.duration_ms > 5000 AND r.duration_ms <= 10000 THEN 1 ELSE 0 END),
       SUM(CASE WHEN r.duration_ms > 10000 THEN 1 ELSE 0 END)`

const rawUAFamilyCaseSQL = `CASE
       WHEN d.value LIKE 'bot:%' THEN 4
       WHEN d.value LIKE 'mobile:%' THEN 2
       WHEN d.value LIKE 'browser:%' THEN 1
       WHEN d.value LIKE 'cli:%' THEN 3
       ELSE 5
   END`

// RequestSummaryBucket is one time bucket from GET /api/v1/requests/summary.
type RequestSummaryBucket struct {
	TS       int64   `json:"ts"`
	Count    int64   `json:"count"`
	ErrCount int64   `json:"err_count"`
	Avg      float64 `json:"avg"`
	Min      int64   `json:"min"`
	Max      int64   `json:"max"`
	P50      float64 `json:"p50"`
	P95      float64 `json:"p95"`
	P99      float64 `json:"p99"`
}

// RequestSummaryResponse is the payload returned by GET /api/v1/requests/summary.
type RequestSummaryResponse struct {
	Source  string                 `json:"source,omitempty"`
	Method  string                 `json:"method,omitempty"`
	Route   string                 `json:"route,omitempty"`
	From    string                 `json:"from"`
	To      string                 `json:"to"`
	Tier    string                 `json:"tier"`
	Group   string                 `json:"group"`
	Sources []string               `json:"sources"`
	Buckets []RequestSummaryBucket `json:"buckets"`
}

// RequestRouteStat is one aggregated route in GET /api/v1/requests/routes.
type RequestRouteStat struct {
	Method   string  `json:"method"`
	Route    string  `json:"route"`
	Count    int64   `json:"count"`
	ErrCount int64   `json:"err_count"`
	Avg      float64 `json:"avg"`
	Min      int64   `json:"min"`
	Max      int64   `json:"max"`
	P50      float64 `json:"p50"`
	P95      float64 `json:"p95"`
	P99      float64 `json:"p99"`
}

// RequestRoutesResponse is the payload returned by GET /api/v1/requests/routes.
type RequestRoutesResponse struct {
	Source string             `json:"source,omitempty"`
	From   string             `json:"from"`
	To     string             `json:"to"`
	Tier   string             `json:"tier"`
	Sort   string             `json:"sort"`
	Limit  int                `json:"limit"`
	Routes []RequestRouteStat `json:"routes"`
}

// RequestClientFamily is one User-Agent family total.
type RequestClientFamily struct {
	Family   string  `json:"family"`
	Count    int64   `json:"count"`
	ErrCount int64   `json:"err_count"`
	Avg      float64 `json:"avg"`
}

// RequestUALabel is one top User-Agent label.
type RequestUALabel struct {
	Label string `json:"label"`
	Count int64  `json:"count"`
}

// RequestIPStat is one top client IP from raw rows.
type RequestIPStat struct {
	IP    string `json:"ip"`
	Count int64  `json:"count"`
}

// RequestClientsResponse is the payload returned by GET /api/v1/requests/clients.
type RequestClientsResponse struct {
	Source   string                `json:"source,omitempty"`
	From     string                `json:"from"`
	To       string                `json:"to"`
	Limit    int                   `json:"limit"`
	Families []RequestClientFamily `json:"families"`
	UALabels []RequestUALabel      `json:"ua_labels"`
	IPs      []RequestIPStat       `json:"ips"`
}

// RequestRecentRow is one raw request row.
type RequestRecentRow struct {
	TS         string `json:"ts"`
	Source     string `json:"source"`
	Method     string `json:"method"`
	Route      string `json:"route"`
	Status     int    `json:"status"`
	DurationMS int64  `json:"duration_ms"`
	IP         string `json:"ip"`
	UserAgent  string `json:"user_agent"`
}

// RequestRecentResponse is the payload returned by GET /api/v1/requests/recent.
type RequestRecentResponse struct {
	Source      string             `json:"source,omitempty"`
	StatusClass int                `json:"status_class,omitempty"`
	Limit       int                `json:"limit"`
	Rows        []RequestRecentRow `json:"rows"`
}

type requestAgg struct {
	count    int64
	errCount int64
	durSum   int64
	durMin   int64
	durMax   int64
	hist     [12]uint32
}

func (a *requestAgg) mergeRow(count, errCount, durSum, durMin, durMax int64, hist [12]uint32) {
	if a.count == 0 {
		a.durMin = durMin
		a.durMax = durMax
	} else {
		if durMin < a.durMin {
			a.durMin = durMin
		}
		if durMax > a.durMax {
			a.durMax = durMax
		}
	}
	a.count += count
	a.errCount += errCount
	a.durSum += durSum
	for i := range a.hist {
		a.hist[i] += hist[i]
	}
}

func histFromInt64(vals [12]int64) [12]uint32 {
	var out [12]uint32
	for i, v := range vals {
		if v < 0 {
			v = 0
		}
		if v > math.MaxUint32 {
			v = math.MaxUint32
		}
		out[i] = uint32(v)
	}
	return out
}

func requestStats(agg requestAgg) (avg float64, min, max int64, p50, p95, p99 float64) {
	if agg.count == 0 {
		return 0, 0, 0, 0, 0, 0
	}
	avg = float64(agg.durSum) / float64(agg.count)
	p50 = ingest.Percentile(agg.hist, 0.50)
	p95 = ingest.Percentile(agg.hist, 0.95)
	p99 = ingest.Percentile(agg.hist, 0.99)
	return avg, agg.durMin, agg.durMax, p50, p95, p99
}

type requestSQLBuilder struct {
	clauses []string
	args    []any
}

func (b *requestSQLBuilder) add(clause string, args ...any) {
	b.clauses = append(b.clauses, clause)
	b.args = append(b.args, args...)
}

func (b *requestSQLBuilder) where() string {
	if len(b.clauses) == 0 {
		return ""
	}
	return " WHERE " + strings.Join(b.clauses, " AND ")
}

func parseRequestLimit(raw string, defaultLimit int) (int, error) {
	if raw == "" {
		return defaultLimit, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("limit must be a positive integer")
	}
	if n > maxRequestLimit {
		return 0, fmt.Errorf("limit exceeds maximum of %d", maxRequestLimit)
	}
	return n, nil
}

func parseRequestTimeRange(q map[string][]string, nowUnix int64) (int64, int64, error) {
	get := func(key string) string {
		if vals := q[key]; len(vals) > 0 {
			return vals[0]
		}
		return ""
	}
	to, err := parseTimeParam(get("to"), nowUnix)
	if err != nil {
		return 0, 0, err
	}
	if to > nowUnix+60 {
		to = nowUnix + 60
	}
	from, err := parseTimeParam(get("from"), to-3600)
	if err != nil {
		return 0, 0, err
	}
	if from >= to {
		return 0, 0, fmt.Errorf("from timestamp must be strictly less than to timestamp")
	}
	return from, to, nil
}

func parseRequestMethod(raw string) (int, string, error) {
	method := strings.ToUpper(strings.TrimSpace(raw))
	if method == "" {
		return 0, "", nil
	}
	if method == "OTHER" {
		return ingest.MethodOther, method, nil
	}
	switch method {
	case "GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS":
		return ingest.MethodCode(method), method, nil
	default:
		return 0, "", fmt.Errorf("unsupported method %q", raw)
	}
}

func methodName(code int) string {
	switch code {
	case ingest.MethodGet:
		return "GET"
	case ingest.MethodPost:
		return "POST"
	case ingest.MethodPut:
		return "PUT"
	case ingest.MethodPatch:
		return "PATCH"
	case ingest.MethodDelete:
		return "DELETE"
	case ingest.MethodHead:
		return "HEAD"
	case ingest.MethodOptions:
		return "OPTIONS"
	default:
		return "OTHER"
	}
}

func uaFamilyName(code int) string {
	switch code {
	case ingest.UAFamilyBrowser:
		return "browser"
	case ingest.UAFamilyMobile:
		return "mobile"
	case ingest.UAFamilyCLI:
		return "cli"
	case ingest.UAFamilyBot:
		return "bot"
	default:
		return "other"
	}
}

func parseStatusClass(raw string) (int, bool, error) {
	val := strings.ToLower(strings.TrimSpace(raw))
	if val == "" {
		return 0, false, nil
	}
	val = strings.TrimSuffix(val, "xx")
	n, err := strconv.Atoi(val)
	if err != nil || n < 1 || n > 5 {
		return 0, false, fmt.Errorf("status_class must be 1-5 or 1xx-5xx")
	}
	return n, true, nil
}

func (s *Server) requestRetentionDurations() (raw, hourly, daily time.Duration) {
	def := config.NewDefaultConfig().Ingest.Retention
	raw, hourly, daily = 7*24*time.Hour, 30*24*time.Hour, 1825*24*time.Hour
	if d, err := config.ParseDuration(def.Raw); err == nil {
		raw = d
	}
	if d, err := config.ParseDuration(def.Hourly); err == nil {
		hourly = d
	}
	if d, err := config.ParseDuration(def.Daily); err == nil {
		daily = d
	}
	cfg := s.getCfg()
	if cfg == nil {
		return raw, hourly, daily
	}
	if d, err := config.ParseDuration(cfg.Ingest.Retention.Raw); err == nil && d > 0 {
		raw = d
	}
	if d, err := config.ParseDuration(cfg.Ingest.Retention.Hourly); err == nil && d > 0 {
		hourly = d
	}
	if d, err := config.ParseDuration(cfg.Ingest.Retention.Daily); err == nil && d > 0 {
		daily = d
	}
	return raw, hourly, daily
}

func selectRequestTier(tier string, from, to, nowUnix int64, rawRetention, hourlyRetention time.Duration) string {
	switch tier {
	case "raw", "hourly", "daily":
		return tier
	}
	span := to - from
	rawCutoff := nowUnix - int64(rawRetention.Seconds())
	if span <= 6*3600 && from >= rawCutoff {
		return "raw"
	}
	hourlyCutoff := nowUnix - int64(hourlyRetention.Seconds())
	if from >= hourlyCutoff {
		return "hourly"
	}
	return "daily"
}

func floorRequestHour(ts int64) int64 {
	if ts < 0 {
		return (ts - 3599) / 3600 * 3600
	}
	return (ts / 3600) * 3600
}

func ceilRequestHour(ts int64) int64 {
	h := floorRequestHour(ts)
	if h < ts {
		return h + 3600
	}
	return h
}

func startOfLocalDay(t time.Time, loc *time.Location) time.Time {
	local := t.In(loc)
	y, m, d := local.Date()
	return time.Date(y, m, d, 0, 0, 0, 0, loc)
}

func floorRequestBucket(ts int64, group string, loc *time.Location) int64 {
	if group == "hour" {
		return floorRequestHour(ts)
	}
	t := time.Unix(ts, 0).In(loc)
	day := startOfLocalDay(t, loc)
	switch group {
	case "day":
		return day.Unix()
	case "week":
		offset := (int(day.Weekday()) + 6) % 7
		return day.AddDate(0, 0, -offset).Unix()
	case "month":
		return time.Date(day.Year(), day.Month(), 1, 0, 0, 0, 0, loc).Unix()
	case "year":
		return time.Date(day.Year(), 1, 1, 0, 0, 0, 0, loc).Unix()
	default:
		return day.Unix()
	}
}

func nextRequestBucket(bucketTS int64, group string, loc *time.Location) int64 {
	if group == "hour" {
		return bucketTS + 3600
	}
	t := time.Unix(bucketTS, 0).In(loc)
	switch group {
	case "week":
		return t.AddDate(0, 0, 7).Unix()
	case "month":
		return time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, loc).Unix()
	case "year":
		return time.Date(t.Year()+1, 1, 1, 0, 0, 0, 0, loc).Unix()
	default:
		return time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, loc).Unix()
	}
}

func requestGroupRangeBounds(from, to int64, group string, loc *time.Location) (int64, int64) {
	start := floorRequestBucket(from, group, loc)
	toFloor := floorRequestBucket(to, group, loc)
	end := toFloor
	if toFloor != to {
		end = nextRequestBucket(toFloor, group, loc)
	}
	if end <= start {
		end = nextRequestBucket(start, group, loc)
	}
	return start, end
}

func (s *Server) resolveRequestSourceID(ctx context.Context, source string) (int64, error) {
	source = strings.TrimSpace(source)
	if source == "" {
		return 0, nil
	}
	if s.metricsDB == nil || s.metricsDB.RO == nil {
		return -1, nil
	}
	var id int64
	err := s.metricsDB.RO.QueryRowContext(ctx,
		`SELECT id FROM req_dict WHERE kind = ? AND value = ? LIMIT 1;`,
		ingest.KindSource, source).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return -1, nil
	}
	if err != nil {
		return 0, fmt.Errorf("resolve request source: %w", err)
	}
	return id, nil
}

func (s *Server) queryRequestSources(ctx context.Context) ([]string, error) {
	out := make([]string, 0)
	if s.metricsDB == nil || s.metricsDB.RO == nil {
		return out, nil
	}
	rows, err := s.metricsDB.RO.QueryContext(ctx,
		`SELECT value FROM req_dict WHERE kind = ? ORDER BY value ASC LIMIT ?;`,
		ingest.KindSource, maxRequestSources)
	if err != nil {
		return nil, fmt.Errorf("list request sources: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			return nil, fmt.Errorf("scan request source: %w", err)
		}
		out = append(out, value)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate request sources: %w", err)
	}
	return out, nil
}

func (s *Server) serveCachedRequestQuery(w http.ResponseWriter, r *http.Request, cacheKey string, compute func(context.Context) (any, error)) {
	data, err := s.queryCache.GetOrComputeWithTTL(cacheKey, requestQueryCacheTTL, func() ([]byte, error) {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), requestQueryComputeTimeout)
		defer cancel()
		resp, err := compute(ctx)
		if err != nil {
			return nil, err
		}
		return json.Marshal(resp)
	})
	if err != nil {
		if errors.Is(err, errRequestResultTooLarge) {
			auth.WriteJSONError(w, http.StatusBadRequest, "invalid_param", err.Error())
			return
		}
		writeInternalError(w, r, "query_error", "failed to query requests", err)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *Server) handleRequestSummary(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	now := s.clock.Now().Unix()
	from, to, err := parseRequestTimeRange(q, now)
	if err != nil {
		auth.WriteJSONError(w, http.StatusBadRequest, "invalid_param", err.Error())
		return
	}

	source := strings.TrimSpace(q.Get("source"))
	route := strings.TrimSpace(q.Get("route"))
	methodCode, methodLabel, err := parseRequestMethod(q.Get("method"))
	if err != nil {
		auth.WriteJSONError(w, http.StatusBadRequest, "invalid_param", err.Error())
		return
	}

	tierParam := strings.ToLower(strings.TrimSpace(q.Get("tier")))
	if tierParam == "" {
		tierParam = "auto"
	}
	switch tierParam {
	case "auto", "raw", "hourly", "daily":
	default:
		auth.WriteJSONError(w, http.StatusBadRequest, "invalid_param", fmt.Sprintf("unsupported tier %q: expected auto, raw, hourly, or daily", tierParam))
		return
	}

	group := strings.ToLower(strings.TrimSpace(q.Get("group")))
	if group != "" {
		switch group {
		case "hour", "day", "week", "month", "year":
		default:
			auth.WriteJSONError(w, http.StatusBadRequest, "invalid_param", fmt.Sprintf("unsupported group %q: expected hour, day, week, month, or year", group))
			return
		}
	}

	rawRet, hourlyRet, _ := s.requestRetentionDurations()
	selectedTier := selectRequestTier(tierParam, from, to, now, rawRet, hourlyRet)
	if group == "" {
		if selectedTier == "daily" {
			group = "day"
		} else {
			group = "hour"
		}
	}
	if group == "week" || group == "month" || group == "year" {
		if tierParam != "auto" && tierParam != "daily" {
			auth.WriteJSONError(w, http.StatusBadRequest, "invalid_param", "group week, month, and year require the daily tier")
			return
		}
		selectedTier = "daily"
	}
	if selectedTier == "daily" {
		if group == "hour" {
			auth.WriteJSONError(w, http.StatusBadRequest, "invalid_param", "group hour requires the raw or hourly tier")
			return
		}
		if to-from > maxRequestDailySpanSec {
			auth.WriteJSONError(w, http.StatusBadRequest, "invalid_param", "time range exceeds maximum of 5 years for the daily tier")
			return
		}
	} else if to-from > maxRequestRawHourSpanSec {
		auth.WriteJSONError(w, http.StatusBadRequest, "invalid_param", fmt.Sprintf("time range exceeds maximum of %d hourly buckets", maxRequestBuckets))
		return
	}

	cacheKey := fmt.Sprintf("%s?%s&_from=%d&_to=%d", r.URL.Path, r.URL.RawQuery, from, to)
	s.serveCachedRequestQuery(w, r, cacheKey, func(ctx context.Context) (any, error) {
		return s.queryRequestSummary(ctx, source, route, methodCode, methodLabel, from, to, selectedTier, group)
	})
}

func (s *Server) queryRequestSummary(ctx context.Context, source, route string, methodCode int, methodLabel string, from, to int64, tier, group string) (*RequestSummaryResponse, error) {
	resp := &RequestSummaryResponse{
		Source:  source,
		Method:  methodLabel,
		Route:   route,
		From:    time.Unix(from, 0).UTC().Format(time.RFC3339),
		To:      time.Unix(to, 0).UTC().Format(time.RFC3339),
		Tier:    tier,
		Group:   group,
		Sources: make([]string, 0),
		Buckets: make([]RequestSummaryBucket, 0),
	}
	if s.metricsDB == nil || s.metricsDB.RO == nil {
		return resp, nil
	}

	sources, err := s.queryRequestSources(ctx)
	if err != nil {
		return nil, err
	}
	resp.Sources = sources

	sourceID, err := s.resolveRequestSourceID(ctx, source)
	if err != nil {
		return nil, err
	}
	if sourceID == -1 {
		return resp, nil
	}
	loc := s.serverLocation()

	aggregated := make(map[int64]*requestAgg)
	if tier == "raw" {
		b := &requestSQLBuilder{}
		b.add("r.ts >= ? AND r.ts < ?", from, to)
		if sourceID != 0 {
			b.add("r.source_id = ?", sourceID)
		}
		if methodCode != 0 || methodLabel == "OTHER" {
			b.add("r.method = ?", methodCode)
		}
		if route != "" {
			b.add("r.route_id IN (SELECT id FROM req_dict WHERE kind = ? AND value = ?)", ingest.KindRoute, route)
		}
		query := `SELECT (r.ts / 3600) * 3600 AS bucket, COUNT(*),
		       COALESCE(SUM(CASE WHEN r.status >= 400 THEN 1 ELSE 0 END), 0),
		       COALESCE(SUM(r.duration_ms), 0),
		       COALESCE(MIN(r.duration_ms), 0),
		       COALESCE(MAX(r.duration_ms), 0),` + rawHistogramColumnsSQL + `
		FROM req_raw r` + b.where() + `
		GROUP BY bucket ORDER BY bucket ASC LIMIT ?;`
		rows, err := s.metricsDB.RO.QueryContext(ctx, query, append(b.args, maxRequestBuckets+1)...)
		if err != nil {
			return nil, fmt.Errorf("query raw request summary: %w", err)
		}
		defer rows.Close()
		countRows := 0
		for rows.Next() {
			countRows++
			if countRows > maxRequestBuckets {
				return nil, errRequestResultTooLarge
			}
			var bucketTS, count, errCount, durSum, durMin, durMax int64
			var h [12]int64
			if err := rows.Scan(&bucketTS, &count, &errCount, &durSum, &durMin, &durMax,
				&h[0], &h[1], &h[2], &h[3], &h[4], &h[5], &h[6], &h[7], &h[8], &h[9], &h[10], &h[11]); err != nil {
				return nil, fmt.Errorf("scan raw request summary: %w", err)
			}
			outTS := bucketTS
			if group == "day" {
				outTS = floorRequestBucket(bucketTS, "day", loc)
			}
			agg := aggregated[outTS]
			if agg == nil {
				agg = &requestAgg{}
				aggregated[outTS] = agg
			}
			agg.mergeRow(count, errCount, durSum, durMin, durMax, histFromInt64(h))
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("iterate raw request summary: %w", err)
		}
	} else if tier == "hourly" {
		b := &requestSQLBuilder{}
		b.add("ts >= ? AND ts < ?", floorRequestHour(from), ceilRequestHour(to))
		if sourceID != 0 {
			b.add("source_id = ?", sourceID)
		}
		if methodCode != 0 || methodLabel == "OTHER" {
			b.add("method = ?", methodCode)
		}
		if route != "" {
			b.add("route_id IN (SELECT id FROM req_dict WHERE kind = ? AND value = ?)", ingest.KindRoute, route)
		}
		query := `SELECT ts, count, err_count, dur_sum, dur_min, dur_max, hist FROM req_1h` + b.where() + ` ORDER BY ts ASC LIMIT ?;`
		if err := s.scanAggregatedRequestRows(ctx, query, append(b.args, maxRequestAggregateRows+1), group, loc, aggregated); err != nil {
			return nil, err
		}
	} else {
		start, end := requestGroupRangeBounds(from, to, group, loc)
		b := &requestSQLBuilder{}
		b.add("ts >= ? AND ts < ?", start, end)
		if sourceID != 0 {
			b.add("source_id = ?", sourceID)
		}
		if methodCode != 0 || methodLabel == "OTHER" {
			b.add("method = ?", methodCode)
		}
		if route != "" {
			b.add("route_id IN (SELECT id FROM req_dict WHERE kind = ? AND value = ?)", ingest.KindRoute, route)
		}
		query := `SELECT ts, count, err_count, dur_sum, dur_min, dur_max, hist FROM req_1d` + b.where() + ` ORDER BY ts ASC LIMIT ?;`
		if err := s.scanAggregatedRequestRows(ctx, query, append(b.args, maxRequestAggregateRows+1), group, loc, aggregated); err != nil {
			return nil, err
		}
	}

	keys := make([]int64, 0, len(aggregated))
	for k := range aggregated {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	if len(keys) > maxRequestBuckets {
		return nil, errRequestResultTooLarge
	}
	resp.Buckets = make([]RequestSummaryBucket, 0, len(keys))
	for _, k := range keys {
		agg := aggregated[k]
		avg, min, max, p50, p95, p99 := requestStats(*agg)
		resp.Buckets = append(resp.Buckets, RequestSummaryBucket{
			TS:       k,
			Count:    agg.count,
			ErrCount: agg.errCount,
			Avg:      avg,
			Min:      min,
			Max:      max,
			P50:      p50,
			P95:      p95,
			P99:      p99,
		})
	}
	return resp, nil
}

func (s *Server) scanAggregatedRequestRows(ctx context.Context, query string, args []any, group string, loc *time.Location, aggregated map[int64]*requestAgg) error {
	rows, err := s.metricsDB.RO.QueryContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("query aggregated requests: %w", err)
	}
	defer rows.Close()
	read := 0
	for rows.Next() {
		read++
		if read > maxRequestAggregateRows {
			return errRequestResultTooLarge
		}
		var rowTS, count, errCount, durSum, durMin, durMax int64
		var histBuf []byte
		if err := rows.Scan(&rowTS, &count, &errCount, &durSum, &durMin, &durMax, &histBuf); err != nil {
			return fmt.Errorf("scan aggregated request: %w", err)
		}
		outTS := rowTS
		if group == "day" || group == "week" || group == "month" || group == "year" {
			outTS = floorRequestBucket(rowTS, group, loc)
		}
		agg := aggregated[outTS]
		if agg == nil {
			agg = &requestAgg{}
			aggregated[outTS] = agg
		}
		agg.mergeRow(count, errCount, durSum, durMin, durMax, ingest.DecodeHistogram(histBuf))
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate aggregated requests: %w", err)
	}
	return nil
}

func (s *Server) handleRequestRoutes(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	now := s.clock.Now().Unix()
	from, to, err := parseRequestTimeRange(q, now)
	if err != nil {
		auth.WriteJSONError(w, http.StatusBadRequest, "invalid_param", err.Error())
		return
	}
	limit, err := parseRequestLimit(strings.TrimSpace(q.Get("limit")), defaultRequestRouteLimit)
	if err != nil {
		auth.WriteJSONError(w, http.StatusBadRequest, "invalid_param", err.Error())
		return
	}
	sortBy := strings.ToLower(strings.TrimSpace(q.Get("sort")))
	if sortBy == "" {
		sortBy = "count"
	}
	switch sortBy {
	case "count", "errors", "p95":
	default:
		auth.WriteJSONError(w, http.StatusBadRequest, "invalid_param", fmt.Sprintf("unsupported sort %q: expected count, errors, or p95", sortBy))
		return
	}
	source := strings.TrimSpace(q.Get("source"))

	rawRet, hourlyRet, _ := s.requestRetentionDurations()
	selectedTier := selectRequestTier("auto", from, to, now, rawRet, hourlyRet)

	cacheKey := fmt.Sprintf("%s?%s&_from=%d&_to=%d", r.URL.Path, r.URL.RawQuery, from, to)
	s.serveCachedRequestQuery(w, r, cacheKey, func(ctx context.Context) (any, error) {
		return s.queryRequestRoutes(ctx, source, from, to, selectedTier, sortBy, limit)
	})
}

func (s *Server) queryRequestRoutes(ctx context.Context, source string, from, to int64, tier, sortBy string, limit int) (*RequestRoutesResponse, error) {
	resp := &RequestRoutesResponse{
		Source: source,
		From:   time.Unix(from, 0).UTC().Format(time.RFC3339),
		To:     time.Unix(to, 0).UTC().Format(time.RFC3339),
		Tier:   tier,
		Sort:   sortBy,
		Limit:  limit,
		Routes: make([]RequestRouteStat, 0),
	}
	if s.metricsDB == nil || s.metricsDB.RO == nil {
		return resp, nil
	}
	sourceID, err := s.resolveRequestSourceID(ctx, source)
	if err != nil {
		return nil, err
	}
	if sourceID == -1 {
		return resp, nil
	}
	loc := s.serverLocation()

	type routeKey struct {
		method  int
		routeID int64
	}
	type routeAgg struct {
		requestAgg
		route string
	}
	aggregated := make(map[routeKey]*routeAgg)

	if tier == "raw" {
		b := &requestSQLBuilder{}
		b.add("r.ts >= ? AND r.ts < ?", from, to)
		if sourceID != 0 {
			b.add("r.source_id = ?", sourceID)
		}
		query := `SELECT r.method, r.route_id, COALESCE(d.value, 'other'), COUNT(*),
		       COALESCE(SUM(CASE WHEN r.status >= 400 THEN 1 ELSE 0 END), 0),
		       COALESCE(SUM(r.duration_ms), 0),
		       COALESCE(MIN(r.duration_ms), 0),
		       COALESCE(MAX(r.duration_ms), 0),` + rawHistogramColumnsSQL + `
		FROM req_raw r LEFT JOIN req_dict d ON d.id = r.route_id AND d.kind = 2` + b.where() + `
		GROUP BY r.method, r.route_id ORDER BY COUNT(*) DESC LIMIT ?;`
		rows, err := s.metricsDB.RO.QueryContext(ctx, query, append(b.args, maxRequestRouteGroups+1)...)
		if err != nil {
			return nil, fmt.Errorf("query raw request routes: %w", err)
		}
		defer rows.Close()
		read := 0
		for rows.Next() {
			read++
			if read > maxRequestRouteGroups {
				return nil, errRequestResultTooLarge
			}
			var method int
			var routeID, count, errCount, durSum, durMin, durMax int64
			var route string
			var h [12]int64
			if err := rows.Scan(&method, &routeID, &route, &count, &errCount, &durSum, &durMin, &durMax,
				&h[0], &h[1], &h[2], &h[3], &h[4], &h[5], &h[6], &h[7], &h[8], &h[9], &h[10], &h[11]); err != nil {
				return nil, fmt.Errorf("scan raw request route: %w", err)
			}
			key := routeKey{method: method, routeID: routeID}
			agg := &routeAgg{route: route}
			agg.mergeRow(count, errCount, durSum, durMin, durMax, histFromInt64(h))
			aggregated[key] = agg
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("iterate raw request routes: %w", err)
		}
	} else {
		table := "req_1h"
		start, end := ceilRequestHour(from), ceilRequestHour(to)
		start = floorRequestHour(from)
		if tier == "daily" {
			table = "req_1d"
			start, end = requestGroupRangeBounds(from, to, "day", loc)
		}
		b := &requestSQLBuilder{}
		b.add("a.ts >= ? AND a.ts < ?", start, end)
		if sourceID != 0 {
			b.add("a.source_id = ?", sourceID)
		}
		query := `SELECT a.method, a.route_id, COALESCE(d.value, 'other'),
		       a.count, a.err_count, a.dur_sum, a.dur_min, a.dur_max, a.hist
		FROM ` + table + ` a LEFT JOIN req_dict d ON d.id = a.route_id AND d.kind = 2` + b.where() + `
		ORDER BY a.ts ASC LIMIT ?;`
		rows, err := s.metricsDB.RO.QueryContext(ctx, query, append(b.args, maxRequestAggregateRows+1)...)
		if err != nil {
			return nil, fmt.Errorf("query aggregated request routes: %w", err)
		}
		defer rows.Close()
		read := 0
		for rows.Next() {
			read++
			if read > maxRequestAggregateRows {
				return nil, errRequestResultTooLarge
			}
			var method int
			var routeID, count, errCount, durSum, durMin, durMax int64
			var route string
			var histBuf []byte
			if err := rows.Scan(&method, &routeID, &route, &count, &errCount, &durSum, &durMin, &durMax, &histBuf); err != nil {
				return nil, fmt.Errorf("scan aggregated request route: %w", err)
			}
			key := routeKey{method: method, routeID: routeID}
			agg := aggregated[key]
			if agg == nil {
				agg = &routeAgg{route: route}
				aggregated[key] = agg
			}
			agg.mergeRow(count, errCount, durSum, durMin, durMax, ingest.DecodeHistogram(histBuf))
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("iterate aggregated request routes: %w", err)
		}
	}

	stats := make([]RequestRouteStat, 0, len(aggregated))
	for key, agg := range aggregated {
		avg, min, max, p50, p95, p99 := requestStats(agg.requestAgg)
		stats = append(stats, RequestRouteStat{
			Method:   methodName(key.method),
			Route:    agg.route,
			Count:    agg.count,
			ErrCount: agg.errCount,
			Avg:      avg,
			Min:      min,
			Max:      max,
			P50:      p50,
			P95:      p95,
			P99:      p99,
		})
	}
	sort.Slice(stats, func(i, j int) bool {
		a, b := stats[i], stats[j]
		switch sortBy {
		case "errors":
			if a.ErrCount != b.ErrCount {
				return a.ErrCount > b.ErrCount
			}
		case "p95":
			if a.P95 != b.P95 {
				return a.P95 > b.P95
			}
		}
		if a.Count != b.Count {
			return a.Count > b.Count
		}
		if a.Route != b.Route {
			return a.Route < b.Route
		}
		return a.Method < b.Method
	})
	if len(stats) > limit {
		stats = stats[:limit]
	}
	resp.Routes = stats
	return resp, nil
}

func (s *Server) handleRequestClients(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	now := s.clock.Now().Unix()
	from, to, err := parseRequestTimeRange(q, now)
	if err != nil {
		auth.WriteJSONError(w, http.StatusBadRequest, "invalid_param", err.Error())
		return
	}
	limit, err := parseRequestLimit(strings.TrimSpace(q.Get("limit")), defaultRequestClientLimit)
	if err != nil {
		auth.WriteJSONError(w, http.StatusBadRequest, "invalid_param", err.Error())
		return
	}
	source := strings.TrimSpace(q.Get("source"))

	cacheKey := fmt.Sprintf("%s?%s&_from=%d&_to=%d", r.URL.Path, r.URL.RawQuery, from, to)
	s.serveCachedRequestQuery(w, r, cacheKey, func(ctx context.Context) (any, error) {
		return s.queryRequestClients(ctx, source, from, to, limit)
	})
}

func (s *Server) queryRequestClients(ctx context.Context, source string, from, to int64, limit int) (*RequestClientsResponse, error) {
	resp := &RequestClientsResponse{
		Source:   source,
		From:     time.Unix(from, 0).UTC().Format(time.RFC3339),
		To:       time.Unix(to, 0).UTC().Format(time.RFC3339),
		Limit:    limit,
		Families: make([]RequestClientFamily, 0),
		UALabels: make([]RequestUALabel, 0),
		IPs:      make([]RequestIPStat, 0),
	}
	if s.metricsDB == nil || s.metricsDB.RO == nil {
		return resp, nil
	}
	sourceID, err := s.resolveRequestSourceID(ctx, source)
	if err != nil {
		return nil, err
	}
	if sourceID == -1 {
		return resp, nil
	}

	b := &requestSQLBuilder{}
	b.add("r.ts >= ? AND r.ts < ?", from, to)
	if sourceID != 0 {
		b.add("r.source_id = ?", sourceID)
	}
	where := b.where()

	familyQuery := `SELECT ` + rawUAFamilyCaseSQL + ` AS family,
	       COUNT(*),
	       COALESCE(SUM(CASE WHEN r.status >= 400 THEN 1 ELSE 0 END), 0),
	       COALESCE(SUM(r.duration_ms), 0)
	FROM req_raw r LEFT JOIN req_dict d ON d.id = r.ua_id` + where + `
	GROUP BY family ORDER BY COUNT(*) DESC LIMIT 10;`
	rows, err := s.metricsDB.RO.QueryContext(ctx, familyQuery, b.args...)
	if err != nil {
		return nil, fmt.Errorf("query request client families: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var family int
		var count, errCount, durSum int64
		if err := rows.Scan(&family, &count, &errCount, &durSum); err != nil {
			return nil, fmt.Errorf("scan request client family: %w", err)
		}
		avg := 0.0
		if count > 0 {
			avg = float64(durSum) / float64(count)
		}
		resp.Families = append(resp.Families, RequestClientFamily{
			Family:   uaFamilyName(family),
			Count:    count,
			ErrCount: errCount,
			Avg:      avg,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate request client families: %w", err)
	}

	uaQuery := `SELECT COALESCE(d.value, 'other:unknown') AS label, COUNT(*)
	FROM req_raw r LEFT JOIN req_dict d ON d.id = r.ua_id` + where + `
	GROUP BY r.ua_id ORDER BY COUNT(*) DESC, label ASC LIMIT ?;`
	uaArgs := append(append([]any{}, b.args...), limit)
	uaRows, err := s.metricsDB.RO.QueryContext(ctx, uaQuery, uaArgs...)
	if err != nil {
		return nil, fmt.Errorf("query request UA labels: %w", err)
	}
	defer uaRows.Close()
	for uaRows.Next() {
		var label string
		var count int64
		if err := uaRows.Scan(&label, &count); err != nil {
			return nil, fmt.Errorf("scan request UA label: %w", err)
		}
		resp.UALabels = append(resp.UALabels, RequestUALabel{Label: label, Count: count})
	}
	if err := uaRows.Err(); err != nil {
		return nil, fmt.Errorf("iterate request UA labels: %w", err)
	}

	ipBuilder := &requestSQLBuilder{}
	ipBuilder.add("r.ts >= ? AND r.ts < ?", from, to)
	if sourceID != 0 {
		ipBuilder.add("r.source_id = ?", sourceID)
	}
	ipBuilder.add("r.ip != ''")
	ipQuery := `SELECT r.ip, COUNT(*) FROM req_raw r` + ipBuilder.where() + `
	GROUP BY r.ip ORDER BY COUNT(*) DESC, r.ip ASC LIMIT ?;`
	ipArgs := append(append([]any{}, ipBuilder.args...), limit)
	ipRows, err := s.metricsDB.RO.QueryContext(ctx, ipQuery, ipArgs...)
	if err != nil {
		return nil, fmt.Errorf("query request client IPs: %w", err)
	}
	defer ipRows.Close()
	for ipRows.Next() {
		var ip string
		var count int64
		if err := ipRows.Scan(&ip, &count); err != nil {
			return nil, fmt.Errorf("scan request client IP: %w", err)
		}
		resp.IPs = append(resp.IPs, RequestIPStat{IP: ip, Count: count})
	}
	if err := ipRows.Err(); err != nil {
		return nil, fmt.Errorf("iterate request client IPs: %w", err)
	}
	return resp, nil
}

func (s *Server) handleRequestRecent(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit, err := parseRequestLimit(strings.TrimSpace(q.Get("limit")), defaultRequestRecentLimit)
	if err != nil {
		auth.WriteJSONError(w, http.StatusBadRequest, "invalid_param", err.Error())
		return
	}
	statusClass, hasStatusClass, err := parseStatusClass(q.Get("status_class"))
	if err != nil {
		auth.WriteJSONError(w, http.StatusBadRequest, "invalid_param", err.Error())
		return
	}
	source := strings.TrimSpace(q.Get("source"))

	cacheKey := fmt.Sprintf("%s?%s", r.URL.Path, r.URL.RawQuery)
	s.serveCachedRequestQuery(w, r, cacheKey, func(ctx context.Context) (any, error) {
		return s.queryRequestRecent(ctx, source, statusClass, hasStatusClass, limit)
	})
}

func (s *Server) queryRequestRecent(ctx context.Context, source string, statusClass int, hasStatusClass bool, limit int) (*RequestRecentResponse, error) {
	resp := &RequestRecentResponse{
		Source:      source,
		StatusClass: statusClass,
		Limit:       limit,
		Rows:        make([]RequestRecentRow, 0),
	}
	if !hasStatusClass {
		resp.StatusClass = 0
	}
	if s.metricsDB == nil || s.metricsDB.RO == nil {
		return resp, nil
	}
	sourceID, err := s.resolveRequestSourceID(ctx, source)
	if err != nil {
		return nil, err
	}
	if sourceID == -1 {
		return resp, nil
	}

	b := &requestSQLBuilder{}
	if sourceID != 0 {
		b.add("r.source_id = ?", sourceID)
	}
	if hasStatusClass {
		b.add("r.status / 100 = ?", statusClass)
	}
	query := `SELECT r.ts, COALESCE(s.value, ''), r.method, COALESCE(rt.value, 'other'),
	       r.status, r.duration_ms, r.ip, COALESCE(ua.value, '')
	FROM req_raw r
	LEFT JOIN req_dict s ON s.id = r.source_id AND s.kind = 1
	LEFT JOIN req_dict rt ON rt.id = r.route_id AND rt.kind = 2
	LEFT JOIN req_dict ua ON ua.id = r.ua_id AND ua.kind = 3` + b.where() + `
	ORDER BY r.ts DESC, r.id DESC LIMIT ?;`
	rows, err := s.metricsDB.RO.QueryContext(ctx, query, append(b.args, limit)...)
	if err != nil {
		return nil, fmt.Errorf("query recent requests: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var ts int64
		var sourceName, route string
		var method, status int
		var duration int64
		var ip, ua string
		if err := rows.Scan(&ts, &sourceName, &method, &route, &status, &duration, &ip, &ua); err != nil {
			return nil, fmt.Errorf("scan recent request: %w", err)
		}
		resp.Rows = append(resp.Rows, RequestRecentRow{
			TS:         time.Unix(ts, 0).UTC().Format(time.RFC3339),
			Source:     sourceName,
			Method:     methodName(method),
			Route:      route,
			Status:     status,
			DurationMS: duration,
			IP:         ip,
			UserAgent:  ua,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate recent requests: %w", err)
	}
	return resp, nil
}
