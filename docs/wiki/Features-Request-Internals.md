# How Request Telemetry Works

This page explains the request ingest internals: spool segments, worker cursor, dictionary, route normalization, User-Agent classification, hourly and daily rollups, and how cleanup interacts with them. It is intended for operators debugging lag, disk growth, or missing data, and for contributors.

---

## Pipeline

```text
POST /api/v1/ingest/requests
  -> auth + rate limit + body/batch limits + per-record validation
  -> append normalized JSON lines to <storage.path>/ingest/segments/NNNNNNNNNN.log
  -> 202 Accepted
  -> worker polls spool (250ms default in server wiring)
  -> batch transaction in metrics.db:
       - resolve/insert dictionary IDs (bounded)
       - insert req_raw rows
       - advance ingest_cursor (segment, offset) in config.db? see below
  -> rollup engine aggregates closed hours into req_1h
  -> daily rollup aggregates closed local days into req_1d
  -> retention cleanup prunes tiers and unused dictionary rows
```

---

## Spool

- Append-only segment files live under `<storage.path>/ingest/`.
- Segments roll at `ingest.segment_max_bytes` (default 8 MiB).
- Total spool bytes are bounded by `ingest.max_spool_bytes` (default 256 MiB, must be at least twice the segment size).
- When an append would exceed the cap, ingest returns `503` with `Retry-After: 5`.
- Only complete lines are processed. The current segment is appended to by handlers and read by the worker; a segment is removed once fully consumed.

The spool decouples HTTP ingest latency from SQLite writes and preserves bursts across short SQLite stalls.

---

## Worker and exactly-once cursor

- The worker reads spool lines in batches and writes raw rows plus the cursor position in a single transaction.
- The cursor (`ingest_cursor`, id 1: `segment`, `offset`) records the last committed position, so a restart resumes from the last committed line rather than replaying rows.
- A crash after advancing the cursor but before deleting the consumed segment can leave one stale segment; startup removes the previous segment defensively.
- Unreadable or invalid spool lines (poison records) are skipped and counted as `poison` so one bad line cannot block the queue forever.
- Transient write errors leave the cursor unchanged and retry on the next poll.

Worker counters are exposed under `ingest` in `GET /api/v1/system/health`: `accepted`, `rejected_full`, `poison`, `rows_written`, `lag_bytes`.

`ingest.max_raw_rows` trims the oldest raw rows in bounded batches to keep `metrics.db` within its size budget.

---

## Dictionary and normalization

`req_dict` stores source, route, and User-Agent label strings so rollups can reference compact IDs. Cardinality is bounded:

- `ingest.max_routes` (default 500) distinct normalized routes per source; routes beyond the cap map to a shared `other` route for that source.
- Source and UA label tables are bounded as well; UA labels are capped at 64 bytes after classification.
- Dictionary entries unused after cleanup are pruned.

### Route normalization

`NormalizeRoute` processes the raw path in place:

1. Strips query string and fragment (`?`, `#`).
2. Splits path segments; skips empty segments.
3. Replaces dynamic segments (numeric IDs, UUIDs, and similar tokens) with `:id`.
4. Keeps at most 8 path segments.
5. Limits the result to 128 bytes, truncating without leaving a dangling separator.
6. Avoids storing unbounded raw paths.

### User-Agent classification

`ClassifyUA` inspects the raw string and maps it to:

- a compact UA label (max 64 bytes), for example `browser:chrome`, `mobile:ios:iphone`, `cli:curl`, `bot:...`, or `other:unknown`
- a family enum used for client breakdown charts: browser, mobile, CLI, bot, other

Raw User-Agent strings are truncated to 256 bytes and stored only on raw rows. Hourly and daily rollups keep only the label/family.

### Record validation at the worker

The worker re-validates each spooled record before writing, which protects against corrupted or hand-edited spool files. Records that fail validation are skipped and counted as poison.

---

## Rollups

### Hourly (`req_1h`)

- Aggregates closed hours from `req_raw` by hour, source, method, route, status class, and UA family.
- Stores count, error count, duration sum/min/max, and a **12-bucket latency histogram** encoded as 12 little-endian uint32 values.
- Progress watermark `ingest_rolled_1h` is stored in `config.db` `kv`.
- A bucket is only rolled up after its hour has closed, so late-arriving raw records for the current hour are still included.

### Daily (`req_1d`)

- Aggregates closed local days (using the configured server timezone) from `req_1h`.
- Stores the same counters and merged histograms.
- Progress watermark `ingest_rolled_1d` is stored in `config.db` `kv`.

### Histogram percentiles

Latency histograms use 12 buckets with fixed millisecond upper bounds plus an overflow bucket. Percentiles merge histograms element-wise and estimate quantiles by linear interpolation inside the selected bucket. This is what powers p50/p95/p99 on hourly and daily queries.

---

## Cleanup interaction

Request retention is configured with `ingest.retention.raw`, `hourly`, and `daily` (`raw <= hourly <= daily`).

- `req_1h` and `req_1d` rows older than their cutoffs are deleted in batches.
- `req_raw` deletion is **gated by the completed hourly rollup watermark**: the effective cutoff is clamped to `watermark + 1 hour`.
- If no watermark exists, no raw rows are deleted. This prevents cleanup from dropping raw requests that have not yet been rolled into hourly rollups.
- After daily purges, `req_dict` entries that are no longer referenced are pruned.

See [Retention & Cleanup](Operations-Retention) for the full cleanup sequence and report behavior.

---

## Related pages

- [Ingest & API Keys](Features-Request-Ingest)
- [Analytics & Queries](Features-Request-Analytics)
- [Privacy & Data Handling](Operations-Privacy)
- [Retention & Cleanup](Operations-Retention)
- [Operational Limits](Operations-Limits)
