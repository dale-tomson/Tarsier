# Operational Limits

Tarsier is designed for a single server under a strict resource envelope. Each subsystem has explicit bounds so a busy app, a large log volume, or a long history cannot grow memory or CPU without limit. This page collects the limits operators should know; exact YAML keys are in [Full YAML Breakdown](Setup-YAML-Reference).

---

## Runtime budget

| Budget | Target |
|---|---|
| Container memory ceiling | `< 256 MB` cgroup limit |
| Go memory limit | `GOMEMLIMIT=200MiB` recommended |
| Normal RSS | `60–120 MB` |
| CPU idle/normal | `< 5%` of one core (`0.1–0.5` CPU envelope) |
| Build/runtime | `CGO_ENABLED=0`, pure-Go SQLite, no Node.js toolchain |

If you lower the container memory limit, lower `GOMEMLIMIT` proportionally. See [Host Monitoring](Features-Host-Monitoring) and [Container Monitoring](Features-Container-Monitoring) for collector cadence and storage behavior.

---

## HTTP and API limits

- Server timeouts: read header 5s, read 15s, write 30s, idle 60s. Manual cleanup extends the write deadline to 5 minutes.
- Default request body cap: **1 MiB**.
- Login body: **4 KiB**.
- Settings body: **64 KiB**.
- Ingest API key body: **4 KiB**.
- Log search `q`: 512 bytes; page `limit`: 1–1000 (default 200); context window: 0–500 lines before/after.
- Alert rule preview: `matched_targets` capped at 25; server timeout 10s; UI timeout 15s.
- Alert history: default limit 200; keyset cursor.
- Cleanup history: default 20, capped at 200.

Rate limits:

- Login failures per client IP: `auth.max_login_attempts` (default 5), lockout `auth.lockout` (default 15m).
- Ingest authentication failures per client IP: `429` with `Retry-After`.
- Manual update check: once per minute (`429` + `Retry-After: 60`).

---

## Database and disk limits

- `config.db` and `metrics.db` are the only SQLite databases. Each has a single writer goroutine and dedicated read pool.
- SQLite page cache caps: `-512 KiB` for `config.db`, `-2000 KiB` for `metrics.db`. `WAL`, `synchronous=NORMAL`, `busy_timeout=5000`, `temp_store=MEMORY`, `auto_vacuum=INCREMENTAL`.
- `storage.logs_max_size` (default `3GiB`): physical cap on log chunks; exceeding it triggers emergency eviction toward 90% of the cap.
- `storage.metrics_max_size` (default `256MiB`): soft budget for `metrics.db`.
- Request raw rows: `ingest.max_raw_rows` (default 2,000,000); older rows trimmed in bounded batches.
- Request spool: segments of `ingest.segment_max_bytes` (default 8 MiB), total `ingest.max_spool_bytes` (default 256 MiB, must be at least `2 * segment_max_bytes`). Full spool returns `503` with `Retry-After: 5`.
- Route dictionary: `ingest.max_routes` (default 500) normalized routes per source; overflow maps to `other`.

---

## In-memory caches

| Key | Default | Validation range | Bound |
|---|---|---|---|
| `cache.max_sources` | `50` | `1–10000` | Distinct log/metric sources tracked |
| `cache.log_tail_lines` | `150` | `50–2000` | Hot log lines per source |
| `cache.metric_max_series` | `2000` | `100–20000` | Hot metric series |
| `cache.metric_ring_points` | `60` | `30–360` | Ring points per series |
| `cache.overview_ttl` | `3s` | positive duration | Overview response cache |
| `cache.query_ttl` | `3s` | positive duration | Range query cache |

Metric query limits: `raw`/`10s` span ≤ 24h, `1m` ≤ 7d, `5m`/`auto` ≤ 30d, at most 10,000 points; future timestamps clamped to `now + 60s`.

Alert preview limits: 25 matched targets, 10s server timeout.

Request queries: raw/hourly ≤ 2,000 hourly buckets, daily ≤ 5 years, ≤ 2,000 result buckets, 200,000 aggregate rows scanned, 1,000 sources, 5,000 route groups, `limit` ≤ 200, 15s compute timeout, 2s cache TTL.

---

## Alert and ingest limits

- Alert rules: maximum **250**; name ≤ 120 characters; log pattern ≤ 512 bytes; `for_sec` 0–86400; `cooldown_sec` 0–604800; log `window_sec` 10–86400; threshold 1–10000; `min_level` 0–5.
- Request ingest: ≤ 500 records per request, 1 MiB body; `source` ≤ 128 bytes; `path` ≤ 512 bytes after stripping query/fragment; `user_agent` truncated to 256 bytes; route normalized to ≤ 8 segments and ≤ 128 bytes; UA label ≤ 64 bytes; status 100–599; `duration_ms` ≥ 0; future skew > 5 minutes rejected; records older than raw retention rejected; `0 < sample_rate <= 1`.
- Ingest API keys: up to **50** active; name/source ≤ 128 bytes; secret shown once, SHA-256 stored.
- Update check: interval minimum **1h**; request timeout 10s; response cap 64 KiB; max 3 redirects.

---

## Cleanup and reporting limits

- Cleanup batch size default 5000 rows; pause default 50 ms between batches.
- Scheduled cleanup default `0 3 * * *` (UTC).
- Report `top_patterns` default 20; `sample_lines_per_pattern` default 2; `max_attachment` default 8 MiB; delivery attempts default `min_attempts: 2` with `retry_delay: 10m`; `on_failure` `proceed` or `block`.
- One cleanup cycle at a time; concurrent runs return `409 cleanup_in_progress`.

---

## Related pages

- [Retention & Cleanup](Operations-Retention)
- [Privacy & Data Handling](Operations-Privacy)
- [Troubleshooting](Operations-Troubleshooting)
- [Full YAML Breakdown](Setup-YAML-Reference)
- [Runtime Settings](Features-Runtime-Settings)
