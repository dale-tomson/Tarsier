# Retention & Cleanup

Retention decides how long each data class stays on disk; cleanup performs the deletions in bounded batches and enforces physical storage caps. This page explains what gets deleted and when. Step-by-step cleanup/report UI and scheduling details are in [Cleanup Reports & Dry Run](Features-Cleanup-Reports); request-specific tier mechanics are in [How It Works](Features-Request-Internals).

---

## Retention schedule

### Logs

- Chunks and index files older than `retention.logs` (default `7d`) are removed by the scheduled cleanup.
- Logs are stored per source as daily Zstd chunk files plus `.idx` files under `<storage.path>/logs/<source_id>/`.
- If total log storage exceeds `storage.logs_max_size` (default `3GiB`), emergency eviction removes oldest data toward 90% of the cap.

### Metrics

| Data | Retention key | Default |
|---|---|---|
| Raw 10-second samples | `retention.metrics_raw` | `24h` |
| 1-minute rollups | `retention.metrics_1m` | `7d` |
| 5-minute rollups | `retention.metrics_5m` | `30d` |
| Daily rollups | `retention.metrics_1d` | `90d` |
| Exited container metadata/events | `retention.containers_exited` | `6h` |

`storage.metrics_max_size` (default `256MiB`) is a soft physical budget for the database.

### Request telemetry

| Tier | Retention | Default | Notes |
|---|---|---|---|
| `req_raw` | `ingest.retention.raw` | `7d` | Raw per-request rows with IP and UA label |
| `req_1h` | `ingest.retention.hourly` | `30d` | Hourly aggregates and latency histogram |
| `req_1d` | `ingest.retention.daily` | `1825d` | Local-day aggregates |

Rules enforced by configuration validation: `raw <= hourly <= daily`.

**Raw deletion safeguard:** cleanup deletes `req_raw` rows only up to the durable `ingest_rolled_1h` watermark, meaning rows that have been rolled into `req_1h`. If no watermark exists, cleanup leaves raw rows alone. This prevents losing raw data during a worker outage or before aggregation completes. The hourly and daily tiers are pruned by their own retention ages. Unused request dictionary entries are removed when no tier references them.

Request sanitization/retention and privacy details: [Privacy & Data Handling](Operations-Privacy).

---

## Events and sessions

- Container lifecycle events and alert history events are pruned against the cleanup cutoff windows in `config.db`.
- Exited container records disappear after `retention.containers_exited`.
- Expired login sessions are pruned during cleanup.

---

## Cleanup cycle

The scheduled cleanup runs on `cleanup.schedule` (default `0 3 * * *`, UTC) and can also be triggered from the UI or `POST /api/v1/system/cleanup/run`. Only one cycle runs at a time.

1. Compute retention plan from the effective configuration.
2. Build the pre-cleanup digest report (if `cleanup.report.enabled`).
3. Deliver the report to configured channels (for non-dry runs); retries apply; `on_failure: block` stops deletion if delivery fails, `proceed` continues.
4. Delete expired data in batches (`cleanup.batch_size` rows, `cleanup.batch_pause` delay).
5. Enforce physical caps for logs and metrics.
6. Run SQLite maintenance (WAL checkpoint, optimize/vacuum as needed) and prune sessions.
7. Record run history and report in `config.db`.

A dry run performs planning and report generation without deleting data or delivering reports.

---

## Changing retention at runtime

The `retention` section and `ingest.retention` are live-editable through **Settings → Runtime Settings**, `PUT /api/v1/settings/retention`, or `PUT /api/v1/settings/ingest`. Changes apply immediately and query caches are invalidated. Other `ingest.*` fields require restart.

Saved sections replace the YAML section completely. Use **Reset to YAML** or `DELETE /api/v1/settings/{section}` to revert. See [Runtime Settings](Features-Runtime-Settings).

Retention shortens data availability; increasing values does not restore already-deleted data.

---

## Related pages

- [Cleanup Reports & Dry Run](Features-Cleanup-Reports)
- [Cleanup & Reports API](API-Cleanup)
- [How Request Telemetry Works](Features-Request-Internals)
- [Settings: Retention & Cleanup](API-Settings)
- [Operational Limits](Operations-Limits)
