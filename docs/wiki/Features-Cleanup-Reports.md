# Cleanup Reports & Dry Run

Tarsier runs a scheduled retention cleanup cycle that prunes expired logs, metrics, container events, alert events, sessions, and request telemetry. Before deleting data it generates a pre-cleanup digest report summarizing what is about to be removed. You can also run a manual cleanup or a dry run from the UI or API.

---

## Scheduled cleanup

Configured under `cleanup`:

```yaml
cleanup:
  schedule: "0 3 * * *"     # 5-field cron, UTC
  batch_size: 5000          # rows per delete transaction
  batch_pause: "50ms"       # pause between batches
  report:
    enabled: true
    channels: ["discord", "email"]
    min_attempts: 2
    retry_delay: "10m"
    on_failure: "proceed"   # proceed | block
    top_patterns: 20
    sample_lines_per_pattern: 2
    format: "text"          # text | html
    template: ""            # optional custom Go template path
    max_attachment: "8MiB"
```

A cycle:

1. Computes a retention plan from configured horizons.
2. Builds a pre-cleanup report (if enabled) from expired log chunks and database windows.
3. Delivers the report to configured channels if enabled.
4. Prunes expired data in bounded batches, unless report delivery failed with `on_failure: block`.
5. Enforces emergency caps (`storage.logs_max_size`, `storage.metrics_max_size`).
6. Runs database maintenance (WAL checkpoint, vacuum, optimize) and prunes sessions.
7. Records run history and the report body in `config.db`.

Only one cycle can run at a time; concurrent triggers return `409`.

---

## What the report contains

- Generated time, dry-run flag, window start/end, and total bytes/lines to reclaim
- Totals for logs, warnings, and errors
- Per-source log digests with file count, line counts, error/warn counts, and reclaimed bytes
- Top normalized error patterns (dynamic values such as UUIDs, IPs, and timestamps normalized before grouping) with sample log lines
- Container lifecycle activity (restarts, OOM kills, dies)
- Metric min/avg/max/count summaries for expiring series
- Expiring counts for alerts, container events, and request telemetry (`request_raw_rows`, `request_1h_rows`, `request_1d_rows`)
- Truncation note when report item caps are hit

Report format options:

- `text` — plain text, suitable for Discord and attachments
- `html` — sandboxed HTML for email and in-UI viewing
- Custom Go template path via `cleanup.report.template` (use the template download endpoint as a starting point)

---

## Cleanup UI

From **Settings**:

- **Dry Run** previews the retention plan without deleting data.
- **Run Cleanup** starts a manual cycle.
- **Reload Config** triggers a configuration reload.
- **Cleanup History** lists past runs with trigger, dry-run flag, status, logs/metrics/events deleted, bytes reclaimed, and report status.
- **View Report** opens the stored report (HTML or text) in a sandboxed modal.
- **Download Template** retrieves the active report template.

See the [Walkthrough](Walkthrough#8-settings) for a screenshot of the report modal.

---

## Cleanup API

| Endpoint | Purpose |
|---|---|
| `GET /api/v1/system/cleanup/history?limit=20` | List recent cleanup runs |
| `GET /api/v1/system/cleanup/{id}/report?format=html\|text\|json` | Fetch a run's report |
| `POST /api/v1/system/cleanup/run` | Trigger manual cleanup or dry run |
| `GET /api/v1/system/cleanup/template` | Download active report template |
| `POST /api/v1/system/cleanup/preview` | Preview deletion impact without running |

See [Cleanup & Reports API](API-Cleanup) for request/response details.

---

## Limits and behavior

- Batch size and pause bound SQLite lock duration; defaults are 5000 rows and 50 ms.
- `top_patterns` (default 20) and `sample_lines_per_pattern` (default 2) bound report construction work.
- `max_attachment` (default 8 MiB) bounds email attachment size.
- `on_failure: block` aborts deletion for the cycle if the report cannot be delivered after retries; `proceed` deletes anyway.
- Cleanup warnings (such as report delivery failure) surface in `GET /api/v1/system/health` under `cleanup_warning`.
- If no hourly rollup watermark exists, cleanup will not delete `req_raw` rows. See [How Request Telemetry Works](Features-Request-Internals).

---

## Troubleshooting

- **Cleanup blocked:** report delivery failed and `on_failure: block`; fix notifiers or switch to `proceed`.
- **Reports not delivered:** check `cleanup.report.enabled`, `channels`, and notifier config. Local history still records run results.
- **Manual run returns 409:** a scheduled or manual cycle is already running.
- **Report empty or truncated:** `top_patterns`/`sample_lines_per_pattern` caps or report item limits; see `truncation_note`.
- **Custom template not applied:** verify path is readable by the Tarsier process and the template syntax is valid.

---

## Related pages

- [Retention & Cleanup](Operations-Retention)
- [Cleanup & Reports API](API-Cleanup)
- [Notification Channels](Features-Notification-Channels)
- [Privacy & Data Handling](Operations-Privacy)
- [Operational Limits](Operations-Limits)
