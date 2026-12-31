# Cleanup & Reports API

Endpoints for cleanup history, stored pre-cleanup reports, manual runs and dry runs, template download, and template preview. Schemas are in [`docs/openapi.yaml`](https://github.com/dale-tomson/Tarsier/blob/main/docs/openapi.yaml); behavior and configuration are covered in [Cleanup Reports & Dry Run](Features-Cleanup-Reports).

All endpoints require the dashboard session cookie. Cleanup deletes expired logs, metric rollups, container/alert events, and request telemetry tiers.

---

## History

`GET /api/v1/system/cleanup/history?limit=20`

Returns newest-first cleanup runs. `limit` defaults to 20, must be positive, and is capped at **200**. Each item contains `id`, `trigger` (`scheduled`/`manual`/`emergency`), `dry_run`, timestamps, `duration_ms`, counts (`logs_deleted`, `metrics_deleted`, `events_deleted`), `bytes_reclaimed`, `report_status`, `report_detail`, and `status` (`completed`/`blocked`/`failed`).

---

## Report

`GET /api/v1/system/cleanup/{id}/report`

Returns the stored report for a run as JSON:

```json
{
  "id": 12,
  "trigger": "scheduled",
  "dry_run": false,
  "started_at": "2026-12-31T03:00:00Z",
  "report_format": "html",
  "report_status": "sent",
  "report_body": "<!DOCTYPE html>…"
}
```

`report_format` is inferred from the stored body (`html` or `text`). The web UI opens it in a sandboxed modal; treat the HTML as untrusted and do not inject it into other pages. Unknown IDs return `404 not_found`, non-numeric IDs return `400 invalid_id`.

---

## Run cleanup or dry run

`POST /api/v1/system/cleanup/run` or `POST /api/v1/system/cleanup/run?dry_run=true`

- `dry_run=true` computes the plan and report without deleting data or delivering reports.
- `dry_run` must be a valid boolean (`400 invalid_param` otherwise).
- Returns a `CleanupRunResult` with `id`, `trigger: "manual"`, timestamps, counts, `report_status`, `report_format`, `report_body`, `report` (the structured digest), and optional `delivery`.
- `409 cleanup_in_progress` when a scheduled or manual run is already active.
- A manual run can take longer than normal write timeouts; the handler extends the write deadline to 5 minutes.

```bash
curl -fsS -b cookies.txt -X POST \
  'http://127.0.0.1:8080/api/v1/system/cleanup/run?dry_run=true'
```

---

## Template download

`GET /api/v1/system/cleanup/template`

- Default: returns the built-in plain-text template as `tarsier-report-default.txt`.
- `?format=html`: returns the built-in HTML template as `tarsier-report-default.html`.

This downloads the *built-in* template, not the custom template configured in YAML.

---

## Template preview

`POST /api/v1/system/cleanup/preview` with `{"format":"text"|"html","template":"..."}`.

Validates and renders a candidate Go template against a live retention plan (falling back to sample data). The preview supplies helpers `formatBytes` and `add` and the fields of the pre-cleanup report structure.

- `200` returns `{"rendered":"..."}`.
- `400 template_syntax_error` for parse failures, `400 template_execution_error` for execution failures.

---

## Related pages

- [Cleanup Reports & Dry Run](Features-Cleanup-Reports)
- [Retention & Cleanup](Operations-Retention)
- [API Overview](API-Endpoints)
- [System & Updates](API-System)
