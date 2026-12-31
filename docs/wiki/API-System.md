# System & Updates

Endpoints for liveness, sanitized active configuration, runtime health, configuration reload, and update checks. For request/response schemas see [`docs/openapi.yaml`](https://github.com/dale-tomson/Tarsier/blob/main/docs/openapi.yaml). For background behavior see [Update Checks & Upgrades](Features-Update-Checks) and [Configuration Model & Reload](Setup-Configuration).

---

## Liveness probe

`GET /healthz` — public, no auth. Returns `{ "status": "ok" }`.

Use this for container or load-balancer probes. It does not touch the databases or check update status.

---

## System configuration

`GET /api/v1/system/config` returns the effective configuration with secrets redacted, including SMTP credentials and Discord webhook URLs. It also reports non-secret notifier settings, retention, cleanup, ingest, and update-check sections.

The response is intentionally read-only; mutate supported sections through [Runtime Settings API](API-Settings) or edit YAML and reload.

---

## System health

`GET /api/v1/system/health` returns the operational state used by the dashboard:

- `status`, `version`, `go_version`, `uptime_seconds`, `started_at`
- `databases` — path and status for `config.db` and `metrics.db`
- `memory` — Go runtime alloc/system figures
- `heartbeat` — alert evaluator heartbeat, when configured
- `update` — latest update-check status (see below)
- `storage` — logs directory bytes/chunk count and SQLite byte, WAL, and freelist sizes
- `cleanup_warning` — active warning when report delivery or cleanup failed
- `ingest` — request ingest worker counters (`accepted`, `rejected_full`, `poison`, `rows_written`, `lag_bytes`) when request telemetry is wired
- `log_evaluator_dropped` — count of log-evaluator drops

Updating status example:

```json
{
  "update": {
    "current": "v0.5.5",
    "latest": "v0.6.0",
    "url": "https://github.com/dale-tomson/Tarsier/releases/tag/v0.6.0",
    "update_available": true,
    "checked_at": "2026-12-31T03:00:00Z",
    "error": ""
  }
}
```

The `update` field is omitted when update checks are disabled (`update_check.enabled: false`) or the checker is not configured; when enabled it is present even before the first check succeeds (`checked_at` empty, `error` maybe set).

---

## Manual update check

`POST /api/v1/system/update-check`

Returns the current update status on `200`. It is limited to one run per minute per process:

| Status | Code | Meaning |
|---|---|---|
| `200` | — | Fresh `UpdateStatus` |
| `429` | `rate_limited` | Called again within 60 seconds; `Retry-After: 60` |
| `503` | `update_check_disabled` | Checker disabled or unavailable |
| `503` | `update_check_unavailable` | Disabled, invalid running version, or invalid repo configuration |
| `500` | `update_check_failed` | GitHub request failed unexpectedly |

The check makes one outbound HTTPS request to GitHub Releases. It never downloads or installs anything.

---

## Reload configuration

`POST /api/v1/system/reload` reloads `tarsier.yaml` from disk (with stored database overrides applied), validates it, and applies it. Response:

```json
{
  "config": { "...": "sanitized effective configuration" },
  "restart_required": ["ingest.enabled"]
}
```

- Live fields (retention, notifier public fields, ingest retention) are applied immediately and query caches are invalidated.
- Startup-only fields (for example `update_check.*` and most `ingest.*`) are returned in `restart_required`.
- Invalid YAML or validation failures return `400 config_invalid` and leave the previous configuration active.

Use `tarsier -test-config -config <path>` beforehand to validate changes without opening databases.

---

## Runtime settings and cleanup

- Settings endpoints are documented in [Runtime Settings API](API-Settings).
- Cleanup endpoints are documented in [Cleanup & Reports API](API-Cleanup).

---

## Related pages

- [API Overview](API-Endpoints)
- [Runtime Settings API](API-Settings)
- [Cleanup & Reports API](API-Cleanup)
- [Update Checks & Upgrades](Features-Update-Checks)
