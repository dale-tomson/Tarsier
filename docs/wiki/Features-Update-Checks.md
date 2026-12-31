# Update Checks & Upgrades

Tarsier can check GitHub Releases for a newer version and show a notice in the UI. It never downloads, installs, or executes updates; upgrading remains an explicit operator action.

---

## How the checker works

- Default state: **enabled**.
- Default interval: **24 hours** (minimum allowed: **1 hour**).
- Default repository: `dale-tomson/Tarsier`.
- On startup the first check is delayed by about 30 seconds.
- It makes one outbound HTTPS `GET` to the GitHub Releases API (`/repos/<repo>/releases/latest`) with a `User-Agent` identifying Tarsier.
- Request timeout: 10 seconds; maximum response size: 64 KiB; redirects capped at 3.
- ETag support reduces API usage on repeated checks.
- Draft and prerelease versions are ignored.
- The latest known status is persisted in `config.db` `kv` (`update_status`) so it survives restarts.

Network failures are recorded in the status `error` field and surfaced, but do not affect alerting or collection.

---

## Configuration

```yaml
update_check:
  enabled: true
  interval: "24h"
  repo: "dale-tomson/Tarsier"
```

- `interval` must be at least `1h`.
- `repo` must be `owner/name`.
- The section is editable at runtime via **Settings → Update Check** or `/api/v1/settings/update_check`, but changes are **startup-only** and reported in `restart_required`.
- To turn it off in air-gapped or egress-restricted environments set `enabled: false`. No outbound calls are made when disabled.

---

## Status in health and UI

`GET /api/v1/system/health` includes an `update` object:

```json
{
  "current": "v0.5.7",
  "latest": "v0.5.8",
  "url": "https://github.com/dale-tomson/Tarsier/releases/tag/v0.5.8",
  "update_available": true,
  "checked_at": "2026-12-31T03:00:00Z",
  "error": ""
}
```

When `update_available` is true, the web UI shows a banner with the new version and a link to the release page. The banner is informational only.

The health response always includes the raw update status when the checker is configured, even if no newer version exists.

### Manual check

`POST /api/v1/system/update-check` triggers an immediate check:

- Returns the current `UpdateStatus` on `200`.
- Rate-limited to **once per minute**; within that window returns `429 rate_limited` with `Retry-After: 60`.
- Returns `503 update_check_disabled` when the checker is disabled or unavailable.
- Returns `503 update_check_unavailable` for invalid running version or repository configuration.

See [System & Updates API](API-System).

---

## Upgrades

Upgrading is manual. Typical options:

- **Docker Compose:** update the image tag in your compose file and run `docker compose pull && docker compose up -d`.
- **Binary:** download the release binary or build from source, then replace the binary and restart the service.
- **From source:** `make build` (or `CGO_ENABLED=0 go build`) and restart.

Before upgrading:

1. Review [Release Notes](Release-Notes) for behavior changes, especially schema/settings changes.
2. Back up `<storage.path>/config.db`, `metrics.db`, and `logs/` if the history matters.
3. Check whether new options require startup-only changes (for example `ingest.enabled`).
4. Confirm the new version via `./tarsier -version` or `GET /api/v1/system/health`.

There is no automatic download or auto-update mechanism by design.

---

## Privacy and security

- The only data sent is the HTTPS request to GitHub; no telemetry or identifying data is transmitted beyond the standard request and Tarsier User-Agent.
- Disable `update_check.enabled` if outbound access to `api.github.com` is not permitted.
- The checker follows at most 3 redirects and refuses oversized responses.

---

## Troubleshooting

- **Banner never appears:** check health `update.update_available`, `update.error`, `update.checked_at`, and confirm the running version is a comparable semver tag.
- **Manual check returns 429:** wait for the 60-second limit; `Retry-After` is provided.
- **Manual check returns 503 disabled:** `update_check.enabled` is false; re-enable and restart.
- **Status shows an error:** network egress or GitHub availability issue; error text is sanitized in status.
- **Prerelease not shown:** by design, only stable releases are considered.

---

## Related pages

- [System & Updates API](API-System)
- [Runtime Settings](Features-Runtime-Settings)
- [Release Notes](Release-Notes)
- [Setup & Configuration](Setup-Configuration)
- [Troubleshooting](Operations-Troubleshooting)
