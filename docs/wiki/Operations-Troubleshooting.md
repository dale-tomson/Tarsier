# Troubleshooting

Use `GET /api/v1/system/health` and container logs first, then consult the subsystem sections below. Each feature page also has a focused troubleshooting section.

---

## Startup and configuration

- **Container exits immediately:** check logs for missing `TARSIER_ADMIN_PASSWORD_HASH` or `TARSIER_SESSION_SECRET`, a malformed YAML key (strict unknown-field validation), or invalid values. Run `tarsier -test-config -config /config/tarsier.yaml` inside the same config context.
- **`configuration reload failed`:** YAML reload uses the same validation as startup and leaves the previous config active. Fix the reported key or value and retry.
- **Unexpected value after restart:** a saved runtime setting in `config.db` overrides YAML sections as a whole. Check **Settings → Runtime Settings** or `GET /api/v1/settings` and reset to YAML if needed.
- **YAML has `alerts:`:** startup fails. Alert rules live in `config.db` via the UI/API, not YAML.
- **Config file not found:** resolution order is `-config` flag, `TARSIER_CONFIG`, `/config/tarsier.yaml` (if present), then `./tarsier.yaml`.
- **Changes require restart:** the settings API and reload response return `restart_required` for startup-only keys (`server.*`, `storage.path`, `auth.*`, collectors, cache, cleanup schedule/batches, `update_check.*`, most `ingest.*`).

---

## Authentication and sessions

- **`401` on API calls:** refresh the session by logging in; cookies expire after `auth.session_ttl`. Scripts need a cookie jar (`curl -c`/`-b`).
- **`403 csrf_rejected` on `POST`/`PUT`/`DELETE`:** your client sent a cross-origin `Origin` or `Sec-Fetch-Site`. Make `Origin` match the reachable host or `server.base_url`; `curl` usually sends neither header.
- **`429` on login:** IP lockout after `auth.max_login_attempts` failures. Wait `auth.lockout` or restart if needed.
- **Rate limiting sees the proxy IP:** configure `server.trusted_proxies` for your reverse proxy and set `server.base_url`.
- **Sessions do not survive restart:** set a fixed `TARSIER_SESSION_SECRET` (32+ bytes).

---

## Host and container monitoring

- **Host panels empty in Docker:** mount `/proc`→`/host/proc`, `/sys`→`/host/sys`, `/`→`/host/root` read-only and set `HOST_PROC`, `HOST_SYS`, `HOST_ROOT`.
- **Docker shows disconnected:** it is usually the socket path or permissions. On Linux, ensure the bind mount and socket group access; on Docker Desktop the host telemetry reflects the VM, not the macOS/Windows host.
- **No container metrics:** verify `docker.enabled`, `docker.collect_metrics`, `docker.socket`, and include/exclude filters. If `collect_logs` is disabled, no container log sources appear.
- **Missing exited containers:** they are pruned after `retention.containers_exited` (default 6h).
- **Metrics query returns `invalid_param`:** check that `from < to`, the step span limits (`raw` 24h, `1m` 7d, `5m`/`auto` 30d), and the metric name.

---

## Logs

- **Source missing:** ensure the container is running and matched by `docker.include`/`exclude` with `docker.collect_logs: true`, or that the host file path exists and is readable by the Tarsier process.
- **Query returns no data:** log search is single-source. Confirm `source` is the numeric ID or exact source name, and check `from`/`to` or relative ranges.
- **Invalid regex or query errors:** patterns are limited to 512 bytes; verify the regex when `regex=true`.
- **Context fails:** `id` must come from a log entry returned by `/api/v1/logs` for the same source; `before`/`after` must be 0–500.
- **Disk filling:** check `storage.logs_max_size` and `retention.logs`, and confirm cleanup is running (`cleanup.schedule`). Emergency eviction triggers when the log cap is exceeded.

---

## Alerts and notifications

- **Rule cannot fire:** check `for_sec` and live state (`PENDING` needs the condition sustained); confirm the rule is enabled and target matches the entity.
- **Preview times out:** preview is bounded at 10 seconds server-side and 25 matched targets; narrow the target.
- **Channel warning on rule:** `channel_warnings` lists channels used by the rule that are not fully configured (missing webhook URL or SMTP settings).
- **Test notification `502`:** verify SMTP credentials/port/security or Discord webhook URL and outbound access; a 15s send timeout applies.
- **Duplicate or missing notifications:** outbox retries failed notifications with backoff; check logs and system health heartbeat status.

---

## Request telemetry

- **`404 ingest_disabled`:** set `ingest.enabled: true` and restart Tarsier.
- **`401` from ingest:** use `Authorization: Bearer tsr_...`; session cookies are rejected. Ensure the key is not revoked.
- **`403 source_forbidden`:** the key is source-bound; send only records matching its `source` or use an unbound key.
- **`503 spool_full` with `Retry-After: 5`:** ingest is backpressured because the worker has not drained the spool. Check `ingest` counters in `/api/v1/system/health`, especially `lag_bytes` and `poison`, and raise `ingest.max_spool_bytes` only if disk and worker throughput allow.
- **`503 ingest_unavailable`:** ingest is not wired or the spool is closed (often startup-only `ingest.enabled` changed without restart).
- **Some records rejected:** inspect `errors` (first 10). Common causes: status outside 100–599, negative duration, invalid IP, timestamp more than 5 minutes ahead or older than raw retention, source/path over length limits.
- **Requests page empty:** ingest may be disabled or idle, the range may precede available data, or the source filter is wrong. Request rollups run periodically; allow a few seconds to a minute for recent raw data to appear in hourly views.
- **"narrow the time range":** the query exceeded a bucket or 200,000-row scan limit. Use a shorter range or a coarser tier/group.
- **Clients/IPs empty:** those panels read raw rows only; they disappear after raw retention expires or `max_raw_rows` trims them.
- **`group=week|month|year` rejected:** use the daily tier (or a range that auto-selects it).

---

## Cleanup and reports

- **Manual run `409 cleanup_in_progress`:** a scheduled or manual cycle is already running. Wait for it to finish.
- **Cleanup blocked:** `cleanup.report.on_failure: block` and report delivery failed after retries. Fix the notifier or switch to `proceed`.
- **Report delivery warning in health:** check `cleanup_warning` in `/api/v1/system/health` and review cleanup history in Settings.
- **Raw request rows not deleted:** cleanup requires the hourly rollup watermark; ensure the ingest worker is healthy and check `ingest` counters in health.
- **Custom report template not applied:** verify `cleanup.report.template` is readable by the process, uses valid Go template syntax, and matches `cleanup.report.format`; test with `POST /api/v1/system/cleanup/preview`.
- **Cleanup history missing:** local history is stored in `config.db`; recent runs appear under **Settings → Cleanup History**.

---

## Update checks and runtime settings

- **Update banner never appears:** inspect `update` in `/api/v1/system/health` (`checked_at`, `error`, `update_available`). GitHub egress may be blocked, the running version may be a dev build, or the latest release may be a draft/prerelease.
- **Manual check `429`:** wait 60 seconds; `Retry-After` is provided.
- **Manual check `503 update_check_disabled`:** `update_check.enabled` is false; re-enable it and restart.
- **Settings `400 config_invalid`:** the payload must be the complete section object with known fields only; unknown fields and trailing JSON are rejected.
- **Settings `404 unknown_section`:** only `retention`, `notifiers_public`, `update_check`, and `ingest` are editable at runtime.

---

## Related pages

- [Operational Limits](Operations-Limits)
- [Retention & Cleanup](Operations-Retention)
- [Security](Operations-Security)
- [Setup-Configuration](Setup-Configuration)
- [Runtime Settings API](API-Settings)
