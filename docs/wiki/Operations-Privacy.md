# Privacy & Data Handling

Tarsier is self-hosted and stores data locally under `<storage.path>`. It does not include third-party analytics, phone-home telemetry, or cloud dependencies. This page summarizes what is stored, what leaves the server, and how to limit sensitive data.

---

## Where data lives on disk

| Data | Location | Contents |
|---|---|---|
| Configuration and state | `<storage.path>/config.db` | Settings overrides, sessions, alert rules/states/events, cleanup history and reports, container events, ingest keys (hash only), ingest cursor, update status |
| Metrics and request telemetry | `<storage.path>/metrics.db` | Host/container metric samples and rollups, request raw rows, hourly/daily request rollups, request dictionary |
| Logs | `<storage.path>/logs/<source_id>/` | Daily Zstd-compressed `.chunk` files and `.idx` indexes |
| Request spool | `<storage.path>/ingest/` | Append-only spool segments drained by the ingest worker |

Back up `<storage.path>` if you need to preserve history; files are not encrypted at rest by Tarsier. Use host disk encryption or encrypted volumes for protection at rest.

---

## Sensitive values in configuration

- `TARSIER_ADMIN_PASSWORD_HASH` stores only a bcrypt hash. Plaintext passwords are never stored.
- `TARSIER_SESSION_SECRET` signs session cookies; sessions are stored in `config.db`, not passwords.
- SMTP credentials and Discord webhook URLs are held in memory from YAML/env and are never written to the settings table.
- `GET /api/v1/system/config` redacts secrets.
- Ingest API keys are stored as SHA-256 hashes only; the full `tsr_...` secret is returned once at creation.

Do not commit real secrets to `tarsier.yaml`, `.env`, or Compose files. See [Security](Operations-Security) and [Full Environment Breakdown](Setup-Environment-Reference).

---

## Request telemetry and personal data

Request telemetry can contain client IP addresses and User-Agent strings. It is **disabled by default** (`ingest.enabled: false`).

When enabled:

- Raw rows (`req_raw`) store the raw IP and a classified User-Agent label. They are retained for `ingest.retention.raw` (default `7d`) and bounded by `ingest.max_raw_rows`.
- Hourly and daily rollups (`req_1h`, `req_1d`) store aggregates, counts, latency stats, and route/method/status dimensions, but no IP addresses or raw User-Agent strings.
- `/api/v1/requests/clients` and `/api/v1/requests/recent` expose IP and User-Agent data and therefore only return data while raw rows exist. After raw retention expires, those breakdowns are empty.
- Route normalization strips query strings and fragments before storage, which helps avoid capturing tokens or search terms placed in URLs. Paths themselves are stored (normalized), so avoid putting secrets in URL paths.
- `user_agent` is truncated to 256 bytes; logs and error messages are not sent to any external service.

To minimize personal-data exposure:

1. Leave ingest disabled if the feature is not used.
2. Use a short `ingest.retention.raw` window.
3. Prefer not sending `ip` or `user_agent` from your ingest clients.
4. Use source-bound keys per application.
5. Restrict who can access the dashboard and API, since they can view raw data.

---

## Logs

- Log lines are stored as sent by applications/containers. Tarsier does not redact secrets in logs.
- Keep secrets out of application logs; if logs contain sensitive values, shorten `retention.logs` and restrict access to `<storage.path>/logs`.
- Log delivery allows a single-source search only; there is no cross-source aggregation endpoint.
- Pre-cleanup reports include normalized error pattern samples (default 2 lines per pattern). They are delivered only to configured channels and stored in `config.db` cleanup history.

---

## Outbound network connections

Tarsier makes outbound connections only when you configure or enable the corresponding feature:

| Feature | Destination | Default |
|---|---|---|
| Update check | GitHub Releases API (`api.github.com`) over HTTPS | Enabled (can disable) |
| Alerts / test notifications | Configured Discord webhook or SMTP server | Only when enabled |
| Cleanup report delivery | Configured Discord/SMTP channels | Only when report delivery is configured |
| Uptime heartbeat | Configured `heartbeat.url` | Disabled |
| Docker / host collectors | Local Unix socket and `/proc`, `/sys` | Local only |

No other analytics or telemetry is sent. Disable `update_check.enabled` for fully air-gapped hosts. See [Update Checks & Upgrades](Features-Update-Checks).

---

## Deleting data

- Retention cleanup removes expired logs, metrics, events, sessions, and request telemetry on schedule.
- Runtime retention can be shortened from **Settings → Runtime Settings** or the settings API; changes apply live.
- Deleting `<storage.path>/config.db` removes alert rules, sessions, settings overrides, and cleanup history.
- Deleting `<storage.path>/metrics.db` or `<storage.path>/logs` removes metrics/request and log history respectively.
- Backups and copies you made are outside Tarsier's control and must be deleted separately.

---

## Related pages

- [How Request Telemetry Works](Features-Request-Internals)
- [Retention & Cleanup](Operations-Retention)
- [Security](Operations-Security)
- [Ingest & API Keys](Features-Request-Ingest)
