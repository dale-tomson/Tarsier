# Configuration Model & Reload

Tarsier combines three layers of configuration:

1. **Built-in defaults** compiled into the binary.
2. **`tarsier.yaml`** for deployment topology, storage, collection, and notifier setup. Values may expand environment variables.
3. **Database overrides in `config.db`** for a small allowlist of runtime-editable sections, managed through the Settings page or the settings API.

The effective value is resolved in that order. Secrets belong in environment variables or YAML expansion and are not accepted by the database settings API.

---

## Finding the configuration file

Resolution order:

1. `-config /path/to/tarsier.yaml` CLI flag
2. `TARSIER_CONFIG` environment variable
3. `/config/tarsier.yaml` when present and not a directory
4. `./tarsier.yaml`

The file must exist and be readable. It can be empty or contain only a few keys; defaults fill every omitted subsystem.

Validate a file without opening the database or starting the server:

```bash
tarsier -test-config -config /path/to/tarsier.yaml
```

The command reports the sections that may be overridden from `config.db` at runtime. It does not validate saved database settings.

---

## Environment expansion

Before YAML parsing, Tarsier scans for `${VAR}` and `${VAR:-default}` expressions:

- `${VAR}` expands to the variable value or an empty string when unset.
- `${VAR:-default}` uses the variable when set and non-empty, otherwise the default.
- Raw `$` characters not followed by `{` are left untouched, which keeps bcrypt hashes safe in YAML.
- Invalid variable names or unclosed `${` expressions fail loading.

Example:

```yaml
notifiers:
  discord:
    enabled: true
    webhook_url: "${DISCORD_WEBHOOK_URL}"
```

See [Full Environment Breakdown](Setup-Environment-Reference).

---

## Strict schema and defaults

YAML is decoded with unknown-field rejection enabled. A misspelled key fails startup and reload with an error naming the key. There is no `alerts:` section: alert rules are created in the UI or API and stored in `config.db`.

After decoding, zero or empty values are backfilled with defaults. Boolean flags that default to `true` are represented as pointers internally, so an explicit `false` is preserved rather than replaced by the default.

Semantic validation runs after defaulting. It checks durations, byte sizes, cron expressions, URLs, timezones, trust-proxy entries, bounded cache sizes, ingest retention ordering, and other constraints.

The complete key list is in [Full YAML Breakdown](Setup-YAML-Reference).

---

## Reloading configuration

Tarsier can reload YAML without restarting:

- **UI:** Settings → Reload Configuration
- **API:** `POST /api/v1/system/reload`
- **Signal:** `kill -HUP <pid>` or `docker kill --signal=HUP tarsier`

Reload re-reads and validates YAML, re-applies saved database section overrides, and swaps the effective configuration. If validation fails, the running configuration is left in place and the error is returned or logged.

Reload updates notifiers, heartbeat settings, query caches, and cleanup configuration immediately. Some subsystems read configuration only at startup. When changed through the settings API, the response includes a `restart_required` list with these keys.

Startup-only settings include:

- `server.listen`, `server.timezone`
- `storage.path`
- `auth.*`
- `host.*`
- `docker.*`
- `cache.metric_max_series`, `cache.metric_ring_points`, `cache.query_ttl`, `cache.overview_ttl`
- `cleanup.schedule`, `cleanup.batch_size`, `cleanup.batch_pause`
- `update_check.*`
- `ingest.*`

Restart the process after changing any of these. Reload does not clear logs, metrics, alert rules, or request data.

---

## Database-backed runtime overrides

Four sections can be stored in the `setting` table in `config.db`:

- `retention`
- `notifiers_public`
- `update_check`
- `ingest`

A saved section overrides the same section from YAML as a whole. YAML and database objects are not deep-merged field by field. Removing the database row with **Reset to YAML** restores the YAML section.

Detailed UI and API behaviour is documented in [Runtime Settings](Features-Runtime-Settings) and [Runtime Settings API](API-Settings).

### Secret handling

`notifiers_public` contains only non-secret fields: email enabled, host, port, security mode, sender, recipients, Discord enabled, and mention. SMTP username/password and Discord webhook URL remain in YAML and environment variables only. Saved overrides are never merged with secrets in API responses.

---

## What lives where

| State | Location | Managed by |
|---|---|---|
| Deployment topology and collectors | `tarsier.yaml` | File and reload |
| Admin credentials and session key | environment variables | Process environment |
| Alert rules and states | `config.db` | Alerts UI and API |
| Runtime setting overrides | `config.db` | Settings UI and API |
| Sessions, file offsets, container events | `config.db` | Runtime |
| Metric samples and rollups | `metrics.db` | Collectors and cleanup |
| Raw and rollup request telemetry | `metrics.db` | Ingest worker and cleanup |
| Request spool | `<storage.path>/ingest/` | Ingest endpoint and worker |
| Log chunks and indexes | `<storage.path>/logs/` | Log ingestor and cleanup |

---

## Related pages

- [Full YAML Breakdown](Setup-YAML-Reference)
- [Full Environment Breakdown](Setup-Environment-Reference)
- [Runtime Settings](Features-Runtime-Settings)
- [Retention & Cleanup](Operations-Retention)
