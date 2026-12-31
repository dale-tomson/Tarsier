# Runtime Settings

Runtime settings let operators override selected configuration sections without editing `tarsier.yaml` or restarting the process. Overrides are stored in `config.db` and applied on top of YAML and built-in defaults.

---

## How precedence works

```text
built-in defaults
  < tarsier.yaml (with ${VAR} expansion)
  < saved section in config.db
```

The effective configuration is validated after merging. A saved section **replaces** the corresponding section as a whole; it is not deep-merged field by field. To remove an override, reset the section to YAML.

Each section reports:

- `value` — effective value
- `source` — `yaml` or `db`
- `version` — `0` for YAML, or the incrementing revision stored in `config.db`

---

## Editable sections

| Section | Fields | Reload behavior |
|---|---|---|
| `retention` | `logs`, `metrics_raw`, `metrics_1m`, `metrics_5m`, `metrics_1d`, `containers_exited` | Applied live |
| `notifiers_public` | Email: `enabled`, `smtp_host`, `smtp_port`, `security`, `from`, `to`; Discord: `enabled`, `mention` | Applied live |
| `update_check` | `enabled`, `interval`, `repo` | Startup-only |
| `ingest` | `enabled`, `segment_max_bytes`, `max_spool_bytes`, `max_raw_rows`, `max_routes`, `sample_rate`, `retention.raw/hourly/daily` | `retention.*` live; other fields startup-only |

Anything outside this allowlist returns `404 unknown_section`. In particular, server, auth, storage, host, docker, logs, cleanup, and cache settings are YAML-only.

### Secrets stay out of the database

`notifiers_public` deliberately excludes:

- `notifiers.email.username`
- `notifiers.email.password`
- `notifiers.discord.webhook_url`

Those remain in YAML or environment variables and are never persisted through the settings API. Sensitive fields are also redacted by `GET /api/v1/system/config`.

---

## Settings page

Open **Settings**. Each editable section appears under **Editable Runtime Settings** with:

- current effective values in editable fields
- a source badge (YAML or DB) and version
- **Save** to write an override
- **Reset to YAML** to delete the stored override

After saving or resetting, the response lists `restart_required` fields. A notice appears in the UI telling you which values need a process restart. Live fields take effect immediately and query caches are invalidated.

The Requests screenshot in the [Walkthrough](Walkthrough#8-settings) shows the settings layout, including ingest keys and runtime settings.

---

## API

```text
GET    /api/v1/settings
GET    /api/v1/settings/{section}
PUT    /api/v1/settings/{section}
DELETE /api/v1/settings/{section}
```

- Request bodies are strict JSON: unknown fields are rejected, payloads must be a single JSON object, and the limit is 64 KiB (`413` beyond that).
- `PUT` returns the effective `value`, new `version`, and `restart_required` list.
- `DELETE` restores YAML/default behavior and returns the effective value with `source: "yaml"`, `version: 0`, and `restart_required`.
- Invalid values are rejected with `400 config_invalid` using the same validation as YAML configuration.

Example: change log retention to 14 days.

```bash
curl -fsS -X PUT http://127.0.0.1:8080/api/v1/settings/retention \
  -H "Content-Type: application/json" \
  -d '{"logs":"14d","metrics_raw":"24h","metrics_1m":"7d","metrics_5m":"30d","metrics_1d":"90d","containers_exited":"6h"}'
```

Note that the whole section must be supplied; omitted fields take zero values and may fail validation. Read the section first and modify only what you need.

---

## Limits and validation

- Editable sections are fixed by the allowlist; no arbitrary config paths.
- Section payloads are validated against the full merged configuration before saving.
- Settings body cap: 64 KiB; ingest key creation body cap: 4 KiB.
- Version increments on each save; reset deletes the row.
- `restart_required` is computed by diffing startup-only fields after applying the new configuration.

---

## Reload behavior

`SIGHUP` reloads `tarsier.yaml`, re-applies saved DB overrides, validates, and applies live changes (notifiers, heartbeat, query cache). It also reports any startup-only fields that changed. See [Configuration Model & Reload](Setup-Configuration).

---

## Troubleshooting

- **Save returns `config_invalid`:** validation failed; check durations, ranges, and section completeness.
- **Save returns 404:** section name is not editable.
- **Value changed back after restart:** verify the row exists in `config.db`; the DB override wins over YAML.
- **Restart required notice:** startup-only fields such as `update_check.*`, `ingest.enabled`, and `ingest.sample_rate` only take effect after restarting Tarsier.
- **Secrets cannot be saved:** expected; secrets are YAML/env only.
- **413 payload_too_large:** settings payload exceeded 64 KiB.

---

## Related pages

- [Configuration Model & Reload](Setup-Configuration)
- [Runtime Settings API](API-Settings)
- [Notification Channels](Features-Notification-Channels)
- [Update Checks & Upgrades](Features-Update-Checks)
- [Request Telemetry](Features-Request-Telemetry)
