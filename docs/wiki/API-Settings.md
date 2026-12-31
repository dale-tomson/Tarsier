# Runtime Settings API

Manage the database-backed overrides for editable configuration sections. The canonical request/response schemas are in [`docs/openapi.yaml`](https://github.com/dale-tomson/Tarsier/blob/main/docs/openapi.yaml); behavior and UI details are in [Runtime Settings](Features-Runtime-Settings).

---

## Editable sections

`retention`, `notifiers_public`, `update_check`, `ingest`.

Precedence: saved section in `config.db` > `tarsier.yaml` > built-in defaults. Saving replaces the whole section (no deep merge). Secrets (`notifiers.email.username`, `notifiers.email.password`, `notifiers.discord.webhook_url`) are not editable through this API.

Anything else returns `404 unknown_section`.

---

## Endpoints

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api/v1/settings` | Map of all editable sections with `value`, `source`, `version` |
| `GET` | `/api/v1/settings/{section}` | Effective value for one section |
| `PUT` | `/api/v1/settings/{section}` | Validate, persist, and apply an override |
| `DELETE` | `/api/v1/settings/{section}` | Delete the override; fall back to YAML/defaults |

`GET` returns:

```json
{
  "value": { "logs": "168h", "metrics_raw": "24h" },
  "source": "db",
  "version": 2
}
```

`source` is `yaml` or `db`; `version` is `0` when no override is stored.

`PUT` accepts the section object as the JSON request body (strict JSON; unknown fields and trailing data are rejected). Limits: **64 KiB** body, specific validation per section. Response includes the new `value`, `version`, and `restart_required`:

```json
{
  "value": { "enabled": true, "interval": "24h", "repo": "dale-tomson/Tarsier" },
  "version": 1,
  "restart_required": ["update_check.enabled", "update_check.interval", "update_check.repo"]
}
```

`DELETE` returns the same shape with `source: "yaml"`, `version: 0`, and `restart_required`.

---

## Live vs startup-only

| Section | Live fields | Startup-only fields |
|---|---|---|
| `retention` | all | — |
| `notifiers_public` | all | — |
| `update_check` | — | all |
| `ingest` | `retention.*` | `enabled`, spool sizes, `max_raw_rows`, `max_routes`, `sample_rate` |

If `restart_required` is non-empty, the database holds the new value but the running process still uses the old one until restart.

---

## Examples

```bash
# Inspect all sections
curl -fsS -b cookies.txt http://127.0.0.1:8080/api/v1/settings | jq

# Update retention (live)
curl -fsS -b cookies.txt -X PUT http://127.0.0.1:8080/api/v1/settings/retention \
  -H "Content-Type: application/json" \
  -d '{"logs":"7d","metrics_raw":"24h","metrics_1m":"7d","metrics_5m":"30d","metrics_1d":"90d","containers_exited":"6h"}'

# Reset to YAML
curl -fsS -b cookies.txt -X DELETE http://127.0.0.1:8080/api/v1/settings/retention
```

If your HTTP client sends an `Origin` header, make it match the Tarsier host or the CSRF check returns `403 csrf_rejected`.

---

## Errors

| Status | Code | When |
|---|---|---|
| `400` | `invalid_json`, `config_invalid` | Malformed JSON, unknown field, or validation failure |
| `404` | `unknown_section` | Section not in the editable allowlist |
| `413` | `payload_too_large` | Body exceeds 64 KiB |
| `503` | `settings_unavailable` | Settings store not configured |

---

## Related pages

- [Runtime Settings](Features-Runtime-Settings)
- [Setup-Configuration](Setup-Configuration)
- [System & Updates](API-System)
- [Security](Operations-Security)
