# Alerts API

Manage alert rules, inspect live state and firing alerts, preview candidate rules, export/import rules, query alert history, and send test notifications. For payload schemas see [`docs/openapi.yaml`](https://github.com/dale-tomson/Tarsier/blob/main/docs/openapi.yaml); rule semantics and limits are in [Alert Rules & Evaluation](Features-Alert-Rules).

All endpoints require the dashboard session cookie. Rules are stored in `config.db` (not YAML).

---

## Rules

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api/v1/alerts/rules` | List rules with live summary fields (`live_state`, `active_targets`, `last_fired`) |
| `POST` | `/api/v1/alerts/rules` | Create and validate a rule |
| `GET` | `/api/v1/alerts/rules/{id}` | Get a rule |
| `PUT` | `/api/v1/alerts/rules/{id}` | Update a rule |
| `DELETE` | `/api/v1/alerts/rules/{id}` | Delete a rule and clear its live state |
| `POST` | `/api/v1/alerts/rules/{id}/enable` | Enable a rule; returns `{"id":1,"enabled":true}` |
| `POST` | `/api/v1/alerts/rules/{id}/disable` | Disable a rule; returns `{"id":1,"enabled":false}` |

Rule fields:

- `name` (max 120), `kind` (`metric`, `log`, `container`), `enabled`, `severity` (`info`, `warning`, `critical`), `target`, `condition_json` (string containing JSON), `for_sec` (0–86400), `cooldown_sec` (0–604800, default 300), `channels` (subset of `email`, `discord`), `notify_recovery`, and computed `channel_warnings`.
- Maximum 250 rules (`rule_cap_exceeded`).
- `channel_warnings` lists rule channels that are not currently configured; it is computed on responses and never stored.

Example create:

```bash
curl -fsS -b cookies.txt -X POST http://127.0.0.1:8080/api/v1/alerts/rules \
  -H "Content-Type: application/json" \
  -d '{
    "name": "High Host CPU",
    "kind": "metric",
    "enabled": true,
    "severity": "warning",
    "target": "host",
    "condition_json": "{\"metric\":\"cpu_pct\",\"operator\":\">\",\"threshold\":90}",
    "for_sec": 300,
    "cooldown_sec": 300,
    "channels": ["discord"],
    "notify_recovery": true
  }'
```

Validation failures return `400 invalid_rule`; unknown IDs return `404 not_found`; bad IDs return `400 invalid_id`.

---

## Live state and active alerts

- `GET /api/v1/alerts/active` returns firing targets as `RuleTargetState` objects with rule metadata, target, state, severity, timestamps (`since`, `last_fired`, `last_notified`), active event ID, last value, and last summary.
- `GET /api/v1/alerts/rules` adds `live_state` (`ok`, `pending`, or `firing`), `active_targets`, and optional `last_fired` to each rule, plus `channel_warnings`.

---

## Channels and templates

- `GET /api/v1/alerts/channels` returns `{"configured":["email","discord"]}` reflecting enabled and complete channels.
- `GET /api/v1/alerts/templates` returns built-in starter templates (`high-host-cpu`, `disk-almost-full`, `high-host-memory`, `host-no-data`, `container-down`, `container-oom`, `container-restart-loop`, `log-error-burst`). Templates prefill the currently configured channels, falling back to `discord`.

---

## Preview a rule

`POST /api/v1/alerts/rules/preview`

Dry-runs a candidate condition against live telemetry without saving a rule. Body fields: `kind`, `target`, `severity`, `condition_json`, `for_sec`, `channels`.

Response:

```json
{
  "would_fire_now": true,
  "matched_targets": [{"target":"host","value":93.2,"summary":"host cpu_pct is 93.2 (> 90.0; requires 5m sustained)"}],
  "recent_matches_24h": 3,
  "sample_lines": []
}
```

Limits and errors:

- Server compute timeout: 10 seconds (`504 preview_timeout` or `408 preview_canceled`). The UI bounds the request at 15 seconds.
- `matched_targets` is capped at 25 entries; larger matches are summarized in `sample_lines`.
- Invalid condition returns `400 invalid_rule`.

---

## Export and import

- `GET /api/v1/alerts/rules/export` returns a downloadable bundle `{"version":1,"rules":[...]}` with `Content-Disposition: attachment`.
- `POST /api/v1/alerts/rules/import?mode=upsert|skip` accepts the same bundle. `upsert` (default) creates or updates rules by name; `skip` leaves existing names untouched. Response: `{"imported": N, "skipped": M}`. Validation errors, duplicate names in the bundle, or exceeding the 250-rule cap return `400 import_failed`; `mode` is checked first (`400 invalid_mode`).

---

## Alert history

`GET /api/v1/alerts/history`

| Parameter | Notes |
|---|---|
| `rule_id` | Filter by rule ID |
| `severity` | Filter by severity |
| `state` | `firing` or `resolved` |
| `limit` | Positive integer, default 200 |
| `cursor` | Keyset cursor `<unix_sec>:<id>` (legacy `<unix_sec>` accepted); malformed cursors return `400 invalid_param` |

Returns newest-first `AlertEvent` rows with `id`, `rule_id`, `rule_name`, `target`, `severity`, `state` (`firing` or `resolved`), `started`, `resolved` (epoch seconds), `summary`, `details_json`, `notify_status`, and `created_at` (RFC 3339).

---

## Test notification

`POST /api/v1/alerts/test` with `{"channel":"email"}` or `{"channel":"discord"}`.

- `200` with `{"status":"ok","channel":"...","message":"test notification successfully sent to ..."}` when sent.
- `400 channel_required` when the channel is empty.
- `502 test_failed` when delivery fails.
- Server-side send timeout is 15 seconds.

---

## Related pages

- [Alert Rules & Evaluation](Features-Alert-Rules)
- [Notification Channels](Features-Notification-Channels)
- [API Overview](API-Endpoints)
- [Automation Recipes](API-Recipes)
