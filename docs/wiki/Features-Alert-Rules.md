# Alert Rules & Evaluation

Alert rules watch host and container metrics, container lifecycle events, and log streams. Rules live in `config.db` (not YAML), are evaluated in memory, and produce state transitions and notifications.

See the [Walkthrough](Walkthrough#7-alerts) for screenshots of the alerts page and rule builder.

---

## Rule types

| Kind | What it watches | Targets |
|---|---|---|
| `metric` | Host, disk, and container metric samples | `host`, `disk:*`, `container:*`, wildcard `*`, or a specific entity such as `container:api` |
| `container` | Docker lifecycle events | Container target patterns |
| `log` | Log lines from a source | `container:<name>`, `file:<name>`, `*`, or a trailing wildcard such as `container:api*` |

Rules choose at least one notification channel: `email` or `discord`.

### Metric conditions

`condition_json` for metric rules:

```json
{
  "metric": "cpu_pct",
  "operator": ">",
  "threshold": 85,
  "no_data_sec": 120
}
```

- Operators: `>`, `>=`, `<`, `<=`, `==`.
- Percentage metrics must have thresholds between 0 and 100; other known metrics must be non-negative.
- `no_data_sec` (optional, 0 disables) fires when no fresh sample arrives for that many seconds.
- Supported metric names include CPU, memory, load, disk, network, and container metrics; see the rule builder or starter templates for the current list.

### Container conditions

`condition_json` for container rules:

```json
{
  "events": ["oom", "restart"],
  "threshold": 2,
  "window_sec": 300
}
```

- Events subset: `die`, `oom`, `stop`, `restart`, `down`.
- `threshold` defaults to 1.
- `window_sec` may be 0 for immediate single-event triggers such as OOM.

### Log conditions

`condition_json` for log rules:

```json
{
  "pattern": "ERROR",
  "is_regex": false,
  "ignore_case": false,
  "min_level": 4,
  "threshold": 5,
  "window_sec": 300
}
```

- Pattern max 512 bytes; substring or regular expression (`is_regex`).
- `ignore_case` applies to regex matching via `(?i)`.
- `min_level`: 0 any, 1 debug, 2 info, 3 warn, 4 error, 5 fatal.
- Threshold 1–10000 matches within `window_sec` (10–86400 seconds).

---

## Timing and state

Each rule has:

- `for_sec` — 0 to 86400. The condition must hold continuously for this long before firing. The UI uses this as hysteresis to suppress spikes.
- `cooldown_sec` — 0 to 604800. Minimum seconds between repeat notifications while firing. `0` notifies once per incident with no repeats; default is 300.
- `notify_recovery` — send a recovery notification when the alert resolves.
- `enabled` — disabled rules are not evaluated.

Runtime states per `(rule, target)`:

```text
OK -> PENDING (condition true, for_sec not elapsed)
PENDING -> FIRING (condition still true after for_sec)
PENDING -> OK (condition clears early)
FIRING -> RESOLVED/OK (condition clears and recovery is recorded)
```

State transitions are persisted in `config.db` so active state can be restored after restart. Alert events (`firing`, `resolved`) are stored in `alert_event` for history.

---

## Create, edit, preview, and test

The **Alerts** page has these areas:

- **Active alerts:** currently firing and pending alerts.
- **Rules:** configured rules with live state indicators, enable/disable toggles, and edit/delete actions.
- **Templates:** curated starter rules for common host, container, and log conditions.
- **Alert History:** audit trail of firing and resolved transitions, with pagination.
- **Test Email / Test Discord:** send a simulated notification using the configured channel.

The rule builder is a three-step flow:

1. Choose a kind/template and target.
2. Set severity, condition, `for_sec`, cooldown, channels, and recovery notification.
3. Preview the rule against current telemetry before saving.

The preview endpoint evaluates the rule immediately and reports:

- `would_fire_now`
- `matched_targets` (up to 25 in deterministic order)
- `recent_matches_24h`
- `sample_lines` for log rules or diagnostic notes

Preview has a 10-second server timeout (returns `408 preview_canceled` or `504 preview_timeout`; the UI adds its own 15-second timeout).

---

## Limits

| Limit | Value |
|---|---|
| Rule name | max 120 chars |
| Rules total | max 250 |
| Log pattern | max 512 bytes |
| `for_sec` | 0–86400 (24h) |
| `cooldown_sec` | 0–604800 (7 days) |
| Log `window_sec` | 10–86400 |
| Log `threshold` | 1–10000 |
| Container events | `die`, `oom`, `stop`, `restart`, `down` |
| Channels | `email`, `discord` |

Rules are not stored in YAML; an `alerts:` YAML section is rejected as an unknown field.

---

## Export and import

- `GET /api/v1/alerts/rules/export` downloads a bundle `{ "version": 1, "rules": [...] }`.
- `POST /api/v1/alerts/rules/import?mode=merge|replace` imports a bundle:
  - `merge` updates existing rules by ID and adds new ones.
  - `replace` removes existing rules before importing.

---

## Evaluation and outbox

- Metric, log, and container evaluators run in-process with compiled matchers (no per-line regex compilation).
- Notifications are dispatched asynchronously. Each notification is written to an outbox in `config.db` before delivery, and failed deliveries are retried with backoff.
- A dispatcher claim-race fix (v0.5.x) ensures retry loops do not claim in-flight notifications, preventing duplicate or stalled deliveries.
- Notifications for the same event to the same channel are tracked per outbox row; delivery status is recorded in alert events.

---

## Troubleshooting

- **Rule never fires:** check `enabled`, target matching, `for_sec`, and whether samples are arriving. Use preview to see current matched targets.
- **Firing but no notification:** verify the channel is enabled and configured in YAML, check `channels` includes it, and inspect notification/outbox logs and test delivery.
- **Repeats too often:** increase `cooldown_sec`; use `0` for one notification per incident.
- **Rule import fails:** validate bundle `version: 1` and rule fields; import validates every rule before committing.
- **Preview times out:** narrow the log window or simplify regex; check server load.
- **State looks stale after restart:** states are restored from `config.db`; confirm the database file was not replaced.

---

## Related pages

- [Notification Channels](Features-Notification-Channels)
- [Alerts API](API-Alerts)
- [Host Monitoring](Features-Host-Monitoring)
- [Container Monitoring](Features-Container-Monitoring)
- [Log Explorer & Search](Features-Log-Explorer)
- [Troubleshooting](Operations-Troubleshooting)
