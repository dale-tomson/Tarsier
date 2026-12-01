# 5. Alerting & Notifications

Tarsier evaluates metric thresholds, streaming log patterns, and container lifecycle events completely in memory against live telemetry, persisting rules, active states, and historical alert events in `config.db`.

---

## 1. Quick Start

1. Open the **#alerts** page in the Tarsier web UI.
2. Click **+ New Rule** to build a rule from scratch, or pick a starter preset from **Templates...** (pre-fills the rule and jumps to Step 3).
3. In the 3-step wizard, choose the rule kind (**Metric Threshold**, **Log Pattern**, or **Container Event**), target, condition, sustained duration (`for_sec`), cooldown (`cooldown_sec`), severity, and notification channels.
4. Review the automatic live dry-run evaluation on **Step 3 (Review & Dry Run)** and click save. If you dismiss the create modal (`Esc`, close button, or backdrop click), Tarsier keeps your in-memory draft under **Resume Draft**; clicking **Cancel** or saving discards the draft.

---

## 2. Why Alert Rules Live in `config.db` (Not `tarsier.yaml`)

Infrastructure topology (`server`, `storage`, `retention`, `notifiers`) belongs in `tarsier.yaml` so deployments remain declarative and reproducible. Alert rules, however, are operational state:

* Operators create, edit, silence, enable/disable, and dry-run alert rules interactively in `#alerts` without restarting or editing YAML on disk.
* Storing rules in `config.db` (`alert_rule`, `alert_rule_state`, `alert_event`) enables atomic updates, instant `RuleCache` swap callbacks, and JSON export/import portability across servers.
* Remember: adding an `alerts:` section to `tarsier.yaml` will fail startup due to strict `KnownFields(true)` validation.

---

## 3. Three Alert Rule Kinds & Built-in Metrics

### Metric Threshold Rules (`kind: "metric"`)

Evaluates numerical comparisons (`>`, `>=`, `<`, `<=`, `==`) over host, disk, or container metrics:

* **Targets:** `"host"`, `"disk:*"` (or `"disk:<mount>"`), `"container:*"`, `"container:<name>"` (or `"<name>"`), or `"*"`.
* **Built-in Metrics Reference:**

| Metric | Target Scope | Unit | Default Threshold | Validation |
|---|---|---|---|---|
| `cpu_pct` | Host (`host`), Container (`container:*`, `container:<name>`) | `%` | `85` | `0..100` |
| `mem_used_pct` | Host (`host`) | `%` | `90` | `0..100` |
| `mem_pct` | Container (`container:*`, `container:<name>`) | `%` | `90` | `0..100` |
| `mem_used` | Host (`host`), Container (`container:*`, `container:<name>`) | `Bytes` | `1073741824` (1 GiB) | `>= 0` |
| `disk_used_pct` | Disk (`disk:*`, `disk:<mount>`) | `%` | `85` | `0..100` |
| `net_rx_bps` | Host (`host`), Container (`container:*`, `container:<name>`) | `B/s` | `1000000` | `>= 0` |
| `net_tx_bps` | Host (`host`), Container (`container:*`, `container:<name>`) | `B/s` | `1000000` | `>= 0` |
| `load_1m` | Host (`host`) | `Load` | `4.0` | `>= 0` |
| `load_5m` | Host (`host`) | `Load` | `4.0` | `>= 0` |

* Custom metric names are also accepted by the API and wizard (validated as finite numbers; known non-negative host/disk/container series require `>= 0`). Legacy metric aliases (`host_cpu_pct`, `container_cpu_pct`, `container_mem_pct`, `host_mem_used_pct`, `host_disk_used_pct`) are normalized automatically.

### Log Pattern Rules (`kind: "log"`)

Evaluates ingested log lines in real time inside `internal/alert/evaluator_log.go`:

* Supports zero-alloc substring byte matching (`ByteNeedle`) or pre-compiled regular expressions (`<= 512` bytes), optional case-insensitive matching (`ignore_case` / **Case-insensitive match** checkbox), and a minimum severity filter (`min_level`: `0` = Any, `4` = WARN+, `5` = ERROR+; `0..5` in the API).
* Triggers when matching occurrences reach `threshold` (`1..10000`) within a sliding time window (`window_sec`, `10..86400` seconds).
* **Log Target Matching:** Live log sources resolve as `container:<name>` (Docker containers) or `file:<name>` (host log files). Container log rules match `<name>`, `container:<name>`, `container:*`, or `*`; file log rules should target `file:<name>`, `file:*`, or `*`.

### Container Lifecycle Rules (`kind: "container"`)

Subscribes directly to Docker lifecycle events (`evaluator_container.go`):

* Watches any subset of `["oom", "die", "restart", "stop", "down"]` (`"down"` matches `die` or `stop`).
* Supports immediate single-event triggers (`window_sec: 0`, `threshold: 1` for OOM kills) or restart-loop detection (e.g. `>= 3` `die`/`restart` events within `300s`; `window_sec` `0..86400` seconds).

### Target Wildcard Rules

Target matching (`buildTargetMatcher` in `internal/alert/rule.go`) supports only `*` (all targets) or a trailing `*` (`prefix:*` or `prefix*`). Any `*` in the middle of a target string (for example `api-*-prod`) is treated literally, not as a wildcard glob.

---

## 4. Evaluation State Machine

`internal/alert/statemachine.go` manages per-`(rule_id, target)` transitions (`OK`, `PENDING`, `FIRING`, `RESOLVED`):

1. **OK -> PENDING:** When a condition evaluates true and `for_sec > 0` (`0..86400` seconds / 24 hours), the target enters `PENDING` and records `since`. If the condition clears before `for_sec` elapses, it resets cleanly to `OK` (hysteresis against transient spikes).
2. **PENDING -> FIRING:** Once the condition remains continuously true for `for_sec` seconds (or immediately when `for_sec == 0`), the state transitions to `FIRING`, persists an `alert_event` row in `config.db`, and dispatches notifications.
3. **Cooldown & Repeat Notifications:** `cooldown_sec` (`0..604800` seconds / 7 days, default `300`s) controls repeat notifications while a rule remains `FIRING`. When `cooldown_sec > 0`, repeat notifications are enabled at that minimum interval (repeats are suppressed until `cooldown_sec` seconds elapse since the last notification, unless severity escalates). When `cooldown_sec == 0`, Tarsier notifies once upon firing and sends no repeat notifications while the alert stays `FIRING` (unless severity escalates).
4. **FIRING -> OK (Recovery):** When the condition clears, the active `alert_event` is marked `resolved` and, if `notify_recovery` is enabled on the rule, a resolution notification is dispatched.
5. **Purge on Rule Changes:** Updating, disabling, or deleting a rule reloads `RuleCache` and purges stale in-memory/DB state and evaluator windows for affected rules (marking any active firing event resolved).

---

## 5. Alerts Dashboard & Guided Rule Builder (`#alerts`)

The `#alerts` view displays currently firing alerts, configured rules with live state pills (`OK`, `PENDING`, `FIRING`), built-in rule templates, **Resume Draft** for dismissed create dialogs, JSON export/import, paginated **Alert History** (`cursor=<unix_sec>:<id>` or legacy `<unix_sec>`), and one-click **Test Email** / **Test Discord** buttons.

![Tarsier Alerts Dashboard](images/08-alert-rules.png)

Clicking **+ New Rule** launches the 3-step guided Rule Builder wizard (**1. Metric & Target**, **2. Conditions & Channels**, **3. Review & Dry Run**), which previews rule evaluations live against real telemetry via `POST /api/v1/alerts/rules/preview` before saving.

* **Preview Limits & Timeouts:** Dry-run preview caps `matched_targets` at `25` targets in deterministic order (adding a truncation note in `sample_lines` if more match) and enforces a `10s` server timeout (`504 preview_timeout`, or `408 preview_canceled` if canceled). The UI wizard aborts dry-run requests after `15s`.

![Tarsier Alert Rule Builder Modal](images/09-alert-rule-modal.png)

---

## 6. Notification Channels & Outgoing Heartbeat

### Discord Webhooks

Configure `notifiers.discord` in `tarsier.yaml` and inject the secret URL via `DISCORD_WEBHOOK_URL`:

```yaml
notifiers:
  discord:
    enabled: true
    webhook_url: "${DISCORD_WEBHOOK_URL}"
    mention: "@here"
```

Tarsier sends severity color-coded Discord embeds containing target, rule condition, live summary, and a link back to `server.base_url`.

### SMTP Email

Configure `notifiers.email` with `security: "starttls"` (port `587`), `"tls"` (port `465`), or `"none"` (port `25`):

```yaml
notifiers:
  email:
    enabled: ${SMTP_ENABLED:-false}
    smtp_host: "${SMTP_HOST}"
    smtp_port: ${SMTP_PORT:-587}
    security: "${SMTP_SECURITY:-starttls}"
    username: "${SMTP_USER}"
    password: "${SMTP_PASSWORD}"
    from: "${SMTP_FROM}"
    to: ["${SMTP_TO}"]
```

### Outgoing Heartbeat Ping

To detect if the monitoring server itself goes offline, enable `heartbeat` in `tarsier.yaml` to send periodic HTTP GET pings (with Tarsier version metadata in `User-Agent`) to dead-man-switch services like Healthchecks.io, Uptime Kuma, or Better Uptime:

```yaml
heartbeat:
  enabled: true
  url: "${HEARTBEAT_URL}"
  interval: "5m"
  timeout: "10s"
```

---

## 7. Best Practices

* **Hysteresis for metric rules:** Set `for_sec` (`30`s to `300`s) on CPU, memory, and network rules so transient spikes do not trigger false alarms. Leave `for_sec: 0` on immediate container events (`oom`, `die`) or log rules that already aggregate over `window_sec`.
* **Choose `cooldown_sec` intentionally:** Use `cooldown_sec: 0` when you want a single notification per incident with no repeats while firing. Use `cooldown_sec > 0` (such as `300` to `3600` seconds) when ongoing breaches should send periodic reminders.
* **Keep log rules narrow and fast:** Scope `target` as specifically as possible (`container:<name>` or `file:<name>`), prefer plain substring patterns over regular expressions for zero-alloc matching, and enable **Case-insensitive match** (`ignore_case: true`) when log casing varies.
* **Dry-run and test channels before relying on rules:** Check Step 3 dry-run output (`POST /api/v1/alerts/rules/preview`) and verify outbound delivery with **Test Email** and **Test Discord** after editing `tarsier.yaml`.

---

## 8. Troubleshooting Checklist

If an expected alert does not fire or no notification arrives, check these items in order:

1. **Rule enabled:** Confirm the **On** toggle is enabled in `#alerts` (`enabled: true`).
2. **Target matches:** Verify the rule `target` matches the live metric entity (`host`, `disk:<mount>`, `container:<name>`) or log source (`container:<name>`, `file:<name>`). Wildcards support `*` or trailing `*` (`prefix:*`, `prefix*`) only; mid-string `*` (for example `api-*-prod`) is matched literally.
3. **Preview result:** Run Step 3 dry run. Confirm it reports `WOULD FIRE NOW` rather than `CONDITION SATISFIED / OK` or `NO RECENT TELEMETRY` (which indicates missing host/container/log telemetry in the last 120s). Preview returns at most 25 matched targets and times out after 10s on the server (15s in the UI).
4. **Pending duration and cooldown:** Check whether the rule is still in `PENDING` waiting for `for_sec` (`0..86400`s) to elapse, or already `FIRING` with repeat notifications suppressed because `cooldown_sec` is `0` (notify once, no repeats) or has not yet elapsed.
5. **History and channel delivery:** Inspect the **Alert History** tab (`alert_event` rows and the **Delivery** column) and verify `notifiers.email` / `notifiers.discord` settings in `tarsier.yaml` using **Test Email** or **Test Discord**.
