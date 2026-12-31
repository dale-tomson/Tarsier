# Guided UI Walkthrough

This tour follows the main navigation in the order it appears. Each section links to the feature page with configuration, limits, and API details.

Screenshots use synthetic demo data. The current interface is available after signing in; the login screen is public.

---

## 1. Sign in

![Tarsier login screen](images/01-login.png)

Enter the admin username and password configured through environment variables. Sessions use a signed `HttpOnly` cookie. Failed attempts are rate-limited and locked out per client IP according to `auth.max_login_attempts` and `auth.lockout`.

After login, the header provides:

- global time range and auto-refresh controls
- a theme selector for system, light, and dark appearance
- the current username and logout action

See [Security](Operations-Security) for session and CSRF details.

---

## 2. Overview

![Tarsier overview dashboard](images/02-overview-dashboard.png)

The Overview is the landing page after login. It shows:

- system status and current version
- host CPU, memory, and load summaries
- firing alerts and their severity
- discovered containers and their state
- quick links into host, container, log, and request views

When a newer release is known, a banner appears above the page content with the available version and a link to the release page. See [Update Checks & Upgrades](Features-Update-Checks).

---

## 3. Host

![Tarsier host monitoring dashboard](images/03-host-metrics.png)

The Host page shows CPU utilization, load average, memory and swap, network throughput, disk throughput, filesystem usage, and the 14-day daily rollup table. Charts follow the global time-range selector.

If host metrics are empty in a container, confirm the `/host/proc`, `/host/sys`, and `/host/root` mounts and the corresponding `HOST_*` variables. See [Host Monitoring](Features-Host-Monitoring).

---

## 4. Containers

![Tarsier containers list](images/04-containers-list.png)

The Containers page has Running and Exited tabs, name and image search, and columns for health, CPU and memory, network I/O, restart count, and actions.

Use **Details** to open a container's time-series charts and lifecycle event history, or **Logs** to jump directly to its log source.

![Tarsier container detail](images/05-container-detail.png)

See [Container Monitoring](Features-Container-Monitoring).

---

## 5. Logs

![Tarsier log explorer](images/06-log-explorer.png)

The Logs page lets you pick a source, request live tail updates, search text or a regular expression, filter by severity, stream, and time, wrap long lines, and enter fullscreen.

Choosing **Context** on a line opens the surrounding lines with the target highlighted.

![Tarsier log context modal](images/07-log-context-modal.png)

Queries are scoped to one source. The source can be a Docker container or a configured host file. See [Log Explorer & Search](Features-Log-Explorer).

---

## 6. Requests

![Tarsier request telemetry view](images/12-requests-analytics.png)

The Requests page presents application request data sent to Tarsier's ingest endpoint. Choose a source and time range to view:

- a summary table of request counts, error counts, latency average/min/max, and p50/p95/p99 by time bucket
- the current storage tier and bucket grouping used for the query
- top routes sorted by volume
- client family totals such as browser, mobile, command-line client, bot, and other

Request telemetry is disabled by default. Enable `ingest.enabled`, restart, and create an API key in **Settings → Ingest Keys** before sending records. See [Request Telemetry](Features-Request-Telemetry) and [Request Ingest & Operations](Features-Request-Ingest).

---

## 7. Alerts

![Tarsier alerts dashboard](images/08-alert-rules.png)

The Alerts page lists currently firing alerts, configured rules with live state indicators, rule templates, and a separate Alert History tab. It also provides **Test Email** and **Test Discord** actions.

Clicking **+ New Rule** opens the guided three-step builder. The final step runs a live dry-run preview against current telemetry before the rule is saved.

![Tarsier alert rule builder](images/09-alert-rule-modal.png)

Disabled notification channels are shown in the builder with a note that they are not configured. See [Alert Rules & Evaluation](Features-Alert-Rules) and [Notification Channels](Features-Notification-Channels).

---

## 8. Settings

The Settings page combines storage health, ingest key management, runtime settings, maintenance actions, and cleanup history.

### Storage and retention overview

![Tarsier settings and storage health](images/10-settings-retention.png)

The top of the page shows system health, sanitized active configuration, log storage consumption against its cap, SQLite database sizes, and the configured retention windows.

### Ingest keys

![Tarsier ingest key management](images/13-ingest-keys.png)

Create named bearer keys for request ingest, optionally binding a key to one source. The full key is displayed only once; only its hash is stored. Keys can be revoked from the same table.

### Runtime settings

![Tarsier editable runtime settings](images/14-runtime-settings.png)

Editable sections can be saved from the page and stored in `config.db`. Each section shows whether it came from YAML or the database. **Reset to YAML** removes the stored override. Fields that require a process restart are reported after saving.

See [Runtime Settings](Features-Runtime-Settings).

### Cleanup history and reports

The lower part of Settings lists cleanup runs, dry runs, reclaimed bytes, purged item counts, delivery status, and a **View Report** action.

![Tarsier pre-cleanup report modal](images/11-cleanup-report-modal.png)

Reports include expired log, metric, container event, alert event, and request telemetry counts. See [Cleanup Reports & Dry Run](Features-Cleanup-Reports).
