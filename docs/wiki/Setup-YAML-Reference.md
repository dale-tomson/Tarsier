# Full YAML Breakdown

This is the complete `tarsier.yaml` schema reference. For how values are resolved, validated, reloaded, and overridden, see [Configuration Model & Reload](Setup-Configuration). An annotated starting file is available at [`deploy/tarsier.example.yml`](https://github.com/dale-tomson/Tarsier/blob/main/deploy/tarsier.example.yml).

Durations accept Go units (`s`, `m`, `h`) and day suffixes such as `7d`. Byte sizes accept SI (`KB`, `MB`, `GB`) and IEC (`KiB`, `MiB`, `GiB`) units.

---

## `server`

| Key | Type | Default | Notes |
|---|---|---|---|
| `server.listen` | string | `":8080"` | HTTP bind address. |
| `server.base_url` | string | `""` | External canonical URL used in notification links and HTTPS cookie detection. Must be absolute when set. |
| `server.timezone` | string | `"UTC"` | IANA timezone or `Local`. |
| `server.trusted_proxies` | string list | `[]` | IPv4/IPv6 addresses or CIDRs allowed to supply forwarded client IP headers. |

## `auth`

| Key | Type | Default | Notes |
|---|---|---|---|
| `auth.session_ttl` | duration | `"24h"` | Session cookie lifetime. |
| `auth.max_login_attempts` | int | `5` | Failed logins per client IP before lockout. |
| `auth.lockout` | duration | `"15m"` | Lockout window returning HTTP `429`. |

Admin credentials and the session signing secret come from environment variables, not YAML.

## `storage`

| Key | Type | Default | Notes |
|---|---|---|---|
| `storage.path` | string | `"/data"` | Root for `config.db`, `metrics.db`, `logs/`, and `ingest/`. |
| `storage.logs_max_size` | bytes | `"3GiB"` | Physical cap on log chunks. Exceeding it triggers emergency eviction toward 90% of the cap. |
| `storage.metrics_max_size` | bytes | `"256MiB"` | Soft physical budget for `metrics.db`. |

## `retention`

Runtime-editable section: `retention`.

| Key | Type | Default | Notes |
|---|---|---|---|
| `retention.logs` | duration | `"7d"` | Retention for compressed log chunks and indexes. |
| `retention.metrics_raw` | duration | `"24h"` | Raw 10-second metric samples. |
| `retention.metrics_1m` | duration | `"7d"` | One-minute metric rollups. |
| `retention.metrics_5m` | duration | `"30d"` | Five-minute metric rollups. |
| `retention.metrics_1d` | duration | `"90d"` | Daily metric rollups. |
| `retention.containers_exited` | duration | `"6h"` | Exited/dead/destroyed container metadata and events kept before pruning. |

## `host`

| Key | Type | Default | Notes |
|---|---|---|---|
| `host.enabled` | bool | `true` | Enable host telemetry collection. |
| `host.interval` | duration | `"10s"` | Polling interval. |
| `host.disks` | string list | `[]` | Explicit mount points. Empty enables discovery. |
| `host.disk_exclude_fs` | string list | `["tmpfs", "overlay", "squashfs", "devtmpfs"]` | Filesystem types excluded during discovery. |

## `docker`

| Key | Type | Default | Notes |
|---|---|---|---|
| `docker.enabled` | bool | `true` | Enable Docker discovery and collection. |
| `docker.socket` | string | `"/var/run/docker.sock"` | Docker Engine Unix socket path. |
| `docker.stats_interval` | duration | `"10s"` | Container resource stats polling interval. |
| `docker.collect_logs` | bool | `true` | Stream container stdout/stderr into log storage. |
| `docker.collect_metrics` | bool | `true` | Collect container resource metrics. |
| `docker.include` | string list | `[]` | Name globs to include. Empty includes all. |
| `docker.exclude` | string list | `[]` in code; example sets `["tarsier"]` | Name globs excluded after includes. |

## `logs`

| Key | Type | Default | Notes |
|---|---|---|---|
| `logs.default_timezone` | string | `"UTC"` | Timezone assumed for log timestamps without an offset. |
| `logs.detect.max_scan_bytes` | int | `4096` | Initial bytes scanned per line for format/timestamp detection (`64..8192`). |
| `logs.detect.keyword_levels` | bool | `true` | Infer severity from keywords when no explicit level exists. |
| `logs.detect.hints` | bool | `true` | Mark inferred timestamps and levels in the UI. |
| `logs.files` | list of objects | `[]` | Host files to tail: each item has `name` and `path`, with glob support. |

## `notifiers`

Runtime-editable section: `notifiers_public`, which excludes secrets.

### Email

| Key | Type | Default | Notes |
|---|---|---|---|
| `notifiers.email.enabled` | bool | `false` | Enable SMTP delivery. |
| `notifiers.email.smtp_host` | string | `""` | SMTP host. |
| `notifiers.email.smtp_port` | int | `587` | SMTP port. |
| `notifiers.email.security` | string | `"starttls"` | `none`, `starttls`, or `tls`. |
| `notifiers.email.username` | string | `""` | SMTP username. Secret; YAML/env only. |
| `notifiers.email.password` | string | `""` | SMTP password. Secret; YAML/env only. |
| `notifiers.email.from` | string | `""` | RFC 5322 sender address. |
| `notifiers.email.to` | string list | `[]` | Recipient addresses. |

### Discord

| Key | Type | Default | Notes |
|---|---|---|---|
| `notifiers.discord.enabled` | bool | `false` | Enable Discord webhook delivery. |
| `notifiers.discord.webhook_url` | string | `""` | Webhook URL. Secret; YAML/env only. |
| `notifiers.discord.mention` | string | `""` | Optional mention prefix such as `@here` or a role mention. |

## `cleanup`

| Key | Type | Default | Notes |
|---|---|---|---|
| `cleanup.schedule` | cron string | `"0 3 * * *"` | Five-field cron expression. |
| `cleanup.batch_size` | int | `5000` | Rows deleted per database batch (`100..50000`). |
| `cleanup.batch_pause` | duration | `"50ms"` | Pause between batches. |
| `cleanup.report.enabled` | bool | `true` | Build pre-cleanup reports. |
| `cleanup.report.channels` | string list | `[]` in code; example uses `["discord","email"]` | Delivery channels. |
| `cleanup.report.min_attempts` | int | `2` | Delivery attempts before applying the failure policy. |
| `cleanup.report.retry_delay` | duration | `"10m"` | Delay between attempts. |
| `cleanup.report.on_failure` | string | `"proceed"` | `proceed` or `block`. |
| `cleanup.report.top_patterns` | int | `20` | Maximum normalized error patterns in the report. |
| `cleanup.report.sample_lines_per_pattern` | int | `2` | Exemplar log lines per pattern. |
| `cleanup.report.format` | string | `"text"` | `text` or `html`. |
| `cleanup.report.template` | string | `""` | Optional custom Go template path. |
| `cleanup.report.max_attachment` | bytes | `"8MiB"` | Maximum email report attachment size. |

## `cache`

| Key | Type | Default | Notes |
|---|---|---|---|
| `cache.max_sources` | int | `50` | Maximum distinct log/metric sources tracked in memory. Validator allows `1..10000`. |
| `cache.log_tail_lines` | int | `150` | Hot log lines per source (`50..2000`). |
| `cache.metric_max_series` | int | `2000` | In-memory hot metric series (`100..20000`). |
| `cache.metric_ring_points` | int | `60` | Ring points per series (`30..360`). |
| `cache.overview_ttl` | duration | `"3s"` | Overview response cache TTL. |
| `cache.query_ttl` | duration | `"3s"` | Range query cache TTL. |

## `heartbeat`

| Key | Type | Default | Notes |
|---|---|---|---|
| `heartbeat.enabled` | bool | `false` | Enable outbound uptime pings. |
| `heartbeat.url` | string | `""` | HTTP(S) ping URL. |
| `heartbeat.interval` | duration | `"5m"` | Ping interval. |
| `heartbeat.timeout` | duration | `"10s"` | Request timeout. |

## `update_check`

Runtime-editable section: `update_check`. Changes take effect after restart.

| Key | Type | Default | Notes |
|---|---|---|---|
| `update_check.enabled` | bool | `true` | Enable periodic GitHub release checks. |
| `update_check.interval` | duration | `"24h"` | Minimum `"1h"`. |
| `update_check.repo` | string | `"dale-tomson/Tarsier"` | GitHub `owner/repo` to query. |

The checker makes one outbound HTTPS request to the GitHub releases API per interval and never downloads or installs software. See [Update Checks & Upgrades](Features-Update-Checks).

## `ingest`

Runtime-editable section: `ingest`. Changes take effect after restart.

| Key | Type | Default | Notes |
|---|---|---|---|
| `ingest.enabled` | bool | `false` | Enable request ingest and the spool worker. |
| `ingest.segment_max_bytes` | int | `8388608` | Spool segment size (8 MiB). |
| `ingest.max_spool_bytes` | int | `268435456` | Total spool cap (256 MiB); must be at least `2 * segment_max_bytes`. |
| `ingest.max_raw_rows` | int | `2000000` | Maximum raw request rows retained. |
| `ingest.max_routes` | int | `500` | Maximum normalized route dictionary entries. |
| `ingest.sample_rate` | float | `1.0` | Sampling fraction, greater than 0 and at most 1. |
| `ingest.retention.raw` | duration | `"7d"` | Raw request retention. |
| `ingest.retention.hourly` | duration | `"30d"` | Hourly rollup retention. |
| `ingest.retention.daily` | duration | `"1825d"` | Daily rollup retention and long-term query horizon. |

Retention must satisfy `raw <= hourly <= daily`. See [Request Ingest & Operations](Features-Request-Ingest) and [Retention & Cleanup](Operations-Retention).

---

## Reload and restart behaviour

Most values can be reloaded with **Settings → Reload Configuration**, `POST /api/v1/system/reload`, or `SIGHUP`. Values read only at startup are listed in [Configuration Model & Reload](Setup-Configuration#reloading-configuration). A YAML edit never overwrites saved runtime setting sections; use **Reset to YAML** to remove a database override.

For environment variables and their fallbacks, continue to [Full Environment Breakdown](Setup-Environment-Reference).
