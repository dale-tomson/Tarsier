# Architecture & Key Concepts

Tarsier is a single static Go process. It serves the web UI and REST API, collects host and Docker telemetry, stores logs in compressed files, evaluates alerts in memory, and drains optional request telemetry into SQLite. There are no external databases, agents, queues, or frontend build steps.

---

## Process shape

```text
                   +-----------------------------+
 browser / API --->|  HTTP server (chi/v5)       |
 ingest clients -->|  session auth / bearer keys |
                   +-------------+---------------+
                                 |
        +------------------------+-------------------------+
        |                        |                         |
   collectors               alert engine              request ingest
   host /proc /sys          rule cache + state         bearer endpoint
   Docker socket            dispatcher + outbox        disk spool
   file tailer              heartbeat worker           worker + rollups
        |                        |                         |
        +------------+-----------+-------------------------+
                     |
              storage layer
     +---------------+------------------+-------------------+
     |                                  |                   |
  config.db                        metrics.db         <data>/logs/
  settings, rules,                 samples, rollups,   compressed chunks
  sessions, offsets,               request raw and     + sparse indexes
  container events,                hourly/daily
  cleanup history,                 request rollups
  api keys, update status
```

Core packages live under `tarsier/internal/`. The embedded frontend lives under `tarsier/web/` and is compiled into the binary with `embed.FS`.

---

## Storage model

Tarsier writes to exactly two SQLite databases and two kinds of file storage.

| Store | Engine | Contents |
|---|---|---|
| `config.db` | SQLite, pure Go | Runtime settings overrides, alert rules and state, API keys, sessions, log sources and file offsets, container metadata and events, cleanup run history, update-check status |
| `metrics.db` | SQLite, pure Go | Host and container metric samples at raw, 1m, 5m, and 1d resolutions; request raw rows, hourly rollups, daily rollups, and dictionaries |
| `<storage.path>/logs/<source_id>/` | Zstandard files | Append-only daily `.chunk` blocks and sparse `.idx` index files |
| `<storage.path>/ingest/` | Segmented files | Append-only request ingest spool drained by the background worker |

### SQLite concurrency

Each database has one write connection driven by a dedicated single-writer goroutine and a bounded queue, plus a small read-only pool. This avoids write-lock contention while keeping dashboard queries responsive. Every database is opened in WAL mode with incremental auto-vacuum, bounded page cache, `mmap_size=0`, and explicit cleanup-vacuum steps.

See [Operational Limits](Operations-Limits) for queue sizes and memory budgets, and [Retention & Cleanup](Operations-Retention) for pruning.

---

## Host and container collection

- **Host:** reads mounted `procfs`, `sysfs`, and `statfs` directly. The `HOST_PROC`, `HOST_SYS`, and `HOST_ROOT` variables point at the host filesystems in a container.
- **Docker:** uses a small hand-written HTTP client over the Unix socket. It does not import the Docker SDK and never modifies containers.
- **Logs:** container stdout/stderr and configured host files are split into lines, parsed in place for timestamps and severities, compressed into blocks, and indexed.

---

## Alerting pipeline

```text
metric sample / log line / container event
  -> rule cache (compiled in memory)
  -> evaluator
  -> per-(rule, target) state machine: OK -> PENDING -> FIRING -> OK
  -> alert event stored in config.db
  -> notifier dispatcher -> outbox -> Discord / SMTP
```

Rules live in `config.db`, not YAML. `for_sec` acts as hysteresis, `cooldown_sec` controls repeat notifications, and `notify_recovery` controls resolution notices. Failed notification deliveries are retried from an outbox so transient network errors do not lose alerts.

---

## Request telemetry pipeline

```text
application -> POST /api/v1/ingest/requests (bearer API key)
            -> segmented disk spool (<storage.path>/ingest)
            -> worker (exactly-once cursor in config.db)
            -> req_raw + req_1h + req_1d in metrics.db
            -> Requests UI and /api/v1/requests/* query API
            -> retention cleanup
```

Request ingest is disabled by default. Raw rows retain IP and User-Agent details for the short raw window. Hourly and daily rollups contain only classified labels and aggregates. See [Request Telemetry](Features-Request-Telemetry) and [How Request Telemetry Works](Features-Request-Internals).

---

## Configuration model

Three layers determine effective configuration:

1. Built-in defaults compiled into the binary.
2. `tarsier.yaml`, with `${VAR}` and `${VAR:-default}` expansion and strict unknown-key rejection.
3. Saved overrides in `config.db` for an allowlist of sections: `retention`, `notifiers_public`, `update_check`, and `ingest`.

Secrets remain in environment variables or YAML expansion and are excluded from the database settings API. Some settings are reloadable; startup-only changes are listed in the response of the settings API. See [Configuration Model & Reload](Setup-Configuration).

---

## Update checker

An optional background checker requests the latest GitHub release and persists the result in `config.db`. It never downloads or executes updates. The status appears in the health API, Settings, and as a banner in the UI. See [Update Checks & Upgrades](Features-Update-Checks).

---

## Glossary

| Term | Meaning |
|---|---|
| Source | A log origin: a Docker container or a configured host file |
| Entity | A metric target such as `host`, `disk:/`, or `container:<name>` |
| Pending | A rule condition is true but `for_sec` has not elapsed yet |
| Firing | A rule condition has remained true and an alert event is active |
| Cooldown | Minimum interval between repeat notifications while firing |
| Raw tier | Full-resolution data, subject to the shortest retention |
| Rollup | Aggregated data at a coarser resolution for longer history |
| Spool | Append-only disk queue between request ingest and the worker |
| Watermark | Last completed hourly rollup bucket used to guard raw deletion |
| Outbox | Persisted notification queue for retrying failed deliveries |

---

## Related pages

- [Overview](Home)
- [Release Notes](Release-Notes)
- [Operational Limits](Operations-Limits)
- [Retention & Cleanup](Operations-Retention)
- [Developer & Contributing](Developer-Contributing)
