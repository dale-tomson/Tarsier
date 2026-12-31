# Introduction to Tarsier

**Tarsier** is a lightweight, self-hosted, single-server observability engine and web dashboard. It ships as one static Go binary (`CGO_ENABLED=0`) and a multi-architecture container image (`linux/amd64`, `linux/arm64`).

It brings host telemetry, Docker container monitoring, compressed log storage and search, alerting, pre-cleanup reports, request telemetry, runtime settings, and update checks into one process with no external database or frontend build chain.

> **Beta software:** Core subsystems are implemented and tested with the race detector enabled. Configuration schemas, API contracts, and on-disk formats may still change before `v1.0.0`.

---

## What Tarsier is designed for

Tarsier targets single VPS nodes, homelabs, and edge servers where monitoring must not compete with production workloads.

| Dimension | Target | How it is enforced |
|---|---|---|
| Container memory | `< 256 MB` cgroup ceiling, `60–120 MB` typical RSS | `GOMEMLIMIT=200MiB`, bounded caches and queues, pooled buffers |
| CPU overhead | `< 5%` of one core at idle | 10-second collection intervals, single-writer SQLite queues |
| Native dependencies | Zero CGO | Pure-Go SQLite and Zstandard; direct `/proc`, `/sys`, and Docker socket clients |
| Frontend tooling | Zero Node.js | Vendored `petite-vue`, Pico.css, and uPlot embedded in the Go binary |
| Storage layout | Two SQLite databases plus log chunk files | `config.db`, `metrics.db`, and `/data/logs/` |

Continue with [Architecture & Key Concepts](Introduction-Architecture) for the data model and system boundaries.

---

## Where to start

| If you want to... | Start here |
|---|---|
| See the interface before installing | [Guided UI Walkthrough](Walkthrough) |
| Get a running instance in a few minutes | [Quick Install](Quick-Install) |
| Choose Docker, Compose, systemd, or a reverse proxy | [Deployment Options](Setup-Deployment) |
| Look up a YAML key or environment variable | [Full YAML Breakdown](Setup-YAML-Reference) or [Full Environment Breakdown](Setup-Environment-Reference) |
| Understand a specific capability | [Features](Features-Request-Telemetry) |
| Call the REST API or automate a task | [API Endpoints](API-Endpoints) and [Automation Recipes](API-Recipes) |
| Understand limits, data lifetime, privacy, or hardening | [Operational Limits](Operations-Limits), [Retention & Cleanup](Operations-Retention), [Privacy & Data Handling](Operations-Privacy), [Security](Operations-Security) |
| Diagnose a problem | [Troubleshooting](Operations-Troubleshooting) |
| See planned capabilities | [Roadmap](Roadmap) |

---

## Capability map

- **Host monitoring:** direct `procfs`, `sysfs`, and `statfs` collection for CPU, load, memory, disk, and network metrics.
- **Container monitoring:** discovery, live resource stats, health indicators, restart counts, and lifecycle events over the Docker socket.
- **Log explorer:** bounded live tail, historical search, regex and severity filters, and surrounding-line context.
- **Alerting:** metric thresholds, log pattern windows, and container lifecycle rules with pending durations, cooldowns, and recovery notifications.
- **Request telemetry:** an authenticated ingest endpoint with API keys, a disk spool, a background worker, hourly/daily rollups, and bounded analytics queries.
- **Runtime settings:** selected configuration sections can be overridden from the database through the UI or API without editing YAML.
- **Update checks:** an optional GitHub release check with a dashboard banner and persisted status.
- **Retention and cleanup:** scheduled pruning, emergency log eviction, pre-cleanup digest reports, dry runs, and SQLite maintenance.

---

## Dashboard preview

![Tarsier Overview Dashboard](images/02-overview-dashboard.png)

The Overview gathers system status, host vitals, active alerts, and discovered containers in one screen. For a tour of every page, continue to the [Guided UI Walkthrough](Walkthrough).

---

## Project boundaries

- **Single server:** Tarsier observes one host and its local Docker daemon. Multi-node federation is on the [Roadmap](Roadmap).
- **Pull alerts, not arbitrary scripting:** rules evaluate built-in metric, log, and container signals; they do not run shell commands.
- **Read-only observation:** Tarsier reads logs, host data, and Docker metadata. It does not manage, restart, or modify containers.
- **No raw log database:** logs are stored as compressed chunk files, not SQLite rows or FTS indexes.

See [Developer & Contributing](Developer-Contributing) for build instructions, package layout, and testing requirements.
