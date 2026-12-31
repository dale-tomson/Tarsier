<p align="center">
  <img src="icon.svg" alt="Tarsier Icon" width="160">
</p>

<h1 align="center">Tarsier</h1>

<p align="center">
  <strong>Ultra-lightweight, self-hosted, single-server observability engine and dashboard.</strong>
</p>

<p align="center">
  <a href="https://github.com/dale-tomson/Tarsier/releases"><img src="https://img.shields.io/github/v/release/dale-tomson/Tarsier?include_prereleases&sort=semver&color=orange" alt="Release Version"></a>
  <a href="https://golang.org"><img src="https://img.shields.io/badge/go-1.27-blue.svg" alt="Go Version"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-AGPL--3.0-blue.svg" alt="License: AGPL-3.0"></a>
  <a href="#hard-operational-budgets"><img src="https://img.shields.io/badge/cgo-disabled-success.svg" alt="Zero CGO"></a>
  <a href="#hard-operational-budgets"><img src="https://img.shields.io/badge/node.js-none-success.svg" alt="Zero Node"></a>
</p>

**Tarsier** is a single-server observability engine and web dashboard for VPS nodes, homelabs, and edge deployments where monitoring must not compete with production workloads. It ships as one static Go binary (`CGO_ENABLED=0`) and multi-arch container image (`linux/amd64`, `linux/arm64`) targeting **`< 256 MB` RAM** (`GOMEMLIMIT=200MiB`). It combines host telemetry, Docker container monitoring, compressed log storage and search, alert rules with Discord and SMTP notifications, request telemetry with tiered retention, database-backed runtime settings, update checks, and pre-cleanup reports in one process with no external dependencies or frontend build chain.

<p align="center">
  <img src="docs/wiki/images/02-overview-dashboard.png" alt="Tarsier Overview Dashboard" width="100%">
</p>

---

<a name="beta-notice"></a>
> [!WARNING]
> ### BETA TEST SOFTWARE
> Tarsier is currently in active Beta testing. Core architectural systems and functional modules are implemented and tested, but breaking changes to configuration schemas, REST API contracts, or on-disk storage layouts may occur before a stable `v1.0.0` release.

---

## Hard Operational Budgets

| Resource Dimension | Budget / Target | Implementation |
|---|---|---|
| **Container Memory** | `< 256 MB` cgroup ceiling (`60–120 MB` RSS normal) | `GOMEMLIMIT=200MiB`, fixed ring buffers, bounded channels, `sync.Pool` |
| **CPU Overhead** | `< 5%` of one core idle/normal (`0.1–0.5 CPU`) | Zero-alloc `[]byte` log scanning (`< 10 µs`/line), single-writer SQLite queues |
| **Native Dependencies** | Zero CGO | Pure Go (`modernc.org/sqlite`, `klauspost/compress/zstd`), compiles with `CGO_ENABLED=0` |
| **Frontend Runtime** | Zero Node.js | Vendored `petite-vue` (~6 KB), `Pico.css` v2, and `uPlot` embedded via `embed.FS` |
| **Storage Architecture** | Two SQLite DBs (`config.db`, `metrics.db`) plus log chunks | Append-only `64 KB` Zstd `.chunk` files for logs; no `logs.db` or FTS5 tables |

---

## Quick Start

The fastest path on a Linux host with Docker is the deployment bundle installer:

```bash
curl -fsSL https://raw.githubusercontent.com/dale-tomson/Tarsier/main/deploy/install.sh | bash -s -- --start
```

The installer prepares `.env` and `tarsier.yaml`, generates a session secret, and starts the container with the deployment bundle. For a pinned release, custom directory, or the other installation options:

- **Single Docker command for local evaluation** — see [Quick Install](https://github.com/dale-tomson/Tarsier/wiki/Quick-Install).
- **Manual Compose, bare-metal binary, systemd, reverse proxies, and Docker Desktop caveats** — see [Deployment Options](https://github.com/dale-tomson/Tarsier/wiki/Setup-Deployment).
- **Host mounts, Docker socket permissions, and environment variables** — see [Configuration Model & Reload](https://github.com/dale-tomson/Tarsier/wiki/Setup-Configuration) and [Full Environment Breakdown](https://github.com/dale-tomson/Tarsier/wiki/Setup-Environment-Reference).

The example admin password hash commonly used for local evaluation is `admin`; change it and set a random `TARSIER_SESSION_SECRET` before exposing an instance.

---

## Core Capabilities

- **Host monitoring** — direct `procfs`, `sysfs`, and `statfs` collection for CPU, load, memory, disk, and network metrics with `10s` raw samples and `1m`/`5m`/`1d` rollups. See [Host Monitoring](https://github.com/dale-tomson/Tarsier/wiki/Features-Host-Monitoring).
- **Container monitoring** — discovery, live resource stats, health indicators, restart counts, and lifecycle events over the Docker socket without the Docker SDK. See [Container Monitoring](https://github.com/dale-tomson/Tarsier/wiki/Features-Container-Monitoring).
- **Log explorer and search** — zero-alloc timestamp and level detection, compressed chunk storage, text and regex search, severity/time filters, live tail, and surrounding-line context. See [Log Explorer & Search](https://github.com/dale-tomson/Tarsier/wiki/Features-Log-Explorer).
- **Request telemetry** — opt-in authenticated ingest with API keys, a bounded disk spool, exactly-once worker ingestion, hourly and daily rollups, latency percentiles, and tiered retention. See [Request Telemetry](https://github.com/dale-tomson/Tarsier/wiki/Features-Request-Telemetry).
- **Alerting and notifications** — metric, container lifecycle, and log pattern rules with sustained durations, cooldowns, recovery notifications, Discord webhooks, and SMTP email. See [Alert Rules & Evaluation](https://github.com/dale-tomson/Tarsier/wiki/Features-Alert-Rules) and [Notification Channels](https://github.com/dale-tomson/Tarsier/wiki/Features-Notification-Channels).
- **Runtime settings** — database-backed overrides for selected configuration sections with live reload or restart-required reporting. See [Runtime Settings](https://github.com/dale-tomson/Tarsier/wiki/Features-Runtime-Settings).
- **Cleanup reports and maintenance** — scheduled retention cleanup, emergency log eviction, pre-cleanup digest reports, dry runs, and SQLite maintenance. See [Cleanup Reports & Dry Run](https://github.com/dale-tomson/Tarsier/wiki/Features-Cleanup-Reports).
- **Update checks** — optional GitHub release checks with a persisted status and dashboard banner; updates are never downloaded or installed automatically. See [Update Checks & Upgrades](https://github.com/dale-tomson/Tarsier/wiki/Features-Update-Checks).

---

## Documentation

Full operational, API, and developer documentation is maintained in the [GitHub Wiki](https://github.com/dale-tomson/Tarsier/wiki). The canonical REST contract is [`docs/openapi.yaml`](docs/openapi.yaml).

| Section | Pages |
|---|---|
| **Introduction** | [Overview](https://github.com/dale-tomson/Tarsier/wiki/Home) · [Architecture & Key Concepts](https://github.com/dale-tomson/Tarsier/wiki/Introduction-Architecture) · [Contributing & Testing](https://github.com/dale-tomson/Tarsier/wiki/Developer-Contributing) · [Release Notes](https://github.com/dale-tomson/Tarsier/wiki/Release-Notes) |
| **Walkthrough** | [Guided UI Walkthrough](https://github.com/dale-tomson/Tarsier/wiki/Walkthrough) |
| **Quick Install** | [Quick Install](https://github.com/dale-tomson/Tarsier/wiki/Quick-Install) |
| **Setup & Configuration** | [Deployment Options](https://github.com/dale-tomson/Tarsier/wiki/Setup-Deployment) · [Configuration Model & Reload](https://github.com/dale-tomson/Tarsier/wiki/Setup-Configuration) · [Full YAML Breakdown](https://github.com/dale-tomson/Tarsier/wiki/Setup-YAML-Reference) · [Full Environment Breakdown](https://github.com/dale-tomson/Tarsier/wiki/Setup-Environment-Reference) |
| **Features** | [Host Monitoring](https://github.com/dale-tomson/Tarsier/wiki/Features-Host-Monitoring) · [Container Monitoring](https://github.com/dale-tomson/Tarsier/wiki/Features-Container-Monitoring) · [Log Explorer & Search](https://github.com/dale-tomson/Tarsier/wiki/Features-Log-Explorer) · [Request Telemetry](https://github.com/dale-tomson/Tarsier/wiki/Features-Request-Telemetry) · [Alert Rules & Evaluation](https://github.com/dale-tomson/Tarsier/wiki/Features-Alert-Rules) · [Notification Channels](https://github.com/dale-tomson/Tarsier/wiki/Features-Notification-Channels) · [Runtime Settings](https://github.com/dale-tomson/Tarsier/wiki/Features-Runtime-Settings) · [Cleanup Reports & Dry Run](https://github.com/dale-tomson/Tarsier/wiki/Features-Cleanup-Reports) · [Update Checks & Upgrades](https://github.com/dale-tomson/Tarsier/wiki/Features-Update-Checks) |
| **API Endpoints** | [API Overview](https://github.com/dale-tomson/Tarsier/wiki/API-Endpoints) · [Authentication & Sessions](https://github.com/dale-tomson/Tarsier/wiki/API-Auth) · [System & Updates](https://github.com/dale-tomson/Tarsier/wiki/API-System) · [Runtime Settings](https://github.com/dale-tomson/Tarsier/wiki/API-Settings) · [Host, Metrics & Containers](https://github.com/dale-tomson/Tarsier/wiki/API-Telemetry) · [Logs](https://github.com/dale-tomson/Tarsier/wiki/API-Logs) · [Alerts](https://github.com/dale-tomson/Tarsier/wiki/API-Alerts) · [Cleanup & Reports](https://github.com/dale-tomson/Tarsier/wiki/API-Cleanup) · [Request Ingest & Keys](https://github.com/dale-tomson/Tarsier/wiki/API-Request-Ingest) · [Request Analytics](https://github.com/dale-tomson/Tarsier/wiki/API-Request-Analytics) · [Automation Recipes](https://github.com/dale-tomson/Tarsier/wiki/API-Recipes) |
| **Operations & Security** | [Operational Limits](https://github.com/dale-tomson/Tarsier/wiki/Operations-Limits) · [Retention & Cleanup](https://github.com/dale-tomson/Tarsier/wiki/Operations-Retention) · [Privacy & Data Handling](https://github.com/dale-tomson/Tarsier/wiki/Operations-Privacy) · [Security](https://github.com/dale-tomson/Tarsier/wiki/Operations-Security) · [Troubleshooting](https://github.com/dale-tomson/Tarsier/wiki/Operations-Troubleshooting) |
| **Roadmap** | [Roadmap](https://github.com/dale-tomson/Tarsier/wiki/Roadmap) |
| **OpenAPI** | [`openapi.yaml`](docs/openapi.yaml) · [API client and spec notes](docs/README.md) |

---

## Building from Source

### Prerequisites
* Go 1.27+
* Pure Go build: zero C compiler (gcc/clang) and zero Node.js/npm dependencies.

```bash
# Clone the repository
git clone https://github.com/dale-tomson/Tarsier.git
cd Tarsier

# Install pre-push hook (runs lints and tests in an ephemeral Docker container)
make hooks

# Run test suite with race detector
make test

# Build single static binary (output at bin/tarsier)
make build

# Validate the example configuration
./bin/tarsier -test-config -config ./tarsier.example.yaml
```

To build the minimal distroless Docker container image locally:

```bash
docker build -t tarsier:local .
```

---

## Security Best Practices

- **TLS reverse proxy:** Terminate HTTPS in production with Caddy, Nginx, or Traefik and configure `server.base_url` and `server.trusted_proxies` correctly.
- **Host and Docker access:** Mount `/var/run/docker.sock` and host `/proc`, `/sys`, `/` paths read-only; grant socket access with a minimal UID/GID or `group_add` strategy.
- **Secrets management:** Keep `TARSIER_ADMIN_PASSWORD_HASH`, `TARSIER_SESSION_SECRET`, SMTP credentials, and Discord webhook URLs in environment variables or expanded YAML, never in committed files or runtime settings.
- **Request ingest keys:** Store key secrets once, bind keys to a single source where possible, and rotate or revoke unused keys from Settings or the API.

See [Security](https://github.com/dale-tomson/Tarsier/wiki/Operations-Security), [Deployment Options](https://github.com/dale-tomson/Tarsier/wiki/Setup-Deployment), and [Request Ingest & API Keys](https://github.com/dale-tomson/Tarsier/wiki/Features-Request-Ingest) for the full guidance.

---

## License

This project is licensed under the [GNU Affero General Public License v3](LICENSE).
