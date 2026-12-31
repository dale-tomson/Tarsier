# Host Monitoring

Host telemetry is collected directly from Linux `procfs`, `sysfs`, and `statfs`. Tarsier does not shell out to `top`, `df`, or similar utilities and does not require a host agent.

For the dashboard tour, see [Walkthrough](Walkthrough#3-host).

---

## What is collected

| Area | Source | Metrics |
|---|---|---|
| CPU | `/proc/stat` | Aggregate and per-core utilization, core count |
| Load | `/proc/loadavg` | 1m, 5m, and 15m averages |
| Memory | `/proc/meminfo` | Used/available RAM, cache, buffers, swap |
| Disks | `/proc/self/mountinfo` or `/proc/mounts`, `statfs`, `/proc/diskstats` | Capacity, used percentage, read/write throughput |
| Network | `/proc/net/dev` | RX/TX byte and packet rates, errors, drops for physical interfaces |

Virtual interfaces such as loopback, `veth*`, `docker*`, and `br-*` are excluded from network throughput so container bridge traffic does not inflate host rates.

---

## Host mounts and paths

In a container, mount host filesystems read-only and point Tarsier at them:

```yaml
host:
  enabled: true
  interval: "10s"
  disks: []
  disk_exclude_fs: ["tmpfs", "overlay", "squashfs", "devtmpfs"]
```

Wait: the paths are supplied through environment variables:

```yaml
environment:
  HOST_PROC: /host/proc
  HOST_SYS: /host/sys
  HOST_ROOT: /host/root
```

with mounts:

```yaml
volumes:
  - /proc:/host/proc:ro
  - /sys:/host/sys:ro
  - /:/host/root:ro,rslave
```

If `host.disks` is empty, Tarsier auto-discovers mounted filesystems and skips those in `host.disk_exclude_fs`. To monitor specific mounts, list them explicitly, for example `disks: ["/", "/var/lib/docker"]`.

On macOS or Windows Docker Desktop, `/proc` describes the Linux VM. See [Docker Desktop and non-Linux hosts](Setup-Deployment#docker-desktop-and-non-linux-hosts).

---

## Metric storage and charting

Live charts read from an in-memory `HotCache` ring buffer. Samples are also persisted in `metrics.db` at multiple resolutions:

| Table | Resolution | Default retention |
|---|---|---|
| `sample_raw` | 10 seconds | 24h |
| `sample_1m` | 1 minute | 7d |
| `sample_5m` | 5 minutes | 30d |
| `sample_1d` | 1 day | 90d |

The Host page offers synchronized charts and a 14-day daily rollup table showing average and peak values. See [Retention & Cleanup](Operations-Retention) for pruning rules.

---

## Configuration reference

| Key | Effect |
|---|---|
| `host.enabled` | Start or skip host collection. |
| `host.interval` | Polling cadence. Shorter intervals increase CPU and database writes. |
| `host.disks` | Explicit mount list. Empty means auto-discovery. |
| `host.disk_exclude_fs` | Filesystem types ignored during auto-discovery. |
| `cache.metric_max_series` / `cache.metric_ring_points` | Bound in-memory series and history. |
| `retention.metrics_*` | Bound on-disk history per resolution. |

Changes to `host.*` and cache sizes require a process restart. See [Full YAML Breakdown](Setup-YAML-Reference).

---

## API and alerting

Host series are queried through `GET /api/v1/host/metrics`, with rollups through `GET /api/v1/metrics/daily` and today's summary through `GET /api/v1/metrics/daily/summary`. See [Host, Metrics & Containers API](API-Telemetry).

Host metrics can drive metric threshold alert rules such as `cpu_pct`, `mem_used_pct`, `load_1m`, `disk_used_pct`, and network rates. See [Alert Rules & Evaluation](Features-Alert-Rules).

---

## Troubleshooting

- **No host data in Docker:** verify the host mounts and the `HOST_*` paths. In Docker Desktop, data reflects the VM.
- **Empty disks:** check `host.disk_exclude_fs`; an `overlay` root in a container host may be excluded unless a physical mount is visible.
- **CPU appears low or incorrect:** ensure `/host/proc` is the host's procfs, not the container's.
- **Old charts missing:** check retention settings and the cleanup history in Settings.
