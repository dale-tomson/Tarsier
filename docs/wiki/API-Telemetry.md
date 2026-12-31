# Host, Metrics & Containers API

Read endpoints for host time series, daily summaries, and Docker container telemetry. For exact schemas see [`docs/openapi.yaml`](https://github.com/dale-tomson/Tarsier/blob/main/docs/openapi.yaml). Background behavior is documented in [Host Monitoring](Features-Host-Monitoring) and [Container Monitoring](Features-Container-Monitoring).

All endpoints require the dashboard session cookie and are read-only.

---

## Host time series

`GET /api/v1/host/metrics`

| Parameter | Required | Notes |
|---|---|---|
| `metric` | Yes | Metric name, e.g. `cpu_pct`, `mem_used_pct`, `disk_used_pct`, `net_rx_bps` |
| `entity` | No | Defaults to `host` |
| `from` | No | Epoch seconds or RFC 3339; defaults to `to - 1h` |
| `to` | No | Epoch seconds or RFC 3339; defaults to now; clamped to `now + 60s` |
| `step` | No | `auto` (default), `raw`/`10s`, `1m`, or `5m` |

Span limits: `raw`/`10s` up to 24h, `1m` up to 7d, `5m`/`auto` up to 30d. `from` must be before `to`. Responses contain `entity`, `metric`, `step`, `from`, `to`, and `points[]` with `ts` (epoch ms), `v`, and optional `min`/`max` for downsampled buckets. Row count is capped at 10,000 points.

```bash
curl -fsS -b cookies.txt \
  'http://127.0.0.1:8080/api/v1/host/metrics?metric=cpu_utilization&step=1m&from=1700000000&to=1700003600'
```

---

## Daily summaries

### Today's summary

`GET /api/v1/metrics/daily/summary` returns today's running averages and peaks:

- `date`
- `host.cpu` (`avg_pct`, `peak_pct`, `cores`) and `host.ram` (`avg_bytes`, `peak_bytes`, `total_bytes`)
- `containers[]` with name and per-container CPU/RAM averages, peaks, and memory limit

Results are cached briefly using `cache.overview_ttl`.

### Multi-day history

`GET /api/v1/metrics/daily?entity=host&days=14&include_today=true`

| Parameter | Default | Notes |
|---|---|---|
| `entity` | `host` | `host` or a container name |
| `days` | `14` | Number of days (capped at 90) |
| `include_today` | `false` | Include today's partial rollup |

Returns `entity`, `days`, and `history[]` with `date`, CPU average/peak, and RAM average/peak from the `sample_1d` rollup.

---

## Containers

### List containers

`GET /api/v1/containers` returns:

```json
{
  "docker_connected": true,
  "containers": [
    {
      "id": "…",
      "name": "api-server",
      "image": "ghcr.io/example/api:1.2.3",
      "state": "running",
      "health": "green",
      "uptime_s": 86400,
      "restart_count": 0,
      "first_seen": "2026-12-30T10:00:00Z",
      "last_seen": "2026-12-31T10:00:00Z",
      "metrics": { "cpu_pct": 2.1, "mem_used": 52428800, "mem_limit": 268435456, "mem_pct": 19.5, "net_rx_bps": 0, "net_tx_bps": 0 },
      "today": { "cpu": { "avg_pct": 1.8, "peak_pct": 12.4 }, "ram": { "avg_bytes": 50000000, "peak_bytes": 60000000 } }
    }
  ]
}
```

`health` is derived from state and restart count: running with no restarts is `green`, running with restarts or restarting/paused is `amber`, exited/dead/destroyed is `red`. Exited containers remain visible for `retention.containers_exited` (default 6h).

### Container detail

`GET /api/v1/containers/{name}` accepts a container name or ID and returns `{container, daily_history, recent_events}`. `recent_events[]` entries contain `id`, `ts`, `type`, and `detail`. Unknown containers return `404`.

If Docker is not connected, the list endpoint returns `docker_connected: false` and an empty array; detail returns `404`.

---

## Errors and limits

| Status | Code | When |
|---|---|---|
| `400` | `invalid_param` | Missing metric, bad timestamp, `from >= to`, unsupported step/sort, or span exceeds limit |
| `404` | `not_found` | Unknown container |

---

## Related pages

- [Host Monitoring](Features-Host-Monitoring)
- [Container Monitoring](Features-Container-Monitoring)
- [API Overview](API-Endpoints)
- [Alerts API](API-Alerts)
