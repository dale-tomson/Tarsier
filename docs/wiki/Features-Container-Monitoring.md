# Container Monitoring

Tarsier discovers Docker containers, streams resource stats, indexes container logs, and records lifecycle events through a small HTTP-over-Unix-socket client. It does not import the Docker SDK and does not modify containers.

See the [Walkthrough](Walkthrough#4-containers) for UI screenshots.

---

## Discovery and filtering

The collector talks to `docker.socket`, default `/var/run/docker.sock`, and lists containers periodically. Inclusion and exclusion are name globs:

```yaml
docker:
  enabled: true
  socket: "/var/run/docker.sock"
  stats_interval: "10s"
  collect_logs: true
  collect_metrics: true
  include: []
  exclude: ["tarsier"]
```

- `docker.include`: when non-empty, only matching names are monitored.
- `docker.exclude`: applied after inclusion; the example excludes Tarsier's own container.
- `docker.collect_logs`: streams stdout/stderr into the log store.
- `docker.collect_metrics`: enables CPU, memory, and network stats.

If the Docker socket is unavailable or permission is denied, Tarsier logs the failure and continues with host monitoring.

---

## Resource metrics

Every `docker.stats_interval`, Tarsier collects:

- CPU percentage
- memory usage and configured limit
- network receive and transmit rates
- health status and restart count

Samples use the same multi-tier metric storage as host metrics, so container detail charts work across the global time range selector and daily rollups are available.

---

## Lifecycle events

Tarsier subscribes to Docker's event stream and records transitions including `start`, `stop`, `die`, `oom`, `restart`, `pause`, and `unpause` in `config.db`.

Events appear in the container detail view and can drive container alert rules. For example, an OOM rule can fire immediately on a single `oom` event, while a restart-loop rule can require several `die` or `restart` events in a window.

See [Alert Rules & Evaluation](Features-Alert-Rules).

---

## Exited container retention

Containers in `destroyed` state are removed immediately from UI and API listings. Containers that are exited, dead, or destroyed and do not restart are pruned after `retention.containers_exited` (default `6h`).

Pruning applies to container metadata and lifecycle events. Container log chunks are governed separately by `retention.logs`.

---

## Viewing containers

- **Containers list:** Running and Exited tabs, search, health indicator, CPU/RAM, network rates, restart count, and shortcuts to details and logs.
- **Container detail:** chronological charts, daily history, and the lifecycle event log.
- **Logs shortcut:** opens the Logs page scoped to that container source.

---

## API reference

- `GET /api/v1/containers` lists visible containers with latest stats.
- `GET /api/v1/containers/{name}` returns a container summary and event history.
- Container log sources appear in `GET /api/v1/sources` and are queried through `GET /api/v1/logs`.

See [Host, Metrics & Containers API](API-Telemetry) and [Logs API](API-Logs).

---

## Troubleshooting

- **Permission denied opening Docker socket:** run the container with access to the Docker group or as root; see [Deployment Options](Setup-Deployment#docker-socket-permissions).
- **Container missing from list:** check `docker.include` and `docker.exclude`, and verify the container has not been pruned after exiting.
- **OOM/restart alerts not firing:** confirm Docker events are reachable and the rule target matches the container name.
- **Missing logs:** confirm `docker.collect_logs` is true and the container writes to stdout/stderr rather than only files.
