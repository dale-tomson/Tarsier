# Roadmap

This roadmap describes the kinds of capabilities planned for Tarsier. It is intentionally unordered and has no release dates. Everything here must respect Tarsier's core constraints: a single static Go binary, a memory budget under 256 MB (normally 60–120 MB), low CPU, no CGO, no Node.js build chain, and no external databases.

---

## Architectural invariants

Every future feature must preserve:

- **Resource budget:** container memory below 256 MB (`GOMEMLIMIT=200MiB`), targeting 60–120 MB RSS and under 5% of one CPU core at idle/normal load.
- **Pure Go, single binary:** `CGO_ENABLED=0` builds for `linux/amd64`, `linux/arm64`, and local development.
- **Zero build chain:** vendored frontend assets embedded with `embed.FS`; no `package.json` or bundlers.
- **Bounded state:** every map, buffer, queue, and cache has an explicit upper bound.

---

## Planned capabilities

### Secret and credential leak shield

Applications sometimes log passwords, bearer tokens, database URLs, or API keys by accident. A future streaming scanner would mask recognizable secrets in log lines before they are compressed and stored, so credentials do not end up in log chunks, alerts, or cleanup reports.

### Synthetic probes and TLS expiry monitoring

A lightweight probing engine for HTTP/HTTPS status, response time, TCP port reachability, and TLS certificate lifetime. Results would feed the existing time-series store and alert rule builder, making it possible to warn about expiring certificates or unreachable endpoints without running a separate uptime tool.

### Automatic deployment and container replacement detection

When a container is recreated or its image digest changes, Tarsier would record a deployment lifecycle event and mark it on metric charts. This helps correlate a performance change or error spike with a rollout without manually checking CI/CD logs.

### Post-mortem process snapshots on alert breaches

When a host CPU or memory alert fires, Tarsier would capture a point-in-time snapshot of the top processes by CPU and memory and attach it to the incident. This preserves evidence for transient off-hours spikes that resolve before an operator logs in.

### Built-in service and database mini-exporters

Small native collectors for common services such as Redis, PostgreSQL, MySQL, and systemd. They would gather core health signals (memory and cache hit ratio, connection counts, replication lag, failed units) over a single bounded connection, avoiding the overhead of standalone Prometheus exporters for small deployments.

### Log anomaly and novel pattern detection

A bounded in-memory baseline of normalized log patterns that can flag new or suddenly frequent error signatures even when no explicit alert rule exists. Memory use stays predictable through fixed-capacity tracking.

### Per-source log rate limiting and buffer protection

A per-source token bucket that limits how many lines one runaway container or file can push into memory and storage per second, with dropped-line counters and warnings so a noisy service cannot starve host telemetry or other sources.

### Federated fleet observability

A separate lightweight central hub for teams running multiple Tarsier instances, with single sign-on and combined views across nodes. Each edge node would keep its own data and local alerting, while the hub queries or receives summaries on demand. This would be a distinct component rather than expanding the single-server binary.

---

## Related pages

- [Overview](Home)
- [Architecture & Key Concepts](Introduction-Architecture)
- [Release Notes](Release-Notes)
- [Contributing & Testing](Developer-Contributing)
