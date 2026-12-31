# Developer & Contributing

This page covers build commands, repository layout, fixed engineering constraints, and the test workflow. For product behavior, start at [Introduction](Home).

---

## Fixed constraints

| Constraint | Requirement |
|---|---|
| CGO | Disabled. The binary builds with `CGO_ENABLED=0` for `linux/amd64`, `linux/arm64`, and local development platforms. |
| Frontend | No Node.js, npm, or bundler. Static assets are vendored and embedded with `embed.FS`. |
| Emojis | None anywhere: UI text, logs, comments, commits, PR descriptions, or documentation. |
| Memory | Container ceiling below 256 MB, `GOMEMLIMIT=200MiB`, bounded maps, queues, and ring buffers. |
| CPU | Idle target below 5% of one core. Avoid per-line regex compilation and unbounded polling. |
| SQLite | Two databases only: `config.db` and `metrics.db`. No raw log storage or FTS tables. |
| Logs | Single-source search, compressed `.chunk` blocks with `.idx` binary search. |
| Request telemetry | Raw IP and User-Agent data stay in raw rows only. Ingest is opt-in. |

---

## Repository layout

```text
tarsier/
  cmd/tarsier/       CLI entrypoint, flags, SIGHUP reload
  internal/
    config/          YAML loading, env expansion, defaults, validation, settings store
    db/              SQLite factory, PRAGMAs, single-writer queues
    auth/            Bcrypt verification, HMAC sessions, rate limiter, CSRF helpers
    model/           Shared types, log levels and streams, clock abstraction
    metrics/         Hot cache, sample writer, 1m/5m/1d rollups
    collector/       Host procfs/sysfs/statfs collector and file tailer
    docker/          Hand-rolled Docker socket client
    logs/            Structure detection, Zstd chunk writer, index reader, tail cache
    alert/           Rule store and cache, evaluators, state machine, notifiers, outbox, heartbeat
    ingest/          Request schema, spool, worker, dictionaries, classifier, rollups, API keys
    update/          GitHub release checker
    cleanup/         Report builder, deliverer, retention executor, DB maintenance
    api/             chi router, query caches, REST handlers, OpenAPI conformance test
  web/               index.html, JS modules, CSS, vendored petite-vue, Pico.css, uPlot
deploy/              Compose file, example YAML, environment template, installer
docs/                openapi.yaml, wiki, API guide
```

---

## Build and test

From the repository root:

```bash
make build
make test
```

Or directly inside `tarsier/`:

```bash
cd tarsier
CGO_ENABLED=0 go test -race ./...
gofmt -l -s .
go vet ./...
```

Useful commands:

```bash
# Static binary for Linux
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o bin/tarsier ./cmd/tarsier

# Validate configuration without starting
./bin/tarsier -test-config -config ./tarsier.yaml

# Print version
./bin/tarsier -version
```

---

## Test expectations

- **Parsers and config:** table-driven unit tests, including golden cases for timestamps, severity detection, and false-positive traps.
- **Alert state machine:** deterministic fake clocks for `for_sec`, cooldowns, and recovery.
- **Request ingest:** validation bounds, spool replay and poisoning, exactly-once cursor behavior, sampling, source binding, rollups, and raw cleanup watermark.
- **API changes:** update `docs/openapi.yaml` in the same change. `internal/api/openapi_test.go` checks the spec against required routes.
- **UI changes:** keep log lines and user-controlled fields rendered as text. `v-html` is not allowed. Pre-cleanup HTML reports render in a sandboxed iframe.
- **Memory-affecting changes:** give every new map, buffer, queue, or cache an upper bound and reuse byte slices where hot paths allocate.

---

## Frontend rules

- Vendored `petite-vue`, `Pico.css`, and `uPlot` live under `tarsier/web/static/vendor/`.
- No build step, no npm dependencies, no generated bundles.
- Use plain text rendering for untrusted content.
- Keep polling timers tied to page visibility and stop them when leaving a view.

---

## Git and pull requests

1. Create a topic branch from updated `main`.
2. Keep commits atomic and use imperative messages.
3. Use the repository pull request template, including the constraints checklist and test verification.
4. Run the full race test suite, formatting, and vet before pushing.
5. Update `docs/wiki/Release-Notes.md` with operator-visible changes for the current release or `Unreleased`, and keep version references in `docs/openapi.yaml`, `Readme.md`, `docs/README.md`, and relevant `docs/wiki/` pages aligned. The pre-push hook checks that the latest release tag is present in the wiki release notes; the wiki sync workflow publishes `docs/wiki/` after merge to `main`.
6. Never commit real secrets, webhook URLs, password hashes, or session secrets. Screenshots must use synthetic demo data.

---

## Related pages

- [Introduction](Home)
- [Architecture & Key Concepts](Introduction-Architecture)
- [Release Notes](Release-Notes)
- [Operational Limits](Operations-Limits)
