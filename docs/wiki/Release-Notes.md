# Release Notes from v0.3.3

This page summarizes behavior added or fixed after release `v0.3.3` through `v0.5.5`, current `main`, and unreleased work on the request query branch. It focuses on what changed for operators. For full commit history, see the repository log.

---

## Unreleased after v0.5.5

### Request query API, Requests UI, and request documentation

- Added `GET /api/v1/requests/summary`, `/requests/routes`, `/requests/clients`, and `/requests/recent`.
- Added the Requests page with source and time-range selection, summary buckets, latency percentiles, top routes, and client family totals.
- Added bounded query limits for bucket count, time span, row scan count, and result size.
- Documented request telemetry, ingest, analytics, privacy, and retention.
- The reworked wiki in this directory reflects the current branch.

### Request rollups and tiered retention

- Added `req_1h` hourly and `req_1d` daily request rollup tables in `metrics.db`.
- Added a 12-bucket latency histogram and percentiles calculated from merged histograms.
- Added tiered request retention with validation that requires `raw <= hourly <= daily`.
- Cleanup prunes request tiers and removes unused request dictionary entries.
- Pre-cleanup reports include request telemetry counts.
- Raw request deletion is guarded by the completed hourly rollup watermark so unaggregated raw data is not lost.

---

## v0.5.5

### Request ingest endpoint and API keys

- Added opt-in `POST /api/v1/ingest/requests`, disabled by default.
- Accepts NDJSON or a JSON array, up to 500 records and 1 MiB per request.
- Requires a bearer API key with the `tsr_` prefix; dashboard session cookies are not accepted for ingest.
- Added key creation, listing, and revocation in Settings and under `/api/v1/ingest/keys`.
- Keys store only a SHA-256 hash, show the secret once, can be bound to a single source, and are capped at 50 active keys.
- Added validation for source length, path length, status range, non-negative duration, IP syntax, User-Agent truncation, future skew, and raw retention age.
- Added per-record rejection reporting with up to 10 errors and optional sampling.

### Spool worker with exactly-once cursor

- Added a background worker that drains spool segments into `metrics.db`.
- Tracks an exactly-once cursor in `config.db`.
- Detects and quarantines poison records instead of blocking the queue.
- Exposes worker counters (`accepted`, `rejected_full`, `poison`, `rows_written`, `lag_bytes`) through the system health response.
- Enforces `ingest.max_raw_rows` by trimming older raw rows in bounded batches.

### Pre-push hook

- Added a pre-push hook that runs lint and tests in an ephemeral Docker environment.

---

## v0.5.0

### Request ingest schema, record model, and bounded dictionary

- Added the request ingest schema, record types, HTTP method and User-Agent family codes.
- Added bounded dictionaries in `metrics.db` for sources, routes, and User-Agent labels.
- Added validation and normalization for incoming request records.

### Segmented request spool

- Added an append-only segmented spool under `<storage.path>/ingest/`.
- Bounded by `ingest.segment_max_bytes` and `ingest.max_spool_bytes`.
- Returns HTTP 503 with `Retry-After` when the spool is full.

### User-Agent classification and route normalization

- Added a bounded User-Agent classifier that maps raw strings to families and compact labels.
- Added route normalization, for example collapsing numeric IDs and UUIDs.
- Query strings are stripped before route storage.
- Both classifiers operate without storing unbounded raw label cardinality.

### Alert outbox claim-race fix

- Fixed an alert dispatcher retry loop where retries could claim in-flight notifications.
- Failed notifications now retry without duplicating or stalling delivery.

---

## v0.4.3

### GitHub release update checker

- Added an optional update checker that queries GitHub Releases for the configured repository.
- Persists the latest status in `config.db`.
- Respects `ETag` caching, enforces a 10-second timeout, limits redirects, and never downloads or executes releases.
- Air-gapped deployments can disable it.

### Health API and UI update banner

- Added `update` status to `GET /api/v1/system/health`.
- Added `POST /api/v1/system/update-check` for manual checks, rate-limited to once per minute.
- Added an update banner in the UI linking to the release page.
- Added `update_check` settings and runtime override support.

### Database-backed runtime settings

- Added the `setting` table in `config.db`.
- Added editable sections: `retention`, `notifiers_public`, `update_check`, and `ingest`.
- Added `GET /api/v1/settings`, `GET/PUT/DELETE /api/v1/settings/{section}`.
- Added the Runtime Settings UI section showing source (YAML or database), version, restart-required fields, and reset to YAML.
- Saved section values override the same YAML section as a whole.
- Secrets remain YAML/environment only and are excluded from the settings API.

---

## Related pages

- [Overview](Home)
- [Runtime Settings](Features-Runtime-Settings)
- [Update Checks & Upgrades](Features-Update-Checks)
- [Request Telemetry](Features-Request-Telemetry)
- [Request Ingest & API Keys](Features-Request-Ingest)
- [Request Analytics & Queries](Features-Request-Analytics)
- [Retention & Cleanup](Operations-Retention)
