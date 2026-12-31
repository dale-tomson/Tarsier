# Analytics & Queries

The Requests page in the web UI and the `/api/v1/requests/*` endpoints summarize ingested request telemetry: volume, error rates, latency percentiles, top routes, and client breakdowns.

See the [Walkthrough](Walkthrough#6-requests) for a screenshot.

---

## The Requests page

Open **Requests** in the main navigation. The page provides:

- **Source selector** populated from sources observed in the queried data; omit for all sources.
- **Time range** shared with the global controls or set explicitly.
- **Summary table** grouped into time buckets, with:
  - request count and error count
  - average, min, and max latency
  - p50, p95, and p99 latency
- **Tier and grouping indicator** showing which storage tier served the query.
- **Top routes** sorted by volume, with errors and latency statistics.
- **Client families** totals such as browser, mobile, CLI, bot, and other.

The page refreshes on the shared auto-refresh interval and stops when the tab is hidden or you leave the view.

---

## Storage tiers and automatic selection

Queries never scan every tier by default. With `tier=auto`:

1. **Raw** is used when the range starts within the raw retention window and spans no more than 6 hours.
2. **Hourly** is used when the range starts within hourly retention.
3. **Daily** is used otherwise.

You can force `tier=raw|hourly|daily` when you need a specific resolution. Raw rows are the most detailed but expire soonest; hourly and daily rollups cover longer ranges.

| Tier | Resolution | Best for |
|---|---|---|
| `raw` | Per request | Recent investigations, IP and UA labels, recent rows |
| `hourly` | 1-hour aggregates | Multi-day trends |
| `daily` | Local-day aggregates | Month/year trends |

Daily rollups are required for `group=week|month|year`, which bucket by the configured server timezone (or UTC by default).

---

## Query endpoints

| Endpoint | Purpose |
|---|---|
| `GET /api/v1/requests/summary` | Time buckets with counts, errors, and latency stats |
| `GET /api/v1/requests/routes` | Top routes with count/errors/latency |
| `GET /api/v1/requests/clients` | Client families, UA labels, and IPs (raw only) |
| `GET /api/v1/requests/recent` | Latest raw request rows |

Common parameters:

- `source` — optional request source filter.
- `from`, `to` — epoch seconds or RFC 3339. Defaults: `to = now`, `from = to - 1h`.
- `tier` — `auto` (default), `raw`, `hourly`, `daily`.
- `group` — summary bucket granularity: `hour`, `day`, `week`, `month`, `year`.
- `limit` — max 200; defaults are 20 for routes and clients, 50 for recent.

Additional filters:

- `/requests/summary` accepts `method` and `route`.
- `/requests/routes` accepts `sort=count|errors|p95` (default `count`).
- `/requests/recent` accepts `status_class` such as `5xx` (also accepts `1`–`5`).

See [Request Analytics API](API-Request-Analytics) for response shapes and [OpenAPI](https://github.com/dale-tomson/Tarsier/blob/main/docs/openapi.yaml) for the canonical schemas.

---

## Query limits

These bounds keep query work predictable on the single-server budget:

- Default range is the last 1 hour.
- `from` must be before `to`; future `to` is clamped to `now + 60s`.
- Maximum 2,000 buckets per summary response.
- Raw and hourly tiers are limited to 2,000 hourly buckets.
- Daily tier is limited to 5 years.
- Aggregate scan cap: 200,000 rows; exceeding it returns an error asking to narrow the range.
- Route group cardinality cap: 5,000; sources cap: 1,000.
- Query compute timeout: 15 seconds.
- Query result cache TTL: 2 seconds.

---

## Interpreting latency percentiles

Percentiles are calculated from the tier's data:

- Raw queries use individual `duration_ms` values.
- Hourly and daily rollups store a **12-bucket latency histogram**; percentiles are estimated by linearly interpolating within the matching bucket, with the overflow bucket reporting its lower bound.

This keeps rollups compact while preserving useful tail-latency estimates. Very small durations below the first bucket bound clamp to that bound.

---

## Troubleshooting

- **Empty page:** ingest may be disabled, no records sent, the time range may not overlap stored data, or the source filter is wrong.
- **"narrow the time range" error:** the query exceeded the 200,000-row aggregate scan cap. Choose a shorter range or a coarser tier/group.
- **Clients or IPs empty:** those breakdowns come from raw rows and disappear after raw retention expires. Families may still be available from rollups? Client families are computed from raw rows only in the current implementation; use a shorter raw range.
- **`group=week|month|year` rejected:** switch to a daily tier (or a range that auto-selects daily).
- **Percentiles look approximate:** expected for hourly/daily rollups; switch to `tier=raw` for exact recent values.

---

## Related pages

- [Request Telemetry](Features-Request-Telemetry)
- [Ingest & API Keys](Features-Request-Ingest)
- [How It Works](Features-Request-Internals)
- [Request Analytics API](API-Request-Analytics)
- [Retention & Cleanup](Operations-Retention)
