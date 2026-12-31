# Request Analytics API

Query endpoints over the ingested request telemetry tiers. For exact response schemas see [`docs/openapi.yaml`](https://github.com/dale-tomson/Tarsier/blob/main/docs/openapi.yaml); product behavior and interpretation are in [Analytics & Queries](Features-Request-Analytics).

All endpoints require the dashboard session cookie and are read-only.

---

## Shared query behavior

- `from`, `to`: epoch seconds or RFC 3339. `to` defaults to now and is clamped to `now + 60s`; `from` defaults to `to - 1h`. `from < to` is required.
- `source`: optional source name filter; omit for all sources. Unknown source returns an empty result rather than an error.
- `limit`: positive integer, maximum **200**.
- Results are cached for 2 seconds and computed under a 15-second timeout.
- If a query exceeds internal row limits the API returns `400 invalid_param` with `request query result exceeds the row limit; narrow the time range`.

### Tiers and grouping

`tier=auto` (default) selects:

1. `raw` when the range starts within raw retention and the span is ≤ 6 hours.
2. `hourly` when it starts within hourly retention.
3. `daily` otherwise.

`tier` can be forced to `raw`, `hourly`, or `daily`. `group=hour|day|week|month|year` controls summary bucketing. Defaults are `hour` for raw/hourly and `day` for daily. `week`/`month`/`year` require the daily tier (explicitly or via auto); `group=hour` with daily is rejected.

---

## Summary buckets

`GET /api/v1/requests/summary`

Parameters: `from`, `to`, `source`, `tier`, `group`, `method` (`GET`, `POST`, `PUT`, `PATCH`, `DELETE`, `HEAD`, `OPTIONS`, `OTHER`), `route` (normalized route).

Response:

```json
{
  "source": "checkout",
  "method": "GET",
  "route": "/api/cart/:id",
  "from": "2026-12-31T09:00:00Z",
  "to": "2026-12-31T10:00:00Z",
  "tier": "raw",
  "group": "hour",
  "sources": ["checkout", "billing"],
  "buckets": [
    { "ts": 1798707600, "count": 420, "err_count": 6, "avg": 23.4, "min": 2, "max": 914, "p50": 18, "p95": 120, "p99": 310 }
  ]
}
```

`ts` is the bucket start in epoch seconds. `sources` lists available request sources. Latency percentiles come from exact values on raw and a 12-bucket histogram on hourly/daily.

Limits: maximum 2,000 buckets; raw/hourly ranges up to 2,000 hourly buckets; daily ranges up to 5 years; aggregate scan cap 200,000 rows.

---

## Top routes

`GET /api/v1/requests/routes`

Parameters: `from`, `to`, `source`, `limit` (default 20, max 200), `sort` (`count`, `errors`, `p95`; default `count`). Tier is selected automatically.

Response contains `source`, `from`, `to`, `tier`, `sort`, `limit`, and `routes[]` with `method`, `route`, `count`, `err_count`, `avg`, `min`, `max`, `p50`, `p95`, `p99`. Route groups are capped at 5,000 before the top-`limit` slice is returned.

---

## Clients

`GET /api/v1/requests/clients`

Parameters: `from`, `to`, `source`, `limit` (default 20, max 200). Reads **raw rows only**.

Response:

```json
{
  "source": "checkout",
  "from": "2026-12-31T09:00:00Z",
  "to": "2026-12-31T10:00:00Z",
  "limit": 20,
  "families": [{ "family": "browser", "count": 300, "err_count": 2, "avg": 25.1 }],
  "ua_labels": [{ "label": "browser:chrome", "count": 280 }],
  "ips": [{ "ip": "203.0.113.10", "count": 42 }]
}
```

Families are `browser`, `mobile`, `cli`, `bot`, `other` (top 10). Labels and IPs are top-`limit` and disappear once raw rows expire. Empty IPs are excluded.

---

## Recent raw rows

`GET /api/v1/requests/recent`

Parameters: `source`, `status_class` (`1`–`5`, also accepts `1xx`–`5xx`), `limit` (default 50, max 200). Returns the latest raw rows newest-first:

```json
{
  "source": "checkout",
  "status_class": 5,
  "limit": 50,
  "rows": [
    { "ts": "2026-12-31T09:59:58Z", "source": "checkout", "method": "POST", "route": "/api/checkout", "status": 503, "duration_ms": 414, "ip": "203.0.113.10", "user_agent": "browser:chrome" }
  ]
}
```

Rows contain raw IP and the classified User-Agent label. They are deleted according to `ingest.retention.raw` and `ingest.max_raw_rows`.

---

## Related pages

- [Analytics & Queries](Features-Request-Analytics)
- [How It Works](Features-Request-Internals)
- [Request Ingest & Keys API](API-Request-Ingest)
- [Privacy & Data Handling](Operations-Privacy)
- [Automation Recipes](API-Recipes)
