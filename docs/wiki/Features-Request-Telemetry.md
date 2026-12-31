# Request Telemetry

Request telemetry lets applications send per-request records to Tarsier so you can see request volume, error rates, latency percentiles, routes, and client families alongside host and container telemetry.

It is optional and disabled by default.

---

## End-to-end flow

```text
application
  -> POST /api/v1/ingest/requests      (bearer API key)
  -> bounded disk spool                (<storage.path>/ingest)
  -> background worker                 (exactly-once cursor)
  -> raw rows + hourly/daily rollups   (metrics.db)
  -> Requests UI and query API         (session authentication)
  -> retention cleanup                 (tiered pruning)
```

The ingest endpoint accepts records quickly into an append-only spool and returns `202 Accepted`. A background worker drains the spool every couple of seconds, validates/normalizes the records, updates the dictionaries, stores raw rows, and maintains rollups.

---

## Pages in this section

- [Ingest & API Keys](Features-Request-Ingest) — enable ingest, create keys, send records, validation rules, spool limits, and operational checks.
- [Analytics & Queries](Features-Request-Analytics) — the Requests page, summary and route queries, client breakdowns, tier selection, and query limits.
- [How It Works](Features-Request-Internals) — spool format, worker cursor, dictionary, route normalization, User-Agent classification, rollups, and cleanup interaction.

---

## Quick start

1. Enable ingest in `tarsier.yaml` (or save it under Settings → Editable Runtime Settings):

```yaml
ingest:
  enabled: true
```

2. Restart Tarsier. The settings API reports `ingest.enabled` as restart-required.
3. Open **Settings → Ingest Keys** and create a key. Copy the key when shown; it is not displayed again.
4. Send a test batch:

```bash
curl -fsS -X POST http://127.0.0.1:8080/api/v1/ingest/requests \
  -H "Authorization: Bearer tsr_your_key_here" \
  -H "Content-Type: application/x-ndjson" \
  --data-binary $'{"source":"checkout","method":"GET","path":"/api/cart?session=1","status":200,"duration_ms":18,"ip":"203.0.113.10","user_agent":"Mozilla/5.0 Chrome/120.0.0.0 Safari/537.36"}\n'
```

5. Open the **Requests** page or query `GET /api/v1/requests/summary`.

The walkthrough includes a populated Requests screenshot: [Walkthrough](Walkthrough#6-requests).

---

## Data model

| Tier | Table | Contents | Default retention |
|---|---|---|---|
| Raw | `req_raw` | One row per sampled request, including client IP and UA label | 7 days |
| Hourly | `req_1h` | Aggregates by hour, source, method, route, status class, UA family, with 12 latency histogram buckets | 30 days |
| Daily | `req_1d` | Aggregates built from closed hourly buckets | 1825 days |

Supporting metadata:

- `req_dict` stores bounded source, route, and User-Agent label strings and is pruned when unused.
- `ingest_cursor` stores the worker's spool position.
- The spool under `<storage.path>/ingest/` holds undrained segments.

See [Privacy & Data Handling](Operations-Privacy) for what is retained in each tier.

---

## Related pages

- [Request Ingest & Operations](Features-Request-Ingest)
- [Request Analytics & Queries](Features-Request-Analytics)
- [How Request Telemetry Works](Features-Request-Internals)
- [Request Ingest & Keys API](API-Request-Ingest)
- [Request Analytics API](API-Request-Analytics)
- [Retention & Cleanup](Operations-Retention)
