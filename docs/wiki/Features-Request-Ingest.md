# Ingest & API Keys

This page covers enabling request ingest, creating ingest API keys, sending batches, the validation rules applied at the edge, and the spool limits that protect the single-server budget.

For the overall feature see [Request Telemetry](Features-Request-Telemetry). For the full field contract see [Request Ingest & Keys API](API-Request-Ingest) and [`docs/openapi.yaml`](https://github.com/dale-tomson/Tarsier/blob/main/docs/openapi.yaml).

---

## Enable ingest

Ingest is disabled by default. Enable it in `tarsier.yaml`:

```yaml
ingest:
  enabled: true
```

or save `ingest` in **Settings → Request Ingest** (stored in `config.db`). The change is startup-only: the settings API reports `ingest.enabled` in `restart_required`, so restart Tarsier after changing it.

When disabled, `POST /api/v1/ingest/requests` returns `404 ingest_disabled`.

---

## Create and manage API keys

1. Open **Settings → Ingest Keys**.
2. Enter a name and, optionally, a source name the key is bound to.
3. Click **Create Key**. The full key is displayed once. Copy it immediately.
4. To revoke a key, use **Revoke** in the table or `DELETE /api/v1/ingest/keys/{id}`.

Key rules:

| Rule | Value |
|---|---|
| Format | `tsr_<id>_<random secret>` |
| Storage | Only a SHA-256 hash is stored in `config.db` |
| Secret display | Returned once at creation, never shown again |
| Name | Required, max 128 bytes |
| Source binding | Optional, max 128 bytes; bound keys only accept records with that source |
| Active key cap | 50; further creates return `409 key_limit_reached` |
| Revocation | Sets `revoked_at`; revoked keys are rejected |

Keys authenticate with `Authorization: Bearer <key>`. Dashboard session cookies are not accepted by the ingest endpoint.

---

## Send records

The endpoint accepts either `application/x-ndjson` (one JSON object per line) or `application/json` with a JSON array.

```bash
curl -fsS -X POST http://127.0.0.1:8080/api/v1/ingest/requests \
  -H "Authorization: Bearer tsr_your_key_here" \
  -H "Content-Type: application/x-ndjson" \
  --data-binary $'{"source":"checkout","method":"GET","path":"/api/cart?session=1","status":200,"duration_ms":18,"ip":"203.0.113.10","user_agent":"Mozilla/5.0 Chrome/120.0.0.0 Safari/537.36"}\n'
```

A successful request returns `202 Accepted` with counts and up to 10 per-record errors:

```json
{
  "accepted": 1,
  "rejected": 0,
  "sampled_out": 0,
  "errors": []
}
```

| Field | Required | Notes |
|---|---|---|
| `ts` | No | Unix seconds; defaults to server time when omitted or zero |
| `source` | Yes | Logical application name, max 128 bytes |
| `method` | Yes | HTTP method, stored as a compact code |
| `path` | Yes | Max 512 bytes after query/fragment stripping |
| `status` | Yes | Integer 100–599 |
| `duration_ms` | Yes | Integer >= 0 |
| `ip` | No | Parsed with `netip`; stored only in raw rows |
| `user_agent` | No | Truncated to 256 bytes; classified into family and label |

### Request-level limits

- Body limit: **1 MiB** (`413 payload_too_large`).
- Batch limit: **500 records** per request.
- Timestamps: records more than **5 minutes in the future** or older than the raw retention window are rejected.
- `sample_rate` must satisfy `0 < rate <= 1`. Records sampled out are counted in `sampled_out` and not spooled.
- Invalid records are rejected individually; valid records in the same batch are still accepted. Only the first 10 errors are returned.
- Supported content types: `application/x-ndjson` and `application/json`. Anything else returns `415`.

### Error responses

| Status | When |
|---|---|
| `400` | Malformed JSON, unsupported payload shape, or invalid headers/parameters |
| `401` | Missing, invalid, or revoked API key |
| `403 source_forbidden` | Source-bound key received a record with a different source |
| `404 ingest_disabled` | Ingest is disabled in configuration |
| `413 payload_too_large` | Body exceeds 1 MiB or batch exceeds 500 records |
| `415 unsupported_media_type` | Content-Type is not NDJSON or JSON |
| `429 rate_limited` | Too many failed key authentications from one IP; `Retry-After` is set |
| `503` | Spool is full or unavailable; when full, `Retry-After: 5` |

Retry `503` responses with backoff. A full spool is intentional backpressure; the endpoint does not block indefinitely.

---

## Configuration reference

| Key | Default | Notes |
|---|---|---|
| `ingest.enabled` | `false` | Enables endpoint and spool worker; startup-only |
| `ingest.segment_max_bytes` | `8388608` | 8 MiB spool segment cap; startup-only |
| `ingest.max_spool_bytes` | `268435456` | 256 MiB total spool cap; must be at least `2 * segment_max_bytes` |
| `ingest.max_raw_rows` | `2000000` | Trims oldest raw rows in bounded batches; startup-only |
| `ingest.max_routes` | `500` | Distinct normalized routes per source before `other` mapping; startup-only |
| `ingest.sample_rate` | `1.0` | Global ingestion sampling fraction; startup-only |
| `ingest.retention.raw` | `7d` | Raw rows including IP and UA label |
| `ingest.retention.hourly` | `30d` | Hourly rollups |
| `ingest.retention.daily` | `1825d` | Daily rollups |

Retention ordering is enforced: `raw <= hourly <= daily`. Changes to `ingest.retention` reload live; the other `ingest` fields are startup-only.

---

## Operational checks

`GET /api/v1/system/health` exposes the request ingest worker counters under `ingest`:

- `accepted` — records written to raw storage
- `rejected_full` — spool appends rejected because the spool was full
- `poison` — unreadable or invalid spool lines quarantined
- `rows_written` — raw rows written
- `lag_bytes` — unconsumed spool bytes

A growing `lag_bytes` means the worker is not keeping up or the spool is accumulating. Check disk space under `<storage.path>/ingest/` and inspect logs for `[ingest]` errors.

---

## Limits, privacy, and security

- Keys are bearer secrets; treat them like passwords and revoke immediately if leaked.
- Session cookies cannot be used for ingest, and ingest keys cannot call dashboard APIs.
- Raw client IPs and UA strings are stored only in `req_raw` and are removed when raw retention expires.
- Paths are stored normalized with query strings stripped; see [Privacy & Data Handling](Operations-Privacy).
- Ingest is opt-in. Disable it if no applications send request telemetry.

---

## Troubleshooting

- **`404 ingest_disabled`**: `ingest.enabled` is false or the process was not restarted after enabling.
- **`401` on every call**: key typo, revoked key, or missing `Bearer` prefix.
- **`403 source_forbidden`**: the key is bound to a different source than the record's `source`.
- **`503` with `Retry-After: 5`**: spool reached `max_spool_bytes`; see [How It Works](Features-Request-Internals) and [Troubleshooting](Operations-Troubleshooting).
- **Accepted records missing from UI**: check `lag_bytes`, worker logs, and whether the query time range covers the record timestamp.
- **All records rejected with age errors**: client clock is behind or the timestamp is older than raw retention.

---

## Related pages

- [Request Telemetry](Features-Request-Telemetry)
- [Analytics & Queries](Features-Request-Analytics)
- [How It Works](Features-Request-Internals)
- [Request Ingest & Keys API](API-Request-Ingest)
- [Privacy & Data Handling](Operations-Privacy)
- [Retention & Cleanup](Operations-Retention)
