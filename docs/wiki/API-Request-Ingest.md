# Request Ingest & Keys API

Machine endpoint for request telemetry and dashboard endpoints for managing ingest API keys. Field rules are enforced at the edge and again by the spool worker. For full schemas see [`docs/openapi.yaml`](https://github.com/dale-tomson/Tarsier/blob/main/docs/openapi.yaml); setup and UI walkthrough are in [Ingest & API Keys](Features-Request-Ingest) and [How It Works](Features-Request-Internals).

---

## Ingest endpoint

`POST /api/v1/ingest/requests`

- **Auth:** `Authorization: Bearer tsr_<id>_<secret>`. Session cookies are **not** accepted.
- **Content types:** `application/x-ndjson` (one record per line) or `application/json` (array of records, or a single record object on NDJSON).
- **Body limit:** 1 MiB.
- **Batch limit:** 500 records; exceeding it returns `413 payload_too_large`.
- **Response:** `202 Accepted` once the accepted records are appended to the disk spool (not necessarily written to SQLite yet).

Request fields:

| Field | Required | Validation / normalization |
|---|---|---|
| `ts` | No | Unix seconds; omitted or `0` uses server time. More than 5 minutes in the future or older than raw retention is rejected |
| `source` | Yes | Required non-empty, max 128 bytes |
| `method` | Yes | HTTP method, stored as a compact code; unsupported methods normalize to `OTHER` |
| `path` | Yes | Max 512 bytes after stripping `?query` and `#fragment`; normalized route max 8 segments / 128 bytes, dynamic segments become `:id` |
| `status` | Yes | Integer 100–599 |
| `duration_ms` | Yes | Integer ≥ 0 |
| `ip` | No | Parsed with `netip` when present; stored only in raw rows |
| `user_agent` | No | Truncated to 256 bytes; classified into family and label (label max 64 bytes) |

Response:

```json
{
  "accepted": 12,
  "rejected": 1,
  "sampled_out": 0,
  "errors": ["record 3: status 999 outside 100-599"]
}
```

- `errors` contains at most the first **10** per-record errors. Rejected records do not fail the whole batch.
- `sample_rate` must satisfy `0 < rate <= 1`; sampled-out valid records are counted in `sampled_out`.
- When ingest is disabled the endpoint returns `404 ingest_disabled`.

HTTP errors:

| Status | Code | When |
|---|---|---|
| `400` | `invalid_json`, `bad_request` | Malformed JSON, unsupported shape, or invalid headers |
| `401` | `unauthorized` | Missing, invalid, or revoked key |
| `403` | `source_forbidden` | Source-bound key used for a different source |
| `404` | `ingest_disabled` | `ingest.enabled` is false |
| `413` | `payload_too_large` | Body over 1 MiB or batch over 500 |
| `415` | `unsupported_media_type` | Content-Type not JSON/NDJSON |
| `429` | `rate_limited` | Repeated failed key auth from one IP; `Retry-After` set |
| `503` | `spool_full`, `ingest_unavailable` | Spool at capacity (`Retry-After: 5`) or not initialized |

Retry `503` with backoff; a full spool is intentional backpressure.

---

## API key management

All key management endpoints use the dashboard session cookie.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api/v1/ingest/keys` | List key metadata (never the secret or hash) |
| `POST` | `/api/v1/ingest/keys` | Create a key; secret returned once |
| `DELETE` | `/api/v1/ingest/keys/{id}` | Revoke a key |

Create request: `{"name":"checkout ci","source":"checkout"}` (`source` optional; empty binds to no source). Limits: name required max 128 bytes, source max 128 bytes, body max **4 KiB**, at most **50** active keys (`409 key_limit_reached`). Key format is `tsr_<8-char id>_<random secret>`; only a SHA-256 hash is stored.

Create response (`201`):

```json
{
  "id": "Ab12Cd34",
  "name": "checkout ci",
  "source": "checkout",
  "created_at": 1798622400,
  "last_used_at": 0,
  "revoked_at": 0,
  "key": "tsr_Ab12Cd34_…"
}
```

Key metadata fields: `id`, `name`, `source`, `created_at`, `last_used_at`, `revoked_at` (epoch seconds, `0` when unset).

Errors: `400 invalid_param` or `invalid_json`, `404 not_found` on revoke, `409 key_limit_reached`, `413 payload_too_large` over 4 KiB, `503 ingest_keys_unavailable` when the key store is not configured.

---

## Related pages

- [Ingest & API Keys](Features-Request-Ingest)
- [How It Works](Features-Request-Internals)
- [Request Analytics API](API-Request-Analytics)
- [Authentication & Sessions](API-Auth)
- [Privacy & Data Handling](Operations-Privacy)
