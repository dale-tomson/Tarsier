# 8. Request Ingest & Analytics

Tarsier can accept application request telemetry from one or more services and expose bounded summaries, top routes, client breakdowns, and recent raw requests.

Request ingest is disabled by default. Enable it in `tarsier.yaml` (or the Settings page) and restart the process:

```yaml
ingest:
  enabled: true
```

See [`tarsier.example.yaml`](https://github.com/dale-tomson/Tarsier/blob/main/tarsier.example.yaml) for all ingest settings and defaults.

---

## 1. API Keys

Request ingest uses bearer API keys, separate from dashboard session cookies.

1. Open **Settings** in the Tarsier UI and use the **Ingest Keys** panel, or call the session-authenticated key API:

```bash
curl -fsS -b cookies.txt -X POST http://127.0.0.1:8080/api/v1/ingest/keys \
  -H "Content-Type: application/json" \
  -d '{"name":"checkout service","source":"checkout"}'
```

2. Copy the returned `key` immediately. It is shown once; only a SHA-256 hash is stored in `config.db`.
3. A key with a `source` binding may only submit records for that source. Leave `source` empty to allow any source.
4. Revoke keys from the Settings page or with `DELETE /api/v1/ingest/keys/{id}`. Revoked keys are rejected immediately.

---

## 2. Sending Requests

`POST /api/v1/ingest/requests` accepts either `application/x-ndjson` (one JSON object per line) or a `application/json` array. Limits:

* Maximum 500 records per request.
* Maximum 1 MiB request body.
* Maximum 128-byte source and 512-byte path after query stripping; User-Agent is truncated to 256 bytes.
* `status` must be `100-599`; `duration_ms` must be non-negative.
* Records older than the configured `ingest.retention.raw` horizon or more than 5 minutes in the future are rejected.

### curl with NDJSON

```bash
curl -fsS -X POST http://127.0.0.1:8080/api/v1/ingest/requests \
  -H "Authorization: Bearer tsr_Ab12Cd34_yourSecretFromSettings" \
  -H "Content-Type: application/x-ndjson" \
  --data-binary $'{"source":"checkout","method":"GET","path":"/api/cart?session=1","status":200,"duration_ms":18,"ip":"203.0.113.10","user_agent":"Mozilla/5.0 (X11; Linux x86_64) Chrome/120.0.0.0 Safari/537.36"}\n{"source":"checkout","method":"POST","path":"/api/orders","status":502,"duration_ms":240,"ip":"203.0.113.10","user_agent":"curl/8.4.0"}\n'
```

`ts` is optional and defaults to the current Unix time. The response reports `accepted`, `rejected`, `sampled_out`, and up to 10 validation errors.

### Sample client (Python)

```python
import json
import os
import time
import urllib.request

BASE_URL = os.environ.get("TARSIER_URL", "http://127.0.0.1:8080").rstrip("/")
API_KEY = os.environ["TARSIER_INGEST_KEY"]
SOURCE = "checkout"

records = [
    {
        "ts": int(time.time()),
        "source": SOURCE,
        "method": "GET",
        "path": "/api/cart",
        "status": 200,
        "duration_ms": 18,
        "ip": "203.0.113.10",
        "user_agent": "checkout-client/1.0",
    },
    {
        "ts": int(time.time()),
        "source": SOURCE,
        "method": "POST",
        "path": "/api/orders",
        "status": 502,
        "duration_ms": 240,
        "ip": "203.0.113.10",
        "user_agent": "checkout-client/1.0",
    },
]

body = "\n".join(json.dumps(record) for record in records).encode()
req = urllib.request.Request(
    f"{BASE_URL}/api/v1/ingest/requests",
    data=body,
    method="POST",
    headers={
        "Authorization": f"Bearer {API_KEY}",
        "Content-Type": "application/x-ndjson",
    },
)
with urllib.request.urlopen(req, timeout=10) as resp:
    print(resp.status, resp.read().decode())
```

The endpoint returns `202 Accepted` after records are appended to the bounded local spool. The background worker drains the spool into `metrics.db` (default poll interval 2 seconds), so newly posted records appear in the UI shortly after acceptance.

---

## 3. Retention and Rollups

Request data is stored in three tiers:

| Tier | Storage | Content | Default retention |
|---|---|---|---|
| Raw | `req_raw` | One row per request, including client IP and User-Agent dictionary id | `7d` (`ingest.retention.raw`) |
| Hourly | `req_1h` | Per-hour aggregates by source, method, route, status class, and UA family, with a 12-bucket latency histogram | `30d` (`ingest.retention.hourly`) |
| Daily | `req_1d` | Per-day aggregates built from closed hourly buckets | `1825d` (`ingest.retention.daily`) |

* `ingest.retention.daily` is the purge horizon of the long-term summary. The query API uses `req_1d` for ranges beyond hourly retention and for `group=week|month|year`.
* Raw rows are also bounded by `ingest.max_raw_rows`; older rows are trimmed when the cap is exceeded.
* Retention values must satisfy `raw <= hourly <= daily`.
* The `tier=auto` query default uses raw rows when the requested range fits within raw retention and is under 6 hours, hourly rollups when within hourly retention, otherwise daily rollups.

### Privacy Note

Client IP addresses exist only in raw rows (`req_raw`) and are never written into `req_1h` or `req_1d`. Raw rows are pruned after `ingest.retention.raw` (or the raw row cap). Top IP and User-Agent label panels are therefore only available for the raw retention window. User-Agent strings are reduced to a compact classified label before rollup; route paths are stored without query strings.

---

## 4. Query API

All query endpoints require the dashboard session cookie and are cached for a short TTL:

| Endpoint | Purpose |
|---|---|
| `GET /api/v1/requests/summary` | Time buckets with count, errors, avg/min/max, and p50/p95/p99 latency. Supports `source`, `method`, `route`, `from`, `to`, `tier` (`auto\|raw\|hourly\|daily`), and `group` (`hour\|day\|week\|month\|year`). |
| `GET /api/v1/requests/routes` | Top routes by `count`, `errors`, or `p95` (`limit` max 200). |
| `GET /api/v1/requests/clients` | UA family totals plus top UA labels and IPs from raw rows. |
| `GET /api/v1/requests/recent` | Latest raw rows (`status_class`, `limit` max 200). |

```bash
# Summary over the last hour for one source
FROM_TS=$(( $(date +%s) - 3600 ))
TO_TS=$(date +%s)
curl -fsS -b cookies.txt \
  "http://127.0.0.1:8080/api/v1/requests/summary?source=checkout&from=${FROM_TS}&to=${TO_TS}&tier=auto"

# Top routes sorted by p95
curl -fsS -b cookies.txt \
  "http://127.0.0.1:8080/api/v1/requests/routes?source=checkout&sort=p95&limit=20"
```

All rollup group queries are bounded: `group=week|month|year` reads `req_1d`, allows at most 5 years, and returns at most 2,000 buckets.
