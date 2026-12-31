# Automation Recipes

Copy-paste examples for common operational workflows. All authenticated calls use the `tarsier_session` cookie from `POST /api/v1/auth/login`; request ingest uses a bearer key. Exact payload shapes live in [`docs/openapi.yaml`](https://github.com/dale-tomson/Tarsier/blob/main/docs/openapi.yaml).

---

## Shell: login, backup rules, dry-run cleanup

```bash
#!/usr/bin/env bash
set -euo pipefail

BASE_URL="http://127.0.0.1:8080"
COOKIE_JAR="$(mktemp)"
trap 'rm -f "$COOKIE_JAR"' EXIT

curl -fsS -c "$COOKIE_JAR" -X POST "${BASE_URL}/api/v1/auth/login" \
  -H "Content-Type: application/json" \
  -d "{\"username\":\"${TARSIER_USER:-admin}\",\"password\":\"${TARSIER_PASSWORD}\"}"

curl -fsS -b "$COOKIE_JAR" "${BASE_URL}/api/v1/alerts/rules/export" \
  > "tarsier-rules-$(date +%F).json"

curl -fsS -b "$COOKIE_JAR" -X POST "${BASE_URL}/api/v1/system/cleanup/run?dry_run=true"
```

---

## Shell: switch retention live at runtime

```bash
BASE_URL="http://127.0.0.1:8080"
COOKIE_JAR="cookies.txt"

curl -fsS -c "$COOKIE_JAR" -X POST "${BASE_URL}/api/v1/auth/login" \
  -H "Content-Type: application/json" \
  -d '{"username":"admin","password":"'"$TARSIER_PASSWORD"'"}'

curl -fsS -b "$COOKIE_JAR" -X PUT "${BASE_URL}/api/v1/settings/retention" \
  -H "Content-Type: application/json" \
  -d '{"logs":"14d","metrics_raw":"24h","metrics_1m":"7d","metrics_5m":"30d","metrics_1d":"90d","containers_exited":"6h"}'
```

---

## Shell: trigger and check an update

```bash
curl -fsS -b "$COOKIE_JAR" -X POST "${BASE_URL}/api/v1/system/update-check"
curl -fsS -b "$COOKIE_JAR" "${BASE_URL}/api/v1/system/health" | jq '.update'
```

If you receive `429`, wait 60 seconds (see `Retry-After`). If you receive `503 update_check_disabled`, enable `update_check.enabled` in YAML and restart.

---

## Shell: create an ingest key and send NDJSON

```bash
# Secret is shown once in .key; keep it out of shell history where possible.
curl -fsS -b "$COOKIE_JAR" -X POST "${BASE_URL}/api/v1/ingest/keys" \
  -H "Content-Type: application/json" \
  -d '{"name":"ci","source":"checkout"}' | jq -r '.key' > .key

curl -fsS -X POST "${BASE_URL}/api/v1/ingest/requests" \
  -H "Authorization: Bearer $(cat .key)" \
  -H "Content-Type: application/x-ndjson" \
  --data-binary @- <<'NDJSON'
{"source":"checkout","method":"POST","path":"/api/checkout","status":201,"duration_ms":42,"ip":"203.0.113.10","user_agent":"Mozilla/5.0 Chrome/120.0.0.0"}
{"source":"checkout","method":"GET","path":"/api/cart?session=9","status":200,"duration_ms":8,"ip":"203.0.113.10","user_agent":"curl/8.4.0"}
NDJSON
```

A single response reports `accepted`, `rejected`, `sampled_out`, and up to 10 `errors`. Retry `503` with `Retry-After` and back off.

---

## Python: querying logs and request errors

```python
import os
import requests

BASE_URL = os.environ.get("TARSIER_URL", "http://127.0.0.1:8080")
session = requests.Session()

resp = session.post(
    f"{BASE_URL}/api/v1/auth/login",
    json={
        "username": os.environ.get("TARSIER_USER", "admin"),
        "password": os.environ["TARSIER_PASSWORD"],
    },
    timeout=10,
)
resp.raise_for_status()

sources = session.get(f"{BASE_URL}/api/v1/sources", timeout=10).json()["sources"]
api = next(s for s in sources if s["name"] == "api-server")

logs = session.get(
    f"{BASE_URL}/api/v1/logs",
    params={"source": str(api["id"]), "level": "error", "from": "1h", "limit": 50},
    timeout=10,
).json()
for entry in logs.get("entries", []):
    print(f"[{entry['ts']}] ({entry['level']}) {entry['line']}")

errors = session.get(
    f"{BASE_URL}/api/v1/requests/recent",
    params={"status_class": "5xx", "limit": 20},
    timeout=10,
).json()
print(errors)
```

---

## Python: ingest one request per page view

```python
import os
import requests

key = os.environ["TARSIER_INGEST_KEY"]
url = os.environ.get("TARSIER_URL", "http://127.0.0.1:8080") + "/api/v1/ingest/requests"

r = requests.post(
    url,
    headers={"Authorization": f"Bearer {key}"},
    json=[{
        "source": "checkout",
        "method": "POST",
        "path": "/api/checkout",
        "status": 201,
        "duration_ms": 42,
        "ip": "203.0.113.10",
        "user_agent": "browser:chrome",
    }],
    timeout=10,
)
if r.status_code == 503:
    # spool full: respect Retry-After
    retry_after = int(r.headers.get("Retry-After", "5"))
    raise SystemExit(f"backpressure; retry in {retry_after}s")
r.raise_for_status()
print(r.json())
```

---

## Python: page through alert history

`GET /api/v1/alerts/history` uses a keyset cursor of the form `<unix_sec>:<id>` built from the event's `created_at` and `id`. Paginate until fewer than `limit` events are returned:

```python
from datetime import datetime

page_size = 100
cursor = ""
while True:
    params = {"limit": page_size}
    if cursor:
        params["cursor"] = cursor
    page = session.get(f"{BASE_URL}/api/v1/alerts/history", params=params, timeout=10).json()
    for event in page:
        print(event["created_at"], event["state"], event["rule_name"], event["target"])
    if len(page) < page_size:
        break
    last = page[-1]
    created_sec = int(datetime.fromisoformat(last["created_at"].replace("Z", "+00:00")).timestamp())
    cursor = f"{created_sec}:{last['id']}"
```

---

## Related pages

- [API Overview](API-Endpoints)
- [Authentication & Sessions](API-Auth)
- [Request Ingest & Keys API](API-Request-Ingest)
- [Alerts API](API-Alerts)
