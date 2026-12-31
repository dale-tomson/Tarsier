# Logs API

Endpoints for listed log sources, searching one source, and retrieving surrounding context. For exact schemas see [`docs/openapi.yaml`](https://github.com/dale-tomson/Tarsier/blob/main/docs/openapi.yaml); storage and search behavior is in [Log Explorer & Search](Features-Log-Explorer).

All endpoints require the dashboard session cookie and are read-only. Log storage is per source; there is no cross-source search endpoint.

---

## List sources

`GET /api/v1/sources`

Returns `{"sources":[...]}` where each item has `id`, `kind` (`container` or `file`), `name`, `last_seen`, `buffered_lines`, and optional `status` (container state).

```bash
curl -fsS -b cookies.txt http://127.0.0.1:8080/api/v1/sources
```

---

## Search logs

`GET /api/v1/logs`

| Parameter | Required | Notes |
|---|---|---|
| `source` | Yes | Numeric source ID or source name |
| `q` | No | Substring (case-insensitive) or regex pattern; max 512 characters |
| `regex` | No | `true` to treat `q` as a Go regular expression |
| `level` | No | Numeric 0–5 or level name; acts as a minimum severity filter (`DEBUG` < `INFO` < `WARN` < `ERROR` < `FATAL`) |
| `stream` | No | `stdout` (or `1`) or `stderr` (or `2`); omit for both |
| `from`, `to` | No | RFC 3339, `YYYY-MM-DD`, `YYYY-MM-DDTHH:MM`, or relative durations such as `15m`, `1h`, `7d`, `now-1h` |
| `limit` | No | 1–1000, default **200** |
| `cursor` | No | Opaque cursor from a previous response |

An unknown source returns `404 not_found`. An invalid regex or query returns `400 invalid_query`.

Response:

```json
{
  "source": { "id": 1, "kind": "docker", "name": "api-server" },
  "from_cache": false,
  "scanned_blocks": 3,
  "has_more": true,
  "next_cursor": "…",
  "entries": [
    {
      "id": "…",
      "ts": "2026-12-31T09:59:58.123456789Z",
      "ts_src": 0,
      "level": "error",
      "level_src": 0,
      "stream": "stderr",
      "line": "request failed: connection refused"
    }
  ]
}
```

Entries are returned newest-first. `level` is lower-case. `ts_src` and `level_src` indicate whether the timestamp/level came from parsing, ingestion, or fallback (see [Log Explorer & Search](Features-Log-Explorer)). `from_cache` is true when served from the hot ring buffer; otherwise the server decompresses only blocks selected via the sparse index.

Pass `cursor` back unchanged to fetch the next page. The cursor is bound to the source and query.

```bash
curl -fsS -b cookies.txt -G \
  --data-urlencode 'source=api-server' \
  --data-urlencode 'q=timeout' \
  --data-urlencode 'level=error' \
  --data-urlencode 'from=1h' \
  http://127.0.0.1:8080/api/v1/logs
```

---

## Log context

`GET /api/v1/logs/context`

Fetch adjacent lines around a specific record ID within the same source.

| Parameter | Required | Notes |
|---|---|---|
| `source` | Yes | Source ID or name |
| `id` | Yes | Record ID from a log entry |
| `before` | No | Lines before the target, 0–500, default 20 |
| `after` | No | Lines after the target, 0–500, default 20 |

Response:

```json
{
  "target_index": 20,
  "entries": [ /* same entry shape as /logs */ ]
}
```

Unknown record or source returns `404 not_found`.

---

## Limits and behavior

- Per-source scoped search only; regex evaluation runs on the server after block selection.
- Query pattern limited to 512 bytes; page size up to 1000 entries.
- Context window limited to 500 lines before and after.
- Entries returned as plain text; no HTML rendering is performed by the API.
- Timestamps are returned in UTC RFC 3339 with nanoseconds.

---

## Related pages

- [Log Explorer & Search](Features-Log-Explorer)
- [Retention & Cleanup](Operations-Retention)
- [API Overview](API-Endpoints)
- [Request Analytics API](API-Request-Analytics)
