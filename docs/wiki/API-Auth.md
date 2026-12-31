# Authentication & Sessions

Tarsier has one human login (the configured admin user) and a separate bearer-key mechanism for machine request ingest. Both are described here; schemas are in [`docs/openapi.yaml`](https://github.com/dale-tomson/Tarsier/blob/main/docs/openapi.yaml).

---

## Session authentication

Dashboard and `/api/v1/*` endpoints (except `POST /api/v1/auth/login`, `/healthz`, and `POST /api/v1/ingest/requests`) require the `tarsier_session` cookie.

- The cookie is `HttpOnly`, `SameSite=Lax`, signed with HMAC-SHA256 using `TARSIER_SESSION_SECRET` (at least 32 bytes).
- Sessions are persisted in `config.db`; `POST /api/v1/auth/logout` invalidates the stored session and clears the cookie.
- `POST /api/v1/auth/login` is public but rate-limited per client IP using `auth.max_login_attempts` (default 5) and `auth.lockout` (default 15m). Lockout returns `429` and failed attempts are constant-time to avoid username enumeration.
- `server.trusted_proxies` controls which forwarded client IP headers are trusted for rate limiting and logging.

### Login

`POST /api/v1/auth/login`

```bash
curl -fsS -c cookies.txt -X POST http://127.0.0.1:8080/api/v1/auth/login \
  -H "Content-Type: application/json" \
  -d '{"username":"admin","password":"your-password"}'
```

Response:

```json
{"username":"admin"}
```

Errors: `400 invalid_json` for malformed JSON or a body over 4 KiB, `401 unauthorized` for invalid credentials, and `429 rate_limited` with `Retry-After` during lockout.

### Current user

`GET /api/v1/auth/me` returns `{"username":"admin"}`. `401` when the cookie is missing, invalid, or expired.

### Logout

`POST /api/v1/auth/logout` requires the session cookie and a same-origin CSRF header if sent by a browser. It deletes the session from `config.db` and expires the cookie.

---

## CSRF protection

All authenticated state-changing requests (`POST`, `PUT`, `PATCH`, `DELETE`) pass through CSRF checks:

- `Sec-Fetch-Site`, when present, must be `same-origin` or `none`.
- `Origin`, when present, must match the request host or `server.base_url`.

Rejections return `403 csrf_rejected`. Scripts using `curl` or HTTP clients usually send neither header and are accepted. If your client sends an `Origin` header, make it match your Tarsier host.

---

## Request ingest API keys

`POST /api/v1/ingest/requests` uses `Authorization: Bearer tsr_<key_id>_<secret>` and **does not accept session cookies**. Key management itself (`/api/v1/ingest/keys*`) uses the session cookie.

- Keys are created in **Settings → Ingest Keys** or via `POST /api/v1/ingest/keys`.
- The full secret is shown once; only its SHA-256 hash is stored.
- An optional source binding restricts a key to records matching that `source`.
- Revoking a key sets `revoked_at`; revoked keys are rejected with `401`.
- Failed ingest authentication is rate-limited per IP, returning `429` with `Retry-After`.

Full details: [Request Ingest & Keys API](API-Request-Ingest) and [Ingest & API Keys](Features-Request-Ingest).

---

## Related pages

- [API Overview](API-Endpoints)
- [Security](Operations-Security)
- [Runtime Settings](API-Settings)
- [Setup-Environment-Reference](Setup-Environment-Reference)
