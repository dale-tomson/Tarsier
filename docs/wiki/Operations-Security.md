# Security

This page describes Tarsier's security model and recommended hardening for a self-hosted deployment. Tarsier is a single-admin observability tool intended to run on a trusted host or private network, typically behind a TLS-terminating reverse proxy.

---

## Authentication and sessions

- One admin account is configured through environment variables: `TARSIER_ADMIN_USER` (default `admin`) and `TARSIER_ADMIN_PASSWORD_HASH` (required bcrypt hash, minimum cost 10, cost 12 recommended).
- `POST /api/v1/auth/login` uses constant-time verification and dummy bcrypt work to prevent username enumeration, and is rate-limited per client IP (`auth.max_login_attempts`, default 5; `auth.lockout`, default 15m), returning `429` during lockout.
- Sessions use an `HttpOnly`, `SameSite=Lax` cookie signed with HMAC-SHA256 using `TARSIER_SESSION_SECRET` (at least 32 bytes). Sessions are stored in `config.db` and invalidated on logout. Set a fixed secret; otherwise sessions are signed with an ephemeral random key at each start and do not survive restarts.
- `TARSIER_SESSION_SECRET` should be generated with `openssl rand -hex 32`.

Details: [Authentication & Sessions](API-Auth) and [Full Environment Breakdown](Setup-Environment-Reference).

---

## CSRF, headers, and cookies

- State-changing dashboard requests (`POST`, `PUT`, `PATCH`, `DELETE`) require same-origin `Sec-Fetch-Site`/`Origin` matching the request host or `server.base_url`; cross-site attempts return `403 csrf_rejected`.
- Responses include `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: same-origin`, and a restrictive Content-Security-Policy (`default-src 'self'`, `script-src 'self' 'unsafe-eval'`, `style-src 'self' 'unsafe-inline'`, `frame-ancestors 'none'`, `base-uri 'self'`, `form-action 'self'`).
- All log lines and report text are rendered as text; report HTML is displayed in a sandboxed modal and should be treated as untrusted when shared.
- Set `server.base_url` when running behind a reverse proxy, and configure `server.trusted_proxies` with exact proxy IPs/CIDRs so only trusted proxies can supply forwarded client IP headers. Wrong trust settings weaken login and ingest rate limiting.

---

## Ingest API keys

- Machine ingest uses dedicated bearer keys (`Authorization: Bearer tsr_...`); dashboard session cookies are not accepted by `POST /api/v1/ingest/requests`.
- Keys can be bound to a single source; mismatched sources receive `403 source_forbidden`.
- Only a SHA-256 hash is stored in `config.db`; the full secret is shown once at creation.
- Revoking a key sets `revoked_at` and takes effect immediately. Rotate keys periodically and after any suspected exposure.
- Up to 50 active keys; names and sources are limited to 128 bytes.
- Failed key authentication is rate-limited per IP (`429`).

---

## Container and host access

- The Docker collector requires access to `/var/run/docker.sock`, which is effectively root-equivalent on the host. Mount it read-only where possible, run Tarsier with a non-root user that is a member of the Docker socket group, or use `group_add` in Compose. The provided Compose file documents this trade-off; running as `0:0` also works but increases impact if the container is compromised.
- Mount `/proc`, `/sys`, and `/` read-only at `/host/proc`, `/host/sys`, `/host/root`. Do not mount writable host paths unless required.
- The distroless image is compatible with a read-only root filesystem; only `<storage.path>` and the config file need mounts.
- Use `no-new-privileges`, a dedicated network, and bind the published port to loopback (`127.0.0.1`) or a private interface.

---

## Network exposure and TLS

- Tarsier serves HTTP; terminate TLS at a reverse proxy or ingress and forward to Tarsier's port. Set `server.base_url` to the public HTTPS URL.
- Do not expose the dashboard or `/api/v1` directly to the public internet without authentication, TLS, and network controls.
- Restrict `/healthz` if uptime information should not be public; it reveals only status and version.
- Use firewall rules to limit outbound access if update checks, SMTP, Discord, or heartbeat endpoints are not needed.
- Air-gapped deployments: set `update_check.enabled: false`, and leave alert channels and heartbeat disabled.

---

## Configuration and file permissions

- Keep secrets in environment variables or a protected `.env` file (mode `0600`), never in version control. The example Compose file loads `.env`.
- Restrict access to `<storage.path>`: it contains configuration, alert rules, sessions, log data, and request telemetry (including raw IPs/User-Agents while retained).
- Protect `tarsier.yaml` from untrusted writes; configuration reload validates the file, but an attacker who can edit it can change notifier endpoints and alert behavior.
- Validate configuration changes with `tarsier -test-config -config <path>` before reloading.

---

## Reporting a vulnerability

If you find a security issue, please report it privately through the repository's security contact or GitHub private vulnerability reporting rather than opening a public issue with exploit details.

---

## Related pages

- [Privacy & Data Handling](Operations-Privacy)
- [Setup-Deployment](Setup-Deployment)
- [Setup-Environment-Reference](Setup-Environment-Reference)
- [Authentication & Sessions](API-Auth)
- [Request Ingest & Keys API](API-Request-Ingest)
