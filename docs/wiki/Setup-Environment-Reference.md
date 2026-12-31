# Full Environment Breakdown

Tarsier reads some environment variables directly and supports `${VAR}` / `${VAR:-default}` expansion inside `tarsier.yaml` and Compose files. Static YAML keys are documented in [Full YAML Breakdown](Setup-YAML-Reference).

---

## Runtime and authentication variables

| Variable | Read by | Default / fallback | Required | Purpose |
|---|---|---|---|---|
| `TARSIER_CONFIG` | Tarsier | `/config/tarsier.yaml` if present, otherwise `./tarsier.yaml` | No | Configuration file path. The `-config` flag takes precedence. |
| `TARSIER_ADMIN_USER` | Tarsier auth | `admin` | No | Admin login username. |
| `TARSIER_ADMIN_PASSWORD_HASH` | Tarsier auth | none | **Yes** | Bcrypt hash of the admin password. Minimum cost 10; cost 12 recommended. |
| `TARSIER_SESSION_SECRET` | Tarsier auth | ephemeral random secret per start | Recommended | HMAC-SHA256 key for session cookies. At least 32 bytes; use 64 hex characters. |
| `GOMEMLIMIT` | Go runtime | `200MiB` in provided container/Compose files | Recommended | Soft memory limit. Keep below the cgroup limit. |
| `GODEBUG` | Go runtime | `madvdontneed=1` in provided container files | Recommended | Returns freed heap pages to the OS promptly on Linux. |
| `HOST_PROC` | Host collector | `/proc` | No | Path to the host procfs; set to `/host/proc` in the container. |
| `HOST_SYS` | Host collector | `/sys` | No | Path to the host sysfs; set to `/host/sys` in the container. |
| `HOST_ROOT` | Host collector | `/` | No | Prefix for `statfs` mount measurements; set to `/host/root` in the container. |
| `TZ` | Process/runtime | system | No | Optional process timezone. Tarsier's display timezone is `server.timezone`. |

There is no `TARSIER_ADMIN_PASSWORD` variable. Only the bcrypt hash is accepted.

### Generating credentials

```bash
# Bcrypt password hash (cost 12)
htpasswd -nbBC 12 "" "your-strong-password" | tr -d ':\n'

# Session signing secret (32 random bytes)
openssl rand -hex 32
```

Wrap bcrypt hashes in single quotes in `.env`:

```dotenv
TARSIER_ADMIN_USER=admin
TARSIER_ADMIN_PASSWORD_HASH='$2a$12$...'
TARSIER_SESSION_SECRET=064-character-hex-string
```

In Compose YAML, escape `$` as `$$` if the hash is written inline instead of loaded from `.env`.

---

## Deployment bundle variables

These are consumed by `deploy/docker-compose.yml` and `deploy/.env.example`, not directly by the Go binary.

| Variable | Fallback | Purpose |
|---|---|---|
| `TARSIER_CONFIG_FILE` | `./tarsier.yaml` | Host file bind-mounted to `/config/tarsier.yaml`. |
| `TARSIER_DATA_DIR` | `./data` | Host directory bind-mounted to `/data`. |
| `TARSIER_PORT` | `8080` | Host loopback port mapped to container port 8080. |
| `TARSIER_VERSION` | a pinned release tag in the bundle | Container image tag. |
| `TARSIER_UID` / `TARSIER_GID` | deployment defaults | Optional container user/group IDs for bind-mount ownership. |

Review `deploy/.env.example` for the current full set before editing.

---

## YAML expansion variables

The example YAML uses `${VAR}` and `${VAR:-default}`. Any variable name accepted by `config.ExpandEnv` can be used in your own YAML; the names below are the ones defined in the example bundle and documentation.

| Variable | YAML target | Typical fallback | Purpose |
|---|---|---|---|
| `DISCORD_WEBHOOK_URL` | `notifiers.discord.webhook_url` | empty | Discord webhook secret. |
| `SMTP_ENABLED` | `notifiers.email.enabled` | `false` | Enable SMTP. |
| `SMTP_HOST` | `notifiers.email.smtp_host` | empty | SMTP server hostname. |
| `SMTP_PORT` | `notifiers.email.smtp_port` | `587` | SMTP port. |
| `SMTP_SECURITY` | `notifiers.email.security` | `starttls` | `none`, `starttls`, or `tls`. |
| `SMTP_USER` | `notifiers.email.username` | empty | SMTP username. |
| `SMTP_PASSWORD` | `notifiers.email.password` | empty | SMTP password. |
| `SMTP_FROM` | `notifiers.email.from` | empty | Sender address. |
| `SMTP_TO` | `notifiers.email.to` | empty | Recipient list; adjust to your YAML list syntax. |
| `HEARTBEAT_URL` | `heartbeat.url` | empty | External uptime ping URL. |

Secrets remain in environment variables or a protected env file. Do not commit real webhook URLs, SMTP passwords, password hashes, or session secrets.

---

## Expansion rules and examples

```yaml
server:
  base_url: "${TARSIER_BASE_URL:-https://tarsier.example.com}"

notifiers:
  discord:
    enabled: true
    webhook_url: "${DISCORD_WEBHOOK_URL}"

heartbeat:
  enabled: true
  url: "${HEARTBEAT_URL}"
```

- `${VAR}` becomes empty when unset.
- `${VAR:-default}` uses `default` when unset or empty.
- A raw `$` not followed by `{` is preserved. This is why bcrypt `$2a$12$...` works in YAML.
- Invalid variable names and unclosed `${` fail configuration loading.
- Validation runs after expansion, so an empty secret required by an enabled notifier is rejected if validation requires it.

---

## Container memory and runtime variables

The image sets sensible defaults, but verify them in your deployment file:

```yaml
environment:
  GOMEMLIMIT: 200MiB
  GODEBUG: madvdontneed=1
```

If you lower the container memory limit, lower `GOMEMLIMIT` proportionally. See [Operational Limits](Operations-Limits) for sizing guidance.

---

## Related pages

- [Setup & Configuration](Setup-Configuration)
- [Full YAML Breakdown](Setup-YAML-Reference)
- [Security](Operations-Security)
- [Troubleshooting](Operations-Troubleshooting)
