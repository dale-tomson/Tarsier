# Deployment Options

Tarsier runs as a single container or a standalone static binary. Choose the deployment that matches how you manage the host.

For a minimal installation, start with [Quick Install](Quick-Install). This page covers production choices and host integration.

---

## Container image

The published image is `ghcr.io/dale-tomson/tarsier` for `linux/amd64` and `linux/arm64`. The runtime image is distroless and runs with a read-only root filesystem.

Always pin a release tag in production rather than tracking `latest`.

### Required environment

| Variable | Purpose |
|---|---|
| `TARSIER_ADMIN_PASSWORD_HASH` | Bcrypt hash of the admin password. Required. |
| `TARSIER_ADMIN_USER` | Admin username, default `admin`. |
| `TARSIER_SESSION_SECRET` | HMAC signing key for sessions. Recommended; if omitted, sessions reset on restart. |

Generate credentials with `htpasswd -nbBC 12` and `openssl rand -hex 32`. See [Full Environment Breakdown](Setup-Environment-Reference).

### Host mounts

To observe the physical Linux host from inside a container, mount and point Tarsier at the host filesystems:

| Host path | Container path | Variable |
|---|---|---|
| `/proc` | `/host/proc` | `HOST_PROC=/host/proc` |
| `/sys` | `/host/sys` | `HOST_SYS=/host/sys` |
| `/` | `/host/root` | `HOST_ROOT=/host/root` |
| `/var/run/docker.sock` | `/var/run/docker.sock` | `docker.socket` |
| `/var/log` (optional) | `/host/var/log` | `logs.files` paths |

Mount host paths read-only (`:ro`). For host root mounts used by `statfs`, `:ro,rslave` is recommended. Persistent data must be mounted read-write at `/data` (or the configured `storage.path`).

### Docker socket permissions

The distroless image defaults to a non-root user, while `/var/run/docker.sock` is normally owned by `root:docker` with mode `0660`.

Two supported approaches:

1. Run the container as root (`user: "0:0"`), as the production Compose bundle does, while keeping the root filesystem read-only and mounts read-only.
2. Keep a non-root user and add the host Docker group ID with `group_add`:

```yaml
user: "1000:1000"
group_add:
  - "993" # stat -c '%g' /var/run/docker.sock
```

If the socket is unavailable, Tarsier still starts and reports host-only data.

---

## Production Docker Compose

The repository production Compose definition is at [`deploy/docker-compose.yml`](https://github.com/dale-tomson/Tarsier/blob/main/deploy/docker-compose.yml). Its important settings are:

- loopback port publishing `127.0.0.1:8080:8080`
- read-only root filesystem
- `no-new-privileges`
- `mem_limit: 256m` and a CPU limit
- `/tmp` as a small `noexec,nosuid` tmpfs
- environment variables loaded from `.env`
- named/bind mounts for `/data` and `/config/tarsier.yaml`

Before starting, create `.env` and `tarsier.yaml` from the examples in the deployment bundle:

```bash
curl -fsSL https://raw.githubusercontent.com/dale-tomson/Tarsier/main/deploy/tarsier.example.yml -o tarsier.yaml
curl -fsSL https://raw.githubusercontent.com/dale-tomson/Tarsier/main/deploy/.env.example -o .env
```

Edit `.env` to set the password hash, session secret, and any notification secrets. Then start:

```bash
docker compose up -d
docker compose logs -f tarsier
```

### Installer script

The standalone installer downloads the bundle into a target directory, creates a random session secret, initializes `.env` and `tarsier.yaml`, and can start the stack:

```bash
curl -fsSL https://raw.githubusercontent.com/dale-tomson/Tarsier/main/deploy/install.sh | bash
```

Pass arguments after `--`, for example `-v v0.5.7 -d /opt/tarsier --start`.

---

## Standalone binary and systemd

Release archives are published for Linux, or build locally with `make build` (output at `bin/tarsier`). The binary is static and requires no runtime libraries.

Validate configuration and check the version:

```bash
/usr/local/bin/tarsier -test-config -config /etc/tarsier/tarsier.yaml
/usr/local/bin/tarsier -version
```

An example systemd unit:

```ini
[Unit]
Description=Tarsier Single-Server Observability Engine
After=network-online.target docker.service
Wants=network-online.target

[Service]
Type=simple
User=root
Group=root
EnvironmentFile=/etc/tarsier/tarsier.env
Environment="GOMEMLIMIT=200MiB"
Environment="GODEBUG=madvdontneed=1"
ExecStart=/usr/local/bin/tarsier -config /etc/tarsier/tarsier.yaml
ExecReload=/bin/kill -HUP $MAINPID
Restart=on-failure
RestartSec=5s

MemoryMax=256M
CPUQuota=100%
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ReadWritePaths=/var/lib/tarsier

[Install]
WantedBy=multi-user.target
```

Set `storage.path` to a writable location such as `/var/lib/tarsier` in `tarsier.yaml`. Store secrets in `/etc/tarsier/tarsier.env` with mode `0600`:

```ini
TARSIER_ADMIN_USER=admin
TARSIER_ADMIN_PASSWORD_HASH=$2a$12$replace_with_bcrypt_hash
TARSIER_SESSION_SECRET=replace_with_64_character_hex_secret
```

Enable and start:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now tarsier
sudo systemctl status tarsier
```

`SIGHUP` reloads YAML and re-applies database overrides. See [Configuration Model & Reload](Setup-Configuration).

---

## Reverse proxy and TLS

Tarsier does not terminate TLS itself. Bind it to loopback and terminate HTTPS with a reverse proxy. Set `server.base_url` to the external HTTPS URL so session cookies receive the `Secure` attribute.

### Caddy

```caddyfile
tarsier.example.com {
    reverse_proxy 127.0.0.1:8080
}
```

### Nginx

```nginx
server {
    listen 443 ssl http2;
    server_name tarsier.example.com;

    ssl_certificate     /etc/letsencrypt/live/tarsier.example.com/fullchain.pem;
    ssl_certificate_key /etc/letsencrypt/live/tarsier.example.com/privkey.pem;

    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
    }
}
```

Configure `server.trusted_proxies` with the proxy addresses or CIDRs when Tarsier must trust forwarded client addresses for login lockouts and login audit logs. Do not trust forwarded headers from arbitrary clients.

### Traefik labels

```yaml
labels:
  - "traefik.enable=true"
  - "traefik.http.routers.tarsier.rule=Host(`tarsier.example.com`)"
  - "traefik.http.routers.tarsier.entrypoints=websecure"
  - "traefik.http.routers.tarsier.tls.certresolver=letsencrypt"
  - "traefik.http.services.tarsier.loadbalancer.server.port=8080"
```

---

## Docker Desktop and non-Linux hosts

On macOS and Windows, Docker Desktop, OrbStack, and Colima run a Linux VM. That VM exposes `/proc` and `/sys`, but they describe the VM rather than the desktop host.

For local evaluation:

- do not mount host `/proc`, `/sys`, `/`, or `/var/log`
- keep `HOST_PROC=/proc`, `HOST_SYS=/sys`, and `HOST_ROOT=/`
- remove `pid: host` if it causes problems on the platform

Host panels will show the Linux VM's telemetry. Container monitoring still works through the Docker socket.

On a bare-metal or VPS Linux host, use the host mounts and `/host/*` variables so CPU, memory, filesystems, and network interfaces reflect the real machine.

---

## Resource envelopes

Recommended production ceilings:

```yaml
mem_limit: 256m
cpus: 1.0
```

With `GOMEMLIMIT=200MiB` and `GODEBUG=madvdontneed=1`, normal RSS should remain well below the cgroup limit. Keep the Go memory limit below the container limit so GC responds before the kernel OOM killer. See [Operational Limits](Operations-Limits).

---

## Related pages

- [Quick Install](Quick-Install)
- [Configuration Model & Reload](Setup-Configuration)
- [Security](Operations-Security)
- [Troubleshooting](Operations-Troubleshooting)
