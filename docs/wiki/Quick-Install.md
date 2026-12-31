# Quick Install

Use this page to get a working Tarsier instance and sign in. For production deployment choices, reverse proxies, and systemd, see [Deployment Options](Setup-Deployment).

---

## 1. Docker Compose (recommended for a server)

The repository deployment bundle contains a Compose file, an example configuration, and an installer.

### Automated installer

Run on a Linux host with Docker:

```bash
curl -fsSL https://raw.githubusercontent.com/dale-tomson/Tarsier/main/deploy/install.sh | bash -s -- --start
```

The installer downloads the deployment bundle, creates a session secret, prepares `.env` and `tarsier.yaml`, and starts the container. To pin a release or choose a directory:

```bash
curl -fsSL https://raw.githubusercontent.com/dale-tomson/Tarsier/main/deploy/install.sh | bash -s -- -v v0.5.7 -d /opt/tarsier --start
```

### Manual Compose setup

```bash
mkdir -p tarsier/data
cd tarsier
curl -fsSLO https://raw.githubusercontent.com/dale-tomson/Tarsier/main/deploy/docker-compose.yml
curl -fsSL https://raw.githubusercontent.com/dale-tomson/Tarsier/main/deploy/tarsier.example.yml -o tarsier.yaml
```

Create `.env` with at least these values:

```dotenv
TARSIER_ADMIN_USER=admin
TARSIER_ADMIN_PASSWORD_HASH='replace_with_bcrypt_hash'
TARSIER_SESSION_SECRET=replace_with_64_character_hex_secret
```

Generate the values:

```bash
# Bcrypt hash, cost 12
htpasswd -nbBC 12 "" "choose-a-strong-password" | tr -d ':\n'

# 32-byte session signing secret
openssl rand -hex 32
```

Keep the bcrypt hash in single quotes inside `.env`; Docker Compose expands `$` characters in unquoted values.

Start Tarsier:

```bash
docker compose up -d
docker compose logs -f tarsier
```

Open `http://127.0.0.1:8080` and sign in. The Compose file binds to loopback only; put a TLS reverse proxy in front for remote access.

> The Compose defaults mount host `/proc`, `/sys`, `/`, `/var/log`, and the Docker socket. On Docker Desktop for macOS or Windows, remove the host mounts and use `HOST_PROC=/proc`, `HOST_SYS=/sys`, and `HOST_ROOT=/`. See [Deployment Options](Setup-Deployment#docker-desktop-and-non-linux-hosts).

---

## 2. Single Docker command

For a quick local evaluation:

```bash
mkdir -p ./tarsier-data

docker run -d \
  --name tarsier \
  --restart unless-stopped \
  --read-only \
  --memory 256m \
  --security-opt no-new-privileges:true \
  -p 127.0.0.1:8080:8080 \
  -e TARSIER_ADMIN_USER=admin \
  -e TARSIER_ADMIN_PASSWORD_HASH='$2a$12$ynZsf5yrFkCAE3V2kOMY6uPVgENIRXSBRxAVF9H8Jb0pKy4j.mztW' \
  -e TARSIER_SESSION_SECRET="$(openssl rand -hex 32)" \
  -e GOMEMLIMIT=200MiB \
  -v "$(pwd)/tarsier-data:/data" \
  -v /var/run/docker.sock:/var/run/docker.sock:ro \
  --tmpfs /tmp:rw,noexec,nosuid,size=16m \
  ghcr.io/dale-tomson/tarsier:latest
```

The example hash above is the well-known password `admin`; change it before exposing the service. This command monitors the local Docker daemon and runs with built-in defaults for host collection and storage.

---

## 3. Standalone binary

A static binary can also run directly on Linux. Build from source if a release archive is not available:

```bash
git clone https://github.com/dale-tomson/Tarsier.git
cd Tarsier
make build
./bin/tarsier -version
```

Create a minimal `tarsier.yaml` (or start from the repository example), export credentials, and run:

```bash
export TARSIER_ADMIN_USER=admin
export TARSIER_ADMIN_PASSWORD_HASH="$(htpasswd -nbBC 12 '' 'your-password' | tr -d ':\n')"
export TARSIER_SESSION_SECRET="$(openssl rand -hex 32)"

./bin/tarsier -test-config -config ./tarsier.yaml
./bin/tarsier -config ./tarsier.yaml
```

The default data directory is `/data` from the configuration. Set `storage.path` to a writable directory when running outside a container.

---

## 4. First login and verification

1. Open `http://127.0.0.1:8080`.
2. Sign in with `TARSIER_ADMIN_USER` and the password whose bcrypt hash you configured.
3. Open **Overview** and confirm the Tarsier version, system status, and host metrics appear.
4. Run the health check:

```bash
curl -fsS http://127.0.0.1:8080/healthz
```

5. Authenticate the CLI for API calls:

```bash
curl -fsS -c cookies.txt -X POST http://127.0.0.1:8080/api/v1/auth/login \
  -H "Content-Type: application/json" \
  -d '{"username":"admin","password":"your-password"}'

curl -fsS -b cookies.txt http://127.0.0.1:8080/api/v1/system/health
```

If the page loads but container data is missing, check Docker socket permissions in [Troubleshooting](Operations-Troubleshooting).

---

## Next steps

- Follow the [Guided UI Walkthrough](Walkthrough).
- Review [Deployment Options](Setup-Deployment) for reverse proxy, systemd, and host mount details.
- Enable request telemetry:

```yaml
ingest:
  enabled: true
```

Restart after changing `ingest.enabled` (it is reported as restart-required by the settings API), then create an API key under **Settings → Ingest Keys**. See [Request Ingest & Operations](Features-Request-Ingest).

- Disable outbound update checks on an air-gapped network:

```yaml
update_check:
  enabled: false
```

See [Update Checks & Upgrades](Features-Update-Checks).
