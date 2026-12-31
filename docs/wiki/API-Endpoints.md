# API Overview

Tarsier exposes a JSON REST API under `/api/v1` plus a public `/healthz` liveness probe. The canonical contract — paths, parameters, response schemas, limits, and error codes — lives in [`docs/openapi.yaml`](https://github.com/dale-tomson/Tarsier/blob/main/docs/openapi.yaml) (OpenAPI 3.1.0). These wiki pages explain workflows and link back to the spec instead of duplicating schemas.

---

## Conventions

- **Base URL:** your Tarsier origin, for example `http://127.0.0.1:8080`.
- **Content type:** `application/json` for requests and responses, except log report templates and the request ingest endpoint which also accepts `application/x-ndjson`.
- **Timestamps:** RFC 3339 strings in responses; query parameters accept epoch seconds or RFC 3339 where documented.
- **Bodies:** global API body limit is **1 MiB**. Some endpoints have tighter limits (`POST /api/v1/auth/login` 4 KiB, settings 64 KiB, ingest 1 MiB).
- **Error envelope:** every error is JSON:

  ```json
  {
    "error": {
      "code": "invalid_param",
      "message": "from timestamp must be strictly less than to timestamp"
    }
  }
  ```

- **Authentication:** cookie session for dashboard/API endpoints; bearer API key for request ingest only. See [Authentication & Sessions](API-Auth) and [Request Ingest & Keys](API-Request-Ingest).
- **CSRF:** state-changing dashboard requests (`POST`, `PUT`, `PATCH`, `DELETE`) must be same-origin via `Sec-Fetch-Site` or `Origin`. The ingest endpoint is exempt because it does not use cookies.
- **Compression:** responses may be gzip/compressed by the server; `curl --compressed` handles this transparently.

---

## Endpoint index

| Domain | Page | Main endpoints |
|---|---|---|
| Liveness, auth, sessions | [Authentication & Sessions](API-Auth) | `/healthz`, `/api/v1/auth/*` |
| System, updates, reload | [System & Updates](API-System) | `/api/v1/system/config`, `/health`, `/reload`, `/update-check` |
| Runtime settings | [Runtime Settings API](API-Settings) | `/api/v1/settings`, `/api/v1/settings/{section}` |
| Host, metrics, containers | [Host, Metrics & Containers](API-Telemetry) | `/api/v1/host/metrics`, `/metrics/daily*`, `/containers*` |
| Logs and sources | [Logs API](API-Logs) | `/api/v1/sources`, `/logs`, `/logs/context` |
| Alerts and rules | [Alerts API](API-Alerts) | `/api/v1/alerts/*` |
| Cleanup and reports | [Cleanup & Reports API](API-Cleanup) | `/api/v1/system/cleanup/*` |
| Request ingest and keys | [Request Ingest & Keys API](API-Request-Ingest) | `/api/v1/ingest/requests`, `/api/v1/ingest/keys*` |
| Request analytics | [Request Analytics API](API-Request-Analytics) | `/api/v1/requests/summary`, `/routes`, `/clients`, `/recent` |
| End-to-end examples | [Automation Recipes](API-Recipes) | Shell, Python, and CI examples |

---

## Importing the OpenAPI spec

The repo validates `docs/openapi.yaml` in `tarsier/internal/api/openapi_test.go`, including tests that check every registered route is documented.

- **Postman:** Import → select `docs/openapi.yaml` → set a `baseUrl` collection variable → call `POST /api/v1/auth/login` first so the cookie jar is populated.
- **Bruno:** Import Collection → OpenAPI V3 → select `docs/openapi.yaml`.
- **Insomnia:** Import → File → select `docs/openapi.yaml`.
- **Local Swagger UI:**

  ```bash
  docker run --rm -p 8081:8080 -e SWAGGER_JSON=/spec/openapi.yaml \
    -v "$(pwd)/docs:/spec" swaggerapi/swagger-ui
  ```

Because session auth is cookie-based, generated clients need cookie-jar support or you can call the API directly with `curl -c` / `-b` as shown in the [Authentication & Sessions](API-Auth) page.

---

## Related pages

- [Authentication & Sessions](API-Auth)
- [Security](Operations-Security)
- [Operational Limits](Operations-Limits)
- [Automation Recipes](API-Recipes)
