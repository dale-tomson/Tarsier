# Notification Channels

Tarsier delivers alert notifications and pre-cleanup digest reports through Discord webhooks and SMTP email. Channels are configured in YAML (with environment expansion for secrets) and can be tested from the UI or API.

---

## Channel configuration

Channels are disabled by default. At least one must be enabled to receive notifications.

### Email (SMTP)

```yaml
notifiers:
  email:
    enabled: true
    smtp_host: "smtp.example.com"
    smtp_port: 587
    security: "starttls"   # none | starttls | tls
    username: "${SMTP_USER}"
    password: "${SMTP_PASSWORD}"
    from: "Tarsier <alerts@example.com>"
    to: ["ops@example.com"]
```

Validation when enabled:

- `smtp_host` required
- `smtp_port` 1–65535
- `security` one of `none`, `starttls`, `tls`
- `from` required
- `to` must contain at least one recipient

### Discord

```yaml
notifiers:
  discord:
    enabled: true
    webhook_url: "${DISCORD_WEBHOOK_URL}"
    mention: ""   # optional mention text included in alerts
```

`webhook_url` must be a valid HTTP(S) URL when enabled.

Secrets (`username`, `password`, `webhook_url`) stay in YAML or environment variables only. They are redacted from `GET /api/v1/system/config` and excluded from the runtime settings API and database overrides. See [Runtime Settings](Features-Runtime-Settings).

---

## What gets sent

- **Alerts:** firing and optional recovery notifications for rules that select `email` and/or `discord`.
- **Pre-cleanup reports:** digest reports when `cleanup.report.enabled` and `cleanup.report.channels` include the channel.
- **Test messages:** simulated notifications triggered from the Alerts page or `POST /api/v1/alerts/test`.

Discord messages are rich embeds for alerts and plain-text summaries for digest reports. SMTP messages include plain-text or HTML report bodies depending on configuration, with attachments limited by `cleanup.report.max_attachment` (default 8 MiB).

---

## Delivery and retries

- Alert notifications are written to an outbox in `config.db` before sending.
- Delivery failures are retried with backoff by the outbox retry loop.
- Permanent failures (such as 401/403/404 from the provider) are not retried indefinitely.
- Report delivery retries follow `cleanup.report.min_attempts` and `retry_delay`; if delivery still fails, `on_failure` decides whether cleanup proceeds or blocks.
- Webhook URLs and SMTP passwords are redacted from error messages where possible.

---

## Test a channel

UI: **Alerts → Test Email** or **Test Discord**.

API: `POST /api/v1/alerts/test` with:

```json
{ "channel": "discord" }
```

or `"email"`. A `200` means the provider accepted the message; `502` indicates a provider delivery failure. See [Alerts API](API-Alerts).

---

## Runtime overrides

The `notifiers_public` settings section can be saved from **Settings** or the settings API to change non-secret fields at runtime (no restart required):

- email: `enabled`, `smtp_host`, `smtp_port`, `security`, `from`, `to`
- discord: `enabled`, `mention`

Changing notification credentials still requires editing YAML or environment variables and restarting or reloading.

---

## Troubleshooting

- **No notifications:** confirm the channel is enabled, the rule/channel lists it, credentials are correct, and test delivery succeeds. Check server logs for `[alert]` delivery errors.
- **Email TLS errors:** verify port and `security` combination (587 with `starttls`, 465 with `tls`, 25 with `none` or `starttls` as configured).
- **Discord 404/401:** webhook URL may be revoked or malformed; regenerate it in Discord.
- **Reports missing:** verify `cleanup.report.enabled`, `cleanup.report.channels`, and that at least one cleanup cycle has completed with a report.
- **Secrets show as "********":** expected redaction. Update YAML/env to change them.

---

## Related pages

- [Alert Rules & Evaluation](Features-Alert-Rules)
- [Cleanup Reports & Dry Run](Features-Cleanup-Reports)
- [Runtime Settings](Features-Runtime-Settings)
- [Alerts API](API-Alerts)
- [Security](Operations-Security)
