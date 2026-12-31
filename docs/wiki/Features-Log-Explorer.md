# Log Explorer & Search

Tarsier stores logs as compressed chunk files and queries one source at a time. The Logs page combines live tailing, historical search, severity and stream filters, and a context viewer.

See the [Walkthrough](Walkthrough#5-logs) for screenshots.

---

## Sources

A log source is either:

- a Docker container (when `docker.collect_logs` is enabled), or
- a host file listed in `logs.files`:

```yaml
logs:
  files:
    - name: nginx-access
      path: /host/var/log/nginx/access.log
```

File paths support shell globs. Tarsier tracks inode changes for rotation and detects truncation.

The source picker shows live/dead status for containers and file status for host files. Each source keeps a bounded in-memory tail buffer, while older lines remain on disk.

---

## Detection and parsing

Incoming lines are parsed in place as byte slices without per-line regular expressions. Supported structures include JSON, logfmt, syslog, Apache/Nginx common log format, and plain text.

- **Timestamps:** explicit timestamps are used when present. Lines without one use ingest time, which is marked as inferred.
- **Levels:** explicit levels win. When `logs.detect.keyword_levels` is enabled, Tarsier infers DEBUG/INFO/WARN/ERROR/FATAL from keywords and status patterns.
- **Hints:** `logs.detect.hints` controls visual markers for inferred timestamps (`~`) and dashed inferred-level badges.
- **Scan limit:** `logs.detect.max_scan_bytes` caps the prefix inspected per line.

---

## Searching and filtering

All searches are scoped to one selected source:

- plain text substring or regular expression mode
- minimum severity level
- stdout or stderr stream (for Docker logs)
- from and to timestamps
- cursor pagination for older lines

Live tail polling runs on a short interval and can be paused. Fullscreen mode expands the table, and line wrapping can be toggled for long messages.

---

## Context view

Selecting **Context** on a record fetches surrounding lines around that record (20 before and 20 after by default, subject to the endpoint limits). The target line is highlighted. Context can come from the in-memory tail buffer or be read from the compressed chunk block.

See `GET /api/v1/logs/context` in [Logs API](API-Logs).

---

## Storage layout

Chunks live under `<storage.path>/logs/<source_id>/`:

- `<YYYY-MM-DD>.chunk` contains Zstandard-compressed blocks of up to 64 KiB uncompressed data.
- `<YYYY-MM-DD>.idx` contains fixed 36-byte sparse index entries with time range, level range, stream mask, file offset, compressed length, and record count.

Historical queries binary-search the index to skip irrelevant blocks, decompress matching blocks into pooled buffers, and scan bytes. This bounds memory and keeps latency predictable.

Retention unlinks expired chunk/index pairs and emergency eviction removes the oldest pairs when log storage exceeds `storage.logs_max_size`. See [Retention & Cleanup](Operations-Retention).

---

## Limits and privacy

- No raw logs are written to SQLite or FTS tables.
- All rendering is plain text (`v-text`), never raw HTML.
- At most `cache.log_tail_lines` lines per source are held in memory; older lines require disk reads.
- Lines beyond the scan limit are still stored, but detection may not inspect the full line.

---

## Troubleshooting

- **Source missing:** verify the container is running and not excluded, or that a configured file path exists and is readable inside the container.
- **Search returns nothing:** confirm the selected source, time range, level filter, and stream filter. Search is single-source by design.
- **Old logs unavailable:** check `retention.logs`, `storage.logs_max_size`, and cleanup history.
- **Inferred levels are wrong:** log line contains no explicit level; add extraction in the application or disable hints if misleading.
- **File stops updating:** check inode rotation and permissions; restarting tailing may be required after replacement.
