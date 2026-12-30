package db

import (
	"context"
	"database/sql"
	"fmt"
)

// ConfigSchemaDDL contains idempotent DDL statements for config.db.
var ConfigSchemaDDL = []string{
	`CREATE TABLE IF NOT EXISTS source (
		id INTEGER PRIMARY KEY,
		kind TEXT NOT NULL,
		name TEXT NOT NULL,
		host_id INTEGER NOT NULL DEFAULT 1,
		first_seen INTEGER NOT NULL,
		last_seen INTEGER NOT NULL,
		UNIQUE(kind, name)
	);`,

	`CREATE TABLE IF NOT EXISTS source_offset (
		source_id INTEGER PRIMARY KEY,
		inode INTEGER NOT NULL DEFAULT 0,
		offset INTEGER NOT NULL DEFAULT 0,
		last_ts INTEGER NOT NULL DEFAULT 0
	);`,

	`CREATE TABLE IF NOT EXISTS container (
		id TEXT PRIMARY KEY,
		name TEXT NOT NULL,
		image TEXT NOT NULL,
		first_seen INTEGER NOT NULL,
		last_seen INTEGER NOT NULL,
		last_status TEXT NOT NULL,
		restart_count INTEGER NOT NULL DEFAULT 0
	);`,

	`CREATE TABLE IF NOT EXISTS container_event (
		id INTEGER PRIMARY KEY,
		container_id TEXT NOT NULL,
		ts INTEGER NOT NULL,
		type TEXT NOT NULL,
		detail TEXT NOT NULL DEFAULT ''
	);`,

	`CREATE INDEX IF NOT EXISTS idx_container_event_ts ON container_event(container_id, ts DESC);`,

	`CREATE INDEX IF NOT EXISTS idx_container_status_last_seen ON container(last_status, last_seen);`,

	`CREATE TABLE IF NOT EXISTS alert_rule (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		name TEXT NOT NULL UNIQUE,
		kind TEXT NOT NULL,
		enabled INTEGER NOT NULL DEFAULT 1,
		severity TEXT NOT NULL,
		target TEXT NOT NULL,
		condition_json TEXT NOT NULL,
		for_sec INTEGER NOT NULL DEFAULT 0,
		cooldown_sec INTEGER NOT NULL DEFAULT 300,
		channels_json TEXT NOT NULL,
		notify_recovery INTEGER NOT NULL DEFAULT 1,
		created_at INTEGER NOT NULL,
		updated_at INTEGER NOT NULL
	);`,

	`CREATE TABLE IF NOT EXISTS alert_rule_state (
		rule_id INTEGER NOT NULL,
		target TEXT NOT NULL,
		state TEXT NOT NULL,
		since INTEGER NOT NULL,
		last_fired INTEGER NOT NULL DEFAULT 0,
		last_notified INTEGER NOT NULL DEFAULT 0,
		notified_sev TEXT NOT NULL DEFAULT '',
		active_event_id INTEGER NOT NULL DEFAULT 0,
		value REAL NOT NULL DEFAULT 0,
		summary TEXT NOT NULL DEFAULT '',
		details_json TEXT NOT NULL DEFAULT '{}',
		PRIMARY KEY(rule_id, target)
	) WITHOUT ROWID;`,

	`CREATE TABLE IF NOT EXISTS alert_event (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		rule_id INTEGER NOT NULL,
		rule_name TEXT NOT NULL,
		target TEXT NOT NULL,
		severity TEXT NOT NULL,
		state TEXT NOT NULL,
		started INTEGER NOT NULL,
		resolved INTEGER NOT NULL DEFAULT 0,
		summary TEXT NOT NULL,
		details_json TEXT NOT NULL DEFAULT '{}',
		notify_status TEXT NOT NULL DEFAULT 'pending',
		created_at INTEGER NOT NULL
	);`,

	`CREATE INDEX IF NOT EXISTS idx_alert_event_started ON alert_event(started DESC);`,
	`CREATE INDEX IF NOT EXISTS idx_alert_event_created ON alert_event(created_at DESC);`,

	`CREATE TABLE IF NOT EXISTS cleanup_run (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		trigger TEXT NOT NULL,
		dry_run INTEGER NOT NULL DEFAULT 0,
		started_at INTEGER NOT NULL,
		finished_at INTEGER NOT NULL,
		logs_deleted INTEGER NOT NULL DEFAULT 0,
		metrics_deleted INTEGER NOT NULL DEFAULT 0,
		events_deleted INTEGER NOT NULL DEFAULT 0,
		bytes_reclaimed INTEGER NOT NULL DEFAULT 0,
		report_status TEXT NOT NULL DEFAULT '',
		report_detail TEXT NOT NULL DEFAULT '',
		report_body TEXT NOT NULL DEFAULT '',
		status TEXT NOT NULL
	);`,

	`CREATE INDEX IF NOT EXISTS idx_cleanup_run_started ON cleanup_run(started_at DESC);`,

	`CREATE TABLE IF NOT EXISTS notification_outbox (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		event_id INTEGER NOT NULL DEFAULT 0,
		channel TEXT NOT NULL,
		payload_json TEXT NOT NULL,
		severity TEXT NOT NULL,
		attempts INTEGER NOT NULL DEFAULT 0,
		next_attempt_at INTEGER NOT NULL,
		last_error TEXT NOT NULL DEFAULT '',
		created_at INTEGER NOT NULL
	);`,

	`CREATE INDEX IF NOT EXISTS idx_notification_outbox_due ON notification_outbox(next_attempt_at ASC);`,

	`CREATE TABLE IF NOT EXISTS session (
		id TEXT PRIMARY KEY,
		expires INTEGER NOT NULL
	);`,

	`CREATE TABLE IF NOT EXISTS api_key (
		id TEXT PRIMARY KEY,
		name TEXT NOT NULL,
		hash BLOB NOT NULL,
		source TEXT NOT NULL DEFAULT '',
		created_at INTEGER NOT NULL,
		last_used_at INTEGER NOT NULL DEFAULT 0,
		revoked_at INTEGER NOT NULL DEFAULT 0
	) WITHOUT ROWID;`,

	`CREATE TABLE IF NOT EXISTS kv (
		key TEXT PRIMARY KEY,
		value TEXT NOT NULL
	) WITHOUT ROWID;`,

	`CREATE TABLE IF NOT EXISTS setting (
		section TEXT PRIMARY KEY,
		value_json TEXT NOT NULL,
		version INTEGER NOT NULL DEFAULT 1,
		updated_at INTEGER NOT NULL
	) WITHOUT ROWID;`,
}

// MetricsSchemaDDL contains idempotent DDL statements for metrics.db.
var MetricsSchemaDDL = []string{
	`CREATE TABLE IF NOT EXISTS series (
		id INTEGER PRIMARY KEY,
		entity TEXT NOT NULL,
		metric TEXT NOT NULL,
		UNIQUE(entity, metric)
	);`,

	`CREATE TABLE IF NOT EXISTS sample_raw (
		series_id INTEGER NOT NULL,
		ts INTEGER NOT NULL,
		v REAL NOT NULL,
		PRIMARY KEY(series_id, ts)
	) WITHOUT ROWID;`,

	`CREATE TABLE IF NOT EXISTS sample_1m (
		series_id INTEGER NOT NULL,
		ts INTEGER NOT NULL,
		avg REAL NOT NULL,
		min REAL NOT NULL,
		max REAL NOT NULL,
		count INTEGER NOT NULL DEFAULT 1,
		PRIMARY KEY(series_id, ts)
	) WITHOUT ROWID;`,

	`CREATE TABLE IF NOT EXISTS sample_5m (
		series_id INTEGER NOT NULL,
		ts INTEGER NOT NULL,
		avg REAL NOT NULL,
		min REAL NOT NULL,
		max REAL NOT NULL,
		count INTEGER NOT NULL DEFAULT 1,
		PRIMARY KEY(series_id, ts)
	) WITHOUT ROWID;`,

	`CREATE TABLE IF NOT EXISTS sample_1d (
		series_id INTEGER NOT NULL,
		ts INTEGER NOT NULL,
		avg REAL NOT NULL,
		min REAL NOT NULL,
		max REAL NOT NULL,
		count INTEGER NOT NULL DEFAULT 1,
		PRIMARY KEY(series_id, ts)
	) WITHOUT ROWID;`,

	`CREATE TABLE IF NOT EXISTS req_dict (
		id INTEGER PRIMARY KEY,
		kind INTEGER NOT NULL,
		source_id INTEGER NOT NULL DEFAULT 0,
		value TEXT NOT NULL,
		UNIQUE(kind, source_id, value)
	);`,

	`CREATE TABLE IF NOT EXISTS req_raw (
		id INTEGER PRIMARY KEY,
		ts INTEGER NOT NULL,
		source_id INTEGER NOT NULL,
		method INTEGER NOT NULL,
		route_id INTEGER NOT NULL,
		status INTEGER NOT NULL,
		duration_ms INTEGER NOT NULL,
		ip TEXT NOT NULL DEFAULT '',
		ua_id INTEGER NOT NULL
	);`,

	`CREATE INDEX IF NOT EXISTS idx_req_raw_ts ON req_raw(ts);`,

	`CREATE TABLE IF NOT EXISTS req_1h (
		source_id INTEGER NOT NULL,
		method INTEGER NOT NULL,
		route_id INTEGER NOT NULL,
		status_class INTEGER NOT NULL,
		ua_family INTEGER NOT NULL,
		ts INTEGER NOT NULL,
		count INTEGER NOT NULL,
		err_count INTEGER NOT NULL,
		dur_sum INTEGER NOT NULL,
		dur_min INTEGER NOT NULL,
		dur_max INTEGER NOT NULL,
		hist BLOB NOT NULL,
		PRIMARY KEY(source_id, method, route_id, status_class, ua_family, ts)
	) WITHOUT ROWID;`,

	`CREATE INDEX IF NOT EXISTS idx_req_1h_ts ON req_1h(ts);`,

	`CREATE TABLE IF NOT EXISTS req_1d (
		source_id INTEGER NOT NULL,
		method INTEGER NOT NULL,
		route_id INTEGER NOT NULL,
		status_class INTEGER NOT NULL,
		ua_family INTEGER NOT NULL,
		ts INTEGER NOT NULL,
		count INTEGER NOT NULL,
		err_count INTEGER NOT NULL,
		dur_sum INTEGER NOT NULL,
		dur_min INTEGER NOT NULL,
		dur_max INTEGER NOT NULL,
		hist BLOB NOT NULL,
		PRIMARY KEY(source_id, method, route_id, status_class, ua_family, ts)
	) WITHOUT ROWID;`,

	`CREATE INDEX IF NOT EXISTS idx_req_1d_ts ON req_1d(ts);`,

	`CREATE TABLE IF NOT EXISTS ingest_cursor (
		id INTEGER PRIMARY KEY CHECK(id = 1),
		segment INTEGER NOT NULL,
		offset INTEGER NOT NULL
	);`,

	`INSERT OR IGNORE INTO ingest_cursor (id, segment, offset) VALUES (1, 1, 0);`,
}

// migrate executes DDL statements sequentially against db.
func migrate(ctx context.Context, db *sql.DB, statements []string) error {
	for i, stmt := range statements {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("execute migration statement %d: %w", i, err)
		}
	}
	return nil
}

// migrateMetrics ensures additive columns exist on existing metrics.db schemas.
func migrateMetrics(ctx context.Context, db *sql.DB) error {
	for _, table := range []string{"sample_1m", "sample_5m", "sample_1d"} {
		hasCount, err := tableHasColumn(ctx, db, table, "count")
		if err != nil {
			return err
		}
		if !hasCount {
			if _, err := db.ExecContext(ctx, fmt.Sprintf("ALTER TABLE %s ADD COLUMN count INTEGER NOT NULL DEFAULT 1;", table)); err != nil {
				return fmt.Errorf("add count column to %s: %w", table, err)
			}
		}
	}
	return nil
}

func tableHasColumn(ctx context.Context, db *sql.DB, table, column string) (bool, error) {
	rows, err := db.QueryContext(ctx, fmt.Sprintf("PRAGMA table_info(%s);", table))
	if err != nil {
		return false, fmt.Errorf("pragma table_info(%s): %w", table, err)
	}
	defer rows.Close()

	var cid int
	var name, typ string
	var notNull, pk int
	var dflt sql.NullString
	for rows.Next() {
		if err := rows.Scan(&cid, &name, &typ, &notNull, &dflt, &pk); err != nil {
			return false, fmt.Errorf("scan pragma table_info(%s): %w", table, err)
		}
		if name == column {
			return true, nil
		}
	}
	return false, rows.Err()
}
