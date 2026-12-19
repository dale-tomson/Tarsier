package alert

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/dale-tomson/Tarsier/internal/db"
)

const (
	maxOutboxEntries  = 500
	maxOutboxAttempts = 10
)

// outboxBackoffs defines exponential delays between outbox retry attempts.
var outboxBackoffs = []time.Duration{
	60 * time.Second,
	2 * time.Minute,
	4 * time.Minute,
	8 * time.Minute,
	15 * time.Minute,
	30 * time.Minute,
}

type outboxRow struct {
	ID            int64
	EventID       int64
	Channel       string
	PayloadJSON   string
	Severity      string
	Attempts      int
	NextAttemptAt int64
	LastError     string
	CreatedAt     int64
}

func outboxBackoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	idx := attempt - 1
	if idx >= len(outboxBackoffs) {
		return outboxBackoffs[len(outboxBackoffs)-1]
	}
	return outboxBackoffs[idx]
}

// enqueueOutbox persists a pending notification delivery, evicting the oldest
// low-severity row when the bounded outbox is full.
func enqueueOutbox(ctx context.Context, handle *db.Handle, eventID int64, channel string, n Notification) (int64, error) {
	if handle == nil {
		return 0, fmt.Errorf("config db handle is nil")
	}
	payload, err := json.Marshal(n)
	if err != nil {
		return 0, fmt.Errorf("marshal notification: %w", err)
	}
	nowSec := time.Now().UTC().Unix()
	severity := n.Severity
	if severity == "" {
		severity = "info"
	}

	var id int64
	err = handle.ExecWrite(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var count int
		if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM notification_outbox").Scan(&count); err != nil {
			return err
		}
		if count >= maxOutboxEntries {
			_, err := tx.ExecContext(ctx, `
				DELETE FROM notification_outbox WHERE id = (
					SELECT id FROM notification_outbox
					ORDER BY CASE severity WHEN 'info' THEN 0 WHEN 'warning' THEN 1 ELSE 2 END ASC, created_at ASC, id ASC
					LIMIT 1
				)`)
			if err != nil {
				return err
			}
		}
		res, err := tx.ExecContext(ctx, `
			INSERT INTO notification_outbox (
				event_id, channel, payload_json, severity, attempts, next_attempt_at, last_error, created_at
			) VALUES (?, ?, ?, ?, 0, ?, '', ?)`,
			eventID, channel, string(payload), severity, nowSec+30, nowSec)
		if err != nil {
			return err
		}
		id, err = res.LastInsertId()
		return err
	})
	if err != nil {
		return 0, err
	}
	return id, nil
}

// claimDueOutbox returns up to limit outbox rows due at or before nowSec,
// or all rows when ignoreDue is true (used once on startup after a restart).
func claimDueOutbox(ctx context.Context, handle *db.Handle, nowSec int64, limit int, ignoreDue bool) ([]outboxRow, error) {
	if handle == nil || handle.QueryRO() == nil {
		return nil, nil
	}
	if limit <= 0 {
		limit = maxOutboxEntries
	}
	query := `
		SELECT id, event_id, channel, payload_json, severity, attempts, next_attempt_at, last_error, created_at
		FROM notification_outbox
		WHERE next_attempt_at <= ?
		ORDER BY next_attempt_at ASC, id ASC
		LIMIT ?`
	args := []any{nowSec, limit}
	if ignoreDue {
		query = `
		SELECT id, event_id, channel, payload_json, severity, attempts, next_attempt_at, last_error, created_at
		FROM notification_outbox
		ORDER BY next_attempt_at ASC, id ASC
		LIMIT ?`
		args = []any{limit}
	}
	rows, err := handle.QueryRO().QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []outboxRow
	for rows.Next() {
		var r outboxRow
		if err := rows.Scan(&r.ID, &r.EventID, &r.Channel, &r.PayloadJSON, &r.Severity,
			&r.Attempts, &r.NextAttemptAt, &r.LastError, &r.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// markOutboxDelivered removes a delivered outbox row and updates alert_event status.
func markOutboxDelivered(ctx context.Context, handle *db.Handle, id, eventID int64, channel string) error {
	if handle == nil {
		return nil
	}
	return handle.ExecWrite(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "DELETE FROM notification_outbox WHERE id = ?", id); err != nil {
			return err
		}
		if eventID > 0 {
			if _, err := tx.ExecContext(ctx,
				"UPDATE alert_event SET notify_status = ? WHERE id = ?",
				"sent: "+channel, eventID); err != nil {
				return err
			}
		}
		return nil
	})
}

// rescheduleOutbox updates retry metadata or permanently fails the row once
// maxOutboxAttempts is reached.
func rescheduleOutbox(ctx context.Context, handle *db.Handle, id int64, attempts int, nextAttemptAt int64, errMsg string) error {
	if handle == nil {
		return nil
	}
	return handle.ExecWrite(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if attempts >= maxOutboxAttempts {
			var eventID int64
			_ = tx.QueryRowContext(ctx, "SELECT event_id FROM notification_outbox WHERE id = ?", id).Scan(&eventID)
			if _, err := tx.ExecContext(ctx, "DELETE FROM notification_outbox WHERE id = ?", id); err != nil {
				return err
			}
			if eventID > 0 {
				if _, err := tx.ExecContext(ctx,
					"UPDATE alert_event SET notify_status = ? WHERE id = ?",
					"failed: "+errMsg, eventID); err != nil {
					return err
				}
			}
			return nil
		}
		_, err := tx.ExecContext(ctx,
			"UPDATE notification_outbox SET attempts = ?, next_attempt_at = ?, last_error = ? WHERE id = ?",
			attempts, nextAttemptAt, errMsg, id)
		return err
	})
}
