package docker

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/dale-tomson/Tarsier/internal/db"
)

const defaultExitedRetention = 6 * time.Hour

// SyncContainers persists discovered container metadata and source mappings atomically into config.db.
// It enforces the maxSources upper bound to prevent ephemeral containers from exhausting resources.
// exitedRetention controls the pruning window for exited, dead, and destroyed containers (defaulting to 6h).
func SyncContainers(ctx context.Context, configDB *db.Handle, containers []ContainerInfo, maxSources int, exitedRetention ...time.Duration) error {
	if configDB == nil {
		return fmt.Errorf("config db handle is required")
	}

	if maxSources <= 0 {
		maxSources = 500
	}
	if len(containers) > maxSources {
		containers = containers[:maxSources]
	}

	retention := defaultExitedRetention
	if len(exitedRetention) > 0 && exitedRetention[0] > 0 {
		retention = exitedRetention[0]
	}

	now := time.Now().Unix()

	return configDB.ExecWrite(ctx, func(ctx context.Context, tx *sql.Tx) error {
		// 1. Prune already-expired exited, dead, or destroyed containers along with their lifecycle events
		// before reconciling missing containers (which updates last_seen = now).
		cutoffTS := now - int64(retention.Seconds())
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM container_event
			WHERE container_id IN (
				SELECT id FROM container
				WHERE last_status IN ('exited', 'dead', 'destroyed') AND last_seen < ?
			);
		`, cutoffTS); err != nil {
			return fmt.Errorf("prune expired container events: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM container
			WHERE last_status IN ('exited', 'dead', 'destroyed') AND last_seen < ?;
		`, cutoffTS); err != nil {
			return fmt.Errorf("prune expired containers: %w", err)
		}

		stmtContainer, err := tx.PrepareContext(ctx, `
			INSERT INTO container (id, name, image, first_seen, last_seen, last_status, restart_count)
			VALUES (?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				name          = excluded.name,
				image         = excluded.image,
				last_seen     = excluded.last_seen,
				last_status   = excluded.last_status,
				restart_count = MAX(container.restart_count, excluded.restart_count);
		`)
		if err != nil {
			return fmt.Errorf("prepare container upsert: %w", err)
		}
		defer stmtContainer.Close()

		stmtSource, err := tx.PrepareContext(ctx, `
			INSERT INTO source (kind, name, host_id, first_seen, last_seen)
			VALUES ('container', ?, 1, ?, ?)
			ON CONFLICT(kind, name) DO UPDATE SET
				last_seen = excluded.last_seen;
		`)
		if err != nil {
			return fmt.Errorf("prepare source upsert: %w", err)
		}
		defer stmtSource.Close()

		// 2. Reconcile all non-destroyed containers against the full Docker snapshot (ListContainers(all=true)).
		// Any non-destroyed container absent from the snapshot has been removed from Docker.
		presentIDs := make(map[string]bool, len(containers))
		for _, c := range containers {
			if c.ID != "" {
				presentIDs[c.ID] = true
			}
		}

		rows, err := tx.QueryContext(ctx, `SELECT id FROM container WHERE last_status != 'destroyed';`)
		if err != nil {
			return fmt.Errorf("query non-destroyed containers: %w", err)
		}
		var missingIDs []string
		for rows.Next() {
			var sid string
			if err := rows.Scan(&sid); err != nil {
				rows.Close()
				return fmt.Errorf("scan container id: %w", err)
			}
			if !presentIDs[sid] {
				missingIDs = append(missingIDs, sid)
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("iterate non-destroyed containers: %w", err)
		}
		rows.Close()

		for _, sid := range missingIDs {
			if _, err := tx.ExecContext(ctx, `UPDATE container SET last_status = 'destroyed', last_seen = ? WHERE id = ?;`, now, sid); err != nil {
				return fmt.Errorf("mark missing container destroyed (%s): %w", sid, err)
			}
		}

		// 3. For each container in the current sync list, supersede older records with the same name if active
		stmtSupersede, err := tx.PrepareContext(ctx, `
			UPDATE container SET last_status = 'exited'
			WHERE (name = ? OR name = ('/' || ?) OR TRIM(name, '/') = ?)
			  AND id != ? AND last_status IN ('running', 'restarting');
		`)
		if err != nil {
			return fmt.Errorf("prepare container supersede: %w", err)
		}
		defer stmtSupersede.Close()

		for _, c := range containers {
			c.Name = strings.TrimPrefix(strings.TrimSpace(c.Name), "/")
			c.Image = strings.TrimPrefix(strings.TrimSpace(c.Image), "/")
			state := strings.ToLower(strings.TrimSpace(c.State))
			if (state == "running" || state == "restarting") && c.Name != "" {
				if _, err := stmtSupersede.ExecContext(ctx, c.Name, c.Name, c.Name, c.ID); err != nil {
					return fmt.Errorf("exec container supersede (%s): %w", c.Name, err)
				}
			}

			if _, err := stmtContainer.ExecContext(ctx, c.ID, c.Name, c.Image, now, now, state, c.RestartCount); err != nil {
				return fmt.Errorf("exec container upsert (%s): %w", c.ID, err)
			}

			if state != "destroyed" {
				if _, err := stmtSource.ExecContext(ctx, c.Name, now, now); err != nil {
					return fmt.Errorf("exec source upsert (%s): %w", c.Name, err)
				}
			}
		}

		return nil
	})
}
