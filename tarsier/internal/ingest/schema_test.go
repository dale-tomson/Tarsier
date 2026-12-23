package ingest

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"github.com/dale-tomson/Tarsier/internal/db"
)

func TestMetricsSchemaIngestTablesIdempotent(t *testing.T) {
	ctx := context.Background()
	store, err := db.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	}()

	// Re-apply the full metrics schema twice; every statement must be idempotent.
	for pass := 0; pass < 2; pass++ {
		if err := store.Metrics.ExecRawWrite(ctx, func(ctx context.Context, conn *sql.Conn) error {
			for i, stmt := range db.MetricsSchemaDDL {
				if _, err := conn.ExecContext(ctx, stmt); err != nil {
					return fmt.Errorf("pass %d statement %d: %w", pass, i, err)
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	for _, table := range []string{"req_dict", "req_raw", "req_1h", "req_1d", "ingest_cursor"} {
		var name string
		err := store.Metrics.RO.QueryRowContext(ctx,
			`SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?;`, table).Scan(&name)
		if err != nil {
			t.Fatalf("table %s missing: %v", table, err)
		}
	}

	var rows int
	if err := store.Metrics.RO.QueryRowContext(ctx, `SELECT COUNT(*) FROM ingest_cursor;`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Fatalf("ingest_cursor rows = %d, want 1", rows)
	}
	var segment, offset int64
	if err := store.Metrics.RO.QueryRowContext(ctx,
		`SELECT segment, offset FROM ingest_cursor WHERE id = 1;`).Scan(&segment, &offset); err != nil {
		t.Fatal(err)
	}
	if segment != 1 || offset != 0 {
		t.Fatalf("cursor = (%d, %d), want (1, 0)", segment, offset)
	}
}
