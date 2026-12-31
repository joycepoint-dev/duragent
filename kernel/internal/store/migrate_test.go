package store_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joycepoint-dev/duragent/kernel/internal/store"
)

func TestListMigrations(t *testing.T) {
	files, err := store.ListMigrations()
	if err != nil {
		t.Fatalf("ListMigrations failed: %v", err)
	}
	if len(files) == 0 {
		t.Fatal("expected at least one embedded SQL migration")
	}
	if files[0] != "000001_init.sql" {
		t.Fatalf("expected first migration 000001_init.sql, got %s", files[0])
	}
}

func TestMigrateIdempotent(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set; skipping PostgreSQL migration integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("ping postgres: %v", err)
	}

	// Run twice to guarantee full idempotency.
	if _, err := store.Migrate(ctx, pool); err != nil {
		t.Fatalf("first Migrate failed: %v", err)
	}
	appliedSecond, err := store.Migrate(ctx, pool)
	if err != nil {
		t.Fatalf("second Migrate failed: %v", err)
	}
	if len(appliedSecond) != 0 {
		t.Fatalf("expected 0 migrations on second run, got %v", appliedSecond)
	}

	expectedTables := []string{"agent_runs", "run_events", "run_signals", "tool_outbox", "schema_migrations"}
	for _, tbl := range expectedTables {
		var exists bool
		err := pool.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = 'public' AND table_name = $1)`,
			tbl,
		).Scan(&exists)
		if err != nil {
			t.Fatalf("query table %s: %v", tbl, err)
		}
		if !exists {
			t.Fatalf("expected table %s to exist after migration", tbl)
		}
	}
}
