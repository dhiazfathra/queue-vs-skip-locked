package jobdb

import (
	"context"
	"os"
	"testing"
)

// TestOpenAndMigrate is a smoke test against a real Postgres, skipped unless
// POSTGRES_DSN is set (docker compose up), matching the sibling repos'
// convention of not requiring a DB for `go vet`/unit-only runs.
func TestOpenAndMigrate(t *testing.T) {
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		t.Skip("POSTGRES_DSN not set; skipping DB integration test")
	}
	ctx := context.Background()
	pool, err := Open(ctx, dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer pool.Close()
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if err := Reset(ctx, pool); err != nil {
		t.Fatalf("reset: %v", err)
	}
}
