// Package testdb gives tests a migrated Postgres connection pool.
package testdb

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/awaingold/tempo/internal/store"
)

const envVar = "TEMPO_TEST_DATABASE_URL"

// New returns a pool connected to the test database with all migrations applied.
//
// Tests never truncate tables. Each test uses its own unique run IDs, so tests
// can't interfere with each other and can run in parallel.
//
// If the env var is unset the test is skipped locally, but FAILS when CI=true,
// so a misconfigured CI pipeline can't silently pass with zero tests run.
func New(t testing.TB) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv(envVar)
	if url == "" {
		if os.Getenv("CI") != "" {
			t.Fatalf("%s must be set in CI", envVar)
		}
		t.Skipf("%s not set; skipping Postgres-backed test (see README)", envVar)
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("connect to test database: %v", err)
	}
	t.Cleanup(pool.Close)

	if err := store.Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return pool
}
