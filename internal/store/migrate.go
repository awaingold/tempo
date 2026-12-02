package store

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Migrations are plain .sql files compiled into the binary, so the server is a
// single artifact with no "remember to run the SQL scripts" deployment step.
//
//go:embed migrations/*.sql
var migrationFS embed.FS

// Arbitrary constant. Any two processes that migrate the same database must
// use the same number so the advisory lock actually excludes one another.
const migrationLockID = 7_281_994

// Migrate applies every not-yet-applied migration, in filename order.
// It is safe to call concurrently from several processes (e.g. several server
// replicas booting at once): a Postgres advisory lock serializes them.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	// Advisory locks belong to a *connection*, so pin one for the whole run.
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("migrate: acquire connection: %w", err)
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrationLockID); err != nil {
		return fmt.Errorf("migrate: take lock: %w", err)
	}
	// Use a fresh context for the unlock so a cancelled ctx can't leave the lock held.
	defer conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, migrationLockID)

	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version    text        PRIMARY KEY,
		applied_at timestamptz NOT NULL DEFAULT now()
	)`); err != nil {
		return fmt.Errorf("migrate: create schema_migrations: %w", err)
	}

	entries, err := fs.ReadDir(migrationFS, "migrations") // returned sorted by filename
	if err != nil {
		return fmt.Errorf("migrate: read embedded migrations: %w", err)
	}

	for _, entry := range entries {
		version := strings.TrimSuffix(entry.Name(), ".sql")

		var applied bool
		if err := conn.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)`, version,
		).Scan(&applied); err != nil {
			return fmt.Errorf("migrate: check %s: %w", version, err)
		}
		if applied {
			continue
		}

		sqlText, err := migrationFS.ReadFile("migrations/" + entry.Name())
		if err != nil {
			return fmt.Errorf("migrate: read %s: %w", version, err)
		}

		// Each migration runs in its own transaction together with its bookkeeping
		// row: it either fully applies and is recorded, or does neither.
		tx, err := conn.Begin(ctx)
		if err != nil {
			return fmt.Errorf("migrate: begin %s: %w", version, err)
		}
		if _, err := tx.Exec(ctx, string(sqlText)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("migrate: apply %s: %w", version, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, version); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("migrate: record %s: %w", version, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("migrate: commit %s: %w", version, err)
		}
	}
	return nil
}
