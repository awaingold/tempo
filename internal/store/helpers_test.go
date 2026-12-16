package store_test

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/awaingold/tempo/internal/testdb"
)

func newPool(t *testing.T) *pgxpool.Pool { return testdb.New(t) }
