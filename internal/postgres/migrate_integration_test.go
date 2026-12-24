//go:build integration

package postgres

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pressly/goose/v3/lock"

	"github.com/innoglobe/xmapi/internal/testenv"
)

func TestMigrate(t *testing.T) {
	t.Parallel()
	cfg := server.NewEmptyDatabase(t)
	var logs strings.Builder
	logger := slog.New(slog.NewTextHandler(&logs, nil))

	for _, want := range []string{"applied=1", "applied=0"} {
		logs.Reset()
		if err := Migrate(t.Context(), cfg, logger); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(logs.String(), want) {
			t.Errorf("log = %q, want it to contain %q", &logs, want)
		}
	}
	conn := testenv.Connect(t, cfg)
	testenv.Exec(t, conn, "SELECT id FROM companies")
	testenv.Exec(t, conn, "SELECT id FROM outbox")
}

// Several instances may start their migration at the same time.
func TestMigrateConcurrently(t *testing.T) {
	t.Parallel()
	cfg := server.NewEmptyDatabase(t)
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			if err := Migrate(t.Context(), cfg, slog.New(slog.DiscardHandler)); err != nil {
				t.Errorf("Migrate = %v", err)
			}
		})
	}
	wg.Wait()
	if n := testenv.QueryInt(t, testenv.Connect(t, cfg), "SELECT count(*) FROM goose_db_version WHERE version_id = 1"); n != 1 {
		t.Errorf("the migration was recorded %d times, want 1", n)
	}
}

func TestMigrateWaitsForTheLock(t *testing.T) {
	t.Parallel()
	cfg := server.NewEmptyDatabase(t)
	other := testenv.Connect(t, cfg)
	testenv.Exec(t, other, "SELECT pg_advisory_lock($1)", lock.DefaultLockID)

	ctx, cancel := context.WithTimeout(t.Context(), shortWait)
	defer cancel()
	if err := Migrate(ctx, cfg, slog.New(slog.DiscardHandler)); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Migrate while another one runs = %v, want it to wait", err)
	}
	if n := testenv.QueryInt(t, other, "SELECT count(*) FROM pg_tables WHERE tablename = 'companies'"); n != 0 {
		t.Error("the migration ran without the lock")
	}

	testenv.Exec(t, other, "SELECT pg_advisory_unlock($1)", lock.DefaultLockID)
	if err := Migrate(t.Context(), cfg, slog.New(slog.DiscardHandler)); err != nil {
		t.Errorf("Migrate = %v", err)
	}
}

// The table repeats the rules of the domain, in case something else writes to it.
func TestCompaniesTableRejectsInvalidRows(t *testing.T) {
	t.Parallel()
	conn := testenv.Connect(t, server.NewDatabase(t))
	insert := func(column, value string) error {
		values := map[string]string{
			"id": "gen_random_uuid()", "name": "'Acme'", "name_key": "gen_random_uuid()::text", "description": "NULL",
			"employees": "0", "registered": "true", "type": "'NonProfit'", "version": "1",
			"created_at": "now()", "updated_at": "now()",
		}
		if column != "" {
			values[column] = value
		}
		var columns, exprs []string
		for c, v := range values {
			columns, exprs = append(columns, c), append(exprs, v)
		}
		_, err := conn.Exec(t.Context(),
			"INSERT INTO companies ("+strings.Join(columns, ", ")+") VALUES ("+strings.Join(exprs, ", ")+")")
		return err
	}

	if err := insert("", ""); err != nil {
		t.Fatalf("valid row: %v", err)
	}
	if err := insert("name", "repeat('ω', 15)"); err != nil {
		t.Errorf("15 characters in 30 bytes: %v", err)
	}
	const notNull, check = "23502", "23514"
	for _, tt := range []struct{ column, value, code string }{
		{"name", "''", check},
		{"name", "repeat('a', 16)", check},
		{"description", "''", check},
		{"description", "repeat('a', 3001)", check},
		{"employees", "-1", check},
		{"type", "'GmbH'", check},
		{"version", "0", check},
		{"name", "NULL", notNull},
		{"name_key", "NULL", notNull},
		{"employees", "NULL", notNull},
		{"registered", "NULL", notNull},
		{"type", "NULL", notNull},
		{"version", "NULL", notNull},
		{"created_at", "NULL", notNull},
		{"updated_at", "NULL", notNull},
	} {
		err := insert(tt.column, tt.value)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != tt.code {
			t.Errorf("%s = %s: error = %v, want code %s", tt.column, tt.value, err, tt.code)
		}
	}
}
