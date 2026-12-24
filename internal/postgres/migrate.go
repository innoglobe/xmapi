package postgres

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"github.com/innoglobe/xmapi/internal/config"
	"github.com/innoglobe/xmapi/migrations"
)

// Migrate applies all migrations that the database does not have yet. It is
// safe to run several at the same time: one works and the others wait for it.
func Migrate(ctx context.Context, cfg config.Database, logger *slog.Logger) error {
	connConfig, err := pgx.ParseConfig(connString(cfg))
	if err != nil {
		return fmt.Errorf("reading database settings: %w", err)
	}
	db := stdlib.OpenDB(*connConfig)
	defer db.Close()

	// Try to get the lock every second, for at most 5 minutes.
	locker, err := lock.NewPostgresSessionLocker(lock.WithLockTimeout(1, 300))
	if err != nil {
		return fmt.Errorf("creating migration lock: %w", err)
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, db, migrations.FS, goose.WithSessionLocker(locker))
	if err != nil {
		return fmt.Errorf("reading migrations: %w", err)
	}
	applied, err := provider.Up(ctx)
	if err != nil {
		return fmt.Errorf("applying migrations: %w", err)
	}
	for _, m := range applied {
		logger.InfoContext(ctx, "applied migration", slog.String("file", m.Source.Path))
	}
	logger.InfoContext(ctx, "database is up to date", slog.Int("applied", len(applied)))
	return nil
}
