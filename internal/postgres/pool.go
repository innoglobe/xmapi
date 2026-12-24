package postgres

import (
	"context"
	"fmt"
	"maps"
	"strconv"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/innoglobe/xmapi/internal/config"
)

// NewPool creates the connection pool of the service. It does not connect yet,
// so it succeeds even if the database is down. The caller must close the pool.
func NewPool(
	ctx context.Context, cfg config.Database, tp trace.TracerProvider, mp metric.MeterProvider,
) (*pgxpool.Pool, error) {
	poolConfig, err := pgxpool.ParseConfig(connString(cfg))
	if err != nil {
		return nil, fmt.Errorf("reading database settings: %w", err)
	}
	poolConfig.MaxConns = cfg.MaxConns
	maps.Copy(poolConfig.ConnConfig.RuntimeParams, map[string]string{
		"lock_timeout":                        milliseconds(cfg.LockTimeout),
		"statement_timeout":                   milliseconds(cfg.StatementTimeout),
		"idle_in_transaction_session_timeout": milliseconds(cfg.IdleInTransactionTimeout),
	})
	// The tracer records the SQL text but not the values, which are user data.
	poolConfig.ConnConfig.Tracer = otelpgx.NewTracer(
		otelpgx.WithTracerProvider(tp), otelpgx.WithMeterProvider(mp),
	)

	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, fmt.Errorf("creating connection pool: %w", err)
	}
	if err := otelpgx.RecordStats(pool, otelpgx.WithStatsMeterProvider(mp)); err != nil {
		pool.Close()
		return nil, fmt.Errorf("registering pool metrics: %w", err)
	}
	return pool, nil
}

// milliseconds formats a time limit the way PostgreSQL reads it.
func milliseconds(d time.Duration) string { return strconv.FormatInt(d.Milliseconds(), 10) }
