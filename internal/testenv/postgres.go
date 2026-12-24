//go:build integration

// Package testenv starts the real dependencies of the integration tests in
// containers. The tests of one package share them.
package testenv

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/innoglobe/xmapi/internal/config"
)

const (
	emptyDB    = "template1" // what PostgreSQL copies by default
	migratedDB = "migrated"
)

// Postgres is a PostgreSQL server for the tests of one package.
type Postgres struct {
	container *postgres.PostgresContainer
	config    config.Database
}

// StartPostgres starts a server. It calls migrate once, for the database that
// NewDatabase copies. The caller must stop the server.
func StartPostgres(ctx context.Context, migrate func(context.Context, config.Database) error) (*Postgres, error) {
	container, err := postgres.Run(ctx, "postgres:19",
		postgres.BasicWaitStrategies(),
		// Tests run in parallel, and each has its own pool.
		testcontainers.WithCmdArgs("-c", "max_connections=500"),
		// Memory is faster than a disk, and nothing has to survive.
		testcontainers.WithTmpfs(map[string]string{"/var/lib/postgresql": "rw"}),
	)
	p := &Postgres{container: container}
	if err == nil {
		err = p.prepare(ctx, migrate)
	}
	if err != nil {
		p.Stop()
		return nil, fmt.Errorf("starting PostgreSQL: %w", err)
	}
	return p, nil
}

// Stop removes the server and everything in it.
func (p *Postgres) Stop() { _ = testcontainers.TerminateContainer(p.container) }

func (p *Postgres) prepare(ctx context.Context, migrate func(context.Context, config.Database) error) error {
	connString, err := p.container.ConnectionString(ctx)
	if err != nil {
		return err
	}
	c, err := pgx.ParseConfig(connString)
	if err != nil {
		return err
	}
	p.config = config.Database{
		Host:                     c.Host,
		Port:                     int(c.Port),
		Name:                     c.Database,
		User:                     c.User,
		Password:                 c.Password,
		SSLMode:                  "disable",
		MaxConns:                 20,
		AcquireTimeout:           5 * time.Second, // the shared test server can be slow
		LockTimeout:              5 * time.Second,
		StatementTimeout:         5 * time.Second,
		IdleInTransactionTimeout: 10 * time.Second,
	}
	conn, err := pgx.Connect(ctx, connString)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+migratedDB); err != nil {
		return err
	}
	cfg := p.config
	cfg.Name = migratedDB
	return migrate(ctx, cfg)
}

// NewDatabase gives a test its own database with all migrations. Copying one
// takes about 15 ms, so tests do not have to share data or run one by one.
func (p *Postgres) NewDatabase(t *testing.T) config.Database {
	t.Helper()
	return p.copyDatabase(t, migratedDB)
}

// NewEmptyDatabase gives a test its own database without any tables.
func (p *Postgres) NewEmptyDatabase(t *testing.T) config.Database {
	t.Helper()
	return p.copyDatabase(t, emptyDB)
}

func (p *Postgres) copyDatabase(t *testing.T, template string) config.Database {
	t.Helper()
	cfg := p.config
	cfg.Name = "test_" + strings.ReplaceAll(uuid.NewV7().String(), "-", "")
	Exec(t, Connect(t, p.config), "CREATE DATABASE "+cfg.Name+" TEMPLATE "+template)
	t.Cleanup(func() { p.dropDatabase(t, cfg.Name) })
	return cfg
}

// dropDatabase frees the memory of a database, because the server keeps its
// files there.
func (p *Postgres) dropDatabase(t *testing.T, name string) {
	t.Helper()
	ctx := context.Background() //nolint:usetesting // t.Context has ended here
	conn, err := pgx.Connect(ctx, connString(p.config))
	if err != nil {
		t.Error(err)
		return
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
		t.Error(err)
	}
}

func connString(cfg config.Database) string {
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(cfg.User, cfg.Password),
		Host:     net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)),
		Path:     "/" + cfg.Name,
		RawQuery: "sslmode=" + cfg.SSLMode,
	}
	return u.String()
}

// Connect opens a connection next to those of the code under test.
func Connect(t *testing.T, cfg config.Database) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), connString(cfg))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) }) //nolint:usetesting // t.Context has ended here
	return conn
}

// Exec runs a statement that must succeed.
func Exec(t *testing.T, conn *pgx.Conn, sql string, args ...any) {
	t.Helper()
	if _, err := conn.Exec(t.Context(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// QueryInt runs a query that returns one number.
func QueryInt(t *testing.T, conn *pgx.Conn, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := conn.QueryRow(t.Context(), sql, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return n
}
