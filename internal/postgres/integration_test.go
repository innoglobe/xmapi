//go:build integration

package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"os"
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

// server is the PostgreSQL server that all tests of this package share.
var server config.Database //nolint:gochecknoglobals // TestMain has no other way to pass it on

func TestMain(m *testing.M) {
	os.Exit(runWithServer(m))
}

func runWithServer(m *testing.M) int {
	ctx := context.Background()
	container, err := postgres.Run(ctx, "postgres:19",
		postgres.BasicWaitStrategies(),
		// Tests run in parallel, and each has its own pool.
		testcontainers.WithCmdArgs("-c", "max_connections=500"),
		// Memory is faster than a disk, and nothing has to survive.
		testcontainers.WithTmpfs(map[string]string{"/var/lib/postgresql": "rw"}),
	)
	defer func() { _ = testcontainers.TerminateContainer(container) }()
	if err == nil {
		server, err = serverConfig(ctx, container)
	}
	if err == nil {
		err = createMigratedDB(ctx)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "starting PostgreSQL:", err)
		return 1
	}
	return m.Run()
}

func serverConfig(ctx context.Context, c *postgres.PostgresContainer) (config.Database, error) {
	connString, err := c.ConnectionString(ctx)
	if err != nil {
		return config.Database{}, err
	}
	u, err := url.Parse(connString)
	if err != nil {
		return config.Database{}, err
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		return config.Database{}, err
	}
	password, _ := u.User.Password()
	return config.Database{
		Host:                     u.Hostname(),
		Port:                     port,
		Name:                     strings.TrimPrefix(u.Path, "/"),
		User:                     u.User.Username(),
		Password:                 password,
		SSLMode:                  "disable",
		MaxConns:                 20,
		AcquireTimeout:           5 * time.Second, // the shared test server can be slow
		LockTimeout:              5 * time.Second,
		StatementTimeout:         5 * time.Second,
		IdleInTransactionTimeout: 10 * time.Second,
	}, nil
}

func createMigratedDB(ctx context.Context) error {
	conn, err := pgx.Connect(ctx, connString(server))
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+migratedDB); err != nil {
		return err
	}
	cfg := server
	cfg.Name = migratedDB
	return Migrate(ctx, cfg, slog.New(slog.DiscardHandler))
}

// newDatabase gives a test its own database, copied from another one. Copying
// takes about 15 ms, so tests do not have to share data or run one by one.
func newDatabase(t *testing.T, template string) config.Database {
	t.Helper()
	cfg := server
	cfg.Name = "test_" + strings.ReplaceAll(uuid.NewV7().String(), "-", "")
	execute(t, connect(t, server), "CREATE DATABASE "+cfg.Name+" TEMPLATE "+template)
	t.Cleanup(func() { dropDatabase(t, cfg.Name) })
	return cfg
}

// dropDatabase frees the memory of a database, because the server keeps its
// files there.
func dropDatabase(t *testing.T, name string) {
	t.Helper()
	ctx := context.Background() //nolint:usetesting // t.Context has ended here
	conn, err := pgx.Connect(ctx, connString(server))
	if err != nil {
		t.Error(err)
		return
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
		t.Error(err)
	}
}

// connect opens a connection next to those of the code under test.
func connect(t *testing.T, cfg config.Database) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), connString(cfg))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) }) //nolint:usetesting // t.Context has ended here
	return conn
}

func execute(t *testing.T, conn *pgx.Conn, sql string, args ...any) {
	t.Helper()
	if _, err := conn.Exec(t.Context(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func queryInt(t *testing.T, conn *pgx.Conn, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := conn.QueryRow(t.Context(), sql, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return n
}
