package postgres

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/metric"
	noopmetric "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/trace"
	nooptrace "go.opentelemetry.io/otel/trace/noop"

	"github.com/innoglobe/xmapi/internal/company"
	"github.com/innoglobe/xmapi/internal/config"
)

// unreachable is a database that nobody runs.
func unreachable() config.Database {
	return config.Database{
		Host: "127.0.0.1", Port: 1, Name: "xmapi", User: "xmapi", SSLMode: "disable",
		MaxConns: 7, AcquireTimeout: time.Second,
		LockTimeout: time.Second, StatementTimeout: time.Second, IdleInTransactionTimeout: time.Second,
	}
}

func newPool(t *testing.T, cfg config.Database, tp trace.TracerProvider, mp metric.MeterProvider) *pgxpool.Pool {
	t.Helper()
	pool, err := NewPool(t.Context(), cfg, tp, mp)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closePool(t, pool) })
	return pool
}

// closePool fails the test if a connection was not given back, because Close
// waits for all of them.
func closePool(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	closed := make(chan struct{})
	go func() {
		pool.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Error("a connection was never released")
	}
}

const testTopic = "test.companies"

func newStore(t *testing.T, cfg config.Database) *Store {
	t.Helper()
	pool := newPool(t, cfg, nooptrace.NewTracerProvider(), noopmetric.NewMeterProvider())
	return NewStore(pool, cfg, testTopic, propagation.TraceContext{})
}

func TestStoreWithoutDatabase(t *testing.T) {
	t.Parallel()
	s := newStore(t, unreachable())
	if _, err := s.Get(t.Context(), uuid.NewV7()); !errors.Is(err, company.ErrUnavailable) {
		t.Errorf("Get = %v, want ErrUnavailable", err)
	}
	if err := s.Create(t.Context(), company.Company{}, company.Event{}); !errors.Is(err, company.ErrUnavailable) {
		t.Errorf("Create = %v, want ErrUnavailable", err)
	}
}

// Without this limit, connecting to a machine that does not answer takes minutes.
func TestConnectTimeout(t *testing.T) {
	t.Parallel()
	cfg, err := pgx.ParseConfig(connString(unreachable()))
	if err != nil || cfg.ConnectTimeout != 5*time.Second {
		t.Errorf("ConnectTimeout = %v, %v; want 5s", cfg.ConnectTimeout, err)
	}
}

func TestNewPoolRejectsBadSettings(t *testing.T) {
	t.Parallel()
	cfg := unreachable()
	cfg.SSLMode, cfg.SSLRootCert, cfg.Password = "verify-full", "none.pem", "hunter2"
	_, err := NewPool(t.Context(), cfg, nooptrace.NewTracerProvider(), noopmetric.NewMeterProvider())
	if err == nil || !strings.Contains(err.Error(), "none.pem") {
		t.Errorf("NewPool = %v, want an error about the missing CA file", err)
	} else if strings.Contains(err.Error(), "hunter2") {
		t.Errorf("the error contains the password: %v", err)
	}
}

func TestPoolMetrics(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	newPool(t, unreachable(), nooptrace.NewTracerProvider(), sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))

	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			names = append(names, m.Name)
		}
	}
	for _, want := range []string{"pgxpool.acquired_connections", "pgxpool.max_connections"} {
		if !slices.Contains(names, want) {
			t.Errorf("metrics = %v, want %s among them", names, want)
		}
	}
}
