//go:build integration

package outbox_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/twmb/franz-go/pkg/kgo"
	noopmetric "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	nooptrace "go.opentelemetry.io/otel/trace/noop"

	"github.com/innoglobe/xmapi/internal/company"
	"github.com/innoglobe/xmapi/internal/config"
	"github.com/innoglobe/xmapi/internal/kafka"
	"github.com/innoglobe/xmapi/internal/outbox"
	"github.com/innoglobe/xmapi/internal/postgres"
	"github.com/innoglobe/xmapi/internal/testenv"
)

const companyTopic = "xm.companies.v1"

// All tests of this package share these servers.
var (
	database *testenv.Postgres //nolint:gochecknoglobals // TestMain has no other way to pass it on
	broker   *testenv.Kafka    //nolint:gochecknoglobals // see above
)

func TestMain(m *testing.M) {
	os.Exit(runWithServers(m))
}

func runWithServers(m *testing.M) int {
	ctx := context.Background()
	var databaseErr, brokerErr error
	var starting sync.WaitGroup
	starting.Go(func() {
		database, databaseErr = testenv.StartPostgres(ctx, func(ctx context.Context, cfg config.Database) error {
			return postgres.Migrate(ctx, cfg, slog.New(slog.DiscardHandler))
		})
	})
	starting.Go(func() {
		if broker, brokerErr = testenv.StartKafka(ctx); brokerErr == nil {
			brokerErr = broker.CreateTopic(ctx, companyTopic)
		}
	})
	starting.Wait()
	if database != nil {
		defer database.Stop()
	}
	if broker != nil {
		defer broker.Stop()
	}
	if err := errors.Join(databaseErr, brokerErr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return m.Run()
}

func newService(t *testing.T, cfg config.Database, tp trace.TracerProvider) *company.Service {
	t.Helper()
	pool, err := postgres.NewPool(t.Context(), cfg, tp, noopmetric.NewMeterProvider())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	store := postgres.NewStore(pool, cfg.AcquireTimeout, propagation.TraceContext{})
	return company.NewService(store, time.Now, uuid.NewV7)
}

// startRelay runs a relay between the database and the broker. The returned
// function stops it; the end of the test does so too.
func startRelay(t *testing.T, cfg config.Database, tp trace.TracerProvider) (stop func()) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(t.Output(), nil))
	publisher, err := kafka.NewPublisher(config.Kafka{Brokers: broker.Addr, ProduceTimeout: 5 * time.Second},
		tp, propagation.TraceContext{}, logger)
	if err != nil {
		t.Fatal(err)
	}
	relay, err := outbox.NewRelay(
		config.Relay{BatchSize: 10, PollInterval: 20 * time.Millisecond, Retention: time.Hour}, 5*time.Second,
		func(ctx context.Context) (outbox.Session, error) { return postgres.OpenOutboxSession(ctx, cfg) },
		publisher, noopmetric.NewMeterProvider(), logger,
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background()) //nolint:usetesting // it must outlive t.Context
	var running sync.WaitGroup
	running.Go(func() { relay.Run(ctx) })
	stop = sync.OnceFunc(func() {
		cancel()
		running.Wait()
		publisher.Close()
	})
	t.Cleanup(stop)
	return stop
}

func some[T any](v T) company.Optional[T] { return company.Optional[T]{Set: true, Value: v} }

func createCompany(ctx context.Context, t *testing.T, s *company.Service, name string) company.Company {
	t.Helper()
	c, err := s.Create(ctx, company.CreateCommand{
		Name: some(name), Employees: some[int64](1), Registered: some(true), Type: some("NonProfit"),
		Actor: "tester",
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func header(r *kgo.Record, key string) string {
	for _, h := range r.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

// The whole way from a change to a consumer: a company is created, changed and
// deleted, each by its own request.
func TestEventsReachKafka(t *testing.T) {
	t.Parallel()
	cfg := database.NewDatabase(t)
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	service := newService(t, cfg, tp)
	var requests []trace.SpanContext
	request := func(do func(ctx context.Context)) {
		ctx, span := tp.Tracer("test").Start(t.Context(), "request")
		do(ctx)
		span.End()
		requests = append(requests, span.SpanContext())
	}
	var id uuid.UUID
	request(func(ctx context.Context) { id = createCompany(ctx, t, service, "Acme").ID })
	request(func(ctx context.Context) {
		_, err := service.Patch(ctx, company.PatchCommand{ID: id, Employees: some[int64](2)})
		if err != nil {
			t.Error(err)
		}
	})
	request(func(ctx context.Context) {
		if err := service.Delete(ctx, company.DeleteCommand{ID: id}); err != nil {
			t.Error(err)
		}
	})

	stop := startRelay(t, cfg, tp)
	records := broker.Read(t, companyTopic, 3, id.String())
	stop()

	var published []sdktrace.ReadOnlySpan
	for _, span := range recorder.Ended() {
		if span.Name() == companyTopic+" publish" {
			published = append(published, span)
		}
	}
	if len(published) != 3 {
		t.Fatalf("got %d publish spans, want 3", len(published))
	}
	var types []string
	for i, r := range records {
		var event struct {
			Type    string `json:"type"`
			Subject string `json:"subject"`
			Data    struct {
				Version int `json:"version"`
			} `json:"data"`
		}
		if err := json.Unmarshal(r.Value, &event); err != nil {
			t.Fatal(err)
		}
		types = append(types, event.Type)
		if event.Data.Version != i+1 || event.Subject != id.String() || r.Partition != records[0].Partition {
			t.Errorf("record %d: version %d of %s in partition %d; want version %d of %s, all in one partition",
				i, event.Data.Version, event.Subject, r.Partition, i+1, id)
		}
		if got := header(r, "content-type"); got != "application/cloudevents+json" {
			t.Errorf("record %d: content-type = %q", i, got)
		}

		// One trace from the request to the consumer.
		span := published[i]
		if span.Parent().SpanID() != requests[i].SpanID() || span.Parent().TraceID() != requests[i].TraceID() {
			t.Errorf("record %d: the parent of the publish span is %v, want the request %v", i, span.Parent(), requests[i])
		}
		want := "00-" + requests[i].TraceID().String() + "-" + span.SpanContext().SpanID().String() + "-01"
		if got := header(r, "traceparent"); got != want {
			t.Errorf("record %d: traceparent = %q, want %q", i, got, want)
		}
	}
	want := []string{"com.xm.company.created", "com.xm.company.updated", "com.xm.company.deleted"}
	if !slices.Equal(types, want) {
		t.Errorf("types = %v, want %v", types, want)
	}
	pending := testenv.QueryInt(t, testenv.Connect(t, cfg), "SELECT count(*) FROM outbox WHERE published_at IS NULL")
	if pending != 0 {
		t.Errorf("%d events are still pending", pending)
	}
}

// Many companies change at the same time while the relay is running.
func TestOrderPerCompany(t *testing.T) {
	t.Parallel()
	cfg := database.NewDatabase(t)
	tp := nooptrace.NewTracerProvider()
	service := newService(t, cfg, tp)
	startRelay(t, cfg, tp)

	const companies, changes = 8, 10
	ids := make([]string, companies)
	var writers sync.WaitGroup
	for i := range companies {
		writers.Go(func() {
			c := createCompany(t.Context(), t, service, fmt.Sprintf("Company %d", i))
			ids[i] = c.ID.String()
			for n := range changes {
				_, err := service.Patch(t.Context(), company.PatchCommand{ID: c.ID, Employees: some(int64(n + 2))})
				if err != nil {
					t.Error(err)
				}
			}
		})
	}
	writers.Wait()
	expectVersions(t, broker.Read(t, companyTopic, companies*(changes+1), ids...), companies, changes+1)
}

// expectVersions applies the rule for consumers: a version that is not newer
// than the last one of that company is a duplicate. What is left must be 1, 2,
// 3 and so on, up to last, for every company.
func expectVersions(t *testing.T, records []*kgo.Record, companies, last int) {
	t.Helper()
	seen := make(map[string]int)
	for _, r := range records {
		var event struct {
			Data struct {
				Version int `json:"version"`
			} `json:"data"`
		}
		if err := json.Unmarshal(r.Value, &event); err != nil {
			t.Fatal(err)
		}
		key, version := string(r.Key), event.Data.Version
		if version > seen[key]+1 {
			t.Errorf("company %s: version %d arrived after %d", key, version, seen[key])
		}
		seen[key] = max(seen[key], version)
	}
	if len(seen) != companies {
		t.Errorf("got events of %d companies, want %d", len(seen), companies)
	}
	for key, version := range seen {
		if version != last {
			t.Errorf("company %s: last version = %d, want %d", key, version, last)
		}
	}
}
