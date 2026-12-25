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
	"strconv"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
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

const (
	companyTopic = "xm.companies.v1"
	stopTimeout  = 2 * time.Second
)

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
	store := postgres.NewStore(pool, cfg, companyTopic, propagation.TraceContext{})
	return company.NewService(store, time.Now, uuid.NewV7)
}

func newPublisher(t *testing.T, tp trace.TracerProvider) *kafka.Publisher {
	t.Helper()
	p, err := kafka.NewPublisher(config.Kafka{Brokers: []string{broker.Addr}, ProduceTimeout: 5 * time.Second},
		tp, propagation.TraceContext{}, slog.New(slog.NewTextHandler(t.Output(), nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

type connectFunc func(context.Context) (outbox.Session, error)

func connectTo(cfg config.Database) connectFunc {
	return func(ctx context.Context) (outbox.Session, error) { return postgres.OpenOutboxSession(ctx, cfg) }
}

// startRelay runs a relay. The returned function stops it; the end of the test
// does so too.
func startRelay(t *testing.T, connect connectFunc, publisher outbox.Publisher) (stop func()) {
	t.Helper()
	relay, err := outbox.NewRelay(
		config.Relay{BatchSize: 10, PollInterval: 20 * time.Millisecond, Retention: time.Hour}, stopTimeout,
		connect, publisher, noopmetric.NewMeterProvider(), slog.New(slog.NewTextHandler(t.Output(), nil)),
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	var running sync.WaitGroup
	running.Go(func() { relay.Run(ctx) })
	stop = func() {
		cancel()
		running.Wait()
	}
	t.Cleanup(stop)
	return stop
}

// watchedPublisher tells the test when a batch has failed.
type watchedPublisher struct {
	outbox.Publisher
	failed chan struct{} // needs a buffer of 1
}

func (p watchedPublisher) Publish(ctx context.Context, msgs []outbox.Message) []error {
	errs := p.Publisher.Publish(ctx, msgs)
	if slices.ContainsFunc(errs, func(err error) bool { return err != nil }) {
		select {
		case p.failed <- struct{}{}:
		default:
		}
	}
	return errs
}

func receive(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(30 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func some[T any](v T) company.Optional[T] { return company.Optional[T]{Set: true, Value: v} }

func createCompany(ctx context.Context, t *testing.T, s *company.Service, name string) uuid.UUID {
	t.Helper()
	c, err := s.Create(ctx, company.CreateCommand{
		Name: some(name), Employees: some[int64](1), Registered: some(true), Type: some("NonProfit"),
		Actor: "tester",
	})
	if err != nil {
		t.Fatal(err)
	}
	return c.ID
}

func createCompanies(t *testing.T, s *company.Service, n int) []uuid.UUID {
	t.Helper()
	ids := make([]uuid.UUID, n)
	for i := range ids {
		ids[i] = createCompany(t.Context(), t, s, fmt.Sprintf("Company %d", i))
	}
	return ids
}

// change creates the versions from first to last of all companies at the same
// time.
func change(t *testing.T, s *company.Service, ids []uuid.UUID, first, last int) {
	t.Helper()
	var writers sync.WaitGroup
	for _, id := range ids {
		writers.Go(func() {
			for version := first; version <= last; version++ {
				// The number only has to be different every time.
				_, err := s.Patch(t.Context(), company.PatchCommand{ID: id, Employees: some(int64(version))})
				if err != nil {
					t.Error(err)
				}
			}
		})
	}
	writers.Wait()
}

// readKey returns the first n records with this key.
func readKey(t *testing.T, topic, key string, n int) []*kgo.Record {
	t.Helper()
	var records []*kgo.Record
	broker.Read(t, topic, func(r *kgo.Record) bool {
		if string(r.Key) == key {
			records = append(records, r)
		}
		return len(records) == n
	})
	return records
}

// event is what the tests read of an event.
type event struct {
	Type    string `json:"type"`
	Subject string `json:"subject"`
	Data    struct {
		Version int `json:"version"`
	} `json:"data"`
}

func decode(t *testing.T, r *kgo.Record) event {
	t.Helper()
	var e event
	if err := json.Unmarshal(r.Value, &e); err != nil {
		t.Fatal(err)
	}
	return e
}

// expectVersions reads like a consumer: a version that is not newer than the
// last one of that company is a duplicate and is skipped. What is left must be
// 1, 2, 3 and so on, up to last, for every company.
func expectVersions(t *testing.T, ids []uuid.UUID, last int) (duplicates int) {
	t.Helper()
	seen := make(map[string]int, len(ids))
	for _, id := range ids {
		seen[id.String()] = 0
	}
	complete := 0
	broker.Read(t, companyTopic, func(r *kgo.Record) bool {
		key := string(r.Key)
		previous, ok := seen[key]
		if !ok {
			return false // from another test
		}
		version := decode(t, r).Data.Version
		if version <= previous {
			duplicates++
			return false
		}
		if version != previous+1 {
			t.Errorf("company %s: version %d arrived after %d", key, version, previous)
		}
		seen[key] = version
		if version == last {
			complete++
		}
		return complete == len(ids)
	})
	return duplicates
}

func countPending(t *testing.T, cfg config.Database) int {
	t.Helper()
	return testenv.QueryInt(t, testenv.Connect(t, cfg), "SELECT count(*) FROM outbox WHERE published_at IS NULL")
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
	request(func(ctx context.Context) { id = createCompany(ctx, t, service, "Acme") })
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

	stop := startRelay(t, connectTo(cfg), newPublisher(t, tp))
	records := readKey(t, companyTopic, id.String(), 3)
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
		event := decode(t, r)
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
	if n := countPending(t, cfg); n != 0 {
		t.Errorf("%d events are still pending", n)
	}
}

// Many companies change at the same time while the relay is running.
func TestOrderPerCompany(t *testing.T) {
	t.Parallel()
	cfg, tp := database.NewDatabase(t), nooptrace.NewTracerProvider()
	service := newService(t, cfg, tp)
	stop := startRelay(t, connectTo(cfg), newPublisher(t, tp))

	ids := createCompanies(t, service, 8)
	change(t, service, ids, 2, 11)
	expectVersions(t, ids, 11)
	stop()
	if n := countPending(t, cfg); n != 0 {
		t.Errorf("%d events are still pending", n)
	}
}

const insertEvent = "INSERT INTO outbox (event_id, topic, msg_key, payload) VALUES (uuidv7(), $1, $2, '{}')"

// The database gives out the ids before the commit, so a lower id can appear
// after a higher one was published.
func TestLateCommit(t *testing.T) {
	t.Parallel()
	cfg := database.NewDatabase(t)
	slow, fast := testenv.Connect(t, cfg), testenv.Connect(t, cfg)
	first, second := uuid.NewV7().String(), uuid.NewV7().String()
	startRelay(t, connectTo(cfg), newPublisher(t, nooptrace.NewTracerProvider()))

	testenv.Exec(t, slow, "BEGIN")
	testenv.Exec(t, slow, insertEvent, companyTopic, first)
	testenv.Exec(t, fast, insertEvent, companyTopic, second)
	readKey(t, companyTopic, second, 1)
	testenv.Exec(t, slow, "COMMIT")
	readKey(t, companyTopic, first, 1)
}

// Kafka is killed while events are on their way, and stays away for a while.
func TestKafkaRestarts(t *testing.T) { //nolint:paralleltest // the other tests need the broker
	cfg, tp := database.NewDatabase(t), nooptrace.NewTracerProvider()
	service := newService(t, cfg, tp)
	publisher := watchedPublisher{newPublisher(t, tp), make(chan struct{}, 1)}
	stop := startRelay(t, connectTo(cfg), publisher)

	ids := createCompanies(t, service, 4)
	readKey(t, companyTopic, ids[0].String(), 1) // the relay is sending
	change(t, service, ids, 2, 20)
	broker.Restart(t, func() {
		change(t, service, ids, 21, 25) // companies can change without Kafka
		receive(t, publisher.failed, "the relay to notice that Kafka is gone")
		if countPending(t, cfg) == 0 {
			t.Error("nothing is pending although Kafka is gone")
		}
	})
	change(t, service, ids, 26, 30)
	expectVersions(t, ids, 30)
	stop()
	if n := countPending(t, cfg); n != 0 {
		t.Errorf("%d events are still pending", n)
	}
}

// Kafka takes connections but does not answer. The Kafka client can then wait
// much longer than its time limit, but a stop must not.
func TestStopWhileKafkaHangs(t *testing.T) { //nolint:paralleltest // the other tests need the broker
	cfg, key := database.NewDatabase(t), uuid.NewV7().String()
	conn := testenv.Connect(t, cfg)
	publisher := watchedPublisher{newPublisher(t, nooptrace.NewTracerProvider()), make(chan struct{}, 1)}
	stop := startRelay(t, connectTo(cfg), publisher)
	testenv.Exec(t, conn, insertEvent, companyTopic, key)
	readKey(t, companyTopic, key, 1)

	broker.Hang(func() {
		testenv.Exec(t, conn, insertEvent, companyTopic, key)
		receive(t, publisher.failed, "the first failure")
		time.Sleep(200 * time.Millisecond) // the next try has begun
		start := time.Now()
		stop()
		if took := time.Since(start); took > stopTimeout+time.Second {
			t.Errorf("the relay stopped after %v, want at most %v", took, stopTimeout)
		}
	})
	if n := countPending(t, cfg); n != 1 {
		t.Errorf("%d events are pending, want 1", n)
	}
}

// More events than fit into a batch cannot be sent. The last one can, and must
// not wait for them.
func TestTopicIsMissing(t *testing.T) {
	t.Parallel()
	cfg, key := database.NewDatabase(t), uuid.NewV7().String()
	topic, otherKey := "missing-"+key, uuid.NewV7().String()
	publisher := watchedPublisher{newPublisher(t, nooptrace.NewTracerProvider()), make(chan struct{}, 1)}
	conn := testenv.Connect(t, cfg)
	for i := range 12 {
		testenv.Exec(t, conn, insertEvent, topic, key+strconv.Itoa(i))
	}
	testenv.Exec(t, conn, insertEvent, companyTopic, otherKey)

	startRelay(t, connectTo(cfg), publisher)
	readKey(t, companyTopic, otherKey, 1)
	receive(t, publisher.failed, "the first failure")
	if err := broker.CreateTopic(t.Context(), topic); err != nil {
		t.Fatal(err)
	}
	for i := range 12 {
		readKey(t, topic, key+strconv.Itoa(i), 1)
	}
}

// Somebody deletes the topic and creates it again. For Kafka that is another
// topic with the same name.
func TestTopicIsReplaced(t *testing.T) {
	t.Parallel()
	cfg, topic := database.NewDatabase(t), "replaced-"+uuid.NewV7().String()
	conn := testenv.Connect(t, cfg)
	if err := broker.CreateTopic(t.Context(), topic); err != nil {
		t.Fatal(err)
	}
	publisher := watchedPublisher{newPublisher(t, nooptrace.NewTracerProvider()), make(chan struct{}, 1)}
	startRelay(t, connectTo(cfg), publisher)
	testenv.Exec(t, conn, insertEvent, topic, "a")
	readKey(t, topic, "a", 1)

	if err := broker.DeleteTopic(t.Context(), topic); err != nil {
		t.Fatal(err)
	}
	testenv.Exec(t, conn, insertEvent, topic, "b")
	receive(t, publisher.failed, "the first failure")
	if err := broker.CreateTopic(t.Context(), topic); err != nil {
		t.Fatal(err)
	}
	readKey(t, topic, "b", 1)
}

// crashingSession belongs to a relay that dies at the worst moment: Kafka has
// confirmed its first batch, but the batch is not marked yet.
type crashingSession struct {
	outbox.Session
	leading, crashed chan struct{}
}

func (s crashingSession) TryLead(ctx context.Context) (bool, error) {
	leader, err := s.Session.TryLead(ctx)
	if leader {
		close(s.leading)
	}
	return leader, err
}

func (s crashingSession) MarkPublished(context.Context, []int64) ([]time.Duration, error) {
	s.Close()
	close(s.crashed)
	return nil, errors.New("crashed")
}

func TestLeaderCrashes(t *testing.T) {
	t.Parallel()
	cfg, tp := database.NewDatabase(t), nooptrace.NewTracerProvider()
	service := newService(t, cfg, tp)
	leading, crashed := make(chan struct{}), make(chan struct{})
	startRelay(t, func(ctx context.Context) (outbox.Session, error) {
		select {
		case <-crashed:
			return nil, errors.New("crashed")
		default:
		}
		s, err := postgres.OpenOutboxSession(ctx, cfg)
		return crashingSession{s, leading, crashed}, err
	}, newPublisher(t, tp))
	receive(t, leading, "the first relay to lead")
	stop := startRelay(t, connectTo(cfg), newPublisher(t, tp))

	ids := createCompanies(t, service, 4)
	receive(t, crashed, "the crash")
	change(t, service, ids, 2, 5)
	if duplicates := expectVersions(t, ids, 5); duplicates == 0 {
		t.Error("the batch of the crashed relay was not sent again")
	}
	stop()
	if n := countPending(t, cfg); n != 0 {
		t.Errorf("%d events are still pending", n)
	}
}

func TestDatabaseConnectionIsCut(t *testing.T) {
	t.Parallel()
	cfg, tp := database.NewDatabase(t), nooptrace.NewTracerProvider()
	service, conn := newService(t, cfg, tp), testenv.Connect(t, cfg)
	startRelay(t, connectTo(cfg), newPublisher(t, tp))

	ids := createCompanies(t, service, 4)
	for version := 2; version <= 5; version++ {
		change(t, service, ids, version, version)
		cutRelay(t, conn)
	}
	expectVersions(t, ids, 5)
}

// cutRelay waits until the relay is connected and then ends its connection.
func cutRelay(t *testing.T, conn *pgx.Conn) {
	t.Helper()
	// With a time limit the function returns only after the connection has ended,
	// so the next call cannot find the same one again.
	const cut = `SELECT count(*) FILTER (WHERE pg_terminate_backend(pid, 5000)) FROM pg_stat_activity
		WHERE datname = current_database() AND application_name = 'xmapi-relay'`
	for deadline := time.Now().Add(30 * time.Second); testenv.QueryInt(t, conn, cut) == 0; {
		if time.Now().After(deadline) {
			t.Fatal("the relay did not connect again")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
