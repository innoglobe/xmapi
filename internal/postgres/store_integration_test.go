//go:build integration

package postgres

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	noopmetric "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/innoglobe/xmapi/internal/cloudevent"
	"github.com/innoglobe/xmapi/internal/company"
	"github.com/innoglobe/xmapi/internal/company/companytest"
	"github.com/innoglobe/xmapi/internal/testenv"
)

func TestStoreContract(t *testing.T) {
	t.Parallel()
	companytest.TestStore(t, func(t *testing.T) company.Store {
		return newStore(t, server.NewDatabase(t))
	})
}

// The server must know the limits, because it enforces them.
func TestPoolSettings(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	cfg.LockTimeout, cfg.StatementTimeout, cfg.IdleInTransactionTimeout = 1500*time.Millisecond, 3*time.Second, 10*time.Second
	pool := newStore(t, cfg).pool
	for setting, want := range map[string]string{
		"lock_timeout":                        "1500ms",
		"statement_timeout":                   "3s",
		"idle_in_transaction_session_timeout": "10s",
		"application_name":                    "xmapi",
	} {
		var got string
		if err := pool.QueryRow(t.Context(), "SELECT current_setting($1)", setting).Scan(&got); err != nil || got != want {
			t.Errorf("%s = %q, %v; want %q", setting, got, err, want)
		}
	}
}

// updateFunc is the function that company.Store.Update runs under the lock.
type updateFunc = func(company.Company) (company.Company, company.Event, bool, error)

// changeTo returns a function for Store.Update that replaces the company.
func changeTo(next company.Company, ev company.Event) updateFunc {
	return func(company.Company) (company.Company, company.Event, bool, error) { return next, ev, true, nil }
}

func countEvents(t *testing.T, conn *pgx.Conn) int {
	t.Helper()
	return testenv.QueryInt(t, conn, "SELECT count(*) FROM outbox")
}

func TestOutboxRows(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	s := newStore(t, cfg)

	const traceparent, tracestate = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "vendor=value"
	traced := propagation.TraceContext{}.Extract(t.Context(),
		propagation.MapCarrier{"traceparent": traceparent, "tracestate": tracestate})

	first := companytest.Build(uuid.NewV7(), "Acme", "Widgets", 42, 1)
	second := companytest.Build(first.ID, "Umbrella", "Widgets", 42, 2)
	created, updated, deleted := companytest.Event(first, company.Created), companytest.Event(second, company.Updated), companytest.Event(second, company.Deleted)
	updated.Changed, deleted.Version = []string{company.FieldName}, 3
	if err := s.Create(traced, first, created); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Update(t.Context(), first.ID, changeTo(second, updated)); err != nil {
		t.Fatal(err)
	}
	err := s.Delete(t.Context(), first.ID, func(company.Company) (company.Event, error) { return deleted, nil })
	if err != nil {
		t.Fatal(err)
	}

	type row struct {
		EventID                 uuid.UUID
		Topic, Key, Payload     string
		Traceparent, Tracestate string
		Published               bool
	}
	rows, err := testenv.Connect(t, cfg).Query(t.Context(), `
		SELECT event_id, topic, msg_key, payload::text, coalesce(traceparent, 'NULL'), coalesce(tracestate, 'NULL'),
			published_at IS NOT NULL
		FROM outbox ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowToStructByPos[row])
	if err != nil {
		t.Fatal(err)
	}
	events := []company.Event{created, updated, deleted}
	if len(got) != len(events) {
		t.Fatalf("got %d rows, want %d", len(got), len(events))
	}
	for i, ev := range events {
		payload, err := cloudevent.Encode(ev)
		if err != nil {
			t.Fatal(err)
		}
		want := row{
			EventID: ev.ID, Topic: testTopic, Key: first.ID.String(), Payload: string(payload),
			Traceparent: "NULL", Tracestate: "NULL",
		}
		if i == 0 {
			want.Traceparent, want.Tracestate = traceparent, tracestate
		}
		if got[i] != want {
			t.Errorf("row %d =\n%+v, want\n%+v", i, got[i], want)
		}
	}
}

// A company was stored before its name was forbidden. It must not become a 500
// that nobody can repair.
func TestStoredNameBreaksTheRules(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	s, id := company.NewService(newStore(t, cfg), time.Now, uuid.NewV7), uuid.NewV7()
	const name = "Acme\u00a0Inc"
	testenv.Exec(t, testenv.Connect(t, cfg), `
		INSERT INTO companies (id, name, name_key, employees, registered, type, version, created_at, updated_at)
		VALUES ($1, $2, lower($2), 1, true, 'NonProfit', 1, now(), now())`, id, name)

	if c, err := s.Get(t.Context(), id); err != nil || c.Name.String() != name {
		t.Errorf("Get = %+v, %v; want the stored name", c, err)
	}
	cmd := company.PatchCommand{ID: id, Employees: company.Optional[int64]{Set: true, Value: 2}}
	if c, err := s.Patch(t.Context(), cmd); err != nil || c.Version != 2 {
		t.Errorf("Patch = %+v, %v; want version 2", c, err)
	}
	if err := s.Delete(t.Context(), company.DeleteCommand{ID: id}); err != nil {
		t.Errorf("Delete = %v, want nil", err)
	}
}

func TestNoEventWithoutChange(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	s := newStore(t, cfg)
	c := companytest.Create(t, s, "Acme")
	errFn := errors.New("no")

	same := companytest.Build(uuid.NewV7(), "ACME", "Widgets", 42, 1)
	createErr := s.Create(t.Context(), same, companytest.Event(same, company.Created))
	_, noopErr := s.Update(t.Context(), c.ID, func(company.Company) (company.Company, company.Event, bool, error) {
		return company.Company{}, company.Event{}, false, nil
	})
	_, updateErr := s.Update(t.Context(), c.ID, func(company.Company) (company.Company, company.Event, bool, error) {
		return c, companytest.Event(c, company.Updated), true, errFn
	})
	deleteErr := s.Delete(t.Context(), c.ID, func(company.Company) (company.Event, error) { return company.Event{}, errFn })

	if !errors.Is(createErr, company.ErrNameTaken) || noopErr != nil {
		t.Errorf("Create = %v, no-op Update = %v", createErr, noopErr)
	}
	// Errors of the domain come back as they are, not wrapped or translated.
	if updateErr != errFn || deleteErr != errFn { //nolint:errorlint // see above
		t.Errorf("Update = %v, Delete = %v; want the error of the function", updateErr, deleteErr)
	}
	if n := countEvents(t, testenv.Connect(t, cfg)); n != 1 {
		t.Errorf("the outbox has %d events, want only the first one", n)
	}
}

// If the event cannot be stored, the change must not be stored either.
func TestChangeAndEventAreAtomic(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	s := newStore(t, cfg)
	c := companytest.Build(uuid.NewV7(), "Acme", "Widgets", 42, 1)
	ev := companytest.Event(c, company.Created)
	if err := s.Create(t.Context(), c, ev); err != nil {
		t.Fatal(err)
	}

	// The outbox refuses a second event with the same ID.
	other := companytest.Build(uuid.NewV7(), "Other", "Widgets", 42, 1)
	next := companytest.Build(c.ID, "Umbrella", "Widgets", 42, 2)
	_, updateErr := s.Update(t.Context(), c.ID, changeTo(next, ev))
	for name, err := range map[string]error{
		"Create": s.Create(t.Context(), other, ev),
		"Update": updateErr,
		"Delete": s.Delete(t.Context(), c.ID, func(company.Company) (company.Event, error) { return ev, nil }),
	} {
		if err == nil || !strings.Contains(err.Error(), "outbox_event_id_key") ||
			errors.Is(err, company.ErrNameTaken) || errors.Is(err, company.ErrUnavailable) {
			t.Errorf("%s = %v, want the original error", name, err)
		}
	}
	companytest.Expect(t, s, c)
	if _, err := s.Get(t.Context(), other.ID); !errors.Is(err, company.ErrNotFound) {
		t.Errorf("Get of the company without an event = %v, want ErrNotFound", err)
	}
	if n := countEvents(t, testenv.Connect(t, cfg)); n != 1 {
		t.Errorf("the outbox has %d events, want 1", n)
	}
}

func TestConcurrentPatchesWithIfMatch(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	s := newStore(t, cfg)
	service := company.NewService(s, time.Now, uuid.NewV7)
	c := companytest.Create(t, s, "Acme")

	const patches = 10
	errs := make(chan error, patches)
	var wg sync.WaitGroup
	for i := range patches {
		wg.Go(func() {
			_, err := service.Patch(t.Context(), company.PatchCommand{
				ID:        c.ID,
				IfMatch:   company.Precondition{Set: true, Versions: []int64{1}},
				Employees: company.Optional[int64]{Set: true, Value: int64(100 + i)},
			})
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	won := 0
	for err := range errs {
		if err == nil {
			won++
		} else if !errors.Is(err, company.ErrVersionMismatch) {
			t.Errorf("Patch = %v, want ErrVersionMismatch", err)
		}
	}
	if won != 1 {
		t.Errorf("%d patches succeeded, want 1", won)
	}
	if n := countEvents(t, testenv.Connect(t, cfg)); n != 2 {
		t.Errorf("the outbox has %d events, want 2", n)
	}
}

func TestQueriesAreTraced(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	pool := newPool(t, cfg, tp, noopmetric.NewMeterProvider())
	s := NewStore(pool, cfg, testTopic, propagation.TraceContext{})

	ctx, request := tp.Tracer("test").Start(t.Context(), "request")
	c := companytest.Build(uuid.NewV7(), "Secret Name", "Widgets", 42, 1)
	if err := s.Create(ctx, c, companytest.Event(c, company.Created)); err != nil {
		t.Fatal(err)
	}
	request.End()
	// Health checks have no request, and must not fill the trace storage.
	if err := pool.Ping(t.Context()); err != nil {
		t.Fatal(err)
	}

	var attributes strings.Builder
	for _, span := range recorder.Ended() {
		if span.SpanContext().TraceID() != request.SpanContext().TraceID() {
			t.Errorf("span %q is not part of the request's trace", span.Name())
		}
		for _, attr := range span.Attributes() {
			attributes.WriteString(attr.Value.String() + "\n")
		}
	}
	for _, want := range []string{"INSERT INTO companies", "INSERT INTO outbox", "commit"} {
		if !strings.Contains(attributes.String(), want) {
			t.Errorf("no span has the query %q", want)
		}
	}
	for _, private := range []string{c.Name.String(), c.Name.Key(), c.Description.String()} {
		if strings.Contains(attributes.String(), private) {
			t.Errorf("a span contains data of the company: %q", private)
		}
	}
}
