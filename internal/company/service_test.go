package company_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/innoglobe/xmapi/internal/company"
	"github.com/innoglobe/xmapi/internal/company/companytest"
)

func some[T any](v T) company.Optional[T] { return company.Optional[T]{Set: true, Value: v} }

func acme() company.CreateCommand {
	return company.CreateCommand{
		Name:        some("Acme"),
		Description: some("Widgets"),
		Employees:   some[int64](42),
		Registered:  some(true),
		Type:        some("Corporations"),
		Actor:       "creator",
	}
}

// clock returns a time that advances by one minute with every call. It has
// nanoseconds and a time zone, like time.Now.
type clock struct{ t time.Time }

func newClock() *clock {
	return &clock{time.Date(2026, 12, 24, 12, 0, 0, 123456789, time.FixedZone("EET", 2*60*60))}
}

func (c *clock) now() time.Time {
	c.t = c.t.Add(time.Minute)
	return c.t
}

func newService(t *testing.T) (*company.Service, *companytest.Store) {
	t.Helper()
	store := companytest.NewStore()
	return company.NewService(store, newClock().now, uuid.NewV7), store
}

func mustCreate(t *testing.T, s *company.Service) company.Company {
	t.Helper()
	c, err := s.Create(t.Context(), acme())
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func lastEvent(t *testing.T, store *companytest.Store, wantCount int) company.Event {
	t.Helper()
	events := store.Events()
	if len(events) != wantCount {
		t.Fatalf("got %d events, want %d", len(events), wantCount)
	}
	return events[wantCount-1]
}

func TestServiceCreate(t *testing.T) {
	t.Parallel()
	s, store := newService(t)
	c := mustCreate(t, s)

	want := time.Date(2026, 12, 24, 10, 1, 0, 123456000, time.UTC)
	if c.Version != 1 || c.CreatedAt != want || c.UpdatedAt != want {
		t.Errorf("version %d, created %v, updated %v; want 1 and %v twice", c.Version, c.CreatedAt, c.UpdatedAt, want)
	}
	got, err := s.Get(t.Context(), c.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got != c {
		t.Errorf("Get =\n%+v, want the created company\n%+v", got, c)
	}

	ev := lastEvent(t, store, 1)
	if ev.Type != company.Created || ev.CompanyID != c.ID || ev.Version != 1 || ev.Snapshot != c ||
		ev.Changed != nil || ev.Actor != "creator" || ev.OccurredAt != c.CreatedAt {
		t.Errorf("event = %+v", ev)
	}
	if ev.ID == c.ID || ev.ID == uuid.Nil() {
		t.Errorf("event ID = %s, want a new ID", ev.ID)
	}
}

func TestServiceCreateFails(t *testing.T) {
	t.Parallel()
	s, store := newService(t)
	mustCreate(t, s)

	if _, err := s.Create(t.Context(), acme()); !errors.Is(err, company.ErrNameTaken) {
		t.Errorf("same name: error = %v, want ErrNameTaken", err)
	}
	_, err := s.Create(t.Context(), company.CreateCommand{})
	if invalid, ok := errors.AsType[*company.ValidationError](err); !ok || len(invalid.Fields) != 4 {
		t.Errorf("empty command: error = %v, want a ValidationError with 4 fields", err)
	}
	lastEvent(t, store, 1) // nothing was added
}

func TestServicePatch(t *testing.T) {
	t.Parallel()
	s, store := newService(t)
	created := mustCreate(t, s)

	c, err := s.Patch(t.Context(), company.PatchCommand{
		ID: created.ID, Employees: some[int64](50), Name: some(" acme "), Actor: "editor",
	})
	if err != nil {
		t.Fatal(err)
	}
	if c.Version != 2 || c.Name.String() != "acme" || c.Employees.Int64() != 50 || c.Description != created.Description {
		t.Errorf("patched company = %+v", c)
	}
	if c.CreatedAt != created.CreatedAt || !c.UpdatedAt.After(created.UpdatedAt) {
		t.Errorf("created %v, updated %v; want only updated to move", c.CreatedAt, c.UpdatedAt)
	}

	ev := lastEvent(t, store, 2)
	if ev.Type != company.Updated || ev.CompanyID != c.ID || ev.Version != 2 || ev.Snapshot != c ||
		ev.Actor != "editor" || ev.OccurredAt != c.UpdatedAt ||
		!slices.Equal(ev.Changed, []string{company.FieldName, company.FieldEmployees}) {
		t.Errorf("event = %+v", ev)
	}
}

func TestServicePatchWithoutChange(t *testing.T) {
	t.Parallel()
	s, store := newService(t)
	created := mustCreate(t, s)
	for name, cmd := range map[string]company.PatchCommand{
		"empty":       {ID: created.ID},
		"same values": {ID: created.ID, Name: some(" Acme"), Employees: some[int64](42)},
	} {
		c, err := s.Patch(t.Context(), cmd)
		if err != nil || c != created {
			t.Errorf("%s: Patch = %+v, %v; want the company unchanged", name, c, err)
		}
	}
	lastEvent(t, store, 1)
}

func TestServiceVersionsAndDelete(t *testing.T) {
	t.Parallel()
	s, store := newService(t)
	c := mustCreate(t, s)
	c, err := s.Patch(t.Context(), company.PatchCommand{ID: c.ID, Registered: some(false)})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(t.Context(), company.DeleteCommand{ID: c.ID, Actor: "remover"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(t.Context(), c.ID); !errors.Is(err, company.ErrNotFound) {
		t.Errorf("Get after the delete = %v, want ErrNotFound", err)
	}

	ev := lastEvent(t, store, 3)
	if ev.Type != company.Deleted || ev.Version != 3 || ev.Snapshot != c || ev.Snapshot.Version != 2 ||
		ev.Changed != nil || ev.Actor != "remover" || !ev.OccurredAt.After(c.UpdatedAt) {
		t.Errorf("event = %+v", ev)
	}
}

func TestServicePreconditions(t *testing.T) {
	t.Parallel()
	versions := func(v ...int64) company.Precondition { return company.Precondition{Set: true, Versions: v} }
	anyVersion := company.Precondition{Set: true, Any: true}
	tests := []struct {
		name    string
		missing bool // use the ID of a company that does not exist
		ifMatch company.Precondition
		want    error
	}{
		{name: "none"},
		{name: "current version", ifMatch: versions(1)},
		{name: "any version", ifMatch: anyVersion},
		{name: "old version", ifMatch: versions(7), want: company.ErrVersionMismatch},
		{name: "missing company", missing: true, want: company.ErrNotFound},
		{name: "missing company, version", missing: true, ifMatch: versions(1), want: company.ErrNotFound},
		{name: "missing company, any version", missing: true, ifMatch: anyVersion, want: company.ErrNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s, store := newService(t)
			id := mustCreate(t, s).ID
			if tt.missing {
				id = uuid.NewV7()
			}
			// An invalid patch shows that the precondition is checked first.
			invalid := company.PatchCommand{ID: id, IfMatch: tt.ifMatch, Name: some("")}
			_, err := s.Patch(t.Context(), invalid)
			if tt.want == nil {
				if _, ok := errors.AsType[*company.ValidationError](err); !ok {
					t.Errorf("invalid patch: error = %v, want a ValidationError", err)
				}
			} else if !errors.Is(err, tt.want) {
				t.Errorf("invalid patch: error = %v, want %v", err, tt.want)
			}
			lastEvent(t, store, 1)

			if err := s.Delete(t.Context(), company.DeleteCommand{ID: id, IfMatch: tt.ifMatch}); !errors.Is(err, tt.want) {
				t.Errorf("Delete = %v, want %v", err, tt.want)
			}
		})
	}
}

// The clocks of two instances never quite agree. If the last change came from one
// that is ahead, the next one must not look older.
func TestServiceWithAClockThatIsBehind(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	store := companytest.NewStore()
	s := company.NewService(store, func() time.Time { return now }, uuid.NewV7)
	created := mustCreate(t, s)
	now = now.Add(-time.Second)

	c, err := s.Patch(t.Context(), company.PatchCommand{ID: created.ID, Name: some("Other")})
	if err != nil || c.UpdatedAt != created.UpdatedAt {
		t.Errorf("updatedAt = %v, %v; want %v", c.UpdatedAt, err, created.UpdatedAt)
	}
	if err := s.Delete(t.Context(), company.DeleteCommand{ID: created.ID}); err != nil {
		t.Fatal(err)
	}
	if ev := lastEvent(t, store, 3); ev.OccurredAt != created.UpdatedAt {
		t.Errorf("the delete happened at %v, want %v", ev.OccurredAt, created.UpdatedAt)
	}
}

// A request can wait for the lock while another one changes the company. Its
// timestamp must come from after the wait, or updatedAt would go backwards.
func TestServiceReadsTheClockUnderTheLock(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	store := companytest.NewStore()
	wait := func() { now = now.Add(time.Second) }
	s := company.NewService(waitingStore{store, wait}, func() time.Time { return now }, uuid.NewV7)
	id := mustCreate(t, s).ID

	c, err := s.Patch(t.Context(), company.PatchCommand{ID: id, Registered: some(false)})
	if err != nil {
		t.Fatal(err)
	}
	if c.UpdatedAt != now {
		t.Errorf("updatedAt = %v, want the time after the wait, %v", c.UpdatedAt, now)
	}
	if err := s.Delete(t.Context(), company.DeleteCommand{ID: id}); err != nil {
		t.Fatal(err)
	}
	if ev := lastEvent(t, store, 3); ev.OccurredAt != now {
		t.Errorf("deleted at %v, want the time after the wait, %v", ev.OccurredAt, now)
	}
}

// waitingStore calls wait before it gets the lock on a company.
type waitingStore struct {
	*companytest.Store
	wait func()
}

func (s waitingStore) Update(
	ctx context.Context, id uuid.UUID, fn func(company.Company) (company.Company, company.Event, bool, error),
) (company.Company, error) {
	s.wait()
	return s.Store.Update(ctx, id, fn)
}

func (s waitingStore) Delete(ctx context.Context, id uuid.UUID, fn func(company.Company) (company.Event, error)) error {
	s.wait()
	return s.Store.Delete(ctx, id, fn)
}

func TestServiceStoreUnavailable(t *testing.T) {
	t.Parallel()
	s := company.NewService(brokenStore{}, time.Now, uuid.NewV7)
	_, createErr := s.Create(t.Context(), acme())
	_, getErr := s.Get(t.Context(), uuid.NewV7())
	_, patchErr := s.Patch(t.Context(), company.PatchCommand{})
	for name, err := range map[string]error{
		"Create": createErr,
		"Get":    getErr,
		"Patch":  patchErr,
		"Delete": s.Delete(t.Context(), company.DeleteCommand{IfMatch: company.Precondition{Set: true, Any: true}}),
	} {
		if !errors.Is(err, company.ErrUnavailable) {
			t.Errorf("%s = %v, want ErrUnavailable", name, err)
		}
	}
}

// brokenStore fails every call.
type brokenStore struct{}

func (brokenStore) Get(context.Context, uuid.UUID) (company.Company, error) {
	return company.Company{}, company.ErrUnavailable
}

func (brokenStore) Create(context.Context, company.Company, company.Event) error {
	return company.ErrUnavailable
}

func (brokenStore) Update(
	context.Context, uuid.UUID, func(company.Company) (company.Company, company.Event, bool, error),
) (company.Company, error) {
	return company.Company{}, company.ErrUnavailable
}

func (brokenStore) Delete(context.Context, uuid.UUID, func(company.Company) (company.Event, error)) error {
	return company.ErrUnavailable
}
