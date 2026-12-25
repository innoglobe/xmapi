package companytest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/innoglobe/xmapi/internal/company"
)

// TestStore checks that a store behaves as the company.Store interface says.
// newStore must return an empty store. The tests run one after the other, so
// the stores may share a database.
//
// It covers what callers of the interface can see. How an implementation keeps
// the events is tested next to that implementation.
func TestStore(t *testing.T, newStore func(t *testing.T) company.Store) {
	t.Helper()
	tests := []struct {
		name string
		run  func(t *testing.T, s company.Store)
	}{
		{"create and get", testCreateAndGet},
		{"get missing", testGetMissing},
		{"create with a taken name", testCreateNameTaken},
		{"create with a taken ID", testCreateIDTaken},
		{"update", testUpdate},
		{"update of every field", testUpdateEveryField},
		{"update without a change", testUpdateNoChange},
		{"update that fails", testUpdateFails},
		{"update missing", testUpdateMissing},
		{"update to a taken name", testUpdateNameTaken},
		{"update only the case of the name", testUpdateNameCase},
		{"delete", testDelete},
		{"delete that fails", testDeleteFails},
		{"delete missing", testDeleteMissing},
		{"concurrent updates", testConcurrentUpdates},
		{"concurrent creates of one name", testConcurrentCreates},
		{"cancelled context", testCancelled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.run(t, newStore(t)) })
	}
}

func testCreateAndGet(t *testing.T, s company.Store) {
	t.Helper()
	c := Create(t, s, "Acme")
	Expect(t, s, c)

	bare := Build(uuid.NewV7(), "Bare", "", 0, 1)
	if err := s.Create(t.Context(), bare, Event(bare, company.Created)); err != nil {
		t.Fatal(err)
	}
	Expect(t, s, bare)
}

func testGetMissing(t *testing.T, s company.Store) {
	t.Helper()
	expectMissing(t, s, uuid.NewV7())
}

func testCreateNameTaken(t *testing.T, s company.Store) {
	t.Helper()
	first := Create(t, s, "Acme")
	second := Build(uuid.NewV7(), "ACME", "", 1, 1)
	if err := s.Create(t.Context(), second, Event(second, company.Created)); !errors.Is(err, company.ErrNameTaken) {
		t.Errorf("Create = %v, want ErrNameTaken", err)
	}
	expectMissing(t, s, second.ID)
	Expect(t, s, first)
}

func testCreateIDTaken(t *testing.T, s company.Store) {
	t.Helper()
	first := Create(t, s, "Acme")
	second := Build(first.ID, "Umbrella", "", 1, 1)
	if err := s.Create(t.Context(), second, Event(second, company.Created)); err == nil || errors.Is(err, company.ErrNameTaken) {
		t.Errorf("Create = %v, want an error that is not about the name", err)
	}
	Expect(t, s, first)
}

func testUpdateEveryField(t *testing.T, s company.Store) {
	t.Helper()
	full := Create(t, s, "Acme")
	other := company.FromDBCompany(full.ID, "Umbrella", "", 7, false, "NonProfit", 2, full.CreatedAt, full.UpdatedAt.Add(time.Hour))
	again := full
	again.Version = 3
	for _, want := range []company.Company{other, again} {
		_, err := s.Update(t.Context(), full.ID, func(company.Company) (company.Company, company.Event, bool, error) {
			return want, Event(want, company.Updated), true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		Expect(t, s, want)
	}
}

func testUpdate(t *testing.T, s company.Store) {
	t.Helper()
	c := Create(t, s, "Acme")
	other := Create(t, s, "Other")
	want := Build(c.ID, "Umbrella", "", 7, 2)

	got, err := s.Update(t.Context(), c.ID, func(cur company.Company) (company.Company, company.Event, bool, error) {
		if cur != c {
			t.Errorf("fn got\n%+v, want\n%+v", cur, c)
		}
		return want, Event(want, company.Updated), true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Errorf("Update =\n%+v, want\n%+v", got, want)
	}
	Expect(t, s, want)
	Expect(t, s, other)
}

func testUpdateNoChange(t *testing.T, s company.Store) {
	t.Helper()
	c := Create(t, s, "Acme")
	got, err := s.Update(t.Context(), c.ID, func(company.Company) (company.Company, company.Event, bool, error) {
		return company.Company{}, company.Event{}, false, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got != c {
		t.Errorf("Update =\n%+v, want the current company\n%+v", got, c)
	}
	Expect(t, s, c)
}

func testUpdateFails(t *testing.T, s company.Store) {
	t.Helper()
	c := Create(t, s, "Acme")
	next := Build(c.ID, "Umbrella", "", 7, 2)
	errFn := errors.New("no")
	_, err := s.Update(t.Context(), c.ID, func(company.Company) (company.Company, company.Event, bool, error) {
		return next, Event(next, company.Updated), true, errFn
	})
	if !errors.Is(err, errFn) {
		t.Errorf("Update = %v, want the error of fn", err)
	}
	Expect(t, s, c)
}

func testUpdateMissing(t *testing.T, s company.Store) {
	t.Helper()
	_, err := s.Update(t.Context(), uuid.NewV7(), func(cur company.Company) (company.Company, company.Event, bool, error) {
		t.Error("fn was called for a company that does not exist")
		return cur, company.Event{}, false, nil
	})
	if !errors.Is(err, company.ErrNotFound) {
		t.Errorf("Update = %v, want ErrNotFound", err)
	}
}

func testUpdateNameTaken(t *testing.T, s company.Store) {
	t.Helper()
	Create(t, s, "Acme")
	c := Create(t, s, "Umbrella")
	next := Build(c.ID, "acme", "", 1, 2)
	_, err := s.Update(t.Context(), c.ID, func(company.Company) (company.Company, company.Event, bool, error) {
		return next, Event(next, company.Updated), true, nil
	})
	if !errors.Is(err, company.ErrNameTaken) {
		t.Errorf("Update = %v, want ErrNameTaken", err)
	}
	Expect(t, s, c)
}

func testUpdateNameCase(t *testing.T, s company.Store) {
	t.Helper()
	c := Create(t, s, "Acme")
	next := Build(c.ID, "ACME", "", 1, 2)
	_, err := s.Update(t.Context(), c.ID, func(company.Company) (company.Company, company.Event, bool, error) {
		return next, Event(next, company.Updated), true, nil
	})
	if err != nil {
		t.Errorf("a company must not conflict with its own name: %v", err)
	}
	Expect(t, s, next)
}

func testDelete(t *testing.T, s company.Store) {
	t.Helper()
	c := Create(t, s, "Acme")
	err := s.Delete(t.Context(), c.ID, func(cur company.Company) (company.Event, error) {
		if cur != c {
			t.Errorf("fn got\n%+v, want\n%+v", cur, c)
		}
		return Event(cur, company.Deleted), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	expectMissing(t, s, c.ID)
	Create(t, s, "Acme") // the name is free again
}

func testDeleteFails(t *testing.T, s company.Store) {
	t.Helper()
	c := Create(t, s, "Acme")
	errFn := errors.New("no")
	err := s.Delete(t.Context(), c.ID, func(company.Company) (company.Event, error) { return company.Event{}, errFn })
	if !errors.Is(err, errFn) {
		t.Errorf("Delete = %v, want the error of fn", err)
	}
	Expect(t, s, c)
}

func testDeleteMissing(t *testing.T, s company.Store) {
	t.Helper()
	err := s.Delete(t.Context(), uuid.NewV7(), func(company.Company) (company.Event, error) {
		t.Error("fn was called for a company that does not exist")
		return company.Event{}, nil
	})
	if !errors.Is(err, company.ErrNotFound) {
		t.Errorf("Delete = %v, want ErrNotFound", err)
	}
}

// Every update adds one employee. A lost update would leave a smaller number.
func testConcurrentUpdates(t *testing.T, s company.Store) {
	t.Helper()
	const updates = 50
	c := Create(t, s, "Acme")
	var wg sync.WaitGroup
	for range updates {
		wg.Go(func() {
			_, err := s.Update(t.Context(), c.ID, func(cur company.Company) (company.Company, company.Event, bool, error) {
				next := Build(cur.ID, "Acme", "", cur.Employees.Int64()+1, cur.Version+1)
				return next, Event(next, company.Updated), true, nil
			})
			if err != nil {
				t.Errorf("Update = %v", err)
			}
		})
	}
	wg.Wait()
	Expect(t, s, Build(c.ID, "Acme", "", c.Employees.Int64()+updates, c.Version+updates))
}

func testConcurrentCreates(t *testing.T, s company.Store) {
	t.Helper()
	const creates = 20
	errs := make(chan error, creates)
	var wg sync.WaitGroup
	for range creates {
		wg.Go(func() {
			c := Build(uuid.NewV7(), "Acme", "", 1, 1)
			errs <- s.Create(t.Context(), c, Event(c, company.Created))
		})
	}
	wg.Wait()
	close(errs)
	created := 0
	for err := range errs {
		if err == nil {
			created++
		} else if !errors.Is(err, company.ErrNameTaken) {
			t.Errorf("Create = %v, want ErrNameTaken", err)
		}
	}
	if created != 1 {
		t.Errorf("%d creates succeeded, want 1", created)
	}
}

func testCancelled(t *testing.T, s company.Store) {
	t.Helper()
	c := Create(t, s, "Acme")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	other := Build(uuid.NewV7(), "Other", "", 1, 1)
	_, getErr := s.Get(ctx, c.ID)
	_, updateErr := s.Update(ctx, c.ID, func(cur company.Company) (company.Company, company.Event, bool, error) {
		return cur, Event(cur, company.Updated), true, nil
	})
	for name, err := range map[string]error{
		"Get":    getErr,
		"Create": s.Create(ctx, other, Event(other, company.Created)),
		"Update": updateErr,
		"Delete": s.Delete(ctx, c.ID, func(cur company.Company) (company.Event, error) {
			return Event(cur, company.Deleted), nil
		}),
	} {
		if !errors.Is(err, context.Canceled) {
			t.Errorf("%s = %v, want context.Canceled", name, err)
		}
	}
	Expect(t, s, c)
	expectMissing(t, s, other.ID)
}

// Build returns a company with fixed timestamps, so that two companies
// built from the same values are equal.
func Build(id uuid.UUID, name, description string, employees, version int64) company.Company {
	createdAt := time.Date(2026, 12, 24, 10, 0, 0, 123456000, time.UTC)
	return company.FromDBCompany(id, name, description, int32(employees), true, "Corporations", //nolint:gosec // tests use small numbers
		version, createdAt, createdAt.Add(time.Duration(version)*time.Second))
}

// Create stores a new company with the given name and returns it.
func Create(t *testing.T, s company.Store, name string) company.Company {
	t.Helper()
	c := Build(uuid.NewV7(), name, "Widgets", 1, 1)
	if err := s.Create(t.Context(), c, Event(c, company.Created)); err != nil {
		t.Fatalf("creating %q: %v", name, err)
	}
	return c
}

// Event returns an event with a new ID about the company.
func Event(c company.Company, typ company.EventType) company.Event {
	return company.Event{
		ID: uuid.NewV7(), Type: typ, CompanyID: c.ID, Version: c.Version,
		Snapshot: c, Actor: "tester", OccurredAt: c.UpdatedAt,
	}
}

// Expect checks that the store returns exactly this company.
func Expect(t *testing.T, s company.Store, want company.Company) {
	t.Helper()
	got, err := s.Get(t.Context(), want.ID)
	if err != nil {
		t.Errorf("Get %s: %v", want.Name, err)
	} else if got != want {
		t.Errorf("stored company =\n%+v, want\n%+v", got, want)
	}
}

func expectMissing(t *testing.T, s company.Store, id uuid.UUID) {
	t.Helper()
	if _, err := s.Get(t.Context(), id); !errors.Is(err, company.ErrNotFound) {
		t.Errorf("Get = %v, want ErrNotFound", err)
	}
}
