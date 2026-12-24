package companytest

import (
	"testing"

	"github.com/innoglobe/xmapi/internal/company"
)

func TestInMemoryStore(t *testing.T) {
	t.Parallel()
	TestStore(t, func(*testing.T) company.Store { return NewStore() })
}

func TestEventsFollowTheChanges(t *testing.T) {
	t.Parallel()
	s := NewStore()
	c := Create(t, s, "Acme")

	taken := Build(t, c.ID, "Acme", "", 1, 1)
	taken.ID[0]++ // another company with the same name
	if err := s.Create(t.Context(), taken, Event(taken, company.Created)); err == nil {
		t.Error("a taken name was accepted")
	}
	err := s.Delete(t.Context(), c.ID, func(cur company.Company) (company.Event, error) {
		return Event(cur, company.Deleted), nil
	})
	if err != nil {
		t.Fatal(err)
	}

	events := s.Events()
	if len(events) != 2 || events[0].Type != company.Created || events[1].Type != company.Deleted {
		t.Errorf("events = %+v, want one created and one deleted", events)
	}
}
