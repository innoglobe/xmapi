// Package companytest helps to test code that uses the company package: it has
// an in-memory store, the contract tests that every company.Store must pass, and
// the helpers that these tests share with others.
package companytest

import (
	"context"
	"errors"
	"slices"
	"sync"
	"uuid"

	"github.com/innoglobe/xmapi/internal/company"
)

// Store is a company.Store in memory. One mutex plays the part of the database
// transaction and its row locks.
type Store struct {
	mu        sync.Mutex
	companies map[uuid.UUID]company.Company
	events    []company.Event
}

var _ company.Store = (*Store)(nil)

// NewStore returns an empty store.
func NewStore() *Store {
	return &Store{companies: make(map[uuid.UUID]company.Company)}
}

// Events returns all stored events, oldest first.
func (s *Store) Events() []company.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.events)
}

// Get implements company.Store.
func (s *Store) Get(ctx context.Context, id uuid.UUID) (company.Company, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.find(ctx, id)
}

// Create implements company.Store.
func (s *Store) Create(ctx context.Context, c company.Company, ev company.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, ok := s.companies[c.ID]; ok {
		return errors.New("the ID is taken")
	}
	if s.nameTaken(c) {
		return company.ErrNameTaken
	}
	s.companies[c.ID] = c
	s.events = append(s.events, ev)
	return nil
}

// Update implements company.Store.
func (s *Store) Update(
	ctx context.Context, id uuid.UUID,
	fn func(company.Company) (company.Company, company.Event, bool, error),
) (company.Company, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, err := s.find(ctx, id)
	if err != nil {
		return company.Company{}, err
	}
	next, ev, ok, err := fn(cur)
	if err != nil {
		return company.Company{}, err
	}
	if !ok {
		return cur, nil
	}
	if s.nameTaken(next) {
		return company.Company{}, company.ErrNameTaken
	}
	s.companies[id] = next
	s.events = append(s.events, ev)
	return next, nil
}

// Delete implements company.Store.
func (s *Store) Delete(ctx context.Context, id uuid.UUID, fn func(company.Company) (company.Event, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, err := s.find(ctx, id)
	if err != nil {
		return err
	}
	ev, err := fn(cur)
	if err != nil {
		return err
	}
	delete(s.companies, id)
	s.events = append(s.events, ev)
	return nil
}

func (s *Store) find(ctx context.Context, id uuid.UUID) (company.Company, error) {
	if err := ctx.Err(); err != nil {
		return company.Company{}, err
	}
	c, ok := s.companies[id]
	if !ok {
		return company.Company{}, company.ErrNotFound
	}
	return c, nil
}

// nameTaken reports whether another company has the same name key as c.
func (s *Store) nameTaken(c company.Company) bool {
	for id, other := range s.companies {
		if id != c.ID && other.Name.Key() == c.Name.Key() {
			return true
		}
	}
	return false
}
