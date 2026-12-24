package company

import (
	"context"
	"errors"
	"fmt"
	"time"
	"uuid"
)

// Service runs the operations on companies. It is safe for concurrent use.
type Service struct {
	store Store
	now   func() time.Time
	newID func() uuid.UUID
}

// NewService returns a service that uses the given store, clock and ID
// generator; outside tests these are time.Now and uuid.NewV7.
func NewService(store Store, clock func() time.Time, newID func() uuid.UUID) *Service {
	return &Service{
		store: store,
		newID: newID,
		// PostgreSQL keeps microseconds. With more precision, the response to a
		// create would differ from the next read of the same company.
		now: func() time.Time { return clock().UTC().Truncate(time.Microsecond) },
	}
}

// Create validates and stores a new company. It returns a *ValidationError or
// ErrNameTaken if the company cannot be created.
func (s *Service) Create(ctx context.Context, cmd CreateCommand) (Company, error) {
	c, err := newCompany(cmd, s.newID(), s.now())
	if err != nil {
		return Company{}, err
	}
	if err := s.store.Create(ctx, c, createdEvent(s.newID(), c, cmd.Actor)); err != nil {
		return Company{}, fmt.Errorf("creating company: %w", err)
	}
	return c, nil
}

// Get returns a company, or ErrNotFound.
func (s *Service) Get(ctx context.Context, id uuid.UUID) (Company, error) {
	c, err := s.store.Get(ctx, id)
	if err != nil {
		return Company{}, fmt.Errorf("getting company %s: %w", id, err)
	}
	return c, nil
}

// Patch changes the given fields of a company and returns the result. A patch
// that changes nothing keeps the version and produces no event. It returns
// ErrNotFound, ErrVersionMismatch, a *ValidationError or ErrNameTaken if the
// patch cannot be applied.
func (s *Service) Patch(ctx context.Context, cmd PatchCommand) (Company, error) {
	c, err := s.store.Update(ctx, cmd.ID, func(cur Company) (Company, Event, bool, error) {
		if !cmd.IfMatch.Allows(cur.Version) {
			return Company{}, Event{}, false, ErrVersionMismatch
		}
		next, changed, err := cur.apply(cmd)
		if err != nil || len(changed) == 0 {
			return Company{}, Event{}, false, err
		}
		next.Version = cur.Version + 1
		// Read the clock here, while the company is locked. A time taken before
		// waiting for the lock could be older than the change we waited for.
		next.UpdatedAt = s.now()
		return next, updatedEvent(s.newID(), next, changed, cmd.Actor), true, nil
	})
	if err != nil {
		return Company{}, fmt.Errorf("patching company %s: %w", cmd.ID, missingIsMismatch(err, cmd.IfMatch))
	}
	return c, nil
}

// Delete removes a company. It returns ErrNotFound or ErrVersionMismatch if
// the company cannot be deleted.
func (s *Service) Delete(ctx context.Context, cmd DeleteCommand) error {
	err := s.store.Delete(ctx, cmd.ID, func(cur Company) (Event, error) {
		if !cmd.IfMatch.Allows(cur.Version) {
			return Event{}, ErrVersionMismatch
		}
		return deletedEvent(s.newID(), cur, cmd.Actor, s.now()), nil
	})
	if err != nil {
		return fmt.Errorf("deleting company %s: %w", cmd.ID, missingIsMismatch(err, cmd.IfMatch))
	}
	return nil
}

// missingIsMismatch applies the HTTP rule for If-Match: a company that does not
// exist has no version that could match, so the precondition is what failed.
func missingIsMismatch(err error, p Precondition) error {
	if p.Set && errors.Is(err, ErrNotFound) {
		return ErrVersionMismatch
	}
	return err
}
