package company

import (
	"context"
	"uuid"
)

// Store keeps companies and the events about them. Each mutation is atomic:
// either the company and its event are both stored, or nothing is.
//
// Update and Delete lock the company while they run fn, so fn sees the latest
// state and nobody can change it in between. fn must be quick and must not do
// I/O. An error from fn cancels the operation and is returned to the caller.
//
// Methods return ErrNotFound, ErrNameTaken and ErrUnavailable where they apply,
// and the error of ctx if it is cancelled.
type Store interface {
	Get(ctx context.Context, id uuid.UUID) (Company, error)

	Create(ctx context.Context, c Company, ev Event) error

	// Update stores the company and the event that fn returns, and returns the
	// company. If ok is false there is nothing to change: nothing is stored
	// and the current company is returned.
	Update(ctx context.Context, id uuid.UUID,
		fn func(cur Company) (next Company, ev Event, ok bool, err error)) (Company, error)

	Delete(ctx context.Context, id uuid.UUID, fn func(cur Company) (Event, error)) error
}
