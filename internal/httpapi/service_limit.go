package httpapi

import (
	"context"
	"fmt"
	"uuid"

	"github.com/innoglobe/xmapi/internal/company"
)

// limitedService refuses calls while too many others are in progress. A slot is
// taken only here, for the call itself, so clients that send or read slowly do
// not keep others out. All methods are written out, so that a new one cannot
// bypass the limit unnoticed.
type limitedService struct {
	next   CompanyService
	limits *Limits
}

func (s limitedService) Create(ctx context.Context, cmd company.CreateCommand) (company.Company, error) {
	if err := s.acquire(ctx); err != nil {
		return company.Company{}, err
	}
	defer s.limits.inFlight.Release()
	return s.next.Create(ctx, cmd)
}

func (s limitedService) Get(ctx context.Context, id uuid.UUID) (company.Company, error) {
	if err := s.acquire(ctx); err != nil {
		return company.Company{}, err
	}
	defer s.limits.inFlight.Release()
	return s.next.Get(ctx, id)
}

func (s limitedService) Patch(ctx context.Context, cmd company.PatchCommand) (company.Company, error) {
	if err := s.acquire(ctx); err != nil {
		return company.Company{}, err
	}
	defer s.limits.inFlight.Release()
	return s.next.Patch(ctx, cmd)
}

func (s limitedService) Delete(ctx context.Context, cmd company.DeleteCommand) error {
	if err := s.acquire(ctx); err != nil {
		return err
	}
	defer s.limits.inFlight.Release()
	return s.next.Delete(ctx, cmd)
}

// acquire takes a slot. The error becomes the same response as that of a
// database which is too busy: try again in a moment.
func (s limitedService) acquire(ctx context.Context) error {
	if s.limits.inFlight.Acquire() {
		return nil
	}
	s.limits.count(ctx, "in_flight")
	return fmt.Errorf("too many requests in progress: %w", company.ErrUnavailable)
}
