package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/propagation"

	"github.com/innoglobe/xmapi/internal/company"
)

// Store is the company.Store in PostgreSQL. Every change is one transaction
// that writes the company and its event. It is safe for concurrent use.
type Store struct {
	pool           *pgxpool.Pool
	acquireTimeout time.Duration
	topic          string
	propagator     propagation.TextMapPropagator
}

var _ company.Store = (*Store)(nil)

// NewStore returns a store that uses the given pool. A call waits at most
// acquireTimeout for a free connection. The events go into the outbox with the
// topic they are for, and with the trace of the request, which the propagator
// writes.
func NewStore(
	pool *pgxpool.Pool, acquireTimeout time.Duration, topic string, propagator propagation.TextMapPropagator,
) *Store {
	return &Store{pool: pool, acquireTimeout: acquireTimeout, topic: topic, propagator: propagator}
}

// Get implements company.Store.
func (s *Store) Get(ctx context.Context, id uuid.UUID) (company.Company, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return company.Company{}, err
	}
	defer conn.Release()
	c, err := queryCompany(ctx, conn, selectCompany, id)
	if err != nil {
		return company.Company{}, translate(ctx, err, conn.Conn().IsClosed())
	}
	return c, nil
}

// Create implements company.Store.
func (s *Store) Create(ctx context.Context, c company.Company, ev company.Event) error {
	return s.inTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO companies (id, name, name_key, description, employees, registered, type,
				version, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
			c.ID, c.Name.String(), c.Name.Key(), nullable(c.Description.String()), c.Employees.Int64(),
			c.Registered, c.Type.String(), c.Version, c.CreatedAt, c.UpdatedAt)
		if err != nil {
			return err
		}
		return s.insertEvent(ctx, tx, ev)
	})
}

// Update implements company.Store.
func (s *Store) Update(
	ctx context.Context, id uuid.UUID,
	fn func(company.Company) (company.Company, company.Event, bool, error),
) (company.Company, error) {
	var result company.Company
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		cur, err := lockCompany(ctx, tx, id)
		if err != nil {
			return err
		}
		next, ev, ok, err := fn(cur)
		if err != nil {
			return domainError{err}
		}
		if !ok {
			result = cur
			return nil
		}
		result = next
		_, err = tx.Exec(ctx, `
			UPDATE companies
			SET name = $2, name_key = $3, description = $4, employees = $5, registered = $6,
				type = $7, version = $8, updated_at = $9
			WHERE id = $1`,
			id, next.Name.String(), next.Name.Key(), nullable(next.Description.String()), next.Employees.Int64(),
			next.Registered, next.Type.String(), next.Version, next.UpdatedAt)
		if err != nil {
			return err
		}
		return s.insertEvent(ctx, tx, ev)
	})
	if err != nil {
		return company.Company{}, err
	}
	return result, nil
}

// Delete implements company.Store.
func (s *Store) Delete(ctx context.Context, id uuid.UUID, fn func(company.Company) (company.Event, error)) error {
	return s.inTx(ctx, func(tx pgx.Tx) error {
		cur, err := lockCompany(ctx, tx, id)
		if err != nil {
			return err
		}
		ev, err := fn(cur)
		if err != nil {
			return domainError{err}
		}
		if _, err := tx.Exec(ctx, "DELETE FROM companies WHERE id = $1", id); err != nil {
			return err
		}
		return s.insertEvent(ctx, tx, ev)
	})
}

// lockCompany reads a company and locks it until the transaction ends. Another
// change of the same company waits here, and then sees the result of this one.
func lockCompany(ctx context.Context, tx pgx.Tx, id uuid.UUID) (company.Company, error) {
	return queryCompany(ctx, tx, selectCompany+" FOR UPDATE", id)
}

// inTx runs fn in a transaction. It commits if fn succeeds and rolls back if
// fn fails, and it returns the errors that company.Store promises.
func (s *Store) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	conn, err := s.acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	err = pgx.BeginFunc(ctx, conn, fn)
	if e, ok := errors.AsType[domainError](err); ok {
		return e.error
	}
	return translate(ctx, err, conn.Conn().IsClosed())
}

// domainError marks an error that comes from the caller's function and not
// from the database. It goes back to the caller unchanged.
type domainError struct{ error }

// acquire takes a connection from the pool. The wait has its own limit, so that
// requests fail fast instead of piling up when the database cannot keep up. The
// limit is not for the queries that follow: they run with the caller's context.
func (s *Store) acquire(ctx context.Context) (*pgxpool.Conn, error) {
	acquireCtx, cancel := context.WithTimeout(ctx, s.acquireTimeout)
	defer cancel()
	conn, err := s.pool.Acquire(acquireCtx)
	if err != nil {
		// Whatever the reason is, the database cannot be used right now.
		return nil, translate(ctx, fmt.Errorf("getting a connection: %w", err), true)
	}
	return conn, nil
}
