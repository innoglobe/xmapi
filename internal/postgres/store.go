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
	"golang.org/x/time/rate"

	"github.com/innoglobe/xmapi/internal/company"
	"github.com/innoglobe/xmapi/internal/config"
)

// Store is the company.Store in PostgreSQL. Every change is one transaction
// that writes the company and its event. It is safe for concurrent use.
type Store struct {
	pool       *pgxpool.Pool
	cfg        config.Database
	topic      string
	propagator propagation.TextMapPropagator
	reset      *rate.Sometimes // limits how often all connections are replaced
}

var _ company.Store = (*Store)(nil)

// NewStore returns a store that uses the given pool and the time limits of cfg.
// The events go into the outbox with the topic they are for, and with the trace
// of the request, which the propagator writes.
func NewStore(
	pool *pgxpool.Pool, cfg config.Database, topic string, propagator propagation.TextMapPropagator,
) *Store {
	return &Store{
		pool: pool, cfg: cfg, topic: topic, propagator: propagator,
		reset: &rate.Sometimes{Interval: time.Second},
	}
}

// Get implements company.Store.
func (s *Store) Get(ctx context.Context, id uuid.UUID) (company.Company, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return company.Company{}, err
	}
	defer conn.Release()
	queryCtx, cancel := s.withQueryLimit(ctx)
	defer cancel()
	c, err := queryCompany(queryCtx, conn, selectCompany, id)
	if err != nil {
		return company.Company{}, translate(ctx, err, conn.Conn().IsClosed())
	}
	return c, nil
}

// Create implements company.Store.
func (s *Store) Create(ctx context.Context, c company.Company, ev company.Event) error {
	return s.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		return s.changeWithEvent(ctx, tx, ev, `
			INSERT INTO companies (id, name, name_key, description, employees, registered, type,
				version, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
			c.ID, c.Name.String(), c.Name.Key(), nullable(c.Description.String()), c.Employees.Int64(),
			c.Registered, c.Type.String(), c.Version, c.CreatedAt, c.UpdatedAt)
	})
}

// Update implements company.Store.
func (s *Store) Update(
	ctx context.Context, id uuid.UUID,
	fn func(company.Company) (company.Company, company.Event, bool, error),
) (company.Company, error) {
	var result company.Company
	err := s.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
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
		return s.changeWithEvent(ctx, tx, ev, `
			UPDATE companies
			SET name = $2, name_key = $3, description = $4, employees = $5, registered = $6,
				type = $7, version = $8, updated_at = $9
			WHERE id = $1`,
			id, next.Name.String(), next.Name.Key(), nullable(next.Description.String()), next.Employees.Int64(),
			next.Registered, next.Type.String(), next.Version, next.UpdatedAt)
	})
	if err != nil {
		return company.Company{}, err
	}
	return result, nil
}

// Delete implements company.Store.
func (s *Store) Delete(ctx context.Context, id uuid.UUID, fn func(company.Company) (company.Event, error)) error {
	return s.inTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		cur, err := lockCompany(ctx, tx, id)
		if err != nil {
			return err
		}
		ev, err := fn(cur)
		if err != nil {
			return domainError{err}
		}
		return s.changeWithEvent(ctx, tx, ev, "DELETE FROM companies WHERE id = $1", id)
	})
}

// lockCompany reads a company and locks it until the transaction ends. Another
// change of the same company waits here, and then sees the result of this one.
func lockCompany(ctx context.Context, tx pgx.Tx, id uuid.UUID) (company.Company, error) {
	return queryCompany(ctx, tx, selectCompany+" FOR UPDATE", id)
}

// inTx runs fn in a transaction. It commits if fn succeeds and rolls back if
// fn fails, and it returns the errors that company.Store promises.
func (s *Store) inTx(ctx context.Context, fn func(context.Context, pgx.Tx) error) error {
	conn, err := s.acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	txCtx, cancel := s.withQueryLimit(ctx)
	defer cancel()
	err = pgx.BeginFunc(txCtx, conn, func(tx pgx.Tx) error { return fn(txCtx, tx) })
	if e, ok := errors.AsType[domainError](err); ok {
		return e.error
	}
	if isReadOnly(err) {
		// The other connections, also those of the reads, are to the same server.
		// New ones find the new primary, but maybe only after some time. Until
		// then, not every change that fails may close the connections of the reads.
		s.reset.Do(s.pool.Reset)
	}
	return translate(ctx, err, conn.Conn().IsClosed())
}

// domainError marks an error that comes from the caller's function and not
// from the database. It goes back to the caller unchanged.
type domainError struct{ error }

// acquire takes a connection from the pool. The wait has its own limit, so that
// requests fail fast instead of piling up when the database cannot keep up. The
// limit is not for the queries that follow: they have withQueryLimit.
func (s *Store) acquire(ctx context.Context) (*pgxpool.Conn, error) {
	acquireCtx, cancel := context.WithTimeout(ctx, s.cfg.AcquireTimeout)
	defer cancel()
	conn, err := s.pool.Acquire(acquireCtx)
	if err != nil {
		// Whatever the reason is, the database cannot be used right now.
		return nil, translate(ctx, fmt.Errorf("getting a connection: %w", err), true)
	}
	return conn, nil
}

// withQueryLimit limits all statements of a call together.
func (s *Store) withQueryLimit(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, s.cfg.QueryLimit())
}
