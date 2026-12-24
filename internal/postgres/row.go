package postgres

import (
	"context"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/innoglobe/xmapi/internal/company"
)

// companyRow is one row of the companies table.
type companyRow struct {
	ID          uuid.UUID `db:"id"`
	Name        string    `db:"name"`
	Description *string   `db:"description"` // nil if there is none
	Employees   int64     `db:"amount_of_employees"`
	Registered  bool      `db:"registered"`
	Type        string    `db:"type"`
	Version     int64     `db:"version"`
	CreatedAt   time.Time `db:"created_at"`
	UpdatedAt   time.Time `db:"updated_at"`
}

// selectCompany names the columns instead of using *, so that a migration can
// add one while an older version of the service is still running.
const selectCompany = `
	SELECT id, name, description, amount_of_employees, registered, type, version, created_at, updated_at
	FROM companies
	WHERE id = $1`

// querier is a connection or a transaction.
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func queryCompany(ctx context.Context, q querier, sql string, id uuid.UUID) (company.Company, error) {
	rows, err := q.Query(ctx, sql, id)
	if err != nil {
		return company.Company{}, err
	}
	r, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[companyRow])
	if err != nil {
		return company.Company{}, err
	}
	var description string
	if r.Description != nil {
		description = *r.Description
	}
	// pgx returns times in the local time zone.
	return company.Rehydrate(r.ID, r.Name, description, r.Employees, r.Registered, r.Type,
		r.Version, r.CreatedAt.UTC(), r.UpdatedAt.UTC())
}

// nullable stores an empty string as NULL.
func nullable(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
