package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/innoglobe/xmapi/internal/company"
)

const readOnly = "25006" // read_only_sql_transaction

// translate turns an error of the database into the error that company.Store
// promises. connLost says that the connection was closed by the failure.
// Everything unexpected, such as a mistake in our SQL, stays as it is.
func translate(ctx context.Context, err error, connLost bool) error {
	switch pgErr, isPgErr := errors.AsType[*pgconn.PgError](err); {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		// The caller gave up. That also breaks the connection, but it does not
		// mean that the database has a problem.
		return fmt.Errorf("%w: %w", ctx.Err(), err)
	case errors.Is(err, pgx.ErrNoRows):
		return company.ErrNotFound
	case isPgErr && pgErr.Code == "23505" && pgErr.ConstraintName == "companies_name_key_uniq":
		return company.ErrNameTaken
	case isPgErr && isTemporary(pgErr.Code), connLost:
		// Only the text of the cause is kept. If our own time limit was the
		// cause, the error must not look as if the caller ran out of time.
		return fmt.Errorf("%w: %s", company.ErrUnavailable, err.Error())
	default:
		return err
	}
}

// isReadOnly reports whether the server has refused a change because it is a
// standby. After a failover, the old primary can be one.
func isReadOnly(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && pgErr.Code == readOnly
}

// isTemporary reports whether the same request may succeed a little later.
func isTemporary(code string) bool {
	switch code {
	case "55P03", // lock_not_available, from lock_timeout
		"40P01", // deadlock_detected
		"40001", // serialization_failure, from a standby
		"57014", // query_canceled, from statement_timeout
		"57P01", // admin_shutdown
		"57P02", // crash_shutdown
		"57P03", // cannot_connect_now, while the server starts
		readOnly:
		return true
	default:
		return strings.HasPrefix(code, "08") || // connection exceptions
			strings.HasPrefix(code, "53") // no connection, memory or disk space left
	}
}
