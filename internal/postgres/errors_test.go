package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/innoglobe/xmapi/internal/company"
)

func TestTranslate(t *testing.T) {
	t.Parallel()
	pgErr := func(code, constraint string) error {
		return fmt.Errorf("query: %w", &pgconn.PgError{Code: code, ConstraintName: constraint})
	}
	active := t.Context()
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	unexpected := errors.New("unexpected")

	tests := []struct {
		name     string
		ctx      context.Context //nolint:containedctx // it is the input
		err      error
		connLost bool
		want     error // nil means that the error must not change
	}{
		{name: "no error", ctx: active},
		{name: "no error, but the caller is gone", ctx: cancelled},
		{name: "no rows", ctx: active, err: pgx.ErrNoRows, want: company.ErrNotFound},
		{name: "name taken", ctx: active, err: pgErr("23505", "companies_name_key_uniq"), want: company.ErrNameTaken},
		{name: "other unique constraint", ctx: active, err: pgErr("23505", "outbox_event_id_key")},
		{name: "check constraint", ctx: active, err: pgErr("23514", "companies_name_check")},
		{name: "mistake in the SQL", ctx: active, err: pgErr("42601", "")},
		{name: "unexpected error", ctx: active, err: unexpected},
		{name: "lock timeout", ctx: active, err: pgErr("55P03", ""), want: company.ErrUnavailable},
		{name: "deadlock", ctx: active, err: pgErr("40P01", ""), want: company.ErrUnavailable},
		{name: "statement timeout", ctx: active, err: pgErr("57014", ""), want: company.ErrUnavailable},
		{name: "too many connections", ctx: active, err: pgErr("53300", ""), want: company.ErrUnavailable},
		{name: "disk full", ctx: active, err: pgErr("53100", ""), want: company.ErrUnavailable},
		{name: "out of memory", ctx: active, err: pgErr("53200", ""), want: company.ErrUnavailable},
		{name: "conflict on a standby", ctx: active, err: pgErr("40001", ""), want: company.ErrUnavailable},
		{name: "server stops", ctx: active, err: pgErr("57P01", ""), want: company.ErrUnavailable},
		{name: "server crashed", ctx: active, err: pgErr("57P02", ""), want: company.ErrUnavailable},
		{name: "server starts", ctx: active, err: pgErr("57P03", ""), want: company.ErrUnavailable},
		{name: "read-only after a failover", ctx: active, err: pgErr("25006", ""), want: company.ErrUnavailable},
		{name: "connection exception", ctx: active, err: pgErr("08006", ""), want: company.ErrUnavailable},
		{name: "connection lost", ctx: active, err: io.ErrUnexpectedEOF, connLost: true, want: company.ErrUnavailable},
		{name: "our time limit", ctx: active, err: context.DeadlineExceeded, connLost: true, want: company.ErrUnavailable},
		{name: "caller is gone", ctx: cancelled, err: context.Canceled, want: context.Canceled},
		{name: "caller is gone, connection lost", ctx: cancelled, err: io.EOF, connLost: true, want: context.Canceled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := translate(tt.ctx, tt.err, tt.connLost)
			if tt.want == nil {
				if got != tt.err { //nolint:errorlint // it must be the same error, not a wrapped one
					t.Errorf("translate = %v, want the error unchanged", got)
				}
				return
			}
			for _, err := range []error{
				company.ErrNotFound, company.ErrNameTaken, company.ErrUnavailable, context.Canceled, context.DeadlineExceeded,
			} {
				if is := errors.Is(got, err); is != (err == tt.want) { //nolint:errorlint // compares the test's own values
					t.Errorf("translate = %v; is %q: %t", got, err, is)
				}
			}
		})
	}
}
