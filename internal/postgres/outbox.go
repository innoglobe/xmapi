package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/propagation"

	"github.com/innoglobe/xmapi/internal/cloudevent"
	"github.com/innoglobe/xmapi/internal/company"
)

// insertEvent adds the event to the outbox, in the transaction of the change.
// It also stores the trace of the request, which would otherwise be lost,
// because the event is published later by another part of the service.
func (s *Store) insertEvent(ctx context.Context, tx pgx.Tx, ev company.Event) error {
	payload, err := cloudevent.Encode(ev)
	if err != nil {
		return err
	}
	traceContext := propagation.MapCarrier{}
	s.propagator.Inject(ctx, traceContext)
	// The company ID as the key keeps the events of one company in order.
	_, err = tx.Exec(ctx, `
		INSERT INTO outbox (event_id, topic, msg_key, payload, traceparent, tracestate)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		ev.ID, s.topic, ev.CompanyID.String(), payload,
		nullable(traceContext.Get("traceparent")), nullable(traceContext.Get("tracestate")))
	return err
}
