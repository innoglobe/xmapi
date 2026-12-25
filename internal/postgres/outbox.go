package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/propagation"

	"github.com/innoglobe/xmapi/internal/cloudevent"
	"github.com/innoglobe/xmapi/internal/company"
)

// changeWithEvent runs the statement that changes a company and adds the event
// to the outbox. Both go to the database together, which saves one round trip
// while the company is locked.
//
// The outbox also gets the trace of the request. It would otherwise be lost,
// because the event is published later by another part of the service.
func (s *Store) changeWithEvent(ctx context.Context, tx pgx.Tx, ev company.Event, sql string, args ...any) error {
	payload, err := cloudevent.Encode(ev)
	if err != nil {
		return err
	}
	traceContext := propagation.MapCarrier{}
	s.propagator.Inject(ctx, traceContext)
	var batch pgx.Batch
	batch.Queue(sql, args...)
	// The company ID as the key keeps the events of one company in order.
	batch.Queue(`
		INSERT INTO outbox (event_id, topic, msg_key, payload, traceparent, tracestate)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		ev.ID, s.topic, ev.CompanyID.String(), payload,
		nullable(traceContext.Get("traceparent")), nullable(traceContext.Get("tracestate")))
	return tx.SendBatch(ctx, &batch).Close() // the error of the first statement that failed
}
