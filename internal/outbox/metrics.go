package outbox

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.opentelemetry.io/otel/metric"
)

// Backlog describes the messages that wait in the outbox.
type Backlog struct {
	Count     int64
	OldestAge time.Duration // 0 if nothing waits
}

// metrics reports the state of the relay whenever the metrics are read.
type metrics struct {
	publishErrors metric.Int64Counter
	delivery      metric.Float64Histogram

	mu      sync.Mutex
	leading bool
	backlog *Backlog // nil if it is not known
}

func newMetrics(mp metric.MeterProvider) (*metrics, error) {
	meter := mp.Meter("github.com/innoglobe/xmapi/internal/outbox")
	publishErrors, err1 := meter.Int64Counter("outbox.publish.errors",
		metric.WithDescription("Events that could not be published; each is tried again"))
	// Up to 2 seconds is our goal. The long ones are for the time after an outage.
	delivery, err2 := meter.Float64Histogram("outbox.delivery.duration", metric.WithUnit("s"),
		metric.WithDescription("Time from a change until its event is in Kafka and marked as published"),
		metric.WithExplicitBucketBoundaries(0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 300, 3600))
	leader, err3 := meter.Int64ObservableGauge("outbox.relay.leader",
		metric.WithDescription("1 if this relay is the leader, 0 if it waits"))
	pending, err4 := meter.Int64ObservableGauge("outbox.pending",
		metric.WithDescription("Events that wait to be published, counted up to 10000; only from the leader"))
	oldest, err5 := meter.Float64ObservableGauge("outbox.oldest_pending_age", metric.WithUnit("s"),
		metric.WithDescription("How long the oldest event has been waiting; only from the leader"))
	if err := errors.Join(err1, err2, err3, err4, err5); err != nil {
		return nil, err
	}

	m := &metrics{publishErrors: publishErrors, delivery: delivery}
	_, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		m.mu.Lock()
		defer m.mu.Unlock()
		if !m.leading {
			o.ObserveInt64(leader, 0)
			return nil
		}
		o.ObserveInt64(leader, 1)
		if m.backlog != nil {
			o.ObserveInt64(pending, m.backlog.Count)
			o.ObserveFloat64(oldest, m.backlog.OldestAge.Seconds())
		}
		return nil
	}, leader, pending, oldest)
	return m, err
}

func (m *metrics) addDelivered(ctx context.Context, delays []time.Duration) {
	for _, d := range delays {
		m.delivery.Record(ctx, d.Seconds())
	}
}

func (m *metrics) startLeading() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.leading = true
}

// stopLeading also forgets the backlog. Another relay reports it now, and an
// old number next to the new one would be wrong.
func (m *metrics) stopLeading() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.leading, m.backlog = false, nil
}

func (m *metrics) setBacklog(b Backlog) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.backlog = &b
}
