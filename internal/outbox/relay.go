// Package outbox publishes the events that wait in the outbox. It has the rules
// for order, retries and leadership; the database and the message broker are
// behind two interfaces.
package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/innoglobe/xmapi/internal/config"
)

const (
	leadInterval    = 5 * time.Second  // how often a standby tries to become the leader
	backlogInterval = 10 * time.Second // how often the leader measures the backlog
	cleanupInterval = time.Minute      // how often the leader deletes old events
	minBackoff      = 100 * time.Millisecond
	maxBackoff      = 30 * time.Second
)

// Message is an event that waits in the outbox.
type Message struct {
	ID          int64 // grows with every message of the same key
	Topic       string
	Key         string // messages with the same key must stay in order
	Payload     []byte
	TraceParent string // the trace of the request that made the change, or empty
	TraceState  string
}

// Session is a connection to the outbox. After an error it is closed and
// replaced by a new one.
type Session interface {
	// TryLead reports whether this session is the leader now. Only one session
	// can be, until it is closed or its connection is lost.
	TryLead(ctx context.Context) (bool, error)

	// Pending returns the oldest messages that are not marked as published. It
	// leaves out those with one of the keys in skip.
	Pending(ctx context.Context, skip []string, limit int) ([]Message, error)

	// MarkPublished must fail if this session is not the leader any more. It
	// returns how long each message has waited, in any order.
	MarkPublished(ctx context.Context, ids []int64) (delays []time.Duration, err error)

	// DeletePublished deletes some of the messages that were published longer
	// ago than retention. It reports whether there may be more.
	DeletePublished(ctx context.Context, retention time.Duration) (more bool, err error)

	// Backlog returns how many messages wait, and for how long the oldest one.
	// The count may end at a limit.
	Backlog(ctx context.Context) (Backlog, error)

	Close()
}

// Publisher sends messages to the broker.
type Publisher interface {
	// Publish sends the messages in order and waits for the broker to confirm
	// them. The error at position i belongs to the message at position i.
	Publish(ctx context.Context, msgs []Message) []error
}

// Relay moves messages from the outbox to the broker. Several may run at the
// same time: one is the leader and the others wait to replace it.
type Relay struct {
	cfg         config.Relay
	stopTimeout time.Duration
	connect     func(context.Context) (Session, error)
	publisher   Publisher
	logger      *slog.Logger
	metrics     *metrics

	backlog, cleanup every // when the leader does these
}

// NewRelay returns a relay that opens its sessions with connect. When it is
// stopped, it has stopTimeout to finish the messages it is sending.
func NewRelay(
	cfg config.Relay, stopTimeout time.Duration, connect func(context.Context) (Session, error), publisher Publisher,
	mp metric.MeterProvider, logger *slog.Logger,
) (*Relay, error) {
	m, err := newMetrics(mp)
	if err != nil {
		return nil, fmt.Errorf("creating relay metrics: %w", err)
	}
	return &Relay{
		cfg: cfg, stopTimeout: stopTimeout, connect: connect, publisher: publisher, logger: logger, metrics: m,
		backlog: every{interval: backlogInterval}, cleanup: every{interval: cleanupInterval},
	}, nil
}

// Run publishes messages until ctx ends. If the database or the broker fails it
// tries again, for as long as it takes.
func (r *Relay) Run(ctx context.Context) {
	// The end of ctx must not interrupt a batch, or messages that were sent
	// would not be marked. The batch gets more time, but not without a limit.
	work, abort := context.WithCancel(context.WithoutCancel(ctx))
	defer abort()
	defer context.AfterFunc(ctx, func() { time.AfterFunc(r.stopTimeout, abort) })()

	var retry backoff
	for ctx.Err() == nil {
		err := r.runSession(ctx, work, &retry)
		if err == nil || ctx.Err() != nil {
			continue
		}
		wait := retry.next()
		r.logger.WarnContext(ctx, "relay cannot use the database",
			slog.Any("error", err), retryIn(wait))
		sleep(ctx, wait)
	}
}

// runSession works with one connection until ctx ends or the connection fails.
func (r *Relay) runSession(ctx, work context.Context, retry *backoff) error {
	s, err := r.connect(ctx)
	if err != nil {
		return err
	}
	defer s.Close()
	for {
		leader, err := s.TryLead(ctx)
		if err != nil {
			return err
		}
		if leader {
			break
		}
		retry.reset()
		if !sleep(ctx, leadInterval) {
			return nil
		}
	}

	r.logger.InfoContext(ctx, "relay is the leader")
	r.metrics.startLeading()
	defer r.metrics.stopLeading()
	return r.lead(ctx, work, s, retry)
}

// lead publishes messages, batch by batch. It returns an error only if the
// database failed; if the broker fails, the relay stays the leader and waits.
//
// It resets reconnect only after messages were marked or when none are waiting.
// If they could be sent but not marked, each new session would send them again,
// so the sessions must get rare.
func (r *Relay) lead(ctx, work context.Context, s Session, reconnect *backoff) error {
	var held heldKeys
	for ctx.Err() == nil {
		retrying := held.release(r.cfg.BatchSize)
		msgs, err := s.Pending(work, held.keys, r.cfg.BatchSize)
		if err != nil {
			return err
		}
		var wait time.Duration
		if len(msgs) == 0 {
			reconnect.reset()
			wait = held.limit(r.cfg.PollInterval)
		} else {
			res := split(msgs, r.publisher.Publish(work, msgs))
			if len(res.published) > 0 {
				delays, err := s.MarkPublished(work, res.published)
				if err != nil {
					return err
				}
				r.metrics.addDelivered(work, delays)
				reconnect.reset()
			}
			next := held.add(res.brokenKeys)
			if res.failed > 0 {
				r.metrics.publishErrors.Add(ctx, int64(res.failed))
				r.logger.WarnContext(ctx, "events could not be published",
					slog.Int("failed", res.failed), slog.Any("error", res.cause), retryIn(next))
			}
			// If nothing gets through, the broker is probably down. But a second try
			// says nothing about the messages that were not in it.
			if len(res.published) == 0 && !retrying {
				wait = next
			}
		}
		if ctx.Err() == nil {
			if err := r.maintain(work, s); err != nil {
				return err
			}
		}
		sleep(ctx, wait)
	}
	return nil
}

// maintain does what is less important than the messages, so it comes after a
// batch. If it fails, the next session does not begin with it again.
func (r *Relay) maintain(ctx context.Context, s Session) error {
	if r.backlog.due() {
		b, err := s.Backlog(ctx)
		if err != nil {
			return err
		}
		r.metrics.setBacklog(b)
	}
	if r.cleanup.due() {
		more, err := s.DeletePublished(ctx, r.cfg.Retention)
		if err != nil {
			return err
		}
		if more {
			r.cleanup.reset()
		}
	}
	return nil
}

// result is what became of a batch.
type result struct {
	published  []int64  // the messages that may be marked as published
	brokenKeys []string // the keys of the messages that failed
	failed     int
	cause      error // the first one
}

// split sorts the messages of a batch. A message that follows a failed one with
// the same key does not count as published, even if it was sent: the failed one
// will be sent again, and what follows it must then follow it again.
func split(msgs []Message, errs []error) result {
	res := result{published: make([]int64, 0, len(msgs))}
	broken := make(map[string]bool)
	for i, m := range msgs {
		switch {
		case errs[i] != nil:
			res.failed++
			if res.cause == nil {
				res.cause = errs[i]
			}
			if !broken[m.Key] {
				broken[m.Key] = true
				res.brokenKeys = append(res.brokenKeys, m.Key)
			}
		case !broken[m.Key]:
			res.published = append(res.published, m.ID)
		}
	}
	return res
}

// heldKeys are the keys with a message that could not be sent. The relay leaves
// them out, so that the other messages do not have to wait for them.
type heldKeys struct {
	keys    []string // a queue: a key that fails again goes to the end
	backoff backoff
	retryAt time.Time // zero if no try is planned
}

// release lets the first keys go if it is time to try them again. It reports
// whether it did.
func (h *heldKeys) release(limit int) bool {
	if len(h.keys) == 0 || time.Now().Before(h.retryAt) {
		return false
	}
	h.keys = h.keys[min(limit, len(h.keys)):]
	h.retryAt = time.Time{}
	return true
}

// add adds the keys that failed in a batch, if any, and returns how long it is
// until the next try. A new failure does not change a try that is planned, or
// new failures could put it off for ever.
func (h *heldKeys) add(keys []string) time.Duration {
	h.keys = append(h.keys, keys...)
	if len(h.keys) == 0 {
		h.backoff.reset()
	}
	if len(keys) > 0 && h.retryAt.IsZero() {
		h.retryAt = time.Now().Add(h.backoff.next())
	}
	return max(0, time.Until(h.retryAt))
}

// limit shortens a wait that would end after the next try is due.
func (h *heldKeys) limit(wait time.Duration) time.Duration {
	if len(h.keys) == 0 {
		return wait
	}
	return min(wait, time.Until(h.retryAt))
}

// retryIn is a log attribute. A slog.Duration would be a number of nanoseconds.
func retryIn(wait time.Duration) slog.Attr {
	return slog.String("retry_in", wait.Round(time.Millisecond).String())
}

// backoff makes each wait about twice as long as the one before.
type backoff struct{ failures int }

func (b *backoff) reset() { b.failures = 0 }

// next returns a random time in the upper half of the current limit, so that
// several relays do not all try again at the same moment.
func (b *backoff) next() time.Duration {
	limit := maxBackoff
	if d := minBackoff << b.failures; d < maxBackoff {
		limit = d
		b.failures++
	}
	return limit/2 + rand.N(limit/2) //nolint:gosec // nothing secret depends on it
}

// every tells when something that happens regularly is due.
type every struct {
	interval time.Duration
	last     time.Time
}

func (e *every) reset() { e.last = time.Time{} }

func (e *every) due() bool {
	if !e.last.IsZero() && time.Since(e.last) < e.interval {
		return false
	}
	e.last = time.Now()
	return true
}

// sleep waits and reports whether it was not interrupted by the end of ctx.
func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
