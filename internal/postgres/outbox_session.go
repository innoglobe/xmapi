package postgres

import (
	"context"
	"fmt"
	"maps"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/innoglobe/xmapi/internal/config"
	"github.com/innoglobe/xmapi/internal/outbox"
)

const (
	// relayLock is the advisory lock of the leader. Any number works that
	// nothing else in this database uses.
	relayLock = 7_319_402_118

	// sessionTimeout limits every statement of the relay. Without it, a broken
	// network could block the relay for ever.
	sessionTimeout = 5 * time.Second

	// deleteLimit is how many old events one call looks at.
	deleteLimit = 1000
)

// OutboxSession is the outbox.Session in PostgreSQL. It has its own connection
// and not one from the pool, because the lock belongs to the connection: if the
// connection is lost, the lock is free and nothing can be marked through it.
type OutboxSession struct {
	conn *pgx.Conn
}

var _ outbox.Session = (*OutboxSession)(nil)

// OpenOutboxSession connects to the database. The caller must close the session.
func OpenOutboxSession(ctx context.Context, cfg config.Database) (*OutboxSession, error) {
	connConfig, err := pgx.ParseConfig(connString(cfg))
	if err != nil {
		return nil, fmt.Errorf("reading database settings: %w", err)
	}
	maps.Copy(connConfig.RuntimeParams, map[string]string{
		"application_name": "xmapi-relay",
		// The server checks if the relay is still there. If its machine
		// disappears, the lock is free after about 25 seconds, not two hours.
		"tcp_keepalives_idle":     "10",
		"tcp_keepalives_interval": "5",
		"tcp_keepalives_count":    "3",
		"tcp_user_timeout":        "15000",
	})
	// On a standby the relay could read events and send them, but not mark them.
	connConfig.ValidateConnect = pgconn.ValidateConnectTargetSessionAttrsReadWrite
	conn, err := pgx.ConnectConfig(ctx, connConfig)
	if err != nil {
		return nil, fmt.Errorf("connecting the relay: %w", err)
	}
	return &OutboxSession{conn: conn}, nil
}

// Close implements outbox.Session. It also gives the lock back.
func (s *OutboxSession) Close() {
	// It must work after a shutdown has begun, so it does not take a context.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = s.conn.Close(ctx) // the server notices a lost connection by itself
}

// TryLead implements outbox.Session.
func (s *OutboxSession) TryLead(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, sessionTimeout)
	defer cancel()
	var leader bool
	if err := s.conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", relayLock).Scan(&leader); err != nil {
		return false, fmt.Errorf("taking the relay lock: %w", err)
	}
	return leader, nil
}

// Pending implements outbox.Session. It always starts from the oldest event and
// does not remember a position: an event can be committed after one with a
// higher ID, and would then be skipped.
func (s *OutboxSession) Pending(ctx context.Context, limit int) ([]outbox.Message, error) {
	ctx, cancel := context.WithTimeout(ctx, sessionTimeout)
	defer cancel()
	rows, err := s.conn.Query(ctx, `
		SELECT id, topic, msg_key, payload, coalesce(traceparent, ''), coalesce(tracestate, '')
		FROM outbox
		WHERE published_at IS NULL
		ORDER BY id
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("reading pending events: %w", err)
	}
	msgs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[outbox.Message])
	if err != nil {
		return nil, fmt.Errorf("reading pending events: %w", err)
	}
	return msgs, nil
}

// MarkPublished implements outbox.Session. The database measures how long the
// events have waited, because the clocks of two machines never quite agree.
func (s *OutboxSession) MarkPublished(ctx context.Context, ids []int64) ([]time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, sessionTimeout)
	defer cancel()
	rows, err := s.conn.Query(ctx, `
		UPDATE outbox
		SET published_at = now()
		WHERE id = ANY($1)
		RETURNING published_at - created_at`, ids)
	if err != nil {
		return nil, fmt.Errorf("marking published events: %w", err)
	}
	delays, err := pgx.CollectRows(rows, pgx.RowTo[time.Duration])
	if err != nil {
		return nil, fmt.Errorf("marking published events: %w", err)
	}
	return delays, nil
}

// DeletePublished implements outbox.Session. The age is checked after the oldest
// rows are chosen. Together with the choice, it would make PostgreSQL read the
// whole table when nothing is old.
func (s *OutboxSession) DeletePublished(ctx context.Context, retention time.Duration) (more bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, sessionTimeout)
	defer cancel()
	tag, err := s.conn.Exec(ctx, `
		DELETE FROM outbox
		WHERE id IN (
			SELECT id
			FROM (SELECT id, published_at FROM outbox ORDER BY id LIMIT $1) AS oldest
			WHERE published_at < now() - $2::interval
		)`, deleteLimit, retention)
	if err != nil {
		return false, fmt.Errorf("deleting old events: %w", err)
	}
	return tag.RowsAffected() > 0, nil // an event that was never published can be among the oldest
}

// Backlog implements outbox.Session.
func (s *OutboxSession) Backlog(ctx context.Context) (outbox.Backlog, error) {
	ctx, cancel := context.WithTimeout(ctx, sessionTimeout)
	defer cancel()
	var b outbox.Backlog
	err := s.conn.QueryRow(ctx, `
		SELECT count(*), coalesce(now() - min(created_at), '0')
		FROM outbox
		WHERE published_at IS NULL`).Scan(&b.Count, &b.OldestAge)
	if err != nil {
		return outbox.Backlog{}, fmt.Errorf("measuring the backlog: %w", err)
	}
	return b, nil
}
