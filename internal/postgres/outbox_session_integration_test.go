//go:build integration

package postgres

import (
	"context"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/innoglobe/xmapi/internal/config"
	"github.com/innoglobe/xmapi/internal/outbox"
	"github.com/innoglobe/xmapi/internal/testenv"
)

func openSession(t *testing.T, cfg config.Database) *OutboxSession {
	t.Helper()
	s, err := OpenOutboxSession(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func tryLead(t *testing.T, s *OutboxSession) bool {
	t.Helper()
	leader, err := s.TryLead(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return leader
}

func pendingIDs(t *testing.T, s *OutboxSession, limit int) []int64 {
	t.Helper()
	msgs, err := s.Pending(t.Context(), nil, limit)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]int64, len(msgs))
	for i, m := range msgs {
		ids[i] = m.ID
	}
	return ids
}

// insertEvents adds rows with the IDs 1 to n that were created an hour ago.
const insertEvents = `
	INSERT INTO outbox (id, event_id, topic, msg_key, payload, created_at) OVERRIDING SYSTEM VALUE
	SELECT n, uuidv7(), 'topic', 'key ' || n, '{"b": 1, "a": 2}', now() - interval '1 hour'
	FROM generate_series(1, $1::int) AS n`

func TestOnlyOneSessionLeads(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	first, second := openSession(t, cfg), openSession(t, cfg)
	if !tryLead(t, first) || tryLead(t, second) {
		t.Fatal("want the first session to lead, and only that one")
	}
	first.Close()
	// The server releases the lock a moment after the connection is closed.
	for deadline := time.Now().Add(5 * time.Second); !tryLead(t, second); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the second session never became the leader")
		}
	}
	if _, err := first.MarkPublished(t.Context(), []int64{1}); err == nil {
		t.Error("the old leader could still mark events")
	}
}

// The server must know these settings, because it is the one to notice that the
// machine of the leader has disappeared.
func TestSessionSettings(t *testing.T) {
	t.Parallel()
	s := openSession(t, server.NewDatabase(t))
	if s.timeout != 5*time.Second {
		t.Errorf("a call may take %v, want 5s", s.timeout)
	}
	for setting, want := range map[string]string{
		"application_name":        "xmapi-relay",
		"tcp_keepalives_idle":     "10",
		"tcp_keepalives_interval": "5",
		"tcp_keepalives_count":    "3",
		"tcp_user_timeout":        "15000",
	} {
		var got string
		if err := s.conn.QueryRow(t.Context(), "SELECT current_setting($1)", setting).Scan(&got); err != nil || got != want {
			t.Errorf("%s = %q, %v; want %q", setting, got, err, want)
		}
	}
}

func TestPendingAndMarkPublished(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	s, conn := openSession(t, cfg), testenv.Connect(t, cfg)
	testenv.Exec(t, conn, insertEvents, 5)
	testenv.Exec(t, conn, "UPDATE outbox SET traceparent = 'parent', tracestate = 'state' WHERE id = 2")

	msgs, err := s.Pending(t.Context(), nil, 2)
	if err != nil {
		t.Fatal(err)
	}
	want := []outbox.Message{
		{ID: 1, Topic: "topic", Key: "key 1", Payload: []byte(`{"b": 1, "a": 2}`)},
		{ID: 2, Topic: "topic", Key: "key 2", Payload: []byte(`{"b": 1, "a": 2}`), TraceParent: "parent", TraceState: "state"},
	}
	if !slices.EqualFunc(msgs, want, func(a, b outbox.Message) bool {
		payloads := string(a.Payload) == string(b.Payload)
		a.Payload, b.Payload = nil, nil
		return payloads && a.ID == b.ID && a.Topic == b.Topic && a.Key == b.Key &&
			a.TraceParent == b.TraceParent && a.TraceState == b.TraceState
	}) {
		t.Errorf("Pending =\n%+v, want\n%+v", msgs, want)
	}

	testenv.Exec(t, conn, "UPDATE outbox SET created_at = now() - interval '25 hours' WHERE id = 3")
	delays, err := s.MarkPublished(t.Context(), []int64{1, 3, 4})
	if err != nil {
		t.Fatal(err)
	}
	for i := range delays {
		delays[i] = delays[i].Truncate(time.Hour)
	}
	slices.Sort(delays)
	if want := []time.Duration{time.Hour, time.Hour, 25 * time.Hour}; !slices.Equal(delays, want) {
		t.Errorf("delays = %v, want %v", delays, want)
	}
	if got, want := pendingIDs(t, s, 10), []int64{2, 5}; !slices.Equal(got, want) {
		t.Errorf("pending = %v, want %v", got, want)
	}
	// The limit counts only what is left.
	msgs, err = s.Pending(t.Context(), []string{"key 1", "key 2"}, 1)
	if err != nil || len(msgs) != 1 || msgs[0].ID != 5 {
		t.Errorf("Pending without key 2 = %+v, %v; want message 5", msgs, err)
	}
}

// IDs are given out before the commit. Here event 1 is committed after event 2
// was already published, and must not be skipped.
func TestPendingFindsLateCommits(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	s, slow, fast := openSession(t, cfg), testenv.Connect(t, cfg), testenv.Connect(t, cfg)
	const insert = "INSERT INTO outbox (event_id, topic, msg_key, payload) VALUES (uuidv7(), 't', 'k', '{}')"
	testenv.Exec(t, slow, "BEGIN")
	testenv.Exec(t, slow, insert)
	testenv.Exec(t, fast, insert)

	if got, want := pendingIDs(t, s, 10), []int64{2}; !slices.Equal(got, want) {
		t.Fatalf("pending = %v, want %v", got, want)
	}
	if _, err := s.MarkPublished(t.Context(), []int64{2}); err != nil {
		t.Fatal(err)
	}
	testenv.Exec(t, slow, "COMMIT")
	if got, want := pendingIDs(t, s, 10), []int64{1}; !slices.Equal(got, want) {
		t.Errorf("pending = %v, want %v", got, want)
	}
}

func TestDeletePublished(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	s, conn := openSession(t, cfg), testenv.Connect(t, cfg)
	testenv.Exec(t, conn, insertEvents, 3500)
	// 1 to 1200 could never be sent, for example because their topic is gone. They
	// must not keep the cleanup from what is behind them. Neither must 1201, which
	// was sent late. 1202 to 2700 are old, 2701 to 2900 are new, and the rest still
	// waits.
	testenv.Exec(t, conn, "UPDATE outbox SET published_at = now() - interval '8 days' WHERE id BETWEEN 1202 AND 2700")
	testenv.Exec(t, conn, "UPDATE outbox SET published_at = now() - interval '6 days' WHERE id = 1201 OR id BETWEEN 2701 AND 2900")

	for i, want := range []struct {
		more bool
		left int
	}{{true, 2501}, {true, 2001}, {false, 2001}} {
		more, err := s.DeletePublished(t.Context(), 7*24*time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if left := testenv.QueryInt(t, conn, "SELECT count(*) FROM outbox"); more != want.more || left != want.left {
			t.Errorf("call %d: more = %t, %d rows left; want %t and %d", i+1, more, left, want.more, want.left)
		}
	}
}

// The relay can leave out as many as 100,000 companies. Without the hash table,
// PostgreSQL would compare each event with each of them, which takes minutes.
func TestPendingSkipsManyKeys(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	testenv.Exec(t, testenv.Connect(t, cfg), "ALTER DATABASE "+cfg.Name+" SET work_mem = '1MB'") // must not matter
	s := openSession(t, cfg)
	keys := make([]string, 100_000)
	for i := range keys {
		keys[i] = uuid.NewV7().String()
	}
	rows, err := s.conn.Query(t.Context(), "EXPLAIN "+pendingQuery, keys, 100)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if text := strings.Join(plan, "\n"); err != nil || !strings.Contains(text, "hashed") || strings.Contains(text, "Sort") {
		t.Errorf("the events are read like this, %v:\n%s", err, text[:min(len(text), 2000)])
	}
}

// The network is cut or the database freezes. Every call must end by itself, or
// the relay would hang and no other one could take over.
func TestSessionWithoutAnswer(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	for name, call := range map[string]func(context.Context, *OutboxSession) error{
		"TryLead": func(ctx context.Context, s *OutboxSession) error {
			_, err := s.TryLead(ctx)
			return err
		},
		"Pending": func(ctx context.Context, s *OutboxSession) error {
			_, err := s.Pending(ctx, nil, 10)
			return err
		},
		"MarkPublished": func(ctx context.Context, s *OutboxSession) error {
			_, err := s.MarkPublished(ctx, []int64{1})
			return err
		},
		"DeletePublished": func(ctx context.Context, s *OutboxSession) error {
			_, err := s.DeletePublished(ctx, time.Hour)
			return err
		},
		"Backlog": func(ctx context.Context, s *OutboxSession) error {
			_, err := s.Backlog(ctx)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var silent atomic.Bool
			connConfig := testenv.Connect(t, cfg).Config()
			connConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
				conn, err := new(net.Dialer).DialContext(ctx, network, addr)
				return silentConn{conn, &silent}, err
			}
			conn, err := pgx.ConnectConfig(t.Context(), connConfig)
			if err != nil {
				t.Fatal(err)
			}
			s := &OutboxSession{conn: conn, timeout: 200 * time.Millisecond}
			defer s.Close()
			silent.Store(true)
			start := time.Now()
			err = call(t.Context(), s)
			if took := time.Since(start); err == nil || took > 2*time.Second {
				t.Errorf("the call ended with %v after %v, want an error after %v", err, took, s.timeout)
			}
		})
	}
}

func TestBacklog(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	s, conn := openSession(t, cfg), testenv.Connect(t, cfg)
	if b, err := s.Backlog(t.Context()); err != nil || b != (outbox.Backlog{}) {
		t.Errorf("empty outbox: Backlog = %+v, %v; want zero", b, err)
	}
	testenv.Exec(t, conn, insertEvents, 3)
	testenv.Exec(t, conn, "UPDATE outbox SET published_at = now(), created_at = now() - interval '1 day' WHERE id = 1")
	b, err := s.Backlog(t.Context())
	if err != nil || b.Count != 2 || b.OldestAge < time.Hour || b.OldestAge > time.Hour+time.Minute {
		t.Errorf("Backlog = %+v, %v; want 2 events and about an hour", b, err)
	}
	// Counting millions of events would take longer than the query may.
	testenv.Exec(t, conn, "DELETE FROM outbox")
	testenv.Exec(t, conn, insertEvents, 10_001)
	if b, err = s.Backlog(t.Context()); err != nil || b.Count != 10_000 {
		t.Errorf("Backlog = %+v, %v; want the count to end at 10000", b, err)
	}
	// With a sort, PostgreSQL would read all of them in spite of the limit.
	rows, err := s.conn.Query(t.Context(), "EXPLAIN "+backlogQuery, backlogLimit)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if text := strings.Join(plan, "\n"); err != nil || !strings.Contains(text, "outbox_pending_idx") || strings.Contains(text, "Sort") {
		t.Errorf("the backlog is counted like this, %v:\n%s", err, text)
	}
}
