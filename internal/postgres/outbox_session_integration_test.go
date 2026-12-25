//go:build integration

package postgres

import (
	"slices"
	"strings"
	"testing"
	"time"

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
	testenv.Exec(t, conn, insertEvents, 1500)
	// 1 to 1200 are old, 1201 to 1400 are new, and the rest was never published.
	// Neither was 7, which must not keep the cleanup from going on behind it.
	testenv.Exec(t, conn, "UPDATE outbox SET published_at = now() - interval '8 days' WHERE id <= 1200 AND id <> 7")
	testenv.Exec(t, conn, "UPDATE outbox SET published_at = now() - interval '6 days' WHERE id BETWEEN 1201 AND 1400")

	for i, want := range []struct {
		more bool
		left int
	}{{true, 501}, {true, 301}, {false, 301}} {
		more, err := s.DeletePublished(t.Context(), 7*24*time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if left := testenv.QueryInt(t, conn, "SELECT count(*) FROM outbox"); more != want.more || left != want.left {
			t.Errorf("call %d: more = %t, %d rows left; want %t and %d", i+1, more, left, want.more, want.left)
		}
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
