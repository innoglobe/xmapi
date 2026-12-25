package outbox

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"log/slog"
	"maps"
	"math/rand/v2"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	noopmetric "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/innoglobe/xmapi/internal/config"
)

const stopTimeout = 5 * time.Second

var errDown = errors.New("connection refused")

// database is an outbox in memory, shared by the sessions of a test.
type database struct {
	mu       sync.Mutex
	waiting  []Message
	marked   []int64
	leader   *session
	open     int            // sessions that are not closed
	connects int            // attempts to connect
	fail     map[string]int // how many of the next calls of a method fail
	cleanups []time.Time
	old      int // rounds of old messages to delete
}

func (d *database) add(msgs ...Message) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.waiting = append(d.waiting, msgs...)
	slices.SortFunc(d.waiting, func(a, b Message) int { return cmp.Compare(a.ID, b.ID) })
}

// state is a copy that a test can read while the relay is running.
type state struct {
	waiting, open, connects int
	marked                  []int64
	cleanups                []time.Time
}

func (d *database) state() state {
	d.mu.Lock()
	defer d.mu.Unlock()
	return state{len(d.waiting), d.open, d.connects, slices.Clone(d.marked), slices.Clone(d.cleanups)}
}

// failing reports whether this call must fail. The caller holds the lock.
func (d *database) failing(method string) bool {
	if d.fail[method] == 0 {
		return false
	}
	d.fail[method]--
	return true
}

func (d *database) connect(context.Context) (Session, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.connects++
	if d.failing("connect") {
		return nil, errDown
	}
	d.open++
	return &session{d}, nil
}

type session struct{ db *database }

func (s *session) TryLead(context.Context) (bool, error) {
	s.db.mu.Lock()
	defer s.db.mu.Unlock()
	if s.db.failing("TryLead") {
		return false, errDown
	}
	if s.db.leader == nil {
		s.db.leader = s
	}
	return s.db.leader == s, nil
}

func (s *session) Pending(_ context.Context, skip []string, limit int) ([]Message, error) {
	s.db.mu.Lock()
	defer s.db.mu.Unlock()
	if s.db.failing("Pending") {
		return nil, errDown
	}
	skipped := make(map[string]bool, len(skip))
	for _, key := range skip {
		skipped[key] = true
	}
	var msgs []Message
	for _, m := range s.db.waiting {
		if len(msgs) < limit && !skipped[m.Key] {
			msgs = append(msgs, m)
		}
	}
	return msgs, nil
}

func (s *session) MarkPublished(ctx context.Context, ids []int64) ([]time.Duration, error) {
	s.db.mu.Lock()
	defer s.db.mu.Unlock()
	if s.db.failing("MarkPublished") || ctx.Err() != nil || s.db.leader != s {
		return nil, errDown
	}
	s.db.marked = append(s.db.marked, ids...)
	s.db.waiting = slices.DeleteFunc(s.db.waiting, func(m Message) bool { return slices.Contains(ids, m.ID) })
	return slices.Repeat([]time.Duration{3 * time.Second}, len(ids)), nil
}

func (s *session) DeletePublished(context.Context, time.Duration) (bool, error) {
	s.db.mu.Lock()
	defer s.db.mu.Unlock()
	if s.db.failing("DeletePublished") {
		return false, errDown
	}
	s.db.cleanups = append(s.db.cleanups, time.Now())
	s.db.old = max(0, s.db.old-1)
	return s.db.old > 0, nil
}

func (s *session) Backlog(context.Context) (Backlog, error) {
	s.db.mu.Lock()
	defer s.db.mu.Unlock()
	if s.db.failing("Backlog") {
		return Backlog{}, errDown
	}
	return Backlog{Count: int64(len(s.db.waiting)), OldestAge: 90 * time.Second}, nil
}

func (s *session) Close() {
	s.db.mu.Lock()
	defer s.db.mu.Unlock()
	s.db.open--
	if s.db.leader == s {
		s.db.leader = nil
	}
}

// publishFunc is a Publisher that calls itself for every message.
type publishFunc func(ctx context.Context, m Message) error

func (f publishFunc) Publish(ctx context.Context, msgs []Message) []error {
	errs := make([]error, len(msgs))
	for i, m := range msgs {
		errs[i] = f(ctx, m)
	}
	return errs
}

// sent records the IDs of the messages that reached the broker.
type sent struct {
	mu  sync.Mutex
	ids []int64
}

func (s *sent) add(id int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ids = append(s.ids, id)
}

func (s *sent) list() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.ids)
}

func messages(keys ...string) []Message {
	msgs := make([]Message, len(keys))
	for i, k := range keys {
		msgs[i] = Message{ID: int64(i + 1), Key: k}
	}
	return msgs
}

func newRelay(t *testing.T, db *database, p Publisher) *Relay {
	t.Helper()
	cfg := config.Relay{BatchSize: 3, PollInterval: 500 * time.Millisecond, Retention: time.Hour}
	r, err := NewRelay(cfg, stopTimeout, db.connect, p, noopmetric.NewMeterProvider(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// run starts the relay. The returned function stops it and waits for its end.
func run(t *testing.T, r *Relay) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		r.Run(ctx)
		close(done)
	}()
	return func() {
		cancel()
		<-done
	}
}

func TestRelayPublishesEverythingInOrder(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db, broker := &database{}, &sent{}
		db.add(messages("a", "b", "a", "c", "a", "b", "a")...)
		stop := run(t, newRelay(t, db, publishFunc(func(_ context.Context, m Message) error {
			broker.add(m.ID)
			return nil
		})))
		synctest.Wait() // full batches follow each other without a pause
		want := []int64{1, 2, 3, 4, 5, 6, 7}
		if got, marked := broker.list(), db.state().marked; !slices.Equal(got, want) || !slices.Equal(marked, want) {
			t.Errorf("sent %v, marked %v; want %v", got, marked, want)
		}

		db.add(Message{ID: 8, Key: "a"})
		time.Sleep(500 * time.Millisecond)
		synctest.Wait()
		if db.state().waiting != 0 {
			t.Error("a new message was not published after the poll interval")
		}
		stop()
		if got := db.state(); got.open != 0 || got.connects != 1 {
			t.Errorf("%d sessions are open after %d connects, want 0 after 1", got.open, got.connects)
		}
	})
}

// Message 1 fails twice. Message 3 has the same key and must wait for it, while
// message 2 belongs to another company and is sent only once.
func TestRelayKeepsTheOrderAfterAFailure(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db, broker, failures := &database{}, &sent{}, 2
		db.add(messages("a", "b", "a")...)
		stop := run(t, newRelay(t, db, publishFunc(func(_ context.Context, m Message) error {
			if m.ID == 1 && failures > 0 {
				failures--
				return errDown
			}
			broker.add(m.ID)
			return nil
		})))
		time.Sleep(time.Second)
		stop()
		if got, want := db.state().marked, []int64{2, 1, 3}; !slices.Equal(got, want) {
			t.Errorf("marked %v, want %v", got, want)
		}
		if got, want := broker.list(), []int64{2, 3, 3, 1, 3}; !slices.Equal(got, want) {
			t.Errorf("sent %v, want %v", got, want)
		}
	})
}

func TestRelaySurvivesALongBrokerOutage(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := &database{}
		var attempts atomic.Int64
		var recovered atomic.Bool
		db.add(messages("a")...)
		stop := run(t, newRelay(t, db, publishFunc(func(context.Context, Message) error {
			attempts.Add(1)
			if recovered.Load() {
				return nil
			}
			return errDown
		})))
		time.Sleep(time.Hour)
		synctest.Wait()
		// About one attempt every 15 to 30 seconds.
		if n := attempts.Load(); n < 120 || n > 260 {
			t.Errorf("%d attempts in one hour, want 120 to 260", n)
		}
		recovered.Store(true)
		time.Sleep(maxBackoff)
		synctest.Wait()
		got := db.state()
		if got.waiting != 0 {
			t.Error("the message was not published after the outage")
		}
		if got.connects != 1 {
			t.Errorf("connected %d times, want the relay to keep its session", got.connects)
		}

		// The long waits are over: a short failure costs only a short time.
		recovered.Store(false)
		db.add(Message{ID: 2, Key: "a"})
		time.Sleep(500 * time.Millisecond)
		synctest.Wait()
		recovered.Store(true)
		time.Sleep(time.Second)
		synctest.Wait()
		if db.state().waiting != 0 {
			t.Error("a new message was not published one second after a short failure")
		}
		stop()
	})
}

func TestLogSaysWhenTheRelayTriesAgain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := &database{}
		db.add(messages("a")...)
		var logs bytes.Buffer
		r := newRelay(t, db, publishFunc(func(context.Context, Message) error { return errors.New("no broker") }))
		r.logger = slog.New(slog.NewJSONHandler(&logs, nil))
		stop := run(t, r)
		synctest.Wait()
		stop()
		if !regexp.MustCompile(`"retry_in":"\d+ms"`).Match(logs.Bytes()) {
			t.Errorf("the log has no readable time:\n%s", &logs)
		}
	})
}

func TestRelayReplacesAFailedSession(t *testing.T) {
	t.Parallel()
	for method, connects := range map[string]int{
		"connect": 4, "TryLead": 4, "Pending": 4, "MarkPublished": 4,
		"Backlog": 2, "DeletePublished": 2, // the next try is later
	} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				db := &database{fail: map[string]int{method: 3}}
				db.add(messages("a", "b")...)
				stop := run(t, newRelay(t, db, publishFunc(func(context.Context, Message) error { return nil })))
				time.Sleep(time.Second)
				synctest.Wait()
				if got := db.state(); got.waiting != 0 || got.connects != connects || got.open != 1 {
					t.Errorf("%d messages wait, %d connects, %d open sessions; want 0, %d and 1",
						got.waiting, got.connects, got.open, connects)
				}
				stop()
			})
		})
	}
}

// A connection that breaks now and then is normal. If the relay had nothing to
// do in between, it must still not wait longer every time.
func TestIdleRelayConnectsAgainQuickly(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := &database{fail: map[string]int{}}
		stop := run(t, newRelay(t, db, publishFunc(nil)))
		for i := range 20 {
			time.Sleep(time.Minute)
			db.mu.Lock()
			db.fail["Pending"] = 1
			db.mu.Unlock()
			time.Sleep(time.Second)
			synctest.Wait()
			if got := db.state(); got.connects != i+2 || got.open != 1 {
				t.Fatalf("failure %d: %d connects, %d open sessions; want %d and 1", i+1, got.connects, got.open, i+2)
			}
		}
		stop()
	})
}

// Measuring and cleaning up are less important than the events.
func TestMaintenanceNeverStopsTheEvents(t *testing.T) {
	t.Parallel()
	for _, method := range []string{"Backlog", "DeletePublished"} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				db := &database{fail: map[string]int{method: 1_000_000}}
				stop := run(t, newRelay(t, db, publishFunc(func(context.Context, Message) error { return nil })))
				for id := range int64(600) {
					db.add(Message{ID: id, Key: "a"})
					time.Sleep(time.Second)
					synctest.Wait()
					if db.state().waiting != 0 {
						t.Fatalf("message %d waits for more than a second", id)
					}
				}
				stop()
				if n := db.state().connects; n > 61 {
					t.Errorf("%d connects in 10 minutes, want at most one for each try", n)
				}
			})
		})
	}
}

// partitions is a Publisher for a broker that may have lost some partitions. It
// waits as long as a real one for the messages that it cannot send.
type partitions struct {
	sent
	lost [4]atomic.Bool
}

func partition(key string) int { return int(key[0]) % 4 }

func (p *partitions) Publish(_ context.Context, msgs []Message) []error {
	errs := make([]error, len(msgs))
	for i, m := range msgs {
		if p.lost[partition(m.Key)].Load() {
			errs[i] = errDown
		} else {
			p.add(m.ID)
		}
	}
	if slices.Contains(errs, errDown) {
		time.Sleep(10 * time.Second)
	}
	return errs
}

// The messages of a lost partition fill many batches. The others must pass them.
func TestLostPartitionDoesNotHoldUpTheOthers(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db, broker := &database{}, &partitions{}
		const lost = 30
		for id := range int64(lost) {
			db.add(Message{ID: id, Key: "a" + strconv.FormatInt(id, 10)})
		}
		broker.lost[partition("a")].Store(true)
		stop := run(t, newRelay(t, db, broker))
		time.Sleep(10 * time.Minute) // the relay gets to know them, three at a time

		var slowest time.Duration
		for id := int64(lost); id < 1000; id++ {
			db.add(Message{ID: id, Key: "b"})
			start := time.Now()
			for db.state().waiting > lost && time.Since(start) < time.Minute {
				time.Sleep(100 * time.Millisecond)
				synctest.Wait()
			}
			slowest = max(slowest, time.Since(start))
		}
		if slowest > 11*time.Second {
			t.Errorf("a message waited %v, want at most one time limit of the broker", slowest)
		}

		broker.lost[partition("a")].Store(false)
		time.Sleep(maxBackoff + 11*time.Second)
		synctest.Wait()
		if n := db.state().waiting; n != 0 {
			t.Errorf("%d messages still wait after the partition is back", n)
		}
		stop()
	})
}

// addLost adds one waiting message for each of n companies of a lost partition,
// and after them a message of another partition.
func addLost(db *database, broker *partitions, n int64) {
	broker.lost[partition("a")].Store(true)
	msgs := make([]Message, 0, n+1)
	for id := range n {
		msgs = append(msgs, Message{ID: id, Key: "a" + strconv.FormatInt(id, 10)})
	}
	db.add(append(msgs, Message{ID: n, Key: "b"})...)
}

// firstSent returns how long it takes until a message gets through.
func firstSent(broker *partitions, limit time.Duration) time.Duration {
	start := time.Now()
	for len(broker.list()) == 0 && time.Since(start) < limit {
		time.Sleep(time.Second)
		synctest.Wait()
	}
	return time.Since(start)
}

// A partition is lost, and each session breaks soon because the backlog cannot
// be measured or old messages cannot be deleted. If a new session forgot which
// messages fail, it would begin with the same ones again and get no further.
func TestNewSessionKnowsWhatFails(t *testing.T) {
	t.Parallel()
	for method, companies := range map[string]int64{"Backlog": 5000, "DeletePublished": 40_000} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				db, broker := &database{fail: map[string]int{method: 1_000_000}}, &partitions{}
				addLost(db, broker, companies)
				stop := run(t, newRelay(t, db, broker))
				if took := firstSent(broker, 24*time.Hour); took > 20*time.Minute {
					t.Errorf("the message of the other partition waited %v", took)
				}
				stop()
			})
		})
	}
}

// A new leader has to find out which companies fail. The more there are, the
// longer the others wait.
func TestNewLeaderWithALostPartition(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db, broker := &database{}, &partitions{}
		addLost(db, broker, 10_000)
		stop := run(t, newRelay(t, db, broker))
		took := firstSent(broker, 2*time.Hour)
		t.Logf("the message of the other partition waited %v", took)
		if took > 5*time.Minute {
			t.Errorf("the message of the other partition waited %v", took)
		}
		stop()
	})
}

// Every 46 seconds, a company fails for the first time and is alone in its batch.
// The others wait no longer than for this batch.
func TestNewFailuresDelayTheOthersOnlyOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db, broker := &database{}, &partitions{}
		broker.lost[partition("a")].Store(true)
		stop := run(t, newRelay(t, db, broker))
		var slowest time.Duration
		for id := range int64(100) {
			db.add(Message{ID: 2 * id, Key: "a" + strconv.FormatInt(id, 10)})
			time.Sleep(time.Second)
			db.add(Message{ID: 2*id + 1, Key: "b"})
			start := time.Now()
			for !slices.Contains(broker.list(), 2*id+1) {
				time.Sleep(100 * time.Millisecond)
				synctest.Wait()
			}
			slowest = max(slowest, time.Since(start))
			time.Sleep(45*time.Second - time.Since(start))
		}
		if slowest > 11*time.Second {
			t.Errorf("a message waited %v, want at most one time limit of the broker", slowest)
		}
		stop()
	})
}

// Kafka is down for an hour and refuses everything at once. Meanwhile a lot of
// messages wait, but the relay must not try one batch right after the other.
func TestOutageWithManyMessages(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := &database{}
		for id := range int64(2000) {
			db.add(Message{ID: id, Key: strconv.FormatInt(id, 10)})
		}
		broker := &refusingBroker{}
		stop := run(t, newRelay(t, db, broker))
		time.Sleep(time.Hour)
		if n := broker.batches.Load(); n > 600 { // two for each wait
			t.Errorf("%d batches in one hour, want at most 600", n)
		}
		broker.recovered.Store(true)
		time.Sleep(maxBackoff)
		synctest.Wait()
		if n := db.state().waiting; n != 0 {
			t.Errorf("%d messages still wait after the outage", n)
		}
		stop()
	})
}

// More companies fail than the relay can remember, and at once, so nothing slows
// it down. It must not try one batch right after the other either.
func TestMoreFailuresThanTheRelayRemembers(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db, broker := &database{}, &refusingBroker{}
		msgs := make([]Message, maxHeld+10_000)
		for i := range msgs {
			msgs[i] = Message{ID: int64(i), Key: strconv.Itoa(i)}
		}
		db.add(msgs...)
		r := newRelay(t, db, broker)
		stop := run(t, r)
		time.Sleep(time.Minute)
		stop()
		if n := broker.batches.Load(); n < 50 || n > 200 {
			t.Errorf("%d batches in a minute, want about two per second", n)
		}
		if n := len(r.held.keys); n != maxHeld {
			t.Errorf("the relay remembers %d companies, want %d", n, maxHeld)
		}
	})
}

// refusingBroker is a Publisher whose broker refuses everything until it has
// recovered.
type refusingBroker struct {
	batches   atomic.Int64
	recovered atomic.Bool
}

func (b *refusingBroker) Publish(_ context.Context, msgs []Message) []error {
	b.batches.Add(1)
	errs := make([]error, len(msgs))
	if !b.recovered.Load() {
		for i := range errs {
			errs[i] = errDown
		}
	}
	return errs
}

// Two partitions are lost and one comes back. Meanwhile every batch has a new
// message that fails and one that gets through.
func TestLostPartitionDoesNotHideAnotherOne(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db, broker := &database{}, &partitions{}
		broker.lost[partition("a")].Store(true)
		broker.lost[partition("b")].Store(true)
		db.add(messages("a1", "a2", "a3", "b")...)
		stop := run(t, newRelay(t, db, broker))
		time.Sleep(time.Minute)
		broker.lost[partition("b")].Store(false)
		for id := range int64(600) {
			db.add(Message{ID: 100 + 2*id, Key: "a" + strconv.FormatInt(id, 10)}, Message{ID: 101 + 2*id, Key: "c"})
			time.Sleep(time.Second)
		}
		synctest.Wait()
		if got := db.state().marked; !slices.Contains(got, 4) {
			t.Errorf("marked %v, want message 4 too", got)
		}
		stop()
	})
}

// Two partitions are lost and one comes back. Its message is behind those of
// thousands of companies that still fail.
func TestPartitionComesBackBehindManyFailures(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db, broker := &database{}, &partitions{}
		broker.lost[partition("b")].Store(true)
		addLost(db, broker, 10_000)
		stop := run(t, newRelay(t, db, broker))
		time.Sleep(10 * time.Minute)
		broker.lost[partition("b")].Store(false)
		if took := firstSent(broker, 24*time.Hour); took > 5*time.Minute {
			t.Errorf("the message of the working partition waited %v", took)
		}
		stop()
	})
}

// Partitions fail and come back, connections break and commits are late, all at
// random. Every message must get out, and the first time in order of its key.
func TestOrderWithRandomFailures(t *testing.T) {
	t.Parallel()
	for seed := range uint64(100) {
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) { checkOrder(t, rand.New(rand.NewPCG(seed, 0))) }) //nolint:gosec // a test must repeat
		})
	}
}

func checkOrder(t *testing.T, rng *rand.Rand) {
	t.Helper()
	db, broker := &database{fail: map[string]int{}}, &partitions{}
	stop := run(t, newRelay(t, db, broker))
	keys := map[int64]string{}
	uncommitted := map[string]Message{} // a company is locked until its change is committed
	for id := range int64(300) {
		switch rng.IntN(20) {
		case 0:
			p := &broker.lost[rng.IntN(len(broker.lost))]
			p.Store(!p.Load())
		case 1:
			db.mu.Lock()
			db.fail[[]string{"Pending", "MarkPublished", "Backlog"}[rng.IntN(3)]]++
			db.mu.Unlock()
		}
		key := "abcdefghijkl"[rng.IntN(12):][:1]
		if late, ok := uncommitted[key]; ok {
			db.add(late)
			delete(uncommitted, key)
		}
		keys[id] = key
		if m := (Message{ID: id, Key: key}); rng.IntN(4) == 0 {
			uncommitted[key] = m
		} else {
			db.add(m)
		}
		time.Sleep(rng.N(2 * time.Second))
	}
	db.add(slices.Collect(maps.Values(uncommitted))...)
	for i := range broker.lost {
		broker.lost[i].Store(false)
	}
	time.Sleep(5 * time.Minute)
	stop()

	last, seen := map[string]int64{}, map[int64]bool{}
	for _, id := range broker.list() {
		if key := keys[id]; !seen[id] {
			if previous, ok := last[key]; ok && previous > id {
				t.Errorf("key %s: message %d was sent after %d", key, id, previous)
			}
			seen[id], last[key] = true, id
		}
	}
	if len(seen) != len(keys) || db.state().waiting != 0 {
		t.Errorf("%d of %d messages were sent, %d still wait", len(seen), len(keys), db.state().waiting)
	}
}

// The database can be read but not written, for example because its disk is
// full. Every try sends the same message again, so the tries must get rare.
func TestSentButNeverMarked(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db, broker := &database{fail: map[string]int{"MarkPublished": 1_000_000}}, &sent{}
		db.add(messages("a")...)
		stop := run(t, newRelay(t, db, publishFunc(func(_ context.Context, m Message) error {
			broker.add(m.ID)
			return nil
		})))
		time.Sleep(10 * time.Minute)
		stop()
		if n := len(broker.list()); n < 10 || n > 60 {
			t.Errorf("the message was sent %d times in 10 minutes, want about 30", n)
		}
	})
}

// The database fails for a while and then works again, but there is always a
// message waiting. A new problem must not count as a part of the old one.
func TestBusyRelayConnectsAgainQuickly(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := &database{fail: map[string]int{"MarkPublished": 10}}
		msgs := make([]Message, 10_000)
		for i := range msgs {
			msgs[i] = Message{ID: int64(i), Key: "a"}
		}
		db.add(msgs...)
		stop := run(t, newRelay(t, db, publishFunc(func(context.Context, Message) error {
			time.Sleep(100 * time.Millisecond)
			return nil
		})))
		time.Sleep(10 * time.Minute)
		db.mu.Lock()
		db.fail["Pending"] = 1
		connects := db.connects
		db.mu.Unlock()
		time.Sleep(time.Second)
		if got := db.state(); got.connects != connects+1 || got.waiting == 0 {
			t.Errorf("%d new connects within a second and %d messages waiting, want 1 and some", got.connects-connects, got.waiting)
		}
		stop()
	})
}

// The same for a standby, which never has a message to send.
func TestStandbyConnectsAgainQuickly(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := &database{leader: &session{}, fail: map[string]int{"connect": 10}}
		stop := run(t, newRelay(t, db, &refusingBroker{}))
		time.Sleep(10 * time.Minute)
		db.mu.Lock()
		db.fail["TryLead"] = 1
		connects := db.connects
		db.mu.Unlock()
		time.Sleep(leadInterval + time.Second)
		if got := db.state().connects; got != connects+1 {
			t.Errorf("%d new connects, want 1", got-connects)
		}
		stop()
	})
}

func TestStandbyTakesOver(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db, broker := &database{}, &sent{}
		count := func(add int64) Publisher {
			return publishFunc(func(_ context.Context, m Message) error {
				broker.add(m.ID + add)
				return nil
			})
		}
		stopFirst := run(t, newRelay(t, db, count(0)))
		synctest.Wait()
		stopSecond := run(t, newRelay(t, db, count(100)))
		db.add(messages("a")...)
		time.Sleep(time.Minute)
		stopFirst()
		db.add(Message{ID: 2, Key: "a"})
		time.Sleep(leadInterval)
		synctest.Wait()
		if got, want := broker.list(), []int64{1, 102}; !slices.Equal(got, want) {
			t.Errorf("sent %v, want %v: the first relay, then the second", got, want)
		}
		stopSecond()
		if n := db.state().connects; n != 2 {
			t.Errorf("connected %d times, want a standby to keep its session", n)
		}
	})
}

func TestStopLetsTheBatchFinish(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := &database{}
		db.add(messages("a", "b", "c", "d")...)
		stop := run(t, newRelay(t, db, publishFunc(func(ctx context.Context, _ Message) error {
			time.Sleep(time.Second)
			return ctx.Err()
		})))
		synctest.Wait()
		start := time.Now()
		stop()
		if took := time.Since(start); took != 3*time.Second {
			t.Errorf("stopping took %v, want the 3s of the first batch", took)
		}
		if got, want := db.state(), []int64{1, 2, 3}; !slices.Equal(got.marked, want) || got.open != 0 || len(got.cleanups) != 0 {
			t.Errorf("marked %v, %d open sessions, %d cleanups; want %v and none", got.marked, got.open, len(got.cleanups), want)
		}
	})
}

func TestStopDoesNotWaitForever(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := &database{}
		db.add(messages("a")...)
		stop := run(t, newRelay(t, db, publishFunc(func(ctx context.Context, _ Message) error {
			<-ctx.Done()
			return ctx.Err()
		})))
		synctest.Wait()
		start := time.Now()
		stop()
		if took := time.Since(start); took != stopTimeout {
			t.Errorf("stopping took %v, want %v", took, stopTimeout)
		}
		if got := db.state(); len(got.marked) != 0 || got.open != 0 {
			t.Errorf("marked %v, %d open sessions; want nothing and none", got.marked, got.open)
		}
	})
}

func TestStopWhileWaiting(t *testing.T) {
	t.Parallel()
	for name, db := range map[string]*database{
		"for the lock":     {leader: &session{}},
		"for the database": {fail: map[string]int{"connect": 1000}},
		"for messages":     {},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				stop := run(t, newRelay(t, db, publishFunc(nil)))
				time.Sleep(time.Minute + time.Millisecond)
				synctest.Wait()
				start := time.Now()
				stop()
				if took := time.Since(start); took != 0 {
					t.Errorf("stopping took %v, want it at once", took)
				}
			})
		})
	}
}

func TestOldMessagesAreDeleted(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		db := &database{old: 3}
		stop := run(t, newRelay(t, db, publishFunc(nil)))
		time.Sleep(2*time.Minute + 30*time.Second)
		stop()
		var got []time.Duration
		for _, at := range db.state().cleanups {
			got = append(got, at.Sub(start))
		}
		// Three rounds in a row for the old messages, then once a minute.
		want := []time.Duration{0, 500 * time.Millisecond, time.Second, 61 * time.Second, 121 * time.Second}
		if !slices.Equal(got, want) {
			t.Errorf("cleanups after %v, want %v", got, want)
		}
	})
}

func TestMetrics(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		reader := sdkmetric.NewManualReader()
		db := &database{leader: &session{}} // another relay leads
		db.add(messages("a", "b")...)
		var brokerUp atomic.Bool
		r := newRelay(t, db, publishFunc(func(context.Context, Message) error {
			if brokerUp.Load() {
				return nil
			}
			return errDown
		}))
		var err error
		if r.metrics, err = newMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))); err != nil {
			t.Fatal(err)
		}
		expect := func(when string, want map[string]float64) {
			t.Helper()
			synctest.Wait()
			if got := collect(t, reader); !maps.Equal(got, want) {
				t.Errorf("%s: metrics = %v, want %v", when, got, want)
			}
		}

		stop := run(t, r)
		expect("standby", map[string]float64{"outbox.relay.leader": 0})
		db.mu.Lock()
		db.leader = nil
		db.mu.Unlock()
		time.Sleep(leadInterval)
		expect("leader", map[string]float64{
			"outbox.relay.leader": 1, "outbox.pending": 2, "outbox.oldest_pending_age": 90, "outbox.publish.errors": 2,
		})
		brokerUp.Store(true)
		time.Sleep(minBackoff)
		expect("delivered", map[string]float64{
			"outbox.relay.leader": 1, "outbox.pending": 2, "outbox.oldest_pending_age": 90, // not measured again yet
			"outbox.publish.errors": 2, "outbox.delivery.duration": 6,
		})
		stop()
		expect("stopped", map[string]float64{
			"outbox.relay.leader": 0, "outbox.publish.errors": 2, "outbox.delivery.duration": 6,
		})
	})
}

func collect(t *testing.T, reader sdkmetric.Reader) map[string]float64 {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	values := map[string]float64{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch d := m.Data.(type) {
			case metricdata.Gauge[int64]:
				values[m.Name] = float64(d.DataPoints[0].Value)
			case metricdata.Gauge[float64]:
				values[m.Name] = d.DataPoints[0].Value
			case metricdata.Sum[int64]:
				values[m.Name] = float64(d.DataPoints[0].Value)
			case metricdata.Histogram[float64]:
				values[m.Name] = d.DataPoints[0].Sum
			}
		}
	}
	return values
}

func TestSplit(t *testing.T) {
	t.Parallel()
	first, second := errors.New("first"), errors.New("second")
	tests := []struct {
		name string
		keys []string
		errs []error
		want result
	}{
		{"all confirmed", []string{"a", "b", "a"}, []error{nil, nil, nil}, result{published: []int64{1, 2, 3}}},
		{"all failed", []string{"a", "b", "a"}, []error{first, second, second}, result{
			published: []int64{}, brokenKeys: []string{"a", "b"}, failed: 3, first: Message{ID: 1, Key: "a"}, cause: first,
		}},
		{"later one of the same key", []string{"a", "a", "a"}, []error{nil, first, nil}, result{
			published: []int64{1}, brokenKeys: []string{"a"}, failed: 1, first: Message{ID: 2, Key: "a"}, cause: first,
		}},
		{"other keys go on", []string{"a", "b", "a", "b"}, []error{first, nil, nil, nil}, result{
			published: []int64{2, 4}, brokenKeys: []string{"a"}, failed: 1, first: Message{ID: 1, Key: "a"}, cause: first,
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := split(messages(tt.keys...), tt.errs); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("split = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestBackoff(t *testing.T) {
	t.Parallel()
	var b backoff
	for range 2 {
		limit := minBackoff
		for i := range 100 {
			if got := b.next(); got < limit/2 || got >= limit {
				t.Errorf("wait %d = %v, want %v to %v", i, got, limit/2, limit)
			}
			limit = min(2*limit, maxBackoff)
		}
		b.reset()
	}
}
