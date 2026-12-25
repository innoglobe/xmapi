//go:build integration

package postgres

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/propagation"

	"github.com/innoglobe/xmapi/internal/company"
	"github.com/innoglobe/xmapi/internal/company/companytest"
	"github.com/innoglobe/xmapi/internal/config"
	"github.com/innoglobe/xmapi/internal/testenv"
)

// shortWait is a time limit that the tests let expire.
const shortWait = 100 * time.Millisecond

// expectUnavailable also checks that the error cannot be mistaken for a caller
// that gave up.
func expectUnavailable(t *testing.T, what string, err error) {
	t.Helper()
	if !errors.Is(err, company.ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		t.Errorf("%s = %v, want only ErrUnavailable", what, err)
	}
}

// lockRow keeps a company locked until the returned function is called.
func lockRow(t *testing.T, conn *pgx.Conn, id uuid.UUID) (unlock func()) {
	t.Helper()
	testenv.Exec(t, conn, "BEGIN")
	testenv.Exec(t, conn, "SELECT 1 FROM companies WHERE id = $1 FOR UPDATE", id)
	return func() { testenv.Exec(t, conn, "ROLLBACK") }
}

func TestLockedCompany(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	cfg.LockTimeout = shortWait
	s := newStore(t, cfg)
	c, other := companytest.Create(t, s, "Acme"), companytest.Create(t, s, "Other")
	unlock := lockRow(t, testenv.Connect(t, cfg), c.ID)

	next := companytest.Build(c.ID, "Umbrella", "Widgets", 42, 2)
	_, updateErr := s.Update(t.Context(), c.ID, changeTo(next, companytest.Event(next, company.Updated)))
	expectUnavailable(t, "Update", updateErr)
	if updateErr != nil && !strings.Contains(updateErr.Error(), "lock timeout") {
		t.Errorf("Update = %v, want the lock timeout to be the reason", updateErr)
	}
	expectUnavailable(t, "Delete", s.Delete(t.Context(), c.ID, func(cur company.Company) (company.Event, error) {
		return companytest.Event(cur, company.Deleted), nil
	}))
	// Reads and changes of other companies do not wait for the lock.
	companytest.Expect(t, s, c)
	otherNext := companytest.Build(other.ID, "Other 2", "Widgets", 42, 2)
	if _, err := s.Update(t.Context(), other.ID, changeTo(otherNext, companytest.Event(otherNext, company.Updated))); err != nil {
		t.Errorf("Update of another company = %v", err)
	}

	unlock()
	if _, err := s.Update(t.Context(), c.ID, changeTo(next, companytest.Event(next, company.Updated))); err != nil {
		t.Errorf("Update after the lock = %v", err)
	}
	companytest.Expect(t, s, next)
}

// Each of two updates takes the name that the other one has. Neither can work,
// because the other name is free only if the other update succeeds.
func TestNameSwap(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	s := newStore(t, cfg)
	a, b := companytest.Create(t, s, "Name A"), companytest.Create(t, s, "Name B")

	var bothLocked, done sync.WaitGroup
	bothLocked.Add(2)
	swap := func(c company.Company, name string) {
		next := companytest.Build(c.ID, name, "Widgets", 42, 2)
		ev := companytest.Event(next, company.Updated)
		done.Go(func() {
			_, err := s.Update(t.Context(), c.ID, func(company.Company) (company.Company, company.Event, bool, error) {
				bothLocked.Done()
				bothLocked.Wait()
				return next, ev, true, nil
			})
			// The name is taken if the other update has not written yet.
			if !errors.Is(err, company.ErrUnavailable) && !errors.Is(err, company.ErrNameTaken) {
				t.Errorf("Update to %q = %v, want ErrUnavailable or ErrNameTaken", name, err)
			}
		})
	}
	swap(a, "Name B")
	swap(b, "Name A")
	done.Wait()

	companytest.Expect(t, s, a)
	companytest.Expect(t, s, b)
	if n := countEvents(t, testenv.Connect(t, cfg)); n != 2 {
		t.Errorf("the outbox has %d events, want only those of the creates", n)
	}
}

func TestPoolIsFull(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	cfg.MaxConns = 1
	s := newStore(t, cfg)
	c := companytest.Create(t, s, "Acme")
	// Same pool, but its connection is open now: the limit is only for waiting.
	cfg.AcquireTimeout = shortWait
	impatient := NewStore(s.pool, cfg, testTopic, propagation.TraceContext{})

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// The function runs while Update holds the only connection.
	_, err := s.Update(ctx, c.ID, func(company.Company) (company.Company, company.Event, bool, error) {
		start := time.Now()
		_, err := impatient.Get(ctx, c.ID)
		expectUnavailable(t, "Get", err)
		if waited := time.Since(start); waited < shortWait {
			t.Errorf("Get gave up after %v, want it to wait for %v", waited, shortWait)
		}
		return company.Company{}, company.Event{}, false, nil
	})
	if err != nil {
		t.Errorf("Update = %v", err)
	}
	companytest.Expect(t, s, c)
}

func TestCallerGivesUp(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	s := newStore(t, cfg)
	c := companytest.Create(t, s, "Acme")
	next := companytest.Build(c.ID, "Umbrella", "Widgets", 42, 2)
	conn, observer := testenv.Connect(t, cfg), testenv.Connect(t, cfg)
	unlock := lockRow(t, conn, c.ID)

	waiting := func() int {
		return testenv.QueryInt(t, observer,
			"SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'")
	}
	waitUntil := func(want int) {
		for deadline := time.Now().Add(5 * time.Second); waiting() != want; time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%d queries wait for the lock, want %d", waiting(), want)
			}
		}
	}

	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	go func() {
		_, err := s.Update(ctx, c.ID, changeTo(next, companytest.Event(next, company.Updated)))
		result <- err
	}()
	waitUntil(1)
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) || errors.Is(err, company.ErrUnavailable) {
		t.Errorf("Update = %v, want only context.Canceled", err)
	}
	waitUntil(0) // the server has stopped the query too

	ctx, cancel = context.WithTimeout(t.Context(), shortWait)
	defer cancel()
	_, err := s.Update(ctx, c.ID, changeTo(next, companytest.Event(next, company.Updated)))
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, company.ErrUnavailable) {
		t.Errorf("Update = %v, want only context.DeadlineExceeded", err)
	}

	unlock()
	companytest.Expect(t, s, c)
}

// The server ends the connection after the lock is taken and before anything
// is written.
func TestConnectionLostDuringTransaction(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	s := newStore(t, cfg)
	c := companytest.Create(t, s, "Acme")
	next := companytest.Build(c.ID, "Umbrella", "Widgets", 42, 2)
	admin := testenv.Connect(t, cfg)

	_, err := s.Update(t.Context(), c.ID, func(company.Company) (company.Company, company.Event, bool, error) {
		n := testenv.QueryInt(t, admin, `
			SELECT count(pg_terminate_backend(pid, 5000)) FROM pg_stat_activity
			WHERE datname = current_database() AND pid <> pg_backend_pid()
				AND backend_type = 'client backend' -- and not the autovacuum`)
		if n != 1 {
			t.Errorf("ended %d connections, want 1", n)
		}
		return next, companytest.Event(next, company.Updated), true, nil
	})
	expectUnavailable(t, "Update", err)
	companytest.Expect(t, s, c) // the pool has replaced the lost connection
	if n := countEvents(t, admin); n != 1 {
		t.Errorf("the outbox has %d events, want 1", n)
	}
}

// If the connection breaks during a commit, the caller cannot know whether the
// change was stored. So the company and its event must be stored together or not
// at all, and it must be safe to send the same request again.
func TestConnectionLostDuringCommit(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name       string
		committed  bool // the server gets the commit, but its answer is lost
		wantEvents int
		wantRetry  error
	}{
		{name: "before the server gets it", committed: false, wantEvents: 0, wantRetry: nil},
		{name: "before the answer arrives", committed: true, wantEvents: 1, wantRetry: company.ErrNameTaken},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := server.NewDatabase(t)
			healthy := newStore(t, cfg)
			broken := newStoreOver(t, cfg, func(conn net.Conn) net.Conn {
				return &brokenCommit{Conn: conn, sendCommit: tt.committed}
			})

			c := companytest.Build(uuid.NewV7(), "Acme", "Widgets", 42, 1)
			expectUnavailable(t, "Create", broken.Create(t.Context(), c, companytest.Event(c, company.Created)))
			if n := countEvents(t, testenv.Connect(t, cfg)); n != tt.wantEvents {
				t.Errorf("the outbox has %d events, want %d", n, tt.wantEvents)
			}
			if _, err := healthy.Get(t.Context(), c.ID); (err == nil) != tt.committed {
				t.Errorf("Get = %v; want the company to be stored: %t", err, tt.committed)
			}
			again := companytest.Build(uuid.NewV7(), "Acme", "Widgets", 42, 1)
			if err := healthy.Create(t.Context(), again, companytest.Event(again, company.Created)); !errors.Is(err, tt.wantRetry) {
				t.Errorf("second Create = %v, want %v", err, tt.wantRetry)
			}
		})
	}
}

// newStoreOver returns a store whose connections are changed by wrap.
func newStoreOver(t *testing.T, cfg config.Database, wrap func(net.Conn) net.Conn) *Store {
	t.Helper()
	poolConfig := newStore(t, cfg).pool.Config()
	poolConfig.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := new(net.Dialer).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return wrap(conn), nil
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), poolConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closePool(t, pool) })
	return NewStore(pool, cfg, testTopic, propagation.TraceContext{})
}

// brokenCommit is a connection that breaks during a commit: when the client
// sends it, or when the server answers it.
type brokenCommit struct {
	net.Conn
	sendCommit bool
	committing atomic.Bool
}

func (c *brokenCommit) Write(b []byte) (int, error) {
	if bytes.Contains(b, []byte("commit")) {
		c.committing.Store(true)
		if !c.sendCommit {
			return 0, errors.Join(net.ErrClosed, c.Close())
		}
	}
	return c.Conn.Write(b)
}

func (c *brokenCommit) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if err == nil && c.committing.Load() {
		return 0, io.ErrUnexpectedEOF
	}
	return n, err
}

// If the machine of the database freezes or the network is cut, nothing tells
// the client. It must not wait for ever.
func TestDatabaseStopsAnswering(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	cfg.StatementTimeout = time.Second // also the limit for the calls that must succeed
	var silent atomic.Bool
	s := newStoreOver(t, cfg, func(conn net.Conn) net.Conn { return silentConn{conn, &silent} })
	c := companytest.Create(t, s, "Acme")
	next := companytest.Build(c.ID, "Umbrella", "Widgets", 42, 2)
	other := companytest.Build(uuid.NewV7(), "Other", "Widgets", 42, 1)

	for name, call := range map[string]func(context.Context) error{
		"Get": func(ctx context.Context) error {
			_, err := s.Get(ctx, c.ID)
			return err
		},
		"Create": func(ctx context.Context) error {
			return s.Create(ctx, other, companytest.Event(other, company.Created))
		},
		"Update": func(ctx context.Context) error {
			_, err := s.Update(ctx, c.ID, changeTo(next, companytest.Event(next, company.Updated)))
			return err
		},
		"Delete": func(ctx context.Context) error {
			return s.Delete(ctx, c.ID, func(company.Company) (company.Event, error) {
				return companytest.Event(c, company.Deleted), nil
			})
		},
	} {
		companytest.Expect(t, s, c) // opens a connection and shows that nothing has changed
		silent.Store(true)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		expectUnavailable(t, name, call(ctx))
		cancel()
		silent.Store(false)
	}
}

// silentConn is a connection on which no answer arrives, and no error either,
// while silent is true. The server still gets everything: pgx cancels the query
// and ends the connection in the background, maybe before the silence is over,
// and does not repeat that.
type silentConn struct {
	net.Conn
	silent *atomic.Bool
}

func (c silentConn) Read(b []byte) (int, error) {
	for {
		n, err := c.Conn.Read(b)
		if err != nil || !c.silent.Load() {
			return n, err
		}
	}
}

// After a failover the pool can still be connected to the old primary, which is
// read-only now. Its connections must be replaced, or it would never recover.
func TestFailover(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	s := newStore(t, cfg)
	c := companytest.Create(t, s, "Acme")
	next := companytest.Build(c.ID, "Umbrella", "Widgets", 42, 2)
	other := companytest.Build(uuid.NewV7(), "Other", "Widgets", 42, 1)
	admin := testenv.Connect(t, cfg)

	// This counts for new connections. Those that exist keep what they have.
	testenv.Exec(t, admin, "ALTER DATABASE "+cfg.Name+" SET default_transaction_read_only = on")
	s.pool.Reset()
	expectUnavailable(t, "Create", s.Create(t.Context(), other, companytest.Event(other, company.Created)))
	_, err := s.Update(t.Context(), c.ID, changeTo(next, companytest.Event(next, company.Updated)))
	expectUnavailable(t, "Update", err)
	if _, err := OpenOutboxSession(t.Context(), cfg); err == nil {
		t.Error("the relay uses a database in which it cannot mark events")
	}

	// Reads still work, so the changes must not take their connections all the time.
	before := s.pool.Stat().NewConnsCount()
	for range 100 {
		expectUnavailable(t, "Create", s.Create(t.Context(), other, companytest.Event(other, company.Created)))
	}
	if n := s.pool.Stat().NewConnsCount() - before; n > 10 {
		t.Errorf("100 changes that failed opened %d connections", n)
	}

	testenv.Exec(t, admin, "ALTER DATABASE "+cfg.Name+" RESET default_transaction_read_only")
	deadline := time.Now().Add(5 * time.Second)
	for err = company.ErrUnavailable; errors.Is(err, company.ErrUnavailable) && time.Now().Before(deadline); {
		time.Sleep(50 * time.Millisecond)
		err = s.Create(t.Context(), other, companytest.Event(other, company.Created))
	}
	if err != nil {
		t.Errorf("Create on the new primary = %v", err)
	}
}
