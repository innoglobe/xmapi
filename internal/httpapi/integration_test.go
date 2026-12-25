//go:build integration

package httpapi

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/innoglobe/xmapi/internal/auth"
	"github.com/innoglobe/xmapi/internal/company"
	"github.com/innoglobe/xmapi/internal/config"
	"github.com/innoglobe/xmapi/internal/postgres"
	"github.com/innoglobe/xmapi/internal/testenv"
)

// All integration tests of this package share this server.
var server *testenv.Postgres //nolint:gochecknoglobals // TestMain has no other way to pass it on

func TestMain(m *testing.M) {
	os.Exit(runWithServer(m))
}

func runWithServer(m *testing.M) int {
	var err error
	server, err = testenv.StartPostgres(context.Background(), func(ctx context.Context, cfg config.Database) error {
		return postgres.Migrate(ctx, cfg, slog.New(slog.DiscardHandler))
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer server.Stop()
	return m.Run()
}

// newDatabaseAPI returns the complete API on a database.
func newDatabaseAPI(t *testing.T, cfg config.Database) http.Handler {
	t.Helper()
	return NewHandler(databaseOptions(t, cfg))
}

func databaseOptions(t *testing.T, cfg config.Database) Options {
	t.Helper()
	opts, _, _ := newOptions(t)
	pool, err := postgres.NewPool(t.Context(), cfg, opts.TracerProvider, opts.MeterProvider)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	store := postgres.NewStore(pool, cfg.AcquireTimeout, "xm.companies.v1", opts.Propagator)
	opts.Companies = company.NewService(store, time.Now, uuid.NewV7)
	return opts
}

// The database must not change anything on the way, such as the precision of
// the times.
func TestReadsWhatWasWritten(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	h := newDatabaseAPI(t, cfg)
	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	for i, body := range []string{
		acme,
		`{"name":"  Ελληνική Α.Ε.","employees":0,"registered":false,"type":"Sole Proprietorship"}`,
		`{"name":"Cafe\u0301 🏢","description":"a\n\tb \"c\" \\ <d>","employees":2147483647,"registered":true,"type":"Cooperative"}`,
	} {
		created := do(t, h, http.MethodPost, "/v1/companies", body, "Traceparent", "00-"+traceID+"-00f067aa0ba902b7-01")
		if created.Code != 201 {
			t.Fatalf("POST = %d %s", created.Code, created.Body)
		}
		path := created.Header().Get("Location")
		expect(t, do(t, h, http.MethodGet, path, ""), 200, `"1"`, created.Body.String())
		patched := do(t, h, http.MethodPatch, path, fmt.Sprintf(`{"employees":%d}`, i+100))
		expect(t, do(t, h, http.MethodGet, path, ""), 200, `"2"`, patched.Body.String())
	}
	conn := testenv.Connect(t, cfg)
	if n := testenv.QueryInt(t, conn, "SELECT count(*) FROM outbox WHERE traceparent LIKE '00-"+traceID+"-%'"); n != 3 {
		t.Errorf("%d events have the trace of their request, want 3", n)
	}
}

// From the token to the event, without any fakes.
func TestSubjectBecomesActor(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	private := filepath.Join(dir, "private.pem")
	login := config.Auth{PublicKeyFile: filepath.Join(dir, "public.pem"), Issuer: "test", Audience: "xmapi"}
	if err := auth.EnsureKeys(private, login.PublicKeyFile); err != nil {
		t.Fatal(err)
	}
	tokens, err := auth.NewVerifier(login)
	if err != nil {
		t.Fatal(err)
	}
	cfg := server.NewDatabase(t)
	opts := databaseOptions(t, cfg)
	opts.Tokens = tokens
	h := NewHandler(opts)

	path := "/v1/companies"
	for i, request := range []struct{ method, subject, body string }{
		{http.MethodPost, "alice", acme},
		{http.MethodPatch, "βασίλης <b@example.com>", `{"employees":1}`},
		{http.MethodDelete, "carol", ""},
	} {
		token, err := auth.Mint(login, private, request.subject, "companies:write", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		rec := do(t, h, request.method, path, request.body, "Authorization", "Bearer "+token)
		if rec.Code >= 300 {
			t.Fatalf("%s = %d %s", request.method, rec.Code, rec.Body)
		}
		if i == 0 {
			path = rec.Header().Get("Location")
		}
		if n := testenv.QueryInt(t, testenv.Connect(t, cfg),
			"SELECT count(*) FROM outbox WHERE payload->>'actor' = $1", request.subject); n != 1 {
			t.Errorf("%s: %d events by %s, want 1", request.method, n, request.subject)
		}
	}
}

// Several clients have read version 1 and change it at the same time.
func TestOnlyOneChangeWins(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	h := newDatabaseAPI(t, cfg)
	path := do(t, h, http.MethodPost, "/v1/companies", acme).Header().Get("Location")

	const clients = 10
	codes := make([]int, clients)
	var running sync.WaitGroup
	for i := range clients {
		running.Go(func() {
			codes[i] = do(t, h, http.MethodPatch, path, fmt.Sprintf(`{"employees":%d}`, i+100), "If-Match", `"1"`).Code
		})
	}
	running.Wait()
	count := make(map[int]int)
	for _, code := range codes {
		count[code]++
	}
	if count[200] != 1 || count[412] != clients-1 {
		t.Errorf("statuses = %v, want 200 once and otherwise 412", codes)
	}
	if n := testenv.QueryInt(t, testenv.Connect(t, cfg), "SELECT count(*) FROM outbox"); n != 2 {
		t.Errorf("%d events, want 2", n)
	}
}

// Several clients create a company with the same name at the same time.
func TestOnlyOneCreateWins(t *testing.T) {
	t.Parallel()
	h := newDatabaseAPI(t, server.NewDatabase(t))
	const clients = 10
	codes := make([]int, clients)
	var running sync.WaitGroup
	for i := range clients {
		running.Go(func() { codes[i] = do(t, h, http.MethodPost, "/v1/companies", acme).Code })
	}
	running.Wait()
	count := make(map[int]int)
	for _, code := range codes {
		count[code]++
	}
	if count[201] != 1 || count[409] != clients-1 {
		t.Errorf("statuses = %v, want 201 once and otherwise 409", codes)
	}
}

func TestCompanyIsLocked(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	cfg.LockTimeout = 100 * time.Millisecond
	h := newDatabaseAPI(t, cfg)
	path := do(t, h, http.MethodPost, "/v1/companies", acme).Header().Get("Location")

	conn := testenv.Connect(t, cfg)
	testenv.Exec(t, conn, "BEGIN")
	testenv.Exec(t, conn, "SELECT 1 FROM companies WHERE id = $1 FOR UPDATE", strings.TrimPrefix(path, "/v1/companies/"))
	rec := do(t, h, http.MethodPatch, path, `{"employees":1}`)
	expectProblem(t, rec, problem{
		Type: typePrefix + "unavailable", Title: "Temporarily unavailable", Status: 503,
		Detail: "The request may succeed if you try again in a moment.", Instance: path,
	})
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Errorf("Retry-After = %q, want 1", got)
	}
	if got := do(t, h, http.MethodGet, path, "").Code; got != 200 {
		t.Errorf("reading a locked company = %d, want 200", got)
	}
	testenv.Exec(t, conn, "ROLLBACK")
	if got := do(t, h, http.MethodPatch, path, `{"employees":1}`).Code; got != 200 {
		t.Errorf("after the lock: %d, want 200", got)
	}
}

// A short burst waits for a connection instead of being refused.
func TestMoreRequestsThanConnections(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	cfg.MaxConns = 2
	h := newDatabaseAPI(t, cfg)
	path := do(t, h, http.MethodPost, "/v1/companies", acme).Header().Get("Location")

	const clients = 80 // the API allows 100
	codes := make([]int, clients)
	start := make(chan struct{})
	var running sync.WaitGroup
	for i := range clients {
		running.Go(func() {
			<-start
			if i%2 == 0 {
				codes[i] = do(t, h, http.MethodGet, path, "").Code
			} else {
				codes[i] = do(t, h, http.MethodPatch, path, fmt.Sprintf(`{"employees":%d}`, i)).Code
			}
		})
	}
	close(start)
	running.Wait()
	for i, code := range codes {
		if code != 200 {
			t.Errorf("request %d = %d, want 200", i, code)
		}
	}
}

// When everybody waits for the database, new requests must not wait as well.
func TestDatabaseIsBusy(t *testing.T) {
	t.Parallel()
	cfg := server.NewDatabase(t)
	cfg.LockTimeout, cfg.StatementTimeout = 30*time.Second, 30*time.Second
	const slots = 3
	opts := databaseOptions(t, cfg)
	opts.Limits = newLimits(t, noLimits(), slots, opts.MeterProvider)
	h := NewHandler(opts)
	path := do(t, h, http.MethodPost, "/v1/companies", acme).Header().Get("Location")

	conn := testenv.Connect(t, cfg)
	testenv.Exec(t, conn, "BEGIN")
	testenv.Exec(t, conn, "SELECT 1 FROM companies WHERE id = $1 FOR UPDATE", strings.TrimPrefix(path, "/v1/companies/"))
	codes := make([]int, slots)
	var waiting sync.WaitGroup
	for i := range slots {
		waiting.Go(func() { codes[i] = do(t, h, http.MethodPatch, path, fmt.Sprintf(`{"employees":%d}`, i)).Code })
	}
	for deadline := time.Now().Add(10 * time.Second); opts.Limits.inFlight.Count() < slots; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the requests did not start")
		}
	}

	start := time.Now()
	if got := do(t, h, http.MethodGet, path, "").Code; got != 503 {
		t.Errorf("while the others wait = %d, want 503", got)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("the answer took %v, want it at once", took)
	}
	testenv.Exec(t, conn, "ROLLBACK")
	waiting.Wait()
	for i, code := range codes {
		if code != 200 {
			t.Errorf("waiting request %d = %d, want 200", i, code)
		}
	}
	if got := do(t, h, http.MethodGet, path, "").Code; got != 200 {
		t.Errorf("afterwards = %d, want 200", got)
	}
}
