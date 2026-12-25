package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/innoglobe/xmapi/internal/auth"
	"github.com/innoglobe/xmapi/internal/config"
	"github.com/innoglobe/xmapi/internal/telemetry"
)

const testTimeout = 5 * time.Second

var everything = Parts{API: true, Relay: true} //nolint:gochecknoglobals // a constant in all but name

func testConfig(t *testing.T) config.Config {
	t.Helper()
	dir := t.TempDir()
	publicKey := filepath.Join(dir, "public.pem")
	if err := auth.EnsureKeys(filepath.Join(dir, "private.pem"), publicKey); err != nil {
		t.Fatal(err)
	}
	return config.Config{
		HTTP: config.HTTP{
			Addr:              "127.0.0.1:0",
			ReadHeaderTimeout: testTimeout,
			ReadTimeout:       testTimeout,
			WriteTimeout:      testTimeout,
			IdleTimeout:       testTimeout,
			MaxHeaderBytes:    16 << 10,
			MaxInFlight:       10,
		},
		Admin:     config.Admin{Addr: "127.0.0.1:0"},
		Auth:      config.Auth{PublicKeyFile: publicKey, Issuer: "test", Audience: "test"},
		RateLimit: config.RateLimit{IPRate: 100, IPBurst: 100, SubjectRate: 100, SubjectBurst: 100, MaxKeys: 10},
		// Nobody listens on this port.
		Database: config.Database{
			Host: "127.0.0.1", Port: 1, Name: "xmapi", User: "xmapi", SSLMode: "disable", MaxConns: 2,
		},
		Kafka: config.Kafka{Brokers: []string{"127.0.0.1:1"}, ProduceTimeout: testTimeout},
		Relay: config.Relay{BatchSize: 1, PollInterval: time.Second, Retention: time.Hour},
		Shutdown: config.Shutdown{
			HTTPTimeout: testTimeout, RelayTimeout: time.Second, TelemetryTimeout: time.Second,
		},
		Telemetry: config.Telemetry{Environment: "test"},
	}
}

// running is a service started by a test.
type running struct {
	apiURL, adminURL string
	stop             context.CancelFunc // what SIGTERM does
	done             chan error         // receives the result of run
	api, admin       net.Listener
	tel              *telemetry.Telemetry
	logs             *syncBuffer
	db               *fakeDatabase
}

// fakeDatabase answers every ping until a test makes it fail.
type fakeDatabase struct{ down, closed atomic.Bool }

func (d *fakeDatabase) Ping(context.Context) error {
	if d.down.Load() {
		return errors.New("connection refused")
	}
	return nil
}

func (d *fakeDatabase) Close() { d.closed.Store(true) }

func start(t *testing.T, cfg config.Config, api http.HandlerFunc) running {
	t.Helper()
	return startWithRelay(t, cfg, api, nil)
}

func startWithRelay(t *testing.T, cfg config.Config, api http.HandlerFunc, relay func(context.Context)) running {
	t.Helper()
	tel, err := telemetry.New(t.Context(), cfg.Telemetry, "test")
	if err != nil {
		t.Fatal(err)
	}
	logs, db := &syncBuffer{}, &fakeDatabase{}
	s := service{
		cfg:           cfg,
		logger:        telemetry.NewLogger(logs, slog.LevelInfo),
		tel:           tel,
		pingDB:        db.Ping,
		closeDB:       db.Close,
		api:           api,
		apiListener:   listen(t),
		adminListener: listen(t),
		relay:         relay,
	}
	ctx, stop := context.WithCancel(t.Context())
	t.Cleanup(stop)
	done := make(chan error, 1)
	go func() { done <- s.run(ctx) }()
	return running{
		apiURL:   "http://" + s.apiListener.Addr().String(),
		adminURL: "http://" + s.adminListener.Addr().String(),
		stop:     stop,
		done:     done,
		api:      s.apiListener,
		admin:    s.adminListener,
		tel:      tel,
		logs:     logs,
		db:       db,
	}
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// get returns the status code of a GET request, or 0 if it failed.
func get(ctx context.Context, url string) int {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func receive[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(testTimeout):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

func waitForStatus(t *testing.T, url string, want int) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for get(t.Context(), url) != want {
		if time.Now().After(deadline) {
			t.Fatalf("%s never returned %d", url, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestShutdownWaitsForRequests(t *testing.T) {
	t.Parallel()
	started, release := make(chan struct{}), make(chan struct{})
	svc := start(t, testConfig(t), func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		if r.Context().Err() != nil {
			w.WriteHeader(http.StatusInternalServerError)
		}
	})

	status := make(chan int, 1)
	go func() { status <- get(t.Context(), svc.apiURL) }()
	receive(t, started, "the request")

	svc.stop()
	waitForStatus(t, svc.adminURL+"/readyz", http.StatusServiceUnavailable)
	if svc.db.closed.Load() {
		t.Error("the database was closed while a request was in progress")
	}
	close(release)

	if got := receive(t, status, "the response"); got != http.StatusOK {
		t.Errorf("request in progress got status %d, want 200", got)
	}
	if err := receive(t, svc.done, "the shutdown"); err != nil {
		t.Errorf("run = %v, want nil", err)
	}
}

// The last requests may still create events, and the relay needs the database.
func TestRelayStopsBetweenAPIAndDatabase(t *testing.T) {
	t.Parallel()
	requestStarted, releaseRequest := make(chan struct{}), make(chan struct{})
	relayStopping, releaseRelay := make(chan struct{}), make(chan struct{})
	svc := startWithRelay(t, testConfig(t),
		func(http.ResponseWriter, *http.Request) {
			close(requestStarted)
			<-releaseRequest
		},
		func(ctx context.Context) {
			<-ctx.Done()
			close(relayStopping)
			<-releaseRelay
		})
	go get(t.Context(), svc.apiURL)
	receive(t, requestStarted, "the request")

	svc.stop()
	waitForStatus(t, svc.adminURL+"/readyz", http.StatusServiceUnavailable)
	select {
	case <-relayStopping:
		t.Error("the relay was stopped while a request was in progress")
	case <-time.After(50 * time.Millisecond):
	}
	close(releaseRequest)
	receive(t, relayStopping, "the relay to be stopped")
	time.Sleep(50 * time.Millisecond)
	if svc.db.closed.Load() {
		t.Error("the database was closed while the relay was still working")
	}
	close(releaseRelay)
	if err := receive(t, svc.done, "the shutdown"); err != nil {
		t.Errorf("run = %v, want nil", err)
	}
	if !svc.db.closed.Load() {
		t.Error("the database was not closed")
	}
}

func TestReadinessFollowsTheDatabase(t *testing.T) {
	t.Parallel()
	svc := start(t, testConfig(t), nil)
	waitForStatus(t, svc.adminURL+"/readyz", http.StatusOK)
	svc.db.down.Store(true)
	waitForStatus(t, svc.adminURL+"/readyz", http.StatusServiceUnavailable)
	if !strings.Contains(svc.logs.String(), "connection refused") {
		t.Errorf("the reason is not in the log:\n%s", svc.logs)
	}
	svc.db.down.Store(false)
	waitForStatus(t, svc.adminURL+"/readyz", http.StatusOK)

	svc.stop()
	if err := receive(t, svc.done, "the shutdown"); err != nil {
		t.Errorf("run = %v, want nil", err)
	}
	if !svc.db.closed.Load() {
		t.Error("the database was not closed")
	}
}

func TestDrainKeepsServing(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.Shutdown.DrainDelay = time.Second
	svc := start(t, cfg, func(http.ResponseWriter, *http.Request) {})
	waitForStatus(t, svc.adminURL+"/readyz", http.StatusOK)

	svc.stop()
	waitForStatus(t, svc.adminURL+"/readyz", http.StatusServiceUnavailable)
	if got := get(t.Context(), svc.apiURL); got != http.StatusOK {
		t.Errorf("new request during the drain got status %d, want 200", got)
	}
	if err := receive(t, svc.done, "the shutdown"); err != nil {
		t.Errorf("run = %v, want nil", err)
	}
}

// Our own work never takes this long, so the client is too slow. That does not
// make the stop a failure.
func TestShutdownCancelsSlowRequests(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.Shutdown.HTTPTimeout = 50 * time.Millisecond
	started, cancelled := make(chan struct{}), make(chan struct{})
	svc := start(t, cfg, func(_ http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
		close(cancelled)
	})

	go get(t.Context(), svc.apiURL)
	receive(t, started, "the request")
	svc.stop()
	receive(t, cancelled, "the request to be cancelled")
	if err := receive(t, svc.done, "the shutdown"); err != nil {
		t.Errorf("run = %v, want nil", err)
	}
	if !strings.Contains(svc.logs.String(), "too slow") {
		t.Errorf("the log does not mention the slow client:\n%s", svc.logs)
	}
}

// A service without one of its servers is useless, so it must end and say why.
func TestFailedServerStopsTheService(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"api", "admin"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			svc := start(t, testConfig(t), nil)
			waitForStatus(t, svc.adminURL+"/readyz", http.StatusOK)
			_ = map[string]net.Listener{"api": svc.api, "admin": svc.admin}[name].Close()
			if err := receive(t, svc.done, "the end"); !errors.Is(err, net.ErrClosed) {
				t.Errorf("run = %v, want the reason", err)
			}
			if !strings.Contains(svc.logs.String(), name+" server: ") {
				t.Errorf("the reason is not in the log:\n%s", svc.logs)
			}
		})
	}
}

// The end of the service is when its last spans are sent. Here the collector
// does not answer, which must neither go unnoticed nor count as a failure.
func TestShutdownSendsTheLastSpans(t *testing.T) {
	t.Parallel()
	collector := listen(t)
	defer collector.Close()
	cfg := testConfig(t)
	cfg.Shutdown.TelemetryTimeout = 100 * time.Millisecond
	cfg.Telemetry = config.Telemetry{OTLPEndpoint: collector.Addr().String(), OTLPInsecure: true, SampleRatio: 1}
	svc := start(t, cfg, nil)
	_, span := svc.tel.TracerProvider().Tracer("test").Start(t.Context(), "last")
	span.End()
	svc.stop()
	if err := receive(t, svc.done, "the shutdown"); err != nil {
		t.Errorf("run = %v, want nil", err)
	}
	if !strings.Contains(svc.logs.String(), "some telemetry was lost") {
		t.Errorf("the lost span is not in the log:\n%s", svc.logs)
	}
}

// Without these limits, a client that does nothing could keep a connection for
// ever.
func TestServerLimits(t *testing.T) {
	t.Parallel()
	limits := config.HTTP{ReadHeaderTimeout: 1, ReadTimeout: 2, WriteTimeout: 3, IdleTimeout: 4, MaxHeaderBytes: 5}
	s := service{cfg: config.Config{HTTP: limits}, logger: slog.New(slog.DiscardHandler)}
	srv := s.newServer(t.Context(), nil)
	got := config.HTTP{
		ReadHeaderTimeout: srv.ReadHeaderTimeout, ReadTimeout: srv.ReadTimeout, WriteTimeout: srv.WriteTimeout,
		IdleTimeout: srv.IdleTimeout, MaxHeaderBytes: srv.MaxHeaderBytes,
	}
	if got != limits {
		t.Errorf("limits = %+v, want %+v", got, limits)
	}
}

func TestServerErrorsAreLoggedAsJSON(t *testing.T) {
	t.Parallel()
	svc := start(t, testConfig(t), func(http.ResponseWriter, *http.Request) { panic("boom") })
	get(t.Context(), svc.apiURL)
	svc.stop()
	if err := receive(t, svc.done, "the shutdown"); err != nil {
		t.Errorf("run = %v, want nil", err)
	}

	var found bool
	for line := range strings.Lines(svc.logs.String()) {
		var record struct{ Level, Msg string }
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("log line %q is not JSON: %v", line, err)
		}
		found = found || record.Level == "ERROR" && strings.Contains(record.Msg, "boom")
	}
	if !found {
		t.Errorf("the net/http error is not in the log:\n%s", svc.logs)
	}
}

func TestServe(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	logs := &syncBuffer{}
	go func() { done <- Serve(ctx, testConfig(t), everything, "v1", telemetry.NewLogger(logs, slog.LevelInfo)) }()
	cancel()
	// Cancelling this early may also stop the start itself, which is fine.
	if err := receive(t, done, "Serve"); err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("Serve = %v", err)
	}
}

// The database does not answer. One request waits for it, which is all that the
// configuration allows, so the others are refused at once.
func TestServeUsesTheLimitOfTheConfig(t *testing.T) {
	t.Parallel()
	silent := listen(t)
	defer silent.Close()
	cfg := testConfig(t)
	cfg.HTTP.MaxInFlight = 1
	cfg.Database.Port = silent.Addr().(*net.TCPAddr).Port //nolint:errcheck,forcetypeassert // it listens on TCP
	cfg.Database.AcquireTimeout = 2 * time.Second
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	done, logs := make(chan error, 1), &syncBuffer{}
	go func() { done <- Serve(ctx, cfg, Parts{API: true}, "v1", telemetry.NewLogger(logs, slog.LevelInfo)) }()
	apiAddr, _ := waitForAddrs(t, logs)

	const requests = 5
	took := make(chan time.Duration, requests)
	for range requests {
		go func() {
			start := time.Now()
			get(t.Context(), "http://"+apiAddr+"/v1/companies/00000000-0000-0000-0000-0000000000ff")
			took <- time.Since(start)
		}()
	}
	refused := 0
	for range requests {
		if receive(t, took, "the answer") < time.Second {
			refused++
		}
	}
	if refused != requests-1 {
		t.Errorf("%d of %d requests were refused at once, want all but one", refused, requests)
	}
	stop()
	if err := receive(t, done, "the shutdown"); err != nil {
		t.Errorf("Serve = %v, want nil", err)
	}
}

// Without a database and Kafka the service still starts, is not ready, and
// stops in time.
func TestServeWithoutDependencies(t *testing.T) {
	t.Parallel()
	taken := listen(t)
	defer taken.Close()
	onlyRelay := testConfig(t)
	onlyRelay.HTTP.Addr = taken.Addr().String() // fails the start if the API is opened
	onlyRelay.Auth.PublicKeyFile = ""           // a relay has no callers
	tests := []struct {
		name  string
		cfg   config.Config
		parts Parts
	}{
		{"api", testConfig(t), Parts{API: true}},
		{"relay", onlyRelay, Parts{Relay: true}},
		{"both", testConfig(t), everything},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			done := make(chan error, 1)
			logs := &syncBuffer{}
			go func() { done <- Serve(ctx, tt.cfg, tt.parts, "v1", telemetry.NewLogger(logs, slog.LevelInfo)) }()

			apiAddr, adminAddr := waitForAddrs(t, logs)
			adminURL := "http://" + adminAddr
			waitForStatus(t, adminURL+"/readyz", http.StatusServiceUnavailable)
			if tt.parts.API {
				url := "http://" + apiAddr + "/v1/companies/00000000-0000-0000-0000-000000000001"
				if got := get(t.Context(), url); got != http.StatusServiceUnavailable {
					t.Errorf("reading a company = %d, want 503", got)
				}
			}
			if got := get(t.Context(), adminURL+"/healthz"); got != http.StatusOK {
				t.Errorf("/healthz = %d, want 200", got)
			}
			waitForRelay(t, logs, tt.parts.Relay)
			stop()
			if err := receive(t, done, "Serve"); err != nil {
				t.Errorf("Serve = %v, want nil", err)
			}
		})
	}
}

// waitForRelay checks whether a relay is running, by its complaint about the
// missing database.
func waitForRelay(t *testing.T, logs *syncBuffer, want bool) {
	t.Helper()
	const complaint = "relay cannot use the database"
	if !want {
		time.Sleep(50 * time.Millisecond)
		if strings.Contains(logs.String(), complaint) {
			t.Error("a relay is running")
		}
		return
	}
	for deadline := time.Now().Add(testTimeout); !strings.Contains(logs.String(), complaint); {
		if time.Now().After(deadline) {
			t.Fatalf("no relay is running:\n%s", logs)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitForAddrs reads the ports that the system has chosen from the log.
func waitForAddrs(t *testing.T, logs *syncBuffer) (api, admin string) {
	t.Helper()
	for deadline := time.Now().Add(testTimeout); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		for line := range strings.Lines(logs.String()) {
			var record struct {
				APIAddr   string `json:"api_addr"`
				AdminAddr string `json:"admin_addr"`
			}
			if json.Unmarshal([]byte(line), &record) == nil && record.AdminAddr != "" {
				return record.APIAddr, record.AdminAddr
			}
		}
	}
	t.Fatalf("the addresses are not in the log:\n%s", logs)
	return "", ""
}

func TestServePortInUse(t *testing.T) {
	t.Parallel()
	taken := listen(t)
	defer taken.Close()
	for _, server := range []string{"api", "admin"} {
		cfg := testConfig(t)
		if server == "api" {
			cfg.HTTP.Addr = taken.Addr().String()
		} else {
			cfg.Admin.Addr = taken.Addr().String()
		}
		err := Serve(t.Context(), cfg, everything, "v1", slog.New(slog.DiscardHandler))
		if err == nil || !strings.Contains(err.Error(), server+" server") {
			t.Errorf("%s port in use: error = %v", server, err)
		}
	}
}

func TestServeWithBadBrokers(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.Kafka.Brokers = []string{"host:port"}
	err := Serve(t.Context(), cfg, everything, "v1", slog.New(slog.DiscardHandler))
	if err == nil || !strings.Contains(err.Error(), "setting up the relay") {
		t.Errorf("Serve = %v, want an error about the relay", err)
	}
}

func TestServeWithoutKey(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.Auth.PublicKeyFile += ".none"
	err := Serve(t.Context(), cfg, everything, "v1", slog.New(slog.DiscardHandler))
	if err == nil || !strings.Contains(err.Error(), "setting up the login") {
		t.Errorf("Serve = %v, want an error about the login", err)
	}
}

// syncBuffer is a bytes.Buffer that is safe for concurrent use.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
