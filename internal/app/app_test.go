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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/innoglobe/xmapi/internal/config"
	"github.com/innoglobe/xmapi/internal/telemetry"
)

const testTimeout = 5 * time.Second

func testConfig() config.Config {
	return config.Config{
		HTTP: config.HTTP{
			Addr:              "127.0.0.1:0",
			ReadHeaderTimeout: testTimeout,
			ReadTimeout:       testTimeout,
			WriteTimeout:      testTimeout,
			IdleTimeout:       testTimeout,
			MaxHeaderBytes:    16 << 10,
		},
		Admin: config.Admin{Addr: "127.0.0.1:0"},
		// Nobody listens on this port.
		Database: config.Database{
			Host: "127.0.0.1", Port: 1, Name: "xmapi", User: "xmapi", SSLMode: "disable", MaxConns: 2,
		},
		Shutdown:  config.Shutdown{HTTPTimeout: testTimeout, TelemetryTimeout: time.Second},
		Telemetry: config.Telemetry{Environment: "test"},
	}
}

// running is a service started by a test.
type running struct {
	apiURL, adminURL string
	stop             context.CancelFunc // what SIGTERM does
	done             chan error         // receives the result of run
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
	tel, err := telemetry.New(t.Context(), cfg.Telemetry, "test")
	if err != nil {
		t.Fatal(err)
	}
	logs, db := &syncBuffer{}, &fakeDatabase{}
	s := service{
		cfg:           cfg,
		logger:        telemetry.NewLogger(logs, slog.LevelInfo),
		tel:           tel,
		db:            db,
		api:           api,
		apiListener:   listen(t),
		adminListener: listen(t),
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
	svc := start(t, testConfig(), func(w http.ResponseWriter, r *http.Request) {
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

func TestReadinessFollowsTheDatabase(t *testing.T) {
	t.Parallel()
	svc := start(t, testConfig(), nil)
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
	cfg := testConfig()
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

func TestShutdownCancelsSlowRequests(t *testing.T) {
	t.Parallel()
	cfg := testConfig()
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
	if err := receive(t, svc.done, "the shutdown"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("run = %v, want context.DeadlineExceeded", err)
	}
}

func TestServerErrorsAreLoggedAsJSON(t *testing.T) {
	t.Parallel()
	svc := start(t, testConfig(), func(http.ResponseWriter, *http.Request) { panic("boom") })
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
	go func() { done <- Serve(ctx, testConfig(), "v1", telemetry.NewLogger(logs, slog.LevelInfo)) }()
	cancel()
	// Cancelling this early may also stop the start itself, which is fine.
	if err := receive(t, done, "Serve"); err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("Serve = %v", err)
	}
}

func TestServeWithoutDatabase(t *testing.T) {
	t.Parallel()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	done := make(chan error, 1)
	logs := &syncBuffer{}
	go func() { done <- Serve(ctx, testConfig(), "v1", telemetry.NewLogger(logs, slog.LevelInfo)) }()

	adminURL := "http://" + waitForAdminAddr(t, logs)
	waitForStatus(t, adminURL+"/readyz", http.StatusServiceUnavailable)
	if got := get(t.Context(), adminURL+"/healthz"); got != http.StatusOK {
		t.Errorf("/healthz = %d, want 200", got)
	}
	stop()
	if err := receive(t, done, "Serve"); err != nil {
		t.Errorf("Serve = %v, want nil", err)
	}
}

// waitForAdminAddr reads the port that the system has chosen from the log.
func waitForAdminAddr(t *testing.T, logs *syncBuffer) string {
	t.Helper()
	for deadline := time.Now().Add(testTimeout); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		for line := range strings.Lines(logs.String()) {
			var record struct {
				AdminAddr string `json:"admin_addr"`
			}
			if json.Unmarshal([]byte(line), &record) == nil && record.AdminAddr != "" {
				return record.AdminAddr
			}
		}
	}
	t.Fatalf("the admin address is not in the log:\n%s", logs)
	return ""
}

func TestServePortInUse(t *testing.T) {
	t.Parallel()
	taken := listen(t)
	defer taken.Close()
	for _, server := range []string{"api", "admin"} {
		cfg := testConfig()
		if server == "api" {
			cfg.HTTP.Addr = taken.Addr().String()
		} else {
			cfg.Admin.Addr = taken.Addr().String()
		}
		err := Serve(t.Context(), cfg, "v1", slog.New(slog.DiscardHandler))
		if err == nil || !strings.Contains(err.Error(), server+" server") {
			t.Errorf("%s port in use: error = %v", server, err)
		}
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
