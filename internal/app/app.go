// Package app wires the service together and controls its lifecycle.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"
	"uuid"

	"go.opentelemetry.io/otel"

	"github.com/innoglobe/xmapi/internal/auth"
	"github.com/innoglobe/xmapi/internal/company"
	"github.com/innoglobe/xmapi/internal/config"
	"github.com/innoglobe/xmapi/internal/httpapi"
	"github.com/innoglobe/xmapi/internal/kafka"
	"github.com/innoglobe/xmapi/internal/outbox"
	"github.com/innoglobe/xmapi/internal/postgres"
	"github.com/innoglobe/xmapi/internal/telemetry"
)

// closeTimeout limits the closing of the database connections. If a query was
// given up because the database did not answer, pgx keeps trying to say goodbye
// for 15 seconds, and we would be killed before the end of our own stop.
const closeTimeout = time.Second

// Parts selects what Serve runs. The admin server always runs.
type Parts struct {
	API   bool
	Relay bool
}

// Serve runs the selected parts until ctx is cancelled or a server fails, then
// shuts down gracefully.
func Serve(ctx context.Context, cfg config.Config, parts Parts, version string, logger *slog.Logger) error {
	// OpenTelemetry reports background errors, such as a failed export, only
	// through this global.
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
		logger.WarnContext(ctx, "telemetry error", slog.Any("error", err))
	}))
	tel, err := telemetry.New(ctx, cfg.Telemetry, version)
	if err != nil {
		return fmt.Errorf("setting up telemetry: %w", err)
	}

	// This does not connect yet. Without a database the service starts all the
	// same, and /readyz keeps traffic away until the database answers.
	pool, err := postgres.NewPool(ctx, cfg.Database, tel.TracerProvider(), tel.MeterProvider())
	if err != nil {
		return fmt.Errorf("setting up the database: %w", err)
	}
	// Only once, because the deferred call is for a failed start.
	closePool := sync.OnceFunc(func() { closeInTime(ctx, logger, pool.Close) })
	defer closePool()

	s := service{cfg: cfg, logger: logger, tel: tel, pingDB: pool.Ping, closeDB: closePool}
	if parts.Relay {
		publisher, err := kafka.NewPublisher(cfg.Kafka, tel.TracerProvider(), tel.Propagator(), logger)
		if err != nil {
			return fmt.Errorf("setting up the relay: %w", err)
		}
		defer publisher.Close()
		// The relay has its own connection, because its lock lives in it.
		connect := func(ctx context.Context) (outbox.Session, error) {
			return postgres.OpenOutboxSession(ctx, cfg.Database)
		}
		relay, err := outbox.NewRelay(
			cfg.Relay, cfg.Shutdown.RelayTimeout, connect, publisher, tel.MeterProvider(), logger)
		if err != nil {
			return fmt.Errorf("setting up the relay: %w", err)
		}
		s.relay = relay.Run
	}

	var tokens *auth.Verifier
	var limits *httpapi.Limits
	if parts.API {
		if tokens, err = auth.NewVerifier(cfg.Auth); err != nil {
			return fmt.Errorf("setting up the login: %w", err)
		}
		if limits, err = httpapi.NewLimits(cfg.RateLimit, cfg.HTTP.MaxInFlight, tel.MeterProvider()); err != nil {
			return fmt.Errorf("setting up the limits: %w", err)
		}
	}

	// Listen before serving, so that a port in use fails the start.
	var lc net.ListenConfig
	s.adminListener, err = lc.Listen(ctx, "tcp", cfg.Admin.Addr)
	if err != nil {
		return fmt.Errorf("starting admin server: %w", err)
	}
	apiAddr := ""
	if parts.API {
		s.apiListener, err = lc.Listen(ctx, "tcp", cfg.HTTP.Addr)
		if err != nil {
			return errors.Join(fmt.Errorf("starting api server: %w", err), s.adminListener.Close())
		}
		store := postgres.NewStore(pool, cfg.Database, cfg.Kafka.Topic, tel.Propagator())
		s.api = httpapi.NewHandler(httpapi.Options{
			Companies:      company.NewService(store, time.Now, uuid.NewV7),
			Tokens:         tokens,
			Limits:         limits,
			Logger:         logger,
			TracerProvider: tel.TracerProvider(),
			MeterProvider:  tel.MeterProvider(),
			Propagator:     tel.Propagator(),
		})
		apiAddr = s.apiListener.Addr().String()
	}

	logger.InfoContext(ctx, "starting",
		slog.String("version", version),
		slog.String("api_addr", apiAddr),
		slog.String("admin_addr", s.adminListener.Addr().String()),
		slog.Bool("relay", parts.Relay),
		slog.String("otlp_endpoint", cfg.Telemetry.OTLPEndpoint),
	)
	return s.run(ctx)
}

// service is a wired service that is ready to run.
type service struct {
	cfg           config.Config
	logger        *slog.Logger
	tel           *telemetry.Telemetry
	pingDB        func(context.Context) error
	closeDB       func()
	adminListener net.Listener
	api           http.Handler // nil if the API does not run here
	apiListener   net.Listener
	relay         func(context.Context) // runs until its context ends; nil if the relay does not run here
}

func (s service) run(ctx context.Context) error {
	// The signal that cancels ctx must not cancel requests in progress, so
	// they get their own context. It is cancelled only if they take too long.
	requestCtx, cancelRequests := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelRequests()

	readiness := httpapi.NewReadiness(s.pingDatabase, s.cfg.Database.AcquireTimeout)
	api := s.newServer(requestCtx, s.api)
	admin := s.newServer(requestCtx, nil)
	admin.Handler = httpapi.NewAdminHandler(readiness, s.tel.MetricsHandler(admin.ErrorLog))

	// The relay also has its own context, because it stops after the API.
	relayCtx, stopRelay := context.WithCancel(context.WithoutCancel(ctx))
	defer stopRelay()
	var relay sync.WaitGroup

	failed := make(chan error, 2)
	go func() { failed <- serve(admin, s.adminListener, "admin") }()
	if s.api != nil {
		go func() { failed <- serve(api, s.apiListener, "api") }()
	}
	if s.relay != nil {
		relay.Go(func() { s.relay(relayCtx) })
	}

	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-failed:
		s.logger.ErrorContext(ctx, "a server has stopped by itself", slog.Any("error", runErr))
	}

	// From here on ctx may be cancelled, but the shutdown still needs time.
	ctx = context.WithoutCancel(ctx)
	s.logger.InfoContext(ctx, "shutting down")

	// 1. Fail readiness and keep serving while the load balancer notices.
	// 2. Stop accepting requests and wait for those in progress.
	readiness.Stop()
	var httpErr error
	if s.api != nil {
		time.Sleep(s.cfg.Shutdown.DrainDelay)
		httpErr = s.stopAPI(ctx, api, cancelRequests)
	}

	// 3. Let the relay finish its batch. It limits the time for that itself.
	stopRelay()
	relay.Wait()

	// 4. Close the database connections. Nothing needs them any more.
	s.closeDB()

	// 5. Send the last spans. A missing collector is not a failed shutdown.
	telCtx, cancelTel := context.WithTimeout(ctx, s.cfg.Shutdown.TelemetryTimeout)
	defer cancelTel()
	if err := s.tel.Shutdown(telCtx); err != nil {
		s.logger.WarnContext(ctx, "some telemetry was lost", slog.Any("error", err))
	}

	// 6. The admin server goes last, so probes work during the shutdown.
	adminErr := admin.Close()

	s.logger.InfoContext(ctx, "stopped")
	return errors.Join(runErr, httpErr, adminErr)
}

// pingDatabase logs why the database cannot be reached, because /readyz does
// not say it.
func (s service) pingDatabase(ctx context.Context) error {
	err := s.pingDB(ctx)
	if err != nil {
		s.logger.WarnContext(ctx, "database unavailable", slog.Any("error", err))
	}
	return err
}

// closeInTime waits at most closeTimeout for closePool. What is still open then
// ends with the process.
func closeInTime(ctx context.Context, logger *slog.Logger, closePool func()) {
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		closePool()
	}()
	select {
	case <-closed:
	case <-time.After(closeTimeout):
		logger.WarnContext(ctx, "the database does not answer, so its connections are not closed properly")
	}
}

// stopAPI waits for the requests in progress. When the time is up it cancels
// their context, so that they stop their work, and closes the connections.
//
// That is not an error. Our own work takes less time, as the configuration makes
// sure, so what is left are clients that send or read too slowly.
func (s service) stopAPI(ctx context.Context, api *http.Server, cancelRequests context.CancelFunc) error {
	waitCtx, cancel := context.WithTimeout(ctx, s.cfg.Shutdown.HTTPTimeout)
	defer cancel()
	err := api.Shutdown(waitCtx)
	if !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	s.logger.WarnContext(ctx, "some clients were too slow, so their connections are closed")
	cancelRequests()
	return api.Close()
}

func (s service) newServer(requestCtx context.Context, h http.Handler) *http.Server {
	return &http.Server{
		Handler:           h,
		ReadHeaderTimeout: s.cfg.HTTP.ReadHeaderTimeout,
		ReadTimeout:       s.cfg.HTTP.ReadTimeout,
		WriteTimeout:      s.cfg.HTTP.WriteTimeout,
		IdleTimeout:       s.cfg.HTTP.IdleTimeout,
		MaxHeaderBytes:    s.cfg.HTTP.MaxHeaderBytes,
		BaseContext:       func(net.Listener) context.Context { return requestCtx },
		// Without this, net/http writes its own errors as plain text.
		ErrorLog: slog.NewLogLogger(s.logger.Handler(), slog.LevelError),
	}
}

// serve blocks until the server stops. A requested stop is not an error.
func serve(srv *http.Server, l net.Listener, name string) error {
	if err := srv.Serve(l); !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("%s server: %w", name, err)
	}
	return nil
}
