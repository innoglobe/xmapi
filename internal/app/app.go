// Package app wires the service together and controls its lifecycle.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"go.opentelemetry.io/otel"

	"github.com/innoglobe/xmapi/internal/config"
	"github.com/innoglobe/xmapi/internal/httpapi"
	"github.com/innoglobe/xmapi/internal/postgres"
	"github.com/innoglobe/xmapi/internal/telemetry"
)

// Serve runs the public API and the admin server until ctx is cancelled or a
// server fails, then shuts down gracefully.
func Serve(ctx context.Context, cfg config.Config, version string, logger *slog.Logger) error {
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
	defer pool.Close() // for a failed start; closing it twice is fine

	// Listen before serving, so that a port in use fails the start.
	var lc net.ListenConfig
	apiListener, err := lc.Listen(ctx, "tcp", cfg.HTTP.Addr)
	if err != nil {
		return fmt.Errorf("starting api server: %w", err)
	}
	adminListener, err := lc.Listen(ctx, "tcp", cfg.Admin.Addr)
	if err != nil {
		return errors.Join(fmt.Errorf("starting admin server: %w", err), apiListener.Close())
	}

	logger.InfoContext(ctx, "starting",
		slog.String("version", version),
		slog.String("api_addr", apiListener.Addr().String()),
		slog.String("admin_addr", adminListener.Addr().String()),
		slog.String("otlp_endpoint", cfg.Telemetry.OTLPEndpoint),
	)
	s := service{
		cfg:    cfg,
		logger: logger,
		tel:    tel,
		db:     pool,
		api: httpapi.NewHandler(httpapi.Options{
			TracerProvider: tel.TracerProvider(),
			MeterProvider:  tel.MeterProvider(),
			Propagator:     tel.Propagator(),
		}),
		apiListener:   apiListener,
		adminListener: adminListener,
	}
	return s.run(ctx)
}

// service is a wired service that is ready to run.
type service struct {
	cfg           config.Config
	logger        *slog.Logger
	tel           *telemetry.Telemetry
	db            database
	api           http.Handler
	apiListener   net.Listener
	adminListener net.Listener
}

// database is the part of the connection pool that the lifecycle needs.
type database interface {
	Ping(ctx context.Context) error
	Close()
}

func (s service) run(ctx context.Context) error {
	// The signal that cancels ctx must not cancel requests in progress, so
	// they get their own context. It is cancelled only if they take too long.
	requestCtx, cancelRequests := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelRequests()

	readiness := httpapi.NewReadiness(s.pingDatabase)
	api := s.newServer(requestCtx, s.api)
	admin := s.newServer(requestCtx, nil)
	admin.Handler = httpapi.NewAdminHandler(readiness, s.tel.MetricsHandler(admin.ErrorLog))

	failed := make(chan error, 2)
	go func() { failed <- serve(api, s.apiListener, "api") }()
	go func() { failed <- serve(admin, s.adminListener, "admin") }()

	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-failed:
	}

	// From here on ctx may be cancelled, but the shutdown still needs time.
	ctx = context.WithoutCancel(ctx)
	s.logger.InfoContext(ctx, "shutting down")

	// 1. Fail readiness and keep serving while the load balancer notices.
	readiness.Stop()
	time.Sleep(s.cfg.Shutdown.DrainDelay)

	// 2. Stop accepting requests and wait for those in progress.
	httpErr := s.stopAPI(ctx, api, cancelRequests)

	// 3. Close the database connections. No request needs them any more.
	s.db.Close()

	// 4. Send the last spans. A missing collector is not a failed shutdown.
	telCtx, cancelTel := context.WithTimeout(ctx, s.cfg.Shutdown.TelemetryTimeout)
	defer cancelTel()
	if err := s.tel.Shutdown(telCtx); err != nil {
		s.logger.WarnContext(ctx, "some telemetry was lost", slog.Any("error", err))
	}

	// 5. The admin server goes last, so probes work during the shutdown.
	adminErr := admin.Close()

	s.logger.InfoContext(ctx, "stopped")
	return errors.Join(runErr, httpErr, adminErr)
}

// pingDatabase logs why the database cannot be reached, because /readyz does
// not say it.
func (s service) pingDatabase(ctx context.Context) error {
	err := s.db.Ping(ctx)
	if err != nil {
		s.logger.WarnContext(ctx, "database unavailable", slog.Any("error", err))
	}
	return err
}

// stopAPI waits for the requests in progress. When the time is up it cancels
// their context, so that they stop their work, and closes the connections.
func (s service) stopAPI(ctx context.Context, api *http.Server, cancelRequests context.CancelFunc) error {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.Shutdown.HTTPTimeout)
	defer cancel()
	err := api.Shutdown(ctx)
	if err == nil {
		return nil
	}
	cancelRequests()
	return errors.Join(fmt.Errorf("waiting for requests in progress: %w", err), api.Close())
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
