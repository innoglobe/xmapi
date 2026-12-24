package httpapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/innoglobe/xmapi/internal/config"
	"github.com/innoglobe/xmapi/internal/ratelimit"
)

// Limits protect the service from too many requests.
type Limits struct {
	proxies  ratelimit.Proxies
	clients  *ratelimit.Limiter[netip.Prefix] // for all requests
	actors   *ratelimit.Limiter[string]       // for changes
	inFlight *ratelimit.InFlight              // for calls of the service
	rejected metric.Int64Counter
}

// NewLimits returns the limits of the API and registers their metrics.
func NewLimits(cfg config.RateLimit, maxInFlight int, mp metric.MeterProvider) (*Limits, error) {
	proxies, err := cfg.Proxies()
	if err != nil {
		return nil, err
	}
	clients, err := ratelimit.NewLimiter[netip.Prefix](cfg.IPRate, cfg.IPBurst, cfg.MaxKeys)
	if err != nil {
		return nil, err
	}
	actors, err := ratelimit.NewLimiter[string](cfg.SubjectRate, cfg.SubjectBurst, cfg.MaxKeys)
	if err != nil {
		return nil, err
	}
	inFlight := ratelimit.NewInFlight(maxInFlight)
	meter := mp.Meter("github.com/innoglobe/xmapi/internal/httpapi")
	rejected, err1 := meter.Int64Counter("http.server.rejected",
		metric.WithDescription("Requests that a limit has refused"))
	_, err2 := meter.Int64ObservableGauge("http.server.in_flight",
		metric.WithDescription("Requests that are being worked on, without those that are still sent or read"),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(int64(inFlight.Count()))
			return nil
		}))
	if err := errors.Join(err1, err2); err != nil {
		return nil, fmt.Errorf("creating metrics: %w", err)
	}
	return &Limits{proxies: proxies, clients: clients, actors: actors, inFlight: inFlight, rejected: rejected}, nil
}

// limitClients refuses requests of a client that sends too many, before they
// cost anything.
func limitClients(l *Limits, logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !l.clients.Allow(l.proxies.ClientKey(r)) {
			l.count(r.Context(), "ip")
			writeError(w, r, logger,
				plainProblem(http.StatusTooManyRequests, "There are too many requests from your address."))
			return
		}
		next.ServeHTTP(w, r)
	})
}

// checkActor refuses the changes of a caller that makes too many.
func (l *Limits) checkActor(ctx context.Context, actor string) error {
	if l.actors.Allow(actor) {
		return nil
	}
	l.count(ctx, "subject")
	return plainProblem(http.StatusTooManyRequests, "There are too many changes with your access token.")
}

// count adds a refused request to the metrics. They must not say whose it was:
// every address and every user would become a time series of its own.
func (l *Limits) count(ctx context.Context, limit string) {
	l.rejected.Add(ctx, 1, metric.WithAttributes(attribute.String("limit", limit)))
}
