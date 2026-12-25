// Package httpapi is the HTTP adapter: it holds the handlers of the public API
// and of the internal admin server.
package httpapi

import (
	"log/slog"
	"net/http"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// maxBodySize is far more than a company needs. Only a long description in which
// every accent is an escaped character of its own could be larger.
const maxBodySize = 64 << 10

// Options holds what the public API handler depends on.
type Options struct {
	Companies      CompanyService
	Tokens         TokenVerifier
	Limits         *Limits
	Logger         *slog.Logger
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider
	Propagator     propagation.TextMapPropagator
}

// NewHandler returns the handler of the public API.
func NewHandler(opts Options) http.Handler {
	a := &api{
		companies: limitedService{next: opts.Companies, limits: opts.Limits},
		tokens:    opts.Tokens,
		limits:    opts.Limits,
		logger:    opts.Logger,
	}
	return withMiddleware(a.routes(), opts)
}

// withMiddleware adds everything that all requests have in common. The order
// matters: each step can rely on those around it, for example a panic is caught
// inside the access log, so its request is logged with status 500.
func withMiddleware(mux *http.ServeMux, opts Options) http.Handler {
	// The tracing starts the span before the route is known. RouteMiddleware
	// adds the route to the span name and to the metrics. It must be inside
	// everything that copies the request.
	h := otelhttp.RouteMiddleware(mux)
	h = http.MaxBytesHandler(h, maxBodySize)
	h = limitClients(opts.Limits, opts.Logger, h)
	h = recoverPanics(opts.Logger, h)
	h = logAccess(opts.Logger, opts.Limits.proxies, h)
	h = withRequestID(h)
	h = forbidSniffing(h)
	h = otelhttp.NewMiddleware("http.server",
		otelhttp.WithRouteTracking(),
		otelhttp.WithTracerProvider(opts.TracerProvider),
		otelhttp.WithMeterProvider(opts.MeterProvider),
		otelhttp.WithPropagators(opts.Propagator),
	)(h)
	return dropQuery(h)
}
