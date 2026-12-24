// Package httpapi is the HTTP adapter: it holds the handlers of the public API
// and of the internal admin server.
package httpapi

import (
	"net/http"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Options holds what the public API handler depends on.
type Options struct {
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider
	Propagator     propagation.TextMapPropagator
}

// NewHandler returns the handler of the public API.
func NewHandler(opts Options) http.Handler {
	return instrument(http.NewServeMux(), opts)
}

// instrument adds a server span and the HTTP metrics to every request.
//
// The outer middleware starts the span before the route is known.
// RouteMiddleware must sit directly around the mux: it reads the matched
// pattern and adds it to the span name and to the metrics.
func instrument(mux *http.ServeMux, opts Options) http.Handler {
	outer := otelhttp.NewMiddleware("http.server",
		otelhttp.WithRouteTracking(),
		otelhttp.WithTracerProvider(opts.TracerProvider),
		otelhttp.WithMeterProvider(opts.MeterProvider),
		otelhttp.WithPropagators(opts.Propagator),
	)
	return outer(otelhttp.RouteMiddleware(mux))
}
