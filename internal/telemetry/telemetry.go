// Package telemetry sets up tracing, metrics and logging.
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	otelprom "go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/innoglobe/xmapi/internal/config"
)

const serviceName = "xmapi"

// Telemetry holds the OpenTelemetry providers. They are passed to the code
// that needs them instead of being registered as OpenTelemetry globals, so
// every dependency is visible and tests can run in parallel.
type Telemetry struct {
	tracerProvider *sdktrace.TracerProvider
	meterProvider  *sdkmetric.MeterProvider
	registry       *prometheus.Registry
}

// New creates the tracer and meter providers. It does not wait for the
// collector: the exporter connects in the background.
func New(ctx context.Context, cfg config.Telemetry, version string) (*Telemetry, error) {
	res := resource.NewWithAttributes(semconv.SchemaURL,
		semconv.ServiceName(serviceName),
		semconv.ServiceVersion(version),
		semconv.DeploymentEnvironmentNameKey.String(cfg.Environment),
	)

	registry := prometheus.NewRegistry()
	err := errors.Join(
		registry.Register(collectors.NewGoCollector()),
		registry.Register(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{})),
	)
	if err != nil {
		return nil, fmt.Errorf("registering runtime collectors: %w", err)
	}
	promExporter, err := otelprom.New(otelprom.WithRegisterer(registry))
	if err != nil {
		return nil, fmt.Errorf("creating prometheus exporter: %w", err)
	}

	traceOpts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		// Follow the caller's sampling decision; the ratio is for new traces.
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.SampleRatio))),
	}
	if cfg.OTLPEndpoint != "" {
		// With only the address, an environment variable of OpenTelemetry could
		// turn off the encryption.
		scheme := "https://"
		if cfg.OTLPInsecure {
			scheme = "http://"
		}
		traceExporter, err := otlptracegrpc.New(ctx, otlptracegrpc.WithEndpointURL(scheme+cfg.OTLPEndpoint))
		if err != nil {
			return nil, fmt.Errorf("creating trace exporter: %w", err)
		}
		// The batcher's queue is bounded and drops spans when it is full, so a
		// slow or missing collector never blocks a request.
		traceOpts = append(traceOpts, sdktrace.WithBatcher(traceExporter))
	}

	return &Telemetry{
		tracerProvider: sdktrace.NewTracerProvider(traceOpts...),
		meterProvider: sdkmetric.NewMeterProvider(
			sdkmetric.WithResource(res), sdkmetric.WithReader(promExporter), sdkmetric.WithView(requestDuration())),
		registry: registry,
	}, nil
}

// requestDuration sets the buckets for the duration of HTTP requests. The usual
// ones begin at 5 ms, but most of our requests take less. 50 and 150 ms are the
// goals for reads and changes.
func requestDuration() sdkmetric.View {
	return sdkmetric.NewView(
		sdkmetric.Instrument{Name: "http.server.request.duration"},
		sdkmetric.Stream{Aggregation: sdkmetric.AggregationExplicitBucketHistogram{
			Boundaries: []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.25, 0.5, 1, 2.5, 5, 10},
		}},
	)
}

// TracerProvider creates the tracers of the service.
func (t *Telemetry) TracerProvider() trace.TracerProvider { return t.tracerProvider }

// MeterProvider creates the meters of the service.
func (t *Telemetry) MeterProvider() metric.MeterProvider { return t.meterProvider }

// Propagator reads and writes the W3C traceparent and tracestate headers.
func (t *Telemetry) Propagator() propagation.TextMapPropagator { return propagation.TraceContext{} }

// MetricsHandler serves all metrics in the Prometheus format.
func (t *Telemetry) MetricsHandler(errorLog *log.Logger) http.Handler {
	return promhttp.HandlerFor(t.registry, promhttp.HandlerOpts{ErrorLog: errorLog})
}

// Shutdown sends the remaining spans and stops the providers. It returns when
// ctx ends, even if the collector does not answer.
func (t *Telemetry) Shutdown(ctx context.Context) error {
	if err := errors.Join(t.tracerProvider.Shutdown(ctx), t.meterProvider.Shutdown(ctx)); err != nil {
		return fmt.Errorf("shutting down telemetry: %w", err)
	}
	return nil
}
