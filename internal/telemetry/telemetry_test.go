package telemetry

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/innoglobe/xmapi/internal/config"
)

func newTelemetry(t *testing.T, cfg config.Telemetry) *Telemetry {
	t.Helper()
	tel, err := New(t.Context(), cfg, "v1.2.3")
	if err != nil {
		t.Fatal(err)
	}
	return tel
}

func TestMetricsHandler(t *testing.T) {
	t.Parallel()
	tel := newTelemetry(t, config.Telemetry{Environment: "test"})
	counter, err := tel.MeterProvider().Meter("test").Int64Counter("demo.events")
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(t.Context(), 3)

	rec := httptest.NewRecorder()
	tel.MetricsHandler(nil).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	for _, want := range []string{
		"demo_events_total",
		"go_goroutines ",
		"process_cpu_seconds_total ",
		`service_name="xmapi"`,
		`service_version="v1.2.3"`,
		`deployment_environment_name="test"`,
	} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Errorf("metrics do not contain %q", want)
		}
	}
}

func TestSampling(t *testing.T) {
	t.Parallel()
	parent := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    mustTraceID(t, "4bf92f3577b34da6a3ce929d0e0e4736"),
		SpanID:     mustSpanID(t, "00f067aa0ba902b7"),
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})
	tests := []struct {
		name  string
		ratio float64
		ctx   context.Context
		want  bool
	}{
		{"new trace, ratio 1", 1, t.Context(), true},
		{"new trace, ratio 0", 0, t.Context(), false},
		{"sampled parent, ratio 0", 0, trace.ContextWithSpanContext(t.Context(), parent), true},
		{"unsampled parent, ratio 1", 1, trace.ContextWithSpanContext(t.Context(), parent.WithTraceFlags(0)), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tel := newTelemetry(t, config.Telemetry{SampleRatio: tt.ratio})
			_, span := tel.TracerProvider().Tracer("test").Start(tt.ctx, "op")
			defer span.End()
			if got := span.SpanContext().IsSampled(); got != tt.want {
				t.Errorf("sampled = %t, want %t", got, tt.want)
			}
		})
	}
}

// The exporter also reads environment variables of OpenTelemetry. They must not
// turn off the encryption that our own setting asks for, or turn it on.
func TestTracesAreEncrypted(t *testing.T) {
	for _, insecure := range []bool{false, true} {
		for _, env := range []string{"", "http://other:4317", "https://other:4317"} {
			t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", env)
			var lc net.ListenConfig
			ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			tel := newTelemetry(t, config.Telemetry{OTLPEndpoint: ln.Addr().String(), OTLPInsecure: insecure, SampleRatio: 1})
			_, span := tel.TracerProvider().Tracer("test").Start(t.Context(), "op")
			span.End()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			go func() { _ = tel.Shutdown(ctx) }() // sends the span
			conn, err := ln.Accept()
			if err != nil {
				t.Fatal(err)
			}
			first := make([]byte, 1)
			if _, err := conn.Read(first); err != nil {
				t.Fatal(err)
			}
			if encrypted := first[0] == 0x16; encrypted == insecure { // the first byte of a TLS handshake
				t.Errorf("insecure = %t, environment %q: encrypted = %t", insecure, env, encrypted)
			}
			_ = conn.Close()
			_ = ln.Close()
		}
	}
}

// A collector that accepts connections but never answers is the worst case:
// there is no connection error to fail fast on.
func TestShutdownIsBoundedWhenCollectorHangs(t *testing.T) {
	t.Parallel()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	tel := newTelemetry(t, config.Telemetry{OTLPEndpoint: ln.Addr().String(), OTLPInsecure: true, SampleRatio: 1})
	_, span := tel.TracerProvider().Tracer("test").Start(t.Context(), "op")
	span.End()

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := tel.Shutdown(ctx); err == nil {
		t.Error("Shutdown succeeded, want an error because the span was not sent")
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("Shutdown took %v, want about 200ms", elapsed)
	}
}
