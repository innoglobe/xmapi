package httpapi

import (
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/innoglobe/xmapi/internal/config"
	"github.com/innoglobe/xmapi/internal/telemetry"
)

// newOptions returns handler options that record spans in memory, and the
// telemetry that collects the metrics.
func newOptions(t testing.TB) (Options, *tracetest.SpanRecorder, *telemetry.Telemetry) {
	t.Helper()
	tel, err := telemetry.New(t.Context(), config.Telemetry{Environment: "test"}, "test")
	if err != nil {
		t.Fatal(err)
	}
	spans := tracetest.NewSpanRecorder()
	return Options{
		Tokens: fakeTokens{},
		// Tests that set their own limits want to see only the metrics of those.
		Limits:         newLimits(t, noLimits(), 100, noop.NewMeterProvider()),
		Logger:         slog.New(slog.DiscardHandler),
		TracerProvider: sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)),
		MeterProvider:  tel.MeterProvider(),
		Propagator:     tel.Propagator(),
	}, spans, tel
}

// noLimits returns limits that no test reaches by accident.
func noLimits() config.RateLimit {
	const most = 1_000_000
	return config.RateLimit{IPRate: most, IPBurst: most, SubjectRate: most, SubjectBurst: most, MaxKeys: 10}
}

func newLimits(t testing.TB, cfg config.RateLimit, maxInFlight int, mp metric.MeterProvider) *Limits {
	t.Helper()
	limits, err := NewLimits(cfg, maxInFlight, mp)
	if err != nil {
		t.Fatal(err)
	}
	return limits
}

func get(t testing.TB, h http.Handler, path string, header http.Header) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
	maps.Copy(req.Header, header)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestTracingRecordsRoute(t *testing.T) {
	t.Parallel()
	opts, spans, tel := newOptions(t)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /things/{id}", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })

	get(t, withMiddleware(mux, opts), "/things/42", http.Header{
		"Traceparent": {"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
	})

	ended := spans.Ended()
	if len(ended) != 1 {
		t.Fatalf("got %d spans, want 1", len(ended))
	}
	span := ended[0]
	if want := "GET /things/{id}"; span.Name() != want {
		t.Errorf("span name = %q, want %q", span.Name(), want)
	}
	attrs := attribute.NewSet(span.Attributes()...)
	if route, _ := attrs.Value("http.route"); route.AsString() != "/things/{id}" {
		t.Errorf("http.route = %q, want /things/{id}", route.AsString())
	}
	if got := span.SpanContext().TraceID().String(); got != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Errorf("trace ID = %s, want the caller's", got)
	}
	if got := span.Parent().SpanID().String(); got != "00f067aa0ba902b7" {
		t.Errorf("parent span ID = %s, want the caller's", got)
	}

	metrics := get(t, tel.MetricsHandler(nil), "/metrics", nil).Body.String()
	var found bool
	for line := range strings.Lines(metrics) {
		if strings.HasPrefix(line, "http_server_request_duration_seconds_count{") {
			found = strings.Contains(line, `http_route="/things/{id}"`) &&
				strings.Contains(line, `http_response_status_code="418"`) &&
				strings.HasSuffix(line, " 1\n")
		}
	}
	if !found {
		t.Error("metrics have no request duration with the route and status")
	}
}

// Most requests take less than 5 ms, where the usual buckets begin, and one of
// our goals is 150 ms. Without buckets there, the metrics could only guess.
func TestDurationBuckets(t *testing.T) {
	t.Parallel()
	opts, _, tel := newOptions(t)
	get(t, withMiddleware(http.NewServeMux(), opts), "/", nil)
	metrics := get(t, tel.MetricsHandler(nil), "/metrics", nil).Body.String()
	for _, le := range []string{"0.001", "0.0025", "0.05", "0.15", "10"} {
		if !regexp.MustCompile(`http_server_request_duration_seconds_bucket{.*le="` + le + `"}`).MatchString(metrics) {
			t.Errorf("the duration of requests has no bucket up to %s s", le)
		}
	}
}

// The traces are sent in the background. If the collector does not take them,
// they are lost, but the requests do not wait.
func TestCollectorDoesNotAnswer(t *testing.T) {
	t.Parallel()
	var lc net.ListenConfig
	collector, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0") // accepts and says nothing
	if err != nil {
		t.Fatal(err)
	}
	defer collector.Close()
	tel, err := telemetry.New(t.Context(), config.Telemetry{
		Environment: "test", OTLPEndpoint: collector.Addr().String(), OTLPInsecure: true, SampleRatio: 1,
	}, "test")
	if err != nil {
		t.Fatal(err)
	}
	opts, _, _ := newOptions(t)
	opts.TracerProvider = tel.TracerProvider()
	h := NewHandler(opts)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 3000 { // more than the queue holds (2048)
			if rec := get(t, h, "/nope", nil); rec.Code != http.StatusNotFound {
				t.Errorf("status = %d, want 404", rec.Code)
				return
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the requests wait for the collector")
	}
}
