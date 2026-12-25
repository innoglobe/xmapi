package httpapi

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"github.com/innoglobe/xmapi/internal/company"
	"github.com/innoglobe/xmapi/internal/company/companytest"
	"github.com/innoglobe/xmapi/internal/telemetry"
)

// expectProblem checks an error response, except for its trace ID.
func expectProblem(t *testing.T, rec *httptest.ResponseRecorder, want problem) {
	t.Helper()
	if rec.Code != want.Status {
		t.Errorf("status = %d, want %d", rec.Code, want.Status)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Errorf("Content-Type = %q", got)
	}
	expectNoSniffing(t, rec)
	var got problem
	if err := json.Unmarshal(rec.Body.Bytes(), &got, json.RejectUnknownMembers(true)); err != nil {
		t.Fatalf("%v in %s", err, rec.Body)
	}
	if len(got.TraceID) != 32 || strings.Trim(got.TraceID, "0") == "" {
		t.Errorf("traceId = %q", got.TraceID)
	}
	got.TraceID, want.TraceID = "", ""
	gotJSON, _ := json.Marshal(got)
	wantJSON, _ := json.Marshal(want)
	if !bytes.Equal(gotJSON, wantJSON) {
		t.Errorf("problem = %s\nwant      %s", gotJSON, wantJSON)
	}
}

// logLines returns the log records with this message.
func logLines(t *testing.T, logs *bytes.Buffer, msg string) []map[string]any {
	t.Helper()
	var found []map[string]any
	for line := range strings.Lines(logs.String()) {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatal(err)
		}
		if record["msg"] == msg {
			found = append(found, record)
		}
	}
	return found
}

func TestPanic(t *testing.T) {
	t.Parallel()
	opts, spans, _ := newOptions(t)
	var logs bytes.Buffer
	opts.Logger = telemetry.NewLogger(&logs, slog.LevelInfo)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /error", func(http.ResponseWriter, *http.Request) { panic(errors.New("secret reason")) })
	mux.HandleFunc("GET /text", func(http.ResponseWriter, *http.Request) { panic("secret reason") })
	mux.HandleFunc("GET /fine", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "fine") })
	h := withMiddleware(mux, opts)

	for i, path := range []string{"/error", "/text"} {
		rec := get(t, h, path, http.Header{requestIDHeader: {"abc"}})
		expectProblem(t, rec, problem{
			Type: "about:blank", Title: "Internal Server Error", Status: 500,
			Detail: "The request failed because of an internal error.", Instance: path,
		})
		span := spans.Ended()[i]
		if span.Status().Code != codes.Error || len(span.Events()) != 1 || span.Events()[0].Name != "exception" {
			t.Errorf("%s: span status %v with the events %v, want an exception", path, span.Status(), span.Events())
		}
		panics := logLines(t, &logs, "panic in handler")
		if len(panics) != i+1 {
			t.Fatalf("%s: %d lines about the panic, want %d", path, len(panics), i+1)
		}
		stack, _ := panics[i]["stack"].(string)
		if panics[i]["error"] != "secret reason" || panics[i]["request_id"] != "abc" || !strings.Contains(stack, "TestPanic") {
			t.Errorf("%s: log = %v", path, panics[i])
		}
	}
	if rec := get(t, h, "/fine", nil); rec.Body.String() != "fine" {
		t.Errorf("after the panics: %d %q", rec.Code, rec.Body)
	}

	access := logLines(t, &logs, "request")
	if len(access) != 3 {
		t.Fatalf("%d lines in the access log, want 3", len(access))
	}
	if access[0]["status"] != 500.0 || access[0]["request_id"] != "abc" || access[0]["trace_id"] == nil {
		t.Errorf("access log = %v, want status 500 with the IDs", access[0])
	}
}

// Half of a response must not look like a complete one.
func TestPanicAfterTheResponseBegan(t *testing.T) {
	t.Parallel()
	opts, spans, _ := newOptions(t)
	var logs bytes.Buffer
	opts.Logger = telemetry.NewLogger(&logs, slog.LevelInfo)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /half", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "half")
		_ = http.NewResponseController(w).Flush() // also checks that Unwrap works
		panic("too late")
	})
	mux.HandleFunc("GET /abort", func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) })
	srv := httptest.NewServer(withMiddleware(mux, opts))
	defer srv.Close()

	fetch := func(path string) (string, error) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := srv.Client().Do(req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		return string(body), err
	}
	if body, err := fetch("/half"); body != "half" || err == nil {
		t.Errorf("got %q, %v; want half a response and an error", body, err)
	}
	if body, err := fetch("/abort"); body != "" || err == nil {
		t.Errorf("got %q, %v; want only an error", body, err)
	}
	srv.Close() // waits for the handlers
	if n := len(logLines(t, &logs, "request")); n != 2 {
		t.Errorf("the access log has %d lines, want one for each request:\n%s", n, &logs)
	}
	if got := spans.Ended()[0].Status().Code; got != codes.Error {
		t.Errorf("status of the first span = %v, want an error", got)
	}
}

func TestAccessLog(t *testing.T) {
	t.Parallel()
	opts, spans, tel := newOptions(t)
	limits := noLimits()
	limits.TrustedProxies = []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")} // httptest uses it
	opts.Limits = newLimits(t, limits, 100, tel.MeterProvider())
	var logs bytes.Buffer
	opts.Logger = telemetry.NewLogger(&logs, slog.LevelInfo)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /things/{id}", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "12345") })
	get(t, withMiddleware(mux, opts), "/things/7?token=secret", http.Header{
		requestIDHeader: {"abc"}, "X-Forwarded-For": {"6.6.6.6, 1.1.1.1"}, // the first one is forged
	})

	if strings.Contains(logs.String(), "secret") {
		t.Errorf("the query is in the log: %s", &logs)
	}
	for _, attr := range spans.Ended()[0].Attributes() {
		if value := attr.Value.String(); strings.Contains(value, "secret") || strings.Contains(value, "6.6.6.6") {
			t.Errorf("the span has %s = %q", attr.Key, value)
		}
	}
	attrs := attribute.NewSet(spans.Ended()[0].Attributes()...)
	if client, _ := attrs.Value("client.address"); client.AsString() != "1.1.1.1" {
		t.Errorf("client.address = %q, want 1.1.1.1", client.AsString())
	}
	lines := logLines(t, &logs, "request")
	if len(lines) != 1 {
		t.Fatalf("%d lines, want 1", len(lines))
	}
	for key, want := range map[string]any{
		"level": "INFO", "method": "GET", "path": "/things/7", "status": 200.0, "size": 5.0, "request_id": "abc", "client": "1.1.1.1",
		"trace_id": spans.Ended()[0].SpanContext().TraceID().String(),
	} {
		if lines[0][key] != want {
			t.Errorf("%s = %v, want %v", key, lines[0][key], want)
		}
	}
	if ms, ok := lines[0]["duration_ms"].(float64); !ok || ms < 0 || ms > 10_000 {
		t.Errorf("duration_ms = %v", lines[0]["duration_ms"])
	}
}

// Only a failure of the service is an error. Otherwise, everybody could fill the
// log with errors by sending bad requests.
func TestAccessLogLevel(t *testing.T) {
	t.Parallel()
	for status, want := range map[int]string{200: "INFO", 304: "INFO", 401: "INFO", 404: "INFO", 499: "INFO", 500: "ERROR", 503: "ERROR"} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			t.Parallel()
			opts, _, _ := newOptions(t)
			var logs bytes.Buffer
			opts.Logger = telemetry.NewLogger(&logs, slog.LevelInfo)
			mux := http.NewServeMux()
			mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) })
			get(t, withMiddleware(mux, opts), "/", nil)
			if lines := logLines(t, &logs, "request"); len(lines) != 1 || lines[0]["level"] != want {
				t.Errorf("log = %v, want one line with level %s", lines, want)
			}
		})
	}
}

func TestRequestID(t *testing.T) {
	t.Parallel()
	opts, _, _ := newOptions(t)
	h := NewHandler(opts)
	for _, id := range []string{"a", "0194f3c2-7a1e-7b3c-9a51-3f0c2d1e8b7a", "A.b_C-9", strings.Repeat("x", 128)} {
		if got := get(t, h, "/", http.Header{requestIDHeader: {id}}).Header().Get(requestIDHeader); got != id {
			t.Errorf("request ID %q became %q", id, got)
		}
	}
	seen := make(map[string]bool)
	for _, id := range []string{"", "a b", "ä", "a\"b", "a\x00", strings.Repeat("x", 129)} {
		got := get(t, h, "/", http.Header{requestIDHeader: {id}}).Header().Get(requestIDHeader)
		if len(got) != 36 || seen[got] {
			t.Errorf("request ID %q became %q, want a new one", id, got)
		}
		seen[got] = true
	}
}

func TestRouterProblems(t *testing.T) {
	t.Parallel()
	opts, spans, _ := newOptions(t)
	h := NewHandler(opts)

	expectProblem(t, get(t, h, "/no%FFpe", nil), problem{
		Type: "about:blank", Title: "Not Found", Status: 404,
		Detail: "There is nothing at this path.", Instance: "/no%FFpe",
	})
	// The path must not end up in the span name: it would be unbounded.
	if ended := spans.Ended(); len(ended) != 1 || ended[0].Name() != "GET /" {
		t.Errorf("spans = %v, want one named GET /", ended)
	}
	expectProblem(t, get(t, h, "/v1/companies", nil), problem{
		Type: "about:blank", Title: "Method Not Allowed", Status: 405,
		Detail: "This path does not support the method GET.", Instance: "/v1/companies",
	})
	// The router redirects to the clean path, even if nothing is there.
	rec := get(t, h, "/a//b", nil)
	if rec.Code != http.StatusTemporaryRedirect || rec.Header().Get("Location") != "/a/b" {
		t.Errorf("/a//b = %d to %q, want a redirect to /a/b", rec.Code, rec.Header().Get("Location"))
	}
	expectNoSniffing(t, rec)
}

// The Allow header is written by hand, so it has to fit the routes.
func TestAllowFitsTheRoutes(t *testing.T) {
	t.Parallel()
	opts, _, _ := newOptions(t)
	opts.Companies = company.NewService(companytest.NewStore(), testClock(), testIDs())
	h := NewHandler(opts)
	for path, allow := range map[string]string{
		"/v1/companies":         "POST",
		"/v1/companies/" + noID: "DELETE, GET, HEAD, PATCH",
	} {
		for _, method := range []string{"CONNECT", "DELETE", "GET", "HEAD", "OPTIONS", "PATCH", "POST", "PUT", "TRACE", "ODD"} {
			rec := do(t, h, method, path, "")
			if refused := rec.Code == http.StatusMethodNotAllowed; refused == slices.Contains(strings.Split(allow, ", "), method) {
				t.Errorf("%s %s = %d, but %q is allowed", method, path, rec.Code, allow)
			} else if got := rec.Header().Get("Allow"); refused && got != allow {
				t.Errorf("%s %s: Allow = %q, want %q", method, path, got, allow)
			}
		}
	}
}
