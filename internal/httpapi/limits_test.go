package httpapi

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/innoglobe/xmapi/internal/company"
	"github.com/innoglobe/xmapi/internal/company/companytest"
	"github.com/innoglobe/xmapi/internal/config"
	"github.com/innoglobe/xmapi/internal/telemetry"
)

// newLimitedAPI returns the API with the limits of cfg. All requests of a test
// come through a proxy that is trusted.
func newLimitedAPI(t *testing.T, cfg config.RateLimit) (http.Handler, *telemetry.Telemetry) {
	t.Helper()
	cfg.TrustedProxies = []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")} // httptest uses it
	opts, _, tel := newOptions(t)
	opts.Limits = newLimits(t, cfg, 100, tel.MeterProvider())
	opts.Companies = company.NewService(companytest.NewStore(), testClock(), testIDs())
	return NewHandler(opts), tel
}

// expectMetric looks for a line in the metrics. The labels between the name and
// the value may be in any order.
func expectMetric(t *testing.T, tel *telemetry.Telemetry, name, label, value string) {
	t.Helper()
	metrics := get(t, tel.MetricsHandler(nil), "/metrics", nil).Body.String()
	for line := range strings.Lines(metrics) {
		if strings.HasPrefix(line, name+"{") && strings.Contains(line, label) && strings.HasSuffix(line, " "+value+"\n") {
			return
		}
	}
	t.Errorf("the metrics have no %s with %s and the value %s", name, label, value)
}

func expectTooMany(t *testing.T, rec *httptest.ResponseRecorder, path, detail string) {
	t.Helper()
	expectProblem(t, rec, problem{
		Type: "about:blank", Title: "Too Many Requests", Status: 429, Detail: detail, Instance: path,
	})
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Errorf("Retry-After = %q, want 1", got)
	}
}

func TestRequestsPerAddress(t *testing.T) {
	t.Parallel()
	cfg := noLimits()
	cfg.IPRate, cfg.IPBurst = 1, 3
	h, tel := newLimitedAPI(t, cfg)
	synctest.Test(t, func(t *testing.T) { // time stands still
		const path, tooMany = "/v1/companies/" + noID, "There are too many requests from your address."
		from := func(addr, method, path string) *httptest.ResponseRecorder {
			return do(t, h, method, path, "", "X-Forwarded-For", addr, "Authorization", "")
		}
		// Every request counts, whatever it is.
		for method, want := range map[string]int{http.MethodGet: 404, http.MethodDelete: 401, http.MethodPut: 405} {
			if got := from("1.1.1.1", method, path).Code; got != want {
				t.Errorf("%s = %d, want %d", method, got, want)
			}
		}
		expectTooMany(t, from("1.1.1.1", http.MethodGet, path), path, tooMany)
		expectTooMany(t, from("1.1.1.1", http.MethodDelete, path), path, tooMany)
		expectTooMany(t, from("1.1.1.1", http.MethodGet, "/nope"), "/nope", tooMany)
		expectTooMany(t, from("8.8.8.8, 1.1.1.1", http.MethodGet, path), path, tooMany) // forged
		if got := from("1.1.1.2", http.MethodGet, path).Code; got != 404 {
			t.Errorf("another address = %d, want 404", got)
		}
		expectMetric(t, tel, "http_server_rejected_total", `limit="ip"`, "4")

		time.Sleep(time.Second) // as Retry-After says
		if got := from("1.1.1.1", http.MethodGet, path).Code; got != 404 {
			t.Errorf("a second later = %d, want 404", got)
		}
		expectTooMany(t, from("1.1.1.1", http.MethodGet, path), path, tooMany)
	})
}

// Somebody who looks into the log for a client that gets errors must find it.
func TestRefusedRequestsAreLogged(t *testing.T) {
	t.Parallel()
	opts, _, tel := newOptions(t)
	var logs bytes.Buffer
	opts.Logger = telemetry.NewLogger(&logs, slog.LevelInfo)
	cfg := noLimits()
	cfg.IPRate, cfg.IPBurst = 1, 1
	opts.Limits = newLimits(t, cfg, 1, tel.MeterProvider())
	h := NewHandler(opts)
	get(t, h, "/nope", nil)
	rec := get(t, h, "/nope", http.Header{requestIDHeader: {"abc"}})
	lines := logLines(t, &logs, "request")
	if len(lines) != 2 || lines[1]["status"] != 429.0 || lines[1]["request_id"] != "abc" {
		t.Errorf("access log = %v, want two lines and the second with status 429", lines)
	}
	if got := rec.Header().Get(requestIDHeader); got != "abc" {
		t.Errorf("request ID = %q, want abc", got)
	}
}

func TestChangesPerUser(t *testing.T) {
	t.Parallel()
	cfg := noLimits()
	cfg.SubjectRate, cfg.SubjectBurst = 1, 2
	h, tel := newLimitedAPI(t, cfg)
	synctest.Test(t, func(t *testing.T) { // time stands still
		const all, one = "/v1/companies", "/v1/companies/" + idAcme
		const tooMany = "There are too many changes with your access token."
		status := func(want int, rec *httptest.ResponseRecorder) {
			t.Helper()
			if rec.Code != want {
				t.Errorf("status = %d %s, want %d", rec.Code, rec.Body, want)
			}
		}
		// These are refused before, so they do not count.
		for range 5 {
			status(401, do(t, h, http.MethodPost, all, acme, "Authorization", ""))
			status(403, do(t, h, http.MethodPost, all, acme, "Authorization", "Bearer read-token"))
		}
		status(201, do(t, h, http.MethodPost, all, acme, "X-Forwarded-For", "1.1.1.1"))
		status(400, do(t, h, http.MethodPost, all, `null`, "X-Forwarded-For", "1.1.1.2"))
		// The address does not matter, and neither does the operation.
		expectTooMany(t, do(t, h, http.MethodPost, all, acme, "X-Forwarded-For", "1.1.1.3"), all, tooMany)
		expectTooMany(t, do(t, h, http.MethodPatch, one, `{}`), one, tooMany)
		expectTooMany(t, do(t, h, http.MethodDelete, one, ""), one, tooMany)
		status(200, do(t, h, http.MethodGet, one, ""))
		status(200, do(t, h, http.MethodPatch, one, `{}`, "Authorization", "Bearer other-token"))
		expectMetric(t, tel, "http_server_rejected_total", `limit="subject"`, "3")

		time.Sleep(time.Second)
		status(200, do(t, h, http.MethodPatch, one, `{}`))
	})
}

func TestNewLimitsRejects(t *testing.T) {
	t.Parallel()
	_, _, tel := newOptions(t)
	cfg := noLimits()
	cfg.MaxKeys = 0
	if _, err := NewLimits(cfg, 1, tel.MeterProvider()); err == nil {
		t.Errorf("no error for %+v", cfg)
	}
}
