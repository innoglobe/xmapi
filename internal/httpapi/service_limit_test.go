package httpapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/innoglobe/xmapi/internal/company"
	"github.com/innoglobe/xmapi/internal/company/companytest"
	"github.com/innoglobe/xmapi/internal/telemetry"
)

// newNarrowAPI returns an API that works on one request at a time.
func newNarrowAPI(t *testing.T, companies CompanyService) (http.Handler, *telemetry.Telemetry) {
	t.Helper()
	opts, _, tel := newOptions(t)
	opts.Limits = newLimits(t, noLimits(), 1, tel.MeterProvider())
	opts.Companies = companies
	return NewHandler(opts), tel
}

func TestTooManyInProgress(t *testing.T) {
	t.Parallel()
	const all, one = "/v1/companies", "/v1/companies/" + idAcme
	started, finish := make(chan struct{}), make(chan struct{})
	h, tel := newNarrowAPI(t, brokenService{get: func(context.Context) error {
		select {
		case started <- struct{}{}:
			<-finish
			return company.ErrNotFound
		case <-time.After(5 * time.Second):
			return errors.New("the test did not expect this call")
		}
	}})
	done := make(chan int)
	read := func() { done <- do(t, h, http.MethodGet, one, "").Code }
	go read()
	<-started

	expectGauge := func(want string) {
		t.Helper()
		expectMetric(t, tel, "http_server_in_flight", "", want)
	}
	expectGauge("1")
	// The service would panic if one of these reached it.
	for _, r := range []struct{ method, path, body string }{
		{http.MethodPost, all, acme},
		{http.MethodGet, one, ""},
		{http.MethodPatch, one, `{}`},
		{http.MethodDelete, one, ""},
	} {
		rec := do(t, h, r.method, r.path, r.body)
		expectProblem(t, rec, problem{
			Type: typePrefix + "unavailable", Title: "Temporarily unavailable", Status: 503,
			Detail: "The request may succeed if you try again in a moment.", Instance: r.path,
		})
		if got := rec.Header().Get("Retry-After"); got != "1" {
			t.Errorf("%s: Retry-After = %q, want 1", r.method, got)
		}
	}
	expectMetric(t, tel, "http_server_rejected_total", `limit="in_flight"`, "4")
	// Bad requests do not get as far as the limit.
	if got := do(t, h, http.MethodPost, all, `null`).Code; got != 400 {
		t.Errorf("bad body = %d, want 400", got)
	}
	if got := do(t, h, http.MethodPost, all, acme, "Authorization", "").Code; got != 401 {
		t.Errorf("no token = %d, want 401", got)
	}

	close(finish)
	if got := <-done; got != 404 {
		t.Errorf("the first request = %d, want 404", got)
	}
	expectGauge("0")
	go read()
	<-started
	if got := <-done; got != 404 {
		t.Errorf("the next request = %d, want 404", got)
	}
}

// There is only one slot, so a call that keeps it blocks all that follow.
func TestEveryCallFreesItsSlot(t *testing.T) {
	t.Parallel()
	h, _ := newNarrowAPI(t, company.NewService(companytest.NewStore(), testClock(), testIDs()))
	path := do(t, h, http.MethodPost, "/v1/companies", acme).Header().Get("Location")
	for _, r := range []struct {
		method, body string
		want         int
	}{
		{http.MethodGet, "", 200},
		{http.MethodPatch, `{"employees":7}`, 200},
		{http.MethodDelete, "", 204},
		{http.MethodDelete, "", 404},
		{http.MethodPatch, `{}`, 404},
		{http.MethodGet, "", 404},
	} {
		if got := do(t, h, r.method, path, r.body).Code; got != r.want {
			t.Errorf("%s = %d, want %d", r.method, got, r.want)
		}
	}
}

func TestPanicFreesTheSlot(t *testing.T) {
	t.Parallel()
	h, _ := newNarrowAPI(t, brokenService{get: func(context.Context) error { panic("boom") }})
	for range 3 {
		if got := do(t, h, http.MethodGet, "/v1/companies/"+idAcme, "").Code; got != 500 {
			t.Errorf("status = %d, want 500", got)
		}
	}
}

// slowWriter is a client that does not read the response until it may.
type slowWriter struct {
	*httptest.ResponseRecorder
	started, finish chan struct{}
}

func (w slowWriter) Write(b []byte) (int, error) {
	close(w.started)
	<-w.finish
	return w.ResponseRecorder.Write(b)
}

func TestSlowClientsTakeNoSlot(t *testing.T) {
	t.Parallel()
	h, _ := newNarrowAPI(t, company.NewService(companytest.NewStore(), testClock(), testIDs()))
	const path = "/v1/companies/" + idAcme

	body, upload := io.Pipe()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/companies", body)
	req.Header.Set("Content-Type", jsonType)
	req.Header.Set("Authorization", "Bearer write-token")
	w := slowWriter{httptest.NewRecorder(), make(chan struct{}), make(chan struct{})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(w, req)
	}()

	_, _ = io.WriteString(upload, acme[:10]) // returns when the handler has read it
	if got := do(t, h, http.MethodGet, path, "").Code; got != 404 {
		t.Errorf("during a slow upload = %d, want 404", got)
	}
	_, _ = io.WriteString(upload, acme[10:])
	_ = upload.Close()
	<-w.started
	if got := do(t, h, http.MethodGet, path, "").Code; got != 200 {
		t.Errorf("during a slow download = %d, want 200", got)
	}
	close(w.finish)
	<-done
	if w.Code != 201 {
		t.Errorf("the slow request = %d, want 201", w.Code)
	}
}
