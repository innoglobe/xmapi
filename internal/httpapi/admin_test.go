package httpapi

import (
	"io"
	"net/http"
	"testing"
)

func TestAdminHandler(t *testing.T) {
	t.Parallel()
	var readiness Readiness
	metrics := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "metrics") })
	h := NewAdminHandler(&readiness, metrics)

	check := func(path string, wantCode int, wantBody string) {
		t.Helper()
		rec := get(t, h, path, nil)
		if rec.Code != wantCode || rec.Body.String() != wantBody {
			t.Errorf("GET %s = %d %q, want %d %q", path, rec.Code, rec.Body, wantCode, wantBody)
		}
	}

	check("/healthz", http.StatusOK, `{"status":"ok"}`)
	check("/readyz", http.StatusOK, `{"status":"ready"}`)
	check("/metrics", http.StatusOK, "metrics")

	readiness.Stop()
	check("/readyz", http.StatusServiceUnavailable, `{"status":"shutting down"}`)
	// Still alive: a restart in the middle of a drain would drop requests.
	check("/healthz", http.StatusOK, `{"status":"ok"}`)
}
