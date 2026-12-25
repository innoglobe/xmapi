package httpapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"
)

func TestAdminHandler(t *testing.T) {
	t.Parallel()
	var pingErr error
	const acquireTimeout = 3 * time.Second
	readiness := NewReadiness(func(ctx context.Context) error {
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) <= acquireTimeout {
			t.Errorf("the database check ends at %v; want a limit that is longer than %v", deadline, acquireTimeout)
		}
		return pingErr
	}, acquireTimeout)
	metrics := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "metrics") })
	h := NewAdminHandler(readiness, metrics)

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

	pingErr = errors.New("connection refused")
	check("/readyz", http.StatusServiceUnavailable, `{"status":"database unavailable"}`)
	// Still alive: a restart does not bring the database back.
	check("/healthz", http.StatusOK, `{"status":"ok"}`)
	pingErr = nil
	check("/readyz", http.StatusOK, `{"status":"ready"}`)

	readiness.Stop()
	check("/readyz", http.StatusServiceUnavailable, `{"status":"shutting down"}`)
	// Still alive: a restart in the middle of a drain would drop requests.
	check("/healthz", http.StatusOK, `{"status":"ok"}`)
}
