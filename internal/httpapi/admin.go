package httpapi

import (
	"context"
	"io"
	"net/http"
	"sync/atomic"
	"time"
)

// pingTimeout is how long the database may take to answer /readyz, once there is
// a free connection.
const pingTimeout = 500 * time.Millisecond

// Readiness tells the load balancer whether to send traffic to this instance.
// It is ready if the database answers and no shutdown has begun.
type Readiness struct {
	pingDatabase func(context.Context) error
	timeout      time.Duration
	stopping     atomic.Bool
}

// NewReadiness returns a Readiness that calls pingDatabase for every probe. The
// probe waits longer than acquireTimeout, the time that a request waits for a
// free connection. So a busy database does not look like a missing one.
func NewReadiness(pingDatabase func(context.Context) error, acquireTimeout time.Duration) *Readiness {
	return &Readiness{pingDatabase: pingDatabase, timeout: acquireTimeout + pingTimeout}
}

// Stop makes /readyz fail from now on. It is called when a shutdown begins.
func (r *Readiness) Stop() { r.stopping.Store(true) }

// NewAdminHandler returns the handler of the internal admin server. It is not
// traced, because frequent probes and scrapes would bury the real requests.
func NewAdminHandler(readiness *Readiness, metrics http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeStatus(w, http.StatusOK, `{"status":"ok"}`)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if readiness.stopping.Load() {
			writeStatus(w, http.StatusServiceUnavailable, `{"status":"shutting down"}`)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), readiness.timeout)
		defer cancel()
		if err := readiness.pingDatabase(ctx); err != nil {
			writeStatus(w, http.StatusServiceUnavailable, `{"status":"database unavailable"}`)
			return
		}
		writeStatus(w, http.StatusOK, `{"status":"ready"}`)
	})
	mux.Handle("GET /metrics", metrics)
	return mux
}

func writeStatus(w http.ResponseWriter, code int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = io.WriteString(w, body) // the client is gone; there is nobody to tell
}
