package httpapi

import (
	"io"
	"net/http"
	"sync/atomic"
)

// Readiness tells the load balancer whether to send traffic to this instance.
// The zero value is ready.
type Readiness struct {
	stopping atomic.Bool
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
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if readiness.stopping.Load() {
			writeStatus(w, http.StatusServiceUnavailable, `{"status":"shutting down"}`)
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
