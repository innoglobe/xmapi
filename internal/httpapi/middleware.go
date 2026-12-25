package httpapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"
	"time"
	"uuid"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/innoglobe/xmapi/internal/ratelimit"
)

const requestIDHeader = "X-Request-Id" // the spelling that net/http uses

// dropQuery removes the query before the tracing can record it. We do not use
// one, but somebody could send a token there.
func dropQuery(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			withoutQuery, u := *r, *r.URL
			u.RawQuery = ""
			withoutQuery.URL = &u
			r = &withoutQuery
		}
		next.ServeHTTP(w, r)
	})
}

// forbidSniffing tells browsers not to guess the type of a body, because a name
// can look like HTML with a script. It covers the redirects of the router too.
func forbidSniffing(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		next.ServeHTTP(w, r)
	})
}

// withRequestID keeps the request ID of the caller, or creates one if it is
// missing or unusable. From here on it is in the headers of the response.
func withRequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(requestIDHeader)
		if !validRequestID(id) {
			id = uuid.New().String()
		}
		w.Header().Set(requestIDHeader, id)
		next.ServeHTTP(w, r)
	})
}

func validRequestID(id string) bool {
	return len(id) >= 1 && len(id) <= 128 && !strings.ContainsFunc(id, func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && !strings.ContainsRune("._-", r)
	})
}

// requestID returns the ID that withRequestID has chosen, for the log.
func requestID(w http.ResponseWriter) slog.Attr {
	return slog.String("request_id", w.Header().Get(requestIDHeader))
}

// actorKey is the context key under which logAccess waits for the actor.
type actorKey struct{}

// setLoggedActor tells the access log who is calling. Handlers get the actor as
// an argument and never from here.
func setLoggedActor(ctx context.Context, actor string) {
	if p, ok := ctx.Value(actorKey{}).(*string); ok {
		*p = actor
	}
}

// logAccess writes one line per request. It also corrects the address of the
// client in the trace, because the tracing believes everybody who sends one.
func logAccess(logger *slog.Logger, proxies ratelimit.Proxies, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		client := proxies.ClientAddr(r).String()
		trace.SpanFromContext(r.Context()).SetAttributes(attribute.String("client.address", client))
		var actor string // stays empty if nobody asks for a token
		ctx := context.WithValue(r.Context(), actorKey{}, &actor)
		rec := &recorder{ResponseWriter: w}
		// Deferred, so that a response that is cut off has a line too.
		defer func() {
			attrs := []slog.Attr{
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Int("status", rec.status),
				slog.Int64("size", rec.size),
				slog.Float64("duration_ms", float64(time.Since(start).Microseconds())/1000),
				slog.String("client", client),
				requestID(w),
			}
			if actor != "" {
				attrs = append(attrs, slog.String("actor", actor))
			}
			// A refused request (4xx) is a mistake of the client, not an error here.
			level := slog.LevelInfo
			if rec.status >= http.StatusInternalServerError {
				level = slog.LevelError
			}
			logger.LogAttrs(ctx, level, "request", attrs...)
		}()
		next.ServeHTTP(rec, r.WithContext(ctx))
	})
}

// recoverPanics turns a panic into a 500 response. Without it, net/http would
// drop the connection, and neither the trace nor our log would show an error.
func recoverPanics(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		rec := &recorder{ResponseWriter: w}
		defer func() {
			v := recover()
			if v == nil {
				return
			}
			err, ok := v.(error)
			if !ok {
				err = fmt.Errorf("%v", v)
			}
			if errors.Is(err, http.ErrAbortHandler) {
				panic(v) // the handler wants to cut the connection
			}
			span := trace.SpanFromContext(ctx)
			span.RecordError(err)
			span.SetStatus(codes.Error, "panic")
			logger.LogAttrs(ctx, slog.LevelError, "panic in handler",
				slog.Any("error", err), slog.String("stack", string(debug.Stack())), requestID(w))
			if rec.status != 0 {
				// The response has begun. Cut the connection, or half of a
				// response would look like a complete one.
				panic(http.ErrAbortHandler)
			}
			writeProblem(w, r, internalProblem())
		}()
		next.ServeHTTP(rec, r)
	})
}

// recorder remembers what was sent.
type recorder struct {
	http.ResponseWriter
	status int // 0 until the response begins
	size   int64
}

func (r *recorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *recorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	n, err := r.ResponseWriter.Write(b)
	r.size += int64(n)
	return n, err
}

// Unwrap lets http.ResponseController reach the original writer.
func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
