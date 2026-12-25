package httpapi

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"go.opentelemetry.io/otel/trace"

	"github.com/innoglobe/xmapi/internal/company"
)

// typePrefix makes the types of our own problems absolute URIs.
const typePrefix = "https://xmapi.dev/problems/"

// statusClientGone means that the client did not wait for the response. HTTP has
// no status for it; nginx also uses this one.
const statusClientGone = 499

// problem is an error response in the format of RFC 9457. It is also an error,
// so that the code that finds a problem in a request can return it.
type problem struct {
	Type     string         `json:"type"`
	Title    string         `json:"title"`
	Status   int            `json:"status"`
	Detail   string         `json:"detail"`
	Instance string         `json:"instance"`
	TraceID  string         `json:"traceId"`
	Errors   []fieldProblem `json:"errors,omitempty"`
}

// fieldProblem says what is wrong with one field of the body.
type fieldProblem struct {
	Pointer string `json:"pointer"` // a JSON pointer, such as /name
	Message string `json:"message"`
}

func (p *problem) Error() string { return p.Detail }

// plainProblem is a problem whose status already says everything.
func plainProblem(status int, detail string) *problem {
	return &problem{Type: "about:blank", Title: http.StatusText(status), Status: status, Detail: detail}
}

// ownProblem is a problem that has a type of its own, so that a program can tell
// it apart from others with the same status.
func ownProblem(status int, name, title, detail string) *problem {
	return &problem{Type: typePrefix + name, Title: title, Status: status, Detail: detail}
}

// malformedProblem is about a request that cannot be understood.
func malformedProblem(detail string, fields ...fieldProblem) *problem {
	p := ownProblem(http.StatusBadRequest, "malformed-request", "Malformed request", detail)
	p.Errors = fields
	return p
}

// validationProblem is about a body that is well-formed but breaks a rule.
func validationProblem(fields []fieldProblem) *problem {
	detail := "1 field is invalid."
	if len(fields) != 1 {
		detail = strconv.Itoa(len(fields)) + " fields are invalid."
	}
	p := ownProblem(http.StatusUnprocessableEntity, "validation", "Validation failed", detail)
	p.Errors = fields
	return p
}

func internalProblem() *problem {
	return plainProblem(http.StatusInternalServerError, "The request failed because of an internal error.")
}

// problemFor decides which response an error becomes. Errors that are not listed
// are our own fault, and the client learns nothing about them.
func problemFor(err error) *problem {
	if p, ok := errors.AsType[*problem](err); ok {
		return p
	}
	if invalid, ok := errors.AsType[*company.ValidationError](err); ok {
		fields := make([]fieldProblem, len(invalid.Fields))
		for i, f := range invalid.Fields {
			fields[i] = fieldProblem{Pointer: "/" + f.Field, Message: f.Msg}
		}
		return validationProblem(fields)
	}
	switch {
	case errors.Is(err, company.ErrNotFound):
		return ownProblem(http.StatusNotFound, "company-not-found", "Company not found",
			"There is no company with this ID.")
	case errors.Is(err, company.ErrNameTaken):
		return ownProblem(http.StatusConflict, "name-taken", "Name already taken",
			"Another company has this name. Upper and lower case make no difference.")
	case errors.Is(err, company.ErrVersionMismatch):
		return ownProblem(http.StatusPreconditionFailed, "version-mismatch", "Version mismatch",
			"The company does not have the version in If-Match. Read it again before you change it.")
	case errors.Is(err, company.ErrUnavailable):
		return ownProblem(http.StatusServiceUnavailable, "unavailable", "Temporarily unavailable",
			"The request may succeed if you try again in a moment.")
	default:
		return internalProblem()
	}
}

// writeError sends the response for an error, and logs the errors that somebody
// should look at.
func writeError(w http.ResponseWriter, r *http.Request, logger *slog.Logger, err error) {
	ctx := r.Context()
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		// Nobody will read this. It is for the access log and the metrics, where
		// it should count neither as a success nor as a failure of ours.
		w.WriteHeader(statusClientGone)
		return
	}
	p := problemFor(err)
	switch p.Status {
	case http.StatusTooManyRequests:
		w.Header().Set("Retry-After", "1") // at least one request per second is allowed
	case http.StatusInternalServerError:
		trace.SpanFromContext(ctx).RecordError(err)
		logger.LogAttrs(ctx, slog.LevelError, "request failed", slog.Any("error", err), requestID(w))
	case http.StatusServiceUnavailable:
		w.Header().Set("Retry-After", "1")
		logger.LogAttrs(ctx, slog.LevelWarn, "temporarily unavailable", slog.Any("error", err), requestID(w))
	}
	writeProblem(w, r, p)
}

// writeProblem sends p and adds what depends on the request.
func writeProblem(w http.ResponseWriter, r *http.Request, p *problem) {
	// Escaped, because the path can contain bytes that JSON does not allow.
	p.Instance = r.URL.EscapedPath()
	p.TraceID = trace.SpanContextFromContext(r.Context()).TraceID().String()
	body, err := json.Marshal(p)
	if err != nil {
		http.Error(w, http.StatusText(p.Status), p.Status) // our own texts can always be encoded
		return
	}
	send(w, p.Status, "application/problem+json", body)
}

func send(w http.ResponseWriter, status int, contentType string, body []byte) {
	w.Header().Set("Content-Type", contentType)
	// A browser must not guess: a name can look like HTML with a script.
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	// If this fails, the client is gone and there is nobody to tell.
	_, _ = w.Write(body) //nolint:gosec // the body is JSON, not HTML
}
