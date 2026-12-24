package httpapi

import (
	"encoding/json/v2"
	"net/http"

	"go.opentelemetry.io/otel/trace"
)

// problem is an error response in the format of RFC 9457.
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

// plainProblem is a problem whose status already says everything.
func plainProblem(status int, detail string) *problem {
	return &problem{Type: "about:blank", Title: http.StatusText(status), Status: status, Detail: detail}
}

func internalProblem() *problem {
	return plainProblem(http.StatusInternalServerError, "The request failed because of an internal error.")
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
	w.WriteHeader(status)
	// If this fails, the client is gone and there is nobody to tell.
	_, _ = w.Write(body) //nolint:gosec // the body is JSON, not HTML
}
