package httpapi

import (
	"encoding/json/v2"
	"net/http"
	"strconv"

	"go.opentelemetry.io/otel/trace"
)

// typePrefix makes the types of our own problems absolute URIs.
const typePrefix = "https://xmapi.dev/problems/"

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

// malformedProblem is about a request that cannot be understood.
func malformedProblem(detail string, fields ...fieldProblem) *problem {
	return &problem{
		Type: typePrefix + "malformed-request", Title: "Malformed request", Status: http.StatusBadRequest,
		Detail: detail, Errors: fields,
	}
}

// validationProblem is about a body that is well-formed but breaks a rule.
func validationProblem(fields []fieldProblem) *problem {
	detail := "1 field is invalid."
	if len(fields) != 1 {
		detail = strconv.Itoa(len(fields)) + " fields are invalid."
	}
	return &problem{
		Type: typePrefix + "validation", Title: "Validation failed", Status: http.StatusUnprocessableEntity,
		Detail: detail, Errors: fields,
	}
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
