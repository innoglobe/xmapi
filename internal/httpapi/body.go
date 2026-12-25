package httpapi

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/innoglobe/xmapi/internal/company"
)

// companyRequest is the body of a create and of a patch. Both can have the same
// fields; the domain knows which of them a create needs.
type companyRequest struct {
	Name        optional[string] `json:"name"`
	Description optional[string] `json:"description"`
	Employees   optional[int64]  `json:"employees"`
	Registered  optional[bool]   `json:"registered"`
	Type        optional[string] `json:"type"`

	// Known, but not for clients. They get a better answer than "unknown field",
	// because someone may send back a company as it was in a response.
	ID        present `json:"id"`
	Version   present `json:"version"`
	CreatedAt present `json:"createdAt"`
	UpdatedAt present `json:"updatedAt"`
}

// optional adds the JSON decoding to company.Optional.
type optional[T any] struct{ company.Optional[T] }

// UnmarshalJSONFrom is only called if the field is in the body.
func (o *optional[T]) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	o.Set = true
	if dec.PeekKind() == jsontext.KindNull {
		o.Null = true
		return dec.SkipValue()
	}
	return json.UnmarshalDecode(dec, &o.Value)
}

// present is true if the field is in the body, whatever its value is.
type present bool

// UnmarshalJSONFrom is only called if the field is in the body.
func (p *present) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	*p = true
	return dec.SkipValue()
}

// readFields reads the body of a request that has one of the media types. If the
// body is not usable, the error is a *problem.
func readFields(w http.ResponseWriter, r *http.Request, mediaTypes ...string) (company.Fields, error) {
	got, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || !slices.Contains(mediaTypes, got) {
		accepted := strings.Join(mediaTypes, ", ")
		if r.Method == http.MethodPatch {
			w.Header().Set("Accept-Patch", accepted) // RFC 5789
		}
		return company.Fields{}, plainProblem(http.StatusUnsupportedMediaType, "The Content-Type must be: "+accepted)
	}

	body, err := io.ReadAll(r.Body)
	if tooLarge, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return company.Fields{}, plainProblem(http.StatusRequestEntityTooLarge,
			"The body must have at most "+strconv.FormatInt(tooLarge.Limit, 10)+" bytes.")
	}
	if errors.Is(err, os.ErrDeadlineExceeded) { // the ReadTimeout of the server
		return company.Fields{}, plainProblem(http.StatusRequestTimeout, "The body did not arrive in time.")
	}
	if err != nil {
		return company.Fields{}, malformedProblem("The body did not arrive completely.")
	}
	return decodeFields(body)
}

// decodeFields checks the shape of a body: its syntax, its field names and the
// JSON types. Whether the values make a valid company is decided by the domain.
func decodeFields(body []byte) (company.Fields, error) {
	// The decoder would accept null and leave everything empty. A patch with it
	// would look like a success.
	switch jsontext.Value(body).Kind() {
	case jsontext.KindBeginObject, jsontext.KindInvalid: // the decoder explains what is invalid
	default:
		return company.Fields{}, malformedProblem("The body must be a JSON object.")
	}
	var req companyRequest
	if err := json.Unmarshal(body, &req, json.RejectUnknownMembers(true)); err != nil {
		// The decoder stops at the first field that it does not like. If the JSON
		// is broken behind it, that is the bigger problem.
		if _, ok := errors.AsType[*json.SemanticError](err); ok {
			if syntax := json.Unmarshal(body, new(jsontext.Value)); syntax != nil {
				err = syntax
			}
		}
		return company.Fields{}, decodingProblem(err)
	}

	var readOnly []fieldProblem
	for _, f := range []struct {
		pointer string
		present present
	}{{"/id", req.ID}, {"/version", req.Version}, {"/createdAt", req.CreatedAt}, {"/updatedAt", req.UpdatedAt}} {
		if f.present {
			readOnly = append(readOnly, fieldProblem{f.pointer, "is set by the server"})
		}
	}
	if len(readOnly) > 0 {
		return company.Fields{}, validationProblem(readOnly)
	}
	return company.Fields{
		Name:        req.Name.Optional,
		Description: req.Description.Optional,
		Employees:   req.Employees.Optional,
		Registered:  req.Registered.Optional,
		Type:        req.Type.Optional,
	}, nil
}

// decodingProblem explains an error of the decoder. Its own text is not for
// clients: it contains Go types and parts of the body.
func decodingProblem(err error) *problem {
	if syntax, ok := errors.AsType[*jsontext.SyntacticError](err); ok {
		if errors.Is(err, jsontext.ErrDuplicateName) {
			return malformedProblem("The body has a field twice.",
				fieldProblem{string(syntax.JSONPointer), "must not be there twice"})
		}
		return malformedProblem(fmt.Sprintf("The body is not valid JSON, see byte %d.", syntax.ByteOffset))
	}
	semantic, ok := errors.AsType[*json.SemanticError](err)
	if !ok {
		return malformedProblem("The body cannot be read.")
	}
	pointer := string(semantic.JSONPointer)
	if errors.Is(err, json.ErrUnknownName) {
		return malformedProblem("The body has an unknown field.", fieldProblem{pointer, "is unknown"})
	}
	return validationProblem([]fieldProblem{{pointer, typeMessage(semantic)}})
}

func typeMessage(err *json.SemanticError) string {
	if errors.Is(err, strconv.ErrRange) {
		return "is out of range"
	}
	if err.GoType != nil {
		switch err.GoType.Kind() {
		case reflect.String:
			return "must be a string"
		case reflect.Int64:
			return "must be an integer"
		case reflect.Bool:
			return "must be true or false"
		}
	}
	return "has the wrong type"
}
