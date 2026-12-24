// Package company is the domain: what a valid company is, how it may change and
// which event each change produces. It knows nothing about HTTP, SQL or Kafka.
package company

import (
	"errors"
	"strings"
)

// Errors that callers tell apart with errors.Is.
var (
	ErrNotFound        = errors.New("company not found")
	ErrNameTaken       = errors.New("company name is already taken")
	ErrVersionMismatch = errors.New("company version does not match the precondition")
	// ErrUnavailable means that the store failed for a temporary reason and
	// that the same request may succeed later.
	ErrUnavailable = errors.New("company store is temporarily unavailable")
)

// Field names used in FieldError.Field and Event.Changed. They are the names
// that clients see in the API and in the events, so nobody has to translate them.
const (
	FieldName        = "name"
	FieldDescription = "description"
	FieldEmployees   = "amountOfEmployees"
	FieldRegistered  = "registered"
	FieldType        = "type"
)

// FieldError says what is wrong with one field.
type FieldError struct {
	Field string
	Msg   string
}

// ValidationError lists every invalid field of a command, so that a client can
// fix all of them at once.
type ValidationError struct {
	Fields []FieldError
}

func (e *ValidationError) Error() string {
	var b strings.Builder
	b.WriteString("invalid company")
	for i, f := range e.Fields {
		if i == 0 {
			b.WriteString(": ")
		} else {
			b.WriteString("; ")
		}
		b.WriteString(f.Field + " " + f.Msg)
	}
	return b.String()
}
