package company

import (
	"fmt"
	"time"
	"uuid"
)

// Company is a valid company. Its fields can only hold valid values, because
// the constructors of their types reject everything else.
type Company struct {
	ID          uuid.UUID
	Name        Name
	Description Description
	Employees   EmployeeCount
	Registered  bool
	Type        Type
	Version     int64 // 1 after the creation, then one more with every change
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// newCompany validates a create command and returns version 1 of the company.
func newCompany(cmd CreateCommand, id uuid.UUID, now time.Time) (Company, error) {
	var errs fieldErrors
	c := Company{
		ID:          id,
		Name:        required(&errs, FieldName, cmd.Name, NewName),
		Description: description(&errs, cmd.Description),
		Employees:   required(&errs, FieldEmployees, cmd.Employees, NewEmployeeCount),
		Registered:  required(&errs, FieldRegistered, cmd.Registered, anyBool),
		Type:        required(&errs, FieldType, cmd.Type, NewType),
		Version:     1,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if err := errs.err(); err != nil {
		return Company{}, err
	}
	return c, nil
}

// FromDBCompany rebuilds a company from its stored values. An empty description
// means that there is none.
func FromDBCompany(
	id uuid.UUID, name, desc string, employees int64, registered bool, typ string,
	version int64, createdAt, updatedAt time.Time,
) (Company, error) {
	var errs fieldErrors
	c := Company{
		ID:          id,
		Name:        parse(&errs, FieldName, name, NewName),
		Description: parse(&errs, FieldDescription, desc, NewDescription),
		Employees:   parse(&errs, FieldEmployees, employees, NewEmployeeCount),
		Registered:  registered,
		Type:        parse(&errs, FieldType, typ, NewType),
		Version:     version,
		CreatedAt:   createdAt,
		UpdatedAt:   updatedAt,
	}
	if version < 1 {
		errs.add("version", "must be at least 1")
	}
	if err := errs.err(); err != nil {
		// Not wrapped with %w: bad stored data is our fault, and callers must
		// not mistake it for a ValidationError about the client's input.
		return Company{}, fmt.Errorf("stored company %s is corrupt: %v", id, err) //nolint:errorlint // see above
	}
	return c, nil
}

// fieldErrors collects the invalid fields of one command.
type fieldErrors []FieldError

func (e *fieldErrors) add(field, msg string) {
	*e = append(*e, FieldError{Field: field, Msg: msg})
}

func (e fieldErrors) err() error {
	if len(e) == 0 {
		return nil
	}
	return &ValidationError{Fields: e}
}

// parse converts a raw value with the constructor of its type and records the
// error, if there is one, under the field's name.
func parse[T, V any](errs *fieldErrors, field string, raw T, newValue func(T) (V, error)) V {
	v, err := newValue(raw)
	if err != nil {
		errs.add(field, err.Error())
	}
	return v
}

// required is parse for a field that must be present and not null.
func required[T, V any](errs *fieldErrors, field string, o Optional[T], newValue func(T) (V, error)) V {
	var zero V
	switch {
	case !o.Set:
		errs.add(field, "is required")
		return zero
	case o.Null:
		errs.add(field, "must not be null")
		return zero
	default:
		return parse(errs, field, o.Value, newValue)
	}
}

// description parses the only optional field. Absent, null and empty all mean
// that there is no description.
func description(errs *fieldErrors, o Optional[string]) Description {
	if !o.Set || o.Null {
		return Description{}
	}
	return parse(errs, FieldDescription, o.Value, NewDescription)
}

// anyBool is the constructor for a bool, where every value is valid.
func anyBool(b bool) (bool, error) { return b, nil }
