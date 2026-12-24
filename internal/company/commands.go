package company

import (
	"slices"
	"uuid"
)

// Fields are the fields of a company that a client can set.
type Fields struct {
	Name        Optional[string]
	Description Optional[string]
	Employees   Optional[int64]
	Registered  Optional[bool]
	Type        Optional[string]
}

// CreateCommand asks for a new company. Every field except Description is
// required. Actor is the authenticated caller.
type CreateCommand struct {
	Fields
	Actor string
}

// PatchCommand changes the fields that are set and keeps the others. A null
// Description removes it; the other fields cannot be null.
type PatchCommand struct {
	ID      uuid.UUID
	IfMatch Precondition
	Fields
	Actor string
}

// DeleteCommand removes a company.
type DeleteCommand struct {
	ID      uuid.UUID
	IfMatch Precondition
	Actor   string
}

// Optional is a command field that tells apart three cases a pointer cannot:
// absent (Set is false), null (Set and Null are true) and a value.
type Optional[T any] struct {
	Set   bool
	Null  bool
	Value T
}

// Precondition says which versions of a company a command may change. It is the
// parsed form of an If-Match header. The zero value allows every version.
type Precondition struct {
	Set      bool    // the caller sent a precondition
	Any      bool    // any version, as long as the company exists
	Versions []int64 // the allowed versions if Any is false
}

// Allows reports whether a company at this version may be changed.
func (p Precondition) Allows(version int64) bool {
	return !p.Set || p.Any || slices.Contains(p.Versions, version)
}
