package company

import "uuid"

// CreateCommand asks for a new company. Every field except Description is
// required. Actor is the authenticated caller.
type CreateCommand struct {
	Name        Optional[string]
	Description Optional[string]
	Employees   Optional[int64]
	Registered  Optional[bool]
	Type        Optional[string]
	Actor       string
}

// PatchCommand changes the fields that are set and keeps the others. A null
// Description removes it; the other fields cannot be null.
type PatchCommand struct {
	ID          uuid.UUID
	IfMatch     Precondition
	Name        Optional[string]
	Description Optional[string]
	Employees   Optional[int64]
	Registered  Optional[bool]
	Type        Optional[string]
	Actor       string
}

// DeleteCommand removes a company.
type DeleteCommand struct {
	ID      uuid.UUID
	IfMatch Precondition
	Actor   string
}
