package company

// apply returns the company after the patch, and the names of the fields whose
// value changed. If nothing changed, the list is empty. It does not touch the
// version or the timestamps, and it has no side effects.
func (c Company) apply(p PatchCommand) (next Company, changed []string, err error) {
	var errs fieldErrors
	next = c
	if p.Name.Set {
		next.Name = required(&errs, FieldName, p.Name, NewName)
	}
	if p.Description.Set {
		next.Description = description(&errs, p.Description)
	}
	if p.Employees.Set {
		next.Employees = required(&errs, FieldEmployees, p.Employees, NewEmployeeCount)
	}
	if p.Registered.Set {
		next.Registered = required(&errs, FieldRegistered, p.Registered, anyBool)
	}
	if p.Type.Set {
		next.Type = required(&errs, FieldType, p.Type, NewType)
	}
	if err := errs.err(); err != nil {
		return Company{}, nil, err
	}
	return next, changedFields(c, next), nil
}

// changedFields compares normalised values, so sending " Acme" to a company
// that is called "Acme" is not a change.
func changedFields(a, b Company) []string {
	var changed []string
	if a.Name != b.Name {
		changed = append(changed, FieldName)
	}
	if a.Description != b.Description {
		changed = append(changed, FieldDescription)
	}
	if a.Employees != b.Employees {
		changed = append(changed, FieldEmployees)
	}
	if a.Registered != b.Registered {
		changed = append(changed, FieldRegistered)
	}
	if a.Type != b.Type {
		changed = append(changed, FieldType)
	}
	return changed
}
