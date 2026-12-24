package company

import "slices"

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
