package company

// Optional is a command field that tells apart three cases a pointer cannot:
// absent (Set is false), null (Set and Null are true) and a value.
type Optional[T any] struct {
	Set   bool
	Null  bool
	Value T
}
