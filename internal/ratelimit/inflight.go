package ratelimit

// InFlight limits how many calls run at the same time. Nobody waits for a slot:
// when all are in use, it is better to say so at once than to build a queue.
type InFlight struct{ slots chan struct{} }

// NewInFlight returns a limit of n calls.
func NewInFlight(n int) *InFlight { return &InFlight{slots: make(chan struct{}, n)} }

// Acquire takes a slot, or returns false if there is none. The caller must give
// it back with Release.
func (f *InFlight) Acquire() bool {
	select {
	case f.slots <- struct{}{}:
		return true
	default:
		return false
	}
}

// Release gives a slot back.
func (f *InFlight) Release() { <-f.slots }

// Count returns how many slots are in use.
func (f *InFlight) Count() int { return len(f.slots) }
