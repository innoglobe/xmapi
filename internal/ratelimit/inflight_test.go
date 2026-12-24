package ratelimit

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestInFlight(t *testing.T) {
	t.Parallel()
	f := NewInFlight(2)
	for i, want := range []bool{true, true, false} {
		if got := f.Acquire(); got != want {
			t.Fatalf("slot %d: %t, want %t", i+1, got, want)
		}
	}
	f.Release()
	if f.Count() != 1 || !f.Acquire() || f.Acquire() {
		t.Errorf("want 1 slot again, %d are in use", f.Count())
	}
}

func TestInFlightConcurrently(t *testing.T) {
	t.Parallel()
	const limit = 3
	f := NewInFlight(limit)
	var now, most atomic.Int64
	var running sync.WaitGroup
	for range 50 {
		running.Go(func() {
			for range 200 {
				if !f.Acquire() {
					continue
				}
				n := now.Add(1)
				for old := most.Load(); n > old && !most.CompareAndSwap(old, n); old = most.Load() {
				}
				now.Add(-1)
				f.Release()
			}
		})
	}
	running.Wait()
	if most.Load() > limit || f.Count() != 0 {
		t.Errorf("up to %d at once, %d left over; want at most %d and none left", most.Load(), f.Count(), limit)
	}
}
