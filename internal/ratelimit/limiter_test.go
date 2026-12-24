package ratelimit

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func newLimiter(t *testing.T, perSecond, burst, maxKeys int) *Limiter[string] {
	t.Helper()
	l, err := NewLimiter[string](perSecond, burst, maxKeys)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// allowed counts how many of n events may happen.
func allowed(l *Limiter[string], key string, n int) int {
	count := 0
	for range n {
		if l.Allow(key) {
			count++
		}
	}
	return count
}

func TestLimiterRefills(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) { // time stands still between the sleeps
		l := newLimiter(t, 10, 20, 5)
		if got := allowed(l, "a", 100); got != 20 {
			t.Errorf("at once: %d, want the burst of 20", got)
		}
		if got := allowed(l, "b", 100); got != 20 {
			t.Errorf("another key: %d, want its own 20", got)
		}
		time.Sleep(500 * time.Millisecond)
		if got := allowed(l, "a", 100); got != 5 {
			t.Errorf("after half a second: %d, want 5", got)
		}
		time.Sleep(time.Hour)
		if got := allowed(l, "a", 100); got != 20 {
			t.Errorf("after an hour: %d, want not more than the burst of 20", got)
		}
	})
}

func TestLimiterForgetsUnusedKeys(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		l := newLimiter(t, 1, 1, 3)
		l.Allow("active")
		for i := range 100 {
			l.Allow(strconv.Itoa(i))
			if l.Allow("active") {
				t.Fatalf("the active key was forgotten after %d other keys", i+1)
			}
		}
		if got := l.buckets.Len(); got != 3 {
			t.Errorf("%d keys, want 3", got)
		}
		if !l.Allow("0") {
			t.Error("an old key was not forgotten")
		}
	})
}

// All requests of a new key must share one bucket, also if they come at the same
// time.
func TestLimiterConcurrently(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		for range 2000 { // the moment that matters is short
			l := newLimiter(t, 1, 1, 10)
			var count atomic.Int64
			var running sync.WaitGroup
			start := make(chan struct{})
			for range 8 {
				running.Go(func() {
					<-start
					if l.Allow("new") {
						count.Add(1)
					}
				})
			}
			close(start)
			running.Wait()
			if got := count.Load(); got != 1 {
				t.Fatalf("%d allowed, want 1", got)
			}
		}
	})
}

func TestNewLimiterWithoutKeys(t *testing.T) {
	t.Parallel()
	if _, err := NewLimiter[string](1, 1, 0); err == nil {
		t.Error("no error for a limiter without keys")
	}
}
