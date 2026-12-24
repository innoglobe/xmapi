// Package ratelimit keeps single clients, and all of them together, from using
// more of the service than it can give.
package ratelimit

import (
	"fmt"

	lru "github.com/hashicorp/golang-lru/v2"
	"golang.org/x/time/rate"
)

// Limiter has a token bucket for every key, such as an address or a user. It
// remembers a limited number of keys and forgets those that were not used for
// the longest time, so nobody can fill the memory with made-up keys.
type Limiter[K comparable] struct {
	perSecond, burst int
	buckets          *lru.Cache[K, *rate.Limiter]
}

// NewLimiter returns a limiter that allows burst events at once and then
// perSecond events per second, for each key.
func NewLimiter[K comparable](perSecond, burst, maxKeys int) (*Limiter[K], error) {
	buckets, err := lru.New[K, *rate.Limiter](maxKeys)
	if err != nil {
		return nil, fmt.Errorf("creating rate limiter for %d keys: %w", maxKeys, err)
	}
	return &Limiter[K]{perSecond: perSecond, burst: burst, buckets: buckets}, nil
}

// Allow tells whether the event may happen now, and counts it if so.
func (l *Limiter[K]) Allow(key K) bool {
	// PeekOrAdd alone is not enough. It does not count as a use, so an active
	// key could be forgotten and start again with a full bucket.
	bucket, ok := l.buckets.Get(key)
	if !ok {
		bucket = rate.NewLimiter(rate.Limit(l.perSecond), l.burst)
		if first, ok, _ := l.buckets.PeekOrAdd(key, bucket); ok {
			bucket = first // of another request that came at the same time
		}
	}
	return bucket.Allow()
}
