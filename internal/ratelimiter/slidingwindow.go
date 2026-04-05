package ratelimiter

import (
	"sync"
	"time"
)

// slot holds the request count for one sub-window bucket.
type slot struct {
	epoch int64 // slotDuration-epoch this slot belongs to
	count int64
}

// SlidingWindowLimiter implements RateLimiter using a sliding window counter
// divided into numSlots sub-windows for smoother limiting. Each sub-window
// covers windowSize/numSlots of time. A request is allowed when the total
// count across all sub-windows still inside the window is below maxRequests.
//
// The ring-buffer approach means memory per key is O(numSlots) and each
// Allow call is O(numSlots) — both constant.
type SlidingWindowLimiter struct {
	windowSize   time.Duration
	maxRequests  int64
	numSlots     int
	slotDuration time.Duration

	mu      sync.Mutex
	buckets map[string][]slot
	now     func() time.Time // injectable for testing
}

// NewSlidingWindowLimiter creates a SlidingWindowLimiter.
//
//   - windowSize:  total duration of the sliding window (e.g. 1*time.Second)
//   - maxRequests: maximum requests allowed within one full window
//   - numSlots:    number of sub-windows; higher values give smoother limiting
//     at the cost of slightly more memory per key (≥1)
func NewSlidingWindowLimiter(windowSize time.Duration, maxRequests int64, numSlots int) *SlidingWindowLimiter {
	if numSlots < 1 {
		numSlots = 1
	}
	return &SlidingWindowLimiter{
		windowSize:   windowSize,
		maxRequests:  maxRequests,
		numSlots:     numSlots,
		slotDuration: windowSize / time.Duration(numSlots),
		buckets:      make(map[string][]slot),
		now:          time.Now,
	}
}

// currentEpoch returns the slot epoch for the given time: the number of
// slotDuration intervals elapsed since the Unix epoch.
func (l *SlidingWindowLimiter) currentEpoch(t time.Time) int64 {
	return t.UnixNano() / int64(l.slotDuration)
}

// Allow returns true and records the request if the key is within its limit.
// Returns false (no error) when the limit is exceeded.
func (l *SlidingWindowLimiter) Allow(key string) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.now()
	epoch := l.currentEpoch(now)

	slots, ok := l.buckets[key]
	if !ok {
		slots = make([]slot, l.numSlots)
		l.buckets[key] = slots
	}

	// Count requests across all slots still within the window.
	// A slot is within the window when its epoch is no older than numSlots-1
	// epochs behind the current one (i.e. its start time is within windowSize).
	var total int64
	for i := range slots {
		if epoch-slots[i].epoch < int64(l.numSlots) {
			total += slots[i].count
		}
	}

	if total >= l.maxRequests {
		return false, nil
	}

	// Increment the current slot, resetting it if it belongs to an old epoch.
	pos := int(epoch % int64(l.numSlots))
	if slots[pos].epoch != epoch {
		slots[pos] = slot{epoch: epoch, count: 0}
	}
	slots[pos].count++

	return true, nil
}
