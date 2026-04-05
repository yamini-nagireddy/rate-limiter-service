package ratelimiter

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// clockAt returns a SlidingWindowLimiter whose clock is fixed at t and can be
// advanced by calling the returned setter.
func clockAt(t time.Time, windowSize time.Duration, maxRequests int64, numSlots int) (*SlidingWindowLimiter, func(time.Time)) {
	l := NewSlidingWindowLimiter(windowSize, maxRequests, numSlots)
	ts := t
	l.now = func() time.Time { return ts }
	set := func(newT time.Time) { ts = newT }
	return l, set
}

func mustAllow(t *testing.T, l *SlidingWindowLimiter, key string) {
	t.Helper()
	ok, err := l.Allow(key)
	if err != nil {
		t.Fatalf("Allow(%q) unexpected error: %v", key, err)
	}
	if !ok {
		t.Fatalf("Allow(%q) = false, want true", key)
	}
}

func mustDeny(t *testing.T, l *SlidingWindowLimiter, key string) {
	t.Helper()
	ok, err := l.Allow(key)
	if err != nil {
		t.Fatalf("Allow(%q) unexpected error: %v", key, err)
	}
	if ok {
		t.Fatalf("Allow(%q) = true, want false", key)
	}
}

// base is a stable starting time used across tests.
var base = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

func TestSlidingWindow(t *testing.T) {
	const (
		window      = time.Second
		maxRequests = int64(5)
		numSlots    = 10 // 100 ms per slot
	)

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "within limit — all requests allowed",
			run: func(t *testing.T) {
				l, _ := clockAt(base, window, maxRequests, numSlots)
				for i := int64(0); i < maxRequests; i++ {
					mustAllow(t, l, "k")
				}
			},
		},
		{
			name: "over limit — request after max is denied",
			run: func(t *testing.T) {
				l, _ := clockAt(base, window, maxRequests, numSlots)
				for i := int64(0); i < maxRequests; i++ {
					mustAllow(t, l, "k")
				}
				mustDeny(t, l, "k")
			},
		},
		{
			name: "boundary — exactly maxRequests allowed, one more denied",
			run: func(t *testing.T) {
				l, _ := clockAt(base, window, maxRequests, numSlots)
				allowed, denied := 0, 0
				for i := int64(0); i < maxRequests+3; i++ {
					ok, _ := l.Allow("k")
					if ok {
						allowed++
					} else {
						denied++
					}
				}
				if int64(allowed) != maxRequests {
					t.Fatalf("allowed = %d, want %d", allowed, maxRequests)
				}
				if int64(denied) != 3 {
					t.Fatalf("denied = %d, want 3", denied)
				}
			},
		},
		{
			name: "window rollover — full window expiry resets counter",
			run: func(t *testing.T) {
				l, setTime := clockAt(base, window, maxRequests, numSlots)
				for i := int64(0); i < maxRequests; i++ {
					mustAllow(t, l, "k")
				}
				mustDeny(t, l, "k")

				// Advance past the full window — all previous slots expire.
				setTime(base.Add(window + time.Millisecond))

				for i := int64(0); i < maxRequests; i++ {
					mustAllow(t, l, "k")
				}
				mustDeny(t, l, "k")
			},
		},
		{
			name: "partial rollover — old slots drop as time advances",
			run: func(t *testing.T) {
				// Use 2 slots of 500 ms each, limit 4.
				l, setTime := clockAt(base, window, 4, 2)

				// Fill first slot with 3 requests.
				for i := 0; i < 3; i++ {
					mustAllow(t, l, "k")
				}

				// Advance into the second slot (600 ms in).
				setTime(base.Add(600 * time.Millisecond))

				// 1 more should be allowed (total = 4).
				mustAllow(t, l, "k")
				// 5th should be denied.
				mustDeny(t, l, "k")

				// Advance past the first slot (1100 ms in) — first slot expires,
				// only the second slot's 1 request remains; 3 more should be allowed.
				setTime(base.Add(1100 * time.Millisecond))
				for i := 0; i < 3; i++ {
					mustAllow(t, l, "k")
				}
				mustDeny(t, l, "k")
			},
		},
		{
			name: "sub-window boundary — request exactly at slot boundary allowed",
			run: func(t *testing.T) {
				l, setTime := clockAt(base, window, maxRequests, numSlots)
				// slotDuration = 100ms; step exactly to next slot boundary
				setTime(base.Add(100 * time.Millisecond))
				mustAllow(t, l, "k")
			},
		},
		{
			name: "independent keys — counters are isolated",
			run: func(t *testing.T) {
				l, _ := clockAt(base, window, maxRequests, numSlots)
				for i := int64(0); i < maxRequests; i++ {
					mustAllow(t, l, "a")
				}
				mustDeny(t, l, "a")
				// "b" is untouched and should still have full quota.
				mustAllow(t, l, "b")
			},
		},
		{
			name: "single request limit — first allowed, second denied",
			run: func(t *testing.T) {
				l, _ := clockAt(base, window, 1, numSlots)
				mustAllow(t, l, "k")
				mustDeny(t, l, "k")
			},
		},
		{
			name: "concurrency — no races, total allowed <= maxRequests",
			run: func(t *testing.T) {
				// Use real time; high goroutine count to surface races.
				l := NewSlidingWindowLimiter(10*time.Second, maxRequests, numSlots)
				var allowed atomic.Int64
				var wg sync.WaitGroup
				const goroutines = 50
				wg.Add(goroutines)
				for i := 0; i < goroutines; i++ {
					go func() {
						defer wg.Done()
						ok, _ := l.Allow("shared")
						if ok {
							allowed.Add(1)
						}
					}()
				}
				wg.Wait()
				if got := allowed.Load(); got > maxRequests {
					t.Fatalf("allowed %d requests, want <= %d", got, maxRequests)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, tc.run)
	}
}
