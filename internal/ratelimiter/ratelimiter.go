package ratelimiter

// RateLimiter controls access to a resource by key.
type RateLimiter interface {
	Allow(key string) (bool, error)
}
