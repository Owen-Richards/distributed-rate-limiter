// Package limiter provides rate limiting algorithms for distributed systems.
package limiter

import (
	"context"
	"time"
)

// Result represents the outcome of a rate limit check.
type Result struct {
	// Allowed indicates whether the request should be allowed.
	Allowed bool `json:"allowed"`
	// Remaining is the number of requests remaining in the current window.
	Remaining int64 `json:"remaining"`
	// Limit is the maximum number of requests allowed.
	Limit int64 `json:"limit"`
	// ResetAt is when the rate limit window resets.
	ResetAt time.Time `json:"reset_at"`
	// RetryAfter is the duration to wait before retrying (if not allowed).
	RetryAfter time.Duration `json:"retry_after,omitempty"`
}

// RateLimiter is the interface that all rate limiting algorithms must implement.
type RateLimiter interface {
	// Allow checks if a request should be allowed for the given key.
	// It returns the result of the check and any error encountered.
	Allow(ctx context.Context, key string) (*Result, error)

	// AllowN checks if n requests should be allowed for the given key.
	AllowN(ctx context.Context, key string, n int64) (*Result, error)

	// Reset resets the rate limit for the given key.
	Reset(ctx context.Context, key string) error

	// Close closes any resources held by the rate limiter.
	Close() error
}

// Config holds the configuration for a rate limiter.
type Config struct {
	// Rate is the number of requests allowed per window.
	Rate int64 `json:"rate" yaml:"rate"`
	// Window is the time window for the rate limit.
	Window time.Duration `json:"window" yaml:"window"`
	// BurstSize is the maximum burst size (for token bucket).
	BurstSize int64 `json:"burst_size" yaml:"burst_size"`
	// KeyPrefix is the prefix for all keys in storage.
	KeyPrefix string `json:"key_prefix" yaml:"key_prefix"`
}

// DefaultConfig returns a default rate limiter configuration.
func DefaultConfig() Config {
	return Config{
		Rate:      100,
		Window:    time.Second,
		BurstSize: 10,
		KeyPrefix: "ratelimit:",
	}
}
