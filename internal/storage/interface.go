// Package storage provides storage backends for rate limiting algorithms.
package storage

import (
	"context"
)

// Storage is the interface that storage backends must implement.
type Storage interface {
	// TokenBucket performs a token bucket operation atomically.
	TokenBucket(ctx context.Context, key string, params TokenBucketParams) (*TokenBucketResult, error)

	// SlidingWindowLog performs a sliding window log operation atomically.
	SlidingWindowLog(ctx context.Context, key string, params SlidingWindowLogParams) (*SlidingWindowLogResult, error)

	// SlidingWindowCounter performs a sliding window counter operation atomically.
	SlidingWindowCounter(ctx context.Context, key string, params SlidingWindowCounterParams) (*SlidingWindowCounterResult, error)

	// FixedWindow performs a fixed window operation atomically.
	FixedWindow(ctx context.Context, key string, params FixedWindowParams) (*FixedWindowResult, error)

	// Delete removes a key from storage.
	Delete(ctx context.Context, key string) error

	// Close closes the storage connection.
	Close() error

	// Ping checks if the storage is healthy.
	Ping(ctx context.Context) error
}

// TokenBucketParams contains parameters for token bucket operations.
type TokenBucketParams struct {
	Tokens       int64   // Number of tokens to consume
	BurstSize    int64   // Maximum bucket capacity
	RefillRate   float64 // Tokens per microsecond
	WindowMicros int64   // Window size in microseconds
	NowMicros    int64   // Current time in microseconds
}

// TokenBucketResult contains the result of a token bucket operation.
type TokenBucketResult struct {
	Allowed         bool
	TokensRemaining float64
}

// SlidingWindowLogParams contains parameters for sliding window log operations.
type SlidingWindowLogParams struct {
	Tokens       int64 // Number of requests to add
	Limit        int64 // Maximum requests allowed
	WindowMicros int64 // Window size in microseconds
	WindowStart  int64 // Start of the sliding window (current time - window)
	NowMicros    int64 // Current time in microseconds
}

// SlidingWindowLogResult contains the result of a sliding window log operation.
type SlidingWindowLogResult struct {
	Allowed         bool
	Count           int64 // Current count in window
	OldestTimestamp int64 // Oldest timestamp in window (for retry-after calculation)
}

// SlidingWindowCounterParams contains parameters for sliding window counter operations.
type SlidingWindowCounterParams struct {
	Tokens           int64   // Number of requests to add
	Limit            int64   // Maximum requests allowed
	WindowMicros     int64   // Window size in microseconds
	CurrentWindow    int64   // Current window number
	PositionInWindow float64 // Position in current window (0-1)
}

// SlidingWindowCounterResult contains the result of a sliding window counter operation.
type SlidingWindowCounterResult struct {
	Allowed       bool
	WeightedCount float64 // Weighted count across windows
	CurrentCount  int64   // Count in current window
	PreviousCount int64   // Count in previous window
}

// FixedWindowParams contains parameters for fixed window operations.
type FixedWindowParams struct {
	Tokens        int64 // Number of requests to add
	Limit         int64 // Maximum requests allowed
	WindowMicros  int64 // Window size in microseconds
	CurrentWindow int64 // Current window number
}

// FixedWindowResult contains the result of a fixed window operation.
type FixedWindowResult struct {
	Allowed bool
	Count   int64 // Current count in window
}
