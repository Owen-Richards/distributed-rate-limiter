package limiter

import (
	"context"
	"time"

	"github.com/Owen-Richards/distributed-rate-limiter/internal/storage"
)

// SlidingWindowCounter implements the sliding window counter rate limiting algorithm.
// It's a memory-efficient approximation of the sliding window log.
//
// Algorithm:
// - Divide time into fixed windows
// - Track count in current and previous windows
// - Calculate weighted average based on position in current window
// - Allow if weighted count is below limit
//
// Trade-offs:
// + Memory efficient (only stores two counters per window)
// + Good approximation of sliding window
// + Simple implementation
// - Less accurate than sliding window log
// - Can slightly undercount or overcount at boundaries
type SlidingWindowCounter struct {
	store  storage.Storage
	config Config
}

// NewSlidingWindowCounter creates a new sliding window counter rate limiter.
func NewSlidingWindowCounter(store storage.Storage, config Config) *SlidingWindowCounter {
	return &SlidingWindowCounter{
		store:  store,
		config: config,
	}
}

// Allow checks if a single request should be allowed.
func (swc *SlidingWindowCounter) Allow(ctx context.Context, key string) (*Result, error) {
	return swc.AllowN(ctx, key, 1)
}

// AllowN checks if n requests should be allowed.
func (swc *SlidingWindowCounter) AllowN(ctx context.Context, key string, n int64) (*Result, error) {
	fullKey := swc.config.KeyPrefix + "swc:" + key
	now := time.Now()
	nowMicro := now.UnixMicro()
	windowMicro := swc.config.Window.Microseconds()

	// Calculate current window number and position within window
	currentWindow := nowMicro / windowMicro
	positionInWindow := float64(nowMicro%windowMicro) / float64(windowMicro)

	result, err := swc.store.SlidingWindowCounter(ctx, fullKey, storage.SlidingWindowCounterParams{
		Tokens:           n,
		Limit:            swc.config.Rate,
		WindowMicros:     windowMicro,
		CurrentWindow:    currentWindow,
		PositionInWindow: positionInWindow,
	})
	if err != nil {
		return nil, err
	}

	// Calculate remaining based on weighted count
	remaining := swc.config.Rate - int64(result.WeightedCount)
	if remaining < 0 {
		remaining = 0
	}

	// Calculate retry after if not allowed
	var retryAfter time.Duration
	if !result.Allowed {
		// Wait until enough requests expire from the previous window
		remainingInWindow := float64(windowMicro) * (1 - positionInWindow)
		retryAfter = time.Duration(remainingInWindow) * time.Microsecond
	}

	// Calculate reset time (end of current window)
	nextWindowStart := (currentWindow + 1) * windowMicro
	resetAt := time.UnixMicro(nextWindowStart)

	return &Result{
		Allowed:    result.Allowed,
		Remaining:  remaining,
		Limit:      swc.config.Rate,
		ResetAt:    resetAt,
		RetryAfter: retryAfter,
	}, nil
}

// Reset resets the rate limit for the given key.
func (swc *SlidingWindowCounter) Reset(ctx context.Context, key string) error {
	fullKey := swc.config.KeyPrefix + "swc:" + key
	return swc.store.Delete(ctx, fullKey)
}

// Close closes the rate limiter.
func (swc *SlidingWindowCounter) Close() error {
	return nil
}
