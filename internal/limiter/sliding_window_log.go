package limiter

import (
	"context"
	"time"

	"github.com/Owen-Richards/distributed-rate-limiter/internal/storage"
)

// SlidingWindowLog implements the sliding window log rate limiting algorithm.
// It keeps track of all request timestamps within the window.
//
// Algorithm:
// - Store timestamp of each request in a sorted set
// - Remove timestamps older than the window
// - Count remaining timestamps
// - Allow if count is below limit
//
// Trade-offs:
// + Most accurate rate limiting
// + No boundary issues
// - High memory usage (stores all timestamps)
// - Higher Redis operations per check
type SlidingWindowLog struct {
	store  storage.Storage
	config Config
}

// NewSlidingWindowLog creates a new sliding window log rate limiter.
func NewSlidingWindowLog(store storage.Storage, config Config) *SlidingWindowLog {
	return &SlidingWindowLog{
		store:  store,
		config: config,
	}
}

// Allow checks if a single request should be allowed.
func (swl *SlidingWindowLog) Allow(ctx context.Context, key string) (*Result, error) {
	return swl.AllowN(ctx, key, 1)
}

// AllowN checks if n requests should be allowed.
func (swl *SlidingWindowLog) AllowN(ctx context.Context, key string, n int64) (*Result, error) {
	fullKey := swl.config.KeyPrefix + "swl:" + key
	now := time.Now()
	nowMicro := now.UnixMicro()
	windowMicro := swl.config.Window.Microseconds()
	windowStart := nowMicro - windowMicro

	result, err := swl.store.SlidingWindowLog(ctx, fullKey, storage.SlidingWindowLogParams{
		Tokens:       n,
		Limit:        swl.config.Rate,
		WindowMicros: windowMicro,
		WindowStart:  windowStart,
		NowMicros:    nowMicro,
	})
	if err != nil {
		return nil, err
	}

	// Calculate retry after if not allowed
	var retryAfter time.Duration
	if !result.Allowed && result.OldestTimestamp > 0 {
		// Wait until the oldest request in the window expires
		expiresAt := result.OldestTimestamp + windowMicro
		retryAfter = time.Duration(expiresAt-nowMicro) * time.Microsecond
		if retryAfter < 0 {
			retryAfter = 0
		}
	}

	return &Result{
		Allowed:    result.Allowed,
		Remaining:  swl.config.Rate - result.Count,
		Limit:      swl.config.Rate,
		ResetAt:    now.Add(swl.config.Window),
		RetryAfter: retryAfter,
	}, nil
}

// Reset resets the rate limit for the given key.
func (swl *SlidingWindowLog) Reset(ctx context.Context, key string) error {
	fullKey := swl.config.KeyPrefix + "swl:" + key
	return swl.store.Delete(ctx, fullKey)
}

// Close closes the rate limiter.
func (swl *SlidingWindowLog) Close() error {
	return nil
}
