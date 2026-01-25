package limiter

import (
	"context"
	"time"

	"github.com/Owen-Richards/distributed-rate-limiter/internal/storage"
)

// FixedWindow implements the fixed window rate limiting algorithm.
// It divides time into fixed windows and counts requests within each window.
//
// Algorithm:
// - Divide time into fixed-size windows
// - Increment counter for the current window
// - Allow if counter is below limit
// - Reset counter at the start of each window
//
// Trade-offs:
// + Simplest implementation
// + Memory efficient (single counter per window)
// + Fast operations
// - Boundary issues: can allow 2x limit at window boundaries
// - Not smooth rate limiting
type FixedWindow struct {
	store  storage.Storage
	config Config
}

// NewFixedWindow creates a new fixed window rate limiter.
func NewFixedWindow(store storage.Storage, config Config) *FixedWindow {
	return &FixedWindow{
		store:  store,
		config: config,
	}
}

// Allow checks if a single request should be allowed.
func (fw *FixedWindow) Allow(ctx context.Context, key string) (*Result, error) {
	return fw.AllowN(ctx, key, 1)
}

// AllowN checks if n requests should be allowed.
func (fw *FixedWindow) AllowN(ctx context.Context, key string, n int64) (*Result, error) {
	now := time.Now()
	nowMicro := now.UnixMicro()
	windowMicro := fw.config.Window.Microseconds()

	// Calculate current window number
	currentWindow := nowMicro / windowMicro

	// Create window-specific key
	fullKey := fw.config.KeyPrefix + "fw:" + key

	result, err := fw.store.FixedWindow(ctx, fullKey, storage.FixedWindowParams{
		Tokens:        n,
		Limit:         fw.config.Rate,
		WindowMicros:  windowMicro,
		CurrentWindow: currentWindow,
	})
	if err != nil {
		return nil, err
	}

	// Calculate remaining
	remaining := fw.config.Rate - result.Count
	if remaining < 0 {
		remaining = 0
	}

	// Calculate retry after if not allowed
	var retryAfter time.Duration
	if !result.Allowed {
		// Wait until the next window starts
		nextWindowStart := (currentWindow + 1) * windowMicro
		retryAfter = time.Duration(nextWindowStart-nowMicro) * time.Microsecond
	}

	// Calculate reset time (end of current window)
	nextWindowStart := (currentWindow + 1) * windowMicro
	resetAt := time.UnixMicro(nextWindowStart)

	return &Result{
		Allowed:    result.Allowed,
		Remaining:  remaining,
		Limit:      fw.config.Rate,
		ResetAt:    resetAt,
		RetryAfter: retryAfter,
	}, nil
}

// Reset resets the rate limit for the given key.
func (fw *FixedWindow) Reset(ctx context.Context, key string) error {
	fullKey := fw.config.KeyPrefix + "fw:" + key
	return fw.store.Delete(ctx, fullKey)
}

// Close closes the rate limiter.
func (fw *FixedWindow) Close() error {
	return nil
}
