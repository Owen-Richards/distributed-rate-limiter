package limiter

import (
	"context"
	"time"

	"github.com/Owen-Richards/distributed-rate-limiter/internal/storage"
)

// TokenBucket implements the token bucket rate limiting algorithm.
// It allows for burst traffic while maintaining a consistent average rate.
//
// Algorithm:
// - Tokens are added to the bucket at a fixed rate (rate/window)
// - The bucket has a maximum capacity (burst size)
// - Each request consumes one or more tokens
// - If tokens are available, the request is allowed; otherwise, it's rejected
//
// Trade-offs:
// + Allows for burst traffic
// + Smooth rate limiting over time
// + Memory efficient (only stores count and timestamp)
// - May allow brief spikes above the average rate
type TokenBucket struct {
	store  storage.Storage
	config Config
}

// NewTokenBucket creates a new token bucket rate limiter.
func NewTokenBucket(store storage.Storage, config Config) *TokenBucket {
	if config.BurstSize == 0 {
		config.BurstSize = config.Rate
	}
	return &TokenBucket{
		store:  store,
		config: config,
	}
}

// Allow checks if a single request should be allowed.
func (tb *TokenBucket) Allow(ctx context.Context, key string) (*Result, error) {
	return tb.AllowN(ctx, key, 1)
}

// AllowN checks if n requests should be allowed.
func (tb *TokenBucket) AllowN(ctx context.Context, key string, n int64) (*Result, error) {
	fullKey := tb.config.KeyPrefix + "tb:" + key
	now := time.Now()
	nowMicro := now.UnixMicro()

	// Calculate refill rate (tokens per microsecond)
	windowMicro := tb.config.Window.Microseconds()
	refillRate := float64(tb.config.Rate) / float64(windowMicro)

	result, err := tb.store.TokenBucket(ctx, fullKey, storage.TokenBucketParams{
		Tokens:       n,
		BurstSize:    tb.config.BurstSize,
		RefillRate:   refillRate,
		WindowMicros: windowMicro,
		NowMicros:    nowMicro,
	})
	if err != nil {
		return nil, err
	}

	// Calculate retry after if not allowed
	var retryAfter time.Duration
	if !result.Allowed {
		// Calculate how long until enough tokens are available
		tokensNeeded := float64(n) - result.TokensRemaining
		if tokensNeeded > 0 {
			retryAfter = time.Duration(tokensNeeded/refillRate) * time.Microsecond
		}
	}

	return &Result{
		Allowed:    result.Allowed,
		Remaining:  int64(result.TokensRemaining),
		Limit:      tb.config.BurstSize,
		ResetAt:    now.Add(tb.config.Window),
		RetryAfter: retryAfter,
	}, nil
}

// Reset resets the rate limit for the given key.
func (tb *TokenBucket) Reset(ctx context.Context, key string) error {
	fullKey := tb.config.KeyPrefix + "tb:" + key
	return tb.store.Delete(ctx, fullKey)
}

// Close closes the rate limiter.
func (tb *TokenBucket) Close() error {
	return nil
}
