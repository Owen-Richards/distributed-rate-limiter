package tests

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Owen-Richards/distributed-rate-limiter/internal/limiter"
	"github.com/Owen-Richards/distributed-rate-limiter/internal/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRedisSharedLimit checks that two limiter instances with separate Redis
// connections enforce one shared limit under concurrency. Set TEST_REDIS_ADDR
// to run it.
func TestRedisSharedLimit(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("TEST_REDIS_ADDR not set")
	}

	const limit = 50
	cfg := limiter.Config{Rate: limit, Window: time.Minute, BurstSize: limit, KeyPrefix: "itest:"}

	algorithms := map[string]func(storage.Storage) limiter.RateLimiter{
		"token_bucket":           func(s storage.Storage) limiter.RateLimiter { return limiter.NewTokenBucket(s, cfg) },
		"sliding_window_log":     func(s storage.Storage) limiter.RateLimiter { return limiter.NewSlidingWindowLog(s, cfg) },
		"sliding_window_counter": func(s storage.Storage) limiter.RateLimiter { return limiter.NewSlidingWindowCounter(s, cfg) },
		"fixed_window":           func(s storage.Storage) limiter.RateLimiter { return limiter.NewFixedWindow(s, cfg) },
	}

	for name, build := range algorithms {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			key := fmt.Sprintf("%s-%d", name, time.Now().UnixNano())

			var instances []limiter.RateLimiter
			for i := 0; i < 2; i++ {
				store, err := storage.NewRedisStorage(storage.RedisConfig{Addr: addr, PoolSize: 20})
				require.NoError(t, err)
				defer store.Close()
				instances = append(instances, build(store))
			}
			defer func() { _ = instances[0].Reset(ctx, key) }()

			var allowed, failed int64
			var wg sync.WaitGroup
			for i := 0; i < 4*limit; i++ {
				wg.Add(1)
				go func(rl limiter.RateLimiter) {
					defer wg.Done()
					res, err := rl.Allow(ctx, key)
					if err != nil {
						atomic.AddInt64(&failed, 1)
					} else if res.Allowed {
						atomic.AddInt64(&allowed, 1)
					}
				}(instances[i%2])
			}
			wg.Wait()

			assert.Zero(t, failed, "no request should error")
			// The token bucket may refill a token or two while the test runs.
			assert.InDelta(t, limit, allowed, 2)
		})
	}
}
