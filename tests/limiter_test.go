package tests

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Owen-Richards/distributed-rate-limiter/internal/limiter"
	"github.com/Owen-Richards/distributed-rate-limiter/internal/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTokenBucket(t *testing.T) {
	store := storage.NewMemoryStorage()
	defer store.Close()

	cfg := limiter.Config{
		Rate:      10,
		Window:    time.Second,
		BurstSize: 5,
		KeyPrefix: "test:",
	}

	tb := limiter.NewTokenBucket(store, cfg)
	defer tb.Close()

	ctx := context.Background()

	t.Run("allows requests up to burst size", func(t *testing.T) {
		key := "test-burst"
		for i := 0; i < 5; i++ {
			result, err := tb.Allow(ctx, key)
			require.NoError(t, err)
			assert.True(t, result.Allowed, "request %d should be allowed", i)
		}
	})

	t.Run("rejects after burst exhausted", func(t *testing.T) {
		key := "test-reject"
		// Exhaust burst
		for i := 0; i < 5; i++ {
			tb.Allow(ctx, key)
		}

		result, err := tb.Allow(ctx, key)
		require.NoError(t, err)
		assert.False(t, result.Allowed)
	})

	t.Run("allows after refill", func(t *testing.T) {
		key := "test-refill"
		// Exhaust burst
		for i := 0; i < 5; i++ {
			tb.Allow(ctx, key)
		}

		// Wait for refill
		time.Sleep(200 * time.Millisecond)

		result, err := tb.Allow(ctx, key)
		require.NoError(t, err)
		assert.True(t, result.Allowed)
	})

	t.Run("reset works", func(t *testing.T) {
		key := "test-reset"
		// Exhaust burst
		for i := 0; i < 5; i++ {
			tb.Allow(ctx, key)
		}

		err := tb.Reset(ctx, key)
		require.NoError(t, err)

		result, err := tb.Allow(ctx, key)
		require.NoError(t, err)
		assert.True(t, result.Allowed)
	})
}

func TestSlidingWindowLog(t *testing.T) {
	store := storage.NewMemoryStorage()
	defer store.Close()

	cfg := limiter.Config{
		Rate:      5,
		Window:    time.Second,
		KeyPrefix: "test:",
	}

	swl := limiter.NewSlidingWindowLog(store, cfg)
	defer swl.Close()

	ctx := context.Background()

	t.Run("allows requests up to limit", func(t *testing.T) {
		key := "test-limit"
		for i := 0; i < 5; i++ {
			result, err := swl.Allow(ctx, key)
			require.NoError(t, err)
			assert.True(t, result.Allowed, "request %d should be allowed", i)
		}
	})

	t.Run("rejects after limit reached", func(t *testing.T) {
		key := "test-reject"
		for i := 0; i < 5; i++ {
			swl.Allow(ctx, key)
		}

		result, err := swl.Allow(ctx, key)
		require.NoError(t, err)
		assert.False(t, result.Allowed)
	})

	t.Run("sliding window behavior", func(t *testing.T) {
		key := "test-sliding"
		// Make 5 requests
		for i := 0; i < 5; i++ {
			swl.Allow(ctx, key)
		}

		// Wait for half the window
		time.Sleep(600 * time.Millisecond)

		// Still should be rejected
		result, err := swl.Allow(ctx, key)
		require.NoError(t, err)
		assert.False(t, result.Allowed)

		// Wait for the rest of the window
		time.Sleep(600 * time.Millisecond)

		// Now should be allowed
		result, err = swl.Allow(ctx, key)
		require.NoError(t, err)
		assert.True(t, result.Allowed)
	})
}

func TestSlidingWindowCounter(t *testing.T) {
	store := storage.NewMemoryStorage()
	defer store.Close()

	cfg := limiter.Config{
		Rate:      10,
		Window:    time.Second,
		KeyPrefix: "test:",
	}

	swc := limiter.NewSlidingWindowCounter(store, cfg)
	defer swc.Close()

	ctx := context.Background()

	t.Run("allows requests up to limit", func(t *testing.T) {
		key := "test-limit"
		for i := 0; i < 10; i++ {
			result, err := swc.Allow(ctx, key)
			require.NoError(t, err)
			assert.True(t, result.Allowed, "request %d should be allowed", i)
		}
	})

	t.Run("rejects after limit", func(t *testing.T) {
		key := "test-reject"
		for i := 0; i < 10; i++ {
			swc.Allow(ctx, key)
		}

		result, err := swc.Allow(ctx, key)
		require.NoError(t, err)
		assert.False(t, result.Allowed)
	})
}

func TestFixedWindow(t *testing.T) {
	store := storage.NewMemoryStorage()
	defer store.Close()

	cfg := limiter.Config{
		Rate:      5,
		Window:    time.Second,
		KeyPrefix: "test:",
	}

	fw := limiter.NewFixedWindow(store, cfg)
	defer fw.Close()

	ctx := context.Background()

	t.Run("allows requests up to limit", func(t *testing.T) {
		key := "test-limit"
		for i := 0; i < 5; i++ {
			result, err := fw.Allow(ctx, key)
			require.NoError(t, err)
			assert.True(t, result.Allowed, "request %d should be allowed", i)
		}
	})

	t.Run("rejects after limit", func(t *testing.T) {
		key := "test-reject"
		for i := 0; i < 5; i++ {
			fw.Allow(ctx, key)
		}

		result, err := fw.Allow(ctx, key)
		require.NoError(t, err)
		assert.False(t, result.Allowed)
	})

	t.Run("allows after window reset", func(t *testing.T) {
		key := "test-window"
		for i := 0; i < 5; i++ {
			fw.Allow(ctx, key)
		}

		// Wait for window to reset
		time.Sleep(1100 * time.Millisecond)

		result, err := fw.Allow(ctx, key)
		require.NoError(t, err)
		assert.True(t, result.Allowed)
	})
}

func TestAllowN(t *testing.T) {
	store := storage.NewMemoryStorage()
	defer store.Close()

	cfg := limiter.Config{
		Rate:      10,
		Window:    time.Second,
		BurstSize: 10,
		KeyPrefix: "test:",
	}

	tb := limiter.NewTokenBucket(store, cfg)
	defer tb.Close()

	ctx := context.Background()

	t.Run("allows N requests at once", func(t *testing.T) {
		key := "test-allowN"
		result, err := tb.AllowN(ctx, key, 5)
		require.NoError(t, err)
		assert.True(t, result.Allowed)
		assert.Equal(t, int64(5), result.Remaining)
	})

	t.Run("rejects when not enough tokens", func(t *testing.T) {
		key := "test-allowN-reject"
		tb.AllowN(ctx, key, 8)

		result, err := tb.AllowN(ctx, key, 5)
		require.NoError(t, err)
		assert.False(t, result.Allowed)
	})
}

func TestConcurrency(t *testing.T) {
	store := storage.NewMemoryStorage()
	defer store.Close()

	cfg := limiter.Config{
		Rate:      100,
		Window:    time.Second,
		BurstSize: 100,
		KeyPrefix: "test:",
	}

	tb := limiter.NewTokenBucket(store, cfg)
	defer tb.Close()

	ctx := context.Background()
	key := "test-concurrent"

	var wg sync.WaitGroup
	var allowed int64
	var mu sync.Mutex

	// Run 200 concurrent requests
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := tb.Allow(ctx, key)
			if err == nil && result.Allowed {
				mu.Lock()
				allowed++
				mu.Unlock()
			}
		}()
	}

	wg.Wait()

	// Should allow approximately 100 requests (burst size)
	assert.LessOrEqual(t, allowed, int64(100), "should not exceed burst size")
	assert.Greater(t, allowed, int64(0), "should allow some requests")
}

func TestRemainingCount(t *testing.T) {
	store := storage.NewMemoryStorage()
	defer store.Close()

	cfg := limiter.Config{
		Rate:      10,
		Window:    time.Second,
		BurstSize: 10,
		KeyPrefix: "test:",
	}

	tb := limiter.NewTokenBucket(store, cfg)
	defer tb.Close()

	ctx := context.Background()
	key := "test-remaining"

	// Make 3 requests
	for i := 0; i < 3; i++ {
		tb.Allow(ctx, key)
	}

	result, err := tb.Allow(ctx, key)
	require.NoError(t, err)
	assert.True(t, result.Allowed)
	assert.Equal(t, int64(6), result.Remaining)
}

func TestRetryAfter(t *testing.T) {
	store := storage.NewMemoryStorage()
	defer store.Close()

	cfg := limiter.Config{
		Rate:      5,
		Window:    time.Second,
		BurstSize: 5,
		KeyPrefix: "test:",
	}

	tb := limiter.NewTokenBucket(store, cfg)
	defer tb.Close()

	ctx := context.Background()
	key := "test-retry"

	// Exhaust all tokens
	for i := 0; i < 5; i++ {
		tb.Allow(ctx, key)
	}

	result, err := tb.Allow(ctx, key)
	require.NoError(t, err)
	assert.False(t, result.Allowed)
	assert.Greater(t, result.RetryAfter, time.Duration(0))
}
