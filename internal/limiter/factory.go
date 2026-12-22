package limiter

import (
	"fmt"

	"github.com/Owen-Richards/distributed-rate-limiter/internal/storage"
)

// Names of the supported algorithms, as used in configuration.
const (
	AlgorithmTokenBucket          = "token_bucket"
	AlgorithmSlidingWindowLog     = "sliding_window_log"
	AlgorithmSlidingWindowCounter = "sliding_window_counter"
	AlgorithmFixedWindow          = "fixed_window"
)

// New creates the rate limiter for the named algorithm.
func New(algorithm string, store storage.Storage, config Config) (RateLimiter, error) {
	switch algorithm {
	case AlgorithmTokenBucket:
		return NewTokenBucket(store, config), nil
	case AlgorithmSlidingWindowLog:
		return NewSlidingWindowLog(store, config), nil
	case AlgorithmSlidingWindowCounter:
		return NewSlidingWindowCounter(store, config), nil
	case AlgorithmFixedWindow:
		return NewFixedWindow(store, config), nil
	default:
		return nil, fmt.Errorf("unknown algorithm: %q", algorithm)
	}
}
