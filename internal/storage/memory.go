package storage

import (
	"context"
	"math"
	"math/rand"
	"sort"
	"sync"
	"time"
)

// MemoryStorage implements Storage using in-memory data structures.
// This is primarily for testing and development, not for production use
// in distributed systems (as state is not shared across instances).
type MemoryStorage struct {
	mu   sync.RWMutex
	data map[string]interface{}

	// For automatic cleanup
	cleanupInterval time.Duration
	stopCleanup     chan struct{}
}

// NewMemoryStorage creates a new in-memory storage backend.
func NewMemoryStorage() *MemoryStorage {
	ms := &MemoryStorage{
		data:            make(map[string]interface{}),
		cleanupInterval: time.Minute,
		stopCleanup:     make(chan struct{}),
	}

	// Start cleanup goroutine
	go ms.cleanup()

	return ms
}

func (ms *MemoryStorage) cleanup() {
	ticker := time.NewTicker(ms.cleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			ms.mu.Lock()
			now := time.Now().UnixMicro()
			for key, value := range ms.data {
				if entry, ok := value.(*memoryEntry); ok {
					if entry.expiresAt > 0 && entry.expiresAt < now {
						delete(ms.data, key)
					}
				}
			}
			ms.mu.Unlock()
		case <-ms.stopCleanup:
			return
		}
	}
}

type memoryEntry struct {
	data      interface{}
	expiresAt int64 // microseconds
}

type tokenBucketData struct {
	tokens     float64
	lastRefill int64
}

type slidingWindowLogData struct {
	timestamps []int64
}

type slidingWindowCounterData struct {
	windows map[int64]int64
}

type fixedWindowData struct {
	windows map[int64]int64
}

// TokenBucket performs a token bucket operation.
func (ms *MemoryStorage) TokenBucket(ctx context.Context, key string, params TokenBucketParams) (*TokenBucketResult, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	var data *tokenBucketData

	if entry, ok := ms.data[key]; ok {
		if e, ok := entry.(*memoryEntry); ok {
			data = e.data.(*tokenBucketData)
		}
	}

	if data == nil {
		data = &tokenBucketData{
			tokens:     float64(params.BurstSize),
			lastRefill: params.NowMicros,
		}
	}

	// Calculate tokens to add based on time elapsed
	elapsed := params.NowMicros - data.lastRefill
	tokensToAdd := float64(elapsed) * params.RefillRate
	data.tokens = math.Min(float64(params.BurstSize), data.tokens+tokensToAdd)
	data.lastRefill = params.NowMicros

	// Check if request can be allowed
	allowed := false
	if data.tokens >= float64(params.Tokens) {
		data.tokens -= float64(params.Tokens)
		allowed = true
	}

	// Update state
	ms.data[key] = &memoryEntry{
		data:      data,
		expiresAt: params.NowMicros + params.WindowMicros*2,
	}

	return &TokenBucketResult{
		Allowed:         allowed,
		TokensRemaining: data.tokens,
	}, nil
}

// SlidingWindowLog performs a sliding window log operation.
func (ms *MemoryStorage) SlidingWindowLog(ctx context.Context, key string, params SlidingWindowLogParams) (*SlidingWindowLogResult, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	var data *slidingWindowLogData

	if entry, ok := ms.data[key]; ok {
		if e, ok := entry.(*memoryEntry); ok {
			data = e.data.(*slidingWindowLogData)
		}
	}

	if data == nil {
		data = &slidingWindowLogData{
			timestamps: make([]int64, 0),
		}
	}

	// Remove old entries
	newTimestamps := make([]int64, 0, len(data.timestamps))
	for _, ts := range data.timestamps {
		if ts > params.WindowStart {
			newTimestamps = append(newTimestamps, ts)
		}
	}
	data.timestamps = newTimestamps

	// Get oldest timestamp for retry-after calculation
	var oldestTimestamp int64
	if len(data.timestamps) > 0 {
		oldestTimestamp = data.timestamps[0]
	}

	// Check if request can be allowed
	allowed := false
	if int64(len(data.timestamps))+params.Tokens <= params.Limit {
		for i := int64(0); i < params.Tokens; i++ {
			data.timestamps = append(data.timestamps, params.NowMicros+i)
		}
		allowed = true
	}

	// Sort timestamps
	sort.Slice(data.timestamps, func(i, j int) bool {
		return data.timestamps[i] < data.timestamps[j]
	})

	if len(data.timestamps) > 0 && oldestTimestamp == 0 {
		oldestTimestamp = data.timestamps[0]
	}

	// Update state
	ms.data[key] = &memoryEntry{
		data:      data,
		expiresAt: params.NowMicros + params.WindowMicros*2,
	}

	return &SlidingWindowLogResult{
		Allowed:         allowed,
		Count:           int64(len(data.timestamps)),
		OldestTimestamp: oldestTimestamp,
	}, nil
}

// SlidingWindowCounter performs a sliding window counter operation.
func (ms *MemoryStorage) SlidingWindowCounter(ctx context.Context, key string, params SlidingWindowCounterParams) (*SlidingWindowCounterResult, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	var data *slidingWindowCounterData

	if entry, ok := ms.data[key]; ok {
		if e, ok := entry.(*memoryEntry); ok {
			data = e.data.(*slidingWindowCounterData)
		}
	}

	if data == nil {
		data = &slidingWindowCounterData{
			windows: make(map[int64]int64),
		}
	}

	// Get counts from both windows
	prevCount := data.windows[params.CurrentWindow-1]
	currCount := data.windows[params.CurrentWindow]

	// Calculate weighted count
	weight := 1 - params.PositionInWindow
	weightedCount := float64(prevCount)*weight + float64(currCount)

	// Check if request can be allowed
	allowed := false
	if weightedCount+float64(params.Tokens) <= float64(params.Limit) {
		data.windows[params.CurrentWindow] += params.Tokens
		currCount = data.windows[params.CurrentWindow]
		allowed = true
		weightedCount = float64(prevCount)*weight + float64(currCount)
	}

	// Cleanup old windows
	for w := range data.windows {
		if w < params.CurrentWindow-1 {
			delete(data.windows, w)
		}
	}

	// Update state
	ms.data[key] = &memoryEntry{
		data:      data,
		expiresAt: (params.CurrentWindow + 2) * params.WindowMicros,
	}

	return &SlidingWindowCounterResult{
		Allowed:       allowed,
		WeightedCount: weightedCount,
		CurrentCount:  currCount,
		PreviousCount: prevCount,
	}, nil
}

// FixedWindow performs a fixed window operation.
func (ms *MemoryStorage) FixedWindow(ctx context.Context, key string, params FixedWindowParams) (*FixedWindowResult, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	var data *fixedWindowData

	if entry, ok := ms.data[key]; ok {
		if e, ok := entry.(*memoryEntry); ok {
			data = e.data.(*fixedWindowData)
		}
	}

	if data == nil {
		data = &fixedWindowData{
			windows: make(map[int64]int64),
		}
	}

	// Get current count
	currentCount := data.windows[params.CurrentWindow]

	// Check if request can be allowed
	allowed := false
	if currentCount+params.Tokens <= params.Limit {
		data.windows[params.CurrentWindow] += params.Tokens
		currentCount = data.windows[params.CurrentWindow]
		allowed = true
	}

	// Cleanup old windows
	for w := range data.windows {
		if w < params.CurrentWindow {
			delete(data.windows, w)
		}
	}

	// Update state
	ms.data[key] = &memoryEntry{
		data:      data,
		expiresAt: (params.CurrentWindow + 2) * params.WindowMicros,
	}

	return &FixedWindowResult{
		Allowed: allowed,
		Count:   currentCount,
	}, nil
}

// Delete removes a key from storage.
func (ms *MemoryStorage) Delete(ctx context.Context, key string) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	delete(ms.data, key)
	return nil
}

// Close closes the storage.
func (ms *MemoryStorage) Close() error {
	close(ms.stopCleanup)
	return nil
}

// Ping checks if the storage is healthy.
func (ms *MemoryStorage) Ping(ctx context.Context) error {
	return nil
}

func init() {
	rand.Seed(time.Now().UnixNano())
}
