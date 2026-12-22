package storage

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisStorage implements Storage using Redis with Lua scripts for atomicity.
type RedisStorage struct {
	client *redis.Client
	// Script hashes for evalsha
	tokenBucketScript          string
	slidingWindowLogScript     string
	slidingWindowCounterScript string
	fixedWindowScript          string
}

// RedisConfig contains Redis connection configuration.
type RedisConfig struct {
	Addr         string        `json:"addr" yaml:"addr"`
	Password     string        `json:"password" yaml:"password"`
	DB           int           `json:"db" yaml:"db"`
	PoolSize     int           `json:"pool_size" yaml:"pool_size"`
	MinIdleConns int           `json:"min_idle_conns" yaml:"min_idle_conns"`
	DialTimeout  time.Duration `json:"dial_timeout" yaml:"dial_timeout"`
	ReadTimeout  time.Duration `json:"read_timeout" yaml:"read_timeout"`
	WriteTimeout time.Duration `json:"write_timeout" yaml:"write_timeout"`
}

// DefaultRedisConfig returns default Redis configuration.
func DefaultRedisConfig() RedisConfig {
	return RedisConfig{
		Addr:         "localhost:6379",
		Password:     "",
		DB:           0,
		PoolSize:     100,
		MinIdleConns: 10,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
	}
}

// Lua scripts for atomic operations

// Token bucket Lua script
const tokenBucketLua = `
local key = KEYS[1]
local tokens_requested = tonumber(ARGV[1])
local burst_size = tonumber(ARGV[2])
local refill_rate = tonumber(ARGV[3])
local window_micros = tonumber(ARGV[4])
local now_micros = tonumber(ARGV[5])

-- Get current state
local data = redis.call('HMGET', key, 'tokens', 'last_refill')
local current_tokens = tonumber(data[1])
local last_refill = tonumber(data[2])

-- Initialize if new
if current_tokens == nil then
    current_tokens = burst_size
    last_refill = now_micros
end

-- Calculate tokens to add based on time elapsed
local elapsed = now_micros - last_refill
local tokens_to_add = elapsed * refill_rate
current_tokens = math.min(burst_size, current_tokens + tokens_to_add)

-- Check if request can be allowed
local allowed = 0
if current_tokens >= tokens_requested then
    current_tokens = current_tokens - tokens_requested
    allowed = 1
end

-- Update state
redis.call('HSET', key, 'tokens', current_tokens, 'last_refill', now_micros)
redis.call('PEXPIRE', key, math.ceil(window_micros / 1000) * 2)

return {allowed, tostring(current_tokens)}
`

// Sliding window log Lua script
const slidingWindowLogLua = `
local key = KEYS[1]
local tokens = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local window_micros = tonumber(ARGV[3])
local window_start = tonumber(ARGV[4])
local now_micros = tonumber(ARGV[5])

-- Remove old entries
redis.call('ZREMRANGEBYSCORE', key, '-inf', window_start)

-- Get current count
local current_count = redis.call('ZCARD', key)

-- Check if request can be allowed
local allowed = 0
if current_count + tokens <= limit then
    -- Add new entries with unique scores
    for i = 1, tokens do
        local score = now_micros + i - 1
        local member = tostring(now_micros) .. ':' .. tostring(i) .. ':' .. tostring(math.random(1000000))
        redis.call('ZADD', key, score, member)
    end
    allowed = 1
    current_count = current_count + tokens
end

-- Set expiry
redis.call('PEXPIRE', key, math.ceil(window_micros / 1000) * 2)

-- Get oldest timestamp for retry-after calculation
local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
local oldest_timestamp = 0
if oldest and #oldest >= 2 then
    oldest_timestamp = tonumber(oldest[2])
end

return {allowed, current_count, oldest_timestamp}
`

// Sliding window counter Lua script
const slidingWindowCounterLua = `
local key = KEYS[1]
local tokens = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local window_micros = tonumber(ARGV[3])
local current_window = tonumber(ARGV[4])
local position_in_window = tonumber(ARGV[5])

local prev_key = key .. ':' .. tostring(current_window - 1)
local curr_key = key .. ':' .. tostring(current_window)

-- Get counts from both windows
local prev_count = tonumber(redis.call('GET', prev_key)) or 0
local curr_count = tonumber(redis.call('GET', curr_key)) or 0

-- Calculate weighted count
local weight = 1 - position_in_window
local weighted_count = (prev_count * weight) + curr_count

-- Check if request can be allowed
local allowed = 0
if weighted_count + tokens <= limit then
    curr_count = redis.call('INCRBY', curr_key, tokens)
    allowed = 1
    weighted_count = (prev_count * weight) + curr_count
end

-- Set expiry on current window (2x window to ensure previous window is available)
local ttl_ms = math.ceil(window_micros / 1000) * 2
redis.call('PEXPIRE', curr_key, ttl_ms)
redis.call('PEXPIRE', prev_key, ttl_ms)

return {allowed, tostring(weighted_count), curr_count, prev_count}
`

// Fixed window Lua script
const fixedWindowLua = `
local key = KEYS[1]
local tokens = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local window_micros = tonumber(ARGV[3])
local current_window = tonumber(ARGV[4])

local window_key = key .. ':' .. tostring(current_window)

-- Get current count
local current_count = tonumber(redis.call('GET', window_key)) or 0

-- Check if request can be allowed
local allowed = 0
if current_count + tokens <= limit then
    current_count = redis.call('INCRBY', window_key, tokens)
    allowed = 1
end

-- Set expiry
local ttl_ms = math.ceil(window_micros / 1000) * 2
redis.call('PEXPIRE', window_key, ttl_ms)

return {allowed, current_count}
`

// NewRedisStorage creates a new Redis storage backend.
func NewRedisStorage(config RedisConfig) (*RedisStorage, error) {
	// A zero dial timeout would expire the connection check immediately.
	if config.DialTimeout <= 0 {
		config.DialTimeout = 5 * time.Second
	}

	client := redis.NewClient(&redis.Options{
		Addr:         config.Addr,
		Password:     config.Password,
		DB:           config.DB,
		PoolSize:     config.PoolSize,
		MinIdleConns: config.MinIdleConns,
		DialTimeout:  config.DialTimeout,
		ReadTimeout:  config.ReadTimeout,
		WriteTimeout: config.WriteTimeout,
	})

	ctx, cancel := context.WithTimeout(context.Background(), config.DialTimeout)
	defer cancel()

	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("redis connection failed: %w", err)
	}

	rs := &RedisStorage{
		client: client,
	}

	// Load scripts
	if err := rs.loadScripts(ctx); err != nil {
		client.Close()
		return nil, fmt.Errorf("failed to load Lua scripts: %w", err)
	}

	return rs, nil
}

func (rs *RedisStorage) loadScripts(ctx context.Context) error {
	// Calculate SHA1 hashes and load scripts
	rs.tokenBucketScript = sha1Hash(tokenBucketLua)
	rs.slidingWindowLogScript = sha1Hash(slidingWindowLogLua)
	rs.slidingWindowCounterScript = sha1Hash(slidingWindowCounterLua)
	rs.fixedWindowScript = sha1Hash(fixedWindowLua)

	// Load all scripts
	scripts := []string{tokenBucketLua, slidingWindowLogLua, slidingWindowCounterLua, fixedWindowLua}
	for _, script := range scripts {
		if err := rs.client.ScriptLoad(ctx, script).Err(); err != nil {
			return err
		}
	}

	return nil
}

func sha1Hash(s string) string {
	h := sha1.New()
	h.Write([]byte(s))
	return hex.EncodeToString(h.Sum(nil))
}

// TokenBucket performs a token bucket operation atomically.
func (rs *RedisStorage) TokenBucket(ctx context.Context, key string, params TokenBucketParams) (*TokenBucketResult, error) {
	result, err := rs.client.EvalSha(ctx, rs.tokenBucketScript, []string{key},
		params.Tokens,
		params.BurstSize,
		params.RefillRate,
		params.WindowMicros,
		params.NowMicros,
	).Result()
	if err != nil {
		// Try loading script again if NOSCRIPT error
		if err.Error() == "NOSCRIPT No matching script. Please use EVAL." {
			result, err = rs.client.Eval(ctx, tokenBucketLua, []string{key},
				params.Tokens,
				params.BurstSize,
				params.RefillRate,
				params.WindowMicros,
				params.NowMicros,
			).Result()
		}
		if err != nil {
			return nil, fmt.Errorf("token bucket operation failed: %w", err)
		}
	}

	arr := result.([]interface{})
	allowed := arr[0].(int64) == 1
	tokensRemaining, _ := strconv.ParseFloat(arr[1].(string), 64)

	return &TokenBucketResult{
		Allowed:         allowed,
		TokensRemaining: tokensRemaining,
	}, nil
}

// SlidingWindowLog performs a sliding window log operation atomically.
func (rs *RedisStorage) SlidingWindowLog(ctx context.Context, key string, params SlidingWindowLogParams) (*SlidingWindowLogResult, error) {
	result, err := rs.client.EvalSha(ctx, rs.slidingWindowLogScript, []string{key},
		params.Tokens,
		params.Limit,
		params.WindowMicros,
		params.WindowStart,
		params.NowMicros,
	).Result()
	if err != nil {
		if err.Error() == "NOSCRIPT No matching script. Please use EVAL." {
			result, err = rs.client.Eval(ctx, slidingWindowLogLua, []string{key},
				params.Tokens,
				params.Limit,
				params.WindowMicros,
				params.WindowStart,
				params.NowMicros,
			).Result()
		}
		if err != nil {
			return nil, fmt.Errorf("sliding window log operation failed: %w", err)
		}
	}

	arr := result.([]interface{})
	allowed := arr[0].(int64) == 1
	count := arr[1].(int64)
	oldestTimestamp := arr[2].(int64)

	return &SlidingWindowLogResult{
		Allowed:         allowed,
		Count:           count,
		OldestTimestamp: oldestTimestamp,
	}, nil
}

// SlidingWindowCounter performs a sliding window counter operation atomically.
func (rs *RedisStorage) SlidingWindowCounter(ctx context.Context, key string, params SlidingWindowCounterParams) (*SlidingWindowCounterResult, error) {
	result, err := rs.client.EvalSha(ctx, rs.slidingWindowCounterScript, []string{key},
		params.Tokens,
		params.Limit,
		params.WindowMicros,
		params.CurrentWindow,
		params.PositionInWindow,
	).Result()
	if err != nil {
		if err.Error() == "NOSCRIPT No matching script. Please use EVAL." {
			result, err = rs.client.Eval(ctx, slidingWindowCounterLua, []string{key},
				params.Tokens,
				params.Limit,
				params.WindowMicros,
				params.CurrentWindow,
				params.PositionInWindow,
			).Result()
		}
		if err != nil {
			return nil, fmt.Errorf("sliding window counter operation failed: %w", err)
		}
	}

	arr := result.([]interface{})
	allowed := arr[0].(int64) == 1
	weightedCount, _ := strconv.ParseFloat(arr[1].(string), 64)
	currentCount := arr[2].(int64)
	previousCount := arr[3].(int64)

	return &SlidingWindowCounterResult{
		Allowed:       allowed,
		WeightedCount: weightedCount,
		CurrentCount:  currentCount,
		PreviousCount: previousCount,
	}, nil
}

// FixedWindow performs a fixed window operation atomically.
func (rs *RedisStorage) FixedWindow(ctx context.Context, key string, params FixedWindowParams) (*FixedWindowResult, error) {
	result, err := rs.client.EvalSha(ctx, rs.fixedWindowScript, []string{key},
		params.Tokens,
		params.Limit,
		params.WindowMicros,
		params.CurrentWindow,
	).Result()
	if err != nil {
		if err.Error() == "NOSCRIPT No matching script. Please use EVAL." {
			result, err = rs.client.Eval(ctx, fixedWindowLua, []string{key},
				params.Tokens,
				params.Limit,
				params.WindowMicros,
				params.CurrentWindow,
			).Result()
		}
		if err != nil {
			return nil, fmt.Errorf("fixed window operation failed: %w", err)
		}
	}

	arr := result.([]interface{})
	allowed := arr[0].(int64) == 1
	count := arr[1].(int64)

	return &FixedWindowResult{
		Allowed: allowed,
		Count:   count,
	}, nil
}

// Delete removes a key from storage.
func (rs *RedisStorage) Delete(ctx context.Context, key string) error {
	// Delete the key and any window-specific variants
	pipe := rs.client.Pipeline()
	pipe.Del(ctx, key)
	// Also try to delete window variants (for fixed window and sliding window counter)
	for i := -10; i <= 10; i++ {
		pipe.Del(ctx, fmt.Sprintf("%s:%d", key, i))
	}
	_, err := pipe.Exec(ctx)
	return err
}

// Close closes the Redis connection.
func (rs *RedisStorage) Close() error {
	return rs.client.Close()
}

// Ping checks if Redis is healthy.
func (rs *RedisStorage) Ping(ctx context.Context) error {
	return rs.client.Ping(ctx).Err()
}

// Client returns the underlying Redis client for advanced operations.
func (rs *RedisStorage) Client() *redis.Client {
	return rs.client
}
