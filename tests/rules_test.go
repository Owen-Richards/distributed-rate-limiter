package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Owen-Richards/distributed-rate-limiter/internal/api"
	"github.com/Owen-Richards/distributed-rate-limiter/internal/config"
	"github.com/Owen-Richards/distributed-rate-limiter/internal/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const rulesYAML = `
limits:
  algorithm: fixed_window
  default: { rate: 2, window: 1h }
  per_key:
    "api:vip": { rate: 5 }
rules:
  - name: search
    pattern: "api:search:*"
    algorithm: sliding_window_log
    config: { rate: 3 }
  - name: api
    pattern: "api:*"
    config: { rate: 4 }
`

func loadConfig(t *testing.T, yaml string) (*config.Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(yaml), 0o600))
	cfg, err := config.Load(path)
	require.NoError(t, err)
	return cfg, cfg.Validate()
}

func newRulesServer(t *testing.T, store storage.Storage) http.Handler {
	t.Helper()
	cfg, err := loadConfig(t, rulesYAML)
	require.NoError(t, err)
	rl, err := cfg.NewLimiter(store)
	require.NoError(t, err)
	t.Cleanup(func() { rl.Close() })
	return api.NewHTTPServer(rl, api.NewMetrics("test")).Handler()
}

func call(h http.Handler, method, path string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(method, path, nil))
	return w
}

func countAllowed(h http.Handler, key string) int {
	allowed := 0
	for i := 0; i < 10; i++ {
		if call(h, http.MethodPost, "/v1/allow/"+key).Code == http.StatusOK {
			allowed++
		}
	}
	return allowed
}

func TestRulesChooseTheLimit(t *testing.T) {
	store := storage.NewMemoryStorage()
	defer store.Close()
	h := newRulesServer(t, store)

	for _, tt := range []struct {
		name, key string
		want      int
	}{
		{"exact key beats a matching rule", "api:vip", 5},
		{"first matching rule wins", "api:search:1", 3},
		{"later rule", "api:orders", 4},
		{"no match uses the default", "other", 2},
		{"each key has its own counter", "api:users", 4},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, countAllowed(h, tt.key))
		})
	}
}

func TestResetUsesTheMatchingRule(t *testing.T) {
	store := storage.NewMemoryStorage()
	defer store.Close()
	h := newRulesServer(t, store)

	assert.Equal(t, 3, countAllowed(h, "api:search:1"))
	assert.Equal(t, 0, countAllowed(h, "api:search:1"))
	require.Equal(t, http.StatusOK, call(h, http.MethodDelete, "/v1/reset/api:search:1").Code)
	assert.Equal(t, 3, countAllowed(h, "api:search:1"))
}

func TestRulesWithRedis(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("TEST_REDIS_ADDR not set")
	}
	store, err := storage.NewRedisStorage(storage.RedisConfig{Addr: addr, PoolSize: 5})
	require.NoError(t, err)
	defer store.Close()
	h := newRulesServer(t, store)

	for prefix, want := range map[string]int{"api:search:": 3, "api:": 4, "other:": 2} {
		key := fmt.Sprintf("%s%s", prefix, t.TempDir()[len(os.TempDir()):])
		key = strings.ReplaceAll(key, "/", "-")
		call(h, http.MethodDelete, "/v1/reset/"+key)
		assert.Equal(t, want, countAllowed(h, key), key)
		call(h, http.MethodDelete, "/v1/reset/"+key)
	}
}

// Callers choose the keys, so the number of time series must not depend on them.
func TestMetricsAreLabelledByRule(t *testing.T) {
	store := storage.NewMemoryStorage()
	defer store.Close()
	h := newRulesServer(t, store)

	for i := 0; i < 50; i++ {
		call(h, http.MethodPost, fmt.Sprintf("/v1/allow/api:%d", i))
	}

	body := call(h, http.MethodGet, "/metrics").Body.String()
	assert.Contains(t, body, `test_requests_total{allowed="true",rule="api"} 50`)
	assert.Equal(t, 1, strings.Count(body, "test_requests_total{"))
}

func TestRejectedResponseHeaders(t *testing.T) {
	store := storage.NewMemoryStorage()
	defer store.Close()
	cfg := config.DefaultConfig() // 100 per second, so the wait is well under a second
	rl, err := cfg.NewLimiter(store)
	require.NoError(t, err)
	h := api.NewHTTPServer(rl, nil).Handler()

	var w *httptest.ResponseRecorder
	for i := 0; i < 1000; i++ {
		if w = call(h, http.MethodPost, "/v1/allow/k?count=10"); w.Code != http.StatusOK {
			break
		}
	}
	require.Equal(t, http.StatusTooManyRequests, w.Code)
	assert.Equal(t, "1", w.Header().Get("Retry-After"))
	assert.Equal(t, "application/json", w.Result().Header.Get("Content-Type"))
	assert.True(t, json.Valid(w.Body.Bytes()))
}

func TestInvalidRulesAreRejected(t *testing.T) {
	for name, tt := range map[string]struct{ yaml, want string }{
		"zero rate":         {`rules: [{name: a, pattern: "a*", config: {rate: 0}}]`, "rate must be positive"},
		"unknown algorithm": {`rules: [{name: a, pattern: "a*", algorithm: leaky, config: {rate: 1}}]`, "invalid algorithm"},
		"missing pattern":   {`rules: [{name: a, config: {rate: 1}}]`, "pattern"},
		"duplicate name":    {`rules: [{name: a, pattern: "a*", config: {rate: 1}}, {name: a, pattern: "b*", config: {rate: 1}}]`, "already in use"},
		"reserved name":     {`rules: [{name: default, pattern: "a*", config: {rate: 1}}]`, "already in use"},
		"per_key rate":      {`limits: {per_key: {a: {rate: -1}}}`, "rate must be positive"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := loadConfig(t, tt.yaml)
			assert.ErrorContains(t, err, tt.want)
		})
	}
}

func TestShippedConfig(t *testing.T) {
	cfg, err := config.Load("../config.yaml")
	require.NoError(t, err)
	require.NoError(t, cfg.Validate())
	store := storage.NewMemoryStorage()
	defer store.Close()
	rl, err := cfg.NewLimiter(store)
	require.NoError(t, err)

	res, err := rl.Allow(context.Background(), "user:premium:42")
	require.NoError(t, err)
	assert.Equal(t, int64(100), res.Limit)
	assert.Equal(t, "premium-users", rl.RuleName("user:premium:42"))
	assert.Equal(t, "api:premium", rl.RuleName("api:premium"))
}
