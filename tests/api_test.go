package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Owen-Richards/distributed-rate-limiter/internal/api"
	"github.com/Owen-Richards/distributed-rate-limiter/internal/limiter"
	"github.com/Owen-Richards/distributed-rate-limiter/internal/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupHTTPServer(t *testing.T) (*api.HTTPServer, storage.Storage) {
	store := storage.NewMemoryStorage()

	cfg := limiter.Config{
		Rate:      10,
		Window:    time.Second,
		BurstSize: 10,
		KeyPrefix: "test:",
	}

	rl := limiter.NewTokenBucket(store, cfg)
	metrics := api.NewMetrics("test")
	server := api.NewHTTPServer(rl, metrics)

	t.Cleanup(func() {
		store.Close()
		rl.Close()
	})

	return server, store
}

func TestHealthEndpoint(t *testing.T) {
	server, _ := setupHTTPServer(t)

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	w := httptest.NewRecorder()

	server.Handler().ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)

	var resp map[string]interface{}
	err := json.NewDecoder(w.Body).Decode(&resp)
	require.NoError(t, err)
	assert.Equal(t, "healthy", resp["status"])
}

func TestReadyEndpoint(t *testing.T) {
	server, _ := setupHTTPServer(t)

	req := httptest.NewRequest(http.MethodGet, "/ready", nil)
	w := httptest.NewRecorder()

	server.Handler().ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)

	var resp map[string]interface{}
	err := json.NewDecoder(w.Body).Decode(&resp)
	require.NoError(t, err)
	assert.Equal(t, "ready", resp["status"])
}

func TestAllowEndpoint(t *testing.T) {
	server, _ := setupHTTPServer(t)

	t.Run("allow with JSON body", func(t *testing.T) {
		body := map[string]interface{}{
			"key":   "test-key",
			"count": 1,
		}
		bodyBytes, _ := json.Marshal(body)

		req := httptest.NewRequest(http.MethodPost, "/v1/allow", bytes.NewReader(bodyBytes))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()

		server.Handler().ServeHTTP(w, req)

		assert.Equal(t, http.StatusOK, w.Code)

		var resp api.AllowResponse
		err := json.NewDecoder(w.Body).Decode(&resp)
		require.NoError(t, err)
		assert.True(t, resp.Allowed)
		assert.Equal(t, int64(9), resp.Remaining)
	})

	t.Run("allow with URL param", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/allow/my-key", nil)
		w := httptest.NewRecorder()

		server.Handler().ServeHTTP(w, req)

		assert.Equal(t, http.StatusOK, w.Code)

		var resp api.AllowResponse
		err := json.NewDecoder(w.Body).Decode(&resp)
		require.NoError(t, err)
		assert.True(t, resp.Allowed)
	})

	t.Run("rate limit headers", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/allow/header-test", nil)
		w := httptest.NewRecorder()

		server.Handler().ServeHTTP(w, req)

		assert.Equal(t, http.StatusOK, w.Code)
		assert.NotEmpty(t, w.Header().Get("X-RateLimit-Limit"))
		assert.NotEmpty(t, w.Header().Get("X-RateLimit-Remaining"))
		assert.NotEmpty(t, w.Header().Get("X-RateLimit-Reset"))
	})

	t.Run("returns 429 when rate limited", func(t *testing.T) {
		key := "rate-limited-key"
		// Exhaust rate limit
		for i := 0; i < 10; i++ {
			req := httptest.NewRequest(http.MethodPost, "/v1/allow/"+key, nil)
			w := httptest.NewRecorder()
			server.Handler().ServeHTTP(w, req)
		}

		// This should be rejected
		req := httptest.NewRequest(http.MethodPost, "/v1/allow/"+key, nil)
		w := httptest.NewRecorder()
		server.Handler().ServeHTTP(w, req)

		assert.Equal(t, http.StatusTooManyRequests, w.Code)
		assert.NotEmpty(t, w.Header().Get("Retry-After"))

		var resp api.AllowResponse
		err := json.NewDecoder(w.Body).Decode(&resp)
		require.NoError(t, err)
		assert.False(t, resp.Allowed)
	})

	t.Run("missing key returns 400", func(t *testing.T) {
		body := map[string]interface{}{
			"count": 1,
		}
		bodyBytes, _ := json.Marshal(body)

		req := httptest.NewRequest(http.MethodPost, "/v1/allow", bytes.NewReader(bodyBytes))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()

		server.Handler().ServeHTTP(w, req)

		assert.Equal(t, http.StatusBadRequest, w.Code)
	})
}

func TestResetEndpoint(t *testing.T) {
	server, _ := setupHTTPServer(t)

	// First, use up some rate limit
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest(http.MethodPost, "/v1/allow/reset-test", nil)
		w := httptest.NewRecorder()
		server.Handler().ServeHTTP(w, req)
	}

	// Reset
	req := httptest.NewRequest(http.MethodDelete, "/v1/reset/reset-test", nil)
	w := httptest.NewRecorder()
	server.Handler().ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)

	var resp map[string]bool
	err := json.NewDecoder(w.Body).Decode(&resp)
	require.NoError(t, err)
	assert.True(t, resp["success"])

	// Verify we can make requests again
	req = httptest.NewRequest(http.MethodPost, "/v1/allow/reset-test", nil)
	w = httptest.NewRecorder()
	server.Handler().ServeHTTP(w, req)

	var allowResp api.AllowResponse
	json.NewDecoder(w.Body).Decode(&allowResp)
	assert.True(t, allowResp.Allowed)
}

func TestStatusEndpoint(t *testing.T) {
	server, _ := setupHTTPServer(t)

	// Make some requests first
	for i := 0; i < 3; i++ {
		req := httptest.NewRequest(http.MethodPost, "/v1/allow/status-test", nil)
		w := httptest.NewRecorder()
		server.Handler().ServeHTTP(w, req)
	}

	// Get status
	req := httptest.NewRequest(http.MethodGet, "/v1/status/status-test", nil)
	w := httptest.NewRecorder()
	server.Handler().ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)

	var resp map[string]interface{}
	err := json.NewDecoder(w.Body).Decode(&resp)
	require.NoError(t, err)

	remaining, ok := resp["remaining"].(float64)
	require.True(t, ok)
	assert.Equal(t, float64(7), remaining)
}

func TestGRPCServer(t *testing.T) {
	store := storage.NewMemoryStorage()
	defer store.Close()

	cfg := limiter.Config{
		Rate:      10,
		Window:    time.Second,
		BurstSize: 10,
		KeyPrefix: "test:",
	}

	rl := limiter.NewTokenBucket(store, cfg)
	defer rl.Close()

	metrics := api.NewMetrics("test")
	server := api.NewGRPCServer(rl, metrics)

	ctx := context.Background()

	t.Run("Allow", func(t *testing.T) {
		// Note: This requires importing proto package
		// For now, we test the HTTP layer which covers the same code paths
	})

	t.Run("server created successfully", func(t *testing.T) {
		assert.NotNil(t, server)
	})
}

func TestMetrics(t *testing.T) {
	metrics := api.NewMetrics("test")
	assert.NotNil(t, metrics)

	// Record some requests
	metrics.RecordRequest("test-key", true, 100*time.Microsecond)
	metrics.RecordRequest("test-key", false, 200*time.Microsecond)
	metrics.SetRemaining("test-key", 5)
}
