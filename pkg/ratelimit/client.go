// Package ratelimit provides a Go client SDK for the distributed rate limiter.
package ratelimit

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	pb "github.com/Owen-Richards/distributed-rate-limiter/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Client is the rate limiter client SDK.
type Client struct {
	grpcClient pb.RateLimitServiceClient
	httpClient *http.Client
	httpAddr   string
	conn       *grpc.ClientConn
}

// ClientConfig contains configuration for the client.
type ClientConfig struct {
	// GRPCAddr is the address of the gRPC server (e.g., "localhost:50051").
	GRPCAddr string

	// HTTPAddr is the address of the HTTP server (e.g., "http://localhost:8080").
	HTTPAddr string

	// Timeout is the default timeout for requests.
	Timeout time.Duration
}

// Result represents the outcome of a rate limit check.
type Result struct {
	// Allowed indicates whether the request should be allowed.
	Allowed bool `json:"allowed"`
	// Remaining is the number of requests remaining in the current window.
	Remaining int64 `json:"remaining"`
	// Limit is the maximum number of requests allowed.
	Limit int64 `json:"limit"`
	// ResetAt is when the rate limit window resets (Unix milliseconds).
	ResetAt int64 `json:"reset_at"`
	// RetryAfterMs is the number of milliseconds to wait before retrying.
	RetryAfterMs int64 `json:"retry_after_ms,omitempty"`
}

// NewClient creates a new rate limiter client.
// It will prefer gRPC if available, falling back to HTTP.
func NewClient(config ClientConfig) (*Client, error) {
	if config.Timeout == 0 {
		config.Timeout = 5 * time.Second
	}

	c := &Client{
		httpClient: &http.Client{
			Timeout: config.Timeout,
		},
		httpAddr: config.HTTPAddr,
	}

	// Try to connect via gRPC first
	if config.GRPCAddr != "" {
		ctx, cancel := context.WithTimeout(context.Background(), config.Timeout)
		defer cancel()

		conn, err := grpc.DialContext(ctx, config.GRPCAddr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithBlock(),
		)
		if err == nil {
			c.conn = conn
			c.grpcClient = pb.NewRateLimitServiceClient(conn)
		}
	}

	if c.grpcClient == nil && c.httpAddr == "" {
		return nil, fmt.Errorf("no server address configured")
	}

	return c, nil
}

// NewGRPCClient creates a new client that only uses gRPC.
func NewGRPCClient(addr string) (*Client, error) {
	return NewClient(ClientConfig{GRPCAddr: addr})
}

// NewHTTPClient creates a new client that only uses HTTP.
func NewHTTPClient(addr string) (*Client, error) {
	return NewClient(ClientConfig{HTTPAddr: addr})
}

// Allow checks if a single request should be allowed for the given key.
func (c *Client) Allow(ctx context.Context, key string) (*Result, error) {
	return c.AllowN(ctx, key, 1)
}

// AllowN checks if n requests should be allowed for the given key.
func (c *Client) AllowN(ctx context.Context, key string, n int64) (*Result, error) {
	if c.grpcClient != nil {
		return c.allowGRPC(ctx, key, n)
	}
	return c.allowHTTP(ctx, key, n)
}

func (c *Client) allowGRPC(ctx context.Context, key string, n int64) (*Result, error) {
	resp, err := c.grpcClient.AllowN(ctx, &pb.AllowNRequest{
		Key:   key,
		Count: n,
	})
	if err != nil {
		return nil, fmt.Errorf("gRPC request failed: %w", err)
	}

	return &Result{
		Allowed:      resp.Allowed,
		Remaining:    resp.Remaining,
		Limit:        resp.Limit,
		ResetAt:      resp.ResetAtMs,
		RetryAfterMs: resp.RetryAfterMs,
	}, nil
}

func (c *Client) allowHTTP(ctx context.Context, key string, n int64) (*Result, error) {
	url := fmt.Sprintf("%s/v1/allow/%s?count=%d", strings.TrimRight(c.httpAddr, "/"), key, n)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("HTTP request failed: %w", err)
	}
	defer resp.Body.Close()

	var result Result
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", err)
	}

	return &result, nil
}

// Reset resets the rate limit for the given key.
func (c *Client) Reset(ctx context.Context, key string) error {
	if c.grpcClient != nil {
		return c.resetGRPC(ctx, key)
	}
	return c.resetHTTP(ctx, key)
}

func (c *Client) resetGRPC(ctx context.Context, key string) error {
	_, err := c.grpcClient.Reset(ctx, &pb.ResetRequest{Key: key})
	if err != nil {
		return fmt.Errorf("gRPC request failed: %w", err)
	}
	return nil
}

func (c *Client) resetHTTP(ctx context.Context, key string) error {
	url := fmt.Sprintf("%s/v1/reset/%s", strings.TrimRight(c.httpAddr, "/"), key)

	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, url, nil)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("HTTP request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("reset failed with status: %d", resp.StatusCode)
	}

	return nil
}

// GetStatus gets the current rate limit status for the given key.
func (c *Client) GetStatus(ctx context.Context, key string) (*Result, error) {
	if c.grpcClient != nil {
		return c.getStatusGRPC(ctx, key)
	}
	return c.getStatusHTTP(ctx, key)
}

func (c *Client) getStatusGRPC(ctx context.Context, key string) (*Result, error) {
	resp, err := c.grpcClient.GetStatus(ctx, &pb.GetStatusRequest{Key: key})
	if err != nil {
		return nil, fmt.Errorf("gRPC request failed: %w", err)
	}

	return &Result{
		Allowed:   true, // Status check doesn't consume
		Remaining: resp.Remaining,
		Limit:     resp.Limit,
		ResetAt:   resp.ResetAtMs,
	}, nil
}

func (c *Client) getStatusHTTP(ctx context.Context, key string) (*Result, error) {
	url := fmt.Sprintf("%s/v1/status/%s", strings.TrimRight(c.httpAddr, "/"), key)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("HTTP request failed: %w", err)
	}
	defer resp.Body.Close()

	var result struct {
		Remaining int64 `json:"remaining"`
		Limit     int64 `json:"limit"`
		ResetAt   int64 `json:"reset_at"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", err)
	}

	return &Result{
		Allowed:   true,
		Remaining: result.Remaining,
		Limit:     result.Limit,
		ResetAt:   result.ResetAt,
	}, nil
}

// Health checks if the service is healthy.
func (c *Client) Health(ctx context.Context) (bool, error) {
	if c.grpcClient != nil {
		resp, err := c.grpcClient.Health(ctx, &pb.HealthRequest{})
		if err != nil {
			return false, fmt.Errorf("gRPC request failed: %w", err)
		}
		return resp.Healthy, nil
	}

	url := fmt.Sprintf("%s/health", strings.TrimRight(c.httpAddr, "/"))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false, fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return false, fmt.Errorf("HTTP request failed: %w", err)
	}
	defer resp.Body.Close()

	return resp.StatusCode == http.StatusOK, nil
}

// Close closes the client connections.
func (c *Client) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// Limiter wraps the client with a simplified interface for common use cases.
type Limiter struct {
	client *Client
	key    string
}

// NewLimiter creates a new limiter for a specific key.
func NewLimiter(client *Client, key string) *Limiter {
	return &Limiter{
		client: client,
		key:    key,
	}
}

// Allow checks if a request should be allowed.
func (l *Limiter) Allow(ctx context.Context) (*Result, error) {
	return l.client.Allow(ctx, l.key)
}

// AllowN checks if n requests should be allowed.
func (l *Limiter) AllowN(ctx context.Context, n int64) (*Result, error) {
	return l.client.AllowN(ctx, l.key, n)
}

// Wait waits until a request is allowed or context is cancelled.
func (l *Limiter) Wait(ctx context.Context) error {
	for {
		result, err := l.client.Allow(ctx, l.key)
		if err != nil {
			return err
		}

		if result.Allowed {
			return nil
		}

		// Wait for retry after duration
		waitDuration := time.Duration(result.RetryAfterMs) * time.Millisecond
		if waitDuration <= 0 {
			waitDuration = 100 * time.Millisecond
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(waitDuration):
			// Continue loop
		}
	}
}

// Reset resets the rate limit.
func (l *Limiter) Reset(ctx context.Context) error {
	return l.client.Reset(ctx, l.key)
}
