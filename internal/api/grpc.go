// Package api provides HTTP and gRPC handlers for the rate limiter.
package api

import (
	"context"
	"time"

	"github.com/Owen-Richards/distributed-rate-limiter/internal/limiter"
	pb "github.com/Owen-Richards/distributed-rate-limiter/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// GRPCServer implements the gRPC RateLimitService.
type GRPCServer struct {
	pb.UnimplementedRateLimitServiceServer
	limiter limiter.RateLimiter
	metrics *Metrics
}

// NewGRPCServer creates a new gRPC server.
func NewGRPCServer(l limiter.RateLimiter, m *Metrics) *GRPCServer {
	return &GRPCServer{
		limiter: l,
		metrics: m,
	}
}

// Allow checks if a single request should be allowed.
func (s *GRPCServer) Allow(ctx context.Context, req *pb.AllowRequest) (*pb.AllowResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}

	start := time.Now()
	result, err := s.limiter.Allow(ctx, req.Key)
	duration := time.Since(start)

	if s.metrics != nil {
		s.metrics.RecordRequest(ruleName(s.limiter, req.Key), result != nil && result.Allowed, duration)
	}

	if err != nil {
		return nil, status.Errorf(codes.Internal, "rate limit check failed: %v", err)
	}

	return &pb.AllowResponse{
		Allowed:      result.Allowed,
		Remaining:    result.Remaining,
		Limit:        result.Limit,
		ResetAtMs:    result.ResetAt.UnixMilli(),
		RetryAfterMs: result.RetryAfter.Milliseconds(),
	}, nil
}

// AllowN checks if n requests should be allowed.
func (s *GRPCServer) AllowN(ctx context.Context, req *pb.AllowNRequest) (*pb.AllowResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}
	if req.Count <= 0 {
		return nil, status.Error(codes.InvalidArgument, "count must be positive")
	}

	start := time.Now()
	result, err := s.limiter.AllowN(ctx, req.Key, req.Count)
	duration := time.Since(start)

	if s.metrics != nil {
		s.metrics.RecordRequest(ruleName(s.limiter, req.Key), result != nil && result.Allowed, duration)
	}

	if err != nil {
		return nil, status.Errorf(codes.Internal, "rate limit check failed: %v", err)
	}

	return &pb.AllowResponse{
		Allowed:      result.Allowed,
		Remaining:    result.Remaining,
		Limit:        result.Limit,
		ResetAtMs:    result.ResetAt.UnixMilli(),
		RetryAfterMs: result.RetryAfter.Milliseconds(),
	}, nil
}

// Reset resets the rate limit for a key.
func (s *GRPCServer) Reset(ctx context.Context, req *pb.ResetRequest) (*pb.ResetResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}

	err := s.limiter.Reset(ctx, req.Key)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "reset failed: %v", err)
	}

	return &pb.ResetResponse{
		Success: true,
	}, nil
}

// GetStatus gets the current rate limit status for a key.
func (s *GRPCServer) GetStatus(ctx context.Context, req *pb.GetStatusRequest) (*pb.GetStatusResponse, error) {
	if req.Key == "" {
		return nil, status.Error(codes.InvalidArgument, "key is required")
	}

	// To get status, we do a check with 0 tokens
	result, err := s.limiter.AllowN(ctx, req.Key, 0)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "status check failed: %v", err)
	}

	return &pb.GetStatusResponse{
		Remaining: result.Remaining,
		Limit:     result.Limit,
		ResetAtMs: result.ResetAt.UnixMilli(),
	}, nil
}

// Health checks if the service is healthy.
func (s *GRPCServer) Health(ctx context.Context, req *pb.HealthRequest) (*pb.HealthResponse, error) {
	return &pb.HealthResponse{
		Healthy: true,
		Message: "OK",
	}, nil
}
