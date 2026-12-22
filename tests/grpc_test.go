package tests

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/Owen-Richards/distributed-rate-limiter/internal/api"
	"github.com/Owen-Richards/distributed-rate-limiter/internal/limiter"
	"github.com/Owen-Richards/distributed-rate-limiter/internal/storage"
	pb "github.com/Owen-Richards/distributed-rate-limiter/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// TestGRPCServer exercises the service over a real TCP connection.
func TestGRPCServer(t *testing.T) {
	store := storage.NewMemoryStorage()
	defer store.Close()

	rl := limiter.NewFixedWindow(store, limiter.Config{
		Rate:      3,
		Window:    time.Minute,
		KeyPrefix: "grpc:",
	})

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	srv := grpc.NewServer()
	pb.RegisterRateLimitServiceServer(srv, api.NewGRPCServer(rl, api.NewMetrics("test")))
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	conn, err := grpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	client := pb.NewRateLimitServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for i := 0; i < 3; i++ {
		resp, err := client.Allow(ctx, &pb.AllowRequest{Key: "user"})
		require.NoError(t, err)
		assert.True(t, resp.Allowed, "request %d should be allowed", i+1)
	}

	resp, err := client.Allow(ctx, &pb.AllowRequest{Key: "user"})
	require.NoError(t, err)
	assert.False(t, resp.Allowed, "request over the limit should be rejected")

	_, err = client.Reset(ctx, &pb.ResetRequest{Key: "user"})
	require.NoError(t, err)

	resp, err = client.Allow(ctx, &pb.AllowRequest{Key: "user"})
	require.NoError(t, err)
	assert.True(t, resp.Allowed, "request after reset should be allowed")
}
