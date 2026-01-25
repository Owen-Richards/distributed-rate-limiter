// Package main provides the main entry point for the rate limiter server.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Owen-Richards/distributed-rate-limiter/internal/api"
	"github.com/Owen-Richards/distributed-rate-limiter/internal/config"
	"github.com/Owen-Richards/distributed-rate-limiter/internal/limiter"
	"github.com/Owen-Richards/distributed-rate-limiter/internal/storage"
	pb "github.com/Owen-Richards/distributed-rate-limiter/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func main() {
	configPath := flag.String("config", "", "Path to configuration file")
	flag.Parse()

	// Load configuration
	var cfg *config.Config
	var err error

	if *configPath != "" {
		cfg, err = config.Load(*configPath)
		if err != nil {
			log.Fatalf("Failed to load configuration: %v", err)
		}
	} else {
		cfg = config.LoadFromEnv()
	}

	if err := cfg.Validate(); err != nil {
		log.Fatalf("Invalid configuration: %v", err)
	}

	// Initialize storage
	store, err := storage.NewRedisStorage(cfg.Redis)
	if err != nil {
		log.Printf("Warning: Redis connection failed, using in-memory storage: %v", err)
		store = nil
	}

	var memStore storage.Storage
	if store == nil {
		memStore = storage.NewMemoryStorage()
	}

	// Initialize rate limiter based on algorithm
	var rl limiter.RateLimiter
	storageBackend := storage.Storage(store)
	if storageBackend == nil {
		storageBackend = memStore
	}

	switch cfg.Limits.Algorithm {
	case "token_bucket":
		rl = limiter.NewTokenBucket(storageBackend, cfg.Limits.Default)
	case "sliding_window_log":
		rl = limiter.NewSlidingWindowLog(storageBackend, cfg.Limits.Default)
	case "sliding_window_counter":
		rl = limiter.NewSlidingWindowCounter(storageBackend, cfg.Limits.Default)
	case "fixed_window":
		rl = limiter.NewFixedWindow(storageBackend, cfg.Limits.Default)
	default:
		log.Fatalf("Unknown algorithm: %s", cfg.Limits.Algorithm)
	}

	// Initialize metrics
	metrics := api.NewMetrics("ratelimiter")

	// Create servers
	grpcServer := api.NewGRPCServer(rl, metrics)
	httpServer := api.NewHTTPServer(rl, metrics)

	// Setup graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	errCh := make(chan error, 2)

	// Start gRPC server
	if cfg.Server.GRPCAddr != "" {
		go func() {
			lis, err := net.Listen("tcp", cfg.Server.GRPCAddr)
			if err != nil {
				errCh <- fmt.Errorf("failed to listen on %s: %w", cfg.Server.GRPCAddr, err)
				return
			}

			s := grpc.NewServer()
			pb.RegisterRateLimitServiceServer(s, grpcServer)
			reflection.Register(s)

			log.Printf("gRPC server listening on %s", cfg.Server.GRPCAddr)

			go func() {
				<-ctx.Done()
				s.GracefulStop()
			}()

			if err := s.Serve(lis); err != nil {
				errCh <- fmt.Errorf("gRPC server error: %w", err)
			}
		}()
	}

	// Start HTTP server
	if cfg.Server.HTTPAddr != "" {
		go func() {
			srv := &http.Server{
				Addr:         cfg.Server.HTTPAddr,
				Handler:      httpServer.Handler(),
				ReadTimeout:  10 * time.Second,
				WriteTimeout: 10 * time.Second,
				IdleTimeout:  120 * time.Second,
			}

			log.Printf("HTTP server listening on %s", cfg.Server.HTTPAddr)

			go func() {
				<-ctx.Done()
				shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer shutdownCancel()
				srv.Shutdown(shutdownCtx)
			}()

			if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				errCh <- fmt.Errorf("HTTP server error: %w", err)
			}
		}()
	}

	// Wait for shutdown signal or error
	select {
	case sig := <-sigCh:
		log.Printf("Received signal %v, shutting down...", sig)
		cancel()
	case err := <-errCh:
		log.Printf("Server error: %v", err)
		cancel()
	}

	// Wait for graceful shutdown
	time.Sleep(time.Second)

	// Cleanup
	if store != nil {
		store.Close()
	}
	if memStore != nil {
		memStore.Close()
	}
	rl.Close()

	log.Println("Server stopped")
}
