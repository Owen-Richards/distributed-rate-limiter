# Distributed Rate Limiter

[![CI](https://github.com/Owen-Richards/distributed-rate-limiter/actions/workflows/ci.yml/badge.svg)](https://github.com/Owen-Richards/distributed-rate-limiter/actions/workflows/ci.yml)

A distributed rate limiter in Go. Several instances share one limit through Redis, using Lua scripts for atomic updates, and serve it over gRPC and HTTP. It implements four algorithms so their trade-offs can be compared directly.

This is a personal project built to study rate limiting. It has not run in production.

## Architecture

```
                                    +------------------+
                                    |   Prometheus     |
                                    |    (Metrics)     |
                                    +--------+---------+
                                             |
    +----------------+              +--------v---------+              +----------------+
    |                |   gRPC/HTTP  |                  |    Lua       |                |
    |    Clients     +------------->+   Rate Limiter   +------------->+     Redis      |
    |                |              |     Service      |   Scripts    |    Cluster     |
    +----------------+              +--------+---------+              +----------------+
                                             |
                                    +--------v---------+
                                    |   Kubernetes     |
                                    |   (HPA, PDB)     |
                                    +------------------+
```

### Components

- **Rate Limiter Service**: Go-based service implementing multiple rate limiting algorithms
- **Redis Backend**: Distributed state storage with Lua scripts for atomic operations
- **gRPC API**: High-performance binary protocol for service-to-service communication
- **HTTP API**: REST interface for simpler integrations
- **Prometheus Metrics**: Request counts, latencies, and remaining quota

## Rate Limiting Algorithms

### 1. Token Bucket

**Best for**: APIs needing burst tolerance with consistent average rate

```
+------------------+
|  Token Bucket    |
|  Capacity: 10    |
|  +----+----+     |
|  | ** | ** |     |  <- Tokens refill at constant rate
|  | ** | ** |     |
|  +----+----+     |
|  Refill: 5/sec   |
+------------------+
```

**How it works**:
- Tokens are added to a bucket at a fixed rate
- Each request consumes one token
- Requests are allowed if tokens are available
- Bucket has a maximum capacity (burst size)

**Trade-offs**:
| Pros | Cons |
|------|------|
| Allows burst traffic | May briefly exceed average rate |
| Smooth rate limiting | Slightly more complex than fixed window |
| Memory efficient | Requires tracking last refill time |

**Use cases**: API rate limiting, preventing traffic spikes

### 2. Sliding Window Log

**Best for**: Precise rate limiting where accuracy is critical

```
Timeline:  |----Window (1 second)----|
Requests:  [R1][R2]    [R3]    [R4][R5]
           ^                         ^
           Window Start              Now

Count requests in window: 5
```

**How it works**:
- Stores timestamp of every request in a sorted set
- Slides the window forward with current time
- Counts all requests within the sliding window
- Most accurate rate limiting possible

**Trade-offs**:
| Pros | Cons |
|------|------|
| Most accurate | High memory usage |
| No boundary issues | More Redis operations |
| Precise control | Slower than alternatives |

**Use cases**: Financial APIs, billing systems, compliance requirements

### 3. Sliding Window Counter

**Best for**: Balance between accuracy and performance

```
Previous Window    Current Window
    [Count: 8]        [Count: 3]
        |                 |
        v                 v
    Weight: 0.3       Weight: 0.7

Weighted Count = (8 * 0.3) + (3 * 0.7) = 4.5
```

**How it works**:
- Divides time into fixed windows
- Tracks count in current and previous windows
- Calculates weighted average based on position in current window
- Good approximation of sliding window log

**Trade-offs**:
| Pros | Cons |
|------|------|
| Memory efficient | Approximation, not exact |
| Fast operations | Slight inaccuracy at boundaries |
| Good accuracy | Requires two counters |

**Use cases**: General API rate limiting, high-traffic applications

### 4. Fixed Window

**Best for**: Simple rate limiting with minimal overhead

```
Window 1       Window 2       Window 3
[0-1s]         [1-2s]         [2-3s]
+-------+      +-------+      +-------+
|Count:5|      |Count:3|      |Count:0|
+-------+      +-------+      +-------+
    ^              ^
    Boundary Problem:
    5 requests at 0.9s + 5 at 1.1s = 10 in 0.2s!
```

**How it works**:
- Divides time into fixed windows
- Counts requests in current window
- Resets count at window boundary

**Trade-offs**:
| Pros | Cons |
|------|------|
| Simplest implementation | Boundary burst problem |
| Single counter | Can allow 2x limit at boundaries |
| Fastest | Not smooth rate limiting |

**Use cases**: Simple counters, non-critical rate limiting

## Algorithm Comparison

| Algorithm | Memory | Accuracy | Speed | Burst Handling |
|-----------|--------|----------|-------|----------------|
| Token Bucket | Low | High | Fast | Excellent |
| Sliding Window Log | High | Highest | Slower | Good |
| Sliding Window Counter | Low | Good | Fast | Good |
| Fixed Window | Lowest | Low | Fastest | Poor |

## Benchmark Results

Measured with `cmd/benchmark` on one laptop (Apple M4 Max, Go 1.25, Redis 8.4 over loopback): 100 concurrent workers, 10 keys, 6 seconds per algorithm, limit of 1,000 requests per second per key.

**Redis storage**

| Algorithm | Decisions/sec | p50 | p99 |
|-----------|--------------:|----:|----:|
| Token bucket | 64,259 | 1.49 ms | 2.53 ms |
| Sliding window log | 65,357 | 1.46 ms | 2.52 ms |
| Sliding window counter | 64,760 | 1.51 ms | 2.40 ms |
| Fixed window | 74,746 | 1.33 ms | 2.00 ms |

With Redis, the network round trip dominates and the algorithms perform about the same. In memory the gap is large: the sliding window log managed 291K decisions/sec against 3.5M or more for the others.

These are single runs on a machine that was also doing other work. They leave out real network latency, so treat them as a comparison between algorithms and not as capacity figures. To reproduce them, see [Running Benchmarks](#running-benchmarks).

## Limitations

- Rules are read once at startup, so changing a limit needs a restart.
- Rules are checked one by one for each request, which suits tens of rules rather than thousands.
- If Redis is unreachable at startup, the server falls back to in-memory storage, and limits then apply per process.
- Servers use their own clocks, so instances that share limits need synchronized time.
- The Helm chart has not been tested on a live cluster.

## Installation

### Prerequisites

- Go 1.21+
- Redis 6.0+ (for distributed mode)
- Protocol Buffers compiler (for regenerating protos)

### Building from Source

```bash
# Clone the repository
git clone https://github.com/Owen-Richards/distributed-rate-limiter.git
cd distributed-rate-limiter

# Download dependencies
go mod download

# Build the server
go build -o bin/server ./cmd/server

# Build the benchmark tool
go build -o bin/benchmark ./cmd/benchmark
```

### Running

```bash
# Start with default config (requires Redis at localhost:6379)
./bin/server

# Start with custom config
./bin/server -config config.yaml

# Environment variables
REDIS_ADDR=redis:6379 GRPC_ADDR=:50051 HTTP_ADDR=:8080 ./bin/server
```

## API Reference

### HTTP API

#### Check Rate Limit

```bash
# Check single request
curl -X POST http://localhost:8080/v1/allow/user:123

# Check multiple requests
curl -X POST "http://localhost:8080/v1/allow/user:123?count=5"

# Check with JSON body
curl -X POST http://localhost:8080/v1/allow \
  -H "Content-Type: application/json" \
  -d '{"key": "user:123", "count": 1}'
```

Response:
```json
{
  "allowed": true,
  "remaining": 95,
  "limit": 100,
  "reset_at": 1706187600000,
  "retry_after_ms": 0
}
```

#### Reset Rate Limit

```bash
curl -X DELETE http://localhost:8080/v1/reset/user:123
```

#### Get Status

```bash
curl http://localhost:8080/v1/status/user:123
```

#### Health Check

```bash
curl http://localhost:8080/health
curl http://localhost:8080/ready
```

### gRPC API

```protobuf
service RateLimitService {
  rpc Allow(AllowRequest) returns (AllowResponse);
  rpc AllowN(AllowNRequest) returns (AllowResponse);
  rpc Reset(ResetRequest) returns (ResetResponse);
  rpc GetStatus(GetStatusRequest) returns (GetStatusResponse);
  rpc Health(HealthRequest) returns (HealthResponse);
}
```

## Client SDK Usage

### Go Client

```go
package main

import (
    "context"
    "log"

    "github.com/Owen-Richards/distributed-rate-limiter/pkg/ratelimit"
)

func main() {
    // Create client (prefers gRPC, falls back to HTTP)
    client, err := ratelimit.NewClient(ratelimit.ClientConfig{
        GRPCAddr: "localhost:50051",
        HTTPAddr: "http://localhost:8080",
    })
    if err != nil {
        log.Fatal(err)
    }
    defer client.Close()

    ctx := context.Background()

    // Check rate limit
    result, err := client.Allow(ctx, "user:123")
    if err != nil {
        log.Fatal(err)
    }

    if result.Allowed {
        log.Println("Request allowed, remaining:", result.Remaining)
    } else {
        log.Println("Rate limited, retry after:", result.RetryAfterMs, "ms")
    }

    // Use the Limiter wrapper for a specific key
    limiter := ratelimit.NewLimiter(client, "api:endpoint")

    // Wait until allowed (blocks)
    if err := limiter.Wait(ctx); err != nil {
        log.Fatal(err)
    }

    // Make your request here
}
```

## Kubernetes Deployment

### Using Helm

```bash
# Add Bitnami repo for Redis dependency
helm repo add bitnami https://charts.bitnami.com/bitnami

# Install with default values
helm install rate-limiter ./deployments/kubernetes

# Install with custom values
helm install rate-limiter ./deployments/kubernetes \
  --set replicaCount=5 \
  --set config.algorithm=token_bucket \
  --set config.rate=1000

# Upgrade
helm upgrade rate-limiter ./deployments/kubernetes

# Uninstall
helm uninstall rate-limiter
```

### Custom Values

```yaml
# custom-values.yaml
replicaCount: 5

config:
  algorithm: sliding_window_counter
  rate: 5000
  window: 1s
  burstSize: 500

autoscaling:
  enabled: true
  minReplicas: 3
  maxReplicas: 20
  targetCPUUtilizationPercentage: 60

resources:
  limits:
    cpu: 1000m
    memory: 512Mi
  requests:
    cpu: 200m
    memory: 256Mi
```

```bash
helm install rate-limiter ./deployments/kubernetes -f custom-values.yaml
```

### Monitoring

The service exposes Prometheus metrics at `/metrics`:

- `ratelimiter_requests_total` - Total requests by rule and allowed status
- `ratelimiter_request_duration_seconds` - Request latency histogram
- `ratelimiter_allowed_total` - Total allowed requests
- `ratelimiter_rejected_total` - Total rejected requests

Metrics are labelled by rule, not by key. Keys come from callers, so one time series per key would grow without limit.

Example Prometheus queries:

```promql
# Request rate
rate(ratelimiter_requests_total[5m])

# Rejection rate
rate(ratelimiter_rejected_total[5m]) / rate(ratelimiter_requests_total[5m])

# P99 latency
histogram_quantile(0.99, rate(ratelimiter_request_duration_seconds_bucket[5m]))
```

## Docker Deployment

### Using Docker Compose

```bash
cd deployments/docker

# Start all services (rate limiter, Redis, Prometheus, Grafana)
docker-compose up -d

# View logs
docker-compose logs -f rate-limiter

# Stop all services
docker-compose down
```

### Building Docker Image

```bash
docker build -t rate-limiter:latest -f deployments/docker/Dockerfile .

docker run -p 8080:8080 -p 50051:50051 \
  -e REDIS_ADDR=host.docker.internal:6379 \
  rate-limiter:latest
```

## Configuration

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `GRPC_ADDR` | `:50051` | gRPC server address |
| `HTTP_ADDR` | `:8080` | HTTP server address |
| `REDIS_ADDR` | `localhost:6379` | Redis address |
| `REDIS_PASSWORD` | `` | Redis password |

### Configuration File

See `config.yaml` for full configuration options.

### Limits per Key and Pattern

The server picks one limit for each key, in this order:

1. An exact match in `limits.per_key`
2. The first entry in `rules` whose `pattern` matches
3. `limits.default`

```yaml
limits:
  algorithm: token_bucket
  default: { rate: 100, window: 1s, burst_size: 10 }
  per_key:
    "api:premium": { rate: 1000, window: 1s, burst_size: 100 }

rules:
  - name: api-endpoints
    pattern: "api:*"
    algorithm: sliding_window_counter
    config: { rate: 500, window: 1s }
```

In a pattern, `*` matches any run of characters, including `/` and `:`. Each matching key gets its own counter, so a rule sets the size of the limit and does not pool keys together. A limit without a `window` uses the default one, and a rule without an `algorithm` uses `limits.algorithm`. The server refuses to start if a rule is invalid.

## Running Benchmarks

```bash
# Build benchmark tool
go build -o bin/benchmark ./cmd/benchmark

# Run all algorithms with Redis
./bin/benchmark -redis localhost:6379 -duration 30s -concurrency 100

# Run specific algorithm with in-memory storage
./bin/benchmark -memory -algorithm token_bucket -duration 10s

# Custom rate limit
./bin/benchmark -rate 10000 -window 1s -concurrency 200
```

## Running Tests

```bash
# Run all tests
go test ./...

# Run with verbose output
go test -v ./...

# Include the Redis tests (two instances sharing one limit)
TEST_REDIS_ADDR=localhost:6379 go test -race ./...

# Run with coverage
go test -cover ./...
```
