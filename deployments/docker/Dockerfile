# Build stage
FROM golang:1.21-alpine AS builder

RUN apk add --no-cache git ca-certificates

WORKDIR /app

# Copy go mod files
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build the server binary
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /server ./cmd/server

# Build the benchmark binary
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o /benchmark ./cmd/benchmark

# Final stage
FROM alpine:3.19

RUN apk add --no-cache ca-certificates tzdata

WORKDIR /app

# Copy binaries from builder
COPY --from=builder /server /app/server
COPY --from=builder /benchmark /app/benchmark

# Copy config if exists
COPY --from=builder /app/config.yaml* /app/

# Create non-root user
RUN adduser -D -u 1000 appuser
USER appuser

# Expose ports
EXPOSE 8080 50051

# Default command
ENTRYPOINT ["/app/server"]
