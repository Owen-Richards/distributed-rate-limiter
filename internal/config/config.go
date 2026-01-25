// Package config provides configuration management for the rate limiter.
package config

import (
	"fmt"
	"os"
	"time"

	"github.com/Owen-Richards/distributed-rate-limiter/internal/limiter"
	"github.com/Owen-Richards/distributed-rate-limiter/internal/storage"
	"gopkg.in/yaml.v3"
)

// Config is the main configuration structure.
type Config struct {
	Server  ServerConfig            `json:"server" yaml:"server"`
	Redis   storage.RedisConfig     `json:"redis" yaml:"redis"`
	Limits  LimitsConfig            `json:"limits" yaml:"limits"`
	Metrics MetricsConfig           `json:"metrics" yaml:"metrics"`
	Rules   []RuleConfig            `json:"rules" yaml:"rules"`
}

// ServerConfig contains server configuration.
type ServerConfig struct {
	GRPCAddr string `json:"grpc_addr" yaml:"grpc_addr"`
	HTTPAddr string `json:"http_addr" yaml:"http_addr"`
}

// LimitsConfig contains default rate limit configuration.
type LimitsConfig struct {
	Default   limiter.Config            `json:"default" yaml:"default"`
	PerKey    map[string]limiter.Config `json:"per_key" yaml:"per_key"`
	Algorithm string                    `json:"algorithm" yaml:"algorithm"`
}

// MetricsConfig contains metrics configuration.
type MetricsConfig struct {
	Enabled bool   `json:"enabled" yaml:"enabled"`
	Path    string `json:"path" yaml:"path"`
}

// RuleConfig defines a custom rate limiting rule.
type RuleConfig struct {
	Name      string         `json:"name" yaml:"name"`
	Pattern   string         `json:"pattern" yaml:"pattern"`
	Algorithm string         `json:"algorithm" yaml:"algorithm"`
	Config    limiter.Config `json:"config" yaml:"config"`
}

// DefaultConfig returns the default configuration.
func DefaultConfig() *Config {
	return &Config{
		Server: ServerConfig{
			GRPCAddr: ":50051",
			HTTPAddr: ":8080",
		},
		Redis: storage.DefaultRedisConfig(),
		Limits: LimitsConfig{
			Default: limiter.Config{
				Rate:      100,
				Window:    time.Second,
				BurstSize: 10,
				KeyPrefix: "ratelimit:",
			},
			PerKey:    make(map[string]limiter.Config),
			Algorithm: "token_bucket",
		},
		Metrics: MetricsConfig{
			Enabled: true,
			Path:    "/metrics",
		},
		Rules: []RuleConfig{},
	}
}

// Load loads configuration from a YAML file.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	config := DefaultConfig()
	if err := yaml.Unmarshal(data, config); err != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}

	return config, nil
}

// LoadFromEnv loads configuration from environment variables.
func LoadFromEnv() *Config {
	config := DefaultConfig()

	if addr := os.Getenv("GRPC_ADDR"); addr != "" {
		config.Server.GRPCAddr = addr
	}
	if addr := os.Getenv("HTTP_ADDR"); addr != "" {
		config.Server.HTTPAddr = addr
	}
	if addr := os.Getenv("REDIS_ADDR"); addr != "" {
		config.Redis.Addr = addr
	}
	if pass := os.Getenv("REDIS_PASSWORD"); pass != "" {
		config.Redis.Password = pass
	}

	return config
}

// Validate validates the configuration.
func (c *Config) Validate() error {
	if c.Server.GRPCAddr == "" && c.Server.HTTPAddr == "" {
		return fmt.Errorf("at least one server address must be configured")
	}

	if c.Limits.Default.Rate <= 0 {
		return fmt.Errorf("default rate must be positive")
	}

	if c.Limits.Default.Window <= 0 {
		return fmt.Errorf("default window must be positive")
	}

	validAlgorithms := map[string]bool{
		"token_bucket":           true,
		"sliding_window_log":     true,
		"sliding_window_counter": true,
		"fixed_window":           true,
	}

	if !validAlgorithms[c.Limits.Algorithm] {
		return fmt.Errorf("invalid algorithm: %s", c.Limits.Algorithm)
	}

	return nil
}
