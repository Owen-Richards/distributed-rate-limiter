package config

import (
	"fmt"

	"github.com/Owen-Richards/distributed-rate-limiter/internal/limiter"
	"github.com/Owen-Richards/distributed-rate-limiter/internal/storage"
)

// withDefaults fills in the window and key prefix from the default limit.
// BurstSize is not inherited: a token bucket without one uses its own rate.
func (c *Config) withDefaults(l limiter.Config) limiter.Config {
	if l.Window == 0 {
		l.Window = c.Limits.Default.Window
	}
	if l.KeyPrefix == "" {
		l.KeyPrefix = c.Limits.Default.KeyPrefix
	}
	return l
}

func (c *Config) ruleAlgorithm(r RuleConfig) string {
	if r.Algorithm == "" {
		return c.Limits.Algorithm
	}
	return r.Algorithm
}

// NewLimiter builds the limiter described by the configuration.
func (c *Config) NewLimiter(store storage.Storage) (*limiter.Router, error) {
	fallback, err := limiter.New(c.Limits.Algorithm, store, c.Limits.Default)
	if err != nil {
		return nil, err
	}

	exact := make(map[string]limiter.RateLimiter, len(c.Limits.PerKey))
	for key, limit := range c.Limits.PerKey {
		if exact[key], err = limiter.New(c.Limits.Algorithm, store, c.withDefaults(limit)); err != nil {
			return nil, fmt.Errorf("per_key %q: %w", key, err)
		}
	}

	rules := make([]limiter.Rule, 0, len(c.Rules))
	for _, r := range c.Rules {
		l, err := limiter.New(c.ruleAlgorithm(r), store, c.withDefaults(r.Config))
		if err != nil {
			return nil, fmt.Errorf("rule %q: %w", r.Name, err)
		}
		rules = append(rules, limiter.Rule{Name: r.Name, Pattern: r.Pattern, Limiter: l})
	}

	return limiter.NewRouter(fallback, exact, rules), nil
}

func validAlgorithm(name string) bool {
	switch name {
	case limiter.AlgorithmTokenBucket, limiter.AlgorithmSlidingWindowLog,
		limiter.AlgorithmSlidingWindowCounter, limiter.AlgorithmFixedWindow:
		return true
	}
	return false
}

func validateLimit(l limiter.Config) error {
	if l.Rate <= 0 {
		return fmt.Errorf("rate must be positive")
	}
	if l.Window <= 0 {
		return fmt.Errorf("window must be positive")
	}
	if l.BurstSize < 0 {
		return fmt.Errorf("burst_size must not be negative")
	}
	return nil
}

func (c *Config) validateRules() error {
	// Rule names and per_key entries share one namespace, because both label metrics.
	names := map[string]bool{limiter.DefaultRule: true}

	for key, limit := range c.Limits.PerKey {
		if names[key] || key == "" {
			return fmt.Errorf("per_key %q: key is empty or reserved", key)
		}
		names[key] = true
		if err := validateLimit(c.withDefaults(limit)); err != nil {
			return fmt.Errorf("per_key %q: %w", key, err)
		}
	}

	for i, r := range c.Rules {
		if r.Name == "" || r.Pattern == "" {
			return fmt.Errorf("rule %d: name and pattern are required", i+1)
		}
		if names[r.Name] {
			return fmt.Errorf("rule %q: name is already in use", r.Name)
		}
		names[r.Name] = true
		if !validAlgorithm(c.ruleAlgorithm(r)) {
			return fmt.Errorf("rule %q: invalid algorithm: %s", r.Name, r.Algorithm)
		}
		if err := validateLimit(c.withDefaults(r.Config)); err != nil {
			return fmt.Errorf("rule %q: %w", r.Name, err)
		}
	}
	return nil
}
