package limiter

import (
	"context"
	"errors"
	"strings"
)

// DefaultRule names the limit used when nothing more specific matches a key.
const DefaultRule = "default"

// Rule applies a limiter to every key that matches a pattern.
type Rule struct {
	Name string
	// Pattern may contain "*", which matches any run of characters, including none.
	Pattern string
	Limiter RateLimiter
}

// Router picks a limiter for each key. An exact key wins over a pattern,
// patterns are tried in order, and the fallback handles everything else.
type Router struct {
	exact    map[string]RateLimiter
	rules    []Rule
	fallback RateLimiter
}

// NewRouter creates a Router. The arguments must not be modified afterwards.
func NewRouter(fallback RateLimiter, exact map[string]RateLimiter, rules []Rule) *Router {
	return &Router{exact: exact, rules: rules, fallback: fallback}
}

func (r *Router) resolve(key string) (string, RateLimiter) {
	if l, ok := r.exact[key]; ok {
		return key, l
	}
	for _, rule := range r.rules {
		if matchPattern(rule.Pattern, key) {
			return rule.Name, rule.Limiter
		}
	}
	return DefaultRule, r.fallback
}

// RuleName reports which limit applies to a key. The set of names is fixed by
// the configuration, so it is safe to use as a metric label.
func (r *Router) RuleName(key string) string {
	name, _ := r.resolve(key)
	return name
}

// Allow checks if a single request should be allowed.
func (r *Router) Allow(ctx context.Context, key string) (*Result, error) {
	return r.AllowN(ctx, key, 1)
}

// AllowN checks if n requests should be allowed.
func (r *Router) AllowN(ctx context.Context, key string, n int64) (*Result, error) {
	_, l := r.resolve(key)
	return l.AllowN(ctx, key, n)
}

// Reset resets the rate limit for the given key.
func (r *Router) Reset(ctx context.Context, key string) error {
	_, l := r.resolve(key)
	return l.Reset(ctx, key)
}

// Close closes every limiter.
func (r *Router) Close() error {
	errs := []error{r.fallback.Close()}
	for _, l := range r.exact {
		errs = append(errs, l.Close())
	}
	for _, rule := range r.rules {
		errs = append(errs, rule.Limiter.Close())
	}
	return errors.Join(errs...)
}

// matchPattern reports whether key matches a pattern in which "*" matches any
// run of characters. Unlike path.Match, "*" also matches "/".
func matchPattern(pattern, key string) bool {
	parts := strings.Split(pattern, "*")
	if len(parts) == 1 {
		return pattern == key
	}

	first, last := parts[0], parts[len(parts)-1]
	if len(key) < len(first)+len(last) || !strings.HasPrefix(key, first) || !strings.HasSuffix(key, last) {
		return false
	}

	rest := key[len(first) : len(key)-len(last)]
	for _, part := range parts[1 : len(parts)-1] {
		i := strings.Index(rest, part)
		if i < 0 {
			return false
		}
		rest = rest[i+len(part):]
	}
	return true
}
