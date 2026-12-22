package limiter

import "testing"

func TestMatchPattern(t *testing.T) {
	tests := []struct {
		pattern, key string
		want         bool
	}{
		{"api:*", "api:search", true},
		{"api:*", "api:", true},
		{"api:*", "api:/v1/search", true},
		{"api:*", "xapi:search", false},
		{"*", "", true},
		{"exact", "exact", true},
		{"exact", "exactly", false},
		{"*:admin", "user:admin", true},
		{"*:admin", "user:admin:x", false},
		{"user:*:read", "user:42:read", true},
		{"user:*:read", "user:read", false}, // The two colons must be different characters
		{"a*b*c", "a-b-b-c", true},
		{"a*b*c", "a-c-b", false},
		{"a*b*b", "ab", false}, // One "b" can't satisfy both parts
		{"user:?", "user:1", false},
	}
	for _, tt := range tests {
		if got := matchPattern(tt.pattern, tt.key); got != tt.want {
			t.Errorf("matchPattern(%q, %q) = %v, want %v", tt.pattern, tt.key, got, tt.want)
		}
	}
}
