package ingest

import (
	"strings"
	"testing"
)

func TestNormalizeRoute(t *testing.T) {
	cases := []struct {
		name string
		path string
		want string
	}{
		{"numeric-id", "/users/123", "/users/:id"},
		{"uuid", "/users/550e8400-e29b-41d4-a716-446655440000/orders", "/users/:id/orders"},
		{"uuid-upper", "/users/550E8400-E29B-41D4-A716-446655440000/orders", "/users/:id/orders"},
		{"repeated-slashes", "/a//b/", "/a/b"},
		{"leading-repeated", "//a///b", "/a/b"},
		{"query-strip", "/users?x=1", "/users"},
		{"query-and-fragment", "/users/123?x=1#frag", "/users/:id"},
		{"fragment-strip", "/users#frag", "/users"},
		{"query-only", "?x=1", "/"},
		{"fragment-only", "#frag", "/"},
		{"root", "/", "/"},
		{"empty", "", "/"},
		{"slashes-only", "///", "/"},
		{"no-leading-slash", "users/123", "/users/:id"},
		{"trailing-slash", "users/", "/users"},
		{"hex-8-with-letter", "/users/abcdef12/orders", "/users/:id/orders"},
		{"hex-8-digits", "/users/12345678/orders", "/users/:id/orders"},
		{"hex-7-short", "/users/abc1234/orders", "/users/abc1234/orders"},
		{"hex-8-non-hex", "/users/abcdefg1/orders", "/users/abcdefg1/orders"},
		{"hex-deadbeef", "/users/deadbeef", "/users/:id"},
		{"hex-upper", "/users/DEADBEEF", "/users/:id"},
		{"static-32", "/" + strings.Repeat("z", 32), "/" + strings.Repeat("z", 32)},
		{"long-33", "/" + strings.Repeat("z", 33), "/:id"},
		{"hex-32-letters", "/" + strings.Repeat("a", 32), "/:id"},
		{"long-mixed", "/api/v1/" + strings.Repeat("z", 40) + "/items", "/api/v1/:id/items"},
		{"version-segment", "/api/v1.2.3/users", "/api/v1.2.3/users"},
		{"query-with-path", "/a/b?next=/users/123", "/a/b"},
		{"alnum-id", "/users/abc123", "/users/abc123"},
		{"nine-segments", "/a/b/c/d/e/f/g/h/i", "/a/b/c/d/e/f/g/h"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := NormalizeRoute([]byte(tc.path), make([]byte, 0, maxRouteBytes))
			if string(got) != tc.want {
				t.Fatalf("NormalizeRoute(%q) = %q, want %q", tc.path, got, tc.want)
			}
			if len(got) > maxRouteBytes {
				t.Fatalf("route length %d exceeds %d", len(got), maxRouteBytes)
			}
		})
	}
}

func TestNormalizeRoute_ByteCap(t *testing.T) {
	seg := strings.Repeat("z", 31)
	path := "/" + seg + "/" + seg + "/" + seg + "/" + seg + "/" + seg
	got := NormalizeRoute([]byte(path), make([]byte, 0, maxRouteBytes))
	if len(got) > maxRouteBytes {
		t.Fatalf("route length %d exceeds %d", len(got), maxRouteBytes)
	}
	if len(got) == 0 || got[0] != '/' {
		t.Fatalf("route %q must start with /", got)
	}
	if strings.HasSuffix(string(got), "/") && len(got) > 1 {
		t.Fatalf("route %q must not end with trailing slash", got)
	}
}

func TestNormalizeRoute_NoAllocs(t *testing.T) {
	path := []byte("/users/550e8400-e29b-41d4-a716-446655440000/orders?page=2")
	dst := make([]byte, 0, maxRouteBytes)
	allocs := testing.AllocsPerRun(100, func() {
		sinkBytes = NormalizeRoute(path, dst)
	})
	if allocs != 0 {
		t.Fatalf("NormalizeRoute allocated %.1f times per call, want 0", allocs)
	}
}

func BenchmarkNormalizeRoute(b *testing.B) {
	path := []byte("/users/550e8400-e29b-41d4-a716-446655440000/orders/123?page=2#top")
	dst := make([]byte, 0, maxRouteBytes)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sinkBytes = NormalizeRoute(path, dst)
	}
}
