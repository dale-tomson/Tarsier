package main

import (
	"context"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/alert"
	"github.com/dale-tomson/Tarsier/internal/db"
)

func TestParseDurationOrDefault(t *testing.T) {
	tests := []struct {
		name       string
		val        string
		defaultVal time.Duration
		expected   time.Duration
	}{
		{
			name:       "valid duration",
			val:        "30m",
			defaultVal: 15 * time.Minute,
			expected:   30 * time.Minute,
		},
		{
			name:       "empty string returns default",
			val:        "",
			defaultVal: 24 * time.Hour,
			expected:   24 * time.Hour,
		},
		{
			name:       "invalid format returns default",
			val:        "invalid",
			defaultVal: 10 * time.Second,
			expected:   10 * time.Second,
		},
		{
			name:       "zero duration returns default",
			val:        "0s",
			defaultVal: 5 * time.Minute,
			expected:   5 * time.Minute,
		},
		{
			name:       "negative duration returns default",
			val:        "-10m",
			defaultVal: 1 * time.Hour,
			expected:   1 * time.Hour,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := parseDurationOrDefault(tt.val, tt.defaultVal)
			if got != tt.expected {
				t.Errorf("parseDurationOrDefault(%q, %v) = %v; want %v", tt.val, tt.defaultVal, got, tt.expected)
			}
		})
	}
}

func TestReloadAlertingOnSIGHUP_ResetsSourceResolver(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	store, err := db.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	defer store.Close()

	if _, err := store.Config.RW.Exec(
		`INSERT INTO source (id, kind, name, host_id, first_seen, last_seen) VALUES (1, 'container', 'api-v1', 1, 100, 100)`,
	); err != nil {
		t.Fatalf("insert source: %v", err)
	}

	resolver := alert.NewCachedSourceResolver(ctx, store.Config.RO, alert.DefaultSourceCacheCap)
	if got := resolver.ResolveSource("1"); got != "container:api-v1" {
		t.Fatalf("initial ResolveSource = %q; want %q", got, "container:api-v1")
	}
	if resolver.Len() != 1 {
		t.Fatalf("cache Len = %d; want 1", resolver.Len())
	}

	if _, err := store.Config.RW.Exec(`UPDATE source SET name = 'api-v2' WHERE id = 1`); err != nil {
		t.Fatalf("update source: %v", err)
	}

	// Still cached prior to SIGHUP reset.
	if got := resolver.ResolveSource("1"); got != "container:api-v1" {
		t.Fatalf("cached ResolveSource before SIGHUP = %q; want %q", got, "container:api-v1")
	}

	reloadAlertingOnSIGHUP(&alertingComponents{sourceResolver: resolver}, nil)
	if resolver.Len() != 0 {
		t.Fatalf("cache Len after SIGHUP reload = %d; want 0", resolver.Len())
	}

	if got := resolver.ResolveSource("1"); got != "container:api-v2" {
		t.Fatalf("ResolveSource after SIGHUP reload = %q; want %q", got, "container:api-v2")
	}
}
