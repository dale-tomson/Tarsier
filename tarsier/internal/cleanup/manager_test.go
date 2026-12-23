package cleanup

import (
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/config"
)

func TestCleanupManager_SetConfigUpdatesRetentionPlan(t *testing.T) {
	tmp := t.TempDir()
	cfg := config.NewDefaultConfig()
	cfg.Storage.Path = tmp
	cfg.Retention.Logs = "7d"

	mgr, err := NewCleanupManager(CleanupManagerConfig{Config: cfg})
	if err != nil {
		t.Fatalf("NewCleanupManager: %v", err)
	}
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	plan, err := mgr.ComputeRetentionPlan(now, true)
	if err != nil {
		t.Fatalf("ComputeRetentionPlan: %v", err)
	}
	if got, want := plan.LogsCutoffTS, now.Add(-7*24*time.Hour).UnixNano(); got != want {
		t.Fatalf("initial LogsCutoffTS = %d, want %d", got, want)
	}

	updated := cfg.Clone()
	updated.Retention.Logs = "1d"
	mgr.SetConfig(updated)
	plan, err = mgr.ComputeRetentionPlan(now, true)
	if err != nil {
		t.Fatalf("ComputeRetentionPlan after SetConfig: %v", err)
	}
	if got, want := plan.LogsCutoffTS, now.Add(-24*time.Hour).UnixNano(); got != want {
		t.Fatalf("updated LogsCutoffTS = %d, want %d", got, want)
	}
}
