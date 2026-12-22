package config

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/db"
)

type fakeSettingsClock struct{ now time.Time }

func (c fakeSettingsClock) Now() time.Time { return c.now }

func newTestSettingsStore(t *testing.T) (*SettingsStore, *db.Store, *Config) {
	t.Helper()
	ctx := context.Background()
	store, err := db.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	base := NewDefaultConfig()
	base.Retention.Logs = "14d"
	base.UpdateCheck.Interval = "12h"
	base.Notifiers.Email.Password = "yaml-secret"
	base.Notifiers.Discord.WebhookURL = "https://discord.example/hook"
	base.Notifiers.Email.SMTPHost = "smtp.yaml"
	base.Notifiers.Discord.Mention = "@here"

	fake := fakeSettingsClock{now: time.Unix(1700000000, 0).UTC()}
	return NewSettingsStore(store.Config, fake), store, base
}

func TestSettingsStore_OverlayPrecedenceAndReset(t *testing.T) {
	ctx := context.Background()
	store, _, base := newTestSettingsStore(t)

	// No row: YAML values apply.
	got, err := store.Load(ctx, base)
	if err != nil {
		t.Fatalf("Load with no rows: %v", err)
	}
	if got.Retention.Logs != "14d" {
		t.Fatalf("retention.logs = %q, want YAML 14d", got.Retention.Logs)
	}

	// Saved row overrides YAML.
	raw := json.RawMessage(`{"logs":"30d","metrics_raw":"24h","metrics_1m":"7d","metrics_5m":"30d","metrics_1d":"90d","containers_exited":"6h"}`)
	if err := store.Save(ctx, base, SectionRetention, raw); err != nil {
		t.Fatalf("Save retention: %v", err)
	}
	got, err = store.Load(ctx, base)
	if err != nil {
		t.Fatalf("Load with row: %v", err)
	}
	if got.Retention.Logs != "30d" {
		t.Fatalf("retention.logs = %q, want DB 30d", got.Retention.Logs)
	}
	if base.Retention.Logs != "14d" {
		t.Fatalf("base config was mutated: %q", base.Retention.Logs)
	}

	// Reset restores YAML.
	if err := store.Reset(ctx, SectionRetention); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	got, err = store.Load(ctx, base)
	if err != nil {
		t.Fatalf("Load after reset: %v", err)
	}
	if got.Retention.Logs != "14d" {
		t.Fatalf("retention.logs after reset = %q, want 14d", got.Retention.Logs)
	}
}

func TestSettingsStore_VersionIncrements(t *testing.T) {
	ctx := context.Background()
	store, _, base := newTestSettingsStore(t)

	raw := json.RawMessage(`{"logs":"21d","metrics_raw":"24h","metrics_1m":"7d","metrics_5m":"30d","metrics_1d":"90d","containers_exited":"6h"}`)
	if err := store.Save(ctx, base, SectionRetention, raw); err != nil {
		t.Fatalf("Save 1: %v", err)
	}
	stored, err := store.GetStored(ctx, SectionRetention)
	if err != nil || !stored.Exists || stored.Version != 1 {
		t.Fatalf("after first save: %+v err=%v", stored, err)
	}
	if err := store.Save(ctx, base, SectionRetention, raw); err != nil {
		t.Fatalf("Save 2: %v", err)
	}
	stored, err = store.GetStored(ctx, SectionRetention)
	if err != nil || stored.Version != 2 {
		t.Fatalf("after second save: %+v err=%v", stored, err)
	}
}

func TestSettingsStore_RejectsInvalidPayloads(t *testing.T) {
	ctx := context.Background()
	store, _, base := newTestSettingsStore(t)

	tests := []struct {
		name    string
		section string
		raw     string
		wantErr error
		wantMsg string
	}{
		{"unknown section", "server", `{"listen":":9000"}`, ErrUnknownSection, "unknown settings section"},
		{"unknown field", SectionRetention, `{"logs":"7d","bogus":1}`, ErrInvalidSetting, "unknown field"},
		{"invalid duration", SectionRetention, `{"logs":"nope"}`, ErrInvalidSetting, "retention.logs"},
		{"sample rate high", SectionIngest, `{"sample_rate":1.5}`, ErrInvalidSetting, "ingest.sample_rate"},
		{"sample rate zero", SectionIngest, `{"sample_rate":0}`, ErrInvalidSetting, "ingest.sample_rate"},
		{"spool too small", SectionIngest, `{"segment_max_bytes":100,"max_spool_bytes":150}`, ErrInvalidSetting, "ingest.max_spool_bytes"},
		{"custom ingest retention order", SectionIngest, `{"retention":{"raw":"60d","hourly":"30d","daily":"1825d"}}`, ErrInvalidSetting, "ingest.retention.raw"},
		{"update interval too short", SectionUpdateCheck, `{"interval":"30m"}`, ErrInvalidSetting, "update_check.interval"},
		{"secret password rejected", SectionNotifiersPublic, `{"email":{"password":"x"}}`, ErrInvalidSetting, "unknown field"},
		{"secret webhook rejected", SectionNotifiersPublic, `{"discord":{"webhook_url":"https://x"}}`, ErrInvalidSetting, "unknown field"},
		{"secret username rejected", SectionNotifiersPublic, `{"email":{"username":"u"}}`, ErrInvalidSetting, "unknown field"},
		{"null rejected", SectionUpdateCheck, `null`, ErrInvalidSetting, "JSON object"},
		{"trailing rejected", SectionUpdateCheck, `{"interval":"24h"} {}`, ErrInvalidSetting, "trailing"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := store.Save(ctx, base, tc.section, json.RawMessage(tc.raw))
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantMsg) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantMsg)
			}
		})
	}

	metas, err := store.StoredMetas(ctx)
	if err != nil {
		t.Fatalf("StoredMetas: %v", err)
	}
	if len(metas) != 0 {
		t.Fatalf("failed saves wrote rows: %+v", metas)
	}
}

func TestSettingsStore_NotifiersPublicPreservesSecrets(t *testing.T) {
	ctx := context.Background()
	store, _, base := newTestSettingsStore(t)

	raw := json.RawMessage(`{"email":{"enabled":false,"smtp_host":"smtp.db","smtp_port":2525,"security":"tls","from":"a@b.com","to":["c@d.com"]},"discord":{"enabled":false,"mention":"@everyone"}}`)
	if err := store.Save(ctx, base, SectionNotifiersPublic, raw); err != nil {
		t.Fatalf("Save notifiers_public: %v", err)
	}
	got, err := store.Load(ctx, base)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got.Notifiers.Email.SMTPHost != "smtp.db" || got.Notifiers.Discord.Mention != "@everyone" {
		t.Fatalf("unexpected public overlay: %+v", got.Notifiers)
	}
	if got.Notifiers.Email.Password != "yaml-secret" || got.Notifiers.Discord.WebhookURL != "https://discord.example/hook" {
		t.Fatalf("secrets were not preserved: %+v", got.Notifiers)
	}
	val, err := SectionValue(got, SectionNotifiersPublic)
	if err != nil {
		t.Fatalf("SectionValue: %v", err)
	}
	if strings.Contains(string(val), "yaml-secret") || strings.Contains(string(val), "webhook_url") {
		t.Fatalf("public value leaked secret: %s", val)
	}
}

func TestValidateUpdateCheckAndIngest(t *testing.T) {
	valid := func() *Config { return NewDefaultConfig() }
	tests := []struct {
		name      string
		modify    func(c *Config)
		expectErr string
	}{
		{"default update_check valid", func(c *Config) {}, ""},
		{"update interval under 1h", func(c *Config) { c.UpdateCheck.Interval = "59m" }, "update_check.interval"},
		{"empty repo", func(c *Config) { c.UpdateCheck.Repo = " " }, "update_check.repo"},
		{"segment zero", func(c *Config) { c.Ingest.SegmentMaxBytes = 0 }, "ingest.segment_max_bytes"},
		{"spool too small", func(c *Config) { c.Ingest.SegmentMaxBytes = 100; c.Ingest.MaxSpoolBytes = 199 }, "ingest.max_spool_bytes"},
		{"raw rows zero", func(c *Config) { c.Ingest.MaxRawRows = 0 }, "ingest.max_raw_rows"},
		{"routes zero", func(c *Config) { c.Ingest.MaxRoutes = 0 }, "ingest.max_routes"},
		{"sample rate negative", func(c *Config) { c.Ingest.SampleRate = -0.1 }, "ingest.sample_rate"},
		{"daily before hourly", func(c *Config) { c.Ingest.Retention.Hourly = "60d"; c.Ingest.Retention.Daily = "30d" }, "ingest.retention.hourly"},
		{"invalid raw duration", func(c *Config) { c.Ingest.Retention.Raw = "nope" }, "ingest.retention.raw"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid()
			tc.modify(cfg)
			err := Validate(cfg)
			if tc.expectErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.expectErr) {
				t.Fatalf("error = %v, want substring %q", err, tc.expectErr)
			}
		})
	}
}
