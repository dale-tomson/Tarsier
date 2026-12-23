package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dale-tomson/Tarsier/internal/config"
	"github.com/dale-tomson/Tarsier/internal/db"
)

func setupSettingsTestServer(t *testing.T) (*Server, *db.Store, *http.Cookie) {
	t.Helper()
	srv, store, cookie := setupMetricsTestServer(t, nil)
	t.Cleanup(func() { _ = store.Close() })

	baseDir := filepath.Dir(store.Config.Path)
	configPath := filepath.Join(baseDir, "tarsier.yaml")
	content := `
server:
  listen: "127.0.0.1:0"
  base_url: "http://localhost:8080"
  timezone: "UTC"
storage:
  path: "` + baseDir + `"
retention:
  logs: "14d"
`
	if err := os.WriteFile(configPath, []byte(content), 0644); err != nil {
		t.Fatalf("write config: %v", err)
	}
	cfg, err := config.Load(configPath)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	srv.mu.Lock()
	srv.configPath = configPath
	srv.cfg = cfg
	srv.settingsStore = config.NewSettingsStore(store.Config, nil)
	srv.mu.Unlock()
	return srv, store, cookie
}

func doSettingsRequest(t *testing.T, srv *Server, method, path string, body string, cookie *http.Cookie) *httptest.ResponseRecorder {
	t.Helper()
	var reqBody *bytes.Reader
	if body != "" {
		reqBody = bytes.NewReader([]byte(body))
	} else {
		reqBody = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, "http://localhost:8080"+path, reqBody)
	if cookie != nil {
		req.AddCookie(cookie)
	}
	rec := httptest.NewRecorder()
	srv.Router().ServeHTTP(rec, req)
	return rec
}

func TestSettingsAPI_AuthRequired(t *testing.T) {
	srv, _, _ := setupSettingsTestServer(t)
	tests := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/api/v1/settings"},
		{http.MethodGet, "/api/v1/settings/retention"},
		{http.MethodPut, "/api/v1/settings/retention"},
		{http.MethodDelete, "/api/v1/settings/retention"},
	}
	for _, tc := range tests {
		rec := doSettingsRequest(t, srv, tc.method, tc.path, "", nil)
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s %s = %d, want 401 (body: %s)", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}
}

func TestSettingsAPI_GetListAndSection(t *testing.T) {
	srv, _, cookie := setupSettingsTestServer(t)

	rec := doSettingsRequest(t, srv, http.MethodGet, "/api/v1/settings", "", cookie)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /settings = %d (body: %s)", rec.Code, rec.Body.String())
	}
	var list map[string]settingsSectionResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	for _, section := range config.EditableSections {
		item, ok := list[section]
		if !ok {
			t.Fatalf("missing section %q in list", section)
		}
		if item.Source != "yaml" || item.Version != 0 {
			t.Errorf("section %q initial source=%q version=%d, want yaml/0", section, item.Source, item.Version)
		}
	}
	var retention config.RetentionConfig
	if err := json.Unmarshal(list[config.SectionRetention].Value, &retention); err != nil {
		t.Fatalf("decode retention value: %v", err)
	}
	if retention.Logs != "14d" {
		t.Errorf("retention.logs = %q, want 14d", retention.Logs)
	}

	rec = doSettingsRequest(t, srv, http.MethodGet, "/api/v1/settings/retention", "", cookie)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /settings/retention = %d", rec.Code)
	}
	rec = doSettingsRequest(t, srv, http.MethodGet, "/api/v1/settings/server", "", cookie)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET /settings/server = %d, want 404", rec.Code)
	}
}

func TestSettingsAPI_PutValidAndReset(t *testing.T) {
	srv, _, cookie := setupSettingsTestServer(t)

	body := `{"logs":"30d","metrics_raw":"24h","metrics_1m":"7d","metrics_5m":"30d","metrics_1d":"90d","containers_exited":"6h"}`
	rec := doSettingsRequest(t, srv, http.MethodPut, "/api/v1/settings/retention", body, cookie)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT retention = %d (body: %s)", rec.Code, rec.Body.String())
	}
	var put settingsPutResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &put); err != nil {
		t.Fatalf("decode put: %v", err)
	}
	if put.Version != 1 {
		t.Errorf("version = %d, want 1", put.Version)
	}
	if got := srv.getCfg().Retention.Logs; got != "30d" {
		t.Errorf("live config retention.logs = %q, want 30d", got)
	}

	rec = doSettingsRequest(t, srv, http.MethodGet, "/api/v1/settings/retention", "", cookie)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET after put = %d", rec.Code)
	}
	var section settingsSectionResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &section); err != nil {
		t.Fatalf("decode section: %v", err)
	}
	if section.Source != "db" || section.Version != 1 {
		t.Errorf("section source=%q version=%d, want db/1", section.Source, section.Version)
	}

	rec = doSettingsRequest(t, srv, http.MethodDelete, "/api/v1/settings/retention", "", cookie)
	if rec.Code != http.StatusOK {
		t.Fatalf("DELETE retention = %d (body: %s)", rec.Code, rec.Body.String())
	}
	if got := srv.getCfg().Retention.Logs; got != "14d" {
		t.Errorf("after reset retention.logs = %q, want YAML 14d", got)
	}
	if _, exists, err := srv.settingsStore.Get(t.Context(), config.SectionRetention); err != nil || exists {
		t.Errorf("expected no row after reset, exists=%v err=%v", exists, err)
	}
}

func TestSettingsAPI_InvalidPayloads(t *testing.T) {
	srv, _, cookie := setupSettingsTestServer(t)

	tests := []struct {
		name     string
		path     string
		body     string
		wantCode int
		wantMsg  string
	}{
		{"unknown section", "/api/v1/settings/server", `{"listen":":9000"}`, http.StatusNotFound, "unknown"},
		{"unknown field", "/api/v1/settings/retention", `{"logs":"7d","bogus":true}`, http.StatusBadRequest, "unknown field"},
		{"invalid duration", "/api/v1/settings/retention", `{"logs":"nope"}`, http.StatusBadRequest, "retention.logs"},
		{"sample rate out of range", "/api/v1/settings/ingest", `{"sample_rate":2}`, http.StatusBadRequest, "ingest.sample_rate"},
		{"secret field", "/api/v1/settings/notifiers_public", `{"email":{"password":"x"}}`, http.StatusBadRequest, "unknown field"},
		{"malformed json", "/api/v1/settings/update_check", `{`, http.StatusBadRequest, "config_invalid"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := doSettingsRequest(t, srv, http.MethodPut, tc.path, tc.body, cookie)
			if rec.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d (body: %s)", rec.Code, tc.wantCode, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), tc.wantMsg) {
				t.Fatalf("body = %s, want substring %q", rec.Body.String(), tc.wantMsg)
			}
		})
	}
}

func TestSettingsAPI_OversizePayload(t *testing.T) {
	srv, _, cookie := setupSettingsTestServer(t)
	body := `{"logs":"` + strings.Repeat("a", 65<<10) + `"}`
	rec := doSettingsRequest(t, srv, http.MethodPut, "/api/v1/settings/retention", body, cookie)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize status = %d, want 413 (body: %s)", rec.Code, rec.Body.String())
	}
}

func TestSettingsAPI_RestartRequiredForStartupKeys(t *testing.T) {
	srv, _, cookie := setupSettingsTestServer(t)
	rec := doSettingsRequest(t, srv, http.MethodPut, "/api/v1/settings/update_check", `{"interval":"12h"}`, cookie)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT update_check = %d (body: %s)", rec.Code, rec.Body.String())
	}
	var put settingsPutResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &put); err != nil {
		t.Fatalf("decode put: %v", err)
	}
	found := false
	for _, key := range put.RestartRequired {
		if key == "update_check.interval" {
			found = true
		}
	}
	if !found {
		t.Fatalf("restart_required = %v, want update_check.interval", put.RestartRequired)
	}
}

func TestSettingsAPI_SystemReloadKeepsDBOverlay(t *testing.T) {
	srv, store, cookie := setupSettingsTestServer(t)

	body := `{"logs":"30d","metrics_raw":"24h","metrics_1m":"7d","metrics_5m":"30d","metrics_1d":"90d","containers_exited":"6h"}`
	rec := doSettingsRequest(t, srv, http.MethodPut, "/api/v1/settings/retention", body, cookie)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT retention = %d (body: %s)", rec.Code, rec.Body.String())
	}

	baseDir := filepath.Dir(store.Config.Path)
	updated := `
server:
  listen: "127.0.0.1:0"
  base_url: "http://localhost:8080"
  timezone: "UTC"
storage:
  path: "` + baseDir + `"
retention:
  logs: "21d"
`
	if err := os.WriteFile(srv.configPath, []byte(updated), 0644); err != nil {
		t.Fatalf("rewrite config: %v", err)
	}

	rec = doSettingsRequest(t, srv, http.MethodPost, "/api/v1/system/reload", "", cookie)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST reload = %d (body: %s)", rec.Code, rec.Body.String())
	}
	if got := srv.getCfg().Retention.Logs; got != "30d" {
		t.Fatalf("reload dropped DB overlay: retention.logs = %q, want 30d", got)
	}
}

func TestDiffRestartRequired_NewSections(t *testing.T) {
	oldCfg := config.NewDefaultConfig()
	newCfg := config.NewDefaultConfig()
	newCfg.UpdateCheck.Interval = "12h"
	newCfg.Ingest.SegmentMaxBytes = 16 << 20
	newCfg.Ingest.Retention.Daily = "2000d"

	got := diffRestartRequired(oldCfg, newCfg)
	want := map[string]bool{
		"update_check.interval":    true,
		"ingest.segment_max_bytes": true,
	}
	for _, key := range got {
		if !want[key] {
			t.Errorf("unexpected restart_required key %q", key)
		}
		delete(want, key)
	}
	for key := range want {
		t.Errorf("missing restart_required key %q", key)
	}
}
