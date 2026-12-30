package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/dale-tomson/Tarsier/internal/auth"
	"github.com/dale-tomson/Tarsier/internal/config"
	"github.com/dale-tomson/Tarsier/internal/db"
	"github.com/dale-tomson/Tarsier/internal/ingest"
)

func setupIngestAPITestServer(t *testing.T, enabled bool) (*Server, *db.Store, *http.Cookie, *ingest.Spool) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	store, err := db.Open(ctx, dir)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("store.Close: %v", err)
		}
	})

	password := "adminpass"
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
	if err != nil {
		t.Fatalf("bcrypt: %v", err)
	}
	secret := bytes.Repeat([]byte("i"), 32)
	authenticator, err := auth.NewAuthenticator("admin", string(hash), secret)
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	sessions, err := auth.NewSessionStore(auth.SessionConfig{
		ConfigDB: store.Config,
		Secret:   secret,
		TTL:      24 * time.Hour,
	})
	if err != nil {
		t.Fatalf("NewSessionStore: %v", err)
	}
	limiter := auth.NewRateLimiter(auth.RateLimiterConfig{MaxAttempts: 100, Lockout: 15 * time.Minute})

	cfg := config.NewDefaultConfig()
	cfg.Storage.Path = dir
	cfg.Ingest.Enabled = &enabled
	cfg.Ingest.SampleRate = 1
	cfg.Ingest.Retention.Raw = "7d"
	cfg.Ingest.Retention.Hourly = "30d"
	cfg.Ingest.Retention.Daily = "1825d"

	spool, err := ingest.OpenSpool(ingest.SpoolConfig{
		Dir:             dir + "/ingest",
		SegmentMaxBytes: 1 << 20,
		MaxSpoolBytes:   1 << 20,
	})
	if err != nil {
		t.Fatalf("OpenSpool: %v", err)
	}
	t.Cleanup(func() {
		if err := spool.Close(); err != nil {
			t.Errorf("spool.Close: %v", err)
		}
	})

	srv, err := NewServer(ServerConfig{
		Config:      cfg,
		ConfigDB:    store.Config,
		MetricsDB:   store.Metrics,
		IngestSpool: spool,
		Auth:        authenticator,
		Sessions:    sessions,
		Limiter:     limiter,
		Version:     "test-ingest",
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	cookie, err := sessions.CreateSession(ctx, false)
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	return srv, store, cookie, spool
}

func doIngestAPIRequest(t *testing.T, srv *Server, method, path, body, contentType, cookie, authz string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, "http://localhost:8080"+path, strings.NewReader(body))
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if cookie != "" {
		req.Header.Set("Cookie", cookie)
	}
	if authz != "" {
		req.Header.Set("Authorization", authz)
	}
	rec := httptest.NewRecorder()
	srv.Router().ServeHTTP(rec, req)
	return rec
}

func TestIngestKeysAPI_CreateListRevokeAndSecrecy(t *testing.T) {
	srv, store, cookie, _ := setupIngestAPITestServer(t, true)
	cookieHeader := cookie.Name + "=" + cookie.Value

	// Unauthenticated key routes are rejected.
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodGet, "/api/v1/ingest/keys", ""},
		{http.MethodPost, "/api/v1/ingest/keys", `{"name":"ci"}`},
		{http.MethodDelete, "/api/v1/ingest/keys/AAAAAAAA", ""},
	} {
		rec := doIngestAPIRequest(t, srv, tc.method, tc.path, tc.body, "application/json", "", "")
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s %s status = %d, want 401", tc.method, tc.path, rec.Code)
		}
	}

	rec := doIngestAPIRequest(t, srv, http.MethodPost, "/api/v1/ingest/keys", `{"name":"ci","source":"checkout"}`, "application/json", cookieHeader, "")
	if rec.Code != http.StatusCreated {
		t.Fatalf("create key status = %d, want 201 (body: %s)", rec.Code, rec.Body.String())
	}
	var created createIngestKeyResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	if !strings.HasPrefix(created.Key, ingest.KeyPrefix) {
		t.Fatalf("created key = %q, want tsr_ prefix", created.Key)
	}
	if len(created.ID) != ingest.KeyIDLength || created.Name != "ci" || created.Source != "checkout" {
		t.Fatalf("created metadata = %+v", created.APIKey)
	}
	if created.CreatedAt == 0 {
		t.Fatalf("created_at = 0")
	}

	// Full key must not be stored in config.db, only its hash.
	var storedHash []byte
	var storedName, storedSource string
	if err := store.Config.RO.QueryRowContext(context.Background(),
		`SELECT hash, name, source FROM api_key WHERE id = ?;`, created.ID).
		Scan(&storedHash, &storedName, &storedSource); err != nil {
		t.Fatalf("query api_key: %v", err)
	}
	if len(storedHash) != 32 {
		t.Fatalf("stored hash length = %d, want 32", len(storedHash))
	}
	if bytes.Contains(storedHash, []byte(created.Key)) || strings.Contains(storedName, created.Key) || strings.Contains(storedSource, created.Key) {
		t.Fatalf("full key leaked into config.db")
	}

	rec = doIngestAPIRequest(t, srv, http.MethodGet, "/api/v1/ingest/keys", "", "", cookieHeader, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("list keys status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
	}
	bodyText := rec.Body.String()
	if strings.Contains(bodyText, created.Key) || strings.Contains(bodyText, `"hash"`) {
		t.Fatalf("list response leaked secret/hash: %s", bodyText)
	}
	var listed []ingest.APIKey
	if err := json.Unmarshal(rec.Body.Bytes(), &listed); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	if len(listed) != 1 || listed[0].ID != created.ID || listed[0].Source != "checkout" {
		t.Fatalf("listed keys = %+v", listed)
	}

	rec = doIngestAPIRequest(t, srv, http.MethodDelete, "/api/v1/ingest/keys/"+created.ID, "", "", cookieHeader, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("revoke status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
	}
	var revokedAt int64
	if err := store.Config.RO.QueryRowContext(context.Background(), `SELECT revoked_at FROM api_key WHERE id = ?;`, created.ID).Scan(&revokedAt); err != nil {
		t.Fatalf("query revoked_at: %v", err)
	}
	if revokedAt == 0 {
		t.Fatalf("revoked_at = 0 after revoke")
	}
	rec = doIngestAPIRequest(t, srv, http.MethodDelete, "/api/v1/ingest/keys/AAAAAAAA", "", "", cookieHeader, "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("revoke unknown status = %d, want 404", rec.Code)
	}
	rec = doIngestAPIRequest(t, srv, http.MethodPost, "/api/v1/ingest/keys", `{"name":"  "}`, "application/json", cookieHeader, "")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("blank name status = %d, want 400", rec.Code)
	}
}

func TestIngestAPI_BearerKeyCannotCallSettingsAndCookieCannotIngest(t *testing.T) {
	srv, _, cookie, _ := setupIngestAPITestServer(t, true)
	cookieHeader := cookie.Name + "=" + cookie.Value

	rec := doIngestAPIRequest(t, srv, http.MethodPost, "/api/v1/ingest/keys", `{"name":"ci"}`, "application/json", cookieHeader, "")
	if rec.Code != http.StatusCreated {
		t.Fatalf("create key status = %d (body: %s)", rec.Code, rec.Body.String())
	}
	var created createIngestKeyResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode create: %v", err)
	}

	// An API key is not a session and must not authorize settings routes.
	settingsRec := doIngestAPIRequest(t, srv, http.MethodGet, "/api/v1/settings", "", "", "", "Bearer "+created.Key)
	if settingsRec.Code != http.StatusUnauthorized {
		t.Fatalf("settings with api key status = %d, want 401 (body: %s)", settingsRec.Code, settingsRec.Body.String())
	}

	// A session cookie alone must not authorize ingest.
	body := `[{"source":"checkout","method":"GET","path":"/","status":200,"duration_ms":1}]`
	ingestRec := doIngestAPIRequest(t, srv, http.MethodPost, "/api/v1/ingest/requests", body, "application/json", cookieHeader, "")
	if ingestRec.Code != http.StatusUnauthorized {
		t.Fatalf("ingest with session cookie status = %d, want 401 (body: %s)", ingestRec.Code, ingestRec.Body.String())
	}

	// The API key works for ingest.
	ingestRec = doIngestAPIRequest(t, srv, http.MethodPost, "/api/v1/ingest/requests", body, "application/json", "", "Bearer "+created.Key)
	if ingestRec.Code != http.StatusAccepted {
		t.Fatalf("ingest with api key status = %d, want 202 (body: %s)", ingestRec.Code, ingestRec.Body.String())
	}
}

func TestIngestAPI_DisabledReturns404(t *testing.T) {
	srv, _, _, _ := setupIngestAPITestServer(t, false)
	body := `[{"source":"checkout","method":"GET","path":"/","status":200,"duration_ms":1}]`
	rec := doIngestAPIRequest(t, srv, http.MethodPost, "/api/v1/ingest/requests", body, "application/json", "", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("disabled ingest status = %d, want 404 (body: %s)", rec.Code, rec.Body.String())
	}
}

func TestIngestAPI_HealthIncludesWorkerStats(t *testing.T) {
	srv, store, cookie, spool := setupIngestAPITestServer(t, true)
	worker, err := ingest.NewWorker(context.Background(), ingest.WorkerConfig{
		Spool:      spool,
		MetricsDB:  store.Metrics,
		MaxRawRows: 1000,
		MaxRoutes:  500,
	})
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	srv.ingestWorker = worker
	line := []byte(`{"source":"checkout","method":"GET","path":"/users/1","status":200,"duration_ms":1}`)
	if err := spool.Append([][]byte{line}); err != nil {
		t.Fatalf("spool.Append: %v", err)
	}
	if _, err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}

	cookieHeader := cookie.Name + "=" + cookie.Value
	rec := doIngestAPIRequest(t, srv, http.MethodGet, "/api/v1/system/health", "", "", cookieHeader, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("health status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
	}
	var resp struct {
		Ingest *ingest.WorkerStats `json:"ingest"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode health: %v", err)
	}
	if resp.Ingest == nil {
		t.Fatalf("health response missing ingest stats: %s", rec.Body.String())
	}
	if resp.Ingest.Accepted != 1 || resp.Ingest.RowsWritten != 1 || resp.Ingest.Poison != 0 || resp.Ingest.RejectedFull != 0 || resp.Ingest.LagBytes != 0 {
		t.Fatalf("health ingest stats = %+v", *resp.Ingest)
	}
}
