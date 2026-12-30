package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/auth"
	"github.com/dale-tomson/Tarsier/internal/db"
)

type handlerTestEnv struct {
	handler *Handler
	spool   *Spool
	keys    *KeyStore
	store   *db.Store
	enabled *bool
	now     time.Time
}

func newHandlerTestEnv(t *testing.T, spoolCfg SpoolConfig) *handlerTestEnv {
	t.Helper()
	ctx := context.Background()
	store, err := db.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("store.Close: %v", err)
		}
	})
	if spoolCfg.Dir == "" {
		spoolCfg.Dir = t.TempDir()
	}
	if spoolCfg.SegmentMaxBytes == 0 {
		spoolCfg.SegmentMaxBytes = 1 << 20
	}
	if spoolCfg.MaxSpoolBytes == 0 {
		spoolCfg.MaxSpoolBytes = 1 << 20
	}
	spool, err := OpenSpool(spoolCfg)
	if err != nil {
		t.Fatalf("OpenSpool: %v", err)
	}
	t.Cleanup(func() {
		if err := spool.Close(); err != nil {
			t.Errorf("spool.Close: %v", err)
		}
	})

	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	enabled := true
	ks := NewKeyStore(store.Config, func() time.Time { return now })
	h := &Handler{
		Spool:          spool,
		Keys:           ks,
		Limiter:        auth.NewRateLimiter(auth.RateLimiterConfig{MaxAttempts: 100, Clock: func() time.Time { return now }}),
		Enabled:        func() bool { return enabled },
		SampleRate:     func() float64 { return 1 },
		RawRetention:   func() time.Duration { return 7 * 24 * time.Hour },
		Now:            func() time.Time { return now },
		TrustedProxies: nil,
	}
	return &handlerTestEnv{handler: h, spool: spool, keys: ks, store: store, enabled: &enabled, now: now}
}

func (e *handlerTestEnv) createKey(t *testing.T, source string) string {
	t.Helper()
	full, _, err := e.keys.CreateKey(context.Background(), "ci", source)
	if err != nil {
		t.Fatalf("CreateKey: %v", err)
	}
	return full
}

func validRecordJSON(source string) string {
	return fmt.Sprintf(`{"ts":%d,"source":%q,"method":"get","path":"/users/123?x=1","status":200,"duration_ms":12,"ip":"2001:0db8::1","user_agent":"curl/8.4.0"}`,
		time.Date(2026, 12, 30, 11, 59, 0, 0, time.UTC).Unix(), source)
}

func (e *handlerTestEnv) request(t *testing.T, method, contentType, authz, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, "/api/v1/ingest/requests", strings.NewReader(body))
	req.RemoteAddr = "198.51.100.10:1234"
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if authz != "" {
		req.Header.Set("Authorization", authz)
	}
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	return rec
}

func TestHandler_DisabledReturns404(t *testing.T) {
	env := newHandlerTestEnv(t, SpoolConfig{})
	*env.enabled = false
	rec := env.request(t, http.MethodPost, "application/json", "", "[]")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 (body: %s)", rec.Code, rec.Body.String())
	}
}

func TestHandler_AuthOnlyBearerAndRateLimit(t *testing.T) {
	env := newHandlerTestEnv(t, SpoolConfig{})
	env.handler.Limiter = auth.NewRateLimiter(auth.RateLimiterConfig{
		MaxAttempts: 2,
		Lockout:     15 * time.Minute,
		Clock:       func() time.Time { return env.now },
	})
	key := env.createKey(t, "")
	body := "[" + validRecordJSON("checkout") + "]"

	// Session cookie alone cannot authenticate ingest.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/requests", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Cookie", auth.SessionCookieName+"=fake")
	req.RemoteAddr = "198.51.100.20:1234"
	rec := httptest.NewRecorder()
	env.handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("cookie-only status = %d, want 401 (body: %s)", rec.Code, rec.Body.String())
	}

	rec = env.request(t, http.MethodPost, "application/json", "Bearer not-a-key", body)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("bad key status = %d, want 401", rec.Code)
	}
	// Second failure locks this IP out; even a valid key is then rate limited.
	rec = env.request(t, http.MethodPost, "application/json", "Bearer tsr_bad", body)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("second bad key status = %d, want 401", rec.Code)
	}
	rec = env.request(t, http.MethodPost, "application/json", "Bearer "+key, body)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("locked status = %d, want 429 (body: %s)", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatalf("429 response missing Retry-After")
	}
}

func TestHandler_ValidationMatrix(t *testing.T) {
	env := newHandlerTestEnv(t, SpoolConfig{})
	key := env.createKey(t, "")
	authz := "Bearer " + key

	t.Run("bad-array-json", func(t *testing.T) {
		rec := env.request(t, http.MethodPost, "application/json", authz, "[{")
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400 (body: %s)", rec.Code, rec.Body.String())
		}
	})

	t.Run("bad-status-record-rejected", func(t *testing.T) {
		body := `[{"source":"checkout","method":"GET","path":"/","status":999,"duration_ms":1}]`
		rec := env.request(t, http.MethodPost, "application/json", authz, body)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202 (body: %s)", rec.Code, rec.Body.String())
		}
		var resp IngestResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if resp.Accepted != 0 || resp.Rejected != 1 || len(resp.Errors) != 1 {
			t.Fatalf("response = %+v, want 0 accepted / 1 rejected / 1 error", resp)
		}
	})

	t.Run("ndjson-mixed-bad-line", func(t *testing.T) {
		body := validRecordJSON("checkout") + "\nnot json\n" + validRecordJSON("checkout") + "\n"
		rec := env.request(t, http.MethodPost, "application/x-ndjson", authz, body)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202 (body: %s)", rec.Code, rec.Body.String())
		}
		var resp IngestResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if resp.Accepted != 2 || resp.Rejected != 1 || len(resp.Errors) != 1 {
			t.Fatalf("response = %+v, want 2 accepted / 1 rejected", resp)
		}
	})

	t.Run("unsupported-media-type", func(t *testing.T) {
		rec := env.request(t, http.MethodPost, "text/plain", authz, "[]")
		if rec.Code != http.StatusUnsupportedMediaType {
			t.Fatalf("status = %d, want 415", rec.Code)
		}
	})

	t.Run("oversize-body", func(t *testing.T) {
		body := `["` + strings.Repeat("a", MaxIngestBodyBytes+100) + `"]`
		rec := env.request(t, http.MethodPost, "application/json", authz, body)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want 413 (body: %s)", rec.Code, rec.Body.String())
		}
	})

	t.Run("too-many-records", func(t *testing.T) {
		records := make([]string, MaxIngestRecords+1)
		for i := range records {
			records[i] = validRecordJSON("checkout")
		}
		body := "[" + strings.Join(records, ",") + "]"
		rec := env.request(t, http.MethodPost, "application/json", authz, body)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want 413 (body: %s)", rec.Code, rec.Body.String())
		}
	})

	t.Run("sampled-out", func(t *testing.T) {
		env.handler.SampleRate = func() float64 { return 0 }
		defer func() { env.handler.SampleRate = func() float64 { return 1 } }()
		body := "[" + validRecordJSON("checkout") + "]"
		rec := env.request(t, http.MethodPost, "application/json", authz, body)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202", rec.Code)
		}
		var resp IngestResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if resp.Accepted != 0 || resp.SampledOut != 1 || resp.Rejected != 0 {
			t.Fatalf("response = %+v, want sampled_out=1", resp)
		}
	})
}

func TestHandler_SpoolFullReturns503RetryAfter(t *testing.T) {
	// MaxSpoolBytes=1 forces any real record line over the cap.
	env := newHandlerTestEnv(t, SpoolConfig{
		Dir:             t.TempDir(),
		SegmentMaxBytes: 1,
		MaxSpoolBytes:   1,
	})
	key := env.createKey(t, "")
	body := "[" + validRecordJSON("checkout") + "]"
	rec := env.request(t, http.MethodPost, "application/json", "Bearer "+key, body)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 (body: %s)", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Retry-After"); got != "5" {
		t.Fatalf("Retry-After = %q, want 5", got)
	}
}

func TestHandler_BoundSourceAndStoredRecord(t *testing.T) {
	env := newHandlerTestEnv(t, SpoolConfig{})
	key := env.createKey(t, "checkout")

	rec := env.request(t, http.MethodPost, "application/json", "Bearer "+key, "["+validRecordJSON("billing")+"]")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("mismatched source status = %d, want 403 (body: %s)", rec.Code, rec.Body.String())
	}

	rec = env.request(t, http.MethodPost, "application/json", "Bearer "+key, "["+validRecordJSON("checkout")+"]")
	if rec.Code != http.StatusAccepted {
		t.Fatalf("matching source status = %d, want 202 (body: %s)", rec.Code, rec.Body.String())
	}
	var resp IngestResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if resp.Accepted != 1 || resp.Rejected != 0 {
		t.Fatalf("response = %+v, want accepted=1", resp)
	}

	lines := readSegmentLines(t, env.spool, 1, 0)
	if len(lines) != 1 {
		t.Fatalf("spool lines = %d, want 1", len(lines))
	}
	var stored Record
	if err := json.Unmarshal([]byte(lines[0]), &stored); err != nil {
		t.Fatalf("decode spooled record: %v", err)
	}
	if stored.Source != "checkout" || stored.Method != "GET" || stored.Path != "/users/123" {
		t.Fatalf("normalized record = %+v", stored)
	}
	if stored.IP != "2001:db8::1" {
		t.Fatalf("canonical ip = %q, want 2001:db8::1", stored.IP)
	}

	// Revoked keys are rejected.
	id := strings.Split(key, "_")[1]
	if err := env.keys.RevokeKey(context.Background(), id); err != nil {
		t.Fatalf("RevokeKey: %v", err)
	}
	rec = env.request(t, http.MethodPost, "application/json", "Bearer "+key, "["+validRecordJSON("checkout")+"]")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("revoked key status = %d, want 401 (body: %s)", rec.Code, rec.Body.String())
	}
}
