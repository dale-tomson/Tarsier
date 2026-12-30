package ingest

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dale-tomson/Tarsier/internal/db"
)

func openKeyStoreTest(t *testing.T) (*KeyStore, *db.Store, *time.Time) {
	t.Helper()
	store, err := db.Open(context.Background(), t.TempDir())
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("store.Close: %v", err)
		}
	})
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	ks := NewKeyStore(store.Config, func() time.Time { return now })
	return ks, store, &now
}

func TestKeyStore_FormatAndHashOnlyStorage(t *testing.T) {
	ks, store, _ := openKeyStoreTest(t)
	ctx := context.Background()

	full, meta, err := ks.CreateKey(ctx, "  ci deploy  ", " checkout ")
	if err != nil {
		t.Fatalf("CreateKey: %v", err)
	}
	if meta.Name != "ci deploy" || meta.Source != "checkout" {
		t.Fatalf("metadata = %+v, want trimmed name/source", meta)
	}
	if !strings.HasPrefix(full, KeyPrefix) {
		t.Fatalf("key %q missing prefix", full)
	}
	parts := strings.Split(full, "_")
	if len(parts) != 3 || parts[0] != "tsr" {
		t.Fatalf("key %q parts = %q", full, parts)
	}
	if len(parts[1]) != KeyIDLength || len(parts[2]) != KeySecretLength {
		t.Fatalf("key %q id/secret lengths = %d/%d, want %d/%d", full, len(parts[1]), len(parts[2]), KeyIDLength, KeySecretLength)
	}
	if !isBase62(parts[1]) || !isBase62(parts[2]) {
		t.Fatalf("key %q is not base62", full)
	}
	if meta.ID != parts[1] {
		t.Fatalf("meta.ID = %q, want %q", meta.ID, parts[1])
	}

	// The secret must not appear in any stored column or as plaintext hash bytes.
	var id, name, source string
	var hash []byte
	var createdAt, lastUsedAt, revokedAt int64
	if err := store.Config.RO.QueryRowContext(ctx,
		`SELECT id, name, source, hash, created_at, last_used_at, revoked_at FROM api_key WHERE id = ?;`, meta.ID).
		Scan(&id, &name, &source, &hash, &createdAt, &lastUsedAt, &revokedAt); err != nil {
		t.Fatalf("query api_key: %v", err)
	}
	if id != meta.ID || name != "ci deploy" || source != "checkout" {
		t.Fatalf("stored row = (%q, %q, %q), want metadata", id, name, source)
	}
	if len(hash) != 32 {
		t.Fatalf("hash length = %d, want 32", len(hash))
	}
	if bytes.Contains(hash, []byte(parts[2])) || string(hash) == full || bytes.Contains(hash, []byte(full)) {
		t.Fatalf("stored hash contains plaintext key material")
	}
	for _, col := range []string{id, name, source} {
		if strings.Contains(col, parts[2]) || strings.Contains(col, full) {
			t.Fatalf("stored text column %q leaked key material", col)
		}
	}
	if lastUsedAt != 0 || revokedAt != 0 {
		t.Fatalf("initial last_used_at/revoked_at = %d/%d, want 0/0", lastUsedAt, revokedAt)
	}
	if createdAt == 0 {
		t.Fatalf("created_at = 0")
	}

	// Listing exposes metadata only.
	keys, err := ks.ListKeys(ctx)
	if err != nil {
		t.Fatalf("ListKeys: %v", err)
	}
	if len(keys) != 1 || keys[0] != meta {
		t.Fatalf("ListKeys = %+v, want [%+v]", keys, meta)
	}
}

func TestKeyStore_AuthenticateAndRevoke(t *testing.T) {
	ks, _, _ := openKeyStoreTest(t)
	ctx := context.Background()

	full, meta, err := ks.CreateKey(ctx, "ci", "checkout")
	if err != nil {
		t.Fatalf("CreateKey: %v", err)
	}
	got, err := ks.Authenticate(ctx, full)
	if err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	if got.ID != meta.ID || got.Name != meta.Name || got.Source != meta.Source {
		t.Fatalf("Authenticate = %+v, want %+v", got, meta)
	}

	bad := full[:len(full)-1] + "!"
	if _, err := ks.Authenticate(ctx, bad); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("wrong secret error = %v, want ErrInvalidKey", err)
	}
	if _, err := ks.Authenticate(ctx, "not-a-key"); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("malformed error = %v, want ErrInvalidKey", err)
	}
	// Alter the id while keeping format valid.
	otherID := "AAAAAAAA"
	if otherID == meta.ID {
		otherID = "BBBBBBBB"
	}
	other := KeyPrefix + otherID + "_" + strings.Split(full, "_")[2]
	if _, err := ks.Authenticate(ctx, other); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("unknown id error = %v, want ErrInvalidKey", err)
	}

	if err := ks.RevokeKey(ctx, meta.ID); err != nil {
		t.Fatalf("RevokeKey: %v", err)
	}
	if _, err := ks.Authenticate(ctx, full); !errors.Is(err, ErrKeyRevoked) {
		t.Fatalf("revoked key error = %v, want ErrKeyRevoked", err)
	}
	// Revoking again is idempotent; unknown id is not found.
	if err := ks.RevokeKey(ctx, meta.ID); err != nil {
		t.Fatalf("second RevokeKey: %v", err)
	}
	if err := ks.RevokeKey(ctx, otherID); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("unknown RevokeKey error = %v, want ErrKeyNotFound", err)
	}
}

func TestKeyStore_ActiveCap(t *testing.T) {
	ks, _, _ := openKeyStoreTest(t)
	ctx := context.Background()

	ids := make([]string, 0, MaxActiveKeys)
	for i := 0; i < MaxActiveKeys; i++ {
		_, meta, err := ks.CreateKey(ctx, "key", "")
		if err != nil {
			t.Fatalf("CreateKey %d: %v", i, err)
		}
		ids = append(ids, meta.ID)
	}
	if _, _, err := ks.CreateKey(ctx, "over", ""); !errors.Is(err, ErrKeyLimit) {
		t.Fatalf("CreateKey over cap error = %v, want ErrKeyLimit", err)
	}
	if err := ks.RevokeKey(ctx, ids[0]); err != nil {
		t.Fatalf("RevokeKey: %v", err)
	}
	if _, _, err := ks.CreateKey(ctx, "replacement", ""); err != nil {
		t.Fatalf("CreateKey after revoke: %v", err)
	}
}

func TestKeyStore_LastUsedBufferedAndFlushed(t *testing.T) {
	ks, store, now := openKeyStoreTest(t)
	ctx := context.Background()

	full, meta, err := ks.CreateKey(ctx, "ci", "")
	if err != nil {
		t.Fatalf("CreateKey: %v", err)
	}
	first := now.Unix()
	if _, err := ks.Authenticate(ctx, full); err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	var stored int64
	if err := store.Config.RO.QueryRowContext(ctx, `SELECT last_used_at FROM api_key WHERE id = ?;`, meta.ID).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != 0 {
		t.Fatalf("last_used_at = %d immediately after auth, want 0 (buffered in memory)", stored)
	}

	*now = now.Add(30 * time.Second)
	if _, err := ks.Authenticate(ctx, full); err != nil {
		t.Fatalf("Authenticate 30s later: %v", err)
	}
	if err := store.Config.RO.QueryRowContext(ctx, `SELECT last_used_at FROM api_key WHERE id = ?;`, meta.ID).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != 0 {
		t.Fatalf("last_used_at = %d within one minute, want 0", stored)
	}

	*now = now.Add(31 * time.Second)
	if _, err := ks.Authenticate(ctx, full); err != nil {
		t.Fatalf("Authenticate after minute: %v", err)
	}
	if err := store.Config.RO.QueryRowContext(ctx, `SELECT last_used_at FROM api_key WHERE id = ?;`, meta.ID).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored <= first {
		t.Fatalf("last_used_at = %d after flush, want > %d", stored, first)
	}
}

func TestKeyStore_ValidationErrors(t *testing.T) {
	ks, _, _ := openKeyStoreTest(t)
	ctx := context.Background()
	if _, _, err := ks.CreateKey(ctx, "   ", ""); !errors.Is(err, ErrKeyNameRequired) {
		t.Fatalf("blank name error = %v", err)
	}
	if _, _, err := ks.CreateKey(ctx, strings.Repeat("a", MaxKeyNameBytes+1), ""); !errors.Is(err, ErrKeyNameTooLong) {
		t.Fatalf("long name error = %v", err)
	}
	if _, _, err := ks.CreateKey(ctx, "ok", strings.Repeat("a", MaxSourceBytes+1)); !errors.Is(err, ErrKeySourceTooLong) {
		t.Fatalf("long source error = %v", err)
	}
}
