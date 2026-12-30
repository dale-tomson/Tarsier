package ingest

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/dale-tomson/Tarsier/internal/db"
)

const (
	// KeyPrefix starts every ingest API key.
	KeyPrefix = "tsr_"
	// KeyIDLength is the number of base62 characters in the public key id.
	KeyIDLength = 8
	// KeySecretLength is the number of base62 characters in the secret part.
	KeySecretLength = 32
	// MaxActiveKeys is the maximum number of non-revoked keys.
	MaxActiveKeys = 50
	// MaxKeyNameBytes bounds the stored key label.
	MaxKeyNameBytes = 128

	keyLastUsedFlushInterval = time.Minute
	base62Alphabet           = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
)

var (
	// ErrInvalidKey indicates a malformed or mismatched API key.
	ErrInvalidKey = errors.New("ingest: invalid api key")
	// ErrKeyRevoked indicates a valid key that has been revoked.
	ErrKeyRevoked = errors.New("ingest: api key revoked")
	// ErrKeyLimit indicates the active-key cap has been reached.
	ErrKeyLimit = errors.New("ingest: active api key limit reached")
	// ErrKeyNotFound indicates no key exists for the requested id.
	ErrKeyNotFound = errors.New("ingest: api key not found")
	// ErrKeyNameRequired indicates an empty key name.
	ErrKeyNameRequired = errors.New("ingest: api key name is required")
	// ErrKeyNameTooLong indicates a key name above MaxKeyNameBytes.
	ErrKeyNameTooLong = errors.New("ingest: api key name too long")
	// ErrKeySourceTooLong indicates a source binding above MaxSourceBytes.
	ErrKeySourceTooLong = errors.New("ingest: api key source too long")
	// ErrKeyStoreUnavailable indicates config.db is not configured.
	ErrKeyStoreUnavailable = errors.New("ingest: key store unavailable")
)

// APIKey is the public metadata for an ingest API key. Secrets and hashes are never included.
type APIKey struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	Source     string `json:"source"`
	CreatedAt  int64  `json:"created_at"`
	LastUsedAt int64  `json:"last_used_at"`
	RevokedAt  int64  `json:"revoked_at"`
}

// KeyStore persists hashed ingest API keys in config.db.
type KeyStore struct {
	db    *db.Handle
	clock func() time.Time

	mu        sync.Mutex
	lastUsed  map[string]int64
	lastFlush time.Time
}

// NewKeyStore creates a key store backed by config.db.
func NewKeyStore(configDB *db.Handle, clock func() time.Time) *KeyStore {
	if clock == nil {
		clock = time.Now
	}
	return &KeyStore{
		db:        configDB,
		clock:     clock,
		lastUsed:  make(map[string]int64),
		lastFlush: clock(),
	}
}

// CreateKey generates a new API key and stores only its SHA-256 hash.
// The returned full key is shown once and is never recoverable from the database.
func (s *KeyStore) CreateKey(ctx context.Context, name, source string) (string, APIKey, error) {
	if s == nil || s.db == nil {
		return "", APIKey{}, ErrKeyStoreUnavailable
	}
	name = strings.TrimSpace(name)
	source = strings.TrimSpace(source)
	if name == "" {
		return "", APIKey{}, ErrKeyNameRequired
	}
	if len(name) > MaxKeyNameBytes {
		return "", APIKey{}, ErrKeyNameTooLong
	}
	if len(source) > MaxSourceBytes {
		return "", APIKey{}, ErrKeySourceTooLong
	}

	id, err := randomBase62(KeyIDLength)
	if err != nil {
		return "", APIKey{}, fmt.Errorf("generate api key id: %w", err)
	}
	secret, err := randomBase62(KeySecretLength)
	if err != nil {
		return "", APIKey{}, fmt.Errorf("generate api key secret: %w", err)
	}
	fullKey := KeyPrefix + id + "_" + secret
	hash := sha256.Sum256([]byte(fullKey))
	now := s.clock().Unix()

	key := APIKey{
		ID:        id,
		Name:      name,
		Source:    source,
		CreatedAt: now,
	}
	err = s.db.ExecWrite(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var active int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM api_key WHERE revoked_at = 0;`).Scan(&active); err != nil {
			return fmt.Errorf("count active api keys: %w", err)
		}
		if active >= MaxActiveKeys {
			return ErrKeyLimit
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO api_key (id, name, hash, source, created_at, last_used_at, revoked_at)
			 VALUES (?, ?, ?, ?, ?, 0, 0);`,
			id, name, hash[:], source, now); err != nil {
			return fmt.Errorf("insert api key: %w", err)
		}
		return nil
	})
	if err != nil {
		return "", APIKey{}, err
	}
	return fullKey, key, nil
}

// Authenticate validates a full API key and records its last use in memory.
func (s *KeyStore) Authenticate(ctx context.Context, fullKey string) (APIKey, error) {
	id, ok := keyID(fullKey)
	if !ok {
		return APIKey{}, ErrInvalidKey
	}
	if s == nil || s.db == nil || s.db.RO == nil {
		return APIKey{}, ErrKeyStoreUnavailable
	}

	var key APIKey
	var storedHash []byte
	var revokedAt int64
	err := s.db.RO.QueryRowContext(ctx,
		`SELECT id, name, source, created_at, last_used_at, revoked_at, hash
		 FROM api_key WHERE id = ?;`, id).
		Scan(&key.ID, &key.Name, &key.Source, &key.CreatedAt, &key.LastUsedAt, &revokedAt, &storedHash)
	if errors.Is(err, sql.ErrNoRows) {
		return APIKey{}, ErrInvalidKey
	}
	if err != nil {
		return APIKey{}, fmt.Errorf("lookup api key: %w", err)
	}

	sum := sha256.Sum256([]byte(fullKey))
	if subtle.ConstantTimeCompare(storedHash, sum[:]) != 1 {
		return APIKey{}, ErrInvalidKey
	}
	if revokedAt != 0 {
		return APIKey{}, ErrKeyRevoked
	}
	key.RevokedAt = revokedAt

	now := s.clock()
	s.recordLastUsed(key.ID, now.Unix())
	if err := s.maybeFlushLastUsed(ctx, now); err != nil {
		// Authentication remains valid; usage timestamps are best-effort.
		_ = err
	}
	return key, nil
}

// ListKeys returns all key metadata without secrets or hashes.
func (s *KeyStore) ListKeys(ctx context.Context) ([]APIKey, error) {
	if s == nil || s.db == nil || s.db.RO == nil {
		return nil, ErrKeyStoreUnavailable
	}
	rows, err := s.db.RO.QueryContext(ctx,
		`SELECT id, name, source, created_at, last_used_at, revoked_at
		 FROM api_key ORDER BY created_at DESC, id ASC;`)
	if err != nil {
		return nil, fmt.Errorf("list api keys: %w", err)
	}
	defer rows.Close()

	s.mu.Lock()
	pending := make(map[string]int64, len(s.lastUsed))
	for id, ts := range s.lastUsed {
		pending[id] = ts
	}
	s.mu.Unlock()

	keys := make([]APIKey, 0)
	for rows.Next() {
		var key APIKey
		if err := rows.Scan(&key.ID, &key.Name, &key.Source, &key.CreatedAt, &key.LastUsedAt, &key.RevokedAt); err != nil {
			return nil, fmt.Errorf("scan api key: %w", err)
		}
		if ts := pending[key.ID]; ts > key.LastUsedAt {
			key.LastUsedAt = ts
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate api keys: %w", err)
	}
	return keys, nil
}

// RevokeKey marks a key revoked. Revoking an already revoked key is a no-op.
func (s *KeyStore) RevokeKey(ctx context.Context, id string) error {
	if s == nil || s.db == nil {
		return ErrKeyStoreUnavailable
	}
	now := s.clock().Unix()
	return s.db.ExecWrite(ctx, func(ctx context.Context, tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx,
			`UPDATE api_key SET revoked_at = ? WHERE id = ? AND revoked_at = 0;`, now, id)
		if err != nil {
			return fmt.Errorf("revoke api key: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("revoke api key rows: %w", err)
		}
		if n > 0 {
			return nil
		}
		var exists int
		err = tx.QueryRowContext(ctx, `SELECT 1 FROM api_key WHERE id = ?;`, id).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrKeyNotFound
		}
		if err != nil {
			return fmt.Errorf("lookup api key for revoke: %w", err)
		}
		return nil
	})
}

// FlushLastUsed writes buffered last_used_at timestamps to config.db.
func (s *KeyStore) FlushLastUsed(ctx context.Context) error {
	if s == nil || s.db == nil {
		return ErrKeyStoreUnavailable
	}
	s.mu.Lock()
	now := s.clock()
	if len(s.lastUsed) == 0 {
		s.lastFlush = now
		s.mu.Unlock()
		return nil
	}
	batch := s.lastUsed
	s.lastUsed = make(map[string]int64)
	s.lastFlush = now
	s.mu.Unlock()

	err := s.db.ExecWrite(ctx, func(ctx context.Context, tx *sql.Tx) error {
		for id, ts := range batch {
			if _, err := tx.ExecContext(ctx,
				`UPDATE api_key SET last_used_at = ? WHERE id = ? AND last_used_at < ?;`,
				ts, id, ts); err != nil {
				return fmt.Errorf("update last_used_at: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		s.mu.Lock()
		for id, ts := range batch {
			if ts > s.lastUsed[id] {
				s.lastUsed[id] = ts
			}
		}
		s.mu.Unlock()
		return fmt.Errorf("flush api key last_used_at: %w", err)
	}
	return nil
}

func (s *KeyStore) recordLastUsed(id string, ts int64) {
	s.mu.Lock()
	if ts > s.lastUsed[id] {
		s.lastUsed[id] = ts
	}
	s.mu.Unlock()
}

func (s *KeyStore) maybeFlushLastUsed(ctx context.Context, now time.Time) error {
	s.mu.Lock()
	due := now.Sub(s.lastFlush) >= keyLastUsedFlushInterval && len(s.lastUsed) > 0
	s.mu.Unlock()
	if !due {
		return nil
	}
	return s.FlushLastUsed(ctx)
}

func keyID(fullKey string) (string, bool) {
	if !strings.HasPrefix(fullKey, KeyPrefix) {
		return "", false
	}
	rest := fullKey[len(KeyPrefix):]
	if len(rest) != KeyIDLength+1+KeySecretLength || rest[KeyIDLength] != '_' {
		return "", false
	}
	id := rest[:KeyIDLength]
	secret := rest[KeyIDLength+1:]
	if !isBase62(id) || !isBase62(secret) {
		return "", false
	}
	return id, true
}

func isBase62(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') {
			continue
		}
		return false
	}
	return len(s) > 0
}

func randomBase62(n int) (string, error) {
	const maxByte = byte(256 - 256%len(base62Alphabet))
	out := make([]byte, n)
	buf := make([]byte, n)
	for i := 0; i < n; {
		if _, err := io.ReadFull(rand.Reader, buf); err != nil {
			return "", err
		}
		for _, b := range buf {
			if b >= maxByte {
				continue
			}
			out[i] = base62Alphabet[int(b)%len(base62Alphabet)]
			i++
			if i == n {
				break
			}
		}
	}
	return string(out), nil
}
