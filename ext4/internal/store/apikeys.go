package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// CreateAPIKey makes a random key, stores only its hash, and returns the key
// once. If the caller loses it, a new one must be created.
//
// Why SHA-256 is fine here (but not for passwords): the key is 32 random
// bytes from crypto/rand, so there are 2^256 possibilities. No amount of fast
// guessing can find it. Passwords are short and human-chosen, so they need a
// deliberately slow hash (bcrypt, argon2) instead.
func (s *Store) CreateAPIKey(ctx context.Context, name string) (string, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil { // crypto/rand, never math/rand for secrets
		return "", fmt.Errorf("generate api key: %w", err)
	}
	key := "dk_" + base64.RawURLEncoding.EncodeToString(raw)
	sum := sha256.Sum256([]byte(key))
	if _, err := s.pool.Exec(ctx,
		`INSERT INTO api_keys (name, key_hash) VALUES ($1, $2)`, name, sum[:]); err != nil {
		return "", fmt.Errorf("insert api key: %w", err)
	}
	return key, nil
}

// APIKeyIDByHash finds the key whose SHA-256 hash matches. The lookup is an
// exact match on a UNIQUE (indexed) column, so it is fast and leaks no timing
// information about how "close" a wrong key was.
func (s *Store) APIKeyIDByHash(ctx context.Context, hash []byte) (string, error) {
	var id string
	err := s.pool.QueryRow(ctx,
		`SELECT id::text FROM api_keys WHERE key_hash = $1`, hash).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("look up api key: %w", err)
	}
	return id, nil
}
