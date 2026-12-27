// Package managed implements the multi-tenant Constellation Managed Headscale
// control plane (server, hashed token store, and HTTP client).
//
// The Headscale admin API key stays strictly on the server. Each customer
// receives a scoped Bearer token bound to a single Headscale tenant (user) and
// can only mint short-lived single-use pre-auth keys and clean up nodes inside
// that tenant.
package managed

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"
)

// TokenPrefix identifies Constellation managed tenant tokens.
const TokenPrefix = "cst_"

// TenantRecord is the persisted metadata for a managed tenant token.
// Only the SHA-256 hash of the token is stored on disk.
type TenantRecord struct {
	Tenant      string    `json:"tenant"`
	UserID      string    `json:"userId"`
	Email       string    `json:"email,omitempty"`
	TokenHash   string    `json:"tokenHash"`
	TokenPrefix string    `json:"tokenPrefix"`
	CreatedAt   time.Time `json:"createdAt"`
}

// TenantSummary is the non-secret view returned by admin list endpoints.
type TenantSummary struct {
	Tenant      string    `json:"tenant"`
	UserID      string    `json:"userId"`
	Email       string    `json:"email,omitempty"`
	TokenPrefix string    `json:"tokenPrefix"`
	CreatedAt   time.Time `json:"createdAt"`
}

// Store persists hashed tenant tokens atomically in a JSON file (or in memory when path is "").
type Store struct {
	mu      sync.RWMutex
	path    string
	records []TenantRecord
}

type storeFile struct {
	Tenants []TenantRecord `json:"tenants"`
}

// OpenStore loads existing tenant records from path (creating parent directories
// on save). If path is empty, the store operates purely in memory (useful in tests).
func OpenStore(path string) (*Store, error) {
	s := &Store{path: path}
	if path == "" {
		return s, nil
	}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read tenant store %s: %w", path, err)
	}
	if len(raw) == 0 {
		return s, nil
	}
	var f storeFile
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, fmt.Errorf("parse tenant store %s: %w", path, err)
	}
	s.records = f.Tenants
	return s, nil
}

// Issue creates a new random scoped token for (tenant, userID, optional email),
// stores its SHA-256 hash, and returns the plaintext token once alongside the saved record.
func (s *Store) Issue(tenant, userID, email string) (plaintext string, rec TenantRecord, err error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", TenantRecord{}, fmt.Errorf("generate token: %w", err)
	}
	plaintext = TokenPrefix + base64.RawURLEncoding.EncodeToString(raw)
	rec = TenantRecord{
		Tenant:      tenant,
		UserID:      userID,
		Email:       email,
		TokenHash:   hashToken(plaintext),
		TokenPrefix: plaintext[:min(len(plaintext), 12)],
		CreatedAt:   time.Now().UTC(),
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, rec)
	if err := s.saveLocked(); err != nil {
		s.records = s.records[:len(s.records)-1]
		return "", TenantRecord{}, err
	}
	return plaintext, rec, nil
}

// HasTenant reports whether any active token already exists for tenant.
func (s *Store) HasTenant(tenant string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, r := range s.records {
		if r.Tenant == tenant {
			return true
		}
	}
	return false
}

// Lookup verifies a customer Bearer token in constant time and returns its tenant record.
func (s *Store) Lookup(plaintext string) (TenantRecord, bool) {
	if plaintext == "" {
		return TenantRecord{}, false
	}
	want := []byte(hashToken(plaintext))
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, r := range s.records {
		if subtle.ConstantTimeCompare([]byte(r.TokenHash), want) == 1 {
			return r, true
		}
	}
	return TenantRecord{}, false
}

// List returns non-secret summaries of all active tenant tokens sorted by tenant name.
func (s *Store) List() []TenantSummary {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]TenantSummary, 0, len(s.records))
	for _, r := range s.records {
		out = append(out, TenantSummary{
			Tenant:      r.Tenant,
			UserID:      r.UserID,
			Email:       r.Email,
			TokenPrefix: r.TokenPrefix,
			CreatedAt:   r.CreatedAt,
		})
	}
	slices.SortFunc(out, func(a, b TenantSummary) int {
		if a.Tenant != b.Tenant {
			if a.Tenant < b.Tenant {
				return -1
			}
			return 1
		}
		return a.CreatedAt.Compare(b.CreatedAt)
	})
	return out
}

// RevokeTenant removes all tokens belonging to tenant and returns how many were revoked.
func (s *Store) RevokeTenant(tenant string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	kept := make([]TenantRecord, 0, len(s.records))
	removed := 0
	for _, r := range s.records {
		if r.Tenant == tenant {
			removed++
			continue
		}
		kept = append(kept, r)
	}
	if removed == 0 {
		return 0, nil
	}
	prev := s.records
	s.records = kept
	if err := s.saveLocked(); err != nil {
		s.records = prev
		return 0, err
	}
	return removed, nil
}

func (s *Store) saveLocked() error {
	if s.path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		return fmt.Errorf("create tenant store dir: %w", err)
	}
	data, err := json.MarshalIndent(storeFile{Tenants: s.records}, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return fmt.Errorf("write tenant store: %w", err)
	}
	if err := os.Rename(tmp, s.path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("commit tenant store: %w", err)
	}
	return nil
}

func hashToken(plaintext string) string {
	sum := sha256.Sum256([]byte(plaintext))
	return hex.EncodeToString(sum[:])
}
