// Package auth authenticates control-plane requests. P0 uses static API keys;
// the Principal is injected into the request context for tenant scoping.
package auth

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
)

// Principal is the authenticated caller.
type Principal struct {
	TenantID string `json:"tenant_id"`
	UserID   string `json:"user_id"`
	Role     string `json:"role"`
}

// KeyEntry is one static API key and the principal it maps to.
type KeyEntry struct {
	Key      string `json:"key"`
	TenantID string `json:"tenant_id"`
	UserID   string `json:"user_id"`
	Role     string `json:"role"`
}

// Authenticator resolves a request to a Principal.
type Authenticator interface {
	Authenticate(r *http.Request) (Principal, error)
}

// ErrUnauthorized is returned for a missing or invalid key.
var ErrUnauthorized = errors.New("auth: unauthorized")

// Resolver resolves an API key not present in the static configuration (for
// example a personal key stored in PostgreSQL).
type Resolver func(ctx context.Context, key string) (Principal, bool)

// StaticAPIKeys is a fixed set of keys loaded from configuration, optionally
// backed by a dynamic Resolver.
type StaticAPIKeys struct {
	entries  []KeyEntry
	resolver Resolver
}

// SetResolver installs a fallback resolver for personal API keys.
func (a *StaticAPIKeys) SetResolver(r Resolver) {
	a.resolver = r
}

// NewStaticAPIKeys validates and builds an authenticator. Empty entries are
// rejected so a misconfiguration cannot silently disable authentication.
func NewStaticAPIKeys(entries []KeyEntry) (*StaticAPIKeys, error) {
	if len(entries) == 0 {
		return nil, errors.New("auth: at least one API key is required")
	}
	for i, e := range entries {
		if strings.TrimSpace(e.Key) == "" {
			return nil, fmt.Errorf("auth: key %d has an empty key", i)
		}
		if strings.TrimSpace(e.TenantID) == "" || strings.TrimSpace(e.UserID) == "" {
			return nil, fmt.Errorf("auth: key %d needs tenant_id and user_id", i)
		}
	}
	return &StaticAPIKeys{entries: entries}, nil
}

// FromEnv reads CCS_API_KEYS (a JSON array of KeyEntry) or the single-key
// CCS_API_KEY plus CCS_TENANT_ID / CCS_USER_ID / CCS_ROLE.
func FromEnv() (*StaticAPIKeys, error) {
	if raw := strings.TrimSpace(os.Getenv("CCS_API_KEYS")); raw != "" {
		var entries []KeyEntry
		if err := json.Unmarshal([]byte(raw), &entries); err != nil {
			return nil, fmt.Errorf("auth: CCS_API_KEYS is not valid JSON: %w", err)
		}
		return NewStaticAPIKeys(entries)
	}
	key := strings.TrimSpace(os.Getenv("CCS_API_KEY"))
	if key == "" {
		return nil, errors.New("auth: set CCS_API_KEYS (JSON) or CCS_API_KEY")
	}
	return NewStaticAPIKeys([]KeyEntry{{
		Key:      key,
		TenantID: envOr("CCS_TENANT_ID", "tenant_dev"),
		UserID:   envOr("CCS_USER_ID", "user_dev"),
		Role:     envOr("CCS_ROLE", "owner"),
	}})
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

// Authenticate accepts X-API-Key or Authorization: Bearer <key>.
func (a *StaticAPIKeys) Authenticate(r *http.Request) (Principal, error) {
	key := strings.TrimSpace(r.Header.Get("X-API-Key"))
	if key == "" {
		const prefix = "Bearer "
		if h := r.Header.Get("Authorization"); strings.HasPrefix(h, prefix) {
			key = strings.TrimSpace(strings.TrimPrefix(h, prefix))
		}
	}
	if key == "" {
		return Principal{}, ErrUnauthorized
	}

	var match *KeyEntry
	for i := range a.entries {
		if subtle.ConstantTimeCompare([]byte(a.entries[i].Key), []byte(key)) == 1 {
			match = &a.entries[i]
		}
	}
	if match != nil {
		return Principal{TenantID: match.TenantID, UserID: match.UserID, Role: match.Role}, nil
	}
	if a.resolver != nil {
		if p, ok := a.resolver(r.Context(), key); ok {
			return p, nil
		}
	}
	return Principal{}, ErrUnauthorized
}

type principalKey struct{}

func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

func PrincipalFrom(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(Principal)
	return p, ok
}

// Middleware rejects unauthenticated requests and injects the Principal.
func Middleware(a Authenticator) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p, err := a.Authenticate(r)
			if err != nil {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, r.WithContext(WithPrincipal(r.Context(), p)))
		})
	}
}
