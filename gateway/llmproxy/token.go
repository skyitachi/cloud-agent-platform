// Package llmproxy implements the control-plane LLM egress proxy and its
// short-lived per-turn tokens. The sandbox never sees the real provider key.
package llmproxy

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"time"
)

var (
	ErrInvalidToken = errors.New("llmproxy: invalid token")
	ErrExpiredToken = errors.New("llmproxy: expired token")
)

// Token scopes prevent an LLM proxy token from being replayed against the
// workspace sync endpoints (and vice versa).
const (
	ScopeLLM       = "llm"
	ScopeWorkspace = "workspace"
	ScopeEffects   = "effects"
)

// Claims are bound to one turn and one capability scope.
type Claims struct {
	TenantID  string `json:"tenant_id"`
	SessionID string `json:"session_id"`
	TurnID    string `json:"turn_id"`
	Scope     string `json:"scope,omitempty"`
	ExpiresAt int64  `json:"exp"`
}

// Issuer signs and validates per-turn bearer tokens.
type Issuer struct {
	secret []byte
}

// NewIssuer uses the supplied secret, or generates an in-process secret when
// empty. Multi-replica deployments must set CCS_LLM_TOKEN_SECRET so every
// replica validates the same tokens.
func NewIssuer(secret []byte) *Issuer {
	if len(secret) == 0 {
		secret = make([]byte, 32)
		if _, err := rand.Read(secret); err != nil {
			panic("llmproxy: cannot generate token secret: " + err.Error())
		}
	}
	return &Issuer{secret: secret}
}

func NewIssuerFromEnv() *Issuer {
	if s := strings.TrimSpace(os.Getenv("CCS_LLM_TOKEN_SECRET")); s != "" {
		return NewIssuer([]byte(s))
	}
	return NewIssuer(nil)
}

func (i *Issuer) Issue(c Claims, ttl time.Duration) (string, error) {
	if ttl == 0 {
		ttl = 15 * time.Minute
	}
	c.ExpiresAt = time.Now().Add(ttl).Unix()
	payload, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	body := base64.RawURLEncoding.EncodeToString(payload)
	mac := hmac.New(sha256.New, i.secret)
	_, _ = mac.Write([]byte(body))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return body + "." + sig, nil
}

func (i *Issuer) Validate(token string) (Claims, error) {
	var c Claims
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return c, ErrInvalidToken
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return c, ErrInvalidToken
	}
	mac := hmac.New(sha256.New, i.secret)
	_, _ = mac.Write([]byte(parts[0]))
	if !hmac.Equal(sig, mac.Sum(nil)) {
		return c, ErrInvalidToken
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return c, ErrInvalidToken
	}
	if err := json.Unmarshal(payload, &c); err != nil {
		return c, ErrInvalidToken
	}
	if time.Now().Unix() > c.ExpiresAt {
		return c, ErrExpiredToken
	}
	return c, nil
}
