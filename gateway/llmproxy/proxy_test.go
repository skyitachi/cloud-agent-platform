package llmproxy

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestIssuer(t *testing.T) {
	issuer := NewIssuer([]byte("test-secret"))
	token, err := issuer.Issue(Claims{TenantID: "t1", SessionID: "s1", TurnID: "turn1", Scope: ScopeLLM}, time.Minute)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	claims, err := issuer.Validate(token)
	if err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if claims.TenantID != "t1" || claims.TurnID != "turn1" {
		t.Fatalf("claims = %+v", claims)
	}

	if _, err := issuer.Validate(token + "x"); err != ErrInvalidToken {
		t.Fatalf("tampered token = %v, want ErrInvalidToken", err)
	}

	expired, err := issuer.Issue(Claims{TenantID: "t1", Scope: ScopeLLM}, -time.Second)
	if err != nil {
		t.Fatalf("Issue expired: %v", err)
	}
	if _, err := issuer.Validate(expired); err != ErrExpiredToken {
		t.Fatalf("expired token = %v, want ErrExpiredToken", err)
	}
}

func TestProxyBearerAuth(t *testing.T) {
	var gotAuth string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer upstream.Close()

	issuer := NewIssuer([]byte("test-secret"))
	proxy := httptest.NewServer(NewProxyAuth(issuer, upstream.URL, "bearer", "real-token"))
	defer proxy.Close()

	token, err := issuer.Issue(Claims{TenantID: "t1", SessionID: "s1", TurnID: "turn1", Scope: ScopeLLM}, time.Minute)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	req, _ := http.NewRequest(http.MethodPost, proxy.URL+"/v1/messages", strings.NewReader(`{}`))
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if gotAuth != "Bearer real-token" {
		t.Fatalf("upstream auth = %q, want Bearer real-token", gotAuth)
	}
}

func TestProxyInjectsControlPlaneKey(t *testing.T) {
	var gotPath, gotKey, gotAuth string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotKey = r.Header.Get("x-api-key")
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer upstream.Close()

	issuer := NewIssuer([]byte("test-secret"))
	proxy := httptest.NewServer(NewProxy(issuer, upstream.URL, "real-key"))
	defer proxy.Close()

	token, err := issuer.Issue(Claims{TenantID: "t1", SessionID: "s1", TurnID: "turn1", Scope: ScopeLLM}, time.Minute)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}

	req, _ := http.NewRequest(http.MethodPost, proxy.URL+"/v1/messages", strings.NewReader(`{"model":"x"}`))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if gotPath != "/v1/messages" {
		t.Fatalf("upstream path = %q", gotPath)
	}
	if gotKey != "real-key" {
		t.Fatalf("upstream key = %q, want real-key", gotKey)
	}
	if gotAuth != "" {
		t.Fatalf("sandbox token leaked upstream as Authorization=%q", gotAuth)
	}

	// Missing/invalid token is rejected before upstream.
	req, _ = http.NewRequest(http.MethodPost, proxy.URL+"/v1/messages", strings.NewReader(`{}`))
	resp2, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do invalid: %v", err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusUnauthorized {
		t.Fatalf("invalid token status = %d, want 401", resp2.StatusCode)
	}

	// Paths outside the LLM API are not proxied.
	req, _ = http.NewRequest(http.MethodGet, proxy.URL+"/v1/sessions", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp3, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do path: %v", err)
	}
	resp3.Body.Close()
	if resp3.StatusCode != http.StatusNotFound {
		t.Fatalf("disallowed path status = %d, want 404", resp3.StatusCode)
	}
}

func TestProxyRejectsWorkspaceScopedToken(t *testing.T) {
	issuer := NewIssuer([]byte("test-secret"))
	proxy := httptest.NewServer(NewProxy(issuer, "http://127.0.0.1:1", "real-key"))
	defer proxy.Close()
	token, _ := issuer.Issue(Claims{TenantID: "t1", SessionID: "s1", TurnID: "turn1", Scope: ScopeWorkspace}, time.Minute)
	req, _ := http.NewRequest(http.MethodPost, proxy.URL+"/v1/messages", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("workspace token on LLM proxy = %d, want 401", resp.StatusCode)
	}
}
