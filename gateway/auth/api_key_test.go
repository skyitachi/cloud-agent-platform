package auth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestStaticAPIKeys(t *testing.T) {
	a, err := NewStaticAPIKeys([]KeyEntry{
		{Key: "key-a", TenantID: "t1", UserID: "u1", Role: "owner"},
		{Key: "key-b", TenantID: "t2", UserID: "u2", Role: "viewer"},
	})
	if err != nil {
		t.Fatalf("NewStaticAPIKeys: %v", err)
	}

	for _, tc := range []struct {
		name  string
		key   string
		value string
		want  string
	}{
		{name: "x-api-key", key: "X-API-Key", value: "key-a", want: "t1"},
		{name: "bearer", key: "Authorization", value: "Bearer key-b", want: "t2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			r.Header.Set(tc.key, tc.value)
			p, err := a.Authenticate(r)
			if err != nil {
				t.Fatalf("Authenticate: %v", err)
			}
			if p.TenantID != tc.want {
				t.Fatalf("tenant = %q, want %q", p.TenantID, tc.want)
			}
		})
	}

	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("X-API-Key", "unknown")
	if _, err := a.Authenticate(r); err == nil {
		t.Fatal("unknown key accepted")
	}
}

func TestMiddleware(t *testing.T) {
	a, err := NewStaticAPIKeys([]KeyEntry{{Key: "k", TenantID: "t", UserID: "u", Role: "owner"}})
	if err != nil {
		t.Fatal(err)
	}

	var got Principal
	h := Middleware(a)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, _ = PrincipalFrom(r.Context())
		w.WriteHeader(http.StatusNoContent)
	}))

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing key status = %d, want 401", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-API-Key", "k")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("valid key status = %d, want 204", rec.Code)
	}
	if got.TenantID != "t" || got.UserID != "u" {
		t.Fatalf("principal = %+v", got)
	}
}

func TestFromEnvSingleKey(t *testing.T) {
	t.Setenv("CCS_API_KEY", "dev-key")
	t.Setenv("CCS_TENANT_ID", "tenant_x")
	t.Setenv("CCS_USER_ID", "user_x")
	a, err := FromEnv()
	if err != nil {
		t.Fatalf("FromEnv: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-API-Key", "dev-key")
	p, err := a.Authenticate(req)
	if err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	if p.TenantID != "tenant_x" || p.UserID != "user_x" {
		t.Fatalf("principal = %+v", p)
	}
}

func TestPrincipalContext(t *testing.T) {
	ctx := WithPrincipal(context.Background(), Principal{TenantID: "t", UserID: "u"})
	p, ok := PrincipalFrom(ctx)
	if !ok || p.TenantID != "t" {
		t.Fatalf("principal = %+v, ok=%v", p, ok)
	}
}

func TestResolverFallback(t *testing.T) {
	a, err := NewStaticAPIKeys([]KeyEntry{{Key: "static", TenantID: "t", UserID: "u", Role: "owner"}})
	if err != nil {
		t.Fatal(err)
	}
	a.SetResolver(func(_ context.Context, key string) (Principal, bool) {
		if key == "personal" {
			return Principal{TenantID: "t2", UserID: "u2", Role: "member"}, true
		}
		return Principal{}, false
	})
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("X-API-Key", "personal")
	p, err := a.Authenticate(r)
	if err != nil || p.UserID != "u2" || p.Role != "member" {
		t.Fatalf("personal key = %+v, %v", p, err)
	}
	r.Header.Set("X-API-Key", "nope")
	if _, err := a.Authenticate(r); err == nil {
		t.Fatal("unknown key accepted")
	}
}
