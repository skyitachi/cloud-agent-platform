package workspace

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gateway/contracts"
	"gateway/llmproxy"
	"gateway/store"
)

func TestInternalHandlerSync(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemory()
	wsStore, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// Seed tenant user agent and workspace/session.
	now := time.Now().UTC()
	ws := contracts.Workspace{
		ID: "ws_1", TenantID: "tenant_1", OwnerID: "user_1", Name: "test", Slug: "test",
		Status: "active", QuotaBytes: 1 << 20, CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateWorkspace(ctx, ws); err != nil {
		t.Fatal(err)
	}
	sess := contracts.Session{
		ID: "sess_1", TenantID: "tenant_1", AgentID: "agent_1", OwnerID: "user_1",
		WorkspaceID: "ws_1", Status: contracts.SessionActive, CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateSession(ctx, sess); err != nil {
		t.Fatal(err)
	}

	issuer := llmproxy.NewIssuer([]byte("secret"))
	token, err := issuer.Issue(llmproxy.Claims{TenantID: "tenant_1", SessionID: "sess_1", TurnID: "turn_1"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	h := &InternalHandler{Store: wsStore, State: st, Issuer: issuer}
	srv := httptest.NewServer(h.Handler())
	defer srv.Close()

	// Empty manifest initially.
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/internal/workspaces/ws_1/manifest", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("empty manifest = %d", resp.StatusCode)
	}
	resp.Body.Close()

	// Upload a blob and manifest directly through the store, then commit version.
	data := []byte("file body")
	sum := sha256.Sum256(data)
	sha := hex.EncodeToString(sum[:])
	if err := wsStore.PutBlob(ctx, "tenant_1", sha, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	m := Manifest{Version: 1, WorkspaceID: "ws_1", Entries: []Entry{{
		Path: "a.txt", Type: "file", Size: int64(len(data)), Mode: 0o644, SHA256: sha,
	}}}
	uri, err := wsStore.PutManifest(ctx, "tenant_1", "ws_1", 1, m)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CommitWorkspaceVersion(ctx, contracts.WorkspaceVersionCommit{
		TenantID: "tenant_1", WorkspaceID: "ws_1", ExpectedVersion: 0,
		ManifestURI: uri, SizeBytes: int64(len(data)), FileCount: 1,
	}); err != nil {
		t.Fatal(err)
	}

	// Get manifest with token.
	req, _ = http.NewRequest(http.MethodGet, srv.URL+"/internal/workspaces/ws_1/manifest", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), "a.txt") {
		t.Fatalf("manifest = %d %s", resp.StatusCode, raw)
	}

	// HEAD / GET blob.
	req, _ = http.NewRequest(http.MethodHead, srv.URL+"/internal/workspaces/ws_1/blobs/"+sha, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, _ = http.DefaultClient.Do(req)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HEAD blob = %d", resp.StatusCode)
	}
	resp.Body.Close()

	req, _ = http.NewRequest(http.MethodGet, srv.URL+"/internal/workspaces/ws_1/blobs/"+sha, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, _ = http.DefaultClient.Do(req)
	got, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !bytes.Equal(got, data) {
		t.Fatalf("GET blob = %d %q", resp.StatusCode, got)
	}

	// PUT a new blob.
	newData := []byte("new content")
	newSum := sha256.Sum256(newData)
	newSha := hex.EncodeToString(newSum[:])
	req, _ = http.NewRequest(http.MethodPut, srv.URL+"/internal/workspaces/ws_1/blobs/"+newSha, bytes.NewReader(newData))
	req.Header.Set("Authorization", "Bearer "+token)
	resp, _ = http.DefaultClient.Do(req)
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("PUT blob = %d %s", resp.StatusCode, b)
	}
	resp.Body.Close()

	// Unauthorized / wrong session workspace.
	req, _ = http.NewRequest(http.MethodGet, srv.URL+"/internal/workspaces/ws_1/manifest", nil)
	resp, _ = http.DefaultClient.Do(req)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no token = %d, want 401", resp.StatusCode)
	}
	resp.Body.Close()

	badToken, _ := issuer.Issue(llmproxy.Claims{TenantID: "tenant_1", SessionID: "other", TurnID: "turn_1"}, time.Minute)
	req, _ = http.NewRequest(http.MethodGet, srv.URL+"/internal/workspaces/ws_1/manifest", nil)
	req.Header.Set("Authorization", "Bearer "+badToken)
	resp, _ = http.DefaultClient.Do(req)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown session = %d, want 404", resp.StatusCode)
	}
	resp.Body.Close()
}
