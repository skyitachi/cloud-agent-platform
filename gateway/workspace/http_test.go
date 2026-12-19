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
	token, err := issuer.Issue(llmproxy.Claims{TenantID: "tenant_1", SessionID: "sess_1", TurnID: "turn_1", Scope: llmproxy.ScopeWorkspace}, time.Minute)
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

	badToken, _ := issuer.Issue(llmproxy.Claims{TenantID: "tenant_1", SessionID: "other", TurnID: "turn_1", Scope: llmproxy.ScopeWorkspace}, time.Minute)
	req, _ = http.NewRequest(http.MethodGet, srv.URL+"/internal/workspaces/ws_1/manifest", nil)
	req.Header.Set("Authorization", "Bearer "+badToken)
	resp, _ = http.DefaultClient.Do(req)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown session = %d, want 404", resp.StatusCode)
	}
	resp.Body.Close()
}

func TestCrossWorkspaceBlobIsolation(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemory()
	wsStore, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	for _, wsID := range []string{"ws_a", "ws_b"} {
		if err := st.CreateWorkspace(ctx, contracts.Workspace{
			ID: wsID, TenantID: "tenant_1", OwnerID: "user_1", Name: wsID, Slug: wsID,
			Status: "active", QuotaBytes: 10 << 20, CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i, wsID := range []string{"ws_a", "ws_b"} {
		sess := contracts.Session{
			ID: "sess_" + wsID, TenantID: "tenant_1", AgentID: "agent_1", OwnerID: "user_1",
			WorkspaceID: wsID, Status: contracts.SessionActive, CreatedAt: now, UpdatedAt: now,
		}
		if err := st.CreateSession(ctx, sess); err != nil {
			t.Fatal(err)
		}
		_ = i
	}
	issuer := llmproxy.NewIssuer([]byte("secret"))
	tokA, _ := issuer.Issue(llmproxy.Claims{TenantID: "tenant_1", SessionID: "sess_ws_a", TurnID: "t1", Scope: llmproxy.ScopeWorkspace}, time.Minute)
	tokB, _ := issuer.Issue(llmproxy.Claims{TenantID: "tenant_1", SessionID: "sess_ws_b", TurnID: "t2", Scope: llmproxy.ScopeWorkspace}, time.Minute)

	blobData := []byte("workspace-a secret")
	sum := sha256.Sum256(blobData)
	shaA := hex.EncodeToString(sum[:])
	if err := wsStore.PutBlob(ctx, "tenant_1", shaA, bytes.NewReader(blobData)); err != nil {
		t.Fatal(err)
	}
	mA := Manifest{Version: 1, WorkspaceID: "ws_a", Entries: []Entry{{
		Path: "secret.txt", Type: "file", Size: int64(len(blobData)), Mode: 0o644, SHA256: shaA,
	}}}
	uriA, err := wsStore.PutManifest(ctx, "tenant_1", "ws_a", 1, mA)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CommitWorkspaceVersion(ctx, contracts.WorkspaceVersionCommit{
		TenantID: "tenant_1", WorkspaceID: "ws_a", ExpectedVersion: 0,
		ManifestURI: uriA, SizeBytes: int64(len(blobData)), FileCount: 1,
	}); err != nil {
		t.Fatal(err)
	}

	h := &InternalHandler{Store: wsStore, State: st, Issuer: issuer}
	srv := httptest.NewServer(h.Handler())
	defer srv.Close()

	req := func(method, path, token string) *http.Response {
		r, _ := http.NewRequest(method, srv.URL+path, nil)
		r.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	// Workspace A can read its referenced blob.
	resp := req(http.MethodGet, "/internal/workspaces/ws_a/blobs/"+shaA, tokA)
	got, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !bytes.Equal(got, blobData) {
		t.Fatalf("ws_a GET own blob = %d %q", resp.StatusCode, got)
	}
	// Workspace B (same tenant) must not read A's unreferenced blob.
	for _, method := range []string{http.MethodHead, http.MethodGet} {
		resp = req(method, "/internal/workspaces/ws_b/blobs/"+shaA, tokB)
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("ws_b %s unreferenced blob = %d, want 404", method, resp.StatusCode)
		}
	}
	// B can upload a new blob, but it is not readable until referenced by B's manifest.
	newData := []byte("workspace-b content")
	newSum := sha256.Sum256(newData)
	shaB := hex.EncodeToString(newSum[:])
	pReq, _ := http.NewRequest(http.MethodPut, srv.URL+"/internal/workspaces/ws_b/blobs/"+shaB, bytes.NewReader(newData))
	pReq.Header.Set("Authorization", "Bearer "+tokB)
	putResp, err := http.DefaultClient.Do(pReq)
	if err != nil {
		t.Fatal(err)
	}
	putResp.Body.Close()
	if putResp.StatusCode != http.StatusCreated {
		t.Fatalf("ws_b PUT = %d", putResp.StatusCode)
	}
	resp = req(http.MethodGet, "/internal/workspaces/ws_b/blobs/"+shaB, tokB)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("ws_b unreferenced uploaded blob GET = %d, want 404", resp.StatusCode)
	}
	mB := Manifest{Version: 1, WorkspaceID: "ws_b", Entries: []Entry{{
		Path: "b.txt", Type: "file", Size: int64(len(newData)), Mode: 0o644, SHA256: shaB,
	}}}
	uriB, _ := wsStore.PutManifest(ctx, "tenant_1", "ws_b", 1, mB)
	if err := st.CommitWorkspaceVersion(ctx, contracts.WorkspaceVersionCommit{
		TenantID: "tenant_1", WorkspaceID: "ws_b", ExpectedVersion: 0,
		ManifestURI: uriB, SizeBytes: int64(len(newData)), FileCount: 1,
	}); err != nil {
		t.Fatal(err)
	}
	resp = req(http.MethodGet, "/internal/workspaces/ws_b/blobs/"+shaB, tokB)
	got, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !bytes.Equal(got, newData) {
		t.Fatalf("ws_b GET referenced blob = %d %q", resp.StatusCode, got)
	}
	// Even after B references a blob, A cannot read B's blob by sha.
	resp = req(http.MethodGet, "/internal/workspaces/ws_a/blobs/"+shaB, tokA)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("ws_a GET ws_b blob = %d, want 404", resp.StatusCode)
	}
}

func TestStagingQuota(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemory()
	wsStore, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	ws := contracts.Workspace{
		ID: "ws_q", TenantID: "tenant_1", OwnerID: "user_1", Name: "q", Slug: "q",
		Status: "active", QuotaBytes: 1 << 20, CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateWorkspace(ctx, ws); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateSession(ctx, contracts.Session{
		ID: "sess_q", TenantID: "tenant_1", AgentID: "agent_1", OwnerID: "user_1",
		WorkspaceID: "ws_q", Status: contracts.SessionActive, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	issuer := llmproxy.NewIssuer([]byte("secret"))
	token, _ := issuer.Issue(llmproxy.Claims{TenantID: "tenant_1", SessionID: "sess_q", TurnID: "turn_q", Scope: llmproxy.ScopeWorkspace}, time.Minute)
	staging := NewStaging()
	h := &InternalHandler{
		Store: wsStore, State: st, Issuer: issuer,
		Staging: staging, MaxBlobBytes: 16, MaxTurnStagingBytes: 20, MaxTenantStagingBytes: 100,
	}
	srv := httptest.NewServer(h.Handler())
	defer srv.Close()

	put := func(data []byte) int {
		sum := sha256.Sum256(data)
		sha := hex.EncodeToString(sum[:])
		r, _ := http.NewRequest(http.MethodPut, srv.URL+"/internal/workspaces/ws_q/blobs/"+sha, bytes.NewReader(data))
		r.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if code := put(bytes.Repeat([]byte("a"), 10)); code != http.StatusCreated {
		t.Fatalf("first upload = %d, want 201", code)
	}
	// Second 15-byte blob would exceed remaining turn budget (10 of 20 used).
	if code := put(bytes.Repeat([]byte("b"), 15)); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("over-budget upload = %d, want 413", code)
	}
	// A blob over the single-blob limit is also rejected.
	if code := put(bytes.Repeat([]byte("c"), 17)); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized upload = %d, want 413", code)
	}
	// Re-uploading an existing blob (dedup) does not consume more quota.
	if code := put(bytes.Repeat([]byte("a"), 10)); code != http.StatusCreated {
		t.Fatalf("dedup upload = %d, want 201", code)
	}
}

func TestInternalHandlerRejectsNonWorkspaceScope(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemory()
	wsStore, _ := NewLocal(t.TempDir())
	now := time.Now().UTC()
	if err := st.CreateWorkspace(ctx, contracts.Workspace{
		ID: "ws_s", TenantID: "tenant_1", OwnerID: "user_1", Name: "s", Slug: "s",
		Status: "active", CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateSession(ctx, contracts.Session{
		ID: "sess_s", TenantID: "tenant_1", AgentID: "agent_1", OwnerID: "user_1",
		WorkspaceID: "ws_s", Status: contracts.SessionActive, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	issuer := llmproxy.NewIssuer([]byte("secret"))
	token, _ := issuer.Issue(llmproxy.Claims{
		TenantID: "tenant_1", SessionID: "sess_s", TurnID: "t1", Scope: llmproxy.ScopeLLM,
	}, time.Minute)
	h := &InternalHandler{Store: wsStore, State: st, Issuer: issuer}
	srv := httptest.NewServer(h.Handler())
	defer srv.Close()
	r, _ := http.NewRequest(http.MethodGet, srv.URL+"/internal/workspaces/ws_s/manifest", nil)
	r.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("LLM token on workspace sync = %d, want 401", resp.StatusCode)
	}
}

func TestInternalHandlerMultiActorForkedWorkspace(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemory()
	wsStore, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	for _, ws := range []contracts.Workspace{
		{ID: "ws_primary", TenantID: "tenant_1", OwnerID: "user_1", Name: "primary", Slug: "primary", Status: "active", QuotaBytes: 1 << 20, CreatedAt: now, UpdatedAt: now},
		{ID: "ws_forked", TenantID: "tenant_1", OwnerID: "user_1", Name: "forked", Slug: "forked", Status: "active", QuotaBytes: 1 << 20, CreatedAt: now, UpdatedAt: now},
	} {
		if err := st.CreateWorkspace(ctx, ws); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.CreateSession(ctx, contracts.Session{
		ID: "sess_multi", TenantID: "tenant_1", AgentID: "agent_1", OwnerID: "user_1",
		WorkspaceID: "ws_primary", Status: contracts.SessionActive, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateActor(ctx, contracts.Actor{
		ID: "act_worker", TenantID: "tenant_1", SessionID: "sess_multi", AgentID: "agent_1",
		WorkspaceID: "ws_forked", Status: contracts.ActorRunning, Fidelity: contracts.FidelityRootfs,
		RuntimeClass: contracts.RuntimeClassGVisor, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTurn(ctx, contracts.Turn{
		ID: "turn_worker", TenantID: "tenant_1", SessionID: "sess_multi", ActorID: "user_1",
		ExecutionActorID: "act_worker", Status: contracts.TurnRunning, CreatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	issuer := llmproxy.NewIssuer([]byte("secret"))
	token, err := issuer.Issue(llmproxy.Claims{
		TenantID: "tenant_1", SessionID: "sess_multi", TurnID: "turn_worker", Scope: llmproxy.ScopeWorkspace,
	}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer((&InternalHandler{Store: wsStore, State: st, Issuer: issuer}).Handler())
	defer srv.Close()

	// Forked specialist actor's turn can sync its own forked workspace.
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/internal/workspaces/ws_forked/manifest", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("forked workspace manifest = %d, want 200", resp.StatusCode)
	}

	// Same turn MUST NOT access the session's primary workspace (strict actor isolation).
	req, _ = http.NewRequest(http.MethodGet, srv.URL+"/internal/workspaces/ws_primary/manifest", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("primary workspace manifest from forked actor = %d, want 403", resp.StatusCode)
	}
}
