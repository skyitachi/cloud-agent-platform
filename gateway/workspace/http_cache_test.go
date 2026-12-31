package workspace

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"gateway/contracts"
	"gateway/llmproxy"
	"gateway/store"
)

type countingManifestStore struct {
	Store
	getManifestCalls atomic.Int64
}

func (c *countingManifestStore) GetManifest(ctx context.Context, uri string) (Manifest, error) {
	c.getManifestCalls.Add(1)
	return c.Store.GetManifest(ctx, uri)
}

func TestInternalHandlerManifestCache(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemory()
	local, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	wsStore := &countingManifestStore{Store: local}

	now := time.Now().UTC()
	ws := contracts.Workspace{
		ID: "ws_cache", TenantID: "tenant_1", OwnerID: "user_1", Name: "cache", Slug: "cache",
		Status: "active", QuotaBytes: 1 << 20, CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateWorkspace(ctx, ws); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateSession(ctx, contracts.Session{
		ID: "sess_cache", TenantID: "tenant_1", AgentID: "agent_1", OwnerID: "user_1",
		WorkspaceID: ws.ID, Status: contracts.SessionActive, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	var shas []string
	var entries []Entry
	for i := 0; i < 5; i++ {
		data := []byte("blob-content-" + string(rune('a'+i)))
		sum := sha256.Sum256(data)
		sha := hex.EncodeToString(sum[:])
		if err := wsStore.PutBlob(ctx, "tenant_1", sha, bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		shas = append(shas, sha)
		entries = append(entries, Entry{
			Path: "f" + string(rune('a'+i)) + ".txt", Type: "file",
			Size: int64(len(data)), Mode: 0o644, SHA256: sha,
		})
	}
	uri, err := wsStore.PutManifest(ctx, "tenant_1", ws.ID, 1, Manifest{Version: 1, WorkspaceID: ws.ID, Entries: entries})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CommitWorkspaceVersion(ctx, contracts.WorkspaceVersionCommit{
		TenantID: "tenant_1", WorkspaceID: ws.ID, ExpectedVersion: 0,
		ManifestURI: uri, SizeBytes: 100, FileCount: len(entries),
	}); err != nil {
		t.Fatal(err)
	}

	issuer := llmproxy.NewIssuer([]byte("secret"))
	tok, _ := issuer.Issue(llmproxy.Claims{TenantID: "tenant_1", SessionID: "sess_cache", TurnID: "turn_1", Scope: llmproxy.ScopeWorkspace}, time.Minute)
	h := &InternalHandler{Store: wsStore, State: st, Issuer: issuer}
	srv := httptest.NewServer(h.Handler())
	defer srv.Close()

	for _, sha := range shas {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/internal/workspaces/ws_cache/blobs/"+sha, nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET blob %s = %d, want 200", sha, resp.StatusCode)
		}
	}
	if got := wsStore.getManifestCalls.Load(); got != 1 {
		t.Fatalf("GetManifest calls = %d, want 1 (cached by snapshot ID)", got)
	}
}
