package api

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gateway/auth"
	"gateway/broker"
	"gateway/contracts"
	"gateway/directory"
	"gateway/store"
	"gateway/workspace"
)

func newWorkspaceTestServer(t *testing.T) (*httptest.Server, store.Store, *workspace.Local, *directory.Memory) {
	t.Helper()
	st := store.NewMemory()
	br := broker.NewMemory()
	wsStore, err := workspace.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir := directory.NewMemory()
	a := New(st, br)
	a.Workspaces = wsStore
	a.Directory = dir
	authr, err := auth.NewStaticAPIKeys([]auth.KeyEntry{{
		Key: testKey, TenantID: "tenant_t", UserID: "user_t", Role: "owner",
	}})
	if err != nil {
		t.Fatal(err)
	}
	h := auth.Middleware(authr)(a.TenantMiddleware(a.Handler()))
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv, st, wsStore, dir
}

func TestWorkspaceLifecycleAndFiles(t *testing.T) {
	srv, st, _, _ := newWorkspaceTestServer(t)
	ctx := context.Background()

	// Default workspace is created lazily.
	var list struct {
		Workspaces []contracts.Workspace `json:"workspaces"`
	}
	resp := doJSON(t, http.MethodGet, srv.URL+"/v1/workspaces", testKey, nil, &list)
	if resp.StatusCode != http.StatusOK || len(list.Workspaces) != 1 || list.Workspaces[0].Slug != "default" {
		t.Fatalf("default workspaces = %d %+v", resp.StatusCode, list.Workspaces)
	}
	resp.Body.Close()
	defaultID := list.Workspaces[0].ID

	var created struct {
		Workspace contracts.Workspace `json:"workspace"`
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/workspaces", testKey,
		map[string]any{"name": "Project Alpha", "slug": "alpha"}, &created)
	if resp.StatusCode != http.StatusCreated || created.Workspace.ID == "" || created.Workspace.Slug != "alpha" {
		t.Fatalf("create workspace = %d %+v", resp.StatusCode, created)
	}
	resp.Body.Close()
	wsID := created.Workspace.ID

	// Session binds to the explicit workspace.
	var sess contracts.CreateSessionResponse
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions", testKey,
		contracts.CreateSessionRequest{AgentID: "agent_1", Title: "ws session", WorkspaceID: wsID}, &sess)
	if resp.StatusCode != http.StatusCreated || sess.WorkspaceID != wsID {
		t.Fatalf("create session = %d %+v", resp.StatusCode, sess)
	}
	resp.Body.Close()

	var sessDetail struct {
		Session contracts.Session `json:"session"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/sessions/"+sess.SessionID, testKey, nil, &sessDetail)
	if resp.StatusCode != http.StatusOK || sessDetail.Session.WorkspaceID != wsID {
		t.Fatalf("get session = %d %+v", resp.StatusCode, sessDetail.Session)
	}
	resp.Body.Close()

	// A session with no workspace_id falls back to the tenant default.
	var sess2 contracts.CreateSessionResponse
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions", testKey,
		contracts.CreateSessionRequest{AgentID: "agent_1", Title: "default ws"}, &sess2)
	if resp.StatusCode != http.StatusCreated || sess2.WorkspaceID != defaultID {
		t.Fatalf("default session = %d %+v", resp.StatusCode, sess2)
	}
	resp.Body.Close()

	// Upload a file into a nested path.
	uploadBody := "hello workspace\n"
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/workspaces/"+wsID+"/files/notes/hello.txt", strings.NewReader(uploadBody))
	req.Header.Set("X-API-Key", testKey)
	up, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if up.StatusCode != http.StatusCreated {
		raw, _ := io.ReadAll(up.Body)
		t.Fatalf("upload status = %d body=%s", up.StatusCode, raw)
	}
	up.Body.Close()

	// Reserved projection path is rejected.
	req, _ = http.NewRequest(http.MethodPost, srv.URL+"/v1/workspaces/"+wsID+"/files/.workspace/x", strings.NewReader("nope"))
	req.Header.Set("X-API-Key", testKey)
	bad, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if bad.StatusCode != http.StatusBadRequest {
		t.Fatalf("reserved upload status = %d, want 400", bad.StatusCode)
	}
	bad.Body.Close()

	var files struct {
		Version int               `json:"version"`
		Entries []workspace.Entry `json:"entries"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/workspaces/"+wsID+"/files", testKey, nil, &files)
	if resp.StatusCode != http.StatusOK || files.Version != 1 {
		t.Fatalf("list files = %d %+v", resp.StatusCode, files)
	}
	resp.Body.Close()
	found := false
	for _, e := range files.Entries {
		if e.Path == "notes/hello.txt" && e.Type == "file" && e.Size == int64(len(uploadBody)) {
			found = true
		}
	}
	if !found {
		t.Fatalf("manifest missing notes/hello.txt: %+v", files.Entries)
	}

	// Download file content.
	req, _ = http.NewRequest(http.MethodGet, srv.URL+"/v1/workspaces/"+wsID+"/files/notes/hello.txt", nil)
	req.Header.Set("X-API-Key", testKey)
	dl, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(dl.Body)
	dl.Body.Close()
	if dl.StatusCode != http.StatusOK || string(body) != uploadBody {
		t.Fatalf("download = %d %q", dl.StatusCode, body)
	}

	// Archive contains the uploaded file.
	req, _ = http.NewRequest(http.MethodGet, srv.URL+"/v1/workspaces/"+wsID+"/archive", nil)
	req.Header.Set("X-API-Key", testKey)
	ar, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	gz, err := gzip.NewReader(ar.Body)
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gz)
	seen := false
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if h.Name == "notes/hello.txt" {
			b, _ := io.ReadAll(tr)
			if string(b) == uploadBody {
				seen = true
			}
		}
	}
	ar.Body.Close()
	if !seen {
		t.Fatal("archive missing notes/hello.txt")
	}

	// Feishu workspace binding code works and is single-use.
	var codeResp struct {
		Code string `json:"code"`
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/workspaces/"+wsID+"/feishu/code", testKey, map[string]any{}, &codeResp)
	if resp.StatusCode != http.StatusCreated || !strings.HasPrefix(codeResp.Code, "wsbind-") {
		t.Fatalf("feishu code = %d %+v", resp.StatusCode, codeResp)
	}
	resp.Body.Close()
	// Directory is in-memory; verify via a fresh directory call through the same server is
	// covered by directory tests. Here we only verify the code shape.

	// Active lease blocks delete.
	lease, err := st.AcquireWorkspaceLease(ctx, contracts.WorkspaceLease{
		WorkspaceID: wsID, TenantID: "tenant_t", HolderID: "test",
		SessionID: sess.SessionID, TurnID: "turn_x", ExpiresAt: time.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("AcquireWorkspaceLease: %v", err)
	}
	var delErr map[string]any
	resp = doJSON(t, http.MethodDelete, srv.URL+"/v1/workspaces/"+wsID, testKey, nil, &delErr)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("delete with active lease = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()
	if err := st.ReleaseWorkspaceLease(ctx, wsID, lease.FencingToken); err != nil {
		t.Fatal(err)
	}
	resp = doJSON(t, http.MethodDelete, srv.URL+"/v1/workspaces/"+wsID, testKey, nil, &delErr)
	if resp.StatusCode != http.StatusOK {
		raw, _ := json.Marshal(delErr)
		t.Fatalf("delete workspace = %d %s", resp.StatusCode, raw)
	}
	resp.Body.Close()

	var after struct {
		Workspaces []contracts.Workspace `json:"workspaces"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/workspaces", testKey, nil, &after)
	if resp.StatusCode != http.StatusOK || len(after.Workspaces) != 1 {
		t.Fatalf("workspaces after delete = %+v", after.Workspaces)
	}
	resp.Body.Close()
}

var _ = bytes.NewReader
