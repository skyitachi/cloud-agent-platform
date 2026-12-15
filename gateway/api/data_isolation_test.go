package api

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"strings"
	"testing"

	"gateway/contracts"
	"gateway/workspace"
)

func TestWorkspaceTranscriptIsolation(t *testing.T) {
	srv, st, _, _, wsStore := newPermissionTestServer(t)
	ctx := context.Background()

	var wsResp struct {
		Workspace contracts.Workspace `json:"workspace"`
	}
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/workspaces", testKey,
		map[string]any{"name": "Isolated", "slug": "isolated"}, &wsResp)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create workspace = %d", resp.StatusCode)
	}
	resp.Body.Close()
	wid := wsResp.Workspace.ID

	var sessResp contracts.CreateSessionResponse
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions", testKey,
		contracts.CreateSessionRequest{AgentID: "agent_1", Title: "private", WorkspaceID: wid}, &sessResp)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create session = %d", resp.StatusCode)
	}
	resp.Body.Close()
	sid := sessResp.SessionID

	// Seed a workspace manifest whose projection contains the session transcript.
	secret := []byte("private transcript content")
	sum := sha256.Sum256(secret)
	sha := hex.EncodeToString(sum[:])
	if err := wsStore.PutBlob(ctx, "tenant_t", sha, bytes.NewReader(secret)); err != nil {
		t.Fatal(err)
	}
	sessDir := ".workspace/sessions/" + sid
	m := workspace.Manifest{
		Version: 1, WorkspaceID: wid,
		Entries: []workspace.Entry{
			{Path: ".workspace", Type: "dir", Mode: 0o555},
			{Path: ".workspace/sessions", Type: "dir", Mode: 0o555},
			{Path: sessDir, Type: "dir", Mode: 0o555},
			{Path: sessDir + "/transcript.md", Type: "file", Size: int64(len(secret)), Mode: 0o444, SHA256: sha},
		},
	}
	uri, err := wsStore.PutManifest(ctx, "tenant_t", wid, 1, m)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CommitWorkspaceVersion(ctx, contracts.WorkspaceVersionCommit{
		TenantID: "tenant_t", WorkspaceID: wid, ExpectedVersion: 0,
		ManifestURI: uri, SizeBytes: int64(len(secret)), FileCount: 1,
	}); err != nil {
		t.Fatal(err)
	}
	transcriptPath := "/v1/workspaces/" + wid + "/files/" + sessDir + "/transcript.md"

	// Owner (session owner) sees the transcript.
	resp = doJSON(t, http.MethodGet, srv.URL+transcriptPath, testKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("owner download transcript = %d", resp.StatusCode)
	}
	resp.Body.Close()

	// Bob is a tenant member but not a session member: hidden from list/download/archive.
	var files struct {
		Entries []workspace.Entry `json:"entries"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/workspaces/"+wid+"/files", bobKey, nil, &files)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("bob list files = %d", resp.StatusCode)
	}
	resp.Body.Close()
	for _, e := range files.Entries {
		if strings.HasPrefix(e.Path, ".workspace/sessions/"+sid) {
			t.Fatalf("bob can list private session projection: %+v", e)
		}
	}
	resp = doJSON(t, http.MethodGet, srv.URL+transcriptPath, bobKey, nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("bob download transcript = %d, want 404", resp.StatusCode)
	}
	resp.Body.Close()

	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/workspaces/"+wid+"/archive", nil)
	req.Header.Set("X-API-Key", bobKey)
	ar, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	gz, err := gzip.NewReader(ar.Body)
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(h.Name, ".workspace/sessions/"+sid) {
			t.Fatalf("bob archive leaked transcript entry %s", h.Name)
		}
	}
	ar.Body.Close()

	// Sharing the session as viewer makes the transcript visible to Bob.
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+sid+"/members", testKey,
		map[string]any{"email": "bob@example.com", "role": "viewer"}, nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("share session = %d", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodGet, srv.URL+transcriptPath, bobKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("bob shared transcript = %d", resp.StatusCode)
	}
	resp.Body.Close()

	// Cross-tenant users cannot be added as session members by user_id.
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+sid+"/members", testKey,
		map[string]any{"user_id": "user_dev", "role": "viewer"}, nil)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("cross-tenant session member = %d, want 400", resp.StatusCode)
	}
	resp.Body.Close()

	// Forking the workspace must not copy the .workspace projection tree.
	var forked struct {
		Workspace contracts.Workspace `json:"workspace"`
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/workspaces/"+wid+"/fork", bobKey,
		map[string]any{"name": "Isolated fork"}, &forked)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("fork workspace = %d", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/workspaces/"+forked.Workspace.ID+"/files", bobKey, nil, &files)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("fork files = %d", resp.StatusCode)
	}
	resp.Body.Close()
	for _, e := range files.Entries {
		if e.Path == ".workspace" || strings.HasPrefix(e.Path, ".workspace/") {
			t.Fatalf("fork copied projection entry %s", e.Path)
		}
	}
}
