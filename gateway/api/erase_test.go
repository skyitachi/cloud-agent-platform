package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strings"
	"testing"
	"time"

	"gateway/contracts"
	"gateway/workspace"
)

func TestSessionArchiveDeleteAndWorkspacePurge(t *testing.T) {
	srv, st, wsStore, _ := newWorkspaceTestServer(t)
	ctx := context.Background()

	var wsResp struct {
		Workspace contracts.Workspace `json:"workspace"`
	}
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/workspaces", testKey,
		map[string]any{"name": "Erase", "slug": "erase"}, &wsResp)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create workspace = %d", resp.StatusCode)
	}
	resp.Body.Close()
	wid := wsResp.Workspace.ID

	var sessResp contracts.CreateSessionResponse
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions", testKey,
		contracts.CreateSessionRequest{AgentID: "agent_1", Title: "to erase", WorkspaceID: wid}, &sessResp)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create session = %d", resp.StatusCode)
	}
	resp.Body.Close()
	sid := sessResp.SessionID

	// Upload a user file.
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/workspaces/"+wid+"/files/keep.txt", strings.NewReader("keep-data"))
	req.Header.Set("X-API-Key", testKey)
	up, err := http.DefaultClient.Do(req)
	if err != nil || up.StatusCode != http.StatusCreated {
		t.Fatalf("upload = %v %d", err, up.StatusCode)
	}
	up.Body.Close()

	// Seed a transcript projection entry into the workspace manifest.
	transcript := []byte("secret transcript")
	sum := sha256.Sum256(transcript)
	sha := hex.EncodeToString(sum[:])
	if err := wsStore.PutBlob(ctx, "tenant_t", sha, strings.NewReader(string(transcript))); err != nil {
		t.Fatal(err)
	}
	ws, err := st.GetWorkspace(ctx, "tenant_t", wid)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := st.GetWorkspaceSnapshot(ctx, "tenant_t", ws.CurrentSnapshotID)
	if err != nil {
		t.Fatal(err)
	}
	m, err := wsStore.GetManifest(ctx, snap.ManifestURI)
	if err != nil {
		t.Fatal(err)
	}
	sessDir := ".workspace/sessions/" + sid
	m.Entries = append(m.Entries,
		workspace.Entry{Path: ".workspace", Type: "dir", Mode: 0o555},
		workspace.Entry{Path: ".workspace/sessions", Type: "dir", Mode: 0o555},
		workspace.Entry{Path: sessDir, Type: "dir", Mode: 0o555},
		workspace.Entry{Path: sessDir + "/transcript.md", Type: "file", Size: int64(len(transcript)), Mode: 0o444, SHA256: sha},
	)
	var sizeBytes int64
	fileCount := 0
	for _, e := range m.Entries {
		if e.Type == "file" {
			sizeBytes += e.Size
			fileCount++
		}
	}
	nextVer := ws.CurrentVersion + 1
	uri, err := wsStore.PutManifest(ctx, "tenant_t", wid, nextVer, workspace.Manifest{
		Version: nextVer, WorkspaceID: wid, Entries: m.Entries, UpdatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CommitWorkspaceVersion(ctx, contracts.WorkspaceVersionCommit{
		TenantID: "tenant_t", WorkspaceID: wid, ExpectedVersion: ws.CurrentVersion,
		ManifestURI: uri, SizeBytes: sizeBytes, FileCount: fileCount,
	}); err != nil {
		t.Fatal(err)
	}

	// Archive: session becomes archived and cannot accept turns, but remains readable.
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+sid+"/archive", testKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("archive = %d", resp.StatusCode)
	}
	resp.Body.Close()
	var detail struct {
		Session contracts.Session `json:"session"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/sessions/"+sid, testKey, nil, &detail)
	if resp.StatusCode != http.StatusOK || detail.Session.Status != contracts.SessionArchived {
		t.Fatalf("archived session = %d %+v", resp.StatusCode, detail.Session)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+sid+"/turns", testKey,
		contracts.SubmitTurnRequest{ClientMsgID: "x", Message: contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "hi"}}}}, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("turn on archived session = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()

	// Default list hides archived; include_archived=1 shows it.
	var list struct {
		Sessions []contracts.Session `json:"sessions"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/sessions", testKey, nil, &list)
	if resp.StatusCode != http.StatusOK || len(list.Sessions) != 0 {
		t.Fatalf("default session list = %d %+v", resp.StatusCode, list.Sessions)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/sessions?include_archived=1", testKey, nil, &list)
	if resp.StatusCode != http.StatusOK || len(list.Sessions) != 1 {
		t.Fatalf("include_archived list = %d %+v", resp.StatusCode, list.Sessions)
	}
	resp.Body.Close()

	// Delete session: DB rows gone and transcript projection removed from workspace manifest.
	resp = doJSON(t, http.MethodDelete, srv.URL+"/v1/sessions/"+sid, testKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("delete session = %d", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/sessions/"+sid, testKey, nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("get deleted session = %d, want 404", resp.StatusCode)
	}
	resp.Body.Close()

	var files struct {
		Entries []workspace.Entry `json:"entries"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/workspaces/"+wid+"/files", testKey, nil, &files)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list files after delete = %d", resp.StatusCode)
	}
	resp.Body.Close()
	keepFound := false
	for _, e := range files.Entries {
		if strings.HasPrefix(e.Path, ".workspace/sessions/"+sid) {
			t.Fatalf("transcript projection survived session delete: %+v", e)
		}
		if e.Path == "keep.txt" {
			keepFound = true
		}
	}
	if !keepFound {
		t.Fatalf("workspace user file was lost: %+v", files.Entries)
	}

	// Purge workspace: removes workspace, manifests and unreferenced blobs.
	resp = doJSON(t, http.MethodDelete, srv.URL+"/v1/workspaces/"+wid+"?purge=true", testKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("purge workspace = %d", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/workspaces/"+wid, testKey, nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("get purged workspace = %d, want 404", resp.StatusCode)
	}
	resp.Body.Close()
	if ok, _ := wsStore.HasBlob(ctx, "tenant_t", sha); ok {
		t.Fatal("purged workspace blob still exists")
	}

	// Soft delete archives bound sessions and keeps history readable.
	var ws2 struct {
		Workspace contracts.Workspace `json:"workspace"`
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/workspaces", testKey,
		map[string]any{"name": "Retained", "slug": "retained"}, &ws2)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create ws2 = %d", resp.StatusCode)
	}
	resp.Body.Close()
	var sess2 contracts.CreateSessionResponse
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions", testKey,
		contracts.CreateSessionRequest{AgentID: "agent_1", Title: "retained", WorkspaceID: ws2.Workspace.ID}, &sess2)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create sess2 = %d", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodDelete, srv.URL+"/v1/workspaces/"+ws2.Workspace.ID, testKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("soft delete workspace = %d", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/sessions/"+sess2.SessionID, testKey, nil, &detail)
	if resp.StatusCode != http.StatusOK || detail.Session.Status != contracts.SessionArchived {
		t.Fatalf("retained session after workspace soft-delete = %d %+v", resp.StatusCode, detail.Session)
	}
	resp.Body.Close()
}
