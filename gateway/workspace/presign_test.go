package workspace

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"gateway/contracts"
	"gateway/llmproxy"
	"gateway/store"
)

func TestInternalHandlerPresignS3RoundTrip(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemory()
	s3Store := newTestS3(t)

	now := time.Now().UTC()
	for _, id := range []string{"ws_a", "ws_b"} {
		if err := st.CreateWorkspace(ctx, contracts.Workspace{
			ID: id, TenantID: "t1", OwnerID: "u1", Name: id, Slug: id,
			Status: "active", QuotaBytes: 1 << 20, CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.CreateSession(ctx, contracts.Session{
			ID: "sess_" + id, TenantID: "t1", AgentID: "ag1", OwnerID: "u1",
			WorkspaceID: id, Status: contracts.SessionActive, CreatedAt: now, UpdatedAt: now,
		}); err != nil {
			t.Fatal(err)
		}
	}

	issuer := llmproxy.NewIssuer([]byte("presign-secret"))
	tokA, _ := issuer.Issue(llmproxy.Claims{TenantID: "t1", SessionID: "sess_ws_a", TurnID: "turn_a", Scope: llmproxy.ScopeWorkspace}, time.Minute)
	tokB, _ := issuer.Issue(llmproxy.Claims{TenantID: "t1", SessionID: "sess_ws_b", TurnID: "turn_b", Scope: llmproxy.ScopeWorkspace}, time.Minute)

	staging := NewStaging()
	h := &InternalHandler{
		Store: s3Store, State: st, Issuer: issuer,
		Staging: staging, MaxBlobBytes: 64, MaxTurnStagingBytes: 128, MaxTenantStagingBytes: 256,
		PresignTTL: 5 * time.Minute,
	}
	srv := httptest.NewServer(h.Handler())
	defer srv.Close()

	postJSON := func(path, token string, body any) *http.Response {
		raw, _ := json.Marshal(body)
		req, _ := http.NewRequest(http.MethodPost, srv.URL+path, bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	payload := []byte("direct-s3-blob-payload")
	sha := shaOf(string(payload))

	// 1. Quota check: blob exceeding MaxBlobBytes is rejected with 413.
	resp := postJSON("/internal/workspaces/ws_a/blobs/presign-put", tokA, presignPutRequest{
		Blobs: []presignPutItem{{SHA: sha, Size: 100}},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized presign-put = %d, want 413", resp.StatusCode)
	}

	// 2. Request presigned PUT URL and upload directly to S3 without gateway auth.
	resp = postJSON("/internal/workspaces/ws_a/blobs/presign-put", tokA, presignPutRequest{
		Blobs: []presignPutItem{{SHA: sha, Size: int64(len(payload))}},
	})
	var putOut presignPutResponse
	if err := json.NewDecoder(resp.Body).Decode(&putOut); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !putOut.Supported || putOut.URLs[sha] == "" {
		t.Fatalf("presign-put = %d %+v", resp.StatusCode, putOut)
	}

	directPut, _ := http.NewRequest(http.MethodPut, putOut.URLs[sha], bytes.NewReader(payload))
	directPut.Header.Set("Content-Type", "application/octet-stream")
	directPut.ContentLength = int64(len(payload))
	s3Resp, err := http.DefaultClient.Do(directPut)
	if err != nil {
		t.Fatalf("direct PUT to S3: %v", err)
	}
	s3Resp.Body.Close()
	if s3Resp.StatusCode < 200 || s3Resp.StatusCode >= 300 {
		t.Fatalf("direct PUT to S3 status = %d", s3Resp.StatusCode)
	}

	// 3. Re-requesting presign-put for the same blob deduplicates via existing.
	resp = postJSON("/internal/workspaces/ws_a/blobs/presign-put", tokA, presignPutRequest{
		Blobs: []presignPutItem{{SHA: sha, Size: int64(len(payload))}},
	})
	var putOut2 presignPutResponse
	_ = json.NewDecoder(resp.Body).Decode(&putOut2)
	resp.Body.Close()
	if len(putOut2.Existing) != 1 || putOut2.Existing[0] != sha || len(putOut2.URLs) != 0 {
		t.Fatalf("expected deduplicated existing blob, got %+v", putOut2)
	}

	// 4. Before manifest commit, presign-get must return 404.
	resp = postJSON("/internal/workspaces/ws_a/blobs/presign-get", tokA, presignGetRequest{SHAs: []string{sha}})
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("presign-get before commit = %d, want 404", resp.StatusCode)
	}

	// 5. Commit manifest for ws_a; ws_a can presign-get and download directly from S3.
	uri, err := s3Store.PutManifest(ctx, "t1", "ws_a", 1, Manifest{
		Version: 1, WorkspaceID: "ws_a",
		Entries: []Entry{{Path: "data.txt", Type: "file", Size: int64(len(payload)), Mode: 0o644, SHA256: sha}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CommitWorkspaceVersion(ctx, contracts.WorkspaceVersionCommit{
		TenantID: "t1", WorkspaceID: "ws_a", ExpectedVersion: 0,
		ManifestURI: uri, SizeBytes: int64(len(payload)), FileCount: 1,
	}); err != nil {
		t.Fatal(err)
	}

	resp = postJSON("/internal/workspaces/ws_a/blobs/presign-get", tokA, presignGetRequest{SHAs: []string{sha}})
	var getOut presignGetResponse
	_ = json.NewDecoder(resp.Body).Decode(&getOut)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !getOut.Supported || getOut.URLs[sha] == "" {
		t.Fatalf("presign-get = %d %+v", resp.StatusCode, getOut)
	}

	directGet, err := http.Get(getOut.URLs[sha])
	if err != nil {
		t.Fatalf("direct GET from S3: %v", err)
	}
	got, _ := io.ReadAll(directGet.Body)
	directGet.Body.Close()
	if directGet.StatusCode != http.StatusOK || !bytes.Equal(got, payload) {
		t.Fatalf("direct GET = %d %q, want %q", directGet.StatusCode, got, payload)
	}

	// 6. Cross-workspace isolation: ws_b cannot presign-get ws_a's blob.
	resp = postJSON("/internal/workspaces/ws_b/blobs/presign-get", tokB, presignGetRequest{SHAs: []string{sha}})
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("ws_b presign-get ws_a blob = %d, want 404", resp.StatusCode)
	}

	// 7. DisablePresign cleanly reports supported=false.
	h.DisablePresign = true
	resp = postJSON("/internal/workspaces/ws_a/blobs/presign-get", tokA, presignGetRequest{SHAs: []string{sha}})
	var disabledOut presignGetResponse
	_ = json.NewDecoder(resp.Body).Decode(&disabledOut)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || disabledOut.Supported {
		t.Fatalf("disabled presign-get = %d %+v, want supported=false", resp.StatusCode, disabledOut)
	}
}
