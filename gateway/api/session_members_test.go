package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"testing"

	"gateway/auth"
	"gateway/broker"
	"gateway/contracts"
	"gateway/directory"
	"gateway/store"
	"gateway/workspace"
)

const bobKey = "bob-key"

func newPermissionTestServer(t *testing.T) (*httptest.Server, store.Store, *directory.Memory, contracts.User, *workspace.Local) {
	t.Helper()
	ctx := context.Background()
	st := store.NewMemory()
	br := broker.NewMemory()
	wsStore, err := workspace.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir := directory.NewMemory()
	// directory.Memory pre-seeds tenant_t with agent_1; add Bob as a plain member.
	bob, err := dir.EnsureUser(ctx, "tenant_t", "bob@example.com", "Bob")
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.AddMember(ctx, "tenant_t", bob.ID, "member"); err != nil {
		t.Fatal(err)
	}
	a := New(st, br)
	a.Workspaces = wsStore
	a.Directory = dir
	authr, err := auth.NewStaticAPIKeys([]auth.KeyEntry{
		{Key: testKey, TenantID: "tenant_t", UserID: "user_t", Role: "owner"},
		{Key: bobKey, TenantID: "tenant_t", UserID: bob.ID, Role: "member"},
	})
	if err != nil {
		t.Fatal(err)
	}
	authr.SetResolver(func(ctx context.Context, raw string) (auth.Principal, bool) {
		sum := sha256.Sum256([]byte(raw))
		key, err := dir.LookupUserAPIKey(ctx, hex.EncodeToString(sum[:]))
		if err != nil {
			return auth.Principal{}, false
		}
		role, err := dir.GetMembership(ctx, key.TenantID, key.UserID)
		if err != nil {
			return auth.Principal{}, false
		}
		return auth.Principal{TenantID: key.TenantID, UserID: key.UserID, Role: role}, true
	})
	h := auth.Middleware(authr)(a.TenantMiddleware(a.Handler()))
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv, st, dir, bob, wsStore
}

func doKeyJSON(t *testing.T, method, url, key string, body, out any) *http.Response {
	t.Helper()
	return doJSON(t, method, url, key, body, out)
}

func TestSessionRBAC(t *testing.T) {
	srv, _, _, bob, _ := newPermissionTestServer(t)

	// Owner creates a session; creator is auto-added as session owner.
	var created contracts.CreateSessionResponse
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/sessions", testKey,
		contracts.CreateSessionRequest{AgentID: "agent_1", Title: "shared"}, &created)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create session = %d", resp.StatusCode)
	}
	resp.Body.Close()

	// Bob is a tenant member but not a session member yet.
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/sessions/"+created.SessionID, bobKey, nil, nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("non-member GET session = %d, want 403", resp.StatusCode)
	}
	resp.Body.Close()

	// Bob's session list stays empty until shared.
	var list struct {
		Sessions []contracts.Session `json:"sessions"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/sessions", bobKey, nil, &list)
	if resp.StatusCode != http.StatusOK || len(list.Sessions) != 0 {
		t.Fatalf("bob sessions before share = %d %+v", resp.StatusCode, list.Sessions)
	}
	resp.Body.Close()

	// Share as viewer.
	var added struct {
		Member contracts.SessionMember `json:"member"`
	}
	resp = doKeyJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/members", testKey,
		map[string]any{"email": "bob@example.com", "role": "viewer"}, &added)
	if resp.StatusCode != http.StatusCreated || added.Member.UserID != bob.ID || added.Member.Role != "viewer" {
		t.Fatalf("add viewer = %d %+v", resp.StatusCode, added)
	}
	resp.Body.Close()

	var detail struct {
		Role string `json:"role"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/sessions/"+created.SessionID, bobKey, nil, &detail)
	if resp.StatusCode != http.StatusOK || detail.Role != "viewer" {
		t.Fatalf("bob viewer GET = %d role=%q", resp.StatusCode, detail.Role)
	}
	resp.Body.Close()

	// Viewer can read events but cannot submit or interrupt.
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/turns", bobKey,
		contracts.SubmitTurnRequest{ClientMsgID: "v1", Message: contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "hi"}}}}, nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("viewer submit = %d, want 403", resp.StatusCode)
	}
	resp.Body.Close()

	// Upgrade Bob to editor.
	resp = doKeyJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/members", testKey,
		map[string]any{"user_id": bob.ID, "role": "editor"}, &added)
	if resp.StatusCode != http.StatusCreated || added.Member.Role != "editor" {
		t.Fatalf("upgrade editor = %d %+v", resp.StatusCode, added)
	}
	resp.Body.Close()

	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/sessions", bobKey, nil, &list)
	if resp.StatusCode != http.StatusOK || len(list.Sessions) != 1 || list.Sessions[0].ID != created.SessionID {
		t.Fatalf("bob sessions after share = %d %+v", resp.StatusCode, list.Sessions)
	}
	resp.Body.Close()

	// Editor can submit turns.
	var sub contracts.SubmitTurnResponse
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/turns", bobKey,
		contracts.SubmitTurnRequest{ClientMsgID: "e1", Message: contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "hello"}}}}, &sub)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("editor submit = %d", resp.StatusCode)
	}
	resp.Body.Close()

	// Editor cannot manage members.
	resp = doKeyJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/members", bobKey,
		map[string]any{"email": "x@example.com", "role": "viewer"}, nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("editor add member = %d, want 403", resp.StatusCode)
	}
	resp.Body.Close()

	// Owner cannot remove/demote the last owner.
	resp = doJSON(t, http.MethodDelete, srv.URL+"/v1/sessions/"+created.SessionID+"/members/user_t", testKey, nil, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("remove last owner = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()

	// List members includes both users.
	var members struct {
		Members []contracts.SessionMember `json:"members"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/sessions/"+created.SessionID+"/members", bobKey, nil, &members)
	if resp.StatusCode != http.StatusOK || len(members.Members) != 2 {
		t.Fatalf("list members = %d %+v", resp.StatusCode, members.Members)
	}
	resp.Body.Close()

}

func TestPersonalAPIKeys(t *testing.T) {
	srv, _, _, bob, _ := newPermissionTestServer(t)
	ctx := context.Background()

	// Owner issues a personal key for Bob.
	var issued struct {
		APIKey string               `json:"api_key"`
		Key    contracts.UserAPIKey `json:"key"`
	}
	resp := doJSON(t, http.MethodPost,
		srv.URL+"/v1/tenants/tenant_t/members/"+bob.ID+"/keys", testKey,
		map[string]any{"name": "web"}, &issued)
	if resp.StatusCode != http.StatusCreated || len(issued.APIKey) < 10 || issued.Key.UserID != bob.ID {
		t.Fatalf("issue member key = %d %+v", resp.StatusCode, issued)
	}
	resp.Body.Close()

	// The raw key authenticates as Bob (tenant member), not the owner.
	var me struct {
		User contracts.User `json:"user"`
		Role string         `json:"role"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/me", issued.APIKey, nil, &me)
	if resp.StatusCode != http.StatusOK || me.User.ID != bob.ID || me.Role != "member" {
		t.Fatalf("me with personal key = %d %+v", resp.StatusCode, me)
	}
	resp.Body.Close()

	// Bob can list and create his own keys.
	var keys struct {
		Keys []contracts.UserAPIKey `json:"keys"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/me/keys", issued.APIKey, nil, &keys)
	if resp.StatusCode != http.StatusOK || len(keys.Keys) != 1 {
		t.Fatalf("list keys = %d %+v", resp.StatusCode, keys.Keys)
	}
	resp.Body.Close()
	var mine struct {
		APIKey string               `json:"api_key"`
		Key    contracts.UserAPIKey `json:"key"`
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/me/keys", issued.APIKey,
		map[string]any{"name": "cli"}, &mine)
	if resp.StatusCode != http.StatusCreated || mine.APIKey == "" {
		t.Fatalf("create own key = %d", resp.StatusCode)
	}
	resp.Body.Close()

	// Revoke the issued key; it stops authenticating.
	resp = doJSON(t, http.MethodDelete, srv.URL+"/v1/me/keys/"+issued.Key.ID, issued.APIKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("revoke key = %d", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/me", issued.APIKey, nil, nil)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("revoked key me = %d, want 401", resp.StatusCode)
	}
	resp.Body.Close()

	// New key still works.
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/me", mine.APIKey, nil, &me)
	if resp.StatusCode != http.StatusOK || me.User.ID != bob.ID {
		t.Fatalf("new key me = %d %+v", resp.StatusCode, me)
	}
	resp.Body.Close()
	_ = ctx
}
