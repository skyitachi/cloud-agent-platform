package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"gateway/contracts"
	"gateway/store"
)

func TestSessionForkAndAudit(t *testing.T) {
	srv, st, _, _ := newWorkspaceTestServer(t)
	ctx := context.Background()

	var ws struct {
		Workspace contracts.Workspace `json:"workspace"`
	}
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/workspaces", testKey,
		map[string]any{"name": "Fork Source", "slug": "fork-source"}, &ws)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create workspace = %d", resp.StatusCode)
	}
	resp.Body.Close()

	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/workspaces/"+ws.Workspace.ID+"/files/a.txt", strings.NewReader("hello"))
	req.Header.Set("X-API-Key", testKey)
	up, err := http.DefaultClient.Do(req)
	if err != nil || up.StatusCode != http.StatusCreated {
		t.Fatalf("upload = %v %d", err, up.StatusCode)
	}
	up.Body.Close()

	var created contracts.CreateSessionResponse
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions", testKey,
		contracts.CreateSessionRequest{AgentID: "agent_1", Title: "source", WorkspaceID: ws.Workspace.ID}, &created)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create session = %d", resp.StatusCode)
	}
	resp.Body.Close()

	// Submit + interrupt so the session has history and no active turn.
	var sub contracts.SubmitTurnResponse
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/turns", testKey,
		contracts.SubmitTurnRequest{ClientMsgID: "f1", Message: contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "hello fork"}}}}, &sub)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("submit = %d", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/interrupt", testKey, nil, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("interrupt = %d", resp.StatusCode)
	}
	resp.Body.Close()

	var forked struct {
		SessionID   string `json:"session_id"`
		WorkspaceID string `json:"workspace_id"`
		Title       string `json:"title"`
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/fork", testKey, map[string]any{}, &forked)
	if resp.StatusCode != http.StatusCreated || forked.SessionID == "" || forked.SessionID == created.SessionID || forked.WorkspaceID == ws.Workspace.ID {
		t.Fatalf("fork session = %d %+v", resp.StatusCode, forked)
	}
	resp.Body.Close()

	// History is copied, with new message/turn ids.
	msgs, err := st.ListMessages(ctx, "tenant_t", forked.SessionID, 10)
	if err != nil || len(msgs) != 1 || msgs[0].Parts[0].Text != "hello fork" || msgs[0].TurnID == sub.TurnID {
		t.Fatalf("forked messages = %+v, %v", msgs, err)
	}
	// Workspace files are available in the forked workspace.
	req, _ = http.NewRequest(http.MethodGet, srv.URL+"/v1/workspaces/"+forked.WorkspaceID+"/files/a.txt", nil)
	req.Header.Set("X-API-Key", testKey)
	dl, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(dl.Body)
	dl.Body.Close()
	if dl.StatusCode != http.StatusOK || string(body) != "hello" {
		t.Fatalf("forked workspace file = %d %q", dl.StatusCode, body)
	}

	// Audit entries were written for workspace.create, turn.submit, session.fork.
	var audit struct {
		Entries []contracts.AuditEntry `json:"entries"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/audit", testKey, nil, &audit)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("audit = %d", resp.StatusCode)
	}
	resp.Body.Close()
	actions := map[string]bool{}
	for _, e := range audit.Entries {
		actions[e.Action] = true
	}
	for _, want := range []string{"workspace.create", "workspace.upload", "turn.submit", "turn.interrupt", "session.fork"} {
		if !actions[want] {
			t.Fatalf("audit missing %s: %+v", want, actions)
		}
	}
}

func TestUsageLedger(t *testing.T) {
	srv, st, _, _ := newWorkspaceTestServer(t)
	ctx := context.Background()

	var created contracts.CreateSessionResponse
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/sessions", testKey,
		contracts.CreateSessionRequest{AgentID: "agent_1", Title: "usage"}, &created)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create session = %d", resp.StatusCode)
	}
	resp.Body.Close()
	var sub contracts.SubmitTurnResponse
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/turns", testKey,
		contracts.SubmitTurnRequest{ClientMsgID: "u1", Message: contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "hi"}}}}, &sub)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("submit = %d", resp.StatusCode)
	}
	resp.Body.Close()

	// Complete the turn with usage via the store (runtime normally does this).
	if err := st.CommitTurn(ctx, store.TurnCommit{
		TenantID: "tenant_t", SessionID: created.SessionID, TurnID: sub.TurnID,
		Status: contracts.TurnDone, AgentID: "agent_1", Model: "deepseek-flash",
		Usage: &contracts.UsageRecord{InputTokens: 120, OutputTokens: 30, CacheReadTokens: 5},
	}); err != nil {
		t.Fatalf("CommitTurn: %v", err)
	}

	var out struct {
		Records []contracts.UsageRecord `json:"records"`
		Totals  contracts.UsageTotals   `json:"totals"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/usage?session_id="+created.SessionID, testKey, nil, &out)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("usage = %d", resp.StatusCode)
	}
	raw, _ := json.Marshal(out)
	resp.Body.Close()
	if len(out.Records) != 1 || out.Records[0].InputTokens != 120 || out.Records[0].OutputTokens != 30 ||
		out.Records[0].Model != "deepseek-flash" || out.Totals.InputTokens != 120 || out.Totals.Records != 1 {
		t.Fatalf("usage response = %s", raw)
	}
}
