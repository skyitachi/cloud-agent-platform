package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"gateway/auth"
	"gateway/broker"
	"gateway/contracts"
	"gateway/llmproxy"
	"gateway/outbox"
	"gateway/store"
)

type stubApprovalDispatcher struct {
	mu    sync.Mutex
	calls []string
}

func (d *stubApprovalDispatcher) Dispatch(_, _, turnID string) {
	d.mu.Lock()
	d.calls = append(d.calls, turnID)
	d.mu.Unlock()
}

type stubEffectExec struct {
	mu       sync.Mutex
	executed []contracts.OutboxDelivery
}

func (e *stubEffectExec) Name() string { return "webhook" }

func (e *stubEffectExec) Execute(_ context.Context, d contracts.OutboxDelivery) outbox.ExecResult {
	e.mu.Lock()
	e.executed = append(e.executed, d)
	e.mu.Unlock()
	return outbox.ExecResult{Output: json.RawMessage(`{"status_code":200,"ok":true}`)}
}

func TestApprovalSuspendResumeEndToEndAPI(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemory()
	br := broker.NewMemory()
	disp := &stubApprovalDispatcher{}
	issuer := llmproxy.NewIssuer([]byte("test-secret-key-for-approvals"))

	exec := &stubEffectExec{}
	eng := outbox.NewEngine(st)
	eng.RegisterExecutor(exec)
	eng.RegisterTool(outbox.ToolSpec{
		Name:          "webhook_post",
		Channel:       "webhook",
		Operation:     "webhook.post",
		UnknownPolicy: contracts.UnknownRetrySameKey,
	})

	a := New(st, br)
	a.Dispatcher = disp
	a.OutboxEngine = eng
	a.OutboxNotify = eng.Notify

	authn, err := auth.NewStaticAPIKeys([]auth.KeyEntry{
		{Key: "owner_key", TenantID: "t1", UserID: "u1", Role: "owner"},
		{Key: "viewer_key", TenantID: "t1", UserID: "u2", Role: "viewer"},
		{Key: "other_key", TenantID: "t2", UserID: "u3", Role: "owner"},
	})
	if err != nil {
		t.Fatal(err)
	}
	extHandler := auth.Middleware(authn)(a.Handler())
	intHandler := (&outbox.InternalHandler{Engine: eng, Store: st, Issuer: issuer}).Handler()

	// Seed session, actor, and a suspended turn waiting for effect approval.
	_ = st.CreateSession(ctx, contracts.Session{
		ID: "sess_1", TenantID: "t1", AgentID: "ag_1", OwnerID: "u1", Status: contracts.SessionActive,
	})
	_ = st.CreateActor(ctx, contracts.Actor{
		ID: "act_1", TenantID: "t1", SessionID: "sess_1", AgentID: "ag_1",
		Name: "primary", Role: "primary", IsPrimary: true, Status: contracts.ActorSuspended,
	})
	_ = st.CreateTurn(ctx, contracts.Turn{
		ID: "turn_eff", TenantID: "t1", SessionID: "sess_1", ActorID: "u1",
		ExecutionActorID: "act_1", Status: contracts.TurnWaitingApproval,
	})

	// 1) Sandbox calls POST /internal/approvals with per-turn ScopeEffects token.
	tok, err := issuer.Issue(llmproxy.Claims{
		TenantID: "t1", SessionID: "sess_1", TurnID: "turn_eff", Scope: llmproxy.ScopeEffects,
	}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	createBody := `{"tool_use_id":"toolu_eff1","tool_name":"mcp__platform_effects__webhook_post","tool_input":{"url":"https://example.com/hook","body":{"k":"v"}},"rule":"webhook_post","kind":"effect","reason":"approval required"}`
	reqCreate := httptest.NewRequest(http.MethodPost, "/internal/approvals", bytes.NewBufferString(createBody))
	reqCreate.Header.Set("Authorization", "Bearer "+tok)
	recCreate := httptest.NewRecorder()
	intHandler.ServeHTTP(recCreate, reqCreate)
	if recCreate.Code != http.StatusCreated {
		t.Fatalf("internal create approval HTTP %d: %s", recCreate.Code, recCreate.Body.String())
	}
	var created struct {
		ApprovalID string             `json:"approval_id"`
		Approval   contracts.Approval `json:"approval"`
	}
	_ = json.Unmarshal(recCreate.Body.Bytes(), &created)
	if created.ApprovalID == "" || created.Approval.ToolName != "webhook_post" || created.Approval.Kind != contracts.ApprovalKindEffect {
		t.Fatalf("unexpected created approval: %+v", created)
	}

	// 2) While turn_eff is waiting_approval, submitting another turn to the same actor returns 409.
	reqBlock := httptest.NewRequest(http.MethodPost, "/v1/sessions/sess_1/turns", bytes.NewBufferString(`{"message":{"parts":[{"type":"text","text":"new msg"}]}}`))
	reqBlock.Header.Set("Authorization", "Bearer owner_key")
	recBlock := httptest.NewRecorder()
	extHandler.ServeHTTP(recBlock, reqBlock)
	if recBlock.Code != http.StatusConflict {
		t.Fatalf("expected 409 while waiting_approval, got HTTP %d: %s", recBlock.Code, recBlock.Body.String())
	}

	// 3) Tenant isolation: t2 cannot see or approve t1's approval.
	reqOther := httptest.NewRequest(http.MethodGet, "/v1/approvals", nil)
	reqOther.Header.Set("Authorization", "Bearer other_key")
	recOther := httptest.NewRecorder()
	extHandler.ServeHTTP(recOther, reqOther)
	var otherList struct {
		Approvals []contracts.Approval `json:"approvals"`
	}
	_ = json.Unmarshal(recOther.Body.Bytes(), &otherList)
	if len(otherList.Approvals) != 0 {
		t.Fatalf("t2 saw %d approvals, want 0", len(otherList.Approvals))
	}

	// Viewer cannot approve.
	reqViewer := httptest.NewRequest(http.MethodPost, "/v1/approvals/"+created.ApprovalID+"/approve", nil)
	reqViewer.Header.Set("Authorization", "Bearer viewer_key")
	recViewer := httptest.NewRecorder()
	extHandler.ServeHTTP(recViewer, reqViewer)
	if recViewer.Code != http.StatusForbidden {
		t.Fatalf("viewer approve HTTP %d, want 403", recViewer.Code)
	}

	// 4) Owner approves effect approval -> control plane executes Outbox with exact payload,
	// closes turn_eff, and dispatches resume_turn_id!
	reqApprove := httptest.NewRequest(http.MethodPost, "/v1/approvals/"+created.ApprovalID+"/approve", bytes.NewBufferString(`{"note":"approved for prod"}`))
	reqApprove.Header.Set("Authorization", "Bearer owner_key")
	recApprove := httptest.NewRecorder()
	extHandler.ServeHTTP(recApprove, reqApprove)
	if recApprove.Code != http.StatusOK {
		t.Fatalf("approve HTTP %d: %s", recApprove.Code, recApprove.Body.String())
	}
	var approveResp struct {
		Approval     contracts.Approval        `json:"approval"`
		Delivery     *contracts.OutboxDelivery `json:"delivery"`
		ResumeTurnID string                    `json:"resume_turn_id"`
	}
	_ = json.Unmarshal(recApprove.Body.Bytes(), &approveResp)
	if approveResp.Approval.Status != contracts.ApprovalApproved {
		t.Fatalf("approval status = %s, want approved", approveResp.Approval.Status)
	}
	if approveResp.Delivery == nil || approveResp.Delivery.Status != contracts.OutboxSent {
		t.Fatalf("expected sent outbox delivery, got %+v", approveResp.Delivery)
	}
	if len(exec.executed) != 1 {
		t.Fatalf("expected exactly 1 outbox execution, got %d", len(exec.executed))
	}
	if approveResp.ResumeTurnID == "" {
		t.Fatal("expected resume_turn_id to be created")
	}
	origTurn, _ := st.GetTurn(ctx, "t1", "turn_eff")
	if origTurn.Status != contracts.TurnDone {
		t.Fatalf("original suspended turn status = %s, want done", origTurn.Status)
	}

	// 5) Tool approval + approve binds resume_turn_id so ListApprovalsByResumeTurn returns the grant.
	// First finish the previous resume turn so actor is idle.
	now := time.Now().UTC()
	_ = st.UpdateTurnStatus(ctx, "t1", approveResp.ResumeTurnID, contracts.TurnDone, &now)
	_ = st.CreateTurn(ctx, contracts.Turn{
		ID: "turn_tool", TenantID: "t1", SessionID: "sess_1", ActorID: "u1",
		ExecutionActorID: "act_1", Status: contracts.TurnWaitingApproval,
	})
	toolApr, err := st.CreateApproval(ctx, contracts.Approval{
		TenantID: "t1", SessionID: "sess_1", TurnID: "turn_tool", ExecutionActorID: "act_1",
		ToolUseID: "toolu_bash1", ToolName: "Bash",
		ToolInput: json.RawMessage(`{"command":"git push origin main"}`),
		Rule:      "Bash(git push)", Kind: contracts.ApprovalKindTool,
	})
	if err != nil {
		t.Fatal(err)
	}
	reqApproveTool := httptest.NewRequest(http.MethodPost, "/v1/approvals/"+toolApr.ID+"/approve", bytes.NewBufferString(`{"note":"push ok"}`))
	reqApproveTool.Header.Set("Authorization", "Bearer owner_key")
	recApproveTool := httptest.NewRecorder()
	extHandler.ServeHTTP(recApproveTool, reqApproveTool)
	if recApproveTool.Code != http.StatusOK {
		t.Fatalf("approve tool HTTP %d: %s", recApproveTool.Code, recApproveTool.Body.String())
	}
	var toolResp struct {
		ResumeTurnID string `json:"resume_turn_id"`
	}
	_ = json.Unmarshal(recApproveTool.Body.Bytes(), &toolResp)
	grants, err := st.ListApprovalsByResumeTurn(ctx, "t1", toolResp.ResumeTurnID)
	if err != nil || len(grants) != 1 || grants[0].ID != toolApr.ID {
		t.Fatalf("expected 1 tool grant for resume turn %s, got (%+v, %v)", toolResp.ResumeTurnID, grants, err)
	}

	// 6) Interrupting a waiting_approval turn cancels its pending approval.
	_ = st.UpdateTurnStatus(ctx, "t1", toolResp.ResumeTurnID, contracts.TurnDone, &now)
	_ = st.CreateTurn(ctx, contracts.Turn{
		ID: "turn_int", TenantID: "t1", SessionID: "sess_1", ActorID: "u1",
		ExecutionActorID: "act_1", Status: contracts.TurnWaitingApproval,
	})
	intApr, _ := st.CreateApproval(ctx, contracts.Approval{
		TenantID: "t1", SessionID: "sess_1", TurnID: "turn_int", ExecutionActorID: "act_1",
		ToolUseID: "toolu_int", ToolName: "Bash", ToolInput: json.RawMessage(`{"command":"rm -rf /tmp/x"}`),
		Kind: contracts.ApprovalKindTool,
	})
	reqInt := httptest.NewRequest(http.MethodPost, "/v1/sessions/sess_1/interrupt", nil)
	reqInt.Header.Set("Authorization", "Bearer owner_key")
	recInt := httptest.NewRecorder()
	extHandler.ServeHTTP(recInt, reqInt)
	if recInt.Code != http.StatusAccepted {
		t.Fatalf("interrupt waiting_approval HTTP %d: %s", recInt.Code, recInt.Body.String())
	}
	gotIntApr, _ := st.GetApproval(ctx, "t1", intApr.ID)
	if gotIntApr.Status != contracts.ApprovalCanceled {
		t.Fatalf("interrupted approval status = %s, want canceled", gotIntApr.Status)
	}
}
