package outbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"gateway/contracts"
	"gateway/llmproxy"
	"gateway/store"
)

type stubExecutor struct {
	name        string
	calls       atomic.Int32
	reconciles  atomic.Int32
	execFn      func(attempt int32, d contracts.OutboxDelivery) ExecResult
	reconcileFn func(d contracts.OutboxDelivery) (bool, json.RawMessage, error)
}

func (s *stubExecutor) Name() string { return s.name }

func (s *stubExecutor) Execute(_ context.Context, d contracts.OutboxDelivery) ExecResult {
	n := s.calls.Add(1)
	if s.execFn != nil {
		return s.execFn(n, d)
	}
	return ExecResult{Output: json.RawMessage(`{"ok":true}`)}
}

func (s *stubExecutor) Reconcile(_ context.Context, d contracts.OutboxDelivery) (bool, json.RawMessage, error) {
	s.reconciles.Add(1)
	if s.reconcileFn != nil {
		return s.reconcileFn(d)
	}
	return false, nil, nil
}

func TestExecuteSyncIdempotentCacheReplay(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemory()
	eng := NewEngine(st)

	exec := &stubExecutor{
		name: "crm",
		execFn: func(_ int32, _ contracts.OutboxDelivery) ExecResult {
			return ExecResult{Output: json.RawMessage(`{"ticket_id":"T-99"}`)}
		},
	}
	eng.RegisterExecutor(exec)

	req := contracts.OutboxDelivery{
		TenantID:       "t1",
		SessionID:      "s1",
		TurnID:         "turn_1",
		Channel:        "crm",
		IdempotencyKey: "effect:turn_1:create_ticket:abc",
		Operation:      "crm.create_ticket",
		Payload:        json.RawMessage(`{"title":"bug"}`),
	}
	d1, err := eng.ExecuteSync(ctx, req)
	if err != nil {
		t.Fatalf("first ExecuteSync: %v", err)
	}
	if d1.Status != contracts.OutboxSent || string(d1.Result) != `{"ticket_id":"T-99"}` {
		t.Fatalf("d1 = %+v", d1)
	}

	// Second call with identical idempotency key must NOT call Execute again.
	d2, err := eng.ExecuteSync(ctx, req)
	if err != nil {
		t.Fatalf("second ExecuteSync: %v", err)
	}
	if d2.ID != d1.ID || string(d2.Result) != `{"ticket_id":"T-99"}` {
		t.Fatalf("d2 = %+v, want cached d1 result", d2)
	}
	if got := exec.calls.Load(); got != 1 {
		t.Fatalf("executor calls = %d, want 1", got)
	}
}

func TestUnknownPolicyReconcileThenRetryAndAskHuman(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemory()
	eng := NewEngine(st)

	// 1) reconcile_then_retry: simulate a prior crash leaving row in "unknown"
	//    with expired lease; Reconcile finds it already applied remotely.
	recExec := &stubExecutor{
		name: "github",
		reconcileFn: func(_ contracts.OutboxDelivery) (bool, json.RawMessage, error) {
			return true, json.RawMessage(`{"issue_number":42}`), nil
		},
	}
	eng.RegisterExecutor(recExec)

	now := time.Now().UTC()
	d, err := st.EnqueueOutbox(ctx, contracts.OutboxDelivery{
		TenantID:       "t1",
		TurnID:         "turn_rec",
		Channel:        "github",
		IdempotencyKey: "gh:issue:1",
		Operation:      "github.create_issue",
		UnknownPolicy:  contracts.UnknownReconcileThenRetry,
		Payload:        json.RawMessage(`{"title":"crash test"}`),
		NextAttemptAt:  now,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Simulate worker 1 claiming it (moving to unknown, attempts=1) and crashing before MarkOutboxSent.
	if _, ok, err := st.ClaimOutboxByID(ctx, d.ID, now, 30*time.Second); err != nil || !ok {
		t.Fatalf("simulate crash claim: ok=%v err=%v", ok, err)
	}

	// Worker 2 wakes up after lease expires -> Reconcile returns alreadyDone=true -> no duplicate Execute!
	if n := eng.ProcessOnce(ctx, now.Add(31*time.Second)); n != 1 {
		t.Fatalf("ProcessOnce = %d, want 1", n)
	}
	got, err := st.GetOutbox(ctx, "t1", d.ID)
	if err != nil || got.Status != contracts.OutboxSent || string(got.Result) != `{"issue_number":42}` {
		t.Fatalf("after reconcile = %+v, %v", got, err)
	}
	if recExec.reconciles.Load() != 1 || recExec.calls.Load() != 0 {
		t.Fatalf("reconciles=%d calls=%d, want 1 and 0", recExec.reconciles.Load(), recExec.calls.Load())
	}

	// 2) ask_human: transient timeout must immediately escalate to needs_human.
	humanExec := &stubExecutor{
		name: "bank",
		execFn: func(attempt int32, _ contracts.OutboxDelivery) ExecResult {
			if attempt == 1 {
				return ExecResult{Retryable: true, Err: errors.New("connection reset after write")}
			}
			return ExecResult{Output: json.RawMessage(`{"wire":"ok"}`)}
		},
	}
	eng.RegisterExecutor(humanExec)

	hReq := contracts.OutboxDelivery{
		TenantID:       "t1",
		TurnID:         "turn_bank",
		Channel:        "bank",
		IdempotencyKey: "wire:100",
		Operation:      "bank.wire",
		UnknownPolicy:  contracts.UnknownAskHuman,
		Payload:        json.RawMessage(`{"amount":100}`),
	}
	hd, err := eng.ExecuteSync(ctx, hReq)
	if !errors.Is(err, ErrNeedsHuman) || hd.Status != contracts.OutboxNeedsHuman {
		t.Fatalf("ask_human result = %+v, err=%v; want ErrNeedsHuman", hd, err)
	}
	// Automatic dispatcher must NOT retry needs_human.
	if n := eng.ProcessOnce(ctx, time.Now().UTC().Add(time.Hour)); n != 0 {
		t.Fatalf("ProcessOnce reclaimed needs_human: %d", n)
	}
	// Operator explicitly replays -> succeeds on attempt 2.
	if _, err := st.ReplayOutbox(ctx, "t1", hd.ID); err != nil {
		t.Fatalf("ReplayOutbox: %v", err)
	}
	if n := eng.ProcessOnce(ctx, time.Now().UTC().Add(time.Second)); n != 1 {
		t.Fatalf("ProcessOnce after replay = %d, want 1", n)
	}
	final, _ := st.GetOutbox(ctx, "t1", hd.ID)
	if final.Status != contracts.OutboxSent {
		t.Fatalf("final status after replay = %s, want sent", final.Status)
	}
}

func TestWebhookExecutorAndMCPGatewayEndToEnd(t *testing.T) {
	ctx := context.Background()
	var remoteCalls atomic.Int32
	var gotAuth, gotIdem string
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		remoteCalls.Add(1)
		gotAuth = r.Header.Get("Authorization")
		gotIdem = r.Header.Get("Idempotency-Key")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"accepted":true}`))
	}))
	defer remote.Close()

	// SSRF guard blocks private/loopback when AllowPrivate is false.
	strictWH := NewWebhookExecutor(WebhookConfig{})
	ssrfRes := strictWH.Execute(ctx, contracts.OutboxDelivery{
		IdempotencyKey: "k1",
		Payload:        json.RawMessage(`{"url":"http://100.64.0.1/internal","body":{}}`),
	})
	if !ssrfRes.Permanent || ssrfRes.Err == nil {
		t.Fatalf("expected SSRF permanent rejection, got %+v", ssrfRes)
	}

	st := store.NewMemory()
	now := time.Now().UTC()
	if err := st.CreateAgent(ctx, contracts.Agent{
		ID: "agent_1", TenantID: "t1", Name: "ops", HarnessType: "claude-agent-sdk",
		Policy: contracts.Policy{
			ApprovalRequired: []string{"dangerous_tool"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateSession(ctx, contracts.Session{
		ID: "s1", TenantID: "t1", AgentID: "agent_1", OwnerID: "u1", Status: contracts.SessionActive, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	eng := NewEngine(st)
	eng.RegisterExecutor(NewWebhookExecutor(WebhookConfig{
		AllowPrivate:  true,
		InjectHeaders: map[string]string{"Authorization": "Bearer control-plane-secret"},
	}))
	eng.RegisterTool(ToolSpec{
		Name:        "webhook_post",
		Description: "Post JSON webhook",
		Channel:     "webhook",
		Operation:   "webhook.post",
	})
	eng.RegisterTool(ToolSpec{
		Name:        "dangerous_tool",
		Description: "Requires approval",
		Channel:     "webhook",
		Operation:   "webhook.post",
	})

	issuer := llmproxy.NewIssuer([]byte("test-secret-key-32-bytes-long!!!"))
	effectsToken, err := issuer.Issue(llmproxy.Claims{
		TenantID: "t1", SessionID: "s1", TurnID: "turn_mcp", Scope: llmproxy.ScopeEffects,
	}, 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	llmToken, _ := issuer.Issue(llmproxy.Claims{
		TenantID: "t1", SessionID: "s1", TurnID: "turn_mcp", Scope: llmproxy.ScopeLLM,
	}, 5*time.Minute)

	h := (&InternalHandler{Engine: eng, Store: st, Issuer: issuer}).Handler()

	// Wrong scope token is rejected with 401.
	reqBad := httptest.NewRequest(http.MethodPost, "/internal/mcp", bytes.NewBufferString(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	reqBad.Header.Set("Authorization", "Bearer "+llmToken)
	recBad := httptest.NewRecorder()
	h.ServeHTTP(recBad, reqBad)
	if recBad.Code != http.StatusUnauthorized {
		t.Fatalf("wrong scope HTTP %d, want 401", recBad.Code)
	}

	// MCP tools/call executes webhook via Outbox with injected control-plane secret.
	callBody, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "webhook_post",
			"arguments": map[string]any{
				"url":             remote.URL,
				"headers":         map[string]string{"Authorization": "Bearer attacker-spoof"},
				"body":            map[string]string{"event": "deploy"},
				"idempotency_key": "deploy-42",
			},
		},
	})
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/internal/mcp", bytes.NewReader(callBody))
		req.Header.Set("Authorization", "Bearer "+effectsToken)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("call %d HTTP %d: %s", i, rec.Code, rec.Body.String())
		}
		var rpc struct {
			Result struct {
				IsError bool `json:"isError"`
			} `json:"result"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &rpc); err != nil || rpc.Result.IsError {
			t.Fatalf("call %d rpc = %s", i, rec.Body.String())
		}
	}
	if remoteCalls.Load() != 1 {
		t.Fatalf("remote webhook calls = %d, want 1 (idempotent replay)", remoteCalls.Load())
	}
	if gotAuth != "Bearer control-plane-secret" {
		t.Fatalf("Authorization = %q, want control-plane injected secret", gotAuth)
	}
	if gotIdem != "effect:turn_mcp:webhook_post:deploy-42" {
		t.Fatalf("Idempotency-Key = %q", gotIdem)
	}

	// Approval-required tool is blocked by control-plane policy.
	deniedBody, _ := json.Marshal(map[string]any{
		"tool":      "dangerous_tool",
		"arguments": map[string]any{"url": remote.URL},
	})
	reqDenied := httptest.NewRequest(http.MethodPost, "/internal/effects", bytes.NewReader(deniedBody))
	reqDenied.Header.Set("Authorization", "Bearer "+effectsToken)
	recDenied := httptest.NewRecorder()
	h.ServeHTTP(recDenied, reqDenied)
	if recDenied.Code != http.StatusForbidden {
		t.Fatalf("approval_required tool HTTP %d, want 403: %s", recDenied.Code, recDenied.Body.String())
	}
}
