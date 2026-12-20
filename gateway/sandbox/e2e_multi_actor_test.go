package sandboxmanager

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gateway/api"
	"gateway/auth"
	"gateway/broker"
	"gateway/contracts"
	"gateway/directory"
	"gateway/llmproxy"
	"gateway/runtime"
	"gateway/snapshot"
	"gateway/store"
	"gateway/workspace"
)

type e2eStack struct {
	st      *store.Memory
	dir     *directory.Memory
	br      *broker.Memory
	wsStore *workspace.Local
	snaps   *snapshot.Local
	rt      *multiActorRuntime
	mgr     *Manager
	srv     *httptest.Server
	apiKey  string
}

func newE2EStack(t *testing.T, barrierN int, failContains string) *e2eStack {
	t.Helper()
	st := store.NewMemory()
	dir := directory.NewMemory()
	br := broker.NewMemory()
	wsStore, err := workspace.NewLocal(t.TempDir())
	if err != nil {
		t.Fatalf("workspace.NewLocal: %v", err)
	}
	snaps, err := snapshot.NewLocal(t.TempDir())
	if err != nil {
		t.Fatalf("snapshot.NewLocal: %v", err)
	}

	ctx := context.Background()
	now := time.Now().UTC()
	coder := contracts.Agent{
		ID: "agent_coder", TenantID: "tenant_e2e", Name: "Coder",
		HarnessType: "claude-agent-sdk", Model: "model-coder", SystemPrompt: "You code.",
		RuntimeClass: contracts.RuntimeClassGVisor, DefaultFidelity: contracts.FidelityRootfs,
		CreatedAt: now, UpdatedAt: now,
	}
	reviewer := contracts.Agent{
		ID: "agent_reviewer", TenantID: "tenant_e2e", Name: "Reviewer",
		HarnessType: "claude-agent-sdk", Model: "model-reviewer", SystemPrompt: "You review.",
		RuntimeClass: contracts.RuntimeClassGVisor, DefaultFidelity: contracts.FidelityRootfs,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := dir.CreateAgent(ctx, coder); err != nil {
		t.Fatalf("dir.CreateAgent coder: %v", err)
	}
	if err := dir.CreateAgent(ctx, reviewer); err != nil {
		t.Fatalf("dir.CreateAgent reviewer: %v", err)
	}
	if err := st.CreateAgent(ctx, coder); err != nil {
		t.Fatalf("st.CreateAgent coder: %v", err)
	}
	if err := st.CreateAgent(ctx, reviewer); err != nil {
		t.Fatalf("st.CreateAgent reviewer: %v", err)
	}

	rt := newMultiActorRuntime(barrierN)
	rt.failContains = failContains
	t.Cleanup(rt.srv.Close)

	prov := &fakeProvider{
		factory: func(seq int) *fakeSandbox {
			return &fakeSandbox{
				claim:      fmt.Sprintf("e2e-claim-%d", seq),
				name:       fmt.Sprintf("e2e-sb-%d", seq),
				pod:        fmt.Sprintf("e2e-pod-%d", seq),
				serviceURL: rt.srv.URL,
				homeData:   []byte(fmt.Sprintf("home-%d", seq)),
			}
		},
	}
	mgr := newWithProvider(prov, st, br, Config{
		Pool:          "claude-sandbox-pool-gvisor",
		Namespace:     "default",
		Harness:       "claude-agent-sdk",
		TurnTimeout:   30 * time.Second,
		MaxConcurrent: 4,
		Snapshots:     snaps,
		Workspaces:    wsStore,
		WorkspaceURL:  "http://gateway.local",
		Issuer:        llmproxy.NewIssuer([]byte("e2e-secret")),
		HolderID:      "gw-e2e",
	})
	t.Cleanup(func() { mgr.CloseWarm(context.Background()) })

	pools, err := runtime.NewPoolRegistry([]runtime.PoolSpec{
		{Name: "claude-sandbox-pool-gvisor", RuntimeClass: contracts.RuntimeClassGVisor, HarnessType: "*", Mode: runtime.ModeNative},
	}, runtime.Options{
		Namespace:           "default",
		DefaultRuntimeClass: contracts.RuntimeClassGVisor,
		DefaultFidelity:     contracts.FidelityRootfs,
	})
	if err != nil {
		t.Fatalf("NewPoolRegistry: %v", err)
	}

	a := api.New(st, br)
	a.Directory = dir
	a.Workspaces = wsStore
	a.Snapshots = snaps
	a.Dispatcher = mgr
	a.Pools = pools
	a.DefaultRuntimeClass = contracts.RuntimeClassGVisor
	a.DefaultFidelity = contracts.FidelityRootfs
	a.Harness = "claude-agent-sdk"

	const apiKey = "e2e-static-key"
	authr, err := auth.NewStaticAPIKeys([]auth.KeyEntry{
		{Key: apiKey, TenantID: "tenant_e2e", UserID: "user_e2e", Role: "owner"},
	})
	if err != nil {
		t.Fatalf("NewStaticAPIKeys: %v", err)
	}
	srv := httptest.NewServer(auth.Middleware(authr)(a.TenantMiddleware(a.Handler())))
	t.Cleanup(srv.Close)

	return &e2eStack{
		st: st, dir: dir, br: br, wsStore: wsStore, snaps: snaps,
		rt: rt, mgr: mgr, srv: srv, apiKey: apiKey,
	}
}

func (e *e2eStack) doJSON(t *testing.T, method, path string, body any, wantCode int, out any) {
	t.Helper()
	var rdr *bytes.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal %s %s: %v", method, path, err)
		}
		rdr = bytes.NewReader(b)
	} else {
		rdr = bytes.NewReader(nil)
	}
	req, err := http.NewRequest(method, e.srv.URL+path, rdr)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("X-API-Key", e.apiKey)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != wantCode {
		var raw bytes.Buffer
		_, _ = raw.ReadFrom(resp.Body)
		t.Fatalf("%s %s status=%d want %d body=%s", method, path, resp.StatusCode, wantCode, raw.String())
	}
	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			t.Fatalf("decode %s %s: %v", method, path, err)
		}
	}
}

func TestE2EMultiActorSessionParallelOrchestration(t *testing.T) {
	e := newE2EStack(t, 2, "")

	// 1. Create a chat session (creates primary actor on agent_coder).
	var sessResp contracts.CreateSessionResponse
	e.doJSON(t, http.MethodPost, "/v1/sessions", contracts.CreateSessionRequest{
		AgentID: "agent_coder",
		Title:   "Parallel E2E",
	}, http.StatusCreated, &sessResp)
	if sessResp.SessionID == "" || sessResp.ActorID == "" || sessResp.WorkspaceID == "" {
		t.Fatalf("unexpected create session response: %+v", sessResp)
	}

	// 2. Add a second specialist actor in the SAME session with a forked workspace.
	var addActorResp struct {
		Actor     contracts.Actor      `json:"actor"`
		Workspace *contracts.Workspace `json:"workspace"`
	}
	e.doJSON(t, http.MethodPost, "/v1/sessions/"+sessResp.SessionID+"/actors", contracts.CreateActorRequest{
		AgentID:       "agent_reviewer",
		Name:          "reviewer",
		Role:          "reviewer",
		ForkWorkspace: true,
	}, http.StatusCreated, &addActorResp)
	if addActorResp.Actor.ID == "" || addActorResp.Actor.WorkspaceID == "" || addActorResp.Actor.WorkspaceID == sessResp.WorkspaceID {
		t.Fatalf("expected forked workspace for specialist actor, got %+v", addActorResp)
	}

	// Release barrier as soon as both turns enter the runtime simultaneously.
	barrierPassed := make(chan bool, 1)
	go func() {
		for i := 0; i < 2; i++ {
			select {
			case <-e.rt.barrierStarted:
			case <-time.After(10 * time.Second):
				barrierPassed <- false
				close(e.rt.barrierRelease)
				return
			}
		}
		barrierPassed <- true
		close(e.rt.barrierRelease)
	}()

	// 3. Fan out an orchestration targeting BOTH actors concurrently with wait=true.
	var orchResp struct {
		Orchestration contracts.ActorOrchestration `json:"orchestration"`
	}
	e.doJSON(t, http.MethodPost, "/v1/sessions/"+sessResp.SessionID+"/orchestrations", contracts.CreateOrchestrationRequest{
		Title: "Parallel code + review",
		Wait:  true,
		Tasks: []contracts.OrchestrationTaskSpec{
			{Name: "code", ActorID: sessResp.ActorID, Prompt: "implement feature"},
			{Name: "review", ActorID: addActorResp.Actor.ID, Prompt: "review architecture"},
		},
	}, http.StatusOK, &orchResp)

	if ok := <-barrierPassed; !ok {
		t.Fatalf("expected both actors in the same session to run in parallel (barrier timed out)")
	}
	if e.rt.maxActive.Load() < 2 {
		t.Fatalf("max concurrent runtime calls = %d, want >= 2", e.rt.maxActive.Load())
	}
	if orchResp.Orchestration.Status != contracts.OrchestrationCompleted {
		t.Fatalf("orchestration status = %s, want completed (%+v)", orchResp.Orchestration.Status, orchResp.Orchestration)
	}
	if len(orchResp.Orchestration.Tasks) != 2 {
		t.Fatalf("tasks len = %d, want 2", len(orchResp.Orchestration.Tasks))
	}
	for _, tk := range orchResp.Orchestration.Tasks {
		if tk.Status != contracts.TurnDone || !strings.Contains(tk.Output, "reply:") {
			t.Fatalf("unexpected task result: %+v", tk)
		}
	}

	// Verify session GET exposes both legacy `actor` and multi-actor `actors`.
	var getSess struct {
		Actor  *contracts.Actor  `json:"actor"`
		Actors []contracts.Actor `json:"actors"`
	}
	e.doJSON(t, http.MethodGet, "/v1/sessions/"+sessResp.SessionID, nil, http.StatusOK, &getSess)
	if getSess.Actor == nil || getSess.Actor.ID != sessResp.ActorID || len(getSess.Actors) != 2 {
		t.Fatalf("getSession actors mismatch: primary=%+v actors=%+v", getSess.Actor, getSess.Actors)
	}

	// Verify both workspaces committed independently to version 1.
	ctx := context.Background()
	ws1, err := e.st.GetWorkspace(ctx, "tenant_e2e", sessResp.WorkspaceID)
	if err != nil || ws1.CurrentVersion != 1 {
		t.Fatalf("primary workspace version=%d err=%v, want 1", ws1.CurrentVersion, err)
	}
	ws2, err := e.st.GetWorkspace(ctx, "tenant_e2e", addActorResp.Actor.WorkspaceID)
	if err != nil || ws2.CurrentVersion != 1 {
		t.Fatalf("specialist workspace version=%d err=%v, want 1", ws2.CurrentVersion, err)
	}
}

func TestE2EStandaloneActorInvokeForkAndPartialFailure(t *testing.T) {
	e := newE2EStack(t, 0, "TRIGGER_BOOM")

	// 1. Create a standalone (sessionless) actor.
	var created struct {
		Actor contracts.Actor `json:"actor"`
	}
	e.doJSON(t, http.MethodPost, "/v1/actors", contracts.CreateActorRequest{
		AgentID: "agent_coder",
		Name:    "headless-runner",
		Role:    "eval",
	}, http.StatusCreated, &created)
	if created.Actor.ID == "" || created.Actor.SessionID != "" {
		t.Fatalf("expected standalone actor with empty session_id, got %+v", created.Actor)
	}

	// 2. Invoke it directly via POST /v1/actors/{id}/turns.
	var turnResp struct {
		TurnID    string `json:"turn_id"`
		ActorID   string `json:"actor_id"`
		SessionID string `json:"session_id"`
	}
	e.doJSON(t, http.MethodPost, "/v1/actors/"+created.Actor.ID+"/turns", contracts.SubmitTurnRequest{
		Message: contracts.Message{
			Role:  contracts.RoleUser,
			Parts: []contracts.Part{{Type: contracts.PartText, Text: "hello standalone"}},
		},
	}, http.StatusAccepted, &turnResp)
	if turnResp.TurnID == "" || turnResp.ActorID != created.Actor.ID || turnResp.SessionID == "" {
		t.Fatalf("unexpected actor turn response: %+v", turnResp)
	}

	// Poll GET /v1/turns/{id} until done.
	deadline := time.Now().Add(10 * time.Second)
	var turnGet struct {
		Turn     contracts.Turn      `json:"turn"`
		Messages []contracts.Message `json:"messages"`
	}
	for time.Now().Before(deadline) {
		e.doJSON(t, http.MethodGet, "/v1/turns/"+turnResp.TurnID, nil, http.StatusOK, &turnGet)
		if turnGet.Turn.Status == contracts.TurnDone {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if turnGet.Turn.Status != contracts.TurnDone {
		t.Fatalf("standalone turn status = %s, want done", turnGet.Turn.Status)
	}
	if len(turnGet.Messages) < 2 {
		t.Fatalf("expected user + assistant messages, got %+v", turnGet.Messages)
	}

	// Backing standalone session must NOT appear in GET /v1/sessions.
	var listSess struct {
		Sessions []contracts.Session `json:"sessions"`
	}
	e.doJSON(t, http.MethodGet, "/v1/sessions", nil, http.StatusOK, &listSess)
	if len(listSess.Sessions) != 0 {
		t.Fatalf("expected backing standalone session hidden from GET /v1/sessions, got %+v", listSess.Sessions)
	}

	// 3. Fork the standalone actor into another standalone actor.
	var forked struct {
		Actor contracts.Actor `json:"actor"`
	}
	e.doJSON(t, http.MethodPost, "/v1/actors/"+created.Actor.ID+"/fork", contracts.ForkActorRequest{
		Standalone: true,
		Name:       "headless-fork",
	}, http.StatusCreated, &forked)
	if forked.Actor.ID == "" || forked.Actor.SessionID != "" || forked.Actor.ParentActorID != created.Actor.ID {
		t.Fatalf("unexpected forked standalone actor: %+v", forked.Actor)
	}

	// 4. Standalone orchestration with 1 success + 1 failure -> partial_failed, preserving exact error string.
	var orchResp struct {
		Orchestration contracts.ActorOrchestration `json:"orchestration"`
	}
	e.doJSON(t, http.MethodPost, "/v1/orchestrations", contracts.CreateOrchestrationRequest{
		Title: "Standalone partial failure",
		Wait:  true,
		Tasks: []contracts.OrchestrationTaskSpec{
			{Name: "ok-task", ActorID: created.Actor.ID, Prompt: "normal work"},
			{Name: "bad-task", ActorID: forked.Actor.ID, Prompt: "TRIGGER_BOOM"},
		},
	}, http.StatusOK, &orchResp)
	if orchResp.Orchestration.Status != contracts.OrchestrationPartialFailed {
		t.Fatalf("orchestration status = %s, want partial_failed", orchResp.Orchestration.Status)
	}

	// Re-fetch via GET /v1/orchestrations/{id} and ensure the specific error wasn't clobbered to generic "turn failed".
	var fetched struct {
		Orchestration contracts.ActorOrchestration `json:"orchestration"`
	}
	e.doJSON(t, http.MethodGet, "/v1/orchestrations/"+orchResp.Orchestration.ID, nil, http.StatusOK, &fetched)
	var sawSpecificErr bool
	for _, tk := range fetched.Orchestration.Tasks {
		if tk.Name == "bad-task" {
			if tk.Status != contracts.TurnFailed {
				t.Fatalf("bad-task status = %s, want failed", tk.Status)
			}
			if strings.Contains(tk.Error, "mock failure for TRIGGER_BOOM") {
				sawSpecificErr = true
			}
		}
	}
	if !sawSpecificErr {
		t.Fatalf("expected GET /v1/orchestrations/{id} to preserve specific runtime error, got tasks=%+v", fetched.Orchestration.Tasks)
	}
}
