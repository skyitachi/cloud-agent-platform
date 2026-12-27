package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"gateway/auth"
	"gateway/broker"
	"gateway/contracts"
	"gateway/directory"
	"gateway/planner"
	"gateway/runtime"
	"gateway/store"
	"gateway/workspace"
)

type stubPlanner struct {
	mu    sync.Mutex
	calls []planner.Input
	plan  planner.Plan
	err   error
}

func (s *stubPlanner) Plan(_ context.Context, in planner.Input) (planner.Plan, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, in)
	if s.err != nil {
		return planner.Plan{}, s.err
	}
	return s.plan, nil
}

func (s *stubPlanner) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

func newAutoTestServer(t *testing.T, disp Dispatcher, pl planner.Planner) (*httptest.Server, store.Store, *directory.Memory) {
	t.Helper()
	st := store.NewMemory()
	br := broker.NewMemory()
	wsStore, err := workspace.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir := directory.NewMemory()
	pools := append(m1Pools(), runtime.PoolSpec{
		Name: "claude-sandbox-pool-holder", RuntimeClass: "*",
		HarnessType: "*", Mode: runtime.ModeHolder, SupportsMemorySnapshot: true,
	})
	reg, err := runtime.NewPoolRegistry(pools, runtime.Options{
		DefaultRuntimeClass: "gvisor", DefaultFidelity: "rootfs", AllowRunc: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	a := New(st, br)
	a.Workspaces = wsStore
	a.Directory = dir
	a.Pools = reg
	a.DefaultRuntimeClass = reg.DefaultRuntimeClass()
	a.DefaultFidelity = reg.DefaultFidelity()
	a.AllowRunc = reg.AllowRunc()
	a.Harness = "claude-agent-sdk"
	a.AutoPlanner = pl
	a.AutoPlannerTimeout = 2 * time.Second
	if md, ok := disp.(*mockDispatcher); ok && md.store == nil {
		md.store = st
	}
	a.Dispatcher = disp
	authr, err := auth.NewStaticAPIKeys([]auth.KeyEntry{
		{Key: testKey, TenantID: "tenant_t", UserID: "user_owner", Role: "owner"},
		{Key: "editor-key", TenantID: "tenant_t", UserID: "user_editor", Role: "editor"},
		{Key: "viewer-key", TenantID: "tenant_t", UserID: "user_viewer", Role: "viewer"},
	})
	if err != nil {
		t.Fatal(err)
	}
	h := auth.Middleware(authr)(a.TenantMiddleware(a.Handler()))
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv, st, dir
}

func postAutoTurn(t *testing.T, base, sessionID, key, text string, out any) *http.Response {
	t.Helper()
	return doJSON(t, http.MethodPost, base+"/v1/sessions/"+sessionID+"/auto-turns", key, contracts.AutoTurnRequest{
		ClientMsgID: "auto-" + store.NewID()[:8],
		Message:     contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: text}}},
	}, out)
}

func TestAutoTurnSingleFallback(t *testing.T) {
	disp := &mockDispatcher{}
	pl := &stubPlanner{plan: planner.Plan{Orchestrate: false, Reason: "simple question"}}
	srv, st, _ := newAutoTestServer(t, disp, pl)
	created := createSession(t, srv.URL)

	var out contracts.AutoTurnResponse
	resp := postAutoTurn(t, srv.URL, created.SessionID, testKey, "1+1 等于几？", &out)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("auto turn = %d", resp.StatusCode)
	}
	resp.Body.Close()
	if out.Mode != contracts.AutoTurnModeSingle || out.TurnID == "" || out.ActorID != created.ActorID ||
		out.Status != contracts.TurnQueued || out.Seq == 0 || out.Reason != "simple question" {
		t.Fatalf("auto response = %+v", out)
	}
	if pl.callCount() != 1 || pl.calls[0].Message != "1+1 等于几？" {
		t.Fatalf("planner calls = %+v", pl.calls)
	}
	primary, err := st.GetActor(context.Background(), "tenant_t", created.ActorID)
	if err != nil || primary.IsPrimary != true {
		t.Fatalf("primary = %+v err=%v", primary, err)
	}
	turn, err := st.GetTurn(context.Background(), "tenant_t", out.TurnID)
	if err != nil || turn.ExecutionActorID != created.ActorID {
		t.Fatalf("turn = %+v err=%v", turn, err)
	}
	if disp.dispatchedCount() != 1 {
		t.Fatalf("dispatched = %d", disp.dispatchedCount())
	}
}

func TestAutoTurnPlannerOrchestration(t *testing.T) {
	disp := &mockDispatcher{}
	forkFalse := false
	pl := &stubPlanner{plan: planner.Plan{
		Orchestrate: true,
		Title:       "parallel research",
		Reason:      "independent areas",
		Tasks: []planner.Task{
			{Name: "scanner", Role: "researcher", Prompt: "scan repo"},
			{Name: "tester", Prompt: "run tests", ForkWorkspace: &forkFalse},
		},
	}}
	srv, st, _ := newAutoTestServer(t, disp, pl)
	created := createSession(t, srv.URL)
	ctx := context.Background()
	sess, _ := st.GetSession(ctx, "tenant_t", created.SessionID)

	var out contracts.AutoTurnResponse
	resp := postAutoTurn(t, srv.URL, created.SessionID, testKey, "请并行扫描仓库并运行测试", &out)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("auto orchestration = %d", resp.StatusCode)
	}
	resp.Body.Close()
	if out.Mode != contracts.AutoTurnModeOrchestration || out.Orchestration == nil {
		t.Fatalf("auto response = %+v", out)
	}
	orch := out.Orchestration
	if orch.Title != "parallel research" || orch.SessionID != created.SessionID || orch.CreatedBy != "user_owner" ||
		orch.Status != contracts.OrchestrationRunning || len(orch.Tasks) != 2 || out.Reason != "independent areas" {
		t.Fatalf("orchestration = %+v", orch)
	}
	if !strings.Contains(string(orch.Metadata), `"auto_planner"`) {
		t.Fatalf("metadata = %s", orch.Metadata)
	}
	t0, t1 := orch.Tasks[0], orch.Tasks[1]
	if t0.Name != "scanner" || t0.Role != "researcher" || t0.ActorID == "" || t1.Name != "tester" || t1.Role != "worker" ||
		t0.ActorID == t1.ActorID || t0.ActorID == created.ActorID {
		t.Fatalf("tasks = %+v", orch.Tasks)
	}
	if t0.WorkspaceID == "" || t0.WorkspaceID == sess.WorkspaceID {
		t.Fatalf("task0 workspace = %q session=%q", t0.WorkspaceID, sess.WorkspaceID)
	}
	if t1.WorkspaceID != sess.WorkspaceID {
		t.Fatalf("task1 workspace = %q want shared %q", t1.WorkspaceID, sess.WorkspaceID)
	}
	a0, _ := st.GetActor(ctx, "tenant_t", t0.ActorID)
	a1, _ := st.GetActor(ctx, "tenant_t", t1.ActorID)
	if a0.ParentActorID != created.ActorID || a0.SessionID != created.SessionID ||
		a1.ParentActorID != created.ActorID || a1.SessionID != created.SessionID {
		t.Fatalf("actors a0=%+v a1=%+v", a0, a1)
	}
	if disp.dispatchedCount() != 2 {
		t.Fatalf("dispatched = %d", disp.dispatchedCount())
	}
	audit, _ := st.ListAudit(ctx, "tenant_t", 100)
	foundAuto := false
	for _, e := range audit {
		if e.Action == "turn.auto_orchestrate" && e.Target == orch.ID {
			foundAuto = true
		}
	}
	if !foundAuto {
		t.Fatalf("turn.auto_orchestrate audit missing")
	}
	var got struct {
		Orchestration contracts.ActorOrchestration `json:"orchestration"`
	}
	r2 := doJSON(t, http.MethodGet, srv.URL+"/v1/orchestrations/"+orch.ID, testKey, nil, &got)
	if r2.StatusCode != http.StatusOK || got.Orchestration.ID != orch.ID {
		t.Fatalf("get orchestration = %d %+v", r2.StatusCode, got.Orchestration)
	}
	r2.Body.Close()
}

func TestAutoTurnExplicitParallelCommand(t *testing.T) {
	disp := &mockDispatcher{}
	pl := &stubPlanner{err: errors.New("planner should not be called")}
	srv, st, _ := newAutoTestServer(t, disp, pl)
	created := createSession(t, srv.URL)

	var out contracts.AutoTurnResponse
	resp := postAutoTurn(t, srv.URL, created.SessionID, testKey, "/parallel\nfirst task\nsecond task", &out)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("explicit parallel = %d", resp.StatusCode)
	}
	resp.Body.Close()
	if out.Mode != contracts.AutoTurnModeOrchestration || out.Orchestration == nil || len(out.Orchestration.Tasks) != 2 {
		t.Fatalf("explicit response = %+v", out)
	}
	if pl.callCount() != 0 {
		t.Fatalf("planner called %d times for explicit command", pl.callCount())
	}
	if !strings.Contains(out.Reason, "explicit /parallel command") {
		t.Fatalf("reason = %q", out.Reason)
	}
	if !strings.Contains(string(out.Orchestration.Metadata), `"explicit_command"`) {
		t.Fatalf("metadata = %s", out.Orchestration.Metadata)
	}
	ctx := context.Background()
	for i, want := range []string{"first task", "second task"} {
		task := out.Orchestration.Tasks[i]
		msgs, _ := st.ListMessagesByTurn(ctx, "tenant_t", task.SessionID, task.TurnID)
		if len(msgs) != 1 || msgs[0].Parts[0].Text != want {
			t.Fatalf("task %d messages = %+v", i, msgs)
		}
	}
	if out.Orchestration.Tasks[0].WorkspaceID == out.Orchestration.Tasks[1].WorkspaceID {
		t.Fatalf("explicit tasks should fork separate workspaces: %+v", out.Orchestration.Tasks)
	}

	// Pipe-separated form.
	var out2 contracts.AutoTurnResponse
	resp = postAutoTurn(t, srv.URL, created.SessionID, testKey, "/orchestrate alpha | beta", &out2)
	if resp.StatusCode != http.StatusAccepted || out2.Orchestration == nil || len(out2.Orchestration.Tasks) != 2 {
		t.Fatalf("explicit semicolon = %d %+v", resp.StatusCode, out2)
	}
	resp.Body.Close()

	// Invalid explicit command: no turn or orchestration is created.
	before := disp.dispatchedCount()
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/auto-turns", testKey, contracts.AutoTurnRequest{
		Message: contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "/parallel only one"}}},
	}, nil)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("single explicit task = %d, want 400", resp.StatusCode)
	}
	resp.Body.Close()
	if disp.dispatchedCount() != before {
		t.Fatalf("invalid explicit command dispatched turns")
	}
	var list struct {
		Orchestrations []contracts.ActorOrchestration `json:"orchestrations"`
	}
	r := doJSON(t, http.MethodGet, srv.URL+"/v1/orchestrations?session_id="+created.SessionID, testKey, nil, &list)
	if r.StatusCode != http.StatusOK || len(list.Orchestrations) != 2 {
		t.Fatalf("orchestration count after invalid command = %d %+v", len(list.Orchestrations), list.Orchestrations)
	}
	r.Body.Close()
}

func TestAutoTurnPlannerErrorAndInvalidPlansFallbackSingle(t *testing.T) {
	cases := []struct {
		name string
		pl   *stubPlanner
	}{
		{name: "planner error", pl: &stubPlanner{err: errors.New("boom")}},
		{name: "single task plan", pl: &stubPlanner{plan: planner.Plan{Orchestrate: true, Tasks: []planner.Task{{Prompt: "only"}}}}},
		{name: "too many tasks", pl: &stubPlanner{plan: planner.Plan{Orchestrate: true, Tasks: make21Tasks()}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			disp := &mockDispatcher{}
			srv, st, _ := newAutoTestServer(t, disp, tc.pl)
			created := createSession(t, srv.URL)
			var out contracts.AutoTurnResponse
			resp := postAutoTurn(t, srv.URL, created.SessionID, testKey, "do something", &out)
			if resp.StatusCode != http.StatusAccepted || out.Mode != contracts.AutoTurnModeSingle || out.TurnID == "" {
				t.Fatalf("response = %d %+v", resp.StatusCode, out)
			}
			resp.Body.Close()
			if disp.dispatchedCount() != 1 {
				t.Fatalf("dispatched = %d", disp.dispatchedCount())
			}
			orchs, _ := st.ListOrchestrations(context.Background(), "tenant_t", created.SessionID, 10)
			if len(orchs) != 0 {
				t.Fatalf("unexpected orchestrations = %+v", orchs)
			}
		})
	}
}

func make21Tasks() []planner.Task {
	tasks := make([]planner.Task, 21)
	for i := range tasks {
		tasks[i] = planner.Task{Prompt: "task"}
	}
	return tasks
}

func TestAutoTurnValidationAndAuth(t *testing.T) {
	disp := &mockDispatcher{}
	srv, st, _ := newAutoTestServer(t, disp, nil)
	created := createSession(t, srv.URL)

	// Viewer cannot submit auto turns.
	resp := postAutoTurn(t, srv.URL, created.SessionID, "viewer-key", "hello", nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("viewer auto turn = %d, want 403", resp.StatusCode)
	}
	resp.Body.Close()

	// Empty message parts -> 400.
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/auto-turns", testKey,
		map[string]any{"message": map[string]any{"parts": []any{}}}, nil)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("empty parts = %d, want 400", resp.StatusCode)
	}
	resp.Body.Close()

	// With no planner, normal messages still run a single primary turn.
	var out contracts.AutoTurnResponse
	resp = postAutoTurn(t, srv.URL, created.SessionID, testKey, "hello", &out)
	if resp.StatusCode != http.StatusAccepted || out.Mode != contracts.AutoTurnModeSingle || out.TurnID == "" {
		t.Fatalf("no-planner auto turn = %d %+v", resp.StatusCode, out)
	}
	resp.Body.Close()

	// Archived session rejects auto turns.
	if err := st.UpdateSessionStatus(context.Background(), "tenant_t", created.SessionID, contracts.SessionArchived); err != nil {
		t.Fatal(err)
	}
	resp = postAutoTurn(t, srv.URL, created.SessionID, testKey, "hello", nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("archived auto turn = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()
}

func TestAutoTurnExplicitWorksWithNilPlanner(t *testing.T) {
	disp := &mockDispatcher{}
	srv, _, _ := newAutoTestServer(t, disp, nil)
	created := createSession(t, srv.URL)
	var out contracts.AutoTurnResponse
	resp := postAutoTurn(t, srv.URL, created.SessionID, testKey, "/parallel\none\ntwo", &out)
	if resp.StatusCode != http.StatusAccepted || out.Mode != contracts.AutoTurnModeOrchestration || out.Orchestration == nil {
		t.Fatalf("explicit no planner = %d %+v", resp.StatusCode, out)
	}
	var raw map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&raw)
	resp.Body.Close()
}
