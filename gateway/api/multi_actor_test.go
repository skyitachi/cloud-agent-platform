package api

import (
	"context"
	"encoding/json"
	"fmt"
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
	"gateway/runtime"
	"gateway/store"
	"gateway/workspace"
)

type mockDispatchCall struct {
	tenantID  string
	sessionID string
	turnID    string
}

type mockSuspendCall struct {
	actorID         string
	allowCheckpoint bool
}

type mockDispatcher struct {
	mu          sync.Mutex
	store       store.Store
	dispatched  []mockDispatchCall
	interrupted []mockDispatchCall
	suspended   []mockSuspendCall
	suspendErr  error
	onDispatch  func(tenantID, sessionID, turnID string)
}

func (d *mockDispatcher) Dispatch(tenantID, sessionID, turnID string) {
	d.mu.Lock()
	d.dispatched = append(d.dispatched, mockDispatchCall{tenantID, sessionID, turnID})
	fn := d.onDispatch
	d.mu.Unlock()
	if fn != nil {
		fn(tenantID, sessionID, turnID)
	}
}

func (d *mockDispatcher) Interrupt(_ context.Context, tenantID, sessionID, turnID string) error {
	d.mu.Lock()
	d.interrupted = append(d.interrupted, mockDispatchCall{tenantID, sessionID, turnID})
	d.mu.Unlock()
	return nil
}

func (d *mockDispatcher) SuspendWarmIdleActor(ctx context.Context, tenantID, actorID string, allowCheckpoint bool) error {
	d.mu.Lock()
	d.suspended = append(d.suspended, mockSuspendCall{actorID, allowCheckpoint})
	err := d.suspendErr
	st := d.store
	d.mu.Unlock()
	if err != nil {
		return err
	}
	if st == nil {
		return nil
	}
	cur, gerr := st.GetActor(ctx, tenantID, actorID)
	if gerr != nil {
		return gerr
	}
	if cur.Status != contracts.ActorRunning || cur.IdleSince == nil {
		return nil
	}
	ok, cerr := st.CASBeginSuspend(ctx, tenantID, actorID, cur.WorkerID, cur.IdleSince)
	if cerr != nil {
		return cerr
	}
	if !ok {
		return fmt.Errorf("actor %s is no longer idle", actorID)
	}
	if wk, werr := st.GetActiveWorkerForActor(ctx, tenantID, actorID); werr == nil {
		_ = st.ReleaseWorker(ctx, tenantID, wk.ID)
	}
	return st.MarkActorSuspended(ctx, tenantID, actorID)
}

func (d *mockDispatcher) setStore(st store.Store) {
	d.mu.Lock()
	d.store = st
	d.mu.Unlock()
}

func (d *mockDispatcher) setOnDispatch(fn func(tenantID, sessionID, turnID string)) {
	d.mu.Lock()
	d.onDispatch = fn
	d.mu.Unlock()
}

func (d *mockDispatcher) dispatchedCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.dispatched)
}

func (d *mockDispatcher) wasInterrupted(turnID string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, c := range d.interrupted {
		if c.turnID == turnID {
			return true
		}
	}
	return false
}

func (d *mockDispatcher) suspendCalls(actorID string) []bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []bool
	for _, c := range d.suspended {
		if c.actorID == actorID {
			out = append(out, c.allowCheckpoint)
		}
	}
	return out
}

type dispatchOnlyDispatcher struct {
	mu         sync.Mutex
	dispatched []mockDispatchCall
}

func (d *dispatchOnlyDispatcher) Dispatch(tenantID, sessionID, turnID string) {
	d.mu.Lock()
	d.dispatched = append(d.dispatched, mockDispatchCall{tenantID, sessionID, turnID})
	d.mu.Unlock()
}

func newMultiActorTestServer(t *testing.T, disp Dispatcher) (*httptest.Server, store.Store, *directory.Memory) {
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

func createActorAPI(t *testing.T, base string, req contracts.CreateActorRequest) contracts.Actor {
	t.Helper()
	var out struct {
		Actor     contracts.Actor      `json:"actor"`
		Workspace *contracts.Workspace `json:"workspace"`
	}
	resp := doJSON(t, http.MethodPost, base+"/v1/actors", testKey, req, &out)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create actor = %d", resp.StatusCode)
	}
	resp.Body.Close()
	return out.Actor
}

func TestSessionPrimaryActorBackwardsCompatible(t *testing.T) {
	disp := &mockDispatcher{}
	srv, st, _ := newMultiActorTestServer(t, disp)
	created := createSession(t, srv.URL)

	actor, err := st.GetActorBySession(context.Background(), "tenant_t", created.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if !actor.IsPrimary || actor.Name != "primary" || actor.Role != "primary" {
		t.Fatalf("primary actor fields = %+v", actor)
	}

	var got struct {
		Actor  *contracts.Actor  `json:"actor"`
		Actors []contracts.Actor `json:"actors"`
		Role   string            `json:"role"`
	}
	resp := doJSON(t, http.MethodGet, srv.URL+"/v1/sessions/"+created.SessionID, testKey, nil, &got)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get session = %d", resp.StatusCode)
	}
	resp.Body.Close()
	if got.Actor == nil || got.Actor.ID != created.ActorID || !got.Actor.IsPrimary {
		t.Fatalf("session actor = %+v", got.Actor)
	}
	if len(got.Actors) != 1 || got.Actors[0].ID != created.ActorID || !got.Actors[0].IsPrimary {
		t.Fatalf("session actors = %+v", got.Actors)
	}

	var sessionActors struct {
		Actors []contracts.Actor `json:"actors"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/sessions/"+created.SessionID+"/actors", testKey, nil, &sessionActors)
	if resp.StatusCode != http.StatusOK || len(sessionActors.Actors) != 1 {
		t.Fatalf("session actors endpoint = %d %+v", resp.StatusCode, sessionActors)
	}
	resp.Body.Close()

	var actorDetail struct {
		Actor     contracts.Actor       `json:"actor"`
		Worker    *store.Worker         `json:"worker"`
		Snapshots []store.ActorSnapshot `json:"snapshots"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/actors/"+created.ActorID, testKey, nil, &actorDetail)
	if resp.StatusCode != http.StatusOK || actorDetail.Actor.ID != created.ActorID {
		t.Fatalf("get actor = %d %+v", resp.StatusCode, actorDetail)
	}
	resp.Body.Close()
	if actorDetail.Worker != nil || actorDetail.Snapshots == nil {
		t.Fatalf("actor detail worker/snapshots = %+v", actorDetail)
	}

	// Legacy interrupt with empty body still works when the primary has an active turn.
	sub := submitTurn(t, srv.URL, created.SessionID)
	if sub.Status != contracts.TurnQueued {
		t.Fatalf("submit turn = %+v", sub)
	}
	var intr map[string]any
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/interrupt", testKey, nil, &intr)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("interrupt = %d", resp.StatusCode)
	}
	resp.Body.Close()
}

func TestActorCreateListAndWorkspaceModes(t *testing.T) {
	disp := &mockDispatcher{}
	srv, st, _ := newMultiActorTestServer(t, disp)
	ctx := context.Background()

	// Standalone actor with no workspace -> default workspace, response workspace nil.
	var standaloneOut struct {
		Actor     contracts.Actor      `json:"actor"`
		Workspace *contracts.Workspace `json:"workspace"`
	}
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/actors", testKey, map[string]any{
		"agent_id": "agent_1",
		"name":     "solo",
	}, &standaloneOut)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create standalone actor = %d", resp.StatusCode)
	}
	resp.Body.Close()
	if standaloneOut.Actor.SessionID != "" || standaloneOut.Actor.IsPrimary || standaloneOut.Actor.Role != "worker" ||
		standaloneOut.Actor.WorkspaceID == "" || standaloneOut.Workspace != nil {
		t.Fatalf("standalone actor = %+v workspace=%+v", standaloneOut.Actor, standaloneOut.Workspace)
	}

	// Session attached with no workspace -> inherits session workspace.
	created := createSession(t, srv.URL)
	sess, err := st.GetSession(ctx, "tenant_t", created.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	attachedOut := struct {
		Actor     contracts.Actor      `json:"actor"`
		Workspace *contracts.Workspace `json:"workspace"`
	}{}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/actors", testKey, map[string]any{
		"session_id": created.SessionID,
		"name":       "worker-a",
	}, &attachedOut)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create attached actor = %d", resp.StatusCode)
	}
	resp.Body.Close()
	if attachedOut.Actor.SessionID != created.SessionID || attachedOut.Actor.AgentID != sess.AgentID ||
		attachedOut.Actor.WorkspaceID != sess.WorkspaceID || attachedOut.Actor.Role != "worker" {
		t.Fatalf("attached actor = %+v", attachedOut.Actor)
	}

	// Attached via session route with fork workspace.
	var forkOut struct {
		Actor     contracts.Actor      `json:"actor"`
		Workspace *contracts.Workspace `json:"workspace"`
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/actors", testKey, map[string]any{
		"name":           "researcher",
		"role":           "researcher",
		"fork_workspace": true,
	}, &forkOut)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create session actor fork = %d", resp.StatusCode)
	}
	resp.Body.Close()
	if forkOut.Workspace == nil || forkOut.Workspace.ID == "" || forkOut.Workspace.ID == sess.WorkspaceID ||
		forkOut.Actor.WorkspaceID != forkOut.Workspace.ID || forkOut.Actor.Role != "researcher" {
		t.Fatalf("fork workspace actor = %+v ws=%+v", forkOut.Actor, forkOut.Workspace)
	}

	// Explicit valid workspace.
	var wsOut struct {
		Workspace contracts.Workspace `json:"workspace"`
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/workspaces", testKey, map[string]any{"name": "Explicit", "slug": "explicit-ws"}, &wsOut)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create workspace = %d", resp.StatusCode)
	}
	resp.Body.Close()
	explicit := createActorAPI(t, srv.URL, contracts.CreateActorRequest{
		SessionID: created.SessionID, WorkspaceID: wsOut.Workspace.ID, Name: "explicit",
	})
	if explicit.WorkspaceID != wsOut.Workspace.ID {
		t.Fatalf("explicit workspace actor = %+v", explicit)
	}

	// List + filters.
	var listOut struct {
		Actors []contracts.Actor `json:"actors"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/actors?session_id="+created.SessionID+"&role=worker", testKey, nil, &listOut)
	if resp.StatusCode != http.StatusOK || len(listOut.Actors) != 2 {
		t.Fatalf("list actors session/role = %d %+v", resp.StatusCode, listOut.Actors)
	}
	resp.Body.Close()
	var standaloneList struct {
		Actors []contracts.Actor `json:"actors"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/actors?standalone=true&status=suspended&limit=10", testKey, nil, &standaloneList)
	if resp.StatusCode != http.StatusOK || len(standaloneList.Actors) != 1 || standaloneList.Actors[0].ID != standaloneOut.Actor.ID {
		t.Fatalf("list standalone = %d %+v", resp.StatusCode, standaloneList.Actors)
	}
	resp.Body.Close()

	// Validation and auth.
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/actors", testKey, map[string]any{"agent_id": "missing"}, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing agent create = %d, want 404", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/actors", "viewer-key", map[string]any{"agent_id": "agent_1"}, nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("viewer create actor = %d, want 403", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/actors", testKey, map[string]any{
		"session_id": created.SessionID, "fork_workspace": true, "workspace_id": "ws_missing",
	}, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("fork missing workspace = %d, want 404", resp.StatusCode)
	}
	resp.Body.Close()

	// Archived session rejects actor creation.
	if err := st.UpdateSessionStatus(ctx, "tenant_t", created.SessionID, contracts.SessionArchived); err != nil {
		t.Fatal(err)
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/actors", testKey, map[string]any{}, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("archived session create actor = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()
}

func TestPerActorConcurrentTurnsAndInterrupt(t *testing.T) {
	disp := &mockDispatcher{}
	srv, st, _ := newMultiActorTestServer(t, disp)
	ctx := context.Background()
	created := createSession(t, srv.URL)
	primary, err := st.GetActorBySession(ctx, "tenant_t", created.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	worker := createActorAPI(t, srv.URL, contracts.CreateActorRequest{
		SessionID: created.SessionID, Name: "worker-1", Role: "worker",
	})

	// Submit a turn targeted at the secondary actor via session turns route.
	var sub contracts.SubmitTurnResponse
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/turns", testKey, contracts.SubmitTurnRequest{
		ClientMsgID: "worker-turn-1", ActorID: worker.ID,
		Message: contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "work"}}},
	}, &sub)
	if resp.StatusCode != http.StatusAccepted || sub.ActorID != worker.ID || sub.TurnID == "" {
		t.Fatalf("worker turn submit = %d %+v", resp.StatusCode, sub)
	}
	resp.Body.Close()
	turn, err := st.GetTurn(ctx, "tenant_t", sub.TurnID)
	if err != nil || turn.ExecutionActorID != worker.ID {
		t.Fatalf("worker turn = %+v err=%v", turn, err)
	}
	msgs, _ := st.ListMessagesByTurn(ctx, "tenant_t", created.SessionID, sub.TurnID)
	if len(msgs) != 1 || msgs[0].ExecutionActorID != worker.ID {
		t.Fatalf("worker turn messages = %+v", msgs)
	}
	events, _ := st.ListEvents(ctx, "tenant_t", created.SessionID, 0, 100)
	foundQueued := false
	for _, ev := range events {
		if ev.Kind == contracts.EventTurnQueued && ev.TurnID == sub.TurnID {
			var data map[string]any
			if err := json.Unmarshal(ev.Data, &data); err != nil {
				t.Fatal(err)
			}
			if data["actor_id"] != "user_owner" || data["execution_actor_id"] != worker.ID {
				t.Fatalf("turn.queued data = %v", data)
			}
			foundQueued = true
		}
	}
	if !foundQueued {
		t.Fatalf("turn.queued event missing: %+v", events)
	}

	// Primary actor can run concurrently in the same session.
	var primarySub contracts.SubmitTurnResponse
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/turns", testKey, contracts.SubmitTurnRequest{
		ClientMsgID: "primary-turn-1",
		Message:     contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "primary work"}}},
	}, &primarySub)
	if resp.StatusCode != http.StatusAccepted || primarySub.ActorID != primary.ID {
		t.Fatalf("primary concurrent submit = %d %+v", resp.StatusCode, primarySub)
	}
	resp.Body.Close()

	// Same actor cannot have a second active turn.
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/turns", testKey, contracts.SubmitTurnRequest{
		ClientMsgID: "worker-turn-2", ActorID: worker.ID,
		Message: contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "again"}}},
	}, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("duplicate worker turn = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()

	// Actor validation on submit.
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/turns", testKey, contracts.SubmitTurnRequest{
		ClientMsgID: "bad-actor", ActorID: "act_missing",
		Message: contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "x"}}},
	}, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing actor submit = %d, want 404", resp.StatusCode)
	}
	resp.Body.Close()
	other := createSession(t, srv.URL)
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+other.SessionID+"/turns", testKey, contracts.SubmitTurnRequest{
		ClientMsgID: "foreign-actor", ActorID: worker.ID,
		Message: contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "x"}}},
	}, nil)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("foreign actor submit = %d, want 400", resp.StatusCode)
	}
	resp.Body.Close()

	// Interrupt by actor_id (body): only that actor's turn is canceled.
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/interrupt", testKey, map[string]any{"actor_id": worker.ID}, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("interrupt by actor = %d", resp.StatusCode)
	}
	resp.Body.Close()
	if _, err := st.ActiveTurnForActor(ctx, "tenant_t", worker.ID); err == nil {
		t.Fatalf("worker still has active turn after interrupt")
	}
	if _, err := st.ActiveTurnForActor(ctx, "tenant_t", primary.ID); err != nil {
		t.Fatalf("primary turn should remain active: %v", err)
	}

	// Interrupt by turn_id query param.
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/interrupt?turn_id="+primarySub.TurnID, testKey, nil, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("interrupt by turn_id = %d", resp.StatusCode)
	}
	resp.Body.Close()
	if _, err := st.ActiveTurnForActor(ctx, "tenant_t", primary.ID); err == nil {
		t.Fatalf("primary still has active turn after interrupt")
	}

	// Interrupt with turn_id belonging to another session -> 409.
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+other.SessionID+"/turns", testKey, contracts.SubmitTurnRequest{
		Message: contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "other"}}},
	}, &primarySub)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("other submit = %d", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/interrupt", testKey, map[string]any{"turn_id": primarySub.TurnID}, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("interrupt foreign turn_id = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()

	// Interrupt actor not in session -> 400.
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+other.SessionID+"/interrupt", testKey, map[string]any{"actor_id": worker.ID}, nil)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("interrupt foreign actor = %d, want 400", resp.StatusCode)
	}
	resp.Body.Close()
}

func TestPatchActorSharedHelperAndMetadata(t *testing.T) {
	disp := &mockDispatcher{}
	srv, st, _ := newMultiActorTestServer(t, disp)
	ctx := context.Background()
	created := createSession(t, srv.URL)
	primary, _ := st.GetActorBySession(ctx, "tenant_t", created.SessionID)
	worker := createActorAPI(t, srv.URL, contracts.CreateActorRequest{SessionID: created.SessionID, Name: "worker"})

	// Worker has active turn; primary remains updatable via session actor route.
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/turns", testKey, contracts.SubmitTurnRequest{
		ActorID: worker.ID,
		Message: contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "busy"}}},
	}, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("submit worker turn = %d", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodPatch, srv.URL+"/v1/sessions/"+created.SessionID+"/actor", testKey, map[string]any{"runtime_class": "kata-qemu"}, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patch primary while worker busy = %d, want 200", resp.StatusCode)
	}
	resp.Body.Close()

	// Worker itself cannot be patched while it has an active turn.
	resp = doJSON(t, http.MethodPatch, srv.URL+"/v1/actors/"+worker.ID, testKey, map[string]any{"runtime_class": "kata-qemu"}, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("patch busy worker = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()

	// Cancel worker turn, then patch metadata + runtime via /v1/actors/{id}.
	_ = st.UpdateTurnStatus(ctx, "tenant_t", func() string {
		turn, _ := st.ActiveTurnForActor(ctx, "tenant_t", worker.ID)
		return turn.ID
	}(), contracts.TurnCanceled, nil)
	var updated struct {
		Actor                 contracts.Actor `json:"actor"`
		InvalidatedSnapshotID string          `json:"invalidated_snapshot_id"`
	}
	resp = doJSON(t, http.MethodPatch, srv.URL+"/v1/actors/"+worker.ID, testKey, map[string]any{
		"name":          "renamed-worker",
		"role":          "reviewer",
		"metadata":      map[string]any{"tier": "gold"},
		"runtime_class": "kata-qemu",
	}, &updated)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patch actor metadata = %d", resp.StatusCode)
	}
	resp.Body.Close()
	if updated.Actor.Name != "renamed-worker" || updated.Actor.Role != "reviewer" ||
		updated.Actor.RuntimeClass != "kata-qemu" || string(updated.Actor.Metadata) == "" {
		t.Fatalf("patched actor = %+v", updated.Actor)
	}
	if !strings.Contains(string(updated.Actor.Metadata), `"tier"`) {
		t.Fatalf("metadata = %s", updated.Actor.Metadata)
	}
	if updated.InvalidatedSnapshotID != "" {
		t.Fatalf("unexpected invalidated snapshot = %q", updated.InvalidatedSnapshotID)
	}

	// Invalid runtime/fidelity rejected.
	resp = doJSON(t, http.MethodPatch, srv.URL+"/v1/actors/"+worker.ID, testKey, map[string]any{"runtime_class": "bogus"}, nil)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("patch invalid runtime = %d, want 400", resp.StatusCode)
	}
	resp.Body.Close()

	// Editor cannot manage another session's actor.
	resp = doJSON(t, http.MethodPatch, srv.URL+"/v1/actors/"+worker.ID, "editor-key", map[string]any{"name": "x"}, nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("editor patch actor = %d, want 403", resp.StatusCode)
	}
	resp.Body.Close()

	// Primary remains untouched by earlier patch on primary? (only runtime changed to kata-qemu)
	pcur, _ := st.GetActor(ctx, "tenant_t", primary.ID)
	if pcur.RuntimeClass != "kata-qemu" || pcur.Name != "primary" {
		t.Fatalf("primary actor = %+v", pcur)
	}
}

func TestForkActorAndSessionForkCopyCheckpointFields(t *testing.T) {
	disp := &mockDispatcher{}
	srv, st, _ := newMultiActorTestServer(t, disp)
	ctx := context.Background()

	var wsOut struct {
		Workspace contracts.Workspace `json:"workspace"`
	}
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/workspaces", testKey, map[string]any{"name": "fork-src", "slug": "fork-src-ws"}, &wsOut)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create workspace = %d", resp.StatusCode)
	}
	resp.Body.Close()

	src := contracts.Actor{
		ID: "act_src_fork_00001", TenantID: "tenant_t", AgentID: "agent_1", WorkspaceID: wsOut.Workspace.ID,
		Name: "source", Role: "worker", Status: contracts.ActorSuspended,
		Fidelity: contracts.FidelityRootfs, RuntimeClass: "gvisor",
		CheckpointSnapshotID: "snap_ckpt_1", CheckpointVersion: 7,
		NativeID: "native-1", NativeHarness: "claude-agent-sdk",
		LastSnapshotID: "asnap_existing", LastSnapshotFidelity: contracts.FidelityRootfs, LastWorkspaceVersion: 4,
		CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	}
	if err := st.CreateActor(ctx, src); err != nil {
		t.Fatal(err)
	}
	var forkResp struct {
		Actor     contracts.Actor      `json:"actor"`
		Workspace *contracts.Workspace `json:"workspace"`
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/actors/"+src.ID+"/fork", testKey, map[string]any{}, &forkResp)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("fork actor = %d", resp.StatusCode)
	}
	resp.Body.Close()
	forked := forkResp.Actor
	if forked.ParentActorID != src.ID || forked.Name != "source-fork" || forked.Role != "fork" || forked.IsPrimary ||
		forked.CheckpointSnapshotID != "snap_ckpt_1" || forked.CheckpointVersion != 7 ||
		forked.NativeID != "native-1" || forked.NativeHarness != "claude-agent-sdk" ||
		forked.LastSnapshotID != "asnap_existing" || forked.LastWorkspaceVersion != 4 ||
		forked.RuntimeConfig != src.RuntimeConfig || forked.SessionID != "" {
		t.Fatalf("forked actor = %+v", forked)
	}
	if forkResp.Workspace == nil || forkResp.Workspace.ID == wsOut.Workspace.ID || forked.WorkspaceID != forkResp.Workspace.ID {
		t.Fatalf("forked workspace = %+v actor ws=%s", forkResp.Workspace, forked.WorkspaceID)
	}

	// Runtime class change does not copy LastSnapshotID.
	forkFalse := false
	var forkChanged struct {
		Actor contracts.Actor `json:"actor"`
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/actors/"+src.ID+"/fork", testKey, contracts.ForkActorRequest{
		Standalone: true, Name: "changed", RuntimeClass: "kata-qemu", ForkWorkspace: &forkFalse,
	}, &forkChanged)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("fork changed runtime = %d", resp.StatusCode)
	}
	resp.Body.Close()
	if forkChanged.Actor.RuntimeClass != "kata-qemu" || forkChanged.Actor.LastSnapshotID != "" ||
		forkChanged.Actor.SessionID != "" || forkChanged.Actor.WorkspaceID != wsOut.Workspace.ID {
		t.Fatalf("fork changed = %+v", forkChanged.Actor)
	}

	// Active turn on source rejects fork.
	worker := createActorAPI(t, srv.URL, contracts.CreateActorRequest{AgentID: "agent_1", Name: "busy"})
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/actors/"+worker.ID+"/turns", testKey, contracts.SubmitTurnRequest{
		Message: contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "busy"}}},
	}, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("submit worker turn = %d", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/actors/"+worker.ID+"/fork", testKey, map[string]any{}, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("fork busy actor = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()

	// Session fork copies checkpoint/native fields onto the new primary actor.
	now := time.Now().UTC()
	srcSess := contracts.Session{
		ID: "sess_manual_fork_01", TenantID: "tenant_t", AgentID: "agent_1", OwnerID: "user_owner",
		WorkspaceID: wsOut.Workspace.ID, Status: contracts.SessionCreated, Title: "manual",
		CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateSession(ctx, srcSess); err != nil {
		t.Fatal(err)
	}
	srcPrimary := src
	srcPrimary.ID = "act_manual_primary_01"
	srcPrimary.SessionID = srcSess.ID
	srcPrimary.Name = "primary"
	srcPrimary.Role = "primary"
	srcPrimary.IsPrimary = true
	srcPrimary.CheckpointSnapshotID = "snap_ckpt_session"
	srcPrimary.CheckpointVersion = 11
	srcPrimary.NativeID = "native-session"
	srcPrimary.NativeHarness = "claude-agent-sdk"
	if err := st.CreateActor(ctx, srcPrimary); err != nil {
		t.Fatal(err)
	}
	var sessForkResp struct {
		SessionID string `json:"session_id"`
		ActorID   string `json:"actor_id"`
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+srcSess.ID+"/fork", testKey, map[string]any{}, &sessForkResp)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("fork session = %d", resp.StatusCode)
	}
	resp.Body.Close()
	forkSessID := sessForkResp.SessionID
	if forkSessID == "" || forkSessID == srcSess.ID {
		t.Fatalf("forked session id = %+v", sessForkResp)
	}
	forkedPrimary, err := st.GetActorBySession(ctx, "tenant_t", forkSessID)
	if err != nil {
		t.Fatal(err)
	}
	if !forkedPrimary.IsPrimary || forkedPrimary.Name != "primary" || forkedPrimary.Role != "primary" ||
		forkedPrimary.ParentActorID != srcPrimary.ID ||
		forkedPrimary.CheckpointSnapshotID != "snap_ckpt_session" || forkedPrimary.CheckpointVersion != 11 ||
		forkedPrimary.NativeID != "native-session" || forkedPrimary.NativeHarness != "claude-agent-sdk" {
		t.Fatalf("forked primary = %+v (resp=%+v)", forkedPrimary, sessForkResp)
	}
}

func TestActorDeleteAndSuspendLifecycle(t *testing.T) {
	disp := &mockDispatcher{}
	srv, st, _ := newMultiActorTestServer(t, disp)
	ctx := context.Background()
	created := createSession(t, srv.URL)
	primary, _ := st.GetActorBySession(ctx, "tenant_t", created.SessionID)

	// Cannot delete primary.
	resp := doJSON(t, http.MethodDelete, srv.URL+"/v1/actors/"+primary.ID, testKey, nil, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("delete primary = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()

	// Delete a normal suspended actor + event + audit.
	worker := createActorAPI(t, srv.URL, contracts.CreateActorRequest{SessionID: created.SessionID, Name: "to-delete"})
	resp = doJSON(t, http.MethodDelete, srv.URL+"/v1/actors/"+worker.ID, testKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("delete worker = %d", resp.StatusCode)
	}
	resp.Body.Close()
	if _, err := st.GetActor(ctx, "tenant_t", worker.ID); err == nil {
		t.Fatalf("deleted actor still exists")
	}
	events, _ := st.ListEvents(ctx, "tenant_t", created.SessionID, 0, 100)
	hasDeleted := false
	for _, ev := range events {
		if ev.Kind == contracts.EventActorDeleted {
			hasDeleted = true
		}
	}
	if !hasDeleted {
		t.Fatalf("actor.deleted event missing")
	}
	audit, _ := st.ListAudit(ctx, "tenant_t", 100)
	hasAudit := false
	for _, e := range audit {
		if e.Action == "actor.delete" && e.Target == worker.ID {
			hasAudit = true
		}
	}
	if !hasAudit {
		t.Fatalf("actor.delete audit missing")
	}

	// Active turn blocks delete and suspend.
	busy := createActorAPI(t, srv.URL, contracts.CreateActorRequest{SessionID: created.SessionID, Name: "busy"})
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/actors/"+busy.ID+"/turns", testKey, contracts.SubmitTurnRequest{
		Message: contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "busy"}}},
	}, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("submit busy turn = %d", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodDelete, srv.URL+"/v1/actors/"+busy.ID, testKey, nil, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("delete busy = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/actors/"+busy.ID+"/suspend", testKey, nil, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("suspend busy = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()

	// Already suspended -> idempotent 200.
	var suspendOut struct {
		Actor contracts.Actor `json:"actor"`
	}
	susp := createActorAPI(t, srv.URL, contracts.CreateActorRequest{SessionID: created.SessionID, Name: "susp"})
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/actors/"+susp.ID+"/suspend", testKey, nil, &suspendOut)
	if resp.StatusCode != http.StatusOK || suspendOut.Actor.Status != contracts.ActorSuspended {
		t.Fatalf("idempotent suspend = %d %+v", resp.StatusCode, suspendOut.Actor)
	}
	resp.Body.Close()

	// Running with no idle marker -> 409 suspend/delete.
	if err := st.UpdateActorState(ctx, "tenant_t", susp.ID, contracts.ActorRunning, "wrk_x", susp.WorkspaceID, nil, nil); err != nil {
		t.Fatal(err)
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/actors/"+susp.ID+"/suspend", testKey, nil, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("suspend active running = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodDelete, srv.URL+"/v1/actors/"+susp.ID, testKey, nil, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("delete active running = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()

	// Warm idle actor suspend calls SuspendWarmIdleActor with allowCheckpoint based on fidelity.
	memActor := createActorAPI(t, srv.URL, contracts.CreateActorRequest{
		SessionID: created.SessionID, Name: "warm-mem", Fidelity: "memory",
	})
	if err := st.UpdateActorState(ctx, "tenant_t", memActor.ID, contracts.ActorRunning, "wrk_mem", memActor.WorkspaceID, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkActorIdle(ctx, "tenant_t", memActor.ID, "wrk_mem", memActor.WorkspaceID, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/actors/"+memActor.ID+"/suspend", testKey, nil, &suspendOut)
	if resp.StatusCode != http.StatusOK || suspendOut.Actor.Status != contracts.ActorSuspended {
		t.Fatalf("suspend warm mem = %d %+v", resp.StatusCode, suspendOut.Actor)
	}
	resp.Body.Close()
	calls := disp.suspendCalls(memActor.ID)
	if len(calls) != 1 || !calls[0] {
		t.Fatalf("suspend warm calls = %+v", calls)
	}

	// Warm idle delete uses warm suspend with allowCheckpoint=false.
	warm := createActorAPI(t, srv.URL, contracts.CreateActorRequest{SessionID: created.SessionID, Name: "warm-del"})
	if err := st.UpdateActorState(ctx, "tenant_t", warm.ID, contracts.ActorRunning, "wrk_warm", warm.WorkspaceID, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkActorIdle(ctx, "tenant_t", warm.ID, "wrk_warm", warm.WorkspaceID, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	resp = doJSON(t, http.MethodDelete, srv.URL+"/v1/actors/"+warm.ID, testKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("delete warm idle = %d", resp.StatusCode)
	}
	resp.Body.Close()
	calls = disp.suspendCalls(warm.ID)
	if len(calls) != 1 || calls[0] {
		t.Fatalf("delete warm suspend calls = %+v", calls)
	}

	// Transient state rejects delete/suspend.
	trans := createActorAPI(t, srv.URL, contracts.CreateActorRequest{SessionID: created.SessionID, Name: "trans"})
	if err := st.UpdateActorState(ctx, "tenant_t", trans.ID, contracts.ActorResuming, "", trans.WorkspaceID, nil, nil); err != nil {
		t.Fatal(err)
	}
	resp = doJSON(t, http.MethodDelete, srv.URL+"/v1/actors/"+trans.ID, testKey, nil, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("delete transient = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()
}

func TestSuspendWarmActorStoreFallback(t *testing.T) {
	// A dispatcher that only implements Dispatch forces the store release+suspend fallback.
	disp := &dispatchOnlyDispatcher{}
	srv, st, _ := newMultiActorTestServer(t, disp)
	ctx := context.Background()
	created := createSession(t, srv.URL)
	actor := createActorAPI(t, srv.URL, contracts.CreateActorRequest{SessionID: created.SessionID, Name: "warm-fallback"})
	if err := st.UpdateActorState(ctx, "tenant_t", actor.ID, contracts.ActorRunning, "wrk_fb", actor.WorkspaceID, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkActorIdle(ctx, "tenant_t", actor.ID, "wrk_fb", actor.WorkspaceID, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	var out struct {
		Actor contracts.Actor `json:"actor"`
	}
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/actors/"+actor.ID+"/suspend", testKey, nil, &out)
	if resp.StatusCode != http.StatusOK || out.Actor.Status != contracts.ActorSuspended {
		t.Fatalf("fallback suspend = %d %+v", resp.StatusCode, out.Actor)
	}
	resp.Body.Close()
}

func TestStandaloneActorTurnsAndGetTurn(t *testing.T) {
	disp := &mockDispatcher{}
	srv, st, _ := newMultiActorTestServer(t, disp)
	ctx := context.Background()
	actor := createActorAPI(t, srv.URL, contracts.CreateActorRequest{AgentID: "agent_1", Name: "standalone"})

	var sub struct {
		TurnID    string               `json:"turn_id"`
		ActorID   string               `json:"actor_id"`
		SessionID string               `json:"session_id"`
		Status    contracts.TurnStatus `json:"status"`
		Seq       int64                `json:"seq"`
	}
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/actors/"+actor.ID+"/turns", testKey, contracts.SubmitTurnRequest{
		ClientMsgID: "sa-1",
		Message:     contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "hello standalone"}}},
	}, &sub)
	if resp.StatusCode != http.StatusAccepted || sub.TurnID == "" || sub.ActorID != actor.ID ||
		sub.SessionID == "" || sub.Status != contracts.TurnQueued || sub.Seq == 0 {
		t.Fatalf("standalone actor turn = %d %+v", resp.StatusCode, sub)
	}
	resp.Body.Close()

	backing, err := st.GetSession(ctx, "tenant_t", sub.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if backing.Kind != contracts.SessionKindStandalone || backing.Title != "actor:"+actor.ID ||
		backing.AgentID != actor.AgentID || backing.WorkspaceID != actor.WorkspaceID ||
		backing.OwnerID != "user_owner" || backing.Status != contracts.SessionActive {
		t.Fatalf("backing session = %+v", backing)
	}
	turn, err := st.GetTurn(ctx, "tenant_t", sub.TurnID)
	if err != nil || turn.ExecutionActorID != actor.ID || turn.SessionID != sub.SessionID {
		t.Fatalf("backing turn = %+v err=%v", turn, err)
	}

	// Second active turn for the same standalone actor is rejected.
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/actors/"+actor.ID+"/turns", testKey, contracts.SubmitTurnRequest{
		Message: contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "again"}}},
	}, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("second standalone turn = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()

	// Complete turn and poll GET /v1/turns/{id}.
	now := time.Now().UTC()
	if err := st.AppendMessage(ctx, contracts.Message{
		ID: "msg_assistant_sa", TenantID: "tenant_t", SessionID: sub.SessionID, TurnID: sub.TurnID,
		ExecutionActorID: actor.ID, Role: contracts.RoleAssistant,
		Parts: []contracts.Part{{Type: contracts.PartText, Text: "hello back"}}, CreatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateTurnStatus(ctx, "tenant_t", sub.TurnID, contracts.TurnDone, &now); err != nil {
		t.Fatal(err)
	}
	var turnOut struct {
		Turn     contracts.Turn       `json:"turn"`
		Messages []contracts.Message  `json:"messages"`
		TurnID   string               `json:"turn_id"`
		Status   contracts.TurnStatus `json:"status"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/turns/"+sub.TurnID, testKey, nil, &turnOut)
	if resp.StatusCode != http.StatusOK || turnOut.Turn.Status != contracts.TurnDone ||
		turnOut.Status != contracts.TurnDone || turnOut.TurnID != sub.TurnID || len(turnOut.Messages) != 2 {
		t.Fatalf("get turn = %d %+v", resp.StatusCode, turnOut)
	}
	resp.Body.Close()
	if turnOut.Messages[1].Role != contracts.RoleAssistant || turnOut.Messages[1].Parts[0].Text != "hello back" {
		t.Fatalf("get turn messages = %+v", turnOut.Messages)
	}

	// A completed actor can accept another turn; creates a fresh backing session.
	var sub2 struct {
		TurnID    string `json:"turn_id"`
		SessionID string `json:"session_id"`
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/actors/"+actor.ID+"/turns", testKey, contracts.SubmitTurnRequest{
		ClientMsgID: "sa-2",
		Message:     contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "second"}}},
	}, &sub2)
	if resp.StatusCode != http.StatusAccepted || sub2.TurnID == "" || sub2.SessionID == "" || sub2.SessionID == sub.SessionID {
		t.Fatalf("second standalone turn after done = %d %+v", resp.StatusCode, sub2)
	}
	resp.Body.Close()

	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/turns/turn_missing", testKey, nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("get missing turn = %d, want 404", resp.StatusCode)
	}
	resp.Body.Close()

	// Viewer cannot submit to an actor.
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/actors/"+actor.ID+"/turns", "viewer-key", contracts.SubmitTurnRequest{
		Message: contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "no"}}},
	}, nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("viewer actor turn = %d, want 403", resp.StatusCode)
	}
	resp.Body.Close()
}

func TestOrchestrationValidation(t *testing.T) {
	disp := &mockDispatcher{}
	srv, st, _ := newMultiActorTestServer(t, disp)
	ctx := context.Background()
	created := createSession(t, srv.URL)
	worker := createActorAPI(t, srv.URL, contracts.CreateActorRequest{SessionID: created.SessionID, Name: "worker"})

	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/orchestrations", testKey, contracts.CreateOrchestrationRequest{
		Tasks: []contracts.OrchestrationTaskSpec{},
	}, nil)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("empty tasks = %d, want 400", resp.StatusCode)
	}
	resp.Body.Close()

	tooMany := make([]contracts.OrchestrationTaskSpec, 21)
	for i := range tooMany {
		tooMany[i] = contracts.OrchestrationTaskSpec{Prompt: "p"}
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/orchestrations", testKey, contracts.CreateOrchestrationRequest{Tasks: tooMany}, nil)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("too many tasks = %d, want 400", resp.StatusCode)
	}
	resp.Body.Close()

	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/orchestrations", testKey, contracts.CreateOrchestrationRequest{
		Tasks: []contracts.OrchestrationTaskSpec{{Name: "empty"}},
	}, nil)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("empty task message = %d, want 400", resp.StatusCode)
	}
	resp.Body.Close()

	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/orchestrations", testKey, contracts.CreateOrchestrationRequest{
		Tasks: []contracts.OrchestrationTaskSpec{
			{ActorID: worker.ID, Prompt: "a"},
			{ActorID: worker.ID, Prompt: "b"},
		},
	}, nil)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("duplicate actor_id = %d, want 400", resp.StatusCode)
	}
	resp.Body.Close()

	// Active actor -> 409.
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/actors/"+worker.ID+"/turns", testKey, contracts.SubmitTurnRequest{
		Message: contracts.Message{Parts: []contracts.Part{{Type: contracts.PartText, Text: "busy"}}},
	}, nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("submit worker turn = %d", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/orchestrations", testKey, contracts.CreateOrchestrationRequest{
		Tasks: []contracts.OrchestrationTaskSpec{{ActorID: worker.ID, Prompt: "x"}},
	}, nil)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("active actor task = %d, want 409", resp.StatusCode)
	}
	resp.Body.Close()

	// Existing actor from another session -> 400.
	other := createSession(t, srv.URL)
	foreign := createActorAPI(t, srv.URL, contracts.CreateActorRequest{SessionID: other.SessionID, Name: "foreign"})
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/orchestrations", testKey, contracts.CreateOrchestrationRequest{
		Tasks: []contracts.OrchestrationTaskSpec{{ActorID: foreign.ID, Prompt: "x"}},
	}, nil)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("foreign actor task = %d, want 400", resp.StatusCode)
	}
	resp.Body.Close()

	// Missing actor/source actor -> 404.
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/orchestrations", testKey, contracts.CreateOrchestrationRequest{
		Tasks: []contracts.OrchestrationTaskSpec{{ActorID: "act_missing", Prompt: "x"}},
	}, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing actor task = %d, want 404", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/orchestrations", testKey, contracts.CreateOrchestrationRequest{
		Tasks: []contracts.OrchestrationTaskSpec{{SourceActorID: "act_missing", Prompt: "x"}},
	}, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing source actor task = %d, want 404", resp.StatusCode)
	}
	resp.Body.Close()

	// Nothing should have been persisted for the failed validations.
	var list struct {
		Orchestrations []contracts.ActorOrchestration `json:"orchestrations"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/orchestrations", testKey, nil, &list)
	if resp.StatusCode != http.StatusOK || len(list.Orchestrations) != 0 {
		t.Fatalf("failed validations persisted orchestrations = %d %+v", resp.StatusCode, list.Orchestrations)
	}
	resp.Body.Close()
	_ = ctx
	_ = st
}

func scheduleTurnCompletion(st store.Store, delay time.Duration) func(tenantID, sessionID, turnID string) {
	return func(tenantID, sessionID, turnID string) {
		go func() {
			time.Sleep(delay)
			ctx := context.Background()
			msgs, _ := st.ListMessagesByTurn(ctx, tenantID, sessionID, turnID)
			prompt := ""
			for _, m := range msgs {
				if m.Role != contracts.RoleUser {
					continue
				}
				for _, p := range m.Parts {
					if p.Type == contracts.PartText {
						prompt += p.Text
					}
				}
			}
			now := time.Now().UTC()
			if strings.Contains(prompt, "FAIL") {
				_ = st.UpdateTurnStatus(ctx, tenantID, turnID, contracts.TurnFailed, &now)
				return
			}
			_ = st.AppendMessage(ctx, contracts.Message{
				ID: "msg_" + store.NewID()[:16], TenantID: tenantID, SessionID: sessionID, TurnID: turnID,
				Role:      contracts.RoleAssistant,
				Parts:     []contracts.Part{{Type: contracts.PartText, Text: "result:" + prompt}},
				CreatedAt: now,
			})
			_ = st.UpdateTurnStatus(ctx, tenantID, turnID, contracts.TurnDone, &now)
		}()
	}
}

func TestOrchestrationCreateWaitAggregationAndRefresh(t *testing.T) {
	disp := &mockDispatcher{}
	srv, st, _ := newMultiActorTestServer(t, disp)
	disp.setStore(st)
	disp.setOnDispatch(scheduleTurnCompletion(st, 30*time.Millisecond))
	ctx := context.Background()

	created := createSession(t, srv.URL)
	sess, _ := st.GetSession(ctx, "tenant_t", created.SessionID)
	existing := createActorAPI(t, srv.URL, contracts.CreateActorRequest{SessionID: created.SessionID, Name: "existing"})
	source := createActorAPI(t, srv.URL, contracts.CreateActorRequest{AgentID: "agent_1", Name: "source"})

	var out struct {
		Orchestration contracts.ActorOrchestration `json:"orchestration"`
	}
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/orchestrations", testKey, contracts.CreateOrchestrationRequest{
		Title: "wait-test", Wait: true, TimeoutSeconds: 5,
		Tasks: []contracts.OrchestrationTaskSpec{
			{Name: "new-actor", Role: "researcher", ForkWorkspace: true, Prompt: "ok one"},
			{Name: "fork-actor", Role: "forker", SourceActorID: source.ID, ForkWorkspace: true, Prompt: "ok two"},
			{Name: "reuse-actor", ActorID: existing.ID, Prompt: "FAIL three"},
		},
	}, &out)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("wait orchestration = %d", resp.StatusCode)
	}
	resp.Body.Close()
	orch := out.Orchestration
	if orch.Status != contracts.OrchestrationPartialFailed || len(orch.Tasks) != 3 || orch.FinishedAt == nil {
		t.Fatalf("orchestration = %+v", orch)
	}
	if orch.SessionID != created.SessionID || orch.CreatedBy != "user_owner" {
		t.Fatalf("orchestration metadata = %+v", orch)
	}
	if orch.Tasks[0].Status != contracts.TurnDone || orch.Tasks[0].Output != "result:ok one" {
		t.Fatalf("task 0 = %+v", orch.Tasks[0])
	}
	if orch.Tasks[1].Status != contracts.TurnDone || orch.Tasks[1].Output != "result:ok two" {
		t.Fatalf("task 1 = %+v", orch.Tasks[1])
	}
	if orch.Tasks[2].Status != contracts.TurnFailed || orch.Tasks[2].Error != "turn failed" ||
		orch.Tasks[2].ActorID != existing.ID {
		t.Fatalf("task 2 = %+v", orch.Tasks[2])
	}
	// Workspaces: new/forked actors got forked workspaces, existing kept its own.
	if orch.Tasks[0].WorkspaceID == "" || orch.Tasks[0].WorkspaceID == sess.WorkspaceID {
		t.Fatalf("task0 workspace = %q, session workspace = %q", orch.Tasks[0].WorkspaceID, sess.WorkspaceID)
	}
	if orch.Tasks[1].WorkspaceID == "" || orch.Tasks[1].WorkspaceID == source.WorkspaceID {
		t.Fatalf("task1 workspace = %q, source workspace = %q", orch.Tasks[1].WorkspaceID, source.WorkspaceID)
	}
	// Actor hierarchy and fork fields.
	a0, _ := st.GetActor(ctx, "tenant_t", orch.Tasks[0].ActorID)
	a1, _ := st.GetActor(ctx, "tenant_t", orch.Tasks[1].ActorID)
	if a0.ParentActorID != "" || a0.SessionID != created.SessionID || a0.Role != "researcher" || a0.Name != "new-actor" {
		t.Fatalf("orchestration new actor = %+v", a0)
	}
	if a1.ParentActorID != source.ID || a1.Role != "forker" || a1.Name != "fork-actor" {
		t.Fatalf("orchestration forked actor = %+v", a1)
	}

	// GET orchestration refreshes and persists terminal state, preserving output.
	var getOut struct {
		Orchestration contracts.ActorOrchestration `json:"orchestration"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/orchestrations/"+orch.ID, testKey, nil, &getOut)
	if resp.StatusCode != http.StatusOK || getOut.Orchestration.Status != contracts.OrchestrationPartialFailed {
		t.Fatalf("get orchestration = %d %+v", resp.StatusCode, getOut.Orchestration)
	}
	resp.Body.Close()
	if getOut.Orchestration.Tasks[0].Output != "result:ok one" || getOut.Orchestration.Tasks[2].Status != contracts.TurnFailed {
		t.Fatalf("refreshed tasks = %+v", getOut.Orchestration.Tasks)
	}

	// List with session filter.
	var listOut struct {
		Orchestrations []contracts.ActorOrchestration `json:"orchestrations"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/orchestrations?session_id="+created.SessionID+"&limit=10", testKey, nil, &listOut)
	if resp.StatusCode != http.StatusOK || len(listOut.Orchestrations) != 1 || listOut.Orchestrations[0].ID != orch.ID {
		t.Fatalf("list orchestrations = %d %+v", resp.StatusCode, listOut.Orchestrations)
	}
	resp.Body.Close()

	// Events and audit.
	events, _ := st.ListEvents(ctx, "tenant_t", created.SessionID, 0, 200)
	seenStarted, seenDone := false, false
	for _, ev := range events {
		if ev.Kind == contracts.EventOrchestrationStarted {
			seenStarted = true
		}
		if ev.Kind == contracts.EventOrchestrationDone {
			seenDone = true
		}
	}
	if !seenStarted || !seenDone {
		t.Fatalf("orchestration events started=%v done=%v", seenStarted, seenDone)
	}
	audit, _ := st.ListAudit(ctx, "tenant_t", 100)
	seenCreate := false
	for _, e := range audit {
		if e.Action == "orchestration.create" && e.Target == orch.ID {
			seenCreate = true
		}
	}
	if !seenCreate {
		t.Fatalf("orchestration.create audit missing")
	}
	if disp.dispatchedCount() != 3 {
		t.Fatalf("dispatched count = %d, want 3", disp.dispatchedCount())
	}
}

func TestOrchestrationWaitTimeoutAndNoWait(t *testing.T) {
	disp := &mockDispatcher{}
	srv, st, _ := newMultiActorTestServer(t, disp)
	disp.setStore(st)
	// No onDispatch: turns stay queued -> wait times out.
	created := createSession(t, srv.URL)
	start := time.Now()
	var out struct {
		Orchestration contracts.ActorOrchestration `json:"orchestration"`
	}
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/orchestrations", testKey, contracts.CreateOrchestrationRequest{
		Wait: true, TimeoutSeconds: 1,
		Tasks: []contracts.OrchestrationTaskSpec{{Prompt: "slow"}},
	}, &out)
	if resp.StatusCode != http.StatusAccepted || out.Orchestration.Status != contracts.OrchestrationRunning {
		t.Fatalf("wait timeout = %d %+v", resp.StatusCode, out.Orchestration)
	}
	resp.Body.Close()
	if time.Since(start) < 900*time.Millisecond {
		t.Fatalf("wait timeout returned too early: %v", time.Since(start))
	}

	var noWait struct {
		Orchestration contracts.ActorOrchestration `json:"orchestration"`
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/orchestrations", testKey, contracts.CreateOrchestrationRequest{
		SessionID: created.SessionID, Wait: false,
		Tasks: []contracts.OrchestrationTaskSpec{{Prompt: "async"}},
	}, &noWait)
	if resp.StatusCode != http.StatusAccepted || noWait.Orchestration.Status != contracts.OrchestrationRunning ||
		len(noWait.Orchestration.Tasks) != 1 || noWait.Orchestration.Tasks[0].TurnID == "" {
		t.Fatalf("no-wait orchestration = %d %+v", resp.StatusCode, noWait.Orchestration)
	}
	resp.Body.Close()
}

func TestOrchestrationStandaloneAndCancel(t *testing.T) {
	disp := &mockDispatcher{}
	srv, st, _ := newMultiActorTestServer(t, disp)
	disp.setStore(st)
	ctx := context.Background()

	// Standalone (sessionless) orchestration creates standalone actors + backing sessions.
	var standaloneOut struct {
		Orchestration contracts.ActorOrchestration `json:"orchestration"`
	}
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/orchestrations", testKey, contracts.CreateOrchestrationRequest{
		Title: "standalone-orch",
		Tasks: []contracts.OrchestrationTaskSpec{
			{Name: "a", AgentID: "agent_1", Prompt: "standalone one"},
			{Name: "b", AgentID: "agent_1", Prompt: "standalone two"},
		},
	}, &standaloneOut)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("standalone orchestration = %d", resp.StatusCode)
	}
	resp.Body.Close()
	orch := standaloneOut.Orchestration
	if orch.SessionID != "" || len(orch.Tasks) != 2 {
		t.Fatalf("standalone orchestration = %+v", orch)
	}
	for _, task := range orch.Tasks {
		actor, err := st.GetActor(ctx, "tenant_t", task.ActorID)
		if err != nil || actor.SessionID != "" {
			t.Fatalf("standalone orchestration actor = %+v err=%v", actor, err)
		}
		sess, err := st.GetSession(ctx, "tenant_t", task.SessionID)
		if err != nil || sess.Kind != contracts.SessionKindStandalone || sess.Title != "actor:"+task.ActorID {
			t.Fatalf("standalone orchestration backing session = %+v err=%v", sess, err)
		}
		var turnOut struct {
			Turn contracts.Turn `json:"turn"`
		}
		r := doJSON(t, http.MethodGet, srv.URL+"/v1/turns/"+task.TurnID, testKey, nil, &turnOut)
		if r.StatusCode != http.StatusOK || turnOut.Turn.ExecutionActorID != task.ActorID {
			r.Body.Close()
			t.Fatalf("get standalone task turn = %d %+v", r.StatusCode, turnOut.Turn)
		}
		r.Body.Close()
	}

	// Cancel standalone orchestration.
	var cancelOut struct {
		Orchestration contracts.ActorOrchestration `json:"orchestration"`
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/orchestrations/"+orch.ID+"/cancel", testKey, nil, &cancelOut)
	if resp.StatusCode != http.StatusOK || cancelOut.Orchestration.Status != contracts.OrchestrationCanceled {
		t.Fatalf("cancel standalone orchestration = %d %+v", resp.StatusCode, cancelOut.Orchestration)
	}
	resp.Body.Close()
	for _, task := range orch.Tasks {
		found := false
		for _, tsk := range cancelOut.Orchestration.Tasks {
			if tsk.ID == task.ID {
				found = tsk.Status == contracts.TurnCanceled
			}
		}
		if !found {
			t.Fatalf("canceled tasks = %+v", cancelOut.Orchestration.Tasks)
		}
		turn, _ := st.GetTurn(ctx, "tenant_t", task.TurnID)
		if turn.Status != contracts.TurnCanceled {
			t.Fatalf("turn not canceled: %+v", turn)
		}
		if !disp.wasInterrupted(task.TurnID) {
			t.Fatalf("dispatcher interrupt missing for %s", task.TurnID)
		}
		events, _ := st.ListEvents(ctx, "tenant_t", task.SessionID, 0, 100)
		hasCancel := false
		for _, ev := range events {
			if ev.Kind == contracts.EventTurnCanceled && ev.TurnID == task.TurnID {
				hasCancel = true
			}
		}
		if !hasCancel {
			t.Fatalf("turn.canceled event missing for %s", task.TurnID)
		}
	}
	audit, _ := st.ListAudit(ctx, "tenant_t", 100)
	hasCancelAudit := false
	for _, e := range audit {
		if e.Action == "orchestration.cancel" && e.Target == orch.ID {
			hasCancelAudit = true
		}
	}
	if !hasCancelAudit {
		t.Fatalf("orchestration.cancel audit missing")
	}

	// Subsequent GET preserves canceled status.
	var getOut struct {
		Orchestration contracts.ActorOrchestration `json:"orchestration"`
	}
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/orchestrations/"+orch.ID, testKey, nil, &getOut)
	if resp.StatusCode != http.StatusOK || getOut.Orchestration.Status != contracts.OrchestrationCanceled {
		t.Fatalf("get canceled orchestration = %d %+v", resp.StatusCode, getOut.Orchestration)
	}
	resp.Body.Close()

	// Session-scoped cancel emits orchestration.canceled in the session stream.
	created := createSession(t, srv.URL)
	var sessionOrch struct {
		Orchestration contracts.ActorOrchestration `json:"orchestration"`
	}
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/sessions/"+created.SessionID+"/orchestrations", testKey, contracts.CreateOrchestrationRequest{
		Title: "session-cancel",
		Tasks: []contracts.OrchestrationTaskSpec{{Prompt: "cancel me"}},
	}, &sessionOrch)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("session orchestration = %d", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/orchestrations/"+sessionOrch.Orchestration.ID+"/cancel", testKey, nil, &cancelOut)
	if resp.StatusCode != http.StatusOK || cancelOut.Orchestration.Status != contracts.OrchestrationCanceled {
		t.Fatalf("cancel session orchestration = %d %+v", resp.StatusCode, cancelOut.Orchestration)
	}
	resp.Body.Close()
	events, _ := st.ListEvents(ctx, "tenant_t", created.SessionID, 0, 100)
	seenCanceled := false
	seenSessionTurnCanceled := false
	for _, ev := range events {
		if ev.Kind == contracts.EventOrchestrationCanceled {
			seenCanceled = true
		}
		if ev.Kind == contracts.EventTurnCanceled {
			seenSessionTurnCanceled = true
		}
	}
	if !seenCanceled || !seenSessionTurnCanceled {
		t.Fatalf("session cancel events orchestration.canceled=%v turn.canceled=%v", seenCanceled, seenSessionTurnCanceled)
	}
}

func TestMultiActorAuthBoundaries(t *testing.T) {
	disp := &mockDispatcher{}
	srv, st, _ := newMultiActorTestServer(t, disp)
	ctx := context.Background()
	created := createSession(t, srv.URL)

	// Viewer cannot create orchestration or actor.
	resp := doJSON(t, http.MethodPost, srv.URL+"/v1/orchestrations", "viewer-key", contracts.CreateOrchestrationRequest{
		Tasks: []contracts.OrchestrationTaskSpec{{Prompt: "x"}},
	}, nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("viewer orchestration = %d, want 403", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodPost, srv.URL+"/v1/actors", "viewer-key", map[string]any{"agent_id": "agent_1"}, nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("viewer create actor = %d, want 403", resp.StatusCode)
	}
	resp.Body.Close()

	// Viewer can read session actors and actors list.
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/sessions/"+created.SessionID+"/actors", "viewer-key", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("viewer list session actors = %d, want 200", resp.StatusCode)
	}
	resp.Body.Close()
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/actors", "viewer-key", nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("viewer list actors = %d, want 200", resp.StatusCode)
	}
	resp.Body.Close()

	// Editor (not session member) cannot manage attached session actor.
	worker := createActorAPI(t, srv.URL, contracts.CreateActorRequest{SessionID: created.SessionID, Name: "w"})
	resp = doJSON(t, http.MethodDelete, srv.URL+"/v1/actors/"+worker.ID, "editor-key", nil, nil)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("editor delete actor = %d, want 403", resp.StatusCode)
	}
	resp.Body.Close()
	// Session creator who is not tenant admin but has owner session role can manage.
	// (covered indirectly by owner testKey which is tenant owner; here verify not-found paths.)
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/actors/act_missing", testKey, nil, nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("get missing actor = %d, want 404", resp.StatusCode)
	}
	resp.Body.Close()
	primary, _ := st.GetActorBySession(ctx, "tenant_t", created.SessionID)
	resp = doJSON(t, http.MethodGet, srv.URL+"/v1/actors/"+primary.ID, testKey, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get primary actor = %d, want 200", resp.StatusCode)
	}
	resp.Body.Close()
}
