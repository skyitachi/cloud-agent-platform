package sandboxmanager

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gateway/broker"
	"gateway/contracts"
	"gateway/llmproxy"
	"gateway/snapshot"
	"gateway/store"
	"gateway/workspace"
)

type multiActorRuntime struct {
	srv *httptest.Server

	barrierN       int
	barrierStarted chan struct{}
	barrierRelease chan struct{}
	barrierCount   atomic.Int64

	delay        time.Duration
	failContains string

	active    atomic.Int64
	maxActive atomic.Int64

	dehydrateN atomic.Int64

	mu        sync.Mutex
	reqByTurn map[string]contracts.TurnRequest
	reqOrder  []contracts.TurnRequest
	hydrateN  atomic.Int64
	filePutN  atomic.Int64
}

func newMultiActorRuntime(barrierN int) *multiActorRuntime {
	rt := &multiActorRuntime{
		barrierN:       barrierN,
		reqByTurn:      map[string]contracts.TurnRequest{},
		barrierStarted: make(chan struct{}, max(1, barrierN)),
		barrierRelease: make(chan struct{}),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST /v1/workspace/hydrate", func(w http.ResponseWriter, _ *http.Request) {
		rt.hydrateN.Add(1)
		_ = json.NewEncoder(w).Encode(workspace.HydrateResponse{OK: true})
	})
	mux.HandleFunc("POST /v1/workspace/dehydrate", func(w http.ResponseWriter, r *http.Request) {
		var syncReq workspace.SyncRequest
		_ = json.NewDecoder(r.Body).Decode(&syncReq)
		n := rt.dehydrateN.Add(1)
		payload := fmt.Sprintf("content-%s-%d", syncReq.WorkspaceID, n)
		sum := sha256.Sum256([]byte(payload))
		entry := workspace.Entry{
			Path:   fmt.Sprintf("outputs/%s-%d.txt", syncReq.WorkspaceID, n),
			Type:   "file",
			Size:   int64(len(payload)),
			Mode:   0o644,
			SHA256: hex.EncodeToString(sum[:]),
		}
		_ = json.NewEncoder(w).Encode(workspace.DehydrateResponse{
			OK: true, Entries: []workspace.Entry{entry},
			SizeBytes: int64(len(payload)), FileCount: 1, Uploaded: 1,
		})
	})
	mux.HandleFunc("PUT /v1/files/stream", func(w http.ResponseWriter, r *http.Request) {
		rt.filePutN.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST /v1/turns", func(w http.ResponseWriter, r *http.Request) {
		var req contracts.TurnRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		rt.mu.Lock()
		rt.reqByTurn[req.TurnID] = req
		rt.reqOrder = append(rt.reqOrder, req)
		rt.mu.Unlock()

		cur := rt.active.Add(1)
		for {
			prev := rt.maxActive.Load()
			if cur <= prev || rt.maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer rt.active.Add(-1)

		if rt.barrierN > 0 && int(rt.barrierCount.Add(1)) <= rt.barrierN {
			rt.barrierStarted <- struct{}{}
			<-rt.barrierRelease
		}
		if rt.delay > 0 {
			time.Sleep(rt.delay)
		}

		prompt := ""
		for _, p := range req.Input.Parts {
			if p.Type == contracts.PartText {
				prompt += p.Text
			}
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.WriteHeader(http.StatusOK)
		if rt.failContains != "" && strings.Contains(prompt, rt.failContains) {
			msg := "mock failure for " + prompt
			_, _ = fmt.Fprintf(w, `{"kind":"turn.failed","data":{"message":%q}}`+"\n", msg)
			return
		}
		text := "reply:" + prompt
		_, _ = fmt.Fprintf(w, `{"kind":"assistant.text.delta","data":{"text":%q}}`+"\n", text)
		_, _ = fmt.Fprintf(w, `{"kind":"turn.completed","data":{"result":%q,"native_id":%q,"usage":{"input_tokens":3,"output_tokens":4}}}`+"\n",
			text, "native-"+req.TurnID)
	})
	rt.srv = httptest.NewServer(mux)
	return rt
}

func (rt *multiActorRuntime) close() { rt.srv.Close() }

func (rt *multiActorRuntime) requestFor(turnID string) (contracts.TurnRequest, bool) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	req, ok := rt.reqByTurn[turnID]
	return req, ok
}

func newSandboxMultiActorEnv(t *testing.T, rt *multiActorRuntime) (*Manager, *fakeProvider, *store.Memory) {
	t.Helper()
	st := store.NewMemory()
	br := broker.NewMemory()
	wsStore, err := workspace.NewLocal(t.TempDir())
	if err != nil {
		t.Fatalf("workspace store: %v", err)
	}
	snapStore, err := snapshot.NewLocal(t.TempDir())
	if err != nil {
		t.Fatalf("snapshot store: %v", err)
	}
	prov := &fakeProvider{
		factory: func(seq int) *fakeSandbox {
			return &fakeSandbox{
				claim:      fmt.Sprintf("claim-%d", seq),
				name:       fmt.Sprintf("sb-%d", seq),
				pod:        fmt.Sprintf("pod-%d", seq),
				serviceURL: rt.srv.URL,
				homeData:   []byte(fmt.Sprintf("home-%d", seq)),
			}
		},
	}
	mgr := newWithProvider(prov, st, br, Config{
		Pool:         "test-pool",
		Namespace:    "default",
		Harness:      "claude-agent-sdk",
		TurnTimeout:  30 * time.Second,
		ClaimTTL:     5 * time.Minute,
		IdleTTL:      0,
		Issuer:       llmproxy.NewIssuer([]byte("test-secret")),
		Snapshots:    snapStore,
		Workspaces:   wsStore,
		WorkspaceURL: "http://gateway.local",
		HolderID:     "gw-test",
	})
	t.Cleanup(func() { mgr.CloseWarm(context.Background()) })
	return mgr, prov, st
}

func createMultiActorWorkspace(t *testing.T, st *store.Memory, tenantID, id, slug string) contracts.Workspace {
	t.Helper()
	now := time.Now().UTC()
	ws := contracts.Workspace{
		ID: id, TenantID: tenantID, OwnerID: "user-1", Name: id, Slug: slug,
		Status: "active", QuotaBytes: 1 << 30, CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateWorkspace(context.Background(), ws); err != nil {
		t.Fatalf("create workspace %s: %v", id, err)
	}
	return ws
}

func createMultiActorSession(t *testing.T, st *store.Memory, tenantID, id, agentID, workspaceID, kind string) contracts.Session {
	t.Helper()
	now := time.Now().UTC()
	sess := contracts.Session{
		ID: id, TenantID: tenantID, AgentID: agentID, OwnerID: "user-1", Kind: kind,
		Status: contracts.SessionActive, WorkspaceID: workspaceID, CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateSession(context.Background(), sess); err != nil {
		t.Fatalf("create session %s: %v", id, err)
	}
	return sess
}

func createMultiActorAgent(t *testing.T, st *store.Memory, tenantID, id, model, systemPrompt string) {
	t.Helper()
	now := time.Now().UTC()
	if err := st.CreateAgent(context.Background(), contracts.Agent{
		ID: id, TenantID: tenantID, Name: id, HarnessType: "claude-agent-sdk",
		Model: model, SystemPrompt: systemPrompt, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatalf("create agent %s: %v", id, err)
	}
}

func createMultiActorActor(t *testing.T, st *store.Memory, tenantID, sessionID, id, agentID, workspaceID string, primary bool) contracts.Actor {
	t.Helper()
	now := time.Now().UTC()
	a := contracts.Actor{
		ID: id, TenantID: tenantID, SessionID: sessionID, AgentID: agentID,
		WorkspaceID: workspaceID, IsPrimary: primary, Status: contracts.ActorSuspended,
		Fidelity: contracts.FidelityRootfs, RuntimeClass: contracts.RuntimeClassGVisor,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := st.CreateActor(context.Background(), a); err != nil {
		t.Fatalf("create actor %s: %v", id, err)
	}
	return a
}

func enqueueMultiActorTurn(t *testing.T, st *store.Memory, tenantID, sessionID, turnID, actorID, orchID, text string) {
	t.Helper()
	ctx := context.Background()
	if err := st.CreateTurn(ctx, contracts.Turn{
		ID: turnID, TenantID: tenantID, SessionID: sessionID,
		ActorID: "user-1", ExecutionActorID: actorID, OrchestrationID: orchID,
		Status: contracts.TurnQueued,
	}); err != nil {
		t.Fatalf("create turn %s: %v", turnID, err)
	}
	if err := st.AppendMessage(ctx, contracts.Message{
		ID: "msg_" + turnID, TenantID: tenantID, SessionID: sessionID, TurnID: turnID,
		ExecutionActorID: actorID, Role: contracts.RoleUser,
		Parts: []contracts.Part{{Type: contracts.PartText, Text: text}},
	}); err != nil {
		t.Fatalf("append user message %s: %v", turnID, err)
	}
}

func waitDone(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func runTurnsConcurrently(t *testing.T, mgr *Manager, tenantID, sessionID string, turnIDs ...string) {
	t.Helper()
	start := make(chan struct{})
	done := make(chan struct{})
	var wg sync.WaitGroup
	for _, turnID := range turnIDs {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			<-start
			mgr.runTurn(tenantID, sessionID, id)
		}(turnID)
	}
	go func() {
		wg.Wait()
		close(done)
	}()
	close(start)
	waitDone(t, done, "concurrent turns")
}

func TestMultiActorParallelDifferentWorkspaces(t *testing.T) {
	rt := newMultiActorRuntime(2)
	defer rt.close()
	mgr, _, st := newSandboxMultiActorEnv(t, rt)
	ctx := context.Background()
	const tenantID = "tenant-1"
	wsA := createMultiActorWorkspace(t, st, tenantID, "ws-a", "ws-a")
	wsB := createMultiActorWorkspace(t, st, tenantID, "ws-b", "ws-b")
	sess := createMultiActorSession(t, st, tenantID, "sess-par", "", wsA.ID, contracts.SessionKindChat)
	actA := createMultiActorActor(t, st, tenantID, sess.ID, "act_a", "", wsA.ID, true)
	actB := createMultiActorActor(t, st, tenantID, sess.ID, "act_b", "", wsB.ID, false)
	turnA := "turn_a"
	turnB := "turn_b"
	enqueueMultiActorTurn(t, st, tenantID, sess.ID, turnA, actA.ID, "", "hello A")
	enqueueMultiActorTurn(t, st, tenantID, sess.ID, turnB, actB.ID, "", "hello B")

	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, id := range []string{turnA, turnB} {
		wg.Add(1)
		go func(turnID string) {
			defer wg.Done()
			<-start
			mgr.runTurn(tenantID, sess.ID, turnID)
		}(id)
	}
	close(start)

	// Both handler invocations must overlap before either is allowed to finish.
	for i := 0; i < 2; i++ {
		select {
		case <-rt.barrierStarted:
		case <-time.After(5 * time.Second):
			t.Fatalf("expected 2 concurrent runtime turns, saw %d (workspace lock serialized different workspaces)", i)
		}
	}
	close(rt.barrierRelease)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	waitDone(t, done, "parallel actor turns")

	if rt.maxActive.Load() < 2 {
		t.Fatalf("runtime max active turns = %d, want 2", rt.maxActive.Load())
	}
	for _, turnID := range []string{turnA, turnB} {
		turn, err := st.GetTurn(ctx, tenantID, turnID)
		if err != nil || turn.Status != contracts.TurnDone {
			t.Fatalf("turn %s = %+v err=%v, want done", turnID, turn, err)
		}
	}
	for _, wsID := range []string{wsA.ID, wsB.ID} {
		ws, err := st.GetWorkspace(ctx, tenantID, wsID)
		if err != nil || ws.CurrentVersion != 1 {
			t.Fatalf("workspace %s version = %d err=%v, want 1", wsID, ws.CurrentVersion, err)
		}
		snaps, err := st.ListWorkspaceSnapshots(ctx, tenantID, wsID, 10)
		if err != nil || len(snaps) != 1 || snaps[0].Version != 1 {
			t.Fatalf("workspace %s snapshots = %+v err=%v", wsID, snaps, err)
		}
		manifest, err := mgr.cfg.Workspaces.GetManifest(ctx, snaps[0].ManifestURI)
		if err != nil {
			t.Fatalf("workspace %s manifest: %v", wsID, err)
		}
		wantPath := "outputs/" + wsID + "-"
		found := false
		for _, e := range manifest.Entries {
			if strings.HasPrefix(e.Path, wantPath) {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("workspace %s manifest missing distinct file %q: entries=%+v", wsID, wantPath, manifest.Entries)
		}
	}
	aA, _ := st.GetActor(ctx, tenantID, actA.ID)
	aB, _ := st.GetActor(ctx, tenantID, actB.ID)
	if aA.CheckpointVersion != 1 || aB.CheckpointVersion != 1 {
		t.Fatalf("actor checkpoint versions = %d/%d, want 1/1", aA.CheckpointVersion, aB.CheckpointVersion)
	}
	if aA.CheckpointSnapshotID == "" || aB.CheckpointSnapshotID == "" || aA.CheckpointSnapshotID == aB.CheckpointSnapshotID {
		t.Fatalf("actor checkpoints not isolated: %q vs %q", aA.CheckpointSnapshotID, aB.CheckpointSnapshotID)
	}
	snapA, err := st.GetSnapshot(ctx, tenantID, aA.CheckpointSnapshotID)
	if err != nil {
		t.Fatalf("get actor A checkpoint snapshot: %v", err)
	}
	snapB, err := st.GetSnapshot(ctx, tenantID, aB.CheckpointSnapshotID)
	if err != nil {
		t.Fatalf("get actor B checkpoint snapshot: %v", err)
	}
	if snapA.S3URI == snapB.S3URI {
		t.Fatalf("checkpoint URIs collided: %s", snapA.S3URI)
	}
	dataA, err := mgr.cfg.Snapshots.Get(ctx, snapA.S3URI)
	if err != nil {
		t.Fatalf("read checkpoint A: %v", err)
	}
	dataB, err := mgr.cfg.Snapshots.Get(ctx, snapB.S3URI)
	if err != nil {
		t.Fatalf("read checkpoint B: %v", err)
	}
	if string(dataA) == string(dataB) {
		t.Fatalf("checkpoint contents not distinct: %q", dataA)
	}

	msgs, err := st.ListMessages(ctx, tenantID, sess.ID, 100)
	if err != nil {
		t.Fatalf("list messages: %v", err)
	}
	assistantByActor := map[string]string{}
	for _, msg := range msgs {
		if msg.Role != contracts.RoleAssistant {
			continue
		}
		text := ""
		for _, p := range msg.Parts {
			text += p.Text
		}
		assistantByActor[msg.ExecutionActorID] = text
	}
	if len(assistantByActor) != 2 {
		t.Fatalf("assistant messages by actor = %+v, want 2 distinct actors", assistantByActor)
	}
	if assistantByActor[actA.ID] != "reply:hello A" || assistantByActor[actB.ID] != "reply:hello B" {
		t.Fatalf("assistant messages = %+v", assistantByActor)
	}
}

func TestMultiActorSharedWorkspaceSerializes(t *testing.T) {
	rt := newMultiActorRuntime(0)
	rt.delay = 80 * time.Millisecond
	defer rt.close()
	mgr, _, st := newSandboxMultiActorEnv(t, rt)
	ctx := context.Background()
	const tenantID = "tenant-1"
	ws := createMultiActorWorkspace(t, st, tenantID, "ws-shared", "ws-shared")
	sess := createMultiActorSession(t, st, tenantID, "sess-shared", "", ws.ID, contracts.SessionKindChat)
	actA := createMultiActorActor(t, st, tenantID, sess.ID, "act_sa", "", ws.ID, true)
	actB := createMultiActorActor(t, st, tenantID, sess.ID, "act_sb", "", ws.ID, false)
	turnA := "turn_sa"
	turnB := "turn_sb"
	enqueueMultiActorTurn(t, st, tenantID, sess.ID, turnA, actA.ID, "", "shared A")
	enqueueMultiActorTurn(t, st, tenantID, sess.ID, turnB, actB.ID, "", "shared B")

	runTurnsConcurrently(t, mgr, tenantID, sess.ID, turnA, turnB)

	if got := rt.maxActive.Load(); got != 1 {
		t.Fatalf("shared-workspace turns overlapped: maxActive=%d, want 1", got)
	}
	for _, turnID := range []string{turnA, turnB} {
		turn, err := st.GetTurn(ctx, tenantID, turnID)
		if err != nil || turn.Status != contracts.TurnDone {
			t.Fatalf("turn %s = %+v err=%v, want done", turnID, turn, err)
		}
	}
	curWS, err := st.GetWorkspace(ctx, tenantID, ws.ID)
	if err != nil || curWS.CurrentVersion != 2 {
		t.Fatalf("shared workspace version = %d err=%v, want 2", curWS.CurrentVersion, err)
	}
	snaps, err := st.ListWorkspaceSnapshots(ctx, tenantID, ws.ID, 10)
	if err != nil || len(snaps) != 2 {
		t.Fatalf("shared workspace snapshots = %+v err=%v, want 2", snaps, err)
	}
	versions := map[int64]bool{}
	for _, s := range snaps {
		versions[s.Version] = true
	}
	if !versions[1] || !versions[2] {
		t.Fatalf("workspace snapshots versions = %+v, want 1 and 2", versions)
	}
	aA, _ := st.GetActor(ctx, tenantID, actA.ID)
	aB, _ := st.GetActor(ctx, tenantID, actB.ID)
	if aA.CheckpointVersion != 1 || aB.CheckpointVersion != 1 {
		t.Fatalf("actor checkpoint versions = %d/%d, want 1/1", aA.CheckpointVersion, aB.CheckpointVersion)
	}
	if rt.dehydrateN.Load() != 2 {
		t.Fatalf("dehydrate calls = %d, want 2", rt.dehydrateN.Load())
	}
}

func TestMultiActorSpecialistAgentConfigAndHistoryIsolation(t *testing.T) {
	rt := newMultiActorRuntime(0)
	defer rt.close()
	mgr, _, st := newSandboxMultiActorEnv(t, rt)
	ctx := context.Background()
	const tenantID = "tenant-1"
	wsDefault := createMultiActorWorkspace(t, st, tenantID, "ws-default", "ws-default")
	wsSpecial := createMultiActorWorkspace(t, st, tenantID, "ws-special", "ws-special")
	createMultiActorAgent(t, st, tenantID, "agent-default", "default-model", "you are default")
	createMultiActorAgent(t, st, tenantID, "agent-special", "special-model", "you are special")
	sess := createMultiActorSession(t, st, tenantID, "sess-spec", "agent-default", wsDefault.ID, contracts.SessionKindChat)
	actPrimary := createMultiActorActor(t, st, tenantID, sess.ID, "act_primary", "agent-default", wsDefault.ID, true)
	actSpecial := createMultiActorActor(t, st, tenantID, sess.ID, "act_special", "agent-special", wsSpecial.ID, false)

	now := time.Now().UTC()
	appendPrior := func(id, actorID, text string) {
		if err := st.AppendMessage(ctx, contracts.Message{
			ID: id, TenantID: tenantID, SessionID: sess.ID, TurnID: "old_" + id,
			ExecutionActorID: actorID, Role: contracts.RoleAssistant,
			Parts:     []contracts.Part{{Type: contracts.PartText, Text: text}},
			CreatedAt: now,
		}); err != nil {
			t.Fatalf("append prior %s: %v", id, err)
		}
	}
	appendPrior("msg_primary_old", "", "primary old")
	appendPrior("msg_sidecar", "act_other", "sidecar chatter")
	appendPrior("msg_spec_self", actSpecial.ID, "special old")
	appendPrior("msg_other_empty", "", "other empty old")

	turnSpec := "turn_spec"
	enqueueMultiActorTurn(t, st, tenantID, sess.ID, turnSpec, actSpecial.ID, "", "do specialist work")
	mgr.runTurn(tenantID, sess.ID, turnSpec)
	reqSpec, ok := rt.requestFor(turnSpec)
	if !ok {
		t.Fatal("runtime did not receive specialist turn")
	}
	if reqSpec.Model != "special-model" || reqSpec.SystemPrompt != "you are special" {
		t.Fatalf("specialist request model=%q prompt=%q", reqSpec.Model, reqSpec.SystemPrompt)
	}
	stockIDs := func(msgs []contracts.Message) map[string]bool {
		out := map[string]bool{}
		for _, m := range msgs {
			out[m.ID] = true
		}
		return out
	}
	specHistory := stockIDs(reqSpec.History)
	if len(specHistory) != 1 || !specHistory["msg_spec_self"] {
		t.Fatalf("specialist history = %+v, want only own prior message", specHistory)
	}

	turnPrimary := "turn_primary"
	enqueueMultiActorTurn(t, st, tenantID, sess.ID, turnPrimary, actPrimary.ID, "", "do primary work")
	mgr.runTurn(tenantID, sess.ID, turnPrimary)
	reqPrimary, ok := rt.requestFor(turnPrimary)
	if !ok {
		t.Fatal("runtime did not receive primary turn")
	}
	if reqPrimary.Model != "default-model" || reqPrimary.SystemPrompt != "you are default" {
		t.Fatalf("primary request model=%q prompt=%q", reqPrimary.Model, reqPrimary.SystemPrompt)
	}
	priHistory := stockIDs(reqPrimary.History)
	if priHistory["msg_sidecar"] || priHistory["msg_spec_self"] {
		t.Fatalf("primary history leaked worker chatter: %+v", priHistory)
	}
	if !priHistory["msg_primary_old"] || !priHistory["msg_other_empty"] {
		t.Fatalf("primary history missing legacy/session messages: %+v", priHistory)
	}
}

func runOrchestrationSubtests(t *testing.T, failSecond bool) {
	rt := newMultiActorRuntime(2)
	defer rt.close()
	if failSecond {
		rt.failContains = "FAIL"
	}
	mgr, _, st := newSandboxMultiActorEnv(t, rt)
	ctx := context.Background()
	const tenantID = "tenant-1"
	backing := createMultiActorSession(t, st, tenantID, "sess-standalone-backing", "", "", contracts.SessionKindStandalone)
	ws1 := createMultiActorWorkspace(t, st, tenantID, "ws-o1", "ws-o1")
	ws2 := createMultiActorWorkspace(t, st, tenantID, "ws-o2", "ws-o2")
	act1 := createMultiActorActor(t, st, tenantID, "", "act_standalone_1", "", ws1.ID, false)
	act2 := createMultiActorActor(t, st, tenantID, "", "act_standalone_2", "", ws2.ID, false)
	turn1 := "turn_o1"
	turn2 := "turn_o2"
	orchID := "orch_" + strings.TrimPrefix(turn1, "turn_")
	enqueueMultiActorTurn(t, st, tenantID, backing.ID, turn1, act1.ID, orchID, "task one")
	prompt2 := "task two"
	if failSecond {
		prompt2 = "FAIL task two"
	}
	enqueueMultiActorTurn(t, st, tenantID, backing.ID, turn2, act2.ID, orchID, prompt2)

	now := time.Now().UTC()
	orch := contracts.ActorOrchestration{
		ID: orchID, TenantID: tenantID, SessionID: backing.ID, CreatedBy: "user-1",
		Status: contracts.OrchestrationRunning, Title: "fanout", CreatedAt: now, UpdatedAt: now,
	}
	tasks := []contracts.OrchestrationTask{
		{
			ID: "otask_1", TenantID: tenantID, ActorID: act1.ID, SessionID: backing.ID,
			WorkspaceID: ws1.ID, TurnID: turn1, Status: contracts.TurnQueued,
		},
		{
			ID: "otask_2", TenantID: tenantID, ActorID: act2.ID, SessionID: backing.ID,
			WorkspaceID: ws2.ID, TurnID: turn2, Status: contracts.TurnQueued,
		},
	}
	if err := st.CreateOrchestration(ctx, orch, tasks); err != nil {
		t.Fatalf("create orchestration: %v", err)
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, id := range []string{turn1, turn2} {
		wg.Add(1)
		go func(turnID string) {
			defer wg.Done()
			<-start
			mgr.runTurn(tenantID, backing.ID, turnID)
		}(id)
	}
	close(start)
	for i := 0; i < 2; i++ {
		select {
		case <-rt.barrierStarted:
		case <-time.After(5 * time.Second):
			t.Fatalf("expected 2 concurrent orchestration turns, saw %d", i)
		}
	}
	close(rt.barrierRelease)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	waitDone(t, done, "orchestration turns")

	gotOrch, err := st.GetOrchestration(ctx, tenantID, orchID)
	if err != nil {
		t.Fatalf("get orchestration: %v", err)
	}
	if gotOrch.FinishedAt == nil {
		t.Fatalf("orchestration finished_at is nil: %+v", gotOrch)
	}
	wantStatus := contracts.OrchestrationCompleted
	if failSecond {
		wantStatus = contracts.OrchestrationPartialFailed
	}
	if gotOrch.Status != wantStatus {
		t.Fatalf("orchestration status = %q, want %q (tasks=%+v)", gotOrch.Status, wantStatus, gotOrch.Tasks)
	}
	if len(gotOrch.Tasks) != 2 {
		t.Fatalf("orchestration tasks = %+v", gotOrch.Tasks)
	}
	byTurn := map[string]contracts.OrchestrationTask{}
	for _, task := range gotOrch.Tasks {
		byTurn[task.TurnID] = task
	}
	task1 := byTurn[turn1]
	task2 := byTurn[turn2]
	if task1.Status != contracts.TurnDone || task1.Output != "reply:task one" {
		t.Fatalf("task1 = %+v", task1)
	}
	if !failSecond {
		if task2.Status != contracts.TurnDone || task2.Output != "reply:task two" {
			t.Fatalf("task2 = %+v", task2)
		}
	} else {
		if task2.Status != contracts.TurnFailed || task2.Error == "" || !strings.Contains(task2.Error, "FAIL task two") {
			t.Fatalf("task2 failed = %+v", task2)
		}
	}
	// Verify both standalone turns committed cleanly on their own workspaces
	// (a failed runtime turn does not advance its workspace version).
	for i, ws := range []contracts.Workspace{ws1, ws2} {
		cur, err := st.GetWorkspace(ctx, tenantID, ws.ID)
		wantVersion := int64(1)
		if failSecond && i == 1 {
			wantVersion = 0
		}
		if err != nil || cur.CurrentVersion != wantVersion {
			t.Fatalf("workspace %d version = %d err=%v, want %d", i+1, cur.CurrentVersion, err, wantVersion)
		}
	}
	a1, _ := st.GetActor(ctx, tenantID, act1.ID)
	a2, _ := st.GetActor(ctx, tenantID, act2.ID)
	wantCP2 := int64(1)
	if failSecond {
		wantCP2 = 0
	}
	if a1.CheckpointVersion != 1 || a2.CheckpointVersion != wantCP2 {
		t.Fatalf("standalone actor checkpoint versions = %d/%d, want 1/%d", a1.CheckpointVersion, a2.CheckpointVersion, wantCP2)
	}

	// Verify orchestration completion event and distinct assistant messages.
	evs, err := st.ListEvents(ctx, tenantID, backing.ID, 0, 1000)
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	foundEvent := false
	for _, ev := range evs {
		if ev.Kind != contracts.EventOrchestrationDone {
			continue
		}
		var payload struct {
			OrchestrationID string `json:"orchestration_id"`
			Status          string `json:"status"`
		}
		if err := json.Unmarshal(ev.Data, &payload); err != nil {
			t.Fatalf("unmarshal orchestration event: %v", err)
		}
		if payload.OrchestrationID == orchID && payload.Status == string(wantStatus) {
			foundEvent = true
			break
		}
	}
	if !foundEvent {
		t.Fatalf("missing %s event with status %q; events=%+v", contracts.EventOrchestrationDone, wantStatus, evs)
	}
	msgs, err := st.ListMessages(ctx, tenantID, backing.ID, 100)
	if err != nil {
		t.Fatalf("list messages: %v", err)
	}
	seen := map[string]bool{}
	for _, msg := range msgs {
		if msg.Role == contracts.RoleAssistant {
			seen[msg.ExecutionActorID] = true
		}
	}
	if !seen[act1.ID] {
		t.Fatalf("missing assistant message tagged with actor1: %+v", msgs)
	}
	if !failSecond && !seen[act2.ID] {
		t.Fatalf("missing assistant message tagged with actor2: %+v", msgs)
	}
}

func TestMultiActorStandaloneOrchestrationCompleted(t *testing.T) {
	runOrchestrationSubtests(t, false)
}

func TestMultiActorStandaloneOrchestrationPartialFailed(t *testing.T) {
	runOrchestrationSubtests(t, true)
}
