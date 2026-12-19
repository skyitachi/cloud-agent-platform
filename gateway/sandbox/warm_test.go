package sandboxmanager

import (
	"bytes"
	"context"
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

	agentsandbox "sigs.k8s.io/agent-sandbox/clients/go/sandbox"

	"gateway/broker"
	"gateway/contracts"
	"gateway/llmproxy"
	"gateway/snapshot"
	"gateway/store"
	"gateway/workspace"
)

type fakeSandbox struct {
	claim      string
	name       string
	pod        string
	serviceURL string

	mu       sync.Mutex
	runCmds  []string
	closed   bool
	homeData []byte
}

func (f *fakeSandbox) ClaimName() string   { return f.claim }
func (f *fakeSandbox) SandboxName() string { return f.name }
func (f *fakeSandbox) PodName() string     { return f.pod }
func (f *fakeSandbox) ServiceFQDN() string { return f.serviceURL }
func (f *fakeSandbox) Write(_ context.Context, _ string, _ []byte, _ ...agentsandbox.CallOption) error {
	return nil
}
func (f *fakeSandbox) Run(_ context.Context, cmd string, _ ...agentsandbox.CallOption) (*agentsandbox.ExecutionResult, error) {
	f.mu.Lock()
	f.runCmds = append(f.runCmds, cmd)
	f.mu.Unlock()
	return &agentsandbox.ExecutionResult{ExitCode: 0}, nil
}
func (f *fakeSandbox) Read(_ context.Context, _ string, _ ...agentsandbox.CallOption) ([]byte, error) {
	return f.homeData, nil
}
func (f *fakeSandbox) ReadTo(_ context.Context, _ string, w io.Writer, _ ...agentsandbox.CallOption) (int64, error) {
	data := f.homeData
	if len(data) == 0 {
		data = []byte("fake-tgz")
	}
	n, err := w.Write(data)
	return int64(n), err
}
func (f *fakeSandbox) Close(_ context.Context) error {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
	return nil
}

func (f *fakeSandbox) commands() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.runCmds))
	copy(out, f.runCmds)
	return out
}

type fakeRuntime struct {
	srv *httptest.Server

	healthy        atomic.Bool
	failTurn       atomic.Bool
	hydrateCalls   atomic.Int64
	dehydrateCalls atomic.Int64
	turnCalls      atomic.Int64
	filePutCalls   atomic.Int64

	mu       sync.Mutex
	lastReq  contracts.TurnRequest
	nativeID string
}

func newFakeRuntime(nativeID string) *fakeRuntime {
	rt := &fakeRuntime{nativeID: nativeID}
	rt.healthy.Store(true)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if !rt.healthy.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST /v1/workspace/hydrate", func(w http.ResponseWriter, _ *http.Request) {
		rt.hydrateCalls.Add(1)
		_ = json.NewEncoder(w).Encode(workspace.HydrateResponse{OK: true, Entries: 1, Bytes: 12})
	})
	mux.HandleFunc("POST /v1/workspace/dehydrate", func(w http.ResponseWriter, _ *http.Request) {
		rt.dehydrateCalls.Add(1)
		_ = json.NewEncoder(w).Encode(workspace.DehydrateResponse{OK: true})
	})
	mux.HandleFunc("PUT /v1/files/stream", func(w http.ResponseWriter, r *http.Request) {
		rt.filePutCalls.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST /v1/turns", func(w http.ResponseWriter, r *http.Request) {
		rt.turnCalls.Add(1)
		var req contracts.TurnRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		rt.mu.Lock()
		rt.lastReq = req
		nid := rt.nativeID
		rt.mu.Unlock()

		w.Header().Set("Content-Type", "application/x-ndjson")
		w.WriteHeader(http.StatusOK)
		if rt.failTurn.Load() {
			_, _ = fmt.Fprintf(w, `{"kind":"turn.failed","data":{"message":"boom"}}`+"\n")
			return
		}
		_, _ = fmt.Fprintf(w, `{"kind":"assistant.text.delta","data":{"text":"ok"}}`+"\n")
		_, _ = fmt.Fprintf(w, `{"kind":"turn.completed","data":{"result":"ok","native_id":%q,"usage":{"input_tokens":10,"output_tokens":5}}}`+"\n", nid)
	})
	rt.srv = httptest.NewServer(mux)
	return rt
}

func (rt *fakeRuntime) close() { rt.srv.Close() }

type fakeProvider struct {
	mu          sync.Mutex
	createCount int
	deleted     []string
	factory     func(seq int) *fakeSandbox
}

func (p *fakeProvider) CreateSandbox(_ context.Context, _, _ string, _ ...agentsandbox.CreateOption) (sandboxHandle, error) {
	p.mu.Lock()
	p.createCount++
	seq := p.createCount
	p.mu.Unlock()
	return p.factory(seq), nil
}

func (p *fakeProvider) DeleteSandbox(_ context.Context, claim, _ string) error {
	p.mu.Lock()
	p.deleted = append(p.deleted, claim)
	p.mu.Unlock()
	return nil
}

func (p *fakeProvider) stats() (creates int, deleted []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	cp := make([]string, len(p.deleted))
	copy(cp, p.deleted)
	return p.createCount, cp
}

func enqueueTurn(t *testing.T, st store.Store, tenantID, sessionID, text string) string {
	t.Helper()
	ctx := context.Background()
	turnID := "turn_" + store.NewID()[:12]
	if err := st.CreateTurn(ctx, contracts.Turn{
		ID: turnID, TenantID: tenantID, SessionID: sessionID,
		ActorID: "user-1", Status: contracts.TurnQueued,
	}); err != nil {
		t.Fatalf("create turn: %v", err)
	}
	if err := st.AppendMessage(ctx, contracts.Message{
		ID: "msg_" + store.NewID()[:12], TenantID: tenantID, SessionID: sessionID, TurnID: turnID,
		Role: contracts.RoleUser, Parts: []contracts.Part{{Type: contracts.PartText, Text: text}},
	}); err != nil {
		t.Fatalf("append user message: %v", err)
	}
	return turnID
}

func setupTestEnv(t *testing.T, rt *fakeRuntime, idleTTL time.Duration, maxWarm int) (*Manager, *fakeProvider, store.Store, contracts.Session) {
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
			}
		},
	}
	mgr := newWithProvider(prov, st, br, Config{
		Pool:         "test-pool",
		Namespace:    "default",
		Harness:      "claude-agent-sdk",
		TurnTimeout:  30 * time.Second,
		ClaimTTL:     5 * time.Minute,
		IdleTTL:      idleTTL,
		MaxWarmPods:  maxWarm,
		Issuer:       llmproxy.NewIssuer([]byte("test-secret")),
		Snapshots:    snapStore,
		Workspaces:   wsStore,
		WorkspaceURL: "http://gateway.local",
		HolderID:     "gw-test",
	})
	t.Cleanup(func() {
		mgr.CloseWarm(context.Background())
	})

	ctx := context.Background()
	ws, err := st.EnsureDefaultWorkspace(ctx, "tenant-1", "user-1")
	if err != nil {
		t.Fatalf("ensure workspace: %v", err)
	}
	sess := contracts.Session{
		ID: "sess-1", TenantID: "tenant-1", OwnerID: "user-1",
		Status: contracts.SessionCreated, WorkspaceID: ws.ID,
	}
	if err := st.CreateSession(ctx, sess); err != nil {
		t.Fatalf("create session: %v", err)
	}
	return mgr, prov, st, sess
}

func TestWarmReuseSkipsClaimAndHydrate(t *testing.T) {
	rt := newFakeRuntime("claude-native-1")
	defer rt.close()
	mgr, prov, st, sess := setupTestEnv(t, rt, 5*time.Minute, 4)

	// Turn 1: cold claim.
	t1 := enqueueTurn(t, st, sess.TenantID, sess.ID, "hello 1")
	mgr.runTurn(sess.TenantID, sess.ID, t1)

	creates, deleted := prov.stats()
	if creates != 1 || len(deleted) != 0 {
		t.Fatalf("after turn 1: creates=%d deleted=%v, want 1 and []", creates, deleted)
	}

	// Turn 2 (same session & workspace): should reuse warm pod, skip hydrate & checkpoint restore.
	t2 := enqueueTurn(t, st, sess.TenantID, sess.ID, "hello 2")
	mgr.runTurn(sess.TenantID, sess.ID, t2)

	creates, deleted = prov.stats()
	if creates != 1 {
		t.Fatalf("expected warm hit with creates=1, got %d", creates)
	}
	if len(deleted) != 0 {
		t.Fatalf("expected warm pod retained, got deleted=%v", deleted)
	}
	if got := rt.hydrateCalls.Load(); got != 0 {
		t.Fatalf("expected 0 hydrate calls (turn 1 had no prior snapshot, turn 2 skipped), got %d", got)
	}
	if got := rt.filePutCalls.Load(); got != 0 {
		t.Fatalf("expected 0 checkpoint restore uploads on warm hit, got %d", got)
	}
	if got := rt.turnCalls.Load(); got != 2 {
		t.Fatalf("expected 2 turn executions, got %d", got)
	}
	rt.mu.Lock()
	lastReq := rt.lastReq
	rt.mu.Unlock()
	if lastReq.Resume == nil || lastReq.Resume.NativeID != "claude-native-1" {
		t.Fatalf("expected native resume id on turn 2, got %+v", lastReq.Resume)
	}
}

func TestWarmReuseRehydratesOnExternalWorkspaceChange(t *testing.T) {
	rt := newFakeRuntime("claude-native-1")
	defer rt.close()
	mgr, prov, st, sess := setupTestEnv(t, rt, 5*time.Minute, 4)

	t1 := enqueueTurn(t, st, sess.TenantID, sess.ID, "turn 1")
	mgr.runTurn(sess.TenantID, sess.ID, t1)

	// Simulate an external workspace mutation (e.g. another replica or file upload API)
	// advancing the workspace version.
	ctx := context.Background()
	ws, err := st.GetWorkspace(ctx, sess.TenantID, sess.WorkspaceID)
	if err != nil {
		t.Fatalf("get workspace: %v", err)
	}
	mURI, err := mgr.cfg.Workspaces.PutManifest(ctx, sess.TenantID, ws.ID, ws.CurrentVersion+1, workspace.Manifest{
		Version: ws.CurrentVersion + 1, WorkspaceID: ws.ID,
	})
	if err != nil {
		t.Fatalf("put manifest: %v", err)
	}
	if err := st.CommitWorkspaceVersion(ctx, contracts.WorkspaceVersionCommit{
		TenantID:        sess.TenantID,
		WorkspaceID:     ws.ID,
		ExpectedVersion: ws.CurrentVersion,
		ManifestURI:     mURI,
	}); err != nil {
		t.Fatalf("commit external snapshot: %v", err)
	}

	t2 := enqueueTurn(t, st, sess.TenantID, sess.ID, "turn 2")
	mgr.runTurn(sess.TenantID, sess.ID, t2)

	creates, _ := prov.stats()
	if creates != 1 {
		t.Fatalf("expected warm pod still reused (creates=1), got %d", creates)
	}
	if got := rt.hydrateCalls.Load(); got != 1 {
		t.Fatalf("expected workspace re-hydrate after external version bump, got %d", got)
	}
}

func TestWarmReuseCrossSessionCleansAgentHome(t *testing.T) {
	rt := newFakeRuntime("claude-native-a")
	defer rt.close()
	mgr, prov, st, sessA := setupTestEnv(t, rt, 5*time.Minute, 4)

	var firstSB *fakeSandbox
	origFactory := prov.factory
	prov.factory = func(seq int) *fakeSandbox {
		sb := origFactory(seq)
		if seq == 1 {
			firstSB = sb
		}
		return sb
	}

	t1 := enqueueTurn(t, st, sessA.TenantID, sessA.ID, "session A turn 1")
	mgr.runTurn(sessA.TenantID, sessA.ID, t1)

	// Create session B sharing the same workspace.
	sessB := contracts.Session{
		ID: "sess-2", TenantID: sessA.TenantID, OwnerID: sessA.OwnerID,
		Status: contracts.SessionCreated, WorkspaceID: sessA.WorkspaceID,
	}
	if err := st.CreateSession(context.Background(), sessB); err != nil {
		t.Fatalf("create session B: %v", err)
	}

	t2 := enqueueTurn(t, st, sessB.TenantID, sessB.ID, "session B turn 1")
	mgr.runTurn(sessB.TenantID, sessB.ID, t2)

	creates, _ := prov.stats()
	if creates != 1 {
		t.Fatalf("expected warm pod reused across sessions on same workspace, got creates=%d", creates)
	}
	if got := rt.hydrateCalls.Load(); got != 1 {
		t.Fatalf("expected workspace re-hydrate on session switch, got %d", got)
	}
	foundClean := false
	for _, cmd := range firstSB.commands() {
		if strings.Contains(cmd, "find /agent-home -mindepth 1") {
			foundClean = true
			break
		}
	}
	if !foundClean {
		t.Fatalf("expected /agent-home cleanup command on session switch, got cmds=%v", firstSB.commands())
	}
}

func TestWarmEvictsUnhealthyPodAndReclaims(t *testing.T) {
	rt := newFakeRuntime("claude-native-1")
	defer rt.close()
	mgr, prov, st, sess := setupTestEnv(t, rt, 5*time.Minute, 4)

	t1 := enqueueTurn(t, st, sess.TenantID, sess.ID, "turn 1")
	mgr.runTurn(sess.TenantID, sess.ID, t1)

	// Mark runtime unhealthy so the warm health probe fails.
	rt.healthy.Store(false)
	t2 := enqueueTurn(t, st, sess.TenantID, sess.ID, "turn 2")
	// Re-enable health after claim-1 is evicted? Since turn 2 runs on the new claim
	// which only calls /v1/turns (not /healthz), failing /healthz only affects takeWarm.
	mgr.runTurn(sess.TenantID, sess.ID, t2)

	creates, deleted := prov.stats()
	if creates != 2 {
		t.Fatalf("expected fresh claim after unhealthy probe (creates=2), got %d", creates)
	}
	if len(deleted) != 1 || deleted[0] != "claim-1" {
		t.Fatalf("expected unhealthy claim-1 deleted, got %v", deleted)
	}
}

func TestFailedTurnNeverKeptWarm(t *testing.T) {
	rt := newFakeRuntime("claude-native-1")
	defer rt.close()
	mgr, prov, st, sess := setupTestEnv(t, rt, 5*time.Minute, 4)

	rt.failTurn.Store(true)
	t1 := enqueueTurn(t, st, sess.TenantID, sess.ID, "will fail")
	mgr.runTurn(sess.TenantID, sess.ID, t1)

	creates, deleted := prov.stats()
	if creates != 1 || len(deleted) != 1 || deleted[0] != "claim-1" {
		t.Fatalf("expected failed turn to release immediately: creates=%d deleted=%v", creates, deleted)
	}
}

func TestWarmIdleTimeoutAndLRUEviction(t *testing.T) {
	rt := newFakeRuntime("claude-native-1")
	defer rt.close()
	mgr, prov, st, sess1 := setupTestEnv(t, rt, 80*time.Millisecond, 1)

	// Run turn on workspace 1 -> kept warm.
	t1 := enqueueTurn(t, st, sess1.TenantID, sess1.ID, "ws1")
	mgr.runTurn(sess1.TenantID, sess1.ID, t1)

	// Create workspace 2 + session 2; MaxWarmPods=1 should LRU-evict ws1.
	ctx := context.Background()
	ws2 := contracts.Workspace{ID: "ws-2", TenantID: "tenant-1", OwnerID: "user-1", Name: "ws2"}
	if err := st.CreateWorkspace(ctx, ws2); err != nil {
		t.Fatalf("create ws2: %v", err)
	}
	sess2 := contracts.Session{ID: "sess-ws2", TenantID: "tenant-1", OwnerID: "user-1", Status: contracts.SessionCreated, WorkspaceID: ws2.ID}
	if err := st.CreateSession(ctx, sess2); err != nil {
		t.Fatalf("create sess2: %v", err)
	}
	t2 := enqueueTurn(t, st, sess2.TenantID, sess2.ID, "ws2")
	mgr.runTurn(sess2.TenantID, sess2.ID, t2)

	// Wait for LRU async release + idle timeout eviction of claim-2.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, deleted := prov.stats()
		if len(deleted) == 2 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	_, deleted := prov.stats()
	t.Fatalf("expected both claim-1 (LRU) and claim-2 (idle timeout) to be evicted, got deleted=%v", deleted)
}

func TestWarmDisabledWhenIdleTTLZero(t *testing.T) {
	rt := newFakeRuntime("claude-native-1")
	defer rt.close()
	mgr, prov, st, sess := setupTestEnv(t, rt, 0, 4)

	t1 := enqueueTurn(t, st, sess.TenantID, sess.ID, "turn 1")
	mgr.runTurn(sess.TenantID, sess.ID, t1)

	creates, deleted := prov.stats()
	if creates != 1 || len(deleted) != 1 {
		t.Fatalf("expected immediate release when IdleTTL=0, got creates=%d deleted=%v", creates, deleted)
	}
	_ = bytes.NewReader(nil)
}
