// Package sandboxmanager is the P0 bridge between the session control plane
// and Agent Sandbox: claim a Pod, restore the latest dual snapshot, run one
// structured turn, persist events and a new snapshot pair, and release.
package sandboxmanager

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	agentsandbox "sigs.k8s.io/agent-sandbox/clients/go/sandbox"

	actormanager "gateway/actor"
	"gateway/broker"
	"gateway/contracts"
	"gateway/llmproxy"
	"gateway/metrics"
	"gateway/snapshot"
	"gateway/store"
	"gateway/workspace"
)

// ActorLifecycle is implemented by gateway/actor.Manager. When set, the
// manager delegates sandbox claim/reuse/suspend to the actor abstraction and
// bypasses the legacy per-turn IDLE_WARM reuse path.
type ActorLifecycle interface {
	ResumeForTurn(ctx context.Context, sess contracts.Session, turnID, workspaceID string) (actormanager.ResumeResult, error)
	AfterTurn(ctx context.Context, a contracts.Actor, w store.Worker, sb *agentsandbox.Sandbox, committed bool, committedWSVersion, committedCPVersion int64)
}

// actorByIDResumer is an optional capability implemented by
// gateway/actor.Manager. When available the sandbox manager routes each turn
// to its explicit execution actor instead of the session primary actor.
// Keeping it optional preserves compatibility with legacy test fakes that only
// implement ActorLifecycle.
type actorByIDResumer interface {
	ResumeActorForTurn(ctx context.Context, sess contracts.Session, actorID, turnID, workspaceID string) (actormanager.ResumeResult, error)
}

// SuspendWarmIdleActor delegates pre-PATCH warm-actor suspension to the actor
// lifecycle manager so the live Holder sandbox and claim are properly released
// (instead of the store-only fallback path).
func (m *Manager) SuspendWarmIdleActor(ctx context.Context, tenantID, actorID string, allowCheckpoint bool) error {
	type warmSuspender interface {
		SuspendWarmIdleActor(ctx context.Context, tenantID, actorID string, allowCheckpoint bool) error
	}
	s, ok := m.cfg.Actors.(warmSuspender)
	if !ok {
		return fmt.Errorf("actor lifecycle manager does not support warm suspend")
	}
	return s.SuspendWarmIdleActor(ctx, tenantID, actorID, allowCheckpoint)
}

type Config struct {
	Pool        string
	Namespace   string
	Harness     string
	TurnTimeout time.Duration
	ClaimTTL    time.Duration

	// Actors, when set, owns the sandbox claim/reuse/suspend lifecycle.
	// Nil keeps the legacy per-turn claim/release + IDLE_WARM behavior.
	Actors ActorLifecycle

	// LLMBaseURL is the proxy URL the sandbox should use. Empty disables
	// per-turn LLM binding (dev/mock).
	LLMBaseURL  string
	Issuer      *llmproxy.Issuer
	LLMTokenTTL time.Duration

	// Snapshots is the object store for session checkpoint tarballs and
	// legacy per-session workspace snapshots.
	Snapshots snapshot.Store

	// Workspaces is the newer content-addressed workspace store.
	Workspaces workspace.Store

	// WorkspaceURL is the gateway base URL reachable from inside the sandbox
	// runtime (for manifest/blob sync).
	WorkspaceURL string

	// EffectsURL is the gateway base URL reachable from inside the sandbox
	// runtime for /internal/effects and /internal/mcp side-effect calls.
	// When empty, falls back to WorkspaceURL.
	EffectsURL string

	// OutboxNotify optionally wakes the local outbox dispatcher immediately
	// after a turn commits an outbox delivery.
	OutboxNotify func()

	// HolderID identifies this gateway process in workspace leases.
	HolderID string

	// Staging tracks blobs uploaded by in-flight turns for quota and orphan
	// cleanup (optional in tests).
	Staging *workspace.Staging

	// MaxConcurrent limits concurrent sandbox turns across all tenants.
	MaxConcurrent int
	// MaxTenantConcurrent limits concurrent turns per tenant.
	MaxTenantConcurrent int
	// TenantDailyTokenLimit fails new turns once a tenant's UTC-day
	// input+output tokens reach this value; 0 disables the check.
	TenantDailyTokenLimit int64
	// LeaseHeartbeat is the interval for renewing workspace leases.
	LeaseHeartbeat time.Duration

	// IdleTTL keeps a healthy sandbox Pod warm in IDLE_WARM state after a
	// successful turn so consecutive turns on the same workspace/session skip
	// Claim and redundant hydration. 0 disables warm reuse.
	IdleTTL time.Duration
	// MaxWarmPods caps the number of IDLE_WARM sandboxes held per gateway
	// replica (LRU evicted when full). Defaults to MaxConcurrent (or 4).
	MaxWarmPods int

	// Model is sent to the runtime; empty uses the harness default.
	Model string
}

type Manager struct {
	provider sandboxProvider
	store    store.Store
	broker   broker.Broker
	cfg      Config

	queueMu sync.Mutex
	queues  map[string]chan struct{}

	turnSem    chan struct{}
	tenantMu   sync.Mutex
	tenantSems map[string]chan struct{}

	dispatchMu sync.Mutex
	dispatched map[string]bool

	runsMu sync.Mutex
	runs   map[string]*activeRun

	orchMu    sync.Mutex
	orchLocks map[string]*keyedMutex

	warmMu      sync.Mutex
	warm        map[string]*warmEntry
	warmClosing bool

	runWG sync.WaitGroup

	httpClient *http.Client
	syncClient *http.Client
	clock      func() time.Time
}

type activeRun struct {
	cancel     context.CancelFunc
	runtimeURL string
}

var activeTurnCount atomic.Int64

// workspaceSem returns a 1-slot semaphore that serializes turns for one
// workspace within this gateway process; PostgreSQL workspace_leases still
// protect across replicas.
func (m *Manager) workspaceSem(workspaceID string) chan struct{} {
	m.queueMu.Lock()
	defer m.queueMu.Unlock()
	if m.queues == nil {
		m.queues = map[string]chan struct{}{}
	}
	ch, ok := m.queues[workspaceID]
	if !ok {
		ch = make(chan struct{}, 1)
		m.queues[workspaceID] = ch
	}
	return ch
}

func New(client *agentsandbox.Client, st store.Store, br broker.Broker, cfg Config) *Manager {
	var provider sandboxProvider
	if client != nil {
		provider = sdkProvider{client: client}
	}
	return newWithProvider(provider, st, br, cfg)
}

func newWithProvider(provider sandboxProvider, st store.Store, br broker.Broker, cfg Config) *Manager {
	if cfg.Harness == "" {
		cfg.Harness = "claude-agent-sdk"
	}
	if cfg.TurnTimeout <= 0 {
		cfg.TurnTimeout = 10 * time.Minute
	}
	if cfg.ClaimTTL <= 0 {
		cfg.ClaimTTL = 30 * time.Minute
	}
	if cfg.LLMTokenTTL <= 0 {
		cfg.LLMTokenTTL = 15 * time.Minute
	}
	dialer := (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	m := &Manager{
		provider:   provider,
		store:      st,
		broker:     br,
		cfg:        cfg,
		queues:     map[string]chan struct{}{},
		tenantSems: map[string]chan struct{}{},
		dispatched: map[string]bool{},
		runs:       map[string]*activeRun{},
		orchLocks:  map[string]*keyedMutex{},
		warm:       map[string]*warmEntry{},
		httpClient: &http.Client{Transport: &http.Transport{
			Proxy:                 nil,
			DialContext:           dialer,
			MaxIdleConnsPerHost:   4,
			IdleConnTimeout:       30 * time.Second,
			ResponseHeaderTimeout: 60 * time.Second,
		}},
		// syncClient has no ResponseHeaderTimeout because large workspace
		// hydrate/dehydrate calls complete I/O before writing HTTP headers;
		// per-call context deadlines bound execution instead.
		syncClient: &http.Client{Transport: &http.Transport{
			Proxy:               nil,
			DialContext:         dialer,
			MaxIdleConnsPerHost: 4,
			IdleConnTimeout:     30 * time.Second,
		}},
	}
	if cfg.MaxConcurrent > 0 {
		m.turnSem = make(chan struct{}, cfg.MaxConcurrent)
	}
	return m
}

func (m *Manager) cleanupStagedUploads(tenantID, turnID string) {
	if m.cfg.Staging == nil || m.cfg.Workspaces == nil {
		return
	}
	tenant, shas := m.cfg.Staging.Take(turnID)
	if tenant != "" {
		tenantID = tenant
	}
	if len(shas) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if n, err := m.cfg.Workspaces.RemoveUnreferencedBlobs(ctx, tenantID, shas); err != nil {
		log.Printf("[workspace] cleanup staged blobs for turn %s: %v", turnID, err)
	} else if n > 0 {
		log.Printf("[workspace] cleaned %d orphan staged blob(s) for turn %s", n, turnID)
	}
}

// Dispatch runs a turn asynchronously. The HTTP handler returns 202 first.
func (m *Manager) Dispatch(tenantID, sessionID, turnID string) {
	m.dispatchMu.Lock()
	if m.dispatched[turnID] {
		m.dispatchMu.Unlock()
		return
	}
	m.dispatched[turnID] = true
	m.dispatchMu.Unlock()
	m.runWG.Add(1)
	go func() {
		defer m.runWG.Done()
		m.runTurn(tenantID, sessionID, turnID)
	}()
}

// Wait blocks until all dispatched turns finish or ctx expires (graceful drain).
func (m *Manager) Wait(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		m.runWG.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *Manager) clearDispatch(turnID string) {
	m.dispatchMu.Lock()
	delete(m.dispatched, turnID)
	m.dispatchMu.Unlock()
}

// ResumeQueued re-dispatches turns left queued in PostgreSQL (for example
// after a gateway restart). Already-dispatched turns are skipped.
func (m *Manager) ResumeQueued(ctx context.Context) error {
	turns, err := m.store.ListQueuedTurns(ctx, 200)
	if err != nil {
		return err
	}
	for _, t := range turns {
		m.Dispatch(t.TenantID, t.SessionID, t.ID)
	}
	return nil
}

// Interrupt asks the sandbox runtime to abort the active turn and cancels the
// gateway-side streaming context. Queued turns are handled by their runTurn
// loop observing the DB status.
func (m *Manager) Interrupt(_ context.Context, tenantID, sessionID, turnID string) error {
	m.runsMu.Lock()
	run := m.runs[turnID]
	var runtimeURL string
	if run != nil {
		runtimeURL = run.runtimeURL
	}
	m.runsMu.Unlock()
	if run == nil {
		return nil
	}
	if runtimeURL != "" {
		ictx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		req, err := http.NewRequestWithContext(ictx, http.MethodPost,
			runtimeURL+"/v1/turns/"+url.PathEscape(turnID)+"/interrupt", nil)
		if err == nil {
			resp, err := m.httpClient.Do(req)
			if err == nil {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
				_ = resp.Body.Close()
			} else {
				log.Printf("[sandbox] turn %s runtime interrupt: %v", turnID, err)
			}
		}
		cancel()
	}
	run.cancel()
	return nil
}

func (m *Manager) setRun(turnID string, run *activeRun) {
	m.runsMu.Lock()
	m.runs[turnID] = run
	m.runsMu.Unlock()
}

func (m *Manager) clearRun(turnID string, run *activeRun) {
	m.runsMu.Lock()
	if m.runs[turnID] == run {
		delete(m.runs, turnID)
	}
	m.runsMu.Unlock()
}

func (m *Manager) setRuntimeURL(turnID, runtimeURL string) {
	m.runsMu.Lock()
	if run := m.runs[turnID]; run != nil {
		run.runtimeURL = runtimeURL
	}
	m.runsMu.Unlock()
}

func (m *Manager) tenantSem(tenantID string) chan struct{} {
	if m.cfg.MaxTenantConcurrent <= 0 {
		return nil
	}
	m.tenantMu.Lock()
	defer m.tenantMu.Unlock()
	if m.tenantSems == nil {
		m.tenantSems = map[string]chan struct{}{}
	}
	ch, ok := m.tenantSems[tenantID]
	if !ok {
		ch = make(chan struct{}, m.cfg.MaxTenantConcurrent)
		m.tenantSems[tenantID] = ch
	}
	return ch
}

func (m *Manager) turnCanceled(ctx context.Context, tenantID, turnID string) bool {
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	t, err := m.store.GetTurn(cctx, tenantID, turnID)
	return err == nil && (t.Status == contracts.TurnCanceled || t.Status == contracts.TurnFailed || t.Status == contracts.TurnDone)
}

func (m *Manager) acquireSlot(ctx context.Context, ch chan struct{}, tenantID, sessionID, turnID, label string) bool {
	if ch == nil {
		return true
	}
	for {
		select {
		case ch <- struct{}{}:
			return true
		case <-time.After(500 * time.Millisecond):
			if m.turnCanceled(ctx, tenantID, turnID) {
				return false
			}
		case <-ctx.Done():
			if m.turnCanceled(context.Background(), tenantID, turnID) {
				return false
			}
			m.fail(tenantID, sessionID, turnID, "timed out waiting for "+label)
			return false
		}
	}
}

func (m *Manager) heartbeatLease(ctx context.Context, workspaceID string, fencingToken int64, ttl, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := m.store.RenewWorkspaceLease(rctx, workspaceID, fencingToken, time.Now().UTC().Add(ttl))
			cancel()
			if err != nil {
				log.Printf("[workspace] renew lease %s: %v", workspaceID, err)
			}
		}
	}
}

func runtimeBaseURL(sb sandboxHandle) string {
	fqdn := strings.TrimSpace(sb.ServiceFQDN())
	if fqdn == "" {
		return ""
	}
	if strings.HasPrefix(fqdn, "http://") || strings.HasPrefix(fqdn, "https://") {
		return strings.TrimRight(fqdn, "/")
	}
	return "http://" + strings.TrimRight(fqdn, "/") + ":8888"
}

func (m *Manager) runTurn(tenantID, sessionID, turnID string) {
	startedAt := time.Now()
	metrics.CounterAdd("ccs_turns_started_total", "Turns started by the sandbox manager", 1)
	metrics.GaugeSet("ccs_turns_active", "Turns currently running", activeTurnCount.Add(1))
	defer func() {
		metrics.GaugeSet("ccs_turns_active", "Turns currently running", activeTurnCount.Add(-1))
		metrics.Observe("ccs_turn_duration_seconds", "End-to-end turn duration in seconds", time.Since(startedAt).Seconds())
	}()
	ctx, cancel := context.WithTimeout(context.Background(), m.cfg.TurnTimeout)
	run := &activeRun{cancel: cancel}
	m.setRun(turnID, run)
	defer func() {
		m.clearRun(turnID, run)
		m.clearDispatch(turnID)
		cancel()
	}()
	defer m.cleanupStagedUploads(tenantID, turnID)

	turn, err := m.store.GetTurn(ctx, tenantID, turnID)
	if err != nil {
		log.Printf("[sandbox] turn %s: %v", turnID, err)
		return
	}
	var (
		orchAssistantText string
		orchErrMsg        string
	)
	if strings.TrimSpace(turn.OrchestrationID) != "" {
		defer func() {
			sctx, scancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer scancel()
			m.syncOrchestrationOnTurnEnd(sctx, tenantID, sessionID, turn, orchAssistantText, orchErrMsg)
		}()
	}
	failRun := func(msg string) {
		orchErrMsg = msg
		m.fail(tenantID, sessionID, turnID, msg)
	}

	sess, err := m.store.GetSession(ctx, tenantID, sessionID)
	if err != nil {
		failRun("get session: " + err.Error())
		return
	}

	// Resolve the explicit execution actor for this turn (falling back to the
	// session's primary actor for legacy callers).
	var execActor contracts.Actor
	if id := strings.TrimSpace(turn.ExecutionActorID); id != "" {
		a, aerr := m.store.GetActor(ctx, tenantID, id)
		if aerr != nil {
			failRun("resolve execution actor: " + aerr.Error())
			return
		}
		if a.SessionID != "" && a.SessionID != sess.ID {
			failRun(fmt.Sprintf("execution actor %s belongs to another session", id))
			return
		}
		execActor = a
	} else if m.store != nil {
		if a, aerr := m.store.GetActorBySession(ctx, tenantID, sess.ID); aerr == nil {
			execActor = a
		} else if !errors.Is(aerr, store.ErrNotFound) {
			log.Printf("[sandbox] turn %s resolve session actor: %v", turnID, aerr)
		}
	}

	// Workspace resolution: the execution actor's own workspace wins; fall
	// back to the session workspace and finally the tenant default workspace.
	workspaceID := strings.TrimSpace(execActor.WorkspaceID)
	if workspaceID == "" {
		workspaceID = strings.TrimSpace(sess.WorkspaceID)
	}
	if workspaceID == "" {
		ws, werr := m.store.EnsureDefaultWorkspace(ctx, tenantID, sess.OwnerID)
		if werr != nil {
			failRun("ensure default workspace: " + werr.Error())
			return
		}
		workspaceID = ws.ID
		if err := m.store.SetSessionWorkspace(ctx, tenantID, sessionID, workspaceID); err != nil {
			failRun("bind session workspace: " + err.Error())
			return
		}
		sess.WorkspaceID = workspaceID
	}

	// Serialize per workspace in-process, then apply global and per-tenant
	// concurrency limits before acquiring a database lease/sandbox.
	sem := m.workspaceSem(workspaceID)
	if !m.acquireSlot(ctx, sem, tenantID, sessionID, turnID, "workspace queue") {
		return
	}
	defer func() { <-sem }()
	if !m.acquireSlot(ctx, m.turnSem, tenantID, sessionID, turnID, "global concurrency limit") {
		return
	}
	if m.turnSem != nil {
		defer func() { <-m.turnSem }()
	}
	tenantSem := m.tenantSem(tenantID)
	if !m.acquireSlot(ctx, tenantSem, tenantID, sessionID, turnID, "tenant concurrency limit") {
		return
	}
	if tenantSem != nil {
		defer func() { <-tenantSem }()
	}
	if m.cfg.TenantDailyTokenLimit > 0 {
		now := time.Now().UTC()
		dayStart := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
		if totals, err := m.store.UsageTotalsSince(ctx, tenantID, dayStart); err == nil &&
			totals.InputTokens+totals.OutputTokens >= m.cfg.TenantDailyTokenLimit {
			failRun("tenant daily token budget exceeded")
			return
		}
	}

	leaseTTL := m.cfg.TurnTimeout + 2*time.Minute
	var lease contracts.WorkspaceLease
	for {
		if t, err := m.store.GetTurn(ctx, tenantID, turnID); err == nil {
			if t.Status == contracts.TurnCanceled || t.Status == contracts.TurnFailed || t.Status == contracts.TurnDone {
				return
			}
		}
		l, err := m.store.AcquireWorkspaceLease(ctx, contracts.WorkspaceLease{
			WorkspaceID: workspaceID,
			TenantID:    tenantID,
			HolderID:    m.cfg.HolderID,
			SessionID:   sessionID,
			TurnID:      turnID,
			ExpiresAt:   time.Now().UTC().Add(leaseTTL),
		})
		if err == nil {
			lease = l
			break
		}
		if errors.Is(err, store.ErrConflict) {
			select {
			case <-ctx.Done():
				if t, gerr := m.store.GetTurn(context.Background(), tenantID, turnID); gerr == nil && t.Status == contracts.TurnCanceled {
					return
				}
				failRun("timed out waiting for workspace lease")
				return
			case <-time.After(500 * time.Millisecond):
				continue
			}
		}
		failRun("acquire workspace lease: " + err.Error())
		return
	}
	heartbeatInterval := m.cfg.LeaseHeartbeat
	if heartbeatInterval <= 0 {
		heartbeatInterval = 30 * time.Second
	}
	if maxInterval := leaseTTL / 3; maxInterval > 0 && heartbeatInterval > maxInterval {
		heartbeatInterval = maxInterval
	}
	if heartbeatInterval < time.Second {
		heartbeatInterval = time.Second
	}
	leaseCtx, stopHeartbeat := context.WithCancel(context.Background())
	go m.heartbeatLease(leaseCtx, workspaceID, lease.FencingToken, leaseTTL, heartbeatInterval)
	defer func() {
		stopHeartbeat()
		rctx, rcancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer rcancel()
		_ = m.store.ReleaseWorkspaceLease(rctx, workspaceID, lease.FencingToken)
	}()

	started, err := m.store.MarkTurnRunning(ctx, tenantID, turnID)
	if err != nil {
		failRun("mark turn running: " + err.Error())
		return
	}
	if !started {
		log.Printf("[sandbox] turn %s was canceled before it started", turnID)
		return
	}

	resolved := m.agentConfig(ctx, sess, execActor)
	harness, model := resolved.harness, resolved.model
	expectedWS, expectedCP, err := m.restore(ctx, sess, execActor, workspaceID, turnID)
	if err != nil {
		failRun("restore snapshot: " + err.Error())
		return
	}

	var (
		sb                 sandboxHandle
		actorSB            *agentsandbox.Sandbox
		actor              contracts.Actor
		worker             store.Worker
		resume             actormanager.ResumeResult
		runtimeURL         string
		claimedAt          time.Time
		hydrateOpts        hydrateOptions
		committed          bool
		committedWSVersion int64
		committedCPVersion int64
	)
	if m.cfg.Actors != nil {
		// Actor lifecycle owns sandbox claim/reuse/suspend. The legacy
		// IDLE_WARM path below is only for non-actor manager configurations.
		claimStart := time.Now()
		if r, ok := m.cfg.Actors.(actorByIDResumer); ok {
			resume, err = r.ResumeActorForTurn(ctx, sess, execActor.ID, turnID, workspaceID)
		} else {
			resume, err = m.cfg.Actors.ResumeForTurn(ctx, sess, turnID, workspaceID)
		}
		metrics.Observe("ccs_sandbox_claim_duration_seconds", "Sandbox claim latency in seconds", time.Since(claimStart).Seconds())
		if err != nil {
			failRun("claim sandbox: " + err.Error())
			return
		}
		sb = resume.Sandbox
		actorSB = resume.Sandbox
		actor = resume.Actor
		worker = resume.Worker
		runtimeURL = runtimeBaseURL(sb)
		hydrateOpts = hydrateOptions{
			// Memory snapshots already include /agent-home; only legacy
			// rootfs/volumes resumes need the per-session tarball restore.
			skipCheckpoint: !resume.NeedsAgentHomeHydrate,
			skipWorkspace:  !resume.NeedsWorkspaceSync && resume.HydratedWorkspaceVersion == expectedWS,
			// When reusing a warm Pod or resuming a memory/rootfs snapshot,
			// the workspace likely already has most files on disk.
			incrementalWorkspace: resume.Reused ||
				resume.RestoredFidelity == contracts.FidelityMemory ||
				resume.RestoredFidelity == contracts.FidelityRootfs,
		}
	} else {
		if warm, hit := m.takeWarm(ctx, tenantID, workspaceID, harness); hit {
			metrics.CounterAdd("ccs_sandbox_warm_hits_total", "Turns that reused an IDLE_WARM sandbox", 1)
			sb = warm.sb
			runtimeURL = warm.runtimeURL
			claimedAt = warm.claimedAt
			sameSession := warm.sessionID == sessionID
			hydrateOpts = hydrateOptions{
				// Skip workspace hydrate only when the workspace version matches
				// and it's the same session (so cross-session .workspace/
				// transcripts stay fresh when another session takes over).
				skipWorkspace:        sameSession && warm.workspaceVersion == expectedWS,
				skipCheckpoint:       sameSession && warm.checkpointVersion == expectedCP,
				cleanAgentHome:       !(sameSession && warm.checkpointVersion == expectedCP),
				incrementalWorkspace: true,
			}
			if hydrateOpts.skipWorkspace {
				metrics.CounterAdd("ccs_sandbox_warm_hydrate_skipped_total", "Turns that skipped workspace CAS hydrate via IDLE_WARM", 1)
			}
			if hydrateOpts.skipCheckpoint {
				metrics.CounterAdd("ccs_sandbox_warm_checkpoint_skipped_total", "Turns that skipped /agent-home restore via IDLE_WARM", 1)
			}
			log.Printf("[sandbox] turn %s reused warm sandbox=%s pod=%s workspace=%s skipWS=%v skipCP=%v",
				turnID, sb.SandboxName(), sb.PodName(), workspaceID, hydrateOpts.skipWorkspace, hydrateOpts.skipCheckpoint)
		} else {
			metrics.CounterAdd("ccs_sandbox_warm_misses_total", "Turns that claimed a fresh sandbox from the pool", 1)
			claimStart := time.Now()
			sb, err = m.provider.CreateSandbox(ctx, m.cfg.Pool, m.cfg.Namespace,
				agentsandbox.WithShutdownAfter(m.cfg.ClaimTTL))
			metrics.Observe("ccs_sandbox_claim_duration_seconds", "Sandbox claim latency in seconds", time.Since(claimStart).Seconds())
			if err != nil {
				failRun("claim sandbox: " + err.Error())
				return
			}
			claimedAt = m.now()
			runtimeURL = runtimeBaseURL(sb)
			log.Printf("[sandbox] turn %s claimed sandbox=%s pod=%s workspace=%s", turnID, sb.SandboxName(), sb.PodName(), workspaceID)
		}
	}
	keepWarm := false
	defer func() {
		if m.cfg.Actors != nil {
			actx, acancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer acancel()
			m.cfg.Actors.AfterTurn(actx, actor, worker, actorSB, committed, committedWSVersion, committedCPVersion)
			return
		}
		if !keepWarm {
			m.release(sb)
		}
	}()
	if runtimeURL != "" {
		m.setRuntimeURL(turnID, runtimeURL)
	}

	msgActorID := execActor.ID
	if msgActorID == "" && actor.ID != "" {
		msgActorID = actor.ID
	}

	if err := m.hydrate(ctx, sb, sess, execActor, workspaceID, turnID, runtimeURL, hydrateOpts); err != nil {
		failRun("restore snapshot: " + err.Error())
		return
	}

	req, err := m.turnRequest(ctx, tenantID, sessionID, turnID, execActor, resolved)
	if err != nil {
		failRun("build turn request: " + err.Error())
		return
	}
	raw, err := json.Marshal(req)
	if err != nil {
		failRun("marshal turn request: " + err.Error())
		return
	}

	var outcome turnOutcome
	if runtimeURL != "" {
		outcome, err = m.streamTurn(ctx, runtimeURL, raw, tenantID, sessionID, turnID, msgActorID)
	} else {
		// Fallback for non-service connectivity (local port-forward): write
		// the request file and run curl inside the Pod.
		if err := sb.Write(ctx, ".ccs-turn.json", raw, agentsandbox.WithTimeout(30*time.Second)); err != nil {
			failRun("write turn request: " + err.Error())
			return
		}
		cmd := `curl -sS -N -X POST http://127.0.0.1:8888/v1/turns -H 'Content-Type: application/json' --data-binary @/workspace/.ccs-turn.json`
		res, rerr := sb.Run(ctx, cmd, agentsandbox.WithTimeout(m.cfg.TurnTimeout))
		if rerr != nil {
			err = fmt.Errorf("run turn: %w", rerr)
		} else if res.ExitCode != 0 {
			err = fmt.Errorf("runtime exit %d: %s", res.ExitCode, truncate(res.Stderr, 500))
		} else {
			outcome = m.consume(ctx, tenantID, sessionID, turnID, res.Stdout, msgActorID)
		}
	}
	if outcome.terminal == "done" {
		orchAssistantText = outcome.text
	}
	if outcome.errMsg != "" {
		orchErrMsg = outcome.errMsg
	}
	if ctx.Err() != nil || m.turnCanceled(context.Background(), tenantID, turnID) {
		log.Printf("[sandbox] turn %s canceled during execution", turnID)
		return
	}
	if err != nil {
		failRun("run turn: " + err.Error())
		return
	}
	if outcome.terminal != "done" && outcome.terminal != "waiting_approval" {
		return
	}
	if m.turnCanceled(context.Background(), tenantID, turnID) {
		log.Printf("[sandbox] turn %s canceled before commit", turnID)
		return
	}

	commitStatus := contracts.TurnDone
	var finishedAt *time.Time
	now := time.Now().UTC()
	var replyOutbox []contracts.OutboxDelivery
	if outcome.terminal == "waiting_approval" {
		commitStatus = contracts.TurnWaitingApproval
		replyOutbox = buildApprovalReplyOutbox(turn, outcome.approvalID, outcome.approvalTool, outcome.approvalRule)
	} else {
		finishedAt = &now
		replyOutbox = buildTurnReplyOutbox(turn, outcome.text, "")
	}

	actorID, fidelity := actor.ID, actor.Fidelity
	if actorID == "" {
		actorID = execActor.ID
	}
	if fidelity == "" {
		fidelity = execActor.Fidelity
	}
	newWS, newCP := expectedWS, expectedCP
	if m.cfg.Workspaces == nil && m.cfg.Snapshots == nil {
		_ = m.store.UpdateTurnStatus(ctx, tenantID, turnID, commitStatus, finishedAt)
		for _, d := range replyOutbox {
			if _, oerr := m.store.EnqueueOutbox(ctx, d); oerr != nil {
				log.Printf("[sandbox] turn %s enqueue outbox: %v", turnID, oerr)
			} else {
				m.notifyOutbox()
			}
		}
		committed = true
		committedWSVersion = expectedWS
		committedCPVersion = expectedCP
	} else if m.cfg.Workspaces == nil {
		if err := m.snapshotAndCommit(ctx, sb, tenantID, sessionID, turnID,
			outcome.assistantMessageID, actorID, fidelity, expectedWS, expectedCP, commitStatus, finishedAt, replyOutbox); err != nil {
			failRun("snapshot: " + err.Error())
			return
		}
		newWS = expectedWS + 1
		newCP = expectedCP + 1
		committed = true
		committedWSVersion = expectedWS + 1
		committedCPVersion = expectedCP + 1
	} else {
		if err := m.workspaceCommit(ctx, sb, sess, workspaceID, turnID, runtimeURL,
			outcome.assistantMessageID, outcome.nativeID, harness, model, outcome.usage,
			actorID, fidelity, expectedWS, expectedCP, lease.FencingToken, commitStatus, finishedAt, replyOutbox); err != nil {
			failRun("snapshot: " + err.Error())
			return
		}
		newWS = expectedWS + 1
		if m.cfg.Snapshots != nil {
			newCP = expectedCP + 1
		}
		committed = true
		committedWSVersion = expectedWS + 1
		committedCPVersion = expectedCP + 1
	}

	// Legacy IDLE_WARM reuse is disabled when the actor lifecycle manager owns
	// worker/sandbox retention; mixing both would double-manage claims.
	if m.cfg.Actors == nil && m.cfg.IdleTTL > 0 && ctx.Err() == nil {
		keepWarm = true
		m.putWarm(&warmEntry{
			sb:                sb,
			runtimeURL:        runtimeURL,
			tenantID:          tenantID,
			workspaceID:       workspaceID,
			sessionID:         sessionID,
			harness:           harness,
			workspaceVersion:  newWS,
			checkpointVersion: newCP,
			claimedAt:         claimedAt,
		})
	}
}

type keyedMutex struct {
	mu   sync.Mutex
	refs int
}

// lockOrchestration acquires a per-orchestration mutex and returns an unlock
// function that deletes the map entry once no goroutines hold or wait on it.
func (m *Manager) lockOrchestration(orchestrationID string) func() {
	m.orchMu.Lock()
	if m.orchLocks == nil {
		m.orchLocks = map[string]*keyedMutex{}
	}
	entry, ok := m.orchLocks[orchestrationID]
	if !ok {
		entry = &keyedMutex{}
		m.orchLocks[orchestrationID] = entry
	}
	entry.refs++
	m.orchMu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		m.orchMu.Lock()
		entry.refs--
		if entry.refs == 0 && m.orchLocks[orchestrationID] == entry {
			delete(m.orchLocks, orchestrationID)
		}
		m.orchMu.Unlock()
	}
}

// syncOrchestrationOnTurnEnd propagates a turn's terminal state to its
// orchestration task and finalizes the orchestration aggregate status once all
// sibling tasks are terminal. A per-orchestration mutex plus a fresh re-read
// keeps concurrent sibling completions safe and idempotent.
func (m *Manager) syncOrchestrationOnTurnEnd(ctx context.Context, tenantID, sessionID string, turn contracts.Turn, assistantText, errMsg string) {
	if m.store == nil || strings.TrimSpace(turn.OrchestrationID) == "" {
		return
	}
	if ctx == nil || ctx.Err() != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
	}
	unlock := m.lockOrchestration(turn.OrchestrationID)
	defer unlock()

	status := turn.Status
	finishedAt := time.Now().UTC()
	if fresh, err := m.store.GetTurn(ctx, tenantID, turn.ID); err == nil {
		status = fresh.Status
		if fresh.FinishedAt != nil {
			finishedAt = *fresh.FinishedAt
		}
	}
	if status != contracts.TurnDone && status != contracts.TurnFailed && status != contracts.TurnCanceled {
		return
	}

	orch, err := m.store.GetOrchestration(ctx, tenantID, turn.OrchestrationID)
	if err != nil {
		log.Printf("[sandbox] orchestration %s: get: %v", turn.OrchestrationID, err)
		return
	}
	var task *contracts.OrchestrationTask
	for i := range orch.Tasks {
		if orch.Tasks[i].TurnID == turn.ID {
			task = &orch.Tasks[i]
			break
		}
	}
	if task == nil {
		return
	}
	output := ""
	taskErr := ""
	switch status {
	case contracts.TurnDone:
		output = assistantText
	case contracts.TurnFailed:
		taskErr = errMsg
	}
	if err := m.store.UpdateOrchestrationTask(ctx, tenantID, task.ID, status, output, taskErr, &finishedAt); err != nil {
		log.Printf("[sandbox] orchestration %s: update task %s: %v", orch.ID, task.ID, err)
		return
	}

	orch, err = m.store.GetOrchestration(ctx, tenantID, turn.OrchestrationID)
	if err != nil {
		log.Printf("[sandbox] orchestration %s: reload: %v", turn.OrchestrationID, err)
		return
	}
	if len(orch.Tasks) == 0 {
		return
	}
	doneCount, failedCount, canceledCount := 0, 0, 0
	allTerminal := true
	for _, t := range orch.Tasks {
		switch t.Status {
		case contracts.TurnDone:
			doneCount++
		case contracts.TurnFailed:
			failedCount++
		case contracts.TurnCanceled:
			canceledCount++
		default:
			allTerminal = false
		}
	}
	if !allTerminal {
		return
	}
	var agg contracts.OrchestrationStatus
	switch {
	case doneCount == len(orch.Tasks):
		agg = contracts.OrchestrationCompleted
	case canceledCount == len(orch.Tasks):
		agg = contracts.OrchestrationCanceled
	case doneCount == 0 && failedCount > 0:
		agg = contracts.OrchestrationFailed
	case doneCount > 0 && (failedCount > 0 || canceledCount > 0):
		agg = contracts.OrchestrationPartialFailed
	default:
		agg = contracts.OrchestrationFailed
	}
	// Only finalize once; a repeated call for an already-terminal orchestration
	// must not emit duplicate events.
	if orch.Status != contracts.OrchestrationRunning && orch.Status != "" {
		return
	}
	finished := finishedAt
	if err := m.store.UpdateOrchestrationStatus(ctx, tenantID, orch.ID, agg, &finished); err != nil {
		log.Printf("[sandbox] orchestration %s: update status: %v", orch.ID, err)
		return
	}
	if strings.TrimSpace(orch.SessionID) == "" {
		return
	}
	kind := contracts.EventOrchestrationDone
	if agg == contracts.OrchestrationCanceled {
		kind = contracts.EventOrchestrationCanceled
	}
	payload, _ := json.Marshal(map[string]any{
		"orchestration_id": orch.ID,
		"status":           string(agg),
		"tasks":            len(orch.Tasks),
		"done":             doneCount,
		"failed":           failedCount,
		"canceled":         canceledCount,
	})
	ev := contracts.Event{
		TenantID: tenantID, SessionID: orch.SessionID, Kind: kind, Data: payload, At: time.Now().UTC(),
	}
	if stored, aerr := m.store.AppendSessionEvent(ctx, ev); aerr != nil {
		log.Printf("[sandbox] orchestration %s: append %s: %v", orch.ID, kind, aerr)
		return
	} else {
		ev.Seq = stored.Seq
		if m.broker != nil {
			_ = m.broker.Publish(ctx, orch.SessionID, ev)
		}
	}
}

type resolvedAgent struct {
	harness      string
	model        string
	systemPrompt string
	policy       contracts.Policy
}

// agentConfig resolves the execution actor's agent harness, model, system
// prompt and policy, falling back to the session agent and then gateway
// defaults when the agent row is missing.
func (m *Manager) agentConfig(ctx context.Context, sess contracts.Session, actor contracts.Actor) resolvedAgent {
	cfg := resolvedAgent{harness: m.cfg.Harness, model: m.cfg.Model}
	agentID := strings.TrimSpace(actor.AgentID)
	if agentID == "" {
		agentID = sess.AgentID
	}
	if agentID != "" {
		if a, err := m.store.GetAgent(ctx, sess.TenantID, agentID); err == nil {
			if strings.TrimSpace(a.HarnessType) != "" {
				cfg.harness = a.HarnessType
			}
			if strings.TrimSpace(a.Model) != "" {
				cfg.model = a.Model
			}
			cfg.systemPrompt = a.SystemPrompt
			cfg.policy = a.Policy
		}
	}
	if cfg.harness == "" {
		cfg.harness = "claude-agent-sdk"
	}
	return cfg
}

func (m *Manager) turnRequest(ctx context.Context, tenantID, sessionID, turnID string, actor contracts.Actor, cfg resolvedAgent) (contracts.TurnRequest, error) {
	msgs, err := m.store.ListMessages(ctx, tenantID, sessionID, 200)
	if err != nil {
		return contracts.TurnRequest{}, err
	}
	var input contracts.Message
	history := make([]contracts.Message, 0, len(msgs))
	for _, msg := range msgs {
		if msg.TurnID == turnID {
			input = msg
			continue
		}
		if actor.ID != "" {
			if !actor.IsPrimary {
				// Specialist actors only see their own prior turns.
				if msg.ExecutionActorID != actor.ID {
					continue
				}
			} else if msg.ExecutionActorID != "" && msg.ExecutionActorID != actor.ID {
				// Primary actor ignores sibling worker chatter.
				continue
			}
		}
		history = append(history, msg)
	}
	if input.ID == "" {
		if turnMsgs, terr := m.store.ListMessagesByTurn(ctx, tenantID, sessionID, turnID); terr == nil {
			for _, msg := range turnMsgs {
				if msg.Role == contracts.RoleUser {
					input = msg
					break
				}
			}
		}
	}
	if input.ID == "" {
		return contracts.TurnRequest{}, fmt.Errorf("user message for turn %s not found", turnID)
	}
	req := contracts.TurnRequest{
		SessionID:    sessionID,
		TurnID:       turnID,
		HarnessType:  cfg.harness,
		Input:        input,
		History:      history,
		Policy:       cfg.policy,
		Workspace:    "/workspace",
		AgentHome:    "/agent-home",
		SystemPrompt: cfg.systemPrompt,
		Model:        cfg.model,
		MaxTurns:     30,
	}
	if actor.ID != "" {
		nativeID := actor.NativeID
		nativeHarness := actor.NativeHarness
		headMessageID := ""
		if actor.IsPrimary {
			if ver, err := m.store.GetSessionVersion(ctx, tenantID, sessionID); err == nil {
				headMessageID = ver.HeadMessageID
				if nativeID == "" {
					nativeID = ver.NativeID
					nativeHarness = ver.NativeHarness
				}
			}
		}
		if nativeID != "" && (nativeHarness == "" || nativeHarness == cfg.harness) {
			req.Resume = &contracts.ResumeState{
				HarnessType:   cfg.harness,
				NativeID:      nativeID,
				HeadMessageID: headMessageID,
			}
		}
	} else if ver, err := m.store.GetSessionVersion(ctx, tenantID, sessionID); err == nil &&
		ver.NativeID != "" && (ver.NativeHarness == "" || ver.NativeHarness == cfg.harness) {
		req.Resume = &contracts.ResumeState{
			HarnessType:   cfg.harness,
			NativeID:      ver.NativeID,
			HeadMessageID: ver.HeadMessageID,
		}
	}
	if skills, err := m.store.ListSkills(ctx, tenantID); err == nil {
		for _, sk := range skills {
			v, err := m.store.GetSkillVersion(ctx, tenantID, sk.ID, sk.CurrentVersion)
			if err != nil {
				continue
			}
			paths := make([]string, 0, len(v.Files))
			for _, f := range v.Files {
				paths = append(paths, f.Path)
			}
			req.Skills = append(req.Skills, contracts.SkillSpec{
				Name: sk.Name, Description: sk.Description,
				InstructionsMD: v.InstructionsMD, Files: paths,
				Version: strconv.FormatInt(v.Version, 10),
			})
		}
	}
	if m.cfg.LLMBaseURL != "" && m.cfg.Issuer != nil {
		token, err := m.cfg.Issuer.Issue(llmproxy.Claims{
			TenantID: tenantID, SessionID: sessionID, TurnID: turnID, Scope: llmproxy.ScopeLLM,
		}, m.cfg.LLMTokenTTL)
		if err != nil {
			return contracts.TurnRequest{}, fmt.Errorf("issue llm token: %w", err)
		}
		req.LLM = &contracts.LLMBinding{BaseURL: m.cfg.LLMBaseURL, Token: token}
	}
	effectsBase := strings.TrimRight(strings.TrimSpace(m.cfg.EffectsURL), "/")
	if effectsBase == "" {
		effectsBase = strings.TrimRight(strings.TrimSpace(m.cfg.WorkspaceURL), "/")
	}
	if effectsBase != "" && m.cfg.Issuer != nil {
		etok, err := m.cfg.Issuer.Issue(llmproxy.Claims{
			TenantID: tenantID, SessionID: sessionID, TurnID: turnID, Scope: llmproxy.ScopeEffects,
		}, m.cfg.LLMTokenTTL)
		if err != nil {
			return contracts.TurnRequest{}, fmt.Errorf("issue effects token: %w", err)
		}
		req.Effects = &contracts.EffectsBinding{
			BaseURL:      effectsBase + "/internal/effects",
			MCPURL:       effectsBase + "/internal/mcp",
			ApprovalsURL: effectsBase + "/internal/approvals",
			Token:        etok,
		}
	}
	if aprs, err := m.store.ListApprovalsByResumeTurn(ctx, tenantID, turnID); err == nil {
		for _, apr := range aprs {
			if apr.Status == contracts.ApprovalApproved && apr.Kind == contracts.ApprovalKindTool {
				req.ApprovedCalls = append(req.ApprovedCalls, contracts.ApprovedCall{
					ApprovalID: apr.ID,
					ToolName:   apr.ToolName,
					ToolInput:  apr.ToolInput,
					InputHash:  contracts.HashToolInput(apr.ToolInput),
					Rule:       apr.Rule,
				})
			}
		}
	}
	return req, nil
}

// restore computes the versions this turn must advance from. Actual file
// hydration happens after the Pod is claimed (hydrate).
func (m *Manager) restore(ctx context.Context, sess contracts.Session, actor contracts.Actor, workspaceID, turnID string) (int64, int64, error) {
	var expectedCP int64
	needSessionVersion := actor.ID == "" || actor.IsPrimary || m.cfg.Workspaces == nil
	var ver store.SessionVersion
	var verErr error
	if needSessionVersion {
		ver, verErr = m.store.GetSessionVersion(ctx, sess.TenantID, sess.ID)
		if verErr != nil && !errors.Is(verErr, store.ErrNotFound) {
			return 0, 0, verErr
		}
	}
	if actor.ID != "" && (!actor.IsPrimary || actor.CheckpointVersion > 0) {
		expectedCP = actor.CheckpointVersion
	} else if verErr == nil {
		expectedCP = ver.CheckpointVersion
	}
	if m.cfg.Workspaces == nil {
		if verErr == nil {
			return ver.WorkspaceVersion, expectedCP, nil
		}
		return 0, expectedCP, nil
	}
	ws, err := m.store.GetWorkspace(ctx, sess.TenantID, workspaceID)
	if err != nil {
		return 0, 0, err
	}
	return ws.CurrentVersion, expectedCP, nil
}

func (m *Manager) hydrate(ctx context.Context, sb sandboxHandle, sess contracts.Session, actor contracts.Actor, workspaceID, turnID, runtimeURL string, opts hydrateOptions) error {
	if m.cfg.Snapshots == nil && m.cfg.Workspaces == nil {
		return nil
	}
	if opts.skipWorkspace && opts.skipCheckpoint {
		return nil
	}
	needExtract := opts.cleanAgentHome

	restoreCheckpoint := func(cctx context.Context) (bool, error) {
		if opts.skipCheckpoint || m.cfg.Snapshots == nil {
			return false, nil
		}
		checkpointSnapID := ""
		if actor.ID != "" {
			checkpointSnapID = actor.CheckpointSnapshotID
			// Only the primary actor may inherit the legacy per-session checkpoint.
			// Never hydrate the primary actor's /agent-home into a fresh
			// non-primary actor.
			if checkpointSnapID == "" && actor.IsPrimary {
				if ver, err := m.store.GetSessionVersion(cctx, sess.TenantID, sess.ID); err == nil {
					checkpointSnapID = ver.CheckpointSnapshotID
				}
			}
		} else if ver, err := m.store.GetSessionVersion(cctx, sess.TenantID, sess.ID); err == nil {
			checkpointSnapID = ver.CheckpointSnapshotID
		}
		if checkpointSnapID == "" {
			return false, nil
		}
		s, err := m.store.GetSnapshot(cctx, sess.TenantID, checkpointSnapID)
		if err != nil {
			return false, err
		}
		var restoreErr error
		if runtimeURL != "" {
			rc, err := m.cfg.Snapshots.GetStream(cctx, s.S3URI)
			if err != nil {
				restoreErr = err
			} else {
				restoreErr = m.putRuntimeFile(cctx, runtimeURL, ".ccs-home.tgz", rc)
				_ = rc.Close()
			}
		} else {
			data, err := m.cfg.Snapshots.Get(cctx, s.S3URI)
			if err != nil {
				restoreErr = err
			} else {
				restoreErr = sb.Write(cctx, ".ccs-home.tgz", data, agentsandbox.WithTimeout(2*time.Minute))
			}
		}
		if restoreErr != nil {
			if errors.Is(restoreErr, os.ErrNotExist) {
				log.Printf("[sandbox] session %s: checkpoint object %s missing, restoring empty /agent-home",
					sess.ID, s.S3URI)
				return false, nil
			}
			return false, restoreErr
		}
		return true, nil
	}

	restoreWorkspace := func(wctx context.Context) (bool, error) {
		if opts.skipWorkspace {
			return false, nil
		}
		ws, err := m.store.GetWorkspace(wctx, sess.TenantID, workspaceID)
		if err != nil {
			return false, err
		}
		if m.cfg.Workspaces != nil && ws.CurrentSnapshotID != "" {
			if err := m.hydrateWorkspaceCAS(wctx, sb, sess, workspaceID, turnID, runtimeURL, opts.incrementalWorkspace); err != nil {
				return false, err
			}
			return false, nil
		}
		if m.cfg.Snapshots != nil {
			// Legacy pre-workspace-entity workspace snapshot.
			if ver, err := m.store.GetSessionVersion(wctx, sess.TenantID, sess.ID); err == nil && ver.WorkspaceSnapshotID != "" {
				s, err := m.store.GetSnapshot(wctx, sess.TenantID, ver.WorkspaceSnapshotID)
				if err != nil {
					return false, err
				}
				data, err := m.cfg.Snapshots.Get(wctx, s.S3URI)
				if err != nil {
					if !errors.Is(err, os.ErrNotExist) {
						return false, err
					}
					log.Printf("[sandbox] session %s: legacy workspace object %s missing, restoring empty",
						sess.ID, s.S3URI)
				} else if err := sb.Write(wctx, ".ccs-ws.tgz", data, agentsandbox.WithTimeout(2*time.Minute)); err != nil {
					return false, err
				} else {
					return true, nil
				}
			}
		}
		return false, nil
	}

	// Run /agent-home checkpoint upload and /workspace CAS hydration in
	// parallel: .ccs-home.tgz is preserved by workspace hydrate because
	// .ccs-* control files are exempt from workspace pruning.
	hctx, hcancel := context.WithCancel(ctx)
	defer hcancel()
	var (
		wg                     sync.WaitGroup
		cpExtract, wsExtract   bool
		cpErr, wsErr           error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		cpExtract, cpErr = restoreCheckpoint(hctx)
		if cpErr != nil {
			hcancel()
		}
	}()
	go func() {
		defer wg.Done()
		wsExtract, wsErr = restoreWorkspace(hctx)
		if wsErr != nil {
			hcancel()
		}
	}()
	wg.Wait()
	if cpErr != nil {
		return cpErr
	}
	if wsErr != nil {
		return wsErr
	}
	if cpExtract || wsExtract {
		needExtract = true
	}

	if !needExtract {
		return nil
	}
	var script strings.Builder
	script.WriteString("mkdir -p /workspace /agent-home\n")
	if opts.cleanAgentHome {
		script.WriteString("find /agent-home -mindepth 1 -maxdepth 1 -exec rm -rf {} +\n")
	}
	script.WriteString("if [ -f /workspace/.ccs-ws.tgz ]; then tar -xzf /workspace/.ccs-ws.tgz -C /workspace; fi\n")
	script.WriteString("if [ -f /workspace/.ccs-home.tgz ]; then tar -xzf /workspace/.ccs-home.tgz -C /agent-home; fi\n")
	script.WriteString("rm -f /workspace/.ccs-ws.tgz /workspace/.ccs-home.tgz /workspace/.ccs-hydrate.json\ntrue")
	_, err := sb.Run(ctx, script.String(), agentsandbox.WithTimeout(2*time.Minute))
	if err != nil {
		return fmt.Errorf("extract snapshots: %w", err)
	}
	return nil
}

func (m *Manager) syncToken(sess contracts.Session, turnID string) (string, error) {
	if m.cfg.Issuer == nil {
		return "", errors.New("workspace sync issuer not configured")
	}
	ttl := m.cfg.TurnTimeout + 5*time.Minute
	return m.cfg.Issuer.Issue(llmproxy.Claims{
		TenantID: sess.TenantID, SessionID: sess.ID, TurnID: turnID, Scope: llmproxy.ScopeWorkspace,
	}, ttl)
}

func (m *Manager) putRuntimeFile(ctx context.Context, baseURL, path string, body io.Reader) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut,
		strings.TrimRight(baseURL, "/")+"/v1/files/stream?path="+url.QueryEscape(path), body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := m.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return fmt.Errorf("upload %s: HTTP %d: %s", path, resp.StatusCode, truncate(string(b), 200))
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

func (m *Manager) postRuntimeJSON(ctx context.Context, baseURL, path string, payload []byte, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		strings.TrimRight(baseURL, "/")+path, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := m.syncClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, truncate(string(body), 300))
	}
	if err := json.Unmarshal(bytes.TrimSpace(body), out); err != nil {
		return fmt.Errorf("decode response: %w (%s)", err, truncate(string(body), 200))
	}
	return nil
}

func (m *Manager) hydrateWorkspaceCAS(ctx context.Context, sb sandboxHandle, sess contracts.Session, workspaceID, turnID, runtimeURL string, incremental bool) error {
	if m.cfg.WorkspaceURL == "" {
		return errors.New("workspace sync URL not configured")
	}
	token, err := m.syncToken(sess, turnID)
	if err != nil {
		return err
	}
	payload, _ := json.Marshal(workspace.SyncRequest{
		Workspace: "/workspace", BaseURL: strings.TrimRight(m.cfg.WorkspaceURL, "/"),
		Token: token, WorkspaceID: workspaceID, Incremental: incremental,
	})
	var out workspace.HydrateResponse
	if runtimeURL != "" {
		if err := m.postRuntimeJSON(ctx, runtimeURL, "/v1/workspace/hydrate", payload, &out); err != nil {
			return fmt.Errorf("hydrate workspace: %w", err)
		}
	} else {
		if err := sb.Write(ctx, ".ccs-hydrate.json", payload, agentsandbox.WithTimeout(30*time.Second)); err != nil {
			return err
		}
		res, err := sb.Run(ctx, `curl -sS -N -X POST http://127.0.0.1:8888/v1/workspace/hydrate -H 'Content-Type: application/json' --data-binary @/workspace/.ccs-hydrate.json`,
			agentsandbox.WithTimeout(m.cfg.TurnTimeout))
		if err != nil {
			return fmt.Errorf("hydrate workspace: %w", err)
		}
		if res.ExitCode != 0 {
			return fmt.Errorf("hydrate workspace exit %d: %s", res.ExitCode, truncate(res.Stderr, 500))
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(res.Stdout)), &out); err != nil {
			return fmt.Errorf("hydrate workspace response: %w (%s)", err, truncate(res.Stdout, 200))
		}
	}
	if !out.OK {
		return fmt.Errorf("hydrate workspace: %s", nonEmpty(out.Error, "failed"))
	}
	if incremental {
		log.Printf("[sandbox] workspace %s incremental hydrate: entries=%d downloaded=%d skipped=%d removed=%d (%d bytes)",
			workspaceID, out.Entries, out.Downloaded, out.Skipped, out.Removed, out.Bytes)
	} else {
		log.Printf("[sandbox] workspace %s hydrated %d entries (%d bytes)", workspaceID, out.Entries, out.Bytes)
	}
	return nil
}

func (m *Manager) dehydrateWorkspaceCAS(ctx context.Context, sb sandboxHandle, sess contracts.Session, workspaceID, turnID, runtimeURL string) (workspace.DehydrateResponse, error) {
	var out workspace.DehydrateResponse
	if m.cfg.WorkspaceURL == "" {
		return out, errors.New("workspace sync URL not configured")
	}
	token, err := m.syncToken(sess, turnID)
	if err != nil {
		return out, err
	}
	payload, _ := json.Marshal(workspace.SyncRequest{
		Workspace: "/workspace", BaseURL: strings.TrimRight(m.cfg.WorkspaceURL, "/"),
		Token: token, WorkspaceID: workspaceID,
	})
	if runtimeURL != "" {
		if err := m.postRuntimeJSON(ctx, runtimeURL, "/v1/workspace/dehydrate", payload, &out); err != nil {
			return out, fmt.Errorf("dehydrate workspace: %w", err)
		}
	} else {
		if err := sb.Write(ctx, ".ccs-dehydrate.json", payload, agentsandbox.WithTimeout(30*time.Second)); err != nil {
			return out, err
		}
		res, err := sb.Run(ctx, `curl -sS -N -X POST http://127.0.0.1:8888/v1/workspace/dehydrate -H 'Content-Type: application/json' --data-binary @/workspace/.ccs-dehydrate.json`,
			agentsandbox.WithTimeout(m.cfg.TurnTimeout))
		if err != nil {
			return out, fmt.Errorf("dehydrate workspace: %w", err)
		}
		if res.ExitCode != 0 {
			return out, fmt.Errorf("dehydrate workspace exit %d: %s", res.ExitCode, truncate(res.Stderr, 500))
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(res.Stdout)), &out); err != nil {
			return out, fmt.Errorf("dehydrate workspace response: %w (%s)", err, truncate(res.Stdout, 200))
		}
	}
	if !out.OK {
		return out, fmt.Errorf("dehydrate workspace: %s", nonEmpty(out.Error, "failed"))
	}
	return out, nil
}

// workspaceCommit dehydrates the workspace to CAS, materializes the session
// transcript inside the workspace projection, snapshots /agent-home, and
// advances the workspace + session versions in one PG transaction.
func (m *Manager) workspaceCommit(ctx context.Context, sb sandboxHandle, sess contracts.Session, workspaceID, turnID, runtimeURL, assistantMessageID, nativeID, harness, model string, usage contracts.Usage, actorID, fidelity string, expectedWS, expectedCP, fencingToken int64, status contracts.TurnStatus, finishedAt *time.Time, outbox []contracts.OutboxDelivery) error {
	dehy, err := m.dehydrateWorkspaceCAS(ctx, sb, sess, workspaceID, turnID, runtimeURL)
	if err != nil {
		return err
	}

	ws, err := m.store.GetWorkspace(ctx, sess.TenantID, workspaceID)
	if err != nil {
		return err
	}
	baseEntries := make([]workspace.Entry, 0)
	if ws.CurrentSnapshotID != "" {
		snap, err := m.store.GetWorkspaceSnapshot(ctx, sess.TenantID, ws.CurrentSnapshotID)
		if err == nil {
			if baseM, err := m.cfg.Workspaces.GetManifest(ctx, snap.ManifestURI); err == nil {
				baseEntries = baseM.Entries
			}
		}
	}

	entryMap := map[string]workspace.Entry{}
	for _, e := range baseEntries {
		if e.Path == ".workspace" || strings.HasPrefix(e.Path, ".workspace/") {
			entryMap[e.Path] = e
		}
	}
	for _, e := range dehy.Entries {
		entryMap[e.Path] = e
	}

	// Materialize canonical transcript projection into the workspace.
	transcriptEntries, err := m.writeTranscript(ctx, sess, workspaceID, entryMap)
	if err != nil {
		return fmt.Errorf("transcript: %w", err)
	}
	_ = transcriptEntries

	entries := make([]workspace.Entry, 0, len(entryMap))
	for _, e := range entryMap {
		entries = append(entries, e)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Path < entries[j].Path })

	var sizeBytes int64
	fileCount := 0
	for _, e := range entries {
		if e.Type == "file" {
			sizeBytes += e.Size
			fileCount++
		}
	}
	if ws.QuotaBytes > 0 && sizeBytes > ws.QuotaBytes {
		return fmt.Errorf("workspace quota exceeded: %d > %d bytes", sizeBytes, ws.QuotaBytes)
	}

	nextVersion := expectedWS + 1
	// Validate lease/fencing/version BEFORE writing the immutable manifest
	// object, so a stale writer cannot publish an object at the new version.
	if err := m.store.ValidateWorkspaceWrite(ctx, sess.TenantID, workspaceID, expectedWS, fencingToken); err != nil {
		return fmt.Errorf("validate workspace write: %w", err)
	}
	manifestURI, err := m.cfg.Workspaces.PutManifest(ctx, sess.TenantID, workspaceID, nextVersion, workspace.Manifest{
		Version: nextVersion, WorkspaceID: workspaceID, Entries: entries, UpdatedAt: time.Now().UTC(),
	})
	if err != nil {
		return fmt.Errorf("store manifest: %w", err)
	}

	// Session checkpoint (/agent-home) stays a per-session tarball, streamed
	// directly from the sandbox runtime into the snapshot store.
	var checkpoint *store.Snapshot
	if m.cfg.Snapshots != nil {
		if _, err := sb.Run(ctx, `tar -czf .ccs-home.tgz -C /agent-home .`, agentsandbox.WithTimeout(2*time.Minute)); err != nil {
			return fmt.Errorf("tar checkpoint: %w", err)
		}
		stamp := time.Now().UTC().Format("20060102T150405.000000000Z")
		key := fmt.Sprintf("tenants/%s/sessions/%s/checkpoints/%s/%s.tgz", sess.TenantID, sess.ID, harness, stamp)
		if actorID != "" {
			key = fmt.Sprintf("tenants/%s/sessions/%s/checkpoints/%s/%s/%s.tgz", sess.TenantID, sess.ID, harness, actorID, stamp)
		}
		pr, pw := io.Pipe()
		type uploadResult struct {
			uri string
			err error
		}
		uploadCh := make(chan uploadResult, 1)
		go func() {
			uri, err := m.cfg.Snapshots.PutStream(ctx, key, pr)
			if err != nil {
				_ = pr.CloseWithError(err)
			}
			uploadCh <- uploadResult{uri: uri, err: err}
		}()
		_, readErr := sb.ReadTo(ctx, ".ccs-home.tgz", pw)
		if readErr != nil {
			_ = pw.CloseWithError(readErr)
		} else {
			_ = pw.Close()
		}
		up := <-uploadCh
		_, _ = sb.Run(ctx, `rm -f /workspace/.ccs-home.tgz`, agentsandbox.WithTimeout(30*time.Second))
		if readErr != nil {
			return fmt.Errorf("read checkpoint: %w", readErr)
		}
		if up.err != nil {
			return fmt.Errorf("store checkpoint: %w", up.err)
		}
		checkpoint = &store.Snapshot{
			TenantID: sess.TenantID, SessionID: sess.ID, ActorID: actorID, Kind: "checkpoint",
			Fidelity: fidelity, HarnessType: harness, S3URI: up.uri,
		}
	}

	if status == "" {
		status = contracts.TurnDone
	}
	err = m.store.CommitTurn(ctx, store.TurnCommit{
		TenantID:                  sess.TenantID,
		SessionID:                 sess.ID,
		TurnID:                    turnID,
		ExecutionActorID:          actorID,
		Status:                    status,
		FinishedAt:                finishedAt,
		CheckpointSnapshot:        checkpoint,
		HeadMessageID:             assistantMessageID,
		ExpectedCheckpointVersion: expectedCP,
		WorkspaceID:               workspaceID,
		ExpectedWorkspaceVersion:  expectedWS,
		WorkspaceManifestURI:      manifestURI,
		WorkspaceSizeBytes:        sizeBytes,
		WorkspaceFileCount:        fileCount,
		WorkspaceFencingToken:     fencingToken,
		NativeID:                  nativeID,
		NativeHarness:             harness,
		AgentID:                   sess.AgentID,
		Model:                     model,
		Usage: &contracts.UsageRecord{
			InputTokens:      usage.InputTokens,
			OutputTokens:     usage.OutputTokens,
			CacheReadTokens:  usage.CacheReadTokens,
			CacheWriteTokens: usage.CacheWriteTokens,
		},
		Outbox: outbox,
	})
	if err != nil {
		_ = m.cfg.Workspaces.DeleteManifest(context.Background(), manifestURI)
		return err
	}
	if len(outbox) > 0 {
		m.notifyOutbox()
	}
	return nil
}

type transcriptMessage struct {
	Type      string           `json:"type"`
	ID        string           `json:"id,omitempty"`
	SessionID string           `json:"session_id"`
	TurnID    string           `json:"turn_id,omitempty"`
	Seq       int64            `json:"seq,omitempty"`
	Kind      string           `json:"kind,omitempty"`
	Role      string           `json:"role,omitempty"`
	Parts     []contracts.Part `json:"parts,omitempty"`
	Data      json.RawMessage  `json:"data,omitempty"`
	At        time.Time        `json:"at"`
}

func (m *Manager) writeTranscript(ctx context.Context, sess contracts.Session, workspaceID string, entryMap map[string]workspace.Entry) ([]workspace.Entry, error) {
	msgs, err := m.store.ListMessages(ctx, sess.TenantID, sess.ID, 100000)
	if err != nil {
		return nil, err
	}
	events, err := m.store.ListEvents(ctx, sess.TenantID, sess.ID, 0, 100000)
	if err != nil {
		return nil, err
	}
	type line struct {
		at  time.Time
		raw []byte
		md  string
	}
	var lines []line
	for _, msg := range msgs {
		at := msg.CreatedAt
		rec := transcriptMessage{
			Type: "message", ID: msg.ID, SessionID: msg.SessionID, TurnID: msg.TurnID,
			Role: string(msg.Role), Parts: msg.Parts, At: at,
		}
		raw, _ := json.Marshal(rec)
		var text strings.Builder
		for _, p := range msg.Parts {
			switch p.Type {
			case contracts.PartText:
				text.WriteString(p.Text)
			case contracts.PartReasoning:
				text.WriteString("[reasoning] " + p.Text)
			case contracts.PartToolCall:
				fmt.Fprintf(&text, "[tool_call] %s %s", p.Name, string(p.Args))
			case contracts.PartToolResult:
				fmt.Fprintf(&text, "[tool_result] %s", p.Output)
			}
			if p.Type == contracts.PartText {
				text.WriteString("\n")
			}
		}
		md := fmt.Sprintf("## %s · %s\n\n%s\n\n", msg.Role, at.Format(time.RFC3339), strings.TrimSpace(text.String()))
		lines = append(lines, line{at: at, raw: raw, md: md})
	}
	for _, ev := range events {
		rec := transcriptMessage{
			Type: "event", SessionID: ev.SessionID, TurnID: ev.TurnID, Seq: ev.Seq,
			Kind: ev.Kind, Data: ev.Data, At: ev.At,
		}
		raw, _ := json.Marshal(rec)
		lines = append(lines, line{at: ev.At, raw: raw})
	}
	sort.SliceStable(lines, func(i, j int) bool { return lines[i].at.Before(lines[j].at) })

	var jsonl bytes.Buffer
	var md bytes.Buffer
	fmt.Fprintf(&md, "# Transcript · session %s\n\n", sess.ID)
	for _, l := range lines {
		jsonl.Write(l.raw)
		jsonl.WriteByte('\n')
		md.WriteString(l.md)
	}

	dir := ".workspace/sessions/" + sess.ID
	files := []struct {
		path string
		data []byte
		mime string
	}{
		{dir + "/transcript.jsonl", jsonl.Bytes(), "application/x-ndjson"},
		{dir + "/transcript.md", md.Bytes(), "text/markdown"},
	}
	meta, _ := json.MarshalIndent(map[string]any{
		"workspace_id": workspaceID, "session_id": sess.ID,
		"updated_at": time.Now().UTC().Format(time.RFC3339),
	}, "", "  ")
	files = append(files, struct {
		path string
		data []byte
		mime string
	}{".workspace/meta.json", meta, "application/json"})

	out := make([]workspace.Entry, 0, len(files)+2)
	// Keep directory entries for the projection tree.
	for _, d := range []string{".workspace", ".workspace/sessions", dir} {
		entryMap[d] = workspace.Entry{Path: d, Type: "dir", Mode: 0o555}
		out = append(out, entryMap[d])
	}
	for _, f := range files {
		sum := sha256.Sum256(f.data)
		sha := hex.EncodeToString(sum[:])
		if err := m.cfg.Workspaces.PutBlob(ctx, sess.TenantID, sha, bytes.NewReader(f.data)); err != nil {
			return nil, err
		}
		e := workspace.Entry{
			Path: f.path, Type: "file", Size: int64(len(f.data)),
			Mode: 0o444, SHA256: sha,
		}
		entryMap[e.Path] = e
		out = append(out, e)
	}
	return out, nil
}

func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) == "" {
		return fallback
	}
	return s
}

// snapshotAndCommit is the legacy pre-workspace path (used only when
// Config.Workspaces is nil).
func (m *Manager) snapshotAndCommit(ctx context.Context, sb sandboxHandle, tenantID, sessionID, turnID, assistantMessageID, actorID, fidelity string, expectedWS, expectedCP int64, status contracts.TurnStatus, finishedAt *time.Time, outbox []contracts.OutboxDelivery) error {
	if _, err := sb.Run(ctx, `tar -czf .ccs-ws.tgz --exclude=.ccs-ws.tgz --exclude=.ccs-home.tgz --exclude=.ccs-turn.json -C /workspace .
tar -czf .ccs-home.tgz -C /agent-home .`, agentsandbox.WithTimeout(2*time.Minute)); err != nil {
		return fmt.Errorf("tar snapshots: %w", err)
	}

	ws, err := sb.Read(ctx, ".ccs-ws.tgz", agentsandbox.WithTimeout(2*time.Minute))
	if err != nil {
		return fmt.Errorf("read workspace snapshot: %w", err)
	}
	home, err := sb.Read(ctx, ".ccs-home.tgz", agentsandbox.WithTimeout(2*time.Minute))
	if err != nil {
		return fmt.Errorf("read checkpoint snapshot: %w", err)
	}
	_, _ = sb.Run(ctx, `rm -f /workspace/.ccs-ws.tgz /workspace/.ccs-home.tgz`,
		agentsandbox.WithTimeout(30*time.Second))

	stamp := time.Now().UTC().Format("20060102T150405.000000000Z")
	wsURI, err := m.cfg.Snapshots.Put(ctx,
		fmt.Sprintf("tenants/%s/sessions/%s/workspace/%s.tgz", tenantID, sessionID, stamp), ws)
	if err != nil {
		return fmt.Errorf("store workspace snapshot: %w", err)
	}
	homeKey := fmt.Sprintf("tenants/%s/sessions/%s/checkpoints/%s/%s.tgz", tenantID, sessionID, m.cfg.Harness, stamp)
	if actorID != "" {
		homeKey = fmt.Sprintf("tenants/%s/sessions/%s/checkpoints/%s/%s/%s.tgz", tenantID, sessionID, m.cfg.Harness, actorID, stamp)
	}
	homeURI, err := m.cfg.Snapshots.Put(ctx, homeKey, home)
	if err != nil {
		return fmt.Errorf("store checkpoint snapshot: %w", err)
	}

	if status == "" {
		status = contracts.TurnDone
	}
	return m.store.CommitTurn(ctx, store.TurnCommit{
		TenantID:         tenantID,
		SessionID:        sessionID,
		TurnID:           turnID,
		ExecutionActorID: actorID,
		Status:           status,
		FinishedAt:       finishedAt,
		WorkspaceSnapshot: &store.Snapshot{
			TenantID: tenantID, SessionID: sessionID, ActorID: actorID, Kind: "workspace", Fidelity: fidelity, S3URI: wsURI,
		},
		CheckpointSnapshot: &store.Snapshot{
			TenantID: tenantID, SessionID: sessionID, ActorID: actorID, Kind: "checkpoint",
			Fidelity: fidelity, HarnessType: m.cfg.Harness, S3URI: homeURI,
		},
		HeadMessageID:             assistantMessageID,
		ExpectedWorkspaceVersion:  expectedWS,
		ExpectedCheckpointVersion: expectedCP,
		Outbox:                    outbox,
	})
}

type eventData struct {
	Text       string          `json:"text"`
	Result     string          `json:"result"`
	Message    string          `json:"message"`
	NativeID   string          `json:"native_id"`
	Usage      contracts.Usage `json:"usage"`
	ExitCode   int             `json:"exit_code"`
	ApprovalID string          `json:"approval_id"`
	ToolName   string          `json:"tool_name"`
	Rule       string          `json:"rule"`
	Kind       string          `json:"kind"`
}

type turnOutcome struct {
	terminal           string
	text               string
	errMsg             string
	assistantMessageID string
	nativeID           string
	usage              contracts.Usage
	approvalID         string
	approvalTool       string
	approvalRule       string
}

type turnAccumulator struct {
	text         strings.Builder
	errMsg       string
	terminal     string
	nativeID     string
	usage        contracts.Usage
	approvalID   string
	approvalTool string
	approvalRule string
}

func (acc *turnAccumulator) handle(ev *contracts.Event) {
	var d eventData
	if len(ev.Data) > 0 {
		_ = json.Unmarshal(ev.Data, &d)
	}
	switch ev.Kind {
	case contracts.EventAssistantText:
		acc.text.WriteString(d.Text)
	case contracts.EventTurnCompleted:
		acc.terminal = "done"
		if d.NativeID != "" {
			acc.nativeID = d.NativeID
		}
		acc.usage = d.Usage
		if acc.text.Len() == 0 && d.Result != "" {
			acc.text.WriteString(d.Result)
		}
	case contracts.EventTurnWaitingApproval:
		acc.terminal = "waiting_approval"
		acc.approvalID = d.ApprovalID
		acc.approvalTool = d.ToolName
		acc.approvalRule = d.Rule
		if d.NativeID != "" {
			acc.nativeID = d.NativeID
		}
		acc.usage = d.Usage
	case contracts.EventTurnFailed:
		acc.terminal = "failed"
		acc.errMsg = d.Message
		if acc.errMsg == "" {
			acc.errMsg = "runtime reported turn failure"
		}
	case contracts.EventTurnCanceled:
		acc.terminal = "canceled"
	}
}

func (m *Manager) ingestEvent(ctx context.Context, tenantID, sessionID, turnID string, ev contracts.Event, acc *turnAccumulator) {
	ev.TenantID, ev.SessionID, ev.TurnID = tenantID, sessionID, turnID
	acc.handle(&ev)
	stored, err := m.store.AppendSessionEvent(ctx, ev)
	if err != nil {
		log.Printf("[sandbox] turn %s append %s: %v", turnID, ev.Kind, err)
		return
	}
	ev.Seq = stored.Seq
	_ = m.broker.Publish(ctx, sessionID, ev)
}

func (m *Manager) streamTurn(ctx context.Context, baseURL string, raw []byte, tenantID, sessionID, turnID, execActorID string) (turnOutcome, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(baseURL, "/")+"/v1/turns", bytes.NewReader(raw))
	if err != nil {
		return turnOutcome{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/x-ndjson")
	resp, err := m.httpClient.Do(req)
	if err != nil {
		return turnOutcome{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return turnOutcome{}, fmt.Errorf("runtime HTTP %d: %s", resp.StatusCode, truncate(string(body), 300))
	}
	acc := &turnAccumulator{}
	reader := bufio.NewReaderSize(resp.Body, 64*1024)
	for {
		line, readErr := reader.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			var ev contracts.Event
			if err := json.Unmarshal(trimmed, &ev); err != nil {
				log.Printf("[sandbox] turn %s: skip non-event line: %s", turnID, truncate(string(trimmed), 200))
			} else {
				m.ingestEvent(ctx, tenantID, sessionID, turnID, ev, acc)
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return turnOutcome{}, readErr
		}
	}
	return m.finalizeOutcome(ctx, tenantID, sessionID, turnID, acc, execActorID), nil
}

func (m *Manager) consume(ctx context.Context, tenantID, sessionID, turnID, stdout, execActorID string) turnOutcome {
	acc := &turnAccumulator{}
	for _, line := range strings.Split(stdout, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var ev contracts.Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			log.Printf("[sandbox] turn %s: skip non-event line: %s", turnID, truncate(line, 200))
			continue
		}
		m.ingestEvent(ctx, tenantID, sessionID, turnID, ev, acc)
	}
	return m.finalizeOutcome(ctx, tenantID, sessionID, turnID, acc, execActorID)
}

func (m *Manager) finalizeOutcome(ctx context.Context, tenantID, sessionID, turnID string, acc *turnAccumulator, execActorID string) turnOutcome {
	now := time.Now().UTC()
	out := turnOutcome{
		terminal:     acc.terminal,
		text:         acc.text.String(),
		errMsg:       acc.errMsg,
		nativeID:     acc.nativeID,
		usage:        acc.usage,
		approvalID:   acc.approvalID,
		approvalTool: acc.approvalTool,
		approvalRule: acc.approvalRule,
	}
	switch acc.terminal {
	case "done":
		if acc.text.Len() > 0 {
			out.assistantMessageID = "msg_" + store.NewID()[:16]
			if err := m.store.AppendMessage(ctx, contracts.Message{
				ID:               out.assistantMessageID,
				TenantID:         tenantID,
				SessionID:        sessionID,
				TurnID:           turnID,
				ExecutionActorID: execActorID,
				Role:             contracts.RoleAssistant,
				Parts:            []contracts.Part{{Type: contracts.PartText, Text: acc.text.String()}},
			}); err != nil {
				log.Printf("[sandbox] turn %s append assistant message: %v", turnID, err)
			}
		}
	case "waiting_approval":
		metrics.CounterAdd("ccs_turns_waiting_approval_total", "Turns suspended waiting for human approval", 1)
		if acc.text.Len() > 0 {
			out.assistantMessageID = "msg_" + store.NewID()[:16]
			if err := m.store.AppendMessage(ctx, contracts.Message{
				ID:               out.assistantMessageID,
				TenantID:         tenantID,
				SessionID:        sessionID,
				TurnID:           turnID,
				ExecutionActorID: execActorID,
				Role:             contracts.RoleAssistant,
				Parts:            []contracts.Part{{Type: contracts.PartText, Text: acc.text.String()}},
			}); err != nil {
				log.Printf("[sandbox] turn %s append partial assistant message: %v", turnID, err)
			}
		}
	case "canceled":
		metrics.CounterAdd("ccs_turns_canceled_total", "Turns canceled by user", 1)
		_ = m.store.UpdateTurnStatus(ctx, tenantID, turnID, contracts.TurnCanceled, &now)
		m.enqueueReplyForTurnID(ctx, tenantID, turnID, "", "已取消")
	case "failed":
		metrics.CounterAdd("ccs_turns_failed_total", "Turns failed", 1)
		if out.errMsg == "" {
			out.errMsg = "turn failed"
		}
		_ = m.store.UpdateTurnStatus(ctx, tenantID, turnID, contracts.TurnFailed, &now)
		m.enqueueReplyForTurnID(ctx, tenantID, turnID, "", "处理失败："+out.errMsg)
	default:
		out.errMsg = "runtime ended without a terminal event"
		m.fail(tenantID, sessionID, turnID, out.errMsg)
		out.terminal = "failed"
	}
	return out
}

func buildApprovalReplyOutbox(turn contracts.Turn, approvalID, toolName, rule string) []contracts.OutboxDelivery {
	if turn.ReplyTarget == nil || strings.TrimSpace(turn.ReplyTarget.Channel) == "" {
		return nil
	}
	rt := turn.ReplyTarget
	op := strings.TrimSpace(rt.Operation)
	if op == "" {
		op = rt.Channel + ".reply"
	}
	body := fmt.Sprintf("需要人工审批（approval_id: %s）：工具 %s 命中审批规则 %q。当前任务已安全挂起并释放沙箱资源，请批准或拒绝后自动继续。",
		approvalID, toolName, rule)
	payload, _ := json.Marshal(map[string]string{
		"chat_id":    rt.ChatID,
		"message_id": rt.MessageID,
		"thread_id":  rt.ThreadID,
		"text":       body,
	})
	return []contracts.OutboxDelivery{{
		TenantID:       turn.TenantID,
		SessionID:      turn.SessionID,
		TurnID:         turn.ID,
		Channel:        rt.Channel,
		IdempotencyKey: "turn:" + turn.ID + ":approval:" + approvalID,
		Operation:      op,
		Payload:        payload,
		Status:         contracts.OutboxPending,
	}}
}

func buildTurnReplyOutbox(turn contracts.Turn, text, fallbackText string) []contracts.OutboxDelivery {
	if turn.ReplyTarget == nil || strings.TrimSpace(turn.ReplyTarget.Channel) == "" {
		return nil
	}
	rt := turn.ReplyTarget
	body := strings.TrimSpace(text)
	if body == "" {
		body = strings.TrimSpace(fallbackText)
	}
	if body == "" {
		body = "（Agent 没有返回文本）"
	}
	op := strings.TrimSpace(rt.Operation)
	if op == "" {
		op = rt.Channel + ".reply"
	}
	payload, _ := json.Marshal(map[string]string{
		"chat_id":    rt.ChatID,
		"message_id": rt.MessageID,
		"thread_id":  rt.ThreadID,
		"text":       body,
	})
	return []contracts.OutboxDelivery{{
		TenantID:       turn.TenantID,
		SessionID:      turn.SessionID,
		TurnID:         turn.ID,
		Channel:        rt.Channel,
		IdempotencyKey: "turn:" + turn.ID + ":reply",
		Operation:      op,
		Payload:        payload,
		Status:         contracts.OutboxPending,
	}}
}

func (m *Manager) notifyOutbox() {
	if m.cfg.OutboxNotify != nil {
		m.cfg.OutboxNotify()
	}
}

func (m *Manager) enqueueReplyForTurnID(ctx context.Context, tenantID, turnID, text, fallbackText string) {
	t, err := m.store.GetTurn(ctx, tenantID, turnID)
	if err != nil || t.ReplyTarget == nil {
		return
	}
	for _, d := range buildTurnReplyOutbox(t, text, fallbackText) {
		if _, oerr := m.store.EnqueueOutbox(ctx, d); oerr != nil {
			log.Printf("[sandbox] turn %s enqueue outbox: %v", turnID, oerr)
		} else {
			m.notifyOutbox()
		}
	}
}

// fail records a control-plane failure using a fresh context, because the
// turn context may already be canceled.
func (m *Manager) fail(tenantID, sessionID, turnID, msg string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	turn, getErr := m.store.GetTurn(ctx, tenantID, turnID)
	if getErr == nil &&
		(turn.Status == contracts.TurnCanceled || turn.Status == contracts.TurnDone || turn.Status == contracts.TurnFailed) {
		return
	}

	data, _ := json.Marshal(map[string]string{"message": msg})
	ev, err := m.store.AppendSessionEvent(ctx, contracts.Event{
		TenantID: tenantID, SessionID: sessionID, TurnID: turnID,
		Kind: contracts.EventTurnFailed, Data: data,
	})
	if err == nil {
		_ = m.broker.Publish(ctx, sessionID, ev)
	} else {
		log.Printf("[sandbox] turn %s append failure: %v", turnID, err)
	}
	metrics.CounterAdd("ccs_turns_failed_total", "Turns failed", 1)
	now := time.Now().UTC()
	if err := m.store.UpdateTurnStatus(ctx, tenantID, turnID, contracts.TurnFailed, &now); err != nil {
		log.Printf("[sandbox] turn %s mark failed: %v", turnID, err)
	}
	if getErr == nil && turn.ReplyTarget != nil {
		for _, d := range buildTurnReplyOutbox(turn, "", "处理失败："+msg) {
			if _, oerr := m.store.EnqueueOutbox(ctx, d); oerr != nil {
				log.Printf("[sandbox] turn %s enqueue failure outbox: %v", turnID, oerr)
			} else {
				m.notifyOutbox()
			}
		}
	}
	log.Printf("[sandbox] turn %s failed: %s", turnID, msg)
}

func (m *Manager) release(sb sandboxHandle) {
	if sb == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	claim := sb.ClaimName()
	if err := sb.Close(ctx); err != nil {
		log.Printf("[sandbox] close %s: %v", claim, err)
	}
	if claim == "" || m.provider == nil {
		return
	}
	if err := m.provider.DeleteSandbox(ctx, claim, m.cfg.Namespace); err != nil {
		log.Printf("[sandbox] delete claim %s: %v", claim, err)
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
