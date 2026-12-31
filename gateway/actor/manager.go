// Package actor implements the Agent Substrate-style actor abstraction on top
// of the existing sandbox manager:
//
//   - Actor: durable execution identity of a session (1 Session <-> 1 Actor).
//     It owns a lifecycle state machine, a worker assignment, runtime/fidelity
//     pinning, and the latest memory/rootfs snapshot pointer.
//   - Worker: a claimed warm-pool Pod. Native Pods host volumes/rootfs actors;
//     Holder Pods host fidelity=memory actors (gVisor sandbox runs via
//     ccs-runtime-agent in the Holder Pod's netns/cgroup).
//   - The shared /workspace body lives in the workspace CAS and is re-hydrated
//     on every fresh resume; /agent-home tarballs remain the runtime-agnostic
//     volumes fallback.
//
// State transitions are guarded by PostgreSQL CAS updates so two gateway
// replicas cannot resume/suspend the same actor simultaneously. Warm workers
// are addressable from any replica: a resume adopts the existing SandboxClaim
// by name from the worker's own pool.
package actor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	agentsandbox "sigs.k8s.io/agent-sandbox/clients/go/sandbox"

	"gateway/broker"
	"gateway/contracts"
	"gateway/metrics"
	rt "gateway/runtime"
	"gateway/snapshot"
	"gateway/store"
)

type Config struct {
	Pool                string // legacy single-pool name (fallback when Pools is nil)
	Namespace           string
	ClaimTTL            time.Duration
	TurnTimeout         time.Duration
	IdleTTL             time.Duration
	ReapInterval        time.Duration
	Pools               *rt.PoolRegistry
	DefaultRuntimeClass string
	DefaultFidelity     string
	AllowRunc           bool
	Harness             string

	NodeAgent             rt.NodeAgentClient
	Pods                  rt.PodResolver
	Snapshots             snapshot.Store
	CheckpointTimeout     time.Duration
	RestoreTimeout        time.Duration
	SnapshotKeep          int
	SnapshotStaleTTL      time.Duration
	SnapshotMaxTotalBytes int64
}

// ResumeResult is returned by ResumeForTurn so the sandbox manager can decide
// whether /agent-home and /workspace CAS hydration are still required.
type ResumeResult struct {
	Sandbox                  *agentsandbox.Sandbox
	Actor                    contracts.Actor
	Worker                   store.Worker
	Reused                   bool
	RestoredFidelity         string // warm | memory | rootfs | volumes | cold
	NeedsWorkspaceSync       bool
	NeedsAgentHomeHydrate    bool
	HydratedWorkspaceVersion int64
}

// SandboxClient is the subset of the agent-sandbox SDK used by the actor
// manager; *agentsandbox.Client implements it and unit tests inject a fake.
type SandboxClient interface {
	CreateSandbox(ctx context.Context, warmPoolName, namespace string, opts ...agentsandbox.CreateOption) (*agentsandbox.Sandbox, error)
	DeleteSandbox(ctx context.Context, claimName, namespace string) error
}

type Manager struct {
	client    SandboxClient
	store     store.Store
	broker    broker.Broker
	cfg       Config
	pools     *rt.PoolRegistry
	nodeAgent rt.NodeAgentClient
	pods      rt.PodResolver
	snapshots snapshot.Store
	http      *http.Client

	mu    sync.Mutex
	locks map[string]*actorLockEntry
}

type actorLockEntry struct {
	mu   sync.Mutex
	refs int
}

func New(client SandboxClient, st store.Store, br broker.Broker, cfg Config) *Manager {
	if cfg.ClaimTTL <= 0 {
		cfg.ClaimTTL = 30 * time.Minute
	}
	if cfg.TurnTimeout <= 0 {
		cfg.TurnTimeout = 10 * time.Minute
	}
	if cfg.ReapInterval <= 0 {
		cfg.ReapInterval = 15 * time.Second
	}
	if cfg.Namespace == "" {
		cfg.Namespace = "default"
	}
	if cfg.CheckpointTimeout <= 0 {
		cfg.CheckpointTimeout = 30 * time.Second
	}
	if cfg.RestoreTimeout <= 0 {
		cfg.RestoreTimeout = 15 * time.Second
	}
	if cfg.SnapshotKeep <= 0 {
		cfg.SnapshotKeep = 1
	}
	if cfg.SnapshotStaleTTL <= 0 {
		cfg.SnapshotStaleTTL = time.Hour
	}
	if cfg.SnapshotMaxTotalBytes <= 0 {
		cfg.SnapshotMaxTotalBytes = 10 << 30
	}
	pools := cfg.Pools
	if pools == nil {
		opts := rt.Options{
			Namespace:           cfg.Namespace,
			LegacyPool:          cfg.Pool,
			DefaultRuntimeClass: cfg.DefaultRuntimeClass,
			DefaultFidelity:     cfg.DefaultFidelity,
			AllowRunc:           cfg.AllowRunc,
		}
		reg, err := rt.LegacyRegistry(opts)
		if err != nil {
			opts.DefaultRuntimeClass = contracts.RuntimeClassGVisor
			opts.AllowRunc = false
			reg, _ = rt.LegacyRegistry(opts)
		}
		pools = reg
	}
	return &Manager{
		client:    client,
		store:     st,
		broker:    br,
		cfg:       cfg,
		pools:     pools,
		nodeAgent: cfg.NodeAgent,
		pods:      cfg.Pods,
		snapshots: cfg.Snapshots,
		http:      &http.Client{Timeout: 5 * time.Second},
		locks:     map[string]*actorLockEntry{},
	}
}

func (m *Manager) acquireActorLockEntry(actorID string) *actorLockEntry {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.locks == nil {
		m.locks = map[string]*actorLockEntry{}
	}
	entry, ok := m.locks[actorID]
	if !ok {
		entry = &actorLockEntry{}
		m.locks[actorID] = entry
	}
	entry.refs++
	return entry
}

func (m *Manager) releaseActorLockEntry(actorID string, entry *actorLockEntry) {
	m.mu.Lock()
	entry.refs--
	if entry.refs == 0 && m.locks[actorID] == entry {
		delete(m.locks, actorID)
	}
	m.mu.Unlock()
}

func (m *Manager) lockActor(actorID string) func() {
	entry := m.acquireActorLockEntry(actorID)
	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		m.releaseActorLockEntry(actorID, entry)
	}
}

func (m *Manager) tryLockActor(actorID string) (func(), bool) {
	entry := m.acquireActorLockEntry(actorID)
	if !entry.mu.TryLock() {
		m.releaseActorLockEntry(actorID, entry)
		return nil, false
	}
	return func() {
		entry.mu.Unlock()
		m.releaseActorLockEntry(actorID, entry)
	}, true
}

func (m *Manager) defaultHarness() string {
	if v := strings.TrimSpace(m.cfg.Harness); v != "" {
		return v
	}
	return "claude-agent-sdk"
}

func (m *Manager) actorHarness(ctx context.Context, tenantID string, a contracts.Actor) string {
	if a.AgentID != "" {
		if ag, err := m.store.GetAgent(ctx, tenantID, a.AgentID); err == nil {
			if h := strings.TrimSpace(ag.HarnessType); h != "" {
				return h
			}
		}
	}
	return m.defaultHarness()
}

func (m *Manager) resolvePoolForActor(ctx context.Context, tenantID string, a contracts.Actor) (rt.PoolSpec, error) {
	harness := m.actorHarness(ctx, tenantID, a)
	rc := strings.TrimSpace(a.RuntimeClass)
	if rc == "" {
		rc = m.pools.DefaultRuntimeClass()
	}
	if err := m.pools.ValidateRuntimeClass(rc); err != nil {
		return rt.PoolSpec{}, err
	}
	if override := strings.TrimSpace(a.RuntimeConfig.PoolOverride); override != "" {
		pool, ok := m.pools.ByName(override)
		if !ok {
			return rt.PoolSpec{}, fmt.Errorf("pool_override %q not found", override)
		}
		if pool.Mode != rt.ModeNative {
			return rt.PoolSpec{}, fmt.Errorf("pool_override %q is not a native pool", override)
		}
		if pool.RuntimeClass != rc {
			return rt.PoolSpec{}, fmt.Errorf("pool_override %q runtime_class=%q does not match actor runtime_class=%q",
				override, pool.RuntimeClass, rc)
		}
		if pool.HarnessType != "*" && pool.HarnessType != "" && pool.HarnessType != harness {
			return rt.PoolSpec{}, fmt.Errorf("pool_override %q serves harness=%q, actor harness=%q",
				override, pool.HarnessType, harness)
		}
		return pool, nil
	}
	return m.pools.ResolveNative(rc, harness)
}

func allowFallback(cfg contracts.SandboxConfig) bool {
	return cfg.AllowFallback == nil || *cfg.AllowFallback
}

func (m *Manager) effectiveIdleTTL(a contracts.Actor) time.Duration {
	if a.RuntimeConfig.IdleTTLSeconds != nil {
		return time.Duration(*a.RuntimeConfig.IdleTTLSeconds) * time.Second
	}
	return m.cfg.IdleTTL
}

func (m *Manager) sandboxEnv(harness string) map[string]string {
	env := map[string]string{}
	if strings.TrimSpace(harness) == "mock" {
		env["CCS_ENABLE_MOCK_HARNESS"] = "1"
	}
	return env
}

func (m *Manager) runtimeInfo(ctx context.Context, nodeName string) (rt.NodeRuntimeInfo, error) {
	if m.nodeAgent == nil {
		return rt.NodeRuntimeInfo{}, fmt.Errorf("node runtime agent is not configured")
	}
	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return m.nodeAgent.RuntimeInfo(cctx, nodeName)
}

// nodeSupportsMemory reports whether a node's runtime-agent advertises memory
// checkpoint/restore support for the actor's runtime class. Older agents omit
// supports_memory; for them only gVisor is assumed capable.
func nodeSupportsMemory(info rt.NodeRuntimeInfo, runtimeClass string) bool {
	if info.SupportsMemory != nil {
		if v, ok := info.SupportsMemory[runtimeClass]; ok {
			return v
		}
	}
	return runtimeClass == contracts.RuntimeClassGVisor
}

func (m *Manager) podInfo(ctx context.Context, name string) (rt.PodInfo, error) {
	if m.pods == nil {
		return rt.PodInfo{}, fmt.Errorf("pod resolver is not configured")
	}
	return m.pods.GetPod(ctx, m.cfg.Namespace, name)
}

func (m *Manager) destroyHolderSandbox(ctx context.Context, wk store.Worker) {
	if m.nodeAgent == nil || wk.RuntimeMode != store.RuntimeModeHolder || strings.TrimSpace(wk.RuntimeSandboxID) == "" {
		return
	}
	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var derr error
	if cd, ok := m.nodeAgent.(rt.ClassDestroyer); ok {
		derr = cd.DestroyWithClass(cctx, wk.NodeName, wk.RuntimeSandboxID, wk.RuntimeClass)
	} else {
		derr = m.nodeAgent.Destroy(cctx, wk.NodeName, wk.RuntimeSandboxID)
	}
	if derr != nil {
		log.Printf("[actor] destroy holder sandbox %s on node %s: %v", wk.RuntimeSandboxID, wk.NodeName, derr)
	}
}

func (m *Manager) holderHealthy(ctx context.Context, wk store.Worker) bool {
	if wk.RuntimeMode != store.RuntimeModeHolder {
		return true
	}
	if strings.TrimSpace(wk.PodFQDN) == "" {
		return false
	}
	cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(cctx, http.MethodGet, "http://"+strings.TrimRight(wk.PodFQDN, "/")+":8888/healthz", nil)
	if err != nil {
		return false
	}
	req.Header.Set("Connection", "close")
	resp, err := m.http.Do(req)
	if err != nil {
		log.Printf("[actor] holder health check %s: %v", wk.PodFQDN, err)
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func (m *Manager) emitResumeMetric(rc, fidelity string, cacheHit bool, dur time.Duration) {
	metrics.HistogramObserve("ccs_actor_resume_duration_seconds",
		"Actor resume latency in seconds", map[string]string{
			"runtime_class": rc, "fidelity": fidelity, "cache_hit": strconv.FormatBool(cacheHit),
		}, dur.Seconds())
}

func (m *Manager) emitFallback(ctx context.Context, a contracts.Actor, sessionID, turnID, from, to, reason string) {
	metrics.CounterAddLabeled("ccs_actor_restore_fallback_total",
		"Actor memory restore fallbacks by from/to/reason", map[string]string{
			"from": from, "to": to, "reason": reason,
		}, 1)
	m.publishEvent(ctx, a.TenantID, sessionID, turnID, contracts.EventActorRestoreFallback, map[string]any{
		"actor_id": a.ID, "from": from, "to": to, "reason": reason,
	})
}

func (m *Manager) claimHolder(ctx context.Context, runtimeClass string) (*agentsandbox.Sandbox, rt.PodInfo, rt.PoolSpec, error) {
	holderPool, err := m.pools.ResolveHolderFor(runtimeClass)
	if err != nil {
		return nil, rt.PodInfo{}, rt.PoolSpec{}, err
	}
	sb, err := m.client.CreateSandbox(ctx, holderPool.Name, m.cfg.Namespace, agentsandbox.WithShutdownAfter(m.cfg.ClaimTTL))
	if err != nil {
		return nil, rt.PodInfo{}, holderPool, fmt.Errorf("claim holder pod: %w", err)
	}
	info, err := m.podInfo(ctx, sb.PodName())
	if err != nil {
		m.releaseSandbox(ctx, sb, sb.ClaimName())
		return nil, rt.PodInfo{}, holderPool, fmt.Errorf("holder pod info: %w", err)
	}
	if info.NodeName == "" || info.IP == "" || info.UID == "" {
		m.releaseSandbox(ctx, sb, sb.ClaimName())
		return nil, rt.PodInfo{}, holderPool, fmt.Errorf("holder pod %s missing uid/ip/node", info.Name)
	}
	return sb, info, holderPool, nil
}

// ResumeForTurn makes sure the session's actor has a live worker and returns
// a ResumeResult describing how the sandbox was obtained. It is the legacy
// wrapper that resolves the session's primary actor.
func (m *Manager) ResumeForTurn(ctx context.Context, sess contracts.Session, turnID, workspaceID string) (ResumeResult, error) {
	return m.ResumeActorForTurn(ctx, sess, "", turnID, workspaceID)
}

// ResumeActorForTurn makes sure the target execution actor has a live worker.
// When actorID is non-empty it resolves that explicit actor (which may be a
// worker actor in the same session or a standalone actor with an empty
// SessionID running on a backing session); otherwise it falls back to the
// session's primary actor (lazily creating one for legacy sessions).
func (m *Manager) ResumeActorForTurn(ctx context.Context, sess contracts.Session, actorID, turnID, workspaceID string) (ResumeResult, error) {
	started := time.Now()
	requestedActorID := strings.TrimSpace(actorID)
	var (
		a   contracts.Actor
		err error
	)
	if requestedActorID != "" {
		a, err = m.store.GetActor(ctx, sess.TenantID, requestedActorID)
		if err != nil {
			return ResumeResult{}, err
		}
		if a.SessionID != "" && a.SessionID != sess.ID {
			return ResumeResult{}, fmt.Errorf("actor %s belongs to session %s, not %s", a.ID, a.SessionID, sess.ID)
		}
	} else {
		a, err = m.ensureActor(ctx, sess, turnID, workspaceID)
		if err != nil {
			return ResumeResult{}, err
		}
	}
	unlock := m.lockActor(a.ID)
	defer unlock()

	a, err = m.store.GetActor(ctx, sess.TenantID, a.ID)
	if err != nil {
		return ResumeResult{}, err
	}
	now := time.Now().UTC()
	turnLease := now.Add(m.cfg.TurnTimeout + 5*time.Minute)
	recycleMargin := m.cfg.TurnTimeout + 5*time.Minute

	// 1) Warm reuse path.
	if a.WorkerID != "" && a.Status == contracts.ActorRunning {
		wk, werr := m.store.GetActiveWorkerForActor(ctx, sess.TenantID, a.ID)
		if werr == nil && wk.ID == a.WorkerID && wk.ClaimName != "" &&
			a.IdleSince != nil &&
			wk.ExpiresAt != nil && wk.ExpiresAt.After(now) &&
			wk.ClaimExpiresAt != nil && wk.ClaimExpiresAt.After(now.Add(recycleMargin)) {
			ok, err := m.store.CASBeginResume(ctx, sess.TenantID, a.ID, wk.ID)
			if err != nil {
				return ResumeResult{}, err
			}
			if ok {
				poolName := wk.Pool
				if poolName == "" {
					if spec, rerr := m.resolvePoolForActor(ctx, sess.TenantID, a); rerr == nil {
						poolName = spec.Name
					} else {
						poolName = m.cfg.Pool
					}
				}
				sb, same, err := m.attachClaim(ctx, wk, poolName)
				if err == nil {
					healthy := true
					if wk.RuntimeMode == store.RuntimeModeHolder && !same {
						// The old warm Holder claim is gone; the SDK created a
						// fresh Holder Pod with no runsc sandbox inside.
						healthy = false
					}
					if same && wk.RuntimeMode == store.RuntimeModeHolder && !m.holderHealthy(ctx, wk) {
						healthy = false
					}
					if healthy {
						if !same {
							claimExp := now.Add(m.cfg.ClaimTTL)
							_ = m.store.UpdateWorker(ctx, sess.TenantID, wk.ID, sb.SandboxName(), sb.PodName(), sb.ServiceFQDN(), &claimExp, &now)
							_ = m.store.UpdateWorkerHydratedWorkspace(ctx, sess.TenantID, wk.ID, 0)
							wk.SandboxName, wk.PodName, wk.PodFQDN = sb.SandboxName(), sb.PodName(), sb.ServiceFQDN()
							wk.ClaimExpiresAt = &claimExp
							wk.AssignedAt = &now
							wk.HydratedWorkspaceVersion = 0
						}
						_ = m.store.UpdateWorkerLease(ctx, sess.TenantID, wk.ID, turnLease, 0)
						if err := m.store.UpdateActorState(ctx, sess.TenantID, a.ID, contracts.ActorRunning, wk.ID, workspaceID, nil, nil); err != nil {
							m.releaseSandbox(ctx, sb, wk.ClaimName)
							_ = m.store.ReleaseWorker(ctx, sess.TenantID, wk.ID)
							m.failActor(ctx, sess, a, turnID, "mark actor running: "+err.Error())
							return ResumeResult{}, err
						}
						a.Status = contracts.ActorRunning
						a.WorkerID = wk.ID
						a.WorkspaceID = workspaceID
						a.IdleSince = nil
						a.SuspendedAt = nil
						restored := "warm"
						if !same {
							restored = "cold"
						}
						m.publishEvent(ctx, sess.TenantID, sess.ID, turnID, contracts.EventActorResumed, map[string]any{
							"actor_id": a.ID, "worker_id": wk.ID, "pod": wk.PodName, "claim": wk.ClaimName,
							"reused": same, "workspace_id": workspaceID,
							"restored_fidelity": restored, "runtime_class": a.RuntimeClass, "fidelity": a.Fidelity,
							"cache_hit": false, "from_golden": false, "restore_ms": int64(0),
						})
						m.emitResumeMetric(a.RuntimeClass, restored, false, time.Since(started))
						log.Printf("[actor] turn %s resumed actor=%s worker=%s pod=%s reused=%v fidelity=%s", turnID, a.ID, wk.ID, wk.PodName, same, restored)
						res := ResumeResult{
							Sandbox: sb, Actor: a, Worker: wk, Reused: same, RestoredFidelity: restored,
						}
						if same {
							res.NeedsWorkspaceSync = false
							res.NeedsAgentHomeHydrate = false
							res.HydratedWorkspaceVersion = wk.HydratedWorkspaceVersion
						} else {
							res.NeedsWorkspaceSync = true
							res.NeedsAgentHomeHydrate = true
							res.HydratedWorkspaceVersion = 0
						}
						return res, nil
					}
					// Unhealthy Holder sandbox: destroy it, release the claim,
					// and fall through to a fresh resume (actor DB is resuming).
					log.Printf("[actor] holder worker %s (%s) unhealthy; recycling to fresh resume", wk.ID, wk.PodName)
					m.destroyHolderSandbox(ctx, wk)
					m.releaseSandbox(ctx, sb, wk.ClaimName)
					_ = m.store.ReleaseWorker(ctx, sess.TenantID, wk.ID)
					a.Status = contracts.ActorResuming
					a.WorkerID = ""
					a.IdleSince = nil
				} else {
					// Adoption failed (claim terminating/gone): release and fall
					// through to a fresh claim. The actor is in 'resuming' now.
					log.Printf("[actor] attach claim %s for actor %s: %v; reclaiming", wk.ClaimName, a.ID, err)
					m.destroyHolderSandbox(ctx, wk)
					m.deleteClaim(ctx, wk.ClaimName)
					_ = m.store.ReleaseWorker(ctx, sess.TenantID, wk.ID)
					a.Status = contracts.ActorResuming
					a.WorkerID = ""
					a.IdleSince = nil
				}
			} else if cur, rerr := m.store.GetActor(ctx, sess.TenantID, a.ID); rerr == nil {
				a = cur
			}
		} else if werr == nil && wk.ID == a.WorkerID {
			// Worker expired, claim is close to its ShutdownAfter, or the
			// actor has no idle marker (a crashed turn): release without
			// checkpoint (never snapshot an un-committed/crashed worker).
			m.suspendActor(ctx, a, wk, nil, "worker expired", false, 0, 0, false)
			if cur, rerr := m.store.GetActor(ctx, sess.TenantID, a.ID); rerr == nil {
				a = cur
			} else {
				a.Status = contracts.ActorSuspended
				a.WorkerID = ""
				a.IdleSince = nil
			}
		} else {
			// No active worker row for this actor: clear the stale assignment.
			_ = m.store.MarkActorSuspended(ctx, sess.TenantID, a.ID)
			a.Status = contracts.ActorSuspended
			a.WorkerID = ""
			a.IdleSince = nil
		}
	}

	// 2) Fresh resume.
	// If a reaper (or another replica) is suspending the actor, wait for it to
	// reach suspended. Memory checkpoints can take a few seconds; wait up to 15s.
	waitIter, waitStep := 20, 100*time.Millisecond
	if a.Fidelity == contracts.FidelityMemory {
		waitIter, waitStep = 100, 150*time.Millisecond
	}
	for i := 0; i < waitIter && a.Status == contracts.ActorSuspending; i++ {
		select {
		case <-ctx.Done():
			return ResumeResult{}, ctx.Err()
		case <-time.After(waitStep):
		}
		if cur, rerr := m.store.GetActor(ctx, sess.TenantID, a.ID); rerr == nil {
			a = cur
		}
	}
	if a.Status == contracts.ActorSuspended || a.Status == contracts.ActorFailed {
		ok, err := m.store.CASBeginResume(ctx, sess.TenantID, a.ID, "")
		if err != nil {
			return ResumeResult{}, err
		}
		if !ok {
			return ResumeResult{}, fmt.Errorf("actor %s changed state before resume", a.ID)
		}
		a.Status = contracts.ActorResuming
	} else if a.Status != contracts.ActorResuming {
		return ResumeResult{}, fmt.Errorf("actor %s is %s, cannot resume", a.ID, a.Status)
	}
	// Release any orphan active worker left by a crashed resume before
	// claiming a fresh one (the unique index allows only one active worker).
	if wk, werr := m.store.GetActiveWorkerForActor(ctx, sess.TenantID, a.ID); werr == nil {
		m.destroyHolderSandbox(ctx, wk)
		m.deleteClaim(ctx, wk.ClaimName)
		_ = m.store.ReleaseWorker(ctx, sess.TenantID, wk.ID)
	}
	m.publishEvent(ctx, sess.TenantID, sess.ID, turnID, contracts.EventActorResuming, map[string]any{
		"actor_id": a.ID, "workspace_id": workspaceID,
		"runtime_class": a.RuntimeClass, "fidelity": a.Fidelity,
	})

	poolSpec, err := m.resolvePoolForActor(ctx, sess.TenantID, a)
	if err != nil {
		m.failActor(ctx, sess, a, turnID, "resolve worker pool: "+err.Error())
		return ResumeResult{}, err
	}
	harness := m.actorHarness(ctx, sess.TenantID, a)
	rc := strings.TrimSpace(a.RuntimeClass)
	if rc == "" {
		rc = m.pools.DefaultRuntimeClass()
	}
	fidelity := strings.TrimSpace(a.Fidelity)
	if fidelity == "" {
		fidelity = m.pools.DefaultFidelity()
	}
	var expectedCP int64
	// Per-actor checkpoint versions are authoritative for non-primary actors.
	// Only the primary actor (or a legacy actor resolved through the
	// session-primary fallback) may inherit session_versions.checkpoint_version.
	expectedCP = a.CheckpointVersion
	if expectedCP == 0 && (a.IsPrimary || requestedActorID == "") {
		if ver, verr := m.store.GetSessionVersion(ctx, sess.TenantID, sess.ID); verr == nil {
			expectedCP = ver.CheckpointVersion
		} else if !errors.Is(verr, store.ErrNotFound) {
			return ResumeResult{}, verr
		}
	}

	restoredFidelity := fidelity
	var rootfsFallbackSnap *store.ActorSnapshot

	if fidelity == contracts.FidelityMemory {
		var candidate *store.ActorSnapshot
		fromGolden := false
		var candidateGolden *store.GoldenSnapshot
		var candidateReason string
		if a.LastSnapshotID != "" {
			if snap, serr := m.store.GetActorSnapshot(ctx, sess.TenantID, a.LastSnapshotID); serr == nil {
				candidate = &snap
			} else if errors.Is(serr, store.ErrNotFound) {
				candidateReason = "snapshot_not_ready"
			} else {
				return ResumeResult{}, serr
			}
		} else if a.AgentID != "" {
			if ag, aerr := m.store.GetAgent(ctx, sess.TenantID, a.AgentID); aerr == nil && strings.TrimSpace(ag.GoldenSnapshotID) != "" {
				if gs, gerr := m.store.GetGoldenSnapshot(ctx, sess.TenantID, ag.GoldenSnapshotID); gerr == nil && gs.Status == store.SnapshotStatusReady {
					candidateGolden = &gs
					fromGolden = true
				}
			}
		}
		if candidate != nil || candidateGolden != nil {
			rootfsFallbackSnap = candidate
		}

		memoryUnavailable := m.nodeAgent == nil
		if memoryUnavailable {
			candidateReason = "memory_restore_unavailable"
		}
		if candidateReason == "" {
			// Claim a Holder Pod, then validate compatibility against its node.
			hsb, hinfo, holderPool, cerr := m.claimHolder(ctx, rc)
			if cerr != nil {
				candidateReason = "holder_claim_failed"
				log.Printf("[actor] actor %s memory resume: %v", a.ID, cerr)
			} else if holderPool.RuntimeClass != "" && holderPool.RuntimeClass != "*" && holderPool.RuntimeClass != rc {
				m.releaseSandbox(ctx, hsb, hsb.ClaimName())
				candidateReason = "runtime_class_changed"
			} else if nodeInfo, nerr := m.runtimeInfo(ctx, hinfo.NodeName); nerr != nil {
				m.releaseSandbox(ctx, hsb, hsb.ClaimName())
				candidateReason = "node_agent_unavailable"
				log.Printf("[actor] actor %s runtime info on %s: %v", a.ID, hinfo.NodeName, nerr)
			} else if !nodeSupportsMemory(nodeInfo, rc) {
				m.releaseSandbox(ctx, hsb, hsb.ClaimName())
				candidateReason = "memory_unsupported"
				log.Printf("[actor] actor %s memory restore unsupported for runtime class %s on %s", a.ID, rc, hinfo.NodeName)
			} else {
				// Turn-1 memory boot when no snapshot exists yet.
				if candidate == nil && candidateGolden == nil {
					bootID := "rsb-" + store.NewID()[:16]
					bootReq := rt.BootFreshRequest{
						RuntimeSandboxID: bootID, RuntimeClass: rc, Fidelity: contracts.FidelityMemory,
						TenantID: a.TenantID, ActorID: a.ID, SessionID: sess.ID,
						SandboxConfig: a.RuntimeConfig,
						Holder:        rt.HolderPod{Namespace: m.cfg.Namespace, PodName: hinfo.Name, PodUID: hinfo.UID, PodIP: hinfo.IP, NodeName: hinfo.NodeName},
						Env:           m.sandboxEnv(harness),
					}
					bootCtx, cancel := context.WithTimeout(ctx, m.cfg.RestoreTimeout)
					bootRes, berr := m.nodeAgent.BootFresh(bootCtx, hinfo.NodeName, bootReq)
					cancel()
					if berr != nil {
						m.destroyHolderSandbox(ctx, store.Worker{NodeName: hinfo.NodeName, RuntimeClass: rc, RuntimeMode: store.RuntimeModeHolder, RuntimeSandboxID: bootID})
						m.releaseSandbox(ctx, hsb, hsb.ClaimName())
						candidateReason = "boot_failed"
						log.Printf("[actor] actor %s holder boot fail on %s: %v", a.ID, hinfo.NodeName, berr)
					} else {
						claimExp := time.Now().UTC().Add(m.cfg.ClaimTTL)
						assigned := time.Now().UTC()
						wk := store.Worker{
							ID: "wrk_" + store.NewID()[:16], TenantID: a.TenantID,
							Pool: holderPool.Name, ClaimName: hsb.ClaimName(), SandboxName: hsb.SandboxName(),
							PodName: hsb.PodName(), PodFQDN: hsb.ServiceFQDN(), LeaseID: "lease_" + store.NewID()[:16],
							Status: store.WorkerStatusActive, ActorID: a.ID, FencingToken: 1,
							RuntimeClass: rc, RuntimeMode: store.RuntimeModeHolder, NodeName: hinfo.NodeName,
							RuntimeSandboxID: bootRes.RuntimeSandboxID, HydratedWorkspaceVersion: 0,
							AssignedAt: &assigned, ClaimExpiresAt: &claimExp, ExpiresAt: &turnLease,
						}
						if wk.RuntimeSandboxID == "" {
							wk.RuntimeSandboxID = bootID
						}
						if wk.RuntimeMode == "" {
							wk.RuntimeMode = store.RuntimeModeHolder
						}
						rv := bootRes.RuntimeVersion
						if rv == "" {
							rv = nodeInfo.Version(rc)
						}
						wk.RuntimeVersion = rv
						if err := m.store.CreateWorker(ctx, wk); err != nil {
							m.destroyHolderSandbox(ctx, wk)
							m.releaseSandbox(ctx, hsb, hsb.ClaimName())
							m.failActor(ctx, sess, a, turnID, "record worker: "+err.Error())
							return ResumeResult{}, err
						}
						if err := m.store.UpdateActorState(ctx, sess.TenantID, a.ID, contracts.ActorRunning, wk.ID, workspaceID, nil, nil); err != nil {
							m.destroyHolderSandbox(ctx, wk)
							m.releaseSandbox(ctx, hsb, hsb.ClaimName())
							_ = m.store.ReleaseWorker(ctx, sess.TenantID, wk.ID)
							m.failActor(ctx, sess, a, turnID, "mark actor running: "+err.Error())
							return ResumeResult{}, err
						}
						a.Status = contracts.ActorRunning
						a.WorkerID = wk.ID
						a.WorkspaceID = workspaceID
						a.IdleSince = nil
						a.SuspendedAt = nil
						m.publishEvent(ctx, sess.TenantID, sess.ID, turnID, contracts.EventActorResumed, map[string]any{
							"actor_id": a.ID, "worker_id": wk.ID, "pod": wk.PodName, "claim": wk.ClaimName,
							"reused": false, "workspace_id": workspaceID, "restored_fidelity": "memory",
							"runtime_class": rc, "fidelity": contracts.FidelityMemory,
							"cache_hit": false, "from_golden": false, "restore_ms": bootRes.DurationMs,
						})
						m.emitResumeMetric(rc, contracts.FidelityMemory, false, time.Since(started))
						log.Printf("[actor] turn %s resumed actor=%s worker=%s pod=%s holder=true reused=false fidelity=memory (fresh boot)", turnID, a.ID, wk.ID, wk.PodName)
						return ResumeResult{
							Sandbox: hsb, Actor: a, Worker: wk, Reused: false, RestoredFidelity: "memory",
							NeedsWorkspaceSync: true, NeedsAgentHomeHydrate: true, HydratedWorkspaceVersion: 0,
						}, nil
					}
				} else {
					compat := rt.SnapshotCompatInput{Fidelity: contracts.FidelityMemory}
					var snapID, manifestURI string
					var wsAtCapture, cpAtCapture int64
					if candidate != nil {
						compat = rt.SnapshotCompatInput{
							Status: candidate.Status, Fidelity: candidate.Fidelity,
							RuntimeClass: candidate.RuntimeClass, RuntimeVersion: candidate.RuntimeVersion,
							Arch: candidate.Arch, ImageDigest: candidate.ImageDigest, BuildTag: candidate.BuildTag,
							SandboxConfigHash:          candidate.SandboxConfigHash,
							CheckpointVersionAtCapture: candidate.CheckpointVersionAtCapture,
						}
						snapID, manifestURI = candidate.ID, candidate.ManifestURI
						wsAtCapture, cpAtCapture = candidate.WorkspaceVersionAtCapture, candidate.CheckpointVersionAtCapture
					} else if candidateGolden != nil {
						compat = rt.SnapshotCompatInput{
							Status: candidateGolden.Status, Fidelity: candidateGolden.Fidelity,
							RuntimeClass: candidateGolden.RuntimeClass, RuntimeVersion: candidateGolden.RuntimeVersion,
							Arch: candidateGolden.Arch, ImageDigest: candidateGolden.ImageDigest, BuildTag: candidateGolden.BuildTag,
							SandboxConfigHash:          candidateGolden.SandboxConfigHash,
							CheckpointVersionAtCapture: expectedCP,
						}
						snapID, manifestURI = candidateGolden.ID, candidateGolden.ManifestURI
						wsAtCapture = 0
						cpAtCapture = expectedCP
					}
					compatOK, reason := rt.CheckMemorySnapshotCompat(compat, nodeInfo, rc, expectedCP, poolSpec.ImageDigest, rt.SandboxConfigHash(a.RuntimeConfig))
					if !compatOK {
						m.releaseSandbox(ctx, hsb, hsb.ClaimName())
						candidateReason = reason
						log.Printf("[actor] actor %s memory snapshot %s incompatible: %s", a.ID, snapID, reason)
					} else {
						restoreID := "rsb-" + store.NewID()[:16]
						req := rt.RestoreRequest{
							RuntimeSandboxID: restoreID, RuntimeClass: rc, Fidelity: contracts.FidelityMemory,
							TenantID: a.TenantID, ActorID: a.ID, SessionID: sess.ID,
							SnapshotID: snapID, ManifestURI: manifestURI,
							WorkspaceID: a.WorkspaceID, WorkspaceVersionAtCapture: wsAtCapture,
							CheckpointVersionAtCapture: cpAtCapture,
							SandboxConfig:              a.RuntimeConfig,
							Holder:                     rt.HolderPod{Namespace: m.cfg.Namespace, PodName: hinfo.Name, PodUID: hinfo.UID, PodIP: hinfo.IP, NodeName: hinfo.NodeName},
							Env:                        m.sandboxEnv(harness),
						}
						rctx, cancel := context.WithTimeout(ctx, m.cfg.RestoreTimeout)
						rres, rerr := m.nodeAgent.Restore(rctx, hinfo.NodeName, req)
						cancel()
						if rerr != nil {
							reason := "restore_failed"
							if errors.Is(rerr, rt.ErrCorruptSnapshot) {
								reason = "snapshot_corrupt"
							} else if errors.Is(rerr, rt.ErrTimeout) {
								reason = "restore_timeout"
							} else if errors.Is(rerr, rt.ErrVersionMismatch) {
								reason = "runtime_version_mismatch"
							} else if errors.Is(rerr, rt.ErrHardwareProfileMismatch) {
								reason = "hardware_profile_mismatch"
							}
							log.Printf("[actor] actor %s memory restore failed (%s): %v", a.ID, reason, rerr)
							m.destroyHolderSandbox(ctx, store.Worker{NodeName: hinfo.NodeName, RuntimeClass: rc, RuntimeMode: store.RuntimeModeHolder, RuntimeSandboxID: restoreID})
							m.releaseSandbox(ctx, hsb, hsb.ClaimName())
							candidateReason = reason
						} else {
							claimExp := time.Now().UTC().Add(m.cfg.ClaimTTL)
							assigned := time.Now().UTC()
							// Kata restores its overlay disk (including agent-home)
							// from the snapshot; workspace lives on a host volume
							// and must be re-synced to a fresh version. gVisor keeps
							// the version already hydrated at capture.
							memoryHydratedWS := wsAtCapture
							if rc == contracts.RuntimeClassKataQemu {
								memoryHydratedWS = 0
							}
							wk := store.Worker{
								ID: "wrk_" + store.NewID()[:16], TenantID: a.TenantID,
								Pool: holderPool.Name, ClaimName: hsb.ClaimName(), SandboxName: hsb.SandboxName(),
								PodName: hsb.PodName(), PodFQDN: hsb.ServiceFQDN(), LeaseID: "lease_" + store.NewID()[:16],
								Status: store.WorkerStatusActive, ActorID: a.ID, FencingToken: 1,
								RuntimeClass: rc, RuntimeMode: store.RuntimeModeHolder, NodeName: hinfo.NodeName,
								RuntimeSandboxID: rres.RuntimeSandboxID, HydratedWorkspaceVersion: memoryHydratedWS,
								AssignedAt: &assigned, ClaimExpiresAt: &claimExp, ExpiresAt: &turnLease,
							}
							if wk.RuntimeSandboxID == "" {
								wk.RuntimeSandboxID = restoreID
							}
							rv := rres.RuntimeVersion
							if rv == "" {
								rv = compat.RuntimeVersion
							}
							wk.RuntimeVersion = rv
							if err := m.store.CreateWorker(ctx, wk); err != nil {
								m.destroyHolderSandbox(ctx, wk)
								m.releaseSandbox(ctx, hsb, hsb.ClaimName())
								m.failActor(ctx, sess, a, turnID, "record worker: "+err.Error())
								return ResumeResult{}, err
							}
							if err := m.store.UpdateActorState(ctx, sess.TenantID, a.ID, contracts.ActorRunning, wk.ID, workspaceID, nil, nil); err != nil {
								m.destroyHolderSandbox(ctx, wk)
								m.releaseSandbox(ctx, hsb, hsb.ClaimName())
								_ = m.store.ReleaseWorker(ctx, sess.TenantID, wk.ID)
								m.failActor(ctx, sess, a, turnID, "mark actor running: "+err.Error())
								return ResumeResult{}, err
							}
							a.Status = contracts.ActorRunning
							a.WorkerID = wk.ID
							a.WorkspaceID = workspaceID
							a.IdleSince = nil
							a.SuspendedAt = nil
							m.publishEvent(ctx, sess.TenantID, sess.ID, turnID, contracts.EventActorResumed, map[string]any{
								"actor_id": a.ID, "worker_id": wk.ID, "pod": wk.PodName, "claim": wk.ClaimName,
								"reused": false, "workspace_id": workspaceID, "restored_fidelity": "memory",
								"runtime_class": rc, "fidelity": contracts.FidelityMemory,
								"cache_hit": false, "from_golden": fromGolden, "restore_ms": rres.DurationMs,
								"snapshot_id": snapID,
							})
							m.emitResumeMetric(rc, contracts.FidelityMemory, false, time.Since(started))
							log.Printf("[actor] turn %s restored actor=%s from snapshot=%s on holder pod=%s in %dms", turnID, a.ID, snapID, wk.PodName, rres.DurationMs)
							return ResumeResult{
								Sandbox: hsb, Actor: a, Worker: wk, Reused: false, RestoredFidelity: "memory",
								NeedsWorkspaceSync: true, NeedsAgentHomeHydrate: false, HydratedWorkspaceVersion: memoryHydratedWS,
							}, nil
						}
					}
				}
			}
		}

		if candidateReason != "" {
			if !allowFallback(a.RuntimeConfig) {
				err := fmt.Errorf("memory restore failed: %s", candidateReason)
				m.failActor(ctx, sess, a, turnID, err.Error())
				return ResumeResult{}, err
			}
			if rootfsFallbackSnap != nil {
				restoredFidelity = contracts.FidelityRootfs
				m.emitFallback(ctx, a, sess.ID, turnID, contracts.FidelityMemory, contracts.FidelityRootfs, candidateReason)
			} else {
				restoredFidelity = contracts.FidelityVolumes
				m.emitFallback(ctx, a, sess.ID, turnID, contracts.FidelityMemory, contracts.FidelityVolumes, candidateReason)
			}
		}
	}

	// Step B2: native Pod claim (rootfs / volumes / cold / fallback).
	sb, err := m.client.CreateSandbox(ctx, poolSpec.Name, m.cfg.Namespace,
		agentsandbox.WithShutdownAfter(m.cfg.ClaimTTL))
	if err != nil {
		m.failActor(ctx, sess, a, turnID, "claim worker: "+err.Error())
		return ResumeResult{}, err
	}
	pinfo, perr := m.podInfo(ctx, sb.PodName())
	if perr != nil {
		log.Printf("[actor] actor %s native pod info %s: %v", a.ID, sb.PodName(), perr)
	}
	if restoredFidelity == contracts.FidelityRootfs && fidelity == contracts.FidelityMemory {
		// Memory -> rootfs fallback: apply fs/rootfs-upper.tar.zst to the
		// fresh native Pod's rootfs. If unavailable, fall back to volumes.
		applied := false
		applier, canApply := m.nodeAgent.(rt.RootfsDiffApplier)
		if canApply && rootfsFallbackSnap != nil && strings.TrimSpace(rootfsFallbackSnap.ManifestURI) != "" && strings.TrimSpace(pinfo.ContainerID) != "" {
			actx, cancel := context.WithTimeout(ctx, m.cfg.RestoreTimeout)
			aerr := applier.ApplyRootfsDiff(actx, pinfo.NodeName, rt.ApplyRootfsDiffRequest{
				RuntimeClass: rc, ContainerID: pinfo.ContainerID,
				ManifestURI: rootfsFallbackSnap.ManifestURI, SnapshotID: rootfsFallbackSnap.ID,
				TenantID: a.TenantID, ActorID: a.ID,
				PodUID: pinfo.UID, PodName: pinfo.Name, Namespace: m.cfg.Namespace,
			})
			cancel()
			if aerr == nil {
				applied = true
			} else {
				log.Printf("[actor] actor %s rootfs-upper apply failed: %v", a.ID, aerr)
			}
		}
		if !applied {
			restoredFidelity = contracts.FidelityVolumes
			m.emitFallback(ctx, a, sess.ID, turnID, contracts.FidelityRootfs, contracts.FidelityVolumes, "rootfs_apply_failed")
		}
	}
	if restoredFidelity == "" || restoredFidelity == contracts.FidelityMemory {
		restoredFidelity = contracts.FidelityRootfs
		if fidelity == contracts.FidelityVolumes {
			restoredFidelity = contracts.FidelityVolumes
		}
	}
	claimExp := time.Now().UTC().Add(m.cfg.ClaimTTL)
	assigned := time.Now().UTC()
	runtimeVer := ""
	if m.nodeAgent != nil && strings.TrimSpace(pinfo.NodeName) != "" {
		if info, nerr := m.runtimeInfo(ctx, pinfo.NodeName); nerr == nil {
			runtimeVer = info.Version(poolSpec.RuntimeClass)
		}
	}
	wk := store.Worker{
		ID:                       "wrk_" + store.NewID()[:16],
		TenantID:                 sess.TenantID,
		Pool:                     poolSpec.Name,
		ClaimName:                sb.ClaimName(),
		SandboxName:              sb.SandboxName(),
		PodName:                  sb.PodName(),
		PodFQDN:                  sb.ServiceFQDN(),
		LeaseID:                  "lease_" + store.NewID()[:16],
		Status:                   store.WorkerStatusActive,
		ActorID:                  a.ID,
		FencingToken:             1,
		RuntimeClass:             poolSpec.RuntimeClass,
		RuntimeVersion:           runtimeVer,
		RuntimeMode:              store.RuntimeModeNative,
		NodeName:                 pinfo.NodeName,
		HydratedWorkspaceVersion: 0,
		AssignedAt:               &assigned,
		ClaimExpiresAt:           &claimExp,
		ExpiresAt:                &turnLease,
	}
	if wk.RuntimeClass == "" {
		wk.RuntimeClass = rc
	}
	if err := m.store.CreateWorker(ctx, wk); err != nil {
		m.releaseSandbox(ctx, sb, wk.ClaimName)
		m.failActor(ctx, sess, a, turnID, "record worker: "+err.Error())
		return ResumeResult{}, err
	}
	if err := m.store.UpdateActorState(ctx, sess.TenantID, a.ID, contracts.ActorRunning, wk.ID, workspaceID, nil, nil); err != nil {
		m.releaseSandbox(ctx, sb, wk.ClaimName)
		_ = m.store.ReleaseWorker(ctx, sess.TenantID, wk.ID)
		m.failActor(ctx, sess, a, turnID, "mark actor running: "+err.Error())
		return ResumeResult{}, err
	}
	a.Status = contracts.ActorRunning
	a.WorkerID = wk.ID
	a.WorkspaceID = workspaceID
	a.IdleSince = nil
	a.SuspendedAt = nil
	m.publishEvent(ctx, sess.TenantID, sess.ID, turnID, contracts.EventActorResumed, map[string]any{
		"actor_id": a.ID, "worker_id": wk.ID, "pod": wk.PodName, "claim": wk.ClaimName,
		"reused": false, "workspace_id": workspaceID,
		"restored_fidelity": restoredFidelity, "runtime_class": a.RuntimeClass, "fidelity": a.Fidelity,
		"cache_hit": false, "from_golden": false, "restore_ms": int64(0),
	})
	m.emitResumeMetric(poolSpec.RuntimeClass, restoredFidelity, false, time.Since(started))
	log.Printf("[actor] turn %s resumed actor=%s worker=%s pod=%s pool=%s reused=false fidelity=%s", turnID, a.ID, wk.ID, wk.PodName, poolSpec.Name, restoredFidelity)
	return ResumeResult{
		Sandbox:                  sb,
		Actor:                    a,
		Worker:                   wk,
		Reused:                   false,
		RestoredFidelity:         restoredFidelity,
		NeedsWorkspaceSync:       true,
		NeedsAgentHomeHydrate:    true,
		HydratedWorkspaceVersion: 0,
	}, nil
}

// attachClaim adopts an existing claim (warm worker) or, if the claim no
// longer exists, lets the SDK create a new claim with the same name using the
// worker's own pool.
func (m *Manager) attachClaim(ctx context.Context, wk store.Worker, poolName string) (*agentsandbox.Sandbox, bool, error) {
	sb, err := m.client.CreateSandbox(ctx, poolName, m.cfg.Namespace,
		agentsandbox.WithClaimName(wk.ClaimName),
		agentsandbox.WithAdoptExisting(),
		agentsandbox.WithShutdownAfter(m.cfg.ClaimTTL))
	if err != nil {
		return nil, false, err
	}
	same := (wk.SandboxName == "" || sb.SandboxName() == wk.SandboxName) &&
		(wk.PodName == "" || sb.PodName() == wk.PodName)
	return sb, same, nil
}

// AfterTurn decides whether to keep the worker warm or suspend the actor.
// A committed turn with IdleTTL > 0 keeps the claim alive; committed turns
// with IdleTTL == 0 or uncommitted/failed turns suspend. Failed turns NEVER
// checkpoint.
func (m *Manager) AfterTurn(ctx context.Context, a contracts.Actor, wk store.Worker, sb *agentsandbox.Sandbox, committed bool, committedWSVersion, committedCPVersion int64) {
	unlock := m.lockActor(a.ID)
	defer unlock()

	ttl := m.effectiveIdleTTL(a)
	if committed && ttl > 0 {
		now := time.Now().UTC()
		if err := m.store.UpdateWorkerHydratedWorkspace(ctx, a.TenantID, wk.ID, committedWSVersion); err != nil && !errors.Is(err, store.ErrNotFound) {
			log.Printf("[actor] update worker %s hydrated workspace: %v", wk.ID, err)
		}
		if err := m.store.MarkActorIdle(ctx, a.TenantID, a.ID, wk.ID, a.WorkspaceID, now); err != nil {
			log.Printf("[actor] actor %s mark idle: %v", a.ID, err)
			m.suspendActor(ctx, a, wk, sb, "mark idle failed", false, 0, 0, false)
			return
		}
		_ = m.store.UpdateWorkerLease(ctx, a.TenantID, wk.ID, now.Add(ttl), 0)
		if sb != nil {
			if err := sb.Disconnect(ctx); err != nil {
				log.Printf("[actor] disconnect worker %s: %v", wk.PodName, err)
			}
		}
		return
	}
	reason := "turn completed"
	if !committed {
		reason = "turn did not commit"
	}
	m.suspendActor(ctx, a, wk, sb, reason, committed, committedWSVersion, committedCPVersion, false)
}

func (m *Manager) suspendActor(ctx context.Context, a contracts.Actor, wk store.Worker, sb *agentsandbox.Sandbox, reason string, allowCheckpoint bool, wsVersion, cpVersion int64, alreadyBegun bool) {
	ok := alreadyBegun
	var err error
	if !alreadyBegun {
		ok, err = m.store.CASBeginSuspend(ctx, a.TenantID, a.ID, wk.ID, nil)
		if err != nil {
			log.Printf("[actor] actor %s begin suspend: %v", a.ID, err)
		}
	}
	fidelity := strings.TrimSpace(a.Fidelity)
	if fidelity == "" {
		fidelity = contracts.FidelityRootfs
	}
	eligible := ok && allowCheckpoint && m.nodeAgent != nil && wk.RuntimeMode == store.RuntimeModeHolder &&
		(fidelity == contracts.FidelityMemory || fidelity == contracts.FidelityRootfs)
	if ok {
		m.publishEvent(ctx, a.TenantID, a.SessionID, "", contracts.EventActorSuspending, map[string]any{
			"actor_id": a.ID, "worker_id": wk.ID, "reason": reason, "will_checkpoint": eligible,
		})
	}
	if eligible {
		if wsVersion == 0 {
			if ws, werr := m.store.GetWorkspace(ctx, a.TenantID, a.WorkspaceID); werr == nil {
				wsVersion = ws.CurrentVersion
			}
		}
		if cpVersion == 0 {
			if a.CheckpointVersion > 0 {
				cpVersion = a.CheckpointVersion
			} else if strings.TrimSpace(a.SessionID) != "" {
				if ver, verr := m.store.GetSessionVersion(ctx, a.TenantID, a.SessionID); verr == nil {
					cpVersion = ver.CheckpointVersion
				}
			}
		}
		m.publishEvent(ctx, a.TenantID, a.SessionID, "", contracts.EventActorCheckpointing, map[string]any{
			"actor_id": a.ID, "worker_id": wk.ID, "reason": reason, "fidelity": fidelity,
		})
		snapID := "asnap_" + store.NewID()[:16]
		timeout := m.cfg.CheckpointTimeout
		if fidelity == contracts.FidelityRootfs && timeout > 15*time.Second {
			timeout = 15 * time.Second
		}
		req := rt.CheckpointRequest{
			RuntimeSandboxID: wk.RuntimeSandboxID, RuntimeClass: mkString(wk.RuntimeClass, a.RuntimeClass, m.pools.DefaultRuntimeClass()),
			Fidelity: fidelity, TenantID: a.TenantID, ActorID: a.ID, SessionID: a.SessionID,
			SnapshotID: snapID, SandboxConfigHash: rt.SandboxConfigHash(a.RuntimeConfig),
			WorkspaceID: a.WorkspaceID, WorkspaceVersionAtCapture: wsVersion,
			CheckpointVersionAtCapture: cpVersion,
			Holder:                     rt.HolderPod{Namespace: m.cfg.Namespace, PodName: wk.PodName, NodeName: wk.NodeName},
		}
		if pi, perr := m.podInfo(ctx, wk.PodName); perr == nil {
			req.Holder = rt.HolderPod{Namespace: pi.Namespace, PodName: pi.Name, PodUID: pi.UID, PodIP: pi.IP, NodeName: pi.NodeName}
		}
		cctx, cancel := context.WithTimeout(ctx, timeout)
		t0 := time.Now()
		res, cerr := m.nodeAgent.Checkpoint(cctx, wk.NodeName, req)
		cancel()
		dur := time.Since(t0)
		if cerr != nil {
			reasonCode := classifyCheckpointError(cerr)
			metrics.CounterAddLabeled("ccs_actor_checkpoint_failures_total",
				"Actor checkpoint failures by runtime_class/reason", map[string]string{
					"runtime_class": req.RuntimeClass, "reason": reasonCode,
				}, 1)
			m.publishEvent(ctx, a.TenantID, a.SessionID, "", contracts.EventActorCheckpointFailed, map[string]any{
				"actor_id": a.ID, "worker_id": wk.ID, "snapshot_id": snapID,
				"fidelity": fidelity, "reason": reasonCode, "message": cerr.Error(),
			})
			log.Printf("[actor] actor %s checkpoint failed (%s): %v", a.ID, reasonCode, cerr)
		} else {
			now := time.Now().UTC()
			snap := store.ActorSnapshot{
				ID: snapID, TenantID: a.TenantID, ActorID: a.ID, SessionID: a.SessionID,
				Fidelity: fidelity, Status: store.SnapshotStatusReady,
				RuntimeClass: req.RuntimeClass, RuntimeVersion: res.RuntimeVersion,
				Arch: res.Arch, ImageDigest: res.ImageDigest, BuildTag: res.BuildTag,
				SandboxConfigHash: req.SandboxConfigHash, WorkspaceID: a.WorkspaceID,
				WorkspaceVersionAtCapture: wsVersion, CheckpointVersionAtCapture: cpVersion,
				ManifestURI: res.ManifestURI, SizeBytes: res.SizeBytes,
				CreatedAt: now, UpdatedAt: now,
			}
			if snap.RuntimeVersion == "" {
				if info, ierr := m.runtimeInfo(ctx, wk.NodeName); ierr == nil {
					snap.RuntimeVersion = info.Version(req.RuntimeClass)
				}
			}
			if snap.Arch == "" {
				snap.Arch = "amd64"
			}
			if snap.ImageDigest == "" || snap.BuildTag == "" {
				if info, ierr := m.runtimeInfo(ctx, wk.NodeName); ierr == nil {
					if snap.ImageDigest == "" {
						snap.ImageDigest = info.ImageDigest
					}
					if snap.BuildTag == "" {
						snap.BuildTag = info.BuildTag
					}
				}
			}
			if err := m.store.CreateActorSnapshot(ctx, snap); err != nil {
				metrics.CounterAddLabeled("ccs_actor_checkpoint_failures_total",
					"Actor checkpoint failures by runtime_class/reason", map[string]string{
						"runtime_class": req.RuntimeClass, "reason": "store_failed",
					}, 1)
				m.publishEvent(ctx, a.TenantID, a.SessionID, "", contracts.EventActorCheckpointFailed, map[string]any{
					"actor_id": a.ID, "worker_id": wk.ID, "snapshot_id": snapID,
					"fidelity": fidelity, "reason": "store_failed", "message": err.Error(),
				})
				log.Printf("[actor] actor %s create snapshot row: %v", a.ID, err)
			} else {
				if err := m.store.MarkActorSuspendedWithSnapshot(ctx, a.TenantID, a.ID, snapID, fidelity, wsVersion); err != nil {
					log.Printf("[actor] actor %s mark suspended with snapshot: %v", a.ID, err)
				}
				metrics.HistogramObserve("ccs_actor_checkpoint_duration_seconds",
					"Actor checkpoint duration in seconds", map[string]string{
						"runtime_class": req.RuntimeClass, "fidelity": fidelity,
					}, dur.Seconds())
				metrics.GaugeSetLabeled("ccs_actor_snapshot_bytes",
					"Compressed actor snapshot size in bytes", map[string]string{
						"runtime_class": req.RuntimeClass, "fidelity": fidelity,
					}, res.SizeBytes)
				m.publishEvent(ctx, a.TenantID, a.SessionID, "", contracts.EventActorCheckpointed, map[string]any{
					"actor_id": a.ID, "worker_id": wk.ID, "snapshot_id": snapID,
					"fidelity": fidelity, "size_bytes": res.SizeBytes, "duration_ms": dur.Milliseconds(),
				})
				log.Printf("[actor] actor %s checkpointed snapshot=%s fidelity=%s size=%d duration=%s", a.ID, snapID, fidelity, res.SizeBytes, dur)
			}
		}
	}
	if wk.RuntimeMode == store.RuntimeModeHolder && strings.TrimSpace(wk.RuntimeSandboxID) != "" {
		m.destroyHolderSandbox(ctx, wk)
	}
	m.releaseSandbox(ctx, sb, wk.ClaimName)
	if err := m.store.ReleaseWorker(ctx, a.TenantID, wk.ID); err != nil && !errors.Is(err, store.ErrNotFound) {
		log.Printf("[actor] release worker %s: %v", wk.ID, err)
	}
	if err := m.store.MarkActorSuspended(ctx, a.TenantID, a.ID); err != nil && !errors.Is(err, store.ErrNotFound) {
		log.Printf("[actor] suspend actor %s: %v", a.ID, err)
	}
	if ok {
		m.publishEvent(ctx, a.TenantID, a.SessionID, "", contracts.EventActorSuspended, map[string]any{
			"actor_id": a.ID, "worker_id": wk.ID, "reason": reason,
		})
	}
	log.Printf("[actor] actor=%s suspended (%s)", a.ID, reason)
}

func classifyCheckpointError(err error) string {
	switch {
	case errors.Is(err, rt.ErrTimeout):
		return "timeout"
	case errors.Is(err, rt.ErrCorruptSnapshot):
		return "corrupt_snapshot"
	case errors.Is(err, rt.ErrVersionMismatch):
		return "version_mismatch"
	case errors.Is(err, rt.ErrAgentUnavailable):
		return "agent_unavailable"
	default:
		return "checkpoint_failed"
	}
}

func mkString(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// SuspendWarmIdleActor suspends and releases a warm idle actor before a
// runtime mutation (PATCH /v1/sessions/{id}/actor). When allowCheckpoint is
// false (e.g. runtime_class is changing) the sandbox is released without a
// checkpoint and the prior snapshot pointer is left for the caller to
// invalidate.
func (m *Manager) SuspendWarmIdleActor(ctx context.Context, tenantID, actorID string, allowCheckpoint bool) error {
	unlock := m.lockActor(actorID)
	defer unlock()
	cur, err := m.store.GetActor(ctx, tenantID, actorID)
	if err != nil {
		return err
	}
	if cur.Status != contracts.ActorRunning || cur.IdleSince == nil {
		return nil
	}
	wk, werr := m.store.GetActiveWorkerForActor(ctx, tenantID, actorID)
	if werr != nil {
		if _, cerr := m.store.CASBeginSuspend(ctx, tenantID, actorID, "", cur.IdleSince); cerr != nil {
			return cerr
		}
		_ = m.store.MarkActorSuspended(ctx, tenantID, actorID)
		return nil
	}
	ok, err := m.store.CASBeginSuspend(ctx, tenantID, actorID, wk.ID, cur.IdleSince)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("actor %s is no longer idle", actorID)
	}
	m.suspendActor(ctx, cur, wk, nil, "runtime update", allowCheckpoint, 0, 0, true)
	return nil
}

// Reap suspends actors idle longer than their effective IdleTTL, releases
// expired workers, and recovers stale resuming/suspending actors.
func (m *Manager) Reap(ctx context.Context) {
	now := time.Now().UTC()
	idle, err := m.store.ListIdleActors(ctx, now)
	if err != nil {
		log.Printf("[actor] list idle actors: %v", err)
	}
	for _, a := range idle {
		ttl := m.effectiveIdleTTL(a)
		if a.IdleSince == nil || a.IdleSince.After(now.Add(-ttl)) {
			continue
		}
		unlock, locked := m.tryLockActor(a.ID)
		if !locked {
			continue
		}
		cur, cerr := m.store.GetActor(ctx, a.TenantID, a.ID)
		if cerr == nil && cur.Status == contracts.ActorRunning && cur.IdleSince != nil &&
			cur.IdleSince.After(now.Add(-m.effectiveIdleTTL(cur))) == false {
			ok, err := m.store.CASBeginSuspend(ctx, a.TenantID, cur.ID, cur.WorkerID, cur.IdleSince)
			if err != nil {
				log.Printf("[actor] idle CAS suspend actor %s: %v", cur.ID, err)
			}
			if ok {
				if wk, werr := m.store.GetActiveWorkerForActor(ctx, a.TenantID, cur.ID); werr == nil {
					m.suspendActor(ctx, cur, wk, nil, "idle ttl", true, 0, 0, true)
				} else {
					m.publishEvent(ctx, a.TenantID, cur.SessionID, "", contracts.EventActorSuspending, map[string]any{
						"actor_id": cur.ID, "worker_id": cur.WorkerID, "reason": "idle ttl",
					})
					_ = m.store.ReleaseWorker(ctx, a.TenantID, cur.WorkerID)
					_ = m.store.MarkActorSuspended(ctx, a.TenantID, cur.ID)
					m.publishEvent(ctx, a.TenantID, cur.SessionID, "", contracts.EventActorSuspended, map[string]any{
						"actor_id": cur.ID, "reason": "idle ttl",
					})
					log.Printf("[actor] actor=%s suspended (idle ttl)", cur.ID)
				}
			}
		}
		unlock()
	}

	expired, err := m.store.ListExpiredWorkers(ctx, now)
	if err != nil {
		log.Printf("[actor] list expired workers: %v", err)
	} else {
		for _, wk := range expired {
			if wk.ActorID == "" {
				m.destroyHolderSandbox(ctx, wk)
				m.deleteClaim(ctx, wk.ClaimName)
				_ = m.store.ReleaseWorker(ctx, wk.TenantID, wk.ID)
				continue
			}
			unlock, locked := m.tryLockActor(wk.ActorID)
			if !locked {
				continue
			}
			cur, cerr := m.store.GetActor(ctx, wk.TenantID, wk.ActorID)
			if cerr == nil && (cur.Status == contracts.ActorRunning || cur.Status == contracts.ActorResuming) &&
				(cur.WorkerID == wk.ID || cur.WorkerID == "") {
				// Never checkpoint an expired/crashed worker.
				m.suspendActor(ctx, cur, wk, nil, "worker lease expired", false, 0, 0, false)
			} else {
				m.destroyHolderSandbox(ctx, wk)
				m.deleteClaim(ctx, wk.ClaimName)
				_ = m.store.ReleaseWorker(ctx, wk.TenantID, wk.ID)
			}
			unlock()
		}
	}

	// Stale transient states: suspending threshold 2*CheckpointTimeout+1m,
	// resuming threshold 2m (design §5.2.4).
	suspendingBefore := now.Add(-(2*m.cfg.CheckpointTimeout + time.Minute))
	if stale, err := m.store.ListStaleActorsByStatus(ctx, contracts.ActorSuspending, suspendingBefore); err != nil {
		log.Printf("[actor] list stale suspending actors: %v", err)
	} else {
		for _, a := range stale {
			m.recoverStaleActor(ctx, a, "stale suspending recovery")
		}
	}
	resumingBefore := now.Add(-2 * time.Minute)
	if stale, err := m.store.ListStaleActorsByStatus(ctx, contracts.ActorResuming, resumingBefore); err != nil {
		log.Printf("[actor] list stale resuming actors: %v", err)
	} else {
		for _, a := range stale {
			m.recoverStaleActor(ctx, a, "stale resume recovery")
		}
	}
}

func (m *Manager) recoverStaleActor(ctx context.Context, a contracts.Actor, reason string) {
	unlock, locked := m.tryLockActor(a.ID)
	if !locked {
		return
	}
	defer unlock()
	cur, err := m.store.GetActor(ctx, a.TenantID, a.ID)
	if err != nil || (cur.Status != contracts.ActorResuming && cur.Status != contracts.ActorSuspending) {
		return
	}
	if wk, werr := m.store.GetActiveWorkerForActor(ctx, cur.TenantID, cur.ID); werr == nil {
		m.destroyHolderSandbox(ctx, wk)
		m.deleteClaim(ctx, wk.ClaimName)
		_ = m.store.ReleaseWorker(ctx, cur.TenantID, wk.ID)
	} else if cur.WorkerID != "" {
		if wk, gerr := m.store.GetWorker(ctx, cur.TenantID, cur.WorkerID); gerr == nil {
			m.destroyHolderSandbox(ctx, wk)
			m.deleteClaim(ctx, wk.ClaimName)
		}
		_ = m.store.ReleaseWorker(ctx, cur.TenantID, cur.WorkerID)
	}
	_ = m.store.MarkActorSuspended(ctx, cur.TenantID, cur.ID)
	m.publishEvent(ctx, cur.TenantID, cur.SessionID, "", contracts.EventActorSuspended, map[string]any{
		"actor_id": cur.ID, "reason": reason,
	})
	log.Printf("[actor] actor=%s recovered from stale %s", cur.ID, cur.Status)
}

func (m *Manager) deleteSnapshotObjects(ctx context.Context, snap store.ActorSnapshot) {
	if strings.TrimSpace(snap.ManifestURI) == "" {
		return
	}
	if m.snapshots != nil {
		if pd, ok := m.snapshots.(snapshot.PrefixDeleter); ok {
			dirURI := strings.TrimSuffix(snap.ManifestURI, "/manifest.json")
			if err := pd.DeletePrefix(ctx, dirURI); err == nil {
				return
			} else {
				log.Printf("[actor] snapshot GC delete prefix %s: %v", dirURI, err)
			}
		}
		if err := m.snapshots.Delete(ctx, snap.ManifestURI); err != nil {
			log.Printf("[actor] snapshot GC delete manifest %s: %v", snap.ManifestURI, err)
		}
	}
}

// ReapSnapshots implements the leader snapshot GC: keep=1 per actor, stale
// version grace (stale-ttl), orphaned creating cleanup (10m), and the 10Gi
// soft watermark eviction of oldest inactive actors' memory snapshots.
func (m *Manager) ReapSnapshots(ctx context.Context) {
	if m.store == nil {
		return
	}
	now := time.Now().UTC()
	deleted := 0
	// 1) Orphaned creating rows older than 10m.
	if creating, err := m.store.ListCreatingActorSnapshots(ctx, now.Add(-10*time.Minute)); err != nil {
		log.Printf("[actor] snapshot GC list creating: %v", err)
	} else {
		for _, s := range creating {
			m.deleteSnapshotObjects(ctx, s)
			if err := m.store.UpdateActorSnapshotStatus(ctx, s.TenantID, s.ID, store.SnapshotStatusDeleted, "", 0); err != nil {
				log.Printf("[actor] snapshot GC mark deleted %s: %v", s.ID, err)
			} else {
				deleted++
			}
		}
	}
	// 2) Prunable snapshots respecting keep=1, stale-ttl and references.
	staleBefore := now.Add(-m.cfg.SnapshotStaleTTL)
	if prunable, err := m.store.ListPrunableActorSnapshots(ctx, m.cfg.SnapshotKeep, staleBefore); err != nil {
		log.Printf("[actor] snapshot GC list prunable: %v", err)
	} else {
		for _, s := range prunable {
			m.deleteSnapshotObjects(ctx, s)
			if err := m.store.UpdateActorSnapshotStatus(ctx, s.TenantID, s.ID, store.SnapshotStatusDeleted, "", 0); err != nil {
				log.Printf("[actor] snapshot GC mark deleted %s: %v", s.ID, err)
			} else {
				deleted++
			}
		}
	}
	// 3) Soft watermark: evict oldest inactive actors' memory snapshots.
	all, err := m.store.ListAllActorSnapshots(ctx)
	if err != nil {
		log.Printf("[actor] snapshot GC list all: %v", err)
		return
	}
	var total int64
	protected := map[string]bool{}
	parents := map[string]bool{}
	for _, s := range all {
		if s.Status == store.SnapshotStatusReady {
			total += s.SizeBytes
		}
		if s.ParentSnapshotID != "" {
			parents[s.ParentSnapshotID] = true
		}
	}
	if total <= m.cfg.SnapshotMaxTotalBytes {
		return
	}
	actorStatusCache := map[string]contracts.ActorStatus{}
	for _, s := range all {
		key := s.TenantID + "/" + s.ActorID
		if st, ok := actorStatusCache[key]; ok {
			_ = st
		} else if a, aerr := m.store.GetActor(ctx, s.TenantID, s.ActorID); aerr == nil {
			actorStatusCache[key] = a.Status
			if a.LastSnapshotID != "" {
				protected[a.LastSnapshotID] = true
			}
		}
	}
	candidates := make([]store.ActorSnapshot, 0)
	for _, s := range all {
		if s.Status != store.SnapshotStatusReady || protected[s.ID] || parents[s.ID] {
			continue
		}
		st := actorStatusCache[s.TenantID+"/"+s.ActorID]
		if st == contracts.ActorRunning || st == contracts.ActorResuming {
			continue
		}
		candidates = append(candidates, s)
	}
	// Memory snapshots first, then oldest inactive snapshots.
	sortSnapshotCandidates(candidates)
	for _, s := range candidates {
		if total <= m.cfg.SnapshotMaxTotalBytes {
			break
		}
		m.deleteSnapshotObjects(ctx, s)
		if err := m.store.UpdateActorSnapshotStatus(ctx, s.TenantID, s.ID, store.SnapshotStatusDeleted, "", 0); err != nil {
			log.Printf("[actor] snapshot watermark evict %s: %v", s.ID, err)
			continue
		}
		total -= s.SizeBytes
		deleted++
	}
	if total > m.cfg.SnapshotMaxTotalBytes {
		log.Printf("[actor] snapshot GC watermark still above cap: %d > %d bytes", total, m.cfg.SnapshotMaxTotalBytes)
	}
	if deleted > 0 {
		log.Printf("[actor] snapshot GC deleted %d snapshot(s)", deleted)
	}
}

func sortSnapshotCandidates(c []store.ActorSnapshot) {
	// stable insertion sort: memory fidelity first, then oldest created.
	for i := 1; i < len(c); i++ {
		for j := i; j > 0; j-- {
			a, b := c[j-1], c[j]
			swap := false
			if a.Fidelity != b.Fidelity {
				swap = a.Fidelity != contracts.FidelityMemory
			} else if !a.CreatedAt.Equal(b.CreatedAt) {
				swap = a.CreatedAt.After(b.CreatedAt)
			} else {
				swap = a.ID > b.ID
			}
			if !swap {
				break
			}
			c[j-1], c[j] = c[j], c[j-1]
		}
	}
}

func (m *Manager) releaseSandbox(ctx context.Context, sb *agentsandbox.Sandbox, claimName string) {
	claim := claimName
	if claim == "" && sb != nil {
		claim = sb.ClaimName()
	}
	if sb != nil && sb.SandboxName() != "" {
		if err := sb.Close(ctx); err != nil {
			log.Printf("[actor] close claim %s: %v", claim, err)
		}
	}
	if claim != "" {
		if err := m.client.DeleteSandbox(ctx, claim, m.cfg.Namespace); err != nil {
			log.Printf("[actor] delete claim %s: %v", claim, err)
		}
	}
}

func (m *Manager) deleteClaim(ctx context.Context, claimName string) {
	if claimName == "" {
		return
	}
	if err := m.client.DeleteSandbox(ctx, claimName, m.cfg.Namespace); err != nil {
		log.Printf("[actor] delete claim %s: %v", claimName, err)
	}
}

func (m *Manager) ensureActor(ctx context.Context, sess contracts.Session, turnID, workspaceID string) (contracts.Actor, error) {
	if a, err := m.store.GetActorBySession(ctx, sess.TenantID, sess.ID); err == nil {
		return a, nil
	} else if !errors.Is(err, store.ErrNotFound) {
		return a, err
	}
	now := time.Now().UTC()
	agent := contracts.Agent{}
	if sess.AgentID != "" {
		if ag, err := m.store.GetAgent(ctx, sess.TenantID, sess.AgentID); err == nil {
			agent = ag
		}
	}
	rc := rt.ResolveRuntimeClass("", agent.RuntimeClass, m.pools.DefaultRuntimeClass())
	if err := m.pools.ValidateRuntimeClass(rc); err != nil {
		rc = m.pools.DefaultRuntimeClass()
	}
	fid := rt.ResolveFidelity("", agent.DefaultFidelity, m.pools.DefaultFidelity())
	a := contracts.Actor{
		ID:            "act_" + store.NewID()[:16],
		TenantID:      sess.TenantID,
		SessionID:     sess.ID,
		AgentID:       sess.AgentID,
		WorkspaceID:   workspaceID,
		Name:          "primary",
		Role:          "primary",
		IsPrimary:     true,
		Status:        contracts.ActorSuspended,
		Fidelity:      fid,
		RuntimeClass:  rc,
		RuntimeConfig: agent.SandboxConfig,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	if err := m.store.CreateActor(ctx, a); err != nil {
		if errors.Is(err, store.ErrConflict) {
			return m.store.GetActorBySession(ctx, sess.TenantID, sess.ID)
		}
		return a, err
	}
	m.publishEvent(ctx, sess.TenantID, sess.ID, turnID, contracts.EventActorCreated, map[string]any{
		"actor_id": a.ID, "fidelity": a.Fidelity, "runtime_class": a.RuntimeClass, "workspace_id": workspaceID,
	})
	return a, nil
}

func (m *Manager) failActor(ctx context.Context, sess contracts.Session, a contracts.Actor, turnID, msg string) {
	if err := m.store.MarkActorFailed(ctx, sess.TenantID, a.ID); err != nil {
		log.Printf("[actor] mark actor %s failed: %v", a.ID, err)
	}
	m.publishEvent(ctx, sess.TenantID, sess.ID, turnID, contracts.EventActorFailed, map[string]any{
		"actor_id": a.ID, "message": msg,
	})
	log.Printf("[actor] actor=%s failed: %s", a.ID, msg)
}

func (m *Manager) publishEvent(ctx context.Context, tenantID, sessionID, turnID, kind string, data map[string]any) {
	if strings.TrimSpace(sessionID) == "" {
		// Standalone actors have no session of their own; lifecycle events are
		// emitted on the run's backing session ID instead. Never try to append
		// to an empty session ID.
		return
	}
	raw, _ := json.Marshal(data)
	ev := contracts.Event{
		TenantID: tenantID, SessionID: sessionID, TurnID: turnID,
		Kind: kind, Data: raw, At: time.Now().UTC(),
	}
	stored, err := m.store.AppendSessionEvent(ctx, ev)
	if err != nil {
		log.Printf("[actor] append %s: %v", kind, err)
		return
	}
	ev.Seq = stored.Seq
	_ = m.broker.Publish(ctx, sessionID, ev)
}
