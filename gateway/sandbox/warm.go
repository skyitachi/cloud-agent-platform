package sandboxmanager

import (
	"context"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	agentsandbox "sigs.k8s.io/agent-sandbox/clients/go/sandbox"

	"gateway/metrics"
)

// sandboxHandle is the minimal subset of *agentsandbox.Sandbox used by Manager,
// abstracted to allow deterministic unit testing without a live K8s cluster.
type sandboxHandle interface {
	ClaimName() string
	SandboxName() string
	PodName() string
	ServiceFQDN() string
	Write(ctx context.Context, path string, data []byte, opts ...agentsandbox.CallOption) error
	Run(ctx context.Context, cmd string, opts ...agentsandbox.CallOption) (*agentsandbox.ExecutionResult, error)
	Read(ctx context.Context, path string, opts ...agentsandbox.CallOption) ([]byte, error)
	ReadTo(ctx context.Context, path string, w io.Writer, opts ...agentsandbox.CallOption) (int64, error)
	Close(ctx context.Context) error
}

type sandboxProvider interface {
	CreateSandbox(ctx context.Context, pool, namespace string, opts ...agentsandbox.CreateOption) (sandboxHandle, error)
	DeleteSandbox(ctx context.Context, claim, namespace string) error
}

type sdkProvider struct {
	client *agentsandbox.Client
}

func (p sdkProvider) CreateSandbox(ctx context.Context, pool, namespace string, opts ...agentsandbox.CreateOption) (sandboxHandle, error) {
	return p.client.CreateSandbox(ctx, pool, namespace, opts...)
}

func (p sdkProvider) DeleteSandbox(ctx context.Context, claim, namespace string) error {
	return p.client.DeleteSandbox(ctx, claim, namespace)
}

// warmEntry represents a Pod kept in the IDLE_WARM state after a successful
// turn so subsequent turns on the same workspace/session avoid a cold claim
// and redundant CAS/checkpoint hydration.
type warmEntry struct {
	sb                sandboxHandle
	runtimeURL        string
	tenantID          string
	workspaceID       string
	sessionID         string
	harness           string
	workspaceVersion  int64
	checkpointVersion int64
	claimedAt         time.Time
	lastUsedAt        time.Time
	idleTimer         *time.Timer
}

type hydrateOptions struct {
	skipWorkspace        bool
	skipCheckpoint       bool
	cleanAgentHome       bool
	incrementalWorkspace bool
}

func (m *Manager) now() time.Time {
	if m.clock != nil {
		return m.clock()
	}
	return time.Now()
}

func (m *Manager) maxWarmPods() int {
	if m.cfg.MaxWarmPods > 0 {
		return m.cfg.MaxWarmPods
	}
	if m.cfg.MaxConcurrent > 0 {
		return m.cfg.MaxConcurrent
	}
	return 4
}

func (m *Manager) claimTTLSufficient(claimedAt time.Time) bool {
	if m.cfg.ClaimTTL <= 0 {
		return true
	}
	return m.now().Sub(claimedAt)+m.cfg.TurnTimeout < m.cfg.ClaimTTL
}

// takeWarm pops an IDLE_WARM sandbox for workspaceID if one exists, matches
// tenant and harness, has sufficient ClaimTTL remaining, and passes a quick
// liveness probe. Invalid or unhealthy entries are evicted and released.
func (m *Manager) takeWarm(ctx context.Context, tenantID, workspaceID, harness string) (*warmEntry, bool) {
	if m.cfg.IdleTTL <= 0 {
		return nil, false
	}
	m.warmMu.Lock()
	entry, ok := m.warm[workspaceID]
	if ok {
		delete(m.warm, workspaceID)
		if entry.idleTimer != nil {
			entry.idleTimer.Stop()
			entry.idleTimer = nil
		}
		metrics.GaugeSet("ccs_sandbox_warm_active", "Sandboxes currently kept in IDLE_WARM state", int64(len(m.warm)))
	}
	m.warmMu.Unlock()
	if !ok {
		return nil, false
	}

	if entry.tenantID != tenantID || entry.harness != harness {
		m.evictEntry(entry, "tenant_or_harness_mismatch")
		return nil, false
	}
	if !m.claimTTLSufficient(entry.claimedAt) {
		m.evictEntry(entry, "claim_ttl_near_expiry")
		return nil, false
	}
	if !m.checkWarmHealth(ctx, entry) {
		m.evictEntry(entry, "unhealthy")
		return nil, false
	}
	return entry, true
}

func (m *Manager) checkWarmHealth(ctx context.Context, entry *warmEntry) bool {
	if entry.runtimeURL != "" {
		hctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(hctx, http.MethodGet, strings.TrimRight(entry.runtimeURL, "/")+"/healthz", nil)
		if err != nil {
			return false
		}
		resp, err := m.httpClient.Do(req)
		if err != nil {
			return false
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}
	hctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	res, err := entry.sb.Run(hctx, "true", agentsandbox.WithTimeout(5*time.Second))
	return err == nil && res != nil && res.ExitCode == 0
}

// putWarm returns a healthy sandbox to the IDLE_WARM cache, evicting the
// least-recently-used entry if the cache is at capacity.
func (m *Manager) putWarm(entry *warmEntry) {
	if m.cfg.IdleTTL <= 0 {
		m.release(entry.sb)
		return
	}
	if !m.claimTTLSufficient(entry.claimedAt) {
		m.evictEntry(entry, "claim_ttl_near_expiry")
		return
	}

	var evicted []*warmEntry
	m.warmMu.Lock()
	if m.warmClosing {
		m.warmMu.Unlock()
		m.evictEntry(entry, "shutdown")
		return
	}
	if prev, ok := m.warm[entry.workspaceID]; ok {
		if prev.idleTimer != nil {
			prev.idleTimer.Stop()
			prev.idleTimer = nil
		}
		delete(m.warm, entry.workspaceID)
		evicted = append(evicted, prev)
	}

	limit := m.maxWarmPods()
	for len(m.warm) >= limit {
		var oldestKey string
		var oldest *warmEntry
		for k, v := range m.warm {
			if oldest == nil || v.lastUsedAt.Before(oldest.lastUsedAt) {
				oldestKey = k
				oldest = v
			}
		}
		if oldest == nil {
			break
		}
		if oldest.idleTimer != nil {
			oldest.idleTimer.Stop()
			oldest.idleTimer = nil
		}
		delete(m.warm, oldestKey)
		evicted = append(evicted, oldest)
	}

	entry.lastUsedAt = m.now()
	entry.idleTimer = time.AfterFunc(m.cfg.IdleTTL, func() {
		m.evictIdle(entry.workspaceID, entry)
	})
	m.warm[entry.workspaceID] = entry
	metrics.GaugeSet("ccs_sandbox_warm_active", "Sandboxes currently kept in IDLE_WARM state", int64(len(m.warm)))
	m.warmMu.Unlock()

	for _, e := range evicted {
		go m.evictEntry(e, "lru")
	}
}

func (m *Manager) evictIdle(workspaceID string, target *warmEntry) {
	m.warmMu.Lock()
	if m.warm[workspaceID] != target {
		m.warmMu.Unlock()
		return
	}
	delete(m.warm, workspaceID)
	metrics.GaugeSet("ccs_sandbox_warm_active", "Sandboxes currently kept in IDLE_WARM state", int64(len(m.warm)))
	m.warmMu.Unlock()

	m.evictEntry(target, "idle_timeout")
}

func (m *Manager) evictEntry(entry *warmEntry, reason string) {
	metrics.CounterAdd("ccs_sandbox_warm_evictions_total", "IDLE_WARM sandboxes evicted and released", 1)
	log.Printf("[sandbox] releasing warm sandbox=%s workspace=%s reason=%s", entry.sb.SandboxName(), entry.workspaceID, reason)
	m.release(entry.sb)
}

// EvictWorkspace immediately releases any IDLE_WARM sandbox associated with
// workspaceID (for example when the workspace is deleted or purged).
func (m *Manager) EvictWorkspace(workspaceID string) {
	m.warmMu.Lock()
	entry, ok := m.warm[workspaceID]
	if ok {
		delete(m.warm, workspaceID)
		if entry.idleTimer != nil {
			entry.idleTimer.Stop()
			entry.idleTimer = nil
		}
		metrics.GaugeSet("ccs_sandbox_warm_active", "Sandboxes currently kept in IDLE_WARM state", int64(len(m.warm)))
	}
	m.warmMu.Unlock()
	if ok {
		m.evictEntry(entry, "workspace_evicted")
	}
}

// CloseWarm marks the manager as closing and releases all IDLE_WARM sandboxes
// in parallel so shutdown does not leak SandboxClaims.
func (m *Manager) CloseWarm(ctx context.Context) {
	m.warmMu.Lock()
	m.warmClosing = true
	entries := make([]*warmEntry, 0, len(m.warm))
	for k, e := range m.warm {
		if e.idleTimer != nil {
			e.idleTimer.Stop()
			e.idleTimer = nil
		}
		delete(m.warm, k)
		entries = append(entries, e)
	}
	metrics.GaugeSet("ccs_sandbox_warm_active", "Sandboxes currently kept in IDLE_WARM state", 0)
	m.warmMu.Unlock()

	if len(entries) == 0 {
		return
	}
	var wg sync.WaitGroup
	for _, e := range entries {
		wg.Add(1)
		go func(ent *warmEntry) {
			defer wg.Done()
			m.evictEntry(ent, "shutdown")
		}(e)
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
}
