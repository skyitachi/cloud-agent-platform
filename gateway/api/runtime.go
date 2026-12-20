package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"gateway/auth"
	"gateway/contracts"
	"gateway/runtime"
	"gateway/store"
)

func (a *API) defaultHarness() string {
	if v := strings.TrimSpace(a.Harness); v != "" {
		return v
	}
	return "claude-agent-sdk"
}

// poolRegistry returns the configured PoolRegistry, or a synthesized legacy
// single-pool registry for tests/local runs that only set legacy flags.
func (a *API) poolRegistry() *runtime.PoolRegistry {
	if a.Pools != nil {
		return a.Pools
	}
	opts := runtime.Options{
		Namespace:           "default",
		LegacyPool:          "claude-sandbox-pool",
		DefaultRuntimeClass: strings.TrimSpace(a.DefaultRuntimeClass),
		DefaultFidelity:     strings.TrimSpace(a.DefaultFidelity),
		AllowRunc:           a.AllowRunc,
	}
	if opts.DefaultRuntimeClass == "" {
		opts.DefaultRuntimeClass = contracts.RuntimeClassGVisor
	}
	if opts.DefaultFidelity == "" {
		opts.DefaultFidelity = contracts.FidelityRootfs
	}
	reg, err := runtime.LegacyRegistry(opts)
	if err == nil {
		return reg
	}
	// Fall back to a gvisor registry so legacy test servers keep functioning;
	// the real gateway validates its flags at startup.
	opts.DefaultRuntimeClass = contracts.RuntimeClassGVisor
	opts.AllowRunc = false
	reg, _ = runtime.LegacyRegistry(opts)
	return reg
}

func validateSandboxConfig(reg *runtime.PoolRegistry, runtimeClass, harness string, cfg contracts.SandboxConfig) error {
	if cfg.MemoryLimitMB < 0 {
		return fmt.Errorf("sandbox_config.memory_limit_mb must be >= 0")
	}
	if cfg.IdleTTLSeconds != nil && *cfg.IdleTTLSeconds < 0 {
		return fmt.Errorf("sandbox_config.idle_ttl_seconds must be >= 0")
	}
	if v := strings.TrimSpace(cfg.CPULimit); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || f <= 0 {
			return fmt.Errorf("sandbox_config.cpu_limit must be a positive number")
		}
	}
	override := strings.TrimSpace(cfg.PoolOverride)
	if override == "" {
		return nil
	}
	pool, ok := reg.ByName(override)
	if !ok {
		return fmt.Errorf("sandbox_config.pool_override: unknown pool %q", override)
	}
	if pool.Mode != runtime.ModeNative {
		return fmt.Errorf("sandbox_config.pool_override: pool %q is not a native pool", override)
	}
	if pool.RuntimeClass != runtimeClass {
		return fmt.Errorf("sandbox_config.pool_override: pool %q runtime_class=%q does not match %q",
			override, pool.RuntimeClass, runtimeClass)
	}
	if pool.HarnessType != "*" && pool.HarnessType != "" && pool.HarnessType != harness {
		return fmt.Errorf("sandbox_config.pool_override: pool %q serves harness %q, not %q",
			override, pool.HarnessType, harness)
	}
	if err := reg.ValidateRuntimeClass(pool.RuntimeClass); err != nil {
		return err
	}
	return nil
}

// validateAgentRuntime validates the effective runtime class/fidelity and
// sandbox config for an Agent (empty runtime_class/default_fidelity inherit
// platform defaults).
func validateAgentRuntime(reg *runtime.PoolRegistry, harness, agentRuntimeClass, agentFidelity string, cfg contracts.SandboxConfig) error {
	harness = strings.TrimSpace(harness)
	if harness == "" {
		harness = "claude-agent-sdk"
	}
	rc := strings.TrimSpace(agentRuntimeClass)
	if rc == "" {
		rc = reg.DefaultRuntimeClass()
	}
	if err := reg.ValidateRuntimeClass(rc); err != nil {
		return err
	}
	if _, err := reg.ResolveNative(rc, harness); err != nil {
		return err
	}
	fid := strings.TrimSpace(agentFidelity)
	if fid == "" {
		fid = reg.DefaultFidelity()
	}
	if err := reg.ValidateFidelity(fid); err != nil {
		return err
	}
	return validateSandboxConfig(reg, rc, harness, cfg)
}

// resolveSessionRuntime applies precedence request override -> Agent ->
// platform default, validates the runtime class/fidelity and pool
// availability, and returns the frozen values for the new Actor.
func resolveSessionRuntime(reg *runtime.PoolRegistry, harness, agentRuntimeClass, agentFidelity, reqRuntimeClass, reqFidelity string, cfg contracts.SandboxConfig) (string, string, error) {
	harness = strings.TrimSpace(harness)
	if harness == "" {
		harness = "claude-agent-sdk"
	}
	rc := runtime.ResolveRuntimeClass(reqRuntimeClass, agentRuntimeClass, reg.DefaultRuntimeClass())
	if err := reg.ValidateRuntimeClass(rc); err != nil {
		return "", "", err
	}
	if override := strings.TrimSpace(cfg.PoolOverride); override != "" {
		if err := validateSandboxConfig(reg, rc, harness, cfg); err != nil {
			return "", "", err
		}
		if pool, ok := reg.ByName(override); ok {
			if pool.RuntimeClass != rc {
				return "", "", fmt.Errorf("sandbox_config.pool_override: pool %q runtime_class=%q does not match %q",
					override, pool.RuntimeClass, rc)
			}
		}
	} else if _, err := reg.ResolveNative(rc, harness); err != nil {
		return "", "", err
	}
	fid := runtime.ResolveFidelity(reqFidelity, agentFidelity, reg.DefaultFidelity())
	if err := reg.ValidateFidelity(fid); err != nil {
		return "", "", err
	}
	if err := validateSandboxConfig(reg, rc, harness, cfg); err != nil {
		return "", "", err
	}
	return rc, fid, nil
}

// sessionAgent loads the Agent for session creation/fork. When Directory is
// nil (legacy unit tests), a missing agent falls back to an empty Agent so
// platform defaults apply; with Directory configured, unknown agents return
// ErrNotFound.
func (a *API) sessionAgent(ctx context.Context, tenantID, agentID string) (contracts.Agent, error) {
	if a.Directory != nil {
		return a.Directory.GetAgent(ctx, tenantID, agentID)
	}
	if a.Store != nil {
		if ag, err := a.Store.GetAgent(ctx, tenantID, agentID); err == nil {
			return ag, nil
		} else if !errors.Is(err, store.ErrNotFound) {
			return contracts.Agent{}, err
		}
	}
	return contracts.Agent{ID: agentID, TenantID: tenantID}, nil
}

func fidelityRank(f string) int {
	switch strings.TrimSpace(f) {
	case contracts.FidelityMemory:
		return 3
	case contracts.FidelityRootfs:
		return 2
	case contracts.FidelityVolumes:
		return 1
	default:
		return 0
	}
}

type updateActorRequest struct {
	RuntimeClass  *string                  `json:"runtime_class"`
	Fidelity      *string                  `json:"fidelity"`
	RuntimeConfig *contracts.SandboxConfig `json:"runtime_config"`
	Name          *string                  `json:"name"`
	Role          *string                  `json:"role"`
	Metadata      *json.RawMessage         `json:"metadata"`
}

// updateSessionActor implements PATCH /v1/sessions/{id}/actor (M2): owner/admin
// or session owner only, active-turn guarded, suspends a warm idle worker first,
// validates via PoolRegistry, invalidates superseded memory snapshots on
// runtime_class/fidelity/config changes, and writes actor.update audit.
func (a *API) updateSessionActor(w http.ResponseWriter, r *http.Request) {
	p, sess, _, ok := a.sessionAccess(w, r, r.PathValue("id"), accessManage)
	if !ok {
		return
	}
	ctx := r.Context()
	actor, err := a.Store.GetActorBySession(ctx, p.TenantID, sess.ID)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "actor not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get actor: "+err.Error())
		return
	}
	a.updateActorByID(w, r, p, actor, &sess)
}

// updateActorByID is the shared implementation for PATCH /v1/sessions/{id}/actor
// and PATCH /v1/actors/{id}. sessPtr is non-nil when the actor is attached to a
// session (used to resolve the agent harness).
func (a *API) updateActorByID(w http.ResponseWriter, r *http.Request, p auth.Principal, actor contracts.Actor, sessPtr *contracts.Session) {
	ctx := r.Context()
	var req updateActorRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if _, err := a.Store.ActiveTurnForActor(ctx, p.TenantID, actor.ID); err == nil {
		writeErr(w, http.StatusConflict, "cannot update actor while a turn is active")
		return
	} else if !errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusInternalServerError, "active turn: "+err.Error())
		return
	}
	if actor.Status == contracts.ActorResuming || actor.Status == contracts.ActorSuspending {
		writeErr(w, http.StatusConflict, "actor is in a transient state")
		return
	}
	if actor.Status == contracts.ActorRunning && actor.IdleSince == nil {
		writeErr(w, http.StatusConflict, "actor is actively running a turn")
		return
	}
	reg := a.poolRegistry()
	oldRC := strings.TrimSpace(actor.RuntimeClass)
	if oldRC == "" {
		oldRC = reg.DefaultRuntimeClass()
	}
	oldFid := strings.TrimSpace(actor.Fidelity)
	if oldFid == "" {
		oldFid = reg.DefaultFidelity()
	}
	newRC := oldRC
	if req.RuntimeClass != nil {
		newRC = strings.TrimSpace(*req.RuntimeClass)
	}
	newFid := oldFid
	if req.Fidelity != nil {
		newFid = strings.TrimSpace(*req.Fidelity)
	}
	newCfg := actor.RuntimeConfig
	if req.RuntimeConfig != nil {
		newCfg = *req.RuntimeConfig
	}
	if err := reg.ValidateRuntimeClass(newRC); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := reg.ValidateFidelity(newFid); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	agentID := actor.AgentID
	if sessPtr != nil && strings.TrimSpace(sessPtr.AgentID) != "" {
		agentID = sessPtr.AgentID
	}
	harness := a.defaultHarness()
	if strings.TrimSpace(agentID) != "" {
		if ag, aerr := a.sessionAgent(ctx, p.TenantID, agentID); aerr == nil && strings.TrimSpace(ag.HarnessType) != "" {
			harness = strings.TrimSpace(ag.HarnessType)
		}
	}
	if _, err := reg.ResolveNative(newRC, harness); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := validateSandboxConfig(reg, newRC, harness, newCfg); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	rcChanged := newRC != oldRC
	fidChanged := newFid != oldFid
	cfgChanged := runtime.SandboxConfigHash(newCfg) != runtime.SandboxConfigHash(actor.RuntimeConfig)
	runtimeChanged := rcChanged || fidChanged || cfgChanged

	newName, newRole := "", ""
	if req.Name != nil {
		newName = strings.TrimSpace(*req.Name)
	}
	if req.Role != nil {
		newRole = strings.TrimSpace(*req.Role)
	}
	var metadata json.RawMessage
	metadataProvided := req.Metadata != nil
	if metadataProvided {
		metadata = *req.Metadata
	}
	metaRequested := newName != "" || newRole != "" || metadataProvided
	if !runtimeChanged && !metaRequested {
		writeJSON(w, http.StatusOK, map[string]any{"actor": actor})
		return
	}
	downgraded := fidChanged && (oldFid == contracts.FidelityMemory || fidelityRank(newFid) < fidelityRank(oldFid))
	invalidate := rcChanged || downgraded || cfgChanged

	if runtimeChanged && actor.Status == contracts.ActorRunning && actor.IdleSince != nil {
		type warmSuspender interface {
			SuspendWarmIdleActor(ctx context.Context, tenantID, actorID string, allowCheckpoint bool) error
		}
		if susp, ok := a.Dispatcher.(warmSuspender); ok {
			if err := susp.SuspendWarmIdleActor(ctx, p.TenantID, actor.ID, !invalidate); err != nil {
				if strings.Contains(err.Error(), "no longer idle") {
					writeErr(w, http.StatusConflict, err.Error())
					return
				}
				writeErr(w, http.StatusInternalServerError, "suspend warm actor: "+err.Error())
				return
			}
		} else {
			// Store-only fallback (unit tests without actor manager): release the
			// warm worker and move the actor to suspended before updating.
			okCAS, cerr := a.Store.CASBeginSuspend(ctx, p.TenantID, actor.ID, actor.WorkerID, actor.IdleSince)
			if cerr != nil {
				writeErr(w, http.StatusInternalServerError, "suspend actor: "+cerr.Error())
				return
			}
			if !okCAS {
				writeErr(w, http.StatusConflict, "actor changed state while updating")
				return
			}
			if wk, werr := a.Store.GetActiveWorkerForActor(ctx, p.TenantID, actor.ID); werr == nil {
				_ = a.Store.ReleaseWorker(ctx, p.TenantID, wk.ID)
			}
			if merr := a.Store.MarkActorSuspended(ctx, p.TenantID, actor.ID); merr != nil && !errors.Is(merr, store.ErrNotFound) {
				writeErr(w, http.StatusInternalServerError, "mark actor suspended: "+merr.Error())
				return
			}
		}
		if cur, gerr := a.Store.GetActor(ctx, p.TenantID, actor.ID); gerr == nil {
			actor = cur
		}
	}

	var invalidatedID string
	if runtimeChanged {
		if invalidate {
			invalidatedID = actor.LastSnapshotID
		}
		if err := a.Store.UpdateActorRuntime(ctx, p.TenantID, actor.ID, newRC, newFid, newCfg, invalidate); err != nil {
			if errors.Is(err, store.ErrNotFound) {
				writeErr(w, http.StatusNotFound, "actor not found")
				return
			}
			writeErr(w, http.StatusInternalServerError, "update actor runtime: "+err.Error())
			return
		}
	}
	if metaRequested {
		if err := a.Store.UpdateActorMetadata(ctx, p.TenantID, actor.ID, newName, newRole, metadata); err != nil {
			if errors.Is(err, store.ErrNotFound) {
				writeErr(w, http.StatusNotFound, "actor not found")
				return
			}
			writeErr(w, http.StatusInternalServerError, "update actor metadata: "+err.Error())
			return
		}
	}
	updated, err := a.Store.GetActor(ctx, p.TenantID, actor.ID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get actor: "+err.Error())
		return
	}
	a.audit(r, p, "actor.update", actor.ID, map[string]any{
		"actor_id": actor.ID,
		"before": map[string]any{
			"runtime_class": oldRC, "fidelity": oldFid, "runtime_config": actor.RuntimeConfig,
			"name": actor.Name, "role": actor.Role,
		},
		"after": map[string]any{
			"runtime_class": newRC, "fidelity": newFid, "runtime_config": newCfg,
			"name": updated.Name, "role": updated.Role,
		},
		"runtime_class":           newRC,
		"fidelity":                newFid,
		"invalidated_snapshot_id": invalidatedID,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"actor": updated, "invalidated_snapshot_id": invalidatedID,
	})
}
