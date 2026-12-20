package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"gateway/auth"
	"gateway/contracts"
	"gateway/store"
)

// apiError carries an HTTP status code for shared control-plane helpers.
type apiError struct {
	status int
	msg    string
}

func (e *apiError) Error() string { return e.msg }

func newAPIError(status int, msg string) error {
	return &apiError{status: status, msg: msg}
}

func writeAPIError(w http.ResponseWriter, err error) {
	var ae *apiError
	if errors.As(err, &ae) {
		writeErr(w, ae.status, ae.msg)
		return
	}
	writeErr(w, http.StatusInternalServerError, err.Error())
}

func parseQueryLimit(raw string, def, max int) int {
	limit := def
	if raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			if n > max {
				n = max
			}
			limit = n
		}
	}
	return limit
}

// emitSessionEvent appends an event to a session stream and publishes it.
func (a *API) emitSessionEvent(ctx context.Context, tenantID, sessionID, turnID, kind string, data map[string]any) (contracts.Event, error) {
	if sessionID == "" {
		return contracts.Event{}, nil
	}
	raw, _ := json.Marshal(data)
	ev, err := a.Store.AppendSessionEvent(ctx, contracts.Event{
		TenantID: tenantID, SessionID: sessionID, TurnID: turnID, Kind: kind, Data: raw,
	})
	if err != nil {
		return ev, err
	}
	if a.Broker != nil {
		_ = a.Broker.Publish(ctx, sessionID, ev)
	}
	return ev, nil
}

func (a *API) interruptDispatchedTurn(ctx context.Context, tenantID, sessionID, turnID string) {
	if it, ok := a.Dispatcher.(interface {
		Interrupt(ctx context.Context, tenantID, sessionID, turnID string) error
	}); ok {
		ictx, icancel := context.WithTimeout(ctx, 5*time.Second)
		defer icancel()
		_ = it.Interrupt(ictx, tenantID, sessionID, turnID)
	}
}

// sessionAccessByID mirrors sessionAccess for routes whose session ID comes
// from a body field rather than the URL path.
func (a *API) sessionAccessByID(w http.ResponseWriter, r *http.Request, p auth.Principal, sessionID string, level accessLevel) (contracts.Session, string, bool) {
	if level >= accessWrite && !canWrite(p.Role) {
		writeErr(w, http.StatusForbidden, "read-only role")
		return contracts.Session{}, "", false
	}
	s, err := a.Store.GetSession(r.Context(), p.TenantID, sessionID)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "session not found")
		return contracts.Session{}, "", false
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get session: "+err.Error())
		return contracts.Session{}, "", false
	}
	role := a.sessionRoleForPrincipal(r, p, s)
	if role == "" {
		writeErr(w, http.StatusForbidden, "no access to this session")
		return contracts.Session{}, "", false
	}
	if !roleAllows(role, level) {
		writeErr(w, http.StatusForbidden, "insufficient session role")
		return contracts.Session{}, "", false
	}
	return s, role, true
}

// actorManageAccess permits tenant owner/admin or a session owner (manage
// role) for actors attached to a session.
func (a *API) actorManageAccess(w http.ResponseWriter, r *http.Request, p auth.Principal, actor contracts.Actor) (contracts.Session, *contracts.Session, bool) {
	if canManage(p.Role) {
		if actor.SessionID != "" {
			if sess, err := a.Store.GetSession(r.Context(), p.TenantID, actor.SessionID); err == nil {
				return sess, &sess, true
			} else if !errors.Is(err, store.ErrNotFound) {
				writeErr(w, http.StatusInternalServerError, "get session: "+err.Error())
				return contracts.Session{}, nil, false
			}
		}
		return contracts.Session{}, nil, true
	}
	if actor.SessionID == "" {
		writeErr(w, http.StatusForbidden, "owner or admin required")
		return contracts.Session{}, nil, false
	}
	sess, err := a.Store.GetSession(r.Context(), p.TenantID, actor.SessionID)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "session not found")
		return contracts.Session{}, nil, false
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get session: "+err.Error())
		return contracts.Session{}, nil, false
	}
	role := a.sessionRoleForPrincipal(r, p, sess)
	if role == "" {
		writeErr(w, http.StatusForbidden, "no access to this session")
		return contracts.Session{}, nil, false
	}
	if !roleAllows(role, accessManage) {
		writeErr(w, http.StatusForbidden, "insufficient session role")
		return contracts.Session{}, nil, false
	}
	return sess, &sess, true
}

func (a *API) validateUsableWorkspace(ctx context.Context, tenantID, workspaceID string) (contracts.Workspace, error) {
	workspaceID = strings.TrimSpace(workspaceID)
	if workspaceID == "" {
		return contracts.Workspace{}, newAPIError(http.StatusBadRequest, "workspace_id is required")
	}
	ws, err := a.Store.GetWorkspace(ctx, tenantID, workspaceID)
	if errors.Is(err, store.ErrNotFound) {
		return contracts.Workspace{}, newAPIError(http.StatusNotFound, "workspace not found")
	}
	if err != nil {
		return contracts.Workspace{}, newAPIError(http.StatusInternalServerError, "get workspace: "+err.Error())
	}
	if ws.Status == "deleted" {
		return contracts.Workspace{}, newAPIError(http.StatusNotFound, "workspace not found")
	}
	return ws, nil
}

// createWorkspaceRowCopy is the store-only fallback used when no blob store is
// configured (lightweight tests): it creates a new workspace row without
// copying blob manifests.
func (a *API) createWorkspaceRowCopy(ctx context.Context, p auth.Principal, src contracts.Workspace, name string) (contracts.Workspace, error) {
	id := "ws_" + store.NewID()[:16]
	now := a.now()
	quota := src.QuotaBytes
	if quota <= 0 {
		quota = 2 << 30
	}
	if strings.TrimSpace(name) == "" {
		if src.Name != "" {
			name = src.Name + " fork"
		} else {
			name = "forked workspace"
		}
	}
	ws := contracts.Workspace{
		ID: id, TenantID: p.TenantID, OwnerID: p.UserID, Name: name,
		Slug: "ws-" + strings.TrimPrefix(id, "ws_")[:8], Status: "active",
		QuotaBytes: quota, CreatedAt: now, UpdatedAt: now,
	}
	if err := a.Store.CreateWorkspace(ctx, ws); err != nil {
		if errors.Is(err, store.ErrConflict) {
			return contracts.Workspace{}, newAPIError(http.StatusConflict, "workspace slug already exists")
		}
		return contracts.Workspace{}, newAPIError(http.StatusInternalServerError, "create workspace: "+err.Error())
	}
	return ws, nil
}

func (a *API) forkOrCopyWorkspace(ctx context.Context, p auth.Principal, sourceID, name string) (string, *contracts.Workspace, error) {
	sourceID = strings.TrimSpace(sourceID)
	if sourceID == "" {
		return "", nil, newAPIError(http.StatusBadRequest, "source workspace not found")
	}
	src, err := a.validateUsableWorkspace(ctx, p.TenantID, sourceID)
	if err != nil {
		return "", nil, err
	}
	if a.Workspaces != nil {
		forked, status, ferr := a.forkWorkspaceRecord(ctx, p, src, name, "")
		if ferr != nil {
			return "", nil, newAPIError(status, "fork workspace: "+ferr.Error())
		}
		return forked.ID, &forked, nil
	}
	created, err := a.createWorkspaceRowCopy(ctx, p, src, name)
	if err != nil {
		return "", nil, err
	}
	return created.ID, &created, nil
}

func (a *API) resolveCreateActorWorkspace(ctx context.Context, p auth.Principal, sess *contracts.Session, parent *contracts.Actor, explicitID string, forkWorkspace bool, sourceWorkspaceID, forkName string) (string, *contracts.Workspace, error) {
	explicitID = strings.TrimSpace(explicitID)
	sourceWorkspaceID = strings.TrimSpace(sourceWorkspaceID)
	if forkWorkspace {
		source := sourceWorkspaceID
		if source == "" {
			source = explicitID
		}
		if source == "" && parent != nil {
			source = strings.TrimSpace(parent.WorkspaceID)
		}
		if source == "" && sess != nil {
			source = strings.TrimSpace(sess.WorkspaceID)
		}
		return a.forkOrCopyWorkspace(ctx, p, source, forkName)
	}
	if explicitID != "" {
		ws, err := a.validateUsableWorkspace(ctx, p.TenantID, explicitID)
		if err != nil {
			return "", nil, err
		}
		return ws.ID, nil, nil
	}
	if sess != nil && strings.TrimSpace(sess.WorkspaceID) != "" {
		return sess.WorkspaceID, nil, nil
	}
	ws, err := a.Store.EnsureDefaultWorkspace(ctx, p.TenantID, p.UserID)
	if err != nil {
		return "", nil, newAPIError(http.StatusInternalServerError, "default workspace: "+err.Error())
	}
	return ws.ID, nil, nil
}

func (a *API) resolveForkActorWorkspace(ctx context.Context, p auth.Principal, src contracts.Actor, targetSess *contracts.Session, explicitID string, forkWorkspace bool, forkName string) (string, *contracts.Workspace, error) {
	explicitID = strings.TrimSpace(explicitID)
	if explicitID != "" {
		ws, err := a.validateUsableWorkspace(ctx, p.TenantID, explicitID)
		if err != nil {
			return "", nil, err
		}
		return ws.ID, nil, nil
	}
	if forkWorkspace && strings.TrimSpace(src.WorkspaceID) != "" {
		return a.forkOrCopyWorkspace(ctx, p, src.WorkspaceID, forkName)
	}
	if strings.TrimSpace(src.WorkspaceID) != "" {
		return src.WorkspaceID, nil, nil
	}
	if targetSess != nil && strings.TrimSpace(targetSess.WorkspaceID) != "" {
		return targetSess.WorkspaceID, nil, nil
	}
	ws, err := a.Store.EnsureDefaultWorkspace(ctx, p.TenantID, p.UserID)
	if err != nil {
		return "", nil, newAPIError(http.StatusInternalServerError, "default workspace: "+err.Error())
	}
	return ws.ID, nil, nil
}

func (a *API) resolveAgentActorRuntime(ctx context.Context, tenantID, agentID, reqRuntimeClass, reqFidelity string, reqCfg *contracts.SandboxConfig) (contracts.Agent, string, string, contracts.SandboxConfig, error) {
	agentID = strings.TrimSpace(agentID)
	if agentID == "" {
		return contracts.Agent{}, "", "", contracts.SandboxConfig{}, newAPIError(http.StatusBadRequest, "agent_id is required")
	}
	ag, err := a.sessionAgent(ctx, tenantID, agentID)
	if errors.Is(err, store.ErrNotFound) {
		return contracts.Agent{}, "", "", contracts.SandboxConfig{}, newAPIError(http.StatusNotFound, "agent not found")
	}
	if err != nil {
		return contracts.Agent{}, "", "", contracts.SandboxConfig{}, newAPIError(http.StatusInternalServerError, "get agent: "+err.Error())
	}
	cfg := ag.SandboxConfig
	if reqCfg != nil {
		cfg = *reqCfg
	}
	harness := strings.TrimSpace(ag.HarnessType)
	if harness == "" {
		harness = a.defaultHarness()
	}
	rc, fid, rerr := resolveSessionRuntime(a.poolRegistry(), harness, ag.RuntimeClass, ag.DefaultFidelity, reqRuntimeClass, reqFidelity, cfg)
	if rerr != nil {
		return contracts.Agent{}, "", "", contracts.SandboxConfig{}, newAPIError(http.StatusBadRequest, rerr.Error())
	}
	return ag, rc, fid, cfg, nil
}

func (a *API) resolveForkActorRuntime(ctx context.Context, tenantID string, src contracts.Actor, reqRuntimeClass, reqFidelity string) (string, string, error) {
	ag, aerr := a.sessionAgent(ctx, tenantID, src.AgentID)
	if aerr != nil && !errors.Is(aerr, store.ErrNotFound) {
		return "", "", newAPIError(http.StatusInternalServerError, "get agent: "+aerr.Error())
	}
	harness := strings.TrimSpace(ag.HarnessType)
	if harness == "" {
		harness = a.defaultHarness()
	}
	rc, fid, err := resolveSessionRuntime(a.poolRegistry(), harness, src.RuntimeClass, src.Fidelity, reqRuntimeClass, reqFidelity, src.RuntimeConfig)
	if err != nil {
		return "", "", newAPIError(http.StatusBadRequest, err.Error())
	}
	return rc, fid, nil
}

type forkActorParams struct {
	Source        contracts.Actor
	SessionID     string
	TargetSession *contracts.Session
	Name          string
	Role          string
	WorkspaceID   string
	ForkWorkspace bool
	RuntimeClass  string
	Fidelity      string
	Metadata      json.RawMessage
}

func (a *API) createForkedActor(ctx context.Context, p auth.Principal, in forkActorParams) (contracts.Actor, *contracts.Workspace, error) {
	name := strings.TrimSpace(in.Name)
	if name == "" {
		if in.Source.Name != "" {
			name = in.Source.Name + "-fork"
		} else {
			name = "fork"
		}
	}
	role := strings.TrimSpace(in.Role)
	if role == "" {
		role = "fork"
	}
	workspaceID, createdWorkspace, err := a.resolveForkActorWorkspace(ctx, p, in.Source, in.TargetSession, in.WorkspaceID, in.ForkWorkspace, name)
	if err != nil {
		return contracts.Actor{}, nil, err
	}
	resolvedRC, resolvedFidelity, err := a.resolveForkActorRuntime(ctx, p.TenantID, in.Source, in.RuntimeClass, in.Fidelity)
	if err != nil {
		return contracts.Actor{}, nil, err
	}
	oldRC := strings.TrimSpace(in.Source.RuntimeClass)
	if oldRC == "" {
		oldRC = a.poolRegistry().DefaultRuntimeClass()
	}
	now := a.now()
	actor := contracts.Actor{
		ID:                   "act_" + store.NewID()[:16],
		TenantID:             p.TenantID,
		SessionID:            in.SessionID,
		AgentID:              in.Source.AgentID,
		WorkspaceID:          workspaceID,
		Name:                 name,
		Role:                 role,
		IsPrimary:            false,
		ParentActorID:        in.Source.ID,
		Status:               contracts.ActorSuspended,
		Fidelity:             resolvedFidelity,
		RuntimeClass:         resolvedRC,
		RuntimeConfig:        in.Source.RuntimeConfig,
		CheckpointSnapshotID: in.Source.CheckpointSnapshotID,
		CheckpointVersion:    in.Source.CheckpointVersion,
		NativeID:             in.Source.NativeID,
		NativeHarness:        in.Source.NativeHarness,
		Metadata:             in.Metadata,
		CreatedAt:            now,
		UpdatedAt:            now,
	}
	if resolvedRC == oldRC {
		actor.LastSnapshotID = in.Source.LastSnapshotID
		actor.LastSnapshotFidelity = in.Source.LastSnapshotFidelity
		actor.LastWorkspaceVersion = in.Source.LastWorkspaceVersion
	}
	if err := a.Store.CreateActor(ctx, actor); err != nil {
		if errors.Is(err, store.ErrConflict) {
			return contracts.Actor{}, nil, newAPIError(http.StatusConflict, "actor conflict")
		}
		return contracts.Actor{}, nil, newAPIError(http.StatusInternalServerError, "create actor: "+err.Error())
	}
	return actor, createdWorkspace, nil
}

func (a *API) suspendWarmActor(ctx context.Context, tenantID string, actor contracts.Actor, allowCheckpoint bool) error {
	type warmSuspender interface {
		SuspendWarmIdleActor(ctx context.Context, tenantID, actorID string, allowCheckpoint bool) error
	}
	if susp, ok := a.Dispatcher.(warmSuspender); ok {
		if err := susp.SuspendWarmIdleActor(ctx, tenantID, actor.ID, allowCheckpoint); err != nil {
			if strings.Contains(err.Error(), "no longer idle") {
				return newAPIError(http.StatusConflict, err.Error())
			}
			return newAPIError(http.StatusInternalServerError, "suspend warm actor: "+err.Error())
		}
		return nil
	}
	okCAS, err := a.Store.CASBeginSuspend(ctx, tenantID, actor.ID, actor.WorkerID, actor.IdleSince)
	if err != nil {
		return newAPIError(http.StatusInternalServerError, "suspend actor: "+err.Error())
	}
	if !okCAS {
		return newAPIError(http.StatusConflict, "actor changed state while suspending")
	}
	if wk, werr := a.Store.GetActiveWorkerForActor(ctx, tenantID, actor.ID); werr == nil {
		_ = a.Store.ReleaseWorker(ctx, tenantID, wk.ID)
	}
	if err := a.Store.MarkActorSuspended(ctx, tenantID, actor.ID); err != nil && !errors.Is(err, store.ErrNotFound) {
		return newAPIError(http.StatusInternalServerError, "mark actor suspended: "+err.Error())
	}
	return nil
}

// listActors handles GET /v1/actors.
func (a *API) listActors(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	q := r.URL.Query()
	filter := store.ActorFilter{
		SessionID:      strings.TrimSpace(q.Get("session_id")),
		StandaloneOnly: strings.EqualFold(strings.TrimSpace(q.Get("standalone")), "true"),
		Status:         contracts.ActorStatus(strings.TrimSpace(q.Get("status"))),
		Role:           strings.TrimSpace(q.Get("role")),
		Limit:          parseQueryLimit(q.Get("limit"), 100, 500),
	}
	actors, err := a.Store.ListActors(r.Context(), p.TenantID, filter)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list actors: "+err.Error())
		return
	}
	if actors == nil {
		actors = []contracts.Actor{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"actors": actors})
}

// createActor handles POST /v1/actors.
func (a *API) createActor(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canWrite(p.Role) {
		writeErr(w, http.StatusForbidden, "read-only role")
		return
	}
	var req contracts.CreateActorRequest
	if err := decodeJSON(w, r, &req); err != nil && !errors.Is(err, io.EOF) {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	var sess *contracts.Session
	if sid := strings.TrimSpace(req.SessionID); sid != "" {
		s, _, ok := a.sessionAccessByID(w, r, p, sid, accessWrite)
		if !ok {
			return
		}
		sess = &s
		req.SessionID = s.ID
	} else {
		req.SessionID = ""
	}
	a.createActorFromRequest(w, r, p, req, sess)
}

// createSessionActor handles POST /v1/sessions/{id}/actors.
func (a *API) createSessionActor(w http.ResponseWriter, r *http.Request) {
	p, sess, _, ok := a.sessionAccess(w, r, r.PathValue("id"), accessWrite)
	if !ok {
		return
	}
	var req contracts.CreateActorRequest
	if err := decodeJSON(w, r, &req); err != nil && !errors.Is(err, io.EOF) {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	req.SessionID = sess.ID
	a.createActorFromRequest(w, r, p, req, &sess)
}

func (a *API) createActorFromRequest(w http.ResponseWriter, r *http.Request, p auth.Principal, req contracts.CreateActorRequest, sess *contracts.Session) {
	ctx := r.Context()
	if sess != nil {
		if sess.Status == contracts.SessionArchived {
			writeErr(w, http.StatusConflict, "session is archived")
			return
		}
		req.SessionID = sess.ID
		if strings.TrimSpace(req.AgentID) == "" {
			req.AgentID = sess.AgentID
		}
	} else {
		req.SessionID = ""
	}
	_, resolvedRC, resolvedFidelity, cfg, err := a.resolveAgentActorRuntime(ctx, p.TenantID, req.AgentID, req.RuntimeClass, req.Fidelity, req.SandboxConfig)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	var parent *contracts.Actor
	if pid := strings.TrimSpace(req.ParentActorID); pid != "" {
		pAct, err := a.Store.GetActor(ctx, p.TenantID, pid)
		if errors.Is(err, store.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "parent actor not found")
			return
		}
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "get parent actor: "+err.Error())
			return
		}
		parent = &pAct
	}
	workspaceID, createdWorkspace, err := a.resolveCreateActorWorkspace(ctx, p, sess, parent,
		req.WorkspaceID, req.ForkWorkspace, req.SourceWorkspaceID, strings.TrimSpace(req.Name))
	if err != nil {
		writeAPIError(w, err)
		return
	}
	role := strings.TrimSpace(req.Role)
	if role == "" {
		role = "worker"
	}
	now := a.now()
	actor := contracts.Actor{
		ID:            "act_" + store.NewID()[:16],
		TenantID:      p.TenantID,
		SessionID:     req.SessionID,
		AgentID:       strings.TrimSpace(req.AgentID),
		WorkspaceID:   workspaceID,
		Name:          strings.TrimSpace(req.Name),
		Role:          role,
		IsPrimary:     false,
		ParentActorID: strings.TrimSpace(req.ParentActorID),
		Status:        contracts.ActorSuspended,
		Fidelity:      resolvedFidelity,
		RuntimeClass:  resolvedRC,
		RuntimeConfig: cfg,
		Metadata:      req.Metadata,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	if err := a.Store.CreateActor(ctx, actor); err != nil {
		if errors.Is(err, store.ErrConflict) {
			writeErr(w, http.StatusConflict, "actor conflict")
			return
		}
		writeErr(w, http.StatusInternalServerError, "create actor: "+err.Error())
		return
	}
	if actor.SessionID != "" {
		_, _ = a.emitSessionEvent(ctx, p.TenantID, actor.SessionID, "", contracts.EventActorCreated, map[string]any{
			"actor_id": actor.ID, "role": actor.Role, "name": actor.Name,
			"workspace_id": actor.WorkspaceID, "parent_actor_id": actor.ParentActorID,
		})
	}
	a.audit(r, p, "actor.create", actor.ID, map[string]any{
		"actor_id": actor.ID, "session_id": actor.SessionID, "role": actor.Role,
		"workspace_id": actor.WorkspaceID, "runtime_class": actor.RuntimeClass,
		"fidelity": actor.Fidelity, "parent_actor_id": actor.ParentActorID,
	})
	writeJSON(w, http.StatusCreated, map[string]any{"actor": actor, "workspace": createdWorkspace})
}

// listSessionActors handles GET /v1/sessions/{id}/actors.
func (a *API) listSessionActors(w http.ResponseWriter, r *http.Request) {
	_, sess, _, ok := a.sessionAccess(w, r, r.PathValue("id"), accessRead)
	if !ok {
		return
	}
	actors, err := a.Store.ListActorsBySession(r.Context(), sess.TenantID, sess.ID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list actors: "+err.Error())
		return
	}
	if actors == nil {
		actors = []contracts.Actor{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"actors": actors})
}

// getActor handles GET /v1/actors/{id}.
func (a *API) getActor(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	actor, err := a.Store.GetActor(r.Context(), p.TenantID, r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "actor not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get actor: "+err.Error())
		return
	}
	if actor.SessionID != "" {
		if _, _, ok := a.sessionAccessByID(w, r, p, actor.SessionID, accessRead); !ok {
			return
		}
	}
	var worker *store.Worker
	if wk, werr := a.Store.GetActiveWorkerForActor(r.Context(), p.TenantID, actor.ID); werr == nil {
		worker = &wk
	} else if !errors.Is(werr, store.ErrNotFound) {
		writeErr(w, http.StatusInternalServerError, "get active worker: "+werr.Error())
		return
	}
	snapshots, err := a.Store.ListActorSnapshots(r.Context(), p.TenantID, actor.ID, 50)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list actor snapshots: "+err.Error())
		return
	}
	if snapshots == nil {
		snapshots = []store.ActorSnapshot{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"actor": actor, "worker": worker, "snapshots": snapshots,
	})
}

// patchActor handles PATCH /v1/actors/{id}.
func (a *API) patchActor(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	actor, err := a.Store.GetActor(r.Context(), p.TenantID, r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "actor not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get actor: "+err.Error())
		return
	}
	sess, sessPtr, ok := a.actorManageAccess(w, r, p, actor)
	if !ok {
		return
	}
	_ = sess
	a.updateActorByID(w, r, p, actor, sessPtr)
}

// deleteActor handles DELETE /v1/actors/{id}.
func (a *API) deleteActor(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	ctx := r.Context()
	actor, err := a.Store.GetActor(ctx, p.TenantID, r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "actor not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get actor: "+err.Error())
		return
	}
	if _, _, ok := a.actorManageAccess(w, r, p, actor); !ok {
		return
	}
	if actor.IsPrimary && actor.SessionID != "" {
		writeErr(w, http.StatusConflict, "cannot delete session primary actor")
		return
	}
	if _, err := a.Store.ActiveTurnForActor(ctx, p.TenantID, actor.ID); err == nil {
		writeErr(w, http.StatusConflict, "cannot delete actor while a turn is active")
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
	if actor.Status == contracts.ActorRunning && actor.IdleSince != nil && actor.WorkerID != "" {
		if err := a.suspendWarmActor(ctx, p.TenantID, actor, false); err != nil {
			writeAPIError(w, err)
			return
		}
	}
	if err := a.Store.DeleteActor(ctx, p.TenantID, actor.ID); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "actor not found")
			return
		}
		writeErr(w, http.StatusInternalServerError, "delete actor: "+err.Error())
		return
	}
	if actor.SessionID != "" {
		_, _ = a.emitSessionEvent(ctx, p.TenantID, actor.SessionID, "", contracts.EventActorDeleted, map[string]any{
			"actor_id": actor.ID, "role": actor.Role, "name": actor.Name,
		})
	}
	a.audit(r, p, "actor.delete", actor.ID, map[string]any{
		"actor_id": actor.ID, "session_id": actor.SessionID, "workspace_id": actor.WorkspaceID,
	})
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "actor_id": actor.ID})
}

// forkActor handles POST /v1/actors/{id}/fork.
func (a *API) forkActor(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canWrite(p.Role) {
		writeErr(w, http.StatusForbidden, "read-only role")
		return
	}
	ctx := r.Context()
	src, err := a.Store.GetActor(ctx, p.TenantID, r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "actor not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get actor: "+err.Error())
		return
	}
	var req contracts.ForkActorRequest
	if err := decodeJSON(w, r, &req); err != nil && !errors.Is(err, io.EOF) {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if src.SessionID != "" {
		if _, _, ok := a.sessionAccessByID(w, r, p, src.SessionID, accessRead); !ok {
			return
		}
	}
	if _, err := a.Store.ActiveTurnForActor(ctx, p.TenantID, src.ID); err == nil {
		writeErr(w, http.StatusConflict, "cannot fork actor while a turn is active")
		return
	} else if !errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusInternalServerError, "active turn: "+err.Error())
		return
	}
	var targetSess *contracts.Session
	var targetSessionID string
	if req.Standalone {
		targetSessionID = ""
	} else if sid := strings.TrimSpace(req.SessionID); sid != "" {
		sess, _, ok := a.sessionAccessByID(w, r, p, sid, accessWrite)
		if !ok {
			return
		}
		if sess.Status == contracts.SessionArchived {
			writeErr(w, http.StatusConflict, "session is archived")
			return
		}
		targetSessionID = sess.ID
		targetSess = &sess
	} else {
		targetSessionID = src.SessionID
		if targetSessionID != "" {
			sess, _, ok := a.sessionAccessByID(w, r, p, targetSessionID, accessWrite)
			if !ok {
				return
			}
			if sess.Status == contracts.SessionArchived {
				writeErr(w, http.StatusConflict, "session is archived")
				return
			}
			targetSess = &sess
		}
	}
	forkWS := (req.ForkWorkspace == nil && strings.TrimSpace(src.WorkspaceID) != "") ||
		(req.ForkWorkspace != nil && *req.ForkWorkspace)
	forked, createdWorkspace, err := a.createForkedActor(ctx, p, forkActorParams{
		Source:        src,
		SessionID:     targetSessionID,
		TargetSession: targetSess,
		Name:          req.Name,
		Role:          req.Role,
		WorkspaceID:   req.WorkspaceID,
		ForkWorkspace: forkWS,
		RuntimeClass:  req.RuntimeClass,
		Fidelity:      req.Fidelity,
		Metadata:      req.Metadata,
	})
	if err != nil {
		writeAPIError(w, err)
		return
	}
	if forked.SessionID != "" {
		_, _ = a.emitSessionEvent(ctx, p.TenantID, forked.SessionID, "", contracts.EventActorForked, map[string]any{
			"actor_id": forked.ID, "parent_actor_id": src.ID, "role": forked.Role,
			"workspace_id": forked.WorkspaceID,
		})
	}
	a.audit(r, p, "actor.fork", forked.ID, map[string]any{
		"actor_id": forked.ID, "parent_actor_id": src.ID, "session_id": forked.SessionID,
		"workspace_id": forked.WorkspaceID, "runtime_class": forked.RuntimeClass, "fidelity": forked.Fidelity,
	})
	writeJSON(w, http.StatusCreated, map[string]any{"actor": forked, "workspace": createdWorkspace})
}

// suspendActor handles POST /v1/actors/{id}/suspend.
func (a *API) suspendActor(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	ctx := r.Context()
	actor, err := a.Store.GetActor(ctx, p.TenantID, r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "actor not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get actor: "+err.Error())
		return
	}
	if _, _, ok := a.actorManageAccess(w, r, p, actor); !ok {
		return
	}
	if _, err := a.Store.ActiveTurnForActor(ctx, p.TenantID, actor.ID); err == nil {
		writeErr(w, http.StatusConflict, "cannot suspend actor while a turn is active")
		return
	} else if !errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusInternalServerError, "active turn: "+err.Error())
		return
	}
	if actor.Status == contracts.ActorSuspended {
		writeJSON(w, http.StatusOK, map[string]any{"actor": actor})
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
	if actor.Status != contracts.ActorRunning {
		writeErr(w, http.StatusConflict, "actor is not warm idle")
		return
	}
	allowCheckpoint := actor.Fidelity == contracts.FidelityMemory
	if err := a.suspendWarmActor(ctx, p.TenantID, actor, allowCheckpoint); err != nil {
		writeAPIError(w, err)
		return
	}
	updated, err := a.Store.GetActor(ctx, p.TenantID, actor.ID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get actor: "+err.Error())
		return
	}
	a.audit(r, p, "actor.suspend", actor.ID, map[string]any{
		"actor_id": actor.ID, "allow_checkpoint": allowCheckpoint,
	})
	writeJSON(w, http.StatusOK, map[string]any{"actor": updated})
}

// submitActorTurn handles POST /v1/actors/{id}/turns.
func (a *API) submitActorTurn(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canWrite(p.Role) {
		writeErr(w, http.StatusForbidden, "read-only role")
		return
	}
	ctx := r.Context()
	var req contracts.SubmitTurnRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if len(req.Message.Parts) == 0 {
		writeErr(w, http.StatusBadRequest, "message.parts is required")
		return
	}
	actor, err := a.Store.GetActor(ctx, p.TenantID, r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "actor not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get actor: "+err.Error())
		return
	}
	if _, err := a.Store.ActiveTurnForActor(ctx, p.TenantID, actor.ID); err == nil {
		writeErr(w, http.StatusConflict, "a turn is already active for this actor")
		return
	} else if !errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusInternalServerError, "active turn: "+err.Error())
		return
	}
	var executionSessionID string
	if actor.SessionID != "" {
		sess, _, ok := a.sessionAccessByID(w, r, p, actor.SessionID, accessWrite)
		if !ok {
			return
		}
		if sess.Status == contracts.SessionArchived {
			writeErr(w, http.StatusConflict, "session is archived")
			return
		}
		executionSessionID = sess.ID
	} else {
		now := a.now()
		backing := contracts.Session{
			ID:          "sess_" + store.NewID()[:16],
			TenantID:    p.TenantID,
			AgentID:     actor.AgentID,
			OwnerID:     p.UserID,
			WorkspaceID: actor.WorkspaceID,
			Kind:        contracts.SessionKindStandalone,
			Status:      contracts.SessionActive,
			Title:       "actor:" + actor.ID,
			CreatedAt:   now,
			UpdatedAt:   now,
		}
		if err := a.Store.CreateSession(ctx, backing); err != nil {
			writeErr(w, http.StatusInternalServerError, "create backing session: "+err.Error())
			return
		}
		executionSessionID = backing.ID
	}
	clientMsgID := strings.TrimSpace(req.ClientMsgID)
	if clientMsgID == "" {
		clientMsgID = "cm_" + store.NewID()[:16]
	}
	turnID := "turn_" + store.NewID()[:16]
	msgID := "msg_" + store.NewID()[:16]
	turn := contracts.Turn{
		ID: turnID, TenantID: p.TenantID, SessionID: executionSessionID, ActorID: p.UserID,
		ExecutionActorID: actor.ID, Status: contracts.TurnQueued, ClientMsgID: clientMsgID,
	}
	msg := contracts.Message{
		ID: msgID, TenantID: p.TenantID, SessionID: executionSessionID, TurnID: turnID,
		ExecutionActorID: actor.ID, Role: contracts.RoleUser, Parts: req.Message.Parts,
	}
	data, _ := json.Marshal(map[string]any{
		"turn_id": turnID, "actor_id": p.UserID, "execution_actor_id": actor.ID,
	})
	ev := contracts.Event{
		TenantID: p.TenantID, SessionID: executionSessionID, TurnID: turnID,
		Kind: contracts.EventTurnQueued, Data: data,
	}
	var serr error
	ev, serr = a.Store.SubmitTurn(ctx, turn, msg, ev)
	switch {
	case errors.Is(serr, store.ErrConflict):
		writeErr(w, http.StatusConflict, "duplicate client_msg_id")
		return
	case errors.Is(serr, store.ErrNotFound):
		writeErr(w, http.StatusNotFound, "session not found")
		return
	case serr != nil:
		writeErr(w, http.StatusInternalServerError, "submit turn: "+serr.Error())
		return
	}
	if a.Broker != nil {
		_ = a.Broker.Publish(ctx, executionSessionID, ev)
	}
	if a.Dispatcher != nil {
		a.Dispatcher.Dispatch(p.TenantID, executionSessionID, turnID)
	}
	a.audit(r, p, "turn.submit", executionSessionID, map[string]any{
		"turn_id": turnID, "actor_id": actor.ID, "execution_actor_id": actor.ID,
	})
	writeJSON(w, http.StatusAccepted, map[string]any{
		"turn_id": turnID, "actor_id": actor.ID, "session_id": executionSessionID,
		"status": contracts.TurnQueued, "seq": ev.Seq,
	})
}

// getTurn handles GET /v1/turns/{id}.
func (a *API) getTurn(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	ctx := r.Context()
	turn, err := a.Store.GetTurn(ctx, p.TenantID, r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "turn not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get turn: "+err.Error())
		return
	}
	if turn.SessionID != "" {
		if _, _, ok := a.sessionAccessByID(w, r, p, turn.SessionID, accessRead); !ok {
			return
		}
	}
	messages, err := a.Store.ListMessagesByTurn(ctx, p.TenantID, turn.SessionID, turn.ID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list messages: "+err.Error())
		return
	}
	if messages == nil {
		messages = []contracts.Message{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"turn": turn, "messages": messages,
		"turn_id": turn.ID, "status": turn.Status, "session_id": turn.SessionID,
		"execution_actor_id": turn.ExecutionActorID,
	})
}
