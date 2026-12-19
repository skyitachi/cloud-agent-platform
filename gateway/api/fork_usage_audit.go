package api

import (
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"gateway/auth"
	"gateway/contracts"
	"gateway/store"
)

func (a *API) usage(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	sessionID := strings.TrimSpace(r.URL.Query().Get("session_id"))
	limit := 100
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 1000 {
			limit = n
		}
	}
	records, err := a.Store.ListUsage(r.Context(), p.TenantID, sessionID, limit)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list usage: "+err.Error())
		return
	}
	totals, err := a.Store.UsageTotals(r.Context(), p.TenantID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "usage totals: "+err.Error())
		return
	}
	if records == nil {
		records = []contracts.UsageRecord{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"records": records, "totals": totals})
}

func (a *API) forkSession(w http.ResponseWriter, r *http.Request) {
	p, src, _, ok := a.sessionAccess(w, r, r.PathValue("id"), accessWrite)
	if !ok {
		return
	}
	if _, err := a.Store.ActiveTurn(r.Context(), p.TenantID, src.ID); err == nil {
		writeErr(w, http.StatusConflict, "cannot fork while a turn is active")
		return
	} else if !errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusInternalServerError, "active turn: "+err.Error())
		return
	}
	var req struct {
		Title       string `json:"title"`
		WorkspaceID string `json:"workspace_id"`
	}
	if err := decodeJSON(w, r, &req); err != nil && !errors.Is(err, io.EOF) {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	title := strings.TrimSpace(req.Title)
	if title == "" {
		if src.Title != "" {
			title = src.Title + " (fork)"
		} else {
			title = "Forked session"
		}
	}

	targetWorkspaceID := strings.TrimSpace(req.WorkspaceID)
	var createdWorkspace *contracts.Workspace
	if targetWorkspaceID != "" {
		ws, err := a.Store.GetWorkspace(r.Context(), p.TenantID, targetWorkspaceID)
		if errors.Is(err, store.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "workspace not found")
			return
		}
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "get workspace: "+err.Error())
			return
		}
		targetWorkspaceID = ws.ID
	} else if src.WorkspaceID != "" {
		srcWS, err := a.Store.GetWorkspace(r.Context(), p.TenantID, src.WorkspaceID)
		if err == nil && a.Workspaces != nil {
			forked, status, ferr := a.forkWorkspaceRecord(r.Context(), p, srcWS, srcWS.Name+" fork", "")
			if ferr != nil {
				writeErr(w, status, "fork workspace: "+ferr.Error())
				return
			}
			createdWorkspace = &forked
			targetWorkspaceID = forked.ID
		} else if err == nil {
			targetWorkspaceID = srcWS.ID
		}
	}

	newID := "sess_" + store.NewID()[:16]
	sess, err := a.Store.ForkSession(r.Context(), contracts.ForkSessionInput{
		TenantID: p.TenantID, SourceSessionID: src.ID,
		NewSessionID: newID, NewTitle: title, OwnerID: p.UserID,
		WorkspaceID: targetWorkspaceID,
	})
	if err != nil {
		if createdWorkspace != nil {
			_ = a.Store.DeleteWorkspace(r.Context(), p.TenantID, createdWorkspace.ID)
		}
		if errors.Is(err, store.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "session not found")
			return
		}
		writeErr(w, http.StatusInternalServerError, "fork session: "+err.Error())
		return
	}
	now := a.now()
	forkActor := contracts.Actor{
		ID:          "act_" + store.NewID()[:16],
		TenantID:    p.TenantID,
		SessionID:   sess.ID,
		AgentID:     sess.AgentID,
		WorkspaceID: sess.WorkspaceID,
		Name:        "primary",
		Role:        "primary",
		IsPrimary:   true,
		Status:      contracts.ActorSuspended,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if srcActor, aerr := a.Store.GetActorBySession(r.Context(), p.TenantID, src.ID); aerr == nil {
		forkActor.ParentActorID = srcActor.ID
		forkActor.RuntimeClass = srcActor.RuntimeClass
		forkActor.Fidelity = srcActor.Fidelity
		forkActor.RuntimeConfig = srcActor.RuntimeConfig
		forkActor.LastSnapshotID = srcActor.LastSnapshotID
		forkActor.LastSnapshotFidelity = srcActor.LastSnapshotFidelity
		forkActor.LastWorkspaceVersion = srcActor.LastWorkspaceVersion
		forkActor.CheckpointSnapshotID = srcActor.CheckpointSnapshotID
		forkActor.CheckpointVersion = srcActor.CheckpointVersion
		forkActor.NativeID = srcActor.NativeID
		forkActor.NativeHarness = srcActor.NativeHarness
	} else if !errors.Is(aerr, store.ErrNotFound) {
		writeErr(w, http.StatusInternalServerError, "get source actor: "+aerr.Error())
		return
	}
	if forkActor.RuntimeClass == "" || forkActor.Fidelity == "" {
		agent, aerr := a.sessionAgent(r.Context(), p.TenantID, sess.AgentID)
		if aerr != nil && !errors.Is(aerr, store.ErrNotFound) {
			writeErr(w, http.StatusInternalServerError, "get agent: "+aerr.Error())
			return
		}
		harness := strings.TrimSpace(agent.HarnessType)
		if harness == "" {
			harness = a.defaultHarness()
		}
		rc, fid, rerr := resolveSessionRuntime(a.poolRegistry(), harness,
			agent.RuntimeClass, agent.DefaultFidelity, "", "", agent.SandboxConfig)
		if rerr != nil {
			writeErr(w, http.StatusBadRequest, rerr.Error())
			return
		}
		if forkActor.RuntimeClass == "" {
			forkActor.RuntimeClass = rc
		}
		if forkActor.Fidelity == "" {
			forkActor.Fidelity = fid
		}
		if forkActor.RuntimeConfig == (contracts.SandboxConfig{}) {
			forkActor.RuntimeConfig = agent.SandboxConfig
		}
	}
	if err := a.Store.CreateActor(r.Context(), forkActor); err != nil {
		writeErr(w, http.StatusInternalServerError, "create actor: "+err.Error())
		return
	}
	if a.Directory != nil {
		if err := a.Directory.UpsertSessionMember(r.Context(), contracts.SessionMember{
			TenantID: p.TenantID, SessionID: sess.ID, UserID: p.UserID, Role: "owner",
		}); err != nil {
			writeErr(w, http.StatusInternalServerError, "init session member: "+err.Error())
			return
		}
	}
	a.audit(r, p, "session.fork", sess.ID, map[string]any{
		"source_session_id": src.ID, "workspace_id": sess.WorkspaceID, "actor_id": forkActor.ID,
		"runtime_class": forkActor.RuntimeClass, "fidelity": forkActor.Fidelity,
	})
	writeJSON(w, http.StatusCreated, map[string]any{
		"session_id": sess.ID, "status": sess.Status,
		"workspace_id": sess.WorkspaceID, "title": sess.Title,
		"actor_id": forkActor.ID, "runtime_class": forkActor.RuntimeClass, "fidelity": forkActor.Fidelity,
	})
}
