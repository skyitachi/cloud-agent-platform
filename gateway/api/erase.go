package api

import (
	"errors"
	"net/http"

	"gateway/auth"
	"gateway/contracts"
	"gateway/maintenance"
	"gateway/store"
)

func (a *API) maintenance() maintenance.Deps {
	return maintenance.Deps{
		Store: a.Store, Workspaces: a.Workspaces,
		Snapshots: a.Snapshots, Directory: a.Directory,
	}
}

func (a *API) archiveSession(w http.ResponseWriter, r *http.Request) {
	p, sess, _, ok := a.sessionAccess(w, r, r.PathValue("id"), accessManage)
	if !ok {
		return
	}
	if err := a.Store.ArchiveSession(r.Context(), p.TenantID, sess.ID); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "session not found")
			return
		}
		writeErr(w, http.StatusInternalServerError, "archive session: "+err.Error())
		return
	}
	a.audit(r, p, "session.archive", sess.ID, nil)
	writeJSON(w, http.StatusOK, map[string]any{"status": "archived", "session_id": sess.ID})
}

func (a *API) deleteSession(w http.ResponseWriter, r *http.Request) {
	p, sess, _, ok := a.sessionAccess(w, r, r.PathValue("id"), accessManage)
	if !ok {
		return
	}
	if err := a.maintenance().PurgeSession(r.Context(), p.TenantID, sess.ID); err != nil {
		switch {
		case errors.Is(err, store.ErrConflict):
			writeErr(w, http.StatusConflict, "session has an active turn or its workspace is busy")
		case errors.Is(err, store.ErrNotFound):
			writeErr(w, http.StatusNotFound, "session not found")
		default:
			writeErr(w, http.StatusInternalServerError, "delete session: "+err.Error())
		}
		return
	}
	a.audit(r, p, "session.delete", sess.ID, nil)
	writeJSON(w, http.StatusOK, map[string]any{"status": "deleted", "session_id": sess.ID})
}

func (a *API) purgeWorkspace(w http.ResponseWriter, r *http.Request) {
	p, ws, ok := a.workspaceAccess(w, r, true)
	if !ok {
		return
	}
	if !a.canManageWorkspace(p, ws) {
		writeErr(w, http.StatusForbidden, "only the owner, admin or workspace owner can purge")
		return
	}
	a.purgeWorkspaceRecord(w, r, p, ws)
}

func (a *API) purgeWorkspaceRecord(w http.ResponseWriter, r *http.Request, p auth.Principal, ws contracts.Workspace) {
	if err := a.maintenance().PurgeWorkspace(r.Context(), ws.TenantID, ws.ID); err != nil {
		switch {
		case errors.Is(err, store.ErrConflict):
			writeErr(w, http.StatusConflict, "workspace is busy with an active turn")
		case errors.Is(err, store.ErrNotFound):
			writeErr(w, http.StatusNotFound, "workspace not found")
		default:
			writeErr(w, http.StatusInternalServerError, "purge workspace: "+err.Error())
		}
		return
	}
	a.audit(r, p, "workspace.purge", ws.ID, nil)
	writeJSON(w, http.StatusOK, map[string]any{"status": "purged", "workspace_id": ws.ID})
}
