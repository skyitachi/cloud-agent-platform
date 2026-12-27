package api

import (
	"errors"
	"net/http"

	"gateway/auth"
	"gateway/contracts"
	"gateway/store"
)

type accessLevel int

const (
	accessRead accessLevel = iota
	accessWrite
	accessManage
)

// sessionRoleForPrincipal resolves the caller's role on a session.
//
// Tenant owners/admins implicitly own every session in their tenant; tenant
// viewers are always read-only; the session creator is an owner; other tenant
// members need an explicit session_members row.
func (a *API) sessionRoleForPrincipal(r *http.Request, p auth.Principal, s contracts.Session) string {
	if p.Role == "viewer" {
		return "viewer"
	}
	if p.Role == "owner" || p.Role == "admin" {
		return "owner"
	}
	if p.UserID == s.OwnerID {
		return "owner"
	}
	if a.Directory != nil {
		if role, err := a.Directory.GetSessionMemberRole(r.Context(), p.TenantID, s.ID, p.UserID); err == nil {
			return role
		}
	}
	return ""
}

func roleAllows(role string, level accessLevel) bool {
	switch level {
	case accessRead:
		return role == "owner" || role == "editor" || role == "viewer"
	case accessWrite:
		return role == "owner" || role == "editor"
	case accessManage:
		return role == "owner"
	default:
		return false
	}
}

// sessionAccess loads the session and checks the caller's effective role.
func (a *API) sessionAccess(w http.ResponseWriter, r *http.Request, sessionID string, level accessLevel) (auth.Principal, contracts.Session, string, bool) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return p, contracts.Session{}, "", false
	}
	if level >= accessWrite && !canWrite(p.Role) {
		writeErr(w, http.StatusForbidden, "read-only role")
		return p, contracts.Session{}, "", false
	}
	s, err := a.Store.GetSession(r.Context(), p.TenantID, sessionID)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "session not found")
		return p, contracts.Session{}, "", false
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get session: "+err.Error())
		return p, contracts.Session{}, "", false
	}
	role := a.sessionRoleForPrincipal(r, p, s)
	if role == "" {
		writeErr(w, http.StatusForbidden, "no access to this session")
		return p, contracts.Session{}, "", false
	}
	if !roleAllows(role, level) {
		writeErr(w, http.StatusForbidden, "insufficient session role")
		return p, contracts.Session{}, "", false
	}
	return p, s, role, true
}

// checkSessionAccess is the non-writing variant of sessionAccessByID used by
// internal helpers that return errors to their callers.
func (a *API) checkSessionAccess(r *http.Request, p auth.Principal, sessionID string, level accessLevel) (contracts.Session, string, error) {
	if level >= accessWrite && !canWrite(p.Role) {
		return contracts.Session{}, "", newAPIError(http.StatusForbidden, "read-only role")
	}
	s, err := a.Store.GetSession(r.Context(), p.TenantID, sessionID)
	if errors.Is(err, store.ErrNotFound) {
		return contracts.Session{}, "", newAPIError(http.StatusNotFound, "session not found")
	}
	if err != nil {
		return contracts.Session{}, "", newAPIError(http.StatusInternalServerError, "get session: "+err.Error())
	}
	role := a.sessionRoleForPrincipal(r, p, s)
	if role == "" {
		return contracts.Session{}, "", newAPIError(http.StatusForbidden, "no access to this session")
	}
	if !roleAllows(role, level) {
		return contracts.Session{}, "", newAPIError(http.StatusForbidden, "insufficient session role")
	}
	return s, role, nil
}

// canManageWorkspace reports whether the caller may rename/delete a workspace.
func (a *API) canManageWorkspace(p auth.Principal, ws contracts.Workspace) bool {
	return canManage(p.Role) || ws.OwnerID == p.UserID
}
