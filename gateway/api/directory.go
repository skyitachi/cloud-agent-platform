package api

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"gateway/auth"
	"gateway/contracts"
	"gateway/directory"
	"gateway/store"
)

var errLastOwner = errors.New("cannot remove or demote the last owner")

// TenantMiddleware lets a caller switch to another tenant they belong to via
// X-Tenant-ID. The auth key identifies the user; membership decides the role.
func (a *API) TenantMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, ok := auth.PrincipalFrom(r.Context())
		if !ok || a.Directory == nil {
			next.ServeHTTP(w, r)
			return
		}
		tid := strings.TrimSpace(r.Header.Get("X-Tenant-ID"))
		if tid == "" {
			// EventSource cannot set headers; the UI appends tenant_id to the
			// SSE URL instead.
			tid = strings.TrimSpace(r.URL.Query().Get("tenant_id"))
		}
		if tid != "" && tid != p.TenantID {
			role, err := a.Directory.GetMembership(r.Context(), tid, p.UserID)
			if err != nil {
				writeErr(w, http.StatusForbidden, "not a member of this tenant")
				return
			}
			p.TenantID = tid
			p.Role = role
			r = r.WithContext(auth.WithPrincipal(r.Context(), p))
		}
		next.ServeHTTP(w, r)
	})
}

func canWrite(role string) bool  { return role != "viewer" }
func canManage(role string) bool { return role == "owner" || role == "admin" }

func (a *API) me(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if a.Directory == nil {
		writeErr(w, http.StatusServiceUnavailable, "directory unavailable")
		return
	}
	user, err := a.Directory.GetUser(r.Context(), p.UserID)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "user not found")
		return
	} else if err != nil {
		writeErr(w, http.StatusInternalServerError, "get user: "+err.Error())
		return
	}
	tenant, err := a.Directory.GetTenant(r.Context(), p.TenantID)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "tenant not found")
		return
	} else if err != nil {
		writeErr(w, http.StatusInternalServerError, "get tenant: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"user": user, "tenant": tenant, "role": p.Role})
}

func (a *API) listTenants(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	tenants, err := a.Directory.ListTenantsForUser(r.Context(), p.UserID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list tenants: "+err.Error())
		return
	}
	if tenants == nil {
		tenants = []contracts.Tenant{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"tenants": tenants})
}

func (a *API) listAgents(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	agents, err := a.Directory.ListAgents(r.Context(), p.TenantID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list agents: "+err.Error())
		return
	}
	if agents == nil {
		agents = []contracts.Agent{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"agents": agents})
}

func (a *API) listSessions(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	sessions, err := a.Store.ListSessions(r.Context(), p.TenantID, 200)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list sessions: "+err.Error())
		return
	}
	wid := strings.TrimSpace(r.URL.Query().Get("workspace_id"))
	includeArchived := r.URL.Query().Get("include_archived") == "1"
	filtered := make([]contracts.Session, 0, len(sessions))
	for _, s := range sessions {
		if s.Status == contracts.SessionArchived && !includeArchived {
			continue
		}
		if wid != "" && s.WorkspaceID != wid {
			continue
		}
		if a.sessionRoleForPrincipal(r, p, s) == "" {
			continue
		}
		filtered = append(filtered, s)
	}
	sessions = filtered
	if sessions == nil {
		sessions = []contracts.Session{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"sessions": sessions})
}

func (a *API) createFeishuCode(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canWrite(p.Role) {
		writeErr(w, http.StatusForbidden, "read-only role")
		return
	}
	code := "bind-" + store.NewID()[:12]
	expiresAt := time.Now().UTC().Add(10 * time.Minute)
	if err := a.Directory.CreateBindingCode(r.Context(), code, p.TenantID, p.UserID, "feishu", expiresAt); err != nil {
		writeErr(w, http.StatusInternalServerError, "create binding code: "+err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"code": code, "expires_at": expiresAt, "provider": "feishu",
	})
}

func (a *API) listMembers(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	id := r.PathValue("id")
	if id != p.TenantID {
		writeErr(w, http.StatusForbidden, "switch to this tenant first")
		return
	}
	members, err := a.Directory.ListMembers(r.Context(), id)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list members: "+err.Error())
		return
	}
	if members == nil {
		members = []contracts.Member{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"members": members})
}

type memberRequest struct {
	Email       string `json:"email"`
	DisplayName string `json:"display_name"`
	Role        string `json:"role"`
}

func (a *API) addMember(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canManage(p.Role) {
		writeErr(w, http.StatusForbidden, "owner or admin required")
		return
	}
	id := r.PathValue("id")
	if id != p.TenantID {
		writeErr(w, http.StatusForbidden, "switch to this tenant first")
		return
	}

	var req memberRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	email := strings.TrimSpace(req.Email)
	if email == "" {
		writeErr(w, http.StatusBadRequest, "email is required")
		return
	}
	role := strings.TrimSpace(req.Role)
	if role == "" {
		role = "member"
	}
	if !directory.ValidRole(role) {
		writeErr(w, http.StatusBadRequest, "invalid role")
		return
	}
	displayName := strings.TrimSpace(req.DisplayName)
	if displayName == "" {
		displayName = strings.Split(email, "@")[0]
	}

	user, err := a.Directory.EnsureUser(r.Context(), id, email, displayName)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "ensure user: "+err.Error())
		return
	}
	if err := a.Directory.AddMember(r.Context(), id, user.ID, role); err != nil {
		writeErr(w, http.StatusInternalServerError, "add member: "+err.Error())
		return
	}
	a.audit(r, p, "tenant.member.add", id, map[string]any{"user_id": user.ID, "role": role})
	writeJSON(w, http.StatusCreated, map[string]any{"user": user, "role": role})
}

func (a *API) updateMember(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canManage(p.Role) {
		writeErr(w, http.StatusForbidden, "owner or admin required")
		return
	}
	id := r.PathValue("id")
	if id != p.TenantID {
		writeErr(w, http.StatusForbidden, "switch to this tenant first")
		return
	}
	userID := r.PathValue("userId")

	var req memberRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	role := strings.TrimSpace(req.Role)
	if !directory.ValidRole(role) {
		writeErr(w, http.StatusBadRequest, "invalid role")
		return
	}
	if err := a.guardLastOwner(r, id, userID, role); err != nil {
		writeErr(w, http.StatusConflict, err.Error())
		return
	}
	if err := a.Directory.UpdateMemberRole(r.Context(), id, userID, role); err != nil {
		writeMemberError(w, err, "update member")
		return
	}
	a.audit(r, p, "tenant.member.update", id, map[string]any{"user_id": userID, "role": role})
	writeJSON(w, http.StatusOK, map[string]any{"user_id": userID, "role": role})
}

func (a *API) removeMember(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canManage(p.Role) {
		writeErr(w, http.StatusForbidden, "owner or admin required")
		return
	}
	id := r.PathValue("id")
	if id != p.TenantID {
		writeErr(w, http.StatusForbidden, "switch to this tenant first")
		return
	}
	userID := r.PathValue("userId")
	if userID == p.UserID {
		writeErr(w, http.StatusConflict, "cannot remove yourself")
		return
	}
	if err := a.guardLastOwner(r, id, userID, ""); err != nil {
		writeErr(w, http.StatusConflict, err.Error())
		return
	}
	if err := a.Directory.RemoveMember(r.Context(), id, userID); err != nil {
		writeMemberError(w, err, "remove member")
		return
	}
	a.audit(r, p, "tenant.member.remove", id, map[string]any{"user_id": userID})
	writeJSON(w, http.StatusOK, map[string]any{"status": "removed", "user_id": userID})
}

// guardLastOwner rejects demoting/removing the only owner.
func (a *API) guardLastOwner(r *http.Request, tenantID, userID, newRole string) error {
	if newRole == "owner" {
		return nil
	}
	members, err := a.Directory.ListMembers(r.Context(), tenantID)
	if err != nil {
		return err
	}
	owners := 0
	isOwner := false
	for _, m := range members {
		if m.Role == "owner" {
			owners++
			if m.UserID == userID {
				isOwner = true
			}
		}
	}
	if isOwner && owners <= 1 {
		return errLastOwner
	}
	return nil
}

func writeMemberError(w http.ResponseWriter, err error, action string) {
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "member not found")
		return
	}
	writeErr(w, http.StatusInternalServerError, action+": "+err.Error())
}
