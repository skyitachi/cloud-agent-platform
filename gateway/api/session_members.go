package api

import (
	"errors"
	"net/http"
	"strings"

	"gateway/contracts"
	"gateway/directory"
	"gateway/store"
)

var errLastSessionOwner = errors.New("cannot remove or demote the last session owner")

func (a *API) listSessionMembers(w http.ResponseWriter, r *http.Request) {
	p, sess, _, ok := a.sessionAccess(w, r, r.PathValue("id"), accessRead)
	if !ok {
		return
	}
	if a.Directory == nil {
		writeErr(w, http.StatusServiceUnavailable, "directory unavailable")
		return
	}
	members, err := a.Directory.ListSessionMembers(r.Context(), p.TenantID, sess.ID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list session members: "+err.Error())
		return
	}
	if members == nil {
		members = []contracts.SessionMember{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"members": members})
}

type sessionMemberRequest struct {
	UserID      string `json:"user_id"`
	Email       string `json:"email"`
	DisplayName string `json:"display_name"`
	Role        string `json:"role"`
}

func (a *API) addSessionMember(w http.ResponseWriter, r *http.Request) {
	p, sess, _, ok := a.sessionAccess(w, r, r.PathValue("id"), accessManage)
	if !ok {
		return
	}
	if a.Directory == nil {
		writeErr(w, http.StatusServiceUnavailable, "directory unavailable")
		return
	}
	var req sessionMemberRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	role := strings.TrimSpace(req.Role)
	if role == "" {
		role = "editor"
	}
	if !directory.ValidSessionRole(role) {
		writeErr(w, http.StatusBadRequest, "invalid session role")
		return
	}

	var userID string
	if id := strings.TrimSpace(req.UserID); id != "" {
		u, err := a.Directory.GetUser(r.Context(), id)
		if errors.Is(err, store.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "user not found")
			return
		}
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "get user: "+err.Error())
			return
		}
		userID = u.ID
		if _, err := a.Directory.GetMembership(r.Context(), p.TenantID, userID); errors.Is(err, store.ErrNotFound) {
			writeErr(w, http.StatusBadRequest, "user is not a member of this tenant")
			return
		} else if err != nil {
			writeErr(w, http.StatusInternalServerError, "membership: "+err.Error())
			return
		}
	} else {
		email := strings.TrimSpace(req.Email)
		if email == "" {
			writeErr(w, http.StatusBadRequest, "email or user_id is required")
			return
		}
		displayName := strings.TrimSpace(req.DisplayName)
		if displayName == "" {
			displayName = strings.Split(email, "@")[0]
		}
		u, err := a.Directory.EnsureUser(r.Context(), p.TenantID, email, displayName)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "ensure user: "+err.Error())
			return
		}
		userID = u.ID
		// Make sure a directly-invited user is at least a tenant member.
		if _, err := a.Directory.GetMembership(r.Context(), p.TenantID, userID); errors.Is(err, store.ErrNotFound) {
			if err := a.Directory.AddMember(r.Context(), p.TenantID, userID, "member"); err != nil {
				writeErr(w, http.StatusInternalServerError, "add tenant member: "+err.Error())
				return
			}
		}
	}

	// Never demote the only session owner.
	if oldRole, err := a.Directory.GetSessionMemberRole(r.Context(), p.TenantID, sess.ID, userID); err == nil && oldRole == "owner" && role != "owner" {
		if err := a.guardLastSessionOwner(r, p.TenantID, sess.ID, userID, role); err != nil {
			writeErr(w, http.StatusConflict, err.Error())
			return
		}
	}

	member := contracts.SessionMember{
		TenantID: p.TenantID, SessionID: sess.ID, UserID: userID, Role: role,
	}
	if err := a.Directory.UpsertSessionMember(r.Context(), member); err != nil {
		writeErr(w, http.StatusInternalServerError, "add session member: "+err.Error())
		return
	}
	// Re-read to include user display fields.
	if list, err := a.Directory.ListSessionMembers(r.Context(), p.TenantID, sess.ID); err == nil {
		for _, m := range list {
			if m.UserID == userID {
				member = m
				break
			}
		}
	}
	a.audit(r, p, "session.member.upsert", sess.ID, map[string]any{"user_id": userID, "role": role})
	writeJSON(w, http.StatusCreated, map[string]any{"member": member})
}

func (a *API) removeSessionMember(w http.ResponseWriter, r *http.Request) {
	p, sess, _, ok := a.sessionAccess(w, r, r.PathValue("id"), accessManage)
	if !ok {
		return
	}
	if a.Directory == nil {
		writeErr(w, http.StatusServiceUnavailable, "directory unavailable")
		return
	}
	userID := r.PathValue("userId")
	if err := a.guardLastSessionOwner(r, p.TenantID, sess.ID, userID, ""); err != nil {
		writeErr(w, http.StatusConflict, err.Error())
		return
	}
	if err := a.Directory.RemoveSessionMember(r.Context(), p.TenantID, sess.ID, userID); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "session member not found")
			return
		}
		writeErr(w, http.StatusInternalServerError, "remove session member: "+err.Error())
		return
	}
	a.audit(r, p, "session.member.remove", sess.ID, map[string]any{"user_id": userID})
	writeJSON(w, http.StatusOK, map[string]any{"status": "removed", "user_id": userID})
}

func (a *API) guardLastSessionOwner(r *http.Request, tenantID, sessionID, userID, newRole string) error {
	if newRole == "owner" {
		return nil
	}
	members, err := a.Directory.ListSessionMembers(r.Context(), tenantID, sessionID)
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
		return errLastSessionOwner
	}
	return nil
}
