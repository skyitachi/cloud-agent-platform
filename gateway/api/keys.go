package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
	"time"

	"gateway/auth"
	"gateway/contracts"
	"gateway/store"
)

func hashAPIKey(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func newPersonalAPIKey() (raw, prefix string) {
	raw = "ccsk_" + store.NewID() + store.NewID()
	prefix = raw[:12]
	return raw, prefix
}

func (a *API) createAPIKey(ctx context.Context, tenantID, userID, name string) (string, contracts.UserAPIKey, error) {
	raw, prefix := newPersonalAPIKey()
	key := contracts.UserAPIKey{
		ID:        "key_" + store.NewID()[:16],
		TenantID:  tenantID,
		UserID:    userID,
		Name:      strings.TrimSpace(name),
		KeyPrefix: prefix,
		CreatedAt: time.Now().UTC(),
	}
	if err := a.Directory.CreateUserAPIKey(ctx, key, hashAPIKey(raw)); err != nil {
		return "", contracts.UserAPIKey{}, err
	}
	return raw, key, nil
}

func (a *API) listMyKeys(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if a.Directory == nil {
		writeErr(w, http.StatusServiceUnavailable, "directory unavailable")
		return
	}
	keys, err := a.Directory.ListUserAPIKeys(r.Context(), p.TenantID, p.UserID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list keys: "+err.Error())
		return
	}
	if keys == nil {
		keys = []contracts.UserAPIKey{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"keys": keys})
}

func (a *API) createMyKey(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if a.Directory == nil {
		writeErr(w, http.StatusServiceUnavailable, "directory unavailable")
		return
	}
	var req struct {
		Name string `json:"name"`
	}
	_ = decodeJSON(w, r, &req)
	raw, key, err := a.createAPIKey(r.Context(), p.TenantID, p.UserID, req.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "create key: "+err.Error())
		return
	}
	a.audit(r, p, "key.create", key.ID, map[string]any{"user_id": p.UserID, "name": key.Name, "self": true})
	writeJSON(w, http.StatusCreated, map[string]any{"api_key": raw, "key": key})
}

func (a *API) revokeMyKey(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if a.Directory == nil {
		writeErr(w, http.StatusServiceUnavailable, "directory unavailable")
		return
	}
	keyID := r.PathValue("id")
	if err := a.Directory.RevokeUserAPIKey(r.Context(), p.TenantID, p.UserID, keyID); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "key not found")
			return
		}
		writeErr(w, http.StatusInternalServerError, "revoke key: "+err.Error())
		return
	}
	a.audit(r, p, "key.revoke", keyID, nil)
	writeJSON(w, http.StatusOK, map[string]any{"status": "revoked", "key_id": keyID})
}

// createMemberKey lets tenant owners/admins issue a personal API key for a
// member so they can log in to the Web UI as themselves.
func (a *API) createMemberKey(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canManage(p.Role) {
		writeErr(w, http.StatusForbidden, "owner or admin required")
		return
	}
	if a.Directory == nil {
		writeErr(w, http.StatusServiceUnavailable, "directory unavailable")
		return
	}
	tenantID := r.PathValue("id")
	if tenantID != p.TenantID {
		writeErr(w, http.StatusForbidden, "switch to this tenant first")
		return
	}
	userID := r.PathValue("userId")
	if _, err := a.Directory.GetMembership(r.Context(), tenantID, userID); errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "member not found")
		return
	} else if err != nil {
		writeErr(w, http.StatusInternalServerError, "membership: "+err.Error())
		return
	}
	var req struct {
		Name string `json:"name"`
	}
	_ = decodeJSON(w, r, &req)
	raw, key, err := a.createAPIKey(r.Context(), tenantID, userID, req.Name)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "create key: "+err.Error())
		return
	}
	a.audit(r, p, "key.create", key.ID, map[string]any{"user_id": userID, "name": key.Name})
	writeJSON(w, http.StatusCreated, map[string]any{"api_key": raw, "key": key})
}
