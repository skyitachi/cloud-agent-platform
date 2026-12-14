package workspace

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"gateway/llmproxy"
	"gateway/store"
)

// InternalHandler exposes the manifest/blob sync endpoints used by the
// sandbox runtime. Requests carry a per-turn bearer token issued by the
// gateway; the token is bound to a session whose workspace must match the URL.
type InternalHandler struct {
	Store  Store
	State  store.Store
	Issuer *llmproxy.Issuer
}

func (h *InternalHandler) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /internal/workspaces/{id}/manifest", h.manifest)
	mux.HandleFunc("HEAD /internal/workspaces/{id}/blobs/{sha}", h.headBlob)
	mux.HandleFunc("GET /internal/workspaces/{id}/blobs/{sha}", h.getBlob)
	mux.HandleFunc("PUT /internal/workspaces/{id}/blobs/{sha}", h.putBlob)
	return mux
}

type syncAuth struct {
	tenantID    string
	workspaceID string
	sessionID   string
}

func (h *InternalHandler) authorize(w http.ResponseWriter, r *http.Request, workspaceID string) (syncAuth, bool) {
	var a syncAuth
	token := ""
	if v := r.Header.Get("Authorization"); strings.HasPrefix(v, "Bearer ") {
		token = strings.TrimSpace(strings.TrimPrefix(v, "Bearer "))
	}
	if token == "" || h.Issuer == nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return a, false
	}
	claims, err := h.Issuer.Validate(token)
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return a, false
	}
	ws, err := h.State.GetWorkspace(r.Context(), claims.TenantID, workspaceID)
	if err != nil {
		http.Error(w, "workspace not found", http.StatusNotFound)
		return a, false
	}
	if ws.TenantID != claims.TenantID {
		http.Error(w, "forbidden", http.StatusForbidden)
		return a, false
	}
	sess, err := h.State.GetSession(r.Context(), claims.TenantID, claims.SessionID)
	if err != nil {
		http.Error(w, "session not found", http.StatusNotFound)
		return a, false
	}
	if sess.WorkspaceID != workspaceID {
		http.Error(w, "session does not belong to workspace", http.StatusForbidden)
		return a, false
	}
	a = syncAuth{tenantID: claims.TenantID, workspaceID: workspaceID, sessionID: claims.SessionID}
	return a, true
}

func (h *InternalHandler) manifest(w http.ResponseWriter, r *http.Request) {
	a, ok := h.authorize(w, r, r.PathValue("id"))
	if !ok {
		return
	}
	ws, err := h.State.GetWorkspace(r.Context(), a.tenantID, a.workspaceID)
	if err != nil {
		writeErr(w, http.StatusNotFound, "workspace not found")
		return
	}
	m := Manifest{WorkspaceID: ws.ID, Entries: []Entry{}}
	if ws.CurrentSnapshotID != "" {
		snap, err := h.State.GetWorkspaceSnapshot(r.Context(), a.tenantID, ws.CurrentSnapshotID)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "snapshot: "+err.Error())
			return
		}
		m, err = h.Store.GetManifest(r.Context(), snap.ManifestURI)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "manifest: "+err.Error())
			return
		}
		if m.Entries == nil {
			m.Entries = []Entry{}
		}
	}
	writeJSON(w, http.StatusOK, m)
}

func (h *InternalHandler) headBlob(w http.ResponseWriter, r *http.Request) {
	a, ok := h.authorize(w, r, r.PathValue("id"))
	if !ok {
		return
	}
	sha := r.PathValue("sha")
	if !shaRe.MatchString(sha) {
		http.Error(w, "invalid sha", http.StatusBadRequest)
		return
	}
	found, err := h.Store.HasBlob(r.Context(), a.tenantID, sha)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !found {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (h *InternalHandler) getBlob(w http.ResponseWriter, r *http.Request) {
	a, ok := h.authorize(w, r, r.PathValue("id"))
	if !ok {
		return
	}
	sha := r.PathValue("sha")
	if !shaRe.MatchString(sha) {
		http.Error(w, "invalid sha", http.StatusBadRequest)
		return
	}
	rc, size, err := h.Store.OpenBlob(r.Context(), a.tenantID, sha)
	if errors.Is(err, ErrNotFound) {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer rc.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", jsonNumber(size))
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, rc)
}

func (h *InternalHandler) putBlob(w http.ResponseWriter, r *http.Request) {
	a, ok := h.authorize(w, r, r.PathValue("id"))
	if !ok {
		return
	}
	sha := r.PathValue("sha")
	if !shaRe.MatchString(sha) {
		http.Error(w, "invalid sha", http.StatusBadRequest)
		return
	}
	if err := h.Store.PutBlob(r.Context(), a.tenantID, sha, io.LimitReader(r.Body, 512<<20)); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func jsonNumber(n int64) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
