package workspace

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"gateway/contracts"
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

	// Optional staging upload limits. Defaults apply when zero.
	Staging               *Staging
	MaxBlobBytes          int64
	MaxTurnStagingBytes   int64
	MaxTenantStagingBytes int64

	// Direct object-storage offload via presigned URLs. Enabled automatically
	// when Store implements BlobPresigner unless DisablePresign is true.
	DisablePresign bool
	PresignTTL     time.Duration

	mu            sync.Mutex
	manifestCache map[string]map[string]struct{}
	manifestOrder []string
}

const (
	maxCachedManifests = 256
	maxPresignBatch    = 500
	defaultPresignTTL  = 15 * time.Minute
)

func (h *InternalHandler) stagingTracker() *Staging {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.Staging == nil {
		h.Staging = NewStaging()
	}
	return h.Staging
}

type quotaReader struct {
	r        io.Reader
	max, n   int64
	exceeded bool
}

func (q *quotaReader) Read(p []byte) (int, error) {
	if q.exceeded {
		return 0, errors.New("upload quota exceeded")
	}
	remaining := q.max - q.n
	if remaining < 0 {
		remaining = 0
	}
	if int64(len(p)) > remaining+1 {
		p = p[:remaining+1]
	}
	n, err := q.r.Read(p)
	q.n += int64(n)
	if q.n > q.max {
		q.exceeded = true
		return n, errors.New("upload quota exceeded")
	}
	return n, err
}

func (h *InternalHandler) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /internal/workspaces/{id}/manifest", h.manifest)
	mux.HandleFunc("POST /internal/workspaces/{id}/blobs/presign-get", h.presignGet)
	mux.HandleFunc("POST /internal/workspaces/{id}/blobs/presign-put", h.presignPut)
	mux.HandleFunc("HEAD /internal/workspaces/{id}/blobs/{sha}", h.headBlob)
	mux.HandleFunc("GET /internal/workspaces/{id}/blobs/{sha}", h.getBlob)
	mux.HandleFunc("PUT /internal/workspaces/{id}/blobs/{sha}", h.putBlob)
	return mux
}

func (h *InternalHandler) presigner() (BlobPresigner, time.Duration, bool) {
	if h.DisablePresign || h.Store == nil {
		return nil, 0, false
	}
	p, ok := h.Store.(BlobPresigner)
	if !ok {
		return nil, 0, false
	}
	ttl := h.PresignTTL
	if ttl <= 0 {
		ttl = defaultPresignTTL
	}
	return p, ttl, true
}

type syncAuth struct {
	tenantID    string
	workspaceID string
	sessionID   string
	turnID      string
	workspace   contracts.Workspace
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
	if err != nil || claims.Scope != llmproxy.ScopeWorkspace {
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
	expectedWorkspaceID := sess.WorkspaceID
	if strings.TrimSpace(claims.TurnID) != "" {
		if turn, terr := h.State.GetTurn(r.Context(), claims.TenantID, claims.TurnID); terr == nil &&
			turn.SessionID == sess.ID && strings.TrimSpace(turn.ExecutionActorID) != "" {
			if act, aerr := h.State.GetActor(r.Context(), claims.TenantID, turn.ExecutionActorID); aerr == nil &&
				strings.TrimSpace(act.WorkspaceID) != "" {
				expectedWorkspaceID = act.WorkspaceID
			}
		}
	}
	if expectedWorkspaceID != workspaceID {
		http.Error(w, "session does not belong to workspace", http.StatusForbidden)
		return a, false
	}
	a = syncAuth{tenantID: claims.TenantID, workspaceID: workspaceID, sessionID: claims.SessionID, turnID: claims.TurnID, workspace: ws}
	return a, true
}

// blobVisible reports whether sha is referenced by the workspace's current
// committed manifest. Blobs are content-addressed inside a tenant, so without
// this check one workspace could read another workspace's blob by guessing its
// sha256.
//
// Committed snapshots are immutable by ID, so we cache snapshotID -> sha set
// in memory to avoid O(N) DB + S3 manifest fetches and O(N^2) linear scans
// during multi-file workspace hydration.
func (h *InternalHandler) blobVisible(ctx context.Context, a syncAuth, sha string) (bool, error) {
	snapID := a.workspace.CurrentSnapshotID
	if snapID == "" {
		return false, nil
	}
	cacheKey := a.tenantID + ":" + snapID
	h.mu.Lock()
	if shas, ok := h.manifestCache[cacheKey]; ok {
		h.mu.Unlock()
		_, found := shas[sha]
		return found, nil
	}
	h.mu.Unlock()

	snap, err := h.State.GetWorkspaceSnapshot(ctx, a.tenantID, snapID)
	if errors.Is(err, store.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	m, err := h.Store.GetManifest(ctx, snap.ManifestURI)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	shas := make(map[string]struct{}, len(m.Entries))
	for _, e := range m.Entries {
		if e.Type == "file" && e.SHA256 != "" {
			shas[e.SHA256] = struct{}{}
		}
	}

	h.mu.Lock()
	if h.manifestCache == nil {
		h.manifestCache = make(map[string]map[string]struct{})
	}
	if _, exists := h.manifestCache[cacheKey]; !exists {
		if len(h.manifestOrder) >= maxCachedManifests {
			evict := h.manifestOrder[0]
			h.manifestOrder = h.manifestOrder[1:]
			delete(h.manifestCache, evict)
		}
		h.manifestCache[cacheKey] = shas
		h.manifestOrder = append(h.manifestOrder, cacheKey)
	}
	h.mu.Unlock()

	_, found := shas[sha]
	return found, nil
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
	visible, err := h.blobVisible(r.Context(), a, sha)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !visible {
		http.Error(w, "not found", http.StatusNotFound)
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
	visible, err := h.blobVisible(r.Context(), a, sha)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !visible {
		http.Error(w, "not found", http.StatusNotFound)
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
	// If the content already exists in the tenant pool, no new write/quota is
	// consumed; the manifest commit is what makes it readable.
	if exists, err := h.Store.HasBlob(r.Context(), a.tenantID, sha); err == nil && exists {
		w.WriteHeader(http.StatusCreated)
		return
	}
	maxBlob := h.MaxBlobBytes
	if maxBlob <= 0 {
		maxBlob = 100 << 20
	}
	maxTurn := h.MaxTurnStagingBytes
	if maxTurn <= 0 {
		maxTurn = 512 << 20
	}
	maxTenant := h.MaxTenantStagingBytes
	if maxTenant <= 0 {
		maxTenant = 2 << 30
	}
	staging := h.stagingTracker()
	turnUsed, wsUsed, tenantUsed := staging.Usage(a.turnID, a.tenantID, a.workspaceID)
	limit := maxBlob
	if left := maxTurn - turnUsed; left < limit {
		limit = left
	}
	if left := maxTenant - tenantUsed; left < limit {
		limit = left
	}
	if q := a.workspace.QuotaBytes; q > 0 {
		if left := q - a.workspace.UsedBytes - wsUsed; left < limit {
			limit = left
		}
	}
	if limit <= 0 {
		http.Error(w, "workspace upload staging quota exceeded", http.StatusRequestEntityTooLarge)
		return
	}
	qr := &quotaReader{r: r.Body, max: limit}
	if err := h.Store.PutBlob(r.Context(), a.tenantID, sha, qr); err != nil {
		if qr.exceeded {
			http.Error(w, "blob exceeds upload quota", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	staging.Record(a.turnID, a.tenantID, a.workspaceID, sha, qr.n)
	w.WriteHeader(http.StatusCreated)
}

type presignGetRequest struct {
	SHAs []string `json:"shas"`
}

type presignGetResponse struct {
	Supported bool              `json:"supported"`
	URLs      map[string]string `json:"urls,omitempty"`
}

func (h *InternalHandler) presignGet(w http.ResponseWriter, r *http.Request) {
	a, ok := h.authorize(w, r, r.PathValue("id"))
	if !ok {
		return
	}
	presigner, ttl, supported := h.presigner()
	if !supported {
		writeJSON(w, http.StatusOK, presignGetResponse{Supported: false})
		return
	}
	var req presignGetRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if len(req.SHAs) > maxPresignBatch {
		writeErr(w, http.StatusBadRequest, "too many shas in presign request")
		return
	}
	urls := make(map[string]string, len(req.SHAs))
	for _, sha := range req.SHAs {
		if _, dup := urls[sha]; dup {
			continue
		}
		if !shaRe.MatchString(sha) {
			writeErr(w, http.StatusBadRequest, "invalid sha")
			return
		}
		visible, err := h.blobVisible(r.Context(), a, sha)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		if !visible {
			writeErr(w, http.StatusNotFound, "not found")
			return
		}
		u, err := presigner.PresignGetBlob(r.Context(), a.tenantID, sha, ttl)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "presign get: "+err.Error())
			return
		}
		urls[sha] = u
	}
	writeJSON(w, http.StatusOK, presignGetResponse{Supported: true, URLs: urls})
}

type presignPutItem struct {
	SHA  string `json:"sha"`
	Size int64  `json:"size"`
}

type presignPutRequest struct {
	Blobs []presignPutItem `json:"blobs"`
}

type presignPutResponse struct {
	Supported bool              `json:"supported"`
	URLs      map[string]string `json:"urls,omitempty"`
	Existing  []string          `json:"existing,omitempty"`
}

func (h *InternalHandler) presignPut(w http.ResponseWriter, r *http.Request) {
	a, ok := h.authorize(w, r, r.PathValue("id"))
	if !ok {
		return
	}
	presigner, ttl, supported := h.presigner()
	if !supported {
		writeJSON(w, http.StatusOK, presignPutResponse{Supported: false})
		return
	}
	var req presignPutRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if len(req.Blobs) > maxPresignBatch {
		writeErr(w, http.StatusBadRequest, "too many blobs in presign request")
		return
	}
	maxBlob := h.MaxBlobBytes
	if maxBlob <= 0 {
		maxBlob = 100 << 20
	}
	maxTurn := h.MaxTurnStagingBytes
	if maxTurn <= 0 {
		maxTurn = 512 << 20
	}
	maxTenant := h.MaxTenantStagingBytes
	if maxTenant <= 0 {
		maxTenant = 2 << 30
	}
	staging := h.stagingTracker()
	urls := make(map[string]string, len(req.Blobs))
	existing := make([]string, 0)
	seen := make(map[string]struct{}, len(req.Blobs))

	for _, item := range req.Blobs {
		if _, dup := seen[item.SHA]; dup {
			continue
		}
		seen[item.SHA] = struct{}{}
		if !shaRe.MatchString(item.SHA) || item.Size < 0 {
			writeErr(w, http.StatusBadRequest, "invalid blob spec")
			return
		}
		if exists, err := h.Store.HasBlob(r.Context(), a.tenantID, item.SHA); err == nil && exists {
			existing = append(existing, item.SHA)
			continue
		}
		if item.Size > maxBlob {
			writeErr(w, http.StatusRequestEntityTooLarge, "blob exceeds upload quota")
			return
		}
		turnUsed, wsUsed, tenantUsed := staging.Usage(a.turnID, a.tenantID, a.workspaceID)
		if turnUsed+item.Size > maxTurn || tenantUsed+item.Size > maxTenant {
			writeErr(w, http.StatusRequestEntityTooLarge, "workspace upload staging quota exceeded")
			return
		}
		if q := a.workspace.QuotaBytes; q > 0 && a.workspace.UsedBytes+wsUsed+item.Size > q {
			writeErr(w, http.StatusRequestEntityTooLarge, "workspace upload staging quota exceeded")
			return
		}
		u, err := presigner.PresignPutBlob(r.Context(), a.tenantID, item.SHA, ttl)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "presign put: "+err.Error())
			return
		}
		staging.Record(a.turnID, a.tenantID, a.workspaceID, item.SHA, item.Size)
		urls[item.SHA] = u
	}
	writeJSON(w, http.StatusOK, presignPutResponse{
		Supported: true,
		URLs:      urls,
		Existing:  existing,
	})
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
