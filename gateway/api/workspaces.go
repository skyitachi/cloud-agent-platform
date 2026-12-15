package api

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"gateway/auth"
	"gateway/contracts"
	"gateway/store"
	"gateway/workspace"
)

var slugRe = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

func (a *API) requireWorkspaces(w http.ResponseWriter) bool {
	if a.Workspaces == nil {
		writeErr(w, http.StatusServiceUnavailable, "workspace store unavailable")
		return false
	}
	return true
}

func (a *API) workspaceAccess(w http.ResponseWriter, r *http.Request, write bool) (auth.Principal, contracts.Workspace, bool) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return p, contracts.Workspace{}, false
	}
	if write && !canWrite(p.Role) {
		writeErr(w, http.StatusForbidden, "read-only role")
		return p, contracts.Workspace{}, false
	}
	id := r.PathValue("id")
	ws, err := a.Store.GetWorkspace(r.Context(), p.TenantID, id)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "workspace not found")
		return p, contracts.Workspace{}, false
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get workspace: "+err.Error())
		return p, contracts.Workspace{}, false
	}
	return p, ws, true
}

func (a *API) listWorkspaces(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	// Every tenant/user has a default workspace so a new chat always works.
	if _, err := a.Store.EnsureDefaultWorkspace(r.Context(), p.TenantID, p.UserID); err != nil {
		writeErr(w, http.StatusInternalServerError, "default workspace: "+err.Error())
		return
	}
	workspaces, err := a.Store.ListWorkspaces(r.Context(), p.TenantID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list workspaces: "+err.Error())
		return
	}
	if workspaces == nil {
		workspaces = []contracts.Workspace{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"workspaces": workspaces})
}

type workspaceRequest struct {
	Name       string `json:"name"`
	Slug       string `json:"slug"`
	QuotaBytes int64  `json:"quota_bytes"`
}

func (a *API) createWorkspace(w http.ResponseWriter, r *http.Request) {
	p, ok := auth.PrincipalFrom(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !canWrite(p.Role) {
		writeErr(w, http.StatusForbidden, "read-only role")
		return
	}
	var req workspaceRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		writeErr(w, http.StatusBadRequest, "name is required")
		return
	}
	id := "ws_" + store.NewID()[:16]
	slug := strings.ToLower(strings.TrimSpace(req.Slug))
	if slug == "" {
		slug = "ws-" + strings.TrimPrefix(id, "ws_")[:8]
	}
	if !slugRe.MatchString(slug) {
		writeErr(w, http.StatusBadRequest, "slug must match [a-z0-9][a-z0-9-]{0,62}")
		return
	}
	quota := req.QuotaBytes
	if quota <= 0 {
		quota = 2 << 30
	}
	now := a.now()
	ws := contracts.Workspace{
		ID: id, TenantID: p.TenantID, OwnerID: p.UserID,
		Name: name, Slug: slug, Status: "active",
		QuotaBytes: quota, CreatedAt: now, UpdatedAt: now,
	}
	if err := a.Store.CreateWorkspace(r.Context(), ws); err != nil {
		if errors.Is(err, store.ErrConflict) {
			writeErr(w, http.StatusConflict, "workspace slug already exists")
			return
		}
		writeErr(w, http.StatusInternalServerError, "create workspace: "+err.Error())
		return
	}
	a.audit(r, p, "workspace.create", ws.ID, map[string]any{"name": name, "slug": slug})
	writeJSON(w, http.StatusCreated, map[string]any{"workspace": ws})
}

func (a *API) getWorkspace(w http.ResponseWriter, r *http.Request) {
	_, ws, ok := a.workspaceAccess(w, r, false)
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workspace": ws})
}

func (a *API) updateWorkspace(w http.ResponseWriter, r *http.Request) {
	p, ws, ok := a.workspaceAccess(w, r, true)
	if !ok {
		return
	}
	if !a.canManageWorkspace(p, ws) {
		writeErr(w, http.StatusForbidden, "only the owner, admin or workspace owner can edit")
		return
	}
	var req workspaceRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if name := strings.TrimSpace(req.Name); name != "" {
		if err := a.Store.UpdateWorkspaceName(r.Context(), ws.TenantID, ws.ID, name); err != nil {
			writeErr(w, http.StatusInternalServerError, "update workspace: "+err.Error())
			return
		}
		ws.Name = name
		a.audit(r, p, "workspace.update", ws.ID, map[string]any{"name": name})
	}
	writeJSON(w, http.StatusOK, map[string]any{"workspace": ws})
}

func (a *API) deleteWorkspace(w http.ResponseWriter, r *http.Request) {
	p, ws, ok := a.workspaceAccess(w, r, true)
	if !ok {
		return
	}
	if !a.canManageWorkspace(p, ws) {
		writeErr(w, http.StatusForbidden, "only the owner, admin or workspace owner can delete")
		return
	}
	if r.URL.Query().Get("purge") == "true" {
		a.purgeWorkspaceRecord(w, r, p, ws)
		return
	}
	if err := a.Store.DeleteWorkspace(r.Context(), ws.TenantID, ws.ID); err != nil {
		if errors.Is(err, store.ErrConflict) {
			writeErr(w, http.StatusConflict, "workspace has an active turn")
			return
		}
		writeErr(w, http.StatusInternalServerError, "delete workspace: "+err.Error())
		return
	}
	// Archive sessions bound to the soft-deleted workspace; history stays
	// readable until the retention window expires and purges the workspace.
	if sessions, err := a.Store.ListSessionsByWorkspace(r.Context(), ws.TenantID, ws.ID); err == nil {
		for _, s := range sessions {
			if s.Status != contracts.SessionArchived {
				_ = a.Store.UpdateSessionStatus(r.Context(), ws.TenantID, s.ID, contracts.SessionArchived)
			}
		}
	}
	a.audit(r, p, "workspace.delete", ws.ID, map[string]any{"retention": true})
	writeJSON(w, http.StatusOK, map[string]any{"status": "deleted", "workspace_id": ws.ID})
}

func (a *API) workspaceManifest(r *http.Request, ws contracts.Workspace) (workspace.Manifest, error) {
	if ws.CurrentSnapshotID == "" {
		return workspace.Manifest{WorkspaceID: ws.ID, Version: 0, Entries: []workspace.Entry{}}, nil
	}
	snap, err := a.Store.GetWorkspaceSnapshot(r.Context(), ws.TenantID, ws.CurrentSnapshotID)
	if err != nil {
		return workspace.Manifest{}, err
	}
	m, err := a.Workspaces.GetManifest(r.Context(), snap.ManifestURI)
	if err != nil {
		return workspace.Manifest{}, err
	}
	if m.Entries == nil {
		m.Entries = []workspace.Entry{}
	}
	return m, nil
}

func cleanRelPath(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	raw = strings.ReplaceAll(raw, "\\", "/")
	raw = strings.TrimPrefix(raw, "/")
	if raw == "" {
		return "", errors.New("empty path")
	}
	clean := path.Clean(raw)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") {
		return "", errors.New("invalid path")
	}
	if strings.ContainsRune(clean, 0) {
		return "", errors.New("invalid path")
	}
	return clean, nil
}

func cleanUploadPath(raw string) (string, error) {
	clean, err := cleanRelPath(raw)
	if err != nil {
		return "", err
	}
	if clean == ".workspace" || strings.HasPrefix(clean, ".workspace/") ||
		strings.HasPrefix(clean, ".ccs-") {
		return "", errors.New("reserved path")
	}
	return clean, nil
}

// workspaceEntryVisible hides transcript projection entries for sessions the
// caller cannot read, even though they live inside a shared workspace tree.
func (a *API) workspaceEntryVisible(r *http.Request, p auth.Principal, entryPath string) bool {
	const prefix = ".workspace/sessions/"
	if !strings.HasPrefix(entryPath, prefix) {
		return true
	}
	rest := strings.TrimPrefix(entryPath, prefix)
	if rest == "" {
		return true
	}
	sessionID := strings.SplitN(rest, "/", 2)[0]
	if sessionID == "" {
		return true
	}
	sess, err := a.Store.GetSession(r.Context(), p.TenantID, sessionID)
	if err != nil {
		return false
	}
	return a.sessionRoleForPrincipal(r, p, sess) != ""
}

var textExts = map[string]bool{
	".md": true, ".txt": true, ".json": true, ".jsonl": true, ".yaml": true,
	".yml": true, ".toml": true, ".csv": true, ".log": true, ".go": true,
	".js": true, ".mjs": true, ".ts": true, ".py": true, ".sh": true,
	".html": true, ".css": true, ".xml": true, ".ini": true, ".conf": true,
}

func (a *API) listWorkspaceFiles(w http.ResponseWriter, r *http.Request) {
	p, ws, ok := a.workspaceAccess(w, r, false)
	if !ok {
		return
	}
	if !a.requireWorkspaces(w) {
		return
	}
	m, err := a.workspaceManifest(r, ws)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "load manifest: "+err.Error())
		return
	}
	prefix := strings.Trim(strings.TrimSpace(r.URL.Query().Get("path")), "/")
	entries := make([]workspace.Entry, 0, len(m.Entries))
	for _, e := range m.Entries {
		if prefix != "" && e.Path != prefix && !strings.HasPrefix(e.Path, prefix+"/") {
			continue
		}
		if !a.workspaceEntryVisible(r, p, e.Path) {
			continue
		}
		entries = append(entries, e)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"workspace_id": ws.ID, "version": ws.CurrentVersion, "entries": entries,
	})
}

func (a *API) downloadWorkspaceFile(w http.ResponseWriter, r *http.Request) {
	p, ws, ok := a.workspaceAccess(w, r, false)
	if !ok {
		return
	}
	if !a.requireWorkspaces(w) {
		return
	}
	rel, err := cleanRelPath(r.PathValue("path"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid path")
		return
	}
	m, err := a.workspaceManifest(r, ws)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "load manifest: "+err.Error())
		return
	}
	var entry *workspace.Entry
	for i := range m.Entries {
		if m.Entries[i].Path == rel {
			entry = &m.Entries[i]
			break
		}
	}
	if entry == nil || !a.workspaceEntryVisible(r, p, entry.Path) {
		writeErr(w, http.StatusNotFound, "file not found")
		return
	}
	if entry.Type != "file" {
		writeErr(w, http.StatusBadRequest, "not a file")
		return
	}
	rc, size, err := a.Workspaces.OpenBlob(r.Context(), ws.TenantID, entry.SHA256)
	if errors.Is(err, workspace.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "blob missing")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "open blob: "+err.Error())
		return
	}
	defer rc.Close()
	ext := strings.ToLower(path.Ext(rel))
	if textExts[ext] {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	} else {
		w.Header().Set("Content-Type", "application/octet-stream")
	}
	w.Header().Set("Content-Disposition", `attachment; filename="`+strings.ReplaceAll(path.Base(rel), `"`, "")+`"`)
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, rc)
}

func (a *API) uploadWorkspaceFile(w http.ResponseWriter, r *http.Request) {
	p, ws, ok := a.workspaceAccess(w, r, true)
	if !ok {
		return
	}
	if !a.requireWorkspaces(w) {
		return
	}
	rel, err := cleanUploadPath(r.PathValue("path"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid path: "+err.Error())
		return
	}
	lease, err := a.Store.AcquireWorkspaceLease(r.Context(), contracts.WorkspaceLease{
		WorkspaceID: ws.ID, TenantID: ws.TenantID, HolderID: "api:" + p.UserID,
		ExpiresAt: a.now().Add(2 * time.Minute),
	})
	if errors.Is(err, store.ErrConflict) {
		writeErr(w, http.StatusConflict, "workspace is busy with an active turn")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "acquire workspace lease: "+err.Error())
		return
	}
	defer func() { _ = a.Store.ReleaseWorkspaceLease(r.Context(), ws.ID, lease.FencingToken) }()

	// Re-read after acquiring the lease to get the current version.
	ws, err = a.Store.GetWorkspace(r.Context(), ws.TenantID, ws.ID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get workspace: "+err.Error())
		return
	}
	body := http.MaxBytesReader(w, r.Body, 100<<20)
	data, err := io.ReadAll(body)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "read body: "+err.Error())
		return
	}
	sum := sha256.Sum256(data)
	sha := hex.EncodeToString(sum[:])
	if err := a.Workspaces.PutBlob(r.Context(), ws.TenantID, sha, bytes.NewReader(data)); err != nil {
		writeErr(w, http.StatusInternalServerError, "store blob: "+err.Error())
		return
	}

	m, err := a.workspaceManifest(r, ws)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "load manifest: "+err.Error())
		return
	}
	entryMap := map[string]workspace.Entry{}
	for _, e := range m.Entries {
		entryMap[e.Path] = e
	}
	// Ensure parent directories exist in the manifest tree.
	parts := strings.Split(rel, "/")
	for i := 1; i < len(parts); i++ {
		dir := strings.Join(parts[:i], "/")
		if _, ok := entryMap[dir]; !ok {
			entryMap[dir] = workspace.Entry{Path: dir, Type: "dir", Mode: 0o755}
		}
	}
	entry := workspace.Entry{
		Path: rel, Type: "file", Size: int64(len(data)),
		Mode: 0o644, SHA256: sha,
	}
	entryMap[rel] = entry

	entries := make([]workspace.Entry, 0, len(entryMap))
	var sizeBytes int64
	fileCount := 0
	for _, e := range entryMap {
		entries = append(entries, e)
		if e.Type == "file" {
			sizeBytes += e.Size
			fileCount++
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Path < entries[j].Path })
	if ws.QuotaBytes > 0 && sizeBytes > ws.QuotaBytes {
		writeErr(w, http.StatusRequestEntityTooLarge, "workspace quota exceeded")
		return
	}
	nextVersion := ws.CurrentVersion + 1
	uri, err := a.Workspaces.PutManifest(r.Context(), ws.TenantID, ws.ID, nextVersion, workspace.Manifest{
		Version: nextVersion, WorkspaceID: ws.ID, Entries: entries, UpdatedAt: a.now(),
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "store manifest: "+err.Error())
		return
	}
	if err := a.Store.CommitWorkspaceVersion(r.Context(), contracts.WorkspaceVersionCommit{
		TenantID: ws.TenantID, WorkspaceID: ws.ID, ExpectedVersion: ws.CurrentVersion,
		ManifestURI: uri, SizeBytes: sizeBytes, FileCount: fileCount,
		FencingToken: lease.FencingToken,
	}); err != nil {
		if errors.Is(err, store.ErrConflict) {
			writeErr(w, http.StatusConflict, "workspace version conflict")
			return
		}
		writeErr(w, http.StatusInternalServerError, "commit workspace version: "+err.Error())
		return
	}
	a.audit(r, p, "workspace.upload", ws.ID, map[string]any{"path": rel, "size": len(data)})
	writeJSON(w, http.StatusCreated, map[string]any{
		"entry": entry, "version": nextVersion, "size_bytes": sizeBytes,
	})
}

func (a *API) forkWorkspaceRecord(ctx context.Context, p auth.Principal, src contracts.Workspace, name, slug string) (contracts.Workspace, int, error) {
	if a.Workspaces == nil {
		return contracts.Workspace{}, http.StatusServiceUnavailable, errors.New("workspace store unavailable")
	}
	id := "ws_" + store.NewID()[:16]
	if slug == "" {
		slug = "ws-" + strings.TrimPrefix(id, "ws_")[:8]
	}
	if !slugRe.MatchString(slug) {
		return contracts.Workspace{}, http.StatusBadRequest, errors.New("slug must match [a-z0-9][a-z0-9-]{0,62}")
	}
	now := a.now()
	quota := src.QuotaBytes
	if quota <= 0 {
		quota = 2 << 30
	}
	dst := contracts.Workspace{
		ID: id, TenantID: p.TenantID, OwnerID: p.UserID, Name: name, Slug: slug,
		Status: "active", QuotaBytes: quota, CreatedAt: now, UpdatedAt: now,
	}
	if err := a.Store.CreateWorkspace(ctx, dst); err != nil {
		if errors.Is(err, store.ErrConflict) {
			return contracts.Workspace{}, http.StatusConflict, errors.New("workspace slug already exists")
		}
		return contracts.Workspace{}, http.StatusInternalServerError, fmt.Errorf("create forked workspace: %w", err)
	}
	if src.CurrentVersion > 0 {
		wsWithSnap := src
		// workspaceManifest looks up the source workspace by tenant/id.
		manifest, err := a.manifestForWorkspace(ctx, wsWithSnap)
		if err != nil {
			return contracts.Workspace{}, http.StatusInternalServerError, fmt.Errorf("load source manifest: %w", err)
		}
		// Do not copy the .workspace projection tree (including per-session
		// transcripts) into a forked workspace; it will be regenerated for
		// sessions running in the new workspace.
		filteredEntries := make([]workspace.Entry, 0, len(manifest.Entries))
		var sizeBytes int64
		fileCount := 0
		for _, e := range manifest.Entries {
			if e.Path == ".workspace" || strings.HasPrefix(e.Path, ".workspace/") {
				continue
			}
			filteredEntries = append(filteredEntries, e)
			if e.Type == "file" {
				sizeBytes += e.Size
				fileCount++
			}
		}
		manifest.Entries = filteredEntries
		manifest.Version = 1
		manifest.WorkspaceID = id
		manifest.UpdatedAt = now
		uri, err := a.Workspaces.PutManifest(ctx, p.TenantID, id, 1, manifest)
		if err != nil {
			return contracts.Workspace{}, http.StatusInternalServerError, fmt.Errorf("copy manifest: %w", err)
		}
		if err := a.Store.CommitWorkspaceVersion(ctx, contracts.WorkspaceVersionCommit{
			TenantID: p.TenantID, WorkspaceID: id, ExpectedVersion: 0,
			ManifestURI: uri, SizeBytes: sizeBytes, FileCount: fileCount,
		}); err != nil {
			return contracts.Workspace{}, http.StatusInternalServerError, fmt.Errorf("commit forked workspace: %w", err)
		}
	}
	if ws, err := a.Store.GetWorkspace(ctx, p.TenantID, id); err == nil {
		dst = ws
	}
	return dst, http.StatusCreated, nil
}

func (a *API) manifestForWorkspace(ctx context.Context, ws contracts.Workspace) (workspace.Manifest, error) {
	if ws.CurrentSnapshotID == "" {
		return workspace.Manifest{WorkspaceID: ws.ID, Version: 0, Entries: []workspace.Entry{}}, nil
	}
	snap, err := a.Store.GetWorkspaceSnapshot(ctx, ws.TenantID, ws.CurrentSnapshotID)
	if err != nil {
		return workspace.Manifest{}, err
	}
	m, err := a.Workspaces.GetManifest(ctx, snap.ManifestURI)
	if err != nil {
		return workspace.Manifest{}, err
	}
	if m.Entries == nil {
		m.Entries = []workspace.Entry{}
	}
	return m, nil
}

func (a *API) forkWorkspace(w http.ResponseWriter, r *http.Request) {
	p, src, ok := a.workspaceAccess(w, r, true)
	if !ok {
		return
	}
	var req workspaceRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		name = src.Name + " copy"
	}
	slug := strings.ToLower(strings.TrimSpace(req.Slug))
	forked, status, err := a.forkWorkspaceRecord(r.Context(), p, src, name, slug)
	if err != nil {
		writeErr(w, status, err.Error())
		return
	}
	a.audit(r, p, "workspace.fork", forked.ID, map[string]any{"source_workspace_id": src.ID})
	writeJSON(w, http.StatusCreated, map[string]any{"workspace": forked})
}

func (a *API) archiveWorkspace(w http.ResponseWriter, r *http.Request) {
	p, ws, ok := a.workspaceAccess(w, r, false)
	if !ok {
		return
	}
	if !a.requireWorkspaces(w) {
		return
	}
	m, err := a.workspaceManifest(r, ws)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "load manifest: "+err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/gzip")
	w.Header().Set("Content-Disposition", `attachment; filename="`+ws.Slug+`.tar.gz"`)
	w.WriteHeader(http.StatusOK)
	zw := gzip.NewWriter(w)
	defer zw.Close()
	tw := tar.NewWriter(zw)
	defer tw.Close()
	entries := make([]workspace.Entry, 0, len(m.Entries))
	for _, e := range m.Entries {
		if a.workspaceEntryVisible(r, p, e.Path) {
			entries = append(entries, e)
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Path < entries[j].Path })
	for _, e := range entries {
		hdr := &tar.Header{Name: e.Path, Mode: int64(e.Mode), ModTime: time.Now()}
		switch e.Type {
		case "dir":
			hdr.Typeflag = tar.TypeDir
			hdr.Name = strings.TrimSuffix(e.Path, "/") + "/"
			if err := tw.WriteHeader(hdr); err != nil {
				return
			}
		case "symlink":
			hdr.Typeflag = tar.TypeSymlink
			hdr.Linkname = e.Target
			if err := tw.WriteHeader(hdr); err != nil {
				return
			}
		case "file":
			hdr.Typeflag = tar.TypeReg
			hdr.Size = e.Size
			rc, _, err := a.Workspaces.OpenBlob(r.Context(), ws.TenantID, e.SHA256)
			if err != nil {
				continue
			}
			if err := tw.WriteHeader(hdr); err != nil {
				_ = rc.Close()
				return
			}
			_, _ = io.Copy(tw, rc)
			_ = rc.Close()
		}
	}
}

func (a *API) createWorkspaceFeishuCode(w http.ResponseWriter, r *http.Request) {
	p, ws, ok := a.workspaceAccess(w, r, true)
	if !ok {
		return
	}
	if a.Directory == nil {
		writeErr(w, http.StatusServiceUnavailable, "directory unavailable")
		return
	}
	code := "wsbind-" + store.NewID()[:12]
	expiresAt := a.now().Add(10 * time.Minute)
	if err := a.Directory.CreateWorkspaceBindingCode(r.Context(), code, ws.TenantID, ws.ID, p.UserID, "feishu", expiresAt); err != nil {
		writeErr(w, http.StatusInternalServerError, "create workspace binding code: "+err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"code": code, "expires_at": expiresAt, "provider": "feishu",
		"workspace_id": ws.ID,
	})
}
