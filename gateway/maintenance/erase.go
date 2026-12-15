// Package maintenance implements data erasure/retention routines shared by
// the API and the background GC loop.
package maintenance

import (
	"context"
	"errors"
	"log"
	"strings"
	"time"

	"gateway/contracts"
	"gateway/directory"
	"gateway/snapshot"
	"gateway/store"
	"gateway/workspace"
)

type Deps struct {
	Store      store.Store
	Workspaces workspace.Store
	Snapshots  snapshot.Store
	Directory  directory.Store
}

// PurgeSession hard-deletes one session: its transcript projection is removed
// from the workspace manifest, its checkpoint snapshot objects are deleted,
// and its DB rows cascade (messages, events, turns, members, versions).
func (d Deps) PurgeSession(ctx context.Context, tenantID, sessionID string) error {
	if d.Store == nil {
		return errors.New("maintenance: store not configured")
	}
	sess, err := d.Store.GetSession(ctx, tenantID, sessionID)
	if err != nil {
		return err
	}
	if _, err := d.Store.ActiveTurn(ctx, tenantID, sessionID); err == nil {
		return store.ErrConflict
	} else if !errors.Is(err, store.ErrNotFound) {
		return err
	}

	if sess.WorkspaceID != "" && d.Workspaces != nil {
		if ws, err := d.Store.GetWorkspace(ctx, tenantID, sess.WorkspaceID); err == nil {
			if err := d.removeSessionTranscript(ctx, sess, ws); err != nil {
				return err
			}
		} else if !errors.Is(err, store.ErrNotFound) {
			return err
		} else {
			// Workspace is soft-deleted or already gone; nothing to project into.
		}
	}

	uris, err := d.Store.DeleteSession(ctx, tenantID, sessionID)
	if err != nil {
		return err
	}
	if d.Snapshots != nil {
		for _, uri := range uris {
			if err := d.Snapshots.Delete(ctx, uri); err != nil {
				log.Printf("maintenance: delete session snapshot %s: %v", uri, err)
			}
		}
	}
	if d.Directory != nil {
		_ = d.Directory.DeleteSessionMembers(ctx, tenantID, sessionID)
	}
	return nil
}

func (d Deps) removeSessionTranscript(ctx context.Context, sess contracts.Session, ws contracts.Workspace) error {
	lease, err := d.Store.AcquireWorkspaceLease(ctx, contracts.WorkspaceLease{
		WorkspaceID: ws.ID,
		TenantID:    ws.TenantID,
		HolderID:    "maintenance:" + sess.ID,
		ExpiresAt:   time.Now().UTC().Add(2 * time.Minute),
	})
	if errors.Is(err, store.ErrConflict) {
		return store.ErrConflict
	}
	if err != nil {
		return err
	}
	defer func() {
		rctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = d.Store.ReleaseWorkspaceLease(rctx, ws.ID, lease.FencingToken)
	}()

	// Re-read after the lease in case the version advanced.
	ws, err = d.Store.GetWorkspace(ctx, ws.TenantID, ws.ID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		return err
	}
	if ws.CurrentSnapshotID == "" {
		return nil
	}
	snap, err := d.Store.GetWorkspaceSnapshot(ctx, ws.TenantID, ws.CurrentSnapshotID)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	m, err := d.Workspaces.GetManifest(ctx, snap.ManifestURI)
	if err != nil {
		if errors.Is(err, workspace.ErrNotFound) {
			return nil
		}
		return err
	}
	prefix := ".workspace/sessions/" + sess.ID
	kept := make([]workspace.Entry, 0, len(m.Entries))
	var removed []string
	changed := false
	for _, e := range m.Entries {
		if e.Path == prefix || strings.HasPrefix(e.Path, prefix+"/") {
			changed = true
			if e.Type == "file" && e.SHA256 != "" {
				removed = append(removed, e.SHA256)
			}
			continue
		}
		kept = append(kept, e)
	}
	if !changed {
		return nil
	}
	var sizeBytes int64
	fileCount := 0
	for _, e := range kept {
		if e.Type == "file" {
			sizeBytes += e.Size
			fileCount++
		}
	}
	next := ws.CurrentVersion + 1
	uri, err := d.Workspaces.PutManifest(ctx, ws.TenantID, ws.ID, next, workspace.Manifest{
		Version: next, WorkspaceID: ws.ID, Entries: kept, UpdatedAt: time.Now().UTC(),
	})
	if err != nil {
		return err
	}
	if err := d.Store.CommitWorkspaceVersion(ctx, contracts.WorkspaceVersionCommit{
		TenantID: ws.TenantID, WorkspaceID: ws.ID, ExpectedVersion: ws.CurrentVersion,
		ManifestURI: uri, SizeBytes: sizeBytes, FileCount: fileCount,
		FencingToken: lease.FencingToken,
	}); err != nil {
		return err
	}
	if len(removed) > 0 {
		if _, err := d.Workspaces.RemoveUnreferencedBlobs(ctx, ws.TenantID, removed); err != nil {
			log.Printf("maintenance: cleanup transcript blobs: %v", err)
		}
	}
	return nil
}

// PurgeWorkspace hard-deletes a workspace (active or soft-deleted) together
// with all sessions bound to it, their checkpoint files, workspace manifests,
// and any blobs no longer referenced by other workspaces in the tenant.
func (d Deps) PurgeWorkspace(ctx context.Context, tenantID, workspaceID string) error {
	if d.Store == nil {
		return errors.New("maintenance: store not configured")
	}
	if lease, err := d.Store.GetWorkspaceLease(ctx, workspaceID); err == nil && lease.ExpiresAt.After(time.Now()) {
		return store.ErrConflict
	} else if err != nil && !errors.Is(err, store.ErrNotFound) {
		return err
	}
	sessions, err := d.Store.ListSessionsByWorkspace(ctx, tenantID, workspaceID)
	if err != nil {
		return err
	}
	for _, s := range sessions {
		if _, err := d.Store.ActiveTurn(ctx, tenantID, s.ID); err == nil {
			return store.ErrConflict
		} else if !errors.Is(err, store.ErrNotFound) {
			return err
		}
	}
	for _, s := range sessions {
		uris, err := d.Store.DeleteSession(ctx, tenantID, s.ID)
		if err != nil {
			return err
		}
		if d.Snapshots != nil {
			for _, uri := range uris {
				if err := d.Snapshots.Delete(ctx, uri); err != nil {
					log.Printf("maintenance: delete session snapshot %s: %v", uri, err)
				}
			}
		}
		if d.Directory != nil {
			_ = d.Directory.DeleteSessionMembers(ctx, tenantID, s.ID)
		}
	}
	manifests, err := d.Store.PurgeWorkspace(ctx, tenantID, workspaceID)
	if err != nil {
		return err
	}
	var shas []string
	for _, uri := range manifests {
		if d.Workspaces != nil {
			if m, err := d.Workspaces.GetManifest(ctx, uri); err == nil {
				for _, e := range m.Entries {
					if e.SHA256 != "" {
						shas = append(shas, e.SHA256)
					}
				}
			}
			if err := d.Workspaces.DeleteManifest(ctx, uri); err != nil {
				log.Printf("maintenance: delete manifest %s: %v", uri, err)
			}
		}
	}
	if d.Directory != nil {
		_ = d.Directory.DeleteWorkspaceBindings(ctx, workspaceID)
	}
	if d.Workspaces != nil && len(shas) > 0 {
		if _, err := d.Workspaces.RemoveUnreferencedBlobs(ctx, tenantID, shas); err != nil {
			log.Printf("maintenance: cleanup workspace blobs: %v", err)
		}
	}
	return nil
}
