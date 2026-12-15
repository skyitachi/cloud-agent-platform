package main

import (
	"context"
	"log"
	"time"

	sessionstore "gateway/store"
	"gateway/workspace"
)

// runWorkspaceGC prunes old workspace snapshot rows/manifests and sweeps
// unreferenced blobs. Keep at least 1 version so the current pointer stays
// valid.
func runWorkspaceGC(ctx context.Context, st sessionstore.Store, wsStore workspace.Backend, keep int, minAge time.Duration) error {
	if keep < 1 {
		keep = 1
	}
	workspaces, err := st.ListAllWorkspaces(ctx)
	if err != nil {
		return err
	}
	prunedTotal := 0
	for _, ws := range workspaces {
		pruned, err := st.PruneWorkspaceSnapshots(ctx, ws.TenantID, ws.ID, keep)
		if err != nil {
			return err
		}
		for _, snap := range pruned {
			if err := wsStore.DeleteManifest(ctx, snap.ManifestURI); err != nil {
				log.Printf("workspace gc: delete manifest %s: %v", snap.ManifestURI, err)
			}
			prunedTotal++
		}
	}
	deleted, err := wsStore.Sweep(ctx, minAge)
	if err != nil {
		return err
	}
	if prunedTotal > 0 || deleted > 0 {
		log.Printf("workspace gc: pruned %d snapshot(s), swept %d blob(s)", prunedTotal, deleted)
	}
	return nil
}
