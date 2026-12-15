package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"gateway/snapshot"
	sessionstore "gateway/store"
	"gateway/workspace"
)

var migrateShaRe = regexp.MustCompile(`^[a-f0-9]{64}$`)

// migrateLocalToS3 copies the local snapshot/workspace trees into the S3
// stores and rewrites the corresponding URI columns in PostgreSQL.
func migrateLocalToS3(ctx context.Context, pg *sessionstore.Postgres, snapshotDir, workspaceDir string, snapStore snapshot.Store, wsStore workspace.Store) error {
	absSnap, err := filepath.Abs(snapshotDir)
	if err != nil {
		return err
	}
	absWork, err := filepath.Abs(workspaceDir)
	if err != nil {
		return err
	}

	snapCount := 0
	if _, err := os.Stat(absSnap); err == nil {
		err = filepath.WalkDir(absSnap, func(p string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() {
				if p == absWork || p == filepath.Join(absSnap, "workspaces") {
					return filepath.SkipDir
				}
				return nil
			}
			rel, err := filepath.Rel(absSnap, p)
			if err != nil {
				return err
			}
			f, err := os.Open(p)
			if err != nil {
				return err
			}
			newURI, err := snapStore.PutStream(ctx, filepath.ToSlash(rel), f)
			_ = f.Close()
			if err != nil {
				return fmt.Errorf("copy snapshot %s: %w", rel, err)
			}
			oldURI := "file://" + p
			tag, err := pg.Pool().Exec(ctx, `UPDATE snapshots SET s3_uri=$2 WHERE s3_uri=$1`, oldURI, newURI)
			if err != nil {
				return err
			}
			if tag.RowsAffected() > 0 {
				snapCount++
			}
			return nil
		})
		if err != nil {
			return err
		}
	}

	blobCount, manifestCount := 0, 0
	tenantsDir := filepath.Join(absWork, "tenants")
	tenants, err := os.ReadDir(tenantsDir)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	for _, t := range tenants {
		if !t.IsDir() {
			continue
		}
		tenant := t.Name()
		tenantDir := filepath.Join(tenantsDir, tenant)
		blobRoot := filepath.Join(tenantDir, "blobs")
		if _, err := os.Stat(blobRoot); err == nil {
			err = filepath.WalkDir(blobRoot, func(p string, d fs.DirEntry, walkErr error) error {
				if walkErr != nil || d.IsDir() {
					return walkErr
				}
				sha := d.Name()
				if !migrateShaRe.MatchString(sha) {
					return nil
				}
				f, err := os.Open(p)
				if err != nil {
					return err
				}
				err = wsStore.PutBlob(ctx, tenant, sha, f)
				_ = f.Close()
				if err != nil {
					return fmt.Errorf("copy blob %s/%s: %w", tenant, sha[:12], err)
				}
				blobCount++
				return nil
			})
			if err != nil {
				return err
			}
		}
		wsRoot := filepath.Join(tenantDir, "workspaces")
		wsDirs, _ := os.ReadDir(wsRoot)
		for _, wd := range wsDirs {
			if !wd.IsDir() {
				continue
			}
			wsID := wd.Name()
			manifestDir := filepath.Join(wsRoot, wsID, "manifests")
			files, _ := os.ReadDir(manifestDir)
			for _, mf := range files {
				if mf.IsDir() || !strings.HasSuffix(mf.Name(), ".json") {
					continue
				}
				full := filepath.Join(manifestDir, mf.Name())
				data, err := os.ReadFile(full)
				if err != nil {
					return err
				}
				var m workspace.Manifest
				if err := json.Unmarshal(data, &m); err != nil {
					log.Printf("[migrate] skip invalid manifest %s: %v", full, err)
					continue
				}
				if m.Version <= 0 {
					log.Printf("[migrate] skip manifest without version %s", full)
					continue
				}
				newURI, err := wsStore.PutManifest(ctx, tenant, wsID, m.Version, m)
				if err != nil {
					return fmt.Errorf("copy manifest %s: %w", full, err)
				}
				oldURI := "file://" + full
				tag, err := pg.Pool().Exec(ctx, `UPDATE workspace_snapshots SET manifest_uri=$2 WHERE manifest_uri=$1`, oldURI, newURI)
				if err != nil {
					return err
				}
				if tag.RowsAffected() > 0 {
					manifestCount++
				}
			}
		}
	}
	log.Printf("[migrate] copied %d snapshot object(s), %d blob(s), %d manifest(s)", snapCount, blobCount, manifestCount)
	return nil
}
