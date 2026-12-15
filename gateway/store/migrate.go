package store

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

// baselineVersions are migrations that were already applied by the legacy
// init-ConfigMap deployments before schema_migrations existed. When a
// pre-existing database is found on first run they are marked applied, and
// any newer migrations (0010+) are executed normally.
var baselineVersions = []string{
	"0001_init.sql",
	"0002_orgs.sql",
	"0003_identity_codes.sql",
	"0004_workspaces.sql",
	"0005_session_members.sql",
	"0006_native_resume.sql",
	"0007_user_api_keys.sql",
	"0008_skills.sql",
	"0009_usage_audit.sql",
}

type Migration struct {
	Version string
	SQL     string
}

func ListMigrations() ([]Migration, error) {
	entries, err := fs.ReadDir(migrationFiles, "migrations")
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	out := make([]Migration, 0, len(names))
	for _, name := range names {
		data, err := migrationFiles.ReadFile("migrations/" + name)
		if err != nil {
			return nil, err
		}
		out = append(out, Migration{Version: name, SQL: string(data)})
	}
	return out, nil
}

// RunMigrations applies pending SQL migrations in filename order. It uses a
// PostgreSQL advisory lock so concurrent gateway replicas do not race.
func RunMigrations(ctx context.Context, pool *pgxpool.Pool) (int, error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Release()

	const lockID int64 = 0x6363736d6967 // "ccsmig"
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, lockID); err != nil {
		return 0, err
	}
	defer func() {
		_, _ = conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, lockID)
	}()

	if _, err := conn.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version     text PRIMARY KEY,
			applied_at  timestamptz NOT NULL DEFAULT now()
		)`); err != nil {
		return 0, err
	}

	applied := map[string]bool{}
	rows, err := conn.Query(ctx, `SELECT version FROM schema_migrations`)
	if err != nil {
		return 0, err
	}
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			rows.Close()
			return 0, err
		}
		applied[v] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	// First run against a legacy database: baseline existing schema.
	if len(applied) == 0 {
		var hasSchema bool
		if err := conn.QueryRow(ctx, `SELECT to_regclass('public.tenants') IS NOT NULL`).Scan(&hasSchema); err != nil {
			return 0, err
		}
		if hasSchema {
			for _, v := range baselineVersions {
				if _, err := conn.Exec(ctx, `
					INSERT INTO schema_migrations (version) VALUES ($1)
					ON CONFLICT (version) DO NOTHING`, v); err != nil {
					return 0, err
				}
				applied[v] = true
			}
		}
	}

	migrations, err := ListMigrations()
	if err != nil {
		return 0, err
	}
	appliedNow := 0
	for _, m := range migrations {
		if applied[m.Version] {
			continue
		}
		start := time.Now()
		if _, err := conn.Exec(ctx, m.SQL); err != nil {
			return appliedNow, fmt.Errorf("migration %s: %w", m.Version, err)
		}
		if _, err := conn.Exec(ctx, `
			INSERT INTO schema_migrations (version) VALUES ($1)
			ON CONFLICT (version) DO NOTHING`, m.Version); err != nil {
			return appliedNow, err
		}
		applied[m.Version] = true
		appliedNow++
		_ = start
	}
	if appliedNow == 0 && len(applied) == 0 {
		return 0, errors.New("store: no migrations found")
	}
	return appliedNow, nil
}
