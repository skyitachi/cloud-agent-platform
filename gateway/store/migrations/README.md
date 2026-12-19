# Store migrations

P0 uses PostgreSQL as the only authoritative store. Redis is intentionally not
required until the multi-replica / reconnect phase (P1/P2).

## Apply

```bash
export DATABASE_URL='postgres://user:pass@host:5432/cloud_agent?sslmode=disable'
psql "$DATABASE_URL" -f 0001_init.sql
```

Migrations are plain SQL and applied in filename order. `0001_init.sql` covers
the P0 minimal set:

- tenants, users, agents, sessions, turns, messages, events
- snapshots + session_versions (dual-snapshot atomic pointer)
- session_leases (P0: one active Pod per session)
- 0002_orgs: tenant_members, identity_links, channel_bindings
- 0003_identity_codes: one-time Feishu identity binding codes
- 0004_workspaces: persistent workspaces, workspace_snapshots, workspace_leases, channel_workspace_bindings, workspace_binding_codes
- 0005_session_members: shared-session RBAC (owner/editor/viewer)
- 0006_native_resume: harness-native session id / resume state
- 0007_user_api_keys: personal API keys for Web/API login
- 0008_skills: tenant-scoped skills and immutable skill versions
- 0009_usage_audit: per-turn usage ledger and control-plane audit log
- 0010_queue_indexes: queued-turn lookup indexes
- 0011_actors: actors (1 session <-> 1 actor), workers (warm-pool Sandbox Pod
  assignments), snapshots.actor_id/fidelity
- 0012_substrate_runtime: agents runtime_class/default_fidelity/sandbox_config/golden_snapshot_id,
  actors runtime_class/runtime_config/last_snapshot pointers, workers runtime identity,
  actor_snapshots (multi-fidelity) and golden_snapshots

Later migrations will add:

- `skills` / `skill_versions` (P1)
- `approvals`, `usage_ledger`, `audit_log` (P2/P3)
- `identity_links`, `channel_bindings` (P3)

## Conventions

- Every row carries `tenant_id`; enforce tenant scoping in the store layer and
  add PostgreSQL RLS when the tenant model is finalized.
- Snapshot rows are immutable. Never update `snapshots.s3_uri`; insert a new
  version and atomically move the `session_versions` pointer in the same
  transaction as the turn's messages.
- `session_versions` is the commit point: only advance it after both the
  workspace and checkpoint snapshots have uploaded successfully.
