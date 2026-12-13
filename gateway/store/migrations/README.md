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
