-- 0008_skills.sql — tenant-scoped skills and immutable versions.

BEGIN;

CREATE TABLE IF NOT EXISTS skills (
    id               text PRIMARY KEY,
    tenant_id        text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    name             text NOT NULL,
    description      text NOT NULL DEFAULT '',
    current_version  bigint NOT NULL DEFAULT 0,
    created_by       text REFERENCES users(id) ON DELETE SET NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, name)
);

CREATE TABLE IF NOT EXISTS skill_versions (
    id               text PRIMARY KEY,
    tenant_id        text NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    skill_id         text NOT NULL REFERENCES skills(id) ON DELETE CASCADE,
    version          bigint NOT NULL,
    instructions_md  text NOT NULL DEFAULT '',
    files_json       jsonb NOT NULL DEFAULT '[]'::jsonb,
    created_at       timestamptz NOT NULL DEFAULT now(),
    UNIQUE (skill_id, version)
);

CREATE INDEX IF NOT EXISTS skill_versions_skill_version_idx
    ON skill_versions (skill_id, version DESC);

COMMIT;
