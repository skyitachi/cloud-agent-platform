-- Demo seed: the Session API's foreign keys need an existing tenant, user and
-- agent. Idempotent so a reused volume does not fail.
INSERT INTO tenants (id, name) VALUES ('tenant_dev', 'Dev Tenant')
ON CONFLICT (id) DO NOTHING;
INSERT INTO users (id, tenant_id, email, display_name)
VALUES ('user_dev', 'tenant_dev', 'dev@example.com', 'Dev User')
ON CONFLICT (id) DO NOTHING;
INSERT INTO agents (id, tenant_id, name, harness_type, model)
VALUES ('agent_dev', 'tenant_dev', 'Demo Agent', 'claude-agent-sdk', 'deepseek-flash')
ON CONFLICT (id) DO NOTHING;
-- On a fresh database 0002_orgs.sql runs before this seed, so the demo user
-- needs an explicit tenant membership.
INSERT INTO tenant_members (tenant_id, user_id, role)
VALUES ('tenant_dev', 'user_dev', 'owner')
ON CONFLICT (tenant_id, user_id) DO NOTHING;
