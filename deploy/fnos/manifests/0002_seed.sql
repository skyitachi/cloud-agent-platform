# Demo seed: the Session API's foreign keys need an existing tenant, user and
# agent. Idempotent so a reused volume does not fail.
INSERT INTO tenants (id, name) VALUES ('tenant_dev', 'Dev Tenant')
ON CONFLICT (id) DO NOTHING;
INSERT INTO users (id, tenant_id, email, display_name)
VALUES ('user_dev', 'tenant_dev', 'dev@example.com', 'Dev User')
ON CONFLICT (id) DO NOTHING;
INSERT INTO agents (id, tenant_id, name, harness_type, model)
VALUES ('agent_dev', 'tenant_dev', 'Demo Agent', 'claude-agent-sdk', 'deepseek-flash')
ON CONFLICT (id) DO NOTHING;
