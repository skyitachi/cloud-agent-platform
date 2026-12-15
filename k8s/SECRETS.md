# Demo secrets

The demo manifests reference these Secrets. Create them before applying
`k8s/ccs-postgres.yaml` and `gateway/k8s/gateway.yaml`.

No real values belong in this repository.

```bash
# PostgreSQL credentials (used by both the DB and the gateway DSN).
kubectl -n default create secret generic ccs-postgres-db \
  --from-literal=password='<db-password>'

# Full gateway DSN; must use the same password as ccs-postgres-db.
kubectl -n default create secret generic ccs-gateway-db \
  --from-literal=url='postgres://cloud:<db-password>@ccs-postgres.default.svc:5432/cloud_agent?sslmode=disable'

# API key accepted by the gateway Session API.
kubectl -n default create secret generic ccs-gateway-auth \
  --from-literal=api-key='<client-api-key>'

# Real LLM bearer token + per-turn token signing secret.
kubectl -n default create secret generic ccs-gateway-llm \
  --from-literal=auth-token='<upstream-auth-token>' \
  --from-literal=token-secret='<random-32-byte-hex>'

# Optional: Feishu bot over long connection (no public URL required).
kubectl -n default create secret generic ccs-feishu \
  --from-literal=app-id='<feishu-app-id>' \
  --from-literal=app-secret='<feishu-app-secret>' \
  --from-literal=agent-id='<optional-agent-id>' \
  --from-literal=verification-token='<optional>' \
  --from-literal=encrypt-key='<optional>'
```

# RustFS S3-compatible object storage credentials (see docs/rustfs.md).
kubectl -n default create secret generic ccs-rustfs \
  --from-literal=access-key='<rustfs-access-key>' \
  --from-literal=secret-key='<rustfs-secret-key>'

`token-secret` must be identical across gateway replicas.

For the local demo, `kubectl -n default create secret ... --dry-run=client -o yaml | kubectl apply -f -`
is convenient; do not commit the generated YAML.
