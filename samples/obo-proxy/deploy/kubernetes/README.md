# Kubernetes deployment for obo-proxy

Apply in order:

```sh
# 1. Secret   (copy secret.example.yaml -> secret.yaml, fill real values)
kubectl create secret generic obo-proxy-secrets \
  --from-literal=OBO_CONTROL_PLANE_TOKEN=... \
  --from-literal=OBO_ADMIN_TOKEN=... \
  --from-literal=OBO_SECRET_KEY=...

# 2. ConfigMap
kubectl apply -f configmap.example.yaml

# 3. Workload + Service
kubectl apply -f deployment.yaml
kubectl apply -f service.yaml
```

## Serving certificate (gateway → obo-proxy TLS)

The Substrate egress envoy origin-connects to obo-proxy over TLS. If you use a
private CA for this service's serving certificate, create a ClusterTrustBundle
`atenet-token-exchange-ca` (see `docs/reference-samples.md` §6 / Q22-4) and
restart `atenet-egress` after creating/rotating it, because ext-proc reads it
only at startup.

## Postgres

Set `OBO_DATABASE_URL` in the Secret to use the Postgres store; the `obo` schema
is applied automatically at startup (`OBO_AUTO_MIGRATE=true`). The in-memory
store is for local/tests only.