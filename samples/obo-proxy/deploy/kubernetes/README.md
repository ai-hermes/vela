# Kubernetes deployment for obo-proxy

The deployment runs **2 replicas**, serves TLS only on container port `8443`
(Service port `443`), and **requires PostgreSQL** (`OBO_DATABASE_URL` is
referenced non-optionally from the Secret). The in-memory store is only for
local single-process runs/tests (`OBO_ALLOW_MEMORY_STORE=true`) and is not a
supported deployment mode.

Apply in order:

```sh
# 1. Private CA bundle (OIDC issuer + control-plane lookup clients)
kubectl create configmap obo-proxy-ca \
  --from-file=issuer-ca.crt=./issuer-ca.crt \
  --from-file=control-plane-ca.crt=./control-plane-ca.crt
# or customize and apply ca-configmap.example.yaml

# 2. Serving certificate for the gateway -> obo-proxy TLS connection
kubectl create secret tls obo-proxy-tls --cert=tls.crt --key=tls.key
# (or customize and apply tls-secret.example.yaml)

# 3. Application Secret (copy secret.example.yaml -> secret.yaml, fill values)
kubectl create secret generic obo-proxy-secrets \
  --from-literal=OBO_CONTROL_PLANE_TOKEN=... \
  --from-literal=OBO_ADMIN_TOKEN=... \
  --from-literal=OBO_SECRET_KEY=... \
  --from-literal=OBO_DATABASE_URL='postgres://...'

# 4. ConfigMap, Workload + Service
kubectl apply -f configmap.example.yaml
kubectl apply -f deployment.yaml
kubectl apply -f service.yaml
```

The ConfigMap points `OBO_TLS_CERT_FILE`/`OBO_TLS_KEY_FILE` at the mounted
`obo-proxy-tls` Secret (`/etc/obo-proxy/tls/tls.crt|tls.key`) and
`OBO_ISSUER_CA_FILE`/`OBO_CONTROL_PLANE_CA_FILE` at the mounted `obo-proxy-ca`
ConfigMap (`/etc/obo-proxy/ca/issuer-ca.crt|control-plane-ca.crt`). Startup
fails if TLS is half-configured, if the key pair is invalid, or if a configured
CA file is missing/unparseable.

## Serving certificate (gateway → obo-proxy TLS)

The gateway `tokenExchange.tokenUrl` must be `https://obo-proxy.<domain>/token`
and the egress gateway must trust this service's serving certificate. If you
use a private CA, issue a serving certificate for the Service DNS names, e.g.:

```sh
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout tls.key -out tls.crt -days 365 \
  -subj "/CN=obo-proxy.obo-proxy.svc" \
  -addext "subjectAltName=DNS:obo-proxy,DNS:obo-proxy.obo-proxy.svc,DNS:obo-proxy.obo-proxy.svc.cluster.local"
kubectl create secret tls obo-proxy-tls --cert=tls.crt --key=tls.key
```

Then create a ClusterTrustBundle `atenet-token-exchange-ca` containing that
private CA (see `docs/reference-samples.md` §6 / Q22-4). Restart
`atenet-egress` after creating/rotating it, because ext-proc reads the bundle
only at startup. The same CA can be included in `obo-proxy-ca` if the OIDC
issuer or control plane also use private CAs.

## Postgres

`OBO_DATABASE_URL` is required by the deployment manifest (`secretKeyRef` with
`optional: false`); the `obo` schema is applied automatically at startup when
`OBO_AUTO_MIGRATE=true`. `OBO_SECRET_KEY` is required whenever the Postgres
store is configured. Memory mode (`OBO_ALLOW_MEMORY_STORE=true`) is strictly
for local single-process runs/tests: with multiple replicas provider writes
and immediate cache invalidation only affect one pod.
