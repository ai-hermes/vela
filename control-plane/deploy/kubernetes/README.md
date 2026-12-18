# Substrate lab deployment

Scope: `aiinsight-cubesandbox`, context `kind-substrate`, dedicated namespace
`vela-control-plane`, Actor atespace `vela-runtime`. Never target
`ax-demo`, ambient databases, or business workloads.

## Prerequisites

- **Substrate v1.1.0 or later** (`runtime/deploy/substrate/README.md`). The
  control plane reaches the router's mTLS `connect-tls` listener on port 8444
  with its Pod identity, so the install must be given
  `--ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/vela-control-plane/sa/vela-control-plane`.
- **A CNI that enforces NetworkPolicy** (Calico is verified). The manifests
  below ship `default-deny` plus per-component allowances, and Substrate's
  WorkerPool NetworkPolicy depends on the same enforcement.
- `PodCertificateRequest`, `ClusterTrustBundle` and
  `ClusterTrustBundleProjection` enabled.
- The images are pinned to `ghcr.io/ai-hermes/vela-control-plane` by digest;
  update both `control-plane.yaml` and `migrate.yaml` from the same job's step
  summary when deploying a new revision.

## Workloads

- `control-plane-api`: 2 replicas, Gin tenant/admin/GET/SSE APIs
- `control-plane-relay`: 1 replica, PostgreSQL outbox → Redis
- `control-plane-dispatcher`: 2 replicas in one Redis consumer group
- `control-plane-reconciler`: 1 replica, per-binding Actor results → PG
- `postgres` and `redis`: 1 replica each, dedicated PVCs

Control-plane components use a non-root, read-only-root image pinned by digest.
They **do not migrate on startup**: the schema must already be at the version
the binary expects (currently **v5**).

Create `control-plane-secrets` and `pg-tls` out of band:

- `control-plane-secrets`:
  - `pg-password`: dedicated control-plane PG password
  - `database-url`: dedicated control-plane connection string (TLS, see below)
  - `actor-token`: credential for the runtime Actor template
  - `admin-token`: independent random token, at least 32 characters
- `pg-tls` (same namespace, `vela-control-plane`): server certificate and key for
  the `postgres` pod, plus the CA the control-plane clients trust:
  - `server.crt`: postgres server certificate (SAN
    `postgres.vela-control-plane.svc.cluster.local`)
  - `server.key`: matching postgres server private key
  - `ca.crt`: CA certificate used to verify the server

Never print or commit values or certificate/key material.

### PostgreSQL TLS certificates

The control-plane components and the migration Job connect to PostgreSQL with
`sslmode=verify-full`, and the `postgres` container serves TLS from `/tls`
(mounted from `pg-tls`, copied to an `emptyDir` by the `prepare-tls`
initContainer so the key is readable by the postgres user). Generate a
throwaway CA and a server certificate once per cluster (or reuse your internal
CA) in a temporary directory outside the repository:

```bash
TLS_DIR=$(mktemp -d)
cat > "$TLS_DIR/server.ext" <<'EOF'
subjectAltName=DNS:postgres.vela-control-plane.svc.cluster.local,DNS:postgres.vela-control-plane.svc,DNS:postgres
EOF

openssl req -x509 -newkey rsa:2048 -nodes -days 3650 \
  -keyout "$TLS_DIR/ca.key" -out "$TLS_DIR/ca.crt" \
  -subj "/CN=vela-control-plane-pg-ca"
openssl req -newkey rsa:2048 -nodes \
  -keyout "$TLS_DIR/server.key" -out "$TLS_DIR/server.csr" \
  -subj "/CN=postgres.vela-control-plane.svc.cluster.local"
openssl x509 -req -in "$TLS_DIR/server.csr" -days 3650 \
  -CA "$TLS_DIR/ca.crt" -CAkey "$TLS_DIR/ca.key" -CAcreateserial \
  -extfile "$TLS_DIR/server.ext" -out "$TLS_DIR/server.crt"

kubectl -n vela-control-plane create secret generic pg-tls \
  --from-file=server.crt="$TLS_DIR/server.crt" \
  --from-file=server.key="$TLS_DIR/server.key" \
  --from-file=ca.crt="$TLS_DIR/ca.crt"
```

The `pg-tls` secret is namespace-scoped; `runtime/deploy/substrate/postgres.yaml`
uses a separate `pg-tls` secret in `vela-runtime`.

The `database-url` value must use TLS with certificate verification (pgx
accepts URL query parameters):

```text
postgresql://vela:<password>@postgres.vela-control-plane.svc:5432/vela?sslmode=verify-full&sslrootcert=/etc/control-plane-pg/ca.crt
```

Only `ca.crt` is projected into the control-plane and migrate pods, at
`/etc/control-plane-pg/ca.crt`; `server.key` stays mounted only in the
`postgres` pod. (In YAML, quote the URL or escape `&` as `&amp;` if embedding it
in an env value; when creating the secret with `kubectl --from-literal`, put
the whole URL in single quotes in the shell.)

Example (with the password already stored in `pg-password`):

```bash
PG_PASSWORD=$(kubectl -n vela-control-plane get secret control-plane-secrets \
  -o jsonpath='{.data.pg-password}' | base64 -d)
kubectl -n vela-control-plane patch secret control-plane-secrets \
  --type=merge -p "{\"stringData\":{\"database-url\":\"postgresql://vela:${PG_PASSWORD}@postgres.vela-control-plane.svc:5432/vela?sslmode=verify-full&sslrootcert=/etc/control-plane-pg/ca.crt\"}}"
```

`control-plane-routing` holds:

- `profiles.json`: the controlled router profile (router address, port, allowed
  atespaces, credential reference).
- `bootstrap.json`: the mapping the migration Job uses to register the tenant
  and the `runtime-1` Agent from the authenticated Actor probe. It does not
  carry or import any API key.

## Fresh deployment

1. Provision the namespace, dedicated PG/Redis, Secrets, and ConfigMaps.
2. Keep the four control-plane deployments at 0 replicas and run the migration
   Job (`migrate.yaml`). It registers the bootstrap tenant/Agent and records
   versioned migrations under one advisory-locked transaction.
3. Issue a tenant API key through the admin API
   (`POST /admin/v1/tenants/vela/api-keys`, plaintext returned once), then
   start the four deployments.
4. Register further Agents with `POST /admin/v1/tenants/:tenantId/agents`;
   registration probes an existing Substrate Actor.

## Updating a release

1. Let CI build and push the new image, then pin its digest in both
   `control-plane.yaml` and `migrate.yaml`.
2. Scale the four deployments to 0, run the migration Job with the new image,
   and verify the schema version before starting them again.
3. To change the runtime image or env, create a new `ActorTemplate` and run
   `kubectl-ate update actor <name> --template <new>` while the Actor is
   suspended; see `runtime/deploy/substrate/README.md` for the Actor UID
   pinning in `actor_bindings`.
