# Substrate lab deployment

Scope: lab host `vela-01`, context `kind-substrate`, dedicated namespace
`vela-control-plane`, Actor atespace `vela-runtime`. Never target
`ax-demo`, ambient databases, or business workloads.

## Lab environment checklist (verified 2026-12-23)

Full host/kind/Substrate/registry commands are in
`runtime/deploy/substrate/README.md`. Control-plane-relevant facts:

- Host `vela-01`, Debian 12 root, kernel **6.12.95** from `bookworm-backports`
  (Substrate v1.1.0 needs Linux >= 6.7 / >= 6.6.23 for overlayfs `lowerdir+`;
  6.1 fails at Actor rootfs compose with `invalid argument`). Docker
  (`docker.io`), kind **v0.32.0**, kubectl, `kubectl-ate` from Substrate v1.1.0
  (`go build -mod=vendor -o /usr/local/bin/kubectl-ate ./cmd/kubectl-ate`),
  local registry `kind-registry` on `127.0.0.1:5001` (`registry:3`).
- Kind cluster `substrate` / context `kind-substrate`: feature gates
  `ClusterTrustBundle`, `ClusterTrustBundleProjection`,
  `PodCertificateRequest`; runtimeConfig `certificates.k8s.io/v1beta1: "true"`;
  `disableDefaultCNI: true`, `podSubnet 10.244.0.0/16`,
  `serviceSubnet 10.96.0.0/12`; extraMounts host `/var/lib/ate` -> node
  `/var/lib/ate`; Calico v3.31.0 VXLAN with
  `CALICO_IPV4POOL_CIDR=10.244.0.0/16`, IPIP Never, VXLAN
  Always; node containerd `certs.d` maps `localhost:5001` ->
  `http://kind-registry:5000` and mirrors `docker.io`; Docker Hub may be
  unreachable, so mirror ghcr with `skopeo copy --override-os linux
  --override-arch amd64 --dest-tls-verify=false` (SSH tunnel to `127.0.0.1:5001`
  if needed). Substrate v1.1.0 images are under
  `localhost:5001/agent-substrate/substrate/*:v1.1.0`; gVisor asset
  (`gs://gvisor/releases/release/20261207.3/x86_64/gvisor.tar.zstd`) cache can
  be preseeded at
  `/var/lib/ate/sandbox-asset-cache/entries/<sha256("sha256:<asset-sha>")>/data`
  (+ `meta.json`), then verify workers Ready.
- Runtime ordering: apply runtime PG/WorkerPool/ActorTemplates, run the runtime
  schema migration one-off Job (`node /app/dist/migrate.js`,
  `VELA_DATABASE_URL`/`VELA_PG_DIRECT_TLS=1`/`VELA_PG_CA_PEM`/`VELA_SCHEMA=vela`;
  otherwise `/readyz` 503 `relation "vela.durable_leases" does not exist`), then
  create `runtime-1` + egress policy, resume and verify `ACTOR_STATE_RUNNING`
  **before** control-plane migration (absent -> `actor health returned 404`).
- AgentGateway: `VELA_MODEL_PROVIDER=agentgateway`,
  `VELA_MODEL_ID=deepseek-v4.1-flash` (verified; `gpt-6-astra` fails upstream
  400 `reasoning effort minimal`). `AGENTGATEWAY_API_KEY` is a secret;
  ActorTemplate v1.1.0 `EnvVar` supports only literal `value` (no
  `secretKeyRef`), so keep it in a 600 file/Secret and inject literally without
  printing/logging. Egress SNI:
  `agentgateway-aii.datarangers-onpremise.volces.com:443` and
  `pg-direct-tls.vela-runtime.svc.cluster.local:5432`.
- Secrets/certs stay outside the repo (`/root/workspace/vela-deploy/`, token
  files like `/root/.ate/token`; dirs 700/files 600); never print/commit. Kind
  clusters are not auto-restored after reboot: recreate cluster/CNI/registry
  wiring, re-seed the gVisor cache if needed, restore secrets, and redeploy
  Substrate -> runtime -> control plane (no automated script in repo).
- `kubectl-ate`: `--context kind-substrate --token-file /root/.ate/token`;
  admin commands need an `api.ate-system.svc` audience token (`kubectl -n
  ate-system create token ate-client --duration 8760h --audience
  api.ate-system.svc`), not the default audience; do not use shared `ate-client`
  in production.

## Prerequisites

- **Substrate v1.1.0 or later** (`runtime/deploy/substrate/README.md`). The
  control plane reaches the router's mTLS `connect-tls` listener on port 8444
  with its Pod identity, so the install must be given
  `--ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/vela-control-plane/sa/vela-control-plane`.
- **Dedicated actors (phase 2/3)**: the `vela-control-plane` namespace carries
  the label `ate.dev/api-access: "true"` (already in `control-plane.yaml`),
  the `allow-api`, `allow-dispatcher` and `allow-reconciler` NetworkPolicies
  allow TCP 443 to `ate-system` / `app: ate-api-server`, and the
  `vela-runtime` atespace grants the control plane's Pod identity `editor` via
  an AccessPolicy. Without the AccessPolicy, ate-api answers
  `PermissionDenied`. API provisions/resumes suspended actors; dispatcher
  resumes them before dispatch; reconciler reclaims leases, retries failed
  provisions, suspends idle actors, and updates drifted egress policies.
- **A CNI that enforces NetworkPolicy** (Calico is verified). The manifests
  below ship `default-deny` plus per-component allowances, and Substrate's
  WorkerPool NetworkPolicy depends on the same enforcement.
- `PodCertificateRequest`, `ClusterTrustBundle` and
  `ClusterTrustBundleProjection` enabled.
- **Images and optional mirror prefix**: repository manifests reference
  canonical upstream/ghcr images (`postgres:18-alpine@sha256:...`,
  `redis:7-alpine@sha256:...`, `nginx:1.27-alpine`,
  `prometheus:v3.15.1@sha256:...`, `python:3.12-alpine`, and
  `ghcr.io/ai-hermes/vela-*`). Use `deploy-all.sh` with `--image-registry` and
  `--image-prefix` (or env `IMAGE_REGISTRY`/`IMAGE_PREFIX`) to rewrite those
  refs to your own mirror, e.g. registry
  `registry.example.com` + prefix `/container` produces
  `registry.example.com/container/<repo>`. Explicit full
  image refs that already contain a registry are left unchanged. The runtime
  image is used in ActorTemplates/migration Job; Studio is deployed separately
  per the [Studio deployment guide](https://github.com/ai-hermes/vela-apps/blob/main/studio/deploy/kubernetes/README.md).
  For manual manifest applies, use `scripts/image_refs.py` (see "Image preparation" below).

## Workloads

- `control-plane-api`: 2 replicas, Gin tenant/admin/GET/SSE APIs
- `control-plane-relay`: 1 replica, PostgreSQL outbox → Redis
- `control-plane-dispatcher`: 2 replicas in one Redis consumer group
- `control-plane-reconciler`: 1 replica, per-binding Actor results → PG
- `postgres` and `redis`: 1 replica each as `StatefulSet`s (`serviceName`
  `postgres-headless`/`redis-headless`, stable pods `postgres-0`/`redis-0`) with
  `volumeClaimTemplates` (`data`, 5Gi/2Gi RWO → PVCs `data-postgres-0`/
  `data-redis-0`) and `persistentVolumeClaimRetentionPolicy: {whenDeleted: Retain,
  whenScaled: Retain}`. The `postgres`/`redis` ClusterIP Services, selectors and
  NetworkPolicies are unchanged; `postgres-headless`/`redis-headless` provide
  StatefulSet pod DNS.

## PostgreSQL/Redis StatefulSets and legacy migration

`control-plane.yaml` declares `StatefulSet postgres` and `StatefulSet redis`
with `replicas: 1`, `serviceName` pointing at their headless Services
(`postgres-headless`/`redis-headless`), `persistentVolumeClaimRetentionPolicy`
explicitly `Retain` for delete/scale-down, and `volumeClaimTemplates` named `data`:

| Workload | Pod | PVC (generated) | Size / access |
| --- | --- | --- | --- |
| `StatefulSet/postgres` | `postgres-0` | `data-postgres-0` | 5Gi RWO |
| `StatefulSet/redis` | `redis-0` | `data-redis-0` | 2Gi RWO |

Verify topology and data claims:

```bash
kubectl --context kind-substrate -n vela-control-plane get statefulset,pvc,pod
# rollout status (both should be "successfully rolled out")
kubectl --context kind-substrate -n vela-control-plane rollout status statefulset/postgres
kubectl --context kind-substrate -n vela-control-plane rollout status statefulset/redis
```

Update semantics: both StatefulSets use `updateStrategy: RollingUpdate`.
Because there is a single replica with an RWO volume, the controller terminates
`postgres-0`/`redis-0` before recreating it with the updated pod template (no
surge of a second writer); expect brief downtime during pod replacement and
plan upgrades/backups accordingly. The PVCs `data-postgres-0`/`data-redis-0`
are retained and reattached unchanged across pod restarts/rollouts, so data is
preserved; do not delete the PVCs to "reset" a workload unless you intend to
lose data. Always take a PostgreSQL backup (`backup-postgres.sh`) before
upgrading images or modifying the StatefulSets.

Pod template fields are updated in place by the StatefulSet rolling update above.
Only the immutable StatefulSet fields (`serviceName`, `selector`,
`podManagementPolicy`, `volumeClaimTemplates`, and similar creation-time fields)
cannot be patched after creation. To change those immutable fields, delete the
StatefulSet with `--cascade=orphan`, re-apply the manifest, then delete the old
pod so it is recreated by the new StatefulSet while keeping the same PVC:

```bash
kubectl --context kind-substrate -n vela-control-plane delete statefulset postgres --cascade=orphan
kubectl --context kind-substrate -n vela-control-plane apply -f control-plane/deploy/kubernetes/control-plane.yaml
kubectl --context kind-substrate -n vela-control-plane delete pod postgres-0
```

(Do not use the wholesale `apply -f control-plane.yaml` on a live cluster
without preserving `control-plane-routing`; use `deploy-all.sh` or apply only
the StatefulSet document.) To change `volumeClaimTemplates`, delete the
StatefulSet with `--cascade=orphan`, keep the existing PVC if its size/spec is
still desired, delete and re-apply the StatefulSet only after backing up data,
or create a new StatefulSet/claim and migrate the data.

### Migrating a lab install from legacy Deployments/PVCs

Older lab manifests created `Deployment postgres` + standalone
`PersistentVolumeClaim postgres-data` and `Deployment redis` + standalone
`PersistentVolumeClaim redis-data`. They must not coexist with the new
StatefulSets:

- The StatefulSets select the same `app: postgres` / `app: redis` labels, so
  applying the new manifest beside the old Deployments would run two pods
  selecting the same Service/label set.
- StatefulSet `volumeClaimTemplates` cannot reference an existing PVC by name.
  The new pods would bind newly created, empty `data-postgres-0`/
  `data-redis-0` PVCs instead of the old `postgres-data`/`redis-data` volumes.
- `deploy-all.sh` preflight fails if legacy `deployment/postgres|redis` still
  exist, or if legacy `postgres-data`/`redis-data` PVCs remain without their
  StatefulSet; it never deletes volumes automatically.

One-time migration (PostgreSQL backup/restore; reversible via dump):

1. Take and validate a fresh PostgreSQL backup, and optionally preserve Redis:
   ```bash
   control-plane/deploy/scripts/backup-postgres.sh
   DUMP=$(ls -1t /root/workspace/vela-deploy/backup/vela-*.dump | head -1)
   control-plane/deploy/scripts/restore-postgres.sh --drill "$DUMP"
   ```
   Redis stores transient streams/AOF state; if you need to preserve it, copy
   `/data` off the old `redis-data` PVC (for example with a temporary helper
   pod mounting the old PVC, or `kubectl cp` from the old pod if `tar` exists)
   before deleting the PVC, and copy it into `data-redis-0` afterwards;
   otherwise the new empty Redis volume is recreated and the PostgreSQL outbox
   relay re-propagates pending work.
2. Stop control-plane writers and wait for their pods to terminate:
   ```bash
   kubectl --context kind-substrate -n vela-control-plane scale deployment \
     control-plane-api control-plane-relay control-plane-dispatcher control-plane-reconciler --replicas=0
   kubectl --context kind-substrate -n vela-control-plane wait --for=delete pod \
     -l app=vela-control-plane --timeout=120s
   ```
3. Delete the legacy Deployments. Delete the old standalone PVCs only after the
   backup/drill succeeded (they are not reused by the StatefulSet; keeping them
   blocks `deploy-all.sh` preflight):
   ```bash
   kubectl --context kind-substrate -n vela-control-plane delete deployment postgres redis
   kubectl --context kind-substrate -n vela-control-plane delete pvc postgres-data redis-data
   ```
   If you want to keep the old PVs for forensics, verify the storage class
   `reclaimPolicy` and copy data out first; deleting the old PVC may delete the
   underlying local-path volume.
4. Deploy the new topology and restore the dump:
   ```bash
   control-plane/deploy/scripts/deploy-all.sh --control-plane-image <image>
   # Wait for statefulset/postgres + statefulset/redis (deploy-all.sh does this
   # before the migration Job). Then stop writers again and restore the dump:
   kubectl --context kind-substrate -n vela-control-plane scale deployment \
     control-plane-api control-plane-relay control-plane-dispatcher control-plane-reconciler --replicas=0
   kubectl --context kind-substrate -n vela-control-plane wait --for=delete pod \
     -l app=vela-control-plane --timeout=120s
   control-plane/deploy/scripts/restore-postgres.sh --live "$DUMP" --yes
   # Scale the four app Deployments back to their lab replicas (api=2, relay=1,
   # dispatcher=2, reconciler=1); run the migration Job again if the dump
   # schema is older than the binary expects.
   ```
   `backup-postgres.sh`/`restore-postgres.sh` select the postgres pod by
   `app=postgres`, so they work unchanged with the stable pod name `postgres-0`.
   Provision the archive's migration and runtime roles in the target cluster
   first. Restore preserves schema and object grants and revokes. It checks the
   runtime group's schema access before promoting a backup that has the role split.
5. Verify data and stable identity:
   ```bash
   kubectl --context kind-substrate -n vela-control-plane get statefulset,pvc,pod
   kubectl --context kind-substrate -n vela-control-plane exec pod/postgres-0 -c postgres -- \
     psql -U vela -d vela -Atc 'SELECT max(version) FROM vela.schema_migrations;'
   ```

Fresh installs need no migration: the StatefulSets create
`data-postgres-0`/`data-redis-0` automatically on first start.

Control-plane components use a non-root, read-only-root image. They **do not
migrate on startup**: the schema must already be at the version the binary
expects (currently **v41**, see `control-plane/migrations/embed.go`). Run the
migration Job from `migrate.yaml`. Its manifest name is currently
`control-plane-migrate-v12` (historical name; `deploy-all.sh` reads the Job
name from the manifest).

### Console sessions and proxy TLS

- Schema v10 adds `vela.console_sessions`; bearer API clients are unchanged.
- Plain `kubectl port-forward` over HTTP makes the default
  `CONTROL_SESSION_COOKIE_SECURE=auto` omit the cookie `Secure` attribute.
  Production TLS termination must either forward `X-Forwarded-Proto: https` or
  set `CONTROL_SESSION_COOKIE_SECURE=true`; do not run production console
  sessions over plain HTTP. The TLS gateway (`gateway.yaml`, see below)
  terminates TLS with `vela-tls` and always forwards
  `X-Forwarded-Proto: https` to console, so `auto` sets `Secure` cookies over
  the gateway.
- `CONTROL_SESSION_TTL` (default `12h`) controls browser session lifetime.
  `POST /auth/logout`, tenant API key revocation, and admin token rotation
  invalidate sessions immediately. Session cookies are `HttpOnly`,
  `Path=/`, `SameSite=Lax`; writes from cookie sessions require
  `X-CSRF-Token`. Never log cookie values, CSRF tokens, API keys, or admin
  tokens.

Create `control-plane-secrets` and `pg-tls` out of band:

- `control-plane-secrets`:
  - `pg-password`: PostgreSQL initialization account password
  - `migrate-database-url`: migration Job connection as the schema owner
  - `database-url`: API, relay, dispatcher, and reconciler connection as the runtime login
  - `actor-token`: credential for the runtime Actor template
  - `admin-token`: independent random token, at least 32 characters
  - `policy-secret-key`: independent 32-byte key for Policy Hook / callback
    secret encryption (`CONTROL_POLICY_SECRET_KEY`). Generate it, e.g.
    `openssl rand -base64 32` (or 64 hex chars). **Back it up**: it is not
    derivable from any other secret, and losing it makes existing hook/callback
    secrets undecryptable. The API and reconciler Deployments load it through
    `secretKeyRef` with `optional: true` (see `control-plane.yaml`), so a
    rebuild from this file carries the key over instead of silently dropping
    it. Without it the API starts normally but hook creation returns 503
    `secret encryption unavailable` and existing hooks fail closed. See
    `docs/api-contract.md` (policy hooks) and `docs/policy-hooks.md` §1.1.
  - `policy-secret-key-version`: current key version
    (`CONTROL_POLICY_SECRET_KEY_VERSION`), a positive integer. It **requires**
    `policy-secret-key` (`CONTROL_POLICY_SECRET_KEY`) to be configured as well;
    setting it without the key makes the API and reconciler fail at startup
    with `CONTROL_POLICY_SECRET_KEY_VERSION requires
    CONTROL_POLICY_SECRET_KEY`. When unset, the default is `1` if only
    `policy-secret-key` is set, or `2` if `policy-secret-key-previous` is also
    set.
  - `policy-secret-key-previous`: **optional** — previous 32-byte key used only
    during rotation (`CONTROL_POLICY_SECRET_KEY_PREVIOUS`). To rotate, set the
    old key here and the new key in `policy-secret-key`, then bump
    `policy-secret-key-version` by **exactly one** (the previous key is
    assigned `current - 1`), and restart the API and reconciler. The control
    plane only re-encrypts a hook's secret when that hook's secret is replaced,
    so keep `policy-secret-key-previous` until **every** stored hook/callback
    secret has been replaced under the new version, then drop it.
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

Both connection URLs target `postgres.vela-control-plane.svc:5432/vela` with
TLS certificate verification. Include
`sslmode=verify-full&sslrootcert=/etc/control-plane-pg/ca.crt` in each URL.
Only `ca.crt` is projected into the control-plane and migrate pods, at
`/etc/control-plane-pg/ca.crt`. The `server.key` stays in the postgres pod.

### PostgreSQL roles

Provision the roles in the control-plane PostgreSQL cluster before running the
schema v41 migration. On a fresh deployment, start PostgreSQL first and run
the following as the database administrator:

```sql
CREATE ROLE vela_control_runtime NOLOGIN;
CREATE ROLE vela_control_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
GRANT vela_control_runtime TO vela_control_app WITH INHERIT TRUE, SET FALSE;
GRANT CONNECT ON DATABASE vela TO vela_control_app;

CREATE ROLE vela_control_migrate LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
GRANT CONNECT, CREATE ON DATABASE vela TO vela_control_migrate;
```

Set separate login passwords through your secret management process and populate
the two Secret keys with the corresponding TLS connection URLs. Keep the
runtime login and group out of the migration role and any privileged roles.

On an existing installation, create the runtime group and login as above
before running v41. Use the existing owner of the `vela` schema and objects
as the migration login, typically the original `vela` account. The
`claim_audit_event` and `finish_audit_event` functions retain the migration
owner. The Job applies the grants to existing business and audit objects,
including databases that ran 038 before the runtime group existed. If the group
is absent when 041 runs, the migration emits a PostgreSQL warning and records
v41 while skipping the grants. After provisioning the roles, apply
`control-plane/migrations/041_control_runtime_privileges.sql` as the migration
owner. Check grants on tables and sequences created after 041 and add any
missing permissions before switching the deployments to the runtime URL.

The migration sets default privileges without `FOR ROLE`. Only future objects
created by the login that executes it get those defaults, including
`SELECT` and `INSERT` on new tables in `vela`. Grant additional business DML
explicitly in the migration for the table that needs it. For protected tables,
revoke inherited default grants from the group and grant only the documented
access. The audit worker writes through the functions and has only restricted
outbox access. With `CONTROL_AUDIT_EVENTS_ENABLED=true`, verify
`vela_audit_store_privileged_runtime` is 0 after startup.

### Routing configuration

`control-plane-routing` holds:

- `profiles.json`: the controlled router profile (router address, port, allowed
  atespaces, credential reference). For dedicated actors the `substrate` profile
  also carries:
  - `ateApiAddr`: `api.ate-system.svc:443` (overrides
    `CONTROL_ATE_API_ADDR`; TLS ServerName defaults to
    `CONTROL_ATE_API_SERVER_NAME=api.ate-system.svc`, dialed as
    `dns:///api.ate-system.svc:443` with `round_robin`);
  - `actorTemplate`: the ActorTemplate used for lazily created per-aggregate
    Actors (fallback for `pi-durable`). Set this to the template actually
    installed in `vela-runtime` (the example
    `runtime/deploy/substrate/actor-template.json` is named `runtime`);
  - `adapterTemplates`: map of harness adapter to ActorTemplate name selected
    by an Agent's `harnessAdapter` (template names are
    environment-configurable). The `runtime-v13` / `runtime-openai-v1` values
    in the manifest's `profiles.json` are **placeholders**: replace them per
    environment with the ActorTemplate names actually created on your cluster
    before use (the lab's live ConfigMap uses its own installed names — never
    copy a lab value into the repository manifest);
  - `egressRules`: the per-Actor EgressPolicy template, two `tlsPassthrough`
    rules — PostgreSQL 5432 exact SNI
    `pg-direct-tls.vela-runtime.svc.cluster.local` and LLM host 443 exact
    hostname `agentgateway-aii.datarangers-onpremise.volces.com`.
- `bootstrap.json`: the mapping the migration Job uses to register the tenant
  and the `runtime-1` Agent from the authenticated Actor probe. It does not
  carry or import any API key.

Legacy `credentialEnv` use is fail-closed (`docs/credential-obo-governance.md`
§5.1, P7c): a profile using it loads only when the profile/ref pair appears on
the operator-approved list read from `CONTROL_CREDENTIAL_ENV_EXEMPTIONS_FILE`
and its `expiresAt` has not passed. The manifest ships that list in the
separate `control-plane-credential-env-exemptions` ConfigMap (applied by
`deploy-all.sh` from `control-plane.yaml`, not part of the manually managed
`control-plane-routing`), mounted at `/etc/control-plane-exemptions` on the
api/dispatcher/reconciler Deployments and the migration Job. It approves only
`substrate`/`vela` until `2028-01-01T00:00:00Z`: renew the dated entry or
migrate those refs to `credentialFiles` before then, otherwise startup fails
closed. Existing deployments upgrading to this version must apply the new
ConfigMap and the updated Deployments/Job (the exemptions env var and mount)
together with the image.

`deploy-all.sh` intentionally filters `control-plane-routing` out of the
manifest apply and never overwrites it. Create it manually before the first
deploy (or update it out of band), e.g.:

```bash
kubectl --context kind-substrate -n vela-control-plane create configmap control-plane-routing \
  --from-file=profiles.json=/path/to/profiles.json \
  --from-file=bootstrap.json=/path/to/bootstrap.json
```

Use the shape in `control-plane.yaml` as the template, but set
`actorTemplate`/`adapterTemplates` to the ActorTemplate names installed in
`vela-runtime`. Never run `kubectl apply -f control-plane.yaml` wholesale on an
initialized cluster (it would overwrite live routing data).

### Runtime state location and Revert (#176)

The #176 deployment contract adds `runtimeStateLocation` to the control-plane
deployment or profile configuration for a binding. Set it according to the
actual durable submission store. The field accepts `snapshot` (the default
when omitted) or `external`. The recovery worker uses the binding's deployment
configuration. Scope the declaration to the runtime deployment when a cluster
runs runtimes with different storage. This field is control-plane configuration.

| `runtimeStateLocation` | Storage used by the binding | Compensation after guarded Revert |
| --- | --- | --- |
| `external` | State outside the Actor snapshot. For `pi-durable`, use `external` when the resumed Actor reconnects to the same durable PostgreSQL store and harness identity. | Notify tenants with `workspace_rollback`. Check original requests, waits and child submissions with GET on the verified binding. Reconciliation sends no POST, declares no messages lost due to Revert, reopens no waits and sends no compensating cancels. Handle an independent `404` via the existing lost-submission checks. |
| `snapshot` | State captured with the Actor, such as the shipped OpenAI Agents file store on the snapshotted volume. | Advance the Revert epoch once. Under the recovery fence, reconcile old references by GET before sending any POST. Apply the compensation below before reopening dispatch. |

Automatic Revert requires platform support for UID/version guards, a confirmed
`CRASHED` Actor whose original worker is gone, and a usable `COMPLETED` durable
snapshot. Hold the recovery lease and fence through Revert, resume, identity and
harness probe, and reconciliation. Audit the rollback with the snapshot
identifier. Retry inconclusive checks under the fence. The Revert gate is
independent of Q2's image-volume replacement gate. Normal sleep and wake
continue to follow [v2 §4.7](../../../docs/runtime-protocol-v2.md#47-挂起态与休眠).

For `snapshot` recovery, look up runtime references by binding, Revert epoch and
submission ID. Check old references against the snapshot boundary before
allowing any runtime POST. Use the recorded admission or delivery times and the clock
skew window, checking all relevant records if that information is missing.
Only proxy surviving references. If an ID was lost, return the old
control-plane outcome even if the numeric ID is later reused.

- If a targeted wait was rolled back, void the old wait. Create a fresh wait
  and delivery key only if GET confirms the same pending target is unresolved.
  Keep the original receipt and its replay result.
- Treat an untargeted message accepted after the snapshot as lost. Preserve its
  receipt, including `inputId` and `createdSubmissionId` or its absence. Never
  repost its payload automatically or use POST to test whether it survived.
  Notify the tenant so it can decide whether to send a new input.
- Mark a confirmed missing child or admitted parent as `unknown_submission`
  with reason `snapshot_rollback`. Keep the child's loss associated with the
  original receipt. Preserve existing terminal outcomes, settlement, final
  snapshots and imported artifacts. After all GET checks, cancel still-present
  work already settled after the snapshot and redeliver recorded cancel intents
  confirmed to remain applicable. External effects may already have occurred.

Both state locations produce a workspace notice for requests that were
nonterminal at Revert and requests settled after the capture boundary.
For `snapshot`, affected requests also receive any applicable loss notices.
Record notices idempotently. Expose `rollbackNotices[]` in request detail and
the existing `request` SSE frame while the stream is open. Later notices on
terminal requests are available in detail. Receipt replay keeps the original
`202` and IDs. Complete recovery rules are in
[Actor Delivery §3.4](../../../docs/actor-delivery.md#34-4-dedicatedshared-休眠唤醒active-switch-与-substrate-版本门槛).

## Dedicated actors prerequisites

1. **Namespace label** — `vela-control-plane` must have
   `ate.dev/api-access: "true"` (included in `control-plane.yaml`; verify with
   `kubectl get ns vela-control-plane --show-labels`).
2. **atespace AccessPolicy** — grant the control plane's Pod identity `editor`
   on atespace `vela-runtime`. Admin `kubectl-ate` commands require a token
   with the `api.ate-system.svc` audience:

   ```bash
   umask 077
   mkdir -p /root/.ate
   kubectl --context kind-substrate -n ate-system create token ate-client \
     --duration 8760h --audience api.ate-system.svc > /root/.ate/token
   kubectl-ate --context kind-substrate --token-file /root/.ate/token \
     create access-policy -a vela-runtime -f - <<'EOF'
   members:
     - user:spiffe://cluster.local/ns/vela-control-plane/sa/vela-control-plane
   role: editor
   EOF
   ```

   Do **not** use a shared `ate-client` ServiceAccount token in production;
   use an individual user token (`--token-file`) so the grant is attributable
   and revocable. The `--context` is the lab context (`kind-substrate`).
3. **profiles.json** — the `substrate` profile carries `ateApiAddr`,
   `actorTemplate`, `adapterTemplates`, and `egressRules` (see above); keep
   `runtime/deploy/substrate/egress-policy.json` in sync with `egressRules`
   and template names aligned with the ActorTemplates installed in
   `vela-runtime`.
4. **Schema v41 / runtime actor ready** — run the runtime schema migration
   and resume `runtime-1` first (`runtime/deploy/substrate/README.md`), then
   run the migration Job from `migrate.yaml` (currently
   `control-plane-migrate-v12`) before starting the control-plane deployments.
5. **Capacity** — one 1000m worker holds one Actor, so dedicated Actor count =
   active aggregate count (plus Agent-level Actors). Scale the workerpool
   `replicas` to the expected active aggregates:
   `kubectl -n vela-runtime patch workerpool runtime --type=merge -p '{"spec":{"replicas":8}}'`.
   When capacity is exhausted, `CreateActor`/`ResumeActor` returns
   `ResourceExhausted` and the tenant request fails with retryable
   `503 {"error":"dedicated actor provisioning is unavailable"}` (no request
   row is written).

## Fresh deployment

1. Install Substrate v1.1.0 and prepare the runtime side per
   `runtime/deploy/substrate/README.md`: create `vela-runtime` + atespace +
   AccessPolicy, runtime `pg-tls`/`pg-auth` secrets, runtime PostgreSQL,
   WorkerPool (local registry `workerImage`), ActorTemplates, run the runtime
   schema migration one-off Job, then create `runtime-1`, its egress policy,
   resume and verify `ACTOR_STATE_RUNNING`. The control-plane migration probes
   this Actor; if it is absent migration fails with
   `actor health returned 404`.
2. Provision namespace `vela-control-plane` (label
   `ate.dev/api-access: "true"`), StatefulSets `postgres`/`redis` (`postgres-0`/
   `redis-0`, PVCs `data-postgres-0`/`data-redis-0`), `pg-tls` (separate
   namespace-scoped cert), Secrets `control-plane-secrets` (`pg-password`,
   `migrate-database-url`, `database-url`, `actor-token`, `admin-token`), and ConfigMap
   `control-plane-routing` (`profiles.json` + `bootstrap.json`, created
   manually; the `control-plane-credential-env-exemptions` ConfigMap is
   applied from `control-plane.yaml`). Provision the PostgreSQL roles once PostgreSQL is ready.
   Keep the four control-plane deployments at 0 replicas until the
   migration Job from `migrate.yaml` (currently
   `control-plane-migrate-v12`, schema v41) succeeds. It registers the bootstrap
   tenant/Agent and records versioned migrations under one advisory-locked
   transaction. `deploy-all.sh` performs this base → migration → apps order
   automatically.
3. Issue a tenant API key through the admin API
   (`POST /admin/v1/tenants/vela/api-keys`, plaintext returned once), then
   start the four deployments.
4. Register further Agents with `POST /admin/v1/tenants/:tenantId/agents`;
   registration probes an existing Substrate Actor. For per-aggregate
   isolation add `"isolationPolicy": "dedicated"` (default `"shared"`):

   ```json
   {
     "name": "assistant-dedicated",
     "clusterId": "substrate",
     "atespace": "vela-runtime",
     "actorName": "runtime-routing-3",
     "credentialRef": "vela",
     "isDefault": false,
     "isolationPolicy": "dedicated",
     "harnessAdapter": "openai-agents"
   }
   ```

   `isolationPolicy` and `harnessAdapter` are immutable after registration
   (`PATCH` with either returns `409`); switch them by registering a new Agent.
   `harnessAdapter` defaults to `pi-durable` and is validated against the
   probed Actor's `/capabilities.harness` (mismatch → `409`, unreadable →
   `503`). For `dedicated` Agents it also selects the
   `adapterTemplates[harnessAdapter]` ActorTemplate used for per-aggregate
   Actors.
5. Inspect per-aggregate bindings (admin token required):

   ```bash
   curl -sS -H "Authorization: Bearer $ADMIN_TOKEN" \
     "$BASE/admin/v1/tenants/vela/agents/$AGENT_ID/aggregate-bindings" | jq .
   ```

   Each entry shows `aggregateId`, `state`, `actorName`, `generation`, optional
   `actorUid`, `bindingId`, `harnessId`, `lastActivityAt`, `lastError`.

## API rate limiting and hardening

`control-plane-config` sets `CONTROL_RATE_LIMIT_RPS=50` and
`CONTROL_RATE_LIMIT_BURST=100` for the API deployments. Limits apply only to
authenticated `/v1/*` (per tenant) and `/admin/v1/*` (shared admin bucket);
`/healthz`, `/readyz`, `/metrics`, `/openapi.yaml`, and `/auth/*` are exempt
from these tenant/admin buckets.
Exceeded buckets return `429 {"error":"rate limit exceeded"}` with
`Retry-After` and `X-RateLimit-*` headers. Defaults in code are `0`/`0`
(disabled); `CONTROL_RATE_LIMIT_BURST=0` uses `max(1, rps*2)`. Counters are
in-memory per API replica: with `control-plane-api` at 2 replicas each replica
enforces the configured rate independently (effectively 2x aggregate capacity)
and there is no Redis/DB dependency. Lower the values if you need a tighter
effective cluster rate.

The credential endpoints (`POST /auth/tenant/login`,
`POST /auth/admin/login`, `POST /auth/logout`) share one token bucket keyed by
client IP (brute-force protection for login): `CONTROL_AUTH_RATE_LIMIT_RPS`
(default `5`, `0` disables) and `CONTROL_AUTH_RATE_LIMIT_BURST` (default `10`;
`0` uses `max(1, rps*2)`). `GET /auth/session` is deliberately split into its
own bucket (`CONTROL_AUTH_SESSION_RATE_LIMIT_RPS`, default `50`, `0` disables;
`CONTROL_AUTH_SESSION_RATE_LIMIT_BURST`, default `100`, `0` uses
`max(1, rps*2)`) because the Studio BFF resolves it server-side for every
browser, so all browsers behind one Studio pod share that pod's egress IP.
Both buckets are independent from the tenant/admin buckets, so exhausting
logins never blocks normal API traffic or session resolution (and vice
versa).

**Trusted proxies (production must configure explicitly):** gin trusts every
proxy by default, so client IPs come from a caller-supplied
`X-Forwarded-For` unless restricted. `CONTROL_TRUSTED_PROXIES` (comma-separated
IPs/CIDRs, default empty = trust no proxy) controls this; invalid entries fail
startup. With it unset the control plane uses the direct peer `RemoteAddr`
and ignores `X-Forwarded-For`, so XFF cannot spoof the rate-limit bucket key
even in the lab. In production set
`CONTROL_TRUSTED_PROXIES` to the ingress/gateway source addresses (e.g. the
gateway Service CIDR) so each bucket reflects the real client; the gateway
must still set/overwrite `X-Forwarded-For` (`gateway.yaml` does) rather than
append untrusted values. Add the value to the `control-plane-config`
ConfigMap alongside the other rate-limit keys.

`CONTROL_DB_MAX_CONNS` (default `16`, must be >0) sets the pgx pool per process.
The lab ConfigMap sets `CONTROL_DB_MAX_CONNS=12`: 6 long-lived processes ×
(12 pool + 1 listener) ≈ 78 connections, leaving headroom under PostgreSQL's
default `max_connections=100`. Raise PostgreSQL `max_connections` before
raising this value.

`GET /openapi.yaml` serves the embedded OpenAPI document without auth. Every
response carries `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`,
`Referrer-Policy: no-referrer`, `Content-Security-Policy: frame-ancestors 'none'`,
and `X-Request-Id` (echoed when valid, else generated); unknown paths return
`404 {"error":"not found"}` and wrong methods `405 {"error":"method not allowed"}`.

## Dedicated actors phase 2/3 controls

Defaults are sufficient for the lab; override via the `control-plane-config`
ConfigMap or deployment env:

- `CONTROL_IDLE_SUSPEND_AFTER` (default `10m`; `0`/`0s` disables automatic
  idle suspend). Reconciler suspends active aggregates with no
  `queued/admitted` requests whose `last_activity_at` (or `created_at`) is
  older than the threshold. It first calls runtime `POST /prepare-sleep`
  (`CONTROL_SUSPEND_PREPARE_TIMEOUT`, default `5s`); a 409 means the Actor is
  busy and the candidate is skipped. `SuspendActor` is followed by a
  conditional DB update; a missed update is recovered by the dispatcher/API
  resume path.
- `CONTROL_DEDICATED_MAX_AGGREGATES_PER_AGENT` (default `20`; `0` unlimited):
  new aggregate mappings beyond the quota fail with `503` and
  `reason=quota_exceeded`, without inserting a placeholder or request. Reusing
  an existing active/suspended aggregate is not limited.
- Failed provisioning backoff/retry:
  `CONTROL_FAILED_RETRY_MAX_ATTEMPTS` (default `5`; `0` disables automatic
  retry), `CONTROL_FAILED_RETRY_BASE` (default `30s`),
  `CONTROL_FAILED_RETRY_MAX` (default `10m`). Expired `provisioning` leases
  are reclaimed to `failed` by the reconciler; successful provisioning resets
  `retry_count`/`next_retry_at`. A client request still retries a failed
  aggregate immediately.
- Egress template drift: provisioning records `egress_template_hash`;
  reconciler compares it with the profile's `egressRules` and updates the
  ate-api policy. Running actors use prepare-sleep → `SuspendActor` →
  `UpdateActorEgressPolicy` → `ResumeActor` → probe; suspended actors update
  in place. Busy actors are skipped and retried next pass; `NotFound` is
  logged and skipped.
- Dispatcher resume fallback: before dispatching a dedicated binding the
  dispatcher explicitly resumes `suspended` aggregates; when the DB still says
  `active` but the Actor was suspended externally, `Ready`/`Submit` failures
  trigger a forced `ResumeActor` + probe and one retry.
- Capacity: `ResourceExhausted` from ate-api during provision/resume emits
  structured `capacity_exhausted` logs with tenant/agent/aggregate/actor_name
  and keeps `last_error`; no external metrics system is used.

Phase 3 controls (introduced in schema v11; defaults are sufficient for the lab, override via
`control-plane-config` ConfigMap or deployment env — note
`control-plane.yaml` is intentionally unchanged in this branch, add the env key
to the ConfigMap before enabling):

- `CONTROL_AGGREGATE_DELETE_AFTER` (default `0` disabled; non-negative
  duration such as `24h`; `0`/`0s` disables). Reconciler moves idle
  `suspended` aggregates with no `queued/admitted` requests and
  `COALESCE(last_activity_at, suspended_at, updated_at)` older than the
  threshold to `deleting`, calls `DeleteActor` (`NotFound` tolerated), and marks
  them `retired` while keeping binding/history. Failures keep `deleting` with
  `last_error` for next-tick compensation. It deletes only the Substrate Actor;
  pi-durable harness data in the runtime PostgreSQL is **never** deleted
  automatically.
- Actor loss / UID drift: reconciler `ReconcileIdentity` checks active/suspended
  aggregates in bounded batches via ate-api `GetActor`. `NotFound` or UID
  mismatch marks `failed` (`actor not found` / `actor uid drift`), fails
  queued/admitted requests on the old binding (`actor_lost` /
  `actor_uid_drift`), and the existing failed retry flow recreates the same
  actor name with a new UID and new binding row (`actor_replaced` fails any
  remaining old-binding requests). `SUSPENDED` is normal; transient ate-api
  errors are logged and skipped.
- Manual admin lifecycle: `POST .../aggregate-bindings/:aggregateId/retire`
  (idempotent, 409 on in-flight, deletes Actor, state `retired`, keeps history)
  and `POST .../aggregate-bindings/:aggregateId/reset` (409 on in-flight,
  deletes old Actor, increments `generation`, computes a new deterministic v2
  actor name, sets `state=retired`/`active_binding_id=NULL`; the next request
  provisions a fresh Actor/harness namespace; old bindings retained).
- Metrics/audit: `vela_aggregate_delete_total{outcome}`,
  `vela_aggregate_reset_total{outcome}`, `vela_aggregate_lost_total{reason}`;
  audit events `aggregate.delete`, `aggregate.retire`, `aggregate.reset`,
  `aggregate.actor_lost`, `aggregate.uid_drift`. See `docs/observability.md`.

## TLS gateway and optional Ingress

`gateway.yaml` adds a non-root nginx TLS gateway for the kind lab (which has
no Ingress Controller). Contract with the console manifest (owned by the
console branch / main agent):

- Console Deployment/Service `console` in `vela-control-plane`, Service port
  `80` (`targetPort: http`), pod label `app: console`; the console pod listens
  on unprivileged container port `8080` as non-root uid/gid `101` with
  `readOnlyRootFilesystem: true` and an emptyDir `/tmp`. Console nginx proxies
  `/api/` to the control-plane API.
- Console NetworkPolicy allows ingress on the pod port `8080` only from pods
  labeled `app: gateway` in the same namespace (the Service stays on port `80`).
- Gateway Deployment `gateway` (pod label `app: gateway`, Service
  `gateway:443 -> 8443`, image `nginx:1.27-alpine` by default)
  proxies everything to `http://console.vela-control-plane.svc.cluster.local:80`
  and sets `X-Forwarded-Proto: https`; its `allow-gateway` egress
  NetworkPolicy allows the console Pod port `8080`.
- The gateway mounts the TLS Secret `vela-tls` (`kubernetes.io/tls`, keys
  `tls.crt`/`tls.key`) at `/etc/nginx/tls` with `defaultMode: 0440` and
  `fsGroup: 101`; it runs with `readOnlyRootFilesystem: true`, `/tmp` as an
  emptyDir, and nginx config from ConfigMap `gateway-nginx`. It skips the
  image entrypoint (`command: ["nginx", "-g", "daemon off;"]`) because the
  official entrypoint scripts expect root/writable rootfs.
- **Deploy console before gateway**: nginx resolves the `console` Service name
  at startup; if the console Service does not exist the gateway pod
  crashloops until it does.

Generate the self-signed certificate and Secret (not committed to git):

```bash
control-plane/deploy/scripts/gen-self-signed-cert.sh
# prints the kubectl create secret tls vela-tls ... | kubectl apply -f - command
kubectl --context kind-substrate -n vela-control-plane create secret tls vela-tls \
  --cert=/root/workspace/vela-deploy/secrets/tls/tls.crt \
  --key=/root/workspace/vela-deploy/secrets/tls/tls.key \
  --dry-run=client -o yaml | kubectl --context kind-substrate apply -f -
kubectl --context kind-substrate apply -f control-plane/deploy/kubernetes/gateway.yaml
```

Verify through a port-forward (`curl --cacert ... https://127.0.0.1:8443/healthz`
and `/api/auth/session`; the cert SANs include `127.0.0.1`, `localhost`,
`gateway`, `gateway.vela-control-plane.svc[.cluster.local]`, `vela.local`, and
`*.vela-control-plane.svc.cluster.local`). See `docs/operations-runbook.md`
§2 for Secure cookie verification and production cert-manager/real-certificate
rotation.

`ingress.yaml` is the optional production path when ingress-nginx exists. It
is mutually exclusive as the *external* exposure path with port-forwarding to
`gateway`: the Ingress terminates browser TLS with `vela-tls` and re-encrypts
(`backend-protocol: HTTPS`, lab `proxy-ssl-verify: "off"`) to Service
`gateway:443`, preserving the `app: gateway` console NetworkPolicy contract.
Do not point the Ingress directly at the console Service unless you also
allow ingress-controller pods in the console NetworkPolicy. Replace the
example host `vela.example.com` and use a trusted certificate for production.

## Monitoring and alerting

`monitoring.yaml` deploys a dedicated Prometheus in its own namespace
`vela-monitoring` (kept separate from `vela-control-plane` to isolate RBAC and
NetworkPolicies):

- ServiceAccount `prometheus` + ClusterRole/ClusterRoleBinding with minimal
  `get/list/watch` on `pods`, `services`, `endpoints` (pod SD needs pods).
- ConfigMap `prometheus-config`: `vela-api` and `vela-workers` both use pod SD
  in `vela-control-plane` for pods labeled `app=vela-control-plane` on the
  dedicated metrics port 9090 (`vela-api` keeps `component=api`, `vela-workers`
  keeps `component in dispatcher|reconciler|relay`); plus Prometheus
  self-scrape. The API main port 8080 is not scraped because it returns `404`
  for `/metrics` when a dedicated listener is configured.
- ConfigMap `vela-alert-rules`: 14 rules (capacity/quota/provisioning failures
  and latency, actor lost, suspend/resume/egress/delete/reset failures,
  dispatch failures/deferred, HTTP 5xx ratio, target down).
- Deployment `prometheus` uses the canonical image
  `prometheus:v3.15.1@sha256:d445d1806b38f85b5c394a1b87f94113fde0473b45245922c2e8b1bd41fa68ae`
  (rewritten by `--image-registry`/`--image-prefix`), runs as non-root uid
  65534 with `fsGroup: 65534`, read-only rootfs, `/prometheus` on PVC
  `prometheus-data` (5Gi, default local-path storage class) and `/tmp` emptyDir.
- Service `prometheus:9090` (ClusterIP) and NetworkPolicies: `default-deny`,
  `allow-dns`, `allow-prometheus-ingress` (TCP 9090, lab from 0.0.0.0/0 for
  port-forward/UI; restrict in production), `allow-prometheus-egress` (DNS,
  TCP 9090 to `vela-control-plane` pods labeled `app: vela-control-plane`,
  and self 9090).

`control-plane.yaml` was tightened accordingly: `allow-api` keeps 8080 open
from `0.0.0.0/0` but 9090, and all of `allow-relay`/`allow-dispatcher`/
`allow-reconciler` 9090 ingress now only allow the `vela-monitoring`
namespace. Apply the updated `control-plane.yaml` together with
`monitoring.yaml`.

```bash
kubectl --context kind-substrate apply -f control-plane/deploy/kubernetes/control-plane.yaml
kubectl --context kind-substrate apply -f control-plane/deploy/kubernetes/monitoring.yaml
kubectl --context kind-substrate -n vela-monitoring port-forward svc/prometheus 9090:9090
# inspect http://127.0.0.1:9090/targets and /alerts
```

Grafana dashboard JSON: `control-plane/deploy/monitoring/grafana-dashboard.json`
(import via Grafana Dashboards → Import; it declares `__inputs` datasource
`${DS_PROMETHEUS}`). Full target/rule/dashboard and troubleshooting
instructions are in `docs/operations-runbook.md` §3 and §7.

## One-shot deployment (deploy-all.sh / Makefile)

`control-plane/deploy/scripts/deploy-all.sh` deploys an already-initialized
cluster in a safe, idempotent order. It can be run from any working directory:

```bash
control-plane/deploy/scripts/deploy-all.sh --help

# Plan only: prints planned steps/commands, never contacts or changes the cluster.
# Canonical images in manifests are rewritten under your registry + prefix.
control-plane/deploy/scripts/deploy-all.sh --dry-run \
  --image-registry registry.example.com \
  --image-prefix /container

# Full deploy (control-plane/console default to the manifest images, rewritten
# with the registry/prefix; pass --control-plane-image/--console-image only for
# a full explicit ref)
control-plane/deploy/scripts/deploy-all.sh \
  --context kind-substrate --namespace vela-control-plane \
  --image-registry registry.example.com \
  --image-prefix /container \
  --timeout 180s
```

Deployment order:

1. **Preflight**: kubectl/context reachable, namespace exists; when deploying
   control-plane, requires Secrets `control-plane-secrets` and `pg-tls` and
   ConfigMap `control-plane-routing` (fail with instructions if missing).
   When running the migration Job, preflight also checks that
   `control-plane-secrets` contains a non-empty `migrate-database-url`.
2. **Control-plane base**: applies the safe parts of `control-plane.yaml`
   (Namespace, ServiceAccount, `StatefulSet/postgres` + `StatefulSet/redis` with
   their `volumeClaimTemplates`, `control-plane-config`, Services,
   NetworkPolicies), then waits for `statefulset/postgres` and
   `statefulset/redis` rollouts before migration. The script filters out
   ConfigMap `control-plane-routing`, every `Secret`, and the four control-plane
   app Deployments before apply. Existing `control-plane-config` is applied from
   the repo template (metrics/rate-limit env). Preflight refuses legacy
   `deployment/postgres|redis` or orphan `postgres-data`/`redis-data` PVCs
   (see the StatefulSet migration section above).
3. **Migration Job** (`migrate.yaml`, currently named
   `control-plane-migrate-v12`; schema v41): old Job is deleted, the manifest
   is rendered with `--control-plane-image`, applied, and waited on with logs
   printed (non-zero on failure/timeout).
4. **Control-plane rollout**: the four app Deployments are rendered from
   `control-plane.yaml` with `--control-plane-image`, applied, `kubectl set
   image` is run, and each `rollout status` is awaited. Migration always runs
   before this rollout.
5. **Console** (`console/deploy/kubernetes/console.yaml`): rendered with
   `--console-image`, applied, and `deployment/console` rollout awaited.
6. **Gateway/TLS** (`gateway.yaml`): reuses Secret `vela-tls` if present; if
   missing, uses `--tls-cert-dir` (`/root/workspace/vela-deploy/secrets/tls`)
   `tls.crt`/`tls.key` if both exist, otherwise generates a self-signed cert via
   `gen-self-signed-cert.sh` and creates the Secret. `--no-self-signed-tls`
   fails instead of generating. Gateway image comes from `--gateway-image`.
7. **Monitoring** (`monitoring.yaml`): applies the dedicated `vela-monitoring`
   stack (manifest includes its own namespace) with `--prometheus-image`, waits
   for `deployment/prometheus`.
8. Prints rollout summary, current images (Deployments and StatefulSets), pods
   and next verification steps.

There is no HPA in the lab manifests: control-plane replica counts are fixed
(api=2, relay=1, dispatcher=2, reconciler=1), rollouts are awaited with
`kubectl rollout status`, and the API exposes `/healthz`/`/readyz` probes.
Scale the runtime WorkerPool `replicas` manually for capacity changes.

Safety invariants:

- `control-plane-routing` (profiles/bootstrap) and all Secrets are never
  overwritten; repository manifests' `Secret` documents are filtered out.
- `control-plane-secrets` and `pg-tls` are never created or modified by the
  script (preflight only checks they exist).
- `vela-tls` is reused if present; it is created only when missing.
- Legacy PostgreSQL/Redis Deployments or orphan standalone PVCs cause preflight
  to fail with migration instructions instead of starting from empty
  StatefulSet claims.
- `--dry-run` does not call kubectl or modify the cluster.
- All steps are idempotent; re-running with the same images is safe.
- StatefulSet upgrades keep `data-postgres-0`/`data-redis-0`; with one replica
  each, pod replacement causes brief PostgreSQL/Redis downtime.

Verification after a deploy:

```bash
kubectl --context kind-substrate -n vela-control-plane get statefulset,pvc,pod
kubectl --context kind-substrate -n vela-control-plane rollout status statefulset/postgres
kubectl --context kind-substrate -n vela-control-plane rollout status statefulset/redis
```

Makefile wrapper (`control-plane/deploy/Makefile`, works from any directory
with `-f control-plane/deploy/Makefile`):

```bash
make -f control-plane/deploy/Makefile help
make -f control-plane/deploy/Makefile deploy \
  IMAGE_REGISTRY=registry.example.com IMAGE_PREFIX=/container
make -f control-plane/deploy/Makefile deploy-control-plane \
  IMAGE_REGISTRY=registry.example.com IMAGE_PREFIX=/container
make -f control-plane/deploy/Makefile deploy-console
make -f control-plane/deploy/Makefile deploy-ops   # gateway/TLS + monitoring
make -f control-plane/deploy/Makefile deploy EXTRA_ARGS=--dry-run
```

Other targets: `backup`, `restore-drill`, `rotate-admin-token`,
`gc-registry` (dry-run by default; `APPLY=1` adds `--apply`). Variables
(`CONTEXT`, `NAMESPACE`, `IMAGE_REGISTRY`, `IMAGE_PREFIX`, `CP_IMAGE`,
`CONSOLE_IMAGE`, `GATEWAY_IMAGE`, `PROM_IMAGE`, `TLS_CERT_DIR`, `TIMEOUT`,
`BACKUP_DIR`, `EXTRA_ARGS`) can be
overridden on the command line or via the environment.

## Operations scripts (backup, restore, rotation, registry GC)

Scripts live in `control-plane/deploy/scripts/` and only require
bash/coreutils/openssl/curl/kubectl/python3 (the server also has docker, used
manually for registry blob GC):

| Script | Purpose |
| --- | --- |
| `deploy-all.sh` | One-shot idempotent deployment (preflight → migration → control-plane → console → gateway/TLS → monitoring; `--dry-run`, skip flags, image/context overrides) |
| `gen-self-signed-cert.sh` | Generate `tls.crt`/`tls.key` + print `vela-tls` Secret apply command (OUT_DIR defaults to `/root/workspace/vela-deploy/secrets/tls`) |
| `backup-postgres.sh` | `pg_dump -Fc` from the `postgres-0` StatefulSet pod (selected by label `app=postgres`) to `/root/workspace/vela-deploy/backup/vela-<UTC>.dump` (binary-safe, `pg_restore --list` validated, chmod 600, `--keep 7` retention, `--dry-run`) |
| `restore-postgres.sh` | `--drill <dump>` restores into a temp DB, runs schema/agents/requests sanity checks and drops it (never touches live `vela`); `--live <dump> --yes` is gated and staggers via a staging DB with old DB preserved as `vela_pre_restore_*`; selects `postgres-0` by label `app=postgres` |
| `gc-registry.sh` | Registry tag cleanup on `http://localhost:5001` for `vela/vela-control-plane` & `vela/vela-runtime`; default dry-run, requires `--keep <repo:tag>` or `--keep-latest`, `--apply` to delete manifests; prints manual blob GC commands |
| `rotate-admin-token.sh` | Generate 64-char hex admin token; default dry-run prints length/SHA-256 fingerprint only; `--apply` patches Secret `control-plane-secrets` `admin-token`, restarts `deployment/control-plane-api`, optional `--print`/`--verify` |

Backups and secrets stay on the server under `/root/workspace/vela-deploy/`
(secrets dir 700/files 600, backup dir 700/files 600); never commit them.
See `docs/operations-runbook.md` for full procedures (TLS rotation, backup
drills, live restore preconditions, key/cert/Pod identity rotation, registry
GC + blob GC, and failure playbook).

## Image preparation

- Repository manifests use canonical upstream/ghcr references and keep their
  pinned digests:
  - `postgres:18-alpine@sha256:b6a16ed0eb96e2c362811f7eeb951eac8b459e7b40be4149ea5444aa7c65569b`
  - `redis:7-alpine@sha256:ca0acbb137c1dc3339c8b147a58fd6f42775d4599327b50e7b116c23de501af2`
  - `nginx:1.27-alpine`
  - `prometheus:v3.15.1@sha256:d445d1806b38f85b5c394a1b87f94113fde0473b45245922c2e8b1bd41fa68ae`
  - `python:3.12-alpine` (samples)
  - `ghcr.io/ai-hermes/vela-{control-plane,console,runtime}` (CI defaults)
- Mirror/rewrite them to your own registry with `deploy-all.sh
  --image-registry <registry>/ --image-prefix <prefix>` (env `IMAGE_REGISTRY` /
  `IMAGE_PREFIX`), e.g. `registry.example.com` +
  `/container` -> `registry.example.com/container/<repo>`.
  For manual `kubectl apply` manifests (runtime/samples), render with
  the same rules:
  ```bash
  IMAGE_REGISTRY=registry.example.com IMAGE_PREFIX=/container \
    python3 scripts/image_refs.py runtime/deploy/substrate/postgres.yaml | \
    kubectl --context kind-substrate -n vela-runtime apply -f -
  ```
- Vela images (`vela-control-plane`, `vela-console`, `vela-runtime`) are built and pushed
  by CI to ghcr. Pass full refs via
  `--control-plane-image`/`--console-image` (or `CP_IMAGE`/`CONSOLE_IMAGE`) when
  using a different tag/digest; `deploy-all.sh` rewrites canonical/ghcr refs
  with the configured registry/prefix and leaves explicit other-registry refs
  as-is. Use the runtime ref in ActorTemplates and the runtime migration Job;
  deploy Studio separately per the [Studio deployment guide](https://github.com/ai-hermes/vela-apps/blob/main/studio/deploy/kubernetes/README.md).
- Console image is built and pushed by CI (`.github/workflows/ci.yml` OCI
  images matrix entry `console`, Dockerfile `console/Dockerfile`, context
  `console`) to `ghcr.io/<owner>/vela-console`: pull requests only build; `main`
  and manual runs push `sha-*`, branch, and `latest` tags.
  `console/deploy/kubernetes/console.yaml` keeps
  `ghcr.io/ai-hermes/vela-console:main` as the placeholder default;
  `deploy-all.sh` overrides/rewrites it when deploying.

## Cleanup (manual)

Preferred: use the admin `retire` / `reset` endpoints above (no direct SQL).
A crashed `provisioning` placeholder is still reclaimed by the reconciler after
`CONTROL_PROVISION_LEASE` (default 90s) and retried with backoff. For emergency
cleanup without the API, confirm no in-flight requests, then delete the Actor
and mark the binding retired:

```bash
kubectl-ate --context kind-substrate --token-file /root/.ate/token \
  delete actor <actor-name> -a vela-runtime
```

and update `vela.aggregate_bindings.state` to `retired` (keep
`active_binding_id`/old binding rows for history). Deleting an Actor does not
delete its pi-durable harness state in the runtime PostgreSQL; recreating the
same name reattaches that state (deterministic naming), while `reset` (new
generation/name) creates a clean harness namespace. Old queued/admitted
requests on a replaced/lost/reset binding are failed explicitly by phase 3
(`actor_replaced`/`actor_lost`/`actor_uid_drift`/`aggregate_reset`) instead of
retrying forever.

## Updating a release

1. For the v41 cutover, scale the four deployments to 0, provision the
   PostgreSQL roles and update both database keys in `control-plane-secrets`.
2. Let CI build and push the new image, mirror it into the local registry, and
   pass the mirrored ref to
   `control-plane/deploy/scripts/deploy-all.sh --control-plane-image ...`
   (or update the manifests if you are not using the script). `deploy-all.sh`
   re-runs the migration Job before rolling the control-plane Deployments.
3. If migrating manually, scale the deployments to 0, delete the completed
   migration Job, and recreate it from `migrate.yaml` with the new image. Verify
   the Job succeeded and the schema is at the version the new binary expects
   before restarting the deployments.
4. To change the runtime image or env, create a new `ActorTemplate` and run
   `kubectl-ate update actor <name> --template <new>` while the Actor is
   suspended; see `runtime/deploy/substrate/README.md` for the Actor UID
   pinning in `actor_bindings`.

## Metrics

`control-plane-config` sets `CONTROL_METRICS_LISTEN_ADDR=0.0.0.0:9090`;
every control-plane Deployment exposes container port `metrics` (9090) and its
NetworkPolicy allows ingress to 9090 **only from the `vela-monitoring`
namespace** (`kubernetes.io/metadata.name: vela-monitoring`). With the
dedicated listener configured, the API main port (8080) answers `404` for
`/metrics`, so scrape 9090 on every component (api included). Deploy
`monitoring.yaml` (see below) or allow your own monitoring namespace in the
four `allow-*` NetworkPolicies. See `docs/observability.md` and
`docs/operations-runbook.md`.
