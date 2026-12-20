# Substrate lab deployment

Scope: `aiinsight-cubesandbox`, context `kind-substrate`, dedicated namespace
`vela-control-plane`, Actor atespace `vela-runtime`. Never target
`ax-demo`, ambient databases, or business workloads.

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
the binary expects (currently **v11**: v11 adds dedicated actors phase 3
`aggregate_bindings.generation` and relaxes `actor_bindings` unique constraints
for immutable history while preserving registration conflict semantics; v10
adds `vela.console_sessions` for server-side browser console sessions; v9 adds
dedicated actors phase 2 `retry_count`, `next_retry_at`,
`egress_template_hash`, `suspended_at` plus failed-retry/provisioning-lease
partial indexes; v8 adds `agents.isolation_policy`,
`actor_bindings.aggregate_id` + partial unique indexes, and
`aggregate_bindings`).
Run the migration Job `control-plane-migrate-v12` from `migrate.yaml`.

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
  atespaces, credential reference). For dedicated actors the `substrate` profile
  also carries:
  - `ateApiAddr`: `api.ate-system.svc:443` (overrides
    `CONTROL_ATE_API_ADDR`; TLS ServerName defaults to
    `CONTROL_ATE_API_SERVER_NAME=api.ate-system.svc`, dialed as
    `dns:///api.ate-system.svc:443` with `round_robin`);
  - `actorTemplate`: `runtime-v13`, the legacy/pi ActorTemplate used for
    lazily created per-aggregate Actors (fallback for `pi-durable`);
  - `adapterTemplates`: `{"pi-durable":"runtime-v13","openai-agents":"runtime-openai-v1"}`,
    the ActorTemplate per harness adapter selected by an Agent's
    `harnessAdapter` (template names are environment-configurable);
  - `egressRules`: the per-Actor EgressPolicy template, two `tlsPassthrough`
    rules — PostgreSQL 5432 exact SNI
    `pg-direct-tls.vela-runtime.svc.cluster.local` and LLM host 443 exact
    hostname `agentgateway-aii.datarangers-onpremise.volces.com`.
- `bootstrap.json`: the mapping the migration Job uses to register the tenant
  and the `runtime-1` Agent from the authenticated Actor probe. It does not
  carry or import any API key.

## Dedicated actors prerequisites

1. **Namespace label** — `vela-control-plane` must have
   `ate.dev/api-access: "true"` (included in `control-plane.yaml`; verify with
   `kubectl get ns vela-control-plane --show-labels`).
2. **atespace AccessPolicy** — grant the control plane's Pod identity `editor`
   on atespace `vela-runtime` (run with a personal token, see note below):

   ```bash
   kubectl-ate --context kind-substrate --token-file "$HOME/.ate/token" \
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
   `runtime/deploy/substrate/egress-policy.json` in sync with `egressRules`.
4. **Schema v12** — run the `control-plane-migrate-v12` Job from `migrate.yaml`
   before starting the control-plane deployments.
5. **Capacity** — one 1000m worker holds one Actor, so dedicated Actor count =
   active aggregate count (plus Agent-level Actors). Scale the workerpool
   `replicas` to the expected active aggregates:
   `kubectl -n vela-runtime patch workerpool runtime --type=merge -p '{"spec":{"replicas":8}}'`.
   When capacity is exhausted, `CreateActor`/`ResumeActor` returns
   `ResourceExhausted` and the tenant request fails with retryable
   `503 {"error":"dedicated actor provisioning is unavailable"}` (no request
   row is written).

## Fresh deployment

1. Provision the namespace, dedicated PG/Redis, Secrets, and ConfigMaps.
2. Keep the four control-plane deployments at 0 replicas and run the migration
   Job (`migrate.yaml`, `control-plane-migrate-v12`). It registers the bootstrap
   tenant/Agent and records versioned migrations under one advisory-locked
   transaction.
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

Phase 3 controls (schema v11; defaults are sufficient for the lab, override via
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
  `80`, pod label `app: console`; console nginx proxies `/api/` to the
  control-plane API.
- Console NetworkPolicy allows ingress on port 80 only from pods labeled
  `app: gateway` in the same namespace.
- Gateway Deployment `gateway` (pod label `app: gateway`, Service
  `gateway:443 -> 8443`, image `localhost:5001/vendor/nginx:1.27-alpine`)
  proxies everything to `http://console.vela-control-plane.svc.cluster.local:80`
  and sets `X-Forwarded-Proto: https`.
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
- Deployment `prometheus` uses the server's existing vendor image
  `localhost:5001/vendor/prometheus@sha256:d445d1806b38f85b5c394a1b87f94113fde0473b45245922c2e8b1bd41fa68ae`
  (same digest as `otel-system`'s vendor Prometheus), runs as non-root uid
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

# Plan only: prints planned steps/commands, never contacts or changes the cluster
control-plane/deploy/scripts/deploy-all.sh --dry-run \
  --control-plane-image localhost:5001/vela/vela-control-plane:ghcr-<sha> \
  --console-image localhost:5001/vela/vela-console:ghcr-<sha>

# Full deploy
control-plane/deploy/scripts/deploy-all.sh \
  --context kind-substrate --namespace vela-control-plane \
  --control-plane-image localhost:5001/vela/vela-control-plane:ghcr-<sha> \
  --console-image localhost:5001/vela/vela-console:ghcr-<sha> \
  --gateway-image localhost:5001/vendor/nginx:1.27-alpine \
  --prometheus-image localhost:5001/vendor/prometheus@sha256:d445d1806b38f85b5c394a1b87f94113fde0473b45245922c2e8b1bd41fa68ae \
  --timeout 180s
```

Deployment order:

1. **Preflight**: kubectl/context reachable, namespace exists; when deploying
   control-plane, requires Secrets `control-plane-secrets` and `pg-tls` and
   ConfigMap `control-plane-routing` (fail with instructions if missing).
2. **Control-plane base**: applies the safe parts of `control-plane.yaml`
   (Namespace, ServiceAccount, PVCs, postgres/redis, `control-plane-config`,
   Services, NetworkPolicies). The script filters out ConfigMap
   `control-plane-routing`, every `Secret`, and the four control-plane app
   Deployments before apply. Existing `control-plane-config` is applied from the
   repo template (metrics/rate-limit env).
3. **Migration Job** (`migrate.yaml`, `control-plane-migrate-v12`): old Job is
   deleted, the manifest is rendered with `--control-plane-image`, applied, and
   waited on with logs printed (non-zero on failure/timeout).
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
8. Prints rollout summary, current images, pods and next verification steps.

Safety invariants:

- `control-plane-routing` (profiles/bootstrap) and all Secrets are never
  overwritten; repository manifests' `Secret` documents are filtered out.
- `control-plane-secrets` and `pg-tls` are never created or modified by the
  script (preflight only checks they exist).
- `vela-tls` is reused if present; it is created only when missing.
- `--dry-run` does not call kubectl or modify the cluster.
- All steps are idempotent; re-running with the same images is safe.

Makefile wrapper (`control-plane/deploy/Makefile`, works from any directory
with `-f control-plane/deploy/Makefile`):

```bash
make -f control-plane/deploy/Makefile help
make -f control-plane/deploy/Makefile deploy \
  CP_IMAGE=localhost:5001/vela/vela-control-plane:ghcr-<sha> \
  CONSOLE_IMAGE=localhost:5001/vela/vela-console:ghcr-<sha>
make -f control-plane/deploy/Makefile deploy-control-plane CP_IMAGE=...
make -f control-plane/deploy/Makefile deploy-console CONSOLE_IMAGE=...
make -f control-plane/deploy/Makefile deploy-ops   # gateway/TLS + monitoring
make -f control-plane/deploy/Makefile deploy CP_IMAGE=... EXTRA_ARGS=--dry-run
```

Other targets: `backup`, `restore-drill`, `rotate-admin-token`,
`gc-registry` (dry-run by default; `APPLY=1` adds `--apply`). Variables
(`CONTEXT`, `NAMESPACE`, `CP_IMAGE`, `CONSOLE_IMAGE`, `GATEWAY_IMAGE`,
`PROM_IMAGE`, `TLS_CERT_DIR`, `TIMEOUT`, `BACKUP_DIR`, `EXTRA_ARGS`) can be
overridden on the command line or via the environment.

## Operations scripts (backup, restore, rotation, registry GC)

Scripts live in `control-plane/deploy/scripts/` and only require
bash/coreutils/openssl/curl/kubectl/python3 (the server also has docker, used
manually for registry blob GC):

| Script | Purpose |
| --- | --- |
| `deploy-all.sh` | One-shot idempotent deployment (preflight → migration → control-plane → console → gateway/TLS → monitoring; `--dry-run`, skip flags, image/context overrides) |
| `gen-self-signed-cert.sh` | Generate `tls.crt`/`tls.key` + print `vela-tls` Secret apply command (OUT_DIR defaults to `/root/workspace/vela-deploy/secrets/tls`) |
| `backup-postgres.sh` | `pg_dump -Fc` from the postgres pod to `/root/workspace/vela-deploy/backup/vela-<UTC>.dump` (binary-safe, `pg_restore --list` validated, chmod 600, `--keep 7` retention, `--dry-run`) |
| `restore-postgres.sh` | `--drill <dump>` restores into a temp DB, runs schema/agents/requests sanity checks and drops it (never touches live `vela`); `--live <dump> --yes` is gated and staggers via a staging DB with old DB preserved as `vela_pre_restore_*` |
| `gc-registry.sh` | Registry tag cleanup on `http://localhost:5001` for `vela/vela-control-plane` & `vela/vela-runtime`; default dry-run, requires `--keep <repo:tag>` or `--keep-latest`, `--apply` to delete manifests; prints manual blob GC commands |
| `rotate-admin-token.sh` | Generate 64-char hex admin token; default dry-run prints length/SHA-256 fingerprint only; `--apply` patches Secret `control-plane-secrets` `admin-token`, restarts `deployment/control-plane-api`, optional `--print`/`--verify` |

Backups and secrets stay on the server under `/root/workspace/vela-deploy/`
(secrets dir 700/files 600, backup dir 700/files 600); never commit them.
See `docs/operations-runbook.md` for full procedures (TLS rotation, backup
drills, live restore preconditions, key/cert/Pod identity rotation, registry
GC + blob GC, and failure playbook).

## Image preparation

- `gateway.yaml` expects `localhost:5001/vendor/nginx:1.27-alpine` (retag/mirror
  upstream `nginx:1.27-alpine` into the server's local registry with
  `skopeo`/`docker save`+`load`/`push`).
- `monitoring.yaml` uses the existing vendor Prometheus digest already on the
  server registry: `localhost:5001/vendor/prometheus@sha256:d445d1806b38f85b5c394a1b87f94113fde0473b45245922c2e8b1bd41fa68ae`.
- Console image is built and pushed by CI (`.github/workflows/ci.yml` OCI
  images matrix entry `console`, Dockerfile `console/Dockerfile`, context
  `console`) to `ghcr.io/<owner>/vela-console`: pull requests only build; `main`
  and manual runs push `sha-*`, branch, and `latest` tags. For the lab mirror
  it to `localhost:5001/vela/vela-console:ghcr-<sha>` and pass it through
  `--console-image`/`CONSOLE_IMAGE`. `console/deploy/kubernetes/console.yaml`
  keeps `ghcr.io/ai-hermes/vela-console:main` as the placeholder default;
  `deploy-all.sh` overrides it when deploying.
- Control-plane/runtime images remain pinned as described above; re-pin
  `control-plane.yaml` and `migrate.yaml` together when deploying a new
  revision, or pass the mirrored image to `deploy-all.sh` (which renders both
  manifests with `--control-plane-image`).

## Cleanup (manual)

Preferred: use the admin `retire` / `reset` endpoints above (no direct SQL).
A crashed `provisioning` placeholder is still reclaimed by the reconciler after
`CONTROL_PROVISION_LEASE` (default 90s) and retried with backoff. For emergency
cleanup without the API, confirm no in-flight requests, then delete the Actor
and mark the binding retired:

```bash
kubectl-ate --context kind-substrate delete actor <actor-name> -a vela-runtime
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

1. Let CI build and push the new image, then pin its digest in both
   `control-plane.yaml` and `migrate.yaml` (or pass the mirrored image to
   `control-plane/deploy/scripts/deploy-all.sh --control-plane-image ...`,
   which re-runs the migration Job and rolls the control-plane Deployments in
   the safe order).
2. Scale the four deployments to 0, run the migration Job (`migrate.yaml`,
   currently `control-plane-migrate-v12`) with the new image, and verify the
   schema version before starting them again.
3. To change the runtime image or env, create a new `ActorTemplate` and run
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
