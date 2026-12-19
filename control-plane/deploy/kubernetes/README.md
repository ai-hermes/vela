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
Run the migration Job `control-plane-migrate-v11` from `migrate.yaml`.

### Console sessions and proxy TLS

- Schema v10 adds `vela.console_sessions`; bearer API clients are unchanged.
- The in-cluster lab is currently reached through `kubectl port-forward` over
  plain HTTP, so the default `CONTROL_SESSION_COOKIE_SECURE=auto` omits the
  cookie `Secure` attribute. Production TLS termination must either forward
  `X-Forwarded-Proto: https` or set `CONTROL_SESSION_COOKIE_SECURE=true`; do
  not run production console sessions over plain HTTP.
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
  - `actorTemplate`: `runtime-v9`, the ActorTemplate used for lazily created
    per-aggregate Actors;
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
   `actorTemplate`, and `egressRules` (see above); keep
   `runtime/deploy/substrate/egress-policy.json` in sync with `egressRules`.
4. **Schema v11** — run the `control-plane-migrate-v11` Job from `migrate.yaml`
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
   Job (`migrate.yaml`, `control-plane-migrate-v11`). It registers the bootstrap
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
     "isolationPolicy": "dedicated"
   }
   ```

   `isolationPolicy` is immutable after registration (`PATCH` with it returns
   `409`); switch policies by registering a new Agent.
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
`/healthz`, `/readyz`, `/metrics`, `/openapi.yaml`, and `/auth/*` are exempt.
Exceeded buckets return `429 {"error":"rate limit exceeded"}` with
`Retry-After` and `X-RateLimit-*` headers. Defaults in code are `0`/`0`
(disabled); `CONTROL_RATE_LIMIT_BURST=0` uses `max(1, rps*2)`. Counters are
in-memory per API replica: with `control-plane-api` at 2 replicas each replica
enforces the configured rate independently (effectively 2x aggregate capacity)
and there is no Redis/DB dependency. Lower the values if you need a tighter
effective cluster rate.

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
   `control-plane.yaml` and `migrate.yaml`.
2. Scale the four deployments to 0, run the migration Job (`migrate.yaml`,
   currently `control-plane-migrate-v11`) with the new image, and verify the
   schema version before starting them again.
3. To change the runtime image or env, create a new `ActorTemplate` and run
   `kubectl-ate update actor <name> --template <new>` while the Actor is
   suspended; see `runtime/deploy/substrate/README.md` for the Actor UID
   pinning in `actor_bindings`.

## Metrics

`control-plane-config` sets `CONTROL_METRICS_LISTEN_ADDR=0.0.0.0:9090`;
every control-plane Deployment exposes container port `metrics` (9090) and its
NetworkPolicy allows ingress to 9090 for scraping. `/metrics` on the API port
(8080) remains available. Restrict port 9090 to your monitoring system in
production. See `docs/observability.md`.
