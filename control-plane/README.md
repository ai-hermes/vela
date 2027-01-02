# Vela control plane

Gin + PostgreSQL outbox + Redis Streams, routing authenticated tenants and
Agents to existing Substrate Actors. Each Agent permanently owns one Actor
and its actual `pi-durable` Harness. The Harness and `pg-storage` stay inside
the Actor; PostgreSQL is shared externally.

PostgreSQL is the source of truth. Requests pin an immutable binding before
publishing their outbox event. Redis messages contain request locators, not
trusted prompts or routing decisions. A Dispatcher ACKs only after durable
Actor admission is recorded in PostgreSQL. Reconciliation groups by binding
with bounded concurrency and a rotating keyset scan.

An Actor's UID is part of that binding: the Dispatcher checks the identity the
Actor reports against the pinned one before dispatching. Recreating a
Substrate Actor (`kubectl-ate delete actor` + `create actor`) assigns a new UID,
so the binding no longer matches and dispatch retries keep the request `queued`
with `lastError = "dispatch deferred; retrying the pinned Actor"` until the
attempt limit is reached, after which the request fails terminally. Change an
Actor's template with `kubectl-ate update actor --template` instead of recreating
it; if it was already recreated, update `vela.actor_bindings.actor_uid` and
restart the Dispatcher and Reconciler. See `runtime/deploy/substrate/README.md`.

## Request lifecycle

A request moves `queued → admitted → completed | failed`. Only the Actor's
durable submission decides the outcome:

| Actor answer | Control-plane result |
| --- | --- |
| `done` | `completed`, with the Actor result stored verbatim |
| `unanswered` | `failed`; the tenant sees only the durable reason code, the Actor's `detail` stays in operator logs |
| `queued` / `placed` / unknown | still in flight; the request stays `admitted` |
| HTTP 404 (unknown submission) | retried per request without stalling its binding; `failed` after `NotFoundLimit` (default 3) consecutive misses |
| response exceeds `CONTROL_ACTOR_RESPONSE_MAX_BYTES` | `failed` (`failure.kind = actor_failed`) immediately, without retrying; the rest of the binding keeps reconciling |
| transport error / 5xx | the whole binding group is skipped for this pass, so a broken Actor cannot burn one timeout per request |

A lost submission is a property of one request, never of the Actor connection,
so the reconciler keeps going through the rest of the group.

A queued request that fails to dispatch (route resolution, Actor readiness or
identity, submission, or recording admission) is retried with exponential
backoff: `CONTROL_DISPATCH_RETRY_BASE` (default `2s`) doubling up to
`CONTROL_DISPATCH_RETRY_MAX` (default `1m`). Once
`CONTROL_DISPATCH_MAX_ATTEMPTS` (default `5`) failures have accumulated, the
request moves `queued → failed` (`failure.kind = actor_failed`), `lastError`
becomes `dispatch failed after N attempts; the pinned Actor is unavailable`,
and the Dispatcher ACKs the stream message. Malformed or orphaned stream
messages are logged and ACKed instead of staying pending.

## Local startup

Requires Go, Docker, and access to the configured Substrate router/Actors.
Docker Compose supplies dedicated lab PG/Redis; it does not use `DATABASE_URL`.

The router's CONNECT listener is mTLS-only: it serves clients whose Pod
identity SPIFFE ID the install allowlists, and presents a Service DNS
certificate. A process outside the cluster has no Pod identity, so an
end-to-end run against a real router happens inside the cluster; the unit
tests cover the client with generated certificates.

```bash
docker compose up -d --wait
export CONTROL_ALLOW_INSECURE_PG=1
export CONTROL_ACTOR_PROFILES_FILE="$PWD/deploy/profiles.local.json"
export CONTROL_CREDENTIAL_ENV_EXEMPTIONS_FILE="$PWD/deploy/credential-env-exemptions.local.json"
# Supply CONTROL_ACTOR_TOKEN and CONTROL_ADMIN_TOKEN through your secret
# manager. Admin token must be >=32 characters and distinct from tenant keys.
CONTROL_MODE=migrate go run ./cmd/control-plane
go run ./cmd/control-plane
```

For the example profile, forward the router's connect-tls listener in another
terminal (the client still needs Pod identity material, which a forwarded
local process does not have):

```bash
kubectl --context kind-substrate -n ate-system \
  port-forward service/atenet-router 18088:8444
```

`CONTROL_ACTOR_CLIENT_CERT` and `CONTROL_ACTOR_SERVER_CA` point at the
projected Pod identity credential bundle and the Service DNS trust bundle;
both are re-read per handshake, so certificate rotation needs no restart.

An empty database migration creates schema v11 (phase 3 adds
`aggregate_bindings.generation` and relaxed immutable-binding unique constraints;
v10 added `vela.console_sessions`), not a default tenant, Agent, or API key. Use the admin API below to register them. Migrating historical
requests instead requires explicit bootstrap mappings; see
[deployment instructions](deploy/kubernetes/README.md).

Runtime modes: `all`, `api`, `relay`, `dispatcher`, `reconciler`, `migrate`.
Only `migrate` executes DDL; all other modes check the schema version.
SQL uses generated `sqlc` queries over `pgx/v5`; transactions use `WithTx`.

```bash
docker run --rm -v "$PWD:/src" -w /src sqlc/sqlc:1.27.0 generate
```

### Wait delivery, timeouts, and cancellation (v2 §4)

The `reconciler`/`all` modes run the wait delivery, timeout scanner, and
cancellation worker loops. They share PostgreSQL row locks with request
observation/settlement (request row first, then wait row) and claim work per
item so a slow item cannot expire later items' leases.

| Env | Default | Meaning |
| --- | --- | --- |
| `CONTROL_WAIT_DEFAULT_TTL` | `168h` | Default wait deadline TTL |
| `CONTROL_WAIT_TTL_<KIND>` | — | Per-kind wait TTL override (e.g. `CONTROL_WAIT_TTL_TOOL_APPROVAL`) |
| `CONTROL_WAIT_DELIVERY_INTERVAL` | `1s` | Deliverer poll interval |
| `CONTROL_WAIT_DELIVERY_BATCH` | `20` | Max waits delivered per pass (claimed/leased per item) |
| `CONTROL_WAIT_DELIVERY_LEASE` | `30s` | Per-item delivery claim lease |
| `CONTROL_WAIT_DELIVERY_MAX_ATTEMPTS` | `5` | Retry cap before permanent delivery failure voids the wait and records `wait_delivery_failed` cancel intent; 409 conflicts are re-checked via runtime GET and never voided solely by this cap |
| `CONTROL_WAIT_DELIVERY_RETRY_BASE` | `2s` | Delivery exponential backoff base |
| `CONTROL_WAIT_DELIVERY_RETRY_MAX` | `1m` | Delivery backoff cap |
| `CONTROL_WAIT_TIMEOUT_INTERVAL` | `1s` | Timeout scanner poll interval |
| `CONTROL_WAIT_TIMEOUT_BATCH` | `50` | Max open waits expired per pass (per-item transactions) |
| `CONTROL_CANCEL_INTERVAL` | `1s` | Canceler poll interval |
| `CONTROL_CANCEL_BATCH` | `20` | Max cancel-intent requests processed per pass (claimed/leased per item) |
| `CONTROL_CANCEL_LEASE` | `30s` | Per-item admitted-cancel claim lease |
| `CONTROL_CANCEL_MAX_ATTEMPTS` | `5` | Failure attempt cap before `failed(cancel_unconfirmed)`; accepted/settled runtime cancels are recorded with `cancel_accepted_at` and never retried or counted as failures |
| `CONTROL_CANCEL_RETRY_BASE` | `5s` | Cancel failure backoff base |
| `CONTROL_CANCEL_RETRY_MAX` | `1m` | Cancel failure backoff cap |
| `CONTROL_SUBAGENT_MAX_DEPTH` | `5` | Max subagent call depth (`call_depth` of root is 0) |
| `CONTROL_SUBAGENT_MAX_FANOUT` | `8` | Max non-terminal (`queued`/`admitted`) subagent children per parent request |
| `CONTROL_SUBAGENT_MAX_CALLS` | `32` | Max total `origin='subagent'` requests per call tree (`root_request_id`) |
| `CONTROL_SUBAGENT_MAX_DURATION` | `1h` | Wall-clock call-tree budget: root requests start at DB `clock_timestamp() + max`, children inherit the absolute `budget_deadline_at`; expired children receive cancel intent from the canceler scan |
| `CONTROL_SUBAGENT_MAX_TOKENS` | `1000000` | Shared token budget per call tree: root `budget_tokens` is the tree limit, `vela.subagent_call_trees` tracks used/reserved plus root fair-share reservation/charged usage; child dispatch atomically reserves under the root row lock, settlement releases the reservation exactly and charges reported usage (including failed/cancelled children and the root), and overrun cancels other active branches and rejects further dispatch |

Decision notes: `/input` target-missing 404 (`pending input not found`) clears
the wait without canceling the request; submission-missing 404 is permanent
and records `wait_delivery_failed`. 409 conflicts check runtime `GET
/submissions/:id`: target still pending → capped retry without max-attempt
void; target gone → clear wait without cancel intent; GET failure → retry.
When the request cancel reason is `wait_delivery_failed`, its final
`SettleRequest` result is `failed` with reason `wait_delivery_failed` (Q7).
Metrics: `vela_wait_delivery_total{result}`, `vela_wait_timeouts_total`,
`vela_wait_cancel_total{result}`, `vela_subagent_dispatch_total{result}`.

Subagent orchestration (`subagent_call` / `call_agent`, waits design §5.2) is
dispatched in the same transaction that opens the wait. Wait ids are ordinary
DB-generated UUIDs; repeated observations remain idempotent through the
`(request_uuid, pending_id)` and `parent_wait_id` unique constraints. The alias
is resolved against the calling Agent's **active** `AgentConfigRevision` alias
table only; rejection codes are `forbidden` (malformed `call_agent` arguments,
invalid/unknown aliases, missing active revision), `cycle`, `depth_exceeded` and
`budget_exceeded` (fanout, total calls, tree deadline, exhausted token budget).
Target Agent/binding/aggregate unavailability never maps to `forbidden`: the
wait is committed `open` without a child (other pending inputs in the same
observation still process), target resolution runs before budget reservation so
nothing leaks, and later observations retry dispatch for an existing open wait
without a child. Persistent unavailability resolves through the normal wait
timeout (`error expired`). Rejections resolve the wait immediately as `error`
and never create a child request. Valid calls insert
a child request (`origin='subagent'`, `parent_wait_id`, `parent_request_id`,
`root_request_id`, `call_depth`, `call_path`, inherited `aggregateId`,
`request_id="sub:"+waitId` with random-suffix retry only on the
`requests_agent_key` constraint-name collision) plus an outbox event, so the
child uses the normal Relay/Dispatcher, reconciler, wait, API and cancellation
paths. A `parent_wait_id` collision is treated as a lineage mismatch, rolls back
the observation and is audited.

Migration `021` (version 21) adds `budget_tokens`, `budget_deadline_at` and
`artifacts` to
`agent_requests` (constraints added `NOT VALID` then validated separately) and
creates the shared `vela.subagent_call_trees` ledger. Root requests carry the
tree token limit and DB-clock deadline; tree creation reserves a root fair share
`floor(limit / (MaxFanout+1))` (stored separately in `root_reserved_tokens` but
included in `reserved_tokens`), and each child dispatch locks the root row and
reserves `max(1, remaining / remaining_fanout_slots)` (never more than the
remaining tree budget), so concurrent siblings cannot each inherit the full
remaining budget. Child settlement releases the reservation exactly (no
`GREATEST(0,...)` masking) and charges reported `usage[]` from every terminal
child (including failed/cancelled when reported; unreported usage counts as
zero). Root usage is charged as a delta from live GET usage when observable and
settled at root terminal, releasing the root reservation. Whenever
`used+reserved > limit`, other active subagent branches (excluding ancestors)
receive `subagent_budget_exceeded` cancel intent and further dispatch is
rejected; `used_tokens` may exceed the limit on a completed overrun, which is
recorded rather than discarding the completed result. Residual limitation: the
frozen runtime protocol has no per-request token cap field and built-in
adapters report usage only at `"final"`, so a running request can exceed its
reservation; the control plane enforces reservations, admission, prompt
accounting and sibling cancellation as far as the protocol allows. The canceler
scans non-terminal children past `budget_deadline_at` and writes cancel intent
(`subagent_budget_exceeded`) so expired children are settled/cancelled without
orphans. Invalid child result `artifacts` are dropped per entry (settlement
never retries forever on bad optional artifacts). Normalized `call_agent` `artifacts` are stored on the child request and
exposed via the additive `artifacts` request field; they are **not** appended to
the child prompt, and the runtime protocol currently has no channel to deliver
them to the child Actor (documented limitation). Audits are safe
(`request.subagent.dispatch` + `request.input`, identifiers only; no
prompt/arguments) and include a `lineage_mismatch` failure audit.

## Presigned artifacts (v2 batch 5.3)

Tenant-scoped artifact metadata plus short-lived presigned upload/download URLs
(full design: [docs/artifacts.md](../docs/artifacts.md)). Endpoints are additive:
`POST/GET /v1/artifacts`, `GET/DELETE /v1/artifacts/:id`,
`GET /v1/artifacts/:id/download-url`, and token-authenticated
`PUT /v1/artifacts/upload/:token` /
`GET|HEAD /v1/artifacts/download/:token`. Metadata lives in migration 020
(`vela.artifacts`); object bytes live in a `BlobStore` (`FileStore` now,
S3-compatible later). Responses separate `artifact` metadata from a `ref` object
containing only Runtime Protocol v2 §7.2 ArtifactRef fields; pass `ref` into
`/input`, and only after the artifact state is `uploaded` (pending/expired refs
are reserved; this is client guidance only—runtime validation checks shape,
and control-plane downloads reject pending/expired). Deletion moves rows
through `deleting` before `deleted` with periodic retry/GC; failed upload
commits compensate by deleting the finalized object; startup/periodic
maintenance also sweeps pending expiry and stale `.tmp-*` staging files.
Downloads use an allow-listed `Content-Type` (fallback
`application/octet-stream`) with `Content-Disposition: attachment` and
`X-Content-Type-Options: nosniff`. **`FileStore` is local disk**. Every `api`,
`reconciler`, and `all` process that imports, serves, deletes, or maintains
artifacts must mount the same shared volume (e.g. ReadWriteMany PVC) at the same
`CONTROL_ARTIFACT_DIR`. This includes split API/reconciler deployments. Separate
local directories are unsafe and leave untracked files on peer processes. The
reconciler runs Agent imports and artifact maintenance without a signing key. If
it cannot open the artifact store, it logs one startup warning and continues with
Agent imports unavailable. Runtime Protocol decision L
remains in force for the runtime wire (runtime GET does not expose artifacts
and `features.artifacts` stays undeclared) even though the control-plane
presigned endpoints are now available.

| Env | Default | Meaning |
| --- | --- | --- |
| `CONTROL_ARTIFACT_SIGNING_KEY` | unset | Optional 32-byte HMAC signing key (base64 or 64 hex) for API presigned endpoints. Absent: API starts with artifact endpoints fail-closed `503`; reconciler imports and maintenance still work. Malformed configured key fails startup. |
| `CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS` | unset | Optional previous key for rotation verification; requires current key and a valid previous version (default `current-1`, requiring current ≥ 2). Keep through the URL TTL. |
| `CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS_VERSION` | `current-1` when previous key set | Optional explicit previous key version for non-contiguous rotation; must be positive and less than current. Invalid mappings fail startup. |
| `CONTROL_ARTIFACT_SIGNING_KEY_VERSION` | `1` (`2` when previous set) | Positive key version stamped into new tokens |
| `CONTROL_ARTIFACT_MAX_BYTES` | `67108864` (64 MiB) | Max declared/actual object size; oversize uploads `413` |
| `CONTROL_ARTIFACT_URL_TTL` | `15m` | Presigned URL lifetime |
| `CONTROL_ARTIFACT_DIR` | `/var/lib/vela/artifacts` | Filesystem storage root when signing key is configured (shared volume required for multi-replica) |

## Authentication and APIs

Machine clients use `Authorization: Bearer <token>` on every `/v1` and
`/admin/v1` call. Tenant keys and the independent admin token cannot
substitute for one another. Tenant identity comes from key authentication,
never from request parameters. Bearer behavior, status codes, and response
shapes are unchanged.

### Browser console sessions (additive)

The console authenticates browsers with server-side sessions stored in
`vela.console_sessions` (schema v10). Only the SHA-256 hash of the cookie token
is stored; session and CSRF tokens are never logged. Cookies are `HttpOnly`,
`Path=/`, `SameSite=Lax`, and `Secure` follows
`CONTROL_SESSION_COOKIE_SECURE`.

| Method / path | Behavior |
| --- | --- |
| `POST /auth/tenant/login` | `{"apiKey":"..."}` → `200 {kind,tenantId,csrfToken,expiresAt}` + `vela_tenant_session` cookie; invalid/revoked key `401 {"error":"unauthorized"}`; malformed JSON `400` |
| `POST /auth/admin/login` | `{"adminToken":"..."}` → `200 {kind,csrfToken,expiresAt}` + `vela_admin_session` cookie; wrong token `401`; admin token unset `503 {"error":"admin authentication is unavailable"}` |
| `GET /auth/session` | `200 {"tenant":{...}|null,"admin":{...}|null}`; invalid/expired/revoked cookies become `null` and are cleared |
| `POST /auth/logout` | optional `{"scope":"tenant"|"admin"|"all"}` (default `all`) → `204`; revokes sessions and clears cookies; requires `X-CSRF-Token` for any valid session in scope |

- When `Authorization` is present, `/v1/*` and `/admin/v1/*` use the existing
  bearer path and never require CSRF.
- Otherwise `/v1/*` accepts only `vela_tenant_session` and `/admin/v1/*`
  accepts only `vela_admin_session`. Admin sessions cannot call `/v1/*` and
  tenant sessions cannot call `/admin/v1/*` (`401`).
- Cookie-authenticated writes (any method other than `GET`/`HEAD`/`OPTIONS`)
  require `X-CSRF-Token` matching the session's CSRF token (constant-time
  comparison); missing/wrong → `403 {"error":"invalid csrf token"}`.
- Tenant sessions bind their `tenant_api_keys.id`; revoking the key
  immediately invalidates the session (session rows are also revoked in the
  same transaction). Admin sessions bind `sha256(CONTROL_ADMIN_TOKEN)`, so
  rotating the admin token invalidates existing admin sessions.
- Expiry is checked in SQL on every request and SSE re-auth; `last_seen_at` is
  touched at most once per minute. Login/logout opportunistically delete rows
  expired or revoked more than 24h ago.
- If the API is constructed without a session store, cookie login returns
  `503` while bearer auth keeps working.
- SSE (`GET /v1/requests/:id/events`) re-authenticates on every notification,
  fallback poll, and heartbeat. Cookie sessions are re-validated (expiry,
  revocation, API key revocation) at the same cadence and the stream closes
  when the session becomes invalid; bearer re-auth is unchanged.
- Audit events are emitted as structured JSON logs via `slog` with
  `audit: true`, `audit_event` (`session.login`, `session.login_denied`,
  `session.logout`, `csrf.rejected`), `audit_result`
  (`success|denied|failure`), and `tenant_id` when available. API keys, admin
  tokens, cookie values, CSRF tokens, and `Authorization` headers are never
  logged.
- Configuration: `CONTROL_SESSION_TTL` (default `12h`, must be >0) and
  `CONTROL_SESSION_COOKIE_SECURE` (`auto|true|false`, default `auto`: `Secure`
  when the request is TLS or `X-Forwarded-Proto: https`; explicit true/false
  overrides). Production should terminate TLS and forward
  `X-Forwarded-Proto: https` or set the flag to `true`.

### API hardening (rate limit, OpenAPI, headers)

- **OpenAPI**: `GET /openapi.yaml` serves the embedded OpenAPI 3.0.3 document
  without authentication (`Content-Type: application/yaml; charset=utf-8`,
  `Cache-Control: no-store`). The source lives at
  `internal/api/openapi.yaml` and is updated with the API.
- **Rate limiting** (tenant/admin default disabled): `CONTROL_RATE_LIMIT_RPS` is the
  per-identity token refill rate (tokens/second; `0` = disabled; negative or
  non-integer fails startup). `CONTROL_RATE_LIMIT_BURST` is the bucket
  capacity (`0` = default `max(1, rps*2)`; negative or non-integer fails
  startup). It applies only to authenticated `/v1/*` (one bucket per
  `tenantId`, shared by bearer keys and console cookies of that tenant) and
  `/admin/v1/*` (one shared admin bucket for the admin token and admin
  cookie). `/healthz`, `/readyz`, `/metrics`, `/openapi.yaml`, and `/auth/*`
  are exempt from these buckets; `401` authentication failures happen before
  rate limiting.
  Exceeding a bucket returns `429 {"error":"rate limit exceeded"}` with
  `Retry-After: 1` and `X-RateLimit-Limit` / `X-RateLimit-Remaining` /
  `X-RateLimit-Reset` headers. Buckets are in-memory **per API instance**:
  the deployment runs 2 API replicas, so each replica enforces the full
  configured rate independently and no Redis/DB dependency is added. Idle
  buckets are evicted to bound memory. The Kubernetes ConfigMap sets
  `CONTROL_RATE_LIMIT_RPS=50`, `CONTROL_RATE_LIMIT_BURST=100`.
- **Login rate limiting** (default enabled): the credential endpoints
  (`POST /auth/tenant/login`, `POST /auth/admin/login`, `POST /auth/logout`)
  share one token bucket keyed by **client IP**, configured with
  `CONTROL_AUTH_RATE_LIMIT_RPS` (default `5`, `0` = disabled; negative or
  non-integer fails startup) and `CONTROL_AUTH_RATE_LIMIT_BURST` (default
  `10`; `0` = default `max(1, rps*2)`; negative or non-integer fails
  startup). It throttles brute-force credential guessing independently from
  the tenant/admin buckets (a login attempt never consumes those, and vice
  versa). Exceeding it returns `429` with `Retry-After` and the same
  `X-RateLimit-*` headers. The Kubernetes ConfigMap sets
  `CONTROL_AUTH_RATE_LIMIT_RPS=5`, `CONTROL_AUTH_RATE_LIMIT_BURST=10`.
- **Session rate limiting** (default enabled, separate bucket): `GET
  /auth/session` does **not** share the login bucket. The Studio BFF resolves
  the session server-side for every browser request, so all browsers behind
  one Studio pod egress through the same IP; consuming the login bucket would
  turn normal traffic into `429` and, before this split, into cached `401`s.
  `CONTROL_AUTH_SESSION_RATE_LIMIT_RPS` (default `50`, `0` = disabled;
  negative or non-integer fails startup) and
  `CONTROL_AUTH_SESSION_RATE_LIMIT_BURST` (default `100`; `0` = default
  `max(1, rps*2)`; negative or non-integer fails startup) bound it with its
  own `auth-session:<clientIP>` bucket. `0` disables the session limiter
  entirely; it never consumes the login bucket, so a login flood cannot
  block session resolution and vice versa.
- **Trusted proxies**: gin defaults to trusting **every** proxy, so
  `c.ClientIP()` would accept a caller-supplied `X-Forwarded-For` and let a
  client choose its rate-limit bucket. `CONTROL_TRUSTED_PROXIES` (default
  empty) is a comma-separated list of proxy IPs/CIDRs honored for client-IP
  extraction; invalid entries fail startup. Empty means **no proxy is
  trusted**: the direct peer (`RemoteAddr`) is used and `X-Forwarded-For` is
  ignored. Set it to the gateway/LB source addresses in production so the
  limit is per real client; behind a proxy, a real client's `X-Forwarded-For`
  is only used when the immediate peer is in the trusted list (so a spoofed
  header from an untrusted peer is dropped).
- **Security headers**: all responses set `X-Content-Type-Options: nosniff`,
  `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`, and
  `Content-Security-Policy: frame-ancestors 'none'`.
- **Request ID**: all responses include `X-Request-Id`; a valid request
  header (1–128 visible ASCII, no spaces/control characters) is echoed,
  otherwise a UUID is generated. Never used as a logging format change.
- **Unknown routes / methods**: unmatched paths return
  `404 {"error":"not found"}` and wrong methods on known paths return
  `405 {"error":"method not allowed"}` as JSON.

Admin endpoints:

| Method / path | Body / behavior |
| --- | --- |
| `POST /admin/v1/tenants` | `{"id":"team-a"}` |
| `POST /admin/v1/tenants/:tenantId/api-keys` | Returns `{id,tenantId,key}`; plaintext key returned only once |
| `DELETE /admin/v1/tenants/:tenantId/api-keys/:keyId` | Revoke immediately; 204 |
| `POST /admin/v1/tenants/:tenantId/agents` | Register existing Actor; optional `isolationPolicy` and `harnessAdapter`; see below |
| `GET /admin/v1/tenants/:tenantId/agents` | Agents with binding details |
| `PATCH /admin/v1/tenants/:tenantId/agents/:agentId` | Only `{"enabled":false}` or `true`; `isolationPolicy` and `harnessAdapter` are immutable (`409`) |
| `GET /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings` | Dedicated per-aggregate bindings (see below) |
| `POST /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/suspend` | Manual suspend (idempotent if already suspended; `409` if in-flight / not active / actor busy; audited `aggregate.suspend`, metric `vela_aggregate_suspend_total{outcome}`) |
| `POST /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/resume` | Manual resume (idempotent if active; `409` if not suspended; reuses lease/ResumeActor/probe UID+Harness verification; audited `aggregate.resume`, metric `vela_aggregate_resume_total{outcome}`) |
| `POST /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/retire` | Retire aggregate (409 if in-flight; idempotent; deletes Actor; keeps history) |
| `POST /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/reset` | Reset aggregate (409 if in-flight; `generation += 1`, new actor name, clean reprovision on next request; keeps history) |

Registration example (201 response contains `agent` and `binding`):

```json
{
  "name": "assistant-a",
  "clusterId": "substrate",
  "atespace": "vela-runtime",
  "actorName": "runtime-routing-2",
  "credentialRef": "vela",
  "isDefault": false,
  "isolationPolicy": "shared",
  "harnessAdapter": "pi-durable"
}
```

Registration probes CONNECT, readiness identity, and authenticated health
before opening a DB transaction. It may wake the Actor but submits no task.
The database arbitrates concurrent registration; a conflict leaves no partial
Agent. Actor coordinates/UID and Harness are exclusive even after disabling.
Bindings cannot be deleted or changed. This API does not provision Actors.

`isolationPolicy` is optional: `"shared"` (default, one Actor per Agent) or
`"dedicated"` (one lazily provisioned Actor per `(tenantId, agentId,
aggregateId)`). Any other value returns `400`. Agent responses include
`isolationPolicy`. It is immutable after registration: `PATCH` carrying
`isolationPolicy` returns
`409 {"error":"isolationPolicy is immutable after registration"}`; register a
new Agent to change it. See [docs/dedicated-actors.md](../docs/dedicated-actors.md).

`harnessAdapter` is optional: `"pi-durable"` (default) or
`"openai-agents"`. Any other value returns `400`. Registration probes the
Actor's `/capabilities` and fails closed when the reported `harness` differs
from the requested adapter:
`409 {"error":"actor harness does not match the requested harnessAdapter"}`;
an unreadable/missing capabilities document is a retryable `503`. Agent
responses include `harnessAdapter`. It is immutable after registration: `PATCH`
carrying `harnessAdapter` returns
`409 {"error":"harnessAdapter is immutable after registration"}`. Switching
adapter means registering a new Agent against an Actor of the other harness;
history is not migrated. For `dedicated` Agents the adapter also selects the
`adapterTemplates` entry used to lazily create per-aggregate Actors (below).

Tenant endpoints:

| Method / path | Behavior |
| --- | --- |
| `GET /v1/agents` | List authenticated tenant's Agents |
| `GET /v1/agents/:agentId` | Agent state, no routing configuration |
| `POST /v1/agents/:agentId/requests` | `{"requestId":"demo-1","aggregateId":"default","prompt":"你好🙂"}` |
| `GET /v1/requests/:id` | Read durable state |
| `GET /v1/requests/:id/events` | SSE; supports `Last-Event-ID` |
| `POST /v1/artifacts` | Create pending artifact + `{artifact, ref}` + presigned upload URL (cookie writes require CSRF) |
| `GET /v1/artifacts` | List tenant artifacts (`{items:[{artifact,ref}]}`, paginated) |
| `GET /v1/artifacts/:id` | Artifact metadata + §7.2 `ref` |
| `DELETE /v1/artifacts/:id` | Delete artifact (`deleting` retry/GC then `deleted`, `204`, idempotent) |
| `GET /v1/artifacts/:id/download-url` | Presigned download URL for uploaded artifact |

Submission returns 202 with `{request,created}`. For a `dedicated` Agent the
first request for an `aggregateId` provisions its Actor synchronously; if
provisioning is unavailable the API returns
`503 {"error":"dedicated actor provisioning is unavailable"}`, writes no
`agent_requests` row, and consumes no dispatch retry; clients may retry the same
`requestId` (idempotent). Concurrency and lease takeover are described in
[docs/dedicated-actors.md](../docs/dedicated-actors.md). `request.agentId` identifies
the logical Agent; `request.id` is the request UUID used for GET/SSE.
Idempotency is scoped to `(tenant_id, agent_id, request_id)`:
same normalized prompt and `aggregateId` returns the existing request without
another outbox; a different prompt or `aggregateId` returns 409. Missing
`requestId` is generated server-side. `aggregateId` is a DNS-1123 label
(1..63 lowercase characters/digits/`-`, no case folding); omitting it uses
`"default"`, and an explicit empty or invalid value returns
`400 {"error":"invalid aggregateId"}`.
Disabling an Agent prevents new requests (409), but identical retries and
historical execution/GET/SSE continue. Cross-tenant resources return 404;
invalid/revoked keys return 401. SSE checks key validity every poll and closes upon revocation;
already persisted work is not cancelled.

New tenant keys contain 32 cryptographically random bytes. Only SHA-256 hashes
are stored in PG. Multiple active keys permit rotation. Do not log/store
plaintext issuance responses in ordinary application logs.

### Observability (metrics + audit)

- Prometheus metrics: `GET /metrics` is served on exactly one surface. When
  `CONTROL_METRICS_LISTEN_ADDR` is set (e.g. `0.0.0.0:9090`), a dedicated
  listener in every control-plane process owns `/metrics`, and the API listener
  (`CONTROL_LISTEN_ADDR`, port 8080) answers `404` so a scraper cannot pick up a
  per-process view by mistake. Without a dedicated listener the API listener
  serves `/metrics` as before. `CONTROL_METRICS_ENABLED=false` disables both
  (`404`). See [docs/observability.md](../docs/observability.md) for the
  full metric catalog and PromQL examples.
- Audit log: structured JSON log lines with `audit: true`, `audit_event`,
  `audit_result` for admin mutations, session events, and dedicated actor
  lifecycle/quota/capacity events; tokens, cookies, prompts, and certificates
  are never logged. See [docs/observability.md](../docs/observability.md).
- Kubernetes manifests set `CONTROL_METRICS_LISTEN_ADDR=0.0.0.0:9090`, expose
  container port `metrics` (9090), and allow ingress to 9090; restrict that
  port to your monitoring system in production.

### Database connection pool

`CONTROL_DB_MAX_CONNS` (default `16`, must be >0) sets the pgx pool size for
**each** control-plane process. The deployment runs 6 long-lived processes
(2 API, 2 dispatcher, 1 relay, 1 reconciler); each also opens one extra
connection for the PostgreSQL listener, so peak connections are roughly
`processes × (CONTROL_DB_MAX_CONNS + 1)`. Size PostgreSQL's `max_connections`
accordingly or lower the value. `MinConns` stays `1`, idle connections are
reclaimed after 5 minutes. The Kubernetes ConfigMap sets
`CONTROL_DB_MAX_CONNS=12` (≈ 6×13 = 78, leaving headroom under the default
`max_connections=100`).

## Dedicated actors

Agents registered with `isolationPolicy: "dedicated"` get one Substrate Actor
per `(tenantId, agentId, aggregateId)`; `shared` (default) keeps one Actor per
Agent. Naming is deterministic and immutable once rolled out:

```text
# generation <= 1 (missing/0 normalized to 1): frozen v1
canonicalV1 = "v1:" + itoa(len(clusterID)) + ":" + clusterID
            + itoa(len(atespace)) + ":" + atespace
            + itoa(len(tenantID)) + ":" + tenantID
            + itoa(len(agentID)) + ":" + agentID
            + itoa(len(aggregateID)) + ":" + aggregateID
name = "agg-" + hex(sha256(canonicalV1))[:32]

# generation > 1: v2 length-prefixed generation field ("3:gen" + decimal generation)
canonicalV2 = "v2:" + itoa(len(clusterID)) + ":" + clusterID
            + itoa(len(atespace)) + ":" + atespace
            + itoa(len(tenantID)) + ":" + tenantID
            + itoa(len(agentID)) + ":" + agentID
            + itoa(len(aggregateID)) + ":" + aggregateID
            + itoa(len("gen")) + ":" + "gen" + itoa(generation)
name = "agg-" + hex(sha256(canonicalV2))[:32]
```

Example vectors (`agentID = 00000000-0000-4000-8000-000000000001`):
generation 1 `substrate/vela-runtime/acme/default` =
`agg-3397973c390bba2e376ae50b005d4458`; generation 2 =
`agg-389a8423c87ea781f0d5e9097e07801a`.

Lazy provisioning flow (API mode, synchronous on the first request for an
aggregate): insert/claim a `vela.aggregate_bindings` `provisioning` placeholder
with a lease (`CONTROL_PROVISION_LEASE`, default `90s`) → ate-api
`CreateActor` (the profile template selected by the Agent's
`harnessAdapter`: `adapterTemplates[harnessAdapter]`, with `pi-durable` falling
back to the legacy `actorTemplate`; a missing entry for the Agent's adapter
fails closed) → `CreateActorEgressPolicy` (profile
`egressRules`) → `ResumeActor` → probe → commit a child `actor_bindings` row and
point `active_binding_id` at it, recording the profile egress template hash →
insert `agent_requests` and outbox. `AlreadyExists` is idempotent (`GetActor`
reuse); `ResourceExhausted` is retryable capacity pressure; `PermissionDenied`
means the atespace AccessPolicy is missing. Any failure returns
`503 {"error":"dedicated actor provisioning is unavailable"}` without creating
the request; provisioning failures are recorded as `failed` with
`retry_count`/`next_retry_at` exponential backoff.

Phase 3 lifecycle (schema v11; schema v10 adds console sessions):

- **Quota**: before creating a new aggregate mapping (missing row or
  reclaiming failed/retired) the claim transaction checks the Agent's
  non-retired aggregate count. At `CONTROL_DEDICATED_MAX_AGGREGATES_PER_AGENT`
  (default `20`; `0` unlimited) provisioning fails with quota semantics
  (`503`, `reason=quota_exceeded`, no placeholder/request/RPC). Existing
  active/suspended aggregates always reuse without the quota check.
- **Resume suspended**: an API request or dispatcher hitting `state=suspended`
  claims a resume lease (`lease_owner`/`lease_expires_at`), calls
  `ResumeActor`, verifies UID against the pinned binding, probes UID/Harness,
  then conditionally sets `state=active`, clears `suspended_at`/lease and
  touches `last_activity_at`. Failures clear the lease, keep `suspended`, and
  record `last_error`. No new binding row/UID is created.
- **Reconciler tasks** (each tick, independently; failures do not block other
  tasks): reclaim expired `provisioning` leases to `failed`; automatically
  retry due `failed` rows while `retry_count < max` (default base `30s`,
  max `10m`, max attempts `5`; success resets `retry_count=0`/`next_retry_at`); suspend idle active aggregates after
  `CONTROL_IDLE_SUSPEND_AFTER` (default `10m`; `0`/`0s` disables) when there
  are no `queued/admitted` requests and runtime `POST /prepare-sleep` returns
  200 (409 busy is skipped at debug level), then call `SuspendActor` and
  conditionally mark `suspended`; reconcile `egress_template_hash` drift by
  updating the ate-api egress policy (running actors go
  prepare-sleep→suspend→update→resume→probe; suspended actors update in place).
  Dispatcher also resumes suspended dedicated bindings before dispatch and
  recovers the "DB active, Actor suspended" race on `Ready`/`Submit` failure.
- **Capacity**: `ErrCapacity` during provision/resume logs structured
  `capacity_exhausted` warnings/errors (tenant/agent/aggregate/actor_name) and
  keeps `last_error`; there is no external metrics integration.
- **Binding constraints (schema v11)**: `actor_bindings` keeps its immutable
  trigger and history, but drops the unique constraints on
  `(cluster_id, atespace, actor_name)`, `(tenant_id, agent_id, aggregate_id)`
  and global `harness_id` so same-name recovery/rotation can append a new
  binding row and switch `active_binding_id`. Registration still returns 409
  against active/in-use actor names (`ActorNameInUse`, serialized per actor
  name by an advisory lock); `UNIQUE (cluster_id, actor_uid)`, Agent-level
  partial unique `(agent_id) WHERE aggregate_id IS NULL` and composite
  unique keys remain.
- **Actor loss / UID drift**: Reconciler `ReconcileIdentity` batches
  active/suspended aggregates (bounded per tick), calls `GetActor`, and on
  `NotFound` or UID mismatch marks the aggregate `failed` with `last_error`
  `actor not found`/`actor uid drift`, schedules the normal retry backoff, and
  fails queued/admitted requests on the old binding with result
  `{"status":"actor_failed","reason":"actor_lost"|"actor_uid_drift"}`
  (`GET /v1/requests/:id` exposes `failure.reason`). `SUSPENDED` is normal and
  `Unavailable`/`PermissionDenied` are logged and skipped. The existing failed
  retry flow recreates the same actor name (new UID; `AlreadyExists` reuses),
  probes new UID/harness, inserts a new binding row (new UID, same harness),
  switches `active_binding_id`, and fails any remaining old-binding requests
  with reason `actor_replaced`. Old binding rows/history stay forever.
- **Automatic delete / retention**: `CONTROL_AGGREGATE_DELETE_AFTER` (default
  `0` disabled; e.g. `24h`) makes the reconciler delete idle `suspended`
  aggregates with no `queued/admitted` requests once
  `COALESCE(last_activity_at, suspended_at, updated_at)` is older than the
  threshold (plus `deleting` compensation retries). It conditionally moves
  `suspended -> deleting`, calls `DeleteActor` (`NotFound` tolerated), then
  marks `retired` while keeping `active_binding_id`/binding history; failures
  keep `deleting` with `last_error` and retry next tick. It deletes only the
  Substrate Actor, never external PG pi-durable harness data. Metrics
  `vela_aggregate_delete_total{outcome="success"|"failed"|"not_found"}` and
  audit `aggregate.delete`.
- **Manual suspend/resume (admin)**: both return
  `200 {"aggregateBinding":{...,"state":...,"generation":N}}`, `404` for a
  missing agent/aggregate and `503` on ate-api/DB failures. `suspend` is
  idempotent when already `suspended` (no RPC), calls prepare-sleep then
  `SuspendActor` and conditionally updates `active -> suspended`, sharing the
  actor-side helper and `vela_aggregate_suspend_total{outcome}` metric with
  automatic idle suspension (`409 {"error":"aggregate is not active"}`,
  `409 {"error":"aggregate has in-flight requests"}`,
  `409 {"error":"actor is busy"}` and `409` when the conditional update misses;
  audited `aggregate.suspend`). `resume` is idempotent when already `active`
  (no RPC); a `suspended` aggregate reuses `Provisioner.ResumeAggregate`
  (lease, `ResumeActor`, pinned UID/Harness probe, conditional commit to active)
  and other states return `409 {"error":"aggregate is not suspended"}`. Cookie
  admin sessions require `X-CSRF-Token`; tenant sessions/keys get `401`.
- **Manual retire/reset (admin)**: both return
  `200 {"aggregateBinding":{...,"generation":N}}`, `404` for missing
  aggregate/agent, `409 {"error":"aggregate has in-flight requests"}` when
  queued/admitted requests exist, and `503` on ate-api/DB failures.
  `retire` is idempotent (already `retired` returns 200 without deleting),
  calls `DeleteActor` (`NotFound` tolerated), clears lease/suspended/last_error
  and keeps `active_binding_id`/history; audited as `aggregate.retire` and
  **not** counted in `vela_aggregate_delete_total`. `reset` deletes the old
  actor, fails raced old-binding requests (`aggregate_reset`), increments
  `generation`, recomputes `desired_actor_name`, clears live state/lease/
  retry/last_activity and sets `state='retired'` with `active_binding_id=NULL`;
  the next request provisions a brand-new actor name/harness and binding row
  (old rows retained). Metrics `vela_aggregate_reset_total{outcome}` and audit
  `aggregate.reset`. Actor loss/drift audits are `aggregate.actor_lost` /
  `aggregate.uid_drift` with `vela_aggregate_lost_total{reason}`.

ate-api client environment variables (profile values take precedence over
`CONTROL_ATE_API_ADDR` where noted):

- `CONTROL_ATE_API_ADDR` (default `api.ate-system.svc:443`; profile
  `ateApiAddr` overrides it)
- `CONTROL_ATE_API_SERVER_NAME` (default `api.ate-system.svc`, TLS ServerName)
- `CONTROL_PROVISION_TIMEOUT` (default `60s`)
- `CONTROL_PROVISION_LEASE` (default `90s`)
- `CONTROL_PROVISION_WAIT_POLL` (default `250ms`)
- `CONTROL_IDLE_SUSPEND_AFTER` (default `10m`; `0`/`0s` disables automatic idle suspend)
- `CONTROL_AGGREGATE_DELETE_AFTER` (default `0`/disabled; non-negative duration; `0s` disables automatic delete)
- `CONTROL_DEDICATED_MAX_AGGREGATES_PER_AGENT` (default `20`; `0` unlimited)
- `CONTROL_FAILED_RETRY_MAX_ATTEMPTS` (default `5`; `0` disables automatic retry)
- `CONTROL_FAILED_RETRY_BASE` (default `30s`)
- `CONTROL_FAILED_RETRY_MAX` (default `10m`)
- `CONTROL_SUSPEND_PREPARE_TIMEOUT` (default `5s`)
- mTLS reuses `CONTROL_ACTOR_CLIENT_CERT` / `CONTROL_ACTOR_SERVER_CA` (Pod
  identity + Service DNS trust bundle), dialed `dns:///api.ate-system.svc:443`
  with `round_robin`.

Admin inspection of dedicated bindings:

```
GET /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings
→ 200 {"aggregateBindings":[{tenantId, agentId, aggregateId, state,
     actorName, generation, actorUid?, bindingId?, harnessId?,
     lastActivityAt?, lastError?, createdAt, updatedAt}]}
```

`state ∈ provisioning|active|suspended|deleting|failed|retired`. Automatic
suspension, failed retries, actor-loss/UID-drift recovery and automatic
deletion are handled by the reconciler; use the admin `suspend`/`resume`/
`retire`/`reset` endpoints above for manual lifecycle operations. Full design and decisions:
[docs/dedicated-actors.md](../docs/dedicated-actors.md).

## Controlled routing configuration

`CONTROL_ACTOR_PROFILES_FILE` maps cluster IDs to a fixed router, port,
atespace allowlist, and credential-reference → environment-variable mapping.
Legacy `credentialEnv` use is fail-closed: it loads only for profile/ref pairs
on the operator-approved list with expiry, read from
`CONTROL_CREDENTIAL_ENV_EXEMPTIONS_FILE` (JSON array of
`{"profile","keys","expiresAt"}`). Without that file the control plane
refuses to start any profile that still uses `credentialEnv`. The local
quickstart ships `deploy/credential-env-exemptions.local.json` approving only
the sample `substrate`/`vela` pair until `2028-01-01T00:00:00Z`; renew or
migrate to `credentialFiles` before then (docs/credential-obo-governance.md §5.1).
Dedicated actors add the optional profile fields `ateApiAddr`, `actorTemplate`,
`adapterTemplates`, and `egressRules` (two `tlsPassthrough` rules: PostgreSQL
5432 exact SNI and LLM host 443 exact hostname). `adapterTemplates` maps a
harness adapter to the ActorTemplate used for lazily created Actors, e.g.
`{"pi-durable":"runtime-v13","openai-agents":"runtime-openai-v1"}`; template
names are environment-configurable. `pi-durable` falls back to `actorTemplate`
when the mapping is absent, so existing single-template profiles keep working;
any other adapter requires an explicit entry and otherwise fails closed.
`deploy/profiles.local.json` omits them and runs `shared`-only mode locally (no
local ate-api).
The router address is its `connect-tls` listener (Service port 8444), reached
over mTLS: this process presents its Pod identity credential bundle
(`CONTROL_ACTOR_CLIENT_CERT`, default
`/run/podidentity.podcert.ate.dev/credential-bundle.pem`) and verifies the
router against the Service DNS trust bundle (`CONTROL_ACTOR_SERVER_CA`,
default `/run/servicedns.podcert.ate.dev/trust-bundle.pem`). The install must
allowlist this workload's SPIFFE ID
(`--ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/<ns>/sa/<sa>`), or the
router serves no traffic at all.
Neither URLs nor filesystem paths are accepted by registration. Credentials
are resolved at startup, never from DB values. For Actor credential rotation,
update the referenced Secret and restart API/Dispatcher/Reconciler.
`CONTROL_ACTOR_RESPONSE_MAX_BYTES` (default `8MiB`, must be >0) bounds JSON
bodies read from the Actor `/submissions/:id` endpoint; a response that
exceeds it fails with an explicit `actor response exceeds N bytes` error
instead of being silently truncated. Because a stored result never shrinks,
the reconciler treats the oversize error as terminal for that request only:
it marks the request `failed` (`failure.kind = actor_failed`) without retrying
and continues with the rest of the binding, so one runaway response cannot
starve later requests.
The Resolver caches at most 128 clients and closes idle connections on
eviction/shutdown. A failed readiness check also closes idle connections so
the next attempt reconnects. Actor UID/Harness mismatch is fail-closed:
no submit/query, no automatic rebinding, no redirect to another Actor.
Expected/observed identities appear only in operator diagnostics; tenant
request errors do not expose routing or transport details.

## Verification

```bash
go test -race ./...
go vet ./...
docker compose up -d --wait
go test -race -tags=integration ./integration
docker compose down
```

Integration tests target only dedicated local test PG/Redis. They cover
same-number Actor submissions, tenant boundaries, atomic registration,
request/outbox idempotency, key revocation/SSE, immutable routes, migration
rollback, pending reclaim, and reconciliation scan fairness.
Operational steps are in `deploy/kubernetes/`.

This is control-plane logical isolation, not production isolation of
untrusted tenants. RLS, independent DB roles, enforced NetworkPolicy, OIDC,
and stronger per-Actor credential isolation remain separate work.
