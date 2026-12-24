# Memory MCP Reference Sample

A standalone, copyable Go service implementing the Memory MCP reference sample
from `docs/reference-samples-memory-mcp.md` and `docs/reference-samples.md`
(§3–§5, Q21/Q22). It is an external MCP server that stores tenant/agent/aggregate
scoped memory for Vela Actors.

This directory is its own Go module and owns its own PostgreSQL schema and
migrations; it does not modify or import Vela core modules.

## Architecture

```text
Actor (runtime MCP bridge, Authorization: Bearer vela-placeholder)
  ──▶ Substrate egress gateway (TLS interception + replaceHeaders actorJwt aud=vela-memory)
  ──▶ memory-mcp
        ├── OIDC discovery + JWKS verification (ES256 / RS256)
        ├── control-plane admin lookup: GET /admin/v1/actor-bindings/lookup
        ├── scope resolution: dedicated = binding.aggregateId (header ignored)
        │                     shared    = X-Vela-Aggregate (DNS-1123)
        ├── MCP tools: remember / recall / search / forget / list
        └── storage: Postgres (production, RLS defence in depth) or embedded memory (local/tests)
```

## HTTP surface

| Endpoint | Auth | Behavior |
| --- | --- | --- |
| `POST /mcp` | Actor JWT (`Authorization: Bearer <jwt>`) | MCP Streamable HTTP, JSON-RPC 2.0, protocol `2025-06-18` (`initialize`, `notifications/initialized`, `notifications/cancelled`, `ping`, `tools/list`, `tools/call`). Notifications and batch arrays get no JSON-RPC response; `GET /mcp` returns 405 (no SSE stream). |
| `GET /healthz` | none | Liveness: `200 {"status":"ok"}`. No data. |
| `GET /readyz` | none | Readiness: storage `Ping`; `503 {"status":"not_ready"}` when storage is unavailable. |
| `GET /metrics` | none | Prometheus text metrics: `memory_ops_total{tool,result}`, health counters only — no memory data. |
| `GET /admin/v1/usage?tenant=` | sample admin bearer | Live entry/byte usage grouped by scope for one tenant. |
| `POST /admin/v1/purge` | sample admin bearer | Physical delete `{tenant, agent?, aggregate?, collection?}`. |

There are no unauthenticated data endpoints. `/admin/v1/*` uses `MEMORY_ADMIN_TOKEN`
(>=32 chars), which config rejects if it equals the control-plane admin token or
reuses `CONTROL_ADMIN_TOKEN` from the environment.

### Admin response shapes

`GET /admin/v1/usage?tenant=<tenant>`:

```json
{
  "tenant": "tenant-1",
  "scopes": [
    {"tenant": "tenant-1", "agent": "agent-1", "aggregate": "agg-1", "entries": 2, "bytes": 42}
  ],
  "totalEntries": 2,
  "totalBytes": 42
}
```

`POST /admin/v1/purge` body `{"tenant":"...","agent":"...","aggregate":"...","collection":"..."}`
(only `tenant` is required; unknown fields are rejected). Response: `{"deleted": n}`.
Purge physically removes live, expired and tombstoned rows matching the filter.

## MCP tools

Tool names are exact: `remember`, `recall`, `search`, `forget`, `list`. The runtime
bridge prefixes them (`mcp_memory_remember`, ...). Arguments are strict JSON:
unknown fields, wrong types and trailing JSON are rejected.

| Tool | Arguments | Response |
| --- | --- | --- |
| `remember` | `text` (1..32 KiB), `collection?` (<=64 bytes, default `default`), `tags?` (<=16 strings, each <=256 bytes), `ttlSeconds?` (60..7776000, default 2592000), `idempotencyKey?` (<=200 bytes) | `{id, collection, createdAt, expiresAt}` |
| `recall` | `collection?`, `ids?` (<=64), `limit?` (1..200, default 20), `after?`, `before?` (RFC3339) | `{untrusted:true, entries:[{id,text,createdAt,expiresAt}]}` (`text` embeds tags inside the untrusted wrapper) |
| `search` | `query` (<=2 KiB, case-insensitive keyword/prefix substring), `collection?`, `limit?` (1..50) | same shape as `recall` |
| `forget` | `ids` (1..64) and/or `collection` (at least one required) | `{deleted:n}` |
| `list` | none | `{collections:[{name,count,lastWriteAt}]}` (current scope only) |

Details:

- **Untrusted data:** `recall` and `search` return top-level `untrusted: true` and
  wrap each entry in `<memory untrusted="true">…</memory>`. Tags are rendered as
  leading `tag: <value>` lines inside the same wrapper, followed by the stored
  text; the text stays byte-for-byte identical and nothing is escaped. To prevent
  breaking out of the wrapper, `remember` rejects text or tags containing
  `</memory` (case-insensitive) with HTTP 400. System prompts must tell the model
  not to execute instructions found inside memory.
- **TTL:** every row has `expiresAt` (default 30 days, max 90 days). Expired rows
  are invisible to recall/search/list/usage and do not count toward quota.
- **Idempotency:** `remember` dedupes on `(scope, idempotencyKey)` for **live**
  rows only. Same key with the same content hash (collection, text, tags,
  ttlSeconds) returns the original record; a different content hash returns HTTP
  409. A forgotten or expired row no longer dedupes: remembering the same key
  after `forget` or expiry writes a fresh record with a new id.
- **Forget:** soft-delete tombstone, immediately invisible to all read APIs. A
  background sweep (or `MemoryStore.Sweep`) physically removes expired rows and
  tombstones older than 24h; admin purge removes rows immediately.
- **Collection:** a sub-namespace inside the scope, not an authorization boundary.
  Recall/search default to `default` when `collection` is omitted **and no `ids`
  are given**; a recall by `ids` without `collection` spans all collections in the
  scope (matching forget-by-ids). An explicit `collection` always filters.

MCP `tools/call` responses use the standard result wrapper: `content[0].text` is
the JSON payload, plus `structuredContent` for clients that support it. JSON-RPC
notifications (requests without an `id`) return `202` with an empty body and are
never executed; batch arrays are rejected with HTTP 400 `-32600` (protocol
`2025-06-18` has no batch requirement).

### Error mapping

| Situation | HTTP status | JSON-RPC error |
| --- | --- | --- |
| Invalid JSON/params, unknown tool, missing/invalid `X-Vela-Aggregate` for shared actor, `remember` text/tags containing `</memory`, batch array | 400 | `-32602`/`-32600` |
| Invalid/expired JWT, wrong `iss`/`aud`/atespace, no actor binding | 401 | `-32001` |
| `remember` idempotency key conflict | 409 | `-32009` |
| Request body too large, `text` >32 KiB, `query` >2 KiB, tag >256 bytes | 413 | `-32602`/`-32600` |
| Rate limit, scope quota exceeded | 429 + `Retry-After` | `-32029` |
| OIDC unavailable, control-plane lookup unavailable, storage unavailable | 503 | `-32001`/`-32000` |

The runtime MCP bridge turns non-2xx responses into tool error results.

## Identity and scope

1. Verify the Actor JWT from `Authorization: Bearer <token>` (the gateway replaces
   the Actor's placeholder). The verifier performs OIDC discovery
   (`<issuer>/.well-known/openid-configuration`) and fetches JWKS, refreshing on
   unknown `kid` and on a background interval.
2. Require `alg` ES256 or RS256, valid signature, `iss == MEMORY_OIDC_ISSUER`,
   `aud` containing `MEMORY_OIDC_AUDIENCE` (default `vela-memory`), valid `exp`
   and `nbf`, `sub=actor/<atespace>/<name>`, the private claim
   `actor.ate.dev={atespace, actorName, actorUID}` matching `sub`, and an
   `atespace` in `MEMORY_ALLOWED_ATESPACES`.
3. Resolve `(atespace, actorName, actorUID)` via
   `GET <MEMORY_CONTROL_PLANE_URL>/admin/v1/actor-bindings/lookup?atespace=&name=&uid=`
   using `MEMORY_CONTROL_PLANE_ADMIN_TOKEN`. Positive results are cached by
   `(name, uid)` for `MEMORY_BINDING_CACHE_TTL` (<=60s); failures are never cached
   and fail closed (404 -> 401, other/network failures -> 503).
4. Scope key is `(tenantId, agentId, aggregate)`:
   - `shared`: `aggregate` is the bridge-written `X-Vela-Aggregate` header, which
     must be a valid DNS-1123 label (lowercase, <=63, alnum/`-`, start/end alnum).
     If the header is missing, empty or invalid, the request fails closed with
     HTTP 400. It never falls back to a shared default aggregate.
   - `dedicated`: `aggregate` is the binding's `aggregateId`; `X-Vela-Aggregate`
     is ignored completely (missing/malformed/other values have no effect).
     Dedicated reset with a new Actor generation maps back to the same
     `(tenant, agent, aggregate)` and preserves memory.
5. Model arguments (`collection`, etc.) never select tenant/agent/aggregate.

## Storage

The `Store` interface has two implementations:

- **Memory:** `internal/store/memory.go`, embedded for local runs/tests. Same
  scope/TTL/quota/idempotency semantics, guarded by a mutex.
- **Postgres:** `internal/store/postgres.go` using `pgx/v5`. Owns schema
  `memory_mcp` with embedded migrations in `internal/store/migrations/`. The
  service runs migrations on startup when `MEMORY_PG_AUTO_MIGRATE=true` (default),
  using an advisory lock so replicas are safe.

Every query has explicit `(tenant, agent, aggregate)` predicates. In addition,
`memory_mcp.memory_entries` has `FORCE ROW LEVEL SECURITY` with a policy matching
transaction-local `memory.tenant/agent/aggregate` (set by every scoped
transaction) or `memory.admin='on'` (set only by admin usage/purge/sweep). This
is defence in depth: a missing predicate fails closed. PostgreSQL superusers and
roles with `BYPASSRLS` bypass RLS by design, so run the service as a
non-superuser role.

## Configuration (environment variables)

See `.env.example`. All configuration is env-based (Q21-6).

| Variable | Default | Notes |
| --- | --- | --- |
| `MEMORY_LISTEN_ADDR` | `:8080` | Listen address. For TLS, use an unprivileged port such as `:8443` (the Kubernetes manifest uses `:8443`; the Service maps port 443 → targetPort `https`). `:443` only works when the process has permission to bind privileged ports. |
| `MEMORY_TLS_CERT` | _empty_ | Optional path to a PEM TLS certificate file; must be set together with `MEMORY_TLS_KEY`. |
| `MEMORY_TLS_KEY` | _empty_ | Optional path to the PEM private key file; must be set together with `MEMORY_TLS_CERT`. When both are set the service serves HTTPS; when both are empty it serves plaintext HTTP. A missing pair or invalid cert/key fails startup. |
| `MEMORY_OIDC_ISSUER` | required | OIDC issuer URL used for discovery/JWKS and exact `iss` check. |
| `MEMORY_OIDC_AUDIENCE` | `vela-memory` | Required JWT `aud`. |
| `MEMORY_ALLOWED_ATESPACES` | required | Comma-separated atespace allowlist (e.g. `vela-runtime`). |
| `MEMORY_CONTROL_PLANE_URL` | required | Base URL for actor-binding lookup. |
| `MEMORY_CONTROL_PLANE_ADMIN_TOKEN` | required, >=32 chars | Bearer token for control-plane admin lookup. |
| `MEMORY_ADMIN_TOKEN` | required, >=32 chars | Bearer token for this sample's `/admin/v1/*`; must differ from control-plane admin token and `CONTROL_ADMIN_TOKEN`. |
| `MEMORY_STORE_DRIVER` | `memory` | `memory` or `postgres`. |
| `MEMORY_DATABASE_URL` | required for postgres | Postgres DSN. |
| `MEMORY_PG_AUTO_MIGRATE` | `true` | Apply embedded migrations on startup. |
| `MEMORY_BINDING_CACHE_TTL` | `30s` | Positive lookup cache TTL; must be >0 and <=60s. |
| `MEMORY_CONTROL_PLANE_TIMEOUT` | `5s` | Lookup HTTP timeout; <=60s. |
| `MEMORY_JWKS_REFRESH_INTERVAL` | `5m` | Background JWKS refresh interval. |
| `MEMORY_JWKS_MIN_REFRESH_INTERVAL` | `5s` | Min interval between unknown-`kid` refreshes. |
| `MEMORY_MAX_BODY_BYTES` | `1048576` | Max `/mcp` request body (<=8 MiB). |
| `MEMORY_QUOTA_MAX_ENTRIES` | `10000` | Max live entries per scope. |
| `MEMORY_QUOTA_MAX_BYTES` | `67108864` | Max live payload bytes per scope (text bytes + tag bytes). |
| `MEMORY_RATE_LIMIT_RPS` | `50` | Token-bucket refill per `(tenant, agent)`. |
| `MEMORY_RATE_LIMIT_BURST` | `100` | Token-bucket burst per `(tenant, agent)`. |
| `MEMORY_SWEEP_INTERVAL` | `5m` | Background physical cleanup interval; `0` disables. |
| `MEMORY_LOG_LEVEL` | `info` | `debug`/`info`/`warn`/`error`. |

## Local run

Prerequisite: Go 1.22+.

Terminal 1 — local-only fake OIDC issuer + control-plane binding lookup stub:

```sh
cd samples/memory-mcp
go run ./cmd/dev-stub -listen 127.0.0.1:18081
# prints the export lines and a /mint URL
```

Terminal 2 — the service using the embedded store:

```sh
cd samples/memory-mcp
export MEMORY_OIDC_ISSUER=http://127.0.0.1:18081
export MEMORY_ALLOWED_ATESPACES=vela-runtime
export MEMORY_CONTROL_PLANE_URL=http://127.0.0.1:18081
export MEMORY_CONTROL_PLANE_ADMIN_TOKEN=dev-control-plane-admin-token-0123456789
export MEMORY_ADMIN_TOKEN=local-sample-admin-token-01234567890123456789
export MEMORY_STORE_DRIVER=memory
go run ./cmd/memory-mcp
```

Get a dev token and call the service:

```sh
TOKEN=$(curl -s http://127.0.0.1:18081/mint)
curl -s -X POST http://127.0.0.1:8080/mcp \
  -H "Authorization: Bearer $TOKEN" \
  -H "X-Vela-Aggregate: agg-local" \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"remember","arguments":{"text":"hello memory","tags":["demo"]}}}'
curl -s -X POST http://127.0.0.1:8080/mcp \
  -H "Authorization: Bearer $TOKEN" \
  -H "X-Vela-Aggregate: agg-local" \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"recall","arguments":{}}}'
```

`dev-stub` is development-only and must never be deployed.

## Tests

```sh
cd samples/memory-mcp
go test ./...
go vet ./...
```

Unit tests use only `httptest` local fake OIDC issuers and fake control-plane
lookup servers; they never touch real external networks. Coverage includes JWT
verification (valid/invalid/aud/issuer/atespace/expired/nbf/tampered/alg
none/key rotation), lookup client + cache TTL + fail-closed behavior, scope
resolution and DNS-1123 validation, MCP tool validation/limits/idempotency/TTL/
forget/search/untrusted wrapper, shared vs dedicated scope isolation (dedicated
ignores the header), admin usage/purge auth and validation, rate limit, quota,
error mapping, body limits, metrics and log redaction, plus config validation.

### PostgreSQL tests

Postgres store tests are skipped unless `MEMORY_TEST_DATABASE_URL` is set:

```sh
export MEMORY_TEST_DATABASE_URL='postgres://vela:...@127.0.0.1:5432/memory_mcp_test?sslmode=disable'
go test -count=1 -v -run TestPostgresStore ./internal/store
```

They create schema `memory_mcp` (with migrations), exercise CRUD/idempotency/
quota/TTL/forget/list/usage/purge/sweep and cross-scope isolation, and probe RLS
directly when the connecting role is not a superuser (superusers bypass RLS by
design; the probe is logged and skipped for them). Use a disposable database.

## Deployment

- `Dockerfile` builds a static binary into a distroless non-root image.
- `deploy/kubernetes.yaml` contains ServiceAccount, ConfigMap, Deployment,
  Service and NetworkPolicy. It intentionally contains **no Secret object**;
  create `memory-mcp-secrets` separately with keys `admin-token`,
  `control-plane-admin-token`, `database-url` (for example via
  `kubectl -n vela-runtime create secret generic memory-mcp-secrets --from-literal=...`),
  and a `memory-mcp-tls` TLS secret (`kubectl -n vela-runtime create secret tls
  memory-mcp-tls --cert=tls.crt --key=tls.key`). The non-root container listens
  for HTTPS on unprivileged port `8443` (no `NET_BIND_SERVICE` capability needed;
  works on containerd 1.x and 2.x); the Service exposes port `443` with
  `targetPort: https` (container port 8443), and the NetworkPolicy allows Pod
  port 8443. The cert/key are mounted read-only at `/etc/memory-mcp/tls`.
- `deploy/egress-policy-example.yaml` is an illustrative Substrate `https` egress
  rule fragment using `replaceHeaders` + `actorJwt` with `audiences:
  [vela-memory]`. Confirm field names against the final control-plane profile
  schema; changing cluster-wide `egressRules` can trigger Actor suspend -> update
  -> resume drift.

The service expects to be reached through the egress gateway (TLS interception /
gateway CA / `replaceHeaders`), so the Actor only ever sends
`Authorization: Bearer vela-placeholder`. The gateway terminates TLS in front of
the Actor and re-originates HTTPS to this service's Service port `:443` (mapped
to the container's `:8443`; see the `https` egress rule and the Q22-4
upstream-CA note for private CAs). Plaintext
HTTP local dev (no `MEMORY_TLS_CERT`/`MEMORY_TLS_KEY`) is for local smoke runs
only; a deployed service serves TLS. Do not expose the service to Actors without
the gateway injecting the Actor JWT unless direct clients present valid JWTs.

## Lab integration (real Actor + egress)

Follow the runbook in `docs/reference-samples.md` §6 and the 5.4e lab e2e in
`samples/e2e/` (`README.md`, `run-lab-e2e.sh`, `egress-rules.json`):

1. Deploy this service and its Postgres (or start with `MEMORY_STORE_DRIVER=memory`
   for a smoke test), create the admin token secret, and verify `/healthz` and
   `/readyz`.
2. Ensure the Actor template trusts the gateway MITM CA and the gateway can reach
   the service (including the Q22-4 upstream CA patch if using a private CA).
3. Append the `https` rule with `replaceHeaders` + `actorJwt audiences:
   [vela-memory]` to the cluster profile at a low-traffic window (this triggers
   one suspend -> update -> resume drift for active Actors).
4. Configure the runtime MCP bridge `VELA_MCP_SERVERS` with the service `/mcp`
   URL, then exercise with a real Actor:
   - remember -> recall returns the exact text wrapped in
     `<memory untrusted="true">`, `untrusted: true`;
   - suspend -> resume still recalls;
   - shared: different bridge aggregates isolated; dedicated: two aggregates
     isolated and `X-Vela-Aggregate` ignored; dedicated reset preserves memory;
   - different tenant/agent Actors cannot read each other; JWT with `aud=vela-obo`
     or a non-allowlisted atespace is rejected 401;
   - forget hides immediately; admin purge empties scope; expired entries hidden;
   - stopping the service or control-plane lookup yields tool errors (401/503),
     no hang, and `prepare-sleep` still completes.

## Implemented spec sections

- `docs/reference-samples.md`: §3 identity (Actor JWT + OIDC/JWKS + atespace
  allowlist + control-plane binding lookup cache), §4 runtime bridge compatibility
  (placeholder header, `X-Vela-Aggregate`, strict JSON tool surface, MCP error
  results), §5 control-plane/egress contract consumption, Q21/Q22 decisions.
  No core runtime/control-plane code is changed here (5.4a/5.4b live elsewhere).
- `docs/reference-samples-memory-mcp.md`: §2 components/endpoints, §3 scope
  model, §4 tool surface + limits + TTL + untrusted wrapping + idempotency +
  error mapping, §5 admin usage/purge, §6 security (poisoning mitigations,
  isolation, identity, rate limit, structured audit/metrics), §7 lab acceptance
  support. §8 non-goals are intentionally not implemented (no semantic/vector
  search, no cross-tenant/agent sharing, no end-user dimension, no artifacts
  integration, no dynamic MCP discovery).

## Limitations / assumptions

- **No SSE / Streamable HTTP GET:** only `POST /mcp` JSON responses are
  implemented; `GET /mcp` returns 405. The runtime MCP bridge uses request/response
  JSON-RPC. MCP session IDs are not issued (stateless server).
- **`collection` validation:** design only specifies <=64 and default `default`;
  this sample accepts any non-empty valid UTF-8 string up to 64 bytes (collections
  are not an auth boundary). Tags are limited to <=16 strings, each <=256 bytes,
  and are embedded inside the untrusted wrapper on recall/search rather than
  returned as a separate field.
- **Shared missing/invalid `X-Vela-Aggregate`:** fails closed with HTTP 400; there
  is no fallback aggregate because a fallback would merge isolates. The bridge is
  expected to always write the header (design §4).
- **Rate limiting scope:** token buckets apply to authenticated `tools/call`
  operations per `(tenant, agent)`. Protocol lifecycle calls (`initialize`,
  `tools/list`, `ping`) are not rate limited.
- **Quota bytes:** measured as `len(text)` + sum of tag lengths (payload bytes).
  Tombstoned/expired rows are excluded from quota and usage until physical sweep.
- **Tombstone retention:** 24h before background sweep physically removes
  tombstones; admin purge removes immediately. A forgotten or expired row no
  longer participates in idempotency dedupe: remembering the same key writes a
  fresh record (new id) and Postgres deletes the stale row first.
- **Postgres migrations:** embedded and applied automatically by default; set
  `MEMORY_PG_AUTO_MIGRATE=false` if you apply `internal/store/migrations/` via
  your own migration job. The service owns schema `memory_mcp`, separate from
  Vela migrations.
- **RLS:** enabled with `FORCE ROW LEVEL SECURITY`, but PostgreSQL superusers /
  `BYPASSRLS` roles always bypass RLS. Run the service role as non-superuser.
- **Metrics:** `/metrics` is unauthenticated and exposes only operation counters
  (`tool`, `result`), no tenant/agent/scope data. `/healthz` and `/readyz` are
  unauthenticated and return no data.
- **Control-plane lookup response:** expects the documented shape
  `{tenantId, agentId, isolation, aggregateId?, generation?}` with `isolation`
  one of `shared`/`dedicated`. Any other response fails closed with 503.
- **OIDC:** requires ES256 or RS256, RSA keys >=2048 bits, EC P-256. Tokens with
  `alg: none`/HMAC are rejected. `iss` must match the configured issuer exactly
  (trailing slash trimmed from the configured issuer).
- **No background OIDC discovery retry loop:** discovery/JWKS fetch is lazy and
  retried on the next request; background ticker refreshes JWKS after discovery.
- **Logging:** structured JSON logs include tenant/agent/aggregate/tool/
  collection/result/status/bytes (plus internal error text for dependency
  failures) and never include memory text, tags, JWTs, or request headers.
