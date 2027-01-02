# Vela API contract (console-facing)

Status: **frozen for console development** (v2, 2026-12-17). Frontend and
backend code against this document. Changing it requires review from both
sides, because the console pages and the list endpoints are developed in
parallel.

Additive only: every field and endpoint below extends the existing API; no
existing path, field, or status changes meaning.

## 1. Conventions

- Base URL: the control-plane HTTP API (local default `http://127.0.0.1:8080`).
- Auth (machine clients): `Authorization: Bearer <token>` on every `/v1` and
  `/admin/v1` call. This remains the standard for scripts and services.
  - `/v1/*` requires a **tenant key**. The admin token is rejected with `401`.
  - `/admin/v1/*` requires the **admin token** (at least 32 characters).
  - Bearer requests never require a CSRF token; existing bearer behavior and
    `/v1` / `/admin/v1` response shapes are unchanged.
- Auth (browser sessions, additive): the console logs in once and then relies
  on server-side session cookies. No token is stored in browser storage.
  - `POST /auth/tenant/login` — body `{"apiKey":"..."}`. Success:
    `200 {"kind":"tenant","tenantId":"...","csrfToken":"...","expiresAt":"..."}`
    plus `Set-Cookie: vela_tenant_session=<opaque>; Path=/; HttpOnly; SameSite=Lax; Max-Age=...`
    (`Secure` when enabled by configuration/TLS). Unknown/revoked key:
    `401 {"error":"unauthorized"}`; malformed JSON or unknown fields:
    `400 {"error":"invalid JSON"}`.
  - `POST /auth/admin/login` — body `{"adminToken":"..."}`. Success:
    `200 {"kind":"admin","csrfToken":"...","expiresAt":"..."}` plus
    `Set-Cookie: vela_admin_session=<opaque>; ...`. Wrong token:
    `401 {"error":"unauthorized"}`; admin token not configured:
    `503 {"error":"admin authentication is unavailable"}`.
  - `GET /auth/session` — always `200`:
    `{"tenant":{"tenantId","csrfToken","expiresAt"}|null,"admin":{"csrfToken","expiresAt"}|null}`.
    Invalid, expired, or revoked cookies are reported as `null` and cleared.
  - `POST /auth/logout` — optional body `{"scope":"tenant"|"admin"|"all"}`
    (default `"all"`). Revokes the matching sessions, clears their cookies
    (`Max-Age=0`), and returns `204`. If a valid session is present,
    `X-CSRF-Token` matching that session is required (`403
    {"error":"invalid csrf token"}`); with no valid session logout is
    idempotent `204`. Invalid scope returns `400 {"error":"invalid scope"}`.
  - Cookie attributes: `HttpOnly`, `Path=/`, `SameSite=Lax`; `Secure` follows
    `CONTROL_SESSION_COOKIE_SECURE` (`auto|true|false`, default `auto`:
    `Secure` on TLS or `X-Forwarded-Proto: https`).
  - When a request has no `Authorization` header, `/v1/*` authenticates with
    `vela_tenant_session` and `/admin/v1/*` with `vela_admin_session`. Tenant
    and admin sessions are isolated: the admin cookie cannot call `/v1/*` and
    the tenant cookie cannot call `/admin/v1/*` (both `401`).
  - Cookie-authenticated writes (methods other than `GET`/`HEAD`/`OPTIONS`)
    must send `X-CSRF-Token` equal to the matching session's `csrfToken`.
    Missing or wrong token returns `403 {"error":"invalid csrf token"}`.
    Reads and SSE `GET`s do not require CSRF.
  - Sessions are stored server-side by token hash, expire after
    `CONTROL_SESSION_TTL` (default `12h`), and are revoked immediately by
    logout, tenant API key revocation, or admin token rotation.
- Errors: `{"error": "<message>"}` with `400` invalid input, `401`
  unauthorized, `403` invalid CSRF token, `404` not found (also used for
  cross-tenant resources), `409` conflict, `503` unavailable.
- Unknown fields in a defined control-plane JSON request object return `400`.
  For the tenant API, this applies to `POST /v1/agents/:agentId/requests`,
  `POST /v1/requests/:id/cancel`, `POST /v1/requests/:id/input`,
  `POST /v1/events`, and `POST /v1/artifacts`, as well as the hook-authenticated
  `POST /v1/policy-decisions/:id`.
  - Nested fields follow their own schemas. Event `payload` and permitted
    approval `payload.arguments` carry caller-defined JSON data. Admin
    [config revisions](#new-admin-config-revisions-additive) preserve extension
    properties inside `toolConfig` and `approvalConfig`.
  - `DELETE /v1/artifacts/:id` and `POST /v1/callback-deliveries/:id/redrive`
    ignore the request body. `PUT /v1/artifacts/upload/:token` consumes raw
    artifact bytes.
  - The separate [Runtime Protocol v1](runtime-protocol.md) ignores unknown
    fields.
- The default JSON body limit is 70 KiB. For `POST /v1/requests/:id/input`,
  the serialized `payload` may be up to 256 KiB (`413` beyond). Submit
  `prompt` is at most 64 KiB and `requestId` at most 200 characters.
- Timestamps are RFC 3339 with nanoseconds.
- The server sends **no CORS headers**. Browsers must call it same-origin; in
  development that is the Vite dev proxy (section 8).

### API hardening (additive)

- **OpenAPI**: `GET /openapi.yaml` serves the embedded OpenAPI 3.0.3 document
  (`Content-Type: application/yaml; charset=utf-8`, `Cache-Control: no-store`)
  without authentication. It describes every `/v1`, `/admin/v1`, and `/auth`
  endpoint, including the admin aggregate-binding `suspend`/`resume`/
  `retire`/`reset` actions and the `429` rate-limit response.
- **Rate limiting** (optional, disabled by default):
  - `CONTROL_RATE_LIMIT_RPS` is the per-identity refill rate in tokens per
    second; `0` (default) disables limiting, negative or non-integer values
    fail startup.
  - `CONTROL_RATE_LIMIT_BURST` is the bucket capacity; `0` (default) means
    `max(1, rps*2)`, negative or non-integer values fail startup.
  - Applies only to **authenticated** `/v1/*` (one bucket per `tenantId`;
    bearer key and cookie session share it) and `/admin/v1/*` (one shared
    admin bucket for admin token and admin cookie). `/healthz`, `/readyz`,
    `/metrics`, `/openapi.yaml`, and `/auth/*` are never rate limited.
    Authentication runs first, so missing/invalid credentials still return
    `401`, not `429`.
  - Exceeding a bucket returns `429 {"error":"rate limit exceeded"}` with
    `Retry-After: <integer seconds>` (currently always `1`). Responses include
    `X-RateLimit-Limit` (burst), `X-RateLimit-Remaining`, and
    `X-RateLimit-Reset` (Unix seconds when the bucket is full again).
  - Buckets are in-memory per API process and instance-local: with the two API
    replicas each replica counts independently, and there is no Redis/DB
    dependency. Idle buckets are evicted to bound memory.
- **Security headers**: every response (including `404`/`405` and
  unauthenticated endpoints) carries `X-Content-Type-Options: nosniff`,
  `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`, and a conservative
  `Content-Security-Policy: frame-ancestors 'none'`.
- **Request ID**: every response carries `X-Request-Id`. A request-supplied
  value is echoed when it is 1–128 visible ASCII characters with no spaces or
  control characters; otherwise the server generates a UUID.
- **Unknown routes / methods**: unmatched paths return
  `404 {"error":"not found"}`; unsupported methods on a known path return
  `405 {"error":"method not allowed"}`. Both are JSON and go through the same
  headers middleware. Authentication still takes precedence on matched
  routes (an unauthenticated call to a matched route remains `401`).

## 2. Request object

Returned by `POST` submit, `GET` detail, list items, and SSE `data`.

| Field | Type | Notes |
| --- | --- | --- |
| `id` | uuid | Control-plane row ID. The only ID accepted by `GET /v1/requests/:id`. |
| `tenantId` | string | |
| `agentId` | uuid | Logical Agent that owns the request. |
| `harnessId` | string | Internal Actor harness; operator/debug display only. |
| `requestId` | string | Client-supplied idempotency key, scoped to `(tenantId, agentId)`. |
| `aggregateId` | string | **New.** Client-supplied grouping key, scoped to `(tenantId, agentId)`; DNS-1123 label, default `"default"` (section 4). |
| `promptHash` | string | SHA-256 hex of the stored prompt. |
| `promptPreview` | string | **New.** First 200 runes of the prompt. |
| `promptTruncated` | boolean | **New.** True when the prompt is longer than 200 runes. |
| `prompt` | string | **New.** Full prompt. Present **only** in `GET /v1/requests/:id`. |
| `status` | string | `queued` \| `admitted` \| `completed` \| `failed`. |
| `actorSubmissionId` | integer | Present once durably admitted to the Actor. |
| `answer` | object | **New.** Present when `status = completed` **and** the Actor result has an `answerEntry` (section 3). May be absent. |
| `failure` | object | **New.** Present when `status = failed` (section 3). |
| `cancellation` | object | **New (additive).** `{"reason":"deadline_exceeded"}` when a request settles as failed through the persisted deadline cancellation intent. Omitted for all other outcomes. |
| `result` | object | Raw Actor JSON, diagnostics only. Do not parse it in the UI. |
| `lastError` | string | Human-readable message. **Not** a terminal signal on its own (section 7). |
| `waiting` | boolean | **New.** True when the request has any `open` wait (approval, clarification, sub-agent call, event, ...). Unrelated to progress `state:"waiting"`; a waiting request stays `status: "admitted"`. Present in list, detail, and SSE request frames. |
| `pendingInputs` | array | **New.** Open `submission_input` waits. Present only in `GET /v1/requests/:id` and SSE `event: request` frames (not list items). Each item carries the runtime display snapshot (`id`, `kind`, `callId`, `name`, `arguments`, `summary`, `createdAt`, `expiresAt`) plus `deadlineAt` (control-plane deadline), optional `childRequestId` (sub-agent calls), and optional `lastRejection` (last runtime rejection message after a user input was rejected and the wait reopened; cleared on accept/clear). |
| `rollbackNotices` | array | **New (additive, P3c2).** Control-plane notices produced by a guarded Revert (§3.4 of `docs/actor-delivery.md`). Present only on `GET /v1/requests/:id` and `request` SSE frames when non-empty; omitted from list items and callback payloads. Each item is `{receiptId?, waitId?, createdSubmissionId?, reason}` with only the applicable `receiptId`, `waitId`, and `createdSubmissionId` present, and `reason` one of `workspace_rollback` or `snapshot_rollback`. Appending a notice advances `updatedAt`; notices appended after the request is terminal remain readable from `GET /v1/requests/:id` and do not re-emit callbacks. |
| `parentRequestId` | uuid | **New.** Present on child requests (`origin = "subagent"`). |
| `tokensUsed` | integer | **New (additive).** In parent-filtered list items, the request's own observed input plus output tokens, excluding descendants. Omitted when no positive usage has been recorded. |
| `budgetTokens` | integer | **New (additive).** Call-tree token budget metadata: the tree limit on root requests, the reserved allocation on subagent children. Remaining tree budget stays internal. |
| `budgetDeadlineAt` | timestamp | **New (additive).** Absolute call-tree deadline inherited by subagent children. |
| `artifacts` | array | **New (additive).** Normalized v2 §7.2 artifact references supplied to a child request via `call_agent`. Stored on the child request; not injected into its prompt or delivered to the child runtime. These input refs are distinct from `producedArtifacts`. |
| `producedArtifacts` | array | **New (additive, D3c/D3d).** Imported outputs in runtime publication order, each `{artifact, ref}` with a control-plane `vela-artifact://` ref. Present on `GET /v1/requests/:id` when non-empty; deleting/deleted rows are excluded. Terminal SSE `event: request` frames and `request.completed` callback payloads carry the settlement-time snapshot, which stays stable after later artifact deletion or expiry. |
| `callbackUrl` | string | **New (additive, batch 5.2a).** Echo of the registered callback endpoint URL linked at admission. Present on submit, detail, list items, and SSE request frames when set; omitted otherwise. Child requests never inherit it; it never contains a signing secret. |
| `harvest` | object | **New (additive).** Terminal-only per-step harvest outcome, for example `{"toolCalls":"complete","artifacts":"none"}`. Present on `GET /v1/requests/:id` and SSE request frames after the request is settled. Harvest failure never changes the terminal status. |
| `createdAt` / `updatedAt` | timestamp | |

`status` is one of the four values above; there are no other states. Wait
changes (open/resolved/accepted/void/`lastRejection`) and newly persisted
`rollbackNotices` bump `updatedAt` in the same transaction so SSE versioning
and `Last-Event-ID` see them.

Subagent children are ordinary requests exposed through the same endpoints: a
`subagent_call` pending opens a child request in the same transaction with
`parentRequestId` set to the parent request, `aggregateId` inherited from the
parent (Q4), `agentId` equal to the resolved alias target, and a display
`requestId` of `sub:<parent wait id>` (a random `:<suffix>` is appended only if
a tenant request already owns that id, Q10). Wait ids are DB-generated UUIDs
and repeated observations remain idempotent. The entire call tree shares one
root token budget (`CONTROL_SUBAGENT_MAX_TOKENS`) and absolute deadline
(`CONTROL_SUBAGENT_MAX_DURATION`) tracked in a root ledger; children receive a
reserved allocation (`budgetTokens`) and inherited `budgetDeadlineAt`. The
parent request reports `waiting:true` and its `pendingInputs[]` item carries
`childRequestId` until the child settles and the control plane injects the
child answer/error back into the parent runtime (`result` includes `output`,
optional `usage` and `artifacts`, where `artifacts` contains only control-plane
refs of the child request's successfully imported outputs in publication order.
Raw runtime result artifacts are never forwarded). Alias/cycle/depth/fanout/budget
validation failures resolve that same wait as an error using only `forbidden`,
`cycle`, `depth_exceeded`, `budget_exceeded` and `quota_exceeded` (malformed arguments and
invalid aliases/active revisions map to `forbidden`). Disabled/deleted target
Agents, missing bindings and unprovisioned dedicated aggregates leave the
`subagent_call` wait open (without a child) so its deadline applies and later
observations retry dispatch; they are never mapped to permanent `forbidden`
responses. Tenant quota rejection resolves the wait immediately with
`quota_exceeded` after the target is resolved and before call-tree budget
reservation; it creates no child request and is not retried. Normalized `call_agent` `artifacts` are stored on the
child request and exposed via the additive `artifacts` field; they are not
injected into the child prompt, and the runtime protocol currently has no
channel to deliver them to the child Actor. These are not new tenant API
responses beyond the additive fields listed in section 2.

## 3. Derived fields

The control plane derives these from `result` so the UI never parses pi-durable
internals.

`answer` (only when `status = completed`):

```json
{ "text": "length=5", "provider": "agentgateway", "model": "gpt-6-astra" }
```

- `text`: concatenation, in order, of `result.answerEntry.model[].content[]`
  entries whose `type` is `"text"`. May be an empty string for a tool-only
  answer. `content[]` may contain `thinking` entries before the `text` one;
  consumers must filter by `type`.
- `provider` / `model`: taken from the first message in
  `result.answerEntry.model[]`; both are optional and omitted when `model[]` is
  empty.
- **Omitted** when the Actor result has no `answerEntry` (a completed request
  is not guaranteed to have a displayable answer; the UI shows an empty state,
  not an error).

`cancellation` supplements the existing `failure` mapping on GET detail, list
items, submit retries, and terminal SSE request frames. A confirmed local
cancellation before admission keeps `actor_failed/cancelled`. An admitted
submission that settles as aborted keeps `unanswered/aborted`. Both carry
`cancellation.reason: "deadline_exceeded"` when the persisted cancellation
reason is `deadline_exceeded`. A pending cancellation intent, natural
completion, or other failure such as `cancel_unconfirmed` omits the field.

`failure` (only when `status = failed`):

```json
{ "kind": "unanswered", "reason": "nothing_to_answer" }
```

| `kind` | Source | `reason` |
| --- | --- | --- |
| `unanswered` | `result.status = "unanswered"` | `result.reason`, or `"unspecified"` |
| `unknown_submission` | `result.status = "unknown_submission"` | omitted, or `"snapshot_rollback"` when the loss was confirmed during a snapshot Revert |
| `actor_failed` | Proposed #186 budget dispatch failure. The Actor lacks the required capability or cannot load the pinned pricing snapshot. | `"budget_unsupported"` |
| `actor_failed` | Q12 config materialization wait failure: a request pinned to a config revision was not materialized and mounted within 10 minutes of creation (or its bundle failed permanently), and admission was confirmed not accepted. | `"config_revision_unavailable"` |
| `actor_failed` | any other failed row | `result.reason` when present; otherwise omitted |

Config-wait failures carry readable `lastError: "config revision unavailable"` and remain distinguishable from `budget_unsupported`. The Actor's `detail` payload is never exposed; it stays in operator logs.
`unknown_submission` surfaces `reason: "snapshot_rollback"` only when the
control plane settled the request after confirming the restored snapshot lost
the submission; otherwise `reason` stays omitted.

## 4. Endpoints

### Existing (unchanged)

| Method / path | Behavior |
| --- | --- |
| `GET /healthz`, `GET /readyz` | Liveness; readiness pings PostgreSQL. |
| `POST /v1/agents/:agentId/requests` | Submit. Body `{"requestId","aggregateId","prompt","callbackUrl"}` — `requestId`, `aggregateId`, and `callbackUrl` are optional. |
| `GET /v1/agents` | `{"agents":[Agent]}`. |
| `GET /v1/agents/:agentId` | `{"agent":Agent}`. |
| `GET /v1/requests/:id` | `{"request":Request}` — the only response carrying the full `prompt`. |
| `GET /v1/requests/:id/events` | SSE (section 6). |
| `POST /admin/v1/tenants` | Body `{"id"}`. |
| `POST /admin/v1/tenants/:tenantId/api-keys` | `201 {id,tenantId,key}`; plaintext key returned once. |
| `DELETE /admin/v1/tenants/:tenantId/api-keys/:keyId` | `204`. |
| `POST /admin/v1/tenants/:tenantId/agents` | Register an existing Actor; `201 {agent,binding}`. Optional `isolationPolicy` and `harnessAdapter` (see below). |
| `GET /admin/v1/tenants/:tenantId/agents` | `{"agents":[{agent,binding}]}`. |
| `PATCH /admin/v1/tenants/:tenantId/agents/:agentId` | Body `{"enabled":bool}`; `isolationPolicy` and `harnessAdapter` are immutable (`409`, see below). |

Submit returns `202 {"request":Request,"created":bool}`. Idempotency is scoped
to `(tenantId, agentId, requestId)`: the same normalized prompt **and the same
`aggregateId`** returns the existing request with `created:false`; a different
prompt or `aggregateId` returns `409`.

### Proposed: per-run budget (GH #186)

This section is non-normative. Runtime v2 §§8–9 are unchanged.
[The run budget design](run-budget.md) records decisions D1–D6 and the proposed TCK assertions.

- **Revision and submit (D1–D2).** An admin config revision may set the
  top-level `config.runBudget` alongside `modelParams`. A tenant may submit
  an optional `runBudget` with only `maxTokens` and/or `maxCostNanoUsd` to
  lower configured limits. For example, a revision with `maxTokens:1000` accepts
  `{"prompt":"Summarize","runBudget":{"maxTokens":600}}`. An invalid value,
  unknown key, or attempt to add or raise a dimension returns `400`. The
  first admission pins the effective budget separately. For idempotency,
  compare the RFC 8785 (JCS) digest of the explicitly supplied override.
  An omitted override and `{}` have the same digest. Revision defaults are
  excluded from the digest. An otherwise identical request replays the original
  even after a revision change. A different override digest on that key
  returns `409`. Activation checks static harness support. Submit remains
  asynchronous (`202`). A missing Actor capability prevents dispatch.
  A missing pinned pricing snapshot rejects runtime admission. Both settle the
  request as `failed` with `failure:{"kind":"actor_failed","reason":"budget_unsupported"}`.
- **Exhaustion (D3–D4).** In `fail` mode the existing terminal request status
  is `failed` with
  `failure:{"kind":"unanswered","reason":"budget_exhausted"}`. In `pending`
  mode an eligible budget wait uses `status:"admitted"`, `waiting:true` and
  `pendingInputs[].kind:"budget"` in GET detail and SSE `request` frames.
  Resolving the wait resumes the same request.
- **Renewal (D3).** A caller with the existing same-tenant input permission
  may send `approve` to that wait via
  `POST /v1/requests/:id/input` with, for example,
  `payload:{"arguments":{"maxTokens":900}}`. These are absolute limits on
  the current run, bounded by its pinned ceilings. `reject` uses the
  existing reason payload. For a new budget approval, the control plane
  validates the wait's current limits, pinned ceilings, and displayed minima
  before invoking the hook. An empty payload or `arguments` object, a higher
  value than the ceiling, a reduction, a new dimension, a value below a
  displayed minimum, or no increase returns `400`. The `request.input` hook
  receives only positive deltas in `permissionDelta.budget` (`tokens` and/or
  `costNanoUsd`) and can restrict the decision through the existing policy flow.
  Runtime validates the decision again on delivery. A runtime `400` reopens
  the wait with `pendingInputs[].lastRejection` under the existing rules.
  Receipt, audit and queued delivery rules apply. A rejection or an internal
  `error` delivery resumes the run with the error result under Runtime v2 §4.2.
  Any subsequent model call remains subject to its preflight budget check.
- **Console and Studio.** The proposed budget card and optional read-only
  `runBudget:{limit,charged}` use the same API and are gated on the request's
  budget capability. See [the display proposal](run-budget.md).
- **Quota and child requests (D5–D6).** Run exhaustion is an execution
  outcome. Tenant quota exhaustion keeps its admission-time `429` and
  `quota_exceeded` child result. A child dispatch that cannot reserve run
  budget uses the existing `budget_exceeded` child error.

### Run budget pricing administration (D5)

Platform operators manage the global price table through the existing admin
authentication and CSRF rules. These routes use the strict table format and
publication lifecycle in [the pricing snapshot design](run-budget.md#32-单价快照与缺价d5).

| Route | Contract |
| --- | --- |
| `GET /admin/v1/run-budget/pricing` | `200 {version,digest,table}` for the current version, with `ETag: "<version>"`. |
| `POST /admin/v1/run-budget/pricing` | Body is the whole price table. Requires one strong `If-Match: "<version>"` from the GET response. Publishes a new immutable version and makes it current in one transaction. Returns `201 {version,digest,table}` with the new ETag. |

POST returns `400` for an invalid table or missing or malformed `If-Match`,
`412` when another version is current, and `413` if the raw body exceeds
70 KiB or canonical bytes exceed 64 KiB. A failed precondition creates no
version. After an ambiguous response, GET the current version before retrying
with the original precondition. Publishing a replacement retires the
previous version for new root requests. Existing request trees keep their pinned
version. Publishing `{"schemaVersion":1,"providers":{}}` withdraws all quotes
for new roots and preserves the D5 missing-price behavior. Tenant routes and
daily token quota accounting keep their existing contracts.

### New: per-request model selection (additive, #397)

This section is implemented (stage 3 integration, pending review). The fixed
interface contract is
[#397 comment 8297269446](https://github.com/ai-hermes/vela/issues/397#issuecomment-8297269446).
The [model selection design](model-selection.md) records goals, data flow,
per-turn semantics, and failure modes.

- **Model reference.** `ModelRef` is `{"provider":"<provider>","id":"<model-id>"}`.
  Both fields are strings, non-empty after trimming, and at most 128 UTF-8 bytes
  each. Only the two keys are accepted; missing/extra fields, non-strings, or
  whitespace-only values are invalid. Values are compared by exact string match,
  case-sensitively, without alias expansion or normalization.
- **Config revisions.** `config.modelParams` remains an open JSON object with
  the existing 16 KiB and JCS digest rules. Two known keys are proposed:
  - `allowedModels`: optional array of 1–32 unique `ModelRef` values. Absent
    `allowedModels` and `defaultModel` means model selection is off for the
    Agent.
  - `defaultModel`: optional `ModelRef`. When present, `allowedModels` must be
    present and contain it.
  New revisions validate these keys at creation; failures return
  `400 {"error":"invalid modelParams: <reason>"}` and create no revision.
  Previously stored revisions remain readable and eligible for activation under
  the normal lifecycle rules; unknown keys remain preserved and ignored by the
  runtime. `modelParams.model` remains reserved for the deferred #188 alias
  design.
- **Model catalog.**
  `GET /v1/agents/:agentId/models` uses the tenant key or tenant session (GET
  needs no CSRF token). It returns the active revision's selection:

  ```json
  {
    "selectable": true,
    "models": [{"provider": "agentgateway", "id": "gpt-6-astra"}],
    "default": {"provider": "agentgateway", "id": "gpt-6-astra"}
  }
  ```

  `models` is the active revision's `allowedModels`; `default` is its
  `defaultModel` or `null` when unset. `selectable` is true only when
  `allowedModels` is non-empty and the Agent's runtime declares
  `features.modelSelection: true` (a runtime not yet probed counts as `false`).
  When not selectable, the response is exactly
  `{"selectable":false,"models":[],"default":null}`. Unknown or cross-tenant
  Agents return `404`.
- **Submit.** `POST /v1/agents/:agentId/requests` accepts an optional top-level
  `"model": ModelRef` in addition to the existing fields. Unknown fields
  continue to return `400`.
  - Invalid `model` shape returns `400 {"error":"invalid model"}`.
  - A model not in the active revision's `allowedModels` returns
    `400 {"error":"model not allowed"}`.
  - An explicit model when the Agent's runtime lacks `features.modelSelection`
    (including not yet probed) returns
    `400 {"error":"model selection not supported"}`.
  - When `model` is absent, the effective model is the revision's
    `defaultModel` if set and the runtime declares the capability; otherwise
    there is no model override and the runtime environment default is used.
  - The explicit `model` participates in the idempotency fingerprint; the same
    `requestId` with a different model keeps the existing `409` mismatch
    behavior.
  - The request object gains `"model": ModelRef|null`, the effective model sent
    to the runtime (`null` means the runtime default). It is persisted in a new
    migration column and immutable after admission. `answer.provider` /
    `answer.model` continue to reflect the model actually used.

### New: tenant request quotas (batch D1b)

Before creating a new request on either the shared or dedicated path, the
control plane checks the tenant's effective `concurrent`, `rpm`, and
`daily_tokens` limits in that order. A natural-key replay returns the existing
request without consuming quota, including when new submissions are rejected.
The replay lookup is repeated after the tenant admission lock is acquired so a
concurrent idempotent submission cannot be rejected by quota.

Quota rejection creates no request and returns:

```http
HTTP/1.1 429 Too Many Requests
Retry-After: 5
Content-Type: application/json

{"error":"quota exceeded","quota":"concurrent"}
```

`quota` is `concurrent`, `rpm`, or `daily_tokens`. `Retry-After` is a whole
number of seconds. It is fixed at `5` for concurrency, the ceiling of the time
until the oldest request leaves the 60-second RPM window for RPM, and the
ceiling of the time until the next UTC midnight for daily tokens. Quota
dimensions with an effective value of `0` are unlimited. See
`docs/tenant-quotas.md` §4.1 for the usage definitions.

For a `dedicated` Agent, the first request for an `aggregateId` provisions its
Actor synchronously. If provisioning is unavailable (timeout, capacity,
permission, readiness), submit returns
`503 {"error":"dedicated actor provisioning is unavailable"}` and **no request
is created**; the client may retry the same `requestId` (idempotent). The tenant
API still never exposes session/conversation/actor naming.

### Emergency admission suspension (#175)

| Admin endpoint | Strict JSON body |
| --- | --- |
| `POST /admin/v1/tenants/:tenantId/suspend` | `{"reason":"incident reference"}` |
| `POST /admin/v1/tenants/:tenantId/resume` | `{"reason":"recovery reference"}` |
| `POST /admin/v1/kill-switch` | `{"enabled":true,"reason":"incident reference"}`. Set `enabled:false` to clear. |

The same operations are available under `/admin` without `/v1` and use the
same admin authentication, CSRF checks, and rate-limit bucket. The trimmed
reason must contain 1–200 Unicode code points. Invalid bodies return `400`,
and unknown tenants return `404`. Success returns `200` with `suspendedAt`
(RFC 3339 timestamp or `null`), `changed` (boolean), and `affectedRequests`
(the number of nonterminal requests in scope when a new suspension was set).
An idempotent repeat keeps the original timestamp, returns `changed:false`,
and reports zero affected requests. A clear also reports zero. Each valid
attempt is audited as `tenant.suspend`, `tenant.resume`, `global.suspend` or
`global.resume`, with the admin principal, reason, count and outcome.

A suspension rejects new shared and dedicated submissions with
`503 {"error":"request admission is suspended","scope":"tenant"}`. A global
suspension takes precedence and returns `"scope":"global"`. No `Retry-After`
is sent because an operator controls recovery. Existing natural-key replays
still return `202` with `created:false`, and payload conflicts still return
`409`. Subagent admission in the affected scope is also fenced. Admin routes
and tenant request reads remain available. Tenant and global state are stored
in PostgreSQL, and clearing one scope leaves the other in effect.

The suspension applies a durable cutoff to committed work in scope. Workers
cancel matching queued, admitted and waiting requests in batches, using the
existing settlement and cooperative runtime cancel path (v2 §3). Clearing a
switch allows new submissions and preserves cancellation of previously covered
requests. While the scope remains suspended, a worker can claim a dedicated
Actor stop after `CONTROL_EMERGENCY_STOP_GRACE` for covered work still running
or for an unconfirmed runtime submission or cancellation. The claim fences the
binding generation and the delete uses the pinned Actor UID. A claim committed
before a clear continues through settlement. During that time, new submissions
for the fenced aggregate may receive `503` while other aggregates can admit
work. Confirmed stops fail outstanding requests with reason
`emergency_actor_stopped` and rotate the binding generation. The next new
request after recovery provisions a fresh Actor. Shared Actors are handled
through cooperative cancellation.

If `DeleteActor` continues to fail, the worker records each failed attempt on
the claimed binding. When failures reach
`CONTROL_EMERGENCY_STOP_MAX_FAILURES` (default `5`) or the time since the first
failed attempt reaches `CONTROL_EMERGENCY_STOP_FAILURE_TIMEOUT` (default
`10m`), whichever comes first, the binding transitions from
`emergency_stopping` to `emergency_failed`. Both settings are parsed and
validated by `config.Load` at process startup in every mode (including
`api`-only), and injected into the worker; both must be positive.
`emergency_failed` keeps the current generation fenced, so new submissions for
that aggregate continue to return `503`; it stops automatic delete retries
until an admin action. The failure audit records `state:"emergency_failed"`.
The transition increments
`vela_emergency_stop_total{outcome="failed"}` once. Successful settlement
increments `vela_emergency_stop_total{outcome="success"}`. Alert on
`increase(vela_emergency_stop_total{outcome="failed"}[10m]) > 0`.
Operational steps are in [the emergency runbook](operations-runbook.md#72-紧急终止开关-175).

### New: `aggregateId`

`aggregateId` groups requests: requests in one `(tenantId, agentId,
aggregateId)` are guaranteed to land in the same execution context (serialized,
sharing history); different values are isolated from each other. The API does
not name what that context is (conversation, actor, …) — how a group maps to an
Actor or a conversation is an Agent-level isolation policy, not part of this
HTTP contract.

- Omitted: the server treats it as `"default"` and echoes that back.
- Value: a Kubernetes **DNS-1123 label** — 1..63 characters,
  `^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`: lowercase ASCII letters, digits and
  `-`, starting and ending with a letter or digit. No dots, colons,
  underscores, uppercase, or leading/trailing `-`. No case folding: uppercase
  is rejected, not lowercased.
- An explicit empty string is invalid (use `"default"` or omit the field).
- Invalid value: `400 {"error":"invalid aggregateId"}`, checked before a
  request is created.
- Scope is `(tenantId, agentId)`: different Agents or tenants may reuse one
  value independently.
- Stored on `agent_requests.aggregate_id text NOT NULL DEFAULT 'default'` and
  echoed on every Request object (submit, detail, list items, SSE `data`).

### New: request callbackUrl (additive, batch 5.2a)

`POST /v1/agents/:agentId/requests` accepts optional `callbackUrl`:

- It must byte-equal the `url` of an `enabled` callback endpoint registered for
  the same tenant whose `agentId` is empty (all agents) or equals `:agentId`.
  There is no prefix, trimming, or URL normalization; otherwise the response is
  `400 {"error":"callback endpoint not registered"}` and no request is created.
- The request stores `agent_requests.callback_endpoint_id` (nullable FK). The
  request object echoes the endpoint URL as optional `callbackUrl` on submit,
  detail, list items, and SSE frames.
- Idempotent replay for `(tenantId, agentId, requestId)` uses the first
  admission: a later `callbackUrl` is not compared or overwritten.
- Child (`origin = "subagent"`) requests never inherit `callbackUrl`.
- Deleting the endpoint clears the request's endpoint reference (FK
  `ON DELETE SET NULL`); existing request identity/status is unchanged.

### New: request lists

```
GET /v1/requests?agentId=<uuid>&status=<status>&aggregateId=<id>&parentRequestId=<uuid>&limit=<n>&cursor=<opaque>
GET /v1/agents/:agentId/requests?status=<status>&aggregateId=<id>&limit=<n>&cursor=<opaque>
```

```json
{ "items": [ /* Request objects, newest first */ ], "nextCursor": "<opaque>" }
```

- `agentId` is accepted only by the tenant-wide endpoint. An unknown or
  cross-tenant Agent returns `404`.
- `status` is one of `queued`, `admitted`, `completed`, `failed`.
- `aggregateId` filters to one group (same DNS-1123 label validation).
- `parentRequestId` filters to direct children of that request and is supported
  by the tenant-wide endpoint. A valid UUID for an unknown parent, a parent
  without children, or a parent in another tenant yields an empty page. The
  usual filters and keyset ordering (`createdAt` descending, then `id`
  descending) still apply.
- `limit` is `1..100`, default `20`.
- `cursor` is opaque; clients must not parse or construct it.
- `nextCursor` is `null` when the page is the last one.
- Invalid `limit`, `cursor`, `status`, `agentId`, `aggregateId`, or `parentRequestId` returns
  `400 {"error":"invalid query"}`.
- Items never carry the full `prompt`.

### New: request tool history

```
GET /v1/requests/:id/tools?limit=<n>&cursor=<opaque>
```

```json
{
  "tools": [ /* ToolCallRecord, in runtime order */ ],
  "nextCursor": "<opaque>",
  "source": "live",
  "truncated": false
}
```

Additive, tenant-authenticated (`Authorization: Bearer <tenant key>` or the
`vela_tenant_session` cookie; the admin token and admin session are rejected
with `401`). The control plane never wakes a suspended Actor to serve this
endpoint. It reads a control-plane snapshot when one is authoritative and
proxies Runtime Protocol v1 `GET /submissions/:id/tools` only while the
request is live.

- `limit` is `1..200`, default `50`. Invalid `limit` returns
  `400 {"error":"invalid limit"}`.
- `cursor` is opaque; clients must not parse or construct it. The control
  plane encodes the page source (`live` or `snapshot`) and, for snapshots, the
  snapshot generation and next ordinal. A cursor issued for another source or
  an older snapshot generation, or a suspend snapshot from an earlier suspend
  claim returns `400 {"error":"invalid cursor"}`; the client restarts from the
  first page. Snapshot pagination is stable within
  one generation (no repeated or skipped records). `nextCursor` is `null` on
  the last page.
- Unknown or cross-tenant request returns `404 {"error":"request not found"}`.
- A request that has not been dispatched yet (no `actorSubmissionId`) returns
  `200 {"tools":[],"nextCursor":null,"source":"live","truncated":false}`:
  there is nothing to ask the Actor.
- A terminal request (`completed` / `failed`) is served from its `final`
  snapshot. If no final snapshot exists, including requests that terminalized
  before snapshots were introduced or whose final capture was unavailable, the
  response is `503 {"error":"tool history is unavailable"}`. This path never
  wakes the Actor.
- A non-terminal dedicated request whose aggregate is `suspending` or
  `suspended` is served from its `suspend` snapshot when that snapshot is
  `ok` and was captured during or after the aggregate's most recent successful
  suspend claim. An older snapshot, a stale snapshot, or a missing suspend
  snapshot returns the same `503` on a fresh read; the Actor is not resumed.
  The claim timestamp and snapshot are read together, so this fence also holds
  when the newer capture and stale-marker writes both fail. A cursor from an
  older cycle returns `400`. `final` snapshots are not affected by later
  suspend claims.
- A non-terminal request on an active aggregate (or any shared Agent) is
  proxied to the live runtime. Readiness uses the non-waking authenticated
  health observation and preserves pinned Actor identity and harness checks.
  Every pinned health response must include complete matching Actor identity.
  An older runtime that omits it returns `503` for live history, while snapshot
  reads remain available.
  Before a dedicated live read, the control plane refreshes aggregate activity
  to invalidate any older suspend candidate. If suspension still wins that
  race, no runtime request is sent and the suspend snapshot or `503` path above
  applies; a live cursor from before that transition returns `400`. The
  control plane never calls `ResumeAggregate` on this endpoint. A request whose
  harvest is pending follows these same aggregate-state rules.
- During a dedicated configuration switch, an awake pinned Actor can serve
  live history while the drain allows new claims. The switch closes that
  gate, waits for in-flight operations, and captures tool history before
  calling `prepare-sleep`. A `200` in the same fence epoch publishes the
  captured suspend snapshot. A failed or busy attempt discards its capture.
  Until a current snapshot is available after the gate closes, a fresh
  read returns `503`. A live cursor returns `400` when the active source
  has switched to the snapshot.
- If the live Actor is unavailable, not ready, does not implement tool history,
  or reports it no longer knows the submission (lost/rebuilt/retired), the
  response is `503 {"error":"tool history is unavailable"}` — never `500`.
  The runtime's `404` is one such case: from the tenant's point of view the
  request exists, only its history is unreachable.
- If the Actor reports a `/capabilities.harness` different from the Agent's
  registered `harnessAdapter`, the response is
  `409 {"error":"actor harness does not match the requested harnessAdapter"}`
  (permanent for this Agent/Actor pair, not retryable).
- Each `ToolCallRecord` is the runtime's record: `callId`, `name`, `kind`,
  `parentCallId`, `status`, `isError`, `error`, `arguments`, `output`,
  `details`, `structuredOutput`, `diagnostics`, `usage`, `startedAt`,
  `endedAt`, `durationMs`, `truncated`, `originalBytes`, `adapter`. Which
  optional fields are present is decided by the runtime capabilities; the
  control plane does not interpret them.
- `source` is `snapshot` for snapshot pages and `live` for live or empty
  pages. `truncated` is `true` when the snapshot stopped at
  `CONTROL_TOOL_SNAPSHOT_MAX_RECORDS` or `CONTROL_TOOL_SNAPSHOT_MAX_BYTES`.

### New: request cancel (Runtime Protocol v2 §3)

```
POST /v1/requests/:id/cancel
```

Additive, tenant-authenticated (`Authorization: Bearer <tenant key>` or the
`vela_tenant_session` cookie; the admin token and admin session are rejected
with `401`). Cookie-authenticated writes require `X-CSRF-Token` (missing or
wrong returns `403 {"error":"invalid csrf token"}`). The control plane proxies
Runtime Protocol v2 `POST /submissions/:id/cancel` for the request's pinned
Actor.

Request body is optional and strict JSON: an empty body or `{}`, or
`{"reason":"<≤200 characters>"}`. Length is counted in Unicode code points
(matching the runtime). Malformed JSON, non-object JSON, unknown fields, a
non-string `reason`, or a `reason` longer than 200 characters returns
`400 {"error":"..."}`. If the runtime itself rejects the body with `400`, the
control plane propagates that `400` (not `503`).

Success returns the current Request object **without** the full `prompt` (the
same presentation as list/submit responses) plus the runtime's neutral cancel
state:

```json
{
  "request": { "id": "...", "status": "admitted", "...": "..." },
  "cancel": { "state": "aborted" }
}
```

`cancel.state` is one of `aborted`, `already_placed`, or `settled`.

| Status | Condition |
| --- | --- |
| `200` | Runtime returned `settled`, or the request is already terminal (`completed`/`failed`): the control plane short-circuits to `{"cancel":{"state":"settled"}}` without waking the Actor. |
| `202` | Runtime accepted cancel (`aborted` or `already_placed`). |
| `400` | Invalid request ID or invalid cancel body. |
| `401` | Missing/invalid tenant credentials. |
| `403` | Invalid CSRF token on a cookie-authenticated write. |
| `404` | Unknown or cross-tenant request: `{"error":"request not found"}`. |
| `409` | Request has not been submitted to an Actor yet (`actorSubmissionId` absent): `{"error":"request has not been submitted to an actor"}`; or the Actor reports a different `/capabilities.harness` than the Agent's registered adapter: `{"error":"actor harness does not match the requested harnessAdapter"}`. |
| `501` | The resolved runtime does not expose cancel: `{"error":"cancel is not supported"}`. |
| `503` | Resolver is unavailable, the Actor cannot be woken/verified, or the runtime call fails: `{"error":"cancel is unavailable"}`. A runtime `404` (the Actor no longer knows the submission) is also mapped to this `503` because the tenant request still exists; this matches the tool-history endpoint. |
| `429` | Tenant rate limit exceeded (when enabled). |

Cancelling a request that is still `queued` (not yet admitted to an Actor) is
not supported by this endpoint yet; it returns `409` and is deferred to a
future task (the runtime cancel protocol only addresses admitted submissions).

Cancel is cooperative / best-effort (v2 §3.2): `202` means the request was
accepted, not that all side effects have already stopped. When the runtime
confirms `aborted`, `already_placed`, or `settled`, the control plane records
the first confirmation in the internal `cancel_accepted_at` field. Failed or
unknown calls and the local terminal short circuit leave that field alone.
The reconciler observes the runtime's terminal `status:"unanswered"` +
`reason:"aborted"` and stores it as a `status:"failed"` request with
`failure.kind:"unanswered"` and `failure.reason:"aborted"`. Clients observe
that terminal status asynchronously through `GET /v1/requests/:id` or the
existing SSE stream; no new request status is introduced.

Every cancel attempt is audited as `request.cancel` with result
`success`/`failure` and safe identifiers (`tenant_id`, `agent_id`,
`request_id`, `submission_id`, `state`). The optional `reason` body, prompts,
and credentials are never logged.

### New: request input (`POST /v1/requests/:id/input`)

Runtime Protocol v2 §4.2/§4.3 additive endpoint. Tenant key or
`vela_tenant_session` cookie (admin token rejected with `401`; cookie writes
require `X-CSRF-Token`). Unknown or cross-tenant requests return `404`.

Body: strict JSON `{idempotencyKey, target?, kind, payload}`. Unknown
top-level fields return `400`.

- `idempotencyKey`: non-empty string, at most 200 characters.
- `kind`: `approve` | `reject` | `message`. `result` / `error` return
  `403 {"error":"input kind is not allowed"}`; other kinds return `400`.
- `target`: required for `approve`/`reject`; optional for `message`. When
  present it must name an `open` `submission_input` wait of this request:
  unknown target `404 {"error":"pending input not found"}`; non-open
  `409 {"error":"input already resolved"}`; kind mismatch vs the wait kind
  `400` (see target mapping below).
- `payload`: required strict per-kind shape — `approve`: `{}` or
  `{arguments: object}`; `reject`: `{reason?: string}`; `message`:
  `{text: string, mode?: "steer"|"followUp"|"reject"}` (omitted `mode`
  normalizes to `"followUp"` before digesting). Serialized `payload` must be
  ≤256 KiB, otherwise `413 {"error":"payload exceeds 256 KiB"}`. Unknown
  fields in the per-kind `payload` object and wrong types return `400`.
  When a wait permits an `arguments` override, the control plane accepts
  caller-defined keys inside that object as tool arguments, subject to
  the applicable tool and policy checks.
- `message` without `target` is not a wait resolution: it proxies runtime
  `/input kind:"message"` queue injection (v2 §6). `message` with `target`
  resolves a `clarification` wait.

| Pending kind | Accepted tenant input kinds |
| --- | --- |
| `tool_approval` | `approve` / `reject` |
| `tool_recovery` | `approve` / `reject`. An approval uses `{}` and authorizes one retry with the saved effective arguments. The control plane returns `400` for an `arguments` override during wait validation, before policy evaluation or delivery. |
| `clarification` | `message` |
| `budget` (proposed, non-normative) | `approve` / `reject` |

Idempotency is receipt-first per `(request, idempotencyKey)`, before any wait
state check. Tenant inputs that pass validation, including targeted wait
decisions and no-target messages, use one durable row in
`vela.request_input_receipts`, keyed by `(request_uuid, idempotency_key)` and
linked to the wait when targeted. The same normalized `(target, kind, payload)`
digest replays the original outcome
forever (`202` with the same `inputId`/`waitId`/`createdSubmissionId`, or the
original rejection HTTP status and error message), even after the wait is
voided, cleared, reopened by another key, or the request is terminal; a
different digest returns `409 {"error":"idempotency key conflict"}`. Receipts
for multiple keys on the same request/wait coexist and are never overwritten:
a rejected key remains rejected forever and a later successful key has its own
receipt; **a new key is required to retry after a rejection**.

Success/queued response (`202`):

```json
{
  "requestId": "<control-plane request uuid>",
  "inputId": "<wait id for targeted waits, receipt id for no-target message>",
  "waitId": "<wait id; present only for targeted waits>",
  "accepted": true
}
```

When the Actor is suspended, waking, or unreachable, or the short bounded
immediate-delivery attempt times out, the decision is persisted and the
response is `202` with `"accepted":false,"delivery":"queued"` promptly; the
background deliverer wakes/retries using the same claim/`claim_gen` fence. The
tenant HTTP request **never synchronously wakes a sleeping/suspended Actor**.
For a no-target message that created a separate submission, the accepted
response may include `createdSubmissionId` (v2 §6).

**Policy Hook gate (`docs/policy-hooks.md`)**: after request/body/kind
validation, receipt/pending replay checks, and target wait/request validation
(guaranteed 404/409/400 inputs do not call the hook), the control plane runs
the most-specific enabled policy hook for `event:"request.input"` (agent hook
then tenant default; no hook = unchanged). The hook request body carries safe
metadata plus the control-plane-computed `permissionDelta` (`kind`, `target`,
target pending `kind`/name/safe summary, `overrides`; never raw
arguments/payload). Hook responses are strictly
`{decision:"allow"|"deny"|"pending", reason?}`; response-side permission
widenings are rejected. Receipt-first replay of an already accepted/rejected
input and replay of an active pending decision (including the resolved-allow
window before its continuation receipt exists) do **not** re-run hooks.

- Hook `deny` → `403 {"error":"input denied by policy","reason":"<sanitized reason>"}`
  **and a permanent `403` rejected receipt** so retries of the same
  `idempotencyKey` replay the same `403` without re-running the hook; no wait
  mutation and no runtime call.
- Hook `allow` → normal input flow (`permissionDelta` is request context only).
- Hook `pending` → creates a `policy_decision` wait blocking the input and
  returns `202`:

```json
{
  "requestId": "<request uuid>",
  "inputId": "<stable input id>",
  "waitId": "<policy decision wait id>",
  "accepted": false,
  "delivery": "pending",
  "status": "pending",
  "policyDecisionId": "<action id>",
  "deadlineAt": "<RFC3339>"
}
```

  `inputId` is stable across pending → allow replay for the same
  `idempotencyKey`: the original target `submission_input` wait id for targeted
  inputs, or the policy action id (also used as the continuation message
  receipt id) for a no-target message. `waitId` is the policy wait while
  pending and the target wait after an allow continuation. The original target
  wait stays `open`, no input receipt is written, and `policy_decision` waits
  do not appear in `pendingInputs` (request `waiting`/list waiting only reflect
  open `submission_input` waits).
- Hook failure (timeout, network, blocked/private address, non-2xx, malformed
  response, unknown decision, secret unavailable, invalid url) is always
  fail-closed: `503 {"error":"policy evaluation failed"}`, **no receipt**,
  no wait/runtime changes; the same key may be retried. There is no
  fail-open fallback.
- Audit event `request.policy` (safe metadata only, never payload/arguments/secret)
  and metrics `vela_policy_evaluations_total{result}` /
  `vela_policy_decisions_total{decision}` are recorded.

### New: policy decision callback (`POST /v1/policy-decisions/:id`)

Authenticated by the pending decision's hook secret, **not** by platform admin
token/cookie. Required headers:

- `X-Vela-Policy-Timestamp`: current UTC Unix seconds; enforced ±300s replay
  window.
- `X-Vela-Policy-Signature`: `v1=<hex(HMAC-SHA256(secret, timestamp + "." + id
  + "." + rawBody))>`.

The decision id is resolved within the hook's own tenant and must belong to
that hook (unknown/cross-tenant/cross-hook → `404`; invalid/missing signature
or stale timestamp → `401`). Path `id` is the `policyDecisionId` from the
pending input `202` response. Strict JSON body (≤64 KiB):

```json
{ "decision": "allow", "reason": "optional" }
```

- `decision`: `"allow" | "deny"`; response-side `permissionDelta` or any other
  unknown field → `400` (wait stays open).
- First-writer-wins against concurrent callbacks and the timeout scanner;
  already resolved → `409 {"error":"policy decision already resolved"}`.
- Success `200 {"id","policyDecisionId","waitId","requestId","decision","state":"resolved","reason"?}`.
  On `allow` the stored input action is continued through the existing
  target-wait/message delivery paths (queued receipt, claim fences preserved);
  on `deny` the action is rejected with a `403` rejected receipt so retries of
  the original idempotency key replay `403` without re-running hooks. Pending
  timeout always resolves as `deny` (never `allow`). Continuation failure
  rejects only the intercepted input (`503` rejected receipt), voids the
  policy wait and clears its resolution, and never sets request cancel intent
  or settles the user request. Completed `policy_decision` waits are cleared
  (resolution/display) and do not alter request runtime observation state.

For a `tool.call` action, the callback `id` is the signed webhook action ID.
The callback must authenticate against the admission-pinned hook generation.
It resolves the hook-only `approval` wait and queues runtime delivery. Tenant
input cannot target this wait. A signed `require_approval` callback resolves
as `deny` with `reason:"policy_invalid_response"` (see `docs/tool-policy.md`).

When the pinned Actor is already ready, the control plane makes one bounded
delivery attempt (using a detached write-back context so a client disconnect
cannot leave the wait in `delivering` until lease expiry):

- runtime `202` returns `202` with `accepted:true`.
- runtime `400`/`413` (shape / override unsupported) reopens a targeted wait
  (`open`, `pendingInputs[].lastRejection` updated, SSE `request` frame
  emitted) and is returned with its status/error (a no-target message receipt
  is rejected with that status/error instead). The rejected receipt is
  permanent for that key; a new key may retry on the reopened wait.
- runtime `404` with submission-not-found, `501` input-unsupported, or a
  permanent harness mismatch voids the wait and records request cancel intent
  (`cancel_reason="wait_delivery_failed"`, converging to
  `failed(wait_delivery_failed)`), returning that original `404`/`501`/`409`
  status and error. Replays of the same key always return that original
  failure, including after the wait is void/cleared or the request settled; a
  new key sees the void wait (`409 input already resolved`).
- a disappeared target (runtime `404` pending-input-not-found, or a `409`
  whose `GET /submissions/:id` no longer lists the pending id) clears/voids the
  wait **without** request cancel intent and returns
  `409 {"error":"input already resolved"}`; its receipt also replays that
  failure forever.
- runtime `409` whose target presence cannot be proven returns
  `202 delivery:"queued"` and is retried/verified by the background deliverer
  without exhausting the retry cap; transient/network failures also queue.

If the background deliverer later gets a runtime shape rejection, the wait
reopens with `lastRejection` and the failed receipt replays the stored
`400`/`413` for the same key/digest. A no-target message is not a wait
resolution: it uses the same durable receipt table as its queue, so it is
persisted and delivered/retried even when the Actor is waking or unreachable
(a deliberate deviation from the waits-design §5.1 synchronous proxy note,
because there is no wait row to carry the durable decision/retry state).

Audited as `request.input` with safe fields (`tenant_id`, `agent_id`,
`request_id`, `actor`, `submission_id`, `kind`, `target`, `source`); payload
and arguments are never logged.

### New: request capabilities (capability-gated Console controls)

```
GET /v1/requests/:id/capabilities
```

Additive tenant-authenticated read returning the pinned Actor's static runtime
`/capabilities` document, without waking/opening the harness:

```json
{ "capabilities": { "protocolVersion": "2", "harness": "pi-durable", "features": { "cancel": "cooperative" } } }
```

- Unknown/cross-tenant request → `404 {"error":"request not found"}`.
- Resolver/Actor/capabilities unavailable → `503 {"error":"capabilities are unavailable"}`.
- Runtime does not expose capabilities → `501 {"error":"capabilities are not supported"}`.
- The Console uses `capabilities.features.cancel` to decide whether to render
  the cancel button; missing/failed capabilities hide the optional action
  (fail-closed / degrade, never guess).

### New: events (`POST /v1/events`)

Runtime Protocol v2 §4.6 / waits design §5.3 additive endpoint. Tenant key or
`vela_tenant_session` cookie (admin token rejected with `401`; cookie writes
require `X-CSRF-Token`). Matches only waits of the authenticated tenant.

Body: strict JSON `{key, payload}`. Unknown top-level fields or trailing JSON
return `400 {"error":"invalid JSON"}`.

- `key`: non-empty, non-blank string, at most 200 characters. Blank/missing
  or too-long keys return `400`.
- `payload`: required JSON value of any type (including `null`). Object
  properties are preserved in the event wait result. Missing `payload` or
  invalid JSON returns `400`. The serialized `payload` must be at most 64 KiB,
  otherwise `413 {"error":"payload exceeds 64 KiB"}`. The raw request body is
  additionally capped at 70 KiB and oversized bodies return `413`.

Resolves all `open` event waits for `(tenantId, key)` whose route is
`{"source":"webhook","key":key}` to `resolution_kind:"result"`,
`resolution_source:"event"` and resolution `{"output": payload}`. Resolution
is first-writer-wins against timeout/timer/cancel; the owning request's
`updatedAt` (and therefore SSE version / `Last-Event-ID` reconnect) is bumped
in the same transaction, and the wait is queued for background delivery to
the runtime as `/input kind:"result"` (payload `{"output": payload}`).

Response `200`:

```json
{ "matched": 1 }
```

`matched` is the count of open waits actually resolved by this call. Events
are not idempotency-keyed and are never buffered before their wait is
registered: an event arriving before registration returns
`{"matched":0}` (retry later), and repeating an event after its waits were
resolved also returns `{"matched":0}`.

Audited per matched wait as `request.input` with `source:"event"` and safe
fields (`tenant_id`, `agent_id`, `request_id`, `actor`, `submission_id`,
`kind:"result"`, `target`, `input_id`, `event_key`); payloads are never logged.

Timer event waits (`{"source":"timer","at": <epoch ms>}`) have no endpoint:
the control plane sets `deadlineAt = min(created_at + TTL(event), runtime
expiresAt, at)`. When due, the timeout scanner resolves in one conditional
update: if `at` is earliest or tied it wins with `resolution_kind:"result"`,
`resolution_source:"timer"`, resolution
`{"output":{"source":"timer","firedAt":"<RFC3339 UTC ms, e.g. 2026-12-22T01:02:03.456Z>"}}`;
otherwise the wait expires as `error {code:"expired"}` with
`resolution_source:"timeout"`. An unknown/invalid event `source`/arguments
observed from runtime is resolved immediately as `error
{code:"unsupported"}` with `resolution_source:"runtime"` rather than staying
open forever.

### New: artifacts (presigned upload/download)

Additive tenant-scoped artifact API (full protocol, token scheme, storage,
security and configuration: `docs/artifacts.md`). Tenant bearer key or
`vela_tenant_session` cookie (admin token/admin session rejected with `401`);
cookie writes (`POST`/`DELETE`) require `X-CSRF-Token`. Artifacts are scoped to
the tenant only (no `agentId` binding). Tenant uploads have `source="upload"`.
D3c harvest imports have `source="agent"` and an optional `requestId` link.
D3a/D3b own runtime publication and content; D3c does not change runtime wire
semantics or runtime-private file retention.

| Method / path | Auth | Behavior |
| --- | --- | --- |
| `POST /v1/artifacts` | tenant bearer/cookie + CSRF | Create pending artifact + `{artifact, ref}` + presigned upload URL (`201`) |
| `GET /v1/artifacts?limit=&cursor=&source=&requestId=` | tenant bearer/cookie | List non-deleted artifacts (`{"items":[{"artifact":...,"ref":...}],"nextCursor":...}`); optional `source=agent\|upload` and `requestId=<uuid>` filters; Agent imports whose `expiresAt` has passed are excluded before maintenance; invalid values `400 invalid query` |
| `GET /v1/artifacts/:id` | tenant bearer/cookie | `{artifact, ref}` metadata (`404` unknown/cross-tenant/deleting/deleted; `410` for an Agent import past its TTL, including after TTL cleanup) |
| `DELETE /v1/artifacts/:id` | tenant bearer/cookie + CSRF | `deleting` state + object removal + finalize `deleted` (`204`, idempotent) |
| `GET /v1/artifacts/:id/download-url` | tenant bearer/cookie | Issue presigned download URL (`200`) |
| `PUT /v1/artifacts/upload/:token` | HMAC token | Presigned upload (one-shot, bounded, digest/size verified), returns `{artifact, ref}` |
| `GET`/`HEAD /v1/artifacts/download/:token` | HMAC token | Presigned download (`Content-Disposition: attachment`, no Range) |

Create body is strict JSON (unknown fields `400`); all fields optional:

```json
{ "name": "report.pdf", "mediaType": "application/pdf", "size": 182044, "digest": "sha256:..." }
```

- `name` ≤255 runes/no control chars; `mediaType` printable ASCII
  `type/subtype` ≤255 bytes (not an allow-list); `size` `1..CONTROL_ARTIFACT_MAX_BYTES`
  (default 64 MiB); `digest` `sha256:<64 lowercase hex>`. §7.2 `ref`
  serialization ≤2 KiB and field bounds are validated before persistence.
- Response `201`:
  `{"artifact": Artifact, "ref": ArtifactRef, "upload": {"url": "/v1/artifacts/upload/<token>", "method": "PUT", "expiresAt": ...}}`.
  `Artifact` carries metadata only: `id`, `tenantId`, optional
  `name`/`mediaType`/`size`/`digest`, `uri`
  (`vela-artifact://artifacts/<escaped-tenant>/<id>`, stable, no token or
  storage path), `state` (`pending|uploaded|expired|deleting|deleted`),
  `source` (`upload|agent`), `createdAt`, `updatedAt`, `uploadExpiresAt`,
  optional `requestId`/`expiresAt` for Agent imports and optional
  `uploadedAt`/`deletedAt`. `expiresAt` is absent when Agent import TTL is
  disabled.
- Agent imports may contain zero bytes. They must carry the verified empty
  SHA-256 digest and remain readable through metadata and download endpoints.
  This does not change the nonempty rule for tenant upload intents or uploads.
- `ref` contains **only** the Runtime Protocol v2 §7.2 ArtifactRef fields:
  `{uri, mediaType?, name?, size?, digest?}` (one serialized item ≤2 KiB).
  Clients must pass `ref` (not the full `artifact` object, whose extra fields
  cause runtime `/input` strict validation `400`) into `/input kind:"result"`
  `artifacts[]` or `call_agent` arguments. A pending or expired artifact's
  `ref`/URI is reserved and **not usable in `/input`** until upload completes
  and state is `uploaded`; this is **client guidance only** — runtime `/input`
  and `call_agent` validate shape/bounds only and cannot verify artifact state,
  and the control plane does not validate refs on the runtime wire. Download
  URL/download reject pending (`409`) and expired (`410`) artifacts.
- Download intent returns
  `{"artifact": Artifact, "ref": ArtifactRef, "download": {"url": "/v1/artifacts/download/<token>", "method": "GET", "expiresAt": ...}}`.
  Pending → `409`, expired → `410`, unknown/cross-tenant/deleting/deleted →
  `404`.
- Delete marks the row `deleting` before removing object bytes, then finalizes
  `deleted`; if object deletion fails the row stays `deleting` and
  startup/periodic maintenance retries it. Upload commit failures compensate by
  deleting the finalized object (or recover the `uploaded` row on an ambiguous
  commit error). Ordinary failures leave no untracked blob. The process-crash
  window in the upload rules still applies. Reads/lists hide
  `deleting`/`deleted`; deleted metadata rows are retained.
- Agent imports expire after `CONTROL_AGENT_ARTIFACT_TTL` (default `720h`; zero
  disables expiry). Metadata and download endpoints return `410` once the
  control-plane deadline passes, including after bounded maintenance has moved
  the row to `deleting` or `deleted`. A tenant `DELETE` completed before the TTL
  keeps the deleted-row `404` semantics. Live request detail and Agent artifact
  lists exclude already-expired rows before maintenance transitions them.
  Bounded maintenance reuses the existing `deleting` retry path and never
  deletes runtime-private files.
- Expiry uses one injected service clock threaded through signing, service
  checks and store writes. Reads do not run tenant-wide UPDATEs: `GET`/download
  lazily expire only the specific due artifact, list expires only due pending
  rows on its page, and bounded periodic maintenance sweeps pending and due
  Agent-import expiry and cleans stale `.tmp-*` staging files (age threshold,
  root containment).
- Presigned URLs are control-plane-origin-relative and authenticated by an
  HMAC-SHA256 token (`op` `put`/`get`, tenant, artifact UUID, expiry, key
  version) rather than tenant bearer/cookie/CSRF. Tokens are shared-key
  verifiable across API replicas; invalid/tampered/expired tokens and tokens
  whose key version is not held all return the same generic `401`
  (`invalid or expired artifact token`). The untrusted token version is never
  logged or audited before MAC verification (no `key_version` field); rotation
  keeps current + explicitly mapped previous version only, so keep the previous
  key through the URL TTL and never reuse versions.
- Upload: bounded by `CONTROL_ARTIFACT_MAX_BYTES` (`413` oversize), empty → `400`,
  declared size/digest mismatch → `400`, already uploaded/replay → `409`,
  expired → `410`; atomic temp-file staging + finalize; one-shot; failed commit
  compensates by deleting the finalized object and allows retry. A process crash
  between finalize and commit or compensation has a documented orphan-blob window.
- Download: sanitized allow-listed `Content-Type` (active types such as
  `text/html`/`image/svg+xml` fall back to `application/octet-stream`),
  `Content-Length`, safe `Content-Disposition: attachment`,
  `Cache-Control: private, no-store`, `X-Content-Type-Options: nosniff`; range
  not supported; `HEAD` same headers without body.
- Signing key `CONTROL_ARTIFACT_SIGNING_KEY` is optional: absent → API starts
  but all `/v1/artifacts*` endpoints return `503`; malformed configured key
  fails startup. Reconciler Agent import and artifact maintenance do not require
  this signing key. Rotation via `CONTROL_ARTIFACT_SIGNING_KEY_VERSION` /
  `CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS` (plus optional
  `CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS_VERSION`, default `current-1`, must be
  positive and less than current); URL TTL via `CONTROL_ARTIFACT_URL_TTL`
  (default `15m`); storage root via `CONTROL_ARTIFACT_DIR` (default
  `/var/lib/vela/artifacts`).
- Agent-import retention uses `CONTROL_AGENT_ARTIFACT_TTL` (default `720h`,
  zero disables expiry). Imports validate declared size and SHA-256 while
  streaming, fall back to safe metadata when name/mediaType is invalid, and
  are idempotent per `(requestId, runtimeArtifactId)`.
- `FileStore` is local disk. Every `api`, `reconciler`, and `all` process that
  imports, serves, deletes, or maintains artifacts must mount the same shared
  volume (e.g. ReadWriteMany PVC) at the same `CONTROL_ARTIFACT_DIR`. This
  includes split API/reconciler deployments. Separate local directories are
  unsafe because deletion on one process cannot see bytes on another and treats
  a missing local file as success. A reconciler without a usable artifact store
  logs one startup warning and continues with Agent imports unavailable.
- Audit events `artifact.create|upload|download_url|download|delete` contain
  safe identifiers only (never tokens/URLs/storage keys/object bytes/names).
  Failed upload/download audit events keep verified token `tenant_id` and
  `artifact_id` context; all token failures use `error:"invalid_token"` with no
  attacker-controlled key version fields.
  Metrics: `vela_artifact_operations_total{operation,result}`.

### New: admin lists

```
GET /admin/v1/tenants                          → {"tenants":[{"id","createdAt"}]}
GET /admin/v1/tenants/:tenantId/api-keys       → {"keys":[{"id","tenantId","createdAt","revokedAt"}]}
```

Tenant and key counts are small, so these are unpaginated. A key's plaintext
value is never returned after issuance.

### New: tenant quotas (batch D1a)

Per-tenant request and token quotas (full design in `docs/tenant-quotas.md`).
Global defaults come from `CONTROL_TENANT_QUOTA_MAX_CONCURRENT` (`16`),
`CONTROL_TENANT_QUOTA_RPM` (`60`), and `CONTROL_TENANT_QUOTA_DAILY_TOKENS`
(`10000000`); `0` disables a dimension. Admin API (admin token or admin
cookie; cookie writes require `X-CSRF-Token`):

| Method / path | Behavior |
| --- | --- |
| `GET /admin/v1/tenants/:tenantId/quota` | `200 {"effective":TenantQuotaLimits,"overrides":TenantQuotaOverrides,"usage":TenantQuotaUsage}`; unknown tenant `404`. |
| `PUT /admin/v1/tenants/:tenantId/quota` | Strict JSON partial update. `maxConcurrent`, `rpm`, and `dailyTokens` are each optional. A non-negative integer sets the override; `null` restores the global default; an omitted field is unchanged. `maxConcurrent`/`rpm` must fit a 32-bit integer and `dailyTokens` a 64-bit integer. Unknown fields, negative, fractional, or out-of-range values return `400`; unknown tenant `404`. Success returns `200` with the same shape as `GET` and audits `tenant_quota.update`. |

`effective` is the per-tenant override resolved against the global defaults.
`overrides` fields are `null` when unset. `usage` is a point-in-time snapshot:

- `concurrent` counts requests with `status IN ('queued','admitted')`, excluding
  waiting requests (`status='admitted' AND runtime_state='interrupted'`).
- `rpm` counts requests created in the DB-clock window `[now()-60s, now())`.
- `dailyTokens` and `day` come from the UTC natural-day token ledger.

```json
{
  "effective": { "maxConcurrent": 16, "rpm": 60, "dailyTokens": 10000000 },
  "overrides": { "maxConcurrent": null, "rpm": 120, "dailyTokens": null },
  "usage": { "concurrent": 3, "rpm": 7, "dailyTokens": 1520033, "day": "2026-12-26" }
}
```

Tenant read-only API:

| Method / path | Behavior |
| --- | --- |
| `GET /v1/quota` | `200 {"effective":TenantQuotaLimits,"usage":TenantQuotaUsage}` for the authenticated tenant. Never includes `overrides`. |

`GET /v1/quota` requires a tenant key or tenant session cookie. Both shapes
use the same field names as the admin response.

### New: admin actor-binding lookup (batch 5.4b)

Admin-only, read-only reverse lookup used by external sample services (Memory
MCP, OBO proxy; see `docs/reference-samples.md` §3). Maps an Actor JWT's
gateway-injected identity coordinates back to a tenant/agent:

```
GET /admin/v1/actor-bindings/lookup?atespace=<label>&name=<actor-name>&uid=<uuid>
  → 200 {"tenantId","agentId","isolation","aggregateId"?,"generation"?}
```

- Requires the admin token or admin session (admin bearer recommended for
  services); tenant credentials and unauthenticated requests are `401`. Subject
  to the existing admin rate-limit bucket.
- All three query parameters are required: `atespace` is a DNS-1123 label
  (`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`), `name` is the actor name (≤200
  bytes, trimmed), `uid` is the actor UID as a UUID. Missing/invalid →
  `400 {"error":"..."}`.
- The lookup matches `actor_bindings` by `(atespace, actor_name, actor_uid)`.
  A uid mismatch or no matching binding → `404 {"error":"actor binding not
  found"}` (the sample service maps this to `401`; the control plane never
  reveals whether an actor name exists).
- `isolation` is the agent's domain isolation policy: `shared` or `dedicated`.
- For a `shared` binding `aggregateId` and `generation` are omitted. For a
  `dedicated` binding both are present: `aggregateId` is the binding's
  aggregate, and `generation` is its aggregate generation (present when the
  binding is the active binding of that aggregate).
- Read-only: it never mutates bindings, requests, or aggregate state.
- The response is minimal and never includes `credentialRef`, `harnessId`,
  `clusterId`, or any other cluster/credential detail, so cross-tenant leakage
  is limited to the caller's own already-authenticated coordinates.

### New: callback endpoints (admin + tenant read-only, batch 5.2a)

Registered request callback endpoints (full design in `docs/callbacks.md`).
Admin API (`/admin/v1/tenants/:tenantId/callback-endpoints`; admin token or
admin cookie, cookie writes require `X-CSRF-Token`):

| Method / path | Behavior |
| --- | --- |
| `POST /admin/v1/tenants/:tenantId/callback-endpoints` | Create endpoint; `201 {"endpoint":CallbackEndpoint}`. Body `{agentId?, url, enabled?, events?, timeoutMs?, secret}`. `url` must be https (≤2048 bytes, no userinfo/fragment), unique per tenant; `events` is a non-empty subset of `["request.completed","request.failed","request.waiting"]` (default all); `timeoutMs` 1000..30000 (default 10000); `secret` required 1..512 bytes. Duplicate `(tenant,url)` → `409`; unknown/cross-tenant tenant or agent → `404`. Without encryption key: `503 {"error":"secret encryption unavailable"}`. |
| `GET /admin/v1/tenants/:tenantId/callback-endpoints` | `{"endpoints":[CallbackEndpoint]}` (secrets redacted). |
| `GET /admin/v1/tenants/:tenantId/callback-endpoints/:id` | `{"endpoint":CallbackEndpoint}`; unknown/cross-tenant `404`. |
| `PATCH /admin/v1/tenants/:tenantId/callback-endpoints/:id` | Partial update of `enabled`, `events`, `timeoutMs`, `agentId`, and/or `secret` replacement; URL is immutable (supplying `url` is rejected `400`). Omit `secret` to preserve; non-empty string replaces with current key version; `secret:null`/empty rejected `400`; `200 {"endpoint":CallbackEndpoint}`. |
| `DELETE /admin/v1/tenants/:tenantId/callback-endpoints/:id` | `204`; request references are cleared (`ON DELETE SET NULL`). |
| `POST /admin/v1/tenants/:tenantId/callback-endpoints/:id/test` | Sends a signed `callback.test` event (not persisted in the outbox) with `X-Vela-Event`, `X-Vela-Delivery-Id`, `X-Vela-Endpoint-Id`, `X-Vela-Timestamp`, and `X-Vela-Signature` via the guarded https-only, dial-time IP-filtered, no-redirect/no-proxy client and `CONTROL_CALLBACK_ALLOWLIST`; `200 {"ok":bool,"statusCode"?,"error"?}` with only safe low-cardinality fields (`timeout|network|blocked|http_status|secret_unavailable|invalid_url`). |

`CallbackEndpoint` response:
`{id, tenantId, agentId?, url, enabled, events, timeoutMs, hasSecret, createdAt, updatedAt}`.
Plaintext secrets, ciphertext, and key versions are never returned or logged.
Signing secret encryption reuses the Policy Hook key ring
(`CONTROL_POLICY_SECRET_KEY[_PREVIOUS/_VERSION]`), so `/test` on an existing
endpoint with an unavailable key returns `200 {"ok":false,"error":"secret_unavailable"}`.
`CONTROL_CALLBACK_ALLOWLIST` is a comma-separated host / host:port allowlist for
internal callback destinations; metadata/NAT64/6to4-embedded forbidden
addresses are always blocked.

`request.completed` callback payloads carry the settlement-time
`producedArtifacts` snapshot in `request.producedArtifacts`, using the same
`{artifact, ref}` shape as the request object. An oversized payload drops
optional `producedArtifacts` to stay within the 48 KiB encoding bound (the
database column limit is 64 KiB); the durable snapshot remains available to
terminal SSE replay.

`request.failed` callback payloads carry `request.cancellation` when the
request settles through deadline cancellation, using the same rule as the
Request object. Retries and redrives reuse the settlement-time value.

Tenant read-only API:

```
GET /v1/callback-endpoints → {"endpoints":[CallbackEndpoint]}
```

Tenant key or tenant session only (admin credentials rejected `401`); lists
this tenant's endpoints, including disabled ones with `enabled:false`, and
never exposes secrets or ciphertext.

### New: callback deliveries and redrive (additive, batch 5.2c)

Dead-letter/delivery listing and redrive (`docs/callbacks.md` §6.3, §7).
Tenant routes require the tenant API key or tenant session (admin credentials
rejected `401`); admin routes require admin token/session. Cookie writes
require `X-CSRF-Token`.

| Method / path | Behavior |
| --- | --- |
| `GET /v1/callback-deliveries?status=&requestId=&endpointId=&event=&limit=&cursor=` | Tenant-scoped list of callback delivery records, ordered `createdAt DESC, id DESC` with §5 keyset cursor (`{"items":[CallbackDelivery],"nextCursor":string\|null}`). Optional filters: `status` ∈ `pending\|delivering\|delivered\|dead`; `event` ∈ `request.completed\|request.failed\|request.waiting`; `requestId`/`endpointId` UUID; `limit` 1..100 (default 20). Invalid/unknown filter values return `400 {"error":"invalid query"}`. Cross-tenant rows are never visible. |
| `POST /v1/callback-deliveries/:id/redrive` | Only `dead` rows can be redriven: sets `status='pending'`, `attempts=0`, `next_attempt_at=now()`, clears `lease_until`/`delivered_at`/`dead_at`/`last_error`/`last_status_code`, and keeps the same delivery id and payload. `200 {"delivery":CallbackDelivery}`. Non-dead row → `409 {"error":"callback delivery is not dead"}`; endpoint disabled → `409 {"error":"callback endpoint is disabled"}`; endpoint deleted → `409 {"error":"callback endpoint is deleted"}`; unknown/cross-tenant → `404`. Concurrent redrives have exactly one winner. Audits `callback.redrive` (`tenant_id`, `actor`, `delivery_id`, `request_id`; no payload/secret/URL). |
| `GET /admin/v1/tenants/:tenantId/callback-deliveries?...` | Admin equivalent of the tenant list (same filters/pagination/safe fields); unknown tenant `404`. |
| `POST /admin/v1/tenants/:tenantId/callback-deliveries/:id/redrive` | Admin equivalent of redrive; unknown tenant or unknown/cross-tenant delivery `404`; same `409` conditions and audit. |

`CallbackDelivery` response fields (exactly):
`{id, endpointId, requestId, event, status, attempts, lastError, lastStatusCode,
createdAt, deliveredAt, deadAt}` with nullable fields returned as `null` when
unset. Responses and audit logs never include the delivery `payload`, endpoint
URL, or signing secret.

### New: policy hooks (admin only)

Per-agent and tenant-default policy hooks. The `request.input` delivery
protocol, webhook headers/signature, request-body `permissionDelta`,
pending/callback, secret key rotation and egress semantics are described in
`docs/policy-hooks.md`.

| Method / path | Behavior |
| --- | --- |
| `POST /admin/v1/tenants/:tenantId/policy-hooks` | Create hook; `201 {"hook":PolicyHook}`. Body `{agentId?, url, enabled?, events?, timeoutMs?, toolFilter?, secret}`; `secret` is required and non-empty. `agentId` omitted/null = tenant default. |
| `GET /admin/v1/tenants/:tenantId/policy-hooks` | `{"hooks":[PolicyHook]}` (secrets redacted). |
| `GET /admin/v1/tenants/:tenantId/policy-hooks/:hookId` | `{"hook":PolicyHook}`; unknown/cross-tenant `404`. |
| `PATCH /admin/v1/tenants/:tenantId/policy-hooks/:hookId` | Partial update; omit `secret` to preserve, non-empty string replaces (encrypted with current key version); `secret:null`/empty rejected `400`; `200 {"hook":PolicyHook}`. |
| `DELETE /admin/v1/tenants/:tenantId/policy-hooks/:hookId` | `204`. |
| `POST /admin/v1/tenants/:tenantId/policy-hooks/:hookId/test` | Sends signed `event:"policy.test"` webhook via the same https-only, dial-time IP-filtered, no-redirect/no-proxy client; `200 {"ok":bool,"decision"?,"reason"?,"statusCode"?,"error"?}` with only safe low-cardinality fields. |

Until `tool.call` wait delivery is available, POST and PATCH return `400` if
the resulting hook subscribes to `tool.call` and has `enabled: true`, even when
its filter is empty or it also subscribes to `request.input`. On POST, omitting
`enabled` defaults to `true`, so creating a `tool.call` hook requires
`enabled: false`. On PATCH, omitted fields retain their current values. To
enable a staged hook, remove `tool.call` in the same update.

`PolicyHook` response: `{id, tenantId, agentId?, url, enabled, events, toolFilter, timeoutMs,
hasSecret, createdAt, updatedAt}` — plaintext secret is never returned or
logged. Validation: URL must be `https` without userinfo (≤2048; plaintext
http rejected); `events` non-empty subset of `["request.input","tool.call"]`;
`toolFilter` (optional, requires subscribing to `tool.call`) is a list of at
most 64 tool selectors, each ≤128 bytes with the S1 allow/deny syntax (name or
`mcp:<server>/<tool>` with `mcp:<server>/*` wildcard), no duplicates; omitted/
null means the selected hook matches all tools, an explicit `[]` matches none,
and dropping the `tool.call` subscription clears the stored filter;
`timeoutMs`
100..30000 (default 3000); `secret` 1..512 bytes required. There is no
Unused credential references and fail-open policies are not part of the schema.
Outbound egress rejects private/loopback/
link-local/unspecified/multicast/shared IPs at dial time after DNS resolution
unless the host is explicitly listed in `CONTROL_POLICY_ALLOWLIST`, never
follows redirects, never inherits proxy env vars, and caps responses at 64 KiB.
Secret encryption requires an independent 32-byte key in
`CONTROL_POLICY_SECRET_KEY` (optional base64/hex; when absent API starts normally,
hook creation returns 503 and existing hooks fail closed; malformed values are a
startup config error); `CONTROL_POLICY_SECRET_KEY_PREVIOUS` and
`CONTROL_POLICY_SECRET_KEY_VERSION` support rotation with stored
`secret_key_version`. Duplicate hook for the same `(tenant, agent-or-default)`
scope → `409`; unknown/cross-tenant tenant or agent → `404`. Resolution order
is agent-specific enabled hook first, then tenant default; no hook = unchanged.

### New: Agent isolation policy (admin only)

Agent registration accepts an optional `isolationPolicy`:

- `"shared"` (default): all aggregates share the Agent's single Actor.
- `"dedicated"`: each `(tenantId, agentId, aggregateId)` gets its own Actor,
  lazily provisioned on its first request.
- Any other value returns `400 {"error":"invalid isolationPolicy"}`.

For shared registration, `configSwitchOptIn: true` records config switching
opt-in for the registered binding. Omission or `false` keeps the binding on
echo. The flag is separate from the measured verify and platform version
gates. With dedicated registration, `true` returns
`400 {"error":"configSwitchOptIn requires shared isolationPolicy"}`.

The Agent object includes `isolationPolicy` (`"shared"` or `"dedicated"`) in
both admin responses and tenant `GET /v1/agents` / `GET /v1/agents/:agentId`
responses; only admins can set it. It is immutable after registration:
`PATCH /admin/v1/tenants/:tenantId/agents/:agentId` carrying `isolationPolicy`
returns `409 {"error":"isolationPolicy is immutable after registration"}`.
Switching policy requires registering a new Agent.

### New: Agent harness adapter (admin only)

Agent registration accepts an optional `harnessAdapter`, an operator-defined
harness adapter name (for example `"pi-durable"`, `"openai-agents"`, or a
custom adapter declared in the cluster profile):

- `"pi-durable"` (default when omitted): the Actor runs the durable pi harness.
- `"openai-agents"`: the Actor runs the OpenAI Agents SDK adapter.
- Any other well-formed name is accepted as a custom adapter when the Actor's
  runtime reports that same `harness` label and, for `dedicated` Agents, the
  cluster profile configures a template for it.
- Names must be DNS-1123-label-like: lowercase letters, digits, and `-`, 1–63
  characters, starting and ending with a letter or digit. Malformed names
  return `400 {"error":"invalid harnessAdapter"}`.

For `isolationPolicy: "dedicated"`, registration also requires the cluster
profile to resolve a template for the adapter via `adapterTemplates` (see
below); an adapter without a configured template returns
`400 {"error":"invalid harnessAdapter"}`. Shared Agents reuse an existing
Actor and do not require an `actorTemplate` or `adapterTemplates` entry.

Registration probes the Actor and fails closed: the `harness` label returned by
the runtime's `GET /capabilities` must equal the requested `harnessAdapter`.

- Mismatch: `409 {"error":"actor harness does not match the requested harnessAdapter"}`.
- `/capabilities` non-200, unreadable, or missing the `harness` field:
  `503 {"error":"operation unavailable"}` (retryable).

A `dedicated` Agent uses `harnessAdapter` to pick the ActorTemplate when it
lazily creates a per-aggregate Actor: the cluster profile's
`adapterTemplates[harnessAdapter]` (for example
`{"pi-durable":"runtime-v13","openai-agents":"runtime-openai-v1"}`). When the
mapping is absent, `pi-durable` falls back to the legacy `actorTemplate`; any
other adapter has no fallback. A missing template for the Agent's adapter
makes provisioning fail closed with `503` — it never falls back to another
adapter's template.

The Agent object in admin responses includes `harnessAdapter` (the adapter
name string, e.g. `"pi-durable"` or `"openai-agents"`). It is immutable after registration:
`PATCH /admin/v1/tenants/:tenantId/agents/:agentId` carrying `harnessAdapter`
returns `409 {"error":"harnessAdapter is immutable after registration"}`.
Switching adapter requires registering a new Agent against an Actor of the
other harness — history is not migrated. Like `isolationPolicy`, the field is
part of the shared Agent schema, so it also appears on tenant `GET /v1/agents`
and `GET /v1/agents/:agentId` responses; only routing/credential fields
(`clusterId`, `actorName`, `actorUid`, `harnessId`, `credentialRef`) are
admin-only.

### New: admin aggregate bindings

```
GET /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings
```

```json
{
  "aggregateBindings": [
    {
      "tenantId": "vela",
      "agentId": "<uuid>",
      "aggregateId": "default",
      "state": "active",
      "actorName": "agg-0123456789abcdef0123456789abcdef",
      "actorUid": "<uuid>",
      "bindingId": "<uuid>",
      "harnessId": "substrate-lab:vela-runtime/agg-0123...",
      "lastActivityAt": "2026-12-19T00:00:00.000Z",
      "createdAt": "2026-12-19T00:00:00.000Z",
      "updatedAt": "2026-12-19T00:00:00.000Z"
    }
  ]
}
```

- `state`: `provisioning` | `active` | `suspending` | `suspended` | `deleting` |
  `config_switching` | `emergency_stopping` | `emergency_failed` | `failed` | `retired`.
  `config_switching` temporarily fences Actor lifecycle operations while
  admission can still queue requests on the pinned binding. An active Actor's
  egress update drains in-flight dispatch claims before preparing for sleep and
  keeps the fence until the Actor resumes and passes its identity probe. An
  already suspended Actor stays suspended after its egress update.
  `emergency_stopping` fences the current generation while the worker attempts
  the stop. A due emergency stop can preempt a live lifecycle lease, including
  `config_switching`, when the aggregate has a pinned Actor UID. An existing
  emergency stop lease can be reclaimed after expiry. `emergency_failed` keeps
  the same fence after repeated delete failures until an admin retries or
  force-resets the binding.
- `actorUid`, `bindingId`, `harnessId`, `lastActivityAt`, `lastError` are
  optional and omitted when no value exists yet (e.g. while `provisioning`).
- `generation` (additive): dedicated Actor generation, starting at `1`,
  incremented by `reset`.
- Returns `404` for an unknown or cross-tenant Agent. Admin token required.

### New: admin aggregate binding actions (additive)

```
POST /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/suspend
POST /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/resume
POST /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/retire
POST /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/reset
POST /admin/v1/tenants/:tenantId/agents/:agentId/aggregate-bindings/:aggregateId/emergency-recovery
```

These actions require the admin token (`Authorization: Bearer`) or the admin
console cookie (`vela_admin_session`); cookie sessions must send
`X-CSRF-Token` (missing/wrong → `403 {"error":"invalid csrf token"}`). Tenant
sessions and tenant keys cannot call them (`401`). Success returns
`200 {"aggregateBinding": AggregateBinding}` with the latest admin view, and
unknown/cross-tenant Agent or aggregate returns `404`. `emergency-recovery`
adds an `emergencyRecovery` result object as described below.

- `suspend`: manually suspends an `active` aggregate Actor (prepare-sleep →
  `SuspendActor` → conditional `active -> suspended` update). An already
  `suspended` aggregate is idempotent `200` with no RPC. Errors:
  `409 {"error":"aggregate has in-flight requests"}` when queued/admitted
  requests exist; `409 {"error":"aggregate is not active"}` for other states;
  `409 {"error":"actor is busy"}` when the Actor refuses `prepare-sleep`;
  `409 {"error":"aggregate state changed concurrently"}` if the conditional
  update misses; `503` on ate-api/DB failure. Audited as `aggregate.suspend`
  and counted in `vela_aggregate_suspend_total{outcome}` (shared with automatic
  idle suspension, counted once per attempt).
- `resume`: resumes a `suspended` aggregate through the lease/`ResumeActor`/
  probe flow, verifying the pinned UID and Harness before it becomes `active`.
  An already `active` aggregate is idempotent `200` with no RPC. Other states
  (`failed`, `retired`, `provisioning`, `deleting`, `suspending`,
  `config_switching`, `emergency_stopping`, `emergency_failed`) return
  `409 {"error":"aggregate is not suspended"}`; actor/ate-api failures return
  `503`. Audited as `aggregate.resume` and counted in
  `vela_aggregate_resume_total{outcome}`.
- `retire`: deletes the Actor (`NotFound` tolerated), marks `retired`, keeps
  binding history; idempotent for already `retired`; `409` when in-flight or
  when the binding is `config_switching`, `emergency_stopping`, or
  `emergency_failed`.
- `reset`: deletes the old Actor, increments `generation`, derives a new actor
  name, clears live state and sets `retired` so the next request provisions a
  fresh Actor/harness; `409` when in-flight or when the binding is
  `config_switching`, `emergency_stopping`, or `emergency_failed`.
- `emergency-recovery` (additive, #191): strict JSON body
  `{"action":"retry"|"force_reset","reason":"..."}`. The trimmed reason must
  contain 1–200 Unicode code points; invalid bodies return `400`.
  - `retry` is valid only for `emergency_failed`. It resets the failure
    counters and moves the binding back to `emergency_stopping` with an
    immediately claimable lease so the worker retries `DeleteActor`. Other
    states return `409 {"error":"aggregate is not in emergency_failed state"}`.
  - `force_reset` is valid for `emergency_failed` or for `emergency_stopping`
    whose lease has expired. It does not wait for `DeleteActor` and does not
    guarantee the old Actor has stopped when it returns. Under the aggregate
    row lock, in the same transaction, it rotates `generation`, derives the
    next actor name, clears the active binding, settles outstanding requests
    on the old binding with reason `aggregate_reset`, persists the abandoned
    Actor (binding, cluster, atespace, actor name, pinned UID, and aggregate
    locators) for asynchronous cleanup, clears emergency failure metadata and
    sets `retired`. The next request provisions a fresh Actor/harness for the
    new generation and admission is no longer blocked by the emergency fence.
    A background worker claims persisted orphans with a lease, performs
    `DeleteActorWithUID` outside the database transaction, and retries with
    capped exponential backoff until the pinned UID is confirmed absent
    (`DeleteActorWithUID` success/`NotFound`, or `GetActor` reports `NotFound`
    or a different UID). A same-name replacement Actor with a new UID is
    preserved. The persisted backlog is exposed as
    `vela_emergency_orphan_actors`; force-reset success and failure are counted
    in `vela_aggregate_reset_total{outcome}`. A live `emergency_stopping` lease
    returns
    `409 {"error":"emergency stop lease is still active"}`; other states return
    `409 {"error":"aggregate is not in a recoverable emergency state"}`.
  - Success returns
    `200 {"aggregateBinding":AggregateBinding,"emergencyRecovery":{"action":"retry"|"force_reset","actorStopped":false,"orphanTracked":false|true,"affectedRequests":0,"previousGeneration":1,"generation":1}}`.
    `retry` reports `actorStopped:false` and `orphanTracked:false`; `force_reset`
    reports `actorStopped:false` and `orphanTracked:true` together with the
    settled request count and incremented generation.
  - `retry` audits as `aggregate.emergency_stop` with `action:"retry"`, the
    admin principal, reason, binding and outcome. `force_reset` audits as
    `aggregate.reset` with `forced:true`, the admin principal, reason,
    `actor_uid`, `cluster_id`, `atespace`, `actor_stopped:false`,
    `orphan_tracked:true`, previous and current actor names, generation and
    settled request count. Background orphan cleanup attempts audit as
    `aggregate.emergency_stop` with `action:"orphan_cleanup"` and the same
    locator fields.

### New: admin config revisions (additive)

Immutable Agent configuration versions with optional digest-pinned OCI skills and
subagent aliases. Full design and exact config schema: `docs/agent-config-revisions.md`.
All endpoints below require the admin token (`Authorization: Bearer`) or the admin
console cookie (`vela_admin_session`); cookie writes require `X-CSRF-Token`. Tenant
keys and tenant sessions cannot call them (`401`). Unknown/cross-tenant Agent or
revision returns `404`. Audit events are `config_revision.create`,
`config_revision.activate`, `config_revision.reject`, `config_revision.archive`
with safe identifiers only (never config payloads or credentials).

```
POST   /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions
GET    /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions
GET    /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/active
GET    /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId
GET    /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/aliases
POST   /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/activate
POST   /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/reject
POST   /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/archive
POST   /admin/v1/tenants/:tenantId/agents/:agentId/config-revisions/:revisionId/restore
```

Create request:

```json
{
  "revisionId": "rev_optional_or_generated",
  "requireApproval": false,
  "config": {
    "prompt": "...",
    "instructions": "...",
    "modelParams": {},
    "toolConfig": {},
    "approvalConfig": {},
    "metadata": {},
    "skills": [
      { "image": "registry.example/ns/skill@sha256:<64hex>", "name": "skill-name", "credentialRef": "non-secret-ref" }
    ],
    "subagents": { "analyst": "<same-tenant-agent-uuid>" }
  }
}
```

- Unknown fields in the create request, in `config` itself, or in a `config.skills[]`
  entry return `400`. `config` also rejects duplicate JSON object keys, invalid UTF-8,
  and unpaired surrogates. It is canonicalized per **RFC 8785 (JCS)** with object keys
  sorted by UTF-16 code units, ECMAScript number formatting, minimal JSON string escaping,
  and no insignificant whitespace. `digest = "sha256:" + hex(sha256(canonical UTF-8 bytes))`.
  The control plane stores the exact canonical bytes and returns them as `config`, so
  `sha256(returned config bytes) == digest` and round-trips are byte-stable (jsonb key/number
  rewriting is not relied upon). Total config ≤128 KiB. `revisionId` matches
  `[A-Za-z0-9][A-Za-z0-9._-]{0,127}` and is unique per `(tenantId, agentId)`; `active` is
  reserved and rejected (`400`); omitted ids are generated. Skill images must be
  digest-pinned `registry/repository@sha256:<64hex>`; `name` defaults to a sanitized
  repository basename and must be unique within the revision. Alias names are 1–64
  lowercase letters/digits/hyphens (start/end alphanumeric), targets must exist in the same
  tenant and cannot equal the owning Agent. Validation failures return `400`; duplicate
  `revisionId` returns `409`.
- `config.modelParams` and `config.metadata` also accept caller-defined object properties,
  which are stored and returned as part of the canonical config.
- `config.mcpServers` is optional and accepts up to eight lowercase DNS labels
  mapped to HTTPS Streamable HTTP endpoints. Set `transport` to `"http"` and use
  an `https://` URL with a lowercase DNS host and an explicit unescaped path.
  Optional `auth` accepts exactly one non-secret `credentialRef` or OBO `audience`
  of the form `provider:<id>`. `timeoutMs` (1–60000) and `maxRetries` (0 or 1)
  accept only integer literals. Extra keys, headers, URL userinfo, queries and
  fragments, and credential-shaped values are rejected with `400 {"error":"invalid mcpServers"}`.
  Omission retains legacy adapter behavior and `{}` explicitly disables MCP with a distinct digest.
- `config.toolConfig` and `config.approvalConfig` are optional JSON objects. Their canonical
  JSON, including unknown properties, is limited to 16 KiB and 8 KiB, respectively.
  Unknown properties contribute to the revision digest and are preserved in revision
  responses, including the tenant active-revision lookup. The runtime ignores them.
  On creation, the case-sensitive properties `toolConfig.allow`, `toolConfig.deny`,
  and `approvalConfig.tools`, when present, must be arrays of at most 64 unique tool names
  of 1–128 ASCII bytes each. Only `allow` and `deny` accept `mcp:<server>/*`. Invalid
  types (including `null`), invalid names, misplaced wildcards, excess entries or name
  length, duplicates, and identical selectors in both `allow` and `deny` return `400`
  with the field path. See [revision config §2.1](agent-config-revisions.md#21-工具和审批策略)
  for the name grammar and policy semantics. Previously stored revisions remain readable
  and eligible for activation under the normal lifecycle rules even if they contain
  values that would now fail creation-time validation.
- Initial status is `draft`, or `pending_approval` when `requireApproval:true`.
  `createdBy` is the admin principal (`admin-token:<hash-prefix>`, derived from
  the underlying admin credential fingerprint for both bearer and cookie
  sessions), never the raw token or session UUID. Sessions from the same admin
  token share one principal and cannot approve each other's `pending_approval`.
- `GET .../config-revisions` supports `limit` (1..100, default 20) and opaque `cursor`
  keyset pagination per §5, ordered `createdAt DESC, id DESC`; returns
  `{"revisions":[ConfigRevision], "nextCursor": null|string}`. Invalid pagination query
  parameters return `400 {"error":"invalid query"}`. Unknown/cross-tenant Agent returns
  `404`. Aliases are loaded in one batch query.
  `GET .../config-revisions/:revisionId` returns `{"revision":ConfigRevision}`;
  `GET .../aliases` returns `{"aliases":[{"alias","targetAgentId"}]}`.
- `ConfigRevision` includes `tenantId`, `agentId`, `revisionId`, `digest`, `status`
  (`draft` | `pending_approval` | `active` | `rejected` | `archived`), canonical `config`,
  `createdBy`, `createdAt`, `updatedAt`, optional `activatedAt`, `rejectedReason`,
  `rejectedAt`, `archivedAt`, `materializedAt`, `materializedSkills` (metadata
  `{name,image,digest}` only), and `aliases`. **No local cache path field or value
  appears in responses, schemas, DB metadata or logs**.
- `POST .../activate`: only `draft`/`pending_approval` are activatable; archives the
  previous `active` revision and activates this one in one transaction (at most one
  active revision per Agent). If the revision declares `skills`, they are pulled and
  validated read-only **before** the activation transaction; invalid/unsafe/digest/
  forbidden-registry/credential failures return `400`, registry/network failures return
  `503`, and the revision status and previous active revision are unchanged. Illegal
  transitions return `409`.
  - `CONTROL_CONFIG_BUNDLE_ACTIVATION_ENABLED` defaults to `false`. When enabled
    for an Agent with a measured `verify` binding on an allowed Substrate version,
    activation synchronously publishes its revision layer before committing the
    revision change. Set `CONTROL_CONFIG_BUNDLE_ACTIVATION_TIMEOUT` to override
    the `5m` budget. `CONTROL_CONFIG_BUNDLE_APPROVED_SKILLS` is a comma-separated
    list of exact digest-pinned skill images approved for redistribution. A skill
    outside the list returns `400 {"error":"invalid skill artifact"}`. A registry
    network failure or timeout returns `503 {"error":"config bundle materialization failed"}`
    and preserves the prior active revision for retry. Binding switches stay asynchronous.
    `CONTROL_CONFIG_BUNDLE_SKILL_LICENSE_ENFORCEMENT_ENABLED` defaults to `false`; when enabled, activation (including echo/activation-flag-off read-only checks) and background rebuilds authorize every skill against OCI license annotations and `CONTROL_CONFIG_BUNDLE_TRUSTED_SKILL_REPOSITORIES` (SPDX allowlist `MIT`, `Apache-2.0`, `BSD-2-Clause`, `BSD-3-Clause`; exact `CONTROL_CONFIG_BUNDLE_APPROVED_SKILLS` only when both annotations are absent).
    Rejections return `400 {"error":"invalid skill artifact"}`, registry failures `503 {"error":"config bundle materialization failed"}`; warm caches and existing ready bundle rows cannot bypass authorization.
  - Activation requires an identifiable admin principal; an indeterminate principal
    returns `403 {"error":"admin principal is unavailable"}`.
  - `pending_approval` requires an admin principal **different** from `createdBy`; the same
    principal returns `403 {"error":"pending approval requires a different admin principal"}`.
  - `draft` (created without approval) may be activated directly by any admin, including
    the creator; this is not an approval bypass because `requireApproval:true` starts in
    `pending_approval` and cannot transition back to `draft`.
- `POST .../reject`: optional body `{"reason":"..."}` (≤1024 bytes); only
  `draft`/`pending_approval`; sets status `rejected` and `rejectedReason`/`rejectedAt`.
  Any admin can reject (including the creator withdrawing their pending revision).
- `POST .../archive`: archives any non-archived revision; archiving an `active` revision
  leaves the Agent without an active revision. Illegal transitions return `409`.
  Revisions cannot be deleted (no API route; DB trigger rejects DELETE).
- `POST .../restore` accepts an empty body or `{}` and requires a lowercase UUIDv4
  `Idempotency-Key`. Invalid input returns 400. Missing or out-of-scope sources return
  404. Only previously activated, archived sources qualify (otherwise 409).
  The new revision copies canonical bytes, digest and aliases, and exposes its direct
  source as `restoredFrom`. Without a trusted policy exemption it starts in
  `pending_approval` and requires a different admin to activate it. The current active
  revision stays unchanged. Creation returns 201 and replay returns 200 with the
  current copy. Both include `{"revision":ConfigRevision}` and the admin GET path in
  `Location`. Reusing a key within one tenant and Agent for another source or admin
  returns 409. See [restore §2](revision-mcp-restore.md#2-不可变-restore-管理-api).
- `GET .../config-revisions/active` returns the active revision or `404` when none exists.
- `pending_approval` is resolved by the admin `activate`/`reject` endpoints in this batch
  only; no `request_waits` row is created (`config_revision` wait is deferred, Q18) and the
  handler remains an explicit unsupported placeholder for a later batch.
- A queued request pinned to a revision waits at most 10 minutes from request creation for
  materialization and mount (Q12). If it is confirmed not admitted, it settles as `failed` with
  `failure:{"kind":"actor_failed","reason":"config_revision_unavailable"}` and
  `lastError:"config revision unavailable"`.
- OCI registry pulls use `CONTROL_SKILL_REGISTRY_ALLOWLIST`, force HTTPS unless an explicit
  `http://` allowlist entry permits that origin (test/internal), reject private/loopback/
  link-local/unspecified/multicast IPs at connect time (DNS rebinding safe; an explicit
  allowlist exception permits private/loopback but never link-local/unspecified/multicast/
  broadcast, CGNAT, benchmark, reserved, or IPv4-mapped/NAT64/6to4 addresses embedding
  forbidden IPv4), never inherit proxy env vars, validate every redirect hop, drop
  credentials across origins, support registry v2 Bearer token challenges and private
  Basic auth, and enforce download/entry/entry-size/extracted-size limits. Token realms
  must be the same registry origin, a known realm (`auth.docker.io` for Docker Hub), or
  explicitly allowlisted; foreign realms are rejected without sending Basic credentials.
  `docker.io`/`index.docker.io` map to `registry-1.docker.io`, and Docker Hub single-segment
  repositories normalize to `library/<repo>`. Registry credential refs are configured via
  `CONTROL_SKILL_CREDENTIALS_FILE` or `CONTROL_SKILL_CREDENTIALS` with a required `host`
  (host[:port] or origin) scoping each credential to its registry host; a credentialRef
  whose host is missing or does not match the image registry is rejected. Credentials are
  never logged/returned; empty credentials are not sent, and cached materializations still
  require a valid matching credentialRef.

Tenant read-only active lookup (additive, does not change `/v1/requests`):

```
GET /v1/agents/:agentId/config-revisions/active → {"revision": ConfigRevision}
```

Requires the tenant API key or tenant session. Cross-tenant/unknown Agent or no active
revision returns `404`. The tenant view omits `materializedAt` and `materializedSkills`;
it includes `config`, `digest`, `status` and `aliases`, and never exposes local paths.

### Proposed: tenant audit events (additive, #189)

This Proposed section is outside the frozen wire contract, OpenAPI, and the
current TCK. Remove the Proposed marker once the implementation has been
verified in practice and the audit TCK passes. Before removing the marker,
record `toolAuditJournal` in Runtime Protocol v2 sections 8 and 9, list the
journal GET and ACK endpoints in section 9, and add `GET /v1/audit-events`
to the control-plane OpenAPI document.
See the recorded [D2 and D3 decisions](audit-events.md#decisions).

`GET /v1/audit-events?limit=<n>&cursor=<opaque>` uses the tenant key or tenant
session in section 1. The authenticated tenant supplies the only scope.
Missing/invalid credentials and admin credentials return `401`. Reads need
no CSRF token. The service never contacts a runtime to answer a list request.

```json
{
  "items": [{
    "id": "00000000-0000-4000-8000-000000000001",
    "event": "config_revision.activate",
    "result": "success",
    "actor": "admin",
    "attrs": {"agentId": "00000000-0000-4000-8000-000000000002", "revisionId": "rev_example"},
    "occurredAt": "2026-12-30T11:59:59Z",
    "createdAt": "2026-12-30T12:00:00Z"
  }],
  "nextCursor": null
}
```

- `200` returns only the [allowlisted projection](audit-events.md#tenant-visibility)
  of committed rows. `id` is a UUID, `occurredAt` is the RFC 3339 event time
  (or `null` when a tool's end time is unknown), and `createdAt` is the RFC
  3339 append time.
  `result` is `success`, `failure` or `denied`, and `actor` is the initiator
  category `admin`, `tenant`, `system` or `runtime`. `attrs` is an object
  with event-specific keys. An empty page contains `"items":[]`.
  `nextCursor` is `null` on the last page.
- `limit` is an integer in `1..200`, default `50`. Invalid limits return
  `400 {"error":"invalid limit"}`. Use the section 5 descending keyset and
  cursor format. This endpoint adds an anchor check beyond section 5.
  A supplied cursor must identify an online, visible row for the authenticated
  tenant. Invalid and other-tenant cursors return
  `400 {"error":"invalid cursor"}`. The same response is reserved for
  anchors that expire under a future online retention policy. The first
  release retains online rows. The client can restart from page one.
  New appends appear on a fresh first page. The first release defines
  `limit` and `cursor`. Filtering is a follow-up under [D3](audit-events.md#decisions).
- When persistence is disabled, an authenticated request returns
  `503 {"error":"audit events are disabled"}`. A failed list read returns
  `503 {"error":"audit events are unavailable"}`.

The [audit design](audit-events.md) covers collection, persistence, archival,
compatibility assertions and the recorded decisions.

## 5. Pagination

- Order: `createdAt DESC, id DESC`. `id` breaks ties so the order is total.
- Keyset, not offset: the next page uses
  `(created_at, id) < (cursor.createdAt, cursor.id)`. New rows inserted while
  paging never shift or duplicate earlier pages.
- Cursor encoding: base64url (no padding) of
  `{"createdAt":"<RFC3339Nano>","id":"<uuid>"}`. Opaque to clients.
- Required indexes (migration 004):

```sql
CREATE INDEX requests_tenant_created_idx
    ON vela.agent_requests (tenant_id, created_at DESC, id DESC);
CREATE INDEX requests_tenant_agent_created_idx
    ON vela.agent_requests (tenant_id, agent_id, created_at DESC, id DESC);
CREATE INDEX requests_tenant_agent_aggregate_created_idx
    ON vela.agent_requests (tenant_id, agent_id, aggregate_id, created_at DESC, id DESC);
```

Migration 004 adds the `aggregate_id` column and these indexes.

## 6. SSE

- `GET /v1/requests/:id/events` with `Accept: text/event-stream`.
- Authentication is either `Authorization: Bearer` (machine clients) or the
  `vela_tenant_session` cookie (browsers; GET needs no CSRF token). Browsers
  must use a fetch-based stream reader with `credentials: 'include'`;
  `EventSource` cannot send `Last-Event-ID` explicitly or custom headers.
- Two event types share the stream:
  - `event: request`, `id: <updatedAt-unixnano>-<status>`, `data: <Request JSON>`
    (same object as the detail response, without `prompt`; includes `waiting`,
    `pendingInputs`, and non-empty `rollbackNotices`; terminal frames also
    include the settlement-time `producedArtifacts` snapshot). Status/wait
    snapshots; wait open/resolved/accepted/void/`lastRejection` changes and
    appended rollback notices bump `updatedAt` and emit a new frame while the
    stream is open. The terminal `completed` / `failed` frame is authoritative
    for `answer` and `failure`.
  - `event: progress`, `data: <Progress snapshot>` (below). Live progress of the
    in-flight generation.
- `: keepalive` comment every 15 seconds.
- The stream ends when the request reaches `completed` or `failed`. Request
  state changes are pushed promptly via PostgreSQL notifications, backed by a
  low-frequency fallback poll and the 15-second heartbeat. Rollback notices
  appended after the terminal frame closes the stream remain readable from
  `GET /v1/requests/:id` detail. The server
  re-authenticates on every notification, fallback poll, and heartbeat, and
  closes the stream within a few seconds when the bearer key is revoked or the
  cookie session expires/is revoked (including its tenant API key being
  revoked).
- `Last-Event-ID` resumes: the server re-sends the current `request` state when
  it differs from the supplied ID. Progress is never replayed; a reconnecting
  client receives the current snapshot when one is available.
- `progress` frames may be absent — the request is not admitted yet, or the
  Actor stream is unavailable. Clients must not wait for them.

### Progress snapshot (`event: progress`)

Sent only while the request is admitted and not terminal. **Every frame is a
full snapshot**: replace the client's progress state, do not accumulate
deltas. `seq` increases strictly per connection; a client ignores frames with
`seq <= last`.

```json
{
  "seq": 3,
  "submissionId": 139,
  "state": "running",
  "thinking": "The user asks ...",
  "text": "gVisor 是",
  "tools": [
    {
      "callId": "call-1",
      "name": "text_length",
      "status": "running",
      "output": "partial output...",
      "droppedBytes": 0,
      "droppedLines": 0,
      "elapsedMs": 812
    }
  ],
  "updatedAt": "2026-12-19T00:00:00.000Z"
}
```

| Field | Notes |
| --- | --- |
| `seq` | integer, strictly increasing per connection |
| `submissionId` | integer; the Actor submission of this request |
| `state` | `running` — this request is the active run; `waiting` — admitted, but the conversation is busy with an earlier submission, so `thinking` / `text` are empty and `tools` is empty |
| `thinking` | reasoning text the model has produced so far; only when the model provides reasoning, may be empty, never fabricated |
| `text` | assistant text produced so far; may be empty |
| `tools` | tool calls of the current run in call order; no arguments, no nested tools, no diagnostics |
| `tools[].status` | `pending` \| `running` \| `sleeping` \| `waiting` \| `done` |
| `tools[].output` | bounded live output while running; omitted when empty |
| `tools[].droppedBytes` / `droppedLines` | present when the live output was truncated |
| `tools[].elapsedMs` | observed runtime duration, best effort; omitted when unknown |
| `updatedAt` | timestamp of this snapshot |

Progress is a consistent snapshot produced by the durable harness's throttled
partial (~1 s cadence), not a per-token stream; treat it as a series of
replacements. It is not persisted and never replayed: after the terminal
`request` frame, or after a reconnect, the authoritative result is `answer` /
`failure` — never the last progress frame.

## 7. Status semantics for the UI

| `status` | Meaning | UI |
| --- | --- | --- |
| `queued` | Persisted, not yet admitted to an Actor. `lastError` may hold "dispatch deferred; retrying the pinned Actor" — a retry notice, **not** a failure. | Pending with a retry hint. |
| `admitted` | Durably admitted to the Actor; waiting for the answer. May have `waiting: true` with `pendingInputs` while waiting for input; `status` stays `admitted`. | Running (show pending inputs when `waiting`). |
| `completed` | Answer stored. Show `answer.text`. | Success. |
| `failed` | Terminal. Show `failure.kind` / `failure.reason` and `lastError`. | Error. |

## 8. Dev auth and proxy

- Vite dev proxy: `/api` → `http://127.0.0.1:8080`, `changeOrigin: true`,
  forwarding cookies for same-origin browser requests. This keeps the browser
  same-origin, so no server CORS support is needed. The console calls
  `fetch(..., { credentials: 'include' })` for both JSON requests and the SSE
  fetch reader.
- The console stores no tenant or admin credentials in `sessionStorage` or
  `localStorage`. Login exchanges the credential once for an HttpOnly session
  cookie; a page refresh restores the session via `GET /api/auth/session`.
  CSRF tokens returned by the session endpoints stay in memory only and are
  sent as `X-CSRF-Token` on writes.
- `CONTROL_SESSION_COOKIE_SECURE=auto` (default) omits `Secure` on local plain
  HTTP, so the Vite proxy works without TLS. Production must be served over
  HTTPS (directly or via a reverse proxy) and forward
  `X-Forwarded-Proto: https`, or set `CONTROL_SESSION_COOKIE_SECURE=true`.
  Never disable `Secure` in production.
- `CONTROL_SESSION_TTL` (default `12h`) controls session lifetime;
  `POST /auth/logout` revokes server-side sessions immediately.

## 9. Not in this contract

- Dispatcher retry limits, backoff, and a dead-letter stream.
- A read-only path for `runtime.query()`.
- Audit storage and retention policy, offline verification, and the structured
  stdout audit log format. The proposed tenant audit events endpoint in
  section 4 defines only the client-visible list contract.
- Generated client types (the OpenAPI document itself is served at `GET /openapi.yaml`, section 1).
- A tenant-visible Agent/Actor health endpoint.
- Persisted or replayed live progress: the `progress` snapshots in section 6
  are transient; history is the terminal `answer` / `failure`.
