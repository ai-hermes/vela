# Getting started: building on Vela

English / [中文](getting-started.zh-CN.md)

This guide walks through using Vela end to end, from an operator preparing an
Actor to an upper-layer application submitting requests and handling
human-in-the-loop input. It is a tutorial; the normative contracts are
[`api-contract.md`](api-contract.md) (tenant/admin HTTP API) and
[`runtime-protocol-v2.md`](runtime-protocol-v2.md) (runtime wire protocol). If this
guide and a spec disagree, the spec wins.

Steps 1–4 below were run end to end on a kind + Substrate lab cluster
(control plane at migration 021, `pi-durable` runtime, AgentGateway model).
Tool-approval HITL (step 4.3) was not exercised because the lab template does
not set `VELA_APPROVAL_TOOLS`.

## 1. Roles and concepts

```mermaid
flowchart LR
  subgraph Upper[Your application = one Vela tenant]
    App[Backend] -->|tenant key| API
  end
  Ops[Platform operator] -->|admin token| API
  Ops -->|kubectl-ate| Actor
  API[Vela control plane] --> Actor[Actor running a harness adapter]
  Actor --> LLM[Model gateway]
```

| In your application | In Vela |
| --- | --- |
| Your system, or one of your customers | **tenant**, authenticated with a tenant API key |
| One AI capability (support bot, analyst, ...) | **Agent** (`agentId`), bound to an Actor |
| One end-user conversation or workflow instance | **`aggregateId`** — requests with the same value share history; different values are isolated |
| One call / one message | **request**; your `requestId` is the idempotency key |
| Approval, clarification, external event | **`pendingInputs`**, answered with `POST /v1/requests/:id/input` or `POST /v1/events` |

The runtime never calls back into the control plane or your application;
everything that needs outside input surfaces as `pendingInputs` on the request.

## 2. Step 1 — prepare an Actor (operator)

An Agent's behaviour (model, tools, system behaviour) is decided by the Actor's
runtime image and ActorTemplate environment, not by the tenant API.

| Harness adapter | Model | Tools | Use when |
| --- | --- | --- | --- |
| `pi-durable` (default) | `VELA_MODEL_PROVIDER` / `VELA_MODEL_ID` | Built-in coding tool set (bash, file tools, ...); tools named in `VELA_APPROVAL_TOOLS` require approval | General coding / execution agents |
| `openai-agents` | Template environment | Your module (`VELA_OPENAI_ADAPTER_MODULE`) | Custom TypeScript agents |
| [`langgraph`](../sdk/python/deploy/substrate/README.md) | `VELA_LLM_BASE_URL` / `VELA_LLM_MODEL` | Built-in shell, file, and artifact tools | Stock Python example on Substrate |
| Custom (e.g. LangGraph via [`sdk/python`](../sdk/python/README.md)) | Your code | Your code | Existing Python agents, maximum control |

See [`runtime/README.md`](../runtime/README.md) for the runtime environment
variables and [`runtime-adapter-openai-agents.md`](runtime-adapter-openai-agents.md) /
[`runtime-adapter-langgraph.md`](runtime-adapter-langgraph.md) for adapters. To run your own agent, see
[`custom-runtimes.md`](custom-runtimes.md).

Create an Actor from a template and configure its egress policy **before** its
first resume. The `pi-durable` example below needs PostgreSQL during wakeup and
model gateway access to run requests. The stock LangGraph template needs only
[model egress](../sdk/python/deploy/substrate/README.md#start-a-pre-provisioned-actor).

```sh
ATE="kubectl-ate --context <ctx> --token-file <token>"
$ATE create actor my-agent-1 -a vela-runtime --template runtime-vNN
$ATE create egress-policy my-agent-1 -a vela-runtime -f egress-policy.json  # see runtime/deploy/substrate/egress-policy.json
$ATE resume actor my-agent-1 -a vela-runtime
$ATE get actor my-agent-1 -a vela-runtime   # expect ACTOR_STATE_RUNNING
```

Each running Actor occupies one Substrate worker. Size the worker pool for
shared Actors plus the dedicated Actors you expect (step 3).

## 3. Step 2 — create a tenant and key (admin API)

All `/admin/v1` calls use `Authorization: Bearer <admin token>`.

```sh
curl -X POST $BASE/admin/v1/tenants -H "$ADMIN" -d '{"id":"acme"}'
# 201 {"id":"acme"}; an existing id returns 409

curl -X POST $BASE/admin/v1/tenants/acme/api-keys -H "$ADMIN" -d '{}'
# 201 {"id":"<keyId>","tenantId":"acme","key":"acp_..."}  -- plaintext shown once
```

Revoke with `DELETE /admin/v1/tenants/acme/api-keys/<keyId>`; open SSE streams
using the key are closed within seconds.

## 4. Step 3 — register an Agent (admin API)

```sh
curl -X POST $BASE/admin/v1/tenants/acme/agents -H "$ADMIN" -d '{
  "name": "support",
  "clusterId": "substrate",
  "atespace": "vela-runtime",
  "actorName": "my-agent-1",
  "credentialRef": "vela",
  "isolationPolicy": "shared",
  "harnessAdapter": "pi-durable"
}'
# 201 {"agent":{...,"id":"<agentId>"},"binding":{...}}
```

- Registration probes the Actor: it must be running and its
  `/capabilities.harness` must equal `harnessAdapter` (mismatch `409`,
  unreachable `503`).
- **An Actor can be registered only once.** Registering an Actor already bound
  to any Agent (in any tenant) returns
  `409 {"error":"registration conflicts with an existing resource"}`.
  Create one Actor per shared Agent.
- `isolationPolicy` and `harnessAdapter` are immutable; switching requires a new
  Agent. Disable with `PATCH .../agents/<agentId> {"enabled":false}`.

Choosing `isolationPolicy`:

| | `shared` (default) | `dedicated` |
| --- | --- | --- |
| Actors | One Actor for all aggregates; each `aggregateId` maps to its own conversation | One Actor per `aggregateId`, created on its first request from the profile's `adapterTemplates[harnessAdapter]` |
| Isolation | History only; workspace and process are shared | Separate workspace and process |
| Cost | One worker | One worker per active aggregate; idle ones are suspended after `CONTROL_IDLE_SUSPEND_AFTER` (default `10m`) |
| Registration | Needs a running Actor | Also probes a running Actor (bound as the Agent-level Actor), and the cluster profile must map the adapter in `adapterTemplates` |

For `dedicated`, requests run on the per-aggregate Actors, not on the probed
Agent-level Actor. In the lab run, suspending the probed Actor after
registration (to free its worker) did not affect per-aggregate provisioning.
Operators manage per-aggregate Actors
with `GET .../agents/<agentId>/aggregate-bindings` and the
`suspend` / `resume` / `retire` / `reset` actions.

Optional per-Agent features:

- **Config revisions** (`.../config-revisions`, see
  [`agent-config-revisions.md`](agent-config-revisions.md)): versioned config
  with an approval flow. Today only `subagents` aliases take effect (letting this
  Agent call other Agents); `prompt`, `instructions`, `modelParams` and
  `toolConfig` are stored and validated but not delivered to the Actor.
- **Policy hooks** ([`policy-hooks.md`](policy-hooks.md)): delegate approval
  decisions to your own HTTPS webhook. Requires `CONTROL_POLICY_SECRET_KEY` on
  the control plane; otherwise creating a hook returns `503`.

## 5. Step 4 — integrate your application (tenant API)

All `/v1` calls use `Authorization: Bearer <tenant key>`. This is the only API
an upper-layer backend needs.

### 5.1 Submit

```sh
curl -X POST $BASE/v1/agents/<agentId>/requests -H "$TENANT" -d '{
  "requestId": "msg-0001",
  "aggregateId": "user-42",
  "prompt": "Summarise yesterday's tickets"
}'
# 202 {"created":true,"request":{"id":"<uuid>","status":"queued",...}}
```

- Retrying with the same `requestId`, prompt and `aggregateId` returns `202`
  with `created:false` and the existing request; a different prompt or
  `aggregateId` returns `409`. Always send a `requestId` and retry freely.
- `aggregateId` is a DNS-1123 label (`[a-z0-9-]`, ≤63 chars). Uppercase or
  underscores return `400 {"error":"invalid aggregateId"}`; hash or encode your
  own session IDs into this form.
- For a `dedicated` Agent, the first request of an aggregate provisions its
  Actor; if provisioning is unavailable submit returns `503` and creates nothing —
  retry the same `requestId`.

### 5.2 Follow the result

Stream with SSE (preferred) or poll `GET /v1/requests/<id>`:

```sh
curl -N $BASE/v1/requests/<id>/events -H "$TENANT" -H 'Accept: text/event-stream'
```

```text
event: request      data: {...,"status":"queued"}
event: request      data: {...,"status":"admitted"}
event: progress     data: {"seq":1,"state":"running","text":"","tools":[],...}
event: request      data: {...,"status":"completed","answer":{...}}
```

- `request` frames carry the full Request object; the terminal `completed` /
  `failed` frame is authoritative. The stream then ends.
- `progress` frames are full snapshots (replace, don't accumulate) and may be
  absent.
- Reconnect with `Last-Event-ID`. Browsers must use a fetch-based reader;
  `EventSource` cannot set headers.

Read the outcome from derived fields, never from the raw `result`:

```json
{"status":"completed","answer":{"text":"PELICAN-42","provider":"agentgateway","model":"deepseek-v4.1-flash"}}
{"status":"failed","failure":{"kind":"unanswered","reason":"aborted"}}
```

`status` only takes `queued`, `admitted`, `completed`, `failed`.

### 5.3 Human in the loop

When a request has `waiting:true`, it stays `admitted` and lists
`pendingInputs[]` (each with `id`, `kind`, `name`, `arguments`, `summary`,
`deadlineAt`, ...). Answer each one:

```sh
# Tool approval
curl -X POST $BASE/v1/requests/<id>/input -H "$TENANT" -d '{
  "idempotencyKey":"approve-1","target":"<pendingInput id>","kind":"approve","payload":{}}'
# Reject:        "kind":"reject",  "payload":{"reason":"not allowed"}
# Clarification: "kind":"message", "payload":{"text":"Use the EU region"}
```

- `idempotencyKey` makes retries safe; reusing it with a different body returns
  `409`. An unknown `target` returns `404 {"error":"pending input not found"}`.
- `message` without `target` injects a message into the running submission.
- For event waits, your system calls
  `POST /v1/events {"key":"order-123","payload":{...}}`; the response
  `{"matched":N}` reports how many waits it resolved.

### 5.4 Control and history

| Need | Call |
| --- | --- |
| Cancel | `POST /v1/requests/<id>/cancel` → `202`; the request ends `failed` with `failure:{kind:"unanswered",reason:"aborted"}` |
| Tool calls made | `GET /v1/requests/<id>/tools` (name, arguments, output, duration, ...) |
| History of one conversation | `GET /v1/agents/<agentId>/requests?aggregateId=user-42` (newest first, cursor paging) |
| Agents visible to the tenant | `GET /v1/agents` |

### 5.5 Browser frontends

Browsers log in with `POST /auth/tenant/login {"apiKey":"..."}`, which sets an
`HttpOnly` cookie and returns a `csrfToken`; send `X-CSRF-Token` on writes.
The API sends no CORS headers, so serve the frontend from the same origin as the
API (for example behind the same gateway). Never ship a tenant key to a browser.

### 5.6 Request webhooks

Ask the tenant administrator to register an HTTPS callback endpoint. Pass its
exact URL as `callbackUrl` when submitting a request. The control plane sends
signed notifications for subscribed events (`request.completed`,
`request.failed`, `request.waiting`). Delivery is at least once. Verify the
signature, deduplicate by `X-Vela-Delivery-Id`, and fetch
`GET /v1/requests/<id>` for the current state. See [callback setup and
delivery](callbacks.md).

### 5.7 Tenant quotas

Call `GET /v1/quota` with tenant credentials to see the effective limits and
current usage for concurrent requests, requests per minute, and daily tokens
(UTC). A submission that exceeds a quota returns `429` with `Retry-After`.
Administrators can override individual limits per tenant. See
[tenant quotas](tenant-quotas.md).

### 5.8 Agent-produced files

On supported runtimes, an Agent can explicitly publish a file with
`publish_artifact`. The control plane imports it into configured artifact
storage. Read `producedArtifacts` on the completed request, then call
`GET /v1/artifacts/<artifactId>/download-url` with tenant credentials to get a
short-lived download URL. See [artifacts](artifacts.md) for configuration,
uploads, and retention.

## 6. Current limits to design around

1. **Agent behaviour is not configurable through the API.** Prompt, model and
   tools come from the ActorTemplate; config revisions do not reach the Actor
   yet. Plan one template per distinct Agent behaviour.
2. **No end-user layer inside a tenant.** Vela does not know your users. Your
   backend authenticates them, maps them to `aggregateId`, and enforces
   permissions. Tenant keys have no scopes.
3. **Prompts and answers are text fields.** Use the artifact API for files.
4. **Adding an Agent needs an operator.** Creating Actors and egress policies
   uses `kubectl-ate`; there is no self-service path.

## 7. Verify a deployment

A minimal smoke test: create a throwaway key, submit
`"Reply with exactly one word: ok"` to an existing Agent, wait for
`status:"completed"` with a non-empty `answer.text`, then revoke the key. For
the full flow, repeat steps 1–4 with a new Actor, two `aggregateId`s (check that
one cannot see the other's history), a cancel, and a `dedicated` Agent (check
`aggregate-bindings` shows the new Actor as `active`, then `retire` it).
Operational details are in [`operations-runbook.md`](operations-runbook.md).
