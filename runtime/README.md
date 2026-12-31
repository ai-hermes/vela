# Vela runtime: stage 1 experiment

Goal: validate the execution and recovery contract of **Harness + pg-storage
inside an Actor → external shared PostgreSQL**, and support AgentGateway calls
through pi-ai. This is a standalone experiment, not a production platform.

Pinned dependencies: pi-durable / pi-ai / chord `1.8.0`; pg-storage comes from
`ai-hermes/pi-lessons@9bd5fcaffc528a5f2651fff2738d4868612b5c8f`, which already
includes the ABA fix. The local package is built from unmodified upstream
source; see `vendor/README.md`. It does not depend on a `/tmp` checkout.

Acceptance: `npm test` (real PostgreSQL + fault injection), typecheck, and the
OCI image smoke test pass. Real-cluster notes are in `SUBSTRATE.md`.

## Local run

Requires Node 24.10+, npm, and a running Docker Compose.

When upgrading a Pi-durable runtime, rerun `npm run migrate` with the new
runtime version before starting it. In the runtime image, use
`node /app/dist/migrate.js`. The runtime cannot become ready until its
PostgreSQL schema has migration `002` (tool execution records).
Pi submission identity uses existing durable document tables and needs no
additional schema migration.

OpenAI Agents stores the optional `tenantId` and `agentId` from the first
admission in `submissions.json` under `VELA_STATE_DIR`. Tool keys use that pair
after restart and wake. Older records and requests without identity use
`VELA_TENANT_ID` and `VELA_AGENT_ID` when both are set and non-blank. The file
format is additive and needs no migration.

```bash
npm ci --ignore-scripts
npm run pg:up
npm run build
npm run migrate
VELA_API_TOKEN=local-demo-token-change-me VELA_HARNESS_ID=demo-agent \
  VELA_TENANT_ID=demo VELA_AGENT_ID=demo-agent npm start
```

In another terminal:

```bash
curl -s http://127.0.0.1:8787/submissions \
  -H 'Authorization: Bearer local-demo-token-change-me' \
  -H 'Content-Type: application/json' \
  -d '{"requestId":"demo-1","prompt":"你好🙂"}'

# Replace <id> with the submissionId from the response
curl -s http://127.0.0.1:8787/submissions/<id> \
  -H 'Authorization: Bearer local-demo-token-change-me'
```

The deterministic model calls the test-only `echo` tool; the result should be
`length=3`. No model credentials or cost are required.

## Tools and workspace

The runtime always installs the full pi-durable tool set for real models — there is no
`VELA_PI_TOOLS`-style switch:

- `read`, `write`, `edit`, `bash`: rebuilt from the pi-durable factories (rather than
  `createCodingTools`) with images prepared by `createNodePiImages({ worker: true })` so `read`
  can downscale and re-encode image files. If the image processor cannot initialize, a warning
  is logged and the tools are installed without it (images pass through untouched); the runtime
  still opens.
- `tool_search` (`createToolSearchExtension`), installed for deferred / future MCP-style tools.
- `codemode` (`createCodemodeExtension`), running model-written JavaScript in a QuickJS sandbox
  with a hard budget of 60 s and 256 MiB per script so a runaway script cannot pin the Actor.

`powershell` is deliberately not installed (Linux Actors have no `pwsh`). A generic MCP bridge
is available via `VELA_MCP_SERVERS`; see `### MCP bridge` below.

Every harness — including the deterministic provider — gets an execution environment from
`Harness.open({ env })`. Each conversation gets its own working directory:

```text
$VELA_WORKSPACE_ROOT (default $HOME/workspace)
└── <conversationId>/      # created recursively on first use; one NodeExecutionEnv per id
```

`VELA_WORKSPACE_ROOT` is not a switch: it exists so a Substrate Actor template can point the
root at a durable volume and keep conversation workspaces across suspend/resume. The shell is
`$SHELL` (default `/bin/bash`). The per-conversation environments are cached by
`conversationId`, and their child processes are killed on runtime dispose, best-effort.

### Tool hardening (env, paths, timeouts)

Both adapters apply the same three protections; the source of truth is
`runtime/src/safe-env.ts`, `runtime/src/workspace-boundary.ts`, and `runtime/src/bash-limits.ts`:

- **Shell environment allow-list.** A shell never inherits the host `process.env`. Only a small
  benign set (`PATH`, `HOME`, `LANG`, `TZ`, `TERM`, `USER`, `SHELL`, `TMPDIR`, `NODE_ENV`, ...)
  is passed, so an agent cannot read `VELA_API_TOKEN`, `VELA_LLM_API_KEY`, `VELA_DATABASE_URL`,
  `VELA_PG_CA_PEM`, or any other deployment secret with `env` / `printenv`. Non-secret values
  can be added explicitly (for example `VELA_WORKSPACE_ROOT`) instead of passing the whole
  environment. For `pi-durable`, the `bash` tool's `prepare` hook also forces
  `inheritEnv: false`, because `NodeExecutionEnv` merges `process.env` whenever inheritance is
  left on.
- **Workspace paths.** `read`/`write`/`edit` resolve the requested path (following symlinks,
  including dangling ones) and reject anything outside `<VELA_WORKSPACE_ROOT>/<conversationId>`.
  The guard then passes that checked, normalized absolute path (not the model's raw relative/`@`
  input) to the underlying tool, so the validated path and the executed path are the same.
  `bash` is *not* sandboxed: it still runs a shell that can read absolute host paths. The
  environment allow-list and the workspace boundary remove the trivial leaks; they are not a
  container. Treat Actor isolation as the real boundary.
- **Bash timeout.** A `bash` call always has a timeout: `VELA_*`-free default 120 s (600 s
  maximum when the model asks for more). On timeout the whole process group is killed and an
  error result is returned, so a hung command cannot pin the run or block `prepare-sleep`.

### Deterministic (test/demo) tools

When no real model is configured, `selectedModel()` resolves to `vela/deterministic` and the
runtime installs a separate, minimal registry whose only tool is `echo`: a pure, replay-safe
helper that returns `length=<code points>`. It drives the deterministic tool/progress tests. It
is never part of the production registry, and the production coding tools are never installed
for the deterministic model. The old `text_length` tool has been removed entirely.

### MCP bridge (pi-durable, batch 5.4b)

`VELA_MCP_SERVERS` is a JSON array of `{"name","url"}` objects that wires external
Streamable HTTP MCP servers into the pi-durable tool registry (design:
`docs/reference-samples.md` §3–§4). When unset or empty the runtime behaves exactly as before
(no new capabilities; MCP tools are ordinary tools in `ToolCallRecord`).

- Configuration is parsed and strictly validated at adapter construction (no network):
  `https` URLs only, DNS-1123 `name` labels, ≤8 servers, unique names, no embedded URL
  credentials. An invalid value fails startup cleanly. `VELA_MCP_TIMEOUT_MS` (optional) sets the
  per-call timeout; defaults to 5000 ms and is capped at 60000 ms.
- On `ready()` the registry loads each server's tools once (`tools/list`, cached) and exposes
  them as `mcp_<server>_<tool>` — names are lowercased/normalized, and unsafe or colliding names
  fail startup. Tool names are capped at 64 characters (the OpenAI/Anthropic tool-name limit): a
  longer name fails startup with a clear error rather than being silently skipped, because a
  silently dropped tool would reject the whole model request at provider validation.
- Each client performs the MCP lifecycle handshake before its first `tools/list`: `initialize`
  (offering protocol version `2025-06-18`) followed by `notifications/initialized`, capturing the
  `Mcp-Session-Id` response header. Subsequent requests send that session id and the negotiated
  `MCP-Protocol-Version`. A session that expired (HTTP 404) is re-initialized **once** and the
  operation retried once — never a loop. Session ids are never logged.
- Each `tools/call` sends `Authorization: Bearer vela-placeholder` (the egress gateway replaces
  it with the gateway-signed Actor JWT) plus `X-Vela-Aggregate` resolved from the runtime's
  durable conversation → aggregate mapping — never from model-supplied arguments. If that mapping
  is missing the tool fails closed with a tool error instead of silently reading/writing the
  shared `default` aggregate.
- Responses are bounded (≤256 KiB, fail closed) and synchronous with a bounded timeout; a declared
  `Content-Length` over the budget is rejected before any bytes are read, and a chunked stream is
  consumed chunk-by-chunk and cancelled the moment it exceeds the budget. Failures become tool
  error results (no automatic retry, no hang on `prepare-sleep`).
- Loaded MCP tools are wrapped by `tool-audit` (so they appear in retained tool history) and can
  be gated by `VELA_APPROVAL_TOOLS` like any other tool. No new `features.*` capability is
  declared.

**Startup dependency.** Loading MCP tools happens inside the runtime's ready-time dependency
build, so a `tools/list` failure (timeout, non-2xx, invalid JSON-RPC, oversized response, or a
>64-character tool name) fails `/readyz` and runtime start even for requests that never use MCP.
This is deliberate: a configured-but-broken MCP server must not silently answer without its
promised tools. A failed dependency build is not cached, so the next `open()`/`wake()` retries
`tools/list` from scratch — fix the MCP server config/endpoint and the next start recovers
without extra state. MCP errors surface as tool error results (`mcp_error`), never as partial
model output.

## Harness adapters (Runtime Protocol v1)

`server.ts` is a **generic HTTP envelope**: it owns authentication, routing, request validation,
JSON/SSE encoding, Substrate Actor activation and error mapping, and it never imports a
harness-specific type. The harness behind those routes is selected at process start by
`VELA_HARNESS_ADAPTER` (default `pi-durable`):

| Value | Implementation | Location |
| --- | --- | --- |
| `pi-durable` (default) | wraps the existing `AgentRuntime` | `src/adapters/pi-durable/adapter.ts` |
| `openai-agents` | `createOpenAIHarnessAdapter(options)`, dynamically loaded | `src/adapters/openai-agents/index.js` (provided separately) |

Both implement the frozen `HarnessAdapter` interface in `src/harness/adapter.ts` and report their
own `capabilities`. Selecting an unknown value fails at startup. `openai-agents` is loaded with a
dynamic `import()` so the module is **not** a compile-time dependency: if it is absent or does not
export the factory, startup fails with a clear error instead of a build failure.

`openai-agents` defaults to a single agent using the tenant-configured instructions and does not
declare `handoff`/`agentIdentity` (decision M). Setting `VELA_HANDOFF_DEMO=1` (or
`handoffDemo: true`) explicitly enables the fixed demo topology `vela → research → reviewer` and
declares `handoff:"live+history"` / `agentIdentity:"live+history"`: SDK handoff call/output items
become `kind:"handoff"` tool records chained by `parentCallId` with target `agent` identity
(`instructionsSummary` ≤512 chars, never full instructions); subsequent non-nested model tools keep
v1 `parentCallId:null` and carry the producing `agent` only. `pi-durable` currently has a single
agent with no framework handoff tool or sub-conversation orchestration, so it does not declare
`handoff`/`agentIdentity` (absent/false; TCK group 7 verifies the honest absence and skips).

### The adapter seam (`src/harness/adapter.ts`)

The envelope calls only these methods; harness-neutral shapes come from `src/protocol.ts`:

```ts
interface HarnessAdapter {
  readonly harnessId: string;
  capabilities(): ProtocolCapabilities;      // static; must not open the harness
  open(): Promise<AdapterHealth>;
  close(): Promise<void>;
  health(): AdapterHealth;
  ready(): Promise<void>;                     // /readyz semantics (env/model validation)
  submit(input): Promise<AdapterSubmission>; // durable admission; `202`
  status(submissionId): Promise<AdapterSubmission | undefined>;
  progress(submissionId, signal, emit): Promise<void>; // envelope encodes SSE
  toolCalls(submissionId, { limit, cursor }): Promise<ToolCallPage>;
  prepareSleep(): Promise<void>;              // AdapterBusyError -> 409
  wake(): Promise<void>;
}
```

Errors are centralized in the same file and mapped by the envelope: `AdapterBusyError` → `409`,
`AdapterNotFoundError` → `404`, `AdapterUnsupportedError` → `501`, and any other error → `503` with
the existing safe-retry body. `answer` is opaque — the shape is adapter-defined and the envelope
only passes it through; a pi-durable adapter also carries the durable `answerEntry` and record
fields unchanged.

### Choosing an adapter in a Substrate Actor template

The adapter is part of the harness, not a per-request setting. Put the selection in the Actor
template environment (see `deploy/substrate/actor-template.json`):

```json
{ "name": "VELA_HARNESS_ADAPTER", "value": "pi-durable" }
```

`harnessId` remains the stable `VELA_HARNESS_PREFIX:atespace/actorName` identity. **Switching
adapter means a new Actor / new harness generation**; history and submissions are not migrated
between adapters, and an adapter must not be switched inside a live Actor. The adapter is
constructed (but not opened) at startup, so `/capabilities` is served statically and a Substrate
`sleeping`/`dormant` Actor is not woken just to answer it.

### Writing a future adapter

1. Implement `HarnessAdapter` and export a side-effect-free factory:

   ```ts
   createOpenAIHarnessAdapter({ harnessId, connection?, workspaceRoot?, env? }): HarnessAdapter | Promise<HarnessAdapter>
   ```

   from `runtime/src/adapters/<name>/index.ts` (the envelope passes `workspaceRoot()` and,
   optionally, a shared `pg` `PoolConfig`). Construction must not require credentials, network or
   a database connection; those belong in `ready()`/`open()`.
2. Report a distinct `capabilities().harness` and only claim features the adapter actually
   supports (`cancel`, `suspend`, `durableResume`, …); unknown/absent features must be honest
   (`false`/`"none"`), because the control plane keys its UI off them.
3. Map harness errors onto `AdapterBusyError`/`AdapterNotFoundError`/`AdapterUnsupportedError` and
   emit the neutral `ToolCallRecord`/progress snapshot shapes from `protocol.ts`.
4. Add a contract test that drives the envelope (`dist/server.js`) with `VELA_HARNESS_ADAPTER` set,
   exactly like `test/tool-history.test.ts` does for pi-durable.

`docs/runtime-protocol.md` (v1, frozen) is the written contract; `docs/runtime-adapter-openai-agents.md`
records the OpenAI Agents research. Tests may point the dynamic import at a throwaway path with
`VELA_OPENAI_ADAPTER_MODULE` (or pass an `importModule` seam to `createAdapterFromEnv`) to assert a
clear startup error when the module is missing.

## AgentGateway models

pi-ai registers all 19 AgentGateway models from the uploaded config, using the
`openai-completions` protocol and a fixed server URL:

```text
https://agentgateway-aii.datarangers-onpremise.volces.com/v1
```

The key is never written to code, images, or the model catalog; it is read
only from the `AGENTGATEWAY_API_KEY` environment variable. Example startup:

```bash
export AGENTGATEWAY_API_KEY='<your key>'
export VELA_MODEL_PROVIDER=agentgateway
export VELA_MODEL_ID=gpt-6-astra
VELA_API_TOKEN=local-demo-token-change-me VELA_HARNESS_ID=demo-agent \
  VELA_TENANT_ID=demo VELA_AGENT_ID=demo-agent npm start
```

When `VELA_MODEL_ID` is omitted, AgentGateway defaults to `gpt-6-astra`.
Available models:

```text
deepseek-v4-flash       deepseek-v4-pro          deepseek-v4.1-flash
doubao-seed-2.0-mini    doubao-seed-2.1-lite     doubao-seed-2.1-pro
doubao-seed-evolving    glm-5.2                  glm-5.3-flash
glm-5.3                 glm-5.4                  kimi-k3.1-pro
kimi-k3                 minimax-m4               claude-fable-5.1
claude-opus-5.5         claude-sonnet-5.5        gpt-6-astra
gpt-6.1-sol
```

When `VELA_MODEL_PROVIDER` / `VELA_MODEL_ID` are unset, new and existing
deterministic conversations keep using `vela/deterministic`, so local failure
tests never accidentally call real models. A conversation already persisted
as AgentGateway keeps that selection after restart and still requires the key.
Explicit model selection validates the model name and key, and updates the
existing root conversation's model configuration to the selected model;
Harness history, submissions, and PG state are neither migrated nor cleared.
Before switching an existing Actor, call `/prepare-sleep` first, then update
the Secret/template and suspend/resume, so in-flight requests never cross
models.

## OpenAI-compatible providers

Any endpoint that speaks the OpenAI API is configured with environment
variables only — no code change and no model catalog. Setting a base URL
selects it:

```bash
export VELA_LLM_BASE_URL='https://llm.example.com/v1'
export VELA_LLM_API_KEY='<your key>'
export VELA_LLM_MODEL='qwen-max'
VELA_API_TOKEN=local-demo-token-change-me VELA_HARNESS_ID=demo-agent \
  VELA_TENANT_ID=demo VELA_AGENT_ID=demo-agent npm start
```

| Variable | Required | Default | Notes |
| --- | --- | --- | --- |
| `VELA_LLM_BASE_URL` | yes | — | absolute `http(s)` URL; setting it selects this provider |
| `VELA_LLM_MODEL` | yes | — | model ID sent to the endpoint |
| `VELA_LLM_API_KEY` | yes | — | read only from the environment |
| `VELA_LLM_PROVIDER` | no | `openai-compatible` | provider ID; must not be `vela` or `agentgateway` |
| `VELA_LLM_API` | no | `openai-completions` | or `openai-responses` |
| `VELA_LLM_CONTEXT_WINDOW` | no | `128000` | positive integer; pi-durable uses it for compaction decisions |
| `VELA_LLM_MAX_TOKENS` | no | `8192` | positive integer |

Behaviour:

- `VELA_LLM_BASE_URL` cannot be combined with `VELA_MODEL_PROVIDER` /
  `VELA_MODEL_ID`. An incomplete or contradictory configuration fails at
  startup, not at the first model call.
- The model is registered as text-only and non-reasoning, and `compat` is
  auto-detected from the base URL. The endpoint's real limits are unknown, so
  override `VELA_LLM_CONTEXT_WINDOW` / `VELA_LLM_MAX_TOKENS` when the defaults
  are wrong — an overestimate turns into provider-side request errors.
- A key is always required; a keyless local endpoint still needs a non-empty
  `VELA_LLM_API_KEY`.
- Like the AgentGateway selection, this updates the existing root
  conversation's model configuration and leaves history and submissions
  untouched. Call `/prepare-sleep` before switching a live Actor.
- A conversation persisted with an OpenAI-compatible model keeps that selection
  after restart and still requires `VELA_LLM_BASE_URL`, `VELA_LLM_PROVIDER` and
  `VELA_LLM_API_KEY`. Removing them fails the Actor loudly instead of silently
  answering with a different model.
- The Actor needs per-Actor egress to the endpoint host (TCP 443 for HTTPS) in
  addition to PostgreSQL.

```bash
npm test
npm run typecheck
npm run pg:stop
```

`pg:stop` keeps the experiment database volume. Tests only connect to the
fixed local port `55439` and database `vela`; they never read an ambient
`DATABASE_URL` or `VELA_DATABASE_URL`. Each run creates an isolated random
`vela_test_*` schema and drops only that schema afterwards. Do not let other
databases occupy this experiment endpoint.

## API contract

All endpoints require a Bearer token and listen only on IPv4 loopback by
default. One process serves exactly one stable `VELA_HARNESS_ID`; clients
cannot select another Harness through the request.

| Endpoint | Semantics |
| --- | --- |
| `POST /submissions` | `{requestId,prompt,aggregateId?}`; durably accepted, returns `202` and `submissionId` without waiting for completion |
| `POST /submissions/:id/input` | v2 pending/message input (requires `VELA_DURABLE_PENDING` enabled): resolves `pendingInputs[]` or injects a message; returns `202 {submissionId,inputId,accepted:true}` plus optional `createdSubmissionId` when a message gets its own trackable submission |
| `GET /submissions/:id` | Returns durable submission state; includes `answerEntry` once done |
| `GET /submissions/:id/stream` | Internal SSE endpoint for control-plane forwarding; emits full live progress snapshots (see below) |
| `GET /health` | `200` when ready, `503` otherwise; includes the current epoch |
| `POST /prepare-sleep` | Closes admission, closes Harness/storage/pool; returns `409` if work is running or a future wake point exists |
| `POST /wake` | Creates a new pool, reacquires the lease, reopens the Harness from PG, and calls resume; idempotent when already ready |

The stable `harness_id` is separate from the per-open owner UUID and fencing
generation. Multiple processes may share one PG schema, but a Harness allows
only one live writer. HTTP admission and lifecycle operations for the same
Harness are serialized; running work does not hold the HTTP queue lock.
Follow-up inputs use the Harness `followUp` queue.

`requestId` is scoped to the conversation that admits the request; duplicate
requests in that conversation return the original submission. This stage keeps
upstream first-write-wins behavior: the same ID with a different prompt does
not create a new task and does not yet return a payload-conflict `409`. Clients
must retry only identical input; integrating with the BFF requires adding
payload digest validation to the durable idempotency contract.

`aggregateId` is an optional DNS-1123 label (1–63 chars,
`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`). Omitted defaults to `"default"`.
Invalid values (including an explicit empty string) return
`400 {"error":"invalid aggregateId"}` before admission.

- `"default"` uses the Harness root conversation (`ROOT_CONVERSATION_ID`), so
existing durable root history and existing clients keep working unchanged.
- Every other `aggregateId` maps to one dedicated conversation inside the same
Harness. Requests with the same `aggregateId` are serialized through that
conversation and share its history; different values get separate
conversations and model contexts.
- The `(harnessId, aggregateId) → conversationId` mapping is stored durably in
the Harness's session document family (`vela.aggregate-conversation`), which
is partitioned by `harness_id` in PostgreSQL. A reverse `conversationId →
aggregateId` mapping (`vela.conversation-aggregate`) is written in the same
commit and backfilled on submit for pre-existing conversations, so the MCP
bridge's `X-Vela-Aggregate` header stays correct across Actor wake / process
restart. Both mappings survive Actor restarts and suspend/resume, and the
forward mapping is created atomically with the conversation in one commit;
admission is serialized so concurrent requests cannot create two conversations
for one aggregate.
- A new aggregate conversation selects the same model as the root conversation
(`selectedModel()`), and an explicit operator selection also configures an
existing aggregate conversation when its persisted model differs.

### Live progress stream (internal)

`GET /submissions/:id/stream` is an internal endpoint consumed by the
control-plane, which re-publishes it to the console. It uses the same Bearer
auth as the other endpoints and returns `404 {"error":"Unknown submission"}`
for an unknown ID. The response is `200 text/event-stream` with
`Cache-Control: no-cache` and `Connection: keep-alive`; it sends
`event: progress` frames (no `id:`) whose `data` is one full Progress snapshot
JSON matching contract §6 (`seq`, `submissionId`, `state`, `thinking`, `text`,
`tools`, `updatedAt`). Every frame replaces the previous progress state; it is
not a delta, and `seq` starts at 1 per connection and increases strictly.

The first frame is sent immediately on connect, then one full snapshot per
change of the conversation's `pi.live` document (the durable harness's
throttled partial, roughly 1 s cadence, not per token). `state` is `running`
while `pi.live.run.inputs` contains this submission and `waiting` otherwise;
waiting snapshots always have empty `thinking`/`text` and an empty `tools`
array. `thinking` and `text` concatenate the matching content items of
`generation.message`; `tools` lists only model-issued `pi.live.tools` calls in
call order with `callId`, `name`, `status`, optional live `output` /
`droppedBytes` / `droppedLines`, and a best-effort per-connection `elapsedMs`
from first observation to now or completion. `nestedTools`, arguments,
`details`, `diagnostics`, `taskId`, and other internal fields are never
exposed. When the submission settles (`done` or `unanswered`), a final
snapshot is sent and the stream closes; a client disconnect stops the document
watch and timers. Streaming connections do not hold the runtime's admission
lock.

`202` means durable admission only — not tool completion, and certainly not
exactly-once external side effects. If a Dispatcher ACKs on this response,
there must also be an external Actor recovery/wakeup mechanism; never ACK and
then rely only on Actor memory that may be killed.

## Failure tests

`test/runtime.test.ts` uses real PG and isolated Node child processes and
covers:

- Rejecting unauthenticated and missing-requestId requests.
- Concurrent retries returning the same submission; two Harnesses sharing PG
  keep separate histories.
- Normal sleep preparation, writes rejected after sleep refusal, reopened
  epoch increment, history queries, and continued conversation.
- `SIGKILL` during a model call; the new process automatically recovers once
  PG expires the lease, without resubmitting input.
- `SIGKILL` during a replay-safe tool call; after reopen, the tool reruns and
  completes the original submission.
- Normal `SIGTERM` during a tool call; the lease is released immediately and
  the successor recovers current and queued input.
- `SIGSTOP` freezes the old process; after lease expiry a new process takes
  over, then `SIGCONT`; old-process writes must fail and its exit must not
  affect the new owner.
- Exclusive write lock per Harness; ABA `1 → 2 → 3`; stale commits are
  rejected and stale closes do not affect the new owner.
- When fault injection deletes the lease row and resets the token, the owner
  UUID still blocks stale writes.

Test tools are pure computation with no real external side effects; the deterministic `echo`
tool is the only test tool. Do not mark payment, messaging, shell, or arbitrary HTTP tools as
`replay: "safe"` based on this. The production `bash`/`write`/`edit`/`codemode` tools do have
real side effects and must be validated against a real model before they are trusted.

## Configuration and security boundaries

- `VELA_DATABASE_URL`: only the runtime/migrate command may override it;
  defaults to the local experiment PG; `DATABASE_URL` is ignored.
- `VELA_SCHEMA`: defaults to `vela`; migrations run separately and the runtime
  always uses `autoMigrate:false`.
- `VELA_HARNESS_ID`: required explicitly; must not change randomly across
  restarts.
- `VELA_TENANT_ID` / `VELA_AGENT_ID`: set these to the binding's tenant ID
  and Agent UUID for the compatibility fallback. Pi uses the identity saved
  at first admission when a submission supplies one. If either variable is
  missing or blank, startup emits `tool_idempotency_disabled` and submissions
  that rely on the fallback run without idempotency keys.
- `VELA_API_TOKEN`: at least 16 characters; this is an experiment API gate,
  not a tenant auth system.
- `VELA_HOST` / `VELA_PORT`: default `127.0.0.1:8787`; the image listens on
  `0.0.0.0`.
- `VELA_LEASE_MS`: default 30000; tests shorten it to 2000; do not copy that
  value into production as-is.
- `VELA_TEST_HOLD=model|tool`: fault-injection switch; never set it in normal
  environments.
- `VELA_WORKSPACE_ROOT`: root that holds one `<conversationId>` workspace directory per
  conversation; default `$HOME/workspace`. Not a feature switch — set it to a durable volume
  path so workspaces survive suspend/resume.
- `VELA_STATE_DIR`: root for the OpenAI Agents adapter's durable metadata (session history,
  submissions, retained tool records, `RunState` checkpoints), kept **outside** the agent
  workspace on purpose; default `$HOME/.vela-state`. Point it at a durable volume so state
  survives suspend/resume.
- `VELA_DURABLE_PENDING`: unified durable-pending switch shared by `pi-durable` and
  `openai-agents`; default **off** until the control-plane wait orchestration (4.3/4.4b–d) is
  ready. Explicitly enable with `1`/`true`/`yes`/`on`: park tools (`call_agent`,
  `wait_for_event`) and the approval gate are active, `/input` resolves pending inputs, and
  §7.2 artifact refs are validated/passed through (strict `/input kind:"result"` validation with
  refs rendered to the model; `call_agent` artifacts validated permissively with extra item fields
  dropped and refs shown in pending arguments). `pi-durable` `/capabilities` declares
  `approvals:"live+decisions"`, `subagentCalls:true`, `eventWaits:true`,
  `inputInjection:"steer+followUp"`; `openai-agents` declares the same pending fields
  (`approvals`, `subagentCalls`, `eventWaits`) but **omits `inputInjection`** because message
  injection is not supported (its `/input` answers `400` for `kind:"message"` while the switch is
  on). Artifact refs passed through `/input`/`call_agent` are validated but never aggregated into
  `GET` (model free text is never parsed as refs). `publish_artifact` is available independently of
  this switch and only its explicitly published files appear in `GET artifacts[]`.
  Off/default (`0`/`false`/`no`/`off`, empty/unset): `call_agent` / `wait_for_event` are not
  registered, tools listed in `VELA_APPROVAL_TOOLS` fail closed with an `approval_required` error
  result, `/input` is not exposed (`501`), and `/capabilities` omits those pending fields (keeping
  `cancel:"cooperative"`, `suspend:true`, `durableResume:true`, `runUsage:"final"`,
  `configRevision:"echo"`). Unrecognized values (for example a typo) fail startup instead of
  silently enabling or disabling pending behaviour.
- `VELA_ARTIFACT_DIR`: root of the runtime-private artifact store used by the `pi-durable` and
  `openai-agents` `publish_artifact` tools (D3a/D3b). Defaults to `.vela-artifacts` beside the
  workspace root. That sibling is on the same volume only when the workspace root is a subdirectory
  of the persistent volume. If the persistent volume is mounted at the workspace root itself, the
  default is outside that volume and may be lost on Actor sleep; set `VELA_ARTIFACT_DIR` to a
  durable directory on the same volume, outside the workspace root. The directory must be outside
  the workspace root and must not contain it; point it at a durable volume in production. Published
  metadata stays durable after byte cleanup; `GET` keeps its refs while content answers `404` once
  the local file is gone. `ArtifactStore.removeSubmission(submissionId)` remains the full
  submission-record deletion seam. The control-plane artifact TTL applies only to imported copies.
- `VELA_ARTIFACT_RETENTION_DAYS`: non-negative integer days before the runtime automatically removes
  locally published artifact files of terminal submissions (default `7`; `0` disables). Each
  built-in adapter sweeps at startup and hourly, preserves checkpoints/submission/tool history and
  artifact metadata, and never calls the control plane. `pi-durable` has no persisted terminal
  timestamp, so it durably records the first confirmed terminal observation and may clean later
  than seven days for pre-existing or never-polled artifacts.
- `VELA_ARTIFACT_MAX_BYTES` / `VELA_ARTIFACT_MAX_TOTAL_BYTES`: per-file (default 64 MiB) and
  per-submission (default 256 MiB) caps for published artifacts. A publish over either limit
  returns a tool error and never interrupts the run. The Python LangGraph server uses the same
  retention and limit variables with the same rules.
- `VELA_APPROVAL_TOOLS`: comma-separated tool names (trimmed; empty/unset = none) that require
  approval. With `VELA_DURABLE_PENDING` enabled they park at the approval gate until `/input`
  approve/reject/error; with it off/default they fail closed and never execute.
- `POST /submissions/:id/input` (`kind:"message"`, `pi-durable` with `VELA_DURABLE_PENDING`
  enabled): without `target`, the message is admitted into the submission's conversation with
  pi-durable `whenBusy` semantics — `mode:"steer"` maps to `whenBusy:"steer"`, `mode:"followUp"`
  (the default when `mode` is omitted, and normalized before receipt digest computation so omitted
  and explicit `"followUp"` are the same request) maps to `whenBusy:"followUp"`, and
  `mode:"reject"` maps to `whenBusy:"reject"` (returns `409` while busy, never queues). When the
  conversation is idle (a non-terminal submission with no live run, e.g. a queued follow-up left
  after cancelling the active run) all three modes start a new run per `Conversation.submit` rules.
  Messages targeting a terminal (`done`/`unanswered`) submission return `409` and create no
  run/submission (existing receipt replays still return the original `202`). When the message
  produces its own trackable pi-durable submission (busy `followUp`, idle new run), the 202 body
  includes additive `createdSubmissionId`; busy `steer` merges into the active run and omits it.
  Callers can use `GET /submissions/:createdSubmissionId` for progress/answer/usage and cancel it.
  With `target`, the input must name a `clarification` pending of that submission: unknown targets
  `404`, non-clarification pending `400`, already-resolved clarification `409`. A message without
  `target` never implicitly resolves a pending input. Receipts are keyed by
  `(submissionId, idempotencyKey)` and keep the same `inputId` and `createdSubmissionId` across
  replay/restart; message receipts use `pendingId:null` and do not collide with pending-resolution
  receipts. Built-in tools currently generate only `tool_approval`, `subagent_call` and `event`
  pendings, so the clarification-resolution path is implemented and validated by kind/target
  checks but cannot be produced black-box with built-in tools.
- `VELA_HARNESS_ADAPTER`: selects the harness adapter; `pi-durable` (default) or
  `openai-agents`. Unknown values fail at startup. See "Harness adapters".
- `VELA_OPENAI_ADAPTER_MODULE`: optional override of the dynamic module specifier used when
  `VELA_HARNESS_ADAPTER=openai-agents` (default `../adapters/openai-agents/index.js` relative to
  the compiled envelope). Intended for tests and out-of-tree module locations.
- `VELA_MODEL_PROVIDER`: defaults to `vela`; set `agentgateway` for real
  models. Rejected when `VELA_LLM_BASE_URL` is set.
- `VELA_MODEL_ID`: AgentGateway defaults to `gpt-6-astra`; must be a
  registered model ID.
- `AGENTGATEWAY_API_KEY`: required only when selecting AgentGateway; read only
  from the environment.
- `VELA_LLM_BASE_URL` / `VELA_LLM_MODEL` / `VELA_LLM_API_KEY`: select one
  OpenAI-compatible endpoint instead; see the section above.
- `VELA_LLM_PROVIDER` / `VELA_LLM_API` / `VELA_LLM_CONTEXT_WINDOW` /
  `VELA_LLM_MAX_TOKENS`: optional overrides for that endpoint.
- `VELA_PG_DIRECT_TLS=1` + `VELA_PG_CA_FILE` or `VELA_PG_CA_PEM`: passes
  `sslnegotiation: "direct"` to pg and requires server certificate
  verification; exactly one CA source must be set (`VELA_PG_CA_FILE` reads the
  PEM from a file, `VELA_PG_CA_PEM` takes PEM text from the environment and
  accepts literal `\n` escapes for single-line values). SSL parameters mixed
  into the URL are rejected. This path has been verified in a real Substrate
  Actor; the current gateway policy supports only wildcard hostname + exact
  port, while the PG client still verifies the exact hostname.

The local PG user is for experiments and has migration privileges. Production
must separate migration and runtime roles. `harness_id` is a logical
partition, not a security boundary against malicious Actors; never give an
Actor that can run untrusted shells a PG credential that can read all tenant
data. Roles/RLS/identity binding still need separate acceptance.

Leases protect PG writes but do not revoke already-issued external side
effects. The adapter has no background lease-loss callback that cancels all
tools; this runtime can only mark the Harness failed after closure and cannot
claim "lease loss immediately terminates external calls".

Substrate must also allow per-Actor TCP 443 egress to the AgentGateway domain.
The current experiment Actor's PG egress policy only opens 5432 and cannot
directly reach the model gateway. Inject the key via a Kubernetes Secret
referenced by the Actor template; never place it in egress policies, Actor
registration data, the control-plane database, or ordinary logs. The current
patched gateway has limited precision for exact TLS hostname policies;
widening to wildcard 443 expands the egress boundary and needs separate review
— it is not a production multi-tenant isolation solution.

## Image and next Substrate steps

```bash
docker build -t vela-runtime:stage1 .
node scripts/smoke-container.mjs
```

The image smoke test requires the experiment PG to be started and migrated
first; it creates an isolated test container, verifies the non-root user and
the model/tool loop, then stops and removes that container automatically.

The image contains Harness and pg-storage and runs as non-root. The experiment
deployment completed real Substrate direct TLS and prepare-sleep →
suspend/resume verification, but the related platform patches still need to be
upstreamed and must not be treated as a production deployment package.

See `SUBSTRATE.md` for integration results, platform patches, and remaining
gates. What is verified is checkpoint/restore after an explicit
`prepare-sleep`; abnormal freeze is still unverified.

Same-transaction platform outbox and Harness state is currently a design goal,
not something this adapter provides. This stage has neither a platform outbox
table nor any wrapping of two independent transactions into an "atomic commit".
