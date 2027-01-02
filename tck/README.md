# Vela Runtime Protocol TCK

The Technology Compatibility Kit is the executable definition of the Runtime Protocol
(`docs/runtime-protocol.md` v1 and `docs/runtime-protocol-v2.md` §10.3). The Node test driver is
**black-box**. It launches a runtime in a separate process or connects to an existing runtime and
acts as the control plane over HTTP/SSE (submit, poll, stream, tools, cleanup).

## Design

- **Black-box process launch** — `lib/runtime-process.mjs` spawns one runtime per adapter with
  `VELA_PORT=0`, discovers the ephemeral port from the `{"event":"listening",...}` stdout line,
  waits for `/health` 200, captures stderr for diagnostics, and always stops the child and removes
  temp directories. For a third-party runtime already running elsewhere, set `TCK_TARGET_URL`
  (plus `TCK_TARGET_TOKEN`; optional `TCK_TARGET_HARNESS`) to drive it over HTTP without spawning
  or requiring Vela env/stdout conventions.
- **Scripted mock model** — `lib/mock-model.mjs` is a zero-dependency OpenAI-compatible Chat
  Completions server. Each request consumes the next turn from a script (text, tool calls,
  usage, delay; a script function or a turn function can inspect the request messages and answer
  dynamically) with call tracking and `waitForCalls`. All spawned adapters (including the Python
  LangGraph server) point at it via `VELA_LLM_BASE_URL`.
- **Process restart / env overrides** — `startRuntime(adapter, { env, script })` accepts
  per-target environment overrides: groups 3/4/5/6/8 enable `VELA_DURABLE_PENDING=1` (and
  `VELA_APPROVAL_TOOLS=bash` for groups 3/5), while groups 1/2/9 run the default-off runtime.
  Its `restart()` cleanly stops the child with graceful `SIGTERM` and starts a new process against
  the same database schema, state directory, workspace and mock model (simulating suspend/wake;
  real crash windows are covered by the runtime unit tests). `waitForPending` / `waitForProgress`
  helpers cover pending and SSE assertions.
- **Capability gating** — `lib/checks.mjs` validates `/capabilities` first. Optional checks run
  only when declared; unknown capability keys are ignored, `protocolVersion` `"1"` and `"2"` are
  both accepted, and `cancel` may be a boolean or the v2 `"cooperative"`/`"abort"` values.
  Missing/`false` capabilities must degrade cleanly rather than crash.
- **Zero dependencies** — Node.js 24 ESM `.mjs` using `node:test`, `node:http`, `fetch`,
  `node:child_process`, `node:assert`. No `package.json` or lockfile is added.

## Case groups

Currently implemented (v2 §10.3 items 1–9 plus the v2 §7.6 `modelSelection` group):

| File | Group | Coverage |
| --- | --- | --- |
| `test/basic.test.mjs` | 1 — Basic (v1 regression) | capabilities structure; **required** duplicate `requestId` admission (concurrent duplicates and terminal replay reuse one `submissionId`); status/answer terminal state; SSE seq ordering and terminal close/reconnect; tools empty page and pagination stability; auth/submission/body/oversize/method error bodies and status codes |
| `test/cancel.test.mjs` | 2 — Cancel | auth/validation/unknown; terminal idempotency; in-flight cancel → `unanswered` + `reason:"aborted"`; concurrent duplicate cancel; `prepare-sleep` after cancel; skipped when `features.cancel` is false/absent |
| `test/approval.test.mjs` | 3 — Approval | approval-required tool (`VELA_APPROVAL_TOOLS=bash`) → non-terminal submission + `pendingInputs` kind `tool_approval` + interrupted progress; approve, approve with modified arguments (executed args reflected in `/tools`), reject and `error` (`expired`) fail-closed with the model seeing the result; idempotency replay/conflict, resolved/unknown target, kind mismatch and malformed/unsupported bodies (`message` with target is a kind mismatch `400` regardless of `inputInjection`); fail-closed check when `features.approvals` is absent |
| `test/subagent-event.test.mjs` | 4 — subagent_call / event | `call_agent` and `wait_for_event` pending shapes; `result`/`error` injection reaches the model and continues; parallel pending decided independently and remains `interrupted` until all resolved; oversized arguments fail as a tool error without exposing pending; gated on `subagentCalls` / `eventWaits` (verifies tools are not registered when absent) |
| `test/suspend.test.mjs` | 5 — Suspended-state sleep/wake | runs with `VELA_DURABLE_PENDING=1` + `VELA_APPROVAL_TOOLS=bash` (and file `VELA_STATE_DIR` for LangGraph): running submission → `prepare-sleep` 409; pending submission → `prepare-sleep` 200 → clean process restart on the same state → `/wake` 200 → identical durable `pendingInputs` → `/input` completes; same-process `prepare-sleep` + `/wake` preserves event pending; `prepare-sleep` succeeds again after pending cleanup |
| `test/message.test.mjs` | 6 — Input / message (`kind:"message"`) | capability-gated on `features.inputInjection`; when enabled: busy `steer`/`followUp`, busy `reject` 409 without queueing, `createdSubmissionId` returned for busy `followUp` and idle non-terminal new runs (with GET answer/progress visibility), terminal `done`/`unanswered` rejected with 409 (with and without target), omitted-mode/default `followUp` normalization and idempotency replay/conflict, unknown target 404, non-clarification target 400, message without target does not implicitly resolve pending, and approval payloads still work; when absent/false: asserts honest capability and clear `400`/`501` rejection |
| `test/clarification.test.mjs` | 6 — Clarification fixture | `clarification` pending on GET and interrupted SSE, stable across a clean restart; untargeted `message` preserves the pending input whether rejected or admitted as a separate submission; targeted `message` delivers the reply and completes the original submission; same-key replay, conflicting payload and terminal rejection |
| `test/handoff.test.mjs` | 7 — Handoff / agent identity | spawned targets run with `VELA_HANDOFF_DEMO=1` (decision M explicit switch); capability-gated on `features.handoff` / `features.agentIdentity`; when `handoff` is advertised (`openai-agents` declares `"live+history"` only with the switch): script the mock model through offered non-built-in handoff tools (no `transfer_to_*` name dependency; root tool → handoff 1 → handoff 2 → target tool → answer), identify records by `kind:"handoff"`, verify `agent`/`handoffFrom`/handoff `parentCallId` chain, target non-nested tools carry the producing `agent` with `parentCallId:null`, live progress `tools[]` carries `kind`/`parentCallId`/`agent`, pagination passthrough, `instructionsSummary` ≤512 and not the full system instructions, and persistence across a process restart; when only `agentIdentity` is advertised: verify agent on tool records/progress; when absent/false (`pi-durable`, `langgraph`): verify honest absence and skip explicitly |
| `test/capabilities.test.mjs` | 9 — Compatibility / capabilities consistency | capability vocabulary and harness identity; default-off runtime asserts no pending capabilities (including `handoff`, `agentIdentity`) are declared; `/health` and `/readyz`; v1 consumer flow with additive tolerance (unknown request field); declared capabilities match measured tool history/arguments/output; unsupported `cancel`/`input` endpoints fail with JSON 404/501 and path-only full output is not served |
| `test/fields.test.mjs` | 8 — Reserved fields (`usage`/`config`/`artifacts`) | capability-gated `runUsage` shape on terminal GET (per-model required fields, optional unknown counters omitted, reported counters may be 0); `config` echo and duplicate-`requestId` idempotency (no override/409), with an explicit skip for the `verify` branch when only `"echo"` is advertised; §7.2 `artifacts` validation (`/input kind:"result"` >64 items / >2 KiB item / unknown artifact or payload field / missing uri → 400), valid result refs accepted and reach the model (model free text is not parsed as refs), `call_agent` fixed schema + permissive argument validation (extra item fields dropped without failure, invalid bounds fail without parking); D3a `publish_artifact` cases gated on `features.artifacts`: an undeclared producer omits GET `artifacts` and answers §4.2 with 404, while a declared producer publishes a workspace file, exposes `{uri:"vela-runtime-artifact:…", name, mediaType, size, digest}` on GET, serves the same bytes/digest on §4.2 with `nosniff`, rejects out-of-workspace paths/symlink escapes/directories/oversize files, keeps duplicate names independent, survives source mutation and a process restart without duplicate records; runs with `VELA_DURABLE_PENDING=1` so `/input` and `call_agent` are available |
| `test/model-selection.test.mjs` | v2 §7.6 — Per-request model selection | skipped when `features.modelSelection` is absent/false, or fails when `TCK_MODEL_SELECTION_REQUIRED=1`; invalid shape `400 invalid model`; unavailable model `400 model not available`; duplicate `requestId` replays the original submission without validating or comparing `model`; GET echoes the effective model and any answer provider/model matches it; per-submission switching within one conversation (including an omitted model returning to the deployment default); `/input kind:"message"` created submissions inherit the target model; restart recovery keeps using the persisted model. Runs with `VELA_DURABLE_PENDING=1` and `VELA_APPROVAL_TOOLS=bash` so `/input` and pending approvals are available |

Group 7 scripts multi-agent handoffs through the mock model's scripted tool calls: the
turn function inspects `call.body.tools` (`offeredToolNames` in `lib/flow.mjs`) and picks offered
non-built-in handoff tools generically (no `transfer_to_*` name dependency), identifying resulting
records by `kind:"handoff"`. Spawned targets run with `VELA_HANDOFF_DEMO=1`; the built-in
`openai-agents` adapter then enables its fixed demo topology `vela → research → reviewer` and the
group verifies both single-handoff and chained-handoff paths; `pi-durable` and `langgraph` advertise
neither capability and the group verifies the honest absence and skips. Group 8 runs its spawned
targets with `VELA_DURABLE_PENDING=1` and small `VELA_ARTIFACT_MAX_BYTES` /
`VELA_ARTIFACT_MAX_TOTAL_BYTES` limits so the D3a over-limit cases stay fast. Default-off pending
capability honesty remains covered by groups 1/2/9; `features.artifacts` is independent of durable
pending and is covered by group 8 for all three built-in adapters after D3b.

The model-selection group configures spawned targets with `VELA_LLM_PROVIDER=openai-compatible`,
`VELA_LLM_MODEL=mock-model` and the mock OpenAI-compatible endpoint. It adds one selectable model
on the same provider through both runtime conventions: `VELA_TEST_LLM_EXTRA_MODEL_ID` (TS
runtimes: pi-durable) and `VELA_LLM_AVAILABLE_MODELS` (Python SDK / LangGraph; comma-separated,
in addition to the default `VELA_LLM_MODEL`). The default model refs are
`openai-compatible:mock-model` (deployment default), `openai-compatible:mock-model-a` (the
extra selectable model) and `tck-unconfigured:missing-model` (unavailable: an unconfigured
provider). Override them with `TCK_MODEL_SELECTION_MODEL`, `TCK_MODEL_SELECTION_DEFAULT` and
`TCK_MODEL_SELECTION_UNAVAILABLE` (`provider:id` form); the harness passes the selectable model
id to the runtimes through the two env vars above. External targets must configure those
models as available and set the TCK variables (restart is skipped in external mode). Set
`TCK_MODEL_SELECTION_REQUIRED=1` in CI/integration to fail instead of skip when the capability
is not advertised.

The bundled adapter cases cover clarification target validation (unknown-target `404`,
non-clarification-target `400`). For a positive round trip, group 6 also launches
`fixtures/clarification_server.py`, which scripts a pending question in `ReferenceAdapter` and
serves it through the Python SDK `RuntimeServer`. The driver checks that the resolved tool record
contains the reply and the original submission returns its scripted answer. The question lives
in the fixture's script. The fixture runs alongside the local LangGraph TCK and its CI job, using a
separate process and the Python standard library.

The TypeScript runtime envelope leaves message handling to its adapters (for example,
`openai-agents` returns `400` for an untargeted message). The Python SDK envelope pre-rejects
untargeted `message` with `501` when `inputInjection` is absent. Targeted messages reach adapter
target/kind validation (404/400). The fixture exercises targeted resolution with the reference
adapter's existing `inputInjection:"followUp"` configuration.

## Adapter configuration

The two built-in TS adapters are started by the same `runtime/dist/server.js` with
`VELA_HARNESS_ADAPTER`; LangGraph is spawned directly from Python:

| Adapter | Selected by | Extra environment |
| --- | --- | --- |
| `pi-durable` | `VELA_HARNESS_ADAPTER=pi-durable` | `VELA_DATABASE_URL` from `TCK_DATABASE_URL` (default `postgresql://vela:local-vela-only@127.0.0.1:55439/vela`), unique per-run `VELA_SCHEMA` (default `tck_<random>`, auto-migrated; override with `TCK_SCHEMA`), `VELA_LLM_API=openai-completions` |
| `openai-agents` | `VELA_HARNESS_ADAPTER=openai-agents` | temp `VELA_STATE_DIR`, `VELA_LLM_API=chat_completions` (adapter module is loaded from built `dist/`) |
| `langgraph` | `TCK_ADAPTERS=langgraph` (or `TCK_INCLUDE_LANGGRAPH=1`) | Spawns `python3 sdk/python/examples/langgraph_server.py` (`TCK_PYTHON` overrides interpreter) with the same temp workspace/state dir and mock model; no runtime build/PostgreSQL required |

Target selection (`lib/runtime-process.mjs:configuredTargets`): default is the two built-in TS
adapters (`pi-durable`, `openai-agents`), preserving existing CI behavior; `TCK_ADAPTERS` selects an
explicit comma-separated subset (e.g. `langgraph` or `langgraph,openai-agents`);
`TCK_INCLUDE_LANGGRAPH=1|true|yes|on` appends LangGraph to the defaults; `TCK_TARGET_URL` remains
the external-target mode. LangGraph needs the pinned optional deps
(`sdk/python/requirements-langgraph.txt`: `langgraph==1.3.5`, `langgraph-checkpoint==4.4.1`,
`langchain-core==1.9.6`, `langchain-openai==1.8.11`).

Each spawned runtime receives `VELA_TENANT_ID=tck` and a `VELA_AGENT_ID` unique
to the test process and stable across its restarts. The tool-idempotency test
checks that each bundled adapter emits a single startup warning if identity
is missing. It also verifies the key on a real Pi MCP request over loopback
HTTPS. That fixture uses `openssl` to generate a temporary certificate.

### External target (third-party runtime)

Instead of spawning the built runtime, point the TCK at an already-running runtime over HTTP:

```sh
TCK_TARGET_URL=http://127.0.0.1:8787 \
TCK_TARGET_TOKEN=your-runtime-bearer-token \
node --test --test-concurrency=1 tck/test/*.test.mjs
```

- `TCK_TARGET_URL`: base URL of the runtime (no trailing slash required).
- `TCK_TARGET_TOKEN` (or `VELA_API_TOKEN`): bearer token for auth.
- `TCK_TARGET_HARNESS` (optional): assert `/capabilities.harness` matches this label.

**Duplicate `requestId` admission is required for custom runtime onboarding.** Group 1 always
runs this check regardless of `/capabilities`. Four concurrent identical submits and a replay
after completion must all return `202` with the original `submissionId`. In external mode this
is an HTTP guarantee. Verifying how many times the target executed requires instrumentation on
that target. The spawned adapter case additionally observes exactly one mock model request for
its single-turn script. That observation applies to the test run and says nothing about
exactly-once execution of tools or other side effects.

Configure the external target to complete simple text requests promptly, such as
`Reply with exactly: ok`. The baseline checks accept any non-empty answer. The target owns the
model and process lifecycle, so cases that require scripted tool calls (including approval and
sub-agent/event flows), held in-flight runs, or process restarts skip explicitly. HTTP protocol
shape, error mapping, terminal cancel when advertised, and validation checks still run where
the suite can drive them. Exercise the skipped flows in the custom runtime's own deterministic tests.

Common env: unique `VELA_HARNESS_ID`, `VELA_API_TOKEN`, `VELA_HOST=127.0.0.1`, `VELA_PORT=0`,
temp `VELA_WORKSPACE_ROOT`, temp `VELA_STATE_DIR` (for `openai-agents` and `langgraph`), mock
`VELA_LLM_BASE_URL`/`VELA_LLM_MODEL=mock-model`/`VELA_LLM_API_KEY`. Ambient `VELA_*`, AgentGateway
and OpenAI env vars are stripped from the child process. Groups 3/4/5/6/8 pass
`VELA_DURABLE_PENDING=1` (groups 3 and 5 also `VELA_APPROVAL_TOOLS=bash`) through the per-target
`env` option; groups 1/2/9 do not, so they cover default-off capabilities and their scripted `bash`
calls run without approval. In group 6,
`pi-durable` declares `inputInjection:"steer+followUp"` and runs the message cases; `openai-agents`
omits `inputInjection` and the group verifies its honest `400` rejection; `langgraph` omits
`inputInjection` and its SDK envelope rejects the untargeted message with `501` (targeted messages
still reach target/kind validation with `404`/`400`).

## Running locally

Requirements: Node.js ≥ 24, a built runtime (`cd runtime && npm ci --ignore-scripts && npm run build`),
and for `pi-durable` a reachable PostgreSQL database (the TCK migrates a unique schema per run).

```sh
# from the repository root
cd runtime && (npm run pg:up || true) && npm run migrate && npm run build && cd ..
node --test --test-concurrency=1 tck/test/*.test.mjs
```

Override the database with `TCK_DATABASE_URL` (and optionally a fixed `TCK_SCHEMA`; by default each
run uses an isolated `tck_<random>` schema). `pi-durable` uses PostgreSQL while `openai-agents`
uses its temp state directory; both adapters are exercised sequentially inside each test file.

For the Python LangGraph adapter (no PostgreSQL / runtime build needed):

```sh
cd sdk/python && python3 -m pip install -r requirements-langgraph.txt && cd ../..
TCK_ADAPTERS=langgraph TCK_PYTHON=python3 node --test --test-concurrency=1 tck/test/*.test.mjs
```

Run only the Python SDK clarification fixture without installing LangGraph dependencies:

```sh
TCK_ADAPTERS=langgraph TCK_PYTHON=python3 node --test tck/test/clarification.test.mjs
```

LangGraph baseline before the standalone fixture (2026-12-22 review fixes, Python 3.14.5 /
Node 24.10.0, pinned deps above):
`tests 45`, `pass 42`, `fail 0`, `skipped 3` — skips are capability-gated and honest: group 8
`config verify mismatch` (`configRevision:"echo"`), group 7 handoff/agentIdentity (adapter declares
neither), group 6 message input top-level (adapter declares no `inputInjection`; its rejection
subtest passes). Groups 1/2/3/4/5/8/9 and group 6's rejection subtest all execute and pass,
including group 5 cross-process `prepare-sleep` → restart → `/wake` → identical `pendingInputs` →
`/input` resume. That run uses the TCK-injected env described above: **group 5 executes
under `VELA_DURABLE_PENDING=1` + `VELA_APPROVAL_TOOLS=bash` + temp file `VELA_STATE_DIR`**; groups
3/4/6/8 also run with `VELA_DURABLE_PENDING=1`, while groups 1/2/9 run default-off. Measured
LangGraph capabilities: default v1 + `cancel:"cooperative"` + `suspend:true` +
`runUsage:"final"` + `configRevision:"echo"` + `artifacts:true`; `durableResume:true` only with `VELA_STATE_DIR`
(file store; `false` for in-memory); with `VELA_DURABLE_PENDING=1` adds
`approvals:"live+decisions"`, `subagentCalls:true`, `eventWaits:true`; never declares
`inputInjection`/`handoff`/`agentIdentity`.

## CI

`.github/workflows/ci.yml` runs the TCK in the existing `runtime` job after the runtime test suite
(PostgreSQL service on port 55439 is already migrated and `runtime/dist` is built):

```yaml
- name: Runtime protocol TCK
  working-directory: .
  run: node --test --test-concurrency=1 tck/test/*.test.mjs
  env:
    TCK_DATABASE_URL: postgresql://vela:local-vela-only@127.0.0.1:55439/vela
```

A separate scoped `python-langgraph` job (triggered by `sdk/python/**` or `tck/**` changes, plus
manual runs) installs `sdk/python/requirements-langgraph.txt`, runs `compileall` + the Python
unittest suite, and runs the full TCK with `TCK_ADAPTERS=langgraph TCK_PYTHON=python3`, including
the SDK clarification fixture. The job needs no PostgreSQL service or TypeScript runtime build.
