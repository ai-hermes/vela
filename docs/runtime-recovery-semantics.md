# Durable recovery semantics

This guide describes the three built-in adapters under the frozen [Runtime Protocol v1](runtime-protocol.md)
and [v2](runtime-protocol-v2.md). v2 §4.7 covers sleep and wake at a pending-input boundary.
`prepare-sleep` returns `409` while a run is active. A successful pending sleep preserves
`pendingInputs` across wake, and `/input` continues the run. A clean restart here means stopping
and reopening on the same stores after completion or at a settled pending boundary. A crash
stops the process without its shutdown handler and can leave work between durable writes.

## State and runtime configuration

| Adapter | What the replacement process needs |
| --- | --- |
| `pi-durable` | The same migrated PostgreSQL database and schema (`VELA_DATABASE_URL`, `VELA_SCHEMA`) and the same harness identity. On open the scheduler resumes under a new lease after the previous lease is released or expires. Keep the model and tool registrations available to the recovered tasks. The deterministic profile uses a local model and a replay-safe `echo`. The configured-model profile installs the coding tools and, if configured, MCP. [Runtime startup and registry](../runtime/src/runtime.ts), [deterministic profile](../runtime/src/deterministic.ts), [configuration](../runtime/src/config.ts). |
| `openai-agents` | The same writable file state root, configured with `VELA_STATE_DIR` (default `$HOME/.vela-state`). The shipped file backend assumes a single writer process. With `VELA_DURABLE_PENDING` off, `/wake` restores legacy `runs/<id>.state.json` for unfinished runs. With it on, startup and `/wake` use the checkpoint containing SDK `RunState`, pending entries and receipts. Keep the SDK and agent/model/tool configuration compatible. The pending-enabled path checks the agent name, tool list and config digest and can settle `unanswered` with `config_drift`. [Config](../runtime/src/adapters/openai-agents/config.ts), [recovery](../runtime/src/adapters/openai-agents/adapter.ts), [file store and CAS assumptions](runtime-adapter-openai-agents.md). |
| Python `langgraph` | Set `VELA_STATE_DIR` on storage expected to survive the restart. This selects `FileStateStore` and `durableResume:true`. The default memory store loses submission, tool, pending, graph and artifact metadata on process exit and advertises `durableResume:false`. Recovery of a pending run uses both the saved LangGraph thread (keyed by submission ID) and the adapter's pending checkpoint and decisions. [Adapter](../sdk/python/vela_langgraph_adapter/adapter.py), [checkpoint saver](../sdk/python/vela_langgraph_adapter/checkpoint.py), [Actor profile](../sdk/python/deploy/substrate/README.md). |

The pending cases below use `VELA_DURABLE_PENDING=1` and, for local tool approvals, a matching
`VELA_APPROVAL_TOOLS` entry. Workspace files and private artifact bytes have separate storage
requirements. Reopen the same `VELA_WORKSPACE_ROOT` and `VELA_ARTIFACT_DIR` (by default a
`.vela-artifacts` directory next to the workspace) to retain those files. `durableResume` describes
run recovery with the configured state store. File survival depends on the underlying volume.

## Recovery matrix

| Adapter and operation | Clean restart | Crash during the operation |
| --- | --- | --- |
| **Pi · LLM** | Committed transcript and answer survive. A parked run continues from its durable tasks. | A committed assistant turn is used as transcript state. An interrupted generation can issue a new model request when retry is available, or end `unanswered` when recovery is exhausted. A checkpointed deferred response can be polled again. Provider execution and billing can be uncertain. [P1](#p1-pi-run-and-tool-recovery) |
| **Pi · tools** | Committed tool results stay in the transcript. Parked calls can continue on input. Retained history is bounded. | With durable pending enabled, the TCK's started-only `write` waits for `tool_recovery`. Approval runs the saved call once more. Rejection sends a tool error to the original result slot. A committed Vela outcome reaches that slot without another execution. [P1](#p1-pi-run-and-tool-recovery) |
| **Pi · workspace and artifacts** | Existing workspace files remain on the same volume. An explicitly published artifact retains its PostgreSQL metadata and private copy if both stores survive. | Workspace writes are outside the harness checkpoint. A file may already be changed when the tool reports interruption. `publish_artifact` memoizes an ID before copying and uses a durable invocation record keyed by conversation, task and call. Replaying the same identity can reuse the published record or retry the copy at the same private path before metadata commits. [A1](#a1-workspace-and-artifacts) |
| **Pi · external effects** | Effects that already happened remain in the external system. | The TCK observes workspace writes. For the MCP bridge's policy and separate downstream key evidence, see [P1](#p1-pi-run-and-tool-recovery) and [X1](#x1-external-effects-and-idempotency). |
| **OpenAI Agents · LLM** | Completed submissions and persisted session history can be read back. A waiting checkpoint resumes on input with pending enabled. | Best-effort restore starts from saved SDK `RunState`, including checkpoints at tool, message and handoff output boundaries. A model call in progress can be issued again. The SDK does not resume the live stream. Missing or unrestorable state is recorded as `interrupted` with an error in legacy mode and `unanswered` with an error in pending-enabled mode. Both map to `unanswered` with a `reason` in the shared HTTP envelope. [O1](#o1-openai-agents-run-and-tool-recovery) |
| **OpenAI Agents · tools** | Settled tool history survives in the file store. | In the TCK's direct `write` case with durable pending enabled, a started-only call lacks its original SDK result slot on restore. The run settles `unanswered` without another model request or tool execution. A committed execution result is reused and the missing tool history is restored. [O1](#o1-openai-agents-run-and-tool-recovery) |
| **OpenAI Agents · workspace and artifacts** | Existing workspace files remain on the same volume. Artifact metadata is stored separately from `RunState`, and bytes are served from the private artifact directory. | `RunState` neither rolls back workspace writes nor captures files. `publish_artifact` derives its identity from submission and tool call ID. It can reuse committed artifact metadata even if tool history is missing. A retry before metadata commits can copy again to the same private path. [A1](#a1-workspace-and-artifacts) |
| **OpenAI Agents · external effects** | A saved result can be reported after restart. The external system owns the effect. | In the TCK's direct `write` case, a visible mutation survives an `unanswered` result. [O1](#o1-openai-agents-run-and-tool-recovery), [X1](#x1-external-effects-and-idempotency) |
| **LangGraph · LLM** | A completed answer survives in file state. A saved graph interrupt preserves prior graph state and allows the next model turn after `/input`. | The TCK's kill during the initial model request settles `unanswered` with `reason:"shutdown"` and no second request. Recovery of a saved tools step can continue to the next model turn. [L1](#l1-langgraph-run-and-tool-recovery) |
| **LangGraph · tools** | File-backed execution records and retained history survive. On resume from a saved interrupt, the tools node uses the persisted decisions. | In direct and previously approved `write` runs, a started-only call waits for a distinct `tool_recovery` decision. A committed execution result reaches the saved result slot without another body execution. [L1](#l1-langgraph-run-and-tool-recovery) |
| **LangGraph · workspace and artifacts** | Existing workspace files remain on the same volume. File-backed artifact metadata and private bytes survive independently of the graph checkpoint. | There is no workspace rollback. `publish_artifact` deduplicates committed metadata for the same submission and `callIdentity`. A started-only execution blocks another copy for that identity. [A1](#a1-workspace-and-artifacts) |
| **LangGraph · external effects** | A retained result or a pending decision survives on the file store. The external system owns the effect. | The TCK's visible workspace mutation survives rejection of the recovery attempt. [L1](#l1-langgraph-run-and-tool-recovery), [X1](#x1-external-effects-and-idempotency) |

The [hard-kill TCK](#follow-up-crash-evidence) measures these paths with durable pending
enabled, the same persistent stores, a mock model, and the built-in workspace `write`.
`durableResume` describes the recovery paths available for the configured store. The counts
apply to the tested cuts and decisions. They provide no delivery guarantee for remote effects.

## Evidence and limits

### P1. Pi run and tool recovery

- [`runtime.test.ts`](../runtime/test/runtime.test.ts) sends `SIGKILL` after `model-started` or
  `tool-started`, waits for PostgreSQL lease expiry, and starts a new process. It asserts a new
  epoch, the original submission's answer without resubmitting, reuse of its ID on duplicate
  admission, and a tool start in the replacement process. The tool case compares the call ID and
  the key observed in the tool body in both processes. A separate `SIGTERM` test checks lease
  release and completion of the active and queued submissions. These are deterministic-model and
  replay-safe `echo` cases. They do not count provider requests or cut a production tool after
  it has changed external state.
- Retry and replay behavior comes from `dist/harness/generation.js` and
  `dist/harness/tool.js` in the installed [`1.8.0` dependency](../runtime/package.json).
  The coding tool registrations are in that package's `dist/tools/`. The
  [Vela tool wrapper](../runtime/src/adapters/pi-durable/tool-context.ts) maps
  manual resolution to `unsafe` with durable pending off and `safe` with it on.
  [Tool audit](../runtime/src/tool-audit.ts) runs around execution and persists a bounded
  record after a result or throw. The restart tests do not kill an in-flight MCP request
  or observe whether its server applied a mutation.
- [`pending-pi.test.ts`](../runtime/test/pending-pi.test.ts) sends `SIGKILL` while a
  `call_agent` input is pending on real PostgreSQL, waits for lease expiry, relaunches,
  verifies identical `pendingInputs`, and completes on `/input`. Across the three adapters,
  [TCK group 5](../tck/test/suspend.test.mjs) compares identical `pendingInputs` after
  sleep, clean process restart and wake. It resolves an approved `bash` and verifies the
  answer and retained tool result. It has no side-effect counter. The
  [restart helper](../tck/lib/runtime-process.mjs) starts shutdown with `SIGTERM`.
- [`crash-pi.test.mjs`](../tck/test/crash-pi.test.mjs) kills the runtime at all four
  boundaries, waits for the PostgreSQL lease to expire, and verifies recovery of the same
  submission under a new epoch. Started-only `write` calls wait for a `tr_` decision with
  no model or tool activity while waiting. Approval after the body-entry cut runs the
  saved call again and produces one mutation. Rejection after the visible-write cut
  returns the rejection in the original result slot and preserves the existing mutation.
  The committed cut holds the result after Vela's PostgreSQL commit and before returning
  it to Pi. The replacement process supplies that result to the model without another write.

### O1. OpenAI Agents run and tool recovery

- [`openai-agents-phase2.test.ts`](../runtime/test/openai-agents-phase2.test.ts) reopens
  completed state and checks the answer, session history and retained tool records. Its legacy
  crash child exits without closing after tool checkpointing, with the mock's next model turn
  held. After `/wake` the mock returns a new answer. The test checks one retained tool record
  **and one append** in `crash-count.txt`. The same file has a separate replay-guard test that
  supplies an already-retained result and proves the body was bypassed by checking both the
  sink and the absence of the command's marker file. It also covers corrupt legacy restore
  degrading to `interrupted`.
- Graceful `close()` of an active OpenAI Agents run takes the shutdown path.
  [`cancel.test.ts`](../runtime/test/cancel.test.ts) checks the resulting `unanswered`
  record with `shutdown`. The [shared HTTP mapping](../runtime/src/adapters/openai-agents/framework-adapter.ts)
  exposes adapter errors as a `reason`.
- [`pending-openai.test.ts`](../runtime/test/pending-openai.test.ts) exercises hard exit while
  waiting, `SIGKILL` with a saved decision before resume, and `SIGKILL` after resume reaches a
  delayed next model call. The waiting case compares the saved approval's call ID with the
  restored pending input and the executed tool record, and checks the key observed while the
  restored tool runs. The last case checks a one-line append counter after recovery.
  It also tests `config_drift` separately. Both crash counters establish a single observed
  append at the tested post-tool boundary. See the
  [checkpoint and restore code](../runtime/src/adapters/openai-agents/adapter.ts)
  and [local tool replay guard](../runtime/src/adapters/openai-agents/tools.ts).
- [`crash-openai-agents.test.mjs`](../tck/test/crash-openai-agents.test.mjs) drives the
  four cuts for a direct `write`. At both started-only cuts, the restored checkpoint has
  no original result slot. The run settles `unanswered` with an interruption reason and
  no pending input. At the committed cut, `tools.jsonl` is still absent. Recovery
  delivers the persisted result to the model and restores the tool history.

### L1. LangGraph run and tool recovery

- [`test_langgraph_adapter.py`](../sdk/python/tests/test_langgraph_adapter.py)
  `test_pending_survives_restart_and_resumes` closes and reopens file state, verifies the
  parked approval, and checks its call ID, the tool body's derived key, and the answer and
  tool output after `/input`. TCK group 5
  covers a clean process restart. The Python suite also exercises graceful shutdown during
  `bash` and checks `unanswered`/`shutdown`, an `aborted` tool record and no delayed file write.
- [`crash-langgraph.test.mjs`](../tck/test/crash-langgraph.test.mjs) kills ordinary runs
  at all four cuts and repeats the three tool cuts after deciding `tool_approval`.
  The earlier approval does not authorize the started-only call again. A separate `tr_`
  decision approves one further body execution at the tool-entry cut or returns a
  rejection to the model at the visible-write cut. A committed result reaches the model
  without another body execution in either run mode.

### A1. Workspace and artifacts

- [TCK group 8](../tck/test/fields.test.mjs) changes a workspace source after publishing,
  checks the original bytes and digest, and checks identical metadata and bytes after a
  clean restart. It does not kill the publisher mid-copy or test restoring an arbitrary
  workspace to a checkpoint. Local artifact retention (v2 §7.2.4) can remove the private
  bytes while metadata stays visible.
- Pi's [`artifact-publish.test.ts`](../runtime/test/artifact-publish.test.ts) repeats an
  invocation with the same task/call identity and memo and checks one record and one
  private file. OpenAI Agents' [`openai-agents-artifacts.test.ts`](../runtime/test/openai-agents-artifacts.test.ts)
  injects a tool-sink failure after metadata commit and then checks replay returns the same
  metadata, keeps the original bytes and clears a temporary file. LangGraph's
  [`test_publish_artifact_replay_and_duplicate_names`](../sdk/python/tests/test_langgraph_adapter.py)
  invokes the same publisher identity twice and checks one metadata record and one
  deduplicated publish history row. These are same-identity replay tests. The mechanisms
  are in the [Pi publisher](../runtime/src/artifact-publish.ts),
  [OpenAI Agents publisher](../runtime/src/adapters/openai-agents/artifacts.ts) and
  [LangGraph publisher](../sdk/python/vela_langgraph_adapter/artifacts.py).

### X1. External effects and idempotency

`requestId` deduplicates admission (TCK [group 1](../tck/test/basic.test.mjs) checks the
original submission and counts mock model requests in its duplicate-admission case).
`/input` receipts deduplicate a pending decision by `(submissionId, idempotencyKey)` (v2
§4.2). Sub-agent dispatch has a separate control-plane identity derived from
`(parentRequestId, pendingInputId)` (v2 §11). Those scopes do not identify an arbitrary
tool's external operation.

The tool execution context exposes an idempotency key scoped to the tenant and Agent (v2 §11).
With [submission identity](runtime-protocol-v2.md#75-submission-identity), the runtime uses the
control-plane identity stored at first admission for execution, restart recovery, and replay.
Retries with the same `requestId` and calls to `/input` leave that identity intact.
Pi, OpenAI Agents and file-backed LangGraph advertise `submissionIdentity: true` after
TCK verification. LangGraph's memory store reports `false`, and the Python SDK reference
adapter omits the capability.
If a complete environment pair differs from the submitted pair, the runtime uses the
submitted pair and warns once. The comparison ignores hex letter case in the Agent UUID
and compares tenant IDs exactly. Tool keys use the original strings from the selected source.

Older runtimes and submissions without stored identity, including records created before
the upgrade, use the binding's `VELA_TENANT_ID` and `VELA_AGENT_ID` as the compatibility
fallback. Keep those values stable across restarts and for dedicated Actors of the same
Agent wherever the template serves only that tenant and Agent. Recovery of an old record
never uses identity from a later request. If either environment value is missing or blank,
tools on the fallback path run without a key.

The key is the lowercase hex SHA-256 of the compact UTF-8 JSON array
`[tenantId, agentId, aggregateId, requestId, toolCallId]`. An unavailable aggregate is
encoded as `null`. The known default aggregate is encoded as `"default"`. Read it through
[`currentToolContext()`](../runtime/src/tool-context.ts) in the Node runtime or
[`current_tool_context()`](../sdk/python/vela_langgraph_adapter/tool_context.py) in LangGraph.
Pi uses the request ID of the first durable input of a harness run and the conversation's
durable aggregate mapping. OpenAI Agents uses the stored submission and the SDK function
call ID. LangGraph uses the stored submission and the invocation's persisted `callIdentity`.
The Node and LangGraph entrypoints log `tool_idempotency_disabled` once at startup
when either environment binding ID is missing or blank. That warning describes the
environment fallback for submissions without stored identity.
The key is also omitted when the request or call ID is missing or a Pi metadata
lookup throws. A fallback ID used for history does not supply a missing provider call
ID. A model request issued again can return a new ID for the same intended action.
Distinct calls need distinct IDs within the same request.

The [Pi MCP bridge](../runtime/src/mcp.ts) sends the same key in
`tools/call.params._meta["io.github.ai-hermes.vela/idempotencyKey"]` and the outbound HTTP
`Idempotency-Key` header. Both copies survive the existing session-expiry retry. The
[loopback MCP fixture](../runtime/test/mcp.test.ts) counts one effect for a repeated key, and
a second effect for a distinct call with the same arguments. With no key available, the
bridge omits both fields and still applies its aggregate routing checks. The other two
adapters ship local tools and have no MCP or managed tool HTTP transport. Arbitrary HTTP
inside a shell command does not receive a key automatically. The runtime advertises no new
capability for tool replay or downstream deduplication.

One retained `/tools` entry or one final answer shows what the runtime can report.
Execution count requires evidence at the operation, such as an append counter or a
downstream mutation counter. An at-most-once execution policy allows zero or one
execution. At-least-once delivery allows duplicates and relies on retries to get at
least one attempt through. Here, the protocol's at-least-once side-effect language
(v2 §3.2 and §11) describes replay risk. An adapter may give up, and an interrupted, failed or missing
result leaves the effect uncertain. Effectively-once describes one observable result
or effect for a stable operation identity even if attempts repeat. The same-identity
artifact tests establish that property for a committed publication. For arbitrary
external effects it would require the downstream system to durably deduplicate that
identity along with applying the effect.

## Follow-up crash evidence

The TCK sends `SIGKILL` at a fixture barrier, then starts a new runtime on the same
state and workspace. Each tuple gives **model requests, tool-body invocations,
downstream mutations**. The first tuple is read immediately after the kill. The second
is cumulative across both processes after the original submission settles. The test
probe appends to three separate counter files outside runtime state and history.
The mutation counter records completion of the real workspace write, and the tests
also check the marker on disk. The committed cut is after the adapter's durable
execution record commit, before the result returns to the harness or reaches tool history.

| `SIGKILL` cut | Pi | OpenAI Agents | LangGraph |
| --- | --- | --- | --- |
| Model request outstanding | `(1,0,0) → (3,1,1)` · reissues request and finishes | `(1,0,0) → (3,1,1)` · reissues request and finishes | `(1,0,0) → (1,0,0)` · `unanswered` / `shutdown` |
| Tool body entered, before mutation | `(1,1,0) → (2,2,1)` · approve recovery | `(1,1,0) → (1,1,0)` · `unanswered` / missing original slot | `(1,1,0) → (2,2,1)` · approve recovery |
| Mutation visible, result uncommitted | `(1,1,1) → (2,1,1)` · reject recovery | `(1,1,1) → (1,1,1)` · `unanswered` / missing original slot | `(1,1,1) → (2,1,1)` · reject recovery |
| Tool result committed | `(1,1,1) → (2,1,1)` · reuse result | `(1,1,1) → (3,1,1)` · reuse result | `(1,1,1) → (2,1,1)` · reuse result |

LangGraph records the same counts for the three tool cuts after `tool_approval`
has been decided. Its initial model cut precedes any interrupt. The TCK measures
same-invocation recovery. Reissuing an intent with a new call ID remains a distinct
case. See [the built-in tool policies](#built-in-tool-policies).

Run from the repository root with the Node runtime built, the TCK PostgreSQL
database running, and `TCK_PYTHON` set to an interpreter with the pinned LangGraph dependencies.

```sh
TCK_ADAPTERS=pi-durable,openai-agents,langgraph \
  node --test --test-concurrency=1 tck/test/crash-*.test.mjs
```

## Tool recovery design for #178

**Status.** This section records current adapter behavior, proposed recovery rules, and the
maintainer's signoff on decisions 3 and 6. Implementation waits for design approval and
merge. #180 already supplies the stable SHA-256 key and Pi MCP forwarding. The additive
`tool_recovery` one-row entry for v2 §4.1, the tenant API mapping, and the control-plane and
Console changes belong in a separate follow-up PR.

### Recovery policy

`recoveryPolicy` is the proposed per-tool declaration. It has one of three mutually exclusive
values.

| Value | Meaning | Recovery when a durable started record exists with no result |
| --- | --- | --- |
| `idempotent` | The adapter can safely rerun the same durable invocation. The body or its persisted dedupe mechanism converges to one observable result or effect. | Rerun automatically with the persisted effective arguments. Reuse the persisted #180 key when one exists. |
| `retryable` | The downstream operation accepts the persisted stable key and deduplicates it. | Rerun automatically only when the original key was persisted and the tool has a verified path that carries it to the downstream operation. |
| `requiresManualResolution` | The side effect is uncertain and needs a person. | With a result slot, durable pending enabled, and no prior approved recovery attempt, register or restore the call's single `tool_recovery` pending. With pending disabled or the approved attempt already started, settle a tool error with `code:"interrupted"`. |

- The policy is evaluated only when a durable started record exists. A fresh call and a
  pre-execution `tool_approval` are not recovery decisions.
- When a key exists, every rerun uses the persisted value. `idempotent` is the only automatic
  branch that can rerun without a key.
- `retryable` is restricted to tools that actually deliver the key to the downstream
  operation. Pi MCP calls can declare it only after downstream deduplication is verified,
  because #180 sends `_meta` and `Idempotency-Key`. Local `bash` and `write` do not deliver
  the key and cannot be `retryable`. Registration rejects `retryable` without a
  verified delivery path.
- An undeclared tool defaults to `requiresManualResolution`. If the stored and current
  policy disagree on recovery, the stricter value wins,
  ordered from least to most strict as `idempotent`, `retryable`,
  `requiresManualResolution`.
- When `VELA_DURABLE_PENDING` is disabled, which is the default in Pi
  [`parseDurablePending`](../runtime/src/pending.ts), OpenAI Agents
  [`resolveDurablePending`](../runtime/src/adapters/openai-agents/config.ts), and LangGraph
  [`LangGraphConfig`](../sdk/python/vela_langgraph_adapter/config.py), `approvals` is not
  declared. Under v2 §4.2 fail-closed and §8, the adapter cannot register a pending.
  `requiresManualResolution` then returns a tool error with `code:"interrupted"` in the
  original result slot. Pi's current `unsafe` recovery already has this shape. OpenAI Agents
  and LangGraph need the same branch when they add started records. OpenAI Agents calls
  with no original result slot follow the orphan policy below.

**Declaration point.** The field belongs on the adapter-local Vela tool registration, beside
`name`, `description`, `parameters`, and `execute`. It is runtime metadata. `/capabilities`
stays adapter-level, the model-facing schema stays model-facing, and `ToolCallRecord` stays a
retained result record. Pi tool registrations live in [tools.ts](../runtime/src/tools.ts),
[mcp.ts](../runtime/src/mcp.ts), [artifact-publish.ts](../runtime/src/artifact-publish.ts),
and [pending.ts](../runtime/src/pending.ts). OpenAI Agents registrations live in
[tools.ts](../runtime/src/adapters/openai-agents/tools.ts),
[artifacts.ts](../runtime/src/adapters/openai-agents/artifacts.ts), and
[pending-tools.ts](../runtime/src/adapters/openai-agents/pending-tools.ts). LangGraph
definitions and dispatch live in
[tools.py](../sdk/python/vela_langgraph_adapter/tools.py) and
[graph.py](../sdk/python/vela_langgraph_adapter/graph.py).
Pi's built-in registrations come from pi-durable extensions. Vela can attach the declaration
in its wrapper or registry metadata for those tool names without changing pi-durable's
registration schema. The same metadata covers MCP tools loaded by the Vela bridge.

**Key identity and #195/#184.** The #180 key remains the SHA-256 of
`[tenantId, agentId, aggregateId, requestId, toolCallId]` recorded above. Tenant and agent
scoping follows v2 §11 isolation. A started record persists the key generated at first
execution, and recovery reuses that value. PR #195 is the design for #184. The built-in
adapters now use the identity persisted with the submission, with runtime environment
variables as the compatibility fallback. Missing tenant, agent, request, or
call ID omits the key. A recovery branch that needs a unique identity must fail closed
instead of substituting a shared fallback. An unavailable aggregate is encoded as `null`. A
`retryable` recovery without a persisted key falls back to `requiresManualResolution`.

**MCP `annotations.idempotentHint`.** The MCP `2025-06-18`
[tool annotation schema](https://modelcontextprotocol.io/specification/2025-06-18/server/tools)
defines `idempotentHint` as an advisory hint with default `false`, meaningful only when
`readOnlyHint` is `false`. The schema states that clients should never make tool-use
decisions based on `ToolAnnotations` received from untrusted servers. The current
[MCP bridge](../runtime/src/mcp.ts) keeps only `name`, `description`, and `inputSchema` from
`tools/list`, so annotations are dropped today. The recommended default is to ignore all MCP
annotations. An explicit operator trust allowlist may map `idempotentHint === true` or
`readOnlyHint === true` to `idempotent` for a trusted server. It must never map to
`retryable`, because a hint does not establish `Idempotency-Key` support or downstream
deduplication. `false` and absent values stay at the default. This optional mapping is
deferred and would require preserving `annotations` in `McpToolDefinition` and
`LoadedMcpServer`. Only Pi has an MCP bridge. OpenAI Agents and LangGraph have no MCP
transport.

### Write-ahead rule and crash boundary

- A durable started record must be committed before the tool body. A failed started commit
  aborts before any side effect. [tool-audit.ts](../runtime/src/tool-audit.ts) ignores write
  failures and is not a template for this path.
- A settled result must prevent a rerun. When a result exists, the adapter returns it or
  reconstructs the retained record without invoking the body.
- A crash after the started commit and before the body starts is indistinguishable from a
  crash after partial execution. Recovery treats both as started-only and fails closed. The
  pending summary says the tool may not have started or may have partially run.
- The started record includes `recoveryAttempts`, counting starts authorized by a recovery
  approval. It starts at `0`. After `tool_recovery` approval, the adapter must atomically
  advance it from `0` to `1` in durable storage before invoking the body. Only the runner
  that commits the advance can invoke the body under that approval. A failed commit prevents
  execution. Pre-execution `tool_approval` and automatic replay leave the marker unchanged.
- A committed result takes precedence. On re-entry with a started-only record and
  `recoveryAttempts: 1`, settle a tool error with `code:"interrupted"` in the original slot
  and continue the run. Check the marker before consulting the saved decision or dispatching
  the body. The rule also covers a crash between the marker commit and body entry. A saved
  approval with the marker still at `0` can start its one authorized attempt. Recovery
  reapplies a persisted rejection or timeout as a tool error without registering a new wait.
- OpenAI Agents and LangGraph also persist a separate count of automatic reruns for the
  same call. Increment it durably before each automatic body invocation. Use a default
  limit of five interrupted execution attempts, including the original attempt. After the
  original and four automatic reruns have been interrupted, settle a tool error with
  `code:"interrupted"` in the original slot and continue the run. Pi applies its own
  `restartLimit` (default five) and emits `code:"restart_limit"` at the limit. See pi-durable
  1.8.0 `dist/harness/agent.js` line 37, `dist/harness/live.js` lines 51–55, and
  `dist/harness/tool.js` lines 134–142 and 270–277.
- The guarantee covers process crashes with the same durable state surviving. It does not
  cover power loss, filesystem loss, or concurrent multi-writer corruption. OpenAI Agents
  [`fsyncDir`](../runtime/src/adapters/openai-agents/store.ts) and Python
  [`FileStateStore`](../sdk/python/vela_runtime_sdk/store.py) directory fsync are best
  effort. Exactly-once remains out of scope.
- A new model-issued call ID is a new invocation. It never inherits the started record,
  pending ID, or key of an older call.

### Built-in tool policies

These are the signed-off `recoveryPolicy` values for production executable built-in tools.

| Tool | Pi-durable | OpenAI Agents | LangGraph | Basis |
| --- | --- | --- | --- | --- |
| `read` | `idempotent` | `idempotent` | `idempotent` | Read-only. |
| `tool_search` | `idempotent` | absent | absent | Search returns deferred metadata and repeats the same offered-tool update. Pi already registers `replay:"safe"`. |
| `codemode` | `idempotent` | absent | absent | Pi's journal replays recorded nested results and reattaches nested calls by key. Nested calls retain their own policy. Pi already registers `replay:"safe"`. |
| `write`, `edit`, `bash` | `requiresManualResolution` | `requiresManualResolution` | `requiresManualResolution` | Workspace mutation or arbitrary shell effects can be partial. |
| `publish_artifact` | `idempotent` | `idempotent` | `idempotent` | Dedupe uses the stable invocation identity. File name and content do not form the identity. Pi uses the conversation/task/call invocation key plus a task memo. OpenAI Agents and LangGraph use `(submissionId, callIdentity)` metadata, and LangGraph also deduplicates its recorder row. A new invocation creates a new artifact under v2 §7.2.1. |
| `pi.codemode.models.classify`, `pi.codemode.models.generateImages` | `requiresManualResolution` | absent | absent | Hidden `codemode` internal tools. Provider calls can incur external effects and have no persisted dedupe. |
| MCP tools | undeclared default `requiresManualResolution` | absent | absent | Annotations are ignored by default. A trusted allowlist may map `idempotentHint` or `readOnlyHint` to `idempotent`. `retryable` still requires measured downstream deduplication and key delivery. |
| `call_agent`, `wait_for_event` (pending enabled) | exempt | exempt | exempt | Reuse existing `subagent_call` / `event` pending with control-plane `result`/`error`. They never generate `tool_recovery`. Pi keeps `replay:"safe"`. |

OpenAI Agents' `transfer_to_<agent>` handoffs are SDK control-flow items rather than
executable tool bodies, so they are outside this policy table and do not create
`tool_recovery` pendings. OpenAI Agents and LangGraph have no `tool_search`, `codemode`, or
MCP transport. Pi's hidden `codemode` model tools are not offered to the model. The
deterministic `echo` tool is test/demo only and is not in the production registry. See the
[Pi registry](../runtime/src/tools.ts), [Pi MCP bridge](../runtime/src/mcp.ts),
[Pi publisher](../runtime/src/artifact-publish.ts), [Pi pending tools](../runtime/src/pending.ts),
[OpenAI Agents tools](../runtime/src/adapters/openai-agents/tools.ts),
[OpenAI Agents artifacts](../runtime/src/adapters/openai-agents/artifacts.ts),
[OpenAI Agents pending tools](../runtime/src/adapters/openai-agents/pending-tools.ts),
[LangGraph tools](../sdk/python/vela_langgraph_adapter/tools.py), and
[LangGraph artifacts](../sdk/python/vela_langgraph_adapter/artifacts.py).

**Bash, write, and edit.** Set `bash`, `write`, and `edit` to
`requiresManualResolution` in all three adapters.

The reasons are:

- A shell command can change workspace files, start background processes, and call external
  services. A crash can leave partial effects.
- The #180 key is available through `currentToolContext()` in Node and
  `current_tool_context()` in LangGraph. It is not injected into arbitrary child process
  environments or arbitrary HTTP calls. Pi forwards it to MCP `tools/call` only.
- Re-running a shell command can repeat an effect even with identical arguments.
- v2 §4.2 fail-closed and §8 require holding an uncertain call rather than falling back to an
  unsafe default.

`write` and `edit` use the same manual policy because workspace changes can be partial.
For a started-only manual call with a result slot, the first recovery can register
`tool_recovery` when durable pending is enabled. With pending disabled or the approved
recovery attempt already started, it settles a tool error with `code:"interrupted"`. Current
behavior differs by adapter. Pi creates coding tools without `replay`, so pi-durable applies
`unsafe`. An interrupted unsafe call settles a tool error with `code:"interrupted"`.
OpenAI Agents has no started record, so a crash that loses both the output and retained
record can execute `bash` again. LangGraph commits the started record before `bash`.
A stale non-pending run becomes `unanswered` with `reason:"shutdown"`, while a resumed
tools node stops at a started-only record.

### Manual resolution branch

#### Preferred additive representation

v2 §4.1 says the kind vocabulary is extensible and unknown kinds are treated as `custom`.
v2 §2 allows additive enum values. The preferred design is to add `tool_recovery` to the
v2 §4.1 kind table with a one-row additive entry in a separate follow-up PR. This PR does not
edit v2. `tool_recovery` uses the existing tenant input kinds `approve` and `reject`. It
avoids overloading `tool_approval` and avoids the undefined tenant `custom` path in §4.3.

Recovery pendings use the independent ID namespace `tr_<callId>` (`tr_<callIdentity>` in Pi), distinct
from existing pre-execution approvals. Those use `pi_<callId>` in OpenAI Agents and
LangGraph and `pi_<task>` in Pi. Reusing `pi_` after an approved call crashes mid-execution
creates a second pending with the same ID, violates the v2 §4.1 submission uniqueness rule,
and hits control-plane wait deduplication such as `request_waits_pending_uq`. The recovery
pending ID must remain stable across restart and unique within the submission. Its `callId`
comes from the durable call identity in the started record. It is never the Pi task ID and
never a replacement model call ID. The existing `pi_<task>` and `pi_<callId>` bases remain
unchanged for pre-execution `tool_approval`.

Each invocation can register at most one recovery pending. Recovery after a crash with an
unresolved `tr_<callId>` restores that same pending. If the approved rerun is interrupted
after `recoveryAttempts` reaches `1`, the adapter settles a tool error with
`code:"interrupted"` without a new wait. This bounds each approval to one rerun and avoids
reusing a resolved ID, which would violate §4.1 uniqueness, collide with the unique index, and
return `409 input already resolved` for a new input key under §4.2. The single-attempt
rule preserves the original pending ID and requires no attempt-scoped wire IDs.
[`request_waits_pending_uq`](../control-plane/migrations/014_request_waits.sql#L47)

Within a submission, store and look up recovery decisions by `(kind, callId)`, with
`kind:"tool_recovery"` required for the recovery branch. The pre-execution `tool_approval`
decision remains separate even when it has the same `callId`. OpenAI Agents must scope
its decision tables and interruption matching by kind. LangGraph must pass the kind to
`_decision_for_call` and match it when reading the checkpoint.
[`collectDecisionTables`](../runtime/src/adapters/openai-agents/adapter.ts#L419-L447)
[`_decision_for_call`](../sdk/python/vela_langgraph_adapter/adapter.py#L973-L988)

```jsonc
{
  "id": "tr_<callId>",
  "kind": "tool_recovery",
  "callId": "<callId>",
  "name": "bash",
  "arguments": { "command": "..." },
  "summary": "bash may not have started or may have partially run and requires manual resolution",
  "createdAt": 0,
  "expiresAt": null
}
```

`pendingInputs[]` has no generic `payload` field. The v2 §4.1 `arguments` limit of 8 KiB
applies unchanged. If the stored arguments exceed 8 KiB, the adapter does not register a
pending, does not truncate, and, when a model result slot exists, returns an
`arguments_too_large` error. A call with no original result slot follows the orphan
policy below.
`arguments` carries the persisted effective arguments from the started record. If an earlier
`tool_approval` edited the arguments, this is the post-approval object even when it differs
from the model's initial object.

The control-plane follow-up must apply v2 §11 to `tool_recovery` arguments. Clear the
mirror when the pending is resolved, expires, or is cancelled, and omit raw arguments
and payloads from audit records. [Privacy](runtime-protocol-v2.md#L859-L862)
[Input audit](runtime-protocol-v2.md#L308-L309)

The effective arguments are the values actually executed after any pre-execution approval
override. In Pi, the `beforeTool` hook in [pending.ts](../runtime/src/pending.ts) can replace
the arguments, and `commitIntent` in pi-durable persists the validated final object. In
OpenAI Agents, `collectDecisionTables` in
[adapter.ts](../runtime/src/adapters/openai-agents/adapter.ts) turns approved `arguments`
into an override and `buildToolsForAgent` passes that input to the tool. In LangGraph,
`final_arguments` from the approved payload in
[graph.py](../sdk/python/vela_langgraph_adapter/graph.py) is passed to `execute_and_record`.

#### Input mapping and recovery steps

| `/input` kind | Payload | Adapter behavior |
| --- | --- | --- |
| `approve` | `{}` | Authorize one rerun in the original result slot with the persisted effective arguments and #180 key when one was recorded. Commit the attempt marker before executing. |
| `approve` | `{ "arguments": {...} }` | Return `400`. The recovery path does not accept edited arguments. |
| `reject` | `{ "reason"?: string }` | Return an error result with the reason in the original result slot and continue the run. |
| `error` | `{ "code": string, "message": string }` | Control-plane internal. Timeout uses `code:"expired"`. Return the error in the original result slot and continue the run. |

"Accept an unknown outcome" is expressed as `reject` with a reason. There is no tenant
`result` action because v2 §4.3 reserves `result` for the control plane.

The recovery flow is:

1. On recovery, the adapter finds a durable started record with no result and a
   `requiresManualResolution` policy. It checks the original result slot and the attempt
   marker. The OpenAI Agents orphan branch handles any missing slot before pending registration.
2. With a result slot and the marker at `0`, the adapter persists or restores the single
   `tool_recovery` pending when durable pending is enabled. `GET /submissions/:id` exposes
   `pendingInputs[]` and reports `state:"interrupted"` only while no tool is executing
   (§4.1). The pending survives sleep and wake under §4.7. With pending disabled or the
   marker at `1`, the adapter settles a tool error with `code:"interrupted"`.
3. A person submits `POST /submissions/:id/input` with `idempotencyKey`, `target`, `kind`,
   and `payload`.
4. The runtime validates the request under v2 §4.2. A duplicate
   `(submissionId, idempotencyKey)` returns the original `202` result. The same key with a
   different payload returns `409`. An unknown `target` returns `404`, a kind mismatch
   returns `400`, and a resolved target with a new key returns `409`. `payload` over 256 KiB
   returns `413`. A valid first request returns the `202` receipt defined by v2 §4.2.
5. The runtime resolves the pending item locally. `approve` advances the attempt marker
   and reruns the stored invocation with its persisted arguments and key. `reject` and
   `error` return a tool error to the model and the run continues.
6. Control-plane timeout remains owned by the control plane. It resolves the pending item
   with `/input kind:"error"` and `code:"expired"` under v2 §4.2.

#### API contract, control-plane, and Console follow-up

The additive v2 §4.1 one-row entry and the control-plane and Console changes belong in a
separate follow-up PR. Without those changes, an unknown `tool_recovery` kind degrades to a
read-only wait and expires into an error.

- Add `tool_recovery` to the v2 §4.1 kind table and map it to `approve`/`reject` in the
  tenant API contract. [Pending-kind mapping](https://github.com/ai-hermes/vela/blob/dc9b74694175c66ea404e8f20c69eef4d9e4cadd/docs/api-contract.md#L554)
- `InputKindMatchesWait` in [domain/waits.go](../control-plane/internal/domain/waits.go)
  must accept `approve` and `reject` for `tool_recovery`. It currently returns `false` for
  unknown kinds. Its callers in [policy.go](../control-plane/internal/api/policy.go) and
  [input.go](../control-plane/internal/store/input.go) inherit that mapping.
- `isCallbackWaitKind` in [store/waits.go](../control-plane/internal/store/waits.go) must
  send callbacks for `tool_recovery`.
- Console must add `'tool_recovery'` to `PendingInputKind` in
  [console/src/api/types.ts](../console/src/api/types.ts), update `KIND_META`,
  `pendingInputAvailableActions`, and the read-only hint in
  [console/src/lib/pendingInputs.ts](../console/src/lib/pendingInputs.ts), and render a
  recovery card with approve and reject actions in
  [PendingInputsPanel.tsx](../console/src/components/PendingInputsPanel.tsx). Unknown kinds
  render read-only today. Add focused Console tests for the new kind and its action mapping.

### Adapter execution and recovery boundaries

This table summarizes current code. Proposed changes are listed after it and are not
implemented.

| Adapter | Started record today | Result record today | Durable write before side effect today | Existing result prevents rerun today |
| --- | --- | --- | --- | --- |
| Pi-durable | Durable `ToolTask` checkpoint with `phase:"execute"`, arguments, and replay policy in PostgreSQL | Terminal tool result in the Pi transcript and task state. `ToolCallDoc` is a post-settlement audit projection. | Yes for Pi's checkpoint. The Vela execution record is proposed. | Yes. A committed tool result is reused. |
| OpenAI Agents | None. `startedAt` stays in memory. `RunState` checkpoints occur after tool, message, and handoff output items. | `ToolCallRecord` in `tools.jsonl` and SDK `RunState` in `runs/<id>.checkpoint.json` or legacy `runs/<id>.state.json`. | No. | Yes when a retained `done` or `error` record exists. A crash before the output and record can rerun the body. |
| LangGraph | `tool_executions` in `StateStore`, keyed by submission and `callIdentity`. | Settled result in `tool_executions`, projected to `tools` for retained history. LangGraph graph state is in `langgraph_checkpoints`. | Yes with `FileStateStore`. | Yes when the result belongs to the same saved call occurrence. |

#### Pi-durable

**Execution and recovery.** Vela assigns `replay` from the tool's recovery policy and
the durable-pending setting. The MCP bridge ignores server annotations. In
`@earendil-works/pi-durable@1.8.0`, `dist/harness/tool.js` commits
`{ phase: "execute", arguments, replay }` through `commitIntent` before calling the tool
body. On recovery, the `execute` phase reruns only when both the saved and current replay
values are `safe`. Otherwise it settles a failed tool result with `code:"interrupted"` and a
message that the tool may have partially run. A committed terminal `ToolTask` result is
reused and does not rerun.

**Three record states and two-commit order.** The Vela wrapper uses the durable execution
record to distinguish three states. Pi calls `tool.execute(args, api, ctx)` on a first run and
on recovery. `api.wake` is `undefined` in both cases if the call has never woken from a park.
After a park, recovery can carry the same `wake` as the interrupted attempt. This rule applies
when pi-durable invokes the wrapper. On `replay:"unsafe"` recovery, pi-durable settles a
tool error with `code:"interrupted"` itself. See pi-durable 1.8.0 `dist/harness/tool.js`
lines 104–168 and 385.

1. **No Vela record.** The wrapper commits the Vela started record and then invokes the tool
   body. This is also the state after a crash between Pi's `commitIntent` and the Vela
   commit. The body only runs after the Vela commit, so no Vela record means the body never
   ran. It is not a started-only ambiguity.
2. **Started-only Vela record.** With `recoveryAttempts: 0`, apply the stricter of the stored
   and current policy. The manual branch can park once or consume its saved approval by
   committing `recoveryAttempts: 1` before the body. With `recoveryAttempts: 1`, return an
   tool error with `code:"interrupted"` before reading the signal, with no body execution
   or new park.
3. **Settled Vela record.** The wrapper returns the stored result without invoking the body.

Pi's checkpoint and the Vela execution record are separate commits. The proposed order is:

1. Pi's `commitIntent` commits the durable `execute` checkpoint.
2. The Vela wrapper commits the execution record with policy, call ID, effective arguments,
   #180 key, and started state with `recoveryAttempts: 0`.
3. Only after both commits succeed does the wrapper invoke the tool body.

A Vela record commit failure aborts before the body. A crash between Pi's commit and the
Vela commit leaves no Vela record, so the body never ran. If pi-durable reaches the wrapper
on recovery, the wrapper commits the record and runs the body. If saved or current replay is
`unsafe`, pi-durable settles a tool error with `code:"interrupted"` without calling the
wrapper. A crash after the Vela commit but before the body is the started-only false-positive
window and follows the policy branch.

**Policy to replay and nested reattachment.** Pi maps `idempotent` and `retryable` to
`replay:"safe"`. It maps `requiresManualResolution` to `safe` when durable pending is enabled
and `unsafe` when pending is disabled. Park tools keep `replay:"safe"` and are exempt. In
`startAttempt`, `replay:"safe"` sets `resumes`, so nested calls and child tasks are
reattached by key after a restart. An `unsafe` caller does not resume and abandons its nested
work. After a wake, default sequence keys are disallowed and explicit keys are required.
The mapping also governs nested-work reattachment.

**Audit boundary.** [tool-audit.ts](../runtime/src/tool-audit.ts) wraps tool execution and
writes `ToolCallDoc` and `ToolCallIndexDoc` only after the tool returns or throws. A write
failure is ignored. These records do not control replay and cannot serve as the started
record or the write-ahead template.

**Manual branch.** With `replay:"safe"`, the wrapper parks from inside
`execute` using the existing `parkForResolution` pattern. Use a dedicated
`tool_recovery` signal key, separate from the pre-execution approval and result
keys. Derive `tr_<callIdentity>` from the execution record for a `tool_recovery` park.
`acceptsInputKind` accepts
`approve`, `reject`, and control-plane `error` for this kind and route them to its signal key.
Check the attempt marker before reading the recovery signal. `readSignal` can return
the same durable decision after a crash. With pending disabled, `replay:"unsafe"` settles
a tool error with `code:"interrupted"` without entering the wrapper.
[`parkForResolution`](../runtime/src/pending.ts#L583-L587)
[`readSignal`](../runtime/src/pending.ts#L606)
[`pendingFromRecord`](../runtime/src/pending.ts#L316-L330)
[Signal dispatch](../runtime/src/pending.ts#L503-L522)
[`acceptsInputKind`](../runtime/src/pending.ts#L546-L557)

**Key stability.** [Pi tool context](../runtime/src/adapters/pi-durable/tool-context.ts)
uses the first durable input's request ID and persisted tenant and agent IDs, plus the
conversation aggregate mapping. The execution record allocates `callIdentity` at start and
uses it as the final input to #180's SHA-256 derivation. Recovery reads the stored identity
and key. The MCP bridge sends the stored key in
`_meta["io.github.ai-hermes.vela/idempotencyKey"]` and the `Idempotency-Key` header.

**Storage and startup.** Pi's durable `ToolTask` `execute` checkpoint is the
authoritative started intent and its terminal transcript result as the authoritative result.
The wrapper commits a conversation-scoped Vela execution record in PostgreSQL before the body, with
the Pi task ID, policy, effective arguments, key, and recovery-attempt marker. As soon as
the body returns or throws, commit its tool result to the Vela record as settled before the
wrapper returns to Pi. If a crash leaves Vela settled before Pi commits its result and Pi
re-enters the wrapper, state 3 returns the stored result through normal Pi finalization.
Treat `ToolCallDoc` as a projection only.

Vela repairs missed transitions in a startup sweep under the harness lease, after opening
the harness and before resuming its scheduler. The sweep matches started-only records to
committed Pi results by task identity and copies those results into settled records
idempotently. This includes nested results retained by their caller. The sweep marks records for
pruned `ToolTask`s as `abandoned` and excludes them from recovery.
Surviving tasks without committed results follow the recovery policy.
A terminal `ToolTask` never enters `execute` again, and pi-durable 1.8.0 runs `afterTool`
before the result commit (`dist/harness/tool.js` lines 416–417 and 786–788).
[Harness startup](../runtime/src/runtime.ts#L822-L848)

#### OpenAI Agents

**Write-ahead execution.** The table above describes the baseline. Local tools and
`publish_artifact` commit a started record before the body and a result before writing
`tools.jsonl`. A failed start commit prevents the body from running. The adapter
checkpoints `RunState` on `tool_call_output_item`, `message_output_item`, and
`handoff_output_item` events. All three occur after the tool output exists.

**SDK 0.24.0 [Chat Completions streaming probe](../runtime/test/openai-agents-run-state.test.ts).**

- The consumer can serialize `RunState` at `tool_call_item` before the body starts. The SDK
  does not await the commit. Restore has no original result slot and reissues the model turn.
- A parked approval preserves its original result slot. After approval, the next model
  request receives the tool result under the original call ID.
- An omitted provider ID becomes an empty `callId`. The SDK rejects it before dispatch
  with `ModelBehaviorError`, so the adapter creates neither a record nor a #180 key.

**Result-slot requirement and orphan handling.** An original result slot requires the
original call item in the restored `RunState`'s generated items or interruptions, with an
SDK path that can dispatch that call or accept its result. A synthetic call/result pair
staged with `addInput` is model input and confers no original result slot. Before dispatch,
scan started-only execution records for original slots. Each call ID has its own invocation
identity, key, and pending ID.

When the original result slot exists, recovery can use it:

- `requiresManualResolution` uses the single `tr_<callIdentity>` pending when pending is enabled
  and the marker is `0`. Its wire `callId` retains the provider ID for tool history correlation.
  The pre-resume check enforces the marker before the SDK can dispatch
  the tool. With the marker at `1` and no committed result, recovery injects a tool
  error with `code:"interrupted"` into the exact slot and resumes. `reject` and `expired`
  likewise inject their error results and continue the run under v2 §4.2.
- `retryable` auto-reruns only when the saved `RunState` still references the stored call ID
  and the persisted key is available. The adapter must be able to return or inject the
  result into that slot. A missing key routes to the manual policy.
- `idempotent` reruns only the stored invocation with the persisted effective arguments and
  only when the adapter can return or inject its result into the saved call slot.

When there is no original result slot, the started record is an orphan. No orphan gets a
`tr_` pending. Use the stricter of its stored and current policies:

- `idempotent`: mark the invocation `abandoned`. Restore `RunState` and allow it to
  reissue the model turn. Any new call ID identifies a new invocation.
- `retryable` and `requiresManualResolution`: fail closed for the original invocation.
  Suppress its tool body and any replay of the interrupted model turn for this call.
  A replacement call ID cannot use the original invocation's deduplication key.

**Pending decisions still to deliver.** Include every registered pending in the submission,
of any kind, that awaits resolution or application of a saved decision. This includes
Vela-managed `tool_recovery` entries awaiting a decision or application of an approval,
even without an SDK interruption for that pending. Match SDK-backed entries by
`(kind, callId)` and include SDK interruptions newly registered during restore. Register
those interruptions before testing for degradation. Exclude already applied decisions
even if active checkpoint updates retain their entries in `checkpoint.pending`.
[`persistActiveCheckpoint`](../runtime/src/adapters/openai-agents/adapter.ts#L1158-L1171)
[Registration during restore](../runtime/src/adapters/openai-agents/adapter.ts#L1997-L2035)

Wait for all unresolved entries in this set under §4.1, including `/input` after sleep and wake
(§4.7). Resume the original `RunState` and deliver each decision under §4.2 through its SDK
or Vela handling path. Approvals use their normal execution or result path. Rejection and
`error {code:"expired"}` reach the next model request as tool errors. Stage a tool error with
`code:"interrupted"` for each fail-closed orphan in the same resume when the SDK accepts
the synthetic input.

The mixed checkpoint case with native SDK interruptions is defensive under the current
scheduling. Vela uses the SDK's default `toolUseBehavior`. The adapter drains the current
stream before registering interruptions and waits for all decisions before scheduling resume.
[Agent configuration](../runtime/src/adapters/openai-agents/adapter.ts#L1039-L1048)
[Pending registration](../runtime/src/adapters/openai-agents/adapter.ts#L1756-L1825)
[Resume gate](../runtime/src/adapters/openai-agents/adapter.ts#L2381-L2386)

For an orphan whose original call item is missing, rebuild that item from its durable
call ID, tool name, and original model arguments. Stage it together with a
`function_call_result` carrying the same call ID using `RunState.addInput(...)` after
restoring the waiting checkpoint. This adds transcript items to the next model request
without scheduling the orphan's tool. Persist the staged pair with the checkpoint and
check staged input and restored history by call ID to avoid duplicate delivery. Responses
serializes the result as `function_call_output`. Chat Completions uses a `tool` message.

`addInput` can throw `UserError` in a terminal state, with no active or remaining model turn,
while an accepted response awaits local processing, or when `toolUseBehavior` may
end the run. If it throws while decisions are still owed, discard the synthetic input
and use ordinary SDK resume to deliver the legitimate decisions in the next model request.
The orphan stays fail-closed and its tool body is never dispatched. If the SDK or provider
reports a missing-pair error after the decisions are delivered, use normal error finalization.
Persist runtime record `status:"error"` and its reason. The shared HTTP projection
continues to expose terminal errors as `status:"unanswered"` with the reason.
[SDK guard](https://github.com/openai/openai-agents-js/blob/3f3d0a6880e666a9232229eb7d3efd54d513e417/packages/agents-core/src/runState.ts#L3456-L3510)
[Runtime error finalization](../runtime/src/adapters/openai-agents/adapter.ts#L2097-L2112)
[HTTP submission mapping](../runtime/src/adapters/openai-agents/framework-adapter.ts#L128-L175)

The pinned OpenAI Agents SDK 0.24.0 was verified with a streamed fake model. A checkpoint
with three registered tool approvals and no orphan call item was serialized and restored.
After approve, reject, and expiry decisions and a staged orphan call/result pair, the
resumed model request contained all four results. Only the approved tool body ran. Both
SDK converters serialized the original orphan call ID and the synthetic error. A separate
fixture used a function-valued `toolUseBehavior` that continued the model turn. Its
`addInput` call threw `UserError`, and ordinary resume delivered approve, reject, and
expiry and finished the run.
[Vela waiting checkpoint](../runtime/src/adapters/openai-agents/adapter.ts#L1189-L1205)
[Vela restore and decisions](../runtime/src/adapters/openai-agents/adapter.ts#L1980-L2014)
[SDK version](../runtime/package-lock.json#L1061-L1079)
[SDK turn input](https://github.com/openai/openai-agents-js/blob/3f3d0a6880e666a9232229eb7d3efd54d513e417/packages/agents-core/src/runner/turnPreparation.ts#L207-L250)
[Responses converter](https://github.com/openai/openai-agents-js/blob/3f3d0a6880e666a9232229eb7d3efd54d513e417/packages/agents-openai/src/openaiResponsesConverter.ts#L1050-L1098)
[Chat Completions converter](https://github.com/openai/openai-agents-js/blob/3f3d0a6880e666a9232229eb7d3efd54d513e417/packages/agents-openai/src/openaiChatCompletionsConverter.ts#L511-L582)

**Degradation with no active pending.** If the pre-resume scan finds any fail-closed
orphan and no pending in the set defined above, degrade the entire submission before
dispatch. A `tr_<callId>` that has yet to be registered in the same scan does not enter
that set. Degradation takes precedence over creating that pending, `idempotent` orphan
reissue, and recovery of calls with original slots. It avoids prompting the model to repeat
an intent whose effects are unknown. The submission record is `interrupted` in
legacy mode and `unanswered` with pending enabled. Both expose HTTP
`status:"unanswered"` with the degradation reason. Tool errors carry
`code:"interrupted"`. Under v2 §4.1, `state:"interrupted"` describes a nonterminal run
that is only waiting.
[Degraded record](../runtime/src/adapters/openai-agents/adapter.ts#L1323-L1344)

The model may reissue the same intent under a new call ID. That new call is a distinct
invocation and must not share the orphan's key, started record, or pending ID.
Recovery reuses the #180 key persisted with the started record and never recomputes it from
a replacement model call ID. When a result slot exists and the model later chooses a new
call ID, that is a new model decision with a new invocation. The adapter does not reissue
the model turn as part of recovery.

**Storage.** The adapter keeps a durable per-submission execution record at
`VELA_STATE_DIR/openai-agents/<conversationId>/runs/<submissionId>.tool-executions.json`.
Write it with the existing atomic temp-file, `fsync`, and rename helpers before `run()`
executes the body. Record `callId`, tool name, effective arguments, policy, #180 key when
present, `startedAt`, the original model call descriptor, and both attempt counters before
execution. Persist the settled result afterward. Keep `tools.jsonl` as the retained
history projection and `RunState` as SDK state. Recovery checks the execution record,
the saved call slot, and retained history. A settled result prevents a rerun and can
repair a missing `tools.jsonl` projection without executing the body.

The record includes `requestId` and fingerprints agent name, tool name, and the digest
of canonical original arguments. At the first started write for a fingerprint, the adapter
persists the first free `callIdentity` in the submission from `callId`, `callId#2`, `callId#3`,
and so on. Provider IDs `x`, `x`, `x#2` with distinct fingerprints get `x`, `x#2`, `x#2#2`.
Matching fingerprints reuse the stored identity and #180 key.

**Recovery entry points.** Durable resume and legacy `wake()` scan the execution journal
before SDK dispatch. A matching retained result can repair a failed journal settle even
for suffixed call identities. The adapter repairs missing tool history from a settled
journal result. The journal and recovery scan supply replay results to both local and
artifact tools through their shared execution sink.

SDK 0.24.0 rejects reuse of a call ID for different arguments by the same agent during a run.
For restored checkpoints, an SDK output settles a journal entry only when its paired
call in the SDK's completion evidence matches the original invocation fingerprint.

The built-in adapter has no `retryable` registration with verified downstream key delivery.
It falls back to manual resolution for a stored `retryable` record with a result slot.
Reruns use the persisted effective arguments and key. The counters are committed before
the body starts, including when the process previously stopped between the commit and body.

**Storage limits.**
The file store assumes one writer process, and `compareAndSwapCheckpoint` is serialized by an
in-process lock only. Multiple processes require a transactional store. Directory fsync is
best effort, so the guarantee covers process crashes rather than power loss. This adapter has
no MCP transport.

#### LangGraph

**Checkpoint measurement.** The pinned versions are LangGraph **1.3.5** and
`langgraph-checkpoint` **4.4.1**. In an agent → tools probe using
[`StateStoreCheckpointSaver`](../sdk/python/vela_langgraph_adapter/checkpoint.py) and
[`FileStateStore`](../sdk/python/vela_runtime_sdk/store.py), a saver reopened from disk
at tool-node entry could read the provider call ID from the prior agent-step checkpoint.
A `started` marker returned by the tools node first appeared on disk after that node
returned. With this graph shape, `durability="sync"` saves the original result slot
before tool dispatch, and a separate write is required for the started record.
[adapter.py](../sdk/python/vela_langgraph_adapter/adapter.py) invokes the graph with
`durability="sync"` on both submit and resume.

**Write-ahead record.** Before the local tool or artifact publisher runs,
[`graph.py`](../sdk/python/vela_langgraph_adapter/graph.py) commits a self-contained
`tool_executions` record keyed by submission and `callIdentity`. The first write takes
the first unoccupied value among `callId`, `callId#2`, `callId#3`, and so on. The fingerprint
includes the saved ID of each model step's message, the call position, provider call ID,
tool name and original arguments. Re-entry looks up that fingerprint. The provider call ID
stays in the model result slot and retained history.
The record stores the request ID, effective arguments after approval, policy, #180 key
derived from `callIdentity` when available, and both attempt counters. If the started commit fails,
the graph aborts before the tool body. The tools node rejects a missing provider call ID
before registering pending inputs or dispatching any tool in that batch.

On normal tool completion, the adapter commits the status, model-visible result and bounded
`ToolCallRecord`, then writes the `tools` history projection. A re-entry with a committed
result reuses the model-visible output and fills a missing history projection. An
existing history entry is reused. Cooperative cancellation or shutdown can leave a started-only
entry and an aborted history row.
`FileStateStore` uses a temp file, `fsync` and `os.replace` per key. Graph checkpoints
live in `langgraph_checkpoints`. The writes to the three namespaces commit independently.

**Recovery behavior.** On file-backed restart, the adapter restores unresolved pending
entries or reconciles execution records with the saved tools step. It resumes from the
checkpoint with `Command(resume=...)` for a saved interrupt or a continuation of the saved
step for a direct call. A stale mid-model run settles `unanswered` with `reason:"shutdown"`.
A started-only record without its original result slot is ineligible for dispatch or recovery
approval. With no legitimate pending for the saved step, this settles `unanswered` with
`reason:"error"`. Decisions for other calls with saved slots still reach the model.

**Recovery branches.** The tools node reuses the saved provider call ID, effective arguments,
and #180 key. It replays committed results and applies the stricter of the stored and current
policies to started-only records. Automatic reruns persist their count before dispatch and
stop after four reruns. Current built-ins have no verified `retryable` key delivery path.
Manual recovery uses `tr_<callIdentity>` as the pending ID and the original provider ID as
its wire `callId`. Decisions match the saved call occurrence and pending kind, so an
earlier `tool_approval` cannot authorize a recovery rerun. A recovery approval with edited
arguments returns `400`. A successful recovery approval commits `recoveryAttempts: 1`
before dispatch. A subsequent interruption, or manual recovery with pending disabled,
returns a tool error with `code:"interrupted"` in the original slot. A saved rejection or
timeout returns its tool error in that slot. `MemoryStateStore` reports `durableResume:false`.
Directory fsync is best effort, so the guarantee covers process crashes. This adapter has
no MCP transport.

**Process-crash evidence.** The Python tests start separate processes with the same
file store and send `SIGKILL` at tool entry after recording each body invocation in a
separate file. They cover an approved `tool_approval` followed by manual recovery, a
second crash during the recovery attempt, and the five-attempt automatic cutoff. They
also check that the tool response reaches the original provider result slot, including
when its provider call ID had already been used by a previous invocation. The
`retryable` tests inject a fixture policy and verify key reuse, missing-key fallback,
and fallback when the current tool no longer declares verified key delivery.

### Follow-up PR plan and validation

After the design is approved, land the additive v2 §4.1 `tool_recovery` one-row entry, the
pending-kind mapping in [docs/api-contract.md](api-contract.md), the control-plane wait
handling, and the Console changes in a separate follow-up PR. The Console changes include
`PendingInputKind` in [console/src/api/types.ts](../console/src/api/types.ts), the pending
helper functions in [console/src/lib/pendingInputs.ts](../console/src/lib/pendingInputs.ts),
the recovery card in
[PendingInputsPanel.tsx](../console/src/components/PendingInputsPanel.tsx), and focused
tests. The design change itself does not modify v2, the API contract, or Console code.

The original plan of one PR per adapter with a 500-line limit is a scheduling recommendation,
not a design invariant. Each adapter should use two PRs under that limit, with evidence and
durable recording first and recovery branches second:

- **Pi-durable:** one PR for the durable execution record and migration, then one PR for the
  recovery branches, park and wake integration, startup repair, and tests. The Pi harness
  measurement is already recorded in this design.
- **OpenAI Agents:** one PR to measure `tool_call_item` checkpointing and result-slot
  behavior and add the durable execution record, then one PR for recovery branches, orphan
  handling, and tests.
- **LangGraph:** one PR for the `durability="sync"` measurement, `tool_executions`
  records, and missing-ID validation, then one PR for recovery branches, orphan result-slot
  handling, and tests.

This split deviates from the original one-PR-per-adapter plan only as a scheduling
recommendation and does not change the contract.

Each adapter PR adds focused tests for all three recovery branches, an existing settled
result that must not rerun, a failed started commit that must prevent the body from running,
the started-before-body false-positive window, key stability across recovery, and the
pending-disabled tool error branch. A `retryable` test with a missing key must verify
the manual fallback, and a `requiresManualResolution` test must verify that the body does not
run before `/input`. Each adapter also adds the H3 regression case: an approved
`tool_approval`, a crash in the middle of the body, a `tr_` recovery pending, and a second
`approve`. The test asserts that recovery does not execute the body before the second
`approve`, that `tr_<callId>` does not collide with the earlier `pi_` pending ID or produce a
duplicate pending on retry, and that the second `approve` reuses the persisted key and
effective arguments. Leave the original approval in storage across restart and verify that
it cannot resolve the `tool_recovery` pending with the same call ID. The second `approve`
explicitly authorizes another attempt and may repeat a manual tool's effects.

Each adapter also tests two crashes for the same manual invocation. Crash the first body
before its result commits, restore it, and approve its single `tr_<callId>`. Crash the
approved rerun after the attempt marker commits and the body starts, before any result
commits. On the second restart, assert that the saved approval is still present, the body
count stays at two, no new pending appears, and a tool error with `code:"interrupted"`
reaches the original slot so the run continues.

- **Pi-durable:** exercise the repeated park wake and the separate recovery signal. Also
  cover Vela settled before Pi commits, startup repair from a committed Pi result, and
  marking records for pruned tasks as abandoned.
- **OpenAI Agents:** restore a `RunState` with the original slot and saved approval for
  the two-crash case. Test that an `idempotent` orphan is abandoned and model reissue can
  produce a distinct invocation. For each fail-closed policy, inject a constructed mixed
  checkpoint with a started-only orphan and an already applied historical decision.
  Exercise SDK interruptions, including one newly registered during restore, and
  Vela-managed recovery pendings, including an undecided entry, an approval awaiting
  application, and a persisted rejection awaiting application. Restore the rejection as a
  tool error in the original result slot without rerunning the tool or registering a new
  recovery pending for that call. Exercise sleep, wake and `/input`. Verify historical
  entries do not participate and the pending results and synthetic error reach the model
  with zero orphan body executions.
  Restart after staging and verify the call still classifies as an orphan and the
  resume does not queue a duplicate pair.
  Inject `addInput` `UserError` to verify ordinary resume delivers the pending decisions.
  A subsequent missing-pair failure must record `error` with its reason. The SDK probe
  covers ordinary resume after `UserError`. Adapter-level checkpoint injection remains
  untested in this design PR. With only historical pending entries, test fail-closed
  degradation taking precedence over a yet-to-be-registered `tr_<callId>`, reissue for an
  `idempotent` orphan, or dispatch for a call with an original slot. Check record
  `interrupted` in legacy mode, `unanswered` with pending enabled, and HTTP
  `status:"unanswered"` with the reason.
- **LangGraph:** re-enter the tools node from the saved interrupt and decision for the
  two-crash case. Cover entering the saved tools node for all three policies, sync durability
  or the self-contained execution record, and the missing provider call ID path.

OpenAI Agents and LangGraph also test the automatic rerun cutoff. Inject crashes through
five interrupted attempts. The next restore must return `code:"interrupted"` in the
original slot and continue the run with the body count still at five.

The runtime validation commands are `npm run build && npm run typecheck && npm test`. Python
validation runs `python3 -m compileall -q vela_runtime_sdk vela_langgraph_adapter` and
`python3 -m unittest discover -s tests -v` with the standard library. It repeats the
`unittest` command in a venv with `requirements-langgraph.txt` installed. Capabilities must
reflect measured behavior. v2 has no tool-recovery capability key today. This design adds
none. After the step-3 TCK measures recovery, an optional additive capability flag can be
considered separately.

Excluded from this design and its follow-up adapter PRs are #184 itself (tracked by design
PR #195), the kill-process TCK in issue #178 step 3, exactly-once delivery, code or migration
changes for this design PR, protocol semantic changes, and unrelated refactors. The #180
SHA-256 derivation and Pi MCP forwarding remain unchanged. #195/#184 are the source for
persisted submission identity and are implemented separately.

### Design decisions

1. The wire representation is additive `tool_recovery` resolved with `approve`
   and `reject`, with an independent `tr_` pending ID namespace. Pi uses
   `tr_<callIdentity>`. At the first execution-record write, Pi selects the first unoccupied
   candidate among `callId`, `callId#2`, `callId#3`, and so on in that submission.
   It writes the chosen identity and the #180 key derived from it in the same transaction,
   with a unique constraint on the submission and identity. For example, raw IDs
   `reused-id`, `reused-id`, and `reused-id#2` allocate `reused-id`, `reused-id#2`, and
   `reused-id#2#2`. Recovery reuses the stored values. Each call gets at most one recovery pending.
   A crash during the approved rerun
   settles a tool error with `code:"interrupted"` without a second pending. The additive §4.1
   entry and the tenant API, control-plane, and Console changes are a separate follow-up PR.
2. `approve` authorizes one rerun with the persisted effective arguments and the same
   persisted #180 key when one exists. The adapter commits `recoveryAttempts: 1` before
   entering the body. If the attempt is interrupted, recovery settles a tool error with
   `code:"interrupted"` in the original slot and the run continues. An `approve` with edited
   arguments returns `400`. `reject` and timeout return a tool error to the model and the
   run continues.
3. **Maintainer signed off.** OpenAI Agents registers a recovery pending only for a call
   with its original result slot. It marks `idempotent` orphans `abandoned` and allows model
   reissue. For `retryable` or `requiresManualResolution` orphans, fail closed at the
   invocation. Pending entries of any kind awaiting resolution or application take
   priority, including registered `tool_recovery` entries and SDK interruptions registered
   during restore. Wait for those decisions and deliver them even if the SDK rejects the
   synthetic `code:"interrupted"` result. With none of these pending entries, a fail-closed
   orphan degrades the submission before dispatching other recovery work or registering
   a new `tr_<callId>` in the same scan.
4. The v2 §4.1 8 KiB `arguments` limit applies unchanged. Oversized arguments produce an
   `arguments_too_large` error and no pending.
5. With pending disabled, `requiresManualResolution` settles a tool error with
   `code:"interrupted"` in its original result slot. OpenAI Agents orphans follow decision 3.
6. **Maintainer signed off.** The built-in table sets `read`, `tool_search`, `codemode`, and
   `publish_artifact` to `idempotent`, `write`, `edit`, and `bash` to
   `requiresManualResolution`, and exempts the park tools. Undeclared tools default to
   `requiresManualResolution`. On a stored/current
   conflict, the stricter value wins in the order `idempotent`, `retryable`,
   `requiresManualResolution`. `retryable` is limited to tools with a verified key delivery
   path. Reject invalid declarations at registration. Pi maps `idempotent`/`retryable` to
   `replay:"safe"` and `requiresManualResolution` to `safe` with pending enabled or `unsafe`
   with pending disabled. `safe` reattaches nested calls and child tasks by key.
   `unsafe` abandons them.
7. MCP hints are ignored by default. A trusted allowlist may map to `idempotent`, never to
   `retryable`. This mapping is deferred.

### Evidence and follow-ups before implementation

1. Approve and land the separate additive v2 §4.1 `tool_recovery` one-row PR with the
   [api-contract.md](api-contract.md) mapping, control-plane wait handling, and Console
   `PendingInputKind`, pending helpers, recovery card, and tests.
2. The [OpenAI Agents SDK 0.24.0 probe](../runtime/test/openai-agents-run-state.test.ts)
   verified that a `tool_call_item` snapshot can be serialized before dispatch but restores
   without the original result slot. A parked approval retains that slot. Apply decision 3
   when the future pre-resume scan finds no original slot. The separate synthetic orphan
   result probe verified delivery while resuming existing pending decisions.
3. LangGraph must verify `durability="sync"` or the self-contained execution record and
   reconciliation path. A missing provider call ID must remain an error and cannot share a
   recovery identity.
4. Use the persisted `tenantId`/`agentId` delivered by #184. Keep the environment-variable
   compatibility fallback for submissions without stored identity.
5. Decide after the step-3 TCK whether an optional additive tool-recovery capability flag is
   warranted. No capability key is added now.
