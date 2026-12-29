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
| **Pi · tools** | Committed tool results stay in the transcript. Parked calls can continue on input. Retained history is bounded. | The harness records execution intent before the tool body. After intent, an unfinished call is retried only if both saved and current replay policy are `safe` and the restart limit permits it. Otherwise it settles with an interrupted or restart-limit error. The shipped coding tool factories, including `bash`, default to `unsafe`. Audit records are written after the tool returns or throws and can be upserted for the same task. They do not control replay or count executions. [P1](#p1-pi-run-and-tool-recovery) |
| **Pi · workspace and artifacts** | Existing workspace files remain on the same volume. An explicitly published artifact retains its PostgreSQL metadata and private copy if both stores survive. | Workspace writes are outside the harness checkpoint. A file may already be changed when the tool reports interruption. `publish_artifact` memoizes an ID before copying and uses a durable invocation record keyed by conversation, task and call. Replaying the same identity can reuse the published record or retry the copy at the same private path before metadata commits. [A1](#a1-workspace-and-artifacts) |
| **Pi · external effects** | Effects that already happened remain in the external system. | The MCP bridge explicitly declares `replay:"unsafe"`. After execution intent, the harness does not re-invoke the interrupted unsafe call on recovery. The remote operation may have happened, partially happened or never been sent. That is at-most-once **automatic execution of that tool body after intent**, with an uncertain remote outcome. A fresh model-issued call can repeat the operation. [P1](#p1-pi-run-and-tool-recovery), [X1](#x1-external-effects-and-idempotency) |
| **OpenAI Agents · LLM** | Completed submissions and persisted session history can be read back. A waiting checkpoint resumes on input with pending enabled. | Best-effort restore starts from saved SDK `RunState`, including checkpoints at tool, message and handoff output boundaries. A model call in progress can be issued again. The SDK does not resume the live stream. Missing or unrestorable state is recorded as `interrupted` with an error in legacy mode and `unanswered` with an error in pending-enabled mode. Both map to `unanswered` with a `reason` in the shared HTTP envelope. [O1](#o1-openai-agents-run-and-tool-recovery) |
| **OpenAI Agents · tools** | Settled tool history survives in the file store. | A restored checkpoint can already include the tool output. If the SDK dispatches the call again, the adapter can return a retained `done` or `error` result for the same submission and `callId`, bypassing the body. If recovery dispatches a call whose output and settled record are both missing, the body can execute again. This includes the window after an effect but before result persistence. [O1](#o1-openai-agents-run-and-tool-recovery) |
| **OpenAI Agents · workspace and artifacts** | Existing workspace files remain on the same volume. Artifact metadata is stored separately from `RunState`, and bytes are served from the private artifact directory. | `RunState` neither rolls back workspace writes nor captures files. `publish_artifact` derives its identity from submission and tool call ID. It can reuse committed artifact metadata even if tool history is missing. A retry before metadata commits can copy again to the same private path. [A1](#a1-workspace-and-artifacts) |
| **OpenAI Agents · external effects** | A saved result can be reported after restart. The external system owns the effect. | If recovery re-dispatches a tool without a matching retained result, its side effects can be attempted again. This is at-least-once replay risk when recovery re-executes the tool. A failed restore or interrupted attempt can also leave the outcome unknown. [O1](#o1-openai-agents-run-and-tool-recovery), [X1](#x1-external-effects-and-idempotency) |
| **LangGraph · LLM** | A completed answer survives in file state. A saved graph interrupt preserves prior graph state and allows the next model turn after `/input`. | The checkpointer stores graph state between steps. The adapter does not generally continue a non-pending active run from its latest graph checkpoint. It settles the stale run `unanswered` with `reason:"shutdown"`. For a pending checkpoint in `ready_to_resume` or `resuming`, startup schedules `Command(resume=...)` against the saved graph. The model operation in progress cannot be reattached. [L1](#l1-langgraph-run-and-tool-recovery) |
| **LangGraph · tools** | File-backed tool records survive. On resume from a saved interrupt, the tools node uses the persisted decisions and can execute approved tools. | Ordinary stale runs are settled as above. A resumed tools node can enter its execution path again if recovery returns to that node. The adapter writes ordinary tool history after execution and does not consult it as a general replay guard. File-backed history is not an execution count. [L1](#l1-langgraph-run-and-tool-recovery) |
| **LangGraph · workspace and artifacts** | Existing workspace files remain on the same volume. File-backed artifact metadata and private bytes survive independently of the graph checkpoint. | There is no workspace rollback. `publish_artifact` deduplicates committed metadata for the same submission and call ID, and the tool recorder deduplicates that publish entry. An unfinished copy can be attempted again, subject to graph recovery reaching the tool. [A1](#a1-workspace-and-artifacts) |
| **LangGraph · external effects** | A retained result or a pending decision survives on the file store. The external system owns the effect. | Failure to resume an ordinary run leaves any command's effect uncertain. A pending-resume path that re-enters a tool body can repeat its effects. Neither path provides downstream deduplication. [L1](#l1-langgraph-run-and-tool-recovery), [X1](#x1-external-effects-and-idempotency) |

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
  [Vela coding registry](../runtime/src/tools.ts) preserves the factory replay policies.
  The [MCP registration](../runtime/src/mcp.ts) sets `unsafe`.
  [Tool audit](../runtime/src/tool-audit.ts) runs around execution and persists a bounded
  record after a result or throw. The MCP interruption behavior above follows from that
  registration and the pinned harness implementation. The restart tests do not kill an
  in-flight MCP request or observe whether its server applied a mutation.
- [`pending-pi.test.ts`](../runtime/test/pending-pi.test.ts) sends `SIGKILL` while a
  `call_agent` input is pending on real PostgreSQL, waits for lease expiry, relaunches,
  verifies identical `pendingInputs`, and completes on `/input`. Across the three adapters,
  [TCK group 5](../tck/test/suspend.test.mjs) compares identical `pendingInputs` after
  sleep, clean process restart and wake. It resolves an approved `bash` and verifies the
  answer and retained tool result. It has no side-effect counter. The
  [restart helper](../tck/lib/runtime-process.mjs) starts shutdown with `SIGTERM`.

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
  append at the tested post-tool boundary. They do not cover a kill before the tool result
  is persisted. See the [checkpoint and restore code](../runtime/src/adapters/openai-agents/adapter.ts)
  and [local tool replay guard](../runtime/src/adapters/openai-agents/tools.ts).

### L1. LangGraph run and tool recovery

- [`test_langgraph_adapter.py`](../sdk/python/tests/test_langgraph_adapter.py)
  `test_pending_survives_restart_and_resumes` closes and reopens file state, verifies the
  parked approval, and checks its call ID, the tool body's derived key, and the answer and
  tool output after `/input`. TCK group 5
  covers a clean process restart. The Python suite also exercises graceful shutdown during
  `bash` and checks `unanswered`/`shutdown`, an `aborted` tool record and no delayed file write.
- The active-run degradation and `ready_to_resume`/`resuming` startup paths are described
  from [`_restore_nonterminal_locked`](../sdk/python/vela_langgraph_adapter/adapter.py).
  The [graph code](../sdk/python/vela_langgraph_adapter/graph.py) places `interrupt()` before
  the tools node executes its plan and persists tool history separately. The clean-restart
  and graceful shutdown cases do not measure hard-kill behavior or count duplicate
  executions during recovery.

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

The tool execution context exposes an idempotency key scoped to the runtime's tenant and
agent (v2 §11). Set `VELA_TENANT_ID` and `VELA_AGENT_ID` in the runtime environment to the
tenant and agent IDs of its binding. Use the same IDs across restarts and for dedicated
Actors of the same agent. The runtime takes these values from operator configuration.
The key is the lowercase hex SHA-256 of the compact UTF-8 JSON array
`[tenantId, agentId, aggregateId, requestId, toolCallId]`. An unavailable aggregate is
encoded as `null`. The known default aggregate is encoded as `"default"`. Read it through
[`currentToolContext()`](../runtime/src/tool-context.ts) in the Node runtime or
[`current_tool_context()`](../sdk/python/vela_langgraph_adapter/tool_context.py) in LangGraph.
Pi uses the request ID of the first durable input of a harness run and the conversation's
durable aggregate mapping. OpenAI Agents uses the stored submission and the SDK function
call ID. LangGraph uses the stored submission and the ID from the graph's saved model
message. The Node and LangGraph servers log `tool_idempotency_disabled` once at startup
when either binding ID is missing or blank. Tools still execute and omit the key.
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

- Add TCK fault injection while a model request is outstanding and while an
  effectful tool is running. Include a cut after the effect is observable but before
  the tool result is committed, and a cut after the result is committed. Assert model
  request counts and tool or downstream mutation counts independently of status,
  output and history. The Pi deterministic and OpenAI post-tool cases above cover
  particular boundaries. LangGraph still needs hard-kill cases for an ordinary run
  and a run resuming from a decided interrupt.
- Implement the started and settled records and adapter-specific recovery branches in
  [issue #178](https://github.com/ai-hermes/vela/issues/178) before claiming verified
  policy-based recovery. Decide whether `bash` should require manual resolution after an
  interrupted execution or retain each adapter's current policy. Measure what happens when
  recovery reissues a model turn, separately from recovery using the saved invocation ID.

## Tool recovery design for #178

**Status.** This section is the revised design proposal for #178 after review. It records
current adapter behavior and the preferred contract for human approval. It records no final
decision. Implementation waits for human signoff and design merge. It changes no code,
migration, or frozen v1/v2 text. #180 already supplies the stable SHA-256 key and Pi MCP
forwarding. The additive `tool_recovery` one-row entry for v2 §4.1 and the control-plane and
Console work belong in a separate follow-up PR.

### Recovery policy

`recoveryPolicy` is the proposed per-tool declaration. It has one of three mutually exclusive
values.

| Value | Meaning | Recovery when a durable started record exists with no result |
| --- | --- | --- |
| `idempotent` | Repeating the call with the same arguments has no additional effect. | Rerun automatically. Reuse the persisted #180 key when one exists. |
| `retryable` | The downstream operation accepts the persisted stable key and deduplicates it. | Rerun automatically only when the original key was persisted and the tool has a verified path that carries it to the downstream operation. |
| `requiresManualResolution` | The side effect is uncertain and needs a person. | With durable pending enabled, register a `tool_recovery` pending. With pending disabled, settle an `interrupted` error result and do not rerun. |

- When a key exists, every rerun uses the persisted value. `idempotent` is the only automatic
  branch that can rerun without a key.
- `retryable` is restricted to tools that actually deliver the key to the downstream
  operation. Pi MCP calls are eligible because #180 sends `_meta` and `Idempotency-Key`.
  Local `bash` and `write` do not deliver the key and cannot be `retryable`. Registration
  should reject `retryable` without a verified delivery path rather than silently coerce it.
  This enforcement choice is pending signoff.
- The recommended default for an undeclared tool is `requiresManualResolution`, pending
  signoff. If the stored and current policy disagree on recovery, the stricter value wins,
  ordered from least to most strict as `idempotent`, `retryable`,
  `requiresManualResolution`.
- When `VELA_DURABLE_PENDING` is disabled, which is the default in Pi
  [`parseDurablePending`](../runtime/src/pending.ts), OpenAI Agents
  [`resolveDurablePending`](../runtime/src/adapters/openai-agents/config.ts), and LangGraph
  [`LangGraphConfig`](../sdk/python/vela_langgraph_adapter/config.py), `approvals` is not
  declared. Under v2 §4.2 fail-closed and §8, the adapter cannot register a pending.
  `requiresManualResolution` then returns an `interrupted` error result to the model and does
  not rerun. Pi's current `unsafe` recovery already has this shape. OpenAI Agents and
  LangGraph need the same degraded branch when they add started records.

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

**Key identity and #195/#184.** The #180 key remains the SHA-256 of
`[tenantId, agentId, aggregateId, requestId, toolCallId]` recorded above. Tenant and agent
scoping follows v2 §11 isolation. A started record persists the key generated at first
execution, and recovery reuses that value. PR #195 is the design for #184. After the #184
implementation lands, `tenantId` and `agentId` come from the identity persisted with the
submission, with environment variables only as the compatibility fallback. Until then,
runtime environment configuration remains the source. Missing tenant, agent, request, or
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
- The guarantee covers process crashes with the same durable state surviving. It does not
  cover power loss, filesystem loss, or concurrent multi-writer corruption. OpenAI Agents
  [`fsyncDir`](../runtime/src/adapters/openai-agents/store.ts) and Python
  [`FileStateStore`](../sdk/python/vela_runtime_sdk/store.py) directory fsync are best
  effort. Exactly-once remains out of scope.
- A new model-issued call ID is a new invocation. It never inherits the started record,
  pending ID, or key of an older call.

### Built-in `bash` default

**Recommendation.** Set `bash` to `requiresManualResolution` in all three adapters. This is
the recommended default for this revision, pending signoff, and is not implemented by this
change.

The reasons are:

- A shell command can change workspace files, start background processes, and call external
  services. A crash can leave partial effects.
- The #180 key is available through `currentToolContext()` in Node and
  `current_tool_context()` in LangGraph. It is not injected into arbitrary child process
  environments or arbitrary HTTP calls. Pi forwards it to MCP `tools/call` only.
- Re-running a shell command can repeat an effect even with identical arguments.
- v2 §4.2 fail-closed and §8 require holding an uncertain call rather than falling back to an
  unsafe default.

With durable pending enabled, a started-only `bash` call registers a `tool_recovery` pending.
With pending disabled, it settles an `interrupted` error result and does not rerun. Current
behavior differs by adapter. Pi creates `bash` without `replay`, so pi-durable applies
`unsafe`. An interrupted unsafe call settles as an interrupted error and does not rerun.
OpenAI Agents has no started record, so a crash that loses both the output and retained
record can execute `bash` again. LangGraph records started only in memory. A stale
non-pending run becomes `unanswered` with `reason:"shutdown"`, while a resumed tools node can
enter the tool body again.

### Manual resolution branch

#### Preferred additive representation

v2 §4.1 says the kind vocabulary is extensible and unknown kinds are treated as `custom`.
v2 §2 allows additive enum values. The preferred design is to add `tool_recovery` to the
v2 §4.1 kind table with a one-row additive entry in a separate follow-up PR. This PR does not
edit v2. `tool_recovery` uses the existing tenant input kinds `approve` and `reject`. It
avoids overloading `tool_approval` and avoids the undefined tenant `custom` path in §4.3.

Recovery pendings use an independent ID namespace, recommended as `tr_<callId>`, distinct
from existing pre-execution approvals. Those use `pi_<callId>` in OpenAI Agents and
LangGraph and `pi_<task>` in Pi. Reusing `pi_` after an approved call crashes mid-execution
creates a second pending with the same ID, violates the v2 §4.1 submission uniqueness rule,
and hits control-plane wait deduplication such as `request_waits_pending_uq`. The recovery
pending ID must remain stable across restart and unique within the submission.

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
pending, does not truncate, and returns an `arguments_too_large` error to the model.

#### Input mapping and recovery steps

| `/input` kind | Payload | Adapter behavior |
| --- | --- | --- |
| `approve` | `{}` | Rerun the stored original call with the persisted original arguments and the same persisted #180 key when one was recorded. |
| `approve` | `{ "arguments": {...} }` | Return `400`. The recovery path does not accept edited arguments. |
| `reject` | `{ "reason"?: string }` | Return an error result with the reason to the model. |
| `error` | `{ "code": string, "message": string }` | Control-plane internal. Timeout uses `code:"expired"`. |

"Accept an unknown outcome" is expressed as `reject` with a reason. There is no tenant
`result` action because v2 §4.3 reserves `result` for the control plane.

The recovery flow is:

1. On recovery, the adapter finds a durable started record with no result and a
   `requiresManualResolution` policy. It does not invoke the tool body.
2. With pending enabled, the adapter persists the `tool_recovery` pending and ensures no tool
   is executing. `GET /submissions/:id` exposes `state:"interrupted"` and `pendingInputs[]`
   under v2 §4.1. After the control-plane and Console follow-up lands, they render the item.
   With pending disabled, the adapter settles an `interrupted` error result and does not
   create a pending.
3. A person submits `POST /submissions/:id/input` with `idempotencyKey`, `target`, `kind`,
   and `payload`.
4. The runtime validates the request under v2 §4.2. A duplicate
   `(submissionId, idempotencyKey)` returns the original `202` result. The same key with a
   different payload returns `409`. An unknown `target` returns `404`, a kind mismatch
   returns `400`, and a resolved target with a new key returns `409`. `payload` over 256 KiB
   returns `413`. A valid first request returns the `202` receipt defined by v2 §4.2.
5. The runtime resolves the pending item locally. `approve` reruns the stored original call
   with the persisted original arguments and the same persisted key when one exists.
   `reject` returns an error result with the reason to the model. The runtime makes no
   outbound call to the control plane.
6. Control-plane timeout remains owned by the control plane. It resolves the pending item
   with `/input kind:"error"` and `code:"expired"` under v2 §4.2.

#### Control-plane and Console follow-up

The additive v2 §4.1 one-row entry and the control-plane and Console changes belong in a
separate follow-up PR. Without those changes, an unknown `tool_recovery` kind degrades to a
read-only wait and expires into an error.

- `InputKindMatchesWait` in [domain/waits.go](../control-plane/internal/domain/waits.go)
  must accept `approve` and `reject` for `tool_recovery`. It currently returns `false` for
  unknown kinds. Its callers in [policy.go](../control-plane/internal/api/policy.go) and
  [input.go](../control-plane/internal/store/input.go) inherit that mapping.
- `isCallbackWaitKind` in [store/waits.go](../control-plane/internal/store/waits.go) must
  send callbacks for `tool_recovery`.
- Console needs a recovery card with approve and reject actions. Unknown kinds render
  read-only today.

### Adapter execution and recovery boundaries

This table summarizes current code. Proposed changes are listed after it and are not
implemented.

| Adapter | Started record today | Result record today | Durable write before side effect today | Existing result prevents rerun today |
| --- | --- | --- | --- | --- |
| Pi-durable | Durable `ToolTask` checkpoint with `phase:"execute"`, arguments, and replay policy in PostgreSQL | Terminal tool result in the Pi transcript and task state. `ToolCallDoc` is a post-settlement audit projection. | Yes for Pi's checkpoint. The Vela execution record is proposed. | Yes. A committed tool result is reused. |
| OpenAI Agents | None. `startedAt` stays in memory. `RunState` checkpoints occur after tool, message, and handoff output items. | `ToolCallRecord` in `tools.jsonl` and SDK `RunState` in `runs/<id>.checkpoint.json` or legacy `runs/<id>.state.json`. | No. | Yes when a retained `done` or `error` record exists. A crash before the output and record can rerun the body. |
| LangGraph | None. `_start_tool` updates in-memory `run.tools` only. | `ToolCallRecord` in the `StateStore` `tools` namespace. LangGraph graph state is in `langgraph_checkpoints`. | No. | Not guaranteed for ordinary tools. Only `publish_artifact` deduplicates by submission and call ID. A pending resume can re-enter the tools node. |

#### Pi-durable

**Current execution and recovery.** The coding tool factories in
[tools.ts](../runtime/src/tools.ts) do not set `replay`, so pi-durable applies `unsafe`. The
MCP bridge explicitly sets `replay:"unsafe"` and drops server annotations.
`publish_artifact`, `call_agent`, and `wait_for_event` set `replay:"safe"`. In
`@earendil-works/pi-durable@1.8.0`, `dist/harness/tool.js` commits
`{ phase: "execute", arguments, replay }` through `commitIntent` before calling the tool
body. On recovery, the `execute` phase reruns only when both the saved and current replay
values are `safe`. Otherwise it settles a `failed` result with code `interrupted` and a
message that the tool may have partially run. A committed terminal `ToolTask` result is
reused and does not rerun.

**Two-commit order.** Pi's checkpoint and the Vela execution record are separate commits.
The proposed order is:

1. Pi's `commitIntent` commits the durable `execute` checkpoint.
2. The Vela wrapper commits the execution record with policy, call ID, arguments, #180 key,
   and started state.
3. Only after both commits succeed does the wrapper invoke the tool body.

A Vela record commit failure aborts before the body. A crash between the two commits or
after the Vela record but before the body is fail-closed. The wrapper must not run the body
without a durable Vela record. Recovery treats a missing Vela record under Pi's `execute`
checkpoint as a started-only ambiguity and applies the policy.

**Audit boundary.** [tool-audit.ts](../runtime/src/tool-audit.ts) wraps tool execution and
writes `ToolCallDoc` and `ToolCallIndexDoc` only after the tool returns or throws. A write
failure is ignored. These records do not control replay and cannot serve as the started
record or the write-ahead template.

**Manual branch and gaps.** With `replay:"safe"`, Pi enters the wrapper on recovery, and the
wrapper can enforce policy and return a durable park for manual resolution. With
`replay:"unsafe"`, Pi settles an interrupted error without calling `tool.execute`. Pending
disabled therefore degrades to that interrupted error. Pending enabled needs a Vela-controlled
recovery path such as `replay:"safe"` plus a wrapper that parks before the body, or an
upstream pi-durable hook. The current extension points do not provide that path yet.

**Key stability.** [Pi tool context](../runtime/src/adapters/pi-durable/tool-context.ts)
uses the first durable input's request ID, the conversation aggregate mapping, and the
durable `api.callId`. A recovered call keeps that ID, so the #180 key stays stable when
`VELA_TENANT_ID`, `VELA_AGENT_ID`, request ID, and call ID are available. The #195 design and
#184 implementation will replace the environment identity with the identity persisted per
submission. The MCP bridge already sends the key in
`_meta["io.github.ai-hermes.vela/idempotencyKey"]` and the `Idempotency-Key` header. The
proposed recovery path stores the key at start and reuses that value on retry.

**Proposed storage and schedule.** Keep Pi's durable `ToolTask` `execute` checkpoint as the
authoritative started intent and its terminal transcript result as the authoritative result.
Add a conversation-scoped Vela execution record in PostgreSQL, committed before the body, for
the policy and key. Transition that record to settled after the Pi result commits. Treat
`ToolCallDoc` as a projection only. The Pi work needs two PRs under the 500-line guideline.
One PR adds the durable execution record and migration. A second PR adds the recovery branch,
park and wake integration, and tests. This split is a scheduling recommendation and does not
change the design contract.

#### OpenAI Agents

**Current execution and recovery.** [tools.ts](../runtime/src/adapters/openai-agents/tools.ts)
`wrap()` records `startedAt` in memory, awaits the tool body, then builds
`CapturedToolCall` and calls `sink.settle`. `settleToolCall` appends the settled
`ToolCallRecord` to `tools.jsonl` through
[store.ts](../runtime/src/adapters/openai-agents/store.ts). There is no durable write before
the body. During execution, [adapter.ts](../runtime/src/adapters/openai-agents/adapter.ts)
checkpoints `RunState` on `tool_call_output_item`, `message_output_item`, and
`handoff_output_item` events. All three occur after the tool output exists.

**Call ID stability and evidence needed.** Nothing is checkpointed between the model response
and tool dispatch. If the process crashes during the only tool call of a turn, the model turn
is reissued and the provider can return a new call ID. The started record is then orphaned,
same-key rerun is impossible, and a manual decision has no call to attach to. Checkpoint-driven
recovery in `open()` also runs only when pending is enabled. Otherwise the legacy `wake()` path
is used. The implementation must first measure whether `RunState` can be checkpointed on
`tool_call_item` before dispatch. Until that is proven, the design does not assume a stable
call ID.

**Conservative orphan handling.** Before resuming `RunState`, the adapter scans durable
execution records for started-only entries. It never binds an orphan record to a new model
call ID. A new call ID is a new invocation with a new key and pending namespace. The adapter
applies the stored policy to the orphan:

- `requiresManualResolution` registers a `tr_<callId>` pending when pending is enabled and
  the call has a unique ID. With pending disabled it returns an `interrupted` error result.
- `retryable` auto-reruns only when the saved `RunState` still references the stored call ID
  and the persisted key is available. Otherwise it follows the manual or interrupted-error
  path.
- `idempotent` reruns only the stored invocation with persisted arguments and key, and only
  when the adapter can persist or inject its result into the resumed run. Otherwise it
  follows the manual or interrupted-error path.

The model may reissue the same intent under a new call ID. That new call is a distinct
invocation and must not share the orphan's key, started record, or pending ID.
Recovery reuses the #180 key persisted with the started record and never recomputes it from
a replacement model call ID.

**Proposed storage.** Add a durable per-submission execution record under the existing state
root, for example
`VELA_STATE_DIR/openai-agents/<conversationId>/runs/<submissionId>.tool-executions.json`.
Write it with the existing atomic temp-file, `fsync`, and rename helpers before `run()`
executes the body. Record `callId`, tool name, arguments, policy, #180 key when present,
`startedAt`, and later the settled result. Keep `tools.jsonl` as the retained history
projection and `RunState` as SDK state. Recovery checks the execution record and retained
history. A settled result prevents a rerun and can repair a missing `tools.jsonl` projection
without executing the body.

**Gaps.** The current adapter has no started record and no pre-resume policy branch. A
`requiresManualResolution` entry must prevent SDK dispatch and create pending before
`RunState` is resumed. `idempotent` and `retryable` need a pre-resume check that uses the
persisted key. The history fallback `${name}:local` is not unique across multiple calls of
the same tool and cannot serve as a recovery identity. A missing SDK call ID omits the #180
key and must not create a recovery pending or share a recovery identity. The adapter must
fail closed. The file store assumes one writer process, and `compareAndSwapCheckpoint` is
serialized by an in-process lock only. Multiple processes require a transactional store.
Directory fsync is best effort, so the guarantee covers process crashes rather than power
loss. This adapter has no MCP transport.

#### LangGraph

**Current execution and recovery.**
[graph.py](../sdk/python/vela_langgraph_adapter/graph.py) calls `adapter._start_tool` before
executing a tool. [adapter.py](../sdk/python/vela_langgraph_adapter/adapter.py)
`_start_tool` updates only the in-memory `run.tools` map. After the body finishes,
`_record_tool_result` writes a bounded `ToolCallRecord` to the `StateStore` `tools`
namespace. [FileStateStore](../sdk/python/vela_runtime_sdk/store.py) uses temp-file, `fsync`,
and `os.replace` for each key. Graph checkpoints live in the separate
`langgraph_checkpoints` namespace through
[checkpoint.py](../sdk/python/vela_langgraph_adapter/checkpoint.py). There is no
cross-namespace transaction.

**Checkpoint durability and missing IDs.** `graph.invoke(...)` is called without a
`durability` argument in `adapter.py`. If the default is `"async"`, the agent-step
checkpoint holding `AIMessage.tool_calls` may not be durable before `tools_node` runs. The
implementation must pass `durability="sync"` or make the execution record self-contained
with call ID, name, and arguments and reconcile it against graph state. The current code
does neither. `call_missing_id` is shared by every call without a provider ID, so it cannot
serve as a recovery identity, pending ID, or key input. Calls without a provider call ID must
be treated as errors and must never share a recovery identity.

**Recovery behavior.** `_restore_nonterminal_locked` restores unresolved pending entries. A
run in `ready_to_resume` or `resuming` with pending schedules `Command(resume=...)`. A
non-pending active run becomes `unanswered` with `reason:"shutdown"` and its checkpoint is
closed. A hard crash during an ordinary tool call is therefore not resumed today. Ordinary
tools do not consult the `tools` history before execution. Only `publish_artifact` checks a
settled record for the same submission and call ID. A pending resume that reaches the tools
node again can execute a tool whose result already exists.

**Proposed storage.** Add a durable per-submission execution record in `StateStore`, for
example a new `tool_executions` namespace, written before `execute_local_tool_result` or
artifact publication. The record stores the started identity, policy, #180 key, arguments,
and settled result. It is the authoritative recovery state. The existing `tools` namespace
remains the retained history projection, and `langgraph_checkpoints` remains the LangGraph
state. Recovery checks the execution record before the ordinary shutdown branch. A settled
result prevents a rerun. A started-only record routes to the policy branch. With pending
enabled, `requiresManualResolution` registers a `tr_<callId>` pending. With pending disabled,
it returns an `interrupted` error result. `idempotent` and `retryable` need a new recovery
path that re-enters the tools node from the saved model message with the same call ID and
key. Recovery reuses the persisted #180 key and original provider call ID, never recomputing
the key from `call_missing_id` or a reissued model message. `MemoryStateStore` loses state on
process exit and reports `durableResume:false`. Directory fsync is best effort, so the
guarantee covers process crashes rather than power loss. This adapter has no MCP transport.

### Follow-up PR plan and validation

After the design is approved, land the additive v2 §4.1 `tool_recovery` one-row entry and the
control-plane and Console changes in a separate follow-up PR. The design change itself does
not modify v2.

The original plan of one PR per adapter with a 500-line limit is a scheduling recommendation,
not a design invariant. Pi needs two PRs under that limit, one for the durable execution
record and migration, and one for the recovery branch, park and wake integration, and tests.
OpenAI Agents and LangGraph can each use one PR if they fit within 500 lines, or split
further as scheduling requires. The Pi split deviates from one PR per adapter only as a
scheduling recommendation and does not change the contract.

Each adapter PR adds focused tests for all three recovery branches, an existing settled
result that must not rerun, a failed started commit that must prevent the body from running,
the started-before-body false-positive window, key stability across recovery, and the
pending-disabled interrupted-error branch. A `retryable` test with a missing key must verify
the manual fallback, and a `requiresManualResolution` test must verify that the body does not
run before `/input`. Additional tests cover Pi's two-commit ordering, OpenAI Agents'
started-only orphan and new call ID cases, and LangGraph's sync or self-contained execution
record and missing-ID error path.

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

### Preferred decisions pending signoff

Preferred in this revision, pending human approval and design merge:

1. The preferred wire representation is additive `tool_recovery` resolved with `approve`
   and `reject`, with an independent `tr_<callId>` pending ID namespace. The §4.1 one-row
   addition and control-plane and Console changes are a separate follow-up PR.
2. `approve` reruns with persisted original arguments and the same persisted #180 key when
   one exists. An `approve` with edited arguments returns `400`. `reject` returns an error
   result with the reason to the model.
3. The v2 §4.1 8 KiB `arguments` limit applies unchanged. Oversized arguments produce an
   `arguments_too_large` error and no pending.
4. With pending disabled, `requiresManualResolution` settles an `interrupted` error result
   and does not rerun.
5. `bash` and undeclared tools default to `requiresManualResolution`. `retryable` is limited
   to tools with a verified key delivery path. Recommended enforcement is to reject invalid
   declarations at registration rather than silently coerce them.
6. MCP hints are ignored by default. A trusted allowlist may map to `idempotent`, never to
   `retryable`. This mapping is deferred.

### Evidence and follow-ups before implementation

1. Approve and land the separate additive v2 §4.1 `tool_recovery` one-row PR with the
   control-plane and Console changes.
2. OpenAI Agents must measure whether `RunState` can checkpoint on `tool_call_item` before
   dispatch. If that is not feasible, use the documented conservative orphan handling and
   new call ID limitation.
3. LangGraph must verify `durability="sync"` or the self-contained execution record and
   reconciliation path. A missing provider call ID must remain an error and cannot share a
   recovery identity.
4. Land the #195 design and #184 implementation for persisted submission identity before
   relying on per-submission `tenantId`/`agentId`. Keep the environment-variable compatibility
   fallback until then.
5. Decide after the step-3 TCK whether an optional additive tool-recovery capability flag is
   warranted. No capability key is added now.
