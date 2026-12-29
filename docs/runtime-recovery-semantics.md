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

**Status.** This section is a design proposal for human review. It records current adapter
behavior and the proposed contract for issue #178. It makes no code, migration, or protocol
change. The stable SHA-256 tool key and Pi MCP forwarding from #180 are already live. Later
adapter work reuses that key and does not redesign it.

### Recovery policy

`recoveryPolicy` is the proposed per-tool declaration. It has one of three values. A single
enum prevents conflicting declarations such as `idempotent` and
`requiresManualResolution` at the same time.

| Value | Meaning | Recovery when a started record exists with no result |
| --- | --- | --- |
| `idempotent` | Repeating the call with the same arguments has no additional effect. | Rerun automatically. Reuse the persisted #180 key when one exists. |
| `retryable` | Repeating the call is allowed only when the downstream system deduplicates the same stable key. | Rerun automatically only when the #180 key was persisted. A missing key uses the manual branch. |
| `requiresManualResolution` | The side effect after a partial execution is uncertain and needs a person. | Do not rerun. Persist a pending input and wait for `/input`. |

When a key exists, every rerun uses the persisted value. `idempotent` is the only branch that
can rerun without a key.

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

**Proposed defaults.** An undeclared tool defaults to `requiresManualResolution`. A
`retryable` tool with no persisted key also falls back to `requiresManualResolution`. If the
stored policy and the current registration disagree on recovery, the stricter value wins in
the order `idempotent`, `retryable`, `requiresManualResolution`. These defaults and the
conflict rule are pending signoff because they change current OpenAI Agents and LangGraph
behavior.

**Pi mapping.** Pi's `ToolRegistration.replay` has only `safe` and `unsafe`. Its default is
`unsafe` in the installed [`1.8.0` dependency](../runtime/package.json). A later Pi
implementation must keep the three-value policy separate from that boolean and ensure
`requiresManualResolution` does not let Pi settle an interrupted call as an ordinary model
error. `idempotent` and `retryable` can use Pi's replay path only when policy checks pass
and, for `retryable`, when the persisted key is present.

**MCP `annotations.idempotentHint`.** The MCP `2025-06-18`
[tool annotation schema](https://modelcontextprotocol.io/specification/2025-06-18/server/tools)
defines `idempotentHint` as an advisory hint with default `false`, meaningful only when
`readOnlyHint` is `false`. The schema states that clients should never make tool-use
decisions based on `ToolAnnotations` received from untrusted servers. The current
[MCP bridge](../runtime/src/mcp.ts) keeps only `name`, `description`, and `inputSchema` from
`tools/list`, so annotations are dropped today. The proposed default is to ignore
`idempotentHint` and leave the tool at the undeclared default. An explicit operator trust
allowlist could map `idempotentHint === true` to `idempotent` for a trusted server. It must
not map to `retryable`, because the hint does not establish `Idempotency-Key` support or
downstream deduplication. `false` and absent values stay at the default. This mapping is
pending signoff and would require preserving `annotations` in `McpToolDefinition` and
`LoadedMcpServer`. Only Pi has an MCP bridge. OpenAI Agents and LangGraph have no MCP
transport.

### Built-in `bash` default

**Recommendation.** Set `bash` to `requiresManualResolution` in all three adapters. This is a
pending decision and is not implemented by this change.

The reasons are:

- A shell command can change workspace files, start background processes, and call external
  services. A crash can leave partial effects.
- The #180 key is available through `currentToolContext()` in Node and
  `current_tool_context()` in LangGraph. It is not injected into arbitrary child process
  environments or arbitrary HTTP calls. Pi forwards it to MCP `tools/call` only.
- Re-running a shell command can repeat an effect even with identical arguments.
- v2 §8 requires fail-closed behavior when a capability is absent. Holding an uncertain shell
  call for a person follows that principle.

Current behavior differs by adapter. Pi creates `bash` without `replay`, so pi-durable
applies `unsafe`. An interrupted unsafe call settles as an interrupted error and does not
rerun. OpenAI Agents has no started record, so a crash that loses both the output and retained
record can execute `bash` again. LangGraph records started only in memory. A stale
non-pending run becomes `unanswered` with `reason:"shutdown"`, while a resumed tools node can
enter the tool body again. The decision is to adopt `requiresManualResolution` once the
manual pending contract is approved, or retain each adapter's current behavior until then.

### Manual resolution branch

The current v2 contract does not define a complete wire representation for post-start tool
recovery. The following conflicts and gaps stop this design from choosing one.

- v2 §4.1 defines `pendingInputs[]` with `id`, `kind`, `callId`, `name`, `arguments`,
  `summary`, `createdAt`, and `expiresAt`. It has no generic `payload` field.
- The v2 §4.1 kind table has `tool_approval`, `clarification`, `subagent_call`, `event`, and
  `custom`. `tool_approval` means a tool call needs approval before execution. There is no
  kind for a call that started and has no result.
- v2 §4.1 limits `arguments` to 8 KiB for every kind except `subagent_call` and forbids
  truncation. A started tool can have larger arguments. That case has no defined manual
  representation.
- v2 §4.2 defines `/input` with required `idempotencyKey` and `kind`, optional `target`, and
  `payload` up to 256 KiB. `approve`, `reject`, and `message` are the tenant-visible kinds in
  §4.3. `result` and `error` are produced by the control plane. The tenant path for `custom`
  is not defined.
- v2 §1 and §11 require the runtime never to call the control plane.

The candidate pending shape below shows how the existing `tool_approval` kind could carry the
item. It is illustrative and not approved.

```jsonc
{
  "id": "pi_<callId>",
  "kind": "tool_approval",
  "callId": "<callId>",
  "name": "bash",
  "arguments": { "command": "..." },
  "summary": "bash started without a recorded result and requires manual resolution",
  "createdAt": 0,
  "expiresAt": null
}
```

This shape has no `payload` field. Under the existing v2 table, `/input` payloads would be
`{}` or `{ "arguments": {...} }` for `approve`, `{ "reason"?: string }` for `reject`,
`{ "code": string, "message": string }` for `error`, and neutral JSON for `custom`. Reusing
`tool_approval` creates a semantic conflict. It normally authorizes a call before execution.
It does not distinguish a post-start retry from acceptance of an unknown outcome. Its
`arguments` field also has the 8 KiB cap, and `summary` is display text with no
machine-readable recovery metadata.

Three options remain for a future protocol decision:

1. Reuse `tool_approval` with `approve` and `reject`. This needs an explicit ruling on whether
   `approve` means retry with the same key and how larger arguments are shown.
2. Add an optional recovery kind or recovery object to v2. This is an additive protocol
   change and needs a separate specification.
3. Use `custom` and `/input kind:"custom"`. This is blocked because v2 §4.3 does not expose
   tenant custom writes.

The recovery flow is otherwise fixed by the current contract:

1. On recovery, the adapter finds a durable started record with no result and a
   `requiresManualResolution` policy. It does not invoke the tool body.
2. The adapter persists the pending entry and ensures no tool is executing. `GET
   /submissions/:id` exposes `state:"interrupted"` and `pendingInputs[]` under v2 §4.1. The
   control plane and Console render the item.
3. A person submits `POST /submissions/:id/input` with `idempotencyKey`, `target`, `kind`,
   and `payload`.
4. The runtime validates the request under v2 §4.2. A duplicate
   `(submissionId, idempotencyKey)` returns the original `202` result. The same key with a
   different payload returns `409`. An unknown `target` returns `404`, a kind mismatch
   returns `400`, and a resolved target with a new key returns `409`. `payload` over 256 KiB
   returns `413`.
5. The runtime resolves the pending item locally. A retry decision uses the persisted #180
   key. An error decision returns an error result to the model and lets the run continue. The
   exact mapping of `approve`, `reject`, or a future recovery kind to these actions is
   pending.
6. Control-plane timeout remains owned by the control plane. It resolves the pending item
   with `/input kind:"error"` and `code:"expired"` under v2 §4.2. The runtime makes no
   outbound call to the control plane.

### Adapter execution and recovery boundaries

This table summarizes current code. Proposed changes are listed after it and are not
implemented.

| Adapter | Started record today | Result record today | Durable write before side effect today | Existing result prevents rerun today |
| --- | --- | --- | --- | --- |
| Pi-durable | Durable `ToolTask` checkpoint with `phase:"execute"`, arguments, and replay policy in PostgreSQL | Terminal tool result in the Pi transcript and task state. `ToolCallDoc` is a post-settlement audit projection. | Yes. `commitIntent` commits before `tool.execute`. | Yes. A committed tool result is reused. |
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

**Audit boundary.** [tool-audit.ts](../runtime/src/tool-audit.ts) wraps tool execution and
writes `ToolCallDoc` and `ToolCallIndexDoc` only after the tool returns or throws. A write
failure is ignored. These records do not control replay and cannot serve as the started
record.

**Key stability.** [Pi tool context](../runtime/src/adapters/pi-durable/tool-context.ts)
uses the first durable input's request ID, the conversation aggregate mapping, and the
durable `api.callId`. The recovered call keeps that ID, so the #180 SHA-256 key stays
stable when `VELA_TENANT_ID`, `VELA_AGENT_ID`, request ID, aggregate lookup, and call ID are
available. Missing identity or metadata omits the key. The MCP bridge already sends the key
in `_meta["io.github.ai-hermes.vela/idempotencyKey"]` and the `Idempotency-Key` header. The
proposed recovery path stores the key at start and reuses that value on retry.

**Gaps.** Pi's native recovery has two states. `replay:"safe"` auto-reruns, and
`replay:"unsafe"` settles an interrupted error. A manual pending branch needs an intervention
before Pi settles an unsafe started-without-result call. The current extension points wrap
`tool.execute` or observe `afterTool`. Pi's unsafe recovery path settles the error without
calling `tool.execute`, so a Vela wrapper cannot convert it into pending by itself. A later
Pi PR needs a Vela-controlled recovery path before Pi settles the error. One option is to
set `replay:"safe"` for tools whose Vela wrapper enforces the policy, with the wrapper
returning a durable park before the body when manual resolution is required. Another option
is an upstream pi-durable hook. Either approach needs tests that the body is never called
and that nested tool behavior remains safe. A durable Vela execution record in the same
PostgreSQL state is also needed to store the three-value policy and #180 key before the
body.

**Proposed storage.** Keep Pi's durable `ToolTask` `execute` checkpoint as the authoritative
started record and its terminal transcript result as the authoritative result. Add a
conversation-scoped Vela execution record in PostgreSQL, committed before the body, for the
policy and key. Transition that record to settled after the Pi result commits. Treat
`ToolCallDoc` as a projection only.

#### OpenAI Agents

**Current execution and recovery.** [tools.ts](../runtime/src/adapters/openai-agents/tools.ts)
`wrap()` records `startedAt` in memory, awaits the tool body, then builds
`CapturedToolCall` and calls `sink.settle`. `settleToolCall` appends the settled
`ToolCallRecord` to `tools.jsonl` through
[store.ts](../runtime/src/adapters/openai-agents/store.ts). There is no durable write before
the body. During execution, [adapter.ts](../runtime/src/adapters/openai-agents/adapter.ts)
checkpoints `RunState` on `tool_call_output_item`, `message_output_item`, and
`handoff_output_item` events. All three occur after the tool output exists.

**Result and key behavior.** On resume, the adapter loads `tools.jsonl` into a replay map
keyed by `callId`. `wrap()` returns the stored output when a `done` or `error` record exists,
so the body is bypassed. If both the output item and retained record are missing, the SDK can
dispatch the call again and the body executes. The tool context uses the stored submission's
request ID, aggregate ID, and `details.toolCall.callId`. A missing SDK call ID omits the #180
key. The history fallback `${name}:local` is not unique across multiple calls of the same
tool and cannot be used as a recovery identity. This adapter has no MCP transport.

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
persisted key. The file store assumes one writer process, and `compareAndSwapCheckpoint` is
serialized by an in-process lock only. Multiple processes require a transactional store.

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

**Recovery behavior.** `_restore_nonterminal_locked` restores unresolved pending entries. A
run in `ready_to_resume` or `resuming` with pending schedules `Command(resume=...)`. A
non-pending active run becomes `unanswered` with `reason:"shutdown"` and its checkpoint is
closed. A hard crash during an ordinary tool call is therefore not resumed today. Ordinary
tools do not consult the `tools` history before execution. Only `publish_artifact` checks a
settled record for the same submission and call ID. A pending resume that reaches the tools
node again can execute a tool whose result already exists.

**Key behavior.** [graph.py](../sdk/python/vela_langgraph_adapter/graph.py) passes the stored
request ID, aggregate ID, and the provider call ID from the saved model message into
`tool_context`. A missing provider call ID uses `call_missing_id` for history and omits the
#180 key. `MemoryStateStore` loses state on process exit and reports `durableResume:false`.
This adapter has no MCP transport.

**Proposed storage.** Add a durable per-submission execution record in `StateStore`, for
example a new `tool_executions` namespace, written before `execute_local_tool_result` or
artifact publication. The record stores the started identity, policy, #180 key, arguments,
and settled result. It is the authoritative recovery state. The existing `tools` namespace
remains the retained history projection, and `langgraph_checkpoints` remains the LangGraph
state. Recovery checks the execution record before the ordinary shutdown branch. A settled
result prevents a rerun. A started-only record routes to the policy branch.

**Gaps.** The adapter cannot currently resume a non-pending active run. `idempotent` and
`retryable` auto-rerun need a new recovery path that re-enters the tools node from the saved
model message with the same key. `requiresManualResolution` needs a new pending path before
the shutdown branch. The `StateStore` has atomic per-key updates and no multi-key
transaction, so the execution record must be authoritative and the other views must
reconcile from it. Only `FileStateStore` or another durable store qualifies.

### Implementation sequence after approval

After the design is approved, use one PR per adapter, each limited to 500 changed lines.
Each PR adds focused unit tests for all three recovery branches, an existing settled result
that must not rerun, and key stability across recovery. A `retryable` test with a missing key
must verify the manual fallback. A `requiresManualResolution` test must verify that the tool
body is not called before `/input`.

The runtime validation commands are `npm run build && npm run typecheck && npm test`. Python
validation runs `python3 -m compileall -q vela_runtime_sdk vela_langgraph_adapter` and
`python3 -m unittest discover -s tests -v` with the standard library. It repeats the
`unittest` command in a venv with `requirements-langgraph.txt` installed. Capabilities must
reflect measured behavior. v2 has no tool-recovery capability key today. This design adds
none, and any new capability key is a separate additive protocol decision.

Excluded from this design and its follow-up adapter PRs are #184, the kill-process TCK in
issue #178 step 3, exactly-once delivery, code or migration changes for this design PR,
protocol semantic changes, and unrelated refactors. The #180 SHA-256 derivation and Pi MCP
forwarding remain unchanged.

### Decisions needed before implementation

1. The wire representation for post-start manual recovery in `pendingInputs` and `/input`.
2. The action mapping for manual recovery and the handling of tool arguments over 8 KiB.
3. The default for undeclared tools and the stricter-policy conflict rule.
4. The built-in `bash` default.
5. Whether a trusted MCP server's `idempotentHint` may map to `idempotent`.
6. Whether any new v2 capability key is needed for tool recovery.
