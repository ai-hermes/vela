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
