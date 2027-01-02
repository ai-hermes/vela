# Vela Runtime SDK for Python

Standard-library-only Python SDK for building **Vela Runtime Protocol v1/v2** harness adapters.
It provides the neutral HTTP/SSE envelope, a pluggable `HarnessAdapter` seam, durable state-store
primitives, a deterministic reference adapter, and the real Python **LangGraph** adapter
(`vela_langgraph_adapter`, batch 4.6).

- SDK runtime requirements: Python **3.10+**, no third-party dependencies.
- LangGraph adapter optional dependencies are pinned in `requirements-langgraph.txt` /
  `[project.optional-dependencies].langgraph` (`langgraph==1.3.5`, `langgraph-checkpoint==4.4.1`,
  `langchain-core==1.9.6`, `langchain-openai==1.8.11`).
- Wire contracts: `docs/runtime-protocol.md` (v1, frozen) and `docs/runtime-protocol-v2.md`
  (v2, **frozen 2026-12-22**).
- Packages: `vela-runtime-sdk` (`vela_runtime_sdk`) and `vela_langgraph_adapter`.

## Quick start

```sh
cd sdk/python
python3 -m compileall -q vela_runtime_sdk vela_langgraph_adapter
python3 -m unittest discover -s tests -v

# Optional LangGraph adapter deps (LangGraph-specific tests skip when absent):
python3 -m pip install -r requirements-langgraph.txt

# Local smoke server (reference adapter):
VELA_API_TOKEN=local-demo-token-change-me \
VELA_PORT=8787 \
python3 examples/reference_server.py
```

Minimal custom adapter wiring:

```python
import os
from vela_runtime_sdk import HarnessAdapter, RuntimeServer

server = RuntimeServer(
    MyAdapter(),                       # implements HarnessAdapter
    token=os.environ["VELA_API_TOKEN"],
    host="127.0.0.1",
    port=8787,
)
server.start()                         # non-blocking; call server.stop() for graceful shutdown
print(server.base_url)
```

`RuntimeServer` uses `ThreadingHTTPServer` with ephemeral-port support (`port=0`), bearer auth from
`VELA_API_TOKEN` (or `token=`), JSON error mapping, request size limits, and SSE heartbeat/close.
`RuntimeServer.start(blocking=True)` runs the serving loop in the foreground.

## Package layout

| Path | Purpose |
| --- | --- |
| `vela_runtime_sdk/protocol.py` | Neutral wire dataclasses (`Capabilities`, `SubmissionRecord`, `ProgressSnapshot`, `ToolCallRecord`, `PendingInput`, `InputRequest`, `InputResult`, `ConfigRef`, `RunUsage`, `ArtifactRef`, ...), constants, strict validation, artifact/config validation, input digest, `bound_tool_record`/pending summary bounds, stable tool pagination cursor |
| `vela_runtime_sdk/adapter.py` | `HarnessAdapter` abstract base class, `AdapterHealth`, `SubmissionAdmission` |
| `vela_runtime_sdk/envelope.py` | `RuntimeServer` HTTP/SSE envelope: routing, auth, validation, limits, SSE, error mapping, graceful shutdown |
| `vela_runtime_sdk/store.py` | `StateStore` seam, `MemoryStateStore`, `FileStateStore` (atomic write/rename), checkpoint helpers |
| `vela_runtime_sdk/reference.py` | Deterministic `ReferenceAdapter` for tests/smoke/examples |
| `vela_runtime_sdk/errors.py` | Status-carrying errors and `map_adapter_error` |
| `examples/reference_server.py` | Standalone reference server with env configuration |
| `vela_langgraph_adapter/` | Real LangGraph adapter: `StateGraph` agent/tools loop, `StateStore`-backed checkpointer, local tools, `interrupt()` pending/approval, `/input` resume, cooperative cancel, durable restart |
| `examples/langgraph_server.py` | Standalone LangGraph server (`VELA_*` env, JSON listening line for TCK spawning) |
| `requirements-langgraph.txt` | Pinned optional LangGraph/LangChain dependencies |
| `tests/` | `unittest` suite (protocol, store, reference adapter, envelope/SSE, LangGraph adapter with local mock model) |

## Adapter seam contract

Implement `vela_runtime_sdk.adapter.HarnessAdapter`. The envelope owns auth/routing/JSON/SSE/limits;
the adapter owns harness state and all harness work.

| Method | Contract |
| --- | --- |
| `harness_id` (property) | Stable non-empty label; `/capabilities.harness` and health `harnessId` |
| `capabilities()` | Static; must not open the harness or perform I/O. Return `build_capabilities(...)` so every required v1 feature key is present |
| `open()` / `close()` / `health()` / `ready()` | Lifecycle; `health().state` is `"ready"` for HTTP 200 on `/health`/`/readyz`, `"sleeping"` after `prepare_sleep`, `"closed"` before open. `close()` is idempotent |
| `submit(SubmitRequest)` | Durable admission; returns `SubmissionAdmission(submissionId, requestId, created)` immediately without waiting for the run. Any duplicate `requestId` returns the existing submission (`created=False`) regardless of prompt/aggregate/config; the first admission's config wins and is never compared, overridden or answered 409 (v2 §7.3 / decision J) |
| `status(submission_id)` | Returns `SubmissionRecord` or `None` (envelope maps `None` to 404 `{"error":"submission not found"}`). Terminal status is `done`/`unanswered`; non-terminal status exposes `state` (`running`/`waiting`/`interrupted`) and unresolved `pendingInputs` when applicable. Terminal views omit `state`/`pendingInputs`; optional `artifacts[]` is exposed only by adapters that also advertise `features.artifacts:true` |
| `progress(submission_id, emit, stop)` | Resolve unknown id by raising `AdapterNotFoundError` **before** emitting. Call `emit(ProgressSnapshot)` for each full snapshot (monotonic `seq`), return on terminal or when `stop` is set. The envelope encodes `event: progress` SSE, sends `: keepalive` comments while idle, and closes cleanly on terminal |
| `tool_calls(submission_id, limit, cursor)` | Retained history page `{"tools": [...], "nextCursor": ...}`. Unknown id raises `AdapterNotFoundError`; invalid cursor raises `HttpError(400, "invalid cursor")`. Use `paginate_tool_records` (ordered by `startedAt`; missing `startedAt` sorts last in write order; cursor carries a write-order tie-breaker so duplicate `(startedAt, callId)` keys never skip/repeat) |
| `prepare_sleep()` | Raise `AdapterBusyError` (409) while a run is executing; return successfully when idle or all in-flight runs are `interrupted` waiting on pending inputs (v2 §4.7); set health to `sleeping` |
| `wake()` | Set health to `ready`; idempotent. Raise `AdapterUnsupportedError` if unsupported |
| `supports_cancel()` / `cancel(id, CancelRequest)` | Optional v2 §3. `cancel` is cooperative/idempotent: terminal submission returns `CancelResult("settled")` (HTTP 200); in-flight returns `aborted`/`already_placed` (HTTP 202); unknown raises `AdapterNotFoundError`. Terminal state is `status:"unanswered"`, `reason:"aborted"` |
| `supports_input()` / `input(id, InputRequest)` | Optional v2 §4.2/§6. Only advertised when implemented. Envelope validates the strict body and 256 KiB payload cap before calling; **untargeted** `kind:"message"` is rejected (501) unless capabilities advertise `inputInjection`; a **targeted** `message` reaches the adapter so target lookup/kind validation can answer 404/400 (matching the TS runtime), while adapters without `inputInjection` reject the unsupported message itself (e.g. 400). Adapters advertising `inputInjection` implement §6 semantics; unknown target/submission → `AdapterNotFoundError` (404); kind mismatch → `HttpError(400)`; replay/conflict/already-resolved/terminal message → `HttpError(409)`. Return `InputResult(inputId, createdSubmissionId?)`; replaying `(submissionId, idempotencyKey)` with the same normalized digest returns the same result |

`SubmitRequest` carries the raw optional top-level `tenantId` and `agentId` fields.
Adapters implementing v2 §7.5 call `protocol.validate_submission_identity(request)`
after `requestId` deduplication. The helper returns the original pair or `None` when
both fields were omitted. Other adapters can ignore these fields.

`SubmitRequest` also carries the raw optional v2 §7.6 `model`. Adapters handling §7.6 set
`HarnessAdapter.defer_model_validation = True` and call `request.validated_model()` only after
`requestId` deduplication, persist the effective `ModelRef`, and echo it from status. A duplicate
`requestId` replays the original submission without validating, comparing or overriding `model`;
on a new admission an invalid shape answers `400 invalid model`, and a model outside the adapter's
available set (or any `model` on an adapter that does not declare `modelSelection`) answers
`400 model not available` without creating a submission. The envelope rejects `model` for
adapters that neither defer model validation nor declare `modelSelection`. Both built-in adapters
declare `modelSelection` only with a durable file store; memory-store configurations reject
`model` and the envelope omits it from `GET /submissions/:id`. Reference follow-up messages
inherit the addressed submission's model; an independent submission does not inherit another
turn's selection.

To validate a config reference during admission, set `HarnessAdapter.defer_config_validation`
to `True` and call `request.validated_config()` after `requestId` deduplication.
The envelope validates config references by default and passes a typed `ConfigRef` to
existing adapters. The reference adapter uses the addressed submission's config reference
when a follow-up creates a new submission. Receipt replays return the original IDs.

Error mapping (`map_adapter_error`):

- `HttpError(status, message)` → that status (400/401/403/404/409/413/501 only)
- `AdapterBusyError` → 409, `AdapterNotFoundError` → 404, `AdapterUnsupportedError` → 501
- anything else → 503 `{"error":"Runtime unavailable; retry safely with the same requestId"}`; the
  envelope logs only the exception class name, never request bodies, headers, tokens or messages.

## Durable state store

`StateStore` is the pluggable JSON key/value seam:

```python
from vela_runtime_sdk import MemoryStateStore, FileStateStore

store = FileStateStore("/var/lib/vela/runtime-sdk")   # or MemoryStateStore()
store.put("submissions", "1", {...})
store.update("meta", "nextSubmissionId", lambda old: (old or 0) + 1)
store.save_checkpoint(submission_id, {...})           # namespace "checkpoints"
```

- `get` / `put` / `delete` / `list` / `update` (atomic read-modify-write under a re-entrant lock).
- Checkpoint helpers: `load_checkpoint`, `save_checkpoint`, `update_checkpoint`,
  `delete_checkpoint` (keyed by submission id, stored in namespace `checkpoints`).
- `FileStateStore`: one file per key at `<root>/<namespace>/<base64url(key)>.json`. Writes use a
  sibling temp file, `fsync`, `os.replace` and best-effort directory `fsync`, so readers never see a
  partial file. Namespaces are restricted to `[A-Za-z0-9_-]{1,64}`; opaque keys are base64url
  encoded, so request ids / idempotency keys containing `../`, `/` or arbitrary Unicode cannot
  escape the root. Locks are shared per resolved root within a process; cross-process exclusion is
  not provided (atomic rename still keeps files whole).
- `MemoryStateStore`: deep-copied values, same JSON-type semantics as the file store.
- Values are JSON-only (NaN/Infinity rejected). Corrupt JSON raises `ValueError` with the path.
- No store backend logs values or keys.

## Environment variables

| Variable | Used by | Meaning |
| --- | --- | --- |
| `VELA_API_TOKEN` | `RuntimeServer`, example server | Bearer token, required and ≥16 chars (constructor `token=` overrides) |
| `VELA_HOST`, `VELA_PORT` | example server | Bind address/port (default `127.0.0.1:8787`; `0` = ephemeral) |
| `VELA_HARNESS_ID` | example server | health `harnessId` / `/capabilities.harness` (default `reference`; LangGraph capabilities label is `langgraph`, health `harnessId` uses `VELA_HARNESS_ID`) |
| `VELA_ACTOR_METADATA_DIR` | `RuntimeServer`, LangGraph server | Enables Substrate Actor mode and points to the mounted `atespace`, `actor-name`, and `actor-uid` files |
| `VELA_HARNESS_PREFIX` | `RuntimeServer` | Required in Actor mode. The harness ID is `<prefix>:<atespace>/<name>` |
| `VELA_STATE_DIR` | example / LangGraph servers | Enables `FileStateStore` at this directory; otherwise in-memory (`durableResume:false`) |
| `VELA_WORKSPACE_ROOT`, `VELA_LLM_BASE_URL`, `VELA_LLM_API_KEY`, `VELA_LLM_MODEL` | LangGraph server | Tool workspace and OpenAI-compatible Chat Completions endpoint/model |
| `VELA_LLM_AVAILABLE_MODELS` | LangGraph server | Comma-separated model IDs available for per-submission selection, in addition to the default `VELA_LLM_MODEL`; `provider` must exactly match `VELA_LLM_PROVIDER` (default `openai`) |
| `VELA_APPROVAL_TOOLS`, `VELA_DURABLE_PENDING` | LangGraph server | Approval-gated local tools and opt-in durable pending/approval capability switch (default off; invalid boolean fails loudly) |

Pending/approval support is intentionally **not** exposed as an env switch on the reference example
server: it is only constructible in-process with `ReferenceAdapter(enable_pending=True, script=...)`
for SDK unit tests. External TCK pending groups (3/4) require a real model adapter; the reference
server omits all pending capabilities so those groups skip honestly. The LangGraph adapter exposes
pending/approval via `VELA_DURABLE_PENDING=1`.

LangGraph declares `features.modelSelection:true` only with a durable file store; the memory-store
configuration reports `false` and rejects a new `model` admission (`400 model not available`),
while still replaying an existing `requestId` first. A selected model is validated against the
configured provider and available IDs, persisted at admission, used by every model call in that
submission (including pending resume after restart), and returned by `GET /submissions/:id`.
Separate submissions in one `aggregateId` can switch models; omitting `model` uses the environment
default rather than the prior turn's selection.

The stock `examples/langgraph_server.py` uses Actor mode when launched with the mounted
metadata and prefix above. Leave `VELA_HARNESS_ID` unset so `RuntimeServer` derives it. For a
custom adapter, pass `adapter_factory=` to receive that harness ID at construction time. The
factory receives `None` in standalone mode and can choose its own default. See the
[Substrate Actor wakeup probe](../../docs/runtime-protocol.md#substrate-actor-wakeup-probe) for
the readiness and authentication behavior.

## Protocol coverage matrix

| Area | Status in SDK envelope / reference adapter |
| --- | --- |
| v1 endpoints `/health`, `/readyz`, `/capabilities`, `POST /submissions`, `GET /submissions/:id`, `/stream`, `/tools`, `/prepare-sleep`, `/wake` | Implemented. Bearer auth on all; JSON errors; 404 unknown; 401 missing/wrong bearer; unsupported `Transfer-Encoding` rejected with 400 + `Connection: close` (no pipelined request smuggling) |
| v1 capabilities vocabulary | `build_capabilities` always emits all required v1 keys; unimplemented features are honest `false`/`"none"` |
| `POST /submissions` validation | `requestId` non-blank ≤200 UTF-16 code units (matching the TS envelope), `prompt` non-blank, `aggregateId` DNS-1123 label (default `default`), optional `config` §7.3 and deferred `model` §7.6; unknown top-level fields ignored; 64 KiB body cap (413); `202 {submissionId, requestId, created}` (`created` is an additive field) |
| `POST /submissions` idempotency | Duplicate `requestId` always returns the existing submission (`created:false`) regardless of prompt/aggregate/config; first admission's config wins and is never compared/overridden (v2 §7.3 / decision J; never 409) |
| `GET /submissions/:id` | Terminal status/answer/reason/usage/config; non-terminal `state` + unresolved `pendingInputs`; includes `artifacts[]` and effective `model` only when the adapter advertises their respective capabilities; submission ids above JS safe-integer range answer 400 `Invalid submission ID` |
| `GET /submissions/:id/artifacts/:artifactId/content` | Available only with `features.artifacts:true`; returns original private bytes with measured size/digest headers and `nosniff`; unknown submission/artifact answers 404 |
| `GET /submissions/:id/stream` | SSE `event: progress` snapshots with monotonic `seq`, `state`, `thinking`, `text`, `tools`, `updatedAt`, optional `pendingInputs`; keepalive comments; clean close on terminal; terminal replay frame; JSON 404 before headers |
| `GET /submissions/:id/tools` | `limit` default 50, integer 1..200 (400 otherwise); opaque cursor validated (400 invalid); stable keyset pagination ordered by `startedAt` (missing sorts last by write order; cursor includes write-order tie-breaker for duplicate `(startedAt, callId)`); records bounded to v1 budgets (64 KiB total; arguments 8 KiB, output 24 KiB, details 24 KiB, structuredOutput 8 KiB, usage 4 KiB; diagnostics ≤64 entries, each ≤2048; error ≤512 chars) with `truncated`/`originalBytes`; `{"tools":[],"nextCursor":null}` empty page |
| `POST /submissions/:id/cancel` | Strict body: empty/`{}` or `{"reason": str ≤200 chars}`, unknown fields 400; 501 when unsupported; 404 unknown; terminal `200 settled`; in-flight `202 aborted`; terminal view `unanswered` + `reason:"aborted"` |
| `POST /submissions/:id/input` | 501 unless adapter supports input; untargeted `kind:"message"` additionally requires advertised `inputInjection` (501 otherwise, no new submission); targeted `message` reaches adapter target/kind validation (unknown target 404, kind mismatch 400, terminal message 409, matching TS); strict top-level/payload validation; 320 KiB raw body / 256 KiB serialized payload caps (413); message mode omitted normalizes to `followUp` before digest; idempotency receipts/conflict/already-resolved/kind mismatch/unknown target/terminal message; 202 `{submissionId,inputId,accepted,createdSubmissionId?}`; §7.2 artifacts validated strictly on `kind:"result"` |
| `POST /prepare-sleep` / `POST /wake` | 409 while a run is executing; 200 sleeping/wake ready; interrupted pending runs may sleep and wake with identical pending inputs; submit/input while sleeping answer 409 (`wake` first) |
| Durable restart (`FileStateStore`) | `close()` never finalizes pending/interrupted (or active scripted) runs; `open()` restores non-terminal submissions, pending entries, receipts, bounded tool history, next submission id and persisted scripted run cursors. After restart `GET` shows identical `pendingInputs`/`state:"interrupted"`, `/wake` works and `/input` resumes to `done`. `MemoryStateStore` keeps `durableResume:false` |
| v2 capabilities | `cancel:"cooperative"`, `runUsage:"final"`, `configRevision:"echo"`, `suspend:true` in reference; `durableResume:true` only with a non-memory durable store; optional `approvals:"live+decisions"`, `subagentCalls:true`, `eventWaits:true`, `inputInjection:"followUp"` only with `enable_pending=True`; default example server / default adapter omit all pending keys plus `artifacts`, `handoff`, `agentIdentity` |
| Not implemented (honest gaps) | `GET /submissions/:id/tools/:callId/output` (reserved v2; `toolCallFullOutput:"none"`), `configRevision:"verify"`, live usage (`live+final`), artifact publishing in the deterministic reference adapter, handoff/agent identity records, nested tool calls, `inputInjection` steer/busy-merge semantics, parallel pending inputs in the reference adapter, cross-process file locking |

Reference adapter default capabilities:

```json
{
  "protocolVersion": "2",
  "harness": "reference",
  "features": {
    "toolCallArguments": "live+history",
    "toolCallDetails": "live+history",
    "toolCallOutput": "live+history",
    "nestedToolCalls": false,
    "toolCallHistory": true,
    "toolCallPagination": true,
    "toolCallFullOutput": "none",
    "thinking": false,
    "images": false,
    "usage": true,
    "cancel": "cooperative",
    "suspend": true,
    "durableResume": false,
    "runUsage": "final",
    "configRevision": "echo"
  }
}
```

`durableResume` becomes `true` when the reference adapter is constructed with a `FileStateStore`
(and stays `false` for `MemoryStateStore`, even if `durable_resume=True` is passed).

Reference adapter behavior notes:

- **Usage counts are synthetic/deterministic**: the reference adapter is not a tokenizer; it reports
  `inputTokens=max(1, len(prompt))`, `outputTokens=max(1, len(answer))`, `requests=1` so the v1
  `usage[]` shape and `runUsage:"final"` can be exercised deterministically.
- **Sleeping behavior**: `prepare_sleep()` sets health to `sleeping`; `submit`/`input` answer 409
  until `wake()` (or `/readyz`, which returns the adapter to ready). The control plane contract
  still requires `wake` before delivering `/input`.
- **Pending/input gating**: default `ReferenceAdapter()` has no input capability (`POST .../input`
  501). `enable_pending=True` advertises `approvals`, `subagentCalls`, `eventWaits` and
  `inputInjection:"followUp"`; `mode:"steer"` is rejected 400 because it is not advertised.
  No-target message submissions derive their new `requestId` from `(submissionId, idempotencyKey)`
  (not the message text), so different keys with identical text create distinct submissions.
- **Restart recovery**: scripted turns are persisted in the checkpoint and cursor updates are saved
  after each tool/turn boundary. On `close()` running workers stop without terminalizing; on
  `open()` unresolved pending runs remain `state:"interrupted"` with no worker until `/input`
  resolves them, while queued/active or already-decided runs restart from the persisted cursor.
  Pending entries store bounded `summary` (≤512 code points) and `arguments`; receipts stay
  replayable after terminal completion/restart.

## LangGraph adapter (4.6)

The real adapter lives in `vela_langgraph_adapter/` (full mapping and limitations in
`docs/runtime-adapter-langgraph.md`):

- `StateGraph` two-node loop (`agent` via `ChatOpenAI` OpenAI-compatible `/chat/completions`, `tools`),
  thread per submission (`thread_id == str(submissionId)`).
- Local tools `bash`/`read`/`write`/`edit` confined to `VELA_WORKSPACE_ROOT` and validated strictly
  against declared fields (no undeclared `edit` aliases); `write`/`edit` use dirfd + `O_NOFOLLOW`
  traversal; bash uses the TS-aligned safe env allow-list, `[1,600]`s timeout (fractional rounds up),
  polls `cancel_event` and kills the process group on cancel/shutdown/close, retaining bounded tails
  for both stdout and stderr; all tool/decision outputs are capped at 24 KiB UTF-8 with a
  `[truncated: N bytes total]` marker and `ToolCallRecord.truncated`/`originalBytes`. Cancelled/shutdown
  running tools are finalized (`status:"aborted"`) so no `running` record dangles; `close()` waits a
  bounded 3s total; neutral `call_agent`/`wait_for_event` schemas are fixed per v2 §4.5/§4.6.
- Approval-gated tools (`VELA_APPROVAL_TOOLS`) and park tools register pending entries and pause via
  LangGraph `interrupt()`; all pending decisions must resolve before `Command(resume=...)` resumes.
  Partial resolution keeps `state:"interrupted"` with the remaining `pendingInputs`.
- For new admissions, LangGraph validates and saves the optional `tenantId` / `agentId` pair
  with the `requestId` record. Tool idempotency keys use that pair for the submission's run
  and its resumes. Requests and older records without a saved pair use `VELA_TENANT_ID` /
  `VELA_AGENT_ID`, or run tools without a key if either fallback value is missing or blank.
  When both pairs are available and differ, LangGraph logs `submission_identity_mismatch`
  once per adapter instance. GET omits identity and `/input` rejects identity fields.
- `StateStoreCheckpointSaver` persists LangGraph checkpoints (typed bytes base64) per thread key in
  the SDK `StateStore` (`langgraph_checkpoints` namespace), rewriting only the affected thread per
  `put`/`put_writes` and pruning each thread to its latest 32 checkpoints plus referenced writes/blobs;
  `delete_thread` removes the persisted key plus in-memory storage/writes/blobs/transcripts fully;
  adapter pending entries/receipts live in the `checkpoints` namespace and tool history in `tools`.
  Worker failures log a bounded redacted summary (no secrets/payloads).
  `prepare-sleep`/restart/`wake` preserves the exact `pendingInputs` and `/input` resumes across
  process restart. Early decisions arriving before `GraphInterrupt` handling trigger an immediate
  resume instead of getting stuck.
- `publish_artifact` copies a regular workspace file into `VELA_ARTIFACT_DIR` (default
  `.vela-artifacts` beside the workspace), measuring bytes and SHA-256 while copying. The tool is always
  available and `features.artifacts:true` is measured independently of durable pending. Per-file and
  per-submission limits use `VELA_ARTIFACT_MAX_BYTES` / `VELA_ARTIFACT_MAX_TOTAL_BYTES`.
- Publication metadata lives in the `StateStore` `artifacts` namespace outside LangGraph checkpoints.
  Stable `submissionId + callId` invocation IDs make replay idempotent and duplicate names independent.
  `GET` includes only refs published by that submission. Child-result refs and model free text are not aggregated.
- `GET /submissions/:id/artifacts/:artifactId/content` streams private bytes with the measured
  `Content-Type`, `Content-Length`, `Digest`, `Repr-Digest` and `X-Content-Type-Options: nosniff`.
  E1 automatically removes locally published files of terminal submissions after 7 days by default
  (`VELA_ARTIFACT_RETENTION_DAYS`, non-negative integer days, `0` disables) at startup and hourly.
  `cleanup_artifacts(submission_id)` idempotently removes those files while retaining metadata,
  checkpoints, submission records and tool history. `GET` keeps the published refs and content
  answers `404` after cleanup; no control-plane call or HTTP deletion route is involved.
- With `MemoryStateStore`, artifact metadata is process-local even though copied bytes are on disk.
  Set `VELA_STATE_DIR` to enable `FileStateStore` so retention can clean up files published before
  a restart. `FileStateStore` also enables crash recovery and restart replay (`durableResume:true`).
- `VELA_DURABLE_PENDING=1` declares `approvals:"live+decisions"`, `subagentCalls:true`,
  `eventWaits:true`; default-off omits them. `inputInjection`, `handoff`,
  `agentIdentity`, nested tools, live usage and `configRevision:"verify"` are honestly not declared.
- Spawned LangGraph TCK (2026-12-26 D3b validation, pins above): `tests 45`, `pass 42`, `fail 0`,
  `skipped 3` (group 8 verify branch, group 7 handoff/agentIdentity honest absence, group 6
  inputInjection honest absence; all other groups 1/2/3/4/5/8/9 and group 6 rejection subtest pass,
  including group 5 cross-process suspend/wake). The TCK spawns LangGraph with a temp file
  `VELA_STATE_DIR`/workspace and mock model env, sets `VELA_DURABLE_PENDING=1` for groups 3/4/5/6/8
  and `VELA_APPROVAL_TOOLS=bash` for groups 3/5 (groups 1/2/9 run default-off). `durableResume` is
  `true` only with `VELA_STATE_DIR`; without it the adapter uses `MemoryStateStore` and reports
  `false`. Python unittest: 92 tests with the pinned venv; without LangGraph deps, 70 pass / 22
  skip.

```sh
# from repo root
TCK_ADAPTERS=langgraph TCK_PYTHON=python3 \
  node --test --test-concurrency=1 tck/test/*.test.mjs
```

## TCK smoke (external target mode)

The reference server can be driven by the repository TCK without spawning the Node runtime. The
default server has no pending env switch and advertises no pending capabilities:

```sh
VELA_API_TOKEN=tck-external-token-1234567890 \
VELA_PORT=8901 VELA_HARNESS_ID=reference \
python3 sdk/python/examples/reference_server.py &

TCK_TARGET_URL=http://127.0.0.1:8901 \
TCK_TARGET_TOKEN=tck-external-token-1234567890 \
TCK_TARGET_HARNESS=reference \
node --test --test-concurrency=1 tck/test/*.test.mjs
```

Observed results (Node 24.10.0, Python 3.14.5, reference server default, pending off):

- **Group 1 basic**: all 6 subtests pass (capabilities, submit idempotency, terminal status/answer,
  SSE ordering/close, tools pagination, auth/validation/oversize/unknown routes).
- **Group 2 cancel**: validation/unknown and terminal `settled` pass; in-flight/concurrent subtests
  skip (external mode owns its model and cannot hold a TCK mock call open).
- **Group 9 compatibility/capabilities**: all 4 subtests pass.
- **Group 8 reserved fields**: `runUsage` and `config` echo/duplicate `requestId` admission pass
  with the default server (no env override); `verify` and scripted artifact/`call_agent` subtests
  skip (external target owns its model; `configRevision:"echo"`).
- **Group 5 suspend**: the running/`prepare-sleep` subtest passes; pending restart and event-wake
  subtests skip because the default reference server advertises no pending capabilities and
  external mode cannot restart the TCK process.
- **Groups 3/4/6/7**: capability-gated skips because the default reference server honestly does
  not advertise `approvals`/`subagentCalls`/`eventWaits`/`inputInjection`/`handoff`/`agentIdentity`.
  External TCK groups 3/4 need a real model/adapter (LangGraph or spawned adapters); pending flows
  are covered by in-process SDK tests (`ReferenceAdapter(enable_pending=True, script=...)`) and the
  LangGraph TCK run.
- **Summary**: `tests 33`, `pass 19`, `fail 0`, `skipped 14` (exit 0).

### LangGraph spawned mode

```sh
cd sdk/python && python3 -m pip install -r requirements-langgraph.txt
cd ../..
TCK_ADAPTERS=langgraph TCK_PYTHON=python3 \
  node --test --test-concurrency=1 tck/test/*.test.mjs
```

Observed result (with the TCK-injected env above; group 5 suspend/wake runs under
`VELA_DURABLE_PENDING=1` + `VELA_APPROVAL_TOOLS=bash` + temp file `VELA_STATE_DIR`): `tests 45`,
`pass 42`, `fail 0`, `skipped 3` (capability-gated: group 8 `config verify`, group 7
handoff/agentIdentity, group 6 message input top-level).

## Protocol notes / ambiguities (no wire changes)

- **Pending resolution mapping** follows §4.1: `clarification` pending resolves with `message`
  (requires `target`); `custom` pending accepts any JSON payload (`kind:"custom"`); `error` payloads
  (including `code:"expired"`) are accepted as normal decisions and returned to the run as error
  results, not rejected with 400. Pending TTL expiry is control-plane driven; adapter `expiresAt` is
  only a hint. The reference adapter does not generate `clarification`/`custom` pendings unless a
  script explicitly uses `pendingKind`.
- **Character limits** follow the TS envelope where it differs from plain code-point counts:
  `requestId` (200) and `config` fields (256) use UTF-16 code units; cancel `reason` (200) and input
  `idempotencyKey` (200) count Unicode code points. Submission ids must fit the JS safe-integer
  range; larger ids answer 400 `Invalid submission ID`.
- **Duplicate `requestId`** follows v2 §7.3 / decision J: idempotency wins over prompt/aggregate/
  config differences; there is no conflict mode and no 409.
- **Targeted `kind:"message"` without `inputInjection`**: the envelope only pre-rejects untargeted
  messages with 501; a targeted message is passed to the adapter so unknown target → 404 and
  non-clarification target/unsupported message → 400, matching the TS runtime and TCK group 3
  approval expectations. Adapters that advertise `inputInjection` (e.g. reference with
  `enable_pending=True`, `pi-durable`) implement §6 semantics. LangGraph does not declare
  `inputInjection`; its direct `adapter.input` applies the same terminal/target/kind ordering
  (409/404/400). No adapter advertises `inputInjection` without implementing the §6 queue semantics.

- **`bound_tool_record()` truncation behavior**: when the input already carries `truncated`/`originalBytes`,
  the helper preserves the original byte count and keeps `truncated: true` if either the input was already
  truncated or this bounding pass re-budgeted a field; budgets follow v1 (64 KiB record, bounded fields,
  diagnostics ≤2048, pending summary ≤512).
