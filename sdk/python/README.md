# Vela Runtime SDK for Python

Standard-library-only Python SDK for building **Vela Runtime Protocol v1/v2** harness adapters.
It provides the neutral HTTP/SSE envelope, a pluggable `HarnessAdapter` seam, durable state-store
primitives, a deterministic reference adapter, and the foundation for the Python LangGraph adapter
(batch 4.6).

- Runtime requirements: Python **3.10+**, no third-party dependencies.
- Wire contracts: `docs/runtime-protocol.md` (v1, frozen) and `docs/runtime-protocol-v2.md` (v2 RC).
- Package: `vela-runtime-sdk` (import package `vela_runtime_sdk`).

## Quick start

```sh
cd sdk/python
python3 -m compileall -q vela_runtime_sdk
python3 -m unittest discover -s tests -v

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
| `vela_runtime_sdk/protocol.py` | Neutral wire dataclasses (`Capabilities`, `SubmissionRecord`, `ProgressSnapshot`, `ToolCallRecord`, `PendingInput`, `InputRequest`, `InputResult`, `ConfigRef`, `RunUsage`, `ArtifactRef`, ...), constants, strict validation, artifact/config validation, input digest, tool pagination cursor |
| `vela_runtime_sdk/adapter.py` | `HarnessAdapter` abstract base class, `AdapterHealth`, `SubmissionAdmission` |
| `vela_runtime_sdk/envelope.py` | `RuntimeServer` HTTP/SSE envelope: routing, auth, validation, limits, SSE, error mapping, graceful shutdown |
| `vela_runtime_sdk/store.py` | `StateStore` seam, `MemoryStateStore`, `FileStateStore` (atomic write/rename), checkpoint helpers |
| `vela_runtime_sdk/reference.py` | Deterministic `ReferenceAdapter` for tests/smoke/examples |
| `vela_runtime_sdk/errors.py` | Status-carrying errors and `map_adapter_error` |
| `examples/reference_server.py` | Standalone reference server with env configuration |
| `tests/` | `unittest` suite (protocol, store, reference adapter, envelope/SSE) |

## Adapter seam contract

Implement `vela_runtime_sdk.adapter.HarnessAdapter`. The envelope owns auth/routing/JSON/SSE/limits;
the adapter owns harness state and all harness work.

| Method | Contract |
| --- | --- |
| `harness_id` (property) | Stable non-empty label; `/capabilities.harness` and health `harnessId` |
| `capabilities()` | Static; must not open the harness or perform I/O. Return `build_capabilities(...)` so every required v1 feature key is present |
| `open()` / `close()` / `health()` / `ready()` | Lifecycle; `health().state` is `"ready"` for HTTP 200 on `/health`/`/readyz`, `"sleeping"` after `prepare_sleep`, `"closed"` before open. `close()` is idempotent |
| `submit(SubmitRequest)` | Durable admission; returns `SubmissionAdmission(submissionId, requestId, created)` immediately without waiting for the run. Same `requestId` + same prompt/aggregate returns the existing submission (`created=False`); conflicting prompt/aggregate raises `HttpError(409, ...)` (see configuration note below) |
| `status(submission_id)` | Returns `SubmissionRecord` or `None` (envelope maps `None` to 404 `{"error":"submission not found"}`). Terminal status is `done`/`unanswered`; non-terminal status exposes `state` (`running`/`waiting`/`interrupted`) and unresolved `pendingInputs` when applicable. Terminal views omit `state`/`pendingInputs`; `artifacts` is never exposed on `GET` (decision L) |
| `progress(submission_id, emit, stop)` | Resolve unknown id by raising `AdapterNotFoundError` **before** emitting. Call `emit(ProgressSnapshot)` for each full snapshot (monotonic `seq`), return on terminal or when `stop` is set. The envelope encodes `event: progress` SSE, sends `: keepalive` comments while idle, and closes cleanly on terminal |
| `tool_calls(submission_id, limit, cursor)` | Retained history page `{"tools": [...], "nextCursor": ...}`. Unknown id raises `AdapterNotFoundError`; invalid cursor raises `HttpError(400, "invalid cursor")`. Use `paginate_tool_records` for stable keyset pagination |
| `prepare_sleep()` | Raise `AdapterBusyError` (409) while a run is executing; return successfully when idle or all in-flight runs are `interrupted` waiting on pending inputs (v2 §4.7); set health to `sleeping` |
| `wake()` | Set health to `ready`; idempotent. Raise `AdapterUnsupportedError` if unsupported |
| `supports_cancel()` / `cancel(id, CancelRequest)` | Optional v2 §3. `cancel` is cooperative/idempotent: terminal submission returns `CancelResult("settled")` (HTTP 200); in-flight returns `aborted`/`already_placed` (HTTP 202); unknown raises `AdapterNotFoundError`. Terminal state is `status:"unanswered"`, `reason:"aborted"` |
| `supports_input()` / `input(id, InputRequest)` | Optional v2 §4.2/§6. Only advertised when implemented. Envelope validates the strict body and 256 KiB payload cap before calling. Unknown target/submission → `AdapterNotFoundError` (404); kind mismatch → `HttpError(400)`; replay/conflict/already-resolved/terminal message → `HttpError(409)`. Return `InputResult(inputId, createdSubmissionId?)`; replaying `(submissionId, idempotencyKey)` with the same normalized digest returns the same result |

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
| `VELA_HARNESS_ID` | example server | `/capabilities.harness` and health `harnessId` (default `reference`) |
| `VELA_STATE_DIR` | example server | Enables `FileStateStore` at this directory; otherwise in-memory |
| `VELA_REFERENCE_PENDING` | example server | `1`/`true` enables reference pending/input capabilities |
| `VELA_REFERENCE_REQUEST_ID_MISMATCH` | example server | `conflict` (default, task/API requirement) or `idempotent` (TCK §7.3 duplicate replay) |

## Protocol coverage matrix

| Area | Status in SDK envelope / reference adapter |
| --- | --- |
| v1 endpoints `/health`, `/readyz`, `/capabilities`, `POST /submissions`, `GET /submissions/:id`, `/stream`, `/tools`, `/prepare-sleep`, `/wake` | Implemented. Bearer auth on all; JSON errors; 404 unknown; 401 missing/wrong bearer |
| v1 capabilities vocabulary | `build_capabilities` always emits all required v1 keys; unimplemented features are honest `false`/`"none"` |
| `POST /submissions` validation | `requestId` 1–200 non-blank, `prompt` non-blank, `aggregateId` DNS-1123 label (default `default`), optional `config` §7.3; unknown top-level fields ignored; 64 KiB body cap (413); `202 {submissionId, requestId, created}` (`created` is an additive field) |
| `POST /submissions` idempotency | Same `requestId` + same prompt/aggregate replays existing submission (`created:false`); mismatch policy configurable on reference adapter (default 409 `requestId conflict`) |
| `GET /submissions/:id` | Terminal status/answer/reason/usage/config; non-terminal `state` + unresolved `pendingInputs`; never exposes top-level `artifacts` (decision L) |
| `GET /submissions/:id/stream` | SSE `event: progress` snapshots with monotonic `seq`, `state`, `thinking`, `text`, `tools`, `updatedAt`, optional `pendingInputs`; keepalive comments; clean close on terminal; terminal replay frame; JSON 404 before headers |
| `GET /submissions/:id/tools` | `limit` default 50, integer 1..200 (400 otherwise); opaque cursor validated (400 invalid); stable keyset pagination by `startedAt` (unset sorts last); `{"tools":[],"nextCursor":null}` empty page |
| `POST /submissions/:id/cancel` | Strict body: empty/`{}` or `{"reason": str ≤200 chars}`, unknown fields 400; 501 when unsupported; 404 unknown; terminal `200 settled`; in-flight `202 aborted`; terminal view `unanswered` + `reason:"aborted"` |
| `POST /submissions/:id/input` | 501 unless adapter supports input; strict top-level/payload validation; 320 KiB raw body / 256 KiB serialized payload caps (413); message mode omitted normalizes to `followUp` before digest; idempotency receipts/conflict/already-resolved/kind mismatch/unknown target/terminal message; 202 `{submissionId,inputId,accepted,createdSubmissionId?}`; §7.2 artifacts validated strictly on `kind:"result"` |
| `POST /prepare-sleep` / `POST /wake` | 409 while a run is executing; 200 sleeping/wake ready; interrupted pending runs may sleep and wake with identical pending inputs |
| v2 capabilities | `cancel:"cooperative"`, `runUsage:"final"`, `configRevision:"echo"` in reference; optional `approvals:"live+decisions"`, `subagentCalls:true`, `eventWaits:true` only with `enable_pending=True`; `artifacts`, `handoff`, `agentIdentity`, `inputInjection` not advertised |
| Not implemented (honest gaps) | `GET /submissions/:id/tools/:callId/output` (reserved v2; `toolCallFullOutput:"none"`), `configRevision:"verify"`, live usage (`live+final`), `features.artifacts`/GET artifacts (decision L), handoff/agent identity records, nested tool calls, message injection capability advertisement, parallel pending inputs in the reference adapter, cross-process file locking, durable resume of an in-flight reference run after a process restart |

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

`durableResume` becomes `true` when the reference adapter is constructed with a `FileStateStore`.
The reference adapter reports deterministic submission-level `usage[]` (`runUsage:"final"`) and
carries scripted per-tool `usage` when supplied, so `features.usage` is `true`.

## LangGraph adapter (4.6) integration points

The seam is intentionally framework-neutral. A LangGraph adapter should implement `HarnessAdapter`
with these hooks:

1. **Admission / run state**: `submit()` allocates a submission id through `StateStore`, persists
   the initial graph input/checkpoint (`save_checkpoint` or LangGraph checkpointer serialized into
   `StateStore`), starts the graph in a worker, and returns immediately.
2. **Interrupt → pending**: when the graph hits `interrupt()` (or an approval/event/subagent tool),
   persist the pending entry in the checkpoint (`{id, kind, callId, name, arguments, summary,
   createdAt, expiresAt, decision:null}`) and expose it via `status()` (`state:"interrupted"`,
   `pendingInputs[]`) and `progress()`. `kind` maps to the §4.1 vocabulary
   (`tool_approval`/`clarification`/`subagent_call`/`event`/`custom`).
3. **Input → resume**: `input()` validates receipts by `(submissionId, idempotencyKey)` + digest,
   stores the decision/receipt atomically in the checkpoint, and resumes the graph with
   `Command(resume=payload)` (or `state.approve/reject` semantics) on a worker. All pending entries
   must be resolved before the run continues; partial resolution keeps `state:"interrupted"`.
4. **Sleep / wake**: `prepare_sleep()` succeeds when every in-flight run is `interrupted` with no
   executing tool; `wake()` reloads checkpoints from the store so `status()` returns the same
   pending ids/kinds/arguments and subsequent `/input` resumes the graph. LangGraph's checkpointer
   must be persisted through `StateStore` so this survives a process restart.
5. **Progress / tools / cancel**: emit full `ProgressSnapshot`s on graph/tool transitions; retain
   `ToolCallRecord`s with `paginate_tool_records`; cooperative cancel sets `unanswered` +
   `reason:"aborted"` and closes checkpoints. Declare capabilities only after the TCK measures them
   (e.g. `approvals`, `subagentCalls`, `eventWaits`, `suspend`, `durableResume`, `runUsage`,
   `configRevision`).

## TCK smoke (external target mode)

The reference server can be driven by the repository TCK without spawning the Node runtime:

```sh
VELA_API_TOKEN=tck-external-token-1234567890 \
VELA_PORT=8901 VELA_HARNESS_ID=reference \
VELA_REFERENCE_REQUEST_ID_MISMATCH=idempotent \
python3 sdk/python/examples/reference_server.py &

TCK_TARGET_URL=http://127.0.0.1:8901 \
TCK_TARGET_TOKEN=tck-external-token-1234567890 \
TCK_TARGET_HARNESS=reference \
node --test --test-concurrency=1 tck/test/*.test.mjs
```

Observed results (Node 24, Python 3.14, reference adapter):

- **Group 1 basic**: all 6 subtests pass (capabilities, submit idempotency, terminal status/answer,
  SSE ordering/close, tools pagination, auth/validation/oversize/unknown routes).
- **Group 2 cancel**: validation/unknown and terminal `settled` pass; in-flight/concurrent subtests
  skip because external mode owns its model and cannot hold a TCK mock call open.
- **Group 9 compatibility/capabilities**: all 4 subtests pass.
- **Group 8 reserved fields**: `runUsage` and `config` echo/duplicate pass in
  `VELA_REFERENCE_REQUEST_ID_MISMATCH=idempotent`; `verify`, and scripted artifact/`call_agent`
  subtests skip (external target owns its model; `configRevision:"echo"`).
- **Group 5 suspend**: `prepare-sleep` busy check passes; pending/restart/event subtests skip
  because the default reference adapter does not advertise pending capabilities and external mode
  cannot restart the process.
- **Groups 3/4/6/7**: capability-gated skips because the default reference adapter honestly does
  not advertise approvals/subagent/event/inputInjection/handoff/agentIdentity.
- Summary with `VELA_REFERENCE_REQUEST_ID_MISMATCH=idempotent`: 33 tests, 19 pass, 0 fail,
  14 skipped.

### Protocol ambiguity: duplicate `requestId` with a different prompt

- The task requirement for this SDK says `POST /submissions` with the same `requestId` but a
  different prompt/aggregate returns **409**; the reference adapter defaults to that
  (`request_id_mismatch="conflict"`).
- TCK group 8 (`fields.test.mjs`) sends a duplicate `requestId` with `prompt:"ignored duplicate"`
  and a different `config` and expects **202** with the existing submission, because v2 §7.3 says
  duplicate `requestId` idempotency wins and config is never compared/overridden. The existing TS
  adapters also only look up by `requestId` and ignore prompt differences.
- This SDK exposes the policy on the reference adapter:
  `ReferenceAdapter(request_id_mismatch="conflict" | "idempotent")` (and the example server env
  `VELA_REFERENCE_REQUEST_ID_MISMATCH`). With the default `conflict`, TCK group 8's duplicate
  `requestId` subtest fails with 409; with `idempotent`, all TCK external groups pass/skip as
  listed above. This is reported as a spec/task ambiguity rather than silently choosing one
  behavior.
