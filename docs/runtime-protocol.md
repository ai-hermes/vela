# Runtime Protocol v1

The contract between a Vela **runtime** (which owns a durable agent harness) and a **control
plane**. It is deliberately harness-neutral: the shapes below are what any adapter implements, and
a reference adapter (`pi-durable`) is the current producer. Nothing in this document exposes an
adapter's internal task, live-state, or document types; a control plane must not depend on them.

- Producer today: `runtime/` (`@earendil-works/pi-durable` 1.8.0).
- Transport: HTTP + Server-Sent Events, same origin and authentication as the other runtime
  endpoints.
- Version: `1`. Unknown fields are ignored; adding a field is compatible, changing or removing one
  is not (bump the version).

Runtime endpoints require `Authorization: Bearer <VELA_API_TOKEN>`. The existing
[Substrate Actor wakeup probe](#substrate-actor-wakeup-probe) is the sole exception. Errors are
JSON `{ "error": "<message>" }` with a non-200 status.

## Capabilities

`GET /capabilities` returns the harness label and the feature set. It is static: it is served
without opening an actor, so a control plane can negotiate before waking one. It still requires
the normal bearer token.

```json
{
  "protocolVersion": "1",
  "harness": "pi-durable",
  "features": {
    "toolCallArguments": "live+history",
    "toolCallDetails": "live+history",
    "toolCallOutput": "live+history",
    "nestedToolCalls": true,
    "toolCallHistory": true,
    "toolCallPagination": true,
    "toolCallFullOutput": "path-only",
    "thinking": true,
    "images": true,
    "usage": true,
    "cancel": false,
    "suspend": true,
    "durableResume": true
  }
}
```

A feature value is a boolean or one of the enum strings:

| value           | meaning                                                       |
| --------------- | ------------------------------------------------------------- |
| `"live"`        | carried only by the streaming `progress` channel              |
| `"history"`     | carried only by retained tool records                          |
| `"live+history"`| both                                                           |
| `"path-only"`   | history exposes only a spill-file path, never the bytes        |
| `"none"`        | absent                                                         |

Absent capabilities are reported as `false` (boolean features) or `"none"` (channel features).

## Tool call history

`GET /submissions/:id/tools?limit=&cursor=` returns the retained tool records of one submission.

- `limit` defaults to `50` and must be an integer in `1..200`; anything else is `400`.
- `cursor` is opaque. A client echoes the previous response's `nextCursor` back unchanged. An
  unreadable cursor is `400`.
- Records are ordered by `startedAt` ascending; a record with no start time sorts last by write
  order. Pagination is stable: a cursor never repeats or skips a record, including when newer rows
  are appended between pages.
- An unknown or never-placed submission is `404 {"error":"submission not found"}`.
- A submission with no tool calls is `200` with `{ "tools": [], "nextCursor": null }`.

Response:

```json
{ "tools": [ToolCallRecord, ...], "nextCursor": "opaque-or-null" }
```

`nextCursor` is `null` exactly when the scan is exhausted. The next request uses the same `limit`
and the returned cursor.

### `ToolCallRecord`

```jsonc
{
  "callId": "call_abc",                 // model-issued or nested call id
  "name": "bash",
  "kind": "model",                      // "model" | "nested"
  "parentCallId": null,                 // the calling call's id for a nested call, else null
  "status": "done",                     // see below
  "isError": false,
  "error": null,                        // a single, bounded line, or null
  "arguments": { "command": "ls" },     // bounded
  "output": [ { "type": "text", "text": "..." } ], // model-visible content; bounded
  "details": { "fullOutputPath": "..." },          // UI channel; bounded, opaque
  "structuredOutput": { ... },          // optional; what a program calling the tool receives
  "diagnostics": [ { "severity": "warn", "message": "...", "code": "truncated" } ],
  "usage": { ... },                     // optional
  "startedAt": 1700000000000,           // epoch ms
  "endedAt": 1700000000010,             // epoch ms, or null when unknown
  "durationMs": 10,                     // or null when unknown
  "truncated": true,                    // any field was bounded
  "originalBytes": 12345                // optional; the pre-bound serialized size
}
```

Status values: `pending`, `running`, `sleeping`, `waiting`, `done`, `error`, `blocked`,
`interrupted`, `aborted`, `unavailable`.

Field notes:

- `arguments` is always a JSON object; it is `{}` when the arguments were unavailable.
- `output` is the model-visible content. `v1` pins only `{"type":"text","text":...}`; any other
  shape (an image in particular) is passed through as an opaque tagged object and a control plane
  must not inspect it beyond `type`.
- `details` is an opaque UI channel. A tool that spilled its full output, such as `bash`, reports
  the spill path here (`details.fullOutputPath`). The bytes behind that path are **not** served in
  v1: `toolCallFullOutput` is `"path-only"`, and `GET /submissions/:id/tools/:callId/output` is
  reserved for v2.
- `error` is a single line of at most 512 characters.
- `diagnostics` is a bounded list; each message is at most 2048 characters.
- `truncated` is set when any field was bounded. `originalBytes`, when present, is the serialized
  size before bounding.
- A record is bounded to **64 KiB total**, with per-field budgets (arguments 8 KiB, output 24 KiB,
  details 24 KiB, structured output 8 KiB, usage 4 KiB). A client must not assume a field is
  complete when `truncated` is true.
- `adapter` is reserved for a future adapter extension (`{ "harness": "...", "ref": { ... } }`); a
  control plane treats `ref` as opaque. The current producer does not emit it.

### Retention

- A conversation keeps the newest **1024** index rows. As a row overflows, its detail record is
  retired in the same commit, so the history is bounded per conversation. Older calls simply
  disappear from history — request them while they are still retained.
- Records are written once, when the call settles. A rerun after a crash rewrites the same task's
  record in place, so a call has at most one row.

### Fallback without an index

When a conversation has no retained index row naming the submission (for example a conversation
whose tools ran before retention was installed), the runtime derives records from the committed
transcript range `[submission.entry, submission.answer]`'s tool-result entries. That fallback:

- covers model-issued calls only (nested calls never enter the transcript);
- has no retained `details`, so `details` is generally absent;
- otherwise fills `callId`, `name`, `arguments`, `output`, `diagnostics`, `usage`, `isError`,
  `error`, and timing from the entries.

A client should treat a missing field as unavailable rather than as an error.

## Progress extension

The existing `progress` SSE event (`GET /submissions/:id/stream`) is extended additively. Every
existing field keeps its meaning; `tools[]` elements gain:

```jsonc
{
  "callId": "call_abc",
  "name": "bash",
  "status": "running",
  "arguments": { "command": "ls" },  // bounded; best effort
  "details": { "fullOutputPath": "..." }, // bounded summary
  "diagnostics": [ { "severity": "warn", "message": "..." } ],
  "output": "restricted running output",
  "droppedBytes": 0,
  "droppedLines": 0,
  "elapsedMs": 12
}
```

`arguments` for a model-issued call is mapped from the in-flight `generation.message` tool calls
by `callId`. That partial can be absent — a single-shot provider never commits one, and the
harness clears the generation when the tool round starts — so `arguments` is best effort and a
client must tolerate its absence. `details` and `diagnostics` come from the live tool slot and are
bounded; they are the same channel the retained record's `details`/`diagnostics` describe.

## Version and compatibility

- The protocol version is a string (`"1"`). A control plane reads `/capabilities` and adapts.
- Adding an optional field or a feature is compatible. A producer must not remove or change an
  existing field's meaning within a version.
- A consumer must ignore fields it does not know, must tolerate a feature being `false`/`"none"`,
  and must treat `truncated`/missing optional fields as unavailable rather than as an error.

### Substrate Actor wakeup probe

When `VELA_ACTOR_METADATA_DIR` is set, the runtime handles `GET /readyz` as the Substrate wakeup
probe before checking the bearer token. The exception applies only to that method and path in
Actor mode. Standalone `GET /readyz`, `POST /wake`, and all other runtime routes require the
bearer token.

The probe opens a dormant harness or wakes a sleeping harness and returns health with
`identity: {atespace, name, uid}` from the mounted `atespace`, `actor-name`, and `actor-uid`
files. For `ate-golden` it returns `{state: "golden", identity}` without opening the harness.
The Actor harness ID is derived as `VELA_HARNESS_PREFIX:atespace/name`. If `VELA_HARNESS_ID` is
set explicitly, it must match the derived ID for ordinary Actor activation.

### Authenticated health observation

The Substrate runtime envelope supports `GET /health?controlPlane=1`. It returns the ordinary
authenticated health document plus `identity: {atespace, name, uid}` read from mounted Actor
metadata. It only observes state and never opens or activates the harness. The default `/health`
response is unchanged. A control plane using this observation for a pinned binding must require
complete matching identity on every response. An older runtime that omits identity cannot serve
pinned live tool history through this path. The control plane answers `503` for that live read and
continues to serve any available suspend or final snapshot without waking the Actor.

## Future adapter extension point

`features` and `ToolCallRecord` are harness-neutral. A third-party harness (for example an OpenAI
Agents SDK adapter) implements the same endpoint and record shape and reports its own `harness`
label. Adapter-specific correlation data goes in the optional, opaque `adapter` field
(`{ "harness": "...", "ref": { ... } }`); a control plane must not interpret `ref`. The reference
`pi-durable` adapter currently emits no `adapter`.

## Edges

- **Actor not available.** The history endpoint resolves the runtime first; while an actor is
  dormant or not ready it answers `503` like the other endpoints. `/capabilities` is static and is
  served in that state too.
- **Retention.** See above: history is per conversation and bounded; absence means the call aged
  out or the conversation never retained it.
- **Full output.** v1 is path-only. `details.fullOutputPath` is a path inside the actor's
  workspace; the runtime does not serve its bytes. A v2 endpoint may add a bounded download.
- **Cancel / suspend.** `cancel` is not implemented (`false`); `suspend` and `durableResume` are
  the harness's existing park/restart behaviour.
