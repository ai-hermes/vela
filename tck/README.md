# Vela Runtime Protocol TCK

The Technology Compatibility Kit is the executable definition of the Runtime Protocol
(`docs/runtime-protocol.md` v1 and `docs/runtime-protocol-v2.md` §10.3). It is a **black-box**
harness: it spawns the built runtime (`runtime/dist/server.js`) as a separate process and drives
it only over HTTP/SSE, acting as the control plane (submit, poll, stream, tools, cleanup). It
never imports runtime or adapter source code, so any adapter can be checked with the same suite.

## Design

- **Black-box process launch** — `lib/runtime-process.mjs` spawns one runtime per adapter with
  `VELA_PORT=0`, discovers the ephemeral port from the `{"event":"listening",...}` stdout line,
  waits for `/health` 200, captures stderr for diagnostics, and always stops the child and removes
  temp directories.
- **Scripted mock model** — `lib/mock-model.mjs` is a zero-dependency OpenAI-compatible Chat
  Completions server. Each request consumes the next turn from a script (text, tool calls,
  usage, delay) with call tracking and `waitForCalls`. Both adapters point at it via
  `VELA_LLM_BASE_URL`.
- **Capability gating** — `lib/checks.mjs` validates `/capabilities` first. Optional checks run
  only when declared; unknown capability keys are ignored, `protocolVersion` `"1"` and `"2"` are
  both accepted, and `cancel` may be a boolean or the v2 `"cooperative"`/`"abort"` values.
  Missing/`false` capabilities must degrade cleanly rather than crash.
- **Zero dependencies** — Node.js 24 ESM `.mjs` using `node:test`, `node:http`, `fetch`,
  `node:child_process`, `node:assert`. No `package.json` or lockfile is added.

## Case groups

Currently implemented (v2 §10.3 items 1 and 9):

| File | Group | Coverage |
| --- | --- | --- |
| `test/basic.test.mjs` | 1 — Basic (v1 regression) | capabilities structure; submit idempotency; status/answer terminal state; SSE seq ordering and terminal close/reconnect; tools empty page and pagination stability; auth/submission/body/oversize/method error bodies and status codes |
| `test/capabilities.test.mjs` | 9 — Compatibility / capabilities consistency | capability vocabulary and harness identity; `/health` and `/readyz`; v1 consumer flow with additive tolerance (unknown request field); declared capabilities match measured tool history/arguments/output; unsupported `cancel`/`input` endpoints fail with JSON 404/501 and path-only full output is not served |

Future groups (2 cancel, 3 approval, 4 subagent/event, 5 suspend/sleep, 6 input/message,
7 handoff, 8 reserved fields) will be added as `test/*.test.mjs` modules using the same
`lib/` helpers, gated on the capabilities declared by `/capabilities`.

## Adapter configuration

Both adapters are started by the same `runtime/dist/server.js` with `VELA_HARNESS_ADAPTER`:

| Adapter | Selected by | Extra environment |
| --- | --- | --- |
| `pi-durable` | `VELA_HARNESS_ADAPTER=pi-durable` | `VELA_DATABASE_URL` from `TCK_DATABASE_URL` (default `postgresql://vela:local-vela-only@127.0.0.1:55439/vela`), `VELA_SCHEMA` from `TCK_SCHEMA`/`VELA_SCHEMA` (default `vela`), `VELA_LLM_API=openai-completions` |
| `openai-agents` | `VELA_HARNESS_ADAPTER=openai-agents` | temp `VELA_STATE_DIR`, `VELA_LLM_API=chat_completions` (adapter module is loaded from built `dist/`) |

Common env: unique `VELA_HARNESS_ID`, `VELA_API_TOKEN`, `VELA_HOST=127.0.0.1`, `VELA_PORT=0`,
temp `VELA_WORKSPACE_ROOT`, mock `VELA_LLM_BASE_URL`/`VELA_LLM_MODEL`/`VELA_LLM_API_KEY`.
Ambient `VELA_*`, AgentGateway and OpenAI env vars are stripped from the child process.

## Running locally

Requirements: Node.js ≥ 24, a built runtime (`cd runtime && npm ci --ignore-scripts && npm run build`),
and for `pi-durable` a PostgreSQL database migrated with `npm run migrate`.

```sh
# from the repository root
cd runtime && (npm run pg:up || true) && npm run migrate && npm run build && cd ..
node --test --test-concurrency=1 tck/test/*.test.mjs
```

Override the database/schema with `TCK_DATABASE_URL` and `TCK_SCHEMA` if needed. `pi-durable`
uses PostgreSQL while `openai-agents` uses its temp state directory; both adapters are exercised
sequentially inside each test file.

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
