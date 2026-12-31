# Bring your own agent: custom runtimes

This guide is for teams that already have an agent (hand-written, or built on a framework Vela does
not ship) and want it to run **inside** Vela: on a Substrate Actor, behind the tenant API, with
Vela's suspend/wake, approvals, sub-agent calls, quotas, tool history and artifacts.

If you only want to *call* agents that Vela already runs, you do not need any of this — use the
[tenant API](api-contract.md) directly.

## The contract

Vela does not care how your agent works internally. To the control plane it is a **runtime**: an
HTTP server that speaks the Runtime Protocol.

- [`runtime-protocol.md`](runtime-protocol.md) — v1, frozen. Every runtime implements all of it.
- [`runtime-protocol-v2.md`](runtime-protocol-v2.md) — v2, frozen, additive. Each v2 feature is
  optional and gated by `GET /capabilities`.
- The [TCK](../tck/README.md) is the executable definition of both. A runtime is compatible when the
  TCK passes against it.
- See [durable recovery semantics](runtime-recovery-semantics.md) for the built-in adapters'
  restart and crash behavior and the evidence behind it.

Rules that are easy to miss:

- **The runtime never calls the control plane.** Sub-agent calls, approvals, clarifications and
  external-event waits are expressed as durable `pendingInputs` on the submission (v2 §4.1). The
  control plane resolves them and resumes the run with `POST /submissions/:id/input` (v2 §4.2).
- **Capabilities declare measured behaviour, not roadmap.** Anything you have not implemented and
  tested is `false` or absent. The control plane and Console degrade cleanly on missing features
  (v2 §8); they do not degrade safely on features that are declared but broken.
- **Submission admission is idempotent by `requestId`.** A duplicate `requestId` returns the
  existing submission; the first admission's config wins (v2 §7.3).
- **Credentials are Vela's.** The runtime receives only its bearer token and the model/tool egress
  configured on the Actor. Do not ship control-plane credentials in the image.

### Actor-side configuration revisions

`features.configRevision` selects how you handle the optional `config` reference on
`POST /submissions`. With `echo`, accept any nonempty digest string. Store the original
reference and return it on `GET /submissions/:id` without consulting the mount or
comparing digests. With `verify`, apply the local checks below to new admissions
that include a reference. In both modes, look up `requestId` first and return the
original submission on a hit, even if its revision is no longer mounted. A retry
never overwrites the reference or returns a config mismatch. Leave the capability
`false` or absent if you do not support references.

- Read `VELA_CONFIG_DIR`, defaulting to `/run/vela/config` if unset or empty. Multiple
  revisions can coexist at `revisions/sha256-<64hex>/`, each with `config.json`,
  `manifest.json` and optional `skills/<name>/`. The manifest has `schemaVersion:1`,
  `configDigest` and `skills` (an array of `{name,image,digest,path}` entries, or `[]`).
  See [v2 §7.3.1](runtime-protocol-v2.md#731-actor-配置挂载176) for the full schema and
  reproducible byte vectors.
- For `verify`, return `400 {"error":"invalid config"}` for a digest that does not match
  `^sha256:[0-9a-f]{64}$` before accessing any config file. Build the directory name
  using the validated hex. Use `revisionId` for audit and echo only.
  Compare the SHA-256 of the exact `config.json` bytes, then execute
  using those same verified bytes. If the revision is missing or unreadable, the config
  is corrupt, or the hash differs, return `409 {"error":"config mismatch"}` before
  creating a submission. Keep `/readyz` independent of per-revision validation.
- Persist the reference with the submission. Keep using it on restart and normal wake.
  If `/input` creates a submission and returns `createdSubmissionId`, persist the
  addressed submission's config reference with the new submission, including when it is
  absent. Replaying the input receipt returns the original IDs. See
  [v2 §7.3.3](runtime-protocol-v2.md#733-输入创建的-submission).
- Advertise `verify` after testing digest matches and mismatches, duplicate `requestId`,
  restart and wake, and the applicable TCK cases. The TCK can point `VELA_CONFIG_DIR` at a
  fixture mount. For deployment, declare where submission state lives using the
  [control-plane profile contract](../control-plane/deploy/kubernetes/README.md#runtime-state-location-and-revert-176).

### Submission identity for tool idempotency

The control plane can send optional `tenantId` and `agentId` fields on `POST /submissions`.
It derives both from the pinned binding for shared and dedicated Agents. Supporting runtimes
check for an existing `requestId` before validating the new fields. On first admission, they
validate the pair and store both strings with the submission. Recovery and replay reuse the
stored values, and `/input`, including messages, cannot supply them. The wire rules are in
[v2 §7.5](runtime-protocol-v2.md#75-submission-identity).

Old runtimes ignore the new fields. For a submission without stored identity, including one
created before the upgrade, use the existing `VELA_TENANT_ID` / `VELA_AGENT_ID` pair when
both values are nonblank. Otherwise tools run without an idempotency key. A complete submission
identity takes precedence over the environment pair, and the runtime warns once if the two
differ. The comparison ignores hex letter case in the Agent UUID. Tool keys use the
original strings from the selected source. See
[recovery X1](runtime-recovery-semantics.md#x1-external-effects-and-idempotency).

Advertise `features.submissionIdentity: true` only after persisting the identity, using it
for tool keys, and passing the corresponding TCK, including restart recovery and replay.
Until then, leave the capability absent or set it to `false`. The control plane continues to
dispatch submissions during a rolling upgrade, including to older runtimes. It warns at most once
per Actor client instance for every dedicated Actor whose capability is absent or `false`.

Pi advertises support with its PostgreSQL store. OpenAI Agents and LangGraph advertise support
with durable file state. Deploy OpenAI Agents with `VELA_STATE_DIR` on a durable volume and
configure the same for LangGraph to enable its file store. LangGraph's memory store declares
`false`, and the Python SDK reference adapter omits the capability.

Leave both fallback environment variables unset when multiple dedicated Agents share an
ActorTemplate. New submissions that carry identity still get scoped tool keys on upgraded
runtimes. The startup warning for a missing environment pair describes the fallback for
submissions without stored identity.

## Choose an integration path

| Path | When | You write |
| --- | --- | --- |
| **A. Python SDK** (recommended) | Your agent is Python | A `HarnessAdapter` subclass. `RuntimeServer` owns routing, auth, validation, limits, SSE, error mapping and Substrate Actor mode |
| **B. Implement the protocol** | Any other language | The full v1 HTTP surface, the v2 features you need, and Actor mode (below) |
| C. Add an adapter to `runtime/` | TypeScript, upstreamed into Vela | A `HarnessAdapter` in `runtime/src`, selected by `VELA_HARNESS_ADAPTER`. Requires a PR to this repository |

### A. Python SDK

`sdk/python/vela_runtime_sdk` is a standard-library-only package. Implement
`vela_runtime_sdk.adapter.HarnessAdapter`; the method-by-method contract is in the
[SDK README](../sdk/python/README.md#adapter-seam-contract). Start from:

- `vela_runtime_sdk/reference.py` — a minimal deterministic adapter (v1 only).
- `vela_langgraph_adapter/` — a complete adapter: model loop, tools, durable pending/approval,
  `/input` resume, cooperative cancel, `publish_artifact`, durable restart.
- `examples/reference_server.py` / `examples/langgraph_server.py` — process entry points.

Minimal shape:

```python
from vela_runtime_sdk import FileStateStore, RuntimeServer
from vela_runtime_sdk.adapter import HarnessAdapter
from vela_runtime_sdk.protocol import build_capabilities


class MyAdapter(HarnessAdapter):
    def __init__(self, harness_id: str | None, store):
        self._harness_id = harness_id or "my-agent"
        self._store = store

    @property
    def harness_id(self) -> str:
        return self._harness_id

    def capabilities(self):
        # The label ("my-agent") is what you register as harnessAdapter.
        return build_capabilities("my-agent", {"cancel": "cooperative"})

    # open / close / health / ready / submit / status / progress / tool_calls /
    # prepare_sleep / wake, plus optional cancel / input / artifact_content.
    ...


server = RuntimeServer(
    adapter_factory=lambda harness_id: MyAdapter(harness_id, FileStateStore("/var/lib/vela/state")),
)
server.start()
```

Two identifiers are easy to confuse:

- **`capabilities().harness`** is the adapter *label* (for example `langgraph`). Registration
  requires it to equal the Agent's `harnessAdapter`.
- **`harness_id`** identifies one runtime instance in `/health`. In Actor mode `RuntimeServer`
  derives it as `<VELA_HARNESS_PREFIX>:<atespace>/<name>` and passes it to `adapter_factory`;
  standalone it passes `None`.

Use `FileStateStore` (or your own `StateStore`) on storage that survives restarts and set
`durableResume` only when it does. `submit` must return immediately; run the agent in the
background and persist everything `status`, `progress` and `tool_calls` need to answer after a
restart or a `prepare-sleep`/`wake` cycle.

### B. Implementing the protocol directly

Implement, with `Authorization: Bearer <VELA_API_TOKEN>` on every route except the Actor wakeup
probe:

- v1: `GET /health`, `GET /readyz`, `GET /capabilities`, `POST /submissions`,
  `GET /submissions/:id`, `GET /submissions/:id/stream` (SSE), `GET /submissions/:id/tools`,
  `POST /prepare-sleep`, `POST /wake`.
- v2, only for features you declare: `POST /submissions/:id/cancel` (§3),
  `POST /submissions/:id/input` (§4.2, §6), `artifacts[]` on `GET /submissions/:id` and
  `GET /submissions/:id/artifacts/:artifactId/content` (§7.2).

**Substrate Actor mode** (required to run on Substrate; see
[runtime-protocol.md](runtime-protocol.md#substrate-actor-wakeup-probe)):

- When `VELA_ACTOR_METADATA_DIR` is set, read `atespace`, `actor-name` and `actor-uid` from it.
- Start **dormant**. Answer the headerless `GET /readyz` wakeup probe by opening (or waking) the
  harness and returning health with `identity: {atespace, name, uid}`. For the `ate-golden` Actor,
  return `{state: "golden", identity}` without opening.
- Answer authenticated `GET /health?controlPlane=1` with health plus `identity`, **without**
  activating anything.
- While dormant, `GET /capabilities` is still served and `POST /prepare-sleep` returns
  `200 {state: "dormant"}` without touching the harness; harness routes answer `503`.
- `POST /prepare-sleep` returns `409` while a run is executing and succeeds when idle or when every
  in-flight run is `interrupted` on pending inputs (v2 §4.7).

`runtime/src/server.ts` (TypeScript) and `sdk/python/vela_runtime_sdk/envelope.py` (Python) are two
reference implementations of this envelope.

## Validate with the TCK

Run your runtime locally, then drive it with the TCK in external-target mode:

```sh
TCK_TARGET_URL=http://127.0.0.1:8901 \
TCK_TARGET_TOKEN=<runtime bearer token> \
TCK_TARGET_HARNESS=my-agent \
node --test --test-concurrency=1 tck/test/*.test.mjs
```

Groups for capabilities you do not declare skip; everything you declare must pass.

External mode cannot script your model, hold a model call open or restart your process, so
in-flight cancel, pending/approval, restart and event-wake subtests skip there (spawned mode is
limited to the built-in adapters). Cover those flows in your own tests: point your runtime at a
scripted OpenAI-compatible mock (the zero-dependency `tck/lib/mock-model.mjs` is reusable) and
exercise submit → pending → `/input` → restart → terminal, as the SDK's `unittest` suite does with
`ReferenceAdapter(enable_pending=True, script=...)`. See [`tck/README.md`](../tck/README.md).

## Package as a Substrate Actor

Copy [`sdk/python/deploy/substrate/`](../sdk/python/deploy/substrate/README.md) as a template:

- `Dockerfile` — non-root (UID/GID 10001), hash-verified dependencies, writable `/var/lib/vela`.
- `actor-template.json` — projects Actor metadata into `/run/ate`, sets `VELA_ACTOR_METADATA_DIR`
  and `VELA_HARNESS_PREFIX`, and passes `VELA_API_TOKEN` and model settings.
- `smoke-image.sh` — boots the image and checks the Actor-mode wakeup and authenticated routes.

Pin the image by digest. Give the Actor an egress policy for exactly the hosts your agent needs
(model API, tool backends) before the first resume.

## Register the Agent

Register through the admin API with `harnessAdapter` set to your capabilities label
([api-contract.md](api-contract.md), "harnessAdapter"):

```sh
curl -X POST "$BASE/admin/v1/tenants/$TENANT_ID/agents" \
  -H "Authorization: Bearer $ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"my-agent","actorName":"my-agent-1","clusterId":"lab","atespace":"vela",
       "credentialRef":"vela","isolationPolicy":"shared","harnessAdapter":"my-agent"}'
```

- The name must be DNS-1123-label-like (`[a-z0-9-]`, 1–63 characters).
- Registration probes `GET /capabilities`: a different `harness` label is `409`; an unreachable
  runtime is `503`.
- `shared` binds an existing, running Actor.
- `dedicated` creates one Actor per aggregate on demand and needs the cluster profile to map your
  adapter to an ActorTemplate: `adapterTemplates: {"my-agent": "<template-name>"}`. There is no
  fallback to another adapter's template.
- `harnessAdapter` is immutable; switching adapters means registering a new Agent.

After that, the agent is used like any other: `POST /v1/requests` from your application, approvals
and pending inputs in Console, tool history, quotas and `producedArtifacts` through the tenant API.

## Checklist

- [ ] v1 endpoints implemented; `requestId` admission idempotent
- [ ] Every declared capability implemented and covered by the TCK; everything else `false`/absent
- [ ] No outbound calls to the control plane; waits expressed as `pendingInputs`
- [ ] State survives restart and `prepare-sleep`/`wake` if `durableResume` is declared
- [ ] Actor mode: dormant start, `/readyz` wakeup with identity, `/health?controlPlane=1` observes only
- [ ] Image pinned by digest, non-root, minimal egress
- [ ] `capabilities().harness` equals the registered `harnessAdapter`
