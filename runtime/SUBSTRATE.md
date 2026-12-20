# Substrate real-cluster integration

Verified on 2026-12-16, Asia/Shanghai; re-verified on Substrate v1.1.0 on
2026-12-17.

## Environment

- Host: `aiinsight-cubesandbox`
- Kind cluster: `substrate`
- kubectl context: `kind-substrate`
- Substrate: **v1.1.0** (release `16a64bf`; the earlier verification used the
  `b5c09f0` snapshot, see "Retired patches" below)
- CNI: Calico v3.31.0 (VXLAN), because kindnet does not enforce NetworkPolicy
- Experiment namespace / atespace: `vela-runtime`
- Actor: `runtime-1`
- sandbox class: gVisor

Install: see `deploy/substrate/README.md`. On kind the cluster must be created
with `disableDefaultCNI: true` and a CNI that enforces NetworkPolicy, then
`ate-setup deploy ate-system --kind --context kind-substrate` with
`--ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/vela-control-plane/sa/vela-control-plane`.

`ax-demo` was neither modified nor depended on.

## Passed: PostgreSQL direct TLS

node-postgres inside the Actor uses:

- `sslnegotiation: "direct"`
- `rejectUnauthorized: true`
- a dedicated CA
- DNS name `pg-direct-tls.vela-runtime.svc.cluster.local`

Evidence:

```text
Actor state: ACTOR_STATE_RUNNING
PG: vela-runtime|t|TLSv1.3|TLS_AES_256_GCM_SHA384|<gateway-ip>
egress: SNI=pg-direct-tls.vela-runtime.svc.cluster.local
egress: passthrough=<service-ip>:5432 code=200
```

Standard PostgreSQL SSLRequest-first is still unsupported and is not
equivalent to direct TLS.

The current Substrate release enforces passthrough on the ClientHello SNI
(`SNIRules` on CONNECT); v1.1.0 therefore needs the exact Service DNS name in
the policy (`deploy/substrate/egress-policy.json`), not a wildcard. The PG
client still verifies the CA and hostname against the exact DNS name.

## Passed: prepare-sleep → suspend/resume

Real flow:

1. Actor submitted `abcd`, completed with `length=4`.
2. `POST /prepare-sleep` closed the Harness, storage, and PG pool.
3. `kubectl-ate suspend actor runtime-1 -a vela-runtime`.
4. Confirmed `ACTOR_STATE_SUSPENDED`.
5. `kubectl-ate resume actor runtime-1 -a vela-runtime`.
6. The wakeup probe reconnected to PG during `RESUMING`, acquired a new
   lease, and restored the Harness.
7. Confirmed `ACTOR_STATE_RUNNING`.

Results:

```text
initial_epoch=1
resumed_epoch=2
preserved_submission=8
same requestId returned submission=8
new_submission=17 completed with length=5
```

This proves the "prepare then sleep" contract. Freezing a snapshot that
contains live PG connections and a Harness without calling `/prepare-sleep`
is still not declared safe.

## Actor workspace and durable volumes

The runtime installs the full pi coding tool set (`read`/`write`/`edit`/`bash`, `tool_search`,
and `codemode`) for real models. Each conversation runs in its own directory under
`VELA_WORKSPACE_ROOT` (default `$HOME/workspace`):

```text
$VELA_WORKSPACE_ROOT/<conversationId>/
```

The directory is created recursively on first tool use, and one `NodeExecutionEnv` per
conversation is cached for the runtime's lifetime; its child processes are killed on dispose.
The Actor template should set `VELA_WORKSPACE_ROOT` to a mounted durable volume so files written
by `bash`/`write`/`edit`/`codemode` survive suspend/resume. On the kind experiment the default
`$HOME/workspace` lives in the Actor's writable layer and is lost on suspend; mounting a volume
and pointing the variable at it is a follow-up, not part of the checks above.

The OpenAI Agents adapter stores its durable metadata (session history, submissions, retained
tool records, `RunState` checkpoints) under `VELA_STATE_DIR` (default `$HOME/.vela-state`), which
is deliberately **not** under `VELA_WORKSPACE_ROOT`: the agent's file tools are confined to its
workspace, but `bash` is unsandboxed, so metadata must be a real path away rather than a relative
hop. Point `VELA_STATE_DIR` at a durable volume as well, or the adapter loses the ability to
resume a run after suspend.

Tool hardening shared by both adapters: a shell gets only a benign system allow-list, never the
host environment (`VELA_API_TOKEN`, `VELA_LLM_API_KEY`, `VELA_DATABASE_URL`, `VELA_PG_CA_PEM`,
... are not visible to `env`); `read`/`write`/`edit` reject paths outside the conversation
workspace, including symlink escapes; and `bash` always has a timeout (default 120 s, maximum
600 s) that kills the whole process group. This is a credential/path boundary, not a container:
`bash` can still read absolute host paths, so the Actor is the real isolation boundary.

The earlier round-trip output `length=N` comes from the deterministic test-only `echo` tool; real
acceptance must exercise `read`/`write`/`bash`/`codemode` under an AgentGateway model.

## Harness adapter selection

The runtime HTTP envelope (`runtime/src/server.ts`) is adapter-agnostic; `VELA_HARNESS_ADAPTER`
selects the in-process harness behind it, and `harnessId` stays
`<VELA_HARNESS_PREFIX>:<atespace>/<actorName>`:

- `pi-durable` (default): the reference implementation in
  `runtime/src/adapters/pi-durable/adapter.ts`. Set it explicitly in the Actor template, or omit
  it, for the current behaviour.
- `openai-agents`: dynamically loads `runtime/src/adapters/openai-agents/index.js` and calls
  `createOpenAIHarnessAdapter(options)`. It needs its own Actor template/image plus per-Actor
  egress/Secret handling; the module is not a build-time dependency.

The adapter is **part of the harness**: switching adapters means a new Actor/harness generation,
never a hot switch inside a live Actor, and history/submissions are not migrated. The adapter is
constructed but not opened at startup, so `/readyz` remains the only wakeup path and
`/capabilities` is still served statically.

## Retired patches

The earlier snapshots (`b5c09f0` and the local bundle built from it) needed
three patches that are **all in upstream v1.1.0**; the patch files and the two
custom substrate images are gone from this repository:

| Patch | Upstream v1.1.0 |
| --- | --- |
| `allow-resuming-egress` | `validateActor` allows `RESUMING` |
| `activate-networking-before-wakeup` | `ActivateEgress` before `WaitAll`, `ActivateIngress` after |
| `allow-wildcard-tls-passthrough` | SNI rules enforced at ClientHello |

## Platform gaps found (in the old snapshot)

The original implementation had a two-layer wakeup-egress deadlock:

1. `atenet` allowed egress only in `ACTOR_STATE_RUNNING`, but the wakeup probe
   runs in `ACTOR_STATE_RESUMING`.
2. `ateom-gvisor` activated Actor networking only after the wakeup probe
   succeeded, while the probe itself needed egress to restore durable state.

Both are fixed upstream; nothing in this repository patches Substrate any more.

## Next gates

Gin and Redis can now move to the next stage, but should still proceed in
order:

1. Gin handles only the control plane and authentication; it never owns a
   Harness.
2. Request and outbox rows are persisted in the same PG transaction.
3. Redis Stream is replayable delivery only, never the source of truth.
4. The Dispatcher ACKs only after durable admission into the Actor.
5. Add external Actor recovery scanning and wakeup.

Before a production design, still to verify: PG HA, certificate rotation,
exact SNI policy, abnormal freeze, external tool cancellation on lease loss,
and multi-tenant DB role/RLS.

## AgentGateway integration readiness

The runtime supports the pi-ai AgentGateway provider, but the real cluster has
no injected key and no 443 egress yet, so only code and offline configuration
were completed; real model calls are not claimed to pass.

Enabling requires all of the following:

1. Create/update a dedicated Secret in `vela-runtime` with key
   `AGENTGATEWAY_API_KEY`; commands and verification output must never print
   the value.
2. The Actor runtime template injects `AGENTGATEWAY_API_KEY` via
   `secretKeyRef` and sets `VELA_MODEL_PROVIDER=agentgateway`,
   `VELA_MODEL_ID=<registered model>`.
3. Add AgentGateway 443 egress for each Actor that uses real models; the
   current policy is per-Actor and is not inherited from runtime-1.
4. For existing Actors, call `/prepare-sleep` first, then update the template
   and suspend/resume.
5. Verify the model answer, PG durable admission, and resumption after
   suspend/resume with a new requestId; do not use deterministic `length=N`
   as real-model acceptance.

The current gateway enforces passthrough on the exact SNI hostname, so an
expansion to wildcard 443 is no longer forced by the platform; it must still
be recorded as an experiment-level egress expansion and never claimed as
production isolation.
