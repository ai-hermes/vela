# Substrate real-cluster integration

Verified on 2026-12-16, Asia/Shanghai; re-verified on Substrate v1.1.0 on
2026-12-17; lab setup re-verified on vela-01 on 2026-12-23.

## Environment

- Host: `vela-01`, Debian 12, root; kernel **6.12.95** from `bookworm-backports`
  (Substrate v1.1.0 needs Linux >= 6.7 / >= 6.6.23 for overlayfs `lowerdir+`;
  6.1 fails at Actor rootfs compose with `invalid argument`)
- Kind cluster: `substrate`
- kubectl context: `kind-substrate`
- Tools: Docker (`docker.io`), kind v0.32.0, kubectl, `kubectl-ate` built from
  Substrate v1.1.0 source (`go build -mod=vendor -o /usr/local/bin/kubectl-ate
  ./cmd/kubectl-ate`); local registry `kind-registry` on `127.0.0.1:5001`
  (`registry:3`)
- Kind node mounts host `/var/lib/ate` at `/var/lib/ate` so Actor
  rootfs/overlayfs lives on real ext4, not the node overlay
- Substrate: **v1.1.0** (release `16a64bf`; the earlier verification used the
  `b5c09f0` snapshot, see "Retired patches" below)
- CNI: Calico v3.31.0 (VXLAN), because kindnet does not enforce NetworkPolicy
- Experiment namespace / atespace: `vela-runtime`
- Actor: `runtime-1`
- sandbox class: gVisor

Install: see `deploy/substrate/README.md`. On kind the cluster must be created
with `disableDefaultCNI: true`, `podSubnet: 10.244.0.0/16`,
`serviceSubnet: 10.96.0.0/12`, the PodCertificateRequest/ClusterTrustBundle
feature gates and a CNI that enforces NetworkPolicy, then:

```bash
go run -mod=vendor ./cmd/ate-setup deploy ate-system \
  --kind --kind-cluster-name substrate --context kind-substrate \
  --credential-provider='{"name":"k8s.io"}' \
  --image-repo localhost:5001/agent-substrate/substrate --image-tag v1.1.0 \
  --sandbox-classes=gvisor --rollout-timeout 5m \
  --ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/vela-control-plane/sa/vela-control-plane
```

Use `--kind-cluster-name substrate` (not the default `kind`) and
`--rollout-timeout` (kebab-case). kubectl-ate admin commands need an
`api.ate-system.svc` audience token via `--context kind-substrate --token-file
/root/.ate/token`; do not use the shared `ate-client` token in production.
GVisor asset: atelet normally fetches
`gs://gvisor/releases/release/20261207.3/x86_64/gvisor.tar.zstd`; if GCS is slow
or blocked, pre-seed `/var/lib/ate/sandbox-asset-cache/entries/<sha256("sha256:<asset-sha>")>/data`
with the extracted release + `meta.json` and verify workers become Ready.
Kind clusters are not restored automatically after a host reboot; recreate the
cluster/CNI/registry wiring, re-seed the cache if needed, restore local secrets
from their 600 files, and redeploy in order (no automated recovery script in
this repository).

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

Re-verified on the lab (2026-12-23): `VELA_MODEL_PROVIDER=agentgateway` and
`VELA_MODEL_ID=deepseek-v4.1-flash` complete real model requests, and the Actor
egress policy carries exact SNI
`agentgateway-aii.datarangers-onpremise.volces.com` on port 443.

- `AGENTGATEWAY_API_KEY` is a secret. ActorTemplate v1.1.0 `EnvVar` supports
  only a literal `value` (there is no `secretKeyRef`). Keep the key in a mode-
  600 file or Kubernetes Secret out of band, inject it as a literal env value
  carefully, and never print/log it or commit it to git.
- Model env used in the lab: `VELA_MODEL_PROVIDER=agentgateway`,
  `VELA_MODEL_ID=deepseek-v4.1-flash`. The runtime catalog default
  `gpt-6-astra` currently fails upstream with HTTP 400
  `reasoning effort minimal` (the runtime maps thinking `off` to `minimal`);
  do not use it as the lab default.
- Model verification: `/readyz` validates provider/model/key selection locally,
  but an upstream model rejection only appears on the first model call. After
  resume, submit a request and check a completed answer with
  `answer.provider:"agentgateway"` and
  `answer.model:"deepseek-v4.1-flash"`; do not use the deterministic
  `length=N` echo result as real-model acceptance.
- Each Actor needs its own EgressPolicy for the gateway host before first
  resume; the control-plane profile `egressRules` and
  `deploy/substrate/egress-policy.json` both carry the exact SNI rule (no
  wildcard).
- For existing Actors, call `/prepare-sleep` first, then create/update the
  template (prefer `kubectl-ate update actor --template`, which preserves the
  Actor UID) and suspend/resume; never recreate an Actor pinned to
  `actor_bindings`.
