# Substrate real-cluster integration

Verified on 2026-12-16, Asia/Shanghai.

## Environment

- Host: `aiinsight-cubesandbox`
- Kind cluster: `substrate`
- kubectl context: `kind-substrate`
- Substrate commit: `b5c09f0c6071db1b1642c7b393cf4b8b0cd0c46e`
- Install directory: `/root/workspace/substrate-b5c09f0-r1`
- Experiment namespace / atespace: `vela-runtime`
- Actor: `runtime-1`
- sandbox class: gVisor

Install command:

```bash
cd /root/workspace/substrate-b5c09f0-r1
CLUSTER_NAME=substrate ./bin/install.sh
```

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

The current Substrate Envoy dataplane source explicitly marks exact-SNI
`tls_passthrough` as unimplemented. The experiment fills in the subset that
can be safely decided at CONNECT time: passthrough targets are written only
when `hostnames: ["*"]` and the port matches. The PG client still verifies the
CA and hostname against the exact DNS name. This result does not mean the
gateway implements an exact-SNI policy.

Related patches:

- `deploy/substrate/patches/allow-resuming-egress.patch`
- `deploy/substrate/patches/activate-networking-before-wakeup.patch`
- `deploy/substrate/patches/allow-wildcard-tls-passthrough.patch`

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

## Platform gaps found and fixed

The original implementation had a two-layer wakeup-egress deadlock:

1. `atenet` allowed egress only in `ACTOR_STATE_RUNNING`, but the wakeup probe
   runs in `ACTOR_STATE_RESUMING`.
2. `ateom-gvisor` activated Actor networking only after the wakeup probe
   succeeded, while the probe itself needed egress to restore durable state.

After the fix:

- Authenticated Actors can use egress in `RUNNING` or `RESUMING`.
- Run/Restore activates networking before the probe; the existing failure
  cleanup still tears networking down.
- Wildcard TLS passthrough allows only `* + port` at CONNECT time.

The patches are deployed only to the experiment WorkerPool / egress gateway in
the dedicated `substrate` cluster.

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

The current platform patch limitation for exact TLS hostname passthrough
remains. If only wildcard 443 is possible, record it as an experiment-level
egress expansion; it must not be claimed as production isolation.
