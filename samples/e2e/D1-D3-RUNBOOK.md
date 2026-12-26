# D1-D3 lab e2e runbook

Repeatable lab checks for tenant quotas (D1), harvest tool snapshots (D2) and
agent artifacts (D3). Normative sources: `docs/tenant-quotas.md`,
`docs/request-harvest.md`, `docs/agent-artifacts.md`, `docs/api-contract.md`.
Recorded results from `vela-01` are in `D1-D3-EVIDENCE.md`.

Runner: `samples/e2e/run-d1-d3-e2e.sh`. It never mutates the lab without
`--apply`. The `--self-test` mode is offline, and `--dry-run` prints the plan.

## Coverage

| Step | Assertion |
| --- | --- |
| `quota-429` | With `rpm=1`, the second submit returns `429 {"quota":"rpm"}` with integer `Retry-After` 1..60. Idempotent replay still returns the original request with `created:false`. |
| `quota-child` | Parent calls `call_agent` while the tenant RPM window is full. The wait resolves as `quota_exceeded` in the parent `call_agent` tool result, and no child request is created. |
| `quota-ledger` | A completed model request increases the UTC-day ledger by exactly its reported `usage[]` tokens. Tenant and admin views agree. Setting `dailyTokens` to current usage returns `429 {"quota":"daily_tokens"}` with `Retry-After` 1..86400. |
| `snapshot` | A terminal request serves `GET /tools` with `source:"snapshot"`. After the dedicated aggregate is suspended, the same snapshot is returned and the binding stays `suspended` (no wake). |
| `callback-receiver` | Deploys an HTTPS receiver, registers a signed endpoint and passes the admin `/test` probe. |
| `artifacts-pi` / `artifacts-openai` / `artifacts-langgraph` | The model writes a file and calls `publish_artifact`. The request exposes one `producedArtifacts` entry, and the `source=agent` and `requestId` filters work. Download bytes match `size` and SHA-256, with the published media type in `Content-Type`. |
| `callback-sse` | The `request.completed` callback and terminal SSE frame carry the settlement-time `producedArtifacts` ref. The delivery record is `delivered`. |
| `artifact-child` | The child publishes an artifact. The parent `call_agent` result contains the child's `vela-artifact://` ref, while the parent's own `producedArtifacts` stays empty. |

## Lab prerequisites

1. Control plane and runtime at `268e071` or later, with the `d1-d3-lab`
   cluster profile and adapter templates for `pi-durable`, `openai-agents`
   and `langgraph`.
2. Artifact storage: the same RWX PVC mounted at `CONTROL_ARTIFACT_DIR` in the
   `api` and `reconciler` processes, plus `CONTROL_ARTIFACT_SIGNING_KEY`.
   Without these the artifact steps report MANUAL with the observed HTTP code.
3. Callbacks: `CONTROL_POLICY_SECRET_KEY` for endpoint encryption,
   `CONTROL_CALLBACK_ALLOWLIST` containing
   `callback-receiver.vela-runtime.svc.cluster.local`, and the lab CA in the
   trust store used by both `api` and `reconciler` (for example `SSL_CERT_FILE`
   pointing at a bundle that includes `.lab-callback/ca.crt`).
4. Callback TLS material at
   `/root/workspace/vela-e2-268e071/.lab-callback/{tls.crt,tls.key}` (or
   pre-create Secret `callback-receiver-tls` in `vela-runtime`). The SAN must
   be `callback-receiver.vela-runtime.svc.cluster.local`.
5. One running probe Actor per harness for Agent registration:
   `e2e-probe-pi`, `e2e-probe-pi-child`, `e2e-probe-openai`, and the shared
   `e2e-probe-langgraph-artifacts`. Registration probes the Actor and the control
   plane enforces one Agent per Actor name, so parent and child need distinct pi
   probes. The runner registers the retained shared fixture
   `e2e-artifact-langgraph-shared` for the LangGraph artifact case. Dedicated
   isolation is not required for artifact acceptance.

   Every probe needs the two baseline `tlsPassthrough` egress rules from
   `runtime/deploy/substrate/egress-policy.json`: PostgreSQL at
   `pg-direct-tls.vela-runtime.svc.cluster.local:5432` and the model gateway at
   `agentgateway-aii.datarangers-onpremise.volces.com:443`. Check the parsed
   policy rather than the exit code of `kubectl-ate get egress-policy`, which
   can print `has no egress policy` and exit 0. A missing model-gateway rule
   surfaces as an `OpenAIConnectionError` even though `/readyz` succeeds.

   ```sh
   kubectl-ate create egress-policy "$ACTOR" --context kind-substrate \
     -a vela-runtime -f runtime/deploy/substrate/egress-policy.json
   ```

   For an existing policy, use `kubectl-ate update egress-policy` with its
   current `metadata.uid` and `metadata.version`, preserving unrelated rules.
6. WorkerPool capacity: each dedicated aggregate owns one Actor. A full run
   needs roughly five concurrent fixture Actors plus the shared baseline Actor.
   Scale `workerpool.ate.dev/runtime` in `vela-runtime` for the run and restore
   the original replica count afterwards. The runner suspends finished
   aggregates where straightforward. The e2e tenant and fixed-name Agents are
   retained for repeat runs.
7. LangGraph: use the lab-only identity launcher that wraps
   `sdk/python/vela_langgraph_adapter`. The stock
   `sdk/python/examples/langgraph_server.py` does not expose the Substrate
   atespace/name/uid identity required by `actor.Client.Inspect`, so a
   LangGraph PASS is evidence for the lab launcher plus the adapter. It does
   not validate the unwrapped example. The shared artifact probe uses immutable
   clone template `d1-d3-langgraph-artifacts-268e071` with
   `VELA_ARTIFACT_DIR=/var/lib/vela-state/.vela-artifacts`. The directory must
   be writable by the container user. `/var/lib/.vela-artifacts` without a
   writable mount fails with `EACCES`.

## Run

```sh
samples/e2e/run-d1-d3-e2e.sh --self-test
samples/e2e/run-d1-d3-e2e.sh --apply --evidence-file /tmp/d1-d3-evidence.json

# Individual steps can be rerun. Fixture state survives in
# /tmp/vela-e2e-state-<tenant>.log.
samples/e2e/run-d1-d3-e2e.sh --apply --steps quota-429,quota-child,quota-ledger
samples/e2e/run-d1-d3-e2e.sh --apply --steps snapshot
samples/e2e/run-d1-d3-e2e.sh --apply --steps callback-receiver,artifacts-pi,callback-sse
samples/e2e/run-d1-d3-e2e.sh --apply --steps artifacts-openai,artifacts-langgraph,artifact-child
```

`--keep-fixtures` preserves the callback receiver and endpoint for debugging.
Without it, the EXIT trap restores quota overrides, deletes the callback
endpoint and receiver, revokes the temporary tenant key and resumes the
suspended snapshot aggregate. It never deletes the e2e tenant, its Agents, the
control plane, `runtime-1`, or the WorkerPool.

## Evidence and exit codes

`--evidence-file` writes request ids, the measured `Retry-After`, the token
ledger delta, the tested runtime commit and the LangGraph launcher description.
Tokens, secrets, JWTs and artifact bytes are never written.

| Code | Meaning |
| --- | --- |
| 0 | every selected step PASSed |
| 1 | a hard assertion failed |
| 4 | a core check was MANUAL/SKIP under `--apply` (not accepted) |
| 5 | no checks ran |

Core checks are `quota-429`, `quota-child`, `quota-ledger`, `snapshot`,
`callback-receiver`, `artifacts-pi`, `artifacts-openai`, `artifacts-langgraph`,
`callback-sse` and `artifact-child`. A missing adapter template therefore
fails acceptance instead of being hidden behind the pi-durable result.
