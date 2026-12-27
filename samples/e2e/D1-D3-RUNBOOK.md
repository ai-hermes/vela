# D1-D3 lab e2e runbook

`samples/e2e/run-d1-d3-e2e.sh` tests tenant quotas, tool snapshots, and agent
artifacts against a dedicated lab tenant. The contracts are
[`tenant-quotas.md`](../../docs/tenant-quotas.md),
[`request-harvest.md`](../../docs/request-harvest.md),
[`agent-artifacts.md`](../../docs/agent-artifacts.md), and
[`api-contract.md`](../../docs/api-contract.md). See [lab evidence](D1-D3-EVIDENCE.md).

| Step | Assertion |
| --- | --- |
| `quota-429` | A second submit returns concurrent `429` with `Retry-After: 5`, then RPM `429` with `Retry-After` in 1–60. Idempotent replay returns the original request with `created:false`. |
| `quota-child` | The parent receives `quota_exceeded` with the `rpm` dimension in the `call_agent` error, and no child request is created. |
| `quota-ledger` | Admin and tenant agree on today's UTC ledger. Its delta equals positive runtime `usage[]`, and the daily limit returns `429` with `Retry-After` within two seconds of the request's UTC-midnight countdown. |
| `snapshot` | An admitted request waiting for a webhook event serves fresh suspend history. An older snapshot returns `503`. Both reads preserve the Substrate Actor phase, pod assignment and assignment generation. After event delivery, the terminal snapshot still contains the bash marker. |
| `callback-receiver` | An HTTPS receiver verifies signatures and the registered endpoint passes the admin `/test` probe. |
| `artifacts-pi` / `artifacts-openai` / `artifacts-langgraph` | One artifact appears in `producedArtifacts` and is queryable by source and request ID. Download size, SHA-256, `Content-Type`, and the run-specific file marker match. |
| `callback-sse` | The delivered completion callback and terminal SSE frame carry the same produced artifact ref. |
| `artifact-child` | The parent `call_agent` result contains the child's artifact ref, and the parent's `producedArtifacts` is empty. |

## Lab prerequisites

- Bash ≥ 4, `kubectl`, `kubectl-ate`, `jq`, `curl`, `openssl`, and Python 3.
  Set `RUNTIME_COMMIT` to the revision you expect to be deployed. The run takes place
  against `kind-substrate`, cluster profile `d1-d3-lab`, and tenant `vela-e2e`
  by default. Use a dedicated test tenant and serialize `--apply` runs for it
  and for the named callback receiver.
- Use a dedicated lab database for the snapshot test. Set
  `SNAPSHOT_DB_DEPLOYMENT` to the control-plane PostgreSQL Deployment. The
  runner moves only its own waiting binding's idle timestamp back one day to
  trigger automatic suspension and moves only its own suspend snapshot behind
  that claim to exercise staleness. Automatic idle suspension must be enabled.
  The SQL runs in the lab PostgreSQL pod using its existing database identity.
- Artifact storage requires the same writable RWX PVC at `CONTROL_ARTIFACT_DIR`
  in both API and reconciler and `CONTROL_ARTIFACT_SIGNING_KEY`. Callbacks need
  `CONTROL_POLICY_SECRET_KEY`, `CONTROL_CALLBACK_ALLOWLIST` that includes
  `callback-receiver.vela-runtime.svc.cluster.local`, and the lab CA trusted by
  both API and reconciler. Supply `CALLBACK_TLS_CERT` and `CALLBACK_TLS_KEY` or
  provision `secret/callback-receiver-tls` ahead of time. Its cert needs the
  callback service hostname in its SAN.
- Dedicated registrations need distinct pi-durable probes `e2e-probe-pi` and
  `e2e-probe-pi-child` and an openai-agents probe `e2e-probe-openai`. Start the
  probes to register missing Agents, then suspend dedicated probes after
  registration to free workers. Once registered, they can stay suspended for
  later runs. Retained Agents use an existing `worker` alias revision when it
  already points at the fixture child.
- Dedicated pi and OpenAI fixtures use the lab's baseline egress rules, as listed in
  [`egress-policy.json`](../../runtime/deploy/substrate/egress-policy.json).
  Inspect the parsed policy with `kubectl-ate get egress-policy`; an absent
  policy can still give exit 0. The runner retires dedicated bindings after each step. Allow room for
  two simultaneous dedicated Actors, the shared LangGraph probe, and the
  baseline Actor. Each dedicated Agent also needs room for one binding under
  its configured aggregate cap.

## Stock LangGraph fixture

The default run requires `artifacts-langgraph`. Use the
[stock image and ActorTemplate instructions](../../sdk/python/deploy/substrate/README.md)
to create a running shared probe with model-only egress and the cluster
profile's runtime credential. The default Actor name is
`e2e-probe-langgraph-stock`. Set `LANGGRAPH_ARTIFACT_ACTOR_NAME` to use a
different probe. Keep it running through the artifact download and use a
separate probe for each concurrent invocation.

For evidence of a fresh registration, provision a new probe Actor. The runner
registers `e2e-langgraph-<actor-uid>` with `harnessAdapter: "langgraph"` and
records `201` under `evidence.langgraph_registration`. It records `reused`
when the Actor has a matching binding, and temporarily re-enables a disabled
runner fixture for reruns. Cleanup deletes this run's LangGraph artifact and
disables an Agent it created or re-enabled. Operator-provisioned Actors,
egress policies, and templates are managed by the operator.

```sh
LANGGRAPH_ARTIFACT_ACTOR_NAME="$ACTOR_NAME" RUNTIME_COMMIT="$REVISION" \
  RUNTIME_EXPECTED_DIGESTS="$(jq -cn --arg digest "$LANGGRAPH_DIGEST" '{langgraph:$digest}')" \
  samples/e2e/run-d1-d3-e2e.sh --apply --steps artifacts-langgraph \
  --evidence-file /tmp/langgraph-evidence.json
```

The single step requires the shared Actor, a control plane with configured
artifact storage, and tenant credentials. It uses the same artifact
assertions as the full run. To tear down a one-off probe, use the captured
artifact ID to delete the tenant artifact, disable the fresh Agent through
the admin API, and delete the probe's Actor, egress policy, and template.
The registration and request history remain in the test tenant.

## Run and restore

1. Record the original WorkerPool count, baseline Actor phase and pod, and the
   fixture probe phases. If capacity needs changing, scale the pool and wait
   for `.status.readyReplicas` before starting the run. Leave `runtime-1` running.

   ```sh
   kubectl --context kind-substrate -n vela-runtime get workerpool runtime \
     -o jsonpath='{.spec.replicas}'
   kubectl --context kind-substrate -n vela-runtime scale workerpool.ate.dev/runtime \
     --replicas=5
   ```

2. Before any control-plane configuration edit, record the API and reconciler
   Deployment revisions and capture the specific ConfigMap keys or other
   settings you will change in a private local file. Keep secret references
   intact. Before changing a fixture Actor's egress policy, save its existing
   rules or record its absence. Keep unrelated rules in any update.
3. Run from the repository root or stage the runner and `callback-receiver/`
   together on the lab host. The TLS environment below is specific to `vela-01`.

   ```sh
   samples/e2e/run-d1-d3-e2e.sh --self-test
   export RUNTIME_COMMIT="$REVISION" SNAPSHOT_DB_DEPLOYMENT=postgres
   export CALLBACK_TLS_CERT=/root/workspace/vela-e2-268e071/.lab-callback/tls.crt
   export CALLBACK_TLS_KEY=/root/workspace/vela-e2-268e071/.lab-callback/tls.key
   samples/e2e/run-d1-d3-e2e.sh --apply --evidence-file /tmp/d1-d3-evidence.json
   ```

   `--steps` takes a comma-separated list. Include `callback-receiver`,
   `artifacts-pi`, and `callback-sse` together when testing callback and SSE
   payloads. Requests and bindings are tracked in a private directory unique
   to each invocation. The runner settles tracked requests as needed, retires
   the dedicated bindings it used, restores original quota overrides, revokes
   its temporary tenant key, and removes the endpoint and Kubernetes resources
   it created, including TLS when it supplied that Secret. `--keep-fixtures`
   retains the callback fixtures and LangGraph Agent and artifact for debugging.
4. Restore the changed values of any ConfigMap keys and other settings. Delete
   keys that were originally absent. If you changed a Deployment template and
   its revision history is untouched by another operator, use
   `kubectl rollout undo deployment/<name> --to-revision=<original>` for that
   Deployment. Check rollout status for each affected Deployment. For egress,
   restore the saved rules using `kubectl-ate update egress-policy` with the
   current `metadata.uid` and `metadata.version`, or delete the policy if you
   created it on a fixture Actor that originally lacked one. Return every probe
   you started to its original phase and scale the WorkerPool back to the
   captured replica count. Verify the baseline Actor is still running on its
   original pod and compare live configuration with the baseline.

## Evidence and exit codes

The evidence JSON contains assertion results, request IDs, retry times, ledger
measurements and Actor state, plus the runner exit code and cleanup result.
Runner cleanup covers the fixtures described in step 3. Capture WorkerPool,
probe and control-plane restoration checks separately with their own provenance.

For each completed artifact probe, the runner attempts to read the digest-pinned
image from the actual probe Actor's referenced Substrate ActorTemplate. The
`runtimeImages` entries identify the request and label their source as
`actor-template`. A pin is configuration evidence. Substrate's Actor status
exposes the hosting Worker assignment and does not attest the guest container's
loaded digest. A Kubernetes Worker pod image would identify the Worker itself.

To compare a pin with `expectedRuntimeRevision`, optionally set
`RUNTIME_EXPECTED_DIGESTS` to a JSON object whose keys are harness names
(`pi-durable`, `openai-agents`, `langgraph`) and whose values are `sha256:…`
digests from trusted build records for that revision. Supply the matching OCI
descriptor digest (index or manifest). A confirmed mismatch fails the artifact
step. If a pin or independent expected digest is unavailable, the runner warns
that the revision is unverified and records the reason. Automatic verification
of lab-built images would require a trusted revision-to-digest record for each
lab build and a way to observe the digest loaded by the Actor.

Review it before sharing. Use `--dry-run` to print the plan without mutations.

| Code | Meaning |
| --- | --- |
| 0 | All selected checks passed and cleanup succeeded. |
| 1 | A hard assertion or cleanup failed. Cleanup failures retain private recovery state and print its path. |
| 2 | Required invocation settings are missing or invalid. |
| 4 | A selected required check was `MANUAL` or skipped. |
| 5 | No checks ran. |
