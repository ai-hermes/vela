# Verification

Verified on 2026-12-16.

## Local

- `go test -race ./...`: passed.
- `go vet ./...`: passed.
- `go test -race -tags=integration ./integration`: passed.
- PostgreSQL and Redis integration uses the dedicated ports in `compose.yaml`.
- Full flow passed: Gin POST → PostgreSQL request + outbox transaction →
  Redis Stream consumer group → Dispatcher durable admission → Reconciler →
  Gin GET `completed`.
- Same requestId and prompt returned the original database request.
- Same requestId with a different prompt returned HTTP 409.
- A message made pending by a dead consumer was reclaimed with `XAUTOCLAIM`,
  admitted, and acknowledged.
- Unit tests prove no ACK occurs when Actor admission is uncertain or when the
  PostgreSQL admission update fails.
- Raw TCP test verifies the atenet CONNECT request and tunneled Actor HTTP.

Local Compose containers were stopped after testing; named volumes were kept.

## Real Substrate

Cluster:

- host: `aiinsight-cubesandbox`
- context: `kind-substrate`
- Actor: `vela-runtime/runtime-1`
- control-plane namespace: `vela-control-plane`

Deployment:

- dedicated PostgreSQL PVC: 5 GiB
- dedicated Redis AOF PVC: 2 GiB
- non-root, read-only-root control-plane container
- credentials injected through `control-plane-secrets`; values are not stored
  in this repository

End-to-end result:

```text
request id: 504a8517-f81f-4234-b23b-31b089713490
status: completed
actor submission: 35
actor result status: done
Redis pending: 0
```

Idempotent retry returned the same request and submission; changing the prompt
returned HTTP 409.

Suspend/wakeup composition:

1. Actor `/prepare-sleep` returned `sleeping`, epoch 2.
2. `kubectl-ate suspend actor runtime-1 -a vela-runtime` reached
   `ACTOR_STATE_SUSPENDED`.
3. A new request was submitted only through Gin; no manual resume was issued.
4. Dispatcher CONNECT + `/readyz` caused Substrate to resume the Actor.
5. Request completed as Actor submission 44.
6. Actor returned to `ACTOR_STATE_RUNNING`, durable runtime epoch became 3,
   and Redis pending remained 0.

Final remote state:

```text
control-plane  Ready 1/1
postgres       Ready 1/1
redis          Ready 1/1
runtime-1      ACTOR_STATE_RUNNING
```

## Stage 2 split deployment and SSE

Image:

```text
localhost:5001/vela/vela-control-plane
sha256:c27aeb97c5507e6ec0ac49f997f548ba8b47b35f21f91c63e7118c717ccc9e7d
```

Deployment passed with:

```text
control-plane-api          2/2
control-plane-dispatcher   2/2
control-plane-relay        1/1
control-plane-reconciler   1/1
```

The API Service had two ready endpoints. Both Dispatcher pods appeared as
distinct consumers in `vela-dispatchers`; both had zero pending messages.
Stale consumers from the previous all-in-one deployment were removed after
confirming they owned no pending messages.

Real SSE output observed all durable transitions for request
`803d6515-7fc0-43a0-a0b9-6d37c73ab8ee`:

```text
queued
admitted  actorSubmissionId=53
completed result.status=done
```

`/readyz` returned ready only after a PostgreSQL ping. Concurrent migration is
serialized with a PostgreSQL advisory lock and is covered by integration tests.

NetworkPolicy objects are installed with component-specific egress rules, but
the current cluster CNI is `kindnet`; it does not enforce NetworkPolicy.

## Stage 3: tenant / Agent registry and pinned routing — 2026-12-16

Implemented and deployed to the same dedicated `kind-substrate` lab. No
`ax-demo` resource or business database was targeted.

Final running image (registry manifest digest):

```text
localhost:5001/vela/vela-control-plane@sha256:935f63349a4f8a8b96b34d7b251aad5ce973e41bb218f4041e44098b1caddf20
```

### Local verification

Passed against the final source:

```bash
docker run --rm -v "$PWD:/src" -w /src sqlc/sqlc:1.27.0 generate
go test -race -count=1 ./...
go test -race -count=1 -tags=integration ./integration
go vet ./...
python3 -m py_compile deploy/upgrade_registry.py deploy/verify_registry.py
```

The integration suite uses only the dedicated local Compose PostgreSQL and
Redis, never an ambient `DATABASE_URL`. Actor failures and same-number
submissions in this suite are simulated; these are not claims of remote
process-kill/PG-outage chaos testing.

Coverage includes:

- Two tenants, three healthy Agents and an unavailable Actor; identical
  numerical `submissionId=1` stays correctly associated with each binding.
- Sixteen concurrent same-Agent submissions create one request and one outbox.
- Concurrent registration conflicts and probe failures leave no partial Agent.
- Immutable binding/request-route database constraints; disabled Agents keep
  ownership and allow existing idempotent retries.
- Disable-vs-submit row-lock serialization with an explicit commit boundary.
- Key revocation rejects later API calls and closes an active SSE connection,
  without cancelling already persisted work.
- Historical migration fails atomically for unmapped tenant/Harness pairs;
  explicit mapping preserves UUIDs, submission IDs, and outbox rows.
- Admission accepted by a simulated Actor followed by failed PG recording:
  replacement Dispatcher retries the original durable identity, ignores
  forged Redis payload/routing fields, and ACKs only after PG success.
- Pending reclaim and reconciliation progressing past 100 unavailable
  front-page requests.
- Readiness timeout, credential failure and identity mismatch never submit
  or ACK; mismatch closes idle connections and records expected/observed
  identity diagnostics only for operators.
- Silent CONNECT timeout closes its socket; invalid DSN errors redact
  credentials; newly published Redis events contain only locator metadata.

### Maintenance migration

The four old control-plane workloads were stopped before migration. Redis
messages were retained. The v3 Job imported the old Vela token as a hash,
probed the actual runtime-1 identity/Harness, registered its default Agent,
and backfilled historical request bindings under the migration advisory lock.
Runtime binaries now only check schema version; they do not execute DDL.

Verified schema ledger: `1, 2, 3`; requests missing Agent/binding: `0`.
Historical results remained readable with the original Vela token:

| Request UUID | Durable submission | Status |
| --- | ---: | --- |
| `504a8517-f81f-4234-b23b-31b089713490` | 35 | completed |
| `97ff9c2b-b543-48ce-ae32-1a26491bc381` | 44 | completed |
| `803d6515-7fc0-43a0-a0b9-6d37c73ab8ee` | 53 | completed |

Private backup on `aiinsight-cubesandbox`:

```text
/root/workspace/vela-control-plane-registry-v1/backup-20261216-v3-r2
directory:                 0700
before-stop.dump:          0600, 8193 bytes
stopped.dump:              0600, 8193 bytes
previous-deployments.json: 0600, 15579 bytes
```

The completed migration Job used the first registry build with the same
migrations. Subsequent changes were compatible application rollouts, not
reruns of that Job. Do not apply a changed image to the completed immutable
Job, and do not restart the old single-Actor Worker now that multi-Agent
requests exist. Backup presence/permissions were checked; a backup-restore
drill was not performed.

### Real two-tenant / three-Agent acceptance

`python3 deploy/verify_registry.py` passed twice, including a final run after
deploying the final digest above. The following results are from that final
run; all three used the same client `requestId`, scoped by tenant and Agent.

| Tenant | Agent / Actor | Request UUID | Submission | Answer |
| --- | --- | --- | ---: | --- |
| vela | runtime-1 | `e96cd286-6521-4cd9-8ae4-54b7cc33b2b4` | 87 | `length=5` |
| vela | runtime-routing-2 | `bf96161d-c7a9-4aae-b8d3-f1ca383e8013` | 34 | `length=3` |
| routing-validation | runtime-routing-3 | `ec49ed53-99f7-42d9-82e1-4a1abf8ce548` | 25 | `length=15` |

These are real Substrate Actors executing Vela's deterministic model,
not calls to an external LLM.

Assertions passed:

- Authenticated Agent/Harness matches the pinned route; prompt lengths and
  results stay separate, including Unicode input.
- Same-key/same-prompt retry returns the original request; changed prompt
  returns 409.
- Cross-tenant request GET/SSE and Agent submission return 404; tenant keys
  cannot use admin APIs, and the admin token cannot use tenant APIs.
- A tenant without a default Agent gets 409 from legacy POST. The original
  Vela token still supports legacy POST and terminal SSE.
- Disabling runtime-routing-2 rejects new requests but allows an existing
  idempotent retry; the script re-enables it afterward.
- Only runtime-routing-2 was prepared for sleep and suspended. Another
  tenant completed work while that Actor stayed SUSPENDED.
- A request through Gin woke runtime-routing-2 without a manual resume.
  Its Actor UID was unchanged; epoch advanced **2 → 3**; wake request
  `e1490b7e-1458-4c44-85a1-766a1a0a7f2c` completed with `length=4`.
- Temporary tenant API key revoked; subsequent call returned 401.
- Redis consumer-group pending count: **0**. Newest event has only
  `outbox_id`, `aggregate_id`, `event_type`; old messages were not deleted.

Deployment rollouts passed: API **2/2**, Dispatcher **2/2**, Relay **1/1**,
Reconciler **1/1**; dedicated PG and Redis each **1/1**. The runtime WorkerPool
and its Deployment are **3/3**, supporting all three Actors concurrently.
Test registrations and requests are intentionally retained for audit.

### Setup findings and remaining boundaries

1. New Actors do not inherit runtime-1's egress policy. Initial cold starts
   failed with CONNECT 403 and PG activation failure. Applied the matching
   Vela policy to the two new test Actors only; recovered their failed,
   task-free initial execution using explicit operator revert.
2. The original two one-CPU Workers could not host three one-CPU Actors.
   Scaled the dedicated `vela-runtime/runtime` WorkerPool from 2 to 3,
   not its controller-owned Deployment.
3. An early acceptance run timed out while Dispatcher reported an Actor
   identity mismatch; the request subsequently completed through retry.
   Repeated direct probes matched the registered identities. Two subsequent
   full acceptance runs passed. The exact cause of that transient mismatch
   has **not** been established. Added idle-connection invalidation and
   expected/observed identity diagnostics, while keeping fail-closed routing
   and immutable bindings. This is a defensive improvement, not a proven
   root-cause fix; monitor for recurrence.
4. The patched lab gateway uses wildcard TLS passthrough on port 5432;
   precise SNI allowlisting is not enforced on that path. The lab template
   shares a runtime credential/PG role, and `kindnet` does not enforce the
   installed NetworkPolicies. This remains control-plane logical isolation,
   **not production isolation for untrusted tenants**. RLS, independent roles,
   per-Actor credentials, enforced network isolation and OIDC are deferred.
