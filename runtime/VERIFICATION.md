# Stage 1 verification record

Date: 2026-12-16, Asia/Shanghai.

## Environment and versions

- macOS host, Node 24.10.0.
- Docker Desktop, isolated Compose project `vela-runtime`.
- PostgreSQL **17.12**, Linux aarch64; pinned image digest in `compose.yaml`.
- pi-durable / pi-ai / chord / pi-schema **1.8.0**, pg **8.23.1**.
- pg-storage source commit:
  `9bd5fcaffc528a5f2651fff2738d4868612b5c8f`.
- Locally packed adapter SHA-256:
  `1c41570cdfbdcdc71a3be77ec9e0187a38d0c1f5e379722b1b8403cb0de99d1f`.

## Completed

| Check | Result |
| --- | --- |
| `npm run typecheck` (includes test sources) | Passed |
| `npm run build` | Passed |
| `npm run migrate`, runtime uses `autoMigrate:false` | Passed |
| `npm test`, real PG + child-process fault injection | **7 passed, 0 skipped** |
| Upstream `test/postgres-real.test.ts` | **36 passed, 0 skipped** |
| Docker image build | Passed |
| `node scripts/smoke-container.mjs` | Passed, non-root UID 1000, tool result `length=5` |
| Standalone `kind-substrate` cluster install | Passed, control plane/components Ready |
| Real Actor PostgreSQL direct TLS | Passed, TLS 1.3 + strict CA/hostname validation |
| Real Actor prepare-sleep → suspend/resume | Passed, epoch `1 → 2`, history and idempotency recovered |

The runtime suite also passed 7/7 on rerun; during the rerun, external
`DATABASE_URL` and `VELA_DATABASE_URL` were deliberately set to invalid
addresses to confirm tests still reach only the fixed experiment database.
The image platform is `linux/arm64`; amd64 build was not verified.

The 7 runtime tests:

1. HTTP auth/input validation, 8 concurrent duplicate admissions, isolation
   between two Harnesses sharing PG, idle prepare-sleep/reopen, history
   recovery, epoch growth, and follow-up input.
2. SIGKILL during a model call; the new process resumes actively and completes
   the original task without resubmission.
3. SIGKILL during a replay-safe tool call; the new process reruns the pure
   tool and completes the original submission.
4. SIGTERM during a tool call; the lease is released safely and the successor
   recovers current and queued work.
5. SIGSTOP the old process → wait for lease expiry → new process takes over →
   SIGCONT; old writes return 503 and old exit does not disturb the new owner.
6. Real-PG exclusive lease, ABA `1 → 2 → 3`, stale commit/close fencing.
7. Deliberately deleting the lease row resets the token; the owner UUID still
   blocks the stale writer.

Upstream real-PG tests ran under the pinned adapter checkout, explicitly
pointing DATABASE_URL at this experiment database instead of using an ambient
environment variable:

```bash
env DATABASE_URL=postgresql://vela:local-vela-only@127.0.0.1:55439/vela \
  npx vitest run test/postgres-real.test.ts
```

All test schemas created by the experiment were cleaned up after testing.
The temporary container created by the image smoke test was stopped and
removed automatically; the image and experiment PG volume were kept for
reruns. No existing user containers or business data were deleted. Before
delivery, `npm run pg:stop` stopped the experiment PG; `npm run pg:up` starts
it again.

## Real Substrate verification

Standalone cluster:

- Kind: `substrate`
- context: `kind-substrate`
- Substrate commit:
  `b5c09f0c6071db1b1642c7b393cf4b8b0cd0c46e`
- Actor: `vela-runtime/runtime-1`
- WorkerPool: `vela-runtime/runtime`

Three-way direct TLS evidence:

```text
Actor: ACTOR_STATE_RUNNING
PostgreSQL: ssl=t, TLSv1.3, TLS_AES_256_GCM_SHA384
egress gateway: SNI=pg-direct-tls.vela-runtime.svc.cluster.local
egress gateway: passthrough=<service-ip>:5432, code=200
```

Lifecycle acceptance:

```text
lifecycle_ok initial_epoch=1 resumed_epoch=2
preserved_submission=8 new_submission=17
state=ACTOR_STATE_RUNNING
```

After resumption the old submission was still `done/length=4`; reposting the
same requestId returned the same submission; new input completed with
`length=5`.

Three platform gaps were found and filled during verification:

1. Egress previously rejected `ACTOR_STATE_RESUMING`.
2. `ateom-gvisor` previously activated networking only after the wakeup probe.
3. The plain Envoy dataplane previously did not implement wildcard TLS
   passthrough CONNECT decisions.

Auditable patches and limitations are in `SUBSTRATE.md`.

## Not done / must not be inferred

- Exact-SNI `tls_passthrough` gateway policy is not implemented; only `* + 5432`
  is verified, with exact hostname validation done by the PG client.
- Abnormal RAM snapshot restore without calling `/prepare-sleep` is not
  verified.
- Golden snapshots have been used to start Actors, but cloning writable
  runtime state to multiple Actors is not verified.
- PG HA/failover, TLS certificate rotation, RLS/DB role multi-tenant
  permissions are not verified.
- Lease loss does not immediately cancel all external tools; fencing protects
  only database commits.
- Real LLM, long-running shell, or tools with external side effects are not
  verified; pure-tool reruns do not imply exactly-once.
- Gin/Redis/Dispatcher/SSE, external recovery scanning, or same-transaction
  platform outbox are not implemented.
- Input idempotency has no payload hash conflict detection yet (currently
  first-write-wins).
- `/prepare-sleep` rejects tasks with future wake points because there is no
  external Actor alarm service.

Conclusion: **local PG failure recovery, plus real Substrate direct TLS and
prepare-then-suspend/resume, have reproducible evidence**. This allows moving
to the next Gin + Redis stage, but does not mean the platform is production
ready.
