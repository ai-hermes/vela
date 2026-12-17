# Substrate lab deployment

Scope: `aiinsight-cubesandbox`, context `kind-substrate`, dedicated namespace
`vela-control-plane`, Actor atespace `vela-runtime`. Never target
`ax-demo`, ambient databases, or business workloads.

## Prerequisites

- **Substrate v1.1.0 or later** (`runtime/deploy/substrate/README.md`). The
  control plane reaches the router's mTLS `connect-tls` listener on port 8444
  with its Pod identity, so the install must be given
  `--ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/vela-control-plane/sa/vela-control-plane`.
- **A CNI that enforces NetworkPolicy** (Calico is verified). The manifests
  below ship `default-deny` plus per-component allowances, and Substrate's
  WorkerPool NetworkPolicy depends on the same enforcement.
- `PodCertificateRequest`, `ClusterTrustBundle` and
  `ClusterTrustBundleProjection` enabled; API, Dispatcher, Reconciler and the
  migration Job mount projected Pod identity and Service DNS certificates.
- The images are pinned to `ghcr.io/ai-hermes/vela-control-plane` by digest;
  update both `control-plane.yaml` and `migrate.yaml` from the same job's step
  summary when deploying a new revision.

## Runtime deployments

- `control-plane-api`: 2 replicas, Gin tenant/admin/GET/SSE APIs
- `control-plane-relay`: 1 replica, PostgreSQL outbox → Redis
- `control-plane-dispatcher`: 2 replicas in one Redis consumer group
- `control-plane-reconciler`: 1 replica, per-binding Actor results → PG

The namespace has its own PostgreSQL and Redis PVCs. Control-plane components
use a non-root, read-only-root image pinned by digest. They **do not migrate
on startup**: schema v3 must already exist.

Create `control-plane-secrets` out of band:

- `pg-password`: dedicated control-plane PG password
- `database-url`: dedicated control-plane connection string
- `api-token`: legacy Vela tenant token, used only by bootstrap migration
- `actor-token`: credential for the existing Vela runtime template
- `admin-token`: independent random token, at least 32 characters

Never print or commit values. The upgrade script adds `admin-token` if absent.
`control-plane-routing` contains a controlled profile and an explicit
`vela / runtime-1` bootstrap mapping. The bootstrap uses the authenticated
Actor probe's actual Harness ID and imports the legacy token's hash.

## Existing deployment upgrade

Build Linux amd64, push into the lab registry, and pin the **registry manifest**
digest in both `control-plane.yaml` and `migrate.yaml` (not the local image ID).
Copy `deploy/` to an isolated release directory on the server.

During the approved maintenance window, run there:

```bash
python3 deploy/upgrade_registry.py --execute \
  --backup-dir /root/workspace/vela-control-plane-registry-v1/backup-UNIQUE
```

The backup path must be new and absolute. The script:

1. Saves deployment specifications and a private PG dump.
2. Scales only the four control-plane workloads to zero and waits for them.
3. Takes a second stopped-writer PG dump. Redis and its pending messages remain.
4. Applies routing configuration and the `control-plane-migrate-v3` Job.
5. The Job probes explicit mappings, imports keys, backfills historical request
   bindings, and records versioned migrations under one advisory-locked
   transaction. Unmapped historical tenant/Harness pairs roll back migration.
6. Only after successful migration, starts the new routed components.

Request UUIDs, requestIds, submissionIds, results, and outbox rows are retained.
Network probes occur outside DB transactions. A failed upgrade stops rather
than restarting legacy Workers. Inspect the Job and schema ledger before
recovery. The script is a one-time upgrade helper, not a general release
manager: completed Jobs are not automatically recreated. For later releases,
use a new appropriately versioned Job/image.

Backups contain sensitive data and have private directory/file permissions.
Do not publish them. Once multi-Agent requests exist, **do not roll back to
the runtime-1-only Worker**. Preserve registry/binding tables; use a compatible
routed binary for application rollback. Restoring an old PG snapshot requires
separate coordinated handling of Redis and Actor admissions, not just `pg_restore`.

## Fresh deployment

Provision the namespace, dedicated PG/Redis, Secrets, and ConfigMaps before
running the migration Job. Keep the four runtime deployments stopped until
the Job succeeds. Remove or replace the lab bootstrap mapping if runtime-1
does not exist; empty PG can migrate without bootstrap, then register Agents
through the admin API.

## Real acceptance

Ensure test Actors `runtime-routing-2` and `runtime-routing-3` exist using the
lab `runtime` template. Creation here is an explicit test preparation step,
not control-plane auto-provisioning.

The lab template allocates one CPU per active Actor. Its original two
one-CPU Workers cannot run three Actors simultaneously. Scale the dedicated
`vela-runtime/runtime` **WorkerPool**, not its controller-owned
Deployment, to three replicas. `deploy/vela-workerpool-scale.patch.json`
contains a guarded 2 → 3 JSON patch; apply it only if the current value is 2.

Egress policies are per-Actor and are **not inherited** from runtime-1.
For these two dedicated test Actors only, create the policy in
`deploy/vela-actor-egress.json` using `kubectl-ate create egress-policy NAME
-a vela-runtime -f PATH`. It matches the existing Vela policy:
wildcard TLS passthrough on port 5432. The current patched gateway cannot
enforce a precise SNI allowlist on this path; do not use this as a production
database-only egress boundary. Without it, the runtime's PG connection is
denied and its wakeup probe returns 503. A test Actor already marked CRASHED
from this setup error must be explicitly recovered by the operator.

```bash
python3 deploy/verify_registry.py
```

This creates/reuses non-production registration records, issues a temporary
`routing-validation` tenant key, exercises two tenants/three Agents, disables
then re-enables one Agent, and prepares/suspends/wakes only runtime-routing-2.
It also checks old Vela requests, legacy POST/SSE, cross-tenant denial,
idempotency, and Redis pending state. Temporary tenant keys are revoked in
`finally`; temporary local port-forwards are terminated. Test requests and
permanent bindings are intentionally retained for audit. It requires free
local server ports 18089/18090 and the existing Substrate CLI install.

## Security boundaries

CONNECT listener: `atenet-router.ate-system.svc:8081`. Admin registration
allows only configured router/port/atespaces/credential references. The
manifest adds API/Dispatcher/Reconciler/migrator router egress.

The current CNI is `kindnet`, which **does not enforce NetworkPolicy**. The
lab runtime template also shares its runtime credential and PG role. RLS,
independent DB roles, an enforcing CNI, and production identity/credential
isolation are not delivered by this change.
