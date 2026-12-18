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
  `ClusterTrustBundleProjection` enabled.
- The images are pinned to `ghcr.io/ai-hermes/vela-control-plane` by digest;
  update both `control-plane.yaml` and `migrate.yaml` from the same job's step
  summary when deploying a new revision.

## Workloads

- `control-plane-api`: 2 replicas, Gin tenant/admin/GET/SSE APIs
- `control-plane-relay`: 1 replica, PostgreSQL outbox → Redis
- `control-plane-dispatcher`: 2 replicas in one Redis consumer group
- `control-plane-reconciler`: 1 replica, per-binding Actor results → PG
- `postgres` and `redis`: 1 replica each, dedicated PVCs

Control-plane components use a non-root, read-only-root image pinned by digest.
They **do not migrate on startup**: the schema must already be at the version
the binary expects (currently **v5**).

Create `control-plane-secrets` out of band:

- `pg-password`: dedicated control-plane PG password
- `database-url`: dedicated control-plane connection string
- `actor-token`: credential for the runtime Actor template
- `admin-token`: independent random token, at least 32 characters

Never print or commit values.

`control-plane-routing` holds:

- `profiles.json`: the controlled router profile (router address, port, allowed
  atespaces, credential reference).
- `bootstrap.json`: the mapping the migration Job uses to register the tenant
  and the `runtime-1` Agent from the authenticated Actor probe. It does not
  carry or import any API key.

## Fresh deployment

1. Provision the namespace, dedicated PG/Redis, Secrets, and ConfigMaps.
2. Keep the four control-plane deployments at 0 replicas and run the migration
   Job (`migrate.yaml`). It registers the bootstrap tenant/Agent and records
   versioned migrations under one advisory-locked transaction.
3. Issue a tenant API key through the admin API
   (`POST /admin/v1/tenants/vela/api-keys`, plaintext returned once), then
   start the four deployments.
4. Register further Agents with `POST /admin/v1/tenants/:tenantId/agents`;
   registration probes an existing Substrate Actor.

## Updating a release

1. Let CI build and push the new image, then pin its digest in both
   `control-plane.yaml` and `migrate.yaml`.
2. Scale the four deployments to 0, run the migration Job with the new image,
   and verify the schema version before starting them again.
3. To change the runtime image or env, create a new `ActorTemplate` and run
   `kubectl-ate update actor <name> --template <new>` while the Actor is
   suspended; see `runtime/deploy/substrate/README.md` for the Actor UID
   pinning in `actor_bindings`.
