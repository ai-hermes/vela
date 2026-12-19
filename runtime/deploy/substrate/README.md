# Substrate deployment (v1.1.0 and later)

Vela requires **Substrate v1.1.0 or later**. Older builds need local patches to
the substrate images (see `SUBSTRATE.md`); v1.1.0 ships the behaviour those
patches added, so nothing in this directory patches Substrate any more:

| Behaviour Vela relies on | Upstream v1.1.0 |
| --- | --- |
| egress allowed while an Actor is `RESUMING` | `validateActor` allows `RESUMING` |
| actor networking active before the wakeup probe | `ActivateEgress` before `WaitAll`, `ActivateIngress` after |
| TLS passthrough decided on SNI | `SNIRules` on CONNECT, enforced at ClientHello |

Substrate's own artefacts live at `github.com/agent-substrate/substrate`. A
release publishes images to `ghcr.io/agent-substrate/substrate/<image>:<tag>`;
`ate-setup` is not shipped as a binary and must be run from a checkout.

## Cluster prerequisites

- Kubernetes with `PodCertificateRequest`, `ClusterTrustBundle` and
  `ClusterTrustBundleProjection` enabled (the upstream kind helper enables all
  three).
- A CNI that **enforces NetworkPolicy**. kind's default CNI does not, and both
  Substrate (WorkerPool ingress) and the control-plane manifests rely on
  NetworkPolicy. With kind, create the cluster with `disableDefaultCNI: true`
  and install a CNI that enforces policy (Calico is verified with Vela).
- Advertise a pod CIDR that matches the CNI, e.g. `10.244.0.0/16` for Calico.

## Install

```bash
git clone --depth 1 --branch v1.1.0 https://github.com/agent-substrate/substrate.git
cd substrate
export ATE_INSTALL_KIND=true                      # on kind; omit for a real cluster
go run ./cmd/ate-setup deploy ate-system \
  --credential-provider='{"name":"k8s.io"}' \
  --image-repo ghcr.io/agent-substrate/substrate --image-tag v1.1.0 \
  --ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/vela-control-plane/sa/vela-control-plane
```

`--ingress-allowed-spiffe-ids` is mandatory: without it `atenet-router` serves
no traffic, so the control plane cannot reach any Actor. The value is the
control plane's Pod identity (namespace `vela-control-plane`, ServiceAccount
`vela-control-plane`).

On a cluster without Docker Hub access, mirror the third-party images the
install references (`postgres`, `rustfs`, `prometheus`,
`opentelemetry-collector-contrib`, `jaeger`, `aws-cli`) into a registry the
cluster can pull from and point the manifests at it.

## Runtime side

```bash
kubectl create ns vela-runtime
kubectl-ate create atespace vela-runtime
kubectl apply -f deploy/substrate/workerpool.yaml
kubectl -n vela-runtime apply -f deploy/substrate/postgres.yaml   # needs pg-tls, pg-auth
# substitute image/env placeholders, then:
kubectl-ate create actor-template -f deploy/substrate/actor-template.json
kubectl-ate create actor runtime-1 -a vela-runtime --template runtime
kubectl-ate create egress-policy runtime-1 -a vela-runtime -f deploy/substrate/egress-policy.json
kubectl-ate resume actor runtime-1 -a vela-runtime
```

Notes:

- `deploy/substrate/egress-policy.json` contains two `tlsPassthrough` rules:
  1. PostgreSQL 5432 by exact SNI
     (`pg-direct-tls.vela-runtime.svc.cluster.local`, port 5432);
  2. the LLM host by exact hostname
     (`agentgateway-aii.datarangers-onpremise.volces.com`, port 443).
  v1.1.0 decides passthrough on the ClientHello SNI, so a bare `"*"` is not
  needed and must not be used. Each Actor gets its own EgressPolicy created
  by the control plane (it is not inherited from another Actor); the rules
  template is the `egressRules` field of the control-plane cluster profile
  (`control-plane/deploy/kubernetes/control-plane.yaml`), kept in sync with
  this file.
- WorkerPool capacity: a worker schedules Actors against its
  `template.resources.limits`, so one 1000m/1Gi worker holds one 1000m Actor at
  a time and concurrent Actor capacity is `replicas × per-worker capacity`.
  `deploy/substrate/workerpool.yaml` sets `replicas: 3`; scale with
  `kubectl -n vela-runtime patch workerpool runtime --type=merge -p '{"spec":{"replicas":3}}'`
  or by editing the manifest.
- Worker egress is restricted by Substrate's WorkerPool NetworkPolicy
  (atenet-egress 443/8443 plus DNS). To export OTLP metrics/traces from a
  worker to the collector in `otel-system`, apply the additional policy
  (NetworkPolicy rules are additive and do not lift the Substrate rules):

  ```bash
  kubectl apply -f deploy/substrate/worker-otlp-egress.yaml
  ```
- `goldenSnapshotConfig` is disabled because golden snapshot creation wakes a
  golden Actor without the per-Actor egress policy, so a runtime that needs
  PostgreSQL before `/readyz` can never come up.
- The Actor template's `resources.limits` uses the v1.1.0 fields
  `cpuMillicores` and `memoryBytes`; the older `cpu`/`memory` strings are gone.
- The Actor image is pinned by digest. The upstream CI image does not carry the
  PostgreSQL CA. You can use the ghcr runtime image directly and put the CA in
  the template env as `VELA_PG_CA_PEM` (multi-line text or `\n`-escaped), so
  no derived image is needed; alternatively `Dockerfile` still builds a
  derived image with the CA at `/app/certs/pg-ca.crt` for `VELA_PG_CA_FILE`.
- `atelet` downloads the gVisor release from `storage.googleapis.com` the first
  time a Worker needs it. On a slow link that download can exceed
  `--sandbox-asset-fetch-timeout` (5m) and leave the Worker `UNAVAILABLE`; the
  asset cache is content-addressed under
  `/var/lib/ate/sandbox-asset-cache/entries/`, so it can be pre-seeded.
- `postgres.yaml` keeps the runtime PostgreSQL data — the pi-durable harness
  state — on the `postgres-data` PVC (5 GiB, `Recreate` strategy because the
  claim is ReadWriteOnce). An existing install that ran with the old
  `emptyDir` loses that state when the Deployment is replaced; dump and restore
  it around the switch:

  ```bash
  kubectl -n vela-runtime exec deploy/pg-direct-tls -- \
    sh -c 'pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc' > runtime-pg.dump
  kubectl -n vela-runtime apply -f deploy/substrate/postgres.yaml
  kubectl -n vela-runtime rollout status deploy/pg-direct-tls
  kubectl -n vela-runtime exec -i deploy/pg-direct-tls -- \
    sh -c 'pg_restore -U "$POSTGRES_USER" -d "$POSTGRES_DB" --no-owner' < runtime-pg.dump
  ```

  Then resume the Actor if it crashed while PostgreSQL was replaced.

## Changing the Actor template or model

An Actor's UID is written into the control plane's immutable `actor_bindings` row.
Deleting and recreating the Actor (`kubectl-ate delete actor` + `create actor`)
gives it a new UID, and every dispatch then fails the pinned-identity check:

```text
actor ready: actor identity does not match pinned binding:
  expected ... uid="04193066-..."
  observed ... uid="6c991401-..."
```

Requests stay `queued` with `lastError = "dispatch deferred; retrying the pinned
Actor"` forever.

Use a new template instead of recreating the Actor:

```bash
kubectl-ate create actor-template -f deploy/substrate/actor-template.json   # with a new metadata.name
kubectl-ate update actor runtime-1 -a vela-runtime --template runtime-llm
```

`kubectl-ate update actor --template` only repoints the Actor; its UID (and the
binding) stay valid. `runtime-1` then picks up the new env on its next resume —
suspend it first so in-flight requests never cross models.

If the Actor was already recreated, update the binding to the new UID (the table
is guarded by an immutability trigger) and restart the workers that cache the
binding:

```sql
ALTER TABLE vela.actor_bindings DISABLE TRIGGER immutable_binding;
UPDATE vela.actor_bindings SET actor_uid = '<new-uid>' WHERE id = '<binding-id>';
ALTER TABLE vela.actor_bindings ENABLE TRIGGER immutable_binding;
```

```bash
kubectl -n vela-control-plane rollout restart \
  deploy/control-plane-dispatcher deploy/control-plane-reconciler
```

Without the restart the resolver keeps its cached client and reports
`binding changed unexpectedly`.

## Control plane

See `../../../control-plane/deploy/kubernetes/`.
