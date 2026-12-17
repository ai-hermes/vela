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

- The egress policy names the PostgreSQL ClusterIP Service's exact DNS name.
  v1.1.0 decides passthrough on the ClientHello SNI, so a bare `"*"` is no
  longer needed and should not be used.
- `goldenSnapshotConfig` is disabled because golden snapshot creation wakes a
  golden Actor without the per-Actor egress policy, so a runtime that needs
  PostgreSQL before `/readyz` can never come up.
- The Actor template's `resources.limits` uses the v1.1.0 fields
  `cpuMillicores` and `memoryBytes`; the older `cpu`/`memory` strings are gone.
- The Actor image is pinned by digest. The upstream CI image does not carry the
  PostgreSQL CA; `Dockerfile` builds a derived image with it under
  `/app/certs/pg-ca.crt`.
- `atelet` downloads the gVisor release from `storage.googleapis.com` the first
  time a Worker needs it. On a slow link that download can exceed
  `--sandbox-asset-fetch-timeout` (5m) and leave the Worker `UNAVAILABLE`; the
  asset cache is content-addressed under
  `/var/lib/ate/sandbox-asset-cache/entries/`, so it can be pre-seeded.

## Control plane

See `../../../control-plane/deploy/kubernetes/`.
