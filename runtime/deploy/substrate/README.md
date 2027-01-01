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

### Lab environment checklist (vela-01, verified 2026-12-23)

- **Host / kernel**: Debian 12, run as root, kernel **6.12.95** from
  `bookworm-backports`. Substrate v1.1.0 requires Linux >= 6.7 (or >= 6.6.23)
  for overlayfs `lowerdir+`; kernel 6.1 fails at Actor rootfs compose with
  `invalid argument`. Check with `uname -r`; upgrade and reboot if older. When
  upgrading, check out-of-tree/DKMS third-party modules still build for the new
  kernel before relying on them.
- **Tools**: Docker (`docker.io`), kind **v0.32.0**, kubectl, and
  `kubectl-ate` built from Substrate v1.1.0 source:
  `go build -mod=vendor -o /usr/local/bin/kubectl-ate ./cmd/kubectl-ate`.
- **Local registry**: container `kind-registry` on `127.0.0.1:5001`
  (`registry:3`), connected to the kind Docker network (`kind`), with the
  standard `local-registry-hosting` ConfigMap created in `kube-public`.
- **Kind cluster** `substrate`, context `kind-substrate`:
  - API server feature gates `ClusterTrustBundle`,
    `ClusterTrustBundleProjection`, `PodCertificateRequest`; runtimeConfig
    `certificates.k8s.io/v1beta1: "true"`;
  - `networking.disableDefaultCNI: true`, `podSubnet: 10.244.0.0/16`,
    `serviceSubnet: 10.96.0.0/12`;
  - `extraMounts` host `/var/lib/ate` -> node `/var/lib/ate` (Actor
    rootfs/overlayfs must be on real ext4, not the kind node's overlay);
  - Calico v3.31.0 (VXLAN) because kindnet does not enforce NetworkPolicy;
    patch `CALICO_IPV4POOL_CIDR=10.244.0.0/16`, `CALICO_IPV4POOL_IPIP=Never`,
    `CALICO_IPV4POOL_VXLAN=Always`.
- **Kind node containerd registry config**:
  `/etc/containerd/certs.d/localhost:5001/hosts.toml` redirects to
  `http://kind-registry:5000`; `/etc/containerd/certs.d/docker.io/hosts.toml`
  mirrors Docker Hub (Daocloud/1ms); `config_path = "/etc/containerd/certs.d"`
  is enabled in the containerd config. Docker Hub may be unreachable directly
  from the host, so mirrors are needed. Mirror ghcr images into the local
  registry with
  `skopeo copy --override-os linux --override-arch amd64 --dest-tls-verify=false`
  (through an SSH tunnel to `127.0.0.1:5001` when copying from another host).
- **Substrate images**: v1.1.0 prebuilt images are mirrored under
  `localhost:5001/agent-substrate/substrate/*:v1.1.0` and passed to
  `ate-setup` with `--image-repo localhost:5001/agent-substrate/substrate
  --image-tag v1.1.0`.
- **gVisor asset**: `atelet` normally downloads
  `gs://gvisor/releases/release/20261207.3/x86_64/gvisor.tar.zstd`. On a slow
  or blocked GCS path, preseed the content-addressed cache under
  `/var/lib/ate/sandbox-asset-cache/entries/<sha256("sha256:<asset-sha>")>/data`
  with the extracted release plus `meta.json`, then verify the workers become
  `Ready`.
- **Generic requirements**: Kubernetes with `PodCertificateRequest`,
  `ClusterTrustBundle` and `ClusterTrustBundleProjection` enabled; a CNI that
  **enforces NetworkPolicy** (Calico verified; Substrate WorkerPool ingress and
  the Vela control-plane manifests depend on it); a pod CIDR matching the CNI
  (`10.244.0.0/16` for Calico).

## Install

```bash
git clone --depth 1 --branch v1.1.0 https://github.com/agent-substrate/substrate.git
cd substrate
go build -mod=vendor -o /usr/local/bin/kubectl-ate ./cmd/kubectl-ate

go run -mod=vendor ./cmd/ate-setup deploy ate-system \
  --kind --kind-cluster-name substrate --context kind-substrate \
  --credential-provider='{"name":"k8s.io"}' \
  --image-repo localhost:5001/agent-substrate/substrate --image-tag v1.1.0 \
  --sandbox-classes=gvisor --rollout-timeout 5m \
  --ingress-allowed-spiffe-ids=spiffe://cluster.local/ns/vela-control-plane/sa/vela-control-plane
```

Use `--kind-cluster-name substrate` (the default is `kind`, which targets the
wrong cluster) and `--rollout-timeout` (kebab-case; camelCase is rejected).
`--ingress-allowed-spiffe-ids` is mandatory: without it `atenet-router` serves
no traffic, so the control plane cannot reach any Actor. The value is the
control plane's Pod identity (namespace `vela-control-plane`, ServiceAccount
`vela-control-plane`). On a host without Docker Hub access, mirror the
third-party images the install references into your own registry and render the
manifests with a registry/prefix (e.g. `IMAGE_REGISTRY=... IMAGE_PREFIX=/container
python3 scripts/image_refs.py <manifest>`). Repository manifests use canonical
upstream/ghcr image references (`postgres:18-alpine@sha256:...`,
`ghcr.io/ai-hermes/vela-*`) rather than hardcoded mirror prefixes.

### `kubectl-ate` context and token

Admin commands need a token with the `api.ate-system.svc` audience (the
ServiceAccount's default audience is rejected):

```bash
umask 077
mkdir -p /root/.ate
kubectl --context kind-substrate -n ate-system create token ate-client \
  --duration 8760h --audience api.ate-system.svc > /root/.ate/token
kubectl-ate --context kind-substrate --token-file /root/.ate/token get actor runtime-1 -a vela-runtime
```

Keep the token file mode 600 and never print it. Do **not** use the shared
`ate-client` ServiceAccount token in production; use an individual user token
(`--token-file`) in production so the grant is attributable and revocable.

## Build the config placeholder image

From the repository root, set the image repository to a registry the
Substrate worker can pull from and select the WorkerPool's Linux platform.
This image supplies an empty filesystem for the `vela-config` volume shared
by the Node and LangGraph ActorTemplates.

```sh
placeholder_repository=registry.example.com/vela/config-placeholder
worker_platform=linux/amd64
metadata_file="$(mktemp)"

docker buildx build --platform "$worker_platform" \
  --build-arg SOURCE_DATE_EPOCH=0 --provenance=false --sbom=false \
  --output type=image,push=true,oci-mediatypes=true \
  --metadata-file "$metadata_file" \
  -t "${placeholder_repository}:empty-v1" runtime/deploy/substrate/config-placeholder

placeholder_digest="$(jq -er '."containerimage.digest"' "$metadata_file")"
printf '%s@%s\n' "$placeholder_repository" "$placeholder_digest"
rm "$metadata_file"
```

Fill `<CONFIG_PLACEHOLDER_IMAGE>` with the repository path and
`<CONFIG_PLACEHOLDER_IMAGE_DIGEST>` with the reported digest including its
`sha256:` prefix. The printed reference is the resulting value of
`volumes[].image.reference` for `vela-config`.

## Runtime side

Run these commands from the Vela repository root after the cluster and
Substrate are installed.

1. Create the namespace/atespace and grant the control plane's Pod identity
   `editor` on `vela-runtime`:

   ```bash
   kubectl --context kind-substrate create ns vela-runtime
   kubectl-ate --context kind-substrate --token-file /root/.ate/token \
     create atespace vela-runtime
   kubectl-ate --context kind-substrate --token-file /root/.ate/token \
     create access-policy -a vela-runtime -f - <<'EOF'
   members:
     - user:spiffe://cluster.local/ns/vela-control-plane/sa/vela-control-plane
   role: editor
   EOF
   ```

2. Create runtime PostgreSQL Secrets and apply the runtime PostgreSQL
   Deployment. `pg-tls` in `vela-runtime` is separate from the control-plane
   `pg-tls`; its server certificate SAN must cover
   `pg-direct-tls.vela-runtime.svc.cluster.local` (generate it the same way as
   `control-plane/deploy/kubernetes/README.md` with that SAN, then create
   `pg-tls` in `vela-runtime`; `ca.crt` is the client CA). `pg-auth` provides
   `POSTGRES_USER`, `POSTGRES_PASSWORD` and `POSTGRES_DB` (values stay out of
   the repo):

   ```bash
   # Optional: render canonical postgres:18-alpine@sha256:... under your mirror
   IMAGE_REGISTRY=registry.example.com IMAGE_PREFIX=/container \
     python3 scripts/image_refs.py runtime/deploy/substrate/postgres.yaml | \
     kubectl --context kind-substrate -n vela-runtime apply -f -
   kubectl --context kind-substrate -n vela-runtime rollout status deploy/pg-direct-tls
   ```

3. Apply the WorkerPool. Set `spec.workerImage` to a path the kind node can
   pull; in the lab use the local registry mirror, e.g.
   `localhost:5001/agent-substrate/substrate/ateworker-gvisor:v1.1.0`:

   ```bash
   kubectl --context kind-substrate -n vela-runtime apply -f runtime/deploy/substrate/workerpool.yaml
   kubectl --context kind-substrate -n vela-runtime patch workerpool runtime --type=merge \
     -p '{"spec":{"workerImage":"localhost:5001/agent-substrate/substrate/ateworker-gvisor:v1.1.0"}}'
   ```

4. Apply the ActorTemplate(s). Replace the image/env placeholders using the
   runtime image from your registry (e.g. `<registry>/<prefix>/vela-runtime:<tag>`), direct
   TLS runtime DB URL and CA (`VELA_PG_CA_PEM` with the upstream image, or the
   derived image + `VELA_PG_CA_FILE`). Template names must match
   `profiles.json`'s `actorTemplate`/`adapterTemplates` (the example file is
   named `runtime`).

   Set the `vela-config` volume reference using the
   [published placeholder image and digest](#build-the-config-placeholder-image).
   Later config switches reuse the `/run/vela/config` mount.

   ```bash
   kubectl-ate --context kind-substrate --token-file /root/.ate/token \
     create actor-template -f runtime/deploy/substrate/actor-template.json
   ```

   For the environment fallback, replace `<TENANT_ID>` and `<AGENT_ID>` with the
   bound tenant ID and Agent UUID. For an existing Actor with the same volume
   layout, use a new template name and repoint the Actor to the rendered template.
   Legacy Actors without a compatible config volume remain on their original
   templates in echo mode. Each identity-configured
   template must serve only its configured tenant and Agent.

   If multiple dedicated Agents use the same adapter template, omit both
   `VELA_TENANT_ID` and `VELA_AGENT_ID`. On the existing environment-only runtime,
   expect `tool_idempotency_disabled` at startup and no scoped tool keys.
   Once the control plane sends identity and the runtime advertises
   `features.submissionIdentity: true`, each new submission with identity uses
   its own tenant and Agent even on a shared template. Older runtimes and
   submissions without stored identity continue to use the environment pair
   when available, or run tools without a key. See
   [v2 §7.5](../../../docs/runtime-protocol-v2.md#75-submission-identity).

   ActorTemplate v1.1.0 `EnvVar` supports only literal `value` (there is no
   `secretKeyRef`). Keep `AGENTGATEWAY_API_KEY` in a mode-600 file or
   Kubernetes Secret out of band, inject it as a literal env value carefully,
   and never print/log it. Use `VELA_MODEL_PROVIDER=agentgateway` and
   `VELA_MODEL_ID=deepseek-v4.1-flash` (verified on the lab; see
   the AgentGateway note below).

5. **Run the runtime schema migration before the first Actor resume.** Use a
   one-off Job with the runtime image and command
   `/usr/local/bin/node /app/dist/migrate.js`, setting
   `VELA_DATABASE_URL`, `VELA_PG_DIRECT_TLS=1`, `VELA_PG_CA_PEM` (or the CA
   file equivalent) and `VELA_SCHEMA=vela`. Without it `/readyz` stays 503 and
   the Actor logs `relation "vela.durable_leases" does not exist`. Inject the
   URL/CA from your 600 secret files; do not commit or echo them.

6. Create and start `runtime-1`, with its own egress policy before the first
   resume:

   ```bash
   kubectl-ate --context kind-substrate --token-file /root/.ate/token \
     create actor runtime-1 -a vela-runtime --template runtime
   kubectl-ate --context kind-substrate --token-file /root/.ate/token \
     create egress-policy runtime-1 -a vela-runtime -f runtime/deploy/substrate/egress-policy.json
   kubectl-ate --context kind-substrate --token-file /root/.ate/token \
     resume actor runtime-1 -a vela-runtime
   kubectl-ate --context kind-substrate --token-file /root/.ate/token \
     get actor runtime-1 -a vela-runtime   # expect ACTOR_STATE_RUNNING
   ```

7. Only then deploy the control plane
   (`control-plane/deploy/scripts/deploy-all.sh --context kind-substrate ...`).
   The control-plane migration probes the Actor; if `runtime-1` is absent it
   fails with `actor health returned 404`.

Notes:

- `runtime/deploy/substrate/egress-policy.json` contains two `tlsPassthrough` rules:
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
  `runtime/deploy/substrate/workerpool.yaml` sets `replicas: 3`; scale with
  `kubectl -n vela-runtime patch workerpool runtime --type=merge -p '{"spec":{"replicas":3}}'`
  or by editing the manifest.
- Worker egress is restricted by Substrate's WorkerPool NetworkPolicy
  (atenet-egress 443/8443 plus DNS). To export OTLP metrics/traces from a
  worker to the collector in `otel-system`, apply the additional policy
  (NetworkPolicy rules are additive and do not lift the Substrate rules):

  ```bash
  kubectl apply -f runtime/deploy/substrate/worker-otlp-egress.yaml
  ```
- `goldenSnapshotConfig` is disabled because golden snapshot creation wakes a
  golden Actor without the per-Actor egress policy, so a runtime that needs
  PostgreSQL before `/readyz` can never come up.
- The Actor template's `resources.limits` uses the v1.1.0 fields
  `cpuMillicores` and `memoryBytes`; the older `cpu`/`memory` strings are gone.
- Use the runtime image from your registry (e.g.
  `<IMAGE_REGISTRY>/<IMAGE_PREFIX>/vela-runtime:<tag>` or an explicit digest) in
  the ActorTemplate and migration Job. The
  upstream CI image does not carry the PostgreSQL CA. You can use it directly
  and put the CA in the template env as `VELA_PG_CA_PEM` (multi-line text or
  `\n`-escaped), so no derived image is needed; alternatively `Dockerfile`
  still builds a derived image with the CA at `/app/certs/pg-ca.crt` for
  `VELA_PG_CA_FILE`.
- `atelet` downloads the gVisor release `20261207.3` from
  `gs://gvisor/releases/release/20261207.3/x86_64/gvisor.tar.zstd` the first
  time a Worker needs it. On a slow link that download can exceed
  `--sandbox-asset-fetch-timeout` (5m) and leave the Worker `UNAVAILABLE`.
  The cache is content-addressed under
  `/var/lib/ate/sandbox-asset-cache/entries/<sha256("sha256:<asset-sha>")>/data`;
  pre-seed that directory with the extracted release plus `meta.json` (the
  host `/var/lib/ate` is mounted into the kind node) and verify the workers
  become `Ready`.
- AgentGateway model selection: `VELA_MODEL_PROVIDER=agentgateway`,
  `VELA_MODEL_ID=deepseek-v4.1-flash` is verified on the lab. The runtime's
  catalog default `gpt-6-astra` currently fails upstream with HTTP 400
  `reasoning effort minimal` because thinking `off` maps to `minimal`; do not
  use it as the lab default. `/readyz` validates provider/model/key selection
  locally, but upstream errors only appear on the first model call. After
  resume, verify with the tenant API smoke request and check the completed
  answer fields:

  ```bash
  # $BASE / $TENANT_KEY / $AGENT_ID are already configured; never echo the key.
  curl -sS -H "Authorization: Bearer $TENANT_KEY" \
    -H 'Content-Type: application/json' \
    -X POST "$BASE/v1/agents/$AGENT_ID/requests" \
    -d '{"requestId":"model-check-1","aggregateId":"model-check","prompt":"Reply with exactly one word: ok"}'
  # Poll GET $BASE/v1/requests/<id> until completed; expect
  # answer.provider="agentgateway", answer.model="deepseek-v4.1-flash".
  ```
- `postgres.yaml` keeps the runtime PostgreSQL data — the pi-durable harness
  state — on the `postgres-data` PVC (5 GiB, `Recreate` strategy because the
  claim is ReadWriteOnce). An existing install that ran with the old
  `emptyDir` loses that state when the Deployment is replaced; dump and restore
  it around the switch:

  ```bash
  kubectl -n vela-runtime exec deploy/pg-direct-tls -- \
    sh -c 'pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc' > runtime-pg.dump
  kubectl -n vela-runtime apply -f runtime/deploy/substrate/postgres.yaml
  kubectl -n vela-runtime rollout status deploy/pg-direct-tls
  kubectl -n vela-runtime exec -i deploy/pg-direct-tls -- \
    sh -c 'pg_restore -U "$POSTGRES_USER" -d "$POSTGRES_DB" --no-owner' < runtime-pg.dump
  ```

  Then resume the Actor if it crashed while PostgreSQL was replaced.

## Gateway MITM trust and egress upstream CA (5.4 reference samples)

The 5.4 reference samples (`docs/reference-samples.md`) rely on the Substrate
egress gateway intercepting HTTPS to inject credentials. That MITM requires the
Actor to trust the gateway CA and the gateway to trust private-CA upstreams.

- **Actor side (already in `actor-template.json`)**: the `system-info` volume
  carries a second data source that projects the gateway MITM CA plus the
  public system roots into one PEM file, and the runtime reads it through
  `NODE_EXTRA_CA_CERTS`:

  ```json
  { "trustBundle": {
      "names": ["egress-mitm.ate.dev", "system-roots.ate.dev"],
      "path": "egress-trust-bundle/trust-bundle.pem" } }
  ```

  mounted at `/run/ate` (so the file is
  `/run/ate/egress-trust-bundle/trust-bundle.pem`) with
  `NODE_EXTRA_CA_CERTS=/run/ate/egress-trust-bundle/trust-bundle.pem`. Apply a
  new template that includes this source before relying on any `https` egress
  rule; without it the Actor rejects the gateway's intercepted TLS.

- **Gateway side**: `atenet-egress` only trusts the envoy image's built-in
  system roots when re-originating TLS upstream, so a private-CA sample service
  fails with 503. Patch the Substrate deployment to merge system roots + private
  CAs into the upstream-validation SDS bundle, and (optionally) a token-exchange
  CA volume. See `egress-upstream-ca/README.md` and remember to reapply after
  every Substrate upgrade.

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

For an Actor that already uses the config volume, use a new template with the
same volume layout:

```bash
kubectl-ate --context kind-substrate --token-file /root/.ate/token \
  create actor-template -f runtime/deploy/substrate/actor-template.json   # with a new metadata.name (and literal env values)
kubectl-ate --context kind-substrate --token-file /root/.ate/token \
  update actor runtime-1 -a vela-runtime --template runtime-llm
```

`kubectl-ate update actor --template` only repoints the Actor; its UID (and the
binding) stay valid. `runtime-1` then picks up the new env on its next resume —
suspend it first so in-flight requests never cross models. To verify the new
model, submit a request after resume and check the completed answer's
`answer.provider`/`answer.model` (not just `/readyz`).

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

## Reboot recovery

Kind clusters are not automatically restored after a host reboot. Recreate the
`substrate` cluster with the same kind configuration (feature gates,
`runtimeConfig`, `disableDefaultCNI`, pod/service CIDRs, `/var/lib/ate`
extraMounts), reinstall Calico and the node containerd registry config, restore
local secrets/certs from their 600 files outside the repo (e.g.
`/root/workspace/vela-deploy/`; directories 700, files 600), re-seed
`/var/lib/ate/sandbox-asset-cache` if needed, then redeploy Substrate, the
runtime side above, and the control plane. There is no automated reboot
recovery script in this repository.

## Control plane

See `../../../control-plane/deploy/kubernetes/`.
