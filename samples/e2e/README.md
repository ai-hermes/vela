# 5.4e — Lab e2e runbook for the reference samples

This directory automates and documents the lab end-to-end run for the two batch
5.4 reference samples:

- **Memory MCP** (external service maintained in
  [ai-hermes/vela-apps `apps/memory-mcp`](https://github.com/ai-hermes/vela-apps/tree/main/apps/memory-mcp);
  pinned lab manifest `memory-mcp/deploy.yaml`; platform contract `docs/mcp-service-contract.md`)
- **Credential/OBO Proxy** (`samples/obo-proxy` — design `docs/reference-samples-credential-obo-proxy.md`)

It does **not** reimplement the normative design docs; it only packages the lab
procedure, the `egressRules` fragments, a fake upstream fixture and a `--dry-run`
-safe script. The normative sources of truth are `docs/reference-samples.md`
(§3–§6), the Memory MCP design §7 in
[vela-apps](https://github.com/ai-hermes/vela-apps/blob/main/apps/memory-mcp/docs/reference-samples-memory-mcp.md), `docs/mcp-service-contract.md` §3 and
`docs/reference-samples-credential-obo-proxy.md` §6.

## Files

| Path | Purpose |
| --- | --- |
| `egress-rules.json` | Two `https` egress-rule fragments (memory MCP `actorJwt` + OBO upstream `tokenExchange`) to **append** to the control-plane profile `egressRules` (never replace existing rules). |
| `memory-mcp/deploy.yaml` | Memory MCP manifest vendored from `ai-hermes/vela-apps` at a pinned commit (provenance in the file header); the script renders `MEMORY_IMAGE` over its `image:`. |
| `run-lab-e2e.sh` | Idempotent, `--dry-run`-safe lab runner with per-step PASS/FAIL/SKIP/MANUAL summary. |
| `fake-upstream/fake-upstream.py` | Stdlib-only fake OAuth IdP (`POST /token`) + upstream API (`GET /v1/me`) used to verify OBO token exchange. |
| `fake-upstream/deploy.yaml` | Deployment + Service for the fake upstream (TLS on 443 → container 8443). |
| `cp-tls-proxy/proxy.py` | Stdlib-only TLS termination proxy for the lab's plain-HTTP control-plane Service (required by obo-proxy's HTTPS control-plane URL). |
| `cp-tls-proxy/deploy.yaml` | Deployment + Service (`control-plane-tls:443`) for the lab TLS proxy; script creates the `cp-tls-proxy` ConfigMap from `proxy.py`. |

## Prerequisites

Follow `runtime/deploy/substrate/README.md` and
`control-plane/deploy/kubernetes/README.md` first. In particular, the lab
(`vela-01`, context `kind-substrate`) must have:

- Substrate v1.1.0 with `runtime-1` `ACTOR_STATE_RUNNING` and a running control
  plane (schema **v23**, `control-plane-api` ready; includes the admin actor-binding lookup API).
- The Q22-4 egress upstream CA patch (`runtime/deploy/substrate/egress-upstream-ca/`):
  `egress-upstream-ca` projected volume on `atenet-egress`, `watched_directory`
  set in the `sds-egress-upstream-validation.yaml` ConfigMap key, the
  `vela.dev:egress-upstream:system-roots` ClusterTrustBundle, and (for a
  private-CA obo-proxy) `atenet-token-exchange-ca`.
- The runtime Actor template that trusts the gateway MITM CA
  (`actor-template.json` already has the `trustBundle` data source and
  `NODE_EXTRA_CA_CERTS`).
- Local registry mirror for ghcr images (samples) and Docker Hub images
  (`python:3.12-alpine` for the fake upstream, `postgres:18-alpine` for the
  samples Postgres) — see `runtime/deploy/substrate/README.md` §"Cluster
  prerequisites".
- `kubectl`, `jq`, `curl`, `openssl`, `python3`; `kubectl-ate` + an
  `api.ate-system.svc`-audience token at `ATE_TOKEN_FILE` (default
  `/root/.ate/token`) only for the Actor-template/suspend steps.

## 1. Build and mirror the sample images

Memory MCP is built and released by
[ai-hermes/vela-apps](https://github.com/ai-hermes/vela-apps) CI; do not build it
from this repository. The script defaults `MEMORY_IMAGE` to the published digest
`ghcr.io/ai-hermes/vela-apps/memory-mcp@sha256:c37519a83cb91ab7e808f735c0b8bae9829a09e6cb88f07fe4b320977dd7085a`
(tag `0.1.1`). obo-proxy has its own `Dockerfile` here. Manifests reference
canonical images (`ghcr.io/ai-hermes/vela-apps/memory-mcp:0.1.1`,
`ghcr.io/ai-hermes/vela-samples/obo-proxy:0.1.0`, `python:3.12-alpine`,
`postgres:18-alpine`). Configure your own mirror with
`IMAGE_REGISTRY` + `IMAGE_PREFIX` (the script rewrites canonical/ghcr refs via
`scripts/image_refs.py`), or pass full explicit refs through `MEMORY_IMAGE` /
`OBO_IMAGE` / `UPSTREAM_IMAGE` / `CP_TLS_PROXY_IMAGE` / `PG_IMAGE`:

```sh
# Example: build and push into your registry under /container
docker build -t obo-proxy:lab samples/obo-proxy
# docker tag obo-proxy:lab <registry>/<prefix>/vela-samples/obo-proxy:0.1.0
# docker push ...
# Or mirror from ghcr / Docker Hub with skopeo:
skopeo copy --override-os linux --override-arch amd64 --dest-tls-verify=false \
  docker://ghcr.io/ai-hermes/vela-apps/memory-mcp@sha256:c37519a83cb91ab7e808f735c0b8bae9829a09e6cb88f07fe4b320977dd7085a \
  docker://<registry>/<prefix>/vela-apps/memory-mcp:0.1.1
skopeo copy --override-os linux --override-arch amd64 --dest-tls-verify=false \
  docker://docker.io/python:3.12-alpine \
  docker://<registry>/<prefix>/python:3.12-alpine
skopeo copy --override-os linux --override-arch amd64 --dest-tls-verify=false \
  docker://docker.io/postgres:18-alpine \
  docker://<registry>/<prefix>/postgres:18-alpine
```

Then run the script with the same registry/prefix (no manifest edits needed):

```sh
IMAGE_REGISTRY=registry.example.com IMAGE_PREFIX=/container \
  samples/e2e/run-lab-e2e.sh --apply --confirm-drift --path shared ...
```

`scripts/image_refs.py` rewrites `ghcr.io/ai-hermes/<rest>` to
`<registry>/<prefix>/<rest>` and canonical third-party refs to
`<registry>/<prefix>/<image>`; explicit refs with their own registry are kept
as-is. Without `IMAGE_REGISTRY`/`IMAGE_PREFIX`, manifests use the canonical
third-party/ghcr references directly.

## 2. Certificates, CAs and ClusterTrustBundles

The samples serve TLS with **private CAs** so the Q22-4 gateway behavior is
observable end-to-end.

1. Create one private CA and issue serving certs whose SANs match the Service
   DNS names. Example for the sample services (all in `vela-runtime`), plus
   `control-plane-tls.vela-runtime.svc` for the lab TLS termination proxy used
   by obo-proxy:

   ```sh
   openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
     -keyout sample-ca.key -out sample-ca.pem -days 365 \
     -subj "/CN=vela-e2e-sample-ca"
   # For each SAN list (memory-mcp / obo-proxy / fake-upstream .vela-runtime.svc.cluster.local,
   # plus control-plane-tls.vela-runtime.svc / .cluster.local for cp-tls-proxy)
   openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
     -keyout tls.key -out tls.csr -subj "/CN=<svc>.vela-runtime.svc.cluster.local"
   openssl x509 -req -in tls.csr -days 365 -CA sample-ca.pem -CAkey sample-ca.key -CAcreateserial \
     -extfile <(printf 'subjectAltName=DNS:<svc>,DNS:<svc>.vela-runtime.svc,DNS:<svc>.vela-runtime.svc.cluster.local') \
     -out tls.crt
   ```

2. Publish the private CA to the egress gateway (this is what the CA hot-reload
   step toggles):

   ```sh
   sed 's/^/    /' sample-ca.pem > /tmp/sample-ca-pem
   kubectl --context kind-substrate apply -f - <<EOF
   apiVersion: certificates.k8s.io/v1beta1
   kind: ClusterTrustBundle
   metadata:
     name: vela.dev:egress-upstream:sample-ca
     labels:
       vela.dev/egress-upstream: "true"
   spec:
     signerName: vela.dev/egress-upstream
     trustBundle: |
   $(cat /tmp/sample-ca-pem)
   EOF
   ```

   If obo-proxy also uses that private CA for its `/token` endpoint, publish the
   same CA as `atenet-token-exchange-ca` (no `signerName`, optional volume in
   `atenet-egress`) and restart `atenet-egress` once (ext-proc reads it only at
   startup). See `runtime/deploy/substrate/egress-upstream-ca/README.md` §4.

   The `vela.dev/egress-upstream` CTBs must use `apiVersion:
certificates.k8s.io/v1beta1` (the lab cluster only enables v1beta1), literal
PEM `trustBundle` (not base64), and — because `signerName` is set — a
`metadata.name` prefixed `vela.dev:egress-upstream:` + a trailing `:`
(e.g. `vela.dev:egress-upstream:sample-ca`). You must also (a) apply the
`patch-atenet-egress.yaml` projected-volume patch, (b) merge-patch the
`atenet-egress` ConfigMap key `sds-egress-upstream-validation.yaml` to set
`trusted_ca.filename` → `/run/egress-upstream-ca/ca-bundle.crt` **and**
`watched_directory.path` → `/run/egress-upstream-ca`, then (c) run **one**
`kubectl -n ate-system rollout restart deployment/atenet-egress` so the SDS
config change takes effect; only after that restart do CA add/remove
hot-reload via `watched_directory`. See
`runtime/deploy/substrate/egress-upstream-ca/README.md` §2–§3 for the exact
merge-patch and restart commands (the script's `substrate-egress-ca` step
verifies these prerequisites, and installs the CTBs + volume patch with
`--confirm-drift`; the SDS merge-patch + one restart remain the only manual
operator steps).

3. The samples validate Substrate-issued Actor JWTs against the in-cluster IdP
   (`https://idp.ate-system.svc`), whose serving certificate is signed by the
   servicedns private CA. Extract that trust bundle and publish it as the
   `memory-mcp-ca` ConfigMap (and, when obo-proxy also uses the IdP, as
   `issuer-ca.crt` in `obo-proxy-ca`):

   ```sh
   kubectl --context kind-substrate get clustertrustbundle \
     servicedns.podcert.ate.dev:identity:primary-bundle \
     -o jsonpath='{.spec.trustBundle}' > issuer-ca.crt
   kubectl --context kind-substrate -n vela-runtime create configmap memory-mcp-ca \
     --from-file=issuer-ca.crt=issuer-ca.crt
   ```

4. Create the Kubernetes TLS Secrets from the generated certs (never commit):

   ```sh
   kubectl --context kind-substrate -n vela-runtime create secret tls memory-mcp-tls \
     --cert=tls.crt --key=tls.key
   kubectl --context kind-substrate -n vela-runtime create secret tls obo-proxy-tls \
     --cert=tls.crt --key=tls.key
   kubectl --context kind-substrate -n vela-runtime create secret tls fake-upstream-tls \
     --cert=tls.crt --key=tls.key
   kubectl --context kind-substrate -n vela-runtime create secret tls cp-tls-proxy-tls \
     --cert=tls.crt --key=tls.key
   ```

## 3. Samples Postgres

obo-proxy (schema `obo`) and the external Memory MCP service (schema
`memory_mcp`, owned and migrated by the vela-apps image) can share one Postgres
instance; switching the Memory MCP image does not require wiping the database. In the lab, deploy a small `postgres:18-alpine` Deployment in
`vela-runtime` (database `samples`, user/password via a Secret) and point:

- `MEMORY_DATABASE_URL` (in `memory-mcp-secrets`) at the `samples` database,
- `OBO_DATABASE_URL` (in `obo-proxy-secrets`) at the same `samples` database.

Example DSN (in-cluster, server TLS off for the samples PG is acceptable in the
lab; use TLS if you reuse the runtime PG):

```text
postgres://vela:<pw>@samples-postgres.vela-runtime.svc.cluster.local:5432/samples?sslmode=disable
```

## 4. Sample application Secrets

Create the two sample Secret objects (values stay out of the repo; each admin
token must be ≥32 chars and **differ** from every other token):

```sh
kubectl --context kind-substrate -n vela-runtime create secret generic memory-mcp-secrets \
  --from-literal=admin-token=<32+ chars> \
  --from-literal=control-plane-admin-token=<control-plane admin token, >=32 chars> \
  --from-literal=database-url='postgres://vela:<pw>@samples-postgres.vela-runtime.svc.cluster.local:5432/samples?sslmode=disable'

kubectl --context kind-substrate -n vela-runtime create secret generic obo-proxy-secrets \
  --from-literal=OBO_CONTROL_PLANE_TOKEN=<control-plane admin token, >=32 chars> \
  --from-literal=OBO_ADMIN_TOKEN=<32+ chars> \
  --from-literal=OBO_SECRET_KEY=<32-byte key, base64 or 64-hex> \
  --from-literal=OBO_DATABASE_URL='postgres://vela:<pw>@samples-postgres.vela-runtime.svc.cluster.local:5432/samples?sslmode=disable'
```

`memory-mcp-secrets` also needs `control-plane-admin-token` (the same control
plane admin bearer used by the lookup endpoint) and the control plane URL
pointed at `control-plane.vela-control-plane.svc.cluster.local:8080` (or the lab
internal URL) — see `memory-mcp/deploy.yaml` for the
ConfigMap that references it.

`samples/obo-proxy/deploy/kubernetes/configmap.example.yaml` is a **template**:
its `OBO_CONTROL_PLANE_URL: "https://control-plane.<domain>"` placeholder must be
customized before applying (an uncustomized example would make obo-proxy fail to
reach the control-plane lookup). obo-proxy requires an `https` control-plane
URL (plain `http` is accepted only for loopback). The lab control-plane Service
is plain HTTP, so the repo ships a lab-only TLS front,
`samples/e2e/cp-tls-proxy/` (`proxy.py` + `deploy.yaml`, Service
`control-plane-tls.vela-runtime.svc:443` → control-plane `:8080`). Create its
`cp-tls-proxy` ConfigMap and `cp-tls-proxy-tls` Secret, then set:

```text
OBO_CONTROL_PLANE_URL: "https://control-plane-tls.vela-runtime.svc"
OBO_CONTROL_PLANE_CA_FILE: "/etc/obo-proxy/ca/control-plane-ca.crt"
```

Create the `obo-proxy-ca` ConfigMap with both `issuer-ca.crt` (the IdP
servicedns CA from §2.3) and `control-plane-ca.crt` (the CA that signed the
control-plane-tls serving cert — the sample CA in the lab; see
`deploy/kubernetes/ca-configmap.example.yaml`). If the cluster already exposes
an HTTPS control-plane endpoint, point `OBO_CONTROL_PLANE_URL` at it and omit
`cp-tls-proxy`. The `run-lab-e2e.sh` `samples-apply` step creates the
`cp-tls-proxy` ConfigMap from `proxy.py`, applies
`samples/e2e/cp-tls-proxy/deploy.yaml` and waits for its rollout (it refuses to
apply `OBO_CONFIGMAP` while it still contains `<domain>`; pass a customized
file via `OBO_CONFIGMAP=/path/to/configmap.yaml` or pre-create
`obo-proxy-config` out of band). If the upstream token endpoint also uses a
private CA, include that CA in the trust store visible to the obo-proxy
process (e.g. set `SSL_CERT_FILE` to a bundle containing it; the token client
uses the process system roots while still rejecting private IPs unless
`OBO_SSRF_ALLOWLIST` names the host).

## 5. Egress rules — two explicit paths (shared vs dedicated)

`egress-rules.json` holds **two** `https` egress rule fragments (reused by both
paths; the control-plane profile and the Substrate EgressPolicy use the same
camelCase rule JSON, only `credentialUri` is disallowed):

- **Memory MCP**: `https` rule for
  `memory-mcp.vela-runtime.svc.cluster.local:443`, `effects.replaceHeaders` →
  `Authorization: Bearer <actorJwt>` with `audiences: ["vela-memory"]`,
  `expirationSeconds: 300`.
- **OBO upstream**: `https` rule for `fake-upstream.vela-runtime.svc.cluster.local:443`
  (replace with the real upstream host for a real SaaS), `tokenExchange` →
  `tokenUrl: https://obo-proxy.vela-runtime.svc.cluster.local/token`,
  `subjectActorJwt.audiences: ["vela-obo"]`, `audiences: ["provider:docs"]`,
  `requestedTokenType: urn:ietf:params:oauth:token-type:access_token`.

> The upstream host and the provider (`provider:<id>`) are configured **together**
> and fixed by the rule: the model cannot choose either.

The lab's only Agent is the **shared** Actor `runtime-1`
(`isolation_policy=shared`). The control-plane egress-drift reconciler only
iterates `aggregate_bindings` (dedicated Actors), so **it never updates the
shared `runtime-1` EgressPolicy**. You must choose a path (the script defaults
`--path shared`, which is the primary acceptance path):

### Path A — shared (`--path shared`, primary)

Update `runtime-1`'s Substrate EgressPolicy in place (created from
`runtime/deploy/substrate/egress-policy.json`), keeping every **existing** live
rule (the two `tlsPassthrough` rules plus any unrelated `https` rules) and
appending the two sample `https` rules. Any live rule whose `https` hostname
matches a sample hostname is removed first (dedup), then the sample rules are
appended, so repeated runs are idempotent. The script fetches the live policy
(for its `metadata.uid`/`metadata.version`), merges, and runs:

```sh
kubectl-ate --context kind-substrate --token-file /root/.ate/token \
  get egress-policy runtime-1 -a vela-runtime -o json
# -> merge live rules (minus sample https) + sample https rules into one JSON manifest, then:
kubectl-ate --context kind-substrate --token-file /root/.ate/token \
  update egress-policy runtime-1 -a vela-runtime -f <merged-manifest.json>
```

`kubectl-ate update egress-policy` requires `metadata.uid`/`metadata.version`
preconditions (the `-o json` get output provides them). No control-plane restart
is needed for the shared path. **Rollback** removes only the sample `https`
rules (by hostname), preserving any unrelated live rules, and repoints
`runtime-1` back to its original template (`--rollback`, or the same `update`
with the live-minus-sample rules).

### Path B — dedicated (`--path dedicated`)

Append the sample rules to `control-plane-routing` `profiles.json`
(`substrate.egressRules`), point `adapterTemplates.pi-durable` at the new MCP
template (§6), and `kubectl rollout restart`
control-plane `api`/`dispatcher`/`reconciler` (profiles are loaded at startup):

```sh
kubectl --context kind-substrate -n vela-control-plane rollout restart \
  deploy/control-plane-api deploy/control-plane-dispatcher deploy/control-plane-reconciler
```

Then register a **dedicated** Agent (`POST /admin/v1/tenants/:tenantId/agents`
with `"isolationPolicy":"dedicated"`) and pass its id as `--agent-id`. The
reconciler then drifts **dedicated** Actors (only) onto the new rules. Appending
to `profiles.json` **does not drift the shared `runtime-1`** — do not claim it
does. Rollback removes the sample rules from `profiles.json` and restarts again
(`--rollback` for the dedicated path).

The `egress-rules` step implements both; pick one with `--path`. Both require
`--apply --confirm-drift` (cluster-wide / drift-inducing).

## 6. Runtime Actor template: trustBundle + `VELA_MCP_SERVERS` + approval

The runtime must (a) trust the gateway MITM CA and (b) be told about the MCP
server. `actor-template.json` already carries `NODE_EXTRA_CA_CERTS` and the
`trustBundle` data source. Add `VELA_MCP_SERVERS` as a literal env value
(ActorTemplate v1.1.0 `EnvVar` supports only literal `value`):

```json
{ "name": "VELA_MCP_SERVERS",
  "value": "[{\"name\":\"memory\",\"url\":\"https://memory-mcp.vela-runtime.svc.cluster.local/mcp\"}]" }
```

Create a new template (do **not** delete/recreate `runtime-1`; its UID is pinned
in `actor_bindings`) and re-point the Actor (suspend first). Substrate refuses to
re-point an Actor when template **volumes** differ, so the source template must
already carry the `trustBundle` data source (add it when the Actor is first
created; it cannot be added by re-pointing an existing Actor):

```sh
# use a new metadata.name (e.g. runtime-mcp), otherwise actor UID pinning fails
kubectl-ate --context kind-substrate --token-file /root/.ate/token \
  create actor-template -f <rendered-template.json>
kubectl-ate --context kind-substrate --token-file /root/.ate/token \
  suspend actor runtime-1 -a vela-runtime
kubectl-ate --context kind-substrate --token-file /root/.ate/token \
  update actor runtime-1 -a vela-runtime --template runtime-mcp
kubectl-ate --context kind-substrate --token-file /root/.ate/token \
  resume actor runtime-1 -a vela-runtime
```

The script's `runtime-template-env` step (requires `--apply --confirm-drift`)
clones the live template **by reading** `kubectl-ate get actor-template
<src> -a vela-runtime -o json` (so real image/env/digest are preserved), renames
it to `runtime-mcp` (immutable templates cannot be updated), injects/replaces
`VELA_MCP_SERVERS`, `VELA_TENANT_ID`, `VELA_AGENT_ID` (and optional
`VELA_APPROVAL_TOOLS`), strips the
server-managed fields (`.status`, `.metadata.uid`/`version`/`resourceVersion`/
`creationTimestamp`/`generation`/`managedFields`, etc.), and
`create actor-template -f` (idempotent). The source template is auto-detected
(`--src-template NAME` overrides):

- **shared**: `runtime-1`'s current template (`kubectl-ate get actor runtime-1`).
- **dedicated**: `profiles.json.adapterTemplates["pi-durable"]` (falling back to
  the legacy `substrate.actorTemplate`), because the old `runtime` default does
  not exist on the lab.

The identity comes from `--tenant` and `--agent-id` or tenant-authorized Agent
discovery. Use this template only for that lab Agent. If the target name already
exists with missing or different identity, pass a fresh `--new-template` name.

Then per `--path`:

- **shared**: detect `runtime-1`'s current template, `suspend actor runtime-1`,
  `update actor runtime-1 --template runtime-mcp`, `resume actor runtime-1`
  (never delete/recreate; the Actor UID is pinned). The baseline template name
  (preserved across re-runs; see §12) is written to `--evidence-file` as
  `original_template`.
- **dedicated**: set `profiles.json.adapterTemplates["pi-durable"] = runtime-mcp`
  and `rollout restart` control-plane `api`/`dispatcher`/`reconciler`; dedicated
  Actors provisioned afterwards use the new template. The pre-change
  `adapterTemplates["pi-durable"]` (and `actorTemplate`) values are written to
  `--evidence-file` for rollback.

**Approval-gated MCP tools**: to exercise `tool_approval` for an MCP tool, add
it to `VELA_APPROVAL_TOOLS` (comma-separated tool names) in the same template,
e.g. `VELA_APPROVAL_TOOLS=mcp_memory_forget`. The wait then surfaces as a
`pendingInputs` `tool_approval` item resolved via
`POST /v1/requests/:id/input` with `kind: approve|reject`.

## 7. Admin / tenant credentials

The script reads the control-plane admin token from `CONTROL_ADMIN_TOKEN` (env)
or `ADMIN_TOKEN_FILE`, or falls back to `control-plane-secrets.admin-token`. It
issues a **temporary tenant API key** (`POST /admin/v1/tenants/vela/api-keys`)
and revokes it on exit; the key is captured in a shell variable and never
printed. To reuse an existing key, set `TENANT_API_KEY`.

Reach the control-plane API via `--base-url` (e.g. through the console/gateway)
or let the script start a `kubectl port-forward svc/control-plane :18080`.

## 8. Fake OBO upstream

`fake-upstream` plays both roles:

- `POST /token` — upstream IdP. Accepts `client_credentials` with
  `FAKE_CLIENT_ID`/`FAKE_CLIENT_SECRET` (defaults `fake-client` /
  `fake-client-secret`) and returns a short-lived `fake-*` token
  (`FAKE_TOKEN_TTL=5` in the manifest; the restriction-matrix step waits for
  the gateway's token-exchange cache to expire before probing, so a cached
  token from the exchange step cannot mask `invalid_target`).
- `GET /v1/me` — upstream API. Reports only **evidence** (`received`,
  `fingerprint`), never the token: `received=="exchanged-fake-token"` means the
  gateway exchanged through obo-proxy; `placeholder` means it did not.
- `GET /status` — counters + last `/v1/me` evidence.

Deploy (script ConfigMap from the .py file, then the manifest):

```sh
kubectl --context kind-substrate -n vela-runtime \
  create configmap fake-upstream-script --from-file=fake-upstream.py=samples/e2e/fake-upstream/fake-upstream.py
kubectl --context kind-substrate apply -f samples/e2e/fake-upstream/deploy.yaml
```

## 9. Running the script

```sh
samples/e2e/run-lab-e2e.sh --help
samples/e2e/run-lab-e2e.sh --self-test   # offline JSON/YAML/Python validation
samples/e2e/run-lab-e2e.sh --dry-run     # plan only — never contacts/modifies the cluster
# real lab run (shared path, primary):
samples/e2e/run-lab-e2e.sh --apply --confirm-drift --path shared \
  --agent-id <uuid> --evidence-file /tmp/lab-evidence.json
```

Options: `--context`, `--steps <csv|all>`, `--skip <csv>`, `--base-url`,
`--path shared|dedicated`, `--apply`, `--confirm-drift`, `--rollback`,
`--cleanup`, `--tenant`, `--agent-id`, `--src-template`, `--new-template`,
`--sample-ca-pem`, `--evidence-file`, `--ca-poll-timeout`, `--model-provider`,
`--model-id`, `--timeout`, `--dry-run`, `--self-test`.

Cache/reload tuning env vars: `OBO_TOKEN_CACHE_WAIT` (default 7s; must exceed
the fake upstream token TTL so the gateway token-exchange cache expires before
the restriction-matrix probes), `CA_RELOAD_SETTLE_SECONDS` (default 10s; grace
for Envoy's SDS file watcher after the projected CA bundle changes), and
`CA_POLL_INTERVAL` (default 5s).

**Exit codes** (PASS=0, FAIL=1, incomplete=4, nothing-asserted=5):

| Code | Meaning |
| --- | --- |
| 0 | every selected step PASSed |
| 1 | one or more steps FAILed (a hard assertion did not hold) |
| 4 | no hard failure, but the run is incomplete: a **core acceptance** step was MANUAL/SKIP, or was explicitly skipped with `--skip`, under `--apply`; or some selected steps were SKIP/MANUAL |
| 5 | all selected steps skipped (no checks ran — e.g. a dry-run plan with no `--apply`) |

A `--apply` run that leaves any of
`memory-actor-request` / `memory-suspend` / `memory-isolation` /
`memory-fail-closed` / `obo-exchange` / `obo-restrictions` / `ca-hot-reload` /
`aggregate-context` MANUAL/SKIP **or explicitly skipped via `--skip`** exits
`4` — it must never exit 0 with these unverified. Core checks use deterministic evidence (tool history, memory-mcp
admin `usage`, fake-upstream `/status` counters, actor probe HTTP status), not
model prose. The script never deletes `runtime-1` / control-plane resources.
Use `--evidence-file` to write a JSON summary (request ids, `/status` counters,
200/503 signals) — tokens/secrets/JWTs are never written into it.

## 10. Expected evidence (acceptance criteria)

### Memory MCP ([vela-apps design §7](https://github.com/ai-hermes/vela-apps/blob/main/apps/memory-mcp/docs/reference-samples-memory-mcp.md), `docs/mcp-service-contract.md` §3.2)

| Criterion | Evidence |
| --- | --- |
| remember → recall round-trips, `untrusted` | Tool history has `mcp_memory_remember` + `mcp_memory_recall`; recall `content[0].text` is wrapped in `<memory untrusted=\"true\">…</memory>` and top-level `untrusted: true`. |
| suspend → resume recall | Second request to the same `aggregateId` after idle suspend returns the same stored text. |
| shared/dedicated isolation | Two `aggregateId`s in a `shared` Agent recall only their own; a `dedicated` Agent ignores `X-Vela-Aggregate` (binding aggregate) and a reset preserves memory. |
| cross-tenant/agent + wrong JWT rejected | A JWT with `aud=vela-obo` or a non-allowlisted atespace → HTTP 401 (service logs; not a tool success). |
| forget / admin purge / TTL | `forget` hides immediately; `POST /admin/v1/purge` empties the scope (`deleted`); expired rows invisible. |
| fail-closed | With memory-mcp scaled to 0 (or the control-plane lookup unreachable), a recall yields a tool error result and the request reaches a terminal state (no hang); `prepare-sleep` still completes. |

### OBO Proxy (`docs/reference-samples-credential-obo-proxy.md` §6)

| Criterion | Evidence |
| --- | --- |
| exchanged token only | Fake upstream `/status` shows `me_valid_token ≥ 1` and `lastMe.received = exchanged-fake-token`; no `placeholder`. |
| Actor never sees the token | grep the request tool history + answer for `fake-` tokens → absent. |
| unregistered provider | `audience=provider:other` → `400 invalid_target`; fake upstream counter does not increase. |
| agent restriction | Provider with `agents:[A]`; a different agent → `invalid_target`. |
| delete / rotate | `DELETE /admin/v1/providers/:id` and `PATCH` (secret rotation) invalidate immediately (`invalid_target` / fresh token). |
| obo-proxy down | Exchange fails closed; run reaches a terminal state; `prepare-sleep` completes. |

## 11. CA hot reload

Prereqs: `watched_directory` installed (§Prerequisites) and **one**
`atenet-egress` restart already performed. Then:

1. Add a private CA ClusterTrustBundle (label `vela.dev/egress-upstream: "true"`,
   `signerName: vela.dev/egress-upstream`) → an intercepted HTTPS request to the
   sample service returns 200.
2. Delete that CTB → the same request returns 503 (envoy re-origination CA
   verification fails), with **no** envoy restart.
3. `atenet-token-exchange-ca` is different: ext-proc reads it only at startup,
   so creating/rotating it requires a `atenet-egress` restart.

The script (`ca-hot-reload` step, requires `--apply` and `--sample-ca-pem <pem>`)
issues the CTB create/delete/re-create commands and asserts the toggle via a
real Actor `bash` probe (a `node -e` HTTPS GET to
`https://memory-mcp.vela-runtime.svc.cluster.local/healthz` printing the status
code, since the runtime image has `node` but not `curl`): `200` with the CA
present, `503` after deleting it (no envoy restart), `200` again after re-adding
it. The step waits for kubelet's projected CA bundle file inside
`atenet-egress/envoy` to actually contain/drop the sample CA (kubelet's
ClusterTrustBundle projection sync can take ~1 minute), gives Envoy's
`watched_directory` file watcher `CA_RELOAD_SETTLE_SECONDS` (default 10s), and
then restarts the upstream `memory-mcp` pods so Envoy cannot reuse a pooled
upstream TLS connection established under the previous CA state; `atenet-egress`
/ Envoy itself is never restarted. It then **polls** the probe within
`--ca-poll-timeout` (default 120s) until the expected status is observed, rather
than issuing a single immediate probe. If any step fails after the CTB is
deleted, the script re-applies the sample CA CTB before returning so memory-mcp
is never left unreachable. The assertion reads the `bash` tool output from tool
history — deterministic, not model prose. (ConfigMap `watched_directory` itself
still requires the **one time** `atenet-egress` restart to take effect;
subsequent CA add/remove hot-reloads without restart.)

## 12. Cleanup / rollback

`--cleanup` deletes only sample-scoped resources it knows about (memory-mcp /
obo-proxy / fake-upstream / samples-postgres / cp-tls-proxy workloads,
Services, ConfigMaps, sample CA CTB) and revokes the temporary tenant key. It never deletes
`runtime-1`, the control plane, or the shared `tlsPassthrough` egress rules.

`--rollback` restores the egress/template drift for the selected `--path` (it is
idempotent and only removes **sample** rules — unrelated live rules are
preserved):

```sh
# shared: remove the sample https rules from runtime-1 EgressPolicy (keeping all
#         other rules) and repoint runtime-1 back to its original template
#         (suspend -> update --template <orig> -> resume; the original template
#         is read from --evidence-file, or passed via --src-template):
samples/e2e/run-lab-e2e.sh --rollback --path shared \
  --evidence-file /tmp/lab-evidence.json

# dedicated: remove the sample https rules from profiles.json, restore
#            adapterTemplates["pi-durable"] (and actorTemplate when recorded),
#            and restart the control plane:
samples/e2e/run-lab-e2e.sh --rollback --path dedicated \
  --evidence-file /tmp/lab-evidence.json
```

Evidence is **merged** across runs (existing keys are preserved and updated
keys overwrite), and `original_template` is resolved safely across re-runs:
the script keeps a previously recorded non-MCP template, ignores values that
are MCP templates (templates carrying `VELA_MCP_SERVERS`), and otherwise falls
back to the live control-plane profile `substrate.actorTemplate` (then
`--src-template`). Thus re-running `--apply` while `runtime-1` is already on an
MCP template does not lose the baseline (`runtime-v20` in the lab). If no
baseline can be determined at all, `--rollback` skips the template restore with
a clear warning (leaving the actor as-is) but still restores the egress rules;
pass `--src-template <orig>` to restore an explicit original.

Manual equivalents:

```sh
# shared — remove only the sample https rules (by hostname), keep everything else,
# then repoint the actor back to its previous template:
kubectl-ate --context kind-substrate --token-file /root/.ate/token \
  get egress-policy runtime-1 -a vela-runtime -o json   # capture uid/version
kubectl-ate --context kind-substrate --token-file /root/.ate/token \
  update egress-policy runtime-1 -a vela-runtime -f - <<'EOF'
{"metadata":{"atespace":"vela-runtime","name":"default","uid":"<uid>","version":<version>},
 "rules":[ <all live rules except the sample memory-mcp / fake-upstream https rules> ]}
EOF

# remove sample CTBs / deployments / secrets
kubectl --context kind-substrate delete clustertrustbundle vela.dev:egress-upstream:sample-ca --ignore-not-found=true
kubectl --context kind-substrate -n vela-runtime delete deploy memory-mcp obo-proxy fake-upstream samples-postgres --ignore-not-found=true
```

## 13. Troubleshooting

- **TLS / SNI / CA**: 503 from the gateway on a private-CA upstream ⇒ the
  private CA is not in the `vela.dev/egress-upstream` bundle, or the
  `watched_directory`/`trusted_ca` SDS edit wasn't followed by the one-time
  restart (see `egress-upstream-ca/README.md` §3). Actor rejects the intercepted
  MIAM CA ⇒ the Actor template lacks the `trustBundle` data source /
  `NODE_EXTRA_CA_CERTS`.
- **Token endpoint TLS**: `invalid_target`/403 during exchange while obo-proxy
  is up ⇒ `atenet-token-exchange-ca` CTB missing/stale ⇒ create it and restart
  `atenet-egress`.
- **MCP handshake / session**: the bridge performs `initialize` →
  `notifications/initialized` with `Mcp-Session-Id` capture. A `404` session
  expiry is re-established once, never more. Startup `tools/list` failures are
  fail-start — check `VELA_MCP_SERVERS` URL (must be `https`, correct Service
  hostname), the rule hostname, and the gateway trust bundle.
- **`X-Vela-Aggregate`**: for a `shared` Actor the bridge maps conversation →
  submission aggregate; a missing/invalid header fails closed (HTTP 400). For a
  `dedicated` Actor the header is ignored. Effective only after the template
  change is picked up (suspend → update → resume).
- **fail-closed**: a hung-looking tool call is usually the egress/gateway path;
  the bridge has a bounded timeout (default 5s, max 60s) so `prepare-sleep` is
  never blocked. Check `memory_ops_total` / `obo_exchanges_total` result labels.
- **Actor UID pinning**: never delete/recreate `runtime-1`; always `update actor
  --template` while suspended, or the binding's pinned UID fails every dispatch.

## 14. Security notes

- Never log or echo tokens, secrets, JWTs or memory text; the samples log
  tenant/agent/aggregate/tool/result codes only.
- `egressRules` is an exact-hostname allowlist: no wildcards, no widened ports.
  Appending is cluster-wide; do it in a low-traffic window.
- The fake upstream's `/v1/me` never echoes the access token — only a constant
  label and a truncated fingerprint — so tool results can be asserted without
  leaking the token.
- Use the fake upstream only in the lab; it stores issued tokens in process
  memory and is not a production IdP.
