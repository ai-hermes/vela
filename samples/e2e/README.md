# 5.4e — Lab e2e runbook for the reference samples

This directory automates and documents the lab end-to-end run for the two batch
5.4 reference samples:

- **Memory MCP** (`samples/memory-mcp` — design `docs/reference-samples-memory-mcp.md`)
- **Credential/OBO Proxy** (`samples/obo-proxy` — design `docs/reference-samples-credential-obo-proxy.md`)

It does **not** reimplement the normative design docs; it only packages the lab
procedure, the `egressRules` fragments, a fake upstream fixture and a `--dry-run`
-safe script. The normative sources of truth are `docs/reference-samples.md`
(§3–§6), `docs/reference-samples-memory-mcp.md` §7 and
`docs/reference-samples-credential-obo-proxy.md` §6.

## Files

| Path | Purpose |
| --- | --- |
| `egress-rules.json` | Two `https` egress-rule fragments (memory MCP `actorJwt` + OBO upstream `tokenExchange`) to **append** to the control-plane profile `egressRules` (never replace existing rules). |
| `run-lab-e2e.sh` | Idempotent, `--dry-run`-safe lab runner with per-step PASS/FAIL/SKIP/MANUAL summary. |
| `fake-upstream/fake-upstream.py` | Stdlib-only fake OAuth IdP (`POST /token`) + upstream API (`GET /v1/me`) used to verify OBO token exchange. |
| `fake-upstream/deploy.yaml` | Deployment + Service for the fake upstream (TLS on 443 → container 8443). |

## Prerequisites

Follow `runtime/deploy/substrate/README.md` and
`control-plane/deploy/kubernetes/README.md` first. In particular, the lab
(`vela-01`, context `kind-substrate`) must have:

- Substrate v1.1.0 with `runtime-1` `ACTOR_STATE_RUNNING` and a running control
  plane (schema **v21**, `control-plane-api` ready).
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

Each sample has its own `Dockerfile`; build and mirror into
`localhost:5001` (or override `MEMORY_IMAGE` / `OBO_IMAGE` / `UPSTREAM_IMAGE`).

```sh
docker build -t memory-mcp:lab samples/memory-mcp
docker build -t obo-proxy:lab samples/obo-proxy
# tag + push into localhost:5001, or mirror from ghcr with skopeo:
skopeo copy --override-os linux --override-arch amd64 --dest-tls-verify=false \
  docker://ghcr.io/ai-hermes/vela-samples/memory-mcp:0.1.0 \
  docker://localhost:5001/vela-samples/memory-mcp:0.1.0
skopeo copy --override-os linux --override-arch amd64 --dest-tls-verify=false \
  docker://ghcr.io/ai-hermes/vela/obo-proxy:latest \
  docker://localhost:5001/vela/obo-proxy:latest
skopeo copy --override-os linux --override-arch amd64 --dest-tls-verify=false \
  docker://docker.io/python:3.12-alpine \
  docker://localhost:5001/vendor/python:3.12-alpine
skopeo copy --override-os linux --override-arch amd64 --dest-tls-verify=false \
  docker://docker.io/postgres:18-alpine \
  docker://localhost:5001/vendor/postgres:18-alpine
```

Set `MEMORY_IMAGE`, `OBO_IMAGE`, `UPSTREAM_IMAGE`, `PG_IMAGE` to the local refs
before running the script (the sample manifests default to `ghcr.io` /
`localhost:5001/vendor/...`; override via env or patch the manifests).

## 2. Certificates, CAs and ClusterTrustBundles

The samples serve TLS with **private CAs** so the Q22-4 gateway behavior is
observable end-to-end.

1. Create one private CA and issue serving certs whose SANs match the Service
   DNS names. Example for the three services (all in `vela-runtime`):

   ```sh
   openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
     -keyout sample-ca.key -out sample-ca.pem -days 365 \
     -subj "/CN=vela-e2e-sample-ca"
   # For each SAN list (memory-mcp / obo-proxy / fake-upstream .vela-runtime.svc.cluster.local)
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

3. Create the Kubernetes TLS Secrets from the generated certs (never commit):

   ```sh
   kubectl --context kind-substrate -n vela-runtime create secret tls memory-mcp-tls \
     --cert=tls.crt --key=tls.key
   kubectl --context kind-substrate -n vela-runtime create secret tls obo-proxy-tls \
     --cert=tls.crt --key=tls.key
   kubectl --context kind-substrate -n vela-runtime create secret tls fake-upstream-tls \
     --cert=tls.crt --key=tls.key
   ```

## 3. Samples Postgres

The two samples own separate schemas (`memory_mcp`, `obo`) and can share one
Postgres instance. In the lab, deploy a small `postgres:18-alpine` Deployment in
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
internal URL) — see `samples/memory-mcp/deploy/kubernetes.yaml` for the
ConfigMap that references it.

## 5. control-plane routing profile (`egressRules`) — append, never replace

`egressRules` lives in the `control-plane-routing` ConfigMap
`profiles.json` (profile `substrate`) and is **cluster/profile-wide**: appending
a rule makes every active Actor drift once (`suspend → update egress policy →
resume`). Do this in a low-traffic window and do **not** touch the existing
`tlsPassthrough` rules (Postgres 5432 + AgentGateway 443).

The script performs the append idempotently (dedup + JSON validation) and only
with `--apply --confirm-drift`:

```sh
samples/e2e/run-lab-e2e.sh --apply --confirm-drift --steps egress-rules-append
```

The fragments in `egress-rules.json` are:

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
> and fixed by the rule: the model cannot choose either. Register the matching
> provider in obo-proxy (id `docs`) before exercising the exchange.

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
in `actor_bindings`) and re-point the Actor (suspend first):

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

The script's `runtime-template-env` step renders this template (name
`runtime-mcp`) and, with `--confirm-drift`, installs and re-points it.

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
  `fake-client-secret`) and returns a short-lived `fake-*` token.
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
# plan only — never contacts/modifies the cluster:
samples/e2e/run-lab-e2e.sh --dry-run
# deploy the samples (idempotent) and run the automatable checks:
samples/e2e/run-lab-e2e.sh --apply --confirm-drift --agent-id <uuid>
```

Options: `--context`, `--steps <csv|all>`, `--skip`, `--base-url`, `--apply`,
`--confirm-drift`, `--cleanup`, `--tenant`, `--agent-id`, `--model-provider`,
`--model-id`, `--timeout`, `--dry-run`. Every step reports PASS / FAIL / SKIP /
MANUAL. The script never deletes `runtime-1` / control-plane resources; model
and Actor-dependent assertions are marked MANUAL with the exact commands rather
than faked as PASS.

## 10. Expected evidence (acceptance criteria)

### Memory MCP (`docs/reference-samples-memory-mcp.md` §7)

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

The script (`ca-hot-reload` step) issues the CTB create/delete commands with
`--apply`; the 200-vs-503 observation is verified via a gateway-intercepted
request (the memory MCP recall path, or a real Actor bash/fetch to the HTTPS
upstream) and is marked MANUAL when no model is configured.

## 12. Cleanup / rollback

`--cleanup` deletes only sample-scoped resources it knows about (memory-mcp /
obo-proxy / fake-upstream workloads, Services, ConfigMaps, sample CA CTB) and
revokes the temporary tenant key. It never deletes `runtime-1`, the control
plane, or the shared `tlsPassthrough` egress rules.

Manual rollback of shared changes:

```sh
# 1. remove appended sample egress rules from control-plane-routing profiles.json
#    (edit the ConfigMap's profiles.json back to the two tlsPassthrough rules)
kubectl --context kind-substrate -n vela-control-plane edit cm control-plane-routing

# 2. re-point the Actor template if you changed it
kubectl-ate --context kind-substrate --token-file /root/.ate/token \
  update actor runtime-1 -a vela-runtime --template <previous-template>

# 3. remove sample CTBs / deployments / secrets
kubectl --context kind-substrate delete clustertrustbundle vela.dev:egress-upstream:sample-ca --ignore-not-found=true
kubectl --context kind-substrate -n vela-runtime delete deploy memory-mcp obo-proxy fake-upstream --ignore-not-found=true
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