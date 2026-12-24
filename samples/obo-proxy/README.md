# obo-proxy — Credential / OBO Proxy reference sample

Reference sample for Vela integration: an **RFC 8693 token exchange endpoint**
that turns gateway-injected **Actor JWTs** into short-lived **upstream access
tokens**, so an Agent can call SaaS / internal APIs without ever seeing the
upstream credentials. It is a standalone, copyable Go service — no core
platform edits.

```
Actor (placeholder Authorization) ─▶ egress gateway (https intercept api.example.com) ─▶ upstream API
                                         │ RFC 8693: subject_token = Actor JWT (aud=vela-obo)
                                         ▼
                                    obo-proxy ──client credentials──▶ upstream IdP
                                         ├──admin lookup──▶ control plane GET /admin/v1/actor-bindings/lookup
                                         └──▶ Postgres (encrypted client secrets) + key ring
```

- The Actor sends `Authorization: Bearer vela-placeholder`; the gateway replaces
  it with an Actor JWT (ES256) as the RFC 8693 `subject_token`, submits it here,
  and writes the returned `access_token` into the forwarded request.
- Upstream credentials live **only** in obo-proxy; access tokens flow only
  between obo-proxy and the gateway. The Actor never sees either (see
  `docs/reference-samples-credential-obo-proxy.md`).

Not covered: end-user on-behalf-of authorization, path-level access control,
Vault/KMS backends (see design §7).

## Layout

| Path | Purpose |
| --- | --- |
| `cmd/obo-proxy/` | entrypoint + wiring |
| `internal/security/` | Actor JWT verification (ES256 only), SSRF-safe client, trusted CA client, AES-256-GCM key ring |
| `internal/lookup/` | control-plane `actor-bindings/lookup` client + cache |
| `internal/exchange/` | RFC 8693 orchestration, upstream client-credentials fetcher, versioned token cache |
| `internal/store/` | provider registry + audit (in-memory and Postgres `obo` schema) |
| `internal/httpserver/` | `/token`, health, admin API, `/metrics` |
| `internal/metrics/` | Prometheus `obo_exchanges_total{provider,result}` |
| `internal/ratelimit/` | per-(tenant, provider) token bucket |
| `internal/config/` | env parsing + validation |
| `deploy/kubernetes/` | deployment / service / TLS + CA + secret examples |
| `examples/env.example` | local env template |
| `Dockerfile` | multi-stage Go build, distroless non-root runtime |

## Build & test

```sh
cd samples/obo-proxy
go build ./...
go vet ./...
go test -race -count=1 ./...   # includes in-memory store + fake issuer/fetcher tests

# Postgres store test (optional locally, run in CI; skipped unless URL is set):
OBO_TEST_POSTGRES_URL=postgres://...:5432/obo go test -race ./internal/store/ -run TestPostgresStore -v
```

No real network is used in the default test suite: the issuer, upstream IdP and
control plane are all fakes (`httptest`).

### Container image

```sh
# Build (context is samples/obo-proxy)
docker build -t ghcr.io/ai-hermes/vela-samples/obo-proxy:0.1.0 samples/obo-proxy

# Push after logging in to GHCR
docker push ghcr.io/ai-hermes/vela-samples/obo-proxy:0.1.0
```

The deployment manifest references `ghcr.io/ai-hermes/vela-samples/obo-proxy:0.1.0`
(same `vela-samples` account/tag convention as `memory-mcp`); tag/push accordingly
or change the image reference to your registry (for the lab, mirror into
`localhost:5001` via skopeo — see `samples/e2e/README.md` §1). The runtime
image runs as UID/GID `65532` with a read-only root filesystem.

## Run locally

```sh
export OBO_ISSUER=https://idp.ate-system.svc
export OBO_CONTROL_PLANE_URL=https://control-plane.…  # or http://127.0.0.1:8080 for local control plane
export OBO_CONTROL_PLANE_TOKEN="<control-plane admin token, >=32 chars>"
export OBO_ADMIN_TOKEN="<sample admin credential, >=32 chars>"
export OBO_SECRET_KEY="<base64/hex 32-byte key>"
# Local single-process only (omit OBO_DATABASE_URL and explicitly opt in):
export OBO_ALLOW_MEMORY_STORE=true
go run ./cmd/obo-proxy
```

For local HTTPS serving set `OBO_TLS_CERT_FILE` and `OBO_TLS_KEY_FILE` (both or
neither). Without them the sample listens on plain HTTP, which is only for
local development; the Kubernetes deployment serves TLS on port 443.

## Configuration

All configuration is via environment variables. Secrets are never logged.

| Variable | Required | Default | Notes |
| --- | --- | --- | --- |
| `OBO_HTTP_ADDR` | no | `:8080` | listen address (`:8443` in the manifest) |
| `OBO_TLS_CERT_FILE` | no | — | serving certificate PEM; must be set with `OBO_TLS_KEY_FILE` |
| `OBO_TLS_KEY_FILE` | no | — | serving private key PEM; startup fails on half/invalid pair |
| `OBO_ISSUER` | **yes** | — | OIDC issuer (`iss` + discovery), https |
| `OBO_ISSUER_CA_FILE` | no | system roots | extra PEM CA bundle for issuer discovery/JWKS |
| `OBO_EXPECTED_AUDIENCE` | no | `vela-obo` | required `aud` on the Actor JWT |
| `OBO_ATESPACE_ALLOWLIST` | no | `vela-runtime` | comma-separated accepted atespaces |
| `OBO_CONTROL_PLANE_URL` | **yes** | — | https (or http for loopback only) |
| `OBO_CONTROL_PLANE_CA_FILE` | no | system roots | extra PEM CA bundle for control-plane lookup |
| `OBO_CONTROL_PLANE_TOKEN` | **yes** | — | admin bearer, ≥32 chars |
| `OBO_ADMIN_TOKEN` | **yes** | — | this sample's own admin credential, ≥32 chars |
| `OBO_SECRET_KEY` | DB mode | — | 32-byte key: base64 (std/raw/url) or 64-char hex; required with `OBO_DATABASE_URL` |
| `OBO_SECRET_KEY_VERSION` | no | `1` | current key version; `2` when previous set |
| `OBO_SECRET_KEY_PREVIOUS` | no | — | previous key (version `-1`), for rotation |
| `OBO_SSRF_ALLOWLIST` | no | — | comma-separated `host`/`host:port` allowed to resolve to private IPs |
| `OBO_UPSTREAM_TIMEOUT` | no | `5s` | upstream IdP timeout, clamped `1s..60s` |
| `OBO_LOOKUP_CACHE_TTL` | no | `60s` | control-plane binding cache, clamped `<=60s` |
| `OBO_TOKEN_SAFETY_MARGIN` | no | `30s` | cache expiry earlier than upstream TTL |
| `OBO_RATE_LIMIT_PER_SECOND` | no | `10` | per-(tenant, provider) sustained rate |
| `OBO_RATE_LIMIT_BURST` | no | `10` | bucket burst |
| `OBO_DATABASE_URL` | **yes**¹ | — | Postgres URL; required unless `OBO_ALLOW_MEMORY_STORE=true` |
| `OBO_AUTO_MIGRATE` | no | `true` | apply the `obo` schema on startup |
| `OBO_ALLOW_MEMORY_STORE` | no | `false` | explicit local-only opt-in for the in-memory store |

¹ Without `OBO_DATABASE_URL`, startup is rejected unless
`OBO_ALLOW_MEMORY_STORE=true`. Memory mode is strictly for local
single-process runs/tests: multiple replicas would have divergent provider
registries and immediate admin invalidation would only hit one pod. In DB mode
`OBO_SECRET_KEY` is required at startup; without a key ring (memory mode),
admin provider creation fails closed with `503 secret encryption unavailable`.

### Key rotation

Secrets are encrypted with the **current** key and AES-GCM AAD bound to
`(tenant, provider id)`; decryption selects the key by the
`secret_key_version` recorded on each row. To rotate:

1. generate a new key, set `OBO_SECRET_KEY=<new>`,
   `OBO_SECRET_KEY_PREVIOUS=<old>`, `OBO_SECRET_KEY_VERSION=2`;
2. restart (rolling) — old ciphertexts still decrypt with the previous key;
3. re-run admin `PATCH /admin/v1/providers/:id` with `clientSecret` on each
   provider to re-seal under the new key (or leave until next natural rotation).

## Endpoints

### Exchange

`POST /token` — RFC 8693, `Content-Type: application/x-www-form-urlencoded`.

Request parameters: `grant_type=urn:ietf:params:oauth:grant-type:token-exchange`,
`subject_token_type=urn:ietf:params:oauth:token-type:jwt`, `subject_token`,
`audience=provider:<id>`, optional `requested_token_type`.

| Outcome | Status | RFC 8693 `error` |
| --- | --- | --- |
| success | `200` | `{access_token, issued_token_type, token_type:"Bearer", expires_in}` |
| bad grant / token type / missing audience / invalid `subject_token` JWT | `400` | `invalid_request` (+ `error_description`) |
| unknown provider / cross-tenant / agent not allowed / bad audience | `400` | `invalid_target` |
| actor binding not found | `401` | `invalid_token` |
| rate limit | `429` | `temporarily_unavailable` |
| upstream IdP failure | `502` | `temporarily_unavailable` |
| storage / control-plane / key / issuer/JWKS unavailable | `503` | `temporarily_unavailable` |

`issued_token_type` is always
`urn:ietf:params:oauth:token-type:access_token`; `requested_token_type`, when
present, must match (otherwise `invalid_target`). Actor JWTs are accepted with
**ES256 only** (RS256/HMAC rejected).

### Health / metrics

- `GET /healthz` — liveness, always `200`.
- `GET /readyz` — readiness (pings Postgres when configured).
- `GET /metrics` — Prometheus: `obo_exchanges_total{provider,result}`. For
  unknown/unregistered providers the `provider` label (and audit provider) is
  the bounded value `unknown`; only registered provider ids are used.

### Admin (`Authorization: Bearer $OBO_ADMIN_TOKEN`)

| Endpoint | Behaviour |
| --- | --- |
| `POST /admin/v1/providers` | body `{id, tenant, tokenEndpoint, clientId, clientSecret, scopes[], agents[]?}`; strict JSON (unknown fields rejected); secret encrypted with provider-bound AAD; response returns `hasSecret` only → `201` |
| `PATCH /admin/v1/providers/:id` | body `{clientSecret?, scopes?, agents?}`; rotates secret / adjusts scopes / agents; invalidates the token cache → `200` |
| `DELETE /admin/v1/providers/:id` | removes provider and clears cache → `204` |
| `GET /admin/v1/providers?tenant=` | list (secret-free, `hasSecret` only) |
| `GET /admin/v1/providers/:id` | detail (secret-free) |
| `GET /admin/v1/audit?tenant=` | per-provider exchange count/results summary (no tokens/secrets/text) |

Example:

```sh
curl -sS -X POST https://obo-proxy.example/admin/v1/providers \
  -H "Authorization: Bearer $OBO_ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{
    "id": "docs", "tenant": "t-123",
    "tokenEndpoint": "https://oauth.example.com/token",
    "clientId": "…", "clientSecret": "…",
    "scopes": ["read:docs"], "agents": []
  }'
```

`id`/`tenant` must match `^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`; `tokenEndpoint`
must be `https`. `tenant` existence is enforced implicitly: a provider for a
tenant with no binding is simply never reachable via the exchange path.

## Security model

1. **Credentials never leave the proxy.** Client secrets are AES-256-GCM sealed
   with the key ring and AAD bound to `(tenant, provider id)`, so ciphertext
   copied between provider rows fails to decrypt; access tokens live only in
   memory and the gateway request header. Responses (including audit) never
   contain secrets/tokens/raw headers.
2. **Identity is never mod input.** `tenant`/`agent` come exclusively from the
   verified Actor JWT (`iss`/`exp`/`nbf`/`aud=vela-obo`/`sub`/`actor.ate.dev`,
   ES256 only) plus the control-plane admin lookup, cached ≤60s and fail-closed
   (invalid JWT ⇒ `400 invalid_request`; no binding ⇒ `401`; issuer/JWKS or
   control-plane down ⇒ `503`, never a success).
3. **SSRF-safe upstream client.** `tokenEndpoint` must be https; the dialer
   validates the resolved IP (blocking loopback/private/link-local/metadata/
   CGNAT/NAT64/6to4 unless the exact host/host:port is allowlisted), never reads
   proxy env, never follows redirects, and bounds timeouts/body size
   (`security/ssrf.go`, mirrors the control-plane `netguard` rules).
4. **Confused-deputy resistance.** The provider is fixed by the egress rule
   `audiences` (`provider:<id>`), and the model cannot choose it; `agents`
   narrows within a tenant.
5. **Bounded I/O.** Token requests ≤64 KiB, admin bodies ≤1 MiB, upstream
   responses ≤64 KiB, all timeouts bounded. JWKS unknown-kid refreshes are
   throttled/singleflight with failure backoff while old keys stay usable.
6. **Cache correctness.** Token cache entries are keyed by
   `(tenant, provider id, provider version, scopes)` where the version
   fingerprints persisted provider state (timestamps, secret ciphertext,
   endpoint/client/scopes/agents). PATCH/DELETE changes the version or removes
   the provider, so every replica stops serving stale tokens even with a
   per-process cache; in-flight fetches re-validate provider state/generation
   before caching and discard stale results.
7. **Observability.** Structured audit per exchange (tenant/agent/provider/result,
   no material), Prometheus counter, safe access logs (method/path/status only).

## Kubernetes

```sh
kubectl create configmap obo-proxy-ca --from-file=issuer-ca.crt=... --from-file=control-plane-ca.crt=...
kubectl create secret tls obo-proxy-tls --cert=tls.crt --key=tls.key
kubectl create secret generic obo-proxy-secrets --from-literal=...   # see secret.example.yaml
kubectl apply -f deploy/kubernetes/configmap.example.yaml
kubectl apply -f deploy/kubernetes/deployment.yaml
kubectl apply -f deploy/kubernetes/service.yaml
```

See `deploy/kubernetes/README.md` for private-CA serving certificate issuance
and the Substrate trust-bundle note (the egress gateway must trust this
service's serving certificate via ClusterTrustBundle
`atenet-token-exchange-ca`, see `docs/reference-samples.md` §6 / Q22-4; restart
`atenet-egress` after creating/rotating it).

For the full lab end-to-end run (fake upstream, `egressRules` fragments, and a
`--dry-run`-safe script), see `samples/e2e/README.md` and
`samples/e2e/run-lab-e2e.sh`.

## Limitations / non-goals

- In-memory store is only for local single-process runs/tests (explicit
  `OBO_ALLOW_MEMORY_STORE=true`); production/multi-replica deployments require
  Postgres.
- Token cache is per-process memory (no shared/Redis cache); correctness across
  replicas relies on the versioned cache key and per-request provider lookup.
- OIDC discovery/JWKS and control-plane lookup use the operator-trusted client
  (internal hosts by design) with optional custom CA files; only the upstream
  IdP `tokenEndpoint` is subject to the SSRF IP guard. Upstream IdP TLS uses
  system roots.
- No Vault/KMS backend, no terminal-user OBO, no path-level access control.
- `issued_token_type` is fixed to the access-token URN; JWT-typed upstream
  tokens are out of scope.
