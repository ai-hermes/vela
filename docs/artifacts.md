# Presigned Artifacts (v2 batch 5.3)

Status: **implemented** in the control plane (migration `020_artifacts.sql`,
`internal/artifacts`, `internal/store/artifacts.go`, `internal/api/artifacts.go`).
This document defines tenant-facing artifact metadata, presigned upload/download
URLs, storage semantics, security properties and configuration.

Scope note: Runtime Protocol v2 §7.2 `artifacts[]` remains reference-only
transport. Per decision L, runtime `GET /submissions/:id` still does **not**
expose `artifacts`, producers do **not** declare `features.artifacts`, and the
control plane does not add a runtime GET-artifacts endpoint. Artifact metadata
returned by this API is a valid §7.2 `ArtifactRef` (`uri` required, optional
`mediaType`/`name`/`size`/`digest`, one serialized item ≤ 2 KiB) so clients can
pass it in `/input kind:"result"` artifacts or store it themselves.

## 1. API overview

All metadata and URL-intent endpoints require tenant authentication: tenant
bearer API key or `vela_tenant_session` cookie. The admin token/admin session
are rejected with `401`. Cookie-authenticated writes (`POST`, `DELETE`) require
`X-CSRF-Token`; `GET` does not. Cross-tenant artifacts behave as unknown
(`404`).

Artifacts are **tenant-scoped only** (no `agentId` binding). They are not
automatically attached to requests or dispatched to runtime.

| Method / path | Auth | Behavior |
| --- | --- | --- |
| `POST /v1/artifacts` | tenant bearer/cookie + CSRF | Create a pending artifact and presigned upload URL (`201`) |
| `GET /v1/artifacts?limit=&cursor=` | tenant bearer/cookie | List non-deleted artifacts, newest first |
| `GET /v1/artifacts/:id` | tenant bearer/cookie | Get metadata (`404` when unknown/cross-tenant/deleted) |
| `DELETE /v1/artifacts/:id` | tenant bearer/cookie + CSRF | Soft-delete metadata and remove object (`204`, idempotent) |
| `GET /v1/artifacts/:id/download-url` | tenant bearer/cookie | Issue a short-lived presigned `GET` URL for an uploaded artifact |
| `PUT /v1/artifacts/upload/:token` | HMAC token | Presigned upload (one-shot, size/digest verified) |
| `GET /v1/artifacts/download/:token` | HMAC token | Presigned download |
| `HEAD /v1/artifacts/download/:token` | HMAC token | Same headers as download, no body |

Presigned endpoints are outside the `/v1` tenant-auth group: they do not accept
or require tenant bearer/cookie credentials or CSRF, and they are not subject
to tenant rate-limit buckets. They still pass through security headers, request
ID and metrics middleware. Presigned URLs returned by intent endpoints are
**control-plane-origin-relative** paths (for example
`/v1/artifacts/upload/<token>`); clients resolve them against the control-plane
base URL. The control plane does not trust `Host`/`X-Forwarded-*` to build
absolute URLs.

### 1.1 Create upload intent

`POST /v1/artifacts` body is strict JSON (unknown fields `400`); all fields are
optional, so `{}` is valid:

```json
{ "name": "report.pdf", "mediaType": "application/pdf", "size": 182044, "digest": "sha256:..." }
```

Validation and bounds:

- `name`: optional string, non-empty, ≤ 255 runes, valid UTF-8, no control
  characters.
- `mediaType`: optional printable ASCII MIME type (`type/subtype`), non-empty,
  ≤ 255 bytes, no leading/trailing whitespace. This is **not** an allow-list.
- `size`: optional declared byte size, `1..CONTROL_ARTIFACT_MAX_BYTES`
  (default max 64 MiB).
- `digest`: optional `sha256:<64 lowercase hex>`; other algorithms or formats
  are rejected (`400 invalid digest`).
- The resulting §7.2 reference serialization must be ≤ 2 KiB.

Response `201`:

```json
{
  "artifact": {
    "id": "<uuid>",
    "tenantId": "acme",
    "name": "report.pdf",
    "mediaType": "application/pdf",
    "size": 182044,
    "digest": "sha256:...",
    "uri": "vela-artifact://artifacts/acme/<uuid>",
    "state": "pending",
    "createdAt": "...",
    "updatedAt": "...",
    "uploadExpiresAt": "..."
  },
  "upload": {
    "url": "/v1/artifacts/upload/<token>",
    "method": "PUT",
    "expiresAt": "..."
  }
}
```

The stable reference `uri` is
`vela-artifact://artifacts/<url.PathEscape(tenantId)>/<artifact-id>`. It is
opaque, tenant-scoped, contains no presigned token, secret or storage path, and
is not directly fetchable; clients exchange it via the metadata/download-url
API. `size`/`digest` hold the declared values while pending and the verified
actual values once uploaded.

### 1.2 Presigned upload

`PUT /v1/artifacts/upload/:token` with the raw object bytes. Rules:

- Token is verified first (HMAC, operation `put`, expiry). Invalid, tampered,
  wrong-operation or expired tokens return `401 {"error":"invalid or expired artifact token"}`.
- Artifact must belong to the token's tenant and be `pending`. Unknown/deleted
  → `404`; already `uploaded` → `409 artifact already uploaded`; pending past
  `uploadExpiresAt` → `410 artifact upload expired` (and state becomes
  `expired`).
- `Content-Length`/streamed body is bounded by `CONTROL_ARTIFACT_MAX_BYTES`;
  oversize → `413 {"error":"artifact exceeds maximum size"}`.
- Empty object → `400 {"error":"artifact is empty"}`.
- If `size` was declared, actual bytes must equal it; mismatch →
  `400 {"error":"artifact size does not match declared size"}`.
- SHA-256 is computed while streaming. If `digest` was declared, it must match;
  mismatch → `400 {"error":"artifact digest does not match declared digest"}`.
  If no digest was declared, the computed `sha256:<hex>` is stored and
  returned.
- Bytes stream to a same-directory temporary file with a bounded reader; on
  success the file is fsynced, chmod `0640`, and atomically renamed into place
  in the same transaction that transitions the DB row `pending -> uploaded`.
  Any validation/IO/cancel failure removes the temporary file.
- One-shot: only one concurrent upload can transition the artifact; the winner
  returns `200 {"artifact":{...}}`, other concurrent/replayed attempts return
  `409` (or `401` if the token itself expired).
- A retry after a failed/mismatched upload is allowed while the artifact is
  still `pending` and the upload URL has not expired.

### 1.3 Presigned download

`GET /v1/artifacts/:id/download-url` (tenant auth) returns `200`:

```json
{
  "artifact": { "id": "...", "state": "uploaded", "...": "..." },
  "download": {
    "url": "/v1/artifacts/download/<token>",
    "method": "GET",
    "expiresAt": "..."
  }
}
```

- Pending artifact → `409 {"error":"artifact is not uploaded"}`; expired →
  `410 {"error":"artifact has expired"}`; unknown/cross-tenant/deleted → `404`.
- `GET`/`HEAD /v1/artifacts/download/:token` verifies signature, operation
  `get`, expiry, tenant/artifact match and `uploaded` state. Invalid/expired
  token → `401`; missing/deleted → `404`; not uploaded → `409`/`410`.
- Streaming response headers: `Content-Type` (artifact media type or
  `application/octet-stream`), `Content-Length`, safe
  `Content-Disposition: attachment; filename="..."; filename*=UTF-8''...`,
  `Cache-Control: private, no-store`. No path or storage locator is exposed.
- Range requests are **not** supported: the full object is returned with `200`
  and `Range` is ignored. `HEAD` returns the same headers without a body.
- Anyone holding a valid presigned URL can use it until expiry (standard
  capability semantics). Tokens are scoped to one tenant, artifact and
  operation; a token cannot be reused for another artifact, operation or tenant.
  The URL itself is never written to audit logs or metrics.

### 1.4 Metadata, list, delete

- `GET /v1/artifacts/:id` returns `{"artifact": Artifact}` for `pending`,
  `uploaded` or `expired`; deleted and cross-tenant are `404`.
- `GET /v1/artifacts` uses the shared keyset pagination convention:
  `limit=1..100` (default 20), opaque `cursor`, response
  `{"items":[Artifact],"nextCursor":string|null}`; newest first; deleted
  artifacts excluded. Invalid query → `400 {"error":"invalid query"}`.
- `DELETE /v1/artifacts/:id` marks the row `deleted`, sets `deletedAt`, and
  removes the stored object best-effort. It is idempotent (`204` if already
  deleted); unknown/cross-tenant is `404`. Deleted metadata rows are retained
  for auditability and excluded from reads/lists; an optional future GC may
  purge them.

State machine:

```text
pending ──upload success──▶ uploaded ──delete──▶ deleted
   │                            │
   ├── upload deadline passes ──┤
   ▼                            │
expired ─────────delete────────▶ deleted
```

`ExpirePendingArtifacts` lazily transitions `pending` rows whose
`upload_expires_at <= clock_timestamp()` to `expired` on metadata/download
reads and on upload expiry checks. There is no background retention worker in
this batch; objects for deleted artifacts are removed synchronously (errors are
logged safely and do not leak paths). Object retention/GC beyond that is
future work.

## 2. Token scheme and signing key

Presigned tokens are URL-safe capabilities:

```text
base64url(JSON payload) + "." + base64url(HMAC-SHA256(key_version, "vela-artifact-v1." + encodedPayload))
```

Payload fields: `v` (key version), `op` (`put`|`get`), `t` (tenant id), `a`
(artifact UUID), `e` (expiry Unix seconds). Expiry is rounded to whole seconds;
verification uses constant-time MAC comparison and checks operation, tenant,
artifact UUID, key version and expiry. Tokens contain no secret material. Token
length is bounded (≤ 4096 bytes).

Configuration:

| Env | Default | Meaning |
| --- | --- | --- |
| `CONTROL_ARTIFACT_SIGNING_KEY` | unset | Optional 32-byte HMAC key encoded as base64 (standard/raw/URL) or 64 hex chars. When absent the API starts normally but all `/v1/artifacts*` endpoints fail closed with `503`. Malformed configured key fails startup. |
| `CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS` | unset | Optional previous 32-byte key used only for verifying tokens signed before rotation. Requires current key and current version ≥ 2; assigned version `current-1`. |
| `CONTROL_ARTIFACT_SIGNING_KEY_VERSION` | `1` (or `2` when previous key is set) | Positive key version stamped into newly signed tokens. |
| `CONTROL_ARTIFACT_MAX_BYTES` | `67108864` (64 MiB) | Maximum object/declared size; positive integer. Oversize uploads return `413`. |
| `CONTROL_ARTIFACT_URL_TTL` | `15m` | Upload/download presigned URL lifetime; positive duration. |
| `CONTROL_ARTIFACT_DIR` | `/var/lib/vela/artifacts` | Filesystem blob-store root (only when signing key is configured). |

The signing key is independent from `CONTROL_ADMIN_TOKEN`,
`CONTROL_POLICY_SECRET_KEY` and tenant API keys. Keys are shared configuration,
so every API replica can verify tokens issued by another replica (no
per-process secret). Key material is never logged or returned.

## 3. Storage abstraction and security

Metadata lives in PostgreSQL (`vela.artifacts`, migration 020): tenant FK,
unique `(tenant_id, id)`, unique `uri`/`storage_key`, state/expiry indexes,
declared/actual `size` and `digest`, `created_by` (safe key/session principal
id), timestamps. `storage_key` is an opaque internal locator (SHA-256 of tenant
id + `/` + artifact UUID), never a local path.

Object bytes go through `internal/artifacts.BlobStore`:

- `Stage(ctx, key, reader, maxBytes)` — bounded streaming write to temporary
  storage, computes SHA-256, rejects empty/oversize, cleans up on failure.
- `Commit()` / `Abort()` — atomic finalize or discard.
- `Open(ctx, key)` / `Delete(ctx, key)` — read/delete by opaque key.

Current implementations: `FileStore` (filesystem, `CONTROL_ARTIFACT_DIR`) and
`MemoryBlobStore` (tests). The interface is deliberately S3-compatible for a
future backend; this batch performs no outbound fetch/upload, no proxy
inheritance and no SSRF surface.

`FileStore` security properties:

- Keys are validated segment-by-segment (no absolute paths, backslashes, NUL,
  `.`/`..`, hidden segments) and resolved paths are checked with
  `filepath.Rel` containment under the configured root.
- Symlinked parent/final paths are rejected; `Open` requires a regular file.
- Writes go to a same-directory `.tmp-*` file (`0600`), are fsynced, chmod
  `0640`, and atomically renamed; aborted/failed writes remove the temp file.
- All storage errors returned to the API/audit are generic; local filesystem
  paths are never included in responses, audit logs or metrics.

## 4. Audit and metrics

Audit events (structured slog, `audit=true`; safe identifiers only, never
tokens/URLs/storage keys/object bytes/names):

- `artifact.create` (`tenant_id`, `artifact_id`, `state`, `media_type`, `size`,
  `digest`, result)
- `artifact.upload` (`tenant_id`, `artifact_id`, `state`, `size`, `digest`,
  result/error code)
- `artifact.download_url` (`tenant_id`, `artifact_id`, `state`)
- `artifact.download` (`tenant_id`, `artifact_id`, `size`)
- `artifact.delete` (`tenant_id`, `artifact_id`, `state`, `changed`)

Metrics: `vela_artifact_operations_total{operation,result}` with low-cardinality
labels (`operation` ∈ `create|get|list|upload|download_url|download|delete`,
`result` ∈ `success|error|denied|expired|conflict`). No tenant/artifact ids or
tokens appear in labels.

## 5. Errors and limits summary

- `400`: invalid JSON/metadata/query, empty object, size/digest mismatch.
- `401`: missing/invalid tenant credentials; invalid/tampered/expired presigned
  token; admin credentials on tenant endpoints.
- `403`: missing/wrong CSRF token on cookie-authenticated writes.
- `404`: unknown, cross-tenant or deleted artifact.
- `409`: upload replay/already uploaded; download intent for pending artifact;
  presigned download of non-uploaded artifact.
- `410`: upload/download after artifact/token expiry (`artifact upload expired` /
  `artifact has expired`).
- `413`: object exceeds `CONTROL_ARTIFACT_MAX_BYTES`.
- `503`: signing key/storage not configured or unavailable (API still starts
  when signing key is absent; all artifact endpoints fail closed).
- `429`: tenant rate limit on authenticated `/v1/artifacts` endpoints (when
  enabled); presigned endpoints are not in the tenant bucket.

## 6. Compatibility

- Additive only: no existing `/v1`, `/admin/v1`, `/auth`, runtime wire or v1/v2
  semantics change. Runtime Protocol decision L is unchanged: no runtime GET
  artifacts exposure and no `features.artifacts` declaration.
- Returned `artifact` metadata is valid as a §7.2 `ArtifactRef` reference
  (`uri` + optional `mediaType`/`name`/`size`/`digest`), but clients may pass
  it as they see fit; the control plane does not persist it onto requests.
