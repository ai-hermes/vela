# Presigned Artifacts (v2 batch 5.3)

Status: **implemented** in the control plane (migration `020_artifacts.sql`,
`internal/artifacts`, `internal/store/artifacts.go`, `internal/api/artifacts.go`).
This document defines tenant-facing artifact metadata, presigned upload/download
URLs, storage semantics, security properties and configuration.

Scope note: Runtime Protocol v2 §7.2 `artifacts[]` remains reference-only
transport. Presigned artifact endpoints **are now available** in the control
plane, but per decision L runtime `GET /submissions/:id` still does **not**
expose `artifacts`, producers do **not** declare `features.artifacts`, and the
control plane does not add a runtime GET-artifacts endpoint. API responses
return metadata (`artifact`) and a separate `ref` object containing **only** the
§7.2 `ArtifactRef` fields (`uri` required, optional `mediaType`/`name`/`size`/
`digest`, one serialized item ≤ 2 KiB). Clients pass `ref` (not the full
`artifact` object) into `/input kind:"result"` `artifacts[]` or
`call_agent` `arguments.artifacts`. A pending artifact's `ref`/URI is **not
usable** in `/input` until the upload completes and `artifact.state ==
"uploaded"`; the download URL endpoint and presigned download also reject
pending artifacts.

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
| `POST /v1/artifacts` | tenant bearer/cookie + CSRF | Create a pending artifact, return metadata + `ref` + presigned upload URL (`201`) |
| `GET /v1/artifacts?limit=&cursor=` | tenant bearer/cookie | List non-deleted artifacts (each item `{artifact, ref}`), newest first |
| `GET /v1/artifacts/:id` | tenant bearer/cookie | Return `{artifact, ref}` (`404` when unknown/cross-tenant/deleting/deleted) |
| `DELETE /v1/artifacts/:id` | tenant bearer/cookie + CSRF | Mark `deleting`, remove object, finalize `deleted` (`204`, idempotent) |
| `GET /v1/artifacts/:id/download-url` | tenant bearer/cookie | Issue a short-lived presigned `GET` URL for an uploaded artifact |
| `PUT /v1/artifacts/upload/:token` | HMAC token | Presigned upload (one-shot, size/digest verified), returns `{artifact, ref}` |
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
- The resulting §7.2 `ref` is validated (field bounds and serialized size
  ≤ 2 KiB) before persistence.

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
  "ref": {
    "uri": "vela-artifact://artifacts/acme/<uuid>",
    "mediaType": "application/pdf",
    "name": "report.pdf",
    "size": 182044,
    "digest": "sha256:..."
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

Only `ref` should be forwarded into Runtime Protocol v2 `artifacts[]`
(`/input kind:"result"` or `call_agent` arguments). Passing the full `artifact`
metadata object there is rejected by runtime strict validation because it has
extra fields (`id`, `tenantId`, `state`, timestamps). While `state` is
`pending` the URI is merely reserved and **must not** be used in `/input`;
wait until upload succeeds and `state` is `uploaded`.

### 1.2 Presigned upload

`PUT /v1/artifacts/upload/:token` with the raw object bytes. Rules:

- Token is verified first (HMAC, operation `put`, expiry, key version). Invalid,
  tampered, wrong-operation or expired tokens return `401 {"error":"invalid or expired artifact token"}`.
  A token referencing a signing key version this replica does not hold (for
  example a skipped version after rotation) returns `401` with a clear
  `artifact token signing key version is unavailable` error and an audit event
  carrying `error:"key_version_unavailable"` and `key_version:<n>`.
- Artifact must belong to the token's tenant and be `pending`. Unknown/deleted/
  deleting → `404`; already `uploaded` → `409 artifact already uploaded`;
  pending past `uploadExpiresAt` → `410 artifact upload expired` (and that
  specific row becomes `expired`).
- `Content-Length`/streamed body is bounded by `CONTROL_ARTIFACT_MAX_BYTES`;
  oversize → `413 {"error":"artifact exceeds maximum size"}`.
- Empty object → `400 {"error":"artifact is empty"}`.
- If `size` was declared, actual bytes must equal it; mismatch →
  `400 {"error":"artifact size does not match declared size"}`.
- SHA-256 is computed while streaming. If `digest` was declared, it must match;
  mismatch → `400 {"error":"artifact digest does not match declared digest"}`.
  If no digest was declared, the computed `sha256:<hex>` is stored and
  returned.
- Bytes stream to a same-directory temporary `.tmp-*` file with a bounded
  reader; on success the file is fsynced, chmod `0640`, and atomically renamed
  into place in the same transaction that transitions the DB row
  `pending -> uploaded`. Any validation/IO/cancel failure removes the temporary
  file. Crash-left `.tmp-*` files older than the stale threshold are removed by
  startup/periodic maintenance.
- One-shot: only one concurrent upload can transition the artifact; the winner
  returns `200 {"artifact":{...},"ref":{...}}`, other concurrent/replayed
  attempts return `409` (or `401` if the token itself expired).
- A retry after a failed/mismatched upload is allowed while the artifact is
  still `pending` and the upload URL has not expired.

### 1.3 Presigned download

`GET /v1/artifacts/:id/download-url` (tenant auth) returns `200`:

```json
{
  "artifact": { "id": "...", "state": "uploaded", "...": "..." },
  "ref": { "uri": "vela-artifact://artifacts/...", "...": "..." },
  "download": {
    "url": "/v1/artifacts/download/<token>",
    "method": "GET",
    "expiresAt": "..."
  }
}
```

- Pending artifact → `409 {"error":"artifact is not uploaded"}`; expired →
  `410 {"error":"artifact has expired"}`; unknown/cross-tenant/deleting/deleted
  → `404`.
- `GET`/`HEAD /v1/artifacts/download/:token` verifies signature, operation
  `get`, expiry, key version, tenant/artifact match and `uploaded` state.
  Invalid/expired/unknown-key-version token → `401`; missing/deleted → `404`;
  not uploaded → `409`/`410`.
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

- `GET /v1/artifacts/:id` returns `{"artifact": Artifact, "ref": ArtifactRef}`
  for `pending`, `uploaded` or `expired`; deleting, deleted and cross-tenant
  are `404`.
- `GET /v1/artifacts` uses the shared keyset pagination convention:
  `limit=1..100` (default 20), opaque `cursor`, response
  `{"items":[{"artifact":Artifact,"ref":ArtifactRef}],"nextCursor":string|null}`;
  newest first; deleted/deleting artifacts excluded. Invalid query →
  `400 {"error":"invalid query"}`.
- `DELETE /v1/artifacts/:id` marks the row `deleting` (safe state, tracked),
  removes the stored object, then finalizes the row `deleted` with `deletedAt`.
  It is idempotent (`204` if already deleting/deleted); unknown/cross-tenant is
  `404`. If object removal fails, the row remains `deleting` and periodic
  maintenance retries deletion, so bytes are never orphaned; the row is not
  reported as `deleted` until the object is gone (or confirmed absent). Deleted
  metadata rows are retained for auditability and excluded from reads/lists; an
  optional future GC may purge them.

State machine:

```text
pending ──upload success──▶ uploaded ──delete──▶ deleting ──object gone──▶ deleted
   │                            │
   ├── upload deadline passes ──┤
   ▼                            │
expired ─────────delete────────▶ deleting ──object gone──▶ deleted
```

Expiry is driven by the service clock (one injected clock threaded through
signing, service checks and store writes; tests inject it). Metadata reads do
**not** run a tenant-wide UPDATE: `GET`/download/download-url lazily expire only
the specific due artifact; `List` expires only due rows in the returned page;
a bounded periodic sweep (`ExpirePendingArtifacts` with limit) and bounded
`deleting` reconciliation run in startup/periodic maintenance. Maintenance also
removes stale `.tmp-*` staging files (age threshold, root containment, symlinks
never followed). Object deletion retries via the `deleting` state. Deleted
objects are removed synchronously on the normal path.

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

Rotation behavior: only the current version and, if configured, `version-1` are
held. Rotate by setting the new current key/version and keeping the old key as
`PREVIOUS`; keep it until no previously issued URL can still be valid (at least
`CONTROL_ARTIFACT_URL_TTL`). Do not reuse a version number. A token whose
`v` is not present (for example a skipped version after rotating from v1 to v3,
or a dropped predecessor) is rejected with `401` and the typed
`ErrSigningKeyVersionUnavailable`/`KeyVersionError` (audit/log includes
`key_version` and `error:"key_version_unavailable"`); it never crashes the
service or silently degrades to a generic invalid-token result.

The signing key is parsed once at configuration load and shared with the API
service. It is independent from `CONTROL_ADMIN_TOKEN`,
`CONTROL_POLICY_SECRET_KEY` and tenant API keys. Keys are shared configuration,
so every API replica can verify tokens issued by another replica (no
per-process secret). Key material is never logged or returned.

## 3. Storage abstraction and security

Metadata lives in PostgreSQL (`vela.artifacts`, migration 020): tenant FK,
unique `(tenant_id, id)`, unique `uri`/`storage_key`, state/expiry indexes,
declared/actual `size` and `digest`, `created_by` (safe key/session principal
id), timestamps. `storage_key` is an opaque internal locator (SHA-256 of tenant
id + `/` + artifact UUID), never a local path. Unused generic
`tenant_state` index is not present; indexes cover pagination (`tenant, created`,
non-deleted), pending expiry and bounded `deleting` retry scans.

Object bytes go through `internal/artifacts.BlobStore`:

- `Stage(ctx, key, reader, maxBytes)` — bounded streaming write to temporary
  storage, computes SHA-256, rejects empty/oversize, cleans up on failure.
- `Commit()` / `Abort()` — atomic finalize or discard.
- `Open(ctx, key)` / `Delete(ctx, key)` — read/delete by opaque key.
- Optional `StaleTempCleaner` (`CleanupStaleTemps`) for local staging cleanup.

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
- Startup/periodic cleanup removes only regular `.tmp-*` files older than the
  threshold, verifying root containment and never following symlinks.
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

Failed upload/download audit events include the verified token's `tenant_id`
and `artifact_id` context (verified before failure; invalid tampered tokens
have no tenant context). Unknown signing-key version failures include
`key_version` and `error:"key_version_unavailable"`.

Metrics: `vela_artifact_operations_total{operation,result}` with low-cardinality
labels (`operation` ∈ `create|get|list|upload|download_url|download|delete`,
`result` ∈ `success|error|denied|expired|conflict`). No tenant/artifact ids or
tokens appear in labels.

## 5. Errors and limits summary

- `400`: invalid JSON/metadata/query, empty object, size/digest mismatch.
- `401`: missing/invalid tenant credentials; invalid/tampered/expired presigned
  token; token key version unavailable (rotation gap); admin credentials on
  tenant endpoints.
- `403`: missing/wrong CSRF token on cookie-authenticated writes.
- `404`: unknown, cross-tenant, deleting or deleted artifact.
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
  semantics change. Runtime Protocol decision L status note is updated only to
  state that presigned artifact endpoints are available in the control plane;
  runtime `GET` does not expose `artifacts` and `features.artifacts` remains
  undeclared.
- API responses separate `artifact` metadata from `ref`; only `ref` (§7.2
  fields, ≤ 2 KiB) is intended for `/input` `artifacts[]`. Pending refs are
  reserved until state `uploaded`; the control plane does not persist refs onto
  requests.
