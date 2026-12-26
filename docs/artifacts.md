# Presigned Artifacts (v2 batch 5.3)

Status: **implemented** in the control plane (migrations `020_artifacts.sql`,
`027_agent_artifacts.sql`, `028_agent_artifact_empty.sql` and
`029_request_produced_artifacts.sql`, `internal/artifacts`,
`internal/store/artifacts.go`, `internal/api/artifacts.go`).
This document defines tenant-facing artifact metadata, presigned upload/download
URLs, storage semantics, security properties and configuration.

Scope note: Runtime Protocol v2 §7.2 `artifacts[]` remains reference-only
transport. D3a/D3b adapters declare `features.artifacts` and expose only their
own submission's published refs and content. D3c imports those files during
request harvest. The control-plane TTL applies only to imported copies and
never deletes runtime-private files. API responses
return metadata (`artifact`) and a separate `ref` object containing **only** the
§7.2 `ArtifactRef` fields (`uri` required, optional `mediaType`/`name`/`size`/
`digest`, one serialized item ≤ 2 KiB). Clients pass `ref` (not the full
`artifact` object) into `/input kind:"result"` `artifacts[]` or
`call_agent` `arguments.artifacts`. Neither a `pending` artifact's `ref`/URI
nor an `expired` artifact's `ref`/URI is usable in `/input`; wait until upload
completes and `artifact.state == "uploaded"`. This is **client guidance only**:
the runtime `/input` and `call_agent` validators only enforce the §7.2 shape and
bounds and cannot inspect artifact state, and the control plane does not
validate refs on the runtime wire. The control-plane download URL endpoint and
presigned download reject pending (`409`) and expired (`410`) artifacts.

## 1. API overview

All metadata and URL-intent endpoints require tenant authentication: tenant
bearer API key or `vela_tenant_session` cookie. The admin token/admin session
are rejected with `401`. Cookie-authenticated writes (`POST`, `DELETE`) require
`X-CSRF-Token`; `GET` does not. Cross-tenant artifacts behave as unknown
(`404`).

Artifacts are **tenant-scoped only** (no `agentId` binding). Tenant uploads
have `source="upload"`. Agent imports have `source="agent"` and an optional
`requestId` link that is cleared if the request row is deleted. Input refs and
imported outputs remain separate API fields.

| Method / path | Auth | Behavior |
| --- | --- | --- |
| `POST /v1/artifacts` | tenant bearer/cookie + CSRF | Create a pending artifact, return metadata + `ref` + presigned upload URL (`201`) |
| `GET /v1/artifacts?limit=&cursor=&source=&requestId=` | tenant bearer/cookie | List non-deleted artifacts (each item `{artifact, ref}`), newest first; optional `source=agent\|upload` and `requestId=<uuid>` filters |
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
  ≤ 255 bytes, no leading/trailing whitespace. This is **not** an allow-list for
  stored metadata/ref; download responses sanitize it against a safe allow-list
  (falling back to `application/octet-stream` with `nosniff`).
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
    "source": "upload",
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

Agent imports use `state="uploaded"`, `source="agent"`, optional `requestId`
and optional `expiresAt`. `expiresAt` is absent when
`CONTROL_AGENT_ARTIFACT_TTL=0`. Invalid imported name/mediaType metadata is
cleared and receives the same safe download fallback as tenant uploads.
Zero-byte Agent imports are valid when the Actor body is empty and the declared
digest is the SHA-256 of empty content,
`sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`.
Tenant upload intents and presigned uploads continue to reject empty objects.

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
`pending` or `expired` the URI is reserved and **must not** be used in `/input`;
wait until upload succeeds and `state` is `uploaded`. This is client guidance
only: runtime validation checks shape/bounds, not artifact state, and the
control plane cannot inspect `/input` refs either; control-plane downloads
reject pending/expired artifacts.

### 1.2 Presigned upload

`PUT /v1/artifacts/upload/:token` with the raw object bytes. Rules:

- Token is verified first (HMAC, operation `put`, expiry, key version). Invalid,
  tampered, wrong-operation, expired or unknown-key-version tokens all return
  the same generic `401 {"error":"invalid or expired artifact token"}`. A token
  whose key version this replica does not hold (for example a rotation gap) is
  not distinguished from a forged token, and the untrusted version value is
  never written to responses, audit events or warning logs; audit records only
  `error:"invalid_token"` (no attacker-controlled fields).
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
- Commit-failure orphan handling: if the object is finalized (renamed to its
  final key) but the metadata update/transaction commit then fails, the service
  performs a compensating delete of the final object. If a fresh read shows the
  transaction actually committed despite an ambiguous commit error, it recovers
  and returns the `uploaded` artifact instead of deleting the object. If the
  compensating delete itself fails, the error is returned, the row remains
  `pending` (still tracking its `storage_key`) and a retry atomically replaces
  the final path; delete also removes it. Ordinary failures leave the object
  tracked. A process crash after finalize but before commit or compensation can
  leave an unreferenced final blob, as described in §3.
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
  Invalid/expired/unknown-key-version token all return the same generic `401`;
  missing/deleted → `404`; not uploaded → `409`/`410`.
- Streaming response headers: `Content-Type` derived from a safe allow-list
  (`text/plain`, `text/csv`, `application/json`, `application/pdf`,
  `application/zip`, `application/gzip`, `image/png|jpeg|gif|webp`, plus
  `application/octet-stream`); active types such as `text/html` or
  `image/svg+xml` fall back to `application/octet-stream`. Also
  `Content-Length`, safe `Content-Disposition: attachment;
  filename="..."; filename*=UTF-8''...`, `Cache-Control: private, no-store` and
  `X-Content-Type-Options: nosniff`. No path or storage locator is exposed.
- Range requests are **not** supported: the full object is returned with `200`
  and `Range` is ignored. `HEAD` returns the same headers without a body.
- Anyone holding a valid presigned URL can use it until expiry (standard
  capability semantics). Tokens are scoped to one tenant, artifact and
  operation; a token cannot be reused for another artifact, operation or tenant.
  The URL itself is never written to audit logs or metrics.

### 1.4 Metadata, list, delete

- `GET /v1/artifacts/:id` returns `{"artifact": Artifact, "ref": ArtifactRef}`
  for `pending`, `uploaded` or `expired`; deleting, deleted and cross-tenant
  are `404`. `ref` always contains only the five §7.2 fields regardless of
  state; pending/expired refs remain shape-valid but must not be passed to
  `/input` before `uploaded` (client guidance only; see scope note).
- `GET /v1/artifacts` uses the shared keyset pagination convention:
  `limit=1..100` (default 20), opaque `cursor`, response
  `{"items":[{"artifact":Artifact,"ref":ArtifactRef}],"nextCursor":string|null}`;
  newest first; deleted/deleting artifacts excluded. Agent imports whose
  control-plane `expiresAt` has passed are also excluded, even before maintenance
  moves them to `deleting`. Optional `source` is `agent` or `upload`; optional
  `requestId` is a UUID and selects that request's imports. Invalid filter values →
  `400 {"error":"invalid query"}`.
- `DELETE /v1/artifacts/:id` marks the row `deleting` (safe state, tracked),
  removes the stored object, then finalizes the row `deleted` with `deletedAt`.
  It is idempotent (`204` if already deleting/deleted); unknown/cross-tenant is
  `404`. If object removal fails, the row remains `deleting` and periodic
  maintenance retries deletion, so failed deletes keep bytes tracked; the row is not
  reported as `deleted` until the object is gone (or confirmed absent). Failed
  upload commits compensate/delete the finalized object (see §1.2). Ordinary
  failures leave no untracked blob, while the process-crash window in §1.2
  still applies. Deleted metadata rows are retained
  for auditability and excluded from reads/lists; an optional future GC may
  purge them.

State machine:

```text
pending ──upload success──▶ uploaded ──delete──▶ deleting ──object gone──▶ deleted
   │                            │
   ├── upload deadline passes ──┤
   ▼                            │
expired ─────────delete────────▶ deleting ──object gone──▶ deleted
```

Agent imports whose control-plane `expiresAt` has passed return
`410 {"error":"artifact has expired"}` from metadata and download endpoints.
The 410 remains authoritative after bounded maintenance moves the row to
`deleting` or `deleted`. A tenant `DELETE` that completes before the TTL keeps
the deleted-row `404` semantics; deletion requested at or after the TTL answers
410 because expiry is already authoritative. Bounded maintenance moves due
imported rows to `deleting` and reuses the same object-delete retry path as
tenant deletion. `CONTROL_AGENT_ARTIFACT_TTL` defaults to `720h`; zero disables
expiry. This cleanup never targets runtime private artifact storage.

Expiry is driven by the service clock (one injected clock threaded through
signing, service checks and store writes; tests inject it). Metadata reads do
**not** run a tenant-wide UPDATE: `GET`/download/download-url lazily expire only
the specific due artifact; `List` expires only due rows in the returned page;
a bounded periodic sweep (`ExpirePendingArtifacts` with limit) and bounded
`deleting` reconciliation and due Agent-import cleanup run in
startup/periodic maintenance. Maintenance also removes stale `.tmp-*` staging
files (age threshold, root containment, symlinks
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
| `CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS` | unset | Optional previous 32-byte key used only for verifying tokens signed before rotation. Requires current key and a valid previous version (defaults to `current-1`, which requires current ≥ 2). |
| `CONTROL_ARTIFACT_SIGNING_KEY_VERSION` | `1` (or `2` when previous key is set) | Positive key version stamped into newly signed tokens. |
| `CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS_VERSION` | `current-1` when previous key is set | Optional explicit previous key version for non-contiguous rotation mappings. Requires `CONTROL_ARTIFACT_SIGNING_KEY_PREVIOUS`; must be a positive integer strictly less than the current version (otherwise startup fails with a clear mapping error). |
| `CONTROL_ARTIFACT_MAX_BYTES` | `67108864` (64 MiB) | Maximum object/declared size; positive integer. Oversize uploads return `413`. |
| `CONTROL_AGENT_ARTIFACT_TTL` | `720h` (30 days) | Lifetime of imported Agent output; zero disables expiry. Does not affect runtime-private files or tenant uploads. |
| `CONTROL_ARTIFACT_URL_TTL` | `15m` | Upload/download presigned URL lifetime; positive duration. |
| `CONTROL_ARTIFACT_DIR` | `/var/lib/vela/artifacts` | Filesystem blob-store root (only when signing key is configured). |

Rotation behavior: only the current version and, if configured, the previous
key version are held. Rotate by setting the new current key/version and keeping
the old key as `PREVIOUS` (with `PREVIOUS_VERSION` when the sequence is
non-contiguous); keep it until no previously issued URL can still be valid (at
least `CONTROL_ARTIFACT_URL_TTL`). Do not reuse a version number. Version
mapping is validated at startup: previous version must be positive and less
than current, distinct from current, and requires a previous key; invalid or
gapped mappings fail startup with a clear error. A token whose `v` is not held
(for example a skipped version, or a dropped predecessor) is rejected with the
same generic `401 {"error":"invalid or expired artifact token"}` as any
forged/expired token. Authentication is decided before trusting the embedded
version; unknown versions never surface attacker-controlled values in
responses, audit events or warning logs.

The signing key is parsed once at configuration load and shared with the API
service. It is independent from `CONTROL_ADMIN_TOKEN`,
`CONTROL_POLICY_SECRET_KEY` and tenant API keys. Keys are shared configuration,
so every API replica can verify tokens issued by another replica (no
per-process secret). Key material is never logged or returned.

## 3. Storage abstraction and security

Metadata lives in PostgreSQL (`vela.artifacts`, migration 020): primary key
`id`, tenant FK, unique `uri`/`storage_key`, state/expiry indexes, declared/actual
`size` and `digest`, `created_by` (safe key/session principal id), timestamps.
`storage_key` is an opaque internal locator (SHA-256 of tenant id + `/` +
artifact UUID), never a local path. Unused generic `tenant_state` index and the
redundant `(tenant_id, id)` unique constraint are not present; indexes cover
pagination (`tenant, created`), pending expiry and bounded `deleting` retry
scans.

Object bytes go through `internal/artifacts.BlobStore`:

- `Stage(ctx, key, reader, maxBytes)` — bounded streaming write to temporary
  storage, computes SHA-256, rejects empty/oversize, cleans up on failure.
- Optional `StageEmpty(ctx, key, reader)` — Agent-only zero-byte staging that
  rejects any body byte and computes the empty-content SHA-256.
- `Commit()` / `Abort()` — atomic finalize or discard.
- `Open(ctx, key)` / `Delete(ctx, key)` — read/delete by opaque key.
- Optional `StaleTempCleaner` (`CleanupStaleTemps`) for local staging cleanup.

Current implementations: `FileStore` (filesystem, `CONTROL_ARTIFACT_DIR`) and
`MemoryBlobStore` (tests). The interface is deliberately S3-compatible for a
future backend; this batch performs no outbound fetch/upload, no proxy
inheritance and no SSRF surface.

Agent imports bound staging at the declared size plus one byte, so chunked
oversize bodies fail with a size mismatch without writing up to the global
maximum. After digest verification, each imported `ref` must serialize to at
most 2 KiB. If valid Agent-controlled metadata makes the ref larger, the control
plane clears `name` first and then `mediaType` only if still needed. The file,
digest, TTL, and download remain available with the safe metadata fallback.

Agent import streams runtime content into `Stage` or `StageEmpty`, verifies declared size and
SHA-256, and inserts the uploaded metadata row with the staged blob finalization
inside one database transaction. The unique `(request_id, runtime_artifact_id)`
key makes retries and concurrent imports idempotent. A failed insert/finalize/
commit aborts staging or compensates a finalized blob only when its own metadata
row is absent. An ambiguous commit that is later observed to have committed
keeps both the row and blob. Failed size/digest validation leaves neither.

**Multi-replica and split-mode requirement (filesystem backend):** `FileStore`
is local disk. Every `api`, `reconciler`, and `all` process that imports,
serves, deletes, or maintains artifacts must mount the same shared volume at
the same `CONTROL_ARTIFACT_DIR` path (for example a ReadWriteMany PVC or shared
network filesystem). This applies to separate API and reconciler deployments as
well as multiple replicas. The reconciler performs Agent imports and can run
artifact maintenance without `CONTROL_ARTIFACT_SIGNING_KEY`. The API needs that
key only for presigned artifact endpoints. If the reconciler cannot open its
artifact store, it logs one startup warning, records Agent imports as
`unavailable`, and continues its other duties.

With separate per-process local directories, object deletion on one process
treats a missing local file as success (`ErrBlobNotFound` is idempotent success)
and marks the row `deleted` while untracked bytes remain on another process.
There is no cross-replica GC for that case. Run one process with local disk, or
use a shared volume (a future S3-compatible backend is the intended shared
object store).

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
- Agent import finalizes a blob before committing its metadata transaction.
  Ordinary commit failures run compensation and remove that blob. A process
  crash after finalize but before the commit or compensation can leave one
  unreferenced final blob. Stale-temp cleanup does not remove final blobs, and
  this crash window is documented rather than handled by a broad GC. Any future
  cleanup must reconcile final objects against artifact rows before deletion.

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
and `artifact_id` context (verified before failure; invalid/tampered tokens and
unknown-key-version tokens have no tenant context and all record the same
`error:"invalid_token"`). Attacker-controlled token fields (including key
version) are never logged or audited before MAC verification.

Metrics: `vela_artifact_operations_total{operation,result}` with low-cardinality
labels (`operation` ∈ `create|get|list|upload|download_url|download|delete`,
`result` ∈ `success|error|denied|expired|conflict`). No tenant/artifact ids or
tokens appear in labels.

## 5. Errors and limits summary

- `400`: invalid JSON/metadata/query, empty object, size/digest mismatch.
- `401`: missing/invalid tenant credentials; invalid/tampered/expired presigned
  token or unheld key version (all presigned token failures share the generic
  `invalid or expired artifact token` response); admin credentials on tenant
  endpoints.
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
  semantics change. D3a/D3b own runtime publication and content; D3c adds only
  control-plane import, retention and tenant API fields.
- API responses separate `artifact` metadata from `ref`; only `ref` (§7.2
  fields, ≤ 2 KiB) is intended for `/input` `artifacts[]`. Pending and expired
  refs are reserved until state `uploaded`; this is client guidance only
  (runtime validates shape/bounds, not state; control-plane downloads reject
  pending/expired).
- `GET /v1/requests/:id` adds `producedArtifacts` in runtime publication order
  with `{artifact, ref}` items. It is separate from input `artifacts`. Terminal
  SSE frames and `request.completed` callback payloads carry the
  settlement-time snapshot stored in `vela.request_produced_artifacts`; GET
  detail keeps live row visibility and excludes deleting/deleted artifacts.
