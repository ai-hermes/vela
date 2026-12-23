-- Presigned artifacts (v2 batch 5.3): tenant-scoped object metadata plus an
-- opaque internal storage key. Object bytes live in the configured blob store
-- (filesystem now, S3-compatible later); local paths are never persisted.

CREATE TABLE vela.artifacts (
    id                uuid PRIMARY KEY,
    tenant_id         text NOT NULL REFERENCES vela.tenants (id) ON DELETE CASCADE,
    name              text NULL CHECK (name IS NULL OR (char_length(name) > 0 AND char_length(name) <= 255)),
    media_type        text NULL CHECK (media_type IS NULL OR (char_length(media_type) > 0 AND char_length(media_type) <= 255)),
    size              bigint NULL CHECK (size IS NULL OR size > 0),
    digest            text NULL CHECK (digest IS NULL OR digest ~ '^sha256:[0-9a-f]{64}$'),
    uri               text NOT NULL CHECK (octet_length(uri) > 0 AND octet_length(uri) <= 2048),
    state             text NOT NULL CHECK (state IN ('pending', 'uploaded', 'expired', 'deleting', 'deleted')),
    storage_key       text NOT NULL CHECK (char_length(storage_key) > 0 AND char_length(storage_key) <= 256),
    created_by        text NOT NULL CHECK (char_length(created_by) > 0 AND char_length(created_by) <= 200),
    created_at        timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at        timestamptz NOT NULL DEFAULT clock_timestamp(),
    upload_expires_at timestamptz NOT NULL,
    uploaded_at       timestamptz NULL,
    deleted_at        timestamptz NULL,
    UNIQUE (tenant_id, id),
    UNIQUE (uri),
    UNIQUE (storage_key),
    CHECK (state <> 'uploaded' OR uploaded_at IS NOT NULL),
    CHECK (state <> 'deleted' OR deleted_at IS NOT NULL)
);

CREATE INDEX artifacts_tenant_created_idx
    ON vela.artifacts (tenant_id, created_at DESC, id DESC)
    WHERE state <> 'deleted';
CREATE INDEX artifacts_pending_expiry_idx
    ON vela.artifacts (upload_expires_at)
    WHERE state = 'pending';
CREATE INDEX artifacts_deleting_idx
    ON vela.artifacts (updated_at, id)
    WHERE state = 'deleting';
