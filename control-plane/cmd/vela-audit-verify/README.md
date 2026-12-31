# Offline audit verification

From `control-plane`, run `go run ./cmd/vela-audit-verify -records audit.ndjson -manifest manifest.json -head head.json -keys keys.json`.

- `-records` takes a JSON array or one row per line. Export the nine `audit_events` columns in ascending `created_at` order within each chain. Digests are 64 hex digits, with an optional PostgreSQL `\x` prefix.
- `-manifest` anchors the first `row_count` rows of its chain. Its payload contains `type: "segment_manifest"`, `keyId`, `tenant_id`, `rule_version: 1`, `first_id`, `last_id`, `row_count`, `prev_hash` and `tail_hash`. Use `-after-archive` to check an online-only export starting from the verified manifest's tail digest.
- `-head` takes the latest checkpoint obtained from trusted external storage. Its payload contains `type: "chain_head"`, `keyId`, `tenant_id`, `head_id`, `hash` and an RFC 3339 `signed_at`. Both anchor files are `{"payload":{...},"signature":"<Base64>"}`. Sign the RFC 8785 UTF-8 bytes of the entire `payload` with Ed25519. Use `tenant_id: null` for the platform chain in rows and anchors.
- `-keys` maps each `keyId` to its standard Base64 raw Ed25519 public key. The JSON report includes each chain's tail and unanchored suffix size. All supplied rows are reported as unanchored in the absence of a matching signed anchor. Verification failures exit with status 1.
