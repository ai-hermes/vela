// Package auditverify checks exported audit chains against optional signed anchors.
package auditverify

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

const rowTimeLayout = "2006-01-02T15:04:05.000000Z"

type Options struct {
	Manifest, Head, Keys json.RawMessage
	AfterArchive         bool
}

type ChainReport struct {
	TenantID             json.RawMessage `json:"tenant_id"`
	Rows                 int             `json:"rows"`
	TailHash             string          `json:"tail_hash"`
	UnanchoredSuffixRows int             `json:"unanchored_suffix_rows"`
}

type digest [sha256.Size]byte

type row struct {
	tenant, id     string
	at             time.Time
	previous, hash digest
}

type manifest struct {
	tenant, first, last string
	count               int
	leading, tail       digest
}

type head struct {
	tenant, id string
	hash       digest
}

// Verify preserves the relative order of records within each chain.
func Verify(records []json.RawMessage, opts Options) ([]ChainReport, error) {
	var keys map[string]string
	if opts.Keys != nil {
		canonical, err := domain.CanonicalJSON(opts.Keys)
		if err != nil {
			return nil, fmt.Errorf("public keys: %w", err)
		}
		if err := json.Unmarshal(canonical, &keys); err != nil || keys == nil {
			return nil, errors.New("public keys must be a JSON object mapping keyId to Base64")
		}
	}
	archive, err := readManifest(opts.Manifest, keys)
	if err != nil {
		return nil, fmt.Errorf("manifest: %w", err)
	}
	checkpoint, err := readHead(opts.Head, keys)
	if err != nil {
		return nil, fmt.Errorf("chain head: %w", err)
	}
	if opts.AfterArchive && archive == nil {
		return nil, errors.New("after-archive requires a signed manifest")
	}

	chains := make(map[string][]row)
	// Verify anchors even when their chain is missing from the export.
	if archive != nil {
		chains[archive.tenant] = nil
	}
	if checkpoint != nil {
		chains[checkpoint.tenant] = nil
	}
	seen := make(map[string]bool)
	for i, raw := range records {
		event, err := readRow(raw)
		if err != nil {
			return nil, fmt.Errorf("record %d: %w", i+1, err)
		}
		if seen[event.id] {
			return nil, fmt.Errorf("record %d: duplicate row ID %s", i+1, event.id)
		}
		seen[event.id] = true
		chains[event.tenant] = append(chains[event.tenant], event)
	}

	reports := make([]ChainReport, 0, len(chains))
	for _, tenant := range slices.Sorted(maps.Keys(chains)) {
		var segment *manifest
		if archive != nil && tenant == archive.tenant {
			segment = archive
		}
		var signedHead *head
		if checkpoint != nil && tenant == checkpoint.tenant {
			signedHead = checkpoint
		}
		report, err := verifyChain(chains[tenant], segment, signedHead, opts.AfterArchive)
		if err != nil {
			return nil, fmt.Errorf("chain %s: %w", tenant, err)
		}
		report.TenantID = json.RawMessage(tenant)
		reports = append(reports, report)
	}
	return reports, nil
}

func verifyChain(rows []row, archive *manifest, checkpoint *head, afterArchive bool) (ChainReport, error) {
	var previous digest
	anchored := 0
	headFound := false
	if archive != nil {
		previous = archive.leading
		if afterArchive {
			previous = archive.tail
			headFound = checkpoint != nil && checkpoint.id == archive.last && checkpoint.hash == archive.tail
		} else {
			if len(rows) < archive.count || rows[0].id != archive.first ||
				rows[archive.count-1].id != archive.last || rows[archive.count-1].hash != archive.tail {
				return ChainReport{}, errors.New("records do not match signed manifest")
			}
			anchored = archive.count
		}
	}
	for i, event := range rows {
		if i > 0 && !event.at.After(rows[i-1].at) {
			return ChainReport{}, fmt.Errorf("row %s: created_at is not strictly increasing", event.id)
		}
		if event.previous != previous {
			return ChainReport{}, fmt.Errorf("row %s: prev_hash does not match preceding digest", event.id)
		}
		previous = event.hash
		if checkpoint != nil && event.id == checkpoint.id {
			if event.hash != checkpoint.hash {
				return ChainReport{}, fmt.Errorf("row %s: digest differs from signed chain head", event.id)
			}
			headFound = true
			anchored = max(anchored, i+1)
		}
	}
	if checkpoint != nil && !headFound {
		return ChainReport{}, fmt.Errorf("signed chain head row %s is missing", checkpoint.id)
	}
	return ChainReport{Rows: len(rows), TailHash: hex.EncodeToString(previous[:]), UnanchoredSuffixRows: len(rows) - anchored}, nil
}

func object(raw []byte, fields ...string) (map[string]json.RawMessage, error) {
	canonical, err := domain.CanonicalJSON(raw)
	if err != nil {
		return nil, err
	}
	var values map[string]json.RawMessage
	if err := json.Unmarshal(canonical, &values); err != nil || len(values) != len(fields) {
		return nil, errors.New("unexpected JSON object fields")
	}
	for _, field := range fields {
		if len(values[field]) == 0 {
			return nil, fmt.Errorf("missing field %s", field)
		}
	}
	return values, nil
}

func jsonString(raw json.RawMessage) string {
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return ""
	}
	return value
}

func validUUID(id string) bool {
	parsed, err := uuid.Parse(id)
	return err == nil && id == parsed.String()
}

func validTenant(raw json.RawMessage) bool {
	return raw[0] == '"' || string(raw) == "null"
}

func readDigest(raw json.RawMessage) (digest, error) {
	var value digest
	encoded := strings.TrimPrefix(jsonString(raw), `\x`)
	if len(encoded) != hex.EncodedLen(len(value)) {
		return value, errors.New("expected a 32-byte hexadecimal digest")
	}
	_, err := hex.Decode(value[:], []byte(encoded))
	return value, err
}

func readRow(raw json.RawMessage) (row, error) {
	fields, err := object(raw, "id", "tenant_id", "event", "result", "actor", "attrs", "created_at", "prev_hash", "hash")
	if err != nil {
		return row{}, err
	}
	id := jsonString(fields["id"])
	if !validUUID(id) || !validTenant(fields["tenant_id"]) || fields["attrs"][0] != '{' ||
		fields["event"][0] != '"' || fields["result"][0] != '"' || fields["actor"][0] != '"' {
		return row{}, errors.New("invalid audit row fields")
	}
	at, err := time.Parse(time.RFC3339Nano, jsonString(fields["created_at"]))
	if err != nil || at.Nanosecond()%1000 != 0 {
		return row{}, fmt.Errorf("row %s: invalid created_at", id)
	}
	previous, err := readDigest(fields["prev_hash"])
	if err != nil {
		return row{}, fmt.Errorf("row %s prev_hash: %w", id, err)
	}
	hash, err := readDigest(fields["hash"])
	if err != nil {
		return row{}, fmt.Errorf("row %s hash: %w", id, err)
	}
	delete(fields, "prev_hash")
	delete(fields, "hash")
	fields["created_at"] = json.RawMessage(`"` + at.UTC().Format(rowTimeLayout) + `"`)
	payload, err := json.Marshal(fields)
	if err != nil {
		return row{}, err
	}
	canonical, err := domain.CanonicalJSON(payload)
	if err != nil {
		return row{}, err
	}
	if sha256.Sum256(append(previous[:], canonical...)) != hash {
		return row{}, fmt.Errorf("row %s: hash mismatch", id)
	}
	return row{string(fields["tenant_id"]), id, at, previous, hash}, nil
}

func signedPayload(raw []byte, keys map[string]string, kind string, fields ...string) (map[string]json.RawMessage, error) {
	envelope, err := object(raw, "payload", "signature")
	if err != nil {
		return nil, err
	}
	payload, err := object(envelope["payload"], append(fields, "type", "keyId", "tenant_id")...)
	if err != nil {
		return nil, err
	}
	if jsonString(payload["type"]) != kind || !validTenant(payload["tenant_id"]) {
		return nil, errors.New("invalid signed payload type or chain identity")
	}
	keyID := jsonString(payload["keyId"])
	keyBase64, ok := keys[keyID]
	if keyID == "" || !ok {
		return nil, fmt.Errorf("unknown keyId %q", keyID)
	}
	key, err := base64.StdEncoding.DecodeString(keyBase64)
	if err != nil || len(key) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("invalid Ed25519 public key for %q", keyID)
	}
	signature, err := base64.StdEncoding.DecodeString(jsonString(envelope["signature"]))
	if err != nil || !ed25519.Verify(key, envelope["payload"], signature) {
		return nil, errors.New("invalid Ed25519 signature")
	}
	return payload, nil
}

func readManifest(raw []byte, keys map[string]string) (*manifest, error) {
	if raw == nil {
		return nil, nil
	}
	fields, err := signedPayload(raw, keys, "segment_manifest", "rule_version", "first_id", "last_id", "row_count", "prev_hash", "tail_hash")
	if err != nil {
		return nil, err
	}
	first, last := jsonString(fields["first_id"]), jsonString(fields["last_id"])
	var count int
	if string(fields["rule_version"]) != "1" || !validUUID(first) || !validUUID(last) ||
		json.Unmarshal(fields["row_count"], &count) != nil || count < 1 {
		return nil, errors.New("invalid manifest version, row IDs or row count")
	}
	leading, err := readDigest(fields["prev_hash"])
	if err != nil {
		return nil, fmt.Errorf("prev_hash: %w", err)
	}
	tail, err := readDigest(fields["tail_hash"])
	if err != nil {
		return nil, fmt.Errorf("tail_hash: %w", err)
	}
	return &manifest{string(fields["tenant_id"]), first, last, count, leading, tail}, nil
}

func readHead(raw []byte, keys map[string]string) (*head, error) {
	if raw == nil {
		return nil, nil
	}
	fields, err := signedPayload(raw, keys, "chain_head", "head_id", "hash", "signed_at")
	if err != nil {
		return nil, err
	}
	id := jsonString(fields["head_id"])
	if _, err := time.Parse(time.RFC3339Nano, jsonString(fields["signed_at"])); !validUUID(id) || err != nil {
		return nil, errors.New("invalid signed head row ID or signing time")
	}
	hash, err := readDigest(fields["hash"])
	if err != nil {
		return nil, fmt.Errorf("hash: %w", err)
	}
	return &head{string(fields["tenant_id"]), id, hash}, nil
}
