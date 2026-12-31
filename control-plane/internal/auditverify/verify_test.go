package auditverify

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
)

func TestVerifyAuditChain(t *testing.T) {
	data, err := os.ReadFile("../store/testdata/audit_chain.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors []struct {
		Canonical, Hash string
		Previous        string `json:"prev_hash"`
	}
	if err := json.Unmarshal(data, &vectors); err != nil || len(vectors) != 2 {
		t.Fatalf("load writer vectors: rows=%d err=%v", len(vectors), err)
	}
	export := func(canonical, previous, hash string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`%s,"prev_hash":%q,"hash":%q}`, strings.TrimSuffix(canonical, "}"), previous, hash))
	}
	rehash := func(canonical, previous string) (json.RawMessage, string) {
		prefix, err := hex.DecodeString(previous)
		if err != nil {
			t.Fatal(err)
		}
		hash := fmt.Sprintf("%x", sha256.Sum256(append(prefix, canonical...)))
		return export(canonical, previous, hash), hash
	}
	first, second := vectors[0], vectors[1]
	a, b := export(first.Canonical, first.Previous, first.Hash), export(second.Canonical, second.Previous, second.Hash)
	last := strings.NewReplacer("000000000002", "000000000003", ".000002Z", ".000003Z").Replace(second.Canonical)
	c, tail := rehash(last, second.Hash)
	foreign, _ := rehash(strings.ReplaceAll(second.Canonical, `"tenant_id":null`, `"tenant_id":"other"`), first.Hash)
	backdated, _ := rehash(strings.Replace(second.Canonical, ".000002Z", ".000001Z", 1), first.Hash)
	tampered := json.RawMessage(strings.Replace(string(b), "system", "foobar", 1))

	key := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	sign := func(payload string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"signature":"%s","payload":%s}`, base64.StdEncoding.EncodeToString(ed25519.Sign(key, []byte(payload))), payload))
	}
	manifestPayload := fmt.Sprintf(`{"first_id":"f0110000-0000-4000-8000-000000000001","keyId":"test","last_id":"f0110000-0000-4000-8000-000000000001","prev_hash":%q,"row_count":1,"rule_version":1,"tail_hash":%q,"tenant_id":null,"type":"segment_manifest"}`, first.Previous, first.Hash)
	headPayload := fmt.Sprintf(`{"hash":%q,"head_id":"f0110000-0000-4000-8000-000000000002","keyId":"test","signed_at":"2026-12-30T12:35:00Z","tenant_id":null,"type":"chain_head"}`, second.Hash)
	trusted := Options{Manifest: sign(manifestPayload), Head: sign(headPayload), Keys: json.RawMessage(fmt.Sprintf(`{"test":"%s"}`, base64.StdEncoding.EncodeToString(key.Public().(ed25519.PublicKey))))}
	forged, unknown, continued := trusted, trusted, trusted
	forged.Head = json.RawMessage(strings.Replace(string(trusted.Head), "12:35:00", "12:35:01", 1))
	unknown.Keys = json.RawMessage(`{}`)
	continued.AfterArchive = true

	for _, tt := range []struct {
		name string
		rows []json.RawMessage
		opts Options
		tail string
		open int
		err  string
	}{
		{"writer vectors", []json.RawMessage{a, b}, Options{}, second.Hash, 2, ""},
		{"archive through signed head and suffix", []json.RawMessage{a, b, c}, trusted, tail, 1, ""},
		{"online after archived tail", []json.RawMessage{b, c}, continued, tail, 1, ""},
		{"forged signature", []json.RawMessage{a, b}, forged, "", 0, "invalid Ed25519 signature"},
		{"unknown keyId", []json.RawMessage{a, b}, unknown, "", 0, "unknown keyId"},
		{"equal length edit", []json.RawMessage{a, tampered}, Options{}, "", 0, "hash mismatch"},
		{"middle removal", []json.RawMessage{a, c}, Options{}, "", 0, "prev_hash"},
		{"reordered rows", []json.RawMessage{a, c, b}, Options{}, "", 0, "prev_hash"},
		{"nonmonotonic timestamp", []json.RawMessage{a, backdated}, Options{}, "", 0, "created_at is not strictly increasing"},
		{"head truncation", []json.RawMessage{a}, trusted, "", 0, "signed chain head row"},
		{"archive truncation", nil, trusted, "", 0, "records do not match signed manifest"},
		{"cross tenant link", []json.RawMessage{a, foreign}, Options{}, "", 0, "prev_hash"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			reports, err := Verify(tt.rows, tt.opts)
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) {
					t.Fatalf("wanted %q, got reports=%v err=%v", tt.err, reports, err)
				}
				return
			}
			if err != nil || len(reports) != 1 || reports[0].Rows != len(tt.rows) || reports[0].UnanchoredSuffixRows != tt.open || reports[0].TailHash != tt.tail {
				t.Fatalf("unexpected report %v, err=%v", reports, err)
			}
		})
	}
}
