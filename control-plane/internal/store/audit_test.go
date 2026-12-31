package store

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

func TestAuditChainVector(t *testing.T) {
	data, err := os.ReadFile("testdata/audit_chain.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors []struct {
		Row struct {
			AuditEvent
			ID        uuid.UUID `json:"id"`
			CreatedAt time.Time `json:"created_at"`
		}
		Canonical, Hash string
		PrevHash        string `json:"prev_hash"`
	}
	if err := json.Unmarshal(data, &vectors); err != nil || len(vectors) != 2 {
		t.Fatalf("read audit vectors: count=%d err=%v", len(vectors), err)
	}
	var previous [sha256.Size]byte
	for i, vector := range vectors {
		event := vector.Row.AuditEvent
		event.Attrs, err = domain.CanonicalAuditAttrs(event.Attrs)
		if err != nil {
			t.Fatal(err)
		}
		created := vector.Row.CreatedAt
		if i > 0 {
			last := vectors[i-1].Row.CreatedAt
			created = auditCreatedAt(last.Add(-time.Second), &last)
		}
		canonical, err := canonicalAuditRow(vector.Row.ID, event, created)
		if err != nil || string(canonical) != vector.Canonical || hex.EncodeToString(previous[:]) != vector.PrevHash {
			t.Fatalf("row %s: canonical=%s prev=%x err=%v", vector.Row.ID, canonical, previous, err)
		}
		previous = sha256.Sum256(append(previous[:], canonical...))
		if hex.EncodeToString(previous[:]) != vector.Hash {
			t.Fatalf("row %s: hash=%x want=%s", vector.Row.ID, previous, vector.Hash)
		}
	}
}
