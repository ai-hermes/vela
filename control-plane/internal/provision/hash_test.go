package provision

import (
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
)

func rulesWithPorts(hosts []string, ports ...int32) []actor.EgressRule {
	return []actor.EgressRule{{
		TlsPassthrough: &actor.TlsPassthroughRule{
			Hostnames: hosts,
			Ports:     actor.EgressPorts{Numbers: ports},
		},
	}}
}

func TestEgressTemplateHashStableAndNormalized(t *testing.T) {
	a := rulesWithPorts([]string{"pg.example.svc", "llm.example.com"}, 443, 5432)
	b := rulesWithPorts([]string{"pg.example.svc", "llm.example.com"}, 5432, 443)
	hashA, err := EgressTemplateHash(a)
	if err != nil {
		t.Fatal(err)
	}
	hashB, err := EgressTemplateHash(b)
	if err != nil {
		t.Fatal(err)
	}
	if hashA != hashB || len(hashA) != 64 {
		t.Fatalf("port order changed hash: %q vs %q", hashA, hashB)
	}
	again, err := EgressTemplateHash(a)
	if err != nil || again != hashA {
		t.Fatalf("hash not stable: %q vs %q err=%v", again, hashA, err)
	}
	reorderedHosts, _ := EgressTemplateHash(rulesWithPorts([]string{"llm.example.com", "pg.example.svc"}, 443, 5432))
	if reorderedHosts == hashA {
		t.Fatal("hostname order was not preserved")
	}
	differentPorts, _ := EgressTemplateHash(rulesWithPorts([]string{"pg.example.svc", "llm.example.com"}, 5432))
	if differentPorts == hashA {
		t.Fatal("different ports produced the same hash")
	}
	secondRule := append(append([]actor.EgressRule(nil), a...), actor.EgressRule{
		TlsPassthrough: &actor.TlsPassthroughRule{Hostnames: []string{"other.example"}, Ports: actor.EgressPorts{Numbers: []int32{443}}},
	})
	twoRules, _ := EgressTemplateHash(secondRule)
	if twoRules == hashA {
		t.Fatal("rule addition produced the same hash")
	}
	if _, err := EgressTemplateHash([]actor.EgressRule{{}}); err == nil {
		t.Fatal("non-tls rule accepted")
	}
}
