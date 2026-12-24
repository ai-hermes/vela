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

func httpsRules(hosts []string, ports ...int32) []actor.EgressRule {
	return []actor.EgressRule{{
		Https: &actor.HttpsRule{
			Hostnames: hosts,
			Ports:     &actor.EgressPorts{Numbers: ports},
			Effects: actor.HttpsEffects{ReplaceHeaders: []actor.CredentialHeader{{
				Header:   "Authorization",
				Prefix:   "Bearer ",
				ActorJwt: &actor.ActorJwtSource{Audiences: []string{"vela-memory"}, ExpirationSeconds: 600},
			}}},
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

// TestEgressTemplateHashTlsPassthroughUnchanged pins the exact hash of a
// pre-existing tlsPassthrough profile so the https extension cannot silently
// change how old profiles hash (which would cause a full-cluster egress
// drift on every control-plane upgrade).
func TestEgressTemplateHashTlsPassthroughUnchanged(t *testing.T) {
	hash, err := EgressTemplateHash(rulesWithPorts([]string{"pg.example.svc", "llm.example.com"}, 443, 5432))
	if err != nil {
		t.Fatal(err)
	}
	const want = "61cff2403038fb11664bacb2d1fa12c106487b69c35bd9a6023bb718e7185024"
	if hash != want {
		t.Fatalf("tlsPassthrough hash changed: got %q want %q", hash, want)
	}
}

func TestEgressTemplateHashHttps(t *testing.T) {
	httpsA := httpsRules([]string{"memory.example.com"}, 443)
	hash, err := EgressTemplateHash(httpsA)
	if err != nil {
		t.Fatal(err)
	}
	if len(hash) != 64 {
		t.Fatalf("https hash length = %d", len(hash))
	}
	// Different protocol => different hash.
	tlsHash, err := EgressTemplateHash(rulesWithPorts([]string{"memory.example.com"}, 443))
	if err != nil {
		t.Fatal(err)
	}
	if hash == tlsHash {
		t.Fatal("https and tlsPassthrough produced the same hash")
	}
	// Port order is normalized.
	reorderedPorts, err := EgressTemplateHash(httpsRules([]string{"memory.example.com"}, 8443, 443))
	if err != nil {
		t.Fatal(err)
	}
	singlePort, err := EgressTemplateHash(httpsRules([]string{"memory.example.com"}, 443))
	if err != nil {
		t.Fatal(err)
	}
	if reorderedPorts == singlePort {
		t.Fatal("https port order was not normalized")
	}
	// Hostname order is preserved.
	reorderedHosts, err := EgressTemplateHash(httpsRules([]string{"b.example.com", "a.example.com"}, 443))
	if err != nil {
		t.Fatal(err)
	}
	if reorderedHosts == singlePort {
		t.Fatal("https hostname order was not preserved")
	}
	// A distinct replaceHeaders credential changes the hash.
	withExchange := httpsRules([]string{"memory.example.com"}, 443)
	withExchange[0].Https.Effects.ReplaceHeaders[0].ActorJwt = nil
	withExchange[0].Https.Effects.ReplaceHeaders[0].TokenExchange = &actor.TokenExchangeSource{
		TokenUrl:        "https://obo.example.com/token",
		SubjectActorJwt: &actor.ActorJwtSource{Audiences: []string{"vela-obo"}, ExpirationSeconds: 600},
	}
	exchangeHash, err := EgressTemplateHash(withExchange)
	if err != nil {
		t.Fatal(err)
	}
	if exchangeHash == hash {
		t.Fatal("tokenExchange produced the same hash as actorJwt")
	}
	// Invalid https rules are rejected.
	invalid := httpsRules([]string{"*.example.com"}, 443)
	if _, err := EgressTemplateHash(invalid); err == nil {
		t.Fatal("wildcard https hostname accepted")
	}
}
