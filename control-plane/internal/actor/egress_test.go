package actor

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

func validHttpsActorJwtRule() EgressRule {
	return EgressRule{Https: &HttpsRule{
		Hostnames: []string{"memory.example.com"},
		Ports:     &EgressPorts{Numbers: []int32{443}},
		Effects: HttpsEffects{ReplaceHeaders: []CredentialHeader{{
			Header:   "Authorization",
			Prefix:   "Bearer ",
			ActorJwt: &ActorJwtSource{Audiences: []string{"vela-memory"}, ExpirationSeconds: 600},
		}}},
	}}
}

func validHttpsTokenExchangeRule() EgressRule {
	return EgressRule{Https: &HttpsRule{
		Hostnames: []string{"api.example.com"},
		Effects: HttpsEffects{ReplaceHeaders: []CredentialHeader{{
			Header: "Authorization",
			Prefix: "Bearer ",
			TokenExchange: &TokenExchangeSource{
				TokenUrl:             "https://obo.example.com/token",
				SubjectActorJwt:      &ActorJwtSource{Audiences: []string{"vela-obo"}, ExpirationSeconds: 600},
				Audiences:            []string{"provider:docs"},
				Resources:            []string{"urn:example:resource"},
				Scopes:               []string{"read"},
				RequestedTokenType:   "urn:ietf:params:oauth:token-type:access_token",
				AdditionalParameters: []FormEntry{{Key: "tenant", Value: "vela"}},
			},
		}}},
	}}
}

func TestValidateEgressRulesAcceptsSupportedRules(t *testing.T) {
	if err := ValidateEgressRules(nil); err != nil {
		t.Fatalf("empty rules rejected: %v", err)
	}
	if err := ValidateEgressRules([]EgressRule{
		{TlsPassthrough: &TlsPassthroughRule{Hostnames: []string{"pg.example.svc"}, Ports: EgressPorts{Numbers: []int32{5432}}}},
		validHttpsActorJwtRule(),
		validHttpsTokenExchangeRule(),
	}); err != nil {
		t.Fatalf("supported rules rejected: %v", err)
	}
	// An omitted https ports field (Substrate default 443) is valid.
	noPorts := validHttpsActorJwtRule()
	noPorts.Https.Ports = nil
	if err := ValidateEgressRules([]EgressRule{noPorts}); err != nil {
		t.Fatalf("https rule without ports rejected: %v", err)
	}
}

func TestValidateEgressRulesRejectsMalformed(t *testing.T) {
	withHttps := func(mutate func(*HttpsRule)) []EgressRule {
		rule := validHttpsActorJwtRule()
		mutate(rule.Https)
		return []EgressRule{rule}
	}
	cases := []struct {
		name  string
		rules []EgressRule
		match string
	}{
		{"neither protocol", []EgressRule{{}}, "exactly one"},
		{"both protocols", []EgressRule{{TlsPassthrough: &TlsPassthroughRule{Hostnames: []string{"a.example.com"}, Ports: EgressPorts{Numbers: []int32{443}}}, Https: validHttpsActorJwtRule().Https}}, "cannot both"},
		{"https empty hostnames", withHttps(func(h *HttpsRule) { h.Hostnames = nil }), "hostnames are required"},
		{"https wildcard hostname", withHttps(func(h *HttpsRule) { h.Hostnames = []string{"*.example.com"} }), "wildcard"},
		{"https uppercase hostname", withHttps(func(h *HttpsRule) { h.Hostnames = []string{"MEMORY.example.com"} }), "lowercase"},
		{"https malformed hostname", withHttps(func(h *HttpsRule) { h.Hostnames = []string{"foo..example.com"} }), "DNS name"},
		{"https trailing dot hostname", withHttps(func(h *HttpsRule) { h.Hostnames = []string{"foo.example.com."} }), "DNS name"},
		{"https empty ports", withHttps(func(h *HttpsRule) { h.Ports = &EgressPorts{} }), "ports.numbers"},
		{"https port zero", withHttps(func(h *HttpsRule) { h.Ports = &EgressPorts{Numbers: []int32{0}} }), "out of range"},
		{"https port too high", withHttps(func(h *HttpsRule) { h.Ports = &EgressPorts{Numbers: []int32{65536}} }), "out of range"},
		{"https duplicate port", withHttps(func(h *HttpsRule) { h.Ports = &EgressPorts{Numbers: []int32{443, 443}} }), "duplicate port"},
		{"https no replaceHeaders", withHttps(func(h *HttpsRule) { h.Effects.ReplaceHeaders = nil }), "replaceHeaders"},
		{"https empty header name", func() []EgressRule {
			rule := validHttpsActorJwtRule()
			rule.Https.Effects.ReplaceHeaders[0].Header = ""
			return []EgressRule{rule}
		}(), "header name"},
		{"https bad header name", func() []EgressRule {
			rule := validHttpsActorJwtRule()
			rule.Https.Effects.ReplaceHeaders[0].Header = "X-Bad: Name"
			return []EgressRule{rule}
		}(), "header name"},
		{"https duplicate header case-insensitive", func() []EgressRule {
			rule := validHttpsActorJwtRule()
			rule.Https.Effects.ReplaceHeaders = append(rule.Https.Effects.ReplaceHeaders, CredentialHeader{
				Header: "authorization", ActorJwt: &ActorJwtSource{Audiences: []string{"x"}, ExpirationSeconds: 600},
			})
			return []EgressRule{rule}
		}(), "duplicate replaceHeaders"},
		{"https bad prefix", func() []EgressRule {
			rule := validHttpsActorJwtRule()
			rule.Https.Effects.ReplaceHeaders[0].Prefix = "Bearer \r\n"
			return []EgressRule{rule}
		}(), "prefix"},
		{"https no credential source", func() []EgressRule {
			rule := validHttpsActorJwtRule()
			rule.Https.Effects.ReplaceHeaders[0].ActorJwt = nil
			return []EgressRule{rule}
		}(), "exactly one"},
		{"https both credential sources", func() []EgressRule {
			rule := validHttpsActorJwtRule()
			rule.Https.Effects.ReplaceHeaders[0].TokenExchange = &TokenExchangeSource{
				TokenUrl:        "https://obo.example.com/token",
				SubjectActorJwt: &ActorJwtSource{Audiences: []string{"x"}, ExpirationSeconds: 600},
			}
			return []EgressRule{rule}
		}(), "cannot both"},
		{"actorJwt empty audiences", func() []EgressRule {
			rule := validHttpsActorJwtRule()
			rule.Https.Effects.ReplaceHeaders[0].ActorJwt.Audiences = nil
			return []EgressRule{rule}
		}(), "audiences"},
		{"actorJwt empty audience entry", func() []EgressRule {
			rule := validHttpsActorJwtRule()
			rule.Https.Effects.ReplaceHeaders[0].ActorJwt.Audiences = []string{""}
			return []EgressRule{rule}
		}(), "audiences[0]"},
		{"actorJwt expiration too low", func() []EgressRule {
			rule := validHttpsActorJwtRule()
			rule.Https.Effects.ReplaceHeaders[0].ActorJwt.ExpirationSeconds = 299
			return []EgressRule{rule}
		}(), "expirationSeconds"},
		{"actorJwt expiration too high", func() []EgressRule {
			rule := validHttpsActorJwtRule()
			rule.Https.Effects.ReplaceHeaders[0].ActorJwt.ExpirationSeconds = 3601
			return []EgressRule{rule}
		}(), "expirationSeconds"},
		{"tokenExchange http url", func() []EgressRule {
			rule := validHttpsTokenExchangeRule()
			rule.Https.Effects.ReplaceHeaders[0].TokenExchange.TokenUrl = "http://obo.example.com/token"
			return []EgressRule{rule}
		}(), "tokenUrl"},
		{"tokenExchange url with query", func() []EgressRule {
			rule := validHttpsTokenExchangeRule()
			rule.Https.Effects.ReplaceHeaders[0].TokenExchange.TokenUrl = "https://obo.example.com/token?x=1"
			return []EgressRule{rule}
		}(), "tokenUrl"},
		{"tokenExchange missing subject", func() []EgressRule {
			rule := validHttpsTokenExchangeRule()
			rule.Https.Effects.ReplaceHeaders[0].TokenExchange.SubjectActorJwt = nil
			return []EgressRule{rule}
		}(), "subjectActorJwt"},
		{"tokenExchange resource with fragment", func() []EgressRule {
			rule := validHttpsTokenExchangeRule()
			rule.Https.Effects.ReplaceHeaders[0].TokenExchange.Resources = []string{"urn:example:r#frag"}
			return []EgressRule{rule}
		}(), "without a fragment"},
		{"tokenExchange invalid scope chars", func() []EgressRule {
			rule := validHttpsTokenExchangeRule()
			rule.Https.Effects.ReplaceHeaders[0].TokenExchange.Scopes = []string{`bad"scope`}
			return []EgressRule{rule}
		}(), "scopes"},
		{"tokenExchange reserved parameter", func() []EgressRule {
			rule := validHttpsTokenExchangeRule()
			rule.Https.Effects.ReplaceHeaders[0].TokenExchange.AdditionalParameters = []FormEntry{{Key: "audience", Value: "x"}}
			return []EgressRule{rule}
		}(), "reserved"},
		{"tokenExchange IP literal url", func() []EgressRule {
			rule := validHttpsTokenExchangeRule()
			rule.Https.Effects.ReplaceHeaders[0].TokenExchange.TokenUrl = "https://10.0.0.1/token"
			return []EgressRule{rule}
		}(), "tokenUrl"},
		{"tokenExchange IPv6 literal url", func() []EgressRule {
			rule := validHttpsTokenExchangeRule()
			rule.Https.Effects.ReplaceHeaders[0].TokenExchange.TokenUrl = "https://[2001:db8::1]/token"
			return []EgressRule{rule}
		}(), "tokenUrl"},
		{"actorJwt duplicate audiences", func() []EgressRule {
			rule := validHttpsActorJwtRule()
			rule.Https.Effects.ReplaceHeaders[0].ActorJwt.Audiences = []string{"vela-memory", "vela-memory"}
			return []EgressRule{rule}
		}(), "duplicate audience"},
		{"tokenExchange duplicate audiences", func() []EgressRule {
			rule := validHttpsTokenExchangeRule()
			rule.Https.Effects.ReplaceHeaders[0].TokenExchange.Audiences = []string{"provider:docs", "provider:docs"}
			return []EgressRule{rule}
		}(), "duplicate audience"},
		{"tokenExchange duplicate resource", func() []EgressRule {
			rule := validHttpsTokenExchangeRule()
			rule.Https.Effects.ReplaceHeaders[0].TokenExchange.Resources = []string{"urn:example:r", "urn:example:r"}
			return []EgressRule{rule}
		}(), "duplicate resource"},
		{"tokenExchange duplicate scope", func() []EgressRule {
			rule := validHttpsTokenExchangeRule()
			rule.Https.Effects.ReplaceHeaders[0].TokenExchange.Scopes = []string{"read", "read"}
			return []EgressRule{rule}
		}(), "duplicate scope"},
		{"additionalParameters empty key", func() []EgressRule {
			rule := validHttpsTokenExchangeRule()
			rule.Https.Effects.ReplaceHeaders[0].TokenExchange.AdditionalParameters = []FormEntry{{Key: "", Value: "v"}}
			return []EgressRule{rule}
		}(), "key is empty"},
		{"additionalParameters empty value", func() []EgressRule {
			rule := validHttpsTokenExchangeRule()
			rule.Https.Effects.ReplaceHeaders[0].TokenExchange.AdditionalParameters = []FormEntry{{Key: "tenant", Value: ""}}
			return []EgressRule{rule}
		}(), "value is empty"},
		{"https prefix control character", func() []EgressRule {
			rule := validHttpsActorJwtRule()
			rule.Https.Effects.ReplaceHeaders[0].Prefix = "Bearer \x01"
			return []EgressRule{rule}
		}(), "prefix"},
		{"tlsPassthrough empty hostnames", []EgressRule{{TlsPassthrough: &TlsPassthroughRule{Ports: EgressPorts{Numbers: []int32{443}}}}}, "hostnames"},
		{"tlsPassthrough empty ports", []EgressRule{{TlsPassthrough: &TlsPassthroughRule{Hostnames: []string{"a.example.com"}}}}, "ports.numbers"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			err := ValidateEgressRules(test.rules)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", test.match)
			}
			if !strings.Contains(err.Error(), test.match) {
				t.Fatalf("error %q does not contain %q", err, test.match)
			}
		})
	}
}

func TestValidateEgressRulesDoesNotMutate(t *testing.T) {
	rule := validHttpsTokenExchangeRule()
	before, err := json.Marshal(rule)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateEgressRules([]EgressRule{rule}); err != nil {
		t.Fatal(err)
	}
	after, err := json.Marshal(rule)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatalf("validation mutated the rule: %s => %s", before, after)
	}
}

func TestCredentialURIRejectedAtLoadTime(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/profiles.json"
	content := `{
	  "substrate": {
	    "routerAddr": "127.0.0.1:18088",
	    "port": 8787,
	    "atespaces": ["vela-runtime"],
	    "credentialEnv": {"vela": "CONTROL_ACTOR_TOKEN"},
	    "egressRules": [
	      {"https": {"hostnames": ["memory.example.com"],
	        "effects": {"replaceHeaders": [{"header": "Authorization", "credentialUri": "ate-secret://x/y/z"}]}}}
	    ]
	  }
	}`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadProfiles(path); err == nil {
		t.Fatal("profile with credentialUri was accepted")
	} else if !strings.Contains(err.Error(), "invalid actor profiles JSON") {
		t.Fatalf("unexpected load error: %v", err)
	}
}
