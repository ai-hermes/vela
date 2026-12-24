package auth

import (
	"errors"
	"testing"
)

func TestValidateDNS1123Label(t *testing.T) {
	valid := []string{"default", "agg-1", "a", "0", "a-b-c"}
	for _, s := range valid {
		if err := ValidateDNS1123Label(s); err != nil {
			t.Errorf("%q should be valid: %v", s, err)
		}
	}
	invalid := []string{"", "Upper", "-lead", "trail-", "under_score", "a.b", "has space", string(make([]byte, 64))}
	for _, s := range invalid {
		if err := ValidateDNS1123Label(s); err == nil {
			t.Errorf("%q should be invalid", s)
		}
	}
}

func TestValidateCollection(t *testing.T) {
	for _, s := range []string{"default", "work-notes", "c1", "a.b_c-d", "user:123", "collect/with space", "项目"} {
		if err := ValidateCollection(s); err != nil {
			t.Errorf("%q should be valid: %v", s, err)
		}
	}
	invalid := []string{"", "012345678901234567890123456789012345678901234567890123456789012345", string([]byte{0xff})}
	for _, s := range invalid {
		if err := ValidateCollection(s); err == nil {
			t.Errorf("%q should be invalid", s)
		}
	}
}

func TestResolveScopeSharedAndDedicated(t *testing.T) {
	shared := Binding{TenantID: "t1", AgentID: "a1", Isolation: "shared"}
	scope, err := ResolveScope(shared, "agg-1")
	if err != nil {
		t.Fatalf("shared resolve: %v", err)
	}
	if scope.Tenant != "t1" || scope.Agent != "a1" || scope.Aggregate != "agg-1" {
		t.Fatalf("unexpected scope %+v", scope)
	}
	for _, hdr := range []string{"", "BadUpper", "bad/slash", "trail-"} {
		if _, err := ResolveScope(shared, hdr); !errors.Is(err, ErrInvalidAggregate) {
			t.Errorf("shared header %q: expected ErrInvalidAggregate, got %v", hdr, err)
		}
	}

	dedicated := Binding{TenantID: "t1", AgentID: "a1", Isolation: "dedicated", AggregateID: "agg-fixed"}
	for _, hdr := range []string{"agg-other", "", "not valid", "UPPER"} {
		scope, err := ResolveScope(dedicated, hdr)
		if err != nil {
			t.Fatalf("dedicated header %q should be ignored: %v", hdr, err)
		}
		if scope.Aggregate != "agg-fixed" {
			t.Fatalf("dedicated header %q resolved aggregate %q", hdr, scope.Aggregate)
		}
	}
	if _, err := ResolveScope(Binding{TenantID: "t1", AgentID: "a1", Isolation: "dedicated", AggregateID: "BAD"}, ""); err == nil {
		t.Fatal("expected invalid dedicated aggregate binding error")
	}
}
