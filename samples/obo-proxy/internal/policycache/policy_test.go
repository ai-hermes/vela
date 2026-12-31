package policycache

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

type versionCheck func(context.Context) (int64, error)

func (f versionCheck) CurrentVersion(ctx context.Context) (int64, error) { return f(ctx) }

func TestPolicyAndTokenIsolation(t *testing.T) {
	ctx := context.Background()
	version := int64(1)
	const plaintext = "fixture-secret"
	p := NewPolicy(versionCheck(func(context.Context) (int64, error) {
		if version == 0 {
			return 0, errors.New(plaintext)
		}
		return version, nil
	}), func(context.Context, Binding) error { return nil }, time.Minute, time.Hour)
	credential := Credential{"ref", "1"}
	grants := []Grant{
		{"a", "agent", "api.test", "/docs", credential, []string{"read"}},
		{"b", "agent", "api.test", "/docs", credential, []string{"read"}},
		{"a", "agent", "api.test", "/other", Credential{"ref", "2"}, []string{"read"}},
		{"a", "agent", "api.test", "/write", credential, []string{"write"}},
		{"a", "agent", "api.test", "/alias", Credential{"other", "1"}, []string{"read"}},
	}
	if err := p.Publish(version, grants); err != nil {
		t.Fatal(err)
	}
	req := Request{Binding{"a", "agent", "binding", "uid"}, "api.test", "/docs/123"}
	evaluate := func(req Request) Decision {
		t.Helper()
		d, err := p.Evaluate(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	decision := evaluate(req)
	bad := req
	bad.Path = "/docset"
	if _, err := p.Evaluate(ctx, bad); !errors.Is(err, ErrDenied) {
		t.Fatalf("non-segment prefix admitted, error %v", err)
	}
	var calls int
	derive := func(context.Context) (Sensitive, time.Time, error) {
		calls++
		return NewSensitive(fmt.Sprint(calls)), time.Now().Add(time.Hour), nil
	}
	for _, tc := range []struct{ tenant, path, audience, want string }{
		{"a", "/docs/123", "one", "1"}, {"a", "/docs", "one", "1"},
		{"b", "/docs", "one", "2"}, {"a", "/docs", "two", "3"},
		{"a", "/other", "one", "4"}, {"a", "/write", "one", "5"}, {"a", "/alias", "one", "6"},
	} {
		request := req
		request.TenantID, request.Path = tc.tenant, tc.path
		got, err := p.Token(ctx, evaluate(request), tc.audience, derive)
		if err != nil || got.Reveal() != tc.want {
			t.Errorf("%+v returned wrong token or error %v", tc, err)
		}
	}
	version = 0
	if _, err := p.Token(ctx, decision, "one", derive); !errors.Is(err, ErrPolicyUnavailable) {
		t.Fatalf("cache hit without authoritative version, error %v", err)
	}
	version = 1
	rotateDuringExchange := func(context.Context) (Sensitive, time.Time, error) {
		version++
		return NewSensitive(plaintext), time.Now().Add(time.Hour), nil
	}
	if got, err := p.Token(ctx, decision, "uncached", rotateDuringExchange); !errors.Is(err, ErrPolicyUnavailable) || got.Reveal() != "" {
		t.Fatalf("stale exchange accepted, error %v", err)
	}
	if err := p.Publish(version, grants); err != nil {
		t.Fatal(err)
	}
	d := evaluate(req)
	if got, err := p.Token(ctx, d, "one", derive); err != nil || got.Reveal() != "7" {
		t.Fatalf("old snapshot token reused, error %v", err)
	}
	_, err := p.Token(ctx, d, "uncached", func(context.Context) (Sensitive, time.Time, error) {
		return Sensitive{}, time.Time{}, errors.New(plaintext)
	})
	if err != ErrCredentialUnavailable {
		t.Fatal("exchange error was not safely redacted")
	}
}
