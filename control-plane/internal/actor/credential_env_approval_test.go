package actor

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestNewResolverCredentialEnvApproval(t *testing.T) {
	t.Setenv("TEST_ACTOR_TOKEN", "safe-test-actor-token")
	base := Profile{RouterAddr: "127.0.0.1:1", Port: 8787, Atespaces: []string{"space"},
		CredentialEnv: map[string]string{"vela": "TEST_ACTOR_TOKEN"}}
	newPKI := newTestPKI(t).routerTLS
	approved := func(keys ...string) CredentialEnvExemptions {
		t.Helper()
		exemptions, err := NewCredentialEnvExemptions([]CredentialEnvExemption{
			{Profile: "test", Keys: keys, ExpiresAt: "2099-01-01T00:00:00Z"},
		})
		if err != nil {
			t.Fatal(err)
		}
		return exemptions
	}
	var denied []error
	// Fail-closed default: without an approved list every legacy profile is
	// denied at startup.
	_, err := NewResolver(bindingStore{}, map[string]Profile{"test": base}, time.Second, newPKI)
	denied = append(denied, err)
	// A list that omits the ref is still a denial.
	_, err = NewResolver(bindingStore{}, map[string]Profile{"test": base}, time.Second, newPKI,
		WithCredentialEnvExemptions(approved("other-ref")))
	denied = append(denied, err)
	// An expired approval is a denial.
	expired, err := NewCredentialEnvExemptions([]CredentialEnvExemption{
		{Profile: "test", Keys: []string{"vela"}, ExpiresAt: "2020-01-01T00:00:00Z"},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = NewResolver(bindingStore{}, map[string]Profile{"test": base}, time.Second, newPKI,
		WithCredentialEnvExemptions(expired))
	denied = append(denied, err)
	for _, err := range denied {
		if err == nil {
			t.Fatal("NewResolver accepted denied credentialEnv use")
		}
		for _, secret := range []string{"vela", "TEST_ACTOR_TOKEN", "safe-test-actor-token"} {
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("denial leaked a credential reference or value: %v", err)
			}
		}
	}
	if !strings.Contains(denied[0].Error(), "unapproved") {
		t.Fatalf("fail-closed error = %v, want unapproved", denied[0])
	}
	if !strings.Contains(denied[2].Error(), "expired") {
		t.Fatalf("expired error = %v, want expired", denied[2])
	}
	// Approved and unexpired legacy use still loads.
	resolver, err := NewResolver(bindingStore{}, map[string]Profile{"test": base}, time.Second, newPKI,
		WithCredentialEnvExemptions(approved("vela")))
	if err != nil {
		t.Fatal(err)
	}
	defer resolver.Close()
	// CredentialFiles-only profiles are unaffected by the legacy list.
	tokenFile := filepath.Join(t.TempDir(), "actor-token")
	if err := os.WriteFile(tokenFile, []byte("file-source-actor-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewResolver(bindingStore{}, map[string]Profile{"test": {
		RouterAddr: "127.0.0.1:1", Port: 8787, Atespaces: []string{"space"},
		CredentialFiles: map[string]string{"vela": tokenFile},
	}}, time.Second, newPKI); err != nil {
		t.Fatalf("CredentialFiles-only profile rejected without exemptions: %v", err)
	}
}
