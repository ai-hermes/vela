package actor

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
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

type shippedK8sDoc struct {
	Kind     string `yaml:"kind"`
	Metadata struct {
		Name string `yaml:"name"`
	} `yaml:"metadata"`
	Data map[string]string `yaml:"data"`
}

func decodeShippedK8sDocs(t *testing.T, path string) []shippedK8sDoc {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read shipped manifest: %v", err)
	}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	var docs []shippedK8sDoc
	for {
		var doc shippedK8sDoc
		if err := decoder.Decode(&doc); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("parse shipped manifest %s: %v", path, err)
		}
		docs = append(docs, doc)
	}
	return docs
}

// TestShippedProfilesLoadWithShippedCredentialEnvExemptions guards the fail-closed
// upgrade path: the shipped local quickstart files and the shipped Kubernetes
// manifests must approve exactly the legacy credentialEnv use in the shipped
// profiles, wired into every workload that loads profiles.
func TestShippedProfilesLoadWithShippedCredentialEnvExemptions(t *testing.T) {
	t.Setenv("CONTROL_ACTOR_TOKEN", "safe-test-actor-token")
	newPKI := newTestPKI(t).routerTLS
	deployDir := filepath.Join("..", "..", "deploy")
	check := func(name string, profiles map[string]Profile, exemptions CredentialEnvExemptions) {
		t.Helper()
		resolver, err := NewResolver(bindingStore{}, profiles, time.Second, newPKI,
			WithCredentialEnvExemptions(exemptions))
		if err != nil {
			t.Fatalf("%s profiles rejected with shipped exemptions: %v", name, err)
		}
		resolver.Close()
	}

	// Local quickstart: profiles.local.json + credential-env-exemptions.local.json.
	localProfiles, err := LoadProfiles(filepath.Join(deployDir, "profiles.local.json"))
	if err != nil {
		t.Fatalf("load shipped local profiles: %v", err)
	}
	localExemptions, err := LoadCredentialEnvExemptions(filepath.Join(deployDir, "credential-env-exemptions.local.json"))
	if err != nil {
		t.Fatalf("load shipped local exemptions: %v", err)
	}
	check("local", localProfiles, localExemptions)

	// Kubernetes: control-plane-routing profiles.json + exemptions ConfigMap.
	k8sManifestPath := filepath.Join(deployDir, "kubernetes", "control-plane.yaml")
	var k8sProfiles, k8sExemptions string
	for _, doc := range decodeShippedK8sDocs(t, k8sManifestPath) {
		if doc.Kind != "ConfigMap" {
			continue
		}
		switch doc.Metadata.Name {
		case "control-plane-routing":
			k8sProfiles = doc.Data["profiles.json"]
		case "control-plane-credential-env-exemptions":
			k8sExemptions = doc.Data["credential-env-exemptions.json"]
		}
	}
	if k8sProfiles == "" || k8sExemptions == "" {
		t.Fatal("shipped Kubernetes manifest is missing the routing profiles or the credentialEnv exemptions ConfigMap")
	}
	dir := t.TempDir()
	profilesPath := filepath.Join(dir, "profiles.json")
	exemptionsFile := filepath.Join(dir, "credential-env-exemptions.json")
	if err := os.WriteFile(profilesPath, []byte(k8sProfiles), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(exemptionsFile, []byte(k8sExemptions), 0o600); err != nil {
		t.Fatal(err)
	}
	k8sProfilesMap, err := LoadProfiles(profilesPath)
	if err != nil {
		t.Fatalf("load shipped Kubernetes profiles: %v", err)
	}
	k8sExemptionsList, err := LoadCredentialEnvExemptions(exemptionsFile)
	if err != nil {
		t.Fatalf("load shipped Kubernetes exemptions: %v", err)
	}
	check("Kubernetes", k8sProfilesMap, k8sExemptionsList)

	// Every workload that loads profiles must wire the exemptions file: the
	// api/dispatcher/reconciler Deployments and the migration Job (bootstrap).
	for _, tc := range []struct {
		path string
		want map[string]int
	}{
		{k8sManifestPath, map[string]int{
			"name: control-plane-credential-env-exemptions":                       4, // ConfigMap + 3 volumes
			"name: CONTROL_CREDENTIAL_ENV_EXEMPTIONS_FILE":                        3, // api, dispatcher, reconciler
			"value: /etc/control-plane-exemptions/credential-env-exemptions.json": 3,
		}},
		{filepath.Join(deployDir, "kubernetes", "migrate.yaml"), map[string]int{
			"name: control-plane-credential-env-exemptions":                       1,
			"name: CONTROL_CREDENTIAL_ENV_EXEMPTIONS_FILE":                        1,
			"value: /etc/control-plane-exemptions/credential-env-exemptions.json": 1,
		}},
	} {
		data, err := os.ReadFile(tc.path)
		if err != nil {
			t.Fatal(err)
		}
		for needle, want := range tc.want {
			if got := strings.Count(string(data), needle); got != want {
				t.Errorf("%s: occurrences of %q = %d, want %d", filepath.Base(tc.path), needle, got, want)
			}
		}
	}
}
