package actor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// approvedTestLegacyExemptions approves the legacy credentialEnv refs used by
// the shared "test" profile in unit tests with a far-future expiry.
func approvedTestLegacyExemptions(t *testing.T) CredentialEnvExemptions {
	t.Helper()
	exemptions, err := NewCredentialEnvExemptions([]CredentialEnvExemption{
		{Profile: "test", Keys: []string{"vela", "env-ref"}, ExpiresAt: "2099-01-01T00:00:00Z"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return exemptions
}

func TestLoadCredentialEnvExemptions(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	valid := write("valid.json", `[{"profile":"legacy-a","keys":["vela","api-key"],"expiresAt":"2027-06-30T00:00:00Z"}]`)
	exemptions, err := LoadCredentialEnvExemptions(valid)
	if err != nil {
		t.Fatal(err)
	}
	if got := exemptions.Status("legacy-a", map[string]string{"vela": "ENV_NAME"}, time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)); got != CredentialEnvApprovedActive {
		t.Fatalf("approved ref status = %q, want approved_active", got)
	}
	if _, err := LoadCredentialEnvExemptions(write("empty.json", `[]`)); err != nil {
		t.Fatalf("empty approved list rejected: %v", err)
	}
	for _, tc := range []struct {
		name    string
		content string
	}{
		{"unknown field", `[{"profile":"legacy-a","keys":["vela"],"expiresAt":"2027-01-01T00:00:00Z","extra":1}]`},
		{"malformed json", `{"profile":"legacy-a"}`},
		{"invalid entry", `[{"profile":"","keys":["vela"],"expiresAt":"2027-01-01T00:00:00Z"}]`},
		{"trailing garbage", `[] []`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := LoadCredentialEnvExemptions(write(tc.name+".json", tc.content)); err == nil {
				t.Fatal("invalid exemptions file accepted")
			}
		})
	}
	if _, err := LoadCredentialEnvExemptions(filepath.Join(dir, "missing.json")); err == nil {
		t.Fatal("missing exemptions file accepted")
	}
}

func TestCredentialEnvInventory(t *testing.T) {
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	t.Setenv("FIXTURE_CREDENTIAL_ENV_NAME", "fixture-secret-value")
	profiles := map[string]Profile{
		"approved":    {CredentialEnv: map[string]string{"private-ref": "FIXTURE_CREDENTIAL_ENV_NAME"}},
		"expired":     {CredentialEnv: map[string]string{"private-ref": "FIXTURE_CREDENTIAL_ENV_NAME"}},
		"extra-ref":   {CredentialEnv: map[string]string{"private-ref": "FIXTURE_CREDENTIAL_ENV_NAME", "new-private-ref": "FIXTURE_CREDENTIAL_ENV_NAME"}},
		"no-approval": {CredentialEnv: map[string]string{"private-ref": "FIXTURE_CREDENTIAL_ENV_NAME"}},
		"empty":       {CredentialEnv: map[string]string{}},
		"nil":         {},
	}
	exemptions, err := NewCredentialEnvExemptions([]CredentialEnvExemption{
		{Profile: "approved", Keys: []string{"private-ref", "unused-ref"}, ExpiresAt: "2026-12-31T20:00:01+08:00"},
		{Profile: "expired", Keys: []string{"private-ref"}, ExpiresAt: "2026-12-31T20:00:00+08:00"},
		{Profile: "extra-ref", Keys: []string{"private-ref"}, ExpiresAt: "2026-12-31T20:00:01+08:00"},
		{Profile: "empty", Keys: []string{"private-ref"}, ExpiresAt: "2026-12-31T20:00:00+08:00"},
	})
	if err != nil {
		t.Fatal(err)
	}
	inventory := exemptions.Inventory(profiles, now)
	for status, want := range map[CredentialEnvStatus]int{
		CredentialEnvApprovedActive: 1, CredentialEnvExpired: 1, CredentialEnvUnapproved: 2,
	} {
		if got := inventory.Count(status); got != want {
			t.Errorf("count for %q = %d, want %d", status, got, want)
		}
	}

	var output bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	inventory.Log(context.Background(), logger)
	lines := strings.Split(strings.TrimSpace(output.String()), "\n")
	wantEvents := []map[string]any{
		{"msg": "credential_env_in_use", "profile": "approved", "status": "approved_active", "key_count": float64(1), "level": "WARN"},
		{"msg": "credential_env_in_use", "profile": "expired", "status": "expired", "key_count": float64(1), "level": "ERROR"},
		{"msg": "credential_env_in_use", "profile": "extra-ref", "status": "unapproved", "key_count": float64(2), "level": "ERROR"},
		{"msg": "credential_env_in_use", "profile": "no-approval", "status": "unapproved", "key_count": float64(1), "level": "ERROR"},
	}
	if len(lines) != len(wantEvents) {
		t.Fatalf("got %d log events, want %d", len(lines), len(wantEvents))
	}
	for i, line := range lines {
		var event map[string]any
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			t.Fatalf("event %d is not valid JSON", i)
		}
		delete(event, "time")
		if !reflect.DeepEqual(event, wantEvents[i]) {
			t.Errorf("event %d differs from the redacted event with fields %v", i, wantEvents[i])
		}
	}
	for _, forbidden := range []string{"private-ref", "unused-ref", "FIXTURE_CREDENTIAL_ENV_NAME", "fixture-secret-value"} {
		if strings.Contains(output.String(), forbidden) {
			t.Error("log contains a credential reference, environment variable name, or environment variable value")
		}
	}
	output.Reset()
	exemptions.Inventory(map[string]Profile{"empty": profiles["empty"], "nil": profiles["nil"]}, now).Log(context.Background(), logger)
	if output.Len() != 0 {
		t.Fatal("empty CredentialEnv should produce no events")
	}
}

func TestCredentialEnvExemptionsRejectInvalidEntries(t *testing.T) {
	valid := CredentialEnvExemption{Profile: "existing", Keys: []string{"ref"}, ExpiresAt: "2027-01-01T00:00:00Z"}
	for _, tc := range []struct {
		name  string
		entry CredentialEnvExemption
	}{
		{"missing profile", CredentialEnvExemption{Keys: valid.Keys, ExpiresAt: valid.ExpiresAt}},
		{"duplicate profile", valid},
		{"missing keys", CredentialEnvExemption{Profile: "other", ExpiresAt: valid.ExpiresAt}},
		{"empty key", CredentialEnvExemption{Profile: "other", Keys: []string{""}, ExpiresAt: valid.ExpiresAt}},
		{"duplicate key", CredentialEnvExemption{Profile: "other", Keys: []string{"ref", "ref"}, ExpiresAt: valid.ExpiresAt}},
		{"malformed expiry", CredentialEnvExemption{Profile: "other", Keys: valid.Keys, ExpiresAt: "fixture-secret-value"}},
		{"out-of-range zone", CredentialEnvExemption{Profile: "other", Keys: valid.Keys, ExpiresAt: "2027-01-01T00:00:00+24:00"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exemptions, err := NewCredentialEnvExemptions([]CredentialEnvExemption{valid, tc.entry})
			if err == nil {
				t.Fatal("invalid exemption accepted")
			}
			if strings.Contains(err.Error(), "fixture-secret-value") {
				t.Fatal("invalid exemption error exposed input")
			}
			profiles := map[string]Profile{"existing": {CredentialEnv: map[string]string{"ref": "ENV_NAME"}}}
			if exemptions.Inventory(profiles, time.Time{}).Count(CredentialEnvUnapproved) != 1 {
				t.Fatal("invalid exemption list left a partial approval")
			}
		})
	}
}

func TestCredentialEnvMetrics(t *testing.T) {
	t.Setenv("FIXTURE_CREDENTIAL_ENV_NAME", "fixture-secret-value")
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	exemptions, err := NewCredentialEnvExemptions([]CredentialEnvExemption{
		{Profile: "profile-0", Keys: []string{"credential-ref-0"}, ExpiresAt: "2027-01-01T00:00:00Z"},
		{Profile: "profile-1", Keys: []string{"credential-ref-1"}, ExpiresAt: "2026-12-31T00:00:00Z"},
	})
	if err != nil {
		t.Fatal(err)
	}
	profiles := make(map[string]Profile)
	for i := range 100 {
		profiles[fmt.Sprintf("profile-%d", i)] = Profile{
			CredentialEnv: map[string]string{fmt.Sprintf("credential-ref-%d", i): "FIXTURE_CREDENTIAL_ENV_NAME"},
		}
	}
	metrics := NewCredentialEnvMetrics()
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(metrics)
	check := func(gauge, counter [3]int) {
		t.Helper()
		// Full exposition comparison limits both instruments to these three
		// series and excludes all profile, ref, and environment data.
		want := fmt.Sprintf(`
# HELP vela_credential_env_in_use_total Actor profile uses of credentialEnv observed across configuration loads, by status.
# TYPE vela_credential_env_in_use_total counter
vela_credential_env_in_use_total{status="approved_active"} %d
vela_credential_env_in_use_total{status="expired"} %d
vela_credential_env_in_use_total{status="unapproved"} %d
# HELP vela_credential_env_profiles Actor profiles using credentialEnv in the latest configuration, by status.
# TYPE vela_credential_env_profiles gauge
vela_credential_env_profiles{status="approved_active"} %d
vela_credential_env_profiles{status="expired"} %d
vela_credential_env_profiles{status="unapproved"} %d
`, counter[0], counter[1], counter[2], gauge[0], gauge[1], gauge[2])
		if err := testutil.GatherAndCompare(registry, strings.NewReader(want)); err != nil {
			t.Error("metric exposition differs from the expected redacted counters and gauges")
		}
	}
	check([3]int{}, [3]int{})
	inventory := exemptions.Inventory(profiles, now)
	metrics.Observe(inventory)
	check([3]int{1, 1, 98}, [3]int{1, 1, 98})
	metrics.Observe(inventory)
	check([3]int{1, 1, 98}, [3]int{2, 2, 196})
	metrics.Observe(exemptions.Inventory(nil, now))
	check([3]int{}, [3]int{2, 2, 196})
}
