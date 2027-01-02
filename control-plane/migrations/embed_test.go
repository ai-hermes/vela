package migrations

import (
	"sort"
	"strings"
	"testing"
)

func TestMigrationFileListMatchesEmbeddedSQL(t *testing.T) {
	entries, err := Files.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	embedded := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		embedded = append(embedded, entry.Name())
	}
	sort.Strings(embedded)
	if len(FileNames) != Version {
		t.Fatalf("len(FileNames) = %d, migrations.Version = %d", len(FileNames), Version)
	}
	if len(embedded) != Version {
		t.Fatalf("embedded *.sql count = %d, migrations.Version = %d", len(embedded), Version)
	}
	if len(FileNames) != len(embedded) {
		t.Fatalf("FileNames count = %d, embedded count = %d", len(FileNames), len(embedded))
	}
	for i, name := range FileNames {
		if embedded[i] != name {
			t.Fatalf("FileNames[%d] = %q, embedded[%d] = %q", i, name, i, embedded[i])
		}
		if _, err := Files.ReadFile(name); err != nil {
			t.Fatalf("FileNames[%d] %q is not embedded: %v", i, name, err)
		}
	}
	if Version != 64 || FileNames[42] != "043_config_bundles.sql" ||
		FileNames[43] != "044_actor_config_assignments.sql" ||
		FileNames[44] != "045_aggregate_config_switching.sql" ||
		FileNames[45] != "046_config_bundle_format.sql" || FileNames[46] != "047_config_reconciliation.sql" ||
		FileNames[47] != "048_dispatch_claims.sql" ||
		FileNames[48] != "049_config_drain_claims.sql" ||
		FileNames[49] != "050_audit_event_read_role.sql" ||
		FileNames[50] != "051_recovery_dispatch_claim.sql" ||
		FileNames[51] != "052_request_admitted_at.sql" ||
		FileNames[52] != "053_tool_audit_collection.sql" ||
		FileNames[53] != "054_policy_hook_tool_filter.sql" ||
		FileNames[54] != "055_request_tool_call_pins.sql" ||
		FileNames[55] != "056_tool_call_evaluations.sql" ||
		FileNames[56] != "057_revision_restore.sql" ||
		FileNames[57] != "058_config_switch_takeovers.sql" ||
		FileNames[58] != "059_request_rollback_notices.sql" ||
		FileNames[59] != "060_rollback_targeted_waits.sql" ||
		FileNames[60] != "061_ready_skill_license_basis.sql" ||
		FileNames[61] != "062_shared_config_switch_target.sql" ||
		FileNames[62] != "063_config_busy_windows.sql" ||
		FileNames[63] != "064_rollback_recovery.sql" {
		t.Fatalf("unexpected migration version/list tail: %d %q", Version, FileNames[42:])
	}
}
