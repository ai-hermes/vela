package migrations

import "embed"

// Initial is the complete idempotent control-plane schema.
//
//go:embed 001_initial.sql
var Initial string

//go:embed *.sql
var Files embed.FS

// FileNames is the ordered migration list applied by the migrator. It must
// match the embedded *.sql files one-to-one and its length must equal Version.
var FileNames = []string{
	"001_initial.sql",
	"002_registry.sql",
	"003_pinned_routes.sql",
	"004_aggregate_id.sql",
	"005_drop_legacy.sql",
	"006_dispatch_retry.sql",
	"007_request_notify.sql",
	"008_dedicated_actors.sql",
	"009_dedicated_phase2.sql",
	"010_console_sessions.sql",
	"011_dedicated_phase3.sql",
	"012_agent_harness_adapter.sql",
	"013_harness_adapter_names.sql",
	"014_request_waits.sql",
	"015_cancel_retry.sql",
	"016_input_receipts.sql",
	"017_suspend_fence.sql",
	"018_agent_config_revisions.sql",
	"019_policy_hooks.sql",
	"020_artifacts.sql",
	"021_subagent_budget.sql",
	"022_callback_endpoints.sql",
	"023_callback_endpoint_due_idx.sql",
	"024_request_harvest.sql",
	"025_tool_snapshots.sql",
	"026_suspend_claim_freshness.sql",
	"027_agent_artifacts.sql",
	"028_agent_artifact_empty.sql",
	"029_request_produced_artifacts.sql",
	"030_tenant_quotas.sql",
	"031_queued_dispatch_recovery.sql",
	"032_outbox_stream_entry.sql",
	"033_emergency_kill_switch.sql",
	"034_emergency_stop_claim.sql",
	"035_emergency_stop_recovery.sql",
	"036_emergency_orphan_actors.sql",
	"037_run_budgets.sql",
	"038_audit_events.sql",
	"039_pricing.sql",
	"040_request_pricing_pins.sql",
	"041_control_runtime_privileges.sql",
	"042_request_config_pins.sql",
	"043_config_bundles.sql",
	"044_actor_config_assignments.sql",
	"045_aggregate_config_switching.sql",
	"046_config_bundle_format.sql",
	"047_config_reconciliation.sql",
	"048_dispatch_claims.sql",
	"049_config_drain_claims.sql",
	"050_audit_event_read_role.sql",
	"051_recovery_dispatch_claim.sql",
	"052_request_admitted_at.sql",
	"053_tool_audit_collection.sql",
	"054_policy_hook_tool_filter.sql",
	"055_request_tool_call_pins.sql",
	"056_tool_call_evaluations.sql",
	"057_revision_restore.sql",
	"058_config_switch_takeovers.sql",
	"059_request_rollback_notices.sql",
	"060_rollback_targeted_waits.sql",
	"061_ready_skill_license_basis.sql",
	"062_shared_config_switch_target.sql",
	"063_config_busy_windows.sql",
	"064_rollback_recovery.sql",
}

const Version = 64
