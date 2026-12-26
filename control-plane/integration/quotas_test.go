//go:build integration

package integration

import (
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/migrations"
	"github.com/google/uuid"
)

func TestTenantQuotaMigrationObjectsAndStore(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	var version int
	if err := conn.QueryRow(ctx, `SELECT max(version) FROM vela.schema_migrations`).Scan(&version); err != nil {
		t.Fatal(err)
	}
	if migrations.Version != 30 {
		t.Fatalf("migrations.Version = %d, want 30", migrations.Version)
	}
	if version != migrations.Version {
		t.Fatalf("schema version = %d, want %d", version, migrations.Version)
	}
	for _, object := range []string{"vela.tenant_quotas", "vela.tenant_token_usage"} {
		var name *string
		if err := conn.QueryRow(ctx, `SELECT to_regclass($1)::text`, object).Scan(&name); err != nil {
			t.Fatal(err)
		}
		if name == nil || *name == "" {
			t.Fatalf("%s was not created", object)
		}
	}
	var dataType string
	if err := conn.QueryRow(ctx, `SELECT data_type FROM information_schema.columns
		WHERE table_schema='vela' AND table_name='agent_requests' AND column_name='quota_charged_tokens'`).
		Scan(&dataType); err != nil {
		t.Fatal(err)
	}
	if dataType != "bigint" {
		t.Fatalf("quota_charged_tokens data type = %q, want bigint", dataType)
	}
	var indexCount int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM pg_indexes
		WHERE schemaname='vela' AND indexname IN ('agent_requests_tenant_created_idx', 'agent_requests_tenant_active_idx')`).
		Scan(&indexCount); err != nil {
		t.Fatal(err)
	}
	if indexCount != 2 {
		t.Fatalf("quota indexes = %d, want 2", indexCount)
	}
	var activeIndexDef string
	if err := conn.QueryRow(ctx, `SELECT indexdef FROM pg_indexes
		WHERE schemaname='vela' AND indexname='agent_requests_tenant_active_idx'`).Scan(&activeIndexDef); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(activeIndexDef, "WHERE") || !strings.Contains(activeIndexDef, "status") {
		t.Fatalf("active index is not partial: %s", activeIndexDef)
	}

	quota, err := db.TenantQuota(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	if quota.Effective != (domain.TenantQuotaLimits{MaxConcurrent: 16, RPM: 60, DailyTokens: 10_000_000}) {
		t.Fatalf("default effective = %+v", quota.Effective)
	}
	if quota.Overrides != (domain.TenantQuotaOverrides{}) {
		t.Fatalf("default overrides = %+v", quota.Overrides)
	}
	if quota.Usage.Concurrent != 0 || quota.Usage.RPM != 0 || quota.Usage.DailyTokens != 0 {
		t.Fatalf("initial usage = %+v", quota.Usage)
	}
	var dbDay string
	if err := conn.QueryRow(ctx, `SELECT to_char((now() AT TIME ZONE 'UTC')::date, 'YYYY-MM-DD')`).Scan(&dbDay); err != nil {
		t.Fatal(err)
	}
	if quota.Usage.Day != dbDay {
		t.Fatalf("usage day = %q, want DB UTC day %q", quota.Usage.Day, dbDay)
	}

	updated, err := db.UpdateTenantQuota(ctx, "integration", domain.TenantQuotaPatch{
		MaxConcurrent: domain.TenantQuotaOverridePatch{Set: true, Value: int64Ptr(5)},
		DailyTokens:   domain.TenantQuotaOverridePatch{Set: true, Value: int64Ptr(123)},
	}, "admin-test")
	if err != nil {
		t.Fatal(err)
	}
	if updated.Overrides.MaxConcurrent == nil || *updated.Overrides.MaxConcurrent != 5 {
		t.Fatalf("maxConcurrent override = %+v", updated.Overrides.MaxConcurrent)
	}
	if updated.Overrides.RPM != nil {
		t.Fatalf("rpm override = %+v, want nil", updated.Overrides.RPM)
	}
	if updated.Effective != (domain.TenantQuotaLimits{MaxConcurrent: 5, RPM: 60, DailyTokens: 123}) {
		t.Fatalf("effective after update = %+v", updated.Effective)
	}
	var updatedBy string
	if err := conn.QueryRow(ctx, `SELECT updated_by FROM vela.tenant_quotas WHERE tenant_id='integration'`).Scan(&updatedBy); err != nil {
		t.Fatal(err)
	}
	if updatedBy != "admin-test" {
		t.Fatalf("updated_by = %q", updatedBy)
	}

	// An explicit JSON null must bind a real SQL NULL, not the integer 0.
	updated, err = db.UpdateTenantQuota(ctx, "integration", domain.TenantQuotaPatch{
		MaxConcurrent: domain.TenantQuotaOverridePatch{Set: true},
	}, "admin-test")
	if err != nil {
		t.Fatal(err)
	}
	if updated.Overrides.MaxConcurrent != nil {
		t.Fatalf("maxConcurrent after null reset = %+v, want nil", updated.Overrides.MaxConcurrent)
	}
	var isNull bool
	if err := conn.QueryRow(ctx,
		`SELECT max_concurrent IS NULL FROM vela.tenant_quotas WHERE tenant_id='integration'`).Scan(&isNull); err != nil {
		t.Fatal(err)
	}
	if !isNull {
		t.Fatal("explicit null override did not persist as SQL NULL")
	}
	if updated.Effective.MaxConcurrent != 16 {
		t.Fatalf("effective maxConcurrent after reset = %d, want global default", updated.Effective.MaxConcurrent)
	}

	// An empty patch leaves every override unchanged.
	updated, err = db.UpdateTenantQuota(ctx, "integration", domain.TenantQuotaPatch{}, "admin-test")
	if err != nil {
		t.Fatal(err)
	}
	if updated.Overrides.MaxConcurrent != nil || updated.Overrides.DailyTokens == nil || *updated.Overrides.DailyTokens != 123 {
		t.Fatalf("overrides after empty patch = %+v", updated.Overrides)
	}
}

func TestTenantQuotaUsageCountsWaitingAndDBClockWindow(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	agentID, err := db.DefaultAgent(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx,
		`UPDATE vela.agent_requests SET created_at = '2000-01-01T00:00:00Z'::timestamptz WHERE tenant_id='integration'`); err != nil {
		t.Fatal(err)
	}
	create := func(name string) uuid.UUID {
		t.Helper()
		request, created, err := db.CreateRequest(ctx, "integration", agentID, name, "default", "hello")
		if err != nil || !created {
			t.Fatalf("create %s: created=%v err=%v", name, created, err)
		}
		return request.ID
	}
	create("quota-r1")       // queued now: concurrent + rpm
	r2 := create("quota-r2") // admitted with NULL runtime_state: concurrent only
	r3 := create("quota-r3") // admitted interrupted: excluded
	r4 := create("quota-r4") // completed: excluded
	r5 := create("quota-r5") // queued in the future: concurrent only
	r6 := create("quota-r6") // queued 30s ago: concurrent + rpm
	statements := []struct {
		sql  string
		args []any
	}{
		{`UPDATE vela.agent_requests SET status='admitted', runtime_state=NULL WHERE id=$1`, []any{r2}},
		{`UPDATE vela.agent_requests SET status='admitted', runtime_state='interrupted' WHERE id=$1`, []any{r3}},
		{`UPDATE vela.agent_requests SET status='completed' WHERE id=$1`, []any{r4}},
		{`UPDATE vela.agent_requests SET created_at = now() - interval '120 seconds' WHERE id = ANY($1::uuid[])`, []any{[]uuid.UUID{r2, r3, r4}}},
		{`UPDATE vela.agent_requests SET created_at = now() + interval '10 seconds' WHERE id=$1`, []any{r5}},
		{`UPDATE vela.agent_requests SET created_at = now() - interval '30 seconds' WHERE id=$1`, []any{r6}},
	}
	for _, statement := range statements {
		if _, err := conn.Exec(ctx, statement.sql, statement.args...); err != nil {
			t.Fatalf("%s: %v", statement.sql, err)
		}
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.tenant_token_usage (tenant_id, day, used_tokens)
		VALUES ('integration', (now() AT TIME ZONE 'UTC')::date, 1234),
		       ('integration', (now() AT TIME ZONE 'UTC')::date - 1, 9999)`); err != nil {
		t.Fatal(err)
	}
	quota, err := db.TenantQuota(ctx, "integration")
	if err != nil {
		t.Fatal(err)
	}
	if quota.Usage.Concurrent != 4 {
		t.Fatalf("concurrent = %d, want 4 (r1 queued, r2 admitted NULL runtime_state, r5 future, r6 30s ago)", quota.Usage.Concurrent)
	}
	if quota.Usage.RPM != 2 {
		t.Fatalf("rpm = %d, want 2 (r1 now, r6 30s ago)", quota.Usage.RPM)
	}
	if quota.Usage.DailyTokens != 1234 {
		t.Fatalf("daily tokens = %d, want 1234 from today's ledger row", quota.Usage.DailyTokens)
	}
}
