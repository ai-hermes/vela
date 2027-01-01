//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/configbundle"
	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/migrations"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

func TestControlPlaneDatabaseRoles(t *testing.T) {
	for _, priorVersion := range []int{0, 38, 39, 40, 42, 43, 44, 45} {
		scenario := "fresh"
		if priorVersion != 0 {
			scenario = fmt.Sprintf("upgrade_from_%03d", priorVersion)
		}
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			resetInfrastructure(t, ctx)

			check := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			exec := func(conn *pgx.Conn, sql string, args ...any) {
				t.Helper()
				_, err := conn.Exec(ctx, sql, args...)
				check(err)
			}

			admin, err := pgx.Connect(ctx, testDatabaseURL)
			check(err)
			defer admin.Close(context.Background())
			migrationURL := testDatabaseLogin(t, ctx, admin, "vela_control_migrate")
			runtimeURL := testDatabaseLogin(t, ctx, admin, "vela_control_app")
			defer func() {
				for _, query := range []string{
					"DROP SCHEMA IF EXISTS vela CASCADE",
					"DROP OWNED BY vela_control_app, vela_control_runtime, vela_control_migrate",
					"DROP ROLE IF EXISTS vela_control_app, vela_control_runtime, vela_control_migrate",
				} {
					if _, err := admin.Exec(context.Background(), query); err != nil {
						t.Error(err)
					}
				}
			}()
			database := pgx.Identifier{admin.Config().Database}.Sanitize()
			exec(admin, "GRANT CONNECT, CREATE ON DATABASE "+database+" TO vela_control_migrate")
			exec(admin, "GRANT CONNECT ON DATABASE "+database+" TO vela_control_app")

			migrationConn, err := pgx.Connect(ctx, migrationURL)
			check(err)
			defer migrationConn.Close(context.Background())
			grantRuntime := func() {
				exec(admin, `CREATE ROLE vela_control_runtime NOLOGIN;
					GRANT vela_control_runtime TO vela_control_app WITH INHERIT TRUE, SET FALSE`)
			}
			if priorVersion >= 42 {
				grantRuntime()
			}
			if priorVersion != 0 {
				exec(migrationConn, `CREATE SCHEMA vela;
					CREATE TABLE vela.schema_migrations (version integer PRIMARY KEY,
						applied_at timestamptz NOT NULL DEFAULT clock_timestamp())`)
				for i, file := range migrations.FileNames[:priorVersion] {
					sql, err := migrations.Files.ReadFile(file)
					check(err)
					exec(migrationConn, string(sql))
					exec(migrationConn, "INSERT INTO vela.schema_migrations(version) VALUES ($1)", i+1)
				}
			}
			if priorVersion < 42 {
				grantRuntime()
			}
			if priorVersion >= 44 {
				var allowed bool
				check(migrationConn.QueryRow(ctx, `SELECT has_column_privilege('vela_control_runtime', 'vela.config_bundles', 'layer_diff_id', 'UPDATE')`).Scan(&allowed))
				if allowed {
					t.Fatal("runtime could update layer_diff_id before migration 046")
				}
				exec(migrationConn, "INSERT INTO vela.tenants (id) VALUES ('pre-046')")
				exec(migrationConn, `INSERT INTO vela.config_bundles (tenant_id, config_digest, schema_version, content_key,
					status, layer_diff_id, layer_blob_digest, registry_repository, manifest_digest, size_bytes)
					VALUES ('pre-046', 'config', 1, 'legacy', 'ready', 'diff-v1', 'blob-v1', 'old-repo', 'manifest-v1', 256)`)
				exec(migrationConn, `INSERT INTO vela.config_bundles (tenant_id, config_digest, schema_version, content_key,
					status, layer_diff_id, lease_owner, lease_expires_at, attempts)
					VALUES ('pre-046', 'building-config', 1, 'legacy-building', 'building', 'diff-v1',
						'worker', clock_timestamp() + interval '1 minute', 1)`)
			}
			if priorVersion == 43 {
				exec(migrationConn, "INSERT INTO vela.tenants (id) VALUES ('pre-044')")
				exec(migrationConn, `INSERT INTO vela.config_bundles
					(tenant_id, config_digest, schema_version, content_key, status, layer_diff_id)
					VALUES ('pre-044', 'config', 1, 'pre-044', 'ready', 'diff')`)
			}
			migrationStore, err := store.Open(ctx, migrationURL)
			check(err)
			defer migrationStore.Close()
			check(migrationStore.Migrate(ctx))
			check(migrationStore.Migrate(ctx))
			exec(migrationConn, "CREATE TABLE vela.runtime_privilege_probe (id bigint GENERATED ALWAYS AS IDENTITY)")

			runtimeStore, err := store.Open(ctx, runtimeURL)
			check(err)
			defer runtimeStore.Close()
			check(runtimeStore.CheckSchema(ctx))
			if privileged, err := runtimeStore.AuditStorePrivilegedRuntime(ctx); err != nil || privileged {
				t.Fatalf("startup audit privilege check: privileged=%t err=%v", privileged, err)
			}

			runtimeConn, err := pgx.Connect(ctx, runtimeURL)
			check(err)
			defer runtimeConn.Close(context.Background())
			assertRuntimeDatabaseGrants(t, ctx, runtimeConn)
			if priorVersion >= 44 {
				testConfigBundleFormat(t, ctx, runtimeStore)
			}
			if priorVersion == 43 {
				var status, diffID string
				check(runtimeConn.QueryRow(ctx, `SELECT status, layer_diff_id FROM vela.config_bundles
					WHERE tenant_id = 'pre-044' AND content_key = 'pre-044'`).Scan(&status, &diffID))
				if status != "ready" || diffID != "diff" {
					t.Fatalf("pre-044 bundle after upgrade: status=%q diffID=%q", status, diffID)
				}
			}
			bootstrap := testBootstrap()[0]
			exec(runtimeConn, "INSERT INTO vela.tenants (id) VALUES ($1)", bootstrap.TenantID)
			testConfigBundleTransitions(t, ctx, runtimeStore, runtimeURL, migrationConn, bootstrap.TenantID)
			agent, err := runtimeStore.RegisterAgent(ctx, bootstrap.TenantID, bootstrap.Registration, bootstrap.Binding)
			check(err)
			const actorUID = "roles-assignment-uid"
			insertDedicatedBinding(t, ctx, runtimeConn, agent.Agent.ID, "roles-assignment", actorUID, "active")
			key := store.AssignmentKey{ActorUID: actorUID}
			check(runtimeConn.QueryRow(ctx, "SELECT id FROM vela.actor_bindings WHERE actor_uid = $1", actorUID).Scan(&key.BindingID))
			_, err = runtimeStore.EnsureActorConfigAssignment(ctx, key)
			check(err)
			claimed, err := runtimeStore.ClaimActorConfigAssignment(ctx, key, "role-test", time.Minute)
			check(err)
			if claimed.LeaseOwner == nil || *claimed.LeaseOwner != "role-test" {
				t.Fatalf("assignment lease owner = %v, want role-test", claimed.LeaseOwner)
			}
			seed, err := runtimeStore.CurrentPricing(ctx)
			check(err)
			revision, err := runtimeStore.CreateConfigRevision(ctx, bootstrap.TenantID, agent.Agent.ID, "token-only",
				[]byte(`{"runBudget":{"maxTokens":100}}`), "role-test", false)
			check(err)
			activateBudgetTestRevision(t, ctx, runtimeConn, agent.Agent.ID, "token-only")
			setConfigGateFixture(t, ctx, runtimeConn, agent.Binding.ID, "verify")
			request, created, err := runtimeStore.CreateRequest(ctx, bootstrap.TenantID, agent.Agent.ID, "role-test", "default", "hello")
			if err != nil || !created {
				t.Fatalf("create request as runtime login: created=%t err=%v", created, err)
			}
			got, err := runtimeStore.GetRequest(ctx, bootstrap.TenantID, request.ID)
			if err != nil || got.Status != "queued" {
				t.Fatalf("read request as runtime login: status=%q err=%v", got.Status, err)
			}
			assertRequestPricingPin(t, ctx, runtimeStore, request.ID, seed)
			assertConfigPin(t, ctx, runtimeStore, request.ID, revision)
			_, err = runtimeStore.SetAgentEnabled(ctx, bootstrap.TenantID, agent.Agent.ID, false)
			check(err)

			const table = `{"providers":{"p":{"m":{"inputNanoUsdPerMillion":0,"outputNanoUsdPerMillion":1}}},"schemaVersion":1}`
			published, err := runtimeStore.PublishPricing(ctx, []byte(table), seed.Version, "role-test")
			check(err)
			current, err := runtimeStore.CurrentPricing(ctx)
			check(err)
			if current.Version == seed.Version || current.Version != published.Version ||
				current.Digest != published.Digest || string(current.Canonical) != table {
				t.Fatalf("current pricing after publication = %+v, want %+v", current, published)
			}

			tx, err := runtimeConn.Begin(ctx)
			check(err)
			defer tx.Rollback(context.Background())
			check(store.EnqueueAuditEvent(ctx, tx, "roles-test", store.AuditEvent{
				TenantID: &bootstrap.TenantID, Event: "audit.test", Actor: "system", Result: "success",
			}))
			otherTenant := "audit-other"
			check(store.EnqueueAuditEvent(ctx, tx, "roles-test-other", store.AuditEvent{
				TenantID: &otherTenant, Event: "audit.test", Actor: "system", Result: "success",
			}))
			check(tx.Commit(ctx))
			if n, err := runtimeStore.AppendPendingAuditEvents(ctx, 4); err != nil || n != 3 {
				t.Fatalf("append using audit functions: appended=%d err=%v", n, err)
			}
			var visible int
			check(runtimeConn.QueryRow(ctx, "SELECT count(id) FROM vela.audit_events").Scan(&visible))
			if visible != 0 {
				t.Fatalf("unscoped runtime read saw %d audit events", visible)
			}
			check(pgx.BeginTxFunc(ctx, runtimeConn, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, "SELECT set_config('vela.audit_tenant_id', $1, true)", bootstrap.TenantID)
				check(err)
				var scopedTenant string
				err = tx.QueryRow(ctx, "SELECT count(id), min(tenant_id) FROM vela.audit_events").Scan(&visible, &scopedTenant)
				check(err)
				if visible != 1 || scopedTenant != bootstrap.TenantID {
					t.Fatalf("scoped runtime read saw %d audit events with tenant %q", visible, scopedTenant)
				}
				return nil
			}))
			check(runtimeConn.QueryRow(ctx, "SELECT count(id) FROM vela.audit_events").Scan(&visible))
			if visible != 0 {
				t.Fatalf("runtime read after commit saw %d audit events", visible)
			}
			var migrationOwnedFunctions int
			check(admin.QueryRow(ctx, `SELECT count(*) FROM pg_proc
				WHERE oid IN ('vela.claim_audit_event()'::regprocedure,
					'vela.finish_audit_event(text,timestamptz,bytea,bytea)'::regprocedure)
				AND prosecdef AND proowner = 'vela_control_migrate'::regrole`).Scan(&migrationOwnedFunctions))
			if migrationOwnedFunctions != 2 {
				t.Fatalf("migration-owned SECURITY DEFINER audit functions = %d, want 2", migrationOwnedFunctions)
			}

			var probeID int64
			check(runtimeConn.QueryRow(ctx, "INSERT INTO vela.runtime_privilege_probe DEFAULT VALUES RETURNING id").Scan(&probeID))
			if probeID != 1 {
				t.Fatalf("probe id = %d, want 1", probeID)
			}
			for _, query := range []string{
				"SET ROLE vela_control_migrate",
				"ALTER TABLE vela.runtime_privilege_probe ADD COLUMN unexpected text",
				"CREATE TABLE vela.runtime_owned (id integer)",
				"INSERT INTO vela.schema_migrations (version) VALUES (100)",
				"SELECT * FROM vela.audit_events",
				"INSERT INTO vela.audit_events DEFAULT VALUES",
				"UPDATE vela.audit_events SET event = 'changed'",
				"DELETE FROM vela.audit_events",
				"TRUNCATE vela.audit_events",
				"DELETE FROM vela.pricing_current",
				"DELETE FROM vela.pricing_versions",
				"DELETE FROM vela.pricing_publications",
				"TRUNCATE vela.pricing_current, vela.pricing_versions, vela.pricing_publications",
				"UPDATE vela.request_pricing_pins SET version = version",
				"DELETE FROM vela.request_pricing_pins",
				"UPDATE vela.request_config_pins SET config_revision_id = config_revision_id",
				"DELETE FROM vela.request_config_pins",
				"TRUNCATE vela.request_config_pins",
				"UPDATE vela.config_bundles SET schema_version = schema_version",
				"UPDATE vela.config_bundles SET composite_manifest_digest = NULL",
				"DELETE FROM vela.config_bundles",
				"TRUNCATE vela.config_bundles",
				"DELETE FROM vela.actor_config_assignments",
				"TRUNCATE vela.actor_config_assignments",
				"UPDATE vela.runtime_privilege_probe SET id = DEFAULT",
				"DELETE FROM vela.runtime_privilege_probe",
				"TRUNCATE vela.runtime_privilege_probe",
			} {
				_, err := runtimeConn.Exec(ctx, query)
				var pgErr *pgconn.PgError
				if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
					t.Errorf("%s: want insufficient privilege, got %v", query, err)
				}
			}
		})
	}
}

func testConfigBundleTransitions(t *testing.T, ctx context.Context, db *store.Store, runtimeURL string, owner *pgx.Conn, tenant string) {
	const key = "content-key"
	check := func(got, want error) {
		t.Helper()
		if !errors.Is(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	read := func(wantStatus, wantRepo, wantError string) {
		t.Helper()
		row, err := db.UpsertConfigBundle(ctx, tenant, "config", 1, key, "diff")
		check(err, nil)
		if row.Status != wantStatus || row.LayerDiffID != "diff" || row.RegistryRepository.String != wantRepo ||
			row.LastError.String != wantError || (wantError == "retryable" && !row.RetryAt.Valid) {
			t.Fatalf("bundle = %+v, want status %s, same diffID, repository %q and error %q with backoff for retryable failures", row, wantStatus, wantRepo, wantError)
		}
	}
	read("pending", "", "")
	read("pending", "", "")
	claim := func(want error) store.ConfigBundleLease {
		t.Helper()
		lease, err := db.ClaimConfigBundle(ctx, tenant, key, "diff", "worker", time.Minute)
		check(err, want)
		return lease
	}
	first := claim(nil)
	claim(domain.ErrConfigTransition)
	check(db.RenewConfigBundle(ctx, first, time.Minute), nil)
	_, err := owner.Exec(ctx, `UPDATE vela.config_bundles SET lease_expires_at = now() WHERE content_key = $1`, key)
	check(err, nil)
	second := claim(nil)
	check(db.RenewConfigBundle(ctx, first, time.Minute), domain.ErrConfigTransition)
	check(db.FailConfigBundle(ctx, first, true), domain.ErrConfigTransition)
	check(db.FailConfigBundle(ctx, second, true), nil)
	read("pending", "", "retryable")
	claim(domain.ErrConfigTransition)
	_, err = owner.Exec(ctx, `UPDATE vela.config_bundles SET retry_at = now() WHERE content_key = $1`, key)
	check(err, nil)
	third := claim(nil)
	check(db.MarkConfigBundleReady(ctx, third, "repo", "blob", "manifest", 512), nil)
	check(db.MarkConfigBundleReady(ctx, third, "repo", "blob", "manifest", 512), nil)
	check(db.MarkConfigBundleReady(ctx, third, "new-repo", "blob", "manifest", 512), nil)
	read("ready", "repo", "")
	check(db.MarkConfigBundleReady(ctx, third, "repo", "different", "manifest", 512), domain.ErrConfigConflict)
	check(db.MarkConfigBundleStale(ctx, tenant, key, third.Attempt), nil)
	read("stale", "repo", "bundle image missing or corrupt")
	rebuild := claim(nil)
	check(db.MarkConfigBundleReady(ctx, rebuild, "new-repo", "blob", "manifest", 512), nil)
	read("ready", "new-repo", "")
	check(db.MarkConfigBundleStale(ctx, tenant, key, rebuild.Attempt), nil)
	check(db.FailConfigBundle(ctx, claim(nil), false), nil)
	read("failed", "new-repo", "permanent")
	claim(domain.ErrConfigTransition)
	other, err := store.Open(ctx, runtimeURL)
	check(err, nil)
	defer other.Close()
	_, err = other.UpsertConfigBundle(ctx, tenant, "config", 1, key, "different")
	check(err, domain.ErrConfigConflict)
	_, err = other.UpsertConfigBundle(ctx, tenant, "config", 1, "different-key", "diff")
	check(err, domain.ErrConfigConflict)
	_, err = other.UpsertConfigBundle(ctx, tenant, "config", 2, "different-key", "v2-diff")
	check(err, nil)

	const emptyDigest = "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"
	builder := configbundle.Builder{Record: db.RecordConfigBundle}
	bundle, err := builder.Build(ctx, tenant, []byte("{}"), emptyDigest, domain.ConfigMaterialization{})
	check(err, nil)
	_, err = other.UpsertConfigBundle(ctx, tenant, emptyDigest, 1, bundle.ContentKey, "different")
	check(err, domain.ErrConfigConflict)
}

func testConfigBundleFormat(t *testing.T, ctx context.Context, bundles *store.Store) {
	check := func(got, want error) {
		t.Helper()
		if !errors.Is(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	row, err := bundles.UpsertConfigBundle(ctx, "pre-046", "config", 1, "legacy", "diff-v1")
	check(err, nil)
	if row.Status != "ready" || row.LayerDiffID != "diff-v1" || row.BuilderVersion != 1 || row.SkillContentDigest.Valid ||
		row.LayerBlobDigest.String != "blob-v1" || row.RegistryRepository.String != "old-repo" ||
		row.ManifestDigest.String != "manifest-v1" || row.SizeBytes.Int64 != 256 {
		t.Fatalf("migration did not preserve the legacy ready bundle: %+v", row)
	}
	v1 := db.UpsertConfigBundleParams{TenantID: "pre-046", ConfigDigest: "config", SchemaVersion: 1, ContentKey: "legacy",
		LayerDiffID: "diff-v1", BuilderVersion: 1,
		SkillContentDigest: pgtype.Text{String: "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a", Valid: true}}
	v2 := v1
	v2.BuilderVersion, v2.LayerDiffID = 2, "diff-v2"
	_, err = bundles.RecordConfigBundle(ctx, v2)
	check(err, domain.ErrConfigConflict)
	row, err = bundles.RecordConfigBundle(ctx, v1)
	check(err, nil)
	if row.Status != "ready" || row.SkillContentDigest != v1.SkillContentDigest {
		t.Fatalf("legacy row was not pinned without changing its state: %+v", row)
	}
	drift := v2
	drift.SkillContentDigest.String = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	_, err = bundles.RecordConfigBundle(ctx, drift)
	check(err, domain.ErrConfigConflict)
	row, err = bundles.RecordConfigBundle(ctx, v2)
	check(err, nil)
	if row.Status != "stale" || row.LayerDiffID != v2.LayerDiffID || row.BuilderVersion != 2 || row.ManifestDigest.Valid ||
		row.LayerBlobDigest.Valid || row.RegistryRepository.Valid || row.SizeBytes.Valid {
		t.Fatalf("unexpected row after format advance: %+v", row)
	}
	_, err = bundles.RecordConfigBundle(ctx, v1)
	check(err, domain.ErrConfigConflict)
	_, err = bundles.ClaimConfigBundle(ctx, v1.TenantID, v1.ContentKey, v1.LayerDiffID, "old", time.Minute)
	check(err, domain.ErrConfigTransition)

	building := v1
	building.ConfigDigest, building.ContentKey = "building-config", "legacy-building"
	lease := store.ConfigBundleLease{TenantID: building.TenantID, ContentKey: building.ContentKey, Owner: "worker", Attempt: 1}
	check(bundles.RenewConfigBundle(ctx, lease, time.Minute), nil)
	row, err = bundles.RecordConfigBundle(ctx, building)
	check(err, nil)
	if row.Status != "building" || row.LeaseOwner.String != lease.Owner || row.Attempts != lease.Attempt {
		t.Fatalf("pinning the legacy bundle changed its lease: %+v", row)
	}
	building.BuilderVersion, building.LayerDiffID = v2.BuilderVersion, v2.LayerDiffID
	row, err = bundles.RecordConfigBundle(ctx, building)
	check(err, nil)
	if row.Status != "stale" || row.LeaseOwner.Valid || row.LeaseExpiresAt.Valid {
		t.Fatalf("format upgrade did not clear the legacy lease: %+v", row)
	}
	check(bundles.RenewConfigBundle(ctx, lease, time.Minute), domain.ErrConfigTransition)
	newLease, err := bundles.ClaimConfigBundle(ctx, building.TenantID, building.ContentKey, building.LayerDiffID, lease.Owner, time.Minute)
	check(err, nil)
	check(bundles.RenewConfigBundle(ctx, lease, time.Minute), domain.ErrConfigTransition)
	check(bundles.MarkConfigBundleReady(ctx, lease, "repo", "old-blob", "old-manifest", 256), domain.ErrConfigTransition)
	check(bundles.MarkConfigBundleReady(ctx, newLease, "repo", "new-blob", "new-manifest", 512), nil)
	row, err = bundles.RecordConfigBundle(ctx, building)
	check(err, nil)
	if row.Status != "ready" || row.ManifestDigest.String != "new-manifest" {
		t.Fatalf("unexpected row after new format published: %+v", row)
	}
}

func assertRuntimeDatabaseGrants(t *testing.T, ctx context.Context, conn *pgx.Conn) {
	t.Helper()
	rows, err := conn.Query(ctx, `
		WITH objects AS (
			SELECT c.oid, c.relname, c.relkind FROM pg_class c
			JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'vela'
		), business_tables AS (
			SELECT oid, relname FROM objects WHERE relkind IN ('r', 'p', 'f')
			AND relname NOT IN ('audit_events', 'audit_chain_heads', 'audit_outbox')
		), sequences AS MATERIALIZED (
			SELECT oid, relname FROM objects WHERE relkind = 'S'
		)
		SELECT format('SELECT on vela.%I', relname) FROM business_tables
		WHERE NOT has_table_privilege(oid, 'SELECT')
		UNION ALL
		SELECT format('USAGE on vela.%I', seq.relname) FROM sequences seq
		WHERE NOT has_sequence_privilege(seq.oid, 'USAGE')
		AND (
			EXISTS (
				SELECT FROM pg_depend d JOIN pg_attrdef a ON d.objid = a.oid
				JOIN business_tables t ON t.oid = a.adrelid
				WHERE d.classid = 'pg_attrdef'::regclass
				AND d.refclassid = 'pg_class'::regclass AND d.refobjid = seq.oid
			) OR EXISTS (
				SELECT FROM pg_depend d JOIN business_tables t ON t.oid = d.refobjid
				WHERE d.classid = 'pg_class'::regclass AND d.objid = seq.oid
				AND d.refclassid = 'pg_class'::regclass AND d.refobjsubid > 0 AND d.deptype = 'i'
			)
		)
		ORDER BY 1`)
	if err != nil {
		t.Fatalf("check runtime grants: %v", err)
	}
	missing, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("read missing runtime grants: %v", err)
	}
	if len(missing) != 0 {
		t.Errorf("runtime login is missing privileges: %v", missing)
	}
}

func testDatabaseLogin(t *testing.T, ctx context.Context, admin *pgx.Conn, role string) string {
	t.Helper()
	loginURL, err := url.Parse(testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	password := uuid.NewString()
	_, err = admin.Exec(ctx, fmt.Sprintf("CREATE ROLE %s LOGIN NOSUPERUSER PASSWORD '%s'",
		pgx.Identifier{role}.Sanitize(), password))
	if err != nil {
		t.Fatalf("create login %s: %v", role, err)
	}
	loginURL.User = url.UserPassword(role, password)
	return loginURL.String()
}
