//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/migrations"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestMigration024UpgradesFromVersion23(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	resetInfrastructure(t, ctx)
	conn, err := pgx.Connect(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS vela;
CREATE TABLE IF NOT EXISTS vela.schema_migrations(version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT clock_timestamp());`); err != nil {
		t.Fatal(err)
	}
	for i, file := range migrations.FileNames[:23] {
		raw, readErr := migrations.Files.ReadFile(file)
		if readErr != nil {
			t.Fatal(readErr)
		}
		if _, err := conn.Exec(ctx, string(raw)); err != nil {
			t.Fatalf("apply %s: %v", file, err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO vela.schema_migrations(version) VALUES($1)`, i+1); err != nil {
			t.Fatal(err)
		}
	}
	agentID := uuid.New()
	bindingID := uuid.New()
	requestID := uuid.New()
	if _, err := conn.Exec(ctx, `INSERT INTO vela.tenants (id) VALUES ('integration')`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.agents (id, tenant_id, name, is_default) VALUES ($1, 'integration', 'legacy', true)`, agentID); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.actor_bindings
		(id, tenant_id, agent_id, cluster_id, atespace, actor_name, actor_uid, harness_id, credential_ref)
		VALUES ($1, 'integration', $2, 'substrate', 'test', 'actor-1', 'uid-1', 'test:test/actor-1', 'vela')`, bindingID, agentID); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO vela.agent_requests
		(id, tenant_id, harness_id, request_id, prompt, prompt_hash, status, agent_id, binding_id)
		VALUES ($1, 'integration', 'test:test/actor-1', 'legacy-request', 'hello', 'hash', 'queued', $2, $3)`,
		requestID, agentID, bindingID); err != nil {
		t.Fatal(err)
	}
	db, err := store.Open(ctx, testDatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Migrate(ctx); err != nil {
		t.Fatalf("upgrade to 024: %v", err)
	}
	if err := db.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}
	var version int
	if err := conn.QueryRow(ctx, `SELECT max(version) FROM vela.schema_migrations`).Scan(&version); err != nil || version != migrations.Version {
		t.Fatalf("schema version = %d err=%v, want %d", version, err, migrations.Version)
	}
	var charged int64
	if err := conn.QueryRow(ctx, `SELECT quota_charged_tokens FROM vela.agent_requests WHERE id=$1`, requestID).Scan(&charged); err != nil {
		t.Fatal(err)
	}
	if charged != 0 {
		t.Fatalf("existing request quota_charged_tokens = %d, want 0", charged)
	}
	var table *string
	if err := conn.QueryRow(ctx, `SELECT to_regclass('vela.tenant_quotas')::text`).Scan(&table); err != nil {
		t.Fatal(err)
	}
	if table == nil {
		t.Fatal("tenant_quotas was not created by upgrade")
	}
}
