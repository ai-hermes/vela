//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"golang.org/x/sync/errgroup"
)

func TestAuditOutboxAndChain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	resetInfrastructure(t, ctx)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	admin, err := pgx.Connect(ctx, testDatabaseURL)
	check(err)
	defer admin.Close(context.Background())
	exec := func(sql string) {
		t.Helper()
		_, err := admin.Exec(ctx, sql)
		check(err)
	}
	exec(`CREATE ROLE vela_control_runtime NOLOGIN NOSUPERUSER;
		CREATE ROLE audit_test_dml NOLOGIN NOSUPERUSER;`)
	defer func() {
		_, err := admin.Exec(context.Background(), `DROP OWNED BY vela_control_runtime, audit_test_dml;
			DROP ROLE vela_control_runtime, audit_test_dml;`)
		check(err)
	}()
	db, err := store.Open(ctx, testDatabaseURL)
	check(err)
	defer db.Close()
	check(db.Migrate(ctx))
	exec(`GRANT USAGE ON SCHEMA vela TO vela_control_runtime, audit_test_dml;
		GRANT INSERT ON vela.tenants TO vela_control_runtime;
		GRANT SELECT, UPDATE, DELETE, TRUNCATE ON vela.audit_events TO audit_test_dml;`)
	runtimeURL, err := url.Parse(testDatabaseURL)
	check(err)
	runtimeURL.RawQuery = runtimeURL.Query().Encode() + "&role=vela_control_runtime"
	runtimeConn, err := pgx.Connect(ctx, runtimeURL.String())
	check(err)
	defer runtimeConn.Close(context.Background())
	runtimeStore, err := store.Open(ctx, runtimeURL.String())
	check(err)
	defer runtimeStore.Close()
	if privileged, err := runtimeStore.AuditStorePrivilegedRuntime(ctx); err != nil || privileged {
		t.Fatalf("runtime audit privilege check: want false, got %t, err=%v", privileged, err)
	}
	if privileged, err := db.AuditStorePrivilegedRuntime(ctx); err != nil || !privileged {
		t.Fatalf("superuser audit privilege check: want true, got %t, err=%v", privileged, err)
	}
	tenantA, tenantB := "committed", "other"
	enqueue := func(source string, tenant *string, withBusinessWrite bool) {
		t.Helper()
		tx, err := runtimeConn.Begin(ctx)
		check(err)
		defer tx.Rollback(context.Background())
		if withBusinessWrite {
			_, err := tx.Exec(ctx, "INSERT INTO vela.tenants (id) VALUES ($1)", source)
			check(err)
		}
		check(store.EnqueueAuditEvent(ctx, tx, source, store.AuditEvent{
			TenantID: tenant, Event: "audit.test", Actor: "system", Result: "success",
		}))
		if source == "rolled-back" {
			check(tx.Rollback(ctx))
		} else {
			check(tx.Commit(ctx))
		}
	}
	enqueue("rolled-back", &tenantA, true)
	enqueue("committed", &tenantA, true)
	var businessRows, pendingRows, chainRows int
	check(admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM vela.tenants),
		(SELECT count(*) FROM vela.audit_outbox), (SELECT count(*) FROM vela.audit_events)`).Scan(&businessRows, &pendingRows, &chainRows))
	if businessRows != 1 || pendingRows != 1 || chainRows != 0 {
		t.Fatalf("paused consumer: business=%d outbox=%d chain=%d", businessRows, pendingRows, chainRows)
	}
	exec(`ALTER TABLE vela.audit_events ADD CONSTRAINT audit_test_commit FOREIGN KEY (id)
		REFERENCES vela.agents DEFERRABLE INITIALLY DEFERRED`)
	var pgErr *pgconn.PgError
	if n, err := runtimeStore.AppendPendingAuditEvents(ctx, 1); n != 0 || !errors.As(err, &pgErr) || pgErr.Code != "23503" {
		t.Fatalf("failed commit: appended=%d err=%v", n, err)
	}
	pending, age, err := runtimeStore.AuditOutboxBacklog(ctx)
	if err != nil || pending != 1 || age <= 0 {
		t.Fatalf("failed commit backlog: pending=%d age=%f err=%v", pending, age, err)
	}
	exec("ALTER TABLE vela.audit_events DROP CONSTRAINT audit_test_commit")
	tenants := []*string{&tenantA, &tenantB, nil}
	for i := range 24 {
		enqueue(fmt.Sprint(i), tenants[i%len(tenants)], false)
	}
	enqueue("committed", &tenantA, false)
	var workers errgroup.Group
	for range 6 {
		workers.Go(func() error {
			_, err := runtimeStore.AppendPendingAuditEvents(ctx, 30)
			return err
		})
	}
	check(workers.Wait())
	enqueue("committed", &tenantA, false)
	if n, err := runtimeStore.AppendPendingAuditEvents(ctx, 1); n != 0 || err != nil {
		t.Fatalf("replay appended=%d err=%v", n, err)
	}
	var chains, invalidLinks int
	check(admin.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE prev_hash <> expected), (SELECT count(*) FROM vela.audit_chain_heads)
		FROM (SELECT prev_hash, lag(hash, 1, decode(repeat('00', 32), 'hex')) OVER
			(PARTITION BY tenant_id ORDER BY created_at) AS expected FROM vela.audit_events) e`).Scan(&chainRows, &invalidLinks, &chains))
	if chainRows != 25 || invalidLinks != 0 || chains != 3 {
		t.Fatalf("audit rows=%d invalid links=%d heads=%d", chainRows, invalidLinks, chains)
	}
	exec("SET ROLE audit_test_dml")
	defer exec("RESET ROLE")
	for _, statement := range []string{
		"UPDATE vela.audit_events SET event = 'changed'", "DELETE FROM vela.audit_events", "TRUNCATE vela.audit_events",
	} {
		for conn, code := range map[*pgx.Conn]string{runtimeConn: "42501", admin: "55000"} {
			_, err := conn.Exec(ctx, statement)
			if !errors.As(err, &pgErr) || pgErr.Code != code {
				t.Errorf("%s: want SQLSTATE %s, got %v", statement, code, err)
			}
		}
	}
}
