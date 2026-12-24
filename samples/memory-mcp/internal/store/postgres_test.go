package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// TestPostgresStore runs only when MEMORY_TEST_DATABASE_URL points at a
// disposable PostgreSQL database. Unit tests never perform network I/O.
func TestPostgresStore(t *testing.T) {
	dsn := os.Getenv("MEMORY_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("MEMORY_TEST_DATABASE_URL not set; skipping Postgres store tests")
	}
	ctx := context.Background()
	now := time.Unix(1_800_000_000, 0).UTC()

	st, err := NewPostgres(ctx, dsn, PostgresOptions{
		MaxEntries:  100,
		MaxBytes:    1 << 20,
		AutoMigrate: true,
	})
	if err != nil {
		t.Fatalf("open postgres store: %v", err)
	}
	defer st.Close()

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	scopeA := Scope{Tenant: "pg-test-" + suffix, Agent: "agent-a", Aggregate: "agg-a"}
	scopeB := Scope{Tenant: "pg-test-" + suffix, Agent: "agent-a", Aggregate: "agg-b"}
	scopeOtherTenant := Scope{Tenant: "pg-test-other-" + suffix, Agent: "agent-a", Aggregate: "agg-a"}
	defer func() {
		_, _ = st.Purge(context.Background(), PurgeFilter{Tenant: scopeA.Tenant})
		_, _ = st.Purge(context.Background(), PurgeFilter{Tenant: scopeOtherTenant.Tenant})
	}()

	// Remember / recall / search / list.
	if _, err := st.Remember(ctx, scopeA, RememberParams{
		ID: "pg-id-1-" + suffix, Collection: "default", Text: "hello postgres", Tags: []string{"tag1"},
		ExpiresAt: now.Add(30 * 24 * time.Hour),
	}, now); err != nil {
		t.Fatalf("remember: %v", err)
	}
	if _, err := st.Remember(ctx, scopeA, RememberParams{
		ID: "pg-id-2-" + suffix, Collection: "work", Text: "work note",
		ExpiresAt: now.Add(30 * 24 * time.Hour),
	}, now.Add(time.Second)); err != nil {
		t.Fatalf("remember 2: %v", err)
	}
	entries, err := st.Recall(ctx, scopeA, RecallParams{Collection: "default", Limit: 20}, now.Add(2*time.Second))
	if err != nil || len(entries) != 1 || entries[0].Text != "hello postgres" || entries[0].Tags[0] != "tag1" {
		t.Fatalf("recall: %+v err=%v", entries, err)
	}
	search, err := st.Search(ctx, scopeA, SearchParams{Query: "POSTGRES", Collection: "default", Limit: 20}, now.Add(2*time.Second))
	if err != nil || len(search) != 1 || search[0].ID != entries[0].ID {
		t.Fatalf("search: %+v err=%v", search, err)
	}
	listed, err := st.List(ctx, scopeA, now.Add(2*time.Second))
	if err != nil || len(listed) != 2 || listed[0].Name != "default" || listed[1].Name != "work" {
		t.Fatalf("list: %+v err=%v", listed, err)
	}

	// Cross-scope isolation.
	if got, err := st.Recall(ctx, scopeB, RecallParams{Collection: "default", Limit: 20}, now.Add(2*time.Second)); err != nil || len(got) != 0 {
		t.Fatalf("scope B recalled A data: %+v err=%v", got, err)
	}
	if got, err := st.Search(ctx, scopeB, SearchParams{Query: "postgres", Collection: "default", Limit: 20}, now.Add(2*time.Second)); err != nil || len(got) != 0 {
		t.Fatalf("scope B searched A data: %+v err=%v", got, err)
	}
	if n, err := st.Forget(ctx, scopeB, ForgetParams{IDs: []string{entries[0].ID}}, now.Add(2*time.Second)); err != nil || n != 0 {
		t.Fatalf("scope B forgot A data: n=%d err=%v", n, err)
	}

	// Idempotency dedupe + conflict.
	idemParams := RememberParams{
		ID: "pg-idem-1-" + suffix, Collection: "default", Text: "idem", Tags: []string{},
		ExpiresAt: now.Add(time.Hour), IdempotencyKey: "idem-" + suffix, ContentHash: "hash-a",
	}
	first, err := st.Remember(ctx, scopeA, idemParams, now.Add(3*time.Second))
	if err != nil || first.Deduped {
		t.Fatalf("idem first: %+v err=%v", first, err)
	}
	idemParams.ID = "pg-idem-2-" + suffix
	second, err := st.Remember(ctx, scopeA, idemParams, now.Add(3*time.Second))
	if err != nil || !second.Deduped || second.Entry.ID != first.Entry.ID {
		t.Fatalf("idem dedupe: %+v err=%v", second, err)
	}
	idemParams.ContentHash = "hash-b"
	if _, err := st.Remember(ctx, scopeA, idemParams, now.Add(3*time.Second)); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected conflict, got %v", err)
	}

	// Usage and purge.
	usage, err := st.Usage(ctx, UsageFilter{Tenant: scopeA.Tenant}, now.Add(4*time.Second))
	if err != nil || usage.TotalEntries != 3 || len(usage.Scopes) != 1 {
		t.Fatalf("usage: %+v err=%v", usage, err)
	}
	purged, err := st.Purge(ctx, PurgeFilter{Tenant: scopeA.Tenant, Agent: scopeA.Agent, Aggregate: scopeA.Aggregate, Collection: "work"})
	if err != nil || purged != 1 {
		t.Fatalf("purge collection: n=%d err=%v", purged, err)
	}
	if got, _ := st.Recall(ctx, scopeA, RecallParams{Collection: "default", Limit: 20}, now.Add(5*time.Second)); len(got) != 2 {
		t.Fatalf("purge collection removed wrong rows: %+v", got)
	}

	// Forget tombstones immediately.
	if n, err := st.Forget(ctx, scopeA, ForgetParams{IDs: []string{first.Entry.ID}}, now.Add(5*time.Second)); err != nil || n != 1 {
		t.Fatalf("forget: n=%d err=%v", n, err)
	}
	if got, _ := st.Recall(ctx, scopeA, RecallParams{Collection: "default", Limit: 20}, now.Add(5*time.Second)); len(got) != 1 {
		t.Fatalf("forgotten entry visible: %+v", got)
	}

	// TTL expiry.
	if _, err := st.Remember(ctx, scopeA, RememberParams{
		ID: "pg-exp-" + suffix, Collection: "exp", Text: "expires",
		ExpiresAt: now.Add(60 * time.Second),
	}, now); err != nil {
		t.Fatalf("remember expiring: %v", err)
	}
	if got, _ := st.Recall(ctx, scopeA, RecallParams{Collection: "exp", Limit: 20}, now.Add(59*time.Second)); len(got) != 1 {
		t.Fatalf("entry should be visible before expiry: %+v", got)
	}
	later := now.Add(61 * time.Second)
	if got, _ := st.Recall(ctx, scopeA, RecallParams{Collection: "exp", Limit: 20}, later); len(got) != 0 {
		t.Fatalf("expired entry visible: %+v", got)
	}
	usage, _ = st.Usage(ctx, UsageFilter{Tenant: scopeA.Tenant, Collection: "exp"}, later)
	if usage.TotalEntries != 0 {
		t.Fatalf("expired entry counted: %+v", usage)
	}

	// RLS defence in depth: a direct query without scope/admin settings sees no
	// rows when connected as a non-superuser (superusers bypass RLS by design).
	if _, err := st.Remember(ctx, scopeOtherTenant, RememberParams{
		ID: "pg-rls-" + suffix, Collection: "default", Text: "rls",
		ExpiresAt: now.Add(time.Hour),
	}, now); err != nil {
		t.Fatalf("remember rls: %v", err)
	}
	rawPool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("open raw pool: %v", err)
	}
	defer rawPool.Close()
	var isSuper bool
	if err := rawPool.QueryRow(ctx, `SELECT rolsuper FROM pg_roles WHERE rolname = current_user`).Scan(&isSuper); err != nil {
		t.Fatalf("check superuser: %v", err)
	}
	if isSuper {
		t.Log("connecting role is a superuser; skipping direct RLS probe (superusers bypass RLS)")
	} else {
		var visible int
		if err := rawPool.QueryRow(ctx, `SELECT count(*) FROM memory_mcp.memory_entries WHERE tenant = $1`, scopeOtherTenant.Tenant).Scan(&visible); err != nil {
			t.Fatalf("rls raw query: %v", err)
		}
		if visible != 0 {
			t.Fatalf("RLS should hide rows without session scope, saw %d", visible)
		}
		conn, err := rawPool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Release()
		tx, err := conn.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if _, err := tx.Exec(ctx, `SELECT set_config('memory.tenant',$1,true), set_config('memory.agent',$2,true), set_config('memory.aggregate',$3,true)`,
			scopeOtherTenant.Tenant, scopeOtherTenant.Agent, scopeOtherTenant.Aggregate); err != nil {
			t.Fatal(err)
		}
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM memory_mcp.memory_entries WHERE tenant = $1`, scopeOtherTenant.Tenant).Scan(&visible); err != nil {
			t.Fatal(err)
		}
		if visible != 1 {
			t.Fatalf("RLS scoped query expected 1, got %d", visible)
		}
		_ = tx.Commit(ctx)
	}

	// Quota enforcement.
	quotaStore, err := NewPostgres(ctx, dsn, PostgresOptions{MaxEntries: 1, MaxBytes: 1000, AutoMigrate: false})
	if err != nil {
		t.Fatalf("open quota store: %v", err)
	}
	defer quotaStore.Close()
	quotaScope := Scope{Tenant: "pg-quota-" + suffix, Agent: "a", Aggregate: "g"}
	defer func() { _, _ = st.Purge(context.Background(), PurgeFilter{Tenant: quotaScope.Tenant}) }()
	if _, err := quotaStore.Remember(ctx, quotaScope, RememberParams{
		ID: "q1-" + suffix, Collection: "default", Text: "one", ExpiresAt: now.Add(time.Hour),
	}, now); err != nil {
		t.Fatal(err)
	}
	if _, err := quotaStore.Remember(ctx, quotaScope, RememberParams{
		ID: "q2-" + suffix, Collection: "default", Text: "two", ExpiresAt: now.Add(time.Hour),
	}, now); !errors.Is(err, ErrQuota) {
		t.Fatalf("expected ErrQuota, got %v", err)
	}

	// Sweep removes expired rows.
	removed, err := st.Sweep(ctx, later)
	if err != nil || removed < 1 {
		t.Fatalf("sweep removed=%d err=%v", removed, err)
	}
}

func TestPostgresStoreIdempotencyStaleRows(t *testing.T) {
	dsn := os.Getenv("MEMORY_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("MEMORY_TEST_DATABASE_URL not set; skipping Postgres store tests")
	}
	ctx := context.Background()
	now := time.Unix(1_800_000_000, 0).UTC()
	st, err := NewPostgres(ctx, dsn, PostgresOptions{MaxEntries: 100, MaxBytes: 1 << 20, AutoMigrate: true})
	if err != nil {
		t.Fatalf("open postgres store: %v", err)
	}
	defer st.Close()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	scope := Scope{Tenant: "pg-idem-stale-" + suffix, Agent: "a", Aggregate: "g"}
	defer func() { _, _ = st.Purge(context.Background(), PurgeFilter{Tenant: scope.Tenant}) }()

	// forget -> remember with the same key writes a fresh row (new id).
	forgetIdem := "idem-forget"
	if _, err := st.Remember(ctx, scope, RememberParams{
		ID: "pg-idf-1", Collection: "default", Text: "before forget", Tags: []string{},
		ExpiresAt: now.Add(time.Hour), IdempotencyKey: forgetIdem, ContentHash: "hash-f",
	}, now); err != nil {
		t.Fatalf("remember idf1: %v", err)
	}
	if n, err := st.Forget(ctx, scope, ForgetParams{IDs: []string{"pg-idf-1"}}, now.Add(time.Second)); err != nil || n != 1 {
		t.Fatalf("forget idf1: n=%d err=%v", n, err)
	}
	fresh, err := st.Remember(ctx, scope, RememberParams{
		ID: "pg-idf-2", Collection: "default", Text: "before forget", Tags: []string{},
		ExpiresAt: now.Add(time.Hour), IdempotencyKey: forgetIdem, ContentHash: "hash-f",
	}, now.Add(2*time.Second))
	if err != nil || fresh.Deduped || fresh.Entry.ID != "pg-idf-2" {
		t.Fatalf("remember after forget should be fresh: %+v err=%v", fresh, err)
	}
	if got, _ := st.Recall(ctx, scope, RecallParams{IDs: []string{"pg-idf-2"}, Limit: 20}, now.Add(2*time.Second)); len(got) != 1 {
		t.Fatalf("fresh row not visible: %+v", got)
	}

	// expired -> remember with the same key writes a fresh row (new id).
	expIdem := "idem-exp"
	if _, err := st.Remember(ctx, scope, RememberParams{
		ID: "pg-ide-1", Collection: "default", Text: "expiring", Tags: []string{},
		ExpiresAt: now.Add(time.Minute), IdempotencyKey: expIdem, ContentHash: "hash-e",
	}, now); err != nil {
		t.Fatalf("remember ide1: %v", err)
	}
	expLater := now.Add(2 * time.Minute)
	expFresh, err := st.Remember(ctx, scope, RememberParams{
		ID: "pg-ide-2", Collection: "default", Text: "expiring", Tags: []string{},
		ExpiresAt: expLater.Add(time.Hour), IdempotencyKey: expIdem, ContentHash: "hash-e",
	}, expLater)
	if err != nil || expFresh.Deduped || expFresh.Entry.ID != "pg-ide-2" {
		t.Fatalf("remember after expiry should be fresh: %+v err=%v", expFresh, err)
	}
	if got, _ := st.Recall(ctx, scope, RecallParams{IDs: []string{"pg-ide-2"}, Limit: 20}, expLater); len(got) != 1 {
		t.Fatalf("refreshed row not visible: %+v", got)
	}
}

func TestPostgresStoreRecallByIDsAcrossCollections(t *testing.T) {
	dsn := os.Getenv("MEMORY_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("MEMORY_TEST_DATABASE_URL not set; skipping Postgres store tests")
	}
	ctx := context.Background()
	now := time.Unix(1_800_000_000, 0).UTC()
	st, err := NewPostgres(ctx, dsn, PostgresOptions{MaxEntries: 100, MaxBytes: 1 << 20, AutoMigrate: true})
	if err != nil {
		t.Fatalf("open postgres store: %v", err)
	}
	defer st.Close()
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	scope := Scope{Tenant: "pg-recall-colls-" + suffix, Agent: "a", Aggregate: "g"}
	defer func() { _, _ = st.Purge(context.Background(), PurgeFilter{Tenant: scope.Tenant}) }()

	if _, err := st.Remember(ctx, scope, RememberParams{
		ID: "r1", Collection: "default", Text: "default item", ExpiresAt: now.Add(time.Hour),
	}, now); err != nil {
		t.Fatalf("remember r1: %v", err)
	}
	if _, err := st.Remember(ctx, scope, RememberParams{
		ID: "r2", Collection: "notes", Text: "notes item", ExpiresAt: now.Add(time.Hour),
	}, now.Add(time.Second)); err != nil {
		t.Fatalf("remember r2: %v", err)
	}

	// ids without collection spans all collections in the scope.
	got, err := st.Recall(ctx, scope, RecallParams{IDs: []string{"r1", "r2"}, Limit: 20}, now.Add(2*time.Second))
	if err != nil || len(got) != 2 {
		t.Fatalf("cross-collection recall: %+v err=%v", got, err)
	}
	// explicit collection narrows the ids.
	got, err = st.Recall(ctx, scope, RecallParams{Collection: "notes", IDs: []string{"r1", "r2"}, Limit: 20}, now.Add(2*time.Second))
	if err != nil || len(got) != 1 || got[0].ID != "r2" {
		t.Fatalf("explicit collection recall: %+v err=%v", got, err)
	}
	// explicit collection without ids applies the collection filter.
	got, err = st.Recall(ctx, scope, RecallParams{Collection: "default", Limit: 20}, now.Add(2*time.Second))
	if err != nil || len(got) != 1 || got[0].ID != "r1" {
		t.Fatalf("collection-only recall: %+v err=%v", got, err)
	}
}
