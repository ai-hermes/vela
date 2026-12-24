package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

var testNow = time.Unix(1_800_000_000, 0).UTC()

func testScope(tenant, agent, aggregate string) Scope {
	return Scope{Tenant: tenant, Agent: agent, Aggregate: aggregate}
}

func remember(t *testing.T, st Store, scope Scope, id, collection, text string, now time.Time) Entry {
	t.Helper()
	res, err := st.Remember(context.Background(), scope, RememberParams{
		ID:         id,
		Collection: collection,
		Text:       text,
		Tags:       []string{"tag1"},
		ExpiresAt:  now.Add(30 * 24 * time.Hour),
	}, now)
	if err != nil {
		t.Fatalf("remember %s: %v", id, err)
	}
	return res.Entry
}

func TestMemoryStoreToolsLifecycle(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore(100, 1<<20)
	scope := testScope("t1", "a1", "agg-1")
	remember(t, st, scope, "id-1", "default", "hello world", testNow)
	remember(t, st, scope, "id-2", "work", "project status", testNow.Add(time.Second))

	entries, err := st.Recall(ctx, scope, RecallParams{Collection: "default", Limit: 20}, testNow.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Text != "hello world" || entries[0].Tags[0] != "tag1" {
		t.Fatalf("unexpected default recall: %+v", entries)
	}
	if entries[0].ExpiresAt != testNow.Add(30*24*time.Hour) {
		t.Fatalf("unexpected expiresAt %v", entries[0].ExpiresAt)
	}

	work, err := st.Recall(ctx, scope, RecallParams{Collection: "work", Limit: 20}, testNow.Add(2*time.Second))
	if err != nil || len(work) != 1 || work[0].ID != "id-2" {
		t.Fatalf("unexpected work recall: %+v err=%v", work, err)
	}

	byID, err := st.Recall(ctx, scope, RecallParams{Collection: "default", IDs: []string{"id-1"}, Limit: 20}, testNow.Add(2*time.Second))
	if err != nil || len(byID) != 1 || byID[0].ID != "id-1" {
		t.Fatalf("unexpected id recall: %+v err=%v", byID, err)
	}
	missing, err := st.Recall(ctx, scope, RecallParams{Collection: "default", IDs: []string{"nope"}, Limit: 20}, testNow.Add(2*time.Second))
	if err != nil || len(missing) != 0 {
		t.Fatalf("unexpected missing id recall: %+v err=%v", missing, err)
	}

	// Time range filters use createdAt.
	after := testNow.Add(500 * time.Millisecond)
	if got, err := st.Recall(ctx, scope, RecallParams{Collection: "default", Limit: 20, After: &after}, testNow.Add(2*time.Second)); err != nil || len(got) != 0 {
		t.Fatalf("after filter should exclude first entry: %+v err=%v", got, err)
	}
	before := testNow.Add(500 * time.Millisecond)
	if got, err := st.Recall(ctx, scope, RecallParams{Collection: "default", Limit: 20, Before: &before}, testNow.Add(2*time.Second)); err != nil || len(got) != 1 {
		t.Fatalf("before filter should include first entry: %+v err=%v", got, err)
	}

	// Search is case-insensitive substring / prefix matching.
	sres, err := st.Search(ctx, scope, SearchParams{Query: "HELLO", Collection: "default", Limit: 20}, testNow.Add(2*time.Second))
	if err != nil || len(sres) != 1 || sres[0].ID != "id-1" {
		t.Fatalf("unexpected search: %+v err=%v", sres, err)
	}
	if got, err := st.Search(ctx, scope, SearchParams{Query: "status", Collection: "default", Limit: 20}, testNow.Add(2*time.Second)); err != nil || len(got) != 0 {
		t.Fatalf("search must be collection-scoped: %+v err=%v", got, err)
	}
	// Limit and newest-first ordering.
	remember(t, st, scope, "id-3", "default", "hello again", testNow.Add(3*time.Second))
	limited, err := st.Search(ctx, scope, SearchParams{Query: "hello", Collection: "default", Limit: 1}, testNow.Add(4*time.Second))
	if err != nil || len(limited) != 1 || limited[0].ID != "id-3" {
		t.Fatalf("expected newest limited search result, got %+v err=%v", limited, err)
	}

	stats, err := st.List(ctx, scope, testNow.Add(4*time.Second))
	if err != nil || len(stats) != 2 {
		t.Fatalf("unexpected list: %+v err=%v", stats, err)
	}
	if stats[0].Name != "default" || stats[0].Count != 2 || stats[1].Name != "work" || stats[1].Count != 1 {
		t.Fatalf("unexpected collection stats: %+v", stats)
	}
	if !stats[0].LastWriteAt.Equal(testNow.Add(3 * time.Second)) {
		t.Fatalf("unexpected lastWriteAt %v", stats[0].LastWriteAt)
	}

	// Forget tombstones immediately.
	deleted, err := st.Forget(ctx, scope, ForgetParams{IDs: []string{"id-1"}}, testNow.Add(5*time.Second))
	if err != nil || deleted != 1 {
		t.Fatalf("forget id: deleted=%d err=%v", deleted, err)
	}
	entries, _ = st.Recall(ctx, scope, RecallParams{Collection: "default", Limit: 20}, testNow.Add(5*time.Second))
	if len(entries) != 1 || entries[0].ID != "id-3" {
		t.Fatalf("forgotten entry still visible: %+v", entries)
	}
	if got, _ := st.Search(ctx, scope, SearchParams{Query: "world", Collection: "default", Limit: 20}, testNow.Add(5*time.Second)); len(got) != 0 {
		t.Fatalf("forgotten entry still searchable: %+v", got)
	}
	stats, _ = st.List(ctx, scope, testNow.Add(5*time.Second))
	if stats[0].Count != 1 {
		t.Fatalf("list count after forget: %+v", stats)
	}

	deleted, err = st.Forget(ctx, scope, ForgetParams{Collection: "work"}, testNow.Add(6*time.Second))
	if err != nil || deleted != 1 {
		t.Fatalf("forget collection: deleted=%d err=%v", deleted, err)
	}
	if work, _ := st.Recall(ctx, scope, RecallParams{Collection: "work", Limit: 20}, testNow.Add(6*time.Second)); len(work) != 0 {
		t.Fatalf("forgotten collection still visible: %+v", work)
	}
}

func TestMemoryStoreIdempotency(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore(100, 1<<20)
	scope := testScope("t1", "a1", "agg-1")
	p := RememberParams{
		ID: "id-1", Collection: "default", Text: "hello", Tags: []string{"t"},
		ExpiresAt: testNow.Add(time.Hour), IdempotencyKey: "key-1", ContentHash: "hash-a",
	}
	first, err := st.Remember(ctx, scope, p, testNow)
	if err != nil || first.Deduped {
		t.Fatalf("first remember: %+v err=%v", first, err)
	}
	p.ID = "id-2"
	second, err := st.Remember(ctx, scope, p, testNow)
	if err != nil || !second.Deduped || second.Entry.ID != "id-1" {
		t.Fatalf("dedupe remember: %+v err=%v", second, err)
	}
	// Same key different content -> conflict.
	p.ContentHash = "hash-b"
	if _, err := st.Remember(ctx, scope, p, testNow); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict, got %v", err)
	}
	// Same key in another scope is independent.
	other := testScope("t1", "a1", "agg-2")
	if res, err := st.Remember(ctx, other, p, testNow); err != nil || res.Deduped {
		t.Fatalf("other scope idempotency: %+v err=%v", res, err)
	}
}

func TestMemoryStoreTTL(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore(100, 1<<20)
	scope := testScope("t1", "a1", "agg-1")
	entry := remember(t, st, scope, "id-1", "default", "ephemeral", testNow)
	if !entry.ExpiresAt.Equal(testNow.Add(30 * 24 * time.Hour)) {
		t.Fatalf("unexpected default expiresAt %v", entry.ExpiresAt)
	}
	if got, _ := st.Recall(ctx, scope, RecallParams{Collection: "default", Limit: 20}, entry.ExpiresAt.Add(-time.Second)); len(got) != 1 {
		t.Fatalf("entry should be visible before expiry: %+v", got)
	}
	if got, _ := st.Recall(ctx, scope, RecallParams{Collection: "default", Limit: 20}, entry.ExpiresAt); len(got) != 0 {
		t.Fatalf("entry should be invisible at expiry: %+v", got)
	}
	if got, _ := st.Search(ctx, scope, SearchParams{Query: "ephemeral", Collection: "default", Limit: 20}, entry.ExpiresAt); len(got) != 0 {
		t.Fatalf("expired entry should not be searchable: %+v", got)
	}
	if stats, _ := st.List(ctx, scope, entry.ExpiresAt); len(stats) != 0 {
		t.Fatalf("expired entry should not be listed: %+v", stats)
	}
	usage, _ := st.Usage(ctx, UsageFilter{Tenant: "t1"}, entry.ExpiresAt)
	if usage.TotalEntries != 0 || usage.TotalBytes != 0 {
		t.Fatalf("expired entry counted in usage: %+v", usage)
	}
	// Sweep physically removes expired rows.
	removed, err := st.Sweep(ctx, entry.ExpiresAt.Add(time.Minute))
	if err != nil || removed != 1 {
		t.Fatalf("sweep removed=%d err=%v", removed, err)
	}
}

func TestMemoryStoreQuota(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore(1, 100)
	scope := testScope("t1", "a1", "agg-1")
	first, err := st.Remember(ctx, scope, RememberParams{
		ID: "id-1", Collection: "default", Text: "12345", ExpiresAt: testNow.Add(time.Hour),
		IdempotencyKey: "k", ContentHash: "h",
	}, testNow)
	if err != nil {
		t.Fatalf("first remember: %v", err)
	}
	if _, err := st.Remember(ctx, scope, RememberParams{
		ID: "id-2", Collection: "default", Text: "x", ExpiresAt: testNow.Add(time.Hour),
	}, testNow); !errors.Is(err, ErrQuota) {
		t.Fatalf("expected entry quota error, got %v", err)
	}
	// Deduping an existing idempotency key does not consume quota.
	deduped, err := st.Remember(ctx, scope, RememberParams{
		ID: "id-3", Collection: "default", Text: "12345", ExpiresAt: testNow.Add(time.Hour),
		IdempotencyKey: "k", ContentHash: "h",
	}, testNow)
	if err != nil || !deduped.Deduped || deduped.Entry.ID != first.Entry.ID {
		t.Fatalf("dedupe under quota failed: %+v err=%v", deduped, err)
	}
	// Content conflict is still reported even when quota is full.
	if _, err := st.Remember(ctx, scope, RememberParams{
		ID: "id-4", Collection: "default", Text: "different", ExpiresAt: testNow.Add(time.Hour),
		IdempotencyKey: "k", ContentHash: "other",
	}, testNow); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected conflict, got %v", err)
	}

	// Byte quota in a fresh scope.
	byteStore := NewMemoryStore(100, 10)
	other := testScope("t1", "a1", "agg-2")
	if _, err := byteStore.Remember(ctx, other, RememberParams{
		ID: "b1", Collection: "default", Text: "123456", Tags: []string{"ab"}, ExpiresAt: testNow.Add(time.Hour),
	}, testNow); err != nil {
		t.Fatalf("first under byte quota failed: %v", err)
	}
	if _, err := byteStore.Remember(ctx, other, RememberParams{
		ID: "b2", Collection: "default", Text: "12345", ExpiresAt: testNow.Add(time.Hour),
	}, testNow); !errors.Is(err, ErrQuota) {
		t.Fatalf("expected byte quota error, got %v", err)
	}
}

func TestMemoryStoreCrossScopeIsolation(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore(100, 1<<20)
	scopeA := testScope("tenant-a", "agent-a", "agg-a")
	scopes := []Scope{
		testScope("tenant-b", "agent-a", "agg-a"),
		testScope("tenant-a", "agent-b", "agg-a"),
		testScope("tenant-a", "agent-a", "agg-b"),
	}
	remember(t, st, scopeA, "id-shared", "default", "secret text", testNow)
	for _, other := range scopes {
		if got, _ := st.Recall(ctx, other, RecallParams{Collection: "default", Limit: 20}, testNow); len(got) != 0 {
			t.Fatalf("scope %+v saw recall data: %+v", other, got)
		}
		if got, _ := st.Search(ctx, other, SearchParams{Query: "secret", Collection: "default", Limit: 20}, testNow); len(got) != 0 {
			t.Fatalf("scope %+v saw search data: %+v", other, got)
		}
		if stats, _ := st.List(ctx, other, testNow); len(stats) != 0 {
			t.Fatalf("scope %+v saw list data: %+v", other, stats)
		}
		if deleted, _ := st.Forget(ctx, other, ForgetParams{IDs: []string{"id-shared"}}, testNow); deleted != 0 {
			t.Fatalf("scope %+v deleted foreign entry", other)
		}
	}
	if got, _ := st.Recall(ctx, scopeA, RecallParams{Collection: "default", Limit: 20}, testNow); len(got) != 1 {
		t.Fatalf("original scope lost data: %+v", got)
	}
}

func TestMemoryStoreUsagePurgeAndSweep(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore(100, 1<<20)
	s1 := testScope("t1", "a1", "g1")
	s2 := testScope("t1", "a1", "g2")
	s3 := testScope("t1", "a2", "g1")
	s4 := testScope("t2", "a1", "g1")
	remember(t, st, s1, "id-1", "default", "1234", testNow)
	remember(t, st, s1, "id-2", "work", "12", testNow)
	remember(t, st, s2, "id-3", "default", "123", testNow)
	remember(t, st, s3, "id-4", "default", "1", testNow)
	remember(t, st, s4, "id-5", "default", "1", testNow)

	usage, err := st.Usage(ctx, UsageFilter{Tenant: "t1"}, testNow)
	if err != nil {
		t.Fatal(err)
	}
	if usage.Tenant != "t1" || usage.TotalEntries != 4 || len(usage.Scopes) != 3 {
		t.Fatalf("unexpected usage: %+v", usage)
	}
	if usage.TotalBytes <= 0 {
		t.Fatalf("expected positive bytes: %+v", usage)
	}
	aggFiltered, _ := st.Usage(ctx, UsageFilter{Tenant: "t1", Aggregate: "g1"}, testNow)
	if aggFiltered.TotalEntries != 3 {
		t.Fatalf("unexpected aggregate filtered usage: %+v", aggFiltered)
	}
	collFiltered, _ := st.Usage(ctx, UsageFilter{Tenant: "t1", Collection: "work"}, testNow)
	if collFiltered.TotalEntries != 1 {
		t.Fatalf("unexpected collection filtered usage: %+v", collFiltered)
	}

	// Purge one collection in one scope.
	deleted, err := st.Purge(ctx, PurgeFilter{Tenant: "t1", Agent: "a1", Aggregate: "g1", Collection: "work"})
	if err != nil || deleted != 1 {
		t.Fatalf("purge collection: deleted=%d err=%v", deleted, err)
	}
	if got, _ := st.Recall(ctx, s1, RecallParams{Collection: "default", Limit: 20}, testNow); len(got) != 1 {
		t.Fatalf("purge collection removed wrong entries: %+v", got)
	}
	if got, _ := st.Recall(ctx, s2, RecallParams{Collection: "default", Limit: 20}, testNow); len(got) != 1 {
		t.Fatalf("purge collection affected other aggregate: %+v", got)
	}

	// Purge agent across aggregates.
	deleted, err = st.Purge(ctx, PurgeFilter{Tenant: "t1", Agent: "a1"})
	if err != nil || deleted != 2 {
		t.Fatalf("purge agent: deleted=%d err=%v", deleted, err)
	}
	if got, _ := st.Recall(ctx, s3, RecallParams{Collection: "default", Limit: 20}, testNow); len(got) != 1 {
		t.Fatalf("purge agent removed other agent: %+v", got)
	}
	if got, _ := st.Recall(ctx, s4, RecallParams{Collection: "default", Limit: 20}, testNow); len(got) != 1 {
		t.Fatalf("purge removed other tenant: %+v", got)
	}

	// Purge tenant removes everything for that tenant including tombstones.
	remember(t, st, s3, "id-6", "default", "extra", testNow.Add(time.Second))
	if _, err := st.Forget(ctx, s3, ForgetParams{IDs: []string{"id-6"}}, testNow.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	deleted, err = st.Purge(ctx, PurgeFilter{Tenant: "t1"})
	if err != nil || deleted != 2 { // id-4, plus id-6 tombstone (id-5 is tenant t2)
		t.Fatalf("purge tenant: deleted=%d err=%v", deleted, err)
	}
	if got, _ := st.Recall(ctx, s4, RecallParams{Collection: "default", Limit: 20}, testNow); len(got) != 1 {
		t.Fatalf("tenant purge removed other tenant: %+v", got)
	}

	// Sweep tombstones after retention and expired entries.
	remember(t, st, s4, "id-7", "default", "short", testNow.Add(time.Second))
	if _, err := st.Remember(ctx, s4, RememberParams{
		ID: "id-8", Collection: "default", Text: "expire", ExpiresAt: testNow.Add(60 * time.Second),
	}, testNow); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Forget(ctx, s4, ForgetParams{IDs: []string{"id-7"}}, testNow.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	removed, err := st.Sweep(ctx, testNow.Add(25*time.Hour))
	if err != nil || removed < 2 {
		t.Fatalf("sweep removed=%d err=%v", removed, err)
	}
}

func TestMemoryStoreIdempotencyStaleRows(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore(100, 1<<20)
	scope := testScope("t1", "a1", "agg-1")

	// forget -> remember with the same key writes a fresh row (new id).
	p := RememberParams{
		ID: "id-1", Collection: "default", Text: "hello", Tags: []string{"t"},
		ExpiresAt: testNow.Add(time.Hour), IdempotencyKey: "key-1", ContentHash: "hash-a",
	}
	first, err := st.Remember(ctx, scope, p, testNow)
	if err != nil || first.Deduped {
		t.Fatalf("first remember: %+v err=%v", first, err)
	}
	if _, err := st.Forget(ctx, scope, ForgetParams{IDs: []string{"id-1"}}, testNow.Add(time.Second)); err != nil {
		t.Fatalf("forget: %v", err)
	}
	p.ID = "id-2"
	second, err := st.Remember(ctx, scope, p, testNow.Add(2*time.Second))
	if err != nil || second.Deduped || second.Entry.ID != "id-2" {
		t.Fatalf("remember after forget should be fresh: %+v err=%v", second, err)
	}
	entries, _ := st.Recall(ctx, scope, RecallParams{Collection: "default", Limit: 20}, testNow.Add(2*time.Second))
	if len(entries) != 1 || entries[0].ID != "id-2" {
		t.Fatalf("fresh row not recalled after forget: %+v", entries)
	}

	// expired -> remember with the same key writes a fresh row (new id).
	expKeys := RememberParams{
		ID: "id-3", Collection: "exp", Text: "short", Tags: nil,
		ExpiresAt: testNow.Add(time.Minute), IdempotencyKey: "key-exp", ContentHash: "hash-b",
	}
	if _, err := st.Remember(ctx, scope, expKeys, testNow); err != nil {
		t.Fatalf("remember expiring: %v", err)
	}
	later := testNow.Add(2 * time.Minute)
	expKeys.ID = "id-4"
	expKeys.ExpiresAt = later.Add(time.Hour)
	refreshed, err := st.Remember(ctx, scope, expKeys, later)
	if err != nil || refreshed.Deduped || refreshed.Entry.ID != "id-4" {
		t.Fatalf("remember after expiry should be fresh: %+v err=%v", refreshed, err)
	}
	entries, _ = st.Recall(ctx, scope, RecallParams{Collection: "exp", Limit: 20}, later)
	if len(entries) != 1 || entries[0].ID != "id-4" {
		t.Fatalf("refreshed row not recalled after expiry: %+v", entries)
	}
}
