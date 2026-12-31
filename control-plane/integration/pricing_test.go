//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestPricingPublication(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	const empty = `{"providers":{},"schemaVersion":1}`
	seed, err := db.CurrentPricing(ctx)
	if err != nil || seed.Version != "p-1" || string(seed.Canonical) != empty {
		t.Fatalf("initial pricing = %+v, err = %v", seed, err)
	}
	const table = `{"providers":{"p":{"m":{"inputNanoUsdPerMillion":0,"outputNanoUsdPerMillion":1}}},"schemaVersion":1}`
	results := make(chan error, 2)
	start := make(chan struct{})
	for _, actor := range []string{"operator-a", "operator-b"} {
		go func() {
			<-start
			_, err := db.PublishPricing(ctx, []byte(table), seed.Version, actor)
			results <- err
		}()
	}
	close(start)
	current := seed
	for current.Version == seed.Version {
		current, err = db.CurrentPricing(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if current.Version == seed.Version && (string(current.Canonical) != empty || current.Digest != seed.Digest) {
			t.Fatalf("partial read of seed: %+v", current)
		}
	}
	if current.Version != "p-2" || string(current.Canonical) != table ||
		current.Digest != fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(table))) {
		t.Fatalf("partial read of publication: %+v", current)
	}
	first, second := <-results, <-results
	if first != nil {
		first, second = second, first
	}
	if first != nil || !errors.Is(second, store.ErrPricingConflict) {
		t.Fatalf("publication errors = %v, %v", first, second)
	}
	republished, err := db.PublishPricing(ctx, seed.Canonical, current.Version, "rollback")
	if err != nil || republished.Version != "p-3" || republished.Digest != seed.Digest {
		t.Fatalf("republish = %+v, err = %v", republished, err)
	}
	if got, err := db.CurrentPricing(ctx); err != nil || got.Version != republished.Version {
		t.Fatalf("current after republish = %+v, err = %v", got, err)
	}
	for _, version := range []store.PricingVersion{seed, current, republished} {
		got, err := db.GetPricingVersion(ctx, version.Version)
		if err != nil || string(got.Canonical) != string(version.Canonical) ||
			got.Digest != version.Digest || got.Digest != fmt.Sprintf("sha256:%x", sha256.Sum256(got.Canonical)) {
			t.Fatalf("historical version %s = %+v, err = %v", version.Version, got, err)
		}
	}
	var logged int
	err = conn.QueryRow(ctx, `SELECT count(*) FROM vela.pricing_publications
JOIN vela.pricing_versions USING (version, digest, published_by, published_at)
WHERE (previous_version, version, published_by) IN
    (('p-1','p-2','operator-a'), ('p-1','p-2','operator-b'), ('p-2','p-3','rollback'))`).Scan(&logged)
	if err != nil || logged != 2 {
		t.Fatalf("matching publication log rows = %d, err = %v", logged, err)
	}
}

func TestRequestPricingPinConcurrentWithPublication(t *testing.T) {
	const iterations = 20
	limits := domain.DefaultTenantQuotaLimits()
	limits.MaxConcurrent = iterations
	ctx, db, conn := setupNotifyTest(t, store.WithTenantQuotaDefaults(limits))
	server := newConfigRevisionServer(t, ctx, db, nil, nil)
	agentID := register(t, server.URL, "integration", "pricing-race").Agent.ID
	createRevision(t, server.URL, agentID, map[string]any{
		"revisionId": "token-only",
		"config":     map[string]any{"runBudget": map[string]int{"maxTokens": 100}},
	}, 201)
	activateBudgetTestRevision(t, ctx, conn, agentID, "token-only")
	current, err := db.CurrentPricing(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := range iterations {
		type admission struct {
			request domain.Request
			created bool
			err     error
		}
		type publication struct {
			pricing store.PricingVersion
			err     error
		}
		start := make(chan struct{})
		admitted := make(chan admission, 1)
		published := make(chan publication, 1)
		go func() {
			<-start
			request, created, err := db.CreateRequest(ctx, "integration", agentID, fmt.Sprintf("race-%d", i), "", "prompt")
			admitted <- admission{request, created, err}
		}()
		go func() {
			<-start
			pricing, err := db.PublishPricing(ctx, testPricingTable(i), current.Version, "test")
			published <- publication{pricing, err}
		}()
		close(start)
		request, next := <-admitted, <-published
		if request.err != nil || !request.created || next.err != nil {
			t.Fatalf("iteration %d: admission created=%v err=%v, publish err=%v", i, request.created, request.err, next.err)
		}
		pin, err := db.GetRequestPricingPin(ctx, request.request.ID)
		before := store.PricingPin{Version: current.Version, Digest: current.Digest}
		after := store.PricingPin{Version: next.pricing.Version, Digest: next.pricing.Digest}
		if err != nil || (pin != before && pin != after) {
			t.Fatalf("iteration %d: pin = %+v, err = %v, want %+v or %+v", i, pin, err, before, after)
		}
		current = next.pricing
	}
}

func TestRequestPricingPinsAlongCallTree(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	server := newConfigRevisionServer(t, ctx, db, nil, nil)
	rootAgent := register(t, server.URL, "integration", "pricing-root").Agent.ID
	childAgent := register(t, server.URL, "integration", "pricing-child").Agent.ID
	grandchildAgent := register(t, server.URL, "integration", "pricing-grandchild").Agent.ID
	createRevision(t, server.URL, rootAgent, map[string]any{
		"revisionId": "root",
		"config": map[string]any{
			"runBudget": map[string]int{"maxTokens": 100},
			"subagents": map[string]uuid.UUID{"child": childAgent},
		},
	}, 201)
	activateBudgetTestRevision(t, ctx, conn, rootAgent, "root")
	activateSubagentAliases(t, server.URL, childAgent, "child", map[string]uuid.UUID{"grandchild": grandchildAgent})
	seed, err := db.CurrentPricing(ctx)
	if err != nil {
		t.Fatal(err)
	}
	original := publishTestPricing(t, ctx, db, seed.Version, 10)
	root := createSubagentParent(t, ctx, db, conn, rootAgent, "budget-tree", "tree", 800)
	newPricing := publishTestPricing(t, ctx, db, original.Version, 20)

	observePending(t, ctx, db, conn, root.ID, 800, subagentPending("first", "child", "child prompt"))
	child := loadSubagentWaitByPending(t, ctx, conn, root.ID, "first").ChildRequestID.UUID
	admitSubagentChild(t, ctx, conn, child, 801)
	observePending(t, ctx, db, conn, child, 801, subagentPending("second", "grandchild", "grandchild prompt"))
	grandchild := loadSubagentWaitByPending(t, ctx, conn, child, "second").ChildRequestID.UUID
	for _, id := range []uuid.UUID{root.ID, child, grandchild} {
		assertRequestPricingPin(t, ctx, db, id, original)
	}
	_, err = conn.Exec(ctx, `UPDATE vela.request_pricing_pins SET version = $1 WHERE request_id = $2`, newPricing.Version, child)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23503" {
		t.Fatalf("updating a pin to a mismatched version and digest: %v, want foreign key violation", err)
	}

	unbudgeted := createSubagentParent(t, ctx, db, conn, childAgent, "unbudgeted-tree", "tree", 802)
	observePending(t, ctx, db, conn, unbudgeted.ID, 802, subagentPending("first", "grandchild", "child prompt"))
	unbudgetedChild := loadSubagentWaitByPending(t, ctx, conn, unbudgeted.ID, "first").ChildRequestID
	if !unbudgetedChild.Valid {
		t.Fatal("unbudgeted child was not created")
	}
	if _, err := db.GetRequestPricingPin(ctx, unbudgetedChild.UUID); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("unbudgeted descendant pricing lookup = %v, want no rows", err)
	}
}

func testPricingTable(outputPrice int) []byte {
	return fmt.Appendf(nil, `{"providers":{"p":{"m":{"inputNanoUsdPerMillion":1,"outputNanoUsdPerMillion":%d}}},"schemaVersion":1}`, outputPrice)
}

func publishTestPricing(t *testing.T, ctx context.Context, db *store.Store, expectedCurrent string, outputPrice int) store.PricingVersion {
	t.Helper()
	published, err := db.PublishPricing(ctx, testPricingTable(outputPrice), expectedCurrent, "test")
	if err != nil {
		t.Fatal(err)
	}
	return published
}

func assertRequestPricingPin(t *testing.T, ctx context.Context, db *store.Store, id uuid.UUID, expected store.PricingVersion) {
	t.Helper()
	pin, err := db.GetRequestPricingPin(ctx, id)
	want := store.PricingPin{Version: expected.Version, Digest: expected.Digest}
	if err != nil || pin != want {
		t.Fatalf("request %s pricing pin = %+v, err = %v, want %+v", id, pin, err, want)
	}
	version, err := db.GetPricingVersion(ctx, pin.Version)
	if err != nil || version.Digest != pin.Digest || !bytes.Equal(version.Canonical, expected.Canonical) ||
		fmt.Sprintf("sha256:%x", sha256.Sum256(version.Canonical)) != pin.Digest {
		t.Fatalf("request %s pinned pricing bytes = %+v, err = %v, want %+v", id, version, err, expected)
	}
}
