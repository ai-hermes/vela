//go:build integration

package integration

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/store"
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
