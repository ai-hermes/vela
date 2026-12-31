package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

const testPrices = `{"inputNanoUsdPerMillion":0,"outputNanoUsdPerMillion":0}`

func TestPricingDocumentVector(t *testing.T) {
	const raw = `{"schemaVersion": 1, "providers": {"example": {"text-v1": {
		"inputNanoUsdPerMillion": 2000000000, "outputNanoUsdPerMillion": 8000000000,
		"cachedInputNanoUsdPerMillion": 500000000
	}}}}`
	const want = `{"providers":{"example":{"text-v1":{"cachedInputNanoUsdPerMillion":500000000,"inputNanoUsdPerMillion":2000000000,"outputNanoUsdPerMillion":8000000000}}},"schemaVersion":1}`
	const wantDigest = "sha256:6bd147a8d4851443728113e7675d934a03da88808464365dc397e8b3ac1b5293"
	got, digest, err := ParsePricingTable([]byte(raw))
	if err != nil || string(got) != want || digest != wantDigest {
		t.Fatalf("pricing vector = %s, %s, %v", got, digest, err)
	}
}

func TestRejectInvalidPricingTable(t *testing.T) {
	model := func(prices string) string {
		return `{"schemaVersion":1,"providers":{"p":{"m":` + prices + `}}}`
	}
	for name, raw := range map[string]string{
		"invalid UTF-8":           model(testPrices[:1] + "\xff" + testPrices[1:]),
		"unpaired surrogate":      strings.Replace(model(testPrices), `"m"`, `"\ud800"`, 1),
		"duplicate top-level key": `{"schemaVersion":1,"schemaVersion":1,"providers":{}}`,
		"duplicate provider":      `{"schemaVersion":1,"providers":{"p":{},"\u0070":{}}}`,
		"duplicate price key":     model(`{"inputNanoUsdPerMillion":0,"inputNanoUsdPerMillio\u006e":1,"outputNanoUsdPerMillion":0}`),
		"unknown top-level field": `{"schemaVersion":1,"providers":{},"extra":0}`,
		"unknown price field":     model(testPrices[:len(testPrices)-1] + `,"extra":0}`),
		"null table":              `null`,
		"null price":              model(testPrices[:len(testPrices)-1] + `,"cachedInputNanoUsdPerMillion":null}`),
		"wrong schema":            `{"schemaVersion":2,"providers":{}}`,
		"noninteger schema":       `{"schemaVersion":1.0,"providers":{}}`,
		"empty provider":          `{"schemaVersion":1,"providers":{"p":{}}}`,
		"empty provider ID":       strings.Replace(model(testPrices), `"p"`, `""`, 1),
		"empty model ID":          strings.Replace(model(testPrices), `"m"`, `""`, 1),
		"missing input":           model(`{"outputNanoUsdPerMillion":0}`),
		"negative":                model(strings.Replace(testPrices, ":0", ":-1", 1)),
		"negative zero":           model(strings.Replace(testPrices, ":0", ":-0", 1)),
		"fraction":                model(strings.Replace(testPrices, ":0", ":1.0", 1)),
		"exponent":                model(strings.Replace(testPrices, ":0", ":1e0", 1)),
		"number string":           model(strings.Replace(testPrices, ":0", `:"1"`, 1)),
		"extra JSON":              model(testPrices) + "{}",
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := ParsePricingTable([]byte(raw)); err == nil {
				t.Fatalf("accepted invalid pricing table %s", raw)
			}
		})
	}
}

func TestPricingLimits(t *testing.T) {
	for _, tc := range []struct {
		name string
		max  int
		raw  func(int) string
	}{
		{"price", 1, func(n int) string {
			return fmt.Sprintf(`{"providers":{"p":{"m":{"inputNanoUsdPerMillion":%d,"outputNanoUsdPerMillion":0}}},"schemaVersion":1}`, 9007199254740990+int64(n))
		}},
		{"provider ID bytes", 64, func(n int) string {
			return pricingFixture(t, 1, 1, strings.Repeat("é", (n-2)/2)+strings.Repeat("a", n%2), "")
		}},
		{"model ID bytes", 256, func(n int) string {
			return pricingFixture(t, 1, 1, "", strings.Repeat("é", (n-3)/2)+strings.Repeat("a", (n-3)%2))
		}},
		{"providers", 64, func(n int) string { return pricingFixture(t, n, 1, "", "") }},
		{"models across providers", 512, func(n int) string { return pricingFixture(t, 2, n, "", "") }},
		{"canonical bytes", 65536, func(n int) string {
			prefix := strings.Repeat("m", 193)
			base := pricingFixture(t, 1, 256, "", prefix)
			return strings.Replace(base, prefix, prefix[:len(prefix)+n-len(base)], 1)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := tc.raw(tc.max)
			canonical, _, err := ParsePricingTable([]byte(" \n" + raw + "\t "))
			if err != nil || string(canonical) != raw {
				t.Fatalf("limit %d failed: canonical bytes = %d, want %d, err = %v", tc.max, len(canonical), len(raw), err)
			}
			if _, _, err := ParsePricingTable([]byte(tc.raw(tc.max + 1))); err == nil ||
				(tc.max == 65536 && !errors.Is(err, ErrPricingTableTooLarge)) {
				t.Fatalf("limit + 1 returned %v", err)
			}
		})
	}
}

func pricingFixture(t *testing.T, providerCount, modelCount int, providerID, modelID string) string {
	t.Helper()
	providers := make(map[string]map[string]json.RawMessage, providerCount)
	for p := range providerCount {
		models := make(map[string]json.RawMessage)
		for m := p; m < max(modelCount, providerCount); m += providerCount {
			models[fmt.Sprintf("%s%03d", modelID, m)] = json.RawMessage(testPrices)
		}
		providers[fmt.Sprintf("%s%02d", providerID, p)] = models
	}
	raw, err := json.Marshal(map[string]any{"providers": providers, "schemaVersion": 1})
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}
