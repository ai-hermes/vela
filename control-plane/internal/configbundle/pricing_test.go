package configbundle

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

// The published example in docs/run-budget.md §3.2.2.
const (
	pricingExampleTable = `{"providers":{"example":{"text-v1":{` +
		`"cachedInputNanoUsdPerMillion":500000000,"inputNanoUsdPerMillion":2000000000,` +
		`"outputNanoUsdPerMillion":8000000000}}},"schemaVersion":1}`
	pricingExampleDigest = "sha256:6bd147a8d4851443728113e7675d934a03da88808464365dc397e8b3ac1b5293"
)

func TestBuildPricingLayer(t *testing.T) {
	t.Parallel()
	for _, version := range []string{"p-42", strings.Repeat("v", 64)} {
		t.Run(version, func(t *testing.T) {
			t.Parallel()
			ref := PricingRef{Version: version, Digest: pricingExampleDigest}
			table := []byte(pricingExampleTable)
			first, err := BuildPricingLayer(ref, table)
			if err != nil {
				t.Fatal(err)
			}
			second, err := BuildPricingLayer(ref, table)
			if err != nil {
				t.Fatal(err)
			}
			if first.DiffID != second.DiffID || !bytes.Equal(first.Layer, second.Layer) {
				t.Fatal("identical builds produced different layer bytes or diffIDs")
			}
			if first.DiffID != digest(first.Layer) || first.UnpackedBytes != int64(len(table)) {
				t.Fatalf("unexpected diffID %q or unpacked bytes %d", first.DiffID, first.UnpackedBytes)
			}

			// Both the TS and Python loaders resolve the same relative table path.
			versionDir := "pricing/" + version + "/"
			digestDir := versionDir + "sha256-6bd147a8d4851443728113e7675d934a03da88808464365dc397e8b3ac1b5293/"
			archive := tar.NewReader(bytes.NewReader(first.Layer))
			for _, name := range []string{"pricing/", versionDir, digestDir, digestDir + "table.json"} {
				header, err := archive.Next()
				if err != nil {
					t.Fatalf("read %s: %v", name, err)
				}
				wantType, wantMode := byte(tar.TypeDir), int64(0o555)
				if name == digestDir+"table.json" {
					wantType, wantMode = tar.TypeReg, 0o444
				}
				if header.Name != name || header.Typeflag != wantType || header.Mode != wantMode ||
					header.Uid != 0 || header.Gid != 0 || header.Uname != "" || header.Gname != "" ||
					!header.ModTime.Equal(time.Unix(0, 0)) || len(header.PAXRecords) != 0 {
					t.Fatalf("unexpected metadata for %s: %+v", name, header)
				}
				if header.Typeflag == tar.TypeReg {
					got, err := io.ReadAll(archive)
					if err != nil || !bytes.Equal(got, table) {
						t.Fatalf("read mounted table: %q, %v", got, err)
					}
				}
			}
			if header, err := archive.Next(); err != io.EOF {
				t.Fatalf("expected end of pricing layer, got %v, %v", header, err)
			}
		})
	}
}

func TestBuildPricingLayerRejectsInvalidRef(t *testing.T) {
	t.Parallel()
	for _, version := range []string{
		"", ".", "..", "../p-1", "p/1", "p\\1", "p-1\n", "p-1\x00", "P-1", "-p", strings.Repeat("p", 65),
	} {
		t.Run(fmt.Sprintf("%q", version), func(t *testing.T) {
			_, err := BuildPricingLayer(PricingRef{Version: version, Digest: pricingExampleDigest}, []byte(pricingExampleTable))
			if err == nil {
				t.Errorf("accepted invalid version %q", version)
			}
		})
	}
	for _, tableDigest := range []string{
		strings.TrimPrefix(pricingExampleDigest, "sha256:"),
		"sha256:" + strings.Repeat("A", 64),
		"sha256:" + strings.Repeat("x", 64),
		pricingExampleDigest + "\n",
		digest("different table"),
	} {
		t.Run(fmt.Sprintf("%q", tableDigest), func(t *testing.T) {
			_, err := BuildPricingLayer(PricingRef{Version: "p-1", Digest: tableDigest}, []byte(pricingExampleTable))
			if err == nil {
				t.Errorf("accepted malformed or mismatched digest %q", tableDigest)
			}
		})
	}
}

func TestBuildPricingLayerRejectsInvalidTable(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ name, table string }{
		{name: "BOM", table: "\ufeff" + pricingExampleTable},
		{name: "trailing newline", table: pricingExampleTable + "\n"},
		{name: "non-JCS key order", table: `{"schemaVersion":1,"providers":{}}`},
		{name: "duplicate key", table: `{"providers":{},"schemaVersion":1,"schemaVersion":1}`},
		{name: "invalid UTF-8", table: "{\"providers\":{\"\xff\":{}},\"schemaVersion\":1}"},
		{name: "canonical invalid schema", table: `{"providers":{},"schemaVersion":2}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ref := PricingRef{Version: "p-1", Digest: digest(tt.table)}
			if _, err := BuildPricingLayer(ref, []byte(tt.table)); err == nil {
				t.Fatal("accepted invalid table")
			}
		})
	}
}

func TestBuildPricingLayerTableSize(t *testing.T) {
	t.Parallel()
	const limit = 65_536
	for _, size := range []int{limit, limit + 1} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			table := pricingTableOfSize(t, size)
			layer, err := BuildPricingLayer(PricingRef{Version: "p-1", Digest: digest(table)}, table)
			if size == limit {
				if err != nil || layer.UnpackedBytes != int64(limit) {
					t.Fatalf("build at table size limit: bytes=%d, err=%v", layer.UnpackedBytes, err)
				}
			} else if !errors.Is(err, domain.ErrPricingTableTooLarge) {
				t.Fatalf("build above table size limit: got %v", err)
			}
		})
	}
}

func pricingTableOfSize(t *testing.T, size int) []byte {
	t.Helper()
	const modelCount = 256
	const price = `{"inputNanoUsdPerMillion":1,"outputNanoUsdPerMillion":2}`
	marshal := func(padding int) []byte {
		models := make(map[string]json.RawMessage, modelCount)
		for i := range modelCount {
			width := padding / modelCount
			if i < padding%modelCount {
				width++
			}
			models[fmt.Sprintf("%03d%s", i, strings.Repeat("x", width))] = json.RawMessage(price)
		}
		table, err := json.Marshal(map[string]any{
			"providers":     map[string]any{"example": models},
			"schemaVersion": 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		return table
	}
	table := marshal(size - len(marshal(0)))
	if len(table) != size {
		t.Fatalf("fixture size = %d, want %d", len(table), size)
	}
	return table
}

func TestDesiredPricingRefs(t *testing.T) {
	t.Parallel()
	ref := func(version string) PricingRef {
		return PricingRef{Version: version, Digest: pricingExampleDigest}
	}
	// Republishing the same price bytes produces a distinct version.
	p1, p7, p8, p9, p10, p11 := ref("p-1"), ref("p-7"), ref("p-8"), ref("p-9"), ref("p-10"), ref("p-11")
	for _, tt := range []struct {
		name                      string
		sharedOptIn               bool
		newestFirst, pinned, want []PricingRef
	}{
		{
			name: "opted in with history", sharedOptIn: true,
			newestFirst: []PricingRef{p11, p11, p10, p9, p8, p7, p1},
			pinned:      []PricingRef{p7, p1, p10, p7},
			want:        []PricingRef{p1, p10, p11, p7, p9},
		},
		{
			name: "without opt-in", newestFirst: []PricingRef{p11, p10, p9},
			pinned: []PricingRef{p7, p1, p7}, want: []PricingRef{p1, p7},
		},
		{
			name: "fewer than three publications", sharedOptIn: true,
			newestFirst: []PricingRef{p11, p10}, want: []PricingRef{p10, p11},
		},
		{name: "empty", sharedOptIn: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := DesiredPricingRefs(tt.sharedOptIn, tt.newestFirst, tt.pinned)
			if !slices.Equal(got, tt.want) {
				t.Fatalf("desired = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestCheckCompositeCapacity(t *testing.T) {
	t.Parallel()
	const (
		mib          = 1 << 20
		pricingBytes = 65_535
	)
	eightRevisions := []int64{64 * mib, 64 * mib, 64 * mib, 64 * mib, 64 * mib, 64 * mib, 64 * mib, 64*mib - pricingBytes - 1}
	for _, tt := range []struct {
		name               string
		revisions, price   []int64
		overLimit, invalid bool
	}{
		{name: "exactly 512 MiB", revisions: eightRevisions, price: []int64{pricingBytes, 1}},
		{name: "one byte over", revisions: eightRevisions, price: []int64{pricingBytes, 2}, overLimit: true},
		{
			name: "nine revisions", revisions: append(slices.Clone(eightRevisions), 1), overLimit: true,
		},
		{
			name: "nine pricing layers with eight revisions", revisions: eightRevisions,
			price: []int64{1, 1, 1, 1, 1, 1, 1, 1, 1},
		},
		{name: "revision exceeds 65 MiB", revisions: []int64{65*mib + 1}, overLimit: true},
		{name: "negative revision size", revisions: []int64{-1}, invalid: true},
		{name: "negative pricing size", price: []int64{-1}, invalid: true},
		{name: "would overflow a sum", revisions: []int64{1}, price: []int64{math.MaxInt64}, overLimit: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := CheckCompositeCapacity(tt.revisions, tt.price)
			switch {
			case tt.overLimit:
				if !errors.Is(err, ErrCompositeCapacity) {
					t.Fatalf("got %v, want composite capacity error", err)
				}
			case tt.invalid:
				if err == nil || errors.Is(err, ErrCompositeCapacity) {
					t.Fatalf("got %v, want invalid size error", err)
				}
			default:
				if err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
