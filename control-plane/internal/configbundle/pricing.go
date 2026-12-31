package configbundle

import (
	"archive/tar"
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/configassign"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

const (
	maxPricingTableBytes = 64 << 10
	sharedPricingKeep    = 3
)

var (
	pricingVersionPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)
	pricingDigestPattern  = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

	ErrCompositeCapacity = errors.New("config bundle exceeds composite capacity")
)

// PricingRef identifies an immutable published table by both version and digest.
type PricingRef struct {
	Version string
	Digest  string
}

// PricingLayer contains an uncompressed OCI layer and its extracted file size.
type PricingLayer struct {
	Layer         []byte
	DiffID        string
	UnpackedBytes int64
}

// BuildPricingLayer packages the original published JCS bytes for the runtime mount.
func BuildPricingLayer(ref PricingRef, canonicalTable []byte) (PricingLayer, error) {
	if !pricingVersionPattern.MatchString(ref.Version) || !pricingDigestPattern.MatchString(ref.Digest) {
		return PricingLayer{}, errors.New("invalid pricing reference")
	}
	if len(canonicalTable) > maxPricingTableBytes {
		return PricingLayer{}, domain.ErrPricingTableTooLarge
	}
	if bytes.HasPrefix(canonicalTable, []byte("\xef\xbb\xbf")) {
		return PricingLayer{}, errors.New("pricing table has a BOM")
	}
	canonical, tableDigest, err := domain.ParsePricingTable(canonicalTable)
	if err != nil {
		return PricingLayer{}, fmt.Errorf("validate published pricing table: %w", err)
	}
	if !bytes.Equal(canonical, canonicalTable) {
		return PricingLayer{}, errors.New("pricing table is not JCS")
	}
	if tableDigest != ref.Digest {
		return PricingLayer{}, errors.New("pricing table digest mismatch")
	}

	versionDir := "pricing/" + ref.Version
	digestDir := versionDir + "/sha256-" + ref.Digest[len("sha256:"):]
	entries := []archiveEntry{
		dirEntry("pricing"),
		dirEntry(versionDir),
		dirEntry(digestDir),
		fileEntry(digestDir+"/table.json", canonicalTable),
	}
	var output bytes.Buffer
	archive := tar.NewWriter(&output)
	for _, entry := range entries {
		entry.header.Format = tar.FormatUSTAR
		entry.header.ModTime = time.Unix(0, 0).UTC()
		if err := archive.WriteHeader(&entry.header); err != nil {
			return PricingLayer{}, fmt.Errorf("write pricing layer header: %w", err)
		}
		if err := entry.writeTo(archive); err != nil {
			return PricingLayer{}, fmt.Errorf("write pricing layer entry: %w", err)
		}
	}
	if err := archive.Close(); err != nil {
		return PricingLayer{}, fmt.Errorf("finish pricing layer: %w", err)
	}
	layer := output.Bytes()
	return PricingLayer{Layer: layer, DiffID: digest(layer), UnpackedBytes: int64(len(canonicalTable))}, nil
}

// DesiredPricingRefs combines the binding's nonterminal request pins with up
// to three distinct publications for an opted-in shared binding. Publications
// must be in newest-first publication order. Results sort by version and digest.
func DesiredPricingRefs(sharedOptIn bool, newestFirst, pinned []PricingRef) []PricingRef {
	desired := make(map[PricingRef]struct{}, len(pinned))
	if sharedOptIn {
		for _, ref := range newestFirst {
			desired[ref] = struct{}{}
			if len(desired) == sharedPricingKeep {
				break
			}
		}
	}
	for _, ref := range pinned {
		desired[ref] = struct{}{}
	}
	return slices.SortedFunc(maps.Keys(desired), func(a, b PricingRef) int {
		return cmp.Or(cmp.Compare(a.Version, b.Version), cmp.Compare(a.Digest, b.Digest))
	})
}

// CheckCompositeCapacity applies Q9 to the unpacked sizes of the desired layers.
func CheckCompositeCapacity(revisionBytes, pricingBytes []int64) error {
	caps := configassign.DefaultCaps()
	if len(revisionBytes) > caps.MaxRevisions {
		return fmt.Errorf("%w: more than %d revision layers", ErrCompositeCapacity, caps.MaxRevisions)
	}
	for _, size := range revisionBytes {
		if size > caps.MaxRevisionBytes {
			return fmt.Errorf("%w: revision layer exceeds %d unpacked bytes", ErrCompositeCapacity, caps.MaxRevisionBytes)
		}
	}
	remaining := caps.MaxCompositeBytes
	for _, sizes := range [][]int64{revisionBytes, pricingBytes} {
		for _, size := range sizes {
			if size < 0 {
				return errors.New("unpacked layer size must be nonnegative")
			}
			if size > remaining {
				return fmt.Errorf("%w: layers exceed %d unpacked bytes", ErrCompositeCapacity, caps.MaxCompositeBytes)
			}
			remaining -= size
		}
	}
	return nil
}
