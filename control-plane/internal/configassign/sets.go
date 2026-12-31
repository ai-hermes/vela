package configassign

import (
	"fmt"
	"maps"
	"slices"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

type RevisionReferences struct {
	RequestPins     []domain.ConfigReference
	InputReferences []domain.ConfigReference
}

type Caps struct {
	MaxRevisions      int
	MaxRevisionBytes  int64
	MaxCompositeBytes int64
}

func DefaultCaps() Caps {
	return Caps{MaxRevisions: 8, MaxRevisionBytes: 65 << 20, MaxCompositeBytes: 512 << 20}
}

const Capacity = "capacity"

type Inputs struct {
	ActiveDigest     string
	References       RevisionReferences
	Mounted          []string
	RevisionBytes    map[string]int64
	NonRevisionBytes int64 // Unpacked bytes outside revisions/, including pricing/.
}

type Decision struct {
	Desired    []string
	Retainable []string
	// NextMounted is the proposed set after a successful switch, or the current set if deferred.
	NextMounted   []string
	SwitchNeeded  bool // At least one desired digest is missing, even if capacity defers the switch.
	BlockedReason string
}

func Compute(in Inputs, caps Caps) (Decision, error) {
	required := make(map[string]struct{})
	for _, refs := range [][]domain.ConfigReference{in.References.RequestPins, in.References.InputReferences} {
		for _, ref := range refs {
			required[ref.Digest] = struct{}{}
		}
	}
	required[in.ActiveDigest] = struct{}{}
	delete(required, "")
	desired := slices.Sorted(maps.Keys(required))
	decision := Decision{Desired: desired, Retainable: slices.Clone(desired), NextMounted: slices.Clone(in.Mounted)}
	mounted := make(map[string]struct{}, len(in.Mounted))
	for _, digest := range in.Mounted {
		mounted[digest] = struct{}{}
	}
	for _, digest := range desired {
		if _, ok := mounted[digest]; !ok {
			decision.SwitchNeeded = true
			break
		}
	}

	if caps.MaxRevisions < 0 || caps.MaxRevisionBytes < 0 || caps.MaxCompositeBytes < 0 || in.NonRevisionBytes < 0 {
		return decision, fmt.Errorf("revision caps and non-revision bytes must be nonnegative")
	}
	if len(desired) > caps.MaxRevisions || in.NonRevisionBytes > caps.MaxCompositeBytes {
		decision.BlockedReason = Capacity
		return decision, nil
	}
	remaining := caps.MaxCompositeBytes - in.NonRevisionBytes
	for _, digest := range desired {
		size, ok := in.RevisionBytes[digest]
		if !ok || size < 0 {
			return decision, fmt.Errorf("missing or invalid unpacked size for revision %q", digest)
		}
		if size > caps.MaxRevisionBytes || size > remaining {
			decision.BlockedReason = Capacity
			return decision, nil
		}
		remaining -= size
	}
	if decision.SwitchNeeded {
		decision.NextMounted = slices.Clone(desired)
	}
	return decision, nil
}
