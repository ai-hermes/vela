package configassign

import (
	"slices"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

func TestCompute(t *testing.T) {
	caps := DefaultCaps()
	a, b := domain.ConfigReference{Digest: "a"}, domain.ConfigReference{Digest: "b"}
	sizes := map[string]int64{"a": 1, "b": 1}
	eight := []string{"a", "b", "c", "d", "e", "f", "g", "h"}
	nine := append(slices.Clone(eight), "i")
	revisions := make([]domain.ConfigReference, 0, len(nine))
	countSizes := make(map[string]int64, len(nine))
	boundarySizes := make(map[string]int64, len(nine))
	for _, digest := range nine {
		revisions = append(revisions, domain.ConfigReference{Digest: digest})
		countSizes[digest] = 1 << 20
		boundarySizes[digest] = 63 << 20
	}
	var cases = []struct {
		name string
		in   Inputs
		want Decision
	}{
		{"no active revision", Inputs{}, Decision{}},
		{"duplicate digests", Inputs{ActiveDigest: "b", References: RevisionReferences{RequestPins: []domain.ConfigReference{b, a, a}, InputReferences: []domain.ConfigReference{b}}, RevisionBytes: sizes},
			Decision{Desired: []string{"a", "b"}, NextMounted: []string{"a", "b"}, SwitchNeeded: true}},
		{"past deadline remains live", Inputs{References: RevisionReferences{RequestPins: []domain.ConfigReference{a}}, RevisionBytes: sizes},
			Decision{Desired: []string{"a"}, NextMounted: []string{"a"}, SwitchNeeded: true}},
		{"terminal parent with child", Inputs{References: RevisionReferences{InputReferences: []domain.ConfigReference{a}}, Mounted: []string{"extra", "a"}, RevisionBytes: sizes},
			Decision{Desired: []string{"a"}, NextMounted: []string{"extra", "a"}}},
		{"unreconciled receipt", Inputs{ActiveDigest: "a", References: RevisionReferences{InputReferences: []domain.ConfigReference{b}}, Mounted: []string{"a"}, RevisionBytes: sizes},
			Decision{Desired: []string{"a", "b"}, NextMounted: []string{"a", "b"}, SwitchNeeded: true}},
		{"eighth revision at 512 MiB including pricing", Inputs{References: RevisionReferences{RequestPins: revisions[:8]}, Mounted: eight[:7], RevisionBytes: boundarySizes, NonRevisionBytes: 8 << 20},
			Decision{Desired: eight, NextMounted: eight, SwitchNeeded: true}},
		{"eighth small revision fits the count cap", Inputs{References: RevisionReferences{RequestPins: revisions[:8]}, Mounted: eight[:7], RevisionBytes: countSizes},
			Decision{Desired: eight, NextMounted: eight, SwitchNeeded: true}},
		{"ninth small revision exceeds the count cap", Inputs{References: RevisionReferences{RequestPins: revisions}, Mounted: eight, RevisionBytes: countSizes},
			Decision{Desired: nine, NextMounted: eight, SwitchNeeded: true, BlockedReason: Capacity}},
		{"one byte over 512 MiB", Inputs{References: RevisionReferences{RequestPins: revisions[:8]}, Mounted: []string{"extra", "g", "a"}, RevisionBytes: boundarySizes, NonRevisionBytes: (8 << 20) + 1},
			Decision{Desired: eight, NextMounted: []string{"extra", "g", "a"}, SwitchNeeded: true, BlockedReason: Capacity}},
		{"seven revisions exceed only the composite cap", Inputs{References: RevisionReferences{RequestPins: revisions[:7]}, Mounted: eight[:6], RevisionBytes: boundarySizes, NonRevisionBytes: (71 << 20) + 1},
			Decision{Desired: eight[:7], NextMounted: eight[:6], SwitchNeeded: true, BlockedReason: Capacity}},
		{"one byte over 65 MiB", Inputs{ActiveDigest: "a", Mounted: []string{"old"}, RevisionBytes: map[string]int64{"a": (65 << 20) + 1}},
			Decision{Desired: []string{"a"}, NextMounted: []string{"old"}, SwitchNeeded: true, BlockedReason: Capacity}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Compute(tc.in, caps)
			if err != nil || !slices.Equal(got.Desired, tc.want.Desired) || !slices.Equal(got.Retainable, tc.want.Desired) ||
				!slices.Equal(got.NextMounted, tc.want.NextMounted) || got.SwitchNeeded != tc.want.SwitchNeeded || got.BlockedReason != tc.want.BlockedReason {
				t.Fatalf("Compute = %+v, %v, want %+v with retainable equal to desired", got, err, tc.want)
			}
		})
	}
}

func TestComputeMissingSizeKeepsMountedSet(t *testing.T) {
	old := []string{"old"}
	got, err := Compute(Inputs{ActiveDigest: "new", Mounted: old}, DefaultCaps())
	if err == nil || !slices.Equal(got.NextMounted, old) {
		t.Fatalf("Compute = %+v, %v, want size error with the current mount", got, err)
	}
}
