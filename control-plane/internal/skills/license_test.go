package skills

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

const licenseRepo = "registry.test/skills/license"
const allowedLicenseFields = `,"annotations":{"org.opencontainers.image.licenses":"MIT","io.vela.skill.redistributable":"true"}`

func TestSkillLicenseRequiresVerifiedManifest(t *testing.T) {
	policy := SkillLicensePolicy{TrustedRepositories: []string{licenseRepo}}
	if got := policy.Decide(SkillLicense{}); got.Allowed() || got.Reason != LicenseUnverifiedManifest {
		t.Fatalf("decision without verified manifest = %+v", got)
	}
}

func TestSkillLicenseMetadata(t *testing.T) {
	const id = `"` + spdxAnnotation + `":`
	const flag = `"` + redistributableAnnotation + `":`
	tests := []struct {
		name, metadata, spdxID string
		want                   LicenseReason
	}{
		{name: "MIT", metadata: id + `"MIT",` + flag + `"true"`, spdxID: "MIT", want: LicenseAllowedByManifest},
		{name: "Apache", metadata: id + `"Apache-2.0",` + flag + `"true"`, spdxID: "Apache-2.0", want: LicenseAllowedByManifest},
		{name: "BSD 2", metadata: id + `"BSD-2-Clause",` + flag + `"true"`, spdxID: "BSD-2-Clause", want: LicenseAllowedByManifest},
		{name: "BSD 3", metadata: id + `"BSD-3-Clause",` + flag + `"true"`, spdxID: "BSD-3-Clause", want: LicenseAllowedByManifest},
		{name: "unrelated annotations", metadata: `"org.opencontainers.image.title":"test"`, want: LicenseAllowedByApproval},
		{name: "missing SPDX", metadata: flag + `"true"`, want: LicensePartialMetadata},
		{name: "missing flag", metadata: id + `"MIT"`, want: LicensePartialMetadata},
		{name: "empty SPDX", metadata: id + `"",` + flag + `"true"`, want: LicenseMalformedMetadata},
		{name: "null SPDX", metadata: id + `null,` + flag + `"true"`, want: LicenseMalformedMetadata},
		{name: "boolean flag", metadata: id + `"MIT",` + flag + `true`, want: LicenseMalformedMetadata},
		{name: "uppercase flag", metadata: id + `"MIT",` + flag + `"TRUE"`, want: LicenseMalformedMetadata},
		{name: "false flag", metadata: id + `"MIT",` + flag + `"false"`, want: LicenseRedistributionDenied},
		{name: "unknown SPDX", metadata: id + `"Unknown-1.0",` + flag + `"true"`, want: LicenseSPDXNotAllowed},
		{name: "wrong SPDX case", metadata: id + `"mit",` + flag + `"true"`, want: LicenseSPDXNotAllowed},
		{name: "SPDX whitespace", metadata: id + `"MIT ",` + flag + `"true"`, want: LicenseSPDXNotAllowed},
		{name: "SPDX expression", metadata: id + `"MIT OR Apache-2.0",` + flag + `"true"`, want: LicenseSPDXNotAllowed},
		{name: "custom SPDX", metadata: id + `"LicenseRef-MIT",` + flag + `"true"`, want: LicenseSPDXNotAllowed},
		{name: "duplicate SPDX", metadata: id + `"GPL-3.0-only",` + id + `"MIT",` + flag + `"true"`, want: LicenseDuplicateMetadata},
		{name: "duplicate flag", metadata: id + `"MIT",` + flag + `"false",` + flag + `"true"`, want: LicenseDuplicateMetadata},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			leaf := licenseLeaf([]byte("layer"), `,"annotations":{`+tt.metadata+`}`)
			digest := digestOf(leaf)
			ref := domain.SkillRef{Image: licenseRepo + "@" + digest}
			m, _ := licenseRegistry(t, map[string][]byte{digest: leaf}, nil)
			evidence, err := m.ReadSkillLicense(context.Background(), ref)
			if err != nil {
				t.Fatal(err)
			}
			policy := SkillLicensePolicy{TrustedRepositories: []string{licenseRepo}, ApprovedSkills: []string{ref.Image}}
			got := policy.Decide(evidence)
			want := LicenseDecision{Image: ref.Image, LeafDigest: digest, SPDXID: tt.spdxID, Reason: tt.want}
			if got != want {
				t.Fatalf("decision = %+v, want %+v", got, want)
			}
		})
	}
	for _, tt := range []struct {
		fields string
		want   LicenseReason
	}{
		{fields: `,"annotations":null`, want: LicenseMalformedMetadata},
		{fields: `,"annotations":[]`, want: LicenseMalformedMetadata},
		{fields: `,"annotations":"MIT"`, want: LicenseMalformedMetadata},
		{fields: `,"annotations":{},"annotations":{}`, want: LicenseDuplicateMetadata},
	} {
		t.Run(tt.fields, func(t *testing.T) {
			_, got := extractLicenseMetadata(licenseLeaf([]byte("layer"), tt.fields))
			if got != tt.want {
				t.Fatalf("metadata reason = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestSkillLicenseUsesVerifiedSelectedLeaf(t *testing.T) {
	const denied = `,"annotations":{"org.opencontainers.image.licenses":"MIT","io.vela.skill.redistributable":"false"}`
	annotated := licenseLeaf([]byte("layer"), allowedLicenseFields)
	unannotated := licenseLeaf([]byte("layer"), "")
	indexFor := func(leafDigest string, size int, fields string) []byte {
		return fmt.Appendf(nil, `{"schemaVersion":2,"manifests":[
			{"digest":%q,"size":16,"platform":{"os":"linux","architecture":"arm64"}},
			{"digest":%q,"size":%d,"platform":{"os":"linux","architecture":"amd64"},
			"annotations":{"io.vela.skill.redistributable":"true"}}]%s}`, digestOf(nil), leafDigest, size, fields)
	}
	childIndex := indexFor(digestOf(annotated), len(annotated), denied)
	for _, tt := range []struct {
		name       string
		root, leaf []byte
		childIndex []byte
		wrongRoot  bool
		want       LicenseReason
		wantErr    error
	}{
		{name: "nested indexes deny leaf allows", root: indexFor(digestOf(childIndex), len(childIndex), denied),
			childIndex: childIndex,
			leaf:       annotated, want: LicenseAllowedByManifest},
		{name: "only index allows", root: indexFor(digestOf(unannotated), len(unannotated), allowedLicenseFields),
			leaf: unannotated, want: LicenseMissingMetadata},
		{name: "pinned digest mismatch", root: annotated, wrongRoot: true, wantErr: domain.ErrSkillDigestMismatch},
		{name: "selected digest mismatch", root: indexFor(digestOf(unannotated), len(annotated), allowedLicenseFields),
			leaf: annotated, wantErr: domain.ErrSkillDigestMismatch},
		{name: "selected size mismatch", root: indexFor(digestOf(annotated), len(annotated)+1, allowedLicenseFields),
			leaf: annotated, wantErr: domain.ErrSkillInvalidArtifact},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rootDigest := digestOf(tt.root)
			if tt.wrongRoot {
				rootDigest = digestOf(nil)
			}
			// For mismatch tests the registry serves the selected name with incorrect bytes.
			manifests := map[string][]byte{rootDigest: tt.root, digestOf(annotated): tt.leaf, digestOf(unannotated): tt.leaf}
			if tt.childIndex != nil {
				manifests[digestOf(tt.childIndex)] = tt.childIndex
			}
			m, _ := licenseRegistry(t, manifests, nil)
			ref := domain.SkillRef{Image: licenseRepo + "@" + rootDigest}
			evidence, err := m.ReadSkillLicense(context.Background(), ref)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("license read error = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr != nil {
				return
			}
			policy := SkillLicensePolicy{
				TrustedRepositories: []string{licenseRepo},
				ApprovedSkills:      []string{licenseRepo + "@" + digestOf(tt.leaf), licenseRepo + "-other@" + rootDigest},
			}
			if got := policy.Decide(evidence); got.Reason != tt.want || got.LeafDigest != digestOf(tt.leaf) {
				t.Fatalf("decision = %+v, want reason %q for leaf %s", got, tt.want, digestOf(tt.leaf))
			}
			if tt.want == LicenseMissingMetadata {
				policy = SkillLicensePolicy{ApprovedSkills: []string{ref.Image}}
				if got := policy.Decide(evidence); got.Reason != LicenseAllowedByApproval {
					t.Fatalf("exact index approval = %+v", got)
				}
			}
		})
	}
}

func TestSkillLicenseRechecksPolicyWithWarmMaterialization(t *testing.T) {
	layer := buildLayer(t, false, []tarEntry{{name: "SKILL.md", body: "skill"}})
	for _, tt := range []struct {
		name, fields string
		want         LicenseReason
	}{
		{name: "approval removed", want: LicenseMissingMetadata},
		{name: "trust removed", want: LicenseUntrustedRepository, fields: allowedLicenseFields},
	} {
		t.Run(tt.name, func(t *testing.T) {
			leaf := licenseLeaf(layer, tt.fields)
			digest := digestOf(leaf)
			m, manifestHits := licenseRegistry(t, map[string][]byte{digest: leaf}, layer)
			ref := domain.SkillRef{Image: licenseRepo + "@" + digest}
			ctx := context.Background()
			agentID := uuid.New()
			refs := []domain.SkillRef{ref}
			if _, err := m.Materialize(ctx, "tenant", agentID, refs); err != nil {
				t.Fatal(err)
			}
			if _, err := m.Materialize(ctx, "tenant", agentID, refs); err != nil || manifestHits.Load() != 1 {
				t.Fatalf("materialization cache miss: manifests = %d, err = %v", manifestHits.Load(), err)
			}
			evidence, err := m.ReadSkillLicense(ctx, ref)
			if err != nil {
				t.Fatal(err)
			}
			policy := SkillLicensePolicy{TrustedRepositories: []string{licenseRepo}, ApprovedSkills: []string{ref.Image}}
			if got := policy.Decide(evidence); !got.Allowed() {
				t.Fatalf("decision before revocation = %+v", got)
			}
			evidence, err = m.ReadSkillLicense(ctx, ref)
			if err != nil || manifestHits.Load() != 3 {
				t.Fatalf("fresh manifest reads = %d, want 3, err = %v", manifestHits.Load(), err)
			}
			policy = SkillLicensePolicy{TrustedRepositories: []string{"registry.test/skills"}}
			if tt.want == LicenseUntrustedRepository {
				policy.ApprovedSkills = []string{ref.Image}
			}
			if got := policy.Decide(evidence); got.Allowed() || got.Reason != tt.want {
				t.Fatalf("decision after revocation = %+v, want %q", got, tt.want)
			}
		})
	}
}

func TestSkillLicenseDoesNotReplaceLayerVerification(t *testing.T) {
	leaf := licenseLeaf([]byte("expected"), allowedLicenseFields)
	digest := digestOf(leaf)
	m, _ := licenseRegistry(t, map[string][]byte{digest: leaf}, []byte("modified"))
	ref := domain.SkillRef{Image: licenseRepo + "@" + digest}
	evidence, err := m.ReadSkillLicense(context.Background(), ref)
	if err != nil {
		t.Fatal(err)
	}
	policy := SkillLicensePolicy{TrustedRepositories: []string{licenseRepo}}
	if got := policy.Decide(evidence); !got.Allowed() {
		t.Fatalf("decision = %+v", got)
	}
	_, err = m.Materialize(context.Background(), "tenant", uuid.New(), []domain.SkillRef{ref})
	if !errors.Is(err, domain.ErrSkillDigestMismatch) {
		t.Fatalf("materialization error = %v, want layer digest mismatch", err)
	}
}

func licenseLeaf(layer []byte, fields string) []byte {
	return fmt.Appendf(nil, `{"schemaVersion":2,"layers":[{"digest":%q,"size":%d}]%s}`, digestOf(layer), len(layer), fields)
}

func licenseRegistry(t *testing.T, manifests map[string][]byte, layer []byte) (*Materializer, *atomic.Int32) {
	t.Helper()
	var manifestHits atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v2/skills/license/manifests/{digest}", func(w http.ResponseWriter, r *http.Request) {
		manifestHits.Add(1)
		data, ok := manifests[r.PathValue("digest")]
		if !ok {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(data)
	})
	mux.HandleFunc("GET /v2/skills/license/blobs/{digest}", func(w http.ResponseWriter, r *http.Request) {
		if layer == nil {
			t.Error("license metadata read requested a blob")
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(layer)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &Materializer{Root: tempDir(t), RegistryURL: srv.URL}, &manifestHits
}
