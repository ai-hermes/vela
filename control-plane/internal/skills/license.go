package skills

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"unicode/utf8"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

const (
	spdxAnnotation            = "org.opencontainers.image.licenses"
	redistributableAnnotation = "io.vela.skill.redistributable"
	skillLicensePolicyVersion = "v1"
)

// LicenseReason is a stable, log-safe outcome code for redistribution policy.
type LicenseReason string

const (
	LicenseAllowedByManifest    LicenseReason = "allowed_by_manifest"
	LicenseAllowedByApproval    LicenseReason = "allowed_by_approval"
	LicenseUnverifiedManifest   LicenseReason = "unverified_manifest"
	LicenseMissingMetadata      LicenseReason = "missing_metadata"
	LicensePartialMetadata      LicenseReason = "partial_metadata"
	LicenseDuplicateMetadata    LicenseReason = "duplicate_metadata"
	LicenseMalformedMetadata    LicenseReason = "malformed_metadata"
	LicenseRedistributionDenied LicenseReason = "redistribution_denied"
	LicenseSPDXNotAllowed       LicenseReason = "spdx_not_allowed"
	LicenseUntrustedRepository  LicenseReason = "untrusted_repository"
)

// SkillLicense is evidence read from a digest-verified selected leaf manifest.
type SkillLicense struct {
	image, repository, leafDigest, spdxID string
	metadataIssue                         LicenseReason
}

// SkillLicensePolicy supplies the current v1 redistribution policy.
type SkillLicensePolicy struct {
	TrustedRepositories []string // Exact parsed registry/repository names.
	ApprovedSkills      []string // Exact original registry/repository@sha256:digest refs.
}

// LicenseDecision binds a policy outcome to the original pin and selected leaf.
type LicenseDecision struct {
	Image, LeafDigest, SPDXID string
	Reason                    LicenseReason
}

// Allowed reports whether the policy authorizes redistribution.
func (d LicenseDecision) Allowed() bool {
	return d.Reason == LicenseAllowedByManifest || d.Reason == LicenseAllowedByApproval
}

func (d LicenseDecision) AuditEvidence() domain.SkillLicenseAuditDecision {
	evidence := domain.SkillLicenseAuditDecision{
		Image: d.Image, LeafDigest: d.LeafDigest, SPDXID: d.SPDXID,
		Source: "oci_manifest", PolicyVersion: skillLicensePolicyVersion,
		Decision: "deny", ReasonCode: string(d.Reason),
	}
	if d.Allowed() {
		evidence.Decision = "allow"
	}
	if d.Reason == LicenseAllowedByApproval {
		evidence.Source = "operations_approval"
	}
	return evidence
}

// Decide evaluates the verified evidence against the policy supplied for this call.
func (p SkillLicensePolicy) Decide(license SkillLicense) LicenseDecision {
	decision := LicenseDecision{Image: license.image, LeafDigest: license.leafDigest, SPDXID: license.spdxID}
	switch {
	case license.leafDigest == "":
		decision.Reason = LicenseUnverifiedManifest
	case license.metadataIssue == LicenseMissingMetadata && slices.Contains(p.ApprovedSkills, license.image):
		decision.Reason = LicenseAllowedByApproval
	case license.metadataIssue != "":
		decision.Reason = license.metadataIssue
	case !slices.Contains(p.TrustedRepositories, license.repository):
		decision.Reason = LicenseUntrustedRepository
	default:
		decision.Reason = LicenseAllowedByManifest
	}
	return decision
}

// ReadSkillLicense fetches fresh manifest evidence even on a warm extraction
// cache. Layer downloads and verification still belong to Materialize.
func (m *Materializer) ReadSkillLicense(ctx context.Context, ref domain.SkillRef) (SkillLicense, error) {
	if err := ctx.Err(); err != nil {
		return SkillLicense{}, err
	}
	image, err := domain.ParseSkillImage(ref.Image)
	if err != nil {
		return SkillLicense{}, err
	}
	rules, err := m.effectiveAllowlist()
	if err != nil {
		return SkillLicense{}, errors.New("invalid skill registry allowlist")
	}
	baseURL := m.registryBaseFor(image, rules)
	credential, err := m.resolveRegistryCredential(ctx, ref.CredentialRef, baseURL)
	if err != nil {
		return SkillLicense{}, err
	}
	client := m.newHTTPClient(rules)
	defer client.CloseIdleConnections()
	session := newFetchSession(m, client, rules, credential, image.Repository)
	budget := &materializeBudget{maxDownload: m.maxTotalDownload()}
	leaf, err := m.fetchPinnedManifest(ctx, session, baseURL, escapeRepository(image.Repository), image.Digest, budget)
	if err != nil {
		return SkillLicense{}, err
	}
	spdxID, issue := extractLicenseMetadata(leaf.raw)
	return SkillLicense{
		image: ref.Image, repository: image.Registry + "/" + image.Repository,
		leafDigest: leaf.digest, spdxID: spdxID, metadataIssue: issue,
	}, nil
}

// The selected manifest has already passed JSON validation. Read its keys in
// order so encoding/json's last-value-wins behavior cannot mask duplicates.
func extractLicenseMetadata(raw []byte) (string, LicenseReason) {
	if !utf8.Valid(raw) {
		return "", LicenseMalformedMetadata
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		return "", LicenseMalformedMetadata
	}
	var annotations json.RawMessage
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return "", LicenseMalformedMetadata
		}
		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			return "", LicenseMalformedMetadata
		}
		if key == "annotations" {
			if annotations != nil {
				return "", LicenseDuplicateMetadata
			}
			annotations = value
		}
	}
	if annotations == nil {
		return "", LicenseMissingMetadata
	}
	return readLicenseAnnotations(annotations)
}

func readLicenseAnnotations(raw json.RawMessage) (string, LicenseReason) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if token, err := dec.Token(); err != nil || token != json.Delim('{') {
		return "", LicenseMalformedMetadata
	}
	values := make(map[string]string)
	for dec.More() {
		token, err := dec.Token()
		key, ok := token.(string)
		if err != nil || !ok {
			return "", LicenseMalformedMetadata
		}
		if _, exists := values[key]; exists {
			return "", LicenseDuplicateMetadata
		}
		var value *string
		if err := dec.Decode(&value); err != nil || value == nil {
			return "", LicenseMalformedMetadata
		}
		values[key] = *value
	}
	id, hasID := values[spdxAnnotation]
	flag, hasFlag := values[redistributableAnnotation]
	switch {
	case !hasID && !hasFlag:
		return "", LicenseMissingMetadata
	case !hasID || !hasFlag:
		return "", LicensePartialMetadata
	case id == "":
		return "", LicenseMalformedMetadata
	case flag == "false":
		return "", LicenseRedistributionDenied
	case flag != "true":
		return "", LicenseMalformedMetadata
	}
	switch id {
	case "MIT", "Apache-2.0", "BSD-2-Clause", "BSD-3-Clause":
		return id, ""
	default:
		return "", LicenseSPDXNotAllowed
	}
}
