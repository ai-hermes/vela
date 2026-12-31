import { defineDocFamily } from "@earendil-works/pi-durable";

// Session documents are partitioned by harness and keyed here by submission ID.
// Encode tenantId as JSON text so even NUL and lone surrogates round-trip through jsonb.
type StoredIdentity = { tenantIdJson: string; agentId: string };

export const SubmissionIdentityDoc = defineDocFamily<StoredIdentity, StoredIdentity>({
  kind: "vela.submission-identity",
  version: 1,
  scope: "session",
  family: true,
  initial: (identity) => identity,
  checkpointWhen: () => true,
});
