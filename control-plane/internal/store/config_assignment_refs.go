package store

import (
	"context"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/configassign"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

// ListConfigAssignmentReferences reads request and input pins in one snapshot.
// Both input delivery paths target the request's submission and write its child
// ID to the receipt. The request's immutable pin supplies the inherited pair.
// A local rejection after a claimed delivery can still hide a remote acceptance.
// A failed request may still have live work after an unconfirmed cancel or Submit.
// For Q7, wait_delivery_failed replaces cancel_unconfirmed in the terminal result.
func (s *Store) ListConfigAssignmentReferences(ctx context.Context, bindingID uuid.UUID) (configassign.RevisionReferences, error) {
	rows, err := s.pool.Query(ctx, `WITH pins AS (
    SELECT r.id, r.actor_submission_id, rev.revision_id, rev.digest,
           (r.status IN ('queued', 'dispatching', 'admitted') OR
            (r.status = 'failed' AND (
                r.last_error = 'cancel_unconfirmed'
                OR (r.dedicated_dispatch_started AND r.actor_submission_id IS NULL)
                OR (r.last_error = 'wait_delivery_failed' AND r.cancel_reason = 'wait_delivery_failed'
                    AND r.cancel_attempts > 0 AND r.cancel_accepted_at IS NULL)
            ))) AS retain_request_pin
    FROM vela.agent_requests r
    JOIN vela.request_config_pins pin ON pin.request_id = r.id
    JOIN vela.agent_config_revisions rev ON rev.id = pin.config_revision_id
    WHERE r.binding_id = $1
)
SELECT revision_id, digest, false AS input_reference FROM pins
WHERE retain_request_pin
UNION
SELECT revision_id, digest, true AS input_reference FROM pins p
WHERE EXISTS (
    SELECT FROM vela.request_input_receipts receipt
    WHERE receipt.request_uuid = p.id AND receipt.wait_id IS NULL AND receipt.kind = 'message'
      AND (receipt.created_submission_id IS NOT NULL OR receipt.state IN ('queued', 'delivering')
           OR (receipt.state = 'rejected' AND receipt.claim_gen > 0 AND p.actor_submission_id IS NOT NULL))
)
ORDER BY input_reference, revision_id, digest`, bindingID)
	if err != nil {
		return configassign.RevisionReferences{}, fmt.Errorf("query assignment references: %w", err)
	}
	defer rows.Close()
	var refs configassign.RevisionReferences
	for rows.Next() {
		var ref domain.ConfigReference
		var input bool
		if err := rows.Scan(&ref.RevisionID, &ref.Digest, &input); err != nil {
			return configassign.RevisionReferences{}, fmt.Errorf("scan assignment reference: %w", err)
		}
		if input {
			refs.InputReferences = append(refs.InputReferences, ref)
		} else {
			refs.RequestPins = append(refs.RequestPins, ref)
		}
	}
	if err := rows.Err(); err != nil {
		return configassign.RevisionReferences{}, fmt.Errorf("read assignment references: %w", err)
	}
	return refs, nil
}
