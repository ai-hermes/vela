package store

import (
	"context"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/configassign"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Both input delivery paths target the request's submission and write its child
// ID to the receipt. The request's immutable pin supplies the inherited pair.
// A local rejection after a claimed delivery can still hide a remote acceptance.
// A failed request may still have live work after an unconfirmed cancel or Submit.
// For Q7, wait_delivery_failed replaces cancel_unconfirmed in the terminal result.
const configAssignmentReferencesSQL = `WITH pins AS (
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
      AND ((receipt.created_submission_id IS NOT NULL AND NOT receipt.child_terminal) OR receipt.state IN ('queued', 'delivering')
           OR (receipt.state = 'rejected' AND receipt.claim_gen > 0 AND p.actor_submission_id IS NOT NULL))
)`

// ListConfigAssignmentReferences reads request and input pins in one snapshot.
func (s *Store) ListConfigAssignmentReferences(ctx context.Context, bindingID uuid.UUID) (configassign.RevisionReferences, error) {
	rows, err := s.pool.Query(ctx, configAssignmentReferencesSQL+`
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

// ObserveConfigChildren refreshes a bounded batch on an already verified, awake binding.
func (s *Store) ObserveConfigChildren(ctx context.Context, bindingID uuid.UUID, terminal func(int64) bool) error {
	rows, err := s.pool.Query(ctx, `SELECT i.id, i.created_submission_id
FROM vela.request_input_receipts i JOIN vela.agent_requests r ON r.id = i.request_uuid
JOIN vela.request_config_pins p ON p.request_id = r.id
JOIN vela.binding_config_gates g ON g.binding_id = r.binding_id AND g.mode = 'verify'
WHERE r.binding_id = $1 AND i.state = 'accepted' AND i.wait_id IS NULL AND i.kind = 'message'
  AND i.created_submission_id IS NOT NULL AND NOT i.child_terminal
ORDER BY i.child_checked_at NULLS FIRST, i.id LIMIT 8`, bindingID)
	if err != nil {
		return err
	}
	type child struct {
		ID                  uuid.UUID
		CreatedSubmissionID int64
	}
	children, err := pgx.CollectRows(rows, pgx.RowToStructByPos[child])
	if err != nil {
		return err
	}
	for _, child := range children {
		done := terminal(child.CreatedSubmissionID)
		if _, err := s.pool.Exec(ctx, `UPDATE vela.request_input_receipts SET child_terminal = $3, child_checked_at = clock_timestamp()
WHERE id = $1 AND created_submission_id = $2 AND NOT child_terminal`, child.ID, child.CreatedSubmissionID, done); err != nil {
			return err
		}
	}
	return nil
}
