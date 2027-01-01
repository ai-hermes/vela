package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Admission holds FOR KEY SHARE on the request's Agent before calling this.
// Activation and archival take FOR UPDATE on the same Agent row.
func pinRequestConfigTx(ctx context.Context, tx pgx.Tx, requestID uuid.UUID) error {
	_, err := tx.Exec(ctx, `
INSERT INTO vela.request_config_pins (request_id, config_revision_id)
SELECT req.id, rev.id
FROM vela.agent_requests req
JOIN vela.binding_config_gates gate ON gate.binding_id = req.binding_id AND gate.mode = 'verify'
JOIN vela.agent_config_revisions rev
    ON rev.tenant_id = req.tenant_id AND rev.agent_id = req.agent_id AND rev.status = 'active'
WHERE req.id = $1`, requestID)
	if err != nil {
		return fmt.Errorf("pin active config revision for request %s: %w", requestID, err)
	}
	return nil
}

// GetRequestConfigPin returns nil for requests admitted without a config pin.
func (s *Store) GetRequestConfigPin(ctx context.Context, requestID uuid.UUID) (*domain.ConfigReference, error) {
	return readRequestConfigPin(ctx, s.pool, requestID)
}

func readRequestConfigPin(ctx context.Context, conn db.DBTX, requestID uuid.UUID) (*domain.ConfigReference, error) {
	var ref domain.ConfigReference
	err := conn.QueryRow(ctx, `
SELECT rev.revision_id, rev.digest
FROM vela.request_config_pins pin
JOIN vela.agent_config_revisions rev ON rev.id = pin.config_revision_id
WHERE pin.request_id = $1`, requestID).Scan(&ref.RevisionID, &ref.Digest)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read config pin for request %s: %w", requestID, err)
	}
	return &ref, nil
}
