package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// GetRequestProducedArtifacts returns the immutable settlement-time snapshot
// for a request, or nil when it settled without imported artifacts. Event
// payloads replay this snapshot; GET detail keeps live artifact visibility.
func (s *Store) GetRequestProducedArtifacts(ctx context.Context, tenantID string, requestID uuid.UUID) (json.RawMessage, error) {
	raw, err := s.queries.GetRequestProducedArtifacts(ctx, db.GetRequestProducedArtifactsParams{
		RequestID: requestID, TenantID: tenantID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get produced artifacts for request %s: %w", requestID, err)
	}
	return json.RawMessage(raw), nil
}

// setRequestProducedArtifactsTx stores the snapshot inside the settlement
// transaction so the parent resolution, callback outbox and terminal SSE
// replay observe the same imported rows even after later deletion or expiry.
func setRequestProducedArtifactsTx(ctx context.Context, q *db.Queries, requestID uuid.UUID,
	tenantID string, produced json.RawMessage) error {
	if len(produced) == 0 {
		return nil
	}
	if err := q.SetRequestProducedArtifacts(ctx, db.SetRequestProducedArtifactsParams{
		RequestID: requestID, TenantID: tenantID, Artifacts: produced,
	}); err != nil {
		return fmt.Errorf("store produced artifacts for request %s: %w", requestID, err)
	}
	return nil
}
