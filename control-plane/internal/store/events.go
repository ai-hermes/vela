package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	maxEventWaitKeyRunes = 200
	// Timer timestamps are model-supplied; keep them representable by
	// PostgreSQL timestamptz and the timeout scanner's millisecond route check.
	minEventTimerUnixMilli int64 = -62135596800000 // 0001-01-01T00:00:00Z
	maxEventTimerUnixMilli int64 = 253402300799999 // 9999-12-31T23:59:59.999Z
)

type eventWaitPlan struct {
	route      []byte
	deadline   time.Time
	supported  bool
	resolution []byte
}

// prepareEventWait parses an observed runtime event pending's arguments into a
// route/deadline. Unknown sources or malformed required arguments are resolved
// immediately as error(code:"unsupported", source:"runtime") so an
// unsupported event wait never stays open forever (waits design §5.3).
func prepareEventWait(pending domain.PendingInput, now time.Time) (eventWaitPlan, error) {
	plan := eventWaitPlan{deadline: waitDeadline(pending, now)}
	var args struct {
		Source *string `json:"source"`
		Key    *string `json:"key"`
		At     *int64  `json:"at"`
	}
	parseErr := json.Unmarshal(bytes.TrimSpace(pending.Arguments), &args)
	source := ""
	if parseErr == nil && args.Source != nil {
		source = *args.Source
	}
	unsupported := func(message string) (eventWaitPlan, error) {
		rawRoute, err := json.Marshal(map[string]string{"source": truncateProtectedText(source, 64)})
		if err != nil {
			return eventWaitPlan{}, fmt.Errorf("marshal unsupported event route: %w", err)
		}
		rawResolution, err := json.Marshal(map[string]string{"code": "unsupported", "message": message})
		if err != nil {
			return eventWaitPlan{}, fmt.Errorf("marshal unsupported event resolution: %w", err)
		}
		plan.route = rawRoute
		plan.resolution = rawResolution
		plan.supported = false
		return plan, nil
	}
	if parseErr != nil {
		return unsupported("invalid event wait arguments")
	}
	switch source {
	case "webhook":
		if args.Key == nil || strings.TrimSpace(*args.Key) == "" ||
			utf8.RuneCountInString(*args.Key) > maxEventWaitKeyRunes {
			return unsupported("invalid event wait key")
		}
		rawRoute, err := json.Marshal(struct {
			Source string `json:"source"`
			Key    string `json:"key"`
		}{Source: "webhook", Key: *args.Key})
		if err != nil {
			return eventWaitPlan{}, fmt.Errorf("marshal webhook event route: %w", err)
		}
		plan.route = rawRoute
		plan.supported = true
		return plan, nil
	case "timer":
		if args.At == nil || *args.At < minEventTimerUnixMilli || *args.At > maxEventTimerUnixMilli {
			return unsupported("invalid event wait timer")
		}
		rawRoute, err := json.Marshal(struct {
			Source string `json:"source"`
			At     int64  `json:"at"`
		}{Source: "timer", At: *args.At})
		if err != nil {
			return eventWaitPlan{}, fmt.Errorf("marshal timer event route: %w", err)
		}
		plan.route = rawRoute
		at := time.UnixMilli(*args.At).UTC()
		if at.Before(plan.deadline) {
			plan.deadline = at
		}
		plan.supported = true
		return plan, nil
	default:
		if source == "" {
			return unsupported("unsupported event wait source")
		}
		return unsupported("unsupported event wait source: " + truncateProtectedText(source, 64))
	}
}

// ResolveWebhookEvent resolves all open webhook event waits for
// (tenant_id, key) to result{output: payload} with source=event. Requests are
// locked in ascending id order before their waits (lock-order invariant), and
// the conditional open -> resolved update makes first writer win against
// timeout/cancel/input. It returns the waits actually resolved for auditing.
func (s *Store) ResolveWebhookEvent(ctx context.Context, tenantID, key string, payload json.RawMessage) ([]domain.ResolvedEventWait, error) {
	if tenantID == "" || key == "" {
		return nil, errors.New("tenant id and event key are required")
	}
	resolution, err := json.Marshal(struct {
		Output json.RawMessage `json:"output"`
	}{Output: payload})
	if err != nil {
		return nil, fmt.Errorf("marshal webhook event resolution: %w", err)
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin webhook event transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	candidates, err := q.ListOpenWebhookEventWaitRequests(ctx, db.ListOpenWebhookEventWaitRequestsParams{
		TenantID: tenantID, Key: key,
	})
	if err != nil {
		return nil, fmt.Errorf("list open webhook event waits: %w", err)
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	harnessByRequest := make(map[uuid.UUID]string, len(candidates))
	lockedRequestIDs := make([]uuid.UUID, 0, len(candidates))
	for _, candidate := range candidates {
		if _, lockErr := q.GetRequestForWaitUpdate(ctx, candidate.RequestUUID); lockErr != nil {
			if errors.Is(lockErr, pgx.ErrNoRows) {
				continue
			}
			return nil, fmt.Errorf("lock request %s for webhook event: %w", candidate.RequestUUID, lockErr)
		}
		harnessByRequest[candidate.RequestUUID] = candidate.HarnessID
		lockedRequestIDs = append(lockedRequestIDs, candidate.RequestUUID)
	}
	if len(lockedRequestIDs) == 0 {
		return nil, nil
	}
	rows, err := q.ResolveWebhookEventWaits(ctx, db.ResolveWebhookEventWaitsParams{
		TenantID: tenantID, Key: key, Resolution: resolution, RequestUUIDs: lockedRequestIDs,
	})
	if err != nil {
		return nil, fmt.Errorf("resolve webhook event waits: %w", err)
	}
	touched := make(map[uuid.UUID]bool, len(lockedRequestIDs))
	resolved := make([]domain.ResolvedEventWait, 0, len(rows))
	for _, row := range rows {
		if !touched[row.RequestUUID] {
			if _, touchErr := q.TouchRequestUpdatedAt(ctx, row.RequestUUID); touchErr != nil {
				return nil, fmt.Errorf("touch request %s after webhook event: %w", row.RequestUUID, touchErr)
			}
			touched[row.RequestUUID] = true
		}
		item := domain.ResolvedEventWait{
			ID: row.ID, TenantID: row.TenantID, AgentID: row.AgentID,
			HarnessID: harnessByRequest[row.RequestUUID], RequestUUID: row.RequestUUID,
			Kind: row.Kind,
		}
		if row.SubmissionID.Valid {
			value := row.SubmissionID.Int64
			item.SubmissionID = &value
		}
		if row.PendingID.Valid {
			value := row.PendingID.String
			item.PendingID = &value
		}
		if row.Name.Valid {
			value := row.Name.String
			item.Name = &value
		}
		if row.ChildRequestID.Valid {
			value := row.ChildRequestID.UUID
			item.ChildRequestID = &value
		}
		resolved = append(resolved, item)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit webhook event resolution: %w", err)
	}
	return resolved, nil
}
