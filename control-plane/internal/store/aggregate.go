package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

func (s *Store) ListAggregateBindings(ctx context.Context, tenantID string, agentID uuid.UUID) ([]domain.AggregateBinding, error) {
	rows, err := s.queries.ListAggregateBindings(ctx, db.ListAggregateBindingsParams{
		TenantID: tenantID, AgentID: agentID,
	})
	if err != nil {
		return nil, err
	}
	result := make([]domain.AggregateBinding, 0, len(rows))
	for _, row := range rows {
		binding := domain.AggregateBinding{
			TenantID: row.TenantID, AgentID: row.AgentID, AggregateID: row.AggregateID,
			State: row.State, ActorName: row.DesiredActorName,
		}
		if row.ActorUid.Valid {
			binding.ActorUID = row.ActorUid.String
		}
		if row.ActiveBindingID.Valid {
			value := row.ActiveBindingID.UUID
			binding.BindingID = &value
		}
		if row.HarnessID.Valid {
			binding.HarnessID = row.HarnessID.String
		}
		if row.LastActivityAt.Valid {
			value := row.LastActivityAt.Time
			binding.LastActivityAt = &value
		}
		if row.LastError.Valid {
			binding.LastError = row.LastError.String
		}
		if row.CreatedAt.Valid {
			binding.CreatedAt = row.CreatedAt.Time
		}
		if row.UpdatedAt.Valid {
			binding.UpdatedAt = row.UpdatedAt.Time
		}
		result = append(result, binding)
	}
	return result, nil
}

func aggregateBindingRecordFromDB(row db.VelaAggregateBinding) domain.AggregateBindingRecord {
	record := domain.AggregateBindingRecord{
		TenantID: row.TenantID, AgentID: row.AgentID, AggregateID: row.AggregateID,
		DesiredActorName: row.DesiredActorName, State: row.State,
	}
	if row.ActiveBindingID.Valid {
		value := row.ActiveBindingID.UUID
		record.ActiveBindingID = &value
	}
	if row.LeaseOwner.Valid {
		value := row.LeaseOwner.String
		record.LeaseOwner = &value
	}
	if row.LeaseExpiresAt.Valid {
		value := row.LeaseExpiresAt.Time
		record.LeaseExpiresAt = &value
	}
	if row.LastActivityAt.Valid {
		value := row.LastActivityAt.Time
		record.LastActivityAt = &value
	}
	if row.LastError.Valid {
		value := row.LastError.String
		record.LastError = &value
	}
	if row.CreatedAt.Valid {
		record.CreatedAt = row.CreatedAt.Time
	}
	if row.UpdatedAt.Valid {
		record.UpdatedAt = row.UpdatedAt.Time
	}
	return record
}

// ClaimAggregateBinding creates or locks the aggregate mapping row in a short
// transaction. It never holds the row lock across ate-api RPCs.
func (s *Store) ClaimAggregateBinding(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID, desiredActorName, owner string, lease time.Duration) (domain.AggregateClaim, error) {
	if lease <= 0 {
		return domain.AggregateClaim{}, errors.New("provision lease must be positive")
	}
	micros := lease.Microseconds()
	if micros <= 0 {
		micros = 1
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.AggregateClaim{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	if err := q.InsertAggregateBindingPlaceholder(ctx, db.InsertAggregateBindingPlaceholderParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
		DesiredActorName: desiredActorName, LeaseOwner: owner, LeaseMicros: micros,
	}); err != nil {
		return domain.AggregateClaim{}, err
	}
	params := db.GetAggregateBindingForUpdateParams{TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID}
	row, err := q.GetAggregateBindingForUpdate(ctx, params)
	if err != nil {
		return domain.AggregateClaim{}, err
	}
	if row.DesiredActorName != desiredActorName {
		return domain.AggregateClaim{}, fmt.Errorf("aggregate binding actor name mismatch: stored %q expected %q", row.DesiredActorName, desiredActorName)
	}
	var now time.Time
	if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return domain.AggregateClaim{}, err
	}
	record := aggregateBindingRecordFromDB(row)
	switch row.State {
	case "active", "suspended":
		if !row.ActiveBindingID.Valid {
			return domain.AggregateClaim{}, fmt.Errorf("aggregate binding state %s has no active binding", row.State)
		}
		if err := q.TouchAggregateBinding(ctx, db.GetAggregateBindingParams{
			TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
		}); err != nil {
			return domain.AggregateClaim{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return domain.AggregateClaim{}, err
		}
		return domain.AggregateClaim{Outcome: domain.AggregateClaimReuse, BindingID: row.ActiveBindingID.UUID, Record: record}, nil
	case "provisioning":
		leaseValid := row.LeaseExpiresAt.Valid && row.LeaseExpiresAt.Time.After(now)
		if leaseValid && row.LeaseOwner.Valid && row.LeaseOwner.String != "" && row.LeaseOwner.String != owner {
			if err := tx.Commit(ctx); err != nil {
				return domain.AggregateClaim{}, err
			}
			return domain.AggregateClaim{Outcome: domain.AggregateClaimWait, Record: record}, nil
		}
	case "failed", "retired", "deleting":
		// Reclaimable below.
	default:
		return domain.AggregateClaim{}, fmt.Errorf("aggregate binding has unknown state %q", row.State)
	}
	claimed, err := q.ClaimAggregateBinding(ctx, db.ClaimAggregateBindingParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
		LeaseOwner: owner, LeaseMicros: micros,
	})
	if err != nil {
		return domain.AggregateClaim{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.AggregateClaim{}, err
	}
	return domain.AggregateClaim{Outcome: domain.AggregateClaimClaimed, Record: aggregateBindingRecordFromDB(claimed)}, nil
}

func (s *Store) GetAggregateBinding(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) (domain.AggregateBindingRecord, error) {
	row, err := s.queries.GetAggregateBinding(ctx, db.GetAggregateBindingParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
	})
	if err != nil {
		return domain.AggregateBindingRecord{}, err
	}
	return aggregateBindingRecordFromDB(row), nil
}

// CommitAggregateBinding inserts the immutable aggregate binding row and
// points aggregate_bindings at it in one transaction.
func (s *Store) CommitAggregateBinding(ctx context.Context, binding domain.Binding, owner string) (uuid.UUID, error) {
	if binding.AggregateID == nil || *binding.AggregateID == "" {
		return uuid.Nil, errors.New("aggregate binding requires aggregate_id")
	}
	aggregateID := *binding.AggregateID
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return uuid.Nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	row, err := q.GetAggregateBindingForUpdate(ctx, db.GetAggregateBindingForUpdateParams{
		TenantID: binding.TenantID, AgentID: binding.AgentID, AggregateID: aggregateID,
	})
	if err != nil {
		return uuid.Nil, err
	}
	if row.DesiredActorName != binding.ActorName {
		return uuid.Nil, fmt.Errorf("aggregate binding actor name mismatch: stored %q expected %q", row.DesiredActorName, binding.ActorName)
	}
	switch row.State {
	case "active", "suspended":
		if !row.ActiveBindingID.Valid {
			return uuid.Nil, fmt.Errorf("aggregate binding state %s has no active binding", row.State)
		}
		if err := tx.Commit(ctx); err != nil {
			return uuid.Nil, err
		}
		return row.ActiveBindingID.UUID, nil
	case "provisioning":
		if !row.LeaseOwner.Valid || row.LeaseOwner.String != owner {
			return uuid.Nil, errors.New("aggregate provisioning lease was taken over")
		}
	default:
		return uuid.Nil, fmt.Errorf("aggregate binding is not provisionable: state %s", row.State)
	}
	if binding.ID == uuid.Nil {
		binding.ID = uuid.New()
	}
	if err := q.InsertBinding(ctx, db.InsertBindingParams{
		ID: binding.ID, TenantID: binding.TenantID, AgentID: binding.AgentID,
		ClusterID: binding.ClusterID, Atespace: binding.Atespace, ActorName: binding.ActorName,
		ActorUid: binding.ActorUID, HarnessID: binding.HarnessID, CredentialRef: binding.CredentialRef,
		AggregateID: pgtype.Text{String: aggregateID, Valid: true},
	}); err != nil {
		return uuid.Nil, fmt.Errorf("insert aggregate binding: %w", err)
	}
	if err := q.SetAggregateBindingActive(ctx, db.SetAggregateBindingActiveParams{
		TenantID: binding.TenantID, AgentID: binding.AgentID, AggregateID: aggregateID,
		ActiveBindingID: binding.ID,
	}); err != nil {
		return uuid.Nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return uuid.Nil, err
	}
	return binding.ID, nil
}

func (s *Store) FailAggregateBinding(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID, owner, message string) error {
	if len([]rune(message)) > 1000 {
		message = string([]rune(message)[:1000])
	}
	_, err := s.queries.FailAggregateBinding(ctx, db.FailAggregateBindingParams{
		TenantID: tenantID, AgentID: agentID, AggregateID: aggregateID,
		LeaseOwner: owner, LastError: message,
	})
	return err
}
