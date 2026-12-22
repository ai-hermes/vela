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

func artifactFromDB(row db.VelaArtifact) domain.Artifact {
	artifact := domain.Artifact{
		ID: row.ID, TenantID: row.TenantID, URI: row.Uri,
		State: row.State, StorageKey: row.StorageKey, CreatedBy: row.CreatedBy,
	}
	if row.Name.Valid {
		artifact.Name = row.Name.String
	}
	if row.MediaType.Valid {
		artifact.MediaType = row.MediaType.String
	}
	if row.Size.Valid {
		value := row.Size.Int64
		artifact.Size = &value
	}
	if row.Digest.Valid {
		artifact.Digest = row.Digest.String
	}
	if row.CreatedAt.Valid {
		artifact.CreatedAt = row.CreatedAt.Time
	}
	if row.UpdatedAt.Valid {
		artifact.UpdatedAt = row.UpdatedAt.Time
	}
	if row.UploadExpiresAt.Valid {
		artifact.UploadExpiresAt = row.UploadExpiresAt.Time
	}
	if row.UploadedAt.Valid {
		value := row.UploadedAt.Time
		artifact.UploadedAt = &value
	}
	if row.DeletedAt.Valid {
		value := row.DeletedAt.Time
		artifact.DeletedAt = &value
	}
	return artifact
}

func (s *Store) CreateArtifact(ctx context.Context, artifact domain.Artifact) (domain.Artifact, error) {
	params := db.InsertArtifactParams{
		ID: artifact.ID, TenantID: artifact.TenantID, Uri: artifact.URI,
		State: artifact.State, StorageKey: artifact.StorageKey, CreatedBy: artifact.CreatedBy,
		CreatedAt:       pgtype.Timestamptz{Time: artifact.CreatedAt, Valid: true},
		UpdatedAt:       pgtype.Timestamptz{Time: artifact.UpdatedAt, Valid: true},
		UploadExpiresAt: pgtype.Timestamptz{Time: artifact.UploadExpiresAt, Valid: true},
	}
	if artifact.Name != "" {
		params.Name = pgtype.Text{String: artifact.Name, Valid: true}
	}
	if artifact.MediaType != "" {
		params.MediaType = pgtype.Text{String: artifact.MediaType, Valid: true}
	}
	if artifact.Size != nil {
		params.Size = pgtype.Int8{Int64: *artifact.Size, Valid: true}
	}
	if artifact.Digest != "" {
		params.Digest = pgtype.Text{String: artifact.Digest, Valid: true}
	}
	row, err := s.queries.InsertArtifact(ctx, params)
	if err != nil {
		return domain.Artifact{}, registryError(err)
	}
	return artifactFromDB(row), nil
}

func (s *Store) GetArtifact(ctx context.Context, tenantID string, id uuid.UUID) (domain.Artifact, error) {
	row, err := s.queries.GetArtifact(ctx, db.GetArtifactParams{TenantID: tenantID, ID: id})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Artifact{}, domain.ErrArtifactNotFound
		}
		return domain.Artifact{}, fmt.Errorf("get artifact: %w", err)
	}
	return artifactFromDB(row), nil
}

func (s *Store) ListArtifacts(ctx context.Context, tenantID string, cursorTime *time.Time, cursorID *uuid.UUID, limit int) ([]domain.Artifact, error) {
	params := db.ListArtifactsParams{TenantID: tenantID, LimitCount: int32(limit)}
	if cursorTime != nil {
		params.CursorCreatedAt = pgtype.Timestamptz{Time: *cursorTime, Valid: true}
	}
	if cursorID != nil {
		params.CursorID = uuid.NullUUID{UUID: *cursorID, Valid: true}
	}
	rows, err := s.queries.ListArtifacts(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("list artifacts: %w", err)
	}
	artifacts := make([]domain.Artifact, 0, len(rows))
	for _, row := range rows {
		artifacts = append(artifacts, artifactFromDB(row))
	}
	return artifacts, nil
}

func (s *Store) ExpirePendingArtifacts(ctx context.Context, tenantID string) error {
	if err := s.queries.ExpirePendingArtifacts(ctx, tenantID); err != nil {
		return fmt.Errorf("expire pending artifacts: %w", err)
	}
	return nil
}

func (s *Store) CompleteArtifactUpload(ctx context.Context, tenantID string, id uuid.UUID,
	actualSize int64, actualDigest string, finalize func() error) (domain.Artifact, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.Artifact{}, fmt.Errorf("begin artifact upload transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	row, err := q.GetArtifactForUpdate(ctx, db.GetArtifactParams{TenantID: tenantID, ID: id})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Artifact{}, domain.ErrArtifactNotFound
		}
		return domain.Artifact{}, fmt.Errorf("lock artifact for upload: %w", err)
	}
	switch row.State {
	case domain.ArtifactStatePending:
	case domain.ArtifactStateUploaded:
		return domain.Artifact{}, domain.ErrArtifactAlreadyUploaded
	case domain.ArtifactStateExpired:
		return domain.Artifact{}, domain.ErrArtifactExpired
	default:
		return domain.Artifact{}, domain.ErrArtifactNotFound
	}
	if !row.UploadExpiresAt.Valid || !row.UploadExpiresAt.Time.After(time.Now().UTC()) {
		if _, expireErr := q.MarkArtifactExpired(ctx, db.GetArtifactParams{TenantID: tenantID, ID: id}); expireErr != nil {
			return domain.Artifact{}, fmt.Errorf("mark artifact expired: %w", expireErr)
		}
		if commitErr := tx.Commit(ctx); commitErr != nil {
			return domain.Artifact{}, commitErr
		}
		return domain.Artifact{}, domain.ErrArtifactExpired
	}
	if actualSize <= 0 {
		return domain.Artifact{}, domain.ErrArtifactEmpty
	}
	if row.Size.Valid && row.Size.Int64 != actualSize {
		return domain.Artifact{}, domain.ErrArtifactSizeMismatch
	}
	if row.Digest.Valid && row.Digest.String != actualDigest {
		return domain.Artifact{}, domain.ErrArtifactDigestMismatch
	}
	if finalize != nil {
		if err := finalize(); err != nil {
			return domain.Artifact{}, err
		}
	}
	updated, err := q.CompleteArtifactUpload(ctx, db.CompleteArtifactUploadParams{
		TenantID: tenantID, ID: id,
		Size:   pgtype.Int8{Int64: actualSize, Valid: true},
		Digest: pgtype.Text{String: actualDigest, Valid: true},
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Artifact{}, domain.ErrArtifactNotPending
		}
		return domain.Artifact{}, fmt.Errorf("complete artifact upload: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.Artifact{}, err
	}
	return artifactFromDB(updated), nil
}

func (s *Store) MarkArtifactDeleted(ctx context.Context, tenantID string, id uuid.UUID) (domain.Artifact, bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.Artifact{}, false, fmt.Errorf("begin artifact delete transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	row, err := q.GetArtifactForUpdate(ctx, db.GetArtifactParams{TenantID: tenantID, ID: id})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Artifact{}, false, domain.ErrArtifactNotFound
		}
		return domain.Artifact{}, false, fmt.Errorf("lock artifact for delete: %w", err)
	}
	if row.State == domain.ArtifactStateDeleted {
		if err := tx.Commit(ctx); err != nil {
			return domain.Artifact{}, false, err
		}
		return artifactFromDB(row), false, nil
	}
	updated, err := q.MarkArtifactDeleted(ctx, db.GetArtifactParams{TenantID: tenantID, ID: id})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Artifact{}, false, domain.ErrArtifactNotFound
		}
		return domain.Artifact{}, false, fmt.Errorf("mark artifact deleted: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.Artifact{}, false, err
	}
	return artifactFromDB(updated), true, nil
}
