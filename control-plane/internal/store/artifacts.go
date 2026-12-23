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

func artifactTimestamp(value time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: value.UTC(), Valid: true}
}

func artifactError(operation string, id uuid.UUID, err error) error {
	return fmt.Errorf("%s artifact %s: %w", operation, id, err)
}

func (s *Store) CreateArtifact(ctx context.Context, artifact domain.Artifact) (domain.Artifact, error) {
	params := db.InsertArtifactParams{
		ID: artifact.ID, TenantID: artifact.TenantID, Uri: artifact.URI,
		State: artifact.State, StorageKey: artifact.StorageKey, CreatedBy: artifact.CreatedBy,
		CreatedAt:       artifactTimestamp(artifact.CreatedAt),
		UpdatedAt:       artifactTimestamp(artifact.UpdatedAt),
		UploadExpiresAt: artifactTimestamp(artifact.UploadExpiresAt),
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
		return domain.Artifact{}, artifactError("create", artifact.ID, registryError(err))
	}
	return artifactFromDB(row), nil
}

func (s *Store) GetArtifact(ctx context.Context, tenantID string, id uuid.UUID) (domain.Artifact, error) {
	row, err := s.queries.GetArtifact(ctx, db.GetArtifactParams{TenantID: tenantID, ID: id})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Artifact{}, domain.ErrArtifactNotFound
		}
		return domain.Artifact{}, artifactError("get", id, err)
	}
	return artifactFromDB(row), nil
}

func (s *Store) ListArtifacts(ctx context.Context, tenantID string, cursorTime *time.Time, cursorID *uuid.UUID, limit int) ([]domain.Artifact, error) {
	params := db.ListArtifactsParams{TenantID: tenantID, LimitCount: int32(limit)}
	if cursorTime != nil {
		params.CursorCreatedAt = artifactTimestamp(*cursorTime)
	}
	if cursorID != nil {
		params.CursorID = uuid.NullUUID{UUID: *cursorID, Valid: true}
	}
	rows, err := s.queries.ListArtifacts(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("list artifacts for tenant %s: %w", tenantID, err)
	}
	artifacts := make([]domain.Artifact, 0, len(rows))
	for _, row := range rows {
		artifacts = append(artifacts, artifactFromDB(row))
	}
	return artifacts, nil
}

// ExpireArtifact transitions one due pending artifact using the caller's clock.
// When the row is no longer pending/due (or was removed concurrently), the
// current row is returned instead.
func (s *Store) ExpireArtifact(ctx context.Context, tenantID string, id uuid.UUID, now time.Time) (domain.Artifact, error) {
	row, err := s.queries.MarkArtifactExpired(ctx, db.MarkArtifactExpiredParams{
		TenantID: tenantID, ID: id, UpdatedAt: artifactTimestamp(now),
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			current, getErr := s.GetArtifact(ctx, tenantID, id)
			if getErr != nil {
				return domain.Artifact{}, getErr
			}
			return current, nil
		}
		return domain.Artifact{}, artifactError("expire", id, err)
	}
	return artifactFromDB(row), nil
}

// ExpirePendingArtifacts sweeps at most limit due pending artifacts using the
// caller's clock. The bounded sweep avoids tenant-wide write amplification on
// metadata reads.
func (s *Store) ExpirePendingArtifacts(ctx context.Context, now time.Time, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	affected, err := s.queries.ExpirePendingArtifacts(ctx, db.ExpirePendingArtifactsParams{
		Now: artifactTimestamp(now), Limit: int32(limit),
	})
	if err != nil {
		return 0, fmt.Errorf("expire pending artifacts: %w", err)
	}
	return int(affected), nil
}

func (s *Store) CompleteArtifactUpload(ctx context.Context, tenantID string, id uuid.UUID,
	actualSize int64, actualDigest string, now time.Time, finalize func() error) (domain.Artifact, error) {
	now = now.UTC()
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.Artifact{}, artifactError("begin upload transaction", id, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	row, err := q.GetArtifactForUpdate(ctx, db.GetArtifactParams{TenantID: tenantID, ID: id})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Artifact{}, domain.ErrArtifactNotFound
		}
		return domain.Artifact{}, artifactError("lock for upload", id, err)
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
	if !row.UploadExpiresAt.Valid || !row.UploadExpiresAt.Time.After(now) {
		if _, expireErr := q.MarkArtifactExpired(ctx, db.MarkArtifactExpiredParams{
			TenantID: tenantID, ID: id, UpdatedAt: artifactTimestamp(now),
		}); expireErr != nil && !errors.Is(expireErr, pgx.ErrNoRows) {
			return domain.Artifact{}, artifactError("mark expired during upload", id, expireErr)
		}
		if commitErr := tx.Commit(ctx); commitErr != nil {
			return domain.Artifact{}, artifactError("commit expired upload", id, commitErr)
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
			return domain.Artifact{}, artifactError("finalize upload object", id, err)
		}
	}
	updated, err := q.CompleteArtifactUpload(ctx, db.CompleteArtifactUploadParams{
		TenantID: tenantID, ID: id,
		Size:       pgtype.Int8{Int64: actualSize, Valid: true},
		Digest:     pgtype.Text{String: actualDigest, Valid: true},
		UploadedAt: artifactTimestamp(now),
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Artifact{}, domain.ErrArtifactNotPending
		}
		return domain.Artifact{}, artifactError("complete upload", id, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.Artifact{}, artifactError("commit upload transaction", id, err)
	}
	return artifactFromDB(updated), nil
}

// CompensateFailedUploadCommit locks the artifact row in a fresh transaction
// and invokes remove only when the row is still pending and still owns
// storageKey. It never removes a blob on lock/read error or once another
// upload has transitioned the row to uploaded, preventing compensation from
// deleting a concurrent uploader's file.
func (s *Store) CompensateFailedUploadCommit(ctx context.Context, tenantID string, id uuid.UUID,
	storageKey string, remove func() error) (bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return false, artifactError("begin upload compensation transaction", id, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	row, err := q.GetArtifactForUpdate(ctx, db.GetArtifactParams{TenantID: tenantID, ID: id})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, domain.ErrArtifactNotFound
		}
		return false, artifactError("lock for upload compensation", id, err)
	}
	if row.State != domain.ArtifactStatePending || row.StorageKey != storageKey {
		return false, nil
	}
	if remove != nil {
		if err := remove(); err != nil {
			return false, fmt.Errorf("remove artifact object %s: %w", id, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, artifactError("commit upload compensation", id, err)
	}
	return true, nil
}

// MarkArtifactDeleting records the deletion intent before any object removal so
// a failed object delete never loses track of the blob. The row stays
// `deleting` until the object is gone and FinalizeArtifactDeleted succeeds.
func (s *Store) MarkArtifactDeleting(ctx context.Context, tenantID string, id uuid.UUID, now time.Time) (domain.Artifact, bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return domain.Artifact{}, false, artifactError("begin delete transaction", id, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.queries.WithTx(tx)
	row, err := q.GetArtifactForUpdate(ctx, db.GetArtifactParams{TenantID: tenantID, ID: id})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Artifact{}, false, domain.ErrArtifactNotFound
		}
		return domain.Artifact{}, false, artifactError("lock for delete", id, err)
	}
	if row.State == domain.ArtifactStateDeleted || row.State == domain.ArtifactStateDeleting {
		if err := tx.Commit(ctx); err != nil {
			return domain.Artifact{}, false, artifactError("commit delete no-op", id, err)
		}
		return artifactFromDB(row), false, nil
	}
	updated, err := q.MarkArtifactDeleting(ctx, db.MarkArtifactDeletingParams{
		TenantID: tenantID, ID: id, UpdatedAt: artifactTimestamp(now),
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Artifact{}, false, domain.ErrArtifactNotFound
		}
		return domain.Artifact{}, false, artifactError("mark deleting", id, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.Artifact{}, false, artifactError("commit delete transaction", id, err)
	}
	return artifactFromDB(updated), true, nil
}

func (s *Store) FinalizeArtifactDeleted(ctx context.Context, tenantID string, id uuid.UUID, now time.Time) (domain.Artifact, error) {
	row, err := s.queries.FinalizeArtifactDeleted(ctx, db.FinalizeArtifactDeletedParams{
		TenantID: tenantID, ID: id, DeletedAt: artifactTimestamp(now),
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			current, getErr := s.GetArtifact(ctx, tenantID, id)
			if getErr != nil {
				return domain.Artifact{}, artifactError("finalize delete", id, getErr)
			}
			if current.State == domain.ArtifactStateDeleted {
				return current, nil
			}
			return domain.Artifact{}, artifactError("finalize delete", id,
				fmt.Errorf("unexpected state %q", current.State))
		}
		return domain.Artifact{}, artifactError("finalize delete", id, err)
	}
	return artifactFromDB(row), nil
}

func (s *Store) ListDeletingArtifacts(ctx context.Context, limit int) ([]domain.Artifact, error) {
	if limit <= 0 {
		return []domain.Artifact{}, nil
	}
	rows, err := s.queries.ListDeletingArtifacts(ctx, int32(limit))
	if err != nil {
		return nil, fmt.Errorf("list deleting artifacts: %w", err)
	}
	artifacts := make([]domain.Artifact, 0, len(rows))
	for _, row := range rows {
		artifacts = append(artifacts, artifactFromDB(row))
	}
	return artifacts, nil
}
