package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

var ErrConfigBundleNotReady = errors.New("config bundle is no longer ready")

type ConfigRevisionLayer struct {
	Repository    string
	Digest        string
	SizeBytes     int64
	UnpackedBytes int64
}

// ReadyConfigLayers returns the complete set in config digest order.
func (s *Store) ReadyConfigLayers(ctx context.Context, tenant string, desired []string) ([]ConfigRevisionLayer, error) {
	digests := slices.Clone(desired)
	slices.Sort(digests)
	digests = slices.Compact(digests)
	rows, err := s.pool.Query(ctx, `SELECT registry_repository, layer_blob_digest, size_bytes, unpacked_bytes
FROM vela.config_bundles
WHERE tenant_id = $1 AND config_digest = ANY($2::text[]) AND schema_version = 1 AND status = 'ready'
  AND registry_repository IS NOT NULL AND manifest_digest IS NOT NULL AND size_bytes > 0
  AND layer_blob_digest = layer_diff_id AND unpacked_diff_id = layer_diff_id AND unpacked_bytes > 0
ORDER BY config_digest COLLATE "C"`, tenant, digests)
	if err != nil {
		return nil, fmt.Errorf("load ready config layers: %w", err)
	}
	layers, err := pgx.CollectRows(rows, pgx.RowToStructByPos[ConfigRevisionLayer])
	if err != nil {
		return nil, fmt.Errorf("load ready config layers: %w", err)
	}
	if len(layers) != len(digests) {
		return nil, ErrConfigBundleNotReady
	}
	return layers, nil
}

func lockReadyConfigBundle(ctx context.Context, tx pgx.Tx, tenant, digest string, bundle domain.ConfigBundleReference) error {
	var ready bool
	err := tx.QueryRow(ctx, `SELECT true FROM vela.config_bundles
WHERE tenant_id = $1 AND config_digest = $2 AND content_key = $3 AND layer_diff_id = $4 AND status = 'ready'
FOR SHARE`, tenant, digest, bundle.ContentKey, bundle.DiffID).Scan(&ready)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrConfigBundleNotReady
	}
	return err
}

// ConfigBundleLease fences writes even when the same owner reacquires a lease.
type ConfigBundleLease struct {
	TenantID, ContentKey, Owner string
	Attempt                     int32
}

func (s *Store) UpsertConfigBundle(ctx context.Context, tenantID, configDigest string, schemaVersion int32, contentKey, diffID string) (db.VelaConfigBundle, error) {
	return s.upsertConfigBundle(ctx, db.UpsertConfigBundleParams{
		TenantID: tenantID, ConfigDigest: configDigest, SchemaVersion: schemaVersion, ContentKey: contentKey, LayerDiffID: diffID, BuilderVersion: 1,
	})
}

// RecordConfigBundle pins skill content independently of how the builder encodes its layer.
func (s *Store) RecordConfigBundle(ctx context.Context, record db.UpsertConfigBundleParams) (db.VelaConfigBundle, error) {
	if record.BuilderVersion <= 0 || !record.SkillContentDigest.Valid {
		return db.VelaConfigBundle{}, fmt.Errorf("%w: missing builder version or skill content digest", domain.ErrInvalidConfig)
	}
	return s.upsertConfigBundle(ctx, record)
}

func (s *Store) upsertConfigBundle(ctx context.Context, record db.UpsertConfigBundleParams) (db.VelaConfigBundle, error) {
	bundle, err := s.queries.UpsertConfigBundle(ctx, record)
	if errors.Is(err, pgx.ErrNoRows) || isUniqueViolation(err) {
		return db.VelaConfigBundle{}, fmt.Errorf("%w: immutable revision bundle content changed", domain.ErrConfigConflict)
	}
	return bundle, bundleUpdated("upsert config bundle", err == nil, err)
}

func (s *Store) ClaimConfigBundle(ctx context.Context, tenantID, contentKey, diffID, owner string, ttl time.Duration) (ConfigBundleLease, error) {
	if owner == "" || ttl < time.Microsecond {
		return ConfigBundleLease{}, fmt.Errorf("%w: invalid config bundle lease", domain.ErrConfigTransition)
	}
	attempt, err := s.queries.ClaimConfigBundle(ctx, db.ClaimConfigBundleParams{
		TenantID: tenantID, ContentKey: contentKey, DiffID: diffID, Owner: owner,
		LeaseDuration: pgtype.Interval{Microseconds: ttl.Microseconds(), Valid: true},
	})
	return ConfigBundleLease{tenantID, contentKey, owner, attempt}, bundleUpdated("claim config bundle", attempt > 0, err)
}

func (s *Store) RenewConfigBundle(ctx context.Context, lease ConfigBundleLease, ttl time.Duration) error {
	if ttl < time.Microsecond {
		return fmt.Errorf("%w: invalid config bundle lease duration", domain.ErrConfigTransition)
	}
	result, err := s.queries.RenewConfigBundle(ctx, db.RenewConfigBundleParams{
		TenantID: lease.TenantID, ContentKey: lease.ContentKey, Owner: lease.Owner, Attempts: lease.Attempt,
		LeaseDuration: pgtype.Interval{Microseconds: ttl.Microseconds(), Valid: true},
	})
	return bundleUpdated("renew config bundle", result.RowsAffected() > 0, err)
}

func (s *Store) MarkConfigBundleReady(ctx context.Context, lease ConfigBundleLease, repository, blobDigest, manifestDigest string, size int64) error {
	return s.markConfigBundleReady(ctx, s.queries, lease, repository, blobDigest, manifestDigest, size)
}

// MarkConfigBundleReadyWithLicenseAudit commits the background publication's
// license decision with the ready marker. The lease owner is unique per push.
func (s *Store) MarkConfigBundleReadyWithLicenseAudit(ctx context.Context, lease ConfigBundleLease, repository, blobDigest, manifestDigest string, size int64, evidence ConfigBundleSkillLicenseAudit) error {
	if !s.businessAudit {
		return s.MarkConfigBundleReady(ctx, lease, repository, blobDigest, manifestDigest, size)
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var status string
		if err := tx.QueryRow(ctx, `SELECT status FROM vela.config_bundles
			WHERE tenant_id = $1 AND content_key = $2 FOR UPDATE`, lease.TenantID, lease.ContentKey).Scan(&status); err != nil {
			return bundleUpdated("lock config bundle for audit", false, err)
		}
		err := s.markConfigBundleReady(ctx, s.queries.WithTx(tx), lease, repository, blobDigest, manifestDigest, size)
		// A ready row may be the outcome of another worker's lease.
		if err != nil || status == "ready" {
			return err
		}
		return s.enqueueConfigBundleLicenseAudit(ctx, tx, lease.TenantID, "ready:"+lease.Owner, audit.ResultSuccess, evidence)
	})
}

func (s *Store) markConfigBundleReady(ctx context.Context, q *db.Queries, lease ConfigBundleLease, repository, blobDigest, manifestDigest string, size int64) error {
	if repository == "" || blobDigest == "" || manifestDigest == "" || size <= 0 {
		return fmt.Errorf("%w: incomplete config bundle registry metadata", domain.ErrInvalidConfig)
	}
	outcome, err := q.MarkConfigBundleReady(ctx, db.MarkConfigBundleReadyParams{
		TenantID: lease.TenantID, ContentKey: lease.ContentKey, Owner: lease.Owner, Attempt: lease.Attempt,
		Repository: repository, BlobDigest: blobDigest, Manifest: manifestDigest, Size: size,
	})
	if err == nil && outcome == "conflict" {
		return fmt.Errorf("%w: immutable config bundle image content changed", domain.ErrConfigConflict)
	}
	return bundleUpdated("mark config bundle ready", outcome == "ready", err)
}

func (s *Store) FailConfigBundle(ctx context.Context, lease ConfigBundleLease, retryable bool) error {
	result, err := s.queries.FailConfigBundle(ctx, db.FailConfigBundleParams{
		TenantID: lease.TenantID, ContentKey: lease.ContentKey, Owner: lease.Owner, Attempts: lease.Attempt, Retryable: retryable,
	})
	return bundleUpdated("fail config bundle", result.RowsAffected() > 0, err)
}

func (s *Store) MarkConfigBundleStale(ctx context.Context, tenantID, contentKey string, attempt int32) error {
	result, err := s.queries.MarkConfigBundleStale(ctx, db.MarkConfigBundleStaleParams{TenantID: tenantID, ContentKey: contentKey, Attempts: attempt})
	return bundleUpdated("mark config bundle stale", result.RowsAffected() > 0, err)
}

func bundleUpdated(op string, updated bool, err error) error {
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%s: %w", op, err)
	}
	if !updated {
		return domain.ErrConfigTransition
	}
	return nil
}
