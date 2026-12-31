package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// ConfigBundleLease fences writes even when the same owner reacquires a lease.
type ConfigBundleLease struct {
	TenantID, ContentKey, Owner string
	Attempt                     int32
}

func (s *Store) UpsertConfigBundle(ctx context.Context, tenantID, configDigest, contentKey, diffID string) (db.VelaConfigBundle, error) {
	bundle, err := s.queries.UpsertConfigBundle(ctx, db.UpsertConfigBundleParams{
		TenantID: tenantID, ConfigDigest: configDigest, ContentKey: contentKey, LayerDiffID: diffID,
	})
	if errors.Is(err, pgx.ErrNoRows) || isUniqueViolation(err) {
		return db.VelaConfigBundle{}, fmt.Errorf("%w: immutable revision bundle content changed", domain.ErrConfigConflict)
	}
	if err != nil {
		return db.VelaConfigBundle{}, fmt.Errorf("upsert config bundle: %w", err)
	}
	return bundle, nil
}

func (s *Store) ClaimConfigBundle(ctx context.Context, tenantID, contentKey, owner string, ttl time.Duration) (ConfigBundleLease, error) {
	if owner == "" || ttl < time.Microsecond {
		return ConfigBundleLease{}, fmt.Errorf("%w: invalid config bundle lease", domain.ErrConfigTransition)
	}
	attempt, err := s.queries.ClaimConfigBundle(ctx, db.ClaimConfigBundleParams{
		TenantID: tenantID, ContentKey: contentKey, Owner: owner,
		LeaseDuration: pgtype.Interval{Microseconds: ttl.Microseconds(), Valid: true},
	})
	if err := bundleUpdated("claim config bundle", attempt > 0, err); err != nil {
		return ConfigBundleLease{}, err
	}
	return ConfigBundleLease{tenantID, contentKey, owner, attempt}, nil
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
	if repository == "" || blobDigest == "" || manifestDigest == "" || size <= 0 {
		return fmt.Errorf("%w: incomplete config bundle registry metadata", domain.ErrInvalidConfig)
	}
	outcome, err := s.queries.MarkConfigBundleReady(ctx, db.MarkConfigBundleReadyParams{
		TenantID: lease.TenantID, ContentKey: lease.ContentKey, Owner: lease.Owner, Attempt: lease.Attempt,
		Repository: repository, BlobDigest: blobDigest, Manifest: manifestDigest, Size: size,
	})
	if err == nil && outcome == "conflict" {
		return fmt.Errorf("%w: immutable config bundle registry metadata changed", domain.ErrConfigConflict)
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
	key := db.MarkConfigBundleStaleParams{TenantID: tenantID, ContentKey: contentKey, Attempts: attempt}
	result, err := s.queries.MarkConfigBundleStale(ctx, key)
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
