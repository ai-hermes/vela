package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var (
	ErrPricingConflict     = errors.New("current pricing version changed")
	ErrInvalidPricingTable = errors.New("invalid pricing table")
)

type PricingVersion struct {
	Version   string
	Canonical []byte
	Digest    string
}

type PricingPin struct {
	Version string
	Digest  string
}

// GetRequestPricingPin returns pgx.ErrNoRows (wrapped) when the request has no
// pin. Resolve its immutable JCS bytes with GetPricingVersion.
func (s *Store) GetRequestPricingPin(ctx context.Context, requestID uuid.UUID) (PricingPin, error) {
	var pin PricingPin
	if err := s.pool.QueryRow(ctx, `
SELECT version, digest FROM vela.request_pricing_pins WHERE request_id = $1`, requestID).Scan(&pin.Version, &pin.Digest); err != nil {
		return PricingPin{}, fmt.Errorf("read request pricing pin: %w", err)
	}
	return pin, nil
}

func (s *Store) CurrentPricing(ctx context.Context) (PricingVersion, error) {
	return scanPricingVersion(s.pool.QueryRow(ctx, `
SELECT v.version, v.table_jcs, v.digest
FROM vela.pricing_current c JOIN vela.pricing_versions v USING (version)
WHERE c.singleton`))
}

func (s *Store) GetPricingVersion(ctx context.Context, version string) (PricingVersion, error) {
	return scanPricingVersion(s.pool.QueryRow(ctx, `
SELECT version, table_jcs, digest
FROM vela.pricing_versions WHERE version = $1`, version))
}

func scanPricingVersion(row pgx.Row) (PricingVersion, error) {
	var v PricingVersion
	if err := row.Scan(&v.Version, &v.Canonical, &v.Digest); err != nil {
		return PricingVersion{}, fmt.Errorf("read pricing version: %w", err)
	}
	return v, nil
}

func (s *Store) PublishPricing(ctx context.Context, table []byte, expectedCurrent, actor string) (PricingVersion, error) {
	canonical, digest, err := domain.ParsePricingTable(table)
	if err != nil {
		return PricingVersion{}, fmt.Errorf("%w: %w", ErrInvalidPricingTable, err)
	}

	var published PricingVersion
	err = pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		var current string
		if err := tx.QueryRow(ctx, `SELECT version FROM vela.pricing_current WHERE singleton FOR UPDATE`).Scan(&current); err != nil {
			return fmt.Errorf("lock current pricing version: %w", err)
		}
		if current != expectedCurrent {
			return ErrPricingConflict
		}
		var err error
		published, err = scanPricingVersion(tx.QueryRow(ctx, `
WITH published AS (
    INSERT INTO vela.pricing_versions (table_jcs, digest, published_by)
    VALUES ($1, $2, $3)
    RETURNING version, table_jcs, digest, published_by, published_at
), set_current AS (
    UPDATE vela.pricing_current SET version = published.version FROM published WHERE singleton
), log_publication AS (
    INSERT INTO vela.pricing_publications (version, previous_version, digest, published_by, published_at)
    SELECT version, $4, digest, published_by, published_at FROM published
)
SELECT version, table_jcs, digest FROM published`, canonical, digest, actor, current))
		if err != nil {
			return err
		}
		attrs, err := json.Marshal(map[string]string{
			"previous_version": current,
			"version":          published.Version,
			"digest":           published.Digest,
		})
		if err != nil {
			return fmt.Errorf("encode pricing audit attrs: %w", err)
		}
		return EnqueueAuditEvent(ctx, tx, "pricing:"+published.Version, AuditEvent{
			Event: "pricing.publish", Result: audit.ResultSuccess, Actor: actor, Attrs: attrs,
		})
	})
	if err != nil {
		return PricingVersion{}, fmt.Errorf("publish pricing: %w", err)
	}
	return published, nil
}
