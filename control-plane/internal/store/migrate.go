package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/db"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/migrations"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func (s *Store) CheckSchema(ctx context.Context) error {
	var version int
	if err := s.pool.QueryRow(ctx, "SELECT COALESCE(max(version),0) FROM vela.schema_migrations").Scan(&version); err != nil {
		return fmt.Errorf("schema unavailable; run migration job first")
	}
	if version != migrations.Version {
		return fmt.Errorf("schema version %d, require %d", version, migrations.Version)
	}
	return nil
}

func (s *Store) Migrate(ctx context.Context) error { return s.MigrateWithBootstrap(ctx, nil) }

func (s *Store) MigrateWithBootstrap(ctx context.Context, mappings []domain.Bootstrap) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", int64(7_214_157_902)); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS vela;
CREATE TABLE IF NOT EXISTS vela.schema_migrations(version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT clock_timestamp());`); err != nil {
		return err
	}
	var version int
	if err = tx.QueryRow(ctx, "SELECT COALESCE(max(version),0) FROM vela.schema_migrations").Scan(&version); err != nil {
		return err
	}
	if version > migrations.Version {
		return fmt.Errorf("database schema is newer than this binary")
	}
	files := []string{"001_initial.sql", "002_registry.sql", "003_pinned_routes.sql", "004_aggregate_id.sql"}
	for i, file := range files {
		if i+1 <= version {
			continue
		}
		if i+1 == 3 {
			if err = bootstrap(ctx, s.queries.WithTx(tx), mappings); err != nil {
				return err
			}
			var unmapped int
			if err = tx.QueryRow(ctx, "SELECT count(*) FROM vela.agent_requests WHERE agent_id IS NULL OR binding_id IS NULL").Scan(&unmapped); err != nil {
				return err
			}
			if unmapped > 0 {
				return fmt.Errorf("%d historical requests lack explicit bootstrap mappings; migration rolled back", unmapped)
			}
		}
		sql, readErr := migrations.Files.ReadFile(file)
		if readErr != nil {
			return readErr
		}
		if _, err = tx.Exec(ctx, string(sql)); err != nil {
			return fmt.Errorf("migration %s failed: %w", file, err)
		}
		if _, err = tx.Exec(ctx, "INSERT INTO vela.schema_migrations(version) VALUES($1)", i+1); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func bootstrap(ctx context.Context, q *db.Queries, mappings []domain.Bootstrap) error {
	for _, mapping := range mappings {
		if err := q.EnsureTenant(ctx, mapping.TenantID); err != nil {
			return err
		}
		// A mapping is imported once in the same transaction as schema migration.
		result, err := registerAgent(ctx, q, mapping.TenantID, mapping.Registration, mapping.Binding)
		if err != nil {
			return fmt.Errorf("bootstrap registration: %w", registryError(err))
		}
		if err := q.BackfillBinding(ctx, db.BackfillBindingParams{
			TenantID: mapping.TenantID, HarnessID: result.Binding.HarnessID,
			AgentID:   result.Agent.ID,
			BindingID: result.Binding.ID,
		}); err != nil {
			return err
		}
		if mapping.Token != "" {
			existingTenant, err := q.AuthenticateKey(ctx, domain.HashPrompt(mapping.Token))
			if err == nil {
				if existingTenant != mapping.TenantID {
					return ErrConflict
				}
			} else if errors.Is(err, pgx.ErrNoRows) {
				if err := q.InsertAPIKey(ctx, db.InsertAPIKeyParams{ID: uuid.New(), TenantID: mapping.TenantID, KeyHash: domain.HashPrompt(mapping.Token)}); err != nil {
					return err
				}
			} else {
				return err
			}
		}
	}
	return nil
}
