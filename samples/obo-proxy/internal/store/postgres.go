package store

import (
	"context"
	_ "embed"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/0001_init.sql
var schemaSQL string

// Postgres persists providers and audit events under the sample-owned "obo"
// schema.
type Postgres struct {
	pool *pgxpool.Pool
}

// NewPostgres connects to the database and, if migrate is true, applies the
// sample-owned schema.
func NewPostgres(ctx context.Context, databaseURL string, migrate bool) (*Postgres, error) {
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	p := &Postgres{pool: pool}
	if migrate {
		if _, err := pool.Exec(ctx, schemaSQL); err != nil {
			pool.Close()
			return nil, fmt.Errorf("migrate: %w", err)
		}
	}
	return p, nil
}

const providerColumns = `id, tenant, token_endpoint, client_id, secret_ciphertext,
	secret_key_version, scopes, agents, created_at, updated_at`

func scanProvider(row pgx.Row) (*Provider, error) {
	var p Provider
	err := row.Scan(&p.ID, &p.Tenant, &p.TokenEndpoint, &p.ClientID, &p.SecretCipher,
		&p.SecretVersion, &p.Scopes, &p.Agents, &p.CreatedAt, &p.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &p, nil
}

func (p *Postgres) Create(ctx context.Context, pr *Provider) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO obo.providers
			(id, tenant, token_endpoint, client_id, secret_ciphertext, secret_key_version, scopes, agents)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
		pr.ID, pr.Tenant, pr.TokenEndpoint, pr.ClientID, pr.SecretCipher, pr.SecretVersion,
		nonNilStrings(pr.Scopes), nonNilStrings(pr.Agents))
	if err != nil {
		if isUniqueViolation(err) {
			return ErrConflict
		}
		return err
	}
	return nil
}

func (p *Postgres) GetByTenant(ctx context.Context, tenant, id string) (*Provider, error) {
	row := p.pool.QueryRow(ctx,
		`SELECT `+providerColumns+` FROM obo.providers WHERE id=$1 AND tenant=$2`, id, tenant)
	return scanProvider(row)
}

func (p *Postgres) Get(ctx context.Context, id string) (*Provider, error) {
	row := p.pool.QueryRow(ctx,
		`SELECT `+providerColumns+` FROM obo.providers WHERE id=$1`, id)
	return scanProvider(row)
}

func (p *Postgres) List(ctx context.Context, tenant string) ([]*Provider, error) {
	var (
		rows pgx.Rows
		err  error
	)
	if tenant == "" {
		rows, err = p.pool.Query(ctx, `SELECT `+providerColumns+` FROM obo.providers ORDER BY id`)
	} else {
		rows, err = p.pool.Query(ctx, `SELECT `+providerColumns+` FROM obo.providers WHERE tenant=$1 ORDER BY id`, tenant)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Provider
	for rows.Next() {
		pr, err := scanProvider(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, pr)
	}
	return out, rows.Err()
}

func (p *Postgres) Update(ctx context.Context, id string, mutate func(*Provider) (bool, error)) (*Provider, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	row := tx.QueryRow(ctx,
		`SELECT `+providerColumns+` FROM obo.providers WHERE id=$1 FOR UPDATE`, id)
	pr, err := scanProvider(row)
	if err != nil {
		return nil, err
	}
	changed, err := mutate(pr)
	if err != nil {
		return nil, err
	}
	if changed {
		if err := tx.QueryRow(ctx, `
			UPDATE obo.providers
			SET token_endpoint=$2, client_id=$3, secret_ciphertext=$4, secret_key_version=$5,
			    scopes=$6, agents=$7, updated_at=now()
			WHERE id=$1
			RETURNING updated_at`,
			pr.ID, pr.TokenEndpoint, pr.ClientID, pr.SecretCipher, pr.SecretVersion,
			nonNilStrings(pr.Scopes), nonNilStrings(pr.Agents)).Scan(&pr.UpdatedAt); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return pr, nil
}

func (p *Postgres) Delete(ctx context.Context, id string) (bool, error) {
	tag, err := p.pool.Exec(ctx, `DELETE FROM obo.providers WHERE id=$1`, id)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (p *Postgres) RecordAudit(ctx context.Context, e AuditEntry) error {
	_, err := p.pool.Exec(ctx,
		`INSERT INTO obo.audit_events (tenant, provider, agent, result, at) VALUES ($1,$2,$3,$4,$5)`,
		e.Tenant, e.Provider, e.Agent, e.Result, e.At)
	return err
}

func (p *Postgres) AuditSummary(ctx context.Context, tenant string) ([]AuditSummary, error) {
	query := `SELECT provider, result, count(*) FROM obo.audit_events`
	args := []any{}
	if tenant != "" {
		query += ` WHERE tenant=$1`
		args = append(args, tenant)
	}
	query += ` GROUP BY provider, result ORDER BY provider, result`

	rows, err := p.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	byProvider := make(map[string]*AuditSummary)
	var order []string
	for rows.Next() {
		var provider, result string
		var count int64
		if err := rows.Scan(&provider, &result, &count); err != nil {
			return nil, err
		}
		s, ok := byProvider[provider]
		if !ok {
			s = &AuditSummary{Provider: provider, Results: make(map[string]int64)}
			byProvider[provider] = s
			order = append(order, provider)
		}
		s.Total += count
		s.Results[result] += count
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]AuditSummary, 0, len(order))
	for _, pid := range order {
		out = append(out, *byProvider[pid])
	}
	return out, nil
}

// Ping reports whether the database is reachable (used by /readyz).
func (p *Postgres) Ping(ctx context.Context) error { return p.pool.Ping(ctx) }

func (p *Postgres) Close() error { p.pool.Close(); return nil }

func nonNilStrings(in []string) []string {
	if in == nil {
		return []string{}
	}
	return in
}

func isUniqueViolation(err error) bool {
	var pgErr interface{ SQLState() string }
	return errors.As(err, &pgErr) && pgErr.SQLState() == "23505"
}

var _ Store = (*Postgres)(nil)
var _ Store = (*Memory)(nil)
