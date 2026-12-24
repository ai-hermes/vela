package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresOptions configures the Postgres store.
type PostgresOptions struct {
	MaxEntries  int64
	MaxBytes    int64
	AutoMigrate bool
}

// PostgresStore is the production storage implementation. Every scoped query
// includes explicit (tenant, agent, aggregate) predicates and additionally runs
// inside a transaction with RLS session variables set.
type PostgresStore struct {
	pool         *pgxpool.Pool
	maxEntries   int64
	maxBytes     int64
	tombstoneTTL time.Duration
}

// NewPostgres opens a pgx pool, verifies connectivity and optionally applies
// the sample's own migrations.
func NewPostgres(ctx context.Context, dsn string, opts PostgresOptions) (*PostgresStore, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("postgres dsn is empty")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse postgres dsn: %w", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open postgres pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	if opts.AutoMigrate {
		if err := Migrate(ctx, pool); err != nil {
			pool.Close()
			return nil, err
		}
	}
	maxEntries, maxBytes := opts.MaxEntries, opts.MaxBytes
	if maxEntries <= 0 {
		maxEntries = defaultQuotaEntries
	}
	if maxBytes <= 0 {
		maxBytes = defaultQuotaBytes
	}
	return &PostgresStore{
		pool:         pool,
		maxEntries:   maxEntries,
		maxBytes:     maxBytes,
		tombstoneTTL: tombstoneRetention,
	}, nil
}

func setScopeTx(ctx context.Context, tx pgx.Tx, scope Scope) error {
	_, err := tx.Exec(ctx, `SELECT set_config('memory.tenant', $1, true),
		set_config('memory.agent', $2, true),
		set_config('memory.aggregate', $3, true),
		set_config('memory.admin', 'off', true)`, scope.Tenant, scope.Agent, scope.Aggregate)
	if err != nil {
		return fmt.Errorf("set scope session config: %w", err)
	}
	return nil
}

func setAdminTx(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, `SELECT set_config('memory.admin', 'on', true),
		set_config('memory.tenant', '', true),
		set_config('memory.agent', '', true),
		set_config('memory.aggregate', '', true)`)
	if err != nil {
		return fmt.Errorf("set admin session config: %w", err)
	}
	return nil
}

type scanner interface {
	Scan(dest ...any) error
}

const entryColumns = `id, tenant, agent, aggregate, collection, content, tags::text, created_at, expires_at`

func scanEntry(row scanner) (Entry, error) {
	var e Entry
	var tags string
	if err := row.Scan(&e.ID, &e.Scope.Tenant, &e.Scope.Agent, &e.Scope.Aggregate,
		&e.Collection, &e.Text, &tags, &e.CreatedAt, &e.ExpiresAt); err != nil {
		return Entry{}, err
	}
	if err := json.Unmarshal([]byte(tags), &e.Tags); err != nil {
		return Entry{}, fmt.Errorf("decode tags: %w", err)
	}
	if e.Tags == nil {
		e.Tags = []string{}
	}
	return e, nil
}

func (p *PostgresStore) Remember(ctx context.Context, scope Scope, params RememberParams, now time.Time) (RememberResult, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return RememberResult{}, fmt.Errorf("begin remember: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := setScopeTx(ctx, tx, scope); err != nil {
		return RememberResult{}, err
	}
	// Serialise writes per scope so quota checks and idempotency are atomic.
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d:%s%d:%s%d:%s",
		len(scope.Tenant), scope.Tenant, len(scope.Agent), scope.Agent, len(scope.Aggregate), scope.Aggregate)))
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		hex.EncodeToString(sum[:])); err != nil {
		return RememberResult{}, fmt.Errorf("lock scope: %w", err)
	}

	if params.IdempotencyKey != "" {
		existing, err := scanEntry(tx.QueryRow(ctx,
			`SELECT `+entryColumns+` FROM memory_mcp.memory_entries
			 WHERE tenant = $1 AND agent = $2 AND aggregate = $3 AND idempotency_key = $4
			   AND deleted_at IS NULL AND expires_at > $5`,
			scope.Tenant, scope.Agent, scope.Aggregate, params.IdempotencyKey, now))
		if err == nil {
			var existingHash string
			if err := tx.QueryRow(ctx,
				`SELECT COALESCE(content_hash, '') FROM memory_mcp.memory_entries
				 WHERE tenant = $1 AND agent = $2 AND aggregate = $3 AND idempotency_key = $4
				   AND deleted_at IS NULL AND expires_at > $5`,
				scope.Tenant, scope.Agent, scope.Aggregate, params.IdempotencyKey, now).Scan(&existingHash); err != nil {
				return RememberResult{}, fmt.Errorf("load idempotency hash: %w", err)
			}
			if existingHash != params.ContentHash {
				return RememberResult{}, ErrConflict
			}
			return RememberResult{Entry: existing, Deduped: true}, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return RememberResult{}, fmt.Errorf("lookup idempotency key: %w", err)
		}
		// No live row: clear any stale (deleted/expired) rows for this key so the
		// unique idempotency index cannot reject the fresh insert below.
		if _, err := tx.Exec(ctx,
			`DELETE FROM memory_mcp.memory_entries
			 WHERE tenant = $1 AND agent = $2 AND aggregate = $3 AND idempotency_key = $4
			   AND (deleted_at IS NOT NULL OR expires_at <= $5)`,
			scope.Tenant, scope.Agent, scope.Aggregate, params.IdempotencyKey, now); err != nil {
			return RememberResult{}, fmt.Errorf("clear stale idempotency rows: %w", err)
		}
	}

	var count, bytes int64
	if err := tx.QueryRow(ctx,
		`SELECT count(*), COALESCE(sum(bytes), 0) FROM memory_mcp.memory_entries
		 WHERE tenant = $1 AND agent = $2 AND aggregate = $3
		   AND deleted_at IS NULL AND expires_at > $4`,
		scope.Tenant, scope.Agent, scope.Aggregate, now).Scan(&count, &bytes); err != nil {
		return RememberResult{}, fmt.Errorf("read scope quota: %w", err)
	}
	newBytes := PayloadBytes(params.Text, params.Tags)
	if count+1 > p.maxEntries || bytes+newBytes > p.maxBytes {
		return RememberResult{}, ErrQuota
	}

	tagsJSON, err := json.Marshal(params.Tags)
	if err != nil {
		return RememberResult{}, fmt.Errorf("encode tags: %w", err)
	}
	var idem any
	if params.IdempotencyKey != "" {
		idem = params.IdempotencyKey
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO memory_mcp.memory_entries
		 (id, tenant, agent, aggregate, collection, content, tags, created_at, expires_at, idempotency_key, content_hash, bytes)
		 VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9, $10, $11, $12)`,
		params.ID, scope.Tenant, scope.Agent, scope.Aggregate, params.Collection, params.Text,
		string(tagsJSON), now, params.ExpiresAt, idem, params.ContentHash, newBytes); err != nil {
		return RememberResult{}, fmt.Errorf("insert memory entry: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return RememberResult{}, fmt.Errorf("commit remember: %w", err)
	}
	entry := Entry{
		ID:         params.ID,
		Scope:      scope,
		Collection: params.Collection,
		Text:       params.Text,
		Tags:       append([]string(nil), params.Tags...),
		CreatedAt:  now,
		ExpiresAt:  params.ExpiresAt,
	}
	if entry.Tags == nil {
		entry.Tags = []string{}
	}
	return RememberResult{Entry: entry}, nil
}

func (p *PostgresStore) Recall(ctx context.Context, scope Scope, params RecallParams, now time.Time) ([]Entry, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin recall: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := setScopeTx(ctx, tx, scope); err != nil {
		return nil, err
	}

	var sb strings.Builder
	sb.WriteString(`SELECT ` + entryColumns + ` FROM memory_mcp.memory_entries
		WHERE tenant = $1 AND agent = $2 AND aggregate = $3
		  AND deleted_at IS NULL AND expires_at > $4`)
	args := []any{scope.Tenant, scope.Agent, scope.Aggregate, now}
	n := 5
	if params.Collection != "" {
		sb.WriteString(` AND collection = $` + strconv.Itoa(n))
		args = append(args, params.Collection)
		n++
	}
	if len(params.IDs) > 0 {
		sb.WriteString(` AND id = ANY($` + strconv.Itoa(n) + `::text[])`)
		args = append(args, params.IDs)
		n++
	}
	if params.After != nil {
		sb.WriteString(` AND created_at > $` + strconv.Itoa(n))
		args = append(args, *params.After)
		n++
	}
	if params.Before != nil {
		sb.WriteString(` AND created_at < $` + strconv.Itoa(n))
		args = append(args, *params.Before)
		n++
	}
	sb.WriteString(` ORDER BY created_at DESC, id DESC LIMIT $` + strconv.Itoa(n))
	args = append(args, params.Limit)

	rows, err := tx.Query(ctx, sb.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("query recall: %w", err)
	}
	defer rows.Close()
	out := make([]Entry, 0)
	for rows.Next() {
		e, err := scanEntry(rows)
		if err != nil {
			return nil, fmt.Errorf("scan recall entry: %w", err)
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate recall entries: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit recall: %w", err)
	}
	return out, nil
}

func (p *PostgresStore) Search(ctx context.Context, scope Scope, params SearchParams, now time.Time) ([]Entry, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin search: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := setScopeTx(ctx, tx, scope); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx,
		`SELECT `+entryColumns+` FROM memory_mcp.memory_entries
		 WHERE tenant = $1 AND agent = $2 AND aggregate = $3 AND collection = $4
		   AND deleted_at IS NULL AND expires_at > $5
		   AND strpos(lower(content), lower($6)) > 0
		 ORDER BY created_at DESC, id DESC LIMIT $7`,
		scope.Tenant, scope.Agent, scope.Aggregate, params.Collection, now, params.Query, params.Limit)
	if err != nil {
		return nil, fmt.Errorf("query search: %w", err)
	}
	defer rows.Close()
	out := make([]Entry, 0)
	for rows.Next() {
		e, err := scanEntry(rows)
		if err != nil {
			return nil, fmt.Errorf("scan search entry: %w", err)
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate search entries: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit search: %w", err)
	}
	return out, nil
}

func (p *PostgresStore) Forget(ctx context.Context, scope Scope, params ForgetParams, now time.Time) (int64, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin forget: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := setScopeTx(ctx, tx, scope); err != nil {
		return 0, err
	}
	var sb strings.Builder
	sb.WriteString(`UPDATE memory_mcp.memory_entries SET deleted_at = $1
		WHERE tenant = $2 AND agent = $3 AND aggregate = $4
		  AND deleted_at IS NULL AND expires_at > $1`)
	args := []any{now, scope.Tenant, scope.Agent, scope.Aggregate}
	n := 5
	if len(params.IDs) > 0 {
		sb.WriteString(` AND id = ANY($` + strconv.Itoa(n) + `::text[])`)
		args = append(args, params.IDs)
		n++
	}
	if params.Collection != "" {
		sb.WriteString(` AND collection = $` + strconv.Itoa(n))
		args = append(args, params.Collection)
	}
	tag, err := tx.Exec(ctx, sb.String(), args...)
	if err != nil {
		return 0, fmt.Errorf("tombstone entries: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit forget: %w", err)
	}
	return tag.RowsAffected(), nil
}

func (p *PostgresStore) List(ctx context.Context, scope Scope, now time.Time) ([]CollectionStat, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin list: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := setScopeTx(ctx, tx, scope); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx,
		`SELECT collection, count(*), max(created_at) FROM memory_mcp.memory_entries
		 WHERE tenant = $1 AND agent = $2 AND aggregate = $3
		   AND deleted_at IS NULL AND expires_at > $4
		 GROUP BY collection ORDER BY collection`,
		scope.Tenant, scope.Agent, scope.Aggregate, now)
	if err != nil {
		return nil, fmt.Errorf("query collections: %w", err)
	}
	defer rows.Close()
	out := make([]CollectionStat, 0)
	for rows.Next() {
		var st CollectionStat
		if err := rows.Scan(&st.Name, &st.Count, &st.LastWriteAt); err != nil {
			return nil, fmt.Errorf("scan collection stat: %w", err)
		}
		out = append(out, st)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate collection stats: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit list: %w", err)
	}
	return out, nil
}

func (p *PostgresStore) Usage(ctx context.Context, filter UsageFilter, now time.Time) (UsageResult, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return UsageResult{}, fmt.Errorf("begin usage: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := setAdminTx(ctx, tx); err != nil {
		return UsageResult{}, err
	}

	var sb strings.Builder
	sb.WriteString(`SELECT tenant, agent, aggregate, count(*), COALESCE(sum(bytes), 0)
		FROM memory_mcp.memory_entries
		WHERE tenant = $1 AND deleted_at IS NULL AND expires_at > $2`)
	args := []any{filter.Tenant, now}
	n := 3
	if filter.Agent != "" {
		sb.WriteString(` AND agent = $` + strconv.Itoa(n))
		args = append(args, filter.Agent)
		n++
	}
	if filter.Aggregate != "" {
		sb.WriteString(` AND aggregate = $` + strconv.Itoa(n))
		args = append(args, filter.Aggregate)
		n++
	}
	if filter.Collection != "" {
		sb.WriteString(` AND collection = $` + strconv.Itoa(n))
		args = append(args, filter.Collection)
		n++
	}
	sb.WriteString(` GROUP BY tenant, agent, aggregate ORDER BY tenant, agent, aggregate`)

	rows, err := tx.Query(ctx, sb.String(), args...)
	if err != nil {
		return UsageResult{}, fmt.Errorf("query usage: %w", err)
	}
	defer rows.Close()
	result := UsageResult{Tenant: filter.Tenant, Scopes: []ScopeUsage{}}
	for rows.Next() {
		var su ScopeUsage
		if err := rows.Scan(&su.Tenant, &su.Agent, &su.Aggregate, &su.Entries, &su.Bytes); err != nil {
			return UsageResult{}, fmt.Errorf("scan usage: %w", err)
		}
		result.Scopes = append(result.Scopes, su)
		result.TotalEntries += su.Entries
		result.TotalBytes += su.Bytes
	}
	if err := rows.Err(); err != nil {
		return UsageResult{}, fmt.Errorf("iterate usage: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return UsageResult{}, fmt.Errorf("commit usage: %w", err)
	}
	return result, nil
}

func (p *PostgresStore) Purge(ctx context.Context, filter PurgeFilter) (int64, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin purge: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := setAdminTx(ctx, tx); err != nil {
		return 0, err
	}
	var sb strings.Builder
	sb.WriteString(`DELETE FROM memory_mcp.memory_entries WHERE tenant = $1`)
	args := []any{filter.Tenant}
	n := 2
	if filter.Agent != "" {
		sb.WriteString(` AND agent = $` + strconv.Itoa(n))
		args = append(args, filter.Agent)
		n++
	}
	if filter.Aggregate != "" {
		sb.WriteString(` AND aggregate = $` + strconv.Itoa(n))
		args = append(args, filter.Aggregate)
		n++
	}
	if filter.Collection != "" {
		sb.WriteString(` AND collection = $` + strconv.Itoa(n))
		args = append(args, filter.Collection)
	}
	tag, err := tx.Exec(ctx, sb.String(), args...)
	if err != nil {
		return 0, fmt.Errorf("purge entries: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit purge: %w", err)
	}
	return tag.RowsAffected(), nil
}

func (p *PostgresStore) Sweep(ctx context.Context, now time.Time) (int64, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin sweep: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := setAdminTx(ctx, tx); err != nil {
		return 0, err
	}
	tag, err := tx.Exec(ctx,
		`DELETE FROM memory_mcp.memory_entries
		 WHERE expires_at <= $1 OR (deleted_at IS NOT NULL AND deleted_at <= $2)`,
		now, now.Add(-p.tombstoneTTL))
	if err != nil {
		return 0, fmt.Errorf("sweep entries: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit sweep: %w", err)
	}
	return tag.RowsAffected(), nil
}

func (p *PostgresStore) Ping(ctx context.Context) error {
	if err := p.pool.Ping(ctx); err != nil {
		return fmt.Errorf("postgres ping: %w", err)
	}
	return nil
}

func (p *PostgresStore) Close() error {
	if p.pool != nil {
		p.pool.Close()
	}
	return nil
}
