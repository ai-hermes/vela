// Package store defines the storage contract for the Memory MCP reference
// sample. Every operation is explicitly scoped by (tenant, agent, aggregate);
// implementations must never return or mutate data outside that scope unless
// the caller uses the admin Usage/Purge methods.
package store

import (
	"context"
	"errors"
	"time"
)

var (
	// ErrConflict is returned when an idempotency key is reused with different content.
	ErrConflict = errors.New("idempotency conflict")
	// ErrQuota is returned when a scope would exceed its entry or byte quota.
	ErrQuota = errors.New("quota exceeded")
)

// Scope is the isolation unit for all memory data.
type Scope struct {
	Tenant    string
	Agent     string
	Aggregate string
}

// Entry is a single live memory record.
type Entry struct {
	ID         string
	Scope      Scope
	Collection string
	Text       string
	Tags       []string
	CreatedAt  time.Time
	ExpiresAt  time.Time
}

// PayloadBytes returns the billable size of an entry (text plus tag bytes).
func PayloadBytes(text string, tags []string) int64 {
	n := int64(len(text))
	for _, t := range tags {
		n += int64(len(t))
	}
	return n
}

// RememberParams describes a single remember call after request validation.
type RememberParams struct {
	ID             string
	Collection     string
	Text           string
	Tags           []string
	ExpiresAt      time.Time
	IdempotencyKey string
	ContentHash    string
}

// RememberResult is returned by Remember. Deduped is true when an existing
// record matched the idempotency key and content hash.
type RememberResult struct {
	Entry   Entry
	Deduped bool
}

// RecallParams selects entries by collection/id/time range. An empty
// Collection means "no collection filter" (used when recalling by id without an
// explicit collection).
type RecallParams struct {
	Collection string
	IDs        []string
	Limit      int
	After      *time.Time
	Before     *time.Time
}

// SearchParams selects entries by case-insensitive keyword/prefix substring.
type SearchParams struct {
	Query      string
	Collection string
	Limit      int
}

// ForgetParams selects entries to tombstone. Empty IDs or Collection means no
// filter on that dimension; callers must require at least one filter.
type ForgetParams struct {
	IDs        []string
	Collection string
}

// CollectionStat describes one collection within a scope.
type CollectionStat struct {
	Name        string
	Count       int64
	LastWriteAt time.Time
}

// UsageFilter selects scopes for the admin usage report. Tenant is required;
// the remaining fields are optional narrowing filters.
type UsageFilter struct {
	Tenant     string
	Agent      string
	Aggregate  string
	Collection string
}

// ScopeUsage is the live entry/byte count for one (tenant, agent, aggregate) scope.
type ScopeUsage struct {
	Tenant    string `json:"tenant"`
	Agent     string `json:"agent"`
	Aggregate string `json:"aggregate"`
	Entries   int64  `json:"entries"`
	Bytes     int64  `json:"bytes"`
}

// UsageResult is the admin usage response.
type UsageResult struct {
	Tenant       string       `json:"tenant"`
	Scopes       []ScopeUsage `json:"scopes"`
	TotalEntries int64        `json:"totalEntries"`
	TotalBytes   int64        `json:"totalBytes"`
}

// PurgeFilter selects rows for physical deletion. Tenant is required.
type PurgeFilter struct {
	Tenant     string
	Agent      string
	Aggregate  string
	Collection string
}

// Store is implemented by the in-memory and Postgres backends.
type Store interface {
	Remember(ctx context.Context, scope Scope, p RememberParams, now time.Time) (RememberResult, error)
	Recall(ctx context.Context, scope Scope, p RecallParams, now time.Time) ([]Entry, error)
	Search(ctx context.Context, scope Scope, p SearchParams, now time.Time) ([]Entry, error)
	Forget(ctx context.Context, scope Scope, p ForgetParams, now time.Time) (int64, error)
	List(ctx context.Context, scope Scope, now time.Time) ([]CollectionStat, error)
	Usage(ctx context.Context, filter UsageFilter, now time.Time) (UsageResult, error)
	Purge(ctx context.Context, filter PurgeFilter) (int64, error)
	Sweep(ctx context.Context, now time.Time) (int64, error)
	Ping(ctx context.Context) error
	Close() error
}

func cloneEntry(e Entry) Entry {
	out := e
	if e.Tags == nil {
		out.Tags = []string{}
	} else {
		out.Tags = append([]string(nil), e.Tags...)
	}
	return out
}
