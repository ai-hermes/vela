package store

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	defaultQuotaEntries = 10000
	defaultQuotaBytes   = 64 << 20
	tombstoneRetention  = 24 * time.Hour
)

type memEntry struct {
	entry          Entry
	bytes          int64
	deletedAt      *time.Time
	idempotencyKey string
	contentHash    string
}

type memScope struct {
	entries map[string]*memEntry
	idem    map[string]string // idempotency key -> entry id
}

// MemoryStore is a concurrency-safe embedded implementation for local runs and
// tests. It applies the same scope, TTL, quota and idempotency rules as Postgres.
type MemoryStore struct {
	mu           sync.RWMutex
	scopes       map[Scope]*memScope
	maxEntries   int64
	maxBytes     int64
	tombstoneTTL time.Duration
}

// NewMemoryStore creates an in-memory store. Non-positive quota limits fall
// back to the design defaults (10000 entries / 64 MiB) so callers cannot
// accidentally configure an unbounded store.
func NewMemoryStore(maxEntries, maxBytes int64) *MemoryStore {
	if maxEntries <= 0 {
		maxEntries = defaultQuotaEntries
	}
	if maxBytes <= 0 {
		maxBytes = defaultQuotaBytes
	}
	return &MemoryStore{
		scopes:       make(map[Scope]*memScope),
		maxEntries:   maxEntries,
		maxBytes:     maxBytes,
		tombstoneTTL: tombstoneRetention,
	}
}

func (m *MemoryStore) getScope(scope Scope) *memScope {
	sc := m.scopes[scope]
	if sc == nil {
		sc = &memScope{entries: make(map[string]*memEntry), idem: make(map[string]string)}
		m.scopes[scope] = sc
	}
	return sc
}

func live(e *memEntry, now time.Time) bool {
	return e.deletedAt == nil && e.entry.ExpiresAt.After(now)
}

func (m *MemoryStore) Remember(_ context.Context, scope Scope, p RememberParams, now time.Time) (RememberResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sc := m.getScope(scope)

	if p.IdempotencyKey != "" {
		if id, ok := sc.idem[p.IdempotencyKey]; ok {
			if existing, ok := sc.entries[id]; ok && live(existing, now) {
				if existing.contentHash != p.ContentHash {
					return RememberResult{}, ErrConflict
				}
				return RememberResult{Entry: cloneEntry(existing.entry), Deduped: true}, nil
			}
			// The mapped row was deleted, expired or already removed: clear the
			// stale mapping and fall through to a fresh write (new id).
			delete(sc.idem, p.IdempotencyKey)
		}
	}

	var count, bytes int64
	for _, e := range sc.entries {
		if live(e, now) {
			count++
			bytes += e.bytes
		}
	}
	newBytes := PayloadBytes(p.Text, p.Tags)
	if count+1 > m.maxEntries || bytes+newBytes > m.maxBytes {
		return RememberResult{}, ErrQuota
	}

	entry := Entry{
		ID:         p.ID,
		Scope:      scope,
		Collection: p.Collection,
		Text:       p.Text,
		Tags:       append([]string(nil), p.Tags...),
		CreatedAt:  now,
		ExpiresAt:  p.ExpiresAt,
	}
	if entry.Tags == nil {
		entry.Tags = []string{}
	}
	sc.entries[p.ID] = &memEntry{
		entry:          entry,
		bytes:          newBytes,
		idempotencyKey: p.IdempotencyKey,
		contentHash:    p.ContentHash,
	}
	if p.IdempotencyKey != "" {
		sc.idem[p.IdempotencyKey] = p.ID
	}
	return RememberResult{Entry: cloneEntry(entry)}, nil
}

func (m *MemoryStore) Recall(_ context.Context, scope Scope, p RecallParams, now time.Time) ([]Entry, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	sc := m.scopes[scope]
	if sc == nil {
		return []Entry{}, nil
	}
	idSet := make(map[string]struct{}, len(p.IDs))
	for _, id := range p.IDs {
		idSet[id] = struct{}{}
	}
	out := make([]Entry, 0)
	for _, e := range sc.entries {
		if !live(e, now) {
			continue
		}
		if p.Collection != "" && e.entry.Collection != p.Collection {
			continue
		}
		if len(idSet) > 0 {
			if _, ok := idSet[e.entry.ID]; !ok {
				continue
			}
		}
		if p.After != nil && !e.entry.CreatedAt.After(*p.After) {
			continue
		}
		if p.Before != nil && !e.entry.CreatedAt.Before(*p.Before) {
			continue
		}
		out = append(out, cloneEntry(e.entry))
	}
	sortEntries(out)
	if p.Limit > 0 && len(out) > p.Limit {
		out = out[:p.Limit]
	}
	return out, nil
}

func (m *MemoryStore) Search(_ context.Context, scope Scope, p SearchParams, now time.Time) ([]Entry, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	sc := m.scopes[scope]
	if sc == nil {
		return []Entry{}, nil
	}
	needle := strings.ToLower(p.Query)
	out := make([]Entry, 0)
	for _, e := range sc.entries {
		if !live(e, now) || e.entry.Collection != p.Collection {
			continue
		}
		if !strings.Contains(strings.ToLower(e.entry.Text), needle) {
			continue
		}
		out = append(out, cloneEntry(e.entry))
	}
	sortEntries(out)
	if p.Limit > 0 && len(out) > p.Limit {
		out = out[:p.Limit]
	}
	return out, nil
}

func (m *MemoryStore) Forget(_ context.Context, scope Scope, p ForgetParams, now time.Time) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sc := m.scopes[scope]
	if sc == nil {
		return 0, nil
	}
	idSet := make(map[string]struct{}, len(p.IDs))
	for _, id := range p.IDs {
		idSet[id] = struct{}{}
	}
	var deleted int64
	for _, e := range sc.entries {
		if !live(e, now) {
			continue
		}
		if len(idSet) > 0 {
			if _, ok := idSet[e.entry.ID]; !ok {
				continue
			}
		}
		if p.Collection != "" && e.entry.Collection != p.Collection {
			continue
		}
		t := now
		e.deletedAt = &t
		deleted++
	}
	return deleted, nil
}

func (m *MemoryStore) List(_ context.Context, scope Scope, now time.Time) ([]CollectionStat, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	sc := m.scopes[scope]
	if sc == nil {
		return []CollectionStat{}, nil
	}
	stats := make(map[string]*CollectionStat)
	for _, e := range sc.entries {
		if !live(e, now) {
			continue
		}
		st := stats[e.entry.Collection]
		if st == nil {
			st = &CollectionStat{Name: e.entry.Collection}
			stats[e.entry.Collection] = st
		}
		st.Count++
		if e.entry.CreatedAt.After(st.LastWriteAt) {
			st.LastWriteAt = e.entry.CreatedAt
		}
	}
	out := make([]CollectionStat, 0, len(stats))
	for _, st := range stats {
		out = append(out, *st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func matchesUsage(scope Scope, e *memEntry, filter UsageFilter) bool {
	if scope.Tenant != filter.Tenant {
		return false
	}
	if filter.Agent != "" && scope.Agent != filter.Agent {
		return false
	}
	if filter.Aggregate != "" && scope.Aggregate != filter.Aggregate {
		return false
	}
	if filter.Collection != "" && e.entry.Collection != filter.Collection {
		return false
	}
	return true
}

func (m *MemoryStore) Usage(_ context.Context, filter UsageFilter, now time.Time) (UsageResult, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := UsageResult{Tenant: filter.Tenant, Scopes: []ScopeUsage{}}
	byScope := make(map[Scope]*ScopeUsage)
	for scope, sc := range m.scopes {
		if scope.Tenant != filter.Tenant {
			continue
		}
		for _, e := range sc.entries {
			if !live(e, now) || !matchesUsage(scope, e, filter) {
				continue
			}
			su := byScope[scope]
			if su == nil {
				su = &ScopeUsage{Tenant: scope.Tenant, Agent: scope.Agent, Aggregate: scope.Aggregate}
				byScope[scope] = su
			}
			su.Entries++
			su.Bytes += e.bytes
			result.TotalEntries++
			result.TotalBytes += e.bytes
		}
	}
	for _, su := range byScope {
		result.Scopes = append(result.Scopes, *su)
	}
	sort.Slice(result.Scopes, func(i, j int) bool {
		a, b := result.Scopes[i], result.Scopes[j]
		if a.Agent != b.Agent {
			return a.Agent < b.Agent
		}
		return a.Aggregate < b.Aggregate
	})
	return result, nil
}

func matchesPurge(scope Scope, filter PurgeFilter) bool {
	if scope.Tenant != filter.Tenant {
		return false
	}
	if filter.Agent != "" && scope.Agent != filter.Agent {
		return false
	}
	if filter.Aggregate != "" && scope.Aggregate != filter.Aggregate {
		return false
	}
	return true
}

func (m *MemoryStore) Purge(_ context.Context, filter PurgeFilter) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var deleted int64
	for scope, sc := range m.scopes {
		if !matchesPurge(scope, filter) {
			continue
		}
		for id, e := range sc.entries {
			if filter.Collection != "" && e.entry.Collection != filter.Collection {
				continue
			}
			delete(sc.entries, id)
			if e.idempotencyKey != "" && sc.idem[e.idempotencyKey] == id {
				delete(sc.idem, e.idempotencyKey)
			}
			deleted++
		}
		if len(sc.entries) == 0 {
			delete(m.scopes, scope)
		}
	}
	return deleted, nil
}

func (m *MemoryStore) Sweep(_ context.Context, now time.Time) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var removed int64
	cutoff := now.Add(-m.tombstoneTTL)
	for scope, sc := range m.scopes {
		for id, e := range sc.entries {
			expired := !e.entry.ExpiresAt.After(now)
			tombstoned := e.deletedAt != nil && !e.deletedAt.After(cutoff)
			if !expired && !tombstoned {
				continue
			}
			delete(sc.entries, id)
			if e.idempotencyKey != "" && sc.idem[e.idempotencyKey] == id {
				delete(sc.idem, e.idempotencyKey)
			}
			removed++
		}
		if len(sc.entries) == 0 {
			delete(m.scopes, scope)
		}
	}
	return removed, nil
}

func (m *MemoryStore) Ping(context.Context) error { return nil }
func (m *MemoryStore) Close() error               { return nil }

func sortEntries(out []Entry) {
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.After(out[j].CreatedAt)
		}
		return out[i].ID > out[j].ID
	})
}
