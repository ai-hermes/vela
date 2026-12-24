package store

import (
	"context"
	"sync"
	"time"
)

// Memory is an in-memory Store for local runs and tests. It enforces the same
// isolation rules as the Postgres store.
type Memory struct {
	mu        sync.RWMutex
	providers map[string]*Provider
	audit     []AuditEntry
	auditCap  int
}

// NewMemory builds an in-memory store that keeps at most auditCap recent audit
// entries.
func NewMemory(auditCap int) *Memory {
	if auditCap <= 0 {
		auditCap = 1000
	}
	return &Memory{providers: make(map[string]*Provider), auditCap: auditCap}
}

func (m *Memory) Create(_ context.Context, p *Provider) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.providers[p.ID]; ok {
		return ErrConflict
	}
	cp := *p
	cp.Scopes = append([]string(nil), p.Scopes...)
	cp.Agents = append([]string(nil), p.Agents...)
	cp.SecretCipher = append([]byte(nil), p.SecretCipher...)
	cp.CreatedAt = time.Now()
	cp.UpdatedAt = cp.CreatedAt
	m.providers[p.ID] = &cp
	return nil
}

func (m *Memory) GetByTenant(_ context.Context, tenant, id string) (*Provider, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	p, ok := m.providers[id]
	if !ok || p.Tenant != tenant {
		return nil, ErrNotFound
	}
	return clone(p), nil
}

func (m *Memory) Get(_ context.Context, id string) (*Provider, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	p, ok := m.providers[id]
	if !ok {
		return nil, ErrNotFound
	}
	return clone(p), nil
}

func (m *Memory) List(_ context.Context, tenant string) ([]*Provider, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*Provider, 0, len(m.providers))
	for _, p := range m.providers {
		if tenant == "" || p.Tenant == tenant {
			out = append(out, clone(p))
		}
	}
	return out, nil
}

func (m *Memory) Update(_ context.Context, id string, mutate func(*Provider) (bool, error)) (*Provider, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.providers[id]
	if !ok {
		return nil, ErrNotFound
	}
	cp := clone(p)
	changed, err := mutate(cp)
	if err != nil {
		return nil, err
	}
	if changed {
		cp.UpdatedAt = time.Now()
		m.providers[id] = cp
	}
	return clone(cp), nil
}

func (m *Memory) Delete(_ context.Context, id string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.providers[id]; !ok {
		return false, nil
	}
	delete(m.providers, id)
	// Audit entries are intentionally retained: audit history survives provider
	// deletion so operators can reconstruct exchange activity.
	return true, nil
}

func (m *Memory) RecordAudit(_ context.Context, e AuditEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.audit = append(m.audit, e)
	if len(m.audit) > m.auditCap {
		m.audit = m.audit[len(m.audit)-m.auditCap:]
	}
	return nil
}

func (m *Memory) AuditSummary(_ context.Context, tenant string) ([]AuditSummary, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	byProvider := make(map[string]*AuditSummary)
	var order []string
	for _, e := range m.audit {
		if tenant != "" && e.Tenant != tenant {
			continue
		}
		s, ok := byProvider[e.Provider]
		if !ok {
			s = &AuditSummary{Provider: e.Provider, Results: make(map[string]int64)}
			byProvider[e.Provider] = s
			order = append(order, e.Provider)
		}
		s.Total++
		s.Results[e.Result]++
	}
	out := make([]AuditSummary, 0, len(order))
	for _, pid := range order {
		out = append(out, *byProvider[pid])
	}
	return out, nil
}

func (m *Memory) Close() error { return nil }

func clone(p *Provider) *Provider {
	cp := *p
	cp.Scopes = append([]string(nil), p.Scopes...)
	cp.Agents = append([]string(nil), p.Agents...)
	cp.SecretCipher = append([]byte(nil), p.SecretCipher...)
	return &cp
}
