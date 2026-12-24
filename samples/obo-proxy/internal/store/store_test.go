package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

func testProvider(id, tenant string) *Provider {
	return &Provider{
		ID:            id,
		Tenant:        tenant,
		TokenEndpoint: "https://idp.example.com/token",
		ClientID:      "client-" + id,
		SecretCipher:  []byte("ciphertext-" + id),
		SecretVersion: 1,
		Scopes:        []string{"read"},
	}
}

func runStoreTests(t *testing.T, newStore func(t *testing.T) Store) {
	t.Helper()
	ctx := context.Background()

	t.Run("create_and_get", func(t *testing.T) {
		s := newStore(t)
		defer s.Close()
		p := testProvider("p1", "tenant-a")
		if err := s.Create(ctx, p); err != nil {
			t.Fatal(err)
		}
		got, err := s.GetByTenant(ctx, "tenant-a", "p1")
		if err != nil {
			t.Fatal(err)
		}
		if got.ClientID != "client-p1" || !got.CreatedAt.After(time.Time{}) {
			t.Fatalf("got = %+v", got)
		}
		if got.CreatedAt.IsZero() || got.UpdatedAt.IsZero() {
			t.Fatalf("timestamps missing: %+v", got)
		}
	})

	t.Run("create_conflict", func(t *testing.T) {
		s := newStore(t)
		defer s.Close()
		if err := s.Create(ctx, testProvider("p1", "tenant-a")); err != nil {
			t.Fatal(err)
		}
		if err := s.Create(ctx, testProvider("p1", "tenant-b")); !errors.Is(err, ErrConflict) {
			t.Fatalf("err = %v, want ErrConflict", err)
		}
	})

	t.Run("tenant_isolation", func(t *testing.T) {
		s := newStore(t)
		defer s.Close()
		if err := s.Create(ctx, testProvider("p1", "tenant-a")); err != nil {
			t.Fatal(err)
		}
		if _, err := s.GetByTenant(ctx, "tenant-b", "p1"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("cross-tenant GetByTenant err = %v, want ErrNotFound", err)
		}
		if _, err := s.Get(ctx, "missing"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("missing Get err = %v, want ErrNotFound", err)
		}
	})

	t.Run("list_filter", func(t *testing.T) {
		s := newStore(t)
		defer s.Close()
		_ = s.Create(ctx, testProvider("p1", "tenant-a"))
		_ = s.Create(ctx, testProvider("p2", "tenant-b"))
		all, err := s.List(ctx, "")
		if err != nil || len(all) != 2 {
			t.Fatalf("List(all) = %d, %v", len(all), err)
		}
		a, err := s.List(ctx, "tenant-a")
		if err != nil || len(a) != 1 || a[0].ID != "p1" {
			t.Fatalf("List(tenant-a) = %+v, %v", a, err)
		}
	})

	t.Run("update_rotate_secret", func(t *testing.T) {
		s := newStore(t)
		defer s.Close()
		if err := s.Create(ctx, testProvider("p1", "tenant-a")); err != nil {
			t.Fatal(err)
		}
		p, err := s.Update(ctx, "p1", func(p *Provider) (bool, error) {
			p.SecretCipher = []byte("new-cipher")
			p.SecretVersion = 2
			p.Scopes = []string{"read", "write"}
			return true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if string(p.SecretCipher) != "new-cipher" || p.SecretVersion != 2 || len(p.Scopes) != 2 {
			t.Fatalf("updated = %+v", p)
		}
		got, _ := s.GetByTenant(ctx, "tenant-a", "p1")
		if string(got.SecretCipher) != "new-cipher" {
			t.Fatalf("persisted cipher = %q", got.SecretCipher)
		}
	})

	t.Run("update_not_found", func(t *testing.T) {
		s := newStore(t)
		defer s.Close()
		if _, err := s.Update(ctx, "missing", func(p *Provider) (bool, error) { return false, nil }); !errors.Is(err, ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
	})

	t.Run("delete", func(t *testing.T) {
		s := newStore(t)
		defer s.Close()
		_ = s.Create(ctx, testProvider("p1", "tenant-a"))
		ok, err := s.Delete(ctx, "p1")
		if err != nil || !ok {
			t.Fatalf("Delete = %v, %v", ok, err)
		}
		if _, err := s.GetByTenant(ctx, "tenant-a", "p1"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetByTenant after delete err = %v", err)
		}
		ok, _ = s.Delete(ctx, "p1")
		if ok {
			t.Fatalf("Delete(already deleted) = true")
		}
	})

	t.Run("audit_summary", func(t *testing.T) {
		s := newStore(t)
		defer s.Close()
		_ = s.Create(ctx, testProvider("p1", "tenant-a"))
		_ = s.RecordAudit(ctx, AuditEntry{Tenant: "tenant-a", Provider: "p1", Agent: "a1", Result: "success", At: time.Now()})
		_ = s.RecordAudit(ctx, AuditEntry{Tenant: "tenant-a", Provider: "p1", Agent: "a1", Result: "invalid_target", At: time.Now()})
		_ = s.RecordAudit(ctx, AuditEntry{Tenant: "tenant-b", Provider: "p2", Agent: "a2", Result: "success", At: time.Now()})

		sum, err := s.AuditSummary(ctx, "tenant-a")
		if err != nil || len(sum) != 1 || sum[0].Provider != "p1" || sum[0].Total != 2 {
			t.Fatalf("AuditSummary(tenant-a) = %+v, %v", sum, err)
		}
		if sum[0].Results["success"] != 1 || sum[0].Results["invalid_target"] != 1 {
			t.Fatalf("results = %v", sum[0].Results)
		}
		all, _ := s.AuditSummary(ctx, "")
		if len(all) != 2 {
			t.Fatalf("AuditSummary(all) = %d entries", len(all))
		}
	})
}

func TestMemoryStore(t *testing.T) {
	runStoreTests(t, func(t *testing.T) Store { return NewMemory(100) })
}

func TestValidateProvider(t *testing.T) {
	good := testProvider("p1", "tenant-a")
	if err := ValidateProvider(good); err != nil {
		t.Fatalf("ValidateProvider(good) = %v", err)
	}
	bad := []func(*Provider){
		func(p *Provider) { p.ID = "" },
		func(p *Provider) { p.ID = "-bad-start" },
		func(p *Provider) { p.ID = "has space" },
		func(p *Provider) { p.Tenant = "" },
		func(p *Provider) { p.ClientID = "" },
		func(p *Provider) { p.TokenEndpoint = "" },
		func(p *Provider) { p.SecretCipher = nil },
		func(p *Provider) { p.Agents = []string{"has space"} },
		func(p *Provider) { p.Scopes = []string{"bad scope"} },
	}
	for i, mutate := range bad {
		p := testProvider("p1", "tenant-a")
		mutate(p)
		if err := ValidateProvider(p); err == nil {
			t.Fatalf("case %d: ValidateProvider = nil, want error", i)
		}
	}
}

func TestValidateIDAndAgent(t *testing.T) {
	for _, ok := range []string{"a", "p1", "provider.x-y_z", "abc123"} {
		if err := ValidateID(ok); err != nil {
			t.Errorf("ValidateID(%q) = %v", ok, err)
		}
	}
	for _, bad := range []string{"", "..x", "a/b", "a b", stringsRepeat("x", 129)} {
		if err := ValidateID(bad); err == nil {
			t.Errorf("ValidateID(%q) = nil, want error", bad)
		}
	}
	if err := ValidateAgent("agent-1"); err != nil {
		t.Errorf("ValidateAgent = %v", err)
	}
	if err := ValidateAgent(""); err == nil {
		t.Errorf("ValidateAgent(empty) = nil, want error")
	}
}

func stringsRepeat(s string, n int) string {
	out := ""
	for i := 0; i < n; i++ {
		out += s
	}
	return out
}
