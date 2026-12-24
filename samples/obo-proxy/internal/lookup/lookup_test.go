package lookup

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestClientLookup(t *testing.T) {
	var gotAuth string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		q := r.URL.Query()
		if q.Get("atespace") != "vela-runtime" || q.Get("name") != "alice" {
			t.Errorf("query = %v", q)
		}
		switch q.Get("uid") {
		case "uid-1":
			w.Write([]byte(`{"tenantId":"t1","agentId":"a1","isolation":"shared"}`))
		case "uid-missing":
			w.WriteHeader(http.StatusNotFound)
		case "uid-denied":
			w.WriteHeader(http.StatusForbidden)
		case "uid-boom":
			w.WriteHeader(http.StatusInternalServerError)
		case "uid-bad-json":
			w.Write([]byte(`{"tenantId":`))
		}
	}))
	defer server.Close()

	c := NewClient(server.URL, "admin-token", server.Client())

	b, err := c.Lookup(context.Background(), "vela-runtime", "alice", "uid-1")
	if err != nil || b.TenantID != "t1" || b.AgentID != "a1" {
		t.Fatalf("Lookup = %+v, %v", b, err)
	}
	if gotAuth != "Bearer admin-token" {
		t.Fatalf("Authorization = %q", gotAuth)
	}

	if _, err := c.Lookup(context.Background(), "vela-runtime", "alice", "uid-missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing: err = %v, want ErrNotFound", err)
	}
	if _, err := c.Lookup(context.Background(), "vela-runtime", "alice", "uid-denied"); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("denied: err = %v, want ErrUnauthorized", err)
	}
	if _, err := c.Lookup(context.Background(), "vela-runtime", "alice", "uid-boom"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("500: err = %v, want ErrUnavailable", err)
	}
	if _, err := c.Lookup(context.Background(), "vela-runtime", "alice", "uid-bad-json"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("bad json: err = %v, want ErrUnavailable", err)
	}
}

type fakeLookuper struct {
	calls int32
	fn    func(atespace, name, uid string) (*Binding, error)
}

func (f *fakeLookuper) Lookup(_ context.Context, atespace, name, uid string) (*Binding, error) {
	atomic.AddInt32(&f.calls, 1)
	return f.fn(atespace, name, uid)
}

func TestCachedLookuperCachesPositiveOnly(t *testing.T) {
	f := &fakeLookuper{fn: func(_, _, _ string) (*Binding, error) {
		return &Binding{TenantID: "t1", AgentID: "a1"}, nil
	}}
	c := NewCachedLookuper(f, time.Minute)
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		if _, err := c.Lookup(ctx, "s", "alice", "uid"); err != nil {
			t.Fatal(err)
		}
	}
	if got := atomic.LoadInt32(&f.calls); got != 1 {
		t.Fatalf("inner calls = %d, want 1 (cached)", got)
	}
}

func TestCachedLookuperDoesNotCacheErrors(t *testing.T) {
	f := &fakeLookuper{fn: func(_, _, _ string) (*Binding, error) {
		return nil, ErrNotFound
	}}
	c := NewCachedLookuper(f, time.Minute)
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		if _, err := c.Lookup(ctx, "s", "alice", "uid"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("err = %v", err)
		}
	}
	if got := atomic.LoadInt32(&f.calls); got != 3 {
		t.Fatalf("inner calls = %d, want 3 (errors not cached)", got)
	}
}

func TestCachedLookuperExpiry(t *testing.T) {
	f := &fakeLookuper{fn: func(_, _, _ string) (*Binding, error) {
		return &Binding{TenantID: "t1", AgentID: "a1"}, nil
	}}
	ttl := 10 * time.Millisecond
	c := NewCachedLookuper(f, ttl)
	ctx := context.Background()

	if _, err := c.Lookup(ctx, "s", "alice", "uid"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(ttl + 5*time.Millisecond)
	if _, err := c.Lookup(ctx, "s", "alice", "uid"); err != nil {
		t.Fatal(err)
	}
	if got := atomic.LoadInt32(&f.calls); got != 2 {
		t.Fatalf("inner calls = %d, want 2 (expired cache refetches)", got)
	}
}
