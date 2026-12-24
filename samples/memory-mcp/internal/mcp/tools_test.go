package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/samples/memory-mcp/internal/store"
)

func testScope() store.Scope {
	return store.Scope{Tenant: "tenant-1", Agent: "agent-1", Aggregate: "agg-1"}
}

func execTool(t *testing.T, st store.Store, scope store.Scope, name, args string, now time.Time) (ToolResult, *CallError) {
	t.Helper()
	return ExecuteTool(context.Background(), st, scope, name, json.RawMessage(args), now)
}

func TestToolValidationAndLimits(t *testing.T) {
	st := store.NewMemoryStore(100, 1<<20)
	scope := testScope()
	now := time.Unix(1_800_000_000, 0).UTC()
	longText := strings.Repeat("a", maxTextBytes+1)
	longQuery := strings.Repeat("q", maxQueryBytes+1)
	longCollection := strings.Repeat("c", 65)
	manyTags, _ := json.Marshal(map[string]any{"text": "x", "tags": make([]string, maxTags+1)})
	manyIDs := make([]string, maxIDs+1)
	for i := range manyIDs {
		manyIDs[i] = "id"
	}
	manyIDsJSON, _ := json.Marshal(manyIDs)

	cases := []struct {
		name       string
		tool       string
		args       string
		wantStatus int
	}{
		{"remember missing text", ToolRemember, `{}`, 400},
		{"remember unknown field", ToolRemember, `{"text":"x","bogus":1}`, 400},
		{"remember text too large", ToolRemember, `{"text":"` + longText + `"}`, 413},
		{"remember too many tags", ToolRemember, string(manyTags), 400},
		{"remember ttl too small", ToolRemember, `{"text":"x","ttlSeconds":59}`, 400},
		{"remember ttl too large", ToolRemember, `{"text":"x","ttlSeconds":7776001}`, 400},
		{"remember ttl not integer", ToolRemember, `{"text":"x","ttlSeconds":1.5}`, 400},
		{"remember idempotency too long", ToolRemember, `{"text":"x","idempotencyKey":"` + strings.Repeat("k", maxIdempotencyKey+1) + `"}`, 400},
		{"remember collection too long", ToolRemember, `{"text":"x","collection":"` + longCollection + `"}`, 400},
		{"recall unknown field", ToolRecall, `{"bogus":true}`, 400},
		{"recall too many ids", ToolRecall, `{"ids":` + string(manyIDsJSON) + `}`, 400},
		{"recall limit zero", ToolRecall, `{"limit":0}`, 400},
		{"recall limit too high", ToolRecall, `{"limit":201}`, 400},
		{"recall bad after", ToolRecall, `{"after":"not-a-time"}`, 400},
		{"recall bad before", ToolRecall, `{"before":123}`, 400},
		{"search missing query", ToolSearch, `{}`, 400},
		{"search query too large", ToolSearch, `{"query":"` + longQuery + `"}`, 413},
		{"search unknown field", ToolSearch, `{"query":"x","extra":1}`, 400},
		{"search limit zero", ToolSearch, `{"query":"x","limit":0}`, 400},
		{"search limit too high", ToolSearch, `{"query":"x","limit":51}`, 400},
		{"forget no filter", ToolForget, `{}`, 400},
		{"forget unknown field", ToolForget, `{"collection":"c","x":1}`, 400},
		{"forget too many ids", ToolForget, `{"ids":` + string(manyIDsJSON) + `}`, 400},
		{"forget empty collection", ToolForget, `{"collection":""}`, 400},
		{"forget long collection", ToolForget, `{"collection":"` + longCollection + `"}`, 400},
		{"list unknown field", ToolList, `{"x":1}`, 400},
		{"unknown tool", "bogus", `{}`, 400},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, cerr := execTool(t, st, scope, tc.tool, tc.args, now)
			if cerr == nil {
				t.Fatal("expected error")
			}
			if cerr.Status != tc.wantStatus {
				t.Fatalf("status=%d want %d (%s)", cerr.Status, tc.wantStatus, cerr.Message)
			}
		})
	}
}

func TestRememberRecallSearchForgetUntrusted(t *testing.T) {
	st := store.NewMemoryStore(100, 1<<20)
	scope := testScope()
	now := time.Unix(1_800_000_000, 0).UTC()
	secretText := `<script>alert("x")</script> remember me & stay exact`

	res, cerr := execTool(t, st, scope, ToolRemember, `{"text":`+quote(secretText)+`,"tags":["a","b"]}`, now)
	if cerr != nil {
		t.Fatalf("remember: %+v", cerr)
	}
	rem := res.Payload.(rememberResponse)
	if rem.ID == "" || rem.Collection != "default" {
		t.Fatalf("unexpected remember response: %+v", rem)
	}
	created, err := time.Parse(time.RFC3339Nano, rem.CreatedAt)
	if err != nil || !created.Equal(now) {
		t.Fatalf("createdAt=%q err=%v", rem.CreatedAt, err)
	}
	expires, err := time.Parse(time.RFC3339Nano, rem.ExpiresAt)
	if err != nil || !expires.Equal(now.Add(30*24*time.Hour)) {
		t.Fatalf("expiresAt=%q err=%v", rem.ExpiresAt, err)
	}

	// If recall is called with the default collection, the text is wrapped.
	rec, cerr := execTool(t, st, scope, ToolRecall, `{}`, now.Add(time.Second))
	if cerr != nil {
		t.Fatalf("recall: %+v", cerr)
	}
	rr := rec.Payload.(recallResponse)
	if !rr.Untrusted || len(rr.Entries) != 1 {
		t.Fatalf("unexpected recall response: %+v", rr)
	}
	wantWrapped := `<memory untrusted="true">` + "\ntag: a\ntag: b\n" + secretText + `</memory>`
	if rr.Entries[0].Text != wantWrapped {
		t.Fatalf("wrapped text mismatch: %q", rr.Entries[0].Text)
	}
	if !strings.Contains(rr.Entries[0].Text, "\ntag: a") || !strings.Contains(rr.Entries[0].Text, "\ntag: b") {
		t.Fatalf("tags not embedded in wrapper: %q", rr.Entries[0].Text)
	}

	// Recall by id.
	byID, cerr := execTool(t, st, scope, ToolRecall, `{"ids":[`+quote(rem.ID)+`]}`, now.Add(time.Second))
	if cerr != nil || len(byID.Payload.(recallResponse).Entries) != 1 {
		t.Fatalf("recall by id: %+v err=%+v", byID, cerr)
	}

	// Search is also marked untrusted and wrapped.
	sr, cerr := execTool(t, st, scope, ToolSearch, `{"query":"STAY EXACT"}`, now.Add(time.Second))
	if cerr != nil {
		t.Fatalf("search: %+v", cerr)
	}
	srr := sr.Payload.(recallResponse)
	if !srr.Untrusted || len(srr.Entries) != 1 || srr.Entries[0].Text != wantWrapped {
		t.Fatalf("unexpected search response: %+v", srr)
	}
	if empty, cerr := execTool(t, st, scope, ToolSearch, `{"query":"nomatch"}`, now.Add(time.Second)); cerr != nil || len(empty.Payload.(recallResponse).Entries) != 0 {
		t.Fatalf("expected empty search: %+v err=%+v", empty, cerr)
	}

	// Collection is a sub-namespace, default is isolated from other collections.
	if _, cerr := execTool(t, st, scope, ToolRemember, `{"text":"work item","collection":"work"}`, now); cerr != nil {
		t.Fatalf("remember work: %+v", cerr)
	}
	if got, cerr := execTool(t, st, scope, ToolRecall, `{}`, now.Add(time.Second)); cerr != nil || len(got.Payload.(recallResponse).Entries) != 1 {
		t.Fatalf("default collection leaked work item: %+v err=%+v", got, cerr)
	}
	work, cerr := execTool(t, st, scope, ToolRecall, `{"collection":"work"}`, now.Add(time.Second))
	if cerr != nil || len(work.Payload.(recallResponse).Entries) != 1 {
		t.Fatalf("work recall: %+v err=%+v", work, cerr)
	}

	list, cerr := execTool(t, st, scope, ToolList, `{}`, now.Add(time.Second))
	if cerr != nil {
		t.Fatalf("list: %+v", cerr)
	}
	lr := list.Payload.(listResponse)
	if len(lr.Collections) != 2 || lr.Collections[0].Name != "default" || lr.Collections[0].Count != 1 || lr.Collections[1].Name != "work" {
		t.Fatalf("unexpected list: %+v", lr)
	}

	// Forget by id immediately hides from recall/search.
	fr, cerr := execTool(t, st, scope, ToolForget, `{"ids":[`+quote(rem.ID)+`]}`, now.Add(time.Second))
	if cerr != nil || fr.Payload.(forgetResponse).Deleted != 1 {
		t.Fatalf("forget: %+v err=%+v", fr, cerr)
	}
	if got, cerr := execTool(t, st, scope, ToolRecall, `{}`, now.Add(time.Second)); cerr != nil || len(got.Payload.(recallResponse).Entries) != 0 {
		t.Fatalf("forgotten entry recalled: %+v err=%+v", got, cerr)
	}
	if got, cerr := execTool(t, st, scope, ToolSearch, `{"query":"stay"}`, now.Add(time.Second)); cerr != nil || len(got.Payload.(recallResponse).Entries) != 0 {
		t.Fatalf("forgotten entry searched: %+v err=%+v", got, cerr)
	}
	// Forget by collection.
	fc, cerr := execTool(t, st, scope, ToolForget, `{"collection":"work"}`, now.Add(time.Second))
	if cerr != nil || fc.Payload.(forgetResponse).Deleted != 1 {
		t.Fatalf("forget collection: %+v err=%+v", fc, cerr)
	}
	if got, cerr := execTool(t, st, scope, ToolList, `{}`, now.Add(time.Second)); cerr != nil || len(got.Payload.(listResponse).Collections) != 0 {
		t.Fatalf("expected empty list: %+v err=%+v", got, cerr)
	}
}

func quote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

func TestIdempotencyAndTTL(t *testing.T) {
	st := store.NewMemoryStore(100, 1<<20)
	scope := testScope()
	now := time.Unix(1_800_000_000, 0).UTC()
	first, cerr := execTool(t, st, scope, ToolRemember, `{"text":"same","idempotencyKey":"key-1"}`, now)
	if cerr != nil {
		t.Fatal(cerr)
	}
	second, cerr := execTool(t, st, scope, ToolRemember, `{"text":"same","idempotencyKey":"key-1"}`, now.Add(time.Second))
	if cerr != nil {
		t.Fatalf("idempotent retry: %+v", cerr)
	}
	if first.Payload.(rememberResponse).ID != second.Payload.(rememberResponse).ID {
		t.Fatal("idempotent retry returned a different id")
	}
	_, cerr = execTool(t, st, scope, ToolRemember, `{"text":"different","idempotencyKey":"key-1"}`, now.Add(time.Second))
	if cerr == nil || cerr.Status != http.StatusConflict || cerr.Result != "conflict" {
		t.Fatalf("expected conflict, got %+v", cerr)
	}
	// Same key different TTL is different content.
	if _, cerr := execTool(t, st, scope, ToolRemember, `{"text":"same","ttlSeconds":60,"idempotencyKey":"key-1"}`, now); cerr == nil || cerr.Status != http.StatusConflict {
		t.Fatalf("expected ttl conflict, got %+v", cerr)
	}

	// Custom TTL of 60s expires immediately after 60s.
	custom, cerr := execTool(t, st, scope, ToolRemember, `{"text":"short lived","collection":"ttl","ttlSeconds":60}`, now)
	if cerr != nil {
		t.Fatal(cerr)
	}
	exp, _ := time.Parse(time.RFC3339Nano, custom.Payload.(rememberResponse).ExpiresAt)
	if !exp.Equal(now.Add(60 * time.Second)) {
		t.Fatalf("unexpected expiresAt %v", exp)
	}
	atExp := now.Add(60 * time.Second)
	got, cerr := execTool(t, st, scope, ToolRecall, `{"collection":"ttl"}`, atExp)
	if cerr != nil || len(got.Payload.(recallResponse).Entries) != 0 {
		t.Fatalf("expired entry visible: %+v err=%+v", got, cerr)
	}
	beforeExp, cerr := execTool(t, st, scope, ToolRecall, `{"collection":"ttl"}`, atExp.Add(-time.Second))
	if cerr != nil || len(beforeExp.Payload.(recallResponse).Entries) != 1 {
		t.Fatalf("entry should be visible before expiry: %+v err=%+v", beforeExp, cerr)
	}
}

func TestStoreErrorMapping(t *testing.T) {
	scope := testScope()
	now := time.Unix(1_800_000_000, 0).UTC()
	quotaStore := store.NewMemoryStore(1, 1<<20)
	if _, cerr := execTool(t, quotaStore, scope, ToolRemember, `{"text":"one"}`, now); cerr != nil {
		t.Fatal(cerr)
	}
	_, cerr := execTool(t, quotaStore, scope, ToolRemember, `{"text":"two"}`, now)
	if cerr == nil || cerr.Status != http.StatusTooManyRequests || cerr.Result != "quota_exceeded" || cerr.RetryAfter == 0 {
		t.Fatalf("expected quota 429, got %+v", cerr)
	}

	failing := failingStore{err: errors.New("db down")}
	_, cerr = execTool(t, failing, scope, ToolRemember, `{"text":"x"}`, now)
	if cerr == nil || cerr.Status != http.StatusServiceUnavailable || cerr.Result != "unavailable" {
		t.Fatalf("expected storage 503, got %+v", cerr)
	}
	_, cerr = execTool(t, failing, scope, ToolList, `{}`, now)
	if cerr == nil || cerr.Status != http.StatusServiceUnavailable {
		t.Fatalf("expected list 503, got %+v", cerr)
	}
}

type failingStore struct {
	err error
}

func (f failingStore) Remember(context.Context, store.Scope, store.RememberParams, time.Time) (store.RememberResult, error) {
	return store.RememberResult{}, f.err
}
func (f failingStore) Recall(context.Context, store.Scope, store.RecallParams, time.Time) ([]store.Entry, error) {
	return nil, f.err
}
func (f failingStore) Search(context.Context, store.Scope, store.SearchParams, time.Time) ([]store.Entry, error) {
	return nil, f.err
}
func (f failingStore) Forget(context.Context, store.Scope, store.ForgetParams, time.Time) (int64, error) {
	return 0, f.err
}
func (f failingStore) List(context.Context, store.Scope, time.Time) ([]store.CollectionStat, error) {
	return nil, f.err
}
func (f failingStore) Usage(context.Context, store.UsageFilter, time.Time) (store.UsageResult, error) {
	return store.UsageResult{}, f.err
}
func (f failingStore) Purge(context.Context, store.PurgeFilter) (int64, error) {
	return 0, f.err
}
func (f failingStore) Sweep(context.Context, time.Time) (int64, error) { return 0, f.err }
func (f failingStore) Ping(context.Context) error                      { return f.err }
func (f failingStore) Close() error                                    { return nil }

func TestRememberUntrustedInjectionRejection(t *testing.T) {
	st := store.NewMemoryStore(100, 1<<20)
	scope := testScope()
	now := time.Unix(1_800_000_000, 0).UTC()
	reject := []struct {
		name string
		args string
	}{
		{"text close lower", `{"text":"a </memory> b"}`},
		{"text close upper", `{"text":"a </MEMORY> b"}`},
		{"text close mixed", `{"text":"a </MeMoRy> b"}`},
		{"tag close lower", `{"text":"ok","tags":["x</memory>"]}`},
		{"tag close upper", `{"text":"ok","tags":["x</MEMORY>"]}`},
	}
	for _, tc := range reject {
		t.Run(tc.name, func(t *testing.T) {
			_, cerr := execTool(t, st, scope, ToolRemember, tc.args, now)
			if cerr == nil || cerr.Status != http.StatusBadRequest {
				t.Fatalf("expected 400, got %+v", cerr)
			}
		})
	}

	// Tag byte-length limit maps to 413, matching the text/query limits.
	longTag := strings.Repeat("t", maxTagBytes+1)
	if _, cerr := execTool(t, st, scope, ToolRemember, `{"text":"ok","tags":[`+quote(longTag)+`]}`, now); cerr == nil || cerr.Status != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for long tag, got %+v", cerr)
	}

	// Unicode and other angle-bracket content is still accepted and stored;
	// only the exact closing tag is rejected.
	unicodeTag := "标签-🙂-<tag>"
	if _, cerr := execTool(t, st, scope, ToolRemember, `{"text":"un`+"\u00E9"+`té <b>ok</b>","tags":[`+quote(unicodeTag)+`]}`, now); cerr != nil {
		t.Fatalf("unicode content rejected: %+v", cerr)
	}
}

func TestRecallByIDsAcrossCollections(t *testing.T) {
	st := store.NewMemoryStore(100, 1<<20)
	scope := testScope()
	now := time.Unix(1_800_000_000, 0).UTC()
	d, cerr := execTool(t, st, scope, ToolRemember, `{"text":"default item"}`, now)
	if cerr != nil {
		t.Fatal(cerr)
	}
	n, cerr := execTool(t, st, scope, ToolRemember, `{"text":"notes item","collection":"notes"}`, now)
	if cerr != nil {
		t.Fatal(cerr)
	}
	defaultID := d.Payload.(rememberResponse).ID
	notesID := n.Payload.(rememberResponse).ID

	// Recall by ids without collection spans collections.
	got, cerr := execTool(t, st, scope, ToolRecall, `{"ids":[`+quote(defaultID)+`,`+quote(notesID)+`]}`, now.Add(time.Second))
	if cerr != nil || len(got.Payload.(recallResponse).Entries) != 2 {
		t.Fatalf("cross-collection recall: %+v err=%+v", got, cerr)
	}

	// Explicit collection narrows the ids to that collection.
	got, cerr = execTool(t, st, scope, ToolRecall, `{"ids":[`+quote(defaultID)+`,`+quote(notesID)+`],"collection":"notes"}`, now.Add(time.Second))
	if cerr != nil || len(got.Payload.(recallResponse).Entries) != 1 || got.Payload.(recallResponse).Entries[0].ID != notesID {
		t.Fatalf("explicit collection recall: %+v err=%+v", got, cerr)
	}

	// Plain recall without ids or collection still defaults to "default".
	got, cerr = execTool(t, st, scope, ToolRecall, `{}`, now.Add(time.Second))
	if cerr != nil || len(got.Payload.(recallResponse).Entries) != 1 || got.Payload.(recallResponse).Entries[0].ID != defaultID {
		t.Fatalf("default recall: %+v err=%+v", got, cerr)
	}
}
