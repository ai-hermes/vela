package auditoutbox

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

type commitFunc func(context.Context, Evidence) (string, error)

func (commit commitFunc) Commit(ctx context.Context, evidence Evidence) (string, error) {
	return commit(ctx, evidence)
}

func allowed(t *testing.T) (Evidence, VerifiedIdentity, AuthorizedRoute) {
	t.Helper()
	attempt, err := NewAttempt()
	if err != nil {
		t.Fatal(err)
	}
	identity := VerifiedIdentity{
		TenantID: "tenant-a", ActorUID: "actor-uid",
		AgentID:   pgtype.UUID{Bytes: [16]byte{1}, Valid: true},
		BindingID: pgtype.UUID{Bytes: [16]byte{2}, Valid: true},
	}
	route := AuthorizedRoute{ID: "documents", PolicyVersion: 7}
	event, err := NewAllowedEvidence(attempt, identity, route)
	if err != nil {
		t.Fatal(err)
	}
	return event, identity, route
}

func TestRecordBeforeForwardRequiresDurableACK(t *testing.T) {
	event, _, _ := allowed(t)
	failure := errors.New("upstream response body and bearer fixture")
	writers := map[string]DurableOutbox{
		"disabled": nil,
		"commit failed": commitFunc(func(_ context.Context, event Evidence) (string, error) {
			return event.SourceID(), failure
		}),
		"missing ACK": commitFunc(func(context.Context, Evidence) (string, error) {
			return "", nil
		}),
		"wrong ACK": commitFunc(func(context.Context, Evidence) (string, error) {
			return "other-source", nil
		}),
		"late ACK": commitFunc(func(ctx context.Context, event Evidence) (string, error) {
			<-ctx.Done()
			return event.SourceID(), nil
		}),
	}
	for name, writer := range writers {
		t.Run(name, func(t *testing.T) {
			forward, err := NewAuditor(writer, time.Millisecond).RecordBeforeForward(context.Background(), event,
				func(context.Context) (*http.Response, error) {
					t.Fatal("injected credentials before durable ACK")
					return nil, nil
				})
			if forward != nil || !errors.Is(err, ErrAuditUnavailable) || errors.Is(err, failure) {
				t.Fatalf("forward unlocked or unsafe error returned: %v", err)
			}
		})
	}
}

func TestReplayKeepsOneRecordAndOnlyOneForward(t *testing.T) {
	event, identity, _ := allowed(t)
	newEvent, _, _ := allowed(t)
	if event.SourceID() == newEvent.SourceID() || !strings.HasPrefix(event.SourceID(), "obo-proxy:") {
		t.Fatal("source IDs are not producer scoped and unique per incoming request")
	}
	records := make(map[string]string)
	var auditor PreInjectAuditor = NewAuditor(commitFunc(func(_ context.Context, evidence Evidence) (string, error) {
		key := evidence.SourceID()
		row := string(marshal(t, evidence))
		if previous, exists := records[key]; exists && previous != row {
			return "", errors.New("conflicting row")
		}
		records[key] = row
		return key, nil
	}), time.Second)
	forwardCalls := 0
	call := func(context.Context) (*http.Response, error) {
		if records[event.SourceID()] == "" {
			t.Fatal("forward ran before durable write")
		}
		forwardCalls++
		return nil, nil
	}
	ctx := context.Background()
	first, err := auditor.RecordBeforeForward(ctx, event, call)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := auditor.RecordBeforeForward(ctx, event, call)
	if err != nil || len(records) != 1 || forwardCalls != 0 {
		t.Fatalf("replay before forward: %d records, %d calls, %v", len(records), forwardCalls, err)
	}
	conflict, err := NewRejectionEvidence(event.attempt, &identity, nil, ReasonRateLimited)
	if err != nil {
		t.Fatal(err)
	}
	if err := auditor.RecordRejection(ctx, conflict); !errors.Is(err, ErrAuditUnavailable) {
		t.Fatalf("conflicting replay: %v", err)
	}
	if _, err := first(); err != nil {
		t.Fatalf("forward after ACK: %v", err)
	}
	if _, err := replay(); !errors.Is(err, ErrForwardUsed) || forwardCalls != 1 {
		t.Fatalf("replayed forward: %d calls, %v", forwardCalls, err)
	}
}

func TestAuditProjections(t *testing.T) {
	event, identity, route := allowed(t)
	for _, tc := range []struct {
		reason ReasonCode
		event  string
		result string
	}{
		{"", "credential_obo.injected", "success"},
		{ReasonGrantDenied, "credential_obo.denied", "denied"},
		{ReasonCredentialMissing, "credential_obo.unavailable", "failure"},
		{ReasonExpiredIdentity, "credential_obo.denied", "denied"},
	} {
		t.Run(tc.event+"/"+string(tc.reason), func(t *testing.T) {
			evidence := event
			if tc.reason != "" {
				var err error
				evidence, err = NewRejectionEvidence(event.attempt, &identity, &route, tc.reason)
				if err != nil {
					t.Fatal(err)
				}
				if forward, err := (*Auditor)(nil).RecordBeforeForward(context.Background(), evidence,
					func(context.Context) (*http.Response, error) { return nil, nil }); forward != nil || !errors.Is(err, ErrForwardDenied) {
					t.Fatalf("rejection unlocked forward: %v", err)
				}
			}
			row := object(t, marshal(t, evidence), "actor", "attrs", "event", "result", "tenant_id")
			projection, ok := ProjectTenant(evidence, identity.TenantID)
			if tc.reason == ReasonExpiredIdentity {
				if ok || string(row["tenant_id"]) != "null" || string(row["actor"]) != `"system"` {
					t.Fatal("expired identity was attributed to a tenant")
				}
				object(t, row["attrs"], "attemptId", "occurredAt", "reasonCode")
				return
			}
			if !ok || projection.Event != tc.event || projection.Result != tc.result ||
				projection.Attrs.ReasonCode != tc.reason || projection.Attrs.AgentID != identity.AgentID.String() {
				t.Fatalf("unexpected projection: %+v", projection)
			}
			attrs := []string{"agentId", "attemptId"}
			internal := []string{"actorUid", "agentId", "attemptId", "bindingId", "occurredAt"}
			if tc.reason != "" {
				attrs = append(attrs, "reasonCode")
				internal = append(internal, "reasonCode")
			}
			if tc.result != resultDenied {
				internal = append(internal, "policyVersion", "routeId")
			}
			object(t, row["attrs"], internal...)
			view := object(t, marshal(t, projection), "actor", "attrs", "event", "occurredAt", "result")
			object(t, view["attrs"], attrs...)
		})
	}
	if _, ok := ProjectTenant(event, "tenant-b"); ok {
		t.Fatal("cross-tenant projection")
	}
}

func TestCredentialLikeEvidenceInputsAreRejected(t *testing.T) {
	event, identity, route := allowed(t)
	for _, raw := range []string{"?token=derived-token", "Authorization: Bearer jwt.fixture.sig",
		"/internal/secrets/api-key", "https://client:client-secret@upstream", "upstream error: secret-body"} {
		route.ID = raw
		if _, err := NewAllowedEvidence(event.attempt, identity, route); !errors.Is(err, ErrInvalidEvidence) || strings.Contains(err.Error(), raw) {
			t.Fatal("raw route data was accepted or returned in an error")
		}
		if _, err := NewRejectionEvidence(event.attempt, &identity, nil, ReasonCode(raw)); !errors.Is(err, ErrInvalidEvidence) || strings.Contains(err.Error(), raw) {
			t.Fatal("raw reason was accepted or returned in an error")
		}
	}
}

func marshal(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func object(t *testing.T, data []byte, wantKeys ...string) map[string]json.RawMessage {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	if keys := slices.Sorted(maps.Keys(fields)); !slices.Equal(keys, slices.Sorted(slices.Values(wantKeys))) {
		t.Fatalf("keys = %v, want %v", keys, wantKeys)
	}
	return fields
}
