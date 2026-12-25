package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type harvestStoreStub struct {
	claims     []domain.HarvestClaim
	completed  []completedHarvest
	completeOK bool
}

type completedHarvest struct {
	claim    domain.HarvestClaim
	harvest  map[string]string
	timedOut bool
}

func (s *harvestStoreStub) ClaimPendingHarvests(_ context.Context, owner string, _ time.Duration, _ int) ([]domain.HarvestClaim, error) {
	claims := s.claims
	for i := range claims {
		claims[i].LeaseOwner = owner
	}
	s.claims = nil
	return claims, nil
}

func (s *harvestStoreStub) CompleteHarvest(ctx context.Context, claim domain.HarvestClaim, harvest json.RawMessage, timedOut bool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	var decoded map[string]string
	if err := json.Unmarshal(harvest, &decoded); err != nil {
		return false, err
	}
	s.completed = append(s.completed, completedHarvest{claim: claim, harvest: decoded, timedOut: timedOut})
	return s.completeOK, nil
}

type fakeHarvestStep struct {
	name  string
	value string
	err   error
	wait  bool
	calls *[]string
}

func (f *fakeHarvestStep) Name() string { return f.name }

func (f *fakeHarvestStep) Harvest(ctx context.Context, _ HarvestRequest) (string, error) {
	if f.calls != nil {
		*f.calls = append(*f.calls, f.name)
	}
	if f.wait {
		<-ctx.Done()
		return "", ctx.Err()
	}
	return f.value, f.err
}

func testHarvester(store HarvestStore, steps ...HarvestStep) *Harvester {
	return &Harvester{
		Store: store, Steps: steps, Timeout: time.Second,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func pendingClaim(deadline time.Time) domain.HarvestClaim {
	return domain.HarvestClaim{
		Request: domain.Request{ID: uuid.New(), Status: "admitted"},
		Settlement: domain.SettleRequestInput{
			ID: uuid.New(), Status: "completed", Result: json.RawMessage(`{"status":"done"}`),
		},
		DeadlineAt: deadline,
	}
}

func TestHarvesterRunsStepsInOrderAndStoresResults(t *testing.T) {
	var calls []string
	claim := pendingClaim(time.Now().Add(time.Minute))
	store := &harvestStoreStub{claims: []domain.HarvestClaim{claim}, completeOK: true}
	h := testHarvester(store,
		&fakeHarvestStep{name: "toolCalls", value: "complete", calls: &calls},
		&fakeHarvestStep{name: "artifacts", value: "none", calls: &calls},
	)
	h.once(context.Background())
	if len(calls) != 2 || calls[0] != "toolCalls" || calls[1] != "artifacts" {
		t.Fatalf("step order = %v", calls)
	}
	if len(store.completed) != 1 {
		t.Fatalf("completed harvests = %d, want 1", len(store.completed))
	}
	got := store.completed[0]
	if got.harvest["toolCalls"] != "complete" || got.harvest["artifacts"] != "none" {
		t.Fatalf("harvest = %v", got.harvest)
	}
	if got.claim.LeaseOwner != "harvester" {
		t.Fatalf("lease owner = %q", got.claim.LeaseOwner)
	}
	if got.timedOut {
		t.Fatal("fresh deadline reported a timeout")
	}
}

func TestHarvesterDeadlineSkipsRemainingSteps(t *testing.T) {
	var calls []string
	claim := pendingClaim(time.Now().Add(-time.Second))
	store := &harvestStoreStub{claims: []domain.HarvestClaim{claim}, completeOK: true}
	h := testHarvester(store,
		&fakeHarvestStep{name: "toolCalls", value: "complete", calls: &calls},
		&fakeHarvestStep{name: "artifacts", value: "complete", calls: &calls},
	)
	h.once(context.Background())
	if len(calls) != 0 {
		t.Fatalf("expired deadline still ran steps: %v", calls)
	}
	if got := store.completed[0].harvest; got["toolCalls"] != "unavailable" || got["artifacts"] != "unavailable" {
		t.Fatalf("harvest = %v", got)
	}
	if !store.completed[0].timedOut {
		t.Fatal("expired deadline was not reported as a timeout")
	}
}

func TestHarvesterDeadlineCancelsSlowStepAndSkipsTheRest(t *testing.T) {
	var calls []string
	claim := pendingClaim(time.Now().Add(20 * time.Millisecond))
	store := &harvestStoreStub{claims: []domain.HarvestClaim{claim}, completeOK: true}
	h := testHarvester(store,
		&fakeHarvestStep{name: "toolCalls", wait: true, calls: &calls},
		&fakeHarvestStep{name: "artifacts", value: "complete", calls: &calls},
	)
	h.once(context.Background())
	if len(calls) != 1 || calls[0] != "toolCalls" {
		t.Fatalf("calls = %v, want only the first step", calls)
	}
	if got := store.completed[0].harvest; got["toolCalls"] != "unavailable" || got["artifacts"] != "unavailable" {
		t.Fatalf("harvest = %v", got)
	}
	if !store.completed[0].timedOut {
		t.Fatal("deadline exceeded during a step was not reported as a timeout")
	}
}

func TestHarvesterStepErrorIsUnavailable(t *testing.T) {
	claim := pendingClaim(time.Now().Add(time.Minute))
	store := &harvestStoreStub{claims: []domain.HarvestClaim{claim}, completeOK: true}
	h := testHarvester(store, &fakeHarvestStep{name: "toolCalls", err: errors.New("boom")})
	h.once(context.Background())
	if got := store.completed[0].harvest["toolCalls"]; got != "unavailable" {
		t.Fatalf("harvest toolCalls = %q, want unavailable", got)
	}
}

func TestUnavailableHarvestMarksEveryStep(t *testing.T) {
	raw := UnavailableHarvest([]HarvestStep{
		&fakeHarvestStep{name: "toolCalls"}, &fakeHarvestStep{name: "artifacts"},
	})
	var got map[string]string
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got["toolCalls"] != "unavailable" || got["artifacts"] != "unavailable" {
		t.Fatalf("harvest = %v", got)
	}
	if raw := UnavailableHarvest(nil); string(raw) != "{}" {
		t.Fatalf("empty harvest = %s", raw)
	}
}

func TestHarvestStepNamesPreservesPipelineOrder(t *testing.T) {
	names := HarvestStepNames([]HarvestStep{
		&fakeHarvestStep{name: "toolCalls"}, &fakeHarvestStep{name: "artifacts"},
	})
	if len(names) != 2 || names[0] != "toolCalls" || names[1] != "artifacts" {
		t.Fatalf("harvest step names = %v", names)
	}
	if names := HarvestStepNames(nil); len(names) != 0 {
		t.Fatalf("empty harvest step names = %v", names)
	}
}
