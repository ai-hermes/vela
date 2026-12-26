package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type harvestStoreStub struct {
	claims           []domain.HarvestClaim
	completed        []completedHarvest
	completeOK       bool
	completeErrors   []error
	completeAttempts int
	released         []domain.HarvestClaim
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
	s.completeAttempts++
	if len(s.completeErrors) > 0 {
		err := s.completeErrors[0]
		s.completeErrors = s.completeErrors[1:]
		return false, err
	}
	var decoded map[string]string
	if err := json.Unmarshal(harvest, &decoded); err != nil {
		return false, err
	}
	s.completed = append(s.completed, completedHarvest{claim: claim, harvest: decoded, timedOut: timedOut})
	return s.completeOK, nil
}

func (s *harvestStoreStub) ReleaseHarvestClaim(_ context.Context, claim domain.HarvestClaim) (bool, error) {
	s.released = append(s.released, claim)
	return true, nil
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
		DeadlineAt: deadline, LeaseToken: uuid.New(),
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

func TestHarvesterEmptyPipelineDoesNotReportExpiredDeadlineAsTimeout(t *testing.T) {
	claim := pendingClaim(time.Now().Add(-time.Second))
	store := &harvestStoreStub{claims: []domain.HarvestClaim{claim}, completeOK: true}
	h := testHarvester(store)
	h.once(context.Background())
	if len(store.completed) != 1 {
		t.Fatalf("completed harvests = %d, want 1", len(store.completed))
	}
	if store.completed[0].timedOut {
		t.Fatal("empty pipeline reported a timeout although no step was skipped or cancelled")
	}
	if got := store.completed[0].harvest; len(got) != 0 {
		t.Fatalf("empty harvest = %v", got)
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

func TestHarvesterRetriesTransientCompletionError(t *testing.T) {
	claim := pendingClaim(time.Now().Add(time.Minute))
	store := &harvestStoreStub{
		claims: []domain.HarvestClaim{claim}, completeOK: true,
		completeErrors: []error{errors.New("temporary database error"), errors.New("temporary database error")},
	}
	h := testHarvester(store)
	h.once(context.Background())
	if store.completeAttempts != 3 || len(store.completed) != 1 || len(store.released) != 0 {
		t.Fatalf("completion attempts/completed/released = %d/%d/%d, want 3/1/0",
			store.completeAttempts, len(store.completed), len(store.released))
	}
}

func TestHarvesterReleasesLeaseAfterCompletionErrors(t *testing.T) {
	claim := pendingClaim(time.Now().Add(time.Minute))
	store := &harvestStoreStub{
		claims: []domain.HarvestClaim{claim},
		completeErrors: []error{
			errors.New("database unavailable"), errors.New("database unavailable"), errors.New("database unavailable"),
		},
	}
	h := testHarvester(store)
	h.once(context.Background())
	if store.completeAttempts != maxHarvestCompletionAttempts || len(store.completed) != 0 {
		t.Fatalf("completion attempts/completed = %d/%d", store.completeAttempts, len(store.completed))
	}
	if len(store.released) != 1 || store.released[0].LeaseExpiresAt != claim.LeaseExpiresAt ||
		store.released[0].LeaseToken != claim.LeaseToken {
		t.Fatalf("released claims = %+v, want exact claim %+v", store.released, claim)
	}
}

func TestHarvesterLeaseDefaultsToRecoveryGrace(t *testing.T) {
	h := &Harvester{Timeout: time.Hour}
	if got := h.lease(); got != 30*time.Second {
		t.Fatalf("default lease grace = %v, want 30s", got)
	}
}

type slotRefillStore struct {
	mu        sync.Mutex
	pending   []domain.HarvestClaim
	completed chan uuid.UUID
}

func (s *slotRefillStore) ClaimPendingHarvests(_ context.Context, owner string, _ time.Duration, limit int) ([]domain.HarvestClaim, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) == 0 || limit != 1 {
		return nil, nil
	}
	claim := s.pending[0]
	s.pending = s.pending[1:]
	claim.LeaseOwner = owner
	claim.LeaseToken = uuid.New()
	return []domain.HarvestClaim{claim}, nil
}

func (s *slotRefillStore) CompleteHarvest(_ context.Context, claim domain.HarvestClaim, _ json.RawMessage, _ bool) (bool, error) {
	s.completed <- claim.Request.ID
	return true, nil
}

func (s *slotRefillStore) ReleaseHarvestClaim(context.Context, domain.HarvestClaim) (bool, error) {
	return true, nil
}

type slotRefillStep struct {
	blockID uuid.UUID
	started chan uuid.UUID
	release chan struct{}
}

func (s *slotRefillStep) Name() string { return "toolCalls" }

func (s *slotRefillStep) Harvest(ctx context.Context, request HarvestRequest) (string, error) {
	s.started <- request.Request.ID
	if request.Request.ID == s.blockID {
		select {
		case <-s.release:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	return "complete", nil
}

func TestHarvesterSlotsRefillWithoutBatchBarrier(t *testing.T) {
	first := pendingClaim(time.Now().Add(time.Minute))
	second := pendingClaim(time.Now().Add(time.Minute))
	step := &slotRefillStep{
		blockID: first.Request.ID,
		started: make(chan uuid.UUID, 2), release: make(chan struct{}),
	}
	store := &slotRefillStore{
		pending: []domain.HarvestClaim{first}, completed: make(chan uuid.UUID, 2),
	}
	h := &Harvester{
		Store: store, Steps: []HarvestStep{step}, Concurrency: 2,
		Interval: time.Millisecond, Timeout: time.Second,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.Run(ctx) }()
	var releaseOnce sync.Once
	releaseFirst := func() { releaseOnce.Do(func() { close(step.release) }) }
	t.Cleanup(func() {
		releaseFirst()
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("harvester did not stop")
		}
	})
	if got := <-step.started; got != first.Request.ID {
		t.Fatalf("first started request = %s, want %s", got, first.Request.ID)
	}

	store.mu.Lock()
	store.pending = append(store.pending, second)
	store.mu.Unlock()
	deadline := time.After(time.Second)
	for {
		select {
		case got := <-store.completed:
			if got == second.Request.ID {
				releaseFirst()
				if got := <-store.completed; got != first.Request.ID {
					t.Fatalf("first completed request = %s, want %s", got, first.Request.ID)
				}
				return
			}
			if got == first.Request.ID {
				t.Fatal("blocked first request completed before release")
			}
		case <-deadline:
			t.Fatal("second request waited behind the blocked batch slot")
		}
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
