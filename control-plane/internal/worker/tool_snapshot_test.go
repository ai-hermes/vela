package worker

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type snapshotStoreFake struct {
	snapshot domain.ToolSnapshot
	exists   bool
	records  []actor.ToolCallRecord
	getErr   error
	putErr   error
	puts     int
}

func (s *snapshotStoreFake) GetRequestToolSnapshot(context.Context, uuid.UUID) (domain.ToolSnapshot, bool, error) {
	return s.snapshot, s.exists, s.getErr
}

func (s *snapshotStoreFake) ReplaceRequestToolSnapshot(_ context.Context, _ uuid.UUID, kind, state string, records []actor.ToolCallRecord, truncated bool) (bool, error) {
	s.puts++
	if s.putErr != nil {
		return false, s.putErr
	}
	s.snapshot = domain.ToolSnapshot{
		Kind: kind, State: state, RecordCount: len(records),
		Truncated: truncated, Generation: s.snapshot.Generation + 1,
	}
	s.records = append([]actor.ToolCallRecord(nil), records...)
	s.exists = true
	return true, nil
}

type snapshotRuntimeFake struct {
	page     actor.ToolCallPage
	err      error
	calls    int
	readyErr error
}

func (r *snapshotRuntimeFake) Ready(context.Context) error { return r.readyErr }

func (r *snapshotRuntimeFake) Submit(context.Context, string, string, string) (actor.Submission, error) {
	return actor.Submission{}, errors.New("unused")
}

func (r *snapshotRuntimeFake) Query(context.Context, int64) (json.RawMessage, string, error) {
	return nil, "", errors.New("unused")
}

func (r *snapshotRuntimeFake) ToolCalls(context.Context, int64, int, string) (actor.ToolCallPage, error) {
	r.calls++
	return r.page, r.err
}

func snapshotRequest(submission *int64) HarvestRequest {
	request := domain.Request{ID: uuid.New(), Status: "admitted", ActorSubmissionID: submission}
	return HarvestRequest{Request: request, Deadline: time.Now().Add(time.Minute)}
}

func TestToolSnapshotStepCapturesFinalSnapshot(t *testing.T) {
	submissionID := int64(41)
	store := &snapshotStoreFake{}
	runtime := &snapshotRuntimeFake{page: actor.ToolCallPage{
		Tools: []actor.ToolCallRecord{{CallID: "call-1", Name: "read_file", Status: "done"}},
	}}
	step := NewToolSnapshotStep(store, 10, 1<<20)
	request := snapshotRequest(&submissionID)
	request.Runtime = func(context.Context) (actor.Runtime, error) { return runtime, nil }

	value, err := step.Harvest(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if value != "complete" {
		t.Fatalf("value = %q, want complete", value)
	}
	if !store.exists || store.snapshot.Kind != domain.ToolSnapshotFinal || store.snapshot.State != domain.ToolSnapshotStateOK {
		t.Fatalf("snapshot = %#v", store.snapshot)
	}
	if len(store.records) != 1 || store.records[0].CallID != "call-1" {
		t.Fatalf("records = %#v", store.records)
	}
}

func TestToolSnapshotStepReportsTruncation(t *testing.T) {
	submissionID := int64(41)
	store := &snapshotStoreFake{}
	runtime := &snapshotRuntimeFake{page: actor.ToolCallPage{
		Tools: []actor.ToolCallRecord{{CallID: "call-1"}, {CallID: "call-2"}},
	}}
	step := NewToolSnapshotStep(store, 1, 1<<20)
	request := snapshotRequest(&submissionID)
	request.Runtime = func(context.Context) (actor.Runtime, error) { return runtime, nil }

	value, err := step.Harvest(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if value != "truncated" || !store.snapshot.Truncated {
		t.Fatalf("value=%q truncated=%v, want truncated", value, store.snapshot.Truncated)
	}
}

func TestToolSnapshotStepReusesExistingFinalSnapshot(t *testing.T) {
	store := &snapshotStoreFake{
		exists:   true,
		snapshot: domain.ToolSnapshot{Kind: domain.ToolSnapshotFinal, State: domain.ToolSnapshotStateOK, Truncated: true},
	}
	runtime := &snapshotRuntimeFake{}
	step := NewToolSnapshotStep(store, 10, 1<<20)
	submissionID := int64(41)
	request := snapshotRequest(&submissionID)
	request.Runtime = func(context.Context) (actor.Runtime, error) { return runtime, nil }

	value, err := step.Harvest(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if value != "truncated" {
		t.Fatalf("value = %q, want truncated", value)
	}
	if runtime.calls != 0 || store.puts != 0 {
		t.Fatalf("runtime calls=%d puts=%d, want no recapture", runtime.calls, store.puts)
	}
}

func TestToolSnapshotStepStoresEmptyFinalWithoutSubmission(t *testing.T) {
	store := &snapshotStoreFake{}
	step := NewToolSnapshotStep(store, 10, 1<<20)
	value, err := step.Harvest(context.Background(), snapshotRequest(nil))
	if err != nil {
		t.Fatal(err)
	}
	if value != "complete" || !store.exists || store.snapshot.RecordCount != 0 {
		t.Fatalf("value=%q snapshot=%#v", value, store.snapshot)
	}
}

func TestToolSnapshotStepUnavailableOnRuntimeError(t *testing.T) {
	submissionID := int64(41)
	store := &snapshotStoreFake{}
	runtime := &snapshotRuntimeFake{err: errors.New("actor unavailable")}
	step := NewToolSnapshotStep(store, 10, 1<<20)
	request := snapshotRequest(&submissionID)
	request.Runtime = func(context.Context) (actor.Runtime, error) { return runtime, nil }

	value, err := step.Harvest(context.Background(), request)
	if err == nil || value != "unavailable" {
		t.Fatalf("value=%q err=%v, want unavailable error", value, err)
	}
	if store.exists {
		t.Fatal("failed capture must not write a final snapshot")
	}
}

func TestToolSnapshotStepUnavailableWhenNotReady(t *testing.T) {
	submissionID := int64(41)
	store := &snapshotStoreFake{}
	runtime := &snapshotRuntimeFake{readyErr: errors.New("identity mismatch")}
	step := NewToolSnapshotStep(store, 10, 1<<20)
	request := snapshotRequest(&submissionID)
	request.Runtime = func(context.Context) (actor.Runtime, error) { return runtime, nil }

	value, err := step.Harvest(context.Background(), request)
	if err == nil || value != "unavailable" {
		t.Fatalf("value=%q err=%v, want unavailable error", value, err)
	}
	if runtime.calls != 0 || store.exists {
		t.Fatalf("runtime calls=%d snapshot=%#v, want no capture", runtime.calls, store.snapshot)
	}
}

func TestToolSnapshotStepUnavailableAfterDeadline(t *testing.T) {
	store := &snapshotStoreFake{}
	step := NewToolSnapshotStep(store, 10, 1<<20)
	request := snapshotRequest(nil)
	request.Deadline = time.Now().Add(-time.Second)
	value, err := step.Harvest(context.Background(), request)
	if err == nil || value != "unavailable" {
		t.Fatalf("value=%q err=%v, want unavailable error", value, err)
	}
	if store.puts != 0 {
		t.Fatalf("puts=%d, want no snapshot write", store.puts)
	}
}
