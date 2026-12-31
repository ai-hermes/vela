package provision

import (
	"context"
	"errors"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type suspendSnapshotStoreFake struct {
	requests   []domain.Request
	snapshots  map[uuid.UUID]domain.ToolSnapshot
	records    map[uuid.UUID][]actor.ToolCallRecord
	replaceErr error
}

func (s *suspendSnapshotStoreFake) ListAdmittedRequestsForBinding(context.Context, uuid.UUID) ([]domain.Request, error) {
	return s.requests, nil
}

func (s *suspendSnapshotStoreFake) ReplaceRequestToolSnapshot(_ context.Context, id uuid.UUID, kind, state string, records []actor.ToolCallRecord, truncated bool) (bool, error) {
	if s.replaceErr != nil {
		return false, s.replaceErr
	}
	if s.snapshots == nil {
		s.snapshots = make(map[uuid.UUID]domain.ToolSnapshot)
	}
	if s.records == nil {
		s.records = make(map[uuid.UUID][]actor.ToolCallRecord)
	}
	s.snapshots[id] = domain.ToolSnapshot{
		RequestID: id, Kind: kind, State: state,
		RecordCount: len(records), Truncated: truncated,
	}
	s.records[id] = append([]actor.ToolCallRecord(nil), records...)
	return true, nil
}

func (s *suspendSnapshotStoreFake) MarkRequestToolSnapshotStale(ctx context.Context, id uuid.UUID) (bool, error) {
	return s.ReplaceRequestToolSnapshot(ctx, id, domain.ToolSnapshotSuspend, domain.ToolSnapshotStateStale, nil, false)
}

type suspendSnapshotSourceFake struct {
	readyErr   error
	pages      map[int64]actor.ToolCallPage
	errs       map[int64]error
	readyCalls int
	toolCalls  int
}

func (s *suspendSnapshotSourceFake) Ready(context.Context) error {
	s.readyCalls++
	return s.readyErr
}

func (s *suspendSnapshotSourceFake) ToolCalls(_ context.Context, id int64, _ int, _ string) (actor.ToolCallPage, error) {
	s.toolCalls++
	if err := s.errs[id]; err != nil {
		return actor.ToolCallPage{}, err
	}
	page, ok := s.pages[id]
	if !ok {
		return actor.ToolCallPage{}, errors.New("unexpected submission")
	}
	return page, nil
}

func suspendRequest(id uuid.UUID, submission int64) domain.Request {
	return domain.Request{ID: id, Status: "admitted", ActorSubmissionID: &submission}
}

func TestCaptureSuspendSnapshotsStoresEachRequest(t *testing.T) {
	first, second := uuid.New(), uuid.New()
	store := &suspendSnapshotStoreFake{requests: []domain.Request{
		suspendRequest(first, 11), suspendRequest(second, 12),
	}}
	source := &suspendSnapshotSourceFake{pages: map[int64]actor.ToolCallPage{
		11: {Tools: []actor.ToolCallRecord{{CallID: "call-1"}}},
		12: {Tools: []actor.ToolCallRecord{{CallID: "call-2"}}},
	}}
	provisioner := &Provisioner{}

	provisioner.captureSuspendSnapshots(context.Background(), store, uuid.New(), source, func(context.Context) error { return nil })

	if source.readyCalls != 1 || source.toolCalls != 2 {
		t.Fatalf("ready=%d toolCalls=%d, want 1 and 2", source.readyCalls, source.toolCalls)
	}
	for _, id := range []uuid.UUID{first, second} {
		snapshot := store.snapshots[id]
		if snapshot.Kind != domain.ToolSnapshotSuspend || snapshot.State != domain.ToolSnapshotStateOK || snapshot.RecordCount != 1 {
			t.Fatalf("snapshot %s = %#v", id, snapshot)
		}
	}
}

func TestCaptureSuspendSnapshotsMarksAllStaleWhenNotReady(t *testing.T) {
	first, second := uuid.New(), uuid.New()
	store := &suspendSnapshotStoreFake{requests: []domain.Request{
		suspendRequest(first, 11), suspendRequest(second, 12),
	}}
	source := &suspendSnapshotSourceFake{readyErr: errors.New("harness mismatch")}
	provisioner := &Provisioner{}

	provisioner.captureSuspendSnapshots(context.Background(), store, uuid.New(), source, func(context.Context) error { return nil })

	if source.toolCalls != 0 {
		t.Fatalf("toolCalls = %d, want 0 after readiness failure", source.toolCalls)
	}
	for _, id := range []uuid.UUID{first, second} {
		if snapshot := store.snapshots[id]; snapshot.State != domain.ToolSnapshotStateStale {
			t.Fatalf("snapshot %s = %#v, want stale", id, snapshot)
		}
	}
}

func TestCaptureSuspendSnapshotsMarksOnlyFailedRequestStale(t *testing.T) {
	first, second := uuid.New(), uuid.New()
	store := &suspendSnapshotStoreFake{requests: []domain.Request{
		suspendRequest(first, 11), suspendRequest(second, 12),
	}}
	source := &suspendSnapshotSourceFake{
		pages: map[int64]actor.ToolCallPage{11: {Tools: []actor.ToolCallRecord{{CallID: "call-1"}}}},
		errs:  map[int64]error{12: errors.New("unknown submission")},
	}
	provisioner := &Provisioner{}

	provisioner.captureSuspendSnapshots(context.Background(), store, uuid.New(), source, func(context.Context) error { return nil })

	if snapshot := store.snapshots[first]; snapshot.State != domain.ToolSnapshotStateOK {
		t.Fatalf("first snapshot = %#v, want ok", snapshot)
	}
	if snapshot := store.snapshots[second]; snapshot.State != domain.ToolSnapshotStateStale {
		t.Fatalf("second snapshot = %#v, want stale", snapshot)
	}
}

func TestCaptureSuspendSnapshotsAppliesRecordLimit(t *testing.T) {
	id := uuid.New()
	store := &suspendSnapshotStoreFake{requests: []domain.Request{suspendRequest(id, 11)}}
	source := &suspendSnapshotSourceFake{pages: map[int64]actor.ToolCallPage{
		11: {Tools: []actor.ToolCallRecord{{CallID: "call-1"}, {CallID: "call-2"}}},
	}}
	provisioner := &Provisioner{ToolSnapshotMaxRecords: 1}

	provisioner.captureSuspendSnapshots(context.Background(), store, uuid.New(), source, func(context.Context) error { return nil })

	snapshot := store.snapshots[id]
	if snapshot.RecordCount != 1 || !snapshot.Truncated {
		t.Fatalf("snapshot = %#v, want one truncated record", snapshot)
	}
}

func TestCaptureSuspendSnapshotsSkipsRequestWithoutSubmission(t *testing.T) {
	id := uuid.New()
	store := &suspendSnapshotStoreFake{requests: []domain.Request{{ID: id, Status: "admitted"}}}
	source := &suspendSnapshotSourceFake{}
	provisioner := &Provisioner{}

	provisioner.captureSuspendSnapshots(context.Background(), store, uuid.New(), source, func(context.Context) error { return nil })

	if _, ok := store.snapshots[id]; ok {
		t.Fatal("request without submission must not get a snapshot")
	}
	if source.toolCalls != 0 {
		t.Fatalf("toolCalls = %d, want 0", source.toolCalls)
	}
}

func TestCaptureSuspendSnapshotsMarksStaleWithExpiredContext(t *testing.T) {
	id := uuid.New()
	store := &suspendSnapshotStoreFake{requests: []domain.Request{suspendRequest(id, 11)}}
	source := &suspendSnapshotSourceFake{pages: map[int64]actor.ToolCallPage{
		11: {Tools: []actor.ToolCallRecord{{CallID: "call-1"}}},
	}}
	provisioner := &Provisioner{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	provisioner.captureSuspendSnapshots(ctx, store, uuid.New(), source, func(context.Context) error { return nil })

	if snapshot := store.snapshots[id]; snapshot.State != domain.ToolSnapshotStateStale {
		t.Fatalf("snapshot = %#v, want stale after expired capture context", snapshot)
	}
}
