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

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type reconcileStoreStub struct {
	requests  []domain.Request
	mu        sync.Mutex
	completed []uuid.UUID
}

func (s *reconcileStoreStub) ListAdmitted(_ context.Context, after uuid.UUID, limit int) ([]domain.Request, error) {
	var result []domain.Request
	for _, r := range s.requests {
		if r.ID.String() > after.String() && len(result) < limit {
			result = append(result, r)
		}
	}
	return result, nil
}
func (s *reconcileStoreStub) MarkCompleted(_ context.Context, id uuid.UUID, _ json.RawMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.completed = append(s.completed, id)
	return nil
}
func (s *reconcileStoreStub) MarkFailed(context.Context, uuid.UUID, json.RawMessage, string) error {
	return nil
}

type fairResolver struct{ bad uuid.UUID }

func (r fairResolver) Resolve(_ context.Context, req domain.Request) (actor.Runtime, error) {
	if req.BindingID == r.bad {
		return nil, errors.New("offline")
	}
	return doneRuntime{}, nil
}

type doneRuntime struct{}

func (doneRuntime) Ready(context.Context) error { return nil }
func (doneRuntime) Submit(context.Context, string, string) (actor.Submission, error) {
	return actor.Submission{}, nil
}
func (doneRuntime) Query(context.Context, int64) (json.RawMessage, string, error) {
	return json.RawMessage(`{"status":"done"}`), "done", nil
}
func TestReconciliationCursorPassesUnavailableFrontPage(t *testing.T) {
	s := &reconcileStoreStub{}
	bad, good := uuid.New(), uuid.New()
	submission := int64(1)
	for i := 1; i <= 101; i++ {
		id := uuid.Nil
		id[15] = byte(i)
		binding := bad
		if i == 101 {
			binding = good
		}
		s.requests = append(s.requests, domain.Request{ID: id, BindingID: binding, ActorSubmissionID: &submission})
	}
	r := &Reconciler{Store: s, Resolver: fairResolver{bad}, Interval: time.Millisecond, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	r.once(context.Background())
	r.once(context.Background())
	if len(s.completed) != 1 || s.completed[0] != s.requests[100].ID {
		t.Fatal("bad front page starved healthy route")
	}
	r.once(context.Background())
	if r.cursor != uuid.Nil {
		t.Fatal("cursor did not wrap")
	}
}
