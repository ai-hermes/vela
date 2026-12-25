package worker

import (
	"context"
	"errors"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/metrics"
	"github.com/ai-hermes/vela/control-plane/internal/toolsnapshot"
	"github.com/google/uuid"
)

// ToolSnapshotStore is the persistence contract for the final tool snapshot.
type ToolSnapshotStore interface {
	GetRequestToolSnapshot(context.Context, uuid.UUID) (domain.ToolSnapshot, bool, error)
	ReplaceRequestToolSnapshot(context.Context, uuid.UUID, string, string, []actor.ToolCallRecord, bool) (bool, error)
}

// ToolSnapshotStep captures the request's tool history during harvest, before
// the request is settled. It is idempotent: a final snapshot is never
// rewritten, so a rerun after a lost lease reuses the existing result.
type ToolSnapshotStep struct {
	Store      ToolSnapshotStore
	MaxRecords int
	MaxBytes   int64
}

func NewToolSnapshotStep(store ToolSnapshotStore, maxRecords int, maxBytes int64) *ToolSnapshotStep {
	return &ToolSnapshotStep{Store: store, MaxRecords: maxRecords, MaxBytes: maxBytes}
}

func (s *ToolSnapshotStep) Name() string { return "toolCalls" }

func (s *ToolSnapshotStep) Harvest(ctx context.Context, request HarvestRequest) (string, error) {
	if s == nil || s.Store == nil {
		return "unavailable", errors.New("tool snapshot store is not configured")
	}
	if !request.Deadline.IsZero() {
		if remaining := time.Until(request.Deadline); remaining <= 0 {
			return "unavailable", context.DeadlineExceeded
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, request.Deadline)
		defer cancel()
	}
	if existing, ok, err := s.Store.GetRequestToolSnapshot(ctx, request.Request.ID); err != nil {
		return "unavailable", err
	} else if ok && existing.Kind == domain.ToolSnapshotFinal && existing.State == domain.ToolSnapshotStateOK {
		if existing.Truncated {
			return "truncated", nil
		}
		return "complete", nil
	}
	if request.Request.ActorSubmissionID == nil {
		if _, err := s.Store.ReplaceRequestToolSnapshot(ctx, request.Request.ID,
			domain.ToolSnapshotFinal, domain.ToolSnapshotStateOK, nil, false); err != nil {
			metrics.IncToolSnapshot(domain.ToolSnapshotFinal, "unavailable")
			return "unavailable", err
		}
		metrics.IncToolSnapshot(domain.ToolSnapshotFinal, "ok")
		return "complete", nil
	}
	if request.Runtime == nil {
		metrics.IncToolSnapshot(domain.ToolSnapshotFinal, "unavailable")
		return "unavailable", errors.New("harvest runtime resolver is not configured")
	}
	runtime, err := request.Runtime(ctx)
	if err != nil {
		metrics.IncToolSnapshot(domain.ToolSnapshotFinal, "unavailable")
		return "unavailable", err
	}
	source, ok := runtime.(actor.ToolCallRuntime)
	if !ok {
		metrics.IncToolSnapshot(domain.ToolSnapshotFinal, "unavailable")
		return "unavailable", errors.New("actor runtime does not expose tool history")
	}
	// Resolve validates the pinned binding; Ready also verifies the live
	// identity and requested harness before tool history is read.
	if err := runtime.Ready(ctx); err != nil {
		metrics.IncToolSnapshot(domain.ToolSnapshotFinal, "unavailable")
		return "unavailable", err
	}
	captured, err := toolsnapshot.Capture(ctx, source, *request.Request.ActorSubmissionID, s.MaxRecords, s.MaxBytes)
	if err != nil {
		metrics.IncToolSnapshot(domain.ToolSnapshotFinal, "unavailable")
		return "unavailable", err
	}
	if _, err := s.Store.ReplaceRequestToolSnapshot(ctx, request.Request.ID,
		domain.ToolSnapshotFinal, domain.ToolSnapshotStateOK, captured.Records, captured.Truncated); err != nil {
		metrics.IncToolSnapshot(domain.ToolSnapshotFinal, "unavailable")
		return "unavailable", err
	}
	result := "complete"
	metricResult := "ok"
	if captured.Truncated {
		result = "truncated"
		metricResult = "truncated"
	}
	metrics.IncToolSnapshot(domain.ToolSnapshotFinal, metricResult)
	return result, nil
}
