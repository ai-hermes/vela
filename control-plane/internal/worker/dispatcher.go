package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/stream"
	"github.com/google/uuid"
)

type DispatchStore interface {
	GetRequestByID(context.Context, uuid.UUID) (domain.Request, error)
	MarkAdmitted(context.Context, uuid.UUID, int64) error
	MarkDispatchError(context.Context, uuid.UUID, string) error
}

type DispatchStream interface {
	Read(context.Context, time.Duration, int64) ([]stream.Message, error)
	Claim(context.Context, time.Duration, string, int64) ([]stream.Message, string, error)
	Ack(context.Context, string) error
}

type Dispatcher struct {
	Store    DispatchStore
	Stream   DispatchStream
	Resolver actor.RequestResolver
	MinIdle  time.Duration
	Logger   *slog.Logger
}

func (d *Dispatcher) Run(ctx context.Context) error {
	claimStart := "0-0"
	for {
		messages, next, err := d.Stream.Claim(ctx, d.MinIdle, claimStart, 20)
		if err != nil && ctx.Err() == nil {
			d.Logger.Error("claim pending messages", "error", err)
		} else {
			d.processBatch(ctx, messages)
			claimStart = next
			if claimStart == "0-0" {
				claimStart = "0-0"
			}
		}
		messages, err = d.Stream.Read(ctx, time.Second, 20)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			d.Logger.Error("read stream", "error", err)
			continue
		}
		d.processBatch(ctx, messages)
		if ctx.Err() != nil {
			return nil
		}
	}
}

func (d *Dispatcher) processBatch(ctx context.Context, messages []stream.Message) {
	var wg sync.WaitGroup
	slots := make(chan struct{}, 4)
	for _, message := range messages {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return
		}
		wg.Add(1)
		go func(message stream.Message) {
			defer wg.Done()
			defer func() { <-slots }()
			d.process(ctx, message)
		}(message)
	}
	wg.Wait()
}

func (d *Dispatcher) process(ctx context.Context, message stream.Message) {
	idText, ok := stringValue(message.Values["aggregate_id"])
	if !ok {
		d.Logger.Error("stream message has no aggregate_id", "message_id", message.ID)
		return
	}
	id, err := uuid.Parse(idText)
	if err != nil {
		d.Logger.Error("stream message has invalid aggregate_id", "message_id", message.ID)
		return
	}
	request, err := d.Store.GetRequestByID(ctx, id)
	if err != nil {
		d.Logger.Error("load request", "request_id", id, "error", err)
		return
	}
	if request.Status == "admitted" || request.Status == "completed" || request.Status == "failed" {
		if err := d.Stream.Ack(ctx, message.ID); err != nil {
			d.Logger.Error("ack already admitted request", "request_id", id, "error", err)
		}
		return
	}
	if request.Status != "queued" && request.Status != "dispatching" {
		d.Logger.Warn("request is not dispatchable", "request_id", id, "status", request.Status)
		return
	}
	runtime, err := d.Resolver.Resolve(ctx, request)
	if err != nil {
		d.recordError(ctx, request, fmt.Errorf("resolve pinned route: %w", err))
		return
	}
	logger := d.Logger.With("tenant_id", request.TenantID, "agent_id", request.AgentID, "binding_id", request.BindingID, "request_id", request.ID)
	if err := runtime.Ready(ctx); err != nil {
		d.recordError(ctx, request, fmt.Errorf("actor ready: %w", err))
		return
	}
	submission, err := runtime.Submit(ctx, request.RequestID, request.Prompt, request.AggregateID)
	if err != nil {
		d.recordError(ctx, request, fmt.Errorf("actor admission: %w", err))
		return
	}
	if err := d.Store.MarkAdmitted(ctx, id, submission.SubmissionID); err != nil {
		d.recordError(ctx, request, fmt.Errorf("record admission: %w", err))
		return
	}
	if err := d.Stream.Ack(ctx, message.ID); err != nil {
		logger.Error("ack admitted request", "submission_id", submission.SubmissionID, "error", err)
	}
}

func (d *Dispatcher) recordError(ctx context.Context, request domain.Request, err error) {
	d.Logger.Warn("dispatch deferred", "request_id", request.ID, "tenant_id", request.TenantID,
		"agent_id", request.AgentID, "binding_id", request.BindingID, "error", err)
	// lastError is exposed by tenant GET/SSE. Detailed transport errors can
	// include router addresses; retain those only in operator logs.
	_ = d.Store.MarkDispatchError(ctx, request.ID, "dispatch deferred; retrying the pinned Actor")
}

func stringValue(value any) (string, bool) {
	switch value := value.(type) {
	case string:
		return value, true
	case []byte:
		return string(value), true
	case json.Number:
		return value.String(), true
	default:
		return "", false
	}
}
