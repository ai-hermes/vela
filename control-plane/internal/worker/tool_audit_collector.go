package worker

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type ToolAuditCollectionStore interface {
	ToolAuditStore
	ListToolAuditRequests(context.Context, uuid.UUID, uuid.UUID, int) ([]domain.Request, error)
}

type ToolAuditCollector struct {
	Store         ToolAuditCollectionStore
	Resolver      actor.RequestResolver
	Interval      time.Duration
	Timeout       time.Duration
	Logger        *slog.Logger
	WriteFailures func(string, int64)

	after uuid.UUID
}

func (c *ToolAuditCollector) Run(ctx context.Context) error {
	ticker := time.NewTicker(c.Interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := c.Scan(ctx); err != nil && ctx.Err() == nil {
			cmp.Or(c.Logger, slog.Default()).WarnContext(ctx, "scan tool audit sources", "error", err)
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
	return nil
}

func (c *ToolAuditCollector) Scan(ctx context.Context) error {
	const batch = 32
	requests, err := c.Store.ListToolAuditRequests(ctx, c.after, uuid.Nil, batch)
	if err != nil {
		return err
	}
	for _, req := range requests {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		c.after = req.ID
		pull, cancel := context.WithTimeout(ctx, c.Timeout)
		err := c.collect(pull, req, 4)
		cancel()
		if err != nil && ctx.Err() == nil {
			cmp.Or(c.Logger, slog.Default()).DebugContext(ctx, "tool audit will retry",
				"request_id", req.ID, "error", err)
		}
	}
	if len(requests) < batch {
		c.after = uuid.Nil
	}
	return nil
}

func (c *ToolAuditCollector) DrainBinding(ctx context.Context, bindingID uuid.UUID) {
	var after uuid.UUID
	for ctx.Err() == nil {
		requests, err := c.Store.ListToolAuditRequests(ctx, after, bindingID, 32)
		if err != nil || len(requests) == 0 {
			return
		}
		for _, req := range requests {
			_ = c.Drain(ctx, req)
			after = req.ID
		}
	}
}

// Drain never requests activation. Identity must be verified by the pinned
// client's authenticated health probe before the journal can be read.
func (c *ToolAuditCollector) Drain(ctx context.Context, req domain.Request) error {
	return c.collect(ctx, req, 10_000)
}

func (c *ToolAuditCollector) collect(ctx context.Context, req domain.Request, maxPages int) error {
	if req.ActorSubmissionID == nil {
		return nil
	}
	source := ToolAuditSource{RequestID: req.ID, BindingID: req.BindingID, TenantID: req.TenantID, SubmissionID: *req.ActorSubmissionID}
	cursor, err := c.Store.LoadToolAuditCursor(ctx, source)
	if errors.Is(err, pgx.ErrNoRows) || cursor.CloseReason != "" || (cursor.ReachedFinal && cursor.AckedSeq == cursor.CommittedSeq) {
		return nil
	}
	if err != nil {
		return err
	}
	runtime, err := c.Resolver.Resolve(ctx, req)
	if err != nil {
		return err
	}
	client, ok := runtime.(interface {
		nonWakingRuntime
		capabilitiesRuntime
		ToolAuditRuntime
	})
	if !ok {
		return nil
	}
	if err := client.ReadyWithoutWake(ctx); err != nil {
		return err
	}
	caps, err := client.Capabilities(ctx)
	if err != nil {
		return err
	}
	ingestor := ToolAuditIngestor{Store: c.Store, Runtime: client, Logger: c.Logger, WriteFailures: c.WriteFailures}
	if !caps.Features.SupportsToolAuditJournal() {
		return ingestor.closeUnsupported(ctx, source)
	}
	return ingestor.Ingest(ctx, source, maxPages)
}
