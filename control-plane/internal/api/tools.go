package api

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

const (
	defaultToolLimit = 50
	maxToolLimit     = 200
)

var errToolHistoryBindingMismatch = errors.New("request is pinned to an inactive binding")

type toolHistoryActivityStore interface {
	TouchAggregateActivity(context.Context, string, uuid.UUID, string, uuid.UUID) (bool, error)
}

// toolHistoryResponse is the additive v1 response shape. Source tells the
// client whether the page came from the live Actor or from a control-plane
// snapshot; Truncated reports whether the snapshot itself was cut short.
type toolHistoryResponse struct {
	Tools      []actor.ToolCallRecord `json:"tools"`
	NextCursor *string                `json:"nextCursor"`
	Source     string                 `json:"source"`
	Truncated  bool                   `json:"truncated"`
}

// getRequestTools serves tool-call history without ever waking a suspended
// Actor. Terminal requests read the final snapshot; suspending/suspended
// requests read the suspend snapshot; active/shared and harvest-pending
// requests proxy the live runtime. A cursor that was issued for another
// source or an older snapshot generation is rejected with 400.
func (a API) getRequestTools(c *gin.Context) {
	id, ok := requestUUID(c)
	if !ok {
		return
	}
	limit := defaultToolLimit
	if raw, present := c.GetQuery("limit"); present {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > maxToolLimit {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid limit"})
			return
		}
		limit = value
	}
	cursor, err := decodeToolCursor(c.Query("cursor"))
	if err != nil {
		a.writeToolCursorError(c)
		return
	}

	request, err := a.Store.GetRequest(c.Request.Context(), tenant(c), id)
	if !writeRequestError(c, err) {
		return
	}
	// The request exists but has not been dispatched to an Actor yet: there is
	// no submission to ask, which is an empty page rather than an error.
	if request.ActorSubmissionID == nil {
		if cursor.Source != "" {
			a.writeToolCursorError(c)
			return
		}
		c.JSON(http.StatusOK, toolHistoryResponse{
			Tools: []actor.ToolCallRecord{}, Source: toolCursorLive,
		})
		return
	}
	terminal := request.Status == "completed" || request.Status == "failed"
	if terminal {
		a.serveSnapshotTools(c, request, cursor, limit, true)
		return
	}
	shared, state, err := a.toolHistoryAggregateState(c.Request.Context(), request)
	if err != nil {
		if !errors.Is(err, errToolHistoryBindingMismatch) {
			a.logger().Warn("resolve aggregate for tool history",
				"request_id", request.ID, "error", err)
		}
		a.writeToolUnavailable(c)
		return
	}
	if shared || state == "active" || state == "config_switching" {
		a.serveLiveTools(c, request, cursor, limit, shared, state == "config_switching")
		return
	}
	if state == "suspending" || state == "suspended" {
		a.serveSnapshotTools(c, request, cursor, limit, false)
		return
	}
	a.writeToolUnavailable(c)
}

// toolHistoryAggregateState reports whether the request belongs to a shared
// Agent and, for dedicated Agents, the current aggregate state. A dedicated
// request whose pinned binding is no longer the active binding cannot be
// forwarded safely.
func (a API) toolHistoryAggregateState(ctx context.Context, request domain.Request) (bool, string, error) {
	agent, err := a.Store.GetAgent(ctx, request.TenantID, request.AgentID)
	if err != nil {
		return false, "", err
	}
	if agent.IsolationPolicy != "dedicated" {
		return true, "", nil
	}
	if request.AggregateID == "" {
		return false, "", errors.New("dedicated request has no aggregate id")
	}
	aggregate, err := a.Store.GetAggregateBindingView(ctx, request.TenantID, request.AgentID, request.AggregateID)
	if err != nil {
		return false, "", err
	}
	if aggregate.State == "active" &&
		(aggregate.BindingID == nil || *aggregate.BindingID != request.BindingID) {
		return false, "", errToolHistoryBindingMismatch
	}
	return false, aggregate.State, nil
}

func (a API) serveLiveTools(c *gin.Context, request domain.Request, cursor toolCursor, limit int, shared, switching bool) {
	op := worker.DrainRPC{Context: c.Request.Context()}
	if !shared {
		if !switching && !a.fenceLiveToolHistory(c, request, cursor, limit) {
			return
		}
		var err error
		op, err = worker.BeginDrainRPC(op.Context, a.Store, request)
		defer op.Close()
		if err != nil || switching && !op.Switching() {
			if s, ok := a.Store.(interface {
				ConfigDrainPrepared(context.Context, domain.Request) (bool, error)
			}); ok {
				if prepared, err := s.ConfigDrainPrepared(op.Context, request); err == nil && prepared {
					a.serveSnapshotTools(c, request, cursor, limit, false)
					return
				}
			}
			a.writeToolUnavailable(c)
			return
		}
	}
	if cursor.Source != "" && cursor.Source != toolCursorLive {
		a.writeToolCursorError(c)
		return
	}
	runtimeCursor := ""
	if cursor.Source == toolCursorLive {
		runtimeCursor = cursor.Runtime
	}
	if a.Resolver == nil {
		a.writeToolUnavailable(c)
		return
	}
	runtime, err := a.Resolver.Resolve(c.Request.Context(), request)
	if err != nil {
		a.logger().Warn("resolve actor for tool history",
			"request_id", request.ID, "submission_id", *request.ActorSubmissionID, "error", err)
		a.writeToolUnavailable(c)
		return
	}
	toolRuntime, ok := runtime.(actor.NonWakingToolCallRuntime)
	if !ok {
		a.logger().Warn("actor runtime does not expose non-waking tool history",
			"request_id", request.ID, "submission_id", *request.ActorSubmissionID)
		a.writeToolUnavailable(c)
		return
	}
	if err := toolRuntime.ReadyWithoutWake(op.Context); err != nil {
		if errors.Is(err, actor.ErrHarnessConflict) {
			a.logger().Warn("actor harness mismatch for tool history",
				"request_id", request.ID, "submission_id", *request.ActorSubmissionID, "error", err)
			c.JSON(http.StatusConflict, gin.H{"error": actor.ErrHarnessConflict.Error()})
			return
		}
		a.logger().Warn("actor not ready for tool history",
			"request_id", request.ID, "submission_id", *request.ActorSubmissionID, "error", err)
		a.writeToolUnavailable(c)
		return
	}
	if err := op.Check(); err != nil {
		a.writeToolUnavailable(c)
		return
	}
	page, err := toolRuntime.ToolCalls(op.Context, *request.ActorSubmissionID, limit, runtimeCursor)
	if err != nil {
		if errors.Is(err, actor.ErrToolHistoryNotFound) {
			a.logger().Warn("actor does not know submission for tool history",
				"request_id", request.ID, "submission_id", *request.ActorSubmissionID, "error", err)
		} else {
			a.logger().Warn("tool history call failed",
				"request_id", request.ID, "submission_id", *request.ActorSubmissionID, "error", err)
		}
		a.writeToolUnavailable(c)
		return
	}
	var next *string
	if page.NextCursor != nil && *page.NextCursor != "" {
		wrapped, err := encodeToolCursor(toolCursor{Source: toolCursorLive, Runtime: *page.NextCursor})
		if err != nil {
			a.logger().Error("encode tool history cursor", "request_id", request.ID, "error", err)
			a.writeToolUnavailable(c)
			return
		}
		next = &wrapped
	}
	tools := page.Tools
	if tools == nil {
		tools = []actor.ToolCallRecord{}
	}
	c.JSON(http.StatusOK, toolHistoryResponse{
		Tools: tools, NextCursor: next, Source: toolCursorLive,
	})
}

// fenceLiveToolHistory invalidates older idle suspend candidates. If suspension
// won the race, no Actor request is sent and the suspend snapshot path applies.
func (a API) fenceLiveToolHistory(c *gin.Context, request domain.Request, cursor toolCursor, limit int) bool {
	fenceStore, ok := a.Store.(toolHistoryActivityStore)
	if !ok {
		a.logger().Warn("tool history store cannot fence aggregate suspension",
			"request_id", request.ID)
		a.writeToolUnavailable(c)
		return false
	}
	touched, err := fenceStore.TouchAggregateActivity(
		c.Request.Context(), request.TenantID, request.AgentID, request.AggregateID, request.BindingID)
	if err != nil {
		a.logger().Warn("touch aggregate for tool history",
			"request_id", request.ID, "error", err)
		a.writeToolUnavailable(c)
		return false
	}
	if touched {
		return true
	}
	_, state, err := a.toolHistoryAggregateState(c.Request.Context(), request)
	if err != nil {
		if !errors.Is(err, errToolHistoryBindingMismatch) {
			a.logger().Warn("recheck aggregate for tool history",
				"request_id", request.ID, "error", err)
		}
		a.writeToolUnavailable(c)
		return false
	}
	if state == "suspending" || state == "suspended" {
		a.serveSnapshotTools(c, request, cursor, limit, false)
		return false
	}
	a.writeToolUnavailable(c)
	return false
}

func (a API) serveSnapshotTools(c *gin.Context, request domain.Request, cursor toolCursor, limit int, terminal bool) {
	snapshot, exists, err := a.Store.GetRequestToolSnapshot(c.Request.Context(), request.ID)
	if err != nil {
		a.logger().Warn("read tool snapshot", "request_id", request.ID, "error", err)
		a.writeToolUnavailable(c)
		return
	}
	if !exists {
		if !terminal && cursor.Source != "" {
			a.writeToolCursorError(c)
			return
		}
		a.writeToolUnavailable(c)
		return
	}
	// A final snapshot is authoritative for any request that has one. A
	// terminal request with only a suspend snapshot (or none) is historical
	// and unavailable; it must not wake the Actor.
	if snapshot.Kind != domain.ToolSnapshotFinal {
		if terminal || snapshot.Kind != domain.ToolSnapshotSuspend {
			a.writeToolUnavailable(c)
			return
		}
	}
	// Validate a suspend cursor before applying stale-state or freshness
	// fallbacks. Replacement by either a new generation or a stale marker is
	// a pagination transition and must invalidate the old cursor.
	if cursor.Source != "" &&
		(cursor.Source != toolCursorSnapshot || cursor.Generation != snapshot.Generation) {
		a.writeToolCursorError(c)
		return
	}
	if snapshot.State != domain.ToolSnapshotStateOK {
		if snapshot.Kind == domain.ToolSnapshotSuspend && cursor.Source != "" {
			a.writeToolCursorError(c)
			return
		}
		a.writeToolUnavailable(c)
		return
	}
	// The claim timestamp and snapshot are read in one SQL statement. A claim
	// committed before that read therefore fences every older suspend page,
	// even if the new capture and its stale marker both failed. Final history
	// remains authoritative and is not tied to a suspend cycle.
	if snapshot.Kind == domain.ToolSnapshotSuspend && snapshot.SuspendClaimedAt != nil &&
		snapshot.CapturedAt.Before(*snapshot.SuspendClaimedAt) {
		if cursor.Source != "" {
			a.writeToolCursorError(c)
			return
		}
		a.writeToolUnavailable(c)
		return
	}
	next := 0
	if cursor.Source != "" {
		next = cursor.Next
		if next > snapshot.RecordCount {
			a.writeToolCursorError(c)
			return
		}
	}
	// The generation predicate keeps this page on the metadata row read
	// above even if a suspend snapshot is replaced before the record query.
	records, err := a.Store.ListRequestToolCalls(c.Request.Context(), request.ID, snapshot.Generation, next, limit+1)
	if err != nil {
		a.logger().Warn("read tool snapshot records", "request_id", request.ID, "error", err)
		a.writeToolUnavailable(c)
		return
	}
	if len(records) == 0 && next < snapshot.RecordCount {
		// The generation disappeared between the metadata and record reads.
		a.writeToolCursorError(c)
		return
	}
	var nextCursor *string
	if len(records) > limit {
		records = records[:limit]
		wrapped, err := encodeToolCursor(toolCursor{
			Source: toolCursorSnapshot, Generation: snapshot.Generation, Next: next + limit,
		})
		if err != nil {
			a.logger().Error("encode tool snapshot cursor", "request_id", request.ID, "error", err)
			a.writeToolUnavailable(c)
			return
		}
		nextCursor = &wrapped
	}
	if records == nil {
		records = []actor.ToolCallRecord{}
	}
	c.JSON(http.StatusOK, toolHistoryResponse{
		Tools: records, NextCursor: nextCursor,
		Source: toolCursorSnapshot, Truncated: snapshot.Truncated,
	})
}

func (a API) writeToolUnavailable(c *gin.Context) {
	c.JSON(http.StatusServiceUnavailable, gin.H{"error": "tool history is unavailable"})
}

func (a API) writeToolCursorError(c *gin.Context) {
	c.JSON(http.StatusBadRequest, gin.H{"error": "invalid cursor"})
}
