package api

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/gin-gonic/gin"
)

const (
	defaultToolLimit = 50
	maxToolLimit     = 200
)

// getRequestTools proxies one page of the runtime's tool-call history for a
// request (Runtime Protocol v1). The control plane owns only the request
// lookup, auth, and limit validation; cursor and records are forwarded
// verbatim. This endpoint reads no database table and adds no migration.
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
	cursor := c.Query("cursor")

	request, err := a.Store.GetRequest(c.Request.Context(), tenant(c), id)
	if !writeRequestError(c, err) {
		return
	}
	// The request exists but has not been dispatched to an Actor yet: there is
	// no submission to ask, which is an empty page rather than an error.
	if request.ActorSubmissionID == nil {
		c.JSON(http.StatusOK, gin.H{"tools": []actor.ToolCallRecord{}, "nextCursor": nil})
		return
	}
	if a.Resolver == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "tool history is unavailable"})
		return
	}
	runtime, err := a.Resolver.Resolve(c.Request.Context(), request)
	if err != nil {
		a.logger().Warn("resolve actor for tool history",
			"request_id", request.ID, "submission_id", *request.ActorSubmissionID, "error", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "tool history is unavailable"})
		return
	}
	// Ready wakes/verifies the Actor through the pinned binding, matching the
	// router semantics used elsewhere; a failed wakeup is unavailable, not an
	// internal error.
	if err := runtime.Ready(c.Request.Context()); err != nil {
		if errors.Is(err, actor.ErrHarnessConflict) {
			a.logger().Warn("actor harness mismatch for tool history",
				"request_id", request.ID, "submission_id", *request.ActorSubmissionID, "error", err)
			c.JSON(http.StatusConflict, gin.H{"error": actor.ErrHarnessConflict.Error()})
			return
		}
		a.logger().Warn("actor not ready for tool history",
			"request_id", request.ID, "submission_id", *request.ActorSubmissionID, "error", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "tool history is unavailable"})
		return
	}
	toolRuntime, ok := runtime.(actor.ToolCallRuntime)
	if !ok {
		a.logger().Warn("actor runtime does not expose tool history",
			"request_id", request.ID, "submission_id", *request.ActorSubmissionID)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "tool history is unavailable"})
		return
	}
	page, err := toolRuntime.ToolCalls(c.Request.Context(), *request.ActorSubmissionID, limit, cursor)
	if err != nil {
		// A runtime 404 means the Actor no longer knows this submission
		// (lost/retired/rebuilt). The tenant request still exists, so this is
		// unavailable history rather than a 404 on the request itself.
		if errors.Is(err, actor.ErrToolHistoryNotFound) {
			a.logger().Warn("actor does not know submission for tool history",
				"request_id", request.ID, "submission_id", *request.ActorSubmissionID, "error", err)
		} else {
			a.logger().Warn("tool history call failed",
				"request_id", request.ID, "submission_id", *request.ActorSubmissionID, "error", err)
		}
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "tool history is unavailable"})
		return
	}
	tools := page.Tools
	if tools == nil {
		tools = []actor.ToolCallRecord{}
	}
	c.JSON(http.StatusOK, gin.H{"tools": tools, "nextCursor": page.NextCursor})
}
