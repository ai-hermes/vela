package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const maxCancelReasonRunes = 200

// cancelRequest proxies Runtime Protocol v2 §3 `POST /submissions/:id/cancel`
// for one tenant request. The control plane owns auth, request lookup, body
// validation, Actor wake/verify, error mapping, and audit; the runtime returns
// the neutral cancel state. The control plane records the first confirmation
// time. The reconciler observes the runtime's terminal state asynchronously.
func (a API) cancelRequest(c *gin.Context) {
	id, ok := requestUUID(c)
	if !ok {
		return
	}
	request, err := a.Store.GetRequest(c.Request.Context(), tenant(c), id)
	if !writeRequestError(c, err) {
		if errors.Is(err, pgx.ErrNoRows) {
			a.auditCancelRequest(c, audit.ResultFailure,
				domain.Request{ID: id, TenantID: tenant(c)}, "", "error", "request not found")
		}
		return
	}
	reason, err := parseCancelBody(c.Request.Body)
	if err != nil {
		a.auditCancelRequest(c, audit.ResultFailure, request, "", "error", err.Error())
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	// Terminal requests are idempotently settled per v2 §3.1. Short-circuit
	// before touching the Actor: it may already have been suspended/retired,
	// and a cancel of an completed/failed request must still return 200.
	if request.Status == "completed" || request.Status == "failed" {
		a.auditCancelRequest(c, audit.ResultSuccess, request, "settled")
		c.JSON(http.StatusOK, gin.H{
			"request": presentRequest(request, false),
			"cancel":  gin.H{"state": "settled"},
		})
		return
	}
	if request.ActorSubmissionID == nil {
		const message = "request has not been submitted to an actor"
		a.auditCancelRequest(c, audit.ResultFailure, request, "", "error", message)
		c.JSON(http.StatusConflict, gin.H{"error": message})
		return
	}
	op := worker.DrainRPC{Context: c.Request.Context()}
	if request.AggregateID != "" {
		binding, err := a.Store.GetAggregateBindingView(c.Request.Context(), request.TenantID, request.AgentID, request.AggregateID)
		if err == nil && binding.BindingID != nil && *binding.BindingID == request.BindingID {
			op, err = worker.BeginDrainRPC(c.Request.Context(), a.Store, request)
			defer op.Close()
			if err == nil && binding.State == "config_switching" && !op.Switching() {
				err = domain.ErrAggregateConfigSwitching
			}
		}
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			a.auditCancelRequest(c, audit.ResultFailure, request, "", "error", audit.Error(err))
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "cancel is unavailable"})
			return
		}
	}
	submissionID := *request.ActorSubmissionID
	if a.Resolver == nil {
		a.auditCancelRequest(c, audit.ResultFailure, request, "", "error", "resolver is not configured")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "cancel is unavailable"})
		return
	}
	runtime, err := a.Resolver.Resolve(c.Request.Context(), request)
	if err != nil {
		a.logger().Warn("resolve actor for cancel",
			"request_id", request.ID, "submission_id", submissionID, "error", err)
		a.auditCancelRequest(c, audit.ResultFailure, request, "", "error", audit.Error(err))
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "cancel is unavailable"})
		return
	}
	// Ready wakes/verifies the Actor through the pinned binding, matching the
	// router semantics used elsewhere; a failed wakeup is unavailable, not an
	// internal error.
	if err := op.Ready(runtime); err != nil {
		if errors.Is(err, actor.ErrHarnessConflict) {
			a.logger().Warn("actor harness mismatch for cancel",
				"request_id", request.ID, "submission_id", submissionID, "error", err)
			a.auditCancelRequest(c, audit.ResultFailure, request, "", "error", audit.Error(err))
			c.JSON(http.StatusConflict, gin.H{"error": actor.ErrHarnessConflict.Error()})
			return
		}
		a.logger().Warn("actor not ready for cancel",
			"request_id", request.ID, "submission_id", submissionID, "error", err)
		a.auditCancelRequest(c, audit.ResultFailure, request, "", "error", audit.Error(err))
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "cancel is unavailable"})
		return
	}
	cancelRuntime, ok := runtime.(actor.CancelRuntime)
	if !ok {
		a.logger().Warn("actor runtime does not expose cancel",
			"request_id", request.ID, "submission_id", submissionID)
		a.auditCancelRequest(c, audit.ResultFailure, request, "", "error", "cancel is not supported")
		c.JSON(http.StatusNotImplemented, gin.H{"error": "cancel is not supported"})
		return
	}
	if err := op.Check(); err != nil {
		a.auditCancelRequest(c, audit.ResultFailure, request, "", "error", audit.Error(err))
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "cancel is unavailable"})
		return
	}
	result, err := cancelRuntime.Cancel(op.Context, submissionID, reason)
	if err != nil {
		switch {
		case errors.Is(err, actor.ErrCancelUnsupported):
			a.logger().Warn("actor runtime does not support cancel",
				"request_id", request.ID, "submission_id", submissionID, "error", err)
			a.auditCancelRequest(c, audit.ResultFailure, request, "", "error", audit.Error(err))
			c.JSON(http.StatusNotImplemented, gin.H{"error": "cancel is not supported"})
		case errors.Is(err, actor.ErrCancelInvalid):
			message := strings.TrimPrefix(err.Error(), actor.ErrCancelInvalid.Error()+": ")
			if message == "" || message == err.Error() {
				message = "invalid cancel request"
			}
			a.logger().Warn("actor runtime rejected cancel request",
				"request_id", request.ID, "submission_id", submissionID, "error", err)
			a.auditCancelRequest(c, audit.ResultFailure, request, "", "error", audit.Error(err))
			c.JSON(http.StatusBadRequest, gin.H{"error": message})
		case errors.Is(err, actor.ErrSubmissionNotFound):
			// The tenant request exists; only the Actor no longer knows the
			// submission (lost/rebuilt/retired). Match tool history: 503.
			a.logger().Warn("actor does not know submission for cancel",
				"request_id", request.ID, "submission_id", submissionID, "error", err)
			a.auditCancelRequest(c, audit.ResultFailure, request, "", "error", audit.Error(err))
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "cancel is unavailable"})
		default:
			a.logger().Warn("cancel call failed",
				"request_id", request.ID, "submission_id", submissionID, "error", err)
			a.auditCancelRequest(c, audit.ResultFailure, request, "", "error", audit.Error(err))
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "cancel is unavailable"})
		}
		return
	}
	switch result.State {
	case "aborted", "already_placed", "settled":
		if err := a.Store.RecordSyncCancelAccepted(op.Context, request.ID, request.BindingID, submissionID); err != nil {
			a.logger().Warn("persist runtime cancel confirmation", "request_id", request.ID, "error", err)
		}
	}
	status := http.StatusAccepted
	if result.State == "settled" {
		status = http.StatusOK
	}
	a.auditCancelRequest(c, audit.ResultSuccess, request, result.State)
	c.JSON(status, gin.H{
		"request": presentRequest(request, false),
		"cancel":  gin.H{"state": result.State},
	})
}

// getRequestCapabilities returns the pinned Actor's static /capabilities JSON
// document for capability-gated Console controls (v2 §10.2). It does not wake
// the harness; when the Actor/capabilities are unavailable the Console hides
// optional actions instead of guessing.
func (a API) getRequestCapabilities(c *gin.Context) {
	id, ok := requestUUID(c)
	if !ok {
		return
	}
	request, err := a.Store.GetRequest(c.Request.Context(), tenant(c), id)
	if !writeRequestError(c, err) {
		return
	}
	if a.Resolver == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "capabilities are unavailable"})
		return
	}
	runtime, err := a.Resolver.Resolve(c.Request.Context(), request)
	if err != nil {
		a.logger().Warn("resolve actor for capabilities", "request_id", request.ID, "error", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "capabilities are unavailable"})
		return
	}
	provider, ok := runtime.(actor.CapabilitiesDocumentRuntime)
	if !ok {
		c.JSON(http.StatusNotImplemented, gin.H{"error": "capabilities are not supported"})
		return
	}
	document, err := provider.CapabilitiesDocument(c.Request.Context())
	if err != nil {
		a.logger().Warn("read actor capabilities", "request_id", request.ID, "error", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "capabilities are unavailable"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"capabilities": document})
}

// parseCancelBody implements the v2 §3.1 strict body rules while permitting
// an entirely empty body: empty or `{}`, or optional `{"reason":"<≤200 chars>"}`.
// Unknown fields, wrong types, non-object JSON, trailing values, and an
// over-long reason are rejected. It does not use decode() so existing strict
// handlers keep requiring a JSON value.
func parseCancelBody(body io.Reader) (string, error) {
	raw, err := io.ReadAll(body)
	if err != nil {
		return "", errors.New("invalid JSON")
	}
	if len(raw) == 0 {
		return "", nil
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return "", errors.New("invalid JSON")
	}
	var input struct {
		Reason json.RawMessage `json:"reason"`
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		return "", errors.New("invalid JSON")
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return "", errors.New("invalid JSON")
	}
	if len(input.Reason) == 0 {
		return "", nil
	}
	if bytes.Equal(bytes.TrimSpace(input.Reason), []byte("null")) {
		return "", errors.New("reason must be a string")
	}
	var reason string
	if err := json.Unmarshal(input.Reason, &reason); err != nil {
		return "", errors.New("reason must be a string")
	}
	if utf8.RuneCountInString(reason) > maxCancelReasonRunes {
		return "", errors.New("reason must be at most 200 characters")
	}
	return reason, nil
}

func (a API) auditCancelRequest(c *gin.Context, result string, request domain.Request, state string, extra ...any) {
	attrs := make([]any, 0, 10+len(extra))
	if request.TenantID != "" {
		attrs = append(attrs, "tenant_id", request.TenantID)
	}
	if request.AgentID != uuid.Nil {
		attrs = append(attrs, "agent_id", request.AgentID.String())
	}
	if request.ID != uuid.Nil {
		attrs = append(attrs, "request_id", request.ID.String())
	}
	if request.ActorSubmissionID != nil {
		attrs = append(attrs, "submission_id", *request.ActorSubmissionID)
	}
	attrs = append(attrs, "state", state)
	attrs = append(attrs, extra...)
	audit.Log(a.logger(), "request.cancel", result, attrs...)
}
