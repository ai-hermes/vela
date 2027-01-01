package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

type auditEventStore interface {
	ListAuditEvents(context.Context, string, *store.AuditEventCursor, int) ([]store.AuditEventRow, error)
}

type adminAuditFailureRecorder interface {
	RecordAdminAuditFailure(context.Context, string, string, string, map[string]any)
}

func (a API) recordAdminAuditFailure(c *gin.Context, tenantID, event, principal string, attrs map[string]any) {
	if recorder, ok := a.Store.(adminAuditFailureRecorder); ok && a.AuditEventsEnabled {
		recorder.RecordAdminAuditFailure(c.Request.Context(), tenantID, event, principal, attrs)
	}
}

type auditEventResponse struct {
	ID         uuid.UUID      `json:"id"`
	Event      string         `json:"event"`
	Result     string         `json:"result"`
	Actor      string         `json:"actor"`
	Attrs      map[string]any `json:"attrs"`
	OccurredAt *time.Time     `json:"occurredAt"`
	CreatedAt  time.Time      `json:"createdAt"`
}

func (a API) listAuditEvents(c *gin.Context) {
	if !a.AuditEventsEnabled {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "audit events are disabled"})
		return
	}
	limit := 50
	if raw, present := c.GetQuery("limit"); present {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > 200 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid limit"})
			return
		}
		limit = value
	}
	var cursor *store.AuditEventCursor
	if raw, present := c.GetQuery("cursor"); present {
		createdAt, id, err := decodeCursor(raw)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid cursor"})
			return
		}
		cursor = &store.AuditEventCursor{CreatedAt: createdAt, ID: id}
	}
	unavailable := gin.H{"error": "audit events are unavailable"}
	reader, ok := a.Store.(auditEventStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, unavailable)
		return
	}
	rows, err := reader.ListAuditEvents(c.Request.Context(), tenant(c), cursor, limit+1)
	if errors.Is(err, store.ErrInvalidAuditEventCursor) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid cursor"})
		return
	}
	if err != nil {
		a.logger().WarnContext(c.Request.Context(), "list audit events", "error", err)
		c.JSON(http.StatusServiceUnavailable, unavailable)
		return
	}
	var nextCursor *string
	if len(rows) > limit {
		rows = rows[:limit]
		last := rows[limit-1]
		next, err := encodeCursor(last.CreatedAt, last.ID)
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, unavailable)
			return
		}
		nextCursor = &next
	}
	items := make([]auditEventResponse, 0, len(rows))
	for _, row := range rows {
		items = append(items, presentAuditEvent(row))
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "nextCursor": nextCursor})
}

func presentAuditEvent(row store.AuditEventRow) auditEventResponse {
	var evidence map[string]json.RawMessage
	// The outbox requires a JSON object. An undecodable value yields no attrs.
	_ = json.Unmarshal(row.Attrs, &evidence)
	item := auditEventResponse{
		ID: row.ID, Event: row.Event, Result: row.Result, Actor: row.Actor,
		CreatedAt: row.CreatedAt.UTC(), OccurredAt: readAuditAttr[time.Time](evidence["occurredAt"]),
		Attrs: make(map[string]any),
	}
	switch row.Event {
	case "tenant.suspend", "tenant.resume":
		copyAuditAttr[int64](evidence, item.Attrs, "affectedRequests")
		copyAuditAttr[bool](evidence, item.Attrs, "changed")
	case "aggregate.emergency_stop", "aggregate.reset":
		copyAuditAttr[uuid.UUID](evidence, item.Attrs, "agentId")
		copyAuditAttr[string](evidence, item.Attrs, "aggregateId")
		copyAuditAttr[int64](evidence, item.Attrs, "affectedRequests")
		if row.Event == "aggregate.reset" {
			item.Attrs["action"] = "force_reset"
		} else {
			copyAuditEnum(evidence, item.Attrs, "action", "stop", "retry", "force_reset", "orphan_cleanup")
		}
	case "tenant_quota.update":
		if fields := readAuditAttr[[]string](evidence["changedFields"]); fields != nil {
			allowed := make([]string, 0, len(*fields))
			for _, field := range *fields {
				switch field {
				case "maxConcurrent", "rpm", "dailyTokens":
					allowed = append(allowed, field)
				}
			}
			item.Attrs["changedFields"] = allowed
		}
	case "config_revision.activate", "config_revision.restore", "config_revision.reject", "config_revision.archive":
		if row.Event == "config_revision.restore" {
			copyAuditAttr[string](evidence, item.Attrs, "restoredFrom")
		}
		copyAuditAttr[uuid.UUID](evidence, item.Attrs, "agentId")
		copyAuditAttr[string](evidence, item.Attrs, "revisionId")
	case "agent.run_budget.update":
		copyAuditAttr[uuid.UUID](evidence, item.Attrs, "agentId")
		copyAuditAttr[string](evidence, item.Attrs, "revisionId")
		copyAuditEnum(evidence, item.Attrs, "changeType", "enabled", "disabled", "changed")
		if fields := readAuditAttr[[]string](evidence["changedFields"]); fields != nil {
			allowed := make([]string, 0, len(*fields))
			for _, field := range *fields {
				switch field {
				case "maxTokens", "maxCostNanoUsd", "minOutputTokens", "onExhausted":
					allowed = append(allowed, field)
				}
			}
			item.Attrs["changedFields"] = allowed
		}
	case "request.policy", "policy.decision.resolve":
		copyAuditAttr[uuid.UUID](evidence, item.Attrs, "requestId")
		copyAuditAttr[string](evidence, item.Attrs, "policyDecisionId")
		copyAuditEnum(evidence, item.Attrs, "decision", "allow", "deny", "pending")
	case "tool.settled":
		copyAuditAttr[uuid.UUID](evidence, item.Attrs, "requestId")
		copyAuditAttr[string](evidence, item.Attrs, "callId")
		copyAuditEnum(evidence, item.Attrs, "name", "read", "write", "edit", "bash", "codemode", "tool_search", "echo")
		copyAuditEnum(evidence, item.Attrs, "status", "done", "blocked", "error", "aborted", "interrupted", "unavailable")
		if string(evidence["endedAt"]) == "null" {
			item.Attrs["endedAt"] = nil
		} else {
			copyAuditAttr[time.Time](evidence, item.Attrs, "endedAt")
		}
	case "tool.audit_gap":
		copyAuditAttr[uuid.UUID](evidence, item.Attrs, "requestId")
		copyAuditEnum(evidence, item.Attrs, "reasonCode", "unsupported", "source_lost", "not_collected", "source_changed", "journal_gap", "capacity_exhausted")
	}
	return item
}

func readAuditAttr[T any](raw json.RawMessage) *T {
	var value *T
	if len(raw) == 0 || json.Unmarshal(raw, &value) != nil {
		return nil
	}
	return value
}

func copyAuditAttr[T any](src map[string]json.RawMessage, dst map[string]any, key string) {
	if value := readAuditAttr[T](src[key]); value != nil {
		dst[key] = *value
	}
}

func copyAuditEnum(src map[string]json.RawMessage, dst map[string]any, key string, allowed ...string) {
	if value := readAuditAttr[string](src[key]); value != nil && slices.Contains(allowed, *value) {
		dst[key] = *value
	}
}
