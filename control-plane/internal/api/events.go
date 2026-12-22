package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

const (
	maxEventKeyRunes     = 200
	maxEventPayloadBytes = 64 << 10
)

type eventStore interface {
	ResolveWebhookEvent(context.Context, string, string, json.RawMessage) ([]domain.ResolvedEventWait, error)
}

type parsedEvent struct {
	Key     string
	Payload json.RawMessage
}

type eventValidationError struct {
	status  int
	message string
	reason  string
}

func (e *eventValidationError) Error() string { return e.message }

func parseEventRequest(body io.Reader) (parsedEvent, *eventValidationError) {
	rawBody, err := io.ReadAll(body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return parsedEvent{}, &eventValidationError{status: http.StatusRequestEntityTooLarge, message: "payload exceeds 64 KiB", reason: "payload_too_large"}
		}
		return parsedEvent{}, &eventValidationError{status: http.StatusBadRequest, message: "invalid JSON", reason: "invalid_body"}
	}
	trimmed := bytes.TrimSpace(rawBody)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return parsedEvent{}, &eventValidationError{status: http.StatusBadRequest, message: "invalid JSON", reason: "invalid_body"}
	}
	var raw struct {
		Key     json.RawMessage `json:"key"`
		Payload json.RawMessage `json:"payload"`
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&raw); err != nil {
		return parsedEvent{}, &eventValidationError{status: http.StatusBadRequest, message: "invalid JSON", reason: "invalid_body"}
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return parsedEvent{}, &eventValidationError{status: http.StatusBadRequest, message: "invalid JSON", reason: "invalid_body"}
	}
	if len(raw.Key) == 0 {
		return parsedEvent{}, &eventValidationError{status: http.StatusBadRequest, message: "key must be a non-empty string", reason: "invalid_key"}
	}
	var key string
	if err := json.Unmarshal(raw.Key, &key); err != nil || key == "" || strings.TrimSpace(key) == "" {
		return parsedEvent{}, &eventValidationError{status: http.StatusBadRequest, message: "key must be a non-empty string", reason: "invalid_key"}
	}
	if utf8.RuneCountInString(key) > maxEventKeyRunes {
		return parsedEvent{}, &eventValidationError{status: http.StatusBadRequest, message: "key must be at most 200 characters", reason: "invalid_key"}
	}
	if len(raw.Payload) == 0 {
		return parsedEvent{}, &eventValidationError{status: http.StatusBadRequest, message: "payload is required", reason: "invalid_payload"}
	}
	value, err := decodeJSONValue(raw.Payload)
	if err != nil {
		return parsedEvent{}, &eventValidationError{status: http.StatusBadRequest, message: "invalid JSON", reason: "invalid_payload"}
	}
	normalized, err := json.Marshal(value)
	if err != nil {
		return parsedEvent{}, &eventValidationError{status: http.StatusBadRequest, message: "invalid payload", reason: "invalid_payload"}
	}
	if len(normalized) > maxEventPayloadBytes {
		return parsedEvent{}, &eventValidationError{status: http.StatusRequestEntityTooLarge, message: "payload exceeds 64 KiB", reason: "payload_too_large"}
	}
	return parsedEvent{Key: key, Payload: normalized}, nil
}

func (a API) postEvent(c *gin.Context) {
	tenantID := tenant(c)
	parsed, parseErr := parseEventRequest(c.Request.Body)
	if parseErr != nil {
		c.JSON(parseErr.status, gin.H{"error": parseErr.message})
		return
	}
	store, ok := a.Store.(eventStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "events are unavailable"})
		return
	}
	resolved, err := store.ResolveWebhookEvent(c.Request.Context(), tenantID, parsed.Key, parsed.Payload)
	if err != nil {
		a.logger().Warn("resolve webhook event failed", "tenant_id", tenantID, "event_key", parsed.Key, "error", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "event could not be resolved"})
		return
	}
	for _, wait := range resolved {
		a.auditEventResolution(c, wait, parsed.Key)
	}
	c.JSON(http.StatusOK, gin.H{"matched": len(resolved)})
}

func (a API) auditEventResolution(c *gin.Context, wait domain.ResolvedEventWait, key string) {
	attrs := make([]any, 0, 18)
	if wait.TenantID != "" {
		attrs = append(attrs, "tenant_id", wait.TenantID)
	}
	if wait.AgentID != uuid.Nil {
		attrs = append(attrs, "agent_id", wait.AgentID.String())
	}
	if wait.RequestUUID != uuid.Nil {
		attrs = append(attrs, "request_id", wait.RequestUUID.String())
	}
	if wait.HarnessID != "" {
		attrs = append(attrs, "actor", wait.HarnessID)
	}
	if wait.SubmissionID != nil {
		attrs = append(attrs, "submission_id", *wait.SubmissionID)
	}
	attrs = append(attrs, "kind", "result")
	if wait.PendingID != nil && *wait.PendingID != "" {
		attrs = append(attrs, "target", *wait.PendingID)
	}
	attrs = append(attrs,
		"input_id", wait.ID.String(),
		"source", "event",
		"event_key", key,
	)
	audit.Log(a.logger(), "request.input", audit.ResultSuccess, attrs...)
}
