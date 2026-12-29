package api

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type cursorPayload struct {
	CreatedAt string `json:"createdAt"`
	ID        string `json:"id"`
}

func encodeCursor(createdAt time.Time, id uuid.UUID) (string, error) {
	payload, err := json.Marshal(cursorPayload{
		CreatedAt: createdAt.UTC().Format(time.RFC3339Nano),
		ID:        id.String(),
	})
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(payload), nil
}

func decodeCursor(raw string) (time.Time, uuid.UUID, error) {
	data, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return time.Time{}, uuid.Nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var payload cursorPayload
	if err := decoder.Decode(&payload); err != nil {
		return time.Time{}, uuid.Nil, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return time.Time{}, uuid.Nil, errors.New("invalid cursor")
	}
	if payload.CreatedAt == "" || payload.ID == "" {
		return time.Time{}, uuid.Nil, errors.New("invalid cursor")
	}
	createdAt, err := time.Parse(time.RFC3339Nano, payload.CreatedAt)
	if err != nil {
		return time.Time{}, uuid.Nil, err
	}
	id, err := uuid.Parse(payload.ID)
	if err != nil {
		return time.Time{}, uuid.Nil, err
	}
	return createdAt, id, nil
}

func invalidQuery(c *gin.Context) {
	c.JSON(http.StatusBadRequest, gin.H{"error": "invalid query"})
}

func parseListQuery(c *gin.Context) (domain.RequestFilter, int, bool) {
	var filter domain.RequestFilter
	limit := 20
	if raw, present := c.GetQuery("limit"); present {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > 100 {
			invalidQuery(c)
			return filter, 0, false
		}
		limit = value
	}
	if raw, present := c.GetQuery("status"); present {
		switch raw {
		case "queued", "admitted", "completed", "failed":
		default:
			invalidQuery(c)
			return filter, 0, false
		}
		value := raw
		filter.Status = &value
	}
	if raw, present := c.GetQuery("aggregateId"); present {
		value, ok := parseAggregateID(&raw)
		if !ok {
			invalidQuery(c)
			return filter, 0, false
		}
		filter.AggregateID = &value
	}
	if raw, present := c.GetQuery("cursor"); present {
		createdAt, id, err := decodeCursor(raw)
		if err != nil {
			invalidQuery(c)
			return filter, 0, false
		}
		filter.CursorTime = &createdAt
		filter.CursorID = &id
	}
	return filter, limit, true
}

func (a API) listRequests(c *gin.Context) {
	filter, limit, ok := parseListQuery(c)
	if !ok {
		return
	}
	if raw, present := c.GetQuery("parentRequestId"); present {
		parentID, err := uuid.Parse(raw)
		if err != nil {
			invalidQuery(c)
			return
		}
		filter.ParentRequestID = &parentID
	}
	if raw, present := c.GetQuery("agentId"); present {
		agentID, err := uuid.Parse(raw)
		if err != nil {
			invalidQuery(c)
			return
		}
		if !a.requireAgent(c, agentID) {
			return
		}
		filter.AgentID = &agentID
	}
	a.respondRequestList(c, filter, limit)
}

func (a API) listAgentRequests(c *gin.Context) {
	if _, present := c.GetQuery("agentId"); present {
		invalidQuery(c)
		return
	}
	agentID, err := uuid.Parse(c.Param("agentId"))
	if err != nil {
		invalidQuery(c)
		return
	}
	filter, limit, ok := parseListQuery(c)
	if !ok {
		return
	}
	if !a.requireAgent(c, agentID) {
		return
	}
	filter.AgentID = &agentID
	a.respondRequestList(c, filter, limit)
}

func (a API) requireAgent(c *gin.Context, agentID uuid.UUID) bool {
	_, err := a.Store.GetAgent(c.Request.Context(), tenant(c), agentID)
	if errors.Is(err, pgx.ErrNoRows) {
		c.JSON(http.StatusNotFound, gin.H{"error": "agent not found"})
		return false
	}
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "agent could not be loaded"})
		return false
	}
	return true
}

func (a API) respondRequestList(c *gin.Context, filter domain.RequestFilter, limit int) {
	requests, err := a.Store.ListRequests(c.Request.Context(), tenant(c), filter, limit+1)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "requests could not be loaded"})
		return
	}
	var nextCursor *string
	if len(requests) > limit {
		requests = requests[:limit]
		last := requests[len(requests)-1]
		cursor, err := encodeCursor(last.CreatedAt, last.ID)
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "requests could not be loaded"})
			return
		}
		nextCursor = &cursor
	}
	if err := a.attachListWaiting(c.Request.Context(), tenant(c), requests); err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "requests could not be loaded"})
		return
	}
	items := make([]requestResponse, 0, len(requests))
	for _, request := range requests {
		item := presentRequest(request, false)
		if filter.ParentRequestID != nil {
			tokens := max(request.ObservedTokens, domain.TokenUsage(request.Result))
			if tokens > 0 {
				item.TokensUsed = &tokens
			}
		}
		items = append(items, item)
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "nextCursor": nextCursor})
}
