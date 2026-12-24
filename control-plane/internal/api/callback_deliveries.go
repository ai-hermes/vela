package api

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/callback"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type callbackDeliveryStore interface {
	ListCallbackDeliveries(context.Context, string, domain.CallbackDeliveryFilter, int) ([]domain.CallbackDeliverySummary, error)
	RedriveCallbackDelivery(context.Context, string, uuid.UUID) (domain.CallbackDeliverySummary, error)
}

func validCallbackDeliveryStatus(raw string) bool {
	switch raw {
	case "pending", "delivering", "delivered", "dead":
		return true
	default:
		return false
	}
}

func validCallbackDeliveryEvent(raw string) bool {
	switch raw {
	case callback.EventCompleted, callback.EventFailed, callback.EventWaiting:
		return true
	default:
		return false
	}
}

func parseCallbackDeliveryListQuery(c *gin.Context) (domain.CallbackDeliveryFilter, int, bool) {
	var filter domain.CallbackDeliveryFilter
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
		if !validCallbackDeliveryStatus(raw) {
			invalidQuery(c)
			return filter, 0, false
		}
		value := raw
		filter.Status = &value
	}
	if raw, present := c.GetQuery("event"); present {
		if !validCallbackDeliveryEvent(raw) {
			invalidQuery(c)
			return filter, 0, false
		}
		value := raw
		filter.Event = &value
	}
	if raw, present := c.GetQuery("requestId"); present {
		id, err := uuid.Parse(raw)
		if err != nil {
			invalidQuery(c)
			return filter, 0, false
		}
		filter.RequestID = &id
	}
	if raw, present := c.GetQuery("endpointId"); present {
		id, err := uuid.Parse(raw)
		if err != nil {
			invalidQuery(c)
			return filter, 0, false
		}
		filter.EndpointID = &id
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

func (a API) respondCallbackDeliveryList(c *gin.Context, tenantID string) {
	filter, limit, ok := parseCallbackDeliveryListQuery(c)
	if !ok {
		return
	}
	deliveryStore, ok := a.Store.(callbackDeliveryStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "callback deliveries are unavailable"})
		return
	}
	deliveries, err := deliveryStore.ListCallbackDeliveries(c.Request.Context(), tenantID, filter, limit+1)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "callback deliveries are unavailable"})
		return
	}
	var nextCursor *string
	if len(deliveries) > limit {
		deliveries = deliveries[:limit]
		last := deliveries[len(deliveries)-1]
		cursor, err := encodeCursor(last.CreatedAt, last.ID)
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "callback deliveries are unavailable"})
			return
		}
		nextCursor = &cursor
	}
	if deliveries == nil {
		deliveries = []domain.CallbackDeliverySummary{}
	}
	c.JSON(http.StatusOK, gin.H{"items": deliveries, "nextCursor": nextCursor})
}

func (a API) listTenantCallbackDeliveries(c *gin.Context) {
	a.respondCallbackDeliveryList(c, tenant(c))
}

func (a API) listAdminCallbackDeliveries(c *gin.Context) {
	tenantID := c.Param("tenantId")
	if _, err := a.Store.GetTenant(c.Request.Context(), tenantID); !writeRegistryError(c, err) {
		return
	}
	a.respondCallbackDeliveryList(c, tenantID)
}

func callbackDeliveryActor(c *gin.Context, tenantID string, isAdmin bool) string {
	if isAdmin {
		// Admin bearer and cookie sessions for the same admin token share the
		// credential-derived principal, so prefer it over the session id to
		// keep one stable audit identity across both auth modes.
		if principal := c.GetString(ctxPrincipal); principal != "" {
			return principal
		}
		if resolved := c.GetString(ctxResolvedBy); resolved != "" {
			return "session:" + resolved
		}
		return "admin"
	}
	if resolved := c.GetString(ctxResolvedBy); resolved != "" {
		if c.GetString(ctxAuthMode) == authModeCookie {
			return "session:" + resolved
		}
		return "key:" + resolved
	}
	if principal := c.GetString(ctxPrincipal); principal != "" {
		return principal
	}
	return "tenant:" + tenantID
}

func (a API) auditCallbackRedrive(c *gin.Context, result, tenantID string, isAdmin bool,
	deliveryID, requestID uuid.UUID, extra ...any) {
	actorKind := "tenant"
	if isAdmin {
		actorKind = "admin"
	}
	attrs := []any{
		"tenant_id", tenantID,
		"actor_kind", actorKind,
		"actor", callbackDeliveryActor(c, tenantID, isAdmin),
		"delivery_id", deliveryID.String(),
	}
	if requestID != uuid.Nil {
		attrs = append(attrs, "request_id", requestID.String())
	}
	attrs = append(attrs, extra...)
	audit.Log(a.logger(), "callback.redrive", result, attrs...)
}

func (a API) redriveCallbackDelivery(c *gin.Context, tenantID string, isAdmin bool) {
	id, ok := pathUUID(c, "id")
	if !ok {
		return
	}
	deliveryStore, ok := a.Store.(callbackDeliveryStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "callback deliveries are unavailable"})
		return
	}
	summary, err := deliveryStore.RedriveCallbackDelivery(c.Request.Context(), tenantID, id)
	if err != nil {
		requestID := summary.RequestID
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			a.auditCallbackRedrive(c, audit.ResultFailure, tenantID, isAdmin, id, uuid.Nil, "reason", "not_found")
			c.JSON(http.StatusNotFound, gin.H{"error": "callback delivery not found"})
		case errors.Is(err, store.ErrCallbackDeliveryNotDead),
			errors.Is(err, store.ErrCallbackEndpointDisabled),
			errors.Is(err, store.ErrCallbackEndpointDeleted):
			a.auditCallbackRedrive(c, audit.ResultFailure, tenantID, isAdmin, id, requestID, "reason", err.Error())
			c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		default:
			a.auditCallbackRedrive(c, audit.ResultFailure, tenantID, isAdmin, id, requestID, "error", audit.Error(err))
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "callback deliveries are unavailable"})
		}
		return
	}
	a.auditCallbackRedrive(c, audit.ResultSuccess, tenantID, isAdmin, id, summary.RequestID)
	c.JSON(http.StatusOK, gin.H{"delivery": summary})
}

func (a API) redriveTenantCallbackDelivery(c *gin.Context) {
	a.redriveCallbackDelivery(c, tenant(c), false)
}

func (a API) redriveAdminCallbackDelivery(c *gin.Context) {
	tenantID := c.Param("tenantId")
	if _, err := a.Store.GetTenant(c.Request.Context(), tenantID); !writeRegistryError(c, err) {
		return
	}
	a.redriveCallbackDelivery(c, tenantID, true)
}
