package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/callback"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/policy"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

const maxCallbackSecretBytes = 512

type callbackEndpointStore interface {
	CreateCallbackEndpoint(context.Context, domain.CallbackEndpoint) (domain.CallbackEndpoint, error)
	ListCallbackEndpoints(context.Context, string) ([]domain.CallbackEndpoint, error)
	GetCallbackEndpoint(context.Context, string, uuid.UUID) (domain.CallbackEndpoint, error)
	UpdateCallbackEndpoint(context.Context, domain.CallbackEndpoint) (domain.CallbackEndpoint, error)
	DeleteCallbackEndpoint(context.Context, string, uuid.UUID) error
}

type callbackRequestStore interface {
	ResolveCallbackEndpointForRequest(context.Context, string, uuid.UUID, string) (uuid.UUID, error)
	CreateRequestWithCallbackEndpoint(context.Context, string, uuid.UUID, string, string, string, *string, ...*domain.ModelRef) (domain.Request, bool, error)
	CreateRequestWithBindingWithCallbackEndpoint(context.Context, string, uuid.UUID, uuid.UUID, string, string, string, *string, ...*domain.ModelRef) (domain.Request, bool, error)
}

type callbackEndpointCreateInput struct {
	AgentID   json.RawMessage `json:"agentId"`
	URL       *string         `json:"url"`
	Enabled   *bool           `json:"enabled"`
	Events    *[]string       `json:"events"`
	TimeoutMS *int            `json:"timeoutMs"`
	Secret    json.RawMessage `json:"secret"`
}

type callbackEndpointUpdateInput struct {
	AgentID   json.RawMessage `json:"agentId"`
	Enabled   *bool           `json:"enabled"`
	Events    *[]string       `json:"events"`
	TimeoutMS *int            `json:"timeoutMs"`
	Secret    json.RawMessage `json:"secret"`
}

func (a API) callbackHTTPClient() *http.Client {
	if a.CallbackHTTPClient != nil {
		return a.CallbackHTTPClient
	}
	return callback.NewHTTPClient(a.CallbackAllowlist)
}

func (a API) encryptCallbackSecret(secret string) ([]byte, int, error) {
	if a.PolicyKeyRing == nil {
		return nil, 0, policy.ErrSecretKeyMissing
	}
	return a.PolicyKeyRing.Encrypt([]byte(secret))
}

func (a API) decryptCallbackSecret(endpoint domain.CallbackEndpoint) ([]byte, error) {
	if a.PolicyKeyRing == nil {
		return nil, policy.ErrSecretKeyMissing
	}
	if endpoint.SecretKeyVersion <= 0 || len(endpoint.SecretCiphertext) == 0 {
		return nil, policy.ErrKeyVersion
	}
	return a.PolicyKeyRing.Decrypt(endpoint.SecretCiphertext, endpoint.SecretKeyVersion)
}

func validateCallbackEndpointConfig(endpoint *domain.CallbackEndpoint) string {
	if !callback.ValidateURL(endpoint.URL) {
		return "invalid url"
	}
	events, ok := callback.ValidateEventList(endpoint.Events)
	if !ok {
		return "invalid events"
	}
	endpoint.Events = events
	if endpoint.TimeoutMS < callback.MinTimeoutMS || endpoint.TimeoutMS > callback.MaxTimeoutMS {
		return "invalid timeoutMs"
	}
	return ""
}

func (a API) createCallbackEndpoint(c *gin.Context) {
	tenantID := c.Param("tenantId")
	var input callbackEndpointCreateInput
	if err := decodeStrictJSON(c.Request.Body, &input); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	if input.URL == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "url is required"})
		return
	}
	secretPresent, secret, err := parseOptionalStringRaw(input.Secret)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid secret"})
		return
	}
	if !secretPresent || secret == nil || *secret == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "secret is required"})
		return
	}
	if len(*secret) > maxCallbackSecretBytes {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid secret"})
		return
	}
	endpoint := domain.CallbackEndpoint{
		ID: uuid.New(), TenantID: tenantID, URL: *input.URL,
		Enabled: true, Events: callback.DefaultEvents(),
		TimeoutMS: callback.DefaultTimeoutMS,
	}
	if present, agentID, err := parseOptionalUUIDRaw(input.AgentID); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid agentId"})
		return
	} else if present {
		endpoint.AgentID = agentID
	}
	if input.Enabled != nil {
		endpoint.Enabled = *input.Enabled
	}
	if input.Events != nil {
		endpoint.Events = *input.Events
	}
	if input.TimeoutMS != nil {
		endpoint.TimeoutMS = *input.TimeoutMS
	}
	if message := validateCallbackEndpointConfig(&endpoint); message != "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": message})
		return
	}
	encrypted, keyVersion, encryptErr := a.encryptCallbackSecret(*secret)
	if encryptErr != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "secret encryption unavailable"})
		return
	}
	endpoint.SecretCiphertext = encrypted
	endpoint.SecretKeyVersion = keyVersion
	endpoint.HasSecret = true
	store, ok := a.Store.(callbackEndpointStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "callback endpoints are unavailable"})
		return
	}
	created, err := store.CreateCallbackEndpoint(c.Request.Context(), endpoint)
	if err != nil {
		a.auditCallbackEndpoint("callback.endpoint.create", audit.ResultFailure, tenantID, endpoint.ID, endpoint.AgentID, "", err)
		writeRegistryError(c, err)
		return
	}
	a.auditCallbackEndpoint("callback.endpoint.create", audit.ResultSuccess, tenantID, created.ID, created.AgentID, "", nil)
	c.JSON(http.StatusCreated, gin.H{"endpoint": created})
}

func (a API) listCallbackEndpoints(c *gin.Context) {
	tenantID := c.Param("tenantId")
	if _, err := a.Store.GetTenant(c.Request.Context(), tenantID); !writeRegistryError(c, err) {
		return
	}
	store, ok := a.Store.(callbackEndpointStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "callback endpoints are unavailable"})
		return
	}
	endpoints, err := store.ListCallbackEndpoints(c.Request.Context(), tenantID)
	if !writeRegistryError(c, err) {
		return
	}
	c.JSON(http.StatusOK, gin.H{"endpoints": endpoints})
}

func (a API) getCallbackEndpoint(c *gin.Context) {
	tenantID := c.Param("tenantId")
	endpointID, ok := pathUUID(c, "id")
	if !ok {
		return
	}
	store, ok := a.Store.(callbackEndpointStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "callback endpoints are unavailable"})
		return
	}
	endpoint, err := store.GetCallbackEndpoint(c.Request.Context(), tenantID, endpointID)
	if !writeRegistryError(c, err) {
		return
	}
	c.JSON(http.StatusOK, gin.H{"endpoint": endpoint})
}

func (a API) updateCallbackEndpoint(c *gin.Context) {
	tenantID := c.Param("tenantId")
	endpointID, ok := pathUUID(c, "id")
	if !ok {
		return
	}
	var input callbackEndpointUpdateInput
	if err := decodeStrictJSON(c.Request.Body, &input); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	store, ok := a.Store.(callbackEndpointStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "callback endpoints are unavailable"})
		return
	}
	endpoint, err := store.GetCallbackEndpoint(c.Request.Context(), tenantID, endpointID)
	if !writeRegistryError(c, err) {
		return
	}
	if input.Enabled != nil {
		endpoint.Enabled = *input.Enabled
	}
	if input.Events != nil {
		endpoint.Events = *input.Events
	}
	if input.TimeoutMS != nil {
		endpoint.TimeoutMS = *input.TimeoutMS
	}
	if present, agentID, err := parseOptionalUUIDRaw(input.AgentID); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid agentId"})
		return
	} else if present {
		endpoint.AgentID = agentID
	}
	secretPresent, secret, err := parseOptionalStringRaw(input.Secret)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid secret"})
		return
	}
	if secretPresent {
		if secret == nil || *secret == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "secret cannot be cleared"})
			return
		}
		if len(*secret) > maxCallbackSecretBytes {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid secret"})
			return
		}
	}
	if message := validateCallbackEndpointConfig(&endpoint); message != "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": message})
		return
	}
	if secretPresent {
		encrypted, keyVersion, encryptErr := a.encryptCallbackSecret(*secret)
		if encryptErr != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "secret encryption unavailable"})
			return
		}
		endpoint.SecretCiphertext = encrypted
		endpoint.SecretKeyVersion = keyVersion
		endpoint.HasSecret = true
	}
	updated, err := store.UpdateCallbackEndpoint(c.Request.Context(), endpoint)
	if err != nil {
		a.auditCallbackEndpoint("callback.endpoint.update", audit.ResultFailure, tenantID, endpointID, endpoint.AgentID, "", err)
		writeRegistryError(c, err)
		return
	}
	a.auditCallbackEndpoint("callback.endpoint.update", audit.ResultSuccess, tenantID, updated.ID, updated.AgentID, "", nil)
	c.JSON(http.StatusOK, gin.H{"endpoint": updated})
}

func (a API) deleteCallbackEndpoint(c *gin.Context) {
	tenantID := c.Param("tenantId")
	endpointID, ok := pathUUID(c, "id")
	if !ok {
		return
	}
	store, ok := a.Store.(callbackEndpointStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "callback endpoints are unavailable"})
		return
	}
	if err := store.DeleteCallbackEndpoint(c.Request.Context(), tenantID, endpointID); err != nil {
		a.auditCallbackEndpoint("callback.endpoint.delete", audit.ResultFailure, tenantID, endpointID, nil, "", err)
		writeRegistryError(c, err)
		return
	}
	a.auditCallbackEndpoint("callback.endpoint.delete", audit.ResultSuccess, tenantID, endpointID, nil, "", nil)
	c.Status(http.StatusNoContent)
}

type callbackTestPayload struct {
	ID         string `json:"id"`
	Event      string `json:"event"`
	OccurredAt string `json:"occurredAt"`
	Attempt    int    `json:"attempt"`
}

func (a API) testCallbackEndpoint(c *gin.Context) {
	tenantID := c.Param("tenantId")
	endpointID, ok := pathUUID(c, "id")
	if !ok {
		return
	}
	store, ok := a.Store.(callbackEndpointStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "callback endpoints are unavailable"})
		return
	}
	endpoint, err := store.GetCallbackEndpoint(c.Request.Context(), tenantID, endpointID)
	if !writeRegistryError(c, err) {
		return
	}
	secret, err := a.decryptCallbackSecret(endpoint)
	if err != nil {
		a.auditCallbackEndpoint("callback.endpoint.test", audit.ResultFailure, tenantID, endpointID, endpoint.AgentID, "secret_unavailable", nil)
		c.JSON(http.StatusOK, gin.H{"ok": false, "error": "secret_unavailable"})
		return
	}
	deliveryID := uuid.New()
	payload, err := json.Marshal(callbackTestPayload{
		ID: deliveryID.String(), Event: callback.EventTest,
		OccurredAt: time.Now().UTC().Format(time.RFC3339Nano), Attempt: 1,
	})
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "network"})
		return
	}
	statusCode, err := callback.Send(c.Request.Context(), a.callbackHTTPClient(), callback.Delivery{
		DeliveryID: deliveryID.String(), EndpointID: endpoint.ID.String(),
		URL: endpoint.URL, TimeoutMS: endpoint.TimeoutMS,
		Event: callback.EventTest, Body: payload, Secret: secret,
	})
	if err != nil {
		kind := callback.ErrorKind(err)
		response := gin.H{"ok": false, "error": kind}
		extra := []any{"reason", kind}
		var sendErr *callback.Error
		if errors.As(err, &sendErr) && sendErr.Status > 0 {
			response["statusCode"] = sendErr.Status
			extra = append(extra, "status_code", sendErr.Status)
		}
		a.auditCallbackEndpoint("callback.endpoint.test", audit.ResultFailure, tenantID, endpointID, endpoint.AgentID, "", nil, extra...)
		c.JSON(http.StatusOK, response)
		return
	}
	a.auditCallbackEndpoint("callback.endpoint.test", audit.ResultSuccess, tenantID, endpointID, endpoint.AgentID, "", nil, "status_code", statusCode)
	c.JSON(http.StatusOK, gin.H{"ok": true, "statusCode": statusCode})
}

func (a API) auditCallbackEndpoint(event, result, tenantID string, endpointID uuid.UUID, agentID *uuid.UUID, reason string, err error, extra ...any) {
	attrs := []any{"tenant_id", tenantID, "endpoint_id", endpointID.String()}
	if agentID != nil {
		attrs = append(attrs, "agent_id", agentID.String())
	}
	if reason != "" {
		attrs = append(attrs, "reason", reason)
	}
	if err != nil {
		attrs = append(attrs, "error", audit.Error(err))
	}
	attrs = append(attrs, extra...)
	audit.Log(a.logger(), event, result, attrs...)
}

func (a API) listTenantCallbackEndpoints(c *gin.Context) {
	store, ok := a.Store.(callbackEndpointStore)
	if !ok {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "callback endpoints are unavailable"})
		return
	}
	endpoints, err := store.ListCallbackEndpoints(c.Request.Context(), tenant(c))
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "callback endpoints could not be loaded"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"endpoints": endpoints})
}
