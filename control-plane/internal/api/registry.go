package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/gin-gonic/gin"
)

func (a API) listAgents(c *gin.Context) {
	agents, err := a.Store.ListAgents(c.Request.Context(), tenant(c))
	if writeRegistryError(c, err) {
		c.JSON(http.StatusOK, gin.H{"agents": agents})
	}
}

func (a API) getAgent(c *gin.Context) {
	id, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	agent, err := a.Store.GetAgent(c.Request.Context(), tenant(c), id)
	if writeRegistryError(c, err) {
		c.JSON(http.StatusOK, gin.H{"agent": agent})
	}
}

func (a API) createTenant(c *gin.Context) {
	var input struct {
		ID string `json:"id"`
	}
	if decode(c, &input) != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	input.ID = strings.TrimSpace(input.ID)
	if writeRegistryError(c, a.Store.CreateTenant(c.Request.Context(), input.ID)) {
		c.JSON(http.StatusCreated, gin.H{"id": input.ID})
	}
}

func (a API) listTenants(c *gin.Context) {
	tenants, err := a.Store.ListTenants(c.Request.Context())
	if writeRegistryError(c, err) {
		c.JSON(http.StatusOK, gin.H{"tenants": tenants})
	}
}

func (a API) listAPIKeys(c *gin.Context) {
	tenantID := c.Param("tenantId")
	if _, err := a.Store.GetTenant(c.Request.Context(), tenantID); !writeRegistryError(c, err) {
		return
	}
	keys, err := a.Store.ListAPIKeys(c.Request.Context(), tenantID)
	if writeRegistryError(c, err) {
		c.JSON(http.StatusOK, gin.H{"keys": keys})
	}
}

func (a API) issueKey(c *gin.Context) {
	key, err := a.Store.IssueKey(c.Request.Context(), c.Param("tenantId"))
	if writeRegistryError(c, err) {
		c.JSON(http.StatusCreated, key)
	}
}

func (a API) revokeKey(c *gin.Context) {
	id, ok := pathUUID(c, "keyId")
	if !ok {
		return
	}
	if writeRegistryError(c, a.Store.RevokeKey(c.Request.Context(), c.Param("tenantId"), id)) {
		c.Status(http.StatusNoContent)
	}
}

func (a API) registerAgent(c *gin.Context) {
	var input domain.Registration
	if decode(c, &input) != nil || strings.TrimSpace(input.Name) == "" || len(input.Name) > 200 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid registration"})
		return
	}
	if input.IsolationPolicy == "" {
		input.IsolationPolicy = "shared"
	}
	if input.IsolationPolicy != "shared" && input.IsolationPolicy != "dedicated" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid isolationPolicy"})
		return
	}
	if a.Prober == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "registration probe is unavailable"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 30*time.Second)
	defer cancel()
	binding, err := a.Prober.Probe(ctx, input)
	if !writeRegistryError(c, err) {
		return
	}
	result, err := a.Store.RegisterAgent(ctx, c.Param("tenantId"), input, binding)
	if writeRegistryError(c, err) {
		c.JSON(http.StatusCreated, result)
	}
}

func (a API) listRegisteredAgents(c *gin.Context) {
	tenantID := c.Param("tenantId")
	agents, err := a.Store.ListAgents(c.Request.Context(), tenantID)
	if !writeRegistryError(c, err) {
		return
	}
	result := make([]domain.RegisteredAgent, 0, len(agents))
	for _, agent := range agents {
		binding, err := a.Store.GetAgentBinding(c.Request.Context(), tenantID, agent.ID)
		if !writeRegistryError(c, err) {
			return
		}
		result = append(result, domain.RegisteredAgent{Agent: agent, Binding: binding})
	}
	c.JSON(http.StatusOK, gin.H{"agents": result})
}

func (a API) setAgentEnabled(c *gin.Context) {
	id, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON"})
		return
	}
	if _, present := raw["isolationPolicy"]; present {
		c.JSON(http.StatusConflict, gin.H{"error": "isolationPolicy is immutable after registration"})
		return
	}
	var input struct {
		Enabled *bool `json:"enabled"`
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&input) != nil || decoder.Decode(new(any)) != io.EOF || input.Enabled == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "only enabled is accepted and required"})
		return
	}
	agent, err := a.Store.SetAgentEnabled(c.Request.Context(), c.Param("tenantId"), id, *input.Enabled)
	if writeRegistryError(c, err) {
		c.JSON(http.StatusOK, gin.H{"agent": agent})
	}
}

func (a API) listAggregateBindings(c *gin.Context) {
	id, ok := pathUUID(c, "agentId")
	if !ok {
		return
	}
	tenantID := c.Param("tenantId")
	if _, err := a.Store.GetAgent(c.Request.Context(), tenantID, id); !writeRegistryError(c, err) {
		return
	}
	bindings, err := a.Store.ListAggregateBindings(c.Request.Context(), tenantID, id)
	if writeRegistryError(c, err) {
		c.JSON(http.StatusOK, gin.H{"aggregateBindings": bindings})
	}
}
