package api

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type mcpRevisionStore struct {
	RequestStore
	configRevisionStore
}

func (mcpRevisionStore) CreateConfigRevision(_ context.Context, _ string, agentID uuid.UUID, _ string, raw json.RawMessage, _ string, _ bool) (domain.ConfigRevision, error) {
	_, err := domain.NormalizeAgentConfig(raw, agentID)
	return domain.ConfigRevision{}, err
}

func TestCreateRevisionMCPErrorIsRedacted(t *testing.T) {
	var logs bytes.Buffer
	a := API{Store: mcpRevisionStore{}, AdminToken: "test-admin", Logger: slog.New(slog.NewJSONHandler(&logs, nil))}
	for _, test := range []struct{ config, response, reason string }{
		{`{"mcpServers":{"a":{"transport":"http","url":"https://a.test/mcp?key=test-marker"}}}`, "invalid mcpServers", "invalid_mcp_servers"},
		{`{"mcpServers":{"a":{"test-marker":"secret","test-marker":"duplicate"}}}`, "invalid mcpServers", "invalid_mcp_servers"},
		{`{"metadata":{"test-marker":1,"test-marker":2}}`, "invalid agent config", "invalid_config"},
	} {
		logs.Reset()
		request := httptest.NewRequest("POST", "/admin/v1/tenants/test/agents/"+uuid.NewString()+"/config-revisions",
			strings.NewReader(`{"revisionId":"test-marker","config":`+test.config+`}`))
		request.Header.Set("Authorization", "Bearer test-admin")
		response := httptest.NewRecorder()
		a.Router().ServeHTTP(response, request)
		if response.Code != 400 || response.Body.String() != `{"error":"`+test.response+`"}` ||
			!strings.Contains(logs.String(), `"reason":"`+test.reason+`"`) || strings.Contains(logs.String(), "test-marker") {
			t.Fatalf("unexpected response or audit event: %d %s %s", response.Code, response.Body, &logs)
		}
	}
}
