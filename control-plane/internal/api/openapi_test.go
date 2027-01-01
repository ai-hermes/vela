package api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestOpenAPIEndpointAndDocument(t *testing.T) {
	server := httptest.NewServer(API{}.Router())
	defer server.Close()

	res, err := http.Get(server.URL + "/openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("GET /openapi.yaml status = %d", res.StatusCode)
	}
	if ct := res.Header.Get("Content-Type"); ct != "application/yaml; charset=utf-8" {
		t.Fatalf("Content-Type = %q", ct)
	}
	if len(body) == 0 {
		t.Fatal("empty OpenAPI body")
	}
	var document map[string]any
	if err := yaml.Unmarshal(body, &document); err != nil {
		t.Fatalf("OpenAPI is not valid YAML: %v", err)
	}
	version, _ := document["openapi"].(string)
	if !strings.HasPrefix(version, "3.") {
		t.Fatalf("openapi version = %q", version)
	}
	info, _ := document["info"].(map[string]any)
	if info["title"] == "" || info["version"] == "" {
		t.Fatalf("incomplete info: %#v", info)
	}
	paths, _ := document["paths"].(map[string]any)
	if len(paths) == 0 {
		t.Fatal("OpenAPI document has no paths")
	}
	components, _ := document["components"].(map[string]any)
	schemas, _ := components["schemas"].(map[string]any)
	for _, schema := range []string{
		"Error", "Request", "Agent", "Binding", "AggregateBinding", "ActorBindingLookup", "Tenant", "APIKey",
		"Answer", "Failure", "RollbackNotice", "Registration", "TenantLoginResponse", "SessionResponse", "Progress",
		"ToolCallRecord", "ToolHistoryResponse", "CancelRequest", "CancelResponse",
		"EmergencyRecoveryRequest", "EmergencyRecovery", "EmergencyRecoveryResponse",
		"PendingInput", "InputRequest", "InputResponse", "EventRequest", "EventResponse",
		"PermissionDelta", "PolicyHook", "PolicyHookCreate", "PolicyHookUpdate", "PolicyHookResponse",
		"PolicyHooksResponse", "PolicyHookTestResponse", "PolicyDecisionRequest", "PolicyDecisionResponse",
		"CallbackEndpoint", "CallbackEndpointCreate", "CallbackEndpointUpdate", "CallbackEndpointResponse",
		"CallbackEndpointsResponse", "CallbackEndpointTestResponse",
		"CallbackDelivery", "CallbackDeliveryListResponse", "CallbackDeliveryResponse",
		"TenantQuotaLimits", "TenantQuotaOverrides", "TenantQuotaUsage",
		"TenantQuotaResponse", "AdminTenantQuotaResponse", "TenantQuotaUpdateRequest",
		"Artifact", "ArtifactRef", "ArtifactCreate", "ArtifactUploadIntent", "ArtifactDownloadIntent",
		"ArtifactResponse", "ArtifactUploadResponse", "ArtifactDownloadResponse", "ArtifactListResponse",
	} {
		if _, ok := schemas[schema]; !ok {
			t.Errorf("missing schema %q", schema)
		}
	}
	securitySchemes, _ := components["securitySchemes"].(map[string]any)
	for _, scheme := range []string{"bearerAuth", "tenantCookieAuth", "adminCookieAuth", "csrfToken"} {
		if _, ok := securitySchemes[scheme]; !ok {
			t.Errorf("missing security scheme %q", scheme)
		}
	}
}

func TestOpenAPICoversRouterRoutes(t *testing.T) {
	document, err := os.ReadFile("openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var spec struct {
		Paths map[string]map[string]any `yaml:"paths"`
	}
	if err := yaml.Unmarshal(document, &spec); err != nil {
		t.Fatal(err)
	}
	required := map[string][]string{
		"/healthz":                                      {"get"},
		"/readyz":                                       {"get"},
		"/metrics":                                      {"get"},
		"/openapi.yaml":                                 {"get"},
		"/auth/tenant/login":                            {"post"},
		"/auth/admin/login":                             {"post"},
		"/auth/session":                                 {"get"},
		"/auth/logout":                                  {"post"},
		"/v1/agents":                                    {"get"},
		"/v1/agents/{agentId}":                          {"get"},
		"/v1/agents/{agentId}/requests":                 {"get", "post"},
		"/v1/requests":                                  {"get"},
		"/v1/requests/{id}":                             {"get"},
		"/v1/requests/{id}/tools":                       {"get"},
		"/v1/requests/{id}/capabilities":                {"get"},
		"/v1/requests/{id}/cancel":                      {"post"},
		"/v1/requests/{id}/input":                       {"post"},
		"/v1/requests/{id}/events":                      {"get"},
		"/admin/v1/tenants":                             {"get", "post"},
		"/admin/v1/actor-bindings/lookup":               {"get"},
		"/admin/v1/tenants/{tenantId}/api-keys":         {"get", "post"},
		"/admin/v1/tenants/{tenantId}/api-keys/{keyId}": {"delete"},
		"/admin/v1/tenants/{tenantId}/agents":           {"get", "post"},
		"/admin/v1/tenants/{tenantId}/agents/{agentId}": {"patch"},
		"/admin/v1/tenants/{tenantId}/agents/{agentId}/aggregate-bindings":                                  {"get"},
		"/admin/v1/tenants/{tenantId}/agents/{agentId}/aggregate-bindings/{aggregateId}/retire":             {"post"},
		"/admin/v1/tenants/{tenantId}/agents/{agentId}/aggregate-bindings/{aggregateId}/reset":              {"post"},
		"/admin/v1/tenants/{tenantId}/agents/{agentId}/aggregate-bindings/{aggregateId}/emergency-recovery": {"post"},
		"/admin/v1/tenants/{tenantId}/agents/{agentId}/aggregate-bindings/{aggregateId}/suspend":            {"post"},
		"/admin/v1/tenants/{tenantId}/agents/{agentId}/aggregate-bindings/{aggregateId}/resume":             {"post"},
		"/admin/v1/tenants/{tenantId}/policy-hooks":                                                         {"get", "post"},
		"/admin/v1/tenants/{tenantId}/policy-hooks/{hookId}":                                                {"get", "patch", "delete"},
		"/admin/v1/tenants/{tenantId}/policy-hooks/{hookId}/test":                                           {"post"},
		"/admin/v1/tenants/{tenantId}/callback-endpoints":                                                   {"get", "post"},
		"/admin/v1/tenants/{tenantId}/callback-endpoints/{id}":                                              {"get", "patch", "delete"},
		"/admin/v1/tenants/{tenantId}/callback-endpoints/{id}/test":                                         {"post"},
		"/v1/callback-endpoints":          {"get"},
		"/v1/policy-decisions/{id}":       {"post"},
		"/v1/artifacts":                   {"get", "post"},
		"/v1/artifacts/{id}":              {"get", "delete"},
		"/v1/artifacts/{id}/download-url": {"get"},
		"/v1/artifacts/upload/{token}":    {"put"},
		"/v1/artifacts/download/{token}":  {"get", "head"},
	}
	// Added separately so the long path keys above keep their gofmt alignment.
	for path, methods := range map[string][]string{
		"/v1/quota":                          {"get"},
		"/admin/v1/tenants/{tenantId}/quota": {"get", "put"},
	} {
		required[path] = methods
	}
	for path, methods := range required {
		item, ok := spec.Paths[path]
		if !ok {
			t.Errorf("OpenAPI missing path %q", path)
			continue
		}
		for _, method := range methods {
			if _, ok := item[method]; !ok {
				t.Errorf("OpenAPI missing %s %s", strings.ToUpper(method), path)
			}
		}
	}

	// Every registered /v1 and /admin/v1 route in the frozen contract must be documented.
	router := API{}.engine()
	for _, route := range router.Routes() {
		// The audit list remains Proposed until the audit TCK verifies it.
		if route.Method == http.MethodGet && route.Path == "/v1/audit-events" {
			continue
		}
		if !strings.HasPrefix(route.Path, "/v1/") && !strings.HasPrefix(route.Path, "/admin/v1/") &&
			route.Path != "/v1" && route.Path != "/admin/v1" {
			continue
		}
		path := route.Path
		// Convert gin params (:name) to OpenAPI parameters ({name}).
		segments := strings.Split(path, "/")
		for i, segment := range segments {
			if strings.HasPrefix(segment, ":") {
				segments[i] = "{" + strings.TrimPrefix(segment, ":") + "}"
			}
		}
		path = strings.Join(segments, "/")
		item, ok := spec.Paths[path]
		if !ok {
			t.Errorf("router route %s %s missing from OpenAPI", route.Method, path)
			continue
		}
		if _, ok := item[strings.ToLower(route.Method)]; !ok {
			t.Errorf("router route %s %s missing from OpenAPI path item", route.Method, path)
		}
	}
}
