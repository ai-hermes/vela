// Package mcp implements the MCP Streamable HTTP JSON-RPC 2.0 endpoint.
package mcp

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ai-hermes/vela/samples/memory-mcp/internal/auth"
	"github.com/ai-hermes/vela/samples/memory-mcp/internal/obs"
	"github.com/ai-hermes/vela/samples/memory-mcp/internal/ratelimit"
	"github.com/ai-hermes/vela/samples/memory-mcp/internal/store"
)

const (
	serverName    = "vela-memory-mcp"
	serverVersion = "0.1.0"
	defaultBody   = 1 << 20
)

// Config configures the MCP handler.
type Config struct {
	MaxBodyBytes int64
	Now          func() time.Time
}

// Deps are the MCP handler dependencies.
type Deps struct {
	Store    store.Store
	Verifier auth.TokenVerifier
	Resolver auth.BindingResolver
	Limiter  *ratelimit.Limiter
	Metrics  *obs.Metrics
	Logger   *slog.Logger
}

// Server handles POST /mcp.
type Server struct {
	store    store.Store
	verifier auth.TokenVerifier
	resolver auth.BindingResolver
	limiter  *ratelimit.Limiter
	metrics  *obs.Metrics
	logger   *slog.Logger
	maxBody  int64
	now      func() time.Time
}

// New creates an MCP server handler.
func New(cfg Config, deps Deps) *Server {
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = defaultBody
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	limiter := deps.Limiter
	if limiter == nil {
		limiter = ratelimit.New(50, 100, nowFn)
	}
	metrics := deps.Metrics
	if metrics == nil {
		metrics = obs.NewMetrics()
	}
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{
		store:    deps.Store,
		verifier: deps.Verifier,
		resolver: deps.Resolver,
		limiter:  limiter,
		metrics:  metrics,
		logger:   logger,
		maxBody:  maxBody,
		now:      nowFn,
	}
}

type rpcEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

func marshalID(id json.RawMessage) json.RawMessage {
	if len(bytes.TrimSpace(id)) == 0 {
		return json.RawMessage("null")
	}
	return id
}

func marshalJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	body, err := marshalJSON(v)
	if err != nil {
		http.Error(w, `{"error":"internal error"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(append(body, '\n'))
}

func writeRPCResult(w http.ResponseWriter, id json.RawMessage, result any) {
	writeJSON(w, http.StatusOK, rpcResponse{JSONRPC: "2.0", ID: marshalID(id), Result: result})
}

func writeRPCError(w http.ResponseWriter, status int, id json.RawMessage, code int, message string) {
	writeJSON(w, status, rpcResponse{
		JSONRPC: "2.0",
		ID:      marshalID(id),
		Error:   &rpcError{Code: code, Message: message},
	})
}

func bearerToken(r *http.Request) (string, bool) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return "", false
	}
	fields := strings.Fields(values[0])
	if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") {
		return "", false
	}
	if fields[1] == "" {
		return "", false
	}
	return fields[1], true
}

func (s *Server) logOutcome(tenant, agent, aggregate, tool, collection, result string, status int, bytes int) {
	attrs := []any{
		"tenant", tenant,
		"agent", agent,
		"tool", tool,
		"result", result,
		"status", status,
		"bytes", bytes,
	}
	if aggregate != "" {
		attrs = append(attrs, "aggregate", aggregate)
	}
	if collection != "" {
		attrs = append(attrs, "collection", collection)
	}
	s.logger.Info("memory_tool", attrs...)
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeRPCError(w, http.StatusMethodNotAllowed, nil, -32600, "method not allowed")
		return
	}
	token, ok := bearerToken(r)
	if !ok {
		writeRPCError(w, http.StatusUnauthorized, nil, -32001, "unauthorized")
		return
	}
	principal, err := s.verifier.Verify(r.Context(), token)
	if err != nil {
		status := http.StatusUnauthorized
		if auth.IsUnavailable(err) {
			status = http.StatusServiceUnavailable
		}
		s.logger.Warn("memory_auth_failed", "stage", "jwt", "status", status)
		writeRPCError(w, status, nil, -32001, "unauthorized")
		return
	}
	binding, err := s.resolver.Lookup(r.Context(), principal.AteSpace, principal.ActorName, principal.ActorUID)
	if err != nil {
		status := http.StatusServiceUnavailable
		message := "identity lookup unavailable"
		if errors.Is(err, auth.ErrNoBinding) {
			status = http.StatusUnauthorized
			message = "unauthorized"
		}
		s.logger.Warn("memory_auth_failed", "stage", "binding", "status", status)
		writeRPCError(w, status, nil, -32001, message)
		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.maxBody))
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			writeRPCError(w, http.StatusRequestEntityTooLarge, nil, -32600, "request body too large")
			return
		}
		writeRPCError(w, http.StatusBadRequest, nil, -32700, "invalid request body")
		return
	}
	// JSON-RPC 2.0 batch requests (a top-level array) are not supported. The
	// negotiated protocol version 2025-06-18 removed the batch requirement.
	trimmedBody := bytes.TrimSpace(body)
	if len(trimmedBody) > 0 && trimmedBody[0] == '[' {
		writeRPCError(w, http.StatusBadRequest, nil, -32600, "batch requests are not supported")
		return
	}
	var env rpcEnvelope
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&env); err != nil {
		writeRPCError(w, http.StatusBadRequest, nil, -32700, "parse error")
		return
	}
	var trailing struct{}
	if err := dec.Decode(&trailing); err != io.EOF {
		writeRPCError(w, http.StatusBadRequest, nil, -32700, "parse error")
		return
	}
	if env.JSONRPC != "2.0" || strings.TrimSpace(env.Method) == "" {
		writeRPCError(w, http.StatusBadRequest, env.ID, -32600, "invalid request")
		return
	}
	// JSON-RPC 2.0 notifications (requests without an id) MUST NOT produce a
	// response and MUST NOT execute side-effecting methods. Accept MCP
	// notifications (notifications/initialized, notifications/cancelled, ...) and
	// any other notification with 202 and an empty body, without executing them.
	notification := len(bytes.TrimSpace(env.ID)) == 0
	if notification {
		w.WriteHeader(http.StatusAccepted)
		return
	}

	switch env.Method {
	case "initialize":
		var params struct {
			ProtocolVersion string          `json:"protocolVersion"`
			Capabilities    json.RawMessage `json:"capabilities"`
			ClientInfo      json.RawMessage `json:"clientInfo"`
		}
		if len(bytes.TrimSpace(env.Params)) > 0 && !bytes.Equal(bytes.TrimSpace(env.Params), []byte("null")) {
			if err := json.Unmarshal(env.Params, &params); err != nil {
				writeRPCError(w, http.StatusBadRequest, env.ID, -32602, "invalid params")
				return
			}
		}
		version := "2025-06-18"
		switch params.ProtocolVersion {
		case "2024-11-05", "2025-06-18":
			version = params.ProtocolVersion
		}
		writeRPCResult(w, env.ID, map[string]any{
			"protocolVersion": version,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": serverName, "version": serverVersion},
		})
		return
	case "ping":
		writeRPCResult(w, env.ID, map[string]any{})
		return
	case "tools/list":
		writeRPCResult(w, env.ID, map[string]any{"tools": ToolDefinitions()})
		return
	case "tools/call":
		s.handleToolCall(w, r, env, binding)
		return
	default:
		writeRPCError(w, http.StatusBadRequest, env.ID, -32601, "method not found")
		return
	}
}

type callParams struct {
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

func (s *Server) failTool(w http.ResponseWriter, env rpcEnvelope, binding auth.Binding, aggregate, tool, collection string, cerr *CallError) {
	if cerr.RetryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(cerr.RetryAfter))
	}
	s.logOutcome(binding.TenantID, binding.AgentID, aggregate, tool, collection, cerr.Result, cerr.Status, 0)
	s.metrics.Inc(tool, cerr.Result)
	writeRPCError(w, cerr.Status, env.ID, cerr.Code, cerr.Message)
}

func (s *Server) handleToolCall(w http.ResponseWriter, r *http.Request, env rpcEnvelope, binding auth.Binding) {
	var params callParams
	if len(bytes.TrimSpace(env.Params)) > 0 {
		if err := decodeStrict(env.Params, &params); err != nil {
			writeRPCError(w, http.StatusBadRequest, env.ID, -32602, "invalid params")
			return
		}
	}
	if !isKnownTool(params.Name) {
		s.failTool(w, env, binding, "", toolLabel(params.Name), "", badRequest("unknown tool"))
		return
	}
	values := r.Header.Values("X-Vela-Aggregate")
	if binding.Isolation == auth.IsolationShared && len(values) > 1 {
		s.failTool(w, env, binding, "", params.Name, "", &CallError{
			Status: http.StatusBadRequest, Code: -32602, Message: "multiple X-Vela-Aggregate headers", Result: "bad_request",
		})
		return
	}
	aggregateHeader := ""
	if len(values) == 1 {
		aggregateHeader = values[0]
	}
	scope, err := auth.ResolveScope(binding, aggregateHeader)
	if err != nil {
		if errors.Is(err, auth.ErrInvalidAggregate) {
			s.failTool(w, env, binding, "", params.Name, "", &CallError{
				Status: http.StatusBadRequest, Code: -32602, Message: "invalid or missing X-Vela-Aggregate", Result: "bad_request",
			})
		} else {
			s.failTool(w, env, binding, "", params.Name, "", &CallError{
				Status: http.StatusServiceUnavailable, Code: -32000, Message: "identity lookup unavailable", Result: "unavailable",
			})
		}
		return
	}
	allowed, retryAfter := s.limiter.Allow(binding.TenantID + "\x00" + binding.AgentID)
	if !allowed {
		secs := int(retryAfter.Seconds())
		if secs < 1 {
			secs = 1
		}
		s.failTool(w, env, binding, scope.Aggregate, params.Name, "", &CallError{
			Status: http.StatusTooManyRequests, Code: -32029, Message: "rate limit exceeded", Result: "rate_limited", RetryAfter: secs,
		})
		return
	}

	now := s.now()
	outcome, cerr := ExecuteTool(r.Context(), s.store, scope, params.Name, params.Arguments, now)
	if cerr != nil {
		s.failTool(w, env, binding, scope.Aggregate, params.Name, outcome.Collection, cerr)
		return
	}
	payloadBytes, err := marshalJSON(outcome.Payload)
	if err != nil {
		s.failTool(w, env, binding, scope.Aggregate, params.Name, outcome.Collection, &CallError{
			Status: http.StatusServiceUnavailable, Code: -32000, Message: "storage unavailable", Result: "unavailable",
		})
		return
	}
	result := map[string]any{
		"content":           []map[string]any{{"type": "text", "text": string(payloadBytes)}},
		"structuredContent": outcome.Payload,
		"isError":           false,
	}
	s.logOutcome(binding.TenantID, binding.AgentID, scope.Aggregate, params.Name, outcome.Collection, "ok", http.StatusOK, len(payloadBytes))
	s.metrics.Inc(params.Name, "ok")
	writeRPCResult(w, env.ID, result)
}

func isKnownTool(name string) bool {
	switch name {
	case ToolRemember, ToolRecall, ToolSearch, ToolForget, ToolList:
		return true
	default:
		return false
	}
}

func toolLabel(name string) string {
	if isKnownTool(name) {
		return name
	}
	return "unknown"
}
