package policy

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

func TestBuildToolCallPin(t *testing.T) {
	t.Parallel()
	agentID := uuid.New()
	otherAgentID := uuid.New()
	tenant := testToolCallHook(nil, nil)
	agent := testToolCallHook(&agentID, []string{"write", "mcp:memory/*"})
	otherAgent := testToolCallHook(&otherAgentID, nil)
	otherTenant := testToolCallHook(&agentID, nil)
	otherTenant.TenantID = "other-tenant"
	disabled := agent
	disabled.Enabled = false
	unsubscribed := agent
	unsubscribed.Events = []string{"request.input"}
	empty := agent
	empty.ToolFilter = []string{}

	for _, tt := range []struct {
		name       string
		candidates []ToolCallHook
		wantHook   uuid.UUID
		wantWire   string
	}{
		{
			name: "no eligible subscription", candidates: []ToolCallHook{disabled, unsubscribed, otherAgent, otherTenant},
		},
		{
			name: "tenant default and omitted filter", candidates: []ToolCallHook{disabled, unsubscribed, tenant},
			wantHook: tenant.ID, wantWire: `{"matchAll":true}`,
		},
		{
			name: "agent wins with a narrower filter", candidates: []ToolCallHook{tenant, agent},
			wantHook: agent.ID, wantWire: `{"selectors":["mcp:memory/*","write"]}`,
		},
		{
			name: "explicitly empty agent filter suppresses tenant", candidates: []ToolCallHook{empty, tenant},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pin, err := BuildToolCallPin("tenant", agentID, tt.candidates)
			if err != nil {
				t.Fatal(err)
			}
			if tt.wantHook == uuid.Nil {
				if pin != nil {
					t.Fatalf("got pin %+v, want no instruction", pin)
				}
				return
			}
			if pin == nil || pin.HookID != tt.wantHook || pin.Generation != tenant.Generation {
				t.Fatalf("got pin %+v, want hook %v at generation %d", pin, tt.wantHook, tenant.Generation)
			}
			body, err := json.Marshal(pin.Instruction)
			if err != nil || string(body) != tt.wantWire {
				t.Fatalf("instruction = %s, %v, want %s", body, err, tt.wantWire)
			}
			if tt.wantHook == agent.ID && pin.Instruction.Matches("read") {
				t.Fatal("agent filter included a tool only the tenant default matched")
			}
		})
	}

	pin, err := BuildToolCallPin("tenant", agentID, []ToolCallHook{agent})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(agent.ToolFilter, []string{"write", "mcp:memory/*"}) {
		t.Fatalf("source filter was mutated: %v", agent.ToolFilter)
	}
	agent.ToolFilter[0] = "read"
	if !pin.Instruction.Matches("write") || pin.Instruction.Matches("read") {
		t.Fatal("pinned selectors changed with the source filter")
	}
}

func TestBuildToolCallPinRejectsInvalidFilters(t *testing.T) {
	t.Parallel()
	tooMany := make([]string, 65)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("tool-%d", i)
	}
	for name, filter := range map[string][]string{
		"duplicate":        {"write", "write"},
		"blank":            {""},
		"plain wildcard":   {"write*"},
		"malformed mcp":    {"mcp:memory/read/extra"},
		"bad server label": {"mcp:Memory/read"},
		"partial wildcard": {"mcp:memory/re*"},
		"long selector":    {strings.Repeat("x", 129)},
		"long filter":      tooMany,
	} {
		t.Run(name, func(t *testing.T) {
			pin, err := BuildToolCallPin("tenant", uuid.Nil, []ToolCallHook{testToolCallHook(nil, filter)})
			if pin != nil || !errors.Is(err, ErrInvalidToolFilter) {
				t.Fatalf("got (%+v, %v), want invalid filter and no instruction", pin, err)
			}
		})
	}
}

func TestToolCallInstructionMatches(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name      string
		selector  string
		canonical string
		aliases   []string
		want      bool
	}{
		{name: "plain exact", selector: "write", canonical: "write", want: true},
		{name: "mcp exact", selector: "mcp:memory/read", canonical: "mcp:memory/read", want: true},
		{name: "mcp wildcard", selector: "mcp:memory/*", canonical: "mcp:memory/read", want: true},
		{name: "registered alias", selector: "mcp_memory_read", canonical: "mcp:memory/read",
			aliases: []string{"mcp_memory_read"}, want: true},
		{name: "unregistered alias", selector: "mcp_memory_read", canonical: "mcp:memory/read"},
		{name: "no wildcard on aliases", selector: "mcp:memory/*", canonical: "mcp:other/read",
			aliases: []string{"mcp:memory/read"}},
		{name: "no inferred server", selector: "mcp:memory/*", canonical: "mcp_memory_read"},
		{name: "different server with shared prefix", selector: "mcp:memory/*", canonical: "mcp:memory-backup/read"},
		{name: "incomplete canonical name", selector: "mcp:memory/*", canonical: "mcp:memory/"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			instruction := ToolCallInstruction{Selectors: []string{tt.selector}}
			if got := instruction.Matches(tt.canonical, tt.aliases...); got != tt.want {
				t.Fatalf("Matches() = %t, want %t", got, tt.want)
			}
		})
	}
	if instruction := (ToolCallInstruction{MatchAll: true}); !instruction.Matches("write") {
		t.Fatal("matchAll did not match a registered tool")
	}
}

func TestToolCallPinValidateHook(t *testing.T) {
	t.Parallel()
	hook := testToolCallHook(nil, nil)
	pin, err := BuildToolCallPin("tenant", uuid.Nil, []ToolCallHook{hook})
	if err != nil {
		t.Fatal(err)
	}
	if err := pin.ValidateHook(&hook); err != nil {
		t.Fatalf("original hook rejected: %v", err)
	}
	drifted := hook
	drifted.Generation++
	disabled := hook
	disabled.Enabled = false
	unsubscribed := hook
	unsubscribed.Events = nil
	replaced := testToolCallHook(nil, nil)
	for name, current := range map[string]*ToolCallHook{
		"generation changed": &drifted,
		"disabled":           &disabled,
		"unsubscribed":       &unsubscribed,
		"different hook":     &replaced,
		"deleted":            nil,
	} {
		t.Run(name, func(t *testing.T) {
			if err := pin.ValidateHook(current); EvalErrorKind(err) != "policy_unavailable" {
				t.Fatalf("got %v, want policy_unavailable", err)
			}
		})
	}
}

func TestSummarizeToolCallArguments(t *testing.T) {
	t.Parallel()
	arguments := json.RawMessage(`{
		"Authorization":"Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJzZWNyZXQifQ.signature",
		"apiKey":"sk-example-token", "password":"password-value", "secret":"secret-value", "token":"token-value",
		"content":"#!/bin/sh\nprintf 'private script'\n", "path":"sk-token-in-allowed-field",
		"nested":{"private-key":[{"password":"deep-secret"}]}, "private-key-name":"arbitrary-value"
	}`)
	allowed := map[string]struct{}{
		"Authorization": {}, "apiKey": {}, "content": {}, "nested": {}, "path": {}, "missing": {},
	}
	summary, err := SummarizeToolCallArguments(arguments, allowed)
	want := "Authorization=[REDACTED], apiKey=[REDACTED], content=[REDACTED], nested=[REDACTED], path=[REDACTED]"
	if err != nil || summary.ArgumentSummary != want || summary.Truncated {
		t.Fatalf("summary = %+v, %v, want %q", summary, err, want)
	}
	summary, err = SummarizeToolCallArguments(arguments, nil)
	if err != nil || summary.ArgumentSummary != "9 arguments" || summary.Truncated {
		t.Fatalf("unknown schema = %+v, %v, want count only", summary, err)
	}
	summary, err = SummarizeToolCallArguments(arguments, map[string]struct{}{})
	if err != nil || summary != (ToolCallArgumentSummary{}) {
		t.Fatalf("empty schema = %+v, %v, want empty summary", summary, err)
	}
}

func TestSummarizeToolCallArgumentsUTF8Boundary(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name      string
		key       string
		want      string
		truncated bool
	}{
		{name: "exactly 512 bytes", key: strings.Repeat("x", 501), want: strings.Repeat("x", 501) + "=[REDACTED]"},
		{name: "three byte rune", key: strings.Repeat("中", 171), want: strings.Repeat("中", 170), truncated: true},
		{name: "four byte rune", key: "a" + strings.Repeat("🙂", 128), want: "a" + strings.Repeat("🙂", 127), truncated: true},
		{name: "control characters", key: "pa\x00th\n\r", want: "path=[REDACTED]"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			arguments, err := json.Marshal(map[string]string{tt.key: strings.Repeat("private content\n", 300)})
			if err != nil {
				t.Fatal(err)
			}
			got, err := SummarizeToolCallArguments(arguments, map[string]struct{}{tt.key: {}})
			if err != nil || got.ArgumentSummary != tt.want || got.Truncated != tt.truncated {
				t.Fatalf("got %+v, %v, want %q, truncated %t", got, err, tt.want, tt.truncated)
			}
			if len(got.ArgumentSummary) > 512 || !utf8.ValidString(got.ArgumentSummary) {
				t.Fatal("summary exceeds the byte limit or contains invalid UTF-8")
			}
		})
	}
}

func TestValidateToolCallApproval(t *testing.T) {
	t.Parallel()
	for _, payload := range []string{"{}", " \n{\t}\r"} {
		if err := ValidateToolCallApproval(true, json.RawMessage(payload)); err != nil {
			t.Fatalf("empty approval object rejected: %v", err)
		}
	}
	for _, payload := range []string{`{"arguments":{"path":"new"}}`, `{"arguments":{}}`, `{"arguments":null}`,
		`{"overrideArguments":{}}`, `null`, `[]`, "", "{", "{}{}", "{\u00a0}"} {
		if err := ValidateToolCallApproval(true, json.RawMessage(payload)); !errors.Is(err, ErrInvalidToolCallApproval) {
			t.Errorf("evaluated payload %q: got %v, want rejection", payload, err)
		}
	}
	if err := ValidateToolCallApproval(false, json.RawMessage(`{"arguments":{"path":"new"}}`)); err != nil {
		t.Fatalf("approval for a call without hook evaluation rejected: %v", err)
	}
}

func testToolCallHook(agentID *uuid.UUID, filter []string) ToolCallHook {
	return ToolCallHook{
		PolicyHook: domain.PolicyHook{
			ID: uuid.New(), TenantID: "tenant", AgentID: agentID, Enabled: true, Events: []string{ToolCallEvent},
		},
		ToolFilter: filter,
		Generation: 7,
	}
}
