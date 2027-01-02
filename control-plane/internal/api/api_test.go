package api

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

func TestParseAggregateID(t *testing.T) {
	valid := []string{"a", "0", "default", "team-a", "a-b-c", "run-2026-01", "a1", "1a2"}
	for _, value := range valid {
		value := value
		got, ok := parseAggregateID(&value)
		if !ok || got != value {
			t.Fatalf("parseAggregateID(%q) = %q, %v; want valid", value, got, ok)
		}
	}
	maxLabel := strings.Repeat("a", 63)
	if got, ok := parseAggregateID(&maxLabel); !ok || got != maxLabel {
		t.Fatalf("63-character DNS-1123 label rejected: %q, %v", got, ok)
	}
	if got, ok := parseAggregateID(nil); !ok || got != "default" {
		t.Fatalf("omitted aggregateId = %q, %v; want default", got, ok)
	}

	invalid := []string{
		"",
		"A",
		"Team-A",
		"-lead",
		"trail-",
		"a.b",
		"a_b",
		"a:b",
		"has space",
		"a/b",
		"中文",
		maxLabel + "z",
	}
	for _, value := range invalid {
		value := value
		if got, ok := parseAggregateID(&value); ok {
			t.Fatalf("parseAggregateID(%q) = %q; want invalid", value, got)
		}
	}
}

func TestPresentRequestPromptPreviewTruncatesRunes(t *testing.T) {
	exact := strings.Repeat("中", 200)
	response := presentRequest(domain.Request{Prompt: exact}, false)
	if response.PromptPreview != exact || response.PromptTruncated {
		t.Fatalf("200-rune prompt truncated=%v preview length=%d", response.PromptTruncated, len([]rune(response.PromptPreview)))
	}
	long := strings.Repeat("中", 200) + "尾部内容"
	response = presentRequest(domain.Request{Prompt: long}, false)
	if !response.PromptTruncated || response.PromptPreview != exact {
		t.Fatalf("long prompt truncated=%v preview=%q", response.PromptTruncated, response.PromptPreview)
	}
	short := "hello"
	response = presentRequest(domain.Request{Prompt: short}, false)
	if response.PromptTruncated || response.PromptPreview != short {
		t.Fatalf("short prompt truncated=%v preview=%q", response.PromptTruncated, response.PromptPreview)
	}
}

func TestPresentRequestAnswerDerivation(t *testing.T) {
	result := json.RawMessage(`{"status":"done","answerEntry":{"model":[` +
		`{"provider":"agentgateway","model":"gpt-6-astra","content":[` +
		`{"type":"thinking","text":"hidden"},{"type":"text","text":"length="},{"type":"text","text":"5"}]},` +
		`{"provider":"second","model":"other","content":[{"type":"text","text":"!"}]}]}}`)
	response := presentRequest(domain.Request{Status: "completed", Result: result}, false)
	if response.Answer == nil || response.Answer.Text != "length=5!" ||
		response.Answer.Provider != "agentgateway" || response.Answer.Model != "gpt-6-astra" {
		t.Fatalf("unexpected answer: %#v", response.Answer)
	}

	emptyModel := json.RawMessage(`{"status":"done","answerEntry":{"model":[]}}`)
	response = presentRequest(domain.Request{Status: "completed", Result: emptyModel}, false)
	if response.Answer == nil || response.Answer.Text != "" || response.Answer.Provider != "" || response.Answer.Model != "" {
		t.Fatalf("unexpected empty-model answer: %#v", response.Answer)
	}
	raw, _ := json.Marshal(response)
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	answer, _ := decoded["answer"].(map[string]any)
	if _, ok := answer["provider"]; ok {
		t.Fatalf("provider should be omitted for empty model: %s", raw)
	}
	if _, ok := answer["model"]; ok {
		t.Fatalf("model should be omitted for empty model: %s", raw)
	}

	noAnswer := json.RawMessage(`{"status":"done"}`)
	response = presentRequest(domain.Request{Status: "completed", Result: noAnswer}, false)
	if response.Answer != nil {
		t.Fatalf("answer should be absent without answerEntry: %#v", response.Answer)
	}
	raw, _ = json.Marshal(response)
	if strings.Contains(string(raw), `"answer"`) {
		t.Fatalf("answer should be omitted: %s", raw)
	}

	response = presentRequest(domain.Request{Status: "admitted", Result: result}, false)
	if response.Answer != nil {
		t.Fatalf("non-completed request must not derive answer: %#v", response.Answer)
	}
}

func TestPresentRequestFailureDerivation(t *testing.T) {
	cases := []struct {
		name   string
		result string
		kind   string
		reason string
	}{
		{"unanswered_reason", `{"status":"unanswered","reason":"nothing_to_answer","detail":{"secret":"hide"}}`, "unanswered", "nothing_to_answer"},
		{"unanswered_default", `{"status":"unanswered"}`, "unanswered", "unspecified"},
		{"unknown_submission", `{"status":"unknown_submission"}`, "unknown_submission", ""},
		{"actor_failed", `{"status":"failed","detail":"internal"}`, "actor_failed", ""},
		{"actor_failed_reason", `{"status":"actor_failed","reason":"actor_lost"}`, "actor_failed", "actor_lost"},
		{"actor_failed_budget", `{"status":"actor_failed","reason":"budget_unsupported"}`, "actor_failed", "budget_unsupported"},
		{"actor_failed_config", `{"status":"actor_failed","reason":"config_revision_unavailable"}`, "actor_failed", "config_revision_unavailable"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			response := presentRequest(domain.Request{Status: "failed", Result: json.RawMessage(test.result)}, false)
			if response.Failure == nil || response.Failure.Kind != test.kind || response.Failure.Reason != test.reason {
				t.Fatalf("unexpected failure: %#v", response.Failure)
			}
			raw, _ := json.Marshal(response)
			if strings.Contains(string(raw), "secret") || strings.Contains(string(raw), `"detail"`) || strings.Contains(string(raw), "internal") {
				t.Fatalf("failure leaked detail: %s", raw)
			}
			if test.reason == "" && strings.Contains(string(raw), `"reason"`) {
				t.Fatalf("reason should be omitted: %s", raw)
			}
		})
	}
	response := presentRequest(domain.Request{Status: "completed"}, false)
	if response.Failure != nil {
		t.Fatalf("completed request must not derive failure: %#v", response.Failure)
	}
}

func TestPresentRequestPromptOnlyInDetail(t *testing.T) {
	request := domain.Request{Prompt: "full prompt value"}
	for _, include := range []bool{false, true} {
		response := presentRequest(request, include)
		raw, _ := json.Marshal(response)
		hasPrompt := strings.Contains(string(raw), `"prompt":`)
		if hasPrompt != include {
			t.Fatalf("includePrompt=%v raw=%s", include, raw)
		}
		if !strings.Contains(string(raw), `"promptPreview":"full prompt value"`) {
			t.Fatalf("missing promptPreview: %s", raw)
		}
	}
}

func TestCursorRoundTripAndInvalid(t *testing.T) {
	createdAt := time.Date(2026, 12, 17, 12, 34, 56, 789123456, time.UTC)
	id := uuid.New()
	encoded, err := encodeCursor(createdAt, id)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(encoded, "=") {
		t.Fatalf("cursor must not be padded: %q", encoded)
	}
	gotTime, gotID, err := decodeCursor(encoded)
	if err != nil || !gotTime.Equal(createdAt) || gotID != id {
		t.Fatalf("cursor round trip = %v %v %v", gotTime, gotID, err)
	}
	for _, invalid := range []string{"", "not!base64", "e30", "eyJjcmVhdGVkQXQiOiJiYWQifQ"} {
		if _, _, err := decodeCursor(invalid); err == nil {
			t.Fatalf("cursor %q should be invalid", invalid)
		}
	}
}
