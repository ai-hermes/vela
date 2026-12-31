package api

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

func TestParseInputRequestValidationAndNormalization(t *testing.T) {
	valid := []struct {
		name       string
		body       string
		wantKind   string
		wantTarget string
		wantHash   string
	}{
		{"approve", `{"idempotencyKey":"k1","target":"pi_1","kind":"approve","payload":{}}`, "approve", "pi_1", ""},
		{"approve_arguments", `{"idempotencyKey":"k2","target":"pi_1","kind":"approve","payload":{"arguments":{"command":"ls"}}}`, "approve", "pi_1", ""},
		{"reject", `{"idempotencyKey":"k3","target":"pi_1","kind":"reject","payload":{"reason":"no"}}`, "reject", "pi_1", ""},
		{"message_no_target", `{"idempotencyKey":"k4","kind":"message","payload":{"text":"hello"}}`, "message", "", ""},
		{"message_target", `{"idempotencyKey":"k5","target":"q1","kind":"message","payload":{"text":"answer","mode":"steer"}}`, "message", "q1", ""},
	}
	for _, test := range valid {
		t.Run(test.name, func(t *testing.T) {
			parsed, err := parseInputRequest(strings.NewReader(test.body))
			if err != nil {
				t.Fatalf("parse error: %+v", err)
			}
			if parsed.Kind != test.wantKind || parsed.Target != test.wantTarget || parsed.RequestHash == "" {
				t.Fatalf("parsed = %+v", parsed)
			}
			if test.wantHash != "" && parsed.RequestHash != test.wantHash {
				t.Fatalf("hash = %s want %s", parsed.RequestHash, test.wantHash)
			}
		})
	}

	// Omitted message mode and explicit followUp are the same request digest.
	omitted, err := parseInputRequest(strings.NewReader(`{"idempotencyKey":"same","kind":"message","payload":{"text":"hi"}}`))
	if err != nil {
		t.Fatal(err)
	}
	explicit, err := parseInputRequest(strings.NewReader(`{"idempotencyKey":"same","kind":"message","payload":{"text":"hi","mode":"followUp"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if omitted.RequestHash != explicit.RequestHash {
		t.Fatalf("omitted mode hash %s != explicit followUp %s", omitted.RequestHash, explicit.RequestHash)
	}
	if !strings.Contains(string(omitted.Payload), `"mode":"followUp"`) {
		t.Fatalf("omitted mode was not normalized: %s", omitted.Payload)
	}

	cases := []struct {
		name       string
		body       string
		wantStatus int
	}{
		{"invalid_json", `{`, http.StatusBadRequest},
		{"null_body", `null`, http.StatusBadRequest},
		{"array_body", `[]`, http.StatusBadRequest},
		{"unknown_field", `{"idempotencyKey":"k","target":"t","kind":"approve","payload":{},"extra":1}`, http.StatusBadRequest},
		{"approve_identity_override", `{"idempotencyKey":"k","target":"t","kind":"approve","tenantId":"other","agentId":"other","payload":{}}`, http.StatusBadRequest},
		{"missing_key", `{"target":"t","kind":"approve","payload":{}}`, http.StatusBadRequest},
		{"blank_key", `{"idempotencyKey":"  ","target":"t","kind":"approve","payload":{}}`, http.StatusBadRequest},
		{"long_key", `{"idempotencyKey":"` + strings.Repeat("a", 201) + `","target":"t","kind":"approve","payload":{}}`, http.StatusBadRequest},
		{"invalid_kind", `{"idempotencyKey":"k","target":"t","kind":"custom","payload":{}}`, http.StatusBadRequest},
		{"result_forbidden", `{"idempotencyKey":"k","target":"t","kind":"result","payload":{"output":1}}`, http.StatusForbidden},
		{"error_forbidden", `{"idempotencyKey":"k","target":"t","kind":"error","payload":{"code":"x","message":"y"}}`, http.StatusForbidden},
		{"target_required", `{"idempotencyKey":"k","kind":"approve","payload":{}}`, http.StatusBadRequest},
		{"empty_target", `{"idempotencyKey":"k","target":"","kind":"approve","payload":{}}`, http.StatusBadRequest},
		{"payload_required", `{"idempotencyKey":"k","target":"t","kind":"approve"}`, http.StatusBadRequest},
		{"payload_not_object", `{"idempotencyKey":"k","target":"t","kind":"approve","payload":[]}`, http.StatusBadRequest},
		{"approve_unknown_payload_field", `{"idempotencyKey":"k","target":"t","kind":"approve","payload":{"arguments":{},"x":1}}`, http.StatusBadRequest},
		{"approve_bad_arguments", `{"idempotencyKey":"k","target":"t","kind":"approve","payload":{"arguments":[]}}`, http.StatusBadRequest},
		{"reject_bad_reason", `{"idempotencyKey":"k","target":"t","kind":"reject","payload":{"reason":1}}`, http.StatusBadRequest},
		{"message_empty_text", `{"idempotencyKey":"k","kind":"message","payload":{"text":""}}`, http.StatusBadRequest},
		{"message_bad_mode", `{"idempotencyKey":"k","kind":"message","payload":{"text":"hi","mode":"later"}}`, http.StatusBadRequest},
		{"message_unknown_field", `{"idempotencyKey":"k","kind":"message","payload":{"text":"hi","x":1}}`, http.StatusBadRequest},
		{"message_identity_override", `{"idempotencyKey":"k","kind":"message","tenantId":"other","agentId":"other","payload":{"text":"hi"}}`, http.StatusBadRequest},
		{"message_payload_identity_override", `{"idempotencyKey":"k","kind":"message","payload":{"text":"hi","tenantId":"other","agentId":"other"}}`, http.StatusBadRequest},
		{"payload_too_large", `{"idempotencyKey":"k","target":"t","kind":"approve","payload":{"arguments":{"command":"` + strings.Repeat("a", 256<<10) + `"}}}`, http.StatusRequestEntityTooLarge},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			_, err := parseInputRequest(strings.NewReader(test.body))
			if err == nil || err.status != test.wantStatus {
				t.Fatalf("error = %+v, want status %d", err, test.wantStatus)
			}
		})
	}
}

func TestInputHandlerForbidsResultAndErrorKinds(t *testing.T) {
	request := admittedCancelRequest()
	server := newCancelServer(t, fakeCancelStore{request: request}, nil, nil)
	for _, kind := range []string{"result", "error"} {
		body := `{"idempotencyKey":"k-` + kind + `","target":"pi","kind":"` + kind + `","payload":{"output":1,"code":"x","message":"y"}}`
		httpRequest, err := http.NewRequest(http.MethodPost, server.URL+"/v1/requests/"+request.ID.String()+"/input", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		httpRequest.Header.Set("Authorization", "Bearer tenant-key")
		res, err := http.DefaultClient.Do(httpRequest)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != http.StatusForbidden {
			t.Fatalf("%s status = %d, want 403", kind, res.StatusCode)
		}
		_ = res.Body.Close()
	}
}

func TestPresentRequestWaitFieldsAreAdditiveAndDetailOnly(t *testing.T) {
	parentID := uuid.New()
	deadline := time.Date(2026, 12, 22, 1, 2, 3, 0, time.UTC)
	rejection := "override not supported"
	request := domain.Request{
		ID: uuid.New(), TenantID: "tenant-1", AgentID: uuid.New(), RequestID: "req-1",
		Status: "admitted", Prompt: "hello", Waiting: true,
		ParentRequestID: &parentID,
		PendingInputs: []domain.PendingInputView{{
			ID: "pi_1", Kind: "tool_approval", Name: "bash",
			Arguments: json.RawMessage(`{"command":"ls"}`), Summary: "approve",
			DeadlineAt: deadline, LastRejection: &rejection,
		}},
	}
	list := presentRequest(request, false)
	if !list.Waiting || list.PendingInputs != nil || list.ParentRequestID == nil || *list.ParentRequestID != parentID {
		t.Fatalf("list presentation = %+v", list)
	}
	detail := presentRequestOptions(request, true, true)
	if !detail.Waiting || len(detail.PendingInputs) != 1 || detail.PendingInputs[0].ID != "pi_1" ||
		!detail.PendingInputs[0].DeadlineAt.Equal(deadline) ||
		detail.PendingInputs[0].LastRejection == nil || *detail.PendingInputs[0].LastRejection != rejection {
		t.Fatalf("detail presentation = %+v", detail)
	}
	raw, err := json.Marshal(detail)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"waiting":true`, `"pendingInputs"`, `"deadlineAt"`, `"lastRejection"`, `"parentRequestId"`} {
		if !strings.Contains(string(raw), want) {
			t.Fatalf("detail JSON missing %s: %s", want, raw)
		}
	}
	listRaw, _ := json.Marshal(list)
	if strings.Contains(string(listRaw), `"pendingInputs"`) {
		t.Fatalf("list JSON leaked pendingInputs: %s", listRaw)
	}
}
