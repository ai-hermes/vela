package actor

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestClientInputAcceptedRequestAndResponse(t *testing.T) {
	var gotPath, gotMethod, gotAuth, gotContentType, gotBody string
	client, _ := newCancelClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotMethod = r.URL.Path, r.Method
		gotAuth, gotContentType = r.Header.Get("Authorization"), r.Header.Get("Content-Type")
		raw, _ := io.ReadAll(r.Body)
		gotBody = string(raw)
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"submissionId": 41, "inputId": "in-1", "accepted": true,
		})
	})
	result, err := client.Input(context.Background(), 41, InputRequest{
		IdempotencyKey: "cpw:wait-1", Target: "pi_1", Kind: "approve",
		Payload: json.RawMessage(`{"arguments":{"command":"ls"}}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.SubmissionID != 41 || result.InputID != "in-1" || !result.Accepted {
		t.Fatalf("result = %+v", result)
	}
	if gotPath != "/submissions/41/input" || gotMethod != http.MethodPost {
		t.Fatalf("request = %s %s", gotMethod, gotPath)
	}
	if gotAuth != "Bearer actor-secret-token" {
		t.Fatalf("authorization = %q", gotAuth)
	}
	if gotContentType != "application/json" {
		t.Fatalf("content-type = %q", gotContentType)
	}
	var sent map[string]any
	if err := json.Unmarshal([]byte(gotBody), &sent); err != nil {
		t.Fatal(err)
	}
	if sent["idempotencyKey"] != "cpw:wait-1" || sent["target"] != "pi_1" || sent["kind"] != "approve" {
		t.Fatalf("request body = %#v", sent)
	}
	payload, _ := sent["payload"].(map[string]any)
	if payload == nil || payload["arguments"] == nil {
		t.Fatalf("request payload = %#v", sent["payload"])
	}
}

func TestClientInputDoesNotCarrySubmissionIdentity(t *testing.T) {
	for _, input := range []InputRequest{
		{Kind: "approve", IdempotencyKey: "wait", Target: "pi_1", Payload: json.RawMessage(`{}`)},
		{Kind: "message", IdempotencyKey: "message", Payload: json.RawMessage(`{"text":"hello"}`)},
	} {
		t.Run(input.Kind, func(t *testing.T) {
			client, _ := newCancelClient(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/submissions":
					w.WriteHeader(http.StatusAccepted)
					_, _ = io.WriteString(w, `{"submissionId":41,"requestId":"request"}`)
				case "/submissions/41/input":
					var body map[string]json.RawMessage
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Errorf("decode input: %v", err)
					}
					for _, key := range []string{"tenantId", "agentId"} {
						if _, ok := body[key]; ok {
							t.Errorf("input carried %s: %s", key, body[key])
						}
					}
					if string(body["payload"]) != string(input.Payload) {
						t.Errorf("input payload = %s, want %s", body["payload"], input.Payload)
					}
					w.WriteHeader(http.StatusAccepted)
					_, _ = io.WriteString(w, `{"submissionId":41,"inputId":"in-1","accepted":true}`)
				default:
					t.Errorf("unexpected path: %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			})
			ctx := context.Background()
			submission, err := client.Submit(ctx, SubmitRequest{
				RequestID: "request", Prompt: "start", AggregateID: "default",
				TenantID: "tenant", AgentID: uuid.New(),
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := client.Input(ctx, submission.SubmissionID, input); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestClientInputErrorMapping(t *testing.T) {
	cases := []struct {
		name    string
		status  int
		body    string
		wantErr error
		wantMsg string
	}{
		{"bad_request", http.StatusBadRequest, `{"error":"unknown field"}`, ErrInputInvalid, "unknown field"},
		{"not_found", http.StatusNotFound, `{"error":"submission not found"}`, ErrSubmissionNotFound, ""},
		{"conflict", http.StatusConflict, `{"error":"idempotency key conflict"}`, ErrInputConflict, "idempotency key conflict"},
		{"too_large", http.StatusRequestEntityTooLarge, `{"error":"payload too large"}`, ErrInputTooLarge, "payload too large"},
		{"unsupported", http.StatusNotImplemented, `{"error":"not supported"}`, ErrInputUnsupported, ""},
		{"unavailable", http.StatusServiceUnavailable, `{"error":"runtime is not ready"}`, ErrInputUnavailable, "runtime is not ready"},
		{"server_error", http.StatusInternalServerError, `{"error":"boom"}`, ErrInputUnavailable, ""},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			client, _ := newCancelClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(test.status)
				_, _ = w.Write([]byte(test.body))
			})
			_, err := client.Input(context.Background(), 7, InputRequest{
				IdempotencyKey: "k", Target: "p", Kind: "approve", Payload: json.RawMessage(`{}`),
			})
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("error = %v, want %v", err, test.wantErr)
			}
			if test.wantMsg != "" && !strings.Contains(err.Error(), test.wantMsg) {
				t.Fatalf("error = %v, missing %q", err, test.wantMsg)
			}
		})
	}
}

func TestClientInputNetworkErrorIsRetryableUnavailable(t *testing.T) {
	client, _ := newCancelClient(t, func(w http.ResponseWriter, r *http.Request) {
		panic(http.ErrAbortHandler)
	})
	_, err := client.Input(context.Background(), 7, InputRequest{
		IdempotencyKey: "k", Target: "p", Kind: "approve", Payload: json.RawMessage(`{}`),
	})
	if !errors.Is(err, ErrInputUnavailable) {
		t.Fatalf("network error = %v, want ErrInputUnavailable", err)
	}
}

func TestClientInputRejectsInvalidAcceptanceAndBoundsBody(t *testing.T) {
	cases := []struct {
		name string
		body string
		lim  int64
		err  error
	}{
		{"not_accepted", `{"submissionId":7,"inputId":"i","accepted":false}`, 0, nil},
		{"wrong_submission", `{"submissionId":8,"inputId":"i","accepted":true}`, 0, nil},
		{"missing_input_id", `{"submissionId":7,"accepted":true}`, 0, nil},
		{"malformed", `not-json`, 0, nil},
		{"oversize", `{"submissionId":7,"inputId":"` + strings.Repeat("x", 1024) + `","accepted":true}`, 128, ErrResponseTooLarge},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			client, _ := newCancelClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write([]byte(test.body))
			})
			if test.lim > 0 {
				client.maxResponseBytes = test.lim
			}
			_, err := client.Input(context.Background(), 7, InputRequest{
				IdempotencyKey: "k", Target: "p", Kind: "approve", Payload: json.RawMessage(`{}`),
			})
			if err == nil {
				t.Fatal("expected error")
			}
			if test.err != nil && !errors.Is(err, test.err) {
				t.Fatalf("error = %v, want %v", err, test.err)
			}
		})
	}
}

func TestClientInputValidatesRequestShapeBeforeHTTP(t *testing.T) {
	called := false
	client, _ := newCancelClient(t, func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusAccepted)
	})
	ctx := context.Background()
	if _, err := client.Input(ctx, 7, InputRequest{Kind: "approve"}); !errors.Is(err, ErrInputInvalid) {
		t.Fatalf("missing key error = %v", err)
	}
	if _, err := client.Input(ctx, 7, InputRequest{IdempotencyKey: strings.Repeat("k", 201), Kind: "approve"}); !errors.Is(err, ErrInputInvalid) {
		t.Fatalf("long key error = %v", err)
	}
	if _, err := client.Input(ctx, 0, InputRequest{IdempotencyKey: "k", Kind: "approve"}); !errors.Is(err, ErrInputInvalid) {
		t.Fatalf("invalid submission error = %v", err)
	}
	if _, err := client.Input(ctx, 7, InputRequest{IdempotencyKey: "k", Kind: "approve", Payload: json.RawMessage(strings.Repeat("x", maxInputPayloadBytes+1))}); !errors.Is(err, ErrInputTooLarge) {
		t.Fatalf("oversize payload error = %v", err)
	}
	if called {
		t.Fatal("invalid request reached the Actor")
	}
}

func TestClientInput404BodyClassification(t *testing.T) {
	cases := []struct {
		name    string
		body    string
		wantErr error
	}{
		{"submission_not_found", `{"error":"submission not found"}`, ErrSubmissionNotFound},
		{"unknown_submission", `{"error":"Unknown submission"}`, ErrSubmissionNotFound},
		{"pending_input_not_found", `{"error":"pending input not found"}`, ErrInputTargetNotFound},
		{"unknown_target", `{"error":"unknown target"}`, ErrInputTargetNotFound},
		{"unknown_404_shape", `{"error":"something else"}`, ErrInputUnavailable},
		{"empty_404", ``, ErrInputUnavailable},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			client, _ := newCancelClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(test.body))
			})
			_, err := client.Input(context.Background(), 7, InputRequest{
				IdempotencyKey: "k", Target: "p", Kind: "approve", Payload: json.RawMessage(`{}`),
			})
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("error = %v, want %v", err, test.wantErr)
			}
			if test.wantErr == ErrInputUnavailable &&
				(errors.Is(err, ErrSubmissionNotFound) || errors.Is(err, ErrInputTargetNotFound)) {
				t.Fatalf("unknown 404 mapped to permanent sentinel: %v", err)
			}
		})
	}
}
