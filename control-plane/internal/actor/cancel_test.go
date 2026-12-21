package actor

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func newCancelClient(t *testing.T, handler http.HandlerFunc) (*Client, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	router, routerTLS := forwardingRouter(t, strings.TrimPrefix(server.URL, "http://"))
	client, err := NewClient(router.Addr().String(), "space/actor",
		"http://actor:8787", "actor-secret-token", 2*time.Second, routerTLS)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client, server
}

func TestClientCancelStatesAndRequestBody(t *testing.T) {
	cases := []struct {
		name     string
		state    string
		status   int
		reason   string
		wantBody string
	}{
		{"aborted", "aborted", http.StatusAccepted, "", `{}`},
		{"already_placed", "already_placed", http.StatusAccepted, "stop now", `{"reason":"stop now"}`},
		{"settled", "settled", http.StatusOK, "already done", `{"reason":"already done"}`},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			var gotPath, gotMethod, gotAuth, gotContentType, gotBody string
			client, _ := newCancelClient(t, func(w http.ResponseWriter, r *http.Request) {
				gotPath, gotMethod = r.URL.Path, r.Method
				gotAuth, gotContentType = r.Header.Get("Authorization"), r.Header.Get("Content-Type")
				raw, _ := io.ReadAll(r.Body)
				gotBody = string(raw)
				w.WriteHeader(test.status)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"submissionId": 41,
					"cancel":       map[string]string{"state": test.state},
				})
			})
			result, err := client.Cancel(context.Background(), 41, test.reason)
			if err != nil {
				t.Fatal(err)
			}
			if result.State != test.state {
				t.Fatalf("state = %q, want %q", result.State, test.state)
			}
			if gotPath != "/submissions/41/cancel" || gotMethod != http.MethodPost {
				t.Fatalf("request = %s %s", gotMethod, gotPath)
			}
			if gotAuth != "Bearer actor-secret-token" {
				t.Fatalf("authorization = %q", gotAuth)
			}
			if gotContentType != "application/json" {
				t.Fatalf("content-type = %q", gotContentType)
			}
			if gotBody != test.wantBody {
				t.Fatalf("body = %q, want %q", gotBody, test.wantBody)
			}
		})
	}
}

func TestClientCancelErrorMapping(t *testing.T) {
	cases := []struct {
		name    string
		status  int
		body    string
		wantErr error
		notErr  error
	}{
		{"not_found", http.StatusNotFound, `{"error":"submission not found"}`, ErrSubmissionNotFound, ErrCancelUnsupported},
		{"unsupported", http.StatusNotImplemented, `{"error":"not supported"}`, ErrCancelUnsupported, ErrSubmissionNotFound},
		{"bad_request", http.StatusBadRequest, `{"error":"reason must be at most 200 characters"}`, ErrCancelInvalid, ErrSubmissionNotFound},
		{"server_error", http.StatusInternalServerError, `{"error":"boom"}`, nil, ErrSubmissionNotFound},
		{"bad_gateway", http.StatusBadGateway, `{}`, nil, ErrCancelUnsupported},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			client, _ := newCancelClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(test.status)
				_, _ = w.Write([]byte(test.body))
			})
			_, err := client.Cancel(context.Background(), 7, "")
			if err == nil {
				t.Fatal("expected error")
			}
			if test.wantErr != nil && !errors.Is(err, test.wantErr) {
				t.Fatalf("error = %v, want %v", err, test.wantErr)
			}
			if test.notErr != nil && errors.Is(err, test.notErr) {
				t.Fatalf("error = %v must not match %v", err, test.notErr)
			}
			if test.wantErr == nil && (errors.Is(err, ErrSubmissionNotFound) || errors.Is(err, ErrCancelUnsupported)) {
				t.Fatalf("unexpected sentinel error: %v", err)
			}
		})
	}
}

func TestClientCancelBadRequestCarriesRuntimeMessage(t *testing.T) {
	client, _ := newCancelClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"reason must be at most 200 characters"}`))
	})
	_, err := client.Cancel(context.Background(), 7, "too long")
	if !errors.Is(err, ErrCancelInvalid) || !strings.Contains(err.Error(), "reason must be at most 200 characters") {
		t.Fatalf("error = %v", err)
	}
}

func TestClientCapabilitiesDocument(t *testing.T) {
	var gotPath, gotMethod, gotAuth string
	client, _ := newCancelClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotMethod, gotAuth = r.URL.Path, r.Method, r.Header.Get("Authorization")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"protocolVersion": "2",
			"harness":         "pi-durable",
			"features":        map[string]any{"cancel": "cooperative"},
		})
	})
	document, err := client.CapabilitiesDocument(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var parsed struct {
		Harness  string `json:"harness"`
		Features struct {
			Cancel string `json:"cancel"`
		} `json:"features"`
	}
	if err := json.Unmarshal(document, &parsed); err != nil {
		t.Fatal(err)
	}
	if gotPath != "/capabilities" || gotMethod != http.MethodGet || gotAuth != "Bearer actor-secret-token" {
		t.Fatalf("request = %s %s auth=%q", gotMethod, gotPath, gotAuth)
	}
	if parsed.Harness != "pi-durable" || parsed.Features.Cancel != "cooperative" {
		t.Fatalf("document = %s", document)
	}
}

func TestClientCapabilitiesDocumentErrors(t *testing.T) {
	for _, body := range []struct {
		status int
		data   string
	}{
		{http.StatusNotFound, `{}`},
		{http.StatusOK, `not-json`},
	} {
		client, _ := newCancelClient(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(body.status)
			_, _ = w.Write([]byte(body.data))
		})
		if _, err := client.CapabilitiesDocument(context.Background()); !errors.Is(err, ErrCapabilitiesUnavailable) {
			t.Fatalf("status=%d data=%q error = %v, want ErrCapabilitiesUnavailable", body.status, body.data, err)
		}
	}
}

func TestClientCancelInvalidResponses(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"invalid_json", `not-json`},
		{"inconsistent_identity", `{"submissionId":99,"cancel":{"state":"aborted"}}`},
		{"missing_submission_id", `{"cancel":{"state":"aborted"}}`},
		{"invalid_state", `{"submissionId":7,"cancel":{"state":"cancelled"}}`},
		{"missing_state", `{"submissionId":7,"cancel":{}}`},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			client, _ := newCancelClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write([]byte(test.body))
			})
			if _, err := client.Cancel(context.Background(), 7, ""); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}
