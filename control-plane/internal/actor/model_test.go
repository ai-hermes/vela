package actor

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

func TestSubmitSendsFixedModelWithoutCapabilityProbe(t *testing.T) {
	model := &domain.ModelRef{Provider: "agentgateway", ID: "gpt-6-astra"}
	cases := []struct {
		name         string
		requestModel *domain.ModelRef
		want         string
	}{
		{name: "fixed model", requestModel: model, want: `{"provider":"agentgateway","id":"gpt-6-astra"}`},
		{name: "nil model", requestModel: nil, want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			capabilityCalls := 0
			var gotModel json.RawMessage
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/capabilities":
					capabilityCalls++
					w.WriteHeader(http.StatusInternalServerError)
				case "/submissions":
					var body map[string]json.RawMessage
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Errorf("decode submission: %v", err)
					}
					gotModel = body["model"]
					w.WriteHeader(http.StatusAccepted)
					_, _ = w.Write([]byte(`{"submissionId":1,"requestId":"r"}`))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			client := &Client{baseURL: server.URL, http: server.Client()}
			_, err := client.Submit(context.Background(), SubmitRequest{RequestID: "r", Model: tc.requestModel})
			if err != nil {
				t.Fatal(err)
			}
			if capabilityCalls != 0 {
				t.Fatalf("Submit probed /capabilities %d times", capabilityCalls)
			}
			if string(gotModel) != tc.want {
				t.Fatalf("submission model = %q, want %q", gotModel, tc.want)
			}
		})
	}
}

func TestSubmitPreservesTypedModelRejections(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want error
	}{
		{name: "model not available", body: `{"error":"model not available"}`, want: ErrModelNotAvailable},
		{name: "invalid model", body: `{"error":"invalid model"}`, want: ErrInvalidModel},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			client := &Client{baseURL: server.URL, http: server.Client()}
			_, err := client.Submit(context.Background(), SubmitRequest{
				RequestID: "r", Model: &domain.ModelRef{Provider: "p", ID: "missing"},
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("Submit 400 = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestCapabilitiesDecodesModelSelection(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want bool
	}{
		{`{"harness":"pi-durable"}`, false},
		{`{"harness":"pi-durable","features":{"modelSelection":false}}`, false},
		{`{"harness":"pi-durable","features":{"modelSelection":true}}`, true},
	} {
		var capabilities Capabilities
		if err := json.Unmarshal([]byte(tc.raw), &capabilities); err != nil {
			t.Fatal(err)
		}
		if capabilities.Features.ModelSelection != tc.want {
			t.Fatalf("modelSelection = %v, want %v for %s", capabilities.Features.ModelSelection, tc.want, tc.raw)
		}
	}
}
