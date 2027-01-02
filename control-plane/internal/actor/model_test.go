package actor

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

func TestSubmitModelSelectionCapability(t *testing.T) {
	model := &domain.ModelRef{Provider: "agentgateway", ID: "gpt-6-astra"}
	cases := []struct {
		name     string
		features string
		want     string
		wantErr  bool
	}{
		{name: "declared", features: `{"modelSelection":true}`, want: `{"provider":"agentgateway","id":"gpt-6-astra"}`},
		{name: "absent", features: `{}`, want: ""},
		{name: "false", features: `{"modelSelection":false}`, want: ""},
		{name: "invalid type", features: `{"modelSelection":"yes"}`, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var gotModel json.RawMessage
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/capabilities":
					_, _ = w.Write([]byte(`{"harness":"pi-durable","features":` + tc.features + `}`))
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
			_, err := client.Submit(context.Background(), SubmitRequest{RequestID: "r", Model: model})
			if tc.wantErr {
				if err == nil {
					t.Fatal("Submit succeeded with malformed capabilities")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if string(gotModel) != tc.want {
				t.Fatalf("submission model = %q, want %q", gotModel, tc.want)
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
