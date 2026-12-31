package actor

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

func TestSubmitConfigRevisionCapability(t *testing.T) {
	const wireConfig = `{"revisionId":"rev","digest":"opaque-nonempty-digest"}`
	for _, tc := range []struct {
		name, features, want string
		pin                  bool
	}{
		{"missing", `{}`, "", true},
		{"disabled", `{"configRevision":false}`, "", true},
		{"unknown", `{"configRevision":"future"}`, "", true},
		{"invalid type", `{"configRevision":true}`, "", true},
		{"echo", `{"configRevision":"echo"}`, wireConfig, true},
		{"verify", `{"configRevision":"verify"}`, wireConfig, true},
		{"no pin", `{"configRevision":"echo"}`, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/capabilities" {
					_, _ = w.Write([]byte(`{"harness":"pi-durable","features":` + tc.features + `}`))
					return
				}
				var body map[string]json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil || string(body["config"]) != tc.want {
					t.Errorf("config = %q, want %q, err=%v", body["config"], tc.want, err)
				}
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write([]byte(`{"submissionId":1,"requestId":"r"}`))
			}))
			defer server.Close()
			client := &Client{baseURL: server.URL, http: server.Client()}
			input := SubmitRequest{RequestID: "r"}
			if tc.pin {
				input.Config = &domain.ConfigReference{RevisionID: "rev", Digest: "opaque-nonempty-digest"}
			}
			if _, err := client.Submit(context.Background(), input); err != nil {
				t.Fatal(err)
			}
		})
	}
}
