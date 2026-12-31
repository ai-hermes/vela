package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRequestCancellationJSON(t *testing.T) {
	deadline := "deadline_exceeded"
	empty := ""
	other := "subagent_budget_exceeded"
	submissionID := int64(77)
	tests := []struct {
		name             string
		status           string
		cancelReason     *string
		submissionID     *int64
		result           string
		wantFailure      string
		wantCancellation bool
	}{
		{
			name: "queued cancellation", status: "failed", cancelReason: &deadline,
			result:      `{"status":"actor_failed","reason":"cancelled"}`,
			wantFailure: `{"kind":"actor_failed","reason":"cancelled"}`, wantCancellation: true,
		},
		{
			name: "admitted cancellation", status: "failed", cancelReason: &deadline, submissionID: &submissionID,
			result:      `{"status":"unanswered","reason":"aborted"}`,
			wantFailure: `{"kind":"unanswered","reason":"aborted"}`, wantCancellation: true,
		},
		{
			name: "manual abort with a legacy row", status: "failed", submissionID: &submissionID,
			result:      `{"status":"unanswered","reason":"aborted"}`,
			wantFailure: `{"kind":"unanswered","reason":"aborted"}`,
		},
		{
			name: "empty intent", status: "failed", cancelReason: &empty,
			result:      `{"status":"actor_failed","reason":"cancelled"}`,
			wantFailure: `{"kind":"actor_failed","reason":"cancelled"}`,
		},
		{
			name: "subagent cancellation", status: "failed", cancelReason: &other,
			result:      `{"status":"actor_failed","reason":"cancelled"}`,
			wantFailure: `{"kind":"actor_failed","reason":"cancelled"}`,
		},
		{
			name: "cancel unconfirmed", status: "failed", cancelReason: &deadline, submissionID: &submissionID,
			result:      `{"status":"actor_failed","reason":"cancel_unconfirmed"}`,
			wantFailure: `{"kind":"actor_failed","reason":"cancel_unconfirmed"}`,
		},
		{
			name: "wait delivery failure", status: "failed", cancelReason: &deadline, submissionID: &submissionID,
			result:      `{"status":"actor_failed","reason":"wait_delivery_failed"}`,
			wantFailure: `{"kind":"actor_failed","reason":"wait_delivery_failed"}`,
		},
		{
			name: "natural completion", status: "completed", cancelReason: &deadline, submissionID: &submissionID,
			result: `{"status":"done"}`,
		},
		{
			name: "cancellation still pending", status: "admitted", cancelReason: &deadline, submissionID: &submissionID,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := newQueuedRequest()
			request.Status, request.CancelReason = tt.status, tt.cancelReason
			request.ActorSubmissionID, request.Result = tt.submissionID, json.RawMessage(tt.result)
			if tt.cancelReason != nil {
				request.CancelRequestedAt = &request.UpdatedAt
			}
			router := API{Store: &stubStore{request: request}}.Router()
			path := "/v1/requests/" + request.ID.String()
			get := func(path string) string {
				t.Helper()
				req := httptest.NewRequest(http.MethodGet, path, nil)
				req.Header.Set("Authorization", "Bearer token")
				response := httptest.NewRecorder()
				router.ServeHTTP(response, req)
				if response.Code != http.StatusOK {
					t.Fatalf("GET %s = %d: %s", path, response.Code, response.Body)
				}
				return response.Body.String()
			}
			check := func(surface string, request map[string]json.RawMessage) {
				t.Helper()
				if status := string(request["status"]); status != `"`+tt.status+`"` {
					t.Errorf("%s status = %s, want %q", surface, status, tt.status)
				}
				if failure := string(request["failure"]); failure != tt.wantFailure {
					t.Errorf("%s failure = %q, want %q", surface, failure, tt.wantFailure)
				}
				got, present := request["cancellation"]
				if tt.wantCancellation {
					if string(got) != `{"reason":"deadline_exceeded"}` {
						t.Errorf("%s cancellation = %q, want deadline_exceeded", surface, got)
					}
				} else if present {
					t.Errorf("%s cancellation = %s, want omitted", surface, got)
				}
			}

			var detail struct {
				Request map[string]json.RawMessage `json:"request"`
			}
			if err := json.Unmarshal([]byte(get(path)), &detail); err != nil {
				t.Fatal(err)
			}
			check("GET", detail.Request)

			if !terminal(request.Status) {
				return
			}
			frame := get(path + "/events")
			_, data, ok := strings.Cut(frame, "\nevent: request\ndata: ")
			if !ok || !strings.HasSuffix(data, "\n\n") {
				t.Fatalf("invalid SSE request frame: %q", frame)
			}
			var event map[string]json.RawMessage
			if err := json.Unmarshal([]byte(data), &event); err != nil {
				t.Fatalf("decode SSE data: %v", err)
			}
			check("SSE", event)
		})
	}
}
