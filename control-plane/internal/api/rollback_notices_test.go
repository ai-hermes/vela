package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type rollbackNoticeAPIStore struct {
	*stubStore
	notices []domain.RollbackNotice
}

func (s *rollbackNoticeAPIStore) ListRollbackNotices(_ context.Context, tenantID string, requestID uuid.UUID) ([]domain.RollbackNotice, error) {
	if tenantID != s.request.TenantID || requestID != s.request.ID {
		return nil, nil
	}
	return append([]domain.RollbackNotice(nil), s.notices...), nil
}

func (s *rollbackNoticeAPIStore) setNotices(notices ...domain.RollbackNotice) { s.notices = notices }

func getRollbackRequest(t *testing.T, router http.Handler, path string) map[string]json.RawMessage {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("Authorization", "Bearer token")
	res := httptest.NewRecorder()
	router.ServeHTTP(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("GET %s = %d", path, res.Code)
	}
	body := res.Body.Bytes()
	if strings.HasPrefix(res.Header().Get("Content-Type"), "text/event-stream") {
		_, data, ok := strings.Cut(string(body), "\nevent: request\ndata: ")
		if !ok || !strings.HasSuffix(data, "\n\n") {
			t.Fatalf("missing request frame: %q", body)
		}
		body = []byte(strings.TrimSuffix(data, "\n\n"))
	} else {
		var envelope map[string]json.RawMessage
		if err := json.Unmarshal(body, &envelope); err != nil {
			t.Fatal(err)
		}
		body = envelope["request"]
	}
	var request map[string]json.RawMessage
	if err := json.Unmarshal(body, &request); err != nil {
		t.Fatal(err)
	}
	return request
}

func TestRollbackNoticesDetailSSEAndTerminalGET(t *testing.T) {
	receiptID, waitID := uuid.New(), uuid.New()
	createdSubmissionID := int64(88)
	request := newQueuedRequest()
	request.Status = "failed"
	request.Result = json.RawMessage(`{"status":"unknown_submission","reason":"snapshot_rollback"}`)
	notices := []domain.RollbackNotice{
		{ReceiptID: &receiptID, CreatedSubmissionID: &createdSubmissionID, Reason: domain.RollbackReasonSnapshot},
		{WaitID: &waitID, Reason: domain.RollbackReasonSnapshot},
		{Reason: domain.RollbackReasonWorkspace},
	}
	store := &rollbackNoticeAPIStore{stubStore: &stubStore{request: request}}
	store.setNotices(notices...)
	router := API{Store: store}.Router()
	path := "/v1/requests/" + request.ID.String()
	wantNotices := `[{"receiptId":"` + receiptID.String() + `","createdSubmissionId":88,"reason":"snapshot_rollback"},` +
		`{"waitId":"` + waitID.String() + `","reason":"snapshot_rollback"},{"reason":"workspace_rollback"}]`
	for _, url := range []string{path, path + "/events"} {
		got := getRollbackRequest(t, router, url)
		if string(got["rollbackNotices"]) != wantNotices {
			t.Fatalf("%s rollbackNotices = %s", url, got["rollbackNotices"])
		}
		if string(got["failure"]) != `{"kind":"unknown_submission","reason":"snapshot_rollback"}` {
			t.Fatalf("%s failure = %s", url, got["failure"])
		}
	}
	request.RollbackNotices = notices
	if raw, _ := json.Marshal(presentRequest(request, false)); strings.Contains(string(raw), "rollbackNotices") {
		t.Fatalf("list-style presentation leaked rollbackNotices: %s", raw)
	}
}
