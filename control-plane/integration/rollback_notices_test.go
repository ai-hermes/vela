//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

func TestRollbackNoticesLiveSSEAndTerminalGET(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	requestID := createNotifyRequest(t, ctx, db, "rollback-notice-request")
	server := httptest.NewServer(api.API{
		Store: db, Health: db, EventPollInterval: time.Minute, HeartbeatInterval: time.Hour,
	}.Router())
	defer server.Close()
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	response, lines := openEventsStream(t, streamCtx, server.URL, requestID)
	defer response.Body.Close()
	awaitSSEContains(t, lines, `"status":"queued"`, 3*time.Second)

	receiptID, waitID := uuid.New(), uuid.New()
	createdSubmissionID := int64(77)
	first := []domain.RollbackNotice{
		{ReceiptID: &receiptID, CreatedSubmissionID: &createdSubmissionID, Reason: domain.RollbackReasonSnapshot},
		{WaitID: &waitID, Reason: domain.RollbackReasonSnapshot},
		{Reason: domain.RollbackReasonWorkspace},
	}
	if inserted, err := db.RecordRollbackNotices(ctx, requestID, 4, first); err != nil || inserted != 3 {
		t.Fatalf("record notices inserted=%d err=%v", inserted, err)
	}
	awaitSSEContains(t, lines, `"createdSubmissionId":77`, 2*time.Second)

	updatedAt := func() time.Time {
		var value time.Time
		if err := conn.QueryRow(ctx, `SELECT updated_at FROM vela.agent_requests WHERE id=$1`, requestID).Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	updatedBefore := updatedAt()
	if duplicate, err := db.RecordRollbackNotices(ctx, requestID, 4, first); err != nil || duplicate != 0 {
		t.Fatalf("duplicate notices inserted=%d err=%v", duplicate, err)
	}
	if after := updatedAt(); !after.Equal(updatedBefore) {
		t.Fatalf("duplicate notices advanced updatedAt from %v to %v", updatedBefore, after)
	}
	if inserted, err := db.RecordRollbackNotices(ctx, requestID, 5, []domain.RollbackNotice{{Reason: domain.RollbackReasonWorkspace}}); err != nil || inserted != 1 {
		t.Fatalf("new epoch notice inserted=%d err=%v", inserted, err)
	}
	if notices, err := db.ListRollbackNotices(ctx, "integration", requestID); err != nil || len(notices) != 4 {
		t.Fatalf("list notices = %d, err=%v", len(notices), err)
	}
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests
SET status='completed', result=$2, updated_at=clock_timestamp() WHERE id=$1`,
		requestID, `{"status":"done","answerEntry":{"model":[]}}`); err != nil {
		t.Fatal(err)
	}
	awaitSSEContains(t, lines, `"status":"completed"`, 2*time.Second)
	awaitSSEClosed(t, lines, 2*time.Second)

	lateReceipt := uuid.New()
	if late, err := db.RecordRollbackNotices(ctx, requestID, 6, []domain.RollbackNotice{
		{ReceiptID: &lateReceipt, Reason: domain.RollbackReasonSnapshot},
	}); err != nil || late != 1 {
		t.Fatalf("late terminal notice inserted=%d err=%v", late, err)
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/requests/"+requestID.String(), nil)
	req.Header.Set("Authorization", "Bearer "+testAPIToken)
	rec := httptest.NewRecorder()
	server.Config.Handler.ServeHTTP(rec, req)
	var detail struct {
		Request map[string]json.RawMessage `json:"request"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &detail); err != nil || rec.Code != http.StatusOK {
		t.Fatalf("GET detail status=%d err=%v", rec.Code, err)
	}
	got := string(detail.Request["rollbackNotices"])
	if !strings.Contains(got, lateReceipt.String()) || !strings.Contains(got, `"reason":"snapshot_rollback"`) {
		t.Fatalf("late GET rollbackNotices = %s", got)
	}
}
