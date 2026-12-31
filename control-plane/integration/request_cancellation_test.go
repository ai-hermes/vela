//go:build integration

package integration

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/callback"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

func TestDeadlineCancellationTerminalSSEAndSignedCallbackRedrive(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	receiver := newCallbackReceiver(t)
	ring := testPolicyKeyRing(t, 1, 0, 1)
	const secret = "deadline-callback-secret"
	createStoreCallbackEndpoint(t, ctx, db, ring, receiver.server.URL, secret, 2000, []string{callback.EventFailed})
	request := createCallbackTestRequest(t, ctx, db, "deadline-cancellation", "prompt", receiver.server.URL)
	admitCallbackTestRequest(t, ctx, conn, request.ID, 77)
	if _, err := conn.Exec(ctx, `UPDATE vela.agent_requests SET
		cancel_requested_at=clock_timestamp(), cancel_reason='deadline_exceeded' WHERE id=$1`, request.ID); err != nil {
		t.Fatal(err)
	}
	if rows := listCallbackDeliveryRows(t, ctx, conn, request.ID); len(rows) != 0 {
		t.Fatalf("cancellation intent enqueued a callback: %+v", rows)
	}
	router := api.API{Store: db, EventPollInterval: 10 * time.Millisecond}.Router()
	server := httptest.NewServer(router)
	defer server.Close()
	stream, lines := openEventsStream(t, ctx, server.URL, request.ID)
	defer stream.Body.Close()
	awaitSSEContains(t, lines, `"status":"admitted"`, 2*time.Second)

	if err := db.SettleRequest(ctx, domain.SettleRequestInput{
		ID: request.ID, Status: "failed", Result: json.RawMessage(`{"status":"unanswered","reason":"aborted"}`),
	}); err != nil {
		t.Fatal(err)
	}
	var frame map[string]json.RawMessage
	for line := range lines {
		if data, ok := strings.CutPrefix(line, "data: "); ok {
			if err := json.Unmarshal([]byte(data), &frame); err != nil {
				t.Fatal(err)
			}
		}
	}
	const wantCancellation = `{"reason":"deadline_exceeded"}`
	const wantFailure = `{"kind":"unanswered","reason":"aborted"}`
	if string(frame["status"]) != `"failed"` || string(frame["failure"]) != wantFailure ||
		string(frame["cancellation"]) != wantCancellation {
		t.Fatalf("terminal SSE frame = %v", frame)
	}
	detailRequest := httptest.NewRequest(http.MethodGet, "/v1/requests/"+request.ID.String(), nil)
	detailRequest.Header.Set("Authorization", "Bearer "+testAPIToken)
	detailResponse := httptest.NewRecorder()
	router.ServeHTTP(detailResponse, detailRequest)
	var detail struct {
		Request map[string]json.RawMessage `json:"request"`
	}
	if err := json.Unmarshal(detailResponse.Body.Bytes(), &detail); err != nil {
		t.Fatal(err)
	}
	if detailResponse.Code != http.StatusOK || !bytes.Equal(detail.Request["cancellation"], frame["cancellation"]) ||
		!bytes.Equal(detail.Request["failure"], frame["failure"]) {
		t.Fatalf("GET %d = %s, want terminal SSE cancellation and failure", detailResponse.Code, detailResponse.Body)
	}

	rows := listCallbackDeliveryRows(t, ctx, conn, request.ID)
	if len(rows) != 1 || rows[0].Event != callback.EventFailed {
		t.Fatalf("expected one failed callback delivery, got %+v", rows)
	}
	deliverer := newCallbackDeliverer(
		db, ring, receiver, []string{callbackReceiverHost(t, receiver.server.URL)},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	receiver.configure(http.StatusGone, 0)
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.RedriveCallbackDelivery(ctx, request.TenantID, rows[0].ID); err != nil {
		t.Fatal(err)
	}
	receiver.configure(http.StatusNoContent, 0)
	if err := deliverer.Once(ctx); err != nil {
		t.Fatal(err)
	}
	calls := receiver.recorded()
	if len(calls) != 2 {
		t.Fatalf("received %d callback calls, want 2", len(calls))
	}
	for _, call := range calls {
		if call.Header.Get(callback.EventHeader) != callback.EventFailed ||
			call.Header.Get(callback.DeliveryHeader) != rows[0].ID.String() ||
			!callback.VerifySignature([]byte(secret), call.Header.Get(callback.TimestampHeader), call.Body,
				call.Header.Get(callback.SignatureHeader)) {
			t.Fatalf("invalid callback headers or signature: %v", call.Header)
		}
		var payload struct {
			Request map[string]json.RawMessage `json:"request"`
		}
		if err := json.Unmarshal(call.Body, &payload); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(payload.Request["cancellation"], frame["cancellation"]) {
			t.Fatalf("callback = %s, want the same cancellation as GET and SSE", call.Body)
		}
	}
	if !bytes.Equal(calls[0].Body, calls[1].Body) {
		t.Fatalf("redrive body = %s, want %s", calls[1].Body, calls[0].Body)
	}
}
