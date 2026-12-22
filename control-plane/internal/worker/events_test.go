package worker

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

type timerTimeoutStore struct{}

func (timerTimeoutStore) ExpireDueWaits(context.Context, int) ([]domain.ExpiredWait, error) {
	requestID := uuid.New()
	pending := "pi_timer"
	return []domain.ExpiredWait{{
		ID: uuid.New(), TenantID: "tenant", AgentID: uuid.New(),
		RequestUUID: &requestID, Kind: "event", PendingID: &pending,
		ResolutionKind: "result", ResolutionSource: "timer",
		Resolution: json.RawMessage(`{"output":{"source":"timer","firedAt":"2026-12-22T01:02:03.456Z"}}`),
	}}, nil
}

func TestWaitTimeoutScannerAuditsTimerFiringWithoutExpiredMetric(t *testing.T) {
	var logs strings.Builder
	scanner := &WaitTimeoutScanner{
		Store: timerTimeoutStore{}, Batch: 1,
		Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	}
	if err := scanner.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	output := logs.String()
	for _, want := range []string{
		`"audit_event":"request.input"`, `"source":"timer"`,
		`"resolution_kind":"result"`, `"fired_at":"2026-12-22T01:02:03.456Z"`,
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("timer audit missing %s: %s", want, output)
		}
	}
	if strings.Contains(output, `"audit_event":"request.wait.expired"`) {
		t.Fatalf("timer firing audited as expired: %s", output)
	}
}
