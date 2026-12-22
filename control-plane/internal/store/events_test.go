package store

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

func TestPrepareEventWaitRouteDeadlineAndUnsupported(t *testing.T) {
	t.Setenv("CONTROL_WAIT_TTL_EVENT", "720h")
	now := time.Date(2026, 12, 22, 1, 2, 3, 456_000_000, time.UTC)

	webhook, err := prepareEventWait(domain.PendingInput{
		ID: "pi_1", Kind: "event", Arguments: json.RawMessage(`{"source":"webhook","key":"ci:run:1"}`),
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	if !webhook.supported {
		t.Fatal("webhook event marked unsupported")
	}
	var route map[string]any
	if err := json.Unmarshal(webhook.route, &route); err != nil {
		t.Fatal(err)
	}
	if route["source"] != "webhook" || route["key"] != "ci:run:1" {
		t.Fatalf("webhook route = %s", webhook.route)
	}
	if !webhook.deadline.Equal(now.Add(720 * time.Hour)) {
		t.Fatalf("webhook deadline = %v", webhook.deadline)
	}

	// expiresAt earlier than TTL.
	expires := now.Add(30 * time.Minute)
	webhookExpires, err := prepareEventWait(domain.PendingInput{
		ID: "pi_2", Kind: "event", Arguments: json.RawMessage(`{"source":"webhook","key":"k"}`),
		ExpiresAt: json.RawMessage(`1780000000000`),
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	wantExpires := time.UnixMilli(1780000000000).UTC()
	if !webhookExpires.deadline.Equal(wantExpires) || expires.Before(now) {
		t.Fatalf("expiresAt deadline = %v want %v", webhookExpires.deadline, wantExpires)
	}

	// Timer at earlier than TTL.
	atMs := now.Add(5 * time.Minute).UnixMilli()
	timer, err := prepareEventWait(domain.PendingInput{
		ID: "pi_3", Kind: "event", Arguments: json.RawMessage(`{"source":"timer","at":` + jsonInt(atMs) + `}`),
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	if !timer.supported || !timer.deadline.Equal(time.UnixMilli(atMs).UTC()) {
		t.Fatalf("timer plan = %+v deadline=%v", timer, timer.deadline)
	}
	if err := json.Unmarshal(timer.route, &route); err != nil {
		t.Fatal(err)
	}
	if route["source"] != "timer" || int64(route["at"].(float64)) != atMs {
		t.Fatalf("timer route = %s", timer.route)
	}

	// Timer at later than TTL keeps TTL deadline.
	laterMs := now.Add(1000 * time.Hour).UnixMilli()
	timerLater, err := prepareEventWait(domain.PendingInput{
		ID: "pi_4", Kind: "event", Arguments: json.RawMessage(`{"source":"timer","at":` + jsonInt(laterMs) + `}`),
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	if !timerLater.deadline.Equal(now.Add(720 * time.Hour)) {
		t.Fatalf("timer later deadline = %v", timerLater.deadline)
	}

	for _, args := range []string{
		`{"source":"cron","key":"x"}`,
		`{"source":"webhook"}`,
		`{"source":"timer"}`,
		`{"source":"timer","at":9223372036854775807}`,
		`{"source":"timer","at":-9223372036854775808}`,
		`{"source":"timer","at":253402300800000}`,
		`{"source":"timer","at":-62135596800001}`,
		`{"source":"timer","at":1.5}`,
		`{"source":"timer","at":"1700000000000"}`,
		`{"source":"webhook","key":"` + strings.Repeat("a", 201) + `"}`,
		`not-json`,
	} {
		plan, err := prepareEventWait(domain.PendingInput{ID: "pi_bad", Kind: "event", Arguments: json.RawMessage(args)}, now)
		if err != nil {
			t.Fatal(err)
		}
		if plan.supported {
			t.Fatalf("args %q marked supported", args)
		}
		var resolution struct {
			Code string `json:"code"`
		}
		if err := json.Unmarshal(plan.resolution, &resolution); err != nil || resolution.Code != "unsupported" {
			t.Fatalf("args %q resolution = %s err=%v", args, plan.resolution, err)
		}
	}
}

func jsonInt(value int64) string {
	raw, _ := json.Marshal(value)
	return string(raw)
}
