//go:build integration

package integration

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/api"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/store"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
)

func TestSharedConfigInputWake(t *testing.T) {
	ctx, db, conn := setupNotifyTest(t)
	const version = domain.ConfigImageVolumeVersion
	register := func(name string, optIn bool) domain.Binding {
		t.Helper()
		reg := domain.Registration{Name: name, ClusterID: "substrate", Atespace: "vela-runtime", ActorName: name,
			CredentialRef: "vela", ConfigSwitchOptIn: optIn}
		probed, err := (fakeProber{}).Probe(ctx, reg)
		mustTestErr(t, err)
		registered, err := db.RegisterAgent(ctx, "integration", reg, probed)
		mustTestErr(t, err)
		return registered.Binding
	}
	b := register("input-opt-in", true)
	legacy := register("input-echo", false)
	_, err := conn.Exec(ctx, `INSERT INTO vela.binding_config_gates (binding_id, mode, substrate_version, measured_at)
VALUES ($1, 'verify', $3, clock_timestamp()), ($2, 'verify', $3, clock_timestamp())`, b.ID, legacy.ID, version)
	mustTestErr(t, err)
	activate := func(binding domain.Binding, name string) domain.ConfigRevision {
		t.Helper()
		rev := createPinTestRevision(t, ctx, db, binding.AgentID, name)
		_, err := db.ActivateConfigRevision(ctx, binding.TenantID, binding.AgentID, rev.RevisionID, "test", nil)
		mustTestErr(t, err)
		return rev
	}
	old := activate(b, "input-old")
	request := createAdmittedRequestForAgent(t, ctx, db, conn, b.TenantID, b.AgentID, "old-submission", 51)
	next := activate(b, "input-next")
	mount := func(digest string) {
		t.Helper()
		_, err := conn.Exec(ctx, `UPDATE vela.actor_config_assignments SET mounted_digests = ARRAY[$2::text]
WHERE binding_id = $1`, b.ID, digest)
		mustTestErr(t, err)
	}
	mount(old.Digest)
	runtime := &sharedInputRuntime{}
	resolver := sharedFenceResolver{fixedResolver{runtime}}
	server := httptest.NewServer(api.API{Store: db, Health: db, Resolver: resolver}.Router())
	defer server.Close()
	message := func(r domain.Request, key string) inputResponseBody {
		t.Helper()
		status, raw := doInputHTTP(t, server.URL, r.ID, testAPIToken, map[string]any{
			"idempotencyKey": key, "kind": "message", "payload": map[string]string{"text": key},
		}, nil)
		if status != http.StatusAccepted {
			t.Fatalf("input HTTP %d: %s", status, raw)
		}
		return decodeInputResponse(t, raw)
	}
	queued := message(request, "wake")
	if queued.Accepted || queued.Delivery != "queued" || runtime.wakes.Load() != 0 || len(runtime.calls()) != 0 {
		t.Fatalf("immediate input touched sleeping Actor: %+v, wakes=%d", queued, runtime.wakes.Load())
	}
	deliverer := worker.WaitDeliverer{Store: db, Handlers: worker.NewResolutionHandlers(db, resolver, nil)}
	mustTestErr(t, deliverer.Once(ctx))
	if replay := message(request, "wake"); !replay.Accepted || replay.InputID != queued.InputID ||
		runtime.wakes.Load() != 1 || len(runtime.calls()) != 1 {
		t.Fatalf("worker did not wake and deliver once against old pin: %+v, wakes=%d", replay, runtime.wakes.Load())
	}
	waitID := insertSubmissionWait(t, ctx, conn, request, "pending", "tool_approval", `{}`, time.Now().Add(time.Hour))
	mount(next.Digest)
	status, raw := doInputHTTP(t, server.URL, request.ID, testAPIToken, map[string]any{
		"idempotencyKey": "target", "target": "pending", "kind": "approve", "payload": map[string]any{},
	}, nil)
	if status != http.StatusAccepted || decodeInputResponse(t, raw).Accepted {
		t.Fatalf("missing old digest did not defer targeted input: %d %s", status, raw)
	}
	mustTestErr(t, deliverer.Once(ctx))
	wait, err := db.GetWait(ctx, waitID)
	mustTestErr(t, err)
	if wait.State != "resolved" || wait.DeliveryAttempts != 0 || runtime.wakes.Load() != 1 || len(runtime.calls()) != 1 {
		t.Fatalf("missing digest reached the runtime or consumed an attempt: %+v", wait)
	}
	mount(old.Digest)

	// A worker that is already inside Input must drain even after the switch
	// wins the assignment fence. New input must stay queued.
	entered, release := make(chan struct{}), make(chan struct{})
	runtime.beforeInput = func(ctx context.Context) error {
		close(entered)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	handler := worker.SubmissionInputHandler{Store: db, Resolver: resolver}
	result := make(chan error, 1)
	go func() {
		_, _, err := handler.DeliverInput(ctx, request, 51, actor.InputRequest{Kind: "message"})
		result <- err
	}()
	select {
	case <-entered:
	case err := <-result:
		t.Fatalf("in-flight input did not start: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	key := store.AssignmentKey{BindingID: b.ID, ActorUID: b.ActorUID}
	assignment, err := db.ClaimActorConfigAssignment(ctx, key, "switch", time.Minute)
	mustTestErr(t, err)
	lease, err := db.ClaimSharedConfigSwitch(ctx, b, store.AssignmentLease{
		AssignmentKey: key, Owner: "switch", Epoch: assignment.FenceEpoch,
	}, time.Minute, next.Digest, store.SharedConfigSwitchTarget{
		PreviousAtespace: b.Atespace, PreviousTemplate: "old",
		Mount: store.VerifiedConfigMount{Digests: []string{old.Digest, next.Digest}, TemplateName: "next",
			BaseTemplate: "base", BaseUID: "base-uid", BaseVersion: 1,
			ImageReference: "registry.example/vela/config@sha256:" + strings.Repeat("a", 64)},
	}, false)
	mustTestErr(t, err)
	if _, err := db.CurrentSharedConfigSwitch(ctx, lease, true); !errors.Is(err, domain.ErrAggregateStateChanged) {
		t.Fatalf("switch did not wait for in-flight input: %v", err)
	}
	if response := message(request, "fenced"); response.Accepted || response.Delivery != "queued" {
		t.Fatalf("input crossed fence: %+v", response)
	}
	close(release)
	mustTestErr(t, <-result)
	runtime.beforeInput = nil
	_, err = db.CurrentSharedConfigSwitch(ctx, lease, true)
	mustTestErr(t, err)
	if runtime.wakes.Load() != 2 || len(runtime.calls()) != 2 {
		t.Fatalf("fenced input reached runtime: wakes=%d inputs=%d", runtime.wakes.Load(), len(runtime.calls()))
	}

	legacyRev := activate(legacy, "echo-pin")
	legacyRequest := createAdmittedRequestForAgent(t, ctx, db, conn, legacy.TenantID, legacy.AgentID, "echo-submission", 52)
	assertConfigPin(t, ctx, db, legacyRequest.ID, legacyRev)
	if response := message(legacyRequest, "echo"); !response.Accepted || runtime.wakes.Load() != 3 || len(runtime.calls()) != 3 {
		t.Fatalf("legacy input path changed: %+v, wakes=%d", response, runtime.wakes.Load())
	}
}

type sharedInputRuntime struct {
	inputTestRuntime
	wakes       atomic.Int32
	beforeInput func(context.Context) error
}

func (r *sharedInputRuntime) Ready(context.Context) error {
	r.wakes.Add(1)
	return nil
}

func (r *sharedInputRuntime) ReadyWithoutWake(context.Context) error {
	if r.wakes.Load() == 0 {
		return actor.ErrInputUnavailable
	}
	return nil
}

func (r *sharedInputRuntime) Input(ctx context.Context, submissionID int64, input actor.InputRequest) (actor.InputResult, error) {
	if r.beforeInput != nil {
		if err := r.beforeInput(ctx); err != nil {
			return actor.InputResult{}, err
		}
	}
	return r.inputTestRuntime.Input(ctx, submissionID, input)
}
