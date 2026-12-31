package actor

// VELA-87 gate probe.
//
// This file pins the *current* verify-gate decision surface on main so the
// P3b2 shared gate work (VELA-79 item 7, VELA-78 dispatcher) starts from a
// measured baseline. It is a probe, not production code: it deliberately
// asserts the behavior main has today, including the gaps the parent card
// needs to close (echo/verify conflation, missing Substrate version input,
// and evidence that only exists behind a live /capabilities RPC).
//
// Run: go test ./internal/actor/ -run GateProbe -v

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

// TestGateProbeConfigRevisionDecisionTable pins the exact predicate semantics
// of CapabilitiesFeatures.supportsConfigRevision on main.
func TestGateProbeConfigRevisionDecisionTable(t *testing.T) {
	for _, tc := range []struct {
		name     string
		features string
		want     bool
	}{
		{"verify passes", `{"configRevision":"verify"}`, true},
		{"echo passes", `{"configRevision":"echo"}`, true},
		{"false fails closed", `{"configRevision":false}`, false},
		{"missing fails closed", `{}`, false},
		{"null fails closed", `{"configRevision":null}`, false},
		{"unknown string fails closed", `{"configRevision":"future"}`, false},
		{"boolean true fails closed", `{"configRevision":true}`, false},
		{"number fails closed", `{"configRevision":1}`, false},
		{"array fails closed", `{"configRevision":["verify"]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var features CapabilitiesFeatures
			if err := json.Unmarshal([]byte(tc.features), &features); err != nil {
				t.Fatal(err)
			}
			if got := features.supportsConfigRevision(); got != tc.want {
				t.Fatalf("supportsConfigRevision(%s) = %t, want %t", tc.features, got, tc.want)
			}
		})
	}
}

// TestGateProbeEchoAndVerifyShareOneGate pins the R5-3 gap: §3.6 requires the
// gate to distinguish measured "verify" (enables materialization and the
// config-switch fence) from "echo" (audit/echo only). The predicate on main
// returns true for both, so a verify-only gate cannot be expressed on it.
func TestGateProbeEchoAndVerifyShareOneGate(t *testing.T) {
	for _, mode := range []string{`"echo"`, `"verify"`} {
		var features CapabilitiesFeatures
		if err := json.Unmarshal([]byte(`{"configRevision":`+mode+`}`), &features); err != nil {
			t.Fatal(err)
		}
		if !features.supportsConfigRevision() {
			t.Fatalf("configRevision %s must pass the current gate", mode)
		}
	}
	// Both modes are indistinguishable at the gate level: a runtime that
	// declares echo and one that declares verify produce the same decision.
	var echo, verify CapabilitiesFeatures
	_ = json.Unmarshal([]byte(`{"configRevision":"echo"}`), &echo)
	_ = json.Unmarshal([]byte(`{"configRevision":"verify"}`), &verify)
	if echo.supportsConfigRevision() != verify.supportsConfigRevision() {
		t.Fatal("gate must not distinguish echo from verify on main (pinned probe)")
	}
}

// TestGateProbeSubstrateVersionThresholdUnimplemented pins that §3.4's
// Substrate version threshold (R7-7: only v1.2.0-imgvol.1 or a confirmed
// upstream release opens the capability; v1.1.0 and unknown versions close
// it) has no code on main: the predicate takes no version signal at all, so
// a runtime that would be version-blocked still passes when it declares
// verify.
func TestGateProbeSubstrateVersionThresholdUnimplemented(t *testing.T) {
	var features CapabilitiesFeatures
	if err := json.Unmarshal([]byte(`{"configRevision":"verify"}`), &features); err != nil {
		t.Fatal(err)
	}
	// There is no version field on the wire or in the gate predicate; the
	// decision is purely the configRevision string.
	if !features.supportsConfigRevision() {
		t.Fatal("verify must pass the gate; R7-7 version gating is not implemented on main (pinned probe)")
	}
	// Sanity: no Substrate version appears anywhere in the capabilities
	// feature document the control plane negotiates on.
	if strings.Contains(string(mustMarshal(t, features)), "version") {
		t.Fatal("capabilities features unexpectedly carry a version field")
	}
}

// TestGateProbeEvidenceRequiresLiveCapabilitiesRPC pins that the gate
// evidence is only obtainable from a live /capabilities RPC. A pinned client
// whose health endpoint answers but whose /capabilities endpoint fails gets
// no gate decision on the no-wake path, and no /readyz is issued.
func TestGateProbeEvidenceRequiresLiveCapabilitiesRPC(t *testing.T) {
	var readyzCalls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			_, _ = w.Write([]byte(`{"state":"ready","harnessId":"test:space/runtime",
				"identity":{"atespace":"space","name":"runtime","uid":"uid-1"}}`))
		case "/capabilities":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/readyz":
			readyzCalls++
			t.Error("no-wake gate probe must not call /readyz")
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	client := &Client{baseURL: server.URL, http: server.Client()}
	client.expected = &domain.Binding{Atespace: "space", ActorName: "runtime", ActorUID: "uid-1", HarnessID: "test:space/runtime"}
	client.expectedHarness = "pi-durable"

	if err := client.ReadyWithoutWake(context.Background()); err == nil {
		t.Fatal("gate decision must fail when /capabilities is unavailable")
	}
	if readyzCalls != 0 {
		t.Fatalf("no-wake probe issued /readyz %d times", readyzCalls)
	}
	if client.configRevisionSupported {
		t.Fatal("gate evidence must not be set without a successful /capabilities read")
	}
}

// TestGateProbeSuspendedActorCannotBeGated pins the sleeping-Actor case: a
// suspended Actor answers no HTTP at all, so no wake RPC and no gate RPC can
// be issued, and main has no persisted fallback evidence for the binding.
func TestGateProbeSuspendedActorCannotBeGated(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	baseURL := server.URL
	server.Close() // simulate a suspended (frozen) Actor: nothing answers
	client := &Client{baseURL: baseURL, http: server.Client()}
	client.expected = &domain.Binding{Atespace: "space", ActorName: "runtime", ActorUID: "uid-1", HarnessID: "test:space/runtime"}
	client.expectedHarness = "pi-durable"

	if err := client.ReadyWithoutWake(context.Background()); err == nil {
		t.Fatal("a suspended Actor must not be gateable without a wake RPC (pinned probe)")
	}
	if client.configRevisionSupported {
		t.Fatal("gate evidence must not exist for a suspended Actor on main")
	}
}

// TestGateProbeEvidenceIsPerClientInstanceNotPersisted pins that the gate
// evidence lives only in each client instance and is re-measured after Close:
// nothing is persisted on the binding, so a replacement binding or a new
// connection re-reads /capabilities from scratch.
func TestGateProbeEvidenceIsPerClientInstanceNotPersisted(t *testing.T) {
	var capabilitiesCalls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			_, _ = w.Write([]byte(`{"state":"ready","harnessId":"test:space/runtime",
				"identity":{"atespace":"space","name":"runtime","uid":"uid-1"}}`))
		case "/capabilities":
			capabilitiesCalls++
			_, _ = w.Write([]byte(`{"harness":"pi-durable","features":{"configRevision":"verify"}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	newPinned := func() *Client {
		c := &Client{baseURL: server.URL, http: server.Client()}
		c.expected = &domain.Binding{Atespace: "space", ActorName: "runtime", ActorUID: "uid-1", HarnessID: "test:space/runtime"}
		c.expectedHarness = "pi-durable"
		return c
	}

	first := newPinned()
	if err := first.ReadyWithoutWake(context.Background()); err != nil {
		t.Fatal(err)
	}
	second := newPinned()
	if err := second.ReadyWithoutWake(context.Background()); err != nil {
		t.Fatal(err)
	}
	first.Close() // resets the in-memory verification flag
	if err := first.ReadyWithoutWake(context.Background()); err != nil {
		t.Fatal(err)
	}
	if capabilitiesCalls != 3 {
		t.Fatalf("/capabilities reads = %d, want 3 (one per client instance plus one after Close); evidence is not persisted", capabilitiesCalls)
	}
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
