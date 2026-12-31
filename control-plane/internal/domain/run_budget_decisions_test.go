package domain

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestRunBudgetOverrideApply(t *testing.T) {
	t.Parallel()
	baseline := RunBudgetLimits{MaxTokens: 100, MaxCostNanoUSD: 200}
	for _, tc := range []struct {
		name     string
		baseline RunBudgetLimits
		override string
		want     RunBudgetLimits
		invalid  bool
	}{
		{name: "omitted inherits both", baseline: baseline, want: baseline},
		{name: "empty inherits both", baseline: baseline, override: `{}`, want: baseline},
		{name: "lower tokens", baseline: baseline, override: `{"maxTokens":60}`, want: RunBudgetLimits{MaxTokens: 60, MaxCostNanoUSD: 200}},
		{name: "lower cost", baseline: baseline, override: `{"maxCostNanoUsd":150}`, want: RunBudgetLimits{MaxTokens: 100, MaxCostNanoUSD: 150}},
		{name: "lower both", baseline: baseline, override: `{"maxTokens":60,"maxCostNanoUsd":150}`, want: RunBudgetLimits{MaxTokens: 60, MaxCostNanoUSD: 150}},
		{name: "equal is allowed", baseline: baseline, override: `{"maxTokens":100,"maxCostNanoUsd":200}`, want: baseline},
		{name: "raise tokens", baseline: baseline, override: `{"maxTokens":101}`, invalid: true},
		{name: "raise cost", baseline: baseline, override: `{"maxCostNanoUsd":201}`, invalid: true},
		{name: "add tokens", baseline: RunBudgetLimits{MaxCostNanoUSD: 200}, override: `{"maxTokens":60}`, invalid: true},
		{name: "add cost", baseline: RunBudgetLimits{MaxTokens: 100}, override: `{"maxCostNanoUsd":150}`, invalid: true},
		{name: "no budget and omitted override"},
		{name: "no budget and empty override", override: `{}`},
		{name: "no budget and explicit tokens", override: `{"maxTokens":1}`, invalid: true},
		{name: "no budget and explicit cost", override: `{"maxCostNanoUsd":1}`, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			override := mustParseRunBudgetOverride(t, tc.override)
			got, err := override.Apply(tc.baseline)
			if tc.invalid {
				if !errors.Is(err, ErrInvalidRunBudget) || got != (RunBudgetLimits{}) {
					t.Fatalf("Apply = %+v, %v, want invalid run budget and no limits", got, err)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("Apply = %+v, %v, want %+v", got, err, tc.want)
			}
		})
	}
}

func TestRunBudgetOverrideReplay(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, original, replay string
		legacy                 bool
		match                  bool
	}{
		{name: "omitted to empty", replay: `{}`, match: true},
		{name: "empty to omitted", original: `{}`, match: true},
		{name: "legacy without digest", legacy: true, replay: `{}`, match: true},
		{name: "legacy with new override", legacy: true, replay: `{"maxTokens":100}`},
		{name: "canonical explicit values", original: `{"maxTokens":6e1,"maxCostNanoUsd":150}`, replay: `{"maxCostNanoUsd":150.0, "maxTokens":60}`, match: true},
		{name: "changed explicit limit", original: `{"maxTokens":60}`, replay: `{"maxTokens":61}`},
		{name: "omitted explicit limit", original: `{"maxTokens":60}`, replay: `{}`},
		{name: "added explicit default", original: `{"maxTokens":60}`, replay: `{"maxTokens":60,"maxCostNanoUsd":200}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var storedDigest string
			if !tc.legacy {
				storedDigest = mustParseRunBudgetOverride(t, tc.original).Digest()
			}
			replay := mustParseRunBudgetOverride(t, tc.replay)
			if got := replay.MatchesDigest(storedDigest); got != tc.match {
				t.Fatalf("MatchesDigest = %v, want %v", got, tc.match)
			}
		})
	}

	first := mustParseRunBudgetOverride(t, `{"maxTokens":60}`)
	replay := mustParseRunBudgetOverride(t, `{"maxTokens":60.0}`)
	pinned, err := first.Apply(RunBudgetLimits{MaxTokens: 100, MaxCostNanoUSD: 200})
	if err != nil || pinned != (RunBudgetLimits{MaxTokens: 60, MaxCostNanoUSD: 200}) {
		t.Fatalf("first admission = %+v, %v", pinned, err)
	}
	for _, tc := range []struct {
		name    string
		active  RunBudgetLimits
		wantNew RunBudgetLimits
		invalid bool
	}{
		{name: "changed default", active: RunBudgetLimits{MaxTokens: 100, MaxCostNanoUSD: 300}, wantNew: RunBudgetLimits{MaxTokens: 60, MaxCostNanoUSD: 300}},
		{name: "removed default", active: RunBudgetLimits{MaxTokens: 100}, wantNew: RunBudgetLimits{MaxTokens: 60}},
		{name: "override no longer admissible", active: RunBudgetLimits{MaxTokens: 50, MaxCostNanoUSD: 300}, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := replay.Apply(tc.active); got != tc.wantNew || (err != nil) != tc.invalid {
				t.Fatalf("fresh admission = %+v, %v, want %+v, invalid=%v", got, err, tc.wantNew, tc.invalid)
			}
			if !replay.MatchesDigest(first.Digest()) {
				t.Fatal("replay must match the pinned override digest after an active revision switch")
			}
		})
	}
}

func mustParseRunBudgetOverride(t *testing.T, raw string) RunBudgetOverride {
	t.Helper()
	override, err := ParseRunBudgetOverride(json.RawMessage(raw))
	if err != nil {
		t.Fatal(err)
	}
	return override
}

func TestRunBudgetPendingInput(t *testing.T) {
	t.Parallel()
	current := RunBudgetLimits{MaxTokens: 100, MaxCostNanoUSD: 200}
	snapshot := RunBudgetPendingSnapshot{
		Current: current,
		Ceiling: RunBudgetLimits{MaxTokens: 200, MaxCostNanoUSD: 300},
		Minimum: RunBudgetLimits{MaxTokens: 100, MaxCostNanoUSD: 200},
	}
	for _, tc := range []struct {
		name, kind, payload string
		want                RunBudgetLimits
		deltaJSON           string
	}{
		{"tokens only", "approve", `{"arguments":{"maxTokens":150}}`, RunBudgetLimits{MaxTokens: 150, MaxCostNanoUSD: 200}, `{"tokens":50}`},
		{"cost only with equal tokens", "approve", `{"arguments":{"maxTokens":100,"maxCostNanoUsd":250}}`, RunBudgetLimits{MaxTokens: 100, MaxCostNanoUSD: 250}, `{"costNanoUsd":50}`},
		{"both at ceilings", "approve", `{"arguments":{"maxTokens":200,"maxCostNanoUsd":300}}`, snapshot.Ceiling, `{"tokens":100,"costNanoUsd":100}`},
		{"reject without reason", "reject", `{}`, current, `null`},
		{"reject with reason", "reject", `{"reason":"declined"}`, current, `null`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limits, delta, err := snapshot.ValidateInput(tc.kind, json.RawMessage(tc.payload))
			if err != nil || limits != tc.want {
				t.Fatalf("ValidateInput = %+v, %v, want %+v", limits, err, tc.want)
			}
			raw, err := json.Marshal(delta)
			if err != nil || string(raw) != tc.deltaJSON {
				t.Fatalf("hook budget = %s, %v, want %s", raw, err, tc.deltaJSON)
			}
		})
	}
}

func TestRunBudgetPendingInputBoundaries(t *testing.T) {
	t.Parallel()
	tokensOnly := RunBudgetPendingSnapshot{
		Current: RunBudgetLimits{MaxTokens: 100},
		Ceiling: RunBudgetLimits{MaxTokens: 200},
		Minimum: RunBudgetLimits{MaxTokens: 150},
	}
	costOnly := RunBudgetPendingSnapshot{
		Current: RunBudgetLimits{MaxCostNanoUSD: 100},
		Ceiling: RunBudgetLimits{MaxCostNanoUSD: maxSafeInteger},
		Minimum: RunBudgetLimits{MaxCostNanoUSD: maxSafeInteger},
	}
	for _, tc := range []struct {
		name, payload string
		snapshot      RunBudgetPendingSnapshot
		want          RunBudgetLimits
		wantDelta     RunBudgetPermissionDelta
	}{
		{"token minimum", `{"arguments":{"maxTokens":150}}`, tokensOnly, RunBudgetLimits{MaxTokens: 150}, RunBudgetPermissionDelta{Tokens: 50}},
		{"maximum safe cost", `{"arguments":{"maxCostNanoUsd":9007199254740991}}`, costOnly, costOnly.Ceiling, RunBudgetPermissionDelta{CostNanoUSD: maxSafeInteger - 100}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limits, delta, err := tc.snapshot.ValidateInput("approve", json.RawMessage(tc.payload))
			if err != nil || limits != tc.want || delta == nil || *delta != tc.wantDelta {
				t.Fatalf("ValidateInput = %+v, %+v, %v, want %+v, %+v", limits, delta, err, tc.want, tc.wantDelta)
			}
		})
	}
}

func TestRunBudgetPendingInputInvalid(t *testing.T) {
	t.Parallel()
	snapshot := RunBudgetPendingSnapshot{
		Current: RunBudgetLimits{MaxTokens: 100, MaxCostNanoUSD: 200},
		Ceiling: RunBudgetLimits{MaxTokens: 200, MaxCostNanoUSD: 300},
		Minimum: RunBudgetLimits{MaxTokens: 100, MaxCostNanoUSD: 200},
	}
	tokenMinimum := snapshot
	tokenMinimum.Minimum.MaxTokens = 150
	costMinimum := snapshot
	costMinimum.Minimum.MaxCostNanoUSD = 250
	tokenOnly := RunBudgetPendingSnapshot{Current: RunBudgetLimits{MaxTokens: 100}, Ceiling: RunBudgetLimits{MaxTokens: 200}}
	costOnly := RunBudgetPendingSnapshot{Current: RunBudgetLimits{MaxCostNanoUSD: 200}, Ceiling: RunBudgetLimits{MaxCostNanoUSD: 300}}
	badBounds := snapshot
	badBounds.Ceiling.MaxCostNanoUSD = 199
	for _, tc := range []struct {
		name, kind, payload string
		snapshot            RunBudgetPendingSnapshot
		wantError           string
	}{
		{"empty body", "approve", "", snapshot, "invalid budget input payload"},
		{"null payload", "approve", `null`, snapshot, "must be an object"},
		{"empty payload", "approve", `{}`, snapshot, "requires payload.arguments"},
		{"empty arguments", "approve", `{"arguments":{}}`, snapshot, "positive safe integer limits"},
		{"null arguments", "approve", `{"arguments":null}`, snapshot, "positive safe integer limits"},
		{"array arguments", "approve", `{"arguments":[]}`, snapshot, "positive safe integer limits"},
		{"unknown payload field", "approve", `{"arguments":{"maxTokens":150},"other":true}`, snapshot, "requires payload.arguments"},
		{"unknown argument", "approve", `{"arguments":{"maxTokens":150,"onExhausted":"fail"}}`, snapshot, "positive safe integer limits"},
		{"duplicate argument", "approve", `{"arguments":{"maxTokens":150,"maxTokens":160}}`, snapshot, "invalid budget input payload"},
		{"zero limit", "approve", `{"arguments":{"maxTokens":0}}`, snapshot, "positive safe integer limits"},
		{"negative limit", "approve", `{"arguments":{"maxTokens":-1}}`, snapshot, "positive safe integer limits"},
		{"fractional limit", "approve", `{"arguments":{"maxTokens":150.0000000000000001}}`, snapshot, "positive safe integer limits"},
		{"unsafe limit", "approve", `{"arguments":{"maxTokens":9007199254740992}}`, snapshot, "positive safe integer limits"},
		{"string limit", "approve", `{"arguments":{"maxTokens":"150"}}`, snapshot, "positive safe integer limits"},
		{"null limit", "approve", `{"arguments":{"maxTokens":null}}`, snapshot, "positive safe integer limits"},
		{"over token ceiling", "approve", `{"arguments":{"maxTokens":201}}`, snapshot, "ceiling for maxTokens"},
		{"over cost ceiling with valid token increase", "approve", `{"arguments":{"maxTokens":150,"maxCostNanoUsd":301}}`, snapshot, "ceiling for maxCostNanoUsd"},
		{"reduce tokens", "approve", `{"arguments":{"maxTokens":99}}`, snapshot, "cannot reduce maxTokens"},
		{"reduce cost with valid token increase", "approve", `{"arguments":{"maxTokens":150,"maxCostNanoUsd":199}}`, snapshot, "cannot reduce maxCostNanoUsd"},
		{"no increase", "approve", `{"arguments":{"maxTokens":100,"maxCostNanoUsd":200}}`, snapshot, "must increase"},
		{"add tokens", "approve", `{"arguments":{"maxTokens":150}}`, costOnly, "cannot add maxTokens"},
		{"add cost with valid token increase", "approve", `{"arguments":{"maxTokens":150,"maxCostNanoUsd":250}}`, tokenOnly, "cannot add maxCostNanoUsd"},
		{"explicit below minimum", "approve", `{"arguments":{"maxTokens":149}}`, tokenMinimum, "minimum for maxTokens"},
		{"omitted below minimum", "approve", `{"arguments":{"maxTokens":150}}`, costMinimum, "minimum for maxCostNanoUsd"},
		{"invalid snapshot", "approve", `{"arguments":{"maxTokens":150}}`, badBounds, "invalid pending budget bounds"},
		{"reject with arguments", "reject", `{"arguments":{"maxTokens":150}}`, snapshot, "optional reason string"},
		{"reject with numeric reason", "reject", `{"reason":1}`, snapshot, "optional reason string"},
		{"reject with null reason", "reject", `{"reason":null}`, snapshot, "optional reason string"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limits, delta, err := tc.snapshot.ValidateInput(tc.kind, json.RawMessage(tc.payload))
			if !errors.Is(err, ErrInvalidRunBudget) || !strings.Contains(err.Error(), tc.wantError) ||
				limits != (RunBudgetLimits{}) || delta != nil {
				t.Fatalf("ValidateInput = %+v, %+v, %v, want no limits or delta and error containing %q", limits, delta, err, tc.wantError)
			}
		})
	}
	if _, _, err := snapshot.ValidateInput("message", json.RawMessage(`{"text":"hello"}`)); !errors.Is(err, ErrInputKindMismatch) {
		t.Fatalf("ValidateInput error = %v, want ErrInputKindMismatch", err)
	}
}

func TestAllocateChildRunBudget(t *testing.T) {
	t.Parallel()
	parent := RunBudgetLimits{MaxTokens: 100, MaxCostNanoUSD: 200}
	child := RunBudgetLimits{MaxTokens: 80, MaxCostNanoUSD: 150}
	for _, tc := range []struct {
		name          string
		parent, child RunBudgetLimits
		q19Tokens     int64
		limits        RunBudgetLimits
		unused        RunBudgetLimits
		code          SubagentCode
	}{
		{
			name: "revision is tightest", parent: parent, child: child, q19Tokens: 90,
			limits: child, unused: RunBudgetLimits{MaxTokens: 20, MaxCostNanoUSD: 50},
		},
		{
			name: "Q19 caps tokens and revision caps cost", parent: parent, child: child, q19Tokens: 70,
			limits: RunBudgetLimits{MaxTokens: 70, MaxCostNanoUSD: 150},
			unused: RunBudgetLimits{MaxTokens: 30, MaxCostNanoUSD: 50},
		},
		{
			name: "parent is tightest", parent: parent, child: RunBudgetLimits{MaxTokens: 120, MaxCostNanoUSD: 300},
			q19Tokens: 130, limits: parent,
		},
		{
			name: "unbudgeted child inherits", parent: parent, q19Tokens: 100, limits: parent,
		},
		{
			name: "tokens only", parent: RunBudgetLimits{MaxTokens: 100}, q19Tokens: 1,
			limits: RunBudgetLimits{MaxTokens: 1}, unused: RunBudgetLimits{MaxTokens: 99},
		},
		{
			name: "cost-only parent and no child token limit", parent: RunBudgetLimits{MaxCostNanoUSD: 200}, q19Tokens: 50,
			limits: RunBudgetLimits{MaxTokens: 50, MaxCostNanoUSD: 200},
		},
		{
			name: "child adds its own cost cap", parent: RunBudgetLimits{MaxTokens: 100},
			child: RunBudgetLimits{MaxCostNanoUSD: 150}, q19Tokens: 100, limits: RunBudgetLimits{MaxTokens: 100, MaxCostNanoUSD: 150},
		},
		{
			name: "large Q19 share is bounded for the wire", parent: RunBudgetLimits{MaxCostNanoUSD: 200},
			q19Tokens: maxSafeInteger + 1, limits: RunBudgetLimits{MaxTokens: maxSafeInteger, MaxCostNanoUSD: 200},
		},
		{name: "zero Q19 share", parent: parent, child: child, code: SubagentCodeBudgetExceeded},
		{name: "negative Q19 share", parent: parent, q19Tokens: -1, code: SubagentCodeBudgetExceeded},
		{name: "missing reservation", child: child, q19Tokens: 50, code: SubagentCodeBudgetExceeded},
		{
			name: "negative reservation", parent: RunBudgetLimits{MaxTokens: 100, MaxCostNanoUSD: -1},
			child: child, q19Tokens: 50, code: SubagentCodeBudgetExceeded,
		},
		{
			name: "unsafe revision limit", parent: parent, child: RunBudgetLimits{MaxTokens: maxSafeInteger + 1},
			q19Tokens: 50, code: SubagentCodeBudgetExceeded,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allocation, code := AllocateChildRunBudget(tc.parent, tc.child, tc.q19Tokens)
			want := ChildRunBudgetAllocation{Limits: tc.limits, UnusedReservation: tc.unused}
			if allocation != want || code != tc.code {
				t.Fatalf("AllocateChildRunBudget = %+v, %q, want %+v, %q", allocation, code, want, tc.code)
			}
		})
	}
}
