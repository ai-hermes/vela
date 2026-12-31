package domain

import (
	"cmp"
	"encoding/json"
	"fmt"
)

// RunBudgetPendingSnapshot holds the budget limits displayed by a pending wait.
// Zero denotes an absent dimension or minimum.
type RunBudgetPendingSnapshot struct {
	Current RunBudgetLimits
	Ceiling RunBudgetLimits
	Minimum RunBudgetLimits
}

// RunBudgetPermissionDelta is the budget field of a request.input hook's
// permissionDelta. A zero difference is omitted from the wire object.
type RunBudgetPermissionDelta struct {
	Tokens      int64 `json:"tokens,omitempty"`
	CostNanoUSD int64 `json:"costNanoUsd,omitempty"`
}

// ValidateInput checks a new tenant decision against the pending snapshot.
// Call it after receipt replay and before policy evaluation. A valid rejection
// returns the current limits and a nil delta.
func (s RunBudgetPendingSnapshot) ValidateInput(kind string, payload json.RawMessage) (RunBudgetLimits, *RunBudgetPermissionDelta, error) {
	if kind != "approve" && kind != "reject" {
		return RunBudgetLimits{}, nil, ErrInputKindMismatch
	}
	if _, err := CanonicalJSON(payload); err != nil {
		return RunBudgetLimits{}, nil, fmt.Errorf("%w: invalid budget input payload", ErrInvalidRunBudget)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil || fields == nil {
		return RunBudgetLimits{}, nil, fmt.Errorf("%w: budget input payload must be an object", ErrInvalidRunBudget)
	}
	if kind == "reject" {
		if len(fields) != 0 {
			var reason *string
			if len(fields) != 1 || json.Unmarshal(fields["reason"], &reason) != nil || reason == nil {
				return RunBudgetLimits{}, nil, fmt.Errorf("%w: budget rejection accepts only an optional reason string", ErrInvalidRunBudget)
			}
		}
		return s.Current, nil, nil
	}

	arguments, ok := fields["arguments"]
	if !ok || len(fields) != 1 {
		return RunBudgetLimits{}, nil, fmt.Errorf("%w: budget approval requires payload.arguments", ErrInvalidRunBudget)
	}
	requested, err := parseRunBudget(arguments, false)
	if err != nil || requested.RunBudgetLimits == (RunBudgetLimits{}) {
		return RunBudgetLimits{}, nil, fmt.Errorf("%w: budget approval arguments must contain positive safe integer limits", ErrInvalidRunBudget)
	}

	tokens, err := approvedRunBudgetLimit("maxTokens", s.Current.MaxTokens, s.Ceiling.MaxTokens, s.Minimum.MaxTokens, requested.MaxTokens)
	if err != nil {
		return RunBudgetLimits{}, nil, err
	}
	cost, err := approvedRunBudgetLimit("maxCostNanoUsd", s.Current.MaxCostNanoUSD, s.Ceiling.MaxCostNanoUSD, s.Minimum.MaxCostNanoUSD, requested.MaxCostNanoUSD)
	if err != nil {
		return RunBudgetLimits{}, nil, err
	}
	delta := &RunBudgetPermissionDelta{
		Tokens:      tokens - s.Current.MaxTokens,
		CostNanoUSD: cost - s.Current.MaxCostNanoUSD,
	}
	if *delta == (RunBudgetPermissionDelta{}) {
		return RunBudgetLimits{}, nil, fmt.Errorf("%w: budget approval must increase at least one limit", ErrInvalidRunBudget)
	}
	return RunBudgetLimits{MaxTokens: tokens, MaxCostNanoUSD: cost}, delta, nil
}

func approvedRunBudgetLimit(field string, current, ceiling, minimum, requested int64) (int64, error) {
	if current < 0 || ceiling < current || ceiling > maxSafeInteger ||
		minimum < 0 || minimum > ceiling || (current == 0 && ceiling != 0) {
		return 0, fmt.Errorf("%w: invalid pending budget bounds for %s", ErrInvalidRunBudget, field)
	}
	limit := cmp.Or(requested, current)
	switch {
	case current == 0 && limit > 0:
		return 0, fmt.Errorf("%w: budget approval cannot add %s", ErrInvalidRunBudget, field)
	case limit < current:
		return 0, fmt.Errorf("%w: budget approval cannot reduce %s", ErrInvalidRunBudget, field)
	case limit > ceiling:
		return 0, fmt.Errorf("%w: budget approval exceeds the ceiling for %s", ErrInvalidRunBudget, field)
	case limit < minimum:
		return 0, fmt.Errorf("%w: budget approval is below the minimum for %s", ErrInvalidRunBudget, field)
	}
	return limit, nil
}

type ChildRunBudgetAllocation struct {
	Limits RunBudgetLimits
	// UnusedReservation is the portion of the parent's reservation that the
	// child cannot spend. It stays reserved until settlement, which also
	// accounts for any unused balance within the child's limits.
	UnusedReservation RunBudgetLimits
}

// AllocateChildRunBudget intersects the limits for a budget-enabled child
// dispatch. Parent and revision limits use zero for an absent dimension. Q19
// always constrains tokens, so a nonpositive Q19 share rejects the dispatch.
// The rejection code is empty on success.
func AllocateChildRunBudget(parentReservation, childRevision RunBudgetLimits, q19Tokens int64) (ChildRunBudgetAllocation, SubagentCode) {
	if parentReservation == (RunBudgetLimits{}) || q19Tokens <= 0 {
		return ChildRunBudgetAllocation{}, SubagentCodeBudgetExceeded
	}
	for _, limit := range []int64{parentReservation.MaxTokens, parentReservation.MaxCostNanoUSD, childRevision.MaxTokens, childRevision.MaxCostNanoUSD} {
		if limit < 0 || limit > maxSafeInteger {
			return ChildRunBudgetAllocation{}, SubagentCodeBudgetExceeded
		}
	}

	// Q19's internal token share can exceed the safe integer range of the
	// runtime wire budget.
	tokens := min(q19Tokens, int64(maxSafeInteger))
	tokens = min(tokens, cmp.Or(parentReservation.MaxTokens, tokens), cmp.Or(childRevision.MaxTokens, tokens))
	cost := min(
		cmp.Or(parentReservation.MaxCostNanoUSD, childRevision.MaxCostNanoUSD),
		cmp.Or(childRevision.MaxCostNanoUSD, parentReservation.MaxCostNanoUSD),
	)
	return ChildRunBudgetAllocation{
		Limits: RunBudgetLimits{MaxTokens: tokens, MaxCostNanoUSD: cost},
		UnusedReservation: RunBudgetLimits{
			MaxTokens:      max(0, parentReservation.MaxTokens-tokens),
			MaxCostNanoUSD: max(0, parentReservation.MaxCostNanoUSD-cost),
		},
	}, ""
}
