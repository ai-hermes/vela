package domain

import (
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
)

const maxSafeInteger = 1<<53 - 1

var ErrInvalidRunBudget = errors.New("invalid runBudget")

type RunBudgetLimits struct {
	MaxTokens      int64 `json:"maxTokens,omitempty"`
	MaxCostNanoUSD int64 `json:"maxCostNanoUsd,omitempty"`
}

type RunBudget struct {
	RunBudgetLimits
	MinOutputTokens int64  `json:"minOutputTokens"`
	OnExhausted     string `json:"onExhausted"`
}

type RunBudgetOverride struct {
	limits RunBudgetLimits
	digest string
}

func (o RunBudgetOverride) Digest() string {
	// SHA-256 of the JCS representation of an empty override.
	return cmp.Or(o.digest, "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a")
}

func (o RunBudgetOverride) Empty() bool {
	return o.limits == (RunBudgetLimits{})
}

func (o RunBudgetOverride) MatchesDigest(digest string) bool {
	return o.Digest() == digest || (digest == "" && o.Empty())
}

func (o RunBudgetOverride) Apply(ceiling RunBudgetLimits) (RunBudgetLimits, error) {
	if o.limits.MaxTokens > ceiling.MaxTokens || o.limits.MaxCostNanoUSD > ceiling.MaxCostNanoUSD {
		return RunBudgetLimits{}, fmt.Errorf("%w: override exceeds the revision limits", ErrInvalidRunBudget)
	}
	return RunBudgetLimits{
		MaxTokens:      cmp.Or(o.limits.MaxTokens, ceiling.MaxTokens),
		MaxCostNanoUSD: cmp.Or(o.limits.MaxCostNanoUSD, ceiling.MaxCostNanoUSD),
	}, nil
}

func ParseRunBudgetOverride(raw json.RawMessage) (RunBudgetOverride, error) {
	if len(raw) == 0 {
		return RunBudgetOverride{}, nil
	}
	canonical, err := CanonicalJSON(raw)
	if err != nil {
		return RunBudgetOverride{}, fmt.Errorf("%w: %v", ErrInvalidRunBudget, err)
	}
	budget, err := parseRunBudget(raw, false)
	if err != nil {
		return RunBudgetOverride{}, err
	}
	return RunBudgetOverride{
		limits: budget.RunBudgetLimits,
		digest: fmt.Sprintf("sha256:%x", sha256.Sum256(canonical)),
	}, nil
}

func ParseRevisionRunBudget(raw json.RawMessage) (RunBudget, error) {
	if len(raw) == 0 {
		return RunBudget{}, nil
	}
	budget, err := parseRunBudget(raw, true)
	if err == nil && budget.RunBudgetLimits == (RunBudgetLimits{}) {
		return RunBudget{}, fmt.Errorf("%w: a limit is required", ErrInvalidRunBudget)
	}
	return budget, err
}

func parseRunBudget(raw json.RawMessage, revision bool) (RunBudget, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return RunBudget{}, fmt.Errorf("%w: expected an object", ErrInvalidRunBudget)
	}
	budget := RunBudget{MinOutputTokens: 1, OnExhausted: "fail"}
	for key, value := range fields {
		var limit *int64
		switch {
		case key == "maxTokens":
			limit = &budget.MaxTokens
		case key == "maxCostNanoUsd":
			limit = &budget.MaxCostNanoUSD
		case revision && key == "minOutputTokens":
			limit = &budget.MinOutputTokens
		case revision && key == "onExhausted":
			budget.OnExhausted = ""
			if err := json.Unmarshal(value, &budget.OnExhausted); err != nil ||
				(budget.OnExhausted != "fail" && budget.OnExhausted != "pending") {
				return RunBudget{}, fmt.Errorf("%w: onExhausted must be fail or pending", ErrInvalidRunBudget)
			}
			continue
		default:
			return RunBudget{}, fmt.Errorf("%w: unknown field %q", ErrInvalidRunBudget, key)
		}
		var number float64
		if err := json.Unmarshal(value, &number); err != nil || number <= 0 || number > maxSafeInteger || number != math.Trunc(number) {
			return RunBudget{}, fmt.Errorf("%w: %s must be a positive safe integer", ErrInvalidRunBudget, key)
		}
		if exact, ok := new(big.Rat).SetString(string(value)); !ok || !exact.IsInt() {
			return RunBudget{}, fmt.Errorf("%w: %s must be a positive safe integer", ErrInvalidRunBudget, key)
		}
		*limit = int64(number)
	}
	return budget, nil
}
