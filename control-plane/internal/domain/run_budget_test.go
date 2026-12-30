package domain

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
)

func TestRevisionRunBudgetValidation(t *testing.T) {
	t.Parallel()
	for name, budget := range map[string]string{
		"null": `null`, "array": `[]`, "empty": `{}`,
		"unsafe integer": `{"maxTokens":9007199254740992}`, "negative": `{"maxCostNanoUsd":-1}`,
		"null limit": `{"maxTokens":null,"maxCostNanoUsd":1}`, "fraction": `{"maxTokens":0.5}`,
		"rounded fraction": `{"maxTokens":1.00000000000000001}`,
		"zero minimum":     `{"maxTokens":1,"minOutputTokens":0}`, "invalid mode": `{"maxTokens":1,"onExhausted":"stop"}`,
		"unknown key": `{"maxTokens":1,"maxCostUsd":1}`, "duplicate key": `{"maxTokens":1,"maxTokens":2}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := NormalizeAgentConfig(json.RawMessage(`{"runBudget":`+budget+`}`), uuid.Nil)
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("NormalizeAgentConfig error = %v, want ErrInvalidConfig", err)
			}
		})
	}
}

func TestRunBudgetOverrideCanonicalDigest(t *testing.T) {
	t.Parallel()
	parse := func(raw string) RunBudgetOverride {
		t.Helper()
		override, err := ParseRunBudgetOverride(json.RawMessage(raw))
		if err != nil {
			t.Fatal(err)
		}
		return override
	}
	first := parse(`{"maxTokens":60.0,"maxCostNanoUsd":2e3}`)
	replay := parse(`{ "maxCostNanoUsd": 2000, "maxTokens": 60 }`)
	if first.Digest() != replay.Digest() || first.Digest() == parse(`{"maxTokens":60}`).Digest() {
		t.Fatal("override digest must use only the canonical explicit values")
	}
	if parse("").Digest() != parse("{}").Digest() {
		t.Fatal("omitted and empty overrides must share a digest")
	}
	for name, raw := range map[string]string{
		"null": `null`, "unknown field": `{"onExhausted":"fail"}`, "string": `{"maxTokens":"1"}`,
		"duplicate": `{"maxTokens":1,"maxTokens":2}`, "unsafe integer": `{"maxCostNanoUsd":9007199254740992}`,
		"rounded fraction": `{"maxTokens":1.00000000000000001}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseRunBudgetOverride(json.RawMessage(raw)); !errors.Is(err, ErrInvalidRunBudget) {
				t.Fatalf("ParseRunBudgetOverride error = %v, want ErrInvalidRunBudget", err)
			}
		})
	}
}
