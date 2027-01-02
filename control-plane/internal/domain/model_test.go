package domain

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestParseModelRefValidAndInvalid(t *testing.T) {
	valid := []struct {
		raw  string
		want ModelRef
	}{
		{`{"provider":"agentgateway","id":"gpt-6-astra"}`, ModelRef{Provider: "agentgateway", ID: "gpt-6-astra"}},
		{`{"id":" spaced ","provider":" padded "}`, ModelRef{Provider: " padded ", ID: " spaced "}},
		{`{"provider":"` + strings.Repeat("a", 128) + `","id":"m"}`, ModelRef{Provider: strings.Repeat("a", 128), ID: "m"}},
	}
	for _, tc := range valid {
		got, err := ParseModelRef([]byte(tc.raw))
		if err != nil || got != tc.want {
			t.Errorf("ParseModelRef(%s) = %+v, %v; want %+v", tc.raw, got, err, tc.want)
		}
	}
	invalid := []string{
		`null`, `[]`, `"x"`, `{}`,
		`{"provider":"p"}`,
		`{"id":"m"}`,
		`{"provider":"","id":"m"}`,
		`{"provider":"   ","id":"m"}`,
		`{"provider":"p","id":""}`,
		`{"provider":"p","id":"\t"}`,
		`{"provider":1,"id":"m"}`,
		`{"provider":"p","id":"m","extra":true}`,
		`{"provider":"p","provider":"q","id":"m"}`,
		`{"provider":"` + strings.Repeat("a", 129) + `","id":"m"}`,
		`{"provider":"p","id":"m"} trailing`,
		`{"provider":"\ud800","id":"m"}`,
	}
	for _, raw := range invalid {
		if _, err := ParseModelRef([]byte(raw)); err == nil {
			t.Errorf("ParseModelRef(%s) succeeded, want error", raw)
		}
	}
	if _, err := ParseModelRef([]byte{'{', '"', 'p', 0xff, '"', ':', '"', 'x', '"', '}'}); err == nil {
		t.Error("ParseModelRef accepted invalid UTF-8")
	}
}

func TestParseModelParamsValidation(t *testing.T) {
	valid := `{"allowedModels":[{"provider":"p","id":"a"},{"provider":"p","id":"b"}],"defaultModel":{"provider":"p","id":"b"},"caller":"kept"}`
	params, err := ParseModelParams(json.RawMessage(valid))
	if err != nil {
		t.Fatalf("ParseModelParams(valid): %v", err)
	}
	if !params.Enabled() || len(params.AllowedModels) != 2 || params.DefaultModel == nil ||
		*params.DefaultModel != (ModelRef{Provider: "p", ID: "b"}) || !params.Contains(ModelRef{Provider: "p", ID: "a"}) {
		t.Fatalf("unexpected params: %+v", params)
	}
	if params, err := ParseModelParams(nil); err != nil || params.Enabled() {
		t.Fatalf("absent modelParams = %+v, %v; want feature off", params, err)
	}
	if params, err := ParseModelParams(json.RawMessage(`{"caller":"kept"}`)); err != nil || params.Enabled() {
		t.Fatalf("custom modelParams = %+v, %v; want feature off", params, err)
	}
	if params, err := ParseModelParams(json.RawMessage(`{"allowedModels":[{"provider":"p","id":"a"}]}`)); err != nil || !params.Enabled() || params.DefaultModel != nil {
		t.Fatalf("allowed without default = %+v, %v", params, err)
	}

	many := make([]string, 0, MaxAllowedModels+1)
	for index := 0; index <= MaxAllowedModels; index++ {
		many = append(many, `{"provider":"p","id":"m`+string(rune('a'+index))+`"}`)
	}
	invalid := []string{
		`null`,
		`[]`,
		`{"allowedModels":null}`,
		`{"allowedModels":[]}`,
		`{"allowedModels":"x"}`,
		`{"allowedModels":[{"provider":"p","id":"a"},{"provider":"p","id":"a"}]}`,
		`{"allowedModels":[{"provider":"p","id":"a","extra":1}]}`,
		`{"allowedModels":[{"provider":"","id":"a"}]}`,
		`{"allowedModels":[` + strings.Join(many, ",") + `]}`,
		`{"defaultModel":{"provider":"p","id":"a"}}`,
		`{"allowedModels":[{"provider":"p","id":"a"}],"defaultModel":{"provider":"p","id":"b"}}`,
		`{"allowedModels":[{"provider":"p","id":"a"}],"defaultModel":null}`,
	}
	for _, raw := range invalid {
		params, err := ParseModelParams(json.RawMessage(raw))
		var modelErr *InvalidModelParamsError
		if err == nil || !errors.As(err, &modelErr) || !errors.Is(err, ErrInvalidConfig) ||
			!strings.HasPrefix(err.Error(), "invalid modelParams: ") || params.Enabled() {
			t.Errorf("ParseModelParams(%s) = %+v, %v; want InvalidModelParamsError", raw, params, err)
		}
	}
}

func TestNormalizeAgentConfigValidatesModelParams(t *testing.T) {
	agentID := uuid.New()
	valid := NormalizeAgentConfig
	if _, err := valid(json.RawMessage(`{"prompt":"hi","modelParams":{"allowedModels":[{"provider":"p","id":"m"}],"defaultModel":{"provider":"p","id":"m"},"ratio":1.5}}`), agentID); err != nil {
		t.Fatalf("valid modelParams rejected: %v", err)
	}
	_, err := valid(json.RawMessage(`{"modelParams":{"allowedModels":[],"defaultModel":{"provider":"p","id":"m"}}}`), agentID)
	var modelErr *InvalidModelParamsError
	if !errors.As(err, &modelErr) || modelErr.Error() != "invalid modelParams: allowedModels must contain 1 to 32 entries" {
		t.Fatalf("invalid modelParams error = %v", err)
	}
}
