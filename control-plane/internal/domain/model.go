package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"
)

const (
	MaxModelRefBytes = 128
	MaxAllowedModels = 32
)

// ModelRef identifies one provider model for a submission. Both fields are
// matched exactly; whitespace is not normalized.
type ModelRef struct {
	Provider string `json:"provider"`
	ID       string `json:"id"`
}

// ModelParams is the validated subset of config.modelParams that controls
// per-request model selection.
type ModelParams struct {
	AllowedModels []ModelRef
	DefaultModel  *ModelRef
}

// ErrInvalidModelParams marks a config revision whose modelParams field cannot
// be accepted at creation time. The API surfaces the message verbatim.
var ErrInvalidModelParams = errors.New("invalid modelParams")

type InvalidModelParamsError struct {
	Reason string
}

func (e *InvalidModelParamsError) Error() string { return "invalid modelParams: " + e.Reason }

// Unwrap lets callers treat an invalid modelParams as invalid agent config too.
func (e *InvalidModelParamsError) Unwrap() error { return ErrInvalidConfig }

// ModelRefEqual compares two optional references by exact provider and id.
func ModelRefEqual(left, right *ModelRef) bool {
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	return *left == *right
}

func validateModelRef(ref ModelRef) (ModelRef, error) {
	if strings.TrimSpace(ref.Provider) == "" {
		return ModelRef{}, errors.New("provider must be a non-empty string")
	}
	if strings.TrimSpace(ref.ID) == "" {
		return ModelRef{}, errors.New("id must be a non-empty string")
	}
	if !utf8.ValidString(ref.Provider) || !utf8.ValidString(ref.ID) {
		return ModelRef{}, errors.New("provider and id must be valid UTF-8")
	}
	if len(ref.Provider) > MaxModelRefBytes || len(ref.ID) > MaxModelRefBytes {
		return ModelRef{}, fmt.Errorf("provider and id must be at most %d bytes", MaxModelRefBytes)
	}
	return ref, nil
}

// ParseModelRef strictly decodes one ModelRef JSON object: exactly the keys
// "provider" and "id", both non-empty strings after trim, each at most 128
// UTF-8 bytes. Any other shape is rejected.
func ParseModelRef(raw []byte) (ModelRef, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' || !utf8.Valid(trimmed) {
		return ModelRef{}, errors.New("model must be an object with provider and id")
	}
	if _, err := CanonicalJSON(trimmed); err != nil {
		return ModelRef{}, errors.New("model contains invalid JSON")
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	if _, err := decoder.Token(); err != nil {
		return ModelRef{}, errors.New("model must be an object with provider and id")
	}
	values := make(map[string]string, 2)
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return ModelRef{}, errors.New("model must be an object with provider and id")
		}
		key, ok := token.(string)
		if !ok || (key != "provider" && key != "id") {
			return ModelRef{}, errors.New("model contains an unknown field")
		}
		if _, duplicate := values[key]; duplicate {
			return ModelRef{}, fmt.Errorf("duplicate field %q", key)
		}
		var rawValue json.RawMessage
		if err := decoder.Decode(&rawValue); err != nil {
			return ModelRef{}, errors.New("model fields must be strings")
		}
		var value string
		if err := json.Unmarshal(rawValue, &value); err != nil {
			return ModelRef{}, fmt.Errorf("%s must be a string", key)
		}
		values[key] = value
	}
	if _, err := decoder.Token(); err != nil {
		return ModelRef{}, errors.New("model must be an object with provider and id")
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return ModelRef{}, errors.New("model must be a single JSON object")
	}
	if _, ok := values["provider"]; !ok {
		return ModelRef{}, errors.New("provider is required")
	}
	if _, ok := values["id"]; !ok {
		return ModelRef{}, errors.New("id is required")
	}
	return validateModelRef(ModelRef{Provider: values["provider"], ID: values["id"]})
}

// ParseModelParams validates config.modelParams selection fields. Caller-defined
// properties other than allowedModels/defaultModel remain allowed.
func ParseModelParams(raw json.RawMessage) (ModelParams, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return ModelParams{}, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return ModelParams{}, &InvalidModelParamsError{Reason: "modelParams must be a JSON object"}
	}
	var params ModelParams
	allowed, allowedPresent := fields["allowedModels"]
	if allowedPresent {
		trimmed := bytes.TrimSpace(allowed)
		if len(trimmed) == 0 || trimmed[0] != '[' {
			return ModelParams{}, &InvalidModelParamsError{Reason: "allowedModels must be an array"}
		}
		var items []json.RawMessage
		if err := json.Unmarshal(trimmed, &items); err != nil {
			return ModelParams{}, &InvalidModelParamsError{Reason: "allowedModels must be an array"}
		}
		if len(items) < 1 || len(items) > MaxAllowedModels {
			return ModelParams{}, &InvalidModelParamsError{Reason: fmt.Sprintf("allowedModels must contain 1 to %d entries", MaxAllowedModels)}
		}
		params.AllowedModels = make([]ModelRef, 0, len(items))
		seen := make(map[ModelRef]struct{}, len(items))
		for index, item := range items {
			ref, err := ParseModelRef(item)
			if err != nil {
				return ModelParams{}, &InvalidModelParamsError{Reason: fmt.Sprintf("allowedModels[%d]: %v", index, err)}
			}
			if _, duplicate := seen[ref]; duplicate {
				return ModelParams{}, &InvalidModelParamsError{Reason: fmt.Sprintf("allowedModels[%d] is a duplicate", index)}
			}
			seen[ref] = struct{}{}
			params.AllowedModels = append(params.AllowedModels, ref)
		}
	}
	if rawDefault, present := fields["defaultModel"]; present {
		ref, err := ParseModelRef(rawDefault)
		if err != nil {
			return ModelParams{}, &InvalidModelParamsError{Reason: "defaultModel: " + err.Error()}
		}
		if !allowedPresent {
			return ModelParams{}, &InvalidModelParamsError{Reason: "defaultModel requires allowedModels"}
		}
		if !params.Contains(ref) {
			return ModelParams{}, &InvalidModelParamsError{Reason: "defaultModel must be included in allowedModels"}
		}
		params.DefaultModel = &ref
	}
	return params, nil
}

func (p ModelParams) Enabled() bool { return len(p.AllowedModels) > 0 }

func (p ModelParams) Contains(ref ModelRef) bool {
	for _, candidate := range p.AllowedModels {
		if candidate == ref {
			return true
		}
	}
	return false
}

// DecodeModelParams returns the selection parameters for a stored revision.
// Legacy revisions may contain values that would fail creation-time
// validation; those are treated as feature-off instead of failing reads.
func DecodeModelParams(raw json.RawMessage) ModelParams {
	params, err := ParseModelParams(raw)
	if err != nil {
		return ModelParams{}
	}
	return params
}

// ModelParamsFromConfig reads modelParams from a stored canonical revision config.
func ModelParamsFromConfig(raw json.RawMessage) ModelParams {
	if len(bytes.TrimSpace(raw)) == 0 {
		return ModelParams{}
	}
	var config map[string]json.RawMessage
	if err := json.Unmarshal(raw, &config); err != nil {
		return ModelParams{}
	}
	return DecodeModelParams(config["modelParams"])
}
