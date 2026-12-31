package domain

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
)

const (
	pricingInput  = "inputNanoUsdPerMillion"
	pricingOutput = "outputNanoUsdPerMillion"
	pricingCached = "cachedInputNanoUsdPerMillion"
)

var ErrPricingTableTooLarge = errors.New("canonical pricing table exceeds 64 KiB")

// ParsePricingTable validates the original JSON before encoding it as JCS.
func ParsePricingTable(raw []byte) (canonical []byte, digest string, err error) {
	canonical, err = canonicalJSON(jcsParser{data: raw}, validatePricingTable)
	if err != nil {
		return nil, "", fmt.Errorf("invalid pricing table: %w", err)
	}
	if len(canonical) > 64*1024 {
		return nil, "", ErrPricingTableTooLarge
	}
	return canonical, fmt.Sprintf("sha256:%x", sha256.Sum256(canonical)), nil
}

func validatePricingTable(value any) error {
	table, ok := value.(map[string]any)
	if !ok || len(table) != 2 || table["schemaVersion"] != json.Number("1") {
		return errors.New("expected a pricing object with schemaVersion 1 and providers")
	}
	providers, ok := table["providers"].(map[string]any)
	if !ok || len(providers) > 64 {
		return errors.New("providers must be an object with at most 64 entries")
	}
	modelCount := 0
	for provider, value := range providers {
		if len(provider) < 1 || len(provider) > 64 {
			return errors.New("provider ID must be 1–64 UTF-8 bytes")
		}
		models, ok := value.(map[string]any)
		if !ok || len(models) == 0 {
			return fmt.Errorf("provider %q must contain at least one model", provider)
		}
		modelCount += len(models)
		if modelCount > 512 {
			return errors.New("pricing table exceeds 512 models")
		}
		for model, value := range models {
			if len(model) < 1 || len(model) > 256 {
				return errors.New("model ID must be 1–256 UTF-8 bytes")
			}
			if err := validatePrices(value); err != nil {
				return fmt.Errorf("provider %q model %q: %w", provider, model, err)
			}
		}
	}
	return nil
}

func validatePrices(value any) error {
	prices, ok := value.(map[string]any)
	if !ok || prices[pricingInput] == nil || prices[pricingOutput] == nil {
		return errors.New("price object must include input and output prices")
	}
	for field, value := range prices {
		switch field {
		case pricingInput, pricingOutput, pricingCached:
		default:
			return fmt.Errorf("unknown price field %q", field)
		}
		number, _ := value.(json.Number)
		if _, err := strconv.ParseUint(string(number), 10, 53); err != nil {
			return fmt.Errorf("%s must be an integer literal in 0..9007199254740991", field)
		}
	}
	return nil
}
