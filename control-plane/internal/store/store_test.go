package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

func TestInvalidConnectionStringDoesNotLeakCredentials(t *testing.T) {
	_, err := Open(context.Background(), "postgresql://user:never-log-this@localhost:invalid/database")
	if err == nil || strings.Contains(err.Error(), "never-log-this") || strings.Contains(err.Error(), "postgresql://") {
		t.Fatal("invalid DSN must fail without including credentials")
	}
}

func TestPublishPricingValidationErrors(t *testing.T) {
	t.Parallel()
	models := make([]string, 256)
	for i := range models {
		models[i] = fmt.Sprintf(`"%0256d":{"inputNanoUsdPerMillion":0,"outputNanoUsdPerMillion":0}`, i)
	}
	for name, raw := range map[string]string{
		"invalid JSON":   `{`,
		"invalid schema": `{"schemaVersion":2,"providers":{}}`,
		"too large":      `{"schemaVersion":1,"providers":{"p":{` + strings.Join(models, ",") + `}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := (&Store{}).PublishPricing(context.Background(), []byte(raw), "p-1", "operator")
			if !errors.Is(err, ErrInvalidPricingTable) || errors.Is(err, domain.ErrPricingTableTooLarge) != (name == "too large") {
				t.Fatalf("unexpected validation error: %v", err)
			}
		})
	}
}
