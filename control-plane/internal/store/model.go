package store

import (
	"bytes"
	"encoding/json"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
)

func firstRequestModel(models []*domain.ModelRef) *domain.ModelRef {
	if len(models) == 0 {
		return nil
	}
	return models[0]
}

func encodeRequestModel(model *domain.ModelRef) []byte {
	if model == nil {
		return nil
	}
	raw, err := json.Marshal(model)
	if err != nil {
		return nil
	}
	return raw
}

func decodeRequestModel(raw []byte) *domain.ModelRef {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	var model domain.ModelRef
	if err := json.Unmarshal(raw, &model); err != nil {
		return nil
	}
	return &model
}

func sameRequestModel(raw []byte, model *domain.ModelRef) bool {
	return domain.ModelRefEqual(decodeRequestModel(raw), model)
}
