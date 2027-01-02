package domain

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

const ConfigWaitLimit = 10 * time.Minute

func UnavailableConfigSettlement(id uuid.UUID) SettleRequestInput {
	return SettleRequestInput{
		ID: id, Status: "failed", OnlyQueued: true, OnlyUnadmitted: true,
		Result:    json.RawMessage(`{"status":"actor_failed","reason":"config_revision_unavailable"}`),
		LastError: "config revision unavailable",
	}
}
