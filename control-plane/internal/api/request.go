package api

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

const promptPreviewRunes = 200

type requestResponse struct {
	ID                uuid.UUID        `json:"id"`
	TenantID          string           `json:"tenantId"`
	AgentID           uuid.UUID        `json:"agentId"`
	HarnessID         string           `json:"harnessId"`
	RequestID         string           `json:"requestId"`
	AggregateID       string           `json:"aggregateId"`
	PromptHash        string           `json:"promptHash"`
	PromptPreview     string           `json:"promptPreview"`
	PromptTruncated   bool             `json:"promptTruncated"`
	Prompt            *string          `json:"prompt,omitempty"`
	Status            string           `json:"status"`
	ActorSubmissionID *int64           `json:"actorSubmissionId,omitempty"`
	Answer            *answerResponse  `json:"answer,omitempty"`
	Failure           *failureResponse `json:"failure,omitempty"`
	Result            json.RawMessage  `json:"result,omitempty"`
	LastError         *string          `json:"lastError,omitempty"`
	CreatedAt         time.Time        `json:"createdAt"`
	UpdatedAt         time.Time        `json:"updatedAt"`
}

type answerResponse struct {
	Text     string `json:"text"`
	Provider string `json:"provider,omitempty"`
	Model    string `json:"model,omitempty"`
}

type failureResponse struct {
	Kind   string `json:"kind"`
	Reason string `json:"reason,omitempty"`
}

type actorResult struct {
	Status      string            `json:"status"`
	Reason      string            `json:"reason"`
	AnswerEntry *actorAnswerEntry `json:"answerEntry"`
}

type actorAnswerEntry struct {
	Model []actorAnswerMessage `json:"model"`
}

type actorAnswerMessage struct {
	Provider string `json:"provider"`
	Model    string `json:"model"`
	Content  []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
}

func presentRequest(request domain.Request, includePrompt bool) requestResponse {
	runes := []rune(request.Prompt)
	truncated := len(runes) > promptPreviewRunes
	preview := request.Prompt
	if truncated {
		preview = string(runes[:promptPreviewRunes])
	}
	response := requestResponse{
		ID: request.ID, TenantID: request.TenantID, AgentID: request.AgentID,
		HarnessID: request.HarnessID, RequestID: request.RequestID,
		AggregateID: request.AggregateID, PromptHash: request.PromptHash,
		PromptPreview: preview, PromptTruncated: truncated,
		Status: request.Status, ActorSubmissionID: request.ActorSubmissionID,
		Result: sanitizeResult(request.Result), LastError: request.LastError,
		CreatedAt: request.CreatedAt, UpdatedAt: request.UpdatedAt,
	}
	if includePrompt {
		prompt := request.Prompt
		response.Prompt = &prompt
	}
	var parsed actorResult
	if len(request.Result) > 0 {
		_ = json.Unmarshal(request.Result, &parsed)
	}
	if request.Status == "completed" && parsed.AnswerEntry != nil {
		answer := &answerResponse{}
		var text strings.Builder
		for _, message := range parsed.AnswerEntry.Model {
			for _, content := range message.Content {
				if content.Type == "text" {
					text.WriteString(content.Text)
				}
			}
		}
		answer.Text = text.String()
		if len(parsed.AnswerEntry.Model) > 0 {
			answer.Provider = parsed.AnswerEntry.Model[0].Provider
			answer.Model = parsed.AnswerEntry.Model[0].Model
		}
		response.Answer = answer
	}
	if request.Status == "failed" {
		failure := &failureResponse{Kind: "actor_failed"}
		switch parsed.Status {
		case "unanswered":
			failure.Kind = "unanswered"
			failure.Reason = parsed.Reason
			if failure.Reason == "" {
				failure.Reason = "unspecified"
			}
		case "unknown_submission":
			failure.Kind = "unknown_submission"
		default:
			if parsed.Reason != "" {
				failure.Reason = parsed.Reason
			}
		}
		response.Failure = failure
	}
	return response
}

// sanitizeResult keeps the raw Actor result for diagnostics while never
// exposing the Actor's top-level detail payload to tenants.
func sanitizeResult(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return raw
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil || object == nil {
		return raw
	}
	if _, ok := object["detail"]; !ok {
		return raw
	}
	delete(object, "detail")
	cleaned, err := json.Marshal(object)
	if err != nil {
		return nil
	}
	return cleaned
}
