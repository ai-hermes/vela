package api

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/google/uuid"
)

const promptPreviewRunes = 200

type requestResponse struct {
	ID                uuid.UUID              `json:"id"`
	TenantID          string                 `json:"tenantId"`
	AgentID           uuid.UUID              `json:"agentId"`
	HarnessID         string                 `json:"harnessId"`
	RequestID         string                 `json:"requestId"`
	AggregateID       string                 `json:"aggregateId"`
	PromptHash        string                 `json:"promptHash"`
	PromptPreview     string                 `json:"promptPreview"`
	PromptTruncated   bool                   `json:"promptTruncated"`
	Prompt            *string                `json:"prompt,omitempty"`
	Model             *domain.ModelRef       `json:"model"`
	Status            string                 `json:"status"`
	ActorSubmissionID *int64                 `json:"actorSubmissionId,omitempty"`
	Answer            *answerResponse        `json:"answer,omitempty"`
	Failure           *failureResponse       `json:"failure,omitempty"`
	Result            json.RawMessage        `json:"result,omitempty"`
	LastError         *string                `json:"lastError,omitempty"`
	Waiting           bool                   `json:"waiting"`
	PendingInputs     []pendingInputResponse `json:"pendingInputs,omitempty"`
	ParentRequestID   *uuid.UUID             `json:"parentRequestId,omitempty"`
	TokensUsed        *int64                 `json:"tokensUsed,omitempty"`
	BudgetTokens      *int64                 `json:"budgetTokens,omitempty"`
	BudgetDeadlineAt  *time.Time             `json:"budgetDeadlineAt,omitempty"`
	Artifacts         json.RawMessage        `json:"artifacts,omitempty"`
	ProducedArtifacts []artifactView         `json:"producedArtifacts,omitempty"`
	CallbackURL       *string                `json:"callbackUrl,omitempty"`
	Harvest           json.RawMessage        `json:"harvest,omitempty"`
	CreatedAt         time.Time              `json:"createdAt"`
	UpdatedAt         time.Time              `json:"updatedAt"`

	Cancellation    *domain.RequestCancellation `json:"cancellation,omitempty"`
	RollbackNotices []domain.RollbackNotice     `json:"rollbackNotices,omitempty"`
}

type requestProducedArtifactsStore interface {
	GetRequestProducedArtifacts(context.Context, string, uuid.UUID) (json.RawMessage, error)
}

// attachProducedArtifacts adds the durable settlement-time snapshot to
// terminal SSE request frames. GET detail keeps live artifact visibility;
// terminal event data must survive later artifact deletion or expiry.
func (a API) attachProducedArtifacts(ctx context.Context, request domain.Request, response *requestResponse) error {
	if !terminal(request.Status) {
		return nil
	}
	store, ok := a.Store.(requestProducedArtifactsStore)
	if !ok {
		return nil
	}
	raw, err := store.GetRequestProducedArtifacts(ctx, request.TenantID, request.ID)
	if err != nil {
		return err
	}
	if len(raw) == 0 {
		return nil
	}
	var items []artifactView
	if err := json.Unmarshal(raw, &items); err != nil {
		return fmt.Errorf("decode produced artifacts for request %s: %w", request.ID, err)
	}
	response.ProducedArtifacts = items
	return nil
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

type pendingInputResponse struct {
	ID             string          `json:"id"`
	Kind           string          `json:"kind"`
	CallID         string          `json:"callId,omitempty"`
	Name           string          `json:"name,omitempty"`
	Arguments      json.RawMessage `json:"arguments,omitempty"`
	Summary        string          `json:"summary,omitempty"`
	CreatedAt      json.RawMessage `json:"createdAt,omitempty"`
	ExpiresAt      json.RawMessage `json:"expiresAt,omitempty"`
	DeadlineAt     time.Time       `json:"deadlineAt"`
	ChildRequestID *uuid.UUID      `json:"childRequestId,omitempty"`
	LastRejection  *string         `json:"lastRejection,omitempty"`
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
	return presentRequestOptions(request, includePrompt, false)
}

func presentRequestOptions(request domain.Request, includePrompt, includePendingInputs bool) requestResponse {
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
		Model:  request.Model,
		Status: request.Status, ActorSubmissionID: request.ActorSubmissionID,
		Result: sanitizeResult(request.Result), LastError: request.LastError,
		Waiting: request.Waiting, ParentRequestID: request.ParentRequestID,
		BudgetTokens: request.BudgetTokens, BudgetDeadlineAt: request.BudgetDeadlineAt,
		Artifacts: request.Artifacts, CallbackURL: request.CallbackURL,
		CreatedAt: request.CreatedAt, UpdatedAt: request.UpdatedAt,
	}
	if includePendingInputs && len(request.RollbackNotices) > 0 {
		response.RollbackNotices = append([]domain.RollbackNotice(nil), request.RollbackNotices...)
	}
	if includePendingInputs && len(request.PendingInputs) > 0 {
		response.PendingInputs = make([]pendingInputResponse, 0, len(request.PendingInputs))
		for _, item := range request.PendingInputs {
			response.PendingInputs = append(response.PendingInputs, pendingInputResponse{
				ID: item.ID, Kind: item.Kind, CallID: item.CallID, Name: item.Name,
				Arguments: item.Arguments, Summary: item.Summary,
				CreatedAt: item.CreatedAt, ExpiresAt: item.ExpiresAt,
				DeadlineAt: item.DeadlineAt, ChildRequestID: item.ChildRequestID,
				LastRejection: item.LastRejection,
			})
		}
	}
	if includePrompt {
		prompt := request.Prompt
		response.Prompt = &prompt
	}
	if request.Status == "completed" || request.Status == "failed" {
		response.Harvest = request.Harvest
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
			if parsed.Reason == domain.RollbackReasonSnapshot {
				failure.Reason = parsed.Reason
			}
		default:
			if parsed.Reason != "" {
				failure.Reason = parsed.Reason
			}
		}
		response.Failure = failure
		if request.CancelReason != nil {
			response.Cancellation = domain.RequestCancellationFor(
				request.Status,
				*request.CancelReason,
				request.ActorSubmissionID != nil,
				request.Result,
			)
		}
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
