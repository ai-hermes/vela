package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/audit"
	"github.com/ai-hermes/vela/control-plane/internal/domain"
	"github.com/ai-hermes/vela/control-plane/internal/worker"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	maxInputPayloadBytes         = 256 << 10
	maxInputKeyRunes             = 200
	inputDeliveryLease           = time.Minute
	defaultInputImmediateTimeout = 2 * time.Second
	inputWritebackTimeout        = 5 * time.Second
)

type inputStore interface {
	ResolveTenantInput(context.Context, domain.TenantInputParams) (domain.TenantInputResult, error)
	ReopenWaitUserInput(context.Context, uuid.UUID, int64, int, string) (bool, error)
	RetryWaitDelivery(context.Context, uuid.UUID, int64, time.Time, string) (bool, error)
	RetryWaitConflict(context.Context, uuid.UUID, int64, time.Time, string) (bool, error)
	VoidWaitDelivery(context.Context, uuid.UUID, int64, string, string) (bool, error)
	VoidWaitDeliveryStatus(context.Context, uuid.UUID, int64, int, string, string) (bool, error)
	ClearWaitDelivery(context.Context, uuid.UUID, int64, string) (bool, error)
	AcceptWait(context.Context, uuid.UUID, int64) (bool, error)
	PrepareMessageInput(context.Context, domain.MessageInputPrepareParams) (domain.MessageInputPrepareResult, error)
	AcceptMessageInput(context.Context, uuid.UUID, int64, domain.MessageInputAccept) (bool, error)
	RejectMessageInput(context.Context, uuid.UUID, int64, int, string) (bool, error)
	RetryMessageInput(context.Context, uuid.UUID, int64, time.Time, string) (bool, error)
	DeferMessageInput(context.Context, uuid.UUID, int64, time.Time, string) (bool, error)
}

type inputResponse struct {
	RequestID           uuid.UUID  `json:"requestId"`
	InputID             uuid.UUID  `json:"inputId"`
	WaitID              *uuid.UUID `json:"waitId,omitempty"`
	Accepted            bool       `json:"accepted"`
	Delivery            string     `json:"delivery,omitempty"`
	CreatedSubmissionID *int64     `json:"createdSubmissionId,omitempty"`
	Status              string     `json:"status,omitempty"`
	PolicyDecisionID    string     `json:"policyDecisionId,omitempty"`
	DeadlineAt          *time.Time `json:"deadlineAt,omitempty"`
}

type parsedInput struct {
	IdempotencyKey string
	Target         string
	HasTarget      bool
	Kind           string
	Payload        json.RawMessage
	RequestHash    string
}

type inputValidationError struct {
	status  int
	message string
	reason  string
}

func (e *inputValidationError) Error() string { return e.message }

type apiDedicatedResumer struct{ provisioner Provisioner }

func (r apiDedicatedResumer) ResumeAggregate(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) error {
	if r.provisioner == nil {
		return errors.New("dedicated aggregate resume is unavailable")
	}
	return r.provisioner.ResumeAggregate(ctx, tenantID, agentID, aggregateID)
}

func (r apiDedicatedResumer) RecoverAggregate(ctx context.Context, tenantID string, agentID uuid.UUID, aggregateID string) error {
	if recoverer, ok := r.provisioner.(interface {
		RecoverAggregate(context.Context, string, uuid.UUID, string) error
	}); ok {
		return recoverer.RecoverAggregate(ctx, tenantID, agentID, aggregateID)
	}
	return errors.New("dedicated aggregate recovery is unavailable")
}

func (a API) inputImmediateTimeout() time.Duration {
	if a.InputImmediateTimeout > 0 {
		return a.InputImmediateTimeout
	}
	return defaultInputImmediateTimeout
}

func inputWriteContext(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(parent), inputWritebackTimeout)
}

func (a API) inputHandler() worker.SubmissionInputHandler {
	var getter worker.BindingGetter
	if bindingGetter, ok := a.Store.(worker.BindingGetter); ok {
		getter = bindingGetter
	}
	var resumer worker.DedicatedResumer
	if a.Provisioner != nil {
		resumer = apiDedicatedResumer{provisioner: a.Provisioner}
	}
	return worker.SubmissionInputHandler{Store: getter, Resolver: a.Resolver, Resumer: resumer}
}

func (a API) inputRequest(c *gin.Context) {
	id, ok := requestUUID(c)
	if !ok {
		return
	}
	request, err := a.Store.GetRequest(c.Request.Context(), tenant(c), id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			a.auditInput(c, domain.Request{ID: id, TenantID: tenant(c)}, "", "", "", audit.ResultFailure, "request_not_found")
		}
		if !writeRequestError(c, err) {
			return
		}
	}
	parsed, parseErr := parseInputRequest(c.Request.Body)
	if parseErr != nil {
		result := audit.ResultFailure
		if parseErr.status == http.StatusForbidden {
			result = audit.ResultDenied
		}
		a.auditInput(c, request, "", "", "", result, parseErr.reason)
		c.JSON(parseErr.status, gin.H{"error": parseErr.message})
		return
	}
	store, ok := a.Store.(inputStore)
	if !ok {
		a.auditInput(c, request, parsed.Kind, parsed.Target, "", audit.ResultFailure, "store_unavailable")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "input is unavailable"})
		return
	}
	resolvedBy := c.GetString(ctxResolvedBy)
	if resolvedBy == "" {
		resolvedBy = "tenant:" + tenant(c)
	}
	owner := "api-input-" + uuid.NewString()
	handler := a.inputHandler()
	policyAudit, handled := a.inputPolicyGate(c, request, parsed, resolvedBy)
	if handled {
		return
	}

	if parsed.HasTarget {
		resolution, err := store.ResolveTenantInput(c.Request.Context(), domain.TenantInputParams{
			TenantID: request.TenantID, RequestUUID: request.ID,
			Target: parsed.Target, Kind: parsed.Kind, Payload: parsed.Payload,
			IdempotencyKey: parsed.IdempotencyKey, RequestHash: parsed.RequestHash,
			ResolvedBy: resolvedBy, Owner: owner, Lease: inputDeliveryLease, PolicyAudit: policyAudit,
		})
		if err != nil {
			a.writeInputStoreError(c, request, parsed, err)
			return
		}
		if resolution.Replay {
			a.respondReceiptReplay(c, request, parsed, resolution.Receipt)
			return
		}
		wait := resolution.Wait
		claim := resolution.Claim
		deliverCtx, cancelDeliver := context.WithTimeout(c.Request.Context(), a.inputImmediateTimeout())
		deliverErr := handler.DeliverImmediate(deliverCtx, wait, request)
		cancelDeliver()
		if deliverErr == nil {
			writeCtx, cancelWrite := inputWriteContext(c.Request.Context())
			accepted, acceptErr := store.AcceptWait(writeCtx, wait.ID, claim.ClaimGen)
			cancelWrite()
			if acceptErr != nil {
				a.auditInput(c, request, parsed.Kind, parsed.Target, wait.ID.String(), audit.ResultFailure, "accept_failed")
				c.JSON(http.StatusServiceUnavailable, gin.H{"error": "input could not be recorded"})
				return
			}
			if !accepted {
				// The runtime accepted the decision; a stale fence only means
				// another writer already advanced the same wait.
			}
			a.auditInput(c, request, parsed.Kind, parsed.Target, wait.ID.String(), audit.ResultSuccess, "accepted")
			waitID := wait.ID
			writeInputResponse(c, inputResponse{
				RequestID: request.ID, InputID: wait.ID, WaitID: &waitID, Accepted: true,
			})
			return
		}
		a.handleWaitDeliveryError(c, store, request, parsed, wait, claim.ClaimGen, deliverErr)
		return
	}

	prepared, err := store.PrepareMessageInput(c.Request.Context(), domain.MessageInputPrepareParams{
		TenantID: request.TenantID, RequestUUID: request.ID, Payload: parsed.Payload,
		IdempotencyKey: parsed.IdempotencyKey, RequestHash: parsed.RequestHash,
		Owner: owner, Lease: inputDeliveryLease, PolicyAudit: policyAudit,
	})
	if err != nil {
		a.writeInputStoreError(c, request, parsed, err)
		return
	}
	if prepared.Replay {
		a.respondReceiptReplay(c, request, parsed, prepared.Receipt)
		return
	}
	receipt := prepared.Receipt
	claim := prepared.Claim
	if claim == nil {
		a.auditInput(c, request, parsed.Kind, "", receipt.ID.String(), audit.ResultSuccess, "queued")
		writeInputResponse(c, inputResponse{
			RequestID: request.ID, InputID: receipt.ID, Accepted: false, Delivery: "queued",
		})
		return
	}
	if request.ActorSubmissionID == nil {
		latest, refreshErr := a.Store.GetRequest(c.Request.Context(), tenant(c), request.ID)
		if refreshErr != nil {
			a.writeInputStoreError(c, request, parsed, refreshErr)
			return
		}
		request = latest
	}
	if request.ActorSubmissionID == nil {
		writeCtx, cancelWrite := inputWriteContext(c.Request.Context())
		_, _ = store.DeferMessageInput(writeCtx, receipt.ID, claim.ClaimGen, time.Now().UTC(), "request has not been submitted to an actor")
		cancelWrite()
		a.auditInput(c, request, parsed.Kind, "", receipt.ID.String(), audit.ResultSuccess, "queued")
		writeInputResponse(c, inputResponse{
			RequestID: request.ID, InputID: receipt.ID, Accepted: false, Delivery: "queued",
		})
		return
	}
	deliverCtx, cancelDeliver := context.WithTimeout(c.Request.Context(), a.inputImmediateTimeout())
	_, result, deliverErr := handler.DeliverInputImmediate(deliverCtx, request, *request.ActorSubmissionID, actor.InputRequest{
		IdempotencyKey: "cpi:" + receipt.ID.String(),
		Kind:           "message",
		Payload:        parsed.Payload,
	})
	cancelDeliver()
	if deliverErr == nil {
		writeCtx, cancelWrite := inputWriteContext(c.Request.Context())
		_, acceptErr := store.AcceptMessageInput(writeCtx, receipt.ID, claim.ClaimGen, domain.MessageInputAccept{
			RuntimeInputID: result.InputID, CreatedSubmissionID: result.CreatedSubmissionID,
		})
		cancelWrite()
		if acceptErr != nil {
			a.auditInput(c, request, parsed.Kind, "", receipt.ID.String(), audit.ResultFailure, "accept_failed")
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "input could not be recorded"})
			return
		}
		a.auditInput(c, request, parsed.Kind, "", receipt.ID.String(), audit.ResultSuccess, "accepted")
		writeInputResponse(c, inputResponse{
			RequestID: request.ID, InputID: receipt.ID, Accepted: true,
			CreatedSubmissionID: result.CreatedSubmissionID,
		})
		return
	}
	a.handleMessageDeliveryError(c, store, request, parsed, receipt, claim.ClaimGen, deliverErr)
}

func parseInputRequest(body io.Reader) (parsedInput, *inputValidationError) {
	rawBody, err := io.ReadAll(body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return parsedInput{}, &inputValidationError{status: http.StatusRequestEntityTooLarge, message: "payload exceeds 256 KiB", reason: "payload_too_large"}
		}
		return parsedInput{}, &inputValidationError{status: http.StatusBadRequest, message: "invalid JSON", reason: "invalid_body"}
	}
	trimmed := bytes.TrimSpace(rawBody)
	if len(trimmed) == 0 {
		return parsedInput{}, &inputValidationError{status: http.StatusBadRequest, message: "invalid JSON", reason: "invalid_body"}
	}
	if trimmed[0] != '{' {
		return parsedInput{}, &inputValidationError{status: http.StatusBadRequest, message: "invalid input request", reason: "invalid_body"}
	}
	var raw struct {
		IdempotencyKey json.RawMessage `json:"idempotencyKey"`
		Target         json.RawMessage `json:"target"`
		Kind           json.RawMessage `json:"kind"`
		Payload        json.RawMessage `json:"payload"`
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&raw); err != nil {
		return parsedInput{}, &inputValidationError{status: http.StatusBadRequest, message: "invalid JSON", reason: "invalid_body"}
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return parsedInput{}, &inputValidationError{status: http.StatusBadRequest, message: "invalid JSON", reason: "invalid_body"}
	}
	if len(raw.IdempotencyKey) == 0 {
		return parsedInput{}, &inputValidationError{status: http.StatusBadRequest, message: "idempotencyKey must be a non-empty string", reason: "invalid_idempotency_key"}
	}
	var idempotencyKey string
	if err := json.Unmarshal(raw.IdempotencyKey, &idempotencyKey); err != nil || idempotencyKey == "" || strings.TrimSpace(idempotencyKey) == "" {
		return parsedInput{}, &inputValidationError{status: http.StatusBadRequest, message: "idempotencyKey must be a non-empty string", reason: "invalid_idempotency_key"}
	}
	if utf8.RuneCountInString(idempotencyKey) > maxInputKeyRunes {
		return parsedInput{}, &inputValidationError{status: http.StatusBadRequest, message: "idempotencyKey must be at most 200 characters", reason: "invalid_idempotency_key"}
	}
	if len(raw.Kind) == 0 {
		return parsedInput{}, &inputValidationError{status: http.StatusBadRequest, message: "Invalid input kind", reason: "invalid_kind"}
	}
	var kind string
	if err := json.Unmarshal(raw.Kind, &kind); err != nil || kind == "" {
		return parsedInput{}, &inputValidationError{status: http.StatusBadRequest, message: "Invalid input kind", reason: "invalid_kind"}
	}
	switch kind {
	case "result", "error":
		return parsedInput{}, &inputValidationError{status: http.StatusForbidden, message: "input kind is not allowed", reason: "forbidden_kind"}
	case "approve", "reject", "message":
	default:
		return parsedInput{}, &inputValidationError{status: http.StatusBadRequest, message: "Invalid input kind", reason: "invalid_kind"}
	}
	target := ""
	hasTarget := len(raw.Target) > 0
	if hasTarget {
		if err := json.Unmarshal(raw.Target, &target); err != nil || target == "" {
			return parsedInput{}, &inputValidationError{status: http.StatusBadRequest, message: "target must be a non-empty string", reason: "invalid_target"}
		}
	} else if kind != "message" {
		return parsedInput{}, &inputValidationError{status: http.StatusBadRequest, message: "target is required for kind " + kind, reason: "invalid_target"}
	}
	if len(raw.Payload) == 0 {
		return parsedInput{}, &inputValidationError{status: http.StatusBadRequest, message: "payload is required", reason: "invalid_payload"}
	}
	payloadValue, payloadErr := decodeJSONValue(raw.Payload)
	if payloadErr != nil {
		return parsedInput{}, &inputValidationError{status: http.StatusBadRequest, message: "invalid JSON", reason: "invalid_payload"}
	}
	normalizedValue, err := validateInputPayload(kind, payloadValue)
	if err != nil {
		return parsedInput{}, &inputValidationError{status: http.StatusBadRequest, message: err.Error(), reason: "invalid_payload"}
	}
	payloadBytes, err := json.Marshal(normalizedValue)
	if err != nil {
		return parsedInput{}, &inputValidationError{status: http.StatusBadRequest, message: "invalid payload", reason: "invalid_payload"}
	}
	if len(payloadBytes) > maxInputPayloadBytes {
		return parsedInput{}, &inputValidationError{status: http.StatusRequestEntityTooLarge, message: "payload exceeds 256 KiB", reason: "payload_too_large"}
	}
	digestValue := map[string]any{"kind": kind, "payload": normalizedValue}
	if hasTarget {
		digestValue["target"] = target
	} else {
		digestValue["target"] = nil
	}
	digestBytes, err := json.Marshal(digestValue)
	if err != nil {
		return parsedInput{}, &inputValidationError{status: http.StatusBadRequest, message: "invalid payload", reason: "invalid_payload"}
	}
	sum := sha256.Sum256(digestBytes)
	return parsedInput{
		IdempotencyKey: idempotencyKey, Target: target, HasTarget: hasTarget,
		Kind: kind, Payload: payloadBytes, RequestHash: hex.EncodeToString(sum[:]),
	}, nil
}

func decodeJSONValue(raw []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return nil, errors.New("trailing JSON value")
	}
	return value, nil
}

func validateInputPayload(kind string, value any) (any, error) {
	object, ok := value.(map[string]any)
	if !ok {
		return nil, errors.New("payload for " + kind + " must be an object")
	}
	switch kind {
	case "approve":
		for key := range object {
			if key != "arguments" {
				return nil, errors.New("Unknown payload field: " + key)
			}
		}
		if arguments, present := object["arguments"]; present {
			if _, ok := arguments.(map[string]any); !ok {
				return nil, errors.New("payload.arguments must be an object")
			}
		}
	case "reject":
		for key := range object {
			if key != "reason" {
				return nil, errors.New("Unknown payload field: " + key)
			}
		}
		if reason, present := object["reason"]; present {
			if _, ok := reason.(string); !ok {
				return nil, errors.New("payload.reason must be a string")
			}
		}
	case "message":
		for key := range object {
			if key != "text" && key != "mode" {
				return nil, errors.New("Unknown payload field: " + key)
			}
		}
		text, _ := object["text"].(string)
		if text == "" {
			return nil, errors.New("payload.text must be a non-empty string")
		}
		mode, present := object["mode"]
		if !present {
			object["mode"] = "followUp"
		} else {
			modeText, ok := mode.(string)
			if !ok || (modeText != "steer" && modeText != "followUp" && modeText != "reject") {
				return nil, errors.New("payload.mode must be one of steer, followUp, reject")
			}
		}
	default:
		return nil, errors.New("Invalid input kind")
	}
	return object, nil
}

func (a API) writeInputStoreError(c *gin.Context, request domain.Request, parsed parsedInput, err error) {
	status := http.StatusServiceUnavailable
	message := "input is unavailable"
	reason := "store_error"
	switch {
	case errors.Is(err, domain.ErrIdempotencyConflict):
		status, message, reason = http.StatusConflict, "idempotency key conflict", "idempotency_conflict"
	case errors.Is(err, domain.ErrInputAlreadyResolved):
		status, message, reason = http.StatusConflict, "input already resolved", "already_resolved"
	case errors.Is(err, domain.ErrWaitTargetNotFound):
		status, message, reason = http.StatusNotFound, "pending input not found", "target_not_found"
	case errors.Is(err, domain.ErrInputKindMismatch):
		status, message, reason = http.StatusBadRequest, err.Error(), "kind_mismatch"
	case errors.Is(err, domain.ErrInputArgumentsOverride), errors.Is(err, domain.ErrToolCallApprovalOverride):
		status, message, reason = http.StatusBadRequest, err.Error(), "arguments_override_not_allowed"
	case errors.Is(err, domain.ErrInputRequestTerminal), errors.Is(err, domain.ErrInputRequestNotAdmitted):
		status, message, reason = http.StatusConflict, err.Error(), "request_not_admitted"
	case errors.Is(err, pgx.ErrNoRows):
		status, message, reason = http.StatusNotFound, "request not found", "request_not_found"
	default:
		a.logger().Warn("record tenant input failed", "request_id", request.ID, "error", err)
	}
	a.auditInput(c, request, parsed.Kind, parsed.Target, "", audit.ResultFailure, reason)
	c.JSON(status, gin.H{"error": message})
}

func (a API) respondReceiptReplay(c *gin.Context, request domain.Request, parsed parsedInput, receipt domain.InputReceipt) {
	inputID := receipt.ID
	waitID := receipt.WaitID
	if waitID != nil {
		inputID = *waitID
	}
	if receipt.State == "rejected" {
		status := http.StatusBadRequest
		if receipt.RejectionStatus != nil && *receipt.RejectionStatus > 0 {
			status = *receipt.RejectionStatus
		}
		message := "input rejected"
		if receipt.LastError != nil && *receipt.LastError != "" {
			message = *receipt.LastError
		}
		a.auditInput(c, request, parsed.Kind, parsed.Target, inputID.String(), audit.ResultFailure, "replayed_rejection")
		c.JSON(status, gin.H{"error": message})
		return
	}
	accepted := receipt.State == "accepted"
	delivery := ""
	if !accepted {
		delivery = "queued"
	}
	a.auditInput(c, request, parsed.Kind, parsed.Target, inputID.String(), audit.ResultSuccess, "replayed")
	response := inputResponse{
		RequestID: request.ID, InputID: inputID, Accepted: accepted, Delivery: delivery,
		CreatedSubmissionID: receipt.CreatedSubmissionID,
	}
	if waitID != nil {
		response.WaitID = waitID
	}
	writeInputResponse(c, response)
}

func (a API) handleWaitDeliveryError(c *gin.Context, store inputStore, request domain.Request,
	parsed parsedInput, wait domain.RequestWait, claimGen int64, err error) {
	failure := worker.ClassifyInputError(err)
	switch failure.Class {
	case worker.InputFailureTargetGone:
		writeCtx, cancel := inputWriteContext(c.Request.Context())
		_, _ = store.ClearWaitDelivery(writeCtx, wait.ID, claimGen, err.Error())
		cancel()
		a.auditInput(c, request, parsed.Kind, parsed.Target, wait.ID.String(), audit.ResultFailure, "already_resolved")
		c.JSON(failure.Status, gin.H{"error": failure.Message})
	case worker.InputFailureConflict:
		writeCtx, cancel := inputWriteContext(c.Request.Context())
		_, _ = store.RetryWaitConflict(writeCtx, wait.ID, claimGen, time.Now().UTC(), err.Error())
		cancel()
		a.auditInput(c, request, parsed.Kind, parsed.Target, wait.ID.String(), audit.ResultSuccess, "queued")
		waitID := wait.ID
		writeInputResponse(c, inputResponse{
			RequestID: request.ID, InputID: wait.ID, WaitID: &waitID, Accepted: false, Delivery: "queued",
		})
	case worker.InputFailureShape:
		writeCtx, cancel := inputWriteContext(c.Request.Context())
		_, _ = store.ReopenWaitUserInput(writeCtx, wait.ID, claimGen, failure.Status, failure.Message)
		cancel()
		a.auditInput(c, request, parsed.Kind, parsed.Target, wait.ID.String(), audit.ResultFailure, "runtime_rejected")
		c.JSON(failure.Status, gin.H{"error": failure.Message})
	case worker.InputFailurePermanent:
		writeCtx, cancel := inputWriteContext(c.Request.Context())
		_, _ = store.VoidWaitDeliveryStatus(writeCtx, wait.ID, claimGen, failure.Status, failure.Message, "wait_delivery_failed")
		cancel()
		a.auditInput(c, request, parsed.Kind, parsed.Target, wait.ID.String(), audit.ResultFailure, "runtime_permanent_failure")
		c.JSON(failure.Status, gin.H{"error": failure.Message})
	default:
		writeCtx, cancel := inputWriteContext(c.Request.Context())
		if worker.IsAggregateDeferred(err) {
			_, _ = store.RetryWaitConflict(writeCtx, wait.ID, claimGen, time.Now().UTC(), err.Error())
		} else {
			_, _ = store.RetryWaitDelivery(writeCtx, wait.ID, claimGen, time.Now().UTC(), err.Error())
		}
		cancel()
		a.auditInput(c, request, parsed.Kind, parsed.Target, wait.ID.String(), audit.ResultSuccess, "queued")
		waitID := wait.ID
		writeInputResponse(c, inputResponse{
			RequestID: request.ID, InputID: wait.ID, WaitID: &waitID, Accepted: false, Delivery: "queued",
		})
	}
}

func (a API) handleMessageDeliveryError(c *gin.Context, store inputStore, request domain.Request,
	parsed parsedInput, receipt domain.InputReceipt, claimGen int64, err error) {
	failure := worker.ClassifyInputError(err)
	if failure.Class != worker.InputFailureRetryable {
		status := failure.Status
		if status <= 0 {
			status = http.StatusBadRequest
		}
		writeCtx, cancel := inputWriteContext(c.Request.Context())
		_, _ = store.RejectMessageInput(writeCtx, receipt.ID, claimGen, status, failure.Message)
		cancel()
		a.auditInput(c, request, parsed.Kind, "", receipt.ID.String(), audit.ResultFailure, "runtime_rejected")
		c.JSON(status, gin.H{"error": failure.Message})
		return
	}
	writeCtx, cancel := inputWriteContext(c.Request.Context())
	if worker.IsAggregateDeferred(err) {
		_, _ = store.DeferMessageInput(writeCtx, receipt.ID, claimGen, time.Now().UTC(), err.Error())
	} else {
		_, _ = store.RetryMessageInput(writeCtx, receipt.ID, claimGen, time.Now().UTC(), err.Error())
	}
	cancel()
	a.auditInput(c, request, parsed.Kind, "", receipt.ID.String(), audit.ResultSuccess, "queued")
	writeInputResponse(c, inputResponse{
		RequestID: request.ID, InputID: receipt.ID, Accepted: false, Delivery: "queued",
	})
}

func (a API) rejectMessageImmediate(c *gin.Context, store inputStore, request domain.Request,
	parsed parsedInput, receiptID uuid.UUID, claimGen int64, status int, message string) {
	writeCtx, cancel := inputWriteContext(c.Request.Context())
	_, _ = store.RejectMessageInput(writeCtx, receiptID, claimGen, status, message)
	cancel()
	a.auditInput(c, request, parsed.Kind, "", receiptID.String(), audit.ResultFailure, "rejected")
	c.JSON(status, gin.H{"error": message})
}

func writeInputResponse(c *gin.Context, response inputResponse) {
	c.JSON(http.StatusAccepted, response)
}

func (a API) auditInput(c *gin.Context, request domain.Request, kind, target, inputID, result, reason string) {
	attrs := make([]any, 0, 16)
	if request.TenantID != "" {
		attrs = append(attrs, "tenant_id", request.TenantID)
	}
	if request.AgentID != uuid.Nil {
		attrs = append(attrs, "agent_id", request.AgentID.String())
	}
	if request.ID != uuid.Nil {
		attrs = append(attrs, "request_id", request.ID.String())
	}
	if request.ActorSubmissionID != nil {
		attrs = append(attrs, "submission_id", *request.ActorSubmissionID)
	}
	if request.HarnessID != "" {
		attrs = append(attrs, "actor", request.HarnessID)
	}
	if kind != "" {
		attrs = append(attrs, "kind", kind)
	}
	if target != "" {
		attrs = append(attrs, "target", target)
	}
	if inputID != "" {
		attrs = append(attrs, "input_id", inputID)
	}
	attrs = append(attrs, "source", "user")
	if reason != "" {
		attrs = append(attrs, "reason", reason)
	}
	audit.Log(a.logger(), "request.input", result, attrs...)
}
