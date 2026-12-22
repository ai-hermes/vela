package actor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	maxInputIdempotencyKeyRunes = 200
	maxInputPayloadBytes        = 256 << 10
)

// ErrInputInvalid means the runtime rejected the /input request shape (400).
// Retrying the same request cannot succeed.
var ErrInputInvalid = errors.New("invalid actor input request")

// ErrInputConflict means the runtime answered 409 (for example an idempotency
// key conflict or a target whose prior input cannot be proven). Per waits
// design §4/I2, delivery treats 409 as retryable rather than permanent.
var ErrInputConflict = errors.New("actor input conflict")

// ErrInputTargetNotFound means the submission exists but the targeted pending
// input is unknown or already expired. The pending is gone while the request
// itself may still be healthy.
var ErrInputTargetNotFound = errors.New("actor pending input not found")

// ErrInputTooLarge means the runtime rejected the input payload with 413.
var ErrInputTooLarge = errors.New("actor input payload too large")

// ErrInputUnsupported means the runtime does not implement /input (501), or
// the resolved runtime does not expose the capability at all.
var ErrInputUnsupported = errors.New("actor runtime does not support input")

// ErrInputUnavailable marks a transient transport/503 failure (retryable).
var ErrInputUnavailable = errors.New("actor input is unavailable")

// InputRequest is the Runtime Protocol v2 §4.2 POST /submissions/:id/input
// body. Payload is kept as raw JSON so callers can forward the stored
// resolution without decoding/re-encoding it.
type InputRequest struct {
	IdempotencyKey string          `json:"idempotencyKey"`
	Target         string          `json:"target,omitempty"`
	Kind           string          `json:"kind"`
	Payload        json.RawMessage `json:"payload,omitempty"`
}

// InputResult is the 202 {"submissionId","inputId","accepted":true} response.
// CreatedSubmissionID is the optional v2 §6 field for a no-target message that
// created a separately trackable submission.
type InputResult struct {
	SubmissionID        int64  `json:"submissionId"`
	InputID             string `json:"inputId"`
	Accepted            bool   `json:"accepted"`
	CreatedSubmissionID *int64 `json:"createdSubmissionId,omitempty"`
}

// InputRuntime is the optional runtime capability behind
// POST /submissions/:id/input.
type InputRuntime interface {
	Input(context.Context, int64, InputRequest) (InputResult, error)
}

// Input delivers one decision/result to a runtime submission over the existing
// router mTLS tunnel. Runtime 202 is the only acceptance signal (including an
// idempotent replay returning the same inputId). 400/404/409/413/501 map to
// typed sentinels; 503/network/other statuses are retryable errors.
func (c *Client) Input(ctx context.Context, submissionID int64, input InputRequest) (InputResult, error) {
	if submissionID <= 0 {
		return InputResult{}, fmt.Errorf("%w: invalid submission id", ErrInputInvalid)
	}
	if strings.TrimSpace(input.IdempotencyKey) == "" || utf8.RuneCountInString(input.IdempotencyKey) > maxInputIdempotencyKeyRunes {
		return InputResult{}, fmt.Errorf("%w: idempotencyKey must be 1..200 characters", ErrInputInvalid)
	}
	if strings.TrimSpace(input.Kind) == "" {
		return InputResult{}, fmt.Errorf("%w: kind is required", ErrInputInvalid)
	}
	if len(input.Payload) > maxInputPayloadBytes {
		return InputResult{}, fmt.Errorf("%w: payload exceeds %d bytes", ErrInputTooLarge, maxInputPayloadBytes)
	}
	if len(bytes.TrimSpace(input.Payload)) == 0 {
		input.Payload = json.RawMessage(`{}`)
	}
	body, err := json.Marshal(input)
	if err != nil {
		return InputResult{}, fmt.Errorf("%w: marshal input: %v", ErrInputInvalid, err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.baseURL+"/submissions/"+strconv.FormatInt(submissionID, 10)+"/input", bytes.NewReader(body))
	if err != nil {
		return InputResult{}, err
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	request.Header.Set("Content-Type", "application/json")
	response, err := c.http.Do(request)
	if err != nil {
		return InputResult{}, fmt.Errorf("%w: %v", ErrInputUnavailable, err)
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusAccepted:
		raw, err := readResponseBody(response.Body, c.responseMaxBytes())
		if err != nil {
			return InputResult{}, fmt.Errorf("read actor input: %w", err)
		}
		var result InputResult
		if err := json.Unmarshal(raw, &result); err != nil {
			return InputResult{}, fmt.Errorf("decode actor input: %w", err)
		}
		if result.SubmissionID != submissionID || strings.TrimSpace(result.InputID) == "" || !result.Accepted {
			return InputResult{}, errors.New("actor input returned inconsistent identity or acceptance")
		}
		return result, nil
	case http.StatusBadRequest:
		return InputResult{}, fmt.Errorf("%w: %s", ErrInputInvalid, inputErrorMessage(response.Body, "invalid input request"))
	case http.StatusNotFound:
		message := inputErrorMessage(response.Body, "")
		lower := strings.ToLower(message)
		switch {
		case strings.Contains(lower, "submission not found") || strings.Contains(lower, "unknown submission"):
			return InputResult{}, fmt.Errorf("%w: %s", ErrSubmissionNotFound, message)
		case strings.Contains(lower, "pending input not found") || strings.Contains(lower, "unknown target") ||
			strings.Contains(lower, "target not found") || strings.Contains(lower, "input not found"):
			return InputResult{}, fmt.Errorf("%w: %s", ErrInputTargetNotFound, message)
		default:
			// Unknown 404 shape: be conservative and retryable instead of
			// permanently voiding the wait and cancelling a healthy request.
			if message == "" {
				message = "not found"
			}
			return InputResult{}, fmt.Errorf("%w: 404 %s", ErrInputUnavailable, message)
		}
	case http.StatusConflict:
		return InputResult{}, fmt.Errorf("%w: %s", ErrInputConflict, inputErrorMessage(response.Body, "input conflict"))
	case http.StatusRequestEntityTooLarge:
		return InputResult{}, fmt.Errorf("%w: %s", ErrInputTooLarge, inputErrorMessage(response.Body, "payload too large"))
	case http.StatusNotImplemented:
		drainBody(response.Body)
		return InputResult{}, fmt.Errorf("%w: %d", ErrInputUnsupported, response.StatusCode)
	case http.StatusServiceUnavailable:
		return InputResult{}, fmt.Errorf("%w: %s", ErrInputUnavailable, inputErrorMessage(response.Body, "runtime is not ready"))
	default:
		return InputResult{}, fmt.Errorf("%w: actor input returned %d", ErrInputUnavailable, response.StatusCode)
	}
}

func inputErrorMessage(body interface{ Read([]byte) (int, error) }, fallback string) string {
	raw, _ := readResponseBody(body, 64<<10)
	var payload struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(raw, &payload) == nil {
		if message := strings.TrimSpace(payload.Error); message != "" {
			return message
		}
	}
	return fallback
}

var _ InputRuntime = (*Client)(nil)
