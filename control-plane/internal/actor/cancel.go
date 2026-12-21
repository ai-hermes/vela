package actor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

// ErrCancelUnsupported means the Actor's runtime does not expose the v2 cancel
// endpoint (or answered 501). Callers surface this as "not supported" rather
// than a transient unavailability.
var ErrCancelUnsupported = errors.New("actor runtime does not support cancel")

// ErrCancelInvalid means the Actor's runtime rejected the cancel request body
// with a 400 (for example a reason that is too long). Callers surface this as
// a client error, not a transient 503.
var ErrCancelInvalid = errors.New("invalid cancel request")

// CancelResult is the neutral v2 §3.1 cancel outcome. State is one of
// "aborted", "already_placed", or "settled".
type CancelResult struct {
	State string
}

// CancelRuntime is the optional runtime capability behind
// POST /v1/requests/:id/cancel. It is deliberately separate from Runtime so
// existing fakes and callers are unaffected; the API asserts it at request
// time and answers 501 when the resolved runtime does not implement it.
type CancelRuntime interface {
	Cancel(context.Context, int64, string) (CancelResult, error)
}

// CapabilitiesDocumentRuntime exposes the Actor's static /capabilities JSON
// document so API/Console controls can gate on features (e.g. cancel).
type CapabilitiesDocumentRuntime interface {
	CapabilitiesDocument(context.Context) (json.RawMessage, error)
}

// Cancel asks the Actor's runtime to cooperatively cancel one submission
// through the existing router mTLS tunnel. An empty reason is sent as `{}`.
// Runtime 404 maps to ErrSubmissionNotFound, 501 to ErrCancelUnsupported; any
// other non-2xx, transport, or decode failure is a plain error.
func (c *Client) Cancel(ctx context.Context, submissionID int64, reason string) (CancelResult, error) {
	body := []byte("{}")
	if reason != "" {
		var err error
		body, err = json.Marshal(map[string]string{"reason": reason})
		if err != nil {
			return CancelResult{}, err
		}
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.baseURL+"/submissions/"+strconv.FormatInt(submissionID, 10)+"/cancel", strings.NewReader(string(body)))
	if err != nil {
		return CancelResult{}, err
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	request.Header.Set("Content-Type", "application/json")
	response, err := c.http.Do(request)
	if err != nil {
		return CancelResult{}, fmt.Errorf("actor cancel: %w", err)
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusOK, http.StatusAccepted:
		raw, err := readResponseBody(response.Body, c.responseMaxBytes())
		if err != nil {
			return CancelResult{}, fmt.Errorf("read actor cancel: %w", err)
		}
		var payload struct {
			SubmissionID int64 `json:"submissionId"`
			Cancel       struct {
				State string `json:"state"`
			} `json:"cancel"`
		}
		if err := json.Unmarshal(raw, &payload); err != nil {
			return CancelResult{}, fmt.Errorf("decode actor cancel: %w", err)
		}
		if payload.SubmissionID != submissionID {
			return CancelResult{}, errors.New("actor cancel returned inconsistent identity")
		}
		switch payload.Cancel.State {
		case "aborted", "already_placed", "settled":
			return CancelResult{State: payload.Cancel.State}, nil
		default:
			return CancelResult{}, fmt.Errorf("actor cancel returned invalid state %q", payload.Cancel.State)
		}
	case http.StatusBadRequest:
		raw, _ := readResponseBody(response.Body, 64<<10)
		message := "invalid cancel request"
		var payload struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(raw, &payload) == nil && strings.TrimSpace(payload.Error) != "" {
			message = strings.TrimSpace(payload.Error)
		}
		return CancelResult{}, fmt.Errorf("%w: %s", ErrCancelInvalid, message)
	case http.StatusNotFound:
		drainBody(response.Body)
		return CancelResult{}, fmt.Errorf("%w: %d", ErrSubmissionNotFound, response.StatusCode)
	case http.StatusNotImplemented:
		drainBody(response.Body)
		return CancelResult{}, fmt.Errorf("%w: %d", ErrCancelUnsupported, response.StatusCode)
	default:
		drainBody(response.Body)
		return CancelResult{}, fmt.Errorf("actor cancel returned %d", response.StatusCode)
	}
}

// CapabilitiesDocument reads the Actor's static `/capabilities` JSON document
// without waking/opening the harness. The API exposes it to the Console so
// capability-gated controls (for example the cancel button) follow
// `features.cancel` instead of guessing.
func (c *Client) CapabilitiesDocument(ctx context.Context) (json.RawMessage, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/capabilities", nil)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	response, err := c.http.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		drainBody(response.Body)
		return nil, fmt.Errorf("%w: status %d", ErrCapabilitiesUnavailable, response.StatusCode)
	}
	raw, err := readResponseBody(response.Body, 64<<10)
	if err != nil {
		return nil, err
	}
	var document map[string]json.RawMessage
	if err := json.Unmarshal(raw, &document); err != nil {
		return nil, fmt.Errorf("%w: invalid response", ErrCapabilitiesUnavailable)
	}
	return json.RawMessage(raw), nil
}

var _ CancelRuntime = (*Client)(nil)
