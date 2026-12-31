package actor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
)

const (
	maxToolCallPageLimit         = 200
	maxToolCallRecordBytes       = 64 << 10
	maxToolCallPageEnvelopeBytes = 64 << 10
)

// ErrToolHistoryNotFound means the Actor answered, but does not know the
// submission for tool history (lost, rebuilt, or never placed there). The
// control plane surfaces this as "unavailable" rather than "not found": from
// the tenant's point of view the request exists, and its history is currently
// unreachable.
var ErrToolHistoryNotFound = errors.New("actor does not know this submission for tool history")

// ErrToolHistoryUnavailable means the tool-history call failed at the
// transport, readiness, or protocol level. Callers must answer 503, never 500.
var ErrToolHistoryUnavailable = errors.New("tool history is unavailable")

// ToolCallRuntime is the optional runtime capability behind
// GET /v1/requests/:id/tools. It is deliberately separate from Runtime so
// existing fakes and callers are unaffected; the API asserts it at request
// time and answers 503 when the resolved runtime does not implement it.
type ToolCallRuntime interface {
	ToolCalls(context.Context, int64, int, string) (ToolCallPage, error)
}

// NonWakingToolCallRuntime serves retained history after readiness that never
// requests /readyz. Callers must not fall back to the waking Ready method.
type NonWakingToolCallRuntime interface {
	ToolCallRuntime
	ReadyWithoutWake(context.Context) error
}

// ToolCallPage is one page of tool-call history exactly as the runtime
// returned it. nextCursor is opaque: the control plane forwards it unchanged
// and never parses or constructs it.
type ToolCallPage struct {
	Tools      []ToolCallRecord `json:"tools"`
	NextCursor *string          `json:"nextCursor"`
}

// ToolCallRecord is one ToolCallRecord of Runtime Protocol v1. Complex
// payloads stay as json.RawMessage so the control plane does not interpret
// runtime-owned structures (arguments, output, details, ...) and forwards them
// byte-for-byte. Optional scalars are pointers so an absent field stays absent
// and a present zero value is preserved.
type ToolCallRecord struct {
	CallID           string          `json:"callId"`
	Name             string          `json:"name"`
	Kind             string          `json:"kind,omitempty"`
	ParentCallID     *string         `json:"parentCallId"`
	Status           string          `json:"status"`
	IsError          *bool           `json:"isError,omitempty"`
	Error            *string         `json:"error"`
	Arguments        json.RawMessage `json:"arguments,omitempty"`
	Output           json.RawMessage `json:"output,omitempty"`
	Details          json.RawMessage `json:"details,omitempty"`
	StructuredOutput json.RawMessage `json:"structuredOutput,omitempty"`
	Diagnostics      json.RawMessage `json:"diagnostics,omitempty"`
	Usage            json.RawMessage `json:"usage,omitempty"`
	StartedAt        *int64          `json:"startedAt,omitempty"`
	EndedAt          *int64          `json:"endedAt,omitempty"`
	DurationMs       *int64          `json:"durationMs,omitempty"`
	Truncated        *bool           `json:"truncated,omitempty"`
	OriginalBytes    *int64          `json:"originalBytes,omitempty"`
	Adapter          json.RawMessage `json:"adapter,omitempty"`
}

// ToolCalls reads one page of tool-call history for a submission through the
// existing router mTLS tunnel. Runtime 404 is mapped to
// ErrToolHistoryNotFound; every other non-2xx, transport, or decode failure is
// mapped to ErrToolHistoryUnavailable so callers can return 503 without
// inspecting status codes.
func (c *Client) ToolCalls(ctx context.Context, submissionID int64, limit int, cursor string) (ToolCallPage, error) {
	if limit < 1 || limit > maxToolCallPageLimit {
		return ToolCallPage{}, fmt.Errorf("%w: limit must be between 1 and %d", ErrToolHistoryUnavailable, maxToolCallPageLimit)
	}
	query := url.Values{}
	query.Set("limit", strconv.Itoa(limit))
	if cursor != "" {
		query.Set("cursor", cursor)
	}
	endpoint := c.baseURL + "/submissions/" + strconv.FormatInt(submissionID, 10) + "/tools?" + query.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return ToolCallPage{}, fmt.Errorf("%w: %v", ErrToolHistoryUnavailable, err)
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	if err := CheckLease(ctx); err != nil {
		return ToolCallPage{}, err
	}
	response, err := c.http.Do(request)
	if err != nil {
		return ToolCallPage{}, fmt.Errorf("%w: %v", ErrToolHistoryUnavailable, err)
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNotFound {
		return ToolCallPage{}, fmt.Errorf("%w: %d", ErrToolHistoryNotFound, response.StatusCode)
	}
	if response.StatusCode/100 != 2 {
		return ToolCallPage{}, fmt.Errorf("%w: actor tools returned %d", ErrToolHistoryUnavailable, response.StatusCode)
	}
	// Each valid record may occupy 64 KiB. Budget for the requested page plus
	// bounded JSON envelope and cursor overhead instead of the smaller default
	// used by single-submission responses.
	pageBytes := int64(limit)*maxToolCallRecordBytes + maxToolCallPageEnvelopeBytes
	raw, err := readResponseBody(response.Body, pageBytes)
	if err != nil {
		return ToolCallPage{}, fmt.Errorf("%w: read tool history: %w", ErrToolHistoryUnavailable, err)
	}
	var page ToolCallPage
	if err := json.Unmarshal(raw, &page); err != nil {
		return ToolCallPage{}, fmt.Errorf("%w: decode tool history: %v", ErrToolHistoryUnavailable, err)
	}
	return page, nil
}
