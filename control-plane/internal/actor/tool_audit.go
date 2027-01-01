package actor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"

	"github.com/google/uuid"
)

var (
	ErrToolAuditNotFound    = errors.New("actor does not know this submission for tool audit")
	ErrToolAuditUnavailable = errors.New("tool audit is temporarily unavailable")
)

type ToolAuditConflictKind string

const (
	ToolAuditJournalMismatch ToolAuditConflictKind = "tool audit journal mismatch"
	ToolAuditBeyondWatermark ToolAuditConflictKind = "tool audit sequence exceeds high watermark"
	ToolAuditCursorCompacted ToolAuditConflictKind = "tool audit cursor was compacted"
	ToolAuditPermanentGap    ToolAuditConflictKind = "tool audit journal gap"
)

type ToolAuditConflictError struct {
	Kind          ToolAuditConflictKind
	JournalID     string
	HighWatermark *int64
	WriteFailures *int64
}

func (e *ToolAuditConflictError) Error() string { return string(e.Kind) }

type ToolAuditEvent struct {
	Seq                          int64
	CallID, Name, Status, Result string
	EndedAt                      *int64
}

type ToolAuditPage struct {
	JournalID                    string
	Events                       []ToolAuditEvent
	HighWatermark, WriteFailures int64
	Capacity, Retained           int64
	FinalSeq, DroppedSinceSeq    *int64
	DroppedCount                 int64
}

// FetchToolAudit reads a single page from an already awake, identity-verified Actor.
func (c *Client) FetchToolAudit(ctx context.Context, submissionID, after int64, limit int) (ToolAuditPage, error) {
	if after < 0 || limit < 1 || limit > 200 {
		return ToolAuditPage{}, fmt.Errorf("%w: invalid page cursor or limit", ErrToolAuditUnavailable)
	}
	query := url.Values{"after": {strconv.FormatInt(after, 10)}, "limit": {strconv.Itoa(limit)}}
	raw, err := c.toolAuditRequest(ctx, submissionID, http.MethodGet, "?"+query.Encode(), nil)
	if err != nil {
		return ToolAuditPage{}, err
	}
	page, err := decodeToolAuditPage(raw, after, limit)
	if err != nil {
		return ToolAuditPage{}, fmt.Errorf("%w: decode page: %w", ErrToolAuditUnavailable, err)
	}
	return page, nil
}

// AckToolAudit confirms the prefix after its events and progress have committed.
// The Actor must already be awake and identity-verified.
func (c *Client) AckToolAudit(ctx context.Context, submissionID int64, journalID string, through int64) (int64, error) {
	journalID = toolAuditJournalID(journalID)
	if journalID == "" || through < 0 {
		return 0, fmt.Errorf("%w: invalid acknowledgement", ErrToolAuditUnavailable)
	}
	// Both fields have been restricted to a canonical UUID and a decimal integer.
	body := fmt.Appendf(nil, `{"journalId":"%s","through":"%d"}`, journalID, through)
	raw, err := c.toolAuditRequest(ctx, submissionID, http.MethodPost, "/ack", body)
	if err != nil {
		return 0, err
	}
	var ack struct {
		Through *toolAuditDecimal `json:"ackedThrough"`
	}
	if err := decodeToolAuditJSON(raw, &ack); err != nil {
		return 0, fmt.Errorf("%w: decode acknowledgement: %w", ErrToolAuditUnavailable, err)
	}
	if ack.Through == nil || int64(*ack.Through) < through {
		return 0, fmt.Errorf("%w: invalid acknowledged cursor", ErrToolAuditUnavailable)
	}
	return int64(*ack.Through), nil
}

func (c *Client) toolAuditRequest(ctx context.Context, submissionID int64, method, suffix string, body []byte) ([]byte, error) {
	endpoint := c.baseURL + "/submissions/" + strconv.FormatInt(submissionID, 10) + "/tool-audit" + suffix
	request, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("%w: create request: %w", ErrToolAuditUnavailable, err)
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if err := CheckLease(ctx); err != nil {
		return nil, err
	}
	response, err := c.http.Do(request)
	if err != nil {
		return nil, fmt.Errorf("%w: send request: %w", ErrToolAuditUnavailable, err)
	}
	defer response.Body.Close()
	raw, err := readResponseBody(response.Body, c.responseMaxBytes())
	if err != nil {
		return nil, fmt.Errorf("%w: read response: %w", ErrToolAuditUnavailable, err)
	}
	switch response.StatusCode {
	case http.StatusOK:
		return raw, nil
	case http.StatusNotFound:
		return nil, ErrToolAuditNotFound
	case http.StatusConflict:
		return nil, decodeToolAuditConflict(raw)
	default:
		return nil, fmt.Errorf("%w: actor returned %d", ErrToolAuditUnavailable, response.StatusCode)
	}
}

type toolAuditDecimal int64

func (n *toolAuditDecimal) UnmarshalJSON(raw []byte) error {
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return err
	}
	parsed, err := strconv.ParseUint(value, 10, 63)
	if err != nil {
		return errors.New("expected a non-negative decimal int64 string")
	}
	*n = toolAuditDecimal(parsed)
	return nil
}

func decodeToolAuditJSON(raw []byte, dst any) error {
	if !json.Valid(raw) {
		return errors.New("expected a single json value")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	return decoder.Decode(dst)
}

func toolAuditJournalID(value string) string {
	id, err := uuid.Parse(value)
	if err != nil || len(value) != 36 {
		return ""
	}
	return id.String()
}

func decodeToolAuditConflict(raw []byte) error {
	var wire struct {
		Kind          ToolAuditConflictKind `json:"error"`
		JournalID     string                `json:"journalId"`
		HighWatermark *toolAuditDecimal     `json:"highWatermark"`
		WriteFailures *toolAuditDecimal     `json:"writeFailures"`
	}
	if err := decodeToolAuditJSON(raw, &wire); err != nil {
		return fmt.Errorf("%w: decode conflict: %w", ErrToolAuditUnavailable, err)
	}
	journalID := toolAuditJournalID(wire.JournalID)
	switch {
	case wire.JournalID != "" && journalID == "":
		return fmt.Errorf("%w: invalid conflict journal id", ErrToolAuditUnavailable)
	case wire.Kind == ToolAuditCursorCompacted, wire.Kind == ToolAuditPermanentGap,
		wire.Kind == ToolAuditJournalMismatch && journalID != "",
		wire.Kind == ToolAuditBeyondWatermark && journalID != "" && wire.HighWatermark != nil:
		return &ToolAuditConflictError{
			Kind: wire.Kind, JournalID: journalID, HighWatermark: (*int64)(wire.HighWatermark),
			WriteFailures: (*int64)(wire.WriteFailures),
		}
	default:
		return fmt.Errorf("%w: unrecognized or incomplete conflict", ErrToolAuditUnavailable)
	}
}

func decodeToolAuditPage(raw []byte, after int64, limit int) (ToolAuditPage, error) {
	var wire struct {
		JournalID string `json:"journalId"`
		Events    []struct {
			Seq     toolAuditDecimal `json:"seq"`
			CallID  string           `json:"callId"`
			Name    string           `json:"name"`
			EndedAt json.RawMessage  `json:"endedAt"`
			Status  string           `json:"status"`
			Result  string           `json:"result"`
		} `json:"events"`
		HighWatermark *toolAuditDecimal `json:"highWatermark"`
		WriteFailures *toolAuditDecimal `json:"writeFailures"`
		Capacity      *toolAuditDecimal `json:"capacity"`
		Retained      *toolAuditDecimal `json:"retained"`
		FinalSeq      *toolAuditDecimal `json:"finalSeq"`
		DroppedSince  *toolAuditDecimal `json:"droppedSinceSeq"`
		DroppedCount  *toolAuditDecimal `json:"droppedCount"`
	}
	if err := decodeToolAuditJSON(raw, &wire); err != nil {
		return ToolAuditPage{}, err
	}
	journalID := toolAuditJournalID(wire.JournalID)
	if journalID == "" || wire.Events == nil || len(wire.Events) > limit || wire.HighWatermark == nil ||
		wire.WriteFailures == nil || wire.Capacity == nil || wire.Retained == nil || wire.DroppedCount == nil {
		return ToolAuditPage{}, errors.New("invalid page fields")
	}
	page := ToolAuditPage{
		JournalID: journalID, Events: make([]ToolAuditEvent, 0, len(wire.Events)),
		HighWatermark: int64(*wire.HighWatermark), WriteFailures: int64(*wire.WriteFailures),
		Capacity: int64(*wire.Capacity), Retained: int64(*wire.Retained),
		FinalSeq: (*int64)(wire.FinalSeq), DroppedSinceSeq: (*int64)(wire.DroppedSince),
		DroppedCount: int64(*wire.DroppedCount),
	}
	if page.HighWatermark < after || page.Retained > min(page.Capacity, page.HighWatermark) ||
		int64(len(wire.Events)) > page.Retained || (page.FinalSeq != nil && *page.FinalSeq != page.HighWatermark) {
		return ToolAuditPage{}, errors.New("inconsistent page bounds")
	}
	last := after
	for _, event := range wire.Events {
		seq := int64(event.Seq)
		if seq <= last || seq-last != 1 || seq > page.HighWatermark || event.CallID == "" || event.Name == "" ||
			!validToolAuditResult(event.Status, event.Result) {
			return ToolAuditPage{}, errors.New("invalid event")
		}
		var endedAt *int64
		if err := json.Unmarshal(event.EndedAt, &endedAt); err != nil {
			return ToolAuditPage{}, fmt.Errorf("decode event endedAt: %w", err)
		}
		page.Events = append(page.Events, ToolAuditEvent{
			Seq: seq, CallID: event.CallID, Name: event.Name, EndedAt: endedAt, Status: event.Status, Result: event.Result,
		})
		last = seq
	}
	if page.DroppedCount == 0 && page.DroppedSinceSeq != nil ||
		page.DroppedCount > 0 && (page.DroppedSinceSeq == nil || *page.DroppedSinceSeq <= last ||
			*page.DroppedSinceSeq-last != 1 || page.DroppedCount > page.HighWatermark-last) {
		return ToolAuditPage{}, errors.New("invalid capacity gap")
	}
	return page, nil
}

func validToolAuditResult(status, result string) bool {
	switch status {
	case "done":
		return result == "success" || result == "failure"
	case "blocked":
		return result == "denied"
	case "error", "aborted", "interrupted", "unavailable":
		return result == "failure"
	default:
		return false
	}
}

type ToolAuditProgress struct {
	JournalID                string
	CommittedSeq             int64
	MaxObservedWriteFailures map[string]int64
}

type ToolAuditGapReason string

const (
	ToolAuditSourceChanged     ToolAuditGapReason = "source_changed"
	ToolAuditJournalGap        ToolAuditGapReason = "journal_gap"
	ToolAuditCapacityExhausted ToolAuditGapReason = "capacity_exhausted"
)

type ToolAuditDecision struct {
	AcceptPage       bool
	RegisterJournal  string
	NextAfter        int64
	Retry            bool // Retry collection from NextAfter.
	ReachedFinal     bool // The final cursor can be reached with gaps.
	GapReason        ToolAuditGapReason
	FailureJournalID string
	FailureMax       int64
	FailureDelta     int64
}

// EvaluateToolAuditPage uses the current persisted state, including after concurrent
// progress. It also classifies ACK errors. Commit accepted pages before ACKing.
// Persist FailureMax under FailureJournalID when present, independently of page acceptance.
func EvaluateToolAuditPage(progress ToolAuditProgress, requestedSeq int64, page ToolAuditPage, err error) ToolAuditDecision {
	decision := ToolAuditDecision{NextAfter: progress.CommittedSeq}
	journalID, failures := page.JournalID, &page.WriteFailures
	var conflict *ToolAuditConflictError
	if err != nil && !errors.As(err, &conflict) {
		decision.Retry = true
		if errors.Is(err, ErrToolAuditNotFound) && progress.JournalID != "" {
			decision.Retry, decision.GapReason = false, ToolAuditJournalGap
		}
		return decision
	}
	if conflict != nil {
		journalID, failures = conflict.JournalID, conflict.WriteFailures
	}
	if journalID != "" && failures != nil {
		previous := progress.MaxObservedWriteFailures[journalID]
		decision.FailureJournalID = journalID
		decision.FailureMax = max(previous, *failures)
		decision.FailureDelta = decision.FailureMax - previous
	}
	switch {
	case progress.JournalID != "" && journalID != "" && progress.JournalID != journalID:
		decision.GapReason = ToolAuditSourceChanged
	case conflict != nil:
		switch {
		case conflict.Kind == ToolAuditPermanentGap,
			conflict.HighWatermark != nil && *conflict.HighWatermark < progress.CommittedSeq,
			conflict.Kind == ToolAuditCursorCompacted && requestedSeq >= progress.CommittedSeq:
			decision.GapReason = ToolAuditJournalGap
		default:
			decision.Retry = true
		}
	case requestedSeq != progress.CommittedSeq:
		decision.Retry = true
	case page.HighWatermark < progress.CommittedSeq:
		decision.GapReason = ToolAuditJournalGap
	default:
		decision.AcceptPage = true
		if progress.JournalID == "" {
			decision.RegisterJournal = journalID
		}
		if len(page.Events) > 0 {
			decision.NextAfter = page.Events[len(page.Events)-1].Seq
		}
		if page.DroppedCount > 0 {
			decision.GapReason = ToolAuditCapacityExhausted
			decision.NextAfter += page.DroppedCount
		}
		decision.ReachedFinal = page.FinalSeq != nil && decision.NextAfter == *page.FinalSeq
	}
	return decision
}
