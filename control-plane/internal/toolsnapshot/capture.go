package toolsnapshot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
)

const (
	// DefaultMaxRecords bounds one snapshot (request-harvest.md §3.3).
	DefaultMaxRecords = 2000
	// DefaultMaxBytes bounds the serialized records kept in one snapshot.
	DefaultMaxBytes int64 = 16 << 20
	// RuntimePageLimit is the v1 maximum page size for /submissions/:id/tools.
	RuntimePageLimit = 200
)

// Source is the runtime capability used to read tool history. It is the
// optional actor.ToolCallRuntime interface, kept local so capture can be
// tested without constructing a full actor.Runtime.
type Source interface {
	ToolCalls(context.Context, int64, int, string) (actor.ToolCallPage, error)
}

// Snapshot is one captured tool-call history. Records are the runtime's
// records in runtime order; Truncated reports that the configured record or
// byte limit stopped the capture early.
type Snapshot struct {
	Records   []actor.ToolCallRecord
	Truncated bool
}

// Capture pages the runtime's tool history until nextCursor is null and
// returns the records in runtime order. It stops at the first configured
// limit and reports truncation; the caller records that in the snapshot.
func Capture(ctx context.Context, source Source, submissionID int64, maxRecords int, maxBytes int64) (Snapshot, error) {
	if source == nil {
		return Snapshot{}, errors.New("tool snapshot source is not configured")
	}
	if maxRecords <= 0 {
		maxRecords = DefaultMaxRecords
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBytes
	}
	records := make([]actor.ToolCallRecord, 0, min(maxRecords, RuntimePageLimit))
	var totalBytes int64
	truncated := false
	cursor := ""
	// A page that returns records advances the capture. The page cap only
	// guards against a runtime that keeps returning a non-null cursor with
	// no progress; it is not a normal termination condition.
	maxPages := maxRecords + 1
	for page := 0; page < maxPages; page++ {
		if err := ctx.Err(); err != nil {
			return Snapshot{}, err
		}
		result, err := source.ToolCalls(ctx, submissionID, RuntimePageLimit, cursor)
		if err != nil {
			return Snapshot{}, fmt.Errorf("read tool history page: %w", err)
		}
		for _, record := range result.Tools {
			if len(records) >= maxRecords {
				truncated = true
				break
			}
			raw, err := json.Marshal(record)
			if err != nil {
				return Snapshot{}, fmt.Errorf("encode tool call record: %w", err)
			}
			if totalBytes+int64(len(raw)) > maxBytes {
				truncated = true
				break
			}
			records = append(records, record)
			totalBytes += int64(len(raw))
		}
		if truncated {
			break
		}
		if result.NextCursor == nil || *result.NextCursor == "" {
			break
		}
		cursor = *result.NextCursor
		if page == maxPages-1 {
			return Snapshot{}, errors.New("tool history pagination did not terminate")
		}
	}
	return Snapshot{Records: records, Truncated: truncated}, nil
}
