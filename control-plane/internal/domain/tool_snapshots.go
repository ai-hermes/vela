package domain

import (
	"time"

	"github.com/google/uuid"
)

const (
	// ToolSnapshotSuspend is captured while a dedicated Actor is awake in the
	// suspending fence, immediately before prepare-sleep.
	ToolSnapshotSuspend = "suspend"
	// ToolSnapshotFinal is captured by the harvest worker before settlement.
	ToolSnapshotFinal = "final"

	ToolSnapshotStateOK    = "ok"
	ToolSnapshotStateStale = "stale"
)

// ToolSnapshot is the metadata row for one request's tool-call history. The
// records live in request_tool_calls, keyed by ord, and are returned in that
// order. Generation changes whenever the row is replaced, so a cursor that
// was issued for an older generation can be rejected instead of returning a
// page from a different snapshot.
type ToolSnapshot struct {
	RequestID   uuid.UUID
	Kind        string
	State       string
	RecordCount int
	Truncated   bool
	Generation  int64
	CapturedAt  time.Time
	// SuspendClaimedAt is the aggregate's most recent successful suspend
	// claim when the snapshot is read. It is a read-time freshness fence and
	// is not persisted on the snapshot row.
	SuspendClaimedAt *time.Time
}
