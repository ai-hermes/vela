package domain

import (
	"fmt"

	"github.com/google/uuid"
)

const (
	RollbackReasonWorkspace = "workspace_rollback"
	RollbackReasonSnapshot  = "snapshot_rollback"
)

// RollbackNotice is one tenant-visible rollbackNotices[] item.
type RollbackNotice struct {
	ReceiptID           *uuid.UUID `json:"receiptId,omitempty"`
	WaitID              *uuid.UUID `json:"waitId,omitempty"`
	CreatedSubmissionID *int64     `json:"createdSubmissionId,omitempty"`
	Reason              string     `json:"reason"`
}

func ValidateRollbackNotice(notice RollbackNotice) error {
	switch notice.Reason {
	case RollbackReasonWorkspace, RollbackReasonSnapshot:
	default:
		return fmt.Errorf("invalid rollback notice reason %q", notice.Reason)
	}
	if notice.CreatedSubmissionID != nil && *notice.CreatedSubmissionID <= 0 {
		return fmt.Errorf("invalid rollback notice createdSubmissionId %d", *notice.CreatedSubmissionID)
	}
	if notice.ReceiptID != nil && *notice.ReceiptID == uuid.Nil || notice.WaitID != nil && *notice.WaitID == uuid.Nil {
		return fmt.Errorf("invalid rollback notice identity")
	}
	return nil
}

const (
	RollbackRefRequest         = "request"
	RollbackRefWait            = "wait"
	RollbackRefMessage         = "message"
	RollbackRefChildSubmission = "child_submission"
)

const (
	RollbackOutcomePending = "pending"
	RollbackOutcomeAlive   = "alive"
	RollbackOutcomeMissing = "missing"
	RollbackOutcomeSkipped = "skipped"
)

// RollbackReference is one pre-Revert runtime submission reference persisted
// under (binding, revert_epoch, submission_id).
type RollbackReference struct {
	ID                  int64
	BindingID           uuid.UUID
	RevertEpoch         int64
	SubmissionID        int64
	Kind                string
	RequestID           *uuid.UUID
	ReceiptID           *uuid.UUID
	WaitID              *uuid.UUID
	PendingID           *string
	CreatedSubmissionID *int64
	Outcome             string
	FailureKind         *string
	FailureReason       *string
}
