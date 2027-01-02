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
