package auditoutbox

import (
	"context"
	"errors"
	"net/http"
	"time"
)

var (
	ErrAuditUnavailable = errors.New("OBO audit outbox unavailable")
	ErrForwardDenied    = errors.New("OBO forward denied")
	ErrForwardUsed      = errors.New("OBO forward already started")
)

// DurableOutbox submits sanitized evidence to the restricted #189 receiver.
// Commit must honor cancellation. It returns the source ID as ACK only after
// the transaction durably commits the row or verifies an identical committed
// row for that source ID. A conflicting replay must return an error.
type DurableOutbox interface {
	Commit(ctx context.Context, evidence Evidence) (ackSourceID string, err error)
}

// PreInjectAuditor gates a credentialed HTTP call and records standalone rejections.
type PreInjectAuditor interface {
	RecordBeforeForward(ctx context.Context, evidence Evidence, forward func(context.Context) (*http.Response, error)) (Forward, error)
	RecordRejection(ctx context.Context, evidence Evidence) error
}

// Forward is bound to the acknowledged attempt and its request context.
type Forward func() (*http.Response, error)

type Auditor struct {
	outbox  DurableOutbox
	timeout time.Duration
}

func NewAuditor(outbox DurableOutbox, timeout time.Duration) *Auditor {
	return &Auditor{outbox: outbox, timeout: timeout}
}

// RecordBeforeForward unlocks one invocation for the attempt after a durable
// ACK. The callback performs both credential injection and the upstream call.
func (a *Auditor) RecordBeforeForward(ctx context.Context, evidence Evidence, forward func(context.Context) (*http.Response, error)) (Forward, error) {
	if evidence.row.Result != resultSuccess || forward == nil {
		return nil, ErrForwardDenied
	}
	if err := a.commit(ctx, evidence); err != nil {
		return nil, err
	}
	return func() (*http.Response, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !evidence.attempt.forwarded.CompareAndSwap(false, true) {
			return nil, ErrForwardUsed
		}
		return forward(ctx)
	}, nil
}

func (a *Auditor) RecordRejection(ctx context.Context, evidence Evidence) error {
	if evidence.row.Result != resultDenied && evidence.row.Result != resultFailure {
		return ErrInvalidEvidence
	}
	return a.commit(ctx, evidence)
}

func (a *Auditor) commit(ctx context.Context, evidence Evidence) error {
	if a == nil || a.outbox == nil || a.timeout <= 0 || ctx.Err() != nil {
		return ErrAuditUnavailable
	}
	writeCtx, cancel := context.WithTimeout(ctx, a.timeout)
	defer cancel()
	ack, err := a.outbox.Commit(writeCtx, evidence)
	// Sink errors may contain request or backend details. Return a fixed error.
	if err != nil || ack != evidence.SourceID() || writeCtx.Err() != nil {
		return ErrAuditUnavailable
	}
	return nil
}
