package worker

import (
	"errors"
	"net/http"
	"strings"

	"github.com/ai-hermes/vela/control-plane/internal/actor"
	"github.com/ai-hermes/vela/control-plane/internal/store"
)

// IsInputDeferred reports a lifecycle or mount gate that preserves delivery attempts.
func IsInputDeferred(err error) bool {
	return IsAggregateDeferred(err) || errors.Is(err, store.ErrDispatchConfigNotMounted)
}

// InputFailureClass is the shared delivery outcome classification used by
// both the immediate tenant API path and the background wait/message worker.
type InputFailureClass int

const (
	// InputFailureRetryable covers network/503/readiness/timeout failures and
	// waking or suspended Actors; the decision stays queued for the worker.
	InputFailureRetryable InputFailureClass = iota
	// InputFailureConflict is a runtime 409 whose outcome is unproven for a
	// targeted wait (retry without exhausting attempts); for a no-target
	// message it is a rejected receipt.
	InputFailureConflict
	// InputFailureTargetGone means the runtime no longer lists the targeted
	// pending input; clear the wait without cancelling the healthy request.
	InputFailureTargetGone
	// InputFailureShape is a 400/413 runtime rejection of the resolution
	// shape/override: a user-sourced wait reopens with lastRejection, while a
	// non-user wait voids permanently and a message receipt is rejected (Q12).
	InputFailureShape
	// InputFailurePermanent voids the wait and records cancel intent
	// wait_delivery_failed (or rejects a message receipt).
	InputFailurePermanent
)

type InputFailure struct {
	Class   InputFailureClass
	Status  int
	Message string
}

func hasPermanentWrapper(err error) bool {
	var permanent *permanentDeliveryError
	return errors.As(err, &permanent)
}

// ClassifyInputError is the single error-to-outcome mapping shared by the API
// and worker. It must not depend on caller identity or request context.
func ClassifyInputError(err error) InputFailure {
	if err == nil {
		return InputFailure{}
	}
	switch {
	case errors.Is(err, actor.ErrInputTargetNotFound), errors.Is(err, ErrWaitTargetDisappeared):
		return InputFailure{
			Class: InputFailureTargetGone, Status: http.StatusConflict, Message: "input already resolved",
		}
	case errors.Is(err, actor.ErrInputInvalid):
		return InputFailure{
			Class: InputFailureShape, Status: http.StatusBadRequest, Message: InputErrorMessage(err),
		}
	case errors.Is(err, actor.ErrInputTooLarge):
		return InputFailure{
			Class: InputFailureShape, Status: http.StatusRequestEntityTooLarge, Message: InputErrorMessage(err),
		}
	case errors.Is(err, actor.ErrInputConflict):
		return InputFailure{
			Class: InputFailureConflict, Status: http.StatusConflict, Message: InputErrorMessage(err),
		}
	case errors.Is(err, actor.ErrSubmissionNotFound):
		return InputFailure{
			Class: InputFailurePermanent, Status: http.StatusNotFound, Message: InputErrorMessage(err),
		}
	case errors.Is(err, actor.ErrInputUnsupported), errors.Is(err, ErrResolutionUnsupported):
		return InputFailure{
			Class: InputFailurePermanent, Status: http.StatusNotImplemented, Message: InputErrorMessage(err),
		}
	case errors.Is(err, actor.ErrHarnessConflict):
		return InputFailure{
			Class: InputFailurePermanent, Status: http.StatusConflict, Message: InputErrorMessage(err),
		}
	case hasPermanentWrapper(err):
		return InputFailure{
			Class: InputFailurePermanent, Status: http.StatusBadRequest, Message: InputErrorMessage(err),
		}
	default:
		return InputFailure{Class: InputFailureRetryable, Message: InputErrorMessage(err)}
	}
}

// InputErrorMessage strips the typed actor sentinel prefix so tenant-visible
// errors carry the runtime's message, matching the immediate and async paths.
func InputErrorMessage(err error) string {
	if err == nil {
		return ""
	}
	text := err.Error()
	for _, prefix := range []string{
		actor.ErrInputInvalid.Error() + ": ",
		actor.ErrInputTooLarge.Error() + ": ",
		actor.ErrInputUnsupported.Error() + ": ",
		actor.ErrInputConflict.Error() + ": ",
		actor.ErrSubmissionNotFound.Error() + ": ",
		actor.ErrInputTargetNotFound.Error() + ": ",
		actor.ErrHarnessConflict.Error() + ": ",
	} {
		if strings.HasPrefix(text, prefix) {
			return strings.TrimSpace(strings.TrimPrefix(text, prefix))
		}
	}
	return text
}
