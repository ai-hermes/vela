package store

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestRetryOnDeadlockRetries40P01Only(t *testing.T) {
	deadlock := &pgconn.PgError{Code: "40P01"}
	attempts := 0
	if err := retryOnDeadlock(context.Background(), func() error {
		attempts++
		if attempts < 3 {
			return deadlock
		}
		return nil
	}); err != nil || attempts != 3 {
		t.Fatalf("retry attempts=%d err=%v, want 3 nil", attempts, err)
	}
	attempts = 0
	other := errors.New("ordinary error")
	if err := retryOnDeadlock(context.Background(), func() error {
		attempts++
		return other
	}); !errors.Is(err, other) || attempts != 1 {
		t.Fatalf("non-deadlock attempts=%d err=%v, want 1 ordinary", attempts, err)
	}
	if err := retryOnDeadlock(context.Background(), func() error { return deadlock }); !isDeadlockError(err) {
		t.Fatalf("exhausted deadlock err=%v", err)
	}
}
