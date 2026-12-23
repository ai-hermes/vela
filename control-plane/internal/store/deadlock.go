package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

const maxDeadlockRetries = 3

func isDeadlockError(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "40P01"
}

// retryOnDeadlock retries a whole store transaction when PostgreSQL detects a
// deadlock (40P01). This is the minimal recovery for the rare cross-row lock
// ordering inversion between concurrent subagent settlements.
func retryOnDeadlock(ctx context.Context, fn func() error) error {
	var err error
	for attempt := 1; attempt <= maxDeadlockRetries; attempt++ {
		err = fn()
		if err == nil || !isDeadlockError(err) {
			return err
		}
		if attempt == maxDeadlockRetries {
			return err
		}
		timer := time.NewTimer(time.Duration(attempt) * 10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return err
}
