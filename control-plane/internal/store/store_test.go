package store

import (
	"context"
	"strings"
	"testing"
)

func TestInvalidConnectionStringDoesNotLeakCredentials(t *testing.T) {
	_, err := Open(context.Background(), "postgresql://user:never-log-this@localhost:invalid/database")
	if err == nil || strings.Contains(err.Error(), "never-log-this") || strings.Contains(err.Error(), "postgresql://") {
		t.Fatal("invalid DSN must fail without including credentials")
	}
}
