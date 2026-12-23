package store

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestIsRequestIDCollisionOnlyMatchesRequestKey(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "request key constraint", err: &pgconn.PgError{
			Code: "23505", ConstraintName: "requests_agent_key",
		}, want: true},
		{name: "request key detail without constraint name is ignored", err: &pgconn.PgError{
			Code: "23505", Detail: "Key (tenant_id, agent_id, request_id)=(t, a, r) already exists.",
		}, want: false},
		{name: "unrelated unique constraint", err: &pgconn.PgError{
			Code: "23505", ConstraintName: "agent_requests_parent_wait_uq",
			Detail: "Key (parent_wait_id)=(x) already exists.",
		}, want: false},
		{name: "unique violation without identifying detail", err: &pgconn.PgError{
			Code: "23505", Detail: "Key (harness_id)=(x) already exists.",
		}, want: false},
		{name: "check violation", err: &pgconn.PgError{
			Code: "23514", ConstraintName: "requests_subagent_shape",
		}, want: false},
		{name: "non pg error", err: errors.New("boom"), want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := isRequestIDCollision(test.err); got != test.want {
				t.Fatalf("isRequestIDCollision = %v, want %v", got, test.want)
			}
		})
	}
}
