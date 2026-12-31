package actor

import "context"

type leaseCheckKey struct{}

// WithLeaseCheck carries the caller's ownership check into multi-RPC Actor calls.
func WithLeaseCheck(ctx context.Context, check func(context.Context) error) context.Context {
	return context.WithValue(ctx, leaseCheckKey{}, check)
}

func CheckLease(ctx context.Context) error {
	if check, ok := ctx.Value(leaseCheckKey{}).(func(context.Context) error); ok {
		return check(ctx)
	}
	return nil
}
