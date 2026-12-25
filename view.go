// Package ada is Catena's runnable Mater host. Each View runs one Mater
// Projection backed by github.com/WillBeebe/mater/projection.FencedView while
// ObligationHost and live adapters manage durable external obligations.
package ada

import (
	"context"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/projection"
)

type projectionView[T any] interface {
	mater.Ada
	Approve(pin string)
	ApproveSilent(pin string)
	Revoke()
	Close() error
	AttachInvalidation(epoch func() uint64, detach func())
	Current() (T, bool)
	Published() <-chan struct{}
}

// View exposes only the lifecycle and a replaceable reading backed by
// github.com/WillBeebe/mater/projection.FencedView. Values returned by Current
// contain no mutable references into the host.
type View[T any] struct {
	mater.Ada
	inner projectionView[T]
}

// Approve replaces the desired version and invalidates the previous answer
// synchronously. Only the trusted host calls this. Empty revokes access. Repeat
// an approval to recheck a repaired source. Revoke before changing access.
// Post-Close calls are no-ops.
func (v *View[T]) Approve(pin string) {
	if v == nil || v.inner == nil {
		return
	}
	v.inner.Approve(pin)
}

// ApproveSilent updates the desired version and invalidates the previous answer
// synchronously without emitting a wake hint, allowing periodic reconciliation
// tests to verify missed-wake recovery. Post-Close calls are no-ops.
func (v *View[T]) ApproveSilent(pin string) {
	if v == nil || v.inner == nil {
		return
	}
	v.inner.ApproveSilent(pin)
}

// Revoke synchronously clears the desired version and cached publication without
// emitting a wake hint.
func (v *View[T]) Revoke() {
	if v == nil || v.inner == nil {
		return
	}
	v.inner.Revoke()
}

// Close permanently closes v, synchronously clears any cached publication and
// pin so future approvals are no-ops, and idempotently detaches any registered
// invalidation subscription outside view locks.
func (v *View[T]) Close() error {
	if v == nil || v.inner == nil {
		return nil
	}
	return v.inner.Close()
}

func (v *View[T]) attachInvalidation(epoch func() uint64, detach func()) {
	if v == nil || v.inner == nil {
		if detach != nil {
			detach()
		}
		return
	}
	v.inner.AttachInvalidation(epoch, detach)
}

// Current is a point-in-time read, not permission to transmit or reuse a copy.
func (v *View[T]) Current() (T, bool) {
	if v == nil || v.inner == nil {
		var zero T
		return zero, false
	}
	return v.inner.Current()
}

// Published coalesces local publication notices. Recheck Current after a hint.
func (v *View[T]) Published() <-chan struct{} {
	if v == nil || v.inner == nil {
		return nil
	}
	return v.inner.Published()
}

func newView[I, O any](scope mater.Scope, limits mater.Limits, load func(context.Context, string, mater.Limits) (I, int, error), decide func(I) (O, error)) (*View[O], error) {
	return newViewWithOptions(scope, limits, mater.Options{}, load, decide)
}

func newViewWithOptions[I, O any](scope mater.Scope, limits mater.Limits, opts mater.Options, load func(context.Context, string, mater.Limits) (I, int, error), decide func(I) (O, error)) (*View[O], error) {
	return newFencedView(scope, limits, projection.FencedOptions[O]{Mater: opts}, load, decide)
}

func newFencedView[I, O any](scope mater.Scope, limits mater.Limits, opts projection.FencedOptions[O], load func(context.Context, string, mater.Limits) (I, int, error), decide func(I) (O, error)) (*View[O], error) {
	pv, err := projection.NewFencedWithHooks(scope, limits, opts, load, decide)
	if err != nil {
		return nil, err
	}
	return &View[O]{Ada: pv.Ada, inner: pv}, nil
}
