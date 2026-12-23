// Package ada is Catena's runnable Mater host. Each View runs one Mater
// Projection backed by github.com/WillBeebe/mater/projection.View while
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
	Current() (T, bool)
	Published() <-chan struct{}
}

// View exposes only the lifecycle and a replaceable reading backed by
// github.com/WillBeebe/mater/projection.View. Values returned by Current
// contain no mutable references into the host.
type View[T any] struct {
	mater.Ada
	inner projectionView[T]
}

// Approve replaces the desired version and invalidates the previous answer
// synchronously. Only the trusted host calls this. Empty revokes access. Repeat
// an approval to recheck a repaired source. Revoke before changing access.
func (v *View[T]) Approve(pin string) {
	v.inner.Approve(pin)
}

// ApproveSilent updates the desired version and invalidates the previous answer
// synchronously without emitting a wake hint, allowing periodic reconciliation
// tests to verify missed-wake recovery.
func (v *View[T]) ApproveSilent(pin string) {
	v.inner.ApproveSilent(pin)
}

// Current is a point-in-time read, not permission to transmit or reuse a copy.
func (v *View[T]) Current() (T, bool) {
	return v.inner.Current()
}

// Published coalesces local publication notices. Recheck Current after a hint.
func (v *View[T]) Published() <-chan struct{} {
	return v.inner.Published()
}

func newView[I, O any](scope mater.Scope, limits mater.Limits, load func(context.Context, string, mater.Limits) (I, int, error), decide func(I) (O, error)) (*View[O], error) {
	return newViewWithOptions(scope, limits, mater.Options{}, load, decide)
}

func newViewWithOptions[I, O any](scope mater.Scope, limits mater.Limits, opts mater.Options, load func(context.Context, string, mater.Limits) (I, int, error), decide func(I) (O, error)) (*View[O], error) {
	pv, err := projection.NewWithOptions(scope, limits, opts, load, decide)
	if err != nil {
		return nil, err
	}
	return &View[O]{Ada: pv.Ada, inner: pv}, nil
}
