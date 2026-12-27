// Package pgwirecas adapts github.com/WillBeebe/pgwire/cas.Store to
// github.com/WillBeebe/ada/adapters/self/sharedstore.CASStore.
//
// It lives in a nested Go module with zero replace directives so the root
// github.com/WillBeebe/ada module remains offline-testable without adding
// pgwire to ada/go.mod. Build and test via an external go.work referencing ada,
// pgwirecas, and pgwire.
package pgwirecas

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/WillBeebe/ada/adapters/self/sharedstore"
	"github.com/WillBeebe/pgwire/cas"
)

// Adapter bridges a real pgwire/cas.Store to sharedstore.CASStore with 1:1
// sentinel error mapping and defensive byte-slice copying.
type Adapter struct {
	inner cas.Store
}

var _ sharedstore.CASStore = (*Adapter)(nil)

// New wraps inner as a sharedstore.CASStore.
func New(inner cas.Store) (*Adapter, error) {
	if inner == nil {
		return nil, errors.New("pgwirecas: inner cas.Store must not be nil")
	}
	return &Adapter{inner: inner}, nil
}

// NewStore wraps inner and constructs a configured sharedstore.Store.
// FeatureFlags.SharedStore must be true (disabled by default).
func NewStore(inner cas.Store, cfg sharedstore.Config) (*sharedstore.Store, error) {
	a, err := New(inner)
	if err != nil {
		return nil, err
	}
	return sharedstore.New(a, cfg)
}

// Close closes the underlying cas.Store if it implements io.Closer.
func (a *Adapter) Close() error {
	if a == nil || a.inner == nil {
		return nil
	}
	if c, ok := a.inner.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

// Get retrieves key from the wrapped pgwire/cas.Store.
func (a *Adapter) Get(ctx context.Context, key string) (sharedstore.CASEntry, error) {
	if a == nil || a.inner == nil {
		return sharedstore.CASEntry{}, sharedstore.ErrClosed
	}
	e, err := a.inner.Get(ctx, key)
	if err != nil {
		return sharedstore.CASEntry{}, mapError(err)
	}
	return fromCASEntry(e), nil
}

// BatchGet retrieves all present keys from the wrapped pgwire/cas.Store.
// BatchGet is not a multi-key transaction.
func (a *Adapter) BatchGet(ctx context.Context, keys []string) (map[string]sharedstore.CASEntry, error) {
	if a == nil || a.inner == nil {
		return nil, sharedstore.ErrClosed
	}
	res, err := a.inner.BatchGet(ctx, keys)
	if err != nil {
		return nil, mapError(err)
	}
	out := make(map[string]sharedstore.CASEntry, len(res))
	for k, e := range res {
		out[k] = fromCASEntry(e)
	}
	return out, nil
}

// CompareAndSwap delegates an atomic fenced CAS transition to pgwire/cas.Store.
func (a *Adapter) CompareAndSwap(ctx context.Context, req sharedstore.CASRequest) (sharedstore.CASEntry, error) {
	if a == nil || a.inner == nil {
		return sharedstore.CASEntry{}, sharedstore.ErrClosed
	}
	e, err := a.inner.CompareAndSwap(ctx, cas.CASRequest{
		Key:             req.Key,
		ExpectedVersion: req.ExpectedVersion,
		Value:           cas.CloneBytes(req.Value),
		LeaseToken:      req.LeaseToken,
		FenceEpoch:      req.FenceEpoch,
	})
	if err != nil {
		return sharedstore.CASEntry{}, mapError(err)
	}
	return fromCASEntry(e), nil
}

// FenceLease atomically advances the monotonic fencing epoch and issues a new
// time-bounded lease via pgwire/cas.Store.
func (a *Adapter) FenceLease(ctx context.Context, req sharedstore.FenceRequest) (sharedstore.CASLease, error) {
	if a == nil || a.inner == nil {
		return sharedstore.CASLease{}, sharedstore.ErrClosed
	}
	l, err := a.inner.FenceLease(ctx, cas.FenceRequest{
		Key:      req.Key,
		Owner:    req.Owner,
		MinEpoch: req.MinEpoch,
		TTL:      req.TTL,
	})
	if err != nil {
		return sharedstore.CASLease{}, mapError(err)
	}
	return sharedstore.CASLease{
		Key:       l.Key,
		Owner:     l.Owner,
		Epoch:     l.Epoch,
		Token:     l.Token,
		ExpiresAt: l.ExpiresAt.UTC(),
	}, nil
}

func fromCASEntry(e cas.Entry) sharedstore.CASEntry {
	return sharedstore.CASEntry{
		Key:       e.Key,
		Value:     cas.CloneBytes(e.Value),
		Version:   e.Version,
		Epoch:     e.Epoch,
		UpdatedAt: e.UpdatedAt.UTC(),
	}
}

func mapError(err error) error {
	switch {
	case errors.Is(err, cas.ErrNotFound):
		return fmt.Errorf("%w: %w", sharedstore.ErrNotFound, err)
	case errors.Is(err, cas.ErrCASMismatch):
		return fmt.Errorf("%w: %w", sharedstore.ErrCASMismatch, err)
	case errors.Is(err, cas.ErrFenced):
		return fmt.Errorf("%w: %w", sharedstore.ErrFenced, err)
	case errors.Is(err, cas.ErrInvalidKey):
		return fmt.Errorf("%w: %w", sharedstore.ErrInvalidKey, err)
	case errors.Is(err, cas.ErrInvalidLease):
		return fmt.Errorf("%w: %w", sharedstore.ErrInvalidLease, err)
	case errors.Is(err, cas.ErrClosed):
		return fmt.Errorf("%w: %w", sharedstore.ErrClosed, err)
	default:
		// Preserve transport/deadline/unknown errors untouched so sharedstore
		// fails closed to outcome_uncertain on writes rather than retrying blindly.
		return err
	}
}
