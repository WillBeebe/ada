package ada

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/memory"
	"github.com/WillBeebe/mater/projection"
)

// SelfReadingViewConfig configures a revocable, audience-bound Mater FencedView
// over self.Reading backed by MemoryHost. Publish/Commit stay private to the
// composition root; callers receive only *View[self.Reading].
// NewSelfReadingView owns the single host invalidation subscription for Audience
// and invokes Reader.Invalidate synchronously on revocation; callers should not
// wire the same MemoryHost as Reader's InvalidationSource (avoiding double
// subscriptions).
type SelfReadingViewConfig struct {
	Audience      self.Audience
	Profile       self.ReadingProfile
	Reader        *self.SelfReader
	BindingForPin func(ctx context.Context, audience self.Audience, profile self.ReadingProfile, pin string, limits self.Limits) (self.ReadRequest, error)
	Limits        self.Limits
	Reconcile     time.Duration
	Yield         time.Duration
	Options       mater.Options
	OnGuard       func(mater.Guard)
	OnPublish     func(mater.Guard, self.Reading)
}

type preparedSelfPass struct {
	reading       self.Reading
	sourceEpoch   uint64
	pin           string
	matchedMemPin bool
	matchedGenID  bool
}

func matchApprovedPin(b self.ReadingBinding, pin string, matchedMemPin, matchedGenID bool) bool {
	if pin == "" || (!matchedMemPin && !matchedGenID) {
		return false
	}
	return (!matchedMemPin || b.MemoryPin == pin) && (!matchedGenID || b.GenerationID == pin)
}

func selfToMemoryAudience(a self.Audience) memory.Audience {
	return memory.Audience{
		Tenant:       a.Tenant,
		Subject:      a.Subject,
		Principal:    a.Principal,
		Conversation: a.Conversation,
		Purpose:      a.Purpose,
		Task:         a.Task,
	}
}

// NewSelfReadingView creates a Mater projection *View[self.Reading] bound to h,
// attaching exactly one scoped invalidation subscription via
// memory.RevocationObservable (or h's single fallback hub when the engine is
// not observable — never double-subscribing). Empty Task is accepted only when
// cfg.Profile allows taskless readings and never expands to all tasks.
// The subscription detaches idempotently on Close, Drain, and cancellation.
func (h *MemoryHost) NewSelfReadingView(cfg SelfReadingViewConfig) (*View[self.Reading], error) {
	if h == nil || h.engine == nil {
		return nil, errors.New("ada: nil memory host")
	}
	if cfg.Reader == nil || cfg.BindingForPin == nil {
		return nil, errors.New("ada: incomplete self reading view config")
	}
	if err := cfg.Audience.ValidateForProfile(cfg.Profile); err != nil {
		return nil, err
	}
	tenant, subject := h.engine.Identity()
	if !cfg.Audience.MatchesSubject(self.Subject{Tenant: tenant, ID: subject}) {
		return nil, self.NewNotVisibleError()
	}
	if err := cfg.Limits.Validate(); err != nil {
		return nil, err
	}
	if cfg.Limits.MaxBytes > self.MaxReadingBytes {
		return nil, self.NewError(self.DiagBudgetExceeded, "self reading view maxBytes exceeds MaxReadingBytes", self.ErrInvalid)
	}
	if cfg.Reconcile < 0 || cfg.Yield < 0 {
		return nil, self.NewError(self.DiagIncompatible, "self reading view reconcile and yield durations must be >= 0", self.ErrInvalid)
	}
	reconcile, yield := cfg.Reconcile, cfg.Yield
	if reconcile == 0 {
		reconcile = 30 * time.Second
	}
	if yield == 0 {
		yield = time.Millisecond
	}

	aud := cfg.Audience
	prof := cfg.Profile
	reader := cfg.Reader
	baseLimits := cfg.Limits
	scope := mater.Scope{
		Tenant:      aud.Tenant,
		Application: "sui-self-reading/" + string(prof),
		Kind:        mater.Projection,
		Subject:     aud.PartitionKey(),
	}
	mLimits := mater.Limits{
		MaxBytes:     baseLimits.MaxBytes,
		MaxItems:     baseLimits.MaxItems,
		PassTimeout:  baseLimits.PassTimeout,
		Reconcile:    reconcile,
		Yield:        yield,
		StaleRetries: baseLimits.StaleRetries,
	}

	var (
		subEp  atomic.Pointer[func() uint64]
		viewV  atomic.Pointer[View[self.Reading]]
		detOne sync.Once
	)
	readEpoch := func() uint64 {
		if fn := subEp.Load(); fn != nil && *fn != nil {
			return (*fn)()
		}
		return 0
	}

	load := func(ctx context.Context, pin string, passLimits mater.Limits) (preparedSelfPass, int, error) {
		if pin == "" {
			return preparedSelfPass{}, 0, errors.New("ada: empty self reading pin")
		}
		epBefore := readEpoch()
		eff := narrowSelfLimits(baseLimits, passLimits)
		req, err := cfg.BindingForPin(ctx, aud, prof, pin, eff)
		if err != nil {
			return preparedSelfPass{}, 0, err
		}
		if !req.Binding.Audience.Equal(aud) || req.Binding.Profile != prof {
			return preparedSelfPass{}, 0, self.NewNotVisibleError()
		}
		matchedMemPin := req.Binding.MemoryPin == pin
		matchedGenID := req.Binding.GenerationID == pin
		if !matchedMemPin && !matchedGenID {
			return preparedSelfPass{}, 0, self.NewError(self.DiagPinChanged, "binding does not match approved pin", self.ErrConflict)
		}
		if origRefresh := req.RefreshBinding; origRefresh != nil {
			req.RefreshBinding = func(rctx context.Context) (self.ReadingBinding, error) {
				next, rerr := origRefresh(rctx)
				if rerr != nil {
					return self.ReadingBinding{}, rerr
				}
				if !next.Audience.Equal(aud) || next.Profile != prof {
					return self.ReadingBinding{}, self.NewNotVisibleError()
				}
				if !matchApprovedPin(next, pin, matchedMemPin, matchedGenID) {
					return self.ReadingBinding{}, self.NewError(self.DiagPinChanged, "refreshed binding does not match approved pin", self.ErrConflict)
				}
				return next, nil
			}
		}
		req.Limits = eff
		prep, err := reader.ReadPrepared(ctx, req)
		if err != nil {
			return preparedSelfPass{}, 0, err
		}
		if !prep.Reading.Binding.Audience.Equal(aud) || prep.Reading.Binding.Profile != prof {
			return preparedSelfPass{}, 0, self.NewNotVisibleError()
		}
		if !matchApprovedPin(prep.Reading.Binding, pin, matchedMemPin, matchedGenID) {
			return preparedSelfPass{}, 0, self.NewError(self.DiagPinChanged, "returned binding does not match approved pin", self.ErrConflict)
		}
		if readEpoch() != epBefore {
			reader.Invalidate(aud)
			return preparedSelfPass{}, 0, self.NewError(self.DiagPinChanged, "invalidation epoch changed during load", self.ErrRevoked)
		}
		return preparedSelfPass{
			reading: prep.Reading.Clone(), sourceEpoch: epBefore,
			pin: pin, matchedMemPin: matchedMemPin, matchedGenID: matchedGenID,
		}, prep.Reading.ByteSize, nil
	}

	decide := func(in preparedSelfPass) (self.Reading, error) {
		if readEpoch() != in.sourceEpoch {
			return self.Reading{}, self.NewError(self.DiagPinChanged, "invalidation epoch changed before publish", self.ErrRevoked)
		}
		if !in.reading.Binding.Audience.Equal(aud) || in.reading.Binding.Profile != prof {
			return self.Reading{}, self.NewNotVisibleError()
		}
		if !matchApprovedPin(in.reading.Binding, in.pin, in.matchedMemPin, in.matchedGenID) {
			return self.Reading{}, self.NewError(self.DiagPinChanged, "decided binding does not match approved pin", self.ErrConflict)
		}
		if err := in.reading.Validate(); err != nil {
			return self.Reading{}, err
		}
		return in.reading.Clone(), nil
	}

	fopts := projection.FencedOptions[self.Reading]{
		Mater:   cfg.Options,
		OnGuard: cfg.OnGuard,
	}
	if cfg.OnPublish != nil {
		fopts.OnPublish = func(g mater.Guard, out self.Reading) {
			cfg.OnPublish(g, out.Clone())
		}
	}

	v, err := newFencedView(scope, mLimits, fopts, load, decide)
	if err != nil {
		return nil, err
	}
	viewV.Store(v)

	onInvalidate := func() {
		reader.Invalidate(aud)
		if cur := viewV.Load(); cur != nil {
			cur.Revoke()
		}
	}
	ep, rawDetach := h.subscribeInvalidation(selfToMemoryAudience(aud), onInvalidate)
	if ep != nil {
		subEp.Store(&ep)
	}
	detach := func() {
		detOne.Do(func() {
			reader.Invalidate(aud)
			if rawDetach != nil {
				rawDetach()
			}
		})
	}
	v.attachInvalidation(readEpoch, detach)
	return v, nil
}

// AdmitSelfReading reads the current point-in-time Reading from v and runs it
// through reader's synchronized AdmitOutput gate before calling emit.
func AdmitSelfReading(ctx context.Context, v *View[self.Reading], reader *self.SelfReader, req self.AdmitRequest, emit func(self.Reading, []byte) error) error {
	if v == nil || reader == nil {
		return self.NewError(self.DiagUnavailable, "nil self reading view or reader", self.ErrUnavailable)
	}
	cur, ok := v.Current()
	if !ok {
		return self.NewNotVisibleError()
	}
	return reader.AdmitOutput(ctx, cur.Clone(), req, emit)
}

func narrowSelfLimits(base self.Limits, pass mater.Limits) self.Limits {
	out := base
	if pass.MaxBytes > 0 && pass.MaxBytes < out.MaxBytes {
		out.MaxBytes = pass.MaxBytes
	}
	if pass.MaxItems > 0 && pass.MaxItems < out.MaxItems {
		out.MaxItems = pass.MaxItems
	}
	if pass.PassTimeout > 0 && pass.PassTimeout < out.PassTimeout {
		out.PassTimeout = pass.PassTimeout
	}
	if pass.StaleRetries >= 0 && pass.StaleRetries < out.StaleRetries {
		out.StaleRetries = pass.StaleRetries
	}
	return out
}
