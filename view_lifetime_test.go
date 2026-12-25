package ada

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/contracttest"
	"github.com/WillBeebe/mater/durable"
	"github.com/WillBeebe/mater/memory"
	"github.com/WillBeebe/mater/projection"
)

func toADAAudience(a memory.Audience) Audience {
	return Audience{
		Tenant:       a.Tenant,
		Subject:      a.Subject,
		Principal:    a.Principal,
		Conversation: a.Conversation,
		Purpose:      a.Purpose,
		Task:         a.Task,
	}
}

func TestAdaViewAndHostProjectionInvalidationConformance(t *testing.T) {
	makeHooksFencedView := func(
		t *testing.T,
		scope mater.Scope,
		hooks contracttest.ProjectionInvalidationHooks,
		loadFn func(context.Context, string) (adaProjVal, int, error),
	) *View[adaProjVal] {
		t.Helper()
		blockCall := hooks.BlockLoadCall
		if blockCall <= 0 && hooks.BlockLoadOnce != nil {
			blockCall = 1
		}
		var loadCalls, guardCalls, passCount atomic.Int32
		load := func(ctx context.Context, pin string, _ mater.Limits) (adaProjVal, int, error) {
			call := int(loadCalls.Add(1))
			if hooks.OnLoad != nil {
				hooks.OnLoad(pin, call)
			}
			pause := func() error {
				if hooks.BlockLoadOnce != nil && call == blockCall {
					if hooks.LoadOnceReady != nil {
						select {
						case hooks.LoadOnceReady <- struct{}{}:
						default:
						}
					}
					select {
					case <-hooks.BlockLoadOnce:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			}
			if hooks.BlockBeforeRead {
				if err := pause(); err != nil {
					return adaProjVal{}, 0, err
				}
			}
			if err := hooks.LoadErrPins[pin]; err != nil {
				return adaProjVal{}, 0, err
			}
			val, size, err := loadFn(ctx, pin)
			if err != nil {
				return adaProjVal{}, 0, err
			}
			if hooks.DynamicPinValue != nil {
				if dv, ok := hooks.DynamicPinValue(pin, call); ok {
					val.value, val.unavailable = dv, false
				}
			}
			if ov, hasOv := hooks.OversizePins[pin]; hasOv {
				size = ov
			}
			if !hooks.BlockBeforeRead {
				if err := pause(); err != nil {
					return adaProjVal{}, 0, err
				}
			}
			return val, size, nil
		}
		decide := func(in adaProjVal) (adaProjVal, error) {
			p := int(passCount.Add(1))
			if hooks.OnCompute != nil {
				hooks.OnCompute(in.pin, p)
			}
			if err := hooks.DecideErrPins[in.pin]; err != nil {
				return adaProjVal{}, err
			}
			if in.unavailable {
				return adaProjVal{pin: in.pin, unavailable: true}, nil
			}
			return in, nil
		}
		fopts := projection.FencedOptions[adaProjVal]{
			Mater: mater.Options{Clock: hooks.Clock, OnTransition: hooks.OnTransition},
		}
		if hooks.OnPassGuard != nil {
			fopts.OnGuard = func(g mater.Guard) {
				hooks.OnPassGuard(contracttest.PassGuardEvent{Pin: g.Version, Call: int(guardCalls.Add(1)), Guard: g})
			}
		}
		if hooks.OnPublish != nil {
			fopts.OnPublish = func(g mater.Guard, out adaProjVal) {
				hooks.OnPublish(contracttest.PublishEvent{Pin: out.pin, Value: out.value, Unavailable: out.unavailable, Guard: g})
			}
		}
		v, err := newFencedView(scope, hooks.Limits, fopts, load, decide)
		if err != nil {
			t.Fatalf("newFencedView: %v", err)
		}
		return v
	}

	newStandalone := func(t *testing.T, hooks contracttest.ProjectionInvalidationHooks) contracttest.InvalidationView {
		t.Helper()
		scope := mater.Scope{Tenant: "ada-conformance", Application: "ada-fenced", Subject: "standalone", Kind: mater.Projection}
		v := makeHooksFencedView(t, scope, hooks, func(_ context.Context, pin string) (adaProjVal, int, error) {
			val, ok := hooks.ValidPins[pin]
			damaged := hooks.DamagedPins[pin]
			return adaProjVal{pin: pin, value: val, unavailable: damaged || !ok}, len(pin) + len(val), nil
		})
		return &adaProjectionAdapter{View: v}
	}

	for _, mode := range []string{"InMemory", "FileStore"} {
		t.Run(mode, func(t *testing.T) {
			newEngineFixture := func(t *testing.T, defaultScope memory.Audience, hooks contracttest.ProjectionInvalidationHooks) contracttest.EngineInvalidationFixture {
				t.Helper()
				var host *MemoryHost
				var err error
				if mode == "FileStore" {
					host, err = OpenMemoryHost(t.TempDir(), defaultScope.Tenant, defaultScope.Subject)
				} else {
					host, err = NewMemoryHost(defaultScope.Tenant, defaultScope.Subject)
				}
				if err != nil {
					t.Fatalf("create MemoryHost(%s): %v", mode, err)
				}
				attach := func(t *testing.T, aud memory.Audience, vhooks contracttest.ProjectionInvalidationHooks) contracttest.InvalidationView {
					t.Helper()
					scope := mater.Scope{
						Tenant:      aud.Tenant,
						Application: "ada-host-invalidation",
						Subject:     aud.Subject + ":" + aud.Principal + ":" + aud.Conversation + ":" + aud.Purpose,
						Kind:        mater.Projection,
					}
					v := makeHooksFencedView(t, scope, vhooks, func(_ context.Context, pin string) (adaProjVal, int, error) {
						wake, werr := host.FirstWake(toADAAudience(aud), pin, memory.FirstWakeOptions{})
						if werr != nil {
							return adaProjVal{}, 0, werr
						}
						val := wake.Checkpoint
						if wake.Claim != "" {
							val = wake.Claim
						}
						return adaProjVal{pin: pin, value: val}, len(pin) + len(val), nil
					})
					attachHostInvalidation(host, toADAAudience(aud), v)
					return &adaProjectionAdapter{View: v}
				}
				return contracttest.EngineInvalidationFixture{
					Engine:            host.Engine(),
					View:              attach(t, defaultScope, hooks),
					Revoke:            host.Engine().Revoke,
					AttachView:        attach,
					SubscribeObserver: host.subscribeInvalidation,
					AttachedCount:     host.invalidationSubscriberCount,
				}
			}

			contracttest.ProjectionInvalidation(t, contracttest.ProjectionInvalidationHarness{
				NewView:          newStandalone,
				NewEngineFixture: newEngineFixture,
			})
		})
	}
}

func startPublishedReadingView(t *testing.T, host *MemoryHost, aud Audience, pin string, wantBuild int) (*View[Reading], func()) {
	t.Helper()
	longLimits := mater.Limits{
		MaxItems: 16, MaxBytes: 8192, PassTimeout: time.Second,
		Reconcile: time.Hour, Yield: time.Millisecond, StaleRetries: 1,
	}
	v, err := host.NewReadingView(aud, longLimits)
	if err != nil {
		t.Fatalf("NewReadingView: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	runErr := make(chan error, 1)
	go func() { runErr <- v.Run(ctx) }()
	v.Approve(pin)
	select {
	case <-v.Published():
	case err := <-runErr:
		cancel()
		t.Fatalf("view Run exited early: %v", err)
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatalf("timed out waiting for view publish (%+v)", aud)
	}
	got, ok := v.Current()
	if !ok || got.Build != wantBuild {
		cancel()
		<-runErr
		t.Fatalf("unexpected published reading: ok=%v got=%+v wantBuild=%d", ok, got, wantBuild)
	}
	var stopOnce sync.Once
	stop := func() {
		stopOnce.Do(func() {
			defer cancel()
			if err := v.Drain(t.Context()); err != nil {
				t.Fatalf("Drain: %v", err)
			}
			if err := <-runErr; err != nil {
				t.Fatalf("Run: %v", err)
			}
		})
	}
	return v, stop
}

func TestAdaMemoryHostDirectEngineRevokeAndScopeIsolation(t *testing.T) {
	for _, mode := range []string{"InMemory", "FileStore"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			var host *MemoryHost
			var err error
			if mode == "FileStore" {
				host, err = OpenMemoryHost(t.TempDir(), "demo", "ada")
			} else {
				host, err = NewMemoryHost("demo", "ada")
			}
			if err != nil {
				t.Fatal(err)
			}
			audA, gen, err := SeedDemoReleaseMemory(ctx, host, true)
			if err != nil {
				t.Fatalf("SeedDemoReleaseMemory: %v", err)
			}
			// Seed an isolated second principal (bob) so scoped revocation isolates A vs B.
			audB := Audience{
				Tenant: audA.Tenant, Subject: audA.Subject, Principal: "bob",
				Conversation: "private", Purpose: "local-review", Task: "review-2",
			}
			now := gen.CreatedAt
			entryB := memory.SourceEntry{SourceID: "bob-journal", Placement: "seat-b", Lineage: "lin-bob", Role: memory.RolePrimary, Writer: "editor-b", Required: true}
			manB := memory.SourceManifest{ManifestID: "man-ab", Tenant: audA.Tenant, Subject: audA.Subject, PolicyRevision: "policy-v2", CreatedAt: now, Sources: []memory.SourceEntry{
				{SourceID: "release-journal", Placement: "seat-a", Lineage: "lin-release-journal", Role: memory.RolePrimary, Writer: "editor", Required: true},
				entryB,
			}}
			genAB, err := host.BuildGeneration(ctx, manB, map[string]memory.PagedSource{
				memory.SourceKey("release-journal", "seat-a"): memory.NewStaticSource(
					memory.SourceRecord{
						SourceID: "release-journal", Placement: "seat-a", Lineage: "lin-release-journal", Role: memory.RolePrimary,
						RecordKey: "rk-a", LogicalID: "log-a", Version: 1, Seq: 1, Status: memory.RecordClosed,
						Tenant: audA.Tenant, Subject: audA.Subject, Principal: audA.Principal, Conversation: audA.Conversation,
						Purpose: audA.Purpose, Task: audA.Task, Author: "editor", Attribution: memory.AttributionSelf,
						Body: "alice release", ClaimRef: "amendment", Build: 18, EventTime: now, RecordedTime: now,
					},
				),
				memory.SourceKey(entryB.SourceID, entryB.Placement): memory.NewStaticSource(
					memory.SourceRecord{
						SourceID: entryB.SourceID, Placement: entryB.Placement, Lineage: entryB.Lineage, Role: memory.RolePrimary,
						RecordKey: "rk-b", LogicalID: "log-b", Version: 1, Seq: 2, Status: memory.RecordClosed,
						Tenant: audB.Tenant, Subject: audB.Subject, Principal: audB.Principal, Conversation: audB.Conversation,
						Purpose: audB.Purpose, Task: audB.Task, Author: "editor-b", Attribution: memory.AttributionSelf,
						Body: "bob release", ClaimRef: "claim-b", Build: 19, EventTime: now, RecordedTime: now,
					},
				),
			}, memory.BuildOptions{AutoActivate: true, Now: now})
			if err != nil {
				t.Fatalf("BuildGeneration: %v", err)
			}

			viewA, stopA := startPublishedReadingView(t, host, audA, genAB.Pin, 18)
			defer stopA()
			viewB, stopB := startPublishedReadingView(t, host, audB, genAB.Pin, 19)
			defer stopB()
			if got := host.invalidationSubscriberCount(); got != 2 {
				t.Fatalf("subscriber count = %d, want 2", got)
			}

			// Direct Engine().Revoke scoped to operator invalidates viewA synchronously before return while isolating viewB.
			if err := host.Engine().Revoke(memory.Revocation{
				ID: "direct-rev-op", Tenant: audA.Tenant, Subject: audA.Subject, Principal: audA.Principal,
			}); err != nil {
				t.Fatalf("direct Engine.Revoke: %v", err)
			}
			if _, ok := viewA.Current(); ok {
				t.Fatal("viewA stayed published after direct Engine().Revoke")
			}
			if rb, ok := viewB.Current(); !ok || rb.Build != 19 {
				t.Fatalf("viewB should remain isolated and published: ok=%v rb=%+v", ok, rb)
			}

			// Wildcard revocation through Engine().Revoke invalidates viewB too.
			if err := host.Engine().Revoke(memory.Revocation{
				ID: "direct-rev-all", Tenant: audB.Tenant, Subject: audB.Subject, AccessLabel: "nonexistent",
			}); err != nil {
				t.Fatalf("direct Engine.Revoke wildcard: %v", err)
			}
			if _, ok := viewB.Current(); ok {
				t.Fatal("viewB stayed published after wildcard Engine().Revoke")
			}

			stopA()
			stopB()
			if got := host.invalidationSubscriberCount(); got != 0 {
				t.Fatalf("subscriber count after Stop/Drain = %d, want 0", got)
			}
		})
	}
}

type blockingFaultEngine struct {
	memory.Engine
	loadReady   chan struct{}
	releaseLoad chan struct{}
	onRevokeErr error
	blockOnce   atomic.Bool
}

func (b *blockingFaultEngine) RevocationEpoch() uint64 {
	return b.Engine.(memory.RevocationObservable).RevocationEpoch()
}

func (b *blockingFaultEngine) SubscribeRevocation(scope memory.Audience, onInvalidate func()) (func() uint64, func()) {
	return b.Engine.(memory.RevocationObservable).SubscribeRevocation(scope, onInvalidate)
}

func (b *blockingFaultEngine) RevocationSubscriberCount() int {
	return b.Engine.(interface{ RevocationSubscriberCount() int }).RevocationSubscriberCount()
}

func (b *blockingFaultEngine) FirstWake(a memory.Audience, pin string, opts memory.FirstWakeOptions) (memory.FirstWakeReading, error) {
	fw, err := b.Engine.FirstWake(a, pin, opts)
	if err == nil && b.blockOnce.CompareAndSwap(true, false) {
		close(b.loadReady)
		<-b.releaseLoad
	}
	return fw, err
}

func (b *blockingFaultEngine) Revoke(rev memory.Revocation) error {
	if b.onRevokeErr != nil {
		return b.onRevokeErr
	}
	return b.Engine.Revoke(rev)
}

type customNonObservableEngine struct {
	inner     memory.Engine
	failErr   error
	mutateErr bool
}

func (c *customNonObservableEngine) Identity() (string, string) { return c.inner.Identity() }
func (c *customNonObservableEngine) PolicyRevision() string     { return c.inner.PolicyRevision() }
func (c *customNonObservableEngine) CurrentPin() (string, bool) { return c.inner.CurrentPin() }
func (c *customNonObservableEngine) ActiveGeneration() (memory.Generation, bool) {
	return c.inner.ActiveGeneration()
}
func (c *customNonObservableEngine) GenerationByID(id string) (memory.Generation, bool) {
	return c.inner.GenerationByID(id)
}
func (c *customNonObservableEngine) BuildGeneration(ctx context.Context, m memory.SourceManifest, s map[string]memory.PagedSource, o memory.BuildOptions) (memory.Generation, error) {
	return c.inner.BuildGeneration(ctx, m, s, o)
}
func (c *customNonObservableEngine) ActivateGeneration(ctx context.Context, g, p string) (memory.Generation, error) {
	return c.inner.ActivateGeneration(ctx, g, p)
}
func (c *customNonObservableEngine) RollbackGeneration(ctx context.Context, g string) (memory.Generation, error) {
	return c.inner.RollbackGeneration(ctx, g)
}
func (c *customNonObservableEngine) UpdateLedger(l memory.Ledger) error {
	return c.inner.UpdateLedger(l)
}
func (c *customNonObservableEngine) Ledger() (memory.Ledger, bool) { return c.inner.Ledger() }
func (c *customNonObservableEngine) QueryEvidence(a memory.Audience, p string) ([]memory.Evidence, error) {
	return c.inner.QueryEvidence(a, p)
}
func (c *customNonObservableEngine) QueryEpisodes(a memory.Audience, p string) ([]memory.Episode, error) {
	return c.inner.QueryEpisodes(a, p)
}
func (c *customNonObservableEngine) QueryRelationships(a memory.Audience, p string) ([]memory.Relationship, error) {
	return c.inner.QueryRelationships(a, p)
}
func (c *customNonObservableEngine) FirstWake(a memory.Audience, p string, o memory.FirstWakeOptions) (memory.FirstWakeReading, error) {
	return c.inner.FirstWake(a, p, o)
}
func (c *customNonObservableEngine) PutDerivedSummary(s memory.DerivedSummary) error {
	return c.inner.PutDerivedSummary(s)
}
func (c *customNonObservableEngine) GetDerivedSummary(a memory.Audience, k, p string) (memory.DerivedSummary, bool, error) {
	return c.inner.GetDerivedSummary(a, k, p)
}
func (c *customNonObservableEngine) Revocations() []memory.Revocation { return c.inner.Revocations() }
func (c *customNonObservableEngine) RecordForecast(f memory.AdvisoryForecast) error {
	return c.inner.RecordForecast(f)
}
func (c *customNonObservableEngine) Forecasts(d string) ([]memory.AdvisoryForecast, error) {
	return c.inner.Forecasts(d)
}
func (c *customNonObservableEngine) Revoke(rev memory.Revocation) error {
	if c.failErr != nil {
		if c.mutateErr {
			_ = c.inner.Revoke(rev)
		}
		return c.failErr
	}
	return c.inner.Revoke(rev)
}

func TestAdaMemoryHostFailedPersistenceFailClosed(t *testing.T) {
	t.Run("FileStore_post_mutation_persistence_fault_invalidates_fail_closed", func(t *testing.T) {
		ctx := t.Context()
		for _, caller := range []string{"host_Revoke", "direct_Engine_Revoke"} {
			t.Run(caller, func(t *testing.T) {
				dir := t.TempDir()
				host, err := OpenMemoryHost(dir, "demo", "ada")
				if err != nil {
					t.Fatal(err)
				}
				aud, gen, err := SeedDemoReleaseMemory(ctx, host, true)
				if err != nil {
					t.Fatal(err)
				}
				view, stop := startPublishedReadingView(t, host, aud, gen.Pin, 18)
				defer stop()

				// Block summaries.json replacement with a directory so FileStore.Revoke
				// commits in-memory revocation and fails persistence with ErrPathViolation.
				sumPath := filepath.Join(dir, "summaries.json")
				_ = os.RemoveAll(sumPath)
				if err := os.MkdirAll(sumPath, 0o700); err != nil {
					t.Fatal(err)
				}
				rev := memory.Revocation{ID: "rev-sum-fail-" + caller, Tenant: "demo", Subject: "ada", SourceID: "release-journal"}
				if caller == "host_Revoke" {
					err = host.Revoke(rev)
				} else {
					err = host.Engine().Revoke(rev)
				}
				if !errors.Is(err, memory.ErrPathViolation) {
					t.Fatalf("Revoke err=%v, want ErrPathViolation", err)
				}
				if _, ok := view.Current(); ok {
					t.Fatal("view remained published after post-mutation persistence failure (fail-open leak)")
				}

				_ = os.RemoveAll(sumPath)
				reopened, rerr := OpenMemoryHost(dir, "demo", "ada")
				if rerr != nil {
					t.Fatal(rerr)
				}
				if len(reopened.Engine().Revocations()) != 1 || reopened.Engine().Revocations()[0].ID != rev.ID {
					t.Fatalf("reopened revocations=%+v, want [%s]", reopened.Engine().Revocations(), rev.ID)
				}
			})
		}
	})

	t.Run("FileStore_pre_rename_NotReplaced_preserves_view", func(t *testing.T) {
		ctx := t.Context()
		dir := t.TempDir()
		host, err := OpenMemoryHost(dir, "demo", "ada")
		if err != nil {
			t.Fatal(err)
		}
		aud, gen, err := SeedDemoReleaseMemory(ctx, host, true)
		if err != nil {
			t.Fatal(err)
		}
		view, stop := startPublishedReadingView(t, host, aud, gen.Pin, 18)
		defer stop()

		// Block revocations.pending.json pre-rename before any in-memory or disk mutation.
		pendPath := filepath.Join(dir, "revocations.pending.json")
		if err := os.MkdirAll(pendPath, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := host.Revoke(memory.Revocation{ID: "rev-blocked", Tenant: "demo", Subject: "ada", SourceID: "release-journal"}); !errors.Is(err, memory.ErrPathViolation) {
			t.Fatalf("expected ErrPathViolation, got %v", err)
		}
		if r, ok := view.Current(); !ok || r.Build != 18 {
			t.Fatalf("healthy view invalidated on pre-rename error: ok=%v r=%+v", ok, r)
		}
	})

	t.Run("custom_non_observable_engine_fallback_hub_fail_closed", func(t *testing.T) {
		ctx := t.Context()
		st, err := memory.NewStore("demo", "ada")
		if err != nil {
			t.Fatal(err)
		}
		wrap := &customNonObservableEngine{inner: st}
		host, err := newMemoryHostWithEngine(wrap, "")
		if err != nil {
			t.Fatal(err)
		}
		aud, gen, err := SeedDemoReleaseMemory(ctx, host, true)
		if err != nil {
			t.Fatal(err)
		}
		view, stop := startPublishedReadingView(t, host, aud, gen.Pin, 18)
		defer stop()
		if got := host.invalidationSubscriberCount(); got != 1 {
			t.Fatalf("fallback hub subscriber count = %d, want 1", got)
		}

		// Validation / NotReplaced errors leave healthy view untouched.
		wrap.failErr = memory.ErrAudienceMismatch
		if err := host.Revoke(memory.Revocation{ID: "rev-bad", Tenant: "demo", Subject: "ada"}); !errors.Is(err, memory.ErrAudienceMismatch) {
			t.Fatalf("got %v, want ErrAudienceMismatch", err)
		}
		if _, ok := view.Current(); !ok {
			t.Fatal("view invalidated on validation error")
		}
		wrap.failErr = &durable.Error{Outcome: durable.OutcomeNotReplaced, Phase: durable.PhaseRename, Err: errors.New("pre-rename")}
		if err := host.Revoke(memory.Revocation{ID: "rev-notrepl", Tenant: "demo", Subject: "ada", SourceID: "release-journal"}); !durable.IsNotReplaced(err) {
			t.Fatalf("got %v, want IsNotReplaced", err)
		}
		if _, ok := view.Current(); !ok {
			t.Fatal("view invalidated on confirmed NotReplaced error")
		}

		// Ambiguous / post-mutation persistence error MUST fail closed on fallback hub!
		persistErr := errors.New("disk summary sync failed")
		wrap.failErr = persistErr
		wrap.mutateErr = true
		err = host.Revoke(memory.Revocation{ID: "rev-fail-closed", Tenant: "demo", Subject: "ada", SourceID: "release-journal"})
		if !errors.Is(err, persistErr) {
			t.Fatalf("got %v, want %v", err, persistErr)
		}
		if _, ok := view.Current(); ok {
			t.Fatal("fallback hub failed open after persistence error")
		}

		stop()
		if got := host.invalidationSubscriberCount(); got != 0 {
			t.Fatalf("fallback hub count after Drain = %d, want 0", got)
		}
	})
}

//go:noinline
func attachAndCloseOnce(host *MemoryHost, aud Audience, pin string, limits mater.Limits) (weak.Pointer[View[Reading]], error) {
	v, err := host.NewReadingView(aud, limits)
	if err != nil {
		return weak.Pointer[View[Reading]]{}, err
	}
	v.ApproveSilent(pin)
	wp := weak.Make(v)
	if err := v.Close(); err != nil {
		return wp, err
	}
	// Double Close is idempotent.
	if err := v.Close(); err != nil {
		return wp, err
	}
	// Post-Close Approve must remain a no-op and stay closed.
	v.Approve(pin)
	if _, ok := v.Current(); ok {
		return wp, errors.New("closed view reported Current() == true")
	}
	return wp, nil
}

//go:noinline
func runAndDrainOnce(ctx context.Context, host *MemoryHost, aud Audience, pin string, limits mater.Limits) (weak.Pointer[View[Reading]], error) {
	v, err := host.NewReadingView(aud, limits)
	if err != nil {
		return weak.Pointer[View[Reading]]{}, err
	}
	runCtx, cancel := context.WithCancel(ctx)
	runErr := make(chan error, 1)
	go func() { runErr <- v.Run(runCtx) }()
	v.Approve(pin)
	select {
	case <-v.Published():
	case err := <-runErr:
		cancel()
		return weak.Pointer[View[Reading]]{}, fmt.Errorf("Run exited early: %w", err)
	case <-time.After(3 * time.Second):
		cancel()
		return weak.Pointer[View[Reading]]{}, errors.New("timed out waiting for Published")
	}
	if _, ok := v.Current(); !ok {
		cancel()
		<-runErr
		return weak.Pointer[View[Reading]]{}, errors.New("Current() false after Published")
	}
	if err := v.Drain(ctx); err != nil {
		cancel()
		return weak.Pointer[View[Reading]]{}, err
	}
	cancel()
	if err := <-runErr; err != nil {
		return weak.Pointer[View[Reading]]{}, err
	}
	return weak.Make(v), nil
}

func TestAdaMemoryHostViewLifetime10000CyclesAndNoLeaks(t *testing.T) {
	ctx := t.Context()
	host, err := NewMemoryHost("demo", "ada")
	if err != nil {
		t.Fatal(err)
	}
	aud, gen, err := SeedDemoReleaseMemory(ctx, host, true)
	if err != nil {
		t.Fatal(err)
	}
	viewLimits := mater.Limits{
		MaxItems: 16, MaxBytes: 8192, PassTimeout: time.Second,
		Reconcile: time.Hour, Yield: time.Millisecond, StaleRetries: 1,
	}

	const totalCycles = 10000
	ptrs := make([]weak.Pointer[View[Reading]], 0, totalCycles)
	for i := range totalCycles {
		wp, aerr := attachAndCloseOnce(host, aud, gen.Pin, viewLimits)
		if aerr != nil {
			t.Fatalf("cycle %d: %v", i, aerr)
		}
		ptrs = append(ptrs, wp)
		if cnt := host.invalidationSubscriberCount(); cnt != 0 {
			t.Fatalf("cycle %d leaked subscription: count=%d, want 0", i, cnt)
		}
	}

	// Verify 0 retained views under GC (keep a nil last-element scrub to ensure zero stack retention).
	runtime.GC()
	runtime.GC()
	retained := 0
	for _, wp := range ptrs {
		if wp.Value() != nil {
			retained++
		}
	}
	if retained != 0 {
		t.Fatalf("retained %d/%d closed View[Reading] instances after GC, want 0", retained, totalCycles)
	}

	// Started views detaching via Drain/StateStopped (without explicit Close) must also release 100%.
	const startedCycles = 200
	startedPtrs := make([]weak.Pointer[View[Reading]], 0, startedCycles)
	for i := range startedCycles {
		wp, rerr := runAndDrainOnce(ctx, host, aud, gen.Pin, viewLimits)
		if rerr != nil {
			t.Fatalf("started cycle %d: %v", i, rerr)
		}
		startedPtrs = append(startedPtrs, wp)
		if cnt := host.invalidationSubscriberCount(); cnt != 0 {
			t.Fatalf("started cycle %d leaked subscription on Drain: count=%d", i, cnt)
		}
	}
	runtime.GC()
	runtime.GC()
	for i, wp := range startedPtrs {
		if wp.Value() != nil {
			t.Fatalf("drained View[Reading] %d still retained after GC", i)
		}
	}
}

func TestAdaViewNoStalePublishMidLoadUnderRace(t *testing.T) {
	t.Run("mid_load_direct_Engine_Revoke_prevents_stale_publish", func(t *testing.T) {
		st, err := memory.NewStore("demo", "ada")
		if err != nil {
			t.Fatal(err)
		}
		eng := &blockingFaultEngine{
			Engine:      st,
			loadReady:   make(chan struct{}),
			releaseLoad: make(chan struct{}),
		}
		host, err := newMemoryHostWithEngine(eng, "")
		if err != nil {
			t.Fatal(err)
		}
		aud, gen, err := SeedDemoReleaseMemory(t.Context(), host, true)
		if err != nil {
			t.Fatal(err)
		}

		var pubCount atomic.Int32
		fopts := projection.FencedOptions[Reading]{
			OnPublish: func(mater.Guard, Reading) {
				pubCount.Add(1)
			},
		}
		longLimits := mater.Limits{
			MaxItems: 16, MaxBytes: 8192, PassTimeout: 2 * time.Second,
			Reconcile: time.Hour, Yield: time.Millisecond, StaleRetries: 1,
		}
		scope := releaseReadingScope(aud, "release-reading-fenced")
		memAud := aud.ToMemoryAudience()
		view, err := newFencedView(scope, longLimits, fopts, func(_ context.Context, pin string, l mater.Limits) (memory.FirstWakeReading, int, error) {
			fw, werr := eng.FirstWake(memAud, pin, memory.FirstWakeOptions{MaxBytes: l.MaxBytes, MaxItems: l.MaxItems})
			return fw, 64, werr
		}, func(fw memory.FirstWakeReading) (Reading, error) {
			return Reading{
				Pin: fw.Pin, Checkpoint: fw.Checkpoint, Build: fw.Build, Claim: fw.Claim, Author: fw.Author,
				Acceptance: fw.Acceptance, AcceptanceRef: fw.AcceptanceRef, Review: fw.Review, ReviewRef: fw.ReviewRef,
			}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		attachHostInvalidation(host, aud, view)

		eng.blockOnce.Store(true)
		runCtx, cancel := context.WithCancel(t.Context())
		runErr := make(chan error, 1)
		go func() { runErr <- view.Run(runCtx) }()
		view.Approve(gen.Pin)

		select {
		case <-eng.loadReady:
		case err := <-runErr:
			cancel()
			t.Fatalf("Run exited before FirstWake block: %v", err)
		case <-time.After(3 * time.Second):
			cancel()
			t.Fatal("timed out waiting for mid-load barrier")
		}

		// Direct Engine().Revoke runs while pre-revoke FirstWake payload is in flight.
		if err := host.Engine().Revoke(memory.Revocation{
			ID: "mid-load-rev", Tenant: "demo", Subject: "ada", SourceID: "release-journal",
		}); err != nil {
			cancel()
			close(eng.releaseLoad)
			t.Fatalf("direct Engine.Revoke: %v", err)
		}
		close(eng.releaseLoad)

		if err := view.Drain(t.Context()); err != nil {
			cancel()
			t.Fatalf("Drain: %v", err)
		}
		cancel()
		if err := <-runErr; err != nil {
			t.Fatalf("Run: %v", err)
		}
		if pubCount.Load() != 0 {
			t.Fatalf("stale pre-revoke payload published (%d times)", pubCount.Load())
		}
		if _, ok := view.Current(); ok {
			t.Fatal("view.Current() returned true after mid-load revocation")
		}
		if got := host.invalidationSubscriberCount(); got != 0 {
			t.Fatalf("subscriber count after Drain = %d, want 0", got)
		}
	})

	t.Run("concurrent_attach_publish_revoke_close_race", func(t *testing.T) {
		ctx := t.Context()
		host, err := NewMemoryHost("demo", "ada")
		if err != nil {
			t.Fatal(err)
		}
		aud, gen, err := SeedDemoReleaseMemory(ctx, host, true)
		if err != nil {
			t.Fatal(err)
		}
		shortLimits := mater.Limits{
			MaxItems: 16, MaxBytes: 8192, PassTimeout: time.Second,
			Reconcile: time.Hour, Yield: time.Millisecond, StaleRetries: 1,
		}

		// Long-lived cohort of running views observed via OnPublish and kept alive across
		// concurrent stress + synchronized matching revocation.
		const cohortSize = 4
		var postRevoke atomic.Bool
		var stalePubAfterRevoke atomic.Int32
		cohortViews := make([]*View[Reading], cohortSize)
		cohortCancels := make([]context.CancelFunc, cohortSize)
		cohortErrs := make([]chan error, cohortSize)
		scope := releaseReadingScope(aud, "release-reading-cohort")
		for i := range cohortSize {
			cv, verr := newFencedView(scope, shortLimits, projection.FencedOptions[Reading]{
				OnPublish: func(mater.Guard, Reading) {
					if postRevoke.Load() {
						stalePubAfterRevoke.Add(1)
					}
				},
			}, func(_ context.Context, pin string, l mater.Limits) (memory.FirstWakeReading, int, error) {
				fw, werr := host.FirstWake(aud, pin, memory.FirstWakeOptions{MaxBytes: l.MaxBytes, MaxItems: l.MaxItems})
				if werr != nil {
					return memory.FirstWakeReading{}, 0, werr
				}
				return fw, 64, nil
			}, func(fw memory.FirstWakeReading) (Reading, error) {
				return newValidatedReading(Reading{
					Pin: fw.Pin, Checkpoint: fw.Checkpoint, OpenDuty: fw.OpenDuty, Build: fw.Build,
					Claim: fw.Claim, Author: fw.Author, Supersedes: fw.Supersedes,
					Acceptance: fw.Acceptance, AcceptanceRef: fw.AcceptanceRef, Review: fw.Review, ReviewRef: fw.ReviewRef,
				})
			})
			if verr != nil {
				t.Fatal(verr)
			}
			attachHostInvalidation(host, aud, cv)
			rCtx, rCancel := context.WithCancel(ctx)
			rErr := make(chan error, 1)
			go func() { rErr <- cv.Run(rCtx) }()
			cv.Approve(gen.Pin)
			select {
			case <-cv.Published():
			case err := <-rErr:
				rCancel()
				t.Fatalf("cohort view %d exited early: %v", i, err)
			case <-time.After(3 * time.Second):
				rCancel()
				t.Fatalf("cohort view %d timed out publishing", i)
			}
			if r, ok := cv.Current(); !ok || r.Build != 18 {
				rCancel()
				t.Fatalf("cohort view %d initial Current=(%+v, %v), want Build=18", i, r, ok)
			}
			cohortViews[i] = cv
			cohortCancels[i] = rCancel
			cohortErrs[i] = rErr
		}

		// Concurrent stress: real Run goroutines publishing/draining/closing alongside
		// non-matching host.Revoke and direct Engine().Revoke calls.
		startCh := make(chan struct{})
		errCh := make(chan error, 64)
		var publishedTotal atomic.Int32
		var wg sync.WaitGroup
		for i := range 6 {
			id := i
			wg.Go(func() {
				<-startCh
				for j := range 15 {
					var v *View[Reading]
					var verr error
					if id%2 == 0 {
						v, verr = host.NewReadingView(aud, shortLimits)
					} else {
						v, verr = NewReadingFromMemory(host.Engine(), aud, shortLimits)
					}
					if verr != nil {
						errCh <- fmt.Errorf("worker %d iter %d: %w", id, j, verr)
						return
					}
					vCtx, vCancel := context.WithCancel(ctx)
					vErr := make(chan error, 1)
					go func() { vErr <- v.Run(vCtx) }()
					v.Approve(gen.Pin)
					select {
					case <-v.Published():
						if r, ok := v.Current(); ok && r.Build == 18 {
							publishedTotal.Add(1)
						}
					case rerr := <-vErr:
						vCancel()
						errCh <- fmt.Errorf("worker %d iter %d Run exited before publish: %w", id, j, rerr)
						return
					case <-time.After(3 * time.Second):
						vCancel()
						<-vErr
						errCh <- fmt.Errorf("worker %d iter %d timed out waiting for publish", id, j)
						return
					}
					if j%2 == 0 {
						if cerr := v.Close(); cerr != nil {
							vCancel()
							<-vErr
							errCh <- cerr
							return
						}
					}
					if derr := v.Drain(ctx); derr != nil {
						vCancel()
						<-vErr
						errCh <- derr
						return
					}
					vCancel()
					if rerr := <-vErr; rerr != nil {
						errCh <- fmt.Errorf("worker %d iter %d Run: %w", id, j, rerr)
						return
					}
				}
			})
		}
		for i := range 2 {
			id := i
			wg.Go(func() {
				<-startCh
				for j := range 10 {
					rev := memory.Revocation{
						ID: fmt.Sprintf("race-host-%d-%d", id, j), Tenant: "demo", Subject: "ada",
						Principal: "disjoint-principal", AccessLabel: fmt.Sprintf("unused-%d-%d", id, j),
					}
					if id%2 == 0 {
						_ = host.Revoke(rev)
					} else {
						_ = host.Engine().Revoke(rev)
					}
				}
			})
		}
		close(startCh)
		wg.Wait()
		close(errCh)
		for e := range errCh {
			t.Errorf("concurrent error: %v", e)
		}
		if got := publishedTotal.Load(); got != 90 {
			t.Fatalf("publishedTotal = %d, want 90 real Run publications", got)
		}
		for i, cv := range cohortViews {
			if r, ok := cv.Current(); !ok || r.Build != 18 {
				t.Fatalf("cohort view %d affected by disjoint concurrent revokes: (%+v, %v)", i, r, ok)
			}
		}

		// Synchronized matching revocation while cohort views are actively running:
		// immediately clears every running view and blocks post-revoke publication.
		postRevoke.Store(true)
		if err := host.Engine().Revoke(memory.Revocation{
			ID: "sync-match-rev", Tenant: "demo", Subject: "ada", SourceID: "release-journal",
		}); err != nil {
			t.Fatalf("synchronized matching Engine.Revoke: %v", err)
		}
		for i, cv := range cohortViews {
			if r, ok := cv.Current(); ok {
				t.Fatalf("cohort view %d returned stale Reading %+v after synchronized matching revoke", i, r)
			}
			// Re-approving after matching revoke while still running must not publish stale state.
			cv.Approve(gen.Pin)
			cv.Signal()
		}
		for i, cv := range cohortViews {
			if derr := cv.Drain(ctx); derr != nil && !errors.Is(derr, memory.ErrRevoked) && !strings.Contains(derr.Error(), "incomplete release reading") {
				cohortCancels[i]()
				t.Fatalf("cohort view %d Drain: %v", i, derr)
			}
			cohortCancels[i]()
			rerr := <-cohortErrs[i]
			if rerr != nil && !errors.Is(rerr, memory.ErrRevoked) && !strings.Contains(rerr.Error(), "incomplete release reading") {
				t.Fatalf("cohort view %d unexpected Run error: %v", i, rerr)
			}
			if r, ok := cv.Current(); ok {
				t.Fatalf("cohort view %d retained stale Reading %+v after Drain", i, r)
			}
		}
		if stalePubAfterRevoke.Load() != 0 {
			t.Fatalf("observed %d stale publications after synchronized matching revoke", stalePubAfterRevoke.Load())
		}
		if got := host.invalidationSubscriberCount(); got != 0 {
			t.Fatalf("leaked subscriptions after running-view stress & Drain: count=%d", got)
		}
	})
}

func TestAdaNewReadingFromMemoryDirectRevocationLifecycle(t *testing.T) {
	startDirect := func(t *testing.T, v *View[Reading], pin string, wantBuild int) func() {
		t.Helper()
		ctx, cancel := context.WithCancel(t.Context())
		errCh := make(chan error, 1)
		go func() { errCh <- v.Run(ctx) }()
		v.Approve(pin)
		select {
		case <-v.Published():
		case err := <-errCh:
			cancel()
			t.Fatalf("Run exited before publish: %v", err)
		case <-time.After(3 * time.Second):
			cancel()
			t.Fatal("timed out waiting for Published()")
		}
		got, ok := v.Current()
		if !ok || got.Build != wantBuild {
			cancel()
			<-errCh
			t.Fatalf("unexpected Current=(%+v, %v), want Build=%d", got, ok, wantBuild)
		}
		var once sync.Once
		return func() {
			once.Do(func() {
				defer cancel()
				if err := v.Drain(t.Context()); err != nil {
					t.Fatalf("Drain: %v", err)
				}
				if err := <-errCh; err != nil {
					t.Fatalf("Run: %v", err)
				}
			})
		}
	}

	longLimits := mater.Limits{
		MaxItems: 16, MaxBytes: 8192, PassTimeout: time.Second,
		Reconcile: time.Hour, Yield: time.Millisecond, StaleRetries: 1,
	}

	for _, mode := range []string{"InMemory_Store", "FileStore"} {
		for _, caller := range []string{"host_Revoke", "direct_Engine_Revoke"} {
			t.Run(mode+"/"+caller, func(t *testing.T) {
				ctx := t.Context()
				var host *MemoryHost
				var err error
				if mode == "FileStore" {
					host, err = OpenMemoryHost(t.TempDir(), "demo", "ada")
				} else {
					host, err = NewMemoryHost("demo", "ada")
				}
				if err != nil {
					t.Fatal(err)
				}
				audOp, _, err := SeedDemoReleaseMemory(ctx, host, true)
				if err != nil {
					t.Fatal(err)
				}
				audBob := Audience{
					Tenant: audOp.Tenant, Subject: audOp.Subject, Principal: "bob",
					Conversation: "private", Purpose: "local-review", Task: "review-2",
				}
				now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
				man := memory.SourceManifest{
					ManifestID: "man-direct-reading", Tenant: audOp.Tenant, Subject: audOp.Subject,
					PolicyRevision: "policy-v2", CreatedAt: now,
					Sources: []memory.SourceEntry{
						{SourceID: "release-journal", Placement: "seat-a", Lineage: "lin-a", Role: memory.RolePrimary, Writer: "editor", Required: true},
						{SourceID: "bob-journal", Placement: "seat-b", Lineage: "lin-b", Role: memory.RolePrimary, Writer: "editor-b", Required: true},
					},
				}
				gen, err := host.BuildGeneration(ctx, man, map[string]memory.PagedSource{
					memory.SourceKey("release-journal", "seat-a"): memory.NewStaticSource(memory.SourceRecord{
						SourceID: "release-journal", Placement: "seat-a", Lineage: "lin-a", Role: memory.RolePrimary,
						RecordKey: "rk-op", LogicalID: "log-op", Version: 1, Seq: 1, Status: memory.RecordClosed,
						Tenant: audOp.Tenant, Subject: audOp.Subject, Principal: audOp.Principal, Conversation: audOp.Conversation,
						Purpose: audOp.Purpose, Task: audOp.Task, Author: "editor", Attribution: memory.AttributionSelf,
						Body: "op release", ClaimRef: "amendment", Build: 18, EventTime: now, RecordedTime: now,
					}),
					memory.SourceKey("bob-journal", "seat-b"): memory.NewStaticSource(memory.SourceRecord{
						SourceID: "bob-journal", Placement: "seat-b", Lineage: "lin-b", Role: memory.RolePrimary,
						RecordKey: "rk-bob", LogicalID: "log-bob", Version: 1, Seq: 2, Status: memory.RecordClosed,
						Tenant: audBob.Tenant, Subject: audBob.Subject, Principal: audBob.Principal, Conversation: audBob.Conversation,
						Purpose: audBob.Purpose, Task: audBob.Task, Author: "editor-b", Attribution: memory.AttributionSelf,
						Body: "bob release", ClaimRef: "claim-bob", Build: 19, EventTime: now, RecordedTime: now,
					}),
				}, memory.BuildOptions{AutoActivate: true, Now: now})
				if err != nil {
					t.Fatal(err)
				}

				// Construct views directly via NewReadingFromMemory(host.Engine(), ...).
				vOp, err := NewReadingFromMemory(host.Engine(), audOp, longLimits)
				if err != nil {
					t.Fatalf("NewReadingFromMemory(audOp): %v", err)
				}
				stopOp := startDirect(t, vOp, gen.Pin, 18)
				defer stopOp()

				vBob, err := NewReadingFromMemory(host.Engine(), audBob, longLimits)
				if err != nil {
					t.Fatalf("NewReadingFromMemory(audBob): %v", err)
				}
				stopBob := startDirect(t, vBob, gen.Pin, 19)
				defer stopBob()

				// MemoryHost.NewReadingView must not double-subscribe observable engines.
				vHostExtra, err := host.NewReadingView(audOp, longLimits)
				if err != nil {
					t.Fatalf("NewReadingView(audOp): %v", err)
				}
				if got := host.invalidationSubscriberCount(); got != 3 {
					t.Fatalf("subscriber count with 2 NewReadingFromMemory + 1 NewReadingView = %d, want 3", got)
				}
				if err := vHostExtra.Close(); err != nil {
					t.Fatal(err)
				}
				if got := host.invalidationSubscriberCount(); got != 2 {
					t.Fatalf("subscriber count after Close = %d, want 2", got)
				}

				rev := memory.Revocation{
					ID: "direct-constructor-rev", Tenant: audOp.Tenant, Subject: audOp.Subject, Principal: audOp.Principal,
				}
				if caller == "host_Revoke" {
					err = host.Revoke(rev)
				} else {
					err = host.Engine().Revoke(rev)
				}
				if err != nil {
					t.Fatalf("Revoke(%s): %v", caller, err)
				}

				// Matching direct view must be synchronously invalidated before Revoke returns;
				// disjoint-principal direct view stays published.
				if r, ok := vOp.Current(); ok {
					t.Fatalf("direct NewReadingFromMemory view remained published after %s: %+v", caller, r)
				}
				if rb, ok := vBob.Current(); !ok || rb.Build != 19 {
					t.Fatalf("disjoint-principal NewReadingFromMemory view affected: ok=%v rb=%+v", ok, rb)
				}

				// Subscriber count drops by 1 on Drain (StateStopped) and reaches 0 after Close.
				stopOp()
				if got := host.invalidationSubscriberCount(); got != 1 {
					t.Fatalf("subscriber count after vOp Drain = %d, want 1", got)
				}
				if err := vBob.Close(); err != nil {
					t.Fatal(err)
				}
				if got := host.invalidationSubscriberCount(); got != 0 {
					t.Fatalf("subscriber count after vBob Close = %d, want 0", got)
				}
				stopBob()
			})
		}
	}
}
