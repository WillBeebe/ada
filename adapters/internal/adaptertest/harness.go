// Package adaptertest provides a shared differential contract harness and pure
// deterministic helpers over real temporary stores for Catena Ada adapters.
// Live Nectere ReviewHost loopback helpers live in
// adapters/nectere/internal/loopbacktest so root Ada keeps zero nectere imports.
package adaptertest

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	evcontract "github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/mater"
)

// FixedClock is a thread-safe deterministic Eventum clock for tests.
type FixedClock struct {
	mu  sync.Mutex
	now time.Time
}

var _ evcontract.Clock = (*FixedClock)(nil)

// NewFixedClock returns a FixedClock initialized to t (or a fixed UTC instant if zero).
func NewFixedClock(t time.Time) *FixedClock {
	if t.IsZero() {
		t = time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	}
	return &FixedClock{now: t.UTC()}
}

// Now returns the current clock time in UTC.
func (c *FixedClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock forward by d.
func (c *FixedClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

// LoopbackHandle abstracts an authenticated loopback ReviewPort host seeded
// with repairable witness slots so the shared crash-recovery contract suite
// stays in root Ada without importing github.com/WillBeebe/nectere/v2/turnloopapi.
type LoopbackHandle struct {
	SwarmID               string
	Principal             string
	Client                evnectere.ReviewPort
	CreateRepairableSlot  func(t *testing.T, taskName, deliverable, lossReason string) evnectere.ReviewSlotProjection
	NewUnauthorizedClient func(t *testing.T, badBearer string) evnectere.ReviewPort
}

// CountingReviewPort wraps an evnectere.ReviewPort to count invocations and
// optionally intercept RepairPendingSlot or LookupRepair calls.
type CountingReviewPort struct {
	Inner    evnectere.ReviewPort
	OnRepair func(ctx context.Context, req evnectere.RepairPendingSlotRequest, next func() (evnectere.RepairPendingSlotResult, error)) (evnectere.RepairPendingSlotResult, error)
	OnLookup func(ctx context.Context, scope evnectere.ReviewScope, effectKey, digest string, next func() (evnectere.RepairLookupResult, error)) (evnectere.RepairLookupResult, error)

	repairs   atomic.Int32
	lookups   atomic.Int32
	snapshots atomic.Int32
}

var _ evnectere.ReviewPort = (*CountingReviewPort)(nil)

// NewCountingReviewPort returns a CountingReviewPort delegating to inner.
func NewCountingReviewPort(inner evnectere.ReviewPort) *CountingReviewPort {
	return &CountingReviewPort{Inner: inner}
}

func (c *CountingReviewPort) RepairCalls() int   { return int(c.repairs.Load()) }
func (c *CountingReviewPort) LookupCalls() int   { return int(c.lookups.Load()) }
func (c *CountingReviewPort) SnapshotCalls() int { return int(c.snapshots.Load()) }

func (c *CountingReviewPort) ReviewCapabilities(ctx context.Context) (evnectere.ReviewPortCapabilities, error) {
	return c.Inner.ReviewCapabilities(ctx)
}

func (c *CountingReviewPort) ObserveReviews(ctx context.Context, scope evnectere.ReviewScope, after evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, error) {
	return c.Inner.ObserveReviews(ctx, scope, after)
}

func (c *CountingReviewPort) SnapshotReviews(ctx context.Context, scope evnectere.ReviewScope) (evnectere.ReviewSnapshot, error) {
	c.snapshots.Add(1)
	return c.Inner.SnapshotReviews(ctx, scope)
}

func (c *CountingReviewPort) RepairPendingSlot(ctx context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	c.repairs.Add(1)
	next := func() (evnectere.RepairPendingSlotResult, error) {
		return c.Inner.RepairPendingSlot(ctx, req)
	}
	if c.OnRepair != nil {
		return c.OnRepair(ctx, req, next)
	}
	return next()
}

func (c *CountingReviewPort) LookupRepair(ctx context.Context, scope evnectere.ReviewScope, effectKey, expectedDigest string) (evnectere.RepairLookupResult, error) {
	c.lookups.Add(1)
	next := func() (evnectere.RepairLookupResult, error) {
		return c.Inner.LookupRepair(ctx, scope, effectKey, expectedDigest)
	}
	if c.OnLookup != nil {
		return c.OnLookup(ctx, scope, effectKey, expectedDigest, next)
	}
	return next()
}

// StubReviewPort is an in-memory deterministic ReviewPort for synthetic port
// outcome, receipt-prefix, and lookup-error testing.
type StubReviewPort struct {
	mu          sync.Mutex
	outcome     evnectere.RepairOutcome
	receiptRef  string
	blockedWhy  string
	repairErr   error
	lookupErr   error
	stored      map[string]evnectere.RepairPendingSlotResult
	repairCalls int
	lookupCalls int
	lastRequest evnectere.RepairPendingSlotRequest
	clock       evcontract.Clock
}

var _ evnectere.ReviewPort = (*StubReviewPort)(nil)

// NewStubReviewPort creates a StubReviewPort returning outcome on RepairPendingSlot.
func NewStubReviewPort(outcome evnectere.RepairOutcome, receiptRef string) *StubReviewPort {
	return &StubReviewPort{
		outcome:    outcome,
		receiptRef: receiptRef,
		stored:     make(map[string]evnectere.RepairPendingSlotResult),
		clock:      NewFixedClock(time.Time{}),
	}
}

func (s *StubReviewPort) SetOutcome(outcome evnectere.RepairOutcome, receiptRef, blockedReason string) {
	s.mu.Lock()
	s.outcome = outcome
	s.receiptRef = receiptRef
	s.blockedWhy = blockedReason
	s.mu.Unlock()
}

func (s *StubReviewPort) SetErrors(repairErr, lookupErr error) {
	s.mu.Lock()
	s.repairErr = repairErr
	s.lookupErr = lookupErr
	s.mu.Unlock()
}

func (s *StubReviewPort) RepairCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.repairCalls
}

func (s *StubReviewPort) LookupCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lookupCalls
}

func (s *StubReviewPort) ReviewCapabilities(context.Context) (evnectere.ReviewPortCapabilities, error) {
	return evnectere.LiveReviewCapabilities("stub/v1", true), nil
}

func (s *StubReviewPort) ObserveReviews(context.Context, evnectere.ReviewScope, evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, error) {
	return evnectere.ObserveReviewsResponse{}, nil
}

func (s *StubReviewPort) SnapshotReviews(context.Context, evnectere.ReviewScope) (evnectere.ReviewSnapshot, error) {
	return evnectere.ReviewSnapshot{}, nil
}

func (s *StubReviewPort) RepairPendingSlot(ctx context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	if err := ctx.Err(); err != nil {
		return evnectere.RepairPendingSlotResult{}, err
	}
	digest, err := req.CanonicalDigest()
	if err != nil {
		return evnectere.RepairPendingSlotResult{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.repairCalls++
	s.lastRequest = req
	if s.repairErr != nil {
		return evnectere.RepairPendingSlotResult{}, s.repairErr
	}
	res := evnectere.RepairPendingSlotResult{
		EffectKey:       req.EffectKey,
		CanonicalDigest: digest,
		Outcome:         s.outcome,
		SlotStatus:      evnectere.SlotPending,
		Epoch:           req.ExpectedEpoch + 1,
		AssignmentID:    "asg-stub-" + req.EffectKey,
		ReviewerID:      req.Slot.PinnedReviewer,
		ReceiptDigest:   s.receiptRef,
		BlockedReason:   s.blockedWhy,
		ReasonRef:       req.ReasonRef,
		RecordedAt:      s.clock.Now().UTC(),
	}
	if s.outcome != evnectere.RepairUnknown {
		s.stored[req.EffectKey] = res
	}
	return res, nil
}

func (s *StubReviewPort) LookupRepair(ctx context.Context, _ evnectere.ReviewScope, effectKey, expectedDigest string) (evnectere.RepairLookupResult, error) {
	if err := ctx.Err(); err != nil {
		return evnectere.RepairLookupResult{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lookupCalls++
	if s.lookupErr != nil {
		return evnectere.RepairLookupResult{}, s.lookupErr
	}
	res, ok := s.stored[effectKey]
	if !ok {
		return evnectere.RepairLookupResult{Found: false, EffectKey: effectKey}, nil
	}
	if expectedDigest != "" && res.CanonicalDigest != expectedDigest {
		return evnectere.RepairLookupResult{}, errors.New("stub review port: canonical digest mismatch")
	}
	cp := res
	return evnectere.RepairLookupResult{
		Found:           true,
		EffectKey:       effectKey,
		CanonicalDigest: res.CanonicalDigest,
		Result:          &cp,
	}, nil
}

// TestLimits returns bounded Mater limits suitable for fast adapter contract tests.
func TestLimits() mater.Limits {
	return mater.Limits{
		MaxItems:     16,
		MaxBytes:     16384,
		PassTimeout:  2 * time.Second,
		Reconcile:    time.Minute,
		Yield:        time.Millisecond,
		StaleRetries: 2,
	}
}

// TestManifest constructs a valid Mater ProfileManifest for ObligationHost tests.
func TestManifest(scope mater.Scope, permittedEvidence ...string) mater.ProfileManifest {
	if len(permittedEvidence) == 0 {
		permittedEvidence = []string{"adapter-contract"}
	}
	return mater.ProfileManifest{
		Scope:             scope,
		ProfileVersion:    "v1",
		InputSchema:       "ada.intake/v1",
		OutputSchema:      "ada.proposal/v1",
		Limits:            TestLimits(),
		PermittedEvidence: permittedEvidence,
		AllowedRights:     []string{"plan", "dispatch"},
	}
}

// FinalizedGate builds a finalized Mater WindowGate ready for dispatch.
func FinalizedGate(t *testing.T) *mater.WindowGate {
	t.Helper()
	gate, err := mater.NewWindowGate("evidence")
	if err != nil {
		t.Fatalf("adaptertest: NewWindowGate failed: %v", err)
	}
	if err := gate.RecordFinal("evidence"); err != nil {
		t.Fatalf("adaptertest: RecordFinal failed: %v", err)
	}
	return gate
}

// WaitSlots polls store.Slots() until at least want slots are persisted.
func WaitSlots(t *testing.T, store *ada.DurableStore, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for len(store.Slots()) < want && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if got := len(store.Slots()); got < want {
		t.Fatalf("adaptertest: store.Slots() len = %d, want >= %d", got, want)
	}
}

// WaitSlotStatus polls store.Slots()[idx].Status until it matches want.
func WaitSlotStatus(t *testing.T, store *ada.DurableStore, idx int, want ada.SlotStatus) ada.OutboxSlot {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		slots := store.Slots()
		if len(slots) > idx && slots[idx].Status == want {
			return slots[idx]
		}
		time.Sleep(2 * time.Millisecond)
	}
	slots := store.Slots()
	if len(slots) <= idx {
		t.Fatalf("adaptertest: slot[%d] missing (len=%d), want status %q", idx, len(slots), want)
	}
	t.Fatalf("adaptertest: slot[%d].Status = %q, want %q", idx, slots[idx].Status, want)
	return ada.OutboxSlot{}
}
