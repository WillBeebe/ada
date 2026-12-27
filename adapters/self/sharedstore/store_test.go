package sharedstore_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada/adapters/self/sharedstore"
	"github.com/WillBeebe/ada/self"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock(t time.Time) *fakeClock { return &fakeClock{t: t.UTC()} }
func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func enabledConfig(clk *fakeClock) sharedstore.Config {
	return sharedstore.Config{
		Flags: self.FeatureFlags{SharedStore: true},
		Clock: clk.Now,
	}
}

func testSubject(id string) self.Subject {
	return self.Subject{Tenant: "demo", ID: id}
}

func testIncarnation(subj self.Subject, instanceID string, role self.IncarnationRole, now time.Time) self.Incarnation {
	return self.Incarnation{
		Schema:     self.SchemaVersion,
		Subject:    subj,
		InstanceID: instanceID,
		Role:       role,
		ConfigRef:  self.ConfigRef{ID: "cfg-a", Revision: "r1"},
		StartedAt:  now.UTC(),
	}
}

func stageGeneration(t *testing.T, s *sharedstore.Store, subj self.Subject, partition string, seq uint64, genID, parentID, opID, tag, revWM string, now time.Time) self.Generation {
	t.Helper()
	ctx := context.Background()
	kinds := self.AllFacetKinds()
	var facets [self.FacetCount]self.FacetRef
	for i, k := range kinds {
		raw := []byte(fmt.Sprintf(`{"facet":%q,"seq":%d,"tag":%q}`, string(k), seq, tag))
		d := self.DigestBytes(raw)
		if err := s.Put(ctx, d, raw); err != nil {
			t.Fatalf("stage facet %s: %v", k, err)
		}
		facets[i] = self.FacetRef{
			Kind:              k,
			Schema:            self.SchemaVersion,
			LogicalDigest:     d,
			ObjectRef:         self.Ref{ID: string(k) + "-" + genID, Revision: "r1", Digest: d},
			InputDependencies: []string{"src-mem:r1"},
		}
	}
	idxRaw := []byte(fmt.Sprintf(`{"index":%q,"tag":%q}`, genID, tag))
	idxDigest := self.DigestBytes(idxRaw)
	if err := s.Put(ctx, idxDigest, idxRaw); err != nil {
		t.Fatalf("stage sourceIndex: %v", err)
	}
	manifestPin := self.DigestBytes([]byte(`{"manifest":"approved-v1"}`))
	pinDigest := self.DigestBytes([]byte(fmt.Sprintf(`{"pin":%q}`, tag)))
	cut := self.Cut{
		Subject:                subj,
		Partition:              partition,
		ApprovedManifestDigest: manifestPin,
		MemoryPin:              "mem-pin-1",
		PolicyRevision:         "pol-1",
		DisclosureRevision:     "disc-1",
		ConfigRef:              self.ConfigRef{ID: "cfg-a", Revision: "r1"},
		AsOf:                   now.UTC(),
		SourcePins: []self.SourcePin{{
			SourceID:  "src-mem",
			Placement: "primary",
			Lineage:   "lin-1",
			Role:      "primary",
			Schema:    "v1",
			Boundary:  "b1",
			Revision:  "r1",
			Digest:    pinDigest,
			Required:  true,
			Coverage:  self.CoverageComplete,
		}},
		RevocationWatermark: revWM,
	}
	logical, err := self.ComputeLogicalDigest(subj, partition, cut.PolicyRevision, cut.ConfigRef, facets, []self.SourceCoverage{}, []self.Conflict{})
	if err != nil {
		t.Fatalf("ComputeLogicalDigest: %v", err)
	}
	return self.Generation{
		Schema:               self.SchemaVersion,
		Subject:              subj,
		Partition:            partition,
		Sequence:             self.Uint64Str(seq),
		GenerationID:         genID,
		ParentID:             parentID,
		LogicalDigest:        logical,
		Cut:                  cut,
		Facets:               facets,
		Coverage:             []self.SourceCoverage{},
		Conflicts:            []self.Conflict{},
		SourceIndexRef:       self.Ref{ID: "idx-" + genID, Revision: "r1", Digest: idxDigest},
		EvaluatorVersion:     self.DefaultEvaluatorVersion,
		PublicationOperation: opID,
	}
}

func emptyWM(t *testing.T) string {
	t.Helper()
	wm, err := self.ComputeRevocationWatermark(nil)
	if err != nil {
		t.Fatalf("empty watermark: %v", err)
	}
	return wm
}

func TestDefaultFeatureFlagOffAndConfigValidation(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC))
	mc := sharedstore.NewMemCAS(sharedstore.WithMemClock(clk.Now))

	if _, err := sharedstore.New(mc, sharedstore.Config{}); !errors.Is(err, sharedstore.ErrDisabled) {
		t.Fatalf("expected ErrDisabled for default flags, got %v", err)
	}
	if _, err := sharedstore.New(nil, enabledConfig(clk)); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for nil CAS, got %v", err)
	}
	badCfg := enabledConfig(clk)
	badCfg.Namespace = "../escape"
	if _, err := sharedstore.New(mc, badCfg); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for bad namespace, got %v", err)
	}
	retCfg := enabledConfig(clk)
	retCfg.RequireRetentionPolicy = true
	if _, err := sharedstore.New(mc, retCfg); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("expected ErrInvalid when RequireRetentionPolicy has nil policy, got %v", err)
	}
	negCfg := enabledConfig(clk)
	negCfg.MaxLineage = -1
	if _, err := sharedstore.New(mc, negCfg); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for negative MaxLineage, got %v", err)
	}
}

func TestC02RolesAndForkIsolation(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC))
	mc := sharedstore.NewMemCAS(sharedstore.WithMemClock(clk.Now))
	sA, err := sharedstore.New(mc, enabledConfig(clk))
	if err != nil {
		t.Fatal(err)
	}
	defer sA.Close()

	subj := testSubject("ada-01")
	ep, tok, err := sA.AcquirePublishFence(ctx, subj, "inst-a", 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	cand := stageGeneration(t, sA, subj, "alpha", 1, "gen-1", "", "op-1", "t1", emptyWM(t), clk.Now())

	for _, role := range []self.IncarnationRole{self.IncarnationRoleStandby, self.IncarnationRoleDelegated, self.IncarnationRoleSpeculative} {
		inc := testIncarnation(subj, "inst-a", role, clk.Now())
		if _, err := sA.PublishWithFence(ctx, inc, ep, tok, nil, cand); !errors.Is(err, self.ErrUnauthorized) {
			t.Fatalf("role %s: expected ErrUnauthorized, got %v", role, err)
		}
	}

	// Wrong instanceID even with leaked token must be rejected without evicting inst-a's held lease or staging manifest.
	otherInst := testIncarnation(subj, "inst-impostor", self.IncarnationRolePrimary, clk.Now())
	if _, err := sA.PublishWithFence(ctx, otherInst, ep, tok, nil, cand); !errors.Is(err, self.ErrUnauthorized) {
		t.Fatalf("impostor instance with leaked token: expected ErrUnauthorized, got %v", err)
	}
	_, pubD, err := self.ComputeGenerationPublicationIdentity(cand)
	if err != nil {
		t.Fatal(err)
	}
	candWithPub := cand.Clone()
	candWithPub.PublicationDigest = pubD
	manRaw, err := self.CanonicalJSON(candWithPub)
	if err != nil {
		t.Fatal(err)
	}
	if has, err := sA.Has(ctx, self.DigestBytes(manRaw)); err != nil || has {
		t.Fatalf("impostor publish must not stage manifest: has=%v err=%v", has, err)
	}

	// Authorized primary succeeds.
	primary := testIncarnation(subj, "inst-a", self.IncarnationRolePrimary, clk.Now())
	h1, err := sA.Publish(ctx, primary, ep, nil, cand)
	if err != nil {
		t.Fatalf("primary publish: %v", err)
	}

	// Forked subject has zero inherited heads, zero epoch, and cannot read parent objects via Reader.
	forked, err := self.Fork(subj, "ada-02", clk.Now(), nil)
	if err != nil {
		t.Fatal(err)
	}
	fep, err := sA.CurrentEpoch(ctx, forked.Subject)
	if err != nil || fep != 0 {
		t.Fatalf("forked epoch = (%d, %v), want (0, nil)", fep, err)
	}
	if _, ok, err := sA.GetHead(ctx, forked.Subject, "alpha"); err != nil || ok {
		t.Fatalf("forked head = (%v, %v), want absent", ok, err)
	}
	reader := sA.Reader()
	var rAny any = reader
	if _, ok := rAny.(*sharedstore.Store); ok {
		t.Fatal("Reader() must not be type-assertable back to *Store")
	}
	if _, ok := rAny.(self.Publisher); ok {
		t.Fatal("Reader() must not implement self.Publisher")
	}
	if _, ok := rAny.(self.SubjectCoordinator); ok {
		t.Fatal("Reader() must not implement self.SubjectCoordinator")
	}
	if _, err := reader.LoadObject(ctx, forked.Subject, "alpha", cand.Facets[0].ObjectRef.Digest); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("cross-subject LoadObject: expected ErrUnavailable (not visible), got %v", err)
	}
	// Cross-partition LoadObject on same subject also rejected.
	if _, err := reader.LoadObject(ctx, subj, "beta", cand.Facets[0].ObjectRef.Digest); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("cross-partition LoadObject: expected ErrUnavailable (not visible), got %v", err)
	}
	// In-scope LoadHeadGeneration and LoadObject succeed.
	gotH, gotG, ok, err := reader.LoadHeadGeneration(ctx, subj, "alpha")
	if err != nil || !ok || gotH != h1 || gotG.GenerationID != "gen-1" {
		t.Fatalf("LoadHeadGeneration = (%+v, %q, %v, %v)", gotH, gotG.GenerationID, ok, err)
	}
	if _, err := reader.LoadObject(ctx, subj, "alpha", cand.Facets[0].ObjectRef.Digest); err != nil {
		t.Fatalf("in-scope LoadObject: %v", err)
	}
	// Cross-subject candidate rejected uniformly with not-visible error.
	forkInc := testIncarnation(forked.Subject, "inst-a", self.IncarnationRolePrimary, clk.Now())
	if _, err := sA.PublishWithFence(ctx, forkInc, ep, tok, nil, cand); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("cross-subject Publish: expected ErrUnavailable, got %v", err)
	}
}

func TestC19CrossPartitionFencingAndLeaseExpiry(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC))
	mc := sharedstore.NewMemCAS(sharedstore.WithMemClock(clk.Now))
	fc := sharedstore.NewFaultCAS(mc)

	sA, err := sharedstore.New(fc, enabledConfig(clk))
	if err != nil {
		t.Fatal(err)
	}
	defer sA.Close()
	sB, err := sharedstore.New(fc, enabledConfig(clk))
	if err != nil {
		t.Fatal(err)
	}
	defer sB.Close()

	subj := testSubject("ada-01")
	epA, tokA, err := sA.AcquirePublishFence(ctx, subj, "inst-a", 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	incA := testIncarnation(subj, "inst-a", self.IncarnationRolePrimary, clk.Now())
	candA1 := stageGeneration(t, sA, subj, "alpha", 1, "gen-a1", "", "op-a1", "a1", emptyWM(t), clk.Now())
	if _, err := sA.Publish(ctx, incA, epA, nil, candA1); err != nil {
		t.Fatalf("A publish alpha: %v", err)
	}

	// Unfenced write from B before acquiring fence must fail.
	incB := testIncarnation(subj, "inst-b", self.IncarnationRolePrimary, clk.Now())
	candB1 := stageGeneration(t, sB, subj, "beta", 1, "gen-b1", "", "op-b1", "b1", emptyWM(t), clk.Now())
	if _, err := sB.Publish(ctx, incB, epA, nil, candB1); !errors.Is(err, self.ErrStaleOwner) {
		t.Fatalf("unfenced B publish: expected ErrStaleOwner, got %v", err)
	}

	// B takes over subject ownership -> epoch advances and fences A across ALL partitions.
	epB, _, err := sB.AcquirePublishFence(ctx, subj, "inst-b", 10*time.Second)
	if err != nil || epB <= epA {
		t.Fatalf("B AcquirePublishFence = (%d, %v), want > %d", epB, err, epA)
	}
	// A cannot bypass handoff by publishing to a DIFFERENT partition ("beta").
	candABeta := stageGeneration(t, sA, subj, "beta", 1, "gen-ab", "", "op-ab", "ab", emptyWM(t), clk.Now())
	if _, err := sA.PublishWithFence(ctx, incA, epA, tokA, nil, candABeta); !errors.Is(err, self.ErrStaleOwner) {
		t.Fatalf("stale A publish to sibling partition beta: expected ErrStaleOwner, got %v", err)
	}
	if _, ok, err := sB.GetHead(ctx, subj, "beta"); err != nil || ok {
		t.Fatalf("beta must remain absent after stale A attempt: (%v, %v)", ok, err)
	}
	// A's ValidatePublishFence fails; B can publish to beta and alpha.
	if err := sA.ValidatePublishFence(ctx, subj, epA, tokA); !errors.Is(err, self.ErrStaleOwner) {
		t.Fatalf("ValidatePublishFence stale A: expected ErrStaleOwner, got %v", err)
	}
	if _, err := sB.Publish(ctx, incB, epB, nil, candB1); err != nil {
		t.Fatalf("B publish beta: %v", err)
	}

	// Lease expiry mid-build: advance storage clock right before B's head CAS (after client fence read).
	sBStaleClockCfg := sharedstore.Config{
		Flags: self.FeatureFlags{SharedStore: true},
		Clock: func() time.Time { return time.Date(2026, 12, 26, 12, 0, 1, 0, time.UTC) }, // client clock lags behind storage
	}
	sBLag, err := sharedstore.New(fc, sBStaleClockCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer sBLag.Close()
	epC, tokC, err := sBLag.AcquirePublishFence(ctx, subj, "inst-c", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	incC := testIncarnation(subj, "inst-c", self.IncarnationRolePrimary, clk.Now())
	candC := stageGeneration(t, sBLag, subj, "gamma", 1, "gen-c1", "", "op-c1", "c1", emptyWM(t), clk.Now())
	subjKey := sBLag.SubjectKey(subj)
	fc.SetFaultHook(func(_ context.Context, point sharedstore.FaultPoint, key string) error {
		if point == sharedstore.FaultBeforeCAS && key == subjKey {
			clk.Advance(6 * time.Second) // expire lease on storage owner's clock immediately before commit
		}
		return nil
	})
	defer fc.ClearFaults()
	if _, err := sBLag.PublishWithFence(ctx, incC, epC, tokC, nil, candC); !errors.Is(err, self.ErrStaleOwner) {
		t.Fatalf("mid-build expired lease must be rejected by storage owner: got %v", err)
	}
	if _, ok, err := sB.GetHead(ctx, subj, "gamma"); err != nil || ok {
		t.Fatalf("gamma must remain absent after expired lease CAS: (%v, %v)", ok, err)
	}
}

func TestC19ConcurrentPublisherRaceSingleSuccessor(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC))
	mc := sharedstore.NewMemCAS(sharedstore.WithMemClock(clk.Now))
	subj := testSubject("ada-01")
	wm := emptyWM(t)

	// Subtest 1: 8 distinct publisher Store instances competing via Acquire + Publish on expected=nil.
	t.Run("DistinctInstances", func(t *testing.T) {
		const n = 8
		start := make(chan struct{})
		var winners atomic.Int64
		var wg sync.WaitGroup
		wg.Add(n)
		for i := range n {
			go func(id int) {
				defer wg.Done()
				st, err := sharedstore.New(mc, enabledConfig(clk))
				if err != nil {
					t.Errorf("new store %d: %v", id, err)
					return
				}
				defer st.Close()
				inst := fmt.Sprintf("inst-%d", id)
				cand := stageGeneration(t, st, subj, "race-a", 1, fmt.Sprintf("gen-%d", id), "", fmt.Sprintf("op-%d", id), strconv.Itoa(id), wm, clk.Now())
				<-start
				ep, _, err := st.AcquirePublishFence(ctx, subj, inst, 30*time.Second)
				if err != nil {
					if !errors.Is(err, self.ErrStaleOwner) {
						t.Errorf("acquire %d unexpected err: %v", id, err)
					}
					return
				}
				_, err = st.Publish(ctx, testIncarnation(subj, inst, self.IncarnationRolePrimary, clk.Now()), ep, nil, cand)
				if err == nil {
					winners.Add(1)
				} else if !errors.Is(err, self.ErrStaleOwner) {
					t.Errorf("publish %d unexpected err: %v", id, err)
				}
			}(i)
		}
		close(start)
		wg.Wait()
		if got := winners.Load(); got != 1 {
			t.Fatalf("winners = %d, want 1", got)
		}
	})

	// Subtest 2: 8 goroutines sharing one epoch racing on CompareAndSwapHead for expected=nil.
	t.Run("SameEpochCAS", func(t *testing.T) {
		st, err := sharedstore.New(mc, enabledConfig(clk))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		ep, tok, err := st.AcquirePublishFence(ctx, subj, "inst-shared", 30*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		const n = 8
		start := make(chan struct{})
		var winners atomic.Int64
		var wg sync.WaitGroup
		wg.Add(n)
		for i := range n {
			go func(id int) {
				defer wg.Done()
				d := self.DigestBytes([]byte(fmt.Sprintf(`{"w":%d}`, id)))
				next := self.HeadValue{
					Schema:               self.SchemaVersion,
					Subject:              subj,
					Partition:            "race-b",
					GenerationID:         fmt.Sprintf("gen-b-%d", id),
					Sequence:             1,
					LogicalDigest:        d,
					OwnerEpoch:           ep,
					PublicationOperation: fmt.Sprintf("op-b-%d", id),
				}
				<-start
				_, err := st.CompareAndSwapHeadWithFence(ctx, nil, next, tok)
				if err == nil {
					winners.Add(1)
				} else if !errors.Is(err, self.ErrStaleOwner) {
					t.Errorf("cas %d unexpected err: %v", id, err)
				}
			}(i)
		}
		close(start)
		wg.Wait()
		if got := winners.Load(); got != 1 {
			t.Fatalf("same-epoch CAS winners = %d, want 1", got)
		}
	})
}

func TestC18C19LostAckReconciliationAndEvictionHold(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC))
	mc := sharedstore.NewMemCAS(sharedstore.WithMemClock(clk.Now))
	fc := sharedstore.NewFaultCAS(mc)

	cfg := enabledConfig(clk)
	cfg.MaxLineage = 2
	cfg.MaxIntents = 2
	sA, err := sharedstore.New(fc, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer sA.Close()
	sB, err := sharedstore.New(mc, cfg) // no fault wrapper for B
	if err != nil {
		t.Fatal(err)
	}
	defer sB.Close()

	subj := testSubject("ada-01")
	wm := emptyWM(t)
	subjKey := sA.SubjectKey(subj)

	// Case 1: Lost ack AFTER commit -> A is held locally -> B takes over and advances once (still within lineage) -> fenced A reconciles committed.
	epA, _, err := sA.AcquirePublishFence(ctx, subj, "inst-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	incA := testIncarnation(subj, "inst-a", self.IncarnationRolePrimary, clk.Now())
	c1 := stageGeneration(t, sA, subj, "alpha", 1, "gen-1", "", "op-1", "t1", wm, clk.Now())
	var dropped atomic.Bool
	fc.SetFaultHook(func(_ context.Context, point sharedstore.FaultPoint, key string) error {
		if point == sharedstore.FaultAfterCASCommit && key == subjKey && dropped.CompareAndSwap(false, true) {
			return errors.New("simulated tcp reset after commit")
		}
		return nil
	})
	if _, err := sA.Publish(ctx, incA, epA, nil, c1); !errors.Is(err, self.ErrOutcomeUncertain) {
		t.Fatalf("expected ErrOutcomeUncertain on post-commit ack loss, got %v", err)
	}
	fc.ClearFaults()

	// Blind second publish on A for alpha must be blocked while uncertain hold is active.
	cBlind := stageGeneration(t, sA, subj, "alpha", 1, "gen-1b", "", "op-1b", "t1b", wm, clk.Now())
	if _, err := sA.Publish(ctx, incA, epA, nil, cBlind); !errors.Is(err, self.ErrOutcomeUncertain) {
		t.Fatalf("expected blind retry blocked with ErrOutcomeUncertain, got %v", err)
	}

	// B takes over and advances head to seq 2 (MaxLineage=2 keeps seq 1 and seq 2).
	epB, _, err := sB.AcquirePublishFence(ctx, subj, "inst-b", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	incB := testIncarnation(subj, "inst-b", self.IncarnationRolePrimary, clk.Now())
	h1, ok, err := sB.GetHead(ctx, subj, "alpha")
	if err != nil || !ok || h1.PublicationOperation != "op-1" {
		t.Fatalf("expected op-1 committed on B, got (%+v, %v, %v)", h1, ok, err)
	}
	c2 := stageGeneration(t, sB, subj, "alpha", 2, "gen-2", "gen-1", "op-2", "t2", wm, clk.Now())
	clk.Advance(time.Second)
	h2, err := sB.Publish(ctx, incB, epB, &h1, c2)
	if err != nil {
		t.Fatalf("B publish gen-2: %v", err)
	}

	// Fenced A reconciles op-1 -> proven committed in lineage!
	res, err := sA.ReconcileOperation(ctx, sharedstore.ReconcileRequest{
		Subject:     subj,
		Partition:   "alpha",
		OperationID: "op-1",
		Candidate:   &c1,
	})
	if err != nil || res.Outcome != self.ReconcileCommitted || !res.ProvenInAncestry || res.Head == nil || res.Head.GenerationID != "gen-1" {
		t.Fatalf("reconcile op-1 = (%+v, %v), want committed in ancestry", res, err)
	}

	// Reconcile op-1 with conflicting candidate binding -> DiagConflict!
	c1Conflict := stageGeneration(t, sA, subj, "alpha", 1, "gen-1", "", "op-1", "different-tag", wm, clk.Now())
	if _, err := sA.ReconcileOperation(ctx, sharedstore.ReconcileRequest{
		Subject:     subj,
		Partition:   "alpha",
		OperationID: "op-1",
		Candidate:   &c1Conflict,
	}); !errors.Is(err, sharedstore.ErrIntentConflict) {
		t.Fatalf("conflicting reconcile binding: expected ErrIntentConflict, got %v", err)
	}
	// Reconcile op-2 with mismatched ExpectedHead (forged parent) -> ErrIntentConflict.
	badExp := h1
	badExp.GenerationID = "gen-wrong-parent"
	if _, err := sA.ReconcileOperation(ctx, sharedstore.ReconcileRequest{
		Subject:      subj,
		Partition:    "alpha",
		OperationID:  "op-2",
		ExpectedHead: &badExp,
	}); !errors.Is(err, sharedstore.ErrIntentConflict) {
		t.Fatalf("mismatched expectedHead on reconcile: expected ErrIntentConflict, got %v", err)
	}
	if _, _, err := sA.GetIntent(ctx, subj, "alpha", ""); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("empty operationId on GetIntent: expected ErrInvalid, got %v", err)
	}

	// Duplicate Publish of op-2 with exact same binding returns idempotent head; different binding fails conflict.
	if dupH, err := sB.Publish(ctx, incB, epB, &h1, c2); err != nil || dupH != h2 {
		t.Fatalf("idempotent duplicate Publish = (%+v, %v), want %+v", dupH, err, h2)
	}
	c2Bad := stageGeneration(t, sB, subj, "alpha", 2, "gen-2", "gen-1", "op-2", "tampered", wm, clk.Now())
	if _, err := sB.Publish(ctx, incB, epB, &h1, c2Bad); !errors.Is(err, sharedstore.ErrIntentConflict) {
		t.Fatalf("conflicting duplicate opID: expected ErrIntentConflict, got %v", err)
	}

	// Case 2: Advance head past MaxLineage=2 and MaxIntents=2 so op-1 is evicted -> ReconcileUncertain!
	clk.Advance(time.Second)
	c3 := stageGeneration(t, sB, subj, "alpha", 3, "gen-3", "gen-2", "op-3", "t3", wm, clk.Now())
	h3, err := sB.Publish(ctx, incB, epB, &h2, c3)
	if err != nil {
		t.Fatalf("B publish gen-3: %v", err)
	}
	clk.Advance(time.Second)
	c4 := stageGeneration(t, sB, subj, "alpha", 4, "gen-4", "gen-3", "op-4", "t4", wm, clk.Now())
	if _, err := sB.Publish(ctx, incB, epB, &h3, c4); err != nil {
		t.Fatalf("B publish gen-4: %v", err)
	}
	evRes, err := sA.ReconcileOperation(ctx, sharedstore.ReconcileRequest{
		Subject:     subj,
		Partition:   "alpha",
		OperationID: "op-1",
		Candidate:   &c1,
	})
	if err != nil || evRes.Outcome != self.ReconcileUncertain {
		t.Fatalf("reconcile evicted op-1 = (%+v, %v), want uncertain", evRes, err)
	}

	// Case 3: Never-committed op on evicted partition with targetSeq still inside lineage (seq 4) -> ReconcileAbsent!
	absRes, err := sA.ReconcileOperation(ctx, sharedstore.ReconcileRequest{
		Subject:      subj,
		Partition:    "alpha",
		OperationID:  "op-never-4",
		ExpectedHead: &h3,
	})
	if err != nil || absRes.Outcome != self.ReconcileAbsent {
		t.Fatalf("reconcile absent seq 4 = (%+v, %v), want absent", absRes, err)
	}

	// Case 4: Lost error BEFORE CAS commit on fresh partition -> stays held until ReconcileOperation proves absent.
	epA2, _, err := sA.AcquirePublishFence(ctx, subj, "inst-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	dropped.Store(false)
	fc.SetFaultHook(func(_ context.Context, point sharedstore.FaultPoint, key string) error {
		if point == sharedstore.FaultBeforeCAS && key == subjKey && dropped.CompareAndSwap(false, true) {
			return errors.New("simulated network error before commit")
		}
		return nil
	})
	cb1 := stageGeneration(t, sA, subj, "beta", 1, "gen-b1", "", "op-b1", "b1", wm, clk.Now())
	if _, err := sA.Publish(ctx, incA, epA2, nil, cb1); !errors.Is(err, self.ErrOutcomeUncertain) {
		t.Fatalf("before-CAS unknown error: expected ErrOutcomeUncertain, got %v", err)
	}
	fc.ClearFaults()
	// Reconciling an UNRELATED op must NOT clear beta's hold!
	if _, err := sA.ReconcileOperation(ctx, sharedstore.ReconcileRequest{Subject: subj, Partition: "beta", OperationID: "op-unrelated"}); err != nil {
		t.Fatal(err)
	}
	if _, err := sA.Publish(ctx, incA, epA2, nil, cb1); !errors.Is(err, self.ErrOutcomeUncertain) {
		t.Fatalf("unrelated reconcile must not release op-b1 hold, got %v", err)
	}
	resB, err := sA.ReconcileOperation(ctx, sharedstore.ReconcileRequest{Subject: subj, Partition: "beta", OperationID: "op-b1", Candidate: &cb1})
	if err != nil || resB.Outcome != self.ReconcileAbsent {
		t.Fatalf("reconcile op-b1 = (%+v, %v), want absent", resB, err)
	}
	if _, err := sA.Publish(ctx, incA, epA2, nil, cb1); err != nil {
		t.Fatalf("publish after proven absent failed: %v", err)
	}

	// Case 5 (@v-9 #405): Lost ack at seq 1, BOTH intent and lineage evicted by later publishes.
	// Calling ReconcileOperation with the same opID and wrong ExpectedHead (current head hE4)
	// or wrong Candidate must fail with ErrIntentConflict WITHOUT clearing the hold, leaving
	// subsequent publishes blocked with ErrOutcomeUncertain.
	epA3, _, err := sA.AcquirePublishFence(ctx, subj, "inst-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	dropped.Store(false)
	fc.SetFaultHook(func(_ context.Context, point sharedstore.FaultPoint, key string) error {
		if point == sharedstore.FaultAfterCASCommit && key == subjKey && dropped.CompareAndSwap(false, true) {
			return errors.New("simulated ack loss on gamma seq 1")
		}
		return nil
	})
	ce1 := stageGeneration(t, sA, subj, "gamma", 1, "gen-e1", "", "op-e1", "e1", wm, clk.Now())
	if _, err := sA.Publish(ctx, incA, epA3, nil, ce1); !errors.Is(err, self.ErrOutcomeUncertain) {
		t.Fatalf("gamma seq 1 ack loss: expected ErrOutcomeUncertain, got %v", err)
	}
	fc.ClearFaults()

	epB2, _, err := sB.AcquirePublishFence(ctx, subj, "inst-b", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	curE, ok, err := sB.GetHead(ctx, subj, "gamma")
	if err != nil || !ok || curE.PublicationOperation != "op-e1" {
		t.Fatalf("expected op-e1 committed on gamma, got (%+v, %v, %v)", curE, ok, err)
	}
	for seq := uint64(2); seq <= 4; seq++ {
		clk.Advance(time.Second)
		cen := stageGeneration(t, sB, subj, "gamma", seq, fmt.Sprintf("gen-e%d", seq), curE.GenerationID, fmt.Sprintf("op-e%d", seq), fmt.Sprintf("e%d", seq), wm, clk.Now())
		curE, err = sB.Publish(ctx, incB, epB2, &curE, cen)
		if err != nil {
			t.Fatalf("B publish gamma seq %d: %v", seq, err)
		}
	}
	if _, hasIt, err := sB.GetIntent(ctx, subj, "gamma", "op-e1"); err != nil || hasIt {
		t.Fatalf("expected op-e1 intent evicted, got (has=%v, err=%v)", hasIt, err)
	}
	// Contradictory ExpectedHead (current head seq 4 != genesis nil) must NOT clear hold as absent.
	if _, err := sA.ReconcileOperation(ctx, sharedstore.ReconcileRequest{
		Subject:      subj,
		Partition:    "gamma",
		OperationID:  "op-e1",
		ExpectedHead: &curE,
	}); !errors.Is(err, sharedstore.ErrIntentConflict) {
		t.Fatalf("same-op wrong ExpectedHead on evicted hold: expected ErrIntentConflict, got %v", err)
	}
	// Contradictory Candidate (same opID, wrong seq 5) must NOT clear hold.
	ceWrong := stageGeneration(t, sA, subj, "gamma", 5, "gen-e5-fake", curE.GenerationID, "op-e1", "e5", wm, clk.Now())
	if _, err := sA.ReconcileOperation(ctx, sharedstore.ReconcileRequest{
		Subject:     subj,
		Partition:   "gamma",
		OperationID: "op-e1",
		Candidate:   &ceWrong,
	}); !errors.Is(err, sharedstore.ErrIntentConflict) {
		t.Fatalf("same-op wrong Candidate on evicted hold: expected ErrIntentConflict, got %v", err)
	}
	// Reconcile without hints returns ReconcileUncertain (using hold's bound seq 1) and keeps hold.
	evE, err := sA.ReconcileOperation(ctx, sharedstore.ReconcileRequest{
		Subject:     subj,
		Partition:   "gamma",
		OperationID: "op-e1",
	})
	if err != nil || evE.Outcome != self.ReconcileUncertain {
		t.Fatalf("reconcile evicted op-e1 without hints = (%+v, %v), want uncertain", evE, err)
	}
	// Acquire fresh fence on sA and confirm subsequent Publish on gamma stays blocked.
	epA4, _, err := sA.AcquirePublishFence(ctx, subj, "inst-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ce5 := stageGeneration(t, sA, subj, "gamma", 5, "gen-e5", curE.GenerationID, "op-e5", "e5", wm, clk.Now())
	if _, err := sA.Publish(ctx, incA, epA4, &curE, ce5); !errors.Is(err, self.ErrOutcomeUncertain) {
		t.Fatalf("subsequent publish on held gamma must remain blocked with ErrOutcomeUncertain, got %v", err)
	}
	if _, err := sA.Publish(ctx, incA, epA4, nil, ce1); !errors.Is(err, self.ErrOutcomeUncertain) {
		t.Fatalf("retry of op-e1 on held gamma must remain blocked with ErrOutcomeUncertain, got %v", err)
	}

	// Case 6: Non-genesis hold (seq 2 on delta) rejects mutated ExpectedHead digest & wrong Candidate,
	// then clears once reconciled with matching ExpectedHead after seq 2 is proven committed.
	cd1 := stageGeneration(t, sA, subj, "delta", 1, "gen-d1", "", "op-d1", "d1", wm, clk.Now())
	hd1, err := sA.Publish(ctx, incA, epA4, nil, cd1)
	if err != nil {
		t.Fatal(err)
	}
	dropped.Store(false)
	fc.SetFaultHook(func(_ context.Context, point sharedstore.FaultPoint, key string) error {
		if point == sharedstore.FaultAfterCASCommit && key == subjKey && dropped.CompareAndSwap(false, true) {
			return errors.New("simulated ack loss on delta seq 2")
		}
		return nil
	})
	cd2 := stageGeneration(t, sA, subj, "delta", 2, "gen-d2", hd1.GenerationID, "op-d2", "d2", wm, clk.Now())
	if _, err := sA.Publish(ctx, incA, epA4, &hd1, cd2); !errors.Is(err, self.ErrOutcomeUncertain) {
		t.Fatalf("delta seq 2 ack loss: expected ErrOutcomeUncertain, got %v", err)
	}
	fc.ClearFaults()
	hd1Bad := hd1
	hd1Bad.LogicalDigest = self.DigestBytes([]byte(`{"tampered":"parent"}`))
	if _, err := sA.ReconcileOperation(ctx, sharedstore.ReconcileRequest{
		Subject:      subj,
		Partition:    "delta",
		OperationID:  "op-d2",
		ExpectedHead: &hd1Bad,
	}); !errors.Is(err, sharedstore.ErrIntentConflict) {
		t.Fatalf("mutated ExpectedHead digest on seq-2 hold: expected ErrIntentConflict, got %v", err)
	}
	resD2, err := sA.ReconcileOperation(ctx, sharedstore.ReconcileRequest{
		Subject:      subj,
		Partition:    "delta",
		OperationID:  "op-d2",
		ExpectedHead: &hd1,
		Candidate:    &cd2,
	})
	if err != nil || resD2.Outcome != self.ReconcileCommitted || !resD2.ProvenInAncestry {
		t.Fatalf("reconcile delta op-d2 with exact binding = (%+v, %v), want committed", resD2, err)
	}
	hd2 := *resD2.Head
	cd3 := stageGeneration(t, sA, subj, "delta", 3, "gen-d3", hd2.GenerationID, "op-d3", "d3", wm, clk.Now())
	if _, err := sA.Publish(ctx, incA, epA4, &hd2, cd3); err != nil {
		t.Fatalf("publish delta seq 3 after valid hold clear: %v", err)
	}
}

func TestC18CorruptionAndStrictDecoding(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC))
	mc := sharedstore.NewMemCAS(sharedstore.WithMemClock(clk.Now))
	s, err := sharedstore.New(mc, enabledConfig(clk))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Object SHA-256 verification on Put/Get/Has.
	good := []byte(`{"ok":true}`)
	d := self.DigestBytes(good)
	if err := s.Put(ctx, d, []byte(`{"ok":false}`)); !errors.Is(err, sharedstore.ErrDigestMismatch) {
		t.Fatalf("mismatched Put: expected ErrDigestMismatch, got %v", err)
	}
	if err := s.Put(ctx, d, nil); !errors.Is(err, sharedstore.ErrDigestMismatch) {
		t.Fatalf("empty Put: expected ErrDigestMismatch, got %v", err)
	}
	if err := s.Put(ctx, d, good); err != nil {
		t.Fatal(err)
	}
	if err := mc.CorruptRaw(s.ObjectKey(d), []byte(`{"ok":false}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(ctx, d); !errors.Is(err, sharedstore.ErrDigestMismatch) {
		t.Fatalf("corrupted Get: expected ErrDigestMismatch, got %v", err)
	}
	if _, err := s.Has(ctx, d); !errors.Is(err, sharedstore.ErrDigestMismatch) {
		t.Fatalf("corrupted Has: expected ErrDigestMismatch, got %v", err)
	}
	if err := s.Put(ctx, d, good); !errors.Is(err, sharedstore.ErrDigestMismatch) {
		t.Fatalf("re-Put over corrupted existing object: expected ErrDigestMismatch, got %v", err)
	}

	// Publish valid generation, then corrupt one facet object -> LoadHeadGeneration fails closed.
	subj := testSubject("ada-01")
	ep, _, err := s.AcquirePublishFence(ctx, subj, "inst-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	inc := testIncarnation(subj, "inst-a", self.IncarnationRolePrimary, clk.Now())
	c1 := stageGeneration(t, s, subj, "alpha", 1, "gen-1", "", "op-1", "t1", emptyWM(t), clk.Now())
	if _, err := s.Publish(ctx, inc, ep, nil, c1); err != nil {
		t.Fatal(err)
	}
	if err := mc.CorruptRaw(s.ObjectKey(c1.Facets[2].ObjectRef.Digest), []byte(`{"tampered":1}`)); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := s.Reader().LoadHeadGeneration(ctx, subj, "alpha"); !errors.Is(err, self.ErrCorrupt) {
		t.Fatalf("LoadHeadGeneration with corrupt facet: expected ErrCorrupt, got %v", err)
	}

	// Strict JSON & key-binding check on subject coordinator record (wrong-case key & spoofed subject).
	subjKey := s.SubjectKey(subj)
	ent, err := mc.Get(ctx, subjKey)
	if err != nil {
		t.Fatal(err)
	}
	// Wrong-case JSON key "OwnerId".
	badCase := strings.Replace(string(ent.Value), `"ownerId"`, `"OwnerId"`, 1)
	if err := mc.CorruptRaw(subjKey, []byte(badCase)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.GetHead(ctx, subj, "alpha"); !errors.Is(err, self.ErrCorrupt) {
		t.Fatalf("wrong-case coordinator key: expected ErrCorrupt, got %v", err)
	}
	// AcquirePublishFence must NOT overwrite a corrupt subject record.
	if _, _, err := s.AcquirePublishFence(ctx, subj, "inst-b", 10*time.Second); !errors.Is(err, self.ErrCorrupt) {
		t.Fatalf("AcquirePublishFence over corrupt record: expected ErrCorrupt, got %v", err)
	}

	// Spoofed subject inside valid JSON under subjKey.
	var obj map[string]any
	if err := json.Unmarshal(ent.Value, &obj); err != nil {
		t.Fatal(err)
	}
	obj["subject"] = map[string]any{"tenant": "demo", "subject": "ada-other"}
	spoofed, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	if err := mc.CorruptRaw(subjKey, spoofed); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.GetHead(ctx, subj, "alpha"); !errors.Is(err, self.ErrCorrupt) {
		t.Fatalf("spoofed subject in coordinator record: expected ErrCorrupt, got %v", err)
	}
}

func manifestDigestForGen(t *testing.T, g self.Generation) self.Digest {
	t.Helper()
	_, pubD, err := self.ComputeGenerationPublicationIdentity(g)
	if err != nil {
		t.Fatal(err)
	}
	cp := g.Clone()
	cp.PublicationDigest = pubD
	raw, err := self.CanonicalJSON(cp)
	if err != nil {
		t.Fatal(err)
	}
	return self.DigestBytes(raw)
}

func rewriteManifestPointers(t *testing.T, mc *sharedstore.MemCAS, subjKey, oldMD, newMD string) {
	t.Helper()
	ent, err := mc.Get(context.Background(), subjKey)
	if err != nil {
		t.Fatal(err)
	}
	replaced := strings.ReplaceAll(string(ent.Value), oldMD, newMD)
	if replaced == string(ent.Value) {
		t.Fatalf("expected old manifest digest %s in %s", oldMD, subjKey)
	}
	if err := mc.CorruptRaw(subjKey, []byte(replaced)); err != nil {
		t.Fatal(err)
	}
}

func TestC10C18LoadObjectRejectsSwappedAndWrongGenManifestPointers(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC))
	wm := emptyWM(t)

	// Subtest 1: Cross-subject swapped manifest digest in headManifests, lineage, and intents.
	t.Run("CrossSubjectSwappedPointer", func(t *testing.T) {
		mc := sharedstore.NewMemCAS(sharedstore.WithMemClock(clk.Now))
		s, err := sharedstore.New(mc, enabledConfig(clk))
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()

		subjA := testSubject("ada-a")
		subjB := testSubject("ada-b")
		epA, _, err := s.AcquirePublishFence(ctx, subjA, "inst-a", 30*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		epB, _, err := s.AcquirePublishFence(ctx, subjB, "inst-b", 30*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		cA := stageGeneration(t, s, subjA, "alpha", 1, "gen-a1", "", "op-a1", "secret-a", wm, clk.Now())
		cABeta := stageGeneration(t, s, subjA, "beta", 1, "gen-ab1", "", "op-ab1", "sibling-beta", wm, clk.Now())
		cB := stageGeneration(t, s, subjB, "alpha", 1, "gen-b1", "", "op-b1", "secret-b", wm, clk.Now())
		if _, err := s.Publish(ctx, testIncarnation(subjA, "inst-a", self.IncarnationRolePrimary, clk.Now()), epA, nil, cA); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Publish(ctx, testIncarnation(subjA, "inst-a", self.IncarnationRolePrimary, clk.Now()), epA, nil, cABeta); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Publish(ctx, testIncarnation(subjB, "inst-b", self.IncarnationRolePrimary, clk.Now()), epB, nil, cB); err != nil {
			t.Fatal(err)
		}
		mdA := manifestDigestForGen(t, cA)
		mdABeta := manifestDigestForGen(t, cABeta)
		mdB := manifestDigestForGen(t, cB)
		childB := cB.Facets[0].ObjectRef.Digest

		// Positive check before corruption: A can load its own verified manifest.
		if _, err := s.Reader().LoadObject(ctx, subjA, "alpha", mdA); err != nil {
			t.Fatalf("LoadObject valid own manifest: %v", err)
		}

		// Point A's headManifest, lineage, and intent manifestDigest at B's valid manifest.
		rewriteManifestPointers(t, mc, s.SubjectKey(subjA), string(mdA), string(mdB))

		r := s.Reader()
		if raw, err := r.LoadObject(ctx, subjA, "alpha", mdB); !errors.Is(err, self.ErrCorrupt) || len(raw) != 0 {
			t.Fatalf("LoadObject(A, alpha, mdB) = (len=%d, %v), want ErrCorrupt", len(raw), err)
		}
		if raw, err := r.LoadObject(ctx, subjA, "alpha", childB); !errors.Is(err, self.ErrCorrupt) || len(raw) != 0 {
			t.Fatalf("LoadObject(A, alpha, childB) = (len=%d, %v), want ErrCorrupt", len(raw), err)
		}
		if _, _, _, err := r.LoadHeadGeneration(ctx, subjA, "alpha"); !errors.Is(err, self.ErrCorrupt) {
			t.Fatalf("LoadHeadGeneration(A, alpha) swapped: expected ErrCorrupt, got %v", err)
		}
		if _, err := r.LoadGeneration(ctx, subjA, "alpha", "gen-a1"); !errors.Is(err, self.ErrCorrupt) {
			t.Fatalf("LoadGeneration(A, alpha, gen-a1) swapped: expected ErrCorrupt, got %v", err)
		}
		// Unrelated sibling partition beta on A remains unaffected.
		if _, err := r.LoadObject(ctx, subjA, "beta", mdABeta); err != nil {
			t.Fatalf("LoadObject(A, beta, mdABeta) should remain valid: %v", err)
		}
	})

	// Subtest 2: Same-scope wrong-generation pointer (both with MaxLineage=1 evicted gen-1 so
	// no duplicate manifest exists in record, and MaxLineage=2 duplicate manifest).
	for _, maxLin := range []int{1, 2} {
		t.Run(fmt.Sprintf("SameScopeWrongGen_MaxLineage%d", maxLin), func(t *testing.T) {
			mc := sharedstore.NewMemCAS(sharedstore.WithMemClock(clk.Now))
			cfg := enabledConfig(clk)
			cfg.MaxLineage = maxLin
			cfg.MaxIntents = maxLin
			s, err := sharedstore.New(mc, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()

			subj := testSubject("ada-same")
			ep, _, err := s.AcquirePublishFence(ctx, subj, "inst-a", 30*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			inc := testIncarnation(subj, "inst-a", self.IncarnationRolePrimary, clk.Now())
			c1 := stageGeneration(t, s, subj, "alpha", 1, "gen-s1", "", "op-s1", "v1", wm, clk.Now())
			h1, err := s.Publish(ctx, inc, ep, nil, c1)
			if err != nil {
				t.Fatal(err)
			}
			clk.Advance(time.Second)
			c2 := stageGeneration(t, s, subj, "alpha", 2, "gen-s2", h1.GenerationID, "op-s2", "v2", wm, clk.Now())
			if _, err := s.Publish(ctx, inc, ep, &h1, c2); err != nil {
				t.Fatal(err)
			}
			md1 := manifestDigestForGen(t, c1)
			md2 := manifestDigestForGen(t, c2)
			child1 := c1.Facets[0].ObjectRef.Digest

			// Rewrite gen-s2's manifest pointer to point at gen-s1's valid same-scope manifest.
			rewriteManifestPointers(t, mc, s.SubjectKey(subj), string(md2), string(md1))

			r := s.Reader()
			if raw, err := r.LoadObject(ctx, subj, "alpha", md1); !errors.Is(err, self.ErrCorrupt) || len(raw) != 0 {
				t.Fatalf("LoadObject wrong-gen md1 = (len=%d, %v), want ErrCorrupt", len(raw), err)
			}
			if raw, err := r.LoadObject(ctx, subj, "alpha", child1); !errors.Is(err, self.ErrCorrupt) || len(raw) != 0 {
				t.Fatalf("LoadObject wrong-gen child1 = (len=%d, %v), want ErrCorrupt", len(raw), err)
			}
			if _, _, _, err := r.LoadHeadGeneration(ctx, subj, "alpha"); !errors.Is(err, self.ErrCorrupt) {
				t.Fatalf("LoadHeadGeneration wrong-gen: expected ErrCorrupt, got %v", err)
			}
		})
	}
}

func TestQuarantineRevocationIntentAndBounds(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC))
	mc := sharedstore.NewMemCAS(sharedstore.WithMemClock(clk.Now))
	cfg := enabledConfig(clk)
	cfg.MaxPartitions = 2
	cfg.MaxIntents = 2
	s, err := sharedstore.New(mc, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	subj := testSubject("ada-01")
	ep, _, err := s.AcquirePublishFence(ctx, subj, "inst-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	inc := testIncarnation(subj, "inst-a", self.IncarnationRolePrimary, clk.Now())
	wm0 := emptyWM(t)

	// Quarantine hold blocks GetHead & Publish on alpha only; beta stays unaffected.
	q := self.QuarantineRecord{
		Schema:        self.SchemaVersion,
		ID:            "q-1",
		Kind:          self.QuarantineCorruptObject,
		Subject:       subj,
		Partition:     "alpha",
		Diagnostic:    self.DiagCorrupt,
		Reason:        "corrupt facet detected",
		QuarantinedAt: clk.Now(),
	}
	if err := s.PutQuarantine(ctx, q); err != nil {
		t.Fatal(err)
	}
	// Cannot downgrade uncleared corrupt hold to uncertain via PutQuarantine.
	qDown := q
	qDown.Kind = self.QuarantineUncertainIntent
	if err := s.PutQuarantine(ctx, qDown); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("downgrade corrupt quarantine: expected ErrConflict, got %v", err)
	}
	if _, _, err := s.GetHead(ctx, subj, "alpha"); !errors.Is(err, sharedstore.ErrQuarantined) {
		t.Fatalf("GetHead quarantined alpha: expected ErrQuarantined, got %v", err)
	}
	cAlpha := stageGeneration(t, s, subj, "alpha", 1, "gen-a1", "", "op-a1", "a1", wm0, clk.Now())
	if _, err := s.Publish(ctx, inc, ep, nil, cAlpha); !errors.Is(err, sharedstore.ErrQuarantined) {
		t.Fatalf("Publish quarantined alpha: expected ErrQuarantined, got %v", err)
	}
	cBeta := stageGeneration(t, s, subj, "beta", 1, "gen-b1", "", "op-b1", "b1", wm0, clk.Now())
	if _, err := s.Publish(ctx, inc, ep, nil, cBeta); err != nil {
		t.Fatalf("Publish unquarantined beta: %v", err)
	}
	// Clear quarantine explicitly -> alpha unblocked.
	clk.Advance(time.Second)
	if err := s.ClearQuarantine(ctx, subj, "alpha", "q-1", clk.Now()); err != nil {
		t.Fatal(err)
	}
	hAlpha, err := s.Publish(ctx, inc, ep, nil, cAlpha)
	if err != nil {
		t.Fatalf("Publish alpha after clear: %v", err)
	}

	// MaxPartitions = 2 rejects 3rd partition.
	cGamma := stageGeneration(t, s, subj, "gamma", 1, "gen-g1", "", "op-g1", "g1", wm0, clk.Now())
	if _, err := s.Publish(ctx, inc, ep, nil, cGamma); !errors.Is(err, sharedstore.ErrBoundExceeded) {
		t.Fatalf("3rd partition with MaxPartitions=2: expected ErrBoundExceeded, got %v", err)
	}

	// Revocation advances watermark and rejects stale-watermark candidate and revoked source pin.
	rev := self.RevocationRecord{
		Schema:    self.SchemaVersion,
		ID:        "rev-1",
		Subject:   subj,
		Partition: "alpha",
		SourceID:  "src-mem",
		Revision:  1,
		RevokedAt: clk.Now(),
	}
	if err := s.PutRevocation(ctx, rev); err != nil {
		t.Fatal(err)
	}
	// Idempotent re-put succeeds (even with non-UTC location).
	revLoc := rev
	revLoc.RevokedAt = rev.RevokedAt.In(time.FixedZone("UTC-5", -5*3600))
	if err := s.PutRevocation(ctx, revLoc); err != nil {
		t.Fatalf("idempotent PutRevocation: %v", err)
	}
	cStaleWM := stageGeneration(t, s, subj, "alpha", 2, "gen-a2", "gen-a1", "op-a2", "a2", wm0, clk.Now())
	if _, err := s.Publish(ctx, inc, ep, &hAlpha, cStaleWM); !errors.Is(err, self.ErrRevoked) {
		t.Fatalf("stale revocationWatermark: expected ErrRevoked, got %v", err)
	}
	wmAlpha, err := s.RevocationWatermark(ctx, subj, "alpha")
	if err != nil || wmAlpha == wm0 {
		t.Fatalf("alpha watermark = (%q, %v), want != %q", wmAlpha, err, wm0)
	}
	wmBeta, err := s.RevocationWatermark(ctx, subj, "beta")
	if err != nil || wmBeta != wm0 {
		t.Fatalf("beta watermark leaked alpha revocation: got %q want %q", wmBeta, wm0)
	}
	// Empty partition rejected (no wildcard).
	if _, err := s.ListRevocations(ctx, subj, ""); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("empty partition ListRevocations: expected ErrInvalid, got %v", err)
	}
	cRevSrc := stageGeneration(t, s, subj, "alpha", 2, "gen-a2", "gen-a1", "op-a2", "a2", wmAlpha, clk.Now())
	if _, err := s.Publish(ctx, inc, ep, &hAlpha, cRevSrc); !errors.Is(err, self.ErrRevoked) {
		t.Fatalf("candidate referencing revoked source: expected ErrRevoked, got %v", err)
	}
	// Reader.LoadHeadGeneration must fail closed with DiagPinChanged/ErrRevoked on revoked head.
	if _, _, _, err := s.Reader().LoadHeadGeneration(ctx, subj, "alpha"); !errors.Is(err, self.ErrRevoked) {
		t.Fatalf("LoadHeadGeneration on revoked alpha head: expected ErrRevoked, got %v", err)
	}
	// Historical LoadGeneration remains readable (matching self.LocalPublisher.LoadGeneration).
	if _, err := s.Reader().LoadGeneration(ctx, subj, "alpha", "gen-a1"); err != nil {
		t.Fatalf("LoadGeneration historical revoked alpha: %v", err)
	}

	// Fabricated IntentCommitted rejected by PutIntent.
	fakeHead := self.HeadValue{
		Schema:               self.SchemaVersion,
		Subject:              subj,
		Partition:            "beta",
		GenerationID:         "gen-fake",
		Sequence:             2,
		LogicalDigest:        self.DigestBytes([]byte(`{"f":1}`)),
		OwnerEpoch:           ep,
		PublicationOperation: "op-fake",
		ParentID:             "gen-b1",
	}
	fakeIntent := self.PublicationIntent{
		Schema:            self.SchemaVersion,
		OperationID:       "op-fake",
		Subject:           subj,
		Partition:         "beta",
		ExpectedParentID:  "gen-b1",
		ExpectedSequence:  1,
		GenerationID:      "gen-fake",
		Sequence:          2,
		LogicalDigest:     fakeHead.LogicalDigest,
		PublicationDigest: fakeHead.LogicalDigest,
		CutDigest:         fakeHead.LogicalDigest,
		ManifestDigest:    fakeHead.LogicalDigest,
		OwnerEpoch:        ep,
		InstanceID:        "inst-a",
		State:             self.IntentCommitted,
		CommittedHead:     &fakeHead,
		ObjectDigests:     []self.Digest{},
		CreatedAt:         clk.Now(),
		UpdatedAt:         clk.Now(),
	}
	if err := s.PutIntent(ctx, fakeIntent); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("fabricated IntentCommitted: expected ErrConflict, got %v", err)
	}
	// Cannot silently drop pending intents when MaxIntents=2 is full.
	p1 := fakeIntent
	p1.OperationID = "op-pend-1"
	p1.GenerationID = "gen-p1"
	p1.State = self.IntentPending
	p1.CommittedHead = nil
	p2 := p1
	p2.OperationID = "op-pend-2"
	p2.GenerationID = "gen-p2"
	p3 := p1
	p3.OperationID = "op-pend-3"
	p3.GenerationID = "gen-p3"
	if err := s.PutIntent(ctx, p1); err != nil {
		t.Fatal(err)
	}
	if err := s.PutIntent(ctx, p2); err != nil {
		t.Fatal(err)
	}
	if err := s.PutIntent(ctx, p3); !errors.Is(err, sharedstore.ErrBoundExceeded) {
		t.Fatalf("3rd pending intent with MaxIntents=2: expected ErrBoundExceeded, got %v", err)
	}
	// Brand-new non-committed intent at or below current head sequence rejected.
	pStale := p1
	pStale.OperationID = "op-stale-seq"
	pStale.ExpectedSequence = 0
	pStale.ExpectedParentID = ""
	pStale.Sequence = 1
	pStale.GenerationID = "gen-stale-seq"
	if err := s.PutIntent(ctx, pStale); !errors.Is(err, sharedstore.ErrIntentConflict) {
		t.Fatalf("new pending intent at/below head seq: expected ErrIntentConflict, got %v", err)
	}
	// Uncleared quarantine with non-nil ClearedAt rejected.
	ts := clk.Now()
	qBad := q
	qBad.ID = "q-bad-ts"
	qBad.Cleared = false
	qBad.ClearedAt = &ts
	if err := s.PutQuarantine(ctx, qBad); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("uncleared quarantine with ClearedAt: expected ErrInvalid, got %v", err)
	}
	// Subject-wide revocation affects both alpha and beta, not another subject.
	if err := s.PutRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-subj", Subject: subj,
		SourceID: "src-other", Revision: 2, RevokedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	wmBeta2, err := s.RevocationWatermark(ctx, subj, "beta")
	if err != nil || wmBeta2 == wm0 {
		t.Fatalf("subject-wide revocation did not update beta watermark: %q (%v)", wmBeta2, err)
	}
	wmOther, err := s.RevocationWatermark(ctx, testSubject("ada-other"), "beta")
	if err != nil || wmOther != wm0 {
		t.Fatalf("subject-wide revocation leaked to other subject: %q (%v)", wmOther, err)
	}
	// Abort p1 and p2 so terminal intents can be pruned before advancing beta seq 2.
	p1.State = self.IntentAborted
	if err := s.PutIntent(ctx, p1); err != nil {
		t.Fatalf("abort p1: %v", err)
	}
	p2.State = self.IntentAborted
	if err := s.PutIntent(ctx, p2); err != nil {
		t.Fatalf("abort p2: %v", err)
	}
	// Duplicate GenerationID in retained lineage rejected (seq 2 on beta reusing gen-b1's ancestor after advancing).
	cBeta2 := stageGeneration(t, s, subj, "beta", 2, "gen-b2", "gen-b1", "op-b2", "b2", wmBeta2, clk.Now())
	hBeta, ok, err := s.GetHead(ctx, subj, "beta")
	if err != nil || !ok {
		t.Fatal(err)
	}
	hBeta2, err := s.Publish(ctx, inc, ep, &hBeta, cBeta2)
	if err != nil {
		t.Fatalf("publish beta seq 2: %v", err)
	}
	dupGenHead := self.HeadValue{
		Schema: self.SchemaVersion, Subject: subj, Partition: "beta",
		GenerationID: "gen-b1", Sequence: 3, LogicalDigest: hBeta.LogicalDigest,
		OwnerEpoch: ep, PublicationOperation: "op-b3-dupgen", ParentID: hBeta2.GenerationID,
	}
	if _, err := s.CompareAndSwapHead(ctx, &hBeta2, dupGenHead); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("duplicate generationId in retained lineage: expected ErrConflict, got %v", err)
	}
	// ScratchQuotaBytes exceeded rejected before staging manifest.
	smallRP := self.DefaultRetentionPolicy()
	smallRP.ScratchQuotaBytes = 64
	qCfg := enabledConfig(clk)
	qCfg.RetentionPolicy = &smallRP
	sQuota, err := sharedstore.New(mc, qCfg)
	if err != nil {
		t.Fatal(err)
	}
	epQ, _, err := sQuota.AcquirePublishFence(ctx, subj, "inst-q", 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	cOver := stageGeneration(t, sQuota, subj, "beta", 3, "gen-over", hBeta2.GenerationID, "op-over", "over", wmBeta2, clk.Now())
	if _, err := sQuota.Publish(ctx, testIncarnation(subj, "inst-q", self.IncarnationRolePrimary, clk.Now()), epQ, &hBeta2, cOver); !errors.Is(err, self.ErrBudgetExceeded) {
		t.Fatalf("ScratchQuotaBytes overflow: expected ErrBudgetExceeded, got %v", err)
	}
}

func TestLocalPublisherCompatibilityAndRecordSizeBound(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC))
	mc := sharedstore.NewMemCAS(sharedstore.WithMemClock(clk.Now))

	// MaxRecordBytes bound enforced before CAS commit.
	tinyCfg := enabledConfig(clk)
	tinyCfg.MaxRecordBytes = 64
	sTiny, err := sharedstore.New(mc, tinyCfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := sTiny.AcquirePublishFence(ctx, testSubject("ada-tiny"), "inst-a", 10*time.Second); !errors.Is(err, sharedstore.ErrRecordTooLarge) {
		t.Fatalf("tiny MaxRecordBytes: expected ErrRecordTooLarge, got %v", err)
	}

	// Store satisfies self.LocalPublisher narrow ports end-to-end.
	s, err := sharedstore.New(mc, enabledConfig(clk))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	rp := self.DefaultRetentionPolicy()
	subj := testSubject("ada-lp")
	ep, tok, err := s.AcquirePublishFence(ctx, subj, "inst-lp", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	lp, err := self.NewLocalPublisher(self.LocalPublisherConfig{
		Objects:         s,
		Heads:           s,
		Coordinator:     s,
		FenceToken:      tok,
		Intents:         s,
		Revocations:     s,
		Quarantine:      s,
		RetentionPolicy: &rp,
		Clock:           clk.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	c1 := stageGeneration(t, s, subj, "alpha", 1, "gen-lp1", "", "op-lp1", "lp1", emptyWM(t), clk.Now())
	h1, err := lp.Publish(ctx, testIncarnation(subj, "inst-lp", self.IncarnationRolePrimary, clk.Now()), ep, nil, c1)
	if err != nil {
		t.Fatalf("LocalPublisher.Publish over sharedstore: %v", err)
	}
	got, ok, err := s.GetHead(ctx, subj, "alpha")
	if err != nil || !ok || got != h1 {
		t.Fatalf("GetHead = (%+v, %v, %v), want %+v", got, ok, err, h1)
	}
	it, ok, err := s.GetIntent(ctx, subj, "alpha", "op-lp1")
	if err != nil || !ok || it.State != self.IntentCommitted {
		t.Fatalf("GetIntent = (%+v, %v, %v), want committed", it, ok, err)
	}
}

func TestC11C20RevocationEligibilityParity(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock(time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC))
	mc := sharedstore.NewMemCAS(sharedstore.WithMemClock(clk.Now))
	s, err := sharedstore.New(mc, enabledConfig(clk))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	assertRevoked := func(label string, err error) {
		t.Helper()
		if !errors.Is(err, self.ErrRevoked) {
			t.Fatalf("%s: expected ErrRevoked, got %v", label, err)
		}
		var se *self.SuiError
		if !errors.As(err, &se) || se.Code != self.DiagPinChanged {
			t.Fatalf("%s: expected DiagPinChanged, got %v", label, err)
		}
	}

	subj := testSubject("ada-01")
	ep, _, err := s.AcquirePublishFence(ctx, subj, "inst-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	inc := testIncarnation(subj, "inst-a", self.IncarnationRolePrimary, clk.Now())
	wm0 := emptyWM(t)

	c1 := stageGeneration(t, s, subj, "alpha", 1, "gen-1", "", "op-1", "v1", wm0, clk.Now())
	h1, err := s.Publish(ctx, inc, ep, nil, c1)
	if err != nil {
		t.Fatal(err)
	}
	cBeta := stageGeneration(t, s, subj, "beta", 1, "gen-b1", "", "op-b1", "b1", wm0, clk.Now())
	if _, err := s.Publish(ctx, inc, ep, nil, cBeta); err != nil {
		t.Fatal(err)
	}

	// Revoke an unrelated source: alpha head stays eligible on LoadHeadGeneration.
	if err := s.PutRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-unrelated", Subject: subj, Partition: "alpha",
		SourceID: "src-unrelated", Revision: 1, RevokedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, ok, err := s.Reader().LoadHeadGeneration(ctx, subj, "alpha"); err != nil || !ok {
		t.Fatalf("unrelated revocation should not block alpha head: ok=%v err=%v", ok, err)
	}

	// Revoke src-mem on alpha: alpha LoadHeadGeneration fails, beta unaffected.
	if err := s.PutRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-mem", Subject: subj, Partition: "alpha",
		SourceID: "src-mem", Revision: 2, RevokedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	_, _, _, err = s.Reader().LoadHeadGeneration(ctx, subj, "alpha")
	assertRevoked("LoadHeadGeneration after PutRevocation", err)
	if _, _, ok, err := s.Reader().LoadHeadGeneration(ctx, subj, "beta"); err != nil || !ok {
		t.Fatalf("alpha revocation leaked to beta LoadHeadGeneration: ok=%v err=%v", ok, err)
	}

	wmAlpha, err := s.RevocationWatermark(ctx, subj, "alpha")
	if err != nil {
		t.Fatal(err)
	}

	buildOpt := func(genID, opID string, pinCov, covStatus self.CoverageStatus, deps []string) self.Generation {
		g := stageGeneration(t, s, subj, "alpha", 2, genID, h1.GenerationID, opID, genID, wmAlpha, clk.Now())
		g.Cut.SourcePins = []self.SourcePin{
			{
				SourceID: "src-keep", Placement: "primary", Lineage: "lin-k", Role: "primary",
				Schema: "v1", Boundary: "b1", Revision: "r1",
				Digest: self.DigestBytes([]byte(`{"pin":"keep"}`)), Required: true, Coverage: self.CoverageComplete,
			},
			{
				SourceID: "src-mem", Placement: "primary", Lineage: "lin-1", Role: "primary",
				Schema: "v1", Boundary: "b1", Revision: "r1",
				Digest: self.DigestBytes([]byte(`{"pin":"mem"}`)), Required: false, Coverage: pinCov,
			},
		}
		g.Coverage = []self.SourceCoverage{{SourceID: "src-mem", Required: false, Status: covStatus}}
		for i := range g.Facets {
			g.Facets[i].InputDependencies = deps
		}
		logical, lerr := self.ComputeLogicalDigest(subj, "alpha", g.Cut.PolicyRevision, g.Cut.ConfigRef, g.Facets, g.Coverage, g.Conflicts)
		if lerr != nil {
			t.Fatal(lerr)
		}
		g.LogicalDigest = logical
		return g
	}

	// Revoked optional pin marked CoverageUnavailable -> rejected.
	cUnavail := buildOpt("gen-2-unavail", "op-2-unavail", self.CoverageUnavailable, self.CoverageRevoked, []string{"src-keep"})
	_, err = s.Publish(ctx, inc, ep, &h1, cUnavail)
	assertRevoked("optional revoked pin with CoverageUnavailable", err)

	// Revoked gen.Coverage entry not marked CoverageRevoked -> rejected.
	cBadCov := buildOpt("gen-2-badcov", "op-2-badcov", self.CoverageRevoked, self.CoverageUnavailable, []string{"src-keep"})
	_, err = s.Publish(ctx, inc, ep, &h1, cBadCov)
	assertRevoked("gen.Coverage non-revoked status for revoked source", err)

	// Facet InputDependencies still referencing revoked source -> rejected.
	cBadDep := buildOpt("gen-2-baddep", "op-2-baddep", self.CoverageRevoked, self.CoverageRevoked, []string{"src-mem"})
	_, err = s.Publish(ctx, inc, ep, &h1, cBadDep)
	assertRevoked("facet InputDependencies referencing revoked source", err)

	// Optional revoked pin with CoverageRevoked, CoverageRevoked status, and clean deps -> passes.
	cOK := buildOpt("gen-2-ok", "op-2-ok", self.CoverageRevoked, self.CoverageRevoked, []string{"src-keep"})
	h2, err := s.Publish(ctx, inc, ep, &h1, cOK)
	if err != nil {
		t.Fatalf("optional revoked pin with CoverageRevoked should pass: %v", err)
	}
	if gotH, _, ok, err := s.Reader().LoadHeadGeneration(ctx, subj, "alpha"); err != nil || !ok || gotH != h2 {
		t.Fatalf("LoadHeadGeneration on clean CoverageRevoked successor = (%+v, %v, %v)", gotH, ok, err)
	}

	// Subject-wide revocation of src-mem also blocks beta LoadHeadGeneration.
	if err := s.PutRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-subj-mem", Subject: subj,
		SourceID: "src-mem", Revision: 3, RevokedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	_, _, _, err = s.Reader().LoadHeadGeneration(ctx, subj, "beta")
	assertRevoked("subject-wide revocation blocks beta LoadHeadGeneration", err)
}

func TestSharedStorePureStdlibPlusSelfImports(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(".", e.Name()), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", e.Name(), err)
		}
		for _, spec := range f.Imports {
			imp, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			first, _, _ := strings.Cut(imp, "/")
			if strings.Contains(first, ".") && imp != "github.com/WillBeebe/ada/self" {
				t.Fatalf("%s imports disallowed non-stdlib package %q", e.Name(), imp)
			}
		}
	}
}
