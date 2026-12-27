package localstore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada/adapters/self/localstore"
	"github.com/WillBeebe/ada/self"
)

func testSubject() self.Subject {
	return self.Subject{Tenant: "demo", ID: "ada-01"}
}

func testAudience(task string) self.Audience {
	return self.Audience{
		Tenant:       "demo",
		Subject:      "ada-01",
		Principal:    "operator-01",
		Conversation: "alpha",
		Purpose:      "review",
		Task:         task,
	}
}

func testCut(now time.Time, disclosureRev, revWatermark, cfgID string) self.Cut {
	aud := testAudience("task-1")
	return self.Cut{
		Subject:                aud.SubjectID(),
		Partition:              aud.PartitionKey(),
		ApprovedManifestDigest: self.DigestBytes([]byte("manifest-1")),
		MemoryPin:              "pin-1",
		PolicyRevision:         "policy-1",
		DisclosureRevision:     disclosureRev,
		ConfigRef:              self.ConfigRef{ID: cfgID, Revision: "r1", Digest: self.DigestBytes([]byte(cfgID))},
		AsOf:                   now.UTC(),
		SourcePins: []self.SourcePin{{
			SourceID: "builds", Placement: "main", Lineage: "lin-1",
			Role: "primary", Schema: "build/v1", Boundary: "seq:18",
			Revision: "r18", Digest: self.DigestBytes([]byte("builds-18")),
			Required: true, Coverage: self.CoverageComplete,
		}},
		RevocationWatermark: revWatermark,
	}
}

func seedFacetObjects(t *testing.T, ctx context.Context, st *localstore.Store, tag string) ([self.FacetCount]self.FacetRef, map[self.FacetKind][]byte) {
	t.Helper()
	var facets [self.FacetCount]self.FacetRef
	blobs := make(map[self.FacetKind][]byte, self.FacetCount)
	for i, k := range self.AllFacetKinds() {
		raw := []byte(fmt.Sprintf(`{"facet":%q,"tag":%q}`, k, tag))
		d := self.DigestBytes(raw)
		if err := st.Put(ctx, d, raw); err != nil {
			t.Fatalf("Put(%s): %v", k, err)
		}
		blobs[k] = raw
		facets[i] = self.FacetRef{
			Kind:              k,
			Schema:            self.SchemaVersion,
			LogicalDigest:     d,
			ObjectRef:         self.Ref{ID: fmt.Sprintf("obj-%s-%s", k, tag), Revision: "r1", Digest: d},
			InputDependencies: []string{"builds"},
		}
	}
	return facets, blobs
}

func buildTestGeneration(t *testing.T, cut self.Cut, facets [self.FacetCount]self.FacetRef, seq self.Uint64Str, parentID, opID string) self.Generation {
	t.Helper()
	cov := []self.SourceCoverage{{SourceID: "builds", Required: true, Status: self.CoverageComplete}}
	conf := []self.Conflict{}
	logDig, err := self.ComputeLogicalDigest(cut.Subject, cut.Partition, cut.PolicyRevision, cut.ConfigRef, facets, cov, conf)
	if err != nil {
		t.Fatalf("ComputeLogicalDigest: %v", err)
	}
	cutDig, err := self.ComputeCutDigest(cut)
	if err != nil {
		t.Fatalf("ComputeCutDigest: %v", err)
	}
	pubDig, err := self.ComputePublicationDigest(logDig, parentID, seq, cutDig, opID)
	if err != nil {
		t.Fatalf("ComputePublicationDigest: %v", err)
	}
	genID := self.ComputeGenerationID(pubDig)
	return self.Generation{
		Schema:               self.SchemaVersion,
		Subject:              cut.Subject,
		Partition:            cut.Partition,
		Sequence:             seq,
		GenerationID:         genID,
		ParentID:             parentID,
		LogicalDigest:        logDig,
		PublicationDigest:    pubDig,
		Cut:                  cut,
		Facets:               facets,
		Coverage:             cov,
		Conflicts:            conf,
		SourceIndexRef:       self.Ref{ID: "srcidx", Revision: "r1", Digest: self.DigestBytes([]byte("srcidx-" + genID))},
		EvaluatorVersion:     self.DefaultEvaluatorVersion,
		PublicationOperation: opID,
	}
}

func headFromGen(g self.Generation, ownerEpoch self.Uint64Str) self.HeadValue {
	return self.HeadValue{
		Schema:               self.SchemaVersion,
		Subject:              g.Subject,
		Partition:            g.Partition,
		GenerationID:         g.GenerationID,
		Sequence:             g.Sequence,
		LogicalDigest:        g.LogicalDigest,
		OwnerEpoch:           ownerEpoch,
		PublicationOperation: g.PublicationOperation,
		ParentID:             g.ParentID,
	}
}

func intentFromGen(g self.Generation, cutDig self.Digest, ownerEpoch self.Uint64Str, now time.Time) localstore.PublicationIntent {
	var expSeq self.Uint64Str
	if g.Sequence > 1 {
		expSeq = g.Sequence - 1
	}
	return localstore.PublicationIntent{
		Schema:                 self.SchemaVersion,
		OperationID:            g.PublicationOperation,
		Subject:                g.Subject,
		Partition:              g.Partition,
		ExpectedParentID:       g.ParentID,
		ExpectedSequence:       expSeq,
		CandidateGenerationID:  g.GenerationID,
		CandidateSequence:      g.Sequence,
		CandidateLogicalDigest: g.LogicalDigest,
		CutDigest:              cutDig,
		OwnerEpoch:             ownerEpoch,
		Status:                 localstore.IntentPending,
		CreatedAt:              now,
		UpdatedAt:              now,
	}
}

func forEachBackend(t *testing.T, fn func(t *testing.T, isDisk bool, dir string, openFn func(opts ...localstore.Option) (*localstore.Store, error))) {
	t.Helper()
	t.Run("memory", func(t *testing.T) {
		fn(t, false, "", func(opts ...localstore.Option) (*localstore.Store, error) {
			return localstore.NewMemory(opts...)
		})
	})
	t.Run("disk", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "localstore")
		fn(t, true, dir, func(opts ...localstore.Option) (*localstore.Store, error) {
			return localstore.Open(dir, opts...)
		})
	})
}

func TestObjectStoreHeadStoreAndCoordinatorDualMode(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	forEachBackend(t, func(t *testing.T, isDisk bool, _ string, openFn func(opts ...localstore.Option) (*localstore.Store, error)) {
		clk := now
		st, err := openFn(localstore.WithClock(func() time.Time { return clk }))
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer st.Close()

		ctx := context.Background()
		aud := testAudience("task-1")
		sub := aud.SubjectID()
		part := aud.PartitionKey()

		// ObjectStore roundtrip + idempotency + digest mismatch + size limit.
		payload := []byte(`{"hello":"sui"}`)
		dig := self.DigestBytes(payload)
		if has, err := st.Has(ctx, dig); err != nil || has {
			t.Fatalf("Has before Put: has=%v err=%v", has, err)
		}
		if err := st.Put(ctx, dig, payload); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if err := st.Put(ctx, dig, payload); err != nil {
			t.Fatalf("idempotent Put: %v", err)
		}
		if has, err := st.Has(ctx, dig); err != nil || !has {
			t.Fatalf("Has after Put: has=%v err=%v", has, err)
		}
		got, err := st.Get(ctx, dig)
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("Get: got=%q err=%v", got, err)
		}
		// Mutating returned slice must not mutate store.
		got[0] = 'X'
		got2, err := st.Get(ctx, dig)
		if err != nil || !bytes.Equal(got2, payload) {
			t.Fatalf("store mutated via returned slice: %q", got2)
		}

		if err := st.Put(ctx, self.DigestBytes([]byte("other")), payload); err == nil {
			t.Fatal("expected digest mismatch rejection")
		}
		oversized := bytes.Repeat([]byte("a"), self.MaxObjectBytes+1)
		if err := st.Put(ctx, self.DigestBytes(oversized), oversized); !errors.Is(err, self.ErrBudgetExceeded) {
			t.Fatalf("expected ErrBudgetExceeded, got %v", err)
		}

		// SubjectCoordinator fencing.
		ep0, err := st.CurrentEpoch(ctx, sub)
		if err != nil || ep0 != 0 {
			t.Fatalf("initial CurrentEpoch=%d err=%v", ep0, err)
		}
		ep1, tok1, err := st.AcquirePublishFence(ctx, sub, "inst-1", 5*time.Minute)
		if err != nil || ep1 != 1 || tok1 == "" {
			t.Fatalf("AcquirePublishFence: ep=%d tok=%q err=%v", ep1, tok1, err)
		}
		if err := st.ValidatePublishFence(ctx, sub, ep1, tok1); err != nil {
			t.Fatalf("ValidatePublishFence: %v", err)
		}
		if err := st.ValidatePublishFence(ctx, sub, ep1, "wrong-token"); !errors.Is(err, self.ErrStaleOwner) {
			t.Fatalf("expected stale owner for bad token, got %v", err)
		}

		// HeadStore CAS & negative edge cases (requiring matching manifest + objects).
		if _, ok, err := st.GetHead(ctx, sub, part); err != nil || ok {
			t.Fatalf("initial GetHead: ok=%v err=%v", ok, err)
		}
		facets1, _ := seedFacetObjects(t, ctx, st, "dual-g1")
		cut1 := testCut(clk, "disc-1", "rev-0", "cfg-a")
		g1 := buildTestGeneration(t, cut1, facets1, 1, "", "op-1")
		h1 := headFromGen(g1, ep1)

		// Missing manifest must fail closed before head becomes active.
		if _, err := st.CompareAndSwapHead(ctx, nil, h1); !errors.Is(err, localstore.ErrGenerationNotFound) {
			t.Fatalf("expected ErrGenerationNotFound for missing manifest, got %v", err)
		}
		if _, ok, _ := st.GetHead(ctx, sub, part); ok {
			t.Fatal("missing manifest must not commit head")
		}

		if err := st.SaveGeneration(ctx, g1); err != nil {
			t.Fatalf("SaveGeneration g1: %v", err)
		}
		// Mismatched manifest field (operation/digest) must fail closed.
		badMatch := h1
		badMatch.PublicationOperation = "op-mismatch"
		if _, err := st.CompareAndSwapHead(ctx, nil, badMatch); !errors.Is(err, self.ErrConflict) {
			t.Fatalf("expected ErrConflict for mismatched manifest, got %v", err)
		}

		if _, err := st.CompareAndSwapHead(ctx, nil, h1); err != nil {
			t.Fatalf("CAS h1: %v", err)
		}
		// Second nil-expected CAS must fail with stale owner.
		if cur, err := st.CompareAndSwapHead(ctx, nil, h1); !errors.Is(err, self.ErrStaleOwner) || cur != h1 {
			t.Fatalf("expected ErrStaleOwner & cur=h1, got cur=%+v err=%v", cur, err)
		}
		// Sequence decrement / non-monotonic / wrong parent / stale / future / expired fence rejected.
		badSeq := h1
		badSeq.GenerationID = "gen-2"
		badSeq.ParentID = g1.GenerationID
		badSeq.Sequence = 3
		if _, err := st.CompareAndSwapHead(ctx, &h1, badSeq); !errors.Is(err, self.ErrConflict) {
			t.Fatalf("expected ErrConflict for seq skip, got %v", err)
		}
		badParent := h1
		badParent.GenerationID = "gen-2"
		badParent.ParentID = "gen-wrong"
		badParent.Sequence = 2
		if _, err := st.CompareAndSwapHead(ctx, &h1, badParent); !errors.Is(err, self.ErrConflict) {
			t.Fatalf("expected ErrConflict for parent mismatch, got %v", err)
		}

		facets2, _ := seedFacetObjects(t, ctx, st, "dual-g2")
		g2 := buildTestGeneration(t, cut1, facets2, 2, g1.GenerationID, "op-2")
		if err := st.SaveGeneration(ctx, g2); err != nil {
			t.Fatalf("SaveGeneration g2: %v", err)
		}

		// Advance fence epoch and confirm both old epoch (< ep2) and future unissued epoch (> ep2) fail.
		ep2, tok2, err := st.AcquirePublishFence(ctx, sub, "inst-2", 5*time.Minute)
		if err != nil || ep2 != 2 {
			t.Fatalf("AcquirePublishFence ep2: %v", err)
		}
		staleHead := headFromGen(g2, ep1)
		if _, err := st.CompareAndSwapHead(ctx, &h1, staleHead); !errors.Is(err, self.ErrStaleOwner) {
			t.Fatalf("expected ErrStaleOwner for old epoch, got %v", err)
		}
		futureHead := headFromGen(g2, ep2+1)
		if _, err := st.CompareAndSwapHead(ctx, &h1, futureHead); !errors.Is(err, self.ErrStaleOwner) {
			t.Fatalf("expected ErrStaleOwner for future unissued epoch %d > %d, got %v", ep2+1, ep2, err)
		}

		// Fence expiring during HookBeforeHeadReplace must fail closed under CAS lock.
		h2 := headFromGen(g2, ep2)
		st.SetFaultHook(func(_ context.Context, pt localstore.HookPoint, _ string) error {
			if pt == localstore.HookBeforeHeadReplace {
				clk = clk.Add(6 * time.Minute)
			}
			return nil
		})
		if _, err := st.CompareAndSwapHead(ctx, &h1, h2); !errors.Is(err, self.ErrStaleOwner) {
			t.Fatalf("expected ErrStaleOwner when fence expires in HookBeforeHeadReplace, got %v", err)
		}
		st.SetFaultHook(nil)
		if err := st.ValidatePublishFence(ctx, sub, ep2, tok2); !errors.Is(err, self.ErrStaleOwner) {
			t.Fatalf("expected ErrStaleOwner after TTL expiry, got %v", err)
		}
		// Re-acquire valid fence ep3 and publish h2 cleanly.
		ep3, _, err := st.AcquirePublishFence(ctx, sub, "inst-3", 5*time.Minute)
		if err != nil || ep3 != 3 {
			t.Fatalf("AcquirePublishFence ep3: %v", err)
		}
		h2 = headFromGen(g2, ep3)
		if _, err := st.CompareAndSwapHead(ctx, &h1, h2); err != nil {
			t.Fatalf("CAS h2: %v", err)
		}

		if isDisk {
			if err := st.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			// Operations after Close must fail closed with ErrClosed.
			if _, _, err := st.GetHead(ctx, sub, part); !errors.Is(err, localstore.ErrClosed) {
				t.Fatalf("expected ErrClosed after Close, got %v", err)
			}
			reopened, err := openFn(localstore.WithClock(func() time.Time { return clk }))
			if err != nil {
				t.Fatalf("cold reopen: %v", err)
			}
			defer reopened.Close()
			gotHead, ok, err := reopened.GetHead(ctx, sub, part)
			if err != nil || !ok || gotHead != h2 {
				t.Fatalf("reopened GetHead: got=%+v ok=%v err=%v", gotHead, ok, err)
			}
			if ep, err := reopened.CurrentEpoch(ctx, sub); err != nil || ep != ep3 {
				t.Fatalf("reopened CurrentEpoch=%d want=%d err=%v", ep, ep3, err)
			}
			gotObj, err := reopened.Get(ctx, dig)
			if err != nil || !bytes.Equal(gotObj, payload) {
				t.Fatalf("reopened Get: %q err=%v", gotObj, err)
			}
		}
	})
}

func TestC03PublicationIdentityAndManifestIntegrity(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	forEachBackend(t, func(t *testing.T, isDisk bool, dir string, openFn func(opts ...localstore.Option) (*localstore.Store, error)) {
		st, err := openFn(localstore.WithClock(func() time.Time { return now }))
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer st.Close()

		ctx := context.Background()
		facets1, _ := seedFacetObjects(t, ctx, st, "v1")
		cutA := testCut(now, "disc-1", "rev-0", "cfg-a")
		g1 := buildTestGeneration(t, cutA, facets1, 1, "", "op-1")
		if err := st.SaveGeneration(ctx, g1); err != nil {
			t.Fatalf("SaveGeneration g1: %v", err)
		}
		h1 := headFromGen(g1, 1)
		if _, err := st.CompareAndSwapHead(ctx, nil, h1); err != nil {
			t.Fatalf("CAS h1: %v", err)
		}

		// Equal logical digest with distinct sequence/parent produces distinct publication identity.
		g2 := buildTestGeneration(t, cutA, facets1, 2, g1.GenerationID, "op-2")
		if g2.LogicalDigest != g1.LogicalDigest {
			t.Fatalf("expected equal LogicalDigest, got %s vs %s", g2.LogicalDigest, g1.LogicalDigest)
		}
		if g2.PublicationDigest == g1.PublicationDigest || g2.GenerationID == g1.GenerationID {
			t.Fatalf("expected distinct publication identity across sequence/parent")
		}

		// Equal logical digest with changed disclosureRevision (different CutDigest) -> distinct publication identity.
		cutB := testCut(now, "disc-2", "rev-0", "cfg-a")
		g2Disc := buildTestGeneration(t, cutB, facets1, 2, g1.GenerationID, "op-2")
		if g2Disc.LogicalDigest != g2.LogicalDigest {
			t.Fatalf("disclosure revision must not alter semantic LogicalDigest")
		}
		if g2Disc.PublicationDigest == g2.PublicationDigest {
			t.Fatalf("changed disclosureRevision/CutDigest must produce distinct PublicationDigest")
		}

		// Equal logical digest & cut & parent & seq with different operation ID -> distinct publication identity.
		g2OtherOp := buildTestGeneration(t, cutA, facets1, 2, g1.GenerationID, "op-2-alt")
		if g2OtherOp.PublicationDigest == g2.PublicationDigest {
			t.Fatalf("different operation ID must produce distinct PublicationDigest")
		}

		if err := st.SaveGeneration(ctx, g2); err != nil {
			t.Fatalf("SaveGeneration g2: %v", err)
		}
		if _, err := st.CompareAndSwapHead(ctx, &h1, headFromGen(g2, 1)); err != nil {
			t.Fatalf("CAS h2: %v", err)
		}

		// Reopen and verify generation loading + strict JSON validation.
		if isDisk {
			_ = st.Close()
			st, err = openFn(localstore.WithClock(func() time.Time { return now }))
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer st.Close()
		}
		loaded, err := st.LoadGeneration(ctx, g2.Subject, g2.Partition, g2.GenerationID)
		if err != nil || loaded.PublicationDigest != g2.PublicationDigest {
			t.Fatalf("LoadGeneration g2: err=%v pub=%s", err, loaded.PublicationDigest)
		}
		list, err := st.ListGenerations(ctx, g2.Subject, g2.Partition)
		if err != nil || len(list) != 2 || list[0].Sequence != 1 || list[1].Sequence != 2 {
			t.Fatalf("ListGenerations: len=%d err=%v", len(list), err)
		}

		if isDisk {
			// Corrupt a persisted head file with unknown JSON field -> cold reopen quarantines partition.
			_ = st.Close()
			partKey := ""
			headFiles, err := filepath.Glob(filepath.Join(dir, "heads", "*.json"))
			if err != nil || len(headFiles) != 1 {
				t.Fatalf("expected 1 head file, got %v err=%v", headFiles, err)
			}
			partKey = headFiles[0]
			rawHead, _ := os.ReadFile(partKey)
			corruptHead := bytes.Replace(rawHead, []byte(`}`), []byte(`,"unexpectedExtra":true}`), 1)
			if err := os.WriteFile(partKey, corruptHead, 0o600); err != nil {
				t.Fatal(err)
			}
			stCorrupt, err := openFn(localstore.WithClock(func() time.Time { return now }))
			if err != nil {
				t.Fatalf("open with corrupt head: %v", err)
			}
			defer stCorrupt.Close()
			if !stCorrupt.IsQuarantined() || !stCorrupt.IsPartitionQuarantined(g2.Subject, g2.Partition) {
				t.Fatal("expected corrupt head to trigger partition quarantine")
			}
			if _, _, err := stCorrupt.GetHead(ctx, g2.Subject, g2.Partition); err == nil {
				t.Fatal("expected GetHead to fail closed on quarantined corrupt head")
			}
		}
	})
}

func TestConcurrentPutAndPublishRace(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	forEachBackend(t, func(t *testing.T, _ bool, _ string, openFn func(opts ...localstore.Option) (*localstore.Store, error)) {
		st, err := openFn(localstore.WithClock(func() time.Time { return now }))
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer st.Close()

		ctx := context.Background()
		facets1, _ := seedFacetObjects(t, ctx, st, "race-base")
		cut := testCut(now, "disc-1", "rev-0", "cfg-a")
		g1 := buildTestGeneration(t, cut, facets1, 1, "", "op-1")
		h1 := headFromGen(g1, 1)
		if err := st.SaveGeneration(ctx, g1); err != nil {
			t.Fatalf("SaveGeneration g1: %v", err)
		}
		if _, err := st.CompareAndSwapHead(ctx, nil, h1); err != nil {
			t.Fatalf("CAS h1: %v", err)
		}

		// Race 8 concurrent publishers on parent h1; exactly 1 must win.
		const racers = 8
		var wins atomic.Int32
		var staleLosses atomic.Int32
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := 0; i < racers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				facetsR, _ := seedFacetObjects(t, ctx, st, fmt.Sprintf("racer-%d", idx))
				gR := buildTestGeneration(t, cut, facetsR, 2, h1.GenerationID, fmt.Sprintf("op-racer-%d", idx))
				if err := st.SaveGeneration(ctx, gR); err != nil {
					t.Errorf("concurrent SaveGeneration(%d): %v", idx, err)
					return
				}
				cand := headFromGen(gR, 1)
				if _, err := st.CompareAndSwapHead(ctx, &h1, cand); err == nil {
					wins.Add(1)
				} else if errors.Is(err, self.ErrStaleOwner) {
					staleLosses.Add(1)
				} else {
					t.Errorf("unexpected CAS error for racer %d: %v", idx, err)
				}
			}(i)
		}
		close(start)
		wg.Wait()

		if wins.Load() != 1 || staleLosses.Load() != racers-1 {
			t.Fatalf("expected 1 winner and %d stale losses, got wins=%d losses=%d", racers-1, wins.Load(), staleLosses.Load())
		}
	})
}
