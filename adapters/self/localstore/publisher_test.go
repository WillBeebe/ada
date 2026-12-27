package localstore_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"weak"

	"github.com/WillBeebe/ada/adapters/self/localstore"
	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater/durable"
)

func pubTestIncarnation(now time.Time, cfgID string) self.Incarnation {
	return self.Incarnation{
		Schema:     self.SchemaVersion,
		Subject:    testSubject(),
		InstanceID: "inst-pub-test",
		Role:       self.IncarnationRolePrimary,
		ConfigRef:  self.ConfigRef{ID: cfgID, Revision: "r1", Digest: self.DigestBytes([]byte("cfg-" + cfgID))},
		StartedAt:  now.UTC(),
	}
}

func pubTestPartitionKeyHex(subj self.Subject, part string) string {
	sum := sha256.Sum256([]byte(subj.Key() + "\x00" + part))
	return hex.EncodeToString(sum[:])
}

func pubTestIntentPath(root string, subj self.Subject, part, opID string) string {
	pk := pubTestPartitionKeyHex(subj, part)
	sum := sha256.Sum256([]byte("intent\x00" + opID))
	return filepath.Join(root, "intents", pk, hex.EncodeToString(sum[:])+".json")
}

func pubTestManifestPath(root string, subj self.Subject, part, genID string) string {
	pk := pubTestPartitionKeyHex(subj, part)
	sum := sha256.Sum256([]byte("gen\x00" + genID))
	return filepath.Join(root, "manifests", pk, hex.EncodeToString(sum[:])+".json")
}

func assertSuiDiagCode(t *testing.T, err error, want self.DiagnosticCode) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected *self.SuiError(%s), got nil", want)
	}
	var se *self.SuiError
	if !errors.As(err, &se) {
		t.Fatalf("expected *self.SuiError(%s), got %T: %v", want, err, err)
	}
	if se.Code != want {
		t.Fatalf("got diagnostic %q, want %q (err=%v)", se.Code, want, err)
	}
}

func pubTestStageFacets(
	t *testing.T,
	ctx context.Context,
	pub *self.LocalPublisher,
	subj self.Subject,
	partition string,
	tag string,
	depsByKind map[self.FacetKind][]string,
) [self.FacetCount]self.FacetRef {
	t.Helper()
	var facets [self.FacetCount]self.FacetRef
	for i, k := range self.AllFacetKinds() {
		deps := []string{"builds"}
		if custom, ok := depsByKind[k]; ok {
			deps = custom
		}
		body := []byte(fmt.Sprintf(`{"facet":%q,"partition":%q,"tag":%q}`, k, partition, tag))
		dig, err := pub.StageFacetPayload(ctx, self.FacetPayload{
			Schema:            self.SchemaVersion,
			Kind:              k,
			Subject:           subj,
			Partition:         partition,
			LogicalDigest:     self.DigestBytes(body),
			CanonicalJSON:     body,
			InputDependencies: deps,
		})
		if err != nil {
			t.Fatalf("StageFacetPayload(%s, %s): %v", k, tag, err)
		}
		facets[i] = self.FacetRef{
			Kind:              k,
			Schema:            self.SchemaVersion,
			LogicalDigest:     self.DigestBytes(body),
			ObjectRef:         self.Ref{ID: fmt.Sprintf("obj-%s-%s", k, tag), Revision: "r1", Digest: dig},
			InputDependencies: deps,
		}
	}
	return facets
}

type pubCandidateOpts struct {
	subject   self.Subject
	partition string
	seq       self.Uint64Str
	genID     string
	parentID  string
	opID      string
	revWM     string
	cfgID     string
	asOf      time.Time
	extraPins []self.SourcePin
	extraCov  []self.SourceCoverage
	deps      map[self.FacetKind][]string
	tag       string
}

func pubTestBuildCandidate(t *testing.T, ctx context.Context, pub *self.LocalPublisher, opts pubCandidateOpts) self.Generation {
	t.Helper()
	if opts.cfgID == "" {
		opts.cfgID = "cfg-a"
	}
	if opts.tag == "" {
		opts.tag = opts.genID
	}
	facets := pubTestStageFacets(t, ctx, pub, opts.subject, opts.partition, opts.tag, opts.deps)
	pins := []self.SourcePin{{
		SourceID: "builds", Placement: "main", Lineage: "lin-1",
		Role: "primary", Schema: "build/v1", Boundary: fmt.Sprintf("seq:%d", opts.seq),
		Revision: "r1", Digest: self.DigestBytes([]byte("builds-" + opts.tag)),
		Required: true, Coverage: self.CoverageComplete,
	}}
	pins = append(pins, opts.extraPins...)
	cov := []self.SourceCoverage{{SourceID: "builds", Required: true, Status: self.CoverageComplete}}
	cov = append(cov, opts.extraCov...)
	cfgRef := self.ConfigRef{ID: opts.cfgID, Revision: "r1", Digest: self.DigestBytes([]byte("cfg-" + opts.cfgID))}
	cut := self.Cut{
		Subject:                opts.subject,
		Partition:              opts.partition,
		ApprovedManifestDigest: self.DigestBytes([]byte("approved-manifest-v1")),
		MemoryPin:              "pin-1",
		PolicyRevision:         "policy-1",
		DisclosureRevision:     "disc-1",
		ConfigRef:              cfgRef,
		AsOf:                   opts.asOf.UTC(),
		SourcePins:             pins,
		RevocationWatermark:    opts.revWM,
	}
	conf := []self.Conflict{}
	logDig, err := self.ComputeLogicalDigest(opts.subject, opts.partition, cut.PolicyRevision, cfgRef, facets, cov, conf)
	if err != nil {
		t.Fatalf("ComputeLogicalDigest: %v", err)
	}
	cutDig, err := self.ComputeCutDigest(cut)
	if err != nil {
		t.Fatalf("ComputeCutDigest: %v", err)
	}
	pubDig, err := self.ComputePublicationDigest(logDig, opts.parentID, opts.seq, cutDig, opts.opID)
	if err != nil {
		t.Fatalf("ComputePublicationDigest: %v", err)
	}
	srcBody := []byte(fmt.Sprintf(`{"sourceIndex":%q,"partition":%q}`, opts.genID, opts.partition))
	srcDig, err := pub.StageObject(ctx, srcBody)
	if err != nil {
		t.Fatalf("StageObject(sourceIndex): %v", err)
	}
	return self.Generation{
		Schema:               self.SchemaVersion,
		Subject:              opts.subject,
		Partition:            opts.partition,
		Sequence:             opts.seq,
		GenerationID:         opts.genID,
		ParentID:             opts.parentID,
		LogicalDigest:        logDig,
		PublicationDigest:    pubDig,
		Cut:                  cut,
		Facets:               facets,
		Coverage:             cov,
		Conflicts:            conf,
		SourceIndexRef:       self.Ref{ID: "srcidx-" + opts.genID, Revision: "r1", Digest: srcDig},
		EvaluatorVersion:     self.DefaultEvaluatorVersion,
		PublicationOperation: opts.opID,
	}
}

func TestPublisherEndToEndColdReopenLockingAndSymlinks(t *testing.T) {
	now := time.Date(2026, 2, 1, 9, 0, 0, 0, time.UTC)
	clk := func() time.Time { return now }
	ctx := context.Background()
	pol := self.DefaultRetentionPolicy()
	dir := t.TempDir()

	// Unsupported lock fails closed on Open.
	if _, err := localstore.Open(filepath.Join(dir, "unsupported"), localstore.WithSimulatedUnsupportedLock()); !errors.Is(err, localstore.ErrLockUnsupported) {
		t.Fatalf("expected ErrLockUnsupported, got %v", err)
	}

	st, err := localstore.Open(dir, localstore.WithClock(clk))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	// Concurrent second Open on same dir must fail with ErrLockHeld.
	if _, lerr := localstore.Open(dir); !errors.Is(lerr, localstore.ErrLockHeld) {
		_ = st.Close()
		t.Fatalf("expected ErrLockHeld on concurrent open, got %v", lerr)
	}

	inc := pubTestIncarnation(now, "cfg-a")
	part := testAudience("task-1").PartitionKey()
	epoch, token, err := st.AcquirePublishFence(ctx, inc.Subject, inc.InstanceID, time.Hour)
	if err != nil {
		_ = st.Close()
		t.Fatalf("AcquirePublishFence: %v", err)
	}
	cfg, err := localstore.NewLocalPublisherConfig(st, &pol)
	if err != nil {
		_ = st.Close()
		t.Fatalf("NewLocalPublisherConfig: %v", err)
	}
	cfg.Coordinator = st
	cfg.FenceToken = token
	pub, err := self.NewLocalPublisher(cfg)
	if err != nil {
		_ = st.Close()
		t.Fatalf("NewLocalPublisher(cfg): %v", err)
	}

	wm, err := st.RevocationWatermark(ctx)
	if err != nil || wm == "" {
		_ = st.Close()
		t.Fatalf("RevocationWatermark: %q err=%v", wm, err)
	}
	wmScoped, err := cfg.Revocations.RevocationWatermark(ctx, inc.Subject, part)
	if err != nil || wmScoped == "" {
		_ = st.Close()
		t.Fatalf("scoped RevocationWatermark: %q err=%v", wmScoped, err)
	}

	g1 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
		subject: inc.Subject, partition: part, seq: 1, genID: "gen-1", opID: "op-1", revWM: wmScoped, asOf: now,
	})
	h1, err := pub.Publish(ctx, inc, epoch, nil, g1)
	if err != nil {
		_ = st.Close()
		t.Fatalf("Publish g1: %v", err)
	}
	g2 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
		subject: inc.Subject, partition: part, seq: 2, genID: "gen-2", parentID: g1.GenerationID, opID: "op-2", revWM: wmScoped, asOf: now,
	})
	h2, err := pub.Publish(ctx, inc, epoch, &h1, g2)
	if err != nil {
		_ = st.Close()
		t.Fatalf("Publish g2: %v", err)
	}

	// ReadOnly capability wrapper must never type-assert back to Publisher / *LocalPublisher.
	ro := pub.ReadOnly()
	if _, ok := ro.(self.Publisher); ok {
		_ = st.Close()
		t.Fatal("ReadOnly() improperly implements self.Publisher")
	}
	if _, ok := ro.(*self.LocalPublisher); ok {
		_ = st.Close()
		t.Fatal("ReadOnly() improperly type-asserts to *self.LocalPublisher")
	}
	if rh, rg, ok, rerr := ro.LoadHeadGeneration(ctx, inc.Subject, part); rerr != nil || !ok || rh != h2 || rg.GenerationID != "gen-2" {
		_ = st.Close()
		t.Fatalf("ro.LoadHeadGeneration: ok=%v h=%+v err=%v", ok, rh, rerr)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Cold reopen from disk with fresh Store and convenience NewLocalPublisher constructor.
	st2, err := localstore.Open(dir, localstore.WithClock(clk))
	if err != nil {
		t.Fatalf("reopen Open: %v", err)
	}
	defer st2.Close()

	pub2, err := localstore.NewLocalPublisher(st2, &pol)
	if err != nil {
		t.Fatalf("NewLocalPublisher after reopen: %v", err)
	}
	rh2, rg2, ok, err := pub2.LoadHeadGeneration(ctx, inc.Subject, part)
	if err != nil || !ok || rh2 != h2 || rg2.GenerationID != "gen-2" {
		t.Fatalf("LoadHeadGeneration after reopen: ok=%v h=%+v err=%v", ok, rh2, err)
	}
	loadedG1, err := pub2.LoadGeneration(ctx, inc.Subject, part, "gen-1")
	if err != nil || loadedG1.GenerationID != "gen-1" {
		t.Fatalf("LoadGeneration(gen-1) after reopen: %+v err=%v", loadedG1, err)
	}
	rawFacet, err := pub2.LoadObject(ctx, inc.Subject, part, loadedG1.Facets[0].ObjectRef.Digest)
	if err != nil || len(rawFacet) == 0 {
		t.Fatalf("LoadObject after reopen: len=%d err=%v", len(rawFacet), err)
	}

	// Advance fence & publish gen-3 after cold reopen cleanly.
	epoch2, token2, err := st2.AcquirePublishFence(ctx, inc.Subject, inc.InstanceID, time.Hour)
	if err != nil {
		t.Fatalf("AcquirePublishFence reopen: %v", err)
	}
	g3 := pubTestBuildCandidate(t, ctx, pub2, pubCandidateOpts{
		subject: inc.Subject, partition: part, seq: 3, genID: "gen-3", parentID: g2.GenerationID, opID: "op-3", revWM: wmScoped, asOf: now,
	})
	h3, err := pub2.PublishWithFence(ctx, inc, epoch2, token2, &h2, g3)
	if err != nil || h3.Sequence != 3 {
		t.Fatalf("PublishWithFence g3 after reopen: h=%+v err=%v", h3, err)
	}

	// Reject symlinks anywhere under the store root on cold reopen.
	_ = st2.Close()
	symTarget := filepath.Join(t.TempDir(), "outside.json")
	_ = os.WriteFile(symTarget, []byte("{}"), 0o600)
	symPath := filepath.Join(dir, "heads", "symlink-escape.json")
	if err := os.Symlink(symTarget, symPath); err != nil {
		t.Skipf("symlink creation not permitted in environment: %v", err)
	}
	if _, err := localstore.Open(dir); !errors.Is(err, localstore.ErrSymlink) {
		t.Fatalf("expected ErrSymlink on store containing symlink, got %v", err)
	}
}

func TestPublisherEndToEndCrashAtEveryStepAndUncertainDirSync(t *testing.T) {
	now := time.Date(2026, 2, 1, 10, 0, 0, 0, time.UTC)
	clk := func() time.Time { return now }
	ctx := context.Background()
	pol := self.DefaultRetentionPolicy()
	injectedErr := errors.New("injected publisher step crash")
	inc := pubTestIncarnation(now, "cfg-a")
	part := testAudience("task-crash").PartitionKey()

	t.Run("staging_manifest_intent_and_head_replace_hooks_before_and_after", func(t *testing.T) {
		dir := t.TempDir()
		faultFS := localstore.NewFaultFS(nil)
		st, err := localstore.Open(dir, localstore.WithClock(clk), localstore.WithDurableFS(faultFS))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		pub, err := localstore.NewLocalPublisher(st, &pol)
		if err != nil {
			_ = st.Close()
			t.Fatalf("NewLocalPublisher: %v", err)
		}
		wm, _ := localstore.NewLocalPublisherConfig(st, &pol)
		wmStr, _ := wm.Revocations.RevocationWatermark(ctx, inc.Subject, part)

		g1 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 1, genID: "gen-1", opID: "op-1", revWM: wmStr, asOf: now,
		})
		h1, err := pub.Publish(ctx, inc, 1, nil, g1)
		if err != nil {
			_ = st.Close()
			t.Fatalf("Publish g1: %v", err)
		}

		// 1. Before/after staging write (preserving orphan temp file across reopen).
		candPayload := self.FacetPayload{
			Schema: self.SchemaVersion, Kind: self.FacetKnowledge, Subject: inc.Subject, Partition: part,
			LogicalDigest: self.DigestBytes([]byte(`{"k":"staging-probe"}`)),
			CanonicalJSON: []byte(`{"k":"staging-probe"}`), InputDependencies: []string{"builds"},
		}
		for _, hp := range []localstore.HookPoint{localstore.HookBeforeStagingWrite, localstore.HookAfterStagingWrite} {
			if hp == localstore.HookAfterStagingWrite {
				faultFS.SetOrphanTempOnFail(true)
			}
			st.SetFaultHook(func(_ context.Context, pt localstore.HookPoint, _ string) error {
				if pt == hp {
					return injectedErr
				}
				return nil
			})
			if _, serr := pub.StageFacetPayload(ctx, candPayload); !errors.Is(serr, injectedErr) {
				_ = st.Close()
				t.Fatalf("expected injectedErr at %s, got %v", hp, serr)
			}
			faultFS.SetOrphanTempOnFail(false)
			if h, _, ok, gerr := pub.LoadHeadGeneration(ctx, inc.Subject, part); gerr != nil || !ok || h != h1 {
				_ = st.Close()
				t.Fatalf("head corrupted after %s: ok=%v h=%+v err=%v", hp, ok, h, gerr)
			}
		}
		st.SetFaultHook(nil)
		_ = st.Close()
		st, err = localstore.Open(dir, localstore.WithClock(clk), localstore.WithDurableFS(faultFS))
		if err != nil {
			t.Fatalf("reopen after staging crash: %v", err)
		}
		defer st.Close()
		pub, _ = localstore.NewLocalPublisher(st, &pol)
		if matches, _ := filepath.Glob(filepath.Join(dir, "objects", "*", ".tmp-*")); len(matches) != 0 {
			t.Fatalf("expected orphan staging temp files swept on reopen, got %v", matches)
		}

		// 2. Stage g2 facets cleanly, then fault before & after ManifestFlush.
		g2 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2", revWM: wmStr, asOf: now,
		})
		for _, hp := range []localstore.HookPoint{localstore.HookBeforeManifestFlush, localstore.HookAfterManifestFlush} {
			st.SetFaultHook(func(_ context.Context, pt localstore.HookPoint, _ string) error {
				if pt == hp {
					return injectedErr
				}
				return nil
			})
			if _, perr := pub.Publish(ctx, inc, 1, &h1, g2); !errors.Is(perr, injectedErr) {
				t.Fatalf("expected injectedErr at %s, got %v", hp, perr)
			}
			if h, _, ok, lerr := pub.LoadHeadGeneration(ctx, inc.Subject, part); lerr != nil || !ok || h != h1 {
				t.Fatalf("head changed during %s: ok=%v h=%+v err=%v", hp, ok, h, lerr)
			}
		}

		// 3. Before/after IntentRecord.
		st.SetFaultHook(func(_ context.Context, pt localstore.HookPoint, _ string) error {
			if pt == localstore.HookBeforeIntentRecord {
				return injectedErr
			}
			return nil
		})
		if _, perr := pub.Publish(ctx, inc, 1, &h1, g2); !errors.Is(perr, injectedErr) {
			t.Fatalf("expected injectedErr at HookBeforeIntentRecord, got %v", perr)
		}
		if res, rerr := pub.ReconcileIntent(ctx, inc.Subject, part, "op-2"); rerr != nil || res.Outcome != self.ReconcileAbsent {
			t.Fatalf("expected ReconcileAbsent after HookBeforeIntentRecord, got %+v err=%v", res, rerr)
		}

		st.SetFaultHook(func(_ context.Context, pt localstore.HookPoint, _ string) error {
			if pt == localstore.HookAfterIntentRecord {
				return injectedErr
			}
			return nil
		})
		if _, perr := pub.Publish(ctx, inc, 1, &h1, g2); !errors.Is(perr, injectedErr) {
			t.Fatalf("expected injectedErr at HookAfterIntentRecord, got %v", perr)
		}
		st.SetFaultHook(nil)
		// Reusing op-2 with changed binding must fail closed with DiagConflict / ErrConflict.
		g2Changed := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 2, genID: "gen-2-changed", parentID: h1.GenerationID, opID: "op-2", revWM: wmStr, asOf: now, tag: "changed-op2",
		})
		if _, perr := pub.Publish(ctx, inc, 1, &h1, g2Changed); !errors.Is(perr, self.ErrConflict) {
			t.Fatalf("expected ErrConflict reusing pending op-2 with changed binding, got %v", perr)
		}
		if res, rerr := pub.ReconcileIntent(ctx, inc.Subject, part, "op-2"); rerr != nil || res.Outcome != self.ReconcileAbsent {
			t.Fatalf("expected ReconcileAbsent after HookAfterIntentRecord, got %+v err=%v", res, rerr)
		}

		// 4. Before HeadReplace: head stays h1, no quarantine, proven absent.
		st.SetFaultHook(func(_ context.Context, pt localstore.HookPoint, _ string) error {
			if pt == localstore.HookBeforeHeadReplace {
				return injectedErr
			}
			return nil
		})
		if _, perr := pub.Publish(ctx, inc, 1, &h1, g2); !errors.Is(perr, injectedErr) {
			t.Fatalf("expected injectedErr at HookBeforeHeadReplace, got %v", perr)
		}
		if st.IsPartitionQuarantined(inc.Subject, part) {
			t.Fatal("HookBeforeHeadReplace must not quarantine partition")
		}
		st.SetFaultHook(nil)

		// 5. After HeadReplace: simulate crash before finalizeCommitted writes retention index,
		// then reopen cold and reconcile via ReconcileIntent without a second CAS.
		st.SetFaultHook(func(_ context.Context, pt localstore.HookPoint, _ string) error {
			if pt == localstore.HookAfterHeadReplace {
				faultFS.FailNext(durable.PhaseCreateTemp, "retention", injectedErr)
				return injectedErr
			}
			return nil
		})
		_, afterHeadErr := pub.Publish(ctx, inc, 1, &h1, g2)
		if afterHeadErr == nil {
			t.Fatal("expected Publish error when HookAfterHeadReplace and retention temp write fail")
		}
		st.SetFaultHook(nil)
		faultFS.Clear()
		_ = st.Close()

		stRe, err := localstore.Open(dir, localstore.WithClock(clk))
		if err != nil {
			t.Fatalf("reopen after HookAfterHeadReplace crash: %v", err)
		}
		defer stRe.Close()
		pubRe, err := localstore.NewLocalPublisher(stRe, &pol)
		if err != nil {
			t.Fatalf("NewLocalPublisher reopen: %v", err)
		}
		recRes, err := pubRe.ReconcileIntent(ctx, inc.Subject, part, "op-2")
		if err != nil || recRes.Outcome != self.ReconcileCommitted || recRes.Head == nil || recRes.Head.GenerationID != "gen-2" {
			t.Fatalf("expected ReconcileCommitted for op-2 after HookAfterHeadReplace crash, got %+v err=%v", recRes, err)
		}
		retryH2, err := pubRe.Publish(ctx, inc, 1, &h1, g2)
		if err != nil || retryH2 != *recRes.Head {
			t.Fatalf("idempotent retry g2 after reconciliation failed: h=%+v err=%v", retryH2, err)
		}
	})

	t.Run("uncertain_head_dir_sync_holds_across_cold_reopen_until_explicit_recovery", func(t *testing.T) {
		dir := t.TempDir()
		faultFS := localstore.NewFaultFS(nil)
		st, err := localstore.Open(dir, localstore.WithClock(clk), localstore.WithDurableFS(faultFS))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		pub, _ := localstore.NewLocalPublisher(st, &pol)
		cfg, _ := localstore.NewLocalPublisherConfig(st, &pol)
		wmStr, _ := cfg.Revocations.RevocationWatermark(ctx, inc.Subject, part)

		g1 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 1, genID: "gen-1", opID: "op-1", revWM: wmStr, asOf: now,
		})
		h1, err := pub.Publish(ctx, inc, 1, nil, g1)
		if err != nil {
			_ = st.Close()
			t.Fatalf("Publish g1: %v", err)
		}
		g2 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2", revWM: wmStr, asOf: now,
		})

		faultFS.FailNext(durable.PhaseSyncDir, "heads", errors.New("syncdir failed after rename"))
		_, syncErr := pub.Publish(ctx, inc, 1, &h1, g2)
		assertSuiDiagCode(t, syncErr, self.DiagOutcomeUncertain)
		if !errors.Is(syncErr, self.ErrOutcomeUncertain) {
			_ = st.Close()
			t.Fatalf("expected ErrOutcomeUncertain on head SyncDir failure, got %v", syncErr)
		}
		_ = st.Close()

		// Cold reopen MUST preserve uncertain_dir_sync hold (page cache visibility cannot clear it).
		st2, err := localstore.Open(dir, localstore.WithClock(clk))
		if err != nil {
			t.Fatalf("reopen after SyncDir fault: %v", err)
		}
		defer st2.Close()
		pub2, _ := localstore.NewLocalPublisher(st2, &pol)
		if _, _, _, lerr := pub2.LoadHeadGeneration(ctx, inc.Subject, part); !errors.Is(lerr, self.ErrOutcomeUncertain) {
			t.Fatalf("expected ErrOutcomeUncertain on LoadHeadGeneration while dir sync held, got %v", lerr)
		}
		if res, rerr := pub2.ReconcileIntent(ctx, inc.Subject, part, "op-2"); rerr != nil || res.Outcome != self.ReconcileUncertain {
			t.Fatalf("expected ReconcileUncertain while dir sync held, got %+v err=%v", res, rerr)
		}
		// Blind new operation also blocked fail-closed.
		gBlind := pubTestBuildCandidate(t, ctx, pub2, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 3, genID: "gen-3-blind", parentID: "gen-2", opID: "op-3-blind", revWM: wmStr, asOf: now,
		})
		if _, berr := pub2.Publish(ctx, inc, 1, nil, gBlind); berr == nil {
			t.Fatal("expected blind Publish blocked while dir sync hold active")
		}

		// Explicit durability recovery clears uncertain_dir_sync holds and unlocks op-2 reconciliation.
		if err := st2.ReconcileDurability(ctx); err != nil {
			t.Fatalf("ReconcileDurability: %v", err)
		}
		res2, err := pub2.ReconcileIntent(ctx, inc.Subject, part, "op-2")
		if err != nil || res2.Outcome != self.ReconcileCommitted || res2.Head == nil || res2.Head.GenerationID != "gen-2" {
			t.Fatalf("expected ReconcileCommitted after ReconcileDurability, got %+v err=%v", res2, err)
		}
		rh, rg, ok, err := pub2.LoadHeadGeneration(ctx, inc.Subject, part)
		if err != nil || !ok || rh.GenerationID != "gen-2" || rg.GenerationID != "gen-2" {
			t.Fatalf("LoadHeadGeneration after recovery: ok=%v h=%+v err=%v", ok, rh, err)
		}
	})
}

func TestPublisherEndToEndPostCommitAckLossAndMissingIntentReconciliation(t *testing.T) {
	now := time.Date(2026, 2, 1, 11, 0, 0, 0, time.UTC)
	clk := func() time.Time { return now }
	ctx := context.Background()
	pol := self.DefaultRetentionPolicy()
	inc := pubTestIncarnation(now, "cfg-a")
	part := testAudience("task-ack").PartitionKey()

	t.Run("post_commit_ack_loss_reconciles_after_recovery", func(t *testing.T) {
		dir := t.TempDir()
		st, err := localstore.Open(dir, localstore.WithClock(clk))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		pub, _ := localstore.NewLocalPublisher(st, &pol)
		cfg, _ := localstore.NewLocalPublisherConfig(st, &pol)
		wmStr, _ := cfg.Revocations.RevocationWatermark(ctx, inc.Subject, part)

		g1 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 1, genID: "gen-1", opID: "op-1", revWM: wmStr, asOf: now,
		})
		st.SetFaultHook(func(_ context.Context, pt localstore.HookPoint, _ string) error {
			if pt == localstore.HookPostCommitAckLoss {
				return errors.New("lost ack over local IPC")
			}
			return nil
		})
		_, ackErr := pub.Publish(ctx, inc, 1, nil, g1)
		assertSuiDiagCode(t, ackErr, self.DiagOutcomeUncertain)
		if !errors.Is(ackErr, localstore.ErrPostCommitAckLoss) || !errors.Is(ackErr, self.ErrOutcomeUncertain) {
			_ = st.Close()
			t.Fatalf("expected ErrPostCommitAckLoss + ErrOutcomeUncertain, got %v", ackErr)
		}
		st.SetFaultHook(nil)
		_ = st.Close()

		// Cold reopen preserves quarantine hold; after ReconcileDurability, IntentCommitted is intact and idempotent retry commits cleanly.
		st2, err := localstore.Open(dir, localstore.WithClock(clk))
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer st2.Close()
		pub2, _ := localstore.NewLocalPublisher(st2, &pol)
		if res, rerr := pub2.ReconcileIntent(ctx, inc.Subject, part, "op-1"); rerr != nil || res.Outcome != self.ReconcileUncertain {
			t.Fatalf("expected ReconcileUncertain prior to recovery, got %+v err=%v", res, rerr)
		}
		if err := st2.ReconcileDurability(ctx); err != nil {
			t.Fatalf("ReconcileDurability: %v", err)
		}
		res, err := pub2.ReconcileIntent(ctx, inc.Subject, part, "op-1")
		if err != nil || res.Outcome != self.ReconcileCommitted || res.Head == nil || res.Head.GenerationID != "gen-1" {
			t.Fatalf("expected ReconcileCommitted after ack-loss recovery, got %+v err=%v", res, err)
		}
		h1, err := pub2.Publish(ctx, inc, 1, nil, g1)
		if err != nil || h1 != *res.Head {
			t.Fatalf("idempotent retry after ack-loss recovery failed: h=%+v err=%v", h1, err)
		}
	})

	t.Run("deleted_intent_file_reconciles_head_and_ancestry_and_blocks_changed_binding", func(t *testing.T) {
		dir := t.TempDir()
		st, err := localstore.Open(dir, localstore.WithClock(clk))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		pub, _ := localstore.NewLocalPublisher(st, &pol)
		cfg, _ := localstore.NewLocalPublisherConfig(st, &pol)
		wmStr, _ := cfg.Revocations.RevocationWatermark(ctx, inc.Subject, part)

		g1 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 1, genID: "gen-1", opID: "op-1", revWM: wmStr, asOf: now,
		})
		h1, err := pub.Publish(ctx, inc, 1, nil, g1)
		if err != nil {
			_ = st.Close()
			t.Fatalf("Publish g1: %v", err)
		}
		_ = st.Close()

		// Delete op-1's durable intent file from disk while it is current head.
		if err := os.Remove(pubTestIntentPath(dir, inc.Subject, part, "op-1")); err != nil {
			t.Fatalf("remove op-1 intent file: %v", err)
		}
		st2, err := localstore.Open(dir, localstore.WithClock(clk))
		if err != nil {
			t.Fatalf("reopen after intent deletion: %v", err)
		}
		pub2, _ := localstore.NewLocalPublisher(st2, &pol)

		res, err := pub2.ReconcileIntent(ctx, inc.Subject, part, "op-1")
		if err != nil || res.Outcome != self.ReconcileCommitted || res.ProvenInAncestry || res.Head == nil || *res.Head != h1 {
			_ = st2.Close()
			t.Fatalf("expected current-head ReconcileCommitted on missing intent, got %+v err=%v", res, err)
		}
		if retryH1, err := pub2.Publish(ctx, inc, 1, nil, g1); err != nil || retryH1 != h1 {
			_ = st2.Close()
			t.Fatalf("idempotent retry without intent file failed: h=%+v err=%v", retryH1, err)
		}

		// Advance head to gen-2 and gen-3, still with op-1 intent absent from disk -> proves ancestry!
		g2 := pubTestBuildCandidate(t, ctx, pub2, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2", revWM: wmStr, asOf: now,
		})
		h2, err := pub2.Publish(ctx, inc, 1, &h1, g2)
		if err != nil {
			_ = st2.Close()
			t.Fatalf("Publish g2: %v", err)
		}
		g3 := pubTestBuildCandidate(t, ctx, pub2, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 3, genID: "gen-3", parentID: h2.GenerationID, opID: "op-3", revWM: wmStr, asOf: now,
		})
		h3, err := pub2.Publish(ctx, inc, 1, &h2, g3)
		if err != nil {
			_ = st2.Close()
			t.Fatalf("Publish g3: %v", err)
		}
		_ = st2.Close()

		st3, err := localstore.Open(dir, localstore.WithClock(clk))
		if err != nil {
			t.Fatalf("reopen 3: %v", err)
		}
		defer st3.Close()
		pub3, _ := localstore.NewLocalPublisher(st3, &pol)
		ancRes, err := pub3.ReconcileIntent(ctx, inc.Subject, part, "op-1")
		if err != nil || ancRes.Outcome != self.ReconcileCommitted || !ancRes.ProvenInAncestry || ancRes.Head == nil || *ancRes.Head != h1 {
			t.Fatalf("expected ancestry ReconcileCommitted for op-1, got %+v err=%v", ancRes, err)
		}

		// Replay op-1 with a CHANGED payload on top of h3 -> must fail closed and quarantine!
		changedG4 := pubTestBuildCandidate(t, ctx, pub3, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 4, genID: "gen-4-reused", parentID: h3.GenerationID, opID: "op-1", revWM: wmStr, asOf: now, tag: "reused-op1",
		})
		_, replayErr := pub3.Publish(ctx, inc, 1, &h3, changedG4)
		assertSuiDiagCode(t, replayErr, self.DiagOutcomeUncertain)
		if !errors.Is(replayErr, self.ErrOutcomeUncertain) || !errors.Is(replayErr, self.ErrConflict) {
			t.Fatalf("expected ErrOutcomeUncertain + ErrConflict replaying lost op-1 with changed binding, got %v", replayErr)
		}
		if _, _, _, lerr := pub3.LoadHeadGeneration(ctx, inc.Subject, part); !errors.Is(lerr, self.ErrQuarantined) {
			t.Fatalf("expected quarantined partition after changed-binding replay, got %v", lerr)
		}
		if rawH, ok, _ := st3.InspectHeadRaw(ctx, inc.Subject, part); !ok || rawH != h3 {
			t.Fatalf("head mutated on rejected changed-binding replay: got %+v", rawH)
		}
	})
}

func TestPublisherEndToEndCorruptObjectAndManifestQuarantineSubjectIsolation(t *testing.T) {
	now := time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC)
	clk := func() time.Time { return now }
	ctx := context.Background()
	pol := self.DefaultRetentionPolicy()
	dir := t.TempDir()

	st, err := localstore.Open(dir, localstore.WithClock(clk))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	pub, _ := localstore.NewLocalPublisher(st, &pol)
	cfg, _ := localstore.NewLocalPublisherConfig(st, &pol)

	subjA := self.Subject{Tenant: "demo", ID: "ada-alpha"}
	subjB := self.Subject{Tenant: "demo", ID: "ada-beta"}
	sharedPartition := "shared-alpha-partition"
	incA := pubTestIncarnation(now, "cfg-a")
	incA.Subject = subjA
	incB := pubTestIncarnation(now, "cfg-b")
	incB.Subject = subjB

	wmA, _ := cfg.Revocations.RevocationWatermark(ctx, subjA, sharedPartition)
	wmB, _ := cfg.Revocations.RevocationWatermark(ctx, subjB, sharedPartition)

	gA1 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
		subject: subjA, partition: sharedPartition, seq: 1, genID: "genA-1", opID: "opA-1", revWM: wmA, asOf: now,
	})
	hA1, err := pub.Publish(ctx, incA, 1, nil, gA1)
	if err != nil {
		_ = st.Close()
		t.Fatalf("Publish gA1: %v", err)
	}
	gB1 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
		subject: subjB, partition: sharedPartition, seq: 1, genID: "genB-1", opID: "opB-1", revWM: wmB, asOf: now,
	})
	hB1, err := pub.Publish(ctx, incB, 1, nil, gB1)
	if err != nil {
		_ = st.Close()
		t.Fatalf("Publish gB1: %v", err)
	}

	// 1. Truncate Subject A's staged object during HookAfterStagingWrite -> DiagCorrupt;
	//    Subject A's valid hA1 stays readable and Subject B on the SAME partition name stays unaffected!
	st.SetFaultHook(func(_ context.Context, pt localstore.HookPoint, tempPath string) error {
		if pt == localstore.HookAfterStagingWrite {
			return os.Truncate(tempPath, 5)
		}
		return nil
	})
	_, truncErr := pub.StageFacetPayload(ctx, self.FacetPayload{
		Schema: self.SchemaVersion, Kind: self.FacetKnowledge, Subject: subjA, Partition: sharedPartition,
		LogicalDigest: self.DigestBytes([]byte(`{"subject":"A","tag":"trunc"}`)),
		CanonicalJSON: []byte(`{"subject":"A","tag":"trunc"}`), InputDependencies: []string{"builds"},
	})
	assertSuiDiagCode(t, truncErr, self.DiagCorrupt)
	st.SetFaultHook(nil)

	if rhA, _, ok, lerr := pub.LoadHeadGeneration(ctx, subjA, sharedPartition); lerr != nil || !ok || rhA != hA1 {
		_ = st.Close()
		t.Fatalf("Subject A prior head broken after staged truncation: ok=%v h=%+v err=%v", ok, rhA, lerr)
	}
	// Subject B publishes gB2 even on shared partition name without interference.
	gB2 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
		subject: subjB, partition: sharedPartition, seq: 2, genID: "genB-2", parentID: hB1.GenerationID, opID: "opB-2", revWM: wmB, asOf: now,
	})
	hB2, err := pub.Publish(ctx, incB, 1, &hB1, gB2)
	if err != nil {
		_ = st.Close()
		t.Fatalf("Subject B Publish gB2 blocked by Subject A staged truncation: %v", err)
	}

	// 2. Corrupt Subject A's persisted manifest file on disk -> Subject A quarantines cleanly,
	//    while Subject B (same partition name) continues Publish & LoadHeadGeneration across cold reopen!
	manPathA := pubTestManifestPath(dir, subjA, sharedPartition, "genA-1")
	if err := os.WriteFile(manPathA, []byte(`{"corrupt":true`), 0o600); err != nil {
		_ = st.Close()
		t.Fatalf("corrupt A manifest: %v", err)
	}
	if _, _, _, lerr := pub.LoadHeadGeneration(ctx, subjA, sharedPartition); lerr == nil {
		_ = st.Close()
		t.Fatal("expected Subject A LoadHeadGeneration to fail closed on corrupt manifest")
	}
	if _, _, okB, berr := pub.LoadHeadGeneration(ctx, subjB, sharedPartition); berr != nil || !okB {
		_ = st.Close()
		t.Fatalf("Subject B blocked by Subject A manifest quarantine: ok=%v err=%v", okB, berr)
	}

	_ = st.Close()
	st2, err := localstore.Open(dir, localstore.WithClock(clk))
	if err != nil {
		t.Fatalf("reopen after A manifest corruption: %v", err)
	}
	defer st2.Close()
	pub2, _ := localstore.NewLocalPublisher(st2, &pol)
	cfg2, _ := localstore.NewLocalPublisherConfig(st2, &pol)

	if _, _, _, lerr := pub2.LoadHeadGeneration(ctx, subjA, sharedPartition); !errors.Is(lerr, self.ErrQuarantined) {
		t.Fatalf("expected Subject A quarantined after reopen, got %v", lerr)
	}
	if qsA, _ := cfg2.Quarantine.ListQuarantines(ctx, subjA, sharedPartition); len(qsA) == 0 {
		t.Fatal("expected non-empty Subject A quarantine list after reopen")
	}
	if qsB, qberr := cfg2.Quarantine.ListQuarantines(ctx, subjB, sharedPartition); qberr != nil || len(qsB) != 0 {
		t.Fatalf("Subject B must have zero quarantines, got %+v err=%v", qsB, qberr)
	}
	rhB, _, okB, berr := pub2.LoadHeadGeneration(ctx, subjB, sharedPartition)
	if berr != nil || !okB || rhB != hB2 {
		t.Fatalf("Subject B LoadHeadGeneration after reopen failed: ok=%v h=%+v err=%v", okB, rhB, berr)
	}
	gB3 := pubTestBuildCandidate(t, ctx, pub2, pubCandidateOpts{
		subject: subjB, partition: sharedPartition, seq: 3, genID: "genB-3", parentID: hB2.GenerationID, opID: "opB-3", revWM: wmB, asOf: now,
	})
	if hB3, err := pub2.Publish(ctx, incB, 1, &hB2, gB3); err != nil || hB3.Sequence != 3 {
		t.Fatalf("Subject B Publish gB3 after reopen failed: h=%+v err=%v", hB3, err)
	}
}

func TestPublisherEndToEndBrokenAndMissingParentRejection(t *testing.T) {
	now := time.Date(2026, 2, 1, 13, 0, 0, 0, time.UTC)
	clk := func() time.Time { return now }
	ctx := context.Background()
	pol := self.DefaultRetentionPolicy()
	dir := t.TempDir()

	st, err := localstore.Open(dir, localstore.WithClock(clk))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()
	pub, _ := localstore.NewLocalPublisher(st, &pol)
	cfg, _ := localstore.NewLocalPublisherConfig(st, &pol)
	inc := pubTestIncarnation(now, "cfg-a")
	part := testAudience("task-parent").PartitionKey()
	wmStr, _ := cfg.Revocations.RevocationWatermark(ctx, inc.Subject, part)

	g1 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
		subject: inc.Subject, partition: part, seq: 1, genID: "gen-1", opID: "op-1", revWM: wmStr, asOf: now,
	})
	h1, err := pub.Publish(ctx, inc, 1, nil, g1)
	if err != nil {
		t.Fatalf("Publish g1: %v", err)
	}

	// 1. Expected head nil when head already exists -> rejected, h1 intact.
	g1Dup := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
		subject: inc.Subject, partition: part, seq: 1, genID: "gen-1-dup", opID: "op-dup", revWM: wmStr, asOf: now,
	})
	if _, err := pub.Publish(ctx, inc, 1, nil, g1Dup); !errors.Is(err, self.ErrConflict) && !errors.Is(err, self.ErrBrokenParent) && !errors.Is(err, self.ErrStaleOwner) {
		t.Fatalf("expected conflict/broken-parent with nil expected head when head exists, got %v", err)
	}

	// 2. Candidate parentID mismatches expected head -> rejected.
	gBadParent := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
		subject: inc.Subject, partition: part, seq: 2, genID: "gen-2-badp", parentID: "gen-nonexistent", opID: "op-badp", revWM: wmStr, asOf: now,
	})
	if _, err := pub.Publish(ctx, inc, 1, &h1, gBadParent); !errors.Is(err, self.ErrConflict) && !errors.Is(err, self.ErrBrokenParent) {
		t.Fatalf("expected parent mismatch rejection, got %v", err)
	}

	// 3. Expected parent pointing to missing/nonexistent generation -> rejected.
	fakeExpected := h1
	fakeExpected.GenerationID = "gen-missing-parent"
	gMissingParent := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
		subject: inc.Subject, partition: part, seq: 2, genID: "gen-2-misp", parentID: fakeExpected.GenerationID, opID: "op-misp", revWM: wmStr, asOf: now,
	})
	if _, err := pub.Publish(ctx, inc, 1, &fakeExpected, gMissingParent); err == nil {
		t.Fatal("expected broken/missing parent rejection")
	}

	// 4. Current head stays h1 untouched.
	if cur, _, ok, lerr := pub.LoadHeadGeneration(ctx, inc.Subject, part); lerr != nil || !ok || cur != h1 {
		t.Fatalf("head mutated after rejected parent writes: ok=%v cur=%+v err=%v", ok, cur, lerr)
	}
}

func TestPublisherEndToEndRestoreAsSuccessorMonotonic(t *testing.T) {
	now := time.Date(2026, 2, 1, 14, 0, 0, 0, time.UTC)
	clk := func() time.Time { return now }
	ctx := context.Background()
	pol := self.DefaultRetentionPolicy()
	dir := t.TempDir()

	st, err := localstore.Open(dir, localstore.WithClock(clk))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	pub, _ := localstore.NewLocalPublisher(st, &pol)
	cfg, _ := localstore.NewLocalPublisherConfig(st, &pol)
	inc := pubTestIncarnation(now, "cfg-a")
	part := testAudience("task-restore").PartitionKey()
	wm0, _ := cfg.Revocations.RevocationWatermark(ctx, inc.Subject, part)

	stmtPin := self.SourcePin{
		SourceID: "statements", Placement: "opt", Lineage: "lin-stmt",
		Role: "optional", Schema: "stmt/v1", Boundary: "seq:1",
		Revision: "r1", Digest: self.DigestBytes([]byte("stmt-1")),
		Required: false, Coverage: self.CoverageComplete,
	}
	stmtCov := self.SourceCoverage{SourceID: "statements", Required: false, Status: self.CoverageComplete}

	g1 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
		subject: inc.Subject, partition: part, seq: 1, genID: "gen-1", opID: "op-1", revWM: wm0, asOf: now,
		extraPins: []self.SourcePin{stmtPin},
		extraCov:  []self.SourceCoverage{stmtCov},
		deps:      map[self.FacetKind][]string{self.FacetKnowledge: {"builds", "statements"}},
	})
	h1, err := pub.Publish(ctx, inc, 1, nil, g1)
	if err != nil {
		_ = st.Close()
		t.Fatalf("Publish g1: %v", err)
	}
	g2 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
		subject: inc.Subject, partition: part, seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2", revWM: wm0, asOf: now.Add(time.Minute),
	})
	h2, err := pub.Publish(ctx, inc, 1, &h1, g2)
	if err != nil {
		_ = st.Close()
		t.Fatalf("Publish g2: %v", err)
	}
	g3 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
		subject: inc.Subject, partition: part, seq: 3, genID: "gen-3", parentID: h2.GenerationID, opID: "op-3", revWM: wm0, asOf: now.Add(2 * time.Minute),
	})
	h3, err := pub.Publish(ctx, inc, 1, &h2, g3)
	if err != nil {
		_ = st.Close()
		t.Fatalf("Publish g3: %v", err)
	}

	// Issue a revocation against optional source "statements" AFTER g1, plus DeleteOptionalData on separate optional note data.
	revWM, err := pub.RecordRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-stmt-1", Subject: inc.Subject, Partition: part,
		SourceID: "statements", Revision: 1, RevokedAt: now.Add(3 * time.Minute), Reason: "retracted",
	})
	if err != nil {
		_ = st.Close()
		t.Fatalf("RecordRevocation: %v", err)
	}
	optNoteDig, err := pub.StageObject(ctx, []byte(`{"optional":"scratch-note"}`))
	if err != nil {
		_ = st.Close()
		t.Fatalf("StageObject optional note: %v", err)
	}
	if err := st.DeleteOptionalData(ctx, inc.Subject, part, "scratch-notes", []self.Digest{optNoteDig}, h1.Sequence, "optional_data_deleted"); err != nil {
		_ = st.Close()
		t.Fatalf("DeleteOptionalData: %v", err)
	}
	if _, lerr := pub.LoadObject(ctx, inc.Subject, part, optNoteDig); !errors.Is(lerr, self.ErrTombstoned) {
		_ = st.Close()
		t.Fatalf("expected ErrTombstoned reading deleted optional object, got %v", lerr)
	}

	// Stale revocation watermark or missing rebuilt facet must be rejected before restore.
	if _, err := pub.RestoreAsSuccessor(ctx, self.RestoreAsSuccessorRequest{
		Incarnation: inc, OwnerEpoch: 1, ExpectedHead: h3, TargetGenerationID: "gen-1",
		NewGenerationID: "gen-4-stale", OperationID: "op-rest-stale", AsOf: now.Add(4 * time.Minute),
		ApprovedManifestDigest: self.DigestBytes([]byte("manifest-v2")), CurrentMemoryPin: "pin-2",
		CurrentPolicyRevision: "policy-2", CurrentDisclosureRev: "disc-2", CurrentConfigRef: self.ConfigRef{ID: "cfg-b"},
		CurrentRevocationWM: wm0, LiveLedgerCheckpoint: "L10", LiveHostStateRevision: "host-rev-10",
	}); err == nil {
		_ = st.Close()
		t.Fatal("expected RestoreAsSuccessor with stale revocation watermark to fail")
	}
	if _, err := pub.RestoreAsSuccessor(ctx, self.RestoreAsSuccessorRequest{
		Incarnation: inc, OwnerEpoch: 1, ExpectedHead: h3, TargetGenerationID: "gen-1",
		NewGenerationID: "gen-4-norebuild", OperationID: "op-rest-norebuild", AsOf: now.Add(4 * time.Minute),
		ApprovedManifestDigest: self.DigestBytes([]byte("manifest-v2")), CurrentMemoryPin: "pin-2",
		CurrentPolicyRevision: "policy-2", CurrentDisclosureRev: "disc-2", CurrentConfigRef: self.ConfigRef{ID: "cfg-b"},
		CurrentRevocationWM: revWM, LiveLedgerCheckpoint: "L10", LiveHostStateRevision: "host-rev-10",
	}); !errors.Is(err, self.ErrRevoked) {
		_ = st.Close()
		t.Fatalf("expected ErrRevoked restoring without rebuilt facet for revoked source, got %v", err)
	}

	cleanKnowBody := []byte(`{"facet":"knowledge","tag":"clean-rebuilt"}`)
	cleanKnowDig, err := pub.StageFacetPayload(ctx, self.FacetPayload{
		Schema: self.SchemaVersion, Kind: self.FacetKnowledge, Subject: inc.Subject, Partition: part,
		LogicalDigest: self.DigestBytes(cleanKnowBody), CanonicalJSON: cleanKnowBody, InputDependencies: []string{"builds"},
	})
	if err != nil {
		_ = st.Close()
		t.Fatalf("StageFacetPayload clean knowledge: %v", err)
	}
	rebuiltKnow := self.FacetRef{
		Kind: self.FacetKnowledge, Schema: self.SchemaVersion, LogicalDigest: self.DigestBytes(cleanKnowBody),
		ObjectRef: self.Ref{ID: "facet-knowledge-rebuilt", Revision: "r2", Digest: cleanKnowDig}, InputDependencies: []string{"builds"},
	}

	incV2 := pubTestIncarnation(now, "cfg-b")
	res, err := pub.RestoreAsSuccessor(ctx, self.RestoreAsSuccessorRequest{
		Incarnation: incV2, OwnerEpoch: 1, ExpectedHead: h3, TargetGenerationID: "gen-1",
		NewGenerationID: "gen-4", OperationID: "op-restore-4", AsOf: now.Add(4 * time.Minute),
		ApprovedManifestDigest: self.DigestBytes([]byte("manifest-v2")), CurrentMemoryPin: "pin-2",
		CurrentPolicyRevision: "policy-2", CurrentDisclosureRev: "disc-2", CurrentConfigRef: self.ConfigRef{ID: "cfg-b"},
		CurrentRevocationWM: revWM, LiveLedgerCheckpoint: "L10", LiveHostStateRevision: "host-rev-10",
		RebuiltFacets: map[self.FacetKind]self.FacetRef{self.FacetKnowledge: rebuiltKnow},
	})
	if err != nil {
		_ = st.Close()
		t.Fatalf("RestoreAsSuccessor: %v", err)
	}
	if res.Head.Sequence != 4 || res.Generation.Sequence != 4 || res.Head.ParentID != h3.GenerationID {
		_ = st.Close()
		t.Fatalf("RestoreAsSuccessor must increment sequence monotonically: head=%+v", res.Head)
	}
	if res.Generation.Cut.PolicyRevision != "policy-2" || res.Generation.Cut.DisclosureRevision != "disc-2" ||
		res.Generation.Cut.ConfigRef.ID != "cfg-b" || res.Generation.Cut.RevocationWatermark != revWM ||
		res.LiveLedgerCheckpoint != "L10" || res.HostStateRevision != "host-rev-10" ||
		!slices.Equal(res.ExcludedRevoked, []string{"statements"}) {
		_ = st.Close()
		t.Fatalf("RestoreAsSuccessor cut/anchor mismatch: res=%+v cut=%+v", res, res.Generation.Cut)
	}
	_ = st.Close()

	// Cold reopen: gen-4 head verifies cleanly; tombstoned gen-2 target cannot be restored.
	st2, err := localstore.Open(dir, localstore.WithClock(clk))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer st2.Close()
	pub2, _ := localstore.NewLocalPublisher(st2, &pol)
	lh, lg, ok, err := pub2.LoadHeadGeneration(ctx, inc.Subject, part)
	if err != nil || !ok || lh.GenerationID != "gen-4" || lg.Sequence != 4 {
		t.Fatalf("LoadHeadGeneration after restore reopen failed: ok=%v h=%+v err=%v", ok, lh, err)
	}
	if err := pub2.RecordTombstone(ctx, self.TombstoneRecord{
		Schema: self.SchemaVersion, ID: "ts-gen-2", Kind: self.TombstoneGeneration,
		Subject: inc.Subject, Partition: part, GenerationID: "gen-2", MaxSequence: 2,
		CreatedAt: now, RetainUntil: now.Add(time.Hour), Reason: "reclaimed",
	}); err != nil {
		t.Fatalf("RecordTombstone gen-2: %v", err)
	}
	if _, err := pub2.RestoreAsSuccessor(ctx, self.RestoreAsSuccessorRequest{
		Incarnation: incV2, OwnerEpoch: 1, ExpectedHead: res.Head, TargetGenerationID: "gen-2",
		NewGenerationID: "gen-5-tomb", OperationID: "op-restore-tomb", AsOf: now.Add(5 * time.Minute),
		ApprovedManifestDigest: self.DigestBytes([]byte("manifest-v2")), CurrentMemoryPin: "pin-2",
		CurrentPolicyRevision: "policy-2", CurrentDisclosureRev: "disc-2", CurrentConfigRef: self.ConfigRef{ID: "cfg-b"},
		CurrentRevocationWM: revWM, LiveLedgerCheckpoint: "L10", LiveHostStateRevision: "host-rev-10",
	}); !errors.Is(err, self.ErrTombstoned) {
		t.Fatalf("expected ErrTombstoned restoring tombstoned gen-2, got %v", err)
	}
}

func TestPublisherEndToEndRetentionGCPreservesLeasesTombstonesRevocationsAcrossReopen(t *testing.T) {
	baseTime := time.Date(2026, 2, 1, 15, 0, 0, 0, time.UTC)
	curTime := baseTime
	clk := func() time.Time { return curTime }
	ctx := context.Background()
	pol := self.RetentionPolicy{Schema: self.SchemaVersion, RetentionPeriod: 3 * time.Hour, MaxVersions: 2, ScratchQuotaBytes: 64 << 20}
	dir := t.TempDir()

	st, err := localstore.Open(dir, localstore.WithClock(clk))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	pub, _ := localstore.NewLocalPublisher(st, &pol)
	cfg, _ := localstore.NewLocalPublisherConfig(st, &pol)
	inc := pubTestIncarnation(baseTime, "cfg-a")
	partA := "gc-alpha"
	partB := "gc-beta"
	wmA, _ := cfg.Revocations.RevocationWatermark(ctx, inc.Subject, partA)
	wmB, _ := cfg.Revocations.RevocationWatermark(ctx, inc.Subject, partB)

	// Publish gen-1..gen-4 on alpha across advancing clock, plus a sibling partition beta.
	var prevA *self.HeadValue
	var gensA []self.Generation
	var headsA []self.HeadValue
	for i := 1; i <= 4; i++ {
		parent := ""
		if prevA != nil {
			parent = prevA.GenerationID
		}
		g := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
			subject: inc.Subject, partition: partA, seq: self.Uint64Str(i), genID: fmt.Sprintf("gen-%d", i),
			parentID: parent, opID: fmt.Sprintf("op-%d", i), revWM: wmA, asOf: curTime, tag: fmt.Sprintf("alpha-%d", i),
		})
		h, perr := pub.Publish(ctx, inc, 1, prevA, g)
		if perr != nil {
			_ = st.Close()
			t.Fatalf("Publish alpha gen-%d: %v", i, perr)
		}
		gensA = append(gensA, g)
		headsA = append(headsA, h)
		cp := h
		prevA = &cp
		curTime = curTime.Add(time.Hour)
	}
	gB1 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
		subject: inc.Subject, partition: partB, seq: 1, genID: "genB-1", opID: "opB-1", revWM: wmB, asOf: baseTime, tag: "beta-1",
	})
	if _, err := pub.Publish(ctx, inc, 1, nil, gB1); err != nil {
		_ = st.Close()
		t.Fatalf("Publish beta genB-1: %v", err)
	}

	// Stage an unreferenced orphan object.
	orphanDig, err := pub.StageObject(ctx, []byte(`{"orphan":true}`))
	if err != nil {
		_ = st.Close()
		t.Fatalf("StageObject orphan: %v", err)
	}

	// Persist a revocation & optional tombstone, plus lease gen-2 outside MaxVersions/RetentionPeriod.
	if _, err := pub.RecordRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-opt-gc", Subject: inc.Subject, Partition: partA,
		SourceID: "opt-notes", Revision: 1, RevokedAt: baseTime, Reason: "withdrawn",
	}); err != nil {
		_ = st.Close()
		t.Fatalf("RecordRevocation: %v", err)
	}
	optTombDig := self.DigestBytes([]byte(`{"opt-tomb":true}`))
	if err := pub.RecordTombstone(ctx, self.TombstoneRecord{
		Schema: self.SchemaVersion, ID: "ts-opt-gc", Kind: self.TombstoneOptionalData,
		Subject: inc.Subject, Partition: partA, TargetDigest: optTombDig, MaxSequence: 2,
		CreatedAt: baseTime, RetainUntil: baseTime.Add(10 * time.Hour), Reason: "deleted optional",
	}); err != nil {
		_ = st.Close()
		t.Fatalf("RecordTombstone optional: %v", err)
	}
	lease, err := pub.AcquireReaderLease(ctx, inc.Subject, partA, "gen-2", "lease-g2", "reader-a", 4*time.Hour)
	if err != nil {
		_ = st.Close()
		t.Fatalf("AcquireReaderLease(gen-2): %v", err)
	}

	// Run GC at baseTime+5h: gen-1 expired & unleased -> reclaimed; gen-2 leased -> preserved;
	// orphan object reclaimed; sibling beta & revocations preserved!
	curTime = baseTime.Add(5 * time.Hour)
	rep, err := pub.RunGC(ctx, inc.Subject, partA, curTime)
	if err != nil {
		_ = st.Close()
		t.Fatalf("RunGC: %v", err)
	}
	if !slices.Contains(rep.GenerationsReclaimed, "gen-1") || slices.Contains(rep.GenerationsReclaimed, "gen-2") {
		_ = st.Close()
		t.Fatalf("unexpected reclaimed generations: %+v", rep)
	}
	if !slices.Contains(rep.ObjectsReclaimed, orphanDig) || !slices.Contains(rep.ObjectsReclaimed, gensA[0].Facets[0].ObjectRef.Digest) {
		_ = st.Close()
		t.Fatalf("expected orphan and gen-1 objects reclaimed, got %+v", rep.ObjectsReclaimed)
	}
	if slices.Contains(rep.ObjectsReclaimed, gB1.Facets[0].ObjectRef.Digest) {
		_ = st.Close()
		t.Fatal("GC improperly reclaimed sibling partition beta's live object")
	}
	if rep.RevocationsPreserved < 1 {
		_ = st.Close()
		t.Fatalf("expected RevocationsPreserved >= 1, got %d", rep.RevocationsPreserved)
	}
	_ = st.Close()

	// Cold reopen: verify leased gen-2 loadable, reclaimed gen-1 tombstoned, lease/revocations intact, beta intact.
	st2, err := localstore.Open(dir, localstore.WithClock(clk))
	if err != nil {
		t.Fatalf("reopen after GC: %v", err)
	}
	defer st2.Close()
	pub2, _ := localstore.NewLocalPublisher(st2, &pol)
	cfg2, _ := localstore.NewLocalPublisherConfig(st2, &pol)

	if g2Loaded, err := pub2.LoadGeneration(ctx, inc.Subject, partA, "gen-2"); err != nil || g2Loaded.GenerationID != "gen-2" {
		t.Fatalf("leased gen-2 lost after reopen: %+v err=%v", g2Loaded, err)
	}
	if _, err := pub2.LoadGeneration(ctx, inc.Subject, partA, "gen-1"); !errors.Is(err, self.ErrTombstoned) {
		t.Fatalf("expected ErrTombstoned for reclaimed gen-1 after reopen, got %v", err)
	}
	if rev, err := pub2.IsRevoked(ctx, inc.Subject, partA, "opt-notes", "", nil); err != nil || !rev {
		t.Fatalf("expected revocation preserved after reopen: rev=%v err=%v", rev, err)
	}
	if leases, err := cfg2.Leases.ListActiveLeases(ctx, inc.Subject, partA, curTime); err != nil || len(leases) != 1 || leases[0].LeaseID != lease.LeaseID {
		t.Fatalf("expected active lease preserved after reopen: %+v err=%v", leases, err)
	}
	if _, _, okB, berr := pub2.LoadHeadGeneration(ctx, inc.Subject, partB); berr != nil || !okB {
		t.Fatalf("sibling beta head unreadable after alpha GC + reopen: ok=%v err=%v", okB, berr)
	}

	// Release lease and run GC again -> gen-2 now reclaimed safely while h4 stays active.
	if err := pub2.ReleaseReaderLease(ctx, inc.Subject, partA, lease.LeaseID); err != nil {
		t.Fatalf("ReleaseReaderLease: %v", err)
	}
	rep2, err := pub2.RunGC(ctx, inc.Subject, partA, curTime.Add(time.Minute))
	if err != nil {
		t.Fatalf("RunGC post-lease-release: %v", err)
	}
	if !slices.Contains(rep2.GenerationsReclaimed, "gen-2") {
		t.Fatalf("expected gen-2 reclaimed after lease release, got %+v", rep2.GenerationsReclaimed)
	}
	if lh, _, ok, err := pub2.LoadHeadGeneration(ctx, inc.Subject, partA); err != nil || !ok || lh != headsA[3] {
		t.Fatalf("active head broken after second GC: ok=%v h=%+v err=%v", ok, lh, err)
	}
}

func TestPublisherEndToEndSafeDisableDrill(t *testing.T) {
	now := time.Date(2026, 2, 1, 16, 0, 0, 0, time.UTC)
	clk := func() time.Time { return now }
	ctx := context.Background()
	pol := self.DefaultRetentionPolicy()
	dir := t.TempDir()

	// 1. Disabling persistence policy rejects persistent audience publication fail-closed (no silent unretained writes).
	stNoPol, err := localstore.Open(filepath.Join(dir, "nopol"), localstore.WithClock(clk), localstore.WithRequireRetentionPolicy(true))
	if err != nil {
		t.Fatalf("Open nopol: %v", err)
	}
	defer stNoPol.Close()
	pubNoPol, err := localstore.NewLocalPublisher(stNoPol, nil)
	if err != nil {
		t.Fatalf("NewLocalPublisher(nil policy): %v", err)
	}
	inc := pubTestIncarnation(now, "cfg-a")
	partMain := "disable-main"
	wmNoPol, _ := self.ComputeRevocationWatermark(nil)
	gNoPol := pubTestBuildCandidate(t, ctx, pubNoPol, pubCandidateOpts{
		subject: inc.Subject, partition: partMain, seq: 1, genID: "gen-nopol", opID: "op-nopol", revWM: wmNoPol, asOf: now,
	})
	if _, err := pubNoPol.Publish(ctx, inc, 1, nil, gNoPol); !errors.Is(err, self.ErrInvalid) && !errors.Is(err, localstore.ErrNoRetentionPolicy) {
		t.Fatalf("expected ErrInvalid / ErrNoRetentionPolicy without retention policy, got %v", err)
	}
	_ = stNoPol.Close()

	// 2. Full store with committed data, unresolved pending intent on secondary partition,
	//    tombstone & post-generation revocation on main partition -> close/disable -> read-only fallback honors denials.
	mainDir := filepath.Join(dir, "main")
	st, err := localstore.Open(mainDir, localstore.WithClock(clk))
	if err != nil {
		t.Fatalf("Open main: %v", err)
	}
	pub, _ := localstore.NewLocalPublisher(st, &pol)
	cfg, _ := localstore.NewLocalPublisherConfig(st, &pol)
	wm0, _ := cfg.Revocations.RevocationWatermark(ctx, inc.Subject, partMain)

	g1 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
		subject: inc.Subject, partition: partMain, seq: 1, genID: "gen-1", opID: "op-1", revWM: wm0, asOf: now,
	})
	h1, err := pub.Publish(ctx, inc, 1, nil, g1)
	if err != nil {
		_ = st.Close()
		t.Fatalf("Publish g1: %v", err)
	}

	// Leave an unresolved pending operation on a separate partition (HookAfterIntentRecord crash) so disable preserves it for owner reconciliation.
	partPending := "disable-pending"
	wmPend, _ := cfg.Revocations.RevocationWatermark(ctx, inc.Subject, partPending)
	gPend := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
		subject: inc.Subject, partition: partPending, seq: 1, genID: "gen-pend", opID: "op-pend", revWM: wmPend, asOf: now,
	})
	st.SetFaultHook(func(_ context.Context, pt localstore.HookPoint, _ string) error {
		if pt == localstore.HookAfterIntentRecord {
			return errors.New("crash before CAS while disabling")
		}
		return nil
	})
	if _, perr := pub.Publish(ctx, inc, 1, nil, gPend); perr == nil {
		_ = st.Close()
		t.Fatal("expected injected failure at HookAfterIntentRecord")
	}
	st.SetFaultHook(nil)

	// Stage candidate g2 and optional data before disable, then issue post-gen-1 revocation + optional deletion.
	g2 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
		subject: inc.Subject, partition: partMain, seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2", revWM: wm0, asOf: now.Add(time.Minute),
	})
	optNoteDig, err := pub.StageObject(ctx, []byte(`{"optional":"disable-note"}`))
	if err != nil {
		_ = st.Close()
		t.Fatalf("StageObject optional note: %v", err)
	}
	if err := st.DeleteOptionalData(ctx, inc.Subject, partMain, "scratch-notes", []self.Digest{optNoteDig}, h1.Sequence, "deleted_before_disable"); err != nil {
		_ = st.Close()
		t.Fatalf("DeleteOptionalData: %v", err)
	}
	if _, err := pub.RecordRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-builds-disable", Subject: inc.Subject, Partition: partMain,
		SourceID: "builds", Revision: 2, RevokedAt: now.Add(time.Minute), Reason: "denied before disable",
	}); err != nil {
		_ = st.Close()
		t.Fatalf("RecordRevocation: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close on disable: %v", err)
	}

	// Closed store blocks any stale/in-flight writer or reader cleanly with ErrClosed.
	if _, err := pub.Publish(ctx, inc, 1, &h1, g2); !errors.Is(err, localstore.ErrClosed) {
		t.Fatalf("expected ErrClosed on Publish after disable Close(), got %v", err)
	}
	if _, _, _, lerr := pub.LoadHeadGeneration(ctx, inc.Subject, partMain); !errors.Is(lerr, localstore.ErrClosed) {
		t.Fatalf("expected ErrClosed on LoadHeadGeneration after disable Close(), got %v", lerr)
	}

	// Fallback/reopened read-only checked reader still honors persisted revocations, tombstones, and preserves unresolved intents!
	stFallback, err := localstore.Open(mainDir, localstore.WithClock(clk))
	if err != nil {
		t.Fatalf("reopen fallback store: %v", err)
	}
	defer stFallback.Close()
	pubFallback, _ := localstore.NewLocalPublisher(stFallback, &pol)
	roFallback := pubFallback.ReadOnly()

	if _, _, _, lerr := roFallback.LoadHeadGeneration(ctx, inc.Subject, partMain); !errors.Is(lerr, self.ErrRevoked) {
		t.Fatalf("expected ErrRevoked on fallback checked read after disable, got %v", lerr)
	}
	if _, oerr := roFallback.LoadObject(ctx, inc.Subject, partMain, optNoteDig); !errors.Is(oerr, self.ErrTombstoned) {
		t.Fatalf("expected ErrTombstoned on deleted optional object after disable, got %v", oerr)
	}
	if rev, err := stFallback.IsRevoked(ctx, inc.Subject, partMain, "builds", "", ""); err != nil || !rev {
		t.Fatalf("expected fallback store IsRevoked=true, got rev=%v err=%v", rev, err)
	}
	if res, rerr := pubFallback.ReconcileIntent(ctx, inc.Subject, partPending, "op-pend"); rerr != nil || res.Outcome != self.ReconcileAbsent {
		t.Fatalf("expected unresolved op-pend preserved and cleanly reconcilable after disable, got %+v err=%v", res, rerr)
	}
}

func TestPublisherEndToEndIntentBridgeBindingAndLocking(t *testing.T) {
	now := time.Date(2026, 2, 1, 14, 0, 0, 0, time.UTC)
	clk := func() time.Time { return now }
	ctx := context.Background()
	pol := self.DefaultRetentionPolicy()
	inc := pubTestIncarnation(now, "cfg-bridge")
	part := testAudience("task-bridge-bind").PartitionKey()

	buildPendingIntent := func(t *testing.T, pub *self.LocalPublisher, g self.Generation, expectedParent string, expectedSeq self.Uint64Str, instID string) (self.PublicationIntent, self.HeadValue) {
		t.Helper()
		cutDig, err := self.ComputeCutDigest(g.Cut)
		if err != nil {
			t.Fatalf("ComputeCutDigest: %v", err)
		}
		canon, err := self.CanonicalJSON(g)
		if err != nil {
			t.Fatalf("CanonicalJSON: %v", err)
		}
		manDig, err := pub.StageObject(ctx, canon)
		if err != nil {
			t.Fatalf("StageObject(manifest): %v", err)
		}
		objDigs := []self.Digest{manDig, g.SourceIndexRef.Digest}
		for _, f := range g.Facets {
			objDigs = append(objDigs, f.ObjectRef.Digest)
		}
		pend := self.PublicationIntent{
			Schema:            self.SchemaVersion,
			OperationID:       g.PublicationOperation,
			Subject:           g.Subject,
			Partition:         g.Partition,
			ExpectedParentID:  expectedParent,
			ExpectedSequence:  expectedSeq,
			GenerationID:      g.GenerationID,
			Sequence:          g.Sequence,
			LogicalDigest:     g.LogicalDigest,
			PublicationDigest: g.PublicationDigest,
			CutDigest:         cutDig,
			ManifestDigest:    manDig,
			OwnerEpoch:        1,
			InstanceID:        instID,
			State:             self.IntentPending,
			ObjectDigests:     objDigs,
			CreatedAt:         now,
			UpdatedAt:         now,
		}
		head := self.HeadValue{
			Schema:               self.SchemaVersion,
			Subject:              g.Subject,
			Partition:            g.Partition,
			GenerationID:         g.GenerationID,
			Sequence:             g.Sequence,
			LogicalDigest:        g.LogicalDigest,
			OwnerEpoch:           1,
			PublicationOperation: g.PublicationOperation,
			ParentID:             g.ParentID,
		}
		return pend, head
	}

	assertIntentExact := func(t *testing.T, label string, got, want self.PublicationIntent) {
		t.Helper()
		if !got.SameBinding(want) ||
			got.PublicationDigest != want.PublicationDigest ||
			got.ManifestDigest != want.ManifestDigest ||
			got.GenerationID != want.GenerationID ||
			got.State != want.State ||
			got.InstanceID != want.InstanceID {
			t.Fatalf("%s: got intent %+v, want %+v", label, got, want)
		}
	}

	t.Run("rejects_conflicting_digests_and_generation_id_before_writes_and_across_reopen", func(t *testing.T) {
		dir := t.TempDir()
		st, err := localstore.Open(dir, localstore.WithClock(clk))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		pub, _ := localstore.NewLocalPublisher(st, &pol)
		cfg1, err := localstore.NewLocalPublisherConfig(st, &pol)
		if err != nil {
			_ = st.Close()
			t.Fatalf("NewLocalPublisherConfig 1: %v", err)
		}
		cfg2, err := localstore.NewLocalPublisherConfig(st, &pol)
		if err != nil {
			_ = st.Close()
			t.Fatalf("NewLocalPublisherConfig 2: %v", err)
		}
		wmStr, _ := cfg1.Revocations.RevocationWatermark(ctx, inc.Subject, part)

		g1 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 1, genID: "gen-1", opID: "op-1", revWM: wmStr, asOf: now,
		})
		h1, err := pub.Publish(ctx, inc, 1, nil, g1)
		if err != nil {
			_ = st.Close()
			t.Fatalf("Publish g1: %v", err)
		}

		orig, ok, err := cfg1.Intents.GetIntent(ctx, inc.Subject, part, "op-1")
		if err != nil || !ok || orig.State != self.IntentCommitted {
			_ = st.Close()
			t.Fatalf("GetIntent op-1: ok=%v err=%v intent=%+v", ok, err, orig)
		}

		// Produce valid alternate PublicationDigest & ManifestDigest from another staged candidate.
		gAlt := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 2, genID: "gen-alt", parentID: h1.GenerationID, opID: "op-alt", revWM: wmStr, asOf: now, tag: "alt",
		})
		pendAlt, _ := buildPendingIntent(t, pub, gAlt, h1.GenerationID, h1.Sequence, "inst-alt")
		if orig.PublicationDigest == pendAlt.PublicationDigest || orig.ManifestDigest == pendAlt.ManifestDigest {
			_ = st.Close()
			t.Fatal("expected distinct alternate digests")
		}

		// Mutate only PublicationDigest on committed intent (same and sibling config instances).
		badPub := orig
		badPub.PublicationDigest = pendAlt.PublicationDigest
		for _, targetCfg := range []struct {
			name string
			cfg  self.LocalPublisherConfig
		}{{"cfg1", cfg1}, {"cfg2", cfg2}} {
			if err := targetCfg.cfg.Intents.PutIntent(ctx, badPub); !errors.Is(err, localstore.ErrIntentConflict) || !errors.Is(err, self.ErrConflict) {
				_ = st.Close()
				t.Fatalf("%s: expected ErrIntentConflict + self.ErrConflict on PublicationDigest mutation, got %v", targetCfg.name, err)
			}
			got1, ok1, gerr1 := cfg1.Intents.GetIntent(ctx, inc.Subject, part, "op-1")
			got2, ok2, gerr2 := cfg2.Intents.GetIntent(ctx, inc.Subject, part, "op-1")
			if gerr1 != nil || !ok1 || gerr2 != nil || !ok2 {
				_ = st.Close()
				t.Fatalf("%s: GetIntent after PublicationDigest conflict failed: (%v,%v) (%v,%v)", targetCfg.name, ok1, gerr1, ok2, gerr2)
			}
			assertIntentExact(t, targetCfg.name+" immediate cfg1", got1, orig)
			assertIntentExact(t, targetCfg.name+" immediate cfg2", got2, orig)
		}

		// Mutate only ManifestDigest on committed intent.
		badMan := orig
		badMan.ManifestDigest = pendAlt.ManifestDigest
		if err := cfg2.Intents.PutIntent(ctx, badMan); !errors.Is(err, localstore.ErrIntentConflict) || !errors.Is(err, self.ErrConflict) {
			_ = st.Close()
			t.Fatalf("expected ErrIntentConflict on ManifestDigest mutation, got %v", err)
		}
		gotAfterMan, ok, err := cfg1.Intents.GetIntent(ctx, inc.Subject, part, "op-1")
		if err != nil || !ok {
			_ = st.Close()
			t.Fatalf("GetIntent after ManifestDigest conflict: ok=%v err=%v", ok, err)
		}
		assertIntentExact(t, "after ManifestDigest conflict", gotAfterMan, orig)

		// Mutate GenerationID on committed intent: must reject BEFORE writing sidecar, leaving zero ErrCorrupt.
		badGen := orig
		badGen.GenerationID = "gen-tampered"
		if err := cfg2.Intents.PutIntent(ctx, badGen); !errors.Is(err, localstore.ErrIntentConflict) || !errors.Is(err, self.ErrConflict) {
			_ = st.Close()
			t.Fatalf("expected ErrIntentConflict on GenerationID mutation, got %v", err)
		}
		gotAfterGen, ok, err := cfg1.Intents.GetIntent(ctx, inc.Subject, part, "op-1")
		if err != nil || !ok || errors.Is(err, self.ErrCorrupt) {
			_ = st.Close()
			t.Fatalf("expected non-corrupt GetIntent after GenerationID conflict, got ok=%v err=%v", ok, err)
		}
		assertIntentExact(t, "after GenerationID conflict", gotAfterGen, orig)

		// Mutate IntentPending replay against already-committed op-1 with changed ManifestDigest.
		badPendReplay := orig
		badPendReplay.State = self.IntentPending
		badPendReplay.CommittedHead = nil
		badPendReplay.ManifestDigest = pendAlt.ManifestDigest
		if err := cfg1.Intents.PutIntent(ctx, badPendReplay); !errors.Is(err, localstore.ErrIntentConflict) || !errors.Is(err, self.ErrConflict) {
			_ = st.Close()
			t.Fatalf("expected ErrIntentConflict on pending conflicting replay, got %v", err)
		}

		// Valid Pending -> Committed transition preserves immutable sidecar metadata (InstanceID, ObjectDigests)
		// and refuses non-matching digest mutation while still Pending, as well as Committed -> Pending downgrade.
		g2 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2", revWM: wmStr, asOf: now,
		})
		pend2, head2 := buildPendingIntent(t, pub, g2, h1.GenerationID, h1.Sequence, "inst-initial")
		if err := cfg1.Intents.PutIntent(ctx, pend2); err != nil {
			_ = st.Close()
			t.Fatalf("PutIntent pending op-2: %v", err)
		}
		badPend2 := pend2
		badPend2.PublicationDigest = pendAlt.PublicationDigest
		if err := cfg2.Intents.PutIntent(ctx, badPend2); !errors.Is(err, localstore.ErrIntentConflict) {
			_ = st.Close()
			t.Fatalf("expected ErrIntentConflict mutating pending op-2 PublicationDigest, got %v", err)
		}

		commit2 := pend2
		commit2.State = self.IntentCommitted
		commit2.CommittedHead = &head2
		commit2.InstanceID = "inst-transition-should-not-overwrite"
		commit2.ObjectDigests = []self.Digest{pend2.ManifestDigest}
		commit2.UpdatedAt = now.Add(2 * time.Minute)
		if err := cfg2.Intents.PutIntent(ctx, commit2); err != nil {
			_ = st.Close()
			t.Fatalf("PutIntent transition Pending->Committed op-2: %v", err)
		}
		want2 := commit2
		want2.InstanceID = "inst-initial"
		want2.ObjectDigests = pend2.ObjectDigests
		got2, ok, err := cfg1.Intents.GetIntent(ctx, inc.Subject, part, "op-2")
		if err != nil || !ok {
			_ = st.Close()
			t.Fatalf("GetIntent op-2 after transition: ok=%v err=%v", ok, err)
		}
		assertIntentExact(t, "op-2 transition metadata preserved", got2, want2)
		if !slices.Equal(got2.ObjectDigests, pend2.ObjectDigests) {
			_ = st.Close()
			t.Fatalf("ObjectDigests mutated across transition: got %v, want %v", got2.ObjectDigests, pend2.ObjectDigests)
		}
		// Matching-binding downgrade attempt Committed -> Pending is an idempotent no-op preserving Committed.
		if err := cfg1.Intents.PutIntent(ctx, pend2); err != nil {
			_ = st.Close()
			t.Fatalf("PutIntent Committed->Pending matching binding failed: %v", err)
		}
		got2AfterDowngrade, ok, err := cfg2.Intents.GetIntent(ctx, inc.Subject, part, "op-2")
		if err != nil || !ok || got2AfterDowngrade.State != self.IntentCommitted {
			_ = st.Close()
			t.Fatalf("expected IntentCommitted preserved after matching pending replay, got state=%v ok=%v err=%v", got2AfterDowngrade.State, ok, err)
		}
		_ = st.Close()

		// Cold reopen from disk must preserve exact unchanged original intents and still reject conflicts.
		stReopen, err := localstore.Open(dir, localstore.WithClock(clk))
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer stReopen.Close()
		cfgReopen, err := localstore.NewLocalPublisherConfig(stReopen, &pol)
		if err != nil {
			t.Fatalf("NewLocalPublisherConfig reopen: %v", err)
		}
		got1Reopen, ok1, err := cfgReopen.Intents.GetIntent(ctx, inc.Subject, part, "op-1")
		if err != nil || !ok1 {
			t.Fatalf("GetIntent op-1 after reopen: ok=%v err=%v", ok1, err)
		}
		assertIntentExact(t, "op-1 after cold reopen", got1Reopen, orig)

		got2Reopen, ok2, err := cfgReopen.Intents.GetIntent(ctx, inc.Subject, part, "op-2")
		if err != nil || !ok2 {
			t.Fatalf("GetIntent op-2 after reopen: ok=%v err=%v", ok2, err)
		}
		assertIntentExact(t, "op-2 after cold reopen", got2Reopen, want2)
		if !slices.Equal(got2Reopen.ObjectDigests, pend2.ObjectDigests) {
			t.Fatalf("op-2 ObjectDigests after cold reopen: got %v, want %v", got2Reopen.ObjectDigests, pend2.ObjectDigests)
		}

		for _, tc := range []struct {
			name   string
			intent self.PublicationIntent
		}{
			{"pub_digest", badPub},
			{"manifest_digest", badMan},
			{"generation_id", badGen},
		} {
			if err := cfgReopen.Intents.PutIntent(ctx, tc.intent); !errors.Is(err, localstore.ErrIntentConflict) {
				t.Fatalf("reopen %s: expected ErrIntentConflict, got %v", tc.name, err)
			}
		}
		got1Final, ok, err := cfgReopen.Intents.GetIntent(ctx, inc.Subject, part, "op-1")
		if err != nil || !ok {
			t.Fatalf("GetIntent op-1 final after reopen conflicts: ok=%v err=%v", ok, err)
		}
		assertIntentExact(t, "op-1 final after reopen conflicts", got1Final, orig)
	})

	t.Run("serializes_concurrent_conflicting_first_insertion_across_configs", func(t *testing.T) {
		for _, backend := range []string{"disk", "memory"} {
			t.Run(backend, func(t *testing.T) {
				var (
					st  *localstore.Store
					dir string
					err error
				)
				if backend == "disk" {
					dir = t.TempDir()
					st, err = localstore.Open(dir, localstore.WithClock(clk))
				} else {
					st, err = localstore.NewMemory(localstore.WithClock(clk))
				}
				if err != nil {
					t.Fatalf("open %s: %v", backend, err)
				}
				pub, _ := localstore.NewLocalPublisher(st, &pol)
				cfgA, err := localstore.NewLocalPublisherConfig(st, &pol)
				if err != nil {
					_ = st.Close()
					t.Fatalf("cfgA: %v", err)
				}
				cfgB, err := localstore.NewLocalPublisherConfig(st, &pol)
				if err != nil {
					_ = st.Close()
					t.Fatalf("cfgB: %v", err)
				}
				wmStr, _ := cfgA.Revocations.RevocationWatermark(ctx, inc.Subject, part)

				gA := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
					subject: inc.Subject, partition: part, seq: 1, genID: "gen-race-a", opID: "op-race", revWM: wmStr, asOf: now, tag: "race-a",
				})
				gB := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
					subject: inc.Subject, partition: part, seq: 1, genID: "gen-race-b", opID: "op-race", revWM: wmStr, asOf: now, tag: "race-b",
				})
				inA, _ := buildPendingIntent(t, pub, gA, "", 0, "inst-a")
				inB, _ := buildPendingIntent(t, pub, gB, "", 0, "inst-b")

				start := make(chan struct{})
				errs := make([]error, 2)
				var wg sync.WaitGroup
				wg.Add(2)
				go func() {
					defer wg.Done()
					<-start
					errs[0] = cfgA.Intents.PutIntent(ctx, inA)
				}()
				go func() {
					defer wg.Done()
					<-start
					errs[1] = cfgB.Intents.PutIntent(ctx, inB)
				}()
				close(start)
				wg.Wait()

				var (
					successes int
					conflicts int
					winner    self.PublicationIntent
				)
				for i, e := range errs {
					if e == nil {
						successes++
						if i == 0 {
							winner = inA
						} else {
							winner = inB
						}
					} else if errors.Is(e, localstore.ErrIntentConflict) && errors.Is(e, self.ErrConflict) {
						conflicts++
					} else {
						_ = st.Close()
						t.Fatalf("unexpected goroutine[%d] err: %v", i, e)
					}
				}
				if successes != 1 || conflicts != 1 {
					_ = st.Close()
					t.Fatalf("expected 1 success and 1 conflict, got errs=%v", errs)
				}

				gotA, okA, gerrA := cfgA.Intents.GetIntent(ctx, inc.Subject, part, "op-race")
				gotB, okB, gerrB := cfgB.Intents.GetIntent(ctx, inc.Subject, part, "op-race")
				if gerrA != nil || !okA || gerrB != nil || !okB {
					_ = st.Close()
					t.Fatalf("GetIntent after race failed: A=(%v,%v) B=(%v,%v)", okA, gerrA, okB, gerrB)
				}
				assertIntentExact(t, "race winner cfgA", gotA, winner)
				assertIntentExact(t, "race winner cfgB", gotB, winner)

				_ = st.Close()
				if backend == "disk" {
					st2, err := localstore.Open(dir, localstore.WithClock(clk))
					if err != nil {
						t.Fatalf("reopen after race: %v", err)
					}
					defer st2.Close()
					cfg2, _ := localstore.NewLocalPublisherConfig(st2, &pol)
					got2, ok2, gerr2 := cfg2.Intents.GetIntent(ctx, inc.Subject, part, "op-race")
					if gerr2 != nil || !ok2 {
						t.Fatalf("reopen GetIntent after race: ok=%v err=%v", ok2, gerr2)
					}
					assertIntentExact(t, "race winner cold reopen", got2, winner)
				}
			})
		}
	})

	t.Run("weak_reference_gc_reclaims_released_disk_memory_and_failed_bridge_stores", func(t *testing.T) {
		sharedDir := t.TempDir()
		var weakRefs []weak.Pointer[localstore.Store]

		// Repeated reopen on same disk dir plus independent disk dirs must never root released *Store values.
		for i := range 6 {
			dir := sharedDir
			if i%2 == 1 {
				dir = t.TempDir()
			}
			wp := pubTestDiskBridgeGCUnit(t, ctx, dir, inc, part, clk, now, &pol, i)
			weakRefs = append(weakRefs, wp)
		}

		// Discarded NewMemory stores with staged payloads must likewise be reclaimable via GC.
		for i := range 6 {
			wp := pubTestMemoryBridgeGCUnit(t, ctx, inc, part, clk, now, &pol, i)
			weakRefs = append(weakRefs, wp)
		}

		// Failed NewLocalPublisherConfig initialization must not register or retain *Store.
		failDir := t.TempDir()
		wpFail := pubTestFailedBridgeInitGCUnit(t, failDir, t.TempDir(), &pol)
		weakRefs = append(weakRefs, wpFail)

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			runtime.GC()
			runtime.Gosched()
			remaining := 0
			for _, wp := range weakRefs {
				if wp.Value() != nil {
					remaining++
				}
			}
			if remaining == 0 {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		alive := 0
		for _, wp := range weakRefs {
			if wp.Value() != nil {
				alive++
			}
		}
		t.Fatalf("expected all %d released *localstore.Store instances to be garbage collected, %d still alive", len(weakRefs), alive)
	})

	t.Run("disk_bridge_does_not_cache_intent_sidecars_in_memory", func(t *testing.T) {
		dir := t.TempDir()
		st, err := localstore.Open(dir, localstore.WithClock(clk))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer st.Close()
		pub, err := localstore.NewLocalPublisher(st, &pol)
		if err != nil {
			t.Fatalf("NewLocalPublisher: %v", err)
		}
		cfg, err := localstore.NewLocalPublisherConfig(st, &pol)
		if err != nil {
			t.Fatalf("NewLocalPublisherConfig: %v", err)
		}
		wmStr, _ := cfg.Revocations.RevocationWatermark(ctx, inc.Subject, part)
		g1 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 1, genID: "gen-nocache", opID: "op-nocache", revWM: wmStr, asOf: now,
		})
		if _, err := pub.Publish(ctx, inc, 1, nil, g1); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		if _, ok, err := cfg.Intents.GetIntent(ctx, inc.Subject, part, "op-nocache"); err != nil || !ok {
			t.Fatalf("GetIntent initial: ok=%v err=%v", ok, err)
		}

		opHash := sha256.Sum256([]byte("intent\x00op-nocache"))
		sidecarPath := filepath.Join(dir, "bridge", "intents", pubTestPartitionKeyHex(inc.Subject, part), hex.EncodeToString(opHash[:])+".json")
		if err := os.WriteFile(sidecarPath, []byte("{corrupt-on-disk"), 0o600); err != nil {
			t.Fatalf("corrupt bridge sidecar: %v", err)
		}
		if _, _, err := cfg.Intents.GetIntent(ctx, inc.Subject, part, "op-nocache"); !errors.Is(err, self.ErrCorrupt) {
			t.Fatalf("expected live disk sidecar read (ErrCorrupt) with no in-memory cache hit, got %v", err)
		}
	})
}

//go:noinline
func pubTestDiskBridgeGCUnit(t *testing.T, ctx context.Context, dir string, inc self.Incarnation, part string, clk func() time.Time, now time.Time, pol *self.RetentionPolicy, idx int) weak.Pointer[localstore.Store] {
	t.Helper()
	st, err := localstore.Open(dir, localstore.WithClock(clk))
	if err != nil {
		t.Fatalf("Open disk cycle %d: %v", idx, err)
	}
	pub, err := localstore.NewLocalPublisher(st, pol)
	if err != nil {
		_ = st.Close()
		t.Fatalf("NewLocalPublisher disk cycle %d: %v", idx, err)
	}
	cfg, err := localstore.NewLocalPublisherConfig(st, pol)
	if err != nil {
		_ = st.Close()
		t.Fatalf("NewLocalPublisherConfig disk cycle %d: %v", idx, err)
	}
	wmStr, _ := cfg.Revocations.RevocationWatermark(ctx, inc.Subject, part)
	head, ok, err := st.InspectHeadRaw(ctx, inc.Subject, part)
	if err != nil {
		_ = st.Close()
		t.Fatalf("InspectHeadRaw disk cycle %d: %v", idx, err)
	}
	var parentPtr *self.HeadValue
	var parentID string
	seq := self.Uint64Str(1)
	if ok {
		cp := head
		parentPtr = &cp
		parentID = cp.GenerationID
		seq = cp.Sequence + 1
	}
	g := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
		subject: inc.Subject, partition: part, seq: seq,
		genID: fmt.Sprintf("gen-gc-disk-%d", idx), parentID: parentID,
		opID: fmt.Sprintf("op-gc-disk-%d", idx), revWM: wmStr, asOf: now,
	})
	if _, err := pub.Publish(ctx, inc, 1, parentPtr, g); err != nil {
		_ = st.Close()
		t.Fatalf("Publish disk cycle %d: %v", idx, err)
	}
	if _, gotOK, gerr := cfg.Intents.GetIntent(ctx, inc.Subject, part, g.PublicationOperation); gerr != nil || !gotOK {
		_ = st.Close()
		t.Fatalf("GetIntent disk cycle %d: ok=%v err=%v", idx, gotOK, gerr)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close disk cycle %d: %v", idx, err)
	}
	return weak.Make(st)
}

//go:noinline
func pubTestMemoryBridgeGCUnit(t *testing.T, ctx context.Context, inc self.Incarnation, part string, clk func() time.Time, now time.Time, pol *self.RetentionPolicy, idx int) weak.Pointer[localstore.Store] {
	t.Helper()
	st, err := localstore.NewMemory(localstore.WithClock(clk))
	if err != nil {
		t.Fatalf("NewMemory cycle %d: %v", idx, err)
	}
	pub, err := localstore.NewLocalPublisher(st, pol)
	if err != nil {
		_ = st.Close()
		t.Fatalf("NewLocalPublisher memory cycle %d: %v", idx, err)
	}
	cfg2, err := localstore.NewLocalPublisherConfig(st, pol)
	if err != nil {
		_ = st.Close()
		t.Fatalf("NewLocalPublisherConfig memory cycle %d: %v", idx, err)
	}
	largePayload := []byte(fmt.Sprintf(`{"payload":%q}`, strings.Repeat("m", 64*1024)))
	if _, err := pub.StageObject(ctx, largePayload); err != nil {
		_ = st.Close()
		t.Fatalf("StageObject large payload cycle %d: %v", idx, err)
	}
	wmStr, _ := cfg2.Revocations.RevocationWatermark(ctx, inc.Subject, part)
	g := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
		subject: inc.Subject, partition: part, seq: 1,
		genID: fmt.Sprintf("gen-gc-mem-%d", idx),
		opID:  fmt.Sprintf("op-gc-mem-%d", idx), revWM: wmStr, asOf: now,
	})
	if _, err := pub.Publish(ctx, inc, 1, nil, g); err != nil {
		_ = st.Close()
		t.Fatalf("Publish memory cycle %d: %v", idx, err)
	}
	if _, gotOK, gerr := cfg2.Intents.GetIntent(ctx, inc.Subject, part, g.PublicationOperation); gerr != nil || !gotOK {
		_ = st.Close()
		t.Fatalf("GetIntent memory cycle %d: ok=%v err=%v", idx, gotOK, gerr)
	}
	_ = st.Close()
	return weak.Make(st)
}

//go:noinline
func pubTestFailedBridgeInitGCUnit(t *testing.T, dir, symlinkTarget string, pol *self.RetentionPolicy) weak.Pointer[localstore.Store] {
	t.Helper()
	st, err := localstore.Open(dir)
	if err != nil {
		t.Fatalf("Open fail-bridge dir: %v", err)
	}
	bridgeRoot := filepath.Join(dir, "bridge")
	if err := os.MkdirAll(bridgeRoot, 0o755); err != nil {
		_ = st.Close()
		t.Fatalf("MkdirAll bridge: %v", err)
	}
	if err := os.Symlink(symlinkTarget, filepath.Join(bridgeRoot, "intents")); err != nil {
		_ = st.Close()
		t.Fatalf("Symlink bridge/intents: %v", err)
	}
	if _, err := localstore.NewLocalPublisherConfig(st, pol); !errors.Is(err, localstore.ErrSymlink) {
		_ = st.Close()
		t.Fatalf("expected ErrSymlink on symlinked bridge/intents, got %v", err)
	}
	_ = st.Close()
	return weak.Make(st)
}

func TestPublisherEndToEndBridgeQuarantineSidecarOrderingAndSharedState(t *testing.T) {
	now := time.Date(2026, 2, 1, 16, 0, 0, 0, time.UTC)
	clk := func() time.Time { return now }
	ctx := context.Background()
	pol := self.DefaultRetentionPolicy()
	inc := pubTestIncarnation(now, "cfg-v12")
	part := testAudience("task-v12").PartitionKey()

	t.Run("quarantine_rehold_after_store_recovery_re_mirrors_and_blocks", func(t *testing.T) {
		dir := t.TempDir()
		st, err := localstore.Open(dir, localstore.WithClock(clk))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		pub, err := localstore.NewLocalPublisher(st, &pol)
		if err != nil {
			_ = st.Close()
			t.Fatalf("NewLocalPublisher: %v", err)
		}
		cfg, err := localstore.NewLocalPublisherConfig(st, &pol)
		if err != nil {
			_ = st.Close()
			t.Fatalf("NewLocalPublisherConfig: %v", err)
		}
		wmStr, _ := cfg.Revocations.RevocationWatermark(ctx, inc.Subject, part)

		g1 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 1, genID: "gen-1", opID: "op-1", revWM: wmStr, asOf: now,
		})
		if _, err := pub.Publish(ctx, inc, 1, nil, g1); err != nil {
			_ = st.Close()
			t.Fatalf("Publish g1: %v", err)
		}

		// Case A: direct PutQuarantine(QuarantineUncertainDirSync) cleared via Store.ReconcileDurability, then re-held with same deterministic ID.
		dirHold := self.QuarantineRecord{
			Schema:        self.SchemaVersion,
			ID:            "q-dirsync-det-1",
			Kind:          self.QuarantineUncertainDirSync,
			Subject:       inc.Subject,
			Partition:     part,
			GenerationID:  "gen-1",
			OperationID:   "op-1",
			Diagnostic:    self.DiagOutcomeUncertain,
			Reason:        "simulated uncertain dir sync",
			QuarantinedAt: now,
		}
		if err := cfg.Quarantine.PutQuarantine(ctx, dirHold); err != nil {
			_ = st.Close()
			t.Fatalf("PutQuarantine(dirsync): %v", err)
		}
		if err := st.ReconcileDurability(ctx); err != nil {
			_ = st.Close()
			t.Fatalf("ReconcileDurability: %v", err)
		}
		recsAfterRec, err := cfg.Quarantine.ListQuarantines(ctx, inc.Subject, part)
		if err != nil || len(recsAfterRec) != 1 || !recsAfterRec[0].Cleared {
			_ = st.Close()
			t.Fatalf("expected synthetic Cleared=true after ReconcileDurability, got recs=%+v err=%v", recsAfterRec, err)
		}
		dirHold.QuarantinedAt = now.Add(time.Minute)
		if err := cfg.Quarantine.PutQuarantine(ctx, dirHold); err != nil {
			_ = st.Close()
			t.Fatalf("re-hold PutQuarantine(dirsync): %v", err)
		}
		recsReheld, err := cfg.Quarantine.ListQuarantines(ctx, inc.Subject, part)
		if err != nil || len(recsReheld) != 1 || recsReheld[0].Cleared {
			_ = st.Close()
			t.Fatalf("expected active Cleared=false after re-hold PutQuarantine, got recs=%+v err=%v", recsReheld, err)
		}
		if _, _, _, lerr := pub.LoadHeadGeneration(ctx, inc.Subject, part); !errors.Is(lerr, self.ErrQuarantined) {
			_ = st.Close()
			t.Fatalf("expected ErrQuarantined after re-hold, got %v", lerr)
		}

		// Clear cleanly via bridge, then verify interrupted re-put sidecar replace (#471)
		// cannot suppress the live native hold across reopen, while leaving a foreign subject isolated.
		if err := cfg.Quarantine.ClearQuarantine(ctx, inc.Subject, part, "q-dirsync-det-1", now.Add(2*time.Minute)); err != nil {
			_ = st.Close()
			t.Fatalf("ClearQuarantine(dirsync): %v", err)
		}
		qSidecarPath := filepath.Join(dir, "bridge", "quarantines", pubTestPartitionKeyHex(inc.Subject, part)+".json")
		clearedSidecarBytes, err := os.ReadFile(qSidecarPath)
		if err != nil {
			_ = st.Close()
			t.Fatalf("ReadFile cleared quarantine sidecar: %v", err)
		}
		foreignInc := inc
		foreignInc.Subject = self.Subject{Tenant: "demo", ID: "ada-foreign-q"}
		foreignWM, _ := cfg.Revocations.RevocationWatermark(ctx, foreignInc.Subject, part)
		gf1 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
			subject: foreignInc.Subject, partition: part, seq: 1, genID: "gen-f1", opID: "op-f1", revWM: foreignWM, asOf: now,
		})
		if _, err := pub.Publish(ctx, foreignInc, 1, nil, gf1); err != nil {
			_ = st.Close()
			t.Fatalf("Publish foreign gf1: %v", err)
		}

		// Re-put same deterministic ID, then restore pre-re-put Cleared=true sidecar bytes to
		// simulate crashing after persisting the native quarantine entry but before replacing the sidecar.
		dirHold.QuarantinedAt = now.Add(3 * time.Minute)
		if err := cfg.Quarantine.PutQuarantine(ctx, dirHold); err != nil {
			_ = st.Close()
			t.Fatalf("re-put PutQuarantine(dirsync) after clear: %v", err)
		}
		if err := os.WriteFile(qSidecarPath, clearedSidecarBytes, 0o600); err != nil {
			_ = st.Close()
			t.Fatalf("restore pre-re-put cleared sidecar bytes: %v", err)
		}
		_ = st.Close()

		st, err = localstore.Open(dir, localstore.WithClock(clk))
		if err != nil {
			t.Fatalf("reopen after interrupted re-put sidecar replace: %v", err)
		}
		pub, err = localstore.NewLocalPublisher(st, &pol)
		if err != nil {
			_ = st.Close()
			t.Fatalf("NewLocalPublisher after interrupted re-put: %v", err)
		}
		cfg, err = localstore.NewLocalPublisherConfig(st, &pol)
		if err != nil {
			_ = st.Close()
			t.Fatalf("NewLocalPublisherConfig after interrupted re-put: %v", err)
		}
		recsInterrupted, err := cfg.Quarantine.ListQuarantines(ctx, inc.Subject, part)
		if err != nil || len(recsInterrupted) != 1 || recsInterrupted[0].ID != "q-dirsync-det-1" ||
			recsInterrupted[0].Cleared || recsInterrupted[0].Kind != self.QuarantineUncertainDirSync ||
			!recsInterrupted[0].QuarantinedAt.Equal(now.Add(3*time.Minute)) {
			_ = st.Close()
			t.Fatalf("expected exactly one active native hold superseding stale cleared sidecar, got recs=%+v err=%v", recsInterrupted, err)
		}
		if _, _, _, lerr := pub.LoadHeadGeneration(ctx, inc.Subject, part); !errors.Is(lerr, self.ErrQuarantined) {
			_ = st.Close()
			t.Fatalf("expected ErrQuarantined after interrupted re-put reopen, got %v", lerr)
		}
		// Foreign subject sharing the same partition name must remain completely unaffected and unable to clear inc's hold.
		if frecs, ferr := cfg.Quarantine.ListQuarantines(ctx, foreignInc.Subject, part); ferr != nil || len(frecs) != 0 {
			_ = st.Close()
			t.Fatalf("expected foreign subject quarantine list empty, got %+v err=%v", frecs, ferr)
		}
		if _, _, ok, ferr := pub.LoadHeadGeneration(ctx, foreignInc.Subject, part); ferr != nil || !ok {
			_ = st.Close()
			t.Fatalf("expected foreign subject LoadHeadGeneration unaffected, ok=%v err=%v", ok, ferr)
		}
		if cerr := cfg.Quarantine.ClearQuarantine(ctx, foreignInc.Subject, part, "q-dirsync-det-1", now.Add(4*time.Minute)); !errors.Is(cerr, self.ErrNotFound) {
			_ = st.Close()
			t.Fatalf("expected ErrNotFound when foreign subject tries to clear hold, got %v", cerr)
		}
		if _, _, _, lerr := pub.LoadHeadGeneration(ctx, inc.Subject, part); !errors.Is(lerr, self.ErrQuarantined) {
			_ = st.Close()
			t.Fatalf("expected inc hold intact after foreign ClearQuarantine attempt, got %v", lerr)
		}
		// Owner ClearQuarantine resolves the superseded hold cleanly before Case B.
		if err := cfg.Quarantine.ClearQuarantine(ctx, inc.Subject, part, "q-dirsync-det-1", now.Add(4*time.Minute)); err != nil {
			_ = st.Close()
			t.Fatalf("ClearQuarantine after interrupted re-put recovery: %v", err)
		}
		if _, _, ok, lerr := pub.LoadHeadGeneration(ctx, inc.Subject, part); lerr != nil || !ok {
			_ = st.Close()
			t.Fatalf("expected LoadHeadGeneration to succeed after clearing recovered hold, ok=%v err=%v", ok, lerr)
		}

		// Case B: real corrupt facet object triggers deterministic LoadHeadGeneration quarantine, Store.ClearQuarantineForRecovery clears native entry without fixing disk, then next LoadHeadGeneration re-quarantines with same ID and blocks!
		objDig := g1.Facets[0].ObjectRef.Digest
		objHex := objDig.Hex()
		objPath := filepath.Join(dir, "objects", objHex[:2], objHex)
		if err := os.WriteFile(objPath, []byte(`{"corrupt":true}`), 0o600); err != nil {
			_ = st.Close()
			t.Fatalf("corrupt facet object on disk: %v", err)
		}
		if _, _, _, lerr := pub.LoadHeadGeneration(ctx, inc.Subject, part); !errors.Is(lerr, self.ErrCorrupt) && !errors.Is(lerr, self.ErrQuarantined) {
			_ = st.Close()
			t.Fatalf("expected corrupt/quarantined on LoadHeadGeneration with corrupt object, got %v", lerr)
		}
		if err := st.ClearQuarantineForRecovery(ctx, true); err != nil {
			_ = st.Close()
			t.Fatalf("ClearQuarantineForRecovery: %v", err)
		}
		if _, _, _, lerr := pub.LoadHeadGeneration(ctx, inc.Subject, part); !errors.Is(lerr, self.ErrCorrupt) && !errors.Is(lerr, self.ErrQuarantined) {
			_ = st.Close()
			t.Fatalf("expected re-quarantined/corrupt on repeated LoadHeadGeneration, got %v", lerr)
		}
		if _, _, _, lerr := pub.LoadHeadGeneration(ctx, inc.Subject, part); !errors.Is(lerr, self.ErrQuarantined) {
			_ = st.Close()
			t.Fatalf("expected active hold (ErrQuarantined) after deterministic re-hold, got %v", lerr)
		}
		recsAfterObjRehold, err := cfg.Quarantine.ListQuarantines(ctx, inc.Subject, part)
		if err != nil {
			_ = st.Close()
			t.Fatalf("ListQuarantines after object re-hold: %v", err)
		}
		activeCount := 0
		for _, r := range recsAfterObjRehold {
			if !r.Cleared {
				activeCount++
			}
		}
		if activeCount == 0 {
			_ = st.Close()
			t.Fatalf("expected at least one Cleared=false active hold after object fault recurrence, got %+v", recsAfterObjRehold)
		}
		_ = st.Close()

		// Cold reopen preserves re-held quarantine hold.
		st2, err := localstore.Open(dir, localstore.WithClock(clk))
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer st2.Close()
		pub2, _ := localstore.NewLocalPublisher(st2, &pol)
		if _, _, _, lerr := pub2.LoadHeadGeneration(ctx, inc.Subject, part); !errors.Is(lerr, self.ErrQuarantined) {
			t.Fatalf("expected ErrQuarantined after cold reopen of re-held partition, got %v", lerr)
		}
	})

	t.Run("rejected_mutations_preserve_sidecars_and_retention_and_surface_errors", func(t *testing.T) {
		dir := t.TempDir()
		st, err := localstore.Open(dir, localstore.WithClock(clk))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		pub, _ := localstore.NewLocalPublisher(st, &pol)
		cfg, _ := localstore.NewLocalPublisherConfig(st, &pol)
		wmStr, _ := cfg.Revocations.RevocationWatermark(ctx, inc.Subject, part)

		g1 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 1, genID: "gen-1", opID: "op-1", revWM: wmStr, asOf: now,
		})
		h1, err := pub.Publish(ctx, inc, 1, nil, g1)
		if err != nil {
			_ = st.Close()
			t.Fatalf("Publish g1: %v", err)
		}

		// 1) Tombstone conflict on same ID with TombstoneGeneration -> TombstoneSource must NOT corrupt tombstones_meta.json.
		if err := cfg.Tombstones.PutTombstone(ctx, self.TombstoneRecord{
			Schema:       self.SchemaVersion,
			ID:           "ts-1",
			Kind:         self.TombstoneGeneration,
			Subject:      inc.Subject,
			Partition:    part,
			GenerationID: "gen-retired",
			CreatedAt:    now,
			RetainUntil:  now.Add(24 * time.Hour),
			Reason:       "orig-gen-tomb",
		}); err != nil {
			_ = st.Close()
			t.Fatalf("PutTombstone ts-1: %v", err)
		}
		if err := cfg.Tombstones.PutTombstone(ctx, self.TombstoneRecord{
			Schema:      self.SchemaVersion,
			ID:          "ts-1",
			Kind:        self.TombstoneSource,
			Subject:     inc.Subject,
			Partition:   part,
			SourceID:    "builds",
			MaxSequence: 5,
			CreatedAt:   now,
			RetainUntil: now.Add(48 * time.Hour),
			Reason:      "conflicting-source-tomb",
		}); !errors.Is(err, self.ErrConflict) {
			_ = st.Close()
			t.Fatalf("expected ErrConflict on conflicting PutTombstone ts-1, got %v", err)
		}
		tombs, err := cfg.Tombstones.ListTombstones(ctx, inc.Subject, part)
		if err != nil || len(tombs) != 1 || tombs[0].Kind != self.TombstoneGeneration || tombs[0].GenerationID != "gen-retired" || tombs[0].Reason != "orig-gen-tomb" {
			_ = st.Close()
			t.Fatalf("unexpected tombstones after rejected conflict: %+v err=%v", tombs, err)
		}
		if err := tombs[0].Validate(); err != nil {
			_ = st.Close()
			t.Fatalf("expected valid listed tombstone after conflict, got %v", err)
		}
		if _, _, _, lerr := pub.LoadHeadGeneration(ctx, inc.Subject, part); lerr != nil {
			_ = st.Close()
			t.Fatalf("expected LoadHeadGeneration unaffected after rejected tombstone conflict, got %v", lerr)
		}

		// 2) Revocation conflict on same ID+Revision with different SourceID+Reason must NOT overwrite Reason / watermark.
		if err := cfg.Revocations.PutRevocation(ctx, self.RevocationRecord{
			Schema:    self.SchemaVersion,
			ID:        "rev-1",
			Subject:   inc.Subject,
			Partition: part,
			SourceID:  "src-a",
			Revision:  2,
			RevokedAt: now,
			Reason:    "orig-rev-reason",
		}); err != nil {
			_ = st.Close()
			t.Fatalf("PutRevocation rev-1: %v", err)
		}
		wmBefore, err := cfg.Revocations.RevocationWatermark(ctx, inc.Subject, part)
		if err != nil {
			_ = st.Close()
			t.Fatalf("RevocationWatermark before conflict: %v", err)
		}
		if err := cfg.Revocations.PutRevocation(ctx, self.RevocationRecord{
			Schema:    self.SchemaVersion,
			ID:        "rev-1",
			Subject:   inc.Subject,
			Partition: part,
			SourceID:  "src-b",
			Revision:  2,
			RevokedAt: now.Add(time.Minute),
			Reason:    "mutated-rev-reason",
		}); !errors.Is(err, self.ErrConflict) {
			_ = st.Close()
			t.Fatalf("expected ErrConflict on conflicting PutRevocation rev-1, got %v", err)
		}
		wmAfter, err := cfg.Revocations.RevocationWatermark(ctx, inc.Subject, part)
		if err != nil || wmAfter != wmBefore {
			_ = st.Close()
			t.Fatalf("RevocationWatermark mutated on rejected PutRevocation: before=%q after=%q err=%v", wmBefore, wmAfter, err)
		}

		// 3) DeleteGenerationRecord on protected active-head & leased generation returns ErrProtectedByActive without deleting retention record.
		if err := cfg.Retention.DeleteGenerationRecord(ctx, inc.Subject, part, h1.GenerationID); !errors.Is(err, localstore.ErrProtectedByActive) {
			_ = st.Close()
			t.Fatalf("expected ErrProtectedByActive deleting active head generation record, got %v", err)
		}
		if rec, ok, rerr := cfg.Retention.GetGenerationRecord(ctx, inc.Subject, part, h1.GenerationID); rerr != nil || !ok || rec.GenerationID != h1.GenerationID {
			_ = st.Close()
			t.Fatalf("active head retention record wiped on rejected delete: ok=%v err=%v", ok, rerr)
		}
		// Advance head to g2 while leasing g1, then reject DeleteGenerationRecord(g1) via active lease too.
		g2 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2", revWM: wmAfter, asOf: now.Add(time.Minute),
		})
		h2, err := pub.Publish(ctx, inc, 1, &h1, g2)
		if err != nil {
			_ = st.Close()
			t.Fatalf("Publish g2 (proves parent h1 retention intact): %v", err)
		}
		if err := cfg.Leases.AcquireLease(ctx, self.ReaderLease{
			Schema:       self.SchemaVersion,
			LeaseID:      "lease-hold-g1",
			Subject:      inc.Subject,
			Partition:    part,
			GenerationID: h1.GenerationID,
			HolderID:     "reader-1",
			AcquiredAt:   now,
			ExpiresAt:    now.Add(2 * time.Hour),
		}); err != nil {
			_ = st.Close()
			t.Fatalf("AcquireLease lease-hold-g1: %v", err)
		}
		if err := cfg.Retention.DeleteGenerationRecord(ctx, inc.Subject, part, h1.GenerationID); !errors.Is(err, localstore.ErrProtectedByActive) {
			_ = st.Close()
			t.Fatalf("expected ErrProtectedByActive deleting leased generation record, got %v", err)
		}
		if _, ok, rerr := cfg.Retention.GetGenerationRecord(ctx, inc.Subject, part, h1.GenerationID); rerr != nil || !ok {
			_ = st.Close()
			t.Fatalf("leased generation retention record wiped on rejected delete: ok=%v err=%v", ok, rerr)
		}

		// 4) AcquireLease rejected by generation tombstone (ts-1 -> gen-retired) must NOT write leases_meta.json with stale/mutated holder metadata.
		if err := cfg.Leases.AcquireLease(ctx, self.ReaderLease{
			Schema:       self.SchemaVersion,
			LeaseID:      "lease-rejected-tomb",
			Subject:      inc.Subject,
			Partition:    part,
			GenerationID: "gen-retired",
			HolderID:     "evil-holder",
			AcquiredAt:   now,
			ExpiresAt:    now.Add(2 * time.Hour),
		}); !errors.Is(err, localstore.ErrTombstoned) {
			_ = st.Close()
			t.Fatalf("expected localstore.ErrTombstoned on AcquireLease targeting tombstoned generation, got %v", err)
		}
		leaseMetaBytes, err := os.ReadFile(filepath.Join(dir, "bridge", "leases_meta.json"))
		if err != nil {
			_ = st.Close()
			t.Fatalf("ReadFile leases_meta.json: %v", err)
		}
		if strings.Contains(string(leaseMetaBytes), "evil-holder") || strings.Contains(string(leaseMetaBytes), "lease-rejected-tomb") {
			_ = st.Close()
			t.Fatalf("rejected AcquireLease leaked holder metadata into leases_meta.json: %s", leaseMetaBytes)
		}
		_ = st.Close()

		// Cold reopen preserves all valid tombstones, revocations, retention records, and clean Publish on h2.
		st2, err := localstore.Open(dir, localstore.WithClock(clk))
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer st2.Close()
		pub2, _ := localstore.NewLocalPublisher(st2, &pol)
		cfg2, _ := localstore.NewLocalPublisherConfig(st2, &pol)
		if wmReopen, err := cfg2.Revocations.RevocationWatermark(ctx, inc.Subject, part); err != nil || wmReopen != wmBefore {
			t.Fatalf("reopen RevocationWatermark mismatch: got %q err=%v, want %q", wmReopen, err, wmBefore)
		}
		g3 := pubTestBuildCandidate(t, ctx, pub2, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 3, genID: "gen-3", parentID: h2.GenerationID, opID: "op-3", revWM: wmBefore, asOf: now.Add(2 * time.Minute),
		})
		if _, err := pub2.Publish(ctx, inc, 1, &h2, g3); err != nil {
			t.Fatalf("Publish g3 after reopen: %v", err)
		}
	})

	t.Run("delete_tombstone_release_lease_and_list_partitions_return_sidecar_errors", func(t *testing.T) {
		dir := t.TempDir()
		st, err := localstore.Open(dir, localstore.WithClock(clk))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer st.Close()
		pub, _ := localstore.NewLocalPublisher(st, &pol)
		cfg, _ := localstore.NewLocalPublisherConfig(st, &pol)
		wmStr, _ := cfg.Revocations.RevocationWatermark(ctx, inc.Subject, part)

		g1 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 1, genID: "gen-err-1", opID: "op-err-1", revWM: wmStr, asOf: now,
		})
		h1, err := pub.Publish(ctx, inc, 1, nil, g1)
		if err != nil {
			t.Fatalf("Publish g1: %v", err)
		}
		if err := cfg.Tombstones.PutTombstone(ctx, self.TombstoneRecord{
			Schema: self.SchemaVersion, ID: "ts-err", Kind: self.TombstoneGeneration,
			Subject: inc.Subject, Partition: part, GenerationID: "gen-old-err",
			CreatedAt: now, RetainUntil: now.Add(time.Hour), Reason: "test",
		}); err != nil {
			t.Fatalf("PutTombstone: %v", err)
		}
		if err := cfg.Leases.AcquireLease(ctx, self.ReaderLease{
			Schema: self.SchemaVersion, LeaseID: "lease-err", Subject: inc.Subject, Partition: part,
			GenerationID: h1.GenerationID, HolderID: "holder-err", AcquiredAt: now, ExpiresAt: now.Add(time.Hour),
		}); err != nil {
			t.Fatalf("AcquireLease: %v", err)
		}

		if err := os.WriteFile(filepath.Join(dir, "bridge", "tombstones_meta.json"), []byte("{corrupt"), 0o600); err != nil {
			t.Fatalf("corrupt tombstones_meta.json: %v", err)
		}
		if err := cfg.Tombstones.DeleteTombstone(ctx, inc.Subject, part, "ts-err"); !errors.Is(err, self.ErrCorrupt) {
			t.Fatalf("expected ErrCorrupt from DeleteTombstone with corrupt sidecar, got %v", err)
		}

		if err := os.WriteFile(filepath.Join(dir, "bridge", "leases_meta.json"), []byte("{corrupt"), 0o600); err != nil {
			t.Fatalf("corrupt leases_meta.json: %v", err)
		}
		if err := cfg.Leases.ReleaseLease(ctx, inc.Subject, part, "lease-err"); !errors.Is(err, self.ErrCorrupt) {
			t.Fatalf("expected ErrCorrupt from ReleaseLease with corrupt sidecar, got %v", err)
		}

		corruptPartDir := filepath.Join(dir, "bridge", "retention", pubTestPartitionKeyHex(inc.Subject, "p-corrupt"))
		if err := os.MkdirAll(corruptPartDir, 0o755); err != nil {
			t.Fatalf("MkdirAll corrupt retention dir: %v", err)
		}
		if err := os.WriteFile(filepath.Join(corruptPartDir, "gen-bad.json"), []byte("{corrupt"), 0o600); err != nil {
			t.Fatalf("write corrupt retention file: %v", err)
		}
		pl, ok := cfg.Retention.(self.PartitionLister)
		if !ok {
			t.Fatal("expected cfg.Retention to implement self.PartitionLister")
		}
		if _, err := pl.ListPartitions(ctx); !errors.Is(err, self.ErrCorrupt) {
			t.Fatalf("expected ErrCorrupt from ListPartitions on corrupt retention record, got %v", err)
		}
	})

	t.Run("shared_per_store_state_across_two_publishers_and_configs", func(t *testing.T) {
		for _, backend := range []string{"memory", "disk"} {
			t.Run(backend, func(t *testing.T) {
				sharedFlow := func() weak.Pointer[localstore.Store] {
					var (
						st  *localstore.Store
						err error
					)
					if backend == "memory" {
						st, err = localstore.NewMemory(localstore.WithClock(clk))
					} else {
						st, err = localstore.Open(t.TempDir(), localstore.WithClock(clk))
					}
					if err != nil {
						t.Fatalf("open %s: %v", backend, err)
					}
					pub1, err := localstore.NewLocalPublisher(st, &pol)
					if err != nil {
						_ = st.Close()
						t.Fatalf("NewLocalPublisher 1: %v", err)
					}
					pub2, err := localstore.NewLocalPublisher(st, &pol)
					if err != nil {
						_ = st.Close()
						t.Fatalf("NewLocalPublisher 2: %v", err)
					}
					cfg1, _ := localstore.NewLocalPublisherConfig(st, &pol)
					cfg2, _ := localstore.NewLocalPublisherConfig(st, &pol)
					wmStr, _ := cfg1.Revocations.RevocationWatermark(ctx, inc.Subject, part)

					g1 := pubTestBuildCandidate(t, ctx, pub1, pubCandidateOpts{
						subject: inc.Subject, partition: part, seq: 1, genID: "gen-1", opID: "op-1", revWM: wmStr, asOf: now,
					})
					h1, err := pub1.Publish(ctx, inc, 1, nil, g1)
					if err != nil {
						_ = st.Close()
						t.Fatalf("pub1.Publish g1: %v", err)
					}

					// pub2 (a separate publisher on same *Store) must see retained h1 and advance to g2 cleanly!
					g2 := pubTestBuildCandidate(t, ctx, pub2, pubCandidateOpts{
						subject: inc.Subject, partition: part, seq: 2, genID: "gen-2", parentID: h1.GenerationID, opID: "op-2", revWM: wmStr, asOf: now.Add(time.Minute),
					})
					h2, err := pub2.Publish(ctx, inc, 1, &h1, g2)
					if err != nil || h2.Sequence != 2 {
						_ = st.Close()
						t.Fatalf("pub2.Publish g2 failed: h=%+v err=%v", h2, err)
					}

					// Verify cross-config sharing across retention, revocations, tombstones, leases, and quarantines.
					if err := cfg1.Revocations.PutRevocation(ctx, self.RevocationRecord{
						Schema: self.SchemaVersion, ID: "rev-shared", Subject: inc.Subject, Partition: part,
						SourceID: "builds", Revision: 2, RevokedAt: now, Reason: "shared-rev",
					}); err != nil {
						_ = st.Close()
						t.Fatalf("cfg1.PutRevocation: %v", err)
					}
					if recs, err := cfg2.Revocations.ListRevocations(ctx, inc.Subject, part); err != nil || len(recs) != 1 || recs[0].Reason != "shared-rev" {
						_ = st.Close()
						t.Fatalf("cfg2.ListRevocations mismatch: %+v err=%v", recs, err)
					}
					if err := cfg1.Tombstones.PutTombstone(ctx, self.TombstoneRecord{
						Schema: self.SchemaVersion, ID: "ts-shared", Kind: self.TombstoneSource,
						Subject: inc.Subject, Partition: part, SourceID: "notes", MaxSequence: 1,
						CreatedAt: now, RetainUntil: now.Add(time.Hour), Reason: "shared-tomb",
					}); err != nil {
						_ = st.Close()
						t.Fatalf("cfg1.PutTombstone: %v", err)
					}
					if tombs, err := cfg2.Tombstones.ListTombstones(ctx, inc.Subject, part); err != nil || len(tombs) != 1 || tombs[0].Kind != self.TombstoneSource {
						_ = st.Close()
						t.Fatalf("cfg2.ListTombstones mismatch: %+v err=%v", tombs, err)
					}
					if err := cfg1.Leases.AcquireLease(ctx, self.ReaderLease{
						Schema: self.SchemaVersion, LeaseID: "lease-shared", Subject: inc.Subject, Partition: part,
						GenerationID: h2.GenerationID, HolderID: "holder-shared", AcquiredAt: now, ExpiresAt: now.Add(time.Hour),
					}); err != nil {
						_ = st.Close()
						t.Fatalf("cfg1.AcquireLease: %v", err)
					}
					if leases, err := cfg2.Leases.ListActiveLeases(ctx, inc.Subject, part, now); err != nil || len(leases) != 1 || leases[0].HolderID != "holder-shared" {
						_ = st.Close()
						t.Fatalf("cfg2.ListActiveLeases mismatch: %+v err=%v", leases, err)
					}
					if err := cfg2.Leases.ReleaseLease(ctx, inc.Subject, part, "lease-shared"); err != nil {
						_ = st.Close()
						t.Fatalf("cfg2.ReleaseLease: %v", err)
					}
					if leases, err := cfg1.Leases.ListActiveLeases(ctx, inc.Subject, part, now); err != nil || len(leases) != 0 {
						_ = st.Close()
						t.Fatalf("cfg1.ListActiveLeases after release: %+v err=%v", leases, err)
					}
					if err := cfg1.Quarantine.PutQuarantine(ctx, self.QuarantineRecord{
						Schema: self.SchemaVersion, ID: "q-shared", Kind: self.QuarantineUncertainIntent,
						Subject: inc.Subject, Partition: part, OperationID: "op-q",
						Diagnostic: self.DiagOutcomeUncertain, Reason: "shared-q", QuarantinedAt: now,
					}); err != nil {
						_ = st.Close()
						t.Fatalf("cfg1.PutQuarantine: %v", err)
					}
					if qrecs, err := cfg2.Quarantine.ListQuarantines(ctx, inc.Subject, part); err != nil || len(qrecs) != 1 || qrecs[0].Cleared {
						_ = st.Close()
						t.Fatalf("cfg2.ListQuarantines mismatch: %+v err=%v", qrecs, err)
					}
					_ = st.Close()
					return weak.Make(st)
				}

				wp := sharedFlow()
				deadline := time.Now().Add(5 * time.Second)
				for time.Now().Before(deadline) {
					runtime.GC()
					runtime.Gosched()
					if wp.Value() == nil {
						return
					}
					time.Sleep(10 * time.Millisecond)
				}
				t.Fatalf("shared %s store still retained after release", backend)
			})
		}
	})

	t.Run("sidecar_vs_native_crash_precedence_and_scope_isolation", func(t *testing.T) {
		dir := t.TempDir()
		st, err := localstore.Open(dir, localstore.WithClock(clk))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if st != nil {
				_ = st.Close()
			}
		}()
		pub, _ := localstore.NewLocalPublisher(st, &pol)
		cfg, _ := localstore.NewLocalPublisherConfig(st, &pol)
		wmStr, _ := cfg.Revocations.RevocationWatermark(ctx, inc.Subject, part)

		g1 := pubTestBuildCandidate(t, ctx, pub, pubCandidateOpts{
			subject: inc.Subject, partition: part, seq: 1, genID: "gen-prec-1", opID: "op-prec-1", revWM: wmStr, asOf: now,
		})
		h1, err := pub.Publish(ctx, inc, 1, nil, g1)
		if err != nil {
			t.Fatalf("Publish g1: %v", err)
		}
		pk := pubTestPartitionKeyHex(inc.Subject, part)
		qSidecarPath := filepath.Join(dir, "bridge", "quarantines", pk+".json")
		nativeQPath := filepath.Join(dir, "quarantine.json")

		reopen := func(label string) {
			t.Helper()
			if err := st.Close(); err != nil {
				t.Fatalf("Close (%s): %v", label, err)
			}
			st, err = localstore.Open(dir, localstore.WithClock(clk))
			if err != nil {
				t.Fatalf("Open (%s): %v", label, err)
			}
			pub, err = localstore.NewLocalPublisher(st, &pol)
			if err != nil {
				t.Fatalf("NewLocalPublisher (%s): %v", label, err)
			}
			cfg, err = localstore.NewLocalPublisherConfig(st, &pol)
			if err != nil {
				t.Fatalf("NewLocalPublisherConfig (%s): %v", label, err)
			}
		}

		// 1) Quarantine reverse crash: ClearQuarantine persists sidecar Cleared=true before removing native;
		// restoring active quarantine.json simulates crashing between those two writes -> stays fail-closed!
		clearedPut := self.QuarantineRecord{
			Schema: self.SchemaVersion, ID: "q-cleared-put", Kind: self.QuarantineCorruptObject,
			Subject: inc.Subject, Partition: part, Diagnostic: self.DiagCorrupt,
			Reason: "invalid pre-cleared put", QuarantinedAt: now, Cleared: true,
		}
		if err := cfg.Quarantine.PutQuarantine(ctx, clearedPut); !errors.Is(err, self.ErrInvalid) {
			t.Fatalf("expected ErrInvalid putting Cleared=true quarantine, got %v", err)
		}
		qRev := self.QuarantineRecord{
			Schema: self.SchemaVersion, ID: "q-rev-1", Kind: self.QuarantineUncertainDirSync,
			Subject: inc.Subject, Partition: part, GenerationID: h1.GenerationID,
			Diagnostic: self.DiagOutcomeUncertain, Reason: "dir sync", QuarantinedAt: now,
		}
		if err := cfg.Quarantine.PutQuarantine(ctx, qRev); err != nil {
			t.Fatalf("PutQuarantine q-rev-1: %v", err)
		}
		// Upgrade uncertain -> corrupt while keeping ID, and simulate interrupted sidecar replace.
		oldUncertainSidecar, err := os.ReadFile(qSidecarPath)
		if err != nil {
			t.Fatalf("read uncertain sidecar: %v", err)
		}
		qRevUp := qRev
		qRevUp.Kind = self.QuarantineCorruptObject
		qRevUp.Diagnostic = self.DiagCorrupt
		qRevUp.Reason = "upgraded to corrupt"
		qRevUp.QuarantinedAt = now.Add(time.Minute)
		if err := cfg.Quarantine.PutQuarantine(ctx, qRevUp); err != nil {
			t.Fatalf("upgrade PutQuarantine q-rev-1: %v", err)
		}
		// Downgrading active corrupt hold back to uncertain must fail closed.
		if err := cfg.Quarantine.PutQuarantine(ctx, qRev); !errors.Is(err, self.ErrConflict) {
			t.Fatalf("expected ErrConflict downgrading corrupt quarantine to uncertain, got %v", err)
		}
		if err := os.WriteFile(qSidecarPath, oldUncertainSidecar, 0o600); err != nil {
			t.Fatalf("restore uncertain sidecar: %v", err)
		}
		reopen("quarantine-upgrade-interrupted")
		if qs, err := cfg.Quarantine.ListQuarantines(ctx, inc.Subject, part); err != nil || len(qs) != 1 || qs[0].Cleared || qs[0].Kind != self.QuarantineCorruptObject {
			t.Fatalf("expected upgraded native corrupt hold to supersede stale uncertain sidecar, got %+v err=%v", qs, err)
		}
		// Corrupt sidecar must fail ClearQuarantine without wiping active native quarantine.
		if err := os.WriteFile(qSidecarPath, []byte("{corrupt"), 0o600); err != nil {
			t.Fatalf("corrupt quarantine sidecar: %v", err)
		}
		if err := cfg.Quarantine.ClearQuarantine(ctx, inc.Subject, part, "q-rev-1", now.Add(2*time.Minute)); !errors.Is(err, self.ErrCorrupt) {
			t.Fatalf("expected ErrCorrupt clearing with corrupt sidecar, got %v", err)
		}
		if err := os.Remove(qSidecarPath); err != nil {
			t.Fatalf("remove corrupt quarantine sidecar: %v", err)
		}
		reopen("quarantine-native-preserved-after-corrupt-clear")
		if qs, err := cfg.Quarantine.ListQuarantines(ctx, inc.Subject, part); err != nil || len(qs) != 1 || qs[0].Cleared {
			t.Fatalf("expected native quarantine preserved after failed ClearQuarantine, got %+v err=%v", qs, err)
		}
		// Snapshot active native quarantine.json, clear via bridge, then restore native quarantine.json.
		activeNativeQBytes, err := os.ReadFile(nativeQPath)
		if err != nil {
			t.Fatalf("read active quarantine.json: %v", err)
		}
		if err := cfg.Quarantine.ClearQuarantine(ctx, inc.Subject, part, "q-rev-1", now.Add(3*time.Minute)); err != nil {
			t.Fatalf("ClearQuarantine q-rev-1: %v", err)
		}
		if err := os.WriteFile(nativeQPath, activeNativeQBytes, 0o600); err != nil {
			t.Fatalf("restore active quarantine.json: %v", err)
		}
		reopen("quarantine-clear-interrupted-before-native")
		if qs, err := cfg.Quarantine.ListQuarantines(ctx, inc.Subject, part); err != nil || len(qs) != 1 || qs[0].Cleared || qs[0].Kind != self.QuarantineCorruptObject {
			t.Fatalf("expected active native hold after interrupted ClearQuarantine, got %+v err=%v", qs, err)
		}
		if _, _, _, lerr := pub.LoadHeadGeneration(ctx, inc.Subject, part); !errors.Is(lerr, self.ErrQuarantined) {
			t.Fatalf("expected ErrQuarantined after interrupted ClearQuarantine, got %v", lerr)
		}
		// Duplicate ID in quarantine sidecar (cleared + active) must fail closed with ErrCorrupt.
		dupBytes, err := json.Marshal([]map[string]any{
			{"record": clearedPut, "mirroredToStore": true},
			{"record": self.QuarantineRecord{
				Schema: self.SchemaVersion, ID: "q-cleared-put", Kind: self.QuarantineCorruptObject,
				Subject: inc.Subject, Partition: part, Diagnostic: self.DiagCorrupt,
				Reason: "duplicate active", QuarantinedAt: now,
			}, "mirroredToStore": true},
		})
		if err != nil {
			t.Fatalf("marshal duplicate quarantine sidecar: %v", err)
		}
		if err := os.WriteFile(qSidecarPath, dupBytes, 0o600); err != nil {
			t.Fatalf("write duplicate quarantine sidecar: %v", err)
		}
		if _, err := cfg.Quarantine.ListQuarantines(ctx, inc.Subject, part); !errors.Is(err, self.ErrCorrupt) {
			t.Fatalf("expected ErrCorrupt on duplicate quarantine sidecar ID, got %v", err)
		}
		if err := os.Remove(qSidecarPath); err != nil {
			t.Fatalf("remove duplicate quarantine sidecar: %v", err)
		}
		if err := cfg.Quarantine.ClearQuarantine(ctx, inc.Subject, part, "q-rev-1", now.Add(4*time.Minute)); err != nil {
			t.Fatalf("retry ClearQuarantine q-rev-1: %v", err)
		}

		// 1b) Exact-partition ClearQuarantine isolation: clearing partition A cannot remove a subject-wide
		// native quarantine entry covering sibling partition B (even with the same ID).
		partBQ := testAudience("task-v12-q-sibling-b").PartitionKey()
		subjWideState := map[string]any{
			"schema": self.SchemaVersion,
			"active": true,
			"entries": []map[string]any{
				{
					"id":         "q-subj-wide-shared",
					"kind":       "corrupt_manifest",
					"subject":    inc.Subject,
					"reason":     "subject-wide hold",
					"detectedAt": now.Format(time.RFC3339Nano),
				},
			},
			"updatedAt": now.Format(time.RFC3339Nano),
		}
		subjWideBytes, err := json.Marshal(subjWideState)
		if err != nil {
			t.Fatalf("marshal subject-wide quarantine: %v", err)
		}
		if err := os.WriteFile(nativeQPath, subjWideBytes, 0o600); err != nil {
			t.Fatalf("write subject-wide quarantine.json: %v", err)
		}
		reopen("subject-wide-quarantine")
		if err := cfg.Quarantine.ClearQuarantine(ctx, inc.Subject, part, "q-subj-wide-shared", now.Add(5*time.Minute)); !errors.Is(err, self.ErrUnauthorized) {
			t.Fatalf("expected ErrUnauthorized clearing subject-wide quarantine from partition A, got %v", err)
		}
		// Add a partition-A-scoped hold sharing the same ID, then clear A once (removes only A's hold)
		// and confirm the subject-wide hold stays active on both A and B (and second clear fails).
		if err := cfg.Quarantine.PutQuarantine(ctx, self.QuarantineRecord{
			Schema: self.SchemaVersion, ID: "q-subj-wide-shared", Kind: self.QuarantineCorruptObject,
			Subject: inc.Subject, Partition: part, Diagnostic: self.DiagCorrupt,
			Reason: "part-a hold", QuarantinedAt: now.Add(5 * time.Minute),
		}); err != nil {
			t.Fatalf("PutQuarantine part-A q-subj-wide-shared: %v", err)
		}
		if err := cfg.Quarantine.ClearQuarantine(ctx, inc.Subject, part, "q-subj-wide-shared", now.Add(6*time.Minute)); err != nil {
			t.Fatalf("ClearQuarantine part-A exact hold: %v", err)
		}
		if err := cfg.Quarantine.ClearQuarantine(ctx, inc.Subject, part, "q-subj-wide-shared", now.Add(6*time.Minute)); !errors.Is(err, self.ErrUnauthorized) {
			t.Fatalf("expected ErrUnauthorized on second ClearQuarantine(partA) with subject-wide hold remaining, got %v", err)
		}
		reopen("subject-wide-quarantine-after-part-a-clear")
		for _, qp := range []string{part, partBQ} {
			qs, err := cfg.Quarantine.ListQuarantines(ctx, inc.Subject, qp)
			if err != nil {
				t.Fatalf("partition %q ListQuarantines: %v", qp, err)
			}
			var active []self.QuarantineRecord
			for _, q := range qs {
				if !q.Cleared {
					active = append(active, q)
				}
			}
			if len(active) != 1 || active[0].ID != "q-subj-wide-shared" || active[0].Kind != self.QuarantineCorruptManifest {
				t.Fatalf("partition %q expected only subject-wide quarantine active, got qs=%+v", qp, qs)
			}
		}
		if err := st.ClearQuarantineForRecovery(ctx, true); err != nil {
			t.Fatalf("ClearQuarantineForRecovery cleanup: %v", err)
		}

		// 2) Tombstone orphan sidecar after interrupted DeleteTombstone & incompatible stale sidecar.
		tombMetaPath := filepath.Join(dir, "bridge", "tombstones_meta.json")
		if err := cfg.Tombstones.PutTombstone(ctx, self.TombstoneRecord{
			Schema: self.SchemaVersion, ID: "ts-orphan", Kind: self.TombstoneGeneration,
			Subject: inc.Subject, Partition: part, GenerationID: "gen-gone",
			CreatedAt: now, RetainUntil: now.Add(time.Hour), Reason: "old-gen",
		}); err != nil {
			t.Fatalf("PutTombstone ts-orphan gen: %v", err)
		}
		staleTombMeta, err := os.ReadFile(tombMetaPath)
		if err != nil {
			t.Fatalf("read tombstones_meta.json: %v", err)
		}
		if err := cfg.Tombstones.DeleteTombstone(ctx, inc.Subject, part, "ts-orphan"); err != nil {
			t.Fatalf("DeleteTombstone ts-orphan: %v", err)
		}
		// Restore stale sidecar after native delete (simulates crash before sidecar update).
		if err := os.WriteFile(tombMetaPath, staleTombMeta, 0o600); err != nil {
			t.Fatalf("restore stale tombstones_meta.json: %v", err)
		}
		reopen("tombstone-orphan-sidecar")
		if err := cfg.Tombstones.PutTombstone(ctx, self.TombstoneRecord{
			Schema: self.SchemaVersion, ID: "ts-orphan", Kind: self.TombstoneSource,
			Subject: inc.Subject, Partition: part, SourceID: "builds", MaxSequence: 1,
			CreatedAt: now, RetainUntil: now.Add(2 * time.Hour), Reason: "new-src",
		}); err != nil {
			t.Fatalf("expected PutTombstone to replace stale orphan sidecar, got %v", err)
		}
		// Restore stale TombstoneGeneration metadata over live native source tombstone.
		if err := os.WriteFile(tombMetaPath, staleTombMeta, 0o600); err != nil {
			t.Fatalf("restore incompatible stale tombstones_meta.json: %v", err)
		}
		tombs, err := cfg.Tombstones.ListTombstones(ctx, inc.Subject, part)
		if err != nil || len(tombs) != 1 || tombs[0].Kind == self.TombstoneGeneration || tombs[0].SourceID != "builds" {
			t.Fatalf("stale tombstone sidecar corrupted live native tombstone: %+v err=%v", tombs, err)
		}
		if err := tombs[0].Validate(); err != nil {
			t.Fatalf("listed tombstone invalid: %v", err)
		}
		// Corrupt tombstones_meta.json must fail DeleteTombstone without dropping native tombstone.
		if err := os.WriteFile(tombMetaPath, []byte("{corrupt"), 0o600); err != nil {
			t.Fatalf("corrupt tombstones_meta.json: %v", err)
		}
		if err := cfg.Tombstones.DeleteTombstone(ctx, inc.Subject, part, "ts-orphan"); !errors.Is(err, self.ErrCorrupt) {
			t.Fatalf("expected ErrCorrupt from DeleteTombstone, got %v", err)
		}
		if nativeTombs, err := st.Tombstones(ctx); err != nil || len(nativeTombs) != 1 || nativeTombs[0].ID != "ts-orphan" {
			t.Fatalf("native tombstone lost after failed DeleteTombstone: %+v err=%v", nativeTombs, err)
		}
		// Retry DeleteTombstone cleans up orphaned metadata entry after native delete.
		if err := os.WriteFile(tombMetaPath, []byte("{}"), 0o600); err != nil {
			t.Fatalf("reset tombstones_meta.json: %v", err)
		}
		if err := cfg.Tombstones.DeleteTombstone(ctx, inc.Subject, part, "ts-orphan"); err != nil {
			t.Fatalf("DeleteTombstone ts-orphan cleanup: %v", err)
		}
		if err := os.WriteFile(tombMetaPath, staleTombMeta, 0o600); err != nil {
			t.Fatalf("plant orphan tombstones_meta.json: %v", err)
		}
		if err := cfg.Tombstones.DeleteTombstone(ctx, inc.Subject, part, "ts-orphan"); err != nil {
			t.Fatalf("DeleteTombstone orphan retry: %v", err)
		}
		if raw, err := os.ReadFile(tombMetaPath); err != nil || strings.Contains(string(raw), "ts-orphan") {
			t.Fatalf("expected retry DeleteTombstone to clear orphan sidecar key, got %q err=%v", raw, err)
		}

		// 2b) Exact-partition DeleteTombstone isolation (#496): same subject/ID in global "" and partition A
		// with distinct targets; deleting A twice, restoring stale sidecar, and reopening must preserve
		// the global denial and metadata for both A and sibling partition B (global deletion reserved for "").
		partB := testAudience("task-v12-sibling-b").PartitionKey()
		if err := cfg.Tombstones.PutTombstone(ctx, self.TombstoneRecord{
			Schema: self.SchemaVersion, ID: "ts-shared-id", Kind: self.TombstoneGeneration,
			Subject: inc.Subject, Partition: "", GenerationID: "gen-global-denied",
			CreatedAt: now, RetainUntil: now.Add(24 * time.Hour), Reason: "global-denial",
		}); err != nil {
			t.Fatalf("PutTombstone global ts-shared-id: %v", err)
		}
		if err := cfg.Tombstones.PutTombstone(ctx, self.TombstoneRecord{
			Schema: self.SchemaVersion, ID: "ts-shared-id", Kind: self.TombstoneSource,
			Subject: inc.Subject, Partition: part, SourceID: "src-part-a-only", MaxSequence: 2,
			CreatedAt: now.Add(time.Minute), RetainUntil: now.Add(12 * time.Hour), Reason: "part-a-denial",
		}); err != nil {
			t.Fatalf("PutTombstone part-A ts-shared-id: %v", err)
		}
		bothTombMeta, err := os.ReadFile(tombMetaPath)
		if err != nil {
			t.Fatalf("read tombstones_meta.json with global+A: %v", err)
		}
		// Delete partition A twice (second call exercises orphan-retry cleanup path).
		if err := cfg.Tombstones.DeleteTombstone(ctx, inc.Subject, part, "ts-shared-id"); err != nil {
			t.Fatalf("DeleteTombstone(partA) #1: %v", err)
		}
		if err := cfg.Tombstones.DeleteTombstone(ctx, inc.Subject, part, "ts-shared-id"); err != nil {
			t.Fatalf("DeleteTombstone(partA) #2: %v", err)
		}
		// Simulate crash before sidecar replace by restoring the pre-delete global+A sidecar, then reopen.
		if err := os.WriteFile(tombMetaPath, bothTombMeta, 0o600); err != nil {
			t.Fatalf("restore stale global+A tombstones_meta.json: %v", err)
		}
		reopen("tombstone-exact-partition-delete")
		for _, checkPart := range []string{partB, part, ""} {
			got, err := cfg.Tombstones.ListTombstones(ctx, inc.Subject, checkPart)
			if err != nil || len(got) != 1 || got[0].ID != "ts-shared-id" || got[0].Partition != "" ||
				got[0].Kind != self.TombstoneGeneration || got[0].GenerationID != "gen-global-denied" ||
				got[0].Reason != "global-denial" {
				t.Fatalf("partition %q expected only global ts-shared-id denial after deleting A, got %+v err=%v", checkPart, got, err)
			}
			if denied, err := st.IsTombstoned(ctx, inc.Subject, checkPart, "gen-global-denied", ""); err != nil || !denied {
				t.Fatalf("partition %q expected gen-global-denied still tombstoned, denied=%v err=%v", checkPart, denied, err)
			}
		}
		// Retry DeleteTombstone(partA) clears only partA's orphaned metadata key while preserving global metadata.
		if err := cfg.Tombstones.DeleteTombstone(ctx, inc.Subject, part, "ts-shared-id"); err != nil {
			t.Fatalf("DeleteTombstone(partA) orphan cleanup after reopen: %v", err)
		}
		afterRetryRaw, err := os.ReadFile(tombMetaPath)
		if err != nil {
			t.Fatalf("read tombstones_meta.json after retry: %v", err)
		}
		if strings.Contains(string(afterRetryRaw), "part-a-denial") || !strings.Contains(string(afterRetryRaw), "global-denial") {
			t.Fatalf("expected retry to drop only part-A metadata and keep global metadata, got %s", afterRetryRaw)
		}
		// Explicit global delete removes only "" and leaves B/A clear (and does not drop a newly added part-A entry).
		if err := cfg.Tombstones.PutTombstone(ctx, self.TombstoneRecord{
			Schema: self.SchemaVersion, ID: "ts-shared-id", Kind: self.TombstoneSource,
			Subject: inc.Subject, Partition: part, SourceID: "src-part-a-kept", MaxSequence: 3,
			CreatedAt: now.Add(2 * time.Minute), RetainUntil: now.Add(12 * time.Hour), Reason: "part-a-kept",
		}); err != nil {
			t.Fatalf("re-put part-A ts-shared-id: %v", err)
		}
		if err := cfg.Tombstones.DeleteTombstone(ctx, inc.Subject, "", "ts-shared-id"); err != nil {
			t.Fatalf("DeleteTombstone(global): %v", err)
		}
		if gotB, err := cfg.Tombstones.ListTombstones(ctx, inc.Subject, partB); err != nil || len(gotB) != 0 {
			t.Fatalf("expected partition B clear after global delete, got %+v err=%v", gotB, err)
		}
		if gotA, err := cfg.Tombstones.ListTombstones(ctx, inc.Subject, part); err != nil || len(gotA) != 1 || gotA[0].Partition != part || gotA[0].SourceID != "src-part-a-kept" {
			t.Fatalf("expected part-A tombstone preserved after global delete, got %+v err=%v", gotA, err)
		}
		if err := cfg.Tombstones.DeleteTombstone(ctx, inc.Subject, part, "ts-shared-id"); err != nil {
			t.Fatalf("cleanup part-A ts-shared-id: %v", err)
		}

		// 3) Revocation empty-partition isolation and orphan sidecar handling.
		if err := cfg.Revocations.PutRevocation(ctx, self.RevocationRecord{
			Schema: self.SchemaVersion, ID: "rev-part", Subject: inc.Subject, Partition: part,
			SourceID: "src-part", Revision: 1, RevokedAt: now, Reason: "part-only",
		}); err != nil {
			t.Fatalf("PutRevocation rev-part: %v", err)
		}
		if err := cfg.Revocations.PutRevocation(ctx, self.RevocationRecord{
			Schema: self.SchemaVersion, ID: "rev-subj", Subject: inc.Subject, Partition: "",
			SourceID: "src-subj", Revision: 2, RevokedAt: now, Reason: "subj-wide",
		}); err != nil {
			t.Fatalf("PutRevocation rev-subj: %v", err)
		}
		subjWideRevs, err := cfg.Revocations.ListRevocations(ctx, inc.Subject, "")
		if err != nil || len(subjWideRevs) != 1 || subjWideRevs[0].ID != "rev-subj" {
			t.Fatalf("ListRevocations(subject, \"\") leaked partition-scoped revocation: %+v err=%v", subjWideRevs, err)
		}
		partRevs, err := cfg.Revocations.ListRevocations(ctx, inc.Subject, part)
		if err != nil || len(partRevs) != 2 {
			t.Fatalf("ListRevocations(subject, part) expected 2 records, got %+v err=%v", partRevs, err)
		}
		revMetaPath := filepath.Join(dir, "bridge", "revocations_meta.json")
		orphanKey := inc.Subject.Key() + "\x00" + part + "\x00rev-orphan-fresh"
		revMetaRaw, err := os.ReadFile(revMetaPath)
		if err != nil {
			t.Fatalf("read revocations_meta.json: %v", err)
		}
		var revMetaObj map[string]any
		if err := json.Unmarshal(revMetaRaw, &revMetaObj); err != nil {
			t.Fatalf("unmarshal revocations_meta.json: %v", err)
		}
		revMetaObj[orphanKey] = map[string]any{"revision": "99", "reason": "stale-orphan"}
		patchedRevMeta, _ := json.Marshal(revMetaObj)
		if err := os.WriteFile(revMetaPath, patchedRevMeta, 0o600); err != nil {
			t.Fatalf("write revocations_meta.json: %v", err)
		}
		if err := cfg.Revocations.PutRevocation(ctx, self.RevocationRecord{
			Schema: self.SchemaVersion, ID: "rev-orphan-fresh", Subject: inc.Subject, Partition: part,
			SourceID: "src-fresh", Revision: 1, RevokedAt: now, Reason: "fresh",
		}); err != nil {
			t.Fatalf("expected PutRevocation to ignore stale orphan sidecar, got %v", err)
		}

		// 4) Lease stale holder sidecar after interrupted ReleaseLease + re-acquire, and corrupt sidecar preserves native lease.
		leaseMetaPath := filepath.Join(dir, "bridge", "leases_meta.json")
		if err := cfg.Leases.AcquireLease(ctx, self.ReaderLease{
			Schema: self.SchemaVersion, LeaseID: "lease-reuse", Subject: inc.Subject, Partition: part,
			GenerationID: h1.GenerationID, HolderID: "holder-old", AcquiredAt: now, ExpiresAt: now.Add(time.Hour),
		}); err != nil {
			t.Fatalf("AcquireLease old: %v", err)
		}
		staleLeaseMeta, err := os.ReadFile(leaseMetaPath)
		if err != nil {
			t.Fatalf("read leases_meta.json: %v", err)
		}
		if err := cfg.Leases.ReleaseLease(ctx, inc.Subject, part, "lease-reuse"); err != nil {
			t.Fatalf("ReleaseLease old: %v", err)
		}
		if err := cfg.Leases.AcquireLease(ctx, self.ReaderLease{
			Schema: self.SchemaVersion, LeaseID: "lease-reuse", Subject: inc.Subject, Partition: part,
			GenerationID: h1.GenerationID, HolderID: "holder-new", AcquiredAt: now.Add(time.Minute), ExpiresAt: now.Add(2 * time.Hour),
		}); err != nil {
			t.Fatalf("AcquireLease new: %v", err)
		}
		if err := os.WriteFile(leaseMetaPath, staleLeaseMeta, 0o600); err != nil {
			t.Fatalf("restore stale leases_meta.json: %v", err)
		}
		reopen("lease-stale-holder")
		leases, err := cfg.Leases.ListActiveLeases(ctx, inc.Subject, part, now.Add(2*time.Minute))
		if err != nil || len(leases) != 1 || leases[0].HolderID != "localstore" {
			t.Fatalf("expected stale lease holder ignored (fallback localstore), got %+v err=%v", leases, err)
		}
		if err := os.WriteFile(leaseMetaPath, []byte("{corrupt"), 0o600); err != nil {
			t.Fatalf("corrupt leases_meta.json: %v", err)
		}
		if err := cfg.Leases.ReleaseLease(ctx, inc.Subject, part, "lease-reuse"); !errors.Is(err, self.ErrCorrupt) {
			t.Fatalf("expected ErrCorrupt from ReleaseLease with corrupt sidecar, got %v", err)
		}
		if err := os.Remove(leaseMetaPath); err != nil {
			t.Fatalf("remove corrupt leases_meta.json: %v", err)
		}
		if leases, err := cfg.Leases.ListActiveLeases(ctx, inc.Subject, part, now.Add(2*time.Minute)); err != nil || len(leases) != 1 {
			t.Fatalf("native reader lease lost after failed ReleaseLease: %+v err=%v", leases, err)
		}

		// 5) Retention ListPartitions rejects foreign-scope / misbound retention record.
		retFiles, err := os.ReadDir(filepath.Join(dir, "bridge", "retention", pk))
		if err != nil || len(retFiles) == 0 {
			t.Fatalf("read retention dir: %+v err=%v", retFiles, err)
		}
		origRetBytes, err := os.ReadFile(filepath.Join(dir, "bridge", "retention", pk, retFiles[0].Name()))
		if err != nil {
			t.Fatalf("read retention file: %v", err)
		}
		foreignPK := pubTestPartitionKeyHex(self.Subject{Tenant: "demo", ID: "ada-other"}, part)
		foreignRetDir := filepath.Join(dir, "bridge", "retention", foreignPK)
		if err := os.MkdirAll(foreignRetDir, 0o755); err != nil {
			t.Fatalf("MkdirAll foreign retention dir: %v", err)
		}
		misboundPath := filepath.Join(foreignRetDir, retFiles[0].Name())
		if err := os.WriteFile(misboundPath, origRetBytes, 0o600); err != nil {
			t.Fatalf("write misbound retention file: %v", err)
		}
		pl := cfg.Retention.(self.PartitionLister)
		if _, err := pl.ListPartitions(ctx); !errors.Is(err, self.ErrCorrupt) {
			t.Fatalf("expected ErrCorrupt from ListPartitions on foreign-scope retention record, got %v", err)
		}
		_ = os.RemoveAll(foreignRetDir)
		// Also verify a misnamed file inside an already-known partition directory is caught.
		wrongNamePath := filepath.Join(dir, "bridge", "retention", pk, "gen-wrong-hash.json")
		if err := os.WriteFile(wrongNamePath, origRetBytes, 0o600); err != nil {
			t.Fatalf("write misnamed retention file: %v", err)
		}
		if _, err := pl.ListPartitions(ctx); !errors.Is(err, self.ErrCorrupt) {
			t.Fatalf("expected ErrCorrupt from ListPartitions on misnamed retention file in known partition, got %v", err)
		}
		_ = os.Remove(wrongNamePath)

		// 6) Intent sidecar invalid digest is rejected with ErrCorrupt.
		intFiles, err := os.ReadDir(filepath.Join(dir, "bridge", "intents", pk))
		if err != nil || len(intFiles) == 0 {
			t.Fatalf("read intent sidecar dir: %+v err=%v", intFiles, err)
		}
		intMetaPath := filepath.Join(dir, "bridge", "intents", pk, intFiles[0].Name())
		intMetaRaw, err := os.ReadFile(intMetaPath)
		if err != nil {
			t.Fatalf("read intent sidecar: %v", err)
		}
		var intMetaObj map[string]any
		if err := json.Unmarshal(intMetaRaw, &intMetaObj); err != nil {
			t.Fatalf("unmarshal intent sidecar: %v", err)
		}
		intMetaObj["publicationDigest"] = "not-a-valid-digest"
		badIntMeta, _ := json.Marshal(intMetaObj)
		if err := os.WriteFile(intMetaPath, badIntMeta, 0o600); err != nil {
			t.Fatalf("write corrupt intent sidecar: %v", err)
		}
		if _, _, err := cfg.Intents.GetIntent(ctx, inc.Subject, part, "op-prec-1"); !errors.Is(err, self.ErrCorrupt) {
			t.Fatalf("expected ErrCorrupt on invalid intent sidecar digest, got %v", err)
		}
	})
}
