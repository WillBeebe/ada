package localstore_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada/adapters/self/localstore"
	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater/durable"
)

func TestC18CrashAtEveryStepAndTruncatedObjects(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	injectedErr := errors.New("injected crash")

	t.Run("all_lifecycle_hook_faults_and_truncated_staged_object", func(t *testing.T) {
		forEachBackend(t, func(t *testing.T, isDisk bool, dir string, openFn func(opts ...localstore.Option) (*localstore.Store, error)) {
			faultFS := localstore.NewFaultFS(nil)
			st, err := openFn(
				localstore.WithClock(func() time.Time { return now }),
				localstore.WithDurableFS(faultFS),
			)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer st.Close()

			ctx := context.Background()
			facets1, _ := seedFacetObjects(t, ctx, st, "base")
			cut := testCut(now, "disc-1", "rev-0", "cfg-a")
			cutDig, _ := self.ComputeCutDigest(cut)
			g1 := buildTestGeneration(t, cut, facets1, 1, "", "op-1")
			h1 := headFromGen(g1, 1)
			if err := st.SaveGeneration(ctx, g1); err != nil {
				t.Fatalf("SaveGeneration g1: %v", err)
			}
			if _, err := st.CompareAndSwapHead(ctx, nil, h1); err != nil {
				t.Fatalf("CAS h1: %v", err)
			}

			// 1. Crash before staging write & after staging write (with orphan temp preservation on disk).
			candBytes := []byte(`{"facet":"knowledge","tag":"v2"}`)
			candDig := self.DigestBytes(candBytes)
			for _, hp := range []localstore.HookPoint{localstore.HookBeforeStagingWrite, localstore.HookAfterStagingWrite} {
				if isDisk && hp == localstore.HookAfterStagingWrite {
					faultFS.SetOrphanTempOnFail(true)
				}
				st.SetFaultHook(func(_ context.Context, pt localstore.HookPoint, _ string) error {
					if pt == hp {
						return injectedErr
					}
					return nil
				})
				if err := st.Put(ctx, candDig, candBytes); !errors.Is(err, injectedErr) {
					t.Fatalf("expected injectedErr at %s, got %v", hp, err)
				}
				if has, err := st.Has(ctx, candDig); err != nil || has {
					t.Fatalf("staged object should not be visible after %s: has=%v err=%v", hp, has, err)
				}
				if cur, ok, err := st.GetHead(ctx, h1.Subject, h1.Partition); err != nil || !ok || cur != h1 {
					t.Fatalf("head corrupted after %s: cur=%+v err=%v", hp, cur, err)
				}
				faultFS.SetOrphanTempOnFail(false)
			}
			if isDisk {
				// Cold reopen sweeps orphaned temp file left during HookAfterStagingWrite.
				_ = st.Close()
				st, err = openFn(localstore.WithClock(func() time.Time { return now }), localstore.WithDurableFS(faultFS))
				if err != nil {
					t.Fatalf("reopen after staging orphan: %v", err)
				}
				defer st.Close()
				tmpMatches, _ := filepath.Glob(filepath.Join(dir, "objects", candDig.Hex()[:2], ".tmp-*"))
				if len(tmpMatches) != 0 {
					t.Fatalf("expected orphan temp files swept on reopen, found %v", tmpMatches)
				}
			}

			// 2. Truncate a staged object on disk inside HookAfterStagingWrite -> DiagCorrupt + quarantine,
			// while last valid generation g1 stays intact and readable.
			if isDisk {
				truncBytes := []byte(`{"facet":"knowledge","tag":"v2-trunc"}`)
				truncDig := self.DigestBytes(truncBytes)
				st.SetFaultHook(func(_ context.Context, pt localstore.HookPoint, tempPath string) error {
					if pt == localstore.HookAfterStagingWrite {
						return os.Truncate(tempPath, 5)
					}
					return nil
				})
				err := st.Put(ctx, truncDig, truncBytes)
				var se *self.SuiError
				if !errors.As(err, &se) || se.Code != self.DiagCorrupt {
					t.Fatalf("expected DiagCorrupt for truncated staged object, got %v", err)
				}
				if !st.IsDigestQuarantined(truncDig) {
					t.Fatalf("expected truncated staged digest quarantined")
				}
				if has, herr := st.Has(ctx, truncDig); herr == nil || has {
					t.Fatalf("truncated staged digest must not exist as valid: has=%v err=%v", has, herr)
				}
				// Last valid generation g1 remains readable!
				cur, ok, gerr := st.GetHead(ctx, h1.Subject, h1.Partition)
				if gerr != nil || !ok || cur != h1 {
					t.Fatalf("last valid head must remain readable after staged truncation: cur=%+v err=%v", cur, gerr)
				}
				if _, lerr := st.LoadGeneration(ctx, g1.Subject, g1.Partition, g1.GenerationID); lerr != nil {
					t.Fatalf("last valid generation must remain loadable: %v", lerr)
				}
				if err := st.ClearQuarantineForRecovery(ctx, true); err != nil {
					t.Fatalf("ClearQuarantineForRecovery: %v", err)
				}
			}

			// 3. Stage valid g2 facet objects, then inject faults at manifest flush, intent record, head replace.
			st.SetFaultHook(nil)
			facets2, _ := seedFacetObjects(t, ctx, st, "v2")
			g2 := buildTestGeneration(t, cut, facets2, 2, g1.GenerationID, "op-2")
			h2 := headFromGen(g2, 1)
			in2 := intentFromGen(g2, cutDig, 1, now)

			for _, hp := range []localstore.HookPoint{localstore.HookBeforeManifestFlush, localstore.HookAfterManifestFlush} {
				st.SetFaultHook(func(_ context.Context, pt localstore.HookPoint, _ string) error {
					if pt == hp {
						return injectedErr
					}
					return nil
				})
				err := st.SaveGeneration(ctx, g2)
				if !errors.Is(err, injectedErr) {
					t.Fatalf("expected injectedErr at %s, got %v", hp, err)
				}
				cur, _, gerr := st.GetHead(ctx, h1.Subject, h1.Partition)
				if gerr != nil || cur != h1 {
					t.Fatalf("head changed during manifest hook %s", hp)
				}
			}
			st.SetFaultHook(nil)
			if err := st.SaveGeneration(ctx, g2); err != nil {
				t.Fatalf("SaveGeneration g2: %v", err)
			}

			// Intent record before/after hooks.
			st.SetFaultHook(func(_ context.Context, pt localstore.HookPoint, _ string) error {
				if pt == localstore.HookBeforeIntentRecord {
					return injectedErr
				}
				return nil
			})
			if err := st.RecordIntent(ctx, in2); !errors.Is(err, injectedErr) {
				t.Fatalf("expected HookBeforeIntentRecord error, got %v", err)
			}
			if _, ok, _ := st.GetIntent(ctx, in2.OperationID); ok {
				t.Fatal("intent should not exist after HookBeforeIntentRecord failure")
			}

			st.SetFaultHook(func(_ context.Context, pt localstore.HookPoint, _ string) error {
				if pt == localstore.HookAfterIntentRecord {
					return injectedErr
				}
				return nil
			})
			if err := st.RecordIntent(ctx, in2); !errors.Is(err, injectedErr) {
				t.Fatalf("expected HookAfterIntentRecord error, got %v", err)
			}
			// Reusing op-2 with changed cut digest must fail with ErrIntentConflict.
			badIn2 := in2
			badIn2.CutDigest = self.DigestBytes([]byte("different-cut"))
			if err := st.RecordIntent(ctx, badIn2); !errors.Is(err, localstore.ErrIntentConflict) {
				t.Fatalf("expected ErrIntentConflict on changed binding, got %v", err)
			}
			// LookupPublication must prove op-2 absent (head still at g1).
			lp, err := st.LookupPublication(ctx, g2.Subject, g2.Partition, in2.OperationID)
			if err != nil || lp.Outcome != localstore.LookupAbsent {
				t.Fatalf("expected LookupAbsent while head at g1, got %+v err=%v", lp, err)
			}

			// HookBeforeHeadReplace failure -> head remains h1, NOT quarantined.
			st.SetFaultHook(func(_ context.Context, pt localstore.HookPoint, _ string) error {
				if pt == localstore.HookBeforeHeadReplace {
					return injectedErr
				}
				return nil
			})
			if _, err := st.CompareAndSwapHead(ctx, &h1, h2); !errors.Is(err, injectedErr) {
				t.Fatalf("expected HookBeforeHeadReplace err, got %v", err)
			}
			if st.IsQuarantined() {
				t.Fatal("HookBeforeHeadReplace must not quarantine")
			}

			// HookAfterHeadReplace -> head replaced, publication index not updated yet ->
			// LookupPublication confirms LookupCommitted! Also test concurrent head advance
			// during HookAfterHeadReplace (op-2 committed at seq 2, then seq 3 advances head).
			st.SetFaultHook(func(hctx context.Context, pt localstore.HookPoint, _ string) error {
				if pt == localstore.HookAfterHeadReplace {
					return injectedErr
				}
				return nil
			})
			if _, err := st.CompareAndSwapHead(ctx, &h1, h2); !errors.Is(err, injectedErr) {
				t.Fatalf("expected HookAfterHeadReplace err, got %v", err)
			}
			lp2, err := st.LookupPublication(ctx, g2.Subject, g2.Partition, in2.OperationID)
			if err != nil || lp2.Outcome != localstore.LookupCommitted {
				t.Fatalf("expected LookupCommitted after HookAfterHeadReplace, got %+v err=%v", lp2, err)
			}
			// Now advance head via a concurrent op during HookAfterHeadReplace of op-2b on a fresh partition.
			audConc := testAudience("task-conc-after-head")
			cutConc := cut
			cutConc.Partition = audConc.PartitionKey()
			gC1 := buildTestGeneration(t, cutConc, facets1, 1, "", "op-c1")
			hC1 := headFromGen(gC1, 1)
			st.SetFaultHook(nil)
			if err := st.SaveGeneration(ctx, gC1); err != nil {
				t.Fatal(err)
			}
			if _, err := st.CompareAndSwapHead(ctx, nil, hC1); err != nil {
				t.Fatal(err)
			}
			gC2 := buildTestGeneration(t, cutConc, facets2, 2, gC1.GenerationID, "op-c2")
			hC2 := headFromGen(gC2, 1)
			inC2 := intentFromGen(gC2, cutDig, 1, now)
			if err := st.SaveGeneration(ctx, gC2); err != nil {
				t.Fatal(err)
			}
			if err := st.RecordIntent(ctx, inC2); err != nil {
				t.Fatal(err)
			}
			gC3 := buildTestGeneration(t, cutConc, facets2, 3, gC2.GenerationID, "op-c3")
			if err := st.SaveGeneration(ctx, gC3); err != nil {
				t.Fatal(err)
			}
			var concAdvanceErr error
			st.SetFaultHook(func(hctx context.Context, pt localstore.HookPoint, target string) error {
				if pt == localstore.HookAfterHeadReplace && target == gC2.GenerationID {
					st.SetFaultHook(nil)
					_, concAdvanceErr = st.CompareAndSwapHead(hctx, &hC2, headFromGen(gC3, 1))
					return injectedErr
				}
				return nil
			})
			if _, err := st.CompareAndSwapHead(ctx, &hC1, hC2); !errors.Is(err, injectedErr) {
				t.Fatalf("expected injectedErr at HookAfterHeadReplace for op-c2, got %v", err)
			}
			if concAdvanceErr != nil {
				t.Fatalf("concurrent advance to op-c3 failed: %v", concAdvanceErr)
			}
			lpC2, err := st.LookupPublication(ctx, gC2.Subject, gC2.Partition, inC2.OperationID)
			if err != nil || lpC2.Outcome != localstore.LookupCommitted || !lpC2.ProvenInAncestry {
				t.Fatalf("expected LookupCommitted via ancestry for op-c2 after concurrent advance, got %+v err=%v", lpC2, err)
			}
			st.SetFaultHook(nil)

			// Advance head again to g3 with HookPostCommitAckLoss -> caller gets DiagOutcomeUncertain,
			// then advance to g4 and prove op-3 committed via ancestry!
			facets3, _ := seedFacetObjects(t, ctx, st, "v3")
			g3 := buildTestGeneration(t, cut, facets3, 3, g2.GenerationID, "op-3")
			h3 := headFromGen(g3, 1)
			in3 := intentFromGen(g3, cutDig, 1, now)
			st.SetFaultHook(nil)
			if err := st.SaveGeneration(ctx, g3); err != nil {
				t.Fatal(err)
			}
			if err := st.RecordIntent(ctx, in3); err != nil {
				t.Fatal(err)
			}
			st.SetFaultHook(func(_ context.Context, pt localstore.HookPoint, _ string) error {
				if pt == localstore.HookPostCommitAckLoss {
					return injectedErr
				}
				return nil
			})
			_, ackErr := st.CompareAndSwapHead(ctx, &h2, h3)
			var se *self.SuiError
			if !errors.As(ackErr, &se) || se.Code != self.DiagOutcomeUncertain || !errors.Is(ackErr, localstore.ErrPostCommitAckLoss) {
				t.Fatalf("expected DiagOutcomeUncertain + ErrPostCommitAckLoss, got %v", ackErr)
			}

			// Head advances AGAIN to g4 before reconciling op-3!
			st.SetFaultHook(nil)
			facets4, _ := seedFacetObjects(t, ctx, st, "v4")
			g4 := buildTestGeneration(t, cut, facets4, 4, g3.GenerationID, "op-4")
			if err := st.SaveGeneration(ctx, g4); err != nil {
				t.Fatal(err)
			}
			if _, err := st.CompareAndSwapHead(ctx, &h3, headFromGen(g4, 1)); err != nil {
				t.Fatal(err)
			}
			lp3, err := st.LookupPublication(ctx, g3.Subject, g3.Partition, in3.OperationID)
			if err != nil || lp3.Outcome != localstore.LookupCommitted || !lp3.ProvenInAncestry {
				t.Fatalf("expected LookupCommitted via ancestry for op-3, got %+v err=%v", lp3, err)
			}

			// Also verify LookupAbsent for an operation op-lost-race that raced at g2 and never committed.
			gRace := buildTestGeneration(t, cut, facets4, 3, g2.GenerationID, "op-lost-race")
			inRace := intentFromGen(gRace, cutDig, 1, now)
			if err := st.RecordIntent(ctx, inRace); err != nil {
				t.Fatal(err)
			}
			lpRace, err := st.LookupPublication(ctx, g4.Subject, g4.Partition, inRace.OperationID)
			if err != nil || lpRace.Outcome != localstore.LookupAbsent {
				t.Fatalf("expected LookupAbsent for lost race with unbroken lineage, got %+v err=%v", lpRace, err)
			}

			// Verify LookupUncertain when a lineage gap prevents proving absence or commit.
			if isDisk {
				audGap := testAudience("task-lineage-gap")
				cutGap := cut
				cutGap.Partition = audGap.PartitionKey()
				gGap1 := buildTestGeneration(t, cutGap, facets1, 1, "", "op-gap-1")
				hGap1 := headFromGen(gGap1, 1)
				gGap2 := buildTestGeneration(t, cutGap, facets2, 2, gGap1.GenerationID, "op-gap-2")
				hGap2 := headFromGen(gGap2, 1)
				gGap3 := buildTestGeneration(t, cutGap, facets3, 3, gGap2.GenerationID, "op-gap-3")
				hGap3 := headFromGen(gGap3, 1)
				if err := st.SaveGeneration(ctx, gGap1); err != nil {
					t.Fatal(err)
				}
				if _, err := st.CompareAndSwapHead(ctx, nil, hGap1); err != nil {
					t.Fatal(err)
				}
				if err := st.SaveGeneration(ctx, gGap2); err != nil {
					t.Fatal(err)
				}
				if _, err := st.CompareAndSwapHead(ctx, &hGap1, hGap2); err != nil {
					t.Fatal(err)
				}
				if err := st.SaveGeneration(ctx, gGap3); err != nil {
					t.Fatal(err)
				}
				if _, err := st.CompareAndSwapHead(ctx, &hGap2, hGap3); err != nil {
					t.Fatal(err)
				}
				// Delete gGap2's intermediate manifest + publication index on disk to create an unrecoverable lineage gap.
				if err := st.DeleteGeneration(ctx, audGap.SubjectID(), audGap.PartitionKey(), gGap2.GenerationID); err != nil {
					t.Fatal(err)
				}
				_ = st.Close()
				pubFiles, _ := filepath.Glob(filepath.Join(dir, "publications", "*.json"))
				for _, pf := range pubFiles {
					_ = os.Remove(pf)
				}
				stGap, err := openFn(localstore.WithClock(func() time.Time { return now }), localstore.WithDurableFS(faultFS))
				if err != nil {
					t.Fatal(err)
				}
				defer stGap.Close()
				inGap := localstore.PublicationIntent{
					Schema: self.SchemaVersion, OperationID: "op-gap-unk",
					Subject: audGap.SubjectID(), Partition: audGap.PartitionKey(),
					ExpectedParentID: gGap1.GenerationID, ExpectedSequence: 1,
					CandidateGenerationID: "gen-gap-unk", CandidateSequence: 2,
					CandidateLogicalDigest: self.DigestBytes([]byte("gap-unk")),
					CutDigest:              cutDig, OwnerEpoch: 1, Status: localstore.IntentPending,
					CreatedAt: now, UpdatedAt: now,
				}
				if err := stGap.RecordIntent(ctx, inGap); err != nil {
					t.Fatal(err)
				}
				lpGap, err := stGap.LookupPublication(ctx, audGap.SubjectID(), audGap.PartitionKey(), "op-gap-unk")
				if err != nil || lpGap.Outcome != localstore.LookupUncertain {
					t.Fatalf("expected LookupUncertain on lineage gap, got %+v err=%v", lpGap, err)
				}
			}
		})
	})

	t.Run("distinguish_failed_rename_from_uncertain_dir_sync_and_truncated_committed_object", func(t *testing.T) {
		forEachBackend(t, func(t *testing.T, isDisk bool, dir string, openFn func(opts ...localstore.Option) (*localstore.Store, error)) {
			faultFS := localstore.NewFaultFS(nil)
			st, err := openFn(
				localstore.WithClock(func() time.Time { return now }),
				localstore.WithDurableFS(faultFS),
			)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer st.Close()

			ctx := context.Background()
			facets1, _ := seedFacetObjects(t, ctx, st, "d1")
			cut := testCut(now, "disc-1", "rev-0", "cfg-a")
			cutDig, _ := self.ComputeCutDigest(cut)
			g1 := buildTestGeneration(t, cut, facets1, 1, "", "op-1")
			h1 := headFromGen(g1, 1)
			if err := st.SaveGeneration(ctx, g1); err != nil {
				t.Fatal(err)
			}
			if _, err := st.CompareAndSwapHead(ctx, nil, h1); err != nil {
				t.Fatal(err)
			}

			facets2, _ := seedFacetObjects(t, ctx, st, "d2")
			g2 := buildTestGeneration(t, cut, facets2, 2, g1.GenerationID, "op-2")
			h2 := headFromGen(g2, 1)
			if err := st.SaveGeneration(ctx, g2); err != nil {
				t.Fatal(err)
			}

			// Failed Rename -> OutcomeNotReplaced, NOT quarantined, head still h1.
			renameErr := errors.New("rename failed")
			if isDisk {
				faultFS.FailNext(durable.PhaseRename, "", renameErr)
			} else {
				st.FailNextMemPhase(durable.PhaseRename, g2.GenerationID, renameErr)
			}
			_, err = st.CompareAndSwapHead(ctx, &h1, h2)
			if !durable.IsNotReplaced(err) {
				t.Fatalf("expected OutcomeNotReplaced on rename failure, got %v", err)
			}
			if st.IsQuarantined() {
				t.Fatal("failed rename must NOT quarantine store")
			}
			cur, ok, err := st.GetHead(ctx, h1.Subject, h1.Partition)
			if err != nil || !ok || cur != h1 {
				t.Fatalf("head changed on failed rename: cur=%+v err=%v", cur, err)
			}

			// Failed SyncDir after Rename -> OutcomeDurabilityUnknown, head visible on disk,
			// store QUARANTINED until ReconcileDurability confirms dir sync.
			in2 := intentFromGen(g2, cutDig, 1, now)
			if err := st.RecordIntent(ctx, in2); err != nil {
				t.Fatal(err)
			}
			syncErr := errors.New("syncdir i/o uncertain")
			if isDisk {
				faultFS.FailNext(durable.PhaseSyncDir, "heads", syncErr)
			} else {
				st.FailNextMemPhase(durable.PhaseSyncDir, g2.GenerationID, syncErr)
			}
			_, err = st.CompareAndSwapHead(ctx, &h1, h2)
			var se *self.SuiError
			if !errors.As(err, &se) || se.Code != self.DiagOutcomeUncertain || !durable.IsDurabilityUnknown(err) {
				t.Fatalf("expected DiagOutcomeUncertain + ErrDurabilityUnknown, got %v", err)
			}
			if !st.IsQuarantined() || !st.IsPartitionQuarantined(h2.Subject, h2.Partition) {
				t.Fatal("expected quarantine active after uncertain SyncDir")
			}
			// Normal GetHead holds while quarantined; InspectHeadRaw sees visible h2; LookupPublication returns LookupUncertain.
			if _, _, err := st.GetHead(ctx, h2.Subject, h2.Partition); !errors.Is(err, localstore.ErrQuarantined) {
				t.Fatalf("expected ErrQuarantined on GetHead, got %v", err)
			}
			if rawH, ok, rerr := st.InspectHeadRaw(ctx, h2.Subject, h2.Partition); rerr != nil || !ok || rawH != h2 {
				t.Fatalf("expected InspectHeadRaw to observe visible h2, got %+v ok=%v err=%v", rawH, ok, rerr)
			}
			if lp, lerr := st.LookupPublication(ctx, h2.Subject, h2.Partition, h2.PublicationOperation); lerr != nil || lp.Outcome != localstore.LookupUncertain {
				t.Fatalf("expected LookupUncertain during quarantine, got %+v err=%v", lp, lerr)
			}

			// Cold reopen persists quarantine; ReconcileDurability resolves uncertain dir sync and reconciles op-2.
			if isDisk {
				_ = st.Close()
				st, err = openFn(localstore.WithClock(func() time.Time { return now }), localstore.WithDurableFS(faultFS))
				if err != nil {
					t.Fatalf("reopen during dir-sync quarantine: %v", err)
				}
				defer st.Close()
				if !st.IsPartitionQuarantined(h2.Subject, h2.Partition) {
					t.Fatal("expected quarantine persisted across cold reopen")
				}
			}
			if err := st.ReconcileDurability(ctx); err != nil {
				t.Fatalf("ReconcileDurability: %v", err)
			}
			if st.IsQuarantined() {
				t.Fatalf("expected quarantine cleared after ReconcileDurability, got %+v", st.QuarantineState())
			}
			lpDone, err := st.LookupPublication(ctx, h2.Subject, h2.Partition, h2.PublicationOperation)
			if err != nil || lpDone.Outcome != localstore.LookupCommitted {
				t.Fatalf("expected LookupCommitted after ReconcileDurability, got %+v err=%v", lpDone, err)
			}

			// Externally truncate a committed facet object -> cold reopen + Get/Has/VerifyPartition -> DiagCorrupt + quarantine.
			if isDisk {
				targetDig := g2.Facets[0].ObjectRef.Digest
				_ = st.Close()
				objPath := filepath.Join(dir, "objects", targetDig.Hex()[:2], targetDig.Hex())
				if err := os.Truncate(objPath, 4); err != nil {
					t.Fatalf("truncate committed object: %v", err)
				}
				stBroken, err := openFn(localstore.WithClock(func() time.Time { return now }))
				if err != nil {
					t.Fatalf("reopen with truncated object: %v", err)
				}
				defer stBroken.Close()
				if !stBroken.IsQuarantined() || !stBroken.IsDigestQuarantined(targetDig) || !stBroken.IsPartitionQuarantined(g2.Subject, g2.Partition) {
					t.Fatalf("expected corrupt object & partition quarantine on reopen: %+v", stBroken.QuarantineState())
				}
				_, gerr := stBroken.Get(ctx, targetDig)
				if !errors.As(gerr, &se) || se.Code != self.DiagCorrupt || !errors.Is(gerr, self.ErrCorrupt) {
					t.Fatalf("expected DiagCorrupt on Get truncated object, got %v", gerr)
				}
				if has, herr := stBroken.Has(ctx, targetDig); herr == nil || has {
					t.Fatalf("expected Has error on truncated object, got has=%v err=%v", has, herr)
				}
				if _, verr := stBroken.VerifyPartition(ctx, g2.Subject, g2.Partition); !errors.As(verr, &se) || se.Code != self.DiagCorrupt {
					t.Fatalf("expected DiagCorrupt on VerifyPartition, got %v", verr)
				}
				// ReconcileDurability MUST NOT clear corrupt object quarantine!
				if rerr := stBroken.ReconcileDurability(ctx); !errors.Is(rerr, localstore.ErrQuarantined) {
					t.Fatalf("ReconcileDurability must fail closed on corrupt object, got %v", rerr)
				}

				// Truncated distinct SourceIndexRef.Digest on disk must also be caught as DiagCorrupt + quarantined.
				dirIdx := filepath.Join(t.TempDir(), "srcidx-corrupt")
				stIdx, err := localstore.Open(dirIdx, localstore.WithClock(func() time.Time { return now }))
				if err != nil {
					t.Fatal(err)
				}
				facetsIdx, _ := seedFacetObjects(t, ctx, stIdx, "idx")
				gIdx := buildTestGeneration(t, cut, facetsIdx, 1, "", "op-idx")
				idxBytes := []byte(`{"sourceIndex":"must-verify"}`)
				idxDig := self.DigestBytes(idxBytes)
				if err := stIdx.Put(ctx, idxDig, idxBytes); err != nil {
					t.Fatal(err)
				}
				gIdx.SourceIndexRef = self.Ref{ID: "srcidx-1", Revision: "r1", Digest: idxDig}
				if err := stIdx.SaveGeneration(ctx, gIdx); err != nil {
					t.Fatal(err)
				}
				if _, err := stIdx.CompareAndSwapHead(ctx, nil, headFromGen(gIdx, 1)); err != nil {
					t.Fatal(err)
				}
				_ = stIdx.Close()
				if err := os.Truncate(filepath.Join(dirIdx, "objects", idxDig.Hex()[:2], idxDig.Hex()), 3); err != nil {
					t.Fatal(err)
				}
				stIdxBroken, err := localstore.Open(dirIdx, localstore.WithClock(func() time.Time { return now }))
				if err != nil {
					t.Fatal(err)
				}
				defer stIdxBroken.Close()
				if !stIdxBroken.IsQuarantined() || !stIdxBroken.IsDigestQuarantined(idxDig) || !stIdxBroken.IsPartitionQuarantined(gIdx.Subject, gIdx.Partition) {
					t.Fatalf("expected truncated SourceIndexRef.Digest quarantined on reopen: %+v", stIdxBroken.QuarantineState())
				}
				if _, verr := stIdxBroken.VerifyPartition(ctx, gIdx.Subject, gIdx.Partition); !errors.As(verr, &se) || se.Code != self.DiagCorrupt {
					t.Fatalf("expected DiagCorrupt on VerifyPartition with truncated SourceIndexRef, got %v", verr)
				}
			}
		})
	})
}

func TestC20LockingSymlinksRetentionTombstonesAndRevocations(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

	t.Run("file_locking_and_unsupported_platform_fail_closed", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "locked-store")
		st1, err := localstore.Open(dir)
		if err != nil {
			t.Fatalf("Open 1: %v", err)
		}
		// Second open on same directory must fail closed with ErrLockHeld.
		if _, err := localstore.Open(dir); !errors.Is(err, localstore.ErrLockHeld) {
			_ = st1.Close()
			t.Fatalf("expected ErrLockHeld on second Open, got %v", err)
		}
		if err := st1.Close(); err != nil {
			t.Fatalf("Close 1: %v", err)
		}
		// Reopen after Close succeeds.
		st2, err := localstore.Open(dir)
		if err != nil {
			t.Fatalf("reopen after unlock: %v", err)
		}
		_ = st2.Close()

		// Unsupported platform locking must fail closed (never silent no-op).
		if _, err := localstore.Open(filepath.Join(t.TempDir(), "unsup"), localstore.WithSimulatedUnsupportedLock()); !errors.Is(err, localstore.ErrLockUnsupported) {
			t.Fatalf("expected ErrLockUnsupported, got %v", err)
		}
	})

	t.Run("symlink_rejection", func(t *testing.T) {
		targetFile := filepath.Join(t.TempDir(), "target")
		if err := os.WriteFile(targetFile, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		targetDir := t.TempDir()

		t.Run("symlink_root", func(t *testing.T) {
			symRoot := filepath.Join(t.TempDir(), "sym-root")
			if err := os.Symlink(targetDir, symRoot); err != nil {
				t.Fatal(err)
			}
			if _, err := localstore.Open(symRoot); !errors.Is(err, localstore.ErrSymlink) {
				t.Fatalf("expected ErrSymlink for symlinked root, got %v", err)
			}
		})

		t.Run("symlink_lock", func(t *testing.T) {
			lockDir := filepath.Join(t.TempDir(), "sym-lock-dir")
			if err := os.MkdirAll(lockDir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(targetFile, filepath.Join(lockDir, "LOCK")); err != nil {
				t.Fatal(err)
			}
			if _, err := localstore.Open(lockDir); !errors.Is(err, localstore.ErrSymlink) {
				t.Fatalf("expected ErrSymlink for symlinked LOCK, got %v", err)
			}
		})

		t.Run("symlink_objects_dir", func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "sym-objs")
			if err := os.MkdirAll(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(targetDir, filepath.Join(dir, "objects")); err != nil {
				t.Fatal(err)
			}
			if _, err := localstore.Open(dir); !errors.Is(err, localstore.ErrSymlink) {
				t.Fatalf("expected ErrSymlink for symlinked objects dir, got %v", err)
			}
		})

		t.Run("symlink_heads_dir_and_revocations", func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "sym-heads")
			if err := os.MkdirAll(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(targetDir, filepath.Join(dir, "heads")); err != nil {
				t.Fatal(err)
			}
			if _, err := localstore.Open(dir); !errors.Is(err, localstore.ErrSymlink) {
				t.Fatalf("expected ErrSymlink for symlinked heads dir, got %v", err)
			}

			dir2 := filepath.Join(t.TempDir(), "sym-rev")
			if err := os.MkdirAll(dir2, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(targetFile, filepath.Join(dir2, "revocations.json")); err != nil {
				t.Fatal(err)
			}
			if _, err := localstore.Open(dir2); !errors.Is(err, localstore.ErrSymlink) {
				t.Fatalf("expected ErrSymlink for symlinked revocations.json, got %v", err)
			}
		})

		t.Run("symlink_object_file", func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "sym-obj-dir")
			st, err := localstore.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			d := self.DigestBytes([]byte("real"))
			_ = st.Close()
			shardDir := filepath.Join(dir, "objects", d.Hex()[:2])
			if err := os.MkdirAll(shardDir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(targetFile, filepath.Join(shardDir, d.Hex())); err != nil {
				t.Fatal(err)
			}
			st, err = localstore.Open(dir)
			if err != nil {
				if !errors.Is(err, localstore.ErrSymlink) {
					t.Fatalf("expected ErrSymlink, got %v", err)
				}
				return
			}
			if _, err := st.Get(context.Background(), d); !errors.Is(err, localstore.ErrSymlink) {
				_ = st.Close()
				t.Fatalf("expected ErrSymlink on Get, got %v", err)
			}
			_ = st.Close()
		})
	})

	t.Run("retention_gc_reader_leases_tombstones_revocations_restore_successor", func(t *testing.T) {
		forEachBackend(t, func(t *testing.T, isDisk bool, dir string, openFn func(opts ...localstore.Option) (*localstore.Store, error)) {
			clk := now
			clockFn := func() time.Time { return clk }

			// RequireRetentionPolicy without policy must refuse persistent writes.
			stNoPol, err := openFn(localstore.WithClock(clockFn), localstore.WithRequireRetentionPolicy(true))
			if err != nil {
				t.Fatalf("open no-policy: %v", err)
			}
			ctx := context.Background()
			facets0, _ := seedFacetObjects(t, ctx, stNoPol, "np")
			cut0 := testCut(clk, "disc-1", "rev-0", "cfg-a")
			g0 := buildTestGeneration(t, cut0, facets0, 1, "", "op-np")
			if err := stNoPol.SaveGeneration(ctx, g0); !errors.Is(err, localstore.ErrNoRetentionPolicy) {
				_ = stNoPol.Close()
				t.Fatalf("expected ErrNoRetentionPolicy, got %v", err)
			}
			_ = stNoPol.Close()

			if isDisk {
				dir = filepath.Join(t.TempDir(), "c20-store")
				openFn = func(opts ...localstore.Option) (*localstore.Store, error) {
					return localstore.Open(dir, opts...)
				}
			}

			policy := localstore.RetentionPolicy{
				MaxRetentionPeriod:    24 * time.Hour,
				MaxHistoricalVersions: 2, // active + 1 ancestor
				PreserveTombstones:    true,
				RequirePolicy:         true,
			}
			st, err := openFn(localstore.WithClock(clockFn), localstore.WithRetentionPolicy(policy), localstore.WithRequireRetentionPolicy(true))
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer st.Close()

			// Publish Gen 1 -> Gen 2 -> Gen 3 -> Gen 4 with distinct staged SourceIndexRef objects.
			facets1, _ := seedFacetObjects(t, ctx, st, "g1")
			cut1 := testCut(clk, "disc-1", "rev-0", "cfg-a")
			cut1Dig, _ := self.ComputeCutDigest(cut1)
			g1 := buildTestGeneration(t, cut1, facets1, 1, "", "op-1")
			h1 := headFromGen(g1, 1)
			if err := st.SaveGeneration(ctx, g1); err != nil {
				t.Fatal(err)
			}
			if _, err := st.CompareAndSwapHead(ctx, nil, h1); err != nil {
				t.Fatal(err)
			}

			facets2, _ := seedFacetObjects(t, ctx, st, "g2")
			g2 := buildTestGeneration(t, cut1, facets2, 2, g1.GenerationID, "op-2")
			srcIdxG2Bytes := []byte(`{"sourceIndex":"g2-reclaimed"}`)
			srcIdxG2Dig := self.DigestBytes(srcIdxG2Bytes)
			if err := st.Put(ctx, srcIdxG2Dig, srcIdxG2Bytes); err != nil {
				t.Fatal(err)
			}
			g2.SourceIndexRef = self.Ref{ID: "srcidx-g2", Revision: "r2", Digest: srcIdxG2Dig}
			h2 := headFromGen(g2, 1)
			if err := st.SaveGeneration(ctx, g2); err != nil {
				t.Fatal(err)
			}
			if _, err := st.CompareAndSwapHead(ctx, &h1, h2); err != nil {
				t.Fatal(err)
			}

			facets3, _ := seedFacetObjects(t, ctx, st, "g3")
			g3 := buildTestGeneration(t, cut1, facets3, 3, g2.GenerationID, "op-3")
			h3 := headFromGen(g3, 1)
			if err := st.SaveGeneration(ctx, g3); err != nil {
				t.Fatal(err)
			}
			if _, err := st.CompareAndSwapHead(ctx, &h2, h3); err != nil {
				t.Fatal(err)
			}

			facets4, _ := seedFacetObjects(t, ctx, st, "g4")
			g4 := buildTestGeneration(t, cut1, facets4, 4, g3.GenerationID, "op-4")
			srcIdxG4Bytes := []byte(`{"sourceIndex":"g4-active-must-survive"}`)
			srcIdxG4Dig := self.DigestBytes(srcIdxG4Bytes)
			if err := st.Put(ctx, srcIdxG4Dig, srcIdxG4Bytes); err != nil {
				t.Fatal(err)
			}
			g4.SourceIndexRef = self.Ref{ID: "srcidx-g4", Revision: "r4", Digest: srcIdxG4Dig}
			h4 := headFromGen(g4, 1)
			if err := st.SaveGeneration(ctx, g4); err != nil {
				t.Fatal(err)
			}
			if _, err := st.CompareAndSwapHead(ctx, &h3, h4); err != nil {
				t.Fatal(err)
			}
			// Direct DeleteObject on active generation's distinct SourceIndexRef.Digest must fail closed.
			if err := st.DeleteObject(ctx, srcIdxG4Dig); !errors.Is(err, localstore.ErrProtectedByActive) {
				t.Fatalf("expected ErrProtectedByActive deleting active SourceIndexRef.Digest, got %v", err)
			}

			// Acquire active ReaderLease protecting Gen 1 + pinned extra digest!
			pinnedObj := []byte(`{"pinned":"reader-lease"}`)
			pinnedDig := self.DigestBytes(pinnedObj)
			if err := st.Put(ctx, pinnedDig, pinnedObj); err != nil {
				t.Fatal(err)
			}
			if _, err := st.AcquireReaderLease(ctx, localstore.ReaderLease{
				Schema:        self.SchemaVersion,
				LeaseID:       "lease-g1",
				Subject:       g1.Subject,
				Partition:     g1.Partition,
				GenerationID:  g1.GenerationID,
				PinnedDigests: []self.Digest{pinnedDig},
				AcquiredAt:    clk,
				ExpiresAt:     clk.Add(10 * time.Minute),
			}); err != nil {
				t.Fatal(err)
			}

			// Also add an expirable tombstone with MaxSequence=1 (Gen 1 still protected by lease,
			// so tombstone MUST be preserved while Gen 1 can reappear!).
			expAt := clk.Add(1 * time.Minute)
			if err := st.AddTombstone(ctx, localstore.Tombstone{
				Schema:      self.SchemaVersion,
				ID:          "tmb-exp-seq1",
				Kind:        localstore.TombstoneOptionalData,
				Subject:     g1.Subject,
				Partition:   g1.Partition,
				SourceID:    "optional-notes",
				MaxSequence: 1,
				Reason:      "optional cleanup",
				CreatedAt:   clk,
				ExpiresAt:   &expAt,
			}); err != nil {
				t.Fatal(err)
			}

			clk = clk.Add(2 * time.Minute)
			policy.Now = clk
			rep1, err := st.CollectGarbage(ctx, policy)
			if err != nil {
				t.Fatalf("CollectGarbage pass 1: %v", err)
			}
			// Gen 4 (active), Gen 3 (historical window), Gen 1 (lease) protected; Gen 2 reclaimed & tombstoned!
			if !slices.Contains(rep1.ProtectedGenerations, g1.GenerationID) ||
				!slices.Contains(rep1.ProtectedGenerations, g3.GenerationID) ||
				!slices.Contains(rep1.ProtectedGenerations, g4.GenerationID) {
				t.Fatalf("unexpected ProtectedGenerations: %v", rep1.ProtectedGenerations)
			}
			if !slices.Equal(rep1.ReclaimedGenerations, []string{g2.GenerationID}) {
				t.Fatalf("expected [%s] reclaimed, got %v", g2.GenerationID, rep1.ReclaimedGenerations)
			}
			if has, _ := st.Has(ctx, pinnedDig); !has {
				t.Fatal("leased pinnedDig must survive GC")
			}
			if has, _ := st.Has(ctx, srcIdxG4Dig); !has {
				t.Fatal("active generation distinct SourceIndexRef.Digest must survive GC")
			}
			if has, _ := st.Has(ctx, srcIdxG2Dig); has {
				t.Fatal("reclaimed g2 distinct SourceIndexRef.Digest should be reclaimed by GC")
			}
			if rep1.ExpiredTombstones != 0 {
				t.Fatalf("tmb-exp-seq1 must be preserved while seq 1 is still retained, got expired=%d", rep1.ExpiredTombstones)
			}

			// Release lease and run GC again -> Gen 1 & pinnedDig reclaimed; now minRetainedSeq=3 > MaxSequence=1 -> tmb-exp-seq1 expires!
			if err := st.ReleaseReaderLease(ctx, "lease-g1"); err != nil {
				t.Fatal(err)
			}
			policy.Now = clk
			rep2, err := st.CollectGarbage(ctx, policy)
			if err != nil {
				t.Fatalf("CollectGarbage pass 2: %v", err)
			}
			if !slices.Contains(rep2.ReclaimedGenerations, g1.GenerationID) {
				t.Fatalf("expected g1 reclaimed after lease release, got %v", rep2.ReclaimedGenerations)
			}
			if has, _ := st.Has(ctx, pinnedDig); has {
				t.Fatal("pinnedDig should be reclaimed after lease release")
			}
			if rep2.ExpiredTombstones != 1 {
				t.Fatalf("expected tmb-exp-seq1 expired once minRetainedSeq > 1, got %d", rep2.ExpiredTombstones)
			}

			// Record revocation + DeleteOptionalData + cold reopen verification.
			wm1, err := st.RecordRevocation(ctx, localstore.RevocationRecord{
				Subject:  g4.Subject,
				SourceID: "statements",
				Reason:   "operator revoked statements",
			})
			if err != nil || !strings.HasPrefix(wm1, "rev-1-") {
				t.Fatalf("RecordRevocation: wm=%q err=%v", wm1, err)
			}

			optData := []byte(`{"optional":"secret-summary"}`)
			optDig := self.DigestBytes(optData)
			if err := st.Put(ctx, optDig, optData); err != nil {
				t.Fatal(err)
			}
			if err := st.DeleteOptionalData(ctx, g4.Subject, g4.Partition, "optional-src", []self.Digest{optDig}, 4, "deleted optional"); err != nil {
				t.Fatalf("DeleteOptionalData: %v", err)
			}
			if _, err := st.Get(ctx, optDig); !errors.Is(err, localstore.ErrTombstoned) {
				t.Fatalf("expected ErrTombstoned getting deleted optional object, got %v", err)
			}

			// Cold reopen: revocations, watermark, tombstones, and deleted optional status must all survive!
			if isDisk {
				_ = st.Close()
				st, err = openFn(localstore.WithClock(clockFn), localstore.WithRetentionPolicy(policy), localstore.WithRequireRetentionPolicy(true))
				if err != nil {
					t.Fatalf("cold reopen: %v", err)
				}
				defer st.Close()
			}
			revs, wmAfter, err := st.Revocations(ctx, g4.Subject, g4.Partition)
			if err != nil || len(revs) != 1 || wmAfter != wm1 {
				t.Fatalf("reopened Revocations: len=%d wm=%q (want %q) err=%v", len(revs), wmAfter, wm1, err)
			}
			if revoked, err := st.IsRevoked(ctx, g4.Subject, g4.Partition, "statements", "", ""); err != nil || !revoked {
				t.Fatalf("expected statements revoked after reopen, got revoked=%v err=%v", revoked, err)
			}
			if tomb, err := st.IsTombstoned(ctx, g4.Subject, g4.Partition, g2.GenerationID, optDig); err != nil || !tomb {
				t.Fatalf("expected tombstones persisted across reopen, got tomb=%v err=%v", tomb, err)
			}
			if gotIdx, err := st.Get(ctx, srcIdxG4Dig); err != nil || string(gotIdx) != string(srcIdxG4Bytes) {
				t.Fatalf("active generation distinct SourceIndexRef.Digest must survive GC and reopen: got=%q err=%v", gotIdx, err)
			}
			// Restoring deleted optional object must fail closed (cannot reconstruct from cache/old store).
			if err := st.Put(ctx, optDig, optData); !errors.Is(err, localstore.ErrTombstoned) {
				t.Fatalf("expected ErrTombstoned re-putting deleted optional data, got %v", err)
			}

			// Restore-as-successor (referencing permitted g3 content with current policy/revocations/config):
			// Must increment sequence (4 -> 5), NEVER decrement sequence to 3!
			cutRestore := testCut(clk, "disc-1", wmAfter, "cfg-b")
			g5 := buildTestGeneration(t, cutRestore, facets3, 5, g4.GenerationID, "op-restore-5")
			if err := st.SaveGeneration(ctx, g5); err != nil {
				t.Fatalf("SaveGeneration restore g5: %v", err)
			}
			// Attempting to restore with decremented sequence (seq=3) must fail closed.
			badRestoreHead := headFromGen(g5, 1)
			badRestoreHead.Sequence = 3
			if _, err := st.CompareAndSwapHead(ctx, &h4, badRestoreHead); !errors.Is(err, self.ErrConflict) {
				t.Fatalf("expected ErrConflict on decremented restore sequence, got %v", err)
			}
			h5, err := st.CompareAndSwapHead(ctx, &h4, headFromGen(g5, 1))
			if err != nil || h5.Sequence != 5 || h5.ParentID != g4.GenerationID {
				t.Fatalf("restore-as-successor CAS: h5=%+v err=%v", h5, err)
			}

			// Pending revocation WAL crash replay on disk.
			if isDisk {
				_ = st.Close()
				pendPath := filepath.Join(dir, "revocations.pending.json")
				pendRec := []localstore.RevocationRecord{{
					Schema:    self.SchemaVersion,
					ID:        "rev-wal-replay",
					Watermark: 2,
					Subject:   g4.Subject,
					SourceID:  "notes-wal",
					Reason:    "crash before WAL commit",
					RevokedAt: clk,
				}}
				rawPend, err := json.Marshal(pendRec)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(pendPath, rawPend, 0o600); err != nil {
					t.Fatal(err)
				}
				stWAL, err := openFn(localstore.WithClock(clockFn), localstore.WithRetentionPolicy(policy))
				if err != nil {
					t.Fatalf("open with pending WAL: %v", err)
				}
				defer stWAL.Close()
				if revoked, err := stWAL.IsRevoked(ctx, g4.Subject, "", "notes-wal", "", ""); err != nil || !revoked {
					t.Fatalf("expected WAL revocation replayed on Open, got revoked=%v err=%v", revoked, err)
				}
				if _, err := os.Stat(pendPath); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("expected revocations.pending.json cleaned after replay, stat=%v", err)
				}
			}
			_ = cut1Dig
		})
	})
}

func TestC20ColdSubprocessReopenAndSchemaRejection(t *testing.T) {
	if role := os.Getenv("LOCALSTORE_SUBPROCESS_ROLE"); role == "write_and_exit" {
		dir := os.Getenv("LOCALSTORE_SUBPROCESS_DIR")
		now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
		st, err := localstore.Open(dir, localstore.WithClock(func() time.Time { return now }))
		if err != nil {
			os.Exit(11)
		}
		ctx := context.Background()
		aud := testAudience("task-proc")
		var facets [self.FacetCount]self.FacetRef
		for i, k := range self.AllFacetKinds() {
			raw := []byte(`{"from":"child-proc","facet":"` + string(k) + `"}`)
			dig := self.DigestBytes(raw)
			if err := st.Put(ctx, dig, raw); err != nil {
				os.Exit(12)
			}
			facets[i] = self.FacetRef{
				Kind: k, Schema: self.SchemaVersion, LogicalDigest: dig,
				ObjectRef:         self.Ref{ID: "proc-" + string(k), Revision: "r1", Digest: dig},
				InputDependencies: []string{"builds"},
			}
		}
		cut := testCut(now, "disc-1", "rev-0", "cfg-a")
		cut.Partition = aud.PartitionKey()
		logDig, err := self.ComputeLogicalDigest(cut.Subject, cut.Partition, cut.PolicyRevision, cut.ConfigRef, facets, []self.SourceCoverage{}, []self.Conflict{})
		if err != nil {
			os.Exit(12)
		}
		g := self.Generation{
			Schema: self.SchemaVersion, Subject: aud.SubjectID(), Partition: aud.PartitionKey(),
			Sequence: 1, GenerationID: "gen-proc-1", LogicalDigest: logDig,
			Cut: cut, Facets: facets, Coverage: []self.SourceCoverage{}, Conflicts: []self.Conflict{},
			SourceIndexRef:   self.Ref{ID: "srcidx", Revision: "r1", Digest: self.DigestBytes([]byte("srcidx-proc"))},
			EvaluatorVersion: self.DefaultEvaluatorVersion, PublicationOperation: "op-proc-1",
		}
		if err := st.SaveGeneration(ctx, g); err != nil {
			os.Exit(12)
		}
		h := headFromGen(g, 1)
		if _, err := st.CompareAndSwapHead(ctx, nil, h); err != nil {
			os.Exit(13)
		}
		if _, err := st.RecordRevocation(ctx, localstore.RevocationRecord{
			Subject:  aud.SubjectID(),
			SourceID: "rev-child",
			Reason:   "child revocation",
		}); err != nil {
			os.Exit(14)
		}
		_ = st.Close()
		os.Exit(0)
	}

	dir := filepath.Join(t.TempDir(), "subproc-store")
	cmd := exec.Command(os.Args[0], "-test.run=^TestC20ColdSubprocessReopenAndSchemaRejection$")
	cmd.Env = append(os.Environ(),
		"LOCALSTORE_SUBPROCESS_ROLE=write_and_exit",
		"LOCALSTORE_SUBPROCESS_DIR="+dir,
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child subprocess failed: %v\n%s", err, out)
	}

	// Fresh parent process opens the store cleanly and verifies child's persisted state.
	st, err := localstore.Open(dir)
	if err != nil {
		t.Fatalf("parent cold open: %v", err)
	}
	defer st.Close()

	ctx := context.Background()
	aud := testAudience("task-proc")
	h, ok, err := st.GetHead(ctx, aud.SubjectID(), aud.PartitionKey())
	if err != nil || !ok || h.GenerationID != "gen-proc-1" {
		t.Fatalf("parent GetHead: h=%+v ok=%v err=%v", h, ok, err)
	}
	if rev, err := st.IsRevoked(ctx, aud.SubjectID(), "", "rev-child", "", ""); err != nil || !rev {
		t.Fatalf("parent IsRevoked: rev=%v err=%v", rev, err)
	}

	// Unknown schema version must fail closed with DiagIncompatible.
	badHead := h
	badHead.Schema = 99
	if err := badHead.Validate(); err == nil {
		t.Fatal("expected unknown HeadValue schema 99 rejection")
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || se.Code != self.DiagIncompatible {
			t.Fatalf("expected DiagIncompatible, got %v", err)
		}
	}
	badIntent := localstore.PublicationIntent{
		Schema: 99, OperationID: "op-bad-schema",
		Subject: aud.SubjectID(), Partition: aud.PartitionKey(),
		CandidateGenerationID: "gen-2", CandidateSequence: 2,
		ExpectedParentID: "gen-1", ExpectedSequence: 1,
		CandidateLogicalDigest: h.LogicalDigest, CutDigest: h.LogicalDigest,
		OwnerEpoch: 1, Status: localstore.IntentPending,
	}
	if err := st.RecordIntent(ctx, badIntent); err == nil {
		t.Fatal("expected unknown intent schema 99 rejection")
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || se.Code != self.DiagIncompatible {
			t.Fatalf("expected DiagIncompatible for intent schema 99, got %v", err)
		}
	}
}

func TestC18ManifestImmutabilityAndLocalSourceIndex(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

	t.Run("changed_same_id_save_rejected_identical_replay_allowed_both_backends", func(t *testing.T) {
		forEachBackend(t, func(t *testing.T, isDisk bool, dir string, openFn func(opts ...localstore.Option) (*localstore.Store, error)) {
			st, err := openFn(localstore.WithClock(func() time.Time { return now }))
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer st.Close()

			ctx := context.Background()
			facets, _ := seedFacetObjects(t, ctx, st, "imm-1")
			cut := testCut(now, "disc-imm-1", "rev-0", "cfg-imm")
			g1 := buildTestGeneration(t, cut, facets, 1, "", "op-imm-1")
			if err := st.SaveGeneration(ctx, g1); err != nil {
				t.Fatalf("initial SaveGeneration(g1): %v", err)
			}

			// Mutating a staged (unpublished) generation under same ID must fail with DiagConflict.
			stagedMut := g1.Clone()
			stagedMut.Cut.MemoryPin = "pin-staged-mutated"
			if err := st.SaveGeneration(ctx, stagedMut); err == nil {
				t.Fatal("expected conflict overwriting staged generation with changed Cut.MemoryPin")
			} else {
				var se *self.SuiError
				if !errors.Is(err, self.ErrConflict) || !errors.As(err, &se) || se.Code != self.DiagConflict {
					t.Fatalf("expected DiagConflict/ErrConflict for staged overwrite, got %v", err)
				}
			}

			// Publish g1 as active head.
			if _, err := st.CompareAndSwapHead(ctx, nil, headFromGen(g1, 1)); err != nil {
				t.Fatalf("CAS h1: %v", err)
			}

			// Identical replay on active head must be idempotent.
			if err := st.SaveGeneration(ctx, g1); err != nil {
				t.Fatalf("identical SaveGeneration replay failed: %v", err)
			}

			// Changed same-ID SaveGeneration on active head (e.g. changed Cut.MemoryPin) must fail closed.
			activeMut := g1.Clone()
			activeMut.Cut.MemoryPin = "pin-active-mutated"
			if err := st.SaveGeneration(ctx, activeMut); err == nil {
				t.Fatal("expected conflict overwriting active head generation with changed Cut.MemoryPin")
			} else {
				var se *self.SuiError
				if !errors.Is(err, self.ErrConflict) || !errors.As(err, &se) || se.Code != self.DiagConflict {
					t.Fatalf("expected DiagConflict/ErrConflict for active overwrite, got %v", err)
				}
			}

			// Persisted manifest must retain original Cut.MemoryPin.
			got, err := st.LoadGeneration(ctx, g1.Subject, g1.Partition, g1.GenerationID)
			if err != nil {
				t.Fatalf("LoadGeneration(g1): %v", err)
			}
			if got.Cut.MemoryPin != g1.Cut.MemoryPin {
				t.Fatalf("active manifest mutated! want MemoryPin=%q got %q", g1.Cut.MemoryPin, got.Cut.MemoryPin)
			}

			if isDisk {
				if err := st.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				st2, err := localstore.Open(dir, localstore.WithClock(func() time.Time { return now }))
				if err != nil {
					t.Fatalf("reopen: %v", err)
				}
				defer st2.Close()
				if st2.IsQuarantined() {
					t.Fatalf("unexpected quarantine after rejected overwrite: %+v", st2.QuarantineState())
				}
				got2, err := st2.LoadGeneration(ctx, g1.Subject, g1.Partition, g1.GenerationID)
				if err != nil || got2.Cut.MemoryPin != g1.Cut.MemoryPin {
					t.Fatalf("reopened manifest wrong: got=%+v err=%v", got2, err)
				}
				// Re-attempt changed overwrite after cold reopen too.
				if err := st2.SaveGeneration(ctx, activeMut); !errors.Is(err, self.ErrConflict) {
					t.Fatalf("expected ErrConflict after cold reopen, got %v", err)
				}
			}
		})
	})

	t.Run("missing_or_truncated_disk_manifest_or_checksum_fails_cas", func(t *testing.T) {
		type tamperCase struct {
			name       string
			suffix     string
			truncateTo int64 // <0 means remove
			wantCode   self.DiagnosticCode
		}
		cases := []tamperCase{
			{name: "missing_manifest_json", suffix: ".json", truncateTo: -1, wantCode: self.DiagIncompleteHistory},
			{name: "truncated_manifest_json", suffix: ".json", truncateTo: 8, wantCode: self.DiagCorrupt},
			{name: "missing_manifest_sha256", suffix: ".sha256", truncateTo: -1, wantCode: self.DiagCorrupt},
			{name: "truncated_manifest_sha256", suffix: ".sha256", truncateTo: 8, wantCode: self.DiagCorrupt},
			{name: "missing_manifest_meta", suffix: ".meta", truncateTo: -1, wantCode: self.DiagCorrupt},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				dir := filepath.Join(t.TempDir(), tc.name)
				st, err := localstore.Open(dir, localstore.WithClock(func() time.Time { return now }))
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				defer st.Close()

				ctx := context.Background()
				facets, _ := seedFacetObjects(t, ctx, st, tc.name)
				cut := testCut(now, "disc-"+tc.name, "rev-0", "cfg-1")
				g1 := buildTestGeneration(t, cut, facets, 1, "", "op-"+tc.name)
				if err := st.SaveGeneration(ctx, g1); err != nil {
					t.Fatalf("SaveGeneration: %v", err)
				}

				matches, gerr := filepath.Glob(filepath.Join(dir, "manifests", "*", "*.json"))
				if gerr != nil || len(matches) != 1 {
					t.Fatalf("expected 1 manifest file, got %v err=%v", matches, gerr)
				}
				target := strings.TrimSuffix(matches[0], ".json") + tc.suffix
				if tc.truncateTo < 0 {
					if err := os.Remove(target); err != nil {
						t.Fatalf("Remove(%s): %v", target, err)
					}
				} else {
					if err := os.Truncate(target, tc.truncateTo); err != nil {
						t.Fatalf("Truncate(%s): %v", target, err)
					}
				}

				_, casErr := st.CompareAndSwapHead(ctx, nil, headFromGen(g1, 1))
				if casErr == nil {
					t.Fatalf("expected CompareAndSwapHead to fail for %s", tc.name)
				}
				var se *self.SuiError
				if !errors.As(casErr, &se) || se.Code != tc.wantCode {
					t.Fatalf("expected %s for %s, got %v", tc.wantCode, tc.name, casErr)
				}
				headFiles, hgErr := filepath.Glob(filepath.Join(dir, "heads", "*.json"))
				if hgErr != nil || len(headFiles) != 0 {
					t.Fatalf("expected no persisted head file after %s, got %v (glob err=%v)", tc.name, headFiles, hgErr)
				}
				_, hasHead, gerr := st.GetHead(ctx, g1.Subject, g1.Partition)
				if tc.wantCode == self.DiagCorrupt {
					if !st.IsQuarantined() || !errors.Is(gerr, localstore.ErrQuarantined) || hasHead {
						t.Fatalf("expected quarantined empty head after %s, hasHead=%v err=%v", tc.name, hasHead, gerr)
					}
				} else if gerr != nil || hasHead {
					t.Fatalf("expected no published head after %s, hasHead=%v err=%v", tc.name, hasHead, gerr)
				}
			})
		}
	})

	t.Run("deleted_active_local_source_index_detected_on_reopen_while_external_index_allowed", func(t *testing.T) {
		ctx := context.Background()

		// 1. Local staged SourceIndexRef: deleting its object while closed must quarantine on reopen.
		dirLocal := filepath.Join(t.TempDir(), "local-idx-deleted")
		st, err := localstore.Open(dirLocal, localstore.WithClock(func() time.Time { return now }))
		if err != nil {
			t.Fatalf("Open(dirLocal): %v", err)
		}
		facets, _ := seedFacetObjects(t, ctx, st, "local-idx")
		idxBytes := []byte(`{"sourceIndex":"local-staged"}`)
		idxDig := self.DigestBytes(idxBytes)
		if err := st.Put(ctx, idxDig, idxBytes); err != nil {
			t.Fatalf("Put(idx): %v", err)
		}
		cut := testCut(now, "disc-idx", "rev-0", "cfg-idx")
		g1 := buildTestGeneration(t, cut, facets, 1, "", "op-local-idx")
		g1.SourceIndexRef = self.Ref{ID: "srcidx-local", Revision: "r1", Digest: idxDig}
		if err := st.SaveGeneration(ctx, g1); err != nil {
			t.Fatalf("SaveGeneration: %v", err)
		}
		if _, err := st.CompareAndSwapHead(ctx, nil, headFromGen(g1, 1)); err != nil {
			t.Fatalf("CAS: %v", err)
		}
		if err := st.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		if err := os.Remove(filepath.Join(dirLocal, "objects", idxDig.Hex()[:2], idxDig.Hex())); err != nil {
			t.Fatalf("Remove local SourceIndex object: %v", err)
		}
		stBroken, err := localstore.Open(dirLocal, localstore.WithClock(func() time.Time { return now }))
		if err != nil {
			t.Fatalf("reopen dirLocal: %v", err)
		}
		defer stBroken.Close()
		if !stBroken.IsQuarantined() || !stBroken.IsPartitionQuarantined(g1.Subject, g1.Partition) {
			t.Fatalf("expected quarantine after deleted active local SourceIndexRef, got %+v", stBroken.QuarantineState())
		}
		var se *self.SuiError
		if _, verr := stBroken.VerifyPartition(ctx, g1.Subject, g1.Partition); !errors.As(verr, &se) || se.Code != self.DiagCorrupt {
			t.Fatalf("expected DiagCorrupt on VerifyPartition, got %v", verr)
		}
		if _, lerr := stBroken.LoadGeneration(ctx, g1.Subject, g1.Partition, g1.GenerationID); !errors.As(lerr, &se) || se.Code != self.DiagCorrupt {
			t.Fatalf("expected DiagCorrupt on LoadGeneration, got %v", lerr)
		}

		// 2. External non-staged SourceIndexRef (never Put in ObjectStore): reopen & verify must still pass.
		dirExt := filepath.Join(t.TempDir(), "external-idx")
		stExt, err := localstore.Open(dirExt, localstore.WithClock(func() time.Time { return now }))
		if err != nil {
			t.Fatalf("Open(dirExt): %v", err)
		}
		facetsExt, _ := seedFacetObjects(t, ctx, stExt, "ext-idx")
		gExt := buildTestGeneration(t, cut, facetsExt, 1, "", "op-ext-idx")
		gExt.SourceIndexRef = self.Ref{ID: "srcidx-ext", Revision: "r1", Digest: self.DigestBytes([]byte("external-only-index"))}
		if err := stExt.SaveGeneration(ctx, gExt); err != nil {
			t.Fatalf("SaveGeneration(ext): %v", err)
		}
		if _, err := stExt.CompareAndSwapHead(ctx, nil, headFromGen(gExt, 1)); err != nil {
			t.Fatalf("CAS(ext): %v", err)
		}
		if err := stExt.Close(); err != nil {
			t.Fatalf("Close(ext): %v", err)
		}
		stExt2, err := localstore.Open(dirExt, localstore.WithClock(func() time.Time { return now }))
		if err != nil {
			t.Fatalf("reopen dirExt: %v", err)
		}
		defer stExt2.Close()
		if stExt2.IsQuarantined() {
			t.Fatalf("unexpected quarantine for external SourceIndexRef: %+v", stExt2.QuarantineState())
		}
		if rep, verr := stExt2.VerifyPartition(ctx, gExt.Subject, gExt.Partition); verr != nil || !rep.VerifiedGeneration {
			t.Fatalf("VerifyPartition(ext): rep=%+v err=%v", rep, verr)
		}
		if _, lerr := stExt2.LoadGeneration(ctx, gExt.Subject, gExt.Partition, gExt.GenerationID); lerr != nil {
			t.Fatalf("LoadGeneration(ext): %v", lerr)
		}

		// 3. Deleting staged local SourceIndexRef before CAS must also fail closed and quarantine.
		dirStaged := filepath.Join(t.TempDir(), "staged-local-idx-deleted")
		stStaged, err := localstore.Open(dirStaged, localstore.WithClock(func() time.Time { return now }))
		if err != nil {
			t.Fatalf("Open(dirStaged): %v", err)
		}
		defer stStaged.Close()
		facetsStaged, _ := seedFacetObjects(t, ctx, stStaged, "staged-idx")
		idxBytesStaged := []byte(`{"sourceIndex":"staged-before-cas"}`)
		idxDigStaged := self.DigestBytes(idxBytesStaged)
		if err := stStaged.Put(ctx, idxDigStaged, idxBytesStaged); err != nil {
			t.Fatalf("Put(staged idx): %v", err)
		}
		gStaged := buildTestGeneration(t, cut, facetsStaged, 1, "", "op-staged-idx")
		gStaged.SourceIndexRef = self.Ref{ID: "srcidx-staged", Revision: "r1", Digest: idxDigStaged}
		if err := stStaged.SaveGeneration(ctx, gStaged); err != nil {
			t.Fatalf("SaveGeneration(staged): %v", err)
		}
		if err := os.Remove(filepath.Join(dirStaged, "objects", idxDigStaged.Hex()[:2], idxDigStaged.Hex())); err != nil {
			t.Fatalf("Remove staged local SourceIndex object: %v", err)
		}
		if _, casErr := stStaged.CompareAndSwapHead(ctx, nil, headFromGen(gStaged, 1)); !errors.As(casErr, &se) || se.Code != self.DiagCorrupt {
			t.Fatalf("expected DiagCorrupt on CAS with deleted local SourceIndexRef, got %v", casErr)
		}
		if !stStaged.IsQuarantined() {
			t.Fatalf("expected quarantine after deleted staged local SourceIndexRef")
		}
	})

	t.Run("tampered_manifest_meta_missing_or_changed_flag_fails_replay_and_cold_reopen", func(t *testing.T) {
		ctx := context.Background()
		type metaTamperCase struct {
			name         string
			metaBody     string
			recomputeSum bool
			coldReopen   bool
			deleteIndex  bool
		}
		cases := []metaTamperCase{
			{
				name:        "replay_schema_only_meta_with_deleted_index",
				metaBody:    "{\"schema\":1}\n",
				deleteIndex: true,
			},
			{
				name:         "replay_schema_only_meta_forged_checksum_with_deleted_index",
				metaBody:     "{\"schema\":1}\n",
				recomputeSum: true,
				deleteIndex:  true,
			},
			{
				name:        "replay_changed_false_meta_with_deleted_index",
				metaBody:    "{\"schema\":1,\"localSourceIndex\":false}\n",
				deleteIndex: true,
			},
			{
				name:         "replay_changed_false_meta_forged_checksum_with_deleted_index",
				metaBody:     "{\"schema\":1,\"localSourceIndex\":false}\n",
				recomputeSum: true,
				deleteIndex:  true,
			},
			{
				name:        "reopen_schema_only_meta_with_deleted_index",
				metaBody:    "{\"schema\":1}\n",
				coldReopen:  true,
				deleteIndex: true,
			},
			{
				name:         "reopen_schema_only_meta_forged_checksum_with_deleted_index",
				metaBody:     "{\"schema\":1}\n",
				recomputeSum: true,
				coldReopen:   true,
				deleteIndex:  true,
			},
			{
				name:        "reopen_changed_false_meta_unbound_with_deleted_index",
				metaBody:    "{\"schema\":1,\"localSourceIndex\":false}\n",
				coldReopen:  true,
				deleteIndex: true,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				dir := filepath.Join(t.TempDir(), tc.name)
				st, err := localstore.Open(dir, localstore.WithClock(func() time.Time { return now }))
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				closed := false
				defer func() {
					if !closed {
						_ = st.Close()
					}
				}()

				facets, _ := seedFacetObjects(t, ctx, st, tc.name)
				idxBytes := []byte(`{"sourceIndex":"must-remain-local"}`)
				idxDig := self.DigestBytes(idxBytes)
				if err := st.Put(ctx, idxDig, idxBytes); err != nil {
					t.Fatalf("Put(idx): %v", err)
				}
				cut := testCut(now, "disc-"+tc.name, "rev-0", "cfg-meta")
				g1 := buildTestGeneration(t, cut, facets, 1, "", "op-"+tc.name)
				g1.SourceIndexRef = self.Ref{ID: "srcidx-local", Revision: "r1", Digest: idxDig}
				if err := st.SaveGeneration(ctx, g1); err != nil {
					t.Fatalf("SaveGeneration: %v", err)
				}
				if tc.coldReopen {
					if _, err := st.CompareAndSwapHead(ctx, nil, headFromGen(g1, 1)); err != nil {
						t.Fatalf("CAS: %v", err)
					}
					if err := st.Close(); err != nil {
						t.Fatalf("Close: %v", err)
					}
					closed = true
				}

				matches, gerr := filepath.Glob(filepath.Join(dir, "manifests", "*", "*.json"))
				if gerr != nil || len(matches) != 1 {
					t.Fatalf("expected 1 manifest file, got %v err=%v", matches, gerr)
				}
				mPath := matches[0]
				metaPath := strings.TrimSuffix(mPath, ".json") + ".meta"
				sumPath := strings.TrimSuffix(mPath, ".json") + ".sha256"
				if err := os.WriteFile(metaPath, []byte(tc.metaBody), 0o600); err != nil {
					t.Fatalf("WriteFile(.meta): %v", err)
				}
				if tc.recomputeSum {
					rawGen, rerr := os.ReadFile(mPath)
					if rerr != nil {
						t.Fatalf("ReadFile(manifest.json): %v", rerr)
					}
					gSum := sha256.Sum256(rawGen)
					mSum := sha256.Sum256([]byte(tc.metaBody))
					sumBody := hex.EncodeToString(gSum[:]) + "  manifest.json\n" + hex.EncodeToString(mSum[:]) + "  manifest.meta\n"
					if err := os.WriteFile(sumPath, []byte(sumBody), 0o600); err != nil {
						t.Fatalf("WriteFile(.sha256): %v", err)
					}
				}
				if tc.deleteIndex {
					if err := os.Remove(filepath.Join(dir, "objects", idxDig.Hex()[:2], idxDig.Hex())); err != nil {
						t.Fatalf("Remove local index: %v", err)
					}
				}

				var se *self.SuiError
				if !tc.coldReopen {
					rerr := st.SaveGeneration(ctx, g1)
					if rerr == nil || !errors.As(rerr, &se) || se.Code != self.DiagCorrupt || !errors.Is(rerr, localstore.ErrQuarantined) {
						t.Fatalf("expected DiagCorrupt/ErrQuarantined on tampered SaveGeneration replay, got %v", rerr)
					}
					if !st.IsQuarantined() || !st.IsPartitionQuarantined(g1.Subject, g1.Partition) {
						t.Fatalf("expected partition quarantined after tampered replay, got %+v", st.QuarantineState())
					}
					if _, lerr := st.LoadGeneration(ctx, g1.Subject, g1.Partition, g1.GenerationID); !errors.As(lerr, &se) || se.Code != self.DiagCorrupt {
						t.Fatalf("expected DiagCorrupt on LoadGeneration after tampered replay, got %v", lerr)
					}
					return
				}

				stReopen, err := localstore.Open(dir, localstore.WithClock(func() time.Time { return now }))
				if err != nil {
					t.Fatalf("reopen: %v", err)
				}
				defer stReopen.Close()
				if !stReopen.IsQuarantined() || !stReopen.IsPartitionQuarantined(g1.Subject, g1.Partition) {
					t.Fatalf("expected partition quarantined on reopen with tampered .meta, got %+v", stReopen.QuarantineState())
				}
				if _, verr := stReopen.VerifyPartition(ctx, g1.Subject, g1.Partition); !errors.As(verr, &se) || se.Code != self.DiagCorrupt {
					t.Fatalf("expected DiagCorrupt on VerifyPartition after reopen, got %v", verr)
				}
				if _, lerr := stReopen.LoadGeneration(ctx, g1.Subject, g1.Partition, g1.GenerationID); !errors.As(lerr, &se) || se.Code != self.DiagCorrupt {
					t.Fatalf("expected DiagCorrupt on LoadGeneration after reopen, got %v", lerr)
				}
			})
		}
	})
}

func testCutForSubjectPartition(now time.Time, sub self.Subject, partition, discRev, revWm, cfgID string) self.Cut {
	return self.Cut{
		Subject:                sub,
		Partition:              partition,
		ApprovedManifestDigest: self.DigestBytes([]byte("manifest-" + sub.Key() + "-" + partition)),
		MemoryPin:              "pin-" + sub.ID,
		PolicyRevision:         "policy-1",
		DisclosureRevision:     discRev,
		ConfigRef:              self.ConfigRef{ID: cfgID, Revision: "r1", Digest: self.DigestBytes([]byte(cfgID))},
		AsOf:                   now.UTC(),
		SourcePins: []self.SourcePin{{
			SourceID: "builds", Placement: "main", Lineage: "lin-" + sub.ID,
			Role: "primary", Schema: "build/v1", Boundary: "seq:18",
			Revision: "r18", Digest: self.DigestBytes([]byte("builds-" + sub.ID)),
			Required: true, Coverage: self.CoverageComplete,
		}},
		RevocationWatermark: revWm,
	}
}

func partitionDigestHexForTest(sub self.Subject, partition string) string {
	sum := sha256.Sum256([]byte(sub.Key() + "\x00" + partition))
	return hex.EncodeToString(sum[:])
}

func TestCrossSubjectSamePartitionIsolationBeforeAndAfterReopen(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	subA := self.Subject{Tenant: "demo", ID: "subject-alpha"}
	subB := self.Subject{Tenant: "demo", ID: "subject-beta"}
	subC := self.Subject{Tenant: "demo", ID: "subject-charlie"}
	const sharedPart = "shared-partition"

	assertNoSecretLeak := func(t *testing.T, contextLabel string, got string, forbidden ...string) {
		t.Helper()
		for _, f := range forbidden {
			if f != "" && strings.Contains(got, f) {
				t.Fatalf("%s leaked forbidden foreign detail %q in %q", contextLabel, f, got)
			}
		}
	}

	t.Run("missing_cached_manifest_subject_a_isolates_identical_partition_subject_b_before_and_after_reopen", func(t *testing.T) {
		ctx := context.Background()
		dir := filepath.Join(t.TempDir(), "missing-manifest-isolation")
		st, err := localstore.Open(dir, localstore.WithClock(func() time.Time { return now }))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		closed := false
		defer func() {
			if !closed {
				_ = st.Close()
			}
		}()

		facetsA, _ := seedFacetObjects(t, ctx, st, "iso-a")
		cutA := testCutForSubjectPartition(now, subA, sharedPart, "disc-a", "rev-0", "cfg-a")
		gA1 := buildTestGeneration(t, cutA, facetsA, 1, "", "op-a-1")
		if err := st.SaveGeneration(ctx, gA1); err != nil {
			t.Fatalf("SaveGeneration(gA1): %v", err)
		}

		// Delete A's manifest JSON on disk and replay SaveGeneration(gA1) -> quarantines (subA, sharedPart).
		pkA := partitionDigestHexForTest(subA, sharedPart)
		pkB := partitionDigestHexForTest(subB, sharedPart)
		aManifests, gerr := filepath.Glob(filepath.Join(dir, "manifests", pkA, "*.json"))
		if gerr != nil || len(aManifests) != 1 {
			t.Fatalf("expected 1 manifest for subA under %s, got %v err=%v", pkA, aManifests, gerr)
		}
		if err := os.Remove(aManifests[0]); err != nil {
			t.Fatalf("Remove subA manifest: %v", err)
		}

		errA := st.SaveGeneration(ctx, gA1)
		if !errors.Is(errA, localstore.ErrQuarantined) {
			t.Fatalf("expected ErrQuarantined on missing subA manifest replay, got %v", errA)
		}
		if !st.IsPartitionQuarantined(subA, sharedPart) {
			t.Fatal("expected subA shared partition quarantined")
		}

		// Subject B with the IDENTICAL partition name MUST remain completely unaffected before reopen.
		if st.IsPartitionQuarantined(subB, sharedPart) {
			t.Fatal("subA quarantine bled into subB on identical partition name")
		}
		repB, err := st.VerifyPartition(ctx, subB, sharedPart)
		if err != nil || repB.Quarantined || len(repB.QuarantineReasons) != 0 {
			t.Fatalf("VerifyPartition(subB) contaminated by subA: rep=%+v err=%v", repB, err)
		}

		facetsB1, _ := seedFacetObjects(t, ctx, st, "iso-b1")
		cutB := testCutForSubjectPartition(now, subB, sharedPart, "disc-b", "rev-0", "cfg-b")
		gB1 := buildTestGeneration(t, cutB, facetsB1, 1, "", "op-b-1")
		if err := st.SaveGeneration(ctx, gB1); err != nil {
			t.Fatalf("SaveGeneration(subB) blocked while subA quarantined: %v", err)
		}
		hB1 := headFromGen(gB1, 1)
		if _, err := st.CompareAndSwapHead(ctx, nil, hB1); err != nil {
			t.Fatalf("CompareAndSwapHead(subB) blocked while subA quarantined: %v", err)
		}
		gotB1, okB1, err := st.GetHead(ctx, subB, sharedPart)
		if err != nil || !okB1 || gotB1 != hB1 {
			t.Fatalf("GetHead(subB) failed: got=%+v ok=%v err=%v", gotB1, okB1, err)
		}
		loadedB1, err := st.LoadGeneration(ctx, subB, sharedPart, gB1.GenerationID)
		if err != nil || loadedB1.GenerationID != gB1.GenerationID {
			t.Fatalf("LoadGeneration(subB) failed: loaded=%+v err=%v", loadedB1, err)
		}
		if lpB, err := st.LookupPublication(ctx, subB, sharedPart, "op-b-1"); err != nil || lpB.Outcome != localstore.LookupCommitted {
			t.Fatalf("LookupPublication(subB) failed: lp=%+v err=%v", lpB, err)
		}

		// Verify QuarantineEntry persists subject-bound partitionKey (pkA) cleanly.
		qs := st.QuarantineState()
		if len(qs.Entries) == 0 || qs.Entries[0].PartitionKey != pkA || qs.Entries[0].Subject == nil || !qs.Entries[0].Subject.Equal(subA) {
			t.Fatalf("expected subject-bound QuarantineEntry for subA (%s), got %+v", pkA, qs.Entries)
		}

		// Cold reopen from disk: A stays quarantined; B continues reading & publishing with zero A diagnostics.
		if err := st.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		closed = true

		st2, err := localstore.Open(dir, localstore.WithClock(func() time.Time { return now }))
		if err != nil {
			t.Fatalf("cold reopen: %v", err)
		}
		defer st2.Close()

		if !st2.IsPartitionQuarantined(subA, sharedPart) {
			t.Fatal("expected subA quarantine persisted across cold reopen")
		}
		if _, _, err := st2.GetHead(ctx, subA, sharedPart); !errors.Is(err, localstore.ErrQuarantined) {
			t.Fatalf("expected GetHead(subA) still quarantined after reopen, got %v", err)
		}
		if st2.IsPartitionQuarantined(subB, sharedPart) {
			t.Fatalf("after reopen subB must not inherit subA quarantine (pkA=%s, pkB=%s)", pkA, pkB)
		}
		repB2, err := st2.VerifyPartition(ctx, subB, sharedPart)
		if err != nil || repB2.Quarantined || len(repB2.QuarantineReasons) != 0 || !repB2.VerifiedGeneration {
			t.Fatalf("after reopen VerifyPartition(subB) failed or leaked subA reasons: rep=%+v err=%v", repB2, err)
		}
		for _, r := range repB2.QuarantineReasons {
			assertNoSecretLeak(t, "VerifyPartition(subB)", r, subA.ID, gA1.GenerationID, pkA, "manifest missing on disk")
		}
		gotBReopen, okBReopen, err := st2.GetHead(ctx, subB, sharedPart)
		if err != nil || !okBReopen || gotBReopen != hB1 {
			t.Fatalf("after reopen GetHead(subB): got=%+v ok=%v err=%v", gotBReopen, okBReopen, err)
		}

		facetsB2, _ := seedFacetObjects(t, ctx, st2, "iso-b2")
		gB2 := buildTestGeneration(t, cutB, facetsB2, 2, gB1.GenerationID, "op-b-2")
		if err := st2.SaveGeneration(ctx, gB2); err != nil {
			t.Fatalf("SaveGeneration(subB, gB2) after reopen failed: %v", err)
		}
		if _, err := st2.CompareAndSwapHead(ctx, &hB1, headFromGen(gB2, 1)); err != nil {
			t.Fatalf("CompareAndSwapHead(subB, gB2) after reopen failed: %v", err)
		}
	})

	t.Run("missing_object_tampered_head_and_subject_bound_quarantine_dedup", func(t *testing.T) {
		ctx := context.Background()
		dir := filepath.Join(t.TempDir(), "missing-obj-dedup")
		st, err := localstore.Open(dir, localstore.WithClock(func() time.Time { return now }))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer st.Close()

		// 1. Missing object referenced by subA is scoped ONLY to subA; does NOT poison global Put or subB.
		missingBytes := []byte(`{"shared":"not-corrupt-just-staged-later"}`)
		missingDig := self.DigestBytes(missingBytes)
		facetsA, _ := seedFacetObjects(t, ctx, st, "miss-a")
		facetsA[0].ObjectRef.Digest = missingDig
		cutA := testCutForSubjectPartition(now, subA, sharedPart, "disc-ma", "rev-0", "cfg-a")
		gMissA := self.Generation{
			Schema: self.SchemaVersion, Subject: subA, Partition: sharedPart,
			Sequence: 1, GenerationID: "gen-dup-shared",
			LogicalDigest: self.DigestBytes([]byte("log-miss-a")), Cut: cutA, Facets: facetsA,
			Coverage:  []self.SourceCoverage{{SourceID: "builds", Required: true, Status: self.CoverageComplete}},
			Conflicts: []self.Conflict{}, SourceIndexRef: self.Ref{ID: "srcidx", Revision: "r1", Digest: self.DigestBytes([]byte("ext-idx-a"))},
			EvaluatorVersion: self.DefaultEvaluatorVersion, PublicationOperation: "op-miss-a",
		}
		if err := st.SaveGeneration(ctx, gMissA); !errors.Is(err, localstore.ErrQuarantined) {
			t.Fatalf("expected ErrQuarantined for subA referencing unstored object, got %v", err)
		}
		if st.IsDigestQuarantined(missingDig) {
			t.Fatal("scoped missing-object hold for subA must not poison global IsDigestQuarantined")
		}
		if st.IsPartitionQuarantined(subB, sharedPart) {
			t.Fatal("subA missing-object quarantine bled into subB")
		}
		if err := st.Put(ctx, missingDig, missingBytes); err != nil {
			t.Fatalf("subB Put(missingDig) blocked by subA missing-object hold: %v", err)
		}

		// 2. Subject-bound dedup: triggering VerifyPartition / missing manifest quarantine on SAME Partition & GenerationID for A & B keeps BOTH distinct entries.
		cutB := testCutForSubjectPartition(now, subB, sharedPart, "disc-mb", "rev-0", "cfg-b")
		facetsB, _ := seedFacetObjects(t, ctx, st, "miss-b")
		otherMissingDig := self.DigestBytes([]byte(`{"missing":"for-b"}`))
		facetsB[0].ObjectRef.Digest = otherMissingDig
		gMissB := self.Generation{
			Schema: self.SchemaVersion, Subject: subB, Partition: sharedPart,
			Sequence: 1, GenerationID: "gen-dup-shared",
			LogicalDigest: self.DigestBytes([]byte("log-miss-b")), Cut: cutB, Facets: facetsB,
			Coverage:  []self.SourceCoverage{{SourceID: "builds", Required: true, Status: self.CoverageComplete}},
			Conflicts: []self.Conflict{}, SourceIndexRef: self.Ref{ID: "srcidx", Revision: "r1", Digest: self.DigestBytes([]byte("ext-idx-b"))},
			EvaluatorVersion: self.DefaultEvaluatorVersion, PublicationOperation: "op-miss-b",
		}
		if err := st.SaveGeneration(ctx, gMissB); !errors.Is(err, localstore.ErrQuarantined) {
			t.Fatalf("expected ErrQuarantined for subB missing object, got %v", err)
		}
		qs := st.QuarantineState()
		pkA := partitionDigestHexForTest(subA, sharedPart)
		pkB := partitionDigestHexForTest(subB, sharedPart)
		var sawA, sawB int
		for _, e := range qs.Entries {
			if e.GenerationID == "gen-dup-shared" {
				if e.PartitionKey == pkA && e.Subject != nil && e.Subject.Equal(subA) {
					sawA++
				}
				if e.PartitionKey == pkB && e.Subject != nil && e.Subject.Equal(subB) {
					sawB++
				}
			}
		}
		if sawA != 1 || sawB != 1 {
			t.Fatalf("quarantine deduplication collided across subjects! sawA=%d sawB=%d entries=%+v", sawA, sawB, qs.Entries)
		}
		// Re-triggering subA's missing-object SaveGeneration still deduplicates within subA.
		if err := st.SaveGeneration(ctx, gMissA); !errors.Is(err, localstore.ErrQuarantined) {
			t.Fatalf("expected quarantined subA save fail, got %v", err)
		}
		qsAfter := st.QuarantineState()
		var sawAAfter int
		for _, e := range qsAfter.Entries {
			if e.GenerationID == "gen-dup-shared" && e.PartitionKey == pkA {
				sawAAfter++
			}
		}
		if sawAAfter != 1 {
			t.Fatalf("expected same-subject dedup to keep sawA=1, got %d", sawAAfter)
		}

		// 3. Corrupted head for subA claiming tampered subB on disk must only quarantine pkA, never subB.
		facetsC, _ := seedFacetObjects(t, ctx, st, "clean-c")
		cutC := testCutForSubjectPartition(now, subC, sharedPart, "disc-c", "rev-0", "cfg-c")
		gC := buildTestGeneration(t, cutC, facetsC, 1, "", "op-c-tamper-check")
		if err := st.SaveGeneration(ctx, gC); err != nil {
			t.Fatalf("SaveGeneration(subC): %v", err)
		}
		_ = st.Close()
		pkC := partitionDigestHexForTest(subC, sharedPart)
		fakeHeadForA := self.HeadValue{
			Schema: self.SchemaVersion, Subject: subC, Partition: sharedPart,
			GenerationID: "gen-spoof", Sequence: 1, LogicalDigest: self.DigestBytes([]byte("spoof")),
			OwnerEpoch: 1, PublicationOperation: "op-spoof",
		}
		rawSpoof, _ := json.Marshal(fakeHeadForA)
		if err := os.WriteFile(filepath.Join(dir, "heads", pkA+".json"), rawSpoof, 0o600); err != nil {
			t.Fatal(err)
		}
		st2, err := localstore.Open(dir, localstore.WithClock(func() time.Time { return now }))
		if err != nil {
			t.Fatalf("reopen after tampered head: %v", err)
		}
		defer st2.Close()
		if !st2.IsPartitionQuarantined(subA, sharedPart) {
			t.Fatalf("expected pkA quarantined after tampered head JSON")
		}
		if st2.IsPartitionQuarantined(subC, sharedPart) {
			t.Fatalf("tampered pkA head claiming subC must NOT quarantine subC (pkC=%s)", pkC)
		}
		if _, err := st2.CompareAndSwapHead(ctx, nil, headFromGen(gC, 1)); err != nil {
			t.Fatalf("subC CAS blocked by tampered pkA head: %v", err)
		}
	})

	t.Run("global_object_hold_and_unscoped_quarantine_redact_subject_a_reason_from_b_and_c", func(t *testing.T) {
		ctx := context.Background()
		dir := filepath.Join(t.TempDir(), "global-hold-redaction")
		st, err := localstore.Open(dir, localstore.WithClock(func() time.Time { return now }))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}

		// SubA & SubB share a content-addressed object sharedDig; SubC uses distinct objects under same sharedPart.
		sharedBytes := []byte(`{"facet":"identity","tag":"shared-global-cas"}`)
		sharedDig := self.DigestBytes(sharedBytes)
		facetsA, _ := seedFacetObjects(t, ctx, st, "glob-a")
		if err := st.Put(ctx, sharedDig, sharedBytes); err != nil {
			t.Fatal(err)
		}
		facetsA[0].ObjectRef.Digest = sharedDig
		cutA := testCutForSubjectPartition(now, subA, sharedPart, "disc-ga", "rev-0", "cfg-ga")
		gA := buildTestGeneration(t, cutA, facetsA, 1, "", "op-ga-1")
		if err := st.SaveGeneration(ctx, gA); err != nil {
			t.Fatal(err)
		}
		if _, err := st.CompareAndSwapHead(ctx, nil, headFromGen(gA, 1)); err != nil {
			t.Fatal(err)
		}

		facetsB, _ := seedFacetObjects(t, ctx, st, "glob-b")
		facetsB[0].ObjectRef.Digest = sharedDig
		cutB := testCutForSubjectPartition(now, subB, sharedPart, "disc-gb", "rev-0", "cfg-gb")
		gB := buildTestGeneration(t, cutB, facetsB, 1, "", "op-gb-1")
		if err := st.SaveGeneration(ctx, gB); err != nil {
			t.Fatal(err)
		}
		if _, err := st.CompareAndSwapHead(ctx, nil, headFromGen(gB, 1)); err != nil {
			t.Fatal(err)
		}

		facetsC, _ := seedFacetObjects(t, ctx, st, "glob-c")
		cutC := testCutForSubjectPartition(now, subC, sharedPart, "disc-gc", "rev-0", "cfg-gc")
		gC := buildTestGeneration(t, cutC, facetsC, 1, "", "op-gc-1")
		if err := st.SaveGeneration(ctx, gC); err != nil {
			t.Fatal(err)
		}
		if _, err := st.CompareAndSwapHead(ctx, nil, headFromGen(gC, 1)); err != nil {
			t.Fatal(err)
		}
		_ = st.Close()

		// Corrupt sharedDig on disk AND inject a tampered unscoped partition entry with a secret foreign reason.
		objPath := filepath.Join(dir, "objects", sharedDig.Hex()[:2], sharedDig.Hex())
		if err := os.Truncate(objPath, 4); err != nil {
			t.Fatalf("Truncate shared object: %v", err)
		}
		legacyQ := localstore.QuarantineState{
			Schema: self.SchemaVersion,
			Active: true,
			Entries: []localstore.QuarantineEntry{{
				ID:         "q-unscoped-tamper",
				Kind:       localstore.QuarantineCorruptManifest,
				Partition:  sharedPart,
				Reason:     "SECRET_FOREIGN_REASON_ALPHA",
				DetectedAt: now,
			}},
			UpdatedAt: now,
		}
		rawQ, _ := json.Marshal(legacyQ)
		if err := os.WriteFile(filepath.Join(dir, "quarantine.json"), rawQ, 0o600); err != nil {
			t.Fatal(err)
		}

		st2, err := localstore.Open(dir, localstore.WithClock(func() time.Time { return now }))
		if err != nil {
			t.Fatalf("reopen with truncated shared object: %v", err)
		}
		defer st2.Close()

		// Force A's scoped hold first via VerifyPartition(subA) so A's scoped reason/genID is recorded cleanly.
		repA, errA := st2.VerifyPartition(ctx, subA, sharedPart)
		if errA == nil || !repA.Quarantined {
			t.Fatalf("expected subA quarantined on corrupt sharedDig: rep=%+v err=%v", repA, errA)
		}

		// Get(sharedDig) MUST hold globally without exposing subA ID, genA ID, or SECRET_FOREIGN_REASON_ALPHA.
		if _, gerr := st2.Get(ctx, sharedDig); gerr == nil {
			t.Fatal("expected Get(sharedDig) to fail on corrupt object")
		} else {
			assertNoSecretLeak(t, "Get(sharedDig)", gerr.Error(), subA.ID, gA.GenerationID, "SECRET_FOREIGN_REASON_ALPHA")
		}

		// VerifyPartition(subB) fails on the global object hold without leaking subA diagnostics or secret reason.
		repB, errB := st2.VerifyPartition(ctx, subB, sharedPart)
		if errB == nil || !repB.Quarantined {
			t.Fatalf("expected subB VerifyPartition to fail on shared corrupt object: rep=%+v err=%v", repB, errB)
		}
		assertNoSecretLeak(t, "VerifyPartition(subB) err", errB.Error(), subA.ID, gA.GenerationID, "SECRET_FOREIGN_REASON_ALPHA")
		for _, r := range repB.QuarantineReasons {
			assertNoSecretLeak(t, "VerifyPartition(subB) reason", r, subA.ID, gA.GenerationID, "SECRET_FOREIGN_REASON_ALPHA")
		}

		// Unrelated Subject C on the IDENTICAL partition name does not reference sharedDig -> completely unaffected & clean!
		if st2.IsPartitionQuarantined(subC, sharedPart) {
			t.Fatal("shared object hold & unscoped hold must not block unrelated subC")
		}
		repC, errC := st2.VerifyPartition(ctx, subC, sharedPart)
		if errC != nil || repC.Quarantined || len(repC.QuarantineReasons) != 0 || !repC.VerifiedGeneration {
			t.Fatalf("VerifyPartition(subC) contaminated: rep=%+v err=%v", repC, errC)
		}
		if gotC, okC, gerr := st2.GetHead(ctx, subC, sharedPart); gerr != nil || !okC || gotC.GenerationID != gC.GenerationID {
			t.Fatalf("GetHead(subC) failed: got=%+v ok=%v err=%v", gotC, okC, gerr)
		}
	})

	t.Run("sibling_lookups_intents_leases_revocations_tombstones_fences_heads_isolated_before_and_after_reopen", func(t *testing.T) {
		forEachBackend(t, func(t *testing.T, isDisk bool, dir string, openFn func(opts ...localstore.Option) (*localstore.Store, error)) {
			ctx := context.Background()
			policy := localstore.RetentionPolicy{MaxRetentionPeriod: 24 * time.Hour, MaxHistoricalVersions: 2}
			st, err := openFn(localstore.WithClock(func() time.Time { return now }), localstore.WithRetentionPolicy(policy))
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			closed := false
			defer func() {
				if !closed {
					_ = st.Close()
				}
			}()

			// Build independent A & B generations sharing IDENTICAL Partition, GenerationID, OperationID, LeaseID, RevID, TombstoneID.
			facetsA, _ := seedFacetObjects(t, ctx, st, "sib-a")
			facetsB, _ := seedFacetObjects(t, ctx, st, "sib-b")
			cutA := testCutForSubjectPartition(now, subA, sharedPart, "disc-sa", "rev-0", "cfg-sa")
			cutB := testCutForSubjectPartition(now, subB, sharedPart, "disc-sb", "rev-0", "cfg-sb")
			cutADig, _ := self.ComputeCutDigest(cutA)
			cutBDig, _ := self.ComputeCutDigest(cutB)

			gA := buildTestGeneration(t, cutA, facetsA, 1, "", "op-shared")
			gB := buildTestGeneration(t, cutB, facetsB, 1, "", "op-shared")
			gA.GenerationID = "gen-shared"
			gB.GenerationID = "gen-shared"
			if err := st.SaveGeneration(ctx, gA); err != nil {
				t.Fatalf("SaveGeneration(gA): %v", err)
			}
			if err := st.SaveGeneration(ctx, gB); err != nil {
				t.Fatalf("SaveGeneration(gB same genID & partition): %v", err)
			}

			// 1. Intents with identical OperationID ("op-shared") & Partition across A & B.
			inA := intentFromGen(gA, cutADig, 1, now)
			inB := intentFromGen(gB, cutBDig, 1, now)
			if err := st.RecordIntent(ctx, inA); err != nil {
				t.Fatalf("RecordIntent(subA): %v", err)
			}
			if err := st.RecordIntent(ctx, inB); err != nil {
				t.Fatalf("RecordIntent(subB same opID): %v", err)
			}

			// Bare GetIntent/MarkIntentAborted MUST reject ambiguity rather than returning/mutating another subject's intent.
			if _, _, err := st.GetIntent(ctx, "op-shared"); !errors.Is(err, localstore.ErrIntentConflict) {
				t.Fatalf("expected ambiguous GetIntent conflict, got %v", err)
			}
			if err := st.MarkIntentAborted(ctx, "op-shared", "ambiguous"); !errors.Is(err, localstore.ErrIntentConflict) {
				t.Fatalf("expected ambiguous MarkIntentAborted conflict, got %v", err)
			}

			// Fences per subject: advancing A never touches B's CurrentEpoch; B token cannot validate A.
			epA, tokA, err := st.AcquirePublishFence(ctx, subA, "inst-a", time.Minute)
			if err != nil || epA != 1 {
				t.Fatalf("AcquirePublishFence(subA): ep=%d err=%v", epA, err)
			}
			if epB0, err := st.CurrentEpoch(ctx, subB); err != nil || epB0 != 0 {
				t.Fatalf("expected subB epoch=0 unaffected by subA, got %d err=%v", epB0, err)
			}
			epB, tokB, err := st.AcquirePublishFence(ctx, subB, "inst-b", time.Minute)
			if err != nil || epB != 1 || tokB == tokA {
				t.Fatalf("AcquirePublishFence(subB): ep=%d tok=%s err=%v", epB, tokB, err)
			}
			if err := st.ValidatePublishFence(ctx, subA, epB, tokB); !errors.Is(err, self.ErrStaleOwner) {
				t.Fatalf("expected ErrStaleOwner validating subB token on subA, got %v", err)
			}

			// Commit ONLY A's head -> A LookupCommitted, while B stays LookupAbsent (A did NOT overwrite B's intent!).
			hA := headFromGen(gA, epA)
			if _, err := st.CompareAndSwapHead(ctx, nil, hA); err != nil {
				t.Fatalf("CAS(subA): %v", err)
			}
			if lpA, err := st.LookupPublication(ctx, subA, sharedPart, "op-shared"); err != nil || lpA.Outcome != localstore.LookupCommitted {
				t.Fatalf("LookupPublication(subA): %+v err=%v", lpA, err)
			}
			if lpB, err := st.LookupPublication(ctx, subB, sharedPart, "op-shared"); err != nil || lpB.Outcome != localstore.LookupAbsent {
				t.Fatalf("subA CAS leaked into subB LookupPublication: %+v err=%v", lpB, err)
			}
			hB := headFromGen(gB, epB)
			if _, err := st.CompareAndSwapHead(ctx, nil, hB); err != nil {
				t.Fatalf("CAS(subB): %v", err)
			}

			// 2. Leases with identical LeaseID ("lease-shared") across A & B.
			pinBytesA := []byte(`{"pin":"sub-a-only"}`)
			pinBytesB := []byte(`{"pin":"sub-b-only"}`)
			pinDigA := self.DigestBytes(pinBytesA)
			pinDigB := self.DigestBytes(pinBytesB)
			if err := st.Put(ctx, pinDigA, pinBytesA); err != nil {
				t.Fatal(err)
			}
			if err := st.Put(ctx, pinDigB, pinBytesB); err != nil {
				t.Fatal(err)
			}
			if _, err := st.AcquireReaderLease(ctx, localstore.ReaderLease{
				Schema: self.SchemaVersion, LeaseID: "lease-shared",
				Subject: subA, Partition: sharedPart, GenerationID: "gen-shared",
				PinnedDigests: []self.Digest{pinDigA}, AcquiredAt: now, ExpiresAt: now.Add(time.Hour),
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := st.AcquireReaderLease(ctx, localstore.ReaderLease{
				Schema: self.SchemaVersion, LeaseID: "lease-shared",
				Subject: subB, Partition: sharedPart, GenerationID: "gen-shared",
				PinnedDigests: []self.Digest{pinDigB}, AcquiredAt: now, ExpiresAt: now.Add(time.Hour),
			}); err != nil {
				t.Fatal(err)
			}
			if leases, err := st.ListReaderLeases(ctx); err != nil || len(leases) != 2 {
				t.Fatalf("expected 2 distinct leases with same LeaseID across A & B, got %d (%+v) err=%v", len(leases), leases, err)
			}
			if err := st.ReleaseReaderLease(ctx, "lease-shared"); !errors.Is(err, self.ErrConflict) {
				t.Fatalf("expected ErrConflict releasing ambiguous bare leaseID, got %v", err)
			}

			// 3. Revocations & Tombstones with identical explicit IDs across A & B.
			if _, err := st.RecordRevocation(ctx, localstore.RevocationRecord{
				ID: "rev-shared", Subject: subA, Partition: sharedPart, SourceID: "src-only-a", Reason: "revoke a",
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := st.RecordRevocation(ctx, localstore.RevocationRecord{
				ID: "rev-shared", Subject: subB, Partition: sharedPart, SourceID: "src-only-b", Reason: "revoke b",
			}); err != nil {
				t.Fatal(err)
			}
			if revB, err := st.IsRevoked(ctx, subB, sharedPart, "src-only-a", "", ""); err != nil || revB {
				t.Fatalf("subA revocation leaked to subB: %v err=%v", revB, err)
			}
			if err := st.AddTombstone(ctx, localstore.Tombstone{
				ID: "tmb-shared", Kind: localstore.TombstoneGeneration, Subject: subA, Partition: sharedPart,
				GenerationID: "gen-tomb-a", Reason: "tomb a", CreatedAt: now,
			}); err != nil {
				t.Fatal(err)
			}
			if err := st.AddTombstone(ctx, localstore.Tombstone{
				ID: "tmb-shared", Kind: localstore.TombstoneGeneration, Subject: subB, Partition: sharedPart,
				GenerationID: "gen-tomb-b", Reason: "tomb b", CreatedAt: now,
			}); err != nil {
				t.Fatal(err)
			}
			if tombB, err := st.IsTombstoned(ctx, subB, sharedPart, "gen-tomb-a", ""); err != nil || tombB {
				t.Fatalf("subA generation tombstone leaked to subB: %v err=%v", tombB, err)
			}

			// Cold reopen verifies persistence of all isolated records across A & B.
			if isDisk {
				_ = st.Close()
				closed = true
				st, err = openFn(localstore.WithClock(func() time.Time { return now }), localstore.WithRetentionPolicy(policy))
				if err != nil {
					t.Fatalf("reopen sibling isolation: %v", err)
				}
				defer st.Close()
			}

			listA, err := st.ListGenerations(ctx, subA, sharedPart)
			if err != nil || len(listA) != 1 || listA[0].LogicalDigest != gA.LogicalDigest {
				t.Fatalf("ListGenerations(subA): %+v err=%v", listA, err)
			}
			listB, err := st.ListGenerations(ctx, subB, sharedPart)
			if err != nil || len(listB) != 1 || listB[0].LogicalDigest != gB.LogicalDigest {
				t.Fatalf("ListGenerations(subB): %+v err=%v", listB, err)
			}
			if tombs, err := st.Tombstones(ctx); err != nil || len(tombs) != 2 {
				t.Fatalf("expected 2 distinct tombstones after reopen, got %d err=%v", len(tombs), err)
			}
			revsA, _, err := st.Revocations(ctx, subA, sharedPart)
			if err != nil || len(revsA) != 1 || revsA[0].SourceID != "src-only-a" {
				t.Fatalf("Revocations(subA): %+v err=%v", revsA, err)
			}
			revsB, _, err := st.Revocations(ctx, subB, sharedPart)
			if err != nil || len(revsB) != 1 || revsB[0].SourceID != "src-only-b" {
				t.Fatalf("Revocations(subB): %+v err=%v", revsB, err)
			}
			if _, err := st.CollectGarbage(ctx, policy); err != nil {
				t.Fatalf("CollectGarbage: %v", err)
			}
			if hasA, _ := st.Has(ctx, pinDigA); !hasA {
				t.Fatal("subA pinned lease object lost during GC")
			}
			if hasB, _ := st.Has(ctx, pinDigB); !hasB {
				t.Fatal("subB pinned lease object lost during GC")
			}
		})
	})

	t.Run("object_tombstone_protection_and_subject_isolation_before_and_after_reopen", func(t *testing.T) {
		forEachBackend(t, func(t *testing.T, isDisk bool, dir string, openFn func(opts ...localstore.Option) (*localstore.Store, error)) {
			ctx := context.Background()
			policy := localstore.RetentionPolicy{MaxRetentionPeriod: 24 * time.Hour, MaxHistoricalVersions: 2}
			st, err := openFn(localstore.WithClock(func() time.Time { return now }), localstore.WithRetentionPolicy(policy))
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			closed := false
			defer func() {
				if !closed {
					_ = st.Close()
				}
			}()

			// 1. Subject B publishes active head referencing sharedDig (and C also shares it).
			facetsB, blobsB := seedFacetObjects(t, ctx, st, "obj-shared-bc")
			sharedKind := self.AllFacetKinds()[0]
			sharedDig := facetsB[0].ObjectRef.Digest
			sharedBytes := blobsB[sharedKind]

			cutB := testCutForSubjectPartition(now, subB, sharedPart, "disc-ob", "rev-0", "cfg-ob")
			cutC := testCutForSubjectPartition(now, subC, sharedPart, "disc-oc", "rev-0", "cfg-oc")
			gB := buildTestGeneration(t, cutB, facetsB, 1, "", "op-ob-1")
			gC := buildTestGeneration(t, cutC, facetsB, 1, "", "op-oc-1")
			if err := st.SaveGeneration(ctx, gB); err != nil {
				t.Fatalf("SaveGeneration(gB): %v", err)
			}
			if err := st.SaveGeneration(ctx, gC); err != nil {
				t.Fatalf("SaveGeneration(gC): %v", err)
			}
			epB, _, err := st.AcquirePublishFence(ctx, subB, "inst-ob", time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			epC, _, err := st.AcquirePublishFence(ctx, subC, "inst-oc", time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			hB := headFromGen(gB, epB)
			if _, err := st.CompareAndSwapHead(ctx, nil, hB); err != nil {
				t.Fatalf("CAS(gB): %v", err)
			}
			hC := headFromGen(gC, epC)
			if _, err := st.CompareAndSwapHead(ctx, nil, hC); err != nil {
				t.Fatalf("CAS(gC): %v", err)
			}

			// Protect distinct digests via B's active lease, pending intent, and saved un-CAS'd generation.
			leasedBytes := []byte(`{"leased":"sub-b-pin"}`)
			leasedDig := self.DigestBytes(leasedBytes)
			if err := st.Put(ctx, leasedDig, leasedBytes); err != nil {
				t.Fatal(err)
			}
			if _, err := st.AcquireReaderLease(ctx, localstore.ReaderLease{
				Schema: self.SchemaVersion, LeaseID: "lease-ob",
				Subject: subB, Partition: sharedPart, GenerationID: gB.GenerationID,
				PinnedDigests: []self.Digest{leasedDig}, AcquiredAt: now, ExpiresAt: now.Add(time.Hour),
			}); err != nil {
				t.Fatal(err)
			}

			facetsPend, _ := seedFacetObjects(t, ctx, st, "obj-pend-b")
			pendingDig := facetsPend[0].ObjectRef.Digest
			gBPend := buildTestGeneration(t, cutB, facetsPend, 2, gB.GenerationID, "op-ob-pend")
			if err := st.SaveGeneration(ctx, gBPend); err != nil {
				t.Fatal(err)
			}
			cutBDig, _ := self.ComputeCutDigest(cutB)
			if err := st.RecordIntent(ctx, intentFromGen(gBPend, cutBDig, epB, now)); err != nil {
				t.Fatal(err)
			}

			facetsSaved, _ := seedFacetObjects(t, ctx, st, "obj-saved-b")
			savedDig := facetsSaved[0].ObjectRef.Digest
			gBSaved := buildTestGeneration(t, cutB, facetsSaved, 3, gB.GenerationID, "op-ob-saved")
			if err := st.SaveGeneration(ctx, gBSaved); err != nil {
				t.Fatal(err)
			}

			// Subject A MUST fail closed with ErrProtectedByActive when attempting AddTombstone or DeleteOptionalData
			// against B/C's active, leased, pending, or saved digests.
			for _, tc := range []struct {
				name string
				dig  self.Digest
			}{
				{name: "active_shared_head", dig: sharedDig},
				{name: "active_lease", dig: leasedDig},
				{name: "pending_intent", dig: pendingDig},
				{name: "saved_generation", dig: savedDig},
			} {
				err := st.AddTombstone(ctx, localstore.Tombstone{
					Schema: self.SchemaVersion, ID: "tmb-block-" + tc.name,
					Kind: localstore.TombstoneObject, Subject: subA, Partition: sharedPart,
					TargetDigest: tc.dig, Reason: "sub-a hostile tombstone " + tc.name, CreatedAt: now,
				})
				if !errors.Is(err, localstore.ErrProtectedByActive) {
					t.Fatalf("AddTombstone(%s): expected ErrProtectedByActive, got %v", tc.name, err)
				}
			}
			if err := st.DeleteOptionalData(ctx, subA, sharedPart, "opt-hostile", []self.Digest{sharedDig}, 1, "hostile delete"); !errors.Is(err, localstore.ErrProtectedByActive) {
				t.Fatalf("DeleteOptionalData(active_shared_head): expected ErrProtectedByActive, got %v", err)
			}

			// 2. Unprotected digest tombstoned by Subject A BEFORE B uses it MUST remain scoped to A only
			// (never global object reclamation: Put/Get and Subject B's publish/read MUST succeed).
			laterBytes := []byte(`{"facet":"shared-valid-content-after-sub-a-tomb"}`)
			laterDig := self.DigestBytes(laterBytes)
			if err := st.Put(ctx, laterDig, laterBytes); err != nil {
				t.Fatal(err)
			}
			if err := st.AddTombstone(ctx, localstore.Tombstone{
				Schema: self.SchemaVersion, ID: "tmb-obj-sub-a-only",
				Kind: localstore.TombstoneObject, Subject: subA, Partition: sharedPart,
				TargetDigest: laterDig, Reason: "sub-a only object tombstone", CreatedAt: now,
			}); err != nil {
				t.Fatalf("AddTombstone(unprotected for subA): %v", err)
			}

			checkState := func(cur *localstore.Store, stage string) {
				t.Helper()
				if cur.IsQuarantined() || cur.IsDigestQuarantined(sharedDig) || cur.IsDigestQuarantined(laterDig) {
					t.Fatalf("%s: unexpected quarantine state=%+v", stage, cur.QuarantineState())
				}
				// Shared active digest checks across A/B/C.
				if tombB, err := cur.IsTombstoned(ctx, subB, sharedPart, "", sharedDig); err != nil || tombB {
					t.Fatalf("%s: expected IsTombstoned(B, sharedDig)=false, got tomb=%v err=%v", stage, tombB, err)
				}
				if tombC, err := cur.IsTombstoned(ctx, subC, sharedPart, "", sharedDig); err != nil || tombC {
					t.Fatalf("%s: expected IsTombstoned(C, sharedDig)=false, got tomb=%v err=%v", stage, tombC, err)
				}
				if tombA, err := cur.IsTombstoned(ctx, subA, sharedPart, "", sharedDig); err != nil || tombA {
					t.Fatalf("%s: expected rejected A tombstone absent for sharedDig, got tomb=%v err=%v", stage, tombA, err)
				}
				if err := cur.Put(ctx, sharedDig, sharedBytes); err != nil {
					t.Fatalf("%s: Put(sharedDig, validBytes) failed: %v", stage, err)
				}
				if got, err := cur.Get(ctx, sharedDig); err != nil || !slices.Equal(got, sharedBytes) {
					t.Fatalf("%s: Get(sharedDig) mismatch: err=%v len=%d", stage, err, len(got))
				}
				if _, err := cur.LoadGeneration(ctx, subB, sharedPart, gB.GenerationID); err != nil {
					t.Fatalf("%s: LoadGeneration(B, gB): %v", stage, err)
				}
				if repB, err := cur.VerifyPartition(ctx, subB, sharedPart); err != nil || repB.Quarantined {
					t.Fatalf("%s: VerifyPartition(B): rep=%+v err=%v", stage, repB, err)
				}
				if repC, err := cur.VerifyPartition(ctx, subC, sharedPart); err != nil || repC.Quarantined {
					t.Fatalf("%s: VerifyPartition(C): rep=%+v err=%v", stage, repC, err)
				}

				// Scoped pre-B object tombstone checks: A=true, B=false, A-other-part=false; Put/Get valid!
				if tombA, err := cur.IsTombstoned(ctx, subA, sharedPart, "", laterDig); err != nil || !tombA {
					t.Fatalf("%s: expected IsTombstoned(A, sharedPart, laterDig)=true, got tomb=%v err=%v", stage, tombA, err)
				}
				if tombB, err := cur.IsTombstoned(ctx, subB, sharedPart, "", laterDig); err != nil || tombB {
					t.Fatalf("%s: expected IsTombstoned(B, sharedPart, laterDig)=false, got tomb=%v err=%v", stage, tombB, err)
				}
				if tombOther, err := cur.IsTombstoned(ctx, subA, "other-part", "", laterDig); err != nil || tombOther {
					t.Fatalf("%s: expected IsTombstoned(A, other-part, laterDig)=false, got tomb=%v err=%v", stage, tombOther, err)
				}
				if err := cur.Put(ctx, laterDig, laterBytes); err != nil {
					t.Fatalf("%s: Put(laterDig, laterBytes) failed due to subject-A tombstone: %v", stage, err)
				}
				if got, err := cur.Get(ctx, laterDig); err != nil || !slices.Equal(got, laterBytes) {
					t.Fatalf("%s: Get(laterDig) failed due to subject-A tombstone: err=%v", stage, err)
				}
			}

			checkState(st, "before_reopen_pre_B_laterDig")

			// Subject A cannot publish using laterDig; Subject B CAN publish, read, and verify using laterDig!
			facetsA := facetsB
			facetsA[0].LogicalDigest = laterDig
			facetsA[0].ObjectRef.Digest = laterDig
			cutA := testCutForSubjectPartition(now, subA, sharedPart, "disc-oa", "rev-0", "cfg-oa")
			gATomb := buildTestGeneration(t, cutA, facetsA, 1, "", "op-oa-tomb")
			if err := st.SaveGeneration(ctx, gATomb); !errors.Is(err, localstore.ErrTombstoned) {
				t.Fatalf("expected ErrTombstoned saving A gen with A-tombstoned laterDig, got %v", err)
			}

			facetsBNext := facetsB
			facetsBNext[0].LogicalDigest = laterDig
			facetsBNext[0].ObjectRef.Digest = laterDig
			gBNext := buildTestGeneration(t, cutB, facetsBNext, 2, gB.GenerationID, "op-ob-2")
			if err := st.SaveGeneration(ctx, gBNext); err != nil {
				t.Fatalf("SaveGeneration(B using A-tombstoned laterDig): %v", err)
			}
			hBNext := headFromGen(gBNext, epB)
			if _, err := st.CompareAndSwapHead(ctx, &hB, hBNext); err != nil {
				t.Fatalf("CAS(B using laterDig): %v", err)
			}

			checkState(st, "before_reopen_post_B_CAS")

			if isDisk {
				_ = st.Close()
				closed = true
				st, err = openFn(localstore.WithClock(func() time.Time { return now }), localstore.WithRetentionPolicy(policy))
				if err != nil {
					t.Fatalf("cold reopen object tombstone isolation: %v", err)
				}
				closed = false
			}

			checkState(st, "after_reopen")
			if _, err := st.LoadGeneration(ctx, subB, sharedPart, gBNext.GenerationID); err != nil {
				t.Fatalf("after_reopen LoadGeneration(B, gBNext): %v", err)
			}
			if err := st.SaveGeneration(ctx, gATomb); !errors.Is(err, localstore.ErrTombstoned) {
				t.Fatalf("after_reopen expected ErrTombstoned saving A gen with A-tombstoned laterDig, got %v", err)
			}
			if _, err := st.CollectGarbage(ctx, policy); err != nil {
				t.Fatalf("after_reopen CollectGarbage: %v", err)
			}
			if has, err := st.Has(ctx, sharedDig); err != nil || !has {
				t.Fatalf("after_reopen sharedDig lost after GC: has=%v err=%v", has, err)
			}
			if has, err := st.Has(ctx, laterDig); err != nil || !has {
				t.Fatalf("after_reopen laterDig held by B lost after GC: has=%v err=%v", has, err)
			}
		})
	})

	t.Run("explicit_tombstone_id_collision_replay_and_same_subject_foreign_partition_protection", func(t *testing.T) {
		forEachBackend(t, func(t *testing.T, isDisk bool, dir string, openFn func(opts ...localstore.Option) (*localstore.Store, error)) {
			ctx := context.Background()
			policy := localstore.RetentionPolicy{MaxRetentionPeriod: 24 * time.Hour, MaxHistoricalVersions: 3}
			st, err := openFn(localstore.WithClock(func() time.Time { return now }), localstore.WithRetentionPolicy(policy))
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			closed := false
			defer func() {
				if !closed {
					_ = st.Close()
				}
			}()

			// Case A: Explicit Tombstone ID collision between pre-B TombstoneObject(X) and DeleteOptionalData(Y).
			facetsX, blobsX := seedFacetObjects(t, ctx, st, "replay-x")
			digX := facetsX[0].ObjectRef.Digest
			bytesX := blobsX[self.AllFacetKinds()[0]]

			bytesY := []byte(`{"optional":"distinct-digest-Y-must-stay-untouched"}`)
			digY := self.DigestBytes(bytesY)
			if err := st.Put(ctx, digY, bytesY); err != nil {
				t.Fatal(err)
			}

			// Compute exact deterministic tmb-obj ID that DeleteOptionalData(subA, sharedPart, Y) will generate.
			osum := sha256.Sum256([]byte("tmb-obj/v1\x00" + subA.Key() + "\x00" + sharedPart + "\x00" + string(digY)))
			collidingObjID := "tmb-" + hex.EncodeToString(osum[:10])

			// Subject A adds scoped TombstoneObject for unprotected X using collidingObjID before B publishes X.
			if err := st.AddTombstone(ctx, localstore.Tombstone{
				Schema: self.SchemaVersion, ID: collidingObjID,
				Kind: localstore.TombstoneObject, Subject: subA, Partition: sharedPart,
				TargetDigest: digX, SourceID: "opt-replay", Reason: "sub-a scoped tombstone on X", CreatedAt: now,
			}); err != nil {
				t.Fatalf("AddTombstone(X with Y deterministic ID): %v", err)
			}

			// Subject B validly publishes active head referencing X (unaffected by A's subject tombstone on X).
			cutB := testCutForSubjectPartition(now, subB, sharedPart, "disc-rx", "rev-0", "cfg-rx")
			gB := buildTestGeneration(t, cutB, facetsX, 1, "", "op-rx-1")
			if err := st.SaveGeneration(ctx, gB); err != nil {
				t.Fatalf("SaveGeneration(B referencing X): %v", err)
			}
			epB, _, err := st.AcquirePublishFence(ctx, subB, "inst-rx", time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			hB := headFromGen(gB, epB)
			if _, err := st.CompareAndSwapHead(ctx, nil, hB); err != nil {
				t.Fatalf("CAS(B referencing X): %v", err)
			}

			// Subject A calls DeleteOptionalData(Y): must fail with ErrConflict BEFORE persisting or deleting Y,
			// and MUST NOT promote X's existing tombstone to ReclaimedObject=true.
			if err := st.DeleteOptionalData(ctx, subA, sharedPart, "opt-replay", []self.Digest{digY}, 1, "reclaim Y"); !errors.Is(err, self.ErrConflict) {
				t.Fatalf("expected ErrConflict on DeleteOptionalData(Y) colliding with X tombstone ID, got %v", err)
			}

			// Case B: Same subject (subB) on a foreign partition ("part-beta") holds a non-head retained generation
			// (replaced as head by seq 2, unleased, no pending intent) whose digest MUST be protected from subB
			// reclaiming on sharedPart!
			const foreignPart = "part-beta"
			facetsBeta1, blobsBeta1 := seedFacetObjects(t, ctx, st, "beta-retained-1")
			retainedBetaDig := facetsBeta1[0].ObjectRef.Digest
			retainedBetaBytes := blobsBeta1[self.AllFacetKinds()[0]]
			cutBeta := testCutForSubjectPartition(now, subB, foreignPart, "disc-beta", "rev-0", "cfg-beta")
			gBeta1 := buildTestGeneration(t, cutBeta, facetsBeta1, 1, "", "op-beta-1")
			if err := st.SaveGeneration(ctx, gBeta1); err != nil {
				t.Fatal(err)
			}
			epBeta, _, err := st.AcquirePublishFence(ctx, subB, "inst-beta", time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			hBeta1 := headFromGen(gBeta1, epBeta)
			if _, err := st.CompareAndSwapHead(ctx, nil, hBeta1); err != nil {
				t.Fatal(err)
			}
			facetsBeta2, _ := seedFacetObjects(t, ctx, st, "beta-head-2")
			gBeta2 := buildTestGeneration(t, cutBeta, facetsBeta2, 2, gBeta1.GenerationID, "op-beta-2")
			if err := st.SaveGeneration(ctx, gBeta2); err != nil {
				t.Fatal(err)
			}
			hBeta2 := headFromGen(gBeta2, epBeta)
			if _, err := st.CompareAndSwapHead(ctx, &hBeta1, hBeta2); err != nil {
				t.Fatal(err)
			}

			if err := st.AddTombstone(ctx, localstore.Tombstone{
				Schema: self.SchemaVersion, ID: "tmb-same-subj-foreign-part",
				Kind: localstore.TombstoneObject, Subject: subB, Partition: sharedPart,
				TargetDigest: retainedBetaDig, Reason: "reclaim foreign partition retained digest", CreatedAt: now,
			}); !errors.Is(err, localstore.ErrProtectedByActive) {
				t.Fatalf("AddTombstone(same-subject foreign retained gen): expected ErrProtectedByActive, got %v", err)
			}
			if err := st.DeleteOptionalData(ctx, subB, sharedPart, "opt-alpha", []self.Digest{retainedBetaDig}, 1, "reclaim foreign partition retained digest"); !errors.Is(err, localstore.ErrProtectedByActive) {
				t.Fatalf("DeleteOptionalData(same-subject foreign retained gen): expected ErrProtectedByActive, got %v", err)
			}

			verifyPostChecks := func(cur *localstore.Store, stage string) {
				t.Helper()
				if tombB, err := cur.IsTombstoned(ctx, subB, sharedPart, "", digX); err != nil || tombB {
					t.Fatalf("%s: expected IsTombstoned(B, X)=false, got tomb=%v err=%v", stage, tombB, err)
				}
				if tombAY, err := cur.IsTombstoned(ctx, subA, sharedPart, "", digY); err != nil || tombAY {
					t.Fatalf("%s: expected rejected Y tombstone absent, got tomb=%v err=%v", stage, tombAY, err)
				}
				if gotX, err := cur.Get(ctx, digX); err != nil || !slices.Equal(gotX, bytesX) {
					t.Fatalf("%s: B active X lost/blocked: err=%v", stage, err)
				}
				if err := cur.Put(ctx, digX, bytesX); err != nil {
					t.Fatalf("%s: Put(X) failed: %v", stage, err)
				}
				if _, err := cur.LoadGeneration(ctx, subB, sharedPart, gB.GenerationID); err != nil {
					t.Fatalf("%s: LoadGeneration(B, gB): %v", stage, err)
				}
				if repB, err := cur.VerifyPartition(ctx, subB, sharedPart); err != nil || repB.Quarantined {
					t.Fatalf("%s: VerifyPartition(B, sharedPart): rep=%+v err=%v", stage, repB, err)
				}
				if gotY, err := cur.Get(ctx, digY); err != nil || !slices.Equal(gotY, bytesY) {
					t.Fatalf("%s: untouched Y was deleted/blocked: err=%v", stage, err)
				}
				if err := cur.Put(ctx, digY, bytesY); err != nil {
					t.Fatalf("%s: Put(Y) failed: %v", stage, err)
				}
				tombs, err := cur.Tombstones(ctx)
				if err != nil || len(tombs) != 1 || tombs[0].TargetDigest != digX || tombs[0].ReclaimedObject {
					t.Fatalf("%s: unexpected tombstones after failed collision/foreign reclaim: %+v err=%v", stage, tombs, err)
				}

				if gotBeta, err := cur.Get(ctx, retainedBetaDig); err != nil || !slices.Equal(gotBeta, retainedBetaBytes) {
					t.Fatalf("%s: retainedBetaDig on foreign partition unreadable: err=%v", stage, err)
				}
				if _, err := cur.LoadGeneration(ctx, subB, foreignPart, gBeta1.GenerationID); err != nil {
					t.Fatalf("%s: LoadGeneration(B, foreignPart, gBeta1): %v", stage, err)
				}
			}

			verifyPostChecks(st, "before_reopen")
			if isDisk {
				_ = st.Close()
				closed = true
				st, err = openFn(localstore.WithClock(func() time.Time { return now }), localstore.WithRetentionPolicy(policy))
				if err != nil {
					t.Fatalf("cold reopen explicit collision + foreign partition: %v", err)
				}
				closed = false
			}
			verifyPostChecks(st, "after_reopen")
			// Re-verify DeleteOptionalData still rejects with ErrConflict after cold reopen as well.
			if err := st.DeleteOptionalData(ctx, subA, sharedPart, "opt-replay", []self.Digest{digY}, 1, "reclaim Y after reopen"); !errors.Is(err, self.ErrConflict) {
				t.Fatalf("after_reopen expected ErrConflict on DeleteOptionalData(Y), got %v", err)
			}
			verifyPostChecks(st, "after_reopen_retry")
		})
	})

	t.Run("gc_atomic_plan_persist_before_remove_conflicting_second_candidate_and_tombstone_write_failure", func(t *testing.T) {
		t.Run("conflicting_second_candidate_leaves_both_manifests_intact_before_and_after_reopen", func(t *testing.T) {
			forEachBackend(t, func(t *testing.T, isDisk bool, dir string, openFn func(opts ...localstore.Option) (*localstore.Store, error)) {
				ctx := context.Background()
				// MaxHistoricalVersions=1 keeps ONLY the active head for each partition so two older generations are GC-eligible.
				policy := localstore.RetentionPolicy{MaxRetentionPeriod: 24 * time.Hour, MaxHistoricalVersions: 1, PreserveTombstones: true}
				st, err := openFn(localstore.WithClock(func() time.Time { return now }), localstore.WithRetentionPolicy(policy))
				if err != nil {
					t.Fatalf("open: %v", err)
				}
				closed := false
				defer func() {
					if !closed {
						_ = st.Close()
					}
				}()

				// Seed two partitions (B's partKey sorts before or after A's — check both subjects having eligible old generations).
				facetsOldA, _ := seedFacetObjects(t, ctx, st, "gc-old-a")
				facetsHeadA, _ := seedFacetObjects(t, ctx, st, "gc-head-a")
				facetsOldB, _ := seedFacetObjects(t, ctx, st, "gc-old-b")
				facetsHeadB, _ := seedFacetObjects(t, ctx, st, "gc-head-b")

				cutA := testCutForSubjectPartition(now, subA, sharedPart, "disc-gca", "rev-0", "cfg-gca")
				cutB := testCutForSubjectPartition(now, subB, sharedPart, "disc-gcb", "rev-0", "cfg-gcb")

				gOldA := buildTestGeneration(t, cutA, facetsOldA, 1, "", "op-gca-1")
				gHeadA := buildTestGeneration(t, cutA, facetsHeadA, 2, gOldA.GenerationID, "op-gca-2")
				gOldB := buildTestGeneration(t, cutB, facetsOldB, 1, "", "op-gcb-1")
				gHeadB := buildTestGeneration(t, cutB, facetsHeadB, 2, gOldB.GenerationID, "op-gcb-2")

				for _, g := range []self.Generation{gOldA, gHeadA, gOldB, gHeadB} {
					if err := st.SaveGeneration(ctx, g); err != nil {
						t.Fatalf("SaveGeneration(%s): %v", g.GenerationID, err)
					}
				}
				epA, _, err := st.AcquirePublishFence(ctx, subA, "inst-gca", time.Minute)
				if err != nil {
					t.Fatal(err)
				}
				epB, _, err := st.AcquirePublishFence(ctx, subB, "inst-gcb", time.Minute)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := st.CompareAndSwapHead(ctx, nil, headFromGen(gHeadA, epA)); err != nil {
					t.Fatal(err)
				}
				if _, err := st.CompareAndSwapHead(ctx, nil, headFromGen(gHeadB, epB)); err != nil {
					t.Fatal(err)
				}

				// Plant conflicting tmb-gen ID for the lexically-second candidate so map/sort iteration encounters
				// one clean eligible generation first and the conflicting candidate second!
				keyA := partitionDigestHexForTest(subA, sharedPart) + ":" + gOldA.GenerationID
				keyB := partitionDigestHexForTest(subB, sharedPart) + ":" + gOldB.GenerationID
				conflictGen := gOldA
				cleanGen := gOldB
				if keyB > keyA {
					conflictGen = gOldB
					cleanGen = gOldA
				}
				gsum := sha256.Sum256([]byte("tmb-gen/v1\x00" + conflictGen.Subject.Key() + "\x00" + conflictGen.Partition + "\x00" + conflictGen.GenerationID))
				conflictGenTombID := "tmb-" + hex.EncodeToString(gsum[:10])
				if err := st.AddTombstone(ctx, localstore.Tombstone{
					Schema: self.SchemaVersion, ID: conflictGenTombID,
					Kind: localstore.TombstoneGeneration, Subject: conflictGen.Subject, Partition: conflictGen.Partition,
					GenerationID: "different-gen-id-causes-conflict", Reason: "hostile colliding tmb-gen id", CreatedAt: now,
				}); err != nil {
					t.Fatalf("AddTombstone(colliding gen id): %v", err)
				}

				rep, err := st.CollectGarbage(ctx, policy)
				if !errors.Is(err, self.ErrConflict) {
					t.Fatalf("expected ErrConflict on CollectGarbage with conflicting second candidate, got rep=%+v err=%v", rep, err)
				}
				if len(rep.ReclaimedGenerations) != 0 {
					t.Fatalf("expected zero reclaimed generations on aborted GC, got %v", rep.ReclaimedGenerations)
				}

				assertBothIntact := func(cur *localstore.Store, stage string) {
					t.Helper()
					if tomb, err := cur.IsTombstoned(ctx, cleanGen.Subject, cleanGen.Partition, cleanGen.GenerationID, ""); err != nil || tomb {
						t.Fatalf("%s: expected cleanGen not tombstoned after aborted GC, got tomb=%v err=%v", stage, tomb, err)
					}
					if _, err := cur.LoadGeneration(ctx, cleanGen.Subject, cleanGen.Partition, cleanGen.GenerationID); err != nil {
						t.Fatalf("%s: expected cleanGen manifest intact after aborted GC, got %v", stage, err)
					}
					if _, err := cur.LoadGeneration(ctx, conflictGen.Subject, conflictGen.Partition, conflictGen.GenerationID); err != nil {
						t.Fatalf("%s: expected conflictGen manifest intact after aborted GC, got %v", stage, err)
					}
				}
				assertBothIntact(st, "before_reopen")

				if isDisk {
					_ = st.Close()
					closed = true
					st, err = openFn(localstore.WithClock(func() time.Time { return now }), localstore.WithRetentionPolicy(policy))
					if err != nil {
						t.Fatalf("cold reopen after conflicting GC: %v", err)
					}
					closed = false
				}
				assertBothIntact(st, "after_reopen")
			})
		})

		t.Run("failed_tombstones_write_leaves_manifests_and_objects_intact_before_and_after_reopen", func(t *testing.T) {
			dir := t.TempDir()
			faultFS := localstore.NewFaultFS(nil)
			policy := localstore.RetentionPolicy{MaxRetentionPeriod: 24 * time.Hour, MaxHistoricalVersions: 1, PreserveTombstones: true}
			openWithFS := func(fs *localstore.FaultFS) (*localstore.Store, error) {
				return localstore.Open(dir,
					localstore.WithClock(func() time.Time { return now }),
					localstore.WithRetentionPolicy(policy),
					localstore.WithDurableFS(fs),
				)
			}
			st, err := openWithFS(faultFS)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			closed := false
			defer func() {
				if !closed {
					_ = st.Close()
				}
			}()

			ctx := context.Background()
			facetsOld, blobsOld := seedFacetObjects(t, ctx, st, "gc-fail-old1")
			facetsOld2, blobsOld2 := seedFacetObjects(t, ctx, st, "gc-fail-old2")
			facetsHead, _ := seedFacetObjects(t, ctx, st, "gc-fail-head")
			cut := testCutForSubjectPartition(now, subA, sharedPart, "disc-gcf", "rev-0", "cfg-gcf")
			gOld := buildTestGeneration(t, cut, facetsOld, 1, "", "op-gcf-1")
			gOld2 := buildTestGeneration(t, cut, facetsOld2, 2, gOld.GenerationID, "op-gcf-2")
			gHead := buildTestGeneration(t, cut, facetsHead, 3, gOld2.GenerationID, "op-gcf-3")
			for _, g := range []self.Generation{gOld, gOld2, gHead} {
				if err := st.SaveGeneration(ctx, g); err != nil {
					t.Fatal(err)
				}
			}
			ep, _, err := st.AcquirePublishFence(ctx, subA, "inst-gcf", time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := st.CompareAndSwapHead(ctx, nil, headFromGen(gHead, ep)); err != nil {
				t.Fatal(err)
			}

			// Inject failure writing/renaming tombstones.json during CollectGarbage.
			writeErr := errors.New("injected tombstones write failure")
			faultFS.FailNext(durable.PhaseRename, "tombstones.json", writeErr)
			rep, err := st.CollectGarbage(ctx, policy)
			if !errors.Is(err, writeErr) {
				t.Fatalf("expected injected tombstones write failure, got rep=%+v err=%v", rep, err)
			}
			if len(rep.ReclaimedGenerations) != 0 {
				t.Fatalf("expected 0 reclaimed generations on tombstone persist failure, got %v", rep.ReclaimedGenerations)
			}

			oldDig := facetsOld[0].ObjectRef.Digest
			oldBytes := blobsOld[self.AllFacetKinds()[0]]
			oldDig2 := facetsOld2[0].ObjectRef.Digest
			oldBytes2 := blobsOld2[self.AllFacetKinds()[0]]
			checkIntact := func(cur *localstore.Store, stage string) {
				t.Helper()
				for _, g := range []self.Generation{gOld, gOld2} {
					if tomb, err := cur.IsTombstoned(ctx, subA, sharedPart, g.GenerationID, ""); err != nil || tomb {
						t.Fatalf("%s: expected %s not tombstoned after failed persist, got tomb=%v err=%v", stage, g.GenerationID, tomb, err)
					}
					if _, err := cur.LoadGeneration(ctx, subA, sharedPart, g.GenerationID); err != nil {
						t.Fatalf("%s: expected %s manifest still readable after failed persist, got %v", stage, g.GenerationID, err)
					}
				}
				if got, err := cur.Get(ctx, oldDig); err != nil || !slices.Equal(got, oldBytes) {
					t.Fatalf("%s: expected gOld object still readable after failed persist: err=%v", stage, err)
				}
				if got2, err := cur.Get(ctx, oldDig2); err != nil || !slices.Equal(got2, oldBytes2) {
					t.Fatalf("%s: expected gOld2 object still readable after failed persist: err=%v", stage, err)
				}
			}
			checkIntact(st, "before_reopen")

			_ = st.Close()
			closed = true
			faultFS.Clear()
			st, err = openWithFS(faultFS)
			if err != nil {
				t.Fatalf("cold reopen after failed tombstone persist: %v", err)
			}
			closed = false
			checkIntact(st, "after_reopen")

			// With fault cleared, GC now completes atomically (persisting tombstones and reclaiming gOld + gOld2).
			rep2, err := st.CollectGarbage(ctx, policy)
			if err != nil || len(rep2.ReclaimedGenerations) != 2 {
				t.Fatalf("retry CollectGarbage after clear fault: rep=%+v err=%v", rep2, err)
			}
			for _, g := range []self.Generation{gOld, gOld2} {
				if tomb, err := st.IsTombstoned(ctx, subA, sharedPart, g.GenerationID, ""); err != nil || !tomb {
					t.Fatalf("expected %s tombstoned after clean GC, got tomb=%v err=%v", g.GenerationID, tomb, err)
				}
			}
		})

		t.Run("two_subject_gc_tombstone_expiry_isolation_and_reopen", func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			otherPart := "part-other-r3"
			clk := now
			policy := localstore.RetentionPolicy{MaxRetentionPeriod: 24 * time.Hour, MaxHistoricalVersions: 1, PreserveTombstones: true, Now: clk}
			openStore := func() *localstore.Store {
				t.Helper()
				s, err := localstore.Open(dir, localstore.WithClock(func() time.Time { return clk }), localstore.WithRetentionPolicy(policy))
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				return s
			}
			st := openStore()
			closed := false
			defer func() {
				if !closed {
					_ = st.Close()
				}
			}()

			// Subject A publishes sharedPart up to head Sequence=3.
			epA, _, err := st.AcquirePublishFence(ctx, subA, "inst-a-gc", time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			cutA := testCutForSubjectPartition(clk, subA, sharedPart, "disc-a", "rev-0", "cfg-a")
			var prevHeadA *self.HeadValue
			var prevIDA string
			for seq := self.Uint64Str(1); seq <= 3; seq++ {
				fa, _ := seedFacetObjects(t, ctx, st, "gc-iso-a-"+string(rune('0'+seq)))
				ga := buildTestGeneration(t, cutA, fa, seq, prevIDA, "op-a-gc-"+string(rune('0'+seq)))
				if err := st.SaveGeneration(ctx, ga); err != nil {
					t.Fatal(err)
				}
				ha := headFromGen(ga, epA)
				if _, err := st.CompareAndSwapHead(ctx, prevHeadA, ha); err != nil {
					t.Fatal(err)
				}
				cp := ha
				prevHeadA = &cp
				prevIDA = ga.GenerationID
			}

			// Subject B records expired MaxSequence=2 tombstones on unretained sharedPart (0 heads, 0 protected gens),
			// plus an expired subject-wide MaxSequence=0 tombstone; Subject A records expired tombstones on unretained
			// otherPart and subject-wide MaxSequence=2; Subject C saves leased seq=3 with NO head published yet.
			optBytesB := []byte(`{"facet":"identity","tag":"opt-b-r3"}`)
			optDigB := self.DigestBytes(optBytesB)
			if err := st.Put(ctx, optDigB, optBytesB); err != nil {
				t.Fatal(err)
			}
			cutB := testCutForSubjectPartition(clk, subB, sharedPart, "disc-b", "rev-0", "cfg-b")
			fbDel, _ := seedFacetObjects(t, ctx, st, "gc-iso-b-del")
			gBDeleted := buildTestGeneration(t, cutB, fbDel, 1, "", "op-b-del-1")
			expPast := clk.Add(-time.Minute)
			for _, tb := range []localstore.Tombstone{
				{ID: "tmb-b-obj-seq2", Kind: localstore.TombstoneObject, Subject: subB, Partition: sharedPart, TargetDigest: optDigB, MaxSequence: 2, Reason: "del-b-obj", CreatedAt: clk.Add(-2 * time.Minute), ExpiresAt: &expPast},
				{ID: "tmb-b-gen-seq2", Kind: localstore.TombstoneGeneration, Subject: subB, Partition: sharedPart, GenerationID: gBDeleted.GenerationID, MaxSequence: 2, Reason: "del-b-gen", CreatedAt: clk.Add(-2 * time.Minute), ExpiresAt: &expPast},
				{ID: "tmb-b-sw-seq0", Kind: localstore.TombstoneOptionalData, Subject: subB, SourceID: "sw0", MaxSequence: 0, Reason: "del-b-sw0", CreatedAt: clk.Add(-2 * time.Minute), ExpiresAt: &expPast},
				{ID: "tmb-a-other-seq2", Kind: localstore.TombstoneOptionalData, Subject: subA, Partition: otherPart, SourceID: "a-other", MaxSequence: 2, Reason: "del-a-other", CreatedAt: clk.Add(-2 * time.Minute), ExpiresAt: &expPast},
				{ID: "tmb-a-sw-seq2", Kind: localstore.TombstoneOptionalData, Subject: subA, SourceID: "a-sw", MaxSequence: 2, Reason: "del-a-sw", CreatedAt: clk.Add(-2 * time.Minute), ExpiresAt: &expPast},
				{ID: "tmb-c-nohead-seq2", Kind: localstore.TombstoneOptionalData, Subject: subC, Partition: sharedPart, SourceID: "c-nh", MaxSequence: 2, Reason: "del-c-nh", CreatedAt: clk.Add(-2 * time.Minute), ExpiresAt: &expPast},
			} {
				if err := st.AddTombstone(ctx, tb); err != nil {
					t.Fatalf("AddTombstone(%s): %v", tb.ID, err)
				}
			}
			// Subject C has a leased generation at seq=3 but NO head -> CompareAndSwapHead(nil, seq=1) still possible.
			cutC := testCutForSubjectPartition(clk, subC, sharedPart, "disc-c", "rev-0", "cfg-c")
			fc3, _ := seedFacetObjects(t, ctx, st, "gc-iso-c-3")
			gC3 := buildTestGeneration(t, cutC, fc3, 3, "gen-c-prev-2", "op-c-3")
			if err := st.SaveGeneration(ctx, gC3); err != nil {
				t.Fatal(err)
			}
			if _, err := st.AcquireReaderLease(ctx, localstore.ReaderLease{
				LeaseID: "lease-c3", Subject: subC, Partition: sharedPart, GenerationID: gC3.GenerationID,
				AcquiredAt: clk, ExpiresAt: clk.Add(time.Hour),
			}); err != nil {
				t.Fatal(err)
			}

			rep1, err := st.CollectGarbage(ctx, policy)
			if err != nil {
				t.Fatalf("CollectGarbage pass 1: %v", err)
			}
			if rep1.ExpiredTombstones != 0 {
				t.Fatalf("expected 0 expired tombstones (Subject A seq=3 must not expire B/otherPart/subject-wide/no-head), got %d", rep1.ExpiredTombstones)
			}
			hasTombID := func(cur *localstore.Store, id string) bool {
				t.Helper()
				list, err := cur.Tombstones(ctx)
				if err != nil {
					t.Fatal(err)
				}
				for _, tb := range list {
					if tb.ID == id {
						return true
					}
				}
				return false
			}
			_ = st.Close()
			closed = true
			st = openStore()
			closed = false
			for _, id := range []string{"tmb-b-obj-seq2", "tmb-b-gen-seq2", "tmb-b-sw-seq0", "tmb-a-other-seq2", "tmb-a-sw-seq2", "tmb-c-nohead-seq2"} {
				if !hasTombID(st, id) {
					t.Fatalf("expected tombstone %s preserved across reopen", id)
				}
			}
			if err := st.SaveGeneration(ctx, gBDeleted); !errors.Is(err, localstore.ErrTombstoned) {
				t.Fatalf("expected tombstoned gBDeleted rejected after reopen, got %v", err)
			}

			// Advance Subject B on sharedPart to seq=2: MaxSequence=2 tombstones still preserved; subject-wide MaxSequence=0 expires.
			epB, _, err := st.AcquirePublishFence(ctx, subB, "inst-b-gc", time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			var prevHeadB *self.HeadValue
			var prevIDB string
			for seq := self.Uint64Str(1); seq <= 2; seq++ {
				fb, _ := seedFacetObjects(t, ctx, st, "gc-iso-b-"+string(rune('0'+seq)))
				gb := buildTestGeneration(t, cutB, fb, seq, prevIDB, "op-b-gc-"+string(rune('0'+seq)))
				if err := st.SaveGeneration(ctx, gb); err != nil {
					t.Fatal(err)
				}
				hb := headFromGen(gb, epB)
				if _, err := st.CompareAndSwapHead(ctx, prevHeadB, hb); err != nil {
					t.Fatal(err)
				}
				cp := hb
				prevHeadB = &cp
				prevIDB = gb.GenerationID
			}
			rep2, err := st.CollectGarbage(ctx, policy)
			if err != nil {
				t.Fatalf("CollectGarbage pass 2: %v", err)
			}
			if rep2.ExpiredTombstones != 1 || hasTombID(st, "tmb-b-sw-seq0") {
				t.Fatalf("expected only tmb-b-sw-seq0 to expire at B seq=2, got expired=%d", rep2.ExpiredTombstones)
			}
			for _, id := range []string{"tmb-b-obj-seq2", "tmb-b-gen-seq2", "tmb-a-other-seq2", "tmb-a-sw-seq2", "tmb-c-nohead-seq2"} {
				if !hasTombID(st, id) {
					t.Fatalf("expected tombstone %s preserved at B seq=2", id)
				}
			}

			// Advance Subject B on sharedPart to seq=3 (MaxHistoricalVersions=1 -> minRetainedSeq=3 > 2): B's seq=2 tombstones expire; others stay.
			fb3, _ := seedFacetObjects(t, ctx, st, "gc-iso-b-3")
			gB3 := buildTestGeneration(t, cutB, fb3, 3, prevIDB, "op-b-gc-3")
			if err := st.SaveGeneration(ctx, gB3); err != nil {
				t.Fatal(err)
			}
			if _, err := st.CompareAndSwapHead(ctx, prevHeadB, headFromGen(gB3, epB)); err != nil {
				t.Fatal(err)
			}
			rep3, err := st.CollectGarbage(ctx, policy)
			if err != nil {
				t.Fatalf("CollectGarbage pass 3: %v", err)
			}
			if rep3.ExpiredTombstones != 2 || hasTombID(st, "tmb-b-obj-seq2") || hasTombID(st, "tmb-b-gen-seq2") {
				t.Fatalf("expected B's two seq=2 tombstones to expire at B seq=3, got expired=%d", rep3.ExpiredTombstones)
			}
			_ = st.Close()
			closed = true
			st = openStore()
			closed = false
			for _, id := range []string{"tmb-a-other-seq2", "tmb-a-sw-seq2", "tmb-c-nohead-seq2"} {
				if !hasTombID(st, id) {
					t.Fatalf("expected tombstone %s still preserved after B seq=3 and reopen", id)
				}
			}
		})

		t.Run("tampered_fence_and_sibling_disk_loader_bindings", func(t *testing.T) {
			ctx := context.Background()
			// 1. Tampered fence filename claiming subC (in subA's file and lexicographically later file) fails Open with ErrCorrupt.
			fDir := t.TempDir()
			st, err := localstore.Open(fDir, localstore.WithClock(func() time.Time { return now }))
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := st.AcquirePublishFence(ctx, subA, "inst-a", time.Hour); err != nil {
				t.Fatal(err)
			}
			epC, tokC, err := st.AcquirePublishFence(ctx, subC, "inst-c", time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			_ = st.Close()
			fenceAPath := filepath.Join(fDir, "fences", subA.Key()+".json")
			origFenceA, err := os.ReadFile(fenceAPath)
			if err != nil {
				t.Fatal(err)
			}
			spoofFence, _ := json.Marshal(map[string]any{
				"schema": self.SchemaVersion, "subject": subC, "epoch": "99",
				"token": "fence-spoof-secret", "instanceId": "inst-evil",
				"acquiredAt": now, "expiresAt": now.Add(time.Hour),
			})
			if err := os.WriteFile(fenceAPath, spoofFence, 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := localstore.Open(fDir, localstore.WithClock(func() time.Time { return now })); !errors.Is(err, self.ErrCorrupt) {
				t.Fatalf("expected ErrCorrupt for spoofed subA fence claiming subC, got %v", err)
			} else {
				assertNoSecretLeak(t, "spoofed fence open", err.Error(), subC.ID, "fence-spoof-secret")
			}
			if err := os.WriteFile(fenceAPath, origFenceA, 0o600); err != nil {
				t.Fatal(err)
			}
			zzzFence := filepath.Join(fDir, "fences", "zzzz-spoof.json")
			if err := os.WriteFile(zzzFence, spoofFence, 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := localstore.Open(fDir, localstore.WithClock(func() time.Time { return now })); !errors.Is(err, self.ErrCorrupt) {
				t.Fatalf("expected ErrCorrupt for zzzz-spoof fence claiming subC, got %v", err)
			}
			if err := os.Remove(zzzFence); err != nil {
				t.Fatal(err)
			}
			stClean, err := localstore.Open(fDir, localstore.WithClock(func() time.Time { return now }))
			if err != nil {
				t.Fatalf("clean reopen after removing spoofed fence: %v", err)
			}
			if gotEp, err := stClean.CurrentEpoch(ctx, subC); err != nil || gotEp != epC {
				t.Fatalf("expected subC epoch=%d intact, got %d err=%v", epC, gotEp, err)
			}
			if err := stClean.ValidatePublishFence(ctx, subC, epC, tokC); err != nil {
				t.Fatalf("expected subC fence token intact, got %v", err)
			}
			_ = stClean.Close()

			// 2. Flat intents/zzz-spoof.json and wrong-hash intents/<pkC>/zzz-spoof.json must be quarantined and never overwrite op-c-1.
			iDir := t.TempDir()
			sti, err := localstore.Open(iDir, localstore.WithClock(func() time.Time { return now }))
			if err != nil {
				t.Fatal(err)
			}
			fc, _ := seedFacetObjects(t, ctx, sti, "int-bind-c")
			cutC := testCutForSubjectPartition(now, subC, sharedPart, "disc-ic", "rev-0", "cfg-ic")
			cutCDig := self.DigestBytes([]byte("cut-ic"))
			gC := buildTestGeneration(t, cutC, fc, 1, "", "op-c-bind")
			if err := sti.SaveGeneration(ctx, gC); err != nil {
				t.Fatal(err)
			}
			inC := intentFromGen(gC, cutCDig, 1, now)
			if err := sti.RecordIntent(ctx, inC); err != nil {
				t.Fatal(err)
			}
			_ = sti.Close()
			spoofIn := inC
			spoofIn.Status = localstore.IntentAborted
			spoofInRaw, _ := json.Marshal(spoofIn)
			pkC := partitionDigestHexForTest(subC, sharedPart)
			flatIntent := filepath.Join(iDir, "intents", "zzz-spoof.json")
			if err := os.WriteFile(flatIntent, spoofInRaw, 0o600); err != nil {
				t.Fatal(err)
			}
			gcPol := localstore.RetentionPolicy{MaxRetentionPeriod: 24 * time.Hour, MaxHistoricalVersions: 1, PreserveTombstones: true, Now: now}
			hasCorruptIntent := func(cur *localstore.Store, wantPK string) bool {
				for _, e := range cur.QuarantineState().Entries {
					if e.Kind == localstore.QuarantineCorruptIntent && e.PartitionKey == wantPK {
						return true
					}
				}
				return false
			}
			assertCorruptHoldPersists := func(cur *localstore.Store, label, wantPK string) {
				t.Helper()
				if !cur.IsQuarantined() || !hasCorruptIntent(cur, wantPK) {
					t.Fatalf("%s: expected QuarantineCorruptIntent (pk=%q), got %+v", label, wantPK, cur.QuarantineState().Entries)
				}
				if err := cur.ReconcileDurability(ctx); !errors.Is(err, localstore.ErrQuarantined) || !errors.Is(err, self.ErrCorrupt) {
					t.Fatalf("%s: ReconcileDurability must fail with ErrQuarantined+ErrCorrupt, got %v", label, err)
				}
				if err := cur.ClearQuarantineForRecovery(ctx, false); err != nil {
					t.Fatalf("%s: ClearQuarantineForRecovery(false): %v", label, err)
				}
				if !cur.IsQuarantined() || !hasCorruptIntent(cur, wantPK) {
					t.Fatalf("%s: ClearQuarantineForRecovery(false) must retain QuarantineCorruptIntent", label)
				}
				if _, err := cur.CollectGarbage(ctx, gcPol); !errors.Is(err, localstore.ErrQuarantined) {
					t.Fatalf("%s: CollectGarbage must remain blocked by corrupt intent quarantine, got %v", label, err)
				}
			}
			sti2, err := localstore.Open(iDir, localstore.WithClock(func() time.Time { return now }))
			if err != nil {
				t.Fatal(err)
			}
			assertCorruptHoldPersists(sti2, "flat-intent", "")
			if sti2.IsPartitionQuarantined(subC, sharedPart) {
				t.Fatal("flat top-level intent file must not be attributed to subC partition")
			}
			if got, ok, err := sti2.GetIntent(ctx, inC.OperationID); err != nil || !ok || got.Status != localstore.IntentPending {
				t.Fatalf("flat spoofed intent overwrote real subC intent: got=%+v ok=%v err=%v", got, ok, err)
			}
			_ = sti2.Close()
			_ = os.Remove(flatIntent)
			_ = os.Remove(filepath.Join(iDir, "quarantine.json"))
			partIntentSpoof := filepath.Join(iDir, "intents", pkC, "zzz-spoof.json")
			if err := os.WriteFile(partIntentSpoof, spoofInRaw, 0o600); err != nil {
				t.Fatal(err)
			}
			sti3, err := localstore.Open(iDir, localstore.WithClock(func() time.Time { return now }))
			if err != nil {
				t.Fatal(err)
			}
			assertCorruptHoldPersists(sti3, "extra-wrong-hash-intent", pkC)
			if sti3.IsPartitionQuarantined(subA, sharedPart) {
				t.Fatal("wrong-filename intent under pkC must not quarantine subA")
			}
			if got, ok, err := sti3.GetIntent(ctx, inC.OperationID); err != nil || !ok || got.Status != localstore.IntentPending {
				t.Fatalf("wrong-filename intent overwrote real subC intent: got=%+v ok=%v err=%v", got, ok, err)
			}
			_ = sti3.Close()

			// 2b. Renamed-only pending intent (no head, genuine file removed): ReconcileDurability fails,
			// ClearQuarantineForRecovery(false) retains hold, GC stays blocked across reopen, and gC survives.
			_ = os.Remove(partIntentSpoof)
			_ = os.Remove(filepath.Join(iDir, "quarantine.json"))
			origIntents, err := filepath.Glob(filepath.Join(iDir, "intents", pkC, "*.json"))
			if err != nil || len(origIntents) != 1 {
				t.Fatalf("expected 1 genuine intent file, got %v err=%v", origIntents, err)
			}
			renamedIntent := filepath.Join(iDir, "intents", pkC, "zzz-renamed-only.json")
			if err := os.Rename(origIntents[0], renamedIntent); err != nil {
				t.Fatal(err)
			}
			stiR1, err := localstore.Open(iDir, localstore.WithClock(func() time.Time { return now }))
			if err != nil {
				t.Fatal(err)
			}
			if !stiR1.IsPartitionQuarantined(subC, sharedPart) || stiR1.IsPartitionQuarantined(subA, sharedPart) {
				t.Fatalf("expected only subC quarantined on renamed-only intent")
			}
			assertCorruptHoldPersists(stiR1, "renamed-only-open1", pkC)
			_ = stiR1.Close()
			stiR2, err := localstore.Open(iDir, localstore.WithClock(func() time.Time { return now }))
			if err != nil {
				t.Fatal(err)
			}
			assertCorruptHoldPersists(stiR2, "renamed-only-reopen", pkC)
			if err := os.Remove(renamedIntent); err != nil {
				t.Fatal(err)
			}
			if err := stiR2.ClearQuarantineForRecovery(ctx, true); err != nil {
				t.Fatal(err)
			}
			if _, err := stiR2.LoadGeneration(ctx, subC, sharedPart, gC.GenerationID); err != nil {
				t.Fatalf("pending generation gC must remain intact while corrupt intent held GC: %v", err)
			}
			_ = stiR2.Close()

			// 2c. Cross-subject CommittedHead in an otherwise canonical intent filename is quarantined as QuarantineCorruptIntent.
			badCH := inC
			badHead := headFromGen(gC, 1)
			badHead.Subject = subA
			badCH.CommittedHead = &badHead
			badCHRaw, _ := json.Marshal(badCH)
			if err := os.WriteFile(origIntents[0], badCHRaw, 0o600); err != nil {
				t.Fatal(err)
			}
			stiCH, err := localstore.Open(iDir, localstore.WithClock(func() time.Time { return now }))
			if err != nil {
				t.Fatal(err)
			}
			assertCorruptHoldPersists(stiCH, "cross-subject-committed-head", pkC)
			_ = stiCH.Close()
			_ = os.Remove(origIntents[0])
			_ = os.Remove(filepath.Join(iDir, "quarantine.json"))

			// 2d. Wrong-filename manifest triple under manifests/<pkC>/ is quarantined.
			origMans, err := filepath.Glob(filepath.Join(iDir, "manifests", pkC, "*.json"))
			if err != nil || len(origMans) != 1 {
				t.Fatalf("expected 1 manifest json, got %v err=%v", origMans, err)
			}
			baseMan := strings.TrimSuffix(origMans[0], ".json")
			for _, ext := range []string{".json", ".sha256", ".meta"} {
				b, rerr := os.ReadFile(baseMan + ext)
				if rerr != nil {
					t.Fatal(rerr)
				}
				if werr := os.WriteFile(filepath.Join(iDir, "manifests", pkC, "zzz-spoof-man"+ext), b, 0o600); werr != nil {
					t.Fatal(werr)
				}
			}
			stiM, err := localstore.Open(iDir, localstore.WithClock(func() time.Time { return now }))
			if err != nil {
				t.Fatal(err)
			}
			if !stiM.IsPartitionQuarantined(subC, sharedPart) {
				t.Fatal("expected wrong-filename manifest triple quarantined")
			}
			_ = stiM.Close()

			// 3. Wrong-shard object and contradictory quarantine.json PartitionKey fail Open with ErrCorrupt.
			oDir := t.TempDir()
			sto, err := localstore.Open(oDir, localstore.WithClock(func() time.Time { return now }))
			if err != nil {
				t.Fatal(err)
			}
			blob := []byte(`{"facet":"identity","tag":"shard-check"}`)
			dig := self.DigestBytes(blob)
			if err := sto.Put(ctx, dig, blob); err != nil {
				t.Fatal(err)
			}
			_ = sto.Close()
			badShard := "ff"
			if dig.Hex()[:2] == "ff" {
				badShard = "00"
			}
			badShardDir := filepath.Join(oDir, "objects", badShard)
			if err := os.MkdirAll(badShardDir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(badShardDir, dig.Hex()), blob, 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := localstore.Open(oDir, localstore.WithClock(func() time.Time { return now })); !errors.Is(err, self.ErrCorrupt) {
				t.Fatalf("expected ErrCorrupt for wrong-shard object, got %v", err)
			}
			_ = os.RemoveAll(badShardDir)
			badQ, _ := json.Marshal(localstore.QuarantineState{
				Schema: self.SchemaVersion, Active: true, UpdatedAt: now,
				Entries: []localstore.QuarantineEntry{{
					ID: "q-bad-pk", Kind: localstore.QuarantineCorruptManifest,
					Subject: &subA, Partition: sharedPart, PartitionKey: pkC,
					Reason: "mismatch", DetectedAt: now,
				}},
			})
			if err := os.WriteFile(filepath.Join(oDir, "quarantine.json"), badQ, 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := localstore.Open(oDir, localstore.WithClock(func() time.Time { return now })); !errors.Is(err, self.ErrCorrupt) {
				t.Fatalf("expected ErrCorrupt for contradictory quarantine PartitionKey, got %v", err)
			}
		})
	})
}
