package tatrix

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
)

func TestCASCandidatePinningCombinedFeatureAndSelectiveRollback(t *testing.T) {
	dir := t.TempDir()
	cas := NewCASStore(dir)
	idx, err := cas.LoadOrInit("control-sha-1")
	if err != nil {
		t.Fatal(err)
	}
	ctrlPin := idx.ControlPin

	nB := structuredNode("B")
	nB.Features = []string{"vad_v2"}
	nB.OverlapGroup = "frontend"

	nC := structuredNode("C")
	nC.Features = []string{"endpoint_v2"}
	nC.OverlapGroup = "frontend"

	// CAS stale version must fail.
	if _, _, err := cas.PinCandidateCAS(999, nB, ctrlPin, "vad-on", nil); !errors.Is(err, ErrCASConflict) {
		t.Fatalf("expected CAS conflict, got %v", err)
	}

	idx, pinB, err := cas.PinCandidateCAS(idx.Version, nB, ctrlPin, "vad-on", nil)
	if err != nil {
		t.Fatal(err)
	}
	idx, _, err = cas.AdoptCAS(idx.Version, pinB.PinDigest)
	if err != nil {
		t.Fatal(err)
	}

	// Sibling C branched from control tries to adopt over active B -> MUST require combined verification test!
	idx, pinC, err := cas.PinCandidateCAS(idx.Version, nC, ctrlPin, "endpoint-on", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := cas.AdoptCAS(idx.Version, pinC.PinDigest); !errors.Is(err, ErrCombinedTestRequired) {
		t.Fatalf("expected ErrCombinedTestRequired (no last-writer-wins!), got %v", err)
	}

	// Combined verification node citing BOTH pinB and pinC passes AdoptCAS cleanly.
	nBC := structuredNode("BC_combined", "B", "C")
	nBC.Kind = "combined"
	nBC.Features = []string{"vad_v2", "endpoint_v2"}
	idx, pinBC, err := cas.PinCandidateCAS(idx.Version, nBC, pinB.PinDigest, "vad-endpoint-combined", []string{pinB.PinDigest, pinC.PinDigest})
	if err != nil {
		t.Fatal(err)
	}
	idx, _, err = cas.AdoptCAS(idx.Version, pinBC.PinDigest)
	if err != nil {
		t.Fatalf("combined adoption should succeed: %v", err)
	}

	// Independent feature D runs orthogonally from control; selective rollback of B invalidates B->BC_combined
	// while keeping orthogonal branch D intact, restoring control pin, and rejecting late inputs for B!
	parents := map[string][]string{
		"B_consumer":  {"B"},
		"BC_combined": {"B", "C"},
		"D_ortho":     nil,
	}
	idx, _, stale, err := cas.RollbackCAS(idx.Version, "B", "regression_on_canary", parents)
	if err != nil {
		t.Fatal(err)
	}
	if len(stale) != 2 || stale[0] != "BC_combined" || stale[1] != "B_consumer" {
		t.Fatalf("unexpected selective stale closure: %v", stale)
	}
	if _, staleD := idx.StaleNodes["D_ortho"]; staleD {
		t.Fatal("unrelated orthogonal branch D_ortho must not be invalidated")
	}
	if idx.Pins[ctrlPin].Status != PinActive {
		t.Fatal("frozen control baseline was not preserved active")
	}
	if err := idx.ValidateLateInput("X", []string{pinB.PinDigest}, ""); !errors.Is(err, ErrRollbackFailed) {
		t.Fatalf("late result for rolled-back pin must be rejected, got %v", err)
	}
}

func TestReceiptRebuiltValueLedgerAndPortfolio(t *testing.T) {
	dir := t.TempDir()
	pol := DefaultStandingAuthorization("operator")
	pol.SharedSpendCeilingMillicents = 10_000_000

	nB := structuredNode("B_win")
	nB.OverlapGroup = "latency_opt"
	nB.Features = []string{"feat_b"}
	nB_dup := structuredNode("B_overlap")
	nB_dup.OverlapGroup = "latency_opt" // overlapping gain in same group -> no double count!
	nB_dup.Features = []string{"feat_dup"}
	nBad := structuredNode("E_neg")

	g := Graph{Campaign: "ledger-test", Policy: &pol, Nodes: []Node{nB, nB_dup, nBad}}
	trial := func(_ context.Context, req Request) (Result, error) {
		switch req.ID {
		case "B_win":
			return Result{
				Decision:           "advance",
				Candidate:          "feat-b-on",
				Evidence:           "ev-b",
				Reason:             "strong win",
				Cohort:             "prod",
				ExposedJobs:        100,
				ControlMetrics:     &MetricSummary{Name: "score", Mean: 0.70, Samples: 100},
				TreatmentMetrics:   &MetricSummary{Name: "score", Mean: 0.84, Samples: 100},
				RealizedImpactUSD:  120.0,
				ProjectedImpactUSD: 1000.0,
				OverlapGroup:       "latency_opt",
				ImplCostUSD:        10.0,
				InferenceCostUSD:   5.0,
				EvalCostUSD:        5.0,
				DurationMS:         40,
			}, nil
		case "B_overlap":
			return Result{
				Decision:           "advance",
				Candidate:          "feat-dup-on",
				Evidence:           "ev-dup",
				Reason:             "overlapping win",
				Cohort:             "prod",
				ExposedJobs:        80,
				ControlMetrics:     &MetricSummary{Name: "score", Mean: 0.70, Samples: 80},
				TreatmentMetrics:   &MetricSummary{Name: "score", Mean: 0.77, Samples: 80},
				RealizedImpactUSD:  90.0,
				ProjectedImpactUSD: 700.0, // <= 1000 -> must NOT double-count to 1700!
				OverlapGroup:       "latency_opt",
				EvalCostUSD:        10.0,
			}, nil
		default:
			return Result{
				Decision:         "retire",
				VerifiedFallback: "revert-E_neg",
				Evidence:         "ev-neg",
				Reason:           "accuracy regression",
				ErrorDelta:       0.08,
				EvalCostUSD:      20.0,
			}, nil
		}
	}

	rep, err := RunWithOptions(t.Context(), dir, g, "eval-v1", trial, RunOptions{SortBy: "realized", SortDesc: true})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Portfolio == nil || rep.Ledger == nil || len(rep.LiveTree) != 3 {
		t.Fatalf("missing ledger/tree/portfolio: %+v", rep)
	}
	// Verify no double counting in OverlapGroup "latency_opt": realized max(120,90)=120, projected max(1000,700)=1000.
	// Total costs = (10+5+5) + 10 + 20 = 50 -> NetRealized=70, NetProjected=950.
	p := rep.Portfolio
	if p.RealizedExposedImpactUSD != 120.0 || p.ProjectedFullAdoptionImpactUSD != 1000.0 || p.TotalExperimentCostUSD != 50.0 {
		t.Fatalf("unexpected portfolio accounting: %+v", p)
	}
	if p.NetRealizedUSD != 70.0 || p.NetProjectedUSD != 950.0 || p.NegativeResultCount < 1 {
		t.Fatalf("unexpected portfolio nets/negatives: %+v", p)
	}
	if rep.Ledger.Rows[0].NodeID != "B_win" {
		t.Fatalf("expected sorted descending by realized first row B_win, got %+v", rep.Ledger.Rows[0])
	}

	// Rebuild cold via Status(dir, ...) and verify identical reconstruction strictly from receipts!
	rebuilt, err := Status(t.Context(), dir, "realized", true)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(rep.Portfolio, rebuilt.Portfolio) || !reflect.DeepEqual(rep.Ledger, rebuilt.Ledger) || !reflect.DeepEqual(rep.LiveTree, rebuilt.LiveTree) {
		t.Fatalf("cold receipt rebuild mismatch:\nlive=%+v\nrebuilt=%+v", rep, rebuilt)
	}
}

func TestOperationsAndCrashInjectionDrills(t *testing.T) {
	pol := DefaultStandingAuthorization("operator")
	pol.SharedSpendCeilingMillicents = 1_000_000

	// Drill 1: Plan, Pause, Resume, Why, ImportEvidence, Rollback
	dir := t.TempDir()
	n1 := structuredNode("step1")
	n2 := structuredNode("step2", "step1")
	n3 := structuredNode("step3", "step2")
	g := Graph{
		Campaign: "ops-drill",
		Policy:   &pol,
		Nodes:    []Node{n1, n2, n3},
		Edges: []Edge{
			{From: "step1", To: "step2", Kind: EdgeRequiresWin},
			{From: "step2", To: "step3", Kind: EdgeInterfaceOnly},
		},
	}

	planned, err := Plan(t.Context(), dir, g, "eval-v1")
	if err != nil || len(planned.Entries) != 3 || planned.Entries[0].Status != "waiting" {
		t.Fatalf("Plan failed: rep=%+v err=%v", planned, err)
	}
	if _, err := Pause(t.Context(), dir, "maintenance"); err != nil {
		t.Fatal(err)
	}
	trial := func(_ context.Context, req Request) (Result, error) {
		return Result{
			Decision:           "advance",
			Candidate:          req.ID + "-cand",
			Evidence:           "ev-" + req.ID,
			Reason:             "ok",
			InterfaceOK:        true,
			RealizedImpactUSD:  30,
			ProjectedImpactUSD: 120,
		}, nil
	}
	if _, err := RunWithOptions(t.Context(), dir, g, "eval-v1", trial); !errors.Is(err, ErrCampaignPaused) {
		t.Fatalf("expected ErrCampaignPaused while paused, got %v", err)
	}
	resumed, err := Resume(t.Context(), dir, trial)
	if err != nil || resumed.Entries[2].Status != "selected" {
		t.Fatalf("Resume failed: rep=%+v err=%v", resumed, err)
	}
	why, err := Why(t.Context(), dir, "step3")
	if err != nil || why.Origin != OriginUser || len(why.EdgeChecks) != 1 || why.EdgeChecks[0].EdgeKind != EdgeInterfaceOnly {
		t.Fatalf("Why mismatch: %+v err=%v", why, err)
	}
	imported, err := ImportEvidence(t.Context(), dir, []JobObservation{
		{JobID: "imp1", TerminalGeneration: 1, NodeID: "step1", Cohort: "prod", ActuallyExposed: true, IsTreatment: true, Quality: 0.91, RealizedImpactUSD: 40},
	})
	if err != nil || imported.Ledger == nil {
		t.Fatalf("ImportEvidence failed: %v", err)
	}
	rolled, err := Rollback(t.Context(), dir, "step1", "post_canary_regression")
	if err != nil || rolled.Portfolio.StaleBranchCount != 2 {
		t.Fatalf("selective Rollback expected 2 downstream stale nodes (step2, step3), got %+v err=%v", rolled.Portfolio, err)
	}

	// Drill 2-5: Crash injection before send, after receipt, after candidate pin, and dynamic follow-up across restart.
	faultCases := []struct {
		name  string
		fault CrashFault
	}{
		{"before_send", CrashFault{BeforeSendOnNode: "b"}},
		{"after_receipt", CrashFault{AfterReceiptOnNode: "a"}},
		{"after_candidate_pin", CrashFault{AfterCandidatePinOnNode: "a"}},
		{"dynamic_followup_across_restart", CrashFault{OnDynamicRevision: 1}},
	}
	for _, fc := range faultCases {
		t.Run(fc.name, func(t *testing.T) {
			fDir := t.TempDir()
			counts := map[string]int{}
			fg := Graph{
				Campaign: "crash-" + fc.name,
				Policy:   &pol,
				Nodes:    []Node{structuredNode("a"), structuredNode("b", "a")},
			}
			ftrial := func(_ context.Context, req Request) (Result, error) {
				counts[req.ID]++
				return Result{
					Decision:           "advance",
					Candidate:          req.ID + "-cand",
					Evidence:           "ev-" + req.ID,
					Reason:             "ok",
					RealizedImpactUSD:  10,
					ProjectedImpactUSD: 50,
				}, nil
			}
			adv := &scriptAdvisor{
				fn: func(req AdvisorRequest) (AdvisorDecision, error) {
					if slices.Contains(req.AffectedNodes, "a") {
						dyn := structuredNode("dyn_followup", "a")
						dyn.Kind = "commission"
						dyn.Origin = OriginTatrix
						dyn.Inherited = true
						return AdvisorDecision{
							AdvisorID: "cogitamus:crash-test",
							Actions:   []RevisionAction{{Kind: ActionCommission, NewNode: &dyn}},
						}, nil
					}
					return AdvisorDecision{
						AdvisorID: "cogitamus:crash-test",
						Actions:   []RevisionAction{{Kind: ActionNoChange, Reason: "done"}},
					}, nil
				},
			}
			_, err := RunWithOptions(t.Context(), fDir, fg, "eval-v1", ftrial, RunOptions{Advisor: adv, Faults: fc.fault})
			if !errors.Is(err, ErrInjectedCrash) {
				t.Fatalf("expected ErrInjectedCrash, got %v", err)
			}
			// Resume cleanly across crash boundary without fault injector!
			resumed, err := Resume(t.Context(), fDir, ftrial, RunOptions{Advisor: adv})
			if err != nil {
				t.Fatalf("resume after %s failed: %v", fc.name, err)
			}
			if counts["a"] != 1 || counts["b"] != 1 {
				t.Fatalf("expected exact-once execution of a and b across restart, counts=%v", counts)
			}
			// Ensure dynamically evolved node survived restart and executed cleanly!
			foundDyn := false
			for _, e := range resumed.Entries {
				if e.ID == "dyn_followup" && e.Status == "selected" {
					foundDyn = true
				}
			}
			if !foundDyn {
				t.Fatalf("expected dyn_followup selected across crash restart, entries=%+v", resumed.Entries)
			}
		})
	}
}

func TestOfflineOnlyPolicyRejectsProductionTargetOverride(t *testing.T) {
	for _, tc := range []struct {
		name    string
		maxConc int
	}{
		{"serial", 1},
		{"concurrent", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pol := DefaultStandingAuthorization("operator")
			pol.AllowOffline = true
			pol.AllowCanary = false
			pol.AllowProduction = false
			pol.AllowParallelTrials = tc.maxConc > 1

			n := structuredNode("n_empty_target")
			n.Target = "" // empty node target must resolve effective opt.Target before authorization!
			g := Graph{Campaign: "offline-only-" + tc.name, Policy: &pol, Nodes: []Node{n}}

			dir := t.TempDir()
			var calls atomic.Int32
			_, err := RunWithOptions(
				t.Context(),
				dir,
				g,
				"eval-v1",
				func(_ context.Context, req Request) (Result, error) {
					calls.Add(1)
					return Result{Decision: "advance", Candidate: "bad", Evidence: "ev", Reason: "must never run"}, nil
				},
				RunOptions{Target: TargetProduction, MaxConcurrency: tc.maxConc},
			)
			if !errors.Is(err, ErrUnauthorized) {
				t.Fatalf("%s: expected ErrUnauthorized for production override on offline-only policy, got %v", tc.name, err)
			}
			if calls.Load() != 0 {
				t.Fatalf("%s: production trial must never launch on offline-only policy, calls=%d", tc.name, calls.Load())
			}

			// Positive control: explicit TargetOffline resolves and launches cleanly with Request.Target == TargetOffline.
			okDir := t.TempDir()
			var gotTarget string
			rep, err := RunWithOptions(
				t.Context(),
				okDir,
				g,
				"eval-v1",
				func(_ context.Context, req Request) (Result, error) {
					gotTarget = req.Target
					return Result{Decision: "advance", Candidate: "ok-cand", Evidence: "ev", Reason: "ok"}, nil
				},
				RunOptions{Target: TargetOffline, MaxConcurrency: tc.maxConc},
			)
			if err != nil || gotTarget != TargetOffline || rep.Entries[0].Status != "selected" {
				t.Fatalf("%s: positive offline control failed: err=%v target=%q rep=%+v", tc.name, err, gotTarget, rep)
			}
		})
	}
}

func TestConcurrentSiblingSpendReservationPreventsOverspend(t *testing.T) {
	makeSibling := func(id string, cost uint64) Node {
		n := structuredNode(id)
		n.ExpectedCostMillicents = cost
		return n
	}

	t.Run("two_60_unit_siblings_against_100_ceiling_never_overlap_or_overspend", func(t *testing.T) {
		pol := DefaultStandingAuthorization("operator")
		pol.SharedSpendCeilingMillicents = 100
		pol.SharedConcurrencyCeiling = 4
		pol.AllowParallelTrials = true

		g := Graph{
			Campaign: "sibling-budget-60x2",
			Policy:   &pol,
			Nodes:    []Node{makeSibling("s1", 60), makeSibling("s2", 60)},
		}
		dir := t.TempDir()
		var curInFlight, maxObserved atomic.Int32
		var mu sync.Mutex
		counts := map[string]int{}
		_, err := RunWithOptions(
			t.Context(),
			dir,
			g,
			"eval-v1",
			func(_ context.Context, req Request) (Result, error) {
				active := curInFlight.Add(1)
				for {
					prev := maxObserved.Load()
					if active <= prev || maxObserved.CompareAndSwap(prev, active) {
						break
					}
				}
				time.Sleep(20 * time.Millisecond)
				curInFlight.Add(-1)
				mu.Lock()
				counts[req.ID]++
				mu.Unlock()
				return Result{
					Decision:        "advance",
					Candidate:       req.ID + "-cand",
					Evidence:        "ev-" + req.ID,
					Reason:          "ok",
					SpendMillicents: 60,
				}, nil
			},
			RunOptions{MaxConcurrency: 2},
		)
		if !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("expected ErrUnauthorized for second 60-unit sibling against 100 ceiling, got %v", err)
		}
		if maxObserved.Load() != 1 {
			t.Fatalf("expected at most 1 concurrent 60-unit trial against 100 ceiling, observed %d", maxObserved.Load())
		}
		if counts["s1"] != 1 || counts["s2"] != 0 {
			t.Fatalf("expected s1=1 and s2=0, counts=%v", counts)
		}
		st, sErr := Status(t.Context(), dir, "", false)
		if sErr != nil {
			t.Fatal(sErr)
		}
		byID := map[string]Entry{}
		for _, e := range st.Entries {
			byID[e.ID] = e
		}
		if byID["s1"].Status != "selected" || byID["s2"].Status != "waiting" {
			t.Fatalf("expected s1=selected and s2=waiting, got %+v", byID)
		}
	})

	t.Run("under_estimate_actual_spend_releases_reservation_and_unblocks_second_serially", func(t *testing.T) {
		pol := DefaultStandingAuthorization("operator")
		pol.SharedSpendCeilingMillicents = 100
		pol.SharedConcurrencyCeiling = 4
		pol.AllowParallelTrials = true

		g := Graph{
			Campaign: "sibling-budget-release",
			Policy:   &pol,
			Nodes:    []Node{makeSibling("s1", 60), makeSibling("s2", 60)},
		}
		dir := t.TempDir()
		var curInFlight, maxObserved atomic.Int32
		rep, err := RunWithOptions(
			t.Context(),
			dir,
			g,
			"eval-v1",
			func(_ context.Context, req Request) (Result, error) {
				active := curInFlight.Add(1)
				for {
					prev := maxObserved.Load()
					if active <= prev || maxObserved.CompareAndSwap(prev, active) {
						break
					}
				}
				time.Sleep(15 * time.Millisecond)
				curInFlight.Add(-1)
				actual := uint64(60)
				if req.ID == "s1" {
					actual = 30 // releases 30 millicents back to shared budget!
				}
				return Result{
					Decision:        "advance",
					Candidate:       req.ID + "-cand",
					Evidence:        "ev-" + req.ID,
					Reason:          "ok",
					SpendMillicents: actual,
				}, nil
			},
			RunOptions{MaxConcurrency: 2},
		)
		if err != nil {
			t.Fatalf("expected s2 to run after s1 settled at 30, got err=%v", err)
		}
		if maxObserved.Load() != 1 {
			t.Fatalf("s1 and s2 must never overlap in-flight against 100 ceiling, observed %d", maxObserved.Load())
		}
		if rep.Entries[0].Status != "selected" || rep.Entries[1].Status != "selected" {
			t.Fatalf("expected both selected sequentially, entries=%+v", rep.Entries)
		}
	})

	t.Run("held_sending_trial_retains_spend_reservation_across_restart", func(t *testing.T) {
		pol := DefaultStandingAuthorization("operator")
		pol.SharedSpendCeilingMillicents = 100
		pol.SharedConcurrencyCeiling = 4
		pol.AllowParallelTrials = true

		g := Graph{
			Campaign: "sibling-held-reservation",
			Policy:   &pol,
			Nodes:    []Node{makeSibling("s1", 60), makeSibling("s2", 60), makeSibling("s3", 30)},
		}
		dir := t.TempDir()
		var mu sync.Mutex
		counts := map[string]int{}
		trial := func(_ context.Context, req Request) (Result, error) {
			mu.Lock()
			counts[req.ID]++
			mu.Unlock()
			return Result{Decision: "advance", Candidate: req.ID + "-cand", Evidence: "ev-" + req.ID, Reason: "ok"}, nil
		}

		// Crash immediately after durable MarkSlotSending for s1 (before any receipt is written).
		_, err := RunWithOptions(t.Context(), dir, g, "eval-v1", trial, RunOptions{
			MaxConcurrency: 2,
			ObligationFaults: &ada.ObligationFaults{
				AfterMarkSending: func(opID string) error {
					return ErrInjectedCrash
				},
			},
		})
		if !errors.Is(err, ErrInjectedCrash) {
			t.Fatalf("expected ErrInjectedCrash after MarkSlotSending, got %v", err)
		}

		// Resume: s1 reconciles to SlotHeld (never executed) and keeps its 60-unit spend reserved,
		// so s3 (30 -> 60+30<=100) runs while s2 (60 -> 60+60>100) is denied with ErrUnauthorized!
		_, err = Resume(t.Context(), dir, trial, RunOptions{MaxConcurrency: 2})
		if !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("expected ErrUnauthorized for s2 while held s1 retains 60 reservation, got %v", err)
		}
		if counts["s1"] != 0 || counts["s2"] != 0 || counts["s3"] != 1 {
			t.Fatalf("unexpected execution counts across held reservation restart: %v", counts)
		}
		st, sErr := Status(t.Context(), dir, "", false)
		if sErr != nil {
			t.Fatal(sErr)
		}
		byID := map[string]Entry{}
		for _, e := range st.Entries {
			byID[e.ID] = e
		}
		if byID["s1"].Status != "held" || byID["s2"].Status != "waiting" || byID["s3"].Status != "selected" {
			t.Fatalf("expected s1=held, s2=waiting, s3=selected, got %+v", byID)
		}
	})

	t.Run("crash_between_slot_commit_and_meta_save_reserves_on_resume", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			maxConc int
		}{
			{"concurrent", 2},
			{"serial", 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				pol := DefaultStandingAuthorization("operator")
				pol.SharedSpendCeilingMillicents = 100
				pol.SharedConcurrencyCeiling = 4
				pol.AllowParallelTrials = tc.maxConc > 1

				// Put s1 first and s2 second (both 60 units against 100 ceiling).
				g := Graph{
					Campaign: "commit-before-meta-" + tc.name,
					Policy:   &pol,
					Nodes:    []Node{makeSibling("s1", 60), makeSibling("s2", 60)},
				}
				dir := t.TempDir()
				var curInFlight, maxObserved atomic.Int32
				var mu sync.Mutex
				counts := map[string]int{}
				trial := func(_ context.Context, req Request) (Result, error) {
					active := curInFlight.Add(1)
					for {
						prev := maxObserved.Load()
						if active <= prev || maxObserved.CompareAndSwap(prev, active) {
							break
						}
					}
					time.Sleep(20 * time.Millisecond)
					curInFlight.Add(-1)
					mu.Lock()
					counts[req.ID]++
					mu.Unlock()
					return Result{
						Decision:        "advance",
						Candidate:       req.ID + "-cand",
						Evidence:        "ev-" + req.ID,
						Reason:          "ok",
						SpendMillicents: 60,
					}, nil
				}

				// Run 1: crash right after CommitDecisionAndSlots (SlotPlanned durable) and BEFORE ReservedSpend/saveMeta.
				_, err := RunWithOptions(t.Context(), dir, g, "eval-v1", trial, RunOptions{
					MaxConcurrency: tc.maxConc,
					Faults:         CrashFault{AfterCommitBeforeMetaSaveOnNode: "s1"},
				})
				if !errors.Is(err, ErrInjectedCrash) {
					t.Fatalf("%s: expected ErrInjectedCrash between slot commit and meta save, got %v", tc.name, err)
				}
				if counts["s1"] != 0 || counts["s2"] != 0 {
					t.Fatalf("%s: no trial should run before send, counts=%v", tc.name, counts)
				}
				metaPre, ok, mErr := loadMeta(dir)
				if mErr != nil || !ok {
					t.Fatalf("%s: loadMeta failed: ok=%v err=%v", tc.name, ok, mErr)
				}
				if metaPre.ReservedSpend["s1"] != 0 {
					t.Fatalf("%s: expected ReservedSpend[s1]==0 right after pre-meta-save crash, got %d", tc.name, metaPre.ReservedSpend["s1"])
				}

				// Run 2: resume with both siblings ready; idempotent reservation MUST be restored before any send
				// so combined launch never exceeds 100-unit ceiling (maxObserved==1, s1=1, s2=0).
				_, err = Resume(t.Context(), dir, trial, RunOptions{MaxConcurrency: tc.maxConc})
				if !errors.Is(err, ErrUnauthorized) {
					t.Fatalf("%s: expected ErrUnauthorized for s2 after s1 reserved/spent 60, got %v", tc.name, err)
				}
				if maxObserved.Load() != 1 || counts["s1"] != 1 || counts["s2"] != 0 {
					t.Fatalf("%s: combined launch exceeded ceiling! maxObserved=%d counts=%v", tc.name, maxObserved.Load(), counts)
				}
				st, sErr := Status(t.Context(), dir, "", false)
				if sErr != nil {
					t.Fatal(sErr)
				}
				byID := map[string]Entry{}
				for _, e := range st.Entries {
					byID[e.ID] = e
				}
				if byID["s1"].Status != "selected" || byID["s2"].Status != "waiting" {
					t.Fatalf("%s: expected s1=selected, s2=waiting, got %+v", tc.name, byID)
				}
			})
		}
	})
}

func TestCrashDuringConcurrentTrialReconcilesByStableOpID(t *testing.T) {
	pol := DefaultStandingAuthorization("operator")
	pol.SharedSpendCeilingMillicents = 100_000
	pol.SharedConcurrencyCeiling = 4
	pol.AllowParallelTrials = true

	t.Run("crash_after_receipt_before_settle_reconciles_without_duplicating_trial", func(t *testing.T) {
		dir := t.TempDir()
		g := Graph{
			Campaign: "conc-crash-after-receipt",
			Policy:   &pol,
			Nodes:    []Node{structuredNode("a"), structuredNode("b"), structuredNode("c", "a")},
		}
		var mu sync.Mutex
		counts := map[string]int{}
		opByNode := map[string]string{}
		trial := func(_ context.Context, req Request) (Result, error) {
			mu.Lock()
			counts[req.ID]++
			opByNode[req.ID] = req.OperationID
			mu.Unlock()
			return Result{
				Decision:           "advance",
				Candidate:          req.ID + "-cand",
				Evidence:           "ev-" + req.ID,
				Reason:             "ok",
				RealizedImpactUSD:  10,
				ProjectedImpactUSD: 50,
			}, nil
		}

		var crashedOp string
		_, err := RunWithOptions(t.Context(), dir, g, "eval-v1", trial, RunOptions{
			MaxConcurrency: 2,
			ObligationFaults: &ada.ObligationFaults{
				AfterSendBeforeSettle: func(opID string, _ ada.DeliveryReceipt) error {
					crashedOp = opID
					return ErrInjectedCrash
				},
			},
		})
		if !errors.Is(err, ErrInjectedCrash) || crashedOp == "" {
			t.Fatalf("expected ErrInjectedCrash after receipt before settle, got err=%v op=%q", err, crashedOp)
		}
		if _, statErr := os.Stat(filepath.Join(dir, crashedOp+".json")); statErr != nil {
			t.Fatalf("expected durable receipt %s.json before settle crash: %v", crashedOp, statErr)
		}

		// Resume in concurrent mode: ReconcileSending settles the completed op by stable OperationID
		// WITHOUT re-executing its trial, and advances downstream child c.
		resumed, err := Resume(t.Context(), dir, trial, RunOptions{MaxConcurrency: 2})
		if err != nil {
			t.Fatalf("concurrent resume failed: %v", err)
		}
		if counts["a"] != 1 || counts["b"] != 1 || counts["c"] != 1 {
			t.Fatalf("expected exact-once execution across concurrent crash/resume, counts=%v", counts)
		}
		for _, e := range resumed.Entries {
			if e.Status != "selected" {
				t.Fatalf("expected all nodes selected after concurrent recovery, entries=%+v", resumed.Entries)
			}
		}
	})

	t.Run("crash_before_send_concurrent_commits_slot_and_reuses_same_op_id", func(t *testing.T) {
		dir := t.TempDir()
		g := Graph{
			Campaign: "conc-crash-before-send",
			Policy:   &pol,
			Nodes:    []Node{structuredNode("a"), structuredNode("c", "a")},
		}
		var mu sync.Mutex
		counts := map[string]int{}
		var seenOp string
		trial := func(_ context.Context, req Request) (Result, error) {
			mu.Lock()
			counts[req.ID]++
			if req.ID == "a" {
				seenOp = req.OperationID
			}
			mu.Unlock()
			return Result{Decision: "advance", Candidate: req.ID + "-cand", Evidence: "ev-" + req.ID, Reason: "ok"}, nil
		}

		_, err := RunWithOptions(t.Context(), dir, g, "eval-v1", trial, RunOptions{
			MaxConcurrency: 2,
			Faults:         CrashFault{BeforeSendOnNode: "a"},
		})
		if !errors.Is(err, ErrInjectedCrash) {
			t.Fatalf("expected ErrInjectedCrash before send, got %v", err)
		}
		if counts["a"] != 0 {
			t.Fatalf("trial must not execute before send crash, counts=%v", counts)
		}
		st, err := Status(t.Context(), dir, "", false)
		if err != nil {
			t.Fatal(err)
		}
		plannedOp := st.Entries[0].OperationID
		if plannedOp == "" {
			t.Fatalf("expected durable SlotPlanned OperationID before send crash, entry=%+v", st.Entries[0])
		}

		resumed, err := Resume(t.Context(), dir, trial, RunOptions{MaxConcurrency: 2})
		if err != nil {
			t.Fatalf("resume after concurrent before-send crash failed: %v", err)
		}
		if seenOp != plannedOp || counts["a"] != 1 || counts["c"] != 1 {
			t.Fatalf("expected stable OperationID %q reused exact-once, got seenOp=%q counts=%v", plannedOp, seenOp, counts)
		}
		if resumed.Entries[0].Status != "selected" || resumed.Entries[1].Status != "selected" {
			t.Fatalf("expected a and c selected, entries=%+v", resumed.Entries)
		}
	})

	t.Run("crash_mid_flight_without_receipt_holds_without_duplicating_on_restart", func(t *testing.T) {
		dir := t.TempDir()
		g := Graph{
			Campaign: "conc-crash-mid-flight",
			Policy:   &pol,
			Nodes:    []Node{structuredNode("a"), structuredNode("b"), structuredNode("c", "a")},
		}
		var mu sync.Mutex
		counts := map[string]int{}
		aEntered := make(chan struct{})
		runCtx, cancelRun := context.WithCancel(t.Context())
		defer cancelRun()

		trial := func(ctx context.Context, req Request) (Result, error) {
			mu.Lock()
			counts[req.ID]++
			mu.Unlock()
			if req.ID == "a" {
				select {
				case <-aEntered:
				default:
					close(aEntered)
				}
				<-ctx.Done()
				return Result{}, ctx.Err()
			}
			return Result{Decision: "advance", Candidate: req.ID + "-cand", Evidence: "ev-" + req.ID, Reason: "ok"}, nil
		}

		go func() {
			<-aEntered
			cancelRun()
		}()

		_, err := RunWithOptions(runCtx, dir, g, "eval-v1", trial, RunOptions{MaxConcurrency: 2})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled mid-flight crash, got %v", err)
		}
		// Resume: durable SlotSending for "a" (without receipt) reconciles to SlotHeld so "a" is NEVER duplicated,
		// dependent "c" stays waiting, and independent sibling "b" completes cleanly.
		resumed, err := Resume(t.Context(), dir, trial, RunOptions{MaxConcurrency: 2})
		if err != nil {
			t.Fatalf("resume after mid-flight concurrent crash failed: %v", err)
		}
		if counts["a"] != 1 || counts["b"] != 1 || counts["c"] != 0 {
			t.Fatalf("expected a=1 (held, never duplicated), b=1, c=0; counts=%v", counts)
		}
		byID := map[string]Entry{}
		for _, e := range resumed.Entries {
			byID[e.ID] = e
		}
		if byID["a"].Status != "held" || byID["b"].Status != "selected" || byID["c"].Status != "waiting" {
			t.Fatalf("expected a=held, b=selected, c=waiting; got %+v", byID)
		}
	})
}
