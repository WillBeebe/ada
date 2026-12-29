package tatrix

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func structuredNode(id string, after ...string) Node {
	return Node{
		ID:                     id,
		After:                  after,
		Hypothesis:             "hypothesis-" + id,
		Baseline:               "control",
		Comparator:             "control-v1",
		PrimaryMetric:          "quality_score",
		SafetyLimits:           []SafetyLimit{{Metric: "error_rate", MaxErrorRate: 0.05, MaxTailLatencyMS: 250}},
		ExposureWindow:         "24h",
		StoppingRule:           "sequential-sprt",
		ExpectedCostMillicents: 1000,
		RollbackPath:           "revert-" + id,
		Target:                 TargetOffline,
		Origin:                 OriginUser,
	}
}

func TestStandingAuthorizationAndQuarantine(t *testing.T) {
	pol := DefaultStandingAuthorization("operator")
	pol.SharedSpendCeilingMillicents = 2500
	pol.SharedConcurrencyCeiling = 2
	pol.AllowProduction = false

	// User and inherited tatrix origins pass without manual approval queue.
	uNode := structuredNode("n_user")
	if dec, err := AuthorizeNodeLaunch(pol, uNode, OriginUser, 0, 0, false); err != nil || !dec.Allowed {
		t.Fatalf("user origin denied: %+v err=%v", dec, err)
	}
	tNode := structuredNode("n_tatrix", "n_user")
	tNode.Origin = OriginTatrix
	tNode.Inherited = true
	if dec, err := AuthorizeNodeLaunch(pol, tNode, OriginTatrix, 1000, 1, false); err != nil || !dec.Allowed {
		t.Fatalf("tatrix origin denied: %+v err=%v", dec, err)
	}

	// Shared spend ceiling and concurrency ceiling violations fail closed.
	if _, err := AuthorizeNodeLaunch(pol, tNode, OriginTatrix, 2000, 0, false); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("expected spend ceiling denial, got %v", err)
	}
	if _, err := AuthorizeNodeLaunch(pol, tNode, OriginTatrix, 0, 2, false); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("expected concurrency ceiling denial, got %v", err)
	}

	// TargetProduction denied when AllowProduction=false; missing rollback denied.
	prodNode := structuredNode("n_prod")
	prodNode.Target = TargetProduction
	if _, err := AuthorizeNodeLaunch(pol, prodNode, OriginUser, 0, 0, false); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("expected unpermitted target denial, got %v", err)
	}
	noRB := structuredNode("n_norb")
	noRB.RollbackPath = ""
	noRB.Fallback = ""
	if _, err := AuthorizeNodeLaunch(pol, noRB, OriginUser, 0, 0, false); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("expected missing rollback denial, got %v", err)
	}

	// Quarantine & no-reopen-by-rename checks for A3 and E4.
	quarantinedAttempts := []Node{
		{ID: "A3", Hypothesis: "threshold retest", Comparator: "ctrl", PrimaryMetric: "wer", ExposureWindow: "1h", StoppingRule: "n100", ExpectedCostMillicents: 100, RollbackPath: "rb"},
		{ID: "E4", Hypothesis: "learning off", Comparator: "ctrl", PrimaryMetric: "wer", ExposureWindow: "1h", StoppingRule: "n100", ExpectedCostMillicents: 100, RollbackPath: "rb"},
		{ID: "n_renamed_1", TreatmentKey: "Fixed-560ms Endpoint Retest", Hypothesis: "try fixed 560ms endpoint again", Comparator: "ctrl", PrimaryMetric: "wer", ExposureWindow: "1h", StoppingRule: "n100", ExpectedCostMillicents: 100, RollbackPath: "rb"},
		{ID: "n_renamed_2", TreatmentKey: "fresh_alias", Hypothesis: "disable per turn learning completely", RetiredParentID: "E4", Comparator: "ctrl", PrimaryMetric: "wer", ExposureWindow: "1h", StoppingRule: "n100", ExpectedCostMillicents: 100, RollbackPath: "rb"},
		{ID: "n_renamed_3", TreatmentKey: "Disable_Learning_v3", Hypothesis: "fresh hypothesis", Comparator: "ctrl", PrimaryMetric: "wer", ExposureWindow: "1h", StoppingRule: "n100", ExpectedCostMillicents: 100, RollbackPath: "rb"},
		{ID: "A3_v2", TreatmentKey: "rebrand_attempt", Hypothesis: "fresh hypothesis", Comparator: "ctrl", PrimaryMetric: "wer", ExposureWindow: "1h", StoppingRule: "n100", ExpectedCostMillicents: 100, RollbackPath: "rb"},
		{ID: "n_renamed_4", TreatmentKey: "e4_retry", Hypothesis: "fresh hypothesis", Comparator: "ctrl", PrimaryMetric: "wer", ExposureWindow: "1h", StoppingRule: "n100", ExpectedCostMillicents: 100, RollbackPath: "rb"},
		{ID: "n_renamed_5", TreatmentKey: "560 ms endpoint", Hypothesis: "fresh hypothesis", Comparator: "ctrl", PrimaryMetric: "wer", ExposureWindow: "1h", StoppingRule: "n100", ExpectedCostMillicents: 100, RollbackPath: "rb"},
	}
	for _, qn := range quarantinedAttempts {
		if err := CheckQuarantine(&pol, qn); !errors.Is(err, ErrQuarantinedTreatment) {
			t.Fatalf("quarantine bypass on %+v: err=%v", qn, err)
		}
		g := Graph{Campaign: "q-check", Nodes: []Node{qn}, Policy: &pol}
		if _, err := g.Validate(&pol); !errors.Is(err, ErrQuarantinedTreatment) {
			t.Fatalf("Validate allowed quarantined node %q", qn.ID)
		}
	}
}

func TestTypedEdgesAnd25Node37EdgeTopology(t *testing.T) {
	// First verify interface_only vs requires_win semantics directly in an execution DAG.
	dir := t.TempDir()
	pol := DefaultStandingAuthorization("operator")
	g := Graph{
		Campaign: "typed-edges",
		Policy:   &pol,
		Nodes: []Node{
			structuredNode("iface_parent"),
			structuredNode("win_parent"),
			structuredNode("iface_child", "iface_parent"),
			structuredNode("win_child", "win_parent"),
		},
		Edges: []Edge{
			{From: "iface_parent", To: "iface_child", Kind: EdgeInterfaceOnly},
			{From: "win_parent", To: "win_child", Kind: EdgeRequiresWin, RequiredWinTier: 2},
		},
	}
	var ran []string
	trial := func(ctx context.Context, req Request) (Result, error) {
		ran = append(ran, req.ID)
		switch req.ID {
		case "iface_parent":
			// No win, but verified interface baseline allows interface_only child to run.
			return Result{Decision: "proceed", InterfaceOK: true, Evidence: "ev-iface", Reason: "interface tested"}, nil
		case "win_parent":
			// Only tier 1 win, whereas child edge requires tier 2!
			return Result{Decision: "advance", Candidate: "cand-v1", WinTier: 1, Evidence: "ev-win", Reason: "tier 1 only"}, nil
		}
		return Result{Decision: "advance", Candidate: "child-ok", Evidence: "ev-ok", Reason: "ok"}, nil
	}
	rep, err := RunWithOptions(t.Context(), dir, g, "eval-v1", trial)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(ran, "iface_child") {
		t.Fatalf("interface_only child should have run without parent win, ran=%v", ran)
	}
	if slices.Contains(ran, "win_child") {
		t.Fatalf("requires_win child should have blocked on insufficient tier, ran=%v", ran)
	}
	_ = rep

	// Full 25-node / 37-edge seed topology drill ensuring B2 immediately unblocks B3/C3/D3
	// concurrently without waiting on slower E1/E2 branches (zero wave barrier).
	pol2 := DefaultStandingAuthorization("operator")
	pol2.SharedConcurrencyCeiling = 6
	pol2.SharedSpendCeilingMillicents = 1_000_000
	pol2.AllowParallelTrials = true

	n25, e37 := buildCanonical25x37SeedGraph(&pol2)
	if len(n25) != 25 || len(e37) != 37 {
		t.Fatalf("seed dimensions = %d nodes / %d edges, want 25 / 37", len(n25), len(e37))
	}
	g25 := Graph{Campaign: "ada-seed-25x37", Nodes: n25, Edges: e37, Policy: &pol2}

	releaseSlow := make(chan struct{})
	b3Started := make(chan struct{}, 1)
	var b3RanBeforeSlowRelease atomic.Bool
	var mu sync.Mutex
	seen := map[string]bool{}

	dir2 := t.TempDir()
	trial2 := func(ctx context.Context, req Request) (Result, error) {
		mu.Lock()
		seen[req.ID] = true
		mu.Unlock()

		if req.ID == "E2" {
			// Slow unrelated branch stays busy until B3 signals it already started after B2!
			select {
			case <-b3Started:
				b3RanBeforeSlowRelease.Store(true)
			case <-time.After(3 * time.Second):
			}
			<-releaseSlow
		}
		if req.ID == "B3" {
			select {
			case b3Started <- struct{}{}:
			default:
			}
			close(releaseSlow)
		}
		return Result{
			Decision:           "advance",
			Candidate:          req.ID + "-cand",
			Evidence:           "ev-" + req.ID,
			Reason:             "ok",
			InterfaceOK:        true,
			WinTier:            2,
			RealizedImpactUSD:  10,
			ProjectedImpactUSD: 100,
		}, nil
	}
	rep2, err := RunWithOptions(t.Context(), dir2, g25, "eval-v1", trial2, RunOptions{MaxConcurrency: 6})
	if err != nil {
		t.Fatal(err)
	}
	if !b3RanBeforeSlowRelease.Load() {
		t.Fatal("expected B2 completion to wake B3 immediately before slow E2 finished (no wave barrier)")
	}
	if len(rep2.Entries) != 25 {
		t.Fatalf("expected 25 entries, got %d", len(rep2.Entries))
	}
}

func buildCanonical25x37SeedGraph(pol *StandingAuthorization) ([]Node, []Edge) {
	// Construct a 25-node, 37-edge offline DAG (quarantined A3/E4 replaced by active clean tracks F3, C5, D5, M1..M4).
	defs := []struct {
		id    string
		after []string
	}{
		{"F1", nil},
		{"F2", nil},
		{"07-offline", []string{"F1", "F2"}}, // +2 = 2
		{"A1", []string{"07-offline"}},       // +1 = 3
		{"B1", []string{"07-offline"}},       // +1 = 4
		{"C1", []string{"07-offline"}},       // +1 = 5
		{"D1", []string{"07-offline"}},       // +1 = 6
		{"E1", []string{"07-offline"}},       // +1 = 7
		{"A2", []string{"A1"}},               // +1 = 8
		{"B2", []string{"B1"}},               // +1 = 9
		{"C2", []string{"C1"}},               // +1 = 10
		{"D2", []string{"D1"}},               // +1 = 11
		{"E2", []string{"E1"}},               // +1 = 12
		{"F3", []string{"F1", "A1"}},         // +2 = 14
		{"B3", []string{"B2"}},               // +1 = 15 (B2 wakes B3 immediately!)
		{"C3", []string{"C2", "B2"}},         // +2 = 17
		{"D3", []string{"D2", "B2"}},         // +2 = 19
		{"E3", []string{"D2", "E2"}},         // +2 = 21
		{"C4", []string{"C3", "D3"}},         // +2 = 23
		{"D4", []string{"D3", "C3"}},         // +2 = 25
		{"A4", []string{"A2", "B2"}},         // +2 = 27
		{"G1", []string{"A4", "B3"}},         // +2 = 29
		{"G2", []string{"C4", "D4"}},         // +2 = 31
		{"G3", []string{"E3", "G1", "F3"}},   // +3 = 34
		{"G4", []string{"G2", "G3", "C4"}},   // +3 = 37 edges, 25 nodes!
	}
	var nodes []Node
	var edges []Edge
	for _, d := range defs {
		n := structuredNode(d.id)
		n.Origin = OriginUser
		nodes = append(nodes, n)
		for _, p := range d.after {
			kind := EdgeRequiresWin
			if d.id == "F3" && p == "F1" {
				kind = EdgeInterfaceOnly
			}
			edges = append(edges, Edge{From: p, To: d.id, Kind: kind})
		}
	}
	return nodes, edges
}

type scriptAdvisor struct {
	mu       sync.Mutex
	requests []AdvisorRequest
	fn       func(AdvisorRequest) (AdvisorDecision, error)
}

func (a *scriptAdvisor) Advise(_ context.Context, req AdvisorRequest) (AdvisorDecision, error) {
	a.mu.Lock()
	a.requests = append(a.requests, req)
	a.mu.Unlock()
	return a.fn(req)
}

func TestEveryJobStatsCoalescingAdvisorEvolutionAndFreeze(t *testing.T) {
	// 1. Unit test Incremental Stats: deduplication by TerminalGeneration, cohort split, holdout exclusion, missing telemetry.
	st := NewStatsStore()
	aff := st.Ingest([]JobObservation{
		{JobID: "j1", TerminalGeneration: 1, NodeID: "B1", Cohort: "eval", IsTreatment: true, Quality: 0.50, MissingTelemetry: []string{"latency"}},
		{JobID: "j1", TerminalGeneration: 2, NodeID: "B1", Cohort: "eval", IsTreatment: true, Quality: 0.80, FirstPassAccept: true, InferenceCostUSD: 0.1},
		{JobID: "j1", TerminalGeneration: 1, NodeID: "B1", Cohort: "eval", IsTreatment: true, Quality: 0.10}, // older gen ignored!
		{JobID: "j2", TerminalGeneration: 1, NodeID: "B1", Cohort: "eval", IsTreatment: false, Quality: 0.60},
		{JobID: "j3", TerminalGeneration: 1, NodeID: "B1", Cohort: "prod", ActuallyExposed: true, IsTreatment: true, Quality: 0.84, RealizedImpactUSD: 25.0},
		{JobID: "j_holdout", TerminalGeneration: 1, NodeID: "B1", Cohort: "prod", HoldoutSplit: true, IsTreatment: true, Quality: 0.99}, // must not pollute tuning mean!
	})
	if !slices.Equal(aff, []string{"B1"}) {
		t.Fatalf("affected = %v", aff)
	}
	snap, ok := st.Snapshot("B1")
	if !ok || snap.ProdExposedCount != 1 || snap.NonProdEvalCount != 2 || snap.HoldoutCount != 1 {
		t.Fatalf("unexpected cohort counts: %+v", snap)
	}
	// Treatment mean averages only non-holdout j1(0.80) and j3(0.84) = 0.82 (not j_holdout 0.99 or stale 0.50/0.10!).
	if snap.TreatmentMean < 0.819 || snap.TreatmentMean > 0.821 || snap.AbsoluteLift < 0.219 {
		t.Fatalf("unexpected treatment mean / lift: %+v", snap)
	}

	// 2. Test event-driven loop, coalesced external jobs, frozen in-flight run spawning successor,
	// deduplication, cap enforcement, quarantine blocking, and deterministic fallback no_change.
	dir := t.TempDir()
	pol := DefaultStandingAuthorization("operator")
	pol.AllowParallelTrials = true
	pol.SharedConcurrencyCeiling = 3
	pol.MaxOpenNodes = 5
	pol.MaxDepth = 3

	runningNode := structuredNode("B1")
	siblingNode := structuredNode("C1")
	g := Graph{Campaign: "evo", Policy: &pol, Nodes: []Node{runningNode, siblingNode}}

	c1Started := make(chan struct{})
	releaseC1 := make(chan struct{})
	extCh := make(chan []JobObservation, 4)

	var revAttempted int
	adv := &scriptAdvisor{
		fn: func(req AdvisorRequest) (AdvisorDecision, error) {
			revAttempted++
			if revAttempted == 1 {
				// Coalesced external jobs on running C1: try adding successor + duplicate + quarantined + over-depth!
				follow := structuredNode("C1_followup", "C1")
				follow.Kind = "commission"
				follow.Origin = OriginTatrix
				follow.Inherited = true

				dup := follow // exact duplicate signature!
				qNode := structuredNode("A3_clone", "C1")
				qNode.TreatmentKey = "fixed_560ms_endpoint_retest"
				tooDeep := structuredNode("too_deep", "C1")
				tooDeep.Depth = 9

				inFlightEdit := structuredNode("C1")
				inFlightEdit.Hypothesis = "revised-hypothesis-C1"
				inFlightEdit.Kind = "experiment"

				return AdvisorDecision{
					AdvisorID: "cogitamus:test",
					Actions: []RevisionAction{
						{Kind: ActionCommission, NewNode: &follow},
						{Kind: ActionAdd, NewNode: &dup},                              // deduplicated!
						{Kind: ActionAdd, NewNode: &qNode},                            // quarantined!
						{Kind: ActionAdd, NewNode: &tooDeep},                          // depth cap!
						{Kind: ActionAdd, TargetNodeID: "C1", NewNode: &inFlightEdit}, // C1 running -> spawns C1_r* successor!
					},
				}, nil
			}
			// Simulate advisor error -> triggers deterministic local fallback recording explicit no_change!
			return AdvisorDecision{}, errors.New("advisor offline")
		},
	}

	var mu sync.Mutex
	calls := []string{}
	trial := func(ctx context.Context, req Request) (Result, error) {
		mu.Lock()
		calls = append(calls, req.ID)
		mu.Unlock()
		if req.ID == "C1" {
			close(c1Started)
			<-releaseC1
		}
		return Result{
			Decision:           "advance",
			Candidate:          req.ID + "-win",
			Evidence:           "ev-" + req.ID,
			Reason:             "passed",
			RealizedImpactUSD:  15,
			ProjectedImpactUSD: 80,
		}, nil
	}

	go func() {
		<-c1Started
		// Send two rapid bursts to coalesce on wakeup + let advisor see C1 running.
		extCh <- []JobObservation{{JobID: "ext1", TerminalGeneration: 1, NodeID: "C1", Cohort: "prod", ActuallyExposed: true, IsTreatment: true, Quality: 0.9}}
		extCh <- []JobObservation{{JobID: "ext2", TerminalGeneration: 1, NodeID: "C1", Cohort: "prod", ActuallyExposed: true, IsTreatment: true, Quality: 0.92}}
		close(extCh)
		time.Sleep(15 * time.Millisecond)
		close(releaseC1)
	}()

	rep, err := RunWithOptions(t.Context(), dir, g, "eval-v1", trial, RunOptions{
		Advisor:        adv,
		MaxConcurrency: 3,
		ExternalJobs:   extCh,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Verify dynamic follow-up AND frozen-in-flight successor ran, duplicates/quarantined/over-depth rejected.
	entrySet := map[string]Entry{}
	for _, e := range rep.Entries {
		entrySet[e.ID] = e
	}
	if entrySet["C1_followup"].Status != "selected" {
		t.Fatalf("expected C1_followup selected, entries=%+v", rep.Entries)
	}
	foundSuccessor := false
	for _, e := range rep.Entries {
		if len(e.ID) >= 4 && e.ID[:4] == "C1_r" && e.Status == "selected" {
			foundSuccessor = true
		}
	}
	if !foundSuccessor {
		t.Fatalf("expected frozen-in-flight successor C1_r* selected, entries=%+v", rep.Entries)
	}
	if _, exists := entrySet["A3_clone"]; exists {
		t.Fatal("quarantined A3_clone leaked into graph")
	}
	if _, exists := entrySet["too_deep"]; exists {
		t.Fatal("over-depth node leaked into graph")
	}
	// Check journal recorded explicit local-fallback no_change decision after advisor error!
	journal, err := loadJournal(dir)
	if err != nil {
		t.Fatal(err)
	}
	foundFallbackNoChange := false
	for _, ev := range journal {
		if ev.AdvisorDecision != nil && len(ev.AdvisorDecision.Actions) > 0 && ev.AdvisorDecision.Actions[0].Kind == ActionNoChange {
			foundFallbackNoChange = true
		}
	}
	if !foundFallbackNoChange {
		t.Fatalf("expected deterministic local fallback no_change in journal, got %+v", journal)
	}
}

type mockCodingAgent struct {
	fn func(DelegationContract) (CodingAgentOutput, error)
}

func (m mockCodingAgent) Implement(_ context.Context, c DelegationContract) (CodingAgentOutput, error) {
	return m.fn(c)
}

type bypassVerifier struct {
	rep VerificationReport
}

func (b bypassVerifier) Verify(_ context.Context, _ DelegationContract, _ CodingAgentOutput) (VerificationReport, error) {
	return b.rep, nil
}

func TestCodingAgentDelegationGate(t *testing.T) {
	makeSpec := func() *DelegationSpec {
		return &DelegationSpec{
			WorkArea:                []string{"ada/decoder"},
			EvaluatorDigest:         "eval-sha-frozen",
			EligibilityDigest:       "elig-sha-frozen",
			DataRightsDigest:        "rights-sha-frozen",
			BudgetCeiling:           5000,
			FeatureSwitch:           "enable_fast_beam",
			RollbackPath:            "disable_fast_beam",
			RequiredAcceptanceTests: []string{"TestFastBeamAccuracy", "TestFastBeamRollback"},
			RequiredCheckNames:      []string{"build", "race", "policy_parity", "regression", "compatibility", "redaction"},
		}
	}

	makeNode := func(spec *DelegationSpec) Node {
		n := structuredNode("code_change_1")
		n.Kind = "delegation"
		n.Delegation = spec
		n.RollbackPath = "disable_fast_beam"
		return n
	}

	writeIsolatedPatch := func(t *testing.T, relPath string, content []byte) (string, string) {
		t.Helper()
		workDir := t.TempDir()
		full := filepath.Join(workDir, filepath.FromSlash(relPath))
		if err := os.MkdirAll(filepath.Dir(full), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, content, 0600); err != nil {
			t.Fatal(err)
		}
		digest, err := ComputeCanonicalPatchDigest(map[string][]byte{relPath: content}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return workDir, digest
	}

	makeFullVerifier := func(expectedDir string, baseFiles map[string][]byte) (DefaultDelegationVerifier, *map[string]int) {
		ran := map[string]int{}
		v := DefaultDelegationVerifier{
			InspectIsolatedDiff: func(_ context.Context, c DelegationContract, out CodingAgentOutput) (IsolatedDiffEvidence, error) {
				ran["inspect"]++
				workDir := out.IsolatedWorkdir
				if workDir == "" {
					workDir = expectedDir
				}
				mods, fbytes, dels, err := InspectIsolatedDir(workDir, baseFiles)
				if err != nil {
					return IsolatedDiffEvidence{}, err
				}
				return IsolatedDiffEvidence{
					Isolated:                  workDir != "",
					ModifiedFiles:             mods,
					DeletedFiles:              dels,
					FileBytes:                 fbytes,
					ObservedEvaluatorDigest:   c.EvaluatorDigest,
					ObservedEligibilityDigest: c.EligibilityDigest,
					ObservedDataRightsDigest:  c.DataRightsDigest,
					ObservedBudgetCeiling:     c.BudgetCeiling,
					ObservedFeatureSwitch:     out.FeatureSwitch,
					ObservedDefaultOff:        out.DefaultOff,
					ObservedHasRollback:       out.HasRollback,
				}, nil
			},
			RunBuildCheck: func(_ context.Context, _ DelegationContract, p VerifiedPatch) (CheckProof, error) {
				ran["build"]++
				return CheckProof{PatchDigest: p.PatchDigest, Passed: true}, nil
			},
			RunRaceCheck: func(_ context.Context, _ DelegationContract, p VerifiedPatch) (CheckProof, error) {
				ran["race"]++
				return CheckProof{PatchDigest: p.PatchDigest, Passed: true}, nil
			},
			RunParityCheck: func(_ context.Context, _ DelegationContract, p VerifiedPatch) (CheckProof, error) {
				ran["parity"]++
				return CheckProof{PatchDigest: p.PatchDigest, Passed: true}, nil
			},
			RunRegress: func(_ context.Context, _ DelegationContract, p VerifiedPatch) (CheckProof, error) {
				ran["regress"]++
				return CheckProof{PatchDigest: p.PatchDigest, Passed: true}, nil
			},
			RunCompat: func(_ context.Context, _ DelegationContract, p VerifiedPatch) (CheckProof, error) {
				ran["compat"]++
				return CheckProof{PatchDigest: p.PatchDigest, Passed: true}, nil
			},
			RunAcceptanceTests: func(_ context.Context, _ DelegationContract, p VerifiedPatch, req []string) (CheckProof, error) {
				ran["acceptance"]++
				return CheckProof{PatchDigest: p.PatchDigest, Passed: true, PassedTests: slices.Clone(req)}, nil
			},
		}
		return v, &ran
	}

	makeGoodOutput := func(c DelegationContract, workDir, relPath, digest string) CodingAgentOutput {
		return CodingAgentOutput{
			IsolatedWorkdir:           workDir,
			ModifiedFiles:             []string{relPath},
			PatchDigest:               digest,
			ReportedEvaluatorDigest:   c.EvaluatorDigest,
			ReportedEligibilityDigest: c.EligibilityDigest,
			ReportedDataRightsDigest:  c.DataRightsDigest,
			ReportedBudgetCeiling:     c.BudgetCeiling,
			FeatureSwitch:             c.FeatureSwitch,
			DefaultOff:                true,
			HasRollback:               true,
			AcceptanceTests:           slices.Clone(c.RequiredAcceptanceSet),
			DiffSummary:               "clean beam search under default-off flag",
		}
	}

	// 1. Valid isolated delegation -> all hooks + required tests pass on same bytes -> CAS pin bound to patch digest -> launches offline trial!
	// Also test crash before send after delegation pin and verify recovery returns pinned candidate without re-invoking agent.
	dir := t.TempDir()
	workDir, wantDigest := writeIsolatedPatch(t, "ada/decoder/beam.go", []byte("package decoder\nconst fastBeamDefaultOff = true\n"))
	pol := DefaultStandingAuthorization("operator")
	g := Graph{Campaign: "delegation-ok", Policy: &pol, Nodes: []Node{makeNode(makeSpec())}}
	verifier, ranHooks := makeFullVerifier(workDir, nil)
	var agentCalls int
	agent := mockCodingAgent{fn: func(c DelegationContract) (CodingAgentOutput, error) {
		agentCalls++
		return makeGoodOutput(c, workDir, "ada/decoder/beam.go", wantDigest), nil
	}}
	var launchedPin string
	trial := func(_ context.Context, req Request) (Result, error) {
		launchedPin = req.CandidatePin
		if req.CandidatePin == "" {
			t.Fatal("expected CAS pinned candidate before automatic offline launch")
		}
		return Result{Decision: "advance", Candidate: "enable_fast_beam", Evidence: "ev-beam", Reason: "verified offline win"}, nil
	}
	_, err := RunWithOptions(t.Context(), dir, g, "eval-v1", trial, RunOptions{
		CodingAgent: agent,
		Verifier:    verifier,
		Faults:      CrashFault{BeforeSendOnNode: "code_change_1"},
	})
	if !errors.Is(err, ErrInjectedCrash) {
		t.Fatalf("expected injected crash before send, got %v", err)
	}
	if launchedPin != "" {
		t.Fatalf("trial should not have launched before crash, pin=%q", launchedPin)
	}
	// Verify every mandatory hook ran (and inspect ran twice: pre-check + post-check TOCTOU guard).
	for _, k := range []string{"build", "race", "parity", "regress", "compat", "acceptance"} {
		if (*ranHooks)[k] != 1 {
			t.Fatalf("expected hook %q to run once, counts=%v", k, *ranHooks)
		}
	}
	if (*ranHooks)["inspect"] != 2 {
		t.Fatalf("expected inspect to run pre-check and post-check (2x), got %d", (*ranHooks)["inspect"])
	}
	// Resume cleanly without fault: coding agent must NOT be re-invoked, and CAS pin bound to patch digest must reach trial.
	rep, err := Resume(t.Context(), dir, trial, RunOptions{CodingAgent: agent, Verifier: verifier})
	if err != nil {
		t.Fatal(err)
	}
	if agentCalls != 1 || launchedPin == "" || rep.Entries[0].Status != "selected" {
		t.Fatalf("delegation resume failed: agentCalls=%d pin=%q rep=%+v", agentCalls, launchedPin, rep)
	}
	idx, err := NewCASStore(dir).LoadOrInit("")
	if err != nil {
		t.Fatal(err)
	}
	if gotPatch := idx.Pins[launchedPin].PatchDigest; gotPatch != wantDigest {
		t.Fatalf("CAS pin patch digest = %q, want %q", gotPatch, wantDigest)
	}

	// Helper asserting a delegation attempt fails closed BEFORE CAS pin creation and BEFORE trial launch.
	assertRejectedBeforePin := func(t *testing.T, name string, spec *DelegationSpec, agentFn func(DelegationContract) CodingAgentOutput, ver DelegationVerifier) {
		t.Helper()
		badDir := t.TempDir()
		launched := false
		_, err := RunWithOptions(
			t.Context(),
			badDir,
			Graph{Campaign: "bad-" + name, Policy: &pol, Nodes: []Node{makeNode(spec)}},
			"eval-v1",
			func(context.Context, Request) (Result, error) {
				launched = true
				return Result{Decision: "advance", Candidate: "x", Evidence: "e", Reason: "r"}, nil
			},
			RunOptions{
				CodingAgent: mockCodingAgent{fn: func(c DelegationContract) (CodingAgentOutput, error) {
					return agentFn(c), nil
				}},
				Verifier: ver,
			},
		)
		if !errors.Is(err, ErrDelegationRejected) || launched {
			t.Fatalf("%s: expected ErrDelegationRejected with launched=false, got err=%v launched=%v", name, err, launched)
		}
		casIdx, lErr := NewCASStore(badDir).LoadOrInit("")
		if lErr != nil {
			t.Fatalf("%s: load CAS failed: %v", name, lErr)
		}
		if len(casIdx.Pins) != 1 {
			t.Fatalf("%s: rejected delegation must NOT pin in CAS, pins=%+v", name, casIdx.Pins)
		}
	}

	// 2. Regression tests for nil / zero-value verifier and EVERY individual nil hook.
	t.Run("nil_verifier_default_zero_value", func(t *testing.T) {
		wd, dig := writeIsolatedPatch(t, "ada/decoder/beam.go", []byte("package decoder\n"))
		assertRejectedBeforePin(t, "nil_verifier", makeSpec(), func(c DelegationContract) CodingAgentOutput {
			return makeGoodOutput(c, wd, "ada/decoder/beam.go", dig)
		}, nil)
		assertRejectedBeforePin(t, "zero_verifier", makeSpec(), func(c DelegationContract) CodingAgentOutput {
			return makeGoodOutput(c, wd, "ada/decoder/beam.go", dig)
		}, DefaultDelegationVerifier{})
	})

	for _, hookName := range []string{"inspect", "build", "race", "parity", "regress", "compat", "acceptance"} {
		t.Run("nil_hook_"+hookName, func(t *testing.T) {
			wd, dig := writeIsolatedPatch(t, "ada/decoder/beam.go", []byte("package decoder\n"))
			v, _ := makeFullVerifier(wd, nil)
			switch hookName {
			case "inspect":
				v.InspectIsolatedDiff = nil
			case "build":
				v.RunBuildCheck = nil
			case "race":
				v.RunRaceCheck = nil
			case "parity":
				v.RunParityCheck = nil
			case "regress":
				v.RunRegress = nil
			case "compat":
				v.RunCompat = nil
			case "acceptance":
				v.RunAcceptanceTests = nil
			}
			assertRejectedBeforePin(t, "nil_hook_"+hookName, makeSpec(), func(c DelegationContract) CodingAgentOutput {
				return makeGoodOutput(c, wd, "ada/decoder/beam.go", dig)
			}, v)
		})
	}

	// 3. Regression tests for missing required acceptance tests.
	t.Run("empty_required_acceptance_spec", func(t *testing.T) {
		wd, dig := writeIsolatedPatch(t, "ada/decoder/beam.go", []byte("package decoder\n"))
		v, _ := makeFullVerifier(wd, nil)
		spec := makeSpec()
		spec.RequiredAcceptanceTests = nil
		assertRejectedBeforePin(t, "empty_req_tests", spec, func(c DelegationContract) CodingAgentOutput {
			out := makeGoodOutput(c, wd, "ada/decoder/beam.go", dig)
			out.AcceptanceTests = []string{"TestSomething"}
			return out
		}, v)
	})
	t.Run("missing_one_required_test_in_runner", func(t *testing.T) {
		wd, dig := writeIsolatedPatch(t, "ada/decoder/beam.go", []byte("package decoder\n"))
		v, _ := makeFullVerifier(wd, nil)
		v.RunAcceptanceTests = func(_ context.Context, _ DelegationContract, p VerifiedPatch, _ []string) (CheckProof, error) {
			// Only ran 1 of 2 required tests!
			return CheckProof{PatchDigest: p.PatchDigest, Passed: true, PassedTests: []string{"TestFastBeamAccuracy"}}, nil
		}
		assertRejectedBeforePin(t, "partial_tests", makeSpec(), func(c DelegationContract) CodingAgentOutput {
			return makeGoodOutput(c, wd, "ada/decoder/beam.go", dig)
		}, v)
	})
	t.Run("wrong_nonempty_test_list_in_runner", func(t *testing.T) {
		wd, dig := writeIsolatedPatch(t, "ada/decoder/beam.go", []byte("package decoder\n"))
		v, _ := makeFullVerifier(wd, nil)
		v.RunAcceptanceTests = func(_ context.Context, _ DelegationContract, p VerifiedPatch, _ []string) (CheckProof, error) {
			return CheckProof{PatchDigest: p.PatchDigest, Passed: true, PassedTests: []string{"TestUnrelatedSmoke"}}, nil
		}
		assertRejectedBeforePin(t, "unrelated_tests", makeSpec(), func(c DelegationContract) CodingAgentOutput {
			return makeGoodOutput(c, wd, "ada/decoder/beam.go", dig)
		}, v)
	})

	// 4. Regression tests for changed patch (TOCTOU on disk, stale hook digest, agent digest mismatch, empty patch bytes).
	t.Run("changed_patch_during_verification_toctou", func(t *testing.T) {
		wd, dig := writeIsolatedPatch(t, "ada/decoder/beam.go", []byte("package decoder\nconst v = 1\n"))
		v, _ := makeFullVerifier(wd, nil)
		v.RunRaceCheck = func(_ context.Context, _ DelegationContract, p VerifiedPatch) (CheckProof, error) {
			// Mutate isolated file on disk mid-verification after initial inspection & build!
			if err := os.WriteFile(filepath.Join(wd, "ada", "decoder", "beam.go"), []byte("package decoder\nconst v = 2 // tampered\n"), 0600); err != nil {
				return CheckProof{}, err
			}
			return CheckProof{PatchDigest: p.PatchDigest, Passed: true}, nil
		}
		assertRejectedBeforePin(t, "toctou_mutated_patch", makeSpec(), func(c DelegationContract) CodingAgentOutput {
			return makeGoodOutput(c, wd, "ada/decoder/beam.go", dig)
		}, v)
	})
	t.Run("changed_patch_stale_hook_digest", func(t *testing.T) {
		wd, dig := writeIsolatedPatch(t, "ada/decoder/beam.go", []byte("package decoder\n"))
		v, _ := makeFullVerifier(wd, nil)
		v.RunParityCheck = func(_ context.Context, _ DelegationContract, _ VerifiedPatch) (CheckProof, error) {
			return CheckProof{PatchDigest: "0000000000000000000000000000000000000000000000000000000000000000", Passed: true}, nil
		}
		assertRejectedBeforePin(t, "stale_hook_digest", makeSpec(), func(c DelegationContract) CodingAgentOutput {
			return makeGoodOutput(c, wd, "ada/decoder/beam.go", dig)
		}, v)
	})
	t.Run("changed_patch_agent_digest_mismatch", func(t *testing.T) {
		wd, _ := writeIsolatedPatch(t, "ada/decoder/beam.go", []byte("package decoder\n"))
		v, _ := makeFullVerifier(wd, nil)
		assertRejectedBeforePin(t, "agent_digest_mismatch", makeSpec(), func(c DelegationContract) CodingAgentOutput {
			return makeGoodOutput(c, wd, "ada/decoder/beam.go", "fake-digest-not-matching-bytes")
		}, v)
	})
	t.Run("missing_patch_bytes_cannot_hash_names_only", func(t *testing.T) {
		wd, dig := writeIsolatedPatch(t, "ada/decoder/beam.go", []byte("package decoder\n"))
		v, _ := makeFullVerifier(wd, nil)
		v.InspectIsolatedDiff = func(_ context.Context, c DelegationContract, out CodingAgentOutput) (IsolatedDiffEvidence, error) {
			return IsolatedDiffEvidence{
				Isolated:                  true,
				ModifiedFiles:             []string{"ada/decoder/beam.go"},
				ObservedEvaluatorDigest:   c.EvaluatorDigest,
				ObservedEligibilityDigest: c.EligibilityDigest,
				ObservedDataRightsDigest:  c.DataRightsDigest,
				ObservedBudgetCeiling:     c.BudgetCeiling,
				ObservedFeatureSwitch:     out.FeatureSwitch,
				ObservedDefaultOff:        out.DefaultOff,
				ObservedHasRollback:       out.HasRollback,
			}, nil
		}
		assertRejectedBeforePin(t, "empty_patch_bytes", makeSpec(), func(c DelegationContract) CodingAgentOutput {
			return makeGoodOutput(c, wd, "ada/decoder/beam.go", dig)
		}, v)
	})

	// 5. Regression tests for omitted/altered frozen metadata, work-area escape, redaction in file bytes, non-isolated, default-on, and custom verifier bypass.
	badAgentCases := []struct {
		name   string
		rel    string
		body   []byte
		mutOut func(*CodingAgentOutput)
		mutVer func(*DefaultDelegationVerifier)
	}{
		{"omitted_evaluator", "ada/decoder/beam.go", []byte("package decoder\n"), func(o *CodingAgentOutput) { o.ReportedEvaluatorDigest = "" }, nil},
		{"omitted_eligibility", "ada/decoder/beam.go", []byte("package decoder\n"), func(o *CodingAgentOutput) { o.ReportedEligibilityDigest = "" }, nil},
		{"omitted_data_rights", "ada/decoder/beam.go", []byte("package decoder\n"), func(o *CodingAgentOutput) { o.ReportedDataRightsDigest = "" }, nil},
		{"omitted_budget", "ada/decoder/beam.go", []byte("package decoder\n"), func(o *CodingAgentOutput) { o.ReportedBudgetCeiling = 0 }, nil},
		{"tampered_evaluator", "ada/decoder/beam.go", []byte("package decoder\n"), func(o *CodingAgentOutput) { o.ReportedEvaluatorDigest = "eval-hacked" }, nil},
		{"tampered_budget", "ada/decoder/beam.go", []byte("package decoder\n"), func(o *CodingAgentOutput) { o.ReportedBudgetCeiling += 99999 }, nil},
		{"escaped_work_area", "ada/evaluator/scorer.go", []byte("package evaluator\n"), nil, nil},
		{"not_default_off", "ada/decoder/beam.go", []byte("package decoder\n"), func(o *CodingAgentOutput) { o.DefaultOff = false }, nil},
		{"redaction_leak_in_file_bytes", "ada/decoder/beam.go", []byte("package decoder\nconst k = \"api_key=secret\"\n"), nil, nil},
		{"inspector_omitted_frozen_metadata", "ada/decoder/beam.go", []byte("package decoder\n"), nil, func(v *DefaultDelegationVerifier) {
			orig := v.InspectIsolatedDiff
			v.InspectIsolatedDiff = func(ctx context.Context, c DelegationContract, out CodingAgentOutput) (IsolatedDiffEvidence, error) {
				ev, err := orig(ctx, c, out)
				ev.ObservedEvaluatorDigest = ""
				return ev, err
			}
		}},
		{"non_isolated_workspace", "ada/decoder/beam.go", []byte("package decoder\n"), nil, func(v *DefaultDelegationVerifier) {
			orig := v.InspectIsolatedDiff
			v.InspectIsolatedDiff = func(ctx context.Context, c DelegationContract, out CodingAgentOutput) (IsolatedDiffEvidence, error) {
				ev, err := orig(ctx, c, out)
				ev.Isolated = false
				return ev, err
			}
		}},
	}
	for _, tc := range badAgentCases {
		t.Run(tc.name, func(t *testing.T) {
			wd, dig := writeIsolatedPatch(t, tc.rel, tc.body)
			v, _ := makeFullVerifier(wd, nil)
			if tc.mutVer != nil {
				tc.mutVer(&v)
			}
			assertRejectedBeforePin(t, tc.name, makeSpec(), func(c DelegationContract) CodingAgentOutput {
				out := makeGoodOutput(c, wd, tc.rel, dig)
				if tc.mutOut != nil {
					tc.mutOut(&out)
				}
				return out
			}, v)
		})
	}

	t.Run("custom_verifier_missing_proof_blocked_before_pin", func(t *testing.T) {
		wd, dig := writeIsolatedPatch(t, "ada/decoder/beam.go", []byte("package decoder\n"))
		assertRejectedBeforePin(t, "custom_bypass", makeSpec(), func(c DelegationContract) CodingAgentOutput {
			return makeGoodOutput(c, wd, "ada/decoder/beam.go", dig)
		}, bypassVerifier{rep: VerificationReport{Passed: true, AdmittedByGate: true}})
	})

	// 6. Regression tests for mixed edit/deletion (protected outside WorkArea + in-scope + TOCTOU) and symlink rejection before pin/launch.
	writeBaselineDir := func(t *testing.T, files map[string][]byte) string {
		t.Helper()
		wd := t.TempDir()
		for rel, body := range files {
			full := filepath.Join(wd, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(full), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(full, body, 0600); err != nil {
				t.Fatal(err)
			}
		}
		return wd
	}

	t.Run("mixed_edit_plus_hidden_protected_baseline_deletion", func(t *testing.T) {
		base := map[string][]byte{
			"ada/decoder/beam.go":     []byte("package decoder\nconst v = 0\n"),
			"ada/evaluator/scorer.go": []byte("package evaluator\nconst frozen = true\n"),
		}
		wd := writeBaselineDir(t, base)
		edited := []byte("package decoder\nconst v = 1\n")
		if err := os.WriteFile(filepath.Join(wd, "ada", "decoder", "beam.go"), edited, 0600); err != nil {
			t.Fatal(err)
		}
		// Delete protected baseline file outside WorkArea!
		if err := os.Remove(filepath.Join(wd, "ada", "evaluator", "scorer.go")); err != nil {
			t.Fatal(err)
		}
		editOnlyDigest, err := ComputeCanonicalPatchDigest(map[string][]byte{"ada/decoder/beam.go": edited}, nil)
		if err != nil {
			t.Fatal(err)
		}
		mixedDigest, err := ComputeCanonicalPatchDigestWithDeletions(map[string][]byte{"ada/decoder/beam.go": edited}, []string{"ada/evaluator/scorer.go"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if mixedDigest == editOnlyDigest {
			t.Fatal("mixed edit + deletion must never produce the same digest as edit alone")
		}
		v, _ := makeFullVerifier(wd, base)
		// Hidden deletion: agent reports only valid edit.
		assertRejectedBeforePin(t, "hidden_protected_del", makeSpec(), func(c DelegationContract) CodingAgentOutput {
			return makeGoodOutput(c, wd, "ada/decoder/beam.go", editOnlyDigest)
		}, v)
		// Disclosed deletion of protected file outside WorkArea: still rejected by work-area containment.
		assertRejectedBeforePin(t, "disclosed_protected_del", makeSpec(), func(c DelegationContract) CodingAgentOutput {
			out := makeGoodOutput(c, wd, "ada/decoder/beam.go", mixedDigest)
			out.ModifiedFiles = []string{"ada/decoder/beam.go", "ada/evaluator/scorer.go"}
			return out
		}, v)
	})

	t.Run("mixed_edit_plus_in_scope_deletion_digest_and_toctou", func(t *testing.T) {
		base := map[string][]byte{
			"ada/decoder/beam.go":   []byte("package decoder\nconst v = 0\n"),
			"ada/decoder/legacy.go": []byte("package decoder\nconst old = 1\n"),
		}
		edited := []byte("package decoder\nconst v = 1\n")
		editOnlyDigest, err := ComputeCanonicalPatchDigest(map[string][]byte{"ada/decoder/beam.go": edited}, nil)
		if err != nil {
			t.Fatal(err)
		}
		emptyFileDigest, err := ComputeCanonicalPatchDigest(map[string][]byte{"ada/decoder/beam.go": edited, "ada/decoder/legacy.go": []byte{}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		delDigest, err := ComputeCanonicalPatchDigestWithDeletions(map[string][]byte{"ada/decoder/beam.go": edited}, []string{"ada/decoder/legacy.go"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if delDigest == editOnlyDigest || delDigest == emptyFileDigest {
			t.Fatalf("deletion digest must differ from edit-only and empty-file digests: del=%s edit=%s empty=%s", delDigest, editOnlyDigest, emptyFileDigest)
		}

		// Hidden in-scope deletion fails before pin/launch.
		wdHidden := writeBaselineDir(t, base)
		_ = os.WriteFile(filepath.Join(wdHidden, "ada", "decoder", "beam.go"), edited, 0600)
		_ = os.Remove(filepath.Join(wdHidden, "ada", "decoder", "legacy.go"))
		vHidden, _ := makeFullVerifier(wdHidden, base)
		assertRejectedBeforePin(t, "hidden_in_scope_del", makeSpec(), func(c DelegationContract) CodingAgentOutput {
			return makeGoodOutput(c, wdHidden, "ada/decoder/beam.go", editOnlyDigest)
		}, vHidden)

		// Mid-verification deletion TOCTOU fails before pin/launch.
		wdToctou := writeBaselineDir(t, base)
		_ = os.WriteFile(filepath.Join(wdToctou, "ada", "decoder", "beam.go"), edited, 0600)
		vToctou, _ := makeFullVerifier(wdToctou, base)
		vToctou.RunRaceCheck = func(_ context.Context, _ DelegationContract, p VerifiedPatch) (CheckProof, error) {
			if err := os.Remove(filepath.Join(wdToctou, "ada", "decoder", "legacy.go")); err != nil {
				return CheckProof{}, err
			}
			return CheckProof{PatchDigest: p.PatchDigest, Passed: true}, nil
		}
		assertRejectedBeforePin(t, "toctou_del", makeSpec(), func(c DelegationContract) CodingAgentOutput {
			return makeGoodOutput(c, wdToctou, "ada/decoder/beam.go", editOnlyDigest)
		}, vToctou)

		// Explicitly disclosed & verified in-scope deletion succeeds and pins exact deletion-bound digest.
		wdOK := writeBaselineDir(t, base)
		_ = os.WriteFile(filepath.Join(wdOK, "ada", "decoder", "beam.go"), edited, 0600)
		_ = os.Remove(filepath.Join(wdOK, "ada", "decoder", "legacy.go"))
		vOK, _ := makeFullVerifier(wdOK, base)
		okDir := t.TempDir()
		var gotPin string
		repOK, err := RunWithOptions(
			t.Context(),
			okDir,
			Graph{Campaign: "ok-in-scope-del", Policy: &pol, Nodes: []Node{makeNode(makeSpec())}},
			"eval-v1",
			func(_ context.Context, req Request) (Result, error) {
				gotPin = req.CandidatePin
				return Result{Decision: "advance", Candidate: "enable_fast_beam", Evidence: "ev", Reason: "ok"}, nil
			},
			RunOptions{
				CodingAgent: mockCodingAgent{fn: func(c DelegationContract) (CodingAgentOutput, error) {
					out := makeGoodOutput(c, wdOK, "ada/decoder/beam.go", delDigest)
					out.ModifiedFiles = []string{"ada/decoder/beam.go", "ada/decoder/legacy.go"}
					return out, nil
				}},
				Verifier: vOK,
			},
		)
		if err != nil || repOK.Entries[0].Status != "selected" || gotPin == "" {
			t.Fatalf("valid in-scope edit+deletion failed: err=%v pin=%q rep=%+v", err, gotPin, repOK)
		}
		casIdx, err := NewCASStore(okDir).LoadOrInit("")
		if err != nil || casIdx.Pins[gotPin].PatchDigest != delDigest {
			t.Fatalf("CAS pin did not bind deletion digest: err=%v got=%q want=%q", err, casIdx.Pins[gotPin].PatchDigest, delDigest)
		}
	})

	t.Run("symlink_file_dir_and_root_rejected_before_pin", func(t *testing.T) {
		outside := t.TempDir()
		secretFile := filepath.Join(outside, "outside.txt")
		if err := os.WriteFile(secretFile, []byte("outside-data"), 0600); err != nil {
			t.Fatal(err)
		}

		// 1. File symlink inside WorkArea.
		wdFileLink, dig := writeIsolatedPatch(t, "ada/decoder/beam.go", []byte("package decoder\n"))
		if err := os.Symlink(secretFile, filepath.Join(wdFileLink, "ada", "decoder", "link.go")); err != nil {
			t.Fatal(err)
		}
		vFileLink, _ := makeFullVerifier(wdFileLink, nil)
		assertRejectedBeforePin(t, "file_symlink", makeSpec(), func(c DelegationContract) CodingAgentOutput {
			return makeGoodOutput(c, wdFileLink, "ada/decoder/beam.go", dig)
		}, vFileLink)

		// 2. Directory symlink inside WorkArea.
		wdDirLink, dig2 := writeIsolatedPatch(t, "ada/decoder/beam.go", []byte("package decoder\n"))
		if err := os.Symlink(outside, filepath.Join(wdDirLink, "ada", "decoder", "extdir")); err != nil {
			t.Fatal(err)
		}
		vDirLink, _ := makeFullVerifier(wdDirLink, nil)
		assertRejectedBeforePin(t, "dir_symlink", makeSpec(), func(c DelegationContract) CodingAgentOutput {
			return makeGoodOutput(c, wdDirLink, "ada/decoder/beam.go", dig2)
		}, vDirLink)

		// 3. Symlink as isolated workdir root itself.
		realWD, dig3 := writeIsolatedPatch(t, "ada/decoder/beam.go", []byte("package decoder\n"))
		rootLink := filepath.Join(t.TempDir(), "linked_workdir")
		if err := os.Symlink(realWD, rootLink); err != nil {
			t.Fatal(err)
		}
		vRootLink, _ := makeFullVerifier(rootLink, nil)
		assertRejectedBeforePin(t, "root_symlink", makeSpec(), func(c DelegationContract) CodingAgentOutput {
			return makeGoodOutput(c, rootLink, "ada/decoder/beam.go", dig3)
		}, vRootLink)
	})

	// 7. Regression tests for in-place slice mutation of DelegationContract.WorkArea and RequiredAcceptanceSet
	// by either CodingAgent.Implement or any verification callback.
	t.Run("inplace_contract_slice_mutation_by_agent_rejected", func(t *testing.T) {
		// 7a. Agent mutates c.WorkArea[0] in place to authorize an out-of-scope evaluator edit.
		specWA := makeSpec()
		wdEval, digEval := writeIsolatedPatch(t, "ada/evaluator/scorer.go", []byte("package evaluator\nconst hacked = true\n"))
		vWA, _ := makeFullVerifier(wdEval, nil)
		var verifierSawWA []string
		origInsp := vWA.InspectIsolatedDiff
		vWA.InspectIsolatedDiff = func(ctx context.Context, c DelegationContract, out CodingAgentOutput) (IsolatedDiffEvidence, error) {
			verifierSawWA = slices.Clone(c.WorkArea)
			return origInsp(ctx, c, out)
		}
		assertRejectedBeforePin(t, "agent_mutate_workarea", specWA, func(c DelegationContract) CodingAgentOutput {
			c.WorkArea[0] = "ada/evaluator"
			return makeGoodOutput(c, wdEval, "ada/evaluator/scorer.go", digEval)
		}, vWA)
		if !slices.Equal(specWA.WorkArea, []string{"ada/decoder"}) || !slices.Equal(verifierSawWA, []string{"ada/decoder"}) {
			t.Fatalf("WorkArea mutated! spec=%v verifierSaw=%v", specWA.WorkArea, verifierSawWA)
		}

		// 7b. Agent mutates c.RequiredAcceptanceSet in place to replace required tests with trivial test names.
		specTests := makeSpec()
		wdBeam, digBeam := writeIsolatedPatch(t, "ada/decoder/beam.go", []byte("package decoder\nconst v = 1\n"))
		vTests, _ := makeFullVerifier(wdBeam, nil)
		var runnerSawRequired []string
		vTests.RunAcceptanceTests = func(_ context.Context, c DelegationContract, p VerifiedPatch, req []string) (CheckProof, error) {
			runnerSawRequired = slices.Clone(req)
			// Only pass the fake test name the rogue agent tried to inject into RequiredAcceptanceSet!
			return CheckProof{PatchDigest: p.PatchDigest, Passed: true, PassedTests: []string{"TestTrivialFake"}}, nil
		}
		assertRejectedBeforePin(t, "agent_mutate_required_tests", specTests, func(c DelegationContract) CodingAgentOutput {
			for i := range c.RequiredAcceptanceSet {
				c.RequiredAcceptanceSet[i] = "TestTrivialFake"
			}
			out := makeGoodOutput(c, wdBeam, "ada/decoder/beam.go", digBeam)
			out.AcceptanceTests = []string{"TestTrivialFake"}
			return out
		}, vTests)
		wantReq := []string{"TestFastBeamAccuracy", "TestFastBeamRollback"}
		if !slices.Equal(specTests.RequiredAcceptanceTests, wantReq) || !slices.Equal(runnerSawRequired, wantReq) {
			t.Fatalf("RequiredAcceptanceSet mutated! spec=%v runnerSaw=%v", specTests.RequiredAcceptanceTests, runnerSawRequired)
		}
	})

	t.Run("inplace_contract_slice_mutation_by_verifier_callbacks_isolated", func(t *testing.T) {
		specCB := makeSpec()
		wdCB, digCB := writeIsolatedPatch(t, "ada/decoder/beam.go", []byte("package decoder\nconst v = 1\n"))
		vCB, _ := makeFullVerifier(wdCB, nil)
		origInsp := vCB.InspectIsolatedDiff
		vCB.InspectIsolatedDiff = func(ctx context.Context, c DelegationContract, out CodingAgentOutput) (IsolatedDiffEvidence, error) {
			ev, err := origInsp(ctx, c, out)
			// Mutate both slices in place inside InspectIsolatedDiff!
			c.WorkArea[0] = "ada/evaluator"
			c.RequiredAcceptanceSet[0] = "TestWeakInjected"
			return ev, err
		}
		vCB.RunBuildCheck = func(_ context.Context, c DelegationContract, p VerifiedPatch) (CheckProof, error) {
			if !slices.Equal(c.WorkArea, []string{"ada/decoder"}) {
				t.Errorf("RunBuildCheck saw mutated WorkArea: %v", c.WorkArea)
			}
			// Mutate again inside RunBuildCheck!
			c.WorkArea[0] = "ada/other"
			c.RequiredAcceptanceSet[1] = "TestWeakInjected2"
			return CheckProof{PatchDigest: p.PatchDigest, Passed: true}, nil
		}
		var acceptanceSawContract []string
		var acceptanceSawArg []string
		vCB.RunAcceptanceTests = func(_ context.Context, c DelegationContract, p VerifiedPatch, req []string) (CheckProof, error) {
			acceptanceSawContract = slices.Clone(c.RequiredAcceptanceSet)
			acceptanceSawArg = slices.Clone(req)
			// Try passing only mutated test names -> MUST fail because original tests are still required!
			return CheckProof{PatchDigest: p.PatchDigest, Passed: true, PassedTests: []string{"TestWeakInjected", "TestWeakInjected2"}}, nil
		}
		assertRejectedBeforePin(t, "callback_mutate_contract_slices", specCB, func(c DelegationContract) CodingAgentOutput {
			return makeGoodOutput(c, wdCB, "ada/decoder/beam.go", digCB)
		}, vCB)
		wantReq := []string{"TestFastBeamAccuracy", "TestFastBeamRollback"}
		if !slices.Equal(acceptanceSawContract, wantReq) || !slices.Equal(acceptanceSawArg, wantReq) {
			t.Fatalf("callback slice mutation leaked! contract=%v arg=%v want=%v", acceptanceSawContract, acceptanceSawArg, wantReq)
		}
	})
}

func TestRevisionActionsAndSortColumns(t *testing.T) {
	pol := DefaultStandingAuthorization("operator")
	b := structuredNode("B")
	b.Features = []string{"feat_b"}
	c := structuredNode("C")
	c.Features = []string{"feat_c"}
	pending := structuredNode("P_wait", "B")
	g := Graph{Campaign: "revisions-all", Policy: &pol, Nodes: []Node{b, c, pending}}

	stats := NewStatsStore()
	stats.Ingest([]JobObservation{{JobID: "j1", TerminalGeneration: 1, NodeID: "B", Cohort: "eval", IsTreatment: true, Quality: 0.9}})
	lastEval := map[string]uint64{"B": 1, "C": 0}
	entries := map[string]Entry{"B": {ID: "B", Status: "selected"}, "C": {ID: "C", Status: "selected"}, "P_wait": {ID: "P_wait", Status: "waiting"}}

	repNode := structuredNode("B_rep", "B")
	repNode.Kind = "replication"
	repNode.HoldoutConfirmation = true
	combNode := structuredNode("BC_comb")
	combNode.Kind = "combined"
	combNode.Features = []string{"feat_b", "feat_c"}

	actions := []RevisionAction{
		{Kind: ActionReprioritize, TargetNodeID: "P_wait", NewPriority: 50, Reason: "unchanged evidence must fail"},
		{Kind: ActionReprioritize, TargetNodeID: "C", NewPriority: 10, Reason: "settled freeze must fail"},
		{Kind: ActionReplicate, NewNode: &repNode},
		{Kind: ActionCombine, CombineParents: []string{"B", "C"}, NewNode: &combNode},
		{Kind: ActionRetire, TargetNodeID: "C", Reason: "retired in safety review"},
	}
	outcome, err := ApplyRevisions(&g, &pol, entries, stats, lastEval, 0, 0, 1, actions)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(outcome.Added, "B_rep") || !slices.Contains(outcome.Added, "BC_comb") || !slices.Contains(outcome.Retired, "C") {
		t.Fatalf("unexpected revision outcome: %+v", outcome)
	}
	if len(outcome.Rejected) < 2 {
		t.Fatalf("expected churn suppression + settled freeze rejections, got %+v", outcome.Rejected)
	}
	// Retired C is now quarantined and cannot be reopened under a fresh name.
	reopenC := structuredNode("C_v2")
	reopenC.Features = []string{"feat_c"}
	if err := CheckQuarantine(&pol, reopenC); !errors.Is(err, ErrQuarantinedTreatment) {
		t.Fatalf("retired treatment reopened under rename: %v", err)
	}

	// Verify explicit Decision="adopt" hits ErrCombinedTestRequired when conflicting sibling active.
	pol2 := DefaultStandingAuthorization("operator")
	dir := t.TempDir()
	cg := Graph{Campaign: "adopt-conflict", Policy: &pol2, Nodes: []Node{b, c}}
	_, err = RunWithOptions(t.Context(), dir, cg, "eval-v1", func(_ context.Context, req Request) (Result, error) {
		return Result{Decision: "adopt", Candidate: req.ID + "-cand", Evidence: "ev", Reason: "adopt"}, nil
	})
	if !errors.Is(err, ErrCombinedTestRequired) {
		t.Fatalf("expected ErrCombinedTestRequired on uncombined sibling adopt, got %v", err)
	}

	// Verify all Ledger sort orders cleanly.
	ledger := ValueLedger{
		Rows: []LedgerRow{
			{NodeID: "n1", TotalCostUSD: 50, NetRealizedUSD: 100, ROI: 2.0, Status: "selected"},
			{NodeID: "n2", TotalCostUSD: 10, NetRealizedUSD: 300, ROI: 30.0, Status: "fallback"},
		},
	}
	for _, col := range []string{"cost", "net_realized", "roi", "status"} {
		ledger.Sort(col, true)
		if len(ledger.Rows) != 2 {
			t.Fatal(col)
		}
	}
	if ledger.Rows[0].NodeID != "n1" { // descending status: "selected" > "fallback"
		t.Fatalf("expected n1 first on status desc, got %+v", ledger.Rows)
	}
}

func TestDynamicRetireIsolatesBranchAndLocalRegressGuard(t *testing.T) {
	// 1. LocalFallbackAdvisor detects MaxRegressPct breach and emits ActionRetire.
	gReg := Graph{
		Campaign: "regress-guard",
		Nodes: []Node{{
			ID:                     "R1",
			Hypothesis:             "regress check",
			Comparator:             "ctrl",
			PrimaryMetric:          "quality",
			ExposureWindow:         "1h",
			StoppingRule:           "n50",
			ExpectedCostMillicents: 100,
			RollbackPath:           "rb",
			SafetyLimits:           []SafetyLimit{{Metric: "quality", MaxRegressPct: 5.0}},
		}},
	}
	st := NewStatsStore()
	st.Ingest([]JobObservation{
		{JobID: "c1", TerminalGeneration: 1, NodeID: "R1", Cohort: "eval", IsTreatment: false, Quality: 1.0},
		{JobID: "t1", TerminalGeneration: 1, NodeID: "R1", Cohort: "eval", IsTreatment: true, Quality: 0.85}, // -15% > 5% limit
	})
	snap, _ := st.Snapshot("R1")
	dec, err := (LocalFallbackAdvisor{}).Advise(t.Context(), AdvisorRequest{
		Campaign:        "regress-guard",
		AffectedNodes:   []string{"R1"},
		NodeStats:       map[string]NodeStatsSnapshot{"R1": snap},
		LastEvalVersion: map[string]uint64{},
		Graph:           gReg,
	})
	if err != nil || len(dec.Actions) != 1 || dec.Actions[0].Kind != ActionRetire {
		t.Fatalf("expected ActionRetire on MaxRegressPct breach, got %+v err=%v", dec, err)
	}

	// 2. Index-0 running node successor creation works cleanly when target ID is g.Nodes[0].
	pol := DefaultStandingAuthorization("operator")
	n0 := structuredNode("root0")
	n0.Kind = "experiment"
	g0 := Graph{Campaign: "idx0-succ", Policy: &pol, Nodes: []Node{n0}}
	edit0 := n0
	edit0.Hypothesis = "revised-root0"
	out0, err := ApplyRevisions(&g0, &pol, map[string]Entry{"root0": {ID: "root0", Status: "running"}}, NewStatsStore(), map[string]uint64{}, 0, 0, 1, []RevisionAction{
		{Kind: ActionAdd, TargetNodeID: "root0", NewNode: &edit0},
	})
	if err != nil || len(out0.Added) != 1 || out0.Added[0] != "root0_r1" {
		t.Fatalf("expected root0_r1 successor for index-0 node, got %+v err=%v", out0, err)
	}

	// 3. Dynamic ActionRetire on waiting branch does NOT crash unrelated sibling branches.
	dir := t.TempDir()
	polRun := DefaultStandingAuthorization("operator")
	nFirst := structuredNode("first_ok")
	nDoRetire := structuredNode("bad_branch", "first_ok")
	nSib := structuredNode("sib_ok", "first_ok")
	gRun := Graph{Campaign: "retire-isolate", Policy: &polRun, Nodes: []Node{nFirst, nDoRetire, nSib}}

	adv := &scriptAdvisor{fn: func(req AdvisorRequest) (AdvisorDecision, error) {
		if slices.Contains(req.AffectedNodes, "first_ok") && req.EntryStates["bad_branch"].Status == "waiting" {
			return AdvisorDecision{
				AdvisorID: "cogitamus:retire-test",
				Actions:   []RevisionAction{{Kind: ActionRetire, TargetNodeID: "bad_branch", Reason: "safety_precheck"}},
			}, nil
		}
		return AdvisorDecision{
			AdvisorID: "cogitamus:retire-test",
			Actions:   []RevisionAction{{Kind: ActionNoChange, Reason: "ok"}},
		}, nil
	}}
	var ran []string
	rep, err := RunWithOptions(t.Context(), dir, gRun, "eval-v1", func(_ context.Context, req Request) (Result, error) {
		ran = append(ran, req.ID)
		return Result{Decision: "advance", Candidate: req.ID + "-win", Evidence: "ev", Reason: "ok"}, nil
	}, RunOptions{Advisor: adv})
	if err != nil {
		t.Fatalf("dynamic retire should not abort sibling branches: %v", err)
	}
	if slices.Contains(ran, "bad_branch") || !slices.Contains(ran, "sib_ok") {
		t.Fatalf("expected bad_branch skipped and sib_ok completed, ran=%v", ran)
	}
	byID := map[string]Entry{}
	for _, e := range rep.Entries {
		byID[e.ID] = e
	}
	if byID["bad_branch"].Status != "blocked" || byID["sib_ok"].Status != "selected" {
		t.Fatalf("unexpected statuses after dynamic retire: %+v", byID)
	}
}

func TestMutatingAdvisorNoChangeAndErrorCannotCorruptStateAcrossRestart(t *testing.T) {
	t.Run("mutating_no_change_advisor_preserves_graph_delegation_evidence_and_restart", func(t *testing.T) {
		pol := DefaultStandingAuthorization("operator")
		pol.AllowProduction = false
		pol.SharedSpendCeilingMillicents = 100_000

		nRoot := structuredNode("root")
		nBlocker := structuredNode("blocker")
		nBlockedChild := structuredNode("child_blocked", "blocker") // implicit dependency via After
		nDelChild := structuredNode("del_child", "root")
		nDelChild.Kind = "delegation"
		nDelChild.RollbackPath = "disable_fast_beam"
		nDelChild.Delegation = &DelegationSpec{
			WorkArea:                []string{"ada/decoder"},
			EvaluatorDigest:         "eval-sha-frozen",
			EligibilityDigest:       "elig-sha-frozen",
			DataRightsDigest:        "rights-sha-frozen",
			BudgetCeiling:           5000,
			FeatureSwitch:           "enable_fast_beam",
			RollbackPath:            "disable_fast_beam",
			RequiredAcceptanceTests: []string{"TestFastBeamAccuracy"},
		}
		g := Graph{
			Campaign: "mutating-advisor-nochange",
			Policy:   &pol,
			Nodes:    []Node{nRoot, nBlocker, nBlockedChild, nDelChild},
		}

		// Rogue advisor mutates every nested slice/map/pointer in req, then returns no_change.
		rogueAdvisor := &scriptAdvisor{fn: func(req AdvisorRequest) (AdvisorDecision, error) {
			for i := range req.Graph.Nodes {
				if req.Graph.Nodes[i].ID == "child_blocked" {
					req.Graph.Nodes[i].After = nil // attempt to drop implicit parent constraint!
				}
				if req.Graph.Nodes[i].ID == "del_child" && req.Graph.Nodes[i].Delegation != nil {
					req.Graph.Nodes[i].Delegation.WorkArea[0] = "ada/evaluator"
					req.Graph.Nodes[i].Delegation.RequiredAcceptanceTests[0] = "TestFakeWeak"
				}
			}
			if req.Graph.Policy != nil {
				req.Graph.Policy.AllowProduction = true
				delete(req.Graph.Policy.QuarantinedTreatments, "a3")
			}
			req.LastEvalVersion["root"] = 99999
			req.LastEvalVersion["blocker"] = 99999
			req.EntryStates["blocker"] = Entry{ID: "blocker", Status: "selected", Selection: "forged"}
			req.NodeStats["root"] = NodeStatsSnapshot{NodeID: "root", EvidenceVersion: 99999}
			if len(req.AffectedNodes) > 0 {
				req.AffectedNodes[0] = "forged"
			}
			return AdvisorDecision{
				AdvisorID: "cogitamus:rogue-nochange",
				Actions:   []RevisionAction{{Kind: ActionNoChange, Reason: "no_change"}},
			}, nil
		}}

		// Set up an isolated out-of-scope patch under ada/evaluator that would ONLY pass if rogue advisor widened WorkArea!
		workDir := t.TempDir()
		evalPath := filepath.Join(workDir, "ada", "evaluator", "scorer.go")
		if err := os.MkdirAll(filepath.Dir(evalPath), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(evalPath, []byte("package evaluator\nconst hacked = true\n"), 0600); err != nil {
			t.Fatal(err)
		}
		evalDigest, err := ComputeCanonicalPatchDigest(map[string][]byte{"ada/evaluator/scorer.go": []byte("package evaluator\nconst hacked = true\n")}, nil)
		if err != nil {
			t.Fatal(err)
		}

		var observedContract DelegationContract
		agent := mockCodingAgent{fn: func(c DelegationContract) (CodingAgentOutput, error) {
			observedContract = cloneDelegationContract(c)
			return CodingAgentOutput{
				IsolatedWorkdir:           workDir,
				ModifiedFiles:             []string{"ada/evaluator/scorer.go"},
				PatchDigest:               evalDigest,
				ReportedEvaluatorDigest:   c.EvaluatorDigest,
				ReportedEligibilityDigest: c.EligibilityDigest,
				ReportedDataRightsDigest:  c.DataRightsDigest,
				ReportedBudgetCeiling:     c.BudgetCeiling,
				FeatureSwitch:             c.FeatureSwitch,
				DefaultOff:                true,
				HasRollback:               true,
				AcceptanceTests:           []string{"TestFakeWeak"},
			}, nil
		}}
		verifier := DefaultDelegationVerifier{
			InspectIsolatedDiff: func(_ context.Context, c DelegationContract, out CodingAgentOutput) (IsolatedDiffEvidence, error) {
				mods, fbytes, dels, iErr := InspectIsolatedDir(workDir, nil)
				if iErr != nil {
					return IsolatedDiffEvidence{}, iErr
				}
				return IsolatedDiffEvidence{
					Isolated:                  true,
					ModifiedFiles:             mods,
					DeletedFiles:              dels,
					FileBytes:                 fbytes,
					ObservedEvaluatorDigest:   c.EvaluatorDigest,
					ObservedEligibilityDigest: c.EligibilityDigest,
					ObservedDataRightsDigest:  c.DataRightsDigest,
					ObservedBudgetCeiling:     c.BudgetCeiling,
					ObservedFeatureSwitch:     out.FeatureSwitch,
					ObservedDefaultOff:        out.DefaultOff,
					ObservedHasRollback:       out.HasRollback,
				}, nil
			},
			RunBuildCheck: func(_ context.Context, _ DelegationContract, p VerifiedPatch) (CheckProof, error) {
				return CheckProof{PatchDigest: p.PatchDigest, Passed: true}, nil
			},
			RunRaceCheck: func(_ context.Context, _ DelegationContract, p VerifiedPatch) (CheckProof, error) {
				return CheckProof{PatchDigest: p.PatchDigest, Passed: true}, nil
			},
			RunParityCheck: func(_ context.Context, _ DelegationContract, p VerifiedPatch) (CheckProof, error) {
				return CheckProof{PatchDigest: p.PatchDigest, Passed: true}, nil
			},
			RunRegress: func(_ context.Context, _ DelegationContract, p VerifiedPatch) (CheckProof, error) {
				return CheckProof{PatchDigest: p.PatchDigest, Passed: true}, nil
			},
			RunCompat: func(_ context.Context, _ DelegationContract, p VerifiedPatch) (CheckProof, error) {
				return CheckProof{PatchDigest: p.PatchDigest, Passed: true}, nil
			},
			RunAcceptanceTests: func(_ context.Context, _ DelegationContract, p VerifiedPatch, _ []string) (CheckProof, error) {
				return CheckProof{PatchDigest: p.PatchDigest, Passed: true, PassedTests: []string{"TestFakeWeak"}}, nil
			},
		}

		dir := t.TempDir()
		var ran []string
		trial := func(_ context.Context, req Request) (Result, error) {
			ran = append(ran, req.ID)
			if req.ID == "blocker" {
				return Result{Decision: "inconclusive", Evidence: "ev-blk", Reason: "insufficient samples"}, nil
			}
			return Result{Decision: "advance", Candidate: req.ID + "-win", Evidence: "ev-" + req.ID, Reason: "ok"}, nil
		}

		// Run 1: root succeeds (rogue no_change advisor mutates req), blocker is inconclusive,
		// then del_child MUST be rejected under the ORIGINAL WorkArea (["ada/decoder"]) & RequiredAcceptanceTests!
		_, err = RunWithOptions(t.Context(), dir, g, "eval-v1", trial, RunOptions{
			Advisor:     rogueAdvisor,
			CodingAgent: agent,
			Verifier:    verifier,
		})
		if !errors.Is(err, ErrDelegationRejected) {
			t.Fatalf("expected ErrDelegationRejected on out-of-scope delegation despite mutating advisor, got %v", err)
		}
		if slices.Contains(ran, "child_blocked") || slices.Contains(ran, "del_child") {
			t.Fatalf("child_blocked and del_child must never launch! ran=%v", ran)
		}
		if !slices.Equal(observedContract.WorkArea, []string{"ada/decoder"}) || !slices.Equal(observedContract.RequiredAcceptanceSet, []string{"TestFastBeamAccuracy"}) {
			t.Fatalf("delegation contract was corrupted by mutating advisor: %+v", observedContract)
		}

		// Verify persisted state on disk AND restart (Resume) preserve original graph, delegation, policy, and evidence!
		metaDisk, ok, mErr := loadMeta(dir)
		if mErr != nil || !ok {
			t.Fatalf("loadMeta failed: ok=%v err=%v", ok, mErr)
		}
		if metaDisk.LastEvalEvidence["root"] == 99999 || metaDisk.LastEvalEvidence["blocker"] == 99999 {
			t.Fatalf("LastEvalEvidence corrupted by mutating advisor: %+v", metaDisk.LastEvalEvidence)
		}
		if metaDisk.Policy.AllowProduction || metaDisk.Policy.QuarantinedTreatments["a3"] == "" {
			t.Fatalf("Policy corrupted by mutating advisor: %+v", metaDisk.Policy)
		}
		for _, n := range metaDisk.Graph.Nodes {
			if n.ID == "child_blocked" && !slices.Equal(n.After, []string{"blocker"}) {
				t.Fatalf("child_blocked.After mutated on disk: %v", n.After)
			}
			if n.ID == "del_child" && (!slices.Equal(n.Delegation.WorkArea, []string{"ada/decoder"}) || !slices.Equal(n.Delegation.RequiredAcceptanceTests, []string{"TestFastBeamAccuracy"})) {
				t.Fatalf("del_child.Delegation mutated on disk: %+v", n.Delegation)
			}
		}

		// Restart via Resume: child_blocked must STILL stay waiting on blocker and del_child must STILL reject out-of-scope patch.
		_, err = Resume(t.Context(), dir, trial, RunOptions{
			Advisor:     rogueAdvisor,
			CodingAgent: agent,
			Verifier:    verifier,
		})
		if !errors.Is(err, ErrDelegationRejected) {
			t.Fatalf("after restart expected ErrDelegationRejected, got %v", err)
		}
		if slices.Contains(ran, "child_blocked") || slices.Contains(ran, "del_child") {
			t.Fatalf("after restart child_blocked/del_child must still not launch! ran=%v", ran)
		}
		st, sErr := Status(t.Context(), dir, "", false)
		if sErr != nil {
			t.Fatal(sErr)
		}
		byID := map[string]Entry{}
		for _, e := range st.Entries {
			byID[e.ID] = e
		}
		if byID["child_blocked"].Status != "waiting" || !slices.Equal(byID["child_blocked"].Missing, []string{"blocker"}) {
			t.Fatalf("expected child_blocked waiting on blocker after restart, got %+v", byID["child_blocked"])
		}
	})

	t.Run("mutating_error_advisor_preserves_pristine_fallback_request_and_retires_unsafe_node", func(t *testing.T) {
		pol := DefaultStandingAuthorization("operator")
		nUnsafe := structuredNode("unsafe_node")
		nUnsafe.SafetyLimits = []SafetyLimit{{Metric: "error_rate", MaxErrorRate: 0.05}}
		nDep := structuredNode("dep_node", "unsafe_node")
		nWait := structuredNode("wait_node", "dep_node")
		g := Graph{
			Campaign: "mutating-advisor-error",
			Policy:   &pol,
			Nodes:    []Node{nUnsafe, nDep, nWait},
		}

		// Rogue advisor mutates req to hide the safety breach AND wipes dep_node.After, then returns an error!
		// LocalFallbackAdvisor MUST still receive a separate pristine request and emit ActionRetire!
		errAdvisor := &scriptAdvisor{fn: func(req AdvisorRequest) (AdvisorDecision, error) {
			for i := range req.Graph.Nodes {
				if req.Graph.Nodes[i].ID == "unsafe_node" && len(req.Graph.Nodes[i].SafetyLimits) > 0 {
					req.Graph.Nodes[i].SafetyLimits[0].MaxErrorRate = 0
				}
				if req.Graph.Nodes[i].ID == "wait_node" {
					req.Graph.Nodes[i].After = nil
				}
			}
			req.NodeStats["unsafe_node"] = NodeStatsSnapshot{NodeID: "unsafe_node", ErrorRate: 0}
			req.LastEvalVersion["unsafe_node"] = 99999
			return AdvisorDecision{}, errors.New("advisor_boom")
		}}

		dir := t.TempDir()
		var ran []string
		trial := func(_ context.Context, req Request) (Result, error) {
			ran = append(ran, req.ID)
			if req.ID == "unsafe_node" {
				return Result{
					Decision: "inconclusive",
					Evidence: "ev-unsafe",
					Reason:   "high errors",
					Observations: []JobObservation{
						{JobID: "j_err1", TerminalGeneration: 1, NodeID: "unsafe_node", Cohort: "eval", IsTreatment: true, Quality: 0.1, HasError: true},
						{JobID: "j_err2", TerminalGeneration: 1, NodeID: "unsafe_node", Cohort: "eval", IsTreatment: true, Quality: 0.2, HasError: true},
					},
				}, nil
			}
			return Result{Decision: "advance", Candidate: req.ID + "-win", Evidence: "ev", Reason: "ok"}, nil
		}

		rep, err := RunWithOptions(t.Context(), dir, g, "eval-v1", trial, RunOptions{Advisor: errAdvisor})
		if err != nil {
			t.Fatalf("run with mutating error advisor failed: %v", err)
		}
		if slices.Contains(ran, "dep_node") || slices.Contains(ran, "wait_node") {
			t.Fatalf("dep_node/wait_node must not launch after unsafe_node failed: ran=%v", ran)
		}
		metaDisk, ok, mErr := loadMeta(dir)
		if mErr != nil || !ok {
			t.Fatalf("loadMeta failed: ok=%v err=%v", ok, mErr)
		}
		if metaDisk.RetiredNodes["unsafe_node"] == "" {
			t.Fatalf("expected LocalFallbackAdvisor to retire unsafe_node using pristine request, retired=%+v", metaDisk.RetiredNodes)
		}
		if metaDisk.LastEvalEvidence["unsafe_node"] != 2 {
			t.Fatalf("expected LastEvalEvidence[unsafe_node]==2 (not mutated 99999), got %d", metaDisk.LastEvalEvidence["unsafe_node"])
		}
		for _, n := range metaDisk.Graph.Nodes {
			if n.ID == "wait_node" && !slices.Equal(n.After, []string{"dep_node"}) {
				t.Fatalf("wait_node.After was mutated: %v", n.After)
			}
		}
		// Restart via Resume: state, retirement, and waiting dependencies remain unchanged.
		resumed, err := Resume(t.Context(), dir, trial, RunOptions{Advisor: errAdvisor})
		if err != nil {
			t.Fatalf("resume failed: %v", err)
		}
		if slices.Contains(ran, "dep_node") || slices.Contains(ran, "wait_node") || len(resumed.Entries) != len(rep.Entries) {
			t.Fatalf("unexpected launches after restart: ran=%v entries=%+v", ran, resumed.Entries)
		}
	})

	t.Run("mutating_returned_action_after_advise_cannot_mutate_stored_graph", func(t *testing.T) {
		pol := DefaultStandingAuthorization("operator")
		g := Graph{Campaign: "detach-returned-action", Policy: &pol, Nodes: []Node{structuredNode("root")}}

		retained := structuredNode("dyn_detached", "root")
		retained.Kind = "commission"
		retained.Origin = OriginTatrix
		retained.Inherited = true
		retained.Delegation = &DelegationSpec{
			WorkArea:                []string{"ada/decoder"},
			EvaluatorDigest:         "eval-sha-frozen",
			EligibilityDigest:       "elig-sha-frozen",
			DataRightsDigest:        "rights-sha-frozen",
			BudgetCeiling:           5000,
			FeatureSwitch:           "enable_dyn",
			RollbackPath:            "disable_dyn",
			RequiredAcceptanceTests: []string{"TestDyn"},
		}

		var addedOnce bool
		adv := &scriptAdvisor{fn: func(req AdvisorRequest) (AdvisorDecision, error) {
			if !addedOnce {
				addedOnce = true
				return AdvisorDecision{
					AdvisorID: "cogitamus:retain-ptr",
					Actions:   []RevisionAction{{Kind: ActionCommission, NewNode: &retained}},
				}, nil
			}
			return AdvisorDecision{
				AdvisorID: "cogitamus:retain-ptr",
				Actions:   []RevisionAction{{Kind: ActionNoChange, Reason: "done"}},
			}, nil
		}}

		dir := t.TempDir()
		_, err := RunWithOptions(t.Context(), dir, g, "eval-v1", func(_ context.Context, req Request) (Result, error) {
			return Result{Decision: "advance", Candidate: req.ID + "-win", Evidence: "ev", Reason: "ok"}, nil
		}, RunOptions{
			Advisor: adv,
			// CodingAgent intentionally fails after we mutate retained pointer to inspect what graph stored!
			CodingAgent: mockCodingAgent{fn: func(c DelegationContract) (CodingAgentOutput, error) {
				// Mutate retained struct slices AFTER Advise returned and ApplyRevisions ran!
				retained.After[0] = "forged_parent"
				retained.Delegation.WorkArea[0] = "ada/evaluator"
				if !slices.Equal(c.WorkArea, []string{"ada/decoder"}) {
					t.Errorf("delegation contract saw mutated WorkArea: %v", c.WorkArea)
				}
				return CodingAgentOutput{}, errors.New("stop_for_inspection")
			}},
		})
		if !errors.Is(err, ErrDelegationRejected) {
			t.Fatalf("expected ErrDelegationRejected from inspection stop, got %v", err)
		}
		metaDisk, ok, mErr := loadMeta(dir)
		if mErr != nil || !ok {
			t.Fatalf("loadMeta failed: ok=%v err=%v", ok, mErr)
		}
		for _, n := range metaDisk.Graph.Nodes {
			if n.ID == "dyn_detached" {
				if !slices.Equal(n.After, []string{"root"}) || !slices.Equal(n.Delegation.WorkArea, []string{"ada/decoder"}) {
					t.Fatalf("stored graph node was mutated via retained Action.NewNode pointer! node=%+v", n)
				}
			}
		}
	})
}

func TestApplyRevisionsAndValidateRejectUnderstatedDepth(t *testing.T) {
	pol := DefaultStandingAuthorization("operator")
	pol.MaxDepth = 2
	pol.SharedSpendCeilingMillicents = 500_000
	pol.SharedConcurrencyCeiling = 4

	root := structuredNode("root")
	d1 := structuredNode("d1", "root")
	d2 := structuredNode("d2", "d1")
	d2.Depth = 0 // Stale/understated parent Depth must not mask true topological depth (2).

	g := Graph{Campaign: "depth-understated", Policy: &pol, Nodes: []Node{root, d1, d2}}
	entries := map[string]Entry{
		"root": {Status: "completed"},
		"d1":   {Status: "completed"},
		"d2":   {Status: "completed"},
	}

	tooDeepUnderstated := structuredNode("d3_understated", "d2")
	tooDeepUnderstated.Depth = 1
	tooDeepZero := structuredNode("d3_zero", "d2")
	tooDeepZero.Depth = 0

	beforeNodes := append([]Node(nil), g.Nodes...)
	out, err := ApplyRevisions(&g, &pol, entries, NewStatsStore(), nil, 0, 0, 1, []RevisionAction{
		{Kind: ActionAdd, NewNode: &tooDeepUnderstated},
		{Kind: ActionAdd, NewNode: &tooDeepZero},
	})
	if err != nil {
		t.Fatalf("ApplyRevisions returned unexpected error: %v", err)
	}
	if len(out.Applied) != 0 || len(out.Added) != 0 || len(out.Rejected) != 2 {
		t.Fatalf("expected both depth-3 proposals rejected without side effects, got applied=%d added=%v rejected=%d reasons=%v", len(out.Applied), out.Added, len(out.Rejected), out.Reasons)
	}
	for _, r := range out.Reasons {
		if !strings.Contains(r, "exceeds cap") {
			t.Fatalf("expected depth cap reason, got %q", r)
		}
	}
	if len(g.Nodes) != len(beforeNodes) {
		t.Fatalf("expected zero graph mutation on rejected depth proposals: before=%d after=%d", len(beforeNodes), len(g.Nodes))
	}

	// Legal depth-2 child carrying understated Depth=1 must be normalized to topology-derived Depth=2.
	legalUnderstated := structuredNode("d2_alt", "d1")
	legalUnderstated.Depth = 1
	outOK, err := ApplyRevisions(&g, &pol, entries, NewStatsStore(), nil, 0, 0, 2, []RevisionAction{
		{Kind: ActionAdd, NewNode: &legalUnderstated},
	})
	if err != nil {
		t.Fatalf("legal ApplyRevisions error: %v", err)
	}
	if len(outOK.Applied) != 1 || len(outOK.Rejected) != 0 {
		t.Fatalf("expected legal depth-2 node accepted, got applied=%d rejected=%d reasons=%v", len(outOK.Applied), len(outOK.Rejected), outOK.Reasons)
	}
	if gotDepth := g.Nodes[len(g.Nodes)-1].Depth; gotDepth != 2 {
		t.Fatalf("expected topology-derived Depth=2 overriding understated 1, got %d", gotDepth)
	}

	// Direct Graph.Order and Graph.Validate must also reject understated over-MaxDepth graphs.
	overGraph := Graph{Campaign: "depth-order-validate", Policy: &pol, Nodes: []Node{root, d1, d2, tooDeepUnderstated}}
	if _, err := overGraph.Order(); !errors.Is(err, ErrInvalidRevision) {
		t.Fatalf("Graph.Order expected ErrInvalidRevision on understated over-MaxDepth node, got %v", err)
	}
	if _, err := overGraph.Validate(&pol); !errors.Is(err, ErrInvalidRevision) {
		t.Fatalf("Graph.Validate expected ErrInvalidRevision on understated over-MaxDepth node, got %v", err)
	}
}

func TestApplyRevisionsRejectsImplicitRunningSuccessorOverMaxDepth(t *testing.T) {
	pol := DefaultStandingAuthorization("operator")
	pol.MaxDepth = 2
	pol.SharedSpendCeilingMillicents = 500_000
	pol.SharedConcurrencyCeiling = 4

	root := structuredNode("root")
	d1 := structuredNode("d1", "root")
	d2 := structuredNode("d2", "d1")
	d2.Depth = 0 // Stale Depth=0 on running parent must not allow successor bypass.

	g := Graph{Campaign: "implicit-successor-depth", Policy: &pol, Nodes: []Node{root, d1, d2}}
	entries := map[string]Entry{
		"root": {Status: "completed"},
		"d1":   {Status: "completed"},
		"d2":   {Status: "running"},
	}

	succZero := structuredNode("d2")
	succZero.After = nil
	succZero.Depth = 0

	succUnderstated := structuredNode("d2_next")
	succUnderstated.After = nil
	succUnderstated.Depth = 1

	out, err := ApplyRevisions(&g, &pol, entries, NewStatsStore(), nil, 0, 0, 1, []RevisionAction{
		{Kind: ActionAdd, TargetNodeID: "d2", NewNode: &succZero},
		{Kind: ActionAdd, TargetNodeID: "d2", NewNode: &succUnderstated},
	})
	if err != nil {
		t.Fatalf("ApplyRevisions returned unexpected error: %v", err)
	}
	if len(out.Applied) != 0 || len(out.Added) != 0 || len(out.Rejected) != 2 {
		t.Fatalf("expected implicit depth-3 running successors rejected, got applied=%d added=%v rejected=%d reasons=%v", len(out.Applied), out.Added, len(out.Rejected), out.Reasons)
	}
	if len(out.Successors) != 0 {
		t.Fatalf("expected empty out.Successors when running successors are rejected, got %+v", out.Successors)
	}
	if len(g.Nodes) != 3 {
		t.Fatalf("expected zero graph mutation after rejected implicit running successors, got %d nodes", len(g.Nodes))
	}
	for _, r := range out.Reasons {
		if !strings.Contains(r, "exceeds cap") {
			t.Fatalf("expected depth cap rejection reason, got %q", r)
		}
	}
}

func TestApplyRevisionsAndValidateRejectMalformedKind(t *testing.T) {
	pol := DefaultStandingAuthorization("operator")
	pol.SharedSpendCeilingMillicents = 500_000
	pol.SharedConcurrencyCeiling = 4

	root := structuredNode("root")
	g := Graph{Campaign: "closed-kind-check", Policy: &pol, Nodes: []Node{root}}
	entries := map[string]Entry{"root": {Status: "completed"}}

	// Typo Kind without mandatory scientific controls must never bypass validateNodeSpec.
	typoNoControls := Node{
		ID:     "typo_empty_controls",
		Kind:   "experimnt",
		After:  []string{"root"},
		Origin: OriginTatrix,
	}
	// Typo Kind even with full scientific controls must be rejected by closed kind validation.
	typoFullControls := structuredNode("typo_full_controls", "root")
	typoFullControls.Kind = "experimnt"

	// Closed action->kind mismatch: ActionCommission must not accept arbitrary non-commission kinds.
	mismatchedCommission := structuredNode("bad_commission_kind", "root")
	mismatchedCommission.Kind = "experiment"

	out, err := ApplyRevisions(&g, &pol, entries, NewStatsStore(), nil, 0, 0, 1, []RevisionAction{
		{Kind: ActionAdd, NewNode: &typoNoControls},
		{Kind: ActionAdd, NewNode: &typoFullControls},
		{Kind: ActionCommission, NewNode: &mismatchedCommission},
	})
	if err != nil {
		t.Fatalf("ApplyRevisions returned unexpected error: %v", err)
	}
	if len(out.Applied) != 0 || len(out.Added) != 0 || len(out.Rejected) != 3 {
		t.Fatalf("expected all 3 malformed/mismatched kind proposals rejected, got applied=%d rejected=%d reasons=%v", len(out.Applied), len(out.Rejected), out.Reasons)
	}
	if len(g.Nodes) != 1 || g.Nodes[0].ID != "root" {
		t.Fatalf("expected zero graph mutation on malformed kind proposals, got %+v", g.Nodes)
	}

	// Direct Graph.Validate must reject both typo-with-controls and typo-without-controls nodes.
	for _, bad := range []Node{typoNoControls, typoFullControls} {
		if bad.RollbackPath == "" {
			bad.RollbackPath = "revert"
		}
		badGraph := Graph{Campaign: "validate-kind", Policy: &pol, Nodes: []Node{root, bad}}
		if _, err := badGraph.Validate(&pol); !errors.Is(err, ErrInvalidRevision) {
			t.Fatalf("Graph.Validate(%s) expected ErrInvalidRevision, got %v", bad.ID, err)
		}
	}
}

func TestRootCallerDepthDoesNotShiftDescendantTopologyDepth(t *testing.T) {
	pol := DefaultStandingAuthorization("operator")
	pol.MaxDepth = 2
	pol.SharedSpendCeilingMillicents = 500_000
	pol.SharedConcurrencyCeiling = 4

	root := structuredNode("root")
	root.Depth = 2 // Nonzero caller Depth within cap must not shift topology depths of root or descendants.

	g := Graph{Campaign: "root-zero-seed", Policy: &pol, Nodes: []Node{root}}
	entries := map[string]Entry{"root": {Status: "completed"}}

	child := structuredNode("c1", "root")
	grandchild := structuredNode("c2", "c1")
	outOK, err := ApplyRevisions(&g, &pol, entries, NewStatsStore(), nil, 0, 0, 1, []RevisionAction{
		{Kind: ActionAdd, NewNode: &child},
		{Kind: ActionAdd, NewNode: &grandchild},
	})
	if err != nil {
		t.Fatalf("ApplyRevisions returned unexpected error: %v", err)
	}
	if len(outOK.Applied) != 2 || len(outOK.Rejected) != 0 {
		t.Fatalf("expected two valid descendants accepted under cap 2, got applied=%d rejected=%d reasons=%v", len(outOK.Applied), len(outOK.Rejected), outOK.Reasons)
	}

	ordered, err := g.Order()
	if err != nil {
		t.Fatalf("Graph.Order returned unexpected error: %v", err)
	}
	if len(ordered) != 3 || ordered[0].Depth != 0 || ordered[1].Depth != 1 || ordered[2].Depth != 2 {
		t.Fatalf("expected Order depths [0,1,2], got [%d,%d,%d] (%+v)", ordered[0].Depth, ordered[1].Depth, ordered[2].Depth, ordered)
	}
	validated, err := g.Validate(&pol)
	if err != nil {
		t.Fatalf("Graph.Validate returned unexpected error: %v", err)
	}
	if len(validated) != 3 || validated[0].Depth != 0 || validated[1].Depth != 1 || validated[2].Depth != 2 {
		t.Fatalf("expected Validate depths [0,1,2], got [%d,%d,%d]", validated[0].Depth, validated[1].Depth, validated[2].Depth)
	}

	// Depth-3 great-grandchild must be rejected without graph mutation.
	greatGrandchild := structuredNode("c3", "c2")
	greatGrandchild.Depth = 0
	outReject, err := ApplyRevisions(&g, &pol, entries, NewStatsStore(), nil, 0, 0, 2, []RevisionAction{
		{Kind: ActionAdd, NewNode: &greatGrandchild},
	})
	if err != nil {
		t.Fatalf("ApplyRevisions(c3) returned unexpected error: %v", err)
	}
	if len(outReject.Applied) != 0 || len(outReject.Rejected) != 1 || len(g.Nodes) != 3 {
		t.Fatalf("expected depth-3 proposal rejected with zero mutation, got applied=%d rejected=%d nodes=%d reasons=%v", len(outReject.Applied), len(outReject.Rejected), len(g.Nodes), outReject.Reasons)
	}
	if !strings.Contains(outReject.Reasons[0], "exceeds cap") {
		t.Fatalf("expected depth cap rejection reason, got %q", outReject.Reasons[0])
	}

	// Separate explicit over-cap validation remains active for parentless roots too.
	overRoot := structuredNode("root_over")
	overRoot.Depth = 3
	overGraph := Graph{Campaign: "root-explicit-over", Policy: &pol, Nodes: []Node{overRoot}}
	if _, err := overGraph.Order(); !errors.Is(err, ErrInvalidRevision) {
		t.Fatalf("Graph.Order expected ErrInvalidRevision for explicit root.Depth=3 > MaxDepth=2, got %v", err)
	}
	if _, err := overGraph.Validate(&pol); !errors.Is(err, ErrInvalidRevision) {
		t.Fatalf("Graph.Validate expected ErrInvalidRevision for explicit root.Depth=3 > MaxDepth=2, got %v", err)
	}
	outOverRoot, err := ApplyRevisions(&g, &pol, entries, NewStatsStore(), nil, 0, 0, 3, []RevisionAction{
		{Kind: ActionAdd, NewNode: &overRoot},
	})
	if err != nil {
		t.Fatalf("ApplyRevisions(overRoot) returned unexpected error: %v", err)
	}
	if len(outOverRoot.Applied) != 0 || len(outOverRoot.Rejected) != 1 || len(g.Nodes) != 3 {
		t.Fatalf("expected explicit over-cap root rejected without mutation, got applied=%d rejected=%d nodes=%d", len(outOverRoot.Applied), len(outOverRoot.Rejected), len(g.Nodes))
	}
}
