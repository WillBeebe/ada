package tatrix

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	coretatrix "github.com/WillBeebe/ada/tatrix"
)

func TestIsAllowedSourceKindAndAda07ProductDefault(t *testing.T) {
	cases := []struct {
		sourceKind string
		allowed    string
		want       bool
	}{
		// Empty allowed defaults strictly to "product" (Ada07 preservation).
		{SourceKindProduct, "", true},
		{SourceKindCoding, "", false},
		{SourceKindEval, "", false},
		{SourceKindDoc, "", false},
		{SourceKindTatrixSelf, "", false},
		{"", "", false},
		{"unknown", "", false},

		// Explicit "product".
		{SourceKindProduct, SourceKindProduct, true},
		{" PRODUCT ", "product", true},
		{SourceKindCoding, SourceKindProduct, false},
		{SourceKindTatrixSelf, SourceKindProduct, false},

		// Explicit "coding".
		{SourceKindCoding, SourceKindCoding, true},
		{" Coding ", "coding", true},
		{SourceKindProduct, SourceKindCoding, false},
		{SourceKindEval, SourceKindCoding, false},
		{SourceKindDoc, SourceKindCoding, false},
		{SourceKindTatrixSelf, SourceKindCoding, false},
		{"", SourceKindCoding, false},

		// Self-feedback / eval / doc MUST ALWAYS be rejected fail-closed even if requested.
		{SourceKindTatrixSelf, SourceKindTatrixSelf, false},
		{SourceKindEval, SourceKindEval, false},
		{SourceKindDoc, SourceKindDoc, false},
		{"unknown", "unknown", false},
	}

	for _, tc := range cases {
		if got := IsAllowedSourceKind(tc.sourceKind, tc.allowed); got != tc.want {
			t.Errorf("IsAllowedSourceKind(%q, %q) = %v, want %v", tc.sourceKind, tc.allowed, got, tc.want)
		}
	}

	if !IsAllowedProductSourceKind(SourceKindProduct) || IsAllowedProductSourceKind(SourceKindCoding) || IsAllowedProductSourceKind(SourceKindTatrixSelf) {
		t.Fatal("IsAllowedProductSourceKind backward compatibility failed")
	}

	// Verify NewFeedConsumer and LaunchExperiment fail closed on disallowed source_kinds
	// while keeping Ada07 product default unchanged when AllowedSourceKind is omitted.
	srv := newMockNectereServer(t)
	client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
	if err != nil {
		t.Fatal(err)
	}
	stateDir := t.TempDir()

	for _, badKind := range []string{SourceKindTatrixSelf, SourceKindEval, SourceKindDoc, "invalid"} {
		if _, err := NewFeedConsumer(FeedConsumerConfig{
			Client:            client,
			StateDir:          stateDir,
			AllowedSourceKind: badKind,
		}); err == nil {
			t.Fatalf("NewFeedConsumer accepted disallowed AllowedSourceKind %q", badKind)
		}
		badLaunch := baseOrderingLaunchRequest("S1")
		badLaunch.AllowedSourceKind = badKind
		coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{Client: client, StateDir: stateDir})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := coord.LaunchExperiment(t.Context(), badLaunch); err == nil {
			t.Fatalf("LaunchExperiment accepted disallowed AllowedSourceKind %q", badKind)
		}
		if err := VerifyStoredConfig(ExperimentStatusResponse{
			Experiment: &ExperimentSpec{
				ID:            "exp-bad",
				FlagKey:       "f",
				Layer:         "ada-tatrix",
				LayerMode:     "orthogonal",
				PrimaryMetric: "m",
				Config:        ExperimentConfig{RequireApprovalForGraduate: ptrBool(false)},
			},
			Policy: &ManagementPolicy{
				ManagedBy:         ManagedByTatrix,
				Creator:           "c",
				PolicyRev:         "r1",
				AllowedSourceKind: badKind,
			},
		}, StoredConfigExpectation{AllowedSourceKind: badKind}); !errors.Is(err, ErrConfigVerificationFailed) {
			t.Fatalf("VerifyStoredConfig(%q) err = %v, want ErrConfigVerificationFailed", badKind, err)
		}
	}

	// Ada07 default: empty AllowedSourceKind launches with product + legacy 5-step ramp + MinSoakSec=0.
	coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{Client: client, StateDir: stateDir})
	if err != nil {
		t.Fatal(err)
	}
	ada07Req := baseOrderingLaunchRequest("A1")
	ada07Req.RampSteps = nil
	res, err := coord.LaunchExperiment(t.Context(), ada07Req)
	if err != nil {
		t.Fatalf("Ada07 LaunchExperiment: %v", err)
	}
	if res.Record.AllowedSourceKind != SourceKindProduct || res.Record.MinSoakSec != 0 {
		t.Fatalf("Ada07 defaults = (source=%q, soak=%d), want (%q, 0)", res.Record.AllowedSourceKind, res.Record.MinSoakSec, SourceKindProduct)
	}
	if !slices.Equal(res.Record.RampSteps, []int{10, 25, 50, 75, 100}) {
		t.Fatalf("Ada07 RampSteps = %v, want [10 25 50 75 100]", res.Record.RampSteps)
	}
}

func TestCodingIngestionAndTatrixSelfExclusion(t *testing.T) {
	srv := newMockNectereServer(t)
	srv.ignoreSourceParam = true // Force client-side defensive filtering!

	client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
	if err != nil {
		t.Fatal(err)
	}
	stateDir := t.TempDir()

	g := coretatrix.Graph{
		Campaign: "nectere-coding-exp",
		Nodes: []coretatrix.Node{
			{
				ID:                     "exp-flash-precheck",
				Title:                  "Flash precheck witness",
				Hypothesis:             "Reduce WTU without harming quality",
				Comparator:             "control",
				PrimaryMetric:          "wtu_consumed_est",
				ExposureWindow:         "24h",
				StoppingRule:           "msprt_alpha_0.05",
				ExpectedCostMillicents: 100,
				RollbackPath:           "flag:flash_precheck_witness=off",
			},
		},
	}
	if _, err := coretatrix.Plan(t.Context(), stateDir, g, "eval-pin-coding"); err != nil {
		t.Fatalf("coretatrix.Plan: %v", err)
	}

	coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
		Client:   client,
		StateDir: stateDir,
	})
	if err != nil {
		t.Fatal(err)
	}

	req := LaunchRequest{
		Campaign:          "nectere-coding-exp",
		NodeID:            "exp-flash-precheck",
		FlagKey:           "flash_precheck_witness",
		PrimaryMetric:     "wtu_consumed_est",
		HypothesisVersion: 1,
		CandidateDigest:   "sha256:cand-flash",
		BaselineDigest:    "sha256:base-flash",
		RollbackRef:       "flag:flash_precheck_witness=off",
		Creator:           "ada-tatrix",
		PolicyRev:         "rev-1",
		AllowedSourceKind: SourceKindCoding,
		ControlDefaultOff: true,
		SmokeTested:       true,
		MaxTrials:         200,
		MaxCostUSD:        25.0,
		MaxDurationSec:    7 * 86400,
	}
	ApplyNectereDefaults(&req)

	if !slices.Equal(req.RampSteps, DefaultNectereRampSteps) ||
		req.CooldownSec != DefaultNectereCooldownSec ||
		req.BakeHours != DefaultNectereBakeHours ||
		req.MinSoakSec != DefaultNectereMinSoakSec {
		t.Fatalf("ApplyNectereDefaults unexpected: %+v", req)
	}

	launched, err := coord.LaunchExperiment(t.Context(), req)
	if err != nil {
		t.Fatalf("LaunchExperiment(coding): %v", err)
	}
	expID := launched.Record.ExperimentID
	if launched.Record.AllowedSourceKind != SourceKindCoding || launched.Record.MinSoakSec != 86400 {
		t.Fatalf("launched record = (allowed=%q, minSoak=%d), want (coding, 86400)", launched.Record.AllowedSourceKind, launched.Record.MinSoakSec)
	}
	if !slices.Equal(launched.Record.RampSteps, []int{10, 25, 50, 100}) {
		t.Fatalf("launched RampSteps = %v, want [10 25 50 100]", launched.Record.RampSteps)
	}
	srv.mu.Lock()
	storedPol := *srv.policies[expID]
	srv.mu.Unlock()
	if storedPol.AllowedSourceKind != SourceKindCoding {
		t.Fatalf("stored policy AllowedSourceKind = %q, want %q", storedPol.AllowedSourceKind, SourceKindCoding)
	}

	// Retrying launch with changed AllowedSourceKind must reject with ErrLaunchIdentityConflict.
	conflictReq := req
	conflictReq.AllowedSourceKind = SourceKindProduct
	if _, err := coord.LaunchExperiment(t.Context(), conflictReq); !errors.Is(err, ErrLaunchIdentityConflict) {
		t.Fatalf("LaunchExperiment with changed AllowedSourceKind err = %v, want ErrLaunchIdentityConflict", err)
	}

	// Seed mixed completion feed containing coding, product, tatrix_self, eval, doc, and empty.
	boolTrue := true
	srv.mu.Lock()
	srv.events = []CompletionEvent{
		{
			EventID: "ev-1", JobID: "job-1", Seq: 1, SourceKind: SourceKindCoding,
			TerminalStatus: "completed", TerminalGen: 1, HasExposure: true,
			PrimaryExperimentID: expID, PrimaryArm: "control", QualityScore: 0.90,
			FirstPassAccepted: true, PlanningEvent: &boolTrue,
		},
		{
			EventID: "ev-2", JobID: "job-2", Seq: 2, SourceKind: SourceKindCoding,
			TerminalStatus: "completed", TerminalGen: 1, HasExposure: true,
			PrimaryExperimentID: expID, PrimaryArm: "treatment", QualityScore: 0.94,
			FirstPassAccepted: true, PlanningEvent: &boolTrue,
		},
		{
			EventID: "ev-3", JobID: "job-3", Seq: 3, SourceKind: SourceKindTatrixSelf,
			TerminalStatus: "completed", TerminalGen: 1, HasExposure: true,
			PrimaryExperimentID: expID, PrimaryArm: "treatment", QualityScore: 0.0,
			ErrorCount: 1, PlanningEvent: &boolTrue,
		},
		{
			EventID: "ev-4", JobID: "job-4", Seq: 4, SourceKind: SourceKindProduct,
			TerminalStatus: "completed", TerminalGen: 1, HasExposure: true,
			PrimaryExperimentID: expID, PrimaryArm: "treatment", QualityScore: 0.5,
			PlanningEvent: &boolTrue,
		},
		{
			EventID: "ev-5", JobID: "job-5", Seq: 5, SourceKind: SourceKindEval,
			TerminalStatus: "completed", TerminalGen: 1, HasExposure: true,
			PrimaryExperimentID: expID, PrimaryArm: "treatment", QualityScore: 0.5,
			PlanningEvent: &boolTrue,
		},
		{
			EventID: "ev-6", JobID: "job-6", Seq: 6, SourceKind: SourceKindDoc,
			TerminalStatus: "completed", TerminalGen: 1, HasExposure: true,
			PrimaryExperimentID: expID, PrimaryArm: "treatment", QualityScore: 0.5,
			PlanningEvent: &boolTrue,
		},
		{
			EventID: "ev-7", JobID: "job-7", Seq: 7, SourceKind: "",
			TerminalStatus: "completed", TerminalGen: 1, HasExposure: true,
			PrimaryExperimentID: expID, PrimaryArm: "treatment", QualityScore: 0.5,
			PlanningEvent: &boolTrue,
		},
	}
	srv.mu.Unlock()

	consumer, err := NewFeedConsumer(FeedConsumerConfig{
		Client:            client,
		StateDir:          stateDir,
		AllowedSourceKind: SourceKindCoding,
		Ledger:            coord.Ledger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	poll, err := consumer.PollOnce(t.Context())
	if err != nil {
		t.Fatalf("PollOnce(coding): %v", err)
	}
	if poll.ImportedCount != 2 || poll.FilteredCount != 5 {
		t.Fatalf("PollOnce(coding) imported=%d filtered=%d, want 2/5 (byKind=%v)", poll.ImportedCount, poll.FilteredCount, poll.FilteredByKind)
	}
	for _, wantFiltered := range []string{SourceKindTatrixSelf, SourceKindProduct, SourceKindEval, SourceKindDoc, "unknown"} {
		if poll.FilteredByKind[wantFiltered] != 1 {
			t.Fatalf("FilteredByKind[%q] = %d, want 1 (all=%v)", wantFiltered, poll.FilteredByKind[wantFiltered], poll.FilteredByKind)
		}
	}

	// Verify tatrix_self errors did NOT pollute Tatrix node stats.
	st, err := coretatrix.Status(t.Context(), stateDir, "", false)
	if err != nil {
		t.Fatal(err)
	}
	var exposed uint64
	for _, row := range st.Ledger.Rows {
		if row.NodeID == "exp-flash-precheck" {
			exposed = row.ExposedJobs
			if row.ControlSamples != 1 || row.TreatmentSamples != 1 {
				t.Fatalf("coding samples = (%d, %d), want (1, 1)", row.ControlSamples, row.TreatmentSamples)
			}
		}
	}
	if exposed != 2 {
		t.Fatalf("ExposedJobs = %d, want 2 (only coding events)", exposed)
	}
}

func TestSoakGate23h59mVs24h01mAndSoftGuardrails(t *testing.T) {
	srv := newMockNectereServer(t)
	client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
	if err != nil {
		t.Fatal(err)
	}

	t0 := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	now := t0
	coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
		Client:   client,
		StateDir: t.TempDir(),
		Now:      func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	req := baseOrderingLaunchRequest("SoakNode")
	req.AllowedSourceKind = SourceKindCoding
	req.RampSteps = nil
	ApplyNectereDefaults(&req)
	launched, err := coord.LaunchExperiment(t.Context(), req)
	if err != nil {
		t.Fatalf("LaunchExperiment: %v", err)
	}
	expID := launched.Record.ExperimentID

	// Anchor LastTransitionAtNs at t0 on server.
	srv.mu.Lock()
	srv.experiments[expID].CreatedAtNs = t0.UnixNano()
	srv.experiments[expID].LastTransitionAtNs = t0.UnixNano()
	srv.evaluations[expID] = &ExperimentEvaluation{
		ExperimentID: expID,
		FlagKey:      req.FlagKey,
		Action:       "ramp_up",
		FromState:    StateRunning,
		ToState:      StateRunning,
		FromPct:      10,
		ToPct:        25,
		Reason:       "primary_win: wtu_saved=6.5%",
	}
	srv.mu.Unlock()

	// 1. At 23h59m (60s left): ramp_up MUST be deferred with zero EvaluateExperiments calls.
	now = t0.Add(23*time.Hour + 59*time.Minute)
	res2359, err := coord.ReconcileExperimentWithOptions(t.Context(), expID, ReconcileOptions{TriggerEval: true})
	if err != nil {
		t.Fatalf("ReconcileExperimentWithOptions(23h59m): %v", err)
	}
	if !res2359.SoakDeferred || res2359.SoakRemainingSec != 60 || res2359.Evaluated || srv.evalCount != 0 {
		t.Fatalf("23h59m result = %+v (evalCount=%d), want SoakDeferred=true Remaining=60 Evaluated=false evalCount=0", res2359, srv.evalCount)
	}

	// 2. Soft guardrail breaches (soft_cost_increase, soft_gen1_accept_drop, soft_p95_duration_increase)
	// MUST ALSO wait out the 24h soak even when Action is roll_back or ramp_down!
	for _, softEval := range []ExperimentEvaluation{
		{
			ExperimentID:      expID,
			FlagKey:           req.FlagKey,
			Action:            "ramp_down",
			FromState:         StateRunning,
			ToState:           StateRunning,
			FromPct:           10,
			ToPct:             10,
			GuardrailBreaches: []string{"soft_cost_increase: +12.0%"},
			Reason:            "soft_cost_increase: +12.0%",
		},
		{
			ExperimentID:      expID,
			FlagKey:           req.FlagKey,
			Action:            "roll_back",
			FromState:         StateRunning,
			ToState:           StateRolledBack,
			FromPct:           10,
			ToPct:             0,
			GuardrailBreaches: []string{"soft_gen1_accept_drop: -6.0pp", "soft_p95_duration_increase: +28.0%"},
			Reason:            "soft_gen1_accept_drop: -6.0pp",
		},
	} {
		srv.mu.Lock()
		evCopy := softEval
		srv.evaluations[expID] = &evCopy
		srv.mu.Unlock()
		resSoft, err := coord.ReconcileAllActiveWithOptions(t.Context(), ReconcileOptions{TriggerEval: true})
		if err != nil {
			t.Fatalf("ReconcileAllActiveWithOptions(soft %s): %v", softEval.Action, err)
		}
		if len(resSoft) != 1 || !resSoft[0].SoakDeferred || resSoft[0].SoakRemainingSec != 60 || resSoft[0].Evaluated || srv.evalCount != 0 {
			t.Fatalf("soft guardrail %v bypassed soak: %+v (evalCount=%d)", softEval.GuardrailBreaches, resSoft, srv.evalCount)
		}
	}

	// 3. At 24h01m: soak gate clears -> EvaluateExperiments(Apply=true) runs!
	srv.mu.Lock()
	srv.evaluations[expID] = &ExperimentEvaluation{
		ExperimentID: expID,
		FlagKey:      req.FlagKey,
		Action:       "ramp_up",
		FromState:    StateRunning,
		ToState:      StateRunning,
		FromPct:      10,
		ToPct:        25,
		Reason:       "primary_win: wtu_saved=6.5%",
	}
	srv.mu.Unlock()

	now = t0.Add(24*time.Hour + time.Minute)
	res2401, err := coord.ReconcileExperimentWithOptions(t.Context(), expID, ReconcileOptions{TriggerEval: true})
	if err != nil {
		t.Fatalf("ReconcileExperimentWithOptions(24h01m): %v", err)
	}
	if res2401.SoakDeferred || res2401.SoakRemainingSec != 0 || !res2401.Evaluated || srv.evalCount != 1 {
		t.Fatalf("24h01m result = %+v (evalCount=%d), want SoakDeferred=false Evaluated=true evalCount=1", res2401, srv.evalCount)
	}
	if res2401.Record.CurrentPct != 25 {
		t.Fatalf("CurrentPct after ramp_up = %d, want 25", res2401.Record.CurrentPct)
	}

	// 4. Baking anchor uses BakeStartedAtNs rather than older CreatedAtNs.
	tBake := t0.Add(48 * time.Hour)
	srv.mu.Lock()
	srv.experiments[expID].State = StateBaking
	srv.experiments[expID].TreatmentPct = 100
	srv.experiments[expID].BakeStartedAtNs = tBake.UnixNano()
	srv.experiments[expID].LastTransitionAtNs = tBake.UnixNano()
	srv.evaluations[expID] = &ExperimentEvaluation{
		ExperimentID: expID,
		FlagKey:      req.FlagKey,
		Action:       "graduate",
		FromState:    StateBaking,
		ToState:      StateGraduated,
		FromPct:      100,
		ToPct:        100,
		Reason:       "bake_complete",
	}
	srv.mu.Unlock()

	now = tBake.Add(23*time.Hour + 59*time.Minute)
	bakeWait, err := coord.ReconcileExperimentWithOptions(t.Context(), expID, ReconcileOptions{TriggerEval: true})
	if err != nil {
		t.Fatalf("ReconcileExperimentWithOptions(bake 23h59m): %v", err)
	}
	if !bakeWait.SoakDeferred || bakeWait.SoakRemainingSec != 60 || bakeWait.Evaluated {
		t.Fatalf("bake 23h59m = %+v, want SoakDeferred=true Remaining=60", bakeWait)
	}

	// Exact 86399s (1s left) defers; exact 86400s (0s left) proceeds!
	now = tBake.Add(86399 * time.Second)
	bake86399, err := coord.ReconcileExperimentWithOptions(t.Context(), expID, ReconcileOptions{TriggerEval: true})
	if err != nil {
		t.Fatalf("ReconcileExperimentWithOptions(bake 86399s): %v", err)
	}
	if !bake86399.SoakDeferred || bake86399.SoakRemainingSec != 1 || bake86399.Evaluated {
		t.Fatalf("bake 86399s = %+v, want SoakDeferred=true Remaining=1", bake86399)
	}

	// opts.MinSoakSec override (e.g., 90000s) overrides rec.MinSoakSec=86400s even at 86400s.
	now = tBake.Add(86400 * time.Second)
	bakeOverride, err := coord.ReconcileExperimentWithOptions(t.Context(), expID, ReconcileOptions{TriggerEval: true, MinSoakSec: 90000})
	if err != nil {
		t.Fatalf("ReconcileExperimentWithOptions(override 90000s): %v", err)
	}
	if !bakeOverride.SoakDeferred || bakeOverride.SoakRemainingSec != 3600 || bakeOverride.Evaluated {
		t.Fatalf("bake override = %+v, want SoakDeferred=true Remaining=3600", bakeOverride)
	}

	bakeGrad, err := coord.ReconcileExperimentWithOptions(t.Context(), expID, ReconcileOptions{TriggerEval: true})
	if err != nil {
		t.Fatalf("ReconcileExperimentWithOptions(bake 86400s): %v", err)
	}
	if bakeGrad.SoakDeferred || !bakeGrad.Evaluated || bakeGrad.Record.CurrentState != StateGraduated {
		t.Fatalf("bake 86400s = %+v, want graduated", bakeGrad)
	}
}

func TestInstantHardGuardrailRollbackDuringSoakAndAlreadyRolledBack(t *testing.T) {
	setupDAG := func(t *testing.T, stateDir string) string {
		t.Helper()
		makeNode := func(id string, after []string, group string) coretatrix.Node {
			return coretatrix.Node{
				ID:                     id,
				After:                  after,
				Title:                  id,
				Hypothesis:             "Hypothesis for " + id,
				Comparator:             "control",
				PrimaryMetric:          "wtu_consumed_est",
				ExposureWindow:         "24h",
				StoppingRule:           "msprt_alpha_0.05",
				ExpectedCostMillicents: 100,
				RollbackPath:           "pin:base",
				OverlapGroup:           group,
			}
		}
		g := coretatrix.Graph{
			Campaign: "soak-guardrail-rb",
			Nodes: []coretatrix.Node{
				makeNode("F1", nil, "base"),
				makeNode("A1", []string{"F1"}, "track-a"),
				makeNode("A2", []string{"A1"}, "track-a"),
				makeNode("B1", []string{"F1"}, "track-b"),
			},
		}
		trial := func(_ context.Context, req coretatrix.Request) (coretatrix.Result, error) {
			return coretatrix.Result{
				Decision:     "advance",
				Candidate:    req.ID + "-cand",
				Evidence:     "sha256:ev-" + req.ID,
				Reason:       "offline_win",
				InterfaceOK:  true,
				WinTier:      1,
				OverlapGroup: "track-" + req.ID[:1],
			}, nil
		}
		rep, err := coretatrix.RunWithOptions(t.Context(), stateDir, g, "eval-pin-hard", trial, coretatrix.RunOptions{AutoAdoptWins: true})
		if err != nil {
			t.Fatalf("tatrix.RunWithOptions: %v", err)
		}
		for _, e := range rep.Entries {
			if e.ID == "A1" {
				return e.CandidatePin
			}
		}
		t.Fatal("missing A1 candidate pin")
		return ""
	}

	t.Run("hard_guardrail_bypasses_soak_immediately", func(t *testing.T) {
		srv := newMockNectereServer(t)
		stateDir := t.TempDir()
		a1Pin := setupDAG(t, stateDir)

		t0 := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
		now := t0
		client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
		if err != nil {
			t.Fatal(err)
		}
		coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
			Client:   client,
			StateDir: stateDir,
			Now:      func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}

		req := baseOrderingLaunchRequest("A1")
		req.Campaign = "soak-guardrail-rb"
		req.CandidatePin = a1Pin
		req.AllowedSourceKind = SourceKindCoding
		req.RampSteps = nil
		ApplyNectereDefaults(&req)

		launched, err := coord.LaunchExperiment(t.Context(), req)
		if err != nil {
			t.Fatalf("LaunchExperiment: %v", err)
		}
		expID := launched.Record.ExperimentID

		srv.mu.Lock()
		srv.experiments[expID].CreatedAtNs = t0.UnixNano()
		srv.experiments[expID].LastTransitionAtNs = t0.UnixNano()
		srv.evaluations[expID] = &ExperimentEvaluation{
			ExperimentID:      expID,
			FlagKey:           req.FlagKey,
			Action:            "kill",
			FromState:         StateRunning,
			ToState:           StateKilled,
			FromPct:           10,
			ToPct:             0,
			GuardrailBreaches: []string{"hard_error_spike: +6.5pp"},
			Reason:            "hard_error_spike: +6.5pp",
		}
		srv.mu.Unlock()

		// Only 1 hour elapsed (< 24h soak), yet hard guardrail MUST apply immediately!
		now = t0.Add(1 * time.Hour)
		res, err := coord.ReconcileExperimentWithOptions(t.Context(), expID, ReconcileOptions{TriggerEval: true})
		if err != nil {
			t.Fatalf("ReconcileExperimentWithOptions(hard breach): %v", err)
		}
		if res.SoakDeferred || !res.Evaluated || !res.TriggeredRollback {
			t.Fatalf("hard breach result = %+v, want SoakDeferred=false Evaluated=true TriggeredRollback=true", res)
		}
		if res.Record.CurrentState != StateKilled || res.Record.CurrentPct != 0 {
			t.Fatalf("post-kill state = (%q, %d), want (killed, 0)", res.Record.CurrentState, res.Record.CurrentPct)
		}
		if !slices.Equal(res.InvalidatedChildren, []string{"A2"}) {
			t.Fatalf("InvalidatedChildren = %v, want [A2] only", res.InvalidatedChildren)
		}
	})

	t.Run("already_rolled_back_reconciles_immediately_during_soak", func(t *testing.T) {
		srv := newMockNectereServer(t)
		stateDir := t.TempDir()
		a1Pin := setupDAG(t, stateDir)

		t0 := time.Date(2026, 12, 26, 14, 0, 0, 0, time.UTC)
		now := t0
		client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
		if err != nil {
			t.Fatal(err)
		}
		coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
			Client:   client,
			StateDir: stateDir,
			Now:      func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}

		req := baseOrderingLaunchRequest("A1")
		req.Campaign = "soak-guardrail-rb"
		req.CandidatePin = a1Pin
		req.AllowedSourceKind = SourceKindCoding
		req.RampSteps = nil
		ApplyNectereDefaults(&req)

		launched, err := coord.LaunchExperiment(t.Context(), req)
		if err != nil {
			t.Fatalf("LaunchExperiment: %v", err)
		}
		expID := launched.Record.ExperimentID

		// Simulate Nectere's hard-guardrail emergency rollback already having transitioned to rolled_back.
		srv.mu.Lock()
		srv.experiments[expID].CreatedAtNs = t0.UnixNano()
		srv.experiments[expID].LastTransitionAtNs = t0.UnixNano()
		srv.experiments[expID].State = StateRolledBack
		srv.experiments[expID].TreatmentPct = 0
		srv.evaluations[expID] = &ExperimentEvaluation{
			ExperimentID:      expID,
			FlagKey:           req.FlagKey,
			Action:            "roll_back",
			FromState:         StateRolledBack,
			ToState:           StateRolledBack,
			FromPct:           0,
			ToPct:             0,
			GuardrailBreaches: []string{"hard_accept_drop: -4.2pp (p=0.0004)"},
			Reason:            "hard_accept_drop: -4.2pp (p=0.0004)",
		}
		srv.mu.Unlock()

		// Only 5 minutes elapsed; already rolled_back MUST reconcile locally immediately!
		now = t0.Add(5 * time.Minute)
		resAll, err := coord.ReconcileAllActiveWithOptions(t.Context(), ReconcileOptions{TriggerEval: true})
		if err != nil {
			t.Fatalf("ReconcileAllActiveWithOptions(already rolled_back): %v", err)
		}
		if len(resAll) != 1 || resAll[0].SoakDeferred || resAll[0].Evaluated || !resAll[0].TriggeredRollback {
			t.Fatalf("already rolled_back reconcile = %+v, want immediate local rollback (evalCount=%d)", resAll, srv.evalCount)
		}
		if !slices.Equal(resAll[0].InvalidatedChildren, []string{"A2"}) {
			t.Fatalf("InvalidatedChildren = %v, want [A2] only", resAll[0].InvalidatedChildren)
		}
		if srv.evalCount != 0 {
			t.Fatalf("expected 0 EvaluateExperiments calls when already rolled_back, got %d", srv.evalCount)
		}
		_ = fmt.Sprintf("verified %s", expID)
	})
}

func TestConcurrentReconcileWithOptionsRaceSafe(t *testing.T) {
	srv := newMockNectereServer(t)
	client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
	if err != nil {
		t.Fatal(err)
	}
	stateDir := t.TempDir()
	t0 := time.Date(2026, 12, 26, 15, 0, 0, 0, time.UTC)
	coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
		Client:   client,
		StateDir: stateDir,
		Now:      func() time.Time { return t0.Add(10 * time.Minute) },
	})
	if err != nil {
		t.Fatal(err)
	}
	req := baseOrderingLaunchRequest("RaceNode")
	req.AllowedSourceKind = SourceKindCoding
	req.RampSteps = nil
	ApplyNectereDefaults(&req)
	launched, err := coord.LaunchExperiment(t.Context(), req)
	if err != nil {
		t.Fatalf("LaunchExperiment: %v", err)
	}
	expID := launched.Record.ExperimentID
	srv.mu.Lock()
	srv.experiments[expID].CreatedAtNs = t0.UnixNano()
	srv.experiments[expID].LastTransitionAtNs = t0.UnixNano()
	srv.evaluations[expID] = &ExperimentEvaluation{
		ExperimentID: expID,
		FlagKey:      req.FlagKey,
		Action:       "ramp_up",
		FromState:    StateRunning,
		ToState:      StateRunning,
		FromPct:      10,
		ToPct:        25,
	}
	srv.mu.Unlock()

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if idx%2 == 0 {
				res, err := coord.ReconcileExperimentWithOptions(t.Context(), expID, ReconcileOptions{TriggerEval: true})
				if err != nil {
					errs <- err
					return
				}
				if !res.SoakDeferred {
					errs <- fmt.Errorf("expected SoakDeferred=true, got %+v", res)
				}
			} else {
				recs, err := coord.ReconcileAllActiveWithOptions(t.Context(), ReconcileOptions{TriggerEval: true})
				if err != nil {
					errs <- err
					return
				}
				if len(recs) != 1 || !recs[0].SoakDeferred {
					errs <- fmt.Errorf("expected 1 deferred rollout, got %+v", recs)
				}
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent reconcile error: %v", err)
	}
}

func TestLaunchExperimentReconcileOnly(t *testing.T) {
	newReq := func(nodeID string) LaunchRequest {
		req := baseOrderingLaunchRequest(nodeID)
		req.AllowedSourceKind = SourceKindCoding
		req.RampSteps = slices.Clone(DefaultNectereRampSteps)
		req.CooldownSec = DefaultNectereCooldownSec
		req.BakeHours = DefaultNectereBakeHours
		req.MinSoakSec = DefaultNectereMinSoakSec
		req.ReconcileOnly = true
		return req
	}
	seedIntent := func(t *testing.T, ledger *RolloutLedgerStore, req LaunchRequest) string {
		t.Helper()
		expID := ExperimentKey(req.Campaign, req.NodeID, req.HypothesisVersion, req.CandidateDigest, req.BaselineDigest)
		if err := ledger.PutPendingLaunch(PendingLaunchIntent{
			ExperimentID:      expID,
			Campaign:          req.Campaign,
			NodeID:            req.NodeID,
			FlagKey:           req.FlagKey,
			Layer:             req.Layer,
			LayerMode:         req.LayerMode,
			PrimaryMetric:     req.PrimaryMetric,
			HypothesisVersion: req.HypothesisVersion,
			CandidateDigest:   req.CandidateDigest,
			BaselineDigest:    req.BaselineDigest,
			RollbackRef:       req.RollbackRef,
			Creator:           req.Creator,
			PolicyRev:         req.PolicyRev,
			AllowedSourceKind: req.AllowedSourceKind,
		}); err != nil {
			t.Fatal(err)
		}
		return expID
	}
	putServerSpec := func(srv *mockNectereServer, expID string, req LaunchRequest, state string, pct int, tr []ExperimentTransition) {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		srv.experiments[expID] = &ExperimentSpec{
			ID:            expID,
			FlagKey:       req.FlagKey,
			Layer:         req.Layer,
			LayerMode:     req.LayerMode,
			PrimaryMetric: req.PrimaryMetric,
			State:         state,
			TreatmentPct:  pct,
			Config: ExperimentConfig{
				RequireApprovalForGraduate: ptrBool(false),
				RampSteps:                  slices.Clone(req.RampSteps),
				CooldownSec:                req.CooldownSec,
				BakeHours:                  req.BakeHours,
			},
		}
		srv.policies[expID] = &ManagementPolicy{
			ExperimentID:        expID,
			ManagedBy:           ManagedByTatrix,
			Creator:             req.Creator,
			PolicyRev:           req.PolicyRev,
			AllowedSourceKind:   req.AllowedSourceKind,
			MaxTrials:           req.MaxTrials,
			MaxCostUSD:          req.MaxCostUSD,
			MaxDurationSec:      req.MaxDurationSec,
			AutoGraduateEnabled: true,
		}
		if len(tr) > 0 {
			srv.transitions[expID] = slices.Clone(tr)
		} else {
			delete(srv.transitions, expID)
		}
	}

	// 1. 404 NotFound without PendingLaunch -> returns ErrLaunchRequiresMutation, 0 POSTs, and NO PendingLaunch created.
	t.Run("not_found_no_pending_created", func(t *testing.T) {
		srv := newMockNectereServer(t)
		client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
		if err != nil {
			t.Fatal(err)
		}
		coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{Client: client, StateDir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		req := newReq("RO404")
		if _, err := coord.LaunchExperiment(t.Context(), req); !errors.Is(err, ErrLaunchRequiresMutation) {
			t.Fatalf("LaunchExperiment(ReconcileOnly, 404) err = %v, want ErrLaunchRequiresMutation", err)
		}
		srv.mu.Lock()
		posts, pcts, states := srv.postCount, srv.pctCalls, srv.stateCalls
		srv.mu.Unlock()
		if posts != 0 || pcts != 0 || states != 0 {
			t.Fatalf("expected 0 POST/pct/state mutations on 404 ReconcileOnly, got post=%d pct=%d state=%d", posts, pcts, states)
		}
		st, err := coord.Ledger().Load()
		if err != nil || len(st.PendingLaunches) != 0 || len(st.Records) != 0 {
			t.Fatalf("expected zero PendingLaunches/Records created on 404 ReconcileOnly, got pending=%d records=%d (err=%v)", len(st.PendingLaunches), len(st.Records), err)
		}
	})

	// 1b. 404 NotFound with confirmed local registration + ReconcileOnly=true -> ErrLaunchRequiresMutation, 0 POSTs, unchanged ledger.
	t.Run("not_found_with_confirmed_local_registration", func(t *testing.T) {
		srv := newMockNectereServer(t)
		client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
		if err != nil {
			t.Fatal(err)
		}
		coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{Client: client, StateDir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		req := newReq("RO404Local")
		expID := seedIntent(t, coord.Ledger(), req)
		confirmedRec := ManagedRolloutRecord{
			ExperimentID:      expID,
			Campaign:          req.Campaign,
			NodeID:            req.NodeID,
			FlagKey:           req.FlagKey,
			Layer:             req.Layer,
			LayerMode:         req.LayerMode,
			PrimaryMetric:     req.PrimaryMetric,
			HypothesisVersion: req.HypothesisVersion,
			CandidateDigest:   req.CandidateDigest,
			BaselineDigest:    req.BaselineDigest,
			RollbackRef:       req.RollbackRef,
			Creator:           req.Creator,
			PolicyRev:         req.PolicyRev,
			AllowedSourceKind: req.AllowedSourceKind,
			RampSteps:         slices.Clone(req.RampSteps),
			MaxTrials:         req.MaxTrials,
			MaxCostUSD:        req.MaxCostUSD,
			MaxDurationSec:    req.MaxDurationSec,
			BakeHours:         req.BakeHours,
			CooldownSec:       req.CooldownSec,
			MinSoakSec:        req.MinSoakSec,
			CurrentState:      StateRunning,
			CurrentPct:        10,
			Receipts: map[string]StageConfirmation{
				StageRegistration: {
					Stage:        StageRegistration,
					Status:       "confirmed",
					Actor:        req.Creator,
					Reference:    req.PolicyRev,
					TreatmentPct: 10,
				},
			},
		}
		if err := coord.Ledger().Put(confirmedRec); err != nil {
			t.Fatal(err)
		}

		if _, err := coord.LaunchExperiment(t.Context(), req); !errors.Is(err, ErrLaunchRequiresMutation) {
			t.Fatalf("LaunchExperiment(ReconcileOnly, confirmed+404) err = %v, want ErrLaunchRequiresMutation", err)
		}
		srv.mu.Lock()
		posts, pcts, states := srv.postCount, srv.pctCalls, srv.stateCalls
		srv.mu.Unlock()
		if posts != 0 || pcts != 0 || states != 0 {
			t.Fatalf("expected 0 writes on confirmed+404 ReconcileOnly, got post=%d pct=%d state=%d", posts, pcts, states)
		}
		st, err := coord.Ledger().Load()
		if err != nil || len(st.PendingLaunches) != 1 || len(st.Records) != 1 {
			t.Fatalf("expected unchanged ledger (1 pending, 1 record), got pending=%d records=%d (err=%v)", len(st.PendingLaunches), len(st.Records), err)
		}
		gotRec := st.Records[expID]
		if gotRec.CurrentState != StateRunning || gotRec.CurrentPct != 10 || gotRec.Receipts[StageRegistration].Status != "confirmed" {
			t.Fatalf("ledger record mutated unexpectedly: %+v", gotRec)
		}

		// Retain normal-mode failure (ReconcileOnly=false) with ErrConfigVerificationFailed.
		normalReq := req
		normalReq.ReconcileOnly = false
		if _, err := coord.LaunchExperiment(t.Context(), normalReq); !errors.Is(err, ErrConfigVerificationFailed) {
			t.Fatalf("LaunchExperiment(normal, confirmed+404) err = %v, want ErrConfigVerificationFailed", err)
		}
	})

	// 2. Non-reconcilable remote states return ErrLaunchRequiresMutation with 0 POSTs and preserve PendingLaunch.
	mutatingCases := []struct {
		name    string
		state   string
		pct     int
		wantErr error
	}{
		{"paused_0", StatePaused, 0, ErrLaunchRequiresMutation},
		{"paused_10_no_prior_activation", StatePaused, 10, ErrLaunchRequiresMutation},
		{"draft_0", StateDraft, 0, ErrLaunchRequiresMutation},
		{"running_0_no_prior_activation", StateRunning, 0, ErrLaunchRequiresMutation},
		{"baking_0_no_prior_activation", StateBaking, 0, ErrLaunchRequiresMutation},
		{"awaiting_grad_no_prior_activation", StateAwaitingGraduationApproval, 10, ErrConfigVerificationFailed},
	}
	for _, tc := range mutatingCases {
		t.Run("requires_mutation_"+tc.name, func(t *testing.T) {
			srv := newMockNectereServer(t)
			client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
			if err != nil {
				t.Fatal(err)
			}
			coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{Client: client, StateDir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			req := newReq("RO-" + tc.name)
			expID := seedIntent(t, coord.Ledger(), req)
			putServerSpec(srv, expID, req, tc.state, tc.pct, nil)

			if _, err := coord.LaunchExperiment(t.Context(), req); !errors.Is(err, tc.wantErr) {
				t.Fatalf("%s: LaunchExperiment(ReconcileOnly) err = %v, want %v", tc.name, err, tc.wantErr)
			}
			srv.mu.Lock()
			posts, pcts, states := srv.postCount, srv.pctCalls, srv.stateCalls
			srv.mu.Unlock()
			if posts != 0 || pcts != 0 || states != 0 {
				t.Fatalf("%s: expected 0 mutations, got post=%d pct=%d state=%d", tc.name, posts, pcts, states)
			}
			if _, ok, err := coord.Ledger().GetPendingLaunch(expID); err != nil || !ok {
				t.Fatalf("%s: expected existing PendingLaunch preserved intact, ok=%v err=%v", tc.name, ok, err)
			}
			st, err := coord.Ledger().Load()
			if err != nil || len(st.Records) != 0 {
				t.Fatalf("%s: expected 0 Records written, got %d (err=%v)", tc.name, len(st.Records), err)
			}
		})
	}

	// 3. Read-only reconcilable states commit locally cleanly with Reconciled:true and 0 POSTs.
	reconcileCases := []struct {
		name  string
		state string
		pct   int
		tr    []ExperimentTransition
	}{
		{"running_10", StateRunning, 10, nil},
		{"paused_0_with_prior_activation", StatePaused, 0, []ExperimentTransition{{
			Action: "activate", FromState: StatePaused, ToState: StateRunning, FromPct: 10, ToPct: 10,
		}}},
		{"terminal_rolled_back", StateRolledBack, 0, nil},
		{"terminal_killed", StateKilled, 0, nil},
	}
	for _, tc := range reconcileCases {
		t.Run("reconciles_readonly_"+tc.name, func(t *testing.T) {
			srv := newMockNectereServer(t)
			client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
			if err != nil {
				t.Fatal(err)
			}
			coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{Client: client, StateDir: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			req := newReq("RO-" + tc.name)
			expID := seedIntent(t, coord.Ledger(), req)
			putServerSpec(srv, expID, req, tc.state, tc.pct, tc.tr)

			res, err := coord.LaunchExperiment(t.Context(), req)
			if err != nil {
				t.Fatalf("%s: LaunchExperiment(ReconcileOnly) unexpected err: %v", tc.name, err)
			}
			if !res.Reconciled || res.Created || res.Record.CurrentState != tc.state || res.Record.CurrentPct != tc.pct {
				t.Fatalf("%s: unexpected LaunchResult = %+v", tc.name, res)
			}
			srv.mu.Lock()
			posts, pcts, states := srv.postCount, srv.pctCalls, srv.stateCalls
			srv.mu.Unlock()
			if posts != 0 || pcts != 0 || states != 0 {
				t.Fatalf("%s: expected 0 mutations, got post=%d pct=%d state=%d", tc.name, posts, pcts, states)
			}
			if _, ok, err := coord.Ledger().GetPendingLaunch(expID); err != nil || ok {
				t.Fatalf("%s: expected PendingLaunch cleared, ok=%v err=%v", tc.name, ok, err)
			}
			if rec, ok, err := coord.Ledger().Get(expID); err != nil || !ok || rec.CurrentState != tc.state {
				t.Fatalf("%s: expected committed record state=%q, got %+v ok=%v err=%v", tc.name, tc.state, rec, ok, err)
			}
		})
	}
}

func ptrBool(v bool) *bool { return &v }
