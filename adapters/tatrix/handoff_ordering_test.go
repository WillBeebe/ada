package tatrix

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	coretatrix "github.com/WillBeebe/ada/tatrix"
)

func baseOrderingLaunchRequest(nodeID string) LaunchRequest {
	return LaunchRequest{
		Campaign:          "ada07-prod",
		NodeID:            nodeID,
		FlagKey:           "ada." + nodeID + ".flag",
		Layer:             "ada-tatrix",
		LayerMode:         "orthogonal",
		PrimaryMetric:     "trimmed_mean_cost_usd",
		HypothesisVersion: 1,
		CandidateDigest:   "sha256:cand-" + nodeID,
		BaselineDigest:    "sha256:base-000",
		RollbackRef:       "pin:base-000",
		Creator:           "tatrix-supervisor",
		PolicyRev:         "rev-4",
		ControlDefaultOff: true,
		SmokeTested:       true,
		RampSteps:         []int{10, 25, 50, 75, 100},
		MaxTrials:         200,
		MaxCostUSD:        25.0,
		MaxDurationSec:    86400,
	}
}

func TestLaunchNoExposureOnFailedStagedGET(t *testing.T) {
	srv := newMockNectereServer(t)
	// Call 1 = pre-launch reconcile GET (404), Call 2 = staged verification GET -> inject 504 timeout!
	srv.failGetAtCall = 2

	client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
		Client:   client,
		StateDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}

	req := baseOrderingLaunchRequest("A1")
	expID := ExperimentKey(req.Campaign, req.NodeID, req.HypothesisVersion, req.CandidateDigest, req.BaselineDigest)

	// First attempt stages paused at 0%, then fails on staged verification GET.
	if _, err := coord.LaunchExperiment(t.Context(), req); err == nil {
		t.Fatal("expected LaunchExperiment to fail when staged verification GET times out")
	}

	// Assert ZERO traffic exposure occurred: no /pct or /state calls, stored state is paused at 0%, 0 ledger records.
	srv.mu.Lock()
	postCnt, pctCnt, stateCnt := srv.postCount, srv.pctCalls, srv.stateCalls
	stored := *srv.experiments[expID]
	trace1 := slices.Clone(srv.callTrace)
	srv.mu.Unlock()
	if postCnt != 1 || pctCnt != 0 || stateCnt != 0 {
		t.Fatalf("after failed staged GET: post=%d pct=%d state=%d, want 1/0/0 (trace=%v)", postCnt, pctCnt, stateCnt, trace1)
	}
	if stored.State != StatePaused || stored.TreatmentPct != 0 {
		t.Fatalf("stored experiment after failed staged GET = (state=%q, pct=%d), want (paused, 0)", stored.State, stored.TreatmentPct)
	}
	ledger, err := coord.Ledger().Load()
	if err != nil || len(ledger.Records) != 0 {
		t.Fatalf("expected 0 ledger records after failed staged GET, got %d (err=%v)", len(ledger.Records), err)
	}

	// Retry once GET recovers: reconciles staged record WITHOUT duplicate POST, verifies config, activates to 10% running, re-verifies!
	launched, err := coord.LaunchExperiment(t.Context(), req)
	if err != nil {
		t.Fatalf("retry LaunchExperiment after staged GET recovery: %v", err)
	}
	if launched.Created || !launched.Reconciled {
		t.Fatalf("retry Created=%v Reconciled=%v, want false/true", launched.Created, launched.Reconciled)
	}
	if launched.Record.CurrentState != StateRunning || launched.Record.CurrentPct != 10 {
		t.Fatalf("retry record state=%q pct=%d, want running/10", launched.Record.CurrentState, launched.Record.CurrentPct)
	}
	srv.mu.Lock()
	postCnt2, pctCnt2, stateCnt2 := srv.postCount, srv.pctCalls, srv.stateCalls
	trace2 := slices.Clone(srv.callTrace)
	srv.mu.Unlock()
	if postCnt2 != 1 || pctCnt2 != 1 || stateCnt2 != 1 {
		t.Fatalf("after recovery: post=%d pct=%d state=%d, want 1/1/1 (trace=%v)", postCnt2, pctCnt2, stateCnt2, trace2)
	}
	// Verify strict ordering: POST paused:0 -> GET verify -> PCT:10 -> STATE:running -> GET verify!
	wantOrder := []string{
		"GET:" + expID,
		"POST:" + expID + ":paused:0",
		"GET:" + expID,
		"GET:" + expID,
		"PCT:" + expID + ":10",
		"STATE:" + expID + ":running",
		"GET:" + expID,
	}
	if !slices.Equal(trace2, wantOrder) {
		t.Fatalf("HTTP ordering trace = %v, want %v", trace2, wantOrder)
	}
}

func TestLaunchNoActivationOnMismatchedAuditOrMissingScope(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*ExperimentSpec, *ManagementPolicy)
	}{
		{
			name: "require_approval_for_graduate_true",
			mutate: func(e *ExperimentSpec, _ *ManagementPolicy) {
				tr := true
				e.Config.RequireApprovalForGraduate = &tr
			},
		},
		{
			name: "managed_by_not_tatrix",
			mutate: func(_ *ExperimentSpec, p *ManagementPolicy) {
				p.ManagedBy = "manual"
			},
		},
		{
			name: "mismatched_nonempty_creator",
			mutate: func(_ *ExperimentSpec, p *ManagementPolicy) {
				p.Creator = "different-creator"
			},
		},
		{
			name: "mismatched_nonempty_policy_rev",
			mutate: func(_ *ExperimentSpec, p *ManagementPolicy) {
				p.PolicyRev = "rev-999"
			},
		},
		{
			name: "missing_product_scope",
			mutate: func(_ *ExperimentSpec, p *ManagementPolicy) {
				p.AllowedSourceKind = ""
			},
		},
		{
			name: "wrong_source_kind_coding",
			mutate: func(_ *ExperimentSpec, p *ManagementPolicy) {
				p.AllowedSourceKind = SourceKindCoding
			},
		},
		{
			name: "mismatched_flag_key",
			mutate: func(e *ExperimentSpec, _ *ManagementPolicy) {
				e.FlagKey = "ada.wrong.flag"
			},
		},
		{
			name: "mismatched_experiment_id_in_payload",
			mutate: func(e *ExperimentSpec, _ *ManagementPolicy) {
				e.ID = "wrong-exp-id"
			},
		},
		{
			name: "mismatched_ramp_steps",
			mutate: func(e *ExperimentSpec, _ *ManagementPolicy) {
				e.Config.RampSteps = []int{10, 50}
			},
		},
		{
			name: "mismatched_max_trials",
			mutate: func(_ *ExperimentSpec, p *ManagementPolicy) {
				p.MaxTrials = 9999
			},
		},
		{
			name: "mismatched_max_cost_usd",
			mutate: func(_ *ExperimentSpec, p *ManagementPolicy) {
				p.MaxCostUSD = 500.0
			},
		},
		{
			name: "mismatched_max_duration_sec",
			mutate: func(_ *ExperimentSpec, p *ManagementPolicy) {
				p.MaxDurationSec = 12345
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newMockNectereServer(t)
			srv.mutateOnStage = tc.mutate

			client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
			if err != nil {
				t.Fatal(err)
			}
			coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
				Client:   client,
				StateDir: t.TempDir(),
			})
			if err != nil {
				t.Fatal(err)
			}

			req := baseOrderingLaunchRequest("C1")
			expID := ExperimentKey(req.Campaign, req.NodeID, req.HypothesisVersion, req.CandidateDigest, req.BaselineDigest)
			_, err = coord.LaunchExperiment(t.Context(), req)
			if !errors.Is(err, ErrConfigVerificationFailed) {
				t.Fatalf("LaunchExperiment(%s) err = %v, want ErrConfigVerificationFailed", tc.name, err)
			}

			// Assert ZERO activation occurred and ZERO ledger records saved.
			srv.mu.Lock()
			pctCnt, stateCnt := srv.pctCalls, srv.stateCalls
			stored := srv.experiments[expID]
			srv.mu.Unlock()
			if pctCnt != 0 || stateCnt != 0 {
				t.Fatalf("%s: expected 0 activation calls, got pctCalls=%d stateCalls=%d", tc.name, pctCnt, stateCnt)
			}
			if stored != nil && (stored.State != StatePaused || stored.TreatmentPct != 0) {
				t.Fatalf("%s: expected experiment to remain paused at 0%%, got state=%q pct=%d", tc.name, stored.State, stored.TreatmentPct)
			}
			ledger, err := coord.Ledger().Load()
			if err != nil || len(ledger.Records) != 0 {
				t.Fatalf("%s: expected 0 ledger records, got %d (err=%v)", tc.name, len(ledger.Records), err)
			}
		})
	}
}

func TestLaunchReconcilesAmbiguousStagedAndActivatedWrites(t *testing.T) {
	t.Run("mid_activation_crash_before_state_running", func(t *testing.T) {
		srv := newMockNectereServer(t)
		srv.failSetStateBeforePut = true // SetPct(10) commits while paused, then SetState(running) fails before commit!

		client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
		if err != nil {
			t.Fatal(err)
		}
		coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
			Client:   client,
			StateDir: t.TempDir(),
		})
		if err != nil {
			t.Fatal(err)
		}
		req := baseOrderingLaunchRequest("D1")
		if _, err := coord.LaunchExperiment(t.Context(), req); err == nil {
			t.Fatal("expected first launch to fail on SetState before commit")
		}
		// Retry must NOT duplicate POST or SetPct(10); it finishes SetState(running) and verifies!
		res, err := coord.LaunchExperiment(t.Context(), req)
		if err != nil {
			t.Fatalf("retry mid-activation: %v", err)
		}
		if res.Created || !res.Reconciled || res.Record.CurrentState != StateRunning || res.Record.CurrentPct != 10 {
			t.Fatalf("unexpected retry result: %+v", res)
		}
		if srv.postCount != 1 || srv.pctCalls != 1 || srv.stateCalls != 2 {
			t.Fatalf("counts post=%d pct=%d state=%d, want 1/1/2", srv.postCount, srv.pctCalls, srv.stateCalls)
		}
	})

	t.Run("ambiguous_timeout_after_state_running_committed", func(t *testing.T) {
		srv := newMockNectereServer(t)
		srv.failSetStateAfterPut = true // Server commits state=running at 10%, then returns 504!

		client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
		if err != nil {
			t.Fatal(err)
		}
		coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
			Client:   client,
			StateDir: t.TempDir(),
		})
		if err != nil {
			t.Fatal(err)
		}
		req := baseOrderingLaunchRequest("D2")
		if _, err := coord.LaunchExperiment(t.Context(), req); err == nil {
			t.Fatal("expected first launch to return simulated 504 after state activation")
		}
		// Retry sees already-active 10% running, verifies exact config, skips POST/PCT/STATE, records launch!
		res, err := coord.LaunchExperiment(t.Context(), req)
		if err != nil {
			t.Fatalf("retry after committed activation: %v", err)
		}
		if res.Created || !res.Reconciled || res.Record.CurrentState != StateRunning || res.Record.CurrentPct != 10 {
			t.Fatalf("unexpected retry result: %+v", res)
		}
		if srv.postCount != 1 || srv.pctCalls != 1 || srv.stateCalls != 1 {
			t.Fatalf("counts post=%d pct=%d state=%d, want 1/1/1 (zero duplicate mutations)", srv.postCount, srv.pctCalls, srv.stateCalls)
		}
	})

	t.Run("post_activation_config_drift_triggers_emergency_halt", func(t *testing.T) {
		srv := newMockNectereServer(t)
		srv.mutateOnActivate = func(e *ExperimentSpec, _ *ManagementPolicy) {
			tr := true
			e.Config.RequireApprovalForGraduate = &tr
		}
		client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
		if err != nil {
			t.Fatal(err)
		}
		coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
			Client:   client,
			StateDir: t.TempDir(),
		})
		if err != nil {
			t.Fatal(err)
		}
		req := baseOrderingLaunchRequest("D3")
		expID := ExperimentKey(req.Campaign, req.NodeID, req.HypothesisVersion, req.CandidateDigest, req.BaselineDigest)
		if _, err := coord.LaunchExperiment(t.Context(), req); !errors.Is(err, ErrConfigVerificationFailed) {
			t.Fatalf("expected ErrConfigVerificationFailed on post-activation drift, got %v", err)
		}
		// Post-activation drift must trigger emergency halt back to 0% paused and persist NO launch receipt.
		srv.mu.Lock()
		stored := *srv.experiments[expID]
		srv.mu.Unlock()
		if stored.State != StatePaused || stored.TreatmentPct != 0 {
			t.Fatalf("expected emergency halt back to paused/0%%, got state=%q pct=%d", stored.State, stored.TreatmentPct)
		}
		ledger, err := coord.Ledger().Load()
		if err != nil || len(ledger.Records) != 0 {
			t.Fatalf("expected 0 ledger records after post-activation drift halt, got %d (err=%v)", len(ledger.Records), err)
		}
	})
}

func TestReconcileRefusesApplyOnUnrelatedOrUnverifiedIDs(t *testing.T) {
	srv := newMockNectereServer(t)
	tr := true
	fl := false

	// 1. Seed an unrelated manual experiment on Nectere (NOT in Tatrix ledger).
	srv.mu.Lock()
	srv.experiments["manual-unrelated-exp"] = &ExperimentSpec{
		ID:            "manual-unrelated-exp",
		FlagKey:       "manual.flag",
		Layer:         "default",
		LayerMode:     "orthogonal",
		State:         StateRunning,
		PrimaryMetric: "trimmed_mean_cost_usd",
		TreatmentPct:  25,
		Config:        ExperimentConfig{RequireApprovalForGraduate: &tr, RampSteps: []int{10, 25, 50, 75, 100}},
	}
	srv.policies["manual-unrelated-exp"] = &ManagementPolicy{
		ExperimentID: "manual-unrelated-exp",
		ManagedBy:    "human",
		Creator:      "operator",
		PolicyRev:    "manual-1",
	}
	// 2. Seed an unowned Tatrix-labeled experiment on Nectere (NOT in this coordinator's ledger).
	srv.experiments["unowned-tatrix-exp"] = &ExperimentSpec{
		ID:            "unowned-tatrix-exp",
		FlagKey:       "other.tatrix.flag",
		Layer:         "ada-tatrix",
		LayerMode:     "orthogonal",
		State:         StateRunning,
		PrimaryMetric: "trimmed_mean_cost_usd",
		TreatmentPct:  10,
		Config:        ExperimentConfig{RequireApprovalForGraduate: &fl, RampSteps: []int{10, 25, 50, 75, 100}},
	}
	srv.policies["unowned-tatrix-exp"] = &ManagementPolicy{
		ExperimentID:      "unowned-tatrix-exp",
		ManagedBy:         ManagedByTatrix,
		Creator:           "other-controller",
		PolicyRev:         "rev-other",
		AllowedSourceKind: SourceKindProduct,
	}
	srv.mu.Unlock()

	client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
		Client:   client,
		StateDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}

	// Unrelated manual ID with triggerEval=true MUST fail closed with ErrExperimentUnowned and ZERO evaluate calls.
	if _, err := coord.ReconcileExperiment(t.Context(), "manual-unrelated-exp", true); !errors.Is(err, ErrExperimentUnowned) {
		t.Fatalf("ReconcileExperiment(manual, apply=true) err = %v, want ErrExperimentUnowned", err)
	}
	// Unrelated manual ID with triggerEval=false MUST also fail closed with ErrConfigVerificationFailed.
	if _, err := coord.ReconcileExperiment(t.Context(), "manual-unrelated-exp", false); !errors.Is(err, ErrConfigVerificationFailed) {
		t.Fatalf("ReconcileExperiment(manual, apply=false) err = %v, want ErrConfigVerificationFailed", err)
	}
	// Unowned Tatrix-labeled ID with triggerEval=true MUST fail closed with ErrExperimentUnowned and ZERO evaluate calls.
	if _, err := coord.ReconcileExperiment(t.Context(), "unowned-tatrix-exp", true); !errors.Is(err, ErrExperimentUnowned) {
		t.Fatalf("ReconcileExperiment(unowned-tatrix, apply=true) err = %v, want ErrExperimentUnowned", err)
	}
	if srv.evalCount != 0 {
		t.Fatalf("expected 0 EvaluateExperiments calls for unowned/unrelated IDs, got %d", srv.evalCount)
	}

	// Launch a legitimately owned experiment, then drift its stored config on Nectere -> apply MUST be refused before evaluate!
	req := baseOrderingLaunchRequest("E1")
	launched, err := coord.LaunchExperiment(t.Context(), req)
	if err != nil {
		t.Fatalf("LaunchExperiment(E1): %v", err)
	}
	expID := launched.Record.ExperimentID

	driftCases := []struct {
		name  string
		drift func(e *ExperimentSpec, p *ManagementPolicy)
		fix   func(e *ExperimentSpec, p *ManagementPolicy)
	}{
		{
			name:  "policy_rev_drift",
			drift: func(_ *ExperimentSpec, p *ManagementPolicy) { p.PolicyRev = "tampered-rev" },
			fix:   func(_ *ExperimentSpec, p *ManagementPolicy) { p.PolicyRev = req.PolicyRev },
		},
		{
			name:  "missing_product_scope",
			drift: func(_ *ExperimentSpec, p *ManagementPolicy) { p.AllowedSourceKind = "" },
			fix:   func(_ *ExperimentSpec, p *ManagementPolicy) { p.AllowedSourceKind = SourceKindProduct },
		},
		{
			name:  "approval_flipped_true",
			drift: func(e *ExperimentSpec, _ *ManagementPolicy) { e.Config.RequireApprovalForGraduate = &tr },
			fix:   func(e *ExperimentSpec, _ *ManagementPolicy) { e.Config.RequireApprovalForGraduate = &fl },
		},
		{
			name:  "max_trials_drift",
			drift: func(_ *ExperimentSpec, p *ManagementPolicy) { p.MaxTrials = 5000 },
			fix:   func(_ *ExperimentSpec, p *ManagementPolicy) { p.MaxTrials = req.MaxTrials },
		},
	}

	for _, dc := range driftCases {
		srv.mu.Lock()
		dc.drift(srv.experiments[expID], srv.policies[expID])
		srv.mu.Unlock()

		if _, err := coord.ReconcileExperiment(t.Context(), expID, true); !errors.Is(err, ErrConfigVerificationFailed) {
			t.Fatalf("ReconcileExperiment(%s, apply=true) err = %v, want ErrConfigVerificationFailed", dc.name, err)
		}
		if srv.evalCount != 0 {
			t.Fatalf("%s: expected 0 EvaluateExperiments calls on drifted config, got %d", dc.name, srv.evalCount)
		}

		srv.mu.Lock()
		dc.fix(srv.experiments[expID], srv.policies[expID])
		srv.mu.Unlock()
	}

	// Verify paused owned experiment also does not invoke EvaluateExperiments(Apply=true).
	srv.mu.Lock()
	srv.experiments[expID].State = StatePaused
	srv.mu.Unlock()
	resPaused, err := coord.ReconcileExperiment(t.Context(), expID, true)
	if err != nil {
		t.Fatalf("ReconcileExperiment(paused, apply=true): %v", err)
	}
	if resPaused.Evaluated || srv.evalCount != 0 {
		t.Fatalf("paused experiment must not invoke Apply=true: Evaluated=%v evalCount=%d", resPaused.Evaluated, srv.evalCount)
	}
}

func TestForeignTatrixReadOnlyLookupThenApplyRefused(t *testing.T) {
	srv := newMockNectereServer(t)
	fl := false

	srv.mu.Lock()
	srv.experiments["foreign-tatrix-running"] = &ExperimentSpec{
		ID:            "foreign-tatrix-running",
		FlagKey:       "foreign.flag.a",
		Layer:         "ada-tatrix",
		LayerMode:     "orthogonal",
		State:         StateRunning,
		PrimaryMetric: "trimmed_mean_cost_usd",
		TreatmentPct:  10,
		Config:        ExperimentConfig{RequireApprovalForGraduate: &fl, RampSteps: []int{10, 25, 50, 75, 100}},
	}
	srv.policies["foreign-tatrix-running"] = &ManagementPolicy{
		ExperimentID:      "foreign-tatrix-running",
		ManagedBy:         ManagedByTatrix,
		Creator:           "foreign-controller",
		PolicyRev:         "rev-foreign-1",
		AllowedSourceKind: SourceKindProduct,
	}
	srv.experiments["foreign-tatrix-killed"] = &ExperimentSpec{
		ID:            "foreign-tatrix-killed",
		FlagKey:       "foreign.flag.b",
		Layer:         "ada-tatrix",
		LayerMode:     "orthogonal",
		State:         StateKilled,
		PrimaryMetric: "trimmed_mean_cost_usd",
		TreatmentPct:  0,
		Config:        ExperimentConfig{RequireApprovalForGraduate: &fl, RampSteps: []int{10, 25, 50, 75, 100}},
	}
	srv.policies["foreign-tatrix-killed"] = &ManagementPolicy{
		ExperimentID:      "foreign-tatrix-killed",
		ManagedBy:         ManagedByTatrix,
		Creator:           "foreign-controller",
		PolicyRev:         "rev-foreign-1",
		AllowedSourceKind: SourceKindProduct,
	}
	srv.mu.Unlock()

	client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
	if err != nil {
		t.Fatal(err)
	}
	var rollbackInvoked bool
	coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
		Client:   client,
		StateDir: t.TempDir(),
		RollbackFn: func(_ context.Context, _, _, _ string, _ ...coretatrix.RunOptions) (coretatrix.Report, error) {
			rollbackInvoked = true
			return coretatrix.Report{}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Read-only lookup on a foreign Tatrix ID must be strictly observational (zero ledger writes).
	obs, err := coord.ReconcileExperiment(t.Context(), "foreign-tatrix-running", false)
	if err != nil {
		t.Fatalf("read-only ReconcileExperiment(foreign, false): %v", err)
	}
	if !obs.Observational || obs.Evaluated || obs.TriggeredRollback {
		t.Fatalf("expected Observational=true Evaluated=false TriggeredRollback=false, got %+v", obs)
	}
	ledger, err := coord.Ledger().Load()
	if err != nil || len(ledger.Records) != 0 {
		t.Fatalf("foreign read-only lookup polluted ledger: records=%d err=%v", len(ledger.Records), err)
	}

	// 2. Subsequent ReconcileExperiment(foreign, true) MUST still reject with ErrExperimentUnowned and 0 apply calls!
	if _, err := coord.ReconcileExperiment(t.Context(), "foreign-tatrix-running", true); !errors.Is(err, ErrExperimentUnowned) {
		t.Fatalf("ReconcileExperiment(foreign, true) after read-only lookup err = %v, want ErrExperimentUnowned", err)
	}

	// 3. ReconcileAllActive(true) MUST NOT evaluate the foreign ID either (0 apply calls)!
	allRes, err := coord.ReconcileAllActive(t.Context(), true)
	if err != nil {
		t.Fatalf("ReconcileAllActive(true): %v", err)
	}
	if len(allRes) != 0 || srv.evalCount != 0 {
		t.Fatalf("expected 0 reconciled results and 0 evaluate calls, got len=%d evalCount=%d", len(allRes), srv.evalCount)
	}

	// 4. Read-only lookup on a foreign killed Tatrix ID must trigger ZERO rollback side effects and ZERO ledger writes.
	obsKill, err := coord.ReconcileExperiment(t.Context(), "foreign-tatrix-killed", false)
	if err != nil {
		t.Fatalf("read-only ReconcileExperiment(foreign-killed, false): %v", err)
	}
	if !obsKill.Observational || obsKill.TriggeredRollback || rollbackInvoked {
		t.Fatalf("foreign killed lookup caused local rollback side effects: obs=%+v rollbackInvoked=%v", obsKill, rollbackInvoked)
	}
	ledger2, err := coord.Ledger().Load()
	if err != nil || len(ledger2.Records) != 0 {
		t.Fatalf("foreign killed lookup polluted ledger: records=%d err=%v", len(ledger2.Records), err)
	}
}

func TestLaunchPreservesOperatorPauseOnRepeatedLaunch(t *testing.T) {
	t.Run("operator_pause_at_10pct_after_confirmed_launch", func(t *testing.T) {
		srv := newMockNectereServer(t)
		client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
		if err != nil {
			t.Fatal(err)
		}
		coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
			Client:   client,
			StateDir: t.TempDir(),
		})
		if err != nil {
			t.Fatal(err)
		}
		req := baseOrderingLaunchRequest("P1")
		launched, err := coord.LaunchExperiment(t.Context(), req)
		if err != nil {
			t.Fatalf("initial LaunchExperiment: %v", err)
		}
		expID := launched.Record.ExperimentID
		if !launched.Created || launched.Record.CurrentState != StateRunning || launched.Record.CurrentPct != 10 {
			t.Fatalf("unexpected initial launch: %+v", launched)
		}

		// Operator deliberately pauses the confirmed experiment via Nectere (leaving 10%).
		if _, err := client.SetExperimentState(t.Context(), expID, SetStateRequest{
			State:  StatePaused,
			Actor:  "human-operator",
			Reason: "operator_manual_pause",
		}); err != nil {
			t.Fatalf("operator pause: %v", err)
		}
		srv.mu.Lock()
		postBefore, pctBefore, stateBefore := srv.postCount, srv.pctCalls, srv.stateCalls
		srv.mu.Unlock()

		// Repeated LaunchExperiment MUST NOT resume traffic or mutate Nectere.
		again, err := coord.LaunchExperiment(t.Context(), req)
		if err != nil {
			t.Fatalf("repeated LaunchExperiment after operator pause: %v", err)
		}
		if again.Created || !again.Reconciled || again.Record.CurrentState != StatePaused || again.Record.CurrentPct != 10 {
			t.Fatalf("expected paused state preserved on repeated launch, got %+v", again)
		}
		srv.mu.Lock()
		postAfter, pctAfter, stateAfter := srv.postCount, srv.pctCalls, srv.stateCalls
		stored := *srv.experiments[expID]
		srv.mu.Unlock()
		if postAfter != postBefore || pctAfter != pctBefore || stateAfter != stateBefore {
			t.Fatalf("repeated launch mutated paused experiment: post %d->%d pct %d->%d state %d->%d",
				postBefore, postAfter, pctBefore, pctAfter, stateBefore, stateAfter)
		}
		if stored.State != StatePaused || stored.TreatmentPct != 10 {
			t.Fatalf("Nectere state after repeated launch = (%q, %d), want (paused, 10)", stored.State, stored.TreatmentPct)
		}
	})

	t.Run("operator_pause_at_0pct_after_confirmed_launch", func(t *testing.T) {
		srv := newMockNectereServer(t)
		client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
		if err != nil {
			t.Fatal(err)
		}
		coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
			Client:   client,
			StateDir: t.TempDir(),
		})
		if err != nil {
			t.Fatal(err)
		}
		req := baseOrderingLaunchRequest("P2")
		launched, err := coord.LaunchExperiment(t.Context(), req)
		if err != nil {
			t.Fatalf("initial LaunchExperiment: %v", err)
		}
		expID := launched.Record.ExperimentID

		// Operator pauses AND drops traffic to 0%.
		zero := 0
		if _, err := client.SetExperimentPct(t.Context(), expID, SetPctRequest{
			TreatmentPct: &zero,
			Actor:        "human-operator",
			Reason:       "operator_halt_zero",
		}); err != nil {
			t.Fatalf("operator set pct 0: %v", err)
		}
		if _, err := client.SetExperimentState(t.Context(), expID, SetStateRequest{
			State:  StatePaused,
			Actor:  "human-operator",
			Reason: "operator_halt_pause",
		}); err != nil {
			t.Fatalf("operator pause: %v", err)
		}
		srv.mu.Lock()
		postBefore, pctBefore, stateBefore := srv.postCount, srv.pctCalls, srv.stateCalls
		srv.mu.Unlock()

		// Repeated LaunchExperiment MUST NOT re-activate to 10% running!
		again, err := coord.LaunchExperiment(t.Context(), req)
		if err != nil {
			t.Fatalf("repeated LaunchExperiment after operator 0%% pause: %v", err)
		}
		if again.Created || !again.Reconciled || again.Record.CurrentState != StatePaused || again.Record.CurrentPct != 0 {
			t.Fatalf("expected paused/0%% preserved, got %+v", again)
		}
		if again.Record.Receipts[StageRegistration].TreatmentPct != 10 {
			t.Fatalf("historical StageRegistration receipt pct overwritten: got %d, want 10", again.Record.Receipts[StageRegistration].TreatmentPct)
		}
		srv.mu.Lock()
		postAfter, pctAfter, stateAfter := srv.postCount, srv.pctCalls, srv.stateCalls
		stored := *srv.experiments[expID]
		srv.mu.Unlock()
		if postAfter != postBefore || pctAfter != pctBefore || stateAfter != stateBefore {
			t.Fatalf("repeated launch resumed 0%%-paused experiment: post %d->%d pct %d->%d state %d->%d",
				postBefore, postAfter, pctBefore, pctAfter, stateBefore, stateAfter)
		}
		if stored.State != StatePaused || stored.TreatmentPct != 0 {
			t.Fatalf("Nectere state = (%q, %d), want (paused, 0)", stored.State, stored.TreatmentPct)
		}
	})

	t.Run("operator_pause_after_post_activation_crash_before_ledger_commit", func(t *testing.T) {
		srv := newMockNectereServer(t)
		srv.failSetStateAfterPut = true // Activation commits running/10%, then returns 504 before ledger commit!

		client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
		if err != nil {
			t.Fatal(err)
		}
		coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
			Client:   client,
			StateDir: t.TempDir(),
		})
		if err != nil {
			t.Fatal(err)
		}
		req := baseOrderingLaunchRequest("P3")
		expID := ExperimentKey(req.Campaign, req.NodeID, req.HypothesisVersion, req.CandidateDigest, req.BaselineDigest)
		if _, err := coord.LaunchExperiment(t.Context(), req); err == nil {
			t.Fatal("expected initial launch to return simulated 504 after activation")
		}

		// Operator pauses the already-activated experiment before Tatrix retries!
		zero := 0
		if _, err := client.SetExperimentPct(t.Context(), expID, SetPctRequest{TreatmentPct: &zero, Actor: "operator", Reason: "pause"}); err != nil {
			t.Fatal(err)
		}
		if _, err := client.SetExperimentState(t.Context(), expID, SetStateRequest{State: StatePaused, Actor: "operator", Reason: "pause"}); err != nil {
			t.Fatal(err)
		}
		srv.mu.Lock()
		postBefore, pctBefore, stateBefore := srv.postCount, srv.pctCalls, srv.stateCalls
		srv.mu.Unlock()

		// Retry sees prior activation history on Nectere -> preserves operator pause with ZERO activation calls!
		res, err := coord.LaunchExperiment(t.Context(), req)
		if err != nil {
			t.Fatalf("retry after operator pause: %v", err)
		}
		if res.Created || !res.Reconciled || res.Record.CurrentState != StatePaused || res.Record.CurrentPct != 0 {
			t.Fatalf("expected paused/0%% preserved on retry, got %+v", res)
		}
		srv.mu.Lock()
		postAfter, pctAfter, stateAfter := srv.postCount, srv.pctCalls, srv.stateCalls
		srv.mu.Unlock()
		if postAfter != postBefore || pctAfter != pctBefore || stateAfter != stateBefore {
			t.Fatalf("retry re-activated operator-paused experiment: post %d->%d pct %d->%d state %d->%d",
				postBefore, postAfter, pctBefore, pctAfter, stateBefore, stateAfter)
		}
		if _, pending, err := coord.Ledger().GetPendingLaunch(expID); err != nil || pending {
			t.Fatalf("expected PendingLaunchIntent cleared after reconciliation, got pending=%v err=%v", pending, err)
		}
	})
}

func TestLaunchRefusesForeignActivatedIDWithNoIntent(t *testing.T) {
	cases := []struct {
		name  string
		state string
		pct   int
	}{
		{name: "foreign_running_10pct", state: StateRunning, pct: 10},
		{name: "foreign_paused_after_prior_activation", state: StatePaused, pct: 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newMockNectereServer(t)
			req := baseOrderingLaunchRequest("F9")
			expID := ExperimentKey(req.Campaign, req.NodeID, req.HypothesisVersion, req.CandidateDigest, req.BaselineDigest)
			fl := false

			// Seed a remote experiment matching req's deterministic key with prior activation history,
			// but with ZERO local registration and ZERO pending launch intent in this coordinator.
			srv.mu.Lock()
			srv.experiments[expID] = &ExperimentSpec{
				ID:            expID,
				FlagKey:       req.FlagKey,
				Layer:         req.Layer,
				LayerMode:     req.LayerMode,
				State:         tc.state,
				PrimaryMetric: req.PrimaryMetric,
				TreatmentPct:  tc.pct,
				Config: ExperimentConfig{
					RequireApprovalForGraduate: &fl,
					RampSteps:                  slices.Clone(req.RampSteps),
				},
			}
			srv.policies[expID] = &ManagementPolicy{
				ExperimentID:      expID,
				ManagedBy:         ManagedByTatrix,
				Creator:           req.Creator,
				PolicyRev:         req.PolicyRev,
				AllowedSourceKind: SourceKindProduct,
				MaxTrials:         req.MaxTrials,
				MaxCostUSD:        req.MaxCostUSD,
				MaxDurationSec:    req.MaxDurationSec,
			}
			srv.transitions[expID] = []ExperimentTransition{
				{ExperimentID: expID, Action: "manual_running", FromState: StatePaused, ToState: StateRunning, FromPct: 10, ToPct: 10},
			}
			srv.mu.Unlock()

			client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
			if err != nil {
				t.Fatal(err)
			}
			coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
				Client:   client,
				StateDir: t.TempDir(),
			})
			if err != nil {
				t.Fatal(err)
			}

			if _, err := coord.LaunchExperiment(t.Context(), req); !errors.Is(err, ErrExperimentUnowned) {
				t.Fatalf("LaunchExperiment(%s) err = %v, want ErrExperimentUnowned", tc.name, err)
			}

			// Assert ZERO ledger writes and ZERO Nectere mutations occurred.
			ledger, err := coord.Ledger().Load()
			if err != nil {
				t.Fatal(err)
			}
			if len(ledger.Records) != 0 || len(ledger.PendingLaunches) != 0 {
				t.Fatalf("%s: expected 0 ledger records and 0 pending intents, got records=%d pending=%d",
					tc.name, len(ledger.Records), len(ledger.PendingLaunches))
			}
			srv.mu.Lock()
			postCnt, pctCnt, stateCnt, evalCnt := srv.postCount, srv.pctCalls, srv.stateCalls, srv.evalCount
			srv.mu.Unlock()
			if postCnt != 0 || pctCnt != 0 || stateCnt != 0 || evalCnt != 0 {
				t.Fatalf("%s: expected 0 mutations, got post=%d pct=%d state=%d eval=%d",
					tc.name, postCnt, pctCnt, stateCnt, evalCnt)
			}
		})
	}
}

func TestLaunchRejectsChangedCandidatePinAndRollbackInvalidatesOnlyOriginalPin(t *testing.T) {
	srv := newMockNectereServer(t)
	stateDir := t.TempDir()

	makeNode := func(id string, after []string, group string) coretatrix.Node {
		return coretatrix.Node{
			ID:                     id,
			After:                  after,
			Title:                  id,
			Hypothesis:             "Hypothesis for " + id,
			Comparator:             "control",
			PrimaryMetric:          "quality_score",
			ExposureWindow:         "24h",
			StoppingRule:           "msprt_alpha_0.05",
			ExpectedCostMillicents: 100,
			RollbackPath:           "pin:base",
			OverlapGroup:           group,
		}
	}
	g := coretatrix.Graph{
		Campaign: "pin-immutability",
		Nodes: []coretatrix.Node{
			makeNode("F1", nil, "base"),
			makeNode("A1", []string{"F1"}, "track-a"),
			makeNode("A2", []string{"A1"}, "track-a"),
			makeNode("B1", []string{"F1"}, "track-b"),
			makeNode("B2", []string{"B1"}, "track-b"),
		},
	}
	trial := func(_ context.Context, req coretatrix.Request) (coretatrix.Result, error) {
		return coretatrix.Result{
			Decision:     "advance",
			Candidate:    req.ID + "-cand",
			Evidence:     "sha256:ev-" + req.ID,
			Reason:       "win",
			InterfaceOK:  true,
			WinTier:      1,
			OverlapGroup: "track-" + strings.ToLower(req.ID[:1]),
		}, nil
	}
	rep, err := coretatrix.RunWithOptions(t.Context(), stateDir, g, "eval-pin-imm", trial, coretatrix.RunOptions{
		AutoAdoptWins: true,
	})
	if err != nil {
		t.Fatalf("tatrix.RunWithOptions: %v", err)
	}
	var a1Pin, b1Pin string
	for _, e := range rep.Entries {
		if e.ID == "A1" {
			a1Pin = e.CandidatePin
		}
		if e.ID == "B1" {
			b1Pin = e.CandidatePin
		}
	}
	if a1Pin == "" || b1Pin == "" || a1Pin == b1Pin {
		t.Fatalf("expected distinct non-empty CAS pins for A1 and B1, got a1=%q b1=%q", a1Pin, b1Pin)
	}

	client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
		Client:   client,
		StateDir: stateDir,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Launch A1 with original a1Pin.
	origReq := baseOrderingLaunchRequest("A1")
	origReq.Campaign = "pin-immutability"
	origReq.CandidatePin = a1Pin
	launched, err := coord.LaunchExperiment(t.Context(), origReq)
	if err != nil {
		t.Fatalf("initial LaunchExperiment(A1): %v", err)
	}
	expID := launched.Record.ExperimentID

	srv.mu.Lock()
	postBefore, pctBefore, stateBefore := srv.postCount, srv.pctCalls, srv.stateCalls
	srv.mu.Unlock()

	// 2. Repeat launch with IDENTICAL deterministic key but CHANGED CandidatePin (b1Pin) -> MUST reject without writes!
	conflictPinReq := origReq
	conflictPinReq.CandidatePin = b1Pin
	if _, err := coord.LaunchExperiment(t.Context(), conflictPinReq); !errors.Is(err, ErrLaunchIdentityConflict) {
		t.Fatalf("LaunchExperiment with changed CandidatePin err = %v, want ErrLaunchIdentityConflict", err)
	}

	// Also test changed CandidateDigest with explicit same ExperimentID -> MUST reject without writes!
	conflictDigestReq := origReq
	conflictDigestReq.ExperimentID = expID
	conflictDigestReq.CandidateDigest = "sha256:different-digest"
	if _, err := coord.LaunchExperiment(t.Context(), conflictDigestReq); !errors.Is(err, ErrLaunchIdentityConflict) {
		t.Fatalf("LaunchExperiment with changed CandidateDigest err = %v, want ErrLaunchIdentityConflict", err)
	}

	// Verify ZERO Nectere mutations and stored CandidatePin remains original a1Pin!
	srv.mu.Lock()
	postAfter, pctAfter, stateAfter := srv.postCount, srv.pctCalls, srv.stateCalls
	srv.mu.Unlock()
	if postAfter != postBefore || pctAfter != pctBefore || stateAfter != stateBefore {
		t.Fatalf("conflicting launch mutated Nectere: post %d->%d pct %d->%d state %d->%d",
			postBefore, postAfter, pctBefore, pctAfter, stateBefore, stateAfter)
	}
	storedRec, ok, err := coord.Ledger().Get(expID)
	if err != nil || !ok {
		t.Fatalf("ledger.Get(%s): ok=%v err=%v", expID, ok, err)
	}
	if storedRec.CandidatePin != a1Pin {
		t.Fatalf("stored CandidatePin = %q, want original %q", storedRec.CandidatePin, a1Pin)
	}

	// 3. Also verify PendingLaunchIntent rejects changed CandidatePin on retry without writes.
	srvPending := newMockNectereServer(t)
	srvPending.failGetAtCall = 2 // fail staged GET so PendingLaunchIntent stays open
	cPend, err := NewClient(ClientConfig{BaseURL: srvPending.URL(), Token: testAuthToken})
	if err != nil {
		t.Fatal(err)
	}
	coordPend, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
		Client:   cPend,
		StateDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coordPend.LaunchExperiment(t.Context(), origReq); err == nil {
		t.Fatal("expected staged GET failure to leave open pending launch")
	}
	if _, err := coordPend.LaunchExperiment(t.Context(), conflictPinReq); !errors.Is(err, ErrLaunchIdentityConflict) {
		t.Fatalf("retry against open pending intent with changed CandidatePin err = %v, want ErrLaunchIdentityConflict", err)
	}
	if srvPending.pctCalls != 0 || srvPending.stateCalls != 0 {
		t.Fatalf("conflicting retry against pending intent triggered activation: pct=%d state=%d", srvPending.pctCalls, srvPending.stateCalls)
	}

	// 4. Rollback expID -> ONLY original a1Pin (invalidating A2) may be rolled back; B1/B2 MUST stay intact!
	rb, err := coord.RollbackExperiment(t.Context(), expID, "verify_original_pin_only", "operator")
	if err != nil {
		t.Fatalf("RollbackExperiment(%s): %v", expID, err)
	}
	if !rb.TatrixRolledBack {
		t.Fatal("expected Tatrix selective rollback to execute")
	}
	if !slices.Equal(rb.InvalidatedChildren, []string{"A2"}) {
		t.Fatalf("InvalidatedChildren = %v, want [A2] only", rb.InvalidatedChildren)
	}
	afterStatus, err := coretatrix.Status(t.Context(), stateDir, "", false)
	if err != nil {
		t.Fatalf("tatrix.Status: %v", err)
	}
	for _, e := range afterStatus.Entries {
		if (e.ID == "B1" || e.ID == "B2") && e.StaleReason != "" {
			t.Fatalf("unrelated branch %s was invalidated (%s); conflicting b1Pin must NEVER be rolled back", e.ID, e.StaleReason)
		}
	}
}
