package tatrix

import (
	"context"
	"strings"
	"testing"
	"time"
)

func testEvoNode(id string, after ...string) Node {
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
		Kind:                   "experiment",
		Target:                 TargetOffline,
		Origin:                 OriginUser,
	}
}

func TestNectereEvolutionAdvisorSoakAnd7dExpiry(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	pol := DefaultStandingAuthorization("operator")
	g := Graph{
		Campaign: "evo-soak",
		Policy:   &pol,
		Nodes: []Node{
			testEvoNode("primary"),
			{
				ID:                     "primary.confirm",
				After:                  []string{"primary"},
				Hypothesis:             "holdout",
				Baseline:               "control",
				Comparator:             "control-v1",
				PrimaryMetric:          "quality_score",
				ExposureWindow:         "24h",
				StoppingRule:           "sprt",
				ExpectedCostMillicents: 100,
				RollbackPath:           "revert",
				Kind:                   "replication",
				HoldoutConfirmation:    true,
			},
		},
	}

	reqBase := AdvisorRequest{
		Campaign:      g.Campaign,
		AffectedNodes: []string{"primary", "primary.confirm"},
		Graph:         g,
		EntryStates: map[string]Entry{
			"primary":         {ID: "primary", Status: "running"},
			"primary.confirm": {ID: "primary.confirm", Status: "running"},
		},
		NodeStats: map[string]NodeStatsSnapshot{
			"primary": {
				NodeID:           "primary",
				EvidenceVersion:  1,
				ControlSamples:   25,
				TreatmentSamples: 25,
				AbsoluteLift:     0.0,
			},
			"primary.confirm": {
				NodeID:           "primary.confirm",
				EvidenceVersion:  1,
				ControlSamples:   25,
				TreatmentSamples: 25,
				AbsoluteLift:     -0.01,
			},
		},
	}

	// 23h59m soak: must emit no_change (soaking) even with >=20 samples and zero lift.
	adv23h59 := NectereEvolutionAdvisor{
		Now:           func() time.Time { return t0.Add(23*time.Hour + 59*time.Minute) },
		NodeStartedAt: map[string]time.Time{"primary": t0, "primary.confirm": t0},
	}
	dec, err := adv23h59.Advise(context.Background(), reqBase)
	if err != nil {
		t.Fatal(err)
	}
	if len(dec.Actions) != 1 || dec.Actions[0].Kind != ActionNoChange || !strings.Contains(dec.Actions[0].Reason, "soaking") {
		t.Fatalf("expected soaking no_change at 23h59m, got %+v", dec.Actions)
	}

	// 7d elapsed with both arms >= 20 and no positive lift: retires non-holdout ONLY; holdout never retired mid-run.
	adv7d := NectereEvolutionAdvisor{
		Now:           func() time.Time { return t0.Add(7 * 24 * time.Hour) },
		NodeStartedAt: map[string]time.Time{"primary": t0, "primary.confirm": t0},
	}
	dec7d, err := adv7d.Advise(context.Background(), reqBase)
	if err != nil {
		t.Fatal(err)
	}
	if len(dec7d.Actions) != 1 || dec7d.Actions[0].Kind != ActionRetire || dec7d.Actions[0].TargetNodeID != "primary" || dec7d.Actions[0].Reason != "bounded_no_win_expiry" {
		t.Fatalf("expected bounded_no_win_expiry on primary only, got %+v", dec7d.Actions)
	}

	// Nearest exceptions: under-sampled (<20) OR positive lift at 7d must NOT expire.
	reqLowSamples := reqBase
	reqLowSamples.NodeStats = map[string]NodeStatsSnapshot{
		"primary": {NodeID: "primary", EvidenceVersion: 1, ControlSamples: 19, TreatmentSamples: 25, AbsoluteLift: 0.0},
	}
	decLow, err := adv7d.Advise(context.Background(), reqLowSamples)
	if err != nil {
		t.Fatal(err)
	}
	if len(decLow.Actions) != 1 || decLow.Actions[0].Kind != ActionNoChange {
		t.Fatalf("expected no_change when control < MinSamplesPerArm, got %+v", decLow.Actions)
	}

	reqPositive := reqBase
	reqPositive.NodeStats = map[string]NodeStatsSnapshot{
		"primary": {NodeID: "primary", EvidenceVersion: 1, ControlSamples: 25, TreatmentSamples: 25, AbsoluteLift: 0.05},
	}
	decPos, err := adv7d.Advise(context.Background(), reqPositive)
	if err != nil {
		t.Fatal(err)
	}
	if len(decPos.Actions) != 1 || decPos.Actions[0].Kind != ActionNoChange {
		t.Fatalf("expected no_change when lift > 0 at 7d, got %+v", decPos.Actions)
	}
}

func TestNectereEvolutionAdvisorImmediateSafetyRetirePreservesHedge(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	pol := DefaultStandingAuthorization("operator")
	g := Graph{
		Campaign: "safety-hedge",
		Policy:   &pol,
		Nodes: []Node{
			testEvoNode("primary"),
			testEvoNode("primary.hedge"),
		},
	}
	adv := NectereEvolutionAdvisor{
		Now:           func() time.Time { return t0.Add(15 * time.Minute) }, // < 24h soak
		NodeStartedAt: map[string]time.Time{"primary": t0, "primary.hedge": t0},
	}
	dec, err := adv.Advise(context.Background(), AdvisorRequest{
		Campaign:      g.Campaign,
		AffectedNodes: []string{"primary", "primary.hedge"},
		Graph:         g,
		EntryStates: map[string]Entry{
			"primary":       {ID: "primary", Status: "running"},
			"primary.hedge": {ID: "primary.hedge", Status: "running"},
		},
		NodeStats: map[string]NodeStatsSnapshot{
			"primary": {
				NodeID:           "primary",
				EvidenceVersion:  1,
				ControlSamples:   5,
				TreatmentSamples: 5,
				ErrorRate:        0.22, // exceeds MaxErrorRate 0.05
			},
			"primary.hedge": {
				NodeID:           "primary.hedge",
				EvidenceVersion:  1,
				ControlSamples:   5,
				TreatmentSamples: 5,
				ErrorRate:        0.01,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(dec.Actions) != 1 || dec.Actions[0].Kind != ActionRetire || dec.Actions[0].TargetNodeID != "primary" {
		t.Fatalf("expected immediate safety retire on primary only, got %+v", dec.Actions)
	}
}

func TestNectereEvolutionAdvisorCohortSplitCapOverflowAndQuarantine(t *testing.T) {
	pol := DefaultStandingAuthorization("operator")
	g := Graph{
		Campaign: "cohort-split",
		Policy:   &pol,
		Nodes:    []Node{testEvoNode("parent_study")},
	}
	entries := map[string]Entry{
		"parent_study": {ID: "parent_study", Status: "selected"},
	}
	stats := NewStatsStore()
	stats.Ingest([]JobObservation{
		{JobID: "j1", NodeID: "parent_study", Cohort: "prod", IsTreatment: true, Quality: 0.9},
		{JobID: "j2", NodeID: "parent_study", Cohort: "prod", IsTreatment: false, Quality: 0.7},
	})

	adv := NectereEvolutionAdvisor{
		MinSamplesPerArm: 20, // cohort min = max(1, 20/2) = 10
		CohortStats: map[string]map[string]CohortOutcome{
			"parent_study": {
				"reference": {ControlSamples: 12, TreatmentSamples: 12, Lift: 0.15},
				"pressure":  {ControlSamples: 10, TreatmentSamples: 10, Lift: -0.09},
			},
		},
	}

	req := AdvisorRequest{
		Campaign:      g.Campaign,
		AffectedNodes: []string{"parent_study"},
		Graph:         g,
		EntryStates:   entries,
		NodeStats:     map[string]NodeStatsSnapshot{"parent_study": {NodeID: "parent_study", EvidenceVersion: 2}},
		OpenNodeCount: 0,
	}
	dec, err := adv.Advise(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if len(dec.Actions) != 1 || dec.Actions[0].Kind != ActionAdd || dec.Actions[0].NewNode == nil {
		t.Fatalf("expected 1 ActionAdd cohort split, got %+v", dec.Actions)
	}
	added := dec.Actions[0].NewNode
	if added.ID != "parent_study.cohort.pressure" || added.Target != TargetOffline || added.Kind != "experiment" || added.Origin != OriginTatrix || !added.Inherited {
		t.Fatalf("unexpected added child spec: %+v", added)
	}

	// Verify ApplyRevisions accepts the generated ActionAdd cleanly.
	out, err := ApplyRevisions(&g, &pol, entries, stats, map[string]uint64{}, 0, 0, 1, dec.Actions)
	if err != nil || len(out.Added) != 1 || out.Added[0] != "parent_study.cohort.pressure" {
		t.Fatalf("ApplyRevisions failed/rejected generated child: out=%+v err=%v", out, err)
	}

	// Calling Advise again with updated graph must NOT emit a second cohort child for same parent.
	req.Graph = g
	decAgain, err := adv.Advise(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if len(decAgain.Actions) != 1 || decAgain.Actions[0].Kind != ActionNoChange {
		t.Fatalf("expected max-1 cohort child enforcement, got %+v", decAgain.Actions)
	}

	// Cap overflow (MaxOpenNodes reached) emits no_change with successor_shard_hint:<parent>.
	polCap := DefaultStandingAuthorization("operator")
	polCap.MaxOpenNodes = 1
	gCap := Graph{Campaign: "cap-overflow", Policy: &polCap, Nodes: []Node{testEvoNode("p1")}}
	advCap := NectereEvolutionAdvisor{
		MinSamplesPerArm: 4,
		CohortStats: map[string]map[string]CohortOutcome{
			"p1": {
				"good": {ControlSamples: 4, TreatmentSamples: 4, Lift: 0.2},
				"bad":  {ControlSamples: 4, TreatmentSamples: 4, Lift: -0.2},
			},
		},
	}
	decCap, err := advCap.Advise(context.Background(), AdvisorRequest{
		Campaign:      gCap.Campaign,
		AffectedNodes: []string{"p1"},
		Graph:         gCap,
		EntryStates:   map[string]Entry{"p1": {ID: "p1", Status: "selected"}},
		NodeStats:     map[string]NodeStatsSnapshot{"p1": {NodeID: "p1", EvidenceVersion: 1}},
		OpenNodeCount: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(decCap.Actions) != 1 || decCap.Actions[0].Kind != ActionNoChange || decCap.Actions[0].Reason != "successor_shard_hint:p1" {
		t.Fatalf("expected successor_shard_hint:p1 on cap overflow, got %+v", decCap.Actions)
	}

	// Quarantine dedup: if proposed child or its treatment is quarantined, ActionAdd is suppressed.
	polQ := DefaultStandingAuthorization("operator")
	qNode := testEvoNode("p1.cohort.bad")
	qNode.TreatmentKey = "p1-cohort-bad"
	polQ.QuarantineTreatment(qNode, "p1_bad_retired")
	gQ := Graph{Campaign: "quarantine-dedup", Policy: &polQ, Nodes: []Node{testEvoNode("p1")}}
	decQ, err := advCap.Advise(context.Background(), AdvisorRequest{
		Campaign:      gQ.Campaign,
		AffectedNodes: []string{"p1"},
		Graph:         gQ,
		EntryStates:   map[string]Entry{"p1": {ID: "p1", Status: "selected"}},
		NodeStats:     map[string]NodeStatsSnapshot{"p1": {NodeID: "p1", EvidenceVersion: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(decQ.Actions) != 1 || decQ.Actions[0].Kind != ActionNoChange || !strings.Contains(decQ.Actions[0].Reason, "quarantined") {
		t.Fatalf("expected quarantined suppression, got %+v", decQ.Actions)
	}

	// MaxDepth cap overflow emits no_change with successor_shard_hint:<parent>.
	polDepth := DefaultStandingAuthorization("operator")
	polDepth.MaxDepth = 1
	rootNode := testEvoNode("root")
	childNode := testEvoNode("leaf", "root")
	gDepth := Graph{Campaign: "depth-cap", Policy: &polDepth, Nodes: []Node{rootNode, childNode}}
	advDepth := NectereEvolutionAdvisor{
		MinSamplesPerArm: 4,
		CohortStats: map[string]map[string]CohortOutcome{
			"leaf": {
				"good": {ControlSamples: 4, TreatmentSamples: 4, Lift: 0.2},
				"bad":  {ControlSamples: 4, TreatmentSamples: 4, Lift: -0.2},
			},
		},
	}
	decDepth, err := advDepth.Advise(context.Background(), AdvisorRequest{
		Campaign:      gDepth.Campaign,
		AffectedNodes: []string{"leaf"},
		Graph:         gDepth,
		EntryStates:   map[string]Entry{"root": {ID: "root", Status: "selected"}, "leaf": {ID: "leaf", Status: "selected"}},
		NodeStats:     map[string]NodeStatsSnapshot{"leaf": {NodeID: "leaf", EvidenceVersion: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(decDepth.Actions) != 1 || decDepth.Actions[0].Kind != ActionNoChange || decDepth.Actions[0].Reason != "successor_shard_hint:leaf" {
		t.Fatalf("expected successor_shard_hint:leaf on MaxDepth overflow, got %+v", decDepth.Actions)
	}

	// Cohort stats derived directly from Observations (excluding HoldoutSplit and under-sampled cohorts).
	obs := []JobObservation{
		{JobID: "o1", NodeID: "parent_study", Cohort: "eval", IsTreatment: false, Quality: 0.5},
		{JobID: "o2", NodeID: "parent_study", Cohort: "eval", IsTreatment: true, Quality: 0.8},
		{JobID: "o3", NodeID: "parent_study", Cohort: "prod", IsTreatment: false, Quality: 0.8},
		{JobID: "o4", NodeID: "parent_study", Cohort: "prod", IsTreatment: true, Quality: 0.4},
		{JobID: "o5", NodeID: "parent_study", Cohort: "hold", HoldoutSplit: true, IsTreatment: true, Quality: 0.1},
	}
	polObs := DefaultStandingAuthorization("operator")
	gObs := Graph{Campaign: "obs-cohort", Policy: &polObs, Nodes: []Node{testEvoNode("parent_study")}}
	advObs := NectereEvolutionAdvisor{MinSamplesPerArm: 2} // minCohortN = max(1, 2/2) = 1
	decObs, err := advObs.Advise(context.Background(), AdvisorRequest{
		Campaign:      gObs.Campaign,
		AffectedNodes: []string{"parent_study"},
		Graph:         gObs,
		EntryStates: map[string]Entry{
			"parent_study": {ID: "parent_study", Status: "selected", Result: &Result{Decision: "advance", Observations: obs}},
		},
		NodeStats: map[string]NodeStatsSnapshot{"parent_study": {NodeID: "parent_study", EvidenceVersion: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(decObs.Actions) != 1 || decObs.Actions[0].Kind != ActionAdd || decObs.Actions[0].NewNode.ID != "parent_study.cohort.prod" {
		t.Fatalf("expected observation-derived cohort child parent_study.cohort.prod, got %+v", decObs.Actions)
	}
}

func TestNectereEvolutionAdvisorInFlightSoakGatesDivergentCohortSplit(t *testing.T) {
	pol := DefaultStandingAuthorization("operator")
	g := Graph{
		Campaign: "inflight-soak-divergent",
		Policy:   &pol,
		Nodes:    []Node{testEvoNode("inflight_win")},
	}
	req := AdvisorRequest{
		Campaign:      g.Campaign,
		AffectedNodes: []string{"inflight_win"},
		Graph:         g,
		EntryStates: map[string]Entry{
			"inflight_win": {
				ID:     "inflight_win",
				Status: "running",
				Result: &Result{Decision: "advance", Candidate: "cand-v1", Evidence: "ev", Reason: "early signal"},
			},
		},
		NodeStats: map[string]NodeStatsSnapshot{
			"inflight_win": {
				NodeID:           "inflight_win",
				EvidenceVersion:  1,
				ControlSamples:   40,
				TreatmentSamples: 40,
				AbsoluteLift:     0.1,
			},
		},
	}
	cohorts := map[string]map[string]CohortOutcome{
		"inflight_win": {
			"reference": {ControlSamples: 20, TreatmentSamples: 20, Lift: 0.25},
			"shift":     {ControlSamples: 20, TreatmentSamples: 20, Lift: -0.15},
		},
	}

	// Elapsed 60s and 86399s: in-flight node with Decision=advance and divergent cohorts MUST soak.
	for _, elapsed := range []int64{60, 86399} {
		adv := NectereEvolutionAdvisor{
			NodeElapsedSec: map[string]int64{"inflight_win": elapsed},
			CohortStats:    cohorts,
		}
		dec, err := adv.Advise(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		if len(dec.Actions) != 1 || dec.Actions[0].Kind != ActionNoChange || dec.Actions[0].Reason != "soaking" {
			t.Fatalf("elapsed=%ds: expected soaking no_change, got %+v", elapsed, dec.Actions)
		}
	}

	// Elapsed 86400s: soak complete -> emits ActionAdd cohort split child.
	advReady := NectereEvolutionAdvisor{
		NodeElapsedSec: map[string]int64{"inflight_win": 86400},
		CohortStats:    cohorts,
	}
	decReady, err := advReady.Advise(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if len(decReady.Actions) != 1 || decReady.Actions[0].Kind != ActionAdd || decReady.Actions[0].NewNode == nil || decReady.Actions[0].NewNode.ID != "inflight_win.cohort.shift" {
		t.Fatalf("elapsed=86400s: expected ActionAdd inflight_win.cohort.shift, got %+v", decReady.Actions)
	}
}
