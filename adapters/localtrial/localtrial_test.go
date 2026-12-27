package localtrial

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/tatrix"
)

func loadExampleGraphAndWorkload(t *testing.T) (tatrix.Graph, []byte) {
	t.Helper()
	gBytes, err := os.ReadFile("../../tatrix/examples/standalone_queue_campaign.json")
	if err != nil {
		t.Fatal(err)
	}
	var g tatrix.Graph
	if err := json.Unmarshal(gBytes, &g); err != nil {
		t.Fatal(err)
	}
	wBytes, err := os.ReadFile("../../tatrix/examples/standalone_queue_workload.json")
	if err != nil {
		t.Fatal(err)
	}
	return g, wBytes
}

func TestQueueSimulationDeterministicRates(t *testing.T) {
	_, wBytes := loadExampleGraphAndWorkload(t)
	w, err := parseQueueWorkload(wBytes)
	if err != nil {
		t.Fatalf("parseQueueWorkload: %v", err)
	}
	for _, split := range []string{"dev", "holdout"} {
		lsf, err := simulateQueue(w.Splits[split], "least_slack_first")
		if err != nil {
			t.Fatal(err)
		}
		fifo, err := simulateQueue(w.Splits[split], "fifo")
		if err != nil {
			t.Fatal(err)
		}
		ljf, err := simulateQueue(w.Splits[split], "longest_job_first_bad_branch")
		if err != nil {
			t.Fatal(err)
		}
		if lsf.MissRateBPS != 0 || fifo.MissRateBPS != 4166 || ljf.MissRateBPS != 6666 {
			t.Fatalf("%s unexpected miss rates bps: lsf=%d fifo=%d ljf=%d", split, lsf.MissRateBPS, fifo.MissRateBPS, ljf.MissRateBPS)
		}
	}
}

func TestStandaloneFullLifecycleOffline(t *testing.T) {
	ctx := t.Context()
	g, wBytes := loadExampleGraphAndWorkload(t)
	stateDir := t.TempDir()

	cfg := Config{
		StateDir:          stateDir,
		Graph:             &g,
		EvaluatorSelector: QueueEvaluatorSelector,
		EvaluatorRevision: "v1",
		ControlPolicy:     "fifo",
		PrimaryMetric:     "deadline_miss_rate_bps",
		MetricDirection:   DirectionMinimize,
		BudgetMillicents:  100,
		Timeout:           10 * time.Second,
		WorkloadBytes:     wBytes,
		CandidatePolicies: map[string]string{
			"queue-slack-first":         "least_slack_first",
			"queue-slack-first.confirm": "least_slack_first",
			"queue-batch-hedge":         "longest_job_first_bad_branch",
			"queue-batch-hedge.confirm": "longest_job_first_bad_branch",
		},
	}
	pin, trial, err := NewTrial(cfg)
	if err != nil {
		t.Fatalf("NewTrial: %v", err)
	}

	// 1. Plan (dry-run and durable).
	dry, err := tatrix.Plan(ctx, "", g, pin)
	if err != nil || len(dry.Entries) != 5 {
		t.Fatalf("dry plan failed: err=%v entries=%d", err, len(dry.Entries))
	}
	if _, err := tatrix.Plan(ctx, stateDir, g, pin); err != nil {
		t.Fatalf("durable plan failed: %v", err)
	}

	// 2. Pause -> Run blocked -> ImportEvidence while paused -> Resume.
	paused, err := tatrix.Pause(ctx, stateDir, "operator_precheck")
	if err != nil || !paused.Paused {
		t.Fatalf("pause failed: err=%v rep=%+v", err, paused)
	}
	if _, err := tatrix.RunWithOptions(ctx, stateDir, g, pin, trial, tatrix.RunOptions{AutoAdoptWins: true}); !errors.Is(err, tatrix.ErrCampaignPaused) {
		t.Fatalf("expected ErrCampaignPaused while paused, got %v", err)
	}
	impRep, err := tatrix.ImportEvidence(ctx, stateDir, []tatrix.JobObservation{
		{JobID: "ext-obs-1", TerminalGeneration: 1, NodeID: "queue-slack-first", Cohort: "eval", IsTreatment: true, Quality: 0, FirstPassAccept: true, DurationMS: 20},
	})
	if err != nil || !impRep.Paused {
		t.Fatalf("import-evidence while paused failed: err=%v rep=%+v", err, impRep)
	}

	rep, err := tatrix.Resume(ctx, stateDir, trial, tatrix.RunOptions{AutoAdoptWins: true})
	if err != nil {
		t.Fatalf("resume failed: %v", err)
	}
	byID := map[string]tatrix.Entry{}
	for _, e := range rep.Entries {
		byID[e.ID] = e
	}
	if byID["queue-policy.freeze"].Status != "interface_ok" {
		t.Fatalf("freeze status = %s, want interface_ok", byID["queue-policy.freeze"].Status)
	}
	if byID["queue-slack-first"].Status != "selected" || byID["queue-slack-first"].Result.WinTier != 1 {
		t.Fatalf("queue-slack-first unexpected: %+v", byID["queue-slack-first"])
	}
	if byID["queue-slack-first.confirm"].Status != "selected" || byID["queue-slack-first.confirm"].Result.WinTier != 2 || !byID["queue-slack-first.confirm"].Result.HoldoutVerified {
		t.Fatalf("queue-slack-first.confirm unexpected: %+v", byID["queue-slack-first.confirm"])
	}
	if byID["queue-batch-hedge"].Status != "fallback" || byID["queue-batch-hedge"].Selection != "restore-fifo-control" {
		t.Fatalf("queue-batch-hedge unexpected: %+v", byID["queue-batch-hedge"])
	}
	if byID["queue-batch-hedge.confirm"].Status != "waiting" {
		t.Fatalf("queue-batch-hedge.confirm must remain waiting after parent retirement, got %+v", byID["queue-batch-hedge.confirm"])
	}

	// Verify bound receipt persisted and tamper-evident.
	rcpt, err := ReadReceiptFile(stateDir, byID["queue-slack-first.confirm"].OperationID)
	if err != nil {
		t.Fatalf("ReadReceiptFile: %v", err)
	}
	if rcpt.EvaluatorRevision != "v1" || rcpt.ControlPolicy != "fifo" || rcpt.MetricDirection != "minimize" ||
		rcpt.Split != "holdout" || rcpt.BudgetMillicents != 100 || rcpt.TimeoutMS != 10000 ||
		rcpt.OperationID != byID["queue-slack-first.confirm"].OperationID {
		t.Fatalf("receipt missing bindings: %+v", rcpt)
	}
	if "sha256:"+rcpt.ReceiptDigest != byID["queue-slack-first.confirm"].Result.Evidence {
		t.Fatalf("evidence digest mismatch: %s vs %s", rcpt.ReceiptDigest, byID["queue-slack-first.confirm"].Result.Evidence)
	}

	// 3. Delete report.json and rebuild via Status + check Why explanation.
	_ = os.Remove(filepath.Join(stateDir, "report.json"))
	stRep, err := tatrix.Status(ctx, stateDir, "id", false)
	if err != nil || len(stRep.Entries) != 5 {
		t.Fatalf("status rebuild failed: err=%v rep=%+v", err, stRep)
	}
	whyConfirm, err := tatrix.Why(ctx, stateDir, "queue-slack-first.confirm")
	if err != nil || whyConfirm.Status != "selected" || len(whyConfirm.EdgeChecks) != 1 || !whyConfirm.EdgeChecks[0].Ready {
		t.Fatalf("why confirm unexpected: err=%v why=%+v", err, whyConfirm)
	}
	whyBadChild, err := tatrix.Why(ctx, stateDir, "queue-batch-hedge.confirm")
	if err != nil || whyBadChild.Status != "waiting" || !strings.Contains(whyBadChild.Summary, "waiting_on=queue-batch-hedge") {
		t.Fatalf("why bad child unexpected: err=%v why=%+v", err, whyBadChild)
	}

	// 4. Promotion decision verified active in CAS, then selective rollback marks only dependent child stale.
	cas := tatrix.NewCASStore(stateDir)
	idx, err := cas.LoadOrInit("")
	if err != nil {
		t.Fatal(err)
	}
	confirmPin := byID["queue-slack-first.confirm"].CandidatePin
	if idx.Pins[confirmPin].Status != tatrix.PinActive {
		t.Fatalf("expected confirm pin %s active after promotion, got %s", confirmPin, idx.Pins[confirmPin].Status)
	}

	rbRep, err := tatrix.Rollback(ctx, stateDir, "queue-slack-first", "post_promotion_check")
	if err != nil {
		t.Fatalf("rollback failed: %v", err)
	}
	rbByID := map[string]tatrix.Entry{}
	for _, e := range rbRep.Entries {
		rbByID[e.ID] = e
	}
	if rbByID["queue-slack-first"].RollbackStatus != "rolled_back" {
		t.Fatalf("expected queue-slack-first rolled_back, got %+v", rbByID["queue-slack-first"])
	}
	if rbByID["queue-slack-first.confirm"].Status != "stale" || rbByID["queue-slack-first.confirm"].StaleReason == "" {
		t.Fatalf("expected queue-slack-first.confirm stale after rollback, got %+v", rbByID["queue-slack-first.confirm"])
	}
	if rbByID["queue-batch-hedge"].Status != "fallback" || rbByID["queue-policy.freeze"].Status != "interface_ok" {
		t.Fatalf("unrelated branches disturbed by selective rollback: %+v", rbByID)
	}

	// 5. Offline deterministic replay in fresh directory produces identical decisions and evidence digests.
	replayDir := t.TempDir()
	replayCfg := cfg
	replayCfg.StateDir = replayDir
	rPin, rTrial, err := NewTrial(replayCfg)
	if err != nil || rPin != pin {
		t.Fatalf("replay pin mismatch: err=%v %s != %s", err, rPin, pin)
	}
	replayRep, err := tatrix.RunWithOptions(ctx, replayDir, g, rPin, rTrial, tatrix.RunOptions{AutoAdoptWins: true})
	if err != nil {
		t.Fatalf("replay run failed: %v", err)
	}
	for _, e := range replayRep.Entries {
		orig := byID[e.ID]
		if e.Status != orig.Status || e.Selection != orig.Selection {
			t.Fatalf("replay mismatch on %s: got (%s,%s) want (%s,%s)", e.ID, e.Status, e.Selection, orig.Status, orig.Selection)
		}
		if e.Result != nil && orig.Result != nil && e.Result.Evidence != orig.Result.Evidence {
			t.Fatalf("replay evidence mismatch on %s: %s != %s", e.ID, e.Result.Evidence, orig.Result.Evidence)
		}
	}
}

func TestSelectiveRollbackPreservesDisjointWinner(t *testing.T) {
	ctx := t.Context()
	_, wBytes := loadExampleGraphAndWorkload(t)
	pol := tatrix.DefaultStandingAuthorization("t03-test")
	pol.AllowCanary = false

	g := tatrix.Graph{
		Campaign: "disjoint-two-branch",
		Policy:   &pol,
		Nodes: []tatrix.Node{
			{
				ID: "branch-a", Kind: "experiment", Target: "offline",
				Hypothesis: "LSF beats FIFO", Comparator: "fifo", PrimaryMetric: "deadline_miss_rate_bps",
				ExposureWindow: "dev", StoppingRule: "lower", ExpectedCostMillicents: 1,
				RollbackPath: "restore-fifo", OverlapGroup: "group-a", TreatmentKey: "least_slack_first",
			},
			{
				ID: "branch-a.confirm", Kind: "replication", Target: "offline", After: []string{"branch-a"},
				RequiredWinTier: 1, HoldoutConfirmation: true,
				Hypothesis: "LSF replicates", Comparator: "fifo", PrimaryMetric: "deadline_miss_rate_bps",
				ExposureWindow: "holdout", StoppingRule: "lower", ExpectedCostMillicents: 1,
				RollbackPath: "restore-fifo", OverlapGroup: "group-a", TreatmentKey: "least_slack_first",
			},
			{
				ID: "branch-b", Kind: "experiment", Target: "offline",
				Hypothesis: "EDF beats FIFO", Comparator: "fifo", PrimaryMetric: "deadline_miss_rate_bps",
				ExposureWindow: "dev", StoppingRule: "lower", ExpectedCostMillicents: 1,
				RollbackPath: "restore-fifo", OverlapGroup: "group-b", TreatmentKey: "earliest_deadline_first",
			},
			{
				ID: "branch-b.confirm", Kind: "replication", Target: "offline", After: []string{"branch-b"},
				RequiredWinTier: 1, HoldoutConfirmation: true,
				Hypothesis: "EDF replicates", Comparator: "fifo", PrimaryMetric: "deadline_miss_rate_bps",
				ExposureWindow: "holdout", StoppingRule: "lower", ExpectedCostMillicents: 1,
				RollbackPath: "restore-fifo", OverlapGroup: "group-b", TreatmentKey: "earliest_deadline_first",
			},
		},
	}
	dir := t.TempDir()
	pin, trial, err := NewTrial(Config{
		StateDir:          dir,
		Graph:             &g,
		EvaluatorSelector: QueueEvaluatorSelector,
		EvaluatorRevision: "v1",
		ControlPolicy:     "fifo",
		PrimaryMetric:     "deadline_miss_rate_bps",
		MetricDirection:   DirectionMinimize,
		BudgetMillicents:  100,
		Timeout:           5 * time.Second,
		WorkloadBytes:     wBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tatrix.Run(ctx, dir, g, pin, trial); err != nil {
		t.Fatalf("run failed: %v", err)
	}
	rb, err := tatrix.Rollback(ctx, dir, "branch-b", "selective_b_revert")
	if err != nil {
		t.Fatalf("rollback branch-b failed: %v", err)
	}
	m := map[string]tatrix.Entry{}
	for _, e := range rb.Entries {
		m[e.ID] = e
	}
	if m["branch-b.confirm"].Status != "stale" || m["branch-b"].RollbackStatus != "rolled_back" {
		t.Fatalf("branch-b rollback did not invalidate branch-b.confirm cleanly: %+v", m)
	}
	if m["branch-a"].Status != "selected" || m["branch-a.confirm"].Status != "selected" || m["branch-a.confirm"].StaleReason != "" {
		t.Fatalf("disjoint winner branch-a disturbed by branch-b rollback: %+v", m)
	}
}

func TestNegativeChangedEvaluatorBudgetTimeoutAndSecurity(t *testing.T) {
	ctx := t.Context()
	g, wBytes := loadExampleGraphAndWorkload(t)

	// 1. Changed evaluator (control policy, workload, direction, budget, or timeout) holds campaign via ErrScopeMismatch.
	dir := t.TempDir()
	baseCfg := Config{
		StateDir:          dir,
		Graph:             &g,
		EvaluatorSelector: QueueEvaluatorSelector,
		EvaluatorRevision: "v1",
		ControlPolicy:     "fifo",
		PrimaryMetric:     "deadline_miss_rate_bps",
		MetricDirection:   DirectionMinimize,
		BudgetMillicents:  100,
		Timeout:           10 * time.Second,
		WorkloadBytes:     wBytes,
	}
	pin1, trial1, err := NewTrial(baseCfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tatrix.Run(ctx, dir, g, pin1, trial1); err != nil {
		t.Fatal(err)
	}
	changedCfg := baseCfg
	changedCfg.ControlPolicy = "earliest_deadline_first"
	pin2, trial2, err := NewTrial(changedCfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tatrix.Run(ctx, dir, g, pin2, trial2); !errors.Is(err, ada.ErrScopeMismatch) {
		t.Fatalf("expected ErrScopeMismatch on changed evaluator config, got %v", err)
	}

	// 2. Campaign SharedSpendCeilingMillicents overrun holds campaign.
	budgetDir := t.TempDir()
	tightGraph := g
	tightPol := *g.Policy
	tightPol.SharedSpendCeilingMillicents = 2 // 5 nodes x 1 millicent = 5 > 2
	tightGraph.Policy = &tightPol
	bPin, bTrial, err := NewTrial(Config{
		StateDir:          budgetDir,
		Graph:             &tightGraph,
		EvaluatorSelector: QueueEvaluatorSelector,
		EvaluatorRevision: "v1",
		ControlPolicy:     "fifo",
		PrimaryMetric:     "deadline_miss_rate_bps",
		MetricDirection:   DirectionMinimize,
		BudgetMillicents:  100,
		Timeout:           10 * time.Second,
		WorkloadBytes:     wBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tatrix.Run(ctx, budgetDir, tightGraph, bPin, bTrial); !errors.Is(err, tatrix.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized on campaign budget overrun, got %v", err)
	}

	// 3. Evaluator BudgetMillicents overrun holds campaign.
	evalBudgetDir := t.TempDir()
	costGraph := g
	costNodes := append([]tatrix.Node(nil), g.Nodes...)
	costNodes[1].ExpectedCostMillicents = 250 // exceeds BudgetMillicents=100
	costGraph.Nodes = costNodes
	ebPin, ebTrial, err := NewTrial(Config{
		StateDir:          evalBudgetDir,
		Graph:             &costGraph,
		EvaluatorSelector: QueueEvaluatorSelector,
		EvaluatorRevision: "v1",
		ControlPolicy:     "fifo",
		PrimaryMetric:     "deadline_miss_rate_bps",
		MetricDirection:   DirectionMinimize,
		BudgetMillicents:  100,
		Timeout:           10 * time.Second,
		WorkloadBytes:     wBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tatrix.Run(ctx, evalBudgetDir, costGraph, ebPin, ebTrial); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded, got %v", err)
	}

	// 4. Timeout holds campaign.
	reg := NewRegistry()
	if err := reg.Register(slowEval{}); err != nil {
		t.Fatal(err)
	}
	slowDir := t.TempDir()
	slowPol := tatrix.DefaultStandingAuthorization("t03-slow")
	slowGraph := tatrix.Graph{
		Campaign: "slow-timeout-test",
		Policy:   &slowPol,
		Nodes: []tatrix.Node{
			{
				ID: "slow-node", Kind: "experiment", Target: "offline",
				Hypothesis: "slow", Comparator: "ctrl", PrimaryMetric: "latency_ms",
				ExposureWindow: "dev", StoppingRule: "min", ExpectedCostMillicents: 1,
				RollbackPath: "restore-ctrl", TreatmentKey: "cand",
			},
		},
	}
	sPin, sTrial, err := NewTrial(Config{
		Registry:          reg,
		StateDir:          slowDir,
		Graph:             &slowGraph,
		EvaluatorSelector: "slow_test_eval_v1",
		EvaluatorRevision: "v1",
		ControlPolicy:     "ctrl",
		PrimaryMetric:     "latency_ms",
		MetricDirection:   DirectionMinimize,
		BudgetMillicents:  10,
		Timeout:           15 * time.Millisecond,
		WorkloadBytes:     []byte(`{"x":1}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tatrix.Run(ctx, slowDir, slowGraph, sPin, sTrial); !errors.Is(err, ErrEvalTimeout) {
		t.Fatalf("expected ErrEvalTimeout, got %v", err)
	}

	// 5. Reject command-like selectors, treatment keys, unknown JSON fields, and non-offline targets.
	if _, _, err := NewTrial(Config{
		EvaluatorSelector: "sh -c id",
		ControlPolicy:     "fifo",
		PrimaryMetric:     "deadline_miss_rate_bps",
		MetricDirection:   DirectionMinimize,
		BudgetMillicents:  10,
		WorkloadBytes:     wBytes,
	}); !errors.Is(err, ErrUntrustedCommand) {
		t.Fatalf("expected ErrUntrustedCommand for shell-like selector, got %v", err)
	}
	badGraph := g
	badNodes := append([]tatrix.Node(nil), g.Nodes...)
	badNodes[1].TreatmentKey = "lsf; rm -rf /"
	badGraph.Nodes = badNodes
	if _, _, err := NewTrial(Config{
		Graph:             &badGraph,
		EvaluatorSelector: QueueEvaluatorSelector,
		ControlPolicy:     "fifo",
		PrimaryMetric:     "deadline_miss_rate_bps",
		MetricDirection:   DirectionMinimize,
		BudgetMillicents:  10,
		WorkloadBytes:     wBytes,
	}); !errors.Is(err, ErrUntrustedCommand) {
		t.Fatalf("expected ErrUntrustedCommand for command injection in node treatment_key, got %v", err)
	}
	if _, err := trial1(ctx, tatrix.Request{OperationID: "op1", ID: "queue-slack-first", Target: tatrix.TargetProduction}); err == nil {
		t.Fatal("expected rejection for non-offline target")
	}

	// Unknown JSON fields in evaluator config (e.g. event-supplied "command") must fail closed.
	badCfgPath := filepath.Join(t.TempDir(), "bad_eval.json")
	if err := os.WriteFile(badCfgPath, []byte(`{"evaluator_selector":"local_queue_policy_v1","command":"echo pwned"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfigFile(badCfgPath); err == nil {
		t.Fatal("expected LoadConfigFile to reject unknown command field")
	}
}

type slowEval struct{}

func (slowEval) Selector() string { return "slow_test_eval_v1" }
func (slowEval) Revision() string { return "v1" }
func (slowEval) Evaluate(ctx context.Context, _ EvalRequest) (EvalOutput, error) {
	<-ctx.Done()
	return EvalOutput{}, ctx.Err()
}

// thresholdEval proves a 2nd independent external experiment runs with zero core engine edits.
type thresholdEval struct{}

func (thresholdEval) Selector() string { return "local_threshold_eval_v1" }
func (thresholdEval) Revision() string { return "v1" }
func (thresholdEval) Evaluate(_ context.Context, req EvalRequest) (EvalOutput, error) {
	var data struct {
		ControlScore   float64 `json:"control_score"`
		CandidateScore float64 `json:"candidate_score"`
	}
	if err := json.Unmarshal(req.WorkloadBytes, &data); err != nil {
		return EvalOutput{}, err
	}
	improved, _ := compareDirection(req.MetricDirection, data.ControlScore, data.CandidateScore)
	if !improved {
		return EvalOutput{
			Decision:         "retire",
			VerifiedFallback: req.RollbackPath,
			Reason:           "threshold candidate did not improve",
		}, nil
	}
	return EvalOutput{
		Decision:         "advance",
		Candidate:        req.TreatmentPolicy,
		InterfaceOK:      true,
		WinTier:          1,
		ControlMetrics:   &tatrix.MetricSummary{Name: req.PrimaryMetric, Mean: data.ControlScore, Samples: 1},
		TreatmentMetrics: &tatrix.MetricSummary{Name: req.PrimaryMetric, Mean: data.CandidateScore, Samples: 1},
		Reason:           "second external evaluator improved metric",
	}, nil
}

func TestSecondExternalExperimentRequiresZeroCoreEdits(t *testing.T) {
	reg := DefaultRegistry()
	if err := reg.Register(thresholdEval{}); err != nil {
		t.Fatal(err)
	}
	pol := tatrix.DefaultStandingAuthorization("t03-second-exp")
	g := tatrix.Graph{
		Campaign: "second-external-exp-v1",
		Policy:   &pol,
		Nodes: []tatrix.Node{
			{
				ID: "thresh-cand-1", Kind: "experiment", Target: "offline",
				Hypothesis: "Higher threshold improves precision", Comparator: "default_threshold",
				PrimaryMetric: "precision_bps", ExposureWindow: "synthetic", StoppingRule: "higher",
				ExpectedCostMillicents: 2, RollbackPath: "restore-default-threshold",
				TreatmentKey: "threshold_900",
			},
		},
	}
	dir := t.TempDir()
	pin, trial, err := NewTrial(Config{
		Registry:          reg,
		StateDir:          dir,
		Graph:             &g,
		EvaluatorSelector: "local_threshold_eval_v1",
		EvaluatorRevision: "v1",
		ControlPolicy:     "default_threshold",
		PrimaryMetric:     "precision_bps",
		MetricDirection:   DirectionMaximize,
		BudgetMillicents:  50,
		Timeout:           5 * time.Second,
		WorkloadBytes:     []byte(`{"control_score":8100,"candidate_score":9350}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	rep, err := tatrix.Run(t.Context(), dir, g, pin, trial)
	if err != nil {
		t.Fatalf("second external experiment run failed: %v", err)
	}
	if len(rep.Entries) != 1 || rep.Entries[0].Status != "selected" || rep.Entries[0].Selection != "threshold_900" {
		t.Fatalf("unexpected second experiment report: %+v", rep.Entries)
	}
}
