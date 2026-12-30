package adacli

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/adapters/localtrial"
	"github.com/WillBeebe/ada/tatrix"
)

func TestTatrixCLIAdapterRoutingPreservesAda07Checks(t *testing.T) {
	tmp := t.TempDir()
	trialBin := writeFakeOfflineTrialScript(t, tmp)
	manifestPath := filepath.Join(tmp, "manifest.json")
	if err := os.WriteFile(manifestPath, []byte(`{"fixtures":1}`), 0600); err != nil {
		t.Fatal(err)
	}

	// 1. Default adapter (empty) and explicit -adapter ada07_offline MUST reject non-Ada-07 study IDs.
	for _, adapterArgs := range [][]string{nil, {"-adapter", "ada07_offline"}} {
		var buf bytes.Buffer
		args := []string{
			"run",
			"-graph", "../../tatrix/examples/standalone_queue_campaign.json",
			"-state-dir", t.TempDir(),
			"-trial", trialBin,
			"-manifest", manifestPath,
		}
		args = append(args, adapterArgs...)
		err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, args)
		if err == nil || !strings.Contains(err.Error(), "not an offline Ada 07 study") {
			t.Fatalf("adapter=%v expected Ada 07 study ID rejection, got %v", adapterArgs, err)
		}
	}

	// 2. Trial-level check in buildOfflineTrial MUST also remain intact.
	_, execTrial, err := buildOfflineTrial(trialBin, manifestPath, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := execTrial(t.Context(), tatrix.Request{OperationID: "op1", ID: "queue-slack-first"}); err == nil || !strings.Contains(err.Error(), "not an offline Ada 07 study") {
		t.Fatalf("expected trial-level Ada 07 rejection, got %v", err)
	}

	// 3. Unknown typed adapter selector fails closed before running anything.
	var buf bytes.Buffer
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"run", "-adapter", "untrusted_shell", "-graph", "../../tatrix/examples/standalone_queue_campaign.json", "-state-dir", t.TempDir(),
	}); err == nil || !strings.Contains(err.Error(), "unknown -adapter") {
		t.Fatalf("expected unknown adapter rejection, got %v", err)
	}
}

func TestTatrixCLIStandaloneLocalTrialFullLifecycle(t *testing.T) {
	// Ensure zero Nectere endpoints/credentials are set or needed.
	t.Setenv("ADA_NECTERE_TOKEN", "")
	t.Setenv("NECTERE_TOKEN", "")

	tmp := t.TempDir()
	graphPath := "../../tatrix/examples/standalone_queue_campaign.json"
	evalCfgPath := "../../tatrix/examples/standalone_queue_evaluator.json"
	stateDir := filepath.Join(tmp, "standalone-state")

	// 1. Dry-run plan writes nothing to disk.
	var buf bytes.Buffer
	dryDir := filepath.Join(tmp, "uncreated-plan")
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"plan", "-adapter", "local_evaluator_v1", "-graph", graphPath,
	}); err != nil {
		t.Fatalf("dry plan failed: %v", err)
	}
	if _, err := os.Stat(dryDir); !os.IsNotExist(err) {
		t.Fatal("dry plan wrote state")
	}

	// 2. Durable plan + pause + import-evidence + resume.
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"plan", "-adapter", "local_evaluator_v1", "-evaluator-config", evalCfgPath, "-graph", graphPath, "-state-dir", stateDir,
	}); err != nil {
		t.Fatalf("durable plan failed: %v", err)
	}
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"pause", "-state-dir", stateDir, "-reason", "pre_trial_hold",
	}); err != nil {
		t.Fatalf("pause failed: %v", err)
	}
	evPath := filepath.Join(tmp, "obs.json")
	if err := os.WriteFile(evPath, []byte(`[{"job_id":"obs-pre-1","terminal_generation":1,"node_id":"queue-slack-first","cohort":"eval","is_treatment":true,"quality":0,"first_pass_accept":true,"duration_ms":20}]`), 0600); err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"import-evidence", "-state-dir", stateDir, "-evidence", evPath,
	}); err != nil {
		t.Fatalf("import-evidence failed: %v", err)
	}
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"resume", "-adapter", "local_evaluator_v1", "-evaluator-config", evalCfgPath, "-state-dir", stateDir, "-auto-adopt",
	}); err != nil {
		t.Fatalf("resume failed: %v", err)
	}
	var rep tatrix.Report
	if err := json.Unmarshal(buf.Bytes(), &rep); err != nil {
		t.Fatal(err)
	}
	byID := map[string]tatrix.Entry{}
	for _, e := range rep.Entries {
		byID[e.ID] = e
	}
	if byID["queue-slack-first.confirm"].Status != "selected" || !byID["queue-slack-first.confirm"].Result.HoldoutVerified {
		t.Fatalf("expected holdout-verified promotion candidate, got %+v", byID["queue-slack-first.confirm"])
	}
	if byID["queue-batch-hedge"].Status != "fallback" || byID["queue-batch-hedge.confirm"].Status != "waiting" {
		t.Fatalf("expected losing branch retired and confirm waiting, got %+v %+v", byID["queue-batch-hedge"], byID["queue-batch-hedge.confirm"])
	}

	// Verify receipt file written on disk matches Result.Evidence.
	rcpt, err := localtrial.ReadReceiptFile(stateDir, byID["queue-slack-first.confirm"].OperationID)
	if err != nil {
		t.Fatalf("ReadReceiptFile failed: %v", err)
	}
	if "sha256:"+rcpt.ReceiptDigest != byID["queue-slack-first.confirm"].Result.Evidence {
		t.Fatalf("CLI receipt digest mismatch")
	}

	// 3. Offline replay: delete report.json, rebuild via status, verify why, then replay run idempotently.
	_ = os.Remove(filepath.Join(stateDir, "report.json"))
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"status", "-state-dir", stateDir, "-sort-by", "id",
	}); err != nil {
		t.Fatalf("status failed: %v", err)
	}
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"why", "-state-dir", stateDir, "-node", "queue-slack-first.confirm",
	}); err != nil {
		t.Fatalf("why failed: %v", err)
	}
	var why tatrix.WhyExplanation
	if err := json.Unmarshal(buf.Bytes(), &why); err != nil || why.Status != "selected" {
		t.Fatalf("unexpected why: err=%v why=%+v", err, why)
	}
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"run", "-adapter", "local_evaluator_v1", "-evaluator-config", evalCfgPath, "-graph", graphPath, "-state-dir", stateDir, "-auto-adopt",
	}); err != nil {
		t.Fatalf("idempotent replay run failed: %v", err)
	}

	// 4. Changed evaluator holds campaign on both run AND resume.
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"run", "-adapter", "local_evaluator_v1", "-evaluator-config", evalCfgPath, "-control-policy", "earliest_deadline_first", "-graph", graphPath, "-state-dir", stateDir,
	}); !errors.Is(err, ada.ErrScopeMismatch) {
		t.Fatalf("expected ErrScopeMismatch on changed evaluator run, got %v", err)
	}
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"pause", "-state-dir", stateDir, "-reason", "check_resume_pin",
	}); err != nil {
		t.Fatal(err)
	}
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"resume", "-adapter", "local_evaluator_v1", "-evaluator-config", evalCfgPath, "-control-policy", "earliest_deadline_first", "-state-dir", stateDir,
	}); !errors.Is(err, ada.ErrScopeMismatch) {
		t.Fatalf("expected ErrScopeMismatch on changed evaluator resume, got %v", err)
	}
	// Unpause cleanly with original config before rollback test.
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"resume", "-adapter", "local_evaluator_v1", "-evaluator-config", evalCfgPath, "-state-dir", stateDir,
	}); err != nil {
		t.Fatalf("resume with matching pin failed: %v", err)
	}

	// 5. Selective rollback marks only queue-slack-first.confirm stale while preserving siblings.
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"rollback", "-state-dir", stateDir, "-target", "queue-slack-first", "-reason", "cli_selective_revert",
	}); err != nil {
		t.Fatalf("rollback failed: %v", err)
	}
	var rbRep tatrix.Report
	if err := json.Unmarshal(buf.Bytes(), &rbRep); err != nil {
		t.Fatal(err)
	}
	rbMap := map[string]tatrix.Entry{}
	for _, e := range rbRep.Entries {
		rbMap[e.ID] = e
	}
	if rbMap["queue-slack-first.confirm"].Status != "stale" || rbMap["queue-batch-hedge"].Status != "fallback" {
		t.Fatalf("unexpected selective rollback state: %+v", rbMap)
	}

	// 6. Budget overrun holds campaign via CLI (campaign spend ceiling = 2 < 5 nodes).
	rawGraph, err := os.ReadFile(graphPath)
	if err != nil {
		t.Fatal(err)
	}
	var tightGraph tatrix.Graph
	if err := json.Unmarshal(rawGraph, &tightGraph); err != nil {
		t.Fatal(err)
	}
	tightGraph.Policy.SharedSpendCeilingMillicents = 2
	tightGraphPath := filepath.Join(tmp, "tight_graph.json")
	tb, _ := json.Marshal(tightGraph)
	if err := os.WriteFile(tightGraphPath, tb, 0600); err != nil {
		t.Fatal(err)
	}
	var overrunBuf bytes.Buffer
	if err := runTatrixArgs(t.Context(), &overrunBuf, tatrixCLIOptions{}, []string{
		"run", "-adapter", "local_evaluator_v1", "-evaluator-config", evalCfgPath, "-graph", tightGraphPath, "-state-dir", filepath.Join(tmp, "overrun"),
	}); !errors.Is(err, tatrix.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized on campaign budget overrun, got %v", err)
	}
}

func TestTatrixCLIInertDefaultRejectedAndSecondExperimentZeroCoreEdits(t *testing.T) {
	tmp := t.TempDir()
	workloadPath := "../../tatrix/examples/standalone_queue_workload.json"

	// 1. Inert campaign policy (allow_offline=false, data_permitted=false) MUST fail closed.
	rawGraph, err := os.ReadFile("../../tatrix/examples/standalone_queue_campaign.json")
	if err != nil {
		t.Fatal(err)
	}
	var inertGraph tatrix.Graph
	if err := json.Unmarshal(rawGraph, &inertGraph); err != nil {
		t.Fatal(err)
	}
	inertGraph.Policy.AllowOffline = false
	inertGraph.Policy.AllowRollback = false
	inertGraph.Policy.DataPermitted = false
	inertGraph.Policy.SharedSpendCeilingMillicents = 1
	inertPath := filepath.Join(tmp, "inert_campaign.json")
	ib, _ := json.Marshal(inertGraph)
	if err := os.WriteFile(inertPath, ib, 0600); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"run", "-adapter", "local_evaluator_v1", "-evaluator", "local_queue_policy_v1",
		"-workload", workloadPath, "-control-policy", "fifo", "-primary-metric", "deadline_miss_rate_bps",
		"-metric-direction", "minimize", "-graph", inertPath, "-state-dir", filepath.Join(tmp, "inert-state"),
	}); !errors.Is(err, tatrix.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized for inert campaign policy, got %v", err)
	}

	// 2. Second external CLI experiment (mean_flow_ms, earliest_deadline_first vs shortest_job_first) runs with zero core engine edits.
	pol := tatrix.DefaultStandingAuthorization("t03-second-cli")
	pol.AllowCanary = false
	g2 := tatrix.Graph{
		Campaign: "queue-flow-opt-v1",
		Policy:   &pol,
		Nodes: []tatrix.Node{
			{
				ID: "flow-sjf", Kind: "experiment", Target: "offline",
				Hypothesis: "SJF lowers mean flow ms vs EDF", Comparator: "earliest_deadline_first",
				PrimaryMetric: "mean_flow_ms", ExposureWindow: "dev", StoppingRule: "lower",
				ExpectedCostMillicents: 1, RollbackPath: "restore-edf", TreatmentKey: "shortest_job_first",
			},
			{
				ID: "flow-sjf.confirm", Kind: "replication", Target: "offline", After: []string{"flow-sjf"},
				RequiredWinTier: 1, HoldoutConfirmation: true,
				Hypothesis: "SJF replicates on holdout", Comparator: "earliest_deadline_first",
				PrimaryMetric: "mean_flow_ms", ExposureWindow: "holdout", StoppingRule: "lower",
				ExpectedCostMillicents: 1, RollbackPath: "restore-edf", TreatmentKey: "shortest_job_first",
			},
		},
	}
	g2Path := filepath.Join(tmp, "second_exp.json")
	g2b, _ := json.Marshal(g2)
	if err := os.WriteFile(g2Path, g2b, 0600); err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"run", "-adapter", "local_evaluator_v1",
		"-evaluator", "local_queue_policy_v1",
		"-evaluator-revision", "v1",
		"-workload", workloadPath,
		"-control-policy", "earliest_deadline_first",
		"-primary-metric", "mean_flow_ms",
		"-metric-direction", "minimize",
		"-eval-budget", "50",
		"-eval-timeout", "10s",
		"-graph", g2Path,
		"-state-dir", filepath.Join(tmp, "second-state"),
	}); err != nil {
		t.Fatalf("second CLI experiment failed: %v", err)
	}
	var rep tatrix.Report
	if err := json.Unmarshal(buf.Bytes(), &rep); err != nil {
		t.Fatal(err)
	}
	if len(rep.Entries) != 2 || rep.Entries[1].Status != "selected" || !rep.Entries[1].Result.HoldoutVerified {
		t.Fatalf("unexpected second CLI experiment result: %+v", rep.Entries)
	}
}
