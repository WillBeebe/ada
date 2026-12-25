package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	tatrixadapter "github.com/WillBeebe/ada/adapters/tatrix"
	"github.com/WillBeebe/ada/tatrix"
)

func TestTatrixPlanOnly(t *testing.T) {
	var out bytes.Buffer
	state := filepath.Join(t.TempDir(), "uncreated")
	if err := runTatrix(t.Context(), &out, "../../tatrix/examples/ada07.json", "", "", state); err != nil {
		t.Fatal(err)
	}
	var g tatrix.Graph
	if err := json.Unmarshal(out.Bytes(), &g); err != nil || len(g.Nodes) != 19 {
		t.Fatal(err, g)
	}
	seen := map[string]bool{}
	for _, n := range g.Nodes {
		for _, p := range n.After {
			if !seen[p] {
				t.Fatal(n)
			}
		}
		seen[n.ID] = true
	}
	for _, id := range []string{"07-pilot", "07", "A3", "E4"} {
		if seen[id] {
			t.Fatal(id)
		}
	}
	if _, err := os.Stat(state); !os.IsNotExist(err) {
		t.Fatal("preview wrote state")
	}
}

func TestTatrixSafetyOverridesWin(t *testing.T) {
	dir := t.TempDir()
	for _, file := range []string{"manifest.json", "report.md", "rows.jsonl"} {
		if err := os.WriteFile(filepath.Join(dir, file), []byte("test"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	raw := `{"schema_version":"ada-experiment-artifact/v1","experiment_id":"A1","chosen_arm":"candidate","chosen_reason":"test","decision":"advance","gate":{"passed":true,"safety_passed":false}}`
	if err := os.WriteFile(filepath.Join(dir, "summary.json"), []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	r, err := offlineResult(dir, "A1")
	if err != nil || r.Decision != "blocked" || r.Candidate != "" {
		t.Fatal(r, err)
	}
	if _, err := offlineResult(dir, "C1"); err == nil {
		t.Fatal("wrong study accepted")
	}
}

func writeFakeOfflineTrialScript(t *testing.T, dir string) string {
	t.Helper()
	script := `#!/bin/sh
set -eu
cmd="$1"
shift
case "$cmd" in
  report)
    exit 0
    ;;
  f1|f2|offline)
    out=""
    while [ $# -gt 0 ]; do
      if [ "$1" = "--out" ]; then out="$2"; shift 2; else shift; fi
    done
    id="07-offline"
    [ "$cmd" = "f1" ] && id="F1"
    [ "$cmd" = "f2" ] && id="F2"
    mkdir -p "$out"
    printf '{"id":"%s"}\n' "$id" > "$out/manifest.json"
    printf '{"row":1}\n' > "$out/rows.jsonl"
    printf '# Report %s\n' "$id" > "$out/report.md"
    printf '{"schema_version":"ada-experiment-artifact/v1","experiment_id":"%s","chosen_arm":"%s-cand","chosen_reason":"ok","decision":"advance","gate":{"passed":true,"safety_passed":true,"stop_and_rollback_required":false}}\n' "$id" "$id" > "$out/summary.json"
    ;;
  study)
    id=""
    out=""
    runid="result"
    while [ $# -gt 0 ]; do
      case "$1" in
        --id) id="$2"; shift 2 ;;
        --out) out="$2"; shift 2 ;;
        --run-id) runid="$2"; shift 2 ;;
        *) shift ;;
      esac
    done
    target="$out/$id/$runid"
    mkdir -p "$target"
    printf '{"id":"%s"}\n' "$id" > "$target/manifest.json"
    printf '{"row":1}\n' > "$target/rows.jsonl"
    printf '# Report %s\n' "$id" > "$target/report.md"
    printf '{"schema_version":"ada-experiment-artifact/v1","experiment_id":"%s","chosen_arm":"%s-cand","chosen_reason":"ok","decision":"advance","gate":{"passed":true,"safety_passed":true,"stop_and_rollback_required":false}}\n' "$id" "$id" > "$target/summary.json"
    ;;
  *)
    exit 2
    ;;
esac
`
	path := filepath.Join(dir, "fake-trial.sh")
	if err := os.WriteFile(path, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestTatrixCLIOperationsPlanRunStatusWhyPauseResumeImportRollback(t *testing.T) {
	tmp := t.TempDir()
	graphPath := filepath.Join(tmp, "mini.json")
	graphJSON := `{
  "campaign": "cli-ops-test",
  "nodes": [
    {"id":"F1","fallback":"offline-contract"},
    {"id":"F2","fallback":"offline-contract"},
    {"id":"07-offline","after":["F1","F2"]},
    {"id":"A1","after":["07-offline"]}
  ]
}`
	if err := os.WriteFile(graphPath, []byte(graphJSON), 0600); err != nil {
		t.Fatal(err)
	}
	manifestPath := filepath.Join(tmp, "manifest.json")
	if err := os.WriteFile(manifestPath, []byte(`{"fixtures":1}`), 0600); err != nil {
		t.Fatal(err)
	}
	trialBin := writeFakeOfflineTrialScript(t, tmp)

	// 1. Dry-run plan (no state-dir -> zero disk writes, full Report returned).
	var buf bytes.Buffer
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{"plan", "-graph", graphPath}); err != nil {
		t.Fatalf("plan dry-run: %v", err)
	}
	var dryPlan tatrix.Report
	if err := json.Unmarshal(buf.Bytes(), &dryPlan); err != nil {
		t.Fatalf("decode dry plan: %v", err)
	}
	if dryPlan.Campaign != "cli-ops-test" || len(dryPlan.Entries) != 4 || dryPlan.Ledger == nil {
		t.Fatalf("unexpected dry plan report: %+v", dryPlan)
	}

	// 2. Durable plan + status + why + pause + resume.
	stateDir := filepath.Join(tmp, "campaign-1")
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{"plan", "-graph", graphPath, "-state-dir", stateDir}); err != nil {
		t.Fatalf("durable plan: %v", err)
	}

	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{"why", "-state-dir", stateDir, "-node", "07-offline"}); err != nil {
		t.Fatalf("why: %v", err)
	}
	var why tatrix.WhyExplanation
	if err := json.Unmarshal(buf.Bytes(), &why); err != nil {
		t.Fatalf("decode why: %v", err)
	}
	if why.NodeID != "07-offline" || !strings.Contains(why.Summary, "waiting_on=F1,F2") {
		t.Fatalf("unexpected why explanation: %+v", why)
	}

	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{"pause", "-state-dir", stateDir, "-reason", "operator_check"}); err != nil {
		t.Fatalf("pause: %v", err)
	}
	var pausedRep tatrix.Report
	if err := json.Unmarshal(buf.Bytes(), &pausedRep); err != nil {
		t.Fatalf("decode pause: %v", err)
	}
	if !pausedRep.Paused || pausedRep.PauseWhy != "operator_check" {
		t.Fatalf("expected paused report with reason operator_check, got %+v", pausedRep)
	}

	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"resume", "-state-dir", stateDir, "-trial", trialBin, "-manifest", manifestPath,
	}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	var resumedRep tatrix.Report
	if err := json.Unmarshal(buf.Bytes(), &resumedRep); err != nil {
		t.Fatalf("decode resume: %v", err)
	}
	if resumedRep.Paused {
		t.Fatalf("expected resumed report Paused=false")
	}
	var a1Done bool
	for _, e := range resumedRep.Entries {
		if e.ID == "A1" && e.Selection == "A1-cand" {
			a1Done = true
		}
	}
	if !a1Done {
		t.Fatalf("expected resume to execute A1 cleanly, got entries %+v", resumedRep.Entries)
	}

	// 3. status on completed campaign.
	buf.Reset()
	if err := runTatrixCmd(t.Context(), &buf, tatrixCLIOptions{
		Op:       "status",
		StateDir: stateDir,
		SortBy:   "id",
	}); err != nil {
		t.Fatalf("status: %v", err)
	}
	var statusRep tatrix.Report
	if err := json.Unmarshal(buf.Bytes(), &statusRep); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if len(statusRep.Entries) != 4 {
		t.Fatalf("status entries = %d, want 4", len(statusRep.Entries))
	}

	// 4. import-evidence on campaign.
	evPath := filepath.Join(tmp, "evidence.json")
	evJSON := `[
  {"job_id":"prod-job-1","terminal_generation":1,"node_id":"A1","cohort":"prod","actually_exposed":true,"is_treatment":true,"arm":"treatment","quality":0.95,"first_pass_accept":true,"inference_cost_usd":0.03,"duration_ms":210},
  {"job_id":"prod-job-2","terminal_generation":1,"node_id":"A1","cohort":"prod","actually_exposed":true,"is_treatment":false,"arm":"control","quality":0.85,"first_pass_accept":true,"inference_cost_usd":0.04,"duration_ms":250}
]`
	if err := os.WriteFile(evPath, []byte(evJSON), 0600); err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"import-evidence", "-state-dir", stateDir, "-evidence", evPath,
	}); err != nil {
		t.Fatalf("import-evidence: %v", err)
	}
	var impRep tatrix.Report
	if err := json.Unmarshal(buf.Bytes(), &impRep); err != nil {
		t.Fatalf("decode import-evidence: %v", err)
	}
	var a1Exposed uint64
	if impRep.Ledger != nil {
		for _, row := range impRep.Ledger.Rows {
			if row.NodeID == "A1" {
				a1Exposed = row.ExposedJobs
			}
		}
	}
	if a1Exposed != 2 {
		t.Fatalf("A1 ExposedJobs after import-evidence = %d, want 2", a1Exposed)
	}

	// 5. run subcommand on fresh state-dir.
	runDir := filepath.Join(tmp, "campaign-run")
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"run", "-graph", graphPath, "-state-dir", runDir, "-trial", trialBin, "-manifest", manifestPath,
	}); err != nil {
		t.Fatalf("run: %v", err)
	}
	var runRep tatrix.Report
	if err := json.Unmarshal(buf.Bytes(), &runRep); err != nil {
		t.Fatalf("decode run: %v", err)
	}
	if len(runRep.Entries) != 4 {
		t.Fatalf("run entries = %d, want 4", len(runRep.Entries))
	}

	// 6. rollback subcommand on a campaign with real CAS pins (F1 -> A1 -> A2; independent B1).
	rbDir := filepath.Join(tmp, "campaign-rb")
	makeNode := func(id string, after []string, group string) tatrix.Node {
		return tatrix.Node{
			ID:                     id,
			After:                  after,
			Title:                  id,
			Hypothesis:             "Hypothesis " + id,
			Comparator:             "control",
			PrimaryMetric:          "quality_score",
			ExposureWindow:         "24h",
			StoppingRule:           "msprt_alpha_0.05",
			ExpectedCostMillicents: 100,
			RollbackPath:           "pin:base",
			OverlapGroup:           group,
		}
	}
	rbGraph := tatrix.Graph{
		Campaign: "cli-rb",
		Nodes: []tatrix.Node{
			makeNode("F1", nil, "base"),
			makeNode("A1", []string{"F1"}, "track-a"),
			makeNode("A2", []string{"A1"}, "track-a"),
			makeNode("B1", []string{"F1"}, "track-b"),
		},
	}
	if _, err := tatrix.RunWithOptions(t.Context(), rbDir, rbGraph, "eval-pin-cli-rb", func(_ context.Context, req tatrix.Request) (tatrix.Result, error) {
		return tatrix.Result{
			Decision:     "advance",
			Candidate:    req.ID + "-cand",
			Evidence:     "sha256:ev-" + req.ID,
			Reason:       "win",
			InterfaceOK:  true,
			WinTier:      1,
			OverlapGroup: "track-" + strings.ToLower(req.ID[:1]),
		}, nil
	}, tatrix.RunOptions{AutoAdoptWins: true}); err != nil {
		t.Fatalf("seed rollback campaign: %v", err)
	}
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"rollback", "-state-dir", rbDir, "-target", "A1", "-reason", "cli_selective_rb",
	}); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	var rbRep tatrix.Report
	if err := json.Unmarshal(buf.Bytes(), &rbRep); err != nil {
		t.Fatalf("decode rollback: %v", err)
	}
	var a2Stale, b1Stale bool
	for _, e := range rbRep.Entries {
		if e.ID == "A2" && e.StaleReason != "" {
			a2Stale = true
		}
		if e.ID == "B1" && e.StaleReason != "" {
			b1Stale = true
		}
	}
	if !a2Stale || b1Stale {
		t.Fatalf("expected A2 stale=true and B1 stale=false, got A2=%v B1=%v", a2Stale, b1Stale)
	}

	// Unknown operation must fail closed.
	if err := runTatrixCmd(t.Context(), &buf, tatrixCLIOptions{Op: "unknown-op"}); err == nil {
		t.Fatal("expected error for unknown tatrix op")
	}
}

func TestTatrixCLIWatchJobsAndLiveRollback(t *testing.T) {
	const token = "cli-loopback-token"
	var (
		mu         sync.Mutex
		pctZeroed  bool
		stateSetRB bool
	)
	boolTrue := true
	events := []tatrixadapter.CompletionEvent{
		{
			EventID:             "e1",
			JobID:               "j1",
			Seq:                 1,
			SourceKind:          tatrixadapter.SourceKindProduct,
			TerminalStatus:      "completed",
			TerminalGen:         1,
			HasExposure:         true,
			PrimaryExperimentID: "exp-a1",
			PrimaryArm:          "treatment",
			QualityScore:        0.92,
			FirstPassAccepted:   true,
			CostUSD:             0.05,
			DurationMs:          190,
			PlanningEvent:       &boolTrue,
		},
		{
			EventID:        "e2",
			JobID:          "j2",
			Seq:            2,
			SourceKind:     tatrixadapter.SourceKindCoding, // MUST be filtered out!
			TerminalStatus: "completed",
			TerminalGen:    1,
			PlanningEvent:  &boolTrue,
		},
		{
			EventID:        "e3",
			JobID:          "j3",
			Seq:            3,
			SourceKind:     tatrixadapter.SourceKindDoc, // MUST be filtered out!
			TerminalStatus: "completed",
			TerminalGen:    1,
			PlanningEvent:  &boolTrue,
		},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sidecar-Token") != token {
			http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/telemetry/experiments/completions":
			var since int64
			_, _ = fmt.Sscanf(r.URL.Query().Get("since_seq"), "%d", &since)
			var out []tatrixadapter.CompletionEvent
			for _, ev := range events {
				if ev.Seq > since {
					out = append(out, ev)
				}
			}
			_ = json.NewEncoder(w).Encode(tatrixadapter.CompletionFeedPage{
				Events:    out,
				SinceSeq:  since,
				NextSeq:   3,
				LatestSeq: 3,
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/telemetry/experiments/exp-a1/pct":
			mu.Lock()
			pctZeroed = true
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(tatrixadapter.ExperimentMutationResponse{
				Experiment: &tatrixadapter.ExperimentSpec{ID: "exp-a1", TreatmentPct: 0, State: tatrixadapter.StateRunning},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/telemetry/experiments/exp-a1/state":
			mu.Lock()
			stateSetRB = true
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(tatrixadapter.ExperimentMutationResponse{
				Experiment: &tatrixadapter.ExperimentSpec{ID: "exp-a1", TreatmentPct: 0, State: tatrixadapter.StateRolledBack},
			})
		default:
			http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		}
	}))
	defer srv.Close()

	stateDir := t.TempDir()
	g := tatrix.Graph{
		Campaign: "watch-cli",
		Nodes: []tatrix.Node{
			{
				ID:                     "A1",
				Title:                  "A1",
				Hypothesis:             "Speed up turn loop",
				Comparator:             "control",
				PrimaryMetric:          "quality_score",
				ExposureWindow:         "24h",
				StoppingRule:           "msprt_alpha_0.05",
				ExpectedCostMillicents: 100,
				RollbackPath:           "pin:base",
			},
		},
	}
	if _, err := tatrix.Plan(t.Context(), stateDir, g, "eval-pin-watch"); err != nil {
		t.Fatal(err)
	}

	// Non-loopback URL must fail closed.
	var buf bytes.Buffer
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"watch-jobs", "-state-dir", stateDir, "-nectere-url", "https://example.com", "-nectere-token", token, "-once",
	}); err == nil {
		t.Fatal("expected watch-jobs to reject non-loopback URL")
	}

	// First watch-jobs -once drain imports product job and filters coding+doc.
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"watch-jobs",
		"-state-dir", stateDir,
		"-nectere-url", srv.URL,
		"-nectere-token", token,
		"-exp-node-map", "exp-a1=A1",
		"-once",
	}); err != nil {
		t.Fatalf("watch-jobs -once: %v", err)
	}
	var watchOut struct {
		Mode      string                   `json:"mode"`
		Operation string                   `json:"operation"`
		Poll      tatrixadapter.PollResult `json:"poll"`
	}
	if err := json.Unmarshal(buf.Bytes(), &watchOut); err != nil {
		t.Fatalf("decode watch-jobs output: %v", err)
	}
	if watchOut.Operation != "watch-jobs" || watchOut.Poll.ImportedCount != 1 || watchOut.Poll.FilteredCount != 2 || watchOut.Poll.EndSeq != 3 {
		t.Fatalf("unexpected watch-jobs poll result: %+v", watchOut)
	}

	// Second watch-jobs -once resumes from persisted cursor seq=3 with 0 new imports.
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"watch-jobs",
		"-state-dir", stateDir,
		"-nectere-url", srv.URL,
		"-nectere-token", token,
		"-exp-node-map", "exp-a1=A1",
		"-once",
	}); err != nil {
		t.Fatalf("second watch-jobs -once: %v", err)
	}
	watchOut = struct {
		Mode      string                   `json:"mode"`
		Operation string                   `json:"operation"`
		Poll      tatrixadapter.PollResult `json:"poll"`
	}{}
	if err := json.Unmarshal(buf.Bytes(), &watchOut); err != nil {
		t.Fatalf("decode second watch-jobs output: %v", err)
	}
	if watchOut.Poll.StartSeq != 3 || watchOut.Poll.EndSeq != 3 || watchOut.Poll.ImportedCount != 0 {
		t.Fatalf("expected second drain to start at seq=3 with 0 imports, got %+v", watchOut.Poll)
	}

	// Coordinated live rollback via CLI rollback -nectere-url ... -experiment-id exp-a1.
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"rollback",
		"-state-dir", stateDir,
		"-nectere-url", srv.URL,
		"-nectere-token", token,
		"-experiment-id", "exp-a1",
		"-reason", "live_cli_rollback",
	}); err != nil {
		t.Fatalf("live rollback: %v", err)
	}
	mu.Lock()
	gotPct, gotState := pctZeroed, stateSetRB
	mu.Unlock()
	if !gotPct || !gotState {
		t.Fatalf("expected Nectere rollback pct=0 and state=rolled_back, got pct=%v state=%v", gotPct, gotState)
	}
}
