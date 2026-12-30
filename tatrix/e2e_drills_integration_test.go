//go:build integration

package tatrix_test

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada/tatrix"
)

func drillSHA256File(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func drillCleanGoEnv() []string {
	var out []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "GOWORK=") || strings.HasPrefix(kv, "GOPROXY=") {
			continue
		}
		out = append(out, kv)
	}
	return append(out, "GOWORK=off", "GOPROXY=off")
}

func drillSiblingRepo(t *testing.T, name string) string {
	t.Helper()
	p, err := filepath.Abs(filepath.Join("..", "..", name))
	if err != nil {
		t.Fatalf("resolve sibling repo %s: %v", name, err)
	}
	fi, err := os.Stat(p)
	if err != nil || !fi.IsDir() {
		t.Fatalf("required sibling repo %s missing at %s (no skips permitted): %v", name, p, err)
	}
	return p
}

// TestE2EDrill_CrossRepoContracts is the sibling-repository half of the
// original TestE2EDrill_ActivationBoundaryAndCrossRepoContracts (the always-on
// in-repo activation-boundary and cohort/holdout half lives in
// TestE2EDrill_ActivationBoundary in e2e_drills_test.go). It verifies real
// cross-repo contracts across ada-conversation, catena-labs/cogitamus/ada,
// ada/cmd/ada, and nectere (zero skips, zero sleeps) and is invoked as a
// mandatory integration check via `make verify-integrations`.
func TestE2EDrill_CrossRepoContracts(t *testing.T) {
	ctx := t.Context()
	srv := newDrillNectereServer(t)
	env := drillCleanGoEnv()
	binDir := t.TempDir()

	// 3. Real ada-conversation contract: fail-closed --live=true, A3/E4 locked off,
	//    reversible S0 default over authenticated loopback HTTP, and browser/turn consent tests.
	adaConvDir := drillSiblingRepo(t, "ada-conversation")
	serverBin := filepath.Join(binDir, "ada-server")
	runCmd := func(dir string, name string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, name, args...)
		cmd.Dir = dir
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s %v (dir=%s) failed: %v\n%s", name, args, dir, err, out)
		}
		return string(out)
	}
	runCmd(adaConvDir, "go", "build", "-mod=readonly", "-o", serverBin, "./cmd/ada-server")

	expectFail := func(want string, args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, serverBin, args...)
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if err == nil || !strings.Contains(strings.ToLower(string(out)), strings.ToLower(want)) {
			t.Fatalf("ada-server %v: err=%v out=%q (want failure containing %q)", args, err, string(out), want)
		}
	}
	expectFail("live asr required", "--bearer-token=tok", "--live=true")
	expectFail("560 ms", "--bearer-token=tok", "--live=false", "--features=A3")
	expectFail("retired", "--bearer-token=tok", "--live=false", "--features=E4")

	srvCtx, cancelSrv := context.WithTimeout(ctx, 15*time.Second)
	defer cancelSrv()
	srvCmd := exec.CommandContext(srvCtx, serverBin, "--bearer-token=tok", "--live=false", "--listen=127.0.0.1:0")
	srvCmd.Env = env
	stdoutPipe, err := srvCmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	if err := srvCmd.Start(); err != nil {
		t.Fatalf("start ada-server: %v", err)
	}
	t.Cleanup(func() {
		cancelSrv()
		_ = srvCmd.Wait()
	})
	lineCh := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stdoutPipe)
		if sc.Scan() {
			lineCh <- sc.Text()
		}
	}()
	var listenLine string
	select {
	case listenLine = <-lineCh:
	case <-srvCtx.Done():
		t.Fatalf("timed out reading ada-server startup line")
	}
	var startInfo struct {
		Status      string `json:"status"`
		Listen      string `json:"listen"`
		Arm         string `json:"arm"`
		Speculation bool   `json:"speculation"`
	}
	if err := json.Unmarshal([]byte(listenLine), &startInfo); err != nil || startInfo.Status != "listening" || startInfo.Arm != "S0" || startInfo.Speculation {
		t.Fatalf("unexpected ada-server startup: %q (%+v) err=%v", listenLine, startInfo, err)
	}
	httpClient := &http.Client{Timeout: 5 * time.Second}
	unauthResp, err := httpClient.Get("http://" + startInfo.Listen + "/health")
	if err != nil {
		t.Fatalf("unauth /health: %v", err)
	}
	unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauth /health status = %d, want 401", unauthResp.StatusCode)
	}
	hReq, _ := http.NewRequestWithContext(srvCtx, http.MethodGet, "http://"+startInfo.Listen+"/health", nil)
	hReq.Header.Set("Authorization", "Bearer tok")
	hResp, err := httpClient.Do(hReq)
	if err != nil {
		t.Fatalf("auth /health: %v", err)
	}
	var hr struct {
		Speculation       bool     `json:"speculation"`
		D3Isolated        bool     `json:"d3_isolated"`
		A3EndpointMS      int      `json:"a3_endpoint_ms"`
		E4LearningEnabled bool     `json:"e4_learning_enabled"`
		ActiveFeatures    []string `json:"active_features"`
	}
	if err := json.NewDecoder(hResp.Body).Decode(&hr); err != nil {
		hResp.Body.Close()
		t.Fatalf("decode /health: %v", err)
	}
	hResp.Body.Close()
	if hResp.StatusCode != http.StatusOK || hr.Speculation || !hr.D3Isolated || hr.A3EndpointMS != 560 || hr.E4LearningEnabled || len(hr.ActiveFeatures) != 0 {
		t.Fatalf("unexpected /health invariants: code=%d %+v", hResp.StatusCode, hr)
	}
	convOut := runCmd(adaConvDir, "go", "test", "-mod=readonly", "-count=1", "-v", "./turn", "./browser",
		"-run", "^(TestDefaultEngineConfigIsFrozenS0AndRejectsRetiredFeatures|TestAllFeaturesOptInAndSingleFlagRollbackToS0|TestF2FirstFrameHandshakeAndLifecycle)$")
	if strings.Contains(convOut, "no tests to run") || strings.Count("\n"+convOut, "\n--- PASS: Test") != 3 {
		t.Fatalf("unexpected ada-conversation targeted test output:\n%s", convOut)
	}

	// 4. Real catena-labs/cogitamus/ada (25-node/37-edge graph + cmd/trial) + ada/cmd/ada CLI.
	labDir := drillSiblingRepo(t, "catena-labs")
	adaDir, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolve ada dir: %v", err)
	}
	trialBin := filepath.Join(binDir, "trial")
	adaBin := filepath.Join(binDir, "ada")
	runCmd(labDir, "go", "build", "-mod=readonly", "-o", trialBin, "./cogitamus/ada/cmd/trial")
	runCmd(adaDir, "go", "build", "-mod=readonly", "-o", adaBin, "./cmd/ada")

	planOut := runCmd(labDir, trialBin, "plan", "--format", "json")
	var labPlan struct {
		SchemaVersion string   `json:"schema_version"`
		NodeCount     int      `json:"node_count"`
		EdgeCount     int      `json:"edge_count"`
		ReadyIDs      []string `json:"ready_ids"`
		BlockedIDs    []string `json:"blocked_ids"`
	}
	if err := json.Unmarshal([]byte(planOut), &labPlan); err != nil || labPlan.SchemaVersion != "ada07-graph/v1" || labPlan.NodeCount != 25 || labPlan.EdgeCount != 37 || !slices.Equal(labPlan.ReadyIDs, []string{"F1", "F2"}) || len(labPlan.BlockedIDs) != 23 {
		t.Fatalf("unexpected lab plan: %+v err=%v", labPlan, err)
	}

	manifestPath := filepath.Join(labDir, "cogitamus/ada/testdata/manifest.json")
	manifestBefore := drillSHA256File(t, manifestPath)
	smallGraphPath := filepath.Join(t.TempDir(), "foundation.json")
	drillWriteJSON(t, smallGraphPath, map[string]any{
		"campaign": "ada07-foundation-e2e",
		"nodes": []map[string]any{
			{"id": "F1", "fallback": "offline-contract"},
			{"id": "F2", "fallback": "offline-contract"},
			{"id": "07-offline", "after": []string{"F1", "F2"}},
		},
	})
	dryDir := t.TempDir()
	dryPlanRaw := runCmd(dryDir, adaBin, "-mode=tatrix", "plan", "-graph", smallGraphPath)
	if entries, err := os.ReadDir(dryDir); err != nil || len(entries) != 0 {
		t.Fatalf("dry-run plan wrote unexpected files: %v err=%v", entries, err)
	}
	var dryPlanRep tatrix.Report
	if err := json.Unmarshal([]byte(dryPlanRaw), &dryPlanRep); err != nil || !slices.Equal(drillEntryByID(t, dryPlanRep, "07-offline").Missing, []string{"F1", "F2"}) {
		t.Fatalf("unexpected dry-run plan report: %s err=%v", dryPlanRaw, err)
	}
	runLabCLI := func() (string, []string) {
		sd := t.TempDir()
		raw := runCmd(labDir, adaBin, "-mode=tatrix", "run", "-graph", smallGraphPath, "-trial", trialBin, "-manifest", manifestPath, "-state-dir", sd)
		var rep tatrix.Report
		if err := json.Unmarshal([]byte(raw), &rep); err != nil {
			t.Fatalf("decode ada run report: %v\n%s", err, raw)
		}
		var sig []string
		for _, e := range rep.Entries {
			dec := ""
			if e.Result != nil {
				dec = e.Result.Decision
			}
			sig = append(sig, fmt.Sprintf("%s=%s:%s:%s", e.ID, e.Status, e.Selection, dec))
		}
		return sd, sig
	}
	sd1, sig1 := runLabCLI()
	_, sig2 := runLabCLI()
	if !slices.Equal(sig1, sig2) {
		t.Fatalf("second offline CLI run drifted: %v vs %v", sig1, sig2)
	}
	if drillSHA256File(t, manifestPath) != manifestBefore {
		t.Fatalf("frozen baseline manifest.json was mutated")
	}
	whyRaw := runCmd(labDir, adaBin, "-mode=tatrix", "why", "-state-dir", sd1, "-node", "07-offline")
	var whyCLI tatrix.WhyExplanation
	if err := json.Unmarshal([]byte(whyRaw), &whyCLI); err != nil || whyCLI.NodeID != "07-offline" || len(whyCLI.EdgeChecks) != 2 {
		t.Fatalf("unexpected CLI why: %q err=%v", whyRaw, err)
	}
	// Exercise pause/resume and watch-jobs -once via real CLI.
	runCmd(labDir, adaBin, "-mode=tatrix", "pause", "-state-dir", sd1, "-reason", "drill-pause")
	var pausedRep tatrix.Report
	if err := json.Unmarshal([]byte(runCmd(labDir, adaBin, "-mode=tatrix", "status", "-state-dir", sd1)), &pausedRep); err != nil || !pausedRep.Paused || pausedRep.PauseWhy != "drill-pause" {
		t.Fatalf("pause/status mismatch: %+v err=%v", pausedRep, err)
	}
	runCmd(labDir, adaBin, "-mode=tatrix", "resume", "-state-dir", sd1, "-trial", trialBin, "-manifest", manifestPath)
	var resumedCLIRep tatrix.Report
	if err := json.Unmarshal([]byte(runCmd(labDir, adaBin, "-mode=tatrix", "status", "-state-dir", sd1)), &resumedCLIRep); err != nil || resumedCLIRep.Paused {
		t.Fatalf("resume/status mismatch: %+v err=%v", resumedCLIRep, err)
	}
	watchOut := runCmd(labDir, adaBin, "-mode=tatrix", "watch-jobs", "-state-dir", sd1, "-nectere-url", srv.URL(), "-nectere-token", drillAuthToken, "-once")
	if !strings.Contains(watchOut, `"operation":"watch-jobs"`) {
		t.Fatalf("unexpected watch-jobs output: %s", watchOut)
	}

	// 5. Real nectere durable experiment feed, gap retry, inconclusive expiry & global default tests.
	nectereDir := drillSiblingRepo(t, "nectere")
	necOut := runCmd(nectereDir, "go", "test", "-mod=readonly", "-count=1", "-v", "./internal/decisions",
		"-run", "^(TestExperimentFeed_DurableEveryJobAndNoRawUserContent|TestExperimentFeed_PartialWriteRetainsGapAndRetriesCleanly|TestExperimentFeed_TatrixPolicyAndGlobalApprovalDefault|TestEvaluateExperiment_GapBlocksPromotionAndBoundedNoWinExpiryInconclusive|TestEvaluateScopedExperiments_SourceIsolationAndManagedAutoGraduate|TestEvaluateExperiment_OpenTelemetryGapHoldsPromotionAndPreventsPrematureExpiry)$")
	if strings.Contains(necOut, "no tests to run") || strings.Count("\n"+necOut, "\n--- PASS: Test") != 6 {
		t.Fatalf("unexpected nectere targeted test output:\n%s", necOut)
	}
}
