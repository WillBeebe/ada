package tatrix

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	coretatrix "github.com/WillBeebe/ada/tatrix"
)

func buildFakeReplayBinary(t *testing.T, name, goSrc string) (string, string) {
	t.Helper()
	srcDir := filepath.Join(t.TempDir(), name+"-src")
	if err := os.MkdirAll(srcDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "go.mod"), []byte("module fakereplay\n\ngo 1.26\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "main.go"), []byte(goSrc), 0o600); err != nil {
		t.Fatal(err)
	}
	outBin := filepath.Join(t.TempDir(), name)
	cmd := exec.Command("go", "build", "-o", outBin, ".")
	cmd.Dir = srcDir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build fake %s: %v\n%s", name, err, string(out))
	}
	raw, err := os.ReadFile(outBin)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	return outBin, hex.EncodeToString(sum[:])
}

func TestLoadOfflineReplayManifestValidation(t *testing.T) {
	dir := t.TempDir()

	// Valid manifest array & object forms.
	arrPath := filepath.Join(dir, "manifest_arr.json")
	validSum := strings.Repeat("a", 64)
	if err := os.WriteFile(arrPath, []byte(`[{"kind":"consilium","binary_path":"/bin/true","sha256":"`+validSum+`"}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	specs, err := LoadOfflineReplayManifest(arrPath)
	if err != nil || len(specs) != 1 || specs[0].Kind != OfflineReplayConsilium {
		t.Fatalf("LoadOfflineReplayManifest(array) = (%+v, %v)", specs, err)
	}

	objPath := filepath.Join(dir, "manifest_obj.json")
	if err := os.WriteFile(objPath, []byte(`{"specs":[{"kind":"inline-inquiry","binary_path":"/bin/true","sha256":"`+validSum+`","work_dir":"/tmp"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	specsObj, err := LoadOfflineReplayManifest(objPath)
	if err != nil || len(specsObj) != 1 || specsObj[0].Kind != OfflineReplayInlineInquiry {
		t.Fatalf("LoadOfflineReplayManifest(object) = (%+v, %v)", specsObj, err)
	}

	badPayloads := map[string]string{
		"empty":          "",
		"empty_list":     "[]",
		"unknown_kind":   `[{"kind":"shell-exec","binary_path":"/bin/sh","sha256":"` + validSum + `"}]`,
		"duplicate_kind": `[{"kind":"consilium","binary_path":"/bin/true","sha256":"` + validSum + `"},{"kind":"consilium","binary_path":"/bin/true","sha256":"` + validSum + `"}]`,
		"bad_sha":        `[{"kind":"consilium","binary_path":"/bin/true","sha256":"deadbeef"}]`,
		"unknown_field":  `[{"kind":"consilium","binary_path":"/bin/true","sha256":"` + validSum + `","shell_cmd":"rm -rf /"}]`,
		"trailing_json":  `[{"kind":"consilium","binary_path":"/bin/true","sha256":"` + validSum + `"}]{}`,
	}
	for name, body := range badPayloads {
		p := filepath.Join(dir, name+".json")
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadOfflineReplayManifest(p); !errors.Is(err, ErrInvalidReplayManifest) {
			t.Fatalf("LoadOfflineReplayManifest(%s) err = %v, want ErrInvalidReplayManifest", name, err)
		}
	}
}

func TestOfflineNectereTrialSHA256MismatchAndRejections(t *testing.T) {
	binPath, goodSHA := buildFakeReplayBinary(t, "consilium-bin", `package main
import "fmt"
func main() {
	fmt.Println(`+"`"+`{"Windows":120,"Questions":120,"Turns":20,"Changes":4,"Matches":90,"SoloMatches":80}`+"`"+`)
}`)

	// Wrong digest at init MUST fail closed.
	wrongSHA := strings.Repeat("0", 64)
	if _, _, err := NewOfflineNectereTrial([]OfflineReplaySpec{{
		Kind:       OfflineReplayConsilium,
		BinaryPath: binPath,
		SHA256:     wrongSHA,
	}}, t.TempDir()); !errors.Is(err, ErrReplayBinaryDigestMismatch) {
		t.Fatalf("NewOfflineNectereTrial(wrong SHA) err = %v, want ErrReplayBinaryDigestMismatch", err)
	}

	// Unknown kind at init MUST fail closed.
	if _, _, err := NewOfflineNectereTrial([]OfflineReplaySpec{{
		Kind:       "unlisted-replay",
		BinaryPath: binPath,
		SHA256:     goodSHA,
	}}, t.TempDir()); !errors.Is(err, ErrInvalidReplayManifest) {
		t.Fatalf("NewOfflineNectereTrial(unknown kind) err = %v, want ErrInvalidReplayManifest", err)
	}

	// Valid init, then tamper with binary before execution -> TOCTOU SHA check rejects!
	tamperBin := filepath.Join(t.TempDir(), "consilium-tamper")
	origBytes, err := os.ReadFile(binPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tamperBin, origBytes, 0o700); err != nil {
		t.Fatal(err)
	}
	_, trial, err := NewOfflineNectereTrial([]OfflineReplaySpec{{
		Kind:       OfflineReplayConsilium,
		BinaryPath: tamperBin,
		SHA256:     goodSHA,
	}}, t.TempDir())
	if err != nil {
		t.Fatalf("NewOfflineNectereTrial: %v", err)
	}

	// Reject non-offline targets, unknown nodes, and canceled contexts.
	for _, badReq := range []coretatrix.Request{
		{ID: "consilium", Target: coretatrix.TargetProduction},
		{ID: "consilium", Target: coretatrix.TargetCanary},
		{ID: "consilium", Target: ""},
		{ID: "unknown-node", Target: coretatrix.TargetOffline},
		{ID: "depth", Target: coretatrix.TargetOffline}, // not configured in specs
	} {
		if _, err := trial(t.Context(), badReq); err == nil {
			t.Fatalf("expected error for request %+v", badReq)
		}
	}
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := trial(canceledCtx, coretatrix.Request{ID: "consilium", Target: coretatrix.TargetOffline}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx err = %v, want context.Canceled", err)
	}

	// Mutate binary on disk -> execution MUST fail with ErrReplayBinaryDigestMismatch.
	if err := os.WriteFile(tamperBin, append(origBytes, '\n'), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := trial(t.Context(), coretatrix.Request{ID: "consilium", Target: coretatrix.TargetOffline}); !errors.Is(err, ErrReplayBinaryDigestMismatch) {
		t.Fatalf("tampered binary exec err = %v, want ErrReplayBinaryDigestMismatch", err)
	}
}

func TestOfflineNectereTrialAllFourReplays(t *testing.T) {
	adaptiveBin, adaptiveSHA := buildFakeReplayBinary(t, "adaptive-reasoning-replay", `package main
import (
	"flag"
	"fmt"
	"os"
)
func main() {
	format := flag.String("format", "", "")
	ablation := flag.String("ablation", "", "")
	seed := flag.Uint64("seed", 0, "")
	resamples := flag.Int("resamples", 0, "")
	flag.Parse()
	if *format != "json" || *seed != 42 || *resamples != 250 {
		fmt.Fprintf(os.Stderr, "unexpected flags: format=%s ablation=%s seed=%d resamples=%d\n", *format, *ablation, *seed, *resamples)
		os.Exit(2)
	}
	if os.Getenv("FAKE_ADAPTIVE_MODE") == "fail_depth" && *ablation == "depth" {
		fmt.Println(`+"`"+`{"depth_vs_width":{"passed":false,"arms":[{"arm":"1_pass","passed":false}]},"invariants":{"passed":true,"checks":[{"name":"zero_interference","passed":true}]}}`+"`"+`)
		os.Exit(1)
	}
	fmt.Println(`+"`"+`{
		"depth_vs_width":{"passed":true,"arms":[{"arm":"2_sequential","passed":true}]},
		"starter_memoria":{"passed":true,"trained_vs_cold_log_loss":{"control_estimate":0.72,"candidate_estimate":0.54,"observed_delta":-0.18,"task_count":64}},
		"targeted_cogitos":{
			"passed":true,
			"rework_v2":{"passed":true,"control_metrics":{"log_loss":0.61},"candidate_metrics":{"log_loss":0.44},"cohort_stats":{"graded_tasks":120}},
			"critic":{"passed":true,"checklist_accuracy":0.79,"conditional_panel_accuracy":0.91,"cohort_stats":{"graded_tasks":80}}
		},
		"invariants":{"passed":true,"checks":[{"name":"zero_interference","passed":true}]},
		"all_passed":true
	}`+"`"+`)
}`)

	elasticBin, elasticSHA := buildFakeReplayBinary(t, "context-elastic-replay", `package main
import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
)
func main() {
	if len(os.Args) < 2 || os.Args[1] != "replay" {
		os.Exit(2)
	}
	fs := flag.NewFlagSet("replay", flag.ExitOnError)
	mode := fs.String("mode", "", "")
	arm := fs.String("arm", "", "")
	out := fs.String("out", "", "")
	_ = fs.Parse(os.Args[2:])
	if *mode != "shadow" || *arm != "A" || *out == "" {
		fmt.Fprintf(os.Stderr, "unexpected replay flags: mode=%s arm=%s out=%s\n", *mode, *arm, *out)
		os.Exit(2)
	}
	liveCalls := 0
	if os.Getenv("FAKE_ELASTIC_BAD") == "1" {
		liveCalls = 2
	}
	payload := fmt.Sprintf(`+"`"+`{"schema_version":"v1","synthetic_qualification":true,"live_provider_calls":%d,"report":{"mode":"shadow","arm":"A","unique_events":12,"stream_gaps":[],"zero_interference_check":true,"report_digest":"abc123"}}`+"`"+`, liveCalls)
	if err := os.WriteFile(filepath.Join(*out, "replay_report.json"), []byte(payload), 0o600); err != nil {
		os.Exit(1)
	}
	fmt.Println("replay ok")
}`)

	inquiryDir := t.TempDir()
	inquiryBin, inquirySHA := buildFakeReplayBinary(t, "inline-inquiry", `package main
import (
	"fmt"
	"os"
)
func main() {
	wd, err := os.Getwd()
	if err != nil || wd != os.Getenv("EXPECT_INQUIRY_WD") {
		fmt.Fprintf(os.Stderr, "wrong wd %q != %q\n", wd, os.Getenv("EXPECT_INQUIRY_WD"))
		os.Exit(2)
	}
	if os.Getenv("FAKE_INQUIRY_BAD") == "1" {
		fmt.Println("panel,policy\narchive,shared")
		return
	}
	fmt.Println("panel,wording,checks,read_cap,round_cap,policy,queries,exact,gained_vs_equal,lost_vs_equal,parents,all_eight,reads,parent_rounds,child_rounds,escalated,unresolved,max_reads,max_rounds,gained_vs_shared,lost_vs_shared")
	fmt.Println("archive,reworded,matched,48,9,shared,128,103,13,0,16,4,645,117,594,27,5,48,9,0,0")
}`)

	consiliumBin, consiliumSHA := buildFakeReplayBinary(t, "consilium", `package main
import (
	"fmt"
	"os"
)
func main() {
	if os.Getenv("FAKE_CONSILIUM_BAD") == "1" {
		fmt.Println(`+"`"+`{"Windows":10,"Questions":10,"Turns":5,"Changes":2,"Matches":99,"SoloMatches":5}`+"`"+`)
		return
	}
	fmt.Println(`+"`"+`{"Windows":120,"Questions":120,"Turns":40,"Changes":6,"Matches":98,"SoloMatches":82}`+"`"+`)
}`)

	t.Setenv("EXPECT_INQUIRY_WD", inquiryDir)
	workRoot := t.TempDir()
	specs := []OfflineReplaySpec{
		{Kind: OfflineReplayAdaptiveReasoning, BinaryPath: adaptiveBin, SHA256: adaptiveSHA, Seed: 42, Resamples: 250},
		{Kind: OfflineReplayContextElastic, BinaryPath: elasticBin, SHA256: elasticSHA},
		{Kind: OfflineReplayInlineInquiry, BinaryPath: inquiryBin, SHA256: inquirySHA, WorkDir: inquiryDir},
		{Kind: OfflineReplayConsilium, BinaryPath: consiliumBin, SHA256: consiliumSHA},
	}
	pin, trial, err := NewOfflineNectereTrial(specs, workRoot)
	if err != nil {
		t.Fatalf("NewOfflineNectereTrial: %v", err)
	}
	if len(pin) != 64 {
		t.Fatalf("expected 64-char evaluator pin, got %q", pin)
	}

	// Verify manifest round-trip produces the identical evaluator pin.
	manifestPath := filepath.Join(t.TempDir(), "offline_manifest.json")
	rawManifest, err := json.Marshal(specs)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifestPath, rawManifest, 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadOfflineReplayManifest(manifestPath)
	if err != nil {
		t.Fatalf("LoadOfflineReplayManifest: %v", err)
	}
	pin2, _, err := NewOfflineNectereTrial(loaded, workRoot)
	if err != nil || pin2 != pin {
		t.Fatalf("manifest round-trip pin = %q, want %q (err=%v)", pin2, pin, err)
	}

	// 1. Adaptive reasoning nodes -> Decision="advance", WinTier=1.
	for _, nodeID := range []string{"depth", "starter", "rework", "critic"} {
		res, err := trial(t.Context(), coretatrix.Request{ID: nodeID, Target: coretatrix.TargetOffline})
		if err != nil {
			t.Fatalf("trial(%s): %v", nodeID, err)
		}
		if res.Decision != "advance" || res.WinTier != 1 || res.Candidate == "" || !res.InterfaceOK {
			t.Fatalf("trial(%s) = %+v, want advance WinTier=1", nodeID, res)
		}
		if !strings.HasPrefix(res.Evidence, "sha256:") {
			t.Fatalf("trial(%s) missing sha256 evidence: %q", nodeID, res.Evidence)
		}
	}

	// 2. Context elastic, inline-inquiry, and consilium -> Decision="proceed", InterfaceOK=true, NOT advance!
	for _, nodeID := range []string{"context", "inquiry", "consilium"} {
		res, err := trial(t.Context(), coretatrix.Request{ID: nodeID, Target: coretatrix.TargetOffline})
		if err != nil {
			t.Fatalf("trial(%s): %v", nodeID, err)
		}
		if res.Decision != "proceed" || !res.InterfaceOK || res.Candidate != "" || res.WinTier != 0 {
			t.Fatalf("trial(%s) = %+v, want proceed InterfaceOK=true Candidate=\"\"", nodeID, res)
		}
	}

	// Verify context-elastic-replay cleaned up temp subdirs in workRoot.
	entries, err := os.ReadDir(workRoot)
	if err != nil || len(entries) != 0 {
		t.Fatalf("workRoot not cleaned up: entries=%d err=%v", len(entries), err)
	}

	// 3. Failure modes: adaptive inconclusive, elastic blocked, inquiry blocked, consilium blocked.
	t.Run("failure_classifications", func(t *testing.T) {
		t.Setenv("FAKE_ADAPTIVE_MODE", "fail_depth")
		resDepth, err := trial(t.Context(), coretatrix.Request{ID: "depth", Target: coretatrix.TargetOffline})
		if err != nil || resDepth.Decision != "inconclusive" || resDepth.Candidate != "" {
			t.Fatalf("failed depth = (%+v, %v), want inconclusive", resDepth, err)
		}

		t.Setenv("FAKE_ELASTIC_BAD", "1")
		resElastic, err := trial(t.Context(), coretatrix.Request{ID: "context", Target: coretatrix.TargetOffline})
		if err != nil || resElastic.Decision != "blocked" || resElastic.InterfaceOK {
			t.Fatalf("bad elastic = (%+v, %v), want blocked", resElastic, err)
		}

		t.Setenv("FAKE_INQUIRY_BAD", "1")
		resInq, err := trial(t.Context(), coretatrix.Request{ID: "inquiry", Target: coretatrix.TargetOffline})
		if err != nil || resInq.Decision != "blocked" || resInq.InterfaceOK {
			t.Fatalf("bad inquiry = (%+v, %v), want blocked", resInq, err)
		}

		t.Setenv("FAKE_CONSILIUM_BAD", "1")
		resCons, err := trial(t.Context(), coretatrix.Request{ID: "consilium", Target: coretatrix.TargetOffline})
		if err != nil || resCons.Decision != "blocked" || resCons.InterfaceOK {
			t.Fatalf("bad consilium = (%+v, %v), want blocked", resCons, err)
		}
	})

	// 4. End-to-end integration with coretatrix.Run across all 7 mapped nodes.
	g := coretatrix.Graph{
		Campaign: "nectere-offline-suite",
		Nodes: []coretatrix.Node{
			{ID: "depth", Target: coretatrix.TargetOffline},
			{ID: "starter", Target: coretatrix.TargetOffline},
			{ID: "rework", Target: coretatrix.TargetOffline},
			{ID: "critic", Target: coretatrix.TargetOffline},
			{ID: "context", Target: coretatrix.TargetOffline, Baseline: "context-shadow-ref"},
			{ID: "inquiry", Target: coretatrix.TargetOffline, Baseline: "inquiry-csv-ref"},
			{ID: "consilium", Target: coretatrix.TargetOffline, Baseline: "consilium-script-ref"},
		},
	}
	rep, err := coretatrix.Run(t.Context(), t.TempDir(), g, pin, trial)
	if err != nil {
		t.Fatalf("coretatrix.Run: %v", err)
	}
	gotStatus := map[string]string{}
	for _, e := range rep.Entries {
		gotStatus[e.ID] = e.Status
	}
	for _, advID := range []string{"depth", "starter", "rework", "critic"} {
		if gotStatus[advID] != "selected" {
			t.Fatalf("node %s status = %q, want selected", advID, gotStatus[advID])
		}
	}
	for _, ifaceID := range []string{"context", "inquiry", "consilium"} {
		if gotStatus[ifaceID] != "interface_ok" {
			t.Fatalf("node %s status = %q, want interface_ok", ifaceID, gotStatus[ifaceID])
		}
	}
}
