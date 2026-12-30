package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/ada/internal/adacli"
)

func buildANBinary(t *testing.T) (binPath, expectedMainModule string) {
	t.Helper()
	// Preserve caller's GOWORK so the test runs both under GOWORK=off (staging)
	// and under a Gate W nested-module workspace, while always keeping GOPROXY=off.
	env := append(os.Environ(), "GOPROXY=off")
	listCmd := exec.CommandContext(t.Context(), "go", "list", "-mod=readonly", "-f", "{{.Module.Path}}", "../cmd/ada")
	listCmd.Env = env
	modOut, err := listCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list ../cmd/ada module failed: %v\n%s", err, modOut)
	}
	expectedMainModule = strings.TrimSpace(string(modOut))
	if expectedMainModule == "" {
		t.Fatalf("go list ../cmd/ada returned empty Module.Path")
	}

	binPath = filepath.Join(t.TempDir(), "ada-bridge")
	buildCmd := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", binPath, "../cmd/ada")
	buildCmd.Env = env
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("go build ../cmd/ada failed: %v\n%s", err, out)
	}
	return binPath, expectedMainModule
}

func runBinary(t *testing.T, workDir, bin string, extraEnv []string, args ...string) (string, string, int) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), bin, args...)
	cmd.Dir = workDir
	cmd.Env = append([]string{"PATH=" + os.Getenv("PATH"), "GOWORK=off", "GOPROXY=off"}, extraEnv...)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	code := 0
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			code = ee.ExitCode()
		} else {
			t.Fatalf("run %v failed unexpectedly: %v", args, err)
		}
	}
	return outBuf.String(), errBuf.String(), code
}

func TestA07_HookRegistrationAndHeadlessRefusal(t *testing.T) {
	h := Hook()
	wantModes := []string{adacli.ModeEventum, adacli.ModeNectere, adacli.ModeAdapters}
	if !slices.Equal(h.Modes, wantModes) {
		t.Fatalf("Hook().Modes = %v, want %v", h.Modes, wantModes)
	}
	hooks := adacli.Hooks{Adapters: h}
	if got := hooks.Flavor(); got != "bridge" {
		t.Fatalf("Flavor() = %q, want bridge", got)
	}
	if got := hooks.MissingModes(); !slices.Equal(got, []string{adacli.ModeConversation}) {
		t.Fatalf("MissingModes() = %v, want [conversation]", got)
	}
	if got := hooks.AvailableModes(); len(got) != 9 {
		t.Fatalf("AvailableModes() = %v (len %d), want len 9", got, len(got))
	}
	var dummy bytes.Buffer
	if err := h.Run(t.Context(), &dummy, "bogus", t.TempDir()); err == nil || !strings.Contains(err.Error(), "unknown -mode") {
		t.Fatalf("Hook().Run(bogus) err = %v, want unknown -mode error", err)
	}

	// Headless core adacli.Hooks{} must refuse all 3 live drill modes without touching -state-dir.
	missingDir := filepath.Join(t.TempDir(), "must-not-exist")
	for _, mode := range wantModes {
		var outBuf, errBuf bytes.Buffer
		code := adacli.Run(t.Context(), adacli.Options{
			Name:    "ada",
			Args:    []string{"-mode=" + mode, "-state-dir=" + missingDir},
			Stdout:  &outBuf,
			Stderr:  &errBuf,
			Signals: []os.Signal{},
		}, adacli.Hooks{})
		if code != adacli.ExitError || outBuf.Len() != 0 || !strings.Contains(errBuf.String(), "ada: unavailable:") ||
			!strings.Contains(errBuf.String(), "github.com/WillBeebe/ada/adapters/nectere/cmd/ada") {
			t.Fatalf("core -mode=%s unexpected: code=%d out=%q err=%q", mode, code, outBuf.String(), errBuf.String())
		}
	}
	if _, err := os.Stat(missingDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("core refusal created state dir %s: err=%v", missingDir, err)
	}
}

func TestA07_ANBinaryBlackBoxAndBuildInfo(t *testing.T) {
	bin, wantMainMod := buildANBinary(t)
	workDir := t.TempDir()

	t.Run("help_flavor_and_no_conv_flags_or_secret_leaks", func(t *testing.T) {
		canaries := []string{"a07-canary-bearer", "a07-canary-asr", "a07-canary-llm"}
		env := []string{
			"ADA_BEARER_TOKEN=" + canaries[0],
			"ADA_ASR_AUTH_TOKEN=" + canaries[1],
			"ADA_LLM_AUTH_TOKEN=" + canaries[2],
		}
		so, se, code := runBinary(t, workDir, bin, env, "-h")
		if code != adacli.ExitOK || so != "" {
			t.Fatalf("-h code=%d stdout=%q stderr=%q", code, so, se)
		}
		if !strings.Contains(se, "Build flavor: bridge") ||
			!strings.Contains(se, "optional modes installed: eventum, nectere, adapters; unavailable: conversation") {
			t.Fatalf("-h missing bridge flavor/capability summary:\n%s", se)
		}
		if strings.Contains(se, "  -conv-") {
			t.Fatalf("bridge binary unexpectedly registers -conv-* flag:\n%s", se)
		}
		for _, c := range canaries {
			if strings.Contains(se, c) {
				t.Fatalf("-h leaked secret canary %q", c)
			}
		}
	})

	t.Run("conversation_unavailable_without_state_dir_writes", func(t *testing.T) {
		missingDir := filepath.Join(t.TempDir(), "no-write-conv")
		for _, args := range [][]string{
			{"-mode=conversation", "-state-dir=" + missingDir},
			{"-mode=conversation", "-conv-mode=dry-run", "-state-dir=" + missingDir},
			{"-conv-mode=local", "-state-dir=" + missingDir},
		} {
			so, se, code := runBinary(t, workDir, bin, nil, args...)
			if code != adacli.ExitError || so != "" || !strings.Contains(se, "ada: unavailable:") {
				t.Fatalf("args=%v code=%d stdout=%q stderr=%q, want exit 1 unavailable", args, code, so, se)
			}
		}
		if _, err := os.Stat(missingDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unavailable conversation created state dir: err=%v", err)
		}
	})

	t.Run("core_demo_unknown_mode_and_bogus_flag", func(t *testing.T) {
		so, se, code := runBinary(t, workDir, bin, nil, "-mode=demo", "-state-dir="+t.TempDir())
		if code != adacli.ExitOK || se != "" || !strings.Contains(so, `"build":18`) {
			t.Fatalf("demo code=%d out=%q err=%q", code, so, se)
		}
		_, se, code = runBinary(t, workDir, bin, nil, "-mode=unknown")
		if code != adacli.ExitError || !strings.Contains(se, `ada: unknown -mode "unknown"`) {
			t.Fatalf("unknown mode code=%d err=%q", code, se)
		}
		_, _, code = runBinary(t, workDir, bin, nil, "-bogus-flag")
		if code != adacli.ExitUsage {
			t.Fatalf("bogus flag code=%d, want %d", code, adacli.ExitUsage)
		}
	})

	t.Run("live_eventum_mode_uses_real_review_host", func(t *testing.T) {
		so, se, code := runBinary(t, workDir, bin, nil, "-mode=eventum", "-state-dir="+t.TempDir())
		if code != adacli.ExitOK || se != "" {
			t.Fatalf("eventum code=%d err=%q", code, se)
		}
		var out struct {
			Mode   string        `json:"mode"`
			Status string        `json:"status"`
			Report adapterReport `json:"report"`
		}
		if err := json.Unmarshal([]byte(so), &out); err != nil {
			t.Fatalf("decode eventum: %v", err)
		}
		if out.Mode != "eventum" || out.Status != "ok" || out.Report.SlotsApplied != 2 ||
			out.Report.DuplicateExecutions != 0 || !out.Report.RebuildParity ||
			out.Report.AdapterProof == nil || !out.Report.AdapterProof.NectereReviewHost {
			t.Fatalf("unexpected eventum output: %+v", out)
		}
	})

	t.Run("live_nectere_mode", func(t *testing.T) {
		so, se, code := runBinary(t, workDir, bin, nil, "-mode=nectere", "-state-dir="+t.TempDir())
		if code != adacli.ExitOK || se != "" {
			t.Fatalf("nectere code=%d err=%q", code, se)
		}
		var out struct {
			Mode   string        `json:"mode"`
			Status string        `json:"status"`
			Report adapterReport `json:"report"`
		}
		if err := json.Unmarshal([]byte(so), &out); err != nil {
			t.Fatalf("decode nectere: %v", err)
		}
		if out.Mode != "nectere" || out.Status != "ok" || out.Report.SlotsApplied != 2 ||
			out.Report.DuplicateExecutions != 0 || !out.Report.RebuildParity {
			t.Fatalf("unexpected nectere output: %+v", out)
		}
	})

	t.Run("live_adapters_mode_and_actual_build_info", func(t *testing.T) {
		so, se, code := runBinary(t, workDir, bin, nil, "-mode=adapters", "-state-dir="+t.TempDir())
		if code != adacli.ExitOK || se != "" {
			t.Fatalf("adapters code=%d err=%q", code, se)
		}
		raw := bytes.TrimSpace([]byte(so))
		if err := validateA02AdaptersOutput(raw); err != nil {
			t.Fatalf("validateA02AdaptersOutput failed: %v", err)
		}
		var doc struct {
			TestedPins a02TestedPins `json:"testedPins"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("decode testedPins: %v", err)
		}
		if doc.TestedPins.MainPath != wantMainMod {
			t.Fatalf("testedPins.mainPath = %q, want actual build main module %q (must never fake old main)", doc.TestedPins.MainPath, wantMainMod)
		}
		if doc.TestedPins.GoVersion != runtime.Version() {
			t.Fatalf("testedPins.goVersion = %q, want %q", doc.TestedPins.GoVersion, runtime.Version())
		}
	})
}

func TestA07_AdditionalNegativeControls(t *testing.T) {
	var buf bytes.Buffer
	if err := Hook().Run(t.Context(), &buf, adacli.ModeAdapters, t.TempDir()); err != nil {
		t.Fatalf("Hook().Run(adapters): %v", err)
	}
	raw := bytes.TrimSpace(buf.Bytes())
	if err := validateA02AdaptersOutput(raw); err != nil {
		t.Fatalf("baseline validateA02AdaptersOutput failed: %v", err)
	}

	mutate := func(fn func(map[string]any)) []byte {
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		fn(m)
		out, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}

	cases := []struct {
		name string
		fn   func(map[string]any)
	}{
		{
			name: "missing_top_level_veto_row",
			fn: func(m map[string]any) {
				rows := m["vetoMatrix"].([]any)
				m["vetoMatrix"] = rows[:len(rows)-1]
			},
		},
		{
			name: "missing_nectere_row_even_with_matching_counter",
			fn: func(m map[string]any) {
				nec := m["nectere"].(map[string]any)
				rows := nec["vetoMatrix"].([]any)
				nec["vetoMatrix"] = rows[:len(rows)-1]
				nec["counters"].(map[string]any)["vetoRowsEvaluated"] = len(rows) - 1
			},
		},
		{
			name: "duplicate_veto_row_id",
			fn: func(m map[string]any) {
				ev := m["eventum"].(map[string]any)
				rows := ev["vetoMatrix"].([]any)
				rows[1].(map[string]any)["id"] = rows[0].(map[string]any)["id"]
			},
		},
		{
			name: "bogus_success_allow_not_dispatched",
			fn: func(m map[string]any) {
				ev := m["eventum"].(map[string]any)
				rows := ev["vetoMatrix"].([]any)
				rows[0].(map[string]any)["dispatched"] = false
			},
		},
		{
			name: "bogus_success_top_level_status",
			fn: func(m map[string]any) {
				m["status"] = "degraded"
			},
		},
		{
			name: "bogus_success_rebuild_parity_false",
			fn: func(m map[string]any) {
				m["nectere"].(map[string]any)["rebuildParity"] = false
			},
		},
		{
			name: "bogus_fake_tables",
			fn: func(m map[string]any) {
				m["adapterProof"].(map[string]any)["fakeTables"] = 1
			},
		},
		{
			name: "duplicate_effect_duplicate_executions",
			fn: func(m map[string]any) {
				m["eventum"].(map[string]any)["duplicateExecutions"] = 1
			},
		},
		{
			name: "duplicate_effect_duplicate_dispatches_top",
			fn: func(m map[string]any) {
				m["counters"].(map[string]any)["duplicateDispatches"] = 1
			},
		},
		{
			name: "duplicate_effect_duplicate_dispatches_adapter",
			fn: func(m map[string]any) {
				m["nectere"].(map[string]any)["counters"].(map[string]any)["duplicateDispatches"] = 1
			},
		},
		{
			name: "duplicate_effect_double_mutation",
			fn: func(m map[string]any) {
				nec := m["nectere"].(map[string]any)
				rows := nec["vetoMatrix"].([]any)
				rows[0].(map[string]any)["mutations"] = 2
			},
		},
		{
			name: "unexpected_counter_peak_rss",
			fn: func(m map[string]any) {
				m["counters"].(map[string]any)["peakRSSBytes"] = 1024
			},
		},
		{
			name: "unexpected_counter_cross_host_rtt",
			fn: func(m map[string]any) {
				m["counters"].(map[string]any)["crossHostPartitionRTTNs"] = 42
			},
		},
		{
			name: "unexpected_counter_veto_rows_mismatch",
			fn: func(m map[string]any) {
				m["counters"].(map[string]any)["vetoRowsEvaluated"] = 99
			},
		},
		{
			name: "missing_tested_pin_nectere",
			fn: func(m map[string]any) {
				tp := m["testedPins"].(map[string]any)
				mods := tp["modules"].([]any)
				filtered := make([]any, 0, len(mods))
				for _, item := range mods {
					if item.(map[string]any)["path"] != "github.com/WillBeebe/nectere/v2" {
						filtered = append(filtered, item)
					}
				}
				tp["modules"] = filtered
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateA02AdaptersOutput(mutate(tc.fn)); err == nil {
				t.Fatalf("negative control %q unexpectedly passed validation", tc.name)
			}
		})
	}
}
