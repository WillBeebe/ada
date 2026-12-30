package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/ada/internal/adacli"
)

func stubConversationHook() *adacli.ConversationHook {
	var mode, token string
	return &adacli.ConversationHook{
		BindFlags: func(fs *flag.FlagSet) {
			mode, token = "local", ""
			fs.StringVar(&mode, "conv-mode", "local", "stub mode")
			fs.StringVar(&token, "conv-bearer-token", "", "stub token")
		},
		Run: func(_ context.Context, out io.Writer) error {
			_ = token
			status := "ok"
			if mode == "dry-run" {
				status = "dry_run_ok"
			}
			_, err := io.WriteString(out, `{"mode":"conversation","status":"`+status+`"}`+"\n")
			return err
		},
	}
}

// stubAdaptersHook exercises the four-profile hook wiring matrix in cmd/ada
// without importing github.com/WillBeebe/ada/adapters/nectere/cli (AN). Real
// live adapter drill execution (eventum, nectere, adapters) lives in
// adapters/nectere/cli/.
func stubAdaptersHook() *adacli.AdapterDrillsHook {
	return &adacli.AdapterDrillsHook{
		Modes: []string{adacli.ModeEventum, adacli.ModeNectere, adacli.ModeAdapters},
		Run: func(_ context.Context, out io.Writer, mode, _ string) error {
			switch mode {
			case adacli.ModeEventum, adacli.ModeNectere, adacli.ModeAdapters:
				_, err := io.WriteString(out, `{"mode":"`+mode+`","status":"ok"}`+"\n")
				return err
			default:
				return adacli.UnknownModeError(mode)
			}
		},
	}
}

func TestA01_FullVsCoreCLIOracle(t *testing.T) {
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(repoRoot)

	full := adacli.Hooks{Conversation: stubConversationHook(), Adapters: stubAdaptersHook()}
	core := adacli.Hooks{}
	voice := adacli.Hooks{Conversation: stubConversationHook()}
	bridge := adacli.Hooks{Adapters: stubAdaptersHook()}

	// 1. Help output: core has zero -conv-* flags; full matches all canonical defaults and flavor lines differ.
	var fullHelpOut, fullHelpErr, coreHelpOut, coreHelpErr bytes.Buffer
	if code := runCLI(t.Context(), adacli.Options{Name: "ada", Args: []string{"-h"}, Stdout: &fullHelpOut, Stderr: &fullHelpErr, Signals: []os.Signal{}}, full); code != adacli.ExitOK || fullHelpOut.Len() != 0 {
		t.Fatalf("full -h code=%d out=%q err=%q", code, fullHelpOut.String(), fullHelpErr.String())
	}
	if code := runCLI(t.Context(), adacli.Options{Name: "ada", Args: []string{"-h"}, Stdout: &coreHelpOut, Stderr: &coreHelpErr, Signals: []os.Signal{}}, core); code != adacli.ExitOK || coreHelpOut.Len() != 0 {
		t.Fatalf("core -h code=%d out=%q err=%q", code, coreHelpOut.String(), coreHelpErr.String())
	}
	if !strings.Contains(fullHelpErr.String(), "Build flavor: full") || !strings.Contains(fullHelpErr.String(), "-conv-mode string") {
		t.Fatalf("full -h missing flavor or -conv-mode:\n%s", fullHelpErr.String())
	}
	if !strings.Contains(coreHelpErr.String(), "Build flavor: core") {
		t.Fatalf("core -h missing flavor:\n%s", coreHelpErr.String())
	}
	if strings.Contains(coreHelpErr.String(), "  -conv-") {
		t.Fatalf("core -h unexpectedly registered -conv-* flag:\n%s", coreHelpErr.String())
	}
	// Core flags in core help must appear identically in full help.
	for _, line := range strings.Split(coreHelpErr.String(), "\n") {
		if strings.HasPrefix(line, "Build flavor:") || line == "" {
			continue
		}
		if !strings.Contains(fullHelpErr.String(), line) {
			t.Fatalf("full -h missing core help line %q", line)
		}
	}

	// 2. Core modes produce identical exit code and output across core and full profiles.
	for _, tc := range []struct {
		name string
		args func(dir string) []string
		want string
	}{
		{"default_demo", func(d string) []string { return []string{"-state-dir=" + d} }, `"build":18`},
		{"demo", func(d string) []string { return []string{"-mode=demo", "-state-dir=" + d} }, `"build":18`},
		{"wake", func(d string) []string { return []string{"-mode=wake", "-state-dir=" + d} }, `"mode":"wake"`},
		{"watch", func(string) []string { return []string{"-mode=watch"} }, `"room":"test"`},
		{"conformance", func(d string) []string { return []string{"-mode=conformance", "-state-dir=" + d} }, `"recoveryMatrix":"20/20"`},
		{"tatrix_preview", func(string) []string {
			return []string{"-mode=tatrix", "-graph", filepath.Join(repoRoot, "tatrix", "examples", "ada07.json")}
		}, `"campaign":"ada07-offline"`},
		{"tatrix_positional_plan", func(d string) []string {
			return []string{"-mode=tatrix", "plan", "-graph", filepath.Join(repoRoot, "tatrix", "examples", "ada07.json"), "-state-dir=" + d}
		}, `"campaign":"ada07-offline"`},
		{"self_shorthand_dark", func(d string) []string { return []string{"self", "-state-dir=" + d} }, "unavailable:"},
		{"self_shorthand_empty", func(d string) []string { return []string{"self", "--enable-self", "-state-dir=" + d} }, "unavailable:"},
		{"unknown_mode", func(string) []string { return []string{"-mode=unknown"} }, `ada: unknown -mode "unknown"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var fOut, fErr, cOut, cErr bytes.Buffer
			fCode := runCLI(t.Context(), adacli.Options{Args: tc.args(t.TempDir()), Stdout: &fOut, Stderr: &fErr, Signals: []os.Signal{}}, full)
			cCode := runCLI(t.Context(), adacli.Options{Args: tc.args(t.TempDir()), Stdout: &cOut, Stderr: &cErr, Signals: []os.Signal{}}, core)
			if fCode != cCode || fOut.String() != cOut.String() || fErr.String() != cErr.String() {
				if tc.name == "tatrix_positional_plan" && fCode == cCode && fErr.Len() == 0 && cErr.Len() == 0 {
					var fDoc, cDoc map[string]any
					if err := json.Unmarshal(fOut.Bytes(), &fDoc); err != nil {
						t.Fatalf("full plan invalid JSON: %v", err)
					}
					if err := json.Unmarshal(cOut.Bytes(), &cDoc); err != nil {
						t.Fatalf("core plan invalid JSON: %v", err)
					}
					if !strings.Contains(fOut.String(), tc.want) || !strings.Contains(cOut.String(), tc.want) {
						t.Fatalf("plan output missing %q", tc.want)
					}
					return
				}
				t.Fatalf("full vs core mismatch:\nfull: code=%d out=%q err=%q\ncore: code=%d out=%q err=%q",
					fCode, fOut.String(), fErr.String(), cCode, cOut.String(), cErr.String())
			}
			combined := cOut.String() + cErr.String()
			if !strings.Contains(combined, tc.want) {
				t.Fatalf("output %q missing %q", combined, tc.want)
			}
		})
	}

	// 3. Optional capability matrix: voice-only, bridge-only, core-only, and full.
	const secret = "a01-oracle-secret-canary"
	missingDir := filepath.Join(t.TempDir(), "should-not-exist")

	for _, prof := range []struct {
		name    string
		hooks   adacli.Hooks
		hasConv bool
		hasAdap bool
	}{
		{"core", core, false, false},
		{"voice", voice, true, false},
		{"bridge", bridge, false, true},
		{"full", full, true, true},
	} {
		t.Run("matrix_"+prof.name, func(t *testing.T) {
			var out, errOut bytes.Buffer
			code := runCLI(t.Context(), adacli.Options{
				Args:    []string{"-mode=conversation", "-conv-mode=dry-run", "-conv-bearer-token=" + secret, "-state-dir=" + missingDir},
				Stdout:  &out,
				Stderr:  &errOut,
				Signals: []os.Signal{},
			}, prof.hooks)
			if strings.Contains(out.String(), secret) || strings.Contains(errOut.String(), secret) {
				t.Fatalf("secret leaked in %s conversation run", prof.name)
			}
			if prof.hasConv {
				if code != adacli.ExitOK || !strings.Contains(out.String(), `"dry_run_ok"`) {
					t.Fatalf("%s conversation failed: code=%d out=%q err=%q", prof.name, code, out.String(), errOut.String())
				}
			} else {
				if code != adacli.ExitError || out.Len() != 0 || !strings.Contains(errOut.String(), "ada: unavailable:") || strings.Contains(errOut.String(), "flag provided but not defined") {
					t.Fatalf("%s unavailable conversation unexpected: code=%d out=%q err=%q", prof.name, code, out.String(), errOut.String())
				}
			}

			for _, dm := range []string{adacli.ModeEventum, adacli.ModeNectere, adacli.ModeAdapters} {
				if prof.name == "full" && dm != adacli.ModeAdapters {
					// eventum and nectere are exercised via bridge above; adapters covers the paired drill in full.
					continue
				}
				out.Reset()
				errOut.Reset()
				dir := missingDir
				if prof.hasAdap {
					dir = t.TempDir()
				}
				code := runCLI(t.Context(), adacli.Options{
					Args:    []string{"-mode=" + dm, "-state-dir=" + dir},
					Stdout:  &out,
					Stderr:  &errOut,
					Signals: []os.Signal{},
				}, prof.hooks)
				if prof.hasAdap {
					if code != adacli.ExitOK || !strings.Contains(out.String(), `"status":"ok"`) {
						t.Fatalf("%s %s failed: code=%d out=%q err=%q", prof.name, dm, code, out.String(), errOut.String())
					}
				} else {
					if code != adacli.ExitError || out.Len() != 0 || !strings.Contains(errOut.String(), "ada: unavailable:") {
						t.Fatalf("%s unavailable %s unexpected: code=%d out=%q err=%q", prof.name, dm, code, out.String(), errOut.String())
					}
				}
			}
			if _, err := os.Stat(missingDir); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("%s created state dir for unavailable/dry-run command: err=%v", prof.name, err)
			}
		})
	}
}

func TestA01_HelpNeverPrintsSecretEnvDefaultsAndPreservesEnvFallback(t *testing.T) {
	bin := b02BuildAdaBinary(t)
	canaries := []string{
		"canary-a01-bearer",
		"canary-a01-asr-tok",
		"canary-a01-llm-tok",
		"canary-a01-asr-pass",
		"canary-a01-llm-pass",
		"canary-a01-nectere",
	}
	env := []string{
		"PATH=" + os.Getenv("PATH"),
		"GOWORK=off",
		"GOPROXY=off",
		"ADA_BEARER_TOKEN=canary-a01-bearer",
		"ADA_ASR_AUTH_TOKEN=canary-a01-asr-tok",
		"ADA_LLM_AUTH_TOKEN=canary-a01-llm-tok",
		"ADA_ASR_ENDPOINT=http://user:canary-a01-asr-pass@127.0.0.1:18080",
		"ADA_LLM_ENDPOINT=http://user:canary-a01-llm-pass@127.0.0.1:18081",
		"ADA_NECTERE_TOKEN=canary-a01-nectere",
		"NECTERE_TOKEN=canary-a01-nectere",
	}
	for _, tc := range []struct {
		argv     []string
		wantCode int
	}{
		{[]string{"-h"}, adacli.ExitOK},
		{[]string{"-bogus-flag"}, adacli.ExitUsage},
	} {
		cmd := exec.CommandContext(t.Context(), bin, tc.argv...)
		cmd.Env = env
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		err := cmd.Run()
		code := 0
		if err != nil {
			var ee *exec.ExitError
			if !errors.As(err, &ee) {
				t.Fatalf("%v failed unexpectedly: %v", tc.argv, err)
			}
			code = ee.ExitCode()
		}
		if code != tc.wantCode {
			t.Fatalf("%v exit=%d want %d (stderr=%q)", tc.argv, code, tc.wantCode, stderr.String())
		}
		if stdout.Len() != 0 {
			t.Fatalf("%v wrote stdout: %q", tc.argv, stdout.String())
		}
		for _, c := range canaries {
			if strings.Contains(stderr.String(), c) {
				t.Fatalf("%v leaked env secret %q:\n%s", tc.argv, c, stderr.String())
			}
		}
	}

	// Real conversation serve-mode ADA_BEARER_TOKEN fallback + flag override now
	// lives in conversation/cli/av_cli_test.go (no root import of AV).
}
