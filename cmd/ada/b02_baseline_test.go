package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func b02BuildAdaBinary(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "ada-b02")
	cmd := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", bin, ".")
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build cmd/ada failed: %v\n%s", err, out)
	}
	return bin
}

func b02RunAda(t *testing.T, dir, bin string, args ...string) (string, string, int) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), bin, args...)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "GOWORK=off", "GOPROXY=off"}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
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
	return stdout.String(), stderr.String(), code
}

func TestB02_CLIFlagDefaultsAndHelp(t *testing.T) {
	bin := b02BuildAdaBinary(t)
	emptyDir := t.TempDir()

	stdout, stderr, code := b02RunAda(t, emptyDir, bin, "-h")
	if code != 0 || stdout != "" {
		t.Fatalf("-h got exit=%d stdout=%q stderr=%q, want exit=0 stdout empty", code, stdout, stderr)
	}
	for _, want := range []string{
		"Build flavor: core",
		"demo|wake|watch|conformance|eventum|nectere|adapters|tatrix|conversation|self",
		`-mode string`,
		`(default "demo")`,
		`-timeout duration`,
		`(default 10m0s)`,
		`-receipt`,
		`(default true)`,
		`-enable-self`,
		`-enable-self-dev`,
		`-enable-self-reflection`,
		`-adapter string`,
		`(default ada07_offline)`,
		`-max-live value`,
		`-max-active-shards value`,
		`-soak-sec value`,
		`(default 86400)`,
		`-page-limit int`,
		`(default 100)`,
		`-poll-interval duration`,
		`(default 2s)`,
	} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("-h stderr missing %q\n%s", want, stderr)
		}
	}
	if strings.Contains(stderr, "  -conv-") {
		t.Fatalf("core -h unexpectedly registered -conv-* flag:\n%s", stderr)
	}

	if _, stderr, code := b02RunAda(t, emptyDir, bin, "-bogus-flag"); code != 2 || !strings.Contains(stderr, "flag provided but not defined: -bogus-flag") {
		t.Fatalf("-bogus-flag got exit=%d stderr=%q, want exit=2", code, stderr)
	}
	if so, se, code := b02RunAda(t, emptyDir, bin, "-mode=unknown"); code != 1 || so != "" || !strings.Contains(se, `ada: unknown -mode "unknown"`) {
		t.Fatalf("-mode=unknown got exit=%d stdout=%q stderr=%q, want exit=1 stdout empty", code, so, se)
	}
	if ents, err := os.ReadDir(emptyDir); err != nil || len(ents) != 0 {
		t.Fatalf("help/error commands mutated emptyDir: entries=%v err=%v", ents, err)
	}
}

func TestB02_CLIModesSchemasAndExitCategories(t *testing.T) {
	bin := b02BuildAdaBinary(t)
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}

	// demo & watch (NDJSON: demo = 1 FirstWake + 2 room readings; watch = identical 2 room readings).
	demoOut, demoErr, demoCode := b02RunAda(t, repoRoot, bin, "-mode=demo", "-state-dir="+t.TempDir())
	if demoCode != 0 || demoErr != "" {
		t.Fatalf("demo exit=%d stderr=%q", demoCode, demoErr)
	}
	demoLines := strings.Split(strings.TrimSpace(demoOut), "\n")
	if len(demoLines) != 3 {
		t.Fatalf("demo got %d NDJSON lines, want 3:\n%s", len(demoLines), demoOut)
	}
	watchOut, watchErr, watchCode := b02RunAda(t, repoRoot, bin, "-mode=watch")
	if watchCode != 0 || watchErr != "" {
		t.Fatalf("watch exit=%d stderr=%q", watchCode, watchErr)
	}
	watchLines := strings.Split(strings.TrimSpace(watchOut), "\n")
	if len(watchLines) != 2 || !slices.Equal(demoLines[1:], watchLines) {
		t.Fatalf("watch diverged from demo lines 2-3:\ndemo=%v\nwatch=%v", demoLines[1:], watchLines)
	}

	// wake JSON schema.
	wakeOut, wakeErr, wakeCode := b02RunAda(t, repoRoot, bin, "-mode=wake", "-state-dir="+t.TempDir())
	if wakeCode != 0 || wakeErr != "" {
		t.Fatalf("wake exit=%d stderr=%q", wakeCode, wakeErr)
	}
	var wakeDoc map[string]any
	if err := json.Unmarshal([]byte(wakeOut), &wakeDoc); err != nil {
		t.Fatalf("decode wake JSON: %v", err)
	}
	for _, k := range []string{"mode", "generation", "pin", "digest", "reading"} {
		if _, ok := wakeDoc[k]; !ok {
			t.Fatalf("wake missing key %q", k)
		}
	}
	if wakeDoc["mode"] != "wake" {
		t.Fatalf("wake mode=%v, want wake", wakeDoc["mode"])
	}

	// conformance JSON schema.
	confOut, confErr, confCode := b02RunAda(t, repoRoot, bin, "-mode=conformance", "-state-dir="+t.TempDir())
	if confCode != 0 || confErr != "" {
		t.Fatalf("conformance exit=%d stderr=%q", confCode, confErr)
	}
	var confDoc map[string]any
	if err := json.Unmarshal([]byte(confOut), &confDoc); err != nil {
		t.Fatalf("decode conformance JSON: %v", err)
	}
	if confDoc["mode"] != "conformance" || confDoc["status"] != "ok" || confDoc["compatibility"] != "3/3" || confDoc["recoveryMatrix"] != "20/20" {
		t.Fatalf("unexpected conformance JSON: %v", confDoc)
	}

	// self dark-by-default & fail-closed without mutating empty state-dir.
	selfEmpty := t.TempDir()
	for _, argv := range [][]string{
		{"-mode=self", "-state-dir=" + selfEmpty},
		{"self", "-state-dir=" + selfEmpty},
		{"self", "--enable-self", "-state-dir=" + selfEmpty},
	} {
		so, se, code := b02RunAda(t, selfEmpty, bin, argv...)
		if code != 1 || so != "" || !strings.Contains(se, "unavailable:") {
			t.Fatalf("self %v got exit=%d stdout=%q stderr=%q", argv, code, so, se)
		}
	}
	if ents, err := os.ReadDir(selfEmpty); err != nil || len(ents) != 0 {
		t.Fatalf("self mutated empty dir: %v %v", ents, err)
	}

	// tatrix preview (0 writes) and unknown op.
	tatEmpty := t.TempDir()
	graphPath := filepath.Join(repoRoot, "tatrix", "examples", "ada07.json")
	tatOut, tatErr, tatCode := b02RunAda(t, tatEmpty, bin, "-mode=tatrix", "-graph", graphPath)
	if tatCode != 0 || tatErr != "" || !strings.Contains(tatOut, `"campaign":"ada07-offline"`) {
		t.Fatalf("tatrix preview exit=%d stderr=%q stdout=%q", tatCode, tatErr, tatOut)
	}
	if ents, err := os.ReadDir(tatEmpty); err != nil || len(ents) != 0 {
		t.Fatalf("tatrix preview wrote files: %v %v", ents, err)
	}
	if so, se, code := b02RunAda(t, tatEmpty, bin, "-mode=tatrix", "bogus-op"); code != 1 || so != "" || !strings.Contains(se, "unknown operation") {
		t.Fatalf("tatrix bogus-op got exit=%d stdout=%q stderr=%q", code, so, se)
	}

	// Conversation mode moved to AV (github.com/WillBeebe/ada/conversation/cli
	// and conversation/cmd/ada); full conversation B02 assertions live in
	// conversation/cli/av_cli_test.go. In root cmd/ada (without AV), requesting
	// conversation or -conv-* returns a clear installation error with no stdout,
	// no secret leakage, and no state-dir writes.
	const convSecret = "b02-root-unavail-secret-canary"
	missingConvDir := filepath.Join(t.TempDir(), "must-not-exist")
	for _, argv := range [][]string{
		{"-mode=conversation", "-state-dir=" + missingConvDir},
		{"-mode=conversation", "-conv-mode=dry-run", "-conv-bearer-token=" + convSecret, "-state-dir=" + missingConvDir},
	} {
		so, se, code := b02RunAda(t, tatEmpty, bin, argv...)
		if code != 1 || so != "" || !strings.Contains(se, "ada: unavailable:") || strings.Contains(se, convSecret) || strings.Contains(se, "flag provided but not defined") {
			t.Fatalf("root conv %v got exit=%d stdout=%q stderr=%q", argv, code, so, se)
		}
	}
	if _, err := os.Stat(missingConvDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("root conv created state dir: %v", err)
	}

	// Live adapter drill modes moved to AN (github.com/WillBeebe/ada/adapters/nectere/cmd/ada).
	// Headless root cmd/ada must fail deterministically before writing state dirs.
	missingAdapDir := filepath.Join(t.TempDir(), "must-not-exist-adapters")
	for _, mode := range []string{"eventum", "nectere", "adapters"} {
		so, se, code := b02RunAda(t, tatEmpty, bin, "-mode="+mode, "-state-dir="+missingAdapDir)
		if code != 1 || so != "" || !strings.Contains(se, "ada: unavailable:") || !strings.Contains(se, "github.com/WillBeebe/ada/adapters/nectere/cmd/ada") {
			t.Fatalf("root -mode=%s got exit=%d stdout=%q stderr=%q", mode, code, so, se)
		}
	}
	if _, err := os.Stat(missingAdapDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("root adapter drill refusal created state dir: %v", err)
	}
}

// TestB02_A02RowIDsTracesAndAdaptersOracle moved verbatim to
// adapters/nectere/cli/b02_adapters_oracle_test.go in A07 (no root import of AN).
