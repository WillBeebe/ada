package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/ada/internal/adacli"
)

func matchesPrefix(imp, prefix string) bool {
	return imp == prefix || strings.HasPrefix(imp, prefix+"/")
}

func TestA09_BundleBoundaryNoInitNoDirectEngineOrAOImports(t *testing.T) {
	bundleRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	forbiddenAll := []string{
		"github.com/WillBeebe/nectere",
		"github.com/WillBeebe/ada-conversation",
		"github.com/WillBeebe/ada/adapters/self",
		"github.com/WillBeebe/ada/self",
		"github.com/WillBeebe/catena-labs",
		"plugin",
	}
	forbiddenProdOnly := []string{
		"os/exec",
	}

	fset := token.NewFileSet()
	var (
		prodFiles int
		testFiles int
		sawADACLI bool
		sawConv   bool
		sawAdap   bool
	)
	if err := filepath.WalkDir(bundleRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == "testdata" || d.Name() == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".go") {
			return nil
		}
		rel, err := filepath.Rel(bundleRoot, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		isTest := strings.HasSuffix(rel, "_test.go")
		if isTest {
			testFiles++
		} else {
			prodFiles++
		}
		f, perr := parser.ParseFile(fset, path, nil, parser.ParseComments)
		if perr != nil {
			t.Fatalf("parse %s: %v", rel, perr)
		}
		for _, decl := range f.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && fn.Name.Name == "init" {
				t.Errorf("%s declares forbidden init() function", rel)
			}
		}
		for _, spec := range f.Imports {
			imp, uerr := strconv.Unquote(spec.Path.Value)
			if uerr != nil {
				t.Fatalf("unquote import in %s: %v", rel, uerr)
			}
			if !isTest {
				switch imp {
				case "github.com/WillBeebe/ada/internal/adacli":
					sawADACLI = true
				case "github.com/WillBeebe/ada/conversation/cli":
					sawConv = true
				case "github.com/WillBeebe/ada/adapters/nectere/cli":
					sawAdap = true
				}
				for _, bad := range forbiddenProdOnly {
					if matchesPrefix(imp, bad) {
						t.Errorf("%s imports forbidden package %q", rel, imp)
					}
				}
			}
			for _, bad := range forbiddenAll {
				if matchesPrefix(imp, bad) {
					t.Errorf("%s imports forbidden package %q", rel, imp)
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("walk bundle: %v", err)
	}
	if prodFiles != 1 || testFiles < 1 {
		t.Fatalf("unexpected bundle file counts: prod=%d test=%d", prodFiles, testFiles)
	}
	if !sawADACLI || !sawConv || !sawAdap {
		t.Fatalf("positive control failed: adacli=%v conv=%v adap=%v", sawADACLI, sawConv, sawAdap)
	}
}

func TestA09_BundleHooksFlavorAndAllTenModes(t *testing.T) {
	h1 := bundleHooks()
	h2 := bundleHooks()
	if h1.Conversation == nil || h1.Adapters == nil {
		t.Fatalf("bundleHooks returned nil hook: %+v", h1)
	}
	if h1.Conversation == h2.Conversation || h1.Adapters == h2.Adapters {
		t.Fatalf("bundleHooks must return fresh per-invocation hook instances")
	}
	if got := h1.Flavor(); got != "full" {
		t.Fatalf("Flavor() = %q, want full", got)
	}
	wantModes := []string{
		adacli.ModeDemo, adacli.ModeWake, adacli.ModeWatch, adacli.ModeConformance,
		adacli.ModeEventum, adacli.ModeNectere, adacli.ModeAdapters,
		adacli.ModeTatrix, adacli.ModeConversation, adacli.ModeSelf,
	}
	if got := h1.AvailableModes(); !slices.Equal(got, wantModes) {
		t.Fatalf("AvailableModes() = %v, want %v", got, wantModes)
	}
	if got := h1.MissingModes(); len(got) != 0 {
		t.Fatalf("MissingModes() = %v, want empty", got)
	}
}

func buildAFBinary(t *testing.T) string {
	t.Helper()
	// Preserve caller's GOWORK so the test runs both under Gate W staging
	// workspaces and standalone GOWORK=off once P02 publishes pinned tags.
	env := append(os.Environ(), "GOPROXY=off")
	bin := filepath.Join(t.TempDir(), "ada")
	cmd := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", bin, ".")
	cmd.Env = env
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build bundle/cmd/ada failed: %v\n%s", err, out)
	}
	return bin
}

func runAF(t *testing.T, dir, bin string, extraEnv []string, args ...string) (string, string, int) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), bin, args...)
	cmd.Dir = dir
	cmd.Env = append([]string{"PATH=" + os.Getenv("PATH"), "GOWORK=off", "GOPROXY=off"}, extraEnv...)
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

func TestA09_AFBinaryFullCompatibilityOracle(t *testing.T) {
	bin := buildAFBinary(t)
	adaRoot, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}

	t.Run("buildinfo_main_and_no_ao", func(t *testing.T) {
		cmd := exec.CommandContext(t.Context(), "go", "version", "-m", bin)
		cmd.Env = append(os.Environ(), "GOPROXY=off")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go version -m: %v\n%s", err, out)
		}
		info := string(out)
		for _, want := range []string{
			"\tpath\tgithub.com/WillBeebe/ada/bundle/cmd/ada",
			"\tmod\tgithub.com/WillBeebe/ada/bundle",
			"\tdep\tgithub.com/WillBeebe/ada/conversation",
			"\tdep\tgithub.com/WillBeebe/ada/adapters/nectere",
		} {
			if !strings.Contains(info, want) {
				t.Fatalf("buildinfo missing %q:\n%s", want, info)
			}
		}
		if strings.Contains(info, "github.com/WillBeebe/ada/adapters/self/operational/nectere") {
			t.Fatalf("buildinfo unexpectedly includes AO:\n%s", info)
		}
	})

	t.Run("help_all_flags_and_secret_redaction", func(t *testing.T) {
		emptyDir := t.TempDir()
		canaries := []string{
			"canary-af-bearer", "canary-af-asr-tok", "canary-af-llm-tok",
			"canary-af-asr-pass", "canary-af-llm-pass", "canary-af-nectere",
		}
		env := []string{
			"ADA_BEARER_TOKEN=canary-af-bearer",
			"ADA_ASR_AUTH_TOKEN=canary-af-asr-tok",
			"ADA_LLM_AUTH_TOKEN=canary-af-llm-tok",
			"ADA_ASR_ENDPOINT=http://user:canary-af-asr-pass@127.0.0.1:18080",
			"ADA_LLM_ENDPOINT=http://user:canary-af-llm-pass@127.0.0.1:18081",
			"ADA_NECTERE_TOKEN=canary-af-nectere",
			"NECTERE_TOKEN=canary-af-nectere",
		}
		so, se, code := runAF(t, emptyDir, bin, env, "-h")
		if code != adacli.ExitOK || so != "" {
			t.Fatalf("-h exit=%d stdout=%q stderr=%q", code, so, se)
		}
		for _, want := range []string{
			"Build flavor: full",
			"demo|wake|watch|conformance|eventum|nectere|adapters|tatrix|conversation|self",
			`-mode string`, `(default "demo")`,
			`-timeout duration`, `(default 10m0s)`,
			`-receipt`, `(default true)`,
			`-enable-self`, `-enable-self-dev`, `-enable-self-reflection`,
			`-adapter string`, `(default ada07_offline)`,
			`-max-live value`, `-max-active-shards value`,
			`-soak-sec value`, `(default 86400)`,
			`-page-limit int`, `(default 100)`,
			`-poll-interval duration`, `(default 2s)`,
			`-conv-mode string`, `-conv-listen string`, `-conv-bearer-token string`,
			`-conv-user string`, `-conv-arm string`, `-conv-speculation`,
			`-conv-features string`, `-conv-model string`, `-conv-live`,
			`-conv-asr-endpoint string`, `-conv-asr-auth-token string`,
			`-conv-asr-cli string`, `-conv-asr-cli-model string`,
			`-conv-llm-endpoint string`, `-conv-llm-auth-token string`,
			`-conv-rollback`, `-conv-utterance string`,
			`-conv-verify-control-bundle`, `-conv-control-bundle string`,
		} {
			if !strings.Contains(se, want) {
				t.Fatalf("-h missing %q\n%s", want, se)
			}
		}
		for _, c := range canaries {
			if strings.Contains(se, c) {
				t.Fatalf("-h leaked secret %q", c)
			}
		}
		if _, bse, bcode := runAF(t, emptyDir, bin, env, "-bogus-flag"); bcode != adacli.ExitUsage || !strings.Contains(bse, "flag provided but not defined: -bogus-flag") {
			t.Fatalf("-bogus-flag exit=%d stderr=%q", bcode, bse)
		} else {
			for _, c := range canaries {
				if strings.Contains(bse, c) {
					t.Fatalf("-bogus-flag leaked secret %q", c)
				}
			}
		}
		if uso, use, ucode := runAF(t, emptyDir, bin, nil, "-mode=unknown"); ucode != adacli.ExitError || uso != "" || !strings.Contains(use, `ada: unknown -mode "unknown"`) {
			t.Fatalf("-mode=unknown exit=%d stdout=%q stderr=%q", ucode, uso, use)
		}
		if ents, err := os.ReadDir(emptyDir); err != nil || len(ents) != 0 {
			t.Fatalf("help/error wrote files: %v %v", ents, err)
		}
	})

	t.Run("core_modes_and_self_and_tatrix", func(t *testing.T) {
		demoOut, demoErr, demoCode := runAF(t, adaRoot, bin, nil, "-mode=demo", "-state-dir="+t.TempDir())
		if demoCode != 0 || demoErr != "" {
			t.Fatalf("demo exit=%d err=%q", demoCode, demoErr)
		}
		demoLines := strings.Split(strings.TrimSpace(demoOut), "\n")
		if len(demoLines) != 3 || !strings.Contains(demoLines[0], `"build":18`) {
			t.Fatalf("demo unexpected: %q", demoOut)
		}
		noRecOut, noRecErr, noRecCode := runAF(t, adaRoot, bin, nil, "-mode=demo", "-receipt=false", "-state-dir="+t.TempDir())
		if noRecCode != 0 || noRecErr != "" || !strings.Contains(noRecOut, `"build":18`) {
			t.Fatalf("demo -receipt=false exit=%d err=%q out=%q", noRecCode, noRecErr, noRecOut)
		}
		watchOut, watchErr, watchCode := runAF(t, adaRoot, bin, nil, "-mode=watch")
		if watchCode != 0 || watchErr != "" {
			t.Fatalf("watch exit=%d err=%q", watchCode, watchErr)
		}
		if !slices.Equal(demoLines[1:], strings.Split(strings.TrimSpace(watchOut), "\n")) {
			t.Fatalf("watch diverged from demo lines 2-3")
		}
		wakeOut, wakeErr, wakeCode := runAF(t, adaRoot, bin, nil, "-mode=wake", "-state-dir="+t.TempDir())
		if wakeCode != 0 || wakeErr != "" {
			t.Fatalf("wake exit=%d err=%q", wakeCode, wakeErr)
		}
		var wakeDoc map[string]any
		if err := json.Unmarshal([]byte(wakeOut), &wakeDoc); err != nil || wakeDoc["mode"] != "wake" {
			t.Fatalf("wake JSON invalid: %v %q", err, wakeOut)
		}
		confOut, confErr, confCode := runAF(t, adaRoot, bin, nil, "-mode=conformance", "-state-dir="+t.TempDir())
		if confCode != 0 || confErr != "" {
			t.Fatalf("conformance exit=%d err=%q", confCode, confErr)
		}
		var confDoc map[string]any
		if err := json.Unmarshal([]byte(confOut), &confDoc); err != nil || confDoc["status"] != "ok" || confDoc["compatibility"] != "3/3" || confDoc["recoveryMatrix"] != "20/20" {
			t.Fatalf("conformance JSON invalid: %v %q", err, confOut)
		}
		selfDir := t.TempDir()
		for _, argv := range [][]string{
			{"-mode=self", "-state-dir=" + selfDir},
			{"self", "-state-dir=" + selfDir},
			{"self", "--enable-self", "-state-dir=" + selfDir},
		} {
			so, se, code := runAF(t, selfDir, bin, nil, argv...)
			if code != 1 || so != "" || !strings.Contains(se, "unavailable:") {
				t.Fatalf("self %v exit=%d out=%q err=%q", argv, code, so, se)
			}
		}
		if ents, err := os.ReadDir(selfDir); err != nil || len(ents) != 0 {
			t.Fatalf("self mutated empty dir: %v %v", ents, err)
		}
		tatDir := t.TempDir()
		graphPath := filepath.Join(adaRoot, "tatrix", "examples", "ada07.json")
		if _, err := os.Stat(graphPath); err == nil {
			to, te, tc := runAF(t, tatDir, bin, nil, "-mode=tatrix", "-graph", graphPath)
			if tc != 0 || te != "" || !strings.Contains(to, `"campaign":"ada07-offline"`) {
				t.Fatalf("tatrix preview exit=%d err=%q out=%q", tc, te, to)
			}
			if ents, err := os.ReadDir(tatDir); err != nil || len(ents) != 0 {
				t.Fatalf("tatrix preview wrote files: %v %v", ents, err)
			}
		}
		if so, se, code := runAF(t, tatDir, bin, nil, "-mode=tatrix", "bogus-op"); code != 1 || so != "" || !strings.Contains(se, "unknown operation") {
			t.Fatalf("tatrix bogus-op exit=%d out=%q err=%q", code, so, se)
		}
	})

	t.Run("conversation_modes_and_serve_cancel", func(t *testing.T) {
		wd := t.TempDir()
		for _, tc := range []struct {
			args []string
			code int
			want string
		}{
			{[]string{"-mode=conversation"}, 0, `"legacy_modes_preserved":true`},
			{[]string{"-mode=conversation", "-conv-mode=dry-run"}, 0, `"dry_run_ok"`},
			{[]string{"-mode=conversation", "-conv-rollback"}, 0, `"rolled_back_to_s0"`},
			{[]string{"-mode=conversation", "-conv-live"}, 1, "live ASR required"},
			{[]string{"-mode=conversation", "-conv-features=A3"}, 1, "560 ms"},
			{[]string{"-mode=conversation", "-conv-features=E4"}, 1, "retired"},
			{[]string{"-mode=conversation", "-conv-mode=invalid"}, 1, "invalid host mode"},
		} {
			so, se, code := runAF(t, wd, bin, nil, tc.args...)
			if code != tc.code || !strings.Contains(so+se, tc.want) {
				t.Fatalf("conv %v exit=%d want=%d out=%q err=%q", tc.args, code, tc.code, so, se)
			}
		}
		if ents, err := os.ReadDir(wd); err != nil || len(ents) != 0 {
			t.Fatalf("conv local/dry-run/error wrote files: %v %v", ents, err)
		}

		// serve mode with ADA_BEARER_TOKEN env fallback + 401/200 + SIGINT shutdown.
		const tok = "af-serve-env-canary-tok"
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, bin, "-mode=conversation", "-conv-mode=serve", "-conv-listen=127.0.0.1:0")
		cmd.Dir = wd
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "GOWORK=off", "GOPROXY=off", "ADA_BEARER_TOKEN=" + tok}
		stdoutPipe, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		waited := false
		t.Cleanup(func() {
			cancel()
			if !waited {
				_ = cmd.Wait()
			}
		})
		lineCh := make(chan string, 1)
		go func() {
			sc := bufio.NewScanner(stdoutPipe)
			if sc.Scan() {
				lineCh <- sc.Text()
			}
		}()
		var line string
		select {
		case line = <-lineCh:
		case <-ctx.Done():
			cancel()
			waited = true
			_ = cmd.Wait()
			t.Fatalf("timed out waiting for AF serve startup (stderr=%q)", stderr.String())
		}
		if strings.Contains(line, tok) {
			t.Fatalf("AF serve leaked bearer token on stdout")
		}
		var start struct {
			Status string `json:"status"`
			Listen string `json:"listen"`
			Arm    string `json:"arm"`
		}
		if err := json.Unmarshal([]byte(line), &start); err != nil || start.Status != "listening" || start.Arm != "S0" {
			t.Fatalf("unexpected AF serve startup: %q (%+v) err=%v", line, start, err)
		}
		hc := &http.Client{Timeout: 5 * time.Second}
		r401, err := hc.Get("http://" + start.Listen + "/health")
		if err != nil {
			t.Fatal(err)
		}
		r401.Body.Close()
		if r401.StatusCode != http.StatusUnauthorized {
			t.Fatalf("unauth /health = %d, want 401", r401.StatusCode)
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+start.Listen+"/health", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		r200, err := hc.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		r200.Body.Close()
		if r200.StatusCode != http.StatusOK {
			t.Fatalf("auth /health = %d, want 200", r200.StatusCode)
		}
		_ = cmd.Process.Signal(syscall.SIGINT)
		waited = true
		_ = cmd.Wait()
		if strings.Contains(stderr.String(), tok) {
			t.Fatalf("AF serve stderr leaked token after SIGINT")
		}
	})

	t.Run("live_adapter_drill_modes_and_a02_oracle", func(t *testing.T) {
		for _, mode := range []string{"eventum", "nectere"} {
			so, se, code := runAF(t, t.TempDir(), bin, nil, "-mode="+mode, "-state-dir="+t.TempDir())
			if code != 0 || se != "" || !strings.Contains(so, `"status":"ok"`) || !strings.Contains(so, `"mode":"`+mode+`"`) {
				t.Fatalf("-mode=%s exit=%d err=%q out_len=%d", mode, code, se, len(so))
			}
		}
		so, se, code := runAF(t, t.TempDir(), bin, nil, "-mode=adapters", "-state-dir="+t.TempDir())
		if code != 0 || se != "" {
			t.Fatalf("-mode=adapters exit=%d err=%q", code, se)
		}
		var doc struct {
			Mode            string   `json:"mode"`
			Status          string   `json:"status"`
			MissingCounters []string `json:"missingCounters"`
			VetoMatrix      []struct {
				ID string `json:"id"`
			} `json:"vetoMatrix"`
			Eventum struct {
				VetoMatrix []struct {
					ID string `json:"id"`
				} `json:"vetoMatrix"`
				Trace []struct {
					Step string `json:"step"`
				} `json:"correctionToReceiptTrace"`
			} `json:"eventum"`
			Nectere struct {
				VetoMatrix []struct {
					ID string `json:"id"`
				} `json:"vetoMatrix"`
				Trace []struct {
					Step string `json:"step"`
				} `json:"correctionToReceiptTrace"`
			} `json:"nectere"`
			Counters struct {
				AllowCount          int `json:"allowCount"`
				RefuseCount         int `json:"refuseCount"`
				HoldCount           int `json:"holdCount"`
				AbstainCount        int `json:"abstainCount"`
				DispatchedCount     int `json:"dispatchedCount"`
				DuplicateDispatches int `json:"duplicateDispatches"`
				LateReceiptsSettled int `json:"lateReceiptsSettled"`
				ReconcilerPasses    int `json:"reconcilerPasses"`
				ReviewPortRepairs   int `json:"reviewPortRepairs"`
				ReviewPortSnapshots int `json:"reviewPortSnapshots"`
			} `json:"counters"`
			AdapterProof struct {
				FakeTables                  int  `json:"fakeTables"`
				NewRawSQLInA02              int  `json:"newRawSQLInA02"`
				IndependentTwoOperatorPilot bool `json:"independentTwoOperatorPilot"`
			} `json:"adapterProof"`
			TestedPins struct {
				MainPath string `json:"mainPath"`
			} `json:"testedPins"`
		}
		if err := json.Unmarshal([]byte(so), &doc); err != nil {
			t.Fatalf("decode adapters JSON: %v", err)
		}
		if doc.Mode != "adapters" || doc.Status != "ok" || len(doc.VetoMatrix) != 24 || len(doc.MissingCounters) != 7 {
			t.Fatalf("unexpected adapters header: mode=%q status=%q rows=%d missing=%d", doc.Mode, doc.Status, len(doc.VetoMatrix), len(doc.MissingCounters))
		}
		wantRows := []string{
			"row1_allow_x_allow", "row2_refuse_x_allow", "row3_allow_x_refuse", "row4_refuse_x_refuse",
			"row5a_ada_missing_x_allow_admission", "row5b_ada_missing_x_refuse_committed",
			"row5c_ada_stale_boundary_x_allow_admission", "row5d_ada_stale_boundary_x_refuse_committed",
			"row5e_runtime_missing_x_allow_committed", "row5f_runtime_missing_x_refuse_admission",
			"row5g_runtime_stale_boundary_x_allow_in_flight", "row5h_runtime_stale_boundary_x_refuse_admission",
		}
		for _, pair := range []struct {
			name string
			rows []struct {
				ID string `json:"id"`
			}
			tr []struct {
				Step string `json:"step"`
			}
			last string
		}{
			{"eventum", doc.Eventum.VetoMatrix, doc.Eventum.Trace, "reconciler_verified"},
			{"nectere", doc.Nectere.VetoMatrix, doc.Nectere.Trace, "outbox_verified"},
		} {
			var got []string
			for _, r := range pair.rows {
				got = append(got, r.ID)
			}
			if !slices.Equal(got, wantRows) {
				t.Fatalf("%s rows mismatch: %v", pair.name, got)
			}
			if len(pair.tr) != 6 || pair.tr[5].Step != pair.last {
				t.Fatalf("%s trace mismatch: %+v", pair.name, pair.tr)
			}
		}
		c := doc.Counters
		if c.AllowCount != 2 || c.RefuseCount != 6 || c.HoldCount != 8 || c.AbstainCount != 8 ||
			c.DispatchedCount != 2 || c.DuplicateDispatches != 0 || c.LateReceiptsSettled != 2 ||
			c.ReconcilerPasses != 1 || c.ReviewPortRepairs != 4 || c.ReviewPortSnapshots != 37 {
			t.Fatalf("unexpected A02 counters: %+v", c)
		}
		if doc.AdapterProof.FakeTables != 0 || doc.AdapterProof.NewRawSQLInA02 != 0 || doc.AdapterProof.IndependentTwoOperatorPilot {
			t.Fatalf("unexpected adapterProof: %+v", doc.AdapterProof)
		}
		if doc.TestedPins.MainPath != "github.com/WillBeebe/ada/bundle" {
			t.Fatalf("testedPins.mainPath = %q, want github.com/WillBeebe/ada/bundle", doc.TestedPins.MainPath)
		}
	})
}
