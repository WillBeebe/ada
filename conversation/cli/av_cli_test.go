package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada/internal/adacli"
)

func buildAVBinary(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "ada-voice")
	cmd := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", bin, "../cmd/ada")
	cmd.Env = append(os.Environ(), "GOPROXY=off")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build ../cmd/ada failed: %v\n%s", err, out)
	}
	return bin
}

func runBin(t *testing.T, dir, bin string, extraEnv []string, args ...string) (string, string, int) {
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

// TestA03_AVBinaryHelpFlagsAndAvailabilityMatrix preserves the B02 conversation
// CLI assertions (relocated from cmd/ada/b02_baseline_test.go) and verifies the
// voice-only AV binary exposes core + conversation modes while rejecting
// eventum/nectere/adapters without stdout or state-dir writes.
func TestA03_AVBinaryHelpFlagsAndAvailabilityMatrix(t *testing.T) {
	bin := buildAVBinary(t)
	emptyDir := t.TempDir()
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}

	stdout, stderr, code := runBin(t, emptyDir, bin, nil, "-h")
	if code != 0 || stdout != "" {
		t.Fatalf("-h got exit=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	for _, want := range []string{
		"Build flavor: voice",
		"demo|wake|watch|conformance|eventum|nectere|adapters|tatrix|conversation|self",
		`-conv-mode string`,
		`(default "local")`,
		`-conv-listen string`,
		`(default "127.0.0.1:0")`,
		`-conv-arm string`,
		`(default "S0")`,
		`-conv-model string`,
		`(default "qwen3-1.7b")`,
		`-conv-user string`,
		`(default "ada-local")`,
	} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("AV -h missing %q\n%s", want, stderr)
		}
	}

	// Secret env defaults must never leak in -h or parse errors.
	canaries := []string{
		"canary-av-bearer",
		"canary-av-asr-tok",
		"canary-av-llm-tok",
		"canary-av-asr-pass",
		"canary-av-llm-pass",
		"canary-av-nectere",
	}
	secretEnv := []string{
		"ADA_BEARER_TOKEN=canary-av-bearer",
		"ADA_ASR_AUTH_TOKEN=canary-av-asr-tok",
		"ADA_LLM_AUTH_TOKEN=canary-av-llm-tok",
		"ADA_ASR_ENDPOINT=http://user:canary-av-asr-pass@127.0.0.1:18080",
		"ADA_LLM_ENDPOINT=http://user:canary-av-llm-pass@127.0.0.1:18081",
		"ADA_NECTERE_TOKEN=canary-av-nectere",
		"NECTERE_TOKEN=canary-av-nectere",
	}
	for _, tc := range []struct {
		arg  string
		want int
	}{
		{"-h", adacli.ExitOK},
		{"-bogus-flag", adacli.ExitUsage},
	} {
		so, se, ec := runBin(t, emptyDir, bin, secretEnv, tc.arg)
		if ec != tc.want || so != "" {
			t.Fatalf("%s exit=%d want %d stdout=%q stderr=%q", tc.arg, ec, tc.want, so, se)
		}
		for _, c := range canaries {
			if strings.Contains(se, c) {
				t.Fatalf("%s leaked env secret %q:\n%s", tc.arg, c, se)
			}
		}
	}

	// Conversation modes: local, dry-run, rollback.
	for _, tc := range []struct {
		name   string
		args   []string
		status string
	}{
		{"local", []string{"-mode=conversation"}, "ok"},
		{"dry_run", []string{"-mode=conversation", "-conv-mode=dry-run"}, "dry_run_ok"},
		{"rollback", []string{"-mode=conversation", "-conv-rollback"}, "rolled_back_to_s0"},
	} {
		out, errOut, ec := runBin(t, emptyDir, bin, nil, tc.args...)
		if ec != 0 || errOut != "" {
			t.Fatalf("conv %s exit=%d stderr=%q", tc.name, ec, errOut)
		}
		var rec conversationReceipt
		if err := json.Unmarshal([]byte(out), &rec); err != nil {
			t.Fatalf("conv %s decode: %v (%s)", tc.name, err, out)
		}
		if rec.Mode != "conversation" || rec.Status != tc.status || rec.Host.Arm != "S0" || rec.Host.Speculation || rec.Host.Features.A3EndpointMS != 560 || rec.Host.Features.E4LearningEnabled || !rec.RedactedOK || !rec.LegacyModesPreserved {
			t.Fatalf("conv %s unexpected receipt: %+v", tc.name, rec)
		}
	}

	// Conversation fail-closed modes: live, A3/E4 locked, invalid mode.
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"live_fail_closed", []string{"-mode=conversation", "-conv-live"}, "live asr required"},
		{"a3_locked", []string{"-mode=conversation", "-conv-features=A3"}, "560 ms"},
		{"e4_retired", []string{"-mode=conversation", "-conv-features=E4"}, "retired"},
		{"invalid_mode", []string{"-mode=conversation", "-conv-mode=invalid"}, "invalid host mode"},
	} {
		so, se, ec := runBin(t, emptyDir, bin, nil, tc.args...)
		if ec != 1 || so != "" || !strings.Contains(strings.ToLower(se), tc.want) {
			t.Fatalf("conv %s got exit=%d stdout=%q stderr=%q (want %q)", tc.name, ec, so, se, tc.want)
		}
	}

	// Core modes remain functional in AV binary.
	confOut, confErr, confCode := runBin(t, repoRoot, bin, nil, "-mode=conformance", "-state-dir="+t.TempDir())
	if confCode != 0 || confErr != "" || !strings.Contains(confOut, `"recoveryMatrix":"20/20"`) {
		t.Fatalf("AV conformance exit=%d stderr=%q stdout=%q", confCode, confErr, confOut)
	}
	tatOut, tatErr, tatCode := runBin(t, emptyDir, bin, nil, "-mode=tatrix", "-graph", filepath.Join(repoRoot, "tatrix", "examples", "ada07.json"))
	if tatCode != 0 || tatErr != "" || !strings.Contains(tatOut, `"campaign":"ada07-offline"`) {
		t.Fatalf("AV tatrix preview exit=%d stderr=%q stdout=%q", tatCode, tatErr, tatOut)
	}
	selfOut, selfErr, selfCode := runBin(t, emptyDir, bin, nil, "self", "-state-dir="+emptyDir)
	if selfCode != 1 || selfOut != "" || !strings.Contains(selfErr, "unavailable:") {
		t.Fatalf("AV self dark exit=%d stdout=%q stderr=%q", selfCode, selfOut, selfErr)
	}

	// Adapter drill modes are unavailable in AV and must not write state dirs.
	missingState := filepath.Join(t.TempDir(), "must-not-exist")
	for _, dm := range []string{adacli.ModeEventum, adacli.ModeNectere, adacli.ModeAdapters} {
		so, se, ec := runBin(t, emptyDir, bin, nil, "-mode="+dm, "-state-dir="+missingState)
		if ec != 1 || so != "" || !strings.Contains(se, "ada: unavailable:") || !strings.Contains(se, "adapters/nectere") {
			t.Fatalf("AV %s got exit=%d stdout=%q stderr=%q", dm, ec, so, se)
		}
	}
	if _, err := os.Stat(missingState); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("AV created state dir on unavailable drill mode: %v", err)
	}
	if ents, err := os.ReadDir(emptyDir); err != nil || len(ents) != 0 {
		t.Fatalf("AV mutated emptyDir: %v %v", ents, err)
	}
}

// TestA03_B02ConversationCancellationAndEnvFallback preserves B02's
// deterministic pre-canceled local run and serve+cancel shutdown checks, plus
// A01's Hook() env-fallback and flag-override checks.
func TestA03_B02ConversationCancellationAndEnvFallback(t *testing.T) {
	// Pre-canceled local run.
	const cancelBearer = "b02-local-cancel-bearer-canary"
	const cancelUtterance = "b02-local-cancel-utterance-canary"
	cancelCtx, cancel := context.WithCancel(t.Context())
	cancel()
	var cbuf bytes.Buffer
	copts := defaultConversationCLIOptions()
	copts.BearerToken = cancelBearer
	copts.Utterance = cancelUtterance
	if err := runConversationHost(cancelCtx, &cbuf, copts); err != nil {
		t.Fatalf("pre-canceled runConversationHost(local) unexpected err=%v", err)
	}
	var crec conversationReceipt
	if err := json.Unmarshal(cbuf.Bytes(), &crec); err != nil {
		t.Fatalf("decode pre-canceled receipt: %v (%s)", err, cbuf.String())
	}
	if crec.Mode != "conversation" || crec.Status != "ok" || !crec.RedactedOK || !crec.LegacyModesPreserved ||
		crec.Host.Arm != "S0" || crec.Host.Speculation ||
		crec.FinalOutcome != "canceled" || crec.FinalEventType != "error" || crec.EventCount != 1 {
		t.Fatalf("unexpected pre-canceled receipt: %+v", crec)
	}
	if strings.Contains(cbuf.String(), cancelBearer) || strings.Contains(cbuf.String(), cancelUtterance) {
		t.Fatalf("pre-canceled stdout leaked canary: %s", cbuf.String())
	}

	// Hook() serve mode: env fallback + flag override + 401/200 auth + clean cancel + listener closed.
	t.Setenv("ADA_BEARER_TOKEN", "canary-av-runtime-bearer")
	t.Setenv("ADA_ASR_ENDPOINT", "")
	t.Setenv("ADA_LLM_ENDPOINT", "")
	for _, tc := range []struct {
		name      string
		extraArgs []string
		wantTok   string
	}{
		{"env_fallback", nil, "canary-av-runtime-bearer"},
		{"flag_override", []string{"-conv-bearer-token=canary-av-flag-bearer"}, "canary-av-flag-bearer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sctx, scancel := context.WithCancel(t.Context())
			defer scancel()
			pr, pw := io.Pipe()
			var errOut bytes.Buffer
			done := make(chan int, 1)
			args := append([]string{"-mode=conversation", "-conv-mode=serve", "-conv-listen=127.0.0.1:0", "-timeout=0"}, tc.extraArgs...)
			go func() {
				defer pw.Close()
				done <- adacli.Run(sctx, adacli.Options{
					Args:    args,
					Stdout:  pw,
					Stderr:  &errOut,
					Signals: []os.Signal{},
				}, adacli.Hooks{Conversation: Hook()})
			}()
			sc := bufio.NewScanner(pr)
			if !sc.Scan() {
				t.Fatalf("expected serve startup line, scan err=%v stderr=%q", sc.Err(), errOut.String())
			}
			startLine := sc.Text()
			if strings.Contains(startLine, tc.wantTok) || strings.Contains(startLine, "canary-av-runtime-bearer") {
				t.Fatalf("serve startup leaked bearer canary: %s", startLine)
			}
			var startInfo struct {
				Status             string `json:"status"`
				Listen             string `json:"listen"`
				Arm                string `json:"arm"`
				Speculation        bool   `json:"speculation"`
				SingleSessionOwner bool   `json:"single_session_owner"`
			}
			if err := json.Unmarshal([]byte(startLine), &startInfo); err != nil {
				t.Fatalf("decode serve startup: %v (%s)", err, startLine)
			}
			if startInfo.Status != "listening" || startInfo.Listen == "" || startInfo.Arm != "S0" || startInfo.Speculation || !startInfo.SingleSessionOwner {
				t.Fatalf("unexpected serve startup: %+v", startInfo)
			}
			hc := &http.Client{Timeout: 5 * time.Second}
			unauthResp, err := hc.Get("http://" + startInfo.Listen + "/health")
			if err != nil {
				t.Fatalf("unauth /health: %v", err)
			}
			_, _ = io.Copy(io.Discard, unauthResp.Body)
			unauthResp.Body.Close()
			if unauthResp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("unauth /health status=%d, want 401", unauthResp.StatusCode)
			}
			authReq, _ := http.NewRequestWithContext(sctx, http.MethodGet, "http://"+startInfo.Listen+"/health", nil)
			authReq.Header.Set("Authorization", "Bearer "+tc.wantTok)
			authResp, err := hc.Do(authReq)
			if err != nil {
				t.Fatalf("auth /health: %v", err)
			}
			authBody, _ := io.ReadAll(authResp.Body)
			authResp.Body.Close()
			hc.CloseIdleConnections()
			if authResp.StatusCode != http.StatusOK || strings.Contains(string(authBody), tc.wantTok) {
				t.Fatalf("auth /health status=%d leaked=%v", authResp.StatusCode, strings.Contains(string(authBody), tc.wantTok))
			}
			scancel()
			select {
			case code := <-done:
				if code != adacli.ExitOK || errOut.Len() != 0 {
					t.Fatalf("serve cancel exit=%d stderr=%q", code, errOut.String())
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for serve shutdown after cancel")
			}
			if postResp, perr := hc.Get("http://" + startInfo.Listen + "/health"); perr == nil {
				postResp.Body.Close()
				t.Fatalf("serve listener remained reachable after cancel: status=%d", postResp.StatusCode)
			}
		})
	}
}

func TestA03_AVStaticBoundariesAndNoInit(t *testing.T) {
	convRoot, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	forbidden := []string{
		"github.com/WillBeebe/nectere",
		"github.com/WillBeebe/ada/adapters/nectere",
		"github.com/WillBeebe/ada/adapters/self/operational/nectere",
		"github.com/WillBeebe/ada/bundle",
		"sharedstore",
		"pgwire",
		"mater/checkpoint",
		"fencedstaging",
		"catena-labs",
	}
	fset := token.NewFileSet()
	err = filepath.WalkDir(convRoot, func(p string, d fs.DirEntry, werr error) error {
		if werr != nil || d.IsDir() || !strings.HasSuffix(d.Name(), ".go") {
			return werr
		}
		isTest := strings.HasSuffix(d.Name(), "_test.go")
		pf, perr := parser.ParseFile(fset, p, nil, 0)
		if perr != nil {
			return perr
		}
		rel, _ := filepath.Rel(convRoot, p)
		for _, imp := range pf.Imports {
			ip, _ := strconv.Unquote(imp.Path.Value)
			if ip == "plugin" || ip == "unsafe" || ip == "C" {
				t.Errorf("conversation/%s imports disallowed %q", rel, ip)
			}
			for _, bad := range forbidden {
				if strings.Contains(ip, bad) {
					t.Errorf("conversation/%s imports forbidden %q", rel, ip)
				}
			}
		}
		if !isTest {
			ast.Inspect(pf, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.FuncDecl:
					if x.Recv == nil && x.Name.Name == "init" {
						t.Errorf("conversation/%s defines forbidden init()", rel)
					}
				case *ast.SelectorExpr:
					if id, ok := x.X.(*ast.Ident); ok && id.Name == "flag" && x.Sel.Name == "CommandLine" {
						t.Errorf("conversation/%s references forbidden flag.CommandLine", rel)
					}
				}
				return true
			})
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
