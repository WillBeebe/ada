package adacli_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada/internal/adacli"
)

func TestCLICoreModes(t *testing.T) {
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(repoRoot)

	t.Run("conformance_preserved", func(t *testing.T) {
		var buf bytes.Buffer
		if err := adacli.RunCoreMode(t.Context(), &buf, adacli.ModeConformance, true, t.TempDir()); err != nil {
			t.Fatalf("RunCoreMode(conformance) failed: %v", err)
		}
		if !strings.Contains(buf.String(), `"status":"ok"`) || !strings.Contains(buf.String(), `"recoveryMatrix":"20/20"`) {
			t.Fatalf("conformance output = %q, want status ok and recoveryMatrix 20/20", buf.String())
		}
	})

	t.Run("unknown_mode", func(t *testing.T) {
		var buf bytes.Buffer
		err := adacli.RunCoreMode(t.Context(), &buf, "bogus", true, "")
		if err == nil || !strings.Contains(err.Error(), `ada: unknown -mode "bogus"`) {
			t.Fatalf("RunCoreMode(bogus) = %v, want unknown mode error", err)
		}
	})

	t.Run("demo_and_watch", func(t *testing.T) {
		var demoOut, watchOut bytes.Buffer
		if err := adacli.RunCoreMode(t.Context(), &demoOut, adacli.ModeDemo, true, t.TempDir()); err != nil {
			t.Fatalf("RunCoreMode(demo): %v", err)
		}
		if err := adacli.RunCoreMode(t.Context(), &watchOut, adacli.ModeWatch, true, ""); err != nil {
			t.Fatalf("RunCoreMode(watch): %v", err)
		}
		demoLines := strings.Split(strings.TrimSpace(demoOut.String()), "\n")
		watchLines := strings.Split(strings.TrimSpace(watchOut.String()), "\n")
		if len(demoLines) != 3 || len(watchLines) != 2 || !slices.Equal(demoLines[1:], watchLines) {
			t.Fatalf("demo/watch mismatch: demo=%d lines watch=%d lines", len(demoLines), len(watchLines))
		}
	})

	t.Run("wake", func(t *testing.T) {
		var out bytes.Buffer
		if err := adacli.RunCoreMode(t.Context(), &out, adacli.ModeWake, true, t.TempDir()); err != nil {
			t.Fatalf("RunCoreMode(wake): %v", err)
		}
		var doc map[string]any
		if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
			t.Fatalf("decode wake JSON: %v", err)
		}
		if doc["mode"] != "wake" {
			t.Fatalf("wake mode = %v, want wake", doc["mode"])
		}
	})

	t.Run("default_limits_shared", func(t *testing.T) {
		lim := adacli.DefaultLimits()
		if lim.MaxItems != 16 || lim.MaxBytes != 8192 || lim.PassTimeout != time.Second || lim.Reconcile != time.Minute || lim.Yield != time.Millisecond || lim.StaleRetries != 2 {
			t.Fatalf("unexpected DefaultLimits: %+v", lim)
		}
	})

	t.Run("run_headless_conformance_and_tatrix_preview", func(t *testing.T) {
		var out, errOut bytes.Buffer
		code := adacli.Run(t.Context(), adacli.Options{
			Args:    []string{"-mode=conformance", "-state-dir=" + t.TempDir()},
			Stdout:  &out,
			Stderr:  &errOut,
			Signals: []os.Signal{},
		}, adacli.Hooks{})
		if code != adacli.ExitOK || errOut.Len() != 0 || !strings.Contains(out.String(), `"status":"ok"`) {
			t.Fatalf("Run(conformance) code=%d out=%q err=%q", code, out.String(), errOut.String())
		}

		out.Reset()
		errOut.Reset()
		code = adacli.Run(t.Context(), adacli.Options{
			Args:    []string{"-mode=tatrix", "-graph", filepath.Join(repoRoot, "tatrix", "examples", "ada07.json")},
			Stdout:  &out,
			Stderr:  &errOut,
			Signals: []os.Signal{},
		}, adacli.Hooks{})
		if code != adacli.ExitOK || errOut.Len() != 0 || !strings.Contains(out.String(), `"campaign":"ada07-offline"`) {
			t.Fatalf("Run(tatrix preview) code=%d out=%q err=%q", code, out.String(), errOut.String())
		}
	})
}
