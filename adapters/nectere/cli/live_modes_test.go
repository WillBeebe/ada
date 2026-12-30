package cli

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/WillBeebe/ada/internal/adacli"
)

// TestCLILiveAdapterModes retains the live adapter drill subtests moved from
// cmd/ada/main_test.go via A02/A07. Core-mode subtests live in
// internal/adacli/core_test.go.
func TestCLILiveAdapterModes(t *testing.T) {
	hook := Hook()
	t.Run("eventum", func(t *testing.T) {
		var buf bytes.Buffer
		if err := hook.Run(t.Context(), &buf, adacli.ModeEventum, t.TempDir()); err != nil {
			t.Fatalf("hook.Run(eventum) failed: %v", err)
		}
		var out struct {
			Mode   string        `json:"mode"`
			Status string        `json:"status"`
			Report adapterReport `json:"report"`
		}
		if err := json.Unmarshal(buf.Bytes(), &out); err != nil {
			t.Fatalf("decode eventum output %q: %v", buf.String(), err)
		}
		if out.Mode != "eventum" || out.Status != "ok" || out.Report.SlotsApplied != 2 || out.Report.DuplicateExecutions != 0 || !out.Report.RebuildParity || out.Report.MemoryBuild != 2 {
			t.Fatalf("eventum output = %+v, want status=ok, slots=2, dups=0, parity=true, build=2", out)
		}
	})

	t.Run("nectere", func(t *testing.T) {
		var buf bytes.Buffer
		if err := hook.Run(t.Context(), &buf, adacli.ModeNectere, t.TempDir()); err != nil {
			t.Fatalf("hook.Run(nectere) failed: %v", err)
		}
		var out struct {
			Mode   string        `json:"mode"`
			Status string        `json:"status"`
			Report adapterReport `json:"report"`
		}
		if err := json.Unmarshal(buf.Bytes(), &out); err != nil {
			t.Fatalf("decode nectere output %q: %v", buf.String(), err)
		}
		if out.Mode != "nectere" || out.Status != "ok" || out.Report.SlotsApplied != 2 || out.Report.DuplicateExecutions != 0 || !out.Report.RebuildParity || out.Report.MemoryBuild != 2 || out.Report.ReconciledEvents < 2 {
			t.Fatalf("nectere output = %+v, want status=ok, slots=2, dups=0, parity=true, build=2, events>=2", out)
		}
	})

	t.Run("adapters_ephemeral_dir", func(t *testing.T) {
		var buf bytes.Buffer
		if err := hook.Run(t.Context(), &buf, adacli.ModeAdapters, ""); err != nil {
			t.Fatalf("hook.Run(adapters) failed: %v", err)
		}
		var out struct {
			Mode    string        `json:"mode"`
			Status  string        `json:"status"`
			Eventum adapterReport `json:"eventum"`
			Nectere adapterReport `json:"nectere"`
		}
		if err := json.Unmarshal(buf.Bytes(), &out); err != nil {
			t.Fatalf("decode adapters output %q: %v", buf.String(), err)
		}
		if out.Mode != "adapters" || out.Status != "ok" || out.Eventum.Status != "ok" || out.Nectere.Status != "ok" {
			t.Fatalf("adapters output = %+v, want both eventum and nectere ok", out)
		}
	})
}
