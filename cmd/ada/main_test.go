package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestCLILiveAdapterModes(t *testing.T) {
	t.Run("eventum", func(t *testing.T) {
		var buf bytes.Buffer
		if err := runTo(t.Context(), &buf, "eventum", true, t.TempDir()); err != nil {
			t.Fatalf("runTo(eventum) failed: %v", err)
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
		if err := runTo(t.Context(), &buf, "nectere", true, t.TempDir()); err != nil {
			t.Fatalf("runTo(nectere) failed: %v", err)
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
		if err := runTo(t.Context(), &buf, "adapters", true, ""); err != nil {
			t.Fatalf("runTo(adapters) failed: %v", err)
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

	t.Run("conformance_preserved", func(t *testing.T) {
		var buf bytes.Buffer
		if err := runTo(t.Context(), &buf, "conformance", true, t.TempDir()); err != nil {
			t.Fatalf("runTo(conformance) failed: %v", err)
		}
		if !strings.Contains(buf.String(), `"status":"ok"`) {
			t.Fatalf("conformance output = %q, want status ok", buf.String())
		}
	})

	t.Run("unknown_mode", func(t *testing.T) {
		var buf bytes.Buffer
		if err := runTo(t.Context(), &buf, "bogus", true, ""); err == nil {
			t.Errorf("runTo(bogus) = nil error, want unknown mode error")
		}
	})
}
