package cli

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/WillBeebe/ada/internal/adacli"
)

func TestA02AdaptersCLIOutputAndNegativeControls(t *testing.T) {
	var buf bytes.Buffer
	if err := Hook().Run(t.Context(), &buf, adacli.ModeAdapters, t.TempDir()); err != nil {
		t.Fatalf("Hook().Run(adapters) failed: %v", err)
	}
	raw := bytes.TrimSpace(buf.Bytes())
	if err := validateA02AdaptersOutput(raw); err != nil {
		t.Fatalf("validateA02AdaptersOutput failed: %v", err)
	}

	// Verify backwards-compatible top-level and per-adapter keys remain intact.
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	for _, k := range []string{"mode", "evidenceMode", "status", "eventum", "nectere", "vetoMatrix", "correctionToReceiptTrace", "testedPins", "adapterProof", "counters", "missingCounters"} {
		if _, ok := parsed[k]; !ok {
			t.Fatalf("missing top-level key %q", k)
		}
	}
	if parsed["mode"] != "adapters" || parsed["evidenceMode"] != "local integration" || parsed["status"] != "ok" {
		t.Fatalf("unexpected top-level header: mode=%v evidenceMode=%v status=%v", parsed["mode"], parsed["evidenceMode"], parsed["status"])
	}
	for _, name := range []string{"eventum", "nectere"} {
		rep, ok := parsed[name].(map[string]any)
		if !ok {
			t.Fatalf("%s report is not an object", name)
		}
		for _, k := range []string{"slotsApplied", "duplicateExecutions", "budgetSpent", "budgetHeld", "memoryIndexed", "memoryBuild", "memoryDigest", "rebuildParity", "status", "mode", "vetoMatrix", "correctionToReceiptTrace", "testedPins", "adapterProof", "counters", "missingCounters"} {
			if _, exists := rep[k]; !exists {
				t.Fatalf("%s report missing key %q", name, k)
			}
		}
	}

	// Negative controls: each tampered JSON payload must fail validateA02AdaptersOutput.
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

	negatives := []struct {
		name string
		fn   func(map[string]any)
	}{
		{
			name: "tampered_refuse_dispatched_true",
			fn: func(m map[string]any) {
				ev := m["eventum"].(map[string]any)
				rows := ev["vetoMatrix"].([]any)
				rows[1].(map[string]any)["dispatched"] = true
			},
		},
		{
			name: "missing_runtime_reason_on_refuse_x_refuse",
			fn: func(m map[string]any) {
				nec := m["nectere"].(map[string]any)
				rows := nec["vetoMatrix"].([]any)
				rows[3].(map[string]any)["runtimeReason"] = ""
			},
		},
		{
			name: "missing_row_in_veto_matrix",
			fn: func(m map[string]any) {
				ev := m["eventum"].(map[string]any)
				rows := ev["vetoMatrix"].([]any)
				ev["vetoMatrix"] = rows[:len(rows)-1]
			},
		},
		{
			name: "allow_on_missing_or_stale_row",
			fn: func(m map[string]any) {
				ev := m["eventum"].(map[string]any)
				rows := ev["vetoMatrix"].([]any)
				rows[4].(map[string]any)["outcome"] = "allow"
			},
		},
		{
			name: "mismatched_pilot_claim",
			fn: func(m map[string]any) {
				m["adapterProof"].(map[string]any)["independentTwoOperatorPilot"] = true
			},
		},
		{
			name: "empty_missing_counters",
			fn: func(m map[string]any) {
				m["missingCounters"] = []any{}
			},
		},
		{
			name: "fabricated_zero_latency_counter",
			fn: func(m map[string]any) {
				m["counters"].(map[string]any)["wallClockPairedLatencyNs"] = 0
			},
		},
		{
			name: "changed_operation_id_in_trace",
			fn: func(m map[string]any) {
				ev := m["eventum"].(map[string]any)
				tr := ev["correctionToReceiptTrace"].([]any)
				tr[len(tr)-2].(map[string]any)["operationId"] = "op-forged"
			},
		},
		{
			name: "leaked_private_filesystem_path",
			fn: func(m map[string]any) {
				ev := m["eventum"].(map[string]any)
				tr := ev["correctionToReceiptTrace"].([]any)
				tr[0].(map[string]any)["detail"] = "loaded from /tmp/secret/db"
			},
		},
		{
			name: "leaked_bearer_token",
			fn: func(m map[string]any) {
				ev := m["eventum"].(map[string]any)
				tr := ev["correctionToReceiptTrace"].([]any)
				tr[0].(map[string]any)["detail"] = "Bearer abc123"
			},
		},
		{
			name: "leaked_lowercase_bearer_token",
			fn: func(m map[string]any) {
				ev := m["eventum"].(map[string]any)
				tr := ev["correctionToReceiptTrace"].([]any)
				tr[0].(map[string]any)["detail"] = "bearer abc123"
			},
		},
		{
			name: "leaked_quoted_bearer_token",
			fn: func(m map[string]any) {
				ev := m["eventum"].(map[string]any)
				tr := ev["correctionToReceiptTrace"].([]any)
				tr[0].(map[string]any)["detail"] = `BEARER "abc123"`
			},
		},
		{
			name: "leaked_unicode_prefixed_bearer",
			fn: func(m map[string]any) {
				ev := m["eventum"].(map[string]any)
				tr := ev["correctionToReceiptTrace"].([]any)
				tr[0].(map[string]any)["detail"] = "\u212a bearer abc123"
			},
		},
		{
			name: "leaked_lowercase_authorization",
			fn: func(m map[string]any) {
				ev := m["eventum"].(map[string]any)
				tr := ev["correctionToReceiptTrace"].([]any)
				tr[0].(map[string]any)["detail"] = "authorization: [redacted]"
			},
		},
		{
			name: "leaked_loopback_port",
			fn: func(m map[string]any) {
				ev := m["eventum"].(map[string]any)
				tr := ev["correctionToReceiptTrace"].([]any)
				tr[0].(map[string]any)["detail"] = "http://127.0.0.1:8080"
			},
		},
	}
	for _, nc := range negatives {
		t.Run(nc.name, func(t *testing.T) {
			if err := validateA02AdaptersOutput(mutate(nc.fn)); err == nil {
				t.Fatalf("negative control %q unexpectedly passed validation", nc.name)
			}
		})
	}
}
