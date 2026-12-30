package cli

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"

	"github.com/WillBeebe/ada/internal/adacli"
)

// TestB02_A02RowIDsTracesAndAdaptersOracle preserves the B02 paired-adapter
// oracle moved from cmd/ada/b02_baseline_test.go in A07.
func TestB02_A02RowIDsTracesAndAdaptersOracle(t *testing.T) {
	var buf bytes.Buffer
	if err := Hook().Run(t.Context(), &buf, adacli.ModeAdapters, t.TempDir()); err != nil {
		t.Fatalf("Hook().Run(adapters): %v", err)
	}
	raw := bytes.TrimSpace(buf.Bytes())
	if err := validateA02AdaptersOutput(raw); err != nil {
		t.Fatalf("validateA02AdaptersOutput: %v", err)
	}
	var doc struct {
		Eventum                  adapterReport   `json:"eventum"`
		Nectere                  adapterReport   `json:"nectere"`
		VetoMatrix               []a02VetoRow    `json:"vetoMatrix"`
		CorrectionToReceiptTrace []a02TraceStep  `json:"correctionToReceiptTrace"`
		Counters                 a02Counters     `json:"counters"`
		AdapterProof             a02AdapterProof `json:"adapterProof"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal adapters output: %v", err)
	}
	if len(doc.VetoMatrix) != 24 || len(doc.Eventum.VetoMatrix) != 12 || len(doc.Nectere.VetoMatrix) != 12 {
		t.Fatalf("veto row counts total=%d ev=%d nec=%d, want 24/12/12", len(doc.VetoMatrix), len(doc.Eventum.VetoMatrix), len(doc.Nectere.VetoMatrix))
	}
	wantRows := []string{
		"row1_allow_x_allow", "row2_refuse_x_allow", "row3_allow_x_refuse", "row4_refuse_x_refuse",
		"row5a_ada_missing_x_allow_admission", "row5b_ada_missing_x_refuse_committed",
		"row5c_ada_stale_boundary_x_allow_admission", "row5d_ada_stale_boundary_x_refuse_committed",
		"row5e_runtime_missing_x_allow_committed", "row5f_runtime_missing_x_refuse_admission",
		"row5g_runtime_stale_boundary_x_allow_in_flight", "row5h_runtime_stale_boundary_x_refuse_admission",
	}
	for name, rep := range map[string]adapterReport{"eventum": doc.Eventum, "nectere": doc.Nectere} {
		var got []string
		for _, r := range rep.VetoMatrix {
			got = append(got, r.ID)
		}
		if !slices.Equal(got, wantRows) {
			t.Fatalf("%s veto row IDs mismatch:\ngot:  %v\nwant: %v", name, got, wantRows)
		}
		if len(rep.CorrectionToReceiptTrace) != 6 {
			t.Fatalf("%s trace len=%d, want 6", name, len(rep.CorrectionToReceiptTrace))
		}
	}
	if doc.Eventum.CorrectionToReceiptTrace[5].Step != "reconciler_verified" || doc.Nectere.CorrectionToReceiptTrace[5].Step != "outbox_verified" {
		t.Fatalf("final trace steps mismatch: ev=%q nec=%q", doc.Eventum.CorrectionToReceiptTrace[5].Step, doc.Nectere.CorrectionToReceiptTrace[5].Step)
	}
	if doc.Counters.AllowCount != 2 || doc.Counters.RefuseCount != 6 || doc.Counters.HoldCount != 8 || doc.Counters.AbstainCount != 8 || doc.Counters.DispatchedCount != 2 || doc.Counters.DuplicateDispatches != 0 || doc.Counters.LateReceiptsSettled != 2 {
		t.Fatalf("unexpected A02 counters: %+v", doc.Counters)
	}
	if doc.AdapterProof.FakeTables != 0 || doc.AdapterProof.NewRawSQLInA02 != 0 || doc.AdapterProof.IndependentTwoOperatorPilot {
		t.Fatalf("unexpected A02 adapterProof: %+v", doc.AdapterProof)
	}
}
