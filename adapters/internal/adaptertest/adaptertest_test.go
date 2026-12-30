package adaptertest_test

import (
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada/adapters/internal/adaptertest"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
)

func TestFixedClockAndStubHelpers(t *testing.T) {
	ctx := t.Context()
	clk := adaptertest.NewFixedClock(time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC))
	t0 := clk.Now()
	clk.Advance(5 * time.Second)
	if got := clk.Now().Sub(t0); got != 5*time.Second {
		t.Fatalf("FixedClock.Advance delta = %v, want 5s", got)
	}

	req, err := evnectere.NewRepairPendingSlotRequest(
		"op-self-1",
		evnectere.ReviewSubject{
			SwarmID:         "swm-stub-self",
			TaskName:        "self-check-task",
			SubjectDigest:   "sha256:self-check",
			Generation:      1,
			RequiresWitness: true,
		},
		evnectere.ReviewSlotRef{SlotID: "slot-1", Role: "witness"},
		1,
		"asg-self-1",
		"worker_crashed",
	)
	if err != nil {
		t.Fatalf("NewRepairPendingSlotRequest: %v", err)
	}
	req.RequestedBy = "adaptertest-caller"
	req.RequestedAt = clk.Now()

	stub := adaptertest.NewStubReviewPort(evnectere.RepairAlreadyFilled, "sha256:stub-1")
	cp := adaptertest.NewCountingReviewPort(stub)
	sres, err := cp.RepairPendingSlot(ctx, req)
	if err != nil || sres.Outcome != evnectere.RepairAlreadyFilled || sres.ReceiptDigest != "sha256:stub-1" {
		t.Fatalf("StubReviewPort.RepairPendingSlot = (%+v, %v)", sres, err)
	}
	slk, err := cp.LookupRepair(ctx, req.Scope, "op-self-1", sres.CanonicalDigest)
	if err != nil || !slk.Found || slk.Result == nil {
		t.Fatalf("StubReviewPort.LookupRepair = (%+v, %v)", slk, err)
	}
	if stub.RepairCalls() != 1 || stub.LookupCalls() != 1 || cp.RepairCalls() != 1 || cp.LookupCalls() != 1 {
		t.Fatalf("counts = stub(%d,%d) counting(%d,%d), want all 1",
			stub.RepairCalls(), stub.LookupCalls(), cp.RepairCalls(), cp.LookupCalls())
	}
}

func TestRunContractSuiteBothCapabilityProfiles(t *testing.T) {
	t.Run("eventum_profile", func(t *testing.T) {
		adaptertest.RunContractSuite(t, adaptertest.NewReferenceTarget("ref-eventum", adaptertest.EventumProfileCapabilities()))
	})
	t.Run("nectere_profile", func(t *testing.T) {
		adaptertest.RunContractSuite(t, adaptertest.NewReferenceTarget("ref-nectere", adaptertest.NectereProfileCapabilities()))
	})
}

func TestNoNectereImportsInAdapterTest(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") {
			continue
		}
		f, err := parser.ParseFile(fset, e.Name(), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", e.Name(), err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if strings.HasPrefix(p, "github.com/WillBeebe/nectere") {
				t.Errorf("%s imports forbidden nectere package %q", e.Name(), p)
			}
		}
	}
}
