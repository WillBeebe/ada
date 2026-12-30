package loopbacktest_test

import (
	"testing"
	"time"

	"github.com/WillBeebe/ada/adapters/internal/adaptertest"
	"github.com/WillBeebe/ada/adapters/nectere/internal/loopbacktest"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
)

func TestLoopbackPortAuthAndCounting(t *testing.T) {
	ctx := t.Context()
	clk := adaptertest.NewFixedClock(time.Date(2026, 12, 24, 12, 0, 5, 0, time.UTC))

	lp := loopbacktest.StartLoopbackPort(t, "adaptertest-caller", "secret-token")
	proj := lp.CreateRepairableSlot(t, "self-check-task", "deliverable-body", "worker_crashed")
	if proj.Subject.SwarmID != lp.SwarmID || proj.CurrentAssignment.AssignmentID == "" {
		t.Fatalf("unexpected projection: %+v", proj)
	}

	cp := adaptertest.NewCountingReviewPort(lp.Client)
	req, err := evnectere.NewRepairPendingSlotRequest(
		"op-self-1",
		proj.Subject,
		proj.Slot,
		proj.Epoch,
		proj.CurrentAssignment.AssignmentID,
		"worker_crashed",
	)
	if err != nil {
		t.Fatalf("NewRepairPendingSlotRequest: %v", err)
	}
	req.RequestedBy = lp.Principal
	req.RequestedAt = clk.Now()

	res, err := cp.RepairPendingSlot(ctx, req)
	if err != nil || res.Outcome != evnectere.RepairApplied {
		t.Fatalf("RepairPendingSlot = (%+v, %v), want RepairApplied", res, err)
	}
	if cp.RepairCalls() != 1 {
		t.Fatalf("RepairCalls = %d, want 1", cp.RepairCalls())
	}

	lk, err := cp.LookupRepair(ctx, req.Scope, "op-self-1", "")
	if err != nil || !lk.Found || lk.Result == nil || lk.Result.Outcome != evnectere.RepairApplied {
		t.Fatalf("LookupRepair = (%+v, %v), want Found/RepairApplied", lk, err)
	}
	if cp.LookupCalls() != 1 {
		t.Fatalf("LookupCalls = %d, want 1", cp.LookupCalls())
	}

	unauth := lp.NewUnauthorizedClient(t, "wrong-token")
	if _, err := unauth.LookupRepair(ctx, req.Scope, "op-self-1", ""); err == nil {
		t.Fatal("unauthorized LookupRepair succeeded, want error")
	}
}

func TestRunContractSuiteBothCapabilityProfilesLoopback(t *testing.T) {
	t.Run("eventum_profile", func(t *testing.T) {
		loopbacktest.RunObligationHostCrashRecovery(t, adaptertest.NewReferenceTarget("ref-eventum", adaptertest.EventumProfileCapabilities()))
	})
	t.Run("nectere_profile", func(t *testing.T) {
		loopbacktest.RunObligationHostCrashRecovery(t, adaptertest.NewReferenceTarget("ref-nectere", adaptertest.NectereProfileCapabilities()))
	})
}
