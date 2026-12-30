package nectere_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/adapters/internal/adaptertest"
	adanectere "github.com/WillBeebe/ada/adapters/nectere"
	"github.com/WillBeebe/ada/adapters/nectere/internal/loopbacktest"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
)

func TestB02_NectereUnknownOutcomePreservesOutboxRow(t *testing.T) {
	ctx := t.Context()
	clk := adaptertest.NewFixedClock(time.Date(2026, 12, 29, 20, 0, 0, 0, time.UTC))
	lp := loopbacktest.StartLoopbackPort(t, "ada-b02-unknown", "b02-tok")
	proj := lp.CreateRepairableSlot(t, "task-b02-u", "deliv-b02-u", "loss_b02_u")
	cp := adaptertest.NewCountingReviewPort(lp.Client)

	obPath := filepath.Join(t.TempDir(), "b02-outbox.db")
	ob, err := turnloopapi.OpenOutboxStore(ctx, obPath)
	if err != nil {
		t.Fatalf("OpenOutboxStore: %v", err)
	}
	defer func() { _ = ob.Close() }()

	// Inject interruption after ReviewPort mutation so local outbox stays OutboxDispatched.
	crash := errors.New("b02 interrupted before persist")
	rx1, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox: ob, ReviewPort: cp, Clock: clk, DefaultSwarmID: lp.SwarmID, CallerPrincipal: lp.Principal, DefaultCost: 11,
		Faults: &adanectere.Faults{AfterPortBeforePersist: func(context.Context, string) error { return crash }},
	})
	if err != nil {
		t.Fatalf("NewReceiver: %v", err)
	}
	opID := "op-b02-unknown"
	payloadBytes, err := json.Marshal(adanectere.ActionPayload{
		SwarmID: lp.SwarmID, Subject: &proj.Subject, Slot: &proj.Slot,
		ExpectedEpoch: proj.Epoch, ExpectedAssignment: proj.CurrentAssignment.AssignmentID,
		ReasonCode: evnectere.RepairReasonConfirmedTerminalLoss, ReasonRef: "b02-u",
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	if _, err := rx1.Send(ctx, ada.OutboxSlot{OperationID: opID, Payload: string(payloadBytes), MaxCost: 20}); !errors.Is(err, crash) {
		t.Fatalf("Send err=%v, want %v", err, crash)
	}

	// Lookup without a ReviewPort reports Uncertain and leaves action_outbox OutboxDispatched (0 duplicate sends).
	rxOffline, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox: ob, Clock: clk, DefaultSwarmID: lp.SwarmID, CallerPrincipal: lp.Principal, DefaultCost: 11,
	})
	if err != nil {
		t.Fatalf("NewReceiver(offline): %v", err)
	}
	lk, _, lerr := rxOffline.Lookup(ctx, opID)
	if lerr != nil || lk != effect.Uncertain {
		t.Fatalf("offline Lookup=(%q, %v), want (Uncertain, nil)", lk, lerr)
	}
	row, found, err := ob.LookupAction(ctx, adanectere.DecisionIDForOperation(opID), opID)
	if err != nil || !found || row.Status != turnloopapi.OutboxDispatched {
		t.Fatalf("outbox row=(%+v, found=%v, err=%v), want OutboxDispatched", row, found, err)
	}
	if cp.RepairCalls() != 1 || rxOffline.Executions(opID) != 0 {
		t.Fatalf("unexpected repairs=%d offlineExecs=%d, want 1/0", cp.RepairCalls(), rxOffline.Executions(opID))
	}
}
