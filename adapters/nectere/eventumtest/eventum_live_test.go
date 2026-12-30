package eventumtest_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/ada"
	adaeventum "github.com/WillBeebe/ada/adapters/eventum"
	"github.com/WillBeebe/ada/adapters/nectere/internal/loopbacktest"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
)

func TestEventumLiveReviewPortCrashRecoveryAndNonDedupHold(t *testing.T) {
	dir := t.TempDir()
	evDBPath := filepath.Join(dir, "eventum.db")
	obDir := filepath.Join(dir, "ada-obligation")

	const bearer = "test-review-port-token"
	const principal = "ada-eventum-adapter"
	lp := loopbacktest.StartLoopbackPort(t, principal, bearer)
	sw := lp.Swarm
	slotProj := lp.CreateRepairableSlot(t, "task-rp-1", "deliverable-1", "process_crashed")
	httpPort := lp.Client

	evStore, err := reviewwatch.OpenSQLite(t.Context(), evDBPath, reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatalf("OpenSQLite(%q) failed: %v", evDBPath, err)
	}
	defer evStore.Close()

	scope := mater.Scope{Tenant: "catena", Application: "ada-eventum-rp", Subject: sw.SwarmID, Kind: mater.Obligation}
	manifest := testManifest(scope)
	obStore, err := ada.OpenDurableStore(obDir, scope, 100)
	if err != nil {
		t.Fatalf("OpenDurableStore() failed: %v", err)
	}

	// Interrupt AFTER live HTTP POST /api/review-port/repairs commits, BEFORE Eventum SQLite resolves.
	crashAfterSent := errors.New("crash after ReviewPort repair before Eventum SQLite resolve")
	rx1, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store:           evStore,
		Port:            httpPort,
		DefaultSwarmID:  sw.SwarmID,
		CallerPrincipal: principal,
		DefaultCost:     15,
		Faults: &adaeventum.Faults{
			AfterSentBeforeResolve: func(context.Context, string) error { return crashAfterSent },
		},
	})
	if err != nil {
		t.Fatalf("NewReceiver() failed: %v", err)
	}
	oh1, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:    obStore,
		Manifest: manifest,
		Receiver: rx1,
	})
	if err != nil {
		t.Fatalf("NewObligationHost() failed: %v", err)
	}

	rpPayload, err := json.Marshal(adaeventum.RepairPayload{
		SwarmID:            sw.SwarmID,
		Subject:            &slotProj.Subject,
		Slot:               &slotProj.Slot,
		ExpectedEpoch:      slotProj.Epoch,
		ExpectedAssignment: slotProj.CurrentAssignment.AssignmentID,
		ReasonCode:         evnectere.RepairReasonConfirmedTerminalLoss,
		ReasonRef:          "process_crashed",
	})
	if err != nil {
		t.Fatalf("json.Marshal(RepairPayload) failed: %v", err)
	}
	key := mater.RequestKey{Scope: scope, AuthSource: "operator", RequestID: "rp-req-1"}
	bind := mater.RequestBinding{Destination: "nectere-rp", Conversation: "conv-rp", Purpose: "repair", BodyDigest: "sha256:rp1"}
	spec := ada.IntakeSpec{SlotName: "rp-slot-1", ActionKind: "repair", Payload: string(rpPayload), MaxCost: 20, InputDigest: "sha256:rpin1"}
	if _, _, err := oh1.Submit(key, bind, spec); err != nil {
		t.Fatalf("Submit() failed: %v", err)
	}
	runErr1 := make(chan error, 1)
	go func() { runErr1 <- oh1.Run(t.Context()) }()
	waitSlots(t, obStore, 1)
	if _, err := oh1.DispatchPlanned(t.Context(), finalizedGate(t), mater.NewPurposeProof(scope, bind.Purpose, spec.InputDigest)); !errors.Is(err, crashAfterSent) {
		t.Fatalf("DispatchPlanned() err = %v, want %v", err, crashAfterSent)
	}
	if err := oh1.Drain(t.Context()); err != nil {
		t.Fatalf("Drain() failed: %v", err)
	}
	if err := <-runErr1; err != nil {
		t.Fatalf("Run() failed: %v", err)
	}

	// Reconcile via live HTTP GET /api/review-port/repairs/{effect_key}: recovers Applied with zero duplicate send.
	rx2, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store:           evStore,
		Port:            httpPort,
		DefaultSwarmID:  sw.SwarmID,
		CallerPrincipal: principal,
		DefaultCost:     15,
	})
	if err != nil {
		t.Fatalf("NewReceiver() recovery failed: %v", err)
	}
	obStore2, err := ada.OpenDurableStore(obDir, scope, 100)
	if err != nil {
		t.Fatalf("reopen OpenDurableStore() failed: %v", err)
	}
	oh2, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:    obStore2,
		Manifest: manifest,
		Receiver: rx2,
	})
	if err != nil {
		t.Fatalf("NewObligationHost() recovery failed: %v", err)
	}
	outcomes, err := oh2.ReconcileSending(t.Context(), true)
	if err != nil {
		t.Fatalf("ReconcileSending() failed: %v", err)
	}
	if len(outcomes) != 1 || outcomes[0].Lookup != effect.Applied || outcomes[0].Disposition != effect.RecordApplied || outcomes[0].Status != ada.SlotApplied {
		t.Fatalf("ReconcileSending() = %+v, want Applied/RecordApplied/SlotApplied", outcomes)
	}
	if got := rx2.Executions(outcomes[0].OperationID); got != 0 {
		t.Fatalf("rx2.Executions() = %d, want 0", got)
	}

	// Verify real Eventum reviewwatch.Reconciler observes the same SQLiteStore and real Nectere HTTP ReviewPort cleanly.
	reconciler, err := reviewwatch.NewReconciler(reviewwatch.Config{
		Store: evStore,
		Port:  httpPort,
	})
	if err != nil {
		t.Fatalf("reviewwatch.NewReconciler() failed: %v", err)
	}
	recReport, err := reconciler.ReconcileScope(t.Context(), evnectere.ReviewScope{
		SwarmID:         sw.SwarmID,
		CallerPrincipal: principal,
	})
	if err != nil {
		t.Fatalf("reconciler.ReconcileScope() failed: %v", err)
	}
	if (!recReport.SnapshotUsed && recReport.EventsConsumed < 1) || len(recReport.Obligations) < 1 {
		t.Fatalf("recReport = %+v, want SnapshotUsed or EventsConsumed >= 1 and Obligations >= 1", recReport)
	}

	// Verify standalone non-dedup uncertain IntentSentUnknown fails closed to Hold (preserving budget hold).
	holdStore, err := ada.OpenDurableStore(filepath.Join(dir, "ada-hold"), scope, 50)
	if err != nil {
		t.Fatalf("OpenDurableStore(hold) failed: %v", err)
	}
	rxHold, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store:               evStore,
		DefaultSwarmID:      sw.SwarmID,
		DisableDurableDedup: true,
		Faults: &adaeventum.Faults{
			AfterSentBeforeResolve: func(context.Context, string) error { return crashAfterSent },
		},
	})
	if err != nil {
		t.Fatalf("NewReceiver(hold) failed: %v", err)
	}
	ohHold, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:    holdStore,
		Manifest: manifest,
		Receiver: rxHold,
	})
	if err != nil {
		t.Fatalf("NewObligationHost(hold) failed: %v", err)
	}
	keyH := mater.RequestKey{Scope: scope, AuthSource: "operator", RequestID: "hold-req-1"}
	specH := ada.IntakeSpec{SlotName: "hold-slot", ActionKind: "repair", Payload: "hold", MaxCost: 25, InputDigest: "sha256:h1"}
	if _, _, err := ohHold.Submit(keyH, bind, specH); err != nil {
		t.Fatalf("Submit(hold) failed: %v", err)
	}
	runErrH := make(chan error, 1)
	go func() { runErrH <- ohHold.Run(t.Context()) }()
	waitSlots(t, holdStore, 1)
	if _, err := ohHold.DispatchPlanned(t.Context(), finalizedGate(t), mater.NewPurposeProof(scope, bind.Purpose, specH.InputDigest)); !errors.Is(err, crashAfterSent) {
		t.Fatalf("DispatchPlanned(hold) err = %v, want %v", err, crashAfterSent)
	}
	if err := ohHold.Drain(t.Context()); err != nil {
		t.Fatalf("Drain(hold) failed: %v", err)
	}
	if err := <-runErrH; err != nil {
		t.Fatalf("Run(hold) failed: %v", err)
	}

	holdOutcomes, err := ohHold.ReconcileSending(t.Context(), true)
	if err != nil {
		t.Fatalf("ReconcileSending(hold) failed: %v", err)
	}
	if len(holdOutcomes) != 1 || holdOutcomes[0].Lookup != effect.Uncertain || holdOutcomes[0].Disposition != effect.Hold || holdOutcomes[0].Status != ada.SlotHeld {
		t.Fatalf("ReconcileSending(hold) = %+v, want Uncertain/Hold/SlotHeld", holdOutcomes)
	}
	if got := holdStore.Budget().Held(); got != 25 {
		t.Fatalf("holdStore.Budget().Held() = %d, want 25 (preserved on uncertain hold)", got)
	}
}
