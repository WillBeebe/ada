package eventum_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	adaeventum "github.com/WillBeebe/ada/adapters/eventum"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/memory"
)

func testLimits() mater.Limits {
	return mater.Limits{
		MaxItems:     16,
		MaxBytes:     16384,
		PassTimeout:  2 * time.Second,
		Reconcile:    time.Minute,
		Yield:        time.Millisecond,
		StaleRetries: 2,
	}
}

func testManifest(scope mater.Scope) mater.ProfileManifest {
	return mater.ProfileManifest{
		Scope:             scope,
		ProfileVersion:    "v1",
		InputSchema:       "ada.intake/v1",
		OutputSchema:      "ada.proposal/v1",
		Limits:            testLimits(),
		PermittedEvidence: []string{"eventum-reviewwatch"},
		AllowedRights:     []string{"plan", "dispatch"},
	}
}

func finalizedGate(t *testing.T) *mater.WindowGate {
	t.Helper()
	gate, err := mater.NewWindowGate("evidence")
	if err != nil {
		t.Fatalf("mater.NewWindowGate() failed: %v", err)
	}
	if err := gate.RecordFinal("evidence"); err != nil {
		t.Fatalf("gate.RecordFinal() failed: %v", err)
	}
	return gate
}

func waitSlots(t *testing.T, store *ada.DurableStore, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for len(store.Slots()) < want && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if got := len(store.Slots()); got < want {
		t.Fatalf("store.Slots() len = %d, want >= %d", got, want)
	}
}

func TestEventumEndToEndCrashRecoveryAndMemoryRebuild(t *testing.T) {
	dir := t.TempDir()
	evDBPath := filepath.Join(dir, "eventum.db")
	obDir := filepath.Join(dir, "ada-obligation")
	memDir1 := filepath.Join(dir, "ada-memory-1")
	memDir2 := filepath.Join(dir, "ada-memory-2")

	scope := mater.Scope{
		Tenant:      "catena",
		Application: "ada-eventum-e2e",
		Subject:     "swm-ev-1",
		Kind:        mater.Obligation,
	}
	manifest := testManifest(scope)
	gate := finalizedGate(t)

	// Phase 1: Interruption BEFORE Eventum resolution (AfterPrepareBeforeResolve).
	evStore1, err := reviewwatch.OpenSQLite(t.Context(), evDBPath, reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatalf("reviewwatch.OpenSQLite(%q) failed: %v", evDBPath, err)
	}
	crashPrepare := errors.New("simulated crash after IntentPrepared before execute")
	rx1, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store:          evStore1,
		DefaultSwarmID: "swm-ev-1",
		DefaultCost:    10,
		Faults: &adaeventum.Faults{
			AfterPrepareBeforeResolve: func(context.Context, string) error { return crashPrepare },
		},
	})
	if err != nil {
		t.Fatalf("NewReceiver() phase 1 failed: %v", err)
	}

	obStore1, err := ada.OpenDurableStore(obDir, scope, 100)
	if err != nil {
		t.Fatalf("OpenDurableStore(%q) phase 1 failed: %v", obDir, err)
	}
	oh1, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:         obStore1,
		Manifest:      manifest,
		Receiver:      rx1,
		ModelVersion:  "model-v1",
		WorkerFamily:  "family-a",
		WitnessFamily: "family-b",
	})
	if err != nil {
		t.Fatalf("NewObligationHost() phase 1 failed: %v", err)
	}

	payload1, _ := json.Marshal(adaeventum.RepairPayload{
		SwarmID:            "swm-ev-1",
		TaskName:           "task-alpha",
		SlotID:             "slot-1",
		ExpectedEpoch:      1,
		ExpectedAssignment: "asg-1",
		ReasonRef:          "ada:review:lost-1",
	})
	key1 := mater.RequestKey{Scope: scope, AuthSource: "operator", RequestID: "ev-req-1"}
	bind1 := mater.RequestBinding{Destination: "eventum", Conversation: "conv-1", Purpose: "repair", BodyDigest: "sha256:req1"}
	spec1 := ada.IntakeSpec{SlotName: "ev-slot-1", ActionKind: "repair", Payload: string(payload1), MaxCost: 20, InputDigest: "sha256:in1"}
	if _, _, err := oh1.Submit(key1, bind1, spec1); err != nil {
		t.Fatalf("Submit(req1) failed: %v", err)
	}

	runErr1 := make(chan error, 1)
	go func() { runErr1 <- oh1.Run(t.Context()) }()
	waitSlots(t, obStore1, 1)

	proof1 := mater.NewPurposeProof(scope, bind1.Purpose, spec1.InputDigest)
	if _, err := oh1.DispatchPlanned(t.Context(), gate, proof1); !errors.Is(err, crashPrepare) {
		t.Fatalf("DispatchPlanned(req1) err = %v, want %v", err, crashPrepare)
	}
	if err := oh1.Drain(t.Context()); err != nil {
		t.Fatalf("Drain() phase 1 failed: %v", err)
	}
	if err := <-runErr1; err != nil {
		t.Fatalf("Run() phase 1 failed: %v", err)
	}
	if err := evStore1.Close(); err != nil {
		t.Fatalf("evStore1.Close() failed: %v", err)
	}
	if got := rx1.Executions(obStore1.Slots()[0].OperationID); got != 0 {
		t.Fatalf("rx1.Executions() before crash = %d, want 0", got)
	}

	// Reopen both SQLite and Ada DurableStore: Recover must observe ProvenAbsent -> RetrySame -> Applied once.
	evStore2, err := reviewwatch.OpenSQLite(t.Context(), evDBPath, reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatalf("reopen reviewwatch.OpenSQLite(%q) failed: %v", evDBPath, err)
	}
	rx2, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store:          evStore2,
		DefaultSwarmID: "swm-ev-1",
		DefaultCost:    10,
	})
	if err != nil {
		t.Fatalf("NewReceiver() phase 2 failed: %v", err)
	}
	obStore2, err := ada.OpenDurableStore(obDir, scope, 100)
	if err != nil {
		t.Fatalf("reopen OpenDurableStore(%q) failed: %v", obDir, err)
	}
	crashAfterSend := errors.New("simulated crash after Eventum resolve before Ada settle")
	oh2, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:         obStore2,
		Manifest:      manifest,
		Receiver:      rx2,
		ModelVersion:  "model-v2",
		WorkerFamily:  "family-a",
		WitnessFamily: "family-b",
		Faults: &ada.ObligationFaults{
			AfterSendBeforeSettle: func(string, ada.DeliveryReceipt) error { return crashAfterSend },
		},
	})
	if err != nil {
		t.Fatalf("NewObligationHost() phase 2 failed: %v", err)
	}

	runErr2 := make(chan error, 1)
	go func() { runErr2 <- oh2.Run(t.Context()) }()

	// Wait until Recover reconciles slot 1 to SlotApplied.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		slots := obStore2.Slots()
		if len(slots) == 1 && slots[0].Status == ada.SlotApplied {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	slot1 := obStore2.Slots()[0]
	if slot1.Status != ada.SlotApplied {
		t.Fatalf("slot1.Status after phase-1 recovery = %q, want %q", slot1.Status, ada.SlotApplied)
	}
	if got := rx2.Executions(slot1.OperationID); got != 1 {
		t.Fatalf("rx2.Executions(%q) = %d, want 1", slot1.OperationID, got)
	}

	// Phase 2: Submit req2, deliver into Eventum SQLite (IntentResolved), crash BEFORE Ada settles.
	payload2, _ := json.Marshal(adaeventum.RepairPayload{
		SwarmID:            "swm-ev-1",
		TaskName:           "task-beta",
		SlotID:             "slot-2",
		ExpectedEpoch:      1,
		ExpectedAssignment: "asg-2",
		ReasonRef:          "ada:review:lost-2",
	})
	key2 := mater.RequestKey{Scope: scope, AuthSource: "operator", RequestID: "ev-req-2"}
	bind2 := mater.RequestBinding{Destination: "eventum", Conversation: "conv-1", Purpose: "repair", BodyDigest: "sha256:req2"}
	spec2 := ada.IntakeSpec{SlotName: "ev-slot-2", ActionKind: "repair", Payload: string(payload2), MaxCost: 20, InputDigest: "sha256:in2"}
	if _, _, err := oh2.Submit(key2, bind2, spec2); err != nil {
		t.Fatalf("Submit(req2) failed: %v", err)
	}
	waitSlots(t, obStore2, 2)

	proof2 := mater.NewPurposeProof(scope, bind2.Purpose, spec2.InputDigest)
	if _, err := oh2.DispatchPlanned(t.Context(), gate, proof2); !errors.Is(err, crashAfterSend) {
		t.Fatalf("DispatchPlanned(req2) err = %v, want %v", err, crashAfterSend)
	}
	if err := oh2.Drain(t.Context()); err != nil {
		t.Fatalf("Drain() phase 2 failed: %v", err)
	}
	if err := <-runErr2; err != nil {
		t.Fatalf("Run() phase 2 failed: %v", err)
	}
	if err := evStore2.Close(); err != nil {
		t.Fatalf("evStore2.Close() failed: %v", err)
	}

	// Phase 3: Reopen after AfterSendBeforeSettle crash: Recover MUST settle req2 via Lookup(Applied) with 0 duplicate executions.
	evStore3, err := reviewwatch.OpenSQLite(t.Context(), evDBPath, reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatalf("reopen reviewwatch.OpenSQLite(%q) phase 3 failed: %v", evDBPath, err)
	}
	defer evStore3.Close()
	rx3, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store:          evStore3,
		DefaultSwarmID: "swm-ev-1",
		DefaultCost:    10,
	})
	if err != nil {
		t.Fatalf("NewReceiver() phase 3 failed: %v", err)
	}
	obStore3, err := ada.OpenDurableStore(obDir, scope, 100)
	if err != nil {
		t.Fatalf("reopen OpenDurableStore(%q) phase 3 failed: %v", obDir, err)
	}
	oh3, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:         obStore3,
		Manifest:      manifest,
		Receiver:      rx3,
		ModelVersion:  "model-v3",
		WorkerFamily:  "family-a",
		WitnessFamily: "family-b",
	})
	if err != nil {
		t.Fatalf("NewObligationHost() phase 3 failed: %v", err)
	}

	runErr3 := make(chan error, 1)
	go func() { runErr3 <- oh3.Run(t.Context()) }()
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		slots := obStore3.Slots()
		if len(slots) == 2 && slots[1].Status == ada.SlotApplied {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if err := oh3.Drain(t.Context()); err != nil {
		t.Fatalf("Drain() phase 3 failed: %v", err)
	}
	if err := <-runErr3; err != nil {
		t.Fatalf("Run() phase 3 failed: %v", err)
	}

	slots := obStore3.Slots()
	if len(slots) != 2 || slots[0].Status != ada.SlotApplied || slots[1].Status != ada.SlotApplied {
		t.Fatalf("final slots = %+v, want 2 SlotApplied", slots)
	}
	if got := rx3.Executions(slots[1].OperationID); got != 0 {
		t.Fatalf("rx3.Executions(%q) after crash recovery = %d, want 0 (no duplicate dispatch)", slots[1].OperationID, got)
	}
	if got, want := obStore3.Budget().Spent(), int64(20); got != want {
		t.Fatalf("Budget().Spent() = %d, want %d", got, want)
	}
	if got := obStore3.Budget().Held(); got != 0 {
		t.Fatalf("Budget().Held() = %d, want 0", got)
	}

	// Phase 4: Real mater/memory.PagedSource rebuild + deterministic digest parity + FirstWake + revocation.
	aud := ada.Audience{
		Tenant:       "catena",
		Subject:      "swm-ev-1",
		Principal:    "operator",
		Conversation: "conv-1",
		Purpose:      "repair",
		Task:         "audit-1",
	}
	src, err := adaeventum.NewPagedSource(adaeventum.PagedSourceConfig{
		Store:     evStore3,
		StorePath: evDBPath,
		SwarmID:   "swm-ev-1",
		Audience:  aud,
	})
	if err != nil {
		t.Fatalf("NewPagedSource() failed: %v", err)
	}
	entry := memory.SourceEntry{
		SourceID:  "eventum-reviewwatch",
		Placement: "local-sqlite",
		Lineage:   "lin-eventum-swm-ev-1",
		Role:      memory.RolePrimary,
		Writer:    "eventum",
		Required:  true,
	}
	now := time.Date(2026, 12, 23, 15, 0, 0, 0, time.UTC)
	memManifest := memory.SourceManifest{
		ManifestID:     "eventum-mem-v1",
		Tenant:         aud.Tenant,
		Subject:        aud.Subject,
		PolicyRevision: "policy-v1",
		CreatedAt:      now,
		Sources:        []memory.SourceEntry{entry},
	}

	mh1, err := ada.OpenMemoryHost(memDir1, aud.Tenant, aud.Subject)
	if err != nil {
		t.Fatalf("OpenMemoryHost(%q) failed: %v", memDir1, err)
	}
	gen1, err := mh1.BuildGeneration(t.Context(), memManifest, map[string]memory.PagedSource{
		memory.SourceKey(entry.SourceID, entry.Placement): src,
	}, memory.BuildOptions{PageSize: 2, AutoActivate: true, Now: now})
	if err != nil {
		t.Fatalf("mh1.BuildGeneration() failed: %v", err)
	}
	if gen1.Report.Indexed < 6 || gen1.Report.Quarantined != 0 {
		t.Fatalf("gen1.Report = %+v, want Indexed >= 6 and Quarantined == 0", gen1.Report)
	}

	// Rebuild from same SQLite path on a fresh FileStore and confirm identical LogicalDigest.
	pathSrc, err := adaeventum.NewPagedSource(adaeventum.PagedSourceConfig{
		StorePath: evDBPath,
		SwarmID:   "swm-ev-1",
		Audience:  aud,
	})
	if err != nil {
		t.Fatalf("NewPagedSource(StorePath) failed: %v", err)
	}
	mh2, err := ada.OpenMemoryHost(memDir2, aud.Tenant, aud.Subject)
	if err != nil {
		t.Fatalf("OpenMemoryHost(%q) failed: %v", memDir2, err)
	}
	gen2, err := mh2.BuildGeneration(t.Context(), memManifest, map[string]memory.PagedSource{
		memory.SourceKey(entry.SourceID, entry.Placement): pathSrc,
	}, memory.BuildOptions{PageSize: 2, AutoActivate: true, Now: now})
	if err != nil {
		t.Fatalf("mh2.BuildGeneration() failed: %v", err)
	}
	if gen2.Report.LogicalDigest != gen1.Report.LogicalDigest {
		t.Fatalf("rebuild LogicalDigest = %q, want %q", gen2.Report.LogicalDigest, gen1.Report.LogicalDigest)
	}

	if err := mh1.UpdateLedger(memory.Ledger{
		Checkpoint: "ev-ledger-1",
		OpenDuty:   "audit-1",
		UpdatedAt:  now,
	}); err != nil {
		t.Fatalf("mh1.UpdateLedger() failed: %v", err)
	}
	fw, err := mh1.FirstWake(aud, gen1.Pin, memory.FirstWakeOptions{MaxBytes: 16384, MaxItems: 16})
	if err != nil {
		t.Fatalf("mh1.FirstWake() failed: %v", err)
	}
	if fw.Build != 2 || fw.Claim == "" {
		t.Fatalf("FirstWake() = %+v, want Build == 2 and non-empty Claim", fw)
	}

	// Missing SQLite path fails closed with ErrMissingRequiredSource.
	missingSrc, err := adaeventum.NewPagedSource(adaeventum.PagedSourceConfig{
		StorePath: filepath.Join(dir, "does-not-exist.db"),
		SwarmID:   "swm-ev-1",
		Audience:  aud,
	})
	if err != nil {
		t.Fatalf("NewPagedSource(missing) failed: %v", err)
	}
	if _, err := mh2.BuildGeneration(t.Context(), memManifest, map[string]memory.PagedSource{
		memory.SourceKey(entry.SourceID, entry.Placement): missingSrc,
	}, memory.BuildOptions{PageSize: 2, AutoActivate: true, Now: now}); !errors.Is(err, memory.ErrMissingRequiredSource) {
		t.Fatalf("BuildGeneration(missing path) err = %v, want ErrMissingRequiredSource", err)
	}
}
