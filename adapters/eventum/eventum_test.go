package eventum_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	adaeventum "github.com/WillBeebe/ada/adapters/eventum"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/memory"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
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

func TestEventumLiveReviewPortCrashRecoveryAndNonDedupHold(t *testing.T) {
	dir := t.TempDir()
	evDBPath := filepath.Join(dir, "eventum.db")
	rpDir := filepath.Join(dir, "nectere-host")
	obDir := filepath.Join(dir, "ada-obligation")

	host, err := turnloopapi.OpenReviewHost(rpDir)
	if err != nil {
		t.Fatalf("turnloopapi.OpenReviewHost(%q) failed: %v", rpDir, err)
	}
	defer func() { _ = host.Close() }()

	sw, err := host.InitLocalSwarm(t.Context(), "Eventum Live ReviewPort Test", "Verify Eventum receiver over real Nectere ReviewPort")
	if err != nil {
		t.Fatalf("InitLocalSwarm() failed: %v", err)
	}
	slotProj, err := host.CreateRepairableSlot(t.Context(), sw.SwarmID, "task-rp-1", "deliverable-1", "process_crashed")
	if err != nil {
		t.Fatalf("CreateRepairableSlot() failed: %v", err)
	}

	const bearer = "test-review-port-token"
	const principal = "ada-eventum-adapter"
	handler, closeSrv, err := host.NewHTTPHandler(bearer, map[string][]string{principal: {sw.SwarmID}})
	if err != nil {
		t.Fatalf("NewHTTPHandler() failed: %v", err)
	}
	defer closeSrv()

	ts := httptest.NewServer(handler)
	defer ts.Close()

	httpPort, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL:         ts.URL,
		BearerToken:     bearer,
		CallerPrincipal: principal,
		HTTPClient:      ts.Client(),
	})
	if err != nil {
		t.Fatalf("NewHTTPReviewClient() failed: %v", err)
	}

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
