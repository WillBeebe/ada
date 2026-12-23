package nectere_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	adanectere "github.com/WillBeebe/ada/adapters/nectere"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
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
		PermittedEvidence: []string{"nectere-turnloop-outbox", "nectere-review-port"},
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

func TestNectereEndToEndTurnLoopOutboxAndReviewPortHTTPCrashRecovery(t *testing.T) {
	dir := t.TempDir()
	outboxPath := filepath.Join(dir, "turnloop_outbox.db")
	hostDir := filepath.Join(dir, "nectere-host")
	obDir := filepath.Join(dir, "ada-obligation")
	memDir1 := filepath.Join(dir, "ada-memory-1")
	memDir2 := filepath.Join(dir, "ada-memory-2")

	const (
		bearer    = "nectere-local-token"
		principal = "ada-nectere-adapter"
	)

	// Boot Nectere's real swarm.Manager + HTTP /api/review-port/* Watch & Repair Port.
	host, err := turnloopapi.OpenReviewHost(hostDir)
	if err != nil {
		t.Fatalf("turnloopapi.OpenReviewHost(%q) failed: %v", hostDir, err)
	}
	defer func() { _ = host.Close() }()

	sw, err := host.InitLocalSwarm(t.Context(), "Ada Nectere E2E", "Verify real TurnLoop outbox + real ReviewPort")
	if err != nil {
		t.Fatalf("InitLocalSwarm() failed: %v", err)
	}
	swarmID := sw.SwarmID

	slot1Proj, err := host.CreateRepairableSlot(t.Context(), swarmID, "task-verify-1", "deliverable-1", "process_crashed_1")
	if err != nil {
		t.Fatalf("CreateRepairableSlot(task-verify-1) failed: %v", err)
	}
	slot2Proj, err := host.CreateRepairableSlot(t.Context(), swarmID, "task-verify-2", "deliverable-2", "process_crashed_2")
	if err != nil {
		t.Fatalf("CreateRepairableSlot(task-verify-2) failed: %v", err)
	}

	handler, closeSrv, err := host.NewHTTPHandler(bearer, map[string][]string{principal: {swarmID}})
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

	caps, err := httpPort.ReviewCapabilities(t.Context())
	if err != nil || !caps.CanObserve() || !caps.CanRepair() {
		t.Fatalf("ReviewCapabilities() = (%+v, %v), want CanObserve && CanRepair", caps, err)
	}

	scope := mater.Scope{Tenant: "catena", Application: "ada-nectere-e2e", Subject: swarmID, Kind: mater.Obligation}
	manifest := testManifest(scope)
	gate := finalizedGate(t)

	// Phase 1: Interruption AFTER Nectere's real TurnLoop SQLite outbox marks dispatched, BEFORE HTTP ReviewPort call.
	outbox1, err := turnloopapi.OpenOutboxStore(t.Context(), outboxPath)
	if err != nil {
		t.Fatalf("turnloopapi.OpenOutboxStore(%q) phase 1 failed: %v", outboxPath, err)
	}
	if err := outbox1.CommitTurnObservation(t.Context(), turnloopapi.TurnObservation{
		Source:             "driver",
		EventID:            "turn-evt-1",
		SwarmID:            swarmID,
		Runtime:            "leaseworker",
		SessionIncarnation: "inc-1",
		MemberName:         sw.WorkerName,
		MemberRole:         "worker",
		LogicalTurnID:      "turn-1",
		Phase:              "post_turn",
		MonotonicSeq:       1,
		ObservedAt:         time.Now().UTC(),
	}); err != nil {
		t.Fatalf("CommitTurnObservation() failed: %v", err)
	}

	crashBeforePort := errors.New("crash after TurnLoop outbox dispatch before HTTP ReviewPort call")
	rx1, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox:          outbox1,
		ReviewPort:      httpPort,
		DefaultSwarmID:  swarmID,
		CallerPrincipal: principal,
		DefaultCost:     12,
		Faults: &adanectere.Faults{
			AfterOutboxDispatch: func(context.Context, string) error { return crashBeforePort },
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

	p1, err := json.Marshal(adanectere.ActionPayload{
		SwarmID:            swarmID,
		Subject:            &slot1Proj.Subject,
		Slot:               &slot1Proj.Slot,
		ExpectedEpoch:      slot1Proj.Epoch,
		ExpectedAssignment: slot1Proj.CurrentAssignment.AssignmentID,
		ReasonCode:         evnectere.RepairReasonConfirmedTerminalLoss,
		ReasonRef:          "process_crashed_1",
	})
	if err != nil {
		t.Fatalf("json.Marshal(p1) failed: %v", err)
	}
	key1 := mater.RequestKey{Scope: scope, AuthSource: "coordinator", RequestID: "nec-req-1"}
	bind1 := mater.RequestBinding{Destination: "nectere", Conversation: "conv-n1", Purpose: "repair", BodyDigest: "sha256:nreq1"}
	spec1 := ada.IntakeSpec{SlotName: "nec-slot-1", ActionKind: "repair", Payload: string(p1), MaxCost: 20, InputDigest: "sha256:in1"}
	if _, _, err := oh1.Submit(key1, bind1, spec1); err != nil {
		t.Fatalf("Submit(req1) failed: %v", err)
	}
	runErr1 := make(chan error, 1)
	go func() { runErr1 <- oh1.Run(t.Context()) }()
	waitSlots(t, obStore1, 1)

	if _, err := oh1.DispatchPlanned(t.Context(), gate, mater.NewPurposeProof(scope, bind1.Purpose, spec1.InputDigest)); !errors.Is(err, crashBeforePort) {
		t.Fatalf("DispatchPlanned(req1) err = %v, want %v", err, crashBeforePort)
	}
	if err := oh1.Drain(t.Context()); err != nil {
		t.Fatalf("Drain() phase 1 failed: %v", err)
	}
	if err := <-runErr1; err != nil {
		t.Fatalf("Run() phase 1 failed: %v", err)
	}
	if err := outbox1.Close(); err != nil {
		t.Fatalf("outbox1.Close() failed: %v", err)
	}

	// Reopen real TurnLoop outbox + Ada DurableStore: Recover queries real HTTP ReviewPort (404 -> ProvenAbsent) -> RetrySame -> Applied once!
	outbox2, err := turnloopapi.OpenOutboxStore(t.Context(), outboxPath)
	if err != nil {
		t.Fatalf("reopen turnloopapi.OpenOutboxStore(%q) failed: %v", outboxPath, err)
	}
	crashAfterPort := errors.New("crash after HTTP ReviewPort commit before SQLite outbox & Ada settle")
	var failPortPersist bool
	rx2, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox:          outbox2,
		ReviewPort:      httpPort,
		DefaultSwarmID:  swarmID,
		CallerPrincipal: principal,
		DefaultCost:     12,
		Faults: &adanectere.Faults{
			AfterPortBeforePersist: func(context.Context, string) error {
				if failPortPersist {
					return crashAfterPort
				}
				return nil
			},
		},
	})
	if err != nil {
		t.Fatalf("NewReceiver() phase 2 failed: %v", err)
	}
	obStore2, err := ada.OpenDurableStore(obDir, scope, 100)
	if err != nil {
		t.Fatalf("reopen OpenDurableStore(%q) phase 2 failed: %v", obDir, err)
	}
	oh2, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:         obStore2,
		Manifest:      manifest,
		Receiver:      rx2,
		ModelVersion:  "model-v2",
		WorkerFamily:  "family-a",
		WitnessFamily: "family-b",
	})
	if err != nil {
		t.Fatalf("NewObligationHost() phase 2 failed: %v", err)
	}

	runErr2 := make(chan error, 1)
	go func() { runErr2 <- oh2.Run(t.Context()) }()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		slots := obStore2.Slots()
		if len(slots) == 1 && slots[0].Status == ada.SlotApplied {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if slots := obStore2.Slots(); len(slots) != 1 || slots[0].Status != ada.SlotApplied {
		t.Fatalf("phase 1 recovery slots = %+v, want 1 SlotApplied", slots)
	}
	if got := rx2.Executions(obStore2.Slots()[0].OperationID); got != 1 {
		t.Fatalf("rx2.Executions(slot1) = %d, want 1", got)
	}

	// Phase 2: Interruption AFTER real HTTP ReviewPort commits repair, BEFORE TurnLoop outbox & Ada settle.
	failPortPersist = true
	p2, err := json.Marshal(adanectere.ActionPayload{
		SwarmID:            swarmID,
		Subject:            &slot2Proj.Subject,
		Slot:               &slot2Proj.Slot,
		ExpectedEpoch:      slot2Proj.Epoch,
		ExpectedAssignment: slot2Proj.CurrentAssignment.AssignmentID,
		ReasonCode:         evnectere.RepairReasonConfirmedTerminalLoss,
		ReasonRef:          "process_crashed_2",
	})
	if err != nil {
		t.Fatalf("json.Marshal(p2) failed: %v", err)
	}
	key2 := mater.RequestKey{Scope: scope, AuthSource: "coordinator", RequestID: "nec-req-2"}
	bind2 := mater.RequestBinding{Destination: "nectere", Conversation: "conv-n1", Purpose: "repair", BodyDigest: "sha256:nreq2"}
	spec2 := ada.IntakeSpec{SlotName: "nec-slot-2", ActionKind: "repair", Payload: string(p2), MaxCost: 20, InputDigest: "sha256:in2"}
	if _, _, err := oh2.Submit(key2, bind2, spec2); err != nil {
		t.Fatalf("Submit(req2) failed: %v", err)
	}
	waitSlots(t, obStore2, 2)
	if _, err := oh2.DispatchPlanned(t.Context(), gate, mater.NewPurposeProof(scope, bind2.Purpose, spec2.InputDigest)); !errors.Is(err, crashAfterPort) {
		t.Fatalf("DispatchPlanned(req2) err = %v, want %v", err, crashAfterPort)
	}
	if err := oh2.Drain(t.Context()); err != nil {
		t.Fatalf("Drain() phase 2 failed: %v", err)
	}
	if err := <-runErr2; err != nil {
		t.Fatalf("Run() phase 2 failed: %v", err)
	}
	if err := outbox2.Close(); err != nil {
		t.Fatalf("outbox2.Close() failed: %v", err)
	}

	// Phase 3: Reopen after AfterPortBeforePersist crash -> HTTP LookupRepair finds Applied -> settles with 0 duplicate executions!
	outbox3, err := turnloopapi.OpenOutboxStore(t.Context(), outboxPath)
	if err != nil {
		t.Fatalf("reopen turnloopapi.OpenOutboxStore(%q) phase 3 failed: %v", outboxPath, err)
	}
	defer func() { _ = outbox3.Close() }()
	rx3, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox:          outbox3,
		ReviewPort:      httpPort,
		DefaultSwarmID:  swarmID,
		CallerPrincipal: principal,
		DefaultCost:     12,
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
		t.Fatalf("rx3.Executions(slot2) = %d, want 0 (reconciled via HTTP LookupRepair without duplicate send)", got)
	}
	if got, want := obStore3.Budget().Spent(), int64(24); got != want {
		t.Fatalf("Budget().Spent() = %d, want %d", got, want)
	}

	// Verify Nectere's real TurnLoop SQLite outbox reconciled action 2 via exact composite PK (decision_id, action_id)
	// and settled both decisions using Nectere's native DecisionSettled vocabulary.
	act2, ok, err := outbox3.LookupAction(t.Context(), adanectere.DecisionIDForOperation(slots[1].OperationID), slots[1].OperationID)
	if err != nil || !ok || act2.Status != turnloopapi.OutboxApplied {
		t.Fatalf("outbox3.LookupAction(slot2) = (%+v, %v, %v), want applied", act2, ok, err)
	}
	decisions, err := outbox3.LoadDecisions(t.Context(), swarmID)
	if err != nil || len(decisions) != 2 || decisions[0].Status != turnloopapi.DecisionSettled || decisions[1].Status != turnloopapi.DecisionSettled {
		t.Fatalf("outbox3.LoadDecisions() = (%+v, %v), want 2 DecisionSettled", decisions, err)
	}

	// Phase 4: Real mater/memory.PagedSource rebuild over real TurnLoop SQLite Outbox + live Nectere HTTP ReviewPort.
	aud := ada.Audience{
		Tenant:       "catena",
		Subject:      swarmID,
		Principal:    "coordinator",
		Conversation: "conv-n1",
		Purpose:      "repair",
		Task:         "audit-n1",
	}
	src, err := adanectere.NewPagedSource(adanectere.PagedSourceConfig{
		Outbox:     outbox3,
		ReviewPort: httpPort,
		SwarmID:    swarmID,
		Principal:  principal,
		Audience:   aud,
	})
	if err != nil {
		t.Fatalf("NewPagedSource() failed: %v", err)
	}
	entry := memory.SourceEntry{
		SourceID:  "nectere-turnloop",
		Placement: "local-sqlite",
		Lineage:   "lin-nectere-" + swarmID,
		Role:      memory.RolePrimary,
		Writer:    "nectere",
		Required:  true,
	}
	now := time.Date(2026, 12, 23, 15, 10, 0, 0, time.UTC)
	memManifest := memory.SourceManifest{
		ManifestID:     "nectere-mem-v1",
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
	// 2 actions + 2 decisions + 1 observation + 4 real review_port_slots (2 witnesses x 2 tasks) = 9 records.
	if gen1.Report.Indexed < 7 || gen1.Report.Quarantined != 0 {
		t.Fatalf("gen1.Report = %+v, want Indexed >= 7 and Quarantined == 0", gen1.Report)
	}

	// Rebuild from OutboxPath + live HTTPReviewClient into fresh FileStore -> identical LogicalDigest.
	pathSrc, err := adanectere.NewPagedSource(adanectere.PagedSourceConfig{
		OutboxPath: outboxPath,
		ReviewPort: httpPort,
		SwarmID:    swarmID,
		Principal:  principal,
		Audience:   aud,
	})
	if err != nil {
		t.Fatalf("NewPagedSource(OutboxPath) failed: %v", err)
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
		Checkpoint: "nec-ledger-1",
		OpenDuty:   "audit-n1",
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
	missingSrc, err := adanectere.NewPagedSource(adanectere.PagedSourceConfig{
		OutboxPath: filepath.Join(dir, "missing-outbox.db"),
		SwarmID:    swarmID,
		Audience:   aud,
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

func TestNectereNonDedupUncertainHoldsAndUnauthorizedPortFailsClosed(t *testing.T) {
	dir := t.TempDir()
	outbox, err := turnloopapi.OpenOutboxStore(t.Context(), filepath.Join(dir, "outbox.db"))
	if err != nil {
		t.Fatalf("turnloopapi.OpenOutboxStore() failed: %v", err)
	}
	defer func() { _ = outbox.Close() }()

	scope := mater.Scope{Tenant: "catena", Application: "ada-nectere-hold", Subject: "swm-hold", Kind: mater.Obligation}
	manifest := testManifest(scope)
	obStore, err := ada.OpenDurableStore(filepath.Join(dir, "ada-hold"), scope, 50)
	if err != nil {
		t.Fatalf("OpenDurableStore() failed: %v", err)
	}

	crashErr := errors.New("interrupted after outbox dispatch")
	rx, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox:              outbox,
		DefaultSwarmID:      "swm-hold",
		DisableDurableDedup: true,
		Faults: &adanectere.Faults{
			AfterOutboxDispatch: func(context.Context, string) error { return crashErr },
		},
	})
	if err != nil {
		t.Fatalf("NewReceiver() failed: %v", err)
	}
	oh, err := ada.NewObligationHost(ada.ObligationConfig{Store: obStore, Manifest: manifest, Receiver: rx})
	if err != nil {
		t.Fatalf("NewObligationHost() failed: %v", err)
	}
	key := mater.RequestKey{Scope: scope, AuthSource: "coordinator", RequestID: "hold-1"}
	bind := mater.RequestBinding{Destination: "nectere", Conversation: "c1", Purpose: "repair", BodyDigest: "sha256:bh1"}
	spec := ada.IntakeSpec{SlotName: "s1", ActionKind: "repair", Payload: "p1", MaxCost: 30, InputDigest: "sha256:ih1"}
	if _, _, err := oh.Submit(key, bind, spec); err != nil {
		t.Fatalf("Submit() failed: %v", err)
	}
	runErr := make(chan error, 1)
	go func() { runErr <- oh.Run(t.Context()) }()
	waitSlots(t, obStore, 1)
	if _, err := oh.DispatchPlanned(t.Context(), finalizedGate(t), mater.NewPurposeProof(scope, bind.Purpose, spec.InputDigest)); !errors.Is(err, crashErr) {
		t.Fatalf("DispatchPlanned() err = %v, want %v", err, crashErr)
	}
	if err := oh.Drain(t.Context()); err != nil {
		t.Fatalf("Drain() failed: %v", err)
	}
	if err := <-runErr; err != nil {
		t.Fatalf("Run() failed: %v", err)
	}

	outcomes, err := oh.ReconcileSending(t.Context(), true)
	if err != nil {
		t.Fatalf("ReconcileSending() failed: %v", err)
	}
	if len(outcomes) != 1 || outcomes[0].Lookup != effect.Uncertain || outcomes[0].Disposition != effect.Hold || outcomes[0].Status != ada.SlotHeld {
		t.Fatalf("ReconcileSending() = %+v, want Uncertain/Hold/SlotHeld", outcomes)
	}
	if got := obStore.Budget().Held(); got != 30 {
		t.Fatalf("Budget().Held() = %d, want 30", got)
	}

	// Verify unauthorized HTTPReviewClient fails closed against Nectere's real HTTP server.
	host, err := turnloopapi.OpenReviewHost(filepath.Join(dir, "nectere-auth-host"))
	if err != nil {
		t.Fatalf("turnloopapi.OpenReviewHost() failed: %v", err)
	}
	defer func() { _ = host.Close() }()
	sw, err := host.InitLocalSwarm(t.Context(), "Auth Test", "Verify fail-closed bearer and principal checks")
	if err != nil {
		t.Fatalf("InitLocalSwarm() failed: %v", err)
	}
	handler, closeSrv, err := host.NewHTTPHandler("expected-secret", map[string][]string{"allowed-caller": {sw.SwarmID}})
	if err != nil {
		t.Fatalf("NewHTTPHandler() failed: %v", err)
	}
	defer closeSrv()
	ts := httptest.NewServer(handler)
	defer ts.Close()

	badClient, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL:         ts.URL,
		BearerToken:     "wrong-secret",
		CallerPrincipal: "allowed-caller",
		HTTPClient:      ts.Client(),
	})
	if err != nil {
		t.Fatalf("NewHTTPReviewClient() failed: %v", err)
	}
	if _, err := badClient.ReviewCapabilities(t.Context()); err == nil {
		t.Errorf("badClient.ReviewCapabilities() = nil error, want unauthorized error")
	}
}
