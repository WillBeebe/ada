package ada

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/contracttest"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/memory"
)

type adaProjVal struct {
	pin         string
	value       string
	unavailable bool
}

type adaProjectionAdapter struct {
	*View[adaProjVal]
}

func (a *adaProjectionAdapter) Current() (string, string, bool, bool) {
	v, ok := a.View.Current()
	return v.pin, v.value, v.unavailable, ok
}

func newAdaProjectionView(t *testing.T, hooks contracttest.ProjectionHooks) contracttest.ProjectionView {
	t.Helper()
	scope := mater.Scope{Tenant: "ada-conformance", Application: "ada-view", Subject: "projection", Kind: mater.Projection}
	var pass atomic.Int32
	load := func(_ context.Context, pin string, _ mater.Limits) (adaProjVal, int, error) {
		val, ok := hooks.ValidPins[pin]
		damaged := hooks.DamagedPins[pin]
		return adaProjVal{pin: pin, value: val, unavailable: damaged || !ok}, len(pin) + len(val), nil
	}
	decide := func(in adaProjVal) (adaProjVal, error) {
		p := int(pass.Add(1))
		if hooks.OnCompute != nil {
			hooks.OnCompute(in.pin, p)
		}
		if p == 1 {
			if hooks.PassOneReady != nil {
				select {
				case hooks.PassOneReady <- struct{}{}:
				default:
				}
			}
			if hooks.BlockPassOne != nil {
				<-hooks.BlockPassOne
			}
		}
		if in.unavailable {
			return adaProjVal{pin: in.pin, unavailable: true}, nil
		}
		return in, nil
	}
	v, err := newView(scope, hooks.Limits, load, decide)
	if err != nil {
		t.Fatalf("newAdaProjectionView: %v", err)
	}
	return &adaProjectionAdapter{View: v}
}

func TestAdaMaterConformance53Checks(t *testing.T) {
	// 3 Compatibility checks (C01-C03)
	t.Run("Compatibility", func(t *testing.T) {
		contracttest.Compatibility(t)
	})
	// 20 Recovery checks (R01-R20)
	t.Run("Recovery", func(t *testing.T) {
		contracttest.Recovery(t, ClassifyObligationRecovery)
	})
	// 4 Projection checks (P01-P04) against real ada.View
	t.Run("Projections", func(t *testing.T) {
		contracttest.Projections(t, contracttest.ProjectionHarness{
			NewView: newAdaProjectionView,
		})
	})
	// 12 Operation checks (O01-O12)
	t.Run("Operations", func(t *testing.T) {
		contracttest.Operations(t, contracttest.OperationHarness{})
	})
	// 14 Memory checks (M01-M14) against ada.MemoryHost (in-memory Store)
	t.Run("Memory_InMemory", func(t *testing.T) {
		contracttest.Memory(t, contracttest.MemoryHarness{
			OpenEngine: func(t *testing.T, tenant, subject string) memory.Engine {
				t.Helper()
				mh, err := NewMemoryHost(tenant, subject)
				if err != nil {
					t.Fatalf("NewMemoryHost: %v", err)
				}
				return mh.Engine()
			},
		})
	})
	// 14 Memory checks (M01-M14) against ada.MemoryHost (atomic disk FileStore + reopen)
	t.Run("Memory_FileStore", func(t *testing.T) {
		roots := make(map[memory.Engine]string)
		var mu sync.Mutex
		contracttest.Memory(t, contracttest.MemoryHarness{
			OpenEngine: func(t *testing.T, tenant, subject string) memory.Engine {
				t.Helper()
				root := t.TempDir()
				mh, err := OpenMemoryHost(root, tenant, subject)
				if err != nil {
					t.Fatalf("OpenMemoryHost: %v", err)
				}
				mu.Lock()
				roots[mh.Engine()] = root
				mu.Unlock()
				return mh.Engine()
			},
			ReopenEngine: func(t *testing.T, existing memory.Engine) memory.Engine {
				t.Helper()
				mu.Lock()
				root := roots[existing]
				mu.Unlock()
				tenant, subject := existing.Identity()
				mh, err := OpenMemoryHost(root, tenant, subject)
				if err != nil {
					t.Fatalf("reopen MemoryHost: %v", err)
				}
				return mh.Engine()
			},
		})
	})
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestAdaMemoryHostReadingRevocationAndPersistence(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	host, err := OpenMemoryHost(dir, "demo", "ada")
	if err != nil {
		t.Fatalf("OpenMemoryHost: %v", err)
	}
	aud, gen, err := SeedDemoReleaseMemory(ctx, host, true)
	if err != nil {
		t.Fatalf("SeedDemoReleaseMemory: %v", err)
	}

	view, err := host.NewReadingView(aud, limits)
	if err != nil {
		t.Fatalf("NewReadingView: %v", err)
	}
	runErr := make(chan error, 1)
	go func() { runErr <- view.Run(ctx) }()
	view.Approve(gen.Pin)
	waitForCondition(t, 2*time.Second, "memory reading published", func() bool {
		r, ok := view.Current()
		return ok && r.Build == 18 && r.Acceptance == "confirmed" && r.Review == "unknown"
	})

	// Instant revocation purges both the memory engine and attached View[Reading] before refresh.
	if err := host.Revoke(memory.Revocation{
		ID: "rev-demo", Tenant: "demo", Subject: "ada", SourceID: "release-journal",
	}); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if _, ok := view.Current(); ok {
		t.Fatal("attached reading view was not synchronously invalidated on Revoke")
	}
	if err := view.Drain(ctx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if err := <-runErr; err != nil {
		t.Fatalf("Run: %v", err)
	}

	// Reopen FileStore from disk and verify generation & revocation persisted.
	reopened, err := OpenMemoryHost(dir, "demo", "ada")
	if err != nil {
		t.Fatalf("reopen OpenMemoryHost: %v", err)
	}
	if len(reopened.Engine().Revocations()) != 1 {
		t.Fatalf("expected persisted revocation after reopen, got %+v", reopened.Engine().Revocations())
	}
}

func testObligationManifest(scope mater.Scope) mater.ProfileManifest {
	return mater.ProfileManifest{
		Scope:             scope,
		ProfileVersion:    "ada-obligation/v1",
		InputSchema:       "ada.intake/v1",
		OutputSchema:      "ada.proposal/v1",
		Limits:            mater.Limits{MaxItems: 8, MaxBytes: 16384, PassTimeout: 2 * time.Second, Reconcile: time.Hour, Yield: 2 * time.Millisecond, StaleRetries: 2},
		PermittedEvidence: []string{"intake-log", "receiver-receipt"},
		AllowedRights:     []string{"plan", "dispatch", "reconcile"},
		Specialists:       []mater.SpecialistSpec{{Name: "reviewer-a", Version: "1.0", Purpose: "audit", OutputSchema: "verdict/v1", MaxCost: 50}},
	}
}

func TestAdaObligationCrashRecoveryModelSwapAndPolicies(t *testing.T) {
	ctx := context.Background()
	stateDir := t.TempDir()
	obScope := mater.Scope{Tenant: "demo", Application: "ada-obligation", Subject: "seat-a", Kind: mater.Obligation}
	manifest := testObligationManifest(obScope)

	// 1. Open durable disk store, verify intake dedup + conflict detection.
	store1, err := OpenDurableStore(stateDir, obScope, 100)
	if err != nil {
		t.Fatalf("OpenDurableStore: %v", err)
	}
	rx := NewMemoryReceiver(false, 20)

	// Inject crash AFTER Receiver.Send succeeded and BEFORE store settled the slot.
	var crashedOpID string
	host1, err := NewObligationHost(ObligationConfig{
		Store:          store1,
		Manifest:       manifest,
		Receiver:       rx,
		ModelVersion:   "model-alpha-v1",
		WorkerFamily:   "family-a",
		WitnessFamily:  "family-b",
		AdmittedRights: []string{"plan", "dispatch"},
		Faults: &ObligationFaults{
			AfterSendBeforeSettle: func(opID string, _ DeliveryReceipt) error {
				crashedOpID = opID
				return errors.New("simulated crash after receiver applied, before settle")
			},
		},
	})
	if err != nil {
		t.Fatalf("NewObligationHost: %v", err)
	}

	reqKey := mater.RequestKey{Scope: obScope, AuthSource: "peer-a", RequestID: "req-100"}
	reqBind := mater.RequestBinding{Destination: "reviewer", Conversation: "release", Purpose: "request-review", BodyDigest: "sha256:build18"}
	reqSpec := IntakeSpec{SlotName: "review-slot", ActionKind: "commission", Payload: "build-18", MaxCost: 30, InputDigest: "sha256:in-18"}

	v1, rec1, err := host1.Submit(reqKey, reqBind, reqSpec)
	if err != nil || v1 != mater.ReplayNew || rec1.ReceiptID == "" {
		t.Fatalf("first submit: verdict=%q err=%v", v1, err)
	}
	// Identical replay returns prior receipt without duplicating intake.
	v2, rec2, err := host1.Submit(reqKey, reqBind, reqSpec)
	if err != nil || v2 != mater.ReplayIdentical || rec2.ReceiptID != rec1.ReceiptID {
		t.Fatalf("identical replay: verdict=%q rec=%+v err=%v", v2, rec2, err)
	}
	// Conflicting binding for same RequestKey fails closed.
	badBind := reqBind
	badBind.BodyDigest = "sha256:tampered"
	if v3, _, err := host1.Submit(reqKey, badBind, reqSpec); !errors.Is(err, ErrIntakeConflict) || v3 != mater.ReplayConflict {
		t.Fatalf("conflicting replay: verdict=%q err=%v", v3, err)
	}

	// Run Mater loop to commit Decision + planned OutboxSlot atomically.
	runErr1 := make(chan error, 1)
	go func() { runErr1 <- host1.Run(ctx) }()
	waitForCondition(t, 2*time.Second, "slot planned", func() bool {
		return len(store1.Slots()) == 1
	})

	// WindowGate preview-only must refuse DispatchPlanned.
	gate, err := mater.NewWindowGate("audio", "frames")
	if err != nil {
		t.Fatal(err)
	}
	_ = gate.RecordPreview("audio")
	_ = gate.RecordFinal("frames")
	goodProof := mater.NewPurposeProof(obScope, reqBind.Purpose, reqSpec.InputDigest)
	if _, err := host1.DispatchPlanned(ctx, gate, goodProof); !errors.Is(err, mater.ErrWindowIncomplete) {
		t.Fatalf("preview-only WindowGate allowed dispatch: %v", err)
	}

	// Wrong PurposeProof must refuse DispatchPlanned even when WindowGate is final.
	_ = gate.RecordFinal("audio")
	wrongProof := mater.NewPurposeProof(obScope, "wrong-purpose", reqSpec.InputDigest)
	if _, err := host1.DispatchPlanned(ctx, gate, wrongProof); !errors.Is(err, mater.ErrPurposeMismatch) {
		t.Fatalf("wrong purpose allowed dispatch: %v", err)
	}

	// Correct WindowGate + PurposeProof hits injected crash AFTER Receiver.Send, BEFORE settle!
	if _, err := host1.DispatchPlanned(ctx, gate, goodProof); err == nil {
		t.Fatal("expected injected post-send crash error")
	}
	if crashedOpID == "" || rx.SendCount(crashedOpID) != 1 {
		t.Fatalf("expected 1 send before crash: op=%q count=%d", crashedOpID, rx.SendCount(crashedOpID))
	}
	if store1.Budget().Held() != 30 || store1.Budget().Available() != 70 {
		t.Fatalf("expected budget hold preserved across crash: held=%d avail=%d", store1.Budget().Held(), store1.Budget().Available())
	}

	// Verify profile update narrows rights and never widens admitted grants.
	widerManifest := manifest
	widerManifest.AllowedRights = []string{"plan", "admin"}
	if err := host1.UpdateProfile(widerManifest); err != nil {
		t.Fatalf("UpdateProfile: %v", err)
	}
	if got := host1.ActiveGrants(); !slices.Equal(got, []string{"plan"}) {
		t.Fatalf("ActiveGrants=%v, want [plan] (revoked dispatch, did not widen admin)", got)
	}

	// Stage a cross-store checkpoint bridge and verify repair policy.
	if err := store1.StageCheckpointBridge("intent-cp-1", "head-1"); err != nil {
		t.Fatalf("StageCheckpointBridge: %v", err)
	}
	if err := store1.RepairCheckpoint("head-0", "intent-cp-1"); !errors.Is(err, mater.ErrExtensionNotApplied) {
		t.Fatalf("unapplied checkpoint repair err=%v", err)
	}
	if err := store1.RepairCheckpoint("head-1", "intent-cp-1"); err != nil {
		t.Fatalf("valid checkpoint repair err=%v", err)
	}
	if store1.CheckpointHead() != "head-1" {
		t.Fatalf("checkpoint head=%q, want head-1", store1.CheckpointHead())
	}

	if err := host1.Drain(ctx); err != nil {
		t.Fatalf("host1 Drain: %v", err)
	}
	if err := <-runErr1; err != nil {
		t.Fatalf("host1 Run: %v", err)
	}

	// 2. Restart from disk with a DIFFERENT model ("model-beta-v2") -> proves
	// model-swap continuity, disk rehydration of BudgetLedger holds, and
	// automatic mater/effect.Recover reconciliation in Recover() with 0 duplicate sends!
	store2, err := OpenDurableStore(stateDir, obScope, 100)
	if err != nil {
		t.Fatalf("reopen DurableStore: %v", err)
	}
	if store2.Budget().Held() != 30 || store2.Budget().Available() != 70 {
		t.Fatalf("rehydrated budget mismatch: held=%d avail=%d", store2.Budget().Held(), store2.Budget().Available())
	}
	host2, err := NewObligationHost(ObligationConfig{
		Store:         store2,
		Manifest:      manifest,
		Receiver:      rx,
		ModelVersion:  "model-beta-v2",
		WorkerFamily:  "family-a",
		WitnessFamily: "family-b",
	})
	if err != nil {
		t.Fatalf("reopen NewObligationHost: %v", err)
	}
	runErr2 := make(chan error, 1)
	go func() { runErr2 <- host2.Run(ctx) }()
	waitForCondition(t, 2*time.Second, "host2 recovered & settled", func() bool {
		return host2.State() == mater.StateReady
	})
	if err := host2.Drain(ctx); err != nil {
		t.Fatalf("host2 Drain: %v", err)
	}
	if err := <-runErr2; err != nil {
		t.Fatalf("host2 Run: %v", err)
	}

	// Original OperationID reconciled as SlotApplied via effect.Recover(Applied) with 0 duplicate sends!
	if got := rx.SendCount(crashedOpID); got != 1 {
		t.Fatalf("send count after model-swap recovery=%d, want 1", got)
	}
	slots := store2.Slots()
	if len(slots) != 1 || slots[0].OperationID != crashedOpID || slots[0].Status != SlotApplied || slots[0].ModelVersion != "model-alpha-v1" || slots[0].LastDisposition != effect.RecordApplied {
		t.Fatalf("unexpected reconciled slot after model swap: %+v", slots)
	}
	if rec := host2.LastReconcile(); len(rec) != 1 || rec[0].Comparison != nil {
		t.Fatalf("expected direct effect.Recover without shadow comparison when Shadow is nil, got %+v", rec)
	}
	if store2.Budget().Held() != 0 || store2.Budget().Spent() != 20 || store2.Budget().Available() != 80 {
		t.Fatalf("post-reconcile budget mismatch: held=%d spent=%d avail=%d", store2.Budget().Held(), store2.Budget().Spent(), store2.Budget().Available())
	}
	if store2.Fence().OwnerEpoch != 2 {
		t.Fatalf("expected monotone OwnerEpoch=2 across restart, got %d", store2.Fence().OwnerEpoch)
	}

	// Witness separation rejects same family.
	if _, err := NewObligationHost(ObligationConfig{
		Store: store2, Manifest: manifest, WorkerFamily: "family-a", WitnessFamily: "Family-A",
	}); !errors.Is(err, mater.ErrWitnessSeparation) {
		t.Fatalf("same-family witness accepted: %v", err)
	}

	// Uncertain lookup without durable dedup holds slot and preserves budget hold (never blindly retries).
	store3, err := OpenDurableStore("", obScope, 100)
	if err != nil {
		t.Fatal(err)
	}
	rxUncertain := NewMemoryReceiver(false, 25)
	host3, err := NewObligationHost(ObligationConfig{
		Store: store3, Manifest: manifest, Receiver: rxUncertain, WorkerFamily: "family-a", WitnessFamily: "family-b",
		Faults: &ObligationFaults{
			AfterMarkSending: func(string) error { return errors.New("crash after mark sending") },
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, _, _ = host3.Submit(reqKey, reqBind, reqSpec)
	runErr3 := make(chan error, 1)
	go func() { runErr3 <- host3.Run(ctx) }()
	waitForCondition(t, 2*time.Second, "store3 planned", func() bool { return len(store3.Slots()) == 1 })
	if _, err := host3.DispatchPlanned(ctx, gate, goodProof); err == nil {
		t.Fatal("expected crash after mark sending")
	}
	rxUncertain.SetLookupError(errors.New("receiver lookup unreachable"))
	outcomes, err := host3.ReconcileSending(ctx, true)
	if err != nil || len(outcomes) != 1 || outcomes[0].Disposition != effect.Hold || outcomes[0].Status != SlotHeld {
		t.Fatalf("uncertain reconcile=%+v err=%v", outcomes, err)
	}
	if store3.Budget().Held() != 30 {
		t.Fatalf("uncertain hold released budget prematurely: held=%d", store3.Budget().Held())
	}
	if err := host3.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-runErr3; err != nil {
		t.Fatal(err)
	}
}

func TestAdaObligationGen2HardeningRegressions(t *testing.T) {
	ctx := context.Background()
	obScope := mater.Scope{Tenant: "demo", Application: "ada-regressions", Subject: "seat-b", Kind: mater.Obligation}
	manifest := testObligationManifest(obScope)

	t.Run("batched_same_slotname_no_silent_drop_and_collision_fail_closed", func(t *testing.T) {
		store, err := OpenDurableStore("", obScope, 200)
		if err != nil {
			t.Fatal(err)
		}
		rx := NewMemoryReceiver(true, 10)
		oh, err := NewObligationHost(ObligationConfig{
			Store: store, Manifest: manifest, Receiver: rx, WorkerFamily: "family-a", WitnessFamily: "family-b",
		})
		if err != nil {
			t.Fatal(err)
		}

		// Two distinct requests with IDENTICAL logical SlotName batched in one pass.
		k1 := mater.RequestKey{Scope: obScope, AuthSource: "peer-a", RequestID: "batch-1"}
		b1 := mater.RequestBinding{Destination: "reviewer", Conversation: "release", Purpose: "audit", BodyDigest: "sha256:b1"}
		s1 := IntakeSpec{SlotName: "review-slot", ActionKind: "commission", Payload: "p1", MaxCost: 20, InputDigest: "sha256:in1"}

		k2 := mater.RequestKey{Scope: obScope, AuthSource: "peer-a", RequestID: "batch-2"}
		b2 := mater.RequestBinding{Destination: "reviewer", Conversation: "release", Purpose: "audit", BodyDigest: "sha256:b2"}
		s2 := IntakeSpec{SlotName: "review-slot", ActionKind: "commission", Payload: "p2", MaxCost: 20, InputDigest: "sha256:in2"}

		if _, _, err := oh.Submit(k1, b1, s1); err != nil {
			t.Fatal(err)
		}
		if _, _, err := oh.Submit(k2, b2, s2); err != nil {
			t.Fatal(err)
		}

		runErr := make(chan error, 1)
		go func() { runErr <- oh.Run(ctx) }()
		waitForCondition(t, 2*time.Second, "both batched slots committed", func() bool {
			return len(store.Slots()) == 2
		})
		if err := oh.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		if err := <-runErr; err != nil {
			t.Fatal(err)
		}

		slots := store.Slots()
		if len(slots) != 2 || slots[0].OperationID == slots[1].OperationID || slots[0].SlotName == slots[1].SlotName {
			t.Fatalf("expected 2 distinct slots for batched same SlotName, got %+v", slots)
		}

		// Direct CommitDecisionAndSlots with two colliding SlotNames must fail closed without advancing state.
		owner, err := store.BeginOwnership(obScope)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = store.EndOwnership(owner) }()
		fenceBefore := store.Fence()
		guard := mater.Guard{Owner: owner, Revision: fenceBefore.Revision, Trigger: "collide", Version: "v1", Step: 99}
		colliding := DecisionProposal{
			ModelVersion:   "m1",
			TaskGeneration: fenceBefore.TaskGeneration,
			CursorAfter:    99,
			Slots: []OutboxSlot{
				{SlotName: "dup-slot", MaxCost: 5},
				{SlotName: "dup-slot", MaxCost: 5},
			},
		}
		if _, err := store.CommitDecisionAndSlots(guard, fenceBefore.TaskGeneration, colliding); !errors.Is(err, ErrDuplicateSlot) {
			t.Fatalf("colliding slots err=%v, want ErrDuplicateSlot", err)
		}
		if store.Fence().Revision != fenceBefore.Revision || len(store.Slots()) != 2 {
			t.Fatalf("colliding commit mutated store state: fence=%+v slots=%d", store.Fence(), len(store.Slots()))
		}
	})

	t.Run("stale_task_generation_fence_rejected_then_retried", func(t *testing.T) {
		store, err := OpenDurableStore("", obScope, 100)
		if err != nil {
			t.Fatal(err)
		}
		var commitCalls atomic.Int32
		oh, err := NewObligationHost(ObligationConfig{
			Store:         store,
			Manifest:      manifest,
			Receiver:      NewMemoryReceiver(true, 10),
			WorkerFamily:  "family-a",
			WitnessFamily: "family-b",
			Faults: &ObligationFaults{
				BeforeCommit: func(_ mater.Guard) error {
					if commitCalls.Add(1) == 1 {
						// Advance TaskGeneration AFTER Next captured TaskGeneration=1, BEFORE Commit.
						return store.SetTaskGeneration(2)
					}
					return nil
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		k := mater.RequestKey{Scope: obScope, AuthSource: "peer-a", RequestID: "tg-1"}
		b := mater.RequestBinding{Destination: "reviewer", Conversation: "release", Purpose: "audit", BodyDigest: "sha256:tg"}
		sp := IntakeSpec{SlotName: "tg-slot", ActionKind: "commission", Payload: "p", MaxCost: 15, InputDigest: "sha256:in-tg"}
		if _, _, err := oh.Submit(k, b, sp); err != nil {
			t.Fatal(err)
		}

		runErr := make(chan error, 1)
		go func() { runErr <- oh.Run(ctx) }()
		waitForCondition(t, 2*time.Second, "retried commit after stale TaskGeneration", func() bool {
			return len(store.Slots()) == 1 && commitCalls.Load() >= 2
		})
		if err := oh.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		if err := <-runErr; err != nil {
			t.Fatal(err)
		}
		if got := commitCalls.Load(); got < 2 {
			t.Fatalf("expected stale first commit + fresh retry (>=2 calls), got %d", got)
		}
		if len(store.Decisions()) != 1 || store.Fence().TaskGeneration != 2 {
			t.Fatalf("unexpected post-retry state: decisions=%d fence=%+v", len(store.Decisions()), store.Fence())
		}
	})

	t.Run("nil_window_gate_and_revoked_dispatch_grant_fail_closed", func(t *testing.T) {
		store, err := OpenDurableStore("", obScope, 100)
		if err != nil {
			t.Fatal(err)
		}
		rx := NewMemoryReceiver(true, 10)
		oh, err := NewObligationHost(ObligationConfig{
			Store:          store,
			Manifest:       manifest,
			Receiver:       rx,
			WorkerFamily:   "family-a",
			WitnessFamily:  "family-b",
			AdmittedRights: []string{"plan", "dispatch"},
		})
		if err != nil {
			t.Fatal(err)
		}
		k := mater.RequestKey{Scope: obScope, AuthSource: "peer-a", RequestID: "gate-1"}
		b := mater.RequestBinding{Destination: "reviewer", Conversation: "release", Purpose: "audit", BodyDigest: "sha256:g1"}
		sp := IntakeSpec{SlotName: "gate-slot", ActionKind: "commission", Payload: "p", MaxCost: 15, InputDigest: "sha256:in-g1"}
		if _, _, err := oh.Submit(k, b, sp); err != nil {
			t.Fatal(err)
		}
		runErr := make(chan error, 1)
		go func() { runErr <- oh.Run(ctx) }()
		waitForCondition(t, 2*time.Second, "slot planned for gate check", func() bool {
			return len(store.Slots()) == 1
		})
		proof := mater.NewPurposeProof(obScope, b.Purpose, sp.InputDigest)

		// 1. nil WindowGate must fail closed with ErrWindowIncomplete.
		if _, err := oh.DispatchPlanned(ctx, nil, proof); !errors.Is(err, mater.ErrWindowIncomplete) {
			t.Fatalf("nil WindowGate err=%v, want ErrWindowIncomplete", err)
		}

		// 2. Revoking "dispatch" via UpdateProfile must fail closed with ErrGrantRevoked even with a final gate.
		gate, err := mater.NewWindowGate("evidence")
		if err != nil {
			t.Fatal(err)
		}
		_ = gate.RecordFinal("evidence")
		revokedManifest := manifest
		revokedManifest.AllowedRights = []string{"plan"}
		if err := oh.UpdateProfile(revokedManifest); err != nil {
			t.Fatal(err)
		}
		if _, err := oh.DispatchPlanned(ctx, gate, proof); !errors.Is(err, ErrGrantRevoked) {
			t.Fatalf("revoked dispatch grant err=%v, want ErrGrantRevoked", err)
		}
		if slots := store.Slots(); slots[0].Status != SlotPlanned || rx.SendCount(slots[0].OperationID) != 0 {
			t.Fatalf("dispatched despite revoked grant: %+v", slots)
		}

		if err := oh.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		if err := <-runErr; err != nil {
			t.Fatal(err)
		}
	})

	t.Run("settle_and_hold_rollback_on_disk_persist_error", func(t *testing.T) {
		dir := t.TempDir()
		store, err := OpenDurableStore(dir, obScope, 100)
		if err != nil {
			t.Fatal(err)
		}
		owner, err := store.BeginOwnership(obScope)
		if err != nil {
			t.Fatal(err)
		}
		fence := store.Fence()
		guard := mater.Guard{Owner: owner, Revision: fence.Revision, Trigger: "rb-1", Version: "v1", Step: 1}
		if _, err := store.CommitDecisionAndSlots(guard, fence.TaskGeneration, DecisionProposal{
			ModelVersion:   "m1",
			TaskGeneration: fence.TaskGeneration,
			CursorAfter:    1,
			Slots:          []OutboxSlot{{SlotName: "rb-slot#0", MaxCost: 30}},
		}); err != nil {
			t.Fatal(err)
		}
		opID := store.Slots()[0].OperationID
		if _, err := store.MarkSlotSending(opID, store.Fence()); err != nil {
			t.Fatal(err)
		}

		// Make state dir read-only so atomic temp file creation fails cleanly.
		if err := os.Chmod(dir, 0o500); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = os.Chmod(dir, 0o755) }()

		if _, err := store.SettleSlot(opID, SlotApplied, 20, "rcpt-fail", effect.RecordApplied); err == nil {
			t.Skip("filesystem ignored chmod 0500 (e.g. root user)")
		}
		if store.Budget().Held() != 30 || store.Budget().Spent() != 0 || store.Budget().Available() != 70 || store.Slots()[0].Status != SlotSending {
			t.Fatalf("SettleSlot failed to roll back budget/slot: held=%d spent=%d avail=%d status=%q",
				store.Budget().Held(), store.Budget().Spent(), store.Budget().Available(), store.Slots()[0].Status)
		}
		if _, err := store.HoldSlot(opID, true, effect.Hold); err == nil {
			t.Fatal("expected HoldSlot persist failure on read-only dir")
		}
		if store.Budget().Held() != 30 || store.Budget().Available() != 70 || store.Slots()[0].Status != SlotSending {
			t.Fatalf("HoldSlot failed to roll back budget/slot: held=%d avail=%d status=%q",
				store.Budget().Held(), store.Budget().Available(), store.Slots()[0].Status)
		}
		_ = os.Chmod(dir, 0o755)
		_ = store.EndOwnership(owner)
	})

	t.Run("shadow_recorder_and_budget_snapshot_restore_fail_closed", func(t *testing.T) {
		// 1. Configured ShadowRecorder records real HostClassifier agreement and fails closed on disagreement.
		store, err := OpenDurableStore("", obScope, 100)
		if err != nil {
			t.Fatal(err)
		}
		rx := NewMemoryReceiver(false, 15)
		shadow := effect.NewShadowRecorder("ada-shadow-reconcile")
		disagree := false
		oh, err := NewObligationHost(ObligationConfig{
			Store:         store,
			Manifest:      manifest,
			Receiver:      rx,
			WorkerFamily:  "family-a",
			WitnessFamily: "family-b",
			Shadow:        shadow,
			HostClassifier: func(lookup effect.Lookup, replay effect.Replay) effect.Disposition {
				if disagree {
					return effect.RetrySame
				}
				return effect.Recover(lookup, replay)
			},
			Faults: &ObligationFaults{
				AfterMarkSending: func(string) error { return errors.New("crash after mark sending") },
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		gate, err := mater.NewWindowGate("evidence")
		if err != nil {
			t.Fatal(err)
		}
		_ = gate.RecordFinal("evidence")

		k1 := mater.RequestKey{Scope: obScope, AuthSource: "peer-a", RequestID: "sh-1"}
		b1 := mater.RequestBinding{Destination: "reviewer", Conversation: "release", Purpose: "audit", BodyDigest: "sha256:sh1"}
		sp1 := IntakeSpec{SlotName: "sh-slot", ActionKind: "commission", Payload: "p1", MaxCost: 20, InputDigest: "sha256:in-sh1"}
		if _, _, err := oh.Submit(k1, b1, sp1); err != nil {
			t.Fatal(err)
		}
		runErr := make(chan error, 1)
		go func() { runErr <- oh.Run(ctx) }()
		waitForCondition(t, 2*time.Second, "shadow slot planned", func() bool { return len(store.Slots()) == 1 })
		if _, err := oh.DispatchPlanned(ctx, gate, mater.NewPurposeProof(obScope, b1.Purpose, sp1.InputDigest)); err == nil {
			t.Fatal("expected injected crash after mark sending")
		}
		rx.SetLookupError(errors.New("unreachable"))
		disagree = true
		outcomes, err := oh.ReconcileSending(ctx, true)
		if err != nil {
			t.Fatalf("ReconcileSending(disagree) failed: %v", err)
		}
		if len(outcomes) != 1 || outcomes[0].Disposition != effect.Hold || outcomes[0].Status != SlotHeld || outcomes[0].Comparison == nil || outcomes[0].Comparison.Match {
			t.Fatalf("disagreeing HostClassifier outcome = %+v, want Hold/SlotHeld with Match=false", outcomes)
		}
		stats := shadow.Stats()
		if stats.Total != 1 || stats.Disagreements != 1 || !stats.DisagreementsMeasured {
			t.Fatalf("shadow.Stats() = %+v, want Total=1 Disagreements=1", stats)
		}
		rep := shadow.Report()
		if rep.Attempts == nil || *rep.Attempts != 1 || rep.Unresolved == nil || *rep.Unresolved != 1 || rep.OpenReservations == nil || *rep.OpenReservations != 1 {
			t.Fatalf("shadow.Report() = %+v, want attempts=1 unresolved=1 openReservations=1", rep)
		}
		if err := oh.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		if err := <-runErr; err != nil {
			t.Fatal(err)
		}

		// 2. Reopen with a different configured totalBudget fails closed with ErrInvalidBudget.
		dir := t.TempDir()
		diskStore, err := OpenDurableStore(dir, obScope, 100)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := diskStore.BeginOwnership(obScope); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenDurableStore(dir, obScope, 10); !errors.Is(err, mater.ErrInvalidBudget) {
			t.Fatalf("OpenDurableStore(reduced total=10) err = %v, want ErrInvalidBudget", err)
		}
		if _, err := OpenDurableStore(dir, obScope, 200); !errors.Is(err, mater.ErrInvalidBudget) {
			t.Fatalf("OpenDurableStore(increased total=200) err = %v, want ErrInvalidBudget", err)
		}
		if reopened, err := OpenDurableStore(dir, obScope, 100); err != nil || reopened.Budget().Total() != 100 {
			t.Fatalf("OpenDurableStore(matching total=100) = (%+v, %v), want Total=100", reopened, err)
		}

		// 3. Corrupted BudgetLedgerSnapshot on disk fails closed via mater.BudgetLedger.Restore.
		statePath := filepath.Join(dir, obligationStateFile)
		raw, err := os.ReadFile(statePath)
		if err != nil {
			t.Fatal(err)
		}
		var doc persistedObligationState
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		doc.Budget.Held = 999 // Violates conservation against Total=100 and empty Holds.
		corrupt, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(statePath, corrupt, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenDurableStore(dir, obScope, 100); !errors.Is(err, mater.ErrInvalidBudget) {
			t.Fatalf("OpenDurableStore(corrupt budget) err = %v, want ErrInvalidBudget", err)
		}
	})
}
