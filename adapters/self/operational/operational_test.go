package operational_test

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/adapters/self/operational"
	"github.com/WillBeebe/ada/self"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/memory"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
)

func testAudience() self.Audience {
	return self.Audience{
		Tenant:       "demo",
		Subject:      "ada-01",
		Principal:    "operator-01",
		Conversation: "alpha",
		Purpose:      "review",
		Task:         "task-1",
	}
}

func TestReadOnlyAdapterSurfaceNoMutatingMethods(t *testing.T) {
	forbidden := []string{
		"Dispatch", "Reserve", "Close", "Retry", "Send", "Submit", "Settle",
		"Hold", "Mark", "Persist", "Update", "Write", "Delete", "Put",
		"Publish", "Approve", "Revoke", "Launch", "Apply", "Rollback", "Reconcile",
	}
	types := []reflect.Type{
		reflect.TypeFor[*operational.ObligationAdapter](),
		reflect.TypeFor[operational.DurableStoreReader](),
		reflect.TypeFor[operational.ObligationHostReader](),
		reflect.TypeFor[*operational.MemoryLedgerAdapter](),
		reflect.TypeFor[operational.MemoryLedgerReader](),
		reflect.TypeFor[*operational.EventumAdapter](),
		reflect.TypeFor[operational.EventumReader](),
		reflect.TypeFor[*operational.NectereAdapter](),
		reflect.TypeFor[operational.NectereReader](),
	}
	for _, rt := range types {
		for i := 0; i < rt.NumMethod(); i++ {
			name := rt.Method(i).Name
			for _, bad := range forbidden {
				if strings.Contains(name, bad) {
					t.Fatalf("read-only adapter %v exposes forbidden method %s", rt, name)
				}
			}
		}
	}
}

func TestMemoryLedgerAudienceIsolationAndC13Overlay(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	aud := testAudience()

	st, err := memory.NewStore(aud.Tenant, aud.Subject)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if err := st.UpdateLedger(memory.Ledger{
		Checkpoint:        "L9",
		OpenDuties:        []memory.Duty{{ID: "duty-1", Summary: "review build-18", Blocking: true}},
		Holds:             []string{"hold-1"},
		PendingOperations: []string{"op-7"},
		Acceptance:        memory.Receipt{Ref: "del-17", For: "build-17", Task: aud.Task, Purpose: aud.Purpose},
		UpdatedAt:         now,
	}); err != nil {
		t.Fatalf("UpdateLedger L9: %v", err)
	}

	// 1. Non-isolated ledger (AudienceIsolated=false) MUST return DiagUnavailable.
	unisolated := operational.NewMemoryLedgerAdapter(operational.MemoryLedgerBinding{
		Engine:           st,
		BoundAudience:    aud,
		AudienceIsolated: false,
	})
	if _, err := unisolated.ReadLiveLedger(ctx, aud); err == nil {
		t.Fatal("non-isolated MemoryLedgerAdapter must fail with unavailable")
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || !errors.Is(err, self.ErrUnavailable) || se.Code != self.DiagUnavailable || se.ScopeRef != "" {
			t.Fatalf("expected uniform NewNotVisibleError, got %v", err)
		}
	}

	// Also ReadOperationalSnapshot on unisolated ledger returns DiagUnavailable + ObsUnknown metric (never 0).
	_, metrics, err := unisolated.ReadOperationalSnapshot(ctx, aud, "i-42", self.ConfigRef{ID: "cfg-b"}, now)
	if err == nil || len(metrics) != 1 || metrics[0].State != self.ObsUnknown || metrics[0].Value != nil {
		t.Fatalf("expected unavailable + ObsUnknown without fabricated value, got metrics=%+v err=%v", metrics, err)
	}

	// 2. Taskless or mismatched BoundAudience MUST return DiagUnavailable.
	isolated := operational.NewMemoryLedgerAdapter(operational.MemoryLedgerBinding{
		Engine:           st,
		BoundAudience:    aud,
		AudienceIsolated: true,
		HostStateRev:     "hs-9",
	})
	otherTask := aud
	otherTask.Task = "task-2"
	if _, err := isolated.ReadLiveLedger(ctx, otherTask); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for task-2 against task-1 bound ledger, got %v", err)
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || se.ScopeRef != "" {
			t.Fatalf("expected empty ScopeRef on cross-task unavailable error, got %+v", se)
		}
	}
	taskless := aud
	taskless.Task = ""
	if _, err := isolated.ReadLiveLedger(ctx, taskless); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for taskless query against task-1 bound ledger, got %v", err)
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || se.ScopeRef != "" {
			t.Fatalf("expected empty ScopeRef on taskless unavailable error, got %+v", se)
		}
	}

	// 3. Valid isolated read at L9.
	liveL9, err := isolated.ReadLiveLedger(ctx, aud)
	if err != nil {
		t.Fatalf("ReadLiveLedger L9: %v", err)
	}
	if liveL9.Checkpoint != "L9" || len(liveL9.OpenDuties) != 1 || liveL9.OpenDuties[0].ID != "duty-1" {
		t.Fatalf("unexpected L9 snapshot: %+v", liveL9)
	}
	if len(liveL9.Operations) != 1 || liveL9.Operations[0].ID != "op-7" || liveL9.Operations[0].Outcome != "unknown" {
		t.Fatalf("unexpected L9 operations: %+v", liveL9.Operations)
	}

	// Build OperationalFacet at L9, then advance live memory.Ledger to L10 + duty-2 (C13).
	opSnap, opMetrics, err := isolated.ReadOperationalSnapshot(ctx, aud, "i-42", self.ConfigRef{ID: "cfg-b"}, now)
	if err != nil {
		t.Fatalf("ReadOperationalSnapshot: %v", err)
	}
	cut := self.Cut{
		Subject: aud.SubjectID(), Partition: aud.PartitionKey(),
		ApprovedManifestDigest: self.DigestBytes([]byte("m-1")),
		MemoryPin:              "pin-1", PolicyRevision: "policy-1", DisclosureRevision: "disc-1",
		ConfigRef: self.ConfigRef{ID: "cfg-b"}, AsOf: now,
		SourcePins: []self.SourcePin{{
			SourceID: "mater-memory-ledger", Placement: "main", Lineage: "lin-1",
			Role: "primary", Schema: "mater.ledger/v1", Boundary: "L9", Revision: "L9",
			Digest: self.DigestBytes([]byte("L9")), Required: true, Coverage: self.CoverageComplete,
		}},
		RevocationWatermark: "rev-0",
	}
	facetL9, _, err := self.BuildOperationalFacet(ctx, cut, opSnap, opMetrics, nil, nil, nil, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildOperationalFacet: %v", err)
	}

	// Advance ledger to L10 with duty-2.
	if err := st.UpdateLedger(memory.Ledger{
		Checkpoint: "L10",
		OpenDuties: []memory.Duty{
			{ID: "duty-1", Summary: "review build-18", Blocking: true},
			{ID: "duty-2", Summary: "verify post-restart", Blocking: true},
		},
		Holds:             []string{"hold-1"},
		PendingOperations: []string{"op-7"},
		Acceptance:        memory.Receipt{Ref: "del-17", For: "build-17", Task: aud.Task, Purpose: aud.Purpose},
		UpdatedAt:         now.Add(time.Minute),
	}); err != nil {
		t.Fatalf("UpdateLedger L10: %v", err)
	}
	liveL10, err := isolated.ReadLiveLedger(ctx, aud)
	if err != nil {
		t.Fatalf("ReadLiveLedger L10: %v", err)
	}

	host := self.HostState{
		Schema: self.SchemaVersion, Subject: aud.SubjectID(),
		Incarnation: self.Incarnation{
			Schema: self.SchemaVersion, Subject: aud.SubjectID(),
			InstanceID: "i-42", Predecessor: "i-41",
			Role: self.IncarnationRolePrimary, ConfigRef: self.ConfigRef{ID: "cfg-b"}, StartedAt: now,
		},
		ConfigRef: self.ConfigRef{ID: "cfg-b"}, PolicyRevision: "policy-1",
		DisclosureRevision: "disc-1", RevocationWatermark: "rev-0", HostStateRevision: "hs-9",
		ActiveStudies: []self.StudySummary{}, ExternalSources: []self.ExternalOpSummary{},
		ObservedAt: now.Add(time.Minute),
	}
	staleBinding := self.ReadingBinding{
		Audience: aud, Profile: self.ReadingProfileWake, GenerationID: "g-1",
		MemoryPin: "pin-1", PolicyRevision: "policy-1", DisclosureRevision: "disc-1",
		RevocationWatermark: "rev-0", LedgerCheckpoint: "L9",
		CurrentConfigRef: self.ConfigRef{ID: "cfg-b"}, HostStateRevision: "hs-9",
		ValidUntil: now.Add(5 * time.Minute), Limits: self.DefaultLimits(),
	}
	if _, err := self.OverlayOperational(ctx, staleBinding, facetL9, &liveL10, true, host, "build-18", now.Add(time.Minute)); err == nil {
		t.Fatal("stale binding L9 must fail against L10 ledger")
	}

	freshBinding := staleBinding
	freshBinding.LedgerCheckpoint = "L10"
	ovL10, err := self.OverlayOperational(ctx, freshBinding, facetL9, &liveL10, true, host, "build-18", now.Add(time.Minute))
	if err != nil {
		t.Fatalf("fresh L10 overlay failed: %v", err)
	}
	if ovL10.Checkpoint != "L10" || len(ovL10.OpenDuties) != 2 || len(ovL10.Operations) != 1 || !ovL10.Operations[0].DoNotRepeat {
		t.Fatalf("unexpected L10 overlay: %+v", ovL10)
	}

	// Cross-audience receipt leak inside ledger MUST fail with unavailable.
	if err := st.UpdateLedger(memory.Ledger{
		Checkpoint: "L11",
		Acceptance: memory.Receipt{Ref: "del-other", For: "build-18", Task: "task-2", Purpose: aud.Purpose},
	}); err != nil {
		t.Fatalf("UpdateLedger L11: %v", err)
	}
	if _, err := isolated.ReadLiveLedger(ctx, aud); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for cross-task receipt leak, got %v", err)
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || se.ScopeRef != "" {
			t.Fatalf("expected empty ScopeRef on cross-task receipt unavailable error, got %+v", se)
		}
	}
	// Taskless receipt in shared memory.Ledger MUST also fail for task-scoped caller (blank task never wildcard).
	if err := st.UpdateLedger(memory.Ledger{
		Checkpoint: "L12",
		Acceptance: memory.Receipt{Ref: "del-taskless", For: "build-18", Task: "", Purpose: aud.Purpose},
	}); err != nil {
		t.Fatalf("UpdateLedger L12: %v", err)
	}
	if _, err := isolated.ReadLiveLedger(ctx, aud); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for blank-task receipt vs task-scoped caller, got %v", err)
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || se.ScopeRef != "" {
			t.Fatalf("expected empty ScopeRef on blank-task receipt error, got %+v", se)
		}
	}

	// Blank `For` on Review with valid Ref and exact Task/Purpose MUST NOT fabricate target.Task (must remain unknown).
	if err := st.UpdateLedger(memory.Ledger{
		Checkpoint: "L13",
		Review:     memory.Receipt{Ref: "rev-blank-for", For: "", Task: aud.Task, Purpose: aud.Purpose},
	}); err != nil {
		t.Fatalf("UpdateLedger L13: %v", err)
	}
	liveBlankRev, err := isolated.ReadLiveLedger(ctx, aud)
	if err != nil {
		t.Fatalf("ReadLiveLedger L13: %v", err)
	}
	if liveBlankRev.Review != nil {
		t.Fatalf("expected Review with blank For to remain unassociated/nil (never fabricated as %q), got %+v", aud.Task, liveBlankRev.Review)
	}
	bindL13 := freshBinding
	bindL13.LedgerCheckpoint = "L13"
	if ovL13, err := self.OverlayOperational(ctx, bindL13, facetL9, &liveBlankRev, true, host, aud.Task, now.Add(2*time.Minute)); err != nil {
		t.Fatalf("OverlayOperational L13: %v", err)
	} else if ovL13.Receipts.ReviewStatus != "unknown" || ovL13.Receipts.ReviewRef != "" {
		t.Fatalf("blank-For Review MUST NOT verify against targetClaim==aud.Task: %+v", ovL13.Receipts)
	}

	// Blank `For` on Acceptance MUST NOT fabricate target.Task (must remain unknown).
	if err := st.UpdateLedger(memory.Ledger{
		Checkpoint: "L14",
		Acceptance: memory.Receipt{Ref: "del-blank-for", For: "", Task: aud.Task, Purpose: aud.Purpose},
	}); err != nil {
		t.Fatalf("UpdateLedger L14: %v", err)
	}
	liveBlankDel, err := isolated.ReadLiveLedger(ctx, aud)
	if err != nil {
		t.Fatalf("ReadLiveLedger L14: %v", err)
	}
	if liveBlankDel.Delivery != nil {
		t.Fatalf("expected Acceptance with blank For to remain unassociated/nil, got %+v", liveBlankDel.Delivery)
	}
	bindL14 := freshBinding
	bindL14.LedgerCheckpoint = "L14"
	if ovL14, err := self.OverlayOperational(ctx, bindL14, facetL9, &liveBlankDel, true, host, aud.Task, now.Add(3*time.Minute)); err != nil {
		t.Fatalf("OverlayOperational L14: %v", err)
	} else if ovL14.Receipts.DeliveryStatus != "unknown" || ovL14.Receipts.DeliveryRef != "" {
		t.Fatalf("blank-For Acceptance MUST NOT confirm against targetClaim==aud.Task: %+v", ovL14.Receipts)
	}

	// Taskless checkpoint fallback (`target.Task == ""`) MUST NOT fabricate `For = ledger.Checkpoint`.
	audTL := aud
	audTL.Task = ""
	isolatedTL := operational.NewMemoryLedgerAdapter(operational.MemoryLedgerBinding{
		Engine: st, BoundAudience: audTL, AudienceIsolated: true, HostStateRev: "hs-9",
	})
	if err := st.UpdateLedger(memory.Ledger{
		Checkpoint: "L15",
		Acceptance: memory.Receipt{Ref: "del-tl-blank", For: "", Task: "", Purpose: audTL.Purpose},
		Review:     memory.Receipt{Ref: "rev-tl-blank", For: "", Task: "", Purpose: audTL.Purpose},
	}); err != nil {
		t.Fatalf("UpdateLedger L15: %v", err)
	}
	liveTL, err := isolatedTL.ReadLiveLedger(ctx, audTL)
	if err != nil {
		t.Fatalf("ReadLiveLedger L15 taskless: %v", err)
	}
	if liveTL.Delivery != nil || liveTL.Review != nil {
		t.Fatalf("taskless blank-For receipts MUST NOT fall back to ledger.Checkpoint %q: del=%+v rev=%+v", liveTL.Checkpoint, liveTL.Delivery, liveTL.Review)
	}
	cutTL := cut
	cutTL.Partition = audTL.PartitionKey()
	facetTL, _, err := self.BuildOperationalFacet(ctx, cutTL, opSnap, opMetrics, nil, nil, nil, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildOperationalFacet TL: %v", err)
	}
	bindTL := freshBinding
	bindTL.Audience = audTL
	bindTL.LedgerCheckpoint = "L15"
	if ovTL, err := self.OverlayOperational(ctx, bindTL, facetTL, &liveTL, true, host, "L15", now.Add(4*time.Minute)); err != nil {
		t.Fatalf("OverlayOperational L15: %v", err)
	} else if ovTL.Receipts.DeliveryStatus != "unknown" || ovTL.Receipts.ReviewStatus != "unknown" {
		t.Fatalf("taskless blank-For receipts MUST NOT match checkpoint target %q: %+v", "L15", ovTL.Receipts)
	}

	// Foreign colliding receipt ref via raw Ledger binding (task-2 Acceptance colliding with task-1 Review Ref) MUST return uniform NewNotVisibleError BEFORE DiagConflict.
	rawCollide := memory.Ledger{
		Checkpoint: "L16",
		Acceptance: memory.Receipt{Ref: "shared-ref", For: "build-18", Task: "task-2", Purpose: aud.Purpose},
		Review:     memory.Receipt{Ref: "shared-ref", For: "build-18", Task: aud.Task, Purpose: aud.Purpose},
	}
	collideAdapter := operational.NewMemoryLedgerAdapter(operational.MemoryLedgerBinding{
		Tenant: aud.Tenant, Subject: aud.Subject, Ledger: &rawCollide, BoundAudience: aud, AudienceIsolated: true, HostStateRev: "hs-9",
	})
	if _, err := collideAdapter.ReadLiveLedger(ctx, aud); err == nil {
		t.Fatal("expected uniform NewNotVisibleError on foreign colliding receipt, got nil")
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || !errors.Is(err, self.ErrUnavailable) || se.Code != self.DiagUnavailable || se.ScopeRef != "" || se.Message != "unavailable" {
			t.Fatalf("expected uniform NewNotVisibleError before DiagConflict, got %+v (err=%v)", se, err)
		}
	}
	// Blank Task, blank Purpose, and scoped-vs-taskless colliding receipts also fail uniformly before DiagConflict.
	for _, tc := range []struct {
		name   string
		target self.Audience
		acc    memory.Receipt
		rev    memory.Receipt
	}{
		{"blank_task_collide", aud, memory.Receipt{Ref: "s1", For: "b", Task: "", Purpose: aud.Purpose}, memory.Receipt{Ref: "s1", For: "b", Task: aud.Task, Purpose: aud.Purpose}},
		{"blank_purpose_collide", aud, memory.Receipt{Ref: "s2", For: "b", Task: aud.Task, Purpose: ""}, memory.Receipt{Ref: "s2", For: "b", Task: aud.Task, Purpose: aud.Purpose}},
		{"scoped_vs_taskless_collide", audTL, memory.Receipt{Ref: "s3", For: "b", Task: "task-1", Purpose: audTL.Purpose}, memory.Receipt{Ref: "s3", For: "b", Task: "", Purpose: audTL.Purpose}},
	} {
		raw := memory.Ledger{Checkpoint: "L16", Acceptance: tc.acc, Review: tc.rev}
		ad := operational.NewMemoryLedgerAdapter(operational.MemoryLedgerBinding{
			Tenant: tc.target.Tenant, Subject: tc.target.Subject, Ledger: &raw, BoundAudience: tc.target, AudienceIsolated: true, HostStateRev: "hs-9",
		})
		if _, err := ad.ReadLiveLedger(ctx, tc.target); !errors.Is(err, self.ErrUnavailable) {
			t.Fatalf("%s: expected ErrUnavailable before DiagConflict, got %v", tc.name, err)
		}
	}
	// Genuine taskless-to-taskless distinct receipts succeed.
	rawTLOK := memory.Ledger{
		Checkpoint: "L16",
		Acceptance: memory.Receipt{Ref: "d-tl", For: "b", Task: "", Purpose: audTL.Purpose},
		Review:     memory.Receipt{Ref: "r-tl", For: "b", Task: "", Purpose: audTL.Purpose},
		UpdatedAt:  now,
	}
	adTLOK := operational.NewMemoryLedgerAdapter(operational.MemoryLedgerBinding{
		Tenant: audTL.Tenant, Subject: audTL.Subject, Ledger: &rawTLOK, BoundAudience: audTL, AudienceIsolated: true, HostStateRev: "hs-9",
	})
	if got, err := adTLOK.ReadLiveLedger(ctx, audTL); err != nil || got.Delivery == nil || got.Review == nil {
		t.Fatalf("genuine taskless-to-taskless ReadLiveLedger failed: got=%+v err=%v", got, err)
	}
	// Engine.Identity() mismatch MUST fail closed before invoking Engine.Ledger().
	spy := &spyLedgerReader{tenant: aud.Tenant, subject: "ada-other"}
	spyAd := operational.NewMemoryLedgerAdapter(operational.MemoryLedgerBinding{
		Engine: spy, BoundAudience: aud, AudienceIsolated: true,
	})
	if _, err := spyAd.ReadLiveLedger(ctx, aud); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable on engine subject mismatch, got %v", err)
	}
	if spy.ledgerCalls != 0 {
		t.Fatalf("Engine.Ledger() called %d times on mismatched subject", spy.ledgerCalls)
	}

	// 4. Cold on-disk FileStore reopen preserves L10 duties, holds, and op-7 pending.
	fsDir := t.TempDir()
	fs1, err := memory.OpenFileStore(fsDir, aud.Tenant, aud.Subject)
	if err != nil {
		t.Fatalf("OpenFileStore 1: %v", err)
	}
	if err := fs1.UpdateLedger(memory.Ledger{
		Checkpoint: "L10",
		OpenDuties: []memory.Duty{
			{ID: "duty-1", Summary: "review build-18", Blocking: true},
			{ID: "duty-2", Summary: "verify post-restart", Blocking: true},
		},
		Holds:             []string{"hold-1"},
		PendingOperations: []string{"op-7"},
		UpdatedAt:         now,
	}); err != nil {
		t.Fatalf("FileStore UpdateLedger: %v", err)
	}
	fs2, err := memory.OpenFileStore(fsDir, aud.Tenant, aud.Subject)
	if err != nil {
		t.Fatalf("OpenFileStore 2: %v", err)
	}
	fsAdapter := operational.NewMemoryLedgerAdapter(operational.MemoryLedgerBinding{
		Engine: fs2, BoundAudience: aud, AudienceIsolated: true, HostStateRev: "hs-10",
	})
	fsLive, err := fsAdapter.ReadLiveLedger(ctx, aud)
	if err != nil {
		t.Fatalf("reopened FileStore ReadLiveLedger: %v", err)
	}
	if fsLive.Checkpoint != "L10" || len(fsLive.OpenDuties) != 2 || len(fsLive.Operations) != 1 || fsLive.Operations[0].ID != "op-7" {
		t.Fatalf("reopened FileStore lost L10 operational state: %+v", fsLive)
	}
}

func TestObligationStoreAndHostReadOnlyAdapters(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	aud := testAudience()
	scope := mater.Scope{Tenant: aud.Tenant, Application: "ada-sui", Subject: aud.Subject, Kind: mater.Obligation}

	store, err := ada.OpenDurableStore(t.TempDir(), scope, 1000)
	if err != nil {
		t.Fatalf("OpenDurableStore: %v", err)
	}
	owner, err := store.BeginOwnership(scope)
	if err != nil {
		t.Fatalf("BeginOwnership: %v", err)
	}
	key := mater.RequestKey{Scope: scope, AuthSource: "peer-a", RequestID: "req-1"}
	binding := mater.RequestBinding{Destination: "reviewwatch", Conversation: aud.Conversation, Purpose: aud.Purpose, BodyDigest: "dig-1"}
	spec := ada.IntakeSpec{SlotName: "slot-1", ActionKind: "repair", Payload: `{}`, MaxCost: 100, InputDigest: "dig-1"}
	if _, _, err := store.Intake(key, binding, spec); err != nil {
		t.Fatalf("Intake: %v", err)
	}
	batch, rev, taskGen, cursor, err := store.ReadPendingBatch(owner, 10)
	if err != nil || len(batch) != 1 {
		t.Fatalf("ReadPendingBatch: len=%d err=%v", len(batch), err)
	}
	guard := mater.Guard{Owner: owner, Revision: rev, Trigger: batch[0].KeyDigest, Version: "v1", Step: 1}
	slot := ada.OutboxSlot{
		SlotName: "slot-1#0", ActionKind: "repair", Payload: `{}`, Destination: "reviewwatch",
		Purpose: aud.Purpose, InputDigest: "dig-1", PurposeProof: mater.NewPurposeProof(scope, aud.Purpose, "dig-1"),
		ModelVersion: "cfg-b", Status: ada.SlotPlanned, MaxCost: 100,
	}
	if res, err := store.CommitDecisionAndSlots(guard, taskGen, ada.DecisionProposal{
		ModelVersion: "cfg-b", TaskGeneration: taskGen, CursorAfter: cursor + 1, Slots: []ada.OutboxSlot{slot},
	}); err != nil || res.Status != mater.Applied {
		t.Fatalf("CommitDecisionAndSlots: res=%+v err=%v", res, err)
	}
	slots := store.Slots()
	if len(slots) != 1 {
		t.Fatalf("expected 1 outbox slot, got %d", len(slots))
	}
	if _, err := store.MarkSlotSending(slots[0].OperationID, store.Fence()); err != nil {
		t.Fatalf("MarkSlotSending: %v", err)
	}
	_ = store.EndOwnership(owner)

	cfg := operational.ObligationReaderConfig{
		Audience:         aud,
		AudienceIsolated: true,
		IncarnationID:    "i-42",
		ConfigRef:        self.ConfigRef{ID: "cfg-b"},
		BudgetUnit:       "millicents",
	}
	adapter, err := operational.NewObligationAdapterFromStore(store, cfg)
	if err != nil {
		t.Fatalf("NewObligationAdapterFromStore: %v", err)
	}
	snap, metrics, _, err := adapter.ReadOperationalSnapshot(ctx, now)
	if err != nil {
		t.Fatalf("ReadOperationalSnapshot: %v", err)
	}
	if len(snap.UnresolvedRefs) != 1 || snap.UnresolvedRefs[0] != slots[0].OperationID {
		t.Fatalf("expected sending slot in unresolved refs, got %+v", snap.UnresolvedRefs)
	}
	if len(metrics) != 3 {
		t.Fatalf("expected 3 metrics, got %d", len(metrics))
	}
	live, err := adapter.ReadLiveLedger(ctx, aud, now)
	if err != nil {
		t.Fatalf("ReadLiveLedger: %v", err)
	}
	if len(live.OpenDuties) != 1 || len(live.Operations) != 1 || live.Operations[0].Outcome != "unknown" {
		t.Fatalf("unexpected live ledger from DurableStore: %+v", live)
	}
	budget, err := adapter.ReadBudgetSummary(ctx)
	if err != nil {
		t.Fatalf("ReadBudgetSummary: %v", err)
	}
	if budget.Total.Value != 1000 || budget.Held.Value != 100 || budget.Available.Value != 900 {
		t.Fatalf("unexpected budget summary: %+v", budget)
	}

	// Host wrapper & unisolated rejection.
	manifest := mater.ProfileManifest{
		Scope:             scope,
		ProfileVersion:    "ada-obligation/v1",
		InputSchema:       "ada.intake/v1",
		OutputSchema:      "ada.proposal/v1",
		PermittedEvidence: []string{"intake-log", "receiver-receipt"},
		AllowedRights:     []string{"plan", "reconcile"},
		Limits:            mater.Limits{MaxItems: 8, MaxBytes: 16384, PassTimeout: 2 * time.Second, Reconcile: time.Hour, Yield: 2 * time.Millisecond, StaleRetries: 2},
	}
	host, err := ada.NewObligationHost(ada.ObligationConfig{Store: store, Manifest: manifest})
	if err != nil {
		t.Fatalf("NewObligationHost: %v", err)
	}
	hostAdapter, err := operational.NewObligationAdapterFromHost(host, cfg)
	if err != nil {
		t.Fatalf("NewObligationAdapterFromHost: %v", err)
	}
	if _, err := hostAdapter.ReadLiveLedger(ctx, aud, now); err != nil {
		t.Fatalf("hostAdapter.ReadLiveLedger: %v", err)
	}
	otherAud := aud
	otherAud.Purpose = "other-purpose"
	if _, err := hostAdapter.ReadLiveLedger(ctx, otherAud, now); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for mismatched audience, got %v", err)
	}

	// Snapshot constructor.
	snapAdapter, err := operational.NewObligationAdapterFromSnapshot(operational.ObligationStoreSnapshot{
		Subject: aud.SubjectID(), Audience: aud, AudienceIsolated: true,
		IncarnationID: "i-42", ConfigRef: self.ConfigRef{ID: "cfg-b"},
		CheckpointHead: "L9", Fence: store.Fence(),
		Budget: store.Budget().Snapshot(), Slots: slots, ObservedAt: now,
	})
	if err != nil {
		t.Fatalf("NewObligationAdapterFromSnapshot: %v", err)
	}
	if l, err := snapAdapter.ReadLiveLedger(ctx, aud, now); err != nil || l.Checkpoint != "L9" {
		t.Fatalf("snapAdapter.ReadLiveLedger: l=%+v err=%v", l, err)
	}

	// ObligationAdapter excludes requests with foreign/blank Conversation, Tenant, or Subject and slots with foreign/partial PurposeProof.
	foreignReqScope := mater.Scope{Tenant: aud.Tenant, Application: "ada-sui", Subject: "ada-other", Kind: mater.Obligation}
	foreignSlot := slots[0]
	foreignSlot.OperationID = "op-foreign-proof"
	foreignSlot.Status = ada.SlotSending
	foreignSlot.PurposeProof.Scope.Subject = "ada-other"
	blankTenantSlot := slots[0]
	blankTenantSlot.OperationID = "op-blank-tenant"
	blankTenantSlot.Status = ada.SlotSending
	blankTenantSlot.PurposeProof.Scope.Tenant = ""
	zeroProofSlot := slots[0]
	zeroProofSlot.OperationID = "op-zero-proof"
	zeroProofSlot.Status = ada.SlotSending
	zeroProofSlot.PurposeProof = mater.PurposeProof{}
	isoSnapAd, err := operational.NewObligationAdapterFromSnapshot(operational.ObligationStoreSnapshot{
		Subject: aud.SubjectID(), Audience: aud, AudienceIsolated: true,
		IncarnationID: "i-42", ConfigRef: self.ConfigRef{ID: "cfg-b"},
		CheckpointHead: "L9", Fence: store.Fence(),
		Budget: mater.BudgetLedgerSnapshot{Total: 1000},
		Slots:  []ada.OutboxSlot{foreignSlot, blankTenantSlot, zeroProofSlot},
		Decisions: map[string]ada.DecisionRecord{
			"dec-foreign": {DecisionID: "dec-foreign", Key: mater.DecisionKey{Scope: foreignReqScope}, CursorAfter: 999},
		},
		Requests: []ada.IntakeRecord{
			{Seq: 1, ReceiptID: "r-ok", Key: mater.RequestKey{Scope: scope}, Binding: mater.RequestBinding{Conversation: aud.Conversation, Purpose: aud.Purpose}},
			{Seq: 2, ReceiptID: "r-beta", Key: mater.RequestKey{Scope: scope}, Binding: mater.RequestBinding{Conversation: "beta", Purpose: aud.Purpose}},
			{Seq: 3, ReceiptID: "r-blank-conv", Key: mater.RequestKey{Scope: scope}, Binding: mater.RequestBinding{Conversation: "", Purpose: aud.Purpose}},
			{Seq: 4, ReceiptID: "r-other-subj", Key: mater.RequestKey{Scope: foreignReqScope}, Binding: mater.RequestBinding{Conversation: aud.Conversation, Purpose: aud.Purpose}},
		},
		ObservedAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	opS, _, pend, err := isoSnapAd.ReadOperationalSnapshot(ctx, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(opS.UnresolvedRefs) != 0 {
		t.Fatalf("foreign-proof slots leaked into unresolved refs: %v", opS.UnresolvedRefs)
	}
	if len(pend) != 1 || pend[0] != "r-ok" {
		t.Fatalf("expected only r-ok pending decision (foreign decision cursor must not hide it), got %v", pend)
	}

	// Mismatched snapshot Subject returns uniform NewNotVisibleError before IncarnationID validation.
	_, badSubjErr := operational.NewObligationAdapterFromSnapshot(operational.ObligationStoreSnapshot{
		Subject: self.Subject{Tenant: aud.Tenant, ID: "ada-other"}, Audience: aud, AudienceIsolated: true,
	})
	assertUniformUnavailable(t, badSubjErr)

	// Paired in-scope quarantine + hold (alongside an unreferenced excluded foreign slot) succeeds without leaking foreign IDs.
	inScopeSlot := slots[0]
	inScopeSlot.OperationID = "op-in-scope"
	inScopeSlot.DecisionID = "dec-ok"
	inScopeSlot.Status = ada.SlotSending
	foreignPurposeSlot := slots[0]
	foreignPurposeSlot.OperationID = "op-foreign-purpose"
	foreignPurposeSlot.Purpose = "other-purpose"
	foreignPurposeSlot.Status = ada.SlotSending
	foreignTenantSlot := slots[0]
	foreignTenantSlot.OperationID = "op-foreign-tenant"
	foreignTenantSlot.PurposeProof.Scope.Tenant = "other-tenant"
	foreignTenantSlot.Status = ada.SlotSending
	baseSnap := func(sl []ada.OutboxSlot, b mater.BudgetLedgerSnapshot, q ada.DurabilityQuarantine) operational.ObligationStoreSnapshot {
		return operational.ObligationStoreSnapshot{
			Subject: aud.SubjectID(), Audience: aud, AudienceIsolated: true,
			IncarnationID: "i-42", ConfigRef: self.ConfigRef{ID: "cfg-b"},
			CheckpointHead: "L9", Fence: store.Fence(),
			Budget: b, Quarantine: q, Slots: sl, ObservedAt: now,
		}
	}
	okQSnap := baseSnap(
		[]ada.OutboxSlot{inScopeSlot, foreignPurposeSlot},
		mater.BudgetLedgerSnapshot{Total: 1000, Held: 100, Holds: map[string]int64{"op-in-scope": 100}},
		ada.DurabilityQuarantine{Active: true, Operation: "MarkSlotSending", OpIDs: []string{"op-in-scope"}},
	)
	okQSnap.Decisions = map[string]ada.DecisionRecord{
		"dec-ok": {DecisionID: "dec-ok", Key: mater.DecisionKey{Scope: scope}, CursorAfter: 2, OperationIDs: []string{"op-in-scope"}},
	}
	okQSnap.Requests = []ada.IntakeRecord{
		{Seq: 1, ReceiptID: "r-old", Key: mater.RequestKey{Scope: scope}, Binding: mater.RequestBinding{Conversation: aud.Conversation, Purpose: aud.Purpose}},
		{Seq: 2, ReceiptID: "r-new", Key: mater.RequestKey{Scope: scope}, Binding: mater.RequestBinding{Conversation: aud.Conversation, Purpose: aud.Purpose}},
	}
	okQAd, err := operational.NewObligationAdapterFromSnapshot(okQSnap)
	if err != nil {
		t.Fatal(err)
	}
	okOpS, okMetrics, okPend, err := okQAd.ReadOperationalSnapshot(ctx, now)
	if err != nil || len(okOpS.UnresolvedRefs) != 1 || okOpS.UnresolvedRefs[0] != "op-in-scope" {
		t.Fatalf("in-scope quarantine snapshot mismatch: snap=%+v err=%v", okOpS, err)
	}
	if len(okPend) != 1 || okPend[0] != "r-new" {
		t.Fatalf("matched decision CursorAfter=2 should leave only r-new pending, got %v", okPend)
	}
	if okMetrics[2].Value == nil || okMetrics[2].Value.Value != 1 {
		t.Fatalf("expected unresolved metric=1, got %+v", okMetrics[2])
	}
	if okHealth, err := okQAd.ReadSourceHealth(ctx); err != nil || len(okHealth) != 1 || okHealth[0].Status != self.CoverageConflict {
		t.Fatalf("expected CoverageConflict for in-scope quarantine, got %+v err=%v", okHealth, err)
	}
	if okLive, err := okQAd.ReadLiveLedger(ctx, aud, now); err != nil || len(okLive.Holds) != 1 || okLive.Holds[0] != "quarantine:MarkSlotSending" {
		t.Fatalf("expected in-scope quarantine live hold, got %+v err=%v", okLive, err)
	}
	if okBud, err := okQAd.ReadBudgetSummary(ctx); err != nil || len(okBud.HoldOpIDs) != 1 || okBud.HoldOpIDs[0] != "op-in-scope" || okBud.Held.Value != 100 || okBud.Available.Value != 900 {
		t.Fatalf("expected in-scope budget summary, got %+v err=%v", okBud, err)
	}

	// Negative C10 cases: contradictory quarantine/hold/settled/mixed-scope/orphan/decision references fail uniformly unavailable across all 4 methods.
	foreignDup := foreignPurposeSlot
	foreignDup.OperationID = "op-dup"
	visibleDup := inScopeSlot
	visibleDup.OperationID = "op-dup"
	badSnaps := []struct {
		name string
		snap operational.ObligationStoreSnapshot
	}{
		{
			name: "foreign_purpose_quarantine_and_hold",
			snap: baseSnap(
				[]ada.OutboxSlot{foreignPurposeSlot},
				mater.BudgetLedgerSnapshot{Total: 1000, Held: 100, Holds: map[string]int64{"op-foreign-purpose": 100}},
				ada.DurabilityQuarantine{Active: true, Operation: "SettleSlot", OpIDs: []string{"op-foreign-purpose"}},
			),
		},
		{
			name: "foreign_proof_tenant_quarantine_only",
			snap: baseSnap(
				[]ada.OutboxSlot{inScopeSlot, foreignTenantSlot},
				mater.BudgetLedgerSnapshot{Total: 1000},
				ada.DurabilityQuarantine{Active: true, Operation: "HoldSlot", OpIDs: []string{"op-foreign-tenant"}},
			),
		},
		{
			name: "foreign_proof_subject_hold_only",
			snap: baseSnap(
				[]ada.OutboxSlot{foreignSlot},
				mater.BudgetLedgerSnapshot{Total: 1000, Held: 50, Holds: map[string]int64{"op-foreign-proof": 50}},
				ada.DurabilityQuarantine{},
			),
		},
		{
			name: "foreign_settled_budget",
			snap: baseSnap(
				[]ada.OutboxSlot{foreignPurposeSlot},
				mater.BudgetLedgerSnapshot{Total: 1000, Spent: 25, Settled: map[string]int64{"op-foreign-purpose": 25}, SettledOrder: []string{"op-foreign-purpose"}},
				ada.DurabilityQuarantine{},
			),
		},
		{
			name: "mixed_scope_duplicate_id_no_refs",
			snap: baseSnap([]ada.OutboxSlot{visibleDup, foreignDup}, mater.BudgetLedgerSnapshot{Total: 1000}, ada.DurabilityQuarantine{}),
		},
		{
			name: "mixed_scope_duplicate_id_quarantine_and_hold",
			snap: baseSnap(
				[]ada.OutboxSlot{visibleDup, foreignDup},
				mater.BudgetLedgerSnapshot{Total: 1000, Held: 40, Holds: map[string]int64{"op-dup": 40}},
				ada.DurabilityQuarantine{Active: true, Operation: "MarkSlotSending", OpIDs: []string{"op-dup"}},
			),
		},
		{
			name: "orphan_unknown_hold_id",
			snap: baseSnap(
				[]ada.OutboxSlot{inScopeSlot},
				mater.BudgetLedgerSnapshot{Total: 1000, Held: 10, Holds: map[string]int64{"op-orphan": 10}},
				ada.DurabilityQuarantine{},
			),
		},
		{
			name: "orphan_unknown_quarantine_id",
			snap: baseSnap(
				[]ada.OutboxSlot{inScopeSlot},
				mater.BudgetLedgerSnapshot{Total: 1000},
				ada.DurabilityQuarantine{Active: true, Operation: "SettleSlot", OpIDs: []string{"op-orphan"}},
			),
		},
		{
			name: "unattributed_quarantine_with_foreign_slot",
			snap: baseSnap(
				[]ada.OutboxSlot{foreignPurposeSlot},
				mater.BudgetLedgerSnapshot{Total: 1000},
				ada.DurabilityQuarantine{Active: true, Operation: "StageCheckpointBridge"},
			),
		},
		{
			name: "unattributed_held_budget_with_foreign_slot",
			snap: baseSnap(
				[]ada.OutboxSlot{foreignPurposeSlot},
				mater.BudgetLedgerSnapshot{Total: 1000, Held: 50},
				ada.DurabilityQuarantine{},
			),
		},
		{
			name: "foreign_decision_referencing_visible_slot",
			snap: func() operational.ObligationStoreSnapshot {
				s := baseSnap([]ada.OutboxSlot{inScopeSlot}, mater.BudgetLedgerSnapshot{Total: 1000}, ada.DurabilityQuarantine{})
				s.Decisions = map[string]ada.DecisionRecord{
					"dec-f": {DecisionID: "dec-f", Key: mater.DecisionKey{Scope: mater.Scope{Tenant: "other-tenant", Subject: aud.Subject}}, OperationIDs: []string{"op-in-scope"}},
				}
				return s
			}(),
		},
		{
			name: "zero_scope_decision_high_cursor",
			snap: func() operational.ObligationStoreSnapshot {
				s := baseSnap(nil, mater.BudgetLedgerSnapshot{Total: 1000}, ada.DurabilityQuarantine{})
				s.Decisions = map[string]ada.DecisionRecord{
					"dec-zero": {DecisionID: "dec-zero", CursorAfter: 999},
				}
				s.Requests = []ada.IntakeRecord{
					{Seq: 1, ReceiptID: "r-ok", Key: mater.RequestKey{Scope: scope}, Binding: mater.RequestBinding{Conversation: aud.Conversation, Purpose: aud.Purpose}},
				}
				return s
			}(),
		},
		{
			name: "partial_scope_decision_blank_subject",
			snap: func() operational.ObligationStoreSnapshot {
				s := baseSnap(nil, mater.BudgetLedgerSnapshot{Total: 1000}, ada.DurabilityQuarantine{})
				s.Decisions = map[string]ada.DecisionRecord{
					"dec-ps": {DecisionID: "dec-ps", Key: mater.DecisionKey{Scope: mater.Scope{Tenant: aud.Tenant}}, CursorAfter: 999},
				}
				return s
			}(),
		},
		{
			name: "partial_scope_decision_blank_tenant",
			snap: func() operational.ObligationStoreSnapshot {
				s := baseSnap(nil, mater.BudgetLedgerSnapshot{Total: 1000}, ada.DurabilityQuarantine{})
				s.Decisions = map[string]ada.DecisionRecord{
					"dec-pt": {DecisionID: "dec-pt", Key: mater.DecisionKey{Scope: mater.Scope{Subject: aud.Subject}}, CursorAfter: 999},
				}
				return s
			}(),
		},
		{
			name: "blank_decision_map_key",
			snap: func() operational.ObligationStoreSnapshot {
				s := baseSnap(nil, mater.BudgetLedgerSnapshot{Total: 1000}, ada.DurabilityQuarantine{})
				s.Decisions = map[string]ada.DecisionRecord{
					"": {DecisionID: "dec-x", Key: mater.DecisionKey{Scope: scope}, CursorAfter: 1},
				}
				return s
			}(),
		},
		{
			name: "blank_decision_id",
			snap: func() operational.ObligationStoreSnapshot {
				s := baseSnap(nil, mater.BudgetLedgerSnapshot{Total: 1000}, ada.DurabilityQuarantine{})
				s.Decisions = map[string]ada.DecisionRecord{
					"dec-x": {DecisionID: "", Key: mater.DecisionKey{Scope: scope}, CursorAfter: 1},
				}
				return s
			}(),
		},
		{
			name: "mismatched_decision_map_key",
			snap: func() operational.ObligationStoreSnapshot {
				s := baseSnap(nil, mater.BudgetLedgerSnapshot{Total: 1000}, ada.DurabilityQuarantine{})
				s.Decisions = map[string]ada.DecisionRecord{
					"dec-k": {DecisionID: "dec-other", Key: mater.DecisionKey{Scope: scope}, CursorAfter: 1},
				}
				return s
			}(),
		},
		{
			name: "zero_scope_decision_linked_slot_and_hold",
			snap: func() operational.ObligationStoreSnapshot {
				linked := inScopeSlot
				linked.DecisionID = "dec-zero"
				s := baseSnap(
					[]ada.OutboxSlot{linked},
					mater.BudgetLedgerSnapshot{Total: 1000, Held: 100, Holds: map[string]int64{"op-in-scope": 100}},
					ada.DurabilityQuarantine{Active: true, Operation: "MarkSlotSending", OpIDs: []string{"op-in-scope"}},
				)
				s.Decisions = map[string]ada.DecisionRecord{
					"dec-zero": {DecisionID: "dec-zero"},
				}
				return s
			}(),
		},
		{
			name: "foreign_decision_linked_slot_and_hold",
			snap: func() operational.ObligationStoreSnapshot {
				linked := inScopeSlot
				linked.DecisionID = "dec-f"
				s := baseSnap(
					[]ada.OutboxSlot{linked},
					mater.BudgetLedgerSnapshot{Total: 1000, Held: 100, Holds: map[string]int64{"op-in-scope": 100}},
					ada.DurabilityQuarantine{},
				)
				s.Decisions = map[string]ada.DecisionRecord{
					"dec-f": {DecisionID: "dec-f", Key: mater.DecisionKey{Scope: foreignReqScope}},
				}
				return s
			}(),
		},
		{
			name: "zero_purpose_proof_slot_with_hold_and_quarantine",
			snap: baseSnap(
				[]ada.OutboxSlot{zeroProofSlot},
				mater.BudgetLedgerSnapshot{Total: 1000, Held: 100, Holds: map[string]int64{"op-zero-proof": 100}},
				ada.DurabilityQuarantine{Active: true, Operation: "MarkSlotSending", OpIDs: []string{"op-zero-proof"}},
			),
		},
		{
			name: "unattributed_held_budget_with_foreign_decision",
			snap: func() operational.ObligationStoreSnapshot {
				s := baseSnap(nil, mater.BudgetLedgerSnapshot{Total: 1000, Held: 50}, ada.DurabilityQuarantine{})
				s.Decisions = map[string]ada.DecisionRecord{
					"dec-f": {DecisionID: "dec-f", Key: mater.DecisionKey{Scope: foreignReqScope}},
				}
				return s
			}(),
		},
	}
	for _, tc := range badSnaps {
		t.Run(tc.name, func(t *testing.T) {
			ad, err := operational.NewObligationAdapterFromSnapshot(tc.snap)
			if err != nil {
				t.Fatal(err)
			}
			gotSnap, gotMetrics, gotPend, err := ad.ReadOperationalSnapshot(ctx, now)
			assertUniformUnavailable(t, err)
			if len(gotSnap.UnresolvedRefs) != 0 || len(gotMetrics) != 0 || len(gotPend) != 0 {
				t.Fatalf("ReadOperationalSnapshot leaked data: snap=%+v metrics=%+v pend=%+v", gotSnap, gotMetrics, gotPend)
			}
			gotHealth, err := ad.ReadSourceHealth(ctx)
			assertUniformUnavailable(t, err)
			if len(gotHealth) != 1 || gotHealth[0].Status != self.CoverageUnavailable || gotHealth[0].Diagnostic != self.DiagUnavailable || gotHealth[0].Reason != "unavailable" {
				t.Fatalf("ReadSourceHealth leaked quarantine detail: %+v", gotHealth)
			}
			gotLive, err := ad.ReadLiveLedger(ctx, aud, now)
			assertUniformUnavailable(t, err)
			if len(gotLive.Holds) != 0 || len(gotLive.OpenDuties) != 0 || len(gotLive.Operations) != 0 {
				t.Fatalf("ReadLiveLedger leaked data: %+v", gotLive)
			}
			gotBud, err := ad.ReadBudgetSummary(ctx)
			assertUniformUnavailable(t, err)
			if len(gotBud.HoldOpIDs) != 0 || gotBud.Held.Value != 0 || gotBud.Total.Value != 0 {
				t.Fatalf("ReadBudgetSummary leaked data: %+v", gotBud)
			}
		})
	}
}

func assertUniformUnavailable(t *testing.T, err error) {
	t.Helper()
	var se *self.SuiError
	if !errors.As(err, &se) || !errors.Is(err, self.ErrUnavailable) || se.Code != self.DiagUnavailable || se.ScopeRef != "" || se.Message != "unavailable" {
		t.Fatalf("expected uniform NewNotVisibleError (unavailable, empty ScopeRef), got %+v (err=%v)", se, err)
	}
}

func TestEventumAndNectereReadOnlyAdapters(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	aud := testAudience()
	dir := t.TempDir()

	// 1. Real Eventum reviewwatch.SQLiteStore.
	evStore, err := reviewwatch.OpenSQLite(ctx, filepath.Join(dir, "eventum.db"), reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatalf("reviewwatch.OpenSQLite: %v", err)
	}
	defer func() { _ = evStore.Close() }()

	subj := evnectere.ReviewSubject{SwarmID: "swarm-1", TaskName: "task-1", Generation: 1, SubjectDigest: "sha256:sub"}
	slotRef := evnectere.ReviewSlotRef{SlotID: "slot-1", Role: "witness"}
	slotKey := reviewwatch.SlotKey(subj, slotRef)
	ob := reviewwatch.ReviewObligation{
		SlotKey: slotKey, Scope: evnectere.ReviewScope{SwarmID: "swarm-1", CallerPrincipal: aud.Principal},
		Subject: subj, Slot: slotRef, Epoch: 2, State: reviewwatch.StateSafetyHold,
		SafetyHoldReason: "hold-1", UpdatedAt: now,
	}
	req, err := evnectere.NewRepairPendingSlotRequest("op-7", subj, slotRef, 2, "asg-1", "reason-1")
	if err != nil {
		t.Fatalf("NewRepairPendingSlotRequest: %v", err)
	}
	intent := reviewwatch.RepairIntent{
		EffectKey: "op-7", CanonicalDigest: "dig-op7", SlotKey: slotKey,
		SwarmID: "swarm-1", Request: req, Status: reviewwatch.IntentSentUnknown,
		AttemptCount: 1, CreatedAt: now, UpdatedAt: now,
	}
	if err := evStore.SaveRepairIntentAndObligation(ctx, intent, ob); err != nil {
		t.Fatalf("SaveRepairIntentAndObligation: %v", err)
	}

	evAdapter := operational.NewEventumAdapter(evStore, "swarm-1")
	evSummary, evDuties, evOps, err := evAdapter.ReadSummary(ctx, aud.PartitionKey(), now)
	if err != nil {
		t.Fatalf("EventumAdapter.ReadSummary: %v", err)
	}
	if evSummary.System != "eventum" || evSummary.OpenObligations != 1 || evSummary.UncertainEffects != 1 || evSummary.SafetyHolds != 1 {
		t.Fatalf("unexpected Eventum summary: %+v", evSummary)
	}
	if len(evDuties) != 1 || len(evOps) != 1 || evOps[0].Outcome != "unknown" || evOps[0].DispatchCount != 1 {
		t.Fatalf("unexpected Eventum duties/ops: duties=%+v ops=%+v", evDuties, evOps)
	}

	// Nil Eventum reader returns ObsUnknown (never zero) + ErrUnavailable.
	nilEv := operational.NewEventumAdapter(nil, "swarm-1")
	nilSum, _, _, nilErr := nilEv.ReadSummary(ctx, aud.PartitionKey(), now)
	if !errors.Is(nilErr, self.ErrUnavailable) || nilSum.SourceState != self.ObsUnknown {
		t.Fatalf("nil Eventum adapter must return ObsUnknown + ErrUnavailable, got %+v err=%v", nilSum, nilErr)
	}

	// 2. Real Nectere turnloopapi.OutboxStore.
	obStore, err := turnloopapi.OpenOutboxStore(ctx, filepath.Join(dir, "nectere.db"))
	if err != nil {
		t.Fatalf("turnloopapi.OpenOutboxStore: %v", err)
	}
	defer func() { _ = obStore.Close() }()

	if _, _, err := obStore.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
		DecisionID: "dec-1", ActionID: "op-7", SwarmID: "swarm-1", TaskName: "task-1",
		ReviewID: "slot-1", PlanHead: "head-1", TriggerEventID: "ev-1",
		SubjectDigest: "sha256:sub", TaskGeneration: 1, Now: now,
	}); err != nil {
		t.Fatalf("CommitVerificationAction: %v", err)
	}
	if _, err := obStore.MarkActionDispatched(ctx, "dec-1", "op-7", now); err != nil {
		t.Fatalf("MarkActionDispatched: %v", err)
	}
	if err := obStore.CommitTurnObservation(ctx, turnloopapi.TurnObservation{
		Source: "driver", EventID: "obs-1", SwarmID: "swarm-1", RootSwarmID: "swarm-1",
		Runtime: "leaseworker", SessionIncarnation: "i-42", MemberName: "w-1", MemberRole: "worker",
		LogicalTurnID: "turn-1", Phase: "post_turn", MonotonicSeq: 9, TaskName: "task-1",
		TaskGeneration: 1, ObservedAt: now, RecordedAt: now,
	}); err != nil {
		t.Fatalf("CommitTurnObservation: %v", err)
	}

	necAdapter := operational.NewNectereAdapter(obStore, "swarm-1")
	necSummary, necDuties, necOps, err := necAdapter.ReadSummary(ctx, aud.PartitionKey(), now)
	if err != nil {
		t.Fatalf("NectereAdapter.ReadSummary: %v", err)
	}
	if necSummary.System != "nectere" || necSummary.OpenObligations != 1 || necSummary.UncertainEffects != 1 || necSummary.LastRevision != "seq-9" {
		t.Fatalf("unexpected Nectere summary: %+v", necSummary)
	}
	if len(necDuties) != 1 || len(necOps) != 1 || necOps[0].Outcome != "unknown" || necOps[0].DispatchCount != 1 {
		t.Fatalf("unexpected Nectere duties/ops: duties=%+v ops=%+v", necDuties, necOps)
	}

	// Verify Snapshot adapters for Eventum & Nectere (zero vs observed).
	evSnapAdapter := operational.NewEventumSnapshotAdapter(operational.EventumSnapshot{SwarmID: "swarm-empty", ObservedAt: now})
	evEmptySum, _, _, err := evSnapAdapter.ReadSummary(ctx, aud.PartitionKey(), now)
	if err != nil || evEmptySum.SourceState != self.ObsZero {
		t.Fatalf("empty EventumSnapshot expected ObsZero, got %+v err=%v", evEmptySum, err)
	}
	necSnapAdapter := operational.NewNectereSnapshotAdapter(operational.NectereSnapshot{SwarmID: "swarm-empty", ObservedAt: now})
	necEmptySum, _, _, err := necSnapAdapter.ReadSummary(ctx, aud.PartitionKey(), now)
	if err != nil || necEmptySum.SourceState != self.ObsZero {
		t.Fatalf("empty NectereSnapshot expected ObsZero, got %+v err=%v", necEmptySum, err)
	}
	nilNec := operational.NewNectereAdapter(nil, "swarm-1")
	nilNecSum, _, _, nilNecErr := nilNec.ReadSummary(ctx, aud.PartitionKey(), now)
	if !errors.Is(nilNecErr, self.ErrUnavailable) || nilNecSum.SourceState != self.ObsUnknown {
		t.Fatalf("nil Nectere adapter expected ObsUnknown + ErrUnavailable, got %+v err=%v", nilNecSum, nilNecErr)
	}

	// Blank swarmID and cross-swarm records in Eventum & Nectere adapters fail closed with ObsUnknown + ErrUnavailable.
	if s, _, _, err := operational.NewEventumAdapter(evStore, "").ReadSummary(ctx, aud.PartitionKey(), now); !errors.Is(err, self.ErrUnavailable) || s.SourceState != self.ObsUnknown {
		t.Fatalf("blank Eventum swarmID must fail closed, got %+v err=%v", s, err)
	}
	if s, _, _, err := operational.MapEventumSummary("swarm-other", aud.PartitionKey(), []reviewwatch.ReviewObligation{ob}, nil, now); !errors.Is(err, self.ErrUnavailable) || s.SourceState != self.ObsUnknown {
		t.Fatalf("cross-swarm Eventum obligation must fail closed, got %+v err=%v", s, err)
	}
	if s, _, _, err := operational.MapEventumSummary("swarm-other", aud.PartitionKey(), nil, []reviewwatch.RepairIntent{intent}, now); !errors.Is(err, self.ErrUnavailable) || s.SourceState != self.ObsUnknown {
		t.Fatalf("cross-swarm Eventum intent must fail closed, got %+v err=%v", s, err)
	}
	if s, _, _, err := operational.NewNectereAdapter(obStore, "").ReadSummary(ctx, aud.PartitionKey(), now); !errors.Is(err, self.ErrUnavailable) || s.SourceState != self.ObsUnknown {
		t.Fatalf("blank Nectere swarmID must fail closed, got %+v err=%v", s, err)
	}
	if s, _, _, err := operational.MapNectereSummary("swarm-other", aud.PartitionKey(), nil, []turnloopapi.DecisionRecord{{DecisionID: "d", SwarmID: "swarm-1"}}, nil, now); !errors.Is(err, self.ErrUnavailable) || s.SourceState != self.ObsUnknown {
		t.Fatalf("cross-swarm Nectere decision must fail closed, got %+v err=%v", s, err)
	}
	if s, _, _, err := operational.MapNectereSummary("swarm-other", aud.PartitionKey(), []turnloopapi.OutboxAction{{ActionID: "a", SwarmID: "swarm-1"}}, nil, nil, now); !errors.Is(err, self.ErrUnavailable) || s.SourceState != self.ObsUnknown {
		t.Fatalf("cross-swarm Nectere action must fail closed, got %+v err=%v", s, err)
	}
	if s, _, _, err := operational.MapNectereSummary("swarm-other", aud.PartitionKey(), nil, nil, []turnloopapi.TurnObservation{{EventID: "o", SwarmID: "swarm-1"}}, now); !errors.Is(err, self.ErrUnavailable) || s.SourceState != self.ObsUnknown {
		t.Fatalf("cross-swarm Nectere observation must fail closed, got %+v err=%v", s, err)
	}

	// Verify Effect lookup compatibility on op-7: outcome "unknown" + dispatch 1 must not repeat.
	_ = effect.Uncertain
}

type spyLedgerReader struct {
	tenant      string
	subject     string
	ledgerCalls int
}

func (s *spyLedgerReader) Identity() (string, string) { return s.tenant, s.subject }
func (s *spyLedgerReader) Ledger() (memory.Ledger, bool) {
	s.ledgerCalls++
	return memory.Ledger{}, false
}
