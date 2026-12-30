package adaptertest

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	evcontract "github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/memory"
)

// ReceiverWithExecs extends ada.Receiver with execution-count inspection.
type ReceiverWithExecs interface {
	ada.Receiver
	Executions(opID string) int
}

// ReceiverOptions configures one live backend receiver bound to a real WAL store.
type ReceiverOptions struct {
	StorePath           string
	Port                evnectere.ReviewPort
	Clock               evcontract.Clock
	DefaultSwarmID      string
	CallerPrincipal     string
	DefaultCost         int64
	DisableDurableDedup bool
	FaultBeforePort     func(ctx context.Context, opID string) error
	FaultAfterPort      func(ctx context.Context, opID string) error
}

// Capabilities explicitly declares deliberate backend-specific semantics from
// r_receipt_v2 so the differential suite verifies rather than erases them.
type Capabilities struct {
	// SupportsDigestConflict reports whether replaying an opID with a modified
	// payload triggers a canonical-digest conflict error (eventum: true, nectere: false).
	SupportsDigestConflict bool
	// PrePortFaultProvesAbsentWithoutPort reports whether a crash after pre-port
	// local state persistence proves ProvenAbsent without a port (eventum: true
	// via IntentPrepared, nectere: false via OutboxDispatched -> Uncertain).
	PrePortFaultProvesAbsentWithoutPort bool
	// AllowsTerminalSendReplay reports whether Send with DisableDurableDedup=true
	// succeeds against an already-applied opID (eventum: true [Execs==2],
	// nectere: false [ErrIllegalTransition, Execs==1]).
	AllowsTerminalSendReplay bool
	// ValidatesPayloadBeforeDedup reports whether Send parses/validates JSON
	// payloads before durable dedup short-circuit (eventum: true, nectere: false).
	ValidatesPayloadBeforeDedup bool
	// TrimsOperationID reports whether Send/Lookup trim whitespace on opID for
	// local keys and Executions tracking (eventum: false pre-a_event, nectere: true).
	TrimsOperationID bool
	// RejectsUnknownRepairOutcome reports whether Send fails closed on an
	// unrecognized non-RepairUnknown RepairOutcome (eventum: false pre-a_event, nectere: true).
	RejectsUnknownRepairOutcome bool
	// ExpectedLocalReceiptPrefix is the fallback ReceiptRef prefix on local sends.
	ExpectedLocalReceiptPrefix string
	// ExpectedPortReceiptPrefix is the fallback ReceiptRef prefix when a port
	// returns an empty ReceiptDigest.
	ExpectedPortReceiptPrefix string
}

// PagedSourceOptions configures a read-only PagedSource over StorePath.
type PagedSourceOptions struct {
	StorePath string
	SwarmID   string
	Audience  ada.Audience
	Port      evnectere.ReviewPort
}

// Target binds one real adapter backend (Eventum or Nectere) to RunContractSuite.
type Target struct {
	Name                string
	Capabilities        Capabilities
	NewNilStoreReceiver func() error
	OpenReceiver        func(t *testing.T, opts ReceiverOptions) (rx ReceiverWithExecs, closeStore func())
	// MakePayload builds a valid backend JSON payload. When proj != nil it encodes
	// the real loopback ReviewSlotProjection; variant distinguishes distinct
	// payloads (e.g. "primary", "alt") for digest-conflict checks.
	MakePayload     func(t *testing.T, swarmID string, proj *evnectere.ReviewSlotProjection, variant string) string
	OpenPagedSource func(t *testing.T, opts PagedSourceOptions) (memory.PagedSource, error)
	// SeedPagedStore optionally populates storePath with >= 4 records (at least 1
	// open and 2 closed) and returns (minRecords, openRecordKey, closeOpen).
	SeedPagedStore func(t *testing.T, storePath, swarmID string) (total int, openRecordKey string, closeOpen func(t *testing.T))
}

// RunContractSuite executes the 5 store-local/stub-port parts of the shared
// differential contract suite without requiring a live Nectere ReviewHost.
// Call RunObligationHostCrashRecovery (or loopbacktest.RunContractSuite) to
// execute the 6th live ReviewHost crash-recovery section.
func RunContractSuite(t *testing.T, target Target) {
	t.Helper()
	if target.OpenReceiver == nil || target.MakePayload == nil || target.NewNilStoreReceiver == nil {
		t.Fatal("adaptertest.RunContractSuite: NewNilStoreReceiver, OpenReceiver, and MakePayload are required")
	}

	t.Run("ValidationAndEdgeCases", func(t *testing.T) {
		runValidationAndEdgeCases(t, target)
	})
	t.Run("CostAndReceiptProvenance", func(t *testing.T) {
		runCostAndReceiptProvenance(t, target)
	})
	t.Run("DurableDedupAndTerminalReplay", func(t *testing.T) {
		runDurableDedupAndTerminalReplay(t, target)
	})
	t.Run("PortOutcomesAndUnknownEffect", func(t *testing.T) {
		runPortOutcomesAndUnknownEffect(t, target)
	})
	t.Run("PagedSourceReadOnly", func(t *testing.T) {
		runPagedSourceReadOnly(t, target)
	})
}

// RunObligationHostCrashRecovery executes the live loopback ReviewPort crash-
// recovery section of the shared differential contract suite using startPort
// (supplied by adapters/nectere/internal/loopbacktest).
func RunObligationHostCrashRecovery(t *testing.T, target Target, startPort func(t *testing.T, principal, bearer string) LoopbackHandle) {
	t.Helper()
	if target.OpenReceiver == nil || target.MakePayload == nil || target.NewNilStoreReceiver == nil {
		t.Fatal("adaptertest.RunObligationHostCrashRecovery: NewNilStoreReceiver, OpenReceiver, and MakePayload are required")
	}
	if startPort == nil {
		t.Fatal("adaptertest.RunObligationHostCrashRecovery: startPort is required")
	}
	t.Run("ObligationHostCrashRecovery", func(t *testing.T) {
		runObligationHostCrashRecovery(t, target, startPort)
	})
}

func makeSlot(opID, payload string, maxCost int64) ada.OutboxSlot {
	return ada.OutboxSlot{
		OperationID: opID,
		DecisionID:  "dec-" + strings.TrimSpace(opID),
		SlotName:    "slot-1",
		ActionKind:  "repair",
		Payload:     payload,
		Destination: "adapter-contract",
		Purpose:     "repair",
		InputDigest: "sha256:in-" + strings.TrimSpace(opID),
		MaxCost:     maxCost,
	}
}

func runValidationAndEdgeCases(t *testing.T, target Target) {
	if err := target.NewNilStoreReceiver(); err == nil {
		t.Fatalf("%s: NewReceiver with nil store succeeded, want error", target.Name)
	}

	dbPath := filepath.Join(t.TempDir(), "val.db")
	rx, closeStore := target.OpenReceiver(t, ReceiverOptions{
		StorePath:      dbPath,
		DefaultSwarmID: "swm-val",
		DefaultCost:    10,
		Clock:          NewFixedClock(time.Time{}),
	})
	defer closeStore()

	ctx := t.Context()
	cancelled, cancel := context.WithCancel(ctx)
	cancel()

	validPayload := target.MakePayload(t, "swm-val", nil, "primary")
	if _, err := rx.Send(cancelled, makeSlot("op-cancel", validPayload, 20)); !errors.Is(err, context.Canceled) {
		t.Fatalf("%s: Send(cancelled) err = %v, want context.Canceled", target.Name, err)
	}
	if lk, _, err := rx.Lookup(cancelled, "op-cancel"); !errors.Is(err, context.Canceled) || lk != effect.Uncertain {
		t.Fatalf("%s: Lookup(cancelled) = (%q, %v), want (Uncertain, context.Canceled)", target.Name, lk, err)
	}

	for _, blank := range []string{"", "   "} {
		if _, err := rx.Send(ctx, makeSlot(blank, validPayload, 20)); err == nil {
			t.Fatalf("%s: Send(blank %q) succeeded, want error", target.Name, blank)
		}
		if lk, _, err := rx.Lookup(ctx, blank); err == nil || lk != effect.Uncertain {
			t.Fatalf("%s: Lookup(blank %q) = (%q, %v), want (Uncertain, err)", target.Name, blank, lk, err)
		}
	}

	if _, err := rx.Send(ctx, makeSlot("op-bad-json", "{not-valid-json", 20)); err == nil {
		t.Fatalf("%s: Send(malformed json) succeeded, want error", target.Name)
	}
	if got := rx.Executions("op-bad-json"); got != 0 {
		t.Fatalf("%s: Executions(op-bad-json) = %d, want 0", target.Name, got)
	}

	// Whitespace-padded operation ID behavior gated by TrimsOperationID.
	rawPad := "  op-pad-1  "
	rcptPad, err := rx.Send(ctx, makeSlot(rawPad, validPayload, 20))
	if err != nil || !rcptPad.Applied {
		t.Fatalf("%s: Send(padded opID) = (%+v, %v), want Applied", target.Name, rcptPad, err)
	}
	wantKey := rawPad
	if target.Capabilities.TrimsOperationID {
		wantKey = "op-pad-1"
	}
	if rcptPad.OperationID != wantKey {
		t.Fatalf("%s: padded rcpt.OperationID = %q, want %q", target.Name, rcptPad.OperationID, wantKey)
	}
	if got := rx.Executions(wantKey); got != 1 {
		t.Fatalf("%s: Executions(%q) = %d, want 1", target.Name, wantKey, got)
	}
	if lk, _, err := rx.Lookup(ctx, rawPad); err != nil || lk != effect.Applied {
		t.Fatalf("%s: Lookup(padded opID) = (%q, %v), want Applied", target.Name, lk, err)
	}

	// Replayed terminal op with malformed or altered JSON payload.
	opReplay := "op-replay-val"
	if rcpt, err := rx.Send(ctx, makeSlot(opReplay, validPayload, 20)); err != nil || !rcpt.Applied {
		t.Fatalf("%s: initial Send(%q) = (%+v, %v)", target.Name, opReplay, rcpt, err)
	}
	_, malErr := rx.Send(ctx, makeSlot(opReplay, "{broken-json", 20))
	if target.Capabilities.ValidatesPayloadBeforeDedup {
		if malErr == nil {
			t.Fatalf("%s: expected malformed JSON error before dedup", target.Name)
		}
	} else if malErr != nil {
		t.Fatalf("%s: expected dedup short-circuit before payload parse, got %v", target.Name, malErr)
	}

	altPayload := target.MakePayload(t, "swm-val", nil, "alt")
	_, altErr := rx.Send(ctx, makeSlot(opReplay, altPayload, 20))
	if target.Capabilities.SupportsDigestConflict {
		if altErr == nil {
			t.Fatalf("%s: expected digest conflict error on altered payload", target.Name)
		}
	} else if altErr != nil {
		t.Fatalf("%s: expected dedup replay without digest conflict, got %v", target.Name, altErr)
	}
	if got := rx.Executions(opReplay); got != 1 {
		t.Fatalf("%s: Executions(%q) after replays = %d, want 1", target.Name, opReplay, got)
	}
}

func runCostAndReceiptProvenance(t *testing.T, target Target) {
	ctx := t.Context()
	payload := target.MakePayload(t, "swm-cost", nil, "primary")

	cases := []struct {
		name        string
		defaultCost int64
		maxCost     int64
		wantSend    int64
		wantLookup  int64
	}{
		{name: "default_under_cap", defaultCost: 10, maxCost: 20, wantSend: 10, wantLookup: 10},
		{name: "default_over_cap", defaultCost: 25, maxCost: 20, wantSend: 20, wantLookup: 25},
		{name: "default_zero_pos_cap", defaultCost: 0, maxCost: 20, wantSend: 20, wantLookup: 0},
		{name: "zero_cap_pos_default", defaultCost: 5, maxCost: 0, wantSend: 5, wantLookup: 5},
		{name: "neg_cap_pos_default", defaultCost: 5, maxCost: -1, wantSend: 5, wantLookup: 5},
		{name: "zero_cap_zero_default", defaultCost: 0, maxCost: 0, wantSend: 0, wantLookup: 0},
		{name: "neg_default_pos_cap", defaultCost: -3, maxCost: 15, wantSend: 15, wantLookup: 0},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dbPath := filepath.Join(t.TempDir(), fmt.Sprintf("cost-%d.db", i))
			rx, closeStore := target.OpenReceiver(t, ReceiverOptions{
				StorePath:      dbPath,
				DefaultSwarmID: "swm-cost",
				DefaultCost:    tc.defaultCost,
				Clock:          NewFixedClock(time.Time{}),
			})
			defer closeStore()

			opID := fmt.Sprintf("op-cost-%d", i)
			rcpt, err := rx.Send(ctx, makeSlot(opID, payload, tc.maxCost))
			if err != nil || !rcpt.Applied || rcpt.Rejected {
				t.Fatalf("%s: Send = (%+v, %v), want Applied", tc.name, rcpt, err)
			}
			if rcpt.ActualCost != tc.wantSend {
				t.Fatalf("%s: Send ActualCost = %d, want %d", tc.name, rcpt.ActualCost, tc.wantSend)
			}
			if wantPref := target.Capabilities.ExpectedLocalReceiptPrefix; wantPref != "" && !strings.HasPrefix(rcpt.ReceiptRef, wantPref) {
				t.Fatalf("%s: local ReceiptRef = %q, want prefix %q", tc.name, rcpt.ReceiptRef, wantPref)
			}
			lk, lrcpt, err := rx.Lookup(ctx, opID)
			if err != nil || lk != effect.Applied || lrcpt.ActualCost != tc.wantLookup {
				t.Fatalf("%s: Lookup = (%q, %+v, %v), want Applied cost=%d", tc.name, lk, lrcpt, err, tc.wantLookup)
			}
		})
	}

	// Port receipt prefix fallback (empty ReceiptDigest) vs explicit digest preservation.
	t.Run("port_receipt_provenance", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "port-prov.db")
		stub := NewStubReviewPort(evnectere.RepairApplied, "")
		rx, closeStore := target.OpenReceiver(t, ReceiverOptions{
			StorePath:      dbPath,
			Port:           stub,
			DefaultSwarmID: "swm-cost",
			DefaultCost:    8,
			Clock:          NewFixedClock(time.Time{}),
		})
		defer closeStore()

		rcptFallback, err := rx.Send(ctx, makeSlot("op-port-fallback", payload, 15))
		if err != nil || !rcptFallback.Applied {
			t.Fatalf("Send(empty digest) = (%+v, %v)", rcptFallback, err)
		}
		if wantPref := target.Capabilities.ExpectedPortReceiptPrefix; wantPref != "" {
			// On Eventum, local fallback and port fallback share "evtm:"; on Nectere, Send uses "nectere-ob:" while Lookup uses "nectere-rp:".
			localPref := target.Capabilities.ExpectedLocalReceiptPrefix
			if !strings.HasPrefix(rcptFallback.ReceiptRef, wantPref) && (localPref == "" || !strings.HasPrefix(rcptFallback.ReceiptRef, localPref)) {
				t.Fatalf("port fallback ReceiptRef = %q, want prefix %q or %q", rcptFallback.ReceiptRef, wantPref, localPref)
			}
		}

		stub.SetOutcome(evnectere.RepairApplied, "sha256:explicit-port-ref", "")
		rcptExplicit, err := rx.Send(ctx, makeSlot("op-port-explicit", payload, 15))
		if err != nil || !rcptExplicit.Applied || rcptExplicit.ReceiptRef != "sha256:explicit-port-ref" {
			t.Fatalf("Send(explicit digest) = (%+v, %v), want ReceiptRef sha256:explicit-port-ref", rcptExplicit, err)
		}

		stub.SetOutcome(evnectere.RepairBlocked, "sha256:blocked-ref", "policy_denied")
		rcptRej, err := rx.Send(ctx, makeSlot("op-port-rejected", payload, 15))
		if err != nil || !rcptRej.Rejected || rcptRej.Applied || rcptRej.ActualCost != 0 {
			t.Fatalf("Send(blocked) = (%+v, %v), want Rejected ActualCost=0", rcptRej, err)
		}
		lk, lrcpt, err := rx.Lookup(ctx, "op-port-rejected")
		if err != nil || lk != effect.Rejected || lrcpt.ActualCost != 0 {
			t.Fatalf("Lookup(blocked) = (%q, %+v, %v), want Rejected ActualCost=0", lk, lrcpt, err)
		}
	})
}

func runDurableDedupAndTerminalReplay(t *testing.T, target Target) {
	ctx := t.Context()
	payload := target.MakePayload(t, "swm-dedup", nil, "primary")

	// 1. Durable dedup enabled: second Send returns Applied with Executions==1 and 1 port call.
	db1 := filepath.Join(t.TempDir(), "dedup.db")
	stub := NewStubReviewPort(evnectere.RepairApplied, "sha256:dedup-ref")
	rxDedup, closeDedup := target.OpenReceiver(t, ReceiverOptions{
		StorePath:      db1,
		Port:           stub,
		DefaultSwarmID: "swm-dedup",
		DefaultCost:    10,
		Clock:          NewFixedClock(time.Time{}),
	})
	defer closeDedup()

	if !rxDedup.DurableDeduplication() {
		t.Fatalf("%s: DurableDeduplication() = false, want true", target.Name)
	}
	slot := makeSlot("op-dedup-1", payload, 20)
	r1, err := rxDedup.Send(ctx, slot)
	if err != nil || !r1.Applied {
		t.Fatalf("%s: first Send = (%+v, %v)", target.Name, r1, err)
	}
	r2, err := rxDedup.Send(ctx, slot)
	if err != nil || !r2.Applied || r2.ReceiptRef != r1.ReceiptRef {
		t.Fatalf("%s: dedup replay Send = (%+v, %v), want same Applied receipt", target.Name, r2, err)
	}
	if rxDedup.Executions("op-dedup-1") != 1 || stub.RepairCalls() != 1 {
		t.Fatalf("%s: dedup replay execs=%d portCalls=%d, want 1/1", target.Name, rxDedup.Executions("op-dedup-1"), stub.RepairCalls())
	}

	// 2. DisableDurableDedup=true: terminal replay behavior gated by AllowsTerminalSendReplay.
	db2 := filepath.Join(t.TempDir(), "nodedup.db")
	rxNoDedup, closeNoDedup := target.OpenReceiver(t, ReceiverOptions{
		StorePath:           db2,
		DefaultSwarmID:      "swm-dedup",
		DefaultCost:         10,
		DisableDurableDedup: true,
		Clock:               NewFixedClock(time.Time{}),
	})
	defer closeNoDedup()

	if rxNoDedup.DurableDeduplication() {
		t.Fatalf("%s: DurableDeduplication() with DisableDurableDedup = true, want false", target.Name)
	}
	slotND := makeSlot("op-nodedup-term", payload, 20)
	if rcpt, err := rxNoDedup.Send(ctx, slotND); err != nil || !rcpt.Applied {
		t.Fatalf("%s: initial non-dedup Send = (%+v, %v)", target.Name, rcpt, err)
	}
	_, errSecond := rxNoDedup.Send(ctx, slotND)
	if target.Capabilities.AllowsTerminalSendReplay {
		if errSecond != nil || rxNoDedup.Executions("op-nodedup-term") != 2 {
			t.Fatalf("%s: expected terminal replay Execs==2, got err=%v execs=%d", target.Name, errSecond, rxNoDedup.Executions("op-nodedup-term"))
		}
	} else {
		if errSecond == nil || rxNoDedup.Executions("op-nodedup-term") != 1 {
			t.Fatalf("%s: expected illegal-transition error with Execs==1, got err=%v execs=%d", target.Name, errSecond, rxNoDedup.Executions("op-nodedup-term"))
		}
	}

	// 3. Non-dedup Uncertain hold preserves BudgetLedger.Held().
	dirHold := t.TempDir()
	dbHold := filepath.Join(dirHold, "hold.db")
	obDir := filepath.Join(dirHold, "ada-hold")
	scope := mater.Scope{Tenant: "catena", Application: "contract-hold", Subject: "swm-dedup", Kind: mater.Obligation}
	manifest := TestManifest(scope)
	crashAfter := errors.New("simulated crash after send before local resolution")

	rxHold, closeHold := target.OpenReceiver(t, ReceiverOptions{
		StorePath:           dbHold,
		DefaultSwarmID:      "swm-dedup",
		DefaultCost:         10,
		DisableDurableDedup: true,
		FaultAfterPort:      func(context.Context, string) error { return crashAfter },
		Clock:               NewFixedClock(time.Time{}),
	})
	defer closeHold()

	obStore, err := ada.OpenDurableStore(obDir, scope, 50)
	if err != nil {
		t.Fatalf("OpenDurableStore(hold) failed: %v", err)
	}
	oh, err := ada.NewObligationHost(ada.ObligationConfig{Store: obStore, Manifest: manifest, Receiver: rxHold})
	if err != nil {
		t.Fatalf("NewObligationHost(hold) failed: %v", err)
	}
	key := mater.RequestKey{Scope: scope, AuthSource: "operator", RequestID: "hold-req-1"}
	bind := mater.RequestBinding{Destination: target.Name, Conversation: "conv-hold", Purpose: "repair", BodyDigest: "sha256:hold-1"}
	spec := ada.IntakeSpec{SlotName: "hold-slot", ActionKind: "repair", Payload: payload, MaxCost: 25, InputDigest: "sha256:hold-in"}
	if _, _, err := oh.Submit(key, bind, spec); err != nil {
		t.Fatalf("Submit(hold) failed: %v", err)
	}
	runErr := make(chan error, 1)
	go func() { runErr <- oh.Run(ctx) }()
	WaitSlots(t, obStore, 1)

	if _, err := oh.DispatchPlanned(ctx, FinalizedGate(t), mater.NewPurposeProof(scope, bind.Purpose, spec.InputDigest)); !errors.Is(err, crashAfter) {
		t.Fatalf("DispatchPlanned(hold) err = %v, want %v", err, crashAfter)
	}
	if err := oh.Drain(ctx); err != nil {
		t.Fatalf("Drain(hold) failed: %v", err)
	}
	if err := <-runErr; err != nil {
		t.Fatalf("Run(hold) failed: %v", err)
	}
	outcomes, err := oh.ReconcileSending(ctx, true)
	if err != nil {
		t.Fatalf("ReconcileSending(hold) failed: %v", err)
	}
	if len(outcomes) != 1 || outcomes[0].Lookup != effect.Uncertain || outcomes[0].Disposition != effect.Hold || outcomes[0].Status != ada.SlotHeld {
		t.Fatalf("%s: ReconcileSending(hold) = %+v, want Uncertain/Hold/SlotHeld", target.Name, outcomes)
	}
	if got := obStore.Budget().Held(); got != 25 {
		t.Fatalf("%s: Budget().Held() = %d, want 25 (preserved on uncertain hold)", target.Name, got)
	}
}

func runPortOutcomesAndUnknownEffect(t *testing.T, target Target) {
	ctx := t.Context()
	payload := target.MakePayload(t, "swm-outcomes", nil, "primary")

	outcomeCases := []struct {
		name         string
		outcome      evnectere.RepairOutcome
		wantApplied  bool
		wantRejected bool
		wantLookup   effect.Lookup
	}{
		{name: "applied", outcome: evnectere.RepairApplied, wantApplied: true, wantLookup: effect.Applied},
		{name: "already_filled", outcome: evnectere.RepairAlreadyFilled, wantApplied: true, wantLookup: effect.Applied},
		{name: "blocked", outcome: evnectere.RepairBlocked, wantRejected: true, wantLookup: effect.Rejected},
		{name: "superseded", outcome: evnectere.RepairSuperseded, wantRejected: true, wantLookup: effect.Rejected},
	}

	for _, tc := range outcomeCases {
		t.Run(tc.name, func(t *testing.T) {
			dbPath := filepath.Join(t.TempDir(), tc.name+".db")
			stub := NewStubReviewPort(tc.outcome, "sha256:ref-"+tc.name)
			rx, closeStore := target.OpenReceiver(t, ReceiverOptions{
				StorePath:      dbPath,
				Port:           stub,
				DefaultSwarmID: "swm-outcomes",
				DefaultCost:    10,
				Clock:          NewFixedClock(time.Time{}),
			})
			defer closeStore()

			opID := "op-out-" + tc.name
			rcpt, err := rx.Send(ctx, makeSlot(opID, payload, 20))
			if err != nil {
				t.Fatalf("%s/%s: Send error = %v", target.Name, tc.name, err)
			}
			if rcpt.Applied != tc.wantApplied || rcpt.Rejected != tc.wantRejected {
				t.Fatalf("%s/%s: receipt = %+v, want applied=%v rejected=%v", target.Name, tc.name, rcpt, tc.wantApplied, tc.wantRejected)
			}
			if tc.wantRejected && rcpt.ActualCost != 0 {
				t.Fatalf("%s/%s: rejected ActualCost = %d, want 0", target.Name, tc.name, rcpt.ActualCost)
			}
			if tc.wantApplied && rcpt.ActualCost != 10 {
				t.Fatalf("%s/%s: applied ActualCost = %d, want 10", target.Name, tc.name, rcpt.ActualCost)
			}
			lk, _, err := rx.Lookup(ctx, opID)
			if err != nil || lk != tc.wantLookup {
				t.Fatalf("%s/%s: Lookup = (%q, %v), want %q", target.Name, tc.name, lk, err, tc.wantLookup)
			}
		})
	}

	t.Run("repair_unknown", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "unknown.db")
		stub := NewStubReviewPort(evnectere.RepairUnknown, "")
		rx, closeStore := target.OpenReceiver(t, ReceiverOptions{
			StorePath:      dbPath,
			Port:           stub,
			DefaultSwarmID: "swm-outcomes",
			DefaultCost:    10,
			Clock:          NewFixedClock(time.Time{}),
		})
		opID := "op-out-unknown"
		if _, err := rx.Send(ctx, makeSlot(opID, payload, 20)); err == nil {
			closeStore()
			t.Fatalf("%s: Send(RepairUnknown) succeeded, want error", target.Name)
		}
		closeStore()

		rxLocal, closeLocal := target.OpenReceiver(t, ReceiverOptions{
			StorePath:      dbPath,
			DefaultSwarmID: "swm-outcomes",
			DefaultCost:    10,
		})
		defer closeLocal()
		if lk, _, err := rxLocal.Lookup(ctx, opID); err != nil || lk != effect.Uncertain {
			t.Fatalf("%s: Lookup after RepairUnknown = (%q, %v), want Uncertain", target.Name, lk, err)
		}
	})

	t.Run("unrecognized_outcome_v2", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "unknown-v2.db")
		stub := NewStubReviewPort(evnectere.RepairOutcome("unknown_v2"), "")
		rx, closeStore := target.OpenReceiver(t, ReceiverOptions{
			StorePath:      dbPath,
			Port:           stub,
			DefaultSwarmID: "swm-outcomes",
			DefaultCost:    10,
			Clock:          NewFixedClock(time.Time{}),
		})
		opID := "op-out-unknown-v2"
		rcpt, err := rx.Send(ctx, makeSlot(opID, payload, 20))
		closeStore()

		if target.Capabilities.RejectsUnknownRepairOutcome {
			if err == nil {
				t.Fatalf("%s: Send(unknown_v2) succeeded, want fail-closed error", target.Name)
			}
		} else if err == nil && (rcpt.Applied || rcpt.Rejected || rcpt.ActualCost != 0) {
			t.Fatalf("%s: Send(unknown_v2) = %+v, must never mark Applied/Rejected or charge cost", target.Name, rcpt)
		}

		rxLocal, closeLocal := target.OpenReceiver(t, ReceiverOptions{
			StorePath:      dbPath,
			DefaultSwarmID: "swm-outcomes",
			DefaultCost:    10,
		})
		defer closeLocal()
		if lk, _, lerr := rxLocal.Lookup(ctx, opID); lerr != nil || lk != effect.Uncertain {
			t.Fatalf("%s: Lookup after unknown_v2 = (%q, %v), want Uncertain", target.Name, lk, lerr)
		}
	})
}

func runObligationHostCrashRecovery(t *testing.T, target Target, startPort func(t *testing.T, principal, bearer string) LoopbackHandle) {
	ctx := t.Context()
	gate := FinalizedGate(t)

	// (a) Missing row Lookup (with and without live loopback port) + unauthorized bearer fail-closed.
	t.Run("missing_and_unauthorized", func(t *testing.T) {
		lp := startPort(t, "ada-contract-adapter", "contract-token")
		swarmID := lp.SwarmID
		dbPath := filepath.Join(t.TempDir(), "miss.db")
		rxNoPort, closeNoPort := target.OpenReceiver(t, ReceiverOptions{
			StorePath:       dbPath,
			DefaultSwarmID:  swarmID,
			CallerPrincipal: lp.Principal,
			DefaultCost:     10,
		})
		if lk, _, err := rxNoPort.Lookup(ctx, "op-missing-local"); err != nil || lk != effect.ProvenAbsent {
			closeNoPort()
			t.Fatalf("%s: missing Lookup(port=nil) = (%q, %v), want ProvenAbsent", target.Name, lk, err)
		}
		closeNoPort()

		cp := NewCountingReviewPort(lp.Client)
		rxPort, closePort := target.OpenReceiver(t, ReceiverOptions{
			StorePath:       dbPath,
			Port:            cp,
			DefaultSwarmID:  swarmID,
			CallerPrincipal: lp.Principal,
			DefaultCost:     10,
		})
		if lk, _, err := rxPort.Lookup(ctx, "op-missing-remote"); err != nil || lk != effect.ProvenAbsent || cp.LookupCalls() != 1 {
			closePort()
			t.Fatalf("%s: missing Lookup(port!=nil) = (%q, %v, calls=%d), want ProvenAbsent/1", target.Name, lk, err, cp.LookupCalls())
		}
		closePort()

		unauthPort := lp.NewUnauthorizedClient(t, "bad-token")
		projUnauth := lp.CreateRepairableSlot(t, "task-unauth", "deliv-unauth", "loss_unauth")
		rxUnauth, closeUnauth := target.OpenReceiver(t, ReceiverOptions{
			StorePath:       dbPath,
			Port:            unauthPort,
			DefaultSwarmID:  swarmID,
			CallerPrincipal: lp.Principal,
			DefaultCost:     10,
		})
		defer closeUnauth()
		if _, err := rxUnauth.Send(ctx, makeSlot("op-unauth", target.MakePayload(t, swarmID, &projUnauth, "primary"), 20)); err == nil {
			t.Fatalf("%s: Send with unauthorized bearer succeeded, want error", target.Name)
		}
		if lk, _, err := rxUnauth.Lookup(ctx, "op-unauth"); err == nil || lk != effect.Uncertain {
			t.Fatalf("%s: Lookup with unauthorized bearer = (%q, %v), want (Uncertain, err)", target.Name, lk, err)
		}
	})

	// (b) Ada AfterMarkSending crash -> ProvenAbsent -> RetrySame -> single SlotApplied (1 port call).
	t.Run("after_mark_sending", func(t *testing.T) {
		lp := startPort(t, "ada-contract-adapter", "contract-token")
		swarmID := lp.SwarmID
		scope := mater.Scope{Tenant: "catena", Application: "contract-crash", Subject: swarmID, Kind: mater.Obligation}
		manifest := TestManifest(scope)
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "mark.db")
		obDir := filepath.Join(dir, "ob")
		proj := lp.CreateRepairableSlot(t, "task-mark-sending", "deliv-mark", "loss_mark")
		cp := NewCountingReviewPort(lp.Client)
		crashMark := errors.New("crash after MarkSending before receiver Send")

		rx1, close1 := target.OpenReceiver(t, ReceiverOptions{
			StorePath: dbPath, Port: cp, DefaultSwarmID: swarmID, CallerPrincipal: lp.Principal, DefaultCost: 10,
		})
		ob1, err := ada.OpenDurableStore(obDir, scope, 100)
		if err != nil {
			close1()
			t.Fatalf("OpenDurableStore: %v", err)
		}
		oh1, err := ada.NewObligationHost(ada.ObligationConfig{
			Store: ob1, Manifest: manifest, Receiver: rx1,
			Faults: &ada.ObligationFaults{AfterMarkSending: func(string) error { return crashMark }},
		})
		if err != nil {
			close1()
			t.Fatalf("NewObligationHost: %v", err)
		}
		key := mater.RequestKey{Scope: scope, AuthSource: "op", RequestID: "mark-req-1"}
		bind := mater.RequestBinding{Destination: target.Name, Conversation: "c-mark", Purpose: "repair", BodyDigest: "sha256:m1"}
		spec := ada.IntakeSpec{SlotName: "s-mark", ActionKind: "repair", Payload: target.MakePayload(t, swarmID, &proj, "primary"), MaxCost: 20, InputDigest: "sha256:mi1"}
		if _, _, err := oh1.Submit(key, bind, spec); err != nil {
			close1()
			t.Fatalf("Submit: %v", err)
		}
		runErr := make(chan error, 1)
		go func() { runErr <- oh1.Run(ctx) }()
		WaitSlots(t, ob1, 1)
		if _, err := oh1.DispatchPlanned(ctx, gate, mater.NewPurposeProof(scope, bind.Purpose, spec.InputDigest)); !errors.Is(err, crashMark) {
			t.Fatalf("DispatchPlanned err = %v, want %v", err, crashMark)
		}
		_ = oh1.Drain(ctx)
		_ = <-runErr
		close1()
		if cp.RepairCalls() != 0 {
			t.Fatalf("%s: RepairCalls before crash = %d, want 0", target.Name, cp.RepairCalls())
		}

		rx2, close2 := target.OpenReceiver(t, ReceiverOptions{
			StorePath: dbPath, Port: cp, DefaultSwarmID: swarmID, CallerPrincipal: lp.Principal, DefaultCost: 10,
		})
		defer close2()
		ob2, err := ada.OpenDurableStore(obDir, scope, 100)
		if err != nil {
			t.Fatalf("reopen OpenDurableStore: %v", err)
		}
		oh2, err := ada.NewObligationHost(ada.ObligationConfig{Store: ob2, Manifest: manifest, Receiver: rx2})
		if err != nil {
			t.Fatalf("reopen NewObligationHost: %v", err)
		}
		outcomes, err := oh2.ReconcileSending(ctx, true)
		if err != nil {
			t.Fatalf("ReconcileSending: %v", err)
		}
		if len(outcomes) != 1 || outcomes[0].Lookup != effect.ProvenAbsent || outcomes[0].Disposition != effect.RetrySame || outcomes[0].Status != ada.SlotApplied {
			t.Fatalf("%s: AfterMarkSending reconcile = %+v, want ProvenAbsent/RetrySame/SlotApplied", target.Name, outcomes)
		}
		if cp.RepairCalls() != 1 {
			t.Fatalf("%s: RepairCalls after recovery = %d, want 1", target.Name, cp.RepairCalls())
		}
	})

	// (c) FaultBeforePort -> pre-port standalone Lookup check + live loopback recovery (1 port call).
	t.Run("fault_before_port", func(t *testing.T) {
		lp := startPort(t, "ada-contract-adapter", "contract-token")
		swarmID := lp.SwarmID
		scope := mater.Scope{Tenant: "catena", Application: "contract-crash", Subject: swarmID, Kind: mater.Obligation}
		manifest := TestManifest(scope)
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "before-port.db")
		obDir := filepath.Join(dir, "ob")
		proj := lp.CreateRepairableSlot(t, "task-before-port", "deliv-bp", "loss_bp")
		cp := NewCountingReviewPort(lp.Client)
		crashBP := errors.New("crash before ReviewPort invoke")

		rx1, close1 := target.OpenReceiver(t, ReceiverOptions{
			StorePath: dbPath, Port: cp, DefaultSwarmID: swarmID, CallerPrincipal: lp.Principal, DefaultCost: 12,
			FaultBeforePort: func(context.Context, string) error { return crashBP },
		})
		ob1, _ := ada.OpenDurableStore(obDir, scope, 100)
		oh1, _ := ada.NewObligationHost(ada.ObligationConfig{Store: ob1, Manifest: manifest, Receiver: rx1})
		key := mater.RequestKey{Scope: scope, AuthSource: "op", RequestID: "bp-req-1"}
		bind := mater.RequestBinding{Destination: target.Name, Conversation: "c-bp", Purpose: "repair", BodyDigest: "sha256:bp1"}
		spec := ada.IntakeSpec{SlotName: "s-bp", ActionKind: "repair", Payload: target.MakePayload(t, swarmID, &proj, "primary"), MaxCost: 20, InputDigest: "sha256:bpi1"}
		if _, _, err := oh1.Submit(key, bind, spec); err != nil {
			close1()
			t.Fatalf("Submit: %v", err)
		}
		runErr := make(chan error, 1)
		go func() { runErr <- oh1.Run(ctx) }()
		WaitSlots(t, ob1, 1)
		opID := ob1.Slots()[0].OperationID
		if _, err := oh1.DispatchPlanned(ctx, gate, mater.NewPurposeProof(scope, bind.Purpose, spec.InputDigest)); !errors.Is(err, crashBP) {
			t.Fatalf("DispatchPlanned err = %v, want %v", err, crashBP)
		}
		_ = oh1.Drain(ctx)
		_ = <-runErr
		close1()
		if cp.RepairCalls() != 0 {
			t.Fatalf("%s: RepairCalls after FaultBeforePort = %d, want 0", target.Name, cp.RepairCalls())
		}

		// Verify standalone Lookup (port == nil) matches backend capability.
		rxStandalone, closeStandalone := target.OpenReceiver(t, ReceiverOptions{
			StorePath: dbPath, DefaultSwarmID: swarmID, CallerPrincipal: lp.Principal, DefaultCost: 12,
		})
		wantStandalone := effect.Uncertain
		if target.Capabilities.PrePortFaultProvesAbsentWithoutPort {
			wantStandalone = effect.ProvenAbsent
		}
		if lk, _, err := rxStandalone.Lookup(ctx, opID); err != nil || lk != wantStandalone {
			closeStandalone()
			t.Fatalf("%s: pre-port standalone Lookup = (%q, %v), want %q", target.Name, lk, err, wantStandalone)
		}
		closeStandalone()

		// Reopen with live loopback port: recovers via ProvenAbsent -> RetrySame -> single SlotApplied.
		rx2, close2 := target.OpenReceiver(t, ReceiverOptions{
			StorePath: dbPath, Port: cp, DefaultSwarmID: swarmID, CallerPrincipal: lp.Principal, DefaultCost: 12,
		})
		defer close2()
		ob2, _ := ada.OpenDurableStore(obDir, scope, 100)
		oh2, _ := ada.NewObligationHost(ada.ObligationConfig{Store: ob2, Manifest: manifest, Receiver: rx2})
		outcomes, err := oh2.ReconcileSending(ctx, true)
		if err != nil {
			t.Fatalf("ReconcileSending(before-port): %v", err)
		}
		if len(outcomes) != 1 || outcomes[0].Lookup != effect.ProvenAbsent || outcomes[0].Disposition != effect.RetrySame || outcomes[0].Status != ada.SlotApplied {
			t.Fatalf("%s: FaultBeforePort reconcile = %+v, want ProvenAbsent/RetrySame/SlotApplied", target.Name, outcomes)
		}
		if cp.RepairCalls() != 1 {
			t.Fatalf("%s: RepairCalls after FaultBeforePort recovery = %d, want 1", target.Name, cp.RepairCalls())
		}
	})

	// (d) FaultAfterPort -> remote loopback committed, local unpersisted -> Lookup heals with 0 duplicate port calls.
	t.Run("fault_after_port_heals_locally", func(t *testing.T) {
		lp := startPort(t, "ada-contract-adapter", "contract-token")
		swarmID := lp.SwarmID
		scope := mater.Scope{Tenant: "catena", Application: "contract-crash", Subject: swarmID, Kind: mater.Obligation}
		manifest := TestManifest(scope)
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "after-port.db")
		obDir := filepath.Join(dir, "ob")
		proj := lp.CreateRepairableSlot(t, "task-after-port", "deliv-ap", "loss_ap")
		cp := NewCountingReviewPort(lp.Client)
		crashAP := errors.New("crash after ReviewPort commit before local SQLite persist")

		rx1, close1 := target.OpenReceiver(t, ReceiverOptions{
			StorePath: dbPath, Port: cp, DefaultSwarmID: swarmID, CallerPrincipal: lp.Principal, DefaultCost: 12,
			FaultAfterPort: func(context.Context, string) error { return crashAP },
		})
		ob1, _ := ada.OpenDurableStore(obDir, scope, 100)
		oh1, _ := ada.NewObligationHost(ada.ObligationConfig{Store: ob1, Manifest: manifest, Receiver: rx1})
		key := mater.RequestKey{Scope: scope, AuthSource: "op", RequestID: "ap-req-1"}
		bind := mater.RequestBinding{Destination: target.Name, Conversation: "c-ap", Purpose: "repair", BodyDigest: "sha256:ap1"}
		spec := ada.IntakeSpec{SlotName: "s-ap", ActionKind: "repair", Payload: target.MakePayload(t, swarmID, &proj, "primary"), MaxCost: 20, InputDigest: "sha256:api1"}
		if _, _, err := oh1.Submit(key, bind, spec); err != nil {
			close1()
			t.Fatalf("Submit: %v", err)
		}
		runErr := make(chan error, 1)
		go func() { runErr <- oh1.Run(ctx) }()
		WaitSlots(t, ob1, 1)
		opID := ob1.Slots()[0].OperationID
		if _, err := oh1.DispatchPlanned(ctx, gate, mater.NewPurposeProof(scope, bind.Purpose, spec.InputDigest)); !errors.Is(err, crashAP) {
			t.Fatalf("DispatchPlanned err = %v, want %v", err, crashAP)
		}
		_ = oh1.Drain(ctx)
		_ = <-runErr
		close1()
		if cp.RepairCalls() != 1 {
			t.Fatalf("%s: RepairCalls before FaultAfterPort = %d, want 1", target.Name, cp.RepairCalls())
		}

		// Standalone lookup before recovery sees Uncertain.
		rxCheck, closeCheck := target.OpenReceiver(t, ReceiverOptions{
			StorePath: dbPath, DefaultSwarmID: swarmID, CallerPrincipal: lp.Principal, DefaultCost: 12,
		})
		if lk, _, err := rxCheck.Lookup(ctx, opID); err != nil || lk != effect.Uncertain {
			closeCheck()
			t.Fatalf("%s: post-port standalone Lookup before heal = (%q, %v), want Uncertain", target.Name, lk, err)
		}
		closeCheck()

		// Reopen with live loopback port: reconciles to SlotApplied with 0 duplicate RepairPendingSlot calls and heals local WAL.
		rx2, close2 := target.OpenReceiver(t, ReceiverOptions{
			StorePath: dbPath, Port: cp, DefaultSwarmID: swarmID, CallerPrincipal: lp.Principal, DefaultCost: 12,
		})
		ob2, _ := ada.OpenDurableStore(obDir, scope, 100)
		oh2, _ := ada.NewObligationHost(ada.ObligationConfig{Store: ob2, Manifest: manifest, Receiver: rx2})
		outcomes, err := oh2.ReconcileSending(ctx, true)
		if err != nil {
			close2()
			t.Fatalf("ReconcileSending(after-port): %v", err)
		}
		if len(outcomes) != 1 || outcomes[0].Lookup != effect.Applied || outcomes[0].Disposition != effect.RecordApplied || outcomes[0].Status != ada.SlotApplied {
			close2()
			t.Fatalf("%s: FaultAfterPort reconcile = %+v, want Applied/RecordApplied/SlotApplied", target.Name, outcomes)
		}
		if cp.RepairCalls() != 1 || rx2.Executions(opID) != 0 {
			close2()
			t.Fatalf("%s: duplicate effect on FaultAfterPort recovery: portCalls=%d rx2Execs=%d", target.Name, cp.RepairCalls(), rx2.Executions(opID))
		}
		close2()

		// Standalone lookup AFTER heal must see Applied directly from local WAL without port.
		rxHealed, closeHealed := target.OpenReceiver(t, ReceiverOptions{
			StorePath: dbPath, DefaultSwarmID: swarmID, CallerPrincipal: lp.Principal, DefaultCost: 12,
		})
		defer closeHealed()
		if lk, _, err := rxHealed.Lookup(ctx, opID); err != nil || lk != effect.Applied {
			t.Fatalf("%s: standalone Lookup after port heal = (%q, %v), want Applied", target.Name, lk, err)
		}
	})

	// (e) Ada AfterSendBeforeSettle crash -> local WAL already committed -> settles with 0 executions and port==nil.
	t.Run("after_send_before_settle", func(t *testing.T) {
		lp := startPort(t, "ada-contract-adapter", "contract-token")
		swarmID := lp.SwarmID
		scope := mater.Scope{Tenant: "catena", Application: "contract-crash", Subject: swarmID, Kind: mater.Obligation}
		manifest := TestManifest(scope)
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "settle.db")
		obDir := filepath.Join(dir, "ob")
		proj := lp.CreateRepairableSlot(t, "task-settle", "deliv-settle", "loss_settle")
		cp := NewCountingReviewPort(lp.Client)
		crashSettle := errors.New("crash after adapter commit before Ada settle")

		rx1, close1 := target.OpenReceiver(t, ReceiverOptions{
			StorePath: dbPath, Port: cp, DefaultSwarmID: swarmID, CallerPrincipal: lp.Principal, DefaultCost: 10,
		})
		ob1, _ := ada.OpenDurableStore(obDir, scope, 100)
		oh1, _ := ada.NewObligationHost(ada.ObligationConfig{
			Store: ob1, Manifest: manifest, Receiver: rx1,
			Faults: &ada.ObligationFaults{AfterSendBeforeSettle: func(string, ada.DeliveryReceipt) error { return crashSettle }},
		})
		key := mater.RequestKey{Scope: scope, AuthSource: "op", RequestID: "settle-req-1"}
		bind := mater.RequestBinding{Destination: target.Name, Conversation: "c-set", Purpose: "repair", BodyDigest: "sha256:s1"}
		spec := ada.IntakeSpec{SlotName: "s-set", ActionKind: "repair", Payload: target.MakePayload(t, swarmID, &proj, "primary"), MaxCost: 20, InputDigest: "sha256:si1"}
		if _, _, err := oh1.Submit(key, bind, spec); err != nil {
			close1()
			t.Fatalf("Submit: %v", err)
		}
		runErr := make(chan error, 1)
		go func() { runErr <- oh1.Run(ctx) }()
		WaitSlots(t, ob1, 1)
		opID := ob1.Slots()[0].OperationID
		if _, err := oh1.DispatchPlanned(ctx, gate, mater.NewPurposeProof(scope, bind.Purpose, spec.InputDigest)); !errors.Is(err, crashSettle) {
			t.Fatalf("DispatchPlanned err = %v, want %v", err, crashSettle)
		}
		_ = oh1.Drain(ctx)
		_ = <-runErr
		close1()

		// Reopen with port == nil: local WAL alone resolves to Applied with 0 executions.
		rx2, close2 := target.OpenReceiver(t, ReceiverOptions{
			StorePath: dbPath, DefaultSwarmID: swarmID, CallerPrincipal: lp.Principal, DefaultCost: 10,
		})
		defer close2()
		ob2, _ := ada.OpenDurableStore(obDir, scope, 100)
		oh2, _ := ada.NewObligationHost(ada.ObligationConfig{Store: ob2, Manifest: manifest, Receiver: rx2})
		outcomes, err := oh2.ReconcileSending(ctx, true)
		if err != nil {
			t.Fatalf("ReconcileSending(settle): %v", err)
		}
		if len(outcomes) != 1 || outcomes[0].Lookup != effect.Applied || outcomes[0].Disposition != effect.RecordApplied || outcomes[0].Status != ada.SlotApplied {
			t.Fatalf("%s: AfterSendBeforeSettle reconcile = %+v, want Applied/RecordApplied/SlotApplied", target.Name, outcomes)
		}
		if rx2.Executions(opID) != 0 || cp.RepairCalls() != 1 {
			t.Fatalf("%s: unexpected re-execution on settle recovery: rx2Execs=%d portCalls=%d", target.Name, rx2.Executions(opID), cp.RepairCalls())
		}
	})
}

func runPagedSourceReadOnly(t *testing.T, target Target) {
	if target.OpenPagedSource == nil {
		return
	}
	ctx := t.Context()
	aud := ada.Audience{Tenant: "catena", Subject: "paged-subj", Principal: "op", Conversation: "c1", Purpose: "audit", Task: "t1"}
	entry := memory.SourceEntry{SourceID: "src-" + target.Name, Placement: "local", Lineage: "lin-1", Role: memory.RolePrimary, Writer: target.Name, Required: true}

	// Missing DB path -> SourceMissing: true, err == nil.
	missingPath := filepath.Join(t.TempDir(), "does-not-exist.db")
	srcMissing, err := target.OpenPagedSource(t, PagedSourceOptions{StorePath: missingPath, SwarmID: "swm-p", Audience: aud})
	if err != nil {
		t.Fatalf("%s: OpenPagedSource(missing) failed: %v", target.Name, err)
	}
	pgMiss, err := srcMissing.ReadPage(ctx, entry, memory.PageCursor{}, 0, 16)
	if err != nil || !pgMiss.SourceMissing {
		t.Fatalf("%s: ReadPage(missing) = (%+v, %v), want SourceMissing=true err=nil", target.Name, pgMiss, err)
	}
	if _, err := srcMissing.ReadPage(ctx, entry, memory.PageCursor{}, -1, 16); err == nil {
		t.Fatalf("%s: ReadPage(offset=-1) succeeded, want error", target.Name)
	}

	if target.SeedPagedStore == nil {
		return
	}
	dbPath := filepath.Join(t.TempDir(), "paged.db")
	wantMin, openKey, closeOpen := target.SeedPagedStore(t, dbPath, "swm-p")
	src, err := target.OpenPagedSource(t, PagedSourceOptions{StorePath: dbPath, SwarmID: "swm-p", Audience: aud})
	if err != nil {
		t.Fatalf("%s: OpenPagedSource(seeded) failed: %v", target.Name, err)
	}

	readAllKeys := func(pageSize int) []string {
		var keys []string
		offset := 0
		for range 1000 {
			pg, rerr := src.ReadPage(ctx, entry, memory.PageCursor{}, offset, pageSize)
			if rerr != nil {
				t.Fatalf("%s: ReadPage(ps=%d off=%d): %v", target.Name, pageSize, offset, rerr)
			}
			for _, rec := range pg.Records {
				keys = append(keys, rec.RecordKey)
			}
			if !pg.HasMore {
				break
			}
			if pg.NextOffset <= offset {
				t.Fatalf("%s: non-advancing offset %d -> %d", target.Name, offset, pg.NextOffset)
			}
			offset = pg.NextOffset
		}
		return keys
	}

	keys1 := readAllKeys(1)
	keys2 := readAllKeys(2)
	keys64 := readAllKeys(64)
	if len(keys1) < wantMin {
		t.Fatalf("%s: ReadPage yielded %d records, want >= %d", target.Name, len(keys1), wantMin)
	}
	if !slices.Equal(keys1, keys2) || !slices.Equal(keys1, keys64) {
		t.Fatalf("%s: paging nondeterministic across page sizes: ps1=%v ps2=%v ps64=%v", target.Name, keys1, keys2, keys64)
	}

	// Incremental late closure via OpenKeys + zero upstream writes on read.
	if openKey != "" && closeOpen != nil {
		man := memory.SourceManifest{
			ManifestID: "m-paged", Tenant: aud.Tenant, Subject: aud.Subject,
			PolicyRevision: "p1", CreatedAt: time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC),
			Sources: []memory.SourceEntry{entry},
		}
		sk := memory.SourceKey(entry.SourceID, entry.Placement)
		eng, err := memory.NewStore(aud.Tenant, aud.Subject)
		if err != nil {
			t.Fatalf("memory.NewStore: %v", err)
		}
		if _, err := eng.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: src}, memory.BuildOptions{PageSize: 2, AutoActivate: true}); err != nil {
			t.Fatalf("%s: initial BuildGeneration: %v", target.Name, err)
		}
		closeOpen(t)
		g2, err := eng.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: src}, memory.BuildOptions{PageSize: 2, Incremental: true, AutoActivate: true})
		if err != nil {
			t.Fatalf("%s: incremental BuildGeneration: %v", target.Name, err)
		}
		foundClosed := false
		for _, ev := range g2.Evidence {
			if ev.RecordKey == openKey && ev.Status == memory.RecordClosed {
				foundClosed = true
			}
		}
		if !foundClosed {
			t.Fatalf("%s: incremental BuildGeneration did not close openKey %q", target.Name, openKey)
		}
		// Verify a second read sees identical record count (read-only).
		if after := readAllKeys(64); len(after) != len(keys1) {
			t.Fatalf("%s: PagedSource read changed record count %d -> %d", target.Name, len(keys1), len(after))
		}
	}
}
