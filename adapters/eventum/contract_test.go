package eventum_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	adaeventum "github.com/WillBeebe/ada/adapters/eventum"
	"github.com/WillBeebe/ada/adapters/internal/adaptertest"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	evcontract "github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/memory"
)

type fixedClock struct {
	now time.Time
}

func (c fixedClock) Now() time.Time { return c.now }

type stubReviewPort struct {
	repairFn func(ctx context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error)
	lookupFn func(ctx context.Context, scope evnectere.ReviewScope, effectKey, expectedDigest string) (evnectere.RepairLookupResult, error)
}

func (s *stubReviewPort) ReviewCapabilities(context.Context) (evnectere.ReviewPortCapabilities, error) {
	return evnectere.ReviewPortCapabilities{LookupByEffectKey: true}, nil
}

func (s *stubReviewPort) ObserveReviews(context.Context, evnectere.ReviewScope, evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, error) {
	return evnectere.ObserveReviewsResponse{}, nil
}

func (s *stubReviewPort) SnapshotReviews(context.Context, evnectere.ReviewScope) (evnectere.ReviewSnapshot, error) {
	return evnectere.ReviewSnapshot{}, nil
}

func (s *stubReviewPort) RepairPendingSlot(ctx context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	if s.repairFn != nil {
		return s.repairFn(ctx, req)
	}
	return evnectere.RepairPendingSlotResult{}, errors.New("stub repairFn not set")
}

func (s *stubReviewPort) LookupRepair(ctx context.Context, scope evnectere.ReviewScope, effectKey, expectedDigest string) (evnectere.RepairLookupResult, error) {
	if s.lookupFn != nil {
		return s.lookupFn(ctx, scope, effectKey, expectedDigest)
	}
	return evnectere.RepairLookupResult{Found: false, EffectKey: effectKey}, nil
}

func openTempReviewWatchStore(t *testing.T, opts reviewwatch.SQLiteOptions) (*reviewwatch.SQLiteStore, string) {
	t.Helper()
	return adaptertest.OpenTempReviewWatchStore(t, opts)
}

func TestEventumDifferentialContractSuite(t *testing.T) {
	adaptertest.RunContractSuite(t, adaptertest.EventumTarget())
}

func TestEventumContractValidationAndDigestConflicts(t *testing.T) {
	if _, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{}); err == nil {
		t.Fatal("NewReceiver(nil Store) succeeded, want error")
	}

	clk := fixedClock{now: time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)}
	st, _ := openTempReviewWatchStore(t, reviewwatch.SQLiteOptions{Clock: clk})
	rx, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store:          st,
		Clock:          clk,
		DefaultSwarmID: "swm-val",
		DefaultCost:    10,
	})
	if err != nil {
		t.Fatalf("NewReceiver() failed: %v", err)
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := rx.Send(canceled, ada.OutboxSlot{OperationID: "op-cancel"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Send(canceled) err = %v, want context.Canceled", err)
	}
	if lk, _, err := rx.Lookup(canceled, "op-cancel"); !errors.Is(err, context.Canceled) || lk != effect.Uncertain {
		t.Fatalf("Lookup(canceled) = (%q, %v), want (Uncertain, context.Canceled)", lk, err)
	}

	if _, err := rx.Send(t.Context(), ada.OutboxSlot{OperationID: "   "}); err == nil {
		t.Fatal("Send(blank opID) succeeded, want error")
	}
	if lk, _, err := rx.Lookup(t.Context(), "   "); err == nil || lk != effect.Uncertain {
		t.Fatalf("Lookup(blank opID) = (%q, %v), want (Uncertain, error)", lk, err)
	}

	// Fresh malformed JSON fails without writing SQLite.
	if _, err := rx.Send(t.Context(), ada.OutboxSlot{OperationID: "op-bad-json", Payload: "{not-json", MaxCost: 10}); err == nil {
		t.Fatal("Send(malformed JSON) succeeded, want error")
	}
	if _, found, err := st.GetRepairIntent(t.Context(), "op-bad-json"); err != nil || found {
		t.Fatalf("GetRepairIntent(op-bad-json) = (found=%v, err=%v), want false/nil", found, err)
	}

	// Digest conflict under BOTH DisableDurableDedup=false and DisableDurableDedup=true,
	// plus pre-dedup JSON validation (ValidatesPayloadBeforeDedup=true).
	for _, tc := range []struct {
		name         string
		disableDedup bool
		opID         string
	}{
		{name: "dedup_enabled", disableDedup: false, opID: "op-conflict-dedup"},
		{name: "dedup_disabled", disableDedup: true, opID: "op-conflict-nodedup"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
				Store:               st,
				Clock:               clk,
				DefaultSwarmID:      "swm-val",
				DefaultCost:         10,
				DisableDurableDedup: tc.disableDedup,
			})
			if err != nil {
				t.Fatalf("NewReceiver() failed: %v", err)
			}
			p1, _ := json.Marshal(adaeventum.RepairPayload{TaskName: "task-a", SlotID: "slot-a", ReasonRef: "ref-a"})
			p2, _ := json.Marshal(adaeventum.RepairPayload{TaskName: "task-b", SlotID: "slot-a", ReasonRef: "ref-b"})

			rcpt, err := r.Send(t.Context(), ada.OutboxSlot{OperationID: tc.opID, Payload: string(p1), MaxCost: 20})
			if err != nil || !rcpt.Applied {
				t.Fatalf("initial Send() = (%+v, %v), want Applied", rcpt, err)
			}
			firstIntent, found, err := st.GetRepairIntent(t.Context(), tc.opID)
			if err != nil || !found {
				t.Fatalf("GetRepairIntent(%q) = (found=%v, err=%v)", tc.opID, found, err)
			}

			// Conflicting digest must fail closed without re-executing or mutating SQLite.
			if _, err := r.Send(t.Context(), ada.OutboxSlot{OperationID: tc.opID, Payload: string(p2), MaxCost: 20}); err == nil || !strings.Contains(err.Error(), "conflicting digest") {
				t.Fatalf("conflicting Send() err = %v, want conflicting digest", err)
			}
			if got := r.Executions(tc.opID); got != 1 {
				t.Fatalf("Executions(%q) after conflict = %d, want 1", tc.opID, got)
			}
			afterIntent, _, err := st.GetRepairIntent(t.Context(), tc.opID)
			if err != nil || afterIntent.CanonicalDigest != firstIntent.CanonicalDigest {
				t.Fatalf("CanonicalDigest changed on conflict: got %q, want %q (err=%v)", afterIntent.CanonicalDigest, firstIntent.CanonicalDigest, err)
			}

			// ValidatesPayloadBeforeDedup=true: malformed JSON on resolved opID errors instead of replaying cache.
			if _, err := r.Send(t.Context(), ada.OutboxSlot{OperationID: tc.opID, Payload: "{corrupt", MaxCost: 20}); err == nil {
				t.Fatal("Send(malformed JSON on resolved opID) succeeded, want decode error")
			}
		})
	}

	// TrimsOperationID=false baseline: raw padded opID stored in SQLite/execs while req.EffectKey is trimmed.
	paddedOp := " op-padded-1 "
	rcpt, err := rx.Send(t.Context(), ada.OutboxSlot{OperationID: paddedOp, Payload: "plain", MaxCost: 10})
	if err != nil || !rcpt.Applied {
		t.Fatalf("Send(padded) = (%+v, %v), want Applied", rcpt, err)
	}
	if got := rx.Executions(paddedOp); got != 1 {
		t.Fatalf("Executions(%q) = %d, want 1", paddedOp, got)
	}
	lk, lkRcpt, err := rx.Lookup(t.Context(), paddedOp)
	if err != nil || lk != effect.Applied || !lkRcpt.Applied {
		t.Fatalf("Lookup(%q) = (%q, %+v, %v), want Applied", paddedOp, lk, lkRcpt, err)
	}
}

func TestEventumContractCostClampingAndReceiptProvenance(t *testing.T) {
	clk := fixedClock{now: time.Date(2026, 12, 24, 12, 5, 0, 0, time.UTC)}
	st, _ := openTempReviewWatchStore(t, reviewwatch.SQLiteOptions{Clock: clk})

	cases := []struct {
		name        string
		defaultCost int64
		maxCost     int64
		wantSend    int64
		wantLookup  int64
	}{
		{name: "pos_default_le_max", defaultCost: 10, maxCost: 20, wantSend: 10, wantLookup: 10},
		{name: "pos_default_gt_max", defaultCost: 30, maxCost: 20, wantSend: 20, wantLookup: 30},
		{name: "zero_default_pos_max", defaultCost: 0, maxCost: 20, wantSend: 20, wantLookup: 0},
		{name: "pos_default_zero_max", defaultCost: 5, maxCost: 0, wantSend: 5, wantLookup: 5},
		{name: "pos_default_neg_max", defaultCost: 5, maxCost: -1, wantSend: 5, wantLookup: 5},
		{name: "zero_default_zero_max", defaultCost: 0, maxCost: 0, wantSend: 0, wantLookup: 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rx, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
				Store:          st,
				Clock:          clk,
				DefaultSwarmID: "swm-cost",
				DefaultCost:    tc.defaultCost,
			})
			if err != nil {
				t.Fatalf("NewReceiver() failed: %v", err)
			}
			opID := "op-cost-" + tc.name
			rcpt, err := rx.Send(t.Context(), ada.OutboxSlot{OperationID: opID, Payload: "ok", MaxCost: tc.maxCost})
			if err != nil || !rcpt.Applied {
				t.Fatalf("Send() = (%+v, %v), want Applied", rcpt, err)
			}
			if rcpt.ActualCost != tc.wantSend {
				t.Fatalf("Send ActualCost = %d, want %d", rcpt.ActualCost, tc.wantSend)
			}
			if !strings.HasPrefix(rcpt.ReceiptRef, "evtm:") || len(strings.TrimPrefix(rcpt.ReceiptRef, "evtm:")) != 16 {
				t.Fatalf("ReceiptRef = %q, want evtm:<16-char digest>", rcpt.ReceiptRef)
			}
			lk, lkRcpt, err := rx.Lookup(t.Context(), opID)
			if err != nil || lk != effect.Applied || lkRcpt.ActualCost != tc.wantLookup {
				t.Fatalf("Lookup() = (%q, %+v, %v), want Applied with ActualCost=%d", lk, lkRcpt, err, tc.wantLookup)
			}
		})
	}

	// Port ReceiptDigest trimming & empty-digest fallback prefix.
	for _, tc := range []struct {
		name       string
		portDigest string
		wantExact  string
		wantPrefix string
	}{
		{name: "trimmed_port_digest", portDigest: "  rp-digest-xyz  ", wantExact: "rp-digest-xyz"},
		{name: "empty_port_digest_fallback", portDigest: "   ", wantPrefix: "evtm:"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			port := &stubReviewPort{
				repairFn: func(_ context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
					d, _ := req.CanonicalDigest()
					return evnectere.RepairPendingSlotResult{
						EffectKey:       req.EffectKey,
						CanonicalDigest: d,
						Outcome:         evnectere.RepairApplied,
						ReceiptDigest:   tc.portDigest,
						RecordedAt:      clk.Now(),
					}, nil
				},
			}
			rx, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
				Store:          st,
				Port:           port,
				Clock:          clk,
				DefaultSwarmID: "swm-prov",
				DefaultCost:    7,
			})
			if err != nil {
				t.Fatalf("NewReceiver() failed: %v", err)
			}
			rcpt, err := rx.Send(t.Context(), ada.OutboxSlot{OperationID: "op-prov-" + tc.name, MaxCost: 10})
			if err != nil || !rcpt.Applied {
				t.Fatalf("Send() = (%+v, %v), want Applied", rcpt, err)
			}
			if tc.wantExact != "" && rcpt.ReceiptRef != tc.wantExact {
				t.Fatalf("ReceiptRef = %q, want %q", rcpt.ReceiptRef, tc.wantExact)
			}
			if tc.wantPrefix != "" && (!strings.HasPrefix(rcpt.ReceiptRef, tc.wantPrefix) || len(strings.TrimPrefix(rcpt.ReceiptRef, tc.wantPrefix)) != 16) {
				t.Fatalf("ReceiptRef = %q, want %s<16-char digest>", rcpt.ReceiptRef, tc.wantPrefix)
			}
		})
	}
}

func TestEventumContractDedupTerminalReplayAndIntentSuperseded(t *testing.T) {
	clk := fixedClock{now: time.Date(2026, 12, 24, 12, 10, 0, 0, time.UTC)}
	st, _ := openTempReviewWatchStore(t, reviewwatch.SQLiteOptions{Clock: clk})

	// 1. DisableDurableDedup=false replays cached IntentResolved with Executions==1.
	rxDedup, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store:          st,
		Clock:          clk,
		DefaultSwarmID: "swm-dedup",
		DefaultCost:    8,
	})
	if err != nil {
		t.Fatalf("NewReceiver(dedup) failed: %v", err)
	}
	if !rxDedup.DurableDeduplication() {
		t.Fatal("DurableDeduplication() = false, want true")
	}
	slot := ada.OutboxSlot{OperationID: "op-dedup-1", Payload: "same", MaxCost: 12}
	r1, err := rxDedup.Send(t.Context(), slot)
	if err != nil || !r1.Applied {
		t.Fatalf("Send #1 = (%+v, %v), want Applied", r1, err)
	}
	r2, err := rxDedup.Send(t.Context(), slot)
	if err != nil || !r2.Applied || r2.ReceiptRef != r1.ReceiptRef {
		t.Fatalf("Send #2 = (%+v, %v), want identical replay %+v", r2, err, r1)
	}
	if got := rxDedup.Executions(slot.OperationID); got != 1 {
		t.Fatalf("Executions(dedup) = %d, want 1", got)
	}

	// 2. DisableDurableDedup=true allows terminal Send replay (SQLite upsert -> Executions==2).
	rxNoDedup, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store:               st,
		Clock:               clk,
		DefaultSwarmID:      "swm-dedup",
		DefaultCost:         8,
		DisableDurableDedup: true,
	})
	if err != nil {
		t.Fatalf("NewReceiver(noDedup) failed: %v", err)
	}
	if rxNoDedup.DurableDeduplication() {
		t.Fatal("DurableDeduplication() = true, want false")
	}
	slotND := ada.OutboxSlot{OperationID: "op-nodedup-1", Payload: "same", MaxCost: 12}
	if _, err := rxNoDedup.Send(t.Context(), slotND); err != nil {
		t.Fatalf("noDedup Send #1 failed: %v", err)
	}
	if _, err := rxNoDedup.Send(t.Context(), slotND); err != nil {
		t.Fatalf("noDedup Send #2 failed: %v", err)
	}
	if got := rxNoDedup.Executions(slotND.OperationID); got != 2 {
		t.Fatalf("Executions(noDedup) = %d, want 2", got)
	}
	intentND, found, err := st.GetRepairIntent(t.Context(), slotND.OperationID)
	if err != nil || !found || intentND.AttemptCount != 2 {
		t.Fatalf("GetRepairIntent(noDedup) = (%+v, found=%v, err=%v), want AttemptCount=2", intentND, found, err)
	}

	// 3. IntentSuperseded non-dedup oracle: Lookup returns Rejected (ActualCost=0),
	// while Send does NOT short-circuit IntentSuperseded even with DisableDurableDedup=false.
	var supersededCalls atomic.Int64
	supPort := &stubReviewPort{
		repairFn: func(_ context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
			supersededCalls.Add(1)
			d, _ := req.CanonicalDigest()
			return evnectere.RepairPendingSlotResult{
				EffectKey:       req.EffectKey,
				CanonicalDigest: d,
				Outcome:         evnectere.RepairSuperseded,
				ReceiptDigest:   "rp-sup-1",
				RecordedAt:      clk.Now(),
			}, nil
		},
	}
	rxSup, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store:          st,
		Port:           supPort,
		Clock:          clk,
		DefaultSwarmID: "swm-sup",
		DefaultCost:    15,
	})
	if err != nil {
		t.Fatalf("NewReceiver(sup) failed: %v", err)
	}
	supSlot := ada.OutboxSlot{OperationID: "op-sup-1", Payload: "sup", MaxCost: 20}
	supRcpt, err := rxSup.Send(t.Context(), supSlot)
	if err != nil || !supRcpt.Rejected || supRcpt.Applied || supRcpt.ActualCost != 0 {
		t.Fatalf("Send(superseded) = (%+v, %v), want Rejected/ActualCost=0", supRcpt, err)
	}
	supIntent, found, err := st.GetRepairIntent(t.Context(), supSlot.OperationID)
	if err != nil || !found || supIntent.Status != reviewwatch.IntentSuperseded {
		t.Fatalf("GetRepairIntent(sup) = (%+v, found=%v, err=%v), want IntentSuperseded", supIntent, found, err)
	}
	supOb, hasOb, err := st.GetObligation(t.Context(), supIntent.SlotKey)
	if err != nil || !hasOb || supOb.State != reviewwatch.StateSuperseded {
		t.Fatalf("GetObligation(sup) = (%+v, found=%v, err=%v), want StateSuperseded", supOb, hasOb, err)
	}
	lk, lkRcpt, err := rxSup.Lookup(t.Context(), supSlot.OperationID)
	if err != nil || lk != effect.Rejected || !lkRcpt.Rejected || lkRcpt.ActualCost != 0 {
		t.Fatalf("Lookup(IntentSuperseded) = (%q, %+v, %v), want Rejected/ActualCost=0", lk, lkRcpt, err)
	}
	// Second Send with DisableDurableDedup=false re-executes because eventum.go:160 checks IntentResolved only.
	if _, err := rxSup.Send(t.Context(), supSlot); err != nil {
		t.Fatalf("second Send(IntentSuperseded) failed: %v", err)
	}
	if got := rxSup.Executions(supSlot.OperationID); got != 2 || supersededCalls.Load() != 2 {
		t.Fatalf("IntentSuperseded replay executions=%d portCalls=%d, want 2/2", got, supersededCalls.Load())
	}
}

func TestEventumContractRepairPayloadAndObligationTransitions(t *testing.T) {
	clk := fixedClock{now: time.Date(2026, 12, 24, 12, 15, 0, 0, time.UTC)}
	st, _ := openTempReviewWatchStore(t, reviewwatch.SQLiteOptions{Clock: clk})

	rx, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store:           st,
		Clock:           clk,
		DefaultSwarmID:  "swm-payload",
		CallerPrincipal: "custom-principal",
		DefaultCost:     5,
	})
	if err != nil {
		t.Fatalf("NewReceiver() failed: %v", err)
	}

	extRaw, err := json.Marshal(adaeventum.RepairPayload{
		SwarmID:                  "swm-ext",
		TaskName:                 "task-ext",
		SlotID:                   "slot-ext",
		SubjectDigest:            "  sha256:raw-subj-digest  ",
		ArtifactDigest:           "sha256:art-123",
		ExpectedEpoch:            4,
		ExpectedAssignment:       "asg-ext-4",
		ReasonCode:               evnectere.RepairReasonConfirmedTerminalLoss,
		ReasonRef:                "ref:ext-loss",
		Generation:               3,
		Revision:                 9,
		PinnedReviewer:           "@vl-anth",
		RequiredFamily:           "anthropic",
		PolicyAllowsSubstitution: true,
	})
	if err != nil {
		t.Fatalf("json.Marshal(ext) failed: %v", err)
	}
	if _, err := rx.Send(t.Context(), ada.OutboxSlot{OperationID: "op-ext-1", Payload: string(extRaw), MaxCost: 10}); err != nil {
		t.Fatalf("Send(ext) failed: %v", err)
	}
	extIntent, found, err := st.GetRepairIntent(t.Context(), "op-ext-1")
	if err != nil || !found {
		t.Fatalf("GetRepairIntent(op-ext-1) = (found=%v, err=%v)", found, err)
	}
	req := extIntent.Request
	if req.Scope.SwarmID != "swm-ext" || req.Subject.TaskName != "task-ext" || req.Slot.SlotID != "slot-ext" ||
		req.Subject.SubjectDigest != "sha256:raw-subj-digest" || req.Subject.ArtifactDigest != "sha256:art-123" ||
		req.Subject.Generation != 3 || req.Subject.Revision != 9 ||
		req.Slot.PinnedReviewer != "@vl-anth" || req.Slot.RequiredFamily != "anthropic" ||
		!req.Slot.PolicyAllowsSubstitution || req.ExpectedEpoch != 4 || req.ExpectedAssignment != "asg-ext-4" ||
		req.RequestedBy != "custom-principal" {
		t.Fatalf("persisted RepairPendingSlotRequest mismatch: %+v", req)
	}
	extOb, hasOb, err := st.GetObligation(t.Context(), extIntent.SlotKey)
	if err != nil || !hasOb || extOb.State != reviewwatch.StateNoOpTerminal || extOb.Epoch != 5 {
		t.Fatalf("extOb = (%+v, hasOb=%v, err=%v), want StateNoOpTerminal Epoch=5", extOb, hasOb, err)
	}
	logs, err := st.ListDecisionLogs(t.Context(), "swm-ext")
	if err != nil || len(logs) != 1 || logs[0].EffectKey != "op-ext-1" || logs[0].State != reviewwatch.StateNoOpTerminal {
		t.Fatalf("ListDecisionLogs(swm-ext) = (%+v, %v), want 1 terminal log", logs, err)
	}

	// Non-JSON payload fallbacks: taskName="task", slotID="slot-1", epoch=1, generation=1.
	if _, err := rx.Send(t.Context(), ada.OutboxSlot{OperationID: "op-fallback-1", Payload: "plain-text", MaxCost: 10}); err != nil {
		t.Fatalf("Send(fallback) failed: %v", err)
	}
	fbIntent, found, err := st.GetRepairIntent(t.Context(), "op-fallback-1")
	if err != nil || !found {
		t.Fatalf("GetRepairIntent(op-fallback-1) = (found=%v, err=%v)", found, err)
	}
	fbReq := fbIntent.Request
	if fbReq.Scope.SwarmID != "swm-payload" || fbReq.Subject.TaskName != "task" || fbReq.Slot.SlotID != "slot-1" ||
		fbReq.ExpectedEpoch != 1 || fbReq.Subject.Generation != 1 || fbReq.ReasonRef != "ada::" {
		t.Fatalf("fallback request = %+v, unexpected defaults", fbReq)
	}
}

func TestEventumContractPortOutcomes(t *testing.T) {
	clk := fixedClock{now: time.Date(2026, 12, 24, 12, 20, 0, 0, time.UTC)}
	// 2. Outcome matrix via stubReviewPort: AlreadyFilled, Blocked, RepairUnknown, unrecognized RepairOutcome("unknown_v2").
	stStub, _ := openTempReviewWatchStore(t, reviewwatch.SQLiteOptions{Clock: clk})

	t.Run("already_filled", func(t *testing.T) {
		port := &stubReviewPort{
			repairFn: func(_ context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
				d, _ := req.CanonicalDigest()
				return evnectere.RepairPendingSlotResult{
					EffectKey:       req.EffectKey,
					CanonicalDigest: d,
					Outcome:         evnectere.RepairAlreadyFilled,
					ReceiptDigest:   "rp-filled-1",
					RecordedAt:      clk.Now(),
				}, nil
			},
		}
		rx, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: stStub, Port: port, Clock: clk, DefaultSwarmID: "swm-out", DefaultCost: 9})
		rcpt, err := rx.Send(t.Context(), ada.OutboxSlot{OperationID: "op-filled", MaxCost: 20})
		if err != nil || !rcpt.Applied || rcpt.Rejected || rcpt.ActualCost != 9 {
			t.Fatalf("Send(AlreadyFilled) = (%+v, %v), want Applied cost=9", rcpt, err)
		}
		if lk, _, err := rx.Lookup(t.Context(), "op-filled"); err != nil || lk != effect.Applied {
			t.Fatalf("Lookup(AlreadyFilled) = (%q, %v), want Applied", lk, err)
		}
	})

	t.Run("blocked", func(t *testing.T) {
		port := &stubReviewPort{
			repairFn: func(_ context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
				d, _ := req.CanonicalDigest()
				return evnectere.RepairPendingSlotResult{
					EffectKey:       req.EffectKey,
					CanonicalDigest: d,
					Outcome:         evnectere.RepairBlocked,
					BlockedReason:   "witness_dissent_active",
					ReceiptDigest:   "rp-blocked-1",
					RecordedAt:      clk.Now(),
				}, nil
			},
		}
		rx, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: stStub, Port: port, Clock: clk, DefaultSwarmID: "swm-out", DefaultCost: 9})
		rcpt, err := rx.Send(t.Context(), ada.OutboxSlot{OperationID: "op-blocked", MaxCost: 20})
		if err != nil || !rcpt.Rejected || rcpt.Applied || rcpt.ActualCost != 0 {
			t.Fatalf("Send(Blocked) = (%+v, %v), want Rejected cost=0", rcpt, err)
		}
		intent, _, _ := stStub.GetRepairIntent(t.Context(), "op-blocked")
		ob, hasOb, _ := stStub.GetObligation(t.Context(), intent.SlotKey)
		if !hasOb || ob.State != reviewwatch.StateSafetyHold || ob.BlockedReason != "witness_dissent_active" {
			t.Fatalf("blocked obligation = (%+v, hasOb=%v), want StateSafetyHold + reason", ob, hasOb)
		}
		if lk, lkRcpt, err := rx.Lookup(t.Context(), "op-blocked"); err != nil || lk != effect.Rejected || lkRcpt.ActualCost != 0 {
			t.Fatalf("Lookup(Blocked) = (%q, %+v, %v), want Rejected cost=0", lk, lkRcpt, err)
		}
	})

	t.Run("repair_unknown", func(t *testing.T) {
		port := &stubReviewPort{
			repairFn: func(_ context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
				d, _ := req.CanonicalDigest()
				return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, CanonicalDigest: d, Outcome: evnectere.RepairUnknown}, nil
			},
			lookupFn: func(_ context.Context, _ evnectere.ReviewScope, effectKey, _ string) (evnectere.RepairLookupResult, error) {
				return evnectere.RepairLookupResult{Found: false, EffectKey: effectKey}, evcontract.NewError(evcontract.ErrKindTransient, evcontract.ReasonDispatchUnknown, "port timeout")
			},
		}
		rx, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: stStub, Port: port, Clock: clk, DefaultSwarmID: "swm-out", DefaultCost: 9})
		if _, err := rx.Send(t.Context(), ada.OutboxSlot{OperationID: "op-unknown", MaxCost: 20}); err == nil {
			t.Fatal("Send(RepairUnknown) succeeded, want error")
		}
		intent, found, _ := stStub.GetRepairIntent(t.Context(), "op-unknown")
		if !found || intent.Status != reviewwatch.IntentSentUnknown {
			t.Fatalf("intent after RepairUnknown = (%+v, found=%v), want IntentSentUnknown", intent, found)
		}
		if lk, _, err := rx.Lookup(t.Context(), "op-unknown"); err == nil || lk != effect.Uncertain {
			t.Fatalf("Lookup(transient port error) = (%q, %v), want (Uncertain, err)", lk, err)
		}
	})

	t.Run("unrecognized_outcome_fail_safe", func(t *testing.T) {
		// Pre-a_event baseline lacks default: in Send; post-a_event returns error.
		// Either way, unrecognized outcome must NEVER report Applied/Rejected or positive cost,
		// and Lookup must classify effect.Uncertain.
		port := &stubReviewPort{
			repairFn: func(_ context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
				d, _ := req.CanonicalDigest()
				return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, CanonicalDigest: d, Outcome: evnectere.RepairOutcome("unknown_v2")}, nil
			},
			lookupFn: func(_ context.Context, _ evnectere.ReviewScope, effectKey, _ string) (evnectere.RepairLookupResult, error) {
				return evnectere.RepairLookupResult{Found: false, EffectKey: effectKey}, evcontract.NewError(evcontract.ErrKindUnknown, evcontract.ReasonDispatchUnknown, "unrecognized")
			},
		}
		rx, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: stStub, Port: port, Clock: clk, DefaultSwarmID: "swm-out", DefaultCost: 9})
		rcpt, err := rx.Send(t.Context(), ada.OutboxSlot{OperationID: "op-unknown-v2", MaxCost: 20})
		if err == nil && (rcpt.Applied || rcpt.Rejected || rcpt.ActualCost != 0) {
			t.Fatalf("Send(unknown_v2) falsely settled receipt = %+v", rcpt)
		}
		lk, _, _ := rx.Lookup(t.Context(), "op-unknown-v2")
		if lk != effect.Uncertain {
			t.Fatalf("Lookup(unknown_v2) = %q, want Uncertain", lk)
		}
	})
}

func TestEventumContractPagedSourceReadOnly(t *testing.T) {
	clk := fixedClock{now: time.Date(2026, 12, 24, 12, 35, 0, 0, time.UTC)}
	st, dbPath := openTempReviewWatchStore(t, reviewwatch.SQLiteOptions{Clock: clk})

	rx, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store:          st,
		Clock:          clk,
		DefaultSwarmID: "swm-page",
		DefaultCost:    5,
	})
	if err != nil {
		t.Fatalf("NewReceiver() failed: %v", err)
	}
	for i, op := range []string{"op-p1", "op-p2", "op-p3"} {
		p, _ := json.Marshal(adaeventum.RepairPayload{SwarmID: "swm-page", TaskName: "task-p", SlotID: "slot-" + string(rune('a'+i))})
		if _, err := rx.Send(t.Context(), ada.OutboxSlot{OperationID: op, Payload: string(p), MaxCost: 10}); err != nil {
			t.Fatalf("Send(%q) failed: %v", op, err)
		}
	}
	// Add one open IntentPrepared row to exercise FilterIncremental OpenKeys.
	rxOpen, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store: st, Clock: clk, DefaultSwarmID: "swm-page", DefaultCost: 5,
		Faults: &adaeventum.Faults{AfterPrepareBeforeResolve: func(context.Context, string) error { return errors.New("hold open") }},
	})
	pOpen, _ := json.Marshal(adaeventum.RepairPayload{SwarmID: "swm-page", TaskName: "task-open", SlotID: "slot-open"})
	if _, err := rxOpen.Send(t.Context(), ada.OutboxSlot{OperationID: "op-open", Payload: string(pOpen), MaxCost: 10}); err == nil {
		t.Fatal("expected hold-open error")
	}

	aud := ada.Audience{Tenant: "catena", Subject: "swm-page", Principal: "operator", Conversation: "conv-p", Purpose: "audit", Task: "t-p"}
	entry := memory.SourceEntry{SourceID: "ev-src", Placement: "local", Lineage: "lin-p", Role: memory.RolePrimary, Writer: "eventum", Required: true}

	// Absent StorePath -> SourceMissing.
	missingSrc, err := adaeventum.NewPagedSource(adaeventum.PagedSourceConfig{
		StorePath: filepath.Join(t.TempDir(), "absent.db"),
		SwarmID:   "swm-page",
		Audience:  aud,
	})
	if err != nil {
		t.Fatalf("NewPagedSource(absent) failed: %v", err)
	}
	missingPage, err := missingSrc.ReadPage(t.Context(), entry, memory.PageCursor{}, 0, 8)
	if err != nil || !missingPage.SourceMissing {
		t.Fatalf("ReadPage(absent) = (%+v, %v), want SourceMissing=true", missingPage, err)
	}

	// Snapshot upstream counts before reading to prove zero writes.
	intentsBefore, _ := st.ListRepairIntents(t.Context(), "swm-page")
	obsBefore, _ := st.ListObligations(t.Context(), "swm-page")
	logsBefore, _ := st.ListDecisionLogs(t.Context(), "swm-page")

	src, err := adaeventum.NewPagedSource(adaeventum.PagedSourceConfig{
		StorePath: dbPath,
		SwarmID:   "swm-page",
		Audience:  aud,
	})
	if err != nil {
		t.Fatalf("NewPagedSource() failed: %v", err)
	}

	// Negative offset rejected.
	if _, err := src.ReadPage(t.Context(), entry, memory.PageCursor{}, -1, 4); err == nil {
		t.Fatal("ReadPage(offset=-1) succeeded, want error")
	}

	// Deterministic full paging across page sizes 1, 2, 64.
	var baselineKeys []string
	var baselineRecs []memory.SourceRecord
	for _, pageSize := range []int{1, 2, 64} {
		var collected []memory.SourceRecord
		offset := 0
		for {
			pg, err := src.ReadPage(t.Context(), entry, memory.PageCursor{}, offset, pageSize)
			if err != nil {
				t.Fatalf("ReadPage(size=%d, offset=%d) failed: %v", pageSize, offset, err)
			}
			collected = append(collected, pg.Records...)
			if !pg.HasMore {
				break
			}
			offset = pg.NextOffset
		}
		var keys []string
		for _, r := range collected {
			keys = append(keys, r.RecordKey)
		}
		if len(keys) < 10 {
			t.Fatalf("pageSize=%d collected %d records, want >= 10", pageSize, len(keys))
		}
		if baselineKeys == nil {
			baselineKeys = keys
			baselineRecs = collected
		} else if !reflect.DeepEqual(keys, baselineKeys) {
			t.Fatalf("pageSize=%d keys mismatch:\ngot:  %v\nwant: %v", pageSize, keys, baselineKeys)
		}
	}

	// FilterIncremental: HighWaterSeq + OpenKeys returns open key (even if seq <= HighWaterSeq) plus strictly newer seqs.
	var openKey string
	var maxSeq uint64
	for _, r := range baselineRecs {
		if r.Seq > maxSeq {
			maxSeq = r.Seq
		}
		if r.RecordKey == "eventum:intent:op-open" {
			openKey = r.RecordKey
		}
	}
	if openKey == "" {
		t.Fatal("missing eventum:intent:op-open in paged snapshot")
	}
	cursor := memory.PageCursor{
		HighWaterSeq: maxSeq - 2,
		OpenKeys:     []string{openKey},
	}
	incPage, err := src.ReadPage(t.Context(), entry, cursor, 0, 64)
	if err != nil {
		t.Fatalf("ReadPage(incremental) failed: %v", err)
	}
	foundOpen := false
	newerCount := 0
	for _, r := range incPage.Records {
		if r.RecordKey == openKey {
			foundOpen = true
		} else if r.Seq > cursor.HighWaterSeq {
			newerCount++
		} else {
			t.Fatalf("unexpected non-open record with seq=%d <= HighWaterSeq=%d: %+v", r.Seq, cursor.HighWaterSeq, r)
		}
	}
	if !foundOpen || newerCount != 2 {
		t.Fatalf("incremental page = (foundOpen=%v, newerCount=%d, total=%d), want (true, 2)", foundOpen, newerCount, len(incPage.Records))
	}

	// Verify zero upstream SQLite writes occurred.
	intentsAfter, _ := st.ListRepairIntents(t.Context(), "swm-page")
	obsAfter, _ := st.ListObligations(t.Context(), "swm-page")
	logsAfter, _ := st.ListDecisionLogs(t.Context(), "swm-page")
	if len(intentsAfter) != len(intentsBefore) || len(obsAfter) != len(obsBefore) || len(logsAfter) != len(logsBefore) {
		t.Fatalf("upstream SQLite mutated by PagedSource: before=(%d,%d,%d) after=(%d,%d,%d)",
			len(intentsBefore), len(obsBefore), len(logsBefore), len(intentsAfter), len(obsAfter), len(logsAfter))
	}
}
