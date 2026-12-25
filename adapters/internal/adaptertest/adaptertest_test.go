package adaptertest_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/adapters/internal/adaptertest"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	evcontract "github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/memory"
)

func TestLoopbackPortAuthCountingAndStubHelpers(t *testing.T) {
	ctx := t.Context()
	clk := adaptertest.NewFixedClock(time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC))
	t0 := clk.Now()
	clk.Advance(5 * time.Second)
	if got := clk.Now().Sub(t0); got != 5*time.Second {
		t.Fatalf("FixedClock.Advance delta = %v, want 5s", got)
	}

	lp := adaptertest.StartLoopbackPort(t, "adaptertest-caller", "secret-token")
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

	stub := adaptertest.NewStubReviewPort(evnectere.RepairAlreadyFilled, "sha256:stub-1")
	sres, err := stub.RepairPendingSlot(ctx, req)
	if err != nil || sres.Outcome != evnectere.RepairAlreadyFilled || sres.ReceiptDigest != "sha256:stub-1" {
		t.Fatalf("StubReviewPort.RepairPendingSlot = (%+v, %v)", sres, err)
	}
	slk, err := stub.LookupRepair(ctx, req.Scope, "op-self-1", sres.CanonicalDigest)
	if err != nil || !slk.Found || slk.Result == nil {
		t.Fatalf("StubReviewPort.LookupRepair = (%+v, %v)", slk, err)
	}
	if stub.RepairCalls() != 1 || stub.LookupCalls() != 1 {
		t.Fatalf("stub counts = (%d, %d), want (1, 1)", stub.RepairCalls(), stub.LookupCalls())
	}
}

type refPayload struct {
	SwarmID            string                   `json:"swarmId,omitempty"`
	TaskName           string                   `json:"taskName,omitempty"`
	SlotID             string                   `json:"slotId,omitempty"`
	Subject            *evnectere.ReviewSubject `json:"subject,omitempty"`
	Slot               *evnectere.ReviewSlotRef `json:"slot,omitempty"`
	ExpectedEpoch      uint64                   `json:"expectedEpoch,omitempty"`
	ExpectedAssignment string                   `json:"expectedAssignment,omitempty"`
	ReasonRef          string                   `json:"reasonRef,omitempty"`
}

type refRow struct {
	OpID            string                       `json:"opId"`
	Digest          string                       `json:"digest"`
	Status          string                       `json:"status"` // prepared, inflight, applied, rejected, unresolved
	ReceiptRef      string                       `json:"receiptRef"`
	SwarmID         string                       `json:"swarmId"`
	Outcome         evnectere.RepairOutcome      `json:"outcome"`
}

type refReceiver struct {
	path   string
	caps   adaptertest.Capabilities
	opts   adaptertest.ReceiverOptions
	clock  evcontract.Clock
	mu     sync.Mutex
	execs  map[string]int
}

func (r *refReceiver) DurableDeduplication() bool { return !r.opts.DisableDurableDedup }
func (r *refReceiver) Executions(opID string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.execs[opID]
}

func (r *refReceiver) loadRows() map[string]refRow {
	rows := map[string]refRow{}
	raw, err := os.ReadFile(r.path)
	if err == nil && len(raw) > 0 {
		_ = json.Unmarshal(raw, &rows)
	}
	return rows
}

func (r *refReceiver) saveRows(rows map[string]refRow) error {
	raw, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	return os.WriteFile(r.path, raw, 0o600)
}

func clampRefCost(def, max int64) int64 {
	if max <= 0 {
		if def > 0 {
			return def
		}
		return 0
	}
	if def <= 0 || def > max {
		return max
	}
	return def
}

func (r *refReceiver) buildReq(slot ada.OutboxSlot) (evnectere.RepairPendingSlotRequest, string, error) {
	var p refPayload
	trimmed := strings.TrimSpace(slot.Payload)
	if strings.HasPrefix(trimmed, "{") {
		if err := json.Unmarshal([]byte(trimmed), &p); err != nil {
			return evnectere.RepairPendingSlotRequest{}, "", err
		}
	}
	swarmID := p.SwarmID
	if swarmID == "" {
		swarmID = r.opts.DefaultSwarmID
	}
	subj := evnectere.ReviewSubject{SwarmID: swarmID, TaskName: "task-ref", SubjectDigest: "sha256:ref", Generation: 1, RequiresWitness: true}
	if p.Subject != nil {
		subj = *p.Subject
	}
	slotRef := evnectere.ReviewSlotRef{SlotID: "slot-1", Role: "witness"}
	if p.Slot != nil {
		slotRef = *p.Slot
	}
	epoch := max(uint64(1), p.ExpectedEpoch)
	asg := p.ExpectedAssignment
	if asg == "" {
		asg = "asg-1"
	}
	reasonRef := p.ReasonRef
	if reasonRef == "" {
		reasonRef = "ada:ref"
	}
	req, err := evnectere.NewRepairPendingSlotRequest(slot.OperationID, subj, slotRef, epoch, asg, reasonRef)
	if err != nil {
		return evnectere.RepairPendingSlotRequest{}, "", err
	}
	req.RequestedBy = r.opts.CallerPrincipal
	req.RequestedAt = r.clock.Now().UTC()
	return req, swarmID, nil
}

func (r *refReceiver) Send(ctx context.Context, slot ada.OutboxSlot) (ada.DeliveryReceipt, error) {
	if err := ctx.Err(); err != nil {
		return ada.DeliveryReceipt{}, err
	}
	opID := slot.OperationID
	if r.caps.TrimsOperationID {
		opID = strings.TrimSpace(opID)
	}
	if strings.TrimSpace(opID) == "" {
		return ada.DeliveryReceipt{}, errors.New("blank opID")
	}

	r.mu.Lock()
	rows := r.loadRows()
	existing, found := rows[opID]
	r.mu.Unlock()

	if !r.caps.ValidatesPayloadBeforeDedup && found && !r.opts.DisableDurableDedup && (existing.Status == "applied" || existing.Status == "rejected") {
		return r.rcpt(existing, slot.MaxCost), nil
	}

	req, swarmID, err := r.buildReq(slot)
	if err != nil {
		return ada.DeliveryReceipt{}, err
	}
	digest, err := req.CanonicalDigest()
	if err != nil {
		return ada.DeliveryReceipt{}, err
	}
	if found {
		if r.caps.SupportsDigestConflict && existing.Digest != digest {
			return ada.DeliveryReceipt{}, errors.New("digest conflict")
		}
		if !r.opts.DisableDurableDedup && (existing.Status == "applied" || existing.Status == "rejected") {
			return r.rcpt(existing, slot.MaxCost), nil
		}
		if r.opts.DisableDurableDedup && !r.caps.AllowsTerminalSendReplay && (existing.Status == "applied" || existing.Status == "rejected") {
			return ada.DeliveryReceipt{}, errors.New("illegal transition from terminal state")
		}
	}

	preStatus := "inflight"
	if r.caps.PrePortFaultProvesAbsentWithoutPort {
		preStatus = "prepared"
	}
	row := refRow{OpID: opID, Digest: digest, Status: preStatus, SwarmID: swarmID}
	r.mu.Lock()
	rows = r.loadRows()
	rows[opID] = row
	_ = r.saveRows(rows)
	r.mu.Unlock()

	if r.opts.FaultBeforePort != nil {
		if err := r.opts.FaultBeforePort(ctx, opID); err != nil {
			return ada.DeliveryReceipt{}, err
		}
	}

	row.Status = "inflight"
	r.mu.Lock()
	rows = r.loadRows()
	rows[opID] = row
	_ = r.saveRows(rows)
	r.execs[opID]++
	r.mu.Unlock()

	row.Status = "applied"
	row.Outcome = evnectere.RepairApplied
	row.ReceiptRef = r.caps.ExpectedLocalReceiptPrefix + digest[:12]

	if r.opts.Port != nil {
		res, pErr := r.opts.Port.RepairPendingSlot(ctx, req)
		if pErr != nil {
			return ada.DeliveryReceipt{}, pErr
		}
		row.Outcome = res.Outcome
		if strings.TrimSpace(res.ReceiptDigest) != "" {
			row.ReceiptRef = strings.TrimSpace(res.ReceiptDigest)
		} else {
			row.ReceiptRef = r.caps.ExpectedPortReceiptPrefix + digest[:12]
		}
		switch res.Outcome {
		case evnectere.RepairApplied, evnectere.RepairAlreadyFilled:
			row.Status = "applied"
		case evnectere.RepairBlocked, evnectere.RepairSuperseded:
			row.Status = "rejected"
		case evnectere.RepairUnknown:
			return ada.DeliveryReceipt{}, errors.New("ambiguous repair outcome")
		default:
			if r.caps.RejectsUnknownRepairOutcome {
				return ada.DeliveryReceipt{}, errors.New("unrecognized repair outcome")
			}
			row.Status = "unresolved"
		}
	}

	if r.opts.FaultAfterPort != nil {
		if err := r.opts.FaultAfterPort(ctx, opID); err != nil {
			return ada.DeliveryReceipt{}, err
		}
	}

	r.mu.Lock()
	rows = r.loadRows()
	rows[opID] = row
	_ = r.saveRows(rows)
	r.mu.Unlock()
	return r.rcpt(row, slot.MaxCost), nil
}

func (r *refReceiver) rcpt(row refRow, maxCost int64) ada.DeliveryReceipt {
	out := ada.DeliveryReceipt{OperationID: row.OpID, ReceiptRef: row.ReceiptRef}
	switch row.Status {
	case "applied":
		out.Applied = true
		out.ActualCost = clampRefCost(r.opts.DefaultCost, maxCost)
	case "rejected":
		out.Rejected = true
	}
	return out
}

func (r *refReceiver) Lookup(ctx context.Context, opID string) (effect.Lookup, ada.DeliveryReceipt, error) {
	if err := ctx.Err(); err != nil {
		return effect.Uncertain, ada.DeliveryReceipt{}, err
	}
	if r.caps.TrimsOperationID {
		opID = strings.TrimSpace(opID)
	}
	if strings.TrimSpace(opID) == "" {
		return effect.Uncertain, ada.DeliveryReceipt{}, errors.New("blank opID")
	}

	r.mu.Lock()
	rows := r.loadRows()
	row, found := rows[opID]
	r.mu.Unlock()

	if !found {
		if r.opts.Port != nil {
			scope := evnectere.ReviewScope{SwarmID: r.opts.DefaultSwarmID, CallerPrincipal: r.opts.CallerPrincipal}
			res, err := r.opts.Port.LookupRepair(ctx, scope, opID, "")
			lk := reviewwatch.MapRepairLookupToMaterEffect(res, err)
			if err != nil {
				return effect.Uncertain, ada.DeliveryReceipt{}, err
			}
			return lk, ada.DeliveryReceipt{}, nil
		}
		return effect.ProvenAbsent, ada.DeliveryReceipt{}, nil
	}

	switch row.Status {
	case "applied":
		return effect.Applied, r.rcpt(row, r.opts.DefaultCost), nil
	case "rejected":
		return effect.Rejected, r.rcpt(row, 0), nil
	case "prepared":
		return effect.ProvenAbsent, ada.DeliveryReceipt{}, nil
	case "inflight":
		if r.opts.Port != nil {
			scope := evnectere.ReviewScope{SwarmID: row.SwarmID, CallerPrincipal: r.opts.CallerPrincipal}
			res, err := r.opts.Port.LookupRepair(ctx, scope, opID, "")
			lk := reviewwatch.MapRepairLookupToMaterEffect(res, err)
			if err != nil {
				return effect.Uncertain, ada.DeliveryReceipt{}, err
			}
			if res.Found && res.Result != nil && (lk == effect.Applied || lk == effect.Rejected) {
				if lk == effect.Applied {
					row.Status = "applied"
				} else {
					row.Status = "rejected"
				}
				row.ReceiptRef = res.Result.ReceiptDigest
				if row.ReceiptRef == "" {
					row.ReceiptRef = r.caps.ExpectedPortReceiptPrefix + res.Result.CanonicalDigest[:12]
				}
				r.mu.Lock()
				rows = r.loadRows()
				rows[opID] = row
				_ = r.saveRows(rows)
				r.mu.Unlock()
				return lk, r.rcpt(row, r.opts.DefaultCost), nil
			}
			return lk, ada.DeliveryReceipt{}, nil
		}
		return effect.Uncertain, ada.DeliveryReceipt{}, nil
	default:
		return effect.Uncertain, ada.DeliveryReceipt{}, nil
	}
}

type refPagedSource struct {
	path string
}

func (s *refPagedSource) ReadPage(ctx context.Context, entry memory.SourceEntry, cursor memory.PageCursor, offset, pageSize int) (memory.SourcePage, error) {
	if err := ctx.Err(); err != nil {
		return memory.SourcePage{}, err
	}
	if offset < 0 {
		return memory.SourcePage{}, errors.New("negative offset")
	}
	raw, err := os.ReadFile(s.path)
	if os.IsNotExist(err) {
		return memory.SourcePage{SourceMissing: true}, nil
	}
	if err != nil {
		return memory.SourcePage{Inaccessible: true}, err
	}
	var all []memory.SourceRecord
	if err := json.Unmarshal(raw, &all); err != nil {
		return memory.SourcePage{Inaccessible: true}, err
	}
	var filtered []memory.SourceRecord
	openSet := map[string]struct{}{}
	for _, k := range cursor.OpenKeys {
		openSet[k] = struct{}{}
	}
	for _, rec := range all {
		rec.SourceID, rec.Placement, rec.Lineage, rec.Role = entry.SourceID, entry.Placement, entry.Lineage, entry.Role
		if cursor.HighWaterSeq == 0 && len(openSet) == 0 {
			filtered = append(filtered, rec)
			continue
		}
		if rec.Seq > cursor.HighWaterSeq {
			filtered = append(filtered, rec)
		} else if _, ok := openSet[rec.RecordKey]; ok {
			filtered = append(filtered, rec)
		}
	}
	if offset >= len(filtered) {
		return memory.SourcePage{NextOffset: offset, HasMore: false, ReadBoundary: fmt.Sprintf("ref:%d", len(all)), Schema: "ref/v1"}, nil
	}
	end := min(offset+pageSize, len(filtered))
	return memory.SourcePage{
		Records:      filtered[offset:end],
		NextOffset:   end,
		HasMore:      end < len(filtered),
		ReadBoundary: fmt.Sprintf("ref:%d", len(all)),
		Schema:       "ref/v1",
	}, nil
}

func newRefTarget(name string, caps adaptertest.Capabilities) adaptertest.Target {
	return adaptertest.Target{
		Name:         name,
		Capabilities: caps,
		NewNilStoreReceiver: func() error {
			return errors.New("nil store")
		},
		OpenReceiver: func(t *testing.T, opts adaptertest.ReceiverOptions) (adaptertest.ReceiverWithExecs, func()) {
			t.Helper()
			clk := opts.Clock
			if clk == nil {
				clk = adaptertest.NewFixedClock(time.Time{})
			}
			return &refReceiver{
				path:  opts.StorePath,
				caps:  caps,
				opts:  opts,
				clock: clk,
				execs: map[string]int{},
			}, func() {}
		},
		MakePayload: func(t *testing.T, swarmID string, proj *evnectere.ReviewSlotProjection, variant string) string {
			t.Helper()
			p := refPayload{SwarmID: swarmID, ReasonRef: "reason-" + variant}
			if proj != nil {
				subj := proj.Subject
				slot := proj.Slot
				p.Subject = &subj
				p.Slot = &slot
				p.ExpectedEpoch = proj.Epoch
				p.ExpectedAssignment = proj.CurrentAssignment.AssignmentID
			}
			b, err := json.Marshal(p)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			return string(b)
		},
		OpenPagedSource: func(_ *testing.T, opts adaptertest.PagedSourceOptions) (memory.PagedSource, error) {
			return &refPagedSource{path: opts.StorePath}, nil
		},
		SeedPagedStore: func(t *testing.T, storePath, _ string) (int, string, func(t *testing.T)) {
			t.Helper()
			ts := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
			recs := []memory.SourceRecord{
				{RecordKey: "ref:1", LogicalID: "ref:1", Version: 1, Seq: 1, Status: memory.RecordOpen, Tenant: "catena", Subject: "paged-subj", Principal: "op", Conversation: "c1", Purpose: "audit", Task: "t1", Author: "ref", Attribution: memory.AttributionSystem, Body: "open-1", UpdatedAt: ts, EventTime: ts, RecordedTime: ts},
				{RecordKey: "ref:2", LogicalID: "ref:2", Version: 1, Seq: 2, Status: memory.RecordClosed, Tenant: "catena", Subject: "paged-subj", Principal: "op", Conversation: "c1", Purpose: "audit", Task: "t1", Author: "ref", Attribution: memory.AttributionSystem, Body: "closed-2", UpdatedAt: ts, EventTime: ts, RecordedTime: ts},
				{RecordKey: "ref:3", LogicalID: "ref:3", Version: 1, Seq: 3, Status: memory.RecordClosed, Tenant: "catena", Subject: "paged-subj", Principal: "op", Conversation: "c1", Purpose: "audit", Task: "t1", Author: "ref", Attribution: memory.AttributionSystem, Body: "closed-3", UpdatedAt: ts, EventTime: ts, RecordedTime: ts},
				{RecordKey: "ref:4", LogicalID: "ref:4", Version: 1, Seq: 4, Status: memory.RecordClosed, Tenant: "catena", Subject: "paged-subj", Principal: "op", Conversation: "c1", Purpose: "audit", Task: "t1", Author: "ref", Attribution: memory.AttributionSystem, Body: "closed-4", UpdatedAt: ts, EventTime: ts, RecordedTime: ts},
			}
			raw, _ := json.Marshal(recs)
			if err := os.WriteFile(storePath, raw, 0o600); err != nil {
				t.Fatalf("seed write: %v", err)
			}
			return 4, "ref:1", func(t *testing.T) {
				t.Helper()
				recs[0].Status = memory.RecordClosed
				recs[0].Version = 2
				recs[0].Body = "closed-1"
				raw2, _ := json.Marshal(recs)
				if err := os.WriteFile(storePath, raw2, 0o600); err != nil {
					t.Fatalf("closeOpen write: %v", err)
				}
			}
		},
	}
}

func TestRunContractSuiteBothCapabilityProfiles(t *testing.T) {
	t.Run("eventum_profile", func(t *testing.T) {
		adaptertest.RunContractSuite(t, newRefTarget("ref-eventum", adaptertest.Capabilities{
			SupportsDigestConflict:              true,
			PrePortFaultProvesAbsentWithoutPort: true,
			AllowsTerminalSendReplay:            true,
			ValidatesPayloadBeforeDedup:         true,
			TrimsOperationID:                    false,
			RejectsUnknownRepairOutcome:         false,
			ExpectedLocalReceiptPrefix:          "evtm:",
			ExpectedPortReceiptPrefix:           "evtm:",
		}))
	})
	t.Run("nectere_profile", func(t *testing.T) {
		adaptertest.RunContractSuite(t, newRefTarget("ref-nectere", adaptertest.Capabilities{
			SupportsDigestConflict:              false,
			PrePortFaultProvesAbsentWithoutPort: false,
			AllowsTerminalSendReplay:            false,
			ValidatesPayloadBeforeDedup:         false,
			TrimsOperationID:                    true,
			RejectsUnknownRepairOutcome:         true,
			ExpectedLocalReceiptPrefix:          "nectere-ob:",
			ExpectedPortReceiptPrefix:           "nectere-rp:",
		}))
	})
}
