// Package nectere implements Catena Ada's live Nectere adapter: an ada.Receiver
// and a read-only mater/memory.PagedSource backed directly by Nectere's real
// TurnLoop SQLite WAL outbox store (github.com/WillBeebe/nectere/v2/turnloopapi)
// and Nectere's real authenticated Watch & Repair Port (ReviewPort).
package nectere

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"

	"github.com/WillBeebe/ada"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/memory"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
	_ "modernc.org/sqlite"
)

const (
	defaultSwarmID   = "ada-nectere"
	defaultPrincipal = "ada-nectere-adapter"
	defaultPageSize  = 64
	memorySchema     = "nectere.turnloop.memory/v1"
)

// DecisionIDForOperation returns the deterministic TurnLoop decision_id paired
// with opID so Receiver.Send and Receiver.Lookup address Nectere's exact
// composite primary key (decision_id, action_id) without cross-decision collision.
func DecisionIDForOperation(opID string) string {
	return "ada-dec-" + strings.TrimSpace(opID)
}

// ActionPayload optionally encodes explicit Nectere TurnLoop/ReviewPort fields
// inside ada.OutboxSlot.Payload as JSON.
type ActionPayload struct {
	SwarmID            string                   `json:"swarmId,omitempty"`
	TaskName           string                   `json:"taskName,omitempty"`
	SlotID             string                   `json:"slotId,omitempty"`
	Subject            *evnectere.ReviewSubject `json:"subject,omitempty"`
	Slot               *evnectere.ReviewSlotRef `json:"slot,omitempty"`
	SubjectDigest      string                   `json:"subjectDigest,omitempty"`
	ExpectedEpoch      uint64                   `json:"expectedEpoch,omitempty"`
	ExpectedAssignment string                   `json:"expectedAssignment,omitempty"`
	ReasonCode         string                   `json:"reasonCode,omitempty"`
	ReasonRef          string                   `json:"reasonRef,omitempty"`
	PinnedReviewer     string                   `json:"pinnedReviewer,omitempty"`
	RequiredFamily     string                   `json:"requiredFamily,omitempty"`
}

// Faults injects deterministic interruptions around Nectere's TurnLoop outbox
// dispatch and ReviewPort persistence boundaries for crash-recovery testing.
type Faults struct {
	AfterOutboxDispatch    func(ctx context.Context, opID string) error
	AfterPortBeforePersist func(ctx context.Context, opID string) error
}

// ReceiverConfig configures a live Nectere-backed ada.Receiver.
type ReceiverConfig struct {
	Outbox              *turnloopapi.OutboxStore
	ReviewPort          evnectere.ReviewPort
	Clock               contract.Clock
	DefaultSwarmID      string
	CallerPrincipal     string
	DefaultCost         int64
	DisableDurableDedup bool
	Faults              *Faults
}

// Receiver implements ada.Receiver over Nectere's real TurnLoop SQLite outbox
// (turnloopapi.OutboxStore) and optional authenticated evnectere.ReviewPort.
type Receiver struct {
	outbox              *turnloopapi.OutboxStore
	port                evnectere.ReviewPort
	clock               contract.Clock
	defaultSwarmID      string
	principal           string
	defaultCost         int64
	disableDurableDedup bool
	faults              *Faults

	mu    sync.Mutex
	execs map[string]int
}

var _ ada.Receiver = (*Receiver)(nil)

// NewReceiver constructs a live Nectere Receiver backed by cfg.Outbox.
func NewReceiver(cfg ReceiverConfig) (*Receiver, error) {
	if cfg.Outbox == nil {
		return nil, errors.New("adapters/nectere: turnloopapi OutboxStore is required")
	}
	clk := cfg.Clock
	if clk == nil {
		clk = contract.SystemClock{}
	}
	swarmID := strings.TrimSpace(cfg.DefaultSwarmID)
	if swarmID == "" {
		swarmID = defaultSwarmID
	}
	principal := strings.TrimSpace(cfg.CallerPrincipal)
	if principal == "" {
		principal = defaultPrincipal
	}
	return &Receiver{
		outbox:              cfg.Outbox,
		port:                cfg.ReviewPort,
		clock:               clk,
		defaultSwarmID:      swarmID,
		principal:           principal,
		defaultCost:         cfg.DefaultCost,
		disableDurableDedup: cfg.DisableDurableDedup,
		faults:              cfg.Faults,
		execs:               make(map[string]int),
	}, nil
}

// DurableDeduplication reports whether durable outbox + ReviewPort EffectKey
// deduplication is active across interruptions.
func (r *Receiver) DurableDeduplication() bool {
	return !r.disableDurableDedup
}

// Executions returns the number of live dispatch executions attempted for opID.
func (r *Receiver) Executions(opID string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.execs[opID]
}

// Send atomically commits a Fari-validated Nectere TurnLoop decision and
// outbox action, transitions it to OutboxDispatched before invoking the live
// ReviewPort (if attached), and records the settled ActionResult.
func (r *Receiver) Send(ctx context.Context, slot ada.OutboxSlot) (ada.DeliveryReceipt, error) {
	if err := ctx.Err(); err != nil {
		return ada.DeliveryReceipt{}, err
	}
	opID := strings.TrimSpace(slot.OperationID)
	if opID == "" {
		return ada.DeliveryReceipt{}, errors.New("adapters/nectere: slot operation ID is required")
	}

	decisionID := DecisionIDForOperation(opID)
	existing, found, err := r.outbox.LookupAction(ctx, decisionID, opID)
	if err != nil {
		return ada.DeliveryReceipt{}, fmt.Errorf("adapters/nectere: lookup outbox action: %w", err)
	}
	if found && !r.disableDurableDedup {
		switch existing.Status {
		case turnloopapi.OutboxApplied:
			return r.receiptFromAction(existing, slot.MaxCost), nil
		case turnloopapi.OutboxRejected, turnloopapi.OutboxStale:
			return r.receiptFromAction(existing, 0), nil
		}
	}

	req, swarmID, err := r.buildRepairRequest(slot)
	if err != nil {
		return ada.DeliveryReceipt{}, err
	}
	now := r.clock.Now().UTC()

	if !found {
		if _, _, err := r.outbox.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
			DecisionID:     decisionID,
			ActionID:       opID,
			SwarmID:        swarmID,
			TaskName:       req.Subject.TaskName,
			ReviewID:       req.Slot.SlotID,
			PlanHead:       "head-" + shortHex(opID),
			TriggerEventID: "ada-op-" + opID,
			SubjectDigest:  req.Subject.SubjectDigest,
			TaskGeneration: req.Subject.Generation,
			Now:            now,
		}); err != nil {
			return ada.DeliveryReceipt{}, fmt.Errorf("adapters/nectere: commit turnloop decision: %w", err)
		}
	}

	if _, err := r.outbox.MarkActionDispatched(ctx, decisionID, opID, now); err != nil {
		return ada.DeliveryReceipt{}, fmt.Errorf("adapters/nectere: mark outbox dispatched: %w", err)
	}
	if r.faults != nil && r.faults.AfterOutboxDispatch != nil {
		if fErr := r.faults.AfterOutboxDispatch(ctx, opID); fErr != nil {
			return ada.DeliveryReceipt{}, fErr
		}
	}

	r.mu.Lock()
	r.execs[opID]++
	r.mu.Unlock()

	var (
		applyStatus = turnloopapi.ApplyApplied
		outStatus   = turnloopapi.OutboxApplied
		receiptRef  = "nectere-ob:" + shortHex(opID)
	)
	if r.port != nil {
		res, pErr := r.port.RepairPendingSlot(ctx, req)
		if pErr != nil {
			return ada.DeliveryReceipt{}, fmt.Errorf("adapters/nectere: review port repair: %w", pErr)
		}
		if res.ReceiptDigest != "" {
			receiptRef = res.ReceiptDigest
		}
		switch res.Outcome {
		case evnectere.RepairApplied, evnectere.RepairAlreadyFilled:
			applyStatus = turnloopapi.ApplyApplied
			outStatus = turnloopapi.OutboxApplied
		case evnectere.RepairBlocked, evnectere.RepairSuperseded:
			applyStatus = turnloopapi.ApplyRejected
			outStatus = turnloopapi.OutboxRejected
		default:
			return ada.DeliveryReceipt{}, errors.New("adapters/nectere: ambiguous review port repair outcome")
		}
	}

	if r.faults != nil && r.faults.AfterPortBeforePersist != nil {
		if fErr := r.faults.AfterPortBeforePersist(ctx, opID); fErr != nil {
			return ada.DeliveryReceipt{}, fErr
		}
	}

	if err := r.outbox.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
		DecisionID: decisionID,
		ActionID:   opID,
		Status:     applyStatus,
		ReceiptRef: receiptRef,
		RecordedAt: r.clock.Now().UTC(),
	}); err != nil {
		return ada.DeliveryReceipt{}, fmt.Errorf("adapters/nectere: record outbox outcome: %w", err)
	}

	updated := turnloopapi.OutboxAction{
		DecisionID: decisionID,
		ActionID:   opID,
		SwarmID:    swarmID,
		Status:     outStatus,
		ReceiptRef: receiptRef,
	}
	return r.receiptFromAction(updated, slot.MaxCost), nil
}

// Lookup inspects Nectere's real TurnLoop SQLite outbox by exact composite key
// (decision_id, action_id) and reconciles in-flight rows against the live
// ReviewPort into Mater's effect.Lookup taxonomy.
func (r *Receiver) Lookup(ctx context.Context, opID string) (effect.Lookup, ada.DeliveryReceipt, error) {
	if err := ctx.Err(); err != nil {
		return effect.Uncertain, ada.DeliveryReceipt{}, err
	}
	opID = strings.TrimSpace(opID)
	if opID == "" {
		return effect.Uncertain, ada.DeliveryReceipt{}, errors.New("adapters/nectere: operation ID is required")
	}

	decisionID := DecisionIDForOperation(opID)
	rec, found, err := r.outbox.LookupAction(ctx, decisionID, opID)
	if err != nil {
		return effect.Uncertain, ada.DeliveryReceipt{}, fmt.Errorf("adapters/nectere: lookup outbox: %w", err)
	}
	if !found {
		if r.port != nil {
			scope := evnectere.ReviewScope{SwarmID: r.defaultSwarmID, CallerPrincipal: r.principal}
			res, lerr := r.port.LookupRepair(ctx, scope, opID, "")
			lookup := reviewwatch.MapRepairLookupToMaterEffect(res, lerr)
			if lerr != nil {
				return effect.Uncertain, ada.DeliveryReceipt{}, lerr
			}
			if res.Found && res.Result != nil {
				return lookup, r.receiptFromPortResult(opID, *res.Result, r.defaultCost), nil
			}
			return lookup, ada.DeliveryReceipt{}, nil
		}
		return effect.ProvenAbsent, ada.DeliveryReceipt{}, nil
	}

	switch rec.Status {
	case turnloopapi.OutboxApplied:
		return effect.Applied, r.receiptFromAction(rec, r.defaultCost), nil
	case turnloopapi.OutboxRejected, turnloopapi.OutboxStale:
		return effect.Rejected, r.receiptFromAction(rec, 0), nil
	case turnloopapi.OutboxPending:
		return effect.ProvenAbsent, ada.DeliveryReceipt{}, nil
	case turnloopapi.OutboxDispatched, turnloopapi.OutboxUnknown:
		if r.port != nil {
			scope := evnectere.ReviewScope{SwarmID: rec.SwarmID, CallerPrincipal: r.principal}
			res, lerr := r.port.LookupRepair(ctx, scope, opID, "")
			lookup := reviewwatch.MapRepairLookupToMaterEffect(res, lerr)
			if lerr != nil {
				return effect.Uncertain, ada.DeliveryReceipt{}, lerr
			}
			if res.Found && res.Result != nil && (lookup == effect.Applied || lookup == effect.Rejected) {
				nextStatus := turnloopapi.ApplyApplied
				if lookup == effect.Rejected {
					nextStatus = turnloopapi.ApplyRejected
				}
				ref := res.Result.ReceiptDigest
				if ref == "" {
					ref = "nectere-rp:" + shortHex(res.Result.CanonicalDigest)
				}
				_ = r.outbox.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
					DecisionID: rec.DecisionID,
					ActionID:   opID,
					Status:     nextStatus,
					ReceiptRef: ref,
					RecordedAt: r.clock.Now().UTC(),
				})
				return lookup, r.receiptFromPortResult(opID, *res.Result, r.defaultCost), nil
			}
			return lookup, ada.DeliveryReceipt{}, nil
		}
		return effect.Uncertain, ada.DeliveryReceipt{}, nil
	default:
		return effect.Uncertain, ada.DeliveryReceipt{}, nil
	}
}

func (r *Receiver) buildRepairRequest(slot ada.OutboxSlot) (evnectere.RepairPendingSlotRequest, string, error) {
	var parsed ActionPayload
	trimmed := strings.TrimSpace(slot.Payload)
	if strings.HasPrefix(trimmed, "{") {
		if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
			return evnectere.RepairPendingSlotRequest{}, "", fmt.Errorf("adapters/nectere: decode action payload: %w", err)
		}
	}
	swarmID := strings.TrimSpace(parsed.SwarmID)
	if swarmID == "" && parsed.Subject != nil {
		swarmID = strings.TrimSpace(parsed.Subject.SwarmID)
	}
	if swarmID == "" {
		swarmID = r.defaultSwarmID
	}
	taskName := strings.TrimSpace(parsed.TaskName)
	if taskName == "" && parsed.Subject != nil {
		taskName = strings.TrimSpace(parsed.Subject.TaskName)
	}
	if taskName == "" {
		taskName = sanitizeToken(slot.ActionKind, "turnloop-action")
	}
	slotID := strings.TrimSpace(parsed.SlotID)
	if slotID == "" && parsed.Slot != nil {
		slotID = strings.TrimSpace(parsed.Slot.SlotID)
	}
	if slotID == "" {
		slotID = sanitizeToken(slot.SlotName, "slot-1")
	}
	epoch := parsed.ExpectedEpoch
	if epoch == 0 {
		epoch = 1
	}
	assignment := strings.TrimSpace(parsed.ExpectedAssignment)
	if assignment == "" {
		assignment = "asg-" + sanitizeToken(slot.DecisionID, "initial")
	}
	reasonCode := strings.TrimSpace(parsed.ReasonCode)
	if reasonCode == "" {
		reasonCode = evnectere.RepairReasonConfirmedTerminalLoss
	}
	reasonRef := strings.TrimSpace(parsed.ReasonRef)
	if reasonRef == "" {
		reasonRef = sanitizeToken("ada:"+slot.Purpose+":"+slot.Destination, "ada:nectere")
	}

	var subj evnectere.ReviewSubject
	if parsed.Subject != nil {
		subj = *parsed.Subject
		if strings.TrimSpace(subj.SwarmID) == "" {
			subj.SwarmID = swarmID
		}
	} else {
		subj = evnectere.ReviewSubject{
			SwarmID:         swarmID,
			TaskName:        taskName,
			SubjectDigest:   sanitizeToken(parsed.SubjectDigest, sanitizeToken(slot.InputDigest, "sha256:ada")),
			Generation:      1,
			RequiresWitness: true,
		}
	}
	var slotRef evnectere.ReviewSlotRef
	if parsed.Slot != nil {
		slotRef = *parsed.Slot
	} else {
		slotRef = evnectere.ReviewSlotRef{
			SlotID:         slotID,
			Role:           "witness",
			RequiredFamily: strings.TrimSpace(parsed.RequiredFamily),
			PinnedReviewer: strings.TrimSpace(parsed.PinnedReviewer),
		}
	}
	req, err := evnectere.NewRepairPendingSlotRequest(slot.OperationID, subj, slotRef, epoch, assignment, reasonRef)
	if err != nil {
		return evnectere.RepairPendingSlotRequest{}, "", err
	}
	req.ReasonCode = reasonCode
	req.RequestedBy = r.principal
	req.RequestedAt = r.clock.Now().UTC()
	return req, swarmID, nil
}

func (r *Receiver) receiptFromAction(rec turnloopapi.OutboxAction, maxCost int64) ada.DeliveryReceipt {
	ref := rec.ReceiptRef
	if ref == "" {
		ref = "nectere-ob:" + shortHex(rec.ActionID)
	}
	rcpt := ada.DeliveryReceipt{
		OperationID: rec.ActionID,
		ReceiptRef:  ref,
	}
	switch rec.Status {
	case turnloopapi.OutboxApplied:
		rcpt.Applied = true
		rcpt.ActualCost = clampCost(r.defaultCost, maxCost)
	case turnloopapi.OutboxRejected, turnloopapi.OutboxStale:
		rcpt.Rejected = true
	case turnloopapi.OutboxPending:
		rcpt.Pending = true
	}
	return rcpt
}

func (r *Receiver) receiptFromPortResult(opID string, res evnectere.RepairPendingSlotResult, maxCost int64) ada.DeliveryReceipt {
	ref := strings.TrimSpace(res.ReceiptDigest)
	if ref == "" {
		ref = "nectere-rp:" + shortHex(res.CanonicalDigest)
	}
	rcpt := ada.DeliveryReceipt{
		OperationID: opID,
		ReceiptRef:  ref,
	}
	switch res.Outcome {
	case evnectere.RepairApplied, evnectere.RepairAlreadyFilled:
		rcpt.Applied = true
		rcpt.ActualCost = clampCost(r.defaultCost, maxCost)
	case evnectere.RepairBlocked, evnectere.RepairSuperseded:
		rcpt.Rejected = true
	}
	return rcpt
}

// PagedSourceConfig configures a read-only mater/memory.PagedSource backed by
// Nectere's real TurnLoop SQLite outbox and optional authenticated ReviewPort.
type PagedSourceConfig struct {
	Outbox      *turnloopapi.OutboxStore
	OutboxPath  string
	ReviewPort  evnectere.ReviewPort
	SwarmID     string
	Principal   string
	Audience    ada.Audience
	Author      string
	Attribution memory.AttributionKind
}

// PagedSource implements memory.PagedSource over Nectere's real TurnLoop
// SQLite outbox tables and optional live ReviewPort snapshots without mutating
// upstream state.
type PagedSource struct {
	outbox      *turnloopapi.OutboxStore
	outboxPath  string
	port        evnectere.ReviewPort
	swarmID     string
	principal   string
	audience    ada.Audience
	author      string
	attribution memory.AttributionKind
}

var _ memory.PagedSource = (*PagedSource)(nil)

// NewPagedSource validates cfg and builds a read-only Nectere PagedSource.
func NewPagedSource(cfg PagedSourceConfig) (*PagedSource, error) {
	if cfg.Outbox == nil && strings.TrimSpace(cfg.OutboxPath) == "" && cfg.ReviewPort == nil {
		return nil, errors.New("adapters/nectere: Outbox, OutboxPath, or ReviewPort is required")
	}
	if err := cfg.Audience.ToMemoryAudience().Validate(); err != nil {
		return nil, fmt.Errorf("adapters/nectere: invalid audience: %w", err)
	}
	author := strings.TrimSpace(cfg.Author)
	if author == "" {
		author = "nectere-turnloop"
	}
	attr := cfg.Attribution
	if attr == "" {
		attr = memory.AttributionSystem
	}
	principal := strings.TrimSpace(cfg.Principal)
	if principal == "" {
		principal = defaultPrincipal
	}
	return &PagedSource{
		outbox:      cfg.Outbox,
		outboxPath:  strings.TrimSpace(cfg.OutboxPath),
		port:        cfg.ReviewPort,
		swarmID:     strings.TrimSpace(cfg.SwarmID),
		principal:   principal,
		audience:    cfg.Audience,
		author:      author,
		attribution: attr,
	}, nil
}

// ReadPage reads a deterministic bounded page of TurnLoop outbox rows and
// optional redacted ReviewPort slot projections without mutating upstream state.
func (s *PagedSource) ReadPage(ctx context.Context, entry memory.SourceEntry, cursor memory.PageCursor, offset int, pageSize int) (memory.SourcePage, error) {
	if err := ctx.Err(); err != nil {
		return memory.SourcePage{}, err
	}
	if offset < 0 {
		return memory.SourcePage{}, errors.New("adapters/nectere: negative page offset")
	}
	if pageSize <= 0 {
		pageSize = defaultPageSize
	}

	outbox := s.outbox
	var closeOutbox func()
	if outbox == nil && s.outboxPath != "" {
		if _, err := os.Stat(s.outboxPath); err != nil {
			if os.IsNotExist(err) {
				return memory.SourcePage{SourceMissing: true}, nil
			}
			return memory.SourcePage{Inaccessible: true}, err
		}
		opened, err := turnloopapi.OpenOutboxStore(ctx, s.outboxPath)
		if err != nil {
			return memory.SourcePage{Inaccessible: true}, err
		}
		outbox = opened
		closeOutbox = func() { _ = opened.Close() }
	}
	if closeOutbox != nil {
		defer closeOutbox()
	}

	records, err := s.snapshotRecords(ctx, outbox, entry)
	if err != nil {
		return memory.SourcePage{Inaccessible: true}, err
	}
	filtered := filterIncremental(records, cursor)
	total := len(filtered)
	boundary := fmt.Sprintf("nectere:turnloop:total=%d", len(records))
	if offset >= total {
		return memory.SourcePage{
			NextOffset:   offset,
			HasMore:      false,
			ReadBoundary: boundary,
			Schema:       memorySchema,
		}, nil
	}
	end := min(offset+pageSize, total)
	return memory.SourcePage{
		Records:      filtered[offset:end],
		NextOffset:   end,
		HasMore:      end < total,
		ReadBoundary: boundary,
		Schema:       memorySchema,
	}, nil
}

func (s *PagedSource) snapshotRecords(ctx context.Context, outbox *turnloopapi.OutboxStore, entry memory.SourceEntry) ([]memory.SourceRecord, error) {
	var out []memory.SourceRecord
	var seq uint64
	var prevClaim string
	build := 0

	if outbox != nil {
		actions, err := outbox.LoadOutboxActions(ctx, s.swarmID)
		if err != nil {
			return nil, err
		}
		decisions, err := outbox.LoadDecisions(ctx, s.swarmID)
		if err != nil {
			return nil, err
		}
		observations, err := outbox.LoadTurnObservations(ctx, s.swarmID)
		if err != nil {
			return nil, err
		}

		for _, act := range actions {
			seq++
			build++
			status := memory.RecordOpen
			if act.Status.IsTerminal() {
				status = memory.RecordClosed
			}
			claimRef := "nectere-action-" + act.ActionID
			out = append(out, memory.SourceRecord{
				SourceID:     entry.SourceID,
				Placement:    entry.Placement,
				Lineage:      entry.Lineage,
				Role:         entry.Role,
				RecordKey:    "nectere:action:" + act.DecisionID + ":" + act.ActionID,
				LogicalID:    "nectere:action:" + act.ActionID,
				Version:      max(1, uint64(act.Attempts)),
				Seq:          seq,
				Status:       status,
				UpdatedAt:    act.UpdatedAt,
				EventTime:    act.CreatedAt,
				RecordedTime: act.UpdatedAt,
				Tenant:       s.audience.Tenant,
				Subject:      s.audience.Subject,
				Principal:    s.audience.Principal,
				Conversation: s.audience.Conversation,
				Purpose:      s.audience.Purpose,
				Task:         s.audience.Task,
				Author:       s.author,
				Attribution:  s.attribution,
				Title:        "nectere outbox action " + act.ActionID,
				Body:         fmt.Sprintf("swarm=%s decision=%s kind=%s status=%s receipt=%s", act.SwarmID, act.DecisionID, act.Kind, act.Status, act.ReceiptRef),
				ClaimRef:     claimRef,
				Supersedes:   prevClaim,
				Build:        build,
				Metadata: map[string]string{
					"kind":        "turnloop_action",
					"swarm_id":    act.SwarmID,
					"decision_id": act.DecisionID,
					"action_id":   act.ActionID,
					"status":      string(act.Status),
					"receipt_ref": act.ReceiptRef,
				},
			})
			prevClaim = claimRef
		}

		for _, dec := range decisions {
			seq++
			status := memory.RecordOpen
			if dec.Status == turnloopapi.DecisionSettled || dec.Status == turnloopapi.DecisionStaleRebased || dec.Status == turnloopapi.DecisionStaleExhausted {
				status = memory.RecordClosed
			}
			out = append(out, memory.SourceRecord{
				SourceID:     entry.SourceID,
				Placement:    entry.Placement,
				Lineage:      entry.Lineage,
				Role:         entry.Role,
				RecordKey:    "nectere:decision:" + dec.DecisionID,
				LogicalID:    "nectere:decision:" + dec.DecisionID,
				Version:      1,
				Seq:          seq,
				Status:       status,
				UpdatedAt:    dec.UpdatedAt,
				EventTime:    dec.CreatedAt,
				RecordedTime: dec.UpdatedAt,
				Tenant:       s.audience.Tenant,
				Subject:      s.audience.Subject,
				Principal:    s.audience.Principal,
				Conversation: s.audience.Conversation,
				Purpose:      s.audience.Purpose,
				Task:         s.audience.Task,
				Author:       s.author,
				Attribution:  s.attribution,
				Title:        "nectere decision " + dec.DecisionID,
				Body:         fmt.Sprintf("swarm=%s trigger=%s status=%s policy=%s", dec.SwarmID, dec.TriggerEventID, dec.Status, dec.PolicyVersion),
				Metadata: map[string]string{
					"kind":        "turnloop_decision",
					"swarm_id":    dec.SwarmID,
					"decision_id": dec.DecisionID,
					"status":      string(dec.Status),
				},
			})
		}

		for _, obs := range observations {
			seq++
			recKey := fmt.Sprintf("nectere:observation:%s:%s", obs.Source, obs.EventID)
			out = append(out, memory.SourceRecord{
				SourceID:     entry.SourceID,
				Placement:    entry.Placement,
				Lineage:      entry.Lineage,
				Role:         entry.Role,
				RecordKey:    recKey,
				LogicalID:    recKey,
				Version:      1,
				Seq:          seq,
				Status:       memory.RecordClosed,
				UpdatedAt:    obs.RecordedAt,
				EventTime:    obs.ObservedAt,
				RecordedTime: obs.RecordedAt,
				Tenant:       s.audience.Tenant,
				Subject:      s.audience.Subject,
				Principal:    s.audience.Principal,
				Conversation: s.audience.Conversation,
				Purpose:      s.audience.Purpose,
				Task:         s.audience.Task,
				Author:       s.author,
				Attribution:  s.attribution,
				Title:        "nectere turn observation " + obs.EventID,
				Body:         fmt.Sprintf("swarm=%s runtime=%s phase=%s member=%s", obs.SwarmID, obs.Runtime, obs.Phase, obs.MemberName),
				Metadata: map[string]string{
					"kind":     "turn_observation",
					"swarm_id": obs.SwarmID,
					"event_id": obs.EventID,
					"phase":    obs.Phase,
				},
			})
		}
	}

	if s.port != nil && s.swarmID != "" {
		snap, err := s.port.SnapshotReviews(ctx, evnectere.ReviewScope{
			SwarmID:         s.swarmID,
			CallerPrincipal: s.principal,
		})
		if err != nil {
			return nil, err
		}
		slots := append([]evnectere.ReviewSlotProjection(nil), snap.Slots...)
		sort.Slice(slots, func(i, j int) bool {
			return portSlotKey(slots[i].Subject, slots[i].Slot.SlotID) < portSlotKey(slots[j].Subject, slots[j].Slot.SlotID)
		})
		for _, sl := range slots {
			seq++
			sk := portSlotKey(sl.Subject, sl.Slot.SlotID)
			status := memory.RecordOpen
			if sl.Status == evnectere.SlotSettled || sl.Status == evnectere.SlotFilled || sl.Status == evnectere.SlotSuperseded {
				status = memory.RecordClosed
			}
			out = append(out, memory.SourceRecord{
				SourceID:     entry.SourceID,
				Placement:    entry.Placement,
				Lineage:      entry.Lineage,
				Role:         entry.Role,
				RecordKey:    "nectere:reviewslot:" + sk,
				LogicalID:    "nectere:reviewslot:" + sk,
				Version:      max(1, sl.Epoch),
				Seq:          seq,
				Status:       status,
				UpdatedAt:    sl.UpdatedAt,
				EventTime:    sl.UpdatedAt,
				RecordedTime: sl.UpdatedAt,
				Tenant:       s.audience.Tenant,
				Subject:      s.audience.Subject,
				Principal:    s.audience.Principal,
				Conversation: s.audience.Conversation,
				Purpose:      s.audience.Purpose,
				Task:         s.audience.Task,
				Author:       s.author,
				Attribution:  s.attribution,
				Title:        "nectere review slot " + sl.Slot.SlotID,
				Body:         fmt.Sprintf("swarm=%s task=%s slot=%s status=%s epoch=%d", sl.Subject.SwarmID, sl.Subject.TaskName, sl.Slot.SlotID, sl.Status, sl.Epoch),
				Metadata: map[string]string{
					"kind":     "review_port_slot",
					"swarm_id": sl.Subject.SwarmID,
					"slot_id":  sl.Slot.SlotID,
					"status":   string(sl.Status),
				},
			})
		}
	}

	return out, nil
}

func filterIncremental(records []memory.SourceRecord, cursor memory.PageCursor) []memory.SourceRecord {
	if cursor.HighWaterSeq == 0 && len(cursor.OpenKeys) == 0 {
		return records
	}
	openSet := make(map[string]struct{}, len(cursor.OpenKeys))
	for _, k := range cursor.OpenKeys {
		openSet[k] = struct{}{}
	}
	var out []memory.SourceRecord
	for _, rec := range records {
		if rec.Seq > cursor.HighWaterSeq {
			out = append(out, rec)
			continue
		}
		if _, ok := openSet[rec.RecordKey]; ok {
			out = append(out, rec)
		}
	}
	return out
}

func portSlotKey(subj evnectere.ReviewSubject, slotID string) string {
	return fmt.Sprintf("%s|%s|%s|%s|%d|%d|%s",
		subj.SwarmID, subj.TaskName, subj.ProtocolID, subj.StageID,
		subj.Generation, subj.Revision, slotID)
}

func shortHex(s string) string {
	if len(s) >= 12 {
		return s[:12]
	}
	if s == "" {
		return "none"
	}
	return s
}

func clampCost(defaultCost, maxCost int64) int64 {
	if maxCost <= 0 {
		if defaultCost > 0 {
			return defaultCost
		}
		return 0
	}
	if defaultCost <= 0 || defaultCost > maxCost {
		return maxCost
	}
	return defaultCost
}

func sanitizeToken(raw, fallback string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(raw) {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			b.WriteRune(r)
		case r == '-' || r == '_' || r == ':' || r == '.' || r == '#':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
		if b.Len() >= 120 {
			break
		}
	}
	out := strings.Trim(b.String(), "._")
	if out == "" {
		return fallback
	}
	return out
}
