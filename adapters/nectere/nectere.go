// Package nectere implements Catena Ada's live Nectere adapter: an ada.Receiver
// and a read-only mater/memory.SnapshotSource + PagedSource backed directly by
// Nectere's real TurnLoop SQLite WAL outbox store (turnloopapi) and Nectere's
// real authenticated Watch & Repair Port (evnectere.ReviewPort).
package nectere

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/adapters/internal/delivery"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/memory"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
	_ "modernc.org/sqlite"
)

const (
	defaultIssuer    = "ada-nectere"
	defaultSwarmID   = "ada-nectere"
	defaultPrincipal = "ada-nectere-adapter"
	defaultPageSize  = 64
	memorySchema     = "nectere.turnloop.memory/v1"
	receiptTokenLen  = 12
)

// DecisionIDForOperation returns the deterministic TurnLoop decision_id paired
// with opID so Receiver.Send and Receiver.Lookup address Nectere's exact
// composite primary key (decision_id, action_id) without cross-decision collision.
func DecisionIDForOperation(opID string) string {
	return "ada-dec-" + strings.TrimSpace(opID)
}

// ActionPayload optionally encodes explicit Nectere TurnLoop/ReviewPort fields
// inside ada.OutboxSlot.Payload as JSON (bounded to delivery.DefaultMaxPayloadBytes, 1 MiB).
type ActionPayload struct {
	Namespace          string                   `json:"namespace,omitempty"`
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
	Issuer              string
	Namespace           string
	DefaultSwarmID      string
	CallerPrincipal     string
	DefaultCost         int64
	DisableDurableDedup bool
	ResolveTarget       func(ctx context.Context, slot ada.OutboxSlot) (ActionPayload, bool, error)
	Authority           RuntimeAuthority
	Faults              *Faults
}

// Receiver implements ada.Receiver over Nectere's real TurnLoop SQLite outbox
// (turnloopapi.OutboxStore) and optional authenticated evnectere.ReviewPort.
type Receiver struct {
	outbox              *turnloopapi.OutboxStore
	port                evnectere.ReviewPort
	clock               contract.Clock
	issuer              string
	namespace           string
	defaultSwarmID      string
	principal           string
	defaultCost         int64
	disableDurableDedup bool
	resolveTarget       func(ctx context.Context, slot ada.OutboxSlot) (ActionPayload, bool, error)
	authority           RuntimeAuthority
	faults              *Faults

	mu                 sync.Mutex
	execs              map[string]int
	blockedReasons     map[string]string
	authorityDecisions map[string]SideAssessment
}

var (
	_ ada.Receiver = (*Receiver)(nil)
	_ interface {
		Issuer() string
	} = (*Receiver)(nil)
)

// NewReceiver constructs a live Nectere Receiver backed by cfg.Outbox.
func NewReceiver(cfg ReceiverConfig) (*Receiver, error) {
	if cfg.Outbox == nil {
		return nil, errors.New("adapters/nectere: turnloopapi OutboxStore is required")
	}
	issuer, err := delivery.ValidateIssuer(cfg.Issuer, defaultIssuer)
	if err != nil {
		return nil, fmt.Errorf("adapters/nectere: %w", err)
	}
	if err := delivery.ValidateNamespace(cfg.Namespace); err != nil {
		return nil, fmt.Errorf("adapters/nectere: %w", err)
	}
	clk := cfg.Clock
	if clk == nil {
		clk = contract.SystemClock{}
	}
	swarmID := firstNonEmpty(cfg.DefaultSwarmID, defaultSwarmID)
	principal := firstNonEmpty(cfg.CallerPrincipal, defaultPrincipal)
	return &Receiver{
		outbox:              cfg.Outbox,
		port:                cfg.ReviewPort,
		clock:               clk,
		issuer:              issuer,
		namespace:           cfg.Namespace,
		defaultSwarmID:      swarmID,
		principal:           principal,
		defaultCost:         cfg.DefaultCost,
		disableDurableDedup: cfg.DisableDurableDedup,
		resolveTarget:       cfg.ResolveTarget,
		authority:           cfg.Authority,
		faults:              cfg.Faults,
		execs:               make(map[string]int),
		blockedReasons:      make(map[string]string),
		authorityDecisions:  make(map[string]SideAssessment),
	}, nil
}

// Issuer returns the receiver's pinned issuer identity (default "ada-nectere")
// so CommitmentHost pins a real adapter issuer rather than "local-receiver".
func (r *Receiver) Issuer() string {
	return r.issuer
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
	opID, err := delivery.CheckOperation(ctx, slot.OperationID)
	if err != nil {
		return ada.DeliveryReceipt{}, fmt.Errorf("adapters/nectere: %w", err)
	}

	guard := sendDispatchGuardFromContext(ctx)
	if guard != nil && (guard.receiver != r || opID != guard.opID) {
		return ada.DeliveryReceipt{}, fmt.Errorf("adapters/nectere: %w: send context bound to another receiver or operation", ErrAuthorityOwnershipFenced)
	}

	var (
		req      evnectere.RepairPendingSlotRequest
		swarmID  string
		digest   string
		builtReq bool
	)
	if guard != nil {
		req, swarmID, err = r.buildRepairRequest(ctx, opID, slot)
		if err != nil {
			return ada.DeliveryReceipt{}, err
		}
		digest, err = req.CanonicalDigest()
		if err != nil {
			return ada.DeliveryReceipt{}, fmt.Errorf("adapters/nectere: canonical digest: %w", err)
		}
		if !delivery.SameRepairTarget(req, digest, guard.expectedReq, guard.expectedDig) {
			r.recordBlockedReason(opID, "runtime_target_mismatch")
			return ada.DeliveryReceipt{}, fmt.Errorf("adapters/nectere: %w: %w: send-time target diverged from authorized target", ErrInvalidAuthorityEnvelope, ErrTargetMismatch)
		}
		builtReq = true
	}

	decisionID := DecisionIDForOperation(opID)
	existing, found, err := r.outbox.LookupAction(ctx, decisionID, opID)
	if err != nil {
		return ada.DeliveryReceipt{}, fmt.Errorf("adapters/nectere: lookup outbox action: %w", err)
	}
	if found && !r.disableDurableDedup {
		switch existing.Status {
		case turnloopapi.OutboxApplied:
			if guard != nil {
				guard.invoked.Store(true)
			}
			return r.receiptFromAction(existing, slot.MaxCost), nil
		case turnloopapi.OutboxRejected, turnloopapi.OutboxStale:
			if guard != nil {
				guard.invoked.Store(true)
			}
			return r.receiptFromAction(existing, 0), nil
		}
	}

	if !builtReq {
		req, swarmID, err = r.buildRepairRequest(ctx, opID, slot)
		if err != nil {
			return ada.DeliveryReceipt{}, err
		}
	}
	if r.authority != nil || guard != nil {
		if !builtReq {
			digest, err = req.CanonicalDigest()
			if err != nil {
				return ada.DeliveryReceipt{}, fmt.Errorf("adapters/nectere: canonical digest: %w", err)
			}
		}
		if err := r.enforceSendAuthority(ctx, guard, opID, slot, req, digest); err != nil {
			return ada.DeliveryReceipt{}, err
		}
	}
	now := r.clock.Now().UTC()

	if !found {
		if _, _, err := r.outbox.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
			DecisionID: decisionID, ActionID: opID, SwarmID: swarmID, TaskName: req.Subject.TaskName,
			ReviewID: req.Slot.SlotID, PlanHead: "head-" + delivery.ShortToken(opID, receiptTokenLen),
			TriggerEventID: "ada-op-" + opID, SubjectDigest: req.Subject.SubjectDigest,
			TaskGeneration: req.Subject.Generation, Now: now,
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
		receiptRef  = delivery.FormatReceiptRef("nectere-ob:", opID, receiptTokenLen)
	)
	if r.port != nil {
		res, pErr := r.port.RepairPendingSlot(ctx, req)
		if pErr != nil {
			if delivery.IsAuthError(pErr) {
				r.recordBlockedReason(opID, "runtime_auth_denied:"+pErr.Error())
			}
			return ada.DeliveryReceipt{}, fmt.Errorf("adapters/nectere: review port repair: %w", pErr)
		}
		if dig := strings.TrimSpace(res.ReceiptDigest); dig != "" {
			receiptRef = dig
		}
		cls, clsErr := delivery.ClassifyRepairOutcome(res, "")
		if clsErr != nil {
			return ada.DeliveryReceipt{}, fmt.Errorf("adapters/nectere: ambiguous review port repair outcome: %w", clsErr)
		}
		switch cls.Kind {
		case delivery.OutcomeApplied, delivery.OutcomeAlreadyFilled:
			applyStatus = turnloopapi.ApplyApplied
			outStatus = turnloopapi.OutboxApplied
		case delivery.OutcomeBlocked, delivery.OutcomeSuperseded:
			applyStatus = turnloopapi.ApplyRejected
			outStatus = turnloopapi.OutboxRejected
			if cls.Kind == delivery.OutcomeBlocked {
				r.recordBlockedReason(opID, res.BlockedReason)
			}
		}
	}

	if r.faults != nil && r.faults.AfterPortBeforePersist != nil {
		if fErr := r.faults.AfterPortBeforePersist(ctx, opID); fErr != nil {
			return ada.DeliveryReceipt{}, fErr
		}
	}

	if err := r.outbox.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
		DecisionID: decisionID, ActionID: opID, Status: applyStatus, ReceiptRef: receiptRef, RecordedAt: r.clock.Now().UTC(),
	}); err != nil {
		return ada.DeliveryReceipt{}, fmt.Errorf("adapters/nectere: record outbox outcome: %w", err)
	}
	return r.receiptFromAction(turnloopapi.OutboxAction{
		DecisionID: decisionID, ActionID: opID, SwarmID: swarmID, Status: outStatus, ReceiptRef: receiptRef,
	}, slot.MaxCost), nil
}

func (r *Receiver) lookupPortAndHeal(ctx context.Context, swarmID, normID string, rec *turnloopapi.OutboxAction) (effect.Lookup, ada.DeliveryReceipt, error) {
	if r.port == nil {
		return effect.Uncertain, ada.DeliveryReceipt{}, nil
	}
	res, lerr := r.port.LookupRepair(ctx, evnectere.ReviewScope{Namespace: r.namespace, SwarmID: swarmID, CallerPrincipal: r.principal}, normID, "")
	lookup := reviewwatch.MapRepairLookupToMaterEffect(res, lerr)
	if lerr != nil {
		return effect.Uncertain, ada.DeliveryReceipt{}, lerr
	}
	if !res.Found || res.Result == nil {
		return lookup, ada.DeliveryReceipt{}, nil
	}
	rcpt := r.receiptFromPortResult(normID, *res.Result, r.defaultCost)
	if rec != nil && (lookup == effect.Applied || lookup == effect.Rejected) {
		nextStatus := turnloopapi.ApplyApplied
		if lookup == effect.Rejected {
			nextStatus = turnloopapi.ApplyRejected
		}
		ref := firstNonEmpty(res.Result.ReceiptDigest, delivery.FormatReceiptRef("nectere-rp:", res.Result.CanonicalDigest, receiptTokenLen))
		if herr := r.outbox.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
			DecisionID: rec.DecisionID, ActionID: normID, Status: nextStatus, ReceiptRef: ref, RecordedAt: r.clock.Now().UTC(),
		}); herr != nil {
			return lookup, rcpt, fmt.Errorf("adapters/nectere: heal outbox outcome: %w: %w", ada.ErrLocalHeal, herr)
		}
	}
	return lookup, rcpt, nil
}

// Lookup inspects Nectere's real TurnLoop SQLite outbox by exact composite key
// (decision_id, action_id) and reconciles in-flight rows against the live
// ReviewPort into Mater's effect.Lookup taxonomy.
func (r *Receiver) Lookup(ctx context.Context, opID string) (effect.Lookup, ada.DeliveryReceipt, error) {
	normID, err := delivery.CheckOperation(ctx, opID)
	if err != nil {
		return effect.Uncertain, ada.DeliveryReceipt{}, fmt.Errorf("adapters/nectere: %w", err)
	}
	rec, found, err := r.outbox.LookupAction(ctx, DecisionIDForOperation(normID), normID)
	if err != nil {
		return effect.Uncertain, ada.DeliveryReceipt{}, fmt.Errorf("adapters/nectere: lookup outbox: %w", err)
	}
	if !found {
		if r.port == nil {
			return effect.ProvenAbsent, ada.DeliveryReceipt{}, nil
		}
		return r.lookupPortAndHeal(ctx, r.defaultSwarmID, normID, nil)
	}
	switch rec.Status {
	case turnloopapi.OutboxApplied:
		return effect.Applied, r.receiptFromAction(rec, r.defaultCost), nil
	case turnloopapi.OutboxRejected, turnloopapi.OutboxStale:
		return effect.Rejected, r.receiptFromAction(rec, 0), nil
	case turnloopapi.OutboxPending:
		return effect.ProvenAbsent, ada.DeliveryReceipt{}, nil
	case turnloopapi.OutboxDispatched, turnloopapi.OutboxUnknown:
		return r.lookupPortAndHeal(ctx, rec.SwarmID, normID, &rec)
	default:
		return effect.Uncertain, ada.DeliveryReceipt{}, nil
	}
}

func (r *Receiver) buildRepairRequest(ctx context.Context, opID string, slot ada.OutboxSlot) (evnectere.RepairPendingSlotRequest, string, error) {
	if int64(len(slot.Payload)) > delivery.DefaultMaxPayloadBytes {
		return evnectere.RepairPendingSlotRequest{}, "", fmt.Errorf("adapters/nectere: %w", delivery.ErrPayloadTooLarge)
	}
	var parsed ActionPayload
	resolved := false
	if r.resolveTarget != nil {
		ap, ok, err := r.resolveTarget(ctx, slot)
		if err != nil {
			return evnectere.RepairPendingSlotRequest{}, "", fmt.Errorf("adapters/nectere: resolve action target: %w", err)
		}
		if ok {
			parsed = ap
			resolved = true
		}
	}
	if !resolved {
		if _, err := delivery.DecodeJSONObjectPrefix(slot.Payload, &parsed, delivery.DecodeOptions{MaxBytes: delivery.DefaultMaxPayloadBytes}); err != nil {
			return evnectere.RepairPendingSlotRequest{}, "", fmt.Errorf("adapters/nectere: decode action payload: %w", err)
		}
	}
	if err := delivery.ValidateNamespace(parsed.Namespace); err != nil {
		return evnectere.RepairPendingSlotRequest{}, "", fmt.Errorf("adapters/nectere: %w", err)
	}
	if r.namespace != "" && parsed.Namespace != "" && r.namespace != parsed.Namespace {
		return evnectere.RepairPendingSlotRequest{}, "", fmt.Errorf("adapters/nectere: %w: payload namespace %q does not match receiver namespace %q", delivery.ErrInvalidAuthorityEnvelope, parsed.Namespace, r.namespace)
	}
	var subjSwarm, subjTask, slotRefID string
	if parsed.Subject != nil {
		subjSwarm, subjTask = parsed.Subject.SwarmID, parsed.Subject.TaskName
	}
	if parsed.Slot != nil {
		slotRefID = parsed.Slot.SlotID
	}
	// Preserve explicit IDs/assignments verbatim (TrimSpace only); sanitize only derived fallbacks.
	swarmID := firstNonEmpty(parsed.SwarmID, subjSwarm, r.defaultSwarmID)
	taskName := firstNonEmpty(parsed.TaskName, subjTask, delivery.SanitizeToken(slot.ActionKind, "turnloop-action"))
	slotID := firstNonEmpty(parsed.SlotID, slotRefID, delivery.SanitizeToken(slot.SlotName, "slot-1"))
	epoch := max(1, parsed.ExpectedEpoch)
	assignment := firstNonEmpty(parsed.ExpectedAssignment, "asg-"+delivery.SanitizeToken(slot.DecisionID, "initial"))
	reasonCode := firstNonEmpty(parsed.ReasonCode, evnectere.RepairReasonConfirmedTerminalLoss)
	reasonRef := firstNonEmpty(parsed.ReasonRef, delivery.SanitizeToken("ada:"+slot.Purpose+":"+slot.Destination, "ada:nectere"))

	var subj evnectere.ReviewSubject
	if parsed.Subject != nil {
		subj = *parsed.Subject
		if strings.TrimSpace(subj.SwarmID) == "" {
			subj.SwarmID = swarmID
		}
	} else {
		subj = evnectere.ReviewSubject{
			SwarmID: swarmID, TaskName: taskName, Generation: 1, RequiresWitness: true,
			SubjectDigest: delivery.SanitizeToken(parsed.SubjectDigest, delivery.SanitizeToken(slot.InputDigest, "sha256:ada")),
		}
	}
	slotRef := evnectere.ReviewSlotRef{
		SlotID: slotID, Role: "witness",
		RequiredFamily: strings.TrimSpace(parsed.RequiredFamily),
		PinnedReviewer: strings.TrimSpace(parsed.PinnedReviewer),
	}
	if parsed.Slot != nil {
		slotRef = *parsed.Slot
	}
	req, err := evnectere.NewRepairPendingSlotRequest(opID, subj, slotRef, epoch, assignment, reasonRef)
	if err != nil {
		return evnectere.RepairPendingSlotRequest{}, "", err
	}
	req.ReasonCode = reasonCode
	if ns := strings.TrimSpace(parsed.Namespace); ns != "" {
		req.Scope.Namespace = ns
	} else if r.namespace != "" {
		req.Scope.Namespace = r.namespace
	}
	req.RequestedBy = r.principal
	req.RequestedAt = r.clock.Now().UTC()
	if err := req.Validate(); err != nil {
		return evnectere.RepairPendingSlotRequest{}, "", err
	}
	return req, swarmID, nil
}

func (r *Receiver) receiptFromAction(rec turnloopapi.OutboxAction, maxCost int64) ada.DeliveryReceipt {
	ref := rec.ReceiptRef
	if ref == "" {
		ref = delivery.FormatReceiptRef("nectere-ob:", rec.ActionID, receiptTokenLen)
	}
	spec := delivery.ReceiptSpec{OperationID: rec.ActionID, Token: ref}
	switch rec.Status {
	case turnloopapi.OutboxApplied:
		spec.Applied = true
		spec.ActualCost = delivery.ClampCost(r.defaultCost, maxCost)
	case turnloopapi.OutboxRejected, turnloopapi.OutboxStale:
		spec.Rejected = true
	case turnloopapi.OutboxPending:
		spec.Pending = true
	}
	return ada.DeliveryReceipt(delivery.BuildReceipt(spec))
}

func (r *Receiver) receiptFromPortResult(opID string, res evnectere.RepairPendingSlotResult, maxCost int64) ada.DeliveryReceipt {
	spec := delivery.ReceiptSpec{OperationID: opID, Token: strings.TrimSpace(res.ReceiptDigest)}
	if spec.Token == "" {
		spec.Prefix = "nectere-rp:"
		spec.Token = res.CanonicalDigest
		spec.TokenWidth = receiptTokenLen
	}
	if cls, err := delivery.ClassifyRepairOutcome(res, ""); err == nil {
		switch cls.Kind {
		case delivery.OutcomeApplied, delivery.OutcomeAlreadyFilled:
			spec.Applied = true
			spec.ActualCost = delivery.ClampCost(r.defaultCost, maxCost)
		case delivery.OutcomeBlocked, delivery.OutcomeSuperseded:
			spec.Rejected = true
		}
	}
	return ada.DeliveryReceipt(delivery.BuildReceipt(spec))
}

// PagedSourceConfig configures a read-only mater/memory.SnapshotSource +
// PagedSource backed by Nectere's real TurnLoop SQLite outbox and optional
// authenticated ReviewPort.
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

// PagedSource implements memory.SnapshotSource and memory.PagedSource over
// Nectere's public turnloopapi OutboxStore and optional ReviewPort without
// mutating upstream state.
//
// Consistency boundary (turnloopapi v2.4.0 producer gap): public turnloopapi
// exposes separate LoadOutboxActions, LoadDecisions, and LoadTurnObservations
// methods without a shared SQLite read transaction. OpenSnapshot performs one
// build-scoped materialization in SourceModeReplacement using
// StabilizeOutboxSnapshot (bounded double-read equality + torn-state validation)
// to detect and retry or reject intra-materialization contention across those
// three queries. Residual undetectable races: (1) RecordActionOutcome's own
// non-atomic two-step SQLite write (action_outbox before UpdateDecisionStatus,
// turnloopapi/outbox.go:524-543) if stable between reads, and (2) symmetric ABA
// mutations completing outside the read window or across SQLite vs ReviewPort.
type PagedSource struct {
	outbox           *turnloopapi.OutboxStore
	outboxPath       string
	port             evnectere.ReviewPort
	swarmID          string
	principal        string
	audience         ada.Audience
	author           string
	attribution      memory.AttributionKind
	materializations atomic.Int64
}

var (
	_ memory.PagedSource     = (*PagedSource)(nil)
	_ memory.SnapshotSource  = (*PagedSource)(nil)
	_ memory.SnapshotSession = (*outboxSnapshotSession)(nil)
)

// NewPagedSource validates cfg and builds a read-only Nectere SnapshotSource/PagedSource.
func NewPagedSource(cfg PagedSourceConfig) (*PagedSource, error) {
	if cfg.Outbox == nil && strings.TrimSpace(cfg.OutboxPath) == "" && cfg.ReviewPort == nil {
		return nil, errors.New("adapters/nectere: Outbox, OutboxPath, or ReviewPort is required")
	}
	if cfg.ReviewPort != nil && strings.TrimSpace(cfg.SwarmID) == "" {
		return nil, errors.New("adapters/nectere: SwarmID is required when ReviewPort is set")
	}
	if err := cfg.Audience.ToMemoryAudience().Validate(); err != nil {
		return nil, fmt.Errorf("adapters/nectere: invalid audience: %w", err)
	}
	attr := cfg.Attribution
	if attr == "" {
		attr = memory.AttributionSystem
	}
	return &PagedSource{
		outbox:      cfg.Outbox,
		outboxPath:  strings.TrimSpace(cfg.OutboxPath),
		port:        cfg.ReviewPort,
		swarmID:     strings.TrimSpace(cfg.SwarmID),
		principal:   firstNonEmpty(cfg.Principal, defaultPrincipal),
		audience:    cfg.Audience,
		author:      firstNonEmpty(cfg.Author, "nectere-turnloop"),
		attribution: attr,
	}, nil
}

// Materializations returns the total count of single-pass snapshot materializations
// executed across OpenSnapshot and direct ReadPage calls.
func (s *PagedSource) Materializations() int64 {
	return s.materializations.Load()
}

// OpenSnapshot materializes one immutable SourceModeReplacement snapshot of the
// TurnLoop outbox and optional ReviewPort state for the duration of a single build.
func (s *PagedSource) OpenSnapshot(ctx context.Context, entry memory.SourceEntry, _ memory.PageCursor) (memory.SnapshotSession, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	records, meta, err := s.materializeSnapshot(ctx, entry)
	if err != nil {
		return nil, err
	}
	return &outboxSnapshotSession{
		meta:    meta,
		records: records,
	}, nil
}

// ReadPage reads a bounded page for legacy PagedSource callers; direct ReadPage
// calls with a non-zero PageCursor cannot avoid positional Seq shifts (prefer OpenSnapshot).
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
	records, meta, err := s.materializeSnapshot(ctx, entry)
	if err != nil {
		return memory.SourcePage{Inaccessible: true}, err
	}
	if meta.SourceMissing {
		return memory.SourcePage{SourceMissing: true}, nil
	}
	filtered := delivery.FilterIncremental(records, cursor)
	return delivery.SlicePage(filtered, offset, pageSize, memorySchema, meta.Boundary), nil
}

type outboxSnapshotSession struct {
	meta    memory.SnapshotMeta
	records []memory.SourceRecord
	closed  atomic.Bool
}

func (s *outboxSnapshotSession) Meta() memory.SnapshotMeta {
	return s.meta
}

func (s *outboxSnapshotSession) ReadPage(ctx context.Context, offset int, pageSize int) (memory.SourcePage, error) {
	if err := ctx.Err(); err != nil {
		return memory.SourcePage{}, err
	}
	if s.closed.Load() {
		return memory.SourcePage{Inaccessible: true}, fmt.Errorf("%w: adapters/nectere: snapshot session closed", memory.ErrSourceInaccessible)
	}
	if offset < 0 {
		return memory.SourcePage{}, errors.New("adapters/nectere: negative page offset")
	}
	if s.meta.SourceMissing {
		return memory.SourcePage{
			SourceMissing: true,
			ReadBoundary:  s.meta.Boundary,
			Schema:        s.meta.Schema,
		}, nil
	}
	if pageSize <= 0 {
		pageSize = defaultPageSize
	}
	return delivery.SlicePage(s.records, offset, pageSize, s.meta.Schema, s.meta.Boundary), nil
}

func (s *outboxSnapshotSession) Close() error {
	s.closed.Store(true)
	return nil
}

func (s *PagedSource) materializeSnapshot(ctx context.Context, entry memory.SourceEntry) ([]memory.SourceRecord, memory.SnapshotMeta, error) {
	s.materializations.Add(1)
	outbox := s.outbox
	if outbox == nil && s.outboxPath != "" {
		if _, err := os.Stat(s.outboxPath); err != nil {
			if os.IsNotExist(err) {
				return nil, memory.SnapshotMeta{SourceID: entry.SourceID, Placement: entry.Placement, Mode: memory.SourceModeReplacement, SourceMissing: true, Schema: memorySchema}, nil
			}
			return nil, memory.SnapshotMeta{Inaccessible: true}, err
		}
		opened, err := turnloopapi.OpenOutboxStore(ctx, s.outboxPath)
		if err != nil {
			return nil, memory.SnapshotMeta{Inaccessible: true}, err
		}
		outbox = opened
		defer func() { _ = opened.Close() }()
	}

	records, err := s.snapshotRecords(ctx, outbox, entry)
	if err != nil {
		return nil, memory.SnapshotMeta{Inaccessible: true}, err
	}
	digest, err := hashSourceRecords(records)
	if err != nil {
		return nil, memory.SnapshotMeta{Inaccessible: true}, fmt.Errorf("adapters/nectere: hash snapshot: %w", err)
	}
	return records, memory.SnapshotMeta{SourceID: entry.SourceID, Placement: entry.Placement, Mode: memory.SourceModeReplacement, Boundary: "nectere:turnloop:sha256=" + digest, Epoch: digest, Schema: memorySchema}, nil
}

func hashSourceRecords(records []memory.SourceRecord) (string, error) {
	h := sha256.New()
	if records == nil {
		records = []memory.SourceRecord{}
	}
	if err := json.NewEncoder(h).Encode(records); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (s *PagedSource) newSourceRecord(entry memory.SourceEntry, recordKey, logicalID, title, body string, version, seq uint64, status memory.RecordStatus, updatedAt, eventTime, recordedTime time.Time, meta map[string]string) memory.SourceRecord {
	return memory.SourceRecord{
		SourceID: entry.SourceID, Placement: entry.Placement, Lineage: entry.Lineage, Role: entry.Role,
		RecordKey: recordKey, LogicalID: logicalID, Version: version, Seq: seq, Status: status,
		UpdatedAt: updatedAt, EventTime: eventTime, RecordedTime: recordedTime,
		Tenant: s.audience.Tenant, Subject: s.audience.Subject, Principal: s.audience.Principal,
		Conversation: s.audience.Conversation, Purpose: s.audience.Purpose, Task: s.audience.Task,
		Author: s.author, Attribution: s.attribution, Title: title, Body: body, Metadata: meta,
	}
}

func (s *PagedSource) snapshotRecords(ctx context.Context, outbox *turnloopapi.OutboxStore, entry memory.SourceEntry) ([]memory.SourceRecord, error) {
	var out []memory.SourceRecord
	var seq uint64
	var prevClaim string
	build := 0

	if outbox != nil {
		snap, err := StabilizeOutboxSnapshot(ctx, defaultStabilityAttempts, func(ctx context.Context) (OutboxSnapshot, error) {
			actions, err := outbox.LoadOutboxActions(ctx, s.swarmID)
			if err != nil {
				return OutboxSnapshot{}, err
			}
			decisions, err := outbox.LoadDecisions(ctx, s.swarmID)
			if err != nil {
				return OutboxSnapshot{}, err
			}
			observations, err := outbox.LoadTurnObservations(ctx, s.swarmID)
			if err != nil {
				return OutboxSnapshot{}, err
			}
			return OutboxSnapshot{Actions: actions, Decisions: decisions, Observations: observations}, nil
		})
		if err != nil {
			return nil, err
		}
		actions, decisions, observations := snap.Actions, snap.Decisions, snap.Observations

		for _, act := range actions {
			seq++
			build++
			status := memory.RecordOpen
			if act.Status.IsTerminal() {
				status = memory.RecordClosed
			}
			// Preserve full composite (decision_id, action_id) identity injectively
			// (escape "%" before ":" and "|") in RecordKey, LogicalID, and ClaimRef.
			compositeKey := ActionCompositeKey(act.DecisionID, act.ActionID)
			claimRef := "nectere-action-" + compositeKey
			rec := s.newSourceRecord(entry, "nectere:action:"+compositeKey, "nectere:action:"+compositeKey,
				"nectere outbox action "+act.ActionID,
				fmt.Sprintf("swarm=%s decision=%s kind=%s status=%s receipt=%s", act.SwarmID, act.DecisionID, act.Kind, act.Status, act.ReceiptRef),
				max(1, uint64(act.Attempts)), seq, status, act.UpdatedAt, act.CreatedAt, act.UpdatedAt,
				map[string]string{
					"kind": "turnloop_action", "swarm_id": act.SwarmID, "decision_id": act.DecisionID,
					"action_id": act.ActionID, "status": string(act.Status), "receipt_ref": act.ReceiptRef,
				},
			)
			rec.ClaimRef, rec.Supersedes, rec.Build = claimRef, prevClaim, build
			out = append(out, rec)
			prevClaim = claimRef
		}

		for _, dec := range decisions {
			seq++
			status := memory.RecordOpen
			if dec.Status == turnloopapi.DecisionSettled || dec.Status == turnloopapi.DecisionStaleRebased || dec.Status == turnloopapi.DecisionStaleExhausted {
				status = memory.RecordClosed
			}
			key := "nectere:decision:" + escapeKeyComponent(dec.DecisionID)
			out = append(out, s.newSourceRecord(entry, key, key, "nectere decision "+dec.DecisionID,
				fmt.Sprintf("swarm=%s trigger=%s status=%s policy=%s", dec.SwarmID, dec.TriggerEventID, dec.Status, dec.PolicyVersion),
				1, seq, status, dec.UpdatedAt, dec.CreatedAt, dec.UpdatedAt,
				map[string]string{
					"kind": "turnloop_decision", "swarm_id": dec.SwarmID,
					"decision_id": dec.DecisionID, "status": string(dec.Status),
				},
			))
		}

		for _, obs := range observations {
			seq++
			recKey := "nectere:observation:" + ActionCompositeKey(obs.Source, obs.EventID)
			out = append(out, s.newSourceRecord(entry, recKey, recKey, "nectere turn observation "+obs.EventID,
				fmt.Sprintf("swarm=%s runtime=%s phase=%s member=%s", obs.SwarmID, obs.Runtime, obs.Phase, obs.MemberName),
				1, seq, memory.RecordClosed, obs.RecordedAt, obs.ObservedAt, obs.RecordedAt,
				map[string]string{
					"kind": "turn_observation", "swarm_id": obs.SwarmID,
					"event_id": obs.EventID, "phase": obs.Phase,
				},
			))
		}
	}

	if s.port != nil {
		if s.swarmID == "" {
			return nil, errors.New("adapters/nectere: SwarmID is required when ReviewPort is set")
		}
		snap, err := s.port.SnapshotReviews(ctx, evnectere.ReviewScope{SwarmID: s.swarmID, CallerPrincipal: s.principal})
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
			key := "nectere:reviewslot:" + sk
			out = append(out, s.newSourceRecord(entry, key, key, "nectere review slot "+sl.Slot.SlotID,
				fmt.Sprintf("swarm=%s task=%s slot=%s status=%s epoch=%d", sl.Subject.SwarmID, sl.Subject.TaskName, sl.Slot.SlotID, sl.Status, sl.Epoch),
				max(1, sl.Epoch), seq, status, sl.UpdatedAt, sl.UpdatedAt, sl.UpdatedAt,
				map[string]string{
					"kind": "review_port_slot", "swarm_id": sl.Subject.SwarmID,
					"slot_id": sl.Slot.SlotID, "status": string(sl.Status),
				},
			))
		}
	}

	return out, nil
}

const defaultStabilityAttempts = 3

// OutboxSnapshot holds the three turnloopapi tables loaded during one materialization pass.
type OutboxSnapshot struct {
	Actions      []turnloopapi.OutboxAction
	Decisions    []turnloopapi.DecisionRecord
	Observations []turnloopapi.TurnObservation
}

// StabilizeOutboxSnapshot invokes fetch up to attempts+1 times until two consecutive reads
// are identical and pass ValidateOutboxSnapshotConsistency, failing closed with ErrSnapshotDrift.
func StabilizeOutboxSnapshot(ctx context.Context, attempts int, fetch func(context.Context) (OutboxSnapshot, error)) (OutboxSnapshot, error) {
	if attempts <= 0 {
		attempts = defaultStabilityAttempts
	}
	var (
		prev    OutboxSnapshot
		hasPrev bool
		lastErr error
	)
	for range attempts + 1 {
		if err := ctx.Err(); err != nil {
			return OutboxSnapshot{}, err
		}
		curr, err := fetch(ctx)
		if err != nil {
			return OutboxSnapshot{}, err
		}
		if verr := ValidateOutboxSnapshotConsistency(curr.Actions, curr.Decisions); verr != nil {
			lastErr, hasPrev = verr, false
			continue
		}
		if hasPrev && outboxSnapshotsEqual(prev, curr) {
			return curr, nil
		}
		prev, hasPrev, lastErr = curr, true, nil
	}
	if lastErr != nil {
		return OutboxSnapshot{}, lastErr
	}
	return OutboxSnapshot{}, fmt.Errorf("%w: %w: adapters/nectere: outbox changed across %d stability attempts", memory.ErrSourceInaccessible, memory.ErrSnapshotDrift, attempts)
}

func outboxSnapshotsEqual(a, b OutboxSnapshot) bool {
	return slices.EqualFunc(a.Actions, b.Actions, func(x, y turnloopapi.OutboxAction) bool {
		return x.DecisionID == y.DecisionID && x.ActionID == y.ActionID && x.SwarmID == y.SwarmID &&
			x.SeqOrder == y.SeqOrder && x.Kind == y.Kind && x.TaskName == y.TaskName &&
			x.ReviewID == y.ReviewID && x.Status == y.Status && x.Attempts == y.Attempts &&
			x.Reason == y.Reason && x.ReceiptRef == y.ReceiptRef && x.CreatedAt.Equal(y.CreatedAt) && x.UpdatedAt.Equal(y.UpdatedAt)
	}) && slices.EqualFunc(a.Decisions, b.Decisions, func(x, y turnloopapi.DecisionRecord) bool {
		return x.DecisionID == y.DecisionID && x.SwarmID == y.SwarmID && x.TriggerSource == y.TriggerSource &&
			x.TriggerEventID == y.TriggerEventID && x.SnapshotID == y.SnapshotID && x.SnapshotDigest == y.SnapshotDigest &&
			x.PolicyVersion == y.PolicyVersion && x.Status == y.Status && x.CreatedAt.Equal(y.CreatedAt) && x.UpdatedAt.Equal(y.UpdatedAt)
	}) && slices.EqualFunc(a.Observations, b.Observations, func(x, y turnloopapi.TurnObservation) bool {
		return x.Source == y.Source && x.EventID == y.EventID && x.SwarmID == y.SwarmID &&
			x.RootSwarmID == y.RootSwarmID && x.Runtime == y.Runtime && x.SessionIncarnation == y.SessionIncarnation &&
			x.MemberName == y.MemberName && x.MemberRole == y.MemberRole && x.LogicalTurnID == y.LogicalTurnID &&
			x.Phase == y.Phase && x.MonotonicSeq == y.MonotonicSeq && x.TaskName == y.TaskName &&
			x.TaskGeneration == y.TaskGeneration && x.ObservedAt.Equal(y.ObservedAt) && x.RecordedAt.Equal(y.RecordedAt)
	})
}

// ValidateOutboxSnapshotConsistency rejects observable torn state between
// LoadOutboxActions and LoadDecisions before snapshot record conversion or hashing.
// A DecisionSettled paired with any non-terminal OutboxAction (!Status.IsTerminal())
// is impossible except via torn read or store corruption and fails closed with ErrSnapshotDrift.
// Partial commits (terminal action + DecisionCommitted) remain valid.
func ValidateOutboxSnapshotConsistency(actions []turnloopapi.OutboxAction, decisions []turnloopapi.DecisionRecord) error {
	settled := make(map[string]turnloopapi.DecisionRecord, len(decisions))
	for _, dec := range decisions {
		if dec.Status == turnloopapi.DecisionSettled {
			settled[dec.DecisionID] = dec
		}
	}
	for _, act := range actions {
		if dec, ok := settled[act.DecisionID]; ok && !act.Status.IsTerminal() {
			return fmt.Errorf(
				"%w: %w: adapters/nectere: torn outbox snapshot: decision %q (%s) has non-terminal action %q (%s)",
				memory.ErrSourceInaccessible, memory.ErrSnapshotDrift, dec.DecisionID, dec.Status, act.ActionID, act.Status,
			)
		}
	}
	return nil
}

func escapeKeyComponent(s string) string {
	s = strings.ReplaceAll(s, "%", "%25")
	s = strings.ReplaceAll(s, ":", "%3A")
	return strings.ReplaceAll(s, "|", "%7C")
}

// ActionCompositeKey encodes a (decisionID, actionID) pair injectively by escaping
// "%" before ":" and "|", preventing delimiter collisions such as ("a:b","c") vs ("a","b:c").
func ActionCompositeKey(decisionID, actionID string) string {
	return escapeKeyComponent(decisionID) + ":" + escapeKeyComponent(actionID)
}

func portSlotKey(subj evnectere.ReviewSubject, slotID string) string {
	return fmt.Sprintf("%s|%s|%s|%s|%d|%d|%s",
		escapeKeyComponent(subj.SwarmID), escapeKeyComponent(subj.TaskName),
		escapeKeyComponent(subj.ProtocolID), escapeKeyComponent(subj.StageID),
		subj.Generation, subj.Revision, escapeKeyComponent(slotID))
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
