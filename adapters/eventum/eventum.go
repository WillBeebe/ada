// Package eventum implements Catena Ada's live Eventum adapter: an ada.Receiver
// and a read-only mater/memory.SnapshotSource + PagedSource backed by Eventum's
// real WAL SQLite reviewwatch store and optional ReviewPort boundary.
package eventum

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/adapters/internal/delivery"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/memory"
	_ "modernc.org/sqlite"
)

const (
	defaultIssuer    = "ada-eventum"
	defaultSwarmID   = "ada-eventum"
	defaultPrincipal = "ada-eventum-adapter"
	defaultPageSize  = 64
	memorySchema     = "eventum.reviewwatch.memory/v1"
	snapshotEpoch    = "eventum:reviewwatch:v1"
)

// RepairPayload optionally encodes explicit Eventum/Nectere review repair
// metadata inside ada.OutboxSlot.Payload as a JSON object.
type RepairPayload struct {
	Namespace                string                   `json:"namespace,omitempty"`
	SwarmID                  string                   `json:"swarmId,omitempty"`
	TaskName                 string                   `json:"taskName,omitempty"`
	SlotID                   string                   `json:"slotId,omitempty"`
	Subject                  *evnectere.ReviewSubject `json:"subject,omitempty"`
	Slot                     *evnectere.ReviewSlotRef `json:"slot,omitempty"`
	SubjectDigest            string                   `json:"subjectDigest,omitempty"`
	ArtifactDigest           string                   `json:"artifactDigest,omitempty"`
	ExpectedEpoch            uint64                   `json:"expectedEpoch,omitempty"`
	ExpectedAssignment       string                   `json:"expectedAssignment,omitempty"`
	ReasonCode               string                   `json:"reasonCode,omitempty"`
	ReasonRef                string                   `json:"reasonRef,omitempty"`
	Generation               uint64                   `json:"generation,omitempty"`
	Revision                 uint64                   `json:"revision,omitempty"`
	PinnedReviewer           string                   `json:"pinnedReviewer,omitempty"`
	RequiredFamily           string                   `json:"requiredFamily,omitempty"`
	PolicyAllowsSubstitution bool                     `json:"policyAllowsSubstitution,omitempty"`
}

// Faults injects deterministic interruptions around Eventum's persistence and
// downstream dispatch boundaries for crash-recovery verification.
type Faults struct {
	AfterPrepareBeforeResolve func(ctx context.Context, effectKey string) error
	AfterSentBeforeResolve    func(ctx context.Context, effectKey string) error
}

// ReceiverConfig configures a live Eventum-backed ada.Receiver.
type ReceiverConfig struct {
	Store               *reviewwatch.SQLiteStore
	Port                evnectere.ReviewPort
	Clock               contract.Clock
	Issuer              string
	Namespace           string
	DefaultSwarmID      string
	CallerPrincipal     string
	DefaultCost         int64
	DisableDurableDedup bool
	ResolveTarget       func(ctx context.Context, slot ada.OutboxSlot) (RepairPayload, bool, error)
	Authority           RuntimeAuthority
	Faults              *Faults
}

// Receiver implements ada.Receiver over a real Eventum reviewwatch.SQLiteStore
// and optional authenticated evnectere.ReviewPort.
type Receiver struct {
	store               *reviewwatch.SQLiteStore
	port                evnectere.ReviewPort
	clock               contract.Clock
	issuer              string
	namespace           string
	defaultSwarmID      string
	principal           string
	defaultCost         int64
	disableDurableDedup bool
	resolveTarget       func(ctx context.Context, slot ada.OutboxSlot) (RepairPayload, bool, error)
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

// NewReceiver constructs a live Eventum Receiver backed by cfg.Store.
func NewReceiver(cfg ReceiverConfig) (*Receiver, error) {
	if cfg.Store == nil {
		return nil, errors.New("adapters/eventum: reviewwatch SQLiteStore is required")
	}
	issuer, err := delivery.ValidateIssuer(cfg.Issuer, defaultIssuer)
	if err != nil {
		return nil, fmt.Errorf("adapters/eventum: %w", err)
	}
	if err := delivery.ValidateNamespace(cfg.Namespace); err != nil {
		return nil, fmt.Errorf("adapters/eventum: %w", err)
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
		store:               cfg.Store,
		port:                cfg.Port,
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

// Issuer returns the receiver's pinned issuer identity (default "ada-eventum")
// so CommitmentHost pins a real adapter issuer rather than "local-receiver".
func (r *Receiver) Issuer() string {
	return r.issuer
}

// DurableDeduplication reports whether durable EffectKey + CanonicalDigest
// deduplication is active across interruptions.
func (r *Receiver) DurableDeduplication() bool {
	return !r.disableDurableDedup
}

// Executions returns how many times Send executed the downstream side effect
// for opID (excluding idempotent replays of resolved SQLite intents).
func (r *Receiver) Executions(opID string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.execs[opID]
}

// Send persists an Eventum repair intent in SQLite before executing the
// downstream side effect (or ReviewPort repair) and recording its outcome.
func (r *Receiver) Send(ctx context.Context, slot ada.OutboxSlot) (ada.DeliveryReceipt, error) {
	if err := delivery.CheckContext(ctx); err != nil {
		return ada.DeliveryReceipt{}, err
	}
	if _, err := delivery.NormalizeOperationID(slot.OperationID); err != nil {
		return ada.DeliveryReceipt{}, errors.New("adapters/eventum: slot operation ID is required")
	}

	guard := sendDispatchGuardFromContext(ctx)
	if guard != nil && (guard.receiver != r || slot.OperationID != guard.opID) {
		return ada.DeliveryReceipt{}, fmt.Errorf("adapters/eventum: %w: send context bound to another receiver or operation", ErrAuthorityOwnershipFenced)
	}

	req, err := r.buildRepairRequest(ctx, slot)
	if err != nil {
		return ada.DeliveryReceipt{}, err
	}
	digest, err := req.CanonicalDigest()
	if err != nil {
		return ada.DeliveryReceipt{}, fmt.Errorf("adapters/eventum: canonical digest: %w", err)
	}
	if guard != nil && !delivery.SameRepairTarget(req, digest, guard.expectedReq, guard.expectedDig) {
		r.recordBlockedReason(slot.OperationID, "runtime_target_mismatch")
		return ada.DeliveryReceipt{}, fmt.Errorf("adapters/eventum: %w: %w: send-time target diverged from authorized target", ErrInvalidAuthorityEnvelope, ErrTargetMismatch)
	}

	existing, found, err := r.store.GetRepairIntent(ctx, slot.OperationID)
	if err != nil {
		return ada.DeliveryReceipt{}, fmt.Errorf("adapters/eventum: lookup existing intent: %w", err)
	}
	if found {
		if existing.CanonicalDigest != digest {
			return ada.DeliveryReceipt{}, fmt.Errorf("adapters/eventum: conflicting digest for %q", slot.OperationID)
		}
		if existing.Status == reviewwatch.IntentResolved && !r.disableDurableDedup {
			if guard != nil {
				guard.invoked.Store(true)
			}
			return r.receiptFromIntent(existing, slot.MaxCost), nil
		}
	}

	if err := r.enforceSendAuthority(ctx, guard, slot, req, digest); err != nil {
		return ada.DeliveryReceipt{}, err
	}

	now := r.clock.Now().UTC()
	slotKey := reviewwatch.SlotKey(req.Subject, req.Slot)
	attempts := 1
	createdAt := now
	if found {
		attempts = existing.AttemptCount + 1
		if !existing.CreatedAt.IsZero() {
			createdAt = existing.CreatedAt
		}
	}

	ob, hasOb, err := r.store.GetObligation(ctx, slotKey)
	if err != nil {
		return ada.DeliveryReceipt{}, fmt.Errorf("adapters/eventum: load obligation: %w", err)
	}
	if !hasOb {
		ob = reviewwatch.ReviewObligation{
			SlotKey: slotKey,
			Scope:   req.Scope,
			Subject: req.Subject,
			Slot:    req.Slot,
			Epoch:   req.ExpectedEpoch,
			State:   reviewwatch.StateRepairPending,
		}
	}
	ob.State = reviewwatch.StateRepairPending
	ob.UpdatedAt = now

	intent := reviewwatch.RepairIntent{
		EffectKey:       slot.OperationID,
		CanonicalDigest: digest,
		SlotKey:         slotKey,
		SwarmID:         req.Scope.SwarmID,
		Request:         req,
		Status:          reviewwatch.IntentPrepared,
		AttemptCount:    attempts,
		CreatedAt:       createdAt,
		UpdatedAt:       now,
	}
	if err := r.store.SaveRepairIntentAndObligation(ctx, intent, ob); err != nil {
		return ada.DeliveryReceipt{}, fmt.Errorf("adapters/eventum: persist prepared intent: %w", err)
	}
	if r.faults != nil && r.faults.AfterPrepareBeforeResolve != nil {
		if fErr := r.faults.AfterPrepareBeforeResolve(ctx, slot.OperationID); fErr != nil {
			return ada.DeliveryReceipt{}, fErr
		}
	}

	intent.Status = reviewwatch.IntentSentUnknown
	intent.UpdatedAt = r.clock.Now().UTC()
	if err := r.store.SaveRepairIntent(ctx, intent); err != nil {
		return ada.DeliveryReceipt{}, fmt.Errorf("adapters/eventum: mark sent unknown: %w", err)
	}

	r.mu.Lock()
	r.execs[slot.OperationID]++
	r.mu.Unlock()

	var res evnectere.RepairPendingSlotResult
	if r.port != nil {
		res, err = r.port.RepairPendingSlot(ctx, req)
		if err != nil {
			if delivery.IsAuthError(err) {
				r.recordBlockedReason(slot.OperationID, "runtime_auth_denied:"+err.Error())
			}
			return ada.DeliveryReceipt{}, fmt.Errorf("adapters/eventum: review port repair: %w", err)
		}
		if _, cerr := delivery.ClassifyRepairOutcome(res, digest); cerr != nil {
			return ada.DeliveryReceipt{}, fmt.Errorf("adapters/eventum: repair outcome: %w", cerr)
		}
		if res.Outcome == evnectere.RepairBlocked {
			r.recordBlockedReason(slot.OperationID, res.BlockedReason)
		}
	} else {
		res = evnectere.RepairPendingSlotResult{
			EffectKey:       slot.OperationID,
			CanonicalDigest: digest,
			Outcome:         evnectere.RepairApplied,
			SlotStatus:      evnectere.SlotPending,
			Epoch:           req.ExpectedEpoch + 1,
			AssignmentID:    "asg-" + delivery.ShortToken(digest, 12),
			ReviewerID:      req.Slot.PinnedReviewer,
			ReceiptDigest:   delivery.FormatReceiptRef("evtm:", digest, 16),
			ReasonRef:       req.ReasonRef,
			RecordedAt:      r.clock.Now().UTC(),
		}
	}

	if r.faults != nil && r.faults.AfterSentBeforeResolve != nil {
		if fErr := r.faults.AfterSentBeforeResolve(ctx, slot.OperationID); fErr != nil {
			return ada.DeliveryReceipt{}, fErr
		}
	}

	if err := r.persistResolution(ctx, &intent, &ob, res); err != nil {
		return ada.DeliveryReceipt{}, err
	}
	return r.receiptFromIntent(intent, slot.MaxCost), nil
}

// Lookup inspects Eventum's durable SQLite store (and optional ReviewPort when
// an intent is in flight) to classify opID into Mater's effect.Lookup taxonomy.
func (r *Receiver) Lookup(ctx context.Context, opID string) (effect.Lookup, ada.DeliveryReceipt, error) {
	if err := delivery.CheckContext(ctx); err != nil {
		return effect.Uncertain, ada.DeliveryReceipt{}, err
	}
	if _, err := delivery.NormalizeOperationID(opID); err != nil {
		return effect.Uncertain, ada.DeliveryReceipt{}, errors.New("adapters/eventum: operation ID is required")
	}

	intent, found, err := r.store.GetRepairIntent(ctx, opID)
	if err != nil {
		return effect.Uncertain, ada.DeliveryReceipt{}, fmt.Errorf("adapters/eventum: lookup intent: %w", err)
	}
	if !found {
		if r.port != nil {
			scope := evnectere.ReviewScope{Namespace: r.namespace, SwarmID: r.defaultSwarmID, CallerPrincipal: r.principal}
			res, lerr := r.port.LookupRepair(ctx, scope, opID, "")
			if lerr != nil {
				return effect.Uncertain, ada.DeliveryReceipt{}, lerr
			}
			if !res.Found {
				return effect.ProvenAbsent, ada.DeliveryReceipt{}, nil
			}
			if res.Result == nil {
				return effect.Uncertain, ada.DeliveryReceipt{}, nil
			}
			cls, cerr := delivery.ClassifyRepairOutcome(*res.Result, "")
			if cerr != nil {
				return effect.Uncertain, ada.DeliveryReceipt{}, cerr
			}
			return delivery.OutcomeToLookup(cls, false), r.receiptFromResult(opID, *res.Result, r.defaultCost), nil
		}
		return effect.ProvenAbsent, ada.DeliveryReceipt{}, nil
	}

	switch intent.Status {
	case reviewwatch.IntentResolved:
		switch intent.Outcome {
		case evnectere.RepairApplied, evnectere.RepairAlreadyFilled:
			return effect.Applied, r.receiptFromIntent(intent, r.defaultCost), nil
		case evnectere.RepairBlocked, evnectere.RepairSuperseded:
			return effect.Rejected, r.receiptFromIntent(intent, 0), nil
		default:
			return effect.Uncertain, ada.DeliveryReceipt{}, nil
		}
	case reviewwatch.IntentSuperseded:
		return effect.Rejected, r.receiptFromIntent(intent, 0), nil
	case reviewwatch.IntentPrepared:
		return effect.ProvenAbsent, ada.DeliveryReceipt{}, nil
	case reviewwatch.IntentSentUnknown:
		if r.port != nil {
			res, lerr := r.port.LookupRepair(ctx, intent.Request.Scope, opID, intent.CanonicalDigest)
			if lerr != nil {
				return effect.Uncertain, ada.DeliveryReceipt{}, lerr
			}
			if !res.Found {
				return effect.ProvenAbsent, ada.DeliveryReceipt{}, nil
			}
			if res.Result == nil {
				return effect.Uncertain, ada.DeliveryReceipt{}, nil
			}
			cls, cerr := delivery.ClassifyRepairOutcome(*res.Result, intent.CanonicalDigest)
			if cerr != nil {
				return effect.Uncertain, ada.DeliveryReceipt{}, cerr
			}
			lookup := delivery.OutcomeToLookup(cls, false)
			if lookup == effect.Applied || lookup == effect.Rejected {
				rcpt := r.receiptFromResult(opID, *res.Result, r.defaultCost)
				ob, hasOb, obErr := r.store.GetObligation(ctx, intent.SlotKey)
				if obErr != nil {
					return lookup, rcpt, fmt.Errorf("adapters/eventum: load obligation for local heal: %w: %w", ada.ErrLocalHeal, obErr)
				}
				if hasOb {
					if herr := r.persistResolution(ctx, &intent, &ob, *res.Result); herr != nil {
						return lookup, rcpt, fmt.Errorf("adapters/eventum: heal local resolution: %w: %w", ada.ErrLocalHeal, herr)
					}
				}
				return lookup, rcpt, nil
			}
			return lookup, ada.DeliveryReceipt{}, nil
		}
		return effect.Uncertain, ada.DeliveryReceipt{}, nil
	default:
		return effect.Uncertain, ada.DeliveryReceipt{}, nil
	}
}

func (r *Receiver) persistResolution(ctx context.Context, intent *reviewwatch.RepairIntent, ob *reviewwatch.ReviewObligation, res evnectere.RepairPendingSlotResult) error {
	now := r.clock.Now().UTC()
	resCopy := res
	intent.Status = reviewwatch.IntentResolved
	intent.Outcome = res.Outcome
	intent.Result = &resCopy
	intent.UpdatedAt = now

	switch res.Outcome {
	case evnectere.RepairApplied, evnectere.RepairAlreadyFilled:
		ob.State = reviewwatch.StateNoOpTerminal
		if res.Epoch > ob.Epoch {
			ob.Epoch = res.Epoch
		}
	case evnectere.RepairSuperseded:
		intent.Status = reviewwatch.IntentSuperseded
		ob.State = reviewwatch.StateSuperseded
	case evnectere.RepairBlocked:
		ob.State = reviewwatch.StateSafetyHold
		ob.BlockedReason = res.BlockedReason
	}
	ob.UpdatedAt = now
	if err := r.store.SaveRepairIntentAndObligation(ctx, *intent, *ob); err != nil {
		return fmt.Errorf("adapters/eventum: persist resolved intent: %w", err)
	}
	dec := reviewwatch.DecisionRecord{
		SlotKey:       intent.SlotKey,
		Action:        "ada_repair_dispatch",
		State:         ob.State,
		Explanation:   fmt.Sprintf("ada operation %s resolved with outcome %s", intent.EffectKey, res.Outcome),
		EffectKey:     intent.EffectKey,
		RepairOutcome: res.Outcome,
		EvaluatedAt:   now,
	}
	if err := r.store.AppendDecisionLog(ctx, dec); err != nil {
		return fmt.Errorf("adapters/eventum: append decision log: %w", err)
	}
	return nil
}

func (r *Receiver) buildRepairRequest(ctx context.Context, slot ada.OutboxSlot) (evnectere.RepairPendingSlotRequest, error) {
	if int64(len(slot.Payload)) > delivery.DefaultMaxPayloadBytes {
		return evnectere.RepairPendingSlotRequest{}, fmt.Errorf("adapters/eventum: %w", delivery.ErrPayloadTooLarge)
	}
	var parsed RepairPayload
	resolved := false
	if r.resolveTarget != nil {
		rp, ok, err := r.resolveTarget(ctx, slot)
		if err != nil {
			return evnectere.RepairPendingSlotRequest{}, fmt.Errorf("adapters/eventum: resolve repair target: %w", err)
		}
		if ok {
			parsed = rp
			resolved = true
		}
	}
	if !resolved {
		if _, err := delivery.DecodeJSONObjectPrefix(slot.Payload, &parsed, delivery.DecodeOptions{MaxBytes: delivery.DefaultMaxPayloadBytes}); err != nil {
			return evnectere.RepairPendingSlotRequest{}, fmt.Errorf("adapters/eventum: decode repair payload: %w", err)
		}
	}
	if err := delivery.ValidateNamespace(parsed.Namespace); err != nil {
		return evnectere.RepairPendingSlotRequest{}, fmt.Errorf("adapters/eventum: %w", err)
	}
	if r.namespace != "" && parsed.Namespace != "" && r.namespace != parsed.Namespace {
		return evnectere.RepairPendingSlotRequest{}, fmt.Errorf("adapters/eventum: %w: payload namespace %q does not match receiver namespace %q", delivery.ErrInvalidAuthorityEnvelope, parsed.Namespace, r.namespace)
	}

	// Preserve explicit IDs/assignments verbatim (TrimSpace only); sanitize only derived fallbacks.
	swarmID := strings.TrimSpace(parsed.SwarmID)
	if swarmID == "" {
		swarmID = r.defaultSwarmID
	}
	taskName := strings.TrimSpace(parsed.TaskName)
	if taskName == "" {
		taskName = delivery.SanitizeToken(slot.ActionKind, "task")
	}
	slotID := strings.TrimSpace(parsed.SlotID)
	if slotID == "" {
		slotID = delivery.SanitizeToken(slot.SlotName, "slot-1")
	}
	subjectDigest := strings.TrimSpace(parsed.SubjectDigest)
	if subjectDigest == "" {
		subjectDigest = delivery.SanitizeToken(slot.InputDigest, "sha256:ada")
	}
	epoch := max(1, parsed.ExpectedEpoch)
	assignment := strings.TrimSpace(parsed.ExpectedAssignment)
	if assignment == "" {
		assignment = "asg-" + delivery.SanitizeToken(slot.DecisionID, "initial")
	}
	reasonCode := strings.TrimSpace(parsed.ReasonCode)
	if reasonCode == "" {
		reasonCode = evnectere.RepairReasonConfirmedTerminalLoss
	}
	reasonRef := strings.TrimSpace(parsed.ReasonRef)
	if reasonRef == "" {
		reasonRef = delivery.SanitizeToken("ada:"+slot.Purpose+":"+slot.Destination, "ada:repair")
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
			SubjectDigest:   subjectDigest,
			ArtifactDigest:  strings.TrimSpace(parsed.ArtifactDigest),
			Generation:      max(1, parsed.Generation),
			Revision:        parsed.Revision,
			RequiresWitness: true,
		}
	}
	var slotRef evnectere.ReviewSlotRef
	if parsed.Slot != nil {
		slotRef = *parsed.Slot
	} else {
		slotRef = evnectere.ReviewSlotRef{
			SlotID:                   slotID,
			Role:                     "witness",
			RequiredFamily:           strings.TrimSpace(parsed.RequiredFamily),
			PinnedReviewer:           strings.TrimSpace(parsed.PinnedReviewer),
			PolicyAllowsSubstitution: parsed.PolicyAllowsSubstitution,
		}
	}
	req, err := evnectere.NewRepairPendingSlotRequest(slot.OperationID, subj, slotRef, epoch, assignment, reasonRef)
	if err != nil {
		return evnectere.RepairPendingSlotRequest{}, err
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
		return evnectere.RepairPendingSlotRequest{}, err
	}
	return req, nil
}

func (r *Receiver) receiptFromIntent(intent reviewwatch.RepairIntent, maxCost int64) ada.DeliveryReceipt {
	if intent.Result != nil {
		return r.receiptFromResult(intent.EffectKey, *intent.Result, maxCost)
	}
	applied := intent.Outcome == evnectere.RepairApplied || intent.Outcome == evnectere.RepairAlreadyFilled
	rejected := intent.Outcome == evnectere.RepairBlocked || intent.Outcome == evnectere.RepairSuperseded
	var actualCost int64
	if applied {
		actualCost = delivery.ClampCost(r.defaultCost, maxCost)
	}
	rcpt := ada.DeliveryReceipt(delivery.BuildReceipt(delivery.ReceiptSpec{
		OperationID: intent.EffectKey,
		Prefix:      "evtm:",
		Token:       intent.CanonicalDigest,
		TokenWidth:  16,
		Applied:     applied,
		Rejected:    rejected,
		ActualCost:  actualCost,
	}))
	rcpt.OperationID = intent.EffectKey
	return rcpt
}

func (r *Receiver) receiptFromResult(opID string, res evnectere.RepairPendingSlotResult, maxCost int64) ada.DeliveryReceipt {
	applied := res.Outcome == evnectere.RepairApplied || res.Outcome == evnectere.RepairAlreadyFilled
	rejected := res.Outcome == evnectere.RepairBlocked || res.Outcome == evnectere.RepairSuperseded
	var actualCost int64
	if applied {
		actualCost = delivery.ClampCost(r.defaultCost, maxCost)
	}
	token := strings.TrimSpace(res.CanonicalDigest)
	if token == "" {
		token = res.EffectKey
	}
	rcpt := ada.DeliveryReceipt(delivery.BuildReceipt(delivery.ReceiptSpec{
		OperationID: opID,
		Prefix:      "evtm:",
		Token:       token,
		TokenWidth:  16,
		Applied:     applied,
		Rejected:    rejected,
		ActualCost:  actualCost,
	}))
	rcpt.OperationID = opID
	if ref := strings.TrimSpace(res.ReceiptDigest); ref != "" {
		rcpt.ReceiptRef = ref
	}
	return rcpt
}

// PagedSourceConfig configures a read-only Eventum SnapshotSource and/or
// PagedSource backed by Eventum's durable reviewwatch SQLite store.
//
// Because github.com/WillBeebe/eventum v0.3.0's *reviewwatch.SQLiteStore does
// not export Path(), DB(), or BeginTx(), consistent SnapshotSource builds
// require StorePath or DB (*sql.DB).
type PagedSourceConfig struct {
	Store       *reviewwatch.SQLiteStore
	StorePath   string
	DB          *sql.DB
	SwarmID     string
	Audience    ada.Audience
	Author      string
	Attribution memory.AttributionKind
}

// PagedSource implements memory.SnapshotSource and memory.PagedSource over
// Eventum's reviewwatch SQLite obligations, repair intents, and decision logs
// using a single read-only SQLite transaction per build with real decision IDs
// when StorePath or DB is set. Plain Store-only configurations retain legacy
// direct ReadPage listing while failing closed in OpenSnapshot.
type PagedSource struct {
	store       *reviewwatch.SQLiteStore
	db          *sql.DB
	storePath   string
	swarmID     string
	audience    ada.Audience
	author      string
	attribution memory.AttributionKind

	openCount  atomic.Int64
	closeCount atomic.Int64
}

var (
	_ memory.PagedSource                            = (*PagedSource)(nil)
	_ memory.SnapshotSource                         = (*PagedSource)(nil)
	_ func(PagedSourceConfig) (*PagedSource, error) = NewPagedSource
	_ func(PagedSourceConfig) (*PagedSource, error) = NewSnapshotSource
	_ *reviewwatch.SQLiteStore                      = PagedSourceConfig{}.Store
)

func (s *PagedSource) hasSnapshotBackend() bool {
	return s.db != nil || s.storePath != ""
}

// NewPagedSource validates cfg and constructs an Eventum *PagedSource.
// Snapshot builds (OpenSnapshot) require StorePath or DB (*sql.DB); plain
// Store-only configs retain direct ReadPage compatibility and fail closed on
// OpenSnapshot.
func NewPagedSource(cfg PagedSourceConfig) (*PagedSource, error) {
	if cfg.Store == nil && cfg.DB == nil && strings.TrimSpace(cfg.StorePath) == "" {
		return nil, errors.New("adapters/eventum: Store, DB, or StorePath is required")
	}
	if err := cfg.Audience.ToMemoryAudience().Validate(); err != nil {
		return nil, fmt.Errorf("adapters/eventum: invalid audience: %w", err)
	}
	author := strings.TrimSpace(cfg.Author)
	if author == "" {
		author = "eventum-reviewwatch"
	}
	attr := cfg.Attribution
	if attr == "" {
		attr = memory.AttributionSystem
	}
	return &PagedSource{
		store:       cfg.Store,
		db:          cfg.DB,
		storePath:   strings.TrimSpace(cfg.StorePath),
		swarmID:     strings.TrimSpace(cfg.SwarmID),
		audience:    cfg.Audience,
		author:      author,
		attribution: attr,
	}, nil
}

// NewSnapshotSource validates cfg and constructs a *PagedSource implementing
// memory.SnapshotSource, failing eagerly with memory.ErrSourceInaccessible
// unless cfg provides StorePath or DB (*sql.DB).
func NewSnapshotSource(cfg PagedSourceConfig) (*PagedSource, error) {
	src, err := NewPagedSource(cfg)
	if err != nil {
		return nil, err
	}
	if !src.hasSnapshotBackend() {
		return nil, fmt.Errorf("%w: adapters/eventum: Store-only config lacks read transaction or SQLite path (set StorePath or DB; reviewwatch v0.3.0 SQLiteStore exports no Path/DB/BeginTx)", memory.ErrSourceInaccessible)
	}
	return src, nil
}

// OpenCount returns the number of snapshot sessions opened from this source.
func (s *PagedSource) OpenCount() int { return int(s.openCount.Load()) }

// CloseCount returns the number of opened snapshot sessions that were closed.
func (s *PagedSource) CloseCount() int { return int(s.closeCount.Load()) }

type decisionRow struct {
	id  int64
	rec reviewwatch.DecisionRecord
}

// OpenSnapshot acquires a single consistent point-in-time SQLite transaction
// snapshot of Eventum's tables with real decision IDs.
func (s *PagedSource) OpenSnapshot(ctx context.Context, entry memory.SourceEntry, _ memory.PageCursor) (memory.SnapshotSession, error) {
	if err := delivery.CheckContext(ctx); err != nil {
		return nil, err
	}
	records, boundary, missing, err := s.acquireSnapshot(ctx, entry)
	if err != nil {
		return nil, err
	}
	s.openCount.Add(1)
	if missing {
		return &snapshotSession{
			parent: s,
			meta: memory.SnapshotMeta{
				SourceID:      entry.SourceID,
				Placement:     entry.Placement,
				Mode:          memory.SourceModeReplacement,
				SourceMissing: true,
			},
		}, nil
	}
	return &snapshotSession{
		parent: s,
		meta: memory.SnapshotMeta{
			SourceID:  entry.SourceID,
			Placement: entry.Placement,
			Mode:      memory.SourceModeReplacement,
			Boundary:  boundary,
			Epoch:     snapshotEpoch,
			Schema:    memorySchema,
		},
		records: records,
	}, nil
}

// ReadPage serves bounded pages. When StorePath or DB is configured, ReadPage
// reads through a single snapshot transaction (applying delivery.FilterIncremental
// over positional snapshot Seq when cursor is non-zero). When only Store is set,
// ReadPage preserves legacy direct listing without enabling OpenSnapshot.
func (s *PagedSource) ReadPage(ctx context.Context, entry memory.SourceEntry, cursor memory.PageCursor, offset int, pageSize int) (memory.SourcePage, error) {
	if err := delivery.CheckContext(ctx); err != nil {
		return memory.SourcePage{}, err
	}
	if offset < 0 {
		return memory.SourcePage{}, errors.New("adapters/eventum: negative page offset")
	}
	if pageSize <= 0 {
		pageSize = defaultPageSize
	}
	if !s.hasSnapshotBackend() {
		return s.readLegacyStorePage(ctx, entry, cursor, offset, pageSize)
	}

	sess, err := s.OpenSnapshot(ctx, entry, cursor)
	if err != nil {
		return memory.SourcePage{Inaccessible: true}, err
	}
	defer func() { _ = sess.Close() }()

	evSess := sess.(*snapshotSession)
	if evSess.meta.SourceMissing {
		return memory.SourcePage{SourceMissing: true}, nil
	}
	filtered := delivery.FilterIncremental(evSess.records, cursor)
	return cloneSourcePage(delivery.SlicePage(filtered, offset, pageSize, evSess.meta.Schema, evSess.meta.Boundary)), nil
}

func (s *PagedSource) readLegacyStorePage(ctx context.Context, entry memory.SourceEntry, cursor memory.PageCursor, offset int, pageSize int) (memory.SourcePage, error) {
	if s.store == nil {
		return memory.SourcePage{Inaccessible: true}, fmt.Errorf("%w: adapters/eventum: legacy Store handle is nil", memory.ErrSourceInaccessible)
	}
	intents, err := s.store.ListRepairIntents(ctx, s.swarmID)
	if err != nil {
		return memory.SourcePage{Inaccessible: true}, err
	}
	obligations, err := s.store.ListObligations(ctx, s.swarmID)
	if err != nil {
		return memory.SourcePage{Inaccessible: true}, err
	}
	decList, err := s.store.ListDecisionLogs(ctx, s.swarmID)
	if err != nil {
		return memory.SourcePage{Inaccessible: true}, err
	}
	decisions := make([]decisionRow, len(decList))
	for i, dec := range decList {
		decisions[i] = decisionRow{id: int64(i + 1), rec: dec}
	}
	records := s.buildSnapshotRecords(entry, intents, obligations, decisions)
	filtered := delivery.FilterIncremental(records, cursor)
	boundary := fmt.Sprintf("eventum:reviewwatch:total=%d", len(records))
	return cloneSourcePage(delivery.SlicePage(filtered, offset, pageSize, memorySchema, boundary)), nil
}

type snapshotSession struct {
	parent  *PagedSource
	meta    memory.SnapshotMeta
	records []memory.SourceRecord

	mu     sync.Mutex
	closed bool
}

func (sess *snapshotSession) Meta() memory.SnapshotMeta { return sess.meta }

func (sess *snapshotSession) ReadPage(ctx context.Context, offset int, pageSize int) (memory.SourcePage, error) {
	if err := delivery.CheckContext(ctx); err != nil {
		return memory.SourcePage{}, err
	}
	sess.mu.Lock()
	closed := sess.closed
	recs := sess.records
	sess.mu.Unlock()
	if closed {
		return memory.SourcePage{Inaccessible: true}, fmt.Errorf("%w: snapshot session closed", memory.ErrSourceInaccessible)
	}
	if sess.meta.SourceMissing {
		return memory.SourcePage{SourceMissing: true}, nil
	}
	if offset < 0 {
		return memory.SourcePage{Inaccessible: true}, fmt.Errorf("%w: negative offset %d", memory.ErrSourceInaccessible, offset)
	}
	if pageSize <= 0 {
		pageSize = defaultPageSize
	}
	return cloneSourcePage(delivery.SlicePage(recs, offset, pageSize, sess.meta.Schema, sess.meta.Boundary)), nil
}

func (sess *snapshotSession) Close() error {
	sess.mu.Lock()
	if sess.closed {
		sess.mu.Unlock()
		return nil
	}
	sess.closed = true
	sess.records = nil
	sess.mu.Unlock()
	if sess.parent != nil {
		sess.parent.closeCount.Add(1)
	}
	return nil
}

func cloneSourcePage(pg memory.SourcePage) memory.SourcePage {
	for i := range pg.Records {
		if pg.Records[i].AccessLabels != nil {
			cp := make([]string, len(pg.Records[i].AccessLabels))
			copy(cp, pg.Records[i].AccessLabels)
			pg.Records[i].AccessLabels = cp
		}
		if pg.Records[i].Metadata != nil {
			pg.Records[i].Metadata = maps.Clone(pg.Records[i].Metadata)
		}
	}
	return pg
}

func (s *PagedSource) acquireSnapshot(ctx context.Context, entry memory.SourceEntry) ([]memory.SourceRecord, string, bool, error) {
	if !s.hasSnapshotBackend() {
		return nil, "", false, fmt.Errorf("%w: adapters/eventum: Store-only PagedSource lacks read transaction or SQLite path for consistent snapshot (set StorePath or DB; reviewwatch v0.3.0 SQLiteStore exports no Path/DB/BeginTx)", memory.ErrSourceInaccessible)
	}
	if s.storePath != "" {
		if err := checkSQLiteNonSymlink(s.storePath); err != nil {
			return nil, "", false, err
		}
	}
	var (
		intents     []reviewwatch.RepairIntent
		obligations []reviewwatch.ReviewObligation
		decisions   []decisionRow
		missing     bool
		err         error
	)
	switch {
	case s.db != nil:
		intents, obligations, decisions, err = querySnapshotFromDB(ctx, s.db, s.swarmID)
	default:
		intents, obligations, decisions, missing, err = loadFromReadOnlySQLiteAt(ctx, s.storePath, s.swarmID)
	}
	if err != nil {
		return nil, "", false, err
	}
	if missing {
		return nil, "", true, nil
	}
	records := s.buildSnapshotRecords(entry, intents, obligations, decisions)
	return records, computeSnapshotBoundary(s.swarmID, records), false, nil
}

func checkSQLiteNonSymlink(path string) error {
	absPath, err := filepath.Abs(path)
	if err != nil {
		absPath = path
	}
	for _, candidate := range []string{path, path + "-wal", path + "-shm", absPath, absPath + "-wal", absPath + "-shm"} {
		if info, lerr := os.Lstat(candidate); lerr == nil && info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: adapters/eventum: refusing symlink store path %q", memory.ErrSourceInaccessible, candidate)
		}
	}
	return nil
}

func sqliteReadOnlyDSN(path string) string {
	absPath, err := filepath.Abs(path)
	if err != nil {
		absPath = path
	}
	q := url.Values{}
	q.Set("mode", "ro")
	q.Add("_pragma", "busy_timeout(5000)")
	u := url.URL{
		Scheme:   "file",
		Path:     filepath.ToSlash(absPath),
		RawQuery: q.Encode(),
	}
	return u.String()
}

func loadFromReadOnlySQLiteAt(ctx context.Context, path, swarmID string) ([]reviewwatch.RepairIntent, []reviewwatch.ReviewObligation, []decisionRow, bool, error) {
	if err := checkSQLiteNonSymlink(path); err != nil {
		return nil, nil, nil, false, err
	}
	info, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil, nil, true, nil
		}
		return nil, nil, nil, false, err
	}
	if info.IsDir() {
		return nil, nil, nil, false, fmt.Errorf("%w: adapters/eventum: store path %q is a directory", memory.ErrSourceInaccessible, path)
	}

	dsn := sqliteReadOnlyDSN(path)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, nil, nil, false, err
	}
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	intents, obligations, decisions, err := querySnapshotFromDB(ctx, db, swarmID)
	if err != nil {
		return nil, nil, nil, false, err
	}
	return intents, obligations, decisions, false, nil
}

func querySnapshotFromDB(ctx context.Context, db *sql.DB, swarmID string) ([]reviewwatch.RepairIntent, []reviewwatch.ReviewObligation, []decisionRow, error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, nil, nil, err
	}
	defer func() { _ = tx.Rollback() }()
	return querySnapshotInTx(ctx, tx, swarmID)
}

func querySnapshotInTx(ctx context.Context, tx *sql.Tx, swarmID string) ([]reviewwatch.RepairIntent, []reviewwatch.ReviewObligation, []decisionRow, error) {
	intents, err := queryJSONTable(ctx, tx, "repair_intents", "effect_key", swarmID, func(raw string) (reviewwatch.RepairIntent, error) {
		var v reviewwatch.RepairIntent
		err := json.Unmarshal([]byte(raw), &v)
		return v, err
	})
	if err != nil {
		return nil, nil, nil, err
	}
	obligations, err := queryJSONTable(ctx, tx, "review_obligations", "slot_key", swarmID, func(raw string) (reviewwatch.ReviewObligation, error) {
		var v reviewwatch.ReviewObligation
		err := json.Unmarshal([]byte(raw), &v)
		return v, err
	})
	if err != nil {
		return nil, nil, nil, err
	}

	decQuery := `SELECT id, payload_json FROM decision_logs`
	var args []any
	if swarmID != "" {
		decQuery += ` WHERE swarm_id = ?`
		args = append(args, swarmID)
	}
	decQuery += ` ORDER BY id ASC`
	rows, err := tx.QueryContext(ctx, decQuery, args...)
	if err != nil {
		return nil, nil, nil, err
	}
	defer func() { _ = rows.Close() }()
	var decisions []decisionRow
	for rows.Next() {
		var id int64
		var raw string
		if err := rows.Scan(&id, &raw); err != nil {
			return nil, nil, nil, err
		}
		var rec reviewwatch.DecisionRecord
		if err := json.Unmarshal([]byte(raw), &rec); err != nil {
			return nil, nil, nil, err
		}
		decisions = append(decisions, decisionRow{id: id, rec: rec})
	}
	if err := rows.Err(); err != nil {
		return nil, nil, nil, err
	}
	return intents, obligations, decisions, nil
}

func queryJSONTable[T any](ctx context.Context, tx *sql.Tx, table, orderCol, swarmID string, decode func(string) (T, error)) ([]T, error) {
	query := fmt.Sprintf("SELECT payload_json FROM %s", table)
	var args []any
	if swarmID != "" {
		query += ` WHERE swarm_id = ?`
		args = append(args, swarmID)
	}
	query += fmt.Sprintf(" ORDER BY %s ASC", orderCol)
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []T
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		item, err := decode(raw)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

func (s *PagedSource) buildSnapshotRecords(
	entry memory.SourceEntry,
	intents []reviewwatch.RepairIntent,
	obligations []reviewwatch.ReviewObligation,
	decisions []decisionRow,
) []memory.SourceRecord {
	sort.Slice(intents, func(i, j int) bool { return intents[i].EffectKey < intents[j].EffectKey })
	sort.Slice(obligations, func(i, j int) bool { return obligations[i].SlotKey < obligations[j].SlotKey })

	out := make([]memory.SourceRecord, 0, len(intents)+len(obligations)+len(decisions))
	var seq uint64
	var prevClaim string
	build := 0

	for _, intent := range intents {
		seq++
		build++
		status := memory.RecordOpen
		if intent.Status == reviewwatch.IntentResolved || intent.Status == reviewwatch.IntentSuperseded {
			status = memory.RecordClosed
		}
		ts := intent.UpdatedAt
		if ts.IsZero() {
			ts = intent.CreatedAt
		}
		claimRef := "eventum-intent-" + intent.EffectKey
		out = append(out, memory.SourceRecord{
			SourceID:     entry.SourceID,
			Placement:    entry.Placement,
			Lineage:      entry.Lineage,
			Role:         entry.Role,
			RecordKey:    "eventum:intent:" + intent.EffectKey,
			LogicalID:    "eventum:intent:" + intent.EffectKey,
			Version:      max(1, uint64(intent.AttemptCount)),
			Seq:          seq,
			Status:       status,
			UpdatedAt:    ts,
			EventTime:    intent.CreatedAt,
			RecordedTime: ts,
			Tenant:       s.audience.Tenant,
			Subject:      s.audience.Subject,
			Principal:    s.audience.Principal,
			Conversation: s.audience.Conversation,
			Purpose:      s.audience.Purpose,
			Task:         s.audience.Task,
			Author:       s.author,
			Attribution:  s.attribution,
			Title:        "eventum repair intent " + intent.EffectKey,
			Body:         fmt.Sprintf("swarm=%s slot=%s status=%s outcome=%s", intent.SwarmID, intent.SlotKey, intent.Status, intent.Outcome),
			ClaimRef:     claimRef,
			Supersedes:   prevClaim,
			Build:        build,
			Metadata: map[string]string{
				"kind":       "repair_intent",
				"effect_key": intent.EffectKey,
				"swarm_id":   intent.SwarmID,
				"slot_key":   intent.SlotKey,
				"status":     string(intent.Status),
				"outcome":    string(intent.Outcome),
			},
		})
		prevClaim = claimRef
	}

	for _, ob := range obligations {
		seq++
		status := memory.RecordOpen
		if ob.State == reviewwatch.StateNoOpTerminal || ob.State == reviewwatch.StateSuperseded {
			status = memory.RecordClosed
		}
		out = append(out, memory.SourceRecord{
			SourceID:     entry.SourceID,
			Placement:    entry.Placement,
			Lineage:      entry.Lineage,
			Role:         entry.Role,
			RecordKey:    "eventum:obligation:" + ob.SlotKey,
			LogicalID:    "eventum:obligation:" + ob.SlotKey,
			Version:      max(1, ob.Epoch),
			Seq:          seq,
			Status:       status,
			UpdatedAt:    ob.UpdatedAt,
			EventTime:    ob.UpdatedAt,
			RecordedTime: ob.UpdatedAt,
			Tenant:       s.audience.Tenant,
			Subject:      s.audience.Subject,
			Principal:    s.audience.Principal,
			Conversation: s.audience.Conversation,
			Purpose:      s.audience.Purpose,
			Task:         s.audience.Task,
			Author:       s.author,
			Attribution:  s.attribution,
			Title:        "eventum obligation " + ob.SlotKey,
			Body:         fmt.Sprintf("swarm=%s task=%s slot=%s state=%s epoch=%d", ob.Subject.SwarmID, ob.Subject.TaskName, ob.Slot.SlotID, ob.State, ob.Epoch),
			Metadata: map[string]string{
				"kind":     "review_obligation",
				"swarm_id": ob.Subject.SwarmID,
				"slot_key": ob.SlotKey,
				"state":    string(ob.State),
			},
		})
	}

	for _, dec := range decisions {
		seq++
		recKey := fmt.Sprintf("eventum:decision:%06d:%s", dec.id, dec.rec.SlotKey)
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
			UpdatedAt:    dec.rec.EvaluatedAt,
			EventTime:    dec.rec.EvaluatedAt,
			RecordedTime: dec.rec.EvaluatedAt,
			Tenant:       s.audience.Tenant,
			Subject:      s.audience.Subject,
			Principal:    s.audience.Principal,
			Conversation: s.audience.Conversation,
			Purpose:      s.audience.Purpose,
			Task:         s.audience.Task,
			Author:       s.author,
			Attribution:  s.attribution,
			Title:        "eventum decision " + dec.rec.Action,
			Body:         fmt.Sprintf("slot=%s action=%s state=%s outcome=%s explanation=%s", dec.rec.SlotKey, dec.rec.Action, dec.rec.State, dec.rec.RepairOutcome, dec.rec.Explanation),
			Metadata: map[string]string{
				"kind":       "decision_log",
				"slot_key":   dec.rec.SlotKey,
				"action":     dec.rec.Action,
				"effect_key": dec.rec.EffectKey,
			},
		})
	}
	return out
}

func computeSnapshotBoundary(swarmID string, records []memory.SourceRecord) string {
	h := sha256.New()
	_, _ = h.Write([]byte(snapshotEpoch))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(swarmID))
	_, _ = h.Write([]byte{0})
	for _, rec := range records {
		b, _ := json.Marshal(rec)
		_, _ = h.Write(b)
		_, _ = h.Write([]byte{'\n'})
	}
	return "eventum:reviewwatch:replacement:sha256=" + hex.EncodeToString(h.Sum(nil))[:32]
}
