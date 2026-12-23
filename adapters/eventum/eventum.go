// Package eventum implements Catena Ada's live Eventum adapter: an ada.Receiver
// and a read-only mater/memory.PagedSource backed by Eventum's real WAL SQLite
// reviewwatch store and optional ReviewPort boundary.
package eventum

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
)

const (
	defaultSwarmID   = "ada-eventum"
	defaultPrincipal = "ada-eventum-adapter"
	defaultPageSize  = 64
	memorySchema     = "eventum.reviewwatch.memory/v1"
)

// RepairPayload optionally encodes explicit Eventum/Nectere review repair
// metadata inside ada.OutboxSlot.Payload as a JSON object.
type RepairPayload struct {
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
	DefaultSwarmID      string
	CallerPrincipal     string
	DefaultCost         int64
	DisableDurableDedup bool
	Faults              *Faults
}

// Receiver implements ada.Receiver over a real Eventum reviewwatch.SQLiteStore
// and optional authenticated evnectere.ReviewPort.
type Receiver struct {
	store               *reviewwatch.SQLiteStore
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

// NewReceiver constructs a live Eventum Receiver backed by cfg.Store.
func NewReceiver(cfg ReceiverConfig) (*Receiver, error) {
	if cfg.Store == nil {
		return nil, errors.New("adapters/eventum: reviewwatch SQLiteStore is required")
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
		defaultSwarmID:      swarmID,
		principal:           principal,
		defaultCost:         cfg.DefaultCost,
		disableDurableDedup: cfg.DisableDurableDedup,
		faults:              cfg.Faults,
		execs:               make(map[string]int),
	}, nil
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
	if err := ctx.Err(); err != nil {
		return ada.DeliveryReceipt{}, err
	}
	if strings.TrimSpace(slot.OperationID) == "" {
		return ada.DeliveryReceipt{}, errors.New("adapters/eventum: slot operation ID is required")
	}

	req, err := r.buildRepairRequest(slot)
	if err != nil {
		return ada.DeliveryReceipt{}, err
	}
	digest, err := req.CanonicalDigest()
	if err != nil {
		return ada.DeliveryReceipt{}, fmt.Errorf("adapters/eventum: canonical digest: %w", err)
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
			return r.receiptFromIntent(existing, slot.MaxCost), nil
		}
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
			return ada.DeliveryReceipt{}, fmt.Errorf("adapters/eventum: review port repair: %w", err)
		}
		if res.Outcome == evnectere.RepairUnknown {
			return ada.DeliveryReceipt{}, errors.New("adapters/eventum: ambiguous repair outcome")
		}
	} else {
		res = evnectere.RepairPendingSlotResult{
			EffectKey:       slot.OperationID,
			CanonicalDigest: digest,
			Outcome:         evnectere.RepairApplied,
			SlotStatus:      evnectere.SlotPending,
			Epoch:           req.ExpectedEpoch + 1,
			AssignmentID:    "asg-" + digest[:12],
			ReviewerID:      req.Slot.PinnedReviewer,
			ReceiptDigest:   "evtm:" + digest[:16],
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
	if err := ctx.Err(); err != nil {
		return effect.Uncertain, ada.DeliveryReceipt{}, err
	}
	if strings.TrimSpace(opID) == "" {
		return effect.Uncertain, ada.DeliveryReceipt{}, errors.New("adapters/eventum: operation ID is required")
	}

	intent, found, err := r.store.GetRepairIntent(ctx, opID)
	if err != nil {
		return effect.Uncertain, ada.DeliveryReceipt{}, fmt.Errorf("adapters/eventum: lookup intent: %w", err)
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
				return lookup, r.receiptFromResult(opID, *res.Result, r.defaultCost), nil
			}
			return lookup, ada.DeliveryReceipt{}, nil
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
			lookup := reviewwatch.MapRepairLookupToMaterEffect(res, lerr)
			if lerr != nil {
				return effect.Uncertain, ada.DeliveryReceipt{}, lerr
			}
			if res.Found && res.Result != nil && (lookup == effect.Applied || lookup == effect.Rejected) {
				if ob, hasOb, obErr := r.store.GetObligation(ctx, intent.SlotKey); obErr == nil && hasOb {
					_ = r.persistResolution(ctx, &intent, &ob, *res.Result)
				}
				return lookup, r.receiptFromResult(opID, *res.Result, r.defaultCost), nil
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

func (r *Receiver) buildRepairRequest(slot ada.OutboxSlot) (evnectere.RepairPendingSlotRequest, error) {
	var parsed RepairPayload
	trimmed := strings.TrimSpace(slot.Payload)
	if strings.HasPrefix(trimmed, "{") {
		if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
			return evnectere.RepairPendingSlotRequest{}, fmt.Errorf("adapters/eventum: decode repair payload: %w", err)
		}
	}

	swarmID := strings.TrimSpace(parsed.SwarmID)
	if swarmID == "" {
		swarmID = r.defaultSwarmID
	}
	taskName := strings.TrimSpace(parsed.TaskName)
	if taskName == "" {
		taskName = sanitizeToken(slot.ActionKind, "task")
	}
	slotID := strings.TrimSpace(parsed.SlotID)
	if slotID == "" {
		slotID = sanitizeToken(slot.SlotName, "slot-1")
	}
	subjectDigest := strings.TrimSpace(parsed.SubjectDigest)
	if subjectDigest == "" {
		subjectDigest = sanitizeToken(slot.InputDigest, "sha256:ada")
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
		reasonRef = sanitizeToken("ada:"+slot.Purpose+":"+slot.Destination, "ada:repair")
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
	req.RequestedBy = r.principal
	req.RequestedAt = r.clock.Now().UTC()
	return req, nil
}

func (r *Receiver) receiptFromIntent(intent reviewwatch.RepairIntent, maxCost int64) ada.DeliveryReceipt {
	if intent.Result != nil {
		return r.receiptFromResult(intent.EffectKey, *intent.Result, maxCost)
	}
	rcpt := ada.DeliveryReceipt{
		OperationID: intent.EffectKey,
		ReceiptRef:  "evtm:" + shortDigest(intent.CanonicalDigest),
	}
	switch intent.Outcome {
	case evnectere.RepairApplied, evnectere.RepairAlreadyFilled:
		rcpt.Applied = true
		rcpt.ActualCost = clampCost(r.defaultCost, maxCost)
	case evnectere.RepairBlocked, evnectere.RepairSuperseded:
		rcpt.Rejected = true
	}
	return rcpt
}

func (r *Receiver) receiptFromResult(opID string, res evnectere.RepairPendingSlotResult, maxCost int64) ada.DeliveryReceipt {
	ref := strings.TrimSpace(res.ReceiptDigest)
	if ref == "" {
		ref = "evtm:" + shortDigest(res.CanonicalDigest)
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
// Eventum's durable reviewwatch SQLite store.
type PagedSourceConfig struct {
	Store       *reviewwatch.SQLiteStore
	StorePath   string
	SwarmID     string
	Audience    ada.Audience
	Author      string
	Attribution memory.AttributionKind
}

// PagedSource implements memory.PagedSource over Eventum's reviewwatch SQLite
// obligations, repair intents, and decision logs without mutating the store.
type PagedSource struct {
	store       *reviewwatch.SQLiteStore
	storePath   string
	swarmID     string
	audience    ada.Audience
	author      string
	attribution memory.AttributionKind
}

var _ memory.PagedSource = (*PagedSource)(nil)

// NewPagedSource validates cfg and constructs a read-only Eventum PagedSource.
func NewPagedSource(cfg PagedSourceConfig) (*PagedSource, error) {
	if cfg.Store == nil && strings.TrimSpace(cfg.StorePath) == "" {
		return nil, errors.New("adapters/eventum: Store or StorePath is required")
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
		storePath:   strings.TrimSpace(cfg.StorePath),
		swarmID:     strings.TrimSpace(cfg.SwarmID),
		audience:    cfg.Audience,
		author:      author,
		attribution: attr,
	}, nil
}

// ReadPage reads a deterministic bounded snapshot page from Eventum's SQLite
// reviewwatch store without modifying any upstream state.
func (s *PagedSource) ReadPage(ctx context.Context, entry memory.SourceEntry, cursor memory.PageCursor, offset int, pageSize int) (memory.SourcePage, error) {
	if err := ctx.Err(); err != nil {
		return memory.SourcePage{}, err
	}
	if offset < 0 {
		return memory.SourcePage{}, errors.New("adapters/eventum: negative page offset")
	}
	if pageSize <= 0 {
		pageSize = defaultPageSize
	}

	store := s.store
	var closeStore func()
	if store == nil {
		if _, err := os.Stat(s.storePath); err != nil {
			if os.IsNotExist(err) {
				return memory.SourcePage{SourceMissing: true}, nil
			}
			return memory.SourcePage{Inaccessible: true}, err
		}
		opened, err := reviewwatch.OpenSQLite(ctx, s.storePath, reviewwatch.SQLiteOptions{})
		if err != nil {
			return memory.SourcePage{Inaccessible: true}, err
		}
		store = opened
		closeStore = func() { _ = opened.Close() }
	}
	if closeStore != nil {
		defer closeStore()
	}

	records, err := s.snapshotRecords(ctx, store, entry)
	if err != nil {
		return memory.SourcePage{Inaccessible: true}, err
	}
	filtered := filterIncremental(records, cursor)
	total := len(filtered)
	boundary := fmt.Sprintf("eventum:reviewwatch:total=%d", len(records))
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

func (s *PagedSource) snapshotRecords(ctx context.Context, store *reviewwatch.SQLiteStore, entry memory.SourceEntry) ([]memory.SourceRecord, error) {
	intents, err := store.ListRepairIntents(ctx, s.swarmID)
	if err != nil {
		return nil, err
	}
	obligations, err := store.ListObligations(ctx, s.swarmID)
	if err != nil {
		return nil, err
	}
	decisions, err := store.ListDecisionLogs(ctx, s.swarmID)
	if err != nil {
		return nil, err
	}

	sort.Slice(intents, func(i, j int) bool { return intents[i].EffectKey < intents[j].EffectKey })
	sort.Slice(obligations, func(i, j int) bool { return obligations[i].SlotKey < obligations[j].SlotKey })

	var out []memory.SourceRecord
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

	for i, dec := range decisions {
		seq++
		recKey := fmt.Sprintf("eventum:decision:%06d:%s", i+1, dec.SlotKey)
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
			UpdatedAt:    dec.EvaluatedAt,
			EventTime:    dec.EvaluatedAt,
			RecordedTime: dec.EvaluatedAt,
			Tenant:       s.audience.Tenant,
			Subject:      s.audience.Subject,
			Principal:    s.audience.Principal,
			Conversation: s.audience.Conversation,
			Purpose:      s.audience.Purpose,
			Task:         s.audience.Task,
			Author:       s.author,
			Attribution:  s.attribution,
			Title:        "eventum decision " + dec.Action,
			Body:         fmt.Sprintf("slot=%s action=%s state=%s outcome=%s explanation=%s", dec.SlotKey, dec.Action, dec.State, dec.RepairOutcome, dec.Explanation),
			Metadata: map[string]string{
				"kind":       "decision_log",
				"slot_key":   dec.SlotKey,
				"action":     dec.Action,
				"effect_key": dec.EffectKey,
			},
		})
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

func shortDigest(d string) string {
	if len(d) >= 16 {
		return d[:16]
	}
	if d == "" {
		return "none"
	}
	return d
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
