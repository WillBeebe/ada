package ada

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
)

// DeliveryReceipt records a receiver-verified delivery outcome for one OperationID.
type DeliveryReceipt struct {
	OperationID string `json:"operationId"`
	ReceiptRef  string `json:"receiptRef"`
	ActualCost  int64  `json:"actualCost"`
	Applied     bool   `json:"applied"`
	Rejected    bool   `json:"rejected"`
	Pending     bool   `json:"pending"`
}

// Receiver is the host-owned external side-effect boundary. The pure Mater
// reducer never receives a reference to Receiver.
type Receiver interface {
	Send(ctx context.Context, slot OutboxSlot) (DeliveryReceipt, error)
	Lookup(ctx context.Context, opID string) (effect.Lookup, DeliveryReceipt, error)
	DurableDeduplication() bool
}

// ObligationFaults injects deterministic interruptions on both sides of the
// commit and external send boundaries for crash-recovery verification.
type ObligationFaults struct {
	BeforeCommit          func(guard mater.Guard) error
	AfterCommitBeforeAck  func(guard mater.Guard) error
	AfterMarkSending      func(opID string) error
	AfterSendBeforeSettle func(opID string, receipt DeliveryReceipt) error
}

// ObligationConfig configures one runnable Ada ObligationHost on Mater.
type ObligationConfig struct {
	Store          *DurableStore
	Manifest       mater.ProfileManifest
	Receiver       Receiver
	ModelVersion   string
	WorkerFamily   string
	WitnessFamily  string
	AdmittedRights []string
	Limits         mater.Limits
	Options        mater.Options
	Faults         *ObligationFaults
	// Shadow optionally records aggregate shadow-mode telemetry and, when paired
	// with HostClassifier, compares an external host classifier against
	// mater/effect.Recover without fabricating a self-comparison.
	Shadow         *effect.ShadowRecorder
	HostClassifier func(effect.Lookup, effect.Replay) effect.Disposition
}

// DispatchOutcome summarizes one outbox delivery attempt.
type DispatchOutcome struct {
	OperationID string             `json:"operationId"`
	Status      SlotStatus         `json:"status"`
	ReceiptRef  string             `json:"receiptRef,omitempty"`
	ActualCost  int64              `json:"actualCost"`
	Disposition effect.Disposition `json:"disposition,omitempty"`
}

// ReconcileOutcome summarizes one mater/effect.Recover crash-reconciliation decision.
type ReconcileOutcome struct {
	OperationID string             `json:"operationId"`
	Lookup      effect.Lookup      `json:"lookup"`
	Disposition effect.Disposition `json:"disposition"`
	Comparison  *effect.Comparison `json:"comparison,omitempty"`
	Status      SlotStatus         `json:"status"`
	ReceiptRef  string             `json:"receiptRef,omitempty"`
	HealError   string             `json:"healError,omitempty"`
}

// ErrGrantRevoked is returned when a required right is not in ActiveGrants.
var ErrGrantRevoked = errors.New("ada: required right revoked or not granted")

// ErrLocalHeal marks a Lookup error where the authoritative remote outcome
// (effect.Applied or effect.Rejected) was confirmed, but persisting the local
// outbox heal write failed. Reconciliation preserves the confirmed remote
// outcome (avoiding duplicate retries) and records the error in HealError.
var ErrLocalHeal = errors.New("ada: local outbox heal failed after authoritative remote lookup")

// ClassifyObligationRecovery is Ada's pure recovery classifier for contracttest.Recovery.
func ClassifyObligationRecovery(lookup effect.Lookup, replay effect.Replay) effect.Disposition {
	return effect.Recover(lookup, replay)
}

// ObligationHost runs a real durable Obligation scope on mater.NewWithOptions.
type ObligationHost struct {
	mater.Ada
	store          *DurableStore
	receiver       Receiver
	faults         *ObligationFaults
	shadow         *effect.ShadowRecorder
	hostClassifier func(effect.Lookup, effect.Replay) effect.Disposition
	modelVersion   string
	workerFamily   string
	witnessFamily  string

	mu            sync.Mutex
	manifest      mater.ProfileManifest
	activeGrants  []string
	activeOwner   mater.Owner
	hasOwner      bool
	lastReconcile []ReconcileOutcome
}

type obligationInput struct {
	Scope          mater.Scope    `json:"scope"`
	ModelVersion   string         `json:"modelVersion"`
	TaskGeneration uint64         `json:"taskGeneration"`
	CursorBefore   int            `json:"cursorBefore"`
	Batch          []IntakeRecord `json:"batch"`
}

type obligationAdapter struct {
	parent *ObligationHost
}

// NewObligationHost validates the profile manifest, witness separation, and
// limits, then binds a pure reducer to a durable ObligationStore via mater.NewWithOptions.
func NewObligationHost(cfg ObligationConfig) (*ObligationHost, error) {
	if cfg.Store == nil {
		return nil, errors.New("ada: DurableStore is required")
	}
	if err := mater.ValidateManifest(cfg.Manifest); err != nil {
		return nil, err
	}
	if cfg.Manifest.Scope.Kind != mater.Obligation {
		return nil, errors.New("ada: ObligationHost requires mater.Obligation scope")
	}
	if strings.TrimSpace(cfg.ModelVersion) == "" {
		cfg.ModelVersion = "model-v1"
	}
	if cfg.WorkerFamily != "" || cfg.WitnessFamily != "" {
		if err := mater.CheckWitnessSeparation(cfg.WorkerFamily, cfg.WitnessFamily); err != nil {
			return nil, err
		}
	}
	limits := cfg.Limits
	if limits == (mater.Limits{}) {
		limits = cfg.Manifest.Limits
	}
	admitted := cfg.AdmittedRights
	if len(admitted) == 0 {
		admitted = cfg.Manifest.AllowedRights
	}
	narrowed := mater.NarrowGrant(admitted, cfg.Manifest.AllowedRights)

	oh := &ObligationHost{
		store:          cfg.Store,
		receiver:       cfg.Receiver,
		faults:         cfg.Faults,
		shadow:         cfg.Shadow,
		hostClassifier: cfg.HostClassifier,
		modelVersion:   cfg.ModelVersion,
		workerFamily:   cfg.WorkerFamily,
		witnessFamily:  cfg.WitnessFamily,
		manifest:       cfg.Manifest,
		activeGrants:   narrowed,
	}
	ada, err := mater.NewWithOptions(
		cfg.Manifest.Scope,
		&obligationAdapter{parent: oh},
		DecideObligation,
		limits,
		cfg.Options,
	)
	if err != nil {
		return nil, err
	}
	oh.Ada = ada
	return oh, nil
}

// DecideObligation is a pure, deterministic Mater reducer: it never touches
// storage, clocks, network, or receivers. Each intake item receives a unique,
// deterministic slot name bound to its durable intake sequence so batched items
// sharing a logical SlotName never collide on OperationID.
func DecideObligation(in obligationInput) (DecisionProposal, error) {
	if len(in.Batch) == 0 {
		return DecisionProposal{}, errors.New("ada: empty obligation batch")
	}
	slots := make([]OutboxSlot, 0, len(in.Batch))
	for _, rec := range in.Batch {
		proof := mater.NewPurposeProof(in.Scope, rec.Binding.Purpose, rec.Spec.InputDigest)
		slots = append(slots, OutboxSlot{
			SlotName:     fmt.Sprintf("%s#%d", rec.Spec.SlotName, rec.Seq),
			ActionKind:   rec.Spec.ActionKind,
			Payload:      rec.Spec.Payload,
			Destination:  rec.Binding.Destination,
			Purpose:      rec.Binding.Purpose,
			InputDigest:  rec.Spec.InputDigest,
			PurposeProof: proof,
			ModelVersion: in.ModelVersion,
			Status:       SlotPlanned,
			MaxCost:      rec.Spec.MaxCost,
		})
	}
	return DecisionProposal{
		ModelVersion:   in.ModelVersion,
		TaskGeneration: in.TaskGeneration,
		CursorAfter:    in.CursorBefore + len(in.Batch),
		Slots:          slots,
	}, nil
}

// Submit durably persists an authenticated request (deduping identical replays
// and rejecting conflicting bindings) before signaling the Mater loop.
func (h *ObligationHost) Submit(key mater.RequestKey, binding mater.RequestBinding, spec IntakeSpec) (mater.RequestReplayVerdict, IntakeRecord, error) {
	verdict, rec, err := h.store.Intake(key, binding, spec)
	if err != nil {
		return verdict, rec, err
	}
	if verdict == mater.ReplayNew {
		h.Signal()
	}
	return verdict, rec, nil
}

// UpdateProfile validates a new ProfileManifest and monotonically narrows
// ActiveGrants so profile updates can revoke rights but never widen admitted grants.
func (h *ObligationHost) UpdateProfile(manifest mater.ProfileManifest) error {
	if err := mater.ValidateManifest(manifest); err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if manifest.Scope != h.manifest.Scope {
		return ErrScopeMismatch
	}
	h.manifest = manifest
	h.activeGrants = mater.NarrowGrant(h.activeGrants, manifest.AllowedRights)
	return nil
}

// ActiveGrants returns a copy of the currently narrowed rights.
func (h *ObligationHost) ActiveGrants() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.activeGrants)
}

// ModelVersion returns the reducer/model version configured for this invocation.
func (h *ObligationHost) ModelVersion() string { return h.modelVersion }

// Store returns the underlying DurableStore.
func (h *ObligationHost) Store() *DurableStore { return h.store }

// Shadow returns the optional mater/effect.ShadowRecorder configured on h.
func (h *ObligationHost) Shadow() *effect.ShadowRecorder { return h.shadow }

// LastReconcile returns outcomes recorded during the most recent ReconcileSending pass.
func (h *ObligationHost) LastReconcile() []ReconcileOutcome {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.lastReconcile)
}

// DispatchPlanned delivers all SlotPlanned outbox entries after enforcing
// active "dispatch" grant, witness separation, non-nil WindowGate finality +
// raw retention, PurposeProof verification, execution fence validation, and
// pre-I/O BudgetLedger holds.
func (h *ObligationHost) DispatchPlanned(
	ctx context.Context,
	gate *mater.WindowGate,
	proof mater.PurposeProof,
) ([]DispatchOutcome, error) {
	if h.receiver == nil {
		return nil, errors.New("ada: receiver is not configured")
	}
	if !slices.Contains(h.ActiveGrants(), "dispatch") {
		return nil, fmt.Errorf("%w: dispatch right not granted", ErrGrantRevoked)
	}
	if h.workerFamily != "" || h.witnessFamily != "" {
		if err := mater.CheckWitnessSeparation(h.workerFamily, h.witnessFamily); err != nil {
			return nil, err
		}
	}
	if gate == nil {
		return nil, fmt.Errorf("%w: window gate is required", mater.ErrWindowIncomplete)
	}
	if err := gate.TryApply(); err != nil {
		return nil, err
	}
	if !gate.RawTracksRetained() {
		return nil, mater.ErrWindowIncomplete
	}

	slots := h.store.Slots()
	var outcomes []DispatchOutcome
	for _, slot := range slots {
		if slot.Status != SlotPlanned {
			continue
		}
		if err := mater.VerifyPurpose(slot.PurposeProof, proof); err != nil {
			return outcomes, err
		}
		fence := h.store.Fence()
		sending, err := h.store.MarkSlotSending(slot.OperationID, fence)
		if err != nil {
			return outcomes, err
		}
		if h.faults != nil && h.faults.AfterMarkSending != nil {
			if fErr := h.faults.AfterMarkSending(sending.OperationID); fErr != nil {
				return outcomes, fErr
			}
		}

		rcpt, sendErr := h.receiver.Send(ctx, sending)
		if sendErr != nil {
			return outcomes, sendErr
		}
		if h.faults != nil && h.faults.AfterSendBeforeSettle != nil {
			if fErr := h.faults.AfterSendBeforeSettle(sending.OperationID, rcpt); fErr != nil {
				return outcomes, fErr
			}
		}

		settled, err := h.applyReceipt(sending.OperationID, rcpt)
		if err != nil {
			return outcomes, err
		}
		outcomes = append(outcomes, DispatchOutcome{
			OperationID: settled.OperationID,
			Status:      settled.Status,
			ReceiptRef:  settled.ReceiptRef,
			ActualCost:  settled.ActualCost,
			Disposition: settled.LastDisposition,
		})
	}
	return outcomes, nil
}

func (h *ObligationHost) applyReceipt(opID string, rcpt DeliveryReceipt) (OutboxSlot, error) {
	switch {
	case rcpt.Applied:
		return h.store.SettleSlot(opID, SlotApplied, rcpt.ActualCost, rcpt.ReceiptRef, effect.RecordApplied)
	case rcpt.Rejected:
		return h.store.SettleSlot(opID, SlotRejected, rcpt.ActualCost, rcpt.ReceiptRef, effect.RecordRejected)
	case rcpt.Pending:
		return h.store.ObserveSlot(opID)
	default:
		return h.store.HoldSlot(opID, false, effect.Hold)
	}
}

// ReconcileSending classifies every open SlotSending row directly via
// Receiver.Lookup and mater/effect.Recover, recording shadow comparisons and
// aggregate telemetry into effect.ShadowRecorder when configured.
func (h *ObligationHost) ReconcileSending(ctx context.Context, gateCurrent bool) ([]ReconcileOutcome, error) {
	if h.receiver == nil {
		return nil, nil
	}
	replay := effect.Replay{
		GateCurrent:          gateCurrent,
		DurableDeduplication: h.receiver.DurableDeduplication(),
	}
	slots := h.store.Slots()
	var outcomes []ReconcileOutcome
	for _, slot := range slots {
		if slot.Status != SlotSending {
			continue
		}
		lookup, rcpt, lookupErr := h.receiver.Lookup(ctx, slot.OperationID)
		var healErr string
		if lookupErr != nil {
			if errors.Is(lookupErr, ErrLocalHeal) && (lookup == effect.Applied || lookup == effect.Rejected) {
				healErr = lookupErr.Error()
			} else {
				lookup = effect.Uncertain
			}
		}
		disp := effect.Recover(lookup, replay)
		var cmpPtr *effect.Comparison
		if h.shadow != nil {
			_ = h.shadow.Add(effect.CounterAttempts, 1)
			if h.hostClassifier != nil {
				hostDisp := h.hostClassifier(lookup, replay)
				cmp := h.shadow.CompareRecovery(hostDisp, lookup, replay, "ada_reconcile")
				cmpPtr = &cmp
				if !cmp.Match {
					disp = effect.Hold
				}
			}
		}

		var updated OutboxSlot
		var err error
		switch disp {
		case effect.RecordApplied:
			updated, err = h.store.SettleSlot(slot.OperationID, SlotApplied, rcpt.ActualCost, rcpt.ReceiptRef, disp)
			if err == nil && h.shadow != nil {
				_ = h.shadow.Add(effect.CounterReceiverChanges, 1)
			}
		case effect.RecordRejected:
			updated, err = h.store.SettleSlot(slot.OperationID, SlotRejected, rcpt.ActualCost, rcpt.ReceiptRef, disp)
		case effect.Observe:
			updated, err = h.store.ObserveSlot(slot.OperationID)
			if err == nil && h.shadow != nil {
				_ = h.shadow.Add(effect.CounterUnresolved, 1)
			}
		case effect.RetrySame:
			fence := h.store.Fence()
			retried, incErr := h.store.IncrementSendingAttempt(slot.OperationID, fence)
			if incErr != nil {
				return outcomes, incErr
			}
			retryRcpt, sendErr := h.receiver.Send(ctx, retried)
			if sendErr != nil {
				return outcomes, sendErr
			}
			updated, err = h.applyReceipt(slot.OperationID, retryRcpt)
			if err == nil && h.shadow != nil && updated.Status == SlotApplied {
				_ = h.shadow.Add(effect.CounterReceiverChanges, 1)
			}
		default: // effect.Hold
			releaseUnused := lookup == effect.ProvenAbsent && !gateCurrent
			updated, err = h.store.HoldSlot(slot.OperationID, releaseUnused, disp)
			if err == nil && h.shadow != nil {
				_ = h.shadow.Add(effect.CounterUnresolved, 1)
			}
		}
		if err != nil {
			return outcomes, err
		}
		if h.shadow != nil {
			snap := h.store.Budget().Snapshot()
			_ = h.shadow.Set(effect.CounterOpenReservations, int64(len(snap.Holds)))
		}
		outcomes = append(outcomes, ReconcileOutcome{
			OperationID: slot.OperationID,
			Lookup:      lookup,
			Disposition: disp,
			Comparison:  cmpPtr,
			Status:      updated.Status,
			ReceiptRef:  updated.ReceiptRef,
			HealError:   healErr,
		})
	}
	h.mu.Lock()
	h.lastReconcile = slices.Clone(outcomes)
	h.mu.Unlock()
	return outcomes, nil
}

func (a *obligationAdapter) Recover(ctx context.Context, scope mater.Scope) (uint64, error) {
	owner, err := a.parent.store.BeginOwnership(scope)
	if err != nil {
		return 0, err
	}
	// Resolve or isolate any open SlotSending operations left by a crashed prior invocation.
	if _, err := a.parent.ReconcileSending(ctx, true); err != nil {
		_ = a.parent.store.EndOwnership(owner)
		return 0, fmt.Errorf("ada: reconcile sending on recover: %w", err)
	}
	a.parent.mu.Lock()
	a.parent.activeOwner = owner
	a.parent.hasOwner = true
	a.parent.mu.Unlock()
	return owner.Epoch, nil
}

func (a *obligationAdapter) Next(_ context.Context, owner mater.Owner, limits mater.Limits) (mater.Snapshot[obligationInput], bool, error) {
	var zero mater.Snapshot[obligationInput]
	batch, rev, taskGen, cursor, err := a.parent.store.ReadPendingBatch(owner, limits.MaxItems)
	if err != nil {
		return zero, false, err
	}
	if len(batch) == 0 {
		return zero, false, nil
	}
	in := obligationInput{
		Scope:          owner.Scope,
		ModelVersion:   a.parent.modelVersion,
		TaskGeneration: taskGen,
		CursorBefore:   cursor,
		Batch:          batch,
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return zero, false, err
	}
	for len(raw) > limits.MaxBytes && len(in.Batch) > 1 {
		in.Batch = in.Batch[:len(in.Batch)-1]
		raw, err = json.Marshal(in)
		if err != nil {
			return zero, false, err
		}
	}
	guard := mater.Guard{
		Owner:    owner,
		Revision: rev,
		Trigger:  in.Batch[0].KeyDigest,
		Version:  mater.TupleDigest("ada.obligation/v1", a.parent.manifest.ProfileVersion, strconv.FormatUint(taskGen, 10), strconv.Itoa(cursor), strconv.Itoa(len(in.Batch))),
		Step:     uint64(cursor + 1),
	}
	return mater.Snapshot[obligationInput]{
		Guard: guard,
		Items: len(in.Batch),
		Bytes: len(raw),
		Input: in,
	}, true, nil
}

func (a *obligationAdapter) Commit(_ context.Context, g mater.Guard, proposal DecisionProposal) (mater.Result, error) {
	if a.parent.faults != nil && a.parent.faults.BeforeCommit != nil {
		if err := a.parent.faults.BeforeCommit(g); err != nil {
			return mater.Result{}, err
		}
	}
	res, err := a.parent.store.CommitDecisionAndSlots(g, proposal.TaskGeneration, proposal)
	if err != nil {
		return mater.Result{}, err
	}
	if a.parent.faults != nil && a.parent.faults.AfterCommitBeforeAck != nil {
		if err := a.parent.faults.AfterCommitBeforeAck(g); err != nil {
			return mater.Result{}, err
		}
	}
	return res, nil
}

func (a *obligationAdapter) Release(_ context.Context, owner mater.Owner) error {
	a.parent.mu.Lock()
	a.parent.hasOwner = false
	a.parent.mu.Unlock()
	return a.parent.store.EndOwnership(owner)
}

// MemoryReceiver is a synthetic, concurrency-safe in-memory Receiver for demos
// and crash-recovery tests. It survives sender restarts independently of Ada.
type MemoryReceiver struct {
	mu           sync.Mutex
	dedup        bool
	applied      map[string]DeliveryReceipt
	rejected     map[string]DeliveryReceipt
	pending      map[string]DeliveryReceipt
	sendCount    map[string]int
	lookupErr    error
	defaultCost  int64
	failNextSend error
}

// NewMemoryReceiver constructs a synthetic in-memory Receiver.
func NewMemoryReceiver(durableDedup bool, defaultCost int64) *MemoryReceiver {
	return &MemoryReceiver{
		dedup:       durableDedup,
		applied:     make(map[string]DeliveryReceipt),
		rejected:    make(map[string]DeliveryReceipt),
		pending:     make(map[string]DeliveryReceipt),
		sendCount:   make(map[string]int),
		defaultCost: defaultCost,
	}
}

func (r *MemoryReceiver) DurableDeduplication() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.dedup
}

func (r *MemoryReceiver) SetLookupError(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lookupErr = err
}

func (r *MemoryReceiver) SetPending(opID string, rcpt DeliveryReceipt) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.applied, opID)
	delete(r.rejected, opID)
	rcpt.OperationID = opID
	rcpt.Pending = true
	r.pending[opID] = rcpt
}

func (r *MemoryReceiver) SetApplied(opID string, rcpt DeliveryReceipt) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.pending, opID)
	delete(r.rejected, opID)
	rcpt.OperationID = opID
	rcpt.Applied = true
	r.applied[opID] = rcpt
}

func (r *MemoryReceiver) SendCount(opID string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sendCount[opID]
}

func (r *MemoryReceiver) Send(_ context.Context, slot OutboxSlot) (DeliveryReceipt, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failNextSend != nil {
		err := r.failNextSend
		r.failNextSend = nil
		return DeliveryReceipt{}, err
	}
	r.sendCount[slot.OperationID]++
	if existing, ok := r.applied[slot.OperationID]; ok && r.dedup {
		return existing, nil
	}
	cost := r.defaultCost
	if cost <= 0 || cost > slot.MaxCost {
		cost = slot.MaxCost
	}
	rcpt := DeliveryReceipt{
		OperationID: slot.OperationID,
		ReceiptRef:  "rcpt-" + slot.OperationID[:12],
		ActualCost:  cost,
		Applied:     true,
	}
	r.applied[slot.OperationID] = rcpt
	return rcpt, nil
}

func (r *MemoryReceiver) Lookup(_ context.Context, opID string) (effect.Lookup, DeliveryReceipt, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.lookupErr != nil {
		return effect.Uncertain, DeliveryReceipt{}, r.lookupErr
	}
	if rcpt, ok := r.applied[opID]; ok {
		return effect.Applied, rcpt, nil
	}
	if rcpt, ok := r.rejected[opID]; ok {
		return effect.Rejected, rcpt, nil
	}
	if rcpt, ok := r.pending[opID]; ok {
		return effect.Pending, rcpt, nil
	}
	return effect.ProvenAbsent, DeliveryReceipt{}, nil
}
