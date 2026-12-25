package ada

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/durable"
	"github.com/WillBeebe/mater/effect"
)

// Sentinel errors for durable Ada Obligation store operations.
var (
	ErrIntakeConflict        = errors.New("ada: conflicting request binding for existing request key")
	ErrOwnerBusy             = errors.New("ada: obligation store owner already active")
	ErrOwnerMismatch         = errors.New("ada: obligation store owner mismatch")
	ErrScopeMismatch         = errors.New("ada: durable store scope mismatch")
	ErrSlotNotFound          = errors.New("ada: outbox slot not found")
	ErrDuplicateSlot         = errors.New("ada: duplicate outbox slot operation ID in decision")
	ErrInvalidSlotState      = errors.New("ada: invalid outbox slot state transition")
	ErrNoPendingBridge       = errors.New("ada: no pending checkpoint bridge intent")
	ErrDurabilityQuarantined = errors.New("ada: durable store quarantined pending reconciliation")
)

// DurabilityQuarantine records an ambiguous post-rename durability failure
// whose visible disk state must be reconciled before further mutations occur.
type DurabilityQuarantine struct {
	Active    bool            `json:"active"`
	Operation string          `json:"operation,omitempty"`
	Phase     durable.Phase   `json:"phase,omitempty"`
	Outcome   durable.Outcome `json:"outcome,omitempty"`
	OpIDs     []string        `json:"opIds,omitempty"`
	Reason    string          `json:"reason,omitempty"`
}

// SlotStatus tracks the durable lifecycle of one planned external effect slot.
type SlotStatus string

const (
	SlotPlanned  SlotStatus = "planned"
	SlotSending  SlotStatus = "sending"
	SlotApplied  SlotStatus = "applied"
	SlotRejected SlotStatus = "rejected"
	SlotHeld     SlotStatus = "held"
)

// IntakeSpec carries the typed action intent bound to a durable RequestKey.
type IntakeSpec struct {
	SlotName    string `json:"slotName"`
	ActionKind  string `json:"actionKind"`
	Payload     string `json:"payload"`
	MaxCost     int64  `json:"maxCost"`
	InputDigest string `json:"inputDigest"`
}

// IntakeRecord is one durably persisted authenticated request awaiting or after planning.
type IntakeRecord struct {
	Seq       int                  `json:"seq"`
	KeyDigest string               `json:"keyDigest"`
	Key       mater.RequestKey     `json:"key"`
	Binding   mater.RequestBinding `json:"binding"`
	Spec      IntakeSpec           `json:"spec"`
	ReceiptID string               `json:"receiptId"`
}

// DecisionRecord is one committed decision step persisted atomically with its outbox slots.
type DecisionRecord struct {
	DecisionID   string            `json:"decisionId"`
	Key          mater.DecisionKey `json:"key"`
	ModelVersion string            `json:"modelVersion"`
	CursorAfter  int               `json:"cursorAfter"`
	Revision     uint64            `json:"revision"`
	OperationIDs []string          `json:"operationIds"`
}

// OutboxSlot is one stable-ID planned or executed effect slot persisted in DurableStore.
type OutboxSlot struct {
	OperationID     string             `json:"operationId"`
	DecisionID      string             `json:"decisionId"`
	SlotName        string             `json:"slotName"`
	ActionKind      string             `json:"actionKind"`
	Payload         string             `json:"payload"`
	Destination     string             `json:"destination"`
	Purpose         string             `json:"purpose"`
	InputDigest     string             `json:"inputDigest"`
	PurposeProof    mater.PurposeProof `json:"purposeProof"`
	ModelVersion    string             `json:"modelVersion"`
	Status          SlotStatus         `json:"status"`
	Attempts        int                `json:"attempts"`
	MaxCost         int64              `json:"maxCost"`
	ActualCost      int64              `json:"actualCost"`
	ReceiptRef      string             `json:"receiptRef,omitempty"`
	LastDisposition effect.Disposition `json:"lastDisposition,omitempty"`
}

// DecisionProposal is the pure reducer output committed atomically by ObligationHost.
type DecisionProposal struct {
	ModelVersion   string       `json:"modelVersion"`
	TaskGeneration uint64       `json:"taskGeneration"`
	CursorAfter    int          `json:"cursorAfter"`
	Slots          []OutboxSlot `json:"slots"`
}

type persistedObligationState struct {
	Scope          mater.Scope                `json:"scope"`
	OwnerEpoch     uint64                     `json:"ownerEpoch"`
	Revision       uint64                     `json:"revision"`
	TaskGeneration uint64                     `json:"taskGeneration"`
	Cursor         int                        `json:"cursor"`
	Budget         mater.BudgetLedgerSnapshot `json:"budget"`
	Requests       map[string]IntakeRecord    `json:"requests"`
	IntakeOrder    []string                   `json:"intakeOrder"`
	Decisions      map[string]DecisionRecord  `json:"decisions"`
	Outbox         map[string]OutboxSlot      `json:"outbox"`
	OutboxOrder    []string                   `json:"outboxOrder"`
	CheckpointHead string                     `json:"checkpointHead"`
	PendingBridge  *mater.CheckpointExtension `json:"pendingBridge,omitempty"`
}

// DurableStore is a pure-Go, concurrency-safe durable store for Ada's Obligation
// host. When dir is non-empty, every state transition persists atomically via
// mater/durable.Replacer (temp-file write + fsync + close + rename + dir fsync)
// with phase-aware rollback and post-rename durability quarantine.
type DurableStore struct {
	mu         sync.Mutex
	dir        string
	replacer   *durable.Replacer
	active     bool
	owner      mater.Owner
	budget     *mater.BudgetLedger
	state      persistedObligationState
	quarantine DurabilityQuarantine
}

const obligationStateFile = "obligation_state.json"

// OpenDurableStore opens an existing DurableStore at dir (or initializes a new
// one in memory when dir == "") bound strictly to scope and totalBudget.
func OpenDurableStore(dir string, scope mater.Scope, totalBudget int64) (*DurableStore, error) {
	if err := scope.Validate(); err != nil {
		return nil, err
	}
	if scope.Kind != mater.Obligation {
		return nil, errors.New("ada: DurableStore requires mater.Obligation scope")
	}
	if totalBudget < 0 {
		return nil, mater.ErrInvalidBudget
	}

	freshLedger, err := mater.NewBudgetLedger(totalBudget)
	if err != nil {
		return nil, err
	}

	s := &DurableStore{
		dir:    strings.TrimSpace(dir),
		budget: freshLedger,
		state: persistedObligationState{
			Scope:          scope,
			TaskGeneration: 1,
			Budget:         freshLedger.Snapshot(),
			Requests:       make(map[string]IntakeRecord),
			Decisions:      make(map[string]DecisionRecord),
			Outbox:         make(map[string]OutboxSlot),
			CheckpointHead: "head-0",
		},
	}

	if s.dir != "" {
		if err := os.MkdirAll(s.dir, 0o755); err != nil {
			return nil, fmt.Errorf("ada: mkdir state dir: %w", err)
		}
		loaded, found, err := loadPersistedObligationState(s.dir, scope, totalBudget, s.budget)
		if err != nil {
			return nil, err
		}
		if found {
			s.state = loaded
		}
	}

	return s, nil
}

func loadPersistedObligationState(dir string, scope mater.Scope, totalBudget int64, dstBudget *mater.BudgetLedger) (persistedObligationState, bool, error) {
	path := filepath.Join(dir, obligationStateFile)
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return persistedObligationState{}, false, nil
		}
		return persistedObligationState{}, false, fmt.Errorf("ada: read durable store: %w", err)
	}
	var loaded persistedObligationState
	if err := json.Unmarshal(raw, &loaded); err != nil {
		return persistedObligationState{}, false, fmt.Errorf("ada: decode durable store: %w", err)
	}
	if loaded.Scope != scope {
		return persistedObligationState{}, false, fmt.Errorf("%w: disk=%+v want=%+v", ErrScopeMismatch, loaded.Scope, scope)
	}
	if loaded.Budget.Total != totalBudget {
		return persistedObligationState{}, false, fmt.Errorf("%w: disk total=%d configured=%d", mater.ErrInvalidBudget, loaded.Budget.Total, totalBudget)
	}
	// Validate budget invariants on a scratch ledger first so invalid disk state
	// never corrupts dstBudget.
	checkLedger, err := mater.NewBudgetLedger(totalBudget)
	if err != nil {
		return persistedObligationState{}, false, fmt.Errorf("ada: restore budget ledger: %w", err)
	}
	if err := checkLedger.Restore(loaded.Budget); err != nil {
		return persistedObligationState{}, false, fmt.Errorf("ada: restore budget ledger: %w", err)
	}
	if err := dstBudget.Restore(loaded.Budget); err != nil {
		return persistedObligationState{}, false, fmt.Errorf("ada: restore budget ledger: %w", err)
	}
	if loaded.Requests == nil {
		loaded.Requests = make(map[string]IntakeRecord)
	}
	if loaded.Decisions == nil {
		loaded.Decisions = make(map[string]DecisionRecord)
	}
	if loaded.Outbox == nil {
		loaded.Outbox = make(map[string]OutboxSlot)
	}
	loaded.Budget = dstBudget.Snapshot()
	return loaded, true, nil
}

func cloneCheckpointExt(ext *mater.CheckpointExtension) *mater.CheckpointExtension {
	if ext == nil {
		return nil
	}
	cp := *ext
	return &cp
}

func (s *DurableStore) setReplacer(r *durable.Replacer) {
	s.mu.Lock()
	s.replacer = r
	s.mu.Unlock()
}

func (s *DurableStore) checkNotQuarantinedLocked() error {
	if !s.quarantine.Active {
		return nil
	}
	if len(s.quarantine.OpIDs) > 0 {
		return fmt.Errorf("%w: %s (%s) ops=%v", ErrDurabilityQuarantined, s.quarantine.Operation, s.quarantine.Phase, s.quarantine.OpIDs)
	}
	return fmt.Errorf("%w: %s (%s)", ErrDurabilityQuarantined, s.quarantine.Operation, s.quarantine.Phase)
}

func (s *DurableStore) enterQuarantineLocked(operation string, phase durable.Phase, outcome durable.Outcome, err error, opIDs ...string) {
	seen := make(map[string]struct{}, len(opIDs))
	cleaned := make([]string, 0, len(opIDs))
	for _, id := range opIDs {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			cleaned = append(cleaned, id)
		}
	}
	slices.Sort(cleaned)
	s.quarantine = DurabilityQuarantine{
		Active:    true,
		Operation: operation,
		Phase:     phase,
		Outcome:   outcome,
		OpIDs:     cleaned,
		Reason:    err.Error(),
	}
}

// Quarantine reports whether the store is quarantined following an ambiguous
// post-rename durability failure and returns a snapshot of the quarantine details.
func (s *DurableStore) Quarantine() (DurabilityQuarantine, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.quarantine.Active {
		return DurabilityQuarantine{}, false
	}
	cp := s.quarantine
	cp.OpIDs = slices.Clone(s.quarantine.OpIDs)
	return cp, true
}

// ReconcileDurability confirms parent directory durability via SyncDir,
// reloads and validates the authoritative on-disk obligation_state.json and
// BudgetLedger, synchronizes in-memory state with disk, and clears quarantine.
// If directory sync or disk validation fails, quarantine remains active.
func (s *DurableStore) ReconcileDurability() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.quarantine.Active {
		return nil
	}
	if s.dir == "" {
		s.quarantine = DurabilityQuarantine{}
		return nil
	}
	if err := s.replacer.SyncDir(s.dir); err != nil {
		return fmt.Errorf("ada: reconcile dir sync: %w: %w", durable.ErrDurabilityUnknown, err)
	}
	loaded, found, err := loadPersistedObligationState(s.dir, s.state.Scope, s.budget.Total(), s.budget)
	if err != nil {
		return fmt.Errorf("ada: reconcile state reload: %w", err)
	}
	if !found {
		return fmt.Errorf("ada: reconcile state reload: %w: %w", durable.ErrDurabilityUnknown, os.ErrNotExist)
	}
	s.state = loaded
	if s.active && s.owner.Epoch != s.state.OwnerEpoch {
		s.active = false
		s.owner = mater.Owner{}
	}
	s.quarantine = DurabilityQuarantine{}
	return nil
}

func (s *DurableStore) persistLocked(operation string, opIDs ...string) (durable.Outcome, error) {
	if s.dir == "" {
		return durable.OutcomeDurable, nil
	}
	raw, err := json.MarshalIndent(s.state, "", "  ")
	if err != nil {
		return durable.OutcomeNotReplaced, fmt.Errorf("ada: encode durable store: %w: %w", durable.ErrNotReplaced, err)
	}
	raw = append(raw, '\n')
	final := filepath.Join(s.dir, obligationStateFile)
	res, err := s.replacer.ReplaceFile(final, raw, durable.Options{
		TempPattern: fmt.Sprintf(".tmp-%s-*", obligationStateFile),
		Perm:        0o600,
	})
	if err == nil {
		return durable.OutcomeDurable, nil
	}
	if res.Outcome == durable.OutcomeNotReplaced || durable.IsNotReplaced(err) {
		return durable.OutcomeNotReplaced, fmt.Errorf("ada: persist %s: %w", operation, err)
	}
	outcome := res.Outcome
	if outcome == "" {
		if classified, ok := durable.ClassifyError(err); ok {
			outcome = classified
		} else {
			outcome = durable.OutcomeDurabilityUnknown
		}
	}
	s.enterQuarantineLocked(operation, res.Phase, outcome, err, opIDs...)
	return outcome, fmt.Errorf("ada: persist %s: %w", operation, err)
}

// Budget exposes the synchronized mater.BudgetLedger for inspection.
func (s *DurableStore) Budget() *mater.BudgetLedger { return s.budget }

// Fence returns the current authoritative (OwnerEpoch, Revision, TaskGeneration) fence.
func (s *DurableStore) Fence() mater.Fence {
	s.mu.Lock()
	defer s.mu.Unlock()
	return mater.Fence{
		OwnerEpoch:     s.state.OwnerEpoch,
		Revision:       s.state.Revision,
		TaskGeneration: s.state.TaskGeneration,
	}
}

// SetTaskGeneration updates the authoritative task lease generation and persists it.
func (s *DurableStore) SetTaskGeneration(gen uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkNotQuarantinedLocked(); err != nil {
		return err
	}
	prev := s.state.TaskGeneration
	s.state.TaskGeneration = gen
	if outcome, err := s.persistLocked("SetTaskGeneration"); err != nil {
		if outcome == durable.OutcomeNotReplaced {
			s.state.TaskGeneration = prev
		}
		return err
	}
	return nil
}

// Intake checks RequestKey + RequestBinding using mater.CheckRequestReplay,
// deduplicating identical replays and failing closed on conflicting bindings.
func (s *DurableStore) Intake(key mater.RequestKey, binding mater.RequestBinding, spec IntakeSpec) (mater.RequestReplayVerdict, IntakeRecord, error) {
	if err := key.Validate(); err != nil {
		return mater.ReplayConflict, IntakeRecord{}, err
	}
	if err := binding.Validate(); err != nil {
		return mater.ReplayConflict, IntakeRecord{}, err
	}
	if strings.TrimSpace(spec.SlotName) == "" || strings.TrimSpace(spec.ActionKind) == "" || spec.MaxCost <= 0 {
		return mater.ReplayConflict, IntakeRecord{}, errors.New("ada: invalid intake spec")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkNotQuarantinedLocked(); err != nil {
		return mater.ReplayConflict, IntakeRecord{}, err
	}
	if key.Scope != s.state.Scope {
		return mater.ReplayConflict, IntakeRecord{}, ErrScopeMismatch
	}
	kd := key.Digest()
	var existingPtr *mater.RequestBinding
	existingRec, found := s.state.Requests[kd]
	if found {
		b := existingRec.Binding
		existingPtr = &b
	}
	verdict := mater.CheckRequestReplay(existingPtr, binding)
	switch verdict {
	case mater.ReplayIdentical:
		return mater.ReplayIdentical, existingRec, nil
	case mater.ReplayConflict:
		return mater.ReplayConflict, IntakeRecord{}, ErrIntakeConflict
	}

	if strings.TrimSpace(spec.InputDigest) == "" {
		spec.InputDigest = binding.Digest()
	}
	rec := IntakeRecord{
		Seq:       len(s.state.IntakeOrder),
		KeyDigest: kd,
		Key:       key,
		Binding:   binding,
		Spec:      spec,
		ReceiptID: mater.TupleDigest("ada.intake/v1", kd, binding.Digest()),
	}
	s.state.Requests[kd] = rec
	s.state.IntakeOrder = append(s.state.IntakeOrder, kd)
	if outcome, err := s.persistLocked("Intake"); err != nil {
		if outcome == durable.OutcomeNotReplaced {
			delete(s.state.Requests, kd)
			s.state.IntakeOrder = s.state.IntakeOrder[:len(s.state.IntakeOrder)-1]
		}
		return mater.ReplayConflict, IntakeRecord{}, err
	}
	return mater.ReplayNew, rec, nil
}

// BeginOwnership acquires exclusive writer custody and advances OwnerEpoch durably.
func (s *DurableStore) BeginOwnership(scope mater.Scope) (mater.Owner, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkNotQuarantinedLocked(); err != nil {
		return mater.Owner{}, err
	}
	if scope != s.state.Scope {
		return mater.Owner{}, ErrScopeMismatch
	}
	if s.active {
		return mater.Owner{}, ErrOwnerBusy
	}
	s.state.OwnerEpoch++
	if outcome, err := s.persistLocked("BeginOwnership"); err != nil {
		if outcome == durable.OutcomeNotReplaced {
			s.state.OwnerEpoch--
		}
		return mater.Owner{}, err
	}
	s.active = true
	s.owner = mater.Owner{Scope: scope, Epoch: s.state.OwnerEpoch}
	return s.owner, nil
}

// EndOwnership checkpoints state and surrenders writer custody.
// It checks ownership first; if the owner matches while the store is already
// quarantined (or when its own persist hits OutcomeDurabilityUnknown), custody
// is released in memory while still returning the durability error and keeping
// quarantine enforced until ReconcileDurability succeeds. On pre-rename
// OutcomeNotReplaced, active ownership is preserved for retry.
func (s *DurableStore) EndOwnership(owner mater.Owner) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active || s.owner != owner {
		return ErrOwnerMismatch
	}
	if err := s.checkNotQuarantinedLocked(); err != nil {
		s.active = false
		s.owner = mater.Owner{}
		return err
	}
	if outcome, err := s.persistLocked("EndOwnership"); err != nil {
		if outcome != durable.OutcomeNotReplaced {
			s.active = false
			s.owner = mater.Owner{}
		}
		return err
	}
	s.active = false
	s.owner = mater.Owner{}
	return nil
}

// ReadPendingBatch returns up to maxItems unread intake records without advancing Cursor.
func (s *DurableStore) ReadPendingBatch(owner mater.Owner, maxItems int) ([]IntakeRecord, uint64, uint64, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkNotQuarantinedLocked(); err != nil {
		return nil, 0, 0, 0, err
	}
	if !s.active || s.owner != owner {
		return nil, 0, 0, 0, ErrOwnerMismatch
	}
	if s.state.Cursor >= len(s.state.IntakeOrder) {
		return nil, s.state.Revision, s.state.TaskGeneration, s.state.Cursor, nil
	}
	end := min(len(s.state.IntakeOrder), s.state.Cursor+maxItems)
	batch := make([]IntakeRecord, 0, end-s.state.Cursor)
	for _, kd := range s.state.IntakeOrder[s.state.Cursor:end] {
		batch = append(batch, s.state.Requests[kd])
	}
	return batch, s.state.Revision, s.state.TaskGeneration, s.state.Cursor, nil
}

// CommitDecisionAndSlots atomically checks the fence, commits the DecisionRecord,
// creates ordered OutboxSlot entries, and advances Cursor and Revision together.
func (s *DurableStore) CommitDecisionAndSlots(guard mater.Guard, taskGen uint64, proposal DecisionProposal) (mater.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkNotQuarantinedLocked(); err != nil {
		return mater.Result{}, err
	}
	if !s.active {
		return mater.Result{Status: mater.Stale}, nil
	}
	expectedFence := mater.Fence{
		OwnerEpoch:     s.owner.Epoch,
		Revision:       s.state.Revision,
		TaskGeneration: s.state.TaskGeneration,
	}
	if err := mater.ValidateFence(expectedFence, mater.FenceFromGuard(guard, taskGen)); err != nil {
		return mater.Result{Status: mater.Stale}, nil
	}
	dk := mater.DecisionKeyFromGuard(guard)
	if err := dk.Validate(); err != nil {
		return mater.Result{}, err
	}
	decID := dk.Digest()
	if _, exists := s.state.Decisions[decID]; exists {
		return mater.Result{
			Status: mater.AlreadyApplied,
			More:   s.state.Cursor < len(s.state.IntakeOrder),
		}, nil
	}

	// Pre-validate all slots before mutating any state: fail closed on empty
	// or colliding OperationIDs so acknowledged intake items can never drop silently.
	opIDs := make([]string, 0, len(proposal.Slots))
	prepared := make([]OutboxSlot, 0, len(proposal.Slots))
	seenInDecision := make(map[string]struct{}, len(proposal.Slots))
	for _, slot := range proposal.Slots {
		opID := mater.OperationID(decID, slot.SlotName)
		if opID == "" {
			return mater.Result{}, errors.New("ada: invalid empty operation ID")
		}
		if _, dup := seenInDecision[opID]; dup {
			return mater.Result{}, fmt.Errorf("%w: %s (slot=%q)", ErrDuplicateSlot, opID, slot.SlotName)
		}
		if _, exists := s.state.Outbox[opID]; exists {
			return mater.Result{}, fmt.Errorf("%w: %s already exists in outbox", ErrDuplicateSlot, opID)
		}
		seenInDecision[opID] = struct{}{}
		slot.OperationID = opID
		slot.DecisionID = decID
		if slot.Status == "" {
			slot.Status = SlotPlanned
		}
		prepared = append(prepared, slot)
		opIDs = append(opIDs, opID)
	}

	// Snapshot prior state for clean rollback on persistence failure.
	prevCursor := s.state.Cursor
	prevRev := s.state.Revision
	prevOutboxLen := len(s.state.OutboxOrder)

	for _, slot := range prepared {
		s.state.Outbox[slot.OperationID] = slot
		s.state.OutboxOrder = append(s.state.OutboxOrder, slot.OperationID)
	}
	rec := DecisionRecord{
		DecisionID:   decID,
		Key:          dk,
		ModelVersion: proposal.ModelVersion,
		CursorAfter:  proposal.CursorAfter,
		Revision:     s.state.Revision + 1,
		OperationIDs: opIDs,
	}
	s.state.Decisions[decID] = rec
	if proposal.CursorAfter > s.state.Cursor {
		s.state.Cursor = proposal.CursorAfter
	}
	s.state.Revision++

	if outcome, err := s.persistLocked("CommitDecisionAndSlots", opIDs...); err != nil {
		if outcome == durable.OutcomeNotReplaced {
			delete(s.state.Decisions, decID)
			for _, opID := range opIDs {
				delete(s.state.Outbox, opID)
			}
			s.state.OutboxOrder = s.state.OutboxOrder[:prevOutboxLen]
			s.state.Cursor = prevCursor
			s.state.Revision = prevRev
		}
		return mater.Result{}, err
	}
	return mater.Result{
		Status: mater.Applied,
		More:   s.state.Cursor < len(s.state.IntakeOrder),
	}, nil
}

// MarkSlotSending checks the execution fence, reserves the slot ceiling in
// BudgetLedger, transitions Status -> SlotSending, and persists durably BEFORE I/O.
func (s *DurableStore) MarkSlotSending(opID string, expectedFence mater.Fence) (OutboxSlot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkNotQuarantinedLocked(); err != nil {
		return OutboxSlot{}, err
	}
	actualFence := mater.Fence{
		OwnerEpoch:     s.state.OwnerEpoch,
		Revision:       s.state.Revision,
		TaskGeneration: s.state.TaskGeneration,
	}
	if err := mater.ValidateFence(actualFence, expectedFence); err != nil {
		return OutboxSlot{}, err
	}
	slot, ok := s.state.Outbox[opID]
	if !ok {
		return OutboxSlot{}, ErrSlotNotFound
	}
	if slot.Status != SlotPlanned {
		return OutboxSlot{}, fmt.Errorf("%w: slot %s is %s", ErrInvalidSlotState, opID, slot.Status)
	}
	prevSnap := s.budget.Snapshot()
	if err := s.budget.Reserve(opID, slot.MaxCost); err != nil {
		return OutboxSlot{}, err
	}
	prev := slot
	slot.Status = SlotSending
	slot.Attempts++
	s.state.Outbox[opID] = slot
	s.state.Budget = s.budget.Snapshot()
	if outcome, err := s.persistLocked("MarkSlotSending", opID); err != nil {
		if outcome == durable.OutcomeNotReplaced {
			_ = s.budget.Restore(prevSnap)
			s.state.Budget = prevSnap
			s.state.Outbox[opID] = prev
		}
		return OutboxSlot{}, err
	}
	return slot, nil
}

// IncrementSendingAttempt records an authorized RetrySame attempt on an already
// held SlotSending operation without altering its OperationID or reservation.
func (s *DurableStore) IncrementSendingAttempt(opID string, expectedFence mater.Fence) (OutboxSlot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkNotQuarantinedLocked(); err != nil {
		return OutboxSlot{}, err
	}
	actualFence := mater.Fence{
		OwnerEpoch:     s.state.OwnerEpoch,
		Revision:       s.state.Revision,
		TaskGeneration: s.state.TaskGeneration,
	}
	if err := mater.ValidateFence(actualFence, expectedFence); err != nil {
		return OutboxSlot{}, err
	}
	slot, ok := s.state.Outbox[opID]
	if !ok {
		return OutboxSlot{}, ErrSlotNotFound
	}
	if slot.Status != SlotSending {
		return OutboxSlot{}, fmt.Errorf("%w: slot %s is %s", ErrInvalidSlotState, opID, slot.Status)
	}
	prev := slot
	slot.Attempts++
	slot.LastDisposition = effect.RetrySame
	s.state.Outbox[opID] = slot
	if outcome, err := s.persistLocked("IncrementSendingAttempt", opID); err != nil {
		if outcome == durable.OutcomeNotReplaced {
			s.state.Outbox[opID] = prev
		}
		return OutboxSlot{}, err
	}
	return slot, nil
}

// SettleSlot finalizes an open SlotSending operation (Applied or Rejected),
// settles actualCost in BudgetLedger, and persists atomically (rolling back
// both state and BudgetLedger ONLY on pre-rename persistence failure; post-rename
// durability-unknown leaves visible state intact and quarantines opID).
func (s *DurableStore) SettleSlot(opID string, status SlotStatus, actualCost int64, receiptRef string, disp effect.Disposition) (OutboxSlot, error) {
	if status != SlotApplied && status != SlotRejected {
		return OutboxSlot{}, fmt.Errorf("%w: cannot settle to %s", ErrInvalidSlotState, status)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkNotQuarantinedLocked(); err != nil {
		return OutboxSlot{}, err
	}
	slot, ok := s.state.Outbox[opID]
	if !ok {
		return OutboxSlot{}, ErrSlotNotFound
	}
	if slot.Status == SlotApplied || slot.Status == SlotRejected {
		return slot, nil
	}
	prevSlot := slot
	prevSnap := s.budget.Snapshot()
	if err := s.budget.Settle(opID, actualCost); err != nil {
		return OutboxSlot{}, err
	}
	slot.Status = status
	slot.ActualCost = actualCost
	slot.ReceiptRef = receiptRef
	slot.LastDisposition = disp
	s.state.Outbox[opID] = slot
	s.state.Budget = s.budget.Snapshot()
	if outcome, err := s.persistLocked("SettleSlot", opID); err != nil {
		if outcome == durable.OutcomeNotReplaced {
			s.state.Outbox[opID] = prevSlot
			_ = s.budget.Restore(prevSnap)
			s.state.Budget = prevSnap
		}
		return OutboxSlot{}, err
	}
	return slot, nil
}

// HoldSlot marks an open SlotSending operation as SlotHeld. When releaseUnused
// is true (only valid for ProvenAbsent with closed gate), it releases the held
// reservation back to Available; otherwise it preserves the hold conservatively.
// Rolls back state and BudgetLedger ONLY on pre-rename persistence failure;
// post-rename durability-unknown leaves visible state intact and quarantines opID.
func (s *DurableStore) HoldSlot(opID string, releaseUnused bool, disp effect.Disposition) (OutboxSlot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkNotQuarantinedLocked(); err != nil {
		return OutboxSlot{}, err
	}
	slot, ok := s.state.Outbox[opID]
	if !ok {
		return OutboxSlot{}, ErrSlotNotFound
	}
	prevSlot := slot
	prevSnap := s.budget.Snapshot()
	if releaseUnused {
		if _, held := prevSnap.Holds[opID]; held {
			if err := s.budget.Release(opID); err != nil {
				return OutboxSlot{}, err
			}
		}
	}
	slot.Status = SlotHeld
	slot.LastDisposition = disp
	s.state.Outbox[opID] = slot
	s.state.Budget = s.budget.Snapshot()
	if outcome, err := s.persistLocked("HoldSlot", opID); err != nil {
		if outcome == durable.OutcomeNotReplaced {
			s.state.Outbox[opID] = prevSlot
			_ = s.budget.Restore(prevSnap)
			s.state.Budget = prevSnap
		}
		return OutboxSlot{}, err
	}
	return slot, nil
}

// ObserveSlot records an effect.Observe reconciliation pass on a SlotSending
// operation while preserving SlotSending and its budget hold intact.
func (s *DurableStore) ObserveSlot(opID string) (OutboxSlot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkNotQuarantinedLocked(); err != nil {
		return OutboxSlot{}, err
	}
	slot, ok := s.state.Outbox[opID]
	if !ok {
		return OutboxSlot{}, ErrSlotNotFound
	}
	prevSlot := slot
	slot.LastDisposition = effect.Observe
	s.state.Outbox[opID] = slot
	if outcome, err := s.persistLocked("ObserveSlot", opID); err != nil {
		if outcome == durable.OutcomeNotReplaced {
			s.state.Outbox[opID] = prevSlot
		}
		return OutboxSlot{}, err
	}
	return slot, nil
}

// StageCheckpointBridge persists a durable cross-store intent before bridging
// to an external store so interruption can verify and repair the checkpoint.
func (s *DurableStore) StageCheckpointBridge(intentID, nextHead string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkNotQuarantinedLocked(); err != nil {
		return err
	}
	prevBridge := cloneCheckpointExt(s.state.PendingBridge)
	ext := mater.CheckpointExtension{
		IntentID:     intentID,
		ExpectedHead: s.state.CheckpointHead,
		NextHead:     nextHead,
	}
	s.state.PendingBridge = &ext
	if outcome, err := s.persistLocked("StageCheckpointBridge"); err != nil {
		if outcome == durable.OutcomeNotReplaced {
			s.state.PendingBridge = prevBridge
		}
		return err
	}
	return nil
}

// RepairCheckpoint verifies an interrupted bridge extension with
// mater.VerifyCheckpointRepair before advancing CheckpointHead.
func (s *DurableStore) RepairCheckpoint(actualHead, observedIntentID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkNotQuarantinedLocked(); err != nil {
		return err
	}
	if s.state.PendingBridge == nil {
		return ErrNoPendingBridge
	}
	ext := *s.state.PendingBridge
	ext.ActualHead = actualHead
	ext.ObservedIntentID = observedIntentID
	if err := mater.VerifyCheckpointRepair(ext); err != nil {
		return err
	}
	prevHead := s.state.CheckpointHead
	prevBridge := cloneCheckpointExt(s.state.PendingBridge)
	s.state.CheckpointHead = ext.NextHead
	s.state.PendingBridge = nil
	if outcome, err := s.persistLocked("RepairCheckpoint"); err != nil {
		if outcome == durable.OutcomeNotReplaced {
			s.state.CheckpointHead = prevHead
			s.state.PendingBridge = prevBridge
		}
		return err
	}
	return nil
}

// CheckpointHead returns the currently persisted checkpoint head.
func (s *DurableStore) CheckpointHead() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.CheckpointHead
}

// Slots returns an ordered copy of all OutboxSlot entries.
func (s *DurableStore) Slots() []OutboxSlot {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]OutboxSlot, 0, len(s.state.OutboxOrder))
	for _, id := range s.state.OutboxOrder {
		if slot, ok := s.state.Outbox[id]; ok {
			out = append(out, slot)
		}
	}
	return out
}

// Decisions returns a copy of all committed DecisionRecords.
func (s *DurableStore) Decisions() map[string]DecisionRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]DecisionRecord, len(s.state.Decisions))
	maps.Copy(out, s.state.Decisions)
	for k, v := range out {
		v.OperationIDs = slices.Clone(v.OperationIDs)
		out[k] = v
	}
	return out
}

// Requests returns an ordered copy of all persisted IntakeRecords.
func (s *DurableStore) Requests() []IntakeRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]IntakeRecord, 0, len(s.state.IntakeOrder))
	for _, kd := range s.state.IntakeOrder {
		if rec, ok := s.state.Requests[kd]; ok {
			out = append(out, rec)
		}
	}
	return out
}
