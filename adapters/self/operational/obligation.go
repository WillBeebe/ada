package operational

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater"
)

// DurableStoreReader is the strictly read-only inspection surface satisfied by
// *ada.DurableStore.
type DurableStoreReader interface {
	Fence() mater.Fence
	Budget() *mater.BudgetLedger
	Quarantine() (ada.DurabilityQuarantine, bool)
	CheckpointHead() string
	Slots() []ada.OutboxSlot
	Decisions() map[string]ada.DecisionRecord
	Requests() []ada.IntakeRecord
}

// ObligationHostReader is the strictly read-only inspection surface satisfied by
// *ada.ObligationHost.
type ObligationHostReader interface {
	Store() *ada.DurableStore
	ActiveGrants() []string
	ModelVersion() string
}

// ObligationReaderConfig binds host-authenticated audience isolation and
// identity metadata for reading a DurableStore or ObligationHost.
type ObligationReaderConfig struct {
	Audience         self.Audience
	AudienceIsolated bool
	IncarnationID    string
	ConfigRef        self.ConfigRef
	BudgetUnit       string
}

// ObligationStoreSnapshot is a pure value snapshot of an obligation store for
// callers that supply pre-captured read-only data without a live store handle.
type ObligationStoreSnapshot struct {
	Subject          self.Subject
	Audience         self.Audience
	AudienceIsolated bool
	IncarnationID    string
	ConfigRef        self.ConfigRef
	Fence            mater.Fence
	CheckpointHead   string
	Budget           mater.BudgetLedgerSnapshot
	BudgetUnit       string
	Quarantine       ada.DurabilityQuarantine
	Slots            []ada.OutboxSlot
	Decisions        map[string]ada.DecisionRecord
	Requests         []ada.IntakeRecord
	ObservedAt       time.Time
}

// ObligationAdapter provides strictly read-only Sui operational projections
// over an ada.DurableStore, ada.ObligationHost, or ObligationStoreSnapshot.
type ObligationAdapter struct {
	store DurableStoreReader
	host  ObligationHostReader
	snap  *ObligationStoreSnapshot
	cfg   ObligationReaderConfig
}

// NewObligationAdapterFromStore constructs a read-only adapter over store.
func NewObligationAdapterFromStore(store *ada.DurableStore, cfg ObligationReaderConfig) (*ObligationAdapter, error) {
	if store == nil {
		return nil, self.NewError(self.DiagUnavailable, "durable store is nil", self.ErrUnavailable)
	}
	if err := validateObligationConfig(cfg); err != nil {
		return nil, err
	}
	return &ObligationAdapter{store: store, cfg: cfg}, nil
}

// NewObligationAdapterFromHost constructs a read-only adapter over host.
func NewObligationAdapterFromHost(host *ada.ObligationHost, cfg ObligationReaderConfig) (*ObligationAdapter, error) {
	if host == nil || host.Store() == nil {
		return nil, self.NewError(self.DiagUnavailable, "obligation host or store is nil", self.ErrUnavailable)
	}
	if err := validateObligationConfig(cfg); err != nil {
		return nil, err
	}
	return &ObligationAdapter{store: host.Store(), host: host, cfg: cfg}, nil
}

// NewObligationAdapterFromSnapshot constructs a read-only adapter over a static
// ObligationStoreSnapshot.
func NewObligationAdapterFromSnapshot(snap ObligationStoreSnapshot) (*ObligationAdapter, error) {
	cfg := ObligationReaderConfig{
		Audience:         snap.Audience,
		AudienceIsolated: snap.AudienceIsolated,
		IncarnationID:    snap.IncarnationID,
		ConfigRef:        snap.ConfigRef,
		BudgetUnit:       snap.BudgetUnit,
	}
	if err := cfg.Audience.Validate(); err != nil {
		return nil, err
	}
	if !snap.Subject.Equal(snap.Audience.SubjectID()) {
		return nil, self.NewNotVisibleError()
	}
	if err := validateObligationConfig(cfg); err != nil {
		return nil, err
	}
	cp := snap
	cp.Slots = slices.Clone(snap.Slots)
	cp.Decisions = maps.Clone(snap.Decisions)
	cp.Requests = slices.Clone(snap.Requests)
	cp.Quarantine.OpIDs = slices.Clone(snap.Quarantine.OpIDs)
	cp.Budget.Holds = maps.Clone(snap.Budget.Holds)
	cp.Budget.Settled = maps.Clone(snap.Budget.Settled)
	cp.Budget.SettledOrder = slices.Clone(snap.Budget.SettledOrder)
	return &ObligationAdapter{snap: &cp, cfg: cfg}, nil
}

func validateObligationConfig(cfg ObligationReaderConfig) error {
	if err := cfg.Audience.Validate(); err != nil {
		return err
	}
	if err := cfg.ConfigRef.Validate(); err != nil {
		return err
	}
	if cfg.IncarnationID == "" {
		return self.NewError(self.DiagUnknown, "incarnationId is required", self.ErrInvalid)
	}
	return nil
}

// ReadOperationalSnapshot returns an as-of OperationalSnapshot, four-state
// metrics, and pending operator/decision IDs without mutating store state.
func (a *ObligationAdapter) ReadOperationalSnapshot(ctx context.Context, now time.Time) (self.OperationalSnapshot, []self.ObservedMetric, []string, error) {
	if err := ctx.Err(); err != nil {
		return self.OperationalSnapshot{}, nil, nil, err
	}
	if a == nil || !a.cfg.AudienceIsolated {
		return self.OperationalSnapshot{}, nil, nil, self.NewNotVisibleError()
	}
	snap, err := a.captureSnapshot(now)
	if err != nil {
		return self.OperationalSnapshot{}, nil, nil, err
	}
	scopeIdx, err := validateObligationSnapshotScope(snap, a.cfg.Audience)
	if err != nil {
		return self.OperationalSnapshot{}, nil, nil, err
	}
	cov := sourceHealthFromSnapshot(snap)

	var unresolved []string
	var sendingCount, heldCount, plannedCount int64
	sortedSlots := slices.Clone(snap.Slots)
	sort.Slice(sortedSlots, func(i, j int) bool { return sortedSlots[i].OperationID < sortedSlots[j].OperationID })
	for _, sl := range sortedSlots {
		if !scopeIdx.visible[sl.OperationID] {
			continue
		}
		switch sl.Status {
		case ada.SlotSending:
			sendingCount++
			unresolved = append(unresolved, sl.OperationID)
		case ada.SlotHeld:
			heldCount++
			unresolved = append(unresolved, sl.OperationID)
		case ada.SlotPlanned:
			plannedCount++
		}
	}
	if snap.Quarantine.Active {
		for _, id := range snap.Quarantine.OpIDs {
			unresolved = append(unresolved, id)
		}
	}
	unresolved = dedupSorted(unresolved)

	pending := pendingDecisionIDs(snap, a.cfg.Audience, scopeIdx)

	obsAt := snap.ObservedAt.UTC()
	unresolvedState := self.ObsZero
	if len(unresolved) > 0 {
		unresolvedState = self.ObsObserved
	}
	unresolvedMetric := self.ObservedMetric{
		Key:        "obligation.unresolved_operations",
		State:      unresolvedState,
		Value:      &self.Decimal{Value: int64(len(unresolved)), Scale: 0, Unit: "ops"},
		ObservedAt: &obsAt,
	}
	plannedState := self.ObsZero
	if plannedCount > 0 {
		plannedState = self.ObsObserved
	}
	plannedMetric := self.ObservedMetric{
		Key:        "obligation.planned_slots",
		State:      plannedState,
		Value:      &self.Decimal{Value: plannedCount, Scale: 0, Unit: "slots"},
		ObservedAt: &obsAt,
	}
	avail := snap.Budget.Total - snap.Budget.Held - snap.Budget.Spent
	unit := budgetUnit(a.cfg.BudgetUnit)
	budgetState := self.ObsZero
	if avail != 0 {
		budgetState = self.ObsObserved
	}
	budgetMetric := self.ObservedMetric{
		Key:        "obligation.budget_available",
		State:      budgetState,
		Value:      &self.Decimal{Value: avail, Scale: 0, Unit: unit},
		ObservedAt: &obsAt,
	}

	opSnap := self.OperationalSnapshot{
		Schema:         self.SchemaVersion,
		Subject:        a.cfg.Audience.SubjectID(),
		IncarnationID:  a.cfg.IncarnationID,
		ConfigRef:      a.cfg.ConfigRef,
		SourceHealth:   cov,
		UnresolvedRefs: unresolved,
		ObservedAt:     obsAt,
	}
	if err := opSnap.Validate(); err != nil {
		return self.OperationalSnapshot{}, nil, nil, err
	}
	return opSnap, []self.ObservedMetric{budgetMetric, plannedMetric, unresolvedMetric}, pending, nil
}

// ReadSourceHealth reports coverage status for the obligation store.
func (a *ObligationAdapter) ReadSourceHealth(ctx context.Context) ([]self.SourceCoverage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if a == nil || !a.cfg.AudienceIsolated {
		return unavailableObligationCoverage("audience isolation unavailable"), nil
	}
	snap, err := a.captureSnapshot(time.Now().UTC())
	if err != nil {
		return nil, err
	}
	if _, err := validateObligationSnapshotScope(snap, a.cfg.Audience); err != nil {
		return unavailableObligationCoverage("unavailable"), err
	}
	return sourceHealthFromSnapshot(snap), nil
}

func unavailableObligationCoverage(reason string) []self.SourceCoverage {
	return []self.SourceCoverage{{
		SourceID:   "ada-obligation-store",
		Facet:      self.FacetOperations,
		Required:   true,
		Status:     self.CoverageUnavailable,
		Reason:     reason,
		Diagnostic: self.DiagUnavailable,
	}}
}

func sourceHealthFromSnapshot(snap ObligationStoreSnapshot) []self.SourceCoverage {
	if snap.Quarantine.Active {
		return []self.SourceCoverage{{
			SourceID:   "ada-obligation-store",
			Facet:      self.FacetOperations,
			Required:   true,
			Status:     self.CoverageConflict,
			Reason:     fmt.Sprintf("durability quarantined (%s: %s)", snap.Quarantine.Operation, snap.Quarantine.Phase),
			Diagnostic: self.DiagOutcomeUncertain,
		}}
	}
	return []self.SourceCoverage{{
		SourceID: "ada-obligation-store",
		Facet:    self.FacetOperations,
		Required: true,
		Status:   self.CoverageComplete,
	}}
}

// ReadLiveLedger reads the current audience-isolated LiveLedgerSnapshot from
// the obligation store without mutating any state or authority grants.
func (a *ObligationAdapter) ReadLiveLedger(ctx context.Context, target self.Audience, now time.Time) (self.LiveLedgerSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return self.LiveLedgerSnapshot{}, err
	}
	if err := target.Validate(); err != nil {
		return self.LiveLedgerSnapshot{}, err
	}
	if a == nil || !a.cfg.AudienceIsolated || !a.cfg.Audience.Equal(target) {
		return self.LiveLedgerSnapshot{}, self.NewNotVisibleError()
	}
	snap, err := a.captureSnapshot(now)
	if err != nil {
		return self.LiveLedgerSnapshot{}, err
	}
	scopeIdx, err := validateObligationSnapshotScope(snap, target)
	if err != nil {
		return self.LiveLedgerSnapshot{}, err
	}
	checkpoint := snap.CheckpointHead
	if checkpoint == "" {
		checkpoint = fmt.Sprintf("rev-%d", snap.Fence.Revision)
	}
	hostRev := fmt.Sprintf("epoch-%d-rev-%d-gen-%d", snap.Fence.OwnerEpoch, snap.Fence.Revision, snap.Fence.TaskGeneration)

	var duties []self.DutyRef
	var holds []string
	var ops []self.OperationRef
	var delivery *self.ReceiptRef

	sortedSlots := slices.Clone(snap.Slots)
	sort.Slice(sortedSlots, func(i, j int) bool { return sortedSlots[i].OperationID < sortedSlots[j].OperationID })
	for _, sl := range sortedSlots {
		if !scopeIdx.visible[sl.OperationID] {
			continue
		}
		outcome := mapSlotOutcome(sl.Status)
		ops = append(ops, self.OperationRef{
			ID:            sl.OperationID,
			Outcome:       outcome,
			DispatchCount: self.Uint64Str(max(0, sl.Attempts)),
			Owner:         "ada-obligation-store",
			ScopeRef:      target.PartitionKey(),
		})
		if sl.Status == ada.SlotPlanned || sl.Status == ada.SlotSending || sl.Status == ada.SlotHeld {
			duties = append(duties, self.DutyRef{
				ID:       sl.OperationID,
				Task:     target.Task,
				Target:   sl.SlotName,
				Owner:    "ada-obligation-store",
				Status:   string(sl.Status),
				ScopeRef: target.PartitionKey(),
			})
		}
		if sl.Status == ada.SlotHeld {
			holds = append(holds, "hold:"+sl.OperationID)
		}
		if sl.Status == ada.SlotApplied && sl.ReceiptRef != "" && delivery == nil {
			delivery = &self.ReceiptRef{
				Ref:     sl.ReceiptRef,
				Kind:    "delivery",
				For:     firstNonEmptyStr(sl.InputDigest, sl.OperationID),
				Task:    target.Task,
				Purpose: sl.Purpose,
				Issuer:  sl.Destination,
			}
		}
	}
	if snap.Quarantine.Active {
		holds = append(holds, "quarantine:"+snap.Quarantine.Operation)
	}

	sort.Slice(duties, func(i, j int) bool { return duties[i].ID < duties[j].ID })
	sort.Slice(ops, func(i, j int) bool { return ops[i].ID < ops[j].ID })
	holds = dedupSorted(holds)
	if duties == nil {
		duties = []self.DutyRef{}
	}
	if ops == nil {
		ops = []self.OperationRef{}
	}

	live := self.LiveLedgerSnapshot{
		Schema:            self.SchemaVersion,
		Audience:          target,
		Checkpoint:        checkpoint,
		OpenDuties:        duties,
		Holds:             holds,
		Vetoes:            []string{},
		Operations:        ops,
		Delivery:          delivery,
		Review:            nil,
		HostStateRevision: hostRev,
		CapturedAt:        snap.ObservedAt.UTC(),
	}
	if err := live.Validate(); err != nil {
		return self.LiveLedgerSnapshot{}, err
	}
	return live, nil
}

// ReadBudgetSummary returns a read-only BudgetSummary over the store's ledger.
func (a *ObligationAdapter) ReadBudgetSummary(ctx context.Context) (self.BudgetSummary, error) {
	if err := ctx.Err(); err != nil {
		return self.BudgetSummary{}, err
	}
	if a == nil || !a.cfg.AudienceIsolated {
		return self.BudgetSummary{}, self.NewNotVisibleError()
	}
	snap, err := a.captureSnapshot(time.Now().UTC())
	if err != nil {
		return self.BudgetSummary{}, err
	}
	if _, err := validateObligationSnapshotScope(snap, a.cfg.Audience); err != nil {
		return self.BudgetSummary{}, err
	}
	unit := budgetUnit(a.cfg.BudgetUnit)
	avail := snap.Budget.Total - snap.Budget.Held - snap.Budget.Spent
	holdIDs := make([]string, 0, len(snap.Budget.Holds))
	for id := range snap.Budget.Holds {
		holdIDs = append(holdIDs, id)
	}
	sort.Strings(holdIDs)
	summary := self.BudgetSummary{
		Total:     self.Decimal{Value: snap.Budget.Total, Scale: 0, Unit: unit},
		Held:      self.Decimal{Value: snap.Budget.Held, Scale: 0, Unit: unit},
		Spent:     self.Decimal{Value: snap.Budget.Spent, Scale: 0, Unit: unit},
		Available: self.Decimal{Value: avail, Scale: 0, Unit: unit},
		HoldOpIDs: holdIDs,
	}
	if err := summary.Validate(); err != nil {
		return self.BudgetSummary{}, err
	}
	return summary, nil
}

func (a *ObligationAdapter) captureSnapshot(now time.Time) (ObligationStoreSnapshot, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if a.snap != nil {
		cp := *a.snap
		if cp.ObservedAt.IsZero() {
			cp.ObservedAt = now.UTC()
		}
		return cp, nil
	}
	if a.store == nil {
		return ObligationStoreSnapshot{}, self.NewError(self.DiagUnavailable, "obligation store unavailable", self.ErrUnavailable)
	}
	q, active := a.store.Quarantine()
	if !active {
		q = ada.DurabilityQuarantine{}
	}
	var bSnap mater.BudgetLedgerSnapshot
	if b := a.store.Budget(); b != nil {
		bSnap = b.Snapshot()
	}
	return ObligationStoreSnapshot{
		Subject:          a.cfg.Audience.SubjectID(),
		Audience:         a.cfg.Audience,
		AudienceIsolated: a.cfg.AudienceIsolated,
		IncarnationID:    a.cfg.IncarnationID,
		ConfigRef:        a.cfg.ConfigRef,
		Fence:            a.store.Fence(),
		CheckpointHead:   a.store.CheckpointHead(),
		Budget:           bSnap,
		BudgetUnit:       a.cfg.BudgetUnit,
		Quarantine:       q,
		Slots:            a.store.Slots(),
		Decisions:        a.store.Decisions(),
		Requests:         a.store.Requests(),
		ObservedAt:       now.UTC(),
	}, nil
}

func slotVisibleForAudience(sl ada.OutboxSlot, aud self.Audience) bool {
	return aud.Purpose != "" && aud.Tenant != "" && aud.Subject != "" &&
		sl.Purpose == aud.Purpose &&
		sl.PurposeProof.Purpose == aud.Purpose &&
		sl.PurposeProof.Scope.Tenant == aud.Tenant &&
		sl.PurposeProof.Scope.Subject == aud.Subject
}

type obligationScopeIndex struct {
	visible          map[string]bool
	foreign          map[string]bool
	foreignDecisions map[string]bool
}

func decisionScopeMatchesAudience(dec ada.DecisionRecord, aud self.Audience) bool {
	return aud.Tenant != "" && aud.Subject != "" &&
		dec.Key.Scope.Tenant == aud.Tenant &&
		dec.Key.Scope.Subject == aud.Subject
}

func requestVisibleForAudience(req ada.IntakeRecord, aud self.Audience) bool {
	return aud.Tenant != "" && aud.Subject != "" && aud.Conversation != "" && aud.Purpose != "" &&
		req.Key.Scope.Tenant == aud.Tenant &&
		req.Key.Scope.Subject == aud.Subject &&
		req.Binding.Conversation == aud.Conversation &&
		req.Binding.Purpose == aud.Purpose
}

func hasForeignRequest(reqs []ada.IntakeRecord, aud self.Audience) bool {
	for _, req := range reqs {
		if !requestVisibleForAudience(req, aud) {
			return true
		}
	}
	return false
}

// validateObligationSnapshotScope preflights all slot, decision, quarantine,
// and budget operation IDs against aud before any quarantine/hold data or
// aggregates are returned. Contradictory scopes (including mixed-scope
// duplicate slot IDs, foreign or unknown referenced IDs, and unattributed
// quarantine/budget aggregates alongside foreign records) fail uniformly with
// self.NewNotVisibleError().
func validateObligationSnapshotScope(snap ObligationStoreSnapshot, aud self.Audience) (obligationScopeIndex, error) {
	idx := obligationScopeIndex{
		visible:          make(map[string]bool, len(snap.Slots)),
		foreign:          make(map[string]bool),
		foreignDecisions: make(map[string]bool),
	}
	for k, dec := range snap.Decisions {
		if strings.TrimSpace(k) == "" || strings.TrimSpace(dec.DecisionID) == "" || dec.DecisionID != k {
			return obligationScopeIndex{}, self.NewNotVisibleError()
		}
		if strings.TrimSpace(dec.Key.Scope.Tenant) == "" || strings.TrimSpace(dec.Key.Scope.Subject) == "" {
			return obligationScopeIndex{}, self.NewNotVisibleError()
		}
		if !decisionScopeMatchesAudience(dec, aud) {
			idx.foreignDecisions[k] = true
			for _, opID := range dec.OperationIDs {
				idx.foreign[opID] = true
			}
		}
	}
	for _, sl := range snap.Slots {
		vis := slotVisibleForAudience(sl, aud) && (sl.DecisionID == "" || !idx.foreignDecisions[sl.DecisionID])
		if vis {
			idx.visible[sl.OperationID] = true
		} else {
			idx.foreign[sl.OperationID] = true
		}
	}
	for id := range idx.visible {
		if idx.foreign[id] {
			return obligationScopeIndex{}, self.NewNotVisibleError()
		}
	}
	if snap.Quarantine.Active {
		if len(snap.Quarantine.OpIDs) == 0 && (len(idx.foreign) > 0 || len(idx.foreignDecisions) > 0 || hasForeignRequest(snap.Requests, aud)) {
			return obligationScopeIndex{}, self.NewNotVisibleError()
		}
		for _, id := range snap.Quarantine.OpIDs {
			if id == "" || !idx.visible[id] {
				return obligationScopeIndex{}, self.NewNotVisibleError()
			}
		}
	}
	var sumHolds int64
	for id, amt := range snap.Budget.Holds {
		if id == "" || !idx.visible[id] {
			return obligationScopeIndex{}, self.NewNotVisibleError()
		}
		sumHolds += amt
	}
	if (len(idx.foreign) > 0 || len(idx.foreignDecisions) > 0) && snap.Budget.Held != sumHolds {
		return obligationScopeIndex{}, self.NewNotVisibleError()
	}
	var sumSettled int64
	for id, amt := range snap.Budget.Settled {
		if id == "" || !idx.visible[id] {
			return obligationScopeIndex{}, self.NewNotVisibleError()
		}
		sumSettled += amt
	}
	for _, id := range snap.Budget.SettledOrder {
		if id == "" || !idx.visible[id] {
			return obligationScopeIndex{}, self.NewNotVisibleError()
		}
	}
	if (len(idx.foreign) > 0 || len(idx.foreignDecisions) > 0) && snap.Budget.Spent != sumSettled {
		return obligationScopeIndex{}, self.NewNotVisibleError()
	}
	return idx, nil
}

func pendingDecisionIDs(snap ObligationStoreSnapshot, aud self.Audience, scopeIdx obligationScopeIndex) []string {
	maxCursor := 0
	for k, dec := range snap.Decisions {
		if scopeIdx.foreignDecisions[k] || (dec.DecisionID != "" && scopeIdx.foreignDecisions[dec.DecisionID]) {
			continue
		}
		hasForeignOp := false
		for _, opID := range dec.OperationIDs {
			if scopeIdx.foreign[opID] {
				hasForeignOp = true
				break
			}
		}
		if hasForeignOp {
			continue
		}
		if dec.CursorAfter > maxCursor {
			maxCursor = dec.CursorAfter
		}
	}
	var out []string
	for _, req := range snap.Requests {
		if !requestVisibleForAudience(req, aud) {
			continue
		}
		if req.Seq >= maxCursor {
			out = append(out, req.ReceiptID)
		}
	}
	sortedSlots := slices.Clone(snap.Slots)
	sort.Slice(sortedSlots, func(i, j int) bool { return sortedSlots[i].OperationID < sortedSlots[j].OperationID })
	for _, sl := range sortedSlots {
		if scopeIdx.visible[sl.OperationID] && sl.Status == ada.SlotPlanned {
			out = append(out, sl.OperationID)
		}
	}
	return dedupSorted(out)
}

func mapSlotOutcome(st ada.SlotStatus) string {
	switch st {
	case ada.SlotPlanned:
		return "planned"
	case ada.SlotSending:
		return "unknown"
	case ada.SlotHeld:
		return "held"
	case ada.SlotApplied:
		return "applied"
	case ada.SlotRejected:
		return "rejected"
	default:
		return "unknown"
	}
}

func budgetUnit(unit string) string {
	if unit == "" {
		return "millicents"
	}
	return unit
}

func dedupSorted(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	cp := slices.Clone(in)
	sort.Strings(cp)
	return slices.Compact(cp)
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}
