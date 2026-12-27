package operational

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/ada/self"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
)

// EventumReader exposes strictly read-only observation queries satisfied by
// *reviewwatch.SQLiteStore.
type EventumReader interface {
	ListObligations(ctx context.Context, swarmID string) ([]reviewwatch.ReviewObligation, error)
	ListRepairIntents(ctx context.Context, swarmID string) ([]reviewwatch.RepairIntent, error)
}

// EventumSnapshot holds pre-loaded read-only Eventum records for snapshot
// mapping without holding an open database handle.
type EventumSnapshot struct {
	SwarmID     string
	Obligations []reviewwatch.ReviewObligation
	Intents     []reviewwatch.RepairIntent
	ObservedAt  time.Time
}

// EventumAdapter provides strictly read-only observation summaries over an
// Eventum reviewwatch store or snapshot.
type EventumAdapter struct {
	reader  EventumReader
	swarmID string
	snap    *EventumSnapshot
}

// NewEventumAdapter constructs a read-only adapter over reader for swarmID.
func NewEventumAdapter(reader EventumReader, swarmID string) *EventumAdapter {
	return &EventumAdapter{reader: reader, swarmID: swarmID}
}

// NewEventumSnapshotAdapter constructs a read-only adapter over snap.
func NewEventumSnapshotAdapter(snap EventumSnapshot) *EventumAdapter {
	cp := snap
	cp.Obligations = slices.Clone(snap.Obligations)
	cp.Intents = slices.Clone(snap.Intents)
	return &EventumAdapter{swarmID: snap.SwarmID, snap: &cp}
}

// ReadSummary reads Eventum obligations and repair intents into read-only
// ExternalOpSummary, DutyRef, and OperationRef slices without dispatching,
// reserving, closing, or retrying any effect.
func (a *EventumAdapter) ReadSummary(ctx context.Context, scopeRef string, now time.Time) (self.ExternalOpSummary, []self.DutyRef, []self.OperationRef, error) {
	if err := ctx.Err(); err != nil {
		return self.ExternalOpSummary{}, nil, nil, err
	}
	if a == nil || strings.TrimSpace(a.swarmID) == "" {
		return unavailableExternalSummary("eventum"), []self.DutyRef{}, []self.OperationRef{}, self.NewNotVisibleError()
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	scopeID := a.swarmID
	var (
		obs     []reviewwatch.ReviewObligation
		intents []reviewwatch.RepairIntent
		obsAt   = now.UTC()
	)
	if a.snap != nil {
		obs = a.snap.Obligations
		intents = a.snap.Intents
		if !a.snap.ObservedAt.IsZero() {
			obsAt = a.snap.ObservedAt.UTC()
		}
	} else {
		if a.reader == nil {
			summary := self.ExternalOpSummary{
				System:      "eventum",
				ScopeID:     scopeID,
				SourceState: self.ObsUnknown,
				Detail:      "eventum reader unavailable",
			}
			return summary, []self.DutyRef{}, []self.OperationRef{}, self.NewError(self.DiagUnavailable, "eventum reader unavailable", self.ErrUnavailable)
		}
		var err error
		obs, err = a.reader.ListObligations(ctx, a.swarmID)
		if err != nil {
			summary := self.ExternalOpSummary{
				System:      "eventum",
				ScopeID:     scopeID,
				SourceState: self.ObsUnknown,
				Detail:      "eventum obligation query failed",
			}
			return summary, []self.DutyRef{}, []self.OperationRef{}, err
		}
		intents, err = a.reader.ListRepairIntents(ctx, a.swarmID)
		if err != nil {
			summary := self.ExternalOpSummary{
				System:      "eventum",
				ScopeID:     scopeID,
				SourceState: self.ObsUnknown,
				Detail:      "eventum repair intent query failed",
			}
			return summary, []self.DutyRef{}, []self.OperationRef{}, err
		}
	}
	return MapEventumSummary(scopeID, scopeRef, obs, intents, obsAt)
}

func unavailableExternalSummary(system string) self.ExternalOpSummary {
	return self.ExternalOpSummary{
		System:      system,
		ScopeID:     "unscoped",
		SourceState: self.ObsUnknown,
		Detail:      "unavailable",
	}
}

// MapEventumSummary deterministically maps read-only Eventum obligations and
// repair intents into Sui operational structures.
func MapEventumSummary(
	swarmID string,
	scopeRef string,
	obligations []reviewwatch.ReviewObligation,
	intents []reviewwatch.RepairIntent,
	observedAt time.Time,
) (self.ExternalOpSummary, []self.DutyRef, []self.OperationRef, error) {
	if strings.TrimSpace(swarmID) == "" {
		return unavailableExternalSummary("eventum"), []self.DutyRef{}, []self.OperationRef{}, self.NewNotVisibleError()
	}
	for _, ob := range obligations {
		if ob.Subject.SwarmID != swarmID || ob.Scope.SwarmID != swarmID {
			return unavailableExternalSummary("eventum"), []self.DutyRef{}, []self.OperationRef{}, self.NewNotVisibleError()
		}
	}
	for _, it := range intents {
		if it.SwarmID != swarmID || it.Request.Subject.SwarmID != swarmID {
			return unavailableExternalSummary("eventum"), []self.DutyRef{}, []self.OperationRef{}, self.NewNotVisibleError()
		}
	}
	scopeID := swarmID
	effScope := firstNonEmptyStr(scopeRef, scopeID)
	if observedAt.IsZero() {
		observedAt = time.Now().UTC()
	}
	ts := observedAt.UTC()

	var (
		openCount      uint64
		pendingCount   uint64
		uncertainCount uint64
		holdCount      uint64
		maxEpoch       uint64
	)
	duties := make([]self.DutyRef, 0)
	for _, ob := range obligations {
		if ob.Epoch > maxEpoch {
			maxEpoch = ob.Epoch
		}
		if ob.State == reviewwatch.StateSafetyHold || ob.SafetyHoldReason != "" || ob.BlockedReason != "" {
			holdCount++
		}
		if ob.State != reviewwatch.StateNoOpTerminal && ob.State != reviewwatch.StateSuperseded {
			openCount++
			duties = append(duties, self.DutyRef{
				ID:       ob.SlotKey,
				Task:     ob.Subject.TaskName,
				Target:   ob.Slot.SlotID,
				Owner:    "eventum",
				Status:   string(ob.State),
				ScopeRef: effScope,
			})
		}
	}
	ops := make([]self.OperationRef, 0, len(intents))
	for _, it := range intents {
		outcome := mapEventumIntentOutcome(it)
		attempts := max(0, it.AttemptCount)
		switch it.Status {
		case reviewwatch.IntentPrepared:
			pendingCount++
		case reviewwatch.IntentSentUnknown:
			pendingCount++
			uncertainCount++
			attempts = max(1, attempts)
		}
		ops = append(ops, self.OperationRef{
			ID:            it.EffectKey,
			Outcome:       outcome,
			DispatchCount: self.Uint64Str(attempts),
			Owner:         "eventum",
			ScopeRef:      effScope,
		})
	}
	sort.Slice(duties, func(i, j int) bool { return duties[i].ID < duties[j].ID })
	sort.Slice(ops, func(i, j int) bool { return ops[i].ID < ops[j].ID })

	state := self.ObsZero
	if openCount > 0 || pendingCount > 0 || uncertainCount > 0 || holdCount > 0 {
		state = self.ObsObserved
	}
	summary := self.ExternalOpSummary{
		System:           "eventum",
		ScopeID:          scopeID,
		OpenObligations:  self.Uint64Str(openCount),
		PendingEffects:   self.Uint64Str(pendingCount),
		UncertainEffects: self.Uint64Str(uncertainCount),
		SafetyHolds:      self.Uint64Str(holdCount),
		LastRevision:     fmt.Sprintf("epoch-%d", maxEpoch),
		SourceState:      state,
		ObservedAt:       &ts,
	}
	if err := summary.Validate(); err != nil {
		return self.ExternalOpSummary{}, nil, nil, err
	}
	return summary, duties, ops, nil
}

func mapEventumIntentOutcome(it reviewwatch.RepairIntent) string {
	switch it.Status {
	case reviewwatch.IntentPrepared:
		return "planned"
	case reviewwatch.IntentSentUnknown:
		return "unknown"
	case reviewwatch.IntentSuperseded:
		return "rejected"
	case reviewwatch.IntentResolved:
		switch it.Outcome {
		case evnectere.RepairApplied, evnectere.RepairAlreadyFilled:
			return "applied"
		case evnectere.RepairBlocked, evnectere.RepairSuperseded:
			return "rejected"
		default:
			return "unknown"
		}
	default:
		return "unknown"
	}
}

// NectereReader exposes strictly read-only queries satisfied by
// *turnloopapi.OutboxStore.
type NectereReader interface {
	LoadOutboxActions(ctx context.Context, swarmID string) ([]turnloopapi.OutboxAction, error)
	LoadDecisions(ctx context.Context, swarmID string) ([]turnloopapi.DecisionRecord, error)
	LoadTurnObservations(ctx context.Context, swarmID string) ([]turnloopapi.TurnObservation, error)
}

// NectereSnapshot holds pre-loaded read-only Nectere TurnLoop records.
type NectereSnapshot struct {
	SwarmID      string
	Actions      []turnloopapi.OutboxAction
	Decisions    []turnloopapi.DecisionRecord
	Observations []turnloopapi.TurnObservation
	ObservedAt   time.Time
}

// NectereAdapter provides strictly read-only observation summaries over a
// Nectere TurnLoop outbox store or snapshot.
type NectereAdapter struct {
	reader  NectereReader
	swarmID string
	snap    *NectereSnapshot
}

// NewNectereAdapter constructs a read-only adapter over reader for swarmID.
func NewNectereAdapter(reader NectereReader, swarmID string) *NectereAdapter {
	return &NectereAdapter{reader: reader, swarmID: swarmID}
}

// NewNectereSnapshotAdapter constructs a read-only adapter over snap.
func NewNectereSnapshotAdapter(snap NectereSnapshot) *NectereAdapter {
	cp := snap
	cp.Actions = slices.Clone(snap.Actions)
	cp.Decisions = slices.Clone(snap.Decisions)
	cp.Observations = slices.Clone(snap.Observations)
	return &NectereAdapter{swarmID: snap.SwarmID, snap: &cp}
}

// ReadSummary reads Nectere TurnLoop outbox actions, decisions, and
// observations into read-only ExternalOpSummary, DutyRef, and OperationRef slices.
func (a *NectereAdapter) ReadSummary(ctx context.Context, scopeRef string, now time.Time) (self.ExternalOpSummary, []self.DutyRef, []self.OperationRef, error) {
	if err := ctx.Err(); err != nil {
		return self.ExternalOpSummary{}, nil, nil, err
	}
	if a == nil || strings.TrimSpace(a.swarmID) == "" {
		return unavailableExternalSummary("nectere"), []self.DutyRef{}, []self.OperationRef{}, self.NewNotVisibleError()
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	scopeID := a.swarmID
	var (
		actions   []turnloopapi.OutboxAction
		decisions []turnloopapi.DecisionRecord
		obs       []turnloopapi.TurnObservation
		obsAt     = now.UTC()
	)
	if a.snap != nil {
		actions = a.snap.Actions
		decisions = a.snap.Decisions
		obs = a.snap.Observations
		if !a.snap.ObservedAt.IsZero() {
			obsAt = a.snap.ObservedAt.UTC()
		}
	} else {
		if a.reader == nil {
			summary := self.ExternalOpSummary{
				System:      "nectere",
				ScopeID:     scopeID,
				SourceState: self.ObsUnknown,
				Detail:      "nectere reader unavailable",
			}
			return summary, []self.DutyRef{}, []self.OperationRef{}, self.NewError(self.DiagUnavailable, "nectere reader unavailable", self.ErrUnavailable)
		}
		var err error
		actions, err = a.reader.LoadOutboxActions(ctx, a.swarmID)
		if err != nil {
			summary := self.ExternalOpSummary{
				System:      "nectere",
				ScopeID:     scopeID,
				SourceState: self.ObsUnknown,
				Detail:      "nectere outbox query failed",
			}
			return summary, []self.DutyRef{}, []self.OperationRef{}, err
		}
		decisions, err = a.reader.LoadDecisions(ctx, a.swarmID)
		if err != nil {
			summary := self.ExternalOpSummary{
				System:      "nectere",
				ScopeID:     scopeID,
				SourceState: self.ObsUnknown,
				Detail:      "nectere decision query failed",
			}
			return summary, []self.DutyRef{}, []self.OperationRef{}, err
		}
		obs, err = a.reader.LoadTurnObservations(ctx, a.swarmID)
		if err != nil {
			summary := self.ExternalOpSummary{
				System:      "nectere",
				ScopeID:     scopeID,
				SourceState: self.ObsUnknown,
				Detail:      "nectere turn observation query failed",
			}
			return summary, []self.DutyRef{}, []self.OperationRef{}, err
		}
	}
	return MapNectereSummary(scopeID, scopeRef, actions, decisions, obs, obsAt)
}

// MapNectereSummary deterministically maps read-only Nectere TurnLoop actions,
// decisions, and turn observations into Sui operational structures.
func MapNectereSummary(
	swarmID string,
	scopeRef string,
	actions []turnloopapi.OutboxAction,
	decisions []turnloopapi.DecisionRecord,
	observations []turnloopapi.TurnObservation,
	observedAt time.Time,
) (self.ExternalOpSummary, []self.DutyRef, []self.OperationRef, error) {
	if strings.TrimSpace(swarmID) == "" {
		return unavailableExternalSummary("nectere"), []self.DutyRef{}, []self.OperationRef{}, self.NewNotVisibleError()
	}
	for _, ob := range observations {
		if ob.SwarmID != swarmID {
			return unavailableExternalSummary("nectere"), []self.DutyRef{}, []self.OperationRef{}, self.NewNotVisibleError()
		}
	}
	for _, dec := range decisions {
		if dec.SwarmID != swarmID {
			return unavailableExternalSummary("nectere"), []self.DutyRef{}, []self.OperationRef{}, self.NewNotVisibleError()
		}
	}
	for _, act := range actions {
		if act.SwarmID != swarmID {
			return unavailableExternalSummary("nectere"), []self.DutyRef{}, []self.OperationRef{}, self.NewNotVisibleError()
		}
	}
	scopeID := swarmID
	effScope := firstNonEmptyStr(scopeRef, scopeID)
	if observedAt.IsZero() {
		observedAt = time.Now().UTC()
	}
	ts := observedAt.UTC()

	var (
		openCount      uint64
		pendingCount   uint64
		uncertainCount uint64
		maxSeq         uint64
	)
	for _, ob := range observations {
		if ob.MonotonicSeq > maxSeq {
			maxSeq = ob.MonotonicSeq
		}
	}
	duties := make([]self.DutyRef, 0)
	for _, dec := range decisions {
		if dec.Status != turnloopapi.DecisionSettled &&
			dec.Status != turnloopapi.DecisionStaleRebased &&
			dec.Status != turnloopapi.DecisionStaleExhausted {
			openCount++
			duties = append(duties, self.DutyRef{
				ID:       dec.DecisionID,
				Target:   dec.TriggerEventID,
				Owner:    "nectere",
				Status:   string(dec.Status),
				ScopeRef: effScope,
			})
		}
	}

	ops := make([]self.OperationRef, 0, len(actions))
	for _, act := range actions {
		outcome := mapNectereActionOutcome(act.Status)
		attempts := max(0, act.Attempts)
		switch act.Status {
		case turnloopapi.OutboxPending:
			pendingCount++
		case turnloopapi.OutboxDispatched, turnloopapi.OutboxUnknown:
			pendingCount++
			uncertainCount++
			attempts = max(1, attempts)
		}
		ops = append(ops, self.OperationRef{
			ID:            act.ActionID,
			Outcome:       outcome,
			DispatchCount: self.Uint64Str(attempts),
			Owner:         "nectere",
			ScopeRef:      effScope,
		})
	}

	sort.Slice(duties, func(i, j int) bool { return duties[i].ID < duties[j].ID })
	sort.Slice(ops, func(i, j int) bool { return ops[i].ID < ops[j].ID })

	state := self.ObsZero
	if openCount > 0 || pendingCount > 0 || uncertainCount > 0 {
		state = self.ObsObserved
	}
	summary := self.ExternalOpSummary{
		System:           "nectere",
		ScopeID:          scopeID,
		OpenObligations:  self.Uint64Str(openCount),
		PendingEffects:   self.Uint64Str(pendingCount),
		UncertainEffects: self.Uint64Str(uncertainCount),
		SafetyHolds:      0,
		LastRevision:     fmt.Sprintf("seq-%d", maxSeq),
		SourceState:      state,
		ObservedAt:       &ts,
	}
	if err := summary.Validate(); err != nil {
		return self.ExternalOpSummary{}, nil, nil, err
	}
	return summary, duties, ops, nil
}

func mapNectereActionOutcome(st turnloopapi.OutboxStatus) string {
	switch st {
	case turnloopapi.OutboxPending:
		return "planned"
	case turnloopapi.OutboxDispatched, turnloopapi.OutboxUnknown:
		return "unknown"
	case turnloopapi.OutboxApplied:
		return "applied"
	case turnloopapi.OutboxRejected, turnloopapi.OutboxStale:
		return "rejected"
	default:
		return "unknown"
	}
}
