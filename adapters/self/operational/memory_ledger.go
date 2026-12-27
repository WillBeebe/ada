package operational

import (
	"context"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater/memory"
)

// MemoryLedgerReader is the strictly read-only inspection surface required
// from a mater/memory.Engine.
type MemoryLedgerReader interface {
	Identity() (tenant, subject string)
	Ledger() (memory.Ledger, bool)
}

// MemoryLedgerBinding binds a host-owned mater/memory ledger to an explicit
// authenticated Audience.
//
// Because mater/memory.Ledger itself carries no Audience tuple, the host MUST
// explicitly set AudienceIsolated=true and provide BoundAudience matching the
// caller's target Audience; otherwise every read fails closed with
// DiagUnavailable (ErrUnavailable) instead of widening a tenant-wide ledger.
type MemoryLedgerBinding struct {
	Engine           MemoryLedgerReader
	Ledger           *memory.Ledger
	Tenant           string
	Subject          string
	BoundAudience    self.Audience
	AudienceIsolated bool
	HostStateRev     string
	CapturedAt       time.Time
}

// MemoryLedgerAdapter reads a mater/memory.Ledger strictly within its bound
// audience partition.
type MemoryLedgerAdapter struct {
	binding MemoryLedgerBinding
}

// NewMemoryLedgerAdapter constructs a read-only adapter over binding.
func NewMemoryLedgerAdapter(binding MemoryLedgerBinding) *MemoryLedgerAdapter {
	cp := binding
	if binding.Ledger != nil {
		lcp := *binding.Ledger
		lcp.OpenDuties = append([]memory.Duty(nil), binding.Ledger.OpenDuties...)
		lcp.Holds = append([]string(nil), binding.Ledger.Holds...)
		lcp.PendingOperations = append([]string(nil), binding.Ledger.PendingOperations...)
		cp.Ledger = &lcp
	}
	return &MemoryLedgerAdapter{binding: cp}
}

// ReadLiveLedger reads the current audience-isolated LiveLedgerSnapshot for
// target. If the ledger cannot isolate target (missing AudienceIsolated,
// mismatched BoundAudience, mismatched Engine identity, or cross-audience
// receipt leak), it returns DiagUnavailable (ErrUnavailable).
func (a *MemoryLedgerAdapter) ReadLiveLedger(ctx context.Context, target self.Audience) (self.LiveLedgerSnapshot, error) {
	if a == nil {
		return self.LiveLedgerSnapshot{}, self.NewNotVisibleError()
	}
	return ReadMemoryLedger(ctx, a.binding, target)
}

// ReadOperationalSnapshot returns an as-of OperationalSnapshot alongside the
// current ledger's availability metric (unknown when unavailable, never zero).
func (a *MemoryLedgerAdapter) ReadOperationalSnapshot(
	ctx context.Context,
	target self.Audience,
	incarnationID string,
	configRef self.ConfigRef,
	now time.Time,
) (self.OperationalSnapshot, []self.ObservedMetric, error) {
	if a == nil {
		return self.OperationalSnapshot{}, nil, self.NewNotVisibleError()
	}
	if err := ctx.Err(); err != nil {
		return self.OperationalSnapshot{}, nil, err
	}
	if err := target.Validate(); err != nil {
		return self.OperationalSnapshot{}, nil, err
	}
	if err := configRef.Validate(); err != nil {
		return self.OperationalSnapshot{}, nil, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	live, err := ReadMemoryLedger(ctx, a.binding, target)
	if err != nil {
		cov := self.SourceCoverage{
			SourceID:   "mater-memory-ledger",
			Facet:      self.FacetOperations,
			Required:   true,
			Status:     self.CoverageUnavailable,
			Reason:     "audience-isolated ledger unavailable",
			Diagnostic: self.DiagUnavailable,
		}
		metric, merr := self.ClassifyObservation("memory.ledger.open_duties", true, false, false, nil, nil, nil, nil, "ledger unavailable for audience")
		if merr != nil {
			return self.OperationalSnapshot{}, nil, merr
		}
		snap := self.OperationalSnapshot{
			Schema:         self.SchemaVersion,
			Subject:        target.SubjectID(),
			IncarnationID:  firstNonEmptyStr(incarnationID, "unobserved"),
			ConfigRef:      configRef,
			SourceHealth:   []self.SourceCoverage{cov},
			UnresolvedRefs: []string{},
			ObservedAt:     now.UTC(),
		}
		return snap, []self.ObservedMetric{metric}, err
	}

	unresolved := make([]string, 0, len(live.Operations))
	for _, op := range live.Operations {
		if op.Outcome == "unknown" || op.Outcome == "pending" || op.Outcome == "sending" {
			unresolved = append(unresolved, op.ID)
		}
	}
	sort.Strings(unresolved)

	obsAt := live.CapturedAt.UTC()
	dutyVal := self.Decimal{Value: int64(len(live.OpenDuties)), Scale: 0, Unit: "duties"}
	dutyMetric, merr := self.ClassifyObservation("memory.ledger.open_duties", true, true, true, &dutyVal, &obsAt, nil, nil, "")
	if merr != nil {
		return self.OperationalSnapshot{}, nil, merr
	}

	snap := self.OperationalSnapshot{
		Schema:         self.SchemaVersion,
		Subject:        target.SubjectID(),
		IncarnationID:  firstNonEmptyStr(incarnationID, "unobserved"),
		ConfigRef:      configRef,
		SourceHealth:   []self.SourceCoverage{{SourceID: "mater-memory-ledger", Facet: self.FacetOperations, Required: true, Status: self.CoverageComplete}},
		UnresolvedRefs: unresolved,
		ObservedAt:     obsAt,
	}
	if err := snap.Validate(); err != nil {
		return self.OperationalSnapshot{}, nil, err
	}
	return snap, []self.ObservedMetric{dutyMetric}, nil
}

// ReadMemoryLedger validates strict host-bound Audience isolation over binding
// and projects memory.Ledger into self.LiveLedgerSnapshot.
func ReadMemoryLedger(ctx context.Context, binding MemoryLedgerBinding, target self.Audience) (self.LiveLedgerSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return self.LiveLedgerSnapshot{}, err
	}
	if err := target.Validate(); err != nil {
		return self.LiveLedgerSnapshot{}, err
	}
	if !binding.AudienceIsolated {
		return self.LiveLedgerSnapshot{}, self.NewNotVisibleError()
	}
	if err := binding.BoundAudience.Validate(); err != nil {
		return self.LiveLedgerSnapshot{}, self.NewNotVisibleError()
	}
	if !binding.BoundAudience.Equal(target) {
		return self.LiveLedgerSnapshot{}, self.NewNotVisibleError()
	}

	var (
		memTenant  string
		memSubject string
		ledger     memory.Ledger
		hasLedger  bool
	)
	if binding.Engine != nil {
		memTenant, memSubject = binding.Engine.Identity()
		if !target.MatchesSubject(self.Subject{Tenant: memTenant, ID: memSubject}) {
			return self.LiveLedgerSnapshot{}, self.NewNotVisibleError()
		}
		ledger, hasLedger = binding.Engine.Ledger()
	} else if binding.Ledger != nil {
		memTenant, memSubject = binding.Tenant, binding.Subject
		if !target.MatchesSubject(self.Subject{Tenant: memTenant, ID: memSubject}) {
			return self.LiveLedgerSnapshot{}, self.NewNotVisibleError()
		}
		ledger, hasLedger = *binding.Ledger, true
	} else {
		return self.LiveLedgerSnapshot{}, self.NewNotVisibleError()
	}

	if !hasLedger || strings.TrimSpace(ledger.Checkpoint) == "" {
		return self.LiveLedgerSnapshot{}, self.NewNotVisibleError()
	}

	// Enforce audience isolation on nested receipts BEFORE collision checks so
	// foreign receipts never leak existence via DiagConflict.
	if receiptCrossesAudience(ledger.Acceptance, target) || receiptCrossesAudience(ledger.Review, target) {
		return self.LiveLedgerSnapshot{}, self.NewNotVisibleError()
	}

	if ledger.Acceptance.Ref != "" && ledger.Review.Ref != "" && ledger.Acceptance.Ref == ledger.Review.Ref {
		return self.LiveLedgerSnapshot{}, self.NewError(self.DiagConflict, "delivery receipt cannot equal review receipt", self.ErrConflict)
	}

	dutyMap := make(map[string]self.DutyRef, len(ledger.OpenDuties)+1)
	if strings.TrimSpace(ledger.OpenDuty) != "" {
		dutyMap[ledger.OpenDuty] = self.DutyRef{
			ID:       ledger.OpenDuty,
			Task:     target.Task,
			Owner:    "mater-memory-ledger",
			Status:   "open",
			ScopeRef: target.PartitionKey(),
		}
	}
	for _, d := range ledger.OpenDuties {
		if strings.TrimSpace(d.ID) == "" {
			continue
		}
		dutyMap[d.ID] = self.DutyRef{
			ID:       d.ID,
			Task:     target.Task,
			Target:   d.Summary,
			Owner:    "mater-memory-ledger",
			Status:   "open",
			ScopeRef: target.PartitionKey(),
		}
	}
	duties := make([]self.DutyRef, 0, len(dutyMap))
	for _, d := range dutyMap {
		duties = append(duties, d)
	}
	sort.Slice(duties, func(i, j int) bool { return duties[i].ID < duties[j].ID })

	holds := dedupSorted(ledger.Holds)

	ops := make([]self.OperationRef, 0, len(ledger.PendingOperations))
	seenOps := make(map[string]struct{}, len(ledger.PendingOperations))
	for _, opID := range ledger.PendingOperations {
		if strings.TrimSpace(opID) == "" {
			continue
		}
		if _, dup := seenOps[opID]; dup {
			continue
		}
		seenOps[opID] = struct{}{}
		ops = append(ops, self.OperationRef{
			ID:            opID,
			Outcome:       "unknown",
			DispatchCount: 1,
			Owner:         "mater-memory-ledger",
			ScopeRef:      target.PartitionKey(),
		})
	}
	sort.Slice(ops, func(i, j int) bool { return ops[i].ID < ops[j].ID })

	// Preserve missing native receipt target (`For == ""`) as unknown instead of
	// guessing/substituting target.Task or ledger.Checkpoint (protocol.md:22).
	var delivery *self.ReceiptRef
	if ledger.Acceptance.Ref != "" && strings.TrimSpace(ledger.Acceptance.For) != "" {
		delivery = &self.ReceiptRef{
			Ref:     ledger.Acceptance.Ref,
			Kind:    "delivery",
			For:     ledger.Acceptance.For,
			Task:    ledger.Acceptance.Task,
			Purpose: ledger.Acceptance.Purpose,
			Issuer:  ledger.Acceptance.Issuer,
		}
	}
	var review *self.ReceiptRef
	if ledger.Review.Ref != "" && strings.TrimSpace(ledger.Review.For) != "" {
		review = &self.ReceiptRef{
			Ref:     ledger.Review.Ref,
			Kind:    "review",
			For:     ledger.Review.For,
			Task:    ledger.Review.Task,
			Purpose: ledger.Review.Purpose,
			Issuer:  ledger.Review.Issuer,
		}
	}

	capturedAt := ledger.UpdatedAt.UTC()
	if capturedAt.IsZero() {
		capturedAt = binding.CapturedAt.UTC()
	}
	if capturedAt.IsZero() {
		capturedAt = time.Now().UTC()
	}

	hostRev := binding.HostStateRev
	if hostRev == "" {
		hostRev = "ledger-" + ledger.Checkpoint
	}

	snap := self.LiveLedgerSnapshot{
		Schema:            self.SchemaVersion,
		Audience:          target,
		Checkpoint:        ledger.Checkpoint,
		OpenDuties:        duties,
		Holds:             holds,
		Vetoes:            []string{},
		Operations:        ops,
		Delivery:          delivery,
		Review:            review,
		HostStateRevision: hostRev,
		CapturedAt:        capturedAt,
	}
	if err := snap.Validate(); err != nil {
		return self.LiveLedgerSnapshot{}, err
	}
	return snap, nil
}

func receiptCrossesAudience(r memory.Receipt, target self.Audience) bool {
	if r.Ref == "" {
		return false
	}
	return r.Task != target.Task || r.Purpose != target.Purpose
}
