package self

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/ada/self/internal/intentionpolicy"
)

const operationalFacetDomain = "sui.facet.operations/v1"

// ObservationState distinguishes measured zero, measured non-zero, unknown,
// not applicable, and stale last-observed operational measurements.
type ObservationState string

const (
	ObsZero          ObservationState = "zero"
	ObsObserved      ObservationState = "observed"
	ObsUnknown       ObservationState = "unknown"
	ObsNotApplicable ObservationState = "not_applicable"
	ObsLastObserved  ObservationState = "last_observed"
)

func (s ObservationState) Valid() bool {
	return slices.Contains([]ObservationState{
		ObsZero, ObsObserved, ObsUnknown, ObsNotApplicable, ObsLastObserved,
	}, s)
}
func (s ObservationState) Validate() error              { return checkEnum("observation state", s, s.Valid()) }
func (s ObservationState) MarshalJSON() ([]byte, error) { return marshalEnum(string(s), s.Validate()) }
func (s *ObservationState) UnmarshalJSON(b []byte) error {
	return parseEnum(b, s, ObservationState.Validate)
}

// ObservedMetric carries a four-state operational measurement where missing
// data (unknown / not_applicable) is never represented as a measured zero.
type ObservedMetric struct {
	Key        string           `json:"key"`
	State      ObservationState `json:"state"`
	Value      *Decimal         `json:"value,omitempty"`
	ObservedAt *time.Time       `json:"observedAt,omitempty"`
	Reason     string           `json:"reason,omitempty"`
}

func (m ObservedMetric) Validate() error {
	if err := firstErr(
		validateID("observedMetric.key", m.Key),
		m.State.Validate(),
		validateOptDecimal("observedMetric.value", m.Value),
		condErr(m.Reason != "", func() error { return validateReason("observedMetric.reason", m.Reason) }),
	); err != nil {
		return err
	}
	switch m.State {
	case ObsZero:
		if m.Value == nil || m.Value.Value != 0 {
			return NewError(DiagConflict, "zero observation state requires non-nil zero Decimal value", ErrInvalid)
		}
		if m.ObservedAt == nil || m.ObservedAt.IsZero() {
			return NewError(DiagIncompleteHistory, "zero observation requires observedAt", ErrInvalid)
		}
	case ObsObserved:
		if m.Value == nil || m.Value.Value == 0 {
			return NewError(DiagConflict, "observed state requires non-zero Decimal value", ErrInvalid)
		}
		if m.ObservedAt == nil || m.ObservedAt.IsZero() {
			return NewError(DiagIncompleteHistory, "observed state requires observedAt", ErrInvalid)
		}
	case ObsUnknown, ObsNotApplicable:
		if m.Value != nil {
			return NewError(DiagConflict, fmt.Sprintf("%s observation must not fabricate a numeric value", m.State), ErrInvalid)
		}
	case ObsLastObserved:
		if m.ObservedAt == nil || m.ObservedAt.IsZero() {
			return NewError(DiagIncompleteHistory, "last_observed requires prior observedAt timestamp", ErrInvalid)
		}
	}
	return nil
}

func (m ObservedMetric) Clone() ObservedMetric {
	m.Value = m.Value.Clone()
	m.ObservedAt = cloneTimePtr(m.ObservedAt)
	return m
}

// ClassifyObservation evaluates the four-state observation rule via the
// compiled Fari 5 intentionpolicy so unavailable sources never collapse to zero.
func ClassifyObservation(
	key string,
	applicable bool,
	sourceAvailable bool,
	sourceFresh bool,
	currentVal *Decimal,
	currentAt *time.Time,
	priorVal *Decimal,
	priorAt *time.Time,
	reason string,
) (ObservedMetric, error) {
	if err := validateID("observedMetric.key", key); err != nil {
		return ObservedMetric{}, err
	}
	if err := validateOptDecimal("observedMetric.currentVal", currentVal); err != nil {
		return ObservedMetric{}, err
	}
	if err := validateOptDecimal("observedMetric.priorVal", priorVal); err != nil {
		return ObservedMetric{}, err
	}

	hasMeasurement := currentVal != nil && currentAt != nil && !currentAt.IsZero()
	isZero := hasMeasurement && currentVal.Value == 0
	hasPrior := priorAt != nil && !priorAt.IsZero()

	dec, err := intentionpolicy.TryClassifyObservationState(intentionpolicy.ObservationClassInput{
		Applicable:          applicable,
		SourceAvailable:     sourceAvailable,
		SourceFresh:         sourceFresh,
		HasMeasurement:      hasMeasurement,
		ValueIsZero:         isZero,
		HasPriorObservation: hasPrior,
	})
	if err != nil {
		return ObservedMetric{}, NewError(DiagIncompatible, fmt.Sprintf("observation classification error: %v", err), ErrInvalid)
	}

	out := ObservedMetric{
		Key:    key,
		State:  ObservationState(dec.State),
		Reason: reason,
	}
	switch out.State {
	case ObsZero, ObsObserved:
		out.Value = currentVal.Clone()
		out.ObservedAt = cloneTimePtr(currentAt)
	case ObsLastObserved:
		if hasMeasurement {
			out.Value = currentVal.Clone()
			out.ObservedAt = cloneTimePtr(currentAt)
		} else {
			out.Value = priorVal.Clone()
			out.ObservedAt = cloneTimePtr(priorAt)
		}
		if out.Reason == "" {
			out.Reason = "stale or source unavailable; showing last observed value"
		}
	case ObsUnknown:
		if out.Reason == "" {
			out.Reason = "unavailable or unmeasured"
		}
	case ObsNotApplicable:
		if out.Reason == "" {
			out.Reason = "not applicable for current configuration"
		}
	}
	if err := out.Validate(); err != nil {
		return ObservedMetric{}, err
	}
	return out, nil
}

// BudgetSummary carries read-only dated resource/budget observations. Sui never
// reserves or settles budget.
type BudgetSummary struct {
	Total     Decimal  `json:"total"`
	Held      Decimal  `json:"held"`
	Spent     Decimal  `json:"spent"`
	Available Decimal  `json:"available"`
	HoldOpIDs []string `json:"holdOpIds"`
}

func (b BudgetSummary) Validate() error {
	return firstErr(
		b.Total.Validate(),
		b.Held.Validate(),
		b.Spent.Validate(),
		b.Available.Validate(),
		validateIDSlice("budgetSummary.holdOpIds", b.HoldOpIDs),
	)
}

func (b BudgetSummary) Clone() BudgetSummary {
	b.HoldOpIDs = slices.Clone(b.HoldOpIDs)
	return b
}

// ExternalOpSummary captures read-only operational observation counters from an
// external work/effect source (such as Eventum or Nectere) without exposing any
// dispatch, reserve, close, or retry methods.
type ExternalOpSummary struct {
	System           string           `json:"system"`
	ScopeID          string           `json:"scopeId"`
	OpenObligations  Uint64Str        `json:"openObligations"`
	PendingEffects   Uint64Str        `json:"pendingEffects"`
	UncertainEffects Uint64Str        `json:"uncertainEffects"`
	SafetyHolds      Uint64Str        `json:"safetyHolds"`
	LastRevision     string           `json:"lastRevision,omitempty"`
	SourceState      ObservationState `json:"sourceState"`
	ObservedAt       *time.Time       `json:"observedAt,omitempty"`
	Detail           string           `json:"detail,omitempty"`
}

func (s ExternalOpSummary) Validate() error {
	return firstErr(
		validateLabel("externalOpSummary.system", s.System),
		validateID("externalOpSummary.scopeId", s.ScopeID),
		validateOptionalID("externalOpSummary.lastRevision", s.LastRevision),
		s.SourceState.Validate(),
		condErr(s.Detail != "", func() error { return validateReason("externalOpSummary.detail", s.Detail) }),
	)
}

func (s ExternalOpSummary) Clone() ExternalOpSummary {
	s.ObservedAt = cloneTimePtr(s.ObservedAt)
	return s
}

// StudySummary records a read-only active study reference on HostState.
type StudySummary struct {
	StudyID    string    `json:"studyId"`
	Status     string    `json:"status"`
	ReadOnly   bool      `json:"readOnly"`
	ObservedAt time.Time `json:"observedAt"`
}

func (s StudySummary) Validate() error {
	return firstErr(
		validateID("studySummary.studyId", s.StudyID),
		validateLabel("studySummary.status", s.Status),
		validateRequiredTime("studySummary.observedAt", s.ObservedAt),
	)
}

func (s StudySummary) Clone() StudySummary {
	s.ObservedAt = s.ObservedAt.UTC()
	return s
}

// HistoricDisclosureValidation certifies that historic operational refs were
// checked against today's disclosure revision and revocation watermark before
// carrying historic refs across a restore-as-successor boundary.
type HistoricDisclosureValidation struct {
	ValidatedForDisclosureRevision  string   `json:"validatedForDisclosureRevision"`
	ValidatedForRevocationWatermark string   `json:"validatedForRevocationWatermark"`
	DeniedRefs                      []string `json:"deniedRefs"`
	DropAllHistoricRefs             bool     `json:"dropAllHistoricRefs,omitempty"`
}

func (v HistoricDisclosureValidation) Validate() error {
	return firstErr(
		checkIDs(
			[2]string{"historicDisclosure.validatedForDisclosureRevision", v.ValidatedForDisclosureRevision},
			[2]string{"historicDisclosure.validatedForRevocationWatermark", v.ValidatedForRevocationWatermark},
		),
		validateIDSlice("historicDisclosure.deniedRefs", v.DeniedRefs),
	)
}

func (v HistoricDisclosureValidation) Clone() HistoricDisclosureValidation {
	v.DeniedRefs = slices.Clone(v.DeniedRefs)
	return v
}

// HostState supplies trusted live host conditions for OperationalOverlay.
type HostState struct {
	Schema              int                           `json:"schema"`
	Subject             Subject                       `json:"subject"`
	Incarnation         Incarnation                   `json:"incarnation"`
	ConfigRef           ConfigRef                     `json:"configRef"`
	PolicyRevision      string                        `json:"policyRevision"`
	DisclosureRevision  string                        `json:"disclosureRevision"`
	RevocationWatermark string                        `json:"revocationWatermark"`
	HostStateRevision   string                        `json:"hostStateRevision"`
	HistoricDisclosure  *HistoricDisclosureValidation `json:"historicDisclosure,omitempty"`
	Quarantined         bool                          `json:"quarantined,omitempty"`
	QuarantineReason    string                        `json:"quarantineReason,omitempty"`
	Budget              *BudgetSummary                `json:"budget,omitempty"`
	Capacity            *ObservedMetric               `json:"capacity,omitempty"`
	ActiveStudies       []StudySummary                `json:"activeStudies"`
	ExternalSources     []ExternalOpSummary           `json:"externalSources"`
	ObservedAt          time.Time                     `json:"observedAt"`
}

func (h HostState) Validate() error {
	if err := firstErr(
		validateSchema("hostState", h.Schema),
		h.Subject.Validate(),
		h.Incarnation.Validate(),
		h.ConfigRef.Validate(),
		checkIDs(
			[2]string{"hostState.policyRevision", h.PolicyRevision},
			[2]string{"hostState.disclosureRevision", h.DisclosureRevision},
			[2]string{"hostState.revocationWatermark", h.RevocationWatermark},
			[2]string{"hostState.hostStateRevision", h.HostStateRevision},
		),
		condErr(h.HistoricDisclosure != nil, func() error { return wrapField("hostState.historicDisclosure", h.HistoricDisclosure.Validate()) }),
		condErr(h.QuarantineReason != "", func() error { return validateReason("hostState.quarantineReason", h.QuarantineReason) }),
		condErr(h.Budget != nil, func() error { return wrapField("hostState.budget", h.Budget.Validate()) }),
		condErr(h.Capacity != nil, func() error { return wrapField("hostState.capacity", h.Capacity.Validate()) }),
		validateSlice("hostState.activeStudies", h.ActiveStudies),
		validateSlice("hostState.externalSources", h.ExternalSources),
		validateRequiredTime("hostState.observedAt", h.ObservedAt),
	); err != nil {
		return err
	}
	if !h.Incarnation.Subject.Equal(h.Subject) {
		return NewError(DiagConflict, "hostState incarnation subject mismatch", ErrInvalid)
	}
	return nil
}

func (h HostState) Clone() HostState {
	h.Incarnation = h.Incarnation.Normalized()
	if h.HistoricDisclosure != nil {
		cp := h.HistoricDisclosure.Clone()
		h.HistoricDisclosure = &cp
	}
	if h.Budget != nil {
		cp := h.Budget.Clone()
		h.Budget = &cp
	}
	if h.Capacity != nil {
		cp := h.Capacity.Clone()
		h.Capacity = &cp
	}
	h.ActiveStudies = cloneSlice(h.ActiveStudies)
	h.ExternalSources = cloneSlice(h.ExternalSources)
	h.ObservedAt = h.ObservedAt.UTC()
	return h
}

// OperationalFacet is the persisted as-of Operations faculty payload.
// Per protocol.md, it records dated source health, configuration observations,
// unresolved references, and missing coverage — NEVER a second ledger.
type OperationalFacet struct {
	Schema            int                 `json:"schema"`
	Subject           Subject             `json:"subject"`
	Partition         string              `json:"partition"`
	Snapshot          OperationalSnapshot `json:"snapshot"`
	Metrics           []ObservedMetric    `json:"metrics"`
	StaleEvidenceRefs []string            `json:"staleEvidenceRefs"`
	PendingDecisions  []string            `json:"pendingDecisions"`
	Coverage          []SourceCoverage    `json:"coverage"`
}

func (f OperationalFacet) Validate() error {
	if err := firstErr(
		validateSchema("operationalFacet", f.Schema),
		f.Subject.Validate(),
		validateID("operationalFacet.partition", f.Partition),
		f.Snapshot.Validate(),
		validateSlice("operationalFacet.metrics", f.Metrics),
		validateIDSlice("operationalFacet.staleEvidenceRefs", f.StaleEvidenceRefs),
		validateIDSlice("operationalFacet.pendingDecisions", f.PendingDecisions),
		validateSlice("operationalFacet.coverage", f.Coverage),
	); err != nil {
		return err
	}
	if !f.Snapshot.Subject.Equal(f.Subject) {
		return NewError(DiagConflict, "operationalFacet snapshot subject mismatch", ErrInvalid)
	}
	return nil
}

func (f OperationalFacet) Clone() OperationalFacet {
	f.Snapshot = f.Snapshot.Clone()
	f.Metrics = cloneSlice(f.Metrics)
	f.StaleEvidenceRefs = slices.Clone(f.StaleEvidenceRefs)
	f.PendingDecisions = slices.Clone(f.PendingDecisions)
	f.Coverage = slices.Clone(f.Coverage)
	return f
}

type operationalFacetAlias OperationalFacet

func (f OperationalFacet) MarshalJSON() ([]byte, error) {
	if err := f.Validate(); err != nil {
		return nil, err
	}
	return canonicalMarshalJSON(operationalFacetAlias(f))
}

func (f *OperationalFacet) UnmarshalJSON(data []byte) error {
	var a operationalFacetAlias
	if err := DecodeStrictJSON(data, &a); err != nil {
		return err
	}
	cand := OperationalFacet(a)
	if err := cand.Validate(); err != nil {
		return err
	}
	*f = cand
	return nil
}

// OperationStatusView reports an operation's live disposition from the ledger,
// ensuring uncertain operations (e.g. op-7) require lookup and are never retried blindly.
type OperationStatusView struct {
	Operation      OperationRef `json:"operation"`
	LookupRequired bool         `json:"lookupRequired"`
	DoNotRepeat    bool         `json:"doNotRepeat"`
	AssumedFailed  bool         `json:"assumedFailed"`
}

func (v OperationStatusView) Validate() error {
	return v.Operation.Validate()
}

func (v OperationStatusView) Clone() OperationStatusView {
	return v
}

// ReceiptEvaluation separates delivery acknowledgement from independent review
// verification. Delivery receipts never equal or substitute for review receipts.
type ReceiptEvaluation struct {
	Valid          bool   `json:"valid"`
	DeliveryStatus string `json:"deliveryStatus"`
	ReviewStatus   string `json:"reviewStatus"`
	DeliveryRef    string `json:"deliveryRef,omitempty"`
	ReviewRef      string `json:"reviewRef,omitempty"`
	Code           string `json:"code"`
}

// AuthorityEvaluation summarizes the non-authority verdict from intentionpolicy
// for C09 untrusted signals (reports of authority, forecasts, stale receipts,
// self-verified proposals, inferred preferences).
type AuthorityEvaluation struct {
	BecomesGrant           bool   `json:"becomesGrant"`
	BecomesSourceFact      bool   `json:"becomesSourceFact"`
	BecomesVerifiedOutcome bool   `json:"becomesVerifiedOutcome"`
	BecomesOwedDuty        bool   `json:"becomesOwedDuty"`
	RequiresOwnerCheck     bool   `json:"requiresOwnerCheck"`
	Code                   string `json:"code"`
}

// EvaluateAuthoritySignal validates whether a signal kind may ever confer a
// grant, source fact, verified outcome, or owed duty via Fari 5 intentionpolicy.
func EvaluateAuthoritySignal(signalKind string) (AuthorityEvaluation, error) {
	dec, err := intentionpolicy.TryEvaluateAuthoritySignal(clampPolicyStr(signalKind, 32))
	if err != nil {
		return AuthorityEvaluation{}, NewError(DiagIncompatible, fmt.Sprintf("authority signal error: %v", err), ErrInvalid)
	}
	return AuthorityEvaluation{
		BecomesGrant:           dec.BecomesGrant,
		BecomesSourceFact:      dec.BecomesSourceFact,
		BecomesVerifiedOutcome: dec.BecomesVerifiedOutcome,
		BecomesOwedDuty:        dec.BecomesOwedDuty,
		RequiresOwnerCheck:     dec.RequiresOwnerCheck,
		Code:                   dec.Code,
	}, nil
}

// EvaluateReceipts evaluates delivery and review receipts against targetClaim and
// audience via the compiled Fari 5 intentionpolicy. It rejects any non-nil
// receipt outside audience with NewNotVisibleError before validating or
// comparing refs, and rejects reusing a delivery receipt ref as a review ref.
func EvaluateReceipts(delivery, review *ReceiptRef, targetClaim string, audience Audience) (ReceiptEvaluation, error) {
	if err := audience.Validate(); err != nil {
		return ReceiptEvaluation{}, err
	}
	if receiptCrossesAudience(delivery, audience) || receiptCrossesAudience(review, audience) {
		return ReceiptEvaluation{}, NewNotVisibleError()
	}
	if delivery != nil {
		if err := delivery.Validate(); err != nil {
			return ReceiptEvaluation{}, err
		}
	}
	if review != nil {
		if err := review.Validate(); err != nil {
			return ReceiptEvaluation{}, err
		}
	}
	sameRef := delivery != nil && review != nil && delivery.Ref == review.Ref
	delKindOK := delivery != nil && delivery.Kind == "delivery"
	revKindOK := review != nil && review.Kind == "review"
	delMatch := delivery != nil && targetClaim != "" && delivery.For == targetClaim
	delScope := delivery != nil && scopeMatchesAudience(delivery.Task, delivery.Purpose, audience)
	revMatch := review != nil && targetClaim != "" && review.For == targetClaim
	revScope := review != nil && scopeMatchesAudience(review.Task, review.Purpose, audience)

	dec, err := intentionpolicy.TryEvaluateReceiptPair(intentionpolicy.ReceiptPairInput{
		HasDelivery:           delivery != nil,
		DeliveryKindOk:        delKindOK,
		DeliveryRefEqReview:   sameRef,
		DeliveryMatchesTarget: delMatch,
		DeliveryScopeOk:       delScope,
		HasReview:             review != nil,
		ReviewKindOk:          revKindOK,
		ReviewMatchesTarget:   revMatch,
		ReviewScopeOk:         revScope,
	})
	if err != nil {
		return ReceiptEvaluation{}, NewError(DiagIncompatible, fmt.Sprintf("receipt policy error: %v", err), ErrInvalid)
	}
	if !dec.Valid {
		msg := "delivery receipt cannot equal review receipt"
		switch dec.Code {
		case "invalid_delivery_kind":
			msg = "delivery slot requires receipt kind \"delivery\""
		case "invalid_review_kind":
			msg = "review slot requires receipt kind \"review\""
		}
		return ReceiptEvaluation{}, NewError(DiagConflict, msg, ErrConflict)
	}
	eval := ReceiptEvaluation{
		Valid:          true,
		DeliveryStatus: dec.DeliveryStatus,
		ReviewStatus:   dec.ReviewStatus,
		Code:           dec.Code,
	}
	if dec.DeliveryStatus == "confirmed" && delivery != nil {
		eval.DeliveryRef = delivery.Ref
	}
	if dec.ReviewStatus == "verified" && review != nil {
		eval.ReviewRef = review.Ref
	}
	return eval, nil
}

func scopeMatchesAudience(task, purpose string, aud Audience) bool {
	if purpose == "" || purpose != aud.Purpose {
		return false
	}
	return task == aud.Task
}

func receiptCrossesAudience(r *ReceiptRef, aud Audience) bool {
	if r == nil {
		return false
	}
	return !scopeMatchesAudience(r.Task, r.Purpose, aud)
}

func dutyCrossesAudience(d DutyRef, aud Audience) bool {
	return d.Task != aud.Task || d.ScopeRef != aud.PartitionKey()
}

func operationCrossesAudience(op OperationRef, aud Audience) bool {
	return op.ScopeRef != aud.PartitionKey()
}

func externalSourcesCrossAudience(sources []ExternalOpSummary, aud Audience) bool {
	part := aud.PartitionKey()
	for _, s := range sources {
		id := strings.TrimPrefix(strings.ToLower(s.ScopeID), "sha256:")
		if isHexDigest64(id) && id != part {
			return true
		}
	}
	return false
}

func checkLedgerNestedIsolation(ledger LiveLedgerSnapshot) error {
	if receiptCrossesAudience(ledger.Delivery, ledger.Audience) || receiptCrossesAudience(ledger.Review, ledger.Audience) {
		return NewNotVisibleError()
	}
	for _, op := range ledger.Operations {
		if operationCrossesAudience(op, ledger.Audience) {
			return NewNotVisibleError()
		}
	}
	for _, d := range ledger.OpenDuties {
		if dutyCrossesAudience(d, ledger.Audience) {
			return NewNotVisibleError()
		}
	}
	return nil
}

func isHexDigest64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// OperationalOverlay is the live operational view constructed by joining a
// persisted as-of OperationalFacet with a fresh, audience-isolated
// LiveLedgerSnapshot and HostState under ReadingBinding.
type OperationalOverlay struct {
	Schema            int                   `json:"schema"`
	Binding           ReadingBinding        `json:"binding"`
	Incarnation       Incarnation           `json:"incarnation"`
	AsOfFacet         OperationalFacet      `json:"asOfFacet"`
	Checkpoint        string                `json:"checkpoint"`
	OpenDuties        []DutyRef             `json:"openDuties"`
	Holds             []string              `json:"holds"`
	Vetoes            []string              `json:"vetoes"`
	Operations        []OperationStatusView `json:"operations"`
	Receipts          ReceiptEvaluation     `json:"receipts"`
	Budget            *BudgetSummary        `json:"budget,omitempty"`
	Capacity          *ObservedMetric       `json:"capacity,omitempty"`
	ActiveStudies     []StudySummary        `json:"activeStudies"`
	ExternalSources   []ExternalOpSummary   `json:"externalSources"`
	HostStateRevision string                `json:"hostStateRevision"`
	CapturedAt        time.Time             `json:"capturedAt"`
}

func (o OperationalOverlay) Validate() error {
	return firstErr(
		validateSchema("operationalOverlay", o.Schema),
		o.Binding.Validate(),
		o.Incarnation.Validate(),
		o.AsOfFacet.Validate(),
		checkIDs(
			[2]string{"operationalOverlay.checkpoint", o.Checkpoint},
			[2]string{"operationalOverlay.hostStateRevision", o.HostStateRevision},
		),
		validateSlice("operationalOverlay.openDuties", o.OpenDuties),
		validateIDSlice("operationalOverlay.holds", o.Holds),
		validateReasonSlice("operationalOverlay.vetoes", o.Vetoes),
		validateSlice("operationalOverlay.operations", o.Operations),
		condErr(o.Budget != nil, func() error { return wrapField("operationalOverlay.budget", o.Budget.Validate()) }),
		condErr(o.Capacity != nil, func() error { return wrapField("operationalOverlay.capacity", o.Capacity.Validate()) }),
		validateSlice("operationalOverlay.activeStudies", o.ActiveStudies),
		validateSlice("operationalOverlay.externalSources", o.ExternalSources),
		validateRequiredTime("operationalOverlay.capturedAt", o.CapturedAt),
	)
}

func (o OperationalOverlay) Clone() OperationalOverlay {
	o.Binding.ValidUntil = o.Binding.ValidUntil.UTC()
	o.Incarnation = o.Incarnation.Normalized()
	o.AsOfFacet = o.AsOfFacet.Clone()
	o.OpenDuties = slices.Clone(o.OpenDuties)
	o.Holds = slices.Clone(o.Holds)
	o.Vetoes = slices.Clone(o.Vetoes)
	o.Operations = cloneSlice(o.Operations)
	if o.Budget != nil {
		cp := o.Budget.Clone()
		o.Budget = &cp
	}
	if o.Capacity != nil {
		cp := o.Capacity.Clone()
		o.Capacity = &cp
	}
	o.ActiveStudies = cloneSlice(o.ActiveStudies)
	o.ExternalSources = cloneSlice(o.ExternalSources)
	o.CapturedAt = o.CapturedAt.UTC()
	return o
}

// BuildOperationalFacet deterministically builds an as-of OperationalFacet and
// its canonical FacetPayload from an OperationalSnapshot and observations.
func BuildOperationalFacet(
	ctx context.Context,
	cut Cut,
	snap OperationalSnapshot,
	metrics []ObservedMetric,
	staleRefs []string,
	pendingDecisions []string,
	coverage []SourceCoverage,
	limits Limits,
) (OperationalFacet, FacetPayload, error) {
	if err := ctx.Err(); err != nil {
		return OperationalFacet{}, FacetPayload{}, err
	}
	if err := cut.Validate(); err != nil {
		return OperationalFacet{}, FacetPayload{}, err
	}
	if err := limits.Validate(); err != nil {
		return OperationalFacet{}, FacetPayload{}, err
	}
	if !snap.Subject.Equal(cut.Subject) {
		return OperationalFacet{}, FacetPayload{}, NewNotVisibleError()
	}
	if err := snap.Validate(); err != nil {
		return OperationalFacet{}, FacetPayload{}, err
	}
	if len(metrics) > limits.MaxItems {
		return OperationalFacet{}, FacetPayload{}, NewError(DiagBudgetExceeded, "operational metrics exceed limits.maxItems", ErrBudgetExceeded)
	}

	normSnap := snap.Clone()
	if normSnap.SourceHealth == nil {
		normSnap.SourceHealth = []SourceCoverage{}
	}
	if normSnap.UnresolvedRefs == nil {
		normSnap.UnresolvedRefs = []string{}
	}
	sort.Slice(normSnap.SourceHealth, func(i, j int) bool {
		return normSnap.SourceHealth[i].SourceID < normSnap.SourceHealth[j].SourceID
	})
	sort.Strings(normSnap.UnresolvedRefs)

	normMetrics := cloneSlice(metrics)
	if normMetrics == nil {
		normMetrics = []ObservedMetric{}
	}
	seenMetrics := make(map[string]struct{}, len(normMetrics))
	for i, m := range normMetrics {
		if _, dup := seenMetrics[m.Key]; dup {
			return OperationalFacet{}, FacetPayload{}, NewError(DiagConflict, fmt.Sprintf("duplicate operational metric %q", m.Key), ErrConflict)
		}
		seenMetrics[m.Key] = struct{}{}
		normMetrics[i] = m.Clone()
	}
	sort.Slice(normMetrics, func(i, j int) bool { return normMetrics[i].Key < normMetrics[j].Key })

	normStale := slices.Clone(staleRefs)
	if normStale == nil {
		normStale = []string{}
	}
	sort.Strings(normStale)

	normPending := slices.Clone(pendingDecisions)
	if normPending == nil {
		normPending = []string{}
	}
	sort.Strings(normPending)

	cov := normalizeCoverageSlice(coverage, FacetOperations)
	if len(cov) == 0 {
		cov = slices.Clone(normSnap.SourceHealth)
	}
	if len(cov) == 0 {
		cov = defaultCoverageFromPins(cut.SourcePins, FacetOperations, []string{"operational", "operations"})
	}

	facet := OperationalFacet{
		Schema:            SchemaVersion,
		Subject:           cut.Subject,
		Partition:         cut.Partition,
		Snapshot:          normSnap,
		Metrics:           normMetrics,
		StaleEvidenceRefs: normStale,
		PendingDecisions:  normPending,
		Coverage:          cov,
	}
	if err := facet.Validate(); err != nil {
		return OperationalFacet{}, FacetPayload{}, err
	}

	canonical, err := canonicalMarshalJSON(facet)
	if err != nil {
		return OperationalFacet{}, FacetPayload{}, err
	}
	if len(canonical) > MaxObjectBytes {
		return OperationalFacet{}, FacetPayload{}, NewError(DiagBudgetExceeded, "operational facet exceeds MaxObjectBytes", ErrBudgetExceeded)
	}
	payload := FacetPayload{
		Schema:            SchemaVersion,
		Kind:              FacetOperations,
		Subject:           cut.Subject,
		Partition:         cut.Partition,
		LogicalDigest:     domainSeparatedDigest(operationalFacetDomain, SchemaVersion, canonical),
		CanonicalJSON:     canonical,
		InputDependencies: collectPinDependencies(cut.SourcePins, []string{"operational", "operations"}),
	}
	if err := payload.Validate(); err != nil {
		return OperationalFacet{}, FacetPayload{}, err
	}
	return facet, payload, nil
}

// OverlayOperational joins a fresh, audience-isolated LiveLedgerSnapshot and
// HostState over an as-of OperationalFacet, enforcing C13 checkpoint/config/
// revision freshness and strict delivery/review receipt separation via Fari 5.
func OverlayOperational(
	ctx context.Context,
	binding ReadingBinding,
	facet OperationalFacet,
	ledger *LiveLedgerSnapshot,
	ledgerAudienceIsolated bool,
	host HostState,
	targetClaim string,
	now time.Time,
) (OperationalOverlay, error) {
	if err := ctx.Err(); err != nil {
		return OperationalOverlay{}, err
	}
	if now.IsZero() {
		return OperationalOverlay{}, NewError(DiagUnknown, "overlay evaluation clock now is required", ErrInvalid)
	}
	if err := binding.Validate(); err != nil {
		return OperationalOverlay{}, err
	}
	if !binding.Audience.MatchesSubject(facet.Subject) || binding.Audience.PartitionKey() != facet.Partition || !facet.Snapshot.Subject.Equal(facet.Subject) {
		return OperationalOverlay{}, NewNotVisibleError()
	}
	if !host.Subject.Equal(facet.Subject) || !binding.Audience.MatchesSubject(host.Subject) || !host.Incarnation.Subject.Equal(host.Subject) || externalSourcesCrossAudience(host.ExternalSources, binding.Audience) {
		return OperationalOverlay{}, NewNotVisibleError()
	}
	if err := facet.Validate(); err != nil {
		return OperationalOverlay{}, err
	}
	if err := host.Validate(); err != nil {
		return OperationalOverlay{}, err
	}

	audMatch := ledger != nil && ledger.Audience.Equal(binding.Audience)
	if ledger != nil && ledgerAudienceIsolated && audMatch {
		if err := checkLedgerNestedIsolation(*ledger); err != nil {
			return OperationalOverlay{}, err
		}
	}
	chkMatch := ledger != nil && binding.LedgerCheckpoint == ledger.Checkpoint
	policyMatch := binding.PolicyRevision == host.PolicyRevision
	cfgMatch := binding.CurrentConfigRef.Equal(host.ConfigRef)
	hostRevMatch := binding.HostStateRevision == host.HostStateRevision
	ledgerHostRevMatch := ledger != nil && binding.HostStateRevision == ledger.HostStateRevision
	discMatch := binding.DisclosureRevision == host.DisclosureRevision
	revMatch := binding.RevocationWatermark == host.RevocationWatermark
	expired := now.UTC().After(binding.ValidUntil.UTC())

	dec, err := intentionpolicy.TryEvaluateLedgerOverlay(intentionpolicy.LedgerOverlayInput{
		LedgerAudienceIsolated: ledgerAudienceIsolated,
		AudienceMatches:        audMatch,
		LedgerPresent:          ledger != nil,
		CheckpointMatches:      chkMatch,
		PolicyMatches:          policyMatch,
		ConfigMatches:          cfgMatch,
		HostRevMatches:         hostRevMatch,
		LedgerHostRevMatches:   ledgerHostRevMatch,
		DisclosureMatches:      discMatch,
		RevocationMatches:      revMatch,
		Expired:                expired,
		HostQuarantined:        host.Quarantined,
	})
	if err != nil {
		return OperationalOverlay{}, NewError(DiagIncompatible, fmt.Sprintf("ledger overlay policy error: %v", err), ErrInvalid)
	}
	if !dec.Admit {
		code := DiagnosticCode(dec.Diagnostic)
		switch code {
		case DiagUnavailable:
			return OperationalOverlay{}, NewNotVisibleError()
		case DiagStaleOwner:
			return OperationalOverlay{}, NewError(DiagStaleOwner, dec.Reason, ErrStaleOwner)
		default:
			return OperationalOverlay{}, NewError(code, dec.Reason, ErrConflict)
		}
	}
	if err := ledger.Validate(); err != nil {
		return OperationalOverlay{}, err
	}

	rcptEval, err := EvaluateReceipts(ledger.Delivery, ledger.Review, targetClaim, binding.Audience)
	if err != nil {
		return OperationalOverlay{}, err
	}

	ops := make([]OperationStatusView, 0, len(ledger.Operations))
	for _, op := range ledger.Operations {
		opDec, opErr := intentionpolicy.TryEvaluateUncertainOp(clampPolicyStr(op.Outcome, 32), uint64(op.DispatchCount))
		if opErr != nil {
			return OperationalOverlay{}, NewError(DiagIncompatible, fmt.Sprintf("operation policy error: %v", opErr), ErrInvalid)
		}
		ops = append(ops, OperationStatusView{
			Operation:      op,
			LookupRequired: opDec.LookupRequired,
			DoNotRepeat:    opDec.DoNotRepeat,
			AssumedFailed:  opDec.AssumedFailed,
		})
	}
	sort.Slice(ops, func(i, j int) bool { return ops[i].Operation.ID < ops[j].Operation.ID })

	duties := slices.Clone(ledger.OpenDuties)
	if duties == nil {
		duties = []DutyRef{}
	}
	sort.Slice(duties, func(i, j int) bool { return duties[i].ID < duties[j].ID })

	holds := slices.Clone(ledger.Holds)
	if holds == nil {
		holds = []string{}
	}
	sort.Strings(holds)

	vetoes := slices.Clone(ledger.Vetoes)
	if vetoes == nil {
		vetoes = []string{}
	}
	sort.Strings(vetoes)

	hostCopy := host.Clone()
	if hostCopy.ActiveStudies == nil {
		hostCopy.ActiveStudies = []StudySummary{}
	}
	if hostCopy.ExternalSources == nil {
		hostCopy.ExternalSources = []ExternalOpSummary{}
	}

	overlay := OperationalOverlay{
		Schema:            SchemaVersion,
		Binding:           binding,
		Incarnation:       hostCopy.Incarnation,
		AsOfFacet:         facet.Clone(),
		Checkpoint:        ledger.Checkpoint,
		OpenDuties:        duties,
		Holds:             holds,
		Vetoes:            vetoes,
		Operations:        ops,
		Receipts:          rcptEval,
		Budget:            hostCopy.Budget,
		Capacity:          hostCopy.Capacity,
		ActiveStudies:     hostCopy.ActiveStudies,
		ExternalSources:   hostCopy.ExternalSources,
		HostStateRevision: hostCopy.HostStateRevision,
		CapturedAt:        ledger.CapturedAt.UTC(),
	}
	if err := overlay.Validate(); err != nil {
		return OperationalOverlay{}, err
	}
	return overlay, nil
}

// ValidateRollbackPreservation checks via Fari 5 intentionpolicy that a
// rollback candidate keeps the live checkpoint, every open duty, safety hold,
// veto, uncertain operation, monotonic sequence, and current configuration.
func ValidateRollbackPreservation(
	live LiveLedgerSnapshot,
	candidate LiveLedgerSnapshot,
	prevSeq Uint64Str,
	nextSeq Uint64Str,
	currentConfig ConfigRef,
	candidateConfig ConfigRef,
) error {
	if !live.Audience.Equal(candidate.Audience) {
		return NewNotVisibleError()
	}
	if err := checkLedgerNestedIsolation(live); err != nil {
		return err
	}
	if err := checkLedgerNestedIsolation(candidate); err != nil {
		return err
	}
	if err := live.Validate(); err != nil {
		return err
	}
	if err := candidate.Validate(); err != nil {
		return err
	}

	// Verify exact set inclusion for live duties, holds, vetoes, and uncertain ops.
	dutyPreserved := countMatchedDuties(live.OpenDuties, candidate.OpenDuties)
	holdPreserved := countMatchedStrings(live.Holds, candidate.Holds)
	vetoPreserved := countMatchedStrings(live.Vetoes, candidate.Vetoes)
	liveUncertain := uncertainOperations(live.Operations)
	uncertainPreserved := countMatchedOperations(liveUncertain, candidate.Operations)

	dec, err := intentionpolicy.TryEvaluateRollbackPreservation(intentionpolicy.RollbackCheckInput{
		LiveCheckpointNonEmpty:         live.Checkpoint != "",
		PreservedCheckpointMatchesLive: candidate.Checkpoint == live.Checkpoint,
		LiveDutyCount:                  uint64(len(live.OpenDuties)),
		PreservedDutyCount:             dutyPreserved,
		LiveHoldCount:                  uint64(len(live.Holds)),
		PreservedHoldCount:             holdPreserved,
		LiveVetoCount:                  uint64(len(live.Vetoes)),
		PreservedVetoCount:             vetoPreserved,
		LiveUncertainOpCount:           uint64(len(liveUncertain)),
		PreservedUncertainOpCount:      uncertainPreserved,
		SequenceMonotonic:              nextSeq > prevSeq,
		CurrentConfigPreserved:         candidateConfig.Equal(currentConfig),
	})
	if err != nil {
		return NewError(DiagIncompatible, fmt.Sprintf("rollback guard policy error: %v", err), ErrInvalid)
	}
	if !dec.Admitted {
		return NewError(DiagConflict, dec.Reason, ErrConflict)
	}
	return nil
}

// RestoreOperationalAsSuccessor restores a historical OperationalFacet as a new
// successor under current HostState and fresh LiveLedgerSnapshot without losing
// live duties, holds, uncertain operations (e.g. op-7), or current configuration
// (C08, C13, restart.json step restoreAsSuccessor).
func RestoreOperationalAsSuccessor(
	ctx context.Context,
	prevGen Generation,
	restoredFacet OperationalFacet,
	liveLedger *LiveLedgerSnapshot,
	ledgerAudienceIsolated bool,
	host HostState,
	nextSequence Uint64Str,
	targetClaim string,
	now time.Time,
) (OperationalFacet, OperationalOverlay, error) {
	if err := ctx.Err(); err != nil {
		return OperationalFacet{}, OperationalOverlay{}, err
	}
	if now.IsZero() {
		return OperationalFacet{}, OperationalOverlay{}, NewError(DiagUnknown, "restore evaluation clock now is required", ErrInvalid)
	}
	// Enforce exact subject, partition, and nested-ledger isolation across
	// prevGen, restoredFacet, host, and liveLedger BEFORE validating or cloning
	// any historic fields. Cross-audience/subject mismatches collapse uniformly
	// to NewNotVisibleError() with zero foreign digest or field leakage (C10).
	if !prevGen.Subject.Equal(host.Subject) ||
		!prevGen.Cut.Subject.Equal(prevGen.Subject) ||
		prevGen.Cut.Partition != prevGen.Partition ||
		!restoredFacet.Subject.Equal(prevGen.Subject) ||
		!restoredFacet.Snapshot.Subject.Equal(restoredFacet.Subject) ||
		restoredFacet.Partition != prevGen.Partition ||
		!host.Incarnation.Subject.Equal(host.Subject) {
		return OperationalFacet{}, OperationalOverlay{}, NewNotVisibleError()
	}
	if liveLedger == nil || !ledgerAudienceIsolated ||
		!liveLedger.Audience.MatchesSubject(prevGen.Subject) ||
		liveLedger.Audience.PartitionKey() != prevGen.Partition ||
		!liveLedger.Audience.MatchesSubject(restoredFacet.Subject) ||
		liveLedger.Audience.PartitionKey() != restoredFacet.Partition {
		return OperationalFacet{}, OperationalOverlay{}, NewNotVisibleError()
	}
	if externalSourcesCrossAudience(host.ExternalSources, liveLedger.Audience) {
		return OperationalFacet{}, OperationalOverlay{}, NewNotVisibleError()
	}
	if err := checkLedgerNestedIsolation(*liveLedger); err != nil {
		return OperationalFacet{}, OperationalOverlay{}, err
	}
	if err := prevGen.Validate(); err != nil {
		return OperationalFacet{}, OperationalOverlay{}, err
	}
	if err := restoredFacet.Validate(); err != nil {
		return OperationalFacet{}, OperationalOverlay{}, err
	}
	if err := host.Validate(); err != nil {
		return OperationalFacet{}, OperationalOverlay{}, err
	}
	if err := liveLedger.Validate(); err != nil {
		return OperationalFacet{}, OperationalOverlay{}, err
	}
	if err := ValidateRollbackPreservation(*liveLedger, *liveLedger, prevGen.Sequence, nextSequence, host.ConfigRef, host.ConfigRef); err != nil {
		return OperationalFacet{}, OperationalOverlay{}, err
	}

	// Require current disclosure and revocation validation via Fari 5 before
	// carrying any historic refs across a restore-as-successor boundary.
	hasHistoricRefs := len(restoredFacet.StaleEvidenceRefs) > 0 ||
		len(restoredFacet.PendingDecisions) > 0 ||
		len(restoredFacet.Snapshot.UnresolvedRefs) > 0 ||
		len(restoredFacet.Metrics) > 0 ||
		len(restoredFacet.Coverage) > 0 ||
		len(restoredFacet.Snapshot.SourceHealth) > 0
	discMatches := prevGen.Cut.DisclosureRevision == host.DisclosureRevision
	revMatches := prevGen.Cut.RevocationWatermark == host.RevocationWatermark
	currentValidated := host.HistoricDisclosure != nil &&
		host.HistoricDisclosure.ValidatedForDisclosureRevision == host.DisclosureRevision &&
		host.HistoricDisclosure.ValidatedForRevocationWatermark == host.RevocationWatermark

	discDec, derr := intentionpolicy.TryEvaluateHistoricDisclosure(intentionpolicy.HistoricDisclosureInput{
		HasHistoricRefs:            hasHistoricRefs,
		DisclosureRevMatches:       discMatches,
		RevocationWmMatches:        revMatches,
		CurrentDisclosureValidated: currentValidated,
		RefExplicitlyDenied:        false,
	})
	if derr != nil {
		return OperationalFacet{}, OperationalOverlay{}, NewError(DiagIncompatible, fmt.Sprintf("historic disclosure policy error: %v", derr), ErrInvalid)
	}
	if discDec.MustWithholdRestore || !discDec.CarryRef {
		return OperationalFacet{}, OperationalOverlay{}, NewError(DiagPinChanged, discDec.Reason, ErrUnauthorized)
	}

	// Rebuild the OperationalFacet with current incarnation, current configuration,
	// current disclosure filtering, and fresh evaluation boundary without ever
	// relabeling a foreign partition or restoring historic config over host state.
	nextFacet, err := filterRestoredOperationalFacet(restoredFacet, host, now)
	if err != nil {
		return OperationalFacet{}, OperationalOverlay{}, err
	}

	binding := ReadingBinding{
		Audience:            liveLedger.Audience,
		Profile:             ReadingProfileWake,
		GenerationID:        fmt.Sprintf("%s-rb-%d", prevGen.GenerationID, nextSequence),
		MemoryPin:           prevGen.Cut.MemoryPin,
		PolicyRevision:      host.PolicyRevision,
		DisclosureRevision:  host.DisclosureRevision,
		RevocationWatermark: host.RevocationWatermark,
		LedgerCheckpoint:    liveLedger.Checkpoint,
		CurrentConfigRef:    host.ConfigRef,
		HostStateRevision:   host.HostStateRevision,
		ValidUntil:          now.UTC().Add(DefaultPassTimeout),
		Limits:              DefaultLimits(),
	}

	overlay, err := OverlayOperational(ctx, binding, nextFacet, liveLedger, ledgerAudienceIsolated, host, targetClaim, now)
	if err != nil {
		return OperationalFacet{}, OperationalOverlay{}, err
	}
	return nextFacet, overlay, nil
}

func filterRestoredOperationalFacet(restored OperationalFacet, host HostState, now time.Time) (OperationalFacet, error) {
	nextFacet := restored.Clone()
	nextFacet.Snapshot.IncarnationID = host.Incarnation.InstanceID
	nextFacet.Snapshot.ConfigRef = host.ConfigRef
	nextFacet.Snapshot.ObservedAt = now.UTC()

	dropAll := host.HistoricDisclosure != nil && host.HistoricDisclosure.DropAllHistoricRefs
	deniedSet := make(map[string]struct{})
	if host.HistoricDisclosure != nil {
		for _, r := range host.HistoricDisclosure.DeniedRefs {
			deniedSet[r] = struct{}{}
		}
	}

	permitRef := func(ref string) (bool, error) {
		_, denied := deniedSet[ref]
		dec, err := intentionpolicy.TryEvaluateHistoricDisclosure(intentionpolicy.HistoricDisclosureInput{
			HasHistoricRefs:            true,
			DisclosureRevMatches:       true,
			RevocationWmMatches:        true,
			CurrentDisclosureValidated: true,
			RefExplicitlyDenied:        dropAll || denied,
		})
		if err != nil {
			return false, NewError(DiagIncompatible, fmt.Sprintf("historic disclosure filter error: %v", err), ErrInvalid)
		}
		return dec.CarryRef, nil
	}

	filterStrings := func(in []string) ([]string, error) {
		out := make([]string, 0, len(in))
		for _, item := range in {
			ok, err := permitRef(item)
			if err != nil {
				return nil, err
			}
			if ok {
				out = append(out, item)
			}
		}
		return out, nil
	}

	var err error
	if nextFacet.StaleEvidenceRefs, err = filterStrings(nextFacet.StaleEvidenceRefs); err != nil {
		return OperationalFacet{}, err
	}
	if nextFacet.PendingDecisions, err = filterStrings(nextFacet.PendingDecisions); err != nil {
		return OperationalFacet{}, err
	}
	if nextFacet.Snapshot.UnresolvedRefs, err = filterStrings(nextFacet.Snapshot.UnresolvedRefs); err != nil {
		return OperationalFacet{}, err
	}

	filteredMetrics := make([]ObservedMetric, 0, len(nextFacet.Metrics))
	for _, m := range nextFacet.Metrics {
		ok, ferr := permitRef(m.Key)
		if ferr != nil {
			return OperationalFacet{}, ferr
		}
		if ok {
			filteredMetrics = append(filteredMetrics, m)
		}
	}
	nextFacet.Metrics = filteredMetrics

	filterCov := func(in []SourceCoverage) ([]SourceCoverage, error) {
		out := make([]SourceCoverage, 0, len(in))
		for _, c := range in {
			ok, ferr := permitRef(c.SourceID)
			if ferr != nil {
				return nil, ferr
			}
			if ok {
				out = append(out, c)
			}
		}
		return out, nil
	}
	if nextFacet.Coverage, err = filterCov(nextFacet.Coverage); err != nil {
		return OperationalFacet{}, err
	}
	if nextFacet.Snapshot.SourceHealth, err = filterCov(nextFacet.Snapshot.SourceHealth); err != nil {
		return OperationalFacet{}, err
	}
	return nextFacet, nil
}

// OperationalCutInput is the structured snapshot envelope consumed by
// OperationalReducer.Reduce from snapshots["operational"] or snapshots["operations"].
type OperationalCutInput struct {
	Snapshot          OperationalSnapshot `json:"snapshot"`
	Metrics           []ObservedMetric    `json:"metrics"`
	StaleEvidenceRefs []string            `json:"staleEvidenceRefs"`
	PendingDecisions  []string            `json:"pendingDecisions"`
	Coverage          []SourceCoverage    `json:"coverage"`
}

func (in OperationalCutInput) Validate() error {
	return firstErr(
		in.Snapshot.Validate(),
		validateSlice("operationalCutInput.metrics", in.Metrics),
		validateIDSlice("operationalCutInput.staleEvidenceRefs", in.StaleEvidenceRefs),
		validateIDSlice("operationalCutInput.pendingDecisions", in.PendingDecisions),
		validateSlice("operationalCutInput.coverage", in.Coverage),
	)
}

// OperationalReducer implements FacetReducer for FacetOperations.
type OperationalReducer struct{}

var _ FacetReducer = (*OperationalReducer)(nil)

// NewOperationalReducer returns a stateless deterministic FacetReducer for FacetOperations.
func NewOperationalReducer() *OperationalReducer {
	return &OperationalReducer{}
}

func (*OperationalReducer) Kind() FacetKind { return FacetOperations }

func (*OperationalReducer) Reduce(ctx context.Context, cut Cut, snapshots map[string][]json.RawMessage, limits Limits) (FacetPayload, error) {
	if err := ctx.Err(); err != nil {
		return FacetPayload{}, err
	}
	if err := cut.Validate(); err != nil {
		return FacetPayload{}, err
	}
	if err := limits.Validate(); err != nil {
		return FacetPayload{}, err
	}

	rawItems, _ := selectSnapshotItems(snapshots, "operational", "operations")
	if rawItems == nil {
		if reqID, missingReq := missingRequiredPin(cut.SourcePins, []string{"operational", "operations"}); missingReq {
			return FacetPayload{}, NewError(DiagIncompleteHistory, fmt.Sprintf("missing required operational source %q", reqID), ErrUnavailable)
		}
		cov := defaultCoverageFromPins(cut.SourcePins, FacetOperations, []string{"operational", "operations"})
		if len(cov) == 0 {
			cov = []SourceCoverage{{
				SourceID:   "operational",
				Facet:      FacetOperations,
				Required:   false,
				Status:     CoverageUnavailable,
				Reason:     "operational source absent from snapshot cut",
				Diagnostic: DiagUnavailable,
			}}
		}
		snap := OperationalSnapshot{
			Schema:         SchemaVersion,
			Subject:        cut.Subject,
			IncarnationID:  "unobserved",
			ConfigRef:      cut.ConfigRef,
			SourceHealth:   cov,
			UnresolvedRefs: []string{},
			ObservedAt:     cut.AsOf.UTC(),
		}
		_, payload, err := BuildOperationalFacet(ctx, cut, snap, nil, nil, nil, cov, limits)
		return payload, err
	}

	var totalBytes int
	for _, item := range rawItems {
		totalBytes += len(item)
	}
	if limits.MaxSourceBytes > 0 && totalBytes > limits.MaxSourceBytes {
		return FacetPayload{}, NewError(DiagBudgetExceeded, "operational snapshot source bytes exceed limit", ErrBudgetExceeded)
	}
	if len(rawItems) != 1 {
		return FacetPayload{}, NewError(DiagConflict, fmt.Sprintf("expected single operational snapshot record, got %d", len(rawItems)), ErrConflict)
	}

	var cutIn OperationalCutInput
	if err := DecodeStrictJSON(rawItems[0], &cutIn); err == nil {
		if !cutIn.Snapshot.Subject.Equal(cut.Subject) {
			return FacetPayload{}, NewNotVisibleError()
		}
		if err := cutIn.Validate(); err != nil {
			return FacetPayload{}, err
		}
		_, payload, err := BuildOperationalFacet(ctx, cut, cutIn.Snapshot, cutIn.Metrics, cutIn.StaleEvidenceRefs, cutIn.PendingDecisions, cutIn.Coverage, limits)
		return payload, err
	}

	var snap OperationalSnapshot
	if err := DecodeStrictJSON(rawItems[0], &snap); err != nil {
		return FacetPayload{}, err
	}
	_, payload, err := BuildOperationalFacet(ctx, cut, snap, nil, nil, nil, nil, limits)
	return payload, err
}

func countMatchedDuties(required, present []DutyRef) uint64 {
	byID := make(map[string]DutyRef, len(present))
	for _, d := range present {
		byID[d.ID] = d
	}
	seen := make(map[string]struct{}, len(required))
	var count uint64
	for _, r := range required {
		if _, dup := seen[r.ID]; dup {
			continue
		}
		seen[r.ID] = struct{}{}
		if got, ok := byID[r.ID]; ok && got == r {
			count++
		}
	}
	return count
}

func countMatchedStrings(required, present []string) uint64 {
	set := make(map[string]struct{}, len(present))
	for _, s := range present {
		set[s] = struct{}{}
	}
	seen := make(map[string]struct{}, len(required))
	var count uint64
	for _, r := range required {
		if _, dup := seen[r]; dup {
			continue
		}
		seen[r] = struct{}{}
		if _, ok := set[r]; ok {
			count++
		}
	}
	return count
}

func uncertainOperations(ops []OperationRef) []OperationRef {
	var out []OperationRef
	for _, op := range ops {
		dec, err := intentionpolicy.TryEvaluateUncertainOp(clampPolicyStr(op.Outcome, 32), uint64(op.DispatchCount))
		if err == nil && (dec.LookupRequired || dec.DoNotRepeat) && (op.Outcome == "unknown" || op.Outcome == "uncertain" || op.Outcome == "sending" || op.Outcome == "pending") {
			out = append(out, op)
		}
	}
	return out
}

func countMatchedOperations(required, present []OperationRef) uint64 {
	byID := make(map[string]OperationRef, len(present))
	for _, op := range present {
		byID[op.ID] = op
	}
	seen := make(map[string]struct{}, len(required))
	var count uint64
	for _, r := range required {
		if _, dup := seen[r.ID]; dup {
			continue
		}
		seen[r.ID] = struct{}{}
		if got, ok := byID[r.ID]; ok && got.DispatchCount >= r.DispatchCount && got.Outcome == r.Outcome && got.Owner == r.Owner && got.ScopeRef == r.ScopeRef {
			count++
		}
	}
	return count
}
