package self

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/ada/self/internal/capabilitypolicy"
)

// Frozen S3 capability domain constants, source keys, and coverage warnings.
const (
	DomainCapabilitiesFacet = "sui.facet.capabilities/v1"
	CapabilitiesSourceKey   = "capabilities"

	CoverageWarningMissingIdentity = "source_lacks_stable_identity"
	CoverageWarningOptionalAbsent  = "optional_source_absent"
)

// OutcomeDisposition classifies one terminal or non-terminal outcome record.
// Eligible terminal counts sum Pass + Fail + Abstain; Missing, Excluded,
// Incomplete, and Late are always tracked separately.
type OutcomeDisposition string

const (
	DispositionPass       OutcomeDisposition = "pass"
	DispositionFail       OutcomeDisposition = "fail"
	DispositionAbstain    OutcomeDisposition = "abstain"
	DispositionMissing    OutcomeDisposition = "missing"
	DispositionExcluded   OutcomeDisposition = "excluded"
	DispositionIncomplete OutcomeDisposition = "incomplete"
	DispositionLate       OutcomeDisposition = "late"
)

func (d OutcomeDisposition) Valid() bool {
	return slices.Contains([]OutcomeDisposition{
		DispositionPass, DispositionFail, DispositionAbstain,
		DispositionMissing, DispositionExcluded, DispositionIncomplete, DispositionLate,
	}, d)
}
func (d OutcomeDisposition) Validate() error { return checkEnum("outcome disposition", d, d.Valid()) }
func (d OutcomeDisposition) MarshalJSON() ([]byte, error) {
	return marshalEnum(string(d), d.Validate())
}
func (d *OutcomeDisposition) UnmarshalJSON(b []byte) error {
	return parseEnum(b, d, OutcomeDisposition.Validate)
}

var allowedIrrelevantDimensions = []string{
	"workloadDefinition", "modelProfile", "policyProfile",
	"toolProfile", "environment", "population",
}

// ValidateCompetenceKeyStrict validates k and enforces that IrrelevantDimensions
// only names configurable applicability components (never "capability" or
// "evaluationMethod").
func ValidateCompetenceKeyStrict(k CompetenceKey) error {
	if err := k.Validate(); err != nil {
		return err
	}
	seen := make(map[string]struct{}, len(k.IrrelevantDimensions))
	for _, dim := range k.IrrelevantDimensions {
		if !slices.Contains(allowedIrrelevantDimensions, dim) {
			return NewError(DiagIncompatible, fmt.Sprintf("competenceKey.irrelevantDimensions cannot bypass %q", dim), ErrInvalid)
		}
		if _, dup := seen[dim]; dup {
			return NewError(DiagConflict, fmt.Sprintf("duplicate irrelevant dimension %q", dim), ErrConflict)
		}
		seen[dim] = struct{}{}
	}
	return nil
}

// normalizeCompetenceKey returns a canonical clone of k with sorted unique
// IrrelevantDimensions.
func normalizeCompetenceKey(k CompetenceKey) CompetenceKey {
	cp := k.Clone()
	cp.IrrelevantDimensions = sortedUniqueStrings(cp.IrrelevantDimensions)
	return cp
}

// compareCompetenceKeys compares two competence keys in canonical order.
func compareCompetenceKeys(a, b CompetenceKey) int {
	for _, pair := range [][2]string{
		{a.Capability, b.Capability},
		{a.WorkloadDefinition, b.WorkloadDefinition},
		{a.ModelProfile, b.ModelProfile},
		{a.PolicyProfile, b.PolicyProfile},
		{a.ToolProfile, b.ToolProfile},
		{a.Environment, b.Environment},
		{a.EvaluationMethod, b.EvaluationMethod},
		{a.Population, b.Population},
	} {
		if c := strings.Compare(pair[0], pair[1]); c != 0 {
			return c
		}
	}
	return slices.Compare(sortedUniqueStrings(a.IrrelevantDimensions), sortedUniqueStrings(b.IrrelevantDimensions))
}

// OutcomeDedupKey is the canonical 6-tuple deduplication key:
// (owner, study, arm, assignment, terminalGeneration, evaluatorPin).
type OutcomeDedupKey struct {
	Owner              string `json:"owner"`
	Study              string `json:"study"`
	Arm                string `json:"arm"`
	Assignment         string `json:"assignment"`
	TerminalGeneration string `json:"terminalGeneration"`
	EvaluatorPin       string `json:"evaluatorPin"`
}

func (k OutcomeDedupKey) Validate() error {
	return checkIDs(
		[2]string{"outcomeDedupKey.owner", k.Owner},
		[2]string{"outcomeDedupKey.study", k.Study},
		[2]string{"outcomeDedupKey.arm", k.Arm},
		[2]string{"outcomeDedupKey.assignment", k.Assignment},
		[2]string{"outcomeDedupKey.terminalGeneration", k.TerminalGeneration},
		[2]string{"outcomeDedupKey.evaluatorPin", k.EvaluatorPin},
	)
}

func (k OutcomeDedupKey) String() string {
	return tupleDigest("outcome-dedup", k.Owner, k.Study, k.Arm, k.Assignment, k.TerminalGeneration, k.EvaluatorPin)
}

func compareDedupKeys(a, b OutcomeDedupKey) int {
	for _, p := range [][2]string{
		{a.Owner, b.Owner}, {a.Study, b.Study}, {a.Arm, b.Arm},
		{a.Assignment, b.Assignment}, {a.TerminalGeneration, b.TerminalGeneration}, {a.EvaluatorPin, b.EvaluatorPin},
	} {
		if c := strings.Compare(p[0], p[1]); c != 0 {
			return c
		}
	}
	return 0
}

// OutcomeReceipt records one terminal or non-eligible outcome indexed by its
// 6-tuple dedup key and 8-tuple competence key.
type OutcomeReceipt struct {
	DedupKey               OutcomeDedupKey    `json:"dedupKey"`
	CohortID               string             `json:"cohortId"`
	Key                    CompetenceKey      `json:"key"`
	Disposition            OutcomeDisposition `json:"disposition"`
	TerminalAt             time.Time          `json:"terminalAt"`
	ExpiresAt              *time.Time         `json:"expiresAt,omitempty"`
	AssignmentContextMatch *bool              `json:"assignmentContextMatch,omitempty"`
	SourceID               string             `json:"sourceId"`
	SamplingWindow         string             `json:"samplingWindow"`
	Provenance             string             `json:"provenance"`
	Unit                   string             `json:"unit"`
	CostEstimate           *Decimal           `json:"costEstimate,omitempty"`
	LatencyEstimate        *Decimal           `json:"latencyEstimate,omitempty"`
	EvidenceRef            Ref                `json:"evidenceRef"`
	Limitations            []string           `json:"limitations,omitempty"`
	Revoked                bool               `json:"revoked,omitempty"`
	AuthoritySignalKind    string             `json:"authoritySignalKind,omitempty"`
	ClaimedPermission      string             `json:"claimedPermission,omitempty"`
}

func (r OutcomeReceipt) Validate() error {
	return firstErr(
		r.DedupKey.Validate(),
		validateID("outcomeReceipt.cohortId", r.CohortID),
		ValidateCompetenceKeyStrict(r.Key),
		r.Disposition.Validate(),
		validateRequiredTime("outcomeReceipt.terminalAt", r.TerminalAt),
		validateExpiresAfter("outcomeReceipt.expiresAt", r.TerminalAt, r.ExpiresAt),
		validateID("outcomeReceipt.sourceId", r.SourceID),
		validateID("outcomeReceipt.samplingWindow", r.SamplingWindow),
		validateProvenance("outcomeReceipt.provenance", r.Provenance),
		validateBoundedText("outcomeReceipt.unit", r.Unit, MaxUnitLen, true),
		validateOptDecimal("outcomeReceipt.costEstimate", r.CostEstimate),
		validateNonNegativeDecimal("outcomeReceipt.costEstimate", r.CostEstimate),
		validateOptDecimal("outcomeReceipt.latencyEstimate", r.LatencyEstimate),
		validateNonNegativeDecimal("outcomeReceipt.latencyEstimate", r.LatencyEstimate),
		wrapField("outcomeReceipt.evidenceRef", r.EvidenceRef.Validate()),
		validateReasonSlice("outcomeReceipt.limitations", r.Limitations),
		validateOptionalID("outcomeReceipt.authoritySignalKind", r.AuthoritySignalKind),
		validateOptionalID("outcomeReceipt.claimedPermission", r.ClaimedPermission),
	)
}

func (r OutcomeReceipt) Clone() OutcomeReceipt {
	r.Key = r.Key.Clone()
	r.TerminalAt = r.TerminalAt.UTC()
	r.ExpiresAt = cloneTimePtr(r.ExpiresAt)
	if r.AssignmentContextMatch != nil {
		b := *r.AssignmentContextMatch
		r.AssignmentContextMatch = &b
	}
	r.CostEstimate = r.CostEstimate.Clone()
	r.LatencyEstimate = r.LatencyEstimate.Clone()
	r.Limitations = slices.Clone(r.Limitations)
	return r
}

func (r OutcomeReceipt) assignmentOK() bool {
	return r.AssignmentContextMatch == nil || *r.AssignmentContextMatch
}

// CohortAggregate records a pre-aggregated cohort observation linked to a
// CompetenceKey. When LacksStableIdentity is true, it is never combined with
// any other aggregate and emits CoverageWarningMissingIdentity.
type CohortAggregate struct {
	CohortID            string            `json:"cohortId"`
	Key                 CompetenceKey     `json:"key"`
	Counts              CompetenceCounts  `json:"counts"`
	SamplingWindow      string            `json:"samplingWindow"`
	Provenance          string            `json:"provenance"`
	ObservedAt          time.Time         `json:"observedAt"`
	ExpiresAt           *time.Time        `json:"expiresAt,omitempty"`
	OverlapsWith        []string          `json:"overlapsWith,omitempty"`
	MemberDedupKeys     []OutcomeDedupKey `json:"memberDedupKeys,omitempty"`
	LacksStableIdentity bool              `json:"lacksStableIdentity,omitempty"`
	SourceID            string            `json:"sourceId"`
	CostEstimate        *Decimal          `json:"costEstimate,omitempty"`
	LatencyEstimate     *Decimal          `json:"latencyEstimate,omitempty"`
	Limitations         []string          `json:"limitations,omitempty"`
	EvidenceRefs        []Ref             `json:"evidenceRefs"`
	Revoked             bool              `json:"revoked,omitempty"`
}

func (c CohortAggregate) Validate() error {
	return firstErr(
		validateID("cohortAggregate.cohortId", c.CohortID),
		ValidateCompetenceKeyStrict(c.Key),
		c.Counts.Validate(),
		validateID("cohortAggregate.samplingWindow", c.SamplingWindow),
		validateProvenance("cohortAggregate.provenance", c.Provenance),
		validateRequiredTime("cohortAggregate.observedAt", c.ObservedAt),
		validateExpiresAfter("cohortAggregate.expiresAt", c.ObservedAt, c.ExpiresAt),
		validateIDSlice("cohortAggregate.overlapsWith", c.OverlapsWith),
		validateSlice("cohortAggregate.memberDedupKeys", c.MemberDedupKeys),
		validateID("cohortAggregate.sourceId", c.SourceID),
		validateOptDecimal("cohortAggregate.costEstimate", c.CostEstimate),
		validateNonNegativeDecimal("cohortAggregate.costEstimate", c.CostEstimate),
		validateOptDecimal("cohortAggregate.latencyEstimate", c.LatencyEstimate),
		validateNonNegativeDecimal("cohortAggregate.latencyEstimate", c.LatencyEstimate),
		validateReasonSlice("cohortAggregate.limitations", c.Limitations),
		validateSlice("cohortAggregate.evidenceRefs", c.EvidenceRefs),
	)
}

func (c CohortAggregate) Clone() CohortAggregate {
	c.Key = c.Key.Clone()
	c.ObservedAt = c.ObservedAt.UTC()
	c.ExpiresAt = cloneTimePtr(c.ExpiresAt)
	c.OverlapsWith = slices.Clone(c.OverlapsWith)
	c.MemberDedupKeys = slices.Clone(c.MemberDedupKeys)
	c.CostEstimate = c.CostEstimate.Clone()
	c.LatencyEstimate = c.LatencyEstimate.Clone()
	c.Limitations = slices.Clone(c.Limitations)
	c.EvidenceRefs = slices.Clone(c.EvidenceRefs)
	return c
}

// CapabilityAvailabilityInput captures a dated host inventory observation.
type CapabilityAvailabilityInput struct {
	Capability       string     `json:"capability"`
	SourceID         string     `json:"sourceId"`
	ObservedAt       time.Time  `json:"observedAt"`
	ExpiresAt        *time.Time `json:"expiresAt,omitempty"`
	SourceAvailable  bool       `json:"sourceAvailable"`
	InventoryPresent bool       `json:"inventoryPresent"`
	Degraded         bool       `json:"degraded,omitempty"`
	Cordoned         bool       `json:"cordoned,omitempty"`
	HasCapacityObs   bool       `json:"hasCapacityObs"`
	ZeroCapacity     bool       `json:"zeroCapacity,omitempty"`
	Revoked          bool       `json:"revoked,omitempty"`
	EvidenceRef      *Ref       `json:"evidenceRef,omitempty"`
}

func (a CapabilityAvailabilityInput) Validate() error {
	return firstErr(
		validateID("availability.capability", a.Capability),
		validateID("availability.sourceId", a.SourceID),
		validateRequiredTime("availability.observedAt", a.ObservedAt),
		validateExpiresAfter("availability.expiresAt", a.ObservedAt, a.ExpiresAt),
		validateOptRef("availability.evidenceRef", a.EvidenceRef),
	)
}

func (a CapabilityAvailabilityInput) Clone() CapabilityAvailabilityInput {
	a.ObservedAt = a.ObservedAt.UTC()
	a.ExpiresAt = cloneTimePtr(a.ExpiresAt)
	a.EvidenceRef = a.EvidenceRef.Clone()
	return a
}

// CapabilityAffordabilityInput captures dated fixed-point cost, latency, and
// remaining budget observations (for example from Fabrica-style capacity snapshots).
type CapabilityAffordabilityInput struct {
	Capability         string     `json:"capability"`
	SourceID           string     `json:"sourceId"`
	ObservedAt         time.Time  `json:"observedAt"`
	ExpiresAt          *time.Time `json:"expiresAt,omitempty"`
	SourceAvailable    bool       `json:"sourceAvailable"`
	CostEstimate       *Decimal   `json:"costEstimate,omitempty"`
	LatencyEstimate    *Decimal   `json:"latencyEstimate,omitempty"`
	BudgetRemaining    *Decimal   `json:"budgetRemaining,omitempty"`
	BudgetLimit        *Decimal   `json:"budgetLimit,omitempty"`
	UnlimitedBudget    bool       `json:"unlimitedBudget,omitempty"`
	MeasuredZeroBudget bool       `json:"measuredZeroBudget,omitempty"`
	Revoked            bool       `json:"revoked,omitempty"`
	EvidenceRef        *Ref       `json:"evidenceRef,omitempty"`
}

func (a CapabilityAffordabilityInput) Validate() error {
	return firstErr(
		validateID("affordability.capability", a.Capability),
		validateID("affordability.sourceId", a.SourceID),
		validateRequiredTime("affordability.observedAt", a.ObservedAt),
		validateExpiresAfter("affordability.expiresAt", a.ObservedAt, a.ExpiresAt),
		validateOptDecimal("affordability.costEstimate", a.CostEstimate),
		validateNonNegativeDecimal("affordability.costEstimate", a.CostEstimate),
		validateOptDecimal("affordability.latencyEstimate", a.LatencyEstimate),
		validateNonNegativeDecimal("affordability.latencyEstimate", a.LatencyEstimate),
		validateOptDecimal("affordability.budgetRemaining", a.BudgetRemaining),
		validateOptDecimal("affordability.budgetLimit", a.BudgetLimit),
		validateNonNegativeDecimal("affordability.budgetLimit", a.BudgetLimit),
		condErr(a.CostEstimate != nil && a.BudgetRemaining != nil && a.CostEstimate.Unit != a.BudgetRemaining.Unit, func() error {
			return NewError(DiagIncompatible, fmt.Sprintf("affordability cost unit %q != budget unit %q", a.CostEstimate.Unit, a.BudgetRemaining.Unit), ErrInvalid)
		}),
		condErr(a.BudgetLimit != nil && a.BudgetRemaining != nil && a.BudgetLimit.Unit != a.BudgetRemaining.Unit, func() error {
			return NewError(DiagIncompatible, fmt.Sprintf("affordability budgetLimit unit %q != budgetRemaining unit %q", a.BudgetLimit.Unit, a.BudgetRemaining.Unit), ErrInvalid)
		}),
		validateOptRef("affordability.evidenceRef", a.EvidenceRef),
	)
}

func (a CapabilityAffordabilityInput) Clone() CapabilityAffordabilityInput {
	a.ObservedAt = a.ObservedAt.UTC()
	a.ExpiresAt = cloneTimePtr(a.ExpiresAt)
	a.CostEstimate = a.CostEstimate.Clone()
	a.LatencyEstimate = a.LatencyEstimate.Clone()
	a.BudgetRemaining = a.BudgetRemaining.Clone()
	a.BudgetLimit = a.BudgetLimit.Clone()
	a.EvidenceRef = a.EvidenceRef.Clone()
	return a
}

// CapabilityFitInput captures dated advisory fit observations independent of
// availability, permission, competence, and affordability.
type CapabilityFitInput struct {
	Capability              string     `json:"capability"`
	SourceID                string     `json:"sourceId"`
	WorkloadDefinition      string     `json:"workloadDefinition"`
	ModelProfile            string     `json:"modelProfile"`
	ObservedAt              time.Time  `json:"observedAt"`
	ExpiresAt               *time.Time `json:"expiresAt,omitempty"`
	Appropriate             bool       `json:"appropriate"`
	ExplicitlyInappropriate bool       `json:"explicitlyInappropriate,omitempty"`
	Reason                  string     `json:"reason,omitempty"`
	Revoked                 bool       `json:"revoked,omitempty"`
	EvidenceRef             *Ref       `json:"evidenceRef,omitempty"`
}

func (f CapabilityFitInput) Validate() error {
	return firstErr(
		validateID("fit.capability", f.Capability),
		validateID("fit.sourceId", f.SourceID),
		validateOptionalID("fit.workloadDefinition", f.WorkloadDefinition),
		validateOptionalID("fit.modelProfile", f.ModelProfile),
		validateRequiredTime("fit.observedAt", f.ObservedAt),
		validateExpiresAfter("fit.expiresAt", f.ObservedAt, f.ExpiresAt),
		condErr(f.Reason != "", func() error { return validateReason("fit.reason", f.Reason) }),
		validateOptRef("fit.evidenceRef", f.EvidenceRef),
	)
}

func (f CapabilityFitInput) Clone() CapabilityFitInput {
	f.ObservedAt = f.ObservedAt.UTC()
	f.ExpiresAt = cloneTimePtr(f.ExpiresAt)
	f.EvidenceRef = f.EvidenceRef.Clone()
	return f
}

// LimitationEntry records a scoped operational or empirical limitation.
type LimitationEntry struct {
	ID           string     `json:"id"`
	Capability   string     `json:"capability"`
	Severity     string     `json:"severity"` // "advisory", "degraded", "blocking"
	Reason       string     `json:"reason"`
	ScopeRef     string     `json:"scopeRef,omitempty"`
	ObservedAt   time.Time  `json:"observedAt"`
	ExpiresAt    *time.Time `json:"expiresAt,omitempty"`
	EvidenceRefs []Ref      `json:"evidenceRefs"`
	Revoked      bool       `json:"revoked,omitempty"`
}

func (l LimitationEntry) Validate() error {
	return firstErr(
		validateID("limitation.id", l.ID),
		validateID("limitation.capability", l.Capability),
		condErr(!slices.Contains([]string{"advisory", "degraded", "blocking"}, l.Severity), func() error {
			return NewError(DiagIncompatible, fmt.Sprintf("limitation.severity must be advisory|degraded|blocking, got %q", l.Severity), ErrInvalid)
		}),
		validateReason("limitation.reason", l.Reason),
		validateOptionalID("limitation.scopeRef", l.ScopeRef),
		validateRequiredTime("limitation.observedAt", l.ObservedAt),
		validateExpiresAfter("limitation.expiresAt", l.ObservedAt, l.ExpiresAt),
		validateSlice("limitation.evidenceRefs", l.EvidenceRefs),
	)
}

func (l LimitationEntry) Clone() LimitationEntry {
	l.ObservedAt = l.ObservedAt.UTC()
	l.ExpiresAt = cloneTimePtr(l.ExpiresAt)
	l.EvidenceRefs = slices.Clone(l.EvidenceRefs)
	return l
}

// FallbackOption declares a ranked deterministic or scoped alternative when a
// primary capability is degraded, unavailable, or requires revalidation.
type FallbackOption struct {
	ID                    string   `json:"id"`
	ForCapability         string   `json:"forCapability"`
	FallbackCapability    string   `json:"fallbackCapability"`
	Condition             string   `json:"condition"`
	Priority              int      `json:"priority"`
	Deterministic         bool     `json:"deterministic,omitempty"`
	RequiredComponents    []string `json:"requiredComponents,omitempty"`
	IrrelevantDimensions  []string `json:"irrelevantDimensions,omitempty"`
	CompatibilityVerified bool     `json:"compatibilityVerified,omitempty"`
}

func (f FallbackOption) Validate() error {
	return firstErr(
		validateID("fallback.id", f.ID),
		validateID("fallback.forCapability", f.ForCapability),
		validateID("fallback.fallbackCapability", f.FallbackCapability),
		validateReason("fallback.condition", f.Condition),
		validateIDSlice("fallback.requiredComponents", f.RequiredComponents),
		validateIDSlice("fallback.irrelevantDimensions", f.IrrelevantDimensions),
	)
}

func (f FallbackOption) Clone() FallbackOption {
	f.RequiredComponents = slices.Clone(f.RequiredComponents)
	f.IrrelevantDimensions = slices.Clone(f.IrrelevantDimensions)
	return f
}

// CapabilityDependency links a dependent claim, route, or plan to required
// capabilities, panels, configs, tools, or sources.
type CapabilityDependency struct {
	DependentID string   `json:"dependentId"`
	Requires    []string `json:"requires"`
}

func (d CapabilityDependency) Validate() error {
	return firstErr(
		validateID("capabilityDependency.dependentId", d.DependentID),
		validateIDSlice("capabilityDependency.requires", d.Requires),
	)
}

func (d CapabilityDependency) Clone() CapabilityDependency {
	d.Requires = sortedUniqueStrings(d.Requires)
	return d
}

// CapabilityTarget overrides per-capability applicability dimensions while
// inheriting shared runtime dimensions (such as ModelProfile or PolicyProfile)
// from ApplicabilityContext.
type CapabilityTarget struct {
	WorkloadDefinition string `json:"workloadDefinition,omitempty"`
	ModelProfile       string `json:"modelProfile,omitempty"`
	PolicyProfile      string `json:"policyProfile,omitempty"`
	ToolProfile        string `json:"toolProfile,omitempty"`
	Environment        string `json:"environment,omitempty"`
	EvaluationMethod   string `json:"evaluationMethod,omitempty"`
	Population         string `json:"population,omitempty"`
}

func (t CapabilityTarget) Validate() error {
	return checkOptIDs(
		[2]string{"capabilityTarget.workloadDefinition", t.WorkloadDefinition},
		[2]string{"capabilityTarget.modelProfile", t.ModelProfile},
		[2]string{"capabilityTarget.policyProfile", t.PolicyProfile},
		[2]string{"capabilityTarget.toolProfile", t.ToolProfile},
		[2]string{"capabilityTarget.environment", t.Environment},
		[2]string{"capabilityTarget.evaluationMethod", t.EvaluationMethod},
		[2]string{"capabilityTarget.population", t.Population},
	)
}

// ApplicabilityContext specifies the target runtime configuration under which
// historical 8-tuple CompetenceKeys are tested for compatibility or drift.
type ApplicabilityContext struct {
	Capability             string                      `json:"capability,omitempty"`
	WorkloadDefinition     string                      `json:"workloadDefinition,omitempty"`
	ModelProfile           string                      `json:"modelProfile,omitempty"`
	PolicyProfile          string                      `json:"policyProfile,omitempty"`
	ToolProfile            string                      `json:"toolProfile,omitempty"`
	Environment            string                      `json:"environment,omitempty"`
	EvaluationMethod       string                      `json:"evaluationMethod,omitempty"`
	Population             string                      `json:"population,omitempty"`
	PerCapability          map[string]CapabilityTarget `json:"perCapability,omitempty"`
	MethodIrrelevance      map[string][]string         `json:"methodIrrelevance"`
	ExplicitTransferPanels []string                    `json:"explicitTransferPanels,omitempty"`
}

func (c ApplicabilityContext) Validate() error {
	if err := checkOptIDs(
		[2]string{"applicability.capability", c.Capability},
		[2]string{"applicability.workloadDefinition", c.WorkloadDefinition},
		[2]string{"applicability.modelProfile", c.ModelProfile},
		[2]string{"applicability.policyProfile", c.PolicyProfile},
		[2]string{"applicability.toolProfile", c.ToolProfile},
		[2]string{"applicability.environment", c.Environment},
		[2]string{"applicability.evaluationMethod", c.EvaluationMethod},
		[2]string{"applicability.population", c.Population},
	); err != nil {
		return err
	}
	for capName, over := range c.PerCapability {
		if err := firstErr(validateID("applicability.perCapability", capName), over.Validate()); err != nil {
			return err
		}
	}
	for m, dims := range c.MethodIrrelevance {
		if err := validateID("applicability.methodIrrelevance", m); err != nil {
			return err
		}
		for _, dim := range dims {
			if !slices.Contains(allowedIrrelevantDimensions, dim) {
				return NewError(DiagIncompatible, fmt.Sprintf("applicability.methodIrrelevance[%q] cannot exempt %q", m, dim), ErrInvalid)
			}
		}
	}
	return validateIDSlice("applicability.explicitTransferPanels", c.ExplicitTransferPanels)
}

func (c ApplicabilityContext) Clone() ApplicabilityContext {
	cp := c
	if c.PerCapability != nil {
		cp.PerCapability = make(map[string]CapabilityTarget, len(c.PerCapability))
		for k, v := range c.PerCapability {
			cp.PerCapability[k] = v
		}
	}
	if c.MethodIrrelevance != nil {
		cp.MethodIrrelevance = make(map[string][]string, len(c.MethodIrrelevance))
		for k, v := range c.MethodIrrelevance {
			cp.MethodIrrelevance[k] = sortedUniqueStrings(v)
		}
	}
	cp.ExplicitTransferPanels = sortedUniqueStrings(c.ExplicitTransferPanels)
	return cp
}

// ForCapability resolves the effective applicability target for capName by
// overlaying any explicit PerCapability override onto the shared baseline
// context (without masking unspecified or drifted shared dimensions).
func (c ApplicabilityContext) ForCapability(capName string) ApplicabilityContext {
	out := c.Clone()
	out.Capability = capName
	if over, ok := c.PerCapability[capName]; ok {
		out.WorkloadDefinition = firstNonEmpty(over.WorkloadDefinition, out.WorkloadDefinition)
		out.ModelProfile = firstNonEmpty(over.ModelProfile, out.ModelProfile)
		out.PolicyProfile = firstNonEmpty(over.PolicyProfile, out.PolicyProfile)
		out.ToolProfile = firstNonEmpty(over.ToolProfile, out.ToolProfile)
		out.Environment = firstNonEmpty(over.Environment, out.Environment)
		out.EvaluationMethod = firstNonEmpty(over.EvaluationMethod, out.EvaluationMethod)
		out.Population = firstNonEmpty(over.Population, out.Population)
	}
	return out
}

// CompatibilityVerdict reports whether a historical CompetenceKey remains valid
// under a target ApplicabilityContext.
type CompatibilityVerdict struct {
	Key                  CompetenceKey `json:"key"`
	Compatible           bool          `json:"compatible"`
	StillApplicable      bool          `json:"stillApplicable"`
	RequiresRevalidation bool          `json:"requiresRevalidation"`
	Expired              bool          `json:"expired"`
	DriftedDimensions    []string      `json:"driftedDimensions,omitempty"`
	BypassedDimensions   []string      `json:"bypassedDimensions,omitempty"`
	Reason               string        `json:"reason"`
	Diagnostic           string        `json:"diagnostic"`
}

func (v CompatibilityVerdict) Clone() CompatibilityVerdict {
	v.Key = v.Key.Clone()
	v.DriftedDimensions = slices.Clone(v.DriftedDimensions)
	v.BypassedDimensions = slices.Clone(v.BypassedDimensions)
	return v
}

// CompetenceRateSummary preserves numerator, denominator, unit, sampling window,
// provenance, and explicit zero-denominator unknown signaling.
type CompetenceRateSummary struct {
	Key             CompetenceKey    `json:"key"`
	Counts          CompetenceCounts `json:"counts"`
	SamplingWindow  string           `json:"samplingWindow"`
	Provenance      string           `json:"provenance"`
	RateStatus      string           `json:"rateStatus"`
	ZeroDenominator bool             `json:"zeroDenominator"`
	PassRate        *Decimal         `json:"passRate,omitempty"`
	CoverageWarning string           `json:"coverageWarning,omitempty"`
}

func (s CompetenceRateSummary) Clone() CompetenceRateSummary {
	s.Key = s.Key.Clone()
	s.PassRate = s.PassRate.Clone()
	return s
}

// AvailabilityStatus separates missing availability from measured zero capacity.
type AvailabilityStatus struct {
	Capability     string     `json:"capability"`
	Availability   string     `json:"availability"`
	MissingNotZero bool       `json:"missingNotZero"`
	MeasuredZero   bool       `json:"measuredZero"`
	ObservedAt     *time.Time `json:"observedAt,omitempty"`
	ExpiresAt      *time.Time `json:"expiresAt,omitempty"`
	Reason         string     `json:"reason"`
}

func (s AvailabilityStatus) Clone() AvailabilityStatus {
	s.ObservedAt = cloneTimePtr(s.ObservedAt)
	s.ExpiresAt = cloneTimePtr(s.ExpiresAt)
	return s
}

// AffordabilityStatus preserves dated fixed-point cost/latency/budget metrics.
type AffordabilityStatus struct {
	Capability         string     `json:"capability"`
	Affordability      string     `json:"affordability"`
	MissingNotZero     bool       `json:"missingNotZero"`
	MeasuredZeroBudget bool       `json:"measuredZeroBudget"`
	CostEstimate       *Decimal   `json:"costEstimate,omitempty"`
	LatencyEstimate    *Decimal   `json:"latencyEstimate,omitempty"`
	BudgetRemaining    *Decimal   `json:"budgetRemaining,omitempty"`
	ObservedAt         *time.Time `json:"observedAt,omitempty"`
	ExpiresAt          *time.Time `json:"expiresAt,omitempty"`
	Reason             string     `json:"reason"`
}

func (s AffordabilityStatus) Clone() AffordabilityStatus {
	s.CostEstimate = s.CostEstimate.Clone()
	s.LatencyEstimate = s.LatencyEstimate.Clone()
	s.BudgetRemaining = s.BudgetRemaining.Clone()
	s.ObservedAt = cloneTimePtr(s.ObservedAt)
	s.ExpiresAt = cloneTimePtr(s.ExpiresAt)
	return s
}

// FitStatus preserves dated advisory fit inputs and verdict so config drift or
// expiry transitions re-evaluate fit cleanly without losing original context.
type FitStatus struct {
	Capability              string     `json:"capability"`
	Fit                     string     `json:"fit"`
	HasObservation          bool       `json:"hasObservation"`
	Appropriate             bool       `json:"appropriate"`
	ExplicitlyInappropriate bool       `json:"explicitlyInappropriate,omitempty"`
	WorkloadDefinition      string     `json:"workloadDefinition,omitempty"`
	ModelProfile            string     `json:"modelProfile,omitempty"`
	ObservedAt              *time.Time `json:"observedAt,omitempty"`
	ExpiresAt               *time.Time `json:"expiresAt,omitempty"`
	Reason                  string     `json:"reason"`
}

func (s FitStatus) Clone() FitStatus {
	s.ObservedAt = cloneTimePtr(s.ObservedAt)
	s.ExpiresAt = cloneTimePtr(s.ExpiresAt)
	return s
}

// UnkeyedAggregate retains an unmergeable aggregate lacking stable 6-tuple IDs.
type UnkeyedAggregate struct {
	CohortID        string           `json:"cohortId"`
	Key             CompetenceKey    `json:"key"`
	Counts          CompetenceCounts `json:"counts"`
	SamplingWindow  string           `json:"samplingWindow"`
	Provenance      string           `json:"provenance"`
	ObservedAt      time.Time        `json:"observedAt"`
	CoverageWarning string           `json:"coverageWarning"`
}

func (u UnkeyedAggregate) Clone() UnkeyedAggregate {
	u.Key = u.Key.Clone()
	u.ObservedAt = u.ObservedAt.UTC()
	return u
}

// CapabilityEntry aggregates the five independent capability dimensions and
// supporting evidence for one capability without collapsing them into a scalar.
type CapabilityEntry struct {
	Capability               string                  `json:"capability"`
	Reading                  CapabilityReading       `json:"reading"`
	AvailabilityStatus       AvailabilityStatus      `json:"availabilityStatus"`
	AffordabilityStatus      AffordabilityStatus     `json:"affordabilityStatus"`
	FitStatus                FitStatus               `json:"fitStatus"`
	HistoricalProfiles       []CompetenceProfile     `json:"historicalProfiles"`
	ProfileExpirations       map[string]time.Time    `json:"profileExpirations,omitempty"`
	ProfileCohortIDs         map[string][]string     `json:"profileCohortIds,omitempty"`
	SourceIDs                []string                `json:"sourceIds,omitempty"`
	UnkeyedAggregates        []UnkeyedAggregate      `json:"unkeyedAggregates"`
	RateSummaries            []CompetenceRateSummary `json:"rateSummaries"`
	Compatibility            []CompatibilityVerdict  `json:"compatibility"`
	Limitations              []LimitationEntry       `json:"limitations"`
	Fallbacks                []FallbackOption        `json:"fallbacks"`
	DuplicateReceiptsDropped Uint64Str               `json:"duplicateReceiptsDropped"`
}

func (e CapabilityEntry) Validate() error {
	return firstErr(
		validateID("capabilityEntry.capability", e.Capability),
		e.Reading.Validate(),
		condErr(e.Reading.Capability != e.Capability, func() error {
			return NewError(DiagConflict, fmt.Sprintf("capabilityEntry reading capability %q != %q", e.Reading.Capability, e.Capability), ErrConflict)
		}),
		validateSlice("capabilityEntry.historicalProfiles", e.HistoricalProfiles),
		validateSlice("capabilityEntry.limitations", e.Limitations),
		validateSlice("capabilityEntry.fallbacks", e.Fallbacks),
	)
}

func (e CapabilityEntry) Clone() CapabilityEntry {
	e.Reading = e.Reading.Clone()
	e.AvailabilityStatus = e.AvailabilityStatus.Clone()
	e.AffordabilityStatus = e.AffordabilityStatus.Clone()
	e.FitStatus = e.FitStatus.Clone()
	e.HistoricalProfiles = cloneSlice(e.HistoricalProfiles)
	if e.ProfileExpirations != nil {
		m := make(map[string]time.Time, len(e.ProfileExpirations))
		for k, v := range e.ProfileExpirations {
			m[k] = v.UTC()
		}
		e.ProfileExpirations = m
	}
	if e.ProfileCohortIDs != nil {
		m := make(map[string][]string, len(e.ProfileCohortIDs))
		for k, v := range e.ProfileCohortIDs {
			m[k] = slices.Clone(v)
		}
		e.ProfileCohortIDs = m
	}
	e.SourceIDs = slices.Clone(e.SourceIDs)
	e.UnkeyedAggregates = cloneSlice(e.UnkeyedAggregates)
	e.RateSummaries = cloneSlice(e.RateSummaries)
	e.Compatibility = cloneSlice(e.Compatibility)
	e.Limitations = cloneSlice(e.Limitations)
	e.Fallbacks = cloneSlice(e.Fallbacks)
	return e
}

// CapabilityFacet is the canonical immutable FacetCapabilities payload.
type CapabilityFacet struct {
	Schema         int                    `json:"schema"`
	Domain         string                 `json:"domain"`
	Subject        Subject                `json:"subject"`
	Partition      string                 `json:"partition"`
	PolicyRevision string                 `json:"policyRevision"`
	ConfigRef      ConfigRef              `json:"configRef"`
	Context        ApplicabilityContext   `json:"context"`
	AsOf           time.Time              `json:"asOf"`
	Entries        []CapabilityEntry      `json:"entries"`
	Dependencies   []CapabilityDependency `json:"dependencies"`
	Coverage       []SourceCoverage       `json:"coverage"`
	Conflicts      []Conflict             `json:"conflicts"`
}

func (f CapabilityFacet) Validate() error {
	return firstErr(
		validateSchema("capabilityFacet", f.Schema),
		condErr(f.Domain != DomainCapabilitiesFacet, func() error {
			return NewError(DiagIncompatible, fmt.Sprintf("capabilityFacet.domain must be %q, got %q", DomainCapabilitiesFacet, f.Domain), ErrInvalid)
		}),
		f.Subject.Validate(),
		validateID("capabilityFacet.partition", f.Partition),
		validateID("capabilityFacet.policyRevision", f.PolicyRevision),
		f.ConfigRef.Validate(),
		f.Context.Validate(),
		validateRequiredTime("capabilityFacet.asOf", f.AsOf),
		validateSlice("capabilityFacet.entries", f.Entries),
		validateSlice("capabilityFacet.dependencies", f.Dependencies),
		validateSlice("capabilityFacet.coverage", f.Coverage),
		validateSlice("capabilityFacet.conflicts", f.Conflicts),
	)
}

func (f CapabilityFacet) Clone() CapabilityFacet {
	f.Context = f.Context.Clone()
	f.AsOf = f.AsOf.UTC()
	f.Entries = cloneSlice(f.Entries)
	f.Dependencies = cloneSlice(f.Dependencies)
	f.Coverage = slices.Clone(f.Coverage)
	f.Conflicts = cloneSlice(f.Conflicts)
	return f
}

// Entry looks up one capability entry by name.
func (f CapabilityFacet) Entry(capability string) (CapabilityEntry, bool) {
	for _, e := range f.Entries {
		if e.Capability == capability {
			return e.Clone(), true
		}
	}
	return CapabilityEntry{}, false
}

// FacetPayload serializes f canonically and computes its S1a digest.
func (f CapabilityFacet) FacetPayload(inputDeps []string) (FacetPayload, error) {
	if err := f.Validate(); err != nil {
		return FacetPayload{}, err
	}
	deps := sortedUniqueStrings(inputDeps)
	canon, err := CanonicalJSON(f)
	if err != nil {
		return FacetPayload{}, err
	}
	dig, err := ComputeFacetDigest(f.Partition, FacetCapabilities, SchemaVersion, canon, deps)
	if err != nil {
		return FacetPayload{}, err
	}
	return FacetPayload{
		Schema:            SchemaVersion,
		Kind:              FacetCapabilities,
		Subject:           f.Subject,
		Partition:         f.Partition,
		LogicalDigest:     dig,
		CanonicalJSON:     canon,
		InputDependencies: deps,
	}, nil
}

type capabilityFacetAlias CapabilityFacet

func (f *CapabilityFacet) UnmarshalJSON(data []byte) error {
	var a capabilityFacetAlias
	if err := DecodeStrictJSON(data, &a); err != nil {
		return err
	}
	cand := CapabilityFacet(a)
	if err := cand.Validate(); err != nil {
		return err
	}
	*f = cand
	return nil
}

// AuthorityAssertion represents a C09 non-authoritative or permission claim
// tested against Fari 5 permission/authority policy.
type AuthorityAssertion struct {
	Capability        string `json:"capability"`
	SignalKind        string `json:"signalKind"`
	ClaimedPermission string `json:"claimedPermission,omitempty"`
	SourceID          string `json:"sourceId,omitempty"`
}

func (a AuthorityAssertion) Validate() error {
	return firstErr(
		validateID("authorityAssertion.capability", a.Capability),
		validateID("authorityAssertion.signalKind", a.SignalKind),
		validateOptionalID("authorityAssertion.claimedPermission", a.ClaimedPermission),
		validateOptionalID("authorityAssertion.sourceId", a.SourceID),
	)
}

// CapabilityBuildInput carries all pure inputs for BuildCapabilityFacet.
type CapabilityBuildInput struct {
	Audience         Audience                       `json:"audience"`
	PolicyRevision   string                         `json:"policyRevision"`
	ConfigRef        ConfigRef                      `json:"configRef"`
	Context          ApplicabilityContext           `json:"context"`
	AsOf             time.Time                      `json:"asOf"`
	Receipts         []OutcomeReceipt               `json:"receipts,omitempty"`
	Cohorts          []CohortAggregate              `json:"cohorts,omitempty"`
	Availability     []CapabilityAvailabilityInput  `json:"availability,omitempty"`
	Affordability    []CapabilityAffordabilityInput `json:"affordability,omitempty"`
	Fits             []CapabilityFitInput           `json:"fits,omitempty"`
	Limitations      []LimitationEntry              `json:"limitations,omitempty"`
	Fallbacks        []FallbackOption               `json:"fallbacks,omitempty"`
	Dependencies     []CapabilityDependency         `json:"dependencies,omitempty"`
	AuthoritySignals []AuthorityAssertion           `json:"authoritySignals,omitempty"`
	Coverage         []SourceCoverage               `json:"coverage,omitempty"`
	AllowConflicts   bool                           `json:"allowConflicts,omitempty"`
}

func (in CapabilityBuildInput) Validate() error {
	return firstErr(
		in.Audience.Validate(),
		validateID("capabilityBuild.policyRevision", in.PolicyRevision),
		in.ConfigRef.Validate(),
		in.Context.Validate(),
		validateRequiredTime("capabilityBuild.asOf", in.AsOf),
		validateSlice("capabilityBuild.receipts", in.Receipts),
		validateSlice("capabilityBuild.cohorts", in.Cohorts),
		validateSlice("capabilityBuild.availability", in.Availability),
		validateSlice("capabilityBuild.affordability", in.Affordability),
		validateSlice("capabilityBuild.fits", in.Fits),
		validateSlice("capabilityBuild.limitations", in.Limitations),
		validateSlice("capabilityBuild.fallbacks", in.Fallbacks),
		validateSlice("capabilityBuild.dependencies", in.Dependencies),
		validateSlice("capabilityBuild.authoritySignals", in.AuthoritySignals),
		validateSlice("capabilityBuild.coverage", in.Coverage),
	)
}

// EvaluateCompatibility evaluates whether a historical CompetenceKey applies
// under target at evaluation time asOf without silent transfer across
// unspecified dimensions or unexempted configuration drift.
func EvaluateCompatibility(
	key CompetenceKey,
	target ApplicabilityContext,
	observedAt, asOf time.Time,
	expiresAt *time.Time,
	revoked bool,
	explicitlyTransferred bool,
) (CompatibilityVerdict, error) {
	if err := firstErr(
		ValidateCompetenceKeyStrict(key),
		target.Validate(),
		validateRequiredTime("compatibility.observedAt", observedAt),
		validateRequiredTime("compatibility.asOf", asOf),
	); err != nil {
		return CompatibilityVerdict{}, err
	}
	normKey := normalizeCompetenceKey(key)
	expired := isExpiredAt(asOf, expiresAt)
	methodIrrel := effectiveMethodIrrelevance(normKey, target.MethodIrrelevance)

	pairs := [8][3]string{
		{"capability", normKey.Capability, firstNonEmpty(target.Capability, normKey.Capability)},
		{"workloadDefinition", normKey.WorkloadDefinition, target.WorkloadDefinition},
		{"modelProfile", normKey.ModelProfile, target.ModelProfile},
		{"policyProfile", normKey.PolicyProfile, target.PolicyProfile},
		{"toolProfile", normKey.ToolProfile, target.ToolProfile},
		{"environment", normKey.Environment, target.Environment},
		{"evaluationMethod", normKey.EvaluationMethod, target.EvaluationMethod},
		{"population", normKey.Population, target.Population},
	}

	var drifted, bypassed []string
	var compatBools [8]bool
	anyUnspecified := false
	for i, dp := range pairs {
		dec, err := capabilitypolicy.TryCheckDimensionCompatibility(capabilitypolicy.DimensionCompatInput{
			DimensionName:          dp[0],
			RecordedValue:          capClampStr(dp[1], 128),
			CandidateValue:         capClampStr(dp[2], 128),
			ExplicitlyIrrelevant:   slices.Contains(normKey.IrrelevantDimensions, dp[0]),
			MethodAllowsIrrelevant: slices.Contains(methodIrrel, dp[0]),
		})
		if err != nil {
			return CompatibilityVerdict{}, NewError(DiagIncompatible, fmt.Sprintf("compatibility check %s: %v", dp[0], err), ErrInvalid)
		}
		compatBools[i] = dec.Compatible
		if dec.IrrelevantBypass {
			bypassed = append(bypassed, dp[0])
		}
		if !dec.Compatible {
			drifted = append(drifted, dp[0])
			if dec.UnspecifiedBlocked {
				anyUnspecified = true
			}
		}
	}

	maskDec, err := capabilitypolicy.TryEvaluateCompatibilityMask(capabilitypolicy.CompatibilityMaskInput{
		CapabilityCompatible:     compatBools[0],
		WorkloadCompatible:       compatBools[1],
		ModelCompatible:          compatBools[2],
		PolicyCompatible:         compatBools[3],
		ToolCompatible:           compatBools[4],
		EnvironmentCompatible:    compatBools[5],
		MethodCompatible:         compatBools[6],
		PopulationCompatible:     compatBools[7],
		AnyUnspecified:           anyUnspecified,
		ExplicitTransferVerified: explicitlyTransferred,
		HasPriorEvidence:         true,
		Expired:                  expired,
		Revoked:                  revoked,
	})
	if err != nil {
		return CompatibilityVerdict{}, NewError(DiagIncompatible, fmt.Sprintf("compatibility mask: %v", err), ErrInvalid)
	}
	return CompatibilityVerdict{
		Key:                  normKey,
		Compatible:           maskDec.Compatible,
		StillApplicable:      maskDec.StillApplicable,
		RequiresRevalidation: maskDec.RequiresRevalidation,
		Expired:              expired,
		DriftedDimensions:    sortedUniqueStrings(drifted),
		BypassedDimensions:   sortedUniqueStrings(bypassed),
		Reason:               maskDec.Reason,
		Diagnostic:           maskDec.Diagnostic,
	}, nil
}

type competenceBucket struct {
	key          CompetenceKey
	counts       CompetenceCounts
	window       string
	provenance   string
	observedAt   time.Time
	expiresAt    *time.Time
	hasExpired   bool
	cohortIDs    []string
	dedupKeys    []OutcomeDedupKey
	sourceIDs    []string
	limitations  []string
	evidenceRefs []Ref
	costEstimate *Decimal
	costObsAt    time.Time
	latencyEst   *Decimal
	latObsAt     time.Time
	conflicted   bool
}

func (b *competenceBucket) mergeTimesAndEstimates(obs time.Time, exp *time.Time, asOf time.Time, cost, lat *Decimal, lims []string, refs []Ref) {
	obs = obs.UTC()
	if obs.After(b.observedAt) {
		b.observedAt = obs
	}
	if exp != nil {
		u := exp.UTC()
		if b.expiresAt == nil || u.Before(*b.expiresAt) {
			b.expiresAt = &u
		}
		if isExpiredAt(asOf, &u) {
			b.hasExpired = true
		}
	}
	if cost != nil && (b.costEstimate == nil || obs.After(b.costObsAt) || (obs.Equal(b.costObsAt) && canonicalLess(cost, b.costEstimate))) {
		b.costEstimate = cost.Clone()
		b.costObsAt = obs
	}
	if lat != nil && (b.latencyEst == nil || obs.After(b.latObsAt) || (obs.Equal(b.latObsAt) && canonicalLess(lat, b.latencyEst))) {
		b.latencyEst = lat.Clone()
		b.latObsAt = obs
	}
	b.limitations = append(b.limitations, lims...)
	b.evidenceRefs = append(b.evidenceRefs, refs...)
}

type capabilityBuildState struct {
	in               CapabilityBuildInput
	asOf             time.Time
	capSet           map[string]struct{}
	activeNonRevCaps map[string]struct{}
	revokedCaps      map[string]struct{}
	revokedDedup     map[string]struct{}
	revokedCohorts   map[string]struct{}
	revokedEvRefs    map[Ref]struct{}
	receiptCohorts   map[string]struct{}
	dupDrops         map[string]uint64
	bucketsByKey     map[string]*competenceBucket
	seenDedupSig     map[string]string
	seenDedupBucket  map[string]string
	unkeyedByCap     map[string][]UnkeyedAggregate
	availByCapSrc    map[string]map[string]CapabilityAvailabilityInput
	affordByCapSrc   map[string]map[string]CapabilityAffordabilityInput
	fitByCapSrc      map[string]map[string]CapabilityFitInput
	sourcesByCap     map[string]map[string]struct{}
	limsByCap        map[string][]LimitationEntry
	fallbacksByCap   map[string][]FallbackOption
	conflicts        []Conflict
}

func (s *capabilityBuildState) recordConflict(capName, sourceID, reason string, refs ...Ref) error {
	cleanRefs := []Ref{}
	if len(refs) > 0 {
		cleanRefs = claimNormalizeRefs(refs)
	}
	c := Conflict{
		ID:       fmt.Sprintf("cap-conflict:%s:%d", capName, len(s.conflicts)+1),
		Kind:     "capability_conflict",
		SourceID: sourceID,
		Facet:    FacetCapabilities,
		Refs:     cleanRefs,
		Blocking: true,
		Reason:   reason,
	}
	s.conflicts = append(s.conflicts, c)
	if !s.in.AllowConflicts {
		return NewError(DiagConflict, reason, ErrConflict)
	}
	return nil
}

// BuildCapabilityFacet deterministically computes the S3 CapabilityFacet from
// deduplicated outcome receipts, non-overlapping cohorts, dated observations,
// fixed-point cost/latency/budget checks, limitations, and fallbacks.
func BuildCapabilityFacet(ctx context.Context, in CapabilityBuildInput) (CapabilityFacet, error) {
	if err := ctx.Err(); err != nil {
		return CapabilityFacet{}, NewError(DiagUnavailable, "capability build cancelled", err)
	}
	if err := in.Validate(); err != nil {
		return CapabilityFacet{}, err
	}
	if err := validateCapabilityInputScopes(in); err != nil {
		return CapabilityFacet{}, err
	}
	st := &capabilityBuildState{
		in:               in,
		asOf:             in.AsOf.UTC(),
		capSet:           make(map[string]struct{}),
		activeNonRevCaps: make(map[string]struct{}),
		revokedCaps:      make(map[string]struct{}),
		revokedDedup:     make(map[string]struct{}),
		revokedCohorts:   make(map[string]struct{}),
		revokedEvRefs:    make(map[Ref]struct{}),
		receiptCohorts:   make(map[string]struct{}),
		dupDrops:         make(map[string]uint64),
		bucketsByKey:     make(map[string]*competenceBucket),
		seenDedupSig:     make(map[string]string),
		seenDedupBucket:  make(map[string]string),
		unkeyedByCap:     make(map[string][]UnkeyedAggregate),
		availByCapSrc:    make(map[string]map[string]CapabilityAvailabilityInput),
		affordByCapSrc:   make(map[string]map[string]CapabilityAffordabilityInput),
		fitByCapSrc:      make(map[string]map[string]CapabilityFitInput),
		sourcesByCap:     make(map[string]map[string]struct{}),
		limsByCap:        make(map[string][]LimitationEntry),
		fallbacksByCap:   make(map[string][]FallbackOption),
	}

	st.collectRevocations()
	if err := st.foldReceipts(); err != nil {
		return CapabilityFacet{}, err
	}
	if err := st.foldCohorts(); err != nil {
		return CapabilityFacet{}, err
	}
	st.indexDatedInputs()
	if err := st.checkAuthoritySignals(); err != nil {
		return CapabilityFacet{}, err
	}

	entries, err := st.assembleEntries()
	if err != nil {
		return CapabilityFacet{}, err
	}
	deps := make([]CapabilityDependency, 0, len(in.Dependencies))
	for _, d := range in.Dependencies {
		if st.isRevokedOnlyCapability(d.DependentID) || st.referencesRevokedOnly(d.Requires) {
			continue
		}
		deps = append(deps, d.Clone())
	}
	sort.Slice(deps, func(i, j int) bool { return deps[i].DependentID < deps[j].DependentID })
	sortConflictsDeterministic(st.conflicts)

	facet := CapabilityFacet{
		Schema:         SchemaVersion,
		Domain:         DomainCapabilitiesFacet,
		Subject:        in.Audience.SubjectID(),
		Partition:      in.Audience.PartitionKey(),
		PolicyRevision: in.PolicyRevision,
		ConfigRef:      in.ConfigRef,
		Context:        in.Context.Clone(),
		AsOf:           st.asOf,
		Entries:        entries,
		Dependencies:   nonNilSlice(deps),
		Coverage:       normalizeCoverageSlice(in.Coverage, FacetCapabilities),
		Conflicts:      nonNilSlice(st.conflicts),
	}
	if err := facet.Validate(); err != nil {
		return CapabilityFacet{}, err
	}
	return facet, nil
}

func (s *capabilityBuildState) addSource(capName, sourceID string) {
	if capName == "" || sourceID == "" {
		return
	}
	if s.sourcesByCap[capName] == nil {
		s.sourcesByCap[capName] = make(map[string]struct{})
	}
	s.sourcesByCap[capName][sourceID] = struct{}{}
}

func (s *capabilityBuildState) collectRevocations() {
	for _, rec := range s.in.Receipts {
		if rec.Revoked {
			s.revokedCaps[rec.Key.Capability] = struct{}{}
			s.revokedDedup[rec.DedupKey.String()] = struct{}{}
			s.revokedEvRefs[rec.EvidenceRef] = struct{}{}
		}
	}
	for _, coh := range s.in.Cohorts {
		if coh.Revoked {
			s.revokedCaps[coh.Key.Capability] = struct{}{}
			s.revokedCohorts[coh.CohortID] = struct{}{}
			for _, dk := range coh.MemberDedupKeys {
				s.revokedDedup[dk.String()] = struct{}{}
			}
			for _, ref := range coh.EvidenceRefs {
				s.revokedEvRefs[ref] = struct{}{}
			}
		}
	}
	for _, av := range s.in.Availability {
		if av.Revoked {
			s.revokedCaps[av.Capability] = struct{}{}
			if av.EvidenceRef != nil {
				s.revokedEvRefs[*av.EvidenceRef] = struct{}{}
			}
		}
	}
	for _, af := range s.in.Affordability {
		if af.Revoked {
			s.revokedCaps[af.Capability] = struct{}{}
			if af.EvidenceRef != nil {
				s.revokedEvRefs[*af.EvidenceRef] = struct{}{}
			}
		}
	}
	for _, fi := range s.in.Fits {
		if fi.Revoked {
			s.revokedCaps[fi.Capability] = struct{}{}
			if fi.EvidenceRef != nil {
				s.revokedEvRefs[*fi.EvidenceRef] = struct{}{}
			}
		}
	}
	for _, lim := range s.in.Limitations {
		if lim.Revoked {
			s.revokedCaps[lim.Capability] = struct{}{}
			for _, ref := range lim.EvidenceRefs {
				s.revokedEvRefs[ref] = struct{}{}
			}
		}
	}
}

func (s *capabilityBuildState) isRevokedOnlyCapability(capName string) bool {
	if _, wasRev := s.revokedCaps[capName]; !wasRev {
		return false
	}
	_, active := s.activeNonRevCaps[capName]
	return !active
}

func (s *capabilityBuildState) referencesRevokedOnly(ids []string) bool {
	for _, id := range ids {
		if s.isRevokedOnlyCapability(id) {
			return true
		}
		if _, revCoh := s.revokedCohorts[id]; revCoh {
			return true
		}
	}
	return false
}

func (s *capabilityBuildState) checkAuthoritySignals() error {
	for _, a := range s.in.AuthoritySignals {
		if s.isRevokedOnlyCapability(a.Capability) {
			continue
		}
		permDec, err := capabilitypolicy.TryClassifyPermission(capabilitypolicy.PermissionInput{
			ClaimedPermission: capClampStr(a.ClaimedPermission, 32),
			IsAdoptionReceipt: a.SignalKind == "adoption_receipt",
			IsProposal:        a.SignalKind == "proposal" || a.SignalKind == "self_verified_proposal",
			IsForecast:        a.SignalKind == "forecast",
			IsStaleReceipt:    a.SignalKind == "stale_receipt",
		})
		if err != nil {
			return NewError(DiagIncompatible, fmt.Sprintf("classify permission signal: %v", err), ErrInvalid)
		}
		sigDec, err := capabilitypolicy.TryClassifyAuthoritySignal(capClampStr(a.SignalKind, 32))
		if err != nil {
			return NewError(DiagIncompatible, fmt.Sprintf("classify authority signal: %v", err), ErrInvalid)
		}
		if permDec.RejectedGrantClaim || (!sigDec.BecomesGrant && a.ClaimedPermission != "" && a.ClaimedPermission != PermissionRecheckRequired) {
			if err := s.recordConflict(a.Capability, a.SourceID,
				fmt.Sprintf("non-authoritative %q signal rejected as permission grant for %q", a.SignalKind, a.Capability)); err != nil {
				return err
			}
		}
		s.capSet[a.Capability] = struct{}{}
	}
	return nil
}

func (s *capabilityBuildState) foldReceipts() error {
	sorted := cloneSlice(s.in.Receipts)
	sort.Slice(sorted, func(i, j int) bool {
		if c := compareDedupKeys(sorted[i].DedupKey, sorted[j].DedupKey); c != 0 {
			return c < 0
		}
		if !sorted[i].TerminalAt.Equal(sorted[j].TerminalAt) {
			return sorted[i].TerminalAt.Before(sorted[j].TerminalAt)
		}
		return canonicalLess(sorted[i], sorted[j])
	})
	for _, rec := range sorted {
		dkStr := rec.DedupKey.String()
		if rec.Revoked {
			continue
		}
		if _, rev := s.revokedDedup[dkStr]; rev {
			continue
		}
		if _, rev := s.revokedCohorts[rec.CohortID]; rev {
			continue
		}
		if _, rev := s.revokedEvRefs[rec.EvidenceRef]; rev {
			continue
		}
		if rec.ClaimedPermission != "" && rec.ClaimedPermission != PermissionRecheckRequired {
			if err := s.recordConflict(rec.Key.Capability, rec.SourceID,
				fmt.Sprintf("receipt %s claimed permission %q; must be %q", rec.DedupKey.Owner, rec.ClaimedPermission, PermissionRecheckRequired),
				rec.EvidenceRef); err != nil {
				return err
			}
		}
		if rec.AuthoritySignalKind != "" {
			sigDec, err := capabilitypolicy.TryClassifyAuthoritySignal(capClampStr(rec.AuthoritySignalKind, 32))
			if err != nil {
				return err
			}
			if !sigDec.BecomesVerifiedOutcome {
				continue
			}
		}
		s.capSet[rec.Key.Capability] = struct{}{}
		s.activeNonRevCaps[rec.Key.Capability] = struct{}{}
		s.addSource(rec.Key.Capability, rec.SourceID)
		normKey := normalizeCompetenceKey(rec.Key)
		keyDigest := competenceBucketID(normKey, rec.Provenance, rec.SamplingWindow, rec.Unit)
		sigCanon, err := CanonicalJSON(struct {
			Key         CompetenceKey      `json:"key"`
			CohortID    string             `json:"cohortId"`
			Disposition OutcomeDisposition `json:"disposition"`
			Provenance  string             `json:"provenance"`
			Window      string             `json:"window"`
			Unit        string             `json:"unit"`
			AssignMatch bool               `json:"assignMatch"`
		}{normKey, rec.CohortID, rec.Disposition, rec.Provenance, rec.SamplingWindow, rec.Unit, rec.assignmentOK()})
		if err != nil {
			return err
		}
		if prevSig, exists := s.seenDedupSig[dkStr]; exists {
			if prevSig == string(sigCanon) {
				s.dupDrops[rec.Key.Capability]++
				continue
			}
			if err := s.recordConflict(rec.Key.Capability, rec.SourceID,
				fmt.Sprintf("conflicting duplicate receipt for 6-tuple (%s/%s/%s/%s/%s/%s)",
					rec.DedupKey.Owner, rec.DedupKey.Study, rec.DedupKey.Arm, rec.DedupKey.Assignment, rec.DedupKey.TerminalGeneration, rec.DedupKey.EvaluatorPin),
				rec.EvidenceRef); err != nil {
				return err
			}
			if prevBucketID, ok := s.seenDedupBucket[dkStr]; ok {
				if pb := s.bucketsByKey[prevBucketID]; pb != nil {
					pb.conflicted = true
				}
			}
			if b := s.bucketsByKey[keyDigest]; b != nil {
				b.conflicted = true
			}
			continue
		}
		s.seenDedupSig[dkStr] = string(sigCanon)
		s.seenDedupBucket[dkStr] = keyDigest
		s.receiptCohorts[rec.CohortID] = struct{}{}
		b := s.ensureBucket(keyDigest, normKey, rec.SamplingWindow, rec.Provenance, rec.Unit, rec.TerminalAt, rec.ExpiresAt)
		b.mergeTimesAndEstimates(rec.TerminalAt, rec.ExpiresAt, s.asOf, rec.CostEstimate, rec.LatencyEstimate, rec.Limitations, []Ref{rec.EvidenceRef})
		b.cohortIDs = append(b.cohortIDs, rec.CohortID)
		b.dedupKeys = append(b.dedupKeys, rec.DedupKey)
		b.sourceIDs = append(b.sourceIDs, rec.SourceID)
		applyReceiptDisposition(&b.counts, rec)
	}
	return nil
}

func (s *capabilityBuildState) ensureBucket(id string, key CompetenceKey, window, prov, unit string, obs time.Time, exp *time.Time) *competenceBucket {
	b := s.bucketsByKey[id]
	if b == nil {
		b = &competenceBucket{
			key:        key,
			counts:     CompetenceCounts{Unit: unit},
			window:     window,
			provenance: prov,
			observedAt: obs.UTC(),
			expiresAt:  cloneTimePtr(exp),
		}
		s.bucketsByKey[id] = b
	}
	return b
}

func applyReceiptDisposition(c *CompetenceCounts, rec OutcomeReceipt) {
	if !rec.assignmentOK() {
		c.Excluded++
		return
	}
	switch rec.Disposition {
	case DispositionPass:
		c.Pass++
		c.Eligible++
	case DispositionFail:
		c.Fail++
		c.Eligible++
	case DispositionAbstain:
		c.Abstain++
		c.Eligible++
	case DispositionMissing:
		c.Missing++
	case DispositionExcluded:
		c.Excluded++
	case DispositionIncomplete:
		c.Incomplete++
	case DispositionLate:
		c.Late++
	}
}

func (s *capabilityBuildState) foldCohorts() error {
	globalCohorts := make(map[string]struct{})
	globalOverlaps := make(map[string]struct{})
	globalDedup := make(map[string]struct{})
	sorted := cloneSlice(s.in.Cohorts)
	sort.Slice(sorted, func(i, j int) bool {
		if c := compareCompetenceKeys(sorted[i].Key, sorted[j].Key); c != 0 {
			return c < 0
		}
		if sorted[i].CohortID != sorted[j].CohortID {
			return sorted[i].CohortID < sorted[j].CohortID
		}
		return canonicalLess(sorted[i], sorted[j])
	})

	for _, coh := range sorted {
		if coh.Revoked {
			continue
		}
		if _, rev := s.revokedCohorts[coh.CohortID]; rev {
			continue
		}
		if s.cohortHasRevokedEvidence(coh) {
			continue
		}
		s.capSet[coh.Key.Capability] = struct{}{}
		s.activeNonRevCaps[coh.Key.Capability] = struct{}{}
		s.addSource(coh.Key.Capability, coh.SourceID)
		normKey := normalizeCompetenceKey(coh.Key)
		if coh.LacksStableIdentity {
			s.unkeyedByCap[coh.Key.Capability] = append(s.unkeyedByCap[coh.Key.Capability], UnkeyedAggregate{
				CohortID:        coh.CohortID,
				Key:             normKey,
				Counts:          coh.Counts,
				SamplingWindow:  coh.SamplingWindow,
				Provenance:      coh.Provenance,
				ObservedAt:      coh.ObservedAt.UTC(),
				CoverageWarning: CoverageWarningMissingIdentity,
			})
			continue
		}

		// Global overlap checks across all buckets/windows and all receipts:
		// never allow overlapping cohorts or duplicate 6-tuple members across windows.
		overlap := false
		if _, dup := globalCohorts[coh.CohortID]; dup {
			overlap = true
		}
		if _, dupRec := s.receiptCohorts[coh.CohortID]; dupRec {
			overlap = true
		}
		if _, hit := globalOverlaps[coh.CohortID]; hit {
			overlap = true
		}
		for _, ov := range coh.OverlapsWith {
			if ov == coh.CohortID {
				overlap = true
			}
			if _, seen := globalCohorts[ov]; seen {
				overlap = true
			}
			if _, seenRec := s.receiptCohorts[ov]; seenRec {
				overlap = true
			}
		}
		selfDedup := make(map[string]struct{}, len(coh.MemberDedupKeys))
		for _, dk := range coh.MemberDedupKeys {
			dks := dk.String()
			if _, dupSelf := selfDedup[dks]; dupSelf {
				overlap = true
			}
			selfDedup[dks] = struct{}{}
			if _, ok := s.seenDedupSig[dks]; ok {
				overlap = true
			}
			if _, ok := globalDedup[dks]; ok {
				overlap = true
			}
		}
		if overlap {
			if err := s.recordConflict(coh.Key.Capability, coh.SourceID,
				fmt.Sprintf("overlapping cohort %q cannot be combined into %q", coh.CohortID, coh.Key.Capability),
				coh.EvidenceRefs...); err != nil {
				return err
			}
			continue
		}
		globalCohorts[coh.CohortID] = struct{}{}
		for _, ov := range coh.OverlapsWith {
			globalOverlaps[ov] = struct{}{}
		}
		for _, dk := range coh.MemberDedupKeys {
			globalDedup[dk.String()] = struct{}{}
		}

		keyDigest := competenceBucketID(normKey, coh.Provenance, coh.SamplingWindow, coh.Counts.Unit)
		b := s.ensureBucket(keyDigest, normKey, coh.SamplingWindow, coh.Provenance, coh.Counts.Unit, coh.ObservedAt, coh.ExpiresAt)
		summed, err := addCompetenceCounts(b.counts, coh.Counts)
		if err != nil {
			return err
		}
		b.counts = summed
		b.cohortIDs = append(b.cohortIDs, coh.CohortID)
		b.sourceIDs = append(b.sourceIDs, coh.SourceID)
		b.mergeTimesAndEstimates(coh.ObservedAt, coh.ExpiresAt, s.asOf, coh.CostEstimate, coh.LatencyEstimate, coh.Limitations, coh.EvidenceRefs)
	}
	return nil
}

func (s *capabilityBuildState) cohortHasRevokedEvidence(coh CohortAggregate) bool {
	for _, dk := range coh.MemberDedupKeys {
		if _, rev := s.revokedDedup[dk.String()]; rev {
			return true
		}
	}
	for _, ref := range coh.EvidenceRefs {
		if _, rev := s.revokedEvRefs[ref]; rev {
			return true
		}
	}
	return false
}

func (s *capabilityBuildState) indexDatedInputs() {
	for _, av := range s.in.Availability {
		if av.Revoked || (av.EvidenceRef != nil && s.hasRevokedRef(*av.EvidenceRef)) {
			continue
		}
		s.capSet[av.Capability] = struct{}{}
		s.activeNonRevCaps[av.Capability] = struct{}{}
		s.addSource(av.Capability, av.SourceID)
		bySrc := s.availByCapSrc[av.Capability]
		if bySrc == nil {
			bySrc = make(map[string]CapabilityAvailabilityInput)
			s.availByCapSrc[av.Capability] = bySrc
		}
		if prev, ok := bySrc[av.SourceID]; !ok || availReplaces(av, prev, s.asOf) {
			bySrc[av.SourceID] = av.Clone()
		}
	}
	for _, af := range s.in.Affordability {
		if af.Revoked || (af.EvidenceRef != nil && s.hasRevokedRef(*af.EvidenceRef)) {
			continue
		}
		s.capSet[af.Capability] = struct{}{}
		s.activeNonRevCaps[af.Capability] = struct{}{}
		s.addSource(af.Capability, af.SourceID)
		bySrc := s.affordByCapSrc[af.Capability]
		if bySrc == nil {
			bySrc = make(map[string]CapabilityAffordabilityInput)
			s.affordByCapSrc[af.Capability] = bySrc
		}
		if prev, ok := bySrc[af.SourceID]; !ok || affordReplaces(af, prev, s.asOf) {
			bySrc[af.SourceID] = af.Clone()
		}
	}
	for _, fi := range s.in.Fits {
		if fi.Revoked || (fi.EvidenceRef != nil && s.hasRevokedRef(*fi.EvidenceRef)) {
			continue
		}
		s.capSet[fi.Capability] = struct{}{}
		s.activeNonRevCaps[fi.Capability] = struct{}{}
		s.addSource(fi.Capability, fi.SourceID)
		bySrc := s.fitByCapSrc[fi.Capability]
		if bySrc == nil {
			bySrc = make(map[string]CapabilityFitInput)
			s.fitByCapSrc[fi.Capability] = bySrc
		}
		if prev, ok := bySrc[fi.SourceID]; !ok || fitReplaces(fi, prev, s.asOf) {
			bySrc[fi.SourceID] = fi.Clone()
		}
	}
	for _, lim := range s.in.Limitations {
		if lim.Revoked || s.hasAnyRevokedRef(lim.EvidenceRefs) || s.isRevokedOnlyCapability(lim.Capability) {
			continue
		}
		s.capSet[lim.Capability] = struct{}{}
		s.limsByCap[lim.Capability] = append(s.limsByCap[lim.Capability], lim.Clone())
	}
	for _, fb := range s.in.Fallbacks {
		if s.isRevokedOnlyCapability(fb.ForCapability) ||
			s.isRevokedOnlyCapability(fb.FallbackCapability) ||
			s.referencesRevokedOnly(fb.RequiredComponents) {
			continue
		}
		s.capSet[fb.ForCapability] = struct{}{}
		s.fallbacksByCap[fb.ForCapability] = append(s.fallbacksByCap[fb.ForCapability], fb.Clone())
	}
}

func (s *capabilityBuildState) hasRevokedRef(ref Ref) bool {
	_, ok := s.revokedEvRefs[ref]
	return ok
}

func (s *capabilityBuildState) hasAnyRevokedRef(refs []Ref) bool {
	for _, r := range refs {
		if _, ok := s.revokedEvRefs[r]; ok {
			return true
		}
	}
	return false
}

type bestMatchedProfile struct {
	profile  CompetenceProfile
	compStr  string
	verdict  CompatibilityVerdict
	hasMatch bool
}

func (s *capabilityBuildState) assembleEntries() ([]CapabilityEntry, error) {
	profilesByCap := make(map[string][]CompetenceProfile)
	expByCap := make(map[string]map[string]time.Time)
	cohortsByCap := make(map[string]map[string][]string)
	ratesByCap := make(map[string][]CompetenceRateSummary)
	compatByCap := make(map[string][]CompatibilityVerdict)
	bestByCap := make(map[string]bestMatchedProfile)

	// Iterate buckets in deterministic canonical CompetenceKey/SamplingWindow/Provenance order
	// (never arbitrary SHA-256 hash order).
	buckets := make([]*competenceBucket, 0, len(s.bucketsByKey))
	for _, b := range s.bucketsByKey {
		if !b.conflicted {
			buckets = append(buckets, b)
		}
	}
	sort.Slice(buckets, func(i, j int) bool {
		if c := compareCompetenceKeys(buckets[i].key, buckets[j].key); c != 0 {
			return c < 0
		}
		if buckets[i].window != buckets[j].window {
			return buckets[i].window < buckets[j].window
		}
		if buckets[i].provenance != buckets[j].provenance {
			return buckets[i].provenance < buckets[j].provenance
		}
		return buckets[i].counts.Unit < buckets[j].counts.Unit
	})

	for _, b := range buckets {
		prof := CompetenceProfile{
			Schema:          SchemaVersion,
			Key:             b.key,
			Counts:          b.counts,
			SamplingWindow:  b.window,
			Provenance:      b.provenance,
			ObservedAt:      b.observedAt,
			Limitations:     sortedUniqueStrings(b.limitations),
			Fallbacks:       fallbackNames(s.fallbacksByCap[b.key.Capability]),
			CostEstimate:    b.costEstimate.Clone(),
			LatencyEstimate: b.latencyEst.Clone(),
			EvidenceRefs:    claimNormalizeRefs(b.evidenceRefs),
		}
		if err := prof.Validate(); err != nil {
			return nil, err
		}
		profID := competenceProfileID(prof)
		profilesByCap[b.key.Capability] = append(profilesByCap[b.key.Capability], prof)
		if b.expiresAt != nil {
			if expByCap[b.key.Capability] == nil {
				expByCap[b.key.Capability] = make(map[string]time.Time)
			}
			expByCap[b.key.Capability][profID] = b.expiresAt.UTC()
		}
		if len(b.cohortIDs) > 0 {
			if cohortsByCap[b.key.Capability] == nil {
				cohortsByCap[b.key.Capability] = make(map[string][]string)
			}
			cohortsByCap[b.key.Capability][profID] = sortedUniqueStrings(b.cohortIDs)
		}

		target := s.in.Context.ForCapability(b.key.Capability)
		verdict, err := EvaluateCompatibility(
			b.key, target, b.observedAt, s.asOf, b.expiresAt, false,
			slices.Contains(s.in.Context.ExplicitTransferPanels, b.key.EvaluationMethod),
		)
		if err != nil {
			return nil, err
		}
		compatByCap[b.key.Capability] = append(compatByCap[b.key.Capability], verdict)

		cDec, err := capabilitypolicy.TryEvaluateCompetence(capabilitypolicy.CompetenceEvalInput{
			HasEvidence:           true,
			Expired:               verdict.Expired || b.hasExpired,
			Compatible:            verdict.Compatible,
			CountsConsistent:      b.counts.Validate() == nil,
			HasBlockingLimitation: hasBlockingLimitation(s.limsByCap[b.key.Capability], s.asOf),
			Eligible:              uint64(b.counts.Eligible),
			PassCount:             uint64(b.counts.Pass),
			FailCount:             uint64(b.counts.Fail),
			AbstainCount:          uint64(b.counts.Abstain),
		})
		if err != nil {
			return nil, err
		}
		rs, err := computeCompetenceRateSummary(prof, cDec.ZeroDenominator, "")
		if err != nil {
			return nil, err
		}
		ratesByCap[b.key.Capability] = append(ratesByCap[b.key.Capability], rs)

		cand := bestMatchedProfile{
			profile:  prof,
			compStr:  cDec.Competence,
			verdict:  verdict,
			hasMatch: verdict.Compatible && !verdict.Expired && !b.hasExpired,
		}
		bestByCap[b.key.Capability] = pickBetterProfile(bestByCap[b.key.Capability], cand)
	}

	capabilities := sortedSetKeys(s.capSet)
	entries := make([]CapabilityEntry, 0, len(capabilities))
	for _, capName := range capabilities {
		if s.isRevokedOnlyCapability(capName) {
			continue
		}
		entry, err := s.assembleOneEntry(capName, profilesByCap[capName], expByCap[capName], cohortsByCap[capName], ratesByCap[capName], compatByCap[capName], bestByCap[capName])
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

func (s *capabilityBuildState) assembleOneEntry(
	capName string,
	profiles []CompetenceProfile,
	exps map[string]time.Time,
	cohortMap map[string][]string,
	rates []CompetenceRateSummary,
	compats []CompatibilityVerdict,
	best bestMatchedProfile,
) (CapabilityEntry, error) {
	avStatus, err := s.evalAvailability(capName)
	if err != nil {
		return CapabilityEntry{}, err
	}
	permDec, err := capabilitypolicy.TryClassifyPermission(capabilitypolicy.PermissionInput{})
	if err != nil {
		return CapabilityEntry{}, err
	}

	sortProfilesDeterministic(profiles)
	unkeyed := s.unkeyedByCap[capName]
	sortUnkeyedDeterministic(unkeyed)
	for _, ua := range unkeyed {
		rs, err := computeCompetenceRateSummary(CompetenceProfile{
			Key: ua.Key, Counts: ua.Counts, SamplingWindow: ua.SamplingWindow,
			Provenance: ua.Provenance, ObservedAt: ua.ObservedAt,
		}, ua.Counts.Eligible == 0, ua.CoverageWarning)
		if err != nil {
			return CapabilityEntry{}, err
		}
		rates = append(rates, rs)
	}

	compStr := "unknown"
	var matchedProfile *CompetenceProfile
	compCompat := false
	if best.compStr != "" {
		compStr = best.compStr
		compCompat = best.hasMatch && best.verdict.Compatible
		if best.hasMatch {
			cp := best.profile.Clone()
			matchedProfile = &cp
		}
	}

	afStatus, err := s.evalAffordability(capName, matchedProfile)
	if err != nil {
		return CapabilityEntry{}, err
	}

	lims := s.limsByCap[capName]
	sortLimitationsDeterministic(lims)
	fbs := s.fallbacksByCap[capName]
	sortFallbacksDeterministic(fbs)

	target := s.in.Context.ForCapability(capName)
	fitStatus, err := s.evalFit(capName, target, len(profiles) > 0, compCompat, matchedProfile, hasActiveLimitation(lims, s.asOf), len(fbs) > 0)
	if err != nil {
		return CapabilityEntry{}, err
	}

	fiveDec, err := capabilitypolicy.TryNormalizeFiveDimensions(capabilitypolicy.FiveDimensionsInput{
		Availability: avStatus.Availability, ClaimedPermission: permDec.Permission,
		Competence: compStr, Affordability: afStatus.Affordability, Fit: fitStatus.Fit,
	})
	if err != nil || !fiveDec.Valid {
		return CapabilityEntry{}, NewError(DiagIncompatible, fmt.Sprintf("five dimensions invalid for %q: %v", capName, err), ErrInvalid)
	}

	reading := NewCapabilityReading(capName, s.asOf)
	reading.Availability = fiveDec.Availability
	reading.Permission = fiveDec.Permission
	reading.Competence = fiveDec.Competence
	reading.Affordability = fiveDec.Affordability
	reading.Fit = fiveDec.Fit
	reading.Profile = matchedProfile
	reading.ExpiresAt = earliestUnexpired(s.asOf, avStatus.ExpiresAt, afStatus.ExpiresAt, fitStatus.ExpiresAt, profileExpiryPtr(matchedProfile, exps))
	if err := reading.Validate(); err != nil {
		return CapabilityEntry{}, err
	}

	sortRateSummariesDeterministic(rates)
	sortCompatibilityDeterministic(compats)

	var sourceIDs []string
	if srcs := s.sourcesByCap[capName]; len(srcs) > 0 {
		sourceIDs = sortedSetKeys(srcs)
	}

	return CapabilityEntry{
		Capability:               capName,
		Reading:                  reading,
		AvailabilityStatus:       avStatus,
		AffordabilityStatus:      afStatus,
		FitStatus:                fitStatus,
		HistoricalProfiles:       nonNilSlice(profiles),
		ProfileExpirations:       exps,
		ProfileCohortIDs:         cohortMap,
		SourceIDs:                sourceIDs,
		UnkeyedAggregates:        nonNilSlice(unkeyed),
		RateSummaries:            nonNilSlice(rates),
		Compatibility:            nonNilSlice(compats),
		Limitations:              nonNilSlice(lims),
		Fallbacks:                nonNilSlice(fbs),
		DuplicateReceiptsDropped: Uint64Str(s.dupDrops[capName]),
	}, nil
}

func (s *capabilityBuildState) evalAvailability(capName string) (AvailabilityStatus, error) {
	bySrc := s.availByCapSrc[capName]
	if len(bySrc) == 0 {
		avDec, err := capabilitypolicy.TryClassifyAvailability(capabilitypolicy.AvailabilityInput{})
		if err != nil {
			return AvailabilityStatus{}, err
		}
		return AvailabilityStatus{
			Capability:     capName,
			Availability:   avDec.Availability,
			MissingNotZero: avDec.MissingNotZero,
			MeasuredZero:   avDec.MeasuredZero,
			Reason:         avDec.Reason,
		}, nil
	}

	srcKeys := sortedMapKeys(bySrc)
	var chosen AvailabilityStatus
	chosenRank := -1
	var latestObs *time.Time
	var earliestExp *time.Time
	anyMeasuredZero := false

	for _, sk := range srcKeys {
		av := bySrc[sk]
		avDec, err := capabilitypolicy.TryClassifyAvailability(capabilitypolicy.AvailabilityInput{
			SourceAvailable:  av.SourceAvailable,
			InventoryPresent: av.InventoryPresent,
			Degraded:         av.Degraded,
			Cordoned:         av.Cordoned,
			HasCapacityObs:   av.HasCapacityObs,
			ZeroCapacity:     av.ZeroCapacity,
			Expired:          isExpiredAt(s.asOf, av.ExpiresAt),
			Revoked:          av.Revoked,
		})
		if err != nil {
			return AvailabilityStatus{}, err
		}
		if avDec.MeasuredZero {
			anyMeasuredZero = true
		}
		if latestObs == nil || av.ObservedAt.UTC().After(*latestObs) {
			u := av.ObservedAt.UTC()
			latestObs = &u
		}
		if av.ExpiresAt != nil && !isExpiredAt(s.asOf, av.ExpiresAt) {
			u := av.ExpiresAt.UTC()
			if earliestExp == nil || u.Before(*earliestExp) {
				earliestExp = &u
			}
		}
		rank := availSeverityRank(avDec.Availability)
		if rank > chosenRank {
			chosenRank = rank
			chosen = AvailabilityStatus{
				Capability:     capName,
				Availability:   avDec.Availability,
				MissingNotZero: avDec.MissingNotZero,
				MeasuredZero:   avDec.MeasuredZero,
				ObservedAt:     cloneTimePtr(&av.ObservedAt),
				ExpiresAt:      cloneTimePtr(av.ExpiresAt),
				Reason:         avDec.Reason,
			}
		}
	}
	if chosen.Availability == "unavailable" && anyMeasuredZero {
		chosen.MeasuredZero = true
		chosen.MissingNotZero = false
	}
	if latestObs != nil {
		chosen.ObservedAt = cloneTimePtr(latestObs)
	}
	if earliestExp != nil && chosen.Availability != "unknown" {
		chosen.ExpiresAt = cloneTimePtr(earliestExp)
	}
	return chosen, nil
}

func (s *capabilityBuildState) evalAffordability(capName string, matched *CompetenceProfile) (AffordabilityStatus, error) {
	bySrc := s.affordByCapSrc[capName]
	if len(bySrc) == 0 {
		afDec, err := capabilitypolicy.TryClassifyAffordability(capabilitypolicy.AffordabilityInput{})
		if err != nil {
			return AffordabilityStatus{}, err
		}
		var costEst, latEst *Decimal
		if matched != nil {
			costEst = matched.CostEstimate.Clone()
			latEst = matched.LatencyEstimate.Clone()
		}
		return AffordabilityStatus{
			Capability:         capName,
			Affordability:      afDec.Affordability,
			MissingNotZero:     afDec.MissingNotZero,
			MeasuredZeroBudget: afDec.MeasuredZeroBudget,
			CostEstimate:       costEst,
			LatencyEstimate:    latEst,
			Reason:             afDec.Reason,
		}, nil
	}

	srcKeys := sortedMapKeys(bySrc)
	var chosen AffordabilityStatus
	chosenRank := -1
	var latestObs *time.Time
	var earliestExp *time.Time
	anyMeasuredZero := false

	for _, sk := range srcKeys {
		af := bySrc[sk]
		costWithinBudget := false
		zeroBudget := af.MeasuredZeroBudget
		if af.BudgetRemaining != nil && af.BudgetRemaining.Value <= 0 {
			zeroBudget = true
		}
		if af.CostEstimate != nil && af.BudgetRemaining != nil {
			cmp, cerr := CompareDecimals(*af.CostEstimate, *af.BudgetRemaining)
			if cerr != nil {
				return AffordabilityStatus{}, cerr
			}
			costWithinBudget = cmp <= 0
		}
		afDec, err := capabilitypolicy.TryClassifyAffordability(capabilitypolicy.AffordabilityInput{
			SourceAvailable:     af.SourceAvailable,
			HasCostObs:          af.CostEstimate != nil,
			HasBudgetObs:        af.UnlimitedBudget || af.BudgetRemaining != nil,
			Expired:             isExpiredAt(s.asOf, af.ExpiresAt),
			Revoked:             af.Revoked,
			UnlimitedBudget:     af.UnlimitedBudget,
			ZeroRemainingBudget: zeroBudget,
			CostWithinBudget:    costWithinBudget,
		})
		if err != nil {
			return AffordabilityStatus{}, err
		}
		if afDec.MeasuredZeroBudget {
			anyMeasuredZero = true
		}
		if latestObs == nil || af.ObservedAt.UTC().After(*latestObs) {
			u := af.ObservedAt.UTC()
			latestObs = &u
		}
		if af.ExpiresAt != nil && !isExpiredAt(s.asOf, af.ExpiresAt) {
			u := af.ExpiresAt.UTC()
			if earliestExp == nil || u.Before(*earliestExp) {
				earliestExp = &u
			}
		}
		rank := affordSeverityRank(afDec.Affordability)
		if rank > chosenRank {
			chosenRank = rank
			chosen = AffordabilityStatus{
				Capability:         capName,
				Affordability:      afDec.Affordability,
				MissingNotZero:     afDec.MissingNotZero,
				MeasuredZeroBudget: afDec.MeasuredZeroBudget,
				CostEstimate:       af.CostEstimate.Clone(),
				LatencyEstimate:    af.LatencyEstimate.Clone(),
				BudgetRemaining:    af.BudgetRemaining.Clone(),
				ObservedAt:         cloneTimePtr(&af.ObservedAt),
				ExpiresAt:          cloneTimePtr(af.ExpiresAt),
				Reason:             afDec.Reason,
			}
		}
	}
	if chosen.Affordability == "unaffordable" && anyMeasuredZero {
		chosen.MeasuredZeroBudget = true
		chosen.MissingNotZero = false
	}
	if latestObs != nil {
		chosen.ObservedAt = cloneTimePtr(latestObs)
	}
	if earliestExp != nil && chosen.Affordability != "unknown" {
		chosen.ExpiresAt = cloneTimePtr(earliestExp)
	}
	if chosen.CostEstimate == nil && matched != nil {
		chosen.CostEstimate = matched.CostEstimate.Clone()
	}
	if chosen.LatencyEstimate == nil && matched != nil {
		chosen.LatencyEstimate = matched.LatencyEstimate.Clone()
	}
	return chosen, nil
}

func (s *capabilityBuildState) evalFit(
	capName string,
	target ApplicabilityContext,
	hasProfiles, compCompat bool,
	matched *CompetenceProfile,
	hasActiveLims, hasFallbacks bool,
) (FitStatus, error) {
	bySrc := s.fitByCapSrc[capName]
	if len(bySrc) == 0 {
		fitDec, err := capabilitypolicy.TryClassifyFit(capabilitypolicy.FitInput{
			HasFitObs:      false,
			HasLimitations: hasActiveLims,
			HasFallbacks:   hasFallbacks,
		})
		if err != nil {
			return FitStatus{}, err
		}
		return FitStatus{
			Capability:     capName,
			Fit:            fitDec.Fit,
			HasObservation: false,
			Reason:         fitDec.Reason,
		}, nil
	}

	srcKeys := sortedMapKeys(bySrc)
	var chosen FitStatus
	chosenRank := -1
	for _, sk := range srcKeys {
		fi := bySrc[sk]
		compat := fitCompatibleWithTarget(fi.ModelProfile, fi.WorkloadDefinition, target, hasProfiles, compCompat, matched)
		fitDec, err := capabilitypolicy.TryClassifyFit(capabilitypolicy.FitInput{
			HasFitObs:               true,
			Expired:                 isExpiredAt(s.asOf, fi.ExpiresAt),
			Revoked:                 fi.Revoked,
			Compatible:              compat,
			ExplicitlyInappropriate: fi.ExplicitlyInappropriate,
			Appropriate:             fi.Appropriate,
			HasLimitations:          hasActiveLims,
			HasFallbacks:            hasFallbacks,
		})
		if err != nil {
			return FitStatus{}, err
		}
		rank := fitSeverityRank(fitDec.Fit)
		if rank > chosenRank {
			chosenRank = rank
			chosen = FitStatus{
				Capability:              capName,
				Fit:                     fitDec.Fit,
				HasObservation:          true,
				Appropriate:             fi.Appropriate,
				ExplicitlyInappropriate: fi.ExplicitlyInappropriate,
				WorkloadDefinition:      fi.WorkloadDefinition,
				ModelProfile:            fi.ModelProfile,
				ObservedAt:              cloneTimePtr(&fi.ObservedAt),
				ExpiresAt:               cloneTimePtr(fi.ExpiresAt),
				Reason:                  fitDec.Reason,
			}
		}
	}
	return chosen, nil
}

// ConfigTransitionResult reports configuration-drift revalidation results
// while retaining historical context measurements and PermissionRecheckRequired.
type ConfigTransitionResult struct {
	UpdatedFacet         CapabilityFacet        `json:"updatedFacet"`
	StillApplicable      []string               `json:"stillApplicable"`
	RequiresRevalidation []string               `json:"requiresRevalidation"`
	CompetenceNow        map[string]string      `json:"competenceNow"`
	Verdicts             []CompatibilityVerdict `json:"verdicts"`
}

// TransitionCapabilities re-evaluates facet under nextConfig and nextContext
// for an authorized audience without discarding historical measurements or
// weakening permission. Cross-audience calls fail closed with ErrUnavailable.
func TransitionCapabilities(
	audience Audience,
	facet CapabilityFacet,
	nextConfig ConfigRef,
	nextContext ApplicabilityContext,
	asOf time.Time,
) (ConfigTransitionResult, error) {
	if err := firstErr(
		audience.Validate(), facet.Validate(), nextConfig.Validate(),
		nextContext.Validate(), validateRequiredTime("transition.asOf", asOf),
	); err != nil {
		return ConfigTransitionResult{}, err
	}
	if !audience.MatchesSubject(facet.Subject) || audience.PartitionKey() != facet.Partition {
		return ConfigTransitionResult{}, NewNotVisibleError()
	}
	asOf = asOf.UTC()
	updated := facet.Clone()
	updated.ConfigRef = nextConfig
	updated.Context = nextContext.Clone()
	updated.AsOf = asOf

	stillAppSet, revalSet := make(map[string]struct{}), make(map[string]struct{})
	invalidRoots, validRoots := make(map[string]struct{}), make(map[string]struct{})
	compNow := make(map[string]string, len(updated.Entries))
	var allVerdicts []CompatibilityVerdict

	if facet.Context.ModelProfile != "" && nextContext.ModelProfile != "" && facet.Context.ModelProfile != nextContext.ModelProfile {
		invalidRoots[facet.Context.ModelProfile] = struct{}{}
	}

	for idx := range updated.Entries {
		entry := &updated.Entries[idx]
		target := nextContext.ForCapability(entry.Capability)
		newCompats := make([]CompatibilityVerdict, 0, len(entry.HistoricalProfiles))
		var best bestMatchedProfile
		hasBlockingLim := hasBlockingLimitation(entry.Limitations, asOf)

		for _, prof := range entry.HistoricalProfiles {
			profID := competenceProfileID(prof)
			var expPtr *time.Time
			if t, ok := entry.ProfileExpirations[profID]; ok {
				expPtr = &t
			}
			v, err := EvaluateCompatibility(
				prof.Key, target, prof.ObservedAt, asOf, expPtr, false,
				slices.Contains(nextContext.ExplicitTransferPanels, prof.Key.EvaluationMethod),
			)
			if err != nil {
				return ConfigTransitionResult{}, err
			}
			newCompats = append(newCompats, v)
			allVerdicts = append(allVerdicts, v)
			cDec, err := capabilitypolicy.TryEvaluateCompetence(capabilitypolicy.CompetenceEvalInput{
				HasEvidence:           true,
				Expired:               v.Expired,
				Compatible:            v.Compatible,
				CountsConsistent:      prof.Counts.Validate() == nil,
				HasBlockingLimitation: hasBlockingLim,
				Eligible:              uint64(prof.Counts.Eligible),
				PassCount:             uint64(prof.Counts.Pass),
				FailCount:             uint64(prof.Counts.Fail),
				AbstainCount:          uint64(prof.Counts.Abstain),
			})
			if err != nil {
				return ConfigTransitionResult{}, err
			}
			cand := bestMatchedProfile{
				profile:  prof,
				compStr:  cDec.Competence,
				verdict:  v,
				hasMatch: v.Compatible && !v.Expired,
			}
			best = pickBetterProfile(best, cand)

			cohortIDs := entry.ProfileCohortIDs[profID]
			if v.Compatible && !v.Expired {
				validRoots[prof.Key.EvaluationMethod] = struct{}{}
				validRoots[prof.Key.ToolProfile] = struct{}{}
				for _, cid := range cohortIDs {
					validRoots[cid] = struct{}{}
				}
			} else {
				invalidRoots[prof.Key.EvaluationMethod] = struct{}{}
				for _, cid := range cohortIDs {
					invalidRoots[cid] = struct{}{}
				}
				driftedVals := map[string]string{
					"workloadDefinition": prof.Key.WorkloadDefinition,
					"modelProfile":       prof.Key.ModelProfile,
					"policyProfile":      prof.Key.PolicyProfile,
					"toolProfile":        prof.Key.ToolProfile,
					"environment":        prof.Key.Environment,
					"population":         prof.Key.Population,
				}
				for _, dim := range v.DriftedDimensions {
					if val := driftedVals[dim]; val != "" {
						invalidRoots[val] = struct{}{}
					}
				}
			}
		}

		// Only mark the capability itself invalid if NO compatible unexpired profile survives.
		if best.hasMatch {
			validRoots[entry.Capability] = struct{}{}
		} else if len(entry.HistoricalProfiles) > 0 {
			invalidRoots[entry.Capability] = struct{}{}
		}

		// Re-evaluate Availability expiry at new asOf.
		if entry.AvailabilityStatus.ExpiresAt != nil && isExpiredAt(asOf, entry.AvailabilityStatus.ExpiresAt) {
			avDec, err := capabilitypolicy.TryClassifyAvailability(capabilitypolicy.AvailabilityInput{
				SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true, Expired: true,
			})
			if err != nil {
				return ConfigTransitionResult{}, err
			}
			entry.AvailabilityStatus.Availability = avDec.Availability
			entry.AvailabilityStatus.MissingNotZero = avDec.MissingNotZero
			entry.AvailabilityStatus.MeasuredZero = avDec.MeasuredZero
			entry.AvailabilityStatus.Reason = avDec.Reason
			entry.Reading.Availability = avDec.Availability
		}

		// Re-evaluate Affordability expiry at new asOf.
		if entry.AffordabilityStatus.ExpiresAt != nil && isExpiredAt(asOf, entry.AffordabilityStatus.ExpiresAt) {
			afDec, err := capabilitypolicy.TryClassifyAffordability(capabilitypolicy.AffordabilityInput{
				SourceAvailable: true, HasCostObs: true, HasBudgetObs: true, Expired: true,
			})
			if err != nil {
				return ConfigTransitionResult{}, err
			}
			entry.AffordabilityStatus.Affordability = afDec.Affordability
			entry.AffordabilityStatus.MissingNotZero = afDec.MissingNotZero
			entry.AffordabilityStatus.MeasuredZeroBudget = afDec.MeasuredZeroBudget
			entry.AffordabilityStatus.Reason = afDec.Reason
			entry.Reading.Affordability = afDec.Affordability
		}

		var matchedProfile *CompetenceProfile
		compStr := "unknown"
		if best.hasMatch {
			cp := best.profile.Clone()
			matchedProfile = &cp
			compStr = best.compStr
		}

		// Re-evaluate Fit at new asOf and target context so drifted/expired fit becomes unknown.
		if entry.FitStatus.HasObservation {
			fitCompat := fitCompatibleWithTarget(
				entry.FitStatus.ModelProfile, entry.FitStatus.WorkloadDefinition,
				target, len(entry.HistoricalProfiles) > 0, best.hasMatch, matchedProfile,
			)
			fitDec, err := capabilitypolicy.TryClassifyFit(capabilitypolicy.FitInput{
				HasFitObs:               true,
				Expired:                 isExpiredAt(asOf, entry.FitStatus.ExpiresAt),
				Compatible:              fitCompat,
				ExplicitlyInappropriate: entry.FitStatus.ExplicitlyInappropriate,
				Appropriate:             entry.FitStatus.Appropriate,
				HasLimitations:          hasActiveLimitation(entry.Limitations, asOf),
				HasFallbacks:            len(entry.Fallbacks) > 0,
			})
			if err != nil {
				return ConfigTransitionResult{}, err
			}
			entry.FitStatus.Fit = fitDec.Fit
			entry.FitStatus.Reason = fitDec.Reason
			entry.Reading.Fit = fitDec.Fit
		} else {
			entry.Reading.Fit = "unknown"
		}

		fiveDec, err := capabilitypolicy.TryNormalizeFiveDimensions(capabilitypolicy.FiveDimensionsInput{
			Availability:      entry.Reading.Availability,
			ClaimedPermission: PermissionRecheckRequired,
			Competence:        compStr,
			Affordability:     entry.Reading.Affordability,
			Fit:               entry.Reading.Fit,
		})
		if err != nil || !fiveDec.Valid {
			return ConfigTransitionResult{}, NewError(DiagIncompatible, fmt.Sprintf("transition five dimensions invalid for %q: %v", entry.Capability, err), ErrInvalid)
		}

		entry.Compatibility = nonNilSlice(newCompats)
		entry.Reading.Availability = fiveDec.Availability
		entry.Reading.Permission = fiveDec.Permission
		entry.Reading.Competence = fiveDec.Competence
		entry.Reading.Affordability = fiveDec.Affordability
		entry.Reading.Fit = fiveDec.Fit
		entry.Reading.Profile = matchedProfile
		entry.Reading.ObservedAt = asOf
		entry.Reading.ExpiresAt = earliestUnexpired(asOf, entry.AvailabilityStatus.ExpiresAt, entry.AffordabilityStatus.ExpiresAt, entry.FitStatus.ExpiresAt, profileExpiryPtr(matchedProfile, entry.ProfileExpirations))
		if err := entry.Reading.Validate(); err != nil {
			return ConfigTransitionResult{}, err
		}
		compNow[entry.Capability] = entry.Reading.Competence
	}

	changed := true
	for changed {
		changed = false
		for _, dep := range updated.Dependencies {
			if _, already := revalSet[dep.DependentID]; !already && affectedBySet(dep.Requires, invalidRoots) {
				revalSet[dep.DependentID] = struct{}{}
				invalidRoots[dep.DependentID] = struct{}{}
				changed = true
			}
		}
	}
	for _, dep := range updated.Dependencies {
		if _, inv := revalSet[dep.DependentID]; !inv && affectedBySet(dep.Requires, validRoots) {
			stillAppSet[dep.DependentID] = struct{}{}
		}
	}

	return ConfigTransitionResult{
		UpdatedFacet:         updated,
		StillApplicable:      sortedSetKeys(stillAppSet),
		RequiresRevalidation: sortedSetKeys(revalSet),
		CompetenceNow:        compNow,
		Verdicts:             allVerdicts,
	}, nil
}

// CapabilitySimulationResult captures pure counterfactual impact (Experiment E /
// simulate --without-capability) without touching durable heads.
type CapabilitySimulationResult struct {
	Removed            []string                    `json:"removed"`
	NewlyAffected      []string                    `json:"newlyAffected"`
	AffectedCapability []string                    `json:"affectedCapabilities"`
	BlockedPlans       []string                    `json:"blockedPlans"`
	Unaffected         []string                    `json:"unaffected"`
	AvailableFallbacks map[string][]FallbackOption `json:"availableFallbacks"`
	HeadWrites         int                         `json:"headWrites"`
}

// SimulateWithout runs a strictly read-only counterfactual removal simulation
// over facet and dependencies for an authorized audience with zero durable writes.
func SimulateWithout(audience Audience, facet CapabilityFacet, removed []string) (CapabilitySimulationResult, error) {
	if err := firstErr(audience.Validate(), facet.Validate(), validateIDSlice("simulate.removed", removed)); err != nil {
		return CapabilitySimulationResult{}, err
	}
	if !audience.MatchesSubject(facet.Subject) || audience.PartitionKey() != facet.Partition {
		return CapabilitySimulationResult{}, NewNotVisibleError()
	}
	remSet := make(map[string]struct{}, len(removed))
	for _, r := range removed {
		remSet[r] = struct{}{}
	}

	entryAvail := make(map[string]string, len(facet.Entries))
	for _, entry := range facet.Entries {
		entryAvail[entry.Capability] = entry.Reading.Availability
	}

	newlyAffectedSet := make(map[string]struct{})
	affectedCaps := make(map[string]struct{})
	unaffected := make([]string, 0)
	fallbacks := make(map[string][]FallbackOption)

	// Pass 1: Identify all directly affected capabilities before evaluating
	// fallback availability so fallbacks sorted later alphabetically are never
	// falsely advertised when also affected by removed.
	for _, entry := range facet.Entries {
		_, hit := remSet[entry.Capability]
		for _, src := range entry.SourceIDs {
			if _, rm := remSet[src]; rm {
				hit = true
			}
		}
		for _, cids := range entry.ProfileCohortIDs {
			for _, cid := range cids {
				if _, rm := remSet[cid]; rm {
					hit = true
				}
			}
		}
		for _, prof := range entry.HistoricalProfiles {
			irrel := effectiveMethodIrrelevance(prof.Key, facet.Context.MethodIrrelevance)
			dimVals := [][2]string{
				{"capability", prof.Key.Capability},
				{"workloadDefinition", prof.Key.WorkloadDefinition},
				{"modelProfile", prof.Key.ModelProfile},
				{"policyProfile", prof.Key.PolicyProfile},
				{"toolProfile", prof.Key.ToolProfile},
				{"environment", prof.Key.Environment},
				{"evaluationMethod", prof.Key.EvaluationMethod},
				{"population", prof.Key.Population},
			}
			for _, dv := range dimVals {
				if slices.Contains(irrel, dv[0]) {
					continue
				}
				if _, rm := remSet[dv[1]]; rm {
					hit = true
				}
			}
		}
		if !hit {
			unaffected = append(unaffected, entry.Capability)
			continue
		}
		affectedCaps[entry.Capability] = struct{}{}
		remSet[entry.Capability] = struct{}{}
		for _, cids := range entry.ProfileCohortIDs {
			for _, cid := range cids {
				remSet[cid] = struct{}{}
			}
		}
	}

	// Pass 2: Collect viable fallbacks excluding any removed, affected, or
	// already-unavailable fallback capability.
	for _, entry := range facet.Entries {
		if _, isAffected := affectedCaps[entry.Capability]; !isAffected {
			continue
		}
		var viable []FallbackOption
		for _, fb := range entry.Fallbacks {
			if _, blocked := remSet[fb.FallbackCapability]; blocked {
				continue
			}
			if affectedBySet(fb.RequiredComponents, remSet) {
				continue
			}
			if entryAvail[fb.FallbackCapability] == "unavailable" {
				continue
			}
			viable = append(viable, fb.Clone())
		}
		sortFallbacksDeterministic(viable)
		if len(viable) > 0 {
			fallbacks[entry.Capability] = viable
		}
	}

	changed := true
	for changed {
		changed = false
		for _, dep := range facet.Dependencies {
			if _, seen := newlyAffectedSet[dep.DependentID]; !seen && affectedBySet(dep.Requires, remSet) {
				newlyAffectedSet[dep.DependentID] = struct{}{}
				remSet[dep.DependentID] = struct{}{}
				changed = true
			}
		}
	}

	affectedAll := sortedSetKeys(affectedCaps)
	newlyAffected := sortedSetKeys(newlyAffectedSet)
	blockedPlans := sortedSetKeys(newlyAffectedSet)
	for _, ac := range affectedAll {
		if !slices.Contains(blockedPlans, ac) {
			blockedPlans = append(blockedPlans, ac)
		}
	}
	sort.Strings(blockedPlans)
	sort.Strings(unaffected)

	return CapabilitySimulationResult{
		Removed:            sortedUniqueStrings(removed),
		NewlyAffected:      newlyAffected,
		AffectedCapability: affectedAll,
		BlockedPlans:       blockedPlans,
		Unaffected:         unaffected,
		AvailableFallbacks: fallbacks,
		HeadWrites:         0,
	}, nil
}

// CompareDecimals compares two fixed-point Decimals using exact base-10 integer
// scaling. Mismatched units fail closed with DiagIncompatible.
func CompareDecimals(a, b Decimal) (int, error) {
	if err := firstErr(a.Validate(), b.Validate()); err != nil {
		return 0, err
	}
	if a.Unit != b.Unit {
		return 0, NewError(DiagIncompatible, fmt.Sprintf("cannot compare Decimal units %q and %q", a.Unit, b.Unit), ErrInvalid)
	}
	av, bv := a.Value, b.Value
	if a.Scale < b.Scale {
		scaled, ok := scaleInt64Pow10(av, b.Scale-a.Scale)
		if !ok {
			if av >= 0 {
				return 1, nil
			}
			return -1, nil
		}
		av = scaled
	} else if b.Scale < a.Scale {
		scaled, ok := scaleInt64Pow10(bv, a.Scale-b.Scale)
		if !ok {
			if bv >= 0 {
				return -1, nil
			}
			return 1, nil
		}
		bv = scaled
	}
	switch {
	case av < bv:
		return -1, nil
	case av > bv:
		return 1, nil
	default:
		return 0, nil
	}
}

func scaleInt64Pow10(v int64, delta int32) (int64, bool) {
	if v == 0 || delta == 0 {
		return v, true
	}
	if delta < 0 || delta > 18 {
		return 0, false
	}
	factor := uint64(1)
	for i := int32(0); i < delta; i++ {
		factor *= 10
	}
	neg := v < 0
	var mag uint64
	if neg {
		if v == math.MinInt64 {
			mag = uint64(1) << 63
		} else {
			mag = uint64(-v)
		}
	} else {
		mag = uint64(v)
	}
	hi, lo := bits.Mul64(mag, factor)
	if hi != 0 {
		return 0, false
	}
	if neg {
		if lo > uint64(math.MaxInt64)+1 {
			return 0, false
		}
		if lo == uint64(math.MaxInt64)+1 {
			return math.MinInt64, true
		}
		return -int64(lo), true
	}
	if lo > math.MaxInt64 {
		return 0, false
	}
	return int64(lo), true
}

func computeCompetenceRateSummary(prof CompetenceProfile, zeroDenom bool, warning string) (CompetenceRateSummary, error) {
	if zeroDenom || prof.Counts.Eligible == 0 {
		return CompetenceRateSummary{
			Key: prof.Key.Clone(), Counts: prof.Counts,
			SamplingWindow: prof.SamplingWindow, Provenance: prof.Provenance,
			RateStatus: "unknown", ZeroDenominator: true, CoverageWarning: warning,
		}, nil
	}
	const scaleFactor = uint64(1_000_000)
	hi, lo := bits.Mul64(uint64(prof.Counts.Pass), scaleFactor)
	q, _ := bits.Div64(hi, lo, uint64(prof.Counts.Eligible))
	if q > math.MaxInt64 {
		return CompetenceRateSummary{}, NewError(DiagIncompatible, "pass rate overflow", ErrInvalid)
	}
	rate := Decimal{Value: int64(q), Scale: 6, Unit: "ratio"}
	if err := rate.Validate(); err != nil {
		return CompetenceRateSummary{}, err
	}
	return CompetenceRateSummary{
		Key: prof.Key.Clone(), Counts: prof.Counts,
		SamplingWindow: prof.SamplingWindow, Provenance: prof.Provenance,
		RateStatus: "measured", ZeroDenominator: false, PassRate: &rate, CoverageWarning: warning,
	}, nil
}

// -----------------------------------------------------------------------------
// CapabilityReducer implementing FacetReducer for ProjectionBuilder integration.
// -----------------------------------------------------------------------------

// CapabilityReducer implements FacetReducer for FacetCapabilities without
// mutable global state.
type CapabilityReducer struct {
	SourceKeys []string
}

var _ FacetReducer = (*CapabilityReducer)(nil)

// NewCapabilityReducer constructs a deterministic FacetCapabilities reducer.
func NewCapabilityReducer(sourceKeys ...string) *CapabilityReducer {
	keys := slices.Clone(sourceKeys)
	if len(keys) == 0 {
		keys = []string{CapabilitiesSourceKey}
	}
	return &CapabilityReducer{SourceKeys: keys}
}

// Kind returns FacetCapabilities.
func (*CapabilityReducer) Kind() FacetKind { return FacetCapabilities }

// CapabilitySnapshotRecord decodes either a full CapabilityBuildInput bundle or
// individual typed capability records inside snapshot buckets. Every snapshot
// record MUST carry an Audience (directly or via BuildInput.Audience) matching
// the Cut's Subject and Partition.
type CapabilitySnapshotRecord struct {
	Audience        *Audience                     `json:"audience,omitempty"`
	BuildInput      *CapabilityBuildInput         `json:"buildInput,omitempty"`
	Receipt         *OutcomeReceipt               `json:"receipt,omitempty"`
	Cohort          *CohortAggregate              `json:"cohort,omitempty"`
	Availability    *CapabilityAvailabilityInput  `json:"availability,omitempty"`
	Affordability   *CapabilityAffordabilityInput `json:"affordability,omitempty"`
	Fit             *CapabilityFitInput           `json:"fit,omitempty"`
	Limitation      *LimitationEntry              `json:"limitation,omitempty"`
	Fallback        *FallbackOption               `json:"fallback,omitempty"`
	Dependency      *CapabilityDependency         `json:"dependency,omitempty"`
	AuthoritySignal *AuthorityAssertion           `json:"authoritySignal,omitempty"`
	Context         *ApplicabilityContext         `json:"context,omitempty"`
}

// Reduce decodes snapshot buckets, evaluates capabilities via S3 policy rules,
// enforces Audience/Subject/Partition isolation and Limits, and produces a
// canonical FacetPayload.
func (r *CapabilityReducer) Reduce(ctx context.Context, cut Cut, snapshots map[string][]json.RawMessage, limits Limits) (FacetPayload, error) {
	if err := ctx.Err(); err != nil {
		return FacetPayload{}, NewError(DiagUnavailable, "capability reduce cancelled", err)
	}
	if err := firstErr(cut.Validate(), limits.Validate()); err != nil {
		return FacetPayload{}, err
	}
	keys := sortedUniqueStrings(r.SourceKeys)
	if len(keys) == 0 {
		keys = []string{CapabilitiesSourceKey}
	}

	type taggedBody struct {
		sourceKey string
		idx       int
		body      json.RawMessage
	}
	var matchedKeys []string
	var missingKeys []string
	var totalBytes int
	var allBodies []taggedBody

	for _, k := range keys {
		items, ok := snapshots[k]
		if !ok {
			missingKeys = append(missingKeys, k)
			continue
		}
		matchedKeys = append(matchedKeys, k)
		for _, item := range items {
			totalBytes += len(item)
		}
		if limits.MaxSourceBytes > 0 && totalBytes > limits.MaxSourceBytes {
			return FacetPayload{}, NewError(DiagBudgetExceeded, fmt.Sprintf("capability snapshot bytes %d exceed maxSourceBytes %d", totalBytes, limits.MaxSourceBytes), ErrBudgetExceeded)
		}
		bodies, err := extractValidatedSnapshotBodies(k, items)
		if err != nil {
			return FacetPayload{}, err
		}
		for idx, body := range bodies {
			allBodies = append(allBodies, taggedBody{sourceKey: k, idx: idx, body: body})
		}
	}
	if len(missingKeys) > 0 {
		if reqID, missingReq := missingRequiredPin(cut.SourcePins, missingKeys); missingReq {
			return FacetPayload{}, NewError(DiagIncompleteHistory, fmt.Sprintf("missing required capability source %q", reqID), ErrUnavailable)
		}
	}
	if len(matchedKeys) == 0 {
		cov := defaultCoverageFromPins(cut.SourcePins, FacetCapabilities, keys)
		if len(cov) == 0 {
			cov = []SourceCoverage{{
				SourceID: keys[0], Facet: FacetCapabilities, Required: false,
				Status: CoverageUnavailable, Reason: "optional capability source absent from snapshot cut", Diagnostic: DiagUnavailable,
			}}
		}
		deps := collectPinDependencies(cut.SourcePins, keys)
		if len(deps) == 0 {
			deps = sortedUniqueStrings(keys)
		}
		return (CapabilityFacet{
			Schema: SchemaVersion, Domain: DomainCapabilitiesFacet,
			Subject: cut.Subject, Partition: cut.Partition,
			PolicyRevision: cut.PolicyRevision, ConfigRef: cut.ConfigRef,
			AsOf: cut.AsOf.UTC(), Entries: []CapabilityEntry{},
			Dependencies: []CapabilityDependency{}, Coverage: cov, Conflicts: []Conflict{},
		}).FacetPayload(deps)
	}

	merged := CapabilityBuildInput{
		PolicyRevision: cut.PolicyRevision,
		ConfigRef:      cut.ConfigRef,
		AsOf:           cut.AsOf.UTC(),
	}
	for _, pin := range cut.SourcePins {
		if slices.Contains(keys, pin.SourceID) {
			merged.Coverage = append(merged.Coverage, SourceCoverage{
				SourceID: pin.SourceID, Facet: FacetCapabilities, Required: pin.Required, Status: pin.Coverage,
			})
		}
	}

	haveAudience := false
	haveContext := false
	var contextCanon string
	setContext := func(c ApplicabilityContext) error {
		if isEmptyApplicabilityContext(c) {
			return nil
		}
		cb, err := CanonicalJSON(c.Clone())
		if err != nil {
			return err
		}
		if haveContext && contextCanon != string(cb) {
			return NewError(DiagConflict, "conflicting applicability contexts within capability snapshot cut", ErrConflict)
		}
		merged.Context = c.Clone()
		contextCanon = string(cb)
		haveContext = true
		return nil
	}
	bindAudience := func(aud Audience) error {
		if err := aud.Validate(); err != nil {
			return err
		}
		if !aud.MatchesSubject(cut.Subject) || aud.PartitionKey() != cut.Partition {
			return NewNotVisibleError()
		}
		if haveAudience && !merged.Audience.Equal(aud) {
			return NewNotVisibleError()
		}
		merged.Audience = aud
		haveAudience = true
		return nil
	}

	for _, tb := range allBodies {
		var env CapabilitySnapshotRecord
		if err := DecodeStrictJSON(tb.body, &env); err == nil && hasAnyCapabilityField(env) {
			if env.Audience != nil {
				if err := bindAudience(*env.Audience); err != nil {
					return FacetPayload{}, err
				}
			}
			if env.BuildInput != nil {
				if err := env.BuildInput.Validate(); err != nil {
					return FacetPayload{}, fmt.Errorf("%s[%d]: %w", tb.sourceKey, tb.idx, err)
				}
				if err := bindAudience(env.BuildInput.Audience); err != nil {
					return FacetPayload{}, err
				}
				if env.BuildInput.PolicyRevision != cut.PolicyRevision || !env.BuildInput.ConfigRef.Equal(cut.ConfigRef) {
					return FacetPayload{}, NewError(DiagPinChanged, fmt.Sprintf("%s[%d]: capability buildInput policy/config pin mismatch with cut", tb.sourceKey, tb.idx), ErrConflict)
				}
				if err := setContext(env.BuildInput.Context); err != nil {
					return FacetPayload{}, err
				}
				mergeCapabilityBuildInput(&merged, *env.BuildInput)
			} else if env.Audience == nil {
				return FacetPayload{}, NewNotVisibleError()
			}
			if env.Context != nil {
				if err := setContext(*env.Context); err != nil {
					return FacetPayload{}, err
				}
			}
			appendCapabilitySnapshotRecord(&merged, env)
			continue
		}
		var direct CapabilityBuildInput
		if err := DecodeStrictJSON(tb.body, &direct); err != nil {
			return FacetPayload{}, fmt.Errorf("%s[%d]: %w", tb.sourceKey, tb.idx, err)
		}
		if err := bindAudience(direct.Audience); err != nil {
			return FacetPayload{}, err
		}
		if direct.PolicyRevision != cut.PolicyRevision || !direct.ConfigRef.Equal(cut.ConfigRef) {
			return FacetPayload{}, NewError(DiagPinChanged, fmt.Sprintf("%s[%d]: capability buildInput policy/config pin mismatch with cut", tb.sourceKey, tb.idx), ErrConflict)
		}
		if err := setContext(direct.Context); err != nil {
			return FacetPayload{}, err
		}
		mergeCapabilityBuildInput(&merged, direct)
	}
	if !haveAudience {
		if len(allBodies) == 0 {
			cov := defaultCoverageFromPins(cut.SourcePins, FacetCapabilities, keys)
			deps := collectPinDependencies(cut.SourcePins, keys)
			if len(deps) == 0 {
				deps = sortedUniqueStrings(matchedKeys)
			}
			return (CapabilityFacet{
				Schema: SchemaVersion, Domain: DomainCapabilitiesFacet,
				Subject: cut.Subject, Partition: cut.Partition,
				PolicyRevision: cut.PolicyRevision, ConfigRef: cut.ConfigRef,
				AsOf: cut.AsOf.UTC(), Entries: []CapabilityEntry{},
				Dependencies: []CapabilityDependency{}, Coverage: cov, Conflicts: []Conflict{},
			}).FacetPayload(deps)
		}
		return FacetPayload{}, NewNotVisibleError()
	}
	facet, err := BuildCapabilityFacet(ctx, merged)
	if err != nil {
		return FacetPayload{}, err
	}
	if limits.MaxItems > 0 && len(facet.Entries) > limits.MaxItems {
		return FacetPayload{}, NewError(DiagBudgetExceeded, fmt.Sprintf("capability entries %d exceed maxItems %d", len(facet.Entries), limits.MaxItems), ErrBudgetExceeded)
	}
	deps := collectPinDependencies(cut.SourcePins, keys)
	if len(deps) == 0 {
		deps = sortedUniqueStrings(matchedKeys)
	}
	payload, err := facet.FacetPayload(deps)
	if err != nil {
		return FacetPayload{}, err
	}
	if limits.MaxBytes > 0 && len(payload.CanonicalJSON) > limits.MaxBytes {
		return FacetPayload{}, NewError(DiagBudgetExceeded, fmt.Sprintf("capability facet payload %d bytes exceeds maxBytes %d", len(payload.CanonicalJSON), limits.MaxBytes), ErrBudgetExceeded)
	}
	return payload, nil
}

func mergeCapabilityBuildInput(dst *CapabilityBuildInput, src CapabilityBuildInput) {
	dst.Receipts = append(dst.Receipts, src.Receipts...)
	dst.Cohorts = append(dst.Cohorts, src.Cohorts...)
	dst.Availability = append(dst.Availability, src.Availability...)
	dst.Affordability = append(dst.Affordability, src.Affordability...)
	dst.Fits = append(dst.Fits, src.Fits...)
	dst.Limitations = append(dst.Limitations, src.Limitations...)
	dst.Fallbacks = append(dst.Fallbacks, src.Fallbacks...)
	dst.Dependencies = append(dst.Dependencies, src.Dependencies...)
	dst.AuthoritySignals = append(dst.AuthoritySignals, src.AuthoritySignals...)
	dst.AllowConflicts = dst.AllowConflicts || src.AllowConflicts
	dst.Coverage = append(dst.Coverage, src.Coverage...)
}

func appendCapabilitySnapshotRecord(dst *CapabilityBuildInput, env CapabilitySnapshotRecord) {
	if env.Receipt != nil {
		dst.Receipts = append(dst.Receipts, *env.Receipt)
	}
	if env.Cohort != nil {
		dst.Cohorts = append(dst.Cohorts, *env.Cohort)
	}
	if env.Availability != nil {
		dst.Availability = append(dst.Availability, *env.Availability)
	}
	if env.Affordability != nil {
		dst.Affordability = append(dst.Affordability, *env.Affordability)
	}
	if env.Fit != nil {
		dst.Fits = append(dst.Fits, *env.Fit)
	}
	if env.Limitation != nil {
		dst.Limitations = append(dst.Limitations, *env.Limitation)
	}
	if env.Fallback != nil {
		dst.Fallbacks = append(dst.Fallbacks, *env.Fallback)
	}
	if env.Dependency != nil {
		dst.Dependencies = append(dst.Dependencies, *env.Dependency)
	}
	if env.AuthoritySignal != nil {
		dst.AuthoritySignals = append(dst.AuthoritySignals, *env.AuthoritySignal)
	}
}

func hasAnyCapabilityField(env CapabilitySnapshotRecord) bool {
	return env.Audience != nil || env.BuildInput != nil || env.Receipt != nil || env.Cohort != nil ||
		env.Availability != nil || env.Affordability != nil || env.Fit != nil ||
		env.Limitation != nil || env.Fallback != nil || env.Dependency != nil ||
		env.AuthoritySignal != nil || env.Context != nil
}

// -----------------------------------------------------------------------------
// Internal sorting, validation, and arithmetic helpers.
// -----------------------------------------------------------------------------

func isExpiredAt(asOf time.Time, expiresAt *time.Time) bool {
	return expiresAt != nil && !asOf.UTC().Before(expiresAt.UTC())
}

func validateNonNegativeDecimal(field string, d *Decimal) error {
	if d != nil && d.Value < 0 {
		return NewError(DiagIncompatible, field+" cannot be negative", ErrInvalid)
	}
	return nil
}

func refVisibleToAudience(scopeRef string, aud Audience) bool {
	if scopeRef == "" {
		return true
	}
	return scopeRef == aud.PartitionKey() ||
		scopeRef == aud.SubjectID().Key() ||
		scopeRef == aud.SubjectID().String()
}

func validateCapabilityInputScopes(in CapabilityBuildInput) error {
	aud := in.Audience
	for _, r := range in.Receipts {
		if !refVisibleToAudience(r.EvidenceRef.ScopeRef, aud) {
			return NewNotVisibleError()
		}
	}
	for _, c := range in.Cohorts {
		for _, ref := range c.EvidenceRefs {
			if !refVisibleToAudience(ref.ScopeRef, aud) {
				return NewNotVisibleError()
			}
		}
	}
	for _, av := range in.Availability {
		if av.EvidenceRef != nil && !refVisibleToAudience(av.EvidenceRef.ScopeRef, aud) {
			return NewNotVisibleError()
		}
	}
	for _, af := range in.Affordability {
		if af.EvidenceRef != nil && !refVisibleToAudience(af.EvidenceRef.ScopeRef, aud) {
			return NewNotVisibleError()
		}
	}
	for _, fi := range in.Fits {
		if fi.EvidenceRef != nil && !refVisibleToAudience(fi.EvidenceRef.ScopeRef, aud) {
			return NewNotVisibleError()
		}
	}
	for _, lim := range in.Limitations {
		if !refVisibleToAudience(lim.ScopeRef, aud) {
			return NewNotVisibleError()
		}
		for _, ref := range lim.EvidenceRefs {
			if !refVisibleToAudience(ref.ScopeRef, aud) {
				return NewNotVisibleError()
			}
		}
	}
	return nil
}

func effectiveMethodIrrelevance(key CompetenceKey, policy map[string][]string) []string {
	if policy == nil {
		return key.IrrelevantDimensions
	}
	declared, ok := policy[key.EvaluationMethod]
	if !ok {
		return nil
	}
	var out []string
	for _, d := range key.IrrelevantDimensions {
		if slices.Contains(declared, d) {
			out = append(out, d)
		}
	}
	return out
}

func isEmptyApplicabilityContext(c ApplicabilityContext) bool {
	return c.Capability == "" && c.WorkloadDefinition == "" && c.ModelProfile == "" &&
		c.PolicyProfile == "" && c.ToolProfile == "" && c.Environment == "" &&
		c.EvaluationMethod == "" && c.Population == "" && c.PerCapability == nil &&
		c.MethodIrrelevance == nil && c.ExplicitTransferPanels == nil
}

func canonicalLess(a, b any) bool {
	ba, _ := CanonicalJSON(a)
	bb, _ := CanonicalJSON(b)
	return string(ba) < string(bb)
}

func availSeverityRank(s string) int {
	switch s {
	case "unavailable":
		return 3
	case "unknown":
		return 2
	case "degraded":
		return 1
	case "available":
		return 0
	default:
		return 2
	}
}

func affordSeverityRank(s string) int {
	switch s {
	case "unaffordable":
		return 2
	case "unknown":
		return 1
	case "affordable":
		return 0
	default:
		return 1
	}
}

func fitSeverityRank(s string) int {
	switch s {
	case "inappropriate":
		return 3
	case "unknown":
		return 2
	case "conditional":
		return 1
	case "appropriate":
		return 0
	default:
		return 2
	}
}

func availReplaces(cand, prev CapabilityAvailabilityInput, asOf time.Time) bool {
	if !cand.ObservedAt.UTC().Equal(prev.ObservedAt.UTC()) {
		return cand.ObservedAt.UTC().After(prev.ObservedAt.UTC())
	}
	cd, _ := capabilitypolicy.TryClassifyAvailability(capabilitypolicy.AvailabilityInput{
		SourceAvailable: cand.SourceAvailable, InventoryPresent: cand.InventoryPresent,
		Degraded: cand.Degraded, Cordoned: cand.Cordoned, HasCapacityObs: cand.HasCapacityObs,
		ZeroCapacity: cand.ZeroCapacity, Expired: isExpiredAt(asOf, cand.ExpiresAt), Revoked: cand.Revoked,
	})
	pd, _ := capabilitypolicy.TryClassifyAvailability(capabilitypolicy.AvailabilityInput{
		SourceAvailable: prev.SourceAvailable, InventoryPresent: prev.InventoryPresent,
		Degraded: prev.Degraded, Cordoned: prev.Cordoned, HasCapacityObs: prev.HasCapacityObs,
		ZeroCapacity: prev.ZeroCapacity, Expired: isExpiredAt(asOf, prev.ExpiresAt), Revoked: prev.Revoked,
	})
	if r1, r2 := availSeverityRank(cd.Availability), availSeverityRank(pd.Availability); r1 != r2 {
		return r1 > r2
	}
	return canonicalLess(cand, prev)
}

func affordReplaces(cand, prev CapabilityAffordabilityInput, asOf time.Time) bool {
	if !cand.ObservedAt.UTC().Equal(prev.ObservedAt.UTC()) {
		return cand.ObservedAt.UTC().After(prev.ObservedAt.UTC())
	}
	evalOne := func(af CapabilityAffordabilityInput) int {
		within := false
		if af.CostEstimate != nil && af.BudgetRemaining != nil {
			if cmp, err := CompareDecimals(*af.CostEstimate, *af.BudgetRemaining); err == nil && cmp <= 0 {
				within = true
			}
		}
		d, _ := capabilitypolicy.TryClassifyAffordability(capabilitypolicy.AffordabilityInput{
			SourceAvailable: af.SourceAvailable, HasCostObs: af.CostEstimate != nil,
			HasBudgetObs: af.UnlimitedBudget || af.BudgetRemaining != nil,
			Expired:      isExpiredAt(asOf, af.ExpiresAt), Revoked: af.Revoked,
			UnlimitedBudget: af.UnlimitedBudget, ZeroRemainingBudget: af.MeasuredZeroBudget, CostWithinBudget: within,
		})
		return affordSeverityRank(d.Affordability)
	}
	if r1, r2 := evalOne(cand), evalOne(prev); r1 != r2 {
		return r1 > r2
	}
	return canonicalLess(cand, prev)
}

func fitReplaces(cand, prev CapabilityFitInput, asOf time.Time) bool {
	if !cand.ObservedAt.UTC().Equal(prev.ObservedAt.UTC()) {
		return cand.ObservedAt.UTC().After(prev.ObservedAt.UTC())
	}
	cExp, pExp := isExpiredAt(asOf, cand.ExpiresAt), isExpiredAt(asOf, prev.ExpiresAt)
	if cExp != pExp {
		return cExp
	}
	if cand.ExplicitlyInappropriate != prev.ExplicitlyInappropriate {
		return cand.ExplicitlyInappropriate
	}
	if cand.Appropriate != prev.Appropriate {
		return !cand.Appropriate
	}
	return canonicalLess(cand, prev)
}

func pickBetterProfile(cur, cand bestMatchedProfile) bestMatchedProfile {
	if cur.compStr == "" {
		return cand
	}
	if cand.hasMatch != cur.hasMatch {
		if cand.hasMatch {
			return cand
		}
		return cur
	}
	if cand.hasMatch {
		candHasDenom := cand.profile.Counts.Eligible > 0
		curHasDenom := cur.profile.Counts.Eligible > 0
		if candHasDenom != curHasDenom {
			if candHasDenom {
				return cand
			}
			return cur
		}
		if !cand.profile.ObservedAt.Equal(cur.profile.ObservedAt) {
			if cand.profile.ObservedAt.After(cur.profile.ObservedAt) {
				return cand
			}
			return cur
		}
	}
	return cur
}

func fitCompatibleWithTarget(
	fitModel, fitWorkload string,
	target ApplicabilityContext,
	hasProfiles, compCompat bool,
	matched *CompetenceProfile,
) bool {
	if hasProfiles && !compCompat {
		return false
	}
	modelIrrel := false
	if matched != nil {
		modelIrrel = slices.Contains(effectiveMethodIrrelevance(matched.Key, target.MethodIrrelevance), "modelProfile")
	}
	if fitModel != "" && !modelIrrel {
		if target.ModelProfile == "" || fitModel != target.ModelProfile {
			return false
		}
	}
	if fitWorkload != "" {
		if target.WorkloadDefinition == "" || fitWorkload != target.WorkloadDefinition {
			return false
		}
	}
	return true
}

func earliestUnexpired(asOf time.Time, ptrs ...*time.Time) *time.Time {
	var best *time.Time
	for _, p := range ptrs {
		if p == nil || isExpiredAt(asOf, p) {
			continue
		}
		u := p.UTC()
		if best == nil || u.Before(*best) {
			best = &u
		}
	}
	return best
}

func profileExpiryPtr(matched *CompetenceProfile, exps map[string]time.Time) *time.Time {
	if matched == nil || len(exps) == 0 {
		return nil
	}
	if t, ok := exps[competenceProfileID(*matched)]; ok {
		u := t.UTC()
		return &u
	}
	return nil
}

func validateExpiresAfter(field string, observed time.Time, expires *time.Time) error {
	if expires != nil && expires.Before(observed) {
		return NewError(DiagIncompatible, field+" precedes observation time", ErrInvalid)
	}
	return nil
}

func validateProvenance(field, prov string) error {
	if prov != "test" && prov != "production" {
		return NewError(DiagIncompatible, fmt.Sprintf("%s must be test or production, got %q", field, prov), ErrInvalid)
	}
	return nil
}

func addCompetenceCounts(a, b CompetenceCounts) (CompetenceCounts, error) {
	addU64 := func(x, y Uint64Str) (Uint64Str, error) {
		if math.MaxUint64-uint64(x) < uint64(y) {
			return 0, NewError(DiagIncompatible, "competenceCounts sum overflow", ErrInvalid)
		}
		return Uint64Str(uint64(x) + uint64(y)), nil
	}
	if a.Unit == "" {
		a.Unit = b.Unit
	} else if b.Unit != "" && a.Unit != b.Unit {
		return CompetenceCounts{}, NewError(DiagConflict, fmt.Sprintf("cannot mix cohort units %q and %q", a.Unit, b.Unit), ErrConflict)
	}
	var err error
	if a.Pass, err = addU64(a.Pass, b.Pass); err != nil {
		return CompetenceCounts{}, err
	}
	if a.Fail, err = addU64(a.Fail, b.Fail); err != nil {
		return CompetenceCounts{}, err
	}
	if a.Abstain, err = addU64(a.Abstain, b.Abstain); err != nil {
		return CompetenceCounts{}, err
	}
	if a.Eligible, err = addU64(a.Eligible, b.Eligible); err != nil {
		return CompetenceCounts{}, err
	}
	if a.Missing, err = addU64(a.Missing, b.Missing); err != nil {
		return CompetenceCounts{}, err
	}
	if a.Excluded, err = addU64(a.Excluded, b.Excluded); err != nil {
		return CompetenceCounts{}, err
	}
	if a.Incomplete, err = addU64(a.Incomplete, b.Incomplete); err != nil {
		return CompetenceCounts{}, err
	}
	if a.Late, err = addU64(a.Late, b.Late); err != nil {
		return CompetenceCounts{}, err
	}
	return a, a.Validate()
}

func competenceBucketID(k CompetenceKey, provenance, window, unit string) string {
	return tupleDigest(
		"competence-bucket",
		k.Capability, k.WorkloadDefinition, k.ModelProfile, k.PolicyProfile,
		k.ToolProfile, k.Environment, k.EvaluationMethod, k.Population,
		strings.Join(k.IrrelevantDimensions, ","), provenance, window, unit,
	)
}

func competenceProfileID(p CompetenceProfile) string {
	return competenceBucketID(p.Key, p.Provenance, p.SamplingWindow, p.Counts.Unit)
}

func capClampStr(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	return "__invalid__"
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func fallbackNames(xs []FallbackOption) []string {
	out := make([]string, 0, len(xs))
	for _, x := range xs {
		out = append(out, x.FallbackCapability)
	}
	return sortedUniqueStrings(out)
}

func hasBlockingLimitation(lims []LimitationEntry, asOf time.Time) bool {
	for _, l := range lims {
		if !l.Revoked && !isExpiredAt(asOf, l.ExpiresAt) && l.Severity == "blocking" {
			return true
		}
	}
	return false
}

func hasActiveLimitation(lims []LimitationEntry, asOf time.Time) bool {
	for _, l := range lims {
		if !l.Revoked && !isExpiredAt(asOf, l.ExpiresAt) {
			return true
		}
	}
	return false
}

func sortProfilesDeterministic(xs []CompetenceProfile) {
	sort.Slice(xs, func(i, j int) bool {
		if c := compareCompetenceKeys(xs[i].Key, xs[j].Key); c != 0 {
			return c < 0
		}
		if xs[i].SamplingWindow != xs[j].SamplingWindow {
			return xs[i].SamplingWindow < xs[j].SamplingWindow
		}
		if xs[i].Provenance != xs[j].Provenance {
			return xs[i].Provenance < xs[j].Provenance
		}
		return xs[i].Counts.Unit < xs[j].Counts.Unit
	})
}

func sortUnkeyedDeterministic(xs []UnkeyedAggregate) {
	sort.Slice(xs, func(i, j int) bool {
		if c := compareCompetenceKeys(xs[i].Key, xs[j].Key); c != 0 {
			return c < 0
		}
		return xs[i].CohortID < xs[j].CohortID
	})
}

func sortRateSummariesDeterministic(xs []CompetenceRateSummary) {
	sort.Slice(xs, func(i, j int) bool {
		if c := compareCompetenceKeys(xs[i].Key, xs[j].Key); c != 0 {
			return c < 0
		}
		if xs[i].SamplingWindow != xs[j].SamplingWindow {
			return xs[i].SamplingWindow < xs[j].SamplingWindow
		}
		if xs[i].Provenance != xs[j].Provenance {
			return xs[i].Provenance < xs[j].Provenance
		}
		return xs[i].Counts.Unit < xs[j].Counts.Unit
	})
}

func sortCompatibilityDeterministic(xs []CompatibilityVerdict) {
	sort.SliceStable(xs, func(i, j int) bool {
		if c := compareCompetenceKeys(xs[i].Key, xs[j].Key); c != 0 {
			return c < 0
		}
		if xs[i].Compatible != xs[j].Compatible {
			return xs[i].Compatible
		}
		return xs[i].Reason < xs[j].Reason
	})
}

func sortLimitationsDeterministic(xs []LimitationEntry) {
	sort.Slice(xs, func(i, j int) bool {
		if xs[i].Severity != xs[j].Severity {
			return xs[i].Severity < xs[j].Severity
		}
		return xs[i].ID < xs[j].ID
	})
}

func sortFallbacksDeterministic(xs []FallbackOption) {
	sort.Slice(xs, func(i, j int) bool {
		if xs[i].Priority != xs[j].Priority {
			return xs[i].Priority < xs[j].Priority
		}
		if xs[i].FallbackCapability != xs[j].FallbackCapability {
			return xs[i].FallbackCapability < xs[j].FallbackCapability
		}
		return xs[i].ID < xs[j].ID
	})
}

func nonNilSlice[T any](in []T) []T {
	if in == nil {
		return []T{}
	}
	return in
}

func affectedBySet(requires []string, removed map[string]struct{}) bool {
	for _, r := range requires {
		if _, ok := removed[r]; ok {
			return true
		}
	}
	return false
}

func sortedSetKeys(m map[string]struct{}) []string {
	if len(m) == 0 {
		return []string{}
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sortedMapKeys[V any](m map[string]V) []string {
	if len(m) == 0 {
		return []string{}
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
