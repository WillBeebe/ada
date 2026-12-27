package self

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/ada/self/internal/claimpolicy"
)

// Frozen S2 claim-graph domain tags, built-in v1 predicate names, and snapshot keys.
const (
	DomainClaim          = "sui.claim/v1"
	DomainKnowledgeFacet = "sui.facet.knowledge/v1"
	KnowledgeSourceKey   = "claims"

	PredicateReviewIndependence = "review.independence"
	PredicateSkillDemonstrated  = "skill.demonstrated"
	PredicatePreferenceDeclared = "preference.declared"
	PredicateStrategyLimited    = "strategy.limited"
	PredicateBuildObserved      = "build.observed"
)

// -----------------------------------------------------------------------------
// Strict typed claim value payloads for the built-in v1 predicates.
// -----------------------------------------------------------------------------

// ReviewIndependenceValue is the typed payload for review.independence v1.
type ReviewIndependenceValue struct {
	ReviewerID  string `json:"reviewerId"`
	Independent bool   `json:"independent"`
	Method      string `json:"method"`
	ScopeRef    string `json:"scopeRef"`
}

func (v ReviewIndependenceValue) Validate() error {
	return firstErr(
		checkIDs(
			[2]string{"reviewIndependence.reviewerId", v.ReviewerID},
			[2]string{"reviewIndependence.scopeRef", v.ScopeRef},
		),
		validateLabel("reviewIndependence.method", v.Method),
	)
}

// SkillDemonstratedValue is the typed payload for skill.demonstrated v1.
type SkillDemonstratedValue struct {
	Skill            string    `json:"skill"`
	Demonstrated     bool      `json:"demonstrated"`
	PassCount        Uint64Str `json:"passCount"`
	EligibleCount    Uint64Str `json:"eligibleCount"`
	EvaluationMethod string    `json:"evaluationMethod"`
	ModelProfile     string    `json:"modelProfile"`
	PolicyProfile    string    `json:"policyProfile"`
	ToolProfile      string    `json:"toolProfile"`
	Environment      string    `json:"environment"`
}

func (v SkillDemonstratedValue) Validate() error {
	return firstErr(
		checkIDs(
			[2]string{"skillDemonstrated.skill", v.Skill},
			[2]string{"skillDemonstrated.evaluationMethod", v.EvaluationMethod},
			[2]string{"skillDemonstrated.modelProfile", v.ModelProfile},
			[2]string{"skillDemonstrated.policyProfile", v.PolicyProfile},
			[2]string{"skillDemonstrated.toolProfile", v.ToolProfile},
			[2]string{"skillDemonstrated.environment", v.Environment},
		),
		condErr(v.PassCount > v.EligibleCount, func() error {
			return NewError(DiagConflict, "skillDemonstrated.passCount exceeds eligibleCount", ErrInvalid)
		}),
	)
}

// PreferenceDeclaredValue is the typed payload for preference.declared v1.
type PreferenceDeclaredValue struct {
	Key          string `json:"key"`
	Value        string `json:"value"`
	Counterparty string `json:"counterparty"`
	Explicit     bool   `json:"explicit"`
	ScopeRef     string `json:"scopeRef"`
}

func (v PreferenceDeclaredValue) Validate() error {
	return firstErr(
		checkIDs(
			[2]string{"preferenceDeclared.key", v.Key},
			[2]string{"preferenceDeclared.counterparty", v.Counterparty},
			[2]string{"preferenceDeclared.scopeRef", v.ScopeRef},
		),
		validateReason("preferenceDeclared.value", v.Value),
	)
}

// StrategyLimitedValue is the typed payload for strategy.limited v1.
type StrategyLimitedValue struct {
	Strategy          string `json:"strategy"`
	Limitation        string `json:"limitation"`
	AffectedDimension string `json:"affectedDimension"`
	Fallback          string `json:"fallback,omitempty"`
	Severity          string `json:"severity"`
}

func (v StrategyLimitedValue) Validate() error {
	return firstErr(
		validateID("strategyLimited.strategy", v.Strategy),
		validateReason("strategyLimited.limitation", v.Limitation),
		validateLabel("strategyLimited.affectedDimension", v.AffectedDimension),
		validateOptionalID("strategyLimited.fallback", v.Fallback),
		validateLabel("strategyLimited.severity", v.Severity),
	)
}

// BuildObservedValue is the typed payload for build.observed v1.
type BuildObservedValue struct {
	Target         string `json:"target"`
	Revision       string `json:"revision"`
	Passed         bool   `json:"passed"`
	Toolchain      string `json:"toolchain"`
	Environment    string `json:"environment"`
	ArtifactDigest Digest `json:"artifactDigest"`
}

func (v BuildObservedValue) Validate() error {
	return firstErr(
		checkIDs(
			[2]string{"buildObserved.target", v.Target},
			[2]string{"buildObserved.revision", v.Revision},
			[2]string{"buildObserved.toolchain", v.Toolchain},
			[2]string{"buildObserved.environment", v.Environment},
		),
		wrapField("buildObserved.artifactDigest", v.ArtifactDigest.Validate()),
	)
}

// -----------------------------------------------------------------------------
// Versioned PredicateRegistry.
// -----------------------------------------------------------------------------

// PredicateSpec defines one versioned predicate contract: strict typed value
// validator, method requirement, admitted origins, relevant config dimensions,
// and formal counterexample rejection rule.
type PredicateSpec struct {
	Name              string
	Version           int
	MethodRequired    bool
	AdmittedOrigins   []ProvenanceOrigin
	ConfigDimensions  []string
	ValidateValue     func(raw json.RawMessage) ([]byte, error)
	EvaluateRejection func(claimTypedValue json.RawMessage, contrary []EvidenceInput) bool
}

// AdmitsOrigin reports whether origin is admitted by this predicate.
func (s PredicateSpec) AdmitsOrigin(origin ProvenanceOrigin) bool {
	return slices.Contains(s.AdmittedOrigins, origin)
}

func (s PredicateSpec) cloneMeta() PredicateSpec {
	s.AdmittedOrigins = slices.Clone(s.AdmittedOrigins)
	s.ConfigDimensions = slices.Clone(s.ConfigDimensions)
	return s
}

type predicateKey struct {
	name    string
	version int
}

// PredicateRegistry stores versioned predicate contracts without global mutable
// state. Unknown predicates or versions fail closed.
type PredicateRegistry struct {
	specs map[predicateKey]PredicateSpec
}

// NewPredicateRegistry creates an empty versioned PredicateRegistry.
func NewPredicateRegistry() *PredicateRegistry {
	return &PredicateRegistry{specs: make(map[predicateKey]PredicateSpec)}
}

// NewDefaultPredicateRegistry creates a fresh PredicateRegistry populated with
// the frozen v1 built-in predicates.
func NewDefaultPredicateRegistry() *PredicateRegistry {
	r := NewPredicateRegistry()
	builtins := []PredicateSpec{
		{
			Name:             PredicateReviewIndependence,
			Version:          1,
			MethodRequired:   true,
			AdmittedOrigins:  []ProvenanceOrigin{OriginObserved, OriginInferred},
			ConfigDimensions: []string{"policyProfile"},
			ValidateValue:    strictValidateTypedValue[ReviewIndependenceValue],
			EvaluateRejection: func(claimRaw json.RawMessage, contrary []EvidenceInput) bool {
				var claimVal ReviewIndependenceValue
				if err := DecodeStrictJSON(claimRaw, &claimVal); err != nil {
					return false
				}
				for _, ev := range contrary {
					if ev.RejectsClaim {
						return true
					}
					if len(ev.TypedValue) > 0 {
						var cv ReviewIndependenceValue
						if err := DecodeStrictJSON(ev.TypedValue, &cv); err == nil && cv.ReviewerID == claimVal.ReviewerID && cv.Independent != claimVal.Independent {
							return true
						}
					}
				}
				return false
			},
		},
		{
			Name:             PredicateSkillDemonstrated,
			Version:          1,
			MethodRequired:   true,
			AdmittedOrigins:  []ProvenanceOrigin{OriginObserved, OriginInferred},
			ConfigDimensions: []string{"modelProfile", "policyProfile", "toolProfile", "environment"},
			ValidateValue:    strictValidateTypedValue[SkillDemonstratedValue],
			EvaluateRejection: func(claimRaw json.RawMessage, contrary []EvidenceInput) bool {
				var claimVal SkillDemonstratedValue
				if err := DecodeStrictJSON(claimRaw, &claimVal); err != nil {
					return false
				}
				for _, ev := range contrary {
					if ev.RejectsClaim {
						return true
					}
					if len(ev.TypedValue) > 0 {
						var cv SkillDemonstratedValue
						if err := DecodeStrictJSON(ev.TypedValue, &cv); err == nil && cv.Skill == claimVal.Skill && cv.Demonstrated != claimVal.Demonstrated {
							return true
						}
					}
				}
				return false
			},
		},
		{
			Name:             PredicatePreferenceDeclared,
			Version:          1,
			MethodRequired:   false,
			AdmittedOrigins:  []ProvenanceOrigin{OriginObserved, OriginReported},
			ConfigDimensions: nil,
			ValidateValue:    strictValidateTypedValue[PreferenceDeclaredValue],
			EvaluateRejection: func(_ json.RawMessage, contrary []EvidenceInput) bool {
				for _, ev := range contrary {
					if ev.RejectsClaim {
						return true
					}
				}
				return false
			},
		},
		{
			Name:             PredicateStrategyLimited,
			Version:          1,
			MethodRequired:   true,
			AdmittedOrigins:  []ProvenanceOrigin{OriginObserved, OriginInferred},
			ConfigDimensions: []string{"modelProfile", "policyProfile", "toolProfile", "environment"},
			ValidateValue:    strictValidateTypedValue[StrategyLimitedValue],
			EvaluateRejection: func(_ json.RawMessage, contrary []EvidenceInput) bool {
				for _, ev := range contrary {
					if ev.RejectsClaim {
						return true
					}
				}
				return false
			},
		},
		{
			Name:             PredicateBuildObserved,
			Version:          1,
			MethodRequired:   true,
			AdmittedOrigins:  []ProvenanceOrigin{OriginObserved, OriginInferred},
			ConfigDimensions: []string{"toolProfile", "environment"},
			ValidateValue:    strictValidateTypedValue[BuildObservedValue],
			EvaluateRejection: func(claimRaw json.RawMessage, contrary []EvidenceInput) bool {
				var claimVal BuildObservedValue
				if err := DecodeStrictJSON(claimRaw, &claimVal); err != nil {
					return false
				}
				for _, ev := range contrary {
					if ev.RejectsClaim {
						return true
					}
					if len(ev.TypedValue) > 0 {
						var cv BuildObservedValue
						if err := DecodeStrictJSON(ev.TypedValue, &cv); err == nil && cv.Target == claimVal.Target && cv.Revision == claimVal.Revision && cv.Passed != claimVal.Passed {
							return true
						}
					}
				}
				return false
			},
		},
	}
	for _, s := range builtins {
		if err := r.Register(s); err != nil {
			panic(fmt.Sprintf("self: invalid built-in predicate %s: %v", s.Name, err))
		}
	}
	return r
}

func strictValidateTypedValue[T validator](raw json.RawMessage) ([]byte, error) {
	var v T
	if err := DecodeStrictJSON(raw, &v); err != nil {
		return nil, err
	}
	if err := v.Validate(); err != nil {
		return nil, err
	}
	return CanonicalJSON(v)
}

// Register adds one versioned predicate contract, failing closed on invalid
// names, versions, origins, nil validators, or duplicate (name, version).
func (r *PredicateRegistry) Register(spec PredicateSpec) error {
	if r == nil {
		return NewError(DiagIncompatible, "nil predicate registry", ErrInvalid)
	}
	if err := validateBoundedText("predicate.name", spec.Name, MaxPredicateLen, true); err != nil {
		return err
	}
	if spec.Version < 1 {
		return NewError(DiagIncompatible, fmt.Sprintf("predicate %q version must be >= 1", spec.Name), ErrInvalid)
	}
	if spec.ValidateValue == nil {
		return NewError(DiagIncompatible, fmt.Sprintf("predicate %q requires ValidateValue", spec.Name), ErrInvalid)
	}
	if len(spec.AdmittedOrigins) == 0 {
		return NewError(DiagIncompatible, fmt.Sprintf("predicate %q requires at least one admitted origin", spec.Name), ErrInvalid)
	}
	for _, o := range spec.AdmittedOrigins {
		if err := o.Validate(); err != nil {
			return err
		}
		if o == OriginHypothesized {
			return NewError(DiagConflict, fmt.Sprintf("predicate %q cannot admit hypothesized as independent evidence origin", spec.Name), ErrInvalid)
		}
	}
	for _, dim := range spec.ConfigDimensions {
		if err := validateLabel("predicate.configDimension", dim); err != nil {
			return err
		}
	}
	k := predicateKey{name: spec.Name, version: spec.Version}
	if r.specs == nil {
		r.specs = make(map[predicateKey]PredicateSpec)
	}
	if _, dup := r.specs[k]; dup {
		return NewError(DiagConflict, fmt.Sprintf("duplicate predicate %q v%d", spec.Name, spec.Version), ErrConflict)
	}
	cp := spec.cloneMeta()
	slices.Sort(cp.AdmittedOrigins)
	cp.AdmittedOrigins = slices.Compact(cp.AdmittedOrigins)
	slices.Sort(cp.ConfigDimensions)
	cp.ConfigDimensions = slices.Compact(cp.ConfigDimensions)
	r.specs[k] = cp
	return nil
}

// Lookup returns the exact registered predicate contract for (name, version).
func (r *PredicateRegistry) Lookup(name string, version int) (PredicateSpec, bool) {
	if r == nil || r.specs == nil || version < 1 {
		return PredicateSpec{}, false
	}
	spec, ok := r.specs[predicateKey{name: name, version: version}]
	if !ok {
		return PredicateSpec{}, false
	}
	return spec.cloneMeta(), true
}

// LookupLatest returns the highest registered version of name.
func (r *PredicateRegistry) LookupLatest(name string) (PredicateSpec, bool) {
	if r == nil || r.specs == nil {
		return PredicateSpec{}, false
	}
	var best PredicateSpec
	found := false
	for k, spec := range r.specs {
		if k.name == name && (!found || k.version > best.Version) {
			best = spec
			found = true
		}
	}
	if !found {
		return PredicateSpec{}, false
	}
	return best.cloneMeta(), true
}

// List returns all registered predicate specs sorted by (name, version).
func (r *PredicateRegistry) List() []PredicateSpec {
	if r == nil || len(r.specs) == 0 {
		return []PredicateSpec{}
	}
	out := make([]PredicateSpec, 0, len(r.specs))
	for _, spec := range r.specs {
		out = append(out, spec.cloneMeta())
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].Version < out[j].Version
	})
	return out
}

// -----------------------------------------------------------------------------
// Claim identity, canonical digests, edge helpers, and Fari 5 policy wrappers.
// -----------------------------------------------------------------------------

type claimContentDigestInput struct {
	Schema     int              `json:"schema"`
	ID         string           `json:"id"`
	Revision   string           `json:"revision"`
	Subject    Subject          `json:"subject"`
	Predicate  string           `json:"predicate"`
	TypedValue json.RawMessage  `json:"typedValue"`
	ScopeRef   string           `json:"scopeRef"`
	Origin     ProvenanceOrigin `json:"origin"`
	ValidFrom  string           `json:"validFrom"`
	MethodRef  *Ref             `json:"methodRef,omitempty"`
}

// ClaimContentDigest returns the canonical domain-separated SHA-256 digest of
// a claim revision's immutable authored proposition content (independent of
// mutable finding/currency transitions or revocation scrubbing so pinned
// DependsOn/Supersedes refs remain stable across revalidation while catching
// any body or proposition substitution).
func ClaimContentDigest(c Claim) (Digest, error) {
	if err := c.Validate(); err != nil {
		return "", err
	}
	canonVal, err := CanonicalizeRawJSON(c.TypedValue)
	if err != nil {
		return "", err
	}
	return DomainDigest(DomainClaim, SchemaVersion, claimContentDigestInput{
		Schema:     c.Schema,
		ID:         c.ID,
		Revision:   c.Revision,
		Subject:    c.Subject,
		Predicate:  c.Predicate,
		TypedValue: json.RawMessage(canonVal),
		ScopeRef:   c.ScopeRef,
		Origin:     c.Origin,
		ValidFrom:  c.ValidFrom.UTC().Format(time.RFC3339Nano),
		MethodRef:  c.MethodRef.Clone(),
	})
}

// ClaimRef constructs the canonical pinned Ref for claim revision c.
func ClaimRef(c Claim) (Ref, error) {
	dig, err := ClaimContentDigest(c)
	if err != nil {
		return Ref{}, err
	}
	return Ref{
		ID:       c.ID,
		Revision: c.Revision,
		Digest:   dig,
		ScopeRef: c.ScopeRef,
	}, nil
}

// NewClaimEdge constructs and validates a directed ClaimEdge where From is the
// source claim (e.g. dependent, successor, or motivating claim) and To is the
// target claim (e.g. upstream dependency, superseded predecessor, or target).
func NewClaimEdge(kind ClaimEdgeKind, from, to Ref) (ClaimEdge, error) {
	edge := ClaimEdge{Kind: kind, From: from, To: to}
	if err := edge.Validate(); err != nil {
		return ClaimEdge{}, err
	}
	dec, err := claimpolicy.TryClassifyEdgeKind(string(kind))
	if err != nil {
		return ClaimEdge{}, NewError(DiagIncompatible, fmt.Sprintf("claim policy trap: %v", err), ErrInvalid)
	}
	if !dec.Valid {
		return ClaimEdge{}, NewError(DiagIncompatible, fmt.Sprintf("invalid claim edge kind %q", kind), ErrInvalid)
	}
	return edge, nil
}

// ValidateClaimAxes verifies that c's three independent axes (Origin, Finding,
// Currency) form a legal state under the compiled Fari 5 claimpolicy.
func ValidateClaimAxes(c Claim) error {
	if err := c.Validate(); err != nil {
		return err
	}
	dec, err := claimpolicy.TryValidateAxes(
		claimClampPolicyStr(string(c.Origin)),
		claimClampPolicyStr(string(c.Finding)),
		claimClampPolicyStr(string(c.Currency)),
	)
	if err != nil {
		return NewError(DiagIncompatible, fmt.Sprintf("claim axes policy trap: %v", err), ErrInvalid)
	}
	if !dec.Valid {
		return NewError(DiagConflict, fmt.Sprintf("invalid claim axes (%s): %s", dec.Code, dec.Reason), ErrConflict)
	}
	return nil
}

// ClaimUsable reports whether c is currently usable as non-hypothesized
// supported/verified knowledge under the compiled Fari 5 claimpolicy.
func ClaimUsable(c Claim) bool {
	dec, err := claimpolicy.TryValidateAxes(
		claimClampPolicyStr(string(c.Origin)),
		claimClampPolicyStr(string(c.Finding)),
		claimClampPolicyStr(string(c.Currency)),
	)
	return err == nil && dec.Valid && dec.UsableForSupport
}

// ClaimTransitionRequest specifies one claim state transition checked by the
// compiled Fari 5 claimpolicy transition table.
type ClaimTransitionRequest struct {
	CurrentOrigin         ProvenanceOrigin `json:"currentOrigin"`
	CurrentFinding        ClaimFinding     `json:"currentFinding"`
	CurrentCurrency       ClaimCurrency    `json:"currentCurrency"`
	Trigger               string           `json:"trigger"`
	HasNamedMethod        bool             `json:"hasNamedMethod"`
	MethodIndependent     bool             `json:"methodIndependent"`
	MethodRequired        bool             `json:"methodRequired"`
	PolicyRevisionPresent bool             `json:"policyRevisionPresent"`
	HasHypothesisAncestor bool             `json:"hasHypothesisAncestor"`
	IsAdvisory            bool             `json:"isAdvisory"`
	MeetsRejectionRule    bool             `json:"meetsRejectionRule"`
	HasRemainingSupport   bool             `json:"hasRemainingSupport"`
}

// ClaimTransitionResult returns the Fari 5 transition verdict.
type ClaimTransitionResult struct {
	Allowed          bool             `json:"allowed"`
	RemoveCompletely bool             `json:"removeCompletely"`
	NextOrigin       ProvenanceOrigin `json:"nextOrigin,omitempty"`
	NextFinding      ClaimFinding     `json:"nextFinding,omitempty"`
	NextCurrency     ClaimCurrency    `json:"nextCurrency,omitempty"`
	Usable           bool             `json:"usable"`
	Diagnostic       string           `json:"diagnostic,omitempty"`
	Reason           string           `json:"reason"`
}

// EvaluateClaimTransition evaluates a claim transition against the compiled
// Fari 5 protocol.md §Claims and revision state table.
func EvaluateClaimTransition(req ClaimTransitionRequest) (ClaimTransitionResult, error) {
	dec, err := claimpolicy.TryEvaluateClaimTransition(claimpolicy.ClaimTransitionInput{
		CurrentOrigin:         claimClampPolicyStr(string(req.CurrentOrigin)),
		CurrentFinding:        claimClampPolicyStr(string(req.CurrentFinding)),
		CurrentCurrency:       claimClampPolicyStr(string(req.CurrentCurrency)),
		Trigger:               claimClampPolicyStr(req.Trigger),
		HasNamedMethod:        req.HasNamedMethod,
		MethodIndependent:     req.MethodIndependent,
		MethodRequired:        req.MethodRequired,
		PolicyRevisionPresent: req.PolicyRevisionPresent,
		HasHypothesisAncestor: req.HasHypothesisAncestor,
		IsAdvisory:            req.IsAdvisory,
		MeetsRejectionRule:    req.MeetsRejectionRule,
		HasRemainingSupport:   req.HasRemainingSupport,
	})
	if err != nil {
		return ClaimTransitionResult{}, NewError(DiagIncompatible, fmt.Sprintf("claim transition policy trap: %v", err), ErrInvalid)
	}
	return ClaimTransitionResult{
		Allowed:          dec.Allowed,
		RemoveCompletely: dec.RemoveCompletely,
		NextOrigin:       ProvenanceOrigin(dec.NextOrigin),
		NextFinding:      ClaimFinding(dec.NextFinding),
		NextCurrency:     ClaimCurrency(dec.NextCurrency),
		Usable:           dec.Usable,
		Diagnostic:       dec.Diagnostic,
		Reason:           dec.Reason,
	}, nil
}

// -----------------------------------------------------------------------------
// Claim inputs, evidence inputs, revocation sets, and KnowledgeFacet.
// -----------------------------------------------------------------------------

// EvidenceInput attaches provenance, advisory/staleness/revocation markers, and
// optional structured counterexample payload to a frozen S0 EvidenceRef.
type EvidenceInput struct {
	Evidence          EvidenceRef      `json:"evidence"`
	Origin            ProvenanceOrigin `json:"origin"`
	Advisory          bool             `json:"advisory,omitempty"`
	Stale             bool             `json:"stale,omitempty"`
	Revoked           bool             `json:"revoked,omitempty"`
	HypothesisDerived bool             `json:"hypothesisDerived,omitempty"`
	IndependentMethod bool             `json:"independentMethod,omitempty"`
	RejectsClaim      bool             `json:"rejectsClaim,omitempty"`
	TypedValue        json.RawMessage  `json:"typedValue,omitempty"`
}

// Ref returns the pinned Ref addressing this evidence record.
func (e EvidenceInput) Ref() Ref {
	return Ref{
		ID:       e.Evidence.RecordID,
		Revision: e.Evidence.Revision,
		Digest:   e.Evidence.Digest,
		ScopeRef: e.Evidence.ScopeRef,
	}
}

func (e EvidenceInput) Validate() error {
	return firstErr(
		e.Evidence.Validate(),
		e.Origin.Validate(),
		condErr(len(e.TypedValue) > 0, func() error {
			return validateRawJSON("evidenceInput.typedValue", e.TypedValue, MaxObjectBytes)
		}),
	)
}

func (e EvidenceInput) Clone() EvidenceInput {
	e.Evidence = e.Evidence.Clone()
	e.TypedValue = slices.Clone(e.TypedValue)
	return e
}

// ClaimRecord supplies one claim revision plus its scoped provenance metadata,
// explicit typed edges, and optional inline supporting/contrary evidence.
type ClaimRecord struct {
	Claim              Claim             `json:"claim"`
	PredicateVersion   int               `json:"predicateVersion,omitempty"`
	PolicyRevision     string            `json:"policyRevision,omitempty"`
	ConfigRef          *ConfigRef        `json:"configRef,omitempty"`
	ConfigDimensions   map[string]string `json:"configDimensions,omitempty"`
	Edges              []ClaimEdge       `json:"edges,omitempty"`
	SupportingEvidence []EvidenceInput   `json:"supportingEvidence,omitempty"`
	ContraryEvidence   []EvidenceInput   `json:"contraryEvidence,omitempty"`
	LabelRefs          []string          `json:"labelRefs,omitempty"`
	Revoked            bool              `json:"revoked,omitempty"`
	PinDigest          Digest            `json:"pinDigest,omitempty"`
}

func (r ClaimRecord) effectivePredicateVersion() int {
	if r.PredicateVersion == 0 {
		return 1
	}
	return r.PredicateVersion
}

func (r ClaimRecord) Validate() error {
	if err := firstErr(
		r.Claim.Validate(),
		condErr(r.PredicateVersion < 0, func() error {
			return NewError(DiagIncompatible, "claimRecord.predicateVersion must be >= 0", ErrInvalid)
		}),
		validateOptionalID("claimRecord.policyRevision", r.PolicyRevision),
		condErr(r.ConfigRef != nil, func() error { return wrapField("claimRecord.configRef", r.ConfigRef.Validate()) }),
		validateSlice("claimRecord.edges", r.Edges),
		validateSlice("claimRecord.supportingEvidence", r.SupportingEvidence),
		validateSlice("claimRecord.contraryEvidence", r.ContraryEvidence),
		validateIDSlice("claimRecord.labelRefs", r.LabelRefs),
		condErr(r.PinDigest != "", func() error { return wrapField("claimRecord.pinDigest", r.PinDigest.Validate()) }),
	); err != nil {
		return err
	}
	for k, v := range r.ConfigDimensions {
		if err := validateLabel("claimRecord.configDimensions.key", k); err != nil {
			return err
		}
		if err := validateID("claimRecord.configDimensions.value", v); err != nil {
			return err
		}
	}
	return nil
}

func (r ClaimRecord) Clone() ClaimRecord {
	r.Claim = r.Claim.Clone()
	if r.ConfigRef != nil {
		cp := *r.ConfigRef
		r.ConfigRef = &cp
	}
	if r.ConfigDimensions != nil {
		m := make(map[string]string, len(r.ConfigDimensions))
		for k, v := range r.ConfigDimensions {
			m[k] = v
		}
		r.ConfigDimensions = m
	}
	r.Edges = slices.Clone(r.Edges)
	r.SupportingEvidence = cloneSlice(r.SupportingEvidence)
	r.ContraryEvidence = cloneSlice(r.ContraryEvidence)
	r.LabelRefs = slices.Clone(r.LabelRefs)
	return r
}

// RevocationSet lists claims, refs, owner records, digests, and labels whose
// data MUST be completely omitted from current and historical readings without
// leaving any status or counter revealing existence (C06, C10).
type RevocationSet struct {
	ClaimIDs  []string `json:"claimIds,omitempty"`
	ClaimRevs []Ref    `json:"claimRevs,omitempty"`
	RecordIDs []string `json:"recordIds,omitempty"`
	Digests   []Digest `json:"digests,omitempty"`
	Labels    []string `json:"labels,omitempty"`
}

func (rs RevocationSet) Validate() error {
	if err := firstErr(
		validateIDSlice("revocationSet.claimIds", rs.ClaimIDs),
		validateSlice("revocationSet.claimRevs", rs.ClaimRevs),
		validateIDSlice("revocationSet.recordIds", rs.RecordIDs),
		validateIDSlice("revocationSet.labels", rs.Labels),
	); err != nil {
		return err
	}
	for i, d := range rs.Digests {
		if err := wrapField(fmt.Sprintf("revocationSet.digests[%d]", i), d.Validate()); err != nil {
			return err
		}
	}
	return nil
}

func (rs RevocationSet) Clone() RevocationSet {
	rs.ClaimIDs = slices.Clone(rs.ClaimIDs)
	rs.ClaimRevs = slices.Clone(rs.ClaimRevs)
	rs.RecordIDs = slices.Clone(rs.RecordIDs)
	rs.Digests = slices.Clone(rs.Digests)
	rs.Labels = slices.Clone(rs.Labels)
	return rs
}

type revocationMatcher struct {
	claimIDs  map[string]struct{}
	claimRevs map[claimRevKey]struct{}
	recordIDs map[string]struct{}
	digests   map[Digest]struct{}
	labels    map[string]struct{}
}

type claimRevKey struct {
	id       string
	revision string
}

func newRevocationMatcher(rs RevocationSet) revocationMatcher {
	m := revocationMatcher{
		claimIDs:  make(map[string]struct{}, len(rs.ClaimIDs)),
		claimRevs: make(map[claimRevKey]struct{}, len(rs.ClaimRevs)),
		recordIDs: make(map[string]struct{}, len(rs.RecordIDs)),
		digests:   make(map[Digest]struct{}, len(rs.Digests)),
		labels:    make(map[string]struct{}, len(rs.Labels)),
	}
	for _, id := range rs.ClaimIDs {
		m.claimIDs[id] = struct{}{}
	}
	for _, r := range rs.ClaimRevs {
		m.claimRevs[claimRevKey{id: r.ID, revision: r.Revision}] = struct{}{}
		if r.Digest != "" {
			m.digests[r.Digest] = struct{}{}
		}
	}
	for _, id := range rs.RecordIDs {
		m.recordIDs[id] = struct{}{}
	}
	for _, d := range rs.Digests {
		m.digests[d] = struct{}{}
	}
	for _, l := range rs.Labels {
		m.labels[l] = struct{}{}
	}
	return m
}

func (rs RevocationSet) isEmpty() bool {
	return len(rs.ClaimIDs) == 0 &&
		len(rs.ClaimRevs) == 0 &&
		len(rs.RecordIDs) == 0 &&
		len(rs.Digests) == 0 &&
		len(rs.Labels) == 0
}

func (m revocationMatcher) matchesClaim(rec ClaimRecord, ref Ref) bool {
	if rec.Revoked {
		return true
	}
	if _, ok := m.claimIDs[rec.Claim.ID]; ok {
		return true
	}
	if _, ok := m.claimRevs[claimRevKey{id: rec.Claim.ID, revision: rec.Claim.Revision}]; ok {
		return true
	}
	if _, ok := m.digests[ref.Digest]; ok {
		return true
	}
	if rec.Claim.MethodRef != nil && m.matchesRef(*rec.Claim.MethodRef) {
		return true
	}
	for _, lbl := range rec.LabelRefs {
		if _, ok := m.labels[lbl]; ok {
			return true
		}
	}
	return false
}

func (m revocationMatcher) matchesEvidence(ev EvidenceInput) bool {
	if ev.Revoked {
		return true
	}
	if _, ok := m.recordIDs[ev.Evidence.RecordID]; ok {
		return true
	}
	if _, ok := m.digests[ev.Evidence.Digest]; ok {
		return true
	}
	if _, ok := m.claimRevs[claimRevKey{id: ev.Evidence.RecordID, revision: ev.Evidence.Revision}]; ok {
		return true
	}
	if ev.Evidence.MethodRef != nil && m.matchesRef(*ev.Evidence.MethodRef) {
		return true
	}
	if ev.Evidence.CorrectionHead != nil && m.matchesRef(*ev.Evidence.CorrectionHead) {
		return true
	}
	for _, lbl := range ev.Evidence.LabelRefs {
		if _, ok := m.labels[lbl]; ok {
			return true
		}
	}
	return false
}

func (m revocationMatcher) matchesRef(r Ref) bool {
	if _, ok := m.claimIDs[r.ID]; ok {
		return true
	}
	if _, ok := m.recordIDs[r.ID]; ok {
		return true
	}
	if _, ok := m.claimRevs[claimRevKey{id: r.ID, revision: r.Revision}]; ok {
		return true
	}
	if _, ok := m.digests[r.Digest]; ok {
		return true
	}
	return false
}

// KnowledgeFacet is the immutable, canonical Knowledge faculty payload.
// Revoked claims and revoked evidence are completely absent.
type KnowledgeFacet struct {
	Schema         int              `json:"schema"`
	Subject        Subject          `json:"subject"`
	Partition      string           `json:"partition"`
	PolicyRevision string           `json:"policyRevision"`
	ConfigRef      ConfigRef        `json:"configRef"`
	AsOf           time.Time        `json:"asOf"`
	Claims         []Claim          `json:"claims"`
	Edges          []ClaimEdge      `json:"edges"`
	Conflicts      []Conflict       `json:"conflicts"`
	Coverage       []SourceCoverage `json:"coverage"`
}

func (f KnowledgeFacet) Validate() error {
	if err := firstErr(
		validateSchema("knowledgeFacet", f.Schema),
		f.Subject.Validate(),
		checkIDs(
			[2]string{"knowledgeFacet.partition", f.Partition},
			[2]string{"knowledgeFacet.policyRevision", f.PolicyRevision},
		),
		f.ConfigRef.Validate(),
		validateRequiredTime("knowledgeFacet.asOf", f.AsOf),
		validateSlice("knowledgeFacet.claims", f.Claims),
		validateSlice("knowledgeFacet.edges", f.Edges),
		validateSlice("knowledgeFacet.conflicts", f.Conflicts),
		validateSlice("knowledgeFacet.coverage", f.Coverage),
	); err != nil {
		return err
	}
	for i, c := range f.Claims {
		if !c.Subject.Equal(f.Subject) || c.ScopeRef != f.Partition {
			return NewError(DiagConflict, fmt.Sprintf("knowledgeFacet.claims[%d] subject/scope mismatch", i), ErrConflict)
		}
		if err := ValidateClaimAxes(c); err != nil {
			return fmt.Errorf("knowledgeFacet.claims[%d]: %w", i, err)
		}
	}
	return nil
}

func (f KnowledgeFacet) Clone() KnowledgeFacet {
	f.AsOf = f.AsOf.UTC()
	f.Claims = cloneSlice(f.Claims)
	f.Edges = slices.Clone(f.Edges)
	f.Conflicts = cloneSlice(f.Conflicts)
	f.Coverage = slices.Clone(f.Coverage)
	return f
}

type knowledgeFacetAlias KnowledgeFacet

func (f KnowledgeFacet) MarshalJSON() ([]byte, error) {
	if err := f.Validate(); err != nil {
		return nil, err
	}
	return CanonicalJSON(knowledgeFacetAlias(f))
}

func (f *KnowledgeFacet) UnmarshalJSON(data []byte) error {
	var a knowledgeFacetAlias
	if err := DecodeStrictJSON(data, &a); err != nil {
		return err
	}
	cand := KnowledgeFacet(a)
	if err := cand.Validate(); err != nil {
		return err
	}
	*f = cand
	return nil
}

// Lookup finds the exact claim matching (ID, Revision) and, when ref.Digest is
// populated, verifying exact content digest parity.
func (f KnowledgeFacet) Lookup(ref Ref) (Claim, bool) {
	for _, c := range f.Claims {
		if c.ID != ref.ID || c.Revision != ref.Revision {
			continue
		}
		if ref.ScopeRef != "" && c.ScopeRef != ref.ScopeRef {
			continue
		}
		if ref.Digest != "" {
			dig, err := ClaimContentDigest(c)
			if err != nil || dig != ref.Digest {
				continue
			}
		}
		return c.Clone(), true
	}
	return Claim{}, false
}

// LookupByID returns all revisions of claimID in canonical order.
func (f KnowledgeFacet) LookupByID(claimID string) []Claim {
	out := []Claim{}
	for _, c := range f.Claims {
		if c.ID == claimID {
			out = append(out, c.Clone())
		}
	}
	return out
}

// UsableClaims returns only current, non-hypothesized claims with supported or
// verified findings.
func (f KnowledgeFacet) UsableClaims() []Claim {
	out := []Claim{}
	for _, c := range f.Claims {
		if ClaimUsable(c) {
			out = append(out, c.Clone())
		}
	}
	return out
}

// CurrentClaims returns all non-superseded claims (latest head per claim chain).
func (f KnowledgeFacet) CurrentClaims() []Claim {
	out := []Claim{}
	for _, c := range f.Claims {
		if c.Currency != CurrencySuperseded {
			out = append(out, c.Clone())
		}
	}
	return out
}

// FacetPayload encodes f into a validated S0/S1a FacetPayload with RFC 8785
// canonical JSON and deterministic ComputeFacetDigest.
func (f KnowledgeFacet) FacetPayload(inputDeps []string) (FacetPayload, error) {
	if err := f.Validate(); err != nil {
		return FacetPayload{}, err
	}
	canon, err := CanonicalJSON(knowledgeFacetAlias(f))
	if err != nil {
		return FacetPayload{}, err
	}
	deps := sortedUniqueStrings(inputDeps)
	dig, err := ComputeFacetDigest(f.Partition, FacetKnowledge, SchemaVersion, canon, deps)
	if err != nil {
		return FacetPayload{}, err
	}
	p := FacetPayload{
		Schema:            SchemaVersion,
		Kind:              FacetKnowledge,
		Subject:           f.Subject,
		Partition:         f.Partition,
		LogicalDigest:     dig,
		CanonicalJSON:     json.RawMessage(canon),
		InputDependencies: deps,
	}
	if err := p.Validate(); err != nil {
		return FacetPayload{}, err
	}
	return p, nil
}

// Digest computes the deterministic FacetDigest of f over inputDeps.
func (f KnowledgeFacet) Digest(inputDeps []string) (Digest, error) {
	p, err := f.FacetPayload(inputDeps)
	if err != nil {
		return "", err
	}
	return p.LogicalDigest, nil
}

// -----------------------------------------------------------------------------
// Deterministic KnowledgeFacet builder (full-rebuild oracle).
// -----------------------------------------------------------------------------

// KnowledgeBuildInput supplies all scoped claim revisions, evidence, typed
// edges, revocations, and configuration context for deterministic evaluation.
type KnowledgeBuildInput struct {
	Subject           Subject            `json:"subject"`
	Partition         string             `json:"partition"`
	PolicyRevision    string             `json:"policyRevision"`
	ConfigRef         ConfigRef          `json:"configRef"`
	ConfigDimensions  map[string]string  `json:"configDimensions,omitempty"`
	AsOf              time.Time          `json:"asOf"`
	Records           []ClaimRecord      `json:"records"`
	Evidence          []EvidenceInput    `json:"evidence,omitempty"`
	Edges             []ClaimEdge        `json:"edges,omitempty"`
	Revocations       RevocationSet      `json:"revocations,omitempty"`
	Coverage          []SourceCoverage   `json:"coverage,omitempty"`
	Registry          *PredicateRegistry `json:"-"`
	AllowConflicts    bool               `json:"allowConflicts,omitempty"`
	InputDependencies []string           `json:"inputDependencies,omitempty"`
}

func (in KnowledgeBuildInput) Validate() error {
	if err := firstErr(
		in.Subject.Validate(),
		checkIDs(
			[2]string{"knowledgeBuildInput.partition", in.Partition},
			[2]string{"knowledgeBuildInput.policyRevision", in.PolicyRevision},
		),
		in.ConfigRef.Validate(),
		validateRequiredTime("knowledgeBuildInput.asOf", in.AsOf),
		validateSlice("knowledgeBuildInput.records", in.Records),
		validateSlice("knowledgeBuildInput.evidence", in.Evidence),
		validateSlice("knowledgeBuildInput.edges", in.Edges),
		in.Revocations.Validate(),
		validateSlice("knowledgeBuildInput.coverage", in.Coverage),
		validateIDSlice("knowledgeBuildInput.inputDependencies", in.InputDependencies),
	); err != nil {
		return err
	}
	for k, v := range in.ConfigDimensions {
		if err := validateLabel("knowledgeBuildInput.configDimensions.key", k); err != nil {
			return err
		}
		if err := validateID("knowledgeBuildInput.configDimensions.value", v); err != nil {
			return err
		}
	}
	return nil
}

// KnowledgeBuildResult holds the evaluated KnowledgeFacet, scoped dependency
// index, clean non-revoked evidence map, and any non-blocking conflicts.
type KnowledgeBuildResult struct {
	Facet       KnowledgeFacet
	Index       *ClaimDependencyIndex
	Evidence    map[Ref]EvidenceRef
	ClaimLabels map[Ref][]string
	ClaimRefs   map[Ref]Claim
	Conflicts   []Conflict
	Order       []Ref
	Tainted     map[Ref]bool
}

type claimNode struct {
	rec               ClaimRecord
	ref               Ref
	spec              PredicateSpec
	canonValue        json.RawMessage
	canonicalInputDig Digest
	directRevoked     bool
	removed           bool
	hadRevokedSupport bool
	hasHypAncestor    bool
	isSuperseded      bool
	expired           bool
	configChanged     bool
	upstreamInvalid   bool
	evaluated         Claim
	usable            bool
	hasCredSupport    bool
	hasCredVerify     bool
	hasCredContrary   bool
	meetsRejection    bool
	survivingSupRefs  []Ref
	survivingConRefs  []Ref
	survivingDepRefs  []Ref
	survivingSupPtr   *Ref
	contraryInputs    []EvidenceInput
}

// BuildKnowledgeFacet runs the full-rebuild KnowledgeFacet oracle.
func BuildKnowledgeFacet(ctx context.Context, input KnowledgeBuildInput) (KnowledgeFacet, error) {
	res, err := BuildKnowledge(ctx, input)
	if err != nil {
		return KnowledgeFacet{}, err
	}
	return res.Facet, nil
}

// BuildKnowledge validates predicates, strictly linear supersedes chains,
// acyclic dependsOn/derivedFrom graphs, hypothesis taint propagation, Fari 5
// evidence/state policy, and complete revocation removal.
func BuildKnowledge(ctx context.Context, input KnowledgeBuildInput) (KnowledgeBuildResult, error) {
	if err := ctx.Err(); err != nil {
		return KnowledgeBuildResult{}, NewError(DiagUnavailable, "knowledge build cancelled", err)
	}
	if err := input.Validate(); err != nil {
		return KnowledgeBuildResult{}, err
	}
	reg := input.Registry
	if reg == nil {
		reg = NewDefaultPredicateRegistry()
	}
	revMatch := newRevocationMatcher(input.Revocations)

	// Step 1: Index shared evidence pool, scrubbing revoked entries (including
	// evidence whose MethodRef or CorrectionHead is revoked by ID, digest, or label).
	sharedEvidence := make(map[Ref]EvidenceInput, len(input.Evidence))
	sharedByKey := make(map[claimRevKey]EvidenceInput, len(input.Evidence))
	revokedEvidenceRefs := make(map[Ref]struct{})
	revokedEvidenceDigests := make(map[Digest]struct{})
	revokedClaimRefs := make(map[Ref]struct{})
	revokedClaimKeys := make(map[claimRevKey]struct{})

	markRevokedEv := func(r Ref) {
		revokedEvidenceRefs[r] = struct{}{}
		if r.ScopeRef == "" {
			r.ScopeRef = input.Partition
			revokedEvidenceRefs[r] = struct{}{}
		}
		if r.Digest != "" {
			revokedEvidenceDigests[r.Digest] = struct{}{}
		}
	}
	isRevokedEvRef := func(r Ref) bool {
		if revMatch.matchesRef(r) {
			return true
		}
		if _, ok := revokedEvidenceRefs[r]; ok {
			return true
		}
		if r.ScopeRef == "" {
			norm := r
			norm.ScopeRef = input.Partition
			if _, ok := revokedEvidenceRefs[norm]; ok {
				return true
			}
		}
		if r.Digest != "" {
			if _, ok := revokedEvidenceDigests[r.Digest]; ok {
				return true
			}
		}
		return false
	}

	for _, ev := range input.Evidence {
		ref := ev.Ref()
		if revMatch.matchesEvidence(ev) {
			markRevokedEv(ref)
			continue
		}
		if prev, exists := sharedEvidence[ref]; exists {
			b1, err1 := CanonicalJSON(prev)
			b2, err2 := CanonicalJSON(ev)
			if err1 != nil || err2 != nil || !bytes.Equal(b1, b2) {
				return KnowledgeBuildResult{}, NewError(DiagConflict, fmt.Sprintf("duplicate evidence ref %s@%s with conflicting body", ref.ID, ref.Revision), ErrConflict)
			}
			continue
		}
		sharedEvidence[ref] = ev.Clone()
		sharedByKey[claimRevKey{id: ref.ID, revision: ref.Revision}] = ev.Clone()
	}
	// Propagate label-revoked method/correction refs across sharedEvidence to fixed point.
	for {
		changed := false
		for ref, ev := range sharedEvidence {
			if (ev.Evidence.MethodRef != nil && isRevokedEvRef(*ev.Evidence.MethodRef)) ||
				(ev.Evidence.CorrectionHead != nil && isRevokedEvRef(*ev.Evidence.CorrectionHead)) {
				delete(sharedEvidence, ref)
				delete(sharedByKey, claimRevKey{id: ref.ID, revision: ref.Revision})
				markRevokedEv(ref)
				changed = true
			}
		}
		if !changed {
			break
		}
	}

	// Step 2: Validate every ClaimRecord, predicate schema, scope isolation,
	// and pre-filter duplicate (ID, Revision) conflicts.
	nodesByKey := make(map[claimRevKey]*claimNode, len(input.Records))
	nodesByRef := make(map[Ref]*claimNode, len(input.Records))
	var orderedKeys []claimRevKey

	for i, rawRec := range input.Records {
		rec := rawRec.Clone()
		if !rec.Claim.Subject.Equal(input.Subject) || rec.Claim.ScopeRef != input.Partition {
			dec := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasCrossScopeEdge: true})
			return KnowledgeBuildResult{}, NewError(DiagnosticCode(dec.Diagnostic), fmt.Sprintf("record[%d] %s@%s: %s", i, rec.Claim.ID, rec.Claim.Revision, dec.Reason), ErrConflict)
		}
		spec, ok := reg.Lookup(rec.Claim.Predicate, rec.effectivePredicateVersion())
		if !ok {
			return KnowledgeBuildResult{}, NewError(DiagIncompatible, fmt.Sprintf("unknown predicate %q v%d on claim %s@%s", rec.Claim.Predicate, rec.effectivePredicateVersion(), rec.Claim.ID, rec.Claim.Revision), ErrInvalid)
		}
		canonVal, err := spec.ValidateValue(rec.Claim.TypedValue)
		if err != nil {
			return KnowledgeBuildResult{}, NewError(DiagIncompatible, fmt.Sprintf("claim %s@%s invalid typedValue for %s: %v", rec.Claim.ID, rec.Claim.Revision, spec.Name, err), ErrInvalid)
		}
		rec.Claim.TypedValue = json.RawMessage(canonVal)
		rec.Claim.ValidFrom = rec.Claim.ValidFrom.UTC()
		if rec.Claim.ReviewAfter != nil {
			u := rec.Claim.ReviewAfter.UTC()
			rec.Claim.ReviewAfter = &u
		}
		rec.Claim.DependsOn = claimNormalizeRefs(rec.Claim.DependsOn)
		rec.Claim.Supporting = claimNormalizeRefs(rec.Claim.Supporting)
		rec.Claim.Contrary = claimNormalizeRefs(rec.Claim.Contrary)

		contentDig, err := ClaimContentDigest(rec.Claim)
		if err != nil {
			return KnowledgeBuildResult{}, err
		}
		if rec.PinDigest != "" && rec.PinDigest != contentDig {
			dec := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasPinMismatch: true})
			return KnowledgeBuildResult{}, NewError(DiagnosticCode(dec.Diagnostic), fmt.Sprintf("claim %s@%s pinDigest mismatch: %s", rec.Claim.ID, rec.Claim.Revision, dec.Reason), ErrConflict)
		}
		ref := Ref{
			ID:       rec.Claim.ID,
			Revision: rec.Claim.Revision,
			Digest:   contentDig,
			ScopeRef: rec.Claim.ScopeRef,
		}
		inDig, err := claimInputDigest(rec)
		if err != nil {
			return KnowledgeBuildResult{}, err
		}
		ck := claimRevKey{id: rec.Claim.ID, revision: rec.Claim.Revision}
		if existing, dup := nodesByKey[ck]; dup {
			if existing.canonicalInputDig != inDig {
				dec := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasDuplicateBodyConflict: true})
				return KnowledgeBuildResult{}, NewError(DiagnosticCode(dec.Diagnostic), fmt.Sprintf("claim %s@%s: %s", rec.Claim.ID, rec.Claim.Revision, dec.Reason), ErrConflict)
			}
			continue
		}
		directRev := revMatch.matchesClaim(rec, ref) ||
			(rec.Claim.MethodRef != nil && isRevokedEvRef(*rec.Claim.MethodRef))
		node := &claimNode{
			rec:               rec,
			ref:               ref,
			spec:              spec,
			canonValue:        json.RawMessage(canonVal),
			canonicalInputDig: inDig,
			directRevoked:     directRev,
			removed:           directRev,
		}
		if directRev {
			revokedClaimRefs[ref] = struct{}{}
			revokedClaimKeys[ck] = struct{}{}
		}
		nodesByKey[ck] = node
		nodesByRef[ref] = node
		orderedKeys = append(orderedKeys, ck)
	}
	sort.Slice(orderedKeys, func(i, j int) bool {
		if orderedKeys[i].id != orderedKeys[j].id {
			return orderedKeys[i].id < orderedKeys[j].id
		}
		return orderedKeys[i].revision < orderedKeys[j].revision
	})

	// Step 3: Collect and validate all typed edges, keeping the five edge kinds
	// strictly separate and verifying scope, self-loops, pins, linear supersedes
	// chains, and acyclic dependsOn/derivedFrom graphs (C05).
	edgeSet := make(map[ClaimEdge]struct{})
	addEdge := func(e ClaimEdge) error {
		if err := e.Validate(); err != nil {
			if e.From.Equal(e.To) {
				dec := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasSelfLoop: true})
				return NewError(DiagnosticCode(dec.Diagnostic), dec.Reason, ErrConflict)
			}
			return err
		}
		edec, err := claimpolicy.TryClassifyEdgeKind(string(e.Kind))
		if err != nil || !edec.Valid {
			return NewError(DiagIncompatible, fmt.Sprintf("unknown claim edge kind %q", e.Kind), ErrInvalid)
		}
		if (e.From.ScopeRef != "" && e.From.ScopeRef != input.Partition) || (e.To.ScopeRef != "" && e.To.ScopeRef != input.Partition) {
			dec := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasCrossScopeEdge: true})
			return NewError(DiagnosticCode(dec.Diagnostic), fmt.Sprintf("edge %s (%s -> %s): %s", e.Kind, e.From.ID, e.To.ID, dec.Reason), ErrConflict)
		}
		if e.From.ScopeRef == "" {
			e.From.ScopeRef = input.Partition
		}
		if e.To.ScopeRef == "" {
			e.To.ScopeRef = input.Partition
		}
		edgeSet[e] = struct{}{}
		return nil
	}

	for _, ck := range orderedKeys {
		n := nodesByKey[ck]
		for _, dep := range n.rec.Claim.DependsOn {
			if dep.ID == n.ref.ID && dep.Revision == n.ref.Revision {
				dec := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasSelfLoop: true})
				return KnowledgeBuildResult{}, NewError(DiagnosticCode(dec.Diagnostic), fmt.Sprintf("claim %s@%s dependsOn itself", n.ref.ID, n.ref.Revision), ErrConflict)
			}
			if err := addEdge(ClaimEdge{Kind: EdgeDependsOn, From: n.ref, To: dep}); err != nil {
				return KnowledgeBuildResult{}, err
			}
		}
		if n.rec.Claim.Supersedes != nil {
			sup := *n.rec.Claim.Supersedes
			if sup.ID == n.ref.ID && sup.Revision == n.ref.Revision {
				dec := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasSelfLoop: true})
				return KnowledgeBuildResult{}, NewError(DiagnosticCode(dec.Diagnostic), fmt.Sprintf("claim %s@%s supersedes itself", n.ref.ID, n.ref.Revision), ErrConflict)
			}
			if err := addEdge(ClaimEdge{Kind: EdgeSupersedes, From: n.ref, To: sup}); err != nil {
				return KnowledgeBuildResult{}, err
			}
		}
		for _, e := range n.rec.Edges {
			if err := addEdge(e); err != nil {
				return KnowledgeBuildResult{}, err
			}
		}
	}
	for _, e := range input.Edges {
		if err := addEdge(e); err != nil {
			return KnowledgeBuildResult{}, err
		}
	}

	// Canonical sorted list of all validated edges.
	allEdges := make([]ClaimEdge, 0, len(edgeSet))
	for e := range edgeSet {
		allEdges = append(allEdges, e)
	}
	claimSortEdges(allEdges)

	// Step 4: Verify strictly linear supersedes chains & pinned refs across all
	// non-revoked nodes (C05: reject missing predecessors, forks, cycles, pin mismatches).
	supersedesTarget := make(map[Ref]Ref)  // child -> predecessor
	supersedesChild := make(map[Ref][]Ref) // predecessor -> children
	depTargets := make(map[Ref][]Ref)      // dependent -> upstream refs (dependsOn + derivedFrom)
	contraryEdges := make(map[Ref][]Ref)   // target -> contradicting claim refs

	for _, e := range allEdges {
		fromNode, fromIsClaim := nodesByRef[e.From]
		if !fromIsClaim {
			// Check if From matches a claim (ID, Revision) with a mismatched digest.
			if other, ok := nodesByKey[claimRevKey{id: e.From.ID, revision: e.From.Revision}]; ok {
				if other.ref.Digest != e.From.Digest {
					dec := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasPinMismatch: true})
					return KnowledgeBuildResult{}, NewError(DiagnosticCode(dec.Diagnostic), fmt.Sprintf("edge %s from %s@%s digest mismatch", e.Kind, e.From.ID, e.From.Revision), ErrConflict)
				}
			}
		}
		toNode, toIsClaim := nodesByRef[e.To]
		if !toIsClaim {
			if other, ok := nodesByKey[claimRevKey{id: e.To.ID, revision: e.To.Revision}]; ok {
				if other.ref.Digest != e.To.Digest {
					dec := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasPinMismatch: true})
					return KnowledgeBuildResult{}, NewError(DiagnosticCode(dec.Diagnostic), fmt.Sprintf("edge %s to %s@%s digest mismatch", e.Kind, e.To.ID, e.To.Revision), ErrConflict)
				}
			}
		}
		switch e.Kind {
		case EdgeSupersedes:
			if !fromIsClaim {
				dec := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasMissingPredecessor: true})
				return KnowledgeBuildResult{}, NewError(DiagnosticCode(dec.Diagnostic), fmt.Sprintf("supersedes edge from unknown claim %s@%s", e.From.ID, e.From.Revision), ErrConflict)
			}
			if fromNode.directRevoked {
				continue
			}
			if prevTarget, exists := supersedesTarget[e.From]; exists && !prevTarget.Equal(e.To) {
				dec := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasFork: true})
				return KnowledgeBuildResult{}, NewError(DiagnosticCode(dec.Diagnostic), fmt.Sprintf("claim %s@%s supersedes multiple predecessors", e.From.ID, e.From.Revision), ErrConflict)
			}
			supersedesTarget[e.From] = e.To
			if !toIsClaim {
				// Missing predecessor is allowed ONLY if legitimately revoked.
				if !revMatch.matchesRef(e.To) {
					dec := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasMissingPredecessor: true})
					return KnowledgeBuildResult{}, NewError(DiagnosticCode(dec.Diagnostic), fmt.Sprintf("claim %s@%s supersedes missing predecessor %s@%s", e.From.ID, e.From.Revision, e.To.ID, e.To.Revision), ErrConflict)
				}
			}
			supersedesChild[e.To] = append(supersedesChild[e.To], e.From)
			if toIsClaim && !toNode.directRevoked {
				toNode.isSuperseded = true
			}
		case EdgeDependsOn, EdgeDerivedFrom:
			if fromIsClaim && !fromNode.directRevoked {
				depTargets[e.From] = append(depTargets[e.From], e.To)
			}
		case EdgeContradicts:
			if fromIsClaim && toIsClaim && !fromNode.directRevoked && !toNode.directRevoked {
				contraryEdges[e.To] = append(contraryEdges[e.To], e.From)
				contraryEdges[e.From] = append(contraryEdges[e.From], e.To)
			}
		case EdgeMotivates:
			// Intentionally separate: never propagates invalidation, never taints
			// hypotheses, and never imposes acyclic dependency requirements.
		}
	}

	// Detect supersedes forks (more than one non-revoked child superseding the same predecessor).
	for pred, children := range supersedesChild {
		children = claimNormalizeRefs(children)
		if len(children) > 1 {
			dec := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasFork: true})
			return KnowledgeBuildResult{}, NewError(DiagnosticCode(dec.Diagnostic), fmt.Sprintf("predecessor %s@%s superseded by %d conflicting revisions", pred.ID, pred.Revision, len(children)), ErrConflict)
		}
	}

	// Detect supersedes cycles and unlinked multi-root forks for the same Claim.ID.
	rootsByClaimID := make(map[string][]Ref)
	for _, ck := range orderedKeys {
		n := nodesByKey[ck]
		if n.directRevoked {
			continue
		}
		seen := map[Ref]bool{n.ref: true}
		cur := n.ref
		hasSameIDPred := false
		for {
			pred, ok := supersedesTarget[cur]
			if !ok {
				break
			}
			if seen[pred] {
				dec := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasSupersedesCycle: true})
				return KnowledgeBuildResult{}, NewError(DiagnosticCode(dec.Diagnostic), fmt.Sprintf("supersedes cycle involving %s@%s", pred.ID, pred.Revision), ErrConflict)
			}
			seen[pred] = true
			if pred.ID == n.ref.ID {
				hasSameIDPred = true
			}
			if pn, exists := nodesByRef[pred]; !exists || pn.directRevoked {
				break
			}
			cur = pred
		}
		if !hasSameIDPred {
			rootsByClaimID[n.ref.ID] = append(rootsByClaimID[n.ref.ID], n.ref)
		}
	}
	for id, roots := range rootsByClaimID {
		if len(roots) > 1 {
			dec := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasFork: true})
			return KnowledgeBuildResult{}, NewError(DiagnosticCode(dec.Diagnostic), fmt.Sprintf("claim %q has %d unlinked revision roots", id, len(roots)), ErrConflict)
		}
	}

	// Step 5: Verify acyclic dependsOn + derivedFrom graph and compute deterministic
	// upstream-first topological evaluation order (Kahn's algorithm with stable Ref tie-break).
	activeNodes := make([]Ref, 0, len(orderedKeys))
	activeSet := make(map[Ref]bool, len(orderedKeys))
	for _, ck := range orderedKeys {
		n := nodesByKey[ck]
		if n.directRevoked {
			continue
		}
		activeNodes = append(activeNodes, n.ref)
		activeSet[n.ref] = true
	}
	evalOrder, err := topoSortUpstreamFirst(activeNodes, func(dependent Ref) []Ref {
		var ups []Ref
		for _, u := range claimNormalizeRefs(depTargets[dependent]) {
			if activeSet[u] {
				ups = append(ups, u)
			}
		}
		// Ensure any claim cited in Supporting is evaluated strictly before dependent
		// (self-support is left to Fari 5 evaluate_evidence so it fails closed cleanly).
		if dn, ok := nodesByRef[dependent]; ok {
			for _, sref := range dn.rec.Claim.Supporting {
				if activeSet[sref] && !sref.Equal(dependent) {
					ups = append(ups, sref)
				}
			}
		}
		// Also order superseded predecessor before successor for deterministic lineage.
		if pred, ok := supersedesTarget[dependent]; ok && activeSet[pred] {
			ups = append(ups, pred)
		}
		return claimNormalizeRefs(ups)
	})
	if err != nil {
		dec := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasDependsOnCycle: true})
		return KnowledgeBuildResult{}, NewError(DiagnosticCode(dec.Diagnostic), dec.Reason, ErrConflict)
	}

	// Step 6: Evaluate each active claim in upstream-first topological order via
	// Fari 5 claimpolicy (evidence admissibility, hypothesis taint, expiry,
	// config dimension drift, upstream invalidation, and revocation scrubbing).
	cleanEvidence := make(map[Ref]EvidenceRef)
	for ref, ev := range sharedEvidence {
		if ev.Evidence.ScopeRef == input.Partition {
			cleanEvidence[ref] = ev.Evidence.Clone()
		}
	}

	for _, ref := range evalOrder {
		n := nodesByRef[ref]
		if err := evaluateClaimNode(n, input, nodesByRef, sharedEvidence, sharedByKey, revMatch, revokedEvidenceRefs, revokedClaimRefs, revokedClaimKeys, depTargets[ref], supersedesTarget, cleanEvidence); err != nil {
			return KnowledgeBuildResult{}, err
		}
	}

	// Step 7: Apply credible claim-to-claim contradictions (both EdgeContradicts
	// and Claim.Contrary referencing other claims — never last-write-wins!) once
	// every claim has been evaluated, then propagate any newly disputed upstream
	// claims deterministically down the topological order.
	changedByContradiction := false
	for _, ref := range evalOrder {
		n := nodesByRef[ref]
		if n.removed || n.evaluated.Finding == FindingRefuted {
			continue
		}
		candidates := make([]Ref, 0, len(contraryEdges[ref])+len(n.survivingConRefs))
		candidates = append(candidates, contraryEdges[ref]...)
		candidates = append(candidates, n.survivingConRefs...)
		for _, otherRef := range claimNormalizeRefs(candidates) {
			other, ok := nodesByRef[otherRef]
			if !ok || other.removed || other.hasHypAncestor || other.rec.Claim.Origin == OriginHypothesized {
				continue
			}
			// Only credible non-stale, non-superseded claims with independent basis count as contrary.
			if other.evaluated.Currency != CurrencyCurrent || (!other.hasCredSupport && !other.hasCredVerify) {
				continue
			}
			if !n.hasCredContrary {
				n.hasCredContrary = true
				changedByContradiction = true
			}
			if !slices.Contains(n.survivingConRefs, otherRef) {
				n.survivingConRefs = append(n.survivingConRefs, otherRef)
				n.survivingConRefs = claimNormalizeRefs(n.survivingConRefs)
			}
		}
	}
	if changedByContradiction {
		for _, ref := range evalOrder {
			n := nodesByRef[ref]
			if n.removed {
				continue
			}
			recomputeNodeAfterContradiction(n, input, nodesByRef, depTargets[ref])
		}
	}

	// Step 8: Assemble final clean KnowledgeFacet (revoked claims & refs omitted
	// completely), canonicalize, validate, and construct ClaimDependencyIndex.
	survivingClaims := make([]Claim, 0, len(evalOrder))
	survivingSet := make(map[Ref]bool, len(evalOrder))
	claimRefMap := make(map[Ref]Claim, len(evalOrder))
	claimLabels := make(map[Ref][]string, len(evalOrder))
	taintedMap := make(map[Ref]bool, len(evalOrder))

	for _, ck := range orderedKeys {
		n := nodesByKey[ck]
		if n.removed {
			continue
		}
		c := n.evaluated.Clone()
		survivingClaims = append(survivingClaims, c)
		survivingSet[n.ref] = true
		claimRefMap[n.ref] = c
		lbls := slices.Clone(n.rec.LabelRefs)
		if lbls == nil {
			lbls = []string{}
		}
		sort.Strings(lbls)
		lbls = slices.Compact(lbls)
		claimLabels[n.ref] = lbls
		if n.hasHypAncestor {
			taintedMap[n.ref] = true
		}
	}
	claimSortClaims(survivingClaims)

	survivingEdges := make([]ClaimEdge, 0, len(allEdges))
	for _, e := range allEdges {
		if _, fromRev := revokedClaimRefs[e.From]; fromRev {
			continue
		}
		if _, toRev := revokedClaimRefs[e.To]; toRev {
			continue
		}
		if fn, ok := nodesByRef[e.From]; ok && fn.removed {
			continue
		}
		if tn, ok := nodesByRef[e.To]; ok && tn.removed {
			continue
		}
		if revMatch.matchesRef(e.From) || revMatch.matchesRef(e.To) {
			continue
		}
		survivingEdges = append(survivingEdges, e)
	}
	claimSortEdges(survivingEdges)

	cov := slices.Clone(input.Coverage)
	if cov == nil {
		cov = []SourceCoverage{}
	}
	sort.Slice(cov, func(i, j int) bool {
		if cov[i].SourceID != cov[j].SourceID {
			return cov[i].SourceID < cov[j].SourceID
		}
		return cov[i].Facet < cov[j].Facet
	})

	facet := KnowledgeFacet{
		Schema:         SchemaVersion,
		Subject:        input.Subject,
		Partition:      input.Partition,
		PolicyRevision: input.PolicyRevision,
		ConfigRef:      input.ConfigRef,
		AsOf:           input.AsOf.UTC(),
		Claims:         survivingClaims,
		Edges:          survivingEdges,
		Conflicts:      []Conflict{},
		Coverage:       cov,
	}
	if err := facet.Validate(); err != nil {
		return KnowledgeBuildResult{}, err
	}

	idx, err := NewClaimDependencyIndex(input.Subject, input.Partition, survivingClaims, survivingEdges)
	if err != nil {
		return KnowledgeBuildResult{}, err
	}

	// Scrub any evidence refs that were revoked or belong to removed claims only.
	for ref := range cleanEvidence {
		if revMatch.matchesRef(ref) {
			delete(cleanEvidence, ref)
		}
	}

	return KnowledgeBuildResult{
		Facet:       facet,
		Index:       idx,
		Evidence:    cleanEvidence,
		ClaimLabels: claimLabels,
		ClaimRefs:   claimRefMap,
		Conflicts:   []Conflict{},
		Order:       evalOrder,
		Tainted:     taintedMap,
	}, nil
}

func evaluateClaimNode(
	n *claimNode,
	input KnowledgeBuildInput,
	nodesByRef map[Ref]*claimNode,
	sharedEvidence map[Ref]EvidenceInput,
	sharedByKey map[claimRevKey]EvidenceInput,
	revMatch revocationMatcher,
	revokedEvRefs map[Ref]struct{},
	revokedClaimRefs map[Ref]struct{},
	revokedClaimKeys map[claimRevKey]struct{},
	depRefs []Ref,
	supersedesTarget map[Ref]Ref,
	cleanEvidence map[Ref]EvidenceRef,
) error {
	c := n.rec.Claim
	if c.Origin == OriginHypothesized {
		n.hasHypAncestor = true
	}

	// Check expiry against cut.AsOf (and future ValidFrom).
	if c.ReviewAfter != nil && !input.AsOf.Before(*c.ReviewAfter) {
		n.expired = true
	}
	if c.ValidFrom.After(input.AsOf) {
		n.expired = true
	}

	// Check relevant config dimension drift for this predicate.
	n.configChanged = claimConfigChanged(n.spec, n.rec, input)

	// Inspect inline + referenced evidence maps for this claim.
	inlineSup := make(map[Ref]EvidenceInput, len(n.rec.SupportingEvidence))
	inlineCon := make(map[Ref]EvidenceInput, len(n.rec.ContraryEvidence))
	allSupRefs := slices.Clone(c.Supporting)
	allConRefs := slices.Clone(c.Contrary)

	inlineCleanEv := make(map[Ref]EvidenceRef, len(n.rec.SupportingEvidence)+len(n.rec.ContraryEvidence))
	evMethodRevoked := func(ev EvidenceInput) bool {
		if ev.Evidence.MethodRef != nil {
			m := *ev.Evidence.MethodRef
			if _, ok := revokedEvRefs[m]; ok {
				return true
			}
			if m.ScopeRef == "" {
				m.ScopeRef = input.Partition
				if _, ok := revokedEvRefs[m]; ok {
					return true
				}
			}
		}
		if ev.Evidence.CorrectionHead != nil {
			ch := *ev.Evidence.CorrectionHead
			if _, ok := revokedEvRefs[ch]; ok {
				return true
			}
			if ch.ScopeRef == "" {
				ch.ScopeRef = input.Partition
				if _, ok := revokedEvRefs[ch]; ok {
					return true
				}
			}
		}
		return false
	}
	for _, ev := range n.rec.SupportingEvidence {
		er := ev.Ref()
		if revMatch.matchesEvidence(ev) || evMethodRevoked(ev) {
			n.hadRevokedSupport = true
			continue
		}
		inlineSup[er] = ev
		allSupRefs = append(allSupRefs, er)
		if ev.Evidence.ScopeRef == input.Partition {
			inlineCleanEv[er] = ev.Evidence.Clone()
		}
	}
	for _, ev := range n.rec.ContraryEvidence {
		er := ev.Ref()
		if revMatch.matchesEvidence(ev) || evMethodRevoked(ev) {
			continue
		}
		inlineCon[er] = ev
		allConRefs = append(allConRefs, er)
		if ev.Evidence.ScopeRef == input.Partition {
			inlineCleanEv[er] = ev.Evidence.Clone()
		}
	}
	allSupRefs = claimNormalizeRefs(allSupRefs)
	allConRefs = claimNormalizeRefs(allConRefs)

	// Evaluate dependencies (DependsOn + DerivedFrom) in upstream-first order.
	normDeps := claimNormalizeRefs(depRefs)
	survivingDeps := make([]Ref, 0, len(normDeps))
	hadDepSupport := false
	depRevoked := false
	allDepsUsable := len(normDeps) > 0
	allDepsVerified := len(normDeps) > 0

	for _, depRef := range normDeps {
		if _, isRev := revokedClaimRefs[depRef]; isRev || revMatch.matchesRef(depRef) {
			n.hadRevokedSupport = true
			depRevoked = true
			continue
		}
		if _, isRevKey := revokedClaimKeys[claimRevKey{id: depRef.ID, revision: depRef.Revision}]; isRevKey {
			n.hadRevokedSupport = true
			depRevoked = true
			continue
		}
		if upNode, ok := nodesByRef[depRef]; ok {
			if upNode.removed {
				n.hadRevokedSupport = true
				depRevoked = true
				continue
			}
			survivingDeps = append(survivingDeps, depRef)
			if upNode.hasHypAncestor || upNode.rec.Claim.Origin == OriginHypothesized {
				n.hasHypAncestor = true
				allDepsUsable = false
				allDepsVerified = false
				continue
			}
			if !upNode.usable {
				n.upstreamInvalid = true
				allDepsUsable = false
				allDepsVerified = false
			} else {
				hadDepSupport = true
				if upNode.evaluated.Finding != FindingVerified {
					allDepsVerified = false
				}
			}
			continue
		}
		// Dependency ref not in active claims: check if it is a known evidence record.
		if _, isRevEv := revokedEvRefs[depRef]; isRevEv {
			n.hadRevokedSupport = true
			depRevoked = true
			continue
		}
		if ev, ok := lookupEvidenceInput(depRef, inlineSup, sharedEvidence, sharedByKey); ok {
			survivingDeps = append(survivingDeps, depRef)
			if ev.Origin == OriginHypothesized || ev.HypothesisDerived {
				n.hasHypAncestor = true
				allDepsUsable = false
				allDepsVerified = false
				continue
			}
			edec, err := evalEvidencePolicy(ev, n.spec, c.ID, n.ref, input.Partition, false)
			if err != nil {
				return err
			}
			if !edec.CountsAsIndependentSupport {
				n.upstreamInvalid = true
				allDepsUsable = false
				allDepsVerified = false
			} else {
				hadDepSupport = true
				if !edec.CountsAsVerification {
					allDepsVerified = false
				}
			}
			continue
		}
		// Unknown / missing dependency target -> cannot treat as fresh support.
		survivingDeps = append(survivingDeps, depRef)
		n.upstreamInvalid = true
		allDepsUsable = false
		allDepsVerified = false
	}

	// Evaluate supporting evidence refs via Fari 5 evaluate_evidence.
	survivingSup := make([]Ref, 0, len(allSupRefs))
	for _, sref := range allSupRefs {
		if _, isRev := revokedEvRefs[sref]; isRev || revMatch.matchesRef(sref) {
			n.hadRevokedSupport = true
			continue
		}
		if _, isRevC := revokedClaimRefs[sref]; isRevC {
			n.hadRevokedSupport = true
			continue
		}
		if upNode, ok := nodesByRef[sref]; ok {
			if upNode.removed {
				n.hadRevokedSupport = true
				continue
			}
			survivingSup = append(survivingSup, sref)
			isSelf := sref.Equal(n.ref) || sref.ID == c.ID
			upHyp := upNode.hasHypAncestor || upNode.rec.Claim.Origin == OriginHypothesized
			if upHyp {
				n.hasHypAncestor = true
			}
			edec, err := claimpolicy.TryEvaluateEvidence(claimpolicy.EvidenceAdmissibilityInput{
				SourceOrigin:          claimClampPolicyStr(string(upNode.rec.Claim.Origin)),
				IsAdvisory:            false,
				IsRevoked:             false,
				IsStale:               !upNode.usable,
				IsSelfSupport:         isSelf,
				HasHypothesisAncestor: upHyp,
				HasNamedMethod:        upNode.evaluated.MethodRef != nil,
				MethodRequired:        n.spec.MethodRequired,
				MethodIndependent:     upNode.evaluated.Finding == FindingVerified && upNode.evaluated.MethodRef != nil && !isSelf,
				ScopeMatches:          upNode.evaluated.ScopeRef == input.Partition,
				PredicateAdmitsOrigin: n.spec.AdmitsOrigin(upNode.rec.Claim.Origin),
			})
			if err != nil {
				return NewError(DiagIncompatible, fmt.Sprintf("evidence policy trap: %v", err), ErrInvalid)
			}
			if edec.CountsAsIndependentSupport {
				n.hasCredSupport = true
			}
			if edec.CountsAsVerification {
				n.hasCredVerify = true
			}
			continue
		}
		ev, ok := lookupEvidenceInput(sref, inlineSup, sharedEvidence, sharedByKey)
		if !ok {
			// Unresolved bare Ref cannot verify or provide independent support.
			survivingSup = append(survivingSup, sref)
			continue
		}
		if revMatch.matchesEvidence(ev) {
			n.hadRevokedSupport = true
			continue
		}
		survivingSup = append(survivingSup, sref)
		if ev.Origin == OriginHypothesized || ev.HypothesisDerived {
			n.hasHypAncestor = true
		}
		edec, err := evalEvidencePolicy(ev, n.spec, c.ID, n.ref, input.Partition, n.hasHypAncestor)
		if err != nil {
			return err
		}
		if edec.CountsAsIndependentSupport {
			n.hasCredSupport = true
		}
		if edec.CountsAsVerification {
			n.hasCredVerify = true
		}
	}

	// For inferred claims derived deterministically from valid usable upstream
	// dependencies, dependency validity provides derived support.
	if c.Origin == OriginInferred && len(survivingDeps) > 0 && allDepsUsable && !n.upstreamInvalid && !n.hasHypAncestor && hadDepSupport {
		n.hasCredSupport = true
		if allDepsVerified && c.MethodRef != nil {
			n.hasCredVerify = true
		}
	}

	// Evaluate contrary evidence refs via Fari 5 evaluate_evidence.
	survivingCon := make([]Ref, 0, len(allConRefs))
	credibleContraryInputs := []EvidenceInput{}
	for _, cref := range allConRefs {
		if _, isRev := revokedEvRefs[cref]; isRev || revMatch.matchesRef(cref) {
			continue
		}
		if _, isRevC := revokedClaimRefs[cref]; isRevC {
			continue
		}
		if otherNode, ok := nodesByRef[cref]; ok {
			if otherNode.removed {
				continue
			}
			// Claim-to-claim contrary credibility is finalized in Step 7 once all
			// claims in evalOrder have been evaluated.
			survivingCon = append(survivingCon, cref)
			continue
		}
		ev, ok := lookupEvidenceInput(cref, inlineCon, sharedEvidence, sharedByKey)
		if !ok {
			survivingCon = append(survivingCon, cref)
			continue
		}
		if revMatch.matchesEvidence(ev) {
			continue
		}
		survivingCon = append(survivingCon, cref)
		edec, err := evalEvidencePolicy(ev, n.spec, c.ID, n.ref, input.Partition, false)
		if err != nil {
			return err
		}
		if edec.CountsAsCredibleContrary {
			n.hasCredContrary = true
			credibleContraryInputs = append(credibleContraryInputs, ev)
		}
	}
	n.contraryInputs = credibleContraryInputs
	if n.hasCredContrary && n.spec.EvaluateRejection != nil {
		n.meetsRejection = n.spec.EvaluateRejection(n.canonValue, credibleContraryInputs)
	}

	// Scrub Supersedes if predecessor was revoked so existence never leaks.
	var survivingSupPtr *Ref
	if sup, ok := supersedesTarget[n.ref]; ok {
		if _, isRev := revokedClaimRefs[sup]; !isRev && !revMatch.matchesRef(sup) {
			if pn, exists := nodesByRef[sup]; exists && !pn.removed {
				cp := sup
				survivingSupPtr = &cp
			}
		}
	}

	n.survivingDepRefs = claimNormalizeRefs(survivingDeps)
	n.survivingSupRefs = claimNormalizeRefs(survivingSup)
	n.survivingConRefs = claimNormalizeRefs(survivingCon)
	n.survivingSupPtr = survivingSupPtr

	// Complete removal check (C06/C10): remove completely if a required
	// DependsOn/DerivedFrom premise was revoked (derived from revoked data) OR
	// if supporting evidence was revoked leaving zero non-revoked basis.
	soleSupportRevoked := depRevoked || (n.hadRevokedSupport &&
		len(n.survivingSupRefs) == 0 &&
		len(n.survivingDepRefs) == 0 &&
		len(n.survivingConRefs) == 0)

	dec, err := evalClaimStateForNode(n, input, soleSupportRevoked)
	if err != nil {
		return err
	}
	if dec.RemoveCompletely {
		n.removed = true
		n.usable = false
		return nil
	}
	if !dec.Admitted {
		return NewError(DiagConflict, fmt.Sprintf("claim %s@%s rejected by policy (%s): %s", c.ID, c.Revision, dec.Diagnostic, dec.Reason), ErrConflict)
	}

	out := c.Clone()
	out.TypedValue = slices.Clone(n.canonValue)
	out.Origin = ProvenanceOrigin(dec.Origin)
	out.Finding = ClaimFinding(dec.Finding)
	out.Currency = ClaimCurrency(dec.Currency)
	out.Supporting = slices.Clone(n.survivingSupRefs)
	out.Contrary = slices.Clone(n.survivingConRefs)
	out.DependsOn = slices.Clone(n.survivingDepRefs)
	out.Supersedes = n.survivingSupPtr.Clone()
	if (n.expired || n.configChanged || n.upstreamInvalid) && out.Coverage == CoverageComplete {
		out.Coverage = CoverageStale
	}
	for er, ev := range inlineCleanEv {
		cleanEvidence[er] = ev
	}
	n.evaluated = out
	n.usable = dec.Usable
	return nil
}

func evalClaimStateForNode(n *claimNode, input KnowledgeBuildInput, soleSupportRevoked bool) (claimpolicy.ClaimStateDecision, error) {
	c := n.rec.Claim
	policyRev := n.rec.PolicyRevision
	if policyRev == "" {
		policyRev = input.PolicyRevision
	}
	dec, err := claimpolicy.TryEvaluateClaimState(claimpolicy.ClaimStateInput{
		Origin:                     claimClampPolicyStr(string(c.Origin)),
		HasRevokedClaim:            n.directRevoked,
		HasRevokedSoleSupport:      soleSupportRevoked,
		IsSuperseded:               n.isSuperseded,
		Expired:                    n.expired,
		ConfigChanged:              n.configChanged,
		UpstreamInvalidated:        n.upstreamInvalid,
		HasHypothesisAncestor:      n.hasHypAncestor,
		MethodRequired:             n.spec.MethodRequired,
		HasNamedMethod:             c.MethodRef != nil,
		HasIndependentVerification: n.hasCredVerify,
		HasIndependentSupport:      n.hasCredSupport,
		HasCredibleContrary:        n.hasCredContrary,
		MeetsRejectionRule:         n.meetsRejection,
		HasDependencyCycle:         false,
		HasChainDefect:             false,
		PolicyRevisionPresent:      policyRev != "",
		ScopeValid:                 c.Subject.Equal(input.Subject) && c.ScopeRef == input.Partition,
	})
	if err != nil {
		return claimpolicy.ClaimStateDecision{}, NewError(DiagIncompatible, fmt.Sprintf("claim state policy trap: %v", err), ErrInvalid)
	}
	return dec, nil
}

func recomputeNodeAfterContradiction(n *claimNode, input KnowledgeBuildInput, nodesByRef map[Ref]*claimNode, depRefs []Ref) {
	for _, depRef := range depRefs {
		if up, ok := nodesByRef[depRef]; ok && !up.removed && !up.usable {
			n.upstreamInvalid = true
		}
	}
	for _, supRef := range n.survivingSupRefs {
		if up, ok := nodesByRef[supRef]; ok && !up.removed && !up.usable {
			n.upstreamInvalid = true
		}
	}
	dec, err := evalClaimStateForNode(n, input, false)
	if err != nil {
		return
	}
	n.evaluated.Finding = ClaimFinding(dec.Finding)
	n.evaluated.Currency = ClaimCurrency(dec.Currency)
	n.evaluated.Contrary = slices.Clone(n.survivingConRefs)
	if (n.expired || n.configChanged || n.upstreamInvalid) && n.evaluated.Coverage == CoverageComplete {
		n.evaluated.Coverage = CoverageStale
	}
	n.usable = dec.Usable
}

func evalEvidencePolicy(
	ev EvidenceInput,
	spec PredicateSpec,
	claimID string,
	claimRef Ref,
	partition string,
	claimHasHyp bool,
) (claimpolicy.EvidenceAdmissibilityDecision, error) {
	isSelf := ev.Evidence.RecordID == claimID ||
		ev.Ref().Equal(claimRef) ||
		(strings.EqualFold(ev.Evidence.Attribution, "self") && !ev.IndependentMethod)
	hasNamedMethod := ev.Evidence.MethodRef != nil
	methodIndep := ev.IndependentMethod && hasNamedMethod && !ev.Advisory && !isSelf && ev.Origin != OriginReported && ev.Origin != OriginHypothesized && !ev.HypothesisDerived
	dec, err := claimpolicy.TryEvaluateEvidence(claimpolicy.EvidenceAdmissibilityInput{
		SourceOrigin:          claimClampPolicyStr(string(ev.Origin)),
		IsAdvisory:            ev.Advisory,
		IsRevoked:             ev.Revoked,
		IsStale:               ev.Stale,
		IsSelfSupport:         isSelf,
		HasHypothesisAncestor: ev.HypothesisDerived || claimHasHyp,
		HasNamedMethod:        hasNamedMethod,
		MethodRequired:        spec.MethodRequired,
		MethodIndependent:     methodIndep,
		ScopeMatches:          ev.Evidence.ScopeRef == partition,
		PredicateAdmitsOrigin: spec.AdmitsOrigin(ev.Origin),
	})
	if err != nil {
		return claimpolicy.EvidenceAdmissibilityDecision{}, NewError(DiagIncompatible, fmt.Sprintf("evidence admissibility policy trap: %v", err), ErrInvalid)
	}
	return dec, nil
}

func lookupEvidenceInput(ref Ref, inline map[Ref]EvidenceInput, shared map[Ref]EvidenceInput, sharedByKey map[claimRevKey]EvidenceInput) (EvidenceInput, bool) {
	if ev, ok := inline[ref]; ok {
		return ev, true
	}
	if ev, ok := shared[ref]; ok {
		return ev, true
	}
	// Match by (ID, Revision) only if Digest also matches.
	if ev, ok := sharedByKey[claimRevKey{id: ref.ID, revision: ref.Revision}]; ok && ev.Evidence.Digest == ref.Digest {
		return ev, true
	}
	return EvidenceInput{}, false
}

// configDriftDetected reports whether a claim governed by spec must be marked
// stale on a configuration check.
//
// Fail-closed rule:
//   - Predicates with no relevant ConfigDimensions (e.g. preference.declared)
//     are exempt from cognitive config changes.
//   - If neither ConfigRef changed nor nextDims was supplied, no config drift
//     was signaled.
//   - Otherwise, exempting the claim REQUIRES complete before/after equality
//     across every dimension in spec.ConfigDimensions (present and non-empty in
//     both prevDims and nextDims with prevDims[dim] == nextDims[dim]). Any
//     missing claim entry, missing dimension, or value mismatch returns true.
func configDriftDetected(spec PredicateSpec, configRefChanged bool, prevDims, nextDims map[string]string) bool {
	if len(spec.ConfigDimensions) == 0 {
		return false
	}
	if !configRefChanged && len(nextDims) == 0 {
		return false
	}
	for _, dim := range spec.ConfigDimensions {
		pv, hasPrev := prevDims[dim]
		nv, hasNext := nextDims[dim]
		if !hasPrev || !hasNext || pv == "" || nv == "" || pv != nv {
			return true
		}
	}
	return false
}

func claimConfigChanged(spec PredicateSpec, rec ClaimRecord, input KnowledgeBuildInput) bool {
	refChanged := rec.ConfigRef != nil && !rec.ConfigRef.Equal(input.ConfigRef)
	return configDriftDetected(spec, refChanged, rec.ConfigDimensions, input.ConfigDimensions)
}

// -----------------------------------------------------------------------------
// Bounded upstream ExplainClaim returning self.EvidenceTree.
// -----------------------------------------------------------------------------

// ExplainClaimRequest specifies one bounded upstream explanation query.
type ExplainClaimRequest struct {
	Subject        Subject
	ScopeRef       string
	Facet          KnowledgeFacet
	Evidence       map[Ref]EvidenceRef
	ClaimLabels    map[Ref][]string
	EvidenceLabels map[Ref][]string
	Target         Ref
	Limits         Limits
	Revocations    RevocationSet
}

// ExplainClaim builds a bounded upstream EvidenceTree for req.Target showing
// the claim's three orthogonal axes, supporting evidence, contrary evidence,
// and upstream DependsOn/DerivedFrom claim lineage. Forbidden, cross-scope,
// revoked, and nonexistent targets all return uniform NewNotVisibleError().
//
// When req.Revocations is non-empty, ExplainClaim runs against the exact same
// SuppressAffected view as current reads (including complete unbounded
// fixed-point removal of revoked claims/methods/sole-support chains, fail-closed
// label metadata preflight BEFORE target lookup, and suppression of partially
// revoked claims and their downstream dependents so no usable pre-revocation
// finding survives omitted proof).
func ExplainClaim(ctx context.Context, req ExplainClaimRequest) (EvidenceTree, error) {
	if err := ctx.Err(); err != nil {
		return EvidenceTree{}, NewError(DiagUnavailable, "explain cancelled", err)
	}
	if err := firstErr(
		req.Subject.Validate(),
		validateID("explain.scopeRef", req.ScopeRef),
		req.Facet.Validate(),
		req.Limits.Validate(),
		req.Revocations.Validate(),
	); err != nil {
		return EvidenceTree{}, err
	}
	if !req.Facet.Subject.Equal(req.Subject) || req.Facet.Partition != req.ScopeRef {
		return EvidenceTree{}, NewNotVisibleError()
	}

	viewFacet := req.Facet
	viewEvidence := req.Evidence
	revMatch := newRevocationMatcher(req.Revocations)
	var revFP revocationFixedPoint

	if !req.Revocations.isEmpty() {
		supRes, err := SuppressAffected(ctx, SuppressionRequest{
			Facet:          req.Facet,
			Evidence:       req.Evidence,
			ClaimLabels:    req.ClaimLabels,
			EvidenceLabels: req.EvidenceLabels,
			Revocations:    req.Revocations,
		})
		if err != nil {
			return EvidenceTree{}, err
		}
		viewFacet = supRes.Facet
		viewEvidence = supRes.Evidence
		// Reconstruct empty matcher for already-scrubbed view while keeping revFP
		// populated for defense-in-depth filtering on direct Evidence map lookups.
		revFP, err = computeRevocationFixedPoint(req.Facet, revMatch, req.ClaimLabels, req.Evidence, req.EvidenceLabels)
		if err != nil {
			return EvidenceTree{}, err
		}
	}

	if req.Target.ID == "" || req.Target.Revision == "" {
		return EvidenceTree{}, NewNotVisibleError()
	}
	if req.Target.ScopeRef != "" && req.Target.ScopeRef != req.ScopeRef {
		return EvidenceTree{}, NewNotVisibleError()
	}
	normTarget := req.Target
	if normTarget.ScopeRef == "" {
		normTarget.ScopeRef = req.ScopeRef
	}
	if revFP.isRevokedRef(req.Target) || revFP.isRevokedRef(normTarget) {
		return EvidenceTree{}, NewNotVisibleError()
	}

	// Build scoped lookup maps over the scrubbed/suppressed viewFacet.
	claimsByRef := make(map[Ref]Claim, len(viewFacet.Claims))
	claimsByKey := make(map[claimRevKey]Claim, len(viewFacet.Claims))
	for _, c := range viewFacet.Claims {
		if !c.Subject.Equal(req.Subject) || c.ScopeRef != req.ScopeRef {
			continue
		}
		ref, err := ClaimRef(c)
		if err != nil {
			continue
		}
		claimsByRef[ref] = c
		claimsByKey[claimRevKey{id: c.ID, revision: c.Revision}] = c
	}

	resolveClaim := func(r Ref) (Claim, Ref, bool) {
		if revFP.isRevokedRef(r) {
			return Claim{}, Ref{}, false
		}
		if c, ok := claimsByRef[r]; ok {
			return c, r, true
		}
		if r.ScopeRef == "" {
			r2 := r
			r2.ScopeRef = req.ScopeRef
			if revFP.isRevokedRef(r2) {
				return Claim{}, Ref{}, false
			}
			if c, ok := claimsByRef[r2]; ok {
				return c, r2, true
			}
		}
		if r.Digest == "" {
			if c, ok := claimsByKey[claimRevKey{id: r.ID, revision: r.Revision}]; ok {
				ref, err := ClaimRef(c)
				if err == nil && !revFP.isRevokedRef(ref) {
					return c, ref, true
				}
			}
		}
		return Claim{}, Ref{}, false
	}

	rootClaim, rootRef, ok := resolveClaim(req.Target)
	if !ok {
		return EvidenceTree{}, NewNotVisibleError()
	}

	// Build upstream edge lookup (DependsOn + DerivedFrom) over viewFacet.
	upstreamByRef := make(map[Ref][]Ref)
	for _, e := range viewFacet.Edges {
		if e.Kind != EdgeDependsOn && e.Kind != EdgeDerivedFrom {
			continue
		}
		upstreamByRef[e.From] = append(upstreamByRef[e.From], e.To)
	}

	maxDepth := req.Limits.MaxDepth
	if maxDepth <= 0 || maxDepth > MaxExplanationDepth {
		maxDepth = MaxExplanationDepth
	}
	maxNodes := req.Limits.MaxItems
	if maxNodes <= 0 || maxNodes > MaxListItems {
		maxNodes = MaxListItems
	}
	visitedNodes := 0

	var buildTree func(c Claim, ref Ref, depth int, stack map[Ref]bool) (EvidenceTree, error)
	buildTree = func(c Claim, ref Ref, depth int, stack map[Ref]bool) (EvidenceTree, error) {
		if err := ctx.Err(); err != nil {
			return EvidenceTree{}, NewError(DiagUnavailable, "explain cancelled", err)
		}
		visitedNodes++
		supporting := collectVisibleEvidence(c.Supporting, viewEvidence, req.ScopeRef, revMatch, revFP)
		contrary := collectVisibleEvidence(c.Contrary, viewEvidence, req.ScopeRef, revMatch, revFP)

		cleanRoot := c.Clone()
		cleanRoot.Supporting = filterRevFPNonRevokedRefs(cleanRoot.Supporting, revFP)
		cleanRoot.Contrary = filterRevFPNonRevokedRefs(cleanRoot.Contrary, revFP)
		cleanRoot.DependsOn = filterRevFPNonRevokedRefs(cleanRoot.DependsOn, revFP)
		if cleanRoot.Supersedes != nil && revFP.isRevokedRef(*cleanRoot.Supersedes) {
			cleanRoot.Supersedes = nil
		}

		upRefs := make([]Ref, 0, len(cleanRoot.DependsOn)+len(upstreamByRef[ref]))
		upRefs = append(upRefs, cleanRoot.DependsOn...)
		upRefs = append(upRefs, upstreamByRef[ref]...)
		upRefs = claimNormalizeRefs(upRefs)

		// Collect resolvable upstream claims in deterministic canonical order.
		var resolvedUps []struct {
			c   Claim
			ref Ref
		}
		for _, ur := range upRefs {
			uc, uref, found := resolveClaim(ur)
			if !found {
				continue
			}
			if stack[uref] {
				return EvidenceTree{}, NewError(DiagConflict, fmt.Sprintf("cycle in explanation graph at %s@%s", uref.ID, uref.Revision), ErrConflict)
			}
			resolvedUps = append(resolvedUps, struct {
				c   Claim
				ref Ref
			}{c: uc, ref: uref})
		}

		children := []EvidenceTree{}
		truncated := false
		if len(resolvedUps) > 0 && depth >= maxDepth {
			truncated = true
		} else {
			stack[ref] = true
			for _, u := range resolvedUps {
				if visitedNodes >= maxNodes {
					truncated = true
					break
				}
				ch, err := buildTree(u.c, u.ref, depth+1, stack)
				if err != nil {
					delete(stack, ref)
					return EvidenceTree{}, err
				}
				children = append(children, ch)
			}
			delete(stack, ref)
		}

		return EvidenceTree{
			Schema:     SchemaVersion,
			Root:       cleanRoot,
			Supporting: supporting,
			Contrary:   contrary,
			Children:   children,
			Depth:      depth,
			Truncated:  truncated,
		}, nil
	}

	tree, err := buildTree(rootClaim, rootRef, 0, make(map[Ref]bool))
	if err != nil {
		return EvidenceTree{}, err
	}
	if err := tree.Validate(); err != nil {
		return EvidenceTree{}, err
	}
	if req.Limits.MaxBytes > 0 {
		raw, err := CanonicalJSON(tree)
		if err != nil {
			return EvidenceTree{}, err
		}
		if len(raw) > req.Limits.MaxBytes {
			return EvidenceTree{}, NewError(DiagBudgetExceeded, fmt.Sprintf("evidenceTree %d bytes exceeds limits.maxBytes %d", len(raw), req.Limits.MaxBytes), ErrBudgetExceeded)
		}
	}
	return tree, nil
}

func collectVisibleEvidence(refs []Ref, index map[Ref]EvidenceRef, scopeRef string, revMatch revocationMatcher, revFP revocationFixedPoint) []EvidenceRef {
	out := []EvidenceRef{}
	if len(refs) == 0 || len(index) == 0 {
		return out
	}
	seen := make(map[Ref]struct{}, len(refs))
	for _, r := range refs {
		if revMatch.matchesRef(r) || revFP.isRevokedRef(r) {
			continue
		}
		ev, ok := index[r]
		if !ok && r.ScopeRef == "" {
			r2 := r
			r2.ScopeRef = scopeRef
			ev, ok = index[r2]
		}
		if !ok || ev.ScopeRef != scopeRef {
			continue
		}
		evRev := false
		for _, lbl := range ev.LabelRefs {
			if _, hit := revMatch.labels[lbl]; hit {
				evRev = true
				break
			}
		}
		evKey := Ref{ID: ev.RecordID, Revision: ev.Revision, Digest: ev.Digest, ScopeRef: ev.ScopeRef}
		if evRev || revMatch.matchesRef(evKey) || revFP.isRevokedRef(evKey) ||
			(ev.MethodRef != nil && (revMatch.matchesRef(*ev.MethodRef) || revFP.isRevokedRef(*ev.MethodRef))) ||
			(ev.CorrectionHead != nil && (revMatch.matchesRef(*ev.CorrectionHead) || revFP.isRevokedRef(*ev.CorrectionHead))) {
			continue
		}
		if _, dup := seen[evKey]; dup {
			continue
		}
		seen[evKey] = struct{}{}
		out = append(out, ev.Clone())
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].RecordID != out[j].RecordID {
			return out[i].RecordID < out[j].RecordID
		}
		if out[i].Revision != out[j].Revision {
			return out[i].Revision < out[j].Revision
		}
		return out[i].Digest < out[j].Digest
	})
	return out
}

func filterRevFPNonRevokedRefs(refs []Ref, revFP revocationFixedPoint) []Ref {
	out := make([]Ref, 0, len(refs))
	for _, r := range refs {
		if revFP.isRevokedRef(r) {
			continue
		}
		out = append(out, r)
	}
	return claimNormalizeRefs(out)
}

// -----------------------------------------------------------------------------
// KnowledgeReducer implementing FacetReducer for ProjectionBuilder integration.
// -----------------------------------------------------------------------------

// KnowledgeSnapshotRecord is the typed record envelope consumed by
// KnowledgeReducer.Reduce from snapshot buckets (either directly or inside an
// S1a ProjectionBuilder canonical IngestedRecord wrapper).
type KnowledgeSnapshotRecord struct {
	Claim            *ClaimRecord      `json:"claim,omitempty"`
	Evidence         *EvidenceInput    `json:"evidence,omitempty"`
	Edge             *ClaimEdge        `json:"edge,omitempty"`
	Revocations      *RevocationSet    `json:"revocations,omitempty"`
	ConfigDimensions map[string]string `json:"configDimensions,omitempty"`
}

// KnowledgeReducer implements FacetReducer for FacetKnowledge without mutable
// global state.
type KnowledgeReducer struct {
	Registry   *PredicateRegistry
	SourceKeys []string
}

var _ FacetReducer = (*KnowledgeReducer)(nil)

// NewKnowledgeReducer returns a pure FacetKnowledge reducer backed by registry
// (defaulting to NewDefaultPredicateRegistry() when nil).
func NewKnowledgeReducer(registry *PredicateRegistry, sourceKeys ...string) *KnowledgeReducer {
	if registry == nil {
		registry = NewDefaultPredicateRegistry()
	}
	keys := slices.Clone(sourceKeys)
	if len(keys) == 0 {
		keys = []string{KnowledgeSourceKey}
	}
	return &KnowledgeReducer{Registry: registry, SourceKeys: keys}
}

// Kind returns FacetKnowledge.
func (*KnowledgeReducer) Kind() FacetKind { return FacetKnowledge }

// Reduce decodes snapshot items strictly, evaluates claims through BuildKnowledge,
// enforces limits, and emits a canonical validated FacetPayload.
func (r *KnowledgeReducer) Reduce(ctx context.Context, cut Cut, snapshots map[string][]json.RawMessage, limits Limits) (FacetPayload, error) {
	if err := ctx.Err(); err != nil {
		return FacetPayload{}, NewError(DiagUnavailable, "knowledge reduce cancelled", err)
	}
	if err := firstErr(cut.Validate(), limits.Validate()); err != nil {
		return FacetPayload{}, err
	}
	reg := r.Registry
	if reg == nil {
		reg = NewDefaultPredicateRegistry()
	}

	keys := slices.Clone(r.SourceKeys)
	if len(keys) == 0 {
		for k := range snapshots {
			keys = append(keys, k)
		}
		sort.Strings(keys)
	}

	var records []ClaimRecord
	var evidence []EvidenceInput
	var edges []ClaimEdge
	var revocations RevocationSet
	configDims := make(map[string]string)
	rawBytes := 0

	for _, sk := range keys {
		items := snapshots[sk]
		for idx, raw := range items {
			rawBytes += len(raw)
			if limits.MaxSourceBytes > 0 && rawBytes > limits.MaxSourceBytes {
				return FacetPayload{}, NewError(DiagBudgetExceeded, fmt.Sprintf("knowledge snapshot bytes %d exceed maxSourceBytes %d", rawBytes, limits.MaxSourceBytes), ErrBudgetExceeded)
			}
			body, skip, err := unwrapKnowledgeSnapshotBody(raw)
			if err != nil {
				return FacetPayload{}, fmt.Errorf("%s[%d]: %w", sk, idx, err)
			}
			if skip {
				continue
			}
			var item KnowledgeSnapshotRecord
			if err := DecodeStrictJSON(body, &item); err != nil {
				return FacetPayload{}, fmt.Errorf("%s[%d]: %w", sk, idx, err)
			}
			if item.Claim != nil {
				records = append(records, *item.Claim)
			}
			if item.Evidence != nil {
				evidence = append(evidence, *item.Evidence)
			}
			if item.Edge != nil {
				edges = append(edges, *item.Edge)
			}
			if item.Revocations != nil {
				revocations.ClaimIDs = append(revocations.ClaimIDs, item.Revocations.ClaimIDs...)
				revocations.ClaimRevs = append(revocations.ClaimRevs, item.Revocations.ClaimRevs...)
				revocations.RecordIDs = append(revocations.RecordIDs, item.Revocations.RecordIDs...)
				revocations.Digests = append(revocations.Digests, item.Revocations.Digests...)
				revocations.Labels = append(revocations.Labels, item.Revocations.Labels...)
			}
			for dk, dv := range item.ConfigDimensions {
				configDims[dk] = dv
			}
		}
	}

	var cov []SourceCoverage
	var deps []string
	for _, pin := range cut.SourcePins {
		if len(r.SourceKeys) > 0 && !slices.Contains(r.SourceKeys, pin.SourceID) {
			continue
		}
		deps = append(deps, pin.SourceID)
		cov = append(cov, SourceCoverage{
			SourceID: pin.SourceID,
			Facet:    FacetKnowledge,
			Required: pin.Required,
			Status:   pin.Coverage,
		})
	}
	if len(deps) == 0 {
		deps = slices.Clone(keys)
	}

	res, err := BuildKnowledge(ctx, KnowledgeBuildInput{
		Subject:           cut.Subject,
		Partition:         cut.Partition,
		PolicyRevision:    cut.PolicyRevision,
		ConfigRef:         cut.ConfigRef,
		ConfigDimensions:  configDims,
		AsOf:              cut.AsOf,
		Records:           records,
		Evidence:          evidence,
		Edges:             edges,
		Revocations:       revocations,
		Coverage:          cov,
		Registry:          reg,
		InputDependencies: deps,
	})
	if err != nil {
		return FacetPayload{}, err
	}
	if len(res.Facet.Claims) > limits.MaxItems {
		return FacetPayload{}, NewError(DiagBudgetExceeded, fmt.Sprintf("knowledge claims %d exceed maxItems %d", len(res.Facet.Claims), limits.MaxItems), ErrBudgetExceeded)
	}
	payload, err := res.Facet.FacetPayload(deps)
	if err != nil {
		return FacetPayload{}, err
	}
	if limits.MaxBytes > 0 && len(payload.CanonicalJSON) > limits.MaxBytes {
		return FacetPayload{}, NewError(DiagBudgetExceeded, fmt.Sprintf("knowledge facet payload %d bytes exceeds maxBytes %d", len(payload.CanonicalJSON), limits.MaxBytes), ErrBudgetExceeded)
	}
	return payload, nil
}

type s1aCanonicalRecordEnvelope struct {
	SourceID   string          `json:"sourceId"`
	RecordKey  string          `json:"recordKey"`
	LogicalID  string          `json:"logicalId"`
	Version    Uint64Str       `json:"version"`
	Status     string          `json:"status,omitempty"`
	BodyDigest Digest          `json:"bodyDigest"`
	Body       json.RawMessage `json:"body"`
	Supersedes string          `json:"supersedes,omitempty"`
}

func unwrapKnowledgeSnapshotBody(raw json.RawMessage) (json.RawMessage, bool, error) {
	var env s1aCanonicalRecordEnvelope
	if err := DecodeStrictJSON(raw, &env); err == nil && env.SourceID != "" && env.RecordKey != "" && len(env.Body) > 0 {
		canonBody, cerr := CanonicalizeRawJSON(env.Body)
		if cerr != nil {
			return nil, false, cerr
		}
		if DigestBytes(canonBody) != env.BodyDigest {
			return nil, false, NewError(DiagCorrupt, fmt.Sprintf("snapshot envelope %q bodyDigest mismatch", env.RecordKey), ErrCorrupt)
		}
		if env.Status == "deleted" {
			return nil, true, nil
		}
		return json.RawMessage(canonBody), false, nil
	}
	return raw, false, nil
}

// -----------------------------------------------------------------------------
// Deterministic canonical sorting & helper utilities (private to claim/invalidation).
// -----------------------------------------------------------------------------

func claimClampPolicyStr(s string) string {
	if len(s) <= 32 {
		return s
	}
	return "__invalid__"
}

func claimCompareRef(a, b Ref) int {
	if c := strings.Compare(a.ID, b.ID); c != 0 {
		return c
	}
	if c := strings.Compare(a.Revision, b.Revision); c != 0 {
		return c
	}
	if c := strings.Compare(string(a.Digest), string(b.Digest)); c != 0 {
		return c
	}
	return strings.Compare(a.ScopeRef, b.ScopeRef)
}

func claimNormalizeRefs(in []Ref) []Ref {
	if len(in) == 0 {
		return []Ref{}
	}
	out := slices.Clone(in)
	sort.Slice(out, func(i, j int) bool {
		return claimCompareRef(out[i], out[j]) < 0
	})
	return slices.Compact(out)
}

func claimSortClaims(claims []Claim) {
	sort.Slice(claims, func(i, j int) bool {
		if claims[i].ID != claims[j].ID {
			return claims[i].ID < claims[j].ID
		}
		if claims[i].Revision != claims[j].Revision {
			return claims[i].Revision < claims[j].Revision
		}
		return claims[i].ScopeRef < claims[j].ScopeRef
	})
}

func claimSortEdges(edges []ClaimEdge) {
	sort.Slice(edges, func(i, j int) bool {
		if edges[i].Kind != edges[j].Kind {
			return edges[i].Kind < edges[j].Kind
		}
		if c := claimCompareRef(edges[i].From, edges[j].From); c != 0 {
			return c < 0
		}
		return claimCompareRef(edges[i].To, edges[j].To) < 0
	})
}

func claimInputDigest(rec ClaimRecord) (Digest, error) {
	norm := rec.Clone()
	norm.Claim.DependsOn = claimNormalizeRefs(norm.Claim.DependsOn)
	norm.Claim.Supporting = claimNormalizeRefs(norm.Claim.Supporting)
	norm.Claim.Contrary = claimNormalizeRefs(norm.Claim.Contrary)
	claimSortEdges(norm.Edges)
	sort.Strings(norm.LabelRefs)
	norm.LabelRefs = slices.Compact(norm.LabelRefs)
	canon, err := CanonicalJSON(norm)
	if err != nil {
		return "", err
	}
	return DigestBytes(canon), nil
}
