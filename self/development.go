// Package self implements the Sui S7 Development facet, deterministic
// DevelopmentReducer, human-review-only ProposedStudySpec data types (zero
// execution, launch, takeover, apply, or rollback hooks), and model/config
// transition revalidation logic.
package self

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"
)

// Frozen S7 domain, source key, provenance mode, and disposition constants.
const (
	DomainDevelopmentFacet = "sui.facet.development/v1"
	DevelopmentSourceKey   = "development"
	TatrixSourceKey        = "tatrix"

	DevProvenanceStandalone    = "standalone"
	DevProvenanceManagedCohort = "managed_cohort"
	DevProvenanceConfigChange  = "config_change"
	DevProvenanceProposalOnly  = "proposal_only"

	DevDispositionProposed             = "proposed"
	DevDispositionPass                 = "pass"
	DevDispositionFail                 = "fail"
	DevDispositionAbstain              = "abstain"
	DevDispositionInconclusive         = "inconclusive"
	DevDispositionNoWinExpiry          = "no_win_expiry"
	DevDispositionAdopted              = "adopted"
	DevDispositionWithdrawn            = "withdrawn"
	DevDispositionSuperseded           = "superseded"
	DevDispositionRevalidationRequired = "revalidation_required"
)

// ProposedStudySpec surfaces a bounded, pinned study specification strictly for
// human review. It is untrusted descriptive data and NEVER authorizes or
// triggers study launch, takeover, evaluation-with-apply, or rollback (C16).
type ProposedStudySpec struct {
	Schema              int       `json:"schema"`
	ID                  string    `json:"id"`
	Audience            Audience  `json:"audience"`
	QuestionRef         *Ref      `json:"questionRef,omitempty"`
	ProposalRef         *Ref      `json:"proposalRef,omitempty"`
	ControlRef          string    `json:"controlRef"`
	TreatmentRef        string    `json:"treatmentRef"`
	AssignmentEpoch     string    `json:"assignmentEpoch"`
	WorkloadDefinition  string    `json:"workloadDefinition"`
	EvidencePermissions []string  `json:"evidencePermissions"`
	Metrics             []string  `json:"metrics"`
	StopRules           []string  `json:"stopRules"`
	BudgetCeiling       *Decimal  `json:"budgetCeiling,omitempty"`
	EvaluatorPin        string    `json:"evaluatorPin"`
	HoldoutIdentity     string    `json:"holdoutIdentity"`
	RollbackCriteria    string    `json:"rollbackCriteria"`
	HumanReviewOnly     bool      `json:"humanReviewOnly"`
	ProposedAt          time.Time `json:"proposedAt"`
}

func (ProposedStudySpec) Untrusted() bool        { return true }
func (ProposedStudySpec) AuthorizesLaunch() bool { return false }

func (s ProposedStudySpec) Validate() error {
	if !s.HumanReviewOnly {
		return NewError(DiagIncompatible, "proposedStudySpec.humanReviewOnly must be true", ErrUnauthorized)
	}
	if len(s.Metrics) == 0 || len(s.StopRules) == 0 {
		return NewError(DiagIncompleteHistory, "proposedStudySpec requires non-empty metrics and stopRules", ErrInvalid)
	}
	pk := s.Audience.PartitionKey()
	return firstErr(
		validateSchema("proposedStudySpec", s.Schema), s.Audience.Validate(),
		checkIDs(
			[2]string{"proposedStudySpec.id", s.ID}, [2]string{"proposedStudySpec.controlRef", s.ControlRef},
			[2]string{"proposedStudySpec.treatmentRef", s.TreatmentRef}, [2]string{"proposedStudySpec.assignmentEpoch", s.AssignmentEpoch},
			[2]string{"proposedStudySpec.workloadDefinition", s.WorkloadDefinition}, [2]string{"proposedStudySpec.evaluatorPin", s.EvaluatorPin},
			[2]string{"proposedStudySpec.holdoutIdentity", s.HoldoutIdentity},
		),
		validateReason("proposedStudySpec.rollbackCriteria", s.RollbackCriteria),
		validateIDSlice("proposedStudySpec.evidencePermissions", s.EvidencePermissions),
		validateIDSlice("proposedStudySpec.metrics", s.Metrics),
		validateReasonSlice("proposedStudySpec.stopRules", s.StopRules),
		validateOptRef("proposedStudySpec.questionRef", s.QuestionRef),
		validateOptRef("proposedStudySpec.proposalRef", s.ProposalRef),
		condErr(s.QuestionRef != nil && s.QuestionRef.ScopeRef != "" && s.QuestionRef.ScopeRef != pk, func() error { return NewNotVisibleError() }),
		condErr(s.ProposalRef != nil && s.ProposalRef.ScopeRef != "" && s.ProposalRef.ScopeRef != pk, func() error { return NewNotVisibleError() }),
		validateOptDecimal("proposedStudySpec.budgetCeiling", s.BudgetCeiling),
		validateRequiredTime("proposedStudySpec.proposedAt", s.ProposedAt),
	)
}

func (s ProposedStudySpec) Clone() ProposedStudySpec {
	s.QuestionRef, s.ProposalRef = s.QuestionRef.Clone(), s.ProposalRef.Clone()
	s.EvidencePermissions = nonNilSlice(slices.Clone(s.EvidencePermissions))
	s.Metrics = nonNilSlice(slices.Clone(s.Metrics))
	s.StopRules = nonNilSlice(slices.Clone(s.StopRules))
	s.BudgetCeiling, s.ProposedAt = s.BudgetCeiling.Clone(), s.ProposedAt.UTC()
	return s
}

// DevelopmentMetricDelta records fixed-point control and treatment summaries.
type DevelopmentMetricDelta struct {
	Name           string    `json:"name"`
	ControlMean    *Decimal  `json:"controlMean,omitempty"`
	TreatmentMean  *Decimal  `json:"treatmentMean,omitempty"`
	ControlSamples Uint64Str `json:"controlSamples"`
	TreatSamples   Uint64Str `json:"treatmentSamples"`
}

func (m DevelopmentMetricDelta) Validate() error {
	return firstErr(
		validateID("developmentMetricDelta.name", m.Name),
		validateOptDecimal("developmentMetricDelta.controlMean", m.ControlMean),
		validateOptDecimal("developmentMetricDelta.treatmentMean", m.TreatmentMean),
	)
}

func (m DevelopmentMetricDelta) Clone() DevelopmentMetricDelta {
	m.ControlMean, m.TreatmentMean = m.ControlMean.Clone(), m.TreatmentMean.Clone()
	return m
}

// DevelopmentOutcome preserves per-entry evidence metadata aligned 1:1 with
// DevelopmentFacet.Entries.
type DevelopmentOutcome struct {
	EntryID               string                  `json:"entryId"`
	SourceID              string                  `json:"sourceId"`
	ProvenanceMode        string                  `json:"provenanceMode"`
	Disposition           string                  `json:"disposition"`
	VerifiedIndependent   bool                    `json:"verifiedIndependent"`
	OwnerReportedDecision bool                    `json:"ownerReportedDecision"`
	SyntheticScopeOnly    bool                    `json:"syntheticScopeOnly,omitempty"`
	ControlDigest         string                  `json:"controlDigest,omitempty"`
	PriorControlDigest    string                  `json:"priorControlDigest,omitempty"`
	ControlChanged        bool                    `json:"controlChanged,omitempty"`
	HoldoutID             string                  `json:"holdoutId,omitempty"`
	EvaluatorPin          string                  `json:"evaluatorPin,omitempty"`
	CohortScope           string                  `json:"cohortScope,omitempty"`
	Population            string                  `json:"population,omitempty"`
	NarrowedScope         string                  `json:"narrowedScope,omitempty"`
	ExpiryReason          string                  `json:"expiryReason,omitempty"`
	SupersededByID        string                  `json:"supersededById,omitempty"`
	PriorConfigRef        *ConfigRef              `json:"priorConfigRef,omitempty"`
	Counts                *CompetenceCounts       `json:"counts,omitempty"`
	Metric                *DevelopmentMetricDelta `json:"metric,omitempty"`
	LabelRefs             []string                `json:"labelRefs"`
}

func (o DevelopmentOutcome) Validate() error {
	return firstErr(
		checkIDs([2]string{"developmentOutcome.entryId", o.EntryID}, [2]string{"developmentOutcome.sourceId", o.SourceID}),
		condErr(!validDevProvenance(o.ProvenanceMode), func() error {
			return NewError(DiagIncompatible, fmt.Sprintf("unknown development provenance %q", o.ProvenanceMode), ErrInvalid)
		}),
		condErr(!validDevDisposition(o.Disposition), func() error {
			return NewError(DiagIncompatible, fmt.Sprintf("unknown development disposition %q", o.Disposition), ErrInvalid)
		}),
		checkOptIDs(
			[2]string{"developmentOutcome.controlDigest", o.ControlDigest}, [2]string{"developmentOutcome.priorControlDigest", o.PriorControlDigest},
			[2]string{"developmentOutcome.holdoutId", o.HoldoutID}, [2]string{"developmentOutcome.evaluatorPin", o.EvaluatorPin},
			[2]string{"developmentOutcome.cohortScope", o.CohortScope}, [2]string{"developmentOutcome.population", o.Population},
			[2]string{"developmentOutcome.supersededById", o.SupersededByID},
		),
		condErr(o.NarrowedScope != "", func() error { return validateReason("developmentOutcome.narrowedScope", o.NarrowedScope) }),
		condErr(o.ExpiryReason != "", func() error { return validateReason("developmentOutcome.expiryReason", o.ExpiryReason) }),
		condErr(o.PriorConfigRef != nil, func() error { return wrapField("developmentOutcome.priorConfigRef", o.PriorConfigRef.Validate()) }),
		condErr(o.Counts != nil, func() error { return wrapField("developmentOutcome.counts", o.Counts.Validate()) }),
		condErr(o.Metric != nil, func() error { return wrapField("developmentOutcome.metric", o.Metric.Validate()) }),
		validateIDSlice("developmentOutcome.labelRefs", o.LabelRefs),
	)
}

func (o DevelopmentOutcome) Clone() DevelopmentOutcome {
	if o.PriorConfigRef != nil {
		cp := *o.PriorConfigRef
		o.PriorConfigRef = &cp
	}
	if o.Counts != nil {
		cp := *o.Counts
		o.Counts = &cp
	}
	if o.Metric != nil {
		cp := o.Metric.Clone()
		o.Metric = &cp
	}
	o.LabelRefs = nonNilSlice(slices.Clone(o.LabelRefs))
	return o
}

// DevelopmentRecordInput binds one scoped DevelopmentEntry and Outcome to an
// exact Audience plus proposal/revocation flags prior to reduction.
// FinalizedForConfig, when equal to the active BuildDevelopmentFacet ConfigRef,
// marks records already finalized against that config (e.g. by a read-only
// adapter snapshot) so suppressed derived revalidations are not regenerated on
// replay without serializing denied IDs.
type DevelopmentRecordInput struct {
	Audience               Audience           `json:"audience"`
	Entry                  DevelopmentEntry   `json:"entry"`
	Outcome                DevelopmentOutcome `json:"outcome"`
	FromProposalOrForecast bool               `json:"fromProposalOrForecast,omitempty"`
	Revoked                bool               `json:"revoked,omitempty"`
	FinalizedForConfig     *ConfigRef         `json:"finalizedForConfig,omitempty"`
}

func (r DevelopmentRecordInput) Clone() DevelopmentRecordInput {
	r.Entry, r.Outcome = r.Entry.Clone(), r.Outcome.Clone()
	if r.FinalizedForConfig != nil {
		cp := *r.FinalizedForConfig
		r.FinalizedForConfig = &cp
	}
	return r
}

// DevelopmentBuildInput supplies validated scoped inputs to BuildDevelopmentFacet.
type DevelopmentBuildInput struct {
	Audience            Audience                 `json:"audience"`
	PolicyRevision      string                   `json:"policyRevision"`
	ConfigRef           ConfigRef                `json:"configRef"`
	AsOf                time.Time                `json:"asOf"`
	Records             []DevelopmentRecordInput `json:"records"`
	ProposedStudies     []ProposedStudySpec      `json:"proposedStudies"`
	Revocations         []RevocationRecord       `json:"revocations,omitempty"`
	DeniedRefs          []string                 `json:"deniedRefs,omitempty"`
	DropAllHistoricRefs bool                     `json:"dropAllHistoricRefs,omitempty"`
	RevocationUncertain bool                     `json:"revocationUncertain,omitempty"`
	Coverage            []SourceCoverage         `json:"coverage,omitempty"`
}

func (in DevelopmentBuildInput) Clone() DevelopmentBuildInput {
	in.AsOf = in.AsOf.UTC()
	in.Records = cloneSlice(in.Records)
	in.ProposedStudies = cloneSlice(in.ProposedStudies)
	in.Revocations = cloneSlice(in.Revocations)
	in.DeniedRefs, in.Coverage = slices.Clone(in.DeniedRefs), slices.Clone(in.Coverage)
	return in
}

// DevelopmentFacet is the canonical immutable payload for FacetDevelopment.
type DevelopmentFacet struct {
	Schema          int                  `json:"schema"`
	Domain          string               `json:"domain"`
	Subject         Subject              `json:"subject"`
	Partition       string               `json:"partition"`
	Audience        *Audience            `json:"audience,omitempty"`
	PolicyRevision  string               `json:"policyRevision"`
	ConfigRef       ConfigRef            `json:"configRef"`
	AsOf            time.Time            `json:"asOf"`
	Entries         []DevelopmentEntry   `json:"entries"`
	Outcomes        []DevelopmentOutcome `json:"outcomes"`
	ProposedStudies []ProposedStudySpec  `json:"proposedStudies"`
	Coverage        []SourceCoverage     `json:"coverage"`
	Conflicts       []Conflict           `json:"conflicts"`
	Truncated       bool                 `json:"truncated,omitempty"`
}

func (DevelopmentFacet) AuthorizesExecution() bool { return false }

func (f DevelopmentFacet) Validate() error {
	if err := firstErr(
		validateSchema("developmentFacet", f.Schema),
		condErr(f.Domain != DomainDevelopmentFacet, func() error {
			return NewError(DiagIncompatible, fmt.Sprintf("developmentFacet.domain %q != %q", f.Domain, DomainDevelopmentFacet), ErrInvalid)
		}),
		f.Subject.Validate(),
		checkIDs([2]string{"developmentFacet.partition", f.Partition}, [2]string{"developmentFacet.policyRevision", f.PolicyRevision}),
		f.ConfigRef.Validate(), validateRequiredTime("developmentFacet.asOf", f.AsOf),
		validateSlice("developmentFacet.entries", f.Entries), validateSlice("developmentFacet.outcomes", f.Outcomes),
		validateSlice("developmentFacet.proposedStudies", f.ProposedStudies),
		validateSlice("developmentFacet.coverage", f.Coverage), validateSlice("developmentFacet.conflicts", f.Conflicts),
	); err != nil {
		return err
	}
	if f.Audience != nil {
		if err := f.Audience.Validate(); err != nil {
			return err
		}
		if !f.Audience.MatchesSubject(f.Subject) || f.Audience.PartitionKey() != f.Partition {
			return NewNotVisibleError()
		}
	}
	if len(f.Entries) != len(f.Outcomes) {
		return NewError(DiagConflict, fmt.Sprintf("developmentFacet entries (%d) != outcomes (%d)", len(f.Entries), len(f.Outcomes)), ErrConflict)
	}
	asOfUTC := f.AsOf.UTC()
	seen := make(map[string]struct{}, len(f.Entries))
	for i := range f.Entries {
		e, o := f.Entries[i], f.Outcomes[i]
		if e.ID != o.EntryID {
			return NewError(DiagConflict, fmt.Sprintf("developmentFacet entry[%d] id %q != outcome %q", i, e.ID, o.EntryID), ErrConflict)
		}
		if _, dup := seen[e.ID]; dup {
			return NewError(DiagConflict, fmt.Sprintf("duplicate development entry %q", e.ID), ErrConflict)
		}
		seen[e.ID] = struct{}{}
		if e.ObservedAt.UTC().After(asOfUTC) {
			return NewError(DiagIncompleteHistory, fmt.Sprintf("developmentFacet entry %q observedAt exceeds asOf", e.ID), ErrInvalid)
		}
		if err := validateEntryOutcomePair(e, o, f.Partition); err != nil {
			return err
		}
	}
	seenPS := make(map[string]struct{}, len(f.ProposedStudies))
	for _, ps := range f.ProposedStudies {
		if _, dup := seenPS[ps.ID]; dup {
			return NewError(DiagConflict, fmt.Sprintf("duplicate proposed study %q", ps.ID), ErrConflict)
		}
		seenPS[ps.ID] = struct{}{}
		if ps.ProposedAt.UTC().After(asOfUTC) {
			return NewError(DiagIncompleteHistory, fmt.Sprintf("proposedStudySpec %q proposedAt exceeds asOf", ps.ID), ErrInvalid)
		}
		if !ps.Audience.MatchesSubject(f.Subject) || ps.Audience.PartitionKey() != f.Partition ||
			(f.Audience != nil && !ps.Audience.Equal(*f.Audience)) {
			return NewNotVisibleError()
		}
	}
	return nil
}

func (f DevelopmentFacet) Clone() DevelopmentFacet {
	if f.Audience != nil {
		cp := *f.Audience
		f.Audience = &cp
	}
	f.AsOf = f.AsOf.UTC()
	f.Entries = nonNilSlice(cloneSlice(f.Entries))
	f.Outcomes = nonNilSlice(cloneSlice(f.Outcomes))
	f.ProposedStudies = nonNilSlice(cloneSlice(f.ProposedStudies))
	f.Coverage = nonNilSlice(slices.Clone(f.Coverage))
	f.Conflicts = nonNilSlice(cloneSlice(f.Conflicts))
	return f
}

type developmentFacetAlias DevelopmentFacet

func (f *DevelopmentFacet) UnmarshalJSON(data []byte) error {
	var a developmentFacetAlias
	if err := DecodeStrictJSON(data, &a); err != nil {
		return err
	}
	cand := DevelopmentFacet(a)
	if err := cand.Validate(); err != nil {
		return err
	}
	*f = cand
	return nil
}

// FacetPayload encodes f into RFC 8785 canonical JSON and computes its facet digest.
func (f DevelopmentFacet) FacetPayload(inputDeps []string) (FacetPayload, error) {
	if err := f.Validate(); err != nil {
		return FacetPayload{}, err
	}
	norm := f.Clone()
	canon, err := CanonicalJSON(norm)
	if err != nil {
		return FacetPayload{}, err
	}
	if len(canon) > MaxObjectBytes {
		return FacetPayload{}, NewError(DiagBudgetExceeded, "development facet exceeds MaxObjectBytes", ErrBudgetExceeded)
	}
	deps := sortedUniqueStrings(inputDeps)
	digest, err := ComputeFacetDigest(norm.Partition, FacetDevelopment, SchemaVersion, canon, deps)
	if err != nil {
		return FacetPayload{}, err
	}
	p := FacetPayload{
		Schema: SchemaVersion, Kind: FacetDevelopment, Subject: norm.Subject,
		Partition: norm.Partition, LogicalDigest: digest,
		CanonicalJSON: json.RawMessage(canon), InputDependencies: deps,
	}
	if err := p.Validate(); err != nil {
		return FacetPayload{}, err
	}
	return p, nil
}

// BuildDevelopmentFacet deterministically validates, filters, deduplicates,
// derives config-change revalidation transitions, and bounds development
// records and proposed studies into an immutable DevelopmentFacet.
func BuildDevelopmentFacet(ctx context.Context, in DevelopmentBuildInput, limits Limits) (DevelopmentFacet, error) {
	if err := ctx.Err(); err != nil {
		return DevelopmentFacet{}, NewError(DiagUnavailable, "development build cancelled", err)
	}
	if err := firstErr(
		in.Audience.Validate(), validateID("developmentBuildInput.policyRevision", in.PolicyRevision),
		in.ConfigRef.Validate(), validateRequiredTime("developmentBuildInput.asOf", in.AsOf),
		limits.Validate(), validateSlice("developmentBuildInput.revocations", in.Revocations),
		validateIDSlice("developmentBuildInput.deniedRefs", in.DeniedRefs), validateSlice("developmentBuildInput.coverage", in.Coverage),
	); err != nil {
		return DevelopmentFacet{}, err
	}
	if in.RevocationUncertain {
		return DevelopmentFacet{}, NewError(DiagOutcomeUncertain, "revocation state uncertain", ErrUnavailable)
	}

	aud, subj, pk, asOf := in.Audience, in.Audience.SubjectID(), in.Audience.PartitionKey(), in.AsOf.UTC()
	col := &itemCollector{subject: subj, partKey: pk, revs: cloneSlice(in.Revocations), denied: slices.Clone(in.DeniedRefs)}

	// 1. Validate scope/stage invariants and drop revoked inputs BEFORE dedup/conflicts.
	live := make([]DevelopmentRecordInput, 0, len(in.Records))
	for i := range in.Records {
		rec := in.Records[i].Clone()
		if err := rec.Audience.Validate(); err != nil {
			return DevelopmentFacet{}, fmt.Errorf("records[%d]: %w", i, err)
		}
		if !rec.Audience.Equal(aud) {
			return DevelopmentFacet{}, NewNotVisibleError()
		}
		if rec.Outcome.EntryID == "" {
			rec.Outcome.EntryID = rec.Entry.ID
		}
		rec.Outcome.LabelRefs = sortedUniqueStrings(rec.Outcome.LabelRefs)
		if err := validateRecordInput(rec, pk, asOf); err != nil {
			return DevelopmentFacet{}, fmt.Errorf("records[%d] (%s): %w", i, rec.Entry.ID, err)
		}
		if in.DropAllHistoricRefs || recordInputBlocked(col, subj, pk, rec) {
			markDroppedRecordOutputs(col, rec)
			continue
		}
		live = append(live, rec)
	}
	for changed := true; changed; {
		changed = false
		next := live[:0]
		for _, rec := range live {
			if recordInputBlocked(col, subj, pk, rec) {
				markDroppedRecordOutputs(col, rec)
				changed = true
				continue
			}
			next = append(next, rec)
		}
		live = next
	}

	// 2. Deduplicate identical records; fail closed on duplicate ID with changed body.
	byID := make(map[string]devPair, len(live))
	for _, rec := range live {
		cb, err := CanonicalJSON(struct {
			E DevelopmentEntry   `json:"e"`
			O DevelopmentOutcome `json:"o"`
		}{E: rec.Entry, O: rec.Outcome})
		if err != nil {
			return DevelopmentFacet{}, err
		}
		if prev, exists := byID[rec.Entry.ID]; exists {
			if prev.canon != string(cb) {
				return DevelopmentFacet{}, NewError(DiagConflict, fmt.Sprintf("conflicting duplicate development entry %q", rec.Entry.ID), ErrConflict)
			}
			// Sticky current-config finalization across matching duplicates so mixed-source
			// replay cannot clear suppression in either arrival order.
			if rec.FinalizedForConfig != nil && rec.FinalizedForConfig.Equal(in.ConfigRef) {
				cp := *rec.FinalizedForConfig
				prev.finalizedForConfig = &cp
				byID[rec.Entry.ID] = prev
			}
			continue
		}
		var finCfg *ConfigRef
		if rec.FinalizedForConfig != nil {
			cp := *rec.FinalizedForConfig
			finCfg = &cp
		}
		byID[rec.Entry.ID] = devPair{entry: rec.Entry, outcome: rec.Outcome, canon: string(cb), finalizedForConfig: finCfg}
	}
	pairs := make([]devPair, 0, len(byID))
	for _, p := range byID {
		pairs = append(pairs, p)
	}
	sort.Slice(pairs, func(i, j int) bool { return compareDevEntries(pairs[i].entry, pairs[j].entry) < 0 })

	// 3. Preserve historical entries and append requires_revalidation on config shift,
	// gating every derived entry through the same visibility/revocation checks.
	for _, d := range deriveConfigRevalidations(pairs, in.ConfigRef, asOf, pk) {
		if _, exists := byID[d.entry.ID]; exists {
			continue
		}
		dRec := DevelopmentRecordInput{Audience: aud, Entry: d.entry, Outcome: d.outcome}
		if in.DropAllHistoricRefs || recordInputBlocked(col, subj, pk, dRec) {
			markDroppedRecordOutputs(col, dRec)
			continue
		}
		byID[d.entry.ID] = d
		pairs = append(pairs, d)
	}
	sort.Slice(pairs, func(i, j int) bool { return compareDevEntries(pairs[i].entry, pairs[j].entry) < 0 })

	// 4. Filter and deduplicate proposed study specs (human review only).
	proposals, err := collectProposedStudies(in.ProposedStudies, aud, subj, pk, asOf, in.DropAllHistoricRefs, col)
	if err != nil {
		return DevelopmentFacet{}, err
	}

	// 5. Enforce explicit Limits (MaxItems & MaxBytes), retaining newest entries on trim.
	entries, outcomes := make([]DevelopmentEntry, len(pairs)), make([]DevelopmentOutcome, len(pairs))
	for i, p := range pairs {
		entries[i], outcomes[i] = p.entry, p.outcome
	}
	truncated := slices.ContainsFunc(in.Coverage, func(c SourceCoverage) bool {
		return c.Status == CoveragePartial && c.Diagnostic == DiagBudgetExceeded
	})
	if len(entries)+len(proposals) > limits.MaxItems {
		truncated = true
		if len(entries) >= limits.MaxItems {
			entries, outcomes, proposals = entries[len(entries)-limits.MaxItems:], outcomes[len(outcomes)-limits.MaxItems:], []ProposedStudySpec{}
		} else {
			proposals = proposals[len(proposals)-(limits.MaxItems-len(entries)):]
		}
	}
	audCopy := aud
	facet := DevelopmentFacet{
		Schema: SchemaVersion, Domain: DomainDevelopmentFacet, Subject: subj, Partition: pk,
		Audience: &audCopy, PolicyRevision: in.PolicyRevision, ConfigRef: in.ConfigRef, AsOf: asOf,
		Entries: nonNilSlice(entries), Outcomes: nonNilSlice(outcomes),
		ProposedStudies: nonNilSlice(proposals), Coverage: buildDevelopmentCoverage(col, in.Coverage),
		Conflicts: []Conflict{}, Truncated: truncated,
	}
	if truncated {
		facet.Coverage = markCoverageTruncated(facet.Coverage, "development facet truncated to limits")
	}
	for {
		canon, cerr := CanonicalJSON(facet)
		if cerr != nil {
			return DevelopmentFacet{}, cerr
		}
		if len(canon) <= limits.MaxBytes && len(canon) <= MaxObjectBytes {
			break
		}
		if len(facet.ProposedStudies) > 0 {
			facet.ProposedStudies = facet.ProposedStudies[1:]
		} else if len(facet.Entries) > 0 {
			facet.Entries, facet.Outcomes = facet.Entries[1:], facet.Outcomes[1:]
		} else {
			return DevelopmentFacet{}, NewError(DiagBudgetExceeded, fmt.Sprintf("development facet envelope (%d bytes) exceeds limits.maxBytes (%d)", len(canon), limits.MaxBytes), ErrBudgetExceeded)
		}
		facet.Truncated = true
		facet.Coverage = markCoverageTruncated(facet.Coverage, "development facet truncated to limits.maxBytes")
	}
	if err := facet.Validate(); err != nil {
		return DevelopmentFacet{}, err
	}
	return facet, nil
}

// DevelopmentSnapshotRecord decodes a full DevelopmentBuildInput bundle or
// individual typed development records inside snapshot cuts.
type DevelopmentSnapshotRecord struct {
	Audience      *Audience               `json:"audience,omitempty"`
	BuildInput    *DevelopmentBuildInput  `json:"buildInput,omitempty"`
	Record        *DevelopmentRecordInput `json:"record,omitempty"`
	ProposedStudy *ProposedStudySpec      `json:"proposedStudy,omitempty"`
	Revocation    *RevocationRecord       `json:"revocation,omitempty"`
}

// DevelopmentReducer implements FacetReducer for FacetDevelopment.
type DevelopmentReducer struct{ SourceKeys []string }

var _ FacetReducer = (*DevelopmentReducer)(nil)

func NewDevelopmentReducer(sourceKeys ...string) *DevelopmentReducer {
	keys := sortedUniqueStrings(sourceKeys)
	if len(keys) == 0 {
		keys = []string{DevelopmentSourceKey, TatrixSourceKey}
	}
	return &DevelopmentReducer{SourceKeys: keys}
}

func (*DevelopmentReducer) Kind() FacetKind { return FacetDevelopment }

func (r *DevelopmentReducer) Reduce(ctx context.Context, cut Cut, snapshots map[string][]json.RawMessage, limits Limits) (FacetPayload, error) {
	if err := ctx.Err(); err != nil {
		return FacetPayload{}, NewError(DiagUnavailable, "development reduce cancelled", err)
	}
	if err := firstErr(cut.Validate(), limits.Validate()); err != nil {
		return FacetPayload{}, err
	}
	keys := sortedUniqueStrings(r.SourceKeys)
	if len(keys) == 0 {
		keys = []string{DevelopmentSourceKey, TatrixSourceKey}
	}
	pinBySource := make(map[string]SourcePin, len(cut.SourcePins))
	for _, p := range cut.SourcePins {
		pinBySource[p.SourceID] = p
	}
	type taggedBody struct {
		sourceKey string
		idx       int
		body      json.RawMessage
	}
	var matchedKeys, missingKeys []string
	var totalBytes int
	var allBodies []taggedBody
	for _, k := range keys {
		if p, ok := pinBySource[k]; ok && p.Coverage == CoverageRevoked {
			if p.Required {
				return FacetPayload{}, NewError(DiagPinChanged, fmt.Sprintf("required development source %q revoked", k), ErrRevoked)
			}
			missingKeys = append(missingKeys, k)
			continue
		}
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
			return FacetPayload{}, NewError(DiagBudgetExceeded, fmt.Sprintf("development snapshot bytes %d exceed maxSourceBytes %d", totalBytes, limits.MaxSourceBytes), ErrBudgetExceeded)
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
			return FacetPayload{}, NewError(DiagIncompleteHistory, fmt.Sprintf("missing required development source %q", reqID), ErrUnavailable)
		}
	}
	if len(matchedKeys) == 0 || len(allBodies) == 0 {
		return emptyDevelopmentPayload(cut, keys, matchedKeys, limits)
	}

	merged := DevelopmentBuildInput{PolicyRevision: cut.PolicyRevision, ConfigRef: cut.ConfigRef, AsOf: cut.AsOf.UTC()}
	for _, pin := range cut.SourcePins {
		if slices.Contains(keys, pin.SourceID) {
			sc := SourceCoverage{SourceID: pin.SourceID, Facet: FacetDevelopment, Required: pin.Required, Status: pin.Coverage}
			if sc.Status == CoverageRevoked {
				sc.Status, sc.Reason, sc.Diagnostic = CoverageUnavailable, "development source unavailable", DiagUnavailable
			}
			merged.Coverage = append(merged.Coverage, sc)
		}
	}
	haveAudience := false
	bindAudience := func(aud Audience) error {
		if err := aud.Validate(); err != nil {
			return err
		}
		if !aud.MatchesSubject(cut.Subject) || aud.PartitionKey() != cut.Partition || (haveAudience && !merged.Audience.Equal(aud)) {
			return NewNotVisibleError()
		}
		merged.Audience, haveAudience = aud, true
		return nil
	}
	checkPinMatch := func(srcKey string, idx int, bi DevelopmentBuildInput) error {
		if bi.PolicyRevision != cut.PolicyRevision || !bi.ConfigRef.Equal(cut.ConfigRef) ||
			(!bi.AsOf.IsZero() && !bi.AsOf.UTC().Equal(cut.AsOf.UTC())) {
			return NewError(DiagPinChanged, fmt.Sprintf("%s[%d]: development buildInput pin mismatch with cut", srcKey, idx), ErrConflict)
		}
		return nil
	}
	for _, tb := range allBodies {
		var env DevelopmentSnapshotRecord
		if err := DecodeStrictJSON(tb.body, &env); err == nil && (env.Audience != nil || env.BuildInput != nil || env.Record != nil || env.ProposedStudy != nil || env.Revocation != nil) {
			if env.Audience != nil {
				if err := bindAudience(*env.Audience); err != nil {
					return FacetPayload{}, err
				}
			}
			if env.BuildInput != nil {
				if err := firstErr(bindAudience(env.BuildInput.Audience), checkPinMatch(tb.sourceKey, tb.idx, *env.BuildInput)); err != nil {
					return FacetPayload{}, err
				}
				mergeDevBuildInput(&merged, *env.BuildInput)
			}
			if env.Record != nil {
				if err := bindAudience(env.Record.Audience); err != nil {
					return FacetPayload{}, err
				}
				merged.Records = append(merged.Records, env.Record.Clone())
			}
			if env.ProposedStudy != nil {
				if err := bindAudience(env.ProposedStudy.Audience); err != nil {
					return FacetPayload{}, err
				}
				merged.ProposedStudies = append(merged.ProposedStudies, env.ProposedStudy.Clone())
			}
			if env.Revocation != nil {
				if !env.Revocation.Subject.Equal(cut.Subject) || (env.Revocation.Partition != "" && env.Revocation.Partition != cut.Partition) {
					return FacetPayload{}, NewNotVisibleError()
				}
				merged.Revocations = append(merged.Revocations, env.Revocation.Clone())
			}
			continue
		}
		var direct DevelopmentBuildInput
		if err := DecodeStrictJSON(tb.body, &direct); err != nil {
			return FacetPayload{}, fmt.Errorf("%s[%d]: %w", tb.sourceKey, tb.idx, err)
		}
		if err := firstErr(bindAudience(direct.Audience), checkPinMatch(tb.sourceKey, tb.idx, direct)); err != nil {
			return FacetPayload{}, err
		}
		mergeDevBuildInput(&merged, direct)
	}
	if !haveAudience {
		return FacetPayload{}, NewNotVisibleError()
	}
	facet, err := BuildDevelopmentFacet(ctx, merged, limits)
	if err != nil {
		return FacetPayload{}, err
	}
	deps := collectPinDependencies(cut.SourcePins, keys)
	if len(deps) == 0 {
		deps = sortedUniqueStrings(matchedKeys)
	}
	payload, err := facet.FacetPayload(deps)
	if err != nil {
		return FacetPayload{}, err
	}
	if len(payload.CanonicalJSON) > limits.MaxBytes {
		return FacetPayload{}, NewError(DiagBudgetExceeded, fmt.Sprintf("development facet payload %d bytes exceeds maxBytes %d", len(payload.CanonicalJSON), limits.MaxBytes), ErrBudgetExceeded)
	}
	return payload, nil
}

type devPair struct {
	entry              DevelopmentEntry
	outcome            DevelopmentOutcome
	canon              string
	finalizedForConfig *ConfigRef
}

func validDevProvenance(p string) bool {
	return p == DevProvenanceStandalone || p == DevProvenanceManagedCohort || p == DevProvenanceConfigChange || p == DevProvenanceProposalOnly
}

func validDevDisposition(d string) bool {
	return slices.Contains([]string{
		DevDispositionProposed, DevDispositionPass, DevDispositionFail, DevDispositionAbstain,
		DevDispositionInconclusive, DevDispositionNoWinExpiry, DevDispositionAdopted,
		DevDispositionWithdrawn, DevDispositionSuperseded, DevDispositionRevalidationRequired,
	}, d)
}

func validateRecordInput(r DevelopmentRecordInput, pk string, asOf time.Time) error {
	if err := firstErr(
		r.Entry.Validate(),
		condErr(r.FinalizedForConfig != nil, func() error { return wrapField("record.finalizedForConfig", r.FinalizedForConfig.Validate()) }),
		condErr(r.Outcome.EntryID != r.Entry.ID, func() error { return NewError(DiagConflict, "outcome.entryId != entry.id", ErrConflict) }),
		condErr(r.Entry.ObservedAt.UTC().After(asOf), func() error {
			return NewError(DiagIncompleteHistory, "development entry observedAt exceeds cut asOf", ErrInvalid)
		}),
	); err != nil {
		return err
	}
	if (r.FromProposalOrForecast || r.Outcome.ProvenanceMode == DevProvenanceProposalOnly) &&
		(r.Entry.Stage != DevProposed || r.Outcome.VerifiedIndependent || r.Outcome.OwnerReportedDecision) {
		return NewError(DiagConflict, "proposal or forecast cannot be promoted to verified evidence or adoption", ErrUnauthorized)
	}
	if r.Outcome.ControlDigest != "" && r.Outcome.PriorControlDigest != "" && r.Outcome.ControlDigest != r.Outcome.PriorControlDigest && !r.Outcome.ControlChanged {
		return NewError(DiagConflict, "controlDigest differs from priorControlDigest without controlChanged=true", ErrConflict)
	}
	return validateEntryOutcomePair(r.Entry, r.Outcome, pk)
}

func validateEntryOutcomePair(e DevelopmentEntry, o DevelopmentOutcome, pk string) error {
	if err := o.Validate(); err != nil {
		return err
	}
	for _, ref := range []*Ref{e.PreviousClaimRef, e.NextClaimRef, e.TrialRef, e.HoldoutRef, e.AdoptionRef, e.WithdrawalRef} {
		if ref != nil && ref.ScopeRef != "" && ref.ScopeRef != pk {
			return NewNotVisibleError()
		}
	}
	if o.SupersededByID != "" && o.SupersededByID == e.ID {
		return NewError(DiagConflict, "development entry cannot supersede itself", ErrConflict)
	}
	if o.SyntheticScopeOnly && strings.EqualFold(o.CohortScope, "prod") {
		return NewError(DiagConflict, "synthetic study outcome cannot assert production scope", ErrUnauthorized)
	}
	switch e.Stage {
	case DevProposed:
		if o.Disposition != DevDispositionProposed || o.VerifiedIndependent || o.OwnerReportedDecision || e.AdoptionRef != nil || e.WithdrawalRef != nil {
			return NewError(DiagConflict, "proposed stage requires disposition=proposed and cannot claim verified evidence, adoption, or withdrawal", ErrUnauthorized)
		}
	case DevTested:
		if !o.VerifiedIndependent || e.TrialRef == nil || e.AdoptionRef != nil || e.WithdrawalRef != nil || o.ProvenanceMode == DevProvenanceProposalOnly {
			return NewError(DiagConflict, "tested stage requires independent trial evidence without adoption/withdrawal", ErrInvalid)
		}
		if o.Disposition != DevDispositionPass && o.Disposition != DevDispositionFail && o.Disposition != DevDispositionAbstain {
			return NewError(DiagConflict, fmt.Sprintf("tested stage forbids disposition %q", o.Disposition), ErrInvalid)
		}
		if o.Disposition == DevDispositionPass && o.Counts != nil && o.Counts.Pass == 0 {
			return NewError(DiagConflict, "tested pass disposition cannot have zero passing counts", ErrConflict)
		}
	case DevReplicated:
		if !o.VerifiedIndependent || e.TrialRef == nil || e.HoldoutRef == nil || e.AdoptionRef != nil || e.WithdrawalRef != nil || o.ProvenanceMode == DevProvenanceProposalOnly {
			return NewError(DiagConflict, "replicated stage requires independent trial and holdout refs without adoption/withdrawal", ErrInvalid)
		}
		if o.Disposition != DevDispositionPass || (o.Counts != nil && o.Counts.Pass == 0) {
			return NewError(DiagConflict, "replicated stage requires disposition=pass and non-zero passing counts", ErrUnauthorized)
		}
	case DevAdopted:
		if !o.OwnerReportedDecision || !o.VerifiedIndependent || e.AdoptionRef == nil || e.WithdrawalRef != nil || o.ProvenanceMode == DevProvenanceProposalOnly {
			return NewError(DiagConflict, "adopted stage requires verified independent evidence and owner-reported adoptionRef", ErrUnauthorized)
		}
		if o.Disposition != DevDispositionAdopted || (o.Counts != nil && o.Counts.Pass == 0) {
			return NewError(DiagConflict, "adopted stage requires disposition=adopted and non-zero passing counts", ErrUnauthorized)
		}
		if o.ControlChanged && e.HoldoutRef == nil {
			return NewError(DiagConflict, "cannot adopt across control change without fresh holdoutRef", ErrConflict)
		}
	case DevWithdrawn:
		if o.Disposition != DevDispositionWithdrawn || !o.OwnerReportedDecision || e.WithdrawalRef == nil || o.ProvenanceMode == DevProvenanceProposalOnly {
			return NewError(DiagConflict, "withdrawn stage requires disposition=withdrawn and owner-reported withdrawalRef", ErrUnauthorized)
		}
	case DevInconclusive:
		if !o.VerifiedIndependent || e.TrialRef == nil || e.AdoptionRef != nil || o.ProvenanceMode == DevProvenanceProposalOnly {
			return NewError(DiagConflict, "inconclusive stage requires independent trialRef without adoption", ErrInvalid)
		}
		if o.Disposition != DevDispositionInconclusive && o.Disposition != DevDispositionNoWinExpiry {
			return NewError(DiagConflict, fmt.Sprintf("inconclusive stage forbids disposition %q", o.Disposition), ErrInvalid)
		}
		if o.Disposition == DevDispositionNoWinExpiry && o.ExpiryReason == "" {
			return NewError(DiagIncompleteHistory, "no_win_expiry disposition requires expiryReason", ErrInvalid)
		}
	case DevSuperseded:
		if o.Disposition != DevDispositionSuperseded || (o.SupersededByID == "" && e.NextClaimRef == nil) || (e.TrialRef == nil && e.PreviousClaimRef == nil) || o.ProvenanceMode == DevProvenanceProposalOnly {
			return NewError(DiagConflict, "superseded stage requires disposition=superseded, replacement reference, and prior evidence", ErrInvalid)
		}
	case DevRequiresRevalidation:
		hasShift := o.PriorConfigRef != nil && !o.PriorConfigRef.Equal(e.ConfigRef)
		hasTarget := e.PreviousClaimRef != nil || e.TrialRef != nil || e.AdoptionRef != nil
		if o.Disposition != DevDispositionRevalidationRequired || (!hasShift && !o.ControlChanged && !hasTarget) || o.ProvenanceMode == DevProvenanceProposalOnly {
			return NewError(DiagConflict, "requires_revalidation requires disposition=revalidation_required and config shift, control change, or prior target ref", ErrInvalid)
		}
	}
	return nil
}

func recordInputBlocked(col *itemCollector, subj Subject, pk string, r DevelopmentRecordInput) bool {
	o := r.Outcome
	if r.Revoked || col.sourceBlocked(o.SourceID) || col.refBlocked(r.Entry.ID, pk) || devEntryBlocked(col, pk, r.Entry) {
		return true
	}
	matchesRev := func(id string) bool {
		return entryRevoked(subj, pk, "", id, o.LabelRefs, col.revs) ||
			entryRevoked(subj, pk, o.SourceID, id, o.LabelRefs, col.revs)
	}
	for _, ref := range []*Ref{r.Entry.PreviousClaimRef, r.Entry.NextClaimRef, r.Entry.TrialRef, r.Entry.HoldoutRef, r.Entry.AdoptionRef, r.Entry.WithdrawalRef} {
		if ref != nil && (col.refBlocked(string(ref.Digest), ref.ScopeRef) || matchesRev(ref.ID) || matchesRev(string(ref.Digest))) {
			return true
		}
	}
	checkIDs := []string{
		o.EvaluatorPin, o.HoldoutID, o.SupersededByID,
		o.ControlDigest, o.PriorControlDigest,
		string(r.Entry.ConfigRef.Digest),
	}
	if o.PriorConfigRef != nil {
		checkIDs = append(checkIDs, string(o.PriorConfigRef.Digest))
	}
	for _, id := range checkIDs {
		if id != "" && (col.refBlocked(id, "") || matchesRev(id)) {
			return true
		}
	}
	return labelsBlocked(subj, pk, r.Entry.ID, o.LabelRefs, col.revs, col.denied) || matchesRev(r.Entry.ID)
}

func markDroppedRecordOutputs(col *itemCollector, r DevelopmentRecordInput) {
	col.markDropped(r.Entry.ID)
	if r.Entry.NextClaimRef != nil {
		col.markDropped(r.Entry.NextClaimRef.ID)
	}
	switch r.Entry.Stage {
	case DevTested, DevReplicated, DevInconclusive:
		if r.Entry.TrialRef != nil {
			col.markDropped(r.Entry.TrialRef.ID)
		}
		if r.Entry.HoldoutRef != nil {
			col.markDropped(r.Entry.HoldoutRef.ID)
		}
		if r.Entry.Stage == DevReplicated {
			col.markDropped(r.Outcome.HoldoutID)
		}
	case DevAdopted:
		if r.Entry.AdoptionRef != nil {
			col.markDropped(r.Entry.AdoptionRef.ID)
		}
	case DevWithdrawn:
		if r.Entry.WithdrawalRef != nil {
			col.markDropped(r.Entry.WithdrawalRef.ID)
		}
	}
}

func collectProposedStudies(in []ProposedStudySpec, aud Audience, subj Subject, pk string, asOf time.Time, dropAll bool, col *itemCollector) ([]ProposedStudySpec, error) {
	byID := make(map[string]struct {
		spec  ProposedStudySpec
		canon string
	}, len(in))
	for i := range in {
		ps := in[i].Clone()
		if err := ps.Validate(); err != nil {
			return nil, fmt.Errorf("proposedStudies[%d]: %w", i, err)
		}
		if !ps.Audience.Equal(aud) {
			return nil, NewNotVisibleError()
		}
		if ps.ProposedAt.After(asOf) {
			return nil, NewError(DiagIncompleteHistory, fmt.Sprintf("proposedStudySpec %q proposedAt exceeds cut asOf", ps.ID), ErrInvalid)
		}
		if dropAll || proposedStudyBlocked(col, subj, pk, ps) {
			continue
		}
		ps.EvidencePermissions = sortedUniqueStrings(ps.EvidencePermissions)
		ps.Metrics, ps.StopRules = sortedUniqueStrings(ps.Metrics), sortedUniqueStrings(ps.StopRules)
		cb, err := CanonicalJSON(ps)
		if err != nil {
			return nil, err
		}
		if prev, exists := byID[ps.ID]; exists {
			if prev.canon != string(cb) {
				return nil, NewError(DiagConflict, fmt.Sprintf("conflicting duplicate proposed study %q", ps.ID), ErrConflict)
			}
			continue
		}
		byID[ps.ID] = struct {
			spec  ProposedStudySpec
			canon string
		}{spec: ps, canon: string(cb)}
	}
	out := make([]ProposedStudySpec, 0, len(byID))
	for _, v := range byID {
		out = append(out, v.spec)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].ProposedAt.Equal(out[j].ProposedAt) {
			return out[i].ProposedAt.Before(out[j].ProposedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func proposedStudyBlocked(col *itemCollector, subj Subject, pk string, ps ProposedStudySpec) bool {
	if col.refBlocked(ps.ID, pk) || entryRevoked(subj, pk, "", ps.ID, ps.EvidencePermissions, col.revs) {
		return true
	}
	for _, ref := range []*Ref{ps.QuestionRef, ps.ProposalRef} {
		if ref != nil && (col.refBlocked(ref.ID, ref.ScopeRef) || col.refBlocked(string(ref.Digest), ref.ScopeRef) ||
			entryRevoked(subj, pk, "", ref.ID, ps.EvidencePermissions, col.revs) ||
			entryRevoked(subj, pk, "", string(ref.Digest), ps.EvidencePermissions, col.revs)) {
			return true
		}
	}
	for _, id := range []string{ps.ControlRef, ps.TreatmentRef, ps.EvaluatorPin, ps.HoldoutIdentity} {
		if id != "" && (col.refBlocked(id, "") || entryRevoked(subj, pk, "", id, ps.EvidencePermissions, col.revs)) {
			return true
		}
	}
	return labelsBlocked(subj, pk, ps.ID, ps.EvidencePermissions, col.revs, col.denied)
}

func deriveConfigRevalidations(pairs []devPair, currentCfg ConfigRef, asOf time.Time, pk string) []devPair {
	inactiveClaims, inactiveTrials, inactiveAdoptions, alreadyReval := map[string]bool{}, map[string]bool{}, map[string]bool{}, map[string]bool{}
	markCurrentCovered := func(e DevelopmentEntry) {
		if e.PreviousClaimRef != nil {
			alreadyReval["claim:"+e.PreviousClaimRef.ID] = true
		}
		if e.NextClaimRef != nil {
			alreadyReval["claim:"+e.NextClaimRef.ID] = true
		}
		if e.AdoptionRef != nil {
			alreadyReval["adopt:"+e.AdoptionRef.ID] = true
		}
		if e.TrialRef != nil {
			alreadyReval["trial:"+e.TrialRef.ID] = true
		}
	}
	for _, p := range pairs {
		e, o := p.entry, p.outcome
		switch e.Stage {
		case DevWithdrawn, DevSuperseded:
			if e.PreviousClaimRef != nil {
				inactiveClaims[e.PreviousClaimRef.ID] = true
			}
			if e.NextClaimRef != nil && e.Stage == DevWithdrawn {
				inactiveClaims[e.NextClaimRef.ID] = true
			}
			if e.TrialRef != nil {
				inactiveTrials[e.TrialRef.ID] = true
			}
			if e.AdoptionRef != nil {
				inactiveAdoptions[e.AdoptionRef.ID] = true
			}
		case DevAdopted, DevReplicated, DevInconclusive:
			if e.PreviousClaimRef != nil {
				inactiveClaims[e.PreviousClaimRef.ID] = true
			}
			if e.Stage != DevInconclusive && e.ConfigRef.Equal(currentCfg) {
				markCurrentCovered(e)
			}
		case DevTested:
			if o.Disposition == DevDispositionFail && e.PreviousClaimRef != nil {
				inactiveClaims[e.PreviousClaimRef.ID] = true
			}
			if o.Disposition == DevDispositionPass && e.ConfigRef.Equal(currentCfg) {
				markCurrentCovered(e)
			}
		case DevRequiresRevalidation:
			if e.ConfigRef.Equal(currentCfg) {
				markCurrentCovered(e)
			}
		}
	}
	var out []devPair
	for i := len(pairs) - 1; i >= 0; i-- {
		if pairs[i].finalizedForConfig != nil && pairs[i].finalizedForConfig.Equal(currentCfg) {
			// Skip rederiving for this finalized record only; never mark shared trials
			// covered so unrelated unfinalized records sharing TrialRef still revalidate.
			continue
		}
		e, o := pairs[i].entry, pairs[i].outcome
		active := e.Stage == DevAdopted || e.Stage == DevReplicated || (e.Stage == DevTested && o.Disposition == DevDispositionPass)
		if !active || e.ConfigRef.Equal(currentCfg) ||
			(e.NextClaimRef != nil && inactiveClaims[e.NextClaimRef.ID]) ||
			(e.TrialRef != nil && inactiveTrials[e.TrialRef.ID]) ||
			(e.AdoptionRef != nil && inactiveAdoptions[e.AdoptionRef.ID]) {
			continue
		}
		target := e.NextClaimRef.Clone()
		if target == nil {
			target = e.PreviousClaimRef.Clone()
		}
		if (target != nil && alreadyReval["claim:"+target.ID]) ||
			(e.AdoptionRef != nil && alreadyReval["adopt:"+e.AdoptionRef.ID]) ||
			(target == nil && e.TrialRef != nil && alreadyReval["trial:"+e.TrialRef.ID]) {
			continue
		}
		if target != nil {
			alreadyReval["claim:"+target.ID] = true
			if target.ScopeRef == "" {
				target.ScopeRef = pk
			}
		} else if e.TrialRef != nil {
			alreadyReval["trial:"+e.TrialRef.ID] = true
		}
		if e.AdoptionRef != nil {
			alreadyReval["adopt:"+e.AdoptionRef.ID] = true
		}
		priorCfg := e.ConfigRef
		revalID := derivedRevalidationID(e.ID, currentCfg)
		out = append(out, devPair{
			entry: DevelopmentEntry{
				Schema: SchemaVersion, ID: revalID, PreviousClaimRef: target, Stage: DevRequiresRevalidation,
				ChangeReason: fmt.Sprintf("configuration changed from %s to %s; historical %s evidence does not silently transfer", priorCfg.ID, currentCfg.ID, e.Stage),
				TrialRef:     e.TrialRef.Clone(), HoldoutRef: e.HoldoutRef.Clone(), AdoptionRef: e.AdoptionRef.Clone(),
				ConfigRef: currentCfg, ObservedAt: asOf,
			},
			outcome: DevelopmentOutcome{
				EntryID: revalID, SourceID: o.SourceID, ProvenanceMode: DevProvenanceConfigChange,
				Disposition: DevDispositionRevalidationRequired, VerifiedIndependent: o.VerifiedIndependent,
				SyntheticScopeOnly: o.SyntheticScopeOnly, ControlDigest: o.ControlDigest, HoldoutID: o.HoldoutID,
				EvaluatorPin: o.EvaluatorPin, CohortScope: o.CohortScope, Population: o.Population,
				NarrowedScope: o.NarrowedScope, PriorConfigRef: &priorCfg, LabelRefs: sortedUniqueStrings(o.LabelRefs),
			},
		})
	}
	return out
}

func derivedRevalidationID(baseID string, cfg ConfigRef) string {
	d, err := DomainDigest("sui.development.reval/v1", SchemaVersion, []string{baseID, cfg.ID, cfg.Revision, string(cfg.Digest)})
	if err != nil {
		return "dev-reval-" + baseID
	}
	return "dev-reval-" + d.Hex()[:20]
}

func compareDevEntries(a, b DevelopmentEntry) int {
	au, bu := a.ObservedAt.UTC(), b.ObservedAt.UTC()
	if !au.Equal(bu) {
		if au.Before(bu) {
			return -1
		}
		return 1
	}
	if a.ID != b.ID {
		return strings.Compare(a.ID, b.ID)
	}
	return strings.Compare(string(a.Stage), string(b.Stage))
}

func coverageSeverity(s CoverageStatus) int {
	switch s {
	case CoverageUnavailable, CoverageRevoked:
		return 3
	case CoveragePartial:
		return 2
	default:
		return 1
	}
}

func reconcileCoverageBySource(in []SourceCoverage) []SourceCoverage {
	byKey := make(map[string]SourceCoverage, len(in))
	for _, c := range in {
		k := string(c.Facet) + "\x00" + c.SourceID
		prev, ok := byKey[k]
		if !ok || coverageSeverity(c.Status) > coverageSeverity(prev.Status) {
			if ok && prev.Required {
				c.Required = true
			}
			byKey[k] = c
			continue
		}
		if coverageSeverity(c.Status) == coverageSeverity(prev.Status) {
			if c.Required {
				prev.Required = true
			}
			if prev.Diagnostic == "" && c.Diagnostic != "" {
				prev.Diagnostic = c.Diagnostic
			}
			if prev.Reason == "" && c.Reason != "" {
				prev.Reason = c.Reason
			}
			byKey[k] = prev
		}
	}
	out := make([]SourceCoverage, 0, len(byKey))
	for _, c := range byKey {
		out = append(out, c)
	}
	return dedupSortedCoverage(out)
}

func buildDevelopmentCoverage(col *itemCollector, in []SourceCoverage) []SourceCoverage {
	out := make([]SourceCoverage, 0, len(in))
	for _, c := range in {
		if c.Facet == "" {
			c.Facet = FacetDevelopment
		}
		if c.Status == CoverageRevoked || col.sourceBlocked(c.SourceID) {
			out = append(out, SourceCoverage{SourceID: c.SourceID, Facet: FacetDevelopment, Required: c.Required, Status: CoverageUnavailable, Reason: "development source unavailable", Diagnostic: DiagUnavailable})
			continue
		}
		out = append(out, c)
	}
	if len(out) == 0 {
		out = append(out, SourceCoverage{SourceID: DevelopmentSourceKey, Facet: FacetDevelopment, Required: false, Status: CoverageComplete})
	}
	return reconcileCoverageBySource(out)
}

func markCoverageTruncated(cov []SourceCoverage, reason string) []SourceCoverage {
	out := slices.Clone(cov)
	upgraded := false
	for i := range out {
		if out[i].Status == CoverageComplete {
			out[i].Status = CoveragePartial
			out[i].Reason = reason
			out[i].Diagnostic = DiagBudgetExceeded
			upgraded = true
		} else if out[i].Status == CoveragePartial {
			if out[i].Diagnostic == "" {
				out[i].Diagnostic = DiagBudgetExceeded
			}
			if out[i].Reason == "" {
				out[i].Reason = reason
			}
			if out[i].Diagnostic == DiagBudgetExceeded {
				upgraded = true
			}
		}
	}
	if !upgraded {
		out = append(out, SourceCoverage{SourceID: DevelopmentSourceKey, Facet: FacetDevelopment, Required: false, Status: CoveragePartial, Reason: reason, Diagnostic: DiagBudgetExceeded})
	}
	return reconcileCoverageBySource(out)
}

func emptyDevelopmentPayload(cut Cut, keys, matchedKeys []string, limits Limits) (FacetPayload, error) {
	cov := defaultCoverageFromPins(cut.SourcePins, FacetDevelopment, keys)
	for i := range cov {
		if cov[i].Status == CoverageRevoked {
			cov[i].Status, cov[i].Reason, cov[i].Diagnostic = CoverageUnavailable, "development source unavailable", DiagUnavailable
		}
	}
	if len(cov) == 0 {
		cov = []SourceCoverage{{SourceID: keys[0], Facet: FacetDevelopment, Required: false, Status: CoverageUnavailable, Reason: "optional development source absent from snapshot cut", Diagnostic: DiagUnavailable}}
	}
	deps := collectPinDependencies(cut.SourcePins, keys)
	if len(deps) == 0 {
		if len(matchedKeys) > 0 {
			deps = sortedUniqueStrings(matchedKeys)
		} else {
			deps = sortedUniqueStrings(keys)
		}
	}
	f := DevelopmentFacet{
		Schema: SchemaVersion, Domain: DomainDevelopmentFacet, Subject: cut.Subject, Partition: cut.Partition,
		PolicyRevision: cut.PolicyRevision, ConfigRef: cut.ConfigRef, AsOf: cut.AsOf.UTC(),
		Entries: []DevelopmentEntry{}, Outcomes: []DevelopmentOutcome{}, ProposedStudies: []ProposedStudySpec{},
		Coverage: dedupSortedCoverage(cov), Conflicts: []Conflict{},
	}
	payload, err := f.FacetPayload(deps)
	if err != nil {
		return FacetPayload{}, err
	}
	if len(payload.CanonicalJSON) > limits.MaxBytes {
		return FacetPayload{}, NewError(DiagBudgetExceeded, fmt.Sprintf("empty development facet payload %d bytes exceeds maxBytes %d", len(payload.CanonicalJSON), limits.MaxBytes), ErrBudgetExceeded)
	}
	return payload, nil
}

func mergeDevBuildInput(dst *DevelopmentBuildInput, src DevelopmentBuildInput) {
	dst.Records = append(dst.Records, cloneSlice(src.Records)...)
	dst.ProposedStudies = append(dst.ProposedStudies, cloneSlice(src.ProposedStudies)...)
	dst.Revocations = append(dst.Revocations, cloneSlice(src.Revocations)...)
	dst.DeniedRefs = append(dst.DeniedRefs, src.DeniedRefs...)
	dst.DropAllHistoricRefs = dst.DropAllHistoricRefs || src.DropAllHistoricRefs
	dst.RevocationUncertain = dst.RevocationUncertain || src.RevocationUncertain
	dst.Coverage = append(dst.Coverage, src.Coverage...)
}
