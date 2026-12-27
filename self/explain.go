package self

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"
)

// ExplainerConfig configures a strictly read-only, audience-bound SelfExplainer
// layered on top of SelfReader's admission, revocation, and disclosure gates.
type ExplainerConfig struct {
	Reader         *SelfReader
	Development    ExperimentReader
	EvidenceByRef  map[Ref]EvidenceRef
	ClaimLabels    map[Ref][]string
	EvidenceLabels map[Ref][]string
	Questions      []Question
}

// SelfExplainer implements read-only Sui S5b operator inspection and
// counterfactual analysis without mutating heads, stores, budgets, or leases.
type SelfExplainer struct {
	reader         *SelfReader
	devReader      ExperimentReader
	evidenceByRef  map[Ref]EvidenceRef
	claimLabels    map[Ref][]string
	evidenceLabels map[Ref][]string
	questions      []Question
}

var _ Explainer = (*SelfExplainer)(nil)

// WhyResult explains one visible capability, claim, objective, habit,
// relationship, or preference without exposing hidden or dropped siblings.
type WhyResult struct {
	Schema       int                `json:"schema"`
	Audience     Audience           `json:"audience"`
	GenerationID string             `json:"generationId"`
	Target       string             `json:"target"`
	Kind         string             `json:"kind"`
	Subject      Subject            `json:"subject"`
	Partition    string             `json:"partition"`
	Summary      string             `json:"summary"`
	Claim        *Claim             `json:"claim,omitempty"`
	Evidence     *EvidenceTree      `json:"evidence,omitempty"`
	Capability   *CapabilityEntry   `json:"capability,omitempty"`
	Objective    *IntentionEntry    `json:"objective,omitempty"`
	Habit        *HabitEntry        `json:"habit,omitempty"`
	Relationship *RelationshipEntry `json:"relationship,omitempty"`
	Preference   *Preference        `json:"preference,omitempty"`
	Conflicts    []Conflict         `json:"conflicts"`
	Reasons      []string           `json:"reasons"`
}

// CapabilityHistoryEntry records one visible capability snapshot at a generation.
type CapabilityHistoryEntry struct {
	GenerationID       string           `json:"generationId"`
	Sequence           Uint64Str        `json:"sequence"`
	ParentID           string           `json:"parentId,omitempty"`
	AsOf               time.Time        `json:"asOf"`
	ConfigRef          ConfigRef        `json:"configRef"`
	PolicyRevision     string           `json:"policyRevision"`
	DisclosureRevision string           `json:"disclosureRevision"`
	Entry              CapabilityEntry  `json:"entry"`
	Conflicts          []Conflict       `json:"conflicts"`
	Coverage           []SourceCoverage `json:"coverage"`
}

// CapabilityHistory captures visible historical status/competence for one capability.
type CapabilityHistory struct {
	Schema     int                      `json:"schema"`
	Audience   Audience                 `json:"audience"`
	Capability string                   `json:"capability"`
	Entries    []CapabilityHistoryEntry `json:"entries"`
	Truncated  bool                     `json:"truncated,omitempty"`
}

// CoverageResult summarizes source/facet coverage and typed development status.
type CoverageResult struct {
	Schema             int                            `json:"schema"`
	Audience           Audience                       `json:"audience"`
	GenerationID       string                         `json:"generationId"`
	GenerationCoverage []SourceCoverage               `json:"generationCoverage"`
	FacetCoverage      map[FacetKind][]SourceCoverage `json:"facetCoverage"`
	Unavailable        []SourceCoverage               `json:"unavailable"`
}

// ConflictResult collects visible conflicts and disputed claims in scope.
type ConflictResult struct {
	Schema         int              `json:"schema"`
	Audience       Audience         `json:"audience"`
	GenerationID   string           `json:"generationId"`
	Conflicts      []Conflict       `json:"conflicts"`
	DisputedClaims []Claim          `json:"disputedClaims"`
	Coverage       []SourceCoverage `json:"coverage"`
}

// DevelopmentResult reports wired development entries or a typed unavailable reason.
type DevelopmentResult struct {
	Schema   int                `json:"schema"`
	Audience Audience           `json:"audience"`
	Coverage SourceCoverage     `json:"coverage"`
	Entries  []DevelopmentEntry `json:"entries"`
}

// QuestionResult returns visible audience-scoped reflection questions.
type QuestionResult struct {
	Schema    int        `json:"schema"`
	Audience  Audience   `json:"audience"`
	Questions []Question `json:"questions"`
}

type scrubbedGeneration struct {
	gen        Generation
	aud        Audience
	host       HostState
	ledger     LiveLedgerSnapshot
	revs       []RevocationRecord
	revWM      string
	denied     []string
	col        *itemCollector
	idFacet    *IdentityFacet
	knowFacet  *KnowledgeFacet
	capFacet   *CapabilityFacet
	intentRaw  *IntentionFacet
	relFacet   *RelationshipFacet
	opFacet    OperationalFacet
	hasOp      bool
	claims     []Claim
	intentions []IntentionEntry
	habits     []HabitEntry
	relEntries []RelationshipEntry
	prefs      []Preference
	conflicts  []Conflict
	devCov     SourceCoverage
	devEntries []DevelopmentEntry
}

type diffMapKey struct {
	facet FacetKind
	path  string
}

// NewSelfExplainer validates cfg and constructs a read-only SelfExplainer.
func NewSelfExplainer(cfg ExplainerConfig) (*SelfExplainer, error) {
	if cfg.Reader == nil {
		return nil, NewError(DiagIncompatible, "explainer requires a non-nil SelfReader", ErrInvalid)
	}
	evMap := make(map[Ref]EvidenceRef, len(cfg.EvidenceByRef))
	for k, v := range cfg.EvidenceByRef {
		if err := firstErr(wrapField("explainer.evidenceRefKey", k.Validate()), v.Validate()); err != nil {
			return nil, err
		}
		evMap[k] = v.Clone()
	}
	cLabels, err := cloneExplainLabels("explainer.claimLabels", cfg.ClaimLabels)
	if err != nil {
		return nil, err
	}
	eLabels, err := cloneExplainLabels("explainer.evidenceLabels", cfg.EvidenceLabels)
	if err != nil {
		return nil, err
	}
	qs := make([]Question, len(cfg.Questions))
	for i, q := range cfg.Questions {
		if err := wrapField(fmt.Sprintf("explainer.questions[%d]", i), q.Validate()); err != nil {
			return nil, err
		}
		qs[i] = q.Clone()
	}
	return &SelfExplainer{
		reader:         cfg.Reader,
		devReader:      cfg.Development,
		evidenceByRef:  evMap,
		claimLabels:    cLabels,
		evidenceLabels: eLabels,
		questions:      qs,
	}, nil
}

func cloneExplainLabels(field string, in map[Ref][]string) (map[Ref][]string, error) {
	if len(in) == 0 {
		return nil, nil
	}
	out := make(map[Ref][]string, len(in))
	for r, lbls := range in {
		if err := firstErr(wrapField(field+".ref", r.Validate()), validateIDSlice(field+".labels", lbls)); err != nil {
			return nil, err
		}
		out[r] = sortedUniqueStrings(lbls)
	}
	return out, nil
}

// Explain builds a bounded, revocation-scrubbed upstream EvidenceTree for scopedClaimRef.
func (e *SelfExplainer) Explain(ctx context.Context, binding ReadingBinding, scopedClaimRef Ref, limits Limits) (EvidenceTree, error) {
	if err := wrapField("explain.scopedClaimRef", scopedClaimRef.Validate()); err != nil {
		return EvidenceTree{}, err
	}
	scrub, effLim, err := e.loadAndScrub(ctx, binding, "", limits, false, false, false)
	if err != nil {
		return EvidenceTree{}, err
	}
	pk := scrub.aud.PartitionKey()
	if (scopedClaimRef.ScopeRef != "" && scopedClaimRef.ScopeRef != pk) || scrub.knowFacet == nil {
		return EvidenceTree{}, NewNotVisibleError()
	}
	target := scopedClaimRef
	if target.ScopeRef == "" {
		target.ScopeRef = pk
	}
	return e.explainVisibleClaim(ctx, scrub, target, effLim)
}

// Compare independently filters leftID and rightID against TODAY's policy,
// revocations, DeniedRefs, Audience, and fixed-point dropped IDs BEFORE diffing.
func (e *SelfExplainer) Compare(ctx context.Context, binding ReadingBinding, leftID, rightID string, limits Limits) (VisibleDiff, error) {
	if err := firstErr(validateID("compare.leftId", leftID), validateID("compare.rightId", rightID)); err != nil {
		return VisibleDiff{}, err
	}
	effLim, err := mergeExplainLimits(binding.Limits, limits)
	if err != nil {
		return VisibleDiff{}, err
	}
	left, _, err := e.loadAndScrub(ctx, binding, leftID, effLim, leftID != binding.GenerationID, false, false)
	if err != nil {
		return VisibleDiff{}, err
	}
	right, _, err := e.loadAndScrub(ctx, binding, rightID, effLim, rightID != binding.GenerationID, false, false)
	if err != nil {
		return VisibleDiff{}, err
	}
	if !samePolicyPin(left, right) {
		return VisibleDiff{}, NewError(DiagPinChanged, "policy or revocation watermark changed during compare", ErrConflict)
	}
	entries, err := diffScrubbedStates(left, right)
	if err != nil {
		return VisibleDiff{}, err
	}
	if len(entries) > effLim.MaxItems {
		return VisibleDiff{}, NewError(DiagBudgetExceeded, fmt.Sprintf("diff entries %d exceed maxItems %d", len(entries), effLim.MaxItems), ErrInvalid)
	}
	out := VisibleDiff{
		Schema:            SchemaVersion,
		Audience:          binding.Audience,
		LeftGenerationID:  left.gen.GenerationID,
		RightGenerationID: right.gen.GenerationID,
		Entries:           entries,
	}
	if err := firstErr(out.Validate(), checkMaxBytes(out, effLim.MaxBytes, "diff")); err != nil {
		return VisibleDiff{}, err
	}
	return out, nil
}

// Simulate evaluates removing models, sources, or capabilities on a disposable
// in-memory overlay with zero durable, ledger, or budget writes.
func (e *SelfExplainer) Simulate(ctx context.Context, binding ReadingBinding, removedRefs []string, limits Limits) (Counterfactual, error) {
	if err := validateIDSlice("simulate.removedRefs", removedRefs); err != nil {
		return Counterfactual{}, err
	}
	scrub, effLim, err := e.loadAndScrub(ctx, binding, "", limits, false, true, false)
	if err != nil {
		return Counterfactual{}, err
	}
	normRemoved := sortedUniqueStrings(removedRefs)
	cf, err := e.buildCounterfactual(scrub, normRemoved, relStringSet(normRemoved))
	if err != nil {
		return Counterfactual{}, err
	}
	if err := firstErr(cf.Validate(), checkMaxBytes(cf, effLim.MaxBytes, "counterfactual")); err != nil {
		return Counterfactual{}, err
	}
	return cf, nil
}

// Why explains one visible capability, claim, objective, habit, relationship,
// or preference target after applying fixed-point visibility scrubbing.
func (e *SelfExplainer) Why(ctx context.Context, binding ReadingBinding, target string, limits Limits) (WhyResult, error) {
	if err := validateID("why.target", target); err != nil {
		return WhyResult{}, err
	}
	scrub, effLim, err := e.loadAndScrub(ctx, binding, "", limits, false, false, false)
	if err != nil {
		return WhyResult{}, err
	}
	pk := scrub.aud.PartitionKey()
	capKey := strings.TrimPrefix(target, "capability.")
	if scrub.col.droppedIDs[target] || scrub.col.refBlocked(target, pk) ||
		(capKey != target && (scrub.col.droppedIDs[capKey] || scrub.col.refBlocked(capKey, pk))) {
		return WhyResult{}, NewNotVisibleError()
	}

	res := WhyResult{
		Schema: SchemaVersion, Audience: scrub.aud, GenerationID: scrub.gen.GenerationID,
		Target: target, Subject: scrub.gen.Subject, Partition: pk,
		Conflicts: []Conflict{}, Reasons: []string{},
	}
	res, ok := e.resolveWhyTarget(ctx, res, scrub, target, capKey, effLim)
	if !ok {
		return WhyResult{}, NewNotVisibleError()
	}
	return res, checkMaxBytes(res, effLim.MaxBytes, "why")
}

func (e *SelfExplainer) resolveWhyTarget(ctx context.Context, res WhyResult, scrub scrubbedGeneration, target, capKey string, effLim Limits) (WhyResult, bool) {
	if capKey != target || (scrub.capFacet != nil && func() bool { _, ok := scrub.capFacet.Entry(capKey); return ok }()) {
		if scrub.capFacet == nil {
			return res, false
		}
		entry, ok := scrub.capFacet.Entry(capKey)
		if !ok {
			return res, false
		}
		return whyCapabilityResult(res, scrub, entry), true
	}
	if c, ok := findLatestVisibleClaim(scrub.claims, target); ok && scrub.knowFacet != nil {
		cRef, err := ClaimRef(c)
		if err != nil {
			return res, false
		}
		tree, err := e.explainVisibleClaim(ctx, scrub, cRef, effLim)
		if err != nil {
			return res, false
		}
		cCopy := tree.Root.Clone()
		res.Kind, res.Claim, res.Evidence = "claim", &cCopy, &tree
		res.Summary = fmt.Sprintf("claim %s@%s: origin=%s finding=%s currency=%s coverage=%s", cCopy.ID, cCopy.Revision, cCopy.Origin, cCopy.Finding, cCopy.Currency, cCopy.Coverage)
		res.Reasons = []string{"predicate:" + cCopy.Predicate, "origin:" + string(cCopy.Origin), "finding:" + string(cCopy.Finding), "currency:" + string(cCopy.Currency)}
		res.Conflicts = filterConflictsForTarget(scrub.conflicts, target)
		return res, true
	}
	for _, ie := range scrub.intentions {
		if ie.Objective.ID == target {
			cp := ie.Clone()
			res.Kind, res.Objective = "objective", &cp
			res.Summary = fmt.Sprintf("objective %s: kind=%s owed=%v dutyStatus=%s prioritySource=%s", cp.Objective.ID, cp.Objective.Kind, cp.Owed, cp.DutyStatus, cp.Objective.PrioritySource)
			res.Reasons = []string{"reason:" + cp.Objective.Reason, "kind:" + string(cp.Objective.Kind), "origin:" + string(cp.Origin)}
			res.Conflicts = filterConflictsForTarget(scrub.conflicts, target)
			return res, true
		}
	}
	for _, h := range scrub.habits {
		if h.ID == target {
			cp := h.Clone()
			res.Kind, res.Habit = "habit", &cp
			res.Summary = fmt.Sprintf("habit %s: stage=%s", cp.ID, cp.Stage)
			res.Reasons = []string{"summary:" + cp.Summary, "stage:" + string(cp.Stage)}
			return res, true
		}
	}
	for _, re := range scrub.relEntries {
		if re.ID == target {
			cp := re.Clone()
			res.Kind, res.Relationship = "relationship", &cp
			res.Summary = fmt.Sprintf("relationship %s: counterparty=%s role=%s", cp.ID, cp.Counterparty, cp.AttributedRole)
			res.Reasons = []string{"uncertainty:" + cp.Uncertainty}
			res.Conflicts = filterConflictsForTarget(scrub.conflicts, target)
			return res, true
		}
	}
	for _, p := range scrub.prefs {
		if p.ID == target {
			cp := p.Clone()
			res.Kind, res.Preference = "preference", &cp
			res.Summary = fmt.Sprintf("preference %s: %s=%s kind=%s", cp.ID, cp.Key, cp.Value, cp.Kind)
			res.Reasons = []string{"source:" + cp.Source.ID}
			return res, true
		}
	}
	return res, false
}

func whyCapabilityResult(res WhyResult, scrub scrubbedGeneration, entry CapabilityEntry) WhyResult {
	cp := entry.Clone()
	res.Kind, res.Capability = "capability", &cp
	res.Summary = fmt.Sprintf("capability %s: availability=%s permission=%s competence=%s affordability=%s fit=%s",
		cp.Capability, cp.Reading.Availability, cp.Reading.Permission, cp.Reading.Competence, cp.Reading.Affordability, cp.Reading.Fit)
	reasons := []string{
		"availability:" + cp.Reading.Availability, "permission:" + cp.Reading.Permission,
		"competence:" + cp.Reading.Competence, "affordability:" + cp.Reading.Affordability, "fit:" + cp.Reading.Fit,
	}
	for _, lim := range cp.Limitations {
		reasons = append(reasons, fmt.Sprintf("limitation:%s:%s:%s", lim.ID, lim.Severity, lim.Reason))
	}
	for _, fb := range cp.Fallbacks {
		reasons = append(reasons, fmt.Sprintf("fallback:%s:%s", fb.ID, fb.FallbackCapability))
	}
	res.Reasons = reasons
	res.Conflicts = filterConflictsForTarget(scrub.conflicts, cp.Capability)
	return res
}

// History returns visible historical CapabilityEntry snapshots across generationIDs
// or by traversing ParentID from binding.GenerationID.
func (e *SelfExplainer) History(ctx context.Context, binding ReadingBinding, capability string, generationIDs []string, limits Limits) (CapabilityHistory, error) {
	if err := firstErr(validateID("history.capability", capability), validateIDSlice("history.generationIds", generationIDs)); err != nil {
		return CapabilityHistory{}, err
	}
	effLim, err := mergeExplainLimits(binding.Limits, limits)
	if err != nil {
		return CapabilityHistory{}, err
	}
	capKey := strings.TrimPrefix(capability, "capability.")
	maxSteps := min(effLim.MaxItems, MaxListItems)
	out := CapabilityHistory{Schema: SchemaVersion, Audience: binding.Audience, Capability: capKey, Entries: []CapabilityHistoryEntry{}}

	loaded := make(map[string]scrubbedGeneration)
	parentVis := make(map[string]bool)
	explicit := len(generationIDs) > 0
	loadGen := func(genID string, isFirstHead bool) (scrubbedGeneration, error) {
		if s, ok := loaded[genID]; ok {
			return s, nil
		}
		loadID, isHist := genID, genID != binding.GenerationID
		if isFirstHead {
			loadID, isHist = "", false
		}
		s, _, err := e.loadAndScrub(ctx, binding, loadID, effLim, isHist, false, false)
		if err != nil {
			return scrubbedGeneration{}, err
		}
		loaded[s.gen.GenerationID] = s
		if genID != "" {
			loaded[genID] = s
		}
		return s, nil
	}
	visibleParentID := func(scrub scrubbedGeneration) (string, error) {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		pid := scrub.gen.ParentID
		if pid == "" {
			return "", nil
		}
		if v, ok := parentVis[pid]; ok {
			if v {
				return pid, nil
			}
			return "", nil
		}
		pk := scrub.aud.PartitionKey()
		if scrub.col.refBlocked(pid, pk) ||
			(scrub.host.HistoricDisclosure != nil && scrub.host.HistoricDisclosure.DropAllHistoricRefs) {
			parentVis[pid] = false
			return "", nil
		}
		ps, err := loadGen(pid, false)
		if err != nil {
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			if isOrdinaryNotVisibleErr(err) {
				parentVis[pid] = false
				return "", nil
			}
			return "", err
		}
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if !samePolicyPin(scrub, ps) {
			return "", NewError(DiagPinChanged, "policy or revocation watermark changed during history", ErrConflict)
		}
		parentVis[pid] = true
		return pid, nil
	}

	appendIfVisible := func(scrub scrubbedGeneration, visParent string) bool {
		if scrub.capFacet == nil || scrub.col.droppedIDs[capKey] || scrub.col.refBlocked(capKey, scrub.aud.PartitionKey()) {
			return true
		}
		if ce, ok := scrub.capFacet.Entry(capKey); ok {
			if len(out.Entries) >= maxSteps {
				out.Truncated = true
				return false
			}
			out.Entries = append(out.Entries, CapabilityHistoryEntry{
				GenerationID: scrub.gen.GenerationID, Sequence: scrub.gen.Sequence, ParentID: visParent,
				AsOf: scrub.gen.Cut.AsOf, ConfigRef: scrub.gen.Cut.ConfigRef,
				PolicyRevision: scrub.gen.Cut.PolicyRevision, DisclosureRevision: scrub.gen.Cut.DisclosureRevision,
				Entry: ce.Clone(), Conflicts: filterConflictsForTarget(scrub.conflicts, capKey),
				Coverage: filterCoverage(scrub.col, scrub.capFacet.Coverage),
			})
		}
		return true
	}

	var first scrubbedGeneration
	hasFirst := false
	seen := make(map[string]struct{})
	for i, curID := 0, binding.GenerationID; ; i++ {
		if explicit {
			if i >= len(generationIDs) {
				break
			}
			curID = generationIDs[i]
		} else if curID == "" {
			break
		}
		if _, dup := seen[curID]; dup {
			if explicit {
				continue
			}
			break
		}
		seen[curID] = struct{}{}
		if !explicit && len(seen) > MaxListItems {
			out.Truncated = true
			break
		}
		scrub, err := loadGen(curID, !explicit && i == 0)
		if err != nil {
			if !explicit && i > 0 && ctx.Err() == nil && isOrdinaryNotVisibleErr(err) {
				break
			}
			return CapabilityHistory{}, err
		}
		if hasFirst && !samePolicyPin(first, scrub) {
			return CapabilityHistory{}, NewError(DiagPinChanged, "policy or revocation watermark changed during history", ErrConflict)
		}
		first, hasFirst = scrub, true
		visParent, err := visibleParentID(scrub)
		if err != nil {
			return CapabilityHistory{}, err
		}
		if !appendIfVisible(scrub, visParent) {
			break
		}
		if !explicit {
			curID = visParent
		}
	}
	if len(out.Entries) == 0 {
		return CapabilityHistory{}, NewNotVisibleError()
	}
	return out, checkMaxBytes(out, effLim.MaxBytes, "history")
}

// Coverage reports source and facet coverage including typed unavailable
// coverage whenever the development reader is disabled or unwired.
func (e *SelfExplainer) Coverage(ctx context.Context, binding ReadingBinding, generationID string, limits Limits) (CoverageResult, error) {
	if err := validateOptionalID("coverage.generationId", generationID); err != nil {
		return CoverageResult{}, err
	}
	isHist := generationID != "" && generationID != binding.GenerationID
	scrub, effLim, err := e.loadAndScrub(ctx, binding, generationID, limits, isHist, false, true)
	if err != nil {
		return CoverageResult{}, err
	}
	genCov := filterCoverage(scrub.col, scrub.gen.Coverage)
	perFacet := make(map[FacetKind][]SourceCoverage, FacetCount)
	var unavail []SourceCoverage
	addCov := func(kind FacetKind, xs []SourceCoverage) {
		filt := filterCoverage(scrub.col, xs)
		perFacet[kind] = filt
		for _, c := range filt {
			if c.Status != CoverageComplete {
				unavail = append(unavail, c)
			}
		}
	}
	if scrub.idFacet != nil {
		addCov(FacetIdentity, []SourceCoverage{{SourceID: string(FacetIdentity), Facet: FacetIdentity, Required: true, Status: scrub.idFacet.Coverage}})
	}
	if scrub.knowFacet != nil {
		addCov(FacetKnowledge, scrub.knowFacet.Coverage)
	}
	if scrub.intentRaw != nil {
		addCov(FacetIntentions, scrub.intentRaw.Coverage)
	}
	if scrub.capFacet != nil {
		addCov(FacetCapabilities, scrub.capFacet.Coverage)
	}
	if scrub.relFacet != nil {
		addCov(FacetRelationships, []SourceCoverage{{SourceID: string(FacetRelationships), Facet: FacetRelationships, Status: scrub.relFacet.Coverage}})
	}
	if scrub.hasOp {
		addCov(FacetOperations, scrub.opFacet.Coverage)
	} else {
		addCov(FacetOperations, []SourceCoverage{{SourceID: string(FacetOperations), Facet: FacetOperations, Status: CoverageUnavailable, Reason: "operations facet unavailable", Diagnostic: DiagUnavailable}})
	}
	addCov(FacetDevelopment, []SourceCoverage{scrub.devCov})
	for _, c := range genCov {
		if c.Status != CoverageComplete {
			unavail = append(unavail, c)
		}
	}
	out := CoverageResult{
		Schema: SchemaVersion, Audience: scrub.aud, GenerationID: scrub.gen.GenerationID,
		GenerationCoverage: genCov, FacetCoverage: perFacet, Unavailable: dedupSortedCoverage(unavail),
	}
	return out, checkMaxBytes(out, effLim.MaxBytes, "coverage")
}

// Conflicts returns all visible structural/evidential conflicts and disputed claims.
func (e *SelfExplainer) Conflicts(ctx context.Context, binding ReadingBinding, generationID string, limits Limits) (ConflictResult, error) {
	if err := validateOptionalID("conflicts.generationId", generationID); err != nil {
		return ConflictResult{}, err
	}
	isHist := generationID != "" && generationID != binding.GenerationID
	scrub, effLim, err := e.loadAndScrub(ctx, binding, generationID, limits, isHist, false, false)
	if err != nil {
		return ConflictResult{}, err
	}
	disputed := make([]Claim, 0)
	for _, c := range scrub.claims {
		if c.Finding == FindingDisputed || c.Coverage == CoverageConflict {
			disputed = append(disputed, c.Clone())
		}
	}
	out := ConflictResult{
		Schema: SchemaVersion, Audience: scrub.aud, GenerationID: scrub.gen.GenerationID,
		Conflicts: cloneSlice(scrub.conflicts), DisputedClaims: disputed,
		Coverage: filterCoverage(scrub.col, scrub.gen.Coverage),
	}
	return out, checkMaxBytes(out, effLim.MaxBytes, "conflicts")
}

// Development returns verified development entries when enabled and wired, or
// a typed CoverageUnavailable status reason without fabricating entries.
func (e *SelfExplainer) Development(ctx context.Context, binding ReadingBinding, limits Limits) (DevelopmentResult, error) {
	scrub, _, err := e.loadAndScrub(ctx, binding, "", limits, false, false, true)
	if err != nil {
		return DevelopmentResult{}, err
	}
	return DevelopmentResult{
		Schema: SchemaVersion, Audience: scrub.aud,
		Coverage: scrub.devCov, Entries: nonNilSlice(scrub.devEntries),
	}, nil
}

// Questions returns audience-scoped reflection questions whose dependencies remain visible.
func (e *SelfExplainer) Questions(ctx context.Context, binding ReadingBinding, limits Limits) (QuestionResult, error) {
	scrub, effLim, err := e.loadAndScrub(ctx, binding, "", limits, false, false, false)
	if err != nil {
		return QuestionResult{}, err
	}
	return QuestionResult{
		Schema: SchemaVersion, Audience: scrub.aud,
		Questions: filterVisibleQuestions(e.questions, scrub, effLim.MaxItems),
	}, nil
}

func (e *SelfExplainer) loadAndScrub(
	ctx context.Context, binding ReadingBinding, genID string, limits Limits,
	isHistorical, requireLedger, includeDev bool,
) (scrubbedGeneration, Limits, error) {
	var zero scrubbedGeneration
	if e == nil || e.reader == nil {
		return zero, Limits{}, NewError(DiagUnavailable, "explainer reader unavailable", ErrUnavailable)
	}
	r := e.reader
	r.mu.Lock()
	closed := r.closed
	r.mu.Unlock()
	if closed || r.cfg.Generations == nil {
		return zero, Limits{}, NewError(DiagUnavailable, "reader closed", ErrUnavailable)
	}
	if err := binding.Validate(); err != nil {
		return zero, Limits{}, err
	}
	if err := binding.Audience.ValidateForProfile(binding.Profile); err != nil {
		return zero, Limits{}, NewNotVisibleError()
	}
	effLim, err := mergeExplainLimits(binding.Limits, limits)
	if err != nil {
		return zero, Limits{}, err
	}
	if r.cfg.AdmissionGuard == nil && (!isHistorical || r.cfg.hasMutableLiveInputs()) {
		return zero, Limits{}, NewError(DiagOutcomeUncertain, "admission guard required for mutable live sources", ErrOutcomeUncertain)
	}
	if binding.ValidUntil.IsZero() || r.now().After(binding.ValidUntil.UTC()) {
		return zero, Limits{}, NewError(DiagPinChanged, "reading binding expired", ErrConflict)
	}

	aud := binding.Audience
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	var (
		host       HostState
		ledger     LiveLedgerSnapshot
		isolated   bool
		recs       []RevocationRecord
		revWM      string
		denied     []string
		gen        Generation
		facets     map[FacetKind]FacetPayload
		admitVer   uint64
		hasVer     bool
		guardedRan bool
	)
	guardErr := r.withAdmissionGuard(ctx, aud, func() error {
		guardedRan = true
		if r.cfg.AdmissionVersion != nil {
			v, err := r.cfg.AdmissionVersion(ctx, aud)
			if err != nil {
				return NewError(DiagOutcomeUncertain, fmt.Sprintf("admission version error: %v", err), ErrOutcomeUncertain)
			}
			admitVer, hasVer = v, true
		}
		if r.cfg.Authorizer != nil {
			if err := r.cfg.Authorizer.AuthorizeRead(ctx, aud, binding.Profile, binding.PolicyRevision); err != nil {
				if isUncertainOutcomeErr(err) {
					return err
				}
				return NewNotVisibleError()
			}
		}
		if uncertain, err := r.checkRevocationUncertain(ctx, aud); err != nil || uncertain {
			return NewError(DiagOutcomeUncertain, "revocation state uncertain", ErrOutcomeUncertain)
		}
		var err error
		host, ledger, isolated, err = r.resolveLiveInputs(ctx, ReadRequest{Binding: binding}, false)
		if err != nil {
			return err
		}
		if err := validateExplainerHostState(host, binding); err != nil {
			return err
		}
		if requireLedger || r.cfg.LiveLedger != nil {
			if err := validateExplainerLedger(isolated, ledger, binding, host, r.cfg.LiveHostState != nil); err != nil {
				return err
			}
		}
		var hasRevStore bool
		recs, revWM, hasRevStore, err = r.loadRevocations(ctx, subj, pk)
		if err != nil {
			return NewError(DiagOutcomeUncertain, "revocation load uncertain", errors.Join(ErrOutcomeUncertain, err))
		}
		if !hasRevStore {
			revWM = host.RevocationWatermark
		}
		if binding.RevocationWatermark != revWM || host.RevocationWatermark != revWM {
			return NewError(DiagPinChanged, fmt.Sprintf("revocation watermark %q != binding %q", revWM, binding.RevocationWatermark), ErrRevoked)
		}
		if host.HistoricDisclosure != nil {
			denied = sortedUniqueStrings(host.HistoricDisclosure.DeniedRefs)
		}
		loadID := ""
		if isHistorical || genID != "" {
			loadID = genID
		}
		gen, err = r.loadGeneration(ctx, binding, loadID, true)
		if err != nil {
			if errors.Is(err, ErrRevoked) {
				return NewNotVisibleError()
			}
			return err
		}
		if !gen.Subject.Equal(subj) || gen.Partition != pk {
			return NewNotVisibleError()
		}
		if refBlockedInScope(subj, pk, gen.GenerationID, pk, recs, denied) || checkGenerationRevocations(gen, recs) != nil {
			return NewNotVisibleError()
		}
		if !isHistorical {
			if gen.GenerationID != binding.GenerationID || gen.Cut.MemoryPin != binding.MemoryPin ||
				gen.Cut.PolicyRevision != binding.PolicyRevision || gen.Cut.DisclosureRevision != binding.DisclosureRevision {
				return NewError(DiagPinChanged, "generation pin mismatch", ErrConflict)
			}
			if hasRevStore && gen.Cut.RevocationWatermark != revWM {
				return NewNotVisibleError()
			}
		}
		if err := validateHistoricDisclosure(binding, gen, host, revWM, isHistorical); err != nil {
			return err
		}
		facets, err = r.loadAllFacets(ctx, gen, effLim, recs)
		if err != nil {
			if errors.Is(err, ErrRevoked) {
				return NewNotVisibleError()
			}
			return err
		}
		if hasVer && r.cfg.AdmissionVersion != nil {
			v2, err := r.cfg.AdmissionVersion(ctx, aud)
			if err != nil {
				return NewError(DiagOutcomeUncertain, fmt.Sprintf("admission version recheck error: %v", err), ErrOutcomeUncertain)
			}
			if v2 != admitVer {
				return NewError(DiagPinChanged, "concurrent admission version mutation", ErrRevoked)
			}
		}
		return nil
	})
	if guardErr != nil {
		return zero, Limits{}, guardErr
	}
	if err := ctx.Err(); err != nil {
		return zero, Limits{}, err
	}
	if !guardedRan {
		return zero, Limits{}, NewError(DiagUnavailable, "admission guard did not invoke check", ErrUnavailable)
	}

	col := &itemCollector{
		profile: string(binding.Profile), subject: subj, partKey: pk,
		revs: recs, denied: denied, droppedIDs: make(map[string]bool),
	}

	idFacet, opPtr, knowFacet, capFacet, intentFacet, relFacet, err := decodeExplainerFacets(facets, subj, pk, aud)
	if err != nil {
		return zero, Limits{}, err
	}
	var opFacet OperationalFacet
	if opPtr != nil {
		opFacet = *opPtr
	}

	for {
		before := len(col.droppedIDs)
		e.markBlockedLabels(col, knowFacet)
		collectDroppedIDs(col, aud, idFacet, opFacet, knowFacet, capFacet, intentFacet, relFacet)
		if idFacet != nil {
			for _, h := range idFacet.DevelopedHabits {
				if col.droppedIDs[h.ID] {
					continue
				}
				if (len(h.EvidenceRefs) > 0 && len(col.filterVisibleRefs(h.EvidenceRefs)) == 0) ||
					(h.AdoptionRef != nil && col.refBlocked(h.AdoptionRef.ID, h.AdoptionRef.ScopeRef)) {
					col.markDropped(h.ID)
				}
			}
		}
		if len(col.droppedIDs) == before {
			break
		}
	}

	var scrubCap *CapabilityFacet
	if capFacet != nil {
		sc, _, _, _ := scrubCapabilityFacet(col, aud, *capFacet)
		for i := range sc.Entries {
			sc.Entries[i].Reading.Permission = PermissionRecheckRequired
		}
		scrubCap = &sc
	}
	rawVisClaims, _, _ := filterVisibleClaims(col, knowFacet, "")
	visClaims := make([]Claim, 0, len(rawVisClaims))
	for _, c := range rawVisClaims {
		visClaims = append(visClaims, scrubClaim(col, c))
	}
	var visIntents []IntentionEntry
	if intentFacet != nil {
		for _, ie := range intentFacet.Objectives {
			if scrubbed, ok := scrubIntentionEntry(col, aud, ie); ok {
				visIntents = append(visIntents, scrubbed)
			}
		}
	}
	var visHabits []HabitEntry
	if idFacet != nil {
		for _, h := range idFacet.DevelopedHabits {
			if h.ScopeRef != pk || col.droppedIDs[h.ID] || col.refBlocked(h.ID, pk) {
				continue
			}
			hc := h.Clone()
			hc.EvidenceRefs = nonNilSlice(col.filterVisibleRefs(hc.EvidenceRefs))
			visHabits = append(visHabits, hc)
		}
	}
	visRels, visPrefs := scrubRelationships(col, pk, relFacet)
	if opPtr != nil {
		opFacet = scrubOperationalFacet(col, pk, *opPtr)
	}
	var devCov SourceCoverage
	var devEntries []DevelopmentEntry
	if includeDev {
		devEntries, devCov = e.readVisibleDevelopment(ctx, col, aud, effLim)
	}

	return scrubbedGeneration{
		gen: gen, aud: aud, host: host, ledger: ledger,
		revs: recs, revWM: revWM, denied: denied, col: col,
		idFacet: idFacet, knowFacet: knowFacet, capFacet: scrubCap,
		intentRaw: intentFacet, relFacet: relFacet, opFacet: opFacet, hasOp: opPtr != nil,
		claims: visClaims, intentions: visIntents, habits: visHabits,
		relEntries: visRels, prefs: visPrefs,
		conflicts:  collectVisibleConflicts(col, gen, knowFacet, capFacet, relFacet),
		devCov:     devCov,
		devEntries: devEntries,
	}, effLim, nil
}

func decodeExplainerFacets(facets map[FacetKind]FacetPayload, subj Subject, pk string, aud Audience) (
	*IdentityFacet, *OperationalFacet, *KnowledgeFacet, *CapabilityFacet, *IntentionFacet, *RelationshipFacet, error,
) {
	id, e1 := decodeScopedFacet(facets, FacetIdentity, func(f IdentityFacet) bool { return f.Subject.Equal(subj) && f.Partition == pk && f.Audience.Equal(aud) })
	op, e2 := decodeScopedFacet(facets, FacetOperations, func(f OperationalFacet) bool { return f.Subject.Equal(subj) && f.Partition == pk })
	kn, e3 := decodeScopedFacet(facets, FacetKnowledge, func(f KnowledgeFacet) bool { return f.Subject.Equal(subj) && f.Partition == pk })
	cp, e4 := decodeScopedFacet(facets, FacetCapabilities, func(f CapabilityFacet) bool { return f.Subject.Equal(subj) && f.Partition == pk })
	in, e5 := decodeScopedFacet(facets, FacetIntentions, func(f IntentionFacet) bool { return f.Subject.Equal(subj) && f.Partition == pk })
	rl, e6 := decodeScopedFacet(facets, FacetRelationships, func(f RelationshipFacet) bool {
		return f.Subject.Equal(subj) && f.Partition == pk && f.Audience.Equal(aud)
	})
	return id, op, kn, cp, in, rl, firstErr(e1, e2, e3, e4, e5, e6)
}

func isOrdinaryNotVisibleErr(err error) bool {
	var se *SuiError
	return errors.As(err, &se) && se.Code == DiagUnavailable && se.Message == "unavailable" && errors.Is(se.Cause, ErrUnavailable)
}

func samePolicyPin(a, b scrubbedGeneration) bool {
	return a.revWM == b.revWM && a.host.DisclosureRevision == b.host.DisclosureRevision && a.host.PolicyRevision == b.host.PolicyRevision
}

func (e *SelfExplainer) markBlockedLabels(col *itemCollector, know *KnowledgeFacet) {
	pk, subj := col.partKey, col.subject
	scopedLabelRevForID := func(id string, lbls []string) bool {
		if labelsBlocked(subj, pk, id, lbls, col.revs, col.denied) {
			return true
		}
		if len(lbls) > 0 || id == "" {
			return false
		}
		// Fail closed if a narrow (RecordID + LabelRef) revocation targets this
		// specific ID and label metadata is absent.
		return slices.ContainsFunc(col.revs, func(rec RevocationRecord) bool {
			return rec.Subject.Equal(subj) && (rec.Partition == "" || rec.Partition == pk) &&
				rec.RecordID == id && rec.LabelRef != ""
		})
	}
	if know != nil {
		for _, c := range know.Claims {
			if cRef, err := ClaimRef(c); err == nil && scopedLabelRevForID(c.ID, e.claimLabels[cRef]) {
				col.markDropped(c.ID)
			}
			for _, refs := range [][]Ref{c.Supporting, c.Contrary, c.DependsOn} {
				for _, er := range refs {
					if scopedLabelRevForID(er.ID, e.evidenceLabels[er]) {
						col.markDropped(er.ID)
					}
				}
			}
		}
	}
	for er, ev := range e.evidenceByRef {
		if ev.ScopeRef != pk {
			if er.ScopeRef == pk {
				col.markDropped(er.ID)
			}
			continue
		}
		if col.sourceBlocked(ev.Owner) ||
			(ev.MethodRef != nil && col.refBlocked(ev.MethodRef.ID, ev.MethodRef.ScopeRef)) ||
			(ev.CorrectionHead != nil && col.refBlocked(ev.CorrectionHead.ID, ev.CorrectionHead.ScopeRef)) ||
			scopedLabelRevForID(ev.RecordID, ev.LabelRefs) ||
			scopedLabelRevForID(er.ID, e.evidenceLabels[er]) {
			col.markDropped(ev.RecordID)
			col.markDropped(er.ID)
		}
	}
}

func labelsBlocked(subj Subject, pk, id string, lbls []string, revs []RevocationRecord, denied []string) bool {
	if len(lbls) == 0 {
		return false
	}
	if entryRevoked(subj, pk, "", id, lbls, revs) {
		return true
	}
	for _, l := range lbls {
		if slices.Contains(denied, l) {
			return true
		}
	}
	return false
}

func validateExplainerHostState(host HostState, binding ReadingBinding) error {
	subj := binding.Audience.SubjectID()
	if !host.Subject.Equal(subj) || !host.Incarnation.Subject.Equal(subj) || externalSourcesCrossAudience(host.ExternalSources, binding.Audience) {
		return NewNotVisibleError()
	}
	if err := host.Validate(); err != nil {
		return err
	}
	if host.Quarantined {
		return NewError(DiagOutcomeUncertain, "host quarantined", ErrQuarantined)
	}
	if host.PolicyRevision != "" && host.PolicyRevision != binding.PolicyRevision {
		return NewError(DiagPinChanged, "host policyRevision differs from binding", ErrConflict)
	}
	if host.DisclosureRevision != "" && host.DisclosureRevision != binding.DisclosureRevision {
		return NewError(DiagPinChanged, "host disclosureRevision differs from binding", ErrConflict)
	}
	if host.RevocationWatermark != "" && binding.RevocationWatermark != "" && host.RevocationWatermark != binding.RevocationWatermark {
		return NewError(DiagPinChanged, "host revocationWatermark differs from binding", ErrRevoked)
	}
	if host.HostStateRevision != "" && binding.HostStateRevision != "" && host.HostStateRevision != binding.HostStateRevision {
		return NewError(DiagPinChanged, "host hostStateRevision differs from binding", ErrConflict)
	}
	if binding.CurrentConfigRef.ID != "" && host.ConfigRef.ID != "" && !binding.CurrentConfigRef.Equal(host.ConfigRef) {
		return NewError(DiagPinChanged, "host configRef differs from binding", ErrConflict)
	}
	return nil
}

func validateExplainerLedger(iso bool, ledger LiveLedgerSnapshot, binding ReadingBinding, host HostState, hasHost bool) error {
	if !iso || !ledger.Audience.Equal(binding.Audience) || checkLedgerNestedIsolation(ledger) != nil {
		return NewNotVisibleError()
	}
	if err := ledger.Validate(); err != nil {
		return err
	}
	if ledger.Checkpoint != binding.LedgerCheckpoint {
		return NewError(DiagPinChanged, "ledger checkpoint differs from binding", ErrConflict)
	}
	if (binding.HostStateRevision != "" && ledger.HostStateRevision != binding.HostStateRevision) ||
		(hasHost && host.HostStateRevision != "" && ledger.HostStateRevision != host.HostStateRevision) {
		return NewError(DiagPinChanged, "ledger hostStateRevision differs from binding", ErrConflict)
	}
	return nil
}

func validateHistoricDisclosure(binding ReadingBinding, gen Generation, host HostState, revWM string, isHistorical bool) error {
	discDiffers := gen.Cut.DisclosureRevision != binding.DisclosureRevision
	if host.HistoricDisclosure == nil {
		if discDiffers {
			return NewNotVisibleError()
		}
		return nil
	}
	hd := host.HistoricDisclosure
	if hd.ValidatedForDisclosureRevision != binding.DisclosureRevision || (revWM != "" && hd.ValidatedForRevocationWatermark != revWM) {
		return NewNotVisibleError()
	}
	if hd.DropAllHistoricRefs && (isHistorical || discDiffers) {
		return NewNotVisibleError()
	}
	return nil
}

func mergeExplainLimits(base, override Limits) (Limits, error) {
	if err := base.Validate(); err != nil {
		return Limits{}, err
	}
	if override == (Limits{}) {
		return base, nil
	}
	return stricterLimits(base, override)
}

func checkMaxBytes(v any, maxBytes int, label string) error {
	raw, err := CanonicalJSON(v)
	if err != nil {
		return err
	}
	if maxBytes > 0 && len(raw) > maxBytes {
		return NewError(DiagBudgetExceeded, fmt.Sprintf("%s size %d exceeds maxBytes %d", label, len(raw), maxBytes), ErrInvalid)
	}
	return nil
}

func scrubClaim(col *itemCollector, c Claim) Claim {
	cp := c.Clone()
	cp.Supporting = nonNilSlice(col.filterVisibleRefs(cp.Supporting))
	cp.Contrary = nonNilSlice(col.filterVisibleRefs(cp.Contrary))
	cp.DependsOn = nonNilSlice(col.filterVisibleRefs(cp.DependsOn))
	if cp.Supersedes != nil && col.refBlocked(cp.Supersedes.ID, cp.Supersedes.ScopeRef) {
		cp.Supersedes = nil
	}
	if cp.MethodRef != nil && col.refBlocked(cp.MethodRef.ID, cp.MethodRef.ScopeRef) {
		cp.MethodRef = nil
	}
	return cp
}

func evidenceVisible(col *itemCollector, pk string, ev EvidenceRef) bool {
	if ev.ScopeRef != pk || col.sourceBlocked(ev.Owner) || col.refBlocked(ev.RecordID, pk) {
		return false
	}
	return (ev.MethodRef == nil || !col.refBlocked(ev.MethodRef.ID, ev.MethodRef.ScopeRef)) &&
		(ev.CorrectionHead == nil || !col.refBlocked(ev.CorrectionHead.ID, ev.CorrectionHead.ScopeRef)) &&
		!labelsBlocked(col.subject, pk, ev.RecordID, ev.LabelRefs, col.revs, col.denied)
}

func scrubEvidenceTree(col *itemCollector, pk string, t EvidenceTree) EvidenceTree {
	t.Root = scrubClaim(col, t.Root)
	keepEv := func(xs []EvidenceRef) []EvidenceRef {
		return nonNilSlice(slices.DeleteFunc(cloneSlice(xs), func(ev EvidenceRef) bool { return !evidenceVisible(col, pk, ev) }))
	}
	t.Supporting, t.Contrary = keepEv(t.Supporting), keepEv(t.Contrary)
	kids := make([]EvidenceTree, 0, len(t.Children))
	for _, ch := range t.Children {
		if !col.refBlocked(ch.Root.ID, ch.Root.ScopeRef) {
			kids = append(kids, scrubEvidenceTree(col, pk, ch))
		}
	}
	t.Children = kids
	return t
}

func filterLabelsForScope(col *itemCollector, pk string, in map[Ref][]string) map[Ref][]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[Ref][]string, len(in))
	for r, lbls := range in {
		if (r.ScopeRef == "" || r.ScopeRef == pk) && !col.refBlocked(r.ID, pk) {
			out[r] = slices.Clone(lbls)
		}
	}
	return out
}

func (e *SelfExplainer) explainVisibleClaim(ctx context.Context, scrub scrubbedGeneration, target Ref, effLim Limits) (EvidenceTree, error) {
	pk := scrub.aud.PartitionKey()
	if scrub.col.droppedIDs[target.ID] || scrub.col.refBlocked(target.ID, pk) {
		return EvidenceTree{}, NewNotVisibleError()
	}
	kf := scrub.knowFacet.Clone()
	kf.Claims = cloneSlice(scrub.claims)

	scrubByKey := make(map[claimRevKey]Ref, len(scrub.claims))
	for _, sc := range scrub.claims {
		if sr, err := ClaimRef(sc); err == nil {
			scrubByKey[claimRevKey{id: sc.ID, revision: sc.Revision}] = sr
		}
	}
	rawToScrub := make(map[Ref]Ref, len(scrub.claims))
	cLabels := filterLabelsForScope(scrub.col, pk, e.claimLabels)
	for _, rc := range scrub.knowFacet.Claims {
		sr, ok := scrubByKey[claimRevKey{id: rc.ID, revision: rc.Revision}]
		if !ok {
			continue
		}
		rr, err := ClaimRef(rc)
		if err != nil {
			continue
		}
		rawToScrub[rr] = sr
		if len(e.claimLabels[rr]) > 0 {
			if cLabels == nil {
				cLabels = make(map[Ref][]string)
			}
			cLabels[sr] = slices.Clone(e.claimLabels[rr])
		}
	}
	if sr, ok := rawToScrub[target]; ok {
		target = sr
	}

	edges := make([]ClaimEdge, 0, len(kf.Edges))
	for _, ed := range kf.Edges {
		if scrub.col.refBlocked(ed.From.ID, ed.From.ScopeRef) || scrub.col.refBlocked(ed.To.ID, ed.To.ScopeRef) {
			continue
		}
		if sr, ok := rawToScrub[ed.From]; ok {
			ed.From = sr
		}
		if sr, ok := rawToScrub[ed.To]; ok {
			ed.To = sr
		}
		edges = append(edges, ed)
	}
	kf.Edges = edges
	kf.Conflicts = []Conflict{}
	tree, err := ExplainClaim(ctx, ExplainClaimRequest{
		Subject: scrub.aud.SubjectID(), ScopeRef: pk, Facet: kf,
		Evidence:       e.filteredEvidenceForScope(scrub.col, pk),
		ClaimLabels:    cLabels,
		EvidenceLabels: filterLabelsForScope(scrub.col, pk, e.evidenceLabels),
		Target:         target, Limits: effLim, Revocations: buildExplainRevocationSet(scrub.aud.SubjectID(), pk, scrub.revs, scrub.denied, scrub.col.droppedIDs),
	})
	if err != nil || !claimInSlice(scrub.claims, tree.Root.ID, tree.Root.Revision) {
		return EvidenceTree{}, NewNotVisibleError()
	}
	return scrubEvidenceTree(scrub.col, pk, tree), nil
}

func buildExplainRevocationSet(subj Subject, pk string, recs []RevocationRecord, denied []string, dropped map[string]bool) RevocationSet {
	ids := make([]string, 0, len(recs)+len(denied)+len(dropped))
	var lbls []string
	for _, r := range recs {
		if !r.Subject.Equal(subj) || (r.Partition != "" && r.Partition != pk) {
			continue
		}
		switch {
		case r.RecordID == "" && r.LabelRef == "":
			if r.SourceID != "" {
				ids = append(ids, r.SourceID)
			}
		case r.RecordID != "" && r.LabelRef == "":
			ids = append(ids, r.RecordID)
		case r.RecordID == "" && r.LabelRef != "":
			lbls = append(lbls, r.LabelRef)
		}
	}
	ids = append(ids, denied...)
	for id, ok := range dropped {
		if ok && id != "" {
			ids = append(ids, id)
		}
	}
	ids = sortedUniqueStrings(ids)
	return RevocationSet{ClaimIDs: slices.Clone(ids), RecordIDs: ids, Labels: sortedUniqueStrings(lbls)}
}

func (e *SelfExplainer) filteredEvidenceForScope(col *itemCollector, pk string) map[Ref]EvidenceRef {
	if len(e.evidenceByRef) == 0 {
		return nil
	}
	out := make(map[Ref]EvidenceRef, len(e.evidenceByRef))
	for r, ev := range e.evidenceByRef {
		if r.ScopeRef != pk || col.refBlocked(r.ID, pk) || !evidenceVisible(col, pk, ev) {
			continue
		}
		out[r] = ev.Clone()
	}
	return out
}

func scrubRelationships(col *itemCollector, pk string, relFacet *RelationshipFacet) ([]RelationshipEntry, []Preference) {
	if relFacet == nil {
		return nil, nil
	}
	var entries []RelationshipEntry
	for _, re := range relFacet.Entries {
		if re.ScopeRef != pk || col.droppedIDs[re.ID] || col.refBlocked(re.ID, pk) || col.refBlocked(re.Counterparty, "") ||
			labelsBlocked(col.subject, pk, re.ID, re.DisclosureLabels, col.revs, col.denied) {
			continue
		}
		cp := re.Clone()
		cp.InteractionRefs = nonNilSlice(col.filterVisibleRefs(cp.InteractionRefs))
		cp.Preferences = make([]Preference, 0, len(re.Preferences))
		for _, p := range re.Preferences {
			if p.ScopeRef == pk && !col.droppedIDs[p.ID] && col.prefVisible(p) {
				cp.Preferences = append(cp.Preferences, p.Clone())
			}
		}
		entries = append(entries, cp)
	}
	var prefs []Preference
	for _, p := range relFacet.EffectivePreferences {
		if p.ScopeRef == pk && !col.droppedIDs[p.ID] && col.prefVisible(p) {
			prefs = append(prefs, p.Clone())
		}
	}
	return entries, prefs
}

func scrubOperationalFacet(col *itemCollector, pk string, f OperationalFacet) OperationalFacet {
	cp := f.Clone()
	cp.Coverage = filterCoverage(col, cp.Coverage)
	cp.Snapshot.SourceHealth = filterCoverage(col, cp.Snapshot.SourceHealth)
	keepID := func(id string) bool { return !col.droppedIDs[id] && !col.refBlocked(id, pk) }
	cp.Snapshot.UnresolvedRefs = nonNilSlice(slices.DeleteFunc(cp.Snapshot.UnresolvedRefs, func(id string) bool { return !keepID(id) }))
	cp.StaleEvidenceRefs = nonNilSlice(slices.DeleteFunc(cp.StaleEvidenceRefs, func(id string) bool { return !keepID(id) }))
	cp.PendingDecisions = nonNilSlice(slices.DeleteFunc(cp.PendingDecisions, func(id string) bool { return !keepID(id) }))
	cp.Metrics = nonNilSlice(slices.DeleteFunc(cp.Metrics, func(m ObservedMetric) bool { return !keepID(m.Key) }))
	return cp
}

func filterCoverage(col *itemCollector, cov []SourceCoverage) []SourceCoverage {
	out := make([]SourceCoverage, 0, len(cov))
	for _, c := range cov {
		if c.Status != CoverageRevoked && !col.sourceBlocked(c.SourceID) {
			out = append(out, c)
		}
	}
	return dedupSortedCoverage(out)
}

func collectVisibleConflicts(col *itemCollector, gen Generation, know *KnowledgeFacet, capFacet *CapabilityFacet, rel *RelationshipFacet) []Conflict {
	pk := col.partKey
	type cfKey struct {
		id    string
		facet FacetKind
		kind  string
	}
	seen := make(map[cfKey]struct{})
	var all []Conflict
	add := func(defaultFacet FacetKind, xs []Conflict) {
		for _, cf := range xs {
			if col.sourceBlocked(cf.SourceID) || col.droppedIDs[cf.ID] || col.refBlocked(cf.ID, pk) {
				continue
			}
			cp := cf.Clone()
			if cp.Facet == "" {
				cp.Facet = defaultFacet
			}
			k := cfKey{id: cp.ID, facet: cp.Facet, kind: cp.Kind}
			if _, dup := seen[k]; dup {
				continue
			}
			if len(cf.Refs) > 0 {
				cp.Refs = nonNilSlice(col.filterVisibleRefs(cf.Refs))
				if len(cp.Refs) == 0 {
					continue
				}
			} else {
				cp.Refs = []Ref{}
			}
			seen[k] = struct{}{}
			all = append(all, cp)
		}
	}
	add(FacetOperations, gen.Conflicts)
	if know != nil {
		add(FacetKnowledge, know.Conflicts)
	}
	if capFacet != nil {
		add(FacetCapabilities, capFacet.Conflicts)
	}
	if rel != nil {
		add(FacetRelationships, rel.Conflicts)
	}
	sortConflictsDeterministic(all)
	return nonNilSlice(all)
}

func (e *SelfExplainer) readVisibleDevelopment(ctx context.Context, col *itemCollector, aud Audience, limits Limits) ([]DevelopmentEntry, SourceCoverage) {
	if !e.reader.cfg.Flags.DevelopmentReader {
		return nil, SourceCoverage{SourceID: string(FacetDevelopment), Facet: FacetDevelopment, Status: CoverageUnavailable, Reason: "development reader disabled", Diagnostic: DiagUnavailable}
	}
	if e.devReader == nil {
		return nil, SourceCoverage{SourceID: string(FacetDevelopment), Facet: FacetDevelopment, Status: CoverageUnavailable, Reason: "development facet unwired", Diagnostic: DiagUnavailable}
	}
	entries, cov, err := e.devReader.ReadDevelopment(ctx, aud, limits)
	if err != nil {
		return nil, SourceCoverage{SourceID: string(FacetDevelopment), Facet: FacetDevelopment, Status: CoverageUnavailable, Reason: "development source unavailable", Diagnostic: DiagUnavailable}
	}
	if cov.SourceID == "" {
		cov.SourceID = string(FacetDevelopment)
	}
	if cov.Facet == "" {
		cov.Facet = FacetDevelopment
	}
	if cov.Status == "" {
		cov.Status = CoverageComplete
	}
	if cov.Status == CoverageRevoked || col.sourceBlocked(cov.SourceID) {
		return nil, SourceCoverage{SourceID: string(FacetDevelopment), Facet: FacetDevelopment, Status: CoverageUnavailable, Reason: "development source unavailable", Diagnostic: DiagUnavailable}
	}
	pk := aud.PartitionKey()
	var kept []DevelopmentEntry
	for _, de := range entries {
		if de.Validate() != nil || col.droppedIDs[de.ID] || col.refBlocked(de.ID, pk) {
			continue
		}
		if devEntryBlocked(col, pk, de) {
			continue
		}
		kept = append(kept, de.Clone())
	}
	return kept, cov
}

func diffScrubbedStates(left, right scrubbedGeneration) ([]DiffEntry, error) {
	leftItems, err := visibleDiffMap(left)
	if err != nil {
		return nil, err
	}
	rightItems, err := visibleDiffMap(right)
	if err != nil {
		return nil, err
	}
	keys := slices.SortedFunc(maps.Keys(func() map[diffMapKey]struct{} {
		m := make(map[diffMapKey]struct{}, len(leftItems)+len(rightItems))
		for k := range leftItems {
			m[k] = struct{}{}
		}
		for k := range rightItems {
			m[k] = struct{}{}
		}
		return m
	}()), func(a, b diffMapKey) int {
		if a.facet != b.facet {
			return strings.Compare(string(a.facet), string(b.facet))
		}
		return strings.Compare(a.path, b.path)
	})
	var entries []DiffEntry
	for _, k := range keys {
		lb, lOK := leftItems[k]
		rb, rOK := rightItems[k]
		switch {
		case !lOK && rOK:
			entries = append(entries, DiffEntry{Path: k.path, Facet: k.facet, Op: "add", After: rb})
		case lOK && !rOK:
			entries = append(entries, DiffEntry{Path: k.path, Facet: k.facet, Op: "remove", Before: lb})
		case lOK && rOK && !bytes.Equal(lb, rb):
			entries = append(entries, DiffEntry{Path: k.path, Facet: k.facet, Op: "replace", Before: lb, After: rb})
		}
	}
	return nonNilSlice(entries), nil
}

func visibleDiffMap(s scrubbedGeneration) (map[diffMapKey]json.RawMessage, error) {
	out := make(map[diffMapKey]json.RawMessage)
	var putErr error
	put := func(facet FacetKind, path string, v any) {
		if putErr != nil {
			return
		}
		raw, err := CanonicalJSON(v)
		if err != nil {
			putErr = err
			return
		}
		out[diffMapKey{facet: facet, path: path}] = raw
	}
	if s.idFacet != nil {
		pk := s.aud.PartitionKey()
		put(FacetIdentity, "/subject", s.idFacet.Subject)
		inc := s.idFacet.Incarnation
		if s.col.refBlocked(inc.Predecessor, "") {
			inc.Predecessor = ""
		}
		put(FacetIdentity, "/incarnation", inc)
		put(FacetIdentity, "/config", s.idFacet.Config)
		lin := s.idFacet.Lineage.Clone()
		if lin.OriginRef != nil && s.col.refBlocked(lin.OriginRef.ID, lin.OriginRef.ScopeRef) {
			lin.OriginRef = nil
		}
		if lin.OriginSubject != nil && (s.col.refBlocked(lin.OriginSubject.ID, "") || s.col.refBlocked(lin.OriginSubject.String(), "")) {
			lin.OriginSubject = nil
		}
		put(FacetIdentity, "/lineage", lin)
		if !s.col.refBlocked(s.idFacet.Charter.Ref.ID, s.idFacet.Charter.Ref.ScopeRef) {
			put(FacetIdentity, "/charter", s.idFacet.Charter)
		}
		if s.idFacet.Character.ScopeRef == pk && !s.col.refBlocked(s.idFacet.Character.Ref.ID, s.idFacet.Character.Ref.ScopeRef) &&
			!s.col.refBlocked(s.idFacet.CharacterProfile.ID, s.idFacet.CharacterProfile.ScopeRef) {
			put(FacetIdentity, "/character", s.idFacet.Character)
			put(FacetIdentity, "/characterProfile", s.idFacet.CharacterProfile)
		}
		for _, h := range s.habits {
			put(FacetIdentity, "/habits/"+safeReadingKey(h.ID), h)
		}
	}
	counts := make(map[string]int, len(s.claims))
	for _, c := range s.claims {
		counts[c.ID]++
	}
	for _, c := range s.claims {
		k := safeReadingKey(c.ID)
		if counts[c.ID] > 1 {
			k += "@" + safeReadingKey(c.Revision)
		}
		put(FacetKnowledge, "/claims/"+k, c)
	}
	for _, ie := range s.intentions {
		put(FacetIntentions, "/objectives/"+safeReadingKey(ie.Objective.ID), ie)
	}
	if s.capFacet != nil {
		for _, ce := range s.capFacet.Entries {
			put(FacetCapabilities, "/entries/"+safeReadingKey(ce.Capability), ce)
		}
		for _, dep := range s.capFacet.Dependencies {
			put(FacetCapabilities, "/dependencies/"+safeReadingKey(dep.DependentID), dep)
		}
	}
	for _, re := range s.relEntries {
		put(FacetRelationships, "/entries/"+safeReadingKey(re.ID), re)
	}
	for _, p := range s.prefs {
		put(FacetRelationships, "/preferences/"+safeReadingKey(p.ID), p)
	}
	if s.opFacet.Subject.ID != "" {
		put(FacetOperations, "/snapshot", s.opFacet.Snapshot)
		for _, m := range s.opFacet.Metrics {
			put(FacetOperations, "/metrics/"+safeReadingKey(m.Key), m)
		}
		for _, id := range s.opFacet.PendingDecisions {
			put(FacetOperations, "/pendingDecisions/"+safeReadingKey(id), id)
		}
		for _, id := range s.opFacet.StaleEvidenceRefs {
			put(FacetOperations, "/staleEvidenceRefs/"+safeReadingKey(id), id)
		}
	}
	for _, cf := range s.conflicts {
		f := cf.Facet
		if f == "" {
			f = FacetOperations
		}
		put(f, "/conflicts/"+safeReadingKey(cf.ID), cf)
	}
	if putErr != nil {
		return nil, putErr
	}
	return out, nil
}

func (e *SelfExplainer) buildCounterfactual(scrub scrubbedGeneration, normRemoved []string, removedSet map[string]struct{}) (Counterfactual, error) {
	unaff, newly, fallbacks, reval, unavail := map[string]struct{}{}, map[string]struct{}{}, map[string]struct{}{}, map[string]struct{}{}, map[string]struct{}{}
	pk := scrub.aud.PartitionKey()

	// Stage 1: Seed baseline capability unaffected/affected/unavailable sets (no fallbacks yet).
	if scrub.capFacet != nil {
		simRes, err := SimulateWithout(scrub.aud, *scrub.capFacet, normRemoved)
		if err != nil {
			return Counterfactual{}, err
		}
		for _, id := range simRes.Unaffected {
			unaff[id] = struct{}{}
		}
		for _, xs := range [][]string{simRes.NewlyAffected, simRes.BlockedPlans} {
			for _, id := range xs {
				newly[id] = struct{}{}
			}
		}
		for _, ce := range scrub.capFacet.Entries {
			name := ce.Capability
			allSrc := len(ce.SourceIDs) > 0 && allInSet(ce.SourceIDs, removedSet)
			someSrc := len(ce.SourceIDs) > 0 && relHasAny(removedSet, ce.SourceIDs)
			modelHit := capabilityUsesRemovedModel(ce, scrub.capFacet.Context, removedSet)
			if relHasKey(removedSet, name) || allSrc {
				newly[name], unavail[name] = struct{}{}, struct{}{}
				continue
			}
			if ce.Reading.Availability == "unavailable" {
				unavail[name] = struct{}{}
				if someSrc || modelHit {
					newly[name] = struct{}{}
				}
			}
			if someSrc || modelHit {
				newly[name], reval[name] = struct{}{}, struct{}{}
			}
		}
	}

	// Stage 2: Compute complete fixed-point closure across capability dependencies,
	// intentions, and claims before subtracting unaffected or deriving fallbacks.
	for {
		changed := false
		if scrub.capFacet != nil {
			for _, dep := range scrub.capFacet.Dependencies {
				if relHasKey(newly, dep.DependentID) && relHasKey(reval, dep.DependentID) {
					continue
				}
				if affectedBySet(dep.Requires, removedSet) || affectedBySet(dep.Requires, newly) ||
					affectedBySet(dep.Requires, unavail) || affectedBySet(dep.Requires, reval) {
					newly[dep.DependentID], reval[dep.DependentID] = struct{}{}, struct{}{}
					changed = true
				}
			}
		}
		for _, ie := range scrub.intentions {
			o := ie.Objective
			if relHasKey(newly, o.ID) {
				continue
			}
			hit := relHasKey(removedSet, o.ID) || relHasKey(removedSet, o.DutyID) || relHasKey(newly, o.DutyID) ||
				relHasAny(removedSet, o.PlanLinks) || relHasAny(removedSet, o.TaskLinks) || relHasKey(removedSet, o.PrioritySource) ||
				relHasAny(newly, o.PlanLinks) || relHasAny(newly, o.TaskLinks) ||
				relHasAny(reval, o.PlanLinks) || relHasAny(reval, o.TaskLinks) ||
				relHasAny(unavail, o.PlanLinks) || relHasAny(unavail, o.TaskLinks) ||
				slices.ContainsFunc(o.OwnerRefs, func(r Ref) bool {
					return relHasKey(removedSet, r.ID) || relHasKey(newly, r.ID) || relHasKey(reval, r.ID) || relHasKey(unavail, r.ID)
				}) ||
				slices.ContainsFunc(ie.Links, func(l SourceNativeLink) bool {
					return relHasKey(removedSet, l.NativeID) || relHasKey(newly, l.NativeID) ||
						relHasKey(reval, l.NativeID) || relHasKey(unavail, l.NativeID) || relHasKey(removedSet, l.Role)
				})
			if hit {
				newly[o.ID] = struct{}{}
				changed = true
			}
		}
		for _, c := range scrub.claims {
			if relHasKey(newly, c.ID) && relHasKey(reval, c.ID) {
				continue
			}
			hit := (c.MethodRef != nil && (relHasKey(removedSet, c.MethodRef.ID) || relHasKey(newly, c.MethodRef.ID) || relHasKey(reval, c.MethodRef.ID) || relHasKey(unavail, c.MethodRef.ID))) ||
				slices.ContainsFunc(c.DependsOn, func(r Ref) bool {
					return relHasKey(removedSet, r.ID) || relHasKey(newly, r.ID) || relHasKey(reval, r.ID) || relHasKey(unavail, r.ID)
				}) ||
				slices.ContainsFunc(c.Supporting, func(r Ref) bool {
					return relHasKey(removedSet, r.ID) || relHasKey(newly, r.ID) || relHasKey(reval, r.ID) || relHasKey(unavail, r.ID)
				})
			if hit {
				reval[c.ID], newly[c.ID] = struct{}{}, struct{}{}
				changed = true
			}
		}
		if !changed {
			break
		}
	}

	// Stage 3: Subtract all affected/removed/unavailable/revalidation IDs from Unaffected.
	impacted := make(map[string]struct{}, len(removedSet)+len(newly)+len(reval)+len(unavail))
	for _, s := range []map[string]struct{}{removedSet, newly, reval, unavail} {
		for id := range s {
			delete(unaff, id)
			impacted[id] = struct{}{}
		}
	}

	// Stage 4: Derive fallbacks once from complete options checking all requirements
	// against the converged impacted closure and visibility gates.
	if scrub.capFacet != nil {
		for _, ce := range scrub.capFacet.Entries {
			if !relHasKey(removedSet, ce.Capability) && !relHasKey(newly, ce.Capability) && !relHasKey(reval, ce.Capability) {
				continue
			}
			for _, fb := range ce.Fallbacks {
				if fb.FallbackCapability == "" || scrub.col.refBlocked(fb.ID, pk) ||
					scrub.col.refBlocked(fb.FallbackCapability, pk) || relHasKey(impacted, fb.FallbackCapability) {
					continue
				}
				if slices.ContainsFunc(fb.RequiredComponents, func(rc string) bool {
					return scrub.col.refBlocked(rc, pk) || relHasKey(impacted, rc)
				}) {
					continue
				}
				fallbacks[fb.FallbackCapability] = struct{}{}
			}
		}
	}

	for _, set := range []map[string]struct{}{unaff, newly, fallbacks, reval, unavail} {
		for id := range set {
			if scrub.col.refBlocked(id, pk) {
				delete(set, id)
			}
		}
	}
	var affectedQ []string
	for _, q := range e.questions {
		if !q.Audience.Equal(scrub.aud) || scrub.col.refBlocked(q.ID, pk) ||
			scrub.col.refBlocked(q.ObjectiveRef.ID, q.ObjectiveRef.ScopeRef) ||
			scrub.col.refBlocked(q.TriggerRef.ID, q.TriggerRef.ScopeRef) ||
			scrub.col.refBlocked(q.ResolutionMethod, pk) {
			continue
		}
		if relHasKey(impacted, q.ObjectiveRef.ID) || relHasKey(impacted, q.TriggerRef.ID) || relHasKey(impacted, q.ResolutionMethod) ||
			slices.ContainsFunc(q.Dependencies, func(d Ref) bool {
				return !scrub.col.refBlocked(d.ID, d.ScopeRef) && !scrub.col.droppedIDs[d.ID] && relHasKey(impacted, d.ID)
			}) {
			affectedQ = append(affectedQ, q.ID)
		}
	}
	duties := make([]DutyRef, 0, len(scrub.ledger.OpenDuties))
	for _, d := range scrub.ledger.OpenDuties {
		if !dutyCrossesAudience(d, scrub.aud) && !scrub.col.droppedIDs[d.ID] && !scrub.col.refBlocked(d.ID, d.ScopeRef) {
			duties = append(duties, d)
		}
	}
	sort.Slice(duties, func(i, j int) bool { return duties[i].ID < duties[j].ID })

	return Counterfactual{
		Schema: SchemaVersion, Audience: scrub.aud, BaseGenerationID: scrub.gen.GenerationID,
		RemovedRefs: nonNilSlice(normRemoved), Unaffected: relSetToSortedSlice(unaff),
		NewlyAffected: relSetToSortedSlice(newly), Fallbacks: relSetToSortedSlice(fallbacks),
		Revalidation: relSetToSortedSlice(reval), Unavailable: relSetToSortedSlice(unavail),
		AffectedQuestions: sortedUniqueStrings(affectedQ), OutstandingDuties: nonNilSlice(duties), HeadWrites: 0,
	}, nil
}

func keyUsesRemovedModel(key CompetenceKey, policy map[string][]string, removed map[string]struct{}) bool {
	if key.ModelProfile == "" || !relHasKey(removed, key.ModelProfile) {
		return false
	}
	return !slices.Contains(effectiveMethodIrrelevance(key, policy), "modelProfile")
}

func capabilityUsesRemovedModel(ce CapabilityEntry, appCtx ApplicabilityContext, removed map[string]struct{}) bool {
	hasProfile := ce.Reading.Profile != nil || len(ce.HistoricalProfiles) > 0
	if ce.Reading.Profile != nil && keyUsesRemovedModel(ce.Reading.Profile.Key, appCtx.MethodIrrelevance, removed) {
		return true
	}
	if slices.ContainsFunc(ce.HistoricalProfiles, func(hp CompetenceProfile) bool {
		return keyUsesRemovedModel(hp.Key, appCtx.MethodIrrelevance, removed)
	}) || slices.ContainsFunc(ce.Compatibility, func(cv CompatibilityVerdict) bool {
		return (cv.Compatible || cv.StillApplicable) && keyUsesRemovedModel(cv.Key, appCtx.MethodIrrelevance, removed)
	}) {
		return true
	}
	if hasProfile {
		return false
	}
	for _, mp := range []string{ce.FitStatus.ModelProfile, appCtx.PerCapability[ce.Capability].ModelProfile, appCtx.ModelProfile} {
		if mp != "" {
			return relHasKey(removed, mp)
		}
	}
	return false
}

func allInSet(xs []string, set map[string]struct{}) bool {
	return len(xs) > 0 && !slices.ContainsFunc(xs, func(x string) bool { return !relHasKey(set, x) })
}

func filterVisibleQuestions(qs []Question, scrub scrubbedGeneration, maxItems int) []Question {
	out := make([]Question, 0)
	pk := scrub.aud.PartitionKey()
	for _, q := range qs {
		if !q.Audience.Equal(scrub.aud) || scrub.col.droppedIDs[q.ID] || scrub.col.refBlocked(q.ID, pk) ||
			scrub.col.droppedIDs[q.ObjectiveRef.ID] || scrub.col.refBlocked(q.ObjectiveRef.ID, q.ObjectiveRef.ScopeRef) ||
			scrub.col.droppedIDs[q.TriggerRef.ID] || scrub.col.refBlocked(q.TriggerRef.ID, q.TriggerRef.ScopeRef) ||
			scrub.col.refBlocked(q.ResolutionMethod, pk) {
			continue
		}
		cp := q.Clone()
		cp.Dependencies = nonNilSlice(scrub.col.filterVisibleRefs(cp.Dependencies))
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	if maxItems > 0 && len(out) > maxItems {
		out = out[:maxItems]
	}
	return out
}

func devEntryBlocked(col *itemCollector, pk string, de DevelopmentEntry) bool {
	for _, r := range []*Ref{de.PreviousClaimRef, de.NextClaimRef, de.TrialRef, de.HoldoutRef, de.AdoptionRef, de.WithdrawalRef} {
		if r != nil && ((r.ScopeRef != "" && r.ScopeRef != pk) || col.droppedIDs[r.ID] || col.refBlocked(r.ID, pk)) {
			return true
		}
	}
	return false
}

func findLatestVisibleClaim(claims []Claim, claimID string) (Claim, bool) {
	var best Claim
	found := false
	for _, c := range claims {
		if c.ID != claimID {
			continue
		}
		if !found || (c.Currency != CurrencySuperseded && best.Currency == CurrencySuperseded) || c.Revision > best.Revision {
			best, found = c, true
		}
	}
	if !found {
		return Claim{}, false
	}
	return best.Clone(), true
}

func claimInSlice(claims []Claim, id, rev string) bool {
	return slices.ContainsFunc(claims, func(c Claim) bool { return c.ID == id && c.Revision == rev })
}

func filterConflictsForTarget(conflicts []Conflict, target string) []Conflict {
	out := make([]Conflict, 0)
	for _, cf := range conflicts {
		if cf.ID == target || slices.ContainsFunc(cf.Refs, func(r Ref) bool { return r.ID == target }) {
			out = append(out, cf.Clone())
		}
	}
	return out
}
