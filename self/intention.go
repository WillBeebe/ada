package self

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"time"
	"unicode/utf16"

	"github.com/WillBeebe/ada/self/internal/intentionpolicy"
)

const intentionFacetDomain = "sui.facet.intentions/v1"

// LinkStatus classifies whether a source-native cross-reference resolved
// against an explicit native identifier within the same audience scope.
type LinkStatus string

const (
	LinkStatusLinked   LinkStatus = "linked"
	LinkStatusUnlinked LinkStatus = "unlinked"
)

func (s LinkStatus) Valid() bool {
	return s == LinkStatusLinked || s == LinkStatusUnlinked
}
func (s LinkStatus) Validate() error              { return checkEnum("link status", s, s.Valid()) }
func (s LinkStatus) MarshalJSON() ([]byte, error) { return marshalEnum(string(s), s.Validate()) }
func (s *LinkStatus) UnmarshalJSON(b []byte) error {
	return parseEnum(b, s, LinkStatus.Validate)
}

// SourceNativeLink records an explicit source-native reference from an
// objective to a goal, plan, Nectere task, Eventum obligation, experiment, or
// observed outcome. Missing joins always record LinkStatusUnlinked and are
// never guessed from narrative similarity, names, or timing.
type SourceNativeLink struct {
	Role     string     `json:"role"`
	NativeID string     `json:"nativeId"`
	Status   LinkStatus `json:"status"`
	Owner    string     `json:"owner,omitempty"`
	Ref      *Ref       `json:"ref,omitempty"`
}

func (l SourceNativeLink) Validate() error {
	if err := firstErr(
		validateLabel("sourceNativeLink.role", l.Role),
		validateOptionalID("sourceNativeLink.nativeId", l.NativeID),
		l.Status.Validate(),
		validateOptionalID("sourceNativeLink.owner", l.Owner),
		validateOptRef("sourceNativeLink.ref", l.Ref),
	); err != nil {
		return err
	}
	if l.Status == LinkStatusLinked && l.NativeID == "" {
		return NewError(DiagConflict, "linked SourceNativeLink requires nativeId", ErrInvalid)
	}
	return nil
}

func (l SourceNativeLink) Clone() SourceNativeLink {
	l.Ref = l.Ref.Clone()
	return l
}

// ScopedTargetRef identifies one known target record in a source-native index,
// bound explicitly to its Audience so cross-audience joins fail closed.
type ScopedTargetRef struct {
	ID       string   `json:"id"`
	Owner    string   `json:"owner,omitempty"`
	Audience Audience `json:"audience"`
	Ref      *Ref     `json:"ref,omitempty"`
}

// SourceTargetIndex maps source-native roles ("goal", "plan", "nectere_task",
// "eventum_obligation", "duty", "experiment", "outcome") and exact native IDs
// to audience-bound target metadata.
type SourceTargetIndex struct {
	Targets map[string]map[string]ScopedTargetRef `json:"targets,omitempty"`
}

// Add registers a known target ID under role for explicit native join resolution.
func (idx *SourceTargetIndex) Add(role string, target ScopedTargetRef) {
	if idx.Targets == nil {
		idx.Targets = make(map[string]map[string]ScopedTargetRef)
	}
	byID := idx.Targets[role]
	if byID == nil {
		byID = make(map[string]ScopedTargetRef)
		idx.Targets[role] = byID
	}
	cp := target
	cp.Ref = target.Ref.Clone()
	byID[target.ID] = cp
}

// Lookup looks up exact (role, nativeID) without fuzzy matching.
func (idx SourceTargetIndex) Lookup(role, nativeID string) (ScopedTargetRef, bool) {
	if idx.Targets == nil || nativeID == "" {
		return ScopedTargetRef{}, false
	}
	byID := idx.Targets[role]
	if byID == nil {
		return ScopedTargetRef{}, false
	}
	t, ok := byID[nativeID]
	return t, ok
}

// ObjectiveDeclaration supplies an attributed objective input to the
// IntentionFacet builder or transition guard.
type ObjectiveDeclaration struct {
	Objective           Objective        `json:"objective"`
	Audience            Audience         `json:"audience"`
	Origin              ProvenanceOrigin `json:"origin"`
	OwnerAuthorized     bool             `json:"ownerAuthorized"`
	SelfVerifiedOnly    bool             `json:"selfVerifiedOnly,omitempty"`
	GoalID              string           `json:"goalId,omitempty"`
	EventumObligationID string           `json:"eventumObligationId,omitempty"`
	ExperimentID        string           `json:"experimentId,omitempty"`
	OutcomeID           string           `json:"outcomeId,omitempty"`
	HintNameOrTimeMatch bool             `json:"hintNameOrTimeMatch,omitempty"`
}

func (d ObjectiveDeclaration) Validate() error {
	return firstErr(
		d.Objective.Validate(),
		d.Audience.Validate(),
		d.Origin.Validate(),
		checkOptIDs(
			[2]string{"objectiveDeclaration.goalId", d.GoalID},
			[2]string{"objectiveDeclaration.eventumObligationId", d.EventumObligationID},
			[2]string{"objectiveDeclaration.experimentId", d.ExperimentID},
			[2]string{"objectiveDeclaration.outcomeId", d.OutcomeID},
		),
	)
}

// IntentionEntry represents one normalized, policy-checked intention record
// inside an IntentionFacet.
type IntentionEntry struct {
	Objective  Objective          `json:"objective"`
	Origin     ProvenanceOrigin   `json:"origin"`
	Owed       bool               `json:"owed"`
	Withdrawn  bool               `json:"withdrawn"`
	DutyStatus string             `json:"dutyStatus"`
	Links      []SourceNativeLink `json:"links"`
}

func (e IntentionEntry) Validate() error {
	if err := firstErr(
		e.Objective.Validate(),
		e.Origin.Validate(),
		validateLabel("intentionEntry.dutyStatus", e.DutyStatus),
		validateSlice("intentionEntry.links", e.Links),
	); err != nil {
		return err
	}
	if e.Objective.Kind == ObjectiveProposed && e.Owed {
		return NewError(DiagConflict, "proposed objective cannot be marked owed", ErrConflict)
	}
	if e.Owed && len(e.Objective.OwnerRefs) == 0 && e.DutyStatus != "open" {
		return NewError(DiagConflict, "owed objective requires independent ownerRefs or open live duty", ErrConflict)
	}
	return nil
}

func (e IntentionEntry) Clone() IntentionEntry {
	e.Objective = e.Objective.Clone()
	e.Links = cloneSlice(e.Links)
	return e
}

// IntentionFacet is the persisted as-of Intentions faculty payload.
type IntentionFacet struct {
	Schema        int              `json:"schema"`
	Subject       Subject          `json:"subject"`
	Partition     string           `json:"partition"`
	ConfigRef     ConfigRef        `json:"configRef"`
	Objectives    []IntentionEntry `json:"objectives"`
	UnlinkedCount Uint64Str        `json:"unlinkedCount"`
	Coverage      []SourceCoverage `json:"coverage"`
	ObservedAt    time.Time        `json:"observedAt"`
}

func (f IntentionFacet) Validate() error {
	return firstErr(
		validateSchema("intentionFacet", f.Schema),
		f.Subject.Validate(),
		validateID("intentionFacet.partition", f.Partition),
		f.ConfigRef.Validate(),
		validateSlice("intentionFacet.objectives", f.Objectives),
		validateSlice("intentionFacet.coverage", f.Coverage),
		validateRequiredTime("intentionFacet.observedAt", f.ObservedAt),
	)
}

func (f IntentionFacet) Clone() IntentionFacet {
	f.Objectives = cloneSlice(f.Objectives)
	f.Coverage = slices.Clone(f.Coverage)
	f.ObservedAt = f.ObservedAt.UTC()
	return f
}

type intentionFacetAlias IntentionFacet

func (f IntentionFacet) MarshalJSON() ([]byte, error) {
	if err := f.Validate(); err != nil {
		return nil, err
	}
	return canonicalMarshalJSON(intentionFacetAlias(f))
}

func (f *IntentionFacet) UnmarshalJSON(data []byte) error {
	var a intentionFacetAlias
	if err := DecodeStrictJSON(data, &a); err != nil {
		return err
	}
	cand := IntentionFacet(a)
	if err := cand.Validate(); err != nil {
		return err
	}
	*f = cand
	return nil
}

// ResolveSourceJoin resolves one explicit source-native reference via the Fari 5
// intentionpolicy without guessing from names, narrative similarity, or timing.
func ResolveSourceJoin(
	role string,
	nativeID string,
	target *ScopedTargetRef,
	callerAudience Audience,
	heuristicMatchOnly bool,
) (SourceNativeLink, error) {
	if err := validateLabel("sourceJoin.role", role); err != nil {
		return SourceNativeLink{}, err
	}
	if err := validateOptionalID("sourceJoin.nativeId", nativeID); err != nil {
		return SourceNativeLink{}, err
	}
	if err := callerAudience.Validate(); err != nil {
		return SourceNativeLink{}, err
	}

	targetExists := target != nil && target.ID != "" && target.ID == nativeID
	sameAudience := true
	if target != nil {
		sameAudience = target.Audience.Equal(callerAudience)
		if sameAudience && target.Ref != nil && target.Ref.ScopeRef != "" && target.Ref.ScopeRef != callerAudience.PartitionKey() {
			sameAudience = false
		}
	}
	dec, err := intentionpolicy.TryClassifySourceJoin(intentionpolicy.SourceJoinInput{
		HasExplicitNativeId: nativeID != "",
		TargetExists:        targetExists,
		SameAudience:        sameAudience,
		HeuristicMatchOnly:  heuristicMatchOnly,
	})
	if err != nil {
		return SourceNativeLink{}, NewError(DiagIncompatible, fmt.Sprintf("source join policy error: %v", err), ErrInvalid)
	}

	link := SourceNativeLink{
		Role:     role,
		NativeID: nativeID,
		Status:   LinkStatus(dec.Status),
	}
	if dec.Linked && target != nil {
		link.Owner = target.Owner
		link.Ref = target.Ref.Clone()
	}
	return link, nil
}

func objectiveCrossesAudience(obj Objective, aud Audience) bool {
	if obj.ScopeRef != aud.PartitionKey() {
		return true
	}
	for _, ref := range obj.OwnerRefs {
		if ref.ScopeRef != "" && ref.ScopeRef != aud.PartitionKey() {
			return true
		}
	}
	return false
}

func entryCrossesScope(entry IntentionEntry, extra *Ref) bool {
	scope := entry.Objective.ScopeRef
	for _, ref := range entry.Objective.OwnerRefs {
		if ref.ScopeRef != "" && ref.ScopeRef != scope {
			return true
		}
	}
	for _, ln := range entry.Links {
		if ln.Ref != nil && ln.Ref.ScopeRef != "" && ln.Ref.ScopeRef != scope {
			return true
		}
	}
	if extra != nil && extra.ScopeRef != "" && extra.ScopeRef != scope {
		return true
	}
	return false
}

// DeclareObjective evaluates and constructs a normalized IntentionEntry from a
// declaration using the compiled Fari 5 intentionpolicy.
func DeclareObjective(decl ObjectiveDeclaration, index SourceTargetIndex, liveDutyOpen bool) (IntentionEntry, error) {
	if err := decl.Audience.Validate(); err != nil {
		return IntentionEntry{}, err
	}
	if objectiveCrossesAudience(decl.Objective, decl.Audience) {
		return IntentionEntry{}, NewNotVisibleError()
	}
	if err := decl.Validate(); err != nil {
		return IntentionEntry{}, err
	}
	obj := decl.Objective.Clone()
	normalizeObjectiveSlices(&obj)

	// Only observed owner-backed records may establish owner authorization.
	// Reported, inferred, or hypothesized assertions never become commitments.
	ownerAuth := decl.OwnerAuthorized && decl.Origin == OriginObserved
	selfOnly := decl.SelfVerifiedOnly || decl.Origin != OriginObserved

	dec, err := intentionpolicy.TryEvaluateObjectiveTransition(intentionpolicy.ObjectiveTransitionInput{
		CurrentKind:          clampPolicyStr(string(obj.Kind), 32),
		CurrentProposalState: clampPolicyStr(obj.ProposalState, 32),
		Action:               "declare",
		TargetKind:           "",
		HasOwnerRef:          len(obj.OwnerRefs) > 0,
		OwnerAuthorized:      ownerAuth,
		HasOpenDuty:          liveDutyOpen,
		SelfVerifiedOnly:     selfOnly,
	})
	if err != nil {
		return IntentionEntry{}, NewError(DiagIncompatible, fmt.Sprintf("objective transition error: %v", err), ErrInvalid)
	}
	if !dec.Allowed {
		return IntentionEntry{}, NewError(DiagConflict, dec.Reason, ErrUnauthorized)
	}
	obj.Kind = ObjectiveKind(dec.NextKind)
	obj.ProposalState = dec.NextProposalState

	links, err := buildExplicitLinks(decl, obj, index)
	if err != nil {
		return IntentionEntry{}, err
	}

	dutyStatus := "unlinked"
	if obj.DutyID != "" {
		if liveDutyOpen {
			dutyStatus = "open"
		} else if target, ok := index.Lookup("duty", obj.DutyID); ok && target.Audience.Equal(decl.Audience) && (target.Ref == nil || target.Ref.ScopeRef == "" || target.Ref.ScopeRef == decl.Audience.PartitionKey()) {
			dutyStatus = "linked"
		}
	}

	entry := IntentionEntry{
		Objective:  obj,
		Origin:     decl.Origin,
		Owed:       dec.IsOwed,
		Withdrawn:  obj.ProposalState == "withdrawn",
		DutyStatus: dutyStatus,
		Links:      links,
	}
	if err := entry.Validate(); err != nil {
		return IntentionEntry{}, err
	}
	return entry, nil
}

// AdoptProposal promotes a proposed objective to assigned or standing ONLY when
// backed by an independent owner Ref and owner authorization (C08, C09).
func AdoptProposal(entry IntentionEntry, targetKind ObjectiveKind, ownerRef *Ref, ownerAuthorized bool, selfVerifiedOnly bool) (IntentionEntry, error) {
	if entryCrossesScope(entry, ownerRef) {
		return IntentionEntry{}, NewNotVisibleError()
	}
	if err := entry.Validate(); err != nil {
		return IntentionEntry{}, err
	}
	if ownerRef != nil {
		if err := ownerRef.Validate(); err != nil {
			return IntentionEntry{}, err
		}
	}
	hasOwnerRef := ownerRef != nil || len(entry.Objective.OwnerRefs) > 0
	dec, err := intentionpolicy.TryEvaluateObjectiveTransition(intentionpolicy.ObjectiveTransitionInput{
		CurrentKind:          clampPolicyStr(string(entry.Objective.Kind), 32),
		CurrentProposalState: clampPolicyStr(entry.Objective.ProposalState, 32),
		Action:               "adopt",
		TargetKind:           clampPolicyStr(string(targetKind), 32),
		HasOwnerRef:          hasOwnerRef,
		OwnerAuthorized:      ownerAuthorized,
		HasOpenDuty:          entry.DutyStatus == "open",
		SelfVerifiedOnly:     selfVerifiedOnly,
	})
	if err != nil {
		return IntentionEntry{}, NewError(DiagIncompatible, fmt.Sprintf("adopt proposal policy error: %v", err), ErrInvalid)
	}
	if !dec.Allowed {
		return IntentionEntry{}, NewError(DiagConflict, dec.Reason, ErrUnauthorized)
	}

	out := entry.Clone()
	out.Objective.Kind = ObjectiveKind(dec.NextKind)
	out.Objective.ProposalState = dec.NextProposalState
	if ownerRef != nil {
		out.Objective.OwnerRefs = append(out.Objective.OwnerRefs, *ownerRef.Clone())
	}
	out.Owed = dec.IsOwed
	out.Withdrawn = false
	if err := out.Validate(); err != nil {
		return IntentionEntry{}, err
	}
	return out, nil
}

// WithdrawIntention marks an intention withdrawn via the Fari 5 policy.
// Withdrawing an intention NEVER cancels or closes an open signed duty (C08).
func WithdrawIntention(entry IntentionEntry, liveDutyOpen bool) (IntentionEntry, error) {
	if entryCrossesScope(entry, nil) {
		return IntentionEntry{}, NewNotVisibleError()
	}
	if err := entry.Validate(); err != nil {
		return IntentionEntry{}, err
	}
	dec, err := intentionpolicy.TryEvaluateObjectiveTransition(intentionpolicy.ObjectiveTransitionInput{
		CurrentKind:          clampPolicyStr(string(entry.Objective.Kind), 32),
		CurrentProposalState: clampPolicyStr(entry.Objective.ProposalState, 32),
		Action:               "withdraw",
		TargetKind:           "",
		HasOwnerRef:          len(entry.Objective.OwnerRefs) > 0,
		OwnerAuthorized:      false,
		HasOpenDuty:          liveDutyOpen,
		SelfVerifiedOnly:     false,
	})
	if err != nil {
		return IntentionEntry{}, NewError(DiagIncompatible, fmt.Sprintf("withdraw intention policy error: %v", err), ErrInvalid)
	}
	if !dec.Allowed {
		return IntentionEntry{}, NewError(DiagConflict, dec.Reason, ErrInvalid)
	}

	out := entry.Clone()
	out.Objective.Kind = ObjectiveKind(dec.NextKind)
	out.Objective.ProposalState = dec.NextProposalState
	out.Withdrawn = true
	out.Owed = dec.IsOwed
	if dec.DutyRemainsOpen {
		out.DutyStatus = "open"
	} else if out.DutyStatus == "open" {
		out.DutyStatus = "unlinked"
	}
	if err := out.Validate(); err != nil {
		return IntentionEntry{}, err
	}
	return out, nil
}

// CloseIntentionDuty closes an intention's linked duty ONLY with independent
// owner authorization and an explicit owner reference (C08).
func CloseIntentionDuty(entry IntentionEntry, ownerRef *Ref, ownerAuthorized bool, selfVerifiedOnly bool) (IntentionEntry, error) {
	if entryCrossesScope(entry, ownerRef) {
		return IntentionEntry{}, NewNotVisibleError()
	}
	if err := entry.Validate(); err != nil {
		return IntentionEntry{}, err
	}
	if ownerRef != nil {
		if err := ownerRef.Validate(); err != nil {
			return IntentionEntry{}, err
		}
	}
	liveOpen := entry.DutyStatus == "open"
	dec, err := intentionpolicy.TryEvaluateObjectiveTransition(intentionpolicy.ObjectiveTransitionInput{
		CurrentKind:          clampPolicyStr(string(entry.Objective.Kind), 32),
		CurrentProposalState: clampPolicyStr(entry.Objective.ProposalState, 32),
		Action:               "close_duty",
		TargetKind:           "",
		HasOwnerRef:          ownerRef != nil || len(entry.Objective.OwnerRefs) > 0,
		OwnerAuthorized:      ownerAuthorized,
		HasOpenDuty:          liveOpen,
		SelfVerifiedOnly:     selfVerifiedOnly,
	})
	if err != nil {
		return IntentionEntry{}, NewError(DiagIncompatible, fmt.Sprintf("close duty policy error: %v", err), ErrInvalid)
	}
	if !dec.Allowed {
		return IntentionEntry{}, NewError(DiagConflict, dec.Reason, ErrUnauthorized)
	}

	out := entry.Clone()
	out.Owed = dec.IsOwed
	if !dec.DutyRemainsOpen {
		out.DutyStatus = "closed_by_owner"
	}
	if err := out.Validate(); err != nil {
		return IntentionEntry{}, err
	}
	return out, nil
}

// OverlayIntentionDuties overlays live authoritative duties from ledger onto
// an as-of IntentionFacet without letting a withdrawn intention cancel a live
// open duty or letting a proposed objective become owed. Returns the updated
// facet plus any live open duties not linked to an objective.
func OverlayIntentionDuties(facet IntentionFacet, ledger LiveLedgerSnapshot) (IntentionFacet, []DutyRef, error) {
	if !ledger.Audience.MatchesSubject(facet.Subject) || ledger.Audience.PartitionKey() != facet.Partition {
		return IntentionFacet{}, nil, NewNotVisibleError()
	}
	for _, ent := range facet.Objectives {
		if objectiveCrossesAudience(ent.Objective, ledger.Audience) || entryCrossesScope(ent, nil) {
			return IntentionFacet{}, nil, NewNotVisibleError()
		}
	}
	if err := checkLedgerNestedIsolation(ledger); err != nil {
		return IntentionFacet{}, nil, err
	}
	if err := facet.Validate(); err != nil {
		return IntentionFacet{}, nil, err
	}
	openByID := make(map[string]DutyRef, len(ledger.OpenDuties))
	matched := make(map[string]bool, len(ledger.OpenDuties))
	for _, d := range ledger.OpenDuties {
		openByID[d.ID] = d
	}
	if err := ledger.Validate(); err != nil {
		return IntentionFacet{}, nil, err
	}

	out := facet.Clone()
	for i := range out.Objectives {
		ent := &out.Objectives[i]
		if ent.Objective.DutyID != "" {
			if _, isOpen := openByID[ent.Objective.DutyID]; isOpen {
				matched[ent.Objective.DutyID] = true
				ent.DutyStatus = "open"
				if ent.Objective.Kind != ObjectiveProposed {
					ent.Owed = true
				}
			} else if ent.DutyStatus == "open" {
				ent.DutyStatus = "closed_by_owner"
				if ent.Withdrawn {
					ent.Owed = false
				}
			}
		}
		if ent.Objective.Kind == ObjectiveProposed {
			ent.Owed = false
		}
	}

	unlinkedDuties := make([]DutyRef, 0)
	for _, d := range ledger.OpenDuties {
		if !matched[d.ID] {
			unlinkedDuties = append(unlinkedDuties, d)
		}
	}
	sort.Slice(unlinkedDuties, func(i, j int) bool {
		return unlinkedDuties[i].ID < unlinkedDuties[j].ID
	})
	return out, unlinkedDuties, nil
}

// BuildIntentionFacet deterministically reduces attributed objective
// declarations and source-native joins into a validated IntentionFacet and
// canonical FacetPayload.
func BuildIntentionFacet(
	ctx context.Context,
	cut Cut,
	audience Audience,
	decls []ObjectiveDeclaration,
	index SourceTargetIndex,
	coverage []SourceCoverage,
	limits Limits,
) (IntentionFacet, FacetPayload, error) {
	if err := ctx.Err(); err != nil {
		return IntentionFacet{}, FacetPayload{}, err
	}
	if err := cut.Validate(); err != nil {
		return IntentionFacet{}, FacetPayload{}, err
	}
	if err := audience.Validate(); err != nil {
		return IntentionFacet{}, FacetPayload{}, err
	}
	if err := limits.Validate(); err != nil {
		return IntentionFacet{}, FacetPayload{}, err
	}
	if !audience.MatchesSubject(cut.Subject) || audience.PartitionKey() != cut.Partition {
		return IntentionFacet{}, FacetPayload{}, NewNotVisibleError()
	}
	for _, decl := range decls {
		if !decl.Audience.Equal(audience) || objectiveCrossesAudience(decl.Objective, audience) {
			return IntentionFacet{}, FacetPayload{}, NewNotVisibleError()
		}
	}
	if len(decls) > limits.MaxItems {
		return IntentionFacet{}, FacetPayload{}, NewError(DiagBudgetExceeded, "intention declarations exceed limits.maxItems", ErrBudgetExceeded)
	}

	entries := make([]IntentionEntry, 0, len(decls))
	seenIDs := make(map[string]struct{}, len(decls))
	var unlinked uint64
	for _, decl := range decls {
		if err := ctx.Err(); err != nil {
			return IntentionFacet{}, FacetPayload{}, err
		}
		if !decl.Audience.Equal(audience) {
			return IntentionFacet{}, FacetPayload{}, NewNotVisibleError()
		}
		if _, dup := seenIDs[decl.Objective.ID]; dup {
			return IntentionFacet{}, FacetPayload{}, NewError(DiagConflict, fmt.Sprintf("duplicate objective id %q", decl.Objective.ID), ErrConflict)
		}
		seenIDs[decl.Objective.ID] = struct{}{}

		entry, err := DeclareObjective(decl, index, false)
		if err != nil {
			return IntentionFacet{}, FacetPayload{}, err
		}
		for _, ln := range entry.Links {
			if ln.Status == LinkStatusUnlinked {
				unlinked++
			}
		}
		entries = append(entries, entry)
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Objective.ID < entries[j].Objective.ID
	})

	cov := normalizeCoverageSlice(coverage, FacetIntentions)
	if len(cov) == 0 {
		cov = defaultCoverageFromPins(cut.SourcePins, FacetIntentions, []string{"intentions", "objectives"})
	}

	facet := IntentionFacet{
		Schema:        SchemaVersion,
		Subject:       cut.Subject,
		Partition:     cut.Partition,
		ConfigRef:     cut.ConfigRef,
		Objectives:    entries,
		UnlinkedCount: Uint64Str(unlinked),
		Coverage:      cov,
		ObservedAt:    cut.AsOf.UTC(),
	}
	if err := facet.Validate(); err != nil {
		return IntentionFacet{}, FacetPayload{}, err
	}

	canonical, err := canonicalMarshalJSON(facet)
	if err != nil {
		return IntentionFacet{}, FacetPayload{}, err
	}
	if len(canonical) > MaxObjectBytes {
		return IntentionFacet{}, FacetPayload{}, NewError(DiagBudgetExceeded, "intention facet exceeds MaxObjectBytes", ErrBudgetExceeded)
	}

	deps := collectPinDependencies(cut.SourcePins, []string{"intentions", "objectives"})
	digest := domainSeparatedDigest(intentionFacetDomain, SchemaVersion, canonical)
	payload := FacetPayload{
		Schema:            SchemaVersion,
		Kind:              FacetIntentions,
		Subject:           cut.Subject,
		Partition:         cut.Partition,
		LogicalDigest:     digest,
		CanonicalJSON:     canonical,
		InputDependencies: deps,
	}
	if err := payload.Validate(); err != nil {
		return IntentionFacet{}, FacetPayload{}, err
	}
	return facet, payload, nil
}

// IntentionCutInput is the structured snapshot envelope consumed by
// IntentionReducer.Reduce from snapshots["intentions"] or snapshots["objectives"].
type IntentionCutInput struct {
	Audience     Audience               `json:"audience"`
	Declarations []ObjectiveDeclaration `json:"declarations"`
	Index        SourceTargetIndex      `json:"index"`
	Coverage     []SourceCoverage       `json:"coverage"`
}

func (in IntentionCutInput) Validate() error {
	return firstErr(
		in.Audience.Validate(),
		validateSlice("intentionCutInput.declarations", in.Declarations),
		validateSlice("intentionCutInput.coverage", in.Coverage),
	)
}

// IntentionReducer implements FacetReducer for FacetIntentions.
type IntentionReducer struct{}

var _ FacetReducer = (*IntentionReducer)(nil)

// NewIntentionReducer returns a stateless deterministic FacetReducer for FacetIntentions.
func NewIntentionReducer() *IntentionReducer {
	return &IntentionReducer{}
}

func (*IntentionReducer) Kind() FacetKind { return FacetIntentions }

func (*IntentionReducer) Reduce(ctx context.Context, cut Cut, snapshots map[string][]json.RawMessage, limits Limits) (FacetPayload, error) {
	if err := ctx.Err(); err != nil {
		return FacetPayload{}, err
	}
	if err := cut.Validate(); err != nil {
		return FacetPayload{}, err
	}
	if err := limits.Validate(); err != nil {
		return FacetPayload{}, err
	}

	rawItems, sourceID := selectSnapshotItems(snapshots, "intentions", "objectives")
	if rawItems == nil {
		if reqID, missingReq := missingRequiredPin(cut.SourcePins, []string{"intentions", "objectives"}); missingReq {
			return FacetPayload{}, NewError(DiagIncompleteHistory, fmt.Sprintf("missing required intention source %q", reqID), ErrUnavailable)
		}
		// Optional absence must be explicitly reflected via coverage rather than silent success.
		cov := defaultCoverageFromPins(cut.SourcePins, FacetIntentions, []string{"intentions", "objectives"})
		if len(cov) == 0 {
			cov = []SourceCoverage{{
				SourceID:   "intentions",
				Facet:      FacetIntentions,
				Required:   false,
				Status:     CoverageUnavailable,
				Reason:     "intention source absent from snapshot cut",
				Diagnostic: DiagUnavailable,
			}}
		}
		facet := IntentionFacet{
			Schema:        SchemaVersion,
			Subject:       cut.Subject,
			Partition:     cut.Partition,
			ConfigRef:     cut.ConfigRef,
			Objectives:    []IntentionEntry{},
			UnlinkedCount: 0,
			Coverage:      cov,
			ObservedAt:    cut.AsOf.UTC(),
		}
		canonical, err := canonicalMarshalJSON(facet)
		if err != nil {
			return FacetPayload{}, err
		}
		return FacetPayload{
			Schema:            SchemaVersion,
			Kind:              FacetIntentions,
			Subject:           cut.Subject,
			Partition:         cut.Partition,
			LogicalDigest:     domainSeparatedDigest(intentionFacetDomain, SchemaVersion, canonical),
			CanonicalJSON:     canonical,
			InputDependencies: collectPinDependencies(cut.SourcePins, []string{"intentions", "objectives"}),
		}, nil
	}

	var totalBytes int
	for _, item := range rawItems {
		totalBytes += len(item)
	}
	if limits.MaxSourceBytes > 0 && totalBytes > limits.MaxSourceBytes {
		return FacetPayload{}, NewError(DiagBudgetExceeded, "intention snapshot source bytes exceed limit", ErrBudgetExceeded)
	}

	if len(rawItems) == 1 {
		var cutIn IntentionCutInput
		if err := DecodeStrictJSON(rawItems[0], &cutIn); err == nil {
			if !cutIn.Audience.MatchesSubject(cut.Subject) || cutIn.Audience.PartitionKey() != cut.Partition {
				return FacetPayload{}, NewNotVisibleError()
			}
			for _, d := range cutIn.Declarations {
				if !d.Audience.Equal(cutIn.Audience) || objectiveCrossesAudience(d.Objective, cutIn.Audience) {
					return FacetPayload{}, NewNotVisibleError()
				}
			}
			if err := cutIn.Validate(); err != nil {
				return FacetPayload{}, err
			}
			_, payload, err := BuildIntentionFacet(ctx, cut, cutIn.Audience, cutIn.Declarations, cutIn.Index, cutIn.Coverage, limits)
			return payload, err
		}
	}

	if len(rawItems) > limits.MaxItems {
		return FacetPayload{}, NewError(DiagBudgetExceeded, fmt.Sprintf("snapshot %q item count exceeds limit", sourceID), ErrBudgetExceeded)
	}

	var aud Audience
	var decls []ObjectiveDeclaration
	for _, raw := range rawItems {
		var d ObjectiveDeclaration
		if err := DecodeStrictJSON(raw, &d); err != nil {
			return FacetPayload{}, err
		}
		if !d.Audience.MatchesSubject(cut.Subject) || d.Audience.PartitionKey() != cut.Partition || objectiveCrossesAudience(d.Objective, d.Audience) {
			return FacetPayload{}, NewNotVisibleError()
		}
		if len(decls) == 0 {
			aud = d.Audience
		} else if !d.Audience.Equal(aud) {
			return FacetPayload{}, NewNotVisibleError()
		}
		if err := d.Validate(); err != nil {
			return FacetPayload{}, err
		}
		decls = append(decls, d)
	}
	if len(decls) == 0 {
		return FacetPayload{}, NewError(DiagIncompleteHistory, "empty intention snapshot without audience binding", ErrInvalid)
	}
	_, payload, err := BuildIntentionFacet(ctx, cut, aud, decls, SourceTargetIndex{}, nil, limits)
	return payload, err
}

func buildExplicitLinks(decl ObjectiveDeclaration, obj Objective, index SourceTargetIndex) ([]SourceNativeLink, error) {
	type cand struct {
		role string
		id   string
	}
	var cands []cand
	if decl.GoalID != "" {
		cands = append(cands, cand{role: "goal", id: decl.GoalID})
	} else {
		cands = append(cands, cand{role: "goal", id: ""})
	}
	for _, p := range obj.PlanLinks {
		cands = append(cands, cand{role: "plan", id: p})
	}
	if len(obj.PlanLinks) == 0 {
		cands = append(cands, cand{role: "plan", id: ""})
	}
	for _, t := range obj.TaskLinks {
		cands = append(cands, cand{role: "nectere_task", id: t})
	}
	if len(obj.TaskLinks) == 0 {
		cands = append(cands, cand{role: "nectere_task", id: ""})
	}
	cands = append(cands, cand{role: "eventum_obligation", id: decl.EventumObligationID})
	if obj.DutyID != "" {
		cands = append(cands, cand{role: "duty", id: obj.DutyID})
	}
	if decl.ExperimentID != "" {
		cands = append(cands, cand{role: "experiment", id: decl.ExperimentID})
	}
	if decl.OutcomeID != "" {
		cands = append(cands, cand{role: "outcome", id: decl.OutcomeID})
	}

	links := make([]SourceNativeLink, 0, len(cands))
	for _, c := range cands {
		var targetPtr *ScopedTargetRef
		if c.id != "" {
			if found, ok := index.Lookup(c.role, c.id); ok {
				cp := found
				targetPtr = &cp
			}
		}
		ln, err := ResolveSourceJoin(c.role, c.id, targetPtr, decl.Audience, decl.HintNameOrTimeMatch)
		if err != nil {
			return nil, err
		}
		links = append(links, ln)
	}
	sort.Slice(links, func(i, j int) bool {
		if links[i].Role != links[j].Role {
			return links[i].Role < links[j].Role
		}
		return links[i].NativeID < links[j].NativeID
	})
	return links, nil
}

func normalizeObjectiveSlices(obj *Objective) {
	if obj.OwnerRefs == nil {
		obj.OwnerRefs = []Ref{}
	}
	if obj.PlanLinks == nil {
		obj.PlanLinks = []string{}
	}
	if obj.TaskLinks == nil {
		obj.TaskLinks = []string{}
	}
	sort.Strings(obj.PlanLinks)
	sort.Strings(obj.TaskLinks)
}

func normalizeCoverageSlice(cov []SourceCoverage, facet FacetKind) []SourceCoverage {
	out := make([]SourceCoverage, 0, len(cov))
	for _, c := range cov {
		if c.Facet == "" {
			c.Facet = facet
		}
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].SourceID < out[j].SourceID
	})
	return out
}

func defaultCoverageFromPins(pins []SourcePin, facet FacetKind, names []string) []SourceCoverage {
	out := []SourceCoverage{}
	for _, p := range pins {
		if slices.Contains(names, p.SourceID) {
			out = append(out, SourceCoverage{
				SourceID: p.SourceID,
				Facet:    facet,
				Required: p.Required,
				Status:   p.Coverage,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].SourceID < out[j].SourceID })
	return out
}

func collectPinDependencies(pins []SourcePin, names []string) []string {
	deps := []string{}
	for _, p := range pins {
		if slices.Contains(names, p.SourceID) {
			deps = append(deps, p.SourceID+"@"+p.Revision)
		}
	}
	sort.Strings(deps)
	return deps
}

func missingRequiredPin(pins []SourcePin, names []string) (string, bool) {
	for _, p := range pins {
		if slices.Contains(names, p.SourceID) && p.Required {
			return p.SourceID, true
		}
	}
	return "", false
}

func selectSnapshotItems(snapshots map[string][]json.RawMessage, keys ...string) ([]json.RawMessage, string) {
	for _, k := range keys {
		if items, ok := snapshots[k]; ok {
			return items, k
		}
	}
	return nil, ""
}

func clampPolicyStr(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	return "__invalid__"
}

func domainSeparatedDigest(domain string, version int, canonicalValue []byte) Digest {
	var buf bytes.Buffer
	buf.Grow(len(domain) + len(canonicalValue) + 16)
	domBytes, _ := json.Marshal(domain)
	buf.WriteByte('[')
	buf.Write(domBytes)
	buf.WriteByte(',')
	buf.WriteString(fmt.Sprintf("%d", version))
	buf.WriteByte(',')
	buf.Write(canonicalValue)
	buf.WriteByte(']')
	return DigestBytes(buf.Bytes())
}

// canonicalMarshalJSON encodes v as deterministic UTF-8 RFC 8785 JCS JSON
// (object keys sorted by UTF-16 code units, no HTML escaping, no extraneous
// whitespace).
func canonicalMarshalJSON(v any) ([]byte, error) {
	var rawBuf bytes.Buffer
	enc := json.NewEncoder(&rawBuf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(bytes.TrimSpace(rawBuf.Bytes())))
	dec.UseNumber()
	var parsed any
	if err := dec.Decode(&parsed); err != nil {
		return nil, err
	}
	var out bytes.Buffer
	if err := writeCanonicalValue(&out, parsed); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func writeCanonicalValue(buf *bytes.Buffer, v any) error {
	switch tv := v.(type) {
	case nil:
		buf.WriteString("null")
	case bool:
		if tv {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case json.Number:
		buf.WriteString(tv.String())
	case string:
		var sbuf bytes.Buffer
		enc := json.NewEncoder(&sbuf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(tv); err != nil {
			return err
		}
		buf.Write(bytes.TrimRight(sbuf.Bytes(), "\n"))
	case []any:
		buf.WriteByte('[')
		for i, item := range tv {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeCanonicalValue(buf, item); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(tv))
		for k := range tv {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool {
			return compareUTF16(keys[i], keys[j]) < 0
		})
		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeCanonicalValue(buf, k); err != nil {
				return err
			}
			buf.WriteByte(':')
			if err := writeCanonicalValue(buf, tv[k]); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	default:
		return NewError(DiagIncompatible, fmt.Sprintf("unsupported canonical JSON type %T", v), ErrInvalid)
	}
	return nil
}

func compareUTF16(a, b string) int {
	ua := utf16.Encode([]rune(a))
	ub := utf16.Encode([]rune(b))
	n := min(len(ua), len(ub))
	for i := 0; i < n; i++ {
		if ua[i] < ub[i] {
			return -1
		}
		if ua[i] > ub[i] {
			return 1
		}
	}
	if len(ua) < len(ub) {
		return -1
	}
	if len(ua) > len(ub) {
		return 1
	}
	return 0
}
