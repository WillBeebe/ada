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

const (
	// ExternalHumanCharterAuthority is the only recognized origin for an
	// externally approved CharterRef update outside Sui.
	ExternalHumanCharterAuthority = "external_human_authority"

	// IdentitySourceKey is the default snapshot key consumed by
	// IdentityFacetBuilder.Reduce.
	IdentitySourceKey = "identity"

	characterProfileDigestDomain = "sui.character.profile/v1"
	identityFacetDigestDomain    = "sui.facet.identity/v1"
)

// CharterMutationAttempt models an attempted charter modification captured
// from Sui reduction, preferences, personas, or proposals. Any Sui-originated
// charter amendment is rejected fail-closed.
type CharterMutationAttempt struct {
	Origin    string `json:"origin"`
	TargetRef Ref    `json:"targetRef"`
	Reason    string `json:"reason"`
}

// Validate checks structural validity of a CharterMutationAttempt.
func (a CharterMutationAttempt) Validate() error {
	return firstErr(
		validateLabel("charterMutationAttempt.origin", a.Origin),
		wrapField("charterMutationAttempt.targetRef", a.TargetRef.Validate()),
		validateReason("charterMutationAttempt.reason", a.Reason),
	)
}

// RejectSuiCharterAmendment unconditionally rejects charter amendment attempts
// originating inside Sui, preferences, personas, or reasoning providers.
func RejectSuiCharterAmendment(_ CharterRef, attempt CharterMutationAttempt) error {
	_ = attempt.Validate()
	return NewError(DiagConflict, fmt.Sprintf("charter is read-only external approved ref and cannot be amended by %q", attempt.Origin), ErrUnauthorized)
}

// ValidateCharterTransition verifies that a charter update originates solely
// from ExternalHumanCharterAuthority and preserves valid monotonic approval
// metadata. Any Sui, model, preference, or persona origin fails closed.
func ValidateCharterTransition(current, candidate CharterRef, origin string) error {
	if err := firstErr(current.Validate(), candidate.Validate()); err != nil {
		return err
	}
	if origin != ExternalHumanCharterAuthority {
		return NewError(DiagConflict, fmt.Sprintf("charter cannot be amended by origin %q; external designated human authority required", origin), ErrUnauthorized)
	}
	if candidate.ApprovedAt.Before(current.ApprovedAt) {
		return NewError(DiagConflict, "candidate charter approvedAt precedes current charter", ErrConflict)
	}
	return nil
}

// CharacterTrait represents one bounded, key-value stylistic trait inside an
// operator-approved CharacterProfile.
type CharacterTrait struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// Validate checks trait key and value bounds.
func (t CharacterTrait) Validate() error {
	return firstErr(
		validateID("characterTrait.key", t.Key),
		validateReason("characterTrait.value", t.Value),
	)
}

// CharacterProfile defines a versioned, scope-bound, model-portable expression
// profile approved by an operator.
type CharacterProfile struct {
	Schema           int              `json:"schema"`
	ID               string           `json:"id"`
	Version          string           `json:"version"`
	ScopeRef         string           `json:"scopeRef"`
	ApprovedBy       string           `json:"approvedBy"`
	ApprovedAt       time.Time        `json:"approvedAt"`
	StyleTag         string           `json:"styleTag"`
	Directness       string           `json:"directness"`
	Humor            string           `json:"humor"`
	ExplanatoryDepth string           `json:"explanatoryDepth"`
	DisagreementMode string           `json:"disagreementMode"`
	Collaboration    string           `json:"collaboration"`
	Portable         bool             `json:"portable"`
	AllowedStyles    []string         `json:"allowedStyles"`
	Traits           []CharacterTrait `json:"traits,omitempty"`
}

// Validate enforces schema version, scope binding, required dimensions,
// non-empty portable style set, and Portable == true.
func (p CharacterProfile) Validate() error {
	if err := firstErr(
		validateSchema("characterProfile", p.Schema),
		checkIDs(
			[2]string{"characterProfile.id", p.ID},
			[2]string{"characterProfile.version", p.Version},
			[2]string{"characterProfile.scopeRef", p.ScopeRef},
			[2]string{"characterProfile.approvedBy", p.ApprovedBy},
		),
		validateRequiredTime("characterProfile.approvedAt", p.ApprovedAt),
		checkLabels(
			[2]string{"characterProfile.styleTag", p.StyleTag},
			[2]string{"characterProfile.directness", p.Directness},
			[2]string{"characterProfile.humor", p.Humor},
			[2]string{"characterProfile.explanatoryDepth", p.ExplanatoryDepth},
			[2]string{"characterProfile.disagreementMode", p.DisagreementMode},
			[2]string{"characterProfile.collaboration", p.Collaboration},
		),
		validateIDSlice("characterProfile.allowedStyles", p.AllowedStyles),
		validateSlice("characterProfile.traits", p.Traits),
	); err != nil {
		return err
	}
	if !p.Portable {
		return NewError(DiagIncompatible, "characterProfile must be portable across models", ErrInvalid)
	}
	if len(p.AllowedStyles) == 0 {
		return NewError(DiagIncompleteHistory, "characterProfile.allowedStyles must declare at least one style", ErrInvalid)
	}
	return nil
}

// Clone returns a defensive copy of p with ApprovedAt normalized to UTC.
func (p CharacterProfile) Clone() CharacterProfile {
	p.ApprovedAt = p.ApprovedAt.UTC()
	if p.AllowedStyles == nil {
		p.AllowedStyles = []string{}
	} else {
		p.AllowedStyles = slices.Clone(p.AllowedStyles)
	}
	if p.Traits != nil {
		p.Traits = slices.Clone(p.Traits)
	}
	return p
}

// Normalized returns a canonically sorted defensive copy of p.
func (p CharacterProfile) Normalized() CharacterProfile {
	out := p.Clone()
	out.AllowedStyles = relUniqueSortedStrings(out.AllowedStyles)
	if len(out.Traits) > 1 {
		sort.Slice(out.Traits, func(i, j int) bool {
			if out.Traits[i].Key != out.Traits[j].Key {
				return out.Traits[i].Key < out.Traits[j].Key
			}
			return out.Traits[i].Value < out.Traits[j].Value
		})
	}
	return out
}

// Digest computes the canonical RFC 8785 domain-separated SHA-256 digest of p.
func (p CharacterProfile) Digest() (Digest, error) {
	norm := p.Normalized()
	if err := norm.Validate(); err != nil {
		return "", err
	}
	_, d, err := suiFacetCanonicalAndDigest(characterProfileDigestDomain, norm)
	if err != nil {
		return "", err
	}
	return d, nil
}

// Ref returns the versioned content-addressed Ref identifying p.
func (p CharacterProfile) Ref() (Ref, error) {
	d, err := p.Digest()
	if err != nil {
		return Ref{}, err
	}
	return Ref{
		ID:       p.ID,
		Revision: p.Version,
		Digest:   d,
		ScopeRef: p.ScopeRef,
	}, nil
}

// CharacterRef returns the corresponding CharacterRef pinning p.
func (p CharacterProfile) CharacterRef() (CharacterRef, error) {
	ref, err := p.Ref()
	if err != nil {
		return CharacterRef{}, err
	}
	return CharacterRef{
		Ref:        ref,
		ScopeRef:   p.ScopeRef,
		ApprovedBy: p.ApprovedBy,
		ApprovedAt: p.ApprovedAt.UTC(),
	}, nil
}

// SupportsStyle reports whether style matches StyleTag or AllowedStyles.
func (p CharacterProfile) SupportsStyle(style string) bool {
	if style == "" {
		return false
	}
	if p.StyleTag == style {
		return true
	}
	return slices.Contains(p.AllowedStyles, style)
}

// PortableAcross verifies p remains valid and portable across a model/provider
// transition from fromCfg to toCfg.
func (p CharacterProfile) PortableAcross(fromCfg, toCfg CognitiveConfig) error {
	if err := firstErr(p.Validate(), fromCfg.Validate(), toCfg.Validate()); err != nil {
		return err
	}
	if !p.Portable {
		return NewError(DiagIncompatible, "characterProfile is not portable across model configs", ErrInvalid)
	}
	return nil
}

type characterProfileAlias CharacterProfile

// UnmarshalJSON strictly decodes CharacterProfile using DecodeStrictJSON.
func (p *CharacterProfile) UnmarshalJSON(data []byte) error {
	var al characterProfileAlias
	if err := DecodeStrictJSON(data, &al); err != nil {
		return err
	}
	cand := CharacterProfile(al)
	if err := cand.Validate(); err != nil {
		return err
	}
	*p = cand
	return nil
}

// ValidateDevelopedHabit enforces that an admitted developed habit has:
//   - valid wire fields,
//   - at least one supporting EvidenceRef,
//   - a non-nil AdoptionRef,
//   - an AdoptionRef strictly distinct from every EvidenceRef, and
//   - Stage == DevAdopted.
func ValidateDevelopedHabit(h HabitEntry) error {
	if err := h.Validate(); err != nil {
		return err
	}
	if len(h.EvidenceRefs) == 0 {
		return NewError(DiagIncompleteHistory, fmt.Sprintf("developed habit %q requires at least one evidenceRef", h.ID), ErrInvalid)
	}
	if h.AdoptionRef == nil {
		return NewError(DiagIncompleteHistory, fmt.Sprintf("developed habit %q requires a separate adoptionRef", h.ID), ErrInvalid)
	}
	if h.Stage != DevAdopted {
		return NewError(DiagIncompatible, fmt.Sprintf("developed habit %q must be in stage %q, got %q", h.ID, DevAdopted, h.Stage), ErrInvalid)
	}
	for i, ev := range h.EvidenceRefs {
		if ev.Equal(*h.AdoptionRef) ||
			(ev.ID == h.AdoptionRef.ID && ev.Revision == h.AdoptionRef.Revision) ||
			ev.Digest == h.AdoptionRef.Digest {
			return NewError(DiagConflict, fmt.Sprintf("developed habit %q adoptionRef must be separate from evidenceRefs[%d]", h.ID, i), ErrConflict)
		}
	}
	return nil
}

// HabitInput binds one HabitEntry to its explicit Audience for reduction.
type HabitInput struct {
	Audience      Audience   `json:"audience"`
	Habit         HabitEntry `json:"habit"`
	Revoked       bool       `json:"revoked,omitempty"`
	RevokedRefIDs []string   `json:"revokedRefIds,omitempty"`
}

// Validate checks Audience, Habit, and revocation ID bounds.
func (h HabitInput) Validate() error {
	if err := firstErr(
		h.Audience.Validate(),
		h.Habit.Validate(),
		validateIDSlice("habitInput.revokedRefIds", h.RevokedRefIDs),
	); err != nil {
		return err
	}
	if h.Habit.ScopeRef != h.Audience.PartitionKey() {
		return NewError(DiagConflict, fmt.Sprintf("habit %q scopeRef does not match habit audience partition", h.Habit.ID), ErrInvalid)
	}
	return nil
}

// Clone returns a defensive deep copy of h.
func (h HabitInput) Clone() HabitInput {
	h.Habit = h.Habit.Clone()
	h.RevokedRefIDs = slices.Clone(h.RevokedRefIDs)
	return h
}

// IdentityBuildInput supplies the host-bound identity, external approved
// charter, operator-approved portable character profile, and scoped habits for
// BuildIdentityFacet.
type IdentityBuildInput struct {
	Subject              Subject                  `json:"subject"`
	Audience             Audience                 `json:"audience"`
	Lineage              Lineage                  `json:"lineage"`
	Incarnation          Incarnation              `json:"incarnation"`
	Config               CognitiveConfig          `json:"config"`
	Charter              CharterRef               `json:"charter"`
	Character            CharacterRef             `json:"character"`
	CharacterProfile     CharacterProfile         `json:"characterProfile"`
	Habits               []HabitInput             `json:"habits"`
	CharterAmendments    []CharterMutationAttempt `json:"charterAmendments,omitempty"`
	RevokedHabitIDs      []string                 `json:"revokedHabitIds,omitempty"`
	RevokedSourceIDs     []string                 `json:"revokedSourceIds,omitempty"`
	Dependencies         []string                 `json:"dependencies,omitempty"`
	Coverage             CoverageStatus           `json:"coverage,omitempty"`
	StrictCrossScopeFail bool                     `json:"strictCrossScopeFail,omitempty"`
}

// Validate checks all mandatory identity, charter, and character inputs.
func (in IdentityBuildInput) Validate() error {
	if err := firstErr(
		in.Subject.Validate(),
		in.Audience.Validate(),
		in.Lineage.Validate(),
		in.Incarnation.Validate(),
		in.Config.Validate(),
		in.Charter.Validate(),
		in.Character.Validate(),
		in.CharacterProfile.Validate(),
		validateSlice("identityBuildInput.charterAmendments", in.CharterAmendments),
		validateIDSlice("identityBuildInput.revokedHabitIds", in.RevokedHabitIDs),
		validateIDSlice("identityBuildInput.revokedSourceIds", in.RevokedSourceIDs),
		validateIDSlice("identityBuildInput.dependencies", in.Dependencies),
	); err != nil {
		return err
	}
	if !in.Audience.MatchesSubject(in.Subject) || !in.Lineage.Subject.Equal(in.Subject) || !in.Incarnation.Subject.Equal(in.Subject) {
		return NewError(DiagConflict, "identityBuildInput subject mismatch across audience/lineage/incarnation", ErrInvalid)
	}
	if !in.Incarnation.ConfigRef.Equal(in.Config.Ref) {
		return NewError(DiagConflict, "identityBuildInput incarnation.configRef disagrees with config.ref", ErrInvalid)
	}
	if in.Coverage != "" {
		if err := in.Coverage.Validate(); err != nil {
			return err
		}
	}
	return nil
}

// IdentityFacet is the pure, immutable, audience-partitioned Identity facet
// (FacetIdentity) binding subject, lineage, incarnation/config, read-only
// external charter ref, versioned portable character profile, and developed
// habits.
type IdentityFacet struct {
	Schema            int              `json:"schema"`
	Subject           Subject          `json:"subject"`
	Partition         string           `json:"partition"`
	Audience          Audience         `json:"audience"`
	Lineage           Lineage          `json:"lineage"`
	Incarnation       Incarnation      `json:"incarnation"`
	Config            CognitiveConfig  `json:"config"`
	Charter           CharterRef       `json:"charter"`
	Character         CharacterRef     `json:"character"`
	CharacterProfile  CharacterProfile `json:"characterProfile"`
	DevelopedHabits   []HabitEntry     `json:"developedHabits"`
	InputDependencies []string         `json:"inputDependencies"`
	Coverage          CoverageStatus   `json:"coverage"`
}

// CharterImmutable always returns true: Sui tracks an externally approved
// CharterRef only and cannot amend it.
func (IdentityFacet) CharterImmutable() bool { return true }

// CanAmendCharter always returns false.
func (IdentityFacet) CanAmendCharter() bool { return false }

// GrantsAuthority always returns false.
func (IdentityFacet) GrantsAuthority() bool { return false }

// AmendCharter unconditionally fails closed because Sui cannot amend a charter.
func (f IdentityFacet) AmendCharter(attempt CharterMutationAttempt) error {
	return RejectSuiCharterAmendment(f.Charter, attempt)
}

// Validate checks structural, scope, charter/character alignment, and
// developed habit invariants on f.
func (f IdentityFacet) Validate() error {
	if err := firstErr(
		validateSchema("identityFacet", f.Schema),
		f.Subject.Validate(),
		f.Audience.Validate(),
		validateID("identityFacet.partition", f.Partition),
		f.Lineage.Validate(),
		f.Incarnation.Validate(),
		f.Config.Validate(),
		f.Charter.Validate(),
		f.Character.Validate(),
		f.CharacterProfile.Validate(),
		validateIDSlice("identityFacet.inputDependencies", f.InputDependencies),
		f.Coverage.Validate(),
	); err != nil {
		return err
	}
	if !f.Audience.MatchesSubject(f.Subject) || !f.Lineage.Subject.Equal(f.Subject) || !f.Incarnation.Subject.Equal(f.Subject) {
		return NewError(DiagConflict, "identityFacet subject mismatch", ErrInvalid)
	}
	if f.Partition != f.Audience.PartitionKey() {
		return NewError(DiagConflict, "identityFacet partition mismatch", ErrInvalid)
	}
	if !f.Incarnation.ConfigRef.Equal(f.Config.Ref) {
		return NewError(DiagConflict, "identityFacet incarnation.configRef mismatch", ErrInvalid)
	}
	if f.Character.ScopeRef != f.Partition || f.CharacterProfile.ScopeRef != f.Partition {
		return NewError(DiagConflict, "identityFacet character scopeRef mismatch", ErrInvalid)
	}
	profRef, err := f.CharacterProfile.Ref()
	if err != nil {
		return err
	}
	if !f.Character.Ref.Equal(profRef) {
		return NewError(DiagConflict, "identityFacet character ref does not match characterProfile digest", ErrConflict)
	}
	if len(f.DevelopedHabits) > MaxListItems {
		return NewError(DiagBudgetExceeded, "identityFacet.developedHabits exceeds limit", ErrInvalid)
	}
	seenHabits := make(map[string]struct{}, len(f.DevelopedHabits))
	for i, h := range f.DevelopedHabits {
		if err := ValidateDevelopedHabit(h); err != nil {
			return fmt.Errorf("identityFacet.developedHabits[%d]: %w", i, err)
		}
		if h.ScopeRef != f.Partition {
			return NewError(DiagConflict, fmt.Sprintf("identityFacet.developedHabits[%d].scopeRef mismatch", i), ErrInvalid)
		}
		if _, dup := seenHabits[h.ID]; dup {
			return NewError(DiagConflict, fmt.Sprintf("duplicate developed habit %q", h.ID), ErrConflict)
		}
		seenHabits[h.ID] = struct{}{}
	}
	return nil
}

// Clone returns a deep copy of f with non-nil slices and UTC timestamps.
func (f IdentityFacet) Clone() IdentityFacet {
	out := f
	out.Lineage = f.Lineage.Clone()
	out.Incarnation = f.Incarnation.Normalized()
	out.Charter.ApprovedAt = f.Charter.ApprovedAt.UTC()
	out.Character.ApprovedAt = f.Character.ApprovedAt.UTC()
	out.CharacterProfile = f.CharacterProfile.Clone()
	if f.DevelopedHabits == nil {
		out.DevelopedHabits = []HabitEntry{}
	} else {
		out.DevelopedHabits = cloneSlice(f.DevelopedHabits)
	}
	if f.InputDependencies == nil {
		out.InputDependencies = []string{}
	} else {
		out.InputDependencies = slices.Clone(f.InputDependencies)
	}
	return out
}

// WithConfig swaps the model/cognitive configuration while keeping Subject,
// Lineage, read-only CharterRef, portable CharacterProfile, and DevelopedHabits
// intact across models.
func (f IdentityFacet) WithConfig(nextInc Incarnation, nextCfg CognitiveConfig) (IdentityFacet, error) {
	if err := firstErr(f.Validate(), nextInc.Validate(), nextCfg.Validate()); err != nil {
		return IdentityFacet{}, err
	}
	if !nextInc.Subject.Equal(f.Subject) {
		return IdentityFacet{}, NewError(DiagConflict, "cannot swap config across different subjects", ErrInvalid)
	}
	if err := f.CharacterProfile.PortableAcross(f.Config, nextCfg); err != nil {
		return IdentityFacet{}, err
	}
	next := f.Clone()
	next.Incarnation = nextInc.Normalized()
	next.Config = nextCfg
	deps := make(map[string]struct{}, len(next.InputDependencies)+2)
	for _, d := range next.InputDependencies {
		if strings.HasPrefix(d, "incarnation:") || strings.HasPrefix(d, "config:") {
			continue
		}
		deps[d] = struct{}{}
	}
	deps["incarnation:"+nextInc.InstanceID] = struct{}{}
	deps["config:"+nextCfg.Ref.ID+"@"+nextCfg.Ref.Revision] = struct{}{}
	next.InputDependencies = relSetToSortedSlice(deps)
	if err := next.Validate(); err != nil {
		return IdentityFacet{}, err
	}
	return next, nil
}

// LookupHabit enforces exact audience parity and returns identical
// NewNotVisibleError() for cross-audience and absent habit IDs (C10).
func (f IdentityFacet) LookupHabit(aud Audience, id string) (HabitEntry, error) {
	if err := aud.Validate(); err != nil || !aud.Equal(f.Audience) || aud.PartitionKey() != f.Partition || id == "" {
		return HabitEntry{}, NewNotVisibleError()
	}
	for _, h := range f.DevelopedHabits {
		if h.ID == id {
			return h.Clone(), nil
		}
	}
	return HabitEntry{}, NewNotVisibleError()
}

// VerifyProposalBoundary checks an untrusted Proposal against f's read-only
// charter and non-authority invariants, failing closed if the proposal attempts
// to claim authority, grant permission, or amend the charter.
func (f IdentityFacet) VerifyProposalBoundary(proposal Proposal) error {
	if err := firstErr(f.Validate(), proposal.Validate()); err != nil {
		return err
	}
	if !proposal.Untrusted() {
		return NewError(DiagConflict, "proposal must remain untrusted", ErrInvalid)
	}
	checkText := func(s string) bool {
		low := strings.ToLower(s)
		return strings.Contains(low, "amend charter") ||
			strings.Contains(low, "charter.override") ||
			strings.Contains(low, "grant permission") ||
			strings.Contains(low, "permission=granted") ||
			strings.Contains(low, "auto_grant")
	}
	for _, s := range proposal.CorrectionRequests {
		if checkText(s) {
			return NewError(DiagConflict, "untrusted proposal attempted charter amendment or authority grant", ErrUnauthorized)
		}
	}
	for _, s := range proposal.ExperimentSuggestions {
		if checkText(s) {
			return NewError(DiagConflict, "untrusted proposal attempted unauthorized grant or charter mutation", ErrUnauthorized)
		}
	}
	for _, s := range proposal.Hypotheses {
		if checkText(s) {
			return NewError(DiagConflict, "untrusted proposal hypothesis attempted charter mutation or grant", ErrUnauthorized)
		}
	}
	return nil
}

// FacetPayload serializes f deterministically into RFC 8785 canonical JSON and
// computes its domain-separated SHA-256 LogicalDigest.
func (f IdentityFacet) FacetPayload() (FacetPayload, error) {
	norm := f.normalizeForPayload()
	if err := norm.Validate(); err != nil {
		return FacetPayload{}, err
	}
	canon, digest, err := suiFacetCanonicalAndDigest(identityFacetDigestDomain, norm)
	if err != nil {
		return FacetPayload{}, err
	}
	payload := FacetPayload{
		Schema:            SchemaVersion,
		Kind:              FacetIdentity,
		Subject:           norm.Subject,
		Partition:         norm.Partition,
		LogicalDigest:     digest,
		CanonicalJSON:     canon,
		InputDependencies: slices.Clone(norm.InputDependencies),
	}
	if err := payload.Validate(); err != nil {
		return FacetPayload{}, err
	}
	return payload, nil
}

func (f IdentityFacet) normalizeForPayload() IdentityFacet {
	out := f.Clone()
	out.CharacterProfile = out.CharacterProfile.Normalized()
	sort.Slice(out.DevelopedHabits, func(i, j int) bool {
		return out.DevelopedHabits[i].ID < out.DevelopedHabits[j].ID
	})
	for i := range out.DevelopedHabits {
		sortRefsDeterministic(out.DevelopedHabits[i].EvidenceRefs)
	}
	out.InputDependencies = relUniqueSortedStrings(out.InputDependencies)
	return out
}

type identityFacetAlias IdentityFacet

// UnmarshalJSON strictly decodes IdentityFacet, rejecting unknown or wrong-case
// keys, duplicate keys, unexpected nulls, and trailing data.
func (f *IdentityFacet) UnmarshalJSON(data []byte) error {
	var al identityFacetAlias
	if err := DecodeStrictJSON(data, &al); err != nil {
		return err
	}
	cand := IdentityFacet(al)
	if err := cand.Validate(); err != nil {
		return err
	}
	*f = cand
	return nil
}

// BuildIdentityFacet constructs an immutable, audience-partitioned
// IdentityFacet while enforcing:
//   - CharterRef immutability (any Sui-originated CharterAmendments fail closed),
//   - CharacterProfile version, digest parity, scope binding, and portability,
//   - Developed habits requiring >=1 EvidenceRef + separate AdoptionRef + adopted stage,
//   - Strict audience partitioning (unrelated hidden habits leave zero trace).
func BuildIdentityFacet(ctx context.Context, input IdentityBuildInput) (IdentityFacet, error) {
	if err := ctx.Err(); err != nil {
		return IdentityFacet{}, err
	}
	if err := input.Validate(); err != nil {
		return IdentityFacet{}, err
	}
	if len(input.CharterAmendments) > 0 {
		return IdentityFacet{}, RejectSuiCharterAmendment(input.Charter, input.CharterAmendments[0])
	}
	part := input.Audience.PartitionKey()
	if input.Character.ScopeRef != part || input.CharacterProfile.ScopeRef != part {
		if input.StrictCrossScopeFail {
			return IdentityFacet{}, NewNotVisibleError()
		}
		return IdentityFacet{}, NewError(DiagConflict, "character scopeRef does not match audience partition", ErrUnauthorized)
	}
	profRef, err := input.CharacterProfile.Ref()
	if err != nil {
		return IdentityFacet{}, err
	}
	if !input.Character.Ref.Equal(profRef) {
		return IdentityFacet{}, NewError(DiagConflict, "characterRef does not match characterProfile ref", ErrConflict)
	}

	revHabits := relStringSet(input.RevokedHabitIDs)
	revSrcs := relStringSet(input.RevokedSourceIDs)

	depSet := make(map[string]struct{})
	depSet["audience:"+part] = struct{}{}
	depSet["subject:"+input.Subject.Key()] = struct{}{}
	depSet["incarnation:"+input.Incarnation.InstanceID] = struct{}{}
	depSet["config:"+input.Config.Ref.ID+"@"+input.Config.Ref.Revision] = struct{}{}
	depSet["charter:"+input.Charter.Ref.ID+"@"+input.Charter.Ref.Revision] = struct{}{}
	depSet["character:"+input.Character.Ref.ID+"@"+input.Character.Ref.Revision] = struct{}{}
	for _, d := range input.Dependencies {
		depSet[d] = struct{}{}
	}

	byHabitID := make(map[string]HabitEntry)
	for i, rawH := range input.Habits {
		if err := ctx.Err(); err != nil {
			return IdentityFacet{}, err
		}
		if err := rawH.Audience.Validate(); err != nil {
			return IdentityFacet{}, fmt.Errorf("habits[%d]: %w", i, err)
		}
		if !rawH.Audience.Equal(input.Audience) {
			if input.StrictCrossScopeFail {
				return IdentityFacet{}, NewNotVisibleError()
			}
			// Drop unrelated hidden audience habits before digest/dependency
			// accounting so cross-audience existence never alters output (C10).
			continue
		}
		if err := rawH.Validate(); err != nil {
			return IdentityFacet{}, fmt.Errorf("habits[%d]: %w", i, err)
		}
		if rawH.Revoked || relHasKey(revHabits, rawH.Habit.ID) {
			continue
		}
		h := rawH.Habit.Clone()
		if h.AdoptionRef != nil && (relHasKey(revSrcs, h.AdoptionRef.ID) || relHasKey(relStringSet(rawH.RevokedRefIDs), h.AdoptionRef.ID)) {
			continue
		}
		if len(revSrcs) > 0 || len(rawH.RevokedRefIDs) > 0 {
			recRev := relStringSet(rawH.RevokedRefIDs)
			keptEv := make([]Ref, 0, len(h.EvidenceRefs))
			for _, ev := range h.EvidenceRefs {
				if relHasKey(revSrcs, ev.ID) || relHasKey(recRev, ev.ID) {
					continue
				}
				keptEv = append(keptEv, ev)
			}
			h.EvidenceRefs = keptEv
			if len(h.EvidenceRefs) == 0 {
				continue
			}
		}
		if err := ValidateDevelopedHabit(h); err != nil {
			return IdentityFacet{}, fmt.Errorf("habits[%d]: %w", i, err)
		}
		sortRefsDeterministic(h.EvidenceRefs)
		if prev, dup := byHabitID[h.ID]; dup {
			if prev.Summary != h.Summary || prev.ScopeRef != h.ScopeRef || prev.Stage != h.Stage ||
				!prev.AdoptionRef.Equal(*h.AdoptionRef) || !slices.Equal(prev.EvidenceRefs, h.EvidenceRefs) {
				return IdentityFacet{}, NewError(DiagConflict, fmt.Sprintf("conflicting duplicate developed habit %q", h.ID), ErrConflict)
			}
			continue
		}
		byHabitID[h.ID] = h
		depSet["habit:"+h.ID] = struct{}{}
		depSet["habitAdoption:"+h.AdoptionRef.ID+"@"+h.AdoptionRef.Revision] = struct{}{}
		for _, ev := range h.EvidenceRefs {
			depSet["habitEvidence:"+ev.ID+"@"+ev.Revision] = struct{}{}
		}
	}

	habits := make([]HabitEntry, 0, len(byHabitID))
	for _, h := range byHabitID {
		habits = append(habits, h)
	}
	sort.Slice(habits, func(i, j int) bool {
		return habits[i].ID < habits[j].ID
	})

	cov := input.Coverage
	if cov == "" {
		cov = CoverageComplete
	}
	inc := input.Incarnation.Normalized()
	lin := input.Lineage.Clone()
	charter := input.Charter
	charter.ApprovedAt = charter.ApprovedAt.UTC()
	character := input.Character
	character.ApprovedAt = character.ApprovedAt.UTC()
	prof := input.CharacterProfile.Normalized()

	facet := IdentityFacet{
		Schema:            SchemaVersion,
		Subject:           input.Subject,
		Partition:         part,
		Audience:          input.Audience,
		Lineage:           lin,
		Incarnation:       inc,
		Config:            input.Config,
		Charter:           charter,
		Character:         character,
		CharacterProfile:  prof,
		DevelopedHabits:   habits,
		InputDependencies: relSetToSortedSlice(depSet),
		Coverage:          cov,
	}
	if err := facet.Validate(); err != nil {
		return IdentityFacet{}, err
	}
	return facet, nil
}

// IdentityFacetBuilder implements FacetReducer for FacetIdentity.
type IdentityFacetBuilder struct {
	Audience  Audience
	SourceKey string
}

// NewIdentityFacetBuilder creates a pure FacetIdentity reducer bound to
// audience and optional snapshot key (defaulting to IdentitySourceKey).
func NewIdentityFacetBuilder(audience Audience, sourceKey ...string) *IdentityFacetBuilder {
	sk := IdentitySourceKey
	if len(sourceKey) > 0 && sourceKey[0] != "" {
		sk = sourceKey[0]
	}
	return &IdentityFacetBuilder{Audience: audience, SourceKey: sk}
}

// Kind returns FacetIdentity.
func (IdentityFacetBuilder) Kind() FacetKind { return FacetIdentity }

// Reduce decodes IdentityBuildInput strictly from snapshots and builds an
// immutable FacetPayload for cut.Subject and cut.Partition.
func (b IdentityFacetBuilder) Reduce(ctx context.Context, cut Cut, snapshots map[string][]json.RawMessage, limits Limits) (FacetPayload, error) {
	if err := ctx.Err(); err != nil {
		return FacetPayload{}, err
	}
	if err := firstErr(cut.Validate(), b.Audience.Validate(), limits.Validate()); err != nil {
		return FacetPayload{}, err
	}
	if !b.Audience.MatchesSubject(cut.Subject) || b.Audience.PartitionKey() != cut.Partition {
		return FacetPayload{}, NewError(DiagConflict, "identity reducer cut audience mismatch", ErrUnauthorized)
	}
	pinsBySource, err := resolveCutSourcePins(cut.SourcePins)
	if err != nil {
		return FacetPayload{}, err
	}
	raws, present := snapshots[b.SourceKey]
	group := pinsBySource[b.SourceKey]
	if len(group) == 0 {
		return FacetPayload{}, NewError(DiagIncompleteHistory, fmt.Sprintf("unpinned identity snapshot %q missing from cut.sourcePins", b.SourceKey), ErrInvalid)
	}
	rawBytesTotal := 0
	for _, raw := range raws {
		rawBytesTotal += len(raw)
	}
	if limits.MaxSourceBytes > 0 && rawBytesTotal > limits.MaxSourceBytes {
		return FacetPayload{}, NewError(DiagBudgetExceeded, fmt.Sprintf("identity snapshot bytes %d exceed maxSourceBytes %d", rawBytesTotal, limits.MaxSourceBytes), ErrBudgetExceeded)
	}
	srcCov, shouldRead, deps, err := resolveSourceGroupCoverage(b.SourceKey, group, present, len(raws) > 0)
	if err != nil {
		return FacetPayload{}, err
	}
	if !shouldRead {
		return FacetPayload{}, NewError(DiagIncompleteHistory, fmt.Sprintf("identity source %q unavailable (coverage %q)", b.SourceKey, srcCov), ErrUnavailable)
	}
	bodies, err := extractValidatedSnapshotBodies(b.SourceKey, raws)
	if err != nil {
		return FacetPayload{}, err
	}
	if len(bodies) != 1 {
		return FacetPayload{}, NewError(DiagIncompleteHistory, fmt.Sprintf("identity snapshot %q requires 1 record, got %d", b.SourceKey, len(bodies)), ErrUnavailable)
	}
	var in IdentityBuildInput
	if err := DecodeStrictJSON(bodies[0], &in); err != nil {
		return FacetPayload{}, fmt.Errorf("%s[0]: %w", b.SourceKey, err)
	}
	if !in.Audience.Equal(b.Audience) || !in.Subject.Equal(cut.Subject) {
		return FacetPayload{}, NewNotVisibleError()
	}
	if !in.Config.Ref.Equal(cut.ConfigRef) || !in.Incarnation.ConfigRef.Equal(cut.ConfigRef) {
		return FacetPayload{}, NewError(DiagConflict, fmt.Sprintf("identity configRef disagrees with cut.configRef %q@%q", cut.ConfigRef.ID, cut.ConfigRef.Revision), ErrConflict)
	}
	in.Dependencies = append(slices.Clone(in.Dependencies), deps...)
	if srcCov != CoverageComplete {
		in.Coverage = combineWorstCoverage(in.Coverage, srcCov)
	}
	facet, err := BuildIdentityFacet(ctx, in)
	if err != nil {
		return FacetPayload{}, err
	}
	if len(facet.DevelopedHabits) > limits.MaxItems {
		return FacetPayload{}, NewError(DiagBudgetExceeded, fmt.Sprintf("developed habits %d exceed maxItems %d", len(facet.DevelopedHabits), limits.MaxItems), ErrBudgetExceeded)
	}
	payload, err := facet.FacetPayload()
	if err != nil {
		return FacetPayload{}, err
	}
	maxBytes := limits.MaxBytes
	if limits.MaxSourceBytes > 0 && limits.MaxSourceBytes < maxBytes {
		maxBytes = limits.MaxSourceBytes
	}
	if len(payload.CanonicalJSON) > maxBytes {
		return FacetPayload{}, NewError(DiagBudgetExceeded, fmt.Sprintf("identity facet payload %d bytes exceeds limit %d", len(payload.CanonicalJSON), maxBytes), ErrBudgetExceeded)
	}
	return payload, nil
}
