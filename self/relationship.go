package self

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
)

// Preference source classifications accepted by RelationshipFacet builders and
// normalized onto Preference.Kind.
const (
	PreferenceSourceExplicitInstruction   = "explicit_instruction"
	PreferenceSourceHistoricalInstruction = "historical_instruction"
	PreferenceSourceInferredPattern       = "inferred_pattern"

	// RelationshipSourceKey is the default snapshot key consumed by
	// RelationshipFacetBuilder.Reduce.
	RelationshipSourceKey = "relationships"

	relationshipFacetDigestDomain = "sui.facet.relationships/v1"
)

// ParsePreferenceKind maps canonical PreferenceKind values and source-style
// labels (explicit_instruction, historical_instruction, inferred_pattern) onto
// the frozen v1 PreferenceKind enum.
func ParsePreferenceKind(raw string) (PreferenceKind, error) {
	switch raw {
	case string(PreferenceExplicit), PreferenceSourceExplicitInstruction:
		return PreferenceExplicit, nil
	case string(PreferenceHistorical), PreferenceSourceHistoricalInstruction:
		return PreferenceHistorical, nil
	case string(PreferenceInferred), PreferenceSourceInferredPattern:
		return PreferenceInferred, nil
	default:
		return "", NewError(DiagIncompatible, fmt.Sprintf("unknown preference kind %q", raw), ErrInvalid)
	}
}

func preferenceKindRank(k PreferenceKind) int {
	switch k {
	case PreferenceExplicit:
		return 3
	case PreferenceHistorical:
		return 2
	case PreferenceInferred:
		return 1
	default:
		return 0
	}
}

// PreferenceDeclaration binds one attributed Preference to its exact Audience
// and optional supersession link prior to deterministic reduction.
type PreferenceDeclaration struct {
	Preference Preference `json:"preference"`
	Audience   Audience   `json:"audience"`
	SourceKind string     `json:"sourceKind,omitempty"`
	Supersedes *Ref       `json:"supersedes,omitempty"`
	Purpose    string     `json:"purpose,omitempty"`
	Revoked    bool       `json:"revoked,omitempty"`
}

// Validate checks declaration fields, optional SourceKind agreement,
// Audience validity, and optional Supersedes / Purpose consistency.
func (d PreferenceDeclaration) Validate() error {
	if err := firstErr(
		d.Preference.Validate(),
		d.Audience.Validate(),
		validateOptRef("preferenceDeclaration.supersedes", d.Supersedes),
		validateOptionalID("preferenceDeclaration.purpose", d.Purpose),
	); err != nil {
		return err
	}
	if d.Purpose != "" && d.Purpose != d.Audience.Purpose {
		return NewError(DiagConflict, "preferenceDeclaration.purpose disagrees with audience.purpose", ErrInvalid)
	}
	if d.SourceKind != "" {
		k, err := ParsePreferenceKind(d.SourceKind)
		if err != nil {
			return err
		}
		if d.Preference.Kind != k {
			return NewError(DiagConflict, fmt.Sprintf("preferenceDeclaration.sourceKind %q disagrees with kind %q", d.SourceKind, d.Preference.Kind), ErrInvalid)
		}
	}
	if d.Preference.ScopeRef != d.Audience.PartitionKey() {
		return NewError(DiagConflict, "preference.scopeRef does not match declaration audience partition", ErrInvalid)
	}
	if d.Supersedes != nil && d.Supersedes.ID == d.Preference.Source.ID && d.Supersedes.Revision == d.Preference.Source.Revision {
		return NewError(DiagConflict, "preference cannot supersede its own source ref", ErrConflict)
	}
	return nil
}

// Clone returns a defensive deep copy of d.
func (d PreferenceDeclaration) Clone() PreferenceDeclaration {
	d.Preference = d.Preference.Clone()
	d.Supersedes = d.Supersedes.Clone()
	return d
}

// RelationshipRecordInput supplies one attributed relationship entry and its
// scoped preference declarations to BuildRelationshipFacet.
type RelationshipRecordInput struct {
	Audience      Audience                `json:"audience"`
	Entry         RelationshipEntry       `json:"entry"`
	Preferences   []PreferenceDeclaration `json:"preferences"`
	Revoked       bool                    `json:"revoked,omitempty"`
	RevokedLabels []string                `json:"revokedLabels,omitempty"`
	RevokedRefIDs []string                `json:"revokedRefIds,omitempty"`
}

// Validate verifies audience isolation and structural invariants on r.
func (r RelationshipRecordInput) Validate() error {
	if err := firstErr(
		r.Audience.Validate(),
		r.Entry.Validate(),
		validateSlice("relationshipRecordInput.preferences", r.Preferences),
		validateIDSlice("relationshipRecordInput.revokedLabels", r.RevokedLabels),
		validateIDSlice("relationshipRecordInput.revokedRefIds", r.RevokedRefIDs),
	); err != nil {
		return err
	}
	if r.Entry.GrantsAuthority() {
		return NewError(DiagConflict, "relationship entry cannot grant authority", ErrUnauthorized)
	}
	part := r.Audience.PartitionKey()
	if r.Entry.ScopeRef != part {
		return NewError(DiagConflict, "relationship entry scopeRef does not match record audience", ErrInvalid)
	}
	for i, p := range r.Entry.Preferences {
		if p.ScopeRef != part {
			return NewError(DiagConflict, fmt.Sprintf("relationship entry preference[%d] scopeRef mismatch", i), ErrInvalid)
		}
	}
	return nil
}

// Clone returns a defensive deep copy of r.
func (r RelationshipRecordInput) Clone() RelationshipRecordInput {
	r.Entry = r.Entry.Clone()
	r.Preferences = cloneSlice(r.Preferences)
	r.RevokedLabels = slices.Clone(r.RevokedLabels)
	r.RevokedRefIDs = slices.Clone(r.RevokedRefIDs)
	return r
}

// RelationshipBuildInput specifies the trusted host partition and candidate
// relationship records for BuildRelationshipFacet.
type RelationshipBuildInput struct {
	Subject              Subject                   `json:"subject"`
	Audience             Audience                  `json:"audience"`
	Records              []RelationshipRecordInput `json:"records"`
	RevokedRecordIDs     []string                  `json:"revokedRecordIds,omitempty"`
	RevokedSourceIDs     []string                  `json:"revokedSourceIds,omitempty"`
	RevokedLabels        []string                  `json:"revokedLabels,omitempty"`
	Dependencies         []string                  `json:"dependencies,omitempty"`
	Coverage             CoverageStatus            `json:"coverage,omitempty"`
	StrictCrossScopeFail bool                      `json:"strictCrossScopeFail,omitempty"`
}

// Validate checks subject, audience, and revocation selector bounds.
func (in RelationshipBuildInput) Validate() error {
	if err := firstErr(
		in.Subject.Validate(),
		in.Audience.Validate(),
		validateIDSlice("relationshipBuildInput.revokedRecordIds", in.RevokedRecordIDs),
		validateIDSlice("relationshipBuildInput.revokedSourceIds", in.RevokedSourceIDs),
		validateIDSlice("relationshipBuildInput.revokedLabels", in.RevokedLabels),
		validateIDSlice("relationshipBuildInput.dependencies", in.Dependencies),
	); err != nil {
		return err
	}
	if !in.Audience.MatchesSubject(in.Subject) {
		return NewError(DiagConflict, "relationshipBuildInput audience subject mismatch", ErrUnauthorized)
	}
	if in.Coverage != "" {
		if err := in.Coverage.Validate(); err != nil {
			return err
		}
	}
	return nil
}

// RelationshipFacet is the pure, immutable, audience-partitioned Relationships
// facet (FacetRelationships). It NEVER grants contact consent or execution
// authority.
type RelationshipFacet struct {
	Schema               int                 `json:"schema"`
	Subject              Subject             `json:"subject"`
	Partition            string              `json:"partition"`
	Audience             Audience            `json:"audience"`
	Entries              []RelationshipEntry `json:"entries"`
	EffectivePreferences []Preference        `json:"effectivePreferences"`
	Conflicts            []Conflict          `json:"conflicts"`
	InputDependencies    []string            `json:"inputDependencies"`
	Coverage             CoverageStatus      `json:"coverage"`
}

// GrantsAuthority always returns false.
func (RelationshipFacet) GrantsAuthority() bool { return false }

// CanContact always returns false; relationship facts never grant contact permission.
func (RelationshipFacet) CanContact() bool { return false }

// Validate verifies schema, audience partition integrity, non-authority,
// suppression invariants on EffectivePreferences, and deterministic slice validity.
func (f RelationshipFacet) Validate() error {
	if err := firstErr(
		validateSchema("relationshipFacet", f.Schema),
		f.Subject.Validate(),
		f.Audience.Validate(),
		validateID("relationshipFacet.partition", f.Partition),
		validateSlice("relationshipFacet.entries", f.Entries),
		validateSlice("relationshipFacet.effectivePreferences", f.EffectivePreferences),
		validateSlice("relationshipFacet.conflicts", f.Conflicts),
		validateIDSlice("relationshipFacet.inputDependencies", f.InputDependencies),
		f.Coverage.Validate(),
	); err != nil {
		return err
	}
	if !f.Audience.MatchesSubject(f.Subject) {
		return NewError(DiagConflict, "relationshipFacet audience subject mismatch", ErrInvalid)
	}
	if f.Partition != f.Audience.PartitionKey() {
		return NewError(DiagConflict, "relationshipFacet partition mismatch", ErrInvalid)
	}
	for i, e := range f.Entries {
		if e.GrantsAuthority() {
			return NewError(DiagConflict, "relationshipFacet entry cannot grant authority", ErrUnauthorized)
		}
		if e.ScopeRef != f.Partition {
			return NewError(DiagConflict, fmt.Sprintf("relationshipFacet.entries[%d].scopeRef mismatch", i), ErrInvalid)
		}
		for j, p := range e.Preferences {
			if p.ScopeRef != f.Partition {
				return NewError(DiagConflict, fmt.Sprintf("relationshipFacet.entries[%d].preferences[%d].scopeRef mismatch", i, j), ErrInvalid)
			}
		}
	}
	for i, p := range f.EffectivePreferences {
		if p.Suppressed {
			return NewError(DiagConflict, fmt.Sprintf("relationshipFacet.effectivePreferences[%d] must not be suppressed", i), ErrConflict)
		}
		if p.ScopeRef != f.Partition {
			return NewError(DiagConflict, fmt.Sprintf("relationshipFacet.effectivePreferences[%d].scopeRef mismatch", i), ErrInvalid)
		}
	}
	return nil
}

// Clone returns a deep copy of f with non-nil slices.
func (f RelationshipFacet) Clone() RelationshipFacet {
	out := f
	if f.Entries == nil {
		out.Entries = []RelationshipEntry{}
	} else {
		out.Entries = cloneSlice(f.Entries)
	}
	if f.EffectivePreferences == nil {
		out.EffectivePreferences = []Preference{}
	} else {
		out.EffectivePreferences = cloneSlice(f.EffectivePreferences)
	}
	if f.Conflicts == nil {
		out.Conflicts = []Conflict{}
	} else {
		out.Conflicts = cloneSlice(f.Conflicts)
	}
	if f.InputDependencies == nil {
		out.InputDependencies = []string{}
	} else {
		out.InputDependencies = slices.Clone(f.InputDependencies)
	}
	return out
}

// Entry returns a defensive copy of the RelationshipEntry matching id within f.
func (f RelationshipFacet) Entry(id string) (RelationshipEntry, bool) {
	for _, e := range f.Entries {
		if e.ID == id {
			return e.Clone(), true
		}
	}
	return RelationshipEntry{}, false
}

// LookupEntry enforces exact Audience verification before lookup and returns
// identical NewNotVisibleError() for both cross-audience and nonexistent IDs
// (C10: prevents existence oracles).
func (f RelationshipFacet) LookupEntry(aud Audience, id string) (RelationshipEntry, error) {
	if err := aud.Validate(); err != nil {
		return RelationshipEntry{}, NewNotVisibleError()
	}
	if !aud.Equal(f.Audience) || aud.PartitionKey() != f.Partition || id == "" {
		return RelationshipEntry{}, NewNotVisibleError()
	}
	e, ok := f.Entry(id)
	if !ok {
		return RelationshipEntry{}, NewNotVisibleError()
	}
	return e, nil
}

// EffectivePreference returns the undisputed global winning Preference for
// (counterparty, key) in f from EffectivePreferences (verified against
// Entries ownership and blocking preference conflicts). Conflicting equal-rank
// preferences return (_, false) both before and after JSON round-trip.
func (f RelationshipFacet) EffectivePreference(counterparty, key string) (Preference, bool) {
	if counterparty == "" || key == "" {
		return Preference{}, false
	}
	owned := make(map[string]struct{})
	ownedRefs := make(map[string]struct{})
	for _, e := range f.Entries {
		if e.Counterparty != counterparty {
			continue
		}
		for _, p := range e.Preferences {
			if p.Key != key || p.Suppressed {
				continue
			}
			owned[prefIdentityKey(p)] = struct{}{}
			ownedRefs[refExactKey(p.Source)] = struct{}{}
		}
	}
	if len(owned) == 0 {
		return Preference{}, false
	}
	for _, c := range f.Conflicts {
		if !c.Blocking || c.Kind != "preference_conflict" {
			continue
		}
		for _, ref := range c.Refs {
			if _, hit := ownedRefs[refExactKey(ref)]; hit {
				return Preference{}, false
			}
		}
	}
	var best Preference
	var found bool
	for _, p := range f.EffectivePreferences {
		if p.Key != key || p.Suppressed {
			continue
		}
		if _, ok := owned[prefIdentityKey(p)]; !ok {
			continue
		}
		if !found || preferenceKindRank(p.Kind) > preferenceKindRank(best.Kind) ||
			(preferenceKindRank(p.Kind) == preferenceKindRank(best.Kind) && p.DeclaredAt.After(best.DeclaredAt)) {
			best = p.Clone()
			found = true
		}
	}
	return best, found
}

func prefIdentityKey(p Preference) string {
	return p.ID + "\x00" + p.Source.ID + "\x00" + p.Source.Revision + "\x00" + string(p.Source.Digest)
}

func refExactKey(r Ref) string {
	return r.ID + "\x00" + r.Revision + "\x00" + string(r.Digest)
}

// FacetPayload serializes f deterministically into RFC 8785 canonical JSON and
// computes its domain-separated SHA-256 LogicalDigest.
func (f RelationshipFacet) FacetPayload() (FacetPayload, error) {
	norm := f.normalizeForPayload()
	if err := norm.Validate(); err != nil {
		return FacetPayload{}, err
	}
	canon, digest, err := suiFacetCanonicalAndDigest(relationshipFacetDigestDomain, norm)
	if err != nil {
		return FacetPayload{}, err
	}
	payload := FacetPayload{
		Schema:            SchemaVersion,
		Kind:              FacetRelationships,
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

func (f RelationshipFacet) normalizeForPayload() RelationshipFacet {
	out := f.Clone()
	sort.Slice(out.Entries, func(i, j int) bool {
		if out.Entries[i].ID != out.Entries[j].ID {
			return out.Entries[i].ID < out.Entries[j].ID
		}
		return out.Entries[i].Counterparty < out.Entries[j].Counterparty
	})
	for idx := range out.Entries {
		sortPrefsDeterministic(out.Entries[idx].Preferences)
		sortRefsDeterministic(out.Entries[idx].InteractionRefs)
		out.Entries[idx].DisclosureLabels = relUniqueSortedStrings(out.Entries[idx].DisclosureLabels)
	}
	sortPrefsDeterministic(out.EffectivePreferences)
	sortConflictsDeterministic(out.Conflicts)
	out.InputDependencies = relUniqueSortedStrings(out.InputDependencies)
	return out
}

type relationshipFacetAlias RelationshipFacet

// UnmarshalJSON strictly decodes RelationshipFacet, rejecting unknown or
// wrong-case keys, duplicate keys, unexpected nulls, and trailing data.
func (f *RelationshipFacet) UnmarshalJSON(data []byte) error {
	var al relationshipFacetAlias
	if err := DecodeStrictJSON(data, &al); err != nil {
		return err
	}
	cand := RelationshipFacet(al)
	if err := cand.Validate(); err != nil {
		return err
	}
	*f = cand
	return nil
}

// BuildRelationshipFacet deterministically reduces attributed relationship
// records into an audience-isolated RelationshipFacet.
//
// Invariants enforced:
//   - Strict audience partitioning: unrelated foreign-audience records leave no
//     trace in entries, counts, dependencies, or digests (or fail closed when
//     StrictCrossScopeFail is true).
//   - Revoked records, sources, labels, and preferences are removed completely.
//   - Explicit operator preferences (explicit_instruction) strictly outrank
//     historical_instruction and inferred_pattern; any contradicting inferred
//     preference for the same key and purpose is suppressed (Suppressed=true).
//   - Inferred patterns can never supersede explicit or historical instructions.
//   - Relationships never grant contact or execution authority.
func BuildRelationshipFacet(ctx context.Context, input RelationshipBuildInput) (RelationshipFacet, error) {
	if err := ctx.Err(); err != nil {
		return RelationshipFacet{}, err
	}
	if err := input.Validate(); err != nil {
		return RelationshipFacet{}, err
	}
	part := input.Audience.PartitionKey()
	revRecs := relStringSet(input.RevokedRecordIDs)
	revSrcs := relStringSet(input.RevokedSourceIDs)
	revLbls := relStringSet(input.RevokedLabels)

	type mergedEntry struct {
		entry        RelationshipEntry
		prefs        map[string]prefItem
		interactions map[string]Ref
		labels       map[string]struct{}
	}
	byEntryID := make(map[string]*mergedEntry)
	seenDecls := make(map[string]PreferenceDeclaration)
	seenPrefs := make(map[string]prefItem)
	depSet := make(map[string]struct{})
	depSet["audience:"+part] = struct{}{}
	for _, d := range input.Dependencies {
		depSet[d] = struct{}{}
	}

	for idx, rawRec := range input.Records {
		if err := ctx.Err(); err != nil {
			return RelationshipFacet{}, err
		}
		if err := rawRec.Audience.Validate(); err != nil {
			return RelationshipFacet{}, fmt.Errorf("records[%d]: %w", idx, err)
		}
		if !rawRec.Audience.Equal(input.Audience) {
			if input.StrictCrossScopeFail {
				return RelationshipFacet{}, NewNotVisibleError()
			}
			// Drop unrelated hidden audience records before any accounting or
			// digest work so cross-audience existence never alters output (C10).
			continue
		}
		if err := validateRecordInScope(rawRec, part); err != nil {
			return RelationshipFacet{}, fmt.Errorf("records[%d]: %w", idx, err)
		}

		// Record-level revocation removal (never expose revoked traces).
		if rawRec.Revoked || relHasKey(revRecs, rawRec.Entry.ID) ||
			relHasAny(revLbls, rawRec.Entry.DisclosureLabels) ||
			relHasAny(relStringSet(rawRec.RevokedLabels), rawRec.Entry.DisclosureLabels) {
			continue
		}

		recRevRefs := relStringSet(rawRec.RevokedRefIDs)
		cur, exists := byEntryID[rawRec.Entry.ID]
		if !exists {
			cur = &mergedEntry{
				entry: RelationshipEntry{
					Schema:           SchemaVersion,
					ID:               rawRec.Entry.ID,
					Counterparty:     rawRec.Entry.Counterparty,
					AttributedRole:   rawRec.Entry.AttributedRole,
					ScopeRef:         part,
					Preferences:      []Preference{},
					InteractionRefs:  []Ref{},
					DisclosureLabels: []string{},
					Uncertainty:      rawRec.Entry.Uncertainty,
				},
				prefs:        make(map[string]prefItem),
				interactions: make(map[string]Ref),
				labels:       make(map[string]struct{}),
			}
			byEntryID[rawRec.Entry.ID] = cur
		} else {
			if cur.entry.Counterparty != rawRec.Entry.Counterparty ||
				cur.entry.AttributedRole != rawRec.Entry.AttributedRole ||
				cur.entry.Uncertainty != rawRec.Entry.Uncertainty {
				return RelationshipFacet{}, NewError(DiagConflict, fmt.Sprintf("conflicting duplicate relationship entry %q", rawRec.Entry.ID), ErrConflict)
			}
		}

		for _, iref := range rawRec.Entry.InteractionRefs {
			if relHasKey(revSrcs, iref.ID) || relHasKey(recRevRefs, iref.ID) {
				continue
			}
			rk := iref.ID + "@" + iref.Revision
			if prev, dup := cur.interactions[rk]; dup && !prev.Equal(iref) {
				return RelationshipFacet{}, NewError(DiagConflict, fmt.Sprintf("conflicting interaction ref %q on %q", rk, rawRec.Entry.ID), ErrConflict)
			}
			cur.interactions[rk] = iref
			depSet["ref:"+iref.ID+"@"+iref.Revision] = struct{}{}
		}
		for _, lbl := range rawRec.Entry.DisclosureLabels {
			cur.labels[lbl] = struct{}{}
			depSet["label:"+lbl] = struct{}{}
		}

		// Filter PreferenceDeclarations by audience FIRST before validating or
		// merging, and always preserve visible Entry.Preferences regardless of
		// foreign declarations (C10). Compare full normalized declarations across
		// copies so order permutations cannot change preference resolution.
		inScopeDecls := make([]PreferenceDeclaration, 0, len(rawRec.Preferences)+len(rawRec.Entry.Preferences))
		declaredByPK := make(map[string]PreferenceDeclaration, len(rawRec.Preferences)+len(rawRec.Entry.Preferences))
		for pidx, decl := range rawRec.Preferences {
			if err := decl.Audience.Validate(); err != nil {
				return RelationshipFacet{}, fmt.Errorf("records[%d].preferences[%d]: %w", idx, pidx, err)
			}
			if !decl.Audience.Equal(input.Audience) {
				if input.StrictCrossScopeFail {
					return RelationshipFacet{}, NewNotVisibleError()
				}
				continue
			}
			if err := decl.Validate(); err != nil {
				return RelationshipFacet{}, fmt.Errorf("records[%d].preferences[%d]: %w", idx, pidx, err)
			}
			norm := normalizePrefDecl(decl, part)
			pk := norm.Preference.ID + "@" + norm.Preference.Source.Revision
			if prev, dup := declaredByPK[pk]; dup {
				if !prefDeclsEqual(prev, norm) {
					return RelationshipFacet{}, NewError(DiagConflict, fmt.Sprintf("conflicting duplicate preference declaration %q", pk), ErrConflict)
				}
				continue
			}
			if prev, dup := seenDecls[pk]; dup && !prefDeclsEqual(prev, norm) {
				return RelationshipFacet{}, NewError(DiagConflict, fmt.Sprintf("conflicting duplicate preference %q", pk), ErrConflict)
			}
			declaredByPK[pk] = norm
			seenDecls[pk] = norm
			inScopeDecls = append(inScopeDecls, norm)
		}
		for _, p := range rawRec.Entry.Preferences {
			pk := p.ID + "@" + p.Source.Revision
			normP := p.Clone()
			normP.ScopeRef = part
			normP.DeclaredAt = normP.DeclaredAt.UTC()
			if prev, alreadyDeclared := declaredByPK[pk]; alreadyDeclared {
				if !normalizedPrefsEqual(prev.Preference, normP) {
					return RelationshipFacet{}, NewError(DiagConflict, fmt.Sprintf("conflicting duplicate preference %q", pk), ErrConflict)
				}
				continue
			}
			entryDecl := normalizePrefDecl(PreferenceDeclaration{
				Preference: normP,
				Audience:   rawRec.Audience,
			}, part)
			if prev, dup := seenDecls[pk]; dup && !prefDeclsEqual(prev, entryDecl) {
				return RelationshipFacet{}, NewError(DiagConflict, fmt.Sprintf("conflicting duplicate preference %q", pk), ErrConflict)
			}
			declaredByPK[pk] = entryDecl
			seenDecls[pk] = entryDecl
			inScopeDecls = append(inScopeDecls, entryDecl)
		}

		for pidx, decl := range inScopeDecls {
			if err := decl.Validate(); err != nil {
				return RelationshipFacet{}, fmt.Errorf("records[%d].preferences[%d]: %w", idx, pidx, err)
			}
			if decl.Revoked || relHasKey(revRecs, decl.Preference.ID) ||
				relHasKey(revSrcs, decl.Preference.Source.ID) ||
				relHasKey(recRevRefs, decl.Preference.Source.ID) {
				continue
			}
			p := decl.Preference.Clone()
			p.ScopeRef = part
			p.DeclaredAt = p.DeclaredAt.UTC()
			pk := p.ID + "@" + p.Source.Revision
			item := prefItem{
				entryID:      rawRec.Entry.ID,
				counterparty: rawRec.Entry.Counterparty,
				pref:         p,
				supersedes:   decl.Supersedes.Clone(),
			}
			if prev, dup := seenPrefs[pk]; dup {
				if !prefItemsEqual(prev, item) {
					return RelationshipFacet{}, NewError(DiagConflict, fmt.Sprintf("conflicting duplicate preference %q", pk), ErrConflict)
				}
				continue
			}
			seenPrefs[pk] = item
			cur.prefs[pk] = item
			depSet["pref:"+p.ID+"@"+p.Source.Revision] = struct{}{}
			depSet["src:"+p.Source.ID+"@"+p.Source.Revision] = struct{}{}
		}
	}

	// Collect all unrevoked preferences across entries so operator explicit
	// instructions on a key suppress contradicting inferred patterns for that
	// purpose, while also isolating unrelated counterparties.
	var allItems []*prefItem
	entryOrder := make([]string, 0, len(byEntryID))
	for id := range byEntryID {
		entryOrder = append(entryOrder, id)
	}
	sort.Strings(entryOrder)
	for _, id := range entryOrder {
		cur := byEntryID[id]
		pKeys := make([]string, 0, len(cur.prefs))
		for k := range cur.prefs {
			pKeys = append(pKeys, k)
		}
		sort.Strings(pKeys)
		for _, k := range pKeys {
			cp := cur.prefs[k]
			allItems = append(allItems, &cp)
		}
	}

	conflicts, err := resolvePreferencePrecedence(allItems, input.Audience.Principal)
	if err != nil {
		return RelationshipFacet{}, err
	}

	// Re-index resolved items back into their entries and build EffectivePreferences.
	resolvedByEntry := make(map[string][]Preference, len(byEntryID))
	effectiveByKey := make(map[string]prefItem)
	for _, it := range allItems {
		resolvedByEntry[it.entryID] = append(resolvedByEntry[it.entryID], it.pref.Clone())
		if it.pref.Suppressed || it.conflicted {
			continue
		}
		ek := it.counterparty + "\x00" + it.pref.Key
		curBest, ok := effectiveByKey[ek]
		if !ok || preferenceKindRank(it.pref.Kind) > preferenceKindRank(curBest.pref.Kind) ||
			(preferenceKindRank(it.pref.Kind) == preferenceKindRank(curBest.pref.Kind) && it.pref.DeclaredAt.After(curBest.pref.DeclaredAt)) {
			effectiveByKey[ek] = *it
		}
	}

	entries := make([]RelationshipEntry, 0, len(entryOrder))
	for _, id := range entryOrder {
		cur := byEntryID[id]
		e := cur.entry
		if prefs := resolvedByEntry[id]; len(prefs) > 0 {
			e.Preferences = prefs
			sortPrefsDeterministic(e.Preferences)
		}
		for _, iref := range cur.interactions {
			e.InteractionRefs = append(e.InteractionRefs, iref)
		}
		sortRefsDeterministic(e.InteractionRefs)
		for lbl := range cur.labels {
			e.DisclosureLabels = append(e.DisclosureLabels, lbl)
		}
		sort.Strings(e.DisclosureLabels)
		entries = append(entries, e)
	}

	effective := make([]Preference, 0, len(effectiveByKey))
	for _, it := range effectiveByKey {
		effective = append(effective, it.pref.Clone())
	}
	sortPrefsDeterministic(effective)
	sortConflictsDeterministic(conflicts)

	cov := input.Coverage
	if cov == "" {
		cov = CoverageComplete
	}
	facet := RelationshipFacet{
		Schema:               SchemaVersion,
		Subject:              input.Subject,
		Partition:            part,
		Audience:             input.Audience,
		Entries:              entries,
		EffectivePreferences: effective,
		Conflicts:            conflicts,
		InputDependencies:    relSetToSortedSlice(depSet),
		Coverage:             cov,
	}
	if err := facet.Validate(); err != nil {
		return RelationshipFacet{}, err
	}
	return facet, nil
}

func normalizePrefDecl(d PreferenceDeclaration, part string) PreferenceDeclaration {
	out := d.Clone()
	out.Preference.ScopeRef = part
	out.Preference.DeclaredAt = out.Preference.DeclaredAt.UTC()
	out.SourceKind = string(out.Preference.Kind)
	out.Purpose = out.Audience.Purpose
	return out
}

func optRefsEqual(a, b *Ref) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Equal(*b)
}

func normalizedPrefsEqual(a, b Preference) bool {
	return a.ID == b.ID &&
		a.Kind == b.Kind &&
		a.Key == b.Key &&
		a.Value == b.Value &&
		a.Source.Equal(b.Source) &&
		a.ScopeRef == b.ScopeRef &&
		a.DeclaredAt.UTC().Equal(b.DeclaredAt.UTC()) &&
		a.Suppressed == b.Suppressed
}

func prefDeclsEqual(a, b PreferenceDeclaration) bool {
	return a.Audience.Equal(b.Audience) &&
		a.Revoked == b.Revoked &&
		a.SourceKind == b.SourceKind &&
		a.Purpose == b.Purpose &&
		optRefsEqual(a.Supersedes, b.Supersedes) &&
		normalizedPrefsEqual(a.Preference, b.Preference)
}

func prefItemsEqual(a, b prefItem) bool {
	return a.entryID == b.entryID &&
		a.counterparty == b.counterparty &&
		optRefsEqual(a.supersedes, b.supersedes) &&
		normalizedPrefsEqual(a.pref, b.pref)
}

type prefItem struct {
	entryID      string
	counterparty string
	pref         Preference
	supersedes   *Ref
	superseded   bool
	conflicted   bool
}

func validateRecordInScope(r RelationshipRecordInput, part string) error {
	if err := firstErr(
		r.Entry.Validate(),
		validateIDSlice("relationshipRecordInput.revokedLabels", r.RevokedLabels),
		validateIDSlice("relationshipRecordInput.revokedRefIds", r.RevokedRefIDs),
	); err != nil {
		return err
	}
	if r.Entry.GrantsAuthority() {
		return NewError(DiagConflict, "relationship entry cannot grant authority", ErrUnauthorized)
	}
	if r.Entry.ScopeRef != part {
		return NewError(DiagConflict, "relationship entry scopeRef does not match record audience", ErrInvalid)
	}
	for i, p := range r.Entry.Preferences {
		if p.ScopeRef != part {
			return NewError(DiagConflict, fmt.Sprintf("relationship entry preference[%d] scopeRef mismatch", i), ErrInvalid)
		}
	}
	return nil
}

func resolvePreferencePrecedence(items []*prefItem, operatorPrincipal string) ([]Conflict, error) {
	if len(items) == 0 {
		return []Conflict{}, nil
	}
	// Index exact scoped Source refs (ID + Revision + Digest) once so validation
	// and cycle traversal resolve over identical edges with no stale fallbacks.
	byExactSource := make(map[string][]*prefItem, len(items))
	for _, it := range items {
		sk := refExactKey(it.pref.Source)
		byExactSource[sk] = append(byExactSource[sk], it)
	}

	// 1. Validate and apply explicit Supersedes links; require matching exact
	// Source ref, matching ScopeRef (if provided), matching Counterparty & Key,
	// no cycles, and no inferred preference superseding explicit/historical.
	resolvedTarget := make(map[*prefItem]*prefItem)
	for _, it := range items {
		if it.supersedes == nil {
			continue
		}
		cands := byExactSource[refExactKey(*it.supersedes)]
		if len(cands) == 0 {
			return nil, NewError(DiagIncompleteHistory, fmt.Sprintf("preference %q supersedes missing exact ref %q@%q", it.pref.ID, it.supersedes.ID, it.supersedes.Revision), ErrInvalid)
		}
		if len(cands) > 1 {
			return nil, NewError(DiagConflict, fmt.Sprintf("preference %q supersedes ambiguous ref %q@%q", it.pref.ID, it.supersedes.ID, it.supersedes.Revision), ErrConflict)
		}
		target := cands[0]
		if target == it {
			return nil, NewError(DiagConflict, fmt.Sprintf("preference %q cannot supersede itself", it.pref.ID), ErrConflict)
		}
		if it.supersedes.ScopeRef != "" && it.supersedes.ScopeRef != target.pref.ScopeRef {
			return nil, NewError(DiagConflict, fmt.Sprintf("preference %q supersession scopeRef mismatch", it.pref.ID), ErrConflict)
		}
		if target.pref.Source.ScopeRef != "" && it.supersedes.ScopeRef != "" && target.pref.Source.ScopeRef != it.supersedes.ScopeRef {
			return nil, NewError(DiagConflict, fmt.Sprintf("preference %q supersession source scopeRef mismatch", it.pref.ID), ErrConflict)
		}
		if target.counterparty != it.counterparty || target.pref.Key != it.pref.Key {
			return nil, NewError(DiagConflict, fmt.Sprintf("preference %q cannot supersede different counterparty or key (%s/%s vs %s/%s)", it.pref.ID, target.counterparty, target.pref.Key, it.counterparty, it.pref.Key), ErrConflict)
		}
		if preferenceKindRank(it.pref.Kind) < preferenceKindRank(target.pref.Kind) {
			return nil, NewError(DiagConflict, fmt.Sprintf("%s preference %q cannot supersede %s instruction %q", it.pref.Kind, it.pref.ID, target.pref.Kind, target.pref.ID), ErrUnauthorized)
		}
		if target.superseded {
			return nil, NewError(DiagConflict, fmt.Sprintf("forked preference supersession targeting %q", target.pref.ID), ErrConflict)
		}
		resolvedTarget[it] = target
		target.superseded = true
		target.pref.Suppressed = true
	}

	// Verify no cycles along the exact resolved Supersedes edges.
	for _, it := range items {
		seen := map[*prefItem]bool{it: true}
		cur := it
		for {
			next := resolvedTarget[cur]
			if next == nil {
				break
			}
			if seen[next] {
				return nil, NewError(DiagConflict, fmt.Sprintf("preference supersession cycle at %q", cur.pref.ID), ErrConflict)
			}
			seen[next] = true
			cur = next
		}
	}

	// 2. Collect operator-level explicit instructions per key so explicit
	// instructions from the operator principal suppress contradicting inferred
	// patterns across the same purpose partition, and per-counterparty explicit/
	// historical instructions suppress contradicting lower-rank preferences.
	operatorExplicitByKey := make(map[string][]*prefItem)
	byCounterpartyKey := make(map[string][]*prefItem)
	for _, it := range items {
		if it.superseded {
			continue
		}
		if it.pref.Kind == PreferenceExplicit && it.counterparty == operatorPrincipal {
			operatorExplicitByKey[it.pref.Key] = append(operatorExplicitByKey[it.pref.Key], it)
		}
		gk := it.counterparty + "\x00" + it.pref.Key
		byCounterpartyKey[gk] = append(byCounterpartyKey[gk], it)
	}

	// Suppress any inferred preference contradicted by an operator explicit instruction.
	for _, it := range items {
		if it.superseded || it.pref.Kind != PreferenceInferred {
			continue
		}
		for _, exp := range operatorExplicitByKey[it.pref.Key] {
			if exp.pref.Value != it.pref.Value {
				it.pref.Suppressed = true
				break
			}
		}
	}

	// 3. Enforce per-(counterparty, key) precedence and detect same-rank conflicts.
	conflicts := make([]Conflict, 0)
	groupKeys := make([]string, 0, len(byCounterpartyKey))
	for gk := range byCounterpartyKey {
		groupKeys = append(groupKeys, gk)
	}
	sort.Strings(groupKeys)

	for _, gk := range groupKeys {
		group := byCounterpartyKey[gk]
		maxRank := 0
		for _, it := range group {
			if r := preferenceKindRank(it.pref.Kind); r > maxRank {
				maxRank = r
			}
		}
		var topRank []*prefItem
		for _, it := range group {
			if preferenceKindRank(it.pref.Kind) == maxRank {
				topRank = append(topRank, it)
			}
		}
		// Any lower-rank preference whose value contradicts any top-rank
		// instruction is suppressed for this purpose.
		for _, it := range group {
			if preferenceKindRank(it.pref.Kind) >= maxRank {
				continue
			}
			for _, win := range topRank {
				if it.pref.Value != win.pref.Value {
					it.pref.Suppressed = true
					break
				}
			}
		}
		// Check whether active top-rank entries disagree on Value without Supersedes.
		distinctVals := make(map[string]struct{})
		var refs []Ref
		for _, it := range topRank {
			distinctVals[it.pref.Value] = struct{}{}
			refs = append(refs, it.pref.Source)
		}
		if len(distinctVals) > 1 {
			sortRefsDeterministic(refs)
			for _, it := range topRank {
				it.conflicted = true
			}
			conflicts = append(conflicts, Conflict{
				ID:       "pref-conflict-" + topRank[0].counterparty + "-" + topRank[0].pref.Key,
				Kind:     "preference_conflict",
				Facet:    FacetRelationships,
				Refs:     refs,
				Blocking: true,
				Reason:   fmt.Sprintf("unresolved conflicting %s preferences for key %q", topRank[0].pref.Kind, topRank[0].pref.Key),
			})
		}
	}

	return conflicts, nil
}

// RelationshipFacetBuilder implements FacetReducer for FacetRelationships.
type RelationshipFacetBuilder struct {
	Audience   Audience
	SourceKeys []string
}

// NewRelationshipFacetBuilder creates a pure FacetRelationships reducer bound
// to audience and optional snapshot source keys (defaulting to RelationshipSourceKey).
func NewRelationshipFacetBuilder(audience Audience, sourceKeys ...string) *RelationshipFacetBuilder {
	keys := slices.Clone(sourceKeys)
	if len(keys) == 0 {
		keys = []string{RelationshipSourceKey}
	}
	return &RelationshipFacetBuilder{Audience: audience, SourceKeys: keys}
}

// Kind returns FacetRelationships.
func (RelationshipFacetBuilder) Kind() FacetKind { return FacetRelationships }

// Reduce decodes snapshot items strictly and builds an immutable FacetPayload
// for cut.Subject and cut.Partition while honoring limits.
func (b RelationshipFacetBuilder) Reduce(ctx context.Context, cut Cut, snapshots map[string][]json.RawMessage, limits Limits) (FacetPayload, error) {
	if err := ctx.Err(); err != nil {
		return FacetPayload{}, err
	}
	if err := firstErr(cut.Validate(), b.Audience.Validate(), limits.Validate()); err != nil {
		return FacetPayload{}, err
	}
	if !b.Audience.MatchesSubject(cut.Subject) || b.Audience.PartitionKey() != cut.Partition {
		return FacetPayload{}, NewError(DiagConflict, "relationship reducer cut audience mismatch", ErrUnauthorized)
	}

	cov := CoverageComplete
	var records []RelationshipRecordInput
	var deps []string
	pinsBySource, err := resolveCutSourcePins(cut.SourcePins)
	if err != nil {
		return FacetPayload{}, err
	}

	rawBytesTotal := 0
	for _, sk := range b.SourceKeys {
		raws, present := snapshots[sk]
		for _, raw := range raws {
			rawBytesTotal += len(raw)
		}
		if limits.MaxSourceBytes > 0 && rawBytesTotal > limits.MaxSourceBytes {
			return FacetPayload{}, NewError(DiagBudgetExceeded, fmt.Sprintf("relationship snapshot bytes %d exceed maxSourceBytes %d", rawBytesTotal, limits.MaxSourceBytes), ErrBudgetExceeded)
		}
		group := pinsBySource[sk]
		srcCov, shouldRead, gdeps, err := resolveSourceGroupCoverage(sk, group, present, len(raws) > 0)
		if err != nil {
			return FacetPayload{}, err
		}
		deps = append(deps, gdeps...)
		cov = combineWorstCoverage(cov, srcCov)
		if !shouldRead {
			continue
		}
		bodies, err := extractValidatedSnapshotBodies(sk, raws)
		if err != nil {
			return FacetPayload{}, err
		}
		for i, body := range bodies {
			var rec RelationshipRecordInput
			if err := DecodeStrictJSON(body, &rec); err != nil {
				return FacetPayload{}, fmt.Errorf("%s[%d]: %w", sk, i, err)
			}
			records = append(records, rec)
		}
	}

	facet, err := BuildRelationshipFacet(ctx, RelationshipBuildInput{
		Subject:              cut.Subject,
		Audience:             b.Audience,
		Records:              records,
		Dependencies:         deps,
		Coverage:             cov,
		StrictCrossScopeFail: false,
	})
	if err != nil {
		return FacetPayload{}, err
	}
	if len(facet.Entries) > limits.MaxItems {
		return FacetPayload{}, NewError(DiagBudgetExceeded, fmt.Sprintf("relationship entries %d exceed maxItems %d", len(facet.Entries), limits.MaxItems), ErrBudgetExceeded)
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
		return FacetPayload{}, NewError(DiagBudgetExceeded, fmt.Sprintf("relationship facet payload %d bytes exceeds limit %d", len(payload.CanonicalJSON), maxBytes), ErrBudgetExceeded)
	}
	return payload, nil
}

type projectionResolvedEnvelope struct {
	SourceID   string          `json:"sourceId"`
	RecordKey  string          `json:"recordKey"`
	LogicalID  string          `json:"logicalId"`
	Version    Uint64Str       `json:"version"`
	Status     string          `json:"status,omitempty"`
	BodyDigest Digest          `json:"bodyDigest"`
	Body       json.RawMessage `json:"body"`
	Supersedes string          `json:"supersedes,omitempty"`
}

func resolveCutSourcePins(pins []SourcePin) (map[string][]SourcePin, error) {
	sorted := slices.Clone(pins)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].SourceID != sorted[j].SourceID {
			return sorted[i].SourceID < sorted[j].SourceID
		}
		return sorted[i].Placement < sorted[j].Placement
	})
	seen := make(map[string]struct{}, len(sorted))
	bySource := make(map[string][]SourcePin)
	for _, sp := range sorted {
		pk := SourcePlacementKey(sp.SourceID, sp.Placement)
		if _, dup := seen[pk]; dup {
			return nil, NewError(DiagConflict, fmt.Sprintf("duplicate source pin %q", pk), ErrConflict)
		}
		seen[pk] = struct{}{}
		if _, err := PlacementPrecedence(sp.Role); err != nil {
			return nil, err
		}
		bySource[sp.SourceID] = append(bySource[sp.SourceID], sp)
	}
	return bySource, nil
}

func sourcePinDep(sp SourcePin) string {
	dep := "source:" + SourcePlacementKey(sp.SourceID, sp.Placement) + "@" + sp.Revision
	if len(dep) <= MaxIDLen {
		return dep
	}
	return "pin:" + DigestBytes([]byte(dep)).Hex()[:32]
}

func resolveSourceGroupCoverage(sourceID string, group []SourcePin, present, hasRecords bool) (CoverageStatus, bool, []string, error) {
	if len(group) == 0 {
		if present {
			return "", false, nil, NewError(DiagIncompleteHistory, fmt.Sprintf("unpinned snapshot %q missing from cut.sourcePins", sourceID), ErrInvalid)
		}
		return CoverageMissing, false, nil, nil
	}
	statusRank := func(s CoverageStatus) int {
		switch s {
		case CoverageRevoked:
			return 6
		case CoverageConflict:
			return 5
		case CoveragePartial:
			return 4
		case CoverageStale:
			return 3
		case CoverageComplete:
			return 2
		case CoverageMissing:
			return 1
		default:
			return 0
		}
	}
	deps := make([]string, 0, len(group))
	required := false
	hasReadable := false
	maxRole := -1
	maxRoleComplete := false
	bestStatus := group[0].Coverage
	for _, sp := range group {
		deps = append(deps, sourcePinDep(sp))
		if sp.Required {
			required = true
			if sp.Coverage != CoverageComplete {
				diag := DiagIncompleteHistory
				if sp.Coverage == CoverageRevoked || sp.Coverage == CoverageConflict {
					diag = DiagConflict
				}
				return "", false, nil, NewError(diag, fmt.Sprintf("required source %q (%s) has coverage %q", sourceID, sp.Placement, sp.Coverage), ErrUnavailable)
			}
		}
		if sp.Coverage == CoverageComplete || sp.Coverage == CoveragePartial || sp.Coverage == CoverageStale {
			hasReadable = true
		}
		rank, err := PlacementPrecedence(sp.Role)
		if err != nil {
			return "", false, nil, err
		}
		if rank > maxRole {
			maxRole = rank
			maxRoleComplete = false
		}
		if rank == maxRole && sp.Coverage == CoverageComplete {
			maxRoleComplete = true
		}
		if statusRank(sp.Coverage) > statusRank(bestStatus) {
			bestStatus = sp.Coverage
		}
	}
	cov := bestStatus
	if len(group) > 1 && bestStatus == CoverageComplete && !maxRoleComplete {
		cov = CoveragePartial
	}
	if !present {
		if required {
			return "", false, nil, NewError(DiagIncompleteHistory, fmt.Sprintf("missing required snapshot %q", sourceID), ErrUnavailable)
		}
		if len(group) == 1 && !hasReadable {
			return cov, false, deps, nil
		}
		return CoverageMissing, false, deps, nil
	}
	if !hasReadable {
		if hasRecords {
			return "", false, nil, NewError(DiagIncompleteHistory, fmt.Sprintf("snapshot %q supplied records while placements have coverage %q", sourceID, cov), ErrUnavailable)
		}
		return cov, false, deps, nil
	}
	return cov, true, deps, nil
}

func combineWorstCoverage(cur, next CoverageStatus) CoverageStatus {
	if cur == "" {
		return next
	}
	severity := func(s CoverageStatus) int {
		switch s {
		case CoverageComplete:
			return 0
		case CoverageMissing:
			return 1
		case CoverageUnavailable:
			return 2
		case CoverageStale:
			return 3
		case CoveragePartial:
			return 4
		case CoverageConflict:
			return 5
		case CoverageRevoked:
			return 6
		default:
			return 7
		}
	}
	if severity(next) > severity(cur) {
		return next
	}
	return cur
}

func isProjectionEnvelopeKey(lowerKey string) (isEnv bool, isIngestedOnly bool) {
	switch lowerKey {
	case "sourceid", "recordkey", "logicalid", "version", "status", "bodydigest", "body", "supersedes":
		return true, false
	case "placement", "role", "seq", "lossy", "facets":
		return true, true
	default:
		return false, false
	}
}

func extractValidatedSnapshotBodies(sourceID string, raws []json.RawMessage) ([]json.RawMessage, error) {
	if len(raws) == 0 {
		return nil, nil
	}
	out := make([]json.RawMessage, 0, len(raws))
	for i, raw := range raws {
		var rawObj map[string]json.RawMessage
		if err := DecodeStrictJSON(raw, &rawObj); err != nil {
			return nil, fmt.Errorf("%s[%d]: %w", sourceID, i, err)
		}
		if rawObj == nil {
			return nil, NewError(DiagIncompatible, fmt.Sprintf("%s[%d]: expected JSON object, got null", sourceID, i), ErrInvalid)
		}
		isEnv := false
		isIngested := false
		for k := range rawObj {
			e, ing := isProjectionEnvelopeKey(strings.ToLower(k))
			if e {
				isEnv = true
			}
			if ing {
				isIngested = true
			}
		}
		if !isEnv {
			out = append(out, raw)
			continue
		}
		if isIngested {
			var rec IngestedRecord
			if err := DecodeStrictJSON(raw, &rec); err != nil {
				return nil, fmt.Errorf("%s[%d]: %w", sourceID, i, err)
			}
			if err := rec.Validate(); err != nil {
				return nil, fmt.Errorf("%s[%d]: %w", sourceID, i, err)
			}
			if rec.SourceID != sourceID {
				return nil, NewError(DiagConflict, fmt.Sprintf("%s[%d] envelope sourceId %q mismatches %q", sourceID, i, rec.SourceID, sourceID), ErrConflict)
			}
			canonBody, err := CanonicalizeRawJSON(rec.Body)
			if err != nil {
				return nil, fmt.Errorf("%s[%d].body: %w", sourceID, i, err)
			}
			if DigestBytes(canonBody) != rec.BodyDigest {
				return nil, NewError(DiagCorrupt, fmt.Sprintf("%s[%d] (%s): bodyDigest mismatch", sourceID, i, rec.RecordKey), ErrCorrupt)
			}
			if rec.Status == "deleted" {
				continue
			}
			out = append(out, canonBody)
			continue
		}
		var env projectionResolvedEnvelope
		if err := DecodeStrictJSON(raw, &env); err != nil {
			return nil, fmt.Errorf("%s[%d]: %w", sourceID, i, err)
		}
		if err := firstErr(
			checkIDs(
				[2]string{"envelope.sourceId", env.SourceID},
				[2]string{"envelope.recordKey", env.RecordKey},
				[2]string{"envelope.logicalId", env.LogicalID},
			),
			validateOptionalID("envelope.supersedes", env.Supersedes),
			wrapField("envelope.bodyDigest", env.BodyDigest.Validate()),
			validateRawJSON("envelope.body", env.Body, MaxObjectBytes),
		); err != nil {
			return nil, fmt.Errorf("%s[%d]: %w", sourceID, i, err)
		}
		if env.Status != "" && env.Status != "open" && env.Status != "closed" && env.Status != "deleted" {
			return nil, NewError(DiagIncompatible, fmt.Sprintf("%s[%d]: invalid status %q", sourceID, i, env.Status), ErrInvalid)
		}
		if env.Supersedes != "" && env.Supersedes == env.RecordKey {
			return nil, NewError(DiagConflict, fmt.Sprintf("%s[%d]: record %q supersedes itself", sourceID, i, env.RecordKey), ErrConflict)
		}
		if env.SourceID != sourceID {
			return nil, NewError(DiagConflict, fmt.Sprintf("%s[%d] envelope sourceId %q mismatches %q", sourceID, i, env.SourceID, sourceID), ErrConflict)
		}
		canonBody, err := CanonicalizeRawJSON(env.Body)
		if err != nil {
			return nil, fmt.Errorf("%s[%d].body: %w", sourceID, i, err)
		}
		if DigestBytes(canonBody) != env.BodyDigest {
			return nil, NewError(DiagCorrupt, fmt.Sprintf("%s[%d] (%s): bodyDigest mismatch", sourceID, i, env.RecordKey), ErrCorrupt)
		}
		if env.Status == "deleted" {
			continue
		}
		out = append(out, canonBody)
	}
	return out, nil
}

// -----------------------------------------------------------------------------
// Pure RFC 8785 JCS canonicalization & domain-separated digest helpers.
// -----------------------------------------------------------------------------

func suiFacetCanonicalAndDigest(domain string, v any) (json.RawMessage, Digest, error) {
	canonBytes, err := CanonicalJSON(v)
	if err != nil {
		return nil, "", err
	}
	canon := json.RawMessage(canonBytes)
	dig, err := DomainDigest(domain, uint32(SchemaVersion), canon)
	if err != nil {
		return nil, "", err
	}
	return canon, dig, nil
}

func sortPrefsDeterministic(xs []Preference) {
	sort.Slice(xs, func(i, j int) bool {
		if xs[i].Key != xs[j].Key {
			return xs[i].Key < xs[j].Key
		}
		ri, rj := preferenceKindRank(xs[i].Kind), preferenceKindRank(xs[j].Kind)
		if ri != rj {
			return ri > rj
		}
		if !xs[i].DeclaredAt.Equal(xs[j].DeclaredAt) {
			return xs[i].DeclaredAt.Before(xs[j].DeclaredAt)
		}
		if xs[i].ID != xs[j].ID {
			return xs[i].ID < xs[j].ID
		}
		return xs[i].Source.Revision < xs[j].Source.Revision
	})
}

func sortRefsDeterministic(xs []Ref) {
	sort.Slice(xs, func(i, j int) bool {
		if xs[i].ID != xs[j].ID {
			return xs[i].ID < xs[j].ID
		}
		if xs[i].Revision != xs[j].Revision {
			return xs[i].Revision < xs[j].Revision
		}
		return xs[i].Digest < xs[j].Digest
	})
}

func sortConflictsDeterministic(xs []Conflict) {
	sort.Slice(xs, func(i, j int) bool {
		if xs[i].ID != xs[j].ID {
			return xs[i].ID < xs[j].ID
		}
		return xs[i].Kind < xs[j].Kind
	})
}

func relUniqueSortedStrings(xs []string) []string {
	if len(xs) == 0 {
		return []string{}
	}
	cp := slices.Clone(xs)
	sort.Strings(cp)
	return slices.Compact(cp)
}

func relSetToSortedSlice(m map[string]struct{}) []string {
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

func relStringSet(xs []string) map[string]struct{} {
	if len(xs) == 0 {
		return nil
	}
	out := make(map[string]struct{}, len(xs))
	for _, x := range xs {
		out[x] = struct{}{}
	}
	return out
}

func relHasKey(m map[string]struct{}, k string) bool {
	if len(m) == 0 {
		return false
	}
	_, ok := m[k]
	return ok
}

func relHasAny(m map[string]struct{}, xs []string) bool {
	if len(m) == 0 || len(xs) == 0 {
		return false
	}
	for _, x := range xs {
		if _, ok := m[x]; ok {
			return true
		}
	}
	return false
}
