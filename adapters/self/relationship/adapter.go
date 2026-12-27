// Package relationship implements Catena Ada's strictly read-only Sui
// relationship adapter over github.com/WillBeebe/mater/memory.
//
// It enforces:
//   - Zero mutation capability (narrow MemoryReader port with read methods only),
//   - Strict GrantsAuthority() == false and HistoricalOnly == true checks on every
//     mater/memory.Relationship,
//   - Exact 6-tuple Sui Audience isolation (Tenant, Subject, Principal,
//     Conversation, Purpose, Task) on both Relationship and Evidence records
//     (preventing empty-Purpose/empty-Task wildcard leaks), and
//   - Complete removal of revoked records and cross-task backing evidence.
package relationship

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater/memory"
)

// Metadata keys optionally attached to attributed mater/memory.Evidence records
// to declare scoped operator preferences or inferred patterns.
const (
	MetaPrefKey            = "sui.preference.key"
	MetaPrefValue          = "sui.preference.value"
	MetaPrefKind           = "sui.preference.kind"
	MetaPrefID             = "sui.preference.id"
	MetaPrefCounterparty   = "sui.preference.counterparty"
	MetaPrefPurpose        = "sui.preference.purpose"
	MetaPrefSupersedesID   = "sui.preference.supersedes.id"
	MetaPrefSupersedesRev  = "sui.preference.supersedes.revision"
	MetaPrefSupersedesDig  = "sui.preference.supersedes.digest"
	MetaUncertainty        = "sui.relationship.uncertainty"
	MetaAttributedRole     = "sui.relationship.role"
	MetaDisclosureLabelSep = ","
)

// MemoryReader is the strictly read-only subset of mater/memory.Engine required
// by the relationship adapter. Both *memory.Store and *memory.FileStore satisfy
// it without exposing any write, build, activate, rollback, or revoke methods.
type MemoryReader interface {
	Identity() (tenant, subject string)
	CurrentPin() (string, bool)
	QueryRelationships(audience memory.Audience, pin string) ([]memory.Relationship, error)
	QueryEvidence(audience memory.Audience, pin string) ([]memory.Evidence, error)
	Revocations() []memory.Revocation
}

// Adapter reads attributed relationships and preferences from a MemoryReader for
// one exact Sui Audience and pinned memory generation.
type Adapter struct {
	mem MemoryReader
}

// NewAdapter constructs a read-only relationship Adapter over mem.
func NewAdapter(mem MemoryReader) (*Adapter, error) {
	if mem == nil {
		return nil, self.NewError(self.DiagUnavailable, "relationship adapter requires non-nil MemoryReader", self.ErrUnavailable)
	}
	return &Adapter{mem: mem}, nil
}

// ReadInput queries mem for the exact audience and pin, checks
// GrantsAuthority() == false and HistoricalOnly == true on every returned
// mater/memory.Relationship, enforces exact 6-tuple Audience parity (including
// Task and Purpose), strips revoked items, and constructs a self.RelationshipBuildInput.
func (a *Adapter) ReadInput(ctx context.Context, audience self.Audience, pin string, limits self.Limits) (self.RelationshipBuildInput, error) {
	if err := ctx.Err(); err != nil {
		return self.RelationshipBuildInput{}, err
	}
	if a == nil || a.mem == nil {
		return self.RelationshipBuildInput{}, self.NewError(self.DiagUnavailable, "nil relationship adapter", self.ErrUnavailable)
	}
	if err := audience.Validate(); err != nil {
		return self.RelationshipBuildInput{}, err
	}
	if err := limits.Validate(); err != nil {
		return self.RelationshipBuildInput{}, err
	}
	if pin == "" {
		return self.RelationshipBuildInput{}, self.NewError(self.DiagUnavailable, "revoked", self.ErrUnauthorized)
	}
	engTenant, engSubject := a.mem.Identity()
	subj := self.Subject{Tenant: engTenant, ID: engSubject}
	if !audience.MatchesSubject(subj) {
		return self.RelationshipBuildInput{}, self.NewNotVisibleError()
	}

	memAud := toMemoryAudience(audience)
	rels, err := a.mem.QueryRelationships(memAud, pin)
	if err != nil {
		return self.RelationshipBuildInput{}, mapMemoryQueryError(err)
	}
	evs, err := a.mem.QueryEvidence(memAud, pin)
	if err != nil {
		return self.RelationshipBuildInput{}, mapMemoryQueryError(err)
	}
	revs := a.mem.Revocations()

	part := audience.PartitionKey()
	evByID := make(map[string]memory.Evidence, len(evs))
	for _, ev := range evs {
		if !evidenceMatchesExactAudience(ev, audience) {
			continue
		}
		if evidenceRevoked(ev, revs) {
			continue
		}
		evByID[ev.ID] = ev
	}

	usedEvIDs := make(map[string]struct{})
	var records []self.RelationshipRecordInput

	sort.Slice(rels, func(i, j int) bool { return rels[i].ID < rels[j].ID })
	for _, rel := range rels {
		if err := verifyRelationshipNonAuthoritative(rel.GrantsAuthority(), rel.HistoricalOnly); err != nil {
			return self.RelationshipBuildInput{}, err
		}
		if !relationshipMatchesExactAudience(rel, audience) {
			continue
		}
		var visibleEvs []memory.Evidence
		for _, eid := range rel.EvidenceIDs {
			if ev, ok := evByID[eid]; ok {
				visibleEvs = append(visibleEvs, ev)
			}
		}
		if len(visibleEvs) == 0 {
			// All backing evidence belonged to another task or was revoked.
			// Never expose cross-task existence or empty relationship ghosts (C10).
			continue
		}

		sort.Slice(visibleEvs, func(i, j int) bool { return visibleEvs[i].ID < visibleEvs[j].ID })
		interactionRefs := make([]self.Ref, 0, len(visibleEvs))
		labelSet := make(map[string]struct{})
		var prefs []self.PreferenceDeclaration
		role := fmt.Sprintf("%s:%s", rel.Attribution, rel.Kind)
		uncertainty := "attributed_historical"

		for _, ev := range visibleEvs {
			usedEvIDs[ev.ID] = struct{}{}
			ref := evidenceToSelfRef(ev, part)
			interactionRefs = append(interactionRefs, ref)
			for _, lbl := range ev.AccessLabels {
				labelSet[lbl] = struct{}{}
			}
			if ev.HistoricalRole != "" {
				role = ev.HistoricalRole
			}
			if r := strings.TrimSpace(ev.Metadata[MetaAttributedRole]); r != "" {
				role = r
			}
			if u := strings.TrimSpace(ev.Metadata[MetaUncertainty]); u != "" {
				uncertainty = u
			}
			if decl, hasPref, perr := extractPreferenceDeclaration(ev, rel.To, audience, part, ref); perr != nil {
				return self.RelationshipBuildInput{}, perr
			} else if hasPref {
				prefs = append(prefs, decl)
			}
		}

		labels := make([]string, 0, len(labelSet))
		for lbl := range labelSet {
			labels = append(labels, lbl)
		}
		sort.Strings(labels)

		rec := self.RelationshipRecordInput{
			Audience: audience,
			Entry: self.RelationshipEntry{
				Schema:           self.SchemaVersion,
				ID:               rel.ID,
				Counterparty:     rel.To,
				AttributedRole:   clampLabel(role),
				ScopeRef:         part,
				Preferences:      []self.Preference{},
				InteractionRefs:  interactionRefs,
				DisclosureLabels: labels,
				Uncertainty:      clampLabel(uncertainty),
			},
			Preferences: prefs,
		}
		records = append(records, rec)
	}

	// Also extract standalone attributed preference Evidence records that match
	// the exact 6-tuple audience even if not bound to a Relationship edge.
	evIDs := make([]string, 0, len(evByID))
	for id := range evByID {
		if _, used := usedEvIDs[id]; !used {
			evIDs = append(evIDs, id)
		}
	}
	sort.Strings(evIDs)
	for _, id := range evIDs {
		ev := evByID[id]
		if ev.Metadata[MetaPrefKey] == "" {
			continue
		}
		counterparty := strings.TrimSpace(ev.Metadata[MetaPrefCounterparty])
		if counterparty == "" {
			counterparty = ev.Author
		}
		if counterparty == "" {
			counterparty = audience.Principal
		}
		ref := evidenceToSelfRef(ev, part)
		decl, hasPref, perr := extractPreferenceDeclaration(ev, counterparty, audience, part, ref)
		if perr != nil {
			return self.RelationshipBuildInput{}, perr
		}
		if !hasPref {
			continue
		}
		role := string(ev.Attribution)
		if ev.HistoricalRole != "" {
			role = ev.HistoricalRole
		}
		if r := strings.TrimSpace(ev.Metadata[MetaAttributedRole]); r != "" {
			role = r
		}
		uncertainty := "attributed_record"
		if u := strings.TrimSpace(ev.Metadata[MetaUncertainty]); u != "" {
			uncertainty = u
		}
		labels := slices.Clone(ev.AccessLabels)
		if labels == nil {
			labels = []string{}
		}
		sort.Strings(labels)
		records = append(records, self.RelationshipRecordInput{
			Audience: audience,
			Entry: self.RelationshipEntry{
				Schema:           self.SchemaVersion,
				ID:               "rel-ev-" + ev.ID,
				Counterparty:     counterparty,
				AttributedRole:   clampLabel(role),
				ScopeRef:         part,
				Preferences:      []self.Preference{},
				InteractionRefs:  []self.Ref{ref},
				DisclosureLabels: labels,
				Uncertainty:      clampLabel(uncertainty),
			},
			Preferences: []self.PreferenceDeclaration{decl},
		})
	}

	if len(records) > limits.MaxItems {
		return self.RelationshipBuildInput{}, self.NewError(self.DiagBudgetExceeded, fmt.Sprintf("relationship records %d exceed maxItems %d", len(records), limits.MaxItems), self.ErrBudgetExceeded)
	}

	return self.RelationshipBuildInput{
		Subject:              subj,
		Audience:             audience,
		Records:              records,
		Dependencies:         []string{},
		Coverage:             self.CoverageComplete,
		StrictCrossScopeFail: true,
	}, nil
}

// ReadFacet builds and validates a complete audience-isolated RelationshipFacet
// directly from mem and enforces limits.MaxBytes on its canonical payload.
func (a *Adapter) ReadFacet(ctx context.Context, audience self.Audience, pin string, limits self.Limits) (self.RelationshipFacet, error) {
	input, err := a.ReadInput(ctx, audience, pin, limits)
	if err != nil {
		return self.RelationshipFacet{}, err
	}
	facet, err := self.BuildRelationshipFacet(ctx, input)
	if err != nil {
		return self.RelationshipFacet{}, err
	}
	payload, err := facet.FacetPayload()
	if err != nil {
		return self.RelationshipFacet{}, err
	}
	if len(payload.CanonicalJSON) > limits.MaxBytes {
		return self.RelationshipFacet{}, self.NewError(self.DiagBudgetExceeded, fmt.Sprintf("relationship facet %d bytes exceeds maxBytes %d", len(payload.CanonicalJSON), limits.MaxBytes), self.ErrBudgetExceeded)
	}
	return facet, nil
}

// SnapshotSource adapts a read-only MemoryReader + pin into self.SourceReader so
// the S1a/S5a projection pipeline can snapshot relationships deterministically.
type SnapshotSource struct {
	adapter  *Adapter
	pin      string
	sourceID string
}

// NewSnapshotSource creates a self.SourceReader over mem pinned to pin.
func NewSnapshotSource(mem MemoryReader, pin string, sourceID ...string) (*SnapshotSource, error) {
	ad, err := NewAdapter(mem)
	if err != nil {
		return nil, err
	}
	if pin == "" {
		return nil, self.NewError(self.DiagUnavailable, "snapshot source requires non-empty pin", self.ErrInvalid)
	}
	sid := self.RelationshipSourceKey
	if len(sourceID) > 0 && sourceID[0] != "" {
		sid = sourceID[0]
	}
	return &SnapshotSource{adapter: ad, pin: pin, sourceID: sid}, nil
}

// OpenSnapshot opens an immutable, repeatable page cut of self.IngestedRecord
// envelopes (carrying canonical RelationshipRecordInput bodies and
// SHA-256 BodyDigest) strictly bound to audience and pin.
func (s *SnapshotSource) OpenSnapshot(ctx context.Context, audience self.Audience, sourceID string, limits self.Limits) (self.SnapshotCut, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s == nil || s.adapter == nil {
		return nil, self.NewError(self.DiagUnavailable, "nil snapshot source", self.ErrUnavailable)
	}
	if sourceID != s.sourceID {
		return nil, self.NewNotVisibleError()
	}
	input, err := s.adapter.ReadInput(ctx, audience, s.pin, limits)
	if err != nil {
		return nil, err
	}
	items := make([]json.RawMessage, len(input.Records))
	h := sha256.New()
	for i, rec := range input.Records {
		canonBody, merr := self.CanonicalJSON(rec)
		if merr != nil {
			return nil, self.NewError(self.DiagIncompatible, fmt.Sprintf("canonical relationship record %d: %v", i, merr), self.ErrInvalid)
		}
		recKey := fmt.Sprintf("%s-r%d", rec.Entry.ID, i)
		if len(recKey) > self.MaxIDLen {
			recKey = fmt.Sprintf("rel-%s-%d", self.DigestBytes([]byte(rec.Entry.ID)).Hex()[:16], i)
		}
		ir := self.IngestedRecord{
			SourceID:   s.sourceID,
			Placement:  "mater-memory",
			Lineage:    audience.SubjectID().Key(),
			Role:       self.RolePrimary,
			RecordKey:  recKey,
			Version:    1,
			Seq:        self.Uint64Str(i + 1),
			Status:     "open",
			BodyDigest: self.DigestBytes(canonBody),
			Body:       canonBody,
			Facets:     []self.FacetKind{self.FacetRelationships},
		}
		b, merr := self.CanonicalJSON(ir)
		if merr != nil {
			return nil, self.NewError(self.DiagIncompatible, fmt.Sprintf("marshal relationship envelope %d: %v", i, merr), self.ErrInvalid)
		}
		items[i] = b
		h.Write(b)
		h.Write([]byte{'\n'})
	}
	var sum [sha256.Size]byte
	copy(sum[:], h.Sum(nil))
	partDig := self.DigestFromSHA256(sum)
	pinMeta := self.SourcePin{
		SourceID:  s.sourceID,
		Placement: "mater-memory",
		Lineage:   audience.SubjectID().Key(),
		Role:      "primary",
		Schema:    "sui.relationship/v1",
		Boundary:  "pin:" + s.pin,
		Revision:  "part-" + partDig.Hex()[:16],
		Digest:    partDig,
		Required:  false,
		Coverage:  self.CoverageComplete,
	}
	if err := pinMeta.Validate(); err != nil {
		return nil, err
	}
	return &relationshipCut{
		pin:   pinMeta,
		items: items,
	}, nil
}

type relationshipCut struct {
	mu     sync.Mutex
	pin    self.SourcePin
	items  []json.RawMessage
	closed bool
}

func (c *relationshipCut) Pin() self.SourcePin { return c.pin }

func (c *relationshipCut) NextPage(ctx context.Context, cursor string, pageSize int) ([]json.RawMessage, string, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", false, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, "", false, self.NewError(self.DiagUnavailable, "snapshot cut closed", self.ErrUnavailable)
	}
	offset := 0
	if cursor != "" {
		v, err := strconv.Atoi(cursor)
		if err != nil || v < 0 || v > len(c.items) {
			return nil, "", false, self.NewError(self.DiagIncompatible, "invalid snapshot cursor", self.ErrInvalid)
		}
		offset = v
	}
	if pageSize <= 0 {
		pageSize = len(c.items)
		if pageSize == 0 {
			pageSize = 1
		}
	}
	end := min(offset+pageSize, len(c.items))
	page := make([]json.RawMessage, end-offset)
	for i, raw := range c.items[offset:end] {
		page[i] = slices.Clone(raw)
	}
	done := end >= len(c.items)
	nextCursor := ""
	if !done {
		nextCursor = strconv.Itoa(end)
	}
	return page, nextCursor, done, nil
}

func (c *relationshipCut) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	c.items = nil
	return nil
}

// -----------------------------------------------------------------------------
// Verification and translation helpers.
// -----------------------------------------------------------------------------

func verifyRelationshipNonAuthoritative(grantsAuthority, historicalOnly bool) error {
	if grantsAuthority {
		return self.NewError(self.DiagConflict, "mater/memory.Relationship.GrantsAuthority() must be false", self.ErrUnauthorized)
	}
	if !historicalOnly {
		return self.NewError(self.DiagConflict, "mater/memory.Relationship must have HistoricalOnly == true", self.ErrUnauthorized)
	}
	return nil
}

func toMemoryAudience(a self.Audience) memory.Audience {
	return memory.Audience{
		Tenant:       a.Tenant,
		Subject:      a.Subject,
		Principal:    a.Principal,
		Conversation: a.Conversation,
		Purpose:      a.Purpose,
		Task:         a.Task,
	}
}

func relationshipMatchesExactAudience(rel memory.Relationship, aud self.Audience) bool {
	return rel.Tenant == aud.Tenant &&
		rel.Subject == aud.Subject &&
		rel.Principal == aud.Principal &&
		rel.Conversation == aud.Conversation &&
		rel.Purpose == aud.Purpose
}

func evidenceMatchesExactAudience(ev memory.Evidence, aud self.Audience) bool {
	return ev.Tenant == aud.Tenant &&
		ev.Subject == aud.Subject &&
		ev.Principal == aud.Principal &&
		ev.Conversation == aud.Conversation &&
		ev.Purpose == aud.Purpose &&
		ev.Task == aud.Task
}

func evidenceRevoked(ev memory.Evidence, revs []memory.Revocation) bool {
	for _, r := range revs {
		if r.Tenant != ev.Tenant || r.Subject != ev.Subject {
			continue
		}
		if r.Principal != "" && r.Principal != ev.Principal {
			continue
		}
		if r.Conversation != "" && r.Conversation != ev.Conversation {
			continue
		}
		if r.Purpose != "" && ev.Purpose != "" && r.Purpose != ev.Purpose {
			continue
		}
		if r.SourceID != "" && r.SourceID != ev.SourceID {
			continue
		}
		if r.RecordKey != "" && r.RecordKey != ev.RecordKey {
			continue
		}
		if r.EvidenceID != "" && r.EvidenceID != ev.ID {
			continue
		}
		if r.AccessLabel != "" && !slices.Contains(ev.AccessLabels, r.AccessLabel) {
			continue
		}
		return true
	}
	return false
}

func mapMemoryQueryError(err error) error {
	switch {
	case errors.Is(err, memory.ErrRevoked):
		return self.NewError(self.DiagUnavailable, "revoked", self.ErrUnauthorized)
	case errors.Is(err, memory.ErrAudienceMismatch), errors.Is(err, memory.ErrIdentityMismatch), errors.Is(err, memory.ErrNoActiveGeneration):
		return self.NewNotVisibleError()
	default:
		return self.NewError(self.DiagUnavailable, "memory query failed", self.ErrUnavailable)
	}
}

func evidenceToSelfRef(ev memory.Evidence, scopeRef string) self.Ref {
	digest := normalizeDigest(ev.ContentDigest, ev)
	rev := fmt.Sprintf("v%d-s%d", ev.Version, ev.Seq)
	if ev.Version == 0 && ev.Seq == 0 {
		rev = "r1"
	}
	return self.Ref{
		ID:       ev.ID,
		Revision: rev,
		Digest:   digest,
		ScopeRef: scopeRef,
	}
}

func normalizeDigest(raw string, ev memory.Evidence) self.Digest {
	if raw != "" {
		cand := raw
		if !strings.HasPrefix(cand, self.DigestPrefixSHA256) {
			cand = self.DigestPrefixSHA256 + strings.ToLower(cand)
		}
		if d, err := self.ParseDigest(cand); err == nil {
			return d
		}
	}
	sum := sha256.Sum256([]byte(ev.ID + "|" + ev.RecordKey + "|" + ev.Body))
	return self.DigestFromSHA256(sum)
}

func extractPreferenceDeclaration(
	ev memory.Evidence,
	counterparty string,
	audience self.Audience,
	part string,
	srcRef self.Ref,
) (self.PreferenceDeclaration, bool, error) {
	key := strings.TrimSpace(ev.Metadata[MetaPrefKey])
	if key == "" {
		return self.PreferenceDeclaration{}, false, nil
	}
	val := ev.Metadata[MetaPrefValue]
	kindRaw := strings.TrimSpace(ev.Metadata[MetaPrefKind])
	if kindRaw == "" {
		kindRaw = self.PreferenceSourceInferredPattern
	}
	kind, err := self.ParsePreferenceKind(kindRaw)
	if err != nil {
		return self.PreferenceDeclaration{}, false, err
	}
	// An unprivileged peer other than the bound operator principal cannot
	// forge an explicit operator instruction via peer-attributed chatter.
	if kind == self.PreferenceExplicit &&
		ev.Attribution == memory.AttributionPeer &&
		ev.Author != audience.Principal {
		return self.PreferenceDeclaration{}, false, self.NewError(self.DiagConflict, "non-operator peer cannot declare explicit operator instruction", self.ErrUnauthorized)
	}
	if kind == self.PreferenceExplicit && ev.Attribution == memory.AttributionSharedDoc {
		return self.PreferenceDeclaration{}, false, self.NewError(self.DiagConflict, "shared_doc record cannot declare explicit operator instruction", self.ErrUnauthorized)
	}

	purpose := strings.TrimSpace(ev.Metadata[MetaPrefPurpose])
	if purpose != "" && purpose != audience.Purpose {
		return self.PreferenceDeclaration{}, false, nil
	}
	prefID := strings.TrimSpace(ev.Metadata[MetaPrefID])
	if prefID == "" {
		prefID = "pref-" + ev.ID
	}
	declaredAt := ev.EventTime
	if declaredAt.IsZero() {
		declaredAt = ev.RecordedTime
	}
	if declaredAt.IsZero() {
		declaredAt = time.Unix(0, 0).UTC()
	}

	var supersedes *self.Ref
	if supID := strings.TrimSpace(ev.Metadata[MetaPrefSupersedesID]); supID != "" {
		supRev := strings.TrimSpace(ev.Metadata[MetaPrefSupersedesRev])
		if supRev == "" {
			supRev = "r1"
		}
		supDigStr := strings.TrimSpace(ev.Metadata[MetaPrefSupersedesDig])
		var supDig self.Digest
		if supDigStr != "" {
			supDig, err = self.ParseDigest(supDigStr)
			if err != nil {
				return self.PreferenceDeclaration{}, false, err
			}
		} else {
			supDig = self.DigestBytes([]byte(supID + "@" + supRev))
		}
		supersedes = &self.Ref{
			ID:       supID,
			Revision: supRev,
			Digest:   supDig,
			ScopeRef: part,
		}
	}

	decl := self.PreferenceDeclaration{
		Preference: self.Preference{
			ID:         prefID,
			Kind:       kind,
			Key:        key,
			Value:      val,
			Source:     srcRef,
			ScopeRef:   part,
			DeclaredAt: declaredAt.UTC(),
		},
		Audience:   audience,
		SourceKind: canonicalSourceKind(kind),
		Supersedes: supersedes,
		Purpose:    purpose,
	}
	if err := decl.Validate(); err != nil {
		return self.PreferenceDeclaration{}, false, err
	}
	_ = counterparty
	return decl, true, nil
}

func canonicalSourceKind(k self.PreferenceKind) string {
	switch k {
	case self.PreferenceExplicit:
		return self.PreferenceSourceExplicitInstruction
	case self.PreferenceHistorical:
		return self.PreferenceSourceHistoricalInstruction
	default:
		return self.PreferenceSourceInferredPattern
	}
}

func clampLabel(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "unknown"
	}
	if len(s) > self.MaxLabelLen {
		return s[:self.MaxLabelLen]
	}
	return s
}
