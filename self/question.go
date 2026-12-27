// Package self implements the separate bounded reflection input journal in this
// file. Questions and proposals form a strictly scoped, persistent input
// journal — explicitly NOT an eighth faculty (FacetCount remains 7) and NOT a
// private task queue. No private reasoning traces, raw prompts, transcripts,
// credentials, or keys are permitted.
//
// All journal mutation methods are unexported so external callers must pass
// through ReflectionEngine's Fari 5 bounds, scope, relevance, cooldown,
// deduplication, anti-self-trigger, and revocation gates.
package self

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/ada/self/internal/reflectionpolicy"
)

// Domain separation constants for S6 question and proposal identities.
const (
	DomainQuestionDedup   = "sui.question.dedup/v1"
	DomainProposalDigest  = "sui.proposal.digest/v1"
	DomainEvidenceSet     = "sui.reflection.evidence-set/v1"
	DomainQuestionJournal = "sui.question-journal/v1"
	DomainQuestionID      = "sui.question.id/v1"
)

// Closed lifecycle statuses for Question.Status in the reflection journal.
const (
	QuestionStatusOpen       = "open"
	QuestionStatusResolved   = "resolved"
	QuestionStatusDismissed  = "dismissed"
	QuestionStatusSuperseded = "superseded"
)

// ProposalDisposition classifies the outcome of evaluating an untrusted
// Proposal. No disposition ever confers authority, evidence weight, or a claim.
type ProposalDisposition string

const (
	DispositionHypothesized       ProposalDisposition = "hypothesized"
	DispositionDuplicateCoalesced ProposalDisposition = "duplicate_coalesced"
	DispositionRejected           ProposalDisposition = "rejected"
	DispositionAbstained          ProposalDisposition = "abstained"
)

// Valid reports whether d is a frozen v1 ProposalDisposition.
func (d ProposalDisposition) Valid() bool {
	switch d {
	case DispositionHypothesized, DispositionDuplicateCoalesced, DispositionRejected, DispositionAbstained:
		return true
	}
	return false
}

// Validate checks d against the closed v1 disposition set.
func (d ProposalDisposition) Validate() error { return checkEnum("proposal disposition", d, d.Valid()) }

// MarshalJSON encodes d after validation.
func (d ProposalDisposition) MarshalJSON() ([]byte, error) {
	return marshalEnum(string(d), d.Validate())
}

// UnmarshalJSON decodes and validates d.
func (d *ProposalDisposition) UnmarshalJSON(b []byte) error {
	return parseEnum(b, d, ProposalDisposition.Validate)
}

// QuestionTriggerKind identifies the trigger class presented to reflectionpolicy.
// Self-generated classes are explicitly rejected by Fari 5 (C15).
type QuestionTriggerKind string

const (
	TriggerOwnerOutcome        QuestionTriggerKind = "owner_outcome"
	TriggerDiscrepancyWindow   QuestionTriggerKind = "discrepancy_window"
	TriggerVerifiedEvidence    QuestionTriggerKind = "verified_evidence"
	TriggerOperatorDirection   QuestionTriggerKind = "operator_direction"
	TriggerBoundedDueCondition QuestionTriggerKind = "bounded_due_condition"
	TriggerProposal            QuestionTriggerKind = "proposal"
	TriggerReading             QuestionTriggerKind = "reading"
	TriggerWake                QuestionTriggerKind = "wake"
	TriggerReflectionResult    QuestionTriggerKind = "reflection_result"
	TriggerQuestion            QuestionTriggerKind = "question"
	TriggerHypothesis          QuestionTriggerKind = "hypothesis"
	TriggerForecast            QuestionTriggerKind = "forecast"
	TriggerSelfOutput          QuestionTriggerKind = "self_output"
)

// SourceRecordRef binds one source identifier to one record identifier for
// persistent revocation provenance checks (e.g. combined SourceID+RecordID
// revocations on OutcomeReceipts).
type SourceRecordRef struct {
	SourceID string `json:"sourceId"`
	RecordID string `json:"recordId"`
}

// Validate checks that both SourceID and RecordID are valid bounded IDs.
func (r SourceRecordRef) Validate() error {
	return firstErr(
		validateID("sourceRecordRef.sourceId", r.SourceID),
		validateID("sourceRecordRef.recordId", r.RecordID),
	)
}

// QuestionRecord pairs a validated Question with lifecycle metadata and bounded
// cloned revocation provenance inside the reflection input journal (never a
// facet or task queue entry).
type QuestionRecord struct {
	Question           Question            `json:"question"`
	PolicyRevision     string              `json:"policyRevision"`
	TriggerKind        QuestionTriggerKind `json:"triggerKind"`
	EvidenceSetDigest  Digest              `json:"evidenceSetDigest,omitempty"`
	EvidenceSetDigests []Digest            `json:"evidenceSetDigests,omitempty"`
	SourceIDs          []string            `json:"sourceIds,omitempty"`
	EvidenceRecordIDs  []string            `json:"evidenceRecordIds,omitempty"`
	LabelRefs          []string            `json:"labelRefs,omitempty"`
	SourceRecordRefs   []SourceRecordRef   `json:"sourceRecordRefs,omitempty"`
	CreatedAt          time.Time           `json:"createdAt"`
	UpdatedAt          time.Time           `json:"updatedAt"`
	ReopenCount        Uint64Str           `json:"reopenCount"`
	ResolutionNote     string              `json:"resolutionNote,omitempty"`
	ResolutionRef      *Ref                `json:"resolutionRef,omitempty"`
	ResolvedAt         *time.Time          `json:"resolvedAt,omitempty"`
}

func isValidQuestionStatus(s string) bool {
	return s == QuestionStatusOpen || s == QuestionStatusResolved || s == QuestionStatusDismissed || s == QuestionStatusSuperseded
}

// Validate checks structural invariants on r.
func (r QuestionRecord) Validate() error {
	if !isValidQuestionStatus(r.Question.Status) {
		return NewError(DiagIncompatible, fmt.Sprintf("invalid question status %q", r.Question.Status), ErrInvalid)
	}
	return firstErr(
		r.Question.Validate(),
		validateID("questionRecord.dedupKey", r.Question.DedupKey),
		validateID("questionRecord.policyRevision", r.PolicyRevision),
		validateLabel("questionRecord.triggerKind", string(r.TriggerKind)),
		condErr(r.EvidenceSetDigest != "", func() error { return r.EvidenceSetDigest.Validate() }),
		validateSlice("questionRecord.evidenceSetDigests", r.EvidenceSetDigests),
		condErr(r.EvidenceSetDigest != "" && !slices.Contains(r.EvidenceSetDigests, r.EvidenceSetDigest), func() error {
			return NewError(DiagCorrupt, "questionRecord evidenceSetDigest missing from evidenceSetDigests", ErrCorrupt)
		}),
		condErr(r.EvidenceSetDigest == "" && len(r.EvidenceSetDigests) > 0, func() error {
			return NewError(DiagCorrupt, "questionRecord evidenceSetDigests non-empty without evidenceSetDigest", ErrCorrupt)
		}),
		validateIDSlice("questionRecord.sourceIds", r.SourceIDs),
		validateIDSlice("questionRecord.evidenceRecordIds", r.EvidenceRecordIDs),
		validateIDSlice("questionRecord.labelRefs", r.LabelRefs),
		validateSlice("questionRecord.sourceRecordRefs", r.SourceRecordRefs),
		validateRequiredTime("questionRecord.createdAt", r.CreatedAt),
		validateRequiredTime("questionRecord.updatedAt", r.UpdatedAt),
		condErr(r.ResolutionNote != "", func() error { return validateReason("questionRecord.resolutionNote", r.ResolutionNote) }),
		validateOptRef("questionRecord.resolutionRef", r.ResolutionRef),
	)
}

// Clone returns a deep copy of r.
func (r QuestionRecord) Clone() QuestionRecord {
	r.Question = r.Question.Clone()
	r.EvidenceSetDigests = slices.Clone(r.EvidenceSetDigests)
	r.SourceIDs = slices.Clone(r.SourceIDs)
	r.EvidenceRecordIDs = slices.Clone(r.EvidenceRecordIDs)
	r.LabelRefs = slices.Clone(r.LabelRefs)
	r.SourceRecordRefs = slices.Clone(r.SourceRecordRefs)
	r.CreatedAt = r.CreatedAt.UTC()
	r.UpdatedAt = r.UpdatedAt.UTC()
	r.ResolutionRef = r.ResolutionRef.Clone()
	r.ResolvedAt = cloneOptTime(r.ResolvedAt)
	return r
}

// ProposalRecord stores one evaluated untrusted proposal disposition.
// DuplicateCount is audit-only and never represents independent evidence.
type ProposalRecord struct {
	Proposal       Proposal            `json:"proposal"`
	Audience       Audience            `json:"audience"`
	ContentDigest  Digest              `json:"contentDigest"`
	Disposition    ProposalDisposition `json:"disposition"`
	SourceIDs      []string            `json:"sourceIds,omitempty"`
	LabelRefs      []string            `json:"labelRefs,omitempty"`
	RecordedAt     time.Time           `json:"recordedAt"`
	DuplicateCount Uint64Str           `json:"duplicateCount"`
	Diagnostic     DiagnosticCode      `json:"diagnostic,omitempty"`
	Reason         string              `json:"reason,omitempty"`
}

// Validate checks structural invariants on r.
func (r ProposalRecord) Validate() error {
	return firstErr(
		r.Proposal.Validate(),
		r.Audience.Validate(),
		condErr(r.Proposal.QuestionRef.ScopeRef != r.Audience.PartitionKey(), func() error {
			return NewNotVisibleError()
		}),
		r.ContentDigest.Validate(),
		r.Disposition.Validate(),
		validateIDSlice("proposalRecord.sourceIds", r.SourceIDs),
		validateIDSlice("proposalRecord.labelRefs", r.LabelRefs),
		condErr(r.Disposition == DispositionHypothesized && r.Proposal.Origin != OriginHypothesized, func() error {
			return NewError(DiagIncompatible, "hypothesized proposal must carry hypothesized origin", ErrInvalid)
		}),
		validateRequiredTime("proposalRecord.recordedAt", r.RecordedAt),
		condErr(r.Diagnostic != "", func() error { return r.Diagnostic.Validate() }),
		condErr(r.Reason != "", func() error { return validateReason("proposalRecord.reason", r.Reason) }),
	)
}

// Clone returns a deep copy of r.
func (r ProposalRecord) Clone() ProposalRecord {
	r.Proposal = r.Proposal.Clone()
	r.SourceIDs = slices.Clone(r.SourceIDs)
	r.LabelRefs = slices.Clone(r.LabelRefs)
	r.RecordedAt = r.RecordedAt.UTC()
	return r
}

// QuestionJournalEntry is one bounded append-only audit entry in the input journal.
type QuestionJournalEntry struct {
	Schema            int                 `json:"schema"`
	Seq               Uint64Str           `json:"seq"`
	Kind              string              `json:"kind"`
	Audience          Audience            `json:"audience"`
	QuestionID        string              `json:"questionId"`
	ProposalID        string              `json:"proposalId,omitempty"`
	DedupKey          string              `json:"dedupKey,omitempty"`
	EvidenceSetDigest Digest              `json:"evidenceSetDigest,omitempty"`
	ContentDigest     Digest              `json:"contentDigest,omitempty"`
	Status            string              `json:"status,omitempty"`
	Disposition       ProposalDisposition `json:"disposition,omitempty"`
	RecordedAt        time.Time           `json:"recordedAt"`
}

// Validate checks structural invariants on e.
func (e QuestionJournalEntry) Validate() error {
	switch e.Kind {
	case "question_opened", "question_reopened", "question_resolved", "question_dismissed", "proposal_recorded":
	default:
		return NewError(DiagIncompatible, fmt.Sprintf("unknown journal entry kind %q", e.Kind), ErrInvalid)
	}
	return firstErr(
		validateSchema("questionJournalEntry", e.Schema),
		condErr(e.Seq == 0, func() error { return NewError(DiagIncompatible, "journal seq must be >= 1", ErrInvalid) }),
		e.Audience.Validate(),
		validateID("questionJournalEntry.questionId", e.QuestionID),
		validateOptionalID("questionJournalEntry.proposalId", e.ProposalID),
		validateOptionalID("questionJournalEntry.dedupKey", e.DedupKey),
		condErr(e.EvidenceSetDigest != "" && e.Kind != "question_opened" && e.Kind != "question_reopened", func() error {
			return NewError(DiagIncompatible, "evidenceSetDigest is only allowed on question_opened or question_reopened", ErrInvalid)
		}),
		condErr(e.EvidenceSetDigest != "", func() error { return e.EvidenceSetDigest.Validate() }),
		condErr(e.ContentDigest != "", func() error { return e.ContentDigest.Validate() }),
		condErr(e.Status != "" && !isValidQuestionStatus(e.Status), func() error {
			return NewError(DiagIncompatible, fmt.Sprintf("invalid journal entry status %q", e.Status), ErrInvalid)
		}),
		condErr(e.Disposition != "", func() error { return e.Disposition.Validate() }),
		validateRequiredTime("questionJournalEntry.recordedAt", e.RecordedAt),
	)
}

// Clone returns a deep copy of e.
func (e QuestionJournalEntry) Clone() QuestionJournalEntry {
	e.RecordedAt = e.RecordedAt.UTC()
	return e
}

type journalSnapshotBody struct {
	Schema          int                    `json:"schema"`
	Subject         Subject                `json:"subject"`
	Partition       string                 `json:"partition"`
	Audience        Audience               `json:"audience"`
	Questions       []QuestionRecord       `json:"questions"`
	Proposals       []ProposalRecord       `json:"proposals"`
	Entries         []QuestionJournalEntry `json:"entries"`
	EmittedWakes    []string               `json:"emittedWakes"`
	LastTriggerAt   *time.Time             `json:"lastTriggerAt,omitempty"`
	LastWakeAt      *time.Time             `json:"lastWakeAt,omitempty"`
	WindowStartedAt *time.Time             `json:"windowStartedAt,omitempty"`
	WindowCostSpent Uint64Str              `json:"windowCostSpent"`
	WakesInWindow   Uint64Str              `json:"wakesInWindow"`
}

// QuestionJournalSnapshot is the canonical, integrity-checked persistence
// representation of one audience-scoped QuestionJournal.
type QuestionJournalSnapshot struct {
	Schema          int                    `json:"schema"`
	Subject         Subject                `json:"subject"`
	Partition       string                 `json:"partition"`
	Audience        Audience               `json:"audience"`
	Questions       []QuestionRecord       `json:"questions"`
	Proposals       []ProposalRecord       `json:"proposals"`
	Entries         []QuestionJournalEntry `json:"entries"`
	EmittedWakes    []string               `json:"emittedWakes"`
	LastTriggerAt   *time.Time             `json:"lastTriggerAt,omitempty"`
	LastWakeAt      *time.Time             `json:"lastWakeAt,omitempty"`
	WindowStartedAt *time.Time             `json:"windowStartedAt,omitempty"`
	WindowCostSpent Uint64Str              `json:"windowCostSpent"`
	WakesInWindow   Uint64Str              `json:"wakesInWindow"`
	SnapshotDigest  Digest                 `json:"snapshotDigest"`
}

func (s QuestionJournalSnapshot) body() journalSnapshotBody {
	qs := make([]QuestionRecord, len(s.Questions))
	for i, q := range s.Questions {
		qs[i] = q.Clone()
	}
	ps := make([]ProposalRecord, len(s.Proposals))
	for i, p := range s.Proposals {
		ps[i] = p.Clone()
	}
	es := make([]QuestionJournalEntry, len(s.Entries))
	for i, e := range s.Entries {
		es[i] = e.Clone()
	}
	ws := sortedUniqueStrings(s.EmittedWakes)
	if ws == nil {
		ws = []string{}
	}
	return journalSnapshotBody{
		Schema: s.Schema, Subject: s.Subject, Partition: s.Partition, Audience: s.Audience,
		Questions: qs, Proposals: ps, Entries: es, EmittedWakes: ws,
		LastTriggerAt: cloneOptTime(s.LastTriggerAt), LastWakeAt: cloneOptTime(s.LastWakeAt),
		WindowStartedAt: cloneOptTime(s.WindowStartedAt), WindowCostSpent: s.WindowCostSpent,
		WakesInWindow: s.WakesInWindow,
	}
}

// MarshalCanonical encodes s into RFC 8785 canonical JSON bounded by MaxObjectBytes.
func (s QuestionJournalSnapshot) MarshalCanonical() ([]byte, error) {
	if err := s.Validate(); err != nil {
		return nil, err
	}
	raw, err := CanonicalJSON(s)
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxObjectBytes {
		return nil, NewError(DiagBudgetExceeded, "question journal snapshot exceeds MaxObjectBytes", ErrBudgetExceeded)
	}
	return raw, nil
}

// DecodeQuestionJournalSnapshot strictly decodes and verifies a persisted snapshot.
func DecodeQuestionJournalSnapshot(raw []byte) (QuestionJournalSnapshot, error) {
	if len(raw) > MaxObjectBytes {
		return QuestionJournalSnapshot{}, NewError(DiagBudgetExceeded, "question journal snapshot exceeds MaxObjectBytes", ErrBudgetExceeded)
	}
	var s QuestionJournalSnapshot
	if err := DecodeStrictJSON(raw, &s); err != nil {
		return QuestionJournalSnapshot{}, err
	}
	if err := s.Validate(); err != nil {
		return QuestionJournalSnapshot{}, err
	}
	return s, nil
}

// Validate verifies schema, identity, member records, and SnapshotDigest.
func (s QuestionJournalSnapshot) Validate() error {
	if err := firstErr(
		validateSchema("questionJournalSnapshot", s.Schema),
		s.Subject.Validate(),
		s.Audience.Validate(),
		condErr(!s.Audience.MatchesSubject(s.Subject) || s.Partition != s.Audience.PartitionKey(), func() error {
			return NewError(DiagCorrupt, "snapshot audience/subject/partition mismatch", ErrCorrupt)
		}),
		validateSlice("questionJournalSnapshot.questions", s.Questions),
		validateSlice("questionJournalSnapshot.proposals", s.Proposals),
		validateSlice("questionJournalSnapshot.entries", s.Entries),
		validateIDSlice("questionJournalSnapshot.emittedWakes", s.EmittedWakes),
		condErr(s.LastTriggerAt != nil && s.LastTriggerAt.IsZero(), func() error {
			return NewError(DiagCorrupt, "snapshot lastTriggerAt is zero", ErrCorrupt)
		}),
		condErr(s.LastWakeAt != nil && s.LastWakeAt.IsZero(), func() error {
			return NewError(DiagCorrupt, "snapshot lastWakeAt is zero", ErrCorrupt)
		}),
		condErr(s.WindowStartedAt != nil && s.WindowStartedAt.IsZero(), func() error {
			return NewError(DiagCorrupt, "snapshot windowStartedAt is zero", ErrCorrupt)
		}),
		s.SnapshotDigest.Validate(),
	); err != nil {
		return err
	}
	want, err := DomainDigest(DomainQuestionJournal, 1, s.body())
	if err != nil {
		return err
	}
	if s.SnapshotDigest != want {
		return NewError(DiagCorrupt, "question journal snapshot digest mismatch", ErrCorrupt)
	}
	return nil
}

// ComputeQuestionDedupKey computes the deterministic S6 deduplication key over
// exact audience partition, objective, trigger, sorted unique dependency refs,
// and policy revision (protocol.md §Bounded reflection and evaluation).
func ComputeQuestionDedupKey(audience Audience, objectiveRef, triggerRef Ref, deps []Ref, policyRevision string) (string, error) {
	if err := firstErr(
		audience.Validate(),
		objectiveRef.Validate(),
		triggerRef.Validate(),
		validateSlice("dedup.dependencies", deps),
		validateID("dedup.policyRevision", policyRevision),
	); err != nil {
		return "", err
	}
	normDeps := normalizeRefs(deps)
	dig, err := DomainDigest(DomainQuestionDedup, 1, map[string]any{
		"partition":      audience.PartitionKey(),
		"objectiveRef":   objectiveRef,
		"triggerRef":     triggerRef,
		"dependencies":   normDeps,
		"policyRevision": policyRevision,
	})
	if err != nil {
		return "", err
	}
	return "qdk-" + dig.Hex()[:32], nil
}

func questionWakeKey(dedupKey string, reopenCount Uint64Str) string {
	if reopenCount == 0 {
		return dedupKey
	}
	return fmt.Sprintf("%s-r%d", dedupKey, reopenCount)
}

// ComputeProposalContentDigest computes a wording/order-normalized digest of a
// Proposal (excluding Proposal.ID) so repeated proposals with altered IDs,
// slice order, whitespace, or casing coalesce without increasing evidence.
func ComputeProposalContentDigest(p Proposal) (Digest, error) {
	if err := p.Validate(); err != nil {
		return "", err
	}
	return DomainDigest(DomainProposalDigest, 1, map[string]any{
		"questionRef":           p.QuestionRef,
		"method":                normalizePhrase(p.Method),
		"evidenceRefs":          normalizeRefs(p.EvidenceRefs),
		"hypotheses":            normalizePhraseSet(p.Hypotheses),
		"questions":             normalizePhraseSet(p.Questions),
		"correctionRequests":    normalizePhraseSet(p.CorrectionRequests),
		"experimentSuggestions": normalizePhraseSet(p.ExperimentSuggestions),
	})
}

func appendBoundedDigest(field string, existing []Digest, next Digest) ([]Digest, error) {
	if next == "" {
		return slices.Clone(existing), nil
	}
	if err := next.Validate(); err != nil {
		return nil, err
	}
	out := slices.Clone(existing)
	if !slices.Contains(out, next) {
		if len(out) >= MaxListItems {
			return nil, NewError(DiagBudgetExceeded, fmt.Sprintf("%s count exceeds max %d", field, MaxListItems), ErrBudgetExceeded)
		}
		out = append(out, next)
	}
	slices.Sort(out)
	return out, nil
}

func computeEvidenceSetDigest(digests []Digest) (Digest, error) {
	xs := make([]string, len(digests))
	for i, d := range digests {
		xs[i] = string(d)
	}
	xs = sortedUniqueStrings(xs)
	return DomainDigest(DomainEvidenceSet, 1, xs)
}

func normalizePhrase(s string) string {
	return strings.ToLower(strings.Join(strings.Fields(s), " "))
}

func normalizePhraseSet(in []string) []string {
	out := make([]string, 0, len(in))
	for _, s := range in {
		if n := normalizePhrase(s); n != "" {
			out = append(out, n)
		}
	}
	return sortedUniqueStrings(out)
}

func normalizeOptionalIDs(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	return sortedUniqueStrings(in)
}

func mergeBoundedIDs(field string, parts ...[]string) ([]string, error) {
	total := 0
	for _, p := range parts {
		if len(p) > MaxListItems {
			return nil, NewError(DiagBudgetExceeded, fmt.Sprintf("%s count %d exceeds max %d", field, len(p), MaxListItems), ErrBudgetExceeded)
		}
		total += len(p)
	}
	if total == 0 {
		return nil, nil
	}
	combined := make([]string, 0, total)
	for _, p := range parts {
		combined = append(combined, p...)
	}
	out := sortedUniqueStrings(combined)
	if len(out) > MaxListItems {
		return nil, NewError(DiagBudgetExceeded, fmt.Sprintf("%s count %d exceeds max %d", field, len(out), MaxListItems), ErrBudgetExceeded)
	}
	if err := validateIDSlice(field, out); err != nil {
		return nil, err
	}
	return out, nil
}

func normalizeSourceRecordRefs(in []SourceRecordRef) []SourceRecordRef {
	if len(in) == 0 {
		return nil
	}
	cp := slices.Clone(in)
	sort.Slice(cp, func(i, j int) bool {
		if cp[i].SourceID != cp[j].SourceID {
			return cp[i].SourceID < cp[j].SourceID
		}
		return cp[i].RecordID < cp[j].RecordID
	})
	return slices.Compact(cp)
}

func mergeBoundedSourceRecordRefs(field string, parts ...[]SourceRecordRef) ([]SourceRecordRef, error) {
	total := 0
	for _, p := range parts {
		if len(p) > MaxListItems {
			return nil, NewError(DiagBudgetExceeded, fmt.Sprintf("%s count %d exceeds max %d", field, len(p), MaxListItems), ErrBudgetExceeded)
		}
		total += len(p)
	}
	if total == 0 {
		return nil, nil
	}
	combined := make([]SourceRecordRef, 0, total)
	for _, p := range parts {
		combined = append(combined, p...)
	}
	out := normalizeSourceRecordRefs(combined)
	if len(out) > MaxListItems {
		return nil, NewError(DiagBudgetExceeded, fmt.Sprintf("%s count %d exceeds max %d", field, len(out), MaxListItems), ErrBudgetExceeded)
	}
	if err := validateSlice(field, out); err != nil {
		return nil, err
	}
	return out, nil
}

func normalizeRefs(in []Ref) []Ref {
	if len(in) == 0 {
		return []Ref{}
	}
	cp := slices.Clone(in)
	sort.Slice(cp, func(i, j int) bool {
		if cp[i].ScopeRef != cp[j].ScopeRef {
			return cp[i].ScopeRef < cp[j].ScopeRef
		}
		if cp[i].ID != cp[j].ID {
			return cp[i].ID < cp[j].ID
		}
		if cp[i].Revision != cp[j].Revision {
			return cp[i].Revision < cp[j].Revision
		}
		return cp[i].Digest < cp[j].Digest
	})
	return slices.CompactFunc(cp, func(a, b Ref) bool { return a.Equal(b) })
}

func cloneOptTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

// QuestionJournal holds the bounded, strictly audience-scoped reflection input
// journal. All mutators are unexported to prevent bypassing ReflectionEngine.
type QuestionJournal struct {
	mu              sync.Mutex
	audience        Audience
	partition       string
	questions       map[string]QuestionRecord
	byDedupKey      map[string]string
	evidenceDigests map[Digest]string
	proposals       map[string]ProposalRecord
	proposalByKey   map[string]string // questionID + "\x00" + contentDigest -> proposalID
	entries         []QuestionJournalEntry
	emittedWakes    map[string]struct{}
	inFlightWakes   map[string]time.Time
	lastTriggerAt   *time.Time
	lastWakeAt      *time.Time
	windowStartedAt *time.Time
	windowCostSpent uint64
	wakesInWindow   uint32
}

// NewQuestionJournal creates an empty QuestionJournal strictly bound to audience.
func NewQuestionJournal(audience Audience) (*QuestionJournal, error) {
	if err := audience.Validate(); err != nil {
		return nil, err
	}
	return &QuestionJournal{
		audience:        audience,
		partition:       audience.PartitionKey(),
		questions:       make(map[string]QuestionRecord),
		byDedupKey:      make(map[string]string),
		evidenceDigests: make(map[Digest]string),
		proposals:       make(map[string]ProposalRecord),
		proposalByKey:   make(map[string]string),
		emittedWakes:    make(map[string]struct{}),
		inFlightWakes:   make(map[string]time.Time),
	}, nil
}

// RestoreQuestionJournal validates snap against audience and policy bounds and
// reconstructs a QuestionJournal.
func RestoreQuestionJournal(audience Audience, policy ReflectionPolicy, snap QuestionJournalSnapshot) (*QuestionJournal, error) {
	if err := audience.Validate(); err != nil {
		return nil, err
	}
	if !audience.Equal(snap.Audience) {
		return nil, NewNotVisibleError()
	}
	if err := snap.Validate(); err != nil {
		return nil, err
	}
	j, err := NewQuestionJournal(audience)
	if err != nil {
		return nil, err
	}
	openCount := uint32(0)
	for _, qr := range snap.Questions {
		if !qr.Question.Audience.Equal(audience) {
			return nil, NewNotVisibleError()
		}
		if qr.Question.ObjectiveRef.ScopeRef != j.partition || qr.Question.TriggerRef.ScopeRef != j.partition {
			return nil, NewNotVisibleError()
		}
		for _, dep := range qr.Question.Dependencies {
			if dep.ScopeRef != j.partition {
				return nil, NewNotVisibleError()
			}
		}
		if qr.ResolutionRef != nil && qr.ResolutionRef.ScopeRef != j.partition {
			return nil, NewNotVisibleError()
		}
		if tc, terr := reflectionpolicy.TryClassifyTrigger(clampPolicyStr(string(qr.TriggerKind), 32)); terr != nil || tc.Tag != "TriggerAllowed" {
			return nil, NewError(DiagCorrupt, "disallowed triggerKind in snapshot", ErrCorrupt)
		}
		wantDK, derr := ComputeQuestionDedupKey(audience, qr.Question.ObjectiveRef, qr.Question.TriggerRef, qr.Question.Dependencies, qr.PolicyRevision)
		if derr != nil || wantDK != qr.Question.DedupKey {
			return nil, NewError(DiagCorrupt, "question dedupKey mismatch in snapshot", ErrCorrupt)
		}
		if _, dup := j.questions[qr.Question.ID]; dup {
			return nil, NewError(DiagConflict, "duplicate question id in snapshot", ErrConflict)
		}
		if _, dup := j.byDedupKey[qr.Question.DedupKey]; dup {
			return nil, NewError(DiagConflict, "duplicate question dedupKey in snapshot", ErrConflict)
		}
		seenQDigests := make(map[Digest]struct{}, len(qr.EvidenceSetDigests))
		for _, d := range qr.EvidenceSetDigests {
			if _, dupLocal := seenQDigests[d]; dupLocal {
				return nil, NewError(DiagConflict, "duplicate evidenceSetDigest within question in snapshot", ErrConflict)
			}
			if _, dup := j.evidenceDigests[d]; dup {
				return nil, NewError(DiagConflict, "duplicate question evidenceSetDigest in snapshot", ErrConflict)
			}
			seenQDigests[d] = struct{}{}
			j.evidenceDigests[d] = qr.Question.ID
		}
		cloned := qr.Clone()
		if len(cloned.EvidenceSetDigests) > 0 {
			slices.Sort(cloned.EvidenceSetDigests)
		}
		cloned.SourceIDs = normalizeOptionalIDs(cloned.SourceIDs)
		cloned.EvidenceRecordIDs = normalizeOptionalIDs(cloned.EvidenceRecordIDs)
		cloned.LabelRefs = normalizeOptionalIDs(cloned.LabelRefs)
		cloned.SourceRecordRefs = normalizeSourceRecordRefs(cloned.SourceRecordRefs)
		j.questions[qr.Question.ID] = cloned
		j.byDedupKey[qr.Question.DedupKey] = qr.Question.ID
		if qr.Question.Status == QuestionStatusOpen {
			openCount++
		}
	}
	propCounts := make(map[string]uint32)
	for _, pr := range snap.Proposals {
		if !pr.Audience.Equal(audience) {
			return nil, NewNotVisibleError()
		}
		if pr.Disposition != DispositionHypothesized || pr.Proposal.Origin != OriginHypothesized {
			return nil, NewError(DiagCorrupt, "stored proposal must be hypothesized in snapshot", ErrCorrupt)
		}
		if pr.Proposal.QuestionRef.ScopeRef != j.partition {
			return nil, NewNotVisibleError()
		}
		for _, er := range pr.Proposal.EvidenceRefs {
			if er.ScopeRef != j.partition {
				return nil, NewNotVisibleError()
			}
		}
		if _, ok := j.questions[pr.Proposal.QuestionRef.ID]; !ok {
			return nil, NewError(DiagCorrupt, "proposal references unknown question in snapshot", ErrCorrupt)
		}
		wantDig, derr := ComputeProposalContentDigest(pr.Proposal)
		if derr != nil || wantDig != pr.ContentDigest {
			return nil, NewError(DiagCorrupt, "proposal contentDigest mismatch in snapshot", ErrCorrupt)
		}
		if _, dup := j.proposals[pr.Proposal.ID]; dup {
			return nil, NewError(DiagConflict, "duplicate proposal id in snapshot", ErrConflict)
		}
		pk := pr.Proposal.QuestionRef.ID + "\x00" + string(pr.ContentDigest)
		if _, dup := j.proposalByKey[pk]; dup {
			return nil, NewError(DiagConflict, "duplicate proposal content digest in snapshot", ErrConflict)
		}
		clonedProp := pr.Clone()
		clonedProp.SourceIDs = normalizeOptionalIDs(clonedProp.SourceIDs)
		clonedProp.LabelRefs = normalizeOptionalIDs(clonedProp.LabelRefs)
		j.proposals[pr.Proposal.ID] = clonedProp
		j.proposalByKey[pk] = pr.Proposal.ID
		propCounts[pr.Proposal.QuestionRef.ID]++
		if policy.MaxProposalsPerQuestion > 0 && propCounts[pr.Proposal.QuestionRef.ID] > policy.MaxProposalsPerQuestion {
			return nil, NewError(DiagBudgetExceeded, "snapshot exceeds maxProposalsPerQuestion", ErrBudgetExceeded)
		}
	}
	if policy.MaxOpenQuestions > 0 && openCount > policy.MaxOpenQuestions {
		return nil, NewError(DiagBudgetExceeded, "snapshot exceeds maxOpenQuestions", ErrBudgetExceeded)
	}
	if policy.MaxJournalEntries > 0 && uint32(len(snap.Entries)) > policy.MaxJournalEntries {
		return nil, NewError(DiagBudgetExceeded, "snapshot exceeds maxJournalEntries", ErrBudgetExceeded)
	}
	if policy.MaxJournalEntries > 0 && uint32(len(snap.EmittedWakes)) > policy.MaxJournalEntries {
		return nil, NewError(DiagBudgetExceeded, "snapshot exceeds emittedWakes bound", ErrBudgetExceeded)
	}
	if policy.MaxJournalEntries > 0 && uint32(len(j.evidenceDigests)) > policy.MaxJournalEntries {
		return nil, NewError(DiagBudgetExceeded, "snapshot exceeds evidenceSetDigest bound", ErrBudgetExceeded)
	}
	openCounts := make(map[string]uint32, len(j.questions))
	reopenCounts := make(map[string]Uint64Str, len(j.questions))
	entryEvDigests := make(map[Digest]string, len(j.evidenceDigests))
	lastEvByQuestion := make(map[string]Digest, len(j.questions))
	j.entries = make([]QuestionJournalEntry, len(snap.Entries))
	for i, e := range snap.Entries {
		if !e.Audience.Equal(audience) {
			return nil, NewNotVisibleError()
		}
		if e.Seq != Uint64Str(i+1) {
			return nil, NewError(DiagCorrupt, "non-contiguous journal entry sequence in snapshot", ErrCorrupt)
		}
		qr, ok := j.questions[e.QuestionID]
		if !ok {
			return nil, NewError(DiagCorrupt, "journal entry references unknown question in snapshot", ErrCorrupt)
		}
		if e.DedupKey != "" && qr.Question.DedupKey != e.DedupKey {
			return nil, NewError(DiagCorrupt, "journal entry dedupKey mismatch in snapshot", ErrCorrupt)
		}
		if e.Kind == "question_opened" {
			openCounts[e.QuestionID]++
		} else if e.Kind == "question_reopened" {
			reopenCounts[e.QuestionID]++
		}
		if e.EvidenceSetDigest != "" {
			ownerQID, exists := j.evidenceDigests[e.EvidenceSetDigest]
			if !exists {
				return nil, NewError(DiagCorrupt, "journal entry evidenceSetDigest missing from question in snapshot", ErrCorrupt)
			}
			if ownerQID != e.QuestionID {
				return nil, NewError(DiagCorrupt, "journal entry evidenceSetDigest associated with different question in snapshot", ErrCorrupt)
			}
			if _, dup := entryEvDigests[e.EvidenceSetDigest]; dup {
				return nil, NewError(DiagConflict, "duplicate evidenceSetDigest across journal entries in snapshot", ErrConflict)
			}
			entryEvDigests[e.EvidenceSetDigest] = e.QuestionID
			lastEvByQuestion[e.QuestionID] = e.EvidenceSetDigest
		}
		if e.ProposalID != "" {
			pr, ok := j.proposals[e.ProposalID]
			if !ok {
				return nil, NewError(DiagCorrupt, "journal entry references unknown proposal in snapshot", ErrCorrupt)
			}
			if pr.Proposal.QuestionRef.ID != e.QuestionID {
				return nil, NewError(DiagCorrupt, "journal entry proposal associated with different question in snapshot", ErrCorrupt)
			}
			if e.ContentDigest != "" && pr.ContentDigest != e.ContentDigest {
				return nil, NewError(DiagCorrupt, "journal entry proposal contentDigest mismatch in snapshot", ErrCorrupt)
			}
		}
		j.entries[i] = e.Clone()
	}
	if len(entryEvDigests) != len(j.evidenceDigests) {
		return nil, NewError(DiagCorrupt, "question evidenceSetDigest missing from journal entries in snapshot", ErrCorrupt)
	}
	validWakes := make(map[string]struct{}, len(snap.Entries))
	for qid, qr := range j.questions {
		if openCounts[qid] != 1 {
			return nil, NewError(DiagCorrupt, "question must have exactly one question_opened entry in snapshot", ErrCorrupt)
		}
		if reopenCounts[qid] != qr.ReopenCount {
			return nil, NewError(DiagCorrupt, "question reopenCount mismatch with journal entries in snapshot", ErrCorrupt)
		}
		if lastEvByQuestion[qid] != qr.EvidenceSetDigest {
			return nil, NewError(DiagCorrupt, "question evidenceSetDigest mismatch with latest journal entry in snapshot", ErrCorrupt)
		}
		for gen := Uint64Str(0); gen <= qr.ReopenCount; gen++ {
			validWakes[questionWakeKey(qr.Question.DedupKey, gen)] = struct{}{}
		}
	}
	if uint64(snap.WakesInWindow) > math.MaxUint32 {
		return nil, NewError(DiagCorrupt, "snapshot wakesInWindow overflows uint32", ErrCorrupt)
	}
	for _, wk := range snap.EmittedWakes {
		if _, ok := validWakes[wk]; !ok {
			return nil, NewError(DiagCorrupt, "emittedWake does not match any question opening or reopening in snapshot", ErrCorrupt)
		}
		j.emittedWakes[wk] = struct{}{}
	}
	j.lastTriggerAt = cloneOptTime(snap.LastTriggerAt)
	j.lastWakeAt = cloneOptTime(snap.LastWakeAt)
	j.windowStartedAt = cloneOptTime(snap.WindowStartedAt)
	j.windowCostSpent = uint64(snap.WindowCostSpent)
	j.wakesInWindow = uint32(snap.WakesInWindow)
	return j, nil
}

// Audience returns a copy of the exact audience bound to j.
func (j *QuestionJournal) Audience() Audience {
	if j == nil {
		return Audience{}
	}
	return j.audience
}

func (j *QuestionJournal) rollWindowLocked(now time.Time, costWindow time.Duration) {
	if costWindow <= 0 {
		return
	}
	u := now.UTC()
	if j.windowStartedAt == nil || !u.Before(j.windowStartedAt.Add(costWindow)) {
		j.windowStartedAt = &u
		j.windowCostSpent = 0
		j.wakesInWindow = 0
	}
}

func (j *QuestionJournal) openCountLocked() uint32 {
	var n uint32
	for _, qr := range j.questions {
		if qr.Question.Status == QuestionStatusOpen {
			n++
		}
	}
	return n
}

func (j *QuestionJournal) proposalCountLocked(questionID string) uint32 {
	var n uint32
	for _, pr := range j.proposals {
		if pr.Proposal.QuestionRef.ID == questionID {
			n++
		}
	}
	return n
}

func (j *QuestionJournal) appendEntryLocked(e QuestionJournalEntry) {
	e.Schema = SchemaVersion
	e.Seq = Uint64Str(len(j.entries) + 1)
	e.Audience = j.audience
	e.RecordedAt = e.RecordedAt.UTC()
	j.entries = append(j.entries, e)
}

func refMatchesRevocationSet(r Ref, rev *RevocationSet) bool {
	if rev == nil {
		return false
	}
	return slices.Contains(rev.RecordIDs, r.ID) ||
		slices.Contains(rev.ClaimIDs, r.ID) ||
		slices.Contains(rev.Digests, r.Digest) ||
		slices.ContainsFunc(rev.ClaimRevs, func(cr Ref) bool { return cr.Equal(r) })
}

func questionHiddenByRevocation(q Question, rev *RevocationSet) bool {
	if rev == nil {
		return false
	}
	if slices.Contains(rev.RecordIDs, q.ID) || slices.Contains(rev.ClaimIDs, q.ID) {
		return true
	}
	if refMatchesRevocationSet(q.ObjectiveRef, rev) || refMatchesRevocationSet(q.TriggerRef, rev) {
		return true
	}
	return slices.ContainsFunc(q.Dependencies, func(d Ref) bool { return refMatchesRevocationSet(d, rev) })
}

func questionRecordHiddenByRevocation(qr QuestionRecord, rev *RevocationSet) bool {
	if rev == nil {
		return false
	}
	if questionHiddenByRevocation(qr.Question, rev) {
		return true
	}
	if slices.ContainsFunc(qr.LabelRefs, func(l string) bool { return slices.Contains(rev.Labels, l) }) {
		return true
	}
	if qr.EvidenceSetDigest != "" && slices.Contains(rev.Digests, qr.EvidenceSetDigest) {
		return true
	}
	if slices.ContainsFunc(qr.EvidenceSetDigests, func(d Digest) bool { return slices.Contains(rev.Digests, d) }) {
		return true
	}
	if slices.ContainsFunc(qr.EvidenceRecordIDs, func(id string) bool { return slices.Contains(rev.RecordIDs, id) }) {
		return true
	}
	return slices.ContainsFunc(qr.SourceRecordRefs, func(sr SourceRecordRef) bool { return slices.Contains(rev.RecordIDs, sr.RecordID) })
}

func proposalHiddenByRevocation(pr ProposalRecord, rev *RevocationSet) bool {
	if rev == nil {
		return false
	}
	if slices.Contains(rev.RecordIDs, pr.Proposal.ID) || slices.Contains(rev.Digests, pr.ContentDigest) {
		return true
	}
	if slices.ContainsFunc(pr.LabelRefs, func(l string) bool { return slices.Contains(rev.Labels, l) }) {
		return true
	}
	if refMatchesRevocationSet(pr.Proposal.QuestionRef, rev) {
		return true
	}
	return slices.ContainsFunc(pr.Proposal.EvidenceRefs, func(d Ref) bool { return refMatchesRevocationSet(d, rev) })
}

// OpenQuestions returns deep-cloned open Questions matching exact audience,
// sorted by ID, excluding entries matched by rev without leaking existence.
func (j *QuestionJournal) OpenQuestions(audience Audience, rev *RevocationSet) ([]Question, error) {
	if j == nil || !audience.Equal(j.audience) {
		return nil, NewNotVisibleError()
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	out := make([]Question, 0)
	for _, qr := range j.questions {
		if qr.Question.Status == QuestionStatusOpen && !questionRecordHiddenByRevocation(qr, rev) {
			out = append(out, qr.Question.Clone())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// Questions returns deep-cloned QuestionRecords matching exact audience.
func (j *QuestionJournal) Questions(audience Audience, rev *RevocationSet) ([]QuestionRecord, error) {
	if j == nil || !audience.Equal(j.audience) {
		return nil, NewNotVisibleError()
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	out := make([]QuestionRecord, 0, len(j.questions))
	for _, qr := range j.questions {
		if !questionRecordHiddenByRevocation(qr, rev) {
			out = append(out, qr.Clone())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Question.ID < out[j].Question.ID })
	return out, nil
}

// Proposals returns deep-cloned ProposalRecords for questionID (or all
// proposals when questionID == "") matching exact audience.
func (j *QuestionJournal) Proposals(audience Audience, questionID string, rev *RevocationSet) ([]ProposalRecord, error) {
	if j == nil || !audience.Equal(j.audience) {
		return nil, NewNotVisibleError()
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	out := make([]ProposalRecord, 0)
	for _, pr := range j.proposals {
		if questionID != "" && pr.Proposal.QuestionRef.ID != questionID {
			continue
		}
		if proposalHiddenByRevocation(pr, rev) {
			continue
		}
		if qr, ok := j.questions[pr.Proposal.QuestionRef.ID]; ok && questionRecordHiddenByRevocation(qr, rev) {
			continue
		}
		out = append(out, pr.Clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Proposal.ID < out[j].Proposal.ID })
	return out, nil
}

// Snapshot returns a canonical, digest-sealed copy of j for persistence.
func (j *QuestionJournal) Snapshot(audience Audience) (QuestionJournalSnapshot, error) {
	if j == nil || !audience.Equal(j.audience) {
		return QuestionJournalSnapshot{}, NewNotVisibleError()
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	qs := make([]QuestionRecord, 0, len(j.questions))
	for _, qr := range j.questions {
		qs = append(qs, qr.Clone())
	}
	sort.Slice(qs, func(i, j int) bool { return qs[i].Question.ID < qs[j].Question.ID })
	ps := make([]ProposalRecord, 0, len(j.proposals))
	for _, pr := range j.proposals {
		ps = append(ps, pr.Clone())
	}
	sort.Slice(ps, func(i, j int) bool { return ps[i].Proposal.ID < ps[j].Proposal.ID })
	es := make([]QuestionJournalEntry, len(j.entries))
	for i, e := range j.entries {
		es[i] = e.Clone()
	}
	ws := slices.Collect(maps.Keys(j.emittedWakes))
	sort.Strings(ws)
	if ws == nil {
		ws = []string{}
	}
	snap := QuestionJournalSnapshot{
		Schema: SchemaVersion, Subject: j.audience.SubjectID(), Partition: j.partition, Audience: j.audience,
		Questions: qs, Proposals: ps, Entries: es, EmittedWakes: ws,
		LastTriggerAt: cloneOptTime(j.lastTriggerAt), LastWakeAt: cloneOptTime(j.lastWakeAt),
		WindowStartedAt: cloneOptTime(j.windowStartedAt), WindowCostSpent: Uint64Str(j.windowCostSpent),
		WakesInWindow: Uint64Str(j.wakesInWindow),
	}
	dig, err := DomainDigest(DomainQuestionJournal, 1, snap.body())
	if err != nil {
		return QuestionJournalSnapshot{}, err
	}
	snap.SnapshotDigest = dig
	return snap, nil
}
