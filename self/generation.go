package self

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/WillBeebe/ada/self/internal/encoding"
)

// Domain separation labels for canonical v1 SHA-256 digests (protocol.md §Build).
const (
	DomainFacet       = "sui.facet/v1"
	DomainFacetInput  = "sui.facet-input/v1"
	DomainCut         = "sui.cut/v1"
	DomainLogical     = "sui.generation.logical/v1"
	DomainPublication = "sui.generation.publication/v1"
	DomainSourceIndex = "sui.source-index/v1"
	DomainSourcePin   = "sui.source-pin/v1"
)

// DefaultEvaluatorVersion identifies the deterministic S1a projection builder.
const DefaultEvaluatorVersion = "sui-s1a/v1"

// Placement role names matching github.com/WillBeebe/mater/memory.SourceRole.
const (
	RolePrimary    = "primary"
	RoleSegment    = "segment"
	RoleReplica    = "replica"
	RoleExport     = "export"
	RoleUnresolved = "unresolved"
)

// CanonicalJSON encodes v into RFC 8785 (JCS) canonical UTF-8 JSON bytes using
// strict default rules (no floats, safe 53-bit ints, UTF-16 key sort, no HTML
// escaping).
func CanonicalJSON(v any) ([]byte, error) {
	b, err := encoding.CanonicalizeValue(v)
	if err != nil {
		return nil, NewError(DiagIncompatible, fmt.Sprintf("canonical JSON failed: %v", err), err)
	}
	return b, nil
}

// CanonicalizeRawJSON validates and canonicalizes raw UTF-8 JSON bytes per RFC 8785.
func CanonicalizeRawJSON(raw []byte) ([]byte, error) {
	b, err := encoding.CanonicalizeJSON(raw)
	if err != nil {
		return nil, NewError(DiagCorrupt, fmt.Sprintf("canonical raw JSON failed: %v", err), err)
	}
	return b, nil
}

// DomainDigest computes the domain-separated SHA-256 Digest over the canonical
// RFC 8785 JSON array [domain, version, value].
func DomainDigest(domain string, version uint32, value any) (Digest, error) {
	s, err := encoding.DomainDigest(domain, version, value)
	if err != nil {
		return "", NewError(DiagIncompatible, fmt.Sprintf("domain digest failed: %v", err), err)
	}
	return Digest(s), nil
}

// PlacementPrecedence returns the deterministic authority rank of role,
// matching github.com/WillBeebe/mater/memory.SourceRole.Precedence:
// primary (4) > segment (3) > replica (2) > export (1) > unresolved (0).
func PlacementPrecedence(role string) (int, error) {
	switch role {
	case RolePrimary:
		return 4, nil
	case RoleSegment:
		return 3, nil
	case RoleReplica:
		return 2, nil
	case RoleExport:
		return 1, nil
	case RoleUnresolved:
		return 0, nil
	default:
		return -1, NewError(DiagIncompatible, fmt.Sprintf("unknown placement role %q", role), ErrInvalid)
	}
}

// SourcePlacementKey returns the canonical map key "<sourceId>@<placement>",
// matching github.com/WillBeebe/mater/memory.SourceKey.
func SourcePlacementKey(sourceID, placement string) string {
	return sourceID + "@" + placement
}

// SourceCursor tracks durable high-water progress and mutable open record keys
// for one (sourceID, placement) so late completions below HighWaterSeq are
// revisited once without duplication (C05).
type SourceCursor struct {
	HighWaterSeq Uint64Str `json:"highWaterSeq"`
	OpenKeys     []string  `json:"openKeys"`
}

// Clone returns a deep copy of c with a non-nil sorted OpenKeys slice.
func (c SourceCursor) Clone() SourceCursor {
	out := slices.Clone(c.OpenKeys)
	if out == nil {
		out = []string{}
	}
	return SourceCursor{HighWaterSeq: c.HighWaterSeq, OpenKeys: out}
}

// IngestedRecord is the pure-stdlib normalized record envelope emitted by a
// SnapshotCut page and consumed by ProjectionBuilder.
type IngestedRecord struct {
	SourceID   string          `json:"sourceId"`
	Placement  string          `json:"placement"`
	Lineage    string          `json:"lineage"`
	Role       string          `json:"role"`
	RecordKey  string          `json:"recordKey"`
	LogicalID  string          `json:"logicalId,omitempty"`
	Version    Uint64Str       `json:"version"`
	Seq        Uint64Str       `json:"seq"`
	Status     string          `json:"status,omitempty"`
	BodyDigest Digest          `json:"bodyDigest"`
	Body       json.RawMessage `json:"body"`
	Lossy      bool            `json:"lossy,omitempty"`
	Supersedes string          `json:"supersedes,omitempty"`
	Facets     []FacetKind     `json:"facets,omitempty"`
}

// EffectiveLogicalID returns LogicalID when set, otherwise RecordKey.
func (r IngestedRecord) EffectiveLogicalID() string {
	if r.LogicalID != "" {
		return r.LogicalID
	}
	return r.RecordKey
}

// Validate checks all required fields, placement role, status, optional facets,
// and JSON body bounds.
func (r IngestedRecord) Validate() error {
	if _, err := PlacementPrecedence(r.Role); err != nil {
		return err
	}
	if r.Status != "" && r.Status != "open" && r.Status != "closed" && r.Status != "deleted" {
		return NewError(DiagIncompatible, fmt.Sprintf("invalid ingestedRecord.status %q", r.Status), ErrInvalid)
	}
	if len(r.Facets) > FacetCount {
		return NewError(DiagBudgetExceeded, "ingestedRecord.facets exceeds FacetCount", ErrInvalid)
	}
	seenFacet := [FacetCount]bool{}
	for _, f := range r.Facets {
		if err := f.Validate(); err != nil {
			return err
		}
		if seenFacet[f.Index()] {
			return NewError(DiagConflict, fmt.Sprintf("duplicate facet %q in ingestedRecord", f), ErrInvalid)
		}
		seenFacet[f.Index()] = true
	}
	if r.Supersedes != "" && r.Supersedes == r.RecordKey {
		return NewError(DiagConflict, fmt.Sprintf("ingestedRecord %q supersedes itself", r.RecordKey), ErrConflict)
	}
	return firstErr(
		checkIDs(
			[2]string{"ingestedRecord.sourceId", r.SourceID},
			[2]string{"ingestedRecord.placement", r.Placement},
			[2]string{"ingestedRecord.lineage", r.Lineage},
			[2]string{"ingestedRecord.recordKey", r.RecordKey},
		),
		checkOptIDs(
			[2]string{"ingestedRecord.logicalId", r.LogicalID},
			[2]string{"ingestedRecord.supersedes", r.Supersedes},
		),
		wrapField("ingestedRecord.bodyDigest", r.BodyDigest.Validate()),
		validateRawJSON("ingestedRecord.body", r.Body, MaxObjectBytes),
	)
}

type facetDigestInput struct {
	Schema            int             `json:"schema"`
	Partition         string          `json:"partition"`
	Kind              FacetKind       `json:"kind"`
	Facts             json.RawMessage `json:"facts"`
	InputDependencies []string        `json:"inputDependencies"`
}

// ComputeFacetDigest returns the deterministic FacetDigest covering schema,
// partition, kind, canonicalized facts, and sorted unique input dependencies
// (omitting unrelated source cursors and build timestamps).
func ComputeFacetDigest(partition string, kind FacetKind, schema int, canonicalFacts json.RawMessage, inputDeps []string) (Digest, error) {
	if err := firstErr(
		validateID("partition", partition),
		kind.Validate(),
		validateSchema("facet", schema),
		validateIDSlice("inputDependencies", inputDeps),
	); err != nil {
		return "", err
	}
	canon, err := CanonicalizeRawJSON(canonicalFacts)
	if err != nil {
		return "", err
	}
	deps := sortedUniqueStrings(inputDeps)
	return DomainDigest(DomainFacet, SchemaVersion, facetDigestInput{
		Schema:            schema,
		Partition:         partition,
		Kind:              kind,
		Facts:             json.RawMessage(canon),
		InputDependencies: deps,
	})
}

type normalizedCutInput struct {
	Subject                Subject     `json:"subject"`
	Partition              string      `json:"partition"`
	ApprovedManifestDigest Digest      `json:"approvedManifestDigest"`
	MemoryPin              string      `json:"memoryPin"`
	PolicyRevision         string      `json:"policyRevision"`
	DisclosureRevision     string      `json:"disclosureRevision"`
	ConfigRef              ConfigRef   `json:"configRef"`
	AsOf                   string      `json:"asOf"`
	SourcePins             []SourcePin `json:"sourcePins"`
	RevocationWatermark    string      `json:"revocationWatermark"`
}

// ComputeCutDigest returns the canonical domain-separated digest of cut with
// SourcePins sorted by (sourceId, placement) and AsOf formatted in UTC.
func ComputeCutDigest(cut Cut) (Digest, error) {
	if err := cut.Validate(); err != nil {
		return "", err
	}
	pins := slices.Clone(cut.SourcePins)
	if pins == nil {
		pins = []SourcePin{}
	}
	sort.Slice(pins, func(i, j int) bool {
		return compareSourcePins(pins[i], pins[j]) < 0
	})
	return DomainDigest(DomainCut, SchemaVersion, normalizedCutInput{
		Subject:                cut.Subject,
		Partition:              cut.Partition,
		ApprovedManifestDigest: cut.ApprovedManifestDigest,
		MemoryPin:              cut.MemoryPin,
		PolicyRevision:         cut.PolicyRevision,
		DisclosureRevision:     cut.DisclosureRevision,
		ConfigRef:              cut.ConfigRef,
		AsOf:                   cut.AsOf.UTC().Format("2006-01-02T15:04:05.999999999Z"),
		SourcePins:             pins,
		RevocationWatermark:    cut.RevocationWatermark,
	})
}

type logicalFacetEntry struct {
	Kind          FacetKind `json:"kind"`
	Schema        int       `json:"schema"`
	LogicalDigest Digest    `json:"logicalDigest"`
}

type logicalDigestInput struct {
	Schema         int                 `json:"schema"`
	Subject        Subject             `json:"subject"`
	Partition      string              `json:"partition"`
	PolicyRevision string              `json:"policyRevision"`
	ConfigRef      ConfigRef           `json:"configRef"`
	Facets         []logicalFacetEntry `json:"facets"`
	Coverage       []SourceCoverage    `json:"coverage"`
	Conflicts      []Conflict          `json:"conflicts"`
}

// ComputeLogicalDigest computes the semantic Generation digest per protocol.md:
// schema + subject + partition + policyRevision + configRef + sorted facet
// logical digests + normalized coverage and conflicts. It omits parentID,
// sequence, incarnation bookkeeping, build time, source cursors, and storage
// object locations.
func ComputeLogicalDigest(
	subject Subject,
	partition, policyRevision string,
	configRef ConfigRef,
	facets [FacetCount]FacetRef,
	coverage []SourceCoverage,
	conflicts []Conflict,
) (Digest, error) {
	if err := firstErr(
		subject.Validate(),
		checkIDs([2]string{"partition", partition}, [2]string{"policyRevision", policyRevision}),
		configRef.Validate(),
	); err != nil {
		return "", err
	}
	fEntries := make([]logicalFacetEntry, 0, FacetCount)
	var seen [FacetCount]bool
	for i, f := range facets {
		if err := wrapField(fmt.Sprintf("facets[%d]", i), f.Validate()); err != nil {
			return "", err
		}
		if seen[f.Kind.Index()] {
			return "", NewError(DiagConflict, fmt.Sprintf("duplicate facet kind %q", f.Kind), ErrInvalid)
		}
		seen[f.Kind.Index()] = true
		fEntries = append(fEntries, logicalFacetEntry{
			Kind: f.Kind, Schema: f.Schema, LogicalDigest: f.LogicalDigest,
		})
	}
	sort.Slice(fEntries, func(i, j int) bool { return fEntries[i].Kind < fEntries[j].Kind })
	return DomainDigest(DomainLogical, SchemaVersion, logicalDigestInput{
		Schema:         SchemaVersion,
		Subject:        subject,
		Partition:      partition,
		PolicyRevision: policyRevision,
		ConfigRef:      configRef,
		Facets:         fEntries,
		Coverage:       normalizeCoverage(coverage),
		Conflicts:      normalizeConflicts(conflicts),
	})
}

type publicationDigestInput struct {
	LogicalDigest        Digest    `json:"logicalDigest"`
	ParentID             string    `json:"parentId"`
	Sequence             Uint64Str `json:"sequence"`
	CutDigest            Digest    `json:"cutDigest"`
	PublicationOperation string    `json:"publicationOperation"`
}

// ComputePublicationDigest computes the distinct publication identity covering
// logicalDigest, parentID, sequence, cutDigest, and publicationOperation.
func ComputePublicationDigest(logicalDigest Digest, parentID string, sequence Uint64Str, cutDigest Digest, publicationOperation string) (Digest, error) {
	if err := firstErr(
		wrapField("logicalDigest", logicalDigest.Validate()),
		validateOptionalID("parentId", parentID),
		condErr(sequence == 0, func() error { return NewError(DiagIncompatible, "sequence must be >= 1", ErrInvalid) }),
		wrapField("cutDigest", cutDigest.Validate()),
		validateID("publicationOperation", publicationOperation),
	); err != nil {
		return "", err
	}
	return DomainDigest(DomainPublication, SchemaVersion, publicationDigestInput{
		LogicalDigest:        logicalDigest,
		ParentID:             parentID,
		Sequence:             sequence,
		CutDigest:            cutDigest,
		PublicationOperation: publicationOperation,
	})
}

// ComputeGenerationID derives a deterministic generation ID from pubDigest.
func ComputeGenerationID(pubDigest Digest) string {
	return "gen-" + pubDigest.Hex()
}

// CompareGenerations is the full-rebuild oracle comparison helper. It checks
// that full and incremental agree on schema, subject, partition, LogicalDigest,
// all seven facet logical digests, normalized coverage, and normalized conflicts.
func CompareGenerations(full, incremental Generation) error {
	if full.Schema != incremental.Schema || !full.Subject.Equal(incremental.Subject) || full.Partition != incremental.Partition {
		return NewError(DiagConflict, "generation header mismatch between full and incremental builds", ErrConflict)
	}
	if full.LogicalDigest != incremental.LogicalDigest {
		return NewError(DiagConflict, fmt.Sprintf("logicalDigest mismatch: full=%s incremental=%s", full.LogicalDigest, incremental.LogicalDigest), ErrConflict)
	}
	for _, k := range AllFacetKinds() {
		ff, okF := full.Facet(k)
		fi, okI := incremental.Facet(k)
		if !okF || !okI {
			return NewError(DiagIncompleteHistory, fmt.Sprintf("missing facet %q in comparison", k), ErrConflict)
		}
		if ff.LogicalDigest != fi.LogicalDigest {
			return NewError(DiagConflict, fmt.Sprintf("facet %q logicalDigest mismatch: full=%s incremental=%s", k, ff.LogicalDigest, fi.LogicalDigest), ErrConflict)
		}
	}
	fc, _ := CanonicalJSON(normalizeCoverage(full.Coverage))
	ic, _ := CanonicalJSON(normalizeCoverage(incremental.Coverage))
	if string(fc) != string(ic) {
		return NewError(DiagConflict, "coverage mismatch between full and incremental builds", ErrConflict)
	}
	fx, _ := CanonicalJSON(normalizeConflicts(full.Conflicts))
	ix, _ := CanonicalJSON(normalizeConflicts(incremental.Conflicts))
	if string(fx) != string(ix) {
		return NewError(DiagConflict, "conflicts mismatch between full and incremental builds", ErrConflict)
	}
	return nil
}

// FacetRegistry is an immutable, instance-scoped map of FacetReducers (never a
// mutable global cache).
type FacetRegistry struct {
	reducers [FacetCount]FacetReducer
	present  [FacetCount]bool
}

// NewFacetRegistry builds a validated FacetRegistry with no duplicate kinds.
func NewFacetRegistry(reducers ...FacetReducer) (*FacetRegistry, error) {
	reg := &FacetRegistry{}
	for _, r := range reducers {
		if r == nil {
			return nil, NewError(DiagIncompatible, "facet reducer must not be nil", ErrInvalid)
		}
		k := r.Kind()
		if err := k.Validate(); err != nil {
			return nil, err
		}
		idx := k.Index()
		if reg.present[idx] {
			return nil, NewError(DiagConflict, fmt.Sprintf("duplicate reducer for facet %q", k), ErrConflict)
		}
		reg.reducers[idx] = r
		reg.present[idx] = true
	}
	return reg, nil
}

// Get returns the reducer registered for kind.
func (r *FacetRegistry) Get(kind FacetKind) (FacetReducer, bool) {
	if r == nil || !kind.Valid() {
		return nil, false
	}
	idx := kind.Index()
	return r.reducers[idx], r.present[idx]
}

// HasAll reports whether all seven FacetKinds have a registered reducer.
func (r *FacetRegistry) HasAll() bool {
	if r == nil {
		return false
	}
	for _, ok := range r.present {
		if !ok {
			return false
		}
	}
	return true
}

// DefaultFacetRegistry returns a fresh FacetRegistry populated with seven pure
// deterministic default reducers (zero shared global state).
func DefaultFacetRegistry() *FacetRegistry {
	kinds := AllFacetKinds()
	list := make([]FacetReducer, 0, FacetCount)
	for _, k := range kinds {
		list = append(list, DefaultFacetReducer(k))
	}
	reg, _ := NewFacetRegistry(list...)
	return reg
}

type defaultReducer struct{ kind FacetKind }

// DefaultFacetReducer returns a pure deterministic FacetReducer for kind that
// emits the sorted canonical record slice per source.
func DefaultFacetReducer(kind FacetKind) FacetReducer { return defaultReducer{kind: kind} }

func (d defaultReducer) Kind() FacetKind { return d.kind }

func (d defaultReducer) Reduce(_ context.Context, cut Cut, snapshots map[string][]json.RawMessage, _ Limits) (FacetPayload, error) {
	type sourceBucket struct {
		SourceID string            `json:"sourceId"`
		Records  []json.RawMessage `json:"records"`
	}
	keys := make([]string, 0, len(snapshots))
	for k := range snapshots {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	buckets := make([]sourceBucket, 0, len(keys))
	for _, k := range keys {
		recs := slices.Clone(snapshots[k])
		if recs == nil {
			recs = []json.RawMessage{}
		}
		sort.Slice(recs, func(i, j int) bool { return string(recs[i]) < string(recs[j]) })
		buckets = append(buckets, sourceBucket{SourceID: k, Records: recs})
	}
	doc := struct {
		Facet   FacetKind      `json:"facet"`
		Sources []sourceBucket `json:"sources"`
	}{Facet: d.kind, Sources: buckets}
	canon, err := CanonicalJSON(doc)
	if err != nil {
		return FacetPayload{}, err
	}
	dig, err := ComputeFacetDigest(cut.Partition, d.kind, SchemaVersion, canon, keys)
	if err != nil {
		return FacetPayload{}, err
	}
	return FacetPayload{
		Schema:            SchemaVersion,
		Kind:              d.kind,
		Subject:           cut.Subject,
		Partition:         cut.Partition,
		LogicalDigest:     dig,
		CanonicalJSON:     canon,
		InputDependencies: keys,
	}, nil
}

func sortedUniqueStrings(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	out := slices.Clone(in)
	sort.Strings(out)
	return slices.Compact(out)
}

func normalizeCoverage(in []SourceCoverage) []SourceCoverage {
	out := slices.Clone(in)
	if out == nil {
		return []SourceCoverage{}
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.SourceID != b.SourceID {
			return a.SourceID < b.SourceID
		}
		if a.Facet != b.Facet {
			return a.Facet < b.Facet
		}
		if a.Status != b.Status {
			return a.Status < b.Status
		}
		if a.Required != b.Required {
			return a.Required && !b.Required
		}
		if a.Diagnostic != b.Diagnostic {
			return a.Diagnostic < b.Diagnostic
		}
		return a.Reason < b.Reason
	})
	return out
}

func compareSourcePins(a, b SourcePin) int {
	if c := strings.Compare(a.SourceID, b.SourceID); c != 0 {
		return c
	}
	if c := strings.Compare(a.Placement, b.Placement); c != 0 {
		return c
	}
	if c := strings.Compare(a.Lineage, b.Lineage); c != 0 {
		return c
	}
	if c := strings.Compare(a.Role, b.Role); c != 0 {
		return c
	}
	if c := strings.Compare(a.Schema, b.Schema); c != 0 {
		return c
	}
	if c := strings.Compare(a.Epoch, b.Epoch); c != 0 {
		return c
	}
	if c := strings.Compare(a.Boundary, b.Boundary); c != 0 {
		return c
	}
	if c := strings.Compare(a.Revision, b.Revision); c != 0 {
		return c
	}
	if c := strings.Compare(string(a.Digest), string(b.Digest)); c != 0 {
		return c
	}
	if a.Required != b.Required {
		if a.Required {
			return -1
		}
		return 1
	}
	return strings.Compare(string(a.Coverage), string(b.Coverage))
}

func compareRefs(a, b Ref) int {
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

func normalizeConflicts(in []Conflict) []Conflict {
	if len(in) == 0 {
		return []Conflict{}
	}
	out := make([]Conflict, len(in))
	for i, c := range in {
		cp := c.Clone()
		if cp.Refs == nil {
			cp.Refs = []Ref{}
		}
		sort.Slice(cp.Refs, func(a, b int) bool {
			return compareRefs(cp.Refs[a], cp.Refs[b]) < 0
		})
		out[i] = cp
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.ID != b.ID {
			return a.ID < b.ID
		}
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		if a.SourceID != b.SourceID {
			return a.SourceID < b.SourceID
		}
		if a.Facet != b.Facet {
			return a.Facet < b.Facet
		}
		if a.Blocking != b.Blocking {
			return a.Blocking && !b.Blocking
		}
		if a.Reason != b.Reason {
			return a.Reason < b.Reason
		}
		if len(a.Refs) != len(b.Refs) {
			return len(a.Refs) < len(b.Refs)
		}
		for k := range a.Refs {
			if c := compareRefs(a.Refs[k], b.Refs[k]); c != 0 {
				return c < 0
			}
		}
		return false
	})
	dedup := out[:0]
	for _, c := range out {
		if len(dedup) > 0 {
			prev := dedup[len(dedup)-1]
			if prev.ID == c.ID && prev.Kind == c.Kind && prev.SourceID == c.SourceID && prev.Facet == c.Facet && prev.Blocking == c.Blocking && prev.Reason == c.Reason && slices.Equal(prev.Refs, c.Refs) {
				continue
			}
		}
		dedup = append(dedup, c)
	}
	return dedup
}

// isCountOnlyBoundary rejects empty, purely numeric, or count-only boundaries
// (matching github.com/WillBeebe/mater/memory.IsCountOnlyBoundary).
func isCountOnlyBoundary(boundary string) bool {
	b := strings.TrimSpace(boundary)
	if b == "" {
		return true
	}
	if isAllASCII(b) {
		return true
	}
	tokens := strings.FieldsFunc(b, func(r rune) bool {
		return r == ':' || r == ';' || r == ',' || r == '/' || r == ' ' || r == '\t'
	})
	if len(tokens) == 0 {
		return true
	}
	hasCount, hasStrong := false, false
	for i := 0; i < len(tokens); i++ {
		tok := strings.ToLower(strings.TrimSpace(tokens[i]))
		if k, v, ok := strings.Cut(tok, "="); ok {
			if isCountKey(k) && isAllASCII(v) {
				hasCount = true
				continue
			}
			if isIdentityKey(k) && v != "" && !isCountToken(v) {
				hasStrong = true
				continue
			}
		}
		if isCountDashToken(tok) {
			hasCount = true
			continue
		}
		if isAllASCII(tok) && i+1 < len(tokens) && isCountKey(strings.ToLower(strings.TrimSpace(tokens[i+1]))) {
			hasCount = true
			i++
			continue
		}
		if isCountKey(tok) && i+1 < len(tokens) && isAllASCII(tokens[i+1]) {
			hasCount = true
			i++
			continue
		}
		if isIdentityKey(tok) && i+1 < len(tokens) {
			nextTok := strings.ToLower(strings.TrimSpace(tokens[i+1]))
			if nextTok != "" && !strings.Contains(nextTok, "=") && !isCountKey(nextTok) && !isCountDashToken(nextTok) {
				hasStrong = true
				i++
				continue
			}
		}
	}
	return hasCount && !hasStrong
}

func isAllASCII(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isCountDashToken(tok string) bool {
	if k, v, ok := strings.Cut(tok, "-"); ok {
		return (isCountKey(k) && isAllASCII(v)) || (isAllASCII(k) && isCountKey(v))
	}
	return false
}

func isCountToken(tok string) bool {
	if isCountKey(tok) || isCountDashToken(tok) {
		return true
	}
	k, v, ok := strings.Cut(tok, "=")
	return ok && isCountKey(k) && isAllASCII(v)
}

func isCountKey(k string) bool {
	switch k {
	case "total", "count", "rows", "row_count", "rowcount", "row-count", "total_rows",
		"items", "item_count", "itemcount", "len", "length", "size",
		"records", "record_count", "recordcount", "num_rows", "num_items", "num_records", "n":
		return true
	default:
		return false
	}
}

func isIdentityKey(k string) bool {
	switch k {
	case "tx", "txid", "xid", "lsn", "sha", "sha256", "digest", "hash", "sig",
		"rev", "revision", "ver", "version", "gen", "generation", "epoch", "etag",
		"commit", "wal", "wal_frame", "data_version", "dataversion", "change_counter", "changecounter",
		"seq", "max_seq", "rowid", "max_rowid", "hw", "high_water", "highwater",
		"cursor", "snap", "snapshot", "mtime_ns", "inode":
		return true
	default:
		return false
	}
}

type rankedCoverage struct {
	cov      SourceCoverage
	roleRank int
}

type resolvedRecord struct {
	rec       IngestedRecord
	canonJSON json.RawMessage
	facets    []FacetKind
}

type chainRef struct {
	id    string
	scope string
}

func refMatchesSource(scope, sourceID string) bool {
	if scope == "" || scope == sourceID {
		return true
	}
	return strings.HasPrefix(scope, sourceID+"@")
}

func refTargetSource(scope string) string {
	if scope == "" {
		return ""
	}
	if sid, _, ok := strings.Cut(scope, "@"); ok {
		return sid
	}
	return scope
}

func extractBodyChainRefs(body json.RawMessage) (supersedesRefs []chainRef, depRefs []chainRef) {
	if len(body) == 0 {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil || len(obj) == 0 {
		return nil, nil
	}
	if rawSup, ok := obj["supersedes"]; ok {
		collectChainRefs(rawSup, false, &supersedesRefs, 0)
	}
	if rawDep, ok := obj["dependsOn"]; ok {
		collectChainRefs(rawDep, false, &depRefs, 0)
	}
	if rawDer, ok := obj["derivedFrom"]; ok {
		collectChainRefs(rawDer, false, &depRefs, 0)
	}
	if meta, ok := obj["metadata"].(map[string]any); ok {
		if rawDep, ok := meta["dependsOn"]; ok {
			collectChainRefs(rawDep, true, &depRefs, 0)
		}
		if rawDer, ok := meta["derivedFrom"]; ok {
			collectChainRefs(rawDer, true, &depRefs, 0)
		}
	}
	return supersedesRefs, depRefs
}

func collectChainRefs(v any, allowCSV bool, dst *[]chainRef, depth int) {
	if depth > MaxJSONNestingDepth {
		return
	}
	switch x := v.(type) {
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return
		}
		if allowCSV && strings.HasPrefix(s, "[") {
			var parsed any
			if err := json.Unmarshal([]byte(s), &parsed); err == nil {
				collectChainRefs(parsed, false, dst, depth+1)
				return
			}
		}
		if allowCSV && strings.Contains(s, ",") {
			for _, part := range strings.Split(s, ",") {
				if p := strings.TrimSpace(part); p != "" {
					*dst = append(*dst, chainRef{id: p})
				}
			}
			return
		}
		*dst = append(*dst, chainRef{id: s})
	case []any:
		for _, elem := range x {
			collectChainRefs(elem, false, dst, depth+1)
		}
	case map[string]any:
		scope, _ := x["scopeRef"].(string)
		if s2, _ := x["sourceId"].(string); s2 != "" && scope == "" {
			scope = s2
		}
		for _, key := range []string{"id", "recordKey", "logicalId", "ID", "RecordKey", "LogicalID"} {
			if id, _ := x[key].(string); strings.TrimSpace(id) != "" {
				*dst = append(*dst, chainRef{id: strings.TrimSpace(id), scope: strings.TrimSpace(scope)})
			}
		}
	}
}

// detectGraphCycles runs deterministic DFS over nodes and invokes onMember for
// every member of any discovered cycle.
func detectGraphCycles[K comparable](nodes []K, neighbors func(K) []K, onMember func(K)) {
	state := make(map[K]int, len(nodes)) // 0=unvisited, 1=visiting, 2=done
	pos := make(map[K]int, len(nodes))
	stack := make([]K, 0, len(nodes))
	var dfs func(K)
	dfs = func(u K) {
		state[u] = 1
		pos[u] = len(stack)
		stack = append(stack, u)
		for _, v := range neighbors(u) {
			switch state[v] {
			case 1:
				for _, m := range stack[pos[v]:] {
					onMember(m)
				}
			case 0:
				dfs(v)
			}
		}
		stack = stack[:len(stack)-1]
		delete(pos, u)
		state[u] = 2
	}
	for _, n := range nodes {
		if state[n] == 0 {
			dfs(n)
		}
	}
}

func detectDependencyCycles(
	sourceID string,
	resolved []resolvedRecord,
	targets map[string][]string,
	winnersByKey map[string]IngestedRecord,
	invalidWinnerKeys map[string]bool,
) []Conflict {
	nodes := make([]string, 0, len(resolved))
	for _, rr := range resolved {
		nodes = append(nodes, rr.rec.RecordKey)
	}
	emitted := make(map[string]bool)
	var conflicts []Conflict
	detectGraphCycles(
		nodes,
		func(rk string) []string {
			var validNext []string
			for _, tgt := range targets[rk] {
				if _, ok := winnersByKey[tgt]; ok {
					validNext = append(validNext, tgt)
				}
			}
			return validNext
		},
		func(m string) {
			invalidWinnerKeys[m] = true
			if !emitted[m] {
				emitted[m] = true
				conflicts = append(conflicts, Conflict{
					ID:       fmt.Sprintf("dependency_cycle:%s:%s", sourceID, m),
					Kind:     "dependency_cycle",
					SourceID: sourceID,
					Refs:     []Ref{recordRef(winnersByKey[m])},
					Blocking: true,
					Reason:   fmt.Sprintf("record dependency cycle involving %s", m),
				})
			}
		},
	)
	return conflicts
}

type corrEdge struct {
	targetID string
	scope    string
}

type remoteCorrEdge struct {
	child        IngestedRecord
	targetSource string
	targetID     string
}

// collectPhase4ChainRefs extracts and deduplicates normalized correction edges
// (both intra-source and scoped remote) plus dependency refs across unpruned
// Phase 4 winners before any chain pruning occurs.
func collectPhase4ChainRefs(
	sourceID string,
	resolved []resolvedRecord,
	winnersByKey map[string]IngestedRecord,
	winnerKeyByLogical map[string]string,
) (
	corrEdgesByKey map[string][]corrEdge,
	bodySupByKey map[string][]chainRef,
	bodyDepsByKey map[string][]chainRef,
	preFilterRemoteSup []remoteCorrEdge,
) {
	corrEdgesByKey = make(map[string][]corrEdge, len(resolved))
	bodySupByKey = make(map[string][]chainRef, len(resolved))
	bodyDepsByKey = make(map[string][]chainRef, len(resolved))
	for _, rr := range resolved {
		rk := rr.rec.RecordKey
		bSup, bDeps := extractBodyChainRefs(rr.rec.Body)
		bodySupByKey[rk] = bSup
		bodyDepsByKey[rk] = bDeps
		seenEdge := make(map[string]struct{}, 1+len(bSup))
		var edges []corrEdge
		addCorrEdge := func(id, scope string) {
			if id == "" {
				return
			}
			tSrc := refTargetSource(scope)
			canon := ""
			if tSrc == "" || tSrc == sourceID {
				resolvedID := id
				if _, ok := winnersByKey[id]; ok {
					resolvedID = id
				} else if lk, ok := winnerKeyByLogical[id]; ok {
					resolvedID = lk
				}
				canon = "local\x00" + resolvedID
			} else {
				canon = "cross\x00" + tSrc + "\x00" + id
			}
			if _, dup := seenEdge[canon]; dup {
				return
			}
			seenEdge[canon] = struct{}{}
			edges = append(edges, corrEdge{targetID: id, scope: scope})
			if tSrc != "" && tSrc != sourceID {
				preFilterRemoteSup = append(preFilterRemoteSup, remoteCorrEdge{
					child:        rr.rec,
					targetSource: tSrc,
					targetID:     id,
				})
			}
		}
		if rr.rec.Supersedes != "" {
			addCorrEdge(rr.rec.Supersedes, "")
		}
		for _, ref := range bSup {
			addCorrEdge(ref.id, ref.scope)
		}
		corrEdgesByKey[rk] = edges
	}
	return corrEdgesByKey, bodySupByKey, bodyDepsByKey, preFilterRemoteSup
}

func propagateSnapshotInvalidChains(
	allSourceIDs []string,
	resolvedBySource map[string][]resolvedRecord,
	invalidBySource map[string]map[string]bool,
	validBySource map[string]map[string]bool,
	localSupBySource map[string]map[string][]IngestedRecord,
	remoteSupBySource map[string][]remoteCorrEdge,
) []Conflict {
	var conflicts []Conflict
	excludedCross := make(map[string]map[string]bool, len(allSourceIDs))
	for _, sid := range allSourceIDs {
		excludedCross[sid] = make(map[string]bool)
	}

	type nodeKey struct {
		sid string
		rk  string
	}
	validGlobalCount := make(map[string]int)
	nodesByID := make(map[string][]nodeKey)
	allNodes := make([]nodeKey, 0)
	byNodeKey := make(map[nodeKey]IngestedRecord)
	for _, sid := range allSourceIDs {
		for id := range validBySource[sid] {
			validGlobalCount[id]++
		}
		for _, rr := range resolvedBySource[sid] {
			nk := nodeKey{sid: sid, rk: rr.rec.RecordKey}
			allNodes = append(allNodes, nk)
			byNodeKey[nk] = rr.rec
			nodesByID[rr.rec.RecordKey] = append(nodesByID[rr.rec.RecordKey], nk)
			if lid := rr.rec.EffectiveLogicalID(); lid != rr.rec.RecordKey {
				nodesByID[lid] = append(nodesByID[lid], nk)
			}
		}
	}

	adj := make(map[nodeKey][]nodeKey)
	for _, sid := range allSourceIDs {
		for _, rr := range resolvedBySource[sid] {
			from := nodeKey{sid: sid, rk: rr.rec.RecordKey}
			if rr.rec.Supersedes != "" && validBySource[sid][rr.rec.Supersedes] {
				for _, nk := range nodesByID[rr.rec.Supersedes] {
					if nk.sid == sid {
						adj[from] = append(adj[from], nk)
					}
				}
			}
			bSup, bDeps := extractBodyChainRefs(rr.rec.Body)
			allRefs := make([]chainRef, 0, len(bSup)+len(bDeps))
			allRefs = append(allRefs, bSup...)
			allRefs = append(allRefs, bDeps...)
			for _, ref := range allRefs {
				tSrc := refTargetSource(ref.scope)
				if tSrc != "" {
					if validBySource[tSrc][ref.id] {
						for _, nk := range nodesByID[ref.id] {
							if nk.sid == tSrc {
								adj[from] = append(adj[from], nk)
							}
						}
					}
					continue
				}
				if validBySource[sid][ref.id] {
					for _, nk := range nodesByID[ref.id] {
						if nk.sid == sid {
							adj[from] = append(adj[from], nk)
						}
					}
					continue
				}
				for _, nk := range nodesByID[ref.id] {
					if nk.sid != sid {
						adj[from] = append(adj[from], nk)
					}
				}
			}
			if list := adj[from]; len(list) > 1 {
				sort.Slice(list, func(i, j int) bool {
					if list[i].sid != list[j].sid {
						return list[i].sid < list[j].sid
					}
					return list[i].rk < list[j].rk
				})
				adj[from] = slices.Compact(list)
			}
		}
	}
	invalidGlobal := make(map[string]bool)
	for _, sid := range allSourceIDs {
		for id := range invalidBySource[sid] {
			invalidGlobal[id] = true
		}
	}
	invalidateNode := func(sid string, rec IngestedRecord) {
		rk := rec.RecordKey
		lid := rec.EffectiveLogicalID()
		excludedCross[sid][rk] = true
		invalidBySource[sid][rk] = true
		invalidBySource[sid][lid] = true
		invalidGlobal[rk] = true
		invalidGlobal[lid] = true
		if validBySource[sid][rk] {
			delete(validBySource[sid], rk)
			if validGlobalCount[rk] > 0 {
				validGlobalCount[rk]--
			}
		}
		if lid != rk && validBySource[sid][lid] {
			delete(validBySource[sid], lid)
			if validGlobalCount[lid] > 0 {
				validGlobalCount[lid]--
			}
		}
	}

	// Step 1: Collect ALL normalized local and scoped-remote child correction edges from
	// unpruned Phase 4 winners BEFORE any cycle/chain pruning, keyed by canonical target
	// and distinct (childSource, childRecordKey).
	distinctChildren := make(map[nodeKey]map[nodeKey]IngestedRecord)
	addChildEdge := func(targetNK, childNK nodeKey, childRec IngestedRecord) {
		if distinctChildren[targetNK] == nil {
			distinctChildren[targetNK] = make(map[nodeKey]IngestedRecord)
		}
		distinctChildren[targetNK][childNK] = childRec
	}
	for _, sid := range allSourceIDs {
		for predKey, localKids := range localSupBySource[sid] {
			targetNK := nodeKey{sid: sid, rk: predKey}
			for _, ch := range localKids {
				addChildEdge(targetNK, nodeKey{sid: sid, rk: ch.RecordKey}, ch)
			}
		}
		for _, re := range remoteSupBySource[sid] {
			childNK := nodeKey{sid: sid, rk: re.child.RecordKey}
			for _, targetNK := range nodesByID[re.targetID] {
				if targetNK.sid == re.targetSource {
					addChildEdge(targetNK, childNK, re.child)
				}
			}
		}
	}

	if len(adj) > 0 {
		detectGraphCycles(
			allNodes,
			func(u nodeKey) []nodeKey { return adj[u] },
			func(m nodeKey) {
				if excludedCross[m.sid][m.rk] {
					return
				}
				if rec, ok := byNodeKey[m]; ok {
					invalidateNode(m.sid, rec)
					conflicts = append(conflicts, Conflict{
						ID:       fmt.Sprintf("dependency_cycle:%s:%s", m.sid, m.rk),
						Kind:     "dependency_cycle",
						SourceID: m.sid,
						Refs:     []Ref{recordRef(rec)},
						Blocking: true,
						Reason:   fmt.Sprintf("cross-source dependency cycle involving %s", m.rk),
					})
				}
			},
		)
	}

	// Step 2: Validate scoped cross-source body.supersedes edges on surviving winners for
	// missing/ambiguous targets, then apply fork exclusions uniformly across every canonical
	// target with >=2 distinct unpruned children (independently of invalidation order).
	for _, sid := range allSourceIDs {
		for _, re := range remoteSupBySource[sid] {
			childNK := nodeKey{sid: sid, rk: re.child.RecordKey}
			if _, stillResolved := byNodeKey[childNK]; !stillResolved || excludedCross[sid][re.child.RecordKey] {
				continue
			}
			tSrc := re.targetSource
			rk := re.child.RecordKey
			if invMap := invalidBySource[tSrc]; invMap != nil && invMap[re.targetID] {
				invalidateNode(sid, re.child)
				conflicts = append(conflicts, Conflict{
					ID:       fmt.Sprintf("ambiguous_predecessor:%s:%s", sid, rk),
					Kind:     "ambiguous_predecessor",
					SourceID: sid,
					Refs:     []Ref{recordRef(re.child)},
					Blocking: true,
					Reason:   fmt.Sprintf("record %s supersedes conflicted predecessor %s in %s", rk, re.targetID, tSrc),
				})
				continue
			}
			if validBySource[tSrc] == nil || !validBySource[tSrc][re.targetID] {
				invalidateNode(sid, re.child)
				conflicts = append(conflicts, Conflict{
					ID:       fmt.Sprintf("missing_predecessor:%s:%s", sid, rk),
					Kind:     "missing_predecessor",
					SourceID: sid,
					Refs:     []Ref{recordRef(re.child)},
					Blocking: true,
					Reason:   fmt.Sprintf("record %s supersedes missing predecessor %s in %s", rk, re.targetID, tSrc),
				})
			}
		}
	}
	if len(distinctChildren) > 0 {
		forkTargets := make([]nodeKey, 0, len(distinctChildren))
		for nk, kids := range distinctChildren {
			if len(kids) > 1 {
				forkTargets = append(forkTargets, nk)
			}
		}
		sort.Slice(forkTargets, func(i, j int) bool {
			if forkTargets[i].sid != forkTargets[j].sid {
				return forkTargets[i].sid < forkTargets[j].sid
			}
			return forkTargets[i].rk < forkTargets[j].rk
		})
		for _, targetNK := range forkTargets {
			kids := distinctChildren[targetNK]
			kidKeys := make([]nodeKey, 0, len(kids))
			for ck := range kids {
				kidKeys = append(kidKeys, ck)
			}
			sort.Slice(kidKeys, func(i, j int) bool {
				if kidKeys[i].sid != kidKeys[j].sid {
					return kidKeys[i].sid < kidKeys[j].sid
				}
				return kidKeys[i].rk < kidKeys[j].rk
			})
			for _, ck := range kidKeys {
				if _, stillResolved := byNodeKey[ck]; stillResolved && !excludedCross[ck.sid][ck.rk] {
					chRec := kids[ck]
					invalidateNode(ck.sid, chRec)
					conflicts = append(conflicts, Conflict{
						ID:       fmt.Sprintf("correction_fork:%s:%s", ck.sid, ck.rk),
						Kind:     "correction_fork",
						SourceID: ck.sid,
						Refs:     []Ref{recordRef(chRec)},
						Blocking: true,
						Reason:   fmt.Sprintf("multiple records supersede %s:%s", targetNK.sid, targetNK.rk),
					})
				}
			}
		}
	}

	for {
		changed := false
		for _, sid := range allSourceIDs {
			for _, rr := range resolvedBySource[sid] {
				rk := rr.rec.RecordKey
				if excludedCross[sid][rk] {
					continue
				}
				hit := rr.rec.Supersedes != "" && invalidBySource[sid][rr.rec.Supersedes]
				if !hit {
					bSup, bDeps := extractBodyChainRefs(rr.rec.Body)
					allRefs := make([]chainRef, 0, len(bSup)+len(bDeps))
					allRefs = append(allRefs, bSup...)
					allRefs = append(allRefs, bDeps...)
					for _, ref := range allRefs {
						tSrc := refTargetSource(ref.scope)
						if tSrc != "" {
							if invMap := invalidBySource[tSrc]; invMap != nil && invMap[ref.id] {
								hit = true
								break
							}
							continue
						}
						localInvalid := !validBySource[sid][ref.id] && invalidBySource[sid][ref.id]
						crossInvalid := !validBySource[sid][ref.id] && invalidGlobal[ref.id] && validGlobalCount[ref.id] == 0
						if localInvalid || crossInvalid {
							hit = true
							break
						}
					}
				}
				if hit {
					invalidateNode(sid, rr.rec)
					conflicts = append(conflicts, Conflict{
						ID:       fmt.Sprintf("invalid_dependency:%s:%s", sid, rk),
						Kind:     "invalid_dependency",
						SourceID: sid,
						Refs:     []Ref{recordRef(rr.rec)},
						Blocking: true,
						Reason:   fmt.Sprintf("record %s depends on excluded invalid chain record", rk),
					})
					changed = true
				}
			}
		}
		if !changed {
			break
		}
	}

	for _, sid := range allSourceIDs {
		excl := excludedCross[sid]
		if len(excl) == 0 {
			continue
		}
		orig := resolvedBySource[sid]
		filtered := orig[:0]
		for _, rr := range orig {
			if excl[rr.rec.RecordKey] {
				delete(validBySource[sid], rr.rec.RecordKey)
				continue
			}
			filtered = append(filtered, rr)
		}
		resolvedBySource[sid] = filtered
	}
	return conflicts
}

func cleanCursorsForIndex(cursors map[string]SourceCursor, invalidBySource map[string]map[string]bool) map[string]SourceCursor {
	out := make(map[string]SourceCursor, len(cursors))
	for pk, cur := range cursors {
		sid, _, _ := strings.Cut(pk, "@")
		inv := invalidBySource[sid]
		cp := cur.Clone()
		if len(inv) > 0 && len(cp.OpenKeys) > 0 {
			kept := make([]string, 0, len(cp.OpenKeys))
			for _, k := range cp.OpenKeys {
				if !inv[k] {
					kept = append(kept, k)
				}
			}
			cp.OpenKeys = kept
		}
		out[pk] = cp
	}
	return out
}

func collapseCoverage(in []rankedCoverage) []SourceCoverage {
	if len(in) == 0 {
		return []SourceCoverage{}
	}
	type covKey struct {
		sourceID string
		facet    FacetKind
	}
	grouped := make(map[covKey][]rankedCoverage)
	for _, rc := range in {
		k := covKey{sourceID: rc.cov.SourceID, facet: rc.cov.Facet}
		grouped[k] = append(grouped[k], rc)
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
	out := make([]SourceCoverage, 0, len(grouped))
	for k, group := range grouped {
		if len(group) == 1 {
			out = append(out, group[0].cov)
			continue
		}
		required := false
		maxRole := -1
		maxRoleHasComplete := false
		bestStatus := group[0].cov.Status
		for _, rc := range group {
			if rc.cov.Required {
				required = true
			}
			if rc.roleRank > maxRole {
				maxRole = rc.roleRank
				maxRoleHasComplete = false
			}
			if rc.roleRank == maxRole && rc.cov.Status == CoverageComplete {
				maxRoleHasComplete = true
			}
			if statusRank(rc.cov.Status) > statusRank(bestStatus) {
				bestStatus = rc.cov.Status
			}
		}
		merged := SourceCoverage{SourceID: k.sourceID, Facet: k.facet, Required: required, Status: bestStatus}
		if bestStatus == CoverageComplete && !maxRoleHasComplete {
			merged.Status = CoveragePartial
			merged.Reason = "higher-precedence placement unavailable"
			merged.Diagnostic = DiagUnavailable
		} else if bestStatus != CoverageComplete {
			for _, rc := range group {
				if rc.cov.Status != bestStatus {
					continue
				}
				if rc.cov.Diagnostic != "" && (merged.Diagnostic == "" || rc.cov.Diagnostic < merged.Diagnostic) {
					merged.Diagnostic = rc.cov.Diagnostic
				}
				if rc.cov.Reason != "" && (merged.Reason == "" || rc.cov.Reason < merged.Reason) {
					merged.Reason = rc.cov.Reason
				}
			}
		}
		out = append(out, merged)
	}
	return normalizeCoverage(out)
}
