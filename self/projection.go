package self

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/ada/self/internal/encoding"
)

const (
	defaultProjectionPageSize = 64
	maxProjectionPages        = 100000
	facetInputDepPrefix       = "input:"
)

// BuildOptions controls deterministic build sequencing, paging, and optional
// incremental facet reuse from a verified prior Generation.
type BuildOptions struct {
	Sequence             Uint64Str
	ParentID             string
	PublicationOperation string
	PageSize             int
	Previous             *Generation
	PreviousPayloads     map[FacetKind]FacetPayload
	FacetDependencies    map[FacetKind][]string
	AllowConflicts       bool
}

// BuildResult captures the validated candidate Generation, newly computed (and
// optionally copied) payloads, incremental reuse accounting, canonical source
// index bytes, and updated per-placement cursors.
type BuildResult struct {
	Generation       Generation
	Payloads         map[FacetKind]FacetPayload
	ReusedFacets     []FacetKind
	ComputedFacets   []FacetKind
	CutDigest        Digest
	SourceIndexBytes []byte
	SourceCursors    map[string]SourceCursor
	Conflicts        []Conflict
}

// ProjectionBuilder is a pure, stateless (no mutable global cache) Builder that
// validates per-source cuts, reconciles cross-placement precedence, reduces or
// reuses the seven facets, and emits a validated candidate Generation.
//
// Callers retain ownership of closing SnapshotCuts passed to Build.
type ProjectionBuilder struct {
	registry         *FacetRegistry
	evaluatorVersion string
}

var _ Builder = (*ProjectionBuilder)(nil)

// NewProjectionBuilder creates a ProjectionBuilder after verifying that
// registry contains reducers for all seven FacetKinds.
func NewProjectionBuilder(registry *FacetRegistry, evaluatorVersion string) (*ProjectionBuilder, error) {
	if !registry.HasAll() {
		return nil, NewError(DiagIncompleteHistory, "facet registry must register all seven facet kinds", ErrInvalid)
	}
	if evaluatorVersion == "" {
		evaluatorVersion = DefaultEvaluatorVersion
	}
	if err := validateID("evaluatorVersion", evaluatorVersion); err != nil {
		return nil, err
	}
	return &ProjectionBuilder{registry: registry, evaluatorVersion: evaluatorVersion}, nil
}

// Build satisfies the Builder port using default BuildOptions (sequence 1,
// deterministic operation ID derived from cutDigest).
func (b *ProjectionBuilder) Build(ctx context.Context, cut Cut, snapshots map[string]SnapshotCut, limits Limits) (Generation, error) {
	res, err := b.BuildWithOptions(ctx, cut, snapshots, limits, BuildOptions{})
	if err != nil {
		return Generation{}, err
	}
	return res.Generation, nil
}

// BuildWithOptions executes protocol.md §Build and compare deterministically.
//
// Each facet reducer receives a scoped copy of cut whose SourcePins are
// restricted to that facet's relevant sources (opts.FacetDependencies[kind],
// or all cut sources when unset). Incremental reuse is permitted only when
// every input observable by the reducer (all fields of the scoped Cut, Limits,
// normalized source records, relevant coverage/conflicts, SchemaVersion, and
// evaluatorVersion) matches the prior Generation exactly, and any supplied
// opts.PreviousPayloads[kind] passes full canonical, dependency, facet-digest,
// and object-digest verification.
func (b *ProjectionBuilder) BuildWithOptions(
	ctx context.Context,
	cut Cut,
	snapshots map[string]SnapshotCut,
	limits Limits,
	opts BuildOptions,
) (BuildResult, error) {
	if b == nil || !b.registry.HasAll() {
		return BuildResult{}, NewError(DiagIncompleteHistory, "uninitialized ProjectionBuilder", ErrInvalid)
	}
	if err := ctx.Err(); err != nil {
		return BuildResult{}, NewError(DiagUnavailable, "build cancelled", err)
	}
	if err := cut.Validate(); err != nil {
		return BuildResult{}, err
	}
	if err := limits.Validate(); err != nil {
		return BuildResult{}, err
	}
	if opts.PageSize < 0 {
		return BuildResult{}, NewError(DiagIncompatible, "pageSize must be >= 0", ErrInvalid)
	}
	pageSize := opts.PageSize
	if pageSize == 0 {
		pageSize = defaultProjectionPageSize
	}

	seq, parentID, err := resolveBuildLineage(opts)
	if err != nil {
		return BuildResult{}, err
	}

	cutDigest, err := ComputeCutDigest(cut)
	if err != nil {
		return BuildResult{}, err
	}
	opID := opts.PublicationOperation
	if opID == "" {
		opID = "build-" + cutDigest.Hex()[:24]
	}
	if err := validateID("publicationOperation", opID); err != nil {
		return BuildResult{}, err
	}

	// Sort SourcePins deterministically so enumeration order cannot change output.
	pins := slices.Clone(cut.SourcePins)
	sort.Slice(pins, func(i, j int) bool {
		return compareSourcePins(pins[i], pins[j]) < 0
	})
	sourceCounts := make(map[string]int, len(pins))
	seenPinKey := make(map[string]struct{}, len(pins))
	for _, p := range pins {
		pk := SourcePlacementKey(p.SourceID, p.Placement)
		if _, dup := seenPinKey[pk]; dup {
			return BuildResult{}, NewError(DiagConflict, fmt.Sprintf("duplicate sourcePin %q", pk), ErrConflict)
		}
		seenPinKey[pk] = struct{}{}
		sourceCounts[p.SourceID]++
		if _, err := PlacementPrecedence(p.Role); err != nil {
			return BuildResult{}, err
		}
		if isCountOnlyBoundary(p.Boundary) {
			return BuildResult{}, NewError(DiagIncompatible, fmt.Sprintf("count-only boundary rejected for %q", pk), ErrInvalid)
		}
	}

	// Step 2: scan each pinned source snapshot.
	bySource := make(map[string][]IngestedRecord)
	covEntries := make([]rankedCoverage, 0, len(pins))
	conflicts := []Conflict{}
	cursors := make(map[string]SourceCursor, len(pins))
	totalRecords := 0
	totalBytes := 0

	for _, pin := range pins {
		pk := SourcePlacementKey(pin.SourceID, pin.Placement)
		rank, _ := PlacementPrecedence(pin.Role)
		if pin.Coverage == CoverageMissing || pin.Coverage == CoverageUnavailable || pin.Coverage == CoverageRevoked || pin.Coverage == CoverageConflict {
			if err := handleUnavailableSource(pin, rank, pin.Coverage, "declared "+string(pin.Coverage), &covEntries); err != nil {
				return BuildResult{}, err
			}
			continue
		}
		snap, ok := lookupSnapshot(snapshots, pin, sourceCounts[pin.SourceID])
		if !ok || snap == nil {
			if err := handleUnavailableSource(pin, rank, CoverageUnavailable, "snapshot not provided", &covEntries); err != nil {
				return BuildResult{}, err
			}
			continue
		}
		recs, cur, bytesUsed, serr := scanSnapshotCut(ctx, pin, snap, pageSize, limits, &totalRecords, &totalBytes)
		if serr != nil {
			if ctx.Err() != nil {
				return BuildResult{}, serr
			}
			// Mid-scan drift, corruption, budget, and contract/conflict errors fail closed even on optional sources (C04).
			var se *SuiError
			if errors.As(serr, &se) && (se.Code == DiagPinChanged || se.Code == DiagCorrupt || se.Code == DiagBudgetExceeded || se.Code == DiagConflict || se.Code == DiagIncompatible || se.Code == DiagIncompleteHistory) {
				return BuildResult{}, serr
			}
			if pin.Required {
				return BuildResult{}, serr
			}
			covEntries = append(covEntries, rankedCoverage{
				cov: SourceCoverage{
					SourceID:   pin.SourceID,
					Required:   false,
					Status:     CoverageUnavailable,
					Reason:     "optional source read failed",
					Diagnostic: DiagUnavailable,
				},
				roleRank: rank,
			})
			continue
		}
		_ = bytesUsed
		bySource[pin.SourceID] = append(bySource[pin.SourceID], recs...)
		cursors[pk] = cur
		covEntries = append(covEntries, rankedCoverage{
			cov: SourceCoverage{
				SourceID: pin.SourceID,
				Required: pin.Required,
				Status:   pin.Coverage,
			},
			roleRank: rank,
		})
	}

	// Step 3: deterministic cross-placement reconciliation & chain validation.
	allSourceIDs := make([]string, 0, len(sourceCounts))
	for sid := range sourceCounts {
		allSourceIDs = append(allSourceIDs, sid)
	}
	sort.Strings(allSourceIDs)

	resolvedBySource := make(map[string][]resolvedRecord, len(allSourceIDs))
	invalidBySource := make(map[string]map[string]bool, len(allSourceIDs))
	validBySource := make(map[string]map[string]bool, len(allSourceIDs))
	localSupBySource := make(map[string]map[string][]IngestedRecord, len(allSourceIDs))
	remoteSupBySource := make(map[string][]remoteCorrEdge, len(allSourceIDs))
	for _, sid := range allSourceIDs {
		out, rerr := reconcileSource(sid, bySource[sid])
		if rerr != nil {
			return BuildResult{}, rerr
		}
		resolvedBySource[sid] = out.resolved
		invalidBySource[sid] = out.invalidIDs
		validBySource[sid] = out.validIDs
		localSupBySource[sid] = out.preFilterSupByPred
		remoteSupBySource[sid] = out.preFilterRemoteSup
		conflicts = append(conflicts, out.conflicts...)
	}
	crossConflicts := propagateSnapshotInvalidChains(allSourceIDs, resolvedBySource, invalidBySource, validBySource, localSupBySource, remoteSupBySource)
	conflicts = append(conflicts, crossConflicts...)
	conflicts = normalizeConflicts(conflicts)
	if opts.AllowConflicts {
		for _, c := range conflicts {
			if c.Blocking && c.SourceID != "" {
				covEntries = append(covEntries, rankedCoverage{
					cov: SourceCoverage{
						SourceID:   c.SourceID,
						Status:     CoverageConflict,
						Reason:     "blocking ingestion conflict",
						Diagnostic: DiagConflict,
					},
					roleRank: 4,
				})
			}
		}
	}
	coverage := collapseCoverage(covEntries)

	var firstBlocking *Conflict
	var firstMissing *Conflict
	hasRootConflict := false
	hasMissingPred := false
	for i := range conflicts {
		if !conflicts[i].Blocking {
			continue
		}
		if firstBlocking == nil {
			firstBlocking = &conflicts[i]
		}
		switch conflicts[i].Kind {
		case "missing_predecessor":
			hasMissingPred = true
			if firstMissing == nil {
				firstMissing = &conflicts[i]
			}
		case "invalid_dependency":
			// Downstream exclusion from a missing_predecessor preserves DiagIncompleteHistory
			// unless a non-missing root conflict is also present.
		default:
			firstBlocking = &conflicts[i]
			hasRootConflict = true
		}
		if hasRootConflict {
			break
		}
	}
	if firstBlocking != nil && !opts.AllowConflicts {
		code := DiagConflict
		msg := fmt.Sprintf("blocking ingestion conflict (%s): %s", firstBlocking.Kind, firstBlocking.Reason)
		if !hasRootConflict && hasMissingPred && firstMissing != nil {
			code = DiagIncompleteHistory
			msg = fmt.Sprintf("blocking ingestion conflict (%s): %s", firstMissing.Kind, firstMissing.Reason)
		}
		return BuildResult{Conflicts: conflicts}, NewError(code, msg, ErrConflict)
	}

	// Step 4: build canonical source index.
	cleanedCursors := cleanCursorsForIndex(cursors, invalidBySource)
	srcIndexBytes, srcIndexRef, err := buildSourceIndex(cut.MemoryPin, allSourceIDs, resolvedBySource, coverage, cleanedCursors)
	if err != nil {
		return BuildResult{}, err
	}

	// Step 5: compute or reuse each of the seven facets in canonical order.
	for fk, deps := range opts.FacetDependencies {
		if err := fk.Validate(); err != nil {
			return BuildResult{}, err
		}
		for _, sid := range deps {
			if _, ok := sourceCounts[sid]; !ok {
				return BuildResult{}, NewError(DiagIncompleteHistory, fmt.Sprintf("facet %q dependency %q not in cut.sourcePins", fk, sid), ErrInvalid)
			}
		}
	}
	baseReuseOK := canReuseBase(opts.Previous, cut, b.evaluatorVersion)
	var facets [FacetCount]FacetRef
	payloads := make(map[FacetKind]FacetPayload)
	reused := []FacetKind{}
	computed := []FacetKind{}

	for i, kind := range AllFacetKinds() {
		relSources := allSourceIDs
		if opts.FacetDependencies != nil {
			if explicit, ok := opts.FacetDependencies[kind]; ok {
				relSources = sortedUniqueStrings(explicit)
			}
		}
		scopedCut := scopeCutToSources(cut, pins, relSources)
		facetInputs, depFingerprint, err := buildFacetInputs(kind, b.evaluatorVersion, scopedCut, limits, relSources, resolvedBySource, coverage, conflicts)
		if err != nil {
			return BuildResult{}, err
		}
		depToken := facetInputDepPrefix + depFingerprint.Hex()
		expectedDeps := sortedUniqueStrings(append(slices.Clone(relSources), depToken))

		if baseReuseOK && canReuseFacet(opts.Previous, kind, expectedDeps) {
			prevRef, _ := opts.Previous.Facet(kind)
			if opts.PreviousPayloads != nil {
				if pp, ok := opts.PreviousPayloads[kind]; ok {
					verified, verr := verifyPreviousPayload(pp, prevRef, cut.Subject, cut.Partition, kind, relSources, expectedDeps)
					if verr != nil {
						return BuildResult{}, verr
					}
					payloads[kind] = verified
				}
			}
			facets[i] = prevRef.Clone()
			reused = append(reused, kind)
			continue
		}

		reducer, _ := b.registry.Get(kind)
		payload, err := reducer.Reduce(ctx, scopedCut.Clone(), facetInputs, limits)
		if err != nil {
			return BuildResult{}, fmt.Errorf("reduce facet %q: %w", kind, err)
		}
		if payload.Kind != kind || !payload.Subject.Equal(cut.Subject) || payload.Partition != cut.Partition {
			return BuildResult{}, NewError(DiagConflict, fmt.Sprintf("reducer for %q returned mismatched header", kind), ErrConflict)
		}
		canonFacts, err := CanonicalizeRawJSON(payload.CanonicalJSON)
		if err != nil {
			return BuildResult{}, fmt.Errorf("facet %q canonical JSON: %w", kind, err)
		}
		facetDigest, err := ComputeFacetDigest(cut.Partition, kind, SchemaVersion, canonFacts, relSources)
		if err != nil {
			return BuildResult{}, err
		}
		payload.Schema = SchemaVersion
		payload.CanonicalJSON = canonFacts
		payload.InputDependencies = expectedDeps
		payload.LogicalDigest = facetDigest
		if err := payload.Validate(); err != nil {
			return BuildResult{}, fmt.Errorf("facet %q invalid payload: %w", kind, err)
		}
		canonPayloadBytes, err := CanonicalJSON(payload)
		if err != nil {
			return BuildResult{}, err
		}
		facets[i] = FacetRef{
			Kind:              kind,
			Schema:            SchemaVersion,
			LogicalDigest:     facetDigest,
			ObjectRef:         facetObjectRef(kind, facetDigest, canonPayloadBytes),
			InputDependencies: slices.Clone(expectedDeps),
		}
		payloads[kind] = payload
		computed = append(computed, kind)
	}

	// Step 6: assemble and validate candidate Generation.
	logicalDigest, err := ComputeLogicalDigest(cut.Subject, cut.Partition, cut.PolicyRevision, cut.ConfigRef, facets, coverage, conflicts)
	if err != nil {
		return BuildResult{}, err
	}
	pubDigest, err := ComputePublicationDigest(logicalDigest, parentID, seq, cutDigest, opID)
	if err != nil {
		return BuildResult{}, err
	}
	gen := Generation{
		Schema:               SchemaVersion,
		Subject:              cut.Subject,
		Partition:            cut.Partition,
		Sequence:             seq,
		GenerationID:         ComputeGenerationID(pubDigest),
		ParentID:             parentID,
		LogicalDigest:        logicalDigest,
		PublicationDigest:    pubDigest,
		Cut:                  cut.Clone(),
		Facets:               facets,
		Coverage:             coverage,
		Conflicts:            conflicts,
		SourceIndexRef:       srcIndexRef,
		EvaluatorVersion:     b.evaluatorVersion,
		PublicationOperation: opID,
	}
	if err := gen.Validate(); err != nil {
		return BuildResult{}, err
	}
	return BuildResult{
		Generation:       gen,
		Payloads:         payloads,
		ReusedFacets:     reused,
		ComputedFacets:   computed,
		CutDigest:        cutDigest,
		SourceIndexBytes: srcIndexBytes,
		SourceCursors:    cleanedCursors,
		Conflicts:        conflicts,
	}, nil
}

func resolveBuildLineage(opts BuildOptions) (Uint64Str, string, error) {
	if opts.Previous != nil {
		if err := opts.Previous.Validate(); err != nil {
			return 0, "", fmt.Errorf("previous generation invalid: %w", err)
		}
		wantSeq := opts.Previous.Sequence + 1
		seq := opts.Sequence
		if seq == 0 {
			seq = wantSeq
		} else if seq != wantSeq {
			return 0, "", NewError(DiagConflict, fmt.Sprintf("sequence %d != previous.sequence+1 (%d)", seq, wantSeq), ErrConflict)
		}
		parent := opts.ParentID
		if parent == "" {
			parent = opts.Previous.GenerationID
		} else if parent != opts.Previous.GenerationID {
			return 0, "", NewError(DiagConflict, "parentId does not match previous.generationId", ErrConflict)
		}
		return seq, parent, nil
	}
	seq := opts.Sequence
	if seq == 0 {
		if opts.ParentID != "" {
			return 0, "", NewError(DiagConflict, "parentId set without sequence > 1", ErrInvalid)
		}
		seq = 1
	}
	if seq == 1 && opts.ParentID != "" {
		return 0, "", NewError(DiagConflict, "sequence 1 must not specify parentId", ErrInvalid)
	}
	if seq > 1 && opts.ParentID == "" {
		return 0, "", NewError(DiagIncompleteHistory, "sequence > 1 requires parentId", ErrInvalid)
	}
	return seq, opts.ParentID, nil
}

func lookupSnapshot(snapshots map[string]SnapshotCut, pin SourcePin, placementCount int) (SnapshotCut, bool) {
	if snapshots == nil {
		return nil, false
	}
	if s, ok := snapshots[SourcePlacementKey(pin.SourceID, pin.Placement)]; ok {
		return s, true
	}
	if placementCount == 1 {
		if s, ok := snapshots[pin.SourceID]; ok {
			return s, true
		}
	}
	return nil, false
}

func handleUnavailableSource(pin SourcePin, roleRank int, status CoverageStatus, reason string, coverage *[]rankedCoverage) error {
	diag := DiagUnavailable
	if status == CoverageConflict {
		diag = DiagConflict
	}
	if pin.Required {
		return NewError(diag, fmt.Sprintf("required source %q (%s) unavailable: %s", pin.SourceID, pin.Placement, reason), ErrUnavailable)
	}
	*coverage = append(*coverage, rankedCoverage{
		cov: SourceCoverage{
			SourceID:   pin.SourceID,
			Required:   false,
			Status:     status,
			Reason:     reason,
			Diagnostic: diag,
		},
		roleRank: roleRank,
	})
	return nil
}

func pinsMatch(a, b SourcePin) bool {
	return a.SourceID == b.SourceID &&
		a.Placement == b.Placement &&
		a.Lineage == b.Lineage &&
		a.Role == b.Role &&
		a.Schema == b.Schema &&
		a.Epoch == b.Epoch &&
		a.Boundary == b.Boundary &&
		a.Revision == b.Revision &&
		a.Digest == b.Digest &&
		a.Coverage == b.Coverage
}

func scanSnapshotCut(
	ctx context.Context,
	expected SourcePin,
	snap SnapshotCut,
	pageSize int,
	limits Limits,
	totalRecords, totalBytes *int,
) ([]IngestedRecord, SourceCursor, int, error) {
	pk := SourcePlacementKey(expected.SourceID, expected.Placement)
	openPin := snap.Pin()
	if !pinsMatch(expected, openPin) {
		return nil, SourceCursor{}, 0, NewError(DiagPinChanged, fmt.Sprintf("snapshot pin mismatch for %q", pk), ErrConflict)
	}
	var recs []IngestedRecord
	var highWater Uint64Str
	type keyStatus struct {
		version Uint64Str
		status  string
	}
	latestByKey := make(map[string]keyStatus)
	cursor := ""
	localBytes := 0
	for page := 0; page < maxProjectionPages; page++ {
		if err := ctx.Err(); err != nil {
			return nil, SourceCursor{}, 0, NewError(DiagUnavailable, "scan cancelled", err)
		}
		if !pinsMatch(openPin, snap.Pin()) {
			return nil, SourceCursor{}, 0, NewError(DiagPinChanged, fmt.Sprintf("snapshot drifted before page for %q", pk), ErrConflict)
		}
		items, nextCursor, done, err := snap.NextPage(ctx, cursor, pageSize)
		if err != nil {
			var se *SuiError
			if errors.As(err, &se) {
				return nil, SourceCursor{}, 0, se
			}
			return nil, SourceCursor{}, 0, NewError(DiagUnavailable, fmt.Sprintf("read page failed for %q", pk), err)
		}
		if !pinsMatch(openPin, snap.Pin()) {
			return nil, SourceCursor{}, 0, NewError(DiagPinChanged, fmt.Sprintf("snapshot drifted mid-page for %q", pk), ErrConflict)
		}
		if !done && nextCursor == cursor {
			return nil, SourceCursor{}, 0, NewError(DiagCorrupt, fmt.Sprintf("non-advancing cursor for %q", pk), ErrCorrupt)
		}
		for _, raw := range items {
			*totalRecords++
			if *totalRecords > MaxListItems {
				return nil, SourceCursor{}, 0, NewError(DiagBudgetExceeded, "snapshot record count exceeds MaxListItems", ErrBudgetExceeded)
			}
			*totalBytes += len(raw)
			localBytes += len(raw)
			if limits.MaxSourceBytes > 0 && *totalBytes > limits.MaxSourceBytes {
				return nil, SourceCursor{}, 0, NewError(DiagBudgetExceeded, "snapshot bytes exceed limits.maxSourceBytes", ErrBudgetExceeded)
			}
			var rec IngestedRecord
			if err := encoding.DecodeStrict(raw, &rec); err != nil {
				return nil, SourceCursor{}, 0, NewError(DiagCorrupt, fmt.Sprintf("invalid record in %q: %v", pk, err), ErrCorrupt)
			}
			if err := rec.Validate(); err != nil {
				return nil, SourceCursor{}, 0, err
			}
			if rec.SourceID != expected.SourceID || rec.Placement != expected.Placement || rec.Lineage != expected.Lineage || rec.Role != expected.Role {
				return nil, SourceCursor{}, 0, NewError(DiagConflict, fmt.Sprintf("record source/placement/lineage/role spoofed in %q", pk), ErrConflict)
			}
			canonBody, err := CanonicalizeRawJSON(rec.Body)
			if err != nil {
				return nil, SourceCursor{}, 0, err
			}
			if got := DigestBytes(canonBody); got != rec.BodyDigest {
				return nil, SourceCursor{}, 0, NewError(DiagCorrupt, fmt.Sprintf("record %q bodyDigest mismatch", rec.RecordKey), ErrCorrupt)
			}
			rec.Body = canonBody
			rec.Facets = normalizeFacetSet(rec.Facets)
			recs = append(recs, rec)
			if rec.Seq > highWater {
				highWater = rec.Seq
			}
			if rec.Status != "" {
				prev, exists := latestByKey[rec.RecordKey]
				if !exists || rec.Version > prev.version || (rec.Version == prev.version && recordStatusRank(rec.Status) > recordStatusRank(prev.status)) {
					latestByKey[rec.RecordKey] = keyStatus{version: rec.Version, status: rec.Status}
				}
			}
		}
		if done {
			okList := []string{}
			for k, ks := range latestByKey {
				if ks.status == "open" {
					okList = append(okList, k)
				}
			}
			sort.Strings(okList)
			return recs, SourceCursor{HighWaterSeq: highWater, OpenKeys: okList}, localBytes, nil
		}
		cursor = nextCursor
	}
	return nil, SourceCursor{}, 0, NewError(DiagBudgetExceeded, fmt.Sprintf("snapshot %q exceeded max pages", pk), ErrBudgetExceeded)
}

func recordStatusRank(s string) int {
	switch s {
	case "deleted":
		return 3
	case "closed":
		return 2
	case "open":
		return 1
	default:
		return 0
	}
}

func normalizeFacetSet(in []FacetKind) []FacetKind {
	if len(in) == 0 {
		return nil // omitted/empty routes to all seven facets
	}
	out := slices.Clone(in)
	slices.Sort(out)
	out = slices.Compact(out)
	if len(out) == FacetCount {
		return nil // canonicalize explicit all-7 set to match omitted/empty routing
	}
	return out
}

func recordsConflict(a, b IngestedRecord) bool {
	return a.BodyDigest != b.BodyDigest ||
		a.Status != b.Status ||
		a.Supersedes != b.Supersedes ||
		!slices.Equal(a.Facets, b.Facets)
}

func recordRef(r IngestedRecord) Ref {
	return Ref{ID: r.RecordKey, Revision: r.Version.String(), Digest: r.BodyDigest, ScopeRef: r.Placement}
}

// compareIngestedRecords defines a strict total order across all normalized
// IngestedRecord fields (highest Version first, remaining fields ascending).
func compareIngestedRecords(a, b IngestedRecord) int {
	if a.Version != b.Version {
		if a.Version > b.Version {
			return -1
		}
		return 1
	}
	if c := strings.Compare(a.RecordKey, b.RecordKey); c != 0 {
		return c
	}
	if c := strings.Compare(a.EffectiveLogicalID(), b.EffectiveLogicalID()); c != 0 {
		return c
	}
	if c := strings.Compare(a.LogicalID, b.LogicalID); c != 0 {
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
	if a.Lossy != b.Lossy {
		if !a.Lossy {
			return -1
		}
		return 1
	}
	if c := strings.Compare(string(a.BodyDigest), string(b.BodyDigest)); c != 0 {
		return c
	}
	if c := strings.Compare(a.Status, b.Status); c != 0 {
		return c
	}
	if c := strings.Compare(a.Supersedes, b.Supersedes); c != 0 {
		return c
	}
	if c := slices.Compare(a.Facets, b.Facets); c != 0 {
		return c
	}
	if a.Seq != b.Seq {
		if a.Seq < b.Seq {
			return -1
		}
		return 1
	}
	return strings.Compare(a.SourceID, b.SourceID)
}

func selectWinningPrecedence(group []IngestedRecord) []IngestedRecord {
	bestRank := -1
	for _, r := range group {
		rank, _ := PlacementPrecedence(r.Role)
		if rank > bestRank {
			bestRank = rank
		}
	}
	out := make([]IngestedRecord, 0, len(group))
	hasNonLossy := false
	for _, r := range group {
		rank, _ := PlacementPrecedence(r.Role)
		if rank == bestRank {
			out = append(out, r)
			if !r.Lossy {
				hasNonLossy = true
			}
		}
	}
	if hasNonLossy {
		filtered := out[:0]
		for _, r := range out {
			if !r.Lossy {
				filtered = append(filtered, r)
			}
		}
		out = filtered
	}
	return out
}

type reconcileOutcome struct {
	resolved           []resolvedRecord
	conflicts          []Conflict
	invalidIDs         map[string]bool
	validIDs           map[string]bool
	preFilterSupByPred map[string][]IngestedRecord
	preFilterRemoteSup []remoteCorrEdge
}

func reconcileSource(sourceID string, recs []IngestedRecord) (reconcileOutcome, error) {
	if len(recs) == 0 {
		return reconcileOutcome{invalidIDs: map[string]bool{}, validIDs: map[string]bool{}}, nil
	}
	var conflicts []Conflict
	conflictedKeys := make(map[string]bool)
	conflictedLogicals := make(map[string]bool)

	// Phase 1: validate intra-placement native RecordKey -> EffectiveLogicalID
	// stability and (RecordKey, Version) consistency before grouping.
	type placementRecordKey struct {
		placement string
		recordKey string
	}
	byPlacementKey := make(map[placementRecordKey][]IngestedRecord)
	for _, r := range recs {
		r.Facets = normalizeFacetSet(r.Facets)
		prk := placementRecordKey{placement: r.Placement, recordKey: r.RecordKey}
		byPlacementKey[prk] = append(byPlacementKey[prk], r)
	}
	prkList := make([]placementRecordKey, 0, len(byPlacementKey))
	for prk := range byPlacementKey {
		prkList = append(prkList, prk)
	}
	sort.Slice(prkList, func(i, j int) bool {
		if prkList[i].placement != prkList[j].placement {
			return prkList[i].placement < prkList[j].placement
		}
		return prkList[i].recordKey < prkList[j].recordKey
	})
	byRecordKey := make(map[string][]IngestedRecord)
	for _, prk := range prkList {
		group := byPlacementKey[prk]
		sort.Slice(group, func(i, j int) bool { return compareIngestedRecords(group[i], group[j]) < 0 })
		anchor := group[0]
		wantLID := anchor.EffectiveLogicalID()
		bad := false
		for _, r := range group[1:] {
			if r.EffectiveLogicalID() != wantLID {
				conflicts = append(conflicts, Conflict{
					ID:       fmt.Sprintf("duplicate_identity:%s:%s", sourceID, prk.recordKey),
					Kind:     "duplicate_identity",
					SourceID: sourceID,
					Refs:     []Ref{recordRef(anchor), recordRef(r)},
					Blocking: true,
					Reason:   fmt.Sprintf("record key %s maps to conflicting logical IDs (%s vs %s) in placement %s", prk.recordKey, wantLID, r.EffectiveLogicalID(), prk.placement),
				})
				bad = true
			}
		}
		if bad {
			conflictedKeys[prk.recordKey] = true
			for _, r := range group {
				conflictedLogicals[r.EffectiveLogicalID()] = true
			}
			continue
		}
		seenVer := make(map[Uint64Str]IngestedRecord, len(group))
		for _, r := range group {
			if prev, ok := seenVer[r.Version]; ok && (recordsConflict(prev, r) || prev.Lossy != r.Lossy) {
				conflicts = append(conflicts, Conflict{
					ID:       fmt.Sprintf("duplicate_body_mismatch:%s:%s:%s", sourceID, prk.recordKey, r.Version.String()),
					Kind:     "duplicate_body_mismatch",
					SourceID: sourceID,
					Refs:     []Ref{recordRef(prev), recordRef(r)},
					Blocking: true,
					Reason:   fmt.Sprintf("conflicting duplicate revision for %s v%s in placement %s", prk.recordKey, r.Version.String(), prk.placement),
				})
				bad = true
			} else {
				seenVer[r.Version] = r
			}
		}
		if bad {
			conflictedKeys[prk.recordKey] = true
			conflictedLogicals[wantLID] = true
			continue
		}
		byRecordKey[prk.recordKey] = append(byRecordKey[prk.recordKey], group...)
	}

	// Phase 2: resolve cross-placement precedence per native RecordKey so
	// legitimate lower-ranked/lossy exports cannot override or alias a primary
	// RecordKey, while equal-precedence disagreements block before grouping.
	recordKeys := make([]string, 0, len(byRecordKey))
	for rk := range byRecordKey {
		recordKeys = append(recordKeys, rk)
	}
	sort.Strings(recordKeys)
	byLogical := make(map[string][]IngestedRecord)
	for _, rk := range recordKeys {
		if conflictedKeys[rk] {
			continue
		}
		topByKey := selectWinningPrecedence(byRecordKey[rk])
		sort.Slice(topByKey, func(i, j int) bool { return compareIngestedRecords(topByKey[i], topByKey[j]) < 0 })
		anchor := topByKey[0]
		wantLID := anchor.EffectiveLogicalID()
		bad := false
		for _, r := range topByKey[1:] {
			if r.EffectiveLogicalID() != wantLID {
				conflicts = append(conflicts, Conflict{
					ID:       fmt.Sprintf("placement_conflict:%s:%s:logical", sourceID, rk),
					Kind:     "placement_conflict",
					SourceID: sourceID,
					Refs:     []Ref{recordRef(anchor), recordRef(r)},
					Blocking: true,
					Reason:   fmt.Sprintf("equal-precedence placements map record key %s to conflicting logical IDs (%s vs %s)", rk, wantLID, r.EffectiveLogicalID()),
				})
				bad = true
			}
		}
		if bad {
			conflictedKeys[rk] = true
			for _, r := range topByKey {
				conflictedLogicals[r.EffectiveLogicalID()] = true
			}
			continue
		}
		seenVer := make(map[Uint64Str]IngestedRecord, len(topByKey))
		for _, r := range topByKey {
			if prev, ok := seenVer[r.Version]; ok && recordsConflict(prev, r) {
				conflicts = append(conflicts, Conflict{
					ID:       fmt.Sprintf("placement_conflict:%s:%s:%s", sourceID, rk, r.Version.String()),
					Kind:     "placement_conflict",
					SourceID: sourceID,
					Refs:     []Ref{recordRef(prev), recordRef(r)},
					Blocking: true,
					Reason:   fmt.Sprintf("equal-precedence placements disagree on %s v%s at role %s", rk, r.Version.String(), r.Role),
				})
				bad = true
			} else {
				seenVer[r.Version] = r
			}
		}
		if bad {
			conflictedKeys[rk] = true
			conflictedLogicals[wantLID] = true
			continue
		}
		byLogical[wantLID] = append(byLogical[wantLID], topByKey...)
	}

	// Phase 3: reconcile per EffectiveLogicalID (for distinct native keys sharing
	// a logical ID) and prevent ambiguous winner-key overwrites.
	logicalIDs := make([]string, 0, len(byLogical))
	for lid := range byLogical {
		logicalIDs = append(logicalIDs, lid)
	}
	sort.Strings(logicalIDs)

	var resolved []resolvedRecord
	winnersByKey := make(map[string]IngestedRecord)

	for _, lid := range logicalIDs {
		if conflictedLogicals[lid] {
			for _, r := range byLogical[lid] {
				conflictedKeys[r.RecordKey] = true
			}
			continue
		}
		top := selectWinningPrecedence(byLogical[lid])
		sort.Slice(top, func(i, j int) bool { return compareIngestedRecords(top[i], top[j]) < 0 })

		winner := top[0]
		groupConflict := false
		for _, r := range top[1:] {
			if r.Version == winner.Version && recordsConflict(r, winner) {
				conflicts = append(conflicts, Conflict{
					ID:       fmt.Sprintf("placement_conflict:%s:%s", sourceID, lid),
					Kind:     "placement_conflict",
					SourceID: sourceID,
					Refs:     []Ref{recordRef(winner), recordRef(r)},
					Blocking: true,
					Reason:   fmt.Sprintf("equal-precedence placements disagree on %s v%s", lid, winner.Version.String()),
				})
				groupConflict = true
			}
		}
		if groupConflict {
			conflictedLogicals[lid] = true
			for _, r := range byLogical[lid] {
				conflictedKeys[r.RecordKey] = true
			}
			continue
		}
		if prev, exists := winnersByKey[winner.RecordKey]; exists {
			conflicts = append(conflicts, Conflict{
				ID:       fmt.Sprintf("duplicate_identity:%s:%s", sourceID, winner.RecordKey),
				Kind:     "duplicate_identity",
				SourceID: sourceID,
				Refs:     []Ref{recordRef(prev), recordRef(winner)},
				Blocking: true,
				Reason:   fmt.Sprintf("ambiguous winner record key %s across logical IDs (%s vs %s)", winner.RecordKey, prev.EffectiveLogicalID(), lid),
			})
			conflictedKeys[winner.RecordKey] = true
			conflictedLogicals[prev.EffectiveLogicalID()] = true
			conflictedLogicals[lid] = true
			continue
		}

		// Canonicalize winning record omitting incidental placement/lineage so
		// identical semantics across equivalent placements yield equal digests.
		canonRec := struct {
			SourceID   string          `json:"sourceId"`
			RecordKey  string          `json:"recordKey"`
			LogicalID  string          `json:"logicalId"`
			Version    Uint64Str       `json:"version"`
			Status     string          `json:"status,omitempty"`
			BodyDigest Digest          `json:"bodyDigest"`
			Body       json.RawMessage `json:"body"`
			Supersedes string          `json:"supersedes,omitempty"`
		}{
			SourceID:   winner.SourceID,
			RecordKey:  winner.RecordKey,
			LogicalID:  winner.EffectiveLogicalID(),
			Version:    winner.Version,
			Status:     winner.Status,
			BodyDigest: winner.BodyDigest,
			Body:       winner.Body,
			Supersedes: winner.Supersedes,
		}
		cb, err := CanonicalJSON(canonRec)
		if err != nil {
			return reconcileOutcome{}, err
		}
		resolved = append(resolved, resolvedRecord{
			rec:       winner,
			canonJSON: cb,
			facets:    slices.Clone(winner.Facets),
		})
		winnersByKey[winner.RecordKey] = winner
	}
	if len(conflictedKeys) > 0 || len(conflictedLogicals) > 0 {
		filtered := resolved[:0]
		for _, rr := range resolved {
			if conflictedKeys[rr.rec.RecordKey] || conflictedLogicals[rr.rec.EffectiveLogicalID()] {
				conflictedKeys[rr.rec.RecordKey] = true
				conflictedLogicals[rr.rec.EffectiveLogicalID()] = true
				delete(winnersByKey, rr.rec.RecordKey)
				continue
			}
			filtered = append(filtered, rr)
		}
		resolved = filtered
	}

	invalidIDs := make(map[string]bool, len(conflictedKeys)+len(conflictedLogicals))
	for k := range conflictedKeys {
		invalidIDs[k] = true
	}
	for lid := range conflictedLogicals {
		invalidIDs[lid] = true
	}
	for _, r := range recs {
		if conflictedKeys[r.RecordKey] || conflictedLogicals[r.EffectiveLogicalID()] {
			invalidIDs[r.RecordKey] = true
			invalidIDs[r.EffectiveLogicalID()] = true
		}
	}

	// Phase 4: normalize all recognized correction edges (envelope Supersedes and
	// body.supersedes, deduped per target), validate predecessors/forks/cycles
	// and dependsOn/derivedFrom chains across unambiguous winners, and exclude
	// ALL invalid chain members AND their transitive dependents BEFORE returning
	// resolved (C05).
	winnerKeyByLogical := make(map[string]string, len(resolved))
	for _, rr := range resolved {
		if lid := rr.rec.EffectiveLogicalID(); lid != "" {
			winnerKeyByLogical[lid] = rr.rec.RecordKey
		}
	}

	corrEdgesByKey, bodySupByKey, bodyDepsByKey, preFilterRemoteSup := collectPhase4ChainRefs(sourceID, resolved, winnersByKey, winnerKeyByLogical)

	invalidWinnerKeys := make(map[string]bool)
	supersededBy := make(map[string][]IngestedRecord)
	supersededChildSeen := make(map[string]map[string]bool)
	localSupTargets := make(map[string][]string, len(resolved))
	for _, rr := range resolved {
		r := rr.rec
		var supTargets []string
		for _, ce := range corrEdgesByKey[r.RecordKey] {
			if !refMatchesSource(ce.scope, sourceID) {
				continue
			}
			if conflictedKeys[ce.targetID] || conflictedLogicals[ce.targetID] {
				conflicts = append(conflicts, Conflict{
					ID:       fmt.Sprintf("ambiguous_predecessor:%s:%s", sourceID, r.RecordKey),
					Kind:     "ambiguous_predecessor",
					SourceID: sourceID,
					Refs:     []Ref{recordRef(r)},
					Blocking: true,
					Reason:   fmt.Sprintf("record %s supersedes conflicted/ambiguous predecessor %s", r.RecordKey, ce.targetID),
				})
				invalidWinnerKeys[r.RecordKey] = true
				continue
			}
			predKey := ""
			if _, ok := winnersByKey[ce.targetID]; ok {
				predKey = ce.targetID
			} else if lk, ok := winnerKeyByLogical[ce.targetID]; ok {
				predKey = lk
			}
			if predKey == "" {
				conflicts = append(conflicts, Conflict{
					ID:       fmt.Sprintf("missing_predecessor:%s:%s", sourceID, r.RecordKey),
					Kind:     "missing_predecessor",
					SourceID: sourceID,
					Refs:     []Ref{recordRef(r)},
					Blocking: true,
					Reason:   fmt.Sprintf("record %s supersedes missing predecessor %s", r.RecordKey, ce.targetID),
				})
				invalidWinnerKeys[r.RecordKey] = true
				continue
			}
			supTargets = append(supTargets, predKey)
			if supersededChildSeen[predKey] == nil {
				supersededChildSeen[predKey] = make(map[string]bool)
			}
			if !supersededChildSeen[predKey][r.RecordKey] {
				supersededChildSeen[predKey][r.RecordKey] = true
				supersededBy[predKey] = append(supersededBy[predKey], r)
			}
		}
		localSupTargets[r.RecordKey] = sortedUniqueStrings(supTargets)
	}
	predKeys := make([]string, 0, len(supersededBy))
	for pred := range supersededBy {
		predKeys = append(predKeys, pred)
	}
	sort.Strings(predKeys)
	for _, pred := range predKeys {
		children := supersededBy[pred]
		if len(children) > 1 {
			refs := make([]Ref, 0, len(children))
			for _, ch := range children {
				refs = append(refs, recordRef(ch))
				invalidWinnerKeys[ch.RecordKey] = true
			}
			conflicts = append(conflicts, Conflict{
				ID:       fmt.Sprintf("correction_fork:%s:%s", sourceID, pred),
				Kind:     "correction_fork",
				SourceID: sourceID,
				Refs:     refs,
				Blocking: true,
				Reason:   fmt.Sprintf("multiple records supersede %s", pred),
			})
		}
	}

	// Detect cycles across normalized correction edges (envelope Supersedes + body.supersedes).
	corrNodes := make([]string, 0, len(resolved))
	for _, rr := range resolved {
		corrNodes = append(corrNodes, rr.rec.RecordKey)
	}
	corrCycEmitted := make(map[string]bool)
	detectGraphCycles(
		corrNodes,
		func(rk string) []string { return localSupTargets[rk] },
		func(m string) {
			invalidWinnerKeys[m] = true
			if !corrCycEmitted[m] {
				corrCycEmitted[m] = true
				conflicts = append(conflicts, Conflict{
					ID:       fmt.Sprintf("correction_cycle:%s:%s", sourceID, m),
					Kind:     "correction_cycle",
					SourceID: sourceID,
					Refs:     []Ref{recordRef(winnersByKey[m])},
					Blocking: true,
					Reason:   fmt.Sprintf("supersedes cycle involving %s", m),
				})
			}
		},
	)

	// Detect cycles in dependsOn / derivedFrom (and mixed correction/dependency cycles) within sourceID.
	localDepTargets := make(map[string][]string, len(resolved))
	for _, rr := range resolved {
		targets := slices.Clone(localSupTargets[rr.rec.RecordKey])
		for _, ref := range bodyDepsByKey[rr.rec.RecordKey] {
			if !refMatchesSource(ref.scope, sourceID) {
				continue
			}
			if _, ok := winnersByKey[ref.id]; ok {
				targets = append(targets, ref.id)
			} else if targetKey, ok := winnerKeyByLogical[ref.id]; ok {
				targets = append(targets, targetKey)
			}
		}
		localDepTargets[rr.rec.RecordKey] = sortedUniqueStrings(targets)
	}
	for _, c := range detectDependencyCycles(sourceID, resolved, localDepTargets, winnersByKey, invalidWinnerKeys) {
		conflicts = append(conflicts, c)
	}

	// Mark initial invalid winner IDs (RecordKey + EffectiveLogicalID) and run
	// transitive fixed-point closure over both Supersedes and dependsOn/derivedFrom.
	for k := range invalidWinnerKeys {
		invalidIDs[k] = true
		if w, ok := winnersByKey[k]; ok {
			invalidIDs[w.EffectiveLogicalID()] = true
		}
	}
	for {
		changed := false
		for _, rr := range resolved {
			rk := rr.rec.RecordKey
			if invalidWinnerKeys[rk] {
				continue
			}
			hit := rr.rec.Supersedes != "" && invalidIDs[rr.rec.Supersedes]
			if !hit {
				for _, ref := range bodySupByKey[rk] {
					if refMatchesSource(ref.scope, sourceID) && invalidIDs[ref.id] {
						hit = true
						break
					}
				}
			}
			if !hit {
				for _, ref := range bodyDepsByKey[rk] {
					if refMatchesSource(ref.scope, sourceID) && invalidIDs[ref.id] {
						hit = true
						break
					}
				}
			}
			if hit {
				invalidWinnerKeys[rk] = true
				invalidIDs[rk] = true
				invalidIDs[rr.rec.EffectiveLogicalID()] = true
				changed = true
			}
		}
		if !changed {
			break
		}
	}

	if len(invalidWinnerKeys) > 0 {
		filtered := resolved[:0]
		for _, rr := range resolved {
			if invalidWinnerKeys[rr.rec.RecordKey] {
				delete(winnersByKey, rr.rec.RecordKey)
				continue
			}
			filtered = append(filtered, rr)
		}
		resolved = filtered
	}
	validIDs := make(map[string]bool, len(resolved)*2)
	for _, rr := range resolved {
		validIDs[rr.rec.RecordKey] = true
		validIDs[rr.rec.EffectiveLogicalID()] = true
	}
	return reconcileOutcome{
		resolved:           resolved,
		conflicts:          conflicts,
		invalidIDs:         invalidIDs,
		validIDs:           validIDs,
		preFilterSupByPred: supersededBy,
		preFilterRemoteSup: preFilterRemoteSup,
	}, nil
}

func buildSourceIndex(
	memoryPin string,
	sourceIDs []string,
	resolved map[string][]resolvedRecord,
	coverage []SourceCoverage,
	cursors map[string]SourceCursor,
) ([]byte, Ref, error) {
	type idxSource struct {
		SourceID      string   `json:"sourceId"`
		RecordDigests []Digest `json:"recordDigests"`
	}
	srcs := make([]idxSource, 0, len(sourceIDs))
	for _, sid := range sourceIDs {
		digs := make([]Digest, 0, len(resolved[sid]))
		for _, rr := range resolved[sid] {
			digs = append(digs, rr.rec.BodyDigest)
		}
		sort.Slice(digs, func(i, j int) bool { return digs[i] < digs[j] })
		srcs = append(srcs, idxSource{SourceID: sid, RecordDigests: digs})
	}
	doc := struct {
		Schema   int                     `json:"schema"`
		Sources  []idxSource             `json:"sources"`
		Coverage []SourceCoverage        `json:"coverage"`
		Cursors  map[string]SourceCursor `json:"cursors"`
	}{Schema: SchemaVersion, Sources: srcs, Coverage: coverage, Cursors: cursors}
	canon, err := CanonicalJSON(doc)
	if err != nil {
		return nil, Ref{}, err
	}
	dig, err := DomainDigest(DomainSourceIndex, SchemaVersion, json.RawMessage(canon))
	if err != nil {
		return nil, Ref{}, err
	}
	return canon, Ref{ID: "source-index", Revision: memoryPin, Digest: dig}, nil
}

func facetObjectRef(kind FacetKind, facetDigest Digest, canonPayloadBytes []byte) Ref {
	return Ref{
		ID:       "facet-" + string(kind),
		Revision: facetDigest.Hex()[:16],
		Digest:   DigestBytes(canonPayloadBytes),
	}
}

func scopeCutToSources(cut Cut, sortedPins []SourcePin, relSources []string) Cut {
	relSet := make(map[string]struct{}, len(relSources))
	for _, sid := range relSources {
		relSet[sid] = struct{}{}
	}
	relPins := make([]SourcePin, 0, len(relSources))
	for _, p := range sortedPins {
		if _, ok := relSet[p.SourceID]; ok {
			relPins = append(relPins, p)
		}
	}
	scoped := cut.Clone()
	scoped.SourcePins = relPins
	return scoped
}

func verifyPreviousPayload(
	pp FacetPayload,
	prevRef FacetRef,
	subject Subject,
	partition string,
	kind FacetKind,
	relSources []string,
	expectedDeps []string,
) (FacetPayload, error) {
	if pp.Kind != kind || pp.Schema != SchemaVersion || pp.Schema != prevRef.Schema || !pp.Subject.Equal(subject) || pp.Partition != partition || pp.LogicalDigest != prevRef.LogicalDigest {
		return FacetPayload{}, NewError(DiagCorrupt, fmt.Sprintf("previous payload digest or header mismatch for facet %q", kind), ErrCorrupt)
	}
	if err := pp.Validate(); err != nil {
		return FacetPayload{}, NewError(DiagCorrupt, fmt.Sprintf("previous payload invalid for facet %q: %v", kind, err), ErrCorrupt)
	}
	if !slices.Equal(pp.InputDependencies, expectedDeps) || !slices.Equal(prevRef.InputDependencies, expectedDeps) {
		return FacetPayload{}, NewError(DiagCorrupt, fmt.Sprintf("previous payload dependencies mismatch for facet %q", kind), ErrCorrupt)
	}
	canonFacts, err := CanonicalizeRawJSON(pp.CanonicalJSON)
	if err != nil {
		return FacetPayload{}, NewError(DiagCorrupt, fmt.Sprintf("previous payload canonical JSON invalid for facet %q: %v", kind, err), ErrCorrupt)
	}
	if !bytes.Equal(canonFacts, pp.CanonicalJSON) {
		return FacetPayload{}, NewError(DiagCorrupt, fmt.Sprintf("previous payload canonical JSON modified for facet %q", kind), ErrCorrupt)
	}
	facetDigest, err := ComputeFacetDigest(partition, kind, SchemaVersion, canonFacts, relSources)
	if err != nil {
		return FacetPayload{}, NewError(DiagCorrupt, fmt.Sprintf("previous payload facet digest error for facet %q: %v", kind, err), ErrCorrupt)
	}
	if facetDigest != prevRef.LogicalDigest {
		return FacetPayload{}, NewError(DiagCorrupt, fmt.Sprintf("previous payload logicalDigest mismatch for facet %q", kind), ErrCorrupt)
	}
	canonPayloadBytes, err := CanonicalJSON(pp)
	if err != nil {
		return FacetPayload{}, NewError(DiagCorrupt, fmt.Sprintf("previous payload encoding error for facet %q: %v", kind, err), ErrCorrupt)
	}
	if prevRef.ObjectRef != facetObjectRef(kind, facetDigest, canonPayloadBytes) {
		return FacetPayload{}, NewError(DiagCorrupt, fmt.Sprintf("previous payload objectRef digest mismatch for facet %q", kind), ErrCorrupt)
	}
	return pp.Clone(), nil
}

func buildFacetInputs(
	kind FacetKind,
	evaluatorVersion string,
	scopedCut Cut,
	limits Limits,
	relSources []string,
	resolved map[string][]resolvedRecord,
	coverage []SourceCoverage,
	conflicts []Conflict,
) (map[string][]json.RawMessage, Digest, error) {
	inputs := make(map[string][]json.RawMessage, len(relSources))
	relSet := make(map[string]struct{}, len(relSources))
	type fpSource struct {
		SourceID string            `json:"sourceId"`
		Records  []json.RawMessage `json:"records"`
	}
	fpSources := make([]fpSource, 0, len(relSources))
	for _, sid := range relSources {
		relSet[sid] = struct{}{}
		bucket := []json.RawMessage{}
		for _, rr := range resolved[sid] {
			if len(rr.facets) > 0 && !slices.Contains(rr.facets, kind) {
				continue
			}
			bucket = append(bucket, slices.Clone(rr.canonJSON))
		}
		inputs[sid] = bucket
		fpSources = append(fpSources, fpSource{SourceID: sid, Records: bucket})
	}
	relCov := []SourceCoverage{}
	for _, c := range coverage {
		if _, ok := relSet[c.SourceID]; ok || c.Facet == kind {
			relCov = append(relCov, c)
		}
	}
	relConf := []Conflict{}
	for _, c := range conflicts {
		if _, ok := relSet[c.SourceID]; ok || c.Facet == kind {
			relConf = append(relConf, c)
		}
	}
	type fpLimits struct {
		MaxItems       int       `json:"maxItems"`
		MaxBytes       int       `json:"maxBytes"`
		MaxSourceBytes int       `json:"maxSourceBytes"`
		MaxDepth       int       `json:"maxDepth"`
		MaxReferences  int       `json:"maxReferences"`
		MaxTokens      int       `json:"maxTokens"`
		PassTimeoutNS  Uint64Str `json:"passTimeoutNs"`
		StaleRetries   int       `json:"staleRetries"`
	}
	fp, err := DomainDigest(DomainFacetInput, SchemaVersion, struct {
		Kind             FacetKind          `json:"kind"`
		Schema           int                `json:"schema"`
		EvaluatorVersion string             `json:"evaluatorVersion"`
		Cut              normalizedCutInput `json:"cut"`
		Limits           fpLimits           `json:"limits"`
		Sources          []fpSource         `json:"sources"`
		Coverage         []SourceCoverage   `json:"coverage"`
		Conflicts        []Conflict         `json:"conflicts"`
	}{
		Kind:             kind,
		Schema:           SchemaVersion,
		EvaluatorVersion: evaluatorVersion,
		Cut: normalizedCutInput{
			Subject:                scopedCut.Subject,
			Partition:              scopedCut.Partition,
			ApprovedManifestDigest: scopedCut.ApprovedManifestDigest,
			MemoryPin:              scopedCut.MemoryPin,
			PolicyRevision:         scopedCut.PolicyRevision,
			DisclosureRevision:     scopedCut.DisclosureRevision,
			ConfigRef:              scopedCut.ConfigRef,
			AsOf:                   scopedCut.AsOf.UTC().Format(time.RFC3339Nano),
			SourcePins:             scopedCut.SourcePins,
			RevocationWatermark:    scopedCut.RevocationWatermark,
		},
		Limits: fpLimits{
			MaxItems:       limits.MaxItems,
			MaxBytes:       limits.MaxBytes,
			MaxSourceBytes: limits.MaxSourceBytes,
			MaxDepth:       limits.MaxDepth,
			MaxReferences:  limits.MaxReferences,
			MaxTokens:      limits.MaxTokens,
			PassTimeoutNS:  Uint64Str(limits.PassTimeout),
			StaleRetries:   limits.StaleRetries,
		},
		Sources:   fpSources,
		Coverage:  normalizeCoverage(relCov),
		Conflicts: normalizeConflicts(relConf),
	})
	if err != nil {
		return nil, "", err
	}
	return inputs, fp, nil
}

func canReuseBase(prev *Generation, cut Cut, evaluatorVersion string) bool {
	if prev == nil {
		return false
	}
	if prev.Schema != SchemaVersion ||
		!prev.Subject.Equal(cut.Subject) ||
		prev.Partition != cut.Partition ||
		prev.EvaluatorVersion != evaluatorVersion ||
		prev.Cut.ApprovedManifestDigest != cut.ApprovedManifestDigest ||
		prev.Cut.MemoryPin != cut.MemoryPin ||
		prev.Cut.PolicyRevision != cut.PolicyRevision ||
		prev.Cut.DisclosureRevision != cut.DisclosureRevision ||
		prev.Cut.RevocationWatermark != cut.RevocationWatermark ||
		!prev.Cut.ConfigRef.Equal(cut.ConfigRef) ||
		!prev.Cut.AsOf.Equal(cut.AsOf) {
		return false
	}
	recomputed, err := ComputeLogicalDigest(prev.Subject, prev.Partition, prev.Cut.PolicyRevision, prev.Cut.ConfigRef, prev.Facets, prev.Coverage, prev.Conflicts)
	return err == nil && recomputed == prev.LogicalDigest
}

func canReuseFacet(prev *Generation, kind FacetKind, expectedDeps []string) bool {
	f, ok := prev.Facet(kind)
	if !ok || f.Kind != kind || f.Schema != SchemaVersion {
		return false
	}
	if f.ObjectRef.ID != "facet-"+string(kind) || f.ObjectRef.Revision != f.LogicalDigest.Hex()[:16] || f.ObjectRef.ScopeRef != "" {
		return false
	}
	return slices.Equal(f.InputDependencies, expectedDeps)
}
