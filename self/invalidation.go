package self

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/WillBeebe/ada/self/internal/claimpolicy"
)

// -----------------------------------------------------------------------------
// Deterministic upstream-first topological sorting (Kahn's algorithm + Ref tie-break).
// -----------------------------------------------------------------------------

// topoSortUpstreamFirst sorts nodes so every upstream dependency u appears
// strictly before any dependent v (edge v -> u in upstreamFn). Ties among ready
// nodes (inDegree == 0) are broken deterministically by claimCompareRef.
// Returns DiagConflict if any directed cycle exists among nodes.
func topoSortUpstreamFirst(nodes []Ref, upstreamFn func(dependent Ref) []Ref) ([]Ref, error) {
	if len(nodes) == 0 {
		return []Ref{}, nil
	}
	unique := claimNormalizeRefs(nodes)
	nodeSet := make(map[Ref]bool, len(unique))
	for _, n := range unique {
		nodeSet[n] = true
	}

	inDegree := make(map[Ref]int, len(unique))
	dependents := make(map[Ref][]Ref, len(unique))
	for _, n := range unique {
		inDegree[n] = 0
	}
	for _, v := range unique {
		seenUp := make(map[Ref]struct{})
		for _, u := range claimNormalizeRefs(upstreamFn(v)) {
			if !nodeSet[u] {
				continue
			}
			if u.Equal(v) {
				return nil, NewError(DiagConflict, fmt.Sprintf("dependency self-loop on %s@%s", v.ID, v.Revision), ErrConflict)
			}
			if _, dup := seenUp[u]; dup {
				continue
			}
			seenUp[u] = struct{}{}
			inDegree[v]++
			dependents[u] = append(dependents[u], v)
		}
	}
	for u := range dependents {
		dependents[u] = claimNormalizeRefs(dependents[u])
	}

	ready := make([]Ref, 0, len(unique))
	for _, n := range unique {
		if inDegree[n] == 0 {
			ready = append(ready, n)
		}
	}
	ready = claimNormalizeRefs(ready)

	order := make([]Ref, 0, len(unique))
	for len(ready) > 0 {
		cur := ready[0]
		ready = ready[1:]
		order = append(order, cur)
		inserted := false
		for _, dep := range dependents[cur] {
			inDegree[dep]--
			if inDegree[dep] == 0 {
				ready = append(ready, dep)
				inserted = true
			}
		}
		if inserted {
			sort.Slice(ready, func(i, j int) bool {
				return claimCompareRef(ready[i], ready[j]) < 0
			})
		}
	}
	if len(order) != len(unique) {
		return nil, NewError(DiagConflict, "cycle detected in claim dependency graph", ErrConflict)
	}
	return order, nil
}

// -----------------------------------------------------------------------------
// Pure-stdlib ClaimDependencyIndex implementing self.ClaimDependencyReader.
// -----------------------------------------------------------------------------

type scopedDepPartition struct {
	subject    Subject
	scopeRef   string
	claims     map[Ref]struct{}
	edges      []ClaimEdge
	incident   map[Ref][]ClaimEdge
	dependents map[Ref][]Ref // upstream -> dependents (EdgeDependsOn + EdgeDerivedFrom)
	upstreams  map[Ref][]Ref // dependent -> upstreams (EdgeDependsOn + EdgeDerivedFrom)
}

// ClaimDependencyIndex is a pure-stdlib, deterministic, subject- and
// partition-isolated implementation of ClaimDependencyReader. It requires no
// external daemon and enforces acyclic dependsOn/derivedFrom propagation with
// upstream-first topological ordering.
type ClaimDependencyIndex struct {
	partitions map[string]map[string]*scopedDepPartition // subject.Key() -> scopeRef -> partition
}

var _ ClaimDependencyReader = (*ClaimDependencyIndex)(nil)

// NewClaimDependencyIndex constructs a validated ClaimDependencyIndex for one
// (subject, scopeRef) partition from claims and explicit typed edges.
func NewClaimDependencyIndex(subject Subject, scopeRef string, claims []Claim, extraEdges []ClaimEdge) (*ClaimDependencyIndex, error) {
	idx := &ClaimDependencyIndex{
		partitions: make(map[string]map[string]*scopedDepPartition),
	}
	if err := idx.AddPartition(subject, scopeRef, claims, extraEdges); err != nil {
		return nil, err
	}
	return idx, nil
}

// AddPartition adds or replaces one validated (subject, scopeRef) partition
// inside idx while maintaining strict isolation across subjects and partitions.
func (idx *ClaimDependencyIndex) AddPartition(subject Subject, scopeRef string, claims []Claim, extraEdges []ClaimEdge) error {
	if idx == nil {
		return NewError(DiagIncompatible, "nil ClaimDependencyIndex", ErrInvalid)
	}
	if err := firstErr(subject.Validate(), validateID("scopeRef", scopeRef)); err != nil {
		return err
	}
	if idx.partitions == nil {
		idx.partitions = make(map[string]map[string]*scopedDepPartition)
	}

	part := &scopedDepPartition{
		subject:    subject,
		scopeRef:   scopeRef,
		claims:     make(map[Ref]struct{}, len(claims)),
		incident:   make(map[Ref][]ClaimEdge),
		dependents: make(map[Ref][]Ref),
		upstreams:  make(map[Ref][]Ref),
	}

	edgeSet := make(map[ClaimEdge]struct{})
	addEdge := func(e ClaimEdge) error {
		if err := e.Validate(); err != nil {
			return err
		}
		edec, err := claimpolicy.TryClassifyEdgeKind(string(e.Kind))
		if err != nil || !edec.Valid {
			return NewError(DiagIncompatible, fmt.Sprintf("unknown claim edge kind %q", e.Kind), ErrInvalid)
		}
		if (e.From.ScopeRef != "" && e.From.ScopeRef != scopeRef) || (e.To.ScopeRef != "" && e.To.ScopeRef != scopeRef) {
			return NewError(DiagConflict, fmt.Sprintf("cross-scope claim edge %s (%s -> %s)", e.Kind, e.From.ID, e.To.ID), ErrConflict)
		}
		if e.From.ScopeRef == "" {
			e.From.ScopeRef = scopeRef
		}
		if e.To.ScopeRef == "" {
			e.To.ScopeRef = scopeRef
		}
		edgeSet[e] = struct{}{}
		return nil
	}

	var allNodes []Ref
	for i, c := range claims {
		if err := c.Validate(); err != nil {
			return fmt.Errorf("claims[%d]: %w", i, err)
		}
		if !c.Subject.Equal(subject) || c.ScopeRef != scopeRef {
			return NewError(DiagConflict, fmt.Sprintf("claims[%d] %s@%s subject/scope mismatch", i, c.ID, c.Revision), ErrConflict)
		}
		ref, err := ClaimRef(c)
		if err != nil {
			return err
		}
		part.claims[ref] = struct{}{}
		allNodes = append(allNodes, ref)
		for _, dep := range c.DependsOn {
			if err := addEdge(ClaimEdge{Kind: EdgeDependsOn, From: ref, To: dep}); err != nil {
				return err
			}
		}
		if c.Supersedes != nil {
			if err := addEdge(ClaimEdge{Kind: EdgeSupersedes, From: ref, To: *c.Supersedes}); err != nil {
				return err
			}
		}
	}
	for _, e := range extraEdges {
		if err := addEdge(e); err != nil {
			return err
		}
	}

	edges := make([]ClaimEdge, 0, len(edgeSet))
	for e := range edgeSet {
		edges = append(edges, e)
		part.incident[e.From] = append(part.incident[e.From], e)
		part.incident[e.To] = append(part.incident[e.To], e)
		if e.Kind == EdgeDependsOn || e.Kind == EdgeDerivedFrom {
			part.dependents[e.To] = append(part.dependents[e.To], e.From)
			part.upstreams[e.From] = append(part.upstreams[e.From], e.To)
			allNodes = append(allNodes, e.From, e.To)
		}
	}
	claimSortEdges(edges)
	part.edges = edges
	for r := range part.incident {
		claimSortEdges(part.incident[r])
	}
	for r := range part.dependents {
		part.dependents[r] = claimNormalizeRefs(part.dependents[r])
	}
	for r := range part.upstreams {
		part.upstreams[r] = claimNormalizeRefs(part.upstreams[r])
	}

	// Verify acyclicity across dependsOn + derivedFrom propagation graph.
	if _, err := topoSortUpstreamFirst(allNodes, func(dep Ref) []Ref {
		return part.upstreams[dep]
	}); err != nil {
		return err
	}

	sk := subject.Key()
	if idx.partitions[sk] == nil {
		idx.partitions[sk] = make(map[string]*scopedDepPartition)
	}
	idx.partitions[sk][scopeRef] = part
	return nil
}

// AffectedBy computes the scoped reverse dependency closure reachable from
// rootRefs along dependsOn and derivedFrom edges, returned in deterministic
// upstream-first topological order with stable Ref tie-breaks.
//
// When maxDepth == 0, traversal computes the complete unbounded closure (never
// silently capped at MaxExplanationDepth) and fails closed with DiagBudgetExceeded
// if the closure exceeds MaxListItems. When maxDepth > 0, traversal bounds hops
// to the explicit caller-requested maxDepth.
func (idx *ClaimDependencyIndex) AffectedBy(ctx context.Context, subject Subject, rootRefs []Ref, maxDepth int) ([]Ref, error) {
	if err := ctx.Err(); err != nil {
		return nil, NewError(DiagUnavailable, "affectedBy cancelled", err)
	}
	if err := subject.Validate(); err != nil {
		return nil, err
	}
	if maxDepth < 0 {
		return nil, NewError(DiagBudgetExceeded, "maxDepth must be >= 0", ErrInvalid)
	}
	if len(rootRefs) == 0 || idx == nil {
		return []Ref{}, nil
	}
	for i, r := range rootRefs {
		if err := wrapField(fmt.Sprintf("rootRefs[%d]", i), r.Validate()); err != nil {
			return nil, err
		}
	}
	byScope := idx.partitions[subject.Key()]
	if len(byScope) == 0 {
		return []Ref{}, nil
	}

	// Group roots by explicit ScopeRef (or matching partition if single scope).
	rootsByScope := make(map[string][]Ref)
	for _, r := range rootRefs {
		if r.ScopeRef != "" {
			if _, ok := byScope[r.ScopeRef]; ok {
				rootsByScope[r.ScopeRef] = append(rootsByScope[r.ScopeRef], r)
			}
			continue
		}
		if len(byScope) == 1 {
			for sc := range byScope {
				cp := r
				cp.ScopeRef = sc
				rootsByScope[sc] = append(rootsByScope[sc], cp)
			}
		}
	}

	scopeNames := make([]string, 0, len(rootsByScope))
	for sc := range rootsByScope {
		scopeNames = append(scopeNames, sc)
	}
	sort.Strings(scopeNames)

	var combined []Ref
	for _, sc := range scopeNames {
		part := byScope[sc]
		visited := make(map[Ref]int)
		type qItem struct {
			ref   Ref
			depth int
		}
		roots := claimNormalizeRefs(rootsByScope[sc])
		queue := make([]qItem, 0, len(roots))
		for _, r := range roots {
			_, hasClaim := part.claims[r]
			_, hasDeps := part.dependents[r]
			if !hasClaim && !hasDeps {
				continue
			}
			visited[r] = 0
			if len(visited) > MaxListItems {
				return nil, NewError(DiagBudgetExceeded, "affected closure exceeds MaxListItems", ErrBudgetExceeded)
			}
			queue = append(queue, qItem{ref: r, depth: 0})
		}
		for len(queue) > 0 {
			if err := ctx.Err(); err != nil {
				return nil, NewError(DiagUnavailable, "affectedBy cancelled", err)
			}
			cur := queue[0]
			queue = queue[1:]
			if maxDepth > 0 && cur.depth >= maxDepth {
				continue
			}
			for _, dep := range part.dependents[cur.ref] {
				nextDepth := cur.depth + 1
				if prev, seen := visited[dep]; !seen || nextDepth < prev {
					visited[dep] = nextDepth
					if len(visited) > MaxListItems {
						return nil, NewError(DiagBudgetExceeded, "affected closure exceeds MaxListItems", ErrBudgetExceeded)
					}
					queue = append(queue, qItem{ref: dep, depth: nextDepth})
				}
			}
		}
		if len(visited) == 0 {
			continue
		}
		reached := make([]Ref, 0, len(visited))
		for r := range visited {
			reached = append(reached, r)
		}
		ordered, err := topoSortUpstreamFirst(reached, func(dep Ref) []Ref {
			return part.upstreams[dep]
		})
		if err != nil {
			return nil, err
		}
		combined = append(combined, ordered...)
		if len(combined) > MaxListItems {
			return nil, NewError(DiagBudgetExceeded, "combined affected closure exceeds MaxListItems", ErrBudgetExceeded)
		}
	}
	if combined == nil {
		return []Ref{}, nil
	}
	return combined, nil
}

// EdgesFor returns all scoped typed ClaimEdges incident to claimRef for subject
// in deterministic canonical order.
func (idx *ClaimDependencyIndex) EdgesFor(ctx context.Context, subject Subject, claimRef Ref) ([]ClaimEdge, error) {
	if err := ctx.Err(); err != nil {
		return nil, NewError(DiagUnavailable, "edgesFor cancelled", err)
	}
	if err := firstErr(subject.Validate(), claimRef.Validate()); err != nil {
		return nil, err
	}
	if idx == nil {
		return []ClaimEdge{}, nil
	}
	byScope := idx.partitions[subject.Key()]
	if len(byScope) == 0 {
		return []ClaimEdge{}, nil
	}
	var part *scopedDepPartition
	if claimRef.ScopeRef != "" {
		part = byScope[claimRef.ScopeRef]
	} else if len(byScope) == 1 {
		for sc, p := range byScope {
			part = p
			claimRef.ScopeRef = sc
		}
	}
	if part == nil {
		return []ClaimEdge{}, nil
	}
	return slices.Clone(part.incident[claimRef]), nil
}

// -----------------------------------------------------------------------------
// Complete fixed-point revocation solver (C06/C10: unbounded safety closure).
// -----------------------------------------------------------------------------

type revocationFixedPoint struct {
	partition        string
	revMatch         revocationMatcher
	removedClaims    map[Ref]bool
	revokedEvRefs    map[Ref]bool
	partialRevClaims map[Ref]bool
}

func (fp revocationFixedPoint) isRevokedRef(r Ref) bool {
	if fp.removedClaims[r] || fp.revokedEvRefs[r] || fp.revMatch.matchesRef(r) {
		return true
	}
	if r.ScopeRef == "" && fp.partition != "" {
		norm := r
		norm.ScopeRef = fp.partition
		if fp.removedClaims[norm] || fp.revokedEvRefs[norm] || fp.revMatch.matchesRef(norm) {
			return true
		}
	}
	return false
}

// computeRevocationFixedPoint resolves every directly revoked claim, directly
// revoked evidence ref, label-revoked claim/evidence ref, sole-support-revoked
// claim, and every transitive dependent (DependsOn, DerivedFrom, or sole-support
// Supporting) to a complete fixed point without any explanation-depth truncation.
//
// When revMatch.labels is non-empty, complete label metadata (claimLabels for
// every claim and evidence/evidenceLabels for every referenced evidence ref) is
// required; missing metadata fails closed with DiagIncompleteHistory so labeled
// data is never silently returned un-scrubbed.
func computeRevocationFixedPoint(
	facet KnowledgeFacet,
	revMatch revocationMatcher,
	claimLabels map[Ref][]string,
	evidence map[Ref]EvidenceRef,
	evidenceLabels map[Ref][]string,
) (revocationFixedPoint, error) {
	fp := revocationFixedPoint{
		partition:        facet.Partition,
		revMatch:         revMatch,
		removedClaims:    make(map[Ref]bool),
		revokedEvRefs:    make(map[Ref]bool),
		partialRevClaims: make(map[Ref]bool),
	}
	if len(facet.Claims) > MaxListItems {
		return revocationFixedPoint{}, NewError(DiagBudgetExceeded, "facet claims exceed MaxListItems", ErrBudgetExceeded)
	}

	hasLabelRevocations := len(revMatch.labels) > 0
	claimsByRef := make(map[Ref]Claim, len(facet.Claims))
	claimRefs := make([]Ref, 0, len(facet.Claims))
	depEdgesByClaim := make(map[Ref][]Ref, len(facet.Claims))

	for _, c := range facet.Claims {
		ref, err := ClaimRef(c)
		if err != nil {
			return revocationFixedPoint{}, err
		}
		claimsByRef[ref] = c
		claimRefs = append(claimRefs, ref)
		depEdgesByClaim[ref] = append(depEdgesByClaim[ref], c.DependsOn...)
	}
	for _, e := range facet.Edges {
		if e.Kind != EdgeDependsOn && e.Kind != EdgeDerivedFrom {
			continue
		}
		from := e.From
		to := e.To
		if from.ScopeRef == "" {
			from.ScopeRef = facet.Partition
		}
		if to.ScopeRef == "" {
			to.ScopeRef = facet.Partition
		}
		if _, ok := claimsByRef[from]; ok {
			depEdgesByClaim[from] = append(depEdgesByClaim[from], to)
		}
	}
	for ref := range depEdgesByClaim {
		depEdgesByClaim[ref] = claimNormalizeRefs(depEdgesByClaim[ref])
	}

	lookupEvidenceLabels := func(r Ref) ([]string, bool) {
		norm := r
		if norm.ScopeRef == "" {
			norm.ScopeRef = facet.Partition
		}
		var out []string
		found := false
		if evidenceLabels != nil {
			if lbls, ok := evidenceLabels[r]; ok {
				out = append(out, lbls...)
				found = true
			} else if lbls, ok := evidenceLabels[norm]; ok {
				out = append(out, lbls...)
				found = true
			}
		}
		if evidence != nil {
			if ev, ok := evidence[r]; ok {
				out = append(out, ev.LabelRefs...)
				found = true
			} else if ev, ok := evidence[norm]; ok {
				out = append(out, ev.LabelRefs...)
				found = true
			}
		}
		return out, found
	}

	labelsMatchRevoked := func(lbls []string) bool {
		for _, lbl := range lbls {
			if _, hit := revMatch.labels[lbl]; hit {
				return true
			}
		}
		return false
	}

	// Step 1: Index all directly revoked evidence & method refs (by ID/digest/label)
	// and enforce fail-closed label metadata completeness when label revocation is active.
	for er, lbls := range evidenceLabels {
		norm := er
		if norm.ScopeRef == "" {
			norm.ScopeRef = facet.Partition
		}
		if revMatch.matchesRef(er) || revMatch.matchesRef(norm) || labelsMatchRevoked(lbls) {
			fp.revokedEvRefs[er] = true
			fp.revokedEvRefs[norm] = true
		}
	}
	for er, ev := range evidence {
		evKey := Ref{ID: ev.RecordID, Revision: ev.Revision, Digest: ev.Digest, ScopeRef: ev.ScopeRef}
		if revMatch.matchesRef(er) || revMatch.matchesRef(evKey) || labelsMatchRevoked(ev.LabelRefs) {
			fp.revokedEvRefs[er] = true
			fp.revokedEvRefs[evKey] = true
		}
		if ev.MethodRef != nil {
			m := *ev.MethodRef
			mNorm := m
			if mNorm.ScopeRef == "" {
				mNorm.ScopeRef = facet.Partition
			}
			if revMatch.matchesRef(m) || revMatch.matchesRef(mNorm) {
				fp.revokedEvRefs[m] = true
				fp.revokedEvRefs[mNorm] = true
				fp.revokedEvRefs[er] = true
				fp.revokedEvRefs[evKey] = true
			} else if lbls, ok := lookupEvidenceLabels(m); ok && labelsMatchRevoked(lbls) {
				fp.revokedEvRefs[m] = true
				fp.revokedEvRefs[mNorm] = true
				fp.revokedEvRefs[er] = true
				fp.revokedEvRefs[evKey] = true
			}
		}
		if ev.CorrectionHead != nil {
			ch := *ev.CorrectionHead
			chNorm := ch
			if chNorm.ScopeRef == "" {
				chNorm.ScopeRef = facet.Partition
			}
			if revMatch.matchesRef(ch) || revMatch.matchesRef(chNorm) {
				fp.revokedEvRefs[ch] = true
				fp.revokedEvRefs[chNorm] = true
				fp.revokedEvRefs[er] = true
				fp.revokedEvRefs[evKey] = true
			} else if lbls, ok := lookupEvidenceLabels(ch); ok && labelsMatchRevoked(lbls) {
				fp.revokedEvRefs[ch] = true
				fp.revokedEvRefs[chNorm] = true
				fp.revokedEvRefs[er] = true
				fp.revokedEvRefs[evKey] = true
			}
		}
	}
	// Propagate revoked method/correction refs across the evidence pool to fixed point.
	for {
		evChanged := false
		for er, ev := range evidence {
			evKey := Ref{ID: ev.RecordID, Revision: ev.Revision, Digest: ev.Digest, ScopeRef: ev.ScopeRef}
			if fp.isRevokedRef(er) && fp.isRevokedRef(evKey) {
				continue
			}
			if (ev.MethodRef != nil && fp.isRevokedRef(*ev.MethodRef)) ||
				(ev.CorrectionHead != nil && fp.isRevokedRef(*ev.CorrectionHead)) {
				fp.revokedEvRefs[er] = true
				fp.revokedEvRefs[evKey] = true
				evChanged = true
			}
		}
		if !evChanged {
			break
		}
	}

	for _, ref := range claimRefs {
		c := claimsByRef[ref]
		if hasLabelRevocations {
			if claimLabels == nil {
				return revocationFixedPoint{}, NewError(DiagIncompleteHistory, "label revocation requires claim label metadata; withholding unresolved facet", ErrUnavailable)
			}
			lbls, hasMeta := claimLabels[ref]
			if !hasMeta {
				refNoScope := ref
				refNoScope.ScopeRef = ""
				lbls, hasMeta = claimLabels[refNoScope]
			}
			if !hasMeta {
				return revocationFixedPoint{}, NewError(DiagIncompleteHistory, "label revocation requires complete claim label metadata; withholding unresolved facet", ErrUnavailable)
			}
			if labelsMatchRevoked(lbls) {
				fp.removedClaims[ref] = true
			}
		} else if claimLabels != nil {
			if lbls, ok := claimLabels[ref]; ok && labelsMatchRevoked(lbls) {
				fp.removedClaims[ref] = true
			}
		}
		if revMatch.matchesRef(ref) {
			fp.removedClaims[ref] = true
		}

		// Verify evidence and method-ref label metadata when label revocation is
		// active and seed revoked evidence/method refs referenced by this claim.
		checkEvRefs := func(refs []Ref) error {
			for _, r := range refs {
				norm := r
				if norm.ScopeRef == "" {
					norm.ScopeRef = facet.Partition
				}
				if _, isClaim := claimsByRef[norm]; isClaim {
					continue
				}
				if revMatch.matchesRef(r) || revMatch.matchesRef(norm) || fp.isRevokedRef(r) || fp.isRevokedRef(norm) {
					fp.revokedEvRefs[r] = true
					fp.revokedEvRefs[norm] = true
					continue
				}
				lbls, hasEvMeta := lookupEvidenceLabels(r)
				if hasLabelRevocations && !hasEvMeta {
					return NewError(DiagIncompleteHistory, "label revocation requires complete evidence and method label metadata; withholding unresolved facet", ErrUnavailable)
				}
				if hasEvMeta && labelsMatchRevoked(lbls) {
					fp.revokedEvRefs[r] = true
					fp.revokedEvRefs[norm] = true
					continue
				}
				// If evidence ref carries its own MethodRef or CorrectionHead, include
				// those in label preflight and revocation propagation as well.
				if evidence != nil {
					ev, ok := evidence[r]
					if !ok {
						ev, ok = evidence[norm]
					}
					if ok {
						for _, sub := range []*Ref{ev.MethodRef, ev.CorrectionHead} {
							if sub == nil {
								continue
							}
							subNorm := *sub
							if subNorm.ScopeRef == "" {
								subNorm.ScopeRef = facet.Partition
							}
							if revMatch.matchesRef(*sub) || revMatch.matchesRef(subNorm) || fp.isRevokedRef(*sub) || fp.isRevokedRef(subNorm) {
								fp.revokedEvRefs[*sub] = true
								fp.revokedEvRefs[subNorm] = true
								fp.revokedEvRefs[r] = true
								fp.revokedEvRefs[norm] = true
								continue
							}
							subLbls, hasSubMeta := lookupEvidenceLabels(*sub)
							if hasLabelRevocations && !hasSubMeta {
								return NewError(DiagIncompleteHistory, "label revocation requires complete method label metadata; withholding unresolved facet", ErrUnavailable)
							}
							if hasSubMeta && labelsMatchRevoked(subLbls) {
								fp.revokedEvRefs[*sub] = true
								fp.revokedEvRefs[subNorm] = true
								fp.revokedEvRefs[r] = true
								fp.revokedEvRefs[norm] = true
							}
						}
					}
				}
			}
			return nil
		}
		var methodRefs []Ref
		if c.MethodRef != nil {
			methodRefs = []Ref{*c.MethodRef}
		}
		if err := firstErr(checkEvRefs(methodRefs), checkEvRefs(c.Supporting), checkEvRefs(c.Contrary), checkEvRefs(depEdgesByClaim[ref])); err != nil {
			return revocationFixedPoint{}, err
		}
		if c.MethodRef != nil && fp.isRevokedRef(*c.MethodRef) {
			fp.removedClaims[ref] = true
		}
	}

	// Step 2: Complete unbounded fixed-point propagation.
	// Any claim whose MethodRef is revoked, whose DependsOn/DerivedFrom premise
	// is revoked/removed, OR whose Supporting basis was revoked leaving zero
	// surviving non-revoked basis is removed completely, cascading until convergence.
	for {
		changed := false
		for _, ref := range claimRefs {
			if fp.removedClaims[ref] {
				continue
			}
			c := claimsByRef[ref]
			if c.MethodRef != nil && fp.isRevokedRef(*c.MethodRef) {
				fp.removedClaims[ref] = true
				changed = true
				continue
			}
			depRevoked := false
			survDepCount := 0
			for _, d := range depEdgesByClaim[ref] {
				norm := d
				if norm.ScopeRef == "" {
					norm.ScopeRef = facet.Partition
				}
				if fp.isRevokedRef(d) || fp.isRevokedRef(norm) {
					depRevoked = true
					break
				}
				survDepCount++
			}
			if depRevoked {
				fp.removedClaims[ref] = true
				changed = true
				continue
			}

			hadRevSup := false
			survSupCount := 0
			for _, s := range c.Supporting {
				norm := s
				if norm.ScopeRef == "" {
					norm.ScopeRef = facet.Partition
				}
				if fp.isRevokedRef(s) || fp.isRevokedRef(norm) {
					hadRevSup = true
					continue
				}
				survSupCount++
			}
			survConCount := 0
			for _, con := range c.Contrary {
				norm := con
				if norm.ScopeRef == "" {
					norm.ScopeRef = facet.Partition
				}
				if fp.isRevokedRef(con) || fp.isRevokedRef(norm) {
					continue
				}
				survConCount++
			}
			if hadRevSup && survSupCount == 0 && survDepCount == 0 && survConCount == 0 {
				fp.removedClaims[ref] = true
				changed = true
			}
		}
		if !changed {
			break
		}
	}

	// Step 3: Record surviving claims that experienced partial revocation
	// (e.g. one of multiple supporting or contrary refs scrubbed) so they are
	// immediately suppressed until revalidated on surviving evidence.
	for _, ref := range claimRefs {
		if fp.removedClaims[ref] {
			continue
		}
		c := claimsByRef[ref]
		for _, s := range c.Supporting {
			norm := s
			if norm.ScopeRef == "" {
				norm.ScopeRef = facet.Partition
			}
			if fp.isRevokedRef(s) || fp.isRevokedRef(norm) {
				fp.partialRevClaims[ref] = true
				break
			}
		}
		for _, con := range c.Contrary {
			norm := con
			if norm.ScopeRef == "" {
				norm.ScopeRef = facet.Partition
			}
			if fp.isRevokedRef(con) || fp.isRevokedRef(norm) {
				fp.partialRevClaims[ref] = true
				break
			}
		}
	}

	return fp, nil
}

// -----------------------------------------------------------------------------
// Synchronous immediate suppression & selective revalidation (Experiment B, C06).
// -----------------------------------------------------------------------------

// SuppressionRequest describes an immediate suppression pass run before any
// affected claim can be reused (e.g., clock crossing ReviewAfter, counterexample
// arrival, parent correction, config drift, or revocation).
//
// Safety propagation (both revocation removal and stale invalidation closure)
// ALWAYS runs to a complete fixed point and is NEVER silently truncated by
// MaxDepth or MaxExplanationDepth.
type SuppressionRequest struct {
	Facet            KnowledgeFacet
	AsOf             time.Time
	ConfigRef        *ConfigRef
	ConfigDimensions map[string]string
	ClaimConfigDims  map[Ref]map[string]string
	ClaimLabels      map[Ref][]string
	Evidence         map[Ref]EvidenceRef
	EvidenceLabels   map[Ref][]string
	ChangedRoots     []Ref
	Revocations      RevocationSet
	Registry         *PredicateRegistry
	DependencyReader ClaimDependencyReader
	MaxDepth         int
}

// SuppressionResult holds the immediately suppressed KnowledgeFacet (affected
// claims marked stale/unusable, revoked items completely removed, unrelated
// claims preserved intact), scrubbed evidence/label metadata, the deterministic
// upstream-first revalidation queue, and pinned input digests.
type SuppressionResult struct {
	Facet               KnowledgeFacet
	Evidence            map[Ref]EvidenceRef
	ClaimLabels         map[Ref][]string
	AffectedOrder       []Ref
	Unaffected          []Ref
	PinnedInputs        map[Ref]Digest
	IndexInconsistent   bool
	IndexFallbackReason string
}

// SuppressAffected immediately suppresses affected claims (marking CurrencyStale
// and CoverageStale) and completely removes revoked claims/refs BEFORE any
// reuse, returning the upstream-first revalidation order and unaffected set.
//
// Safety invariants (C06/C10):
//  1. All revocation seeds (direct claims, labels, evidence, and lost sole
//     support) propagate to a complete unbounded fixed point BEFORE any output
//     claims, edges, refs, or queues are constructed.
//  2. Label revocations fail closed unless complete label metadata is provided.
//  3. Safety closures are never silently truncated to explanation depth; budget
//     overflow fails closed with DiagBudgetExceeded and an inconsistent external
//     DependencyReader invalidates the entire surviving partition.
func SuppressAffected(ctx context.Context, req SuppressionRequest) (SuppressionResult, error) {
	if err := ctx.Err(); err != nil {
		return SuppressionResult{}, NewError(DiagUnavailable, "suppress cancelled", err)
	}
	if err := firstErr(req.Facet.Validate(), req.Revocations.Validate()); err != nil {
		return SuppressionResult{}, err
	}
	if req.MaxDepth < 0 {
		return SuppressionResult{}, NewError(DiagBudgetExceeded, "maxDepth must be >= 0", ErrInvalid)
	}
	reg := req.Registry
	if reg == nil {
		reg = NewDefaultPredicateRegistry()
	}
	asOf := req.AsOf
	if asOf.IsZero() {
		asOf = req.Facet.AsOf
	}
	asOf = asOf.UTC()

	revMatch := newRevocationMatcher(req.Revocations)

	// Step 1: Complete unbounded fixed-point revocation removal BEFORE building
	// any output claims, edges, or queues (never truncated by req.MaxDepth).
	revFP, err := computeRevocationFixedPoint(req.Facet, revMatch, req.ClaimLabels, req.Evidence, req.EvidenceLabels)
	if err != nil {
		return SuppressionResult{}, err
	}

	if req.ConfigRef != nil {
		if err := req.ConfigRef.Validate(); err != nil {
			return SuppressionResult{}, err
		}
	}
	configRefChanged := req.ConfigRef != nil && !req.ConfigRef.Equal(req.Facet.ConfigRef)
	lookupClaimDims := func(ref Ref) map[string]string {
		if req.ClaimConfigDims == nil {
			return nil
		}
		if d, ok := req.ClaimConfigDims[ref]; ok {
			return d
		}
		noScope := ref
		noScope.ScopeRef = ""
		return req.ClaimConfigDims[noScope]
	}

	// Step 2: Scrub surviving claims and surviving edges after fixed-point removal.
	survivingClaims := make([]Claim, 0, len(req.Facet.Claims))
	survivingByRef := make(map[Ref]Claim, len(req.Facet.Claims))
	directAffected := make(map[Ref]bool)
	claimSupDependents := make(map[Ref][]Ref) // upstream claim -> surviving claims citing it in Supporting

	for _, c := range req.Facet.Claims {
		ref, err := ClaimRef(c)
		if err != nil {
			return SuppressionResult{}, err
		}
		if revFP.removedClaims[ref] {
			continue
		}
		cp := c.Clone()
		cp.Supporting = filterRevFPNonRevokedRefs(cp.Supporting, revFP)
		cp.Contrary = filterRevFPNonRevokedRefs(cp.Contrary, revFP)
		cp.DependsOn = filterRevFPNonRevokedRefs(cp.DependsOn, revFP)
		if cp.Supersedes != nil && revFP.isRevokedRef(*cp.Supersedes) {
			cp.Supersedes = nil
		}
		survivingClaims = append(survivingClaims, cp)
		survivingByRef[ref] = cp

		if revFP.partialRevClaims[ref] {
			directAffected[ref] = true
		}
		if (cp.ReviewAfter != nil && !asOf.Before(*cp.ReviewAfter)) || cp.ValidFrom.After(asOf) {
			directAffected[ref] = true
		}
		if spec, ok := reg.LookupLatest(cp.Predicate); ok {
			if configDriftDetected(spec, configRefChanged, lookupClaimDims(ref), req.ConfigDimensions) {
				directAffected[ref] = true
			}
		} else if configRefChanged || len(req.ConfigDimensions) > 0 {
			// Unknown predicate cannot be proven config-independent on config drift.
			directAffected[ref] = true
		}
	}
	for ref, cp := range survivingByRef {
		for _, sr := range cp.Supporting {
			norm := sr
			if norm.ScopeRef == "" {
				norm.ScopeRef = req.Facet.Partition
			}
			if _, isClaim := survivingByRef[norm]; isClaim && !norm.Equal(ref) {
				claimSupDependents[norm] = append(claimSupDependents[norm], ref)
			}
		}
	}

	survivingEdges := make([]ClaimEdge, 0, len(req.Facet.Edges))
	for _, e := range req.Facet.Edges {
		from := e.From
		to := e.To
		if from.ScopeRef == "" {
			from.ScopeRef = req.Facet.Partition
		}
		if to.ScopeRef == "" {
			to.ScopeRef = req.Facet.Partition
		}
		if revFP.removedClaims[from] || revFP.removedClaims[to] || revFP.isRevokedRef(from) || revFP.isRevokedRef(to) {
			continue
		}
		survivingEdges = append(survivingEdges, e)
	}
	claimSortEdges(survivingEdges)

	for _, r := range req.ChangedRoots {
		if err := r.Validate(); err != nil {
			return SuppressionResult{}, err
		}
		if r.ScopeRef == "" {
			r.ScopeRef = req.Facet.Partition
		}
		if r.ScopeRef != req.Facet.Partition {
			return SuppressionResult{}, NewError(DiagConflict, fmt.Sprintf("changedRoot %s@%s scope mismatch", r.ID, r.Revision), ErrConflict)
		}
		if revFP.removedClaims[r] || revFP.isRevokedRef(r) {
			continue
		}
		directAffected[r] = true
	}

	// Step 3: Compute complete unbounded invalidation closure over surviving
	// claims (DependsOn, DerivedFrom, and claim-to-claim Supporting).
	survivingIdx, err := NewClaimDependencyIndex(req.Facet.Subject, req.Facet.Partition, survivingClaims, survivingEdges)
	if err != nil {
		return SuppressionResult{}, err
	}

	// Expand directAffected to a complete fixed point across survivingIdx (maxDepth=0)
	// and claim-to-claim Supporting edges.
	roots := make([]Ref, 0, len(directAffected))
	for r := range directAffected {
		roots = append(roots, r)
	}
	roots = claimNormalizeRefs(roots)

	localAffected, err := survivingIdx.AffectedBy(ctx, req.Facet.Subject, roots, 0)
	if err != nil {
		return SuppressionResult{}, err
	}
	// Propagate across claim-to-claim Supporting links until fixed point.
	affectedSet := make(map[Ref]bool, len(localAffected))
	for _, r := range localAffected {
		affectedSet[r] = true
	}
	for {
		var extraRoots []Ref
		for r := range affectedSet {
			for _, dep := range claimSupDependents[r] {
				if !affectedSet[dep] {
					affectedSet[dep] = true
					extraRoots = append(extraRoots, dep)
				}
			}
		}
		if len(extraRoots) == 0 {
			break
		}
		more, merr := survivingIdx.AffectedBy(ctx, req.Facet.Subject, claimNormalizeRefs(extraRoots), 0)
		if merr != nil {
			return SuppressionResult{}, merr
		}
		for _, r := range more {
			affectedSet[r] = true
		}
	}

	allSurvivingRefs := make([]Ref, 0, len(survivingByRef))
	for ref := range survivingByRef {
		allSurvivingRefs = append(allSurvivingRefs, ref)
	}
	survivingPart := survivingIdx.partitions[req.Facet.Subject.Key()][req.Facet.Partition]
	affectedList := make([]Ref, 0, len(affectedSet))
	for r := range affectedSet {
		if _, ok := survivingByRef[r]; ok {
			affectedList = append(affectedList, r)
		}
	}
	affectedOrder, err := topoSortUpstreamFirst(affectedList, func(dep Ref) []Ref {
		var ups []Ref
		if survivingPart != nil {
			ups = append(ups, survivingPart.upstreams[dep]...)
		}
		if c, ok := survivingByRef[dep]; ok {
			for _, sr := range c.Supporting {
				if _, isClaim := survivingByRef[sr]; isClaim && !sr.Equal(dep) {
					ups = append(ups, sr)
				}
			}
		}
		return claimNormalizeRefs(ups)
	})
	if err != nil {
		return SuppressionResult{}, err
	}

	// Step 4: Cross-verify optional external DependencyReader using unbounded
	// closure (maxDepth=0). On index shortfall/inconsistency, fail closed by
	// invalidating the entire surviving partition (no claim remains usable).
	indexInconsistent := false
	fallbackReason := ""
	invalidateSurvivingPartition := func(reason string) error {
		indexInconsistent = true
		fallbackReason = reason
		affectedSet = make(map[Ref]bool, len(allSurvivingRefs))
		for _, r := range allSurvivingRefs {
			affectedSet[r] = true
		}
		var terr error
		affectedOrder, terr = topoSortUpstreamFirst(allSurvivingRefs, func(dep Ref) []Ref {
			if survivingPart != nil {
				return survivingPart.upstreams[dep]
			}
			return nil
		})
		return terr
	}
	if req.DependencyReader != nil && len(revFP.removedClaims) > 0 {
		removedSeeds := make([]Ref, 0, len(revFP.removedClaims))
		for r := range revFP.removedClaims {
			removedSeeds = append(removedSeeds, r)
		}
		extRemoved, rerr := req.DependencyReader.AffectedBy(ctx, req.Facet.Subject, claimNormalizeRefs(removedSeeds), 0)
		if rerr != nil {
			if err := invalidateSurvivingPartition(fmt.Sprintf("dependency reader revocation check failed: %v", rerr)); err != nil {
				return SuppressionResult{}, err
			}
		} else {
			for _, er := range extRemoved {
				norm := er
				if norm.ScopeRef == "" {
					norm.ScopeRef = req.Facet.Partition
				}
				if _, stillSurviving := survivingByRef[norm]; stillSurviving {
					if err := invalidateSurvivingPartition(fmt.Sprintf("dependency reader reports surviving claim %s@%s depends on revoked seed", norm.ID, norm.Revision)); err != nil {
						return SuppressionResult{}, err
					}
					break
				}
			}
		}
	}
	if !indexInconsistent && req.DependencyReader != nil && len(roots) > 0 {
		extOrder, reason, ok := verifyExternalDependencyClosure(ctx, req.DependencyReader, survivingIdx, req.Facet.Subject, req.Facet.Partition, roots, localAffected, 0)
		if !ok {
			if err := invalidateSurvivingPartition(reason); err != nil {
				return SuppressionResult{}, err
			}
		} else if len(affectedOrder) == len(localAffected) {
			affectedOrder = extOrder
		}
	}

	// Also compute the complete unbounded closure of claims affected by partial
	// revocation (revFP.partialRevClaims and all transitive dependents) so no
	// pre-revocation verified/supported finding survives when backing proof was
	// omitted without re-evaluation against verified EvidenceInputs.
	partialRevSeeds := make([]Ref, 0, len(revFP.partialRevClaims))
	for r := range revFP.partialRevClaims {
		if _, ok := survivingByRef[r]; ok {
			partialRevSeeds = append(partialRevSeeds, r)
		}
	}
	partialRevSeeds = claimNormalizeRefs(partialRevSeeds)
	partialRevAffected := make(map[Ref]bool, len(partialRevSeeds))
	if len(partialRevSeeds) > 0 {
		prClosure, perr := survivingIdx.AffectedBy(ctx, req.Facet.Subject, partialRevSeeds, 0)
		if perr != nil {
			return SuppressionResult{}, perr
		}
		for _, r := range prClosure {
			partialRevAffected[r] = true
		}
		for {
			var extra []Ref
			for r := range partialRevAffected {
				for _, dep := range claimSupDependents[r] {
					if !partialRevAffected[dep] {
						partialRevAffected[dep] = true
						extra = append(extra, dep)
					}
				}
			}
			if len(extra) == 0 {
				break
			}
			more, merr := survivingIdx.AffectedBy(ctx, req.Facet.Subject, claimNormalizeRefs(extra), 0)
			if merr != nil {
				return SuppressionResult{}, merr
			}
			for _, r := range more {
				partialRevAffected[r] = true
			}
		}
	}

	// Step 5: Assemble final scrubbed claims, unaffected list, pins, evidence, and labels.
	outClaims := make([]Claim, 0, len(survivingClaims))
	unaffected := []Ref{}
	pinned := make(map[Ref]Digest, len(survivingClaims))
	for _, cp := range survivingClaims {
		ref, _ := ClaimRef(cp)
		if affectedSet[ref] {
			if cp.Currency != CurrencySuperseded {
				cp.Currency = CurrencyStale
			}
			if partialRevAffected[ref] && (cp.Finding == FindingVerified || cp.Finding == FindingSupported) {
				cp.Finding = FindingUnknown
			}
			if cp.Coverage == CoverageComplete {
				cp.Coverage = CoverageStale
			}
		} else {
			unaffected = append(unaffected, ref)
		}
		outClaims = append(outClaims, cp)
		pinned[ref] = ref.Digest
	}
	claimSortClaims(outClaims)
	unaffected = claimNormalizeRefs(unaffected)

	var outEvidence map[Ref]EvidenceRef
	if req.Evidence != nil {
		outEvidence = make(map[Ref]EvidenceRef, len(req.Evidence))
		for er, ev := range req.Evidence {
			evKey := Ref{ID: ev.RecordID, Revision: ev.Revision, Digest: ev.Digest, ScopeRef: ev.ScopeRef}
			if revFP.isRevokedRef(er) || revFP.isRevokedRef(evKey) ||
				(ev.MethodRef != nil && revFP.isRevokedRef(*ev.MethodRef)) ||
				(ev.CorrectionHead != nil && revFP.isRevokedRef(*ev.CorrectionHead)) {
				continue
			}
			outEvidence[er] = ev.Clone()
		}
	}
	var outClaimLabels map[Ref][]string
	if req.ClaimLabels != nil {
		outClaimLabels = make(map[Ref][]string, len(survivingClaims))
		for _, cp := range outClaims {
			ref, _ := ClaimRef(cp)
			if lbls, ok := req.ClaimLabels[ref]; ok {
				cpLbls := slices.Clone(lbls)
				if cpLbls == nil {
					cpLbls = []string{}
				}
				outClaimLabels[ref] = cpLbls
			}
		}
	}

	outFacet := req.Facet.Clone()
	outFacet.AsOf = asOf
	if req.ConfigRef != nil {
		outFacet.ConfigRef = *req.ConfigRef
	}
	outFacet.Claims = outClaims
	outFacet.Edges = survivingEdges
	if err := outFacet.Validate(); err != nil {
		return SuppressionResult{}, err
	}

	return SuppressionResult{
		Facet:               outFacet,
		Evidence:            outEvidence,
		ClaimLabels:         outClaimLabels,
		AffectedOrder:       affectedOrder,
		Unaffected:          unaffected,
		PinnedInputs:        pinned,
		IndexInconsistent:   indexInconsistent,
		IndexFallbackReason: fallbackReason,
	}, nil
}

// RevalidationPins captures the pinned claim digests and active revision heads
// observed when selective revalidation begins so overtaken parents are caught
// fail-closed with DiagPinChanged (C06).
type RevalidationPins struct {
	ClaimDigests    map[Ref]Digest    // ref -> canonical ClaimRecord input digest (or ClaimContentDigest)
	EvidenceDigests map[Ref]Digest    // ref -> canonical shared EvidenceInput digest
	ActiveHeadRev   map[string]string // claimID -> expected non-superseded head revision
}

// CaptureRevalidationPins snapshots pinned claim/evidence digests and current
// head revisions from input before an asynchronous or in-flight revalidation pass starts.
func CaptureRevalidationPins(input KnowledgeBuildInput) (RevalidationPins, error) {
	if err := input.Validate(); err != nil {
		return RevalidationPins{}, err
	}
	pins := RevalidationPins{
		ClaimDigests:    make(map[Ref]Digest, len(input.Records)),
		EvidenceDigests: make(map[Ref]Digest, len(input.Evidence)),
		ActiveHeadRev:   make(map[string]string),
	}
	for _, ev := range input.Evidence {
		b, err := CanonicalJSON(ev)
		if err != nil {
			return RevalidationPins{}, err
		}
		pins.EvidenceDigests[ev.Ref()] = DigestBytes(b)
	}
	superseded := make(map[claimRevKey]bool)
	for _, rec := range input.Records {
		if rec.Claim.Supersedes != nil {
			superseded[claimRevKey{id: rec.Claim.Supersedes.ID, revision: rec.Claim.Supersedes.Revision}] = true
		}
		for _, e := range rec.Edges {
			if e.Kind == EdgeSupersedes {
				superseded[claimRevKey{id: e.To.ID, revision: e.To.Revision}] = true
			}
		}
	}
	for _, e := range input.Edges {
		if e.Kind == EdgeSupersedes {
			superseded[claimRevKey{id: e.To.ID, revision: e.To.Revision}] = true
		}
	}
	for _, rec := range input.Records {
		ref, err := ClaimRef(rec.Claim)
		if err != nil {
			return RevalidationPins{}, err
		}
		inDig, err := claimInputDigest(rec)
		if err != nil {
			return RevalidationPins{}, err
		}
		pins.ClaimDigests[ref] = inDig
		if !superseded[claimRevKey{id: rec.Claim.ID, revision: rec.Claim.Revision}] && !rec.Revoked {
			pins.ActiveHeadRev[rec.Claim.ID] = rec.Claim.Revision
		}
	}
	return pins, nil
}

// RevalidationRequest configures selective upstream-first revalidation against
// a prior KnowledgeFacet and updated verified sources.
type RevalidationRequest struct {
	Previous            KnowledgeFacet
	PreviousInput       *KnowledgeBuildInput
	Pins                *RevalidationPins
	NextInput           KnowledgeBuildInput
	DependencyReader    ClaimDependencyReader
	MaxDepth            int
	VerifyAgainstOracle bool
}

// RevalidationResult reports the selectively revalidated KnowledgeFacet,
// preserved unrelated claims, revalidated upstream-first order, and whether an
// inconsistent dependency index triggered partition invalidation & full rebuild.
type RevalidationResult struct {
	Facet                    KnowledgeFacet
	Evidence                 map[Ref]EvidenceRef
	ClaimLabels              map[Ref][]string
	Index                    *ClaimDependencyIndex
	AffectedOrder            []Ref
	ReusedClaims             []Ref
	RevalidatedClaims        []Ref
	IndexFallbackFullRebuild bool
	FallbackReason           string
}

// RevalidateAffected selectively re-evaluates only affected claims in
// upstream-first topological order while preserving unaffected claims unchanged.
//
// Invariants enforced:
//  1. Overtaken pinned inputs (parent corrected/mutated/revoked while work in
//     flight) fail closed with DiagPinChanged (C06).
//  2. If DependencyReader is inconsistent with verified sources, invalidates
//     the partition and performs a full rebuild from sources (protocol.md).
//  3. Final KnowledgeFacet matches the full-rebuild oracle identically.
func RevalidateAffected(ctx context.Context, req RevalidationRequest) (RevalidationResult, error) {
	if err := ctx.Err(); err != nil {
		return RevalidationResult{}, NewError(DiagUnavailable, "revalidation cancelled", err)
	}
	if err := firstErr(req.Previous.Validate(), req.NextInput.Validate()); err != nil {
		return RevalidationResult{}, err
	}
	if !req.Previous.Subject.Equal(req.NextInput.Subject) || req.Previous.Partition != req.NextInput.Partition {
		return RevalidationResult{}, NewError(DiagConflict, "revalidation subject/partition mismatch", ErrConflict)
	}
	if req.MaxDepth < 0 {
		return RevalidationResult{}, NewError(DiagBudgetExceeded, "maxDepth must be >= 0", ErrInvalid)
	}

	// Step 1: Reject overtaken pinned inputs (C06).
	if req.Pins != nil {
		if err := verifyRevalidationPins(*req.Pins, req.NextInput); err != nil {
			return RevalidationResult{}, err
		}
	}

	// Step 2: Validate structural integrity of NextInput and build authoritative
	// evaluation graph via full deterministic validator (catches C05 defects before reuse).
	reg := req.NextInput.Registry
	if reg == nil {
		reg = NewDefaultPredicateRegistry()
	}

	// Compute changed root refs between Previous/PreviousInput and NextInput.
	prevClaimsByRef := make(map[Ref]Claim, len(req.Previous.Claims))
	for _, c := range req.Previous.Claims {
		ref, err := ClaimRef(c)
		if err != nil {
			return RevalidationResult{}, err
		}
		prevClaimsByRef[ref] = c
	}
	prevRecDigs := make(map[Ref]Digest)
	if req.PreviousInput != nil {
		for _, rec := range req.PreviousInput.Records {
			if ref, err := ClaimRef(rec.Claim); err == nil {
				if d, err := claimInputDigest(rec); err == nil {
					prevRecDigs[ref] = d
				}
			}
		}
	}

	revMatch := newRevocationMatcher(req.NextInput.Revocations)
	prevEvByRef := make(map[Ref]Digest)
	if req.PreviousInput != nil {
		for _, ev := range req.PreviousInput.Evidence {
			if b, err := CanonicalJSON(ev); err == nil {
				prevEvByRef[ev.Ref()] = DigestBytes(b)
			}
		}
	}
	changedEvRefs := make(map[Ref]bool)
	for _, ev := range req.NextInput.Evidence {
		er := ev.Ref()
		if revMatch.matchesEvidence(ev) {
			changedEvRefs[er] = true
			continue
		}
		if b, err := CanonicalJSON(ev); err == nil {
			if prevDig, ok := prevEvByRef[er]; !ok || prevDig != DigestBytes(b) {
				changedEvRefs[er] = true
			}
		}
	}

	// Identify directly changed/added/superseded/expired/config-drifted/revoked roots.
	directChanged := make(map[Ref]bool)
	nextClaimSet := make(map[Ref]bool, len(req.NextInput.Records))
	for _, rec := range req.NextInput.Records {
		ref, err := ClaimRef(rec.Claim)
		if err != nil {
			return RevalidationResult{}, err
		}
		nextClaimSet[ref] = true

		if revMatch.matchesClaim(rec, ref) {
			directChanged[ref] = true
		}
		if rec.Claim.Supersedes != nil {
			sup := *rec.Claim.Supersedes
			if sup.ScopeRef == "" {
				sup.ScopeRef = req.NextInput.Partition
			}
			directChanged[sup] = true
			directChanged[ref] = true
		}
		prevC, existed := prevClaimsByRef[ref]
		if !existed {
			directChanged[ref] = true
		} else {
			if req.PreviousInput != nil {
				curDig, _ := claimInputDigest(rec)
				if prevRecDigs[ref] != curDig {
					directChanged[ref] = true
				}
			} else if claimRecordDiffersFromPrev(prevC, rec) {
				directChanged[ref] = true
			}
			if (prevC.ReviewAfter != nil && !req.NextInput.AsOf.Before(*prevC.ReviewAfter)) || prevC.ValidFrom.After(req.NextInput.AsOf) {
				directChanged[ref] = true
			}
			if spec, ok := reg.Lookup(rec.Claim.Predicate, rec.effectivePredicateVersion()); ok {
				refChanged := !req.Previous.ConfigRef.Equal(req.NextInput.ConfigRef) ||
					(rec.ConfigRef != nil && !rec.ConfigRef.Equal(req.NextInput.ConfigRef))
				if configDriftDetected(spec, refChanged, rec.ConfigDimensions, req.NextInput.ConfigDimensions) {
					directChanged[ref] = true
				}
			}
			// Check if methodRef or any referenced evidence changed or was revoked.
			if rec.Claim.MethodRef != nil && (changedEvRefs[*rec.Claim.MethodRef] || revMatch.matchesRef(*rec.Claim.MethodRef)) {
				directChanged[ref] = true
			}
			for _, sr := range rec.Claim.Supporting {
				if changedEvRefs[sr] || revMatch.matchesRef(sr) {
					directChanged[ref] = true
				}
			}
			for _, cr := range rec.Claim.Contrary {
				if changedEvRefs[cr] || revMatch.matchesRef(cr) {
					directChanged[ref] = true
				}
			}
			for _, ev := range rec.SupportingEvidence {
				if revMatch.matchesEvidence(ev) || (ev.Evidence.MethodRef != nil && changedEvRefs[*ev.Evidence.MethodRef]) {
					directChanged[ref] = true
				}
			}
			for _, ev := range rec.ContraryEvidence {
				if revMatch.matchesEvidence(ev) || (ev.Evidence.MethodRef != nil && changedEvRefs[*ev.Evidence.MethodRef]) {
					directChanged[ref] = true
				}
			}
			// If previous claim was already stale/disputed/refuted/unknown, re-evaluate it.
			if prevC.Currency != CurrencyCurrent || (prevC.Finding != FindingSupported && prevC.Finding != FindingVerified) {
				directChanged[ref] = true
			}
		}
		for _, e := range rec.Edges {
			if e.Kind == EdgeContradicts || e.Kind == EdgeSupersedes {
				from, to := e.From, e.To
				if from.ScopeRef == "" {
					from.ScopeRef = req.NextInput.Partition
				}
				if to.ScopeRef == "" {
					to.ScopeRef = req.NextInput.Partition
				}
				directChanged[from] = true
				directChanged[to] = true
			}
		}
	}
	for _, e := range req.NextInput.Edges {
		if e.Kind == EdgeContradicts || e.Kind == EdgeSupersedes {
			from, to := e.From, e.To
			if from.ScopeRef == "" {
				from.ScopeRef = req.NextInput.Partition
			}
			if to.ScopeRef == "" {
				to.ScopeRef = req.NextInput.Partition
			}
			directChanged[from] = true
			directChanged[to] = true
		}
	}
	// Any claim removed between Previous and NextInput is also a root change.
	for prevRef := range prevClaimsByRef {
		if !nextClaimSet[prevRef] || revMatch.matchesRef(prevRef) {
			directChanged[prevRef] = true
		}
	}
	// If policyRevision changed, all inferred claims must be re-evaluated.
	if req.Previous.PolicyRevision != req.NextInput.PolicyRevision {
		for _, rec := range req.NextInput.Records {
			if rec.Claim.Origin == OriginInferred {
				if ref, err := ClaimRef(rec.Claim); err == nil {
					directChanged[ref] = true
				}
			}
		}
	}

	changedRoots := make([]Ref, 0, len(directChanged))
	for r := range directChanged {
		changedRoots = append(changedRoots, r)
	}
	changedRoots = claimNormalizeRefs(changedRoots)

	// Run authoritative build to validate all C05 invariants and construct clean
	// index and verified evaluation state.
	fullRes, err := BuildKnowledge(ctx, req.NextInput)
	if err != nil {
		return RevalidationResult{}, err
	}

	// Compute authoritative local reverse dependency closure over union of Previous + Next edges.
	unionClaims := make([]Claim, 0, len(req.Previous.Claims)+len(fullRes.Facet.Claims))
	seenUnion := make(map[Ref]struct{})
	for _, c := range req.Previous.Claims {
		if ref, err := ClaimRef(c); err == nil {
			seenUnion[ref] = struct{}{}
			unionClaims = append(unionClaims, c)
		}
	}
	for _, c := range fullRes.Facet.Claims {
		if ref, err := ClaimRef(c); err == nil {
			if _, ok := seenUnion[ref]; !ok {
				seenUnion[ref] = struct{}{}
				unionClaims = append(unionClaims, c)
			}
		}
	}
	unionEdges := make([]ClaimEdge, 0, len(req.Previous.Edges)+len(fullRes.Facet.Edges))
	unionEdges = append(unionEdges, req.Previous.Edges...)
	unionEdges = append(unionEdges, fullRes.Facet.Edges...)

	unionIdx, err := NewClaimDependencyIndex(req.NextInput.Subject, req.NextInput.Partition, unionClaims, unionEdges)
	if err != nil {
		return RevalidationResult{}, err
	}
	// Always compute complete unbounded safety closure (maxDepth=0; never silently
	// bounded by req.MaxDepth or MaxExplanationDepth).
	localAffected, err := unionIdx.AffectedBy(ctx, req.NextInput.Subject, changedRoots, 0)
	if err != nil {
		return RevalidationResult{}, err
	}

	// Step 3: Verify external DependencyReader consistency; if inconsistent,
	// invalidate partition and fall back to full rebuild from verified sources.
	affectedOrder := localAffected
	if req.DependencyReader != nil && len(changedRoots) > 0 {
		extOrder, reason, ok := verifyExternalDependencyClosure(ctx, req.DependencyReader, unionIdx, req.NextInput.Subject, req.NextInput.Partition, changedRoots, localAffected, 0)
		if !ok {
			reval := make([]Ref, 0, len(fullRes.Facet.Claims))
			for _, c := range fullRes.Facet.Claims {
				if ref, err := ClaimRef(c); err == nil {
					reval = append(reval, ref)
				}
			}
			return RevalidationResult{
				Facet:                    fullRes.Facet,
				Evidence:                 fullRes.Evidence,
				ClaimLabels:              fullRes.ClaimLabels,
				Index:                    fullRes.Index,
				AffectedOrder:            fullRes.Order,
				ReusedClaims:             []Ref{},
				RevalidatedClaims:        claimNormalizeRefs(reval),
				IndexFallbackFullRebuild: true,
				FallbackReason:           reason,
			}, nil
		}
		affectedOrder = extOrder
	}

	affectedSet := make(map[Ref]bool, len(affectedOrder))
	for _, r := range affectedOrder {
		affectedSet[r] = true
	}

	// Step 4: Assemble selective result preserving unaffected claims directly
	// from Previous (verifying zero drift) and replacing affected claims in
	// upstream-first order.
	finalClaims := make([]Claim, 0, len(fullRes.Facet.Claims))
	reused := []Ref{}
	revalidated := []Ref{}

	for _, c := range fullRes.Facet.Claims {
		ref, err := ClaimRef(c)
		if err != nil {
			return RevalidationResult{}, err
		}
		prevC, hadPrev := prevClaimsByRef[ref]
		if hadPrev && !affectedSet[ref] && claimsCanonicalEqual(prevC, c) {
			finalClaims = append(finalClaims, prevC.Clone())
			reused = append(reused, ref)
			continue
		}
		finalClaims = append(finalClaims, c.Clone())
		revalidated = append(revalidated, ref)
	}
	claimSortClaims(finalClaims)

	selFacet := fullRes.Facet.Clone()
	selFacet.Claims = finalClaims
	if err := selFacet.Validate(); err != nil {
		return RevalidationResult{}, err
	}

	if req.VerifyAgainstOracle {
		eq, err := KnowledgeFacetsEqual(selFacet, fullRes.Facet, req.NextInput.InputDependencies)
		if err != nil {
			return RevalidationResult{}, err
		}
		if !eq {
			return RevalidationResult{}, NewError(DiagConflict, "selective revalidation diverged from full-rebuild oracle", ErrConflict)
		}
	}

	// Order RevalidatedClaims in upstream-first order (followed by any new claims).
	revalSet := make(map[Ref]bool, len(revalidated))
	for _, r := range revalidated {
		revalSet[r] = true
	}
	orderedReval := make([]Ref, 0, len(revalidated))
	emitted := make(map[Ref]bool, len(revalidated))
	for _, r := range affectedOrder {
		if revalSet[r] && !emitted[r] {
			orderedReval = append(orderedReval, r)
			emitted[r] = true
		}
	}
	for _, r := range claimNormalizeRefs(revalidated) {
		if !emitted[r] {
			orderedReval = append(orderedReval, r)
			emitted[r] = true
		}
	}

	return RevalidationResult{
		Facet:                    selFacet,
		Evidence:                 fullRes.Evidence,
		ClaimLabels:              fullRes.ClaimLabels,
		Index:                    fullRes.Index,
		AffectedOrder:            affectedOrder,
		ReusedClaims:             claimNormalizeRefs(reused),
		RevalidatedClaims:        orderedReval,
		IndexFallbackFullRebuild: false,
	}, nil
}

// KnowledgeFacetsEqual compares two KnowledgeFacets by canonical RFC 8785 JSON
// bytes AND ComputeFacetDigest parity.
func KnowledgeFacetsEqual(a, b KnowledgeFacet, inputDeps []string) (bool, error) {
	pa, err := a.FacetPayload(inputDeps)
	if err != nil {
		return false, err
	}
	pb, err := b.FacetPayload(inputDeps)
	if err != nil {
		return false, err
	}
	return pa.LogicalDigest == pb.LogicalDigest && bytes.Equal(pa.CanonicalJSON, pb.CanonicalJSON), nil
}

func verifyRevalidationPins(pins RevalidationPins, next KnowledgeBuildInput) error {
	revMatch := newRevocationMatcher(next.Revocations)
	nextRecsByRef := make(map[Ref]ClaimRecord, len(next.Records))
	superseded := make(map[claimRevKey]bool)
	revsByID := make(map[string][]string)

	for _, rec := range next.Records {
		ref, err := ClaimRef(rec.Claim)
		if err != nil {
			return err
		}
		nextRecsByRef[ref] = rec
		revsByID[rec.Claim.ID] = append(revsByID[rec.Claim.ID], rec.Claim.Revision)
		if rec.Claim.Supersedes != nil {
			superseded[claimRevKey{id: rec.Claim.Supersedes.ID, revision: rec.Claim.Supersedes.Revision}] = true
		}
		for _, e := range rec.Edges {
			if e.Kind == EdgeSupersedes {
				superseded[claimRevKey{id: e.To.ID, revision: e.To.Revision}] = true
			}
		}
	}
	for _, e := range next.Edges {
		if e.Kind == EdgeSupersedes {
			superseded[claimRevKey{id: e.To.ID, revision: e.To.Revision}] = true
		}
	}

	for pinnedRef, wantDig := range pins.ClaimDigests {
		if revMatch.matchesRef(pinnedRef) {
			return NewError(DiagPinChanged, fmt.Sprintf("pinned claim %s@%s was revoked during revalidation", pinnedRef.ID, pinnedRef.Revision), ErrConflict)
		}
		rec, ok := nextRecsByRef[pinnedRef]
		if !ok {
			return NewError(DiagPinChanged, fmt.Sprintf("pinned claim %s@%s missing or body mutated during revalidation", pinnedRef.ID, pinnedRef.Revision), ErrConflict)
		}
		if revMatch.matchesClaim(rec, pinnedRef) {
			return NewError(DiagPinChanged, fmt.Sprintf("pinned claim %s@%s was revoked during revalidation", pinnedRef.ID, pinnedRef.Revision), ErrConflict)
		}
		gotDig, err := claimInputDigest(rec)
		if err != nil {
			return err
		}
		if wantDig != "" && gotDig != wantDig && pinnedRef.Digest != wantDig {
			return NewError(DiagPinChanged, fmt.Sprintf("pinned claim %s@%s digest changed during revalidation", pinnedRef.ID, pinnedRef.Revision), ErrConflict)
		}
	}

	nextEvByRef := make(map[Ref]EvidenceInput, len(next.Evidence))
	for _, ev := range next.Evidence {
		nextEvByRef[ev.Ref()] = ev
	}
	for pinnedEvRef, wantEvDig := range pins.EvidenceDigests {
		if revMatch.matchesRef(pinnedEvRef) {
			return NewError(DiagPinChanged, fmt.Sprintf("pinned evidence %s@%s was revoked during revalidation", pinnedEvRef.ID, pinnedEvRef.Revision), ErrConflict)
		}
		ev, ok := nextEvByRef[pinnedEvRef]
		if !ok || revMatch.matchesEvidence(ev) {
			return NewError(DiagPinChanged, fmt.Sprintf("pinned evidence %s@%s missing or revoked during revalidation", pinnedEvRef.ID, pinnedEvRef.Revision), ErrConflict)
		}
		b, err := CanonicalJSON(ev)
		if err != nil {
			return err
		}
		if wantEvDig != "" && DigestBytes(b) != wantEvDig {
			return NewError(DiagPinChanged, fmt.Sprintf("pinned evidence %s@%s mutated during revalidation", pinnedEvRef.ID, pinnedEvRef.Revision), ErrConflict)
		}
	}

	for id, expectedHeadRev := range pins.ActiveHeadRev {
		if superseded[claimRevKey{id: id, revision: expectedHeadRev}] {
			return NewError(DiagPinChanged, fmt.Sprintf("pinned parent %s@%s was superseded by a newer correction during revalidation", id, expectedHeadRev), ErrConflict)
		}
		// Also catch any new non-superseded revision for the same Claim.ID.
		for _, rev := range revsByID[id] {
			if rev != expectedHeadRev && !superseded[claimRevKey{id: id, revision: rev}] {
				return NewError(DiagPinChanged, fmt.Sprintf("pinned parent %s@%s overtaken by revision %s during revalidation", id, expectedHeadRev, rev), ErrConflict)
			}
		}
	}
	return nil
}

func verifyExternalDependencyClosure(
	ctx context.Context,
	ext ClaimDependencyReader,
	localIdx *ClaimDependencyIndex,
	subject Subject,
	scopeRef string,
	roots []Ref,
	localAffected []Ref,
	maxDepth int,
) ([]Ref, string, bool) {
	extAffected, err := ext.AffectedBy(ctx, subject, roots, maxDepth)
	if err != nil {
		return nil, fmt.Sprintf("dependency reader AffectedBy error: %v", err), false
	}
	localSet := make(map[Ref]bool, len(localAffected))
	for _, r := range localAffected {
		localSet[r] = true
	}
	extPos := make(map[Ref]int, len(extAffected))
	for i, r := range extAffected {
		if r.ScopeRef != "" && r.ScopeRef != scopeRef {
			return nil, fmt.Sprintf("dependency reader returned cross-scope ref %s@%s (%s != %s)", r.ID, r.Revision, r.ScopeRef, scopeRef), false
		}
		norm := r
		if norm.ScopeRef == "" {
			norm.ScopeRef = scopeRef
		}
		if !localSet[norm] {
			return nil, fmt.Sprintf("dependency reader returned unexpected/phantom ref %s@%s", norm.ID, norm.Revision), false
		}
		if _, dup := extPos[norm]; dup {
			return nil, fmt.Sprintf("dependency reader returned duplicate ref %s@%s", norm.ID, norm.Revision), false
		}
		extPos[norm] = i
	}
	for _, want := range localAffected {
		if _, ok := extPos[want]; !ok {
			return nil, fmt.Sprintf("dependency reader omitted affected dependent %s@%s", want.ID, want.Revision), false
		}
	}
	// Verify upstream-first topological invariant and EdgesFor parity for every affected node.
	for _, node := range localAffected {
		localEdges, lerr := localIdx.EdgesFor(ctx, subject, node)
		if lerr != nil {
			return nil, fmt.Sprintf("local edges lookup failed: %v", lerr), false
		}
		extEdges, eerr := ext.EdgesFor(ctx, subject, node)
		if eerr != nil {
			return nil, fmt.Sprintf("dependency reader EdgesFor(%s@%s) error: %v", node.ID, node.Revision, eerr), false
		}
		extDepEdges := make(map[ClaimEdge]bool, len(extEdges))
		for _, e := range extEdges {
			if e.Kind == EdgeDependsOn || e.Kind == EdgeDerivedFrom {
				ee := e
				if ee.From.ScopeRef == "" {
					ee.From.ScopeRef = scopeRef
				}
				if ee.To.ScopeRef == "" {
					ee.To.ScopeRef = scopeRef
				}
				extDepEdges[ee] = true
			}
		}
		for _, le := range localEdges {
			if le.Kind != EdgeDependsOn && le.Kind != EdgeDerivedFrom {
				continue
			}
			if !extDepEdges[le] {
				return nil, fmt.Sprintf("dependency reader missing %s edge %s@%s -> %s@%s", le.Kind, le.From.ID, le.From.Revision, le.To.ID, le.To.Revision), false
			}
			// Check upstream-first order: if both endpoints are affected, To (upstream) must precede From (dependent).
			fromPos, hasFrom := extPos[le.From]
			toPos, hasTo := extPos[le.To]
			if hasFrom && hasTo && toPos > fromPos {
				return nil, fmt.Sprintf("dependency reader violated upstream-first order: %s@%s preceded upstream %s@%s", le.From.ID, le.From.Revision, le.To.ID, le.To.Revision), false
			}
		}
	}
	normOut := make([]Ref, len(extAffected))
	for i, r := range extAffected {
		if r.ScopeRef == "" {
			r.ScopeRef = scopeRef
		}
		normOut[i] = r
	}
	return normOut, "", true
}

func claimsCanonicalEqual(a, b Claim) bool {
	ba, err1 := CanonicalJSON(a)
	bb, err2 := CanonicalJSON(b)
	return err1 == nil && err2 == nil && bytes.Equal(ba, bb)
}

func claimRecordDiffersFromPrev(prev Claim, rec ClaimRecord) bool {
	supRefs := slices.Clone(rec.Claim.Supporting)
	for _, ev := range rec.SupportingEvidence {
		supRefs = append(supRefs, ev.Ref())
	}
	conRefs := slices.Clone(rec.Claim.Contrary)
	for _, ev := range rec.ContraryEvidence {
		conRefs = append(conRefs, ev.Ref())
	}
	if !slices.Equal(claimNormalizeRefs(prev.Supporting), claimNormalizeRefs(supRefs)) ||
		!slices.Equal(claimNormalizeRefs(prev.Contrary), claimNormalizeRefs(conRefs)) ||
		!slices.Equal(claimNormalizeRefs(prev.DependsOn), claimNormalizeRefs(rec.Claim.DependsOn)) {
		return true
	}
	if (prev.Supersedes == nil) != (rec.Claim.Supersedes == nil) ||
		(prev.Supersedes != nil && !prev.Supersedes.Equal(*rec.Claim.Supersedes)) {
		return true
	}
	if (prev.ReviewAfter == nil) != (rec.Claim.ReviewAfter == nil) ||
		(prev.ReviewAfter != nil && !prev.ReviewAfter.Equal(*rec.Claim.ReviewAfter)) {
		return true
	}
	return false
}
