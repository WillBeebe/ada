// Package vestigium provides a strictly read-only Sui adapter implementing
// self.ClaimDependencyReader backed by github.com/WillBeebe/vestigium.
//
// This adapter never mutates the underlying vestigium.Graph, never confers
// execution or authorization authority, enforces strict (Subject, ScopeRef)
// isolation, omits revoked claims without leaking existence, and produces
// deterministic upstream-first topological order with stable Ref tie-breaks.
package vestigium

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/ada/self"
	vg "github.com/WillBeebe/vestigium"
)

// Config configures a strictly read-only Vestigium ClaimDependencyReader bound
// to one exact (Subject, ScopeRef) partition.
type Config struct {
	// Subject is the sole persistent Ada subject permitted to query this adapter.
	Subject self.Subject
	// ScopeRef is the exact partition scope bound to this adapter.
	ScopeRef string
	// Graph is the backing read-only Vestigium claim DAG. Never mutated.
	Graph *vg.Graph
	// AsOf is the explicit non-zero evaluation timestamp passed to Vestigium
	// Provenance, StaleAt, and RevalidationQueue queries.
	AsOf time.Time
	// Bindings optionally maps Vestigium claim IDs to explicit Sui Refs for this
	// (Subject, ScopeRef). When set, only bound nodes are visible and any edge
	// crossing into an unbound node fails closed with DiagConflict.
	Bindings map[string]self.Ref
	// DirectIDs allows 1:1 mapping of Vestigium claim IDs inside a dedicated
	// single-subject graph when Bindings is empty. When false (default), node IDs
	// are strictly prefixed via ScopedNodeID(Subject, ScopeRef, claimID).
	DirectIDs bool
}

// RevalidationEntry is a read-only projection of one vestigium.RevalidationItem
// mapped into Sui's scoped Ref space.
type RevalidationEntry struct {
	Priority             int              `json:"priority"`
	ClaimRef             self.Ref         `json:"claimRef"`
	Depth                int              `json:"depth"`
	Expired              bool             `json:"expired"`
	Reasons              []vg.StaleReason `json:"reasons"`
	BlockingDependencies []self.Ref       `json:"blockingDependencies"`
}

// StaleEntry is a read-only projection of one vestigium.ClaimStatus returned by
// vestigium.Graph.StaleAt.
type StaleEntry struct {
	ClaimRef     self.Ref         `json:"claimRef"`
	Depth        int              `json:"depth"`
	Stale        bool             `json:"stale"`
	Expired      bool             `json:"expired"`
	StaleReasons []vg.StaleReason `json:"staleReasons"`
}

// ProvenanceSummary is a read-only projection of vestigium.Graph.Provenance
// scoped to the adapter's (Subject, ScopeRef).
type ProvenanceSummary struct {
	ClaimRef           self.Ref         `json:"claimRef"`
	EvaluatedAt        time.Time        `json:"evaluatedAt"`
	Depth              int              `json:"depth"`
	Stale              bool             `json:"stale"`
	Expired            bool             `json:"expired"`
	StaleReasons       []vg.StaleReason `json:"staleReasons"`
	DirectDependencies []self.Ref       `json:"directDependencies"`
	DirectDependents   []self.Ref       `json:"directDependents"`
	Dependents         []self.Ref       `json:"dependents"`
	Edges              []self.ClaimEdge `json:"edges"`
}

// Adapter is a read-only self.ClaimDependencyReader backed by *vestigium.Graph.
type Adapter struct {
	subject   self.Subject
	scopeRef  string
	graph     *vg.Graph
	asOf      time.Time
	directIDs bool
	hasBind   bool
	nodeToRef map[string]self.Ref
	refToNode map[self.Ref]string
}

var _ self.ClaimDependencyReader = (*Adapter)(nil)

// ScopedNodeID derives the deterministic subject- and partition-isolated
// Vestigium claim ID for a Sui claimID inside a shared Vestigium graph.
func ScopedNodeID(subject self.Subject, scopeRef, claimID string) string {
	return subject.Key()[:16] + ":" + scopeRef + ":" + claimID
}

// NewAdapter constructs and validates a read-only Vestigium dependency adapter.
func NewAdapter(cfg Config) (*Adapter, error) {
	if err := cfg.Subject.Validate(); err != nil {
		return nil, err
	}
	if cfg.ScopeRef == "" {
		return nil, self.NewError(self.DiagIncompleteHistory, "vestigium adapter requires scopeRef", self.ErrInvalid)
	}
	if err := (self.Ref{ID: "scope-check", Revision: "1", Digest: self.DigestBytes([]byte("scope")), ScopeRef: cfg.ScopeRef}).Validate(); err != nil {
		return nil, self.NewError(self.DiagIncompatible, fmt.Sprintf("vestigium adapter invalid scopeRef: %v", err), self.ErrInvalid)
	}
	if cfg.Graph == nil {
		return nil, self.NewError(self.DiagUnavailable, "vestigium adapter requires non-nil graph", self.ErrUnavailable)
	}
	if cfg.AsOf.IsZero() {
		return nil, self.NewError(self.DiagUnknown, "vestigium adapter requires explicit non-zero AsOf timestamp", self.ErrInvalid)
	}
	if err := cfg.Graph.Validate(); err != nil {
		return nil, self.NewError(self.DiagCorrupt, fmt.Sprintf("vestigium graph invalid: %v", err), self.ErrCorrupt)
	}

	a := &Adapter{
		subject:   cfg.Subject,
		scopeRef:  cfg.ScopeRef,
		graph:     cfg.Graph,
		asOf:      cfg.AsOf.UTC(),
		directIDs: cfg.DirectIDs,
	}
	if len(cfg.Bindings) > 0 {
		a.hasBind = true
		a.nodeToRef = make(map[string]self.Ref, len(cfg.Bindings))
		a.refToNode = make(map[self.Ref]string, len(cfg.Bindings))
		nodeIDs := make([]string, 0, len(cfg.Bindings))
		for nid := range cfg.Bindings {
			nodeIDs = append(nodeIDs, nid)
		}
		sort.Strings(nodeIDs)
		for _, nid := range nodeIDs {
			if strings.TrimSpace(nid) == "" {
				return nil, self.NewError(self.DiagIncompatible, "vestigium binding node ID must not be empty", self.ErrInvalid)
			}
			ref := cfg.Bindings[nid]
			if err := ref.Validate(); err != nil {
				return nil, fmt.Errorf("vestigium binding %q: %w", nid, err)
			}
			if ref.ScopeRef != "" && ref.ScopeRef != cfg.ScopeRef {
				return nil, self.NewError(self.DiagConflict, fmt.Sprintf("vestigium binding %q scopeRef %q != %q", nid, ref.ScopeRef, cfg.ScopeRef), self.ErrConflict)
			}
			ref.ScopeRef = cfg.ScopeRef
			if prev, dup := a.refToNode[ref]; dup && prev != nid {
				return nil, self.NewError(self.DiagConflict, fmt.Sprintf("duplicate vestigium binding for ref %s@%s", ref.ID, ref.Revision), self.ErrConflict)
			}
			a.nodeToRef[nid] = ref
			a.refToNode[ref] = nid
		}
	}
	return a, nil
}

// AffectedBy implements self.ClaimDependencyReader using real
// vestigium.Graph.Provenance traversal, ordered upstream-first with stable Ref
// tie-breaks. When maxDepth == 0, traversal computes the complete unbounded
// downstream closure (never silently capped at MaxExplanationDepth) and fails
// closed with DiagBudgetExceeded if visited nodes exceed MaxListItems.
func (a *Adapter) AffectedBy(ctx context.Context, subject self.Subject, rootRefs []self.Ref, maxDepth int) ([]self.Ref, error) {
	if err := ctx.Err(); err != nil {
		return nil, self.NewError(self.DiagUnavailable, "vestigium AffectedBy cancelled", err)
	}
	if err := a.checkSubject(subject); err != nil {
		return nil, err
	}
	if maxDepth < 0 {
		return nil, self.NewError(self.DiagBudgetExceeded, "maxDepth must be >= 0", self.ErrInvalid)
	}
	if err := a.graph.Validate(); err != nil {
		return nil, self.NewError(self.DiagCorrupt, fmt.Sprintf("vestigium graph invalid: %v", err), self.ErrCorrupt)
	}
	if len(rootRefs) == 0 {
		return []self.Ref{}, nil
	}

	type qItem struct {
		nodeID string
		depth  int
	}
	visitedDepth := make(map[string]int)
	nodeRefs := make(map[string]self.Ref)
	upstreams := make(map[self.Ref][]self.Ref)
	queue := make([]qItem, 0, len(rootRefs))

	for i, r := range rootRefs {
		if err := r.Validate(); err != nil {
			return nil, fmt.Errorf("rootRefs[%d]: %w", i, err)
		}
		if r.ScopeRef != "" && r.ScopeRef != a.scopeRef {
			return nil, self.NewError(self.DiagConflict, fmt.Sprintf("rootRefs[%d] scope mismatch", i), self.ErrConflict)
		}
		nodeID, resolvedRef, claim, ok, err := a.resolveRefToNode(r)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		// Never leak revoked claims as visible affected entries; still traverse
		// their non-revoked downstream dependents so suppression cascades.
		if !claim.Revoked {
			nodeRefs[nodeID] = resolvedRef
		}
		if _, seen := visitedDepth[nodeID]; !seen {
			visitedDepth[nodeID] = 0
			if len(visitedDepth) > self.MaxListItems {
				return nil, self.NewError(self.DiagBudgetExceeded, "vestigium affected closure exceeds MaxListItems", self.ErrBudgetExceeded)
			}
			queue = append(queue, qItem{nodeID: nodeID, depth: 0})
		}
	}

	for len(queue) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, self.NewError(self.DiagUnavailable, "vestigium AffectedBy cancelled", err)
		}
		cur := queue[0]
		queue = queue[1:]

		report, err := a.graph.Provenance(cur.nodeID, a.asOf)
		if err != nil {
			return nil, self.NewError(self.DiagCorrupt, fmt.Sprintf("vestigium provenance %q: %v", cur.nodeID, err), self.ErrCorrupt)
		}
		if maxDepth > 0 && cur.depth >= maxDepth {
			continue
		}
		curRef, curVisible := nodeRefs[cur.nodeID]
		deps := slices.Clone(report.DirectDependents)
		sort.Strings(deps)
		for _, depNodeID := range deps {
			depClaim, exists := a.graph.Get(depNodeID)
			if !exists {
				return nil, self.NewError(self.DiagCorrupt, fmt.Sprintf("vestigium dangling dependent %q", depNodeID), self.ErrCorrupt)
			}
			depRef, inScope, err := a.nodeToSuiRef(depNodeID, depClaim)
			if err != nil {
				return nil, err
			}
			if !inScope {
				return nil, self.NewError(self.DiagConflict, fmt.Sprintf("vestigium cross-scope dependent edge %q -> %q", cur.nodeID, depNodeID), self.ErrConflict)
			}
			if depClaim.Revoked {
				// Do not emit revoked dependent; continue traversal if needed.
				nextDepth := cur.depth + 1
				if prev, seen := visitedDepth[depNodeID]; !seen || nextDepth < prev {
					visitedDepth[depNodeID] = nextDepth
					if len(visitedDepth) > self.MaxListItems {
						return nil, self.NewError(self.DiagBudgetExceeded, "vestigium affected closure exceeds MaxListItems", self.ErrBudgetExceeded)
					}
					queue = append(queue, qItem{nodeID: depNodeID, depth: nextDepth})
				}
				continue
			}
			nodeRefs[depNodeID] = depRef
			if curVisible {
				upstreams[depRef] = append(upstreams[depRef], curRef)
			}
			nextDepth := cur.depth + 1
			if prev, seen := visitedDepth[depNodeID]; !seen || nextDepth < prev {
				visitedDepth[depNodeID] = nextDepth
				if len(visitedDepth) > self.MaxListItems {
					return nil, self.NewError(self.DiagBudgetExceeded, "vestigium affected closure exceeds MaxListItems", self.ErrBudgetExceeded)
				}
				queue = append(queue, qItem{nodeID: depNodeID, depth: nextDepth})
			}
		}
	}

	// Capture all edges among reached visible nodes so diamond DAGs keep exact
	// upstream-first topological order even when a secondary path hit maxDepth.
	reachedNodes := make([]string, 0, len(nodeRefs))
	for nid := range nodeRefs {
		reachedNodes = append(reachedNodes, nid)
	}
	sort.Strings(reachedNodes)
	reachedRefs := make([]self.Ref, 0, len(reachedNodes))
	for _, nid := range reachedNodes {
		ref := nodeRefs[nid]
		reachedRefs = append(reachedRefs, ref)
		c, _ := a.graph.Get(nid)
		for _, depID := range c.Dependencies {
			if upRef, ok := nodeRefs[depID]; ok {
				upstreams[ref] = append(upstreams[ref], upRef)
			}
		}
	}

	return topoOrderRefs(reachedRefs, upstreams)
}

// EdgesFor implements self.ClaimDependencyReader using real
// vestigium.Graph.Provenance, translating Vestigium's (From=upstream -> To=dependent)
// edges into Sui's (From=dependent dependsOn To=upstream) ClaimEdges.
func (a *Adapter) EdgesFor(ctx context.Context, subject self.Subject, claimRef self.Ref) ([]self.ClaimEdge, error) {
	if err := ctx.Err(); err != nil {
		return nil, self.NewError(self.DiagUnavailable, "vestigium EdgesFor cancelled", err)
	}
	if err := a.checkSubject(subject); err != nil {
		return nil, err
	}
	if err := claimRef.Validate(); err != nil {
		return nil, err
	}
	if claimRef.ScopeRef != "" && claimRef.ScopeRef != a.scopeRef {
		return nil, self.NewError(self.DiagConflict, "claimRef scope mismatch", self.ErrConflict)
	}
	if err := a.graph.Validate(); err != nil {
		return nil, self.NewError(self.DiagCorrupt, fmt.Sprintf("vestigium graph invalid: %v", err), self.ErrCorrupt)
	}

	nodeID, resolvedRef, claim, ok, err := a.resolveRefToNode(claimRef)
	if err != nil {
		return nil, err
	}
	if !ok || claim.Revoked {
		return []self.ClaimEdge{}, nil
	}

	report, err := a.graph.Provenance(nodeID, a.asOf)
	if err != nil {
		return nil, self.NewError(self.DiagCorrupt, fmt.Sprintf("vestigium provenance %q: %v", nodeID, err), self.ErrCorrupt)
	}

	edgeSet := make(map[self.ClaimEdge]struct{})
	for _, upID := range report.DirectDependencies {
		upClaim, exists := a.graph.Get(upID)
		if !exists {
			return nil, self.NewError(self.DiagCorrupt, fmt.Sprintf("vestigium missing dependency %q", upID), self.ErrCorrupt)
		}
		upRef, inScope, err := a.nodeToSuiRef(upID, upClaim)
		if err != nil {
			return nil, err
		}
		if !inScope {
			return nil, self.NewError(self.DiagConflict, fmt.Sprintf("vestigium cross-scope dependency %q -> %q", nodeID, upID), self.ErrConflict)
		}
		if upClaim.Revoked {
			continue
		}
		e, err := self.NewClaimEdge(self.EdgeDependsOn, resolvedRef, upRef)
		if err != nil {
			return nil, err
		}
		edgeSet[e] = struct{}{}
	}
	for _, depID := range report.DirectDependents {
		depClaim, exists := a.graph.Get(depID)
		if !exists {
			return nil, self.NewError(self.DiagCorrupt, fmt.Sprintf("vestigium missing dependent %q", depID), self.ErrCorrupt)
		}
		depRef, inScope, err := a.nodeToSuiRef(depID, depClaim)
		if err != nil {
			return nil, err
		}
		if !inScope {
			return nil, self.NewError(self.DiagConflict, fmt.Sprintf("vestigium cross-scope dependent %q -> %q", nodeID, depID), self.ErrConflict)
		}
		if depClaim.Revoked {
			continue
		}
		e, err := self.NewClaimEdge(self.EdgeDependsOn, depRef, resolvedRef)
		if err != nil {
			return nil, err
		}
		edgeSet[e] = struct{}{}
	}

	out := make([]self.ClaimEdge, 0, len(edgeSet))
	for e := range edgeSet {
		out = append(out, e)
	}
	sortClaimEdges(out)
	return out, nil
}

// RevalidationQueue queries real vestigium.Graph.RevalidationQueue(asOf),
// filtering strictly to this adapter's (Subject, ScopeRef) and omitting revoked
// claims so existence never leaks.
func (a *Adapter) RevalidationQueue(ctx context.Context, subject self.Subject, asOf time.Time) ([]RevalidationEntry, error) {
	if err := ctx.Err(); err != nil {
		return nil, self.NewError(self.DiagUnavailable, "vestigium RevalidationQueue cancelled", err)
	}
	if err := a.checkSubject(subject); err != nil {
		return nil, err
	}
	evalAt := a.effectiveTime(asOf)
	if err := a.graph.Validate(); err != nil {
		return nil, self.NewError(self.DiagCorrupt, fmt.Sprintf("vestigium graph invalid: %v", err), self.ErrCorrupt)
	}
	items, err := a.graph.RevalidationQueue(evalAt)
	if err != nil {
		return nil, self.NewError(self.DiagCorrupt, fmt.Sprintf("vestigium RevalidationQueue: %v", err), self.ErrCorrupt)
	}
	out := []RevalidationEntry{}
	for _, it := range items {
		if it.Revoked {
			continue
		}
		c, ok := a.graph.Get(it.ClaimID)
		if !ok || c.Revoked {
			continue
		}
		ref, inScope, err := a.nodeToSuiRef(it.ClaimID, c)
		if err != nil {
			return nil, err
		}
		if !inScope {
			continue
		}
		blockers := make([]self.Ref, 0, len(it.BlockingDependencies))
		for _, bid := range it.BlockingDependencies {
			bc, bok := a.graph.Get(bid)
			if !bok || bc.Revoked {
				continue
			}
			bref, binScope, berr := a.nodeToSuiRef(bid, bc)
			if berr != nil {
				return nil, berr
			}
			if binScope {
				blockers = append(blockers, bref)
			}
		}
		sortRefs(blockers)
		reasons := filterNonRevokedReasons(it.Reasons)
		out = append(out, RevalidationEntry{
			Priority:             len(out) + 1,
			ClaimRef:             ref,
			Depth:                it.Depth,
			Expired:              it.Expired,
			Reasons:              reasons,
			BlockingDependencies: blockers,
		})
	}
	return out, nil
}

// StaleAt queries real vestigium.Graph.StaleAt(asOf), filtering strictly to
// this adapter's (Subject, ScopeRef) and omitting revoked claims.
func (a *Adapter) StaleAt(ctx context.Context, subject self.Subject, asOf time.Time) ([]StaleEntry, error) {
	if err := ctx.Err(); err != nil {
		return nil, self.NewError(self.DiagUnavailable, "vestigium StaleAt cancelled", err)
	}
	if err := a.checkSubject(subject); err != nil {
		return nil, err
	}
	evalAt := a.effectiveTime(asOf)
	if err := a.graph.Validate(); err != nil {
		return nil, self.NewError(self.DiagCorrupt, fmt.Sprintf("vestigium graph invalid: %v", err), self.ErrCorrupt)
	}
	statuses, err := a.graph.StaleAt(evalAt)
	if err != nil {
		return nil, self.NewError(self.DiagCorrupt, fmt.Sprintf("vestigium StaleAt: %v", err), self.ErrCorrupt)
	}
	out := []StaleEntry{}
	for _, st := range statuses {
		if st.Revoked || st.Claim.Revoked {
			continue
		}
		ref, inScope, err := a.nodeToSuiRef(st.Claim.ID, st.Claim)
		if err != nil {
			return nil, err
		}
		if !inScope {
			continue
		}
		out = append(out, StaleEntry{
			ClaimRef:     ref,
			Depth:        st.Depth,
			Stale:        st.Stale,
			Expired:      st.Expired,
			StaleReasons: filterNonRevokedReasons(st.StaleReasons),
		})
	}
	return out, nil
}

// Provenance queries real vestigium.Graph.Provenance(id, asOf) for a single
// scoped claimRef. Cross-subject, missing, or revoked claims return uniform
// self.NewNotVisibleError().
func (a *Adapter) Provenance(ctx context.Context, subject self.Subject, claimRef self.Ref, asOf time.Time) (ProvenanceSummary, error) {
	if err := ctx.Err(); err != nil {
		return ProvenanceSummary{}, self.NewError(self.DiagUnavailable, "vestigium Provenance cancelled", err)
	}
	if err := a.checkSubject(subject); err != nil {
		return ProvenanceSummary{}, err
	}
	if err := claimRef.Validate(); err != nil {
		return ProvenanceSummary{}, err
	}
	if claimRef.ScopeRef != "" && claimRef.ScopeRef != a.scopeRef {
		return ProvenanceSummary{}, self.NewNotVisibleError()
	}
	if err := a.graph.Validate(); err != nil {
		return ProvenanceSummary{}, self.NewError(self.DiagCorrupt, fmt.Sprintf("vestigium graph invalid: %v", err), self.ErrCorrupt)
	}
	nodeID, resolvedRef, claim, ok, err := a.resolveRefToNode(claimRef)
	if err != nil {
		return ProvenanceSummary{}, err
	}
	if !ok || claim.Revoked {
		return ProvenanceSummary{}, self.NewNotVisibleError()
	}
	evalAt := a.effectiveTime(asOf)
	rep, err := a.graph.Provenance(nodeID, evalAt)
	if err != nil {
		return ProvenanceSummary{}, self.NewError(self.DiagCorrupt, fmt.Sprintf("vestigium Provenance: %v", err), self.ErrCorrupt)
	}

	mapIDs := func(ids []string) ([]self.Ref, error) {
		refs := []self.Ref{}
		for _, id := range ids {
			c, exists := a.graph.Get(id)
			if !exists || c.Revoked {
				continue
			}
			r, inScope, merr := a.nodeToSuiRef(id, c)
			if merr != nil {
				return nil, merr
			}
			if !inScope {
				return nil, self.NewError(self.DiagConflict, fmt.Sprintf("vestigium cross-scope provenance node %q", id), self.ErrConflict)
			}
			refs = append(refs, r)
		}
		sortRefs(refs)
		return refs, nil
	}

	directDeps, err := mapIDs(rep.DirectDependencies)
	if err != nil {
		return ProvenanceSummary{}, err
	}
	directDependents, err := mapIDs(rep.DirectDependents)
	if err != nil {
		return ProvenanceSummary{}, err
	}
	dependents, err := mapIDs(rep.Dependents)
	if err != nil {
		return ProvenanceSummary{}, err
	}

	edges := []self.ClaimEdge{}
	for _, ve := range rep.Edges {
		upC, ok1 := a.graph.Get(ve.From)
		depC, ok2 := a.graph.Get(ve.To)
		if !ok1 || !ok2 || upC.Revoked || depC.Revoked {
			continue
		}
		upRef, s1, e1 := a.nodeToSuiRef(ve.From, upC)
		depRef, s2, e2 := a.nodeToSuiRef(ve.To, depC)
		if e1 != nil {
			return ProvenanceSummary{}, e1
		}
		if e2 != nil {
			return ProvenanceSummary{}, e2
		}
		if !s1 || !s2 {
			return ProvenanceSummary{}, self.NewError(self.DiagConflict, "vestigium cross-scope provenance edge", self.ErrConflict)
		}
		// Vestigium Edge{From: upstream, To: dependent} -> Sui EdgeDependsOn{From: dependent, To: upstream}.
		ce, cerr := self.NewClaimEdge(self.EdgeDependsOn, depRef, upRef)
		if cerr != nil {
			return ProvenanceSummary{}, cerr
		}
		edges = append(edges, ce)
	}
	sortClaimEdges(edges)

	return ProvenanceSummary{
		ClaimRef:           resolvedRef,
		EvaluatedAt:        rep.EvaluatedAt.UTC(),
		Depth:              rep.Depth,
		Stale:              rep.Stale,
		Expired:            rep.Expired,
		StaleReasons:       filterNonRevokedReasons(rep.StaleReasons),
		DirectDependencies: directDeps,
		DirectDependents:   directDependents,
		Dependents:         dependents,
		Edges:              edges,
	}, nil
}

func (a *Adapter) checkSubject(subject self.Subject) error {
	if err := subject.Validate(); err != nil {
		return err
	}
	if !subject.Equal(a.subject) {
		return self.NewNotVisibleError()
	}
	return nil
}

func (a *Adapter) effectiveTime(asOf time.Time) time.Time {
	if asOf.IsZero() {
		return a.asOf
	}
	return asOf.UTC()
}

func (a *Adapter) resolveRefToNode(ref self.Ref) (string, self.Ref, vg.Claim, bool, error) {
	norm := ref
	if norm.ScopeRef == "" {
		norm.ScopeRef = a.scopeRef
	}
	if a.hasBind {
		nid, ok := a.refToNode[norm]
		if !ok {
			// Check if ID+Revision match a bound ref with mismatched digest (pin drift).
			for _, bound := range a.nodeToRef {
				if bound.ID == norm.ID && bound.Revision == norm.Revision && bound.Digest != norm.Digest {
					return "", self.Ref{}, vg.Claim{}, false, self.NewError(self.DiagPinChanged, fmt.Sprintf("vestigium ref %s@%s digest mismatch", norm.ID, norm.Revision), self.ErrConflict)
				}
			}
			return "", self.Ref{}, vg.Claim{}, false, nil
		}
		c, exists := a.graph.Get(nid)
		if !exists {
			return "", self.Ref{}, vg.Claim{}, false, nil
		}
		return nid, norm, c, true, nil
	}

	nodeID := ScopedNodeID(a.subject, a.scopeRef, norm.ID)
	if a.directIDs {
		nodeID = norm.ID
	}
	c, exists := a.graph.Get(nodeID)
	if !exists {
		return "", self.Ref{}, vg.Claim{}, false, nil
	}
	gotRef, _, err := a.nodeToSuiRef(nodeID, c)
	if err != nil {
		return "", self.Ref{}, vg.Claim{}, false, err
	}
	if gotRef.Revision != norm.Revision || gotRef.Digest != norm.Digest {
		return "", self.Ref{}, vg.Claim{}, false, self.NewError(self.DiagPinChanged, fmt.Sprintf("vestigium claim %s pin mismatch (want %s/%s, graph has %s/%s)", norm.ID, norm.Revision, norm.Digest, gotRef.Revision, gotRef.Digest), self.ErrConflict)
	}
	return nodeID, gotRef, c, true, nil
}

func (a *Adapter) nodeToSuiRef(nodeID string, c vg.Claim) (self.Ref, bool, error) {
	if a.hasBind {
		ref, ok := a.nodeToRef[nodeID]
		return ref, ok, nil
	}
	logicalID := nodeID
	if !a.directIDs {
		prefix := a.subject.Key()[:16] + ":" + a.scopeRef + ":"
		if !strings.HasPrefix(nodeID, prefix) {
			return self.Ref{}, false, nil
		}
		logicalID = strings.TrimPrefix(nodeID, prefix)
	}
	dig, err := self.ParseDigest("sha256:" + strings.ToLower(c.EvidenceSHA256))
	if err != nil {
		return self.Ref{}, false, self.NewError(self.DiagCorrupt, fmt.Sprintf("vestigium claim %q invalid evidence_sha256: %v", nodeID, err), self.ErrCorrupt)
	}
	ref := self.Ref{
		ID:       logicalID,
		Revision: strconv.FormatUint(c.Revision, 10),
		Digest:   dig,
		ScopeRef: a.scopeRef,
	}
	if err := ref.Validate(); err != nil {
		return self.Ref{}, false, err
	}
	return ref, true, nil
}

func filterNonRevokedReasons(in []vg.StaleReason) []vg.StaleReason {
	out := make([]vg.StaleReason, 0, len(in))
	for _, r := range in {
		if r.Kind == vg.ReasonRevoked || r.Kind == vg.ReasonUpstreamRevoked {
			continue
		}
		out = append(out, r)
	}
	return out
}

func topoOrderRefs(nodes []self.Ref, upstreams map[self.Ref][]self.Ref) ([]self.Ref, error) {
	if len(nodes) == 0 {
		return []self.Ref{}, nil
	}
	unique := slices.Clone(nodes)
	sortRefs(unique)
	unique = slices.Compact(unique)

	nodeSet := make(map[self.Ref]bool, len(unique))
	inDeg := make(map[self.Ref]int, len(unique))
	deps := make(map[self.Ref][]self.Ref, len(unique))
	for _, n := range unique {
		nodeSet[n] = true
		inDeg[n] = 0
	}
	for _, v := range unique {
		seen := make(map[self.Ref]struct{})
		for _, u := range upstreams[v] {
			if !nodeSet[u] {
				continue
			}
			if _, dup := seen[u]; dup {
				continue
			}
			seen[u] = struct{}{}
			inDeg[v]++
			deps[u] = append(deps[u], v)
		}
	}
	for u := range deps {
		sortRefs(deps[u])
		deps[u] = slices.Compact(deps[u])
	}

	ready := make([]self.Ref, 0, len(unique))
	for _, n := range unique {
		if inDeg[n] == 0 {
			ready = append(ready, n)
		}
	}
	sortRefs(ready)

	order := make([]self.Ref, 0, len(unique))
	for len(ready) > 0 {
		cur := ready[0]
		ready = ready[1:]
		order = append(order, cur)
		pushed := false
		for _, d := range deps[cur] {
			inDeg[d]--
			if inDeg[d] == 0 {
				ready = append(ready, d)
				pushed = true
			}
		}
		if pushed {
			sortRefs(ready)
		}
	}
	if len(order) != len(unique) {
		return nil, self.NewError(self.DiagConflict, "cycle in vestigium dependency closure", self.ErrConflict)
	}
	return order, nil
}

func compareRef(a, b self.Ref) int {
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

func sortRefs(refs []self.Ref) {
	sort.Slice(refs, func(i, j int) bool { return compareRef(refs[i], refs[j]) < 0 })
}

func sortClaimEdges(edges []self.ClaimEdge) {
	sort.Slice(edges, func(i, j int) bool {
		if edges[i].Kind != edges[j].Kind {
			return edges[i].Kind < edges[j].Kind
		}
		if c := compareRef(edges[i].From, edges[j].From); c != 0 {
			return c < 0
		}
		return compareRef(edges[i].To, edges[j].To) < 0
	})
}
