package vestigium_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	vgadapter "github.com/WillBeebe/ada/adapters/self/vestigium"
	"github.com/WillBeebe/ada/self"
	vg "github.com/WillBeebe/vestigium"
)

func testSubject(id string) self.Subject {
	return self.Subject{Tenant: "demo", ID: id}
}

func testTime() time.Time {
	return time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
}

func addScopedClaim(t *testing.T, g *vg.Graph, subj self.Subject, scope, id, payload string, deps []string, expiry time.Time, now time.Time) (string, self.Ref) {
	t.Helper()
	nid := vgadapter.ScopedNodeID(subj, scope, id)
	scopedDeps := make([]string, len(deps))
	for i, d := range deps {
		scopedDeps[i] = vgadapter.ScopedNodeID(subj, scope, d)
	}
	c, err := g.Add(vg.ClaimInput{
		ID:             nid,
		Statement:      "claim " + id,
		EvidenceSHA256: vg.DigestString(payload),
		Author:         "operator-01",
		Dependencies:   scopedDeps,
		Confidence:     0.95,
		Expiry:         expiry,
	}, now)
	if err != nil {
		t.Fatalf("vg.Add(%s): %v", nid, err)
	}
	return nid, self.Ref{
		ID:       id,
		Revision: "1",
		Digest:   self.Digest("sha256:" + c.EvidenceSHA256),
		ScopeRef: scope,
	}
}

func TestAdapter_RealVestigiumAffectedByEdgesForAndImmutability(t *testing.T) {
	ctx := context.Background()
	now := testTime()
	exp := now.Add(24 * time.Hour)
	subj := testSubject("ada-01")
	scope := "part-alpha"

	g := vg.New()
	_, rootRef := addScopedClaim(t, g, subj, scope, "claim-root", "root-ev", nil, exp, now)
	// Insert mid-b before mid-a to verify stable Ref tie-break (mid-a before mid-b).
	_, midBRef := addScopedClaim(t, g, subj, scope, "claim-mid-b", "mid-b-ev", []string{"claim-root"}, exp, now)
	_, midARef := addScopedClaim(t, g, subj, scope, "claim-mid-a", "mid-a-ev", []string{"claim-root"}, exp, now)
	_, leafRef := addScopedClaim(t, g, subj, scope, "claim-leaf", "leaf-ev", []string{"claim-mid-b", "claim-mid-a"}, exp, now)
	_, unrelatedRef := addScopedClaim(t, g, subj, scope, "claim-unrelated", "unrel-ev", nil, exp, now)
	_, _ = addScopedClaim(t, g, subj, scope, "claim-unrelated-dep", "unrel-dep-ev", []string{"claim-unrelated"}, exp, now)

	beforeJSON, err := vg.MarshalJSONGraph(g)
	if err != nil {
		t.Fatalf("MarshalJSONGraph before: %v", err)
	}

	ad, err := vgadapter.NewAdapter(vgadapter.Config{
		Subject:  subj,
		ScopeRef: scope,
		Graph:    g,
		AsOf:     now,
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	// Full diamond closure must be upstream-first with deterministic tie-break:
	// root -> mid-a -> mid-b -> leaf, excluding unrelated claims.
	got, err := ad.AffectedBy(ctx, subj, []self.Ref{rootRef}, 0)
	if err != nil {
		t.Fatalf("AffectedBy: %v", err)
	}
	want := []self.Ref{rootRef, midARef, midBRef, leafRef}
	if len(got) != len(want) {
		t.Fatalf("AffectedBy len=%d got=%v want=%v", len(got), got, want)
	}
	for i := range want {
		if !got[i].Equal(want[i]) {
			t.Fatalf("AffectedBy[%d] = %+v, want %+v (full=%v)", i, got[i], want[i], got)
		}
	}

	// Depth bound maxDepth=1 must stop before leaf.
	gotD1, err := ad.AffectedBy(ctx, subj, []self.Ref{rootRef}, 1)
	if err != nil {
		t.Fatalf("AffectedBy(maxDepth=1): %v", err)
	}
	wantD1 := []self.Ref{rootRef, midARef, midBRef}
	if len(gotD1) != len(wantD1) {
		t.Fatalf("AffectedBy(depth=1) len=%d got=%v want=%v", len(gotD1), gotD1, wantD1)
	}
	for i := range wantD1 {
		if !gotD1[i].Equal(wantD1[i]) {
			t.Fatalf("AffectedBy(depth=1)[%d] = %+v, want %+v", i, gotD1[i], wantD1[i])
		}
	}

	// EdgesFor must map Vestigium (From=upstream->To=dep) to Sui (From=dep dependsOn To=upstream).
	edgesMidA, err := ad.EdgesFor(ctx, subj, midARef)
	if err != nil {
		t.Fatalf("EdgesFor(midA): %v", err)
	}
	if len(edgesMidA) != 2 {
		t.Fatalf("expected 2 edges for midA (midA->root, leaf->midA), got %+v", edgesMidA)
	}
	wantE0, _ := self.NewClaimEdge(self.EdgeDependsOn, leafRef, midARef)
	wantE1, _ := self.NewClaimEdge(self.EdgeDependsOn, midARef, rootRef)
	if edgesMidA[0] != wantE0 || edgesMidA[1] != wantE1 {
		t.Fatalf("EdgesFor(midA) = %+v, want [%+v, %+v]", edgesMidA, wantE0, wantE1)
	}

	// Unrelated root affects only unrelated branch.
	gotUnrel, err := ad.AffectedBy(ctx, subj, []self.Ref{unrelatedRef}, 0)
	if err != nil {
		t.Fatalf("AffectedBy(unrelated): %v", err)
	}
	if len(gotUnrel) != 2 || gotUnrel[0].ID != "claim-unrelated" || gotUnrel[1].ID != "claim-unrelated-dep" {
		t.Fatalf("unexpected unrelated closure: %+v", gotUnrel)
	}

	// Verify read-only immutability of backing vestigium.Graph.
	afterJSON, err := vg.MarshalJSONGraph(g)
	if err != nil {
		t.Fatalf("MarshalJSONGraph after: %v", err)
	}
	if !bytes.Equal(beforeJSON, afterJSON) {
		t.Fatal("read-only adapter mutated backing vestigium.Graph")
	}
}

func TestAdapter_RevalidationQueueStaleAtAndProvenance(t *testing.T) {
	ctx := context.Background()
	now := testTime()
	subj := testSubject("ada-01")
	scope := "part-alpha"

	g := vg.New()
	_, expRoot := addScopedClaim(t, g, subj, scope, "exp-root", "root-1", nil, now.Add(1*time.Hour), now)
	_, expDep := addScopedClaim(t, g, subj, scope, "exp-dep", "dep-1", []string{"exp-root"}, now.Add(24*time.Hour), now)
	_, freshClaim := addScopedClaim(t, g, subj, scope, "fresh-only", "fresh-1", nil, now.Add(24*time.Hour), now)

	ad, err := vgadapter.NewAdapter(vgadapter.Config{
		Subject:  subj,
		ScopeRef: scope,
		Graph:    g,
		AsOf:     now,
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	// At now+2h, exp-root is expired and exp-dep is transitively stale; fresh-only is not stale.
	later := now.Add(2 * time.Hour)
	queue, err := ad.RevalidationQueue(ctx, subj, later)
	if err != nil {
		t.Fatalf("RevalidationQueue: %v", err)
	}
	if len(queue) != 2 {
		t.Fatalf("expected 2 items in RevalidationQueue, got %+v", queue)
	}
	if !queue[0].ClaimRef.Equal(expRoot) || !queue[0].Expired || !queue[1].ClaimRef.Equal(expDep) {
		t.Fatalf("unexpected RevalidationQueue ordering: %+v", queue)
	}

	stale, err := ad.StaleAt(ctx, subj, later)
	if err != nil {
		t.Fatalf("StaleAt: %v", err)
	}
	if len(stale) != 2 || !stale[0].ClaimRef.Equal(expRoot) || !stale[1].ClaimRef.Equal(expDep) {
		t.Fatalf("unexpected StaleAt output: %+v", stale)
	}
	for _, s := range stale {
		if s.ClaimRef.Equal(freshClaim) {
			t.Fatalf("fresh claim falsely marked stale: %+v", s)
		}
	}

	prov, err := ad.Provenance(ctx, subj, expDep, later)
	if err != nil {
		t.Fatalf("Provenance: %v", err)
	}
	if !prov.Stale || len(prov.DirectDependencies) != 1 || !prov.DirectDependencies[0].Equal(expRoot) {
		t.Fatalf("unexpected Provenance summary: %+v", prov)
	}
	if len(prov.Edges) != 1 || prov.Edges[0].From != expDep || prov.Edges[0].To != expRoot {
		t.Fatalf("unexpected Provenance edge orientation: %+v", prov.Edges)
	}
}

func TestAdapter_SubjectIsolationRevocationAndPinMismatch(t *testing.T) {
	ctx := context.Background()
	now := testTime()
	exp := now.Add(24 * time.Hour)
	subjA := testSubject("ada-01")
	subjB := testSubject("ada-02")
	scope := "part-alpha"

	g := vg.New()
	rootANode, rootARef := addScopedClaim(t, g, subjA, scope, "shared-name", "a-root", nil, exp, now)
	secretANode, secretARef := addScopedClaim(t, g, subjA, scope, "secret-claim", "a-secret", nil, exp, now)
	_, rootBRef := addScopedClaim(t, g, subjB, scope, "shared-name", "b-root", nil, now.Add(30*time.Minute), now)

	// Revoke secret claim in Vestigium.
	if _, err := g.RevokeClaim(secretANode, "classified", "rev-1", now.Add(1*time.Minute)); err != nil {
		t.Fatalf("RevokeClaim: %v", err)
	}

	adA, err := vgadapter.NewAdapter(vgadapter.Config{
		Subject:  subjA,
		ScopeRef: scope,
		Graph:    g,
		AsOf:     now.Add(2 * time.Minute),
	})
	if err != nil {
		t.Fatalf("NewAdapter A: %v", err)
	}

	// Cross-subject queries MUST fail closed with uniform NewNotVisibleError.
	if _, err := adA.AffectedBy(ctx, subjB, []self.Ref{rootBRef}, 0); !errors.Is(err, self.NewNotVisibleError()) {
		t.Fatalf("expected NewNotVisibleError for cross-subject AffectedBy, got %v", err)
	}
	if _, err := adA.EdgesFor(ctx, subjB, rootBRef); !errors.Is(err, self.NewNotVisibleError()) {
		t.Fatalf("expected NewNotVisibleError for cross-subject EdgesFor, got %v", err)
	}
	if _, err := adA.Provenance(ctx, subjB, rootBRef, now); !errors.Is(err, self.NewNotVisibleError()) {
		t.Fatalf("expected NewNotVisibleError for cross-subject Provenance, got %v", err)
	}

	// Even when Subject B's claim expires at now+1h, Adapter A's StaleAt and
	// RevalidationQueue must NOT expose Subject B OR revoked Subject A claims.
	later := now.Add(1 * time.Hour)
	staleA, err := adA.StaleAt(ctx, subjA, later)
	if err != nil {
		t.Fatalf("StaleAt A: %v", err)
	}
	if len(staleA) != 0 {
		t.Fatalf("Adapter A leaked foreign/revoked stale claims: %+v", staleA)
	}
	queueA, err := adA.RevalidationQueue(ctx, subjA, later)
	if err != nil {
		t.Fatalf("RevalidationQueue A: %v", err)
	}
	if len(queueA) != 0 {
		t.Fatalf("Adapter A leaked foreign/revoked queue items: %+v", queueA)
	}

	// Revoked claim Provenance MUST match absent claim error identically (zero existence oracle).
	revErr := func() error {
		_, err := adA.Provenance(ctx, subjA, secretARef, later)
		return err
	}()
	absentErr := func() error {
		_, err := adA.Provenance(ctx, subjA, self.Ref{
			ID: "never-existed", Revision: "1", Digest: self.DigestBytes([]byte("none")), ScopeRef: scope,
		}, later)
		return err
	}()
	if !errors.Is(revErr, self.NewNotVisibleError()) || revErr.Error() != absentErr.Error() {
		t.Fatalf("revoked vs absent error mismatch: rev=%v absent=%v", revErr, absentErr)
	}

	// Pin mismatch after upstream revision in Vestigium must fail closed with DiagPinChanged.
	newEv := vg.DigestString("a-root-v2")
	if _, err := g.Revise(vg.ClaimRevision{ID: rootANode, EvidenceSHA256: &newEv}, now.Add(5*time.Minute)); err != nil {
		t.Fatalf("Revise: %v", err)
	}
	_, err = adA.AffectedBy(ctx, subjA, []self.Ref{rootARef}, 0)
	var se *self.SuiError
	if !errors.As(err, &se) || se.Code != self.DiagPinChanged {
		t.Fatalf("expected DiagPinChanged for overtaken pin, got %v", err)
	}

	// Cross-subject edge inside shared graph must fail closed with DiagConflict.
	gCross := vg.New()
	_, bNodeRef := addScopedClaim(t, gCross, subjB, scope, "foreign-root", "b-ev", nil, exp, now)
	foreignNodeID := vgadapter.ScopedNodeID(subjB, scope, bNodeRef.ID)
	localNodeID := vgadapter.ScopedNodeID(subjA, scope, "local-dep")
	localC, err := gCross.Add(vg.ClaimInput{
		ID:             localNodeID,
		EvidenceSHA256: vg.DigestString("local-ev"),
		Author:         "operator-01",
		Dependencies:   []string{foreignNodeID},
		Confidence:     0.9,
		Expiry:         exp,
	}, now)
	if err != nil {
		t.Fatalf("Add cross node: %v", err)
	}
	adCross, err := vgadapter.NewAdapter(vgadapter.Config{Subject: subjA, ScopeRef: scope, Graph: gCross, AsOf: now})
	if err != nil {
		t.Fatalf("NewAdapter cross: %v", err)
	}
	localRef := self.Ref{ID: "local-dep", Revision: "1", Digest: self.Digest("sha256:" + localC.EvidenceSHA256), ScopeRef: scope}
	_, err = adCross.EdgesFor(ctx, subjA, localRef)
	if !errors.As(err, &se) || se.Code != self.DiagConflict {
		t.Fatalf("expected DiagConflict for cross-subject dependency edge, got %v", err)
	}
}

func TestAdapter_EndToEndWithSuiSelectiveRevalidation(t *testing.T) {
	ctx := context.Background()
	now := testTime()
	subj := testSubject("ada-01")
	scope := "part-alpha"
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "1", Digest: self.DigestBytes([]byte("cfg-a"))}
	method := &self.Ref{ID: "method-bench", Revision: "1", Digest: self.DigestBytes([]byte("method-bench")), ScopeRef: scope}

	evRoot := self.EvidenceInput{
		Evidence: self.EvidenceRef{
			Owner: "eval-runner", RecordID: "ev-root", Revision: "1",
			Digest: self.DigestBytes([]byte("ev-root")), MethodRef: method,
			Attribution: "runner", OccurredAt: now, ScopeRef: scope, LabelRefs: []string{},
		},
		Origin:            self.OriginObserved,
		IndependentMethod: true,
	}
	evCounter := self.EvidenceInput{
		Evidence: self.EvidenceRef{
			Owner: "eval-runner", RecordID: "ev-counter", Revision: "1",
			Digest: self.DigestBytes([]byte("ev-counter")), MethodRef: method,
			Attribution: "runner", OccurredAt: now.Add(time.Minute), ScopeRef: scope, LabelRefs: []string{},
		},
		Origin:            self.OriginObserved,
		IndependentMethod: true,
		RejectsClaim:      true,
	}
	evUnrel := self.EvidenceInput{
		Evidence: self.EvidenceRef{
			Owner: "build-ci", RecordID: "ev-unrel", Revision: "1",
			Digest: self.DigestBytes([]byte("ev-unrel")), MethodRef: method,
			Attribution: "ci", OccurredAt: now, ScopeRef: scope, LabelRefs: []string{},
		},
		Origin:            self.OriginObserved,
		IndependentMethod: true,
	}

	rawSkill, _ := json.Marshal(self.SkillDemonstratedValue{
		Skill: "go-refactor", Demonstrated: true, PassCount: 10, EligibleCount: 10,
		EvaluationMethod: "bench-v1", ModelProfile: "m1", PolicyProfile: "p1", ToolProfile: "t1", Environment: "linux",
	})
	rawStrat, _ := json.Marshal(self.StrategyLimitedValue{
		Strategy: "auto-refactor", Limitation: "none-observed", AffectedDimension: "toolProfile", Severity: "low",
	})
	rawBuild, _ := json.Marshal(self.BuildObservedValue{
		Target: "//ada/self", Revision: "rev-1", Passed: true, Toolchain: "go1.26", Environment: "linux",
		ArtifactDigest: self.DigestBytes([]byte("art-1")),
	})

	p1 := self.Claim{
		Schema: self.SchemaVersion, ID: "claim-skill", Revision: "1", Subject: subj,
		Predicate: self.PredicateSkillDemonstrated, TypedValue: rawSkill, ScopeRef: scope,
		Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evRoot.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	p1Ref, err := self.ClaimRef(p1)
	if err != nil {
		t.Fatal(err)
	}
	d1 := self.Claim{
		Schema: self.SchemaVersion, ID: "claim-dep-1", Revision: "1", Subject: subj,
		Predicate: self.PredicateStrategyLimited, TypedValue: rawStrat, ScopeRef: scope,
		Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{p1Ref},
		Coverage: self.CoverageComplete,
	}
	d1Ref, err := self.ClaimRef(d1)
	if err != nil {
		t.Fatal(err)
	}
	u1 := self.Claim{
		Schema: self.SchemaVersion, ID: "claim-unrelated", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: rawBuild, ScopeRef: scope,
		Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evUnrel.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	u1Ref, err := self.ClaimRef(u1)
	if err != nil {
		t.Fatal(err)
	}

	in1 := self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records: []self.ClaimRecord{
			{Claim: p1, PolicyRevision: "pol-1"},
			{Claim: d1, PolicyRevision: "pol-1"},
			{Claim: u1, PolicyRevision: "pol-1"},
		},
		Evidence: []self.EvidenceInput{evRoot, evUnrel},
	}
	baseRes, err := self.BuildKnowledge(ctx, in1)
	if err != nil {
		t.Fatalf("BuildKnowledge initial: %v", err)
	}

	// Build matching real Vestigium graph with explicit Bindings to Sui Refs.
	g := vg.New()
	exp := now.Add(24 * time.Hour)
	for _, item := range []struct {
		id   string
		deps []string
		ref  self.Ref
	}{
		{"n-p1", nil, p1Ref},
		{"n-d1", []string{"n-p1"}, d1Ref},
		{"n-u1", nil, u1Ref},
	} {
		if _, err := g.Add(vg.ClaimInput{
			ID:             item.id,
			EvidenceSHA256: item.ref.Digest.Hex(),
			Author:         "operator-01",
			Dependencies:   item.deps,
			Confidence:     0.95,
			Expiry:         exp,
		}, now); err != nil {
			t.Fatalf("vg.Add(%s): %v", item.id, err)
		}
	}
	ad, err := vgadapter.NewAdapter(vgadapter.Config{
		Subject:  subj,
		ScopeRef: scope,
		Graph:    g,
		AsOf:     now,
		Bindings: map[string]self.Ref{"n-p1": p1Ref, "n-d1": d1Ref, "n-u1": u1Ref},
	})
	if err != nil {
		t.Fatalf("NewAdapter bindings: %v", err)
	}

	// Introduce verified counterexample refuting p1.
	p1Refuted := p1.Clone()
	p1Refuted.Contrary = []self.Ref{evCounter.Ref()}
	in2 := self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now.Add(2 * time.Minute),
		Records: []self.ClaimRecord{
			{Claim: p1Refuted, PolicyRevision: "pol-1"},
			{Claim: d1, PolicyRevision: "pol-1"},
			{Claim: u1, PolicyRevision: "pol-1"},
		},
		Evidence: []self.EvidenceInput{evRoot, evCounter, evUnrel},
	}
	revalRes, err := self.RevalidateAffected(ctx, self.RevalidationRequest{
		Previous:            baseRes.Facet,
		PreviousInput:       &in1,
		NextInput:           in2,
		DependencyReader:    ad,
		VerifyAgainstOracle: true,
	})
	if err != nil {
		t.Fatalf("RevalidateAffected with Vestigium adapter: %v", err)
	}
	if revalRes.IndexFallbackFullRebuild {
		t.Fatalf("unexpected fallback on consistent Vestigium adapter: %s", revalRes.FallbackReason)
	}
	if len(revalRes.ReusedClaims) != 1 || !revalRes.ReusedClaims[0].Equal(u1Ref) {
		t.Fatalf("expected unrelated claim reused, got %+v", revalRes.ReusedClaims)
	}
	if len(revalRes.RevalidatedClaims) != 2 || !revalRes.RevalidatedClaims[0].Equal(p1Ref) || !revalRes.RevalidatedClaims[1].Equal(d1Ref) {
		t.Fatalf("expected upstream-first [p1, d1], got %+v", revalRes.RevalidatedClaims)
	}
	gotD1, ok := revalRes.Facet.Lookup(d1Ref)
	if !ok || gotD1.Currency != self.CurrencyStale || self.ClaimUsable(gotD1) {
		t.Fatalf("expected dependent d1 stale & unusable, got %+v", gotD1)
	}
}

func TestAdapter_DeepChainBeyondExplanationDepth(t *testing.T) {
	ctx := context.Background()
	now := testTime()
	exp := now.Add(24 * time.Hour)
	subj := testSubject("ada-01")
	scope := "part-alpha"

	const chainLen = 36 // strictly > self.MaxExplanationDepth (32)
	g := vg.New()
	refs := make([]self.Ref, 0, chainLen)
	prevID := ""
	for i := 0; i < chainLen; i++ {
		id := "vg-deep-" + string(rune('a'+(i/26))) + string(rune('a'+(i%26)))
		var deps []string
		if prevID != "" {
			deps = []string{prevID}
		}
		_, ref := addScopedClaim(t, g, subj, scope, id, "payload-"+id, deps, exp, now)
		refs = append(refs, ref)
		prevID = id
	}

	ad, err := vgadapter.NewAdapter(vgadapter.Config{
		Subject:  subj,
		ScopeRef: scope,
		Graph:    g,
		AsOf:     now,
	})
	if err != nil {
		t.Fatalf("NewAdapter deep: %v", err)
	}
	got, err := ad.AffectedBy(ctx, subj, []self.Ref{refs[0]}, 0)
	if err != nil {
		t.Fatalf("AffectedBy 36-hop: %v", err)
	}
	if len(got) != chainLen || !got[0].Equal(refs[0]) || !got[chainLen-1].Equal(refs[chainLen-1]) {
		t.Fatalf("vestigium adapter truncated 36-hop closure: got len=%d want=%d", len(got), chainLen)
	}
}
