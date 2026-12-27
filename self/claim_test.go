package self_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/WillBeebe/ada/self"
)

func claimTestSubject(id string) self.Subject {
	return self.Subject{Tenant: "demo", ID: id}
}

func claimTestTime() time.Time {
	return time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
}

func claimTestMethod(scope, id string) *self.Ref {
	return &self.Ref{ID: id, Revision: "1", Digest: self.DigestBytes([]byte("method:" + id)), ScopeRef: scope}
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	return b
}

func makeEvidence(scope, id, rev string, origin self.ProvenanceOrigin, method *self.Ref, occ time.Time, opts ...func(*self.EvidenceInput)) self.EvidenceInput {
	ev := self.EvidenceInput{
		Evidence: self.EvidenceRef{
			Owner:       "eval-owner",
			RecordID:    id,
			Revision:    rev,
			Digest:      self.DigestBytes([]byte(id + ":" + rev + ":" + string(origin))),
			MethodRef:   method,
			Attribution: "independent-runner",
			OccurredAt:  occ.UTC(),
			ScopeRef:    scope,
			LabelRefs:   []string{},
		},
		Origin:            origin,
		IndependentMethod: method != nil && origin != self.OriginReported && origin != self.OriginHypothesized,
	}
	for _, fn := range opts {
		fn(&ev)
	}
	return ev
}

func makeSkillVal(t *testing.T, skill string, demonstrated bool, model string) json.RawMessage {
	return mustJSON(t, self.SkillDemonstratedValue{
		Skill:            skill,
		Demonstrated:     demonstrated,
		PassCount:        10,
		EligibleCount:    10,
		EvaluationMethod: "harness-v1",
		ModelProfile:     model,
		PolicyProfile:    "pol-v1",
		ToolProfile:      "tool-v1",
		Environment:      "linux",
	})
}

func makeStrategyVal(t *testing.T, strat, lim string) json.RawMessage {
	return mustJSON(t, self.StrategyLimitedValue{
		Strategy:          strat,
		Limitation:        lim,
		AffectedDimension: "modelProfile",
		Fallback:          "manual-check",
		Severity:          "medium",
	})
}

func makeBuildVal(t *testing.T, target, rev string, passed bool) json.RawMessage {
	return mustJSON(t, self.BuildObservedValue{
		Target:         target,
		Revision:       rev,
		Passed:         passed,
		Toolchain:      "go1.26",
		Environment:    "linux",
		ArtifactDigest: self.DigestBytes([]byte(target + "@" + rev)),
	})
}

func makePrefVal(t *testing.T, scope, key, val string) json.RawMessage {
	return mustJSON(t, self.PreferenceDeclaredValue{
		Key:          key,
		Value:        val,
		Counterparty: "operator-01",
		Explicit:     true,
		ScopeRef:     scope,
	})
}

func makeReviewVal(t *testing.T, scope, reviewer string, indep bool) json.RawMessage {
	return mustJSON(t, self.ReviewIndependenceValue{
		ReviewerID:  reviewer,
		Independent: indep,
		Method:      "cross-family",
		ScopeRef:    scope,
	})
}

// Experiment B: Prove a belief wrong -> immediate suppression of two dependent
// conclusions before revalidation, why/ExplainClaim displays contrary evidence
// and method, unrelated claim retains exact digest, correction supersedes prior
// revision, and selective revalidation matches full-rebuild oracle identically.
func TestExperimentB_ProveBeliefWrongAndSelectiveRevalidation(t *testing.T) {
	ctx := context.Background()
	now := claimTestTime()
	subj := claimTestSubject("ada-01")
	scope := "part-alpha"
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "1", Digest: self.DigestBytes([]byte("cfg-a"))}
	method := claimTestMethod(scope, "bench-v1")

	evP1 := makeEvidence(scope, "ev-p1", "1", self.OriginObserved, method, now)
	evU1 := makeEvidence(scope, "ev-u1", "1", self.OriginObserved, method, now)
	evCounter := makeEvidence(scope, "ev-counter-p1", "1", self.OriginObserved, method, now.Add(2*time.Minute), func(e *self.EvidenceInput) {
		e.RejectsClaim = true
		e.TypedValue = makeSkillVal(t, "fast-patch", false, "model-a")
	})
	evP2 := makeEvidence(scope, "ev-p2-fix", "1", self.OriginObserved, method, now.Add(5*time.Minute))

	p1 := self.Claim{
		Schema: self.SchemaVersion, ID: "claim-p", Revision: "1", Subject: subj,
		Predicate: self.PredicateSkillDemonstrated, TypedValue: makeSkillVal(t, "fast-patch", true, "model-a"),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evP1.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	p1Ref, err := self.ClaimRef(p1)
	if err != nil {
		t.Fatal(err)
	}

	d1 := self.Claim{
		Schema: self.SchemaVersion, ID: "claim-d1", Revision: "1", Subject: subj,
		Predicate: self.PredicateStrategyLimited, TypedValue: makeStrategyVal(t, "auto-patch", "safe-under-v1"),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{p1Ref},
		Coverage: self.CoverageComplete,
	}
	d1Ref, err := self.ClaimRef(d1)
	if err != nil {
		t.Fatal(err)
	}

	d2 := self.Claim{
		Schema: self.SchemaVersion, ID: "claim-d2", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//ada/self", "r1", true),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{d1Ref},
		Coverage: self.CoverageComplete,
	}
	d2Ref, err := self.ClaimRef(d2)
	if err != nil {
		t.Fatal(err)
	}

	u1 := self.Claim{
		Schema: self.SchemaVersion, ID: "claim-u1", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//ada/unrelated", "r9", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evU1.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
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
			{Claim: d2, PolicyRevision: "pol-1"},
			{Claim: u1, PolicyRevision: "pol-1"},
		},
		Evidence:          []self.EvidenceInput{evP1, evU1},
		InputDependencies: []string{"claims"},
	}
	res1, err := self.BuildKnowledge(ctx, in1)
	if err != nil {
		t.Fatalf("BuildKnowledge initial: %v", err)
	}
	if len(res1.Facet.UsableClaims()) != 4 {
		t.Fatalf("expected all 4 claims usable initially, got %d", len(res1.Facet.UsableClaims()))
	}
	u1Before, _ := res1.Facet.Lookup(u1Ref)
	u1BeforeBytes, _ := self.CanonicalJSON(u1Before)

	// Step 1 (Immediate Suppression): Before revalidation completes, counterexample
	// on P1 immediately suppresses P1, D1, and D2 while leaving U1 usable & intact.
	supRes, err := self.SuppressAffected(ctx, self.SuppressionRequest{
		Facet:        res1.Facet,
		AsOf:         now.Add(2 * time.Minute),
		ChangedRoots: []self.Ref{p1Ref},
	})
	if err != nil {
		t.Fatalf("SuppressAffected: %v", err)
	}
	if len(supRes.AffectedOrder) != 3 || supRes.AffectedOrder[0] != p1Ref || supRes.AffectedOrder[1] != d1Ref || supRes.AffectedOrder[2] != d2Ref {
		t.Fatalf("expected upstream-first suppression order [p1, d1, d2], got %+v", supRes.AffectedOrder)
	}
	for _, r := range []self.Ref{p1Ref, d1Ref, d2Ref} {
		c, ok := supRes.Facet.Lookup(r)
		if !ok || c.Currency != self.CurrencyStale || self.ClaimUsable(c) {
			t.Fatalf("claim %s was not immediately suppressed: %+v", r.ID, c)
		}
	}
	u1Sup, ok := supRes.Facet.Lookup(u1Ref)
	if !ok || !self.ClaimUsable(u1Sup) {
		t.Fatalf("unrelated claim u1 falsely suppressed: %+v", u1Sup)
	}
	u1SupBytes, _ := self.CanonicalJSON(u1Sup)
	if !bytes.Equal(u1BeforeBytes, u1SupBytes) {
		t.Fatalf("unrelated claim mutated during suppression")
	}

	// Step 2 (Refutation + Selective Revalidation): P1 is refuted, D1 & D2 stay
	// unusable/stale, U1 is reused with identical bytes, oracle matches bit-for-bit.
	p1WithCounter := p1.Clone()
	p1WithCounter.Contrary = []self.Ref{evCounter.Ref()}
	in2 := self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now.Add(3 * time.Minute),
		Records: []self.ClaimRecord{
			{Claim: p1WithCounter, PolicyRevision: "pol-1"},
			{Claim: d1, PolicyRevision: "pol-1"},
			{Claim: d2, PolicyRevision: "pol-1"},
			{Claim: u1, PolicyRevision: "pol-1"},
		},
		Evidence:          []self.EvidenceInput{evP1, evCounter, evU1},
		InputDependencies: []string{"claims"},
	}
	reval2, err := self.RevalidateAffected(ctx, self.RevalidationRequest{
		Previous:            res1.Facet,
		PreviousInput:       &in1,
		NextInput:           in2,
		VerifyAgainstOracle: true,
	})
	if err != nil {
		t.Fatalf("RevalidateAffected (refutation): %v", err)
	}
	gotP1, _ := reval2.Facet.Lookup(p1Ref)
	gotD1, _ := reval2.Facet.Lookup(d1Ref)
	gotD2, _ := reval2.Facet.Lookup(d2Ref)
	gotU1, _ := reval2.Facet.Lookup(u1Ref)
	if gotP1.Finding != self.FindingRefuted || gotP1.Currency != self.CurrencyCurrent || self.ClaimUsable(gotP1) {
		t.Fatalf("expected p1 refuted/current/unusable, got %+v", gotP1)
	}
	if gotD1.Finding != self.FindingUnknown || gotD1.Currency != self.CurrencyStale || self.ClaimUsable(gotD1) {
		t.Fatalf("expected d1 unknown/stale/unusable, got %+v", gotD1)
	}
	if gotD2.Finding != self.FindingUnknown || gotD2.Currency != self.CurrencyStale || self.ClaimUsable(gotD2) {
		t.Fatalf("expected d2 unknown/stale/unusable, got %+v", gotD2)
	}
	if len(reval2.ReusedClaims) != 1 || reval2.ReusedClaims[0] != u1Ref {
		t.Fatalf("expected only u1 reused, got %+v", reval2.ReusedClaims)
	}
	u1AfterBytes, _ := self.CanonicalJSON(gotU1)
	if !bytes.Equal(u1BeforeBytes, u1AfterBytes) {
		t.Fatalf("unrelated claim digest changed during selective revalidation")
	}

	// Step 3 (ExplainClaim / why): upstream explanation for D2 reaches D1 -> P1
	// and surfaces P1's contrary evidence and methodRef.
	tree, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject:  subj,
		ScopeRef: scope,
		Facet:    reval2.Facet,
		Evidence: reval2.Evidence,
		Target:   d2Ref,
		Limits:   self.DefaultLimits(),
	})
	if err != nil {
		t.Fatalf("ExplainClaim(d2): %v", err)
	}
	if tree.Root.ID != "claim-d2" || len(tree.Children) != 1 || tree.Children[0].Root.ID != "claim-d1" {
		t.Fatalf("unexpected explanation chain for d2: %+v", tree)
	}
	p1Node := tree.Children[0].Children[0]
	if p1Node.Root.ID != "claim-p" || p1Node.Root.Finding != self.FindingRefuted || p1Node.Root.MethodRef == nil {
		t.Fatalf("unexpected root explanation for p1: %+v", p1Node.Root)
	}
	if len(p1Node.Contrary) != 1 || p1Node.Contrary[0].RecordID != "ev-counter-p1" || p1Node.Contrary[0].MethodRef == nil {
		t.Fatalf("expected contrary counterexample evidence in ExplainClaim, got %+v", p1Node.Contrary)
	}

	// Step 4 (Linear correction P2 supersedes P1): P1 becomes superseded (retained
	// in history), P2 becomes verified/current, D1 & D2 pinning P1 remain stale,
	// and selective revalidation matches full-rebuild oracle identically.
	p2 := self.Claim{
		Schema: self.SchemaVersion, ID: "claim-p", Revision: "2", Subject: subj,
		Predicate: self.PredicateSkillDemonstrated, TypedValue: makeSkillVal(t, "fast-patch", false, "model-a"),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now.Add(5 * time.Minute), MethodRef: method, Supporting: []self.Ref{evP2.Ref()}, Contrary: []self.Ref{},
		DependsOn: []self.Ref{}, Supersedes: &p1Ref, Coverage: self.CoverageComplete,
	}
	p2Ref, err := self.ClaimRef(p2)
	if err != nil {
		t.Fatal(err)
	}
	in3 := self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now.Add(6 * time.Minute),
		Records: []self.ClaimRecord{
			{Claim: p1WithCounter, PolicyRevision: "pol-1"},
			{Claim: p2, PolicyRevision: "pol-1"},
			{Claim: d1, PolicyRevision: "pol-1"},
			{Claim: d2, PolicyRevision: "pol-1"},
			{Claim: u1, PolicyRevision: "pol-1"},
		},
		Evidence:          []self.EvidenceInput{evP1, evCounter, evP2, evU1},
		InputDependencies: []string{"claims"},
	}
	reval3, err := self.RevalidateAffected(ctx, self.RevalidationRequest{
		Previous:            reval2.Facet,
		PreviousInput:       &in2,
		NextInput:           in3,
		VerifyAgainstOracle: true,
	})
	if err != nil {
		t.Fatalf("RevalidateAffected (correction): %v", err)
	}
	gotP1Sup, _ := reval3.Facet.Lookup(p1Ref)
	gotP2, _ := reval3.Facet.Lookup(p2Ref)
	if gotP1Sup.Currency != self.CurrencySuperseded || gotP1Sup.Finding != self.FindingRefuted {
		t.Fatalf("expected p1 retained as refuted/superseded, got %+v", gotP1Sup)
	}
	if gotP2.Finding != self.FindingVerified || gotP2.Currency != self.CurrencyCurrent || !self.ClaimUsable(gotP2) {
		t.Fatalf("expected p2 verified/current/usable, got %+v", gotP2)
	}
	oracle3, err := self.BuildKnowledgeFacet(ctx, in3)
	if err != nil {
		t.Fatalf("BuildKnowledgeFacet oracle3: %v", err)
	}
	eq, err := self.KnowledgeFacetsEqual(reval3.Facet, oracle3, []string{"claims"})
	if err != nil || !eq {
		t.Fatalf("selective revalidation diverged from full-rebuild oracle: eq=%v err=%v", eq, err)
	}
}

// C05: Strictly linear supersedes chains, acyclic dependsOn graphs, duplicate
// ID/revision conflict detection, forks, missing predecessors, cycles, pin
// mismatches, cross-scope rejection, and distinct edge kinds.
func TestC05_CorrectionChainsCyclesForksAndDuplicateBodyConflicts(t *testing.T) {
	ctx := context.Background()
	now := claimTestTime()
	subj := claimTestSubject("ada-01")
	scope := "part-alpha"
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "1", Digest: self.DigestBytes([]byte("cfg-a"))}
	method := claimTestMethod(scope, "m1")
	ev := makeEvidence(scope, "ev-1", "1", self.OriginObserved, method, now)

	base := self.Claim{
		Schema: self.SchemaVersion, ID: "c1", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//t", "r1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{ev.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	baseRef, _ := self.ClaimRef(base)

	mkInput := func(recs []self.ClaimRecord, edges ...self.ClaimEdge) self.KnowledgeBuildInput {
		return self.KnowledgeBuildInput{
			Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
			Records: recs, Evidence: []self.EvidenceInput{ev}, Edges: edges,
		}
	}

	// 1. Exact duplicate (ID, Revision) with identical body deduplicates cleanly.
	if _, err := self.BuildKnowledge(ctx, mkInput([]self.ClaimRecord{{Claim: base}, {Claim: base}})); err != nil {
		t.Fatalf("identical duplicate record failed: %v", err)
	}

	// 2. Duplicate (ID, Revision) with changed body -> DiagConflict.
	changed := base.Clone()
	changed.TypedValue = makeBuildVal(t, "//t", "r1", false)
	_, err := self.BuildKnowledge(ctx, mkInput([]self.ClaimRecord{{Claim: base}, {Claim: changed}}))
	var se *self.SuiError
	if !errors.As(err, &se) || se.Code != self.DiagConflict {
		t.Fatalf("expected DiagConflict for duplicate ID changed body, got %v", err)
	}

	// 3. Missing predecessor (gap in supersedes chain) -> DiagIncompleteHistory.
	missingPred := self.Ref{ID: "c1", Revision: "0", Digest: self.DigestBytes([]byte("missing")), ScopeRef: scope}
	orphan := base.Clone()
	orphan.Revision = "2"
	orphan.Supersedes = &missingPred
	_, err = self.BuildKnowledge(ctx, mkInput([]self.ClaimRecord{{Claim: orphan}}))
	if !errors.As(err, &se) || se.Code != self.DiagIncompleteHistory {
		t.Fatalf("expected DiagIncompleteHistory for missing predecessor, got %v", err)
	}

	// 4. Correction fork (2a and 2b both supersede 1) -> DiagConflict.
	r2a := base.Clone()
	r2a.Revision = "2a"
	r2a.Supersedes = &baseRef
	r2b := base.Clone()
	r2b.Revision = "2b"
	r2b.TypedValue = makeBuildVal(t, "//t", "r2b", false)
	r2b.Supersedes = &baseRef
	_, err = self.BuildKnowledge(ctx, mkInput([]self.ClaimRecord{{Claim: base}, {Claim: r2a}, {Claim: r2b}}))
	if !errors.As(err, &se) || se.Code != self.DiagConflict {
		t.Fatalf("expected DiagConflict for correction fork, got %v", err)
	}

	// 5. Unlinked multi-root fork for same Claim.ID -> DiagConflict.
	r2Unlinked := base.Clone()
	r2Unlinked.Revision = "2"
	r2Unlinked.TypedValue = makeBuildVal(t, "//t", "r2", false)
	_, err = self.BuildKnowledge(ctx, mkInput([]self.ClaimRecord{{Claim: base}, {Claim: r2Unlinked}}))
	if !errors.As(err, &se) || se.Code != self.DiagConflict {
		t.Fatalf("expected DiagConflict for unlinked multi-root claim ID, got %v", err)
	}

	// 6. Supersedes cycle (r1 <-> r2 via explicit edge) -> DiagConflict.
	r2 := base.Clone()
	r2.Revision = "2"
	r2.Supersedes = &baseRef
	r2Ref, _ := self.ClaimRef(r2)
	_, err = self.BuildKnowledge(ctx, mkInput(
		[]self.ClaimRecord{{Claim: base}, {Claim: r2}},
		self.ClaimEdge{Kind: self.EdgeSupersedes, From: baseRef, To: r2Ref},
	))
	if !errors.As(err, &se) || se.Code != self.DiagConflict {
		t.Fatalf("expected DiagConflict for supersedes cycle, got %v", err)
	}

	// 7. DependsOn cycle (A -> B -> A) -> DiagConflict.
	a := base.Clone()
	a.ID = "cyc-a"
	aRef, _ := self.ClaimRef(a)
	b := base.Clone()
	b.ID = "cyc-b"
	b.DependsOn = []self.Ref{aRef}
	bRef, _ := self.ClaimRef(b)
	_, err = self.BuildKnowledge(ctx, mkInput(
		[]self.ClaimRecord{{Claim: a}, {Claim: b}},
		self.ClaimEdge{Kind: self.EdgeDependsOn, From: aRef, To: bRef},
	))
	if !errors.As(err, &se) || se.Code != self.DiagConflict {
		t.Fatalf("expected DiagConflict for dependsOn cycle, got %v", err)
	}

	// 8. Pinned predecessor digest mismatch -> DiagPinChanged.
	badPin := baseRef
	badPin.Digest = self.DigestBytes([]byte("tampered"))
	r2BadPin := base.Clone()
	r2BadPin.Revision = "2"
	r2BadPin.Supersedes = &badPin
	_, err = self.BuildKnowledge(ctx, mkInput([]self.ClaimRecord{{Claim: base}, {Claim: r2BadPin}}))
	if !errors.As(err, &se) || se.Code != self.DiagPinChanged {
		t.Fatalf("expected DiagPinChanged for predecessor digest mismatch, got %v", err)
	}

	// 9. Cross-subject claim -> DiagConflict.
	foreign := base.Clone()
	foreign.Subject = claimTestSubject("ada-02")
	_, err = self.BuildKnowledge(ctx, mkInput([]self.ClaimRecord{{Claim: foreign}}))
	if !errors.As(err, &se) || se.Code != self.DiagConflict {
		t.Fatalf("expected DiagConflict for cross-subject claim, got %v", err)
	}
}

// C06: Clock expiry across ReviewAfter, overtaken pinned inputs during
// revalidation, selective config-dimension invalidation, and complete absence
// of revoked claims/evidence from current and historical readings without
// leaking existence.
func TestC06_ExpiryOvertakenPinsConfigDimensionsAndRevocationInvisibility(t *testing.T) {
	ctx := context.Background()
	now := claimTestTime()
	subj := claimTestSubject("ada-01")
	scope := "part-alpha"
	cfgA := self.ConfigRef{ID: "cfg-a", Revision: "1", Digest: self.DigestBytes([]byte("cfg-a"))}
	cfgB := self.ConfigRef{ID: "cfg-b", Revision: "2", Digest: self.DigestBytes([]byte("cfg-b"))}
	method := claimTestMethod(scope, "eval-v1")

	expSoon := now.Add(10 * time.Minute)
	expLate := now.Add(24 * time.Hour)

	evSkill := makeEvidence(scope, "ev-skill", "1", self.OriginObserved, method, now)
	evBuild := makeEvidence(scope, "ev-build", "1", self.OriginObserved, method, now)
	evPref := makeEvidence(scope, "ev-pref", "1", self.OriginReported, nil, now)

	skill := self.Claim{
		Schema: self.SchemaVersion, ID: "c-skill", Revision: "1", Subject: subj,
		Predicate: self.PredicateSkillDemonstrated, TypedValue: makeSkillVal(t, "s1", true, "model-a"),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, ReviewAfter: &expSoon, MethodRef: method, Supporting: []self.Ref{evSkill.Ref()},
		Contrary: []self.Ref{}, DependsOn: []self.Ref{}, Coverage: self.CoverageComplete,
	}
	skillRef, _ := self.ClaimRef(skill)

	depOnSkill := self.Claim{
		Schema: self.SchemaVersion, ID: "c-dep", Revision: "1", Subject: subj,
		Predicate: self.PredicateStrategyLimited, TypedValue: makeStrategyVal(t, "st1", "lim"),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, ReviewAfter: &expLate, MethodRef: method, Supporting: []self.Ref{},
		Contrary: []self.Ref{}, DependsOn: []self.Ref{skillRef}, Coverage: self.CoverageComplete,
	}
	depRef, _ := self.ClaimRef(depOnSkill)

	build := self.Claim{
		Schema: self.SchemaVersion, ID: "c-build", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//ada/self", "r1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, ReviewAfter: &expLate, MethodRef: method, Supporting: []self.Ref{evBuild.Ref()},
		Contrary: []self.Ref{}, DependsOn: []self.Ref{}, Coverage: self.CoverageComplete,
	}
	buildRef, _ := self.ClaimRef(build)

	pref := self.Claim{
		Schema: self.SchemaVersion, ID: "c-pref", Revision: "1", Subject: subj,
		Predicate: self.PredicatePreferenceDeclared, TypedValue: makePrefVal(t, scope, "style", "concise"),
		ScopeRef: scope, Origin: self.OriginReported, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, Supporting: []self.Ref{evPref.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	prefRef, _ := self.ClaimRef(pref)

	dimsA := map[string]string{"modelProfile": "model-a", "policyProfile": "pol-1", "toolProfile": "tool-1", "environment": "linux"}
	inA := self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfgA, ConfigDimensions: dimsA, AsOf: now,
		Records: []self.ClaimRecord{
			{Claim: skill, PolicyRevision: "pol-1", ConfigDimensions: dimsA},
			{Claim: depOnSkill, PolicyRevision: "pol-1", ConfigDimensions: dimsA},
			{Claim: build, PolicyRevision: "pol-1", ConfigDimensions: dimsA},
			{Claim: pref, PolicyRevision: "pol-1", ConfigDimensions: dimsA},
		},
		Evidence: []self.EvidenceInput{evSkill, evBuild, evPref},
	}
	resA, err := self.BuildKnowledge(ctx, inA)
	if err != nil {
		t.Fatalf("BuildKnowledge A: %v", err)
	}

	// 1. Advance clock across expSoon while work in flight: immediate suppression
	// marks c-skill & c-dep stale, preserving c-build & c-pref fresh.
	supExp, err := self.SuppressAffected(ctx, self.SuppressionRequest{
		Facet: resA.Facet,
		AsOf:  now.Add(15 * time.Minute),
	})
	if err != nil {
		t.Fatalf("SuppressAffected expiry: %v", err)
	}
	cSkillSup, _ := supExp.Facet.Lookup(skillRef)
	cDepSup, _ := supExp.Facet.Lookup(depRef)
	cBuildSup, _ := supExp.Facet.Lookup(buildRef)
	cPrefSup, _ := supExp.Facet.Lookup(prefRef)
	if cSkillSup.Currency != self.CurrencyStale || cDepSup.Currency != self.CurrencyStale {
		t.Fatalf("expected skill & dep stale after expiry, got skill=%s dep=%s", cSkillSup.Currency, cDepSup.Currency)
	}
	if !self.ClaimUsable(cBuildSup) || !self.ClaimUsable(cPrefSup) {
		t.Fatalf("unrelated non-expired claims falsely suppressed: build=%+v pref=%+v", cBuildSup, cPrefSup)
	}

	// 2. Overtaken pinned inputs: capture pins before parent correction, then
	// land correction skill-v2 superseding skill-v1 -> RevalidateAffected rejects
	// stale pins with DiagPinChanged.
	pins, err := self.CaptureRevalidationPins(inA)
	if err != nil {
		t.Fatalf("CaptureRevalidationPins: %v", err)
	}
	skillV2 := skill.Clone()
	skillV2.Revision = "2"
	skillV2.Supersedes = &skillRef
	skillV2.ReviewAfter = &expLate
	inCorrected := inA
	inCorrected.AsOf = now.Add(5 * time.Minute)
	inCorrected.Records = append(append([]self.ClaimRecord{}, inA.Records...), self.ClaimRecord{
		Claim: skillV2, PolicyRevision: "pol-1", ConfigDimensions: dimsA,
	})
	_, err = self.RevalidateAffected(ctx, self.RevalidationRequest{
		Previous:      resA.Facet,
		PreviousInput: &inA,
		Pins:          &pins,
		NextInput:     inCorrected,
	})
	var se *self.SuiError
	if !errors.As(err, &se) || se.Code != self.DiagPinChanged {
		t.Fatalf("expected DiagPinChanged for overtaken parent correction, got %v", err)
	}

	// 3. Model-only config dimension change invalidates model-sensitive skill/strategy
	// while keeping tool/env-only build.observed and preference.declared fresh & reused.
	dimsModelSwap := map[string]string{"modelProfile": "model-b", "policyProfile": "pol-1", "toolProfile": "tool-1", "environment": "linux"}
	inModelSwap := inA
	inModelSwap.ConfigRef = cfgB
	inModelSwap.ConfigDimensions = dimsModelSwap
	inModelSwap.AsOf = now.Add(2 * time.Minute)
	revalSwap, err := self.RevalidateAffected(ctx, self.RevalidationRequest{
		Previous:            resA.Facet,
		PreviousInput:       &inA,
		NextInput:           inModelSwap,
		VerifyAgainstOracle: true,
	})
	if err != nil {
		t.Fatalf("RevalidateAffected model swap: %v", err)
	}
	gotSkillSwap, _ := revalSwap.Facet.Lookup(skillRef)
	gotBuildSwap, _ := revalSwap.Facet.Lookup(buildRef)
	gotPrefSwap, _ := revalSwap.Facet.Lookup(prefRef)
	if gotSkillSwap.Currency != self.CurrencyStale {
		t.Fatalf("expected skill stale on modelProfile swap, got %s", gotSkillSwap.Currency)
	}
	if gotBuildSwap.Currency != self.CurrencyCurrent || gotPrefSwap.Currency != self.CurrencyCurrent {
		t.Fatalf("expected build & preference unaffected by model swap, got build=%s pref=%s", gotBuildSwap.Currency, gotPrefSwap.Currency)
	}

	// 4. Revocation zero-existence-leakage oracle test:
	// World 1 (has revoked secret evidence/claim/dependent + mixed claim) vs
	// World 2 (secret items never existed) MUST produce identical canonical JSON & digests!
	evSecret := makeEvidence(scope, "ev-secret", "1", self.OriginObserved, method, now, func(e *self.EvidenceInput) {
		e.Evidence.LabelRefs = []string{"classified-alpha"}
	})
	evOK := makeEvidence(scope, "ev-public", "1", self.OriginObserved, method, now)

	cSecret := self.Claim{
		Schema: self.SchemaVersion, ID: "c-secret", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//secret", "r1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evSecret.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	cSecretRef, _ := self.ClaimRef(cSecret)

	cSecretDep := self.Claim{
		Schema: self.SchemaVersion, ID: "c-secret-dep", Revision: "1", Subject: subj,
		Predicate: self.PredicateStrategyLimited, TypedValue: makeStrategyVal(t, "secret-strat", "lim"),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{cSecretRef},
		Coverage: self.CoverageComplete,
	}

	cMixedWorld1 := self.Claim{
		Schema: self.SchemaVersion, ID: "c-mixed", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//shared", "r1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evSecret.Ref(), evOK.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	cMixedWorld2 := cMixedWorld1.Clone()
	cMixedWorld2.Supporting = []self.Ref{evOK.Ref()}
	cMixedRef, _ := self.ClaimRef(cMixedWorld2)

	resWorld1, err := self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: now,
		Records: []self.ClaimRecord{
			{Claim: cSecret, LabelRefs: []string{"classified-alpha"}},
			{Claim: cSecretDep, PolicyRevision: "pol-1"},
			{Claim: cMixedWorld1},
		},
		Evidence:          []self.EvidenceInput{evSecret, evOK},
		Revocations:       self.RevocationSet{Labels: []string{"classified-alpha"}},
		InputDependencies: []string{"claims"},
	})
	if err != nil {
		t.Fatalf("BuildKnowledge World1: %v", err)
	}
	resWorld2, err := self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: now,
		Records:           []self.ClaimRecord{{Claim: cMixedWorld2}},
		Evidence:          []self.EvidenceInput{evOK},
		InputDependencies: []string{"claims"},
	})
	if err != nil {
		t.Fatalf("BuildKnowledge World2: %v", err)
	}

	eq, err := self.KnowledgeFacetsEqual(resWorld1.Facet, resWorld2.Facet, []string{"claims"})
	if err != nil || !eq {
		b1, _ := self.CanonicalJSON(resWorld1.Facet)
		b2, _ := self.CanonicalJSON(resWorld2.Facet)
		t.Fatalf("revoked data leaked into KnowledgeFacet!\nworld1=%s\nworld2=%s", b1, b2)
	}

	// ExplainClaim on revoked c-secret vs never-existed claim MUST produce identical error.
	_, errRev := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: resWorld1.Facet, Evidence: resWorld1.Evidence,
		Target: cSecretRef, Limits: self.DefaultLimits(),
	})
	_, errAbsent := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: resWorld1.Facet, Evidence: resWorld1.Evidence,
		Target: self.Ref{ID: "nonexistent", Revision: "1", Digest: self.DigestBytes([]byte("x")), ScopeRef: scope},
		Limits: self.DefaultLimits(),
	})
	if !errors.Is(errRev, self.NewNotVisibleError()) || errRev.Error() != errAbsent.Error() {
		t.Fatalf("revoked vs absent ExplainClaim diverged: rev=%v absent=%v", errRev, errAbsent)
	}
	// ExplainClaim on c-mixed in World 1 must match World 2 identically (zero ev-secret leak).
	treeW1, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: resWorld1.Facet, Evidence: resWorld1.Evidence,
		Target: cMixedRef, Limits: self.DefaultLimits(),
	})
	if err != nil {
		t.Fatalf("ExplainClaim mixed W1: %v", err)
	}
	treeW2, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: resWorld2.Facet, Evidence: resWorld2.Evidence,
		Target: cMixedRef, Limits: self.DefaultLimits(),
	})
	if err != nil {
		t.Fatalf("ExplainClaim mixed W2: %v", err)
	}
	tb1, _ := self.CanonicalJSON(treeW1)
	tb2, _ := self.CanonicalJSON(treeW2)
	if !bytes.Equal(tb1, tb2) {
		t.Fatalf("revoked evidence leaked in ExplainClaim:\nw1=%s\nw2=%s", tb1, tb2)
	}

	// Revoking a predecessor R1 in a linear supersedes chain R1 <- R2 scrubs R2.Supersedes cleanly.
	r1 := cSecret.Clone()
	r1.ID = "c-chain"
	r1Ref, _ := self.ClaimRef(r1)
	r2 := cMixedWorld2.Clone()
	r2.ID = "c-chain"
	r2.Revision = "2"
	r2.Supersedes = &r1Ref
	resChain, err := self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: now,
		Records:     []self.ClaimRecord{{Claim: r1, LabelRefs: []string{"classified-alpha"}}, {Claim: r2}},
		Evidence:    []self.EvidenceInput{evSecret, evOK},
		Revocations: self.RevocationSet{Labels: []string{"classified-alpha"}},
	})
	if err != nil {
		t.Fatalf("BuildKnowledge chain with revoked predecessor: %v", err)
	}
	if len(resChain.Facet.Claims) != 1 || resChain.Facet.Claims[0].Revision != "2" || resChain.Facet.Claims[0].Supersedes != nil {
		t.Fatalf("revoked predecessor leaked or broke successor: %+v", resChain.Facet.Claims)
	}
}

// C09: Utterance != verification; advisory != evidence; stale receipts != verified;
// hypotheses and transitive descendants excluded from independent support;
// EdgeMotivates does NOT taint independent empirical observation; contradictory
// evidence produces disputed (never last-write-wins by arrival timestamp).
func TestC09_EpistemicPurityHypothesisExclusionAndNoLastWriteWins(t *testing.T) {
	ctx := context.Background()
	now := claimTestTime()
	subj := claimTestSubject("ada-01")
	scope := "part-alpha"
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "1", Digest: self.DigestBytes([]byte("cfg-a"))}
	method := claimTestMethod(scope, "verifier-v1")

	evUtterance := makeEvidence(scope, "ev-utterance", "1", self.OriginReported, method, now)
	evAdvisory := makeEvidence(scope, "ev-advisory", "1", self.OriginObserved, method, now, func(e *self.EvidenceInput) {
		e.Advisory = true
	})
	evStale := makeEvidence(scope, "ev-stale", "1", self.OriginObserved, method, now, func(e *self.EvidenceInput) {
		e.Stale = true
	})
	evValidEarly := makeEvidence(scope, "ev-valid-early", "1", self.OriginObserved, method, now)
	evContraryEarly := makeEvidence(scope, "ev-contrary-early", "1", self.OriginObserved, method, now.Add(1*time.Minute))
	evValidLate := makeEvidence(scope, "ev-valid-late", "1", self.OriginObserved, method, now.Add(10*time.Hour))

	// 1. Speaker report of authority on method-required predicate -> stays unknown, NEVER verified.
	cReportAuth := self.Claim{
		Schema: self.SchemaVersion, ID: "c-report-auth", Revision: "1", Subject: subj,
		Predicate: self.PredicateReviewIndependence, TypedValue: makeReviewVal(t, scope, "peer-1", true),
		ScopeRef: scope, Origin: self.OriginReported, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evUtterance.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	// 2. High-confidence advisory forecast -> NOT evidence, stays unknown.
	cAdvisory := self.Claim{
		Schema: self.SchemaVersion, ID: "c-advisory", Revision: "1", Subject: subj,
		Predicate: self.PredicateSkillDemonstrated, TypedValue: makeSkillVal(t, "forecast", true, "model-a"),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evAdvisory.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	// 3. Stale receipt -> NOT current support/verification, stays unknown.
	cStale := self.Claim{
		Schema: self.SchemaVersion, ID: "c-stale", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//stale", "r1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evStale.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	// 4. Hypothesis + transitive descendant (via dependsOn and derivedFrom) -> NEVER supported/verified.
	cHyp := self.Claim{
		Schema: self.SchemaVersion, ID: "c-hyp", Revision: "1", Subject: subj,
		Predicate: self.PredicateStrategyLimited, TypedValue: makeStrategyVal(t, "h-strat", "maybe"),
		ScopeRef: scope, Origin: self.OriginHypothesized, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	cHypRef, _ := self.ClaimRef(cHyp)
	cHypDesc := self.Claim{
		Schema: self.SchemaVersion, ID: "c-hyp-desc", Revision: "1", Subject: subj,
		Predicate: self.PredicateStrategyLimited, TypedValue: makeStrategyVal(t, "h-desc", "derived-from-h"),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evValidEarly.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{cHypRef},
		Coverage: self.CoverageComplete,
	}
	cHypDescRef, _ := self.ClaimRef(cHypDesc)
	cHypGrandchild := self.Claim{
		Schema: self.SchemaVersion, ID: "c-hyp-grand", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//from-hyp", "r1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evValidEarly.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	cHypGrandRef, _ := self.ClaimRef(cHypGrandchild)

	// 5. Independently observed claim MOTIVATED by cHyp via EdgeMotivates -> NOT tainted!
	cMotivated := self.Claim{
		Schema: self.SchemaVersion, ID: "c-motivated", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//empirical", "r1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evValidEarly.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	cMotivatedRef, _ := self.ClaimRef(cMotivated)

	// 6. Contradictory credible evidence with LATER supporting timestamp -> still DISPUTED (no last-write-wins!).
	cDisputed := self.Claim{
		Schema: self.SchemaVersion, ID: "c-disputed", Revision: "1", Subject: subj,
		Predicate: self.PredicateStrategyLimited, TypedValue: makeStrategyVal(t, "disp-strat", "contested"),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evValidLate.Ref()}, Contrary: []self.Ref{evContraryEarly.Ref()},
		DependsOn: []self.Ref{}, Coverage: self.CoverageComplete,
	}

	// 7. Credible EdgeContradicts between two observed claims -> BOTH disputed (no last-write-wins!).
	cContraA := self.Claim{
		Schema: self.SchemaVersion, ID: "c-contra-a", Revision: "1", Subject: subj,
		Predicate: self.PredicateReviewIndependence, TypedValue: makeReviewVal(t, scope, "peer-a", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evValidEarly.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	cContraARef, _ := self.ClaimRef(cContraA)
	cContraB := self.Claim{
		Schema: self.SchemaVersion, ID: "c-contra-b", Revision: "1", Subject: subj,
		Predicate: self.PredicateReviewIndependence, TypedValue: makeReviewVal(t, scope, "peer-a", false),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now.Add(time.Hour), MethodRef: method, Supporting: []self.Ref{evValidLate.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	cContraBRef, _ := self.ClaimRef(cContraB)

	res, err := self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now.Add(11 * time.Hour),
		Records: []self.ClaimRecord{
			{Claim: cReportAuth},
			{Claim: cAdvisory},
			{Claim: cStale},
			{Claim: cHyp},
			{Claim: cHypDesc, PolicyRevision: "pol-1"},
			{Claim: cHypGrandchild},
			{Claim: cMotivated},
			{Claim: cDisputed},
			{Claim: cContraA},
			{Claim: cContraB},
		},
		Evidence: []self.EvidenceInput{evUtterance, evAdvisory, evStale, evValidEarly, evContraryEarly, evValidLate},
		Edges: []self.ClaimEdge{
			{Kind: self.EdgeDerivedFrom, From: cHypGrandRef, To: cHypDescRef},
			{Kind: self.EdgeMotivates, From: cHypRef, To: cMotivatedRef},
			{Kind: self.EdgeContradicts, From: cContraBRef, To: cContraARef},
		},
	})
	if err != nil {
		t.Fatalf("BuildKnowledge C09: %v", err)
	}

	mustFind := func(id string) self.Claim {
		cs := res.Facet.LookupByID(id)
		if len(cs) != 1 {
			t.Fatalf("expected 1 claim for %s, got %d", id, len(cs))
		}
		return cs[0]
	}

	for _, id := range []string{"c-report-auth", "c-advisory", "c-stale", "c-hyp", "c-hyp-desc", "c-hyp-grand"} {
		c := mustFind(id)
		if c.Finding != self.FindingUnknown || self.ClaimUsable(c) {
			t.Fatalf("C09 violation: %s became finding=%s usable=%v", id, c.Finding, self.ClaimUsable(c))
		}
	}

	// EdgeMotivates from hypothesis MUST NOT taint independent empirical observation.
	mot := mustFind("c-motivated")
	if mot.Finding != self.FindingVerified || !self.ClaimUsable(mot) {
		t.Fatalf("EdgeMotivates falsely tainted empirical claim: %+v", mot)
	}

	// Contradictory evidence & EdgeContradicts MUST yield disputed (never last-write-wins).
	for _, id := range []string{"c-disputed", "c-contra-a", "c-contra-b"} {
		c := mustFind(id)
		if c.Finding != self.FindingDisputed || self.ClaimUsable(c) {
			t.Fatalf("C09 violation: %s should be disputed/unusable, got finding=%s usable=%v", id, c.Finding, self.ClaimUsable(c))
		}
	}

	// Fari 5 transition oracle rejects in-place verification of reported/hypothesized claims.
	td, err := self.EvaluateClaimTransition(self.ClaimTransitionRequest{
		CurrentOrigin:     self.OriginReported,
		CurrentFinding:    self.FindingSupported,
		CurrentCurrency:   self.CurrencyCurrent,
		Trigger:           "independent_evidence",
		HasNamedMethod:    true,
		MethodIndependent: true,
	})
	if err != nil || td.Allowed {
		t.Fatalf("expected reported in-place verification denied, got td=%+v err=%v", td, err)
	}
}

func TestPredicateRegistryAndStrictTypedValues(t *testing.T) {
	ctx := context.Background()
	now := claimTestTime()
	subj := claimTestSubject("ada-01")
	scope := "part-alpha"
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "1", Digest: self.DigestBytes([]byte("cfg-a"))}

	reg := self.NewDefaultPredicateRegistry()
	if len(reg.List()) < 5 {
		t.Fatalf("expected >= 5 built-in v1 predicates, got %d", len(reg.List()))
	}
	for _, name := range []string{
		self.PredicateReviewIndependence,
		self.PredicateSkillDemonstrated,
		self.PredicatePreferenceDeclared,
		self.PredicateStrategyLimited,
		self.PredicateBuildObserved,
	} {
		if _, ok := reg.Lookup(name, 1); !ok {
			t.Fatalf("missing built-in predicate %s v1", name)
		}
	}

	// Reject unknown predicate.
	badPred := self.Claim{
		Schema: self.SchemaVersion, ID: "c-bad-pred", Revision: "1", Subject: subj,
		Predicate: "unknown.predicate", TypedValue: json.RawMessage(`{"x":1}`),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	_, err := self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records: []self.ClaimRecord{{Claim: badPred}}, Registry: reg,
	})
	var se *self.SuiError
	if !errors.As(err, &se) || se.Code != self.DiagIncompatible {
		t.Fatalf("expected DiagIncompatible for unknown predicate, got %v", err)
	}

	// Reject unknown JSON field in strict typedValue.
	badVal := badPred.Clone()
	badVal.Predicate = self.PredicateBuildObserved
	badVal.TypedValue = json.RawMessage(`{"target":"//a","revision":"1","passed":true,"toolchain":"go","environment":"linux","artifactDigest":"` + string(self.DigestBytes([]byte("a"))) + `","extraField":true}`)
	_, err = self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records: []self.ClaimRecord{{Claim: badVal}}, Registry: reg,
	})
	if !errors.As(err, &se) || se.Code != self.DiagIncompatible {
		t.Fatalf("expected DiagIncompatible for unknown typedValue field, got %v", err)
	}

	// Reject registering hypothesized as an admitted independent evidence origin.
	err = reg.Register(self.PredicateSpec{
		Name:            "custom.bad",
		Version:         1,
		AdmittedOrigins: []self.ProvenanceOrigin{self.OriginHypothesized},
		ValidateValue:   func(raw json.RawMessage) ([]byte, error) { return raw, nil },
	})
	if !errors.As(err, &se) || se.Code != self.DiagConflict {
		t.Fatalf("expected DiagConflict registering hypothesized origin, got %v", err)
	}
}

type faultyDepReader struct {
	affectedFn func(ctx context.Context, subject self.Subject, rootRefs []self.Ref, maxDepth int) ([]self.Ref, error)
	edgesFn    func(ctx context.Context, subject self.Subject, claimRef self.Ref) ([]self.ClaimEdge, error)
}

func (f faultyDepReader) AffectedBy(ctx context.Context, subject self.Subject, rootRefs []self.Ref, maxDepth int) ([]self.Ref, error) {
	return f.affectedFn(ctx, subject, rootRefs, maxDepth)
}

func (f faultyDepReader) EdgesFor(ctx context.Context, subject self.Subject, claimRef self.Ref) ([]self.ClaimEdge, error) {
	return f.edgesFn(ctx, subject, claimRef)
}

func TestInconsistentDependencyReaderTriggersFullRebuildFallback(t *testing.T) {
	ctx := context.Background()
	now := claimTestTime()
	subj := claimTestSubject("ada-01")
	scope := "part-alpha"
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "1", Digest: self.DigestBytes([]byte("cfg-a"))}
	method := claimTestMethod(scope, "m1")
	ev1 := makeEvidence(scope, "ev-1", "1", self.OriginObserved, method, now)
	evCounter := makeEvidence(scope, "ev-c", "1", self.OriginObserved, method, now.Add(time.Minute), func(e *self.EvidenceInput) {
		e.RejectsClaim = true
	})

	p1 := self.Claim{
		Schema: self.SchemaVersion, ID: "p1", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//a", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{ev1.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	p1Ref, _ := self.ClaimRef(p1)
	d1 := self.Claim{
		Schema: self.SchemaVersion, ID: "d1", Revision: "1", Subject: subj,
		Predicate: self.PredicateStrategyLimited, TypedValue: makeStrategyVal(t, "s", "l"),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{p1Ref},
		Coverage: self.CoverageComplete,
	}
	d1Ref, _ := self.ClaimRef(d1)

	in1 := self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records:  []self.ClaimRecord{{Claim: p1}, {Claim: d1, PolicyRevision: "pol-1"}},
		Evidence: []self.EvidenceInput{ev1},
	}
	res1, err := self.BuildKnowledge(ctx, in1)
	if err != nil {
		t.Fatal(err)
	}
	p1Bad := p1.Clone()
	p1Bad.Contrary = []self.Ref{evCounter.Ref()}
	in2 := self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now.Add(2 * time.Minute),
		Records:  []self.ClaimRecord{{Claim: p1Bad}, {Claim: d1, PolicyRevision: "pol-1"}},
		Evidence: []self.EvidenceInput{ev1, evCounter},
	}
	oracle, err := self.BuildKnowledgeFacet(ctx, in2)
	if err != nil {
		t.Fatal(err)
	}

	faults := []struct {
		name string
		rdr  self.ClaimDependencyReader
	}{
		{
			name: "omits_dependent",
			rdr: faultyDepReader{
				affectedFn: func(context.Context, self.Subject, []self.Ref, int) ([]self.Ref, error) {
					return []self.Ref{p1Ref}, nil
				},
				edgesFn: func(context.Context, self.Subject, self.Ref) ([]self.ClaimEdge, error) { return nil, nil },
			},
		},
		{
			name: "inverted_order",
			rdr: faultyDepReader{
				affectedFn: func(context.Context, self.Subject, []self.Ref, int) ([]self.Ref, error) {
					return []self.Ref{d1Ref, p1Ref}, nil
				},
				edgesFn: func(context.Context, self.Subject, self.Ref) ([]self.ClaimEdge, error) {
					e, _ := self.NewClaimEdge(self.EdgeDependsOn, d1Ref, p1Ref)
					return []self.ClaimEdge{e}, nil
				},
			},
		},
		{
			name: "reader_error",
			rdr: faultyDepReader{
				affectedFn: func(context.Context, self.Subject, []self.Ref, int) ([]self.Ref, error) {
					return nil, errors.New("corrupt index")
				},
				edgesFn: func(context.Context, self.Subject, self.Ref) ([]self.ClaimEdge, error) { return nil, nil },
			},
		},
	}

	for _, tc := range faults {
		t.Run(tc.name, func(t *testing.T) {
			out, err := self.RevalidateAffected(ctx, self.RevalidationRequest{
				Previous:         res1.Facet,
				PreviousInput:    &in1,
				NextInput:        in2,
				DependencyReader: tc.rdr,
			})
			if err != nil {
				t.Fatalf("RevalidateAffected(%s): %v", tc.name, err)
			}
			if !out.IndexFallbackFullRebuild || out.FallbackReason == "" {
				t.Fatalf("expected full rebuild fallback for %s, got %+v", tc.name, out)
			}
			eq, err := self.KnowledgeFacetsEqual(out.Facet, oracle, nil)
			if err != nil || !eq {
				t.Fatalf("fallback result diverged from oracle: eq=%v err=%v", eq, err)
			}
		})
	}
}

func TestExplainClaimBoundsAndScopeIsolation(t *testing.T) {
	ctx := context.Background()
	now := claimTestTime()
	subj := claimTestSubject("ada-01")
	scope := "part-alpha"
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "1", Digest: self.DigestBytes([]byte("cfg-a"))}
	method := claimTestMethod(scope, "m1")
	ev := makeEvidence(scope, "ev-root", "1", self.OriginObserved, method, now)

	// Build a 4-hop chain c0 <- c1 <- c2 <- c3.
	var recs []self.ClaimRecord
	var prevRef *self.Ref
	var refs []self.Ref
	for i := 0; i < 4; i++ {
		c := self.Claim{
			Schema: self.SchemaVersion, ID: "c-" + string(rune('a'+i)), Revision: "1", Subject: subj,
			Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//chain", string(rune('1'+i)), true),
			ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
			ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
			Coverage: self.CoverageComplete,
		}
		if i == 0 {
			c.Origin = self.OriginObserved
			c.Supporting = []self.Ref{ev.Ref()}
		} else {
			c.DependsOn = []self.Ref{*prevRef}
		}
		r, err := self.ClaimRef(c)
		if err != nil {
			t.Fatal(err)
		}
		cp := r
		prevRef = &cp
		refs = append(refs, r)
		recs = append(recs, self.ClaimRecord{Claim: c, PolicyRevision: "pol-1"})
	}
	res, err := self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records: recs, Evidence: []self.EvidenceInput{ev},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Depth limit 1 truncates cleanly at depth 1.
	lim := self.DefaultLimits()
	lim.MaxDepth = 1
	tree, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: res.Facet, Evidence: res.Evidence,
		Target: refs[3], Limits: lim,
	})
	if err != nil {
		t.Fatalf("ExplainClaim(maxDepth=1): %v", err)
	}
	if len(tree.Children) != 1 || !tree.Children[0].Truncated || len(tree.Children[0].Children) != 0 {
		t.Fatalf("expected truncation at depth 1, got %+v", tree)
	}

	// Cross-subject request returns uniform NewNotVisibleError.
	_, err = self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: claimTestSubject("ada-02"), ScopeRef: scope, Facet: res.Facet, Evidence: res.Evidence,
		Target: refs[3], Limits: self.DefaultLimits(),
	})
	if !errors.Is(err, self.NewNotVisibleError()) {
		t.Fatalf("expected NewNotVisibleError for cross-subject explain, got %v", err)
	}
}

func TestKnowledgeReducerDeterministicAndS1aEnvelope(t *testing.T) {
	ctx := context.Background()
	now := claimTestTime()
	subj := claimTestSubject("ada-01")
	scope := "part-alpha"
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "1", Digest: self.DigestBytes([]byte("cfg-a"))}
	method := claimTestMethod(scope, "m1")
	ev := makeEvidence(scope, "ev-1", "1", self.OriginObserved, method, now)

	c1 := self.Claim{
		Schema: self.SchemaVersion, ID: "c-1", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//ada/self", "r1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{ev.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	recItem := self.KnowledgeSnapshotRecord{Claim: &self.ClaimRecord{Claim: c1}}
	evItem := self.KnowledgeSnapshotRecord{Evidence: &ev}

	bodyRec, err := self.CanonicalJSON(recItem)
	if err != nil {
		t.Fatal(err)
	}
	bodyEv, err := self.CanonicalJSON(evItem)
	if err != nil {
		t.Fatal(err)
	}
	// Wrap one item in S1a ProjectionBuilder canonical envelope format to verify seamless integration.
	envRec, err := self.CanonicalJSON(struct {
		SourceID   string          `json:"sourceId"`
		RecordKey  string          `json:"recordKey"`
		LogicalID  string          `json:"logicalId"`
		Version    self.Uint64Str  `json:"version"`
		BodyDigest self.Digest     `json:"bodyDigest"`
		Body       json.RawMessage `json:"body"`
	}{
		SourceID: "claims", RecordKey: "k-c1", LogicalID: "k-c1", Version: 1,
		BodyDigest: self.DigestBytes(bodyRec), Body: bodyRec,
	})
	if err != nil {
		t.Fatal(err)
	}

	cut := self.Cut{
		Subject: subj, Partition: scope, ApprovedManifestDigest: self.DigestBytes([]byte("manifest")),
		MemoryPin: "mem-1", PolicyRevision: "pol-1", DisclosureRevision: "disc-1",
		ConfigRef: cfg, AsOf: now, RevocationWatermark: "rev-0",
		SourcePins: []self.SourcePin{{
			SourceID: "claims", Placement: "local", Lineage: "lin-1", Role: self.RolePrimary,
			Schema: "claims/v1", Boundary: "seq:2", Revision: "r1",
			Digest: self.DigestBytes([]byte("pin")), Required: true, Coverage: self.CoverageComplete,
		}},
	}

	reducer := self.NewKnowledgeReducer(nil, "claims")
	p1, err := reducer.Reduce(ctx, cut, map[string][]json.RawMessage{
		"claims": {envRec, bodyEv},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("Reduce order 1: %v", err)
	}
	// Shuffled order must produce byte-for-byte identical CanonicalJSON and LogicalDigest.
	p2, err := reducer.Reduce(ctx, cut, map[string][]json.RawMessage{
		"claims": {bodyEv, envRec},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("Reduce order 2: %v", err)
	}
	if p1.LogicalDigest != p2.LogicalDigest || !bytes.Equal(p1.CanonicalJSON, p2.CanonicalJSON) {
		t.Fatalf("KnowledgeReducer not order-invariant:\np1=%s\np2=%s", p1.CanonicalJSON, p2.CanonicalJSON)
	}
	var kf self.KnowledgeFacet
	if err := json.Unmarshal(p1.CanonicalJSON, &kf); err != nil {
		t.Fatalf("unmarshal reduced KnowledgeFacet: %v", err)
	}
	if len(kf.Claims) != 1 || kf.Claims[0].Finding != self.FindingVerified {
		t.Fatalf("unexpected reduced claim: %+v", kf.Claims)
	}
}

func TestAdversarialOrderingAndPinningEdgeCases(t *testing.T) {
	ctx := context.Background()
	now := claimTestTime()
	subj := claimTestSubject("ada-01")
	scope := "part-alpha"
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "1", Digest: self.DigestBytes([]byte("cfg-a"))}
	method := claimTestMethod(scope, "m1")
	ev := makeEvidence(scope, "ev-ok", "1", self.OriginObserved, method, now)

	// 1. Alphabetically earlier claim citing later claim in Supporting & Contrary:
	// "a-supported-by-z" cites "z-verified" in Supporting -> must become verified.
	// "a-tainted-by-z" cites "z-hyp" in Supporting -> must stay unknown (hypothesis excluded).
	// "a-disputed-by-z" cites "z-verified" in Contrary -> must become disputed.
	zVerified := self.Claim{
		Schema: self.SchemaVersion, ID: "z-verified", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//zv", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{ev.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	zVerRef, _ := self.ClaimRef(zVerified)

	zHyp := self.Claim{
		Schema: self.SchemaVersion, ID: "z-hyp", Revision: "1", Subject: subj,
		Predicate: self.PredicateStrategyLimited, TypedValue: makeStrategyVal(t, "zh", "maybe"),
		ScopeRef: scope, Origin: self.OriginHypothesized, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	zHypRef, _ := self.ClaimRef(zHyp)

	aSupByZ := self.Claim{
		Schema: self.SchemaVersion, ID: "a-supported-by-z", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//as", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{zVerRef}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	aTaintedByZ := self.Claim{
		Schema: self.SchemaVersion, ID: "a-tainted-by-z", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//at", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{zHypRef, ev.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	aDisputedByZ := self.Claim{
		Schema: self.SchemaVersion, ID: "a-disputed-by-z", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//ad", "1", false),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{ev.Ref()}, Contrary: []self.Ref{zVerRef}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}

	res, err := self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records: []self.ClaimRecord{
			{Claim: aSupByZ}, {Claim: aTaintedByZ}, {Claim: aDisputedByZ}, {Claim: zVerified}, {Claim: zHyp},
		},
		Evidence: []self.EvidenceInput{ev},
	})
	if err != nil {
		t.Fatalf("BuildKnowledge adversarial ordering: %v", err)
	}
	if got := res.Facet.LookupByID("a-supported-by-z")[0]; got.Finding != self.FindingVerified {
		t.Fatalf("expected a-supported-by-z verified, got %+v", got)
	}
	if got := res.Facet.LookupByID("a-tainted-by-z")[0]; got.Finding != self.FindingUnknown || self.ClaimUsable(got) {
		t.Fatalf("expected a-tainted-by-z tainted unknown/unusable, got %+v", got)
	}
	if got := res.Facet.LookupByID("a-disputed-by-z")[0]; got.Finding != self.FindingDisputed || self.ClaimUsable(got) {
		t.Fatalf("expected a-disputed-by-z disputed/unusable, got %+v", got)
	}

	// 2. Circular claim-to-claim Supporting (A cites B, B cites A) -> DiagConflict.
	circA := zVerified.Clone()
	circA.ID = "circ-a"
	circA.Supporting = []self.Ref{}
	circARef, _ := self.ClaimRef(circA)
	circB := zVerified.Clone()
	circB.ID = "circ-b"
	circB.Supporting = []self.Ref{circARef}
	circBRef, _ := self.ClaimRef(circB)
	circA.Supporting = []self.Ref{circBRef}
	_, err = self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records: []self.ClaimRecord{{Claim: circA}, {Claim: circB}},
	})
	var se *self.SuiError
	if !errors.As(err, &se) || se.Code != self.DiagConflict {
		t.Fatalf("expected DiagConflict for circular claim-to-claim supporting, got %v", err)
	}

	// 3. Pinned shared evidence mutated during in-flight revalidation -> DiagPinChanged.
	baseIn := self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records: []self.ClaimRecord{{Claim: zVerified}}, Evidence: []self.EvidenceInput{ev},
	}
	baseRes, err := self.BuildKnowledge(ctx, baseIn)
	if err != nil {
		t.Fatal(err)
	}
	pins, err := self.CaptureRevalidationPins(baseIn)
	if err != nil {
		t.Fatal(err)
	}
	evStaleMut := ev.Clone()
	evStaleMut.Stale = true
	mutIn := baseIn
	mutIn.Evidence = []self.EvidenceInput{evStaleMut}
	_, err = self.RevalidateAffected(ctx, self.RevalidationRequest{
		Previous: baseRes.Facet, Pins: &pins, NextInput: mutIn,
	})
	if !errors.As(err, &se) || se.Code != self.DiagPinChanged {
		t.Fatalf("expected DiagPinChanged when pinned shared evidence mutated, got %v", err)
	}

	// 4. Inline counterexample detected during RevalidateAffected even when PreviousInput == nil.
	evInlineCounter := makeEvidence(scope, "ev-inline-counter", "1", self.OriginObserved, method, now.Add(time.Minute), func(e *self.EvidenceInput) {
		e.RejectsClaim = true
	})
	inlineIn := baseIn
	inlineIn.AsOf = now.Add(2 * time.Minute)
	inlineIn.Records = []self.ClaimRecord{{Claim: zVerified, ContraryEvidence: []self.EvidenceInput{evInlineCounter}}}
	revalInline, err := self.RevalidateAffected(ctx, self.RevalidationRequest{
		Previous: baseRes.Facet, NextInput: inlineIn, VerifyAgainstOracle: true,
	})
	if err != nil {
		t.Fatalf("RevalidateAffected inline counterexample: %v", err)
	}
	if got := revalInline.Facet.LookupByID("z-verified")[0]; got.Finding != self.FindingRefuted || self.ClaimUsable(got) {
		t.Fatalf("expected z-verified refuted on inline counterexample with nil PreviousInput, got %+v", got)
	}
}

// C06 rework test 1: A->B->C->D chain revoked at A with MaxDepth=1 must NOT
// truncate safety closure to explanation depth; all of A,B,C,D are removed and
// output matches absent-world KnowledgeFacet and ExplainClaim byte-for-byte.
func TestC06_SuppressDepth1ChainRevocationMatchesAbsentWorld(t *testing.T) {
	ctx := context.Background()
	now := claimTestTime()
	subj := claimTestSubject("ada-01")
	scope := "part-alpha"
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "1", Digest: self.DigestBytes([]byte("cfg-a"))}
	method := claimTestMethod(scope, "m1")

	evA := makeEvidence(scope, "ev-a", "1", self.OriginObserved, method, now)
	evU := makeEvidence(scope, "ev-u", "1", self.OriginObserved, method, now)

	cA := self.Claim{
		Schema: self.SchemaVersion, ID: "chain-a", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//a", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evA.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	refA, _ := self.ClaimRef(cA)

	cB := self.Claim{
		Schema: self.SchemaVersion, ID: "chain-b", Revision: "1", Subject: subj,
		Predicate: self.PredicateStrategyLimited, TypedValue: makeStrategyVal(t, "s-b", "lim-b"),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{refA},
		Coverage: self.CoverageComplete,
	}
	refB, _ := self.ClaimRef(cB)

	cC := self.Claim{
		Schema: self.SchemaVersion, ID: "chain-c", Revision: "1", Subject: subj,
		Predicate: self.PredicateStrategyLimited, TypedValue: makeStrategyVal(t, "s-c", "lim-c"),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{refB},
		Coverage: self.CoverageComplete,
	}
	refC, _ := self.ClaimRef(cC)

	cD := self.Claim{
		Schema: self.SchemaVersion, ID: "chain-d", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//d", "1", true),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{refC},
		Coverage: self.CoverageComplete,
	}
	refD, _ := self.ClaimRef(cD)

	cU := self.Claim{
		Schema: self.SchemaVersion, ID: "unrelated-u", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//u", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evU.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	refU, _ := self.ClaimRef(cU)

	fullRes, err := self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records: []self.ClaimRecord{
			{Claim: cA}, {Claim: cB, PolicyRevision: "pol-1"}, {Claim: cC, PolicyRevision: "pol-1"},
			{Claim: cD, PolicyRevision: "pol-1"}, {Claim: cU},
		},
		Evidence:          []self.EvidenceInput{evA, evU},
		InputDependencies: []string{"claims"},
	})
	if err != nil {
		t.Fatalf("BuildKnowledge full: %v", err)
	}
	absentRes, err := self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records:           []self.ClaimRecord{{Claim: cU}},
		Evidence:          []self.EvidenceInput{evU},
		InputDependencies: []string{"claims"},
	})
	if err != nil {
		t.Fatalf("BuildKnowledge absent: %v", err)
	}

	// Revoke A with MaxDepth=1: A, B, C, and D MUST ALL be removed completely.
	supRev, err := self.SuppressAffected(ctx, self.SuppressionRequest{
		Facet:       fullRes.Facet,
		Evidence:    fullRes.Evidence,
		ClaimLabels: fullRes.ClaimLabels,
		Revocations: self.RevocationSet{ClaimIDs: []string{"chain-a"}},
		MaxDepth:    1,
	})
	if err != nil {
		t.Fatalf("SuppressAffected depth-1 revocation: %v", err)
	}
	if len(supRev.AffectedOrder) != 0 {
		t.Fatalf("removed chain leaked into AffectedOrder: %+v", supRev.AffectedOrder)
	}
	if len(supRev.Unaffected) != 1 || !supRev.Unaffected[0].Equal(refU) {
		t.Fatalf("expected only unrelated-u unaffected, got %+v", supRev.Unaffected)
	}
	eq, err := self.KnowledgeFacetsEqual(supRev.Facet, absentRes.Facet, []string{"claims"})
	if err != nil || !eq {
		b1, _ := self.CanonicalJSON(supRev.Facet)
		b2, _ := self.CanonicalJSON(absentRes.Facet)
		t.Fatalf("depth-1 chain revocation diverged from absent world:\ngot =%s\nwant=%s", b1, b2)
	}

	// ExplainClaim on A, B, C, D must match absent nonexistent claim error identically;
	// ExplainClaim on U must match absent-world ExplainClaim(U) byte-for-byte.
	_, errAbsent := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: absentRes.Facet, Evidence: absentRes.Evidence,
		Target: self.Ref{ID: "never-existed", Revision: "1", Digest: self.DigestBytes([]byte("none")), ScopeRef: scope},
		Limits: self.DefaultLimits(),
	})
	for _, removedRef := range []self.Ref{refA, refB, refC, refD} {
		_, errGot := self.ExplainClaim(ctx, self.ExplainClaimRequest{
			Subject: subj, ScopeRef: scope, Facet: supRev.Facet, Evidence: supRev.Evidence,
			Target: removedRef, Limits: self.DefaultLimits(),
		})
		if !errors.Is(errGot, self.NewNotVisibleError()) || errGot.Error() != errAbsent.Error() {
			t.Fatalf("ExplainClaim(%s) on suppressed facet leaked existence: got=%v want=%v", removedRef.ID, errGot, errAbsent)
		}
		// Direct ExplainClaim on historical facet with Revocations must ALSO hide A, B, C, D.
		_, errHist := self.ExplainClaim(ctx, self.ExplainClaimRequest{
			Subject: subj, ScopeRef: scope, Facet: fullRes.Facet, Evidence: fullRes.Evidence,
			Revocations: self.RevocationSet{ClaimIDs: []string{"chain-a"}},
			Target:      removedRef, Limits: self.DefaultLimits(),
		})
		if !errors.Is(errHist, self.NewNotVisibleError()) || errHist.Error() != errAbsent.Error() {
			t.Fatalf("ExplainClaim(%s) on historical facet leaked existence: got=%v want=%v", removedRef.ID, errHist, errAbsent)
		}
	}
	treeGot, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: supRev.Facet, Evidence: supRev.Evidence,
		Target: refU, Limits: self.DefaultLimits(),
	})
	if err != nil {
		t.Fatalf("ExplainClaim(U) suppressed: %v", err)
	}
	treeWant, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: absentRes.Facet, Evidence: absentRes.Evidence,
		Target: refU, Limits: self.DefaultLimits(),
	})
	if err != nil {
		t.Fatalf("ExplainClaim(U) absent: %v", err)
	}
	tb1, _ := self.CanonicalJSON(treeGot)
	tb2, _ := self.CanonicalJSON(treeWant)
	if !bytes.Equal(tb1, tb2) {
		t.Fatalf("ExplainClaim(U) diverged from absent world:\ngot =%s\nwant=%s", tb1, tb2)
	}

	// Non-revocation invalidation on A with MaxDepth=1 must ALSO suppress all 4 (A, B, C, D).
	supStale, err := self.SuppressAffected(ctx, self.SuppressionRequest{
		Facet:        fullRes.Facet,
		ChangedRoots: []self.Ref{refA},
		MaxDepth:     1,
	})
	if err != nil {
		t.Fatalf("SuppressAffected depth-1 stale: %v", err)
	}
	if len(supStale.AffectedOrder) != 4 || supStale.AffectedOrder[0] != refA || supStale.AffectedOrder[3] != refD {
		t.Fatalf("expected all 4 [A,B,C,D] suppressed despite MaxDepth=1, got %+v", supStale.AffectedOrder)
	}
	for _, r := range []self.Ref{refA, refB, refC, refD} {
		c, ok := supStale.Facet.Lookup(r)
		if !ok || c.Currency != self.CurrencyStale || self.ClaimUsable(c) {
			t.Fatalf("claim %s escaped suppression under MaxDepth=1: %+v", r.ID, c)
		}
	}
}

// C06 rework test 2: Revoking sole supporting evidence E of A must compute A's
// removal BEFORE fixed-point propagation so A, B (DependsOn A), C (DependsOn B),
// and B_sup (Supporting A) are ALL removed completely, zero removed refs appear
// in AffectedOrder/Edges/DependsOn, and output matches absent-world including ExplainClaim.
func TestC06_SoleSupportRevocationCascadesAndMatchesAbsentWorld(t *testing.T) {
	ctx := context.Background()
	now := claimTestTime()
	subj := claimTestSubject("ada-01")
	scope := "part-alpha"
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "1", Digest: self.DigestBytes([]byte("cfg-a"))}
	method := claimTestMethod(scope, "m1")

	evSole := makeEvidence(scope, "ev-sole", "1", self.OriginObserved, method, now)
	evPublic := makeEvidence(scope, "ev-public", "1", self.OriginObserved, method, now)

	cA := self.Claim{
		Schema: self.SchemaVersion, ID: "sole-a", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//sole-a", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evSole.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	refA, _ := self.ClaimRef(cA)

	cB := self.Claim{
		Schema: self.SchemaVersion, ID: "dep-b", Revision: "1", Subject: subj,
		Predicate: self.PredicateStrategyLimited, TypedValue: makeStrategyVal(t, "s-b", "lim-b"),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{refA},
		Coverage: self.CoverageComplete,
	}
	refB, _ := self.ClaimRef(cB)

	cC := self.Claim{
		Schema: self.SchemaVersion, ID: "dep-c", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//dep-c", "1", true),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{refB},
		Coverage: self.CoverageComplete,
	}
	refC, _ := self.ClaimRef(cC)

	// Claim citing A solely via Supporting (claim-to-claim sole support).
	cBSup := self.Claim{
		Schema: self.SchemaVersion, ID: "sup-b", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//sup-b", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{refA}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	refBSup, _ := self.ClaimRef(cBSup)

	// Mixed claim supported by BOTH evSole and evPublic: must survive with evSole scrubbed & marked stale.
	cMixed := self.Claim{
		Schema: self.SchemaVersion, ID: "mixed-m", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//mixed", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evSole.Ref(), evPublic.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	refMixed, _ := self.ClaimRef(cMixed)

	cU := self.Claim{
		Schema: self.SchemaVersion, ID: "unrelated-u", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//u", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evPublic.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	refU, _ := self.ClaimRef(cU)

	fullIn := self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records: []self.ClaimRecord{
			{Claim: cA}, {Claim: cB, PolicyRevision: "pol-1"}, {Claim: cC, PolicyRevision: "pol-1"},
			{Claim: cBSup}, {Claim: cMixed}, {Claim: cU},
		},
		Evidence:          []self.EvidenceInput{evSole, evPublic},
		InputDependencies: []string{"claims"},
	}
	fullRes, err := self.BuildKnowledge(ctx, fullIn)
	if err != nil {
		t.Fatalf("BuildKnowledge full: %v", err)
	}

	cMixedAbsent := cMixed.Clone()
	cMixedAbsent.Supporting = []self.Ref{evPublic.Ref()}
	absentRes, err := self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records:           []self.ClaimRecord{{Claim: cMixedAbsent}, {Claim: cU}},
		Evidence:          []self.EvidenceInput{evPublic},
		InputDependencies: []string{"claims"},
	})
	if err != nil {
		t.Fatalf("BuildKnowledge absent: %v", err)
	}

	revSet := self.RevocationSet{RecordIDs: []string{"ev-sole"}}
	supRes, err := self.SuppressAffected(ctx, self.SuppressionRequest{
		Facet:       fullRes.Facet,
		Evidence:    fullRes.Evidence,
		ClaimLabels: fullRes.ClaimLabels,
		Revocations: revSet,
		MaxDepth:    1,
	})
	if err != nil {
		t.Fatalf("SuppressAffected sole-support: %v", err)
	}

	// Only mixed-m may be in AffectedOrder; NONE of sole-a, dep-b, dep-c, sup-b may appear anywhere.
	if len(supRes.AffectedOrder) != 1 || !supRes.AffectedOrder[0].Equal(refMixed) {
		t.Fatalf("expected AffectedOrder=[mixed-m] only, got %+v", supRes.AffectedOrder)
	}
	if len(supRes.Unaffected) != 1 || !supRes.Unaffected[0].Equal(refU) {
		t.Fatalf("expected Unaffected=[unrelated-u], got %+v", supRes.Unaffected)
	}
	if len(supRes.Facet.Claims) != 2 || len(supRes.Facet.Edges) != 0 {
		t.Fatalf("removed sole-support chain survived in claims/edges: claims=%d edges=%d", len(supRes.Facet.Claims), len(supRes.Facet.Edges))
	}
	gotMixed, ok := supRes.Facet.Lookup(refMixed)
	if !ok || gotMixed.Currency != self.CurrencyStale || len(gotMixed.Supporting) != 1 || !gotMixed.Supporting[0].Equal(evPublic.Ref()) {
		t.Fatalf("mixed-m not scrubbed/suppressed cleanly: %+v", gotMixed)
	}

	// After revalidation on surviving evidence, KnowledgeFacet and ExplainClaim must match absent-world byte-for-byte.
	nextIn := fullIn
	nextIn.Revocations = revSet
	revalRes, err := self.RevalidateAffected(ctx, self.RevalidationRequest{
		Previous:            supRes.Facet,
		PreviousInput:       &fullIn,
		NextInput:           nextIn,
		VerifyAgainstOracle: true,
	})
	if err != nil {
		t.Fatalf("RevalidateAffected after sole-support revocation: %v", err)
	}
	eq, err := self.KnowledgeFacetsEqual(revalRes.Facet, absentRes.Facet, []string{"claims"})
	if err != nil || !eq {
		b1, _ := self.CanonicalJSON(revalRes.Facet)
		b2, _ := self.CanonicalJSON(absentRes.Facet)
		t.Fatalf("sole-support revocation diverged from absent world:\ngot =%s\nwant=%s", b1, b2)
	}

	// ExplainClaim on historical facet with revSet AND on scrubbed facet must hide A,B,C,B_sup
	// and match absent-world ExplainClaim byte-for-byte for M and U.
	_, errNone := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: absentRes.Facet, Evidence: absentRes.Evidence,
		Target: self.Ref{ID: "missing", Revision: "1", Digest: self.DigestBytes([]byte("m")), ScopeRef: scope},
		Limits: self.DefaultLimits(),
	})
	for _, r := range []self.Ref{refA, refB, refC, refBSup} {
		for _, tc := range []struct {
			name string
			req  self.ExplainClaimRequest
		}{
			{"suppressed", self.ExplainClaimRequest{Subject: subj, ScopeRef: scope, Facet: supRes.Facet, Evidence: supRes.Evidence, Target: r, Limits: self.DefaultLimits()}},
			{"historical", self.ExplainClaimRequest{Subject: subj, ScopeRef: scope, Facet: fullRes.Facet, Evidence: fullRes.Evidence, Revocations: revSet, Target: r, Limits: self.DefaultLimits()}},
		} {
			_, e := self.ExplainClaim(ctx, tc.req)
			if !errors.Is(e, self.NewNotVisibleError()) || e.Error() != errNone.Error() {
				t.Fatalf("ExplainClaim(%s, %s) leaked existence: got=%v want=%v", tc.name, r.ID, e, errNone)
			}
		}
	}
	// Direct historical ExplainClaim on partially revoked mixed-m must run against
	// the exact same suppressed view (no usable pre-revocation verified finding),
	// while re-evaluated ExplainClaim matches absent-world byte-for-byte.
	treeHistM, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: fullRes.Facet, Evidence: fullRes.Evidence,
		Revocations: revSet, Target: refMixed, Limits: self.DefaultLimits(),
	})
	if err != nil {
		t.Fatalf("ExplainClaim historical mixed-m: %v", err)
	}
	if treeHistM.Root.Finding != self.FindingUnknown || treeHistM.Root.Currency != self.CurrencyStale || self.ClaimUsable(treeHistM.Root) {
		t.Fatalf("historical ExplainClaim(mixed-m) kept usable pre-revocation finding: %+v", treeHistM.Root)
	}
	treeSupM, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: supRes.Facet, Evidence: supRes.Evidence,
		Target: refMixed, Limits: self.DefaultLimits(),
	})
	if err != nil {
		t.Fatalf("ExplainClaim suppressed mixed-m: %v", err)
	}
	mbHist, _ := self.CanonicalJSON(treeHistM)
	mbSup, _ := self.CanonicalJSON(treeSupM)
	if !bytes.Equal(mbHist, mbSup) {
		t.Fatalf("historical ExplainClaim(mixed-m) diverged from suppressed view:\nhist=%s\nsup =%s", mbHist, mbSup)
	}
	treeRevalM, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: revalRes.Facet, Evidence: revalRes.Evidence,
		Target: refMixed, Limits: self.DefaultLimits(),
	})
	if err != nil {
		t.Fatalf("ExplainClaim revalidated mixed-m: %v", err)
	}
	treeAbsentM, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: absentRes.Facet, Evidence: absentRes.Evidence,
		Target: refMixed, Limits: self.DefaultLimits(),
	})
	if err != nil {
		t.Fatalf("ExplainClaim absent mixed-m: %v", err)
	}
	mb1, _ := self.CanonicalJSON(treeRevalM)
	mb2, _ := self.CanonicalJSON(treeAbsentM)
	if !bytes.Equal(mb1, mb2) {
		t.Fatalf("revalidated ExplainClaim(mixed-m) diverged from absent world:\ngot =%s\nwant=%s", mb1, mb2)
	}
}

// C06 rework test 3: Label-only revocation in SuppressAffected and ExplainClaim
// MUST fail closed when label metadata is missing/incomplete, and when complete
// metadata is supplied MUST remove labeled claims, labeled-evidence sole-support
// claims, and all dependents to match absent-world output including ExplainClaim.
func TestC06_LabelOnlyRevocationFailClosedAndAbsentWorldParity(t *testing.T) {
	ctx := context.Background()
	now := claimTestTime()
	subj := claimTestSubject("ada-01")
	scope := "part-alpha"
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "1", Digest: self.DigestBytes([]byte("cfg-a"))}
	method := claimTestMethod(scope, "m1")

	evSecret := makeEvidence(scope, "ev-lbl-sec", "1", self.OriginObserved, method, now, func(e *self.EvidenceInput) {
		e.Evidence.LabelRefs = []string{"top-secret"}
	})
	evPublic := makeEvidence(scope, "ev-lbl-pub", "1", self.OriginObserved, method, now)

	// Claim labeled directly ("top-secret") + dependent chain.
	cLabeled := self.Claim{
		Schema: self.SchemaVersion, ID: "lbl-claim-a", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//la", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evPublic.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	refLabeled, _ := self.ClaimRef(cLabeled)

	cLabeledDep := self.Claim{
		Schema: self.SchemaVersion, ID: "lbl-claim-b", Revision: "1", Subject: subj,
		Predicate: self.PredicateStrategyLimited, TypedValue: makeStrategyVal(t, "lb", "lim"),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{refLabeled},
		Coverage: self.CoverageComplete,
	}
	refLabeledDep, _ := self.ClaimRef(cLabeledDep)

	// Unlabeled claim whose SOLE supporting evidence carries label "top-secret" + dependent.
	cEvSec := self.Claim{
		Schema: self.SchemaVersion, ID: "evsec-x", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//ex", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evSecret.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	refEvSec, _ := self.ClaimRef(cEvSec)

	cEvSecDep := self.Claim{
		Schema: self.SchemaVersion, ID: "evsec-y", Revision: "1", Subject: subj,
		Predicate: self.PredicateStrategyLimited, TypedValue: makeStrategyVal(t, "ey", "lim"),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{refEvSec},
		Coverage: self.CoverageComplete,
	}
	refEvSecDep, _ := self.ClaimRef(cEvSecDep)

	// Unrelated public claim.
	cU := self.Claim{
		Schema: self.SchemaVersion, ID: "public-u", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//pu", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evPublic.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	refU, _ := self.ClaimRef(cU)

	fullRes, err := self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records: []self.ClaimRecord{
			{Claim: cLabeled, LabelRefs: []string{"top-secret"}},
			{Claim: cLabeledDep, PolicyRevision: "pol-1"},
			{Claim: cEvSec},
			{Claim: cEvSecDep, PolicyRevision: "pol-1"},
			{Claim: cU},
		},
		Evidence:          []self.EvidenceInput{evSecret, evPublic},
		InputDependencies: []string{"claims"},
	})
	if err != nil {
		t.Fatalf("BuildKnowledge full: %v", err)
	}
	absentRes, err := self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records:           []self.ClaimRecord{{Claim: cU}},
		Evidence:          []self.EvidenceInput{evPublic},
		InputDependencies: []string{"claims"},
	})
	if err != nil {
		t.Fatalf("BuildKnowledge absent: %v", err)
	}

	labelRev := self.RevocationSet{Labels: []string{"top-secret"}}

	// 1. Fail closed when ClaimLabels is missing on SuppressAffected.
	_, err = self.SuppressAffected(ctx, self.SuppressionRequest{
		Facet:       fullRes.Facet,
		Evidence:    fullRes.Evidence,
		Revocations: labelRev,
	})
	var se *self.SuiError
	if !errors.As(err, &se) || se.Code != self.DiagIncompleteHistory {
		t.Fatalf("expected DiagIncompleteHistory without ClaimLabels on SuppressAffected, got %v", err)
	}

	// 2. Fail closed when Evidence/EvidenceLabels metadata is missing on SuppressAffected.
	_, err = self.SuppressAffected(ctx, self.SuppressionRequest{
		Facet:       fullRes.Facet,
		ClaimLabels: fullRes.ClaimLabels,
		Revocations: labelRev,
	})
	if !errors.As(err, &se) || se.Code != self.DiagIncompleteHistory {
		t.Fatalf("expected DiagIncompleteHistory without Evidence label metadata on SuppressAffected, got %v", err)
	}

	// 2b. Fail closed when MethodRef label metadata is missing on SuppressAffected.
	_, err = self.SuppressAffected(ctx, self.SuppressionRequest{
		Facet:       fullRes.Facet,
		Evidence:    fullRes.Evidence,
		ClaimLabels: fullRes.ClaimLabels,
		Revocations: labelRev,
	})
	if !errors.As(err, &se) || se.Code != self.DiagIncompleteHistory {
		t.Fatalf("expected DiagIncompleteHistory without MethodRef label metadata on SuppressAffected, got %v", err)
	}

	// 3. Fail closed BEFORE target lookup on ExplainClaim when ClaimLabels is missing.
	_, errExpA := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: fullRes.Facet, Evidence: fullRes.Evidence,
		Revocations: labelRev, Target: refLabeled, Limits: self.DefaultLimits(),
	})
	_, errExpU := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: fullRes.Facet, Evidence: fullRes.Evidence,
		Revocations: labelRev, Target: refU, Limits: self.DefaultLimits(),
	})
	if !errors.As(errExpA, &se) || se.Code != self.DiagIncompleteHistory || errExpA.Error() != errExpU.Error() {
		t.Fatalf("ExplainClaim without label metadata did not fail closed uniformly: A=%v U=%v", errExpA, errExpU)
	}

	methodLabels := map[self.Ref][]string{*method: {}}

	// 4. With complete label metadata (ClaimLabels + Evidence + MethodRef labels),
	// SuppressAffected removes lbl-claim-a, lbl-claim-b, evsec-x, evsec-y completely
	// and matches absent-world byte-for-byte.
	supRes, err := self.SuppressAffected(ctx, self.SuppressionRequest{
		Facet:          fullRes.Facet,
		Evidence:       fullRes.Evidence,
		ClaimLabels:    fullRes.ClaimLabels,
		EvidenceLabels: methodLabels,
		Revocations:    labelRev,
		MaxDepth:       1,
	})
	if err != nil {
		t.Fatalf("SuppressAffected with complete label metadata: %v", err)
	}
	eq, err := self.KnowledgeFacetsEqual(supRes.Facet, absentRes.Facet, []string{"claims"})
	if err != nil || !eq {
		b1, _ := self.CanonicalJSON(supRes.Facet)
		b2, _ := self.CanonicalJSON(absentRes.Facet)
		t.Fatalf("label-only revocation diverged from absent world:\ngot =%s\nwant=%s", b1, b2)
	}
	if len(supRes.AffectedOrder) != 0 || len(supRes.Unaffected) != 1 || !supRes.Unaffected[0].Equal(refU) {
		t.Fatalf("unexpected queues after label-only revocation: affected=%+v unaffected=%+v", supRes.AffectedOrder, supRes.Unaffected)
	}
	if _, leaked := supRes.Evidence[evSecret.Ref()]; leaked {
		t.Fatalf("revoked labeled evidence leaked in SuppressionResult.Evidence")
	}

	// 5. ExplainClaim on historical facet with labelRev + complete metadata hides all
	// 4 removed claims and matches absent-world ExplainClaim(U) byte-for-byte.
	for _, r := range []self.Ref{refLabeled, refLabeledDep, refEvSec, refEvSecDep} {
		_, e := self.ExplainClaim(ctx, self.ExplainClaimRequest{
			Subject: subj, ScopeRef: scope, Facet: fullRes.Facet, Evidence: fullRes.Evidence,
			ClaimLabels: fullRes.ClaimLabels, EvidenceLabels: methodLabels, Revocations: labelRev,
			Target: r, Limits: self.DefaultLimits(),
		})
		if !errors.Is(e, self.NewNotVisibleError()) {
			t.Fatalf("ExplainClaim(%s) leaked labeled/dependent claim: %v", r.ID, e)
		}
	}
	treeU, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: fullRes.Facet, Evidence: fullRes.Evidence,
		ClaimLabels: fullRes.ClaimLabels, EvidenceLabels: methodLabels, Revocations: labelRev,
		Target: refU, Limits: self.DefaultLimits(),
	})
	if err != nil {
		t.Fatalf("ExplainClaim(U) historical with labelRev: %v", err)
	}
	treeAbsentU, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: absentRes.Facet, Evidence: absentRes.Evidence,
		Target: refU, Limits: self.DefaultLimits(),
	})
	if err != nil {
		t.Fatalf("ExplainClaim(U) absent: %v", err)
	}
	ub1, _ := self.CanonicalJSON(treeU)
	ub2, _ := self.CanonicalJSON(treeAbsentU)
	if !bytes.Equal(ub1, ub2) {
		t.Fatalf("ExplainClaim(U) with labelRev diverged from absent world:\ngot =%s\nwant=%s", ub1, ub2)
	}
}

// C06 rework test 4: Deep chain exceeding MaxExplanationDepth (36 hops > 32)
// must never silently truncate safety closures (revocation, invalidation, or
// AffectedBy(maxDepth=0)), and an external DependencyReader shortfall during
// SuppressAffected must fail closed by invalidating the entire surviving partition.
func TestC06_DeepChainBeyondExplanationDepthAndIndexShortfall(t *testing.T) {
	ctx := context.Background()
	now := claimTestTime()
	subj := claimTestSubject("ada-01")
	scope := "part-alpha"
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "1", Digest: self.DigestBytes([]byte("cfg-a"))}
	method := claimTestMethod(scope, "m1")
	evRoot := makeEvidence(scope, "ev-deep-root", "1", self.OriginObserved, method, now)
	evU := makeEvidence(scope, "ev-deep-u", "1", self.OriginObserved, method, now)

	const chainLen = 36 // strictly > MaxExplanationDepth (32)
	recs := make([]self.ClaimRecord, 0, chainLen+1)
	refs := make([]self.Ref, 0, chainLen)
	for i := 0; i < chainLen; i++ {
		id := "deep-" + string(rune('a'+(i/26))) + string(rune('a'+(i%26)))
		c := self.Claim{
			Schema: self.SchemaVersion, ID: id, Revision: "1", Subject: subj,
			Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//deep/"+id, "1", true),
			ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
			ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
			Coverage: self.CoverageComplete,
		}
		if i == 0 {
			c.Origin = self.OriginObserved
			c.Supporting = []self.Ref{evRoot.Ref()}
		} else {
			c.DependsOn = []self.Ref{refs[i-1]}
		}
		r, err := self.ClaimRef(c)
		if err != nil {
			t.Fatal(err)
		}
		refs = append(refs, r)
		recs = append(recs, self.ClaimRecord{Claim: c, PolicyRevision: "pol-1"})
	}
	cU := self.Claim{
		Schema: self.SchemaVersion, ID: "deep-unrelated", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//deep-u", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evU.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	refU, _ := self.ClaimRef(cU)
	recs = append(recs, self.ClaimRecord{Claim: cU})

	res, err := self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records: recs, Evidence: []self.EvidenceInput{evRoot, evU}, InputDependencies: []string{"claims"},
	})
	if err != nil {
		t.Fatalf("BuildKnowledge 36-hop: %v", err)
	}
	absentRes, err := self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records: []self.ClaimRecord{{Claim: cU}}, Evidence: []self.EvidenceInput{evU}, InputDependencies: []string{"claims"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. AffectedBy(maxDepth=0) must return all 36 claims in upstream-first order.
	closure, err := res.Index.AffectedBy(ctx, subj, []self.Ref{refs[0]}, 0)
	if err != nil {
		t.Fatalf("AffectedBy 36-hop: %v", err)
	}
	if len(closure) != chainLen || !closure[0].Equal(refs[0]) || !closure[chainLen-1].Equal(refs[chainLen-1]) {
		t.Fatalf("AffectedBy truncated 36-hop chain: got len=%d want=%d", len(closure), chainLen)
	}

	// 2. Revoking root (sole evidence or claim) removes ALL 36 hops, matching absent-world.
	supRev, err := self.SuppressAffected(ctx, self.SuppressionRequest{
		Facet:       res.Facet,
		Evidence:    res.Evidence,
		ClaimLabels: res.ClaimLabels,
		Revocations: self.RevocationSet{RecordIDs: []string{"ev-deep-root"}},
		MaxDepth:    1,
	})
	if err != nil {
		t.Fatalf("SuppressAffected 36-hop revocation: %v", err)
	}
	eq, err := self.KnowledgeFacetsEqual(supRev.Facet, absentRes.Facet, []string{"claims"})
	if err != nil || !eq {
		t.Fatalf("36-hop revocation did not match absent world: len(claims)=%d eq=%v err=%v", len(supRev.Facet.Claims), eq, err)
	}

	// 3. Stale invalidation propagates across all 36 hops while preserving U.
	supStale, err := self.SuppressAffected(ctx, self.SuppressionRequest{
		Facet:        res.Facet,
		ChangedRoots: []self.Ref{refs[0]},
		MaxDepth:     1,
	})
	if err != nil {
		t.Fatalf("SuppressAffected 36-hop stale: %v", err)
	}
	if len(supStale.AffectedOrder) != chainLen {
		t.Fatalf("expected all %d claims suppressed, got %d", chainLen, len(supStale.AffectedOrder))
	}
	if len(supStale.Unaffected) != 1 || !supStale.Unaffected[0].Equal(refU) {
		t.Fatalf("expected only unrelated claim unaffected, got %+v", supStale.Unaffected)
	}

	// 4. Truncating external DependencyReader shortfall during SuppressAffected fails closed
	// by invalidating the entire surviving partition (zero claims remain usable).
	truncReader := faultyDepReader{
		affectedFn: func(context.Context, self.Subject, []self.Ref, int) ([]self.Ref, error) {
			return []self.Ref{refs[0], refs[1]}, nil // silently truncated!
		},
		edgesFn: func(context.Context, self.Subject, self.Ref) ([]self.ClaimEdge, error) { return nil, nil },
	}
	supShortfall, err := self.SuppressAffected(ctx, self.SuppressionRequest{
		Facet:            res.Facet,
		ChangedRoots:     []self.Ref{refs[0]},
		DependencyReader: truncReader,
	})
	if err != nil {
		t.Fatalf("SuppressAffected shortfall: %v", err)
	}
	if !supShortfall.IndexInconsistent || len(supShortfall.Unaffected) != 0 || len(supShortfall.Facet.UsableClaims()) != 0 {
		t.Fatalf("index shortfall did not fail closed by invalidating partition: inconsistent=%v unaffected=%d usable=%d",
			supShortfall.IndexInconsistent, len(supShortfall.Unaffected), len(supShortfall.Facet.UsableClaims()))
	}
}

// C06 gen 3 test 1: Revoking a distinct named MethodRef M (by RecordIDs,
// Digests, or Labels) on a verified claim with surviving non-revoked evidence
// MUST withhold the claim and all transitive dependents across BuildKnowledge,
// SuppressAffected, RevalidateAffected, and ExplainClaim so neither M nor any
// derived ClaimRef digest pin appears anywhere in outputs.
func TestC06_RevokedMethodRefIDDigestAndLabelWithholdsTransitively(t *testing.T) {
	ctx := context.Background()
	now := claimTestTime()
	subj := claimTestSubject("ada-01")
	scope := "part-alpha"
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "1", Digest: self.DigestBytes([]byte("cfg-a"))}

	methodRevoked := claimTestMethod(scope, "method-compromised")
	methodSafe := claimTestMethod(scope, "method-safe")

	// Surviving evidence uses methodSafe (distinct from claim A's methodRevoked!)
	// to prove revocation still withholds A even when A's supporting evidence survives.
	evSurviving := makeEvidence(scope, "ev-surviving", "1", self.OriginObserved, methodSafe, now)
	evMethodMeta := self.EvidenceInput{
		Evidence: self.EvidenceRef{
			Owner: "method-reg", RecordID: methodRevoked.ID, Revision: methodRevoked.Revision,
			Digest: methodRevoked.Digest, Attribution: "registry", OccurredAt: now, ScopeRef: scope,
			LabelRefs: []string{"compromised-method"},
		},
		Origin: self.OriginObserved,
	}

	cA := self.Claim{
		Schema: self.SchemaVersion, ID: "method-claim-a", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//ma", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: methodRevoked, Supporting: []self.Ref{evSurviving.Ref()}, Contrary: []self.Ref{},
		DependsOn: []self.Ref{}, Coverage: self.CoverageComplete,
	}
	refA, _ := self.ClaimRef(cA)

	cB := self.Claim{
		Schema: self.SchemaVersion, ID: "method-dep-b", Revision: "1", Subject: subj,
		Predicate: self.PredicateStrategyLimited, TypedValue: makeStrategyVal(t, "mb", "lim-b"),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: methodSafe, Supporting: []self.Ref{}, Contrary: []self.Ref{},
		DependsOn: []self.Ref{refA}, Coverage: self.CoverageComplete,
	}
	refB, _ := self.ClaimRef(cB)

	cC := self.Claim{
		Schema: self.SchemaVersion, ID: "method-dep-c", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//mc", "1", true),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: methodSafe, Supporting: []self.Ref{}, Contrary: []self.Ref{},
		DependsOn: []self.Ref{refB}, Coverage: self.CoverageComplete,
	}
	refC, _ := self.ClaimRef(cC)

	cU := self.Claim{
		Schema: self.SchemaVersion, ID: "method-safe-u", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//mu", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: methodSafe, Supporting: []self.Ref{evSurviving.Ref()}, Contrary: []self.Ref{},
		DependsOn: []self.Ref{}, Coverage: self.CoverageComplete,
	}
	refU, _ := self.ClaimRef(cU)

	baseIn := self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records: []self.ClaimRecord{
			{Claim: cA}, {Claim: cB, PolicyRevision: "pol-1"}, {Claim: cC, PolicyRevision: "pol-1"}, {Claim: cU},
		},
		Evidence:          []self.EvidenceInput{evSurviving},
		InputDependencies: []string{"claims"},
	}
	fullRes, err := self.BuildKnowledge(ctx, baseIn)
	if err != nil {
		t.Fatalf("BuildKnowledge full: %v", err)
	}
	absentRes, err := self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records:           []self.ClaimRecord{{Claim: cU}},
		Evidence:          []self.EvidenceInput{evSurviving},
		InputDependencies: []string{"claims"},
	})
	if err != nil {
		t.Fatalf("BuildKnowledge absent: %v", err)
	}

	assertNoMethodOrPinLeak := func(t *testing.T, label string, facet self.KnowledgeFacet, ev map[self.Ref]self.EvidenceRef) {
		t.Helper()
		eq, err := self.KnowledgeFacetsEqual(facet, absentRes.Facet, []string{"claims"})
		if err != nil || !eq {
			b1, _ := self.CanonicalJSON(facet)
			b2, _ := self.CanonicalJSON(absentRes.Facet)
			t.Fatalf("%s: facet diverged from absent world:\ngot =%s\nwant=%s", label, b1, b2)
		}
		raw, _ := self.CanonicalJSON(facet)
		for _, needle := range []string{methodRevoked.ID, string(methodRevoked.Digest), refA.ID, string(refA.Digest), refB.ID, string(refB.Digest), refC.ID} {
			if bytes.Contains(raw, []byte(needle)) {
				t.Fatalf("%s: leaked revoked method or derived pin %q in facet JSON", label, needle)
			}
		}
		if _, leaked := ev[*methodRevoked]; leaked {
			t.Fatalf("%s: revoked method leaked in Evidence map", label)
		}
	}

	cases := []struct {
		name           string
		rev            self.RevocationSet
		extraEv        []self.EvidenceInput
		evidenceLabels map[self.Ref][]string
	}{
		{
			name: "by_record_id",
			rev:  self.RevocationSet{RecordIDs: []string{methodRevoked.ID}},
		},
		{
			name: "by_digest",
			rev:  self.RevocationSet{Digests: []self.Digest{methodRevoked.Digest}},
		},
		{
			name:    "by_label",
			rev:     self.RevocationSet{Labels: []string{"compromised-method"}},
			extraEv: []self.EvidenceInput{evMethodMeta},
			evidenceLabels: map[self.Ref][]string{
				*methodRevoked: {"compromised-method"},
				*methodSafe:    {},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// 1. BuildKnowledge withholds A, B, C transitively.
			inRev := baseIn
			inRev.Revocations = tc.rev
			inRev.Evidence = append(append([]self.EvidenceInput{}, baseIn.Evidence...), tc.extraEv...)
			built, err := self.BuildKnowledge(ctx, inRev)
			if err != nil {
				t.Fatalf("BuildKnowledge(%s): %v", tc.name, err)
			}
			assertNoMethodOrPinLeak(t, "BuildKnowledge/"+tc.name, built.Facet, built.Evidence)

			// 2. SuppressAffected withholds A, B, C transitively and leaves zero M/derived pins.
			sup, err := self.SuppressAffected(ctx, self.SuppressionRequest{
				Facet:          fullRes.Facet,
				Evidence:       fullRes.Evidence,
				ClaimLabels:    fullRes.ClaimLabels,
				EvidenceLabels: tc.evidenceLabels,
				Revocations:    tc.rev,
				MaxDepth:       1,
			})
			if err != nil {
				t.Fatalf("SuppressAffected(%s): %v", tc.name, err)
			}
			if len(sup.AffectedOrder) != 0 || len(sup.Unaffected) != 1 || !sup.Unaffected[0].Equal(refU) {
				t.Fatalf("SuppressAffected(%s) queues leaked removed claims: affected=%+v unaffected=%+v", tc.name, sup.AffectedOrder, sup.Unaffected)
			}
			assertNoMethodOrPinLeak(t, "SuppressAffected/"+tc.name, sup.Facet, sup.Evidence)

			// 3. Historical ExplainClaim hides direct target A and dependent targets B, C uniformly,
			// and ExplainClaim(U) matches absent-world byte-for-byte.
			for _, target := range []self.Ref{refA, refB, refC} {
				_, e := self.ExplainClaim(ctx, self.ExplainClaimRequest{
					Subject: subj, ScopeRef: scope, Facet: fullRes.Facet, Evidence: fullRes.Evidence,
					ClaimLabels: fullRes.ClaimLabels, EvidenceLabels: tc.evidenceLabels, Revocations: tc.rev,
					Target: target, Limits: self.DefaultLimits(),
				})
				if !errors.Is(e, self.NewNotVisibleError()) {
					t.Fatalf("ExplainClaim(%s, %s) leaked revoked method claim/dependent: %v", tc.name, target.ID, e)
				}
			}
			treeU, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
				Subject: subj, ScopeRef: scope, Facet: fullRes.Facet, Evidence: fullRes.Evidence,
				ClaimLabels: fullRes.ClaimLabels, EvidenceLabels: tc.evidenceLabels, Revocations: tc.rev,
				Target: refU, Limits: self.DefaultLimits(),
			})
			if err != nil {
				t.Fatalf("ExplainClaim(%s, U): %v", tc.name, err)
			}
			treeAbsentU, _ := self.ExplainClaim(ctx, self.ExplainClaimRequest{
				Subject: subj, ScopeRef: scope, Facet: absentRes.Facet, Evidence: absentRes.Evidence,
				Target: refU, Limits: self.DefaultLimits(),
			})
			b1, _ := self.CanonicalJSON(treeU)
			b2, _ := self.CanonicalJSON(treeAbsentU)
			if !bytes.Equal(b1, b2) {
				t.Fatalf("ExplainClaim(%s, U) diverged from absent world:\ngot =%s\nwant=%s", tc.name, b1, b2)
			}
		})
	}

	// Evidence-level MethodRef revocation: revoking method M_ev referenced ONLY on
	// ev.Evidence.MethodRef revokes ev, cascading sole-support removal through claim & dependent.
	methodEvOnly := claimTestMethod(scope, "method-ev-only")
	evByBadMethod := makeEvidence(scope, "ev-bad-m", "1", self.OriginObserved, methodEvOnly, now)
	cEvM := self.Claim{
		Schema: self.SchemaVersion, ID: "ev-method-claim", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//em", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: methodSafe, Supporting: []self.Ref{evByBadMethod.Ref()}, Contrary: []self.Ref{},
		DependsOn: []self.Ref{}, Coverage: self.CoverageComplete,
	}
	refEvM, _ := self.ClaimRef(cEvM)
	cEvMDep := self.Claim{
		Schema: self.SchemaVersion, ID: "ev-method-dep", Revision: "1", Subject: subj,
		Predicate: self.PredicateStrategyLimited, TypedValue: makeStrategyVal(t, "emd", "lim"),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: methodSafe, Supporting: []self.Ref{}, Contrary: []self.Ref{},
		DependsOn: []self.Ref{refEvM}, Coverage: self.CoverageComplete,
	}
	refEvMDep, _ := self.ClaimRef(cEvMDep)

	resEvM, err := self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records:  []self.ClaimRecord{{Claim: cEvM}, {Claim: cEvMDep, PolicyRevision: "pol-1"}, {Claim: cU}},
		Evidence: []self.EvidenceInput{evByBadMethod, evSurviving},
	})
	if err != nil {
		t.Fatal(err)
	}
	supEvM, err := self.SuppressAffected(ctx, self.SuppressionRequest{
		Facet:       resEvM.Facet,
		Evidence:    resEvM.Evidence,
		Revocations: self.RevocationSet{RecordIDs: []string{methodEvOnly.ID}},
	})
	if err != nil {
		t.Fatalf("SuppressAffected evidence-level MethodRef: %v", err)
	}
	assertNoMethodOrPinLeak(t, "SuppressAffected/evidence-MethodRef", supEvM.Facet, supEvM.Evidence)
	if _, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: resEvM.Facet, Evidence: resEvM.Evidence,
		Revocations: self.RevocationSet{RecordIDs: []string{methodEvOnly.ID}},
		Target:      refEvMDep, Limits: self.DefaultLimits(),
	}); !errors.Is(err, self.NewNotVisibleError()) {
		t.Fatalf("ExplainClaim leaked dependent of evidence-method-revoked claim: %v", err)
	}
}

// C06 gen 3 test 2: Partial support removal (removing the sole independent
// verification proof while retaining weaker non-verifying support) MUST run
// historical ExplainClaim against the suppressed view so neither the direct
// target nor its downstream dependents retain a usable pre-revocation verified
// finding, while re-evaluation accurately downgrades to supported (never verified).
func TestC06_PartialSupportRevocationSuppressesHistoricalExplainDirectAndDependent(t *testing.T) {
	ctx := context.Background()
	now := claimTestTime()
	subj := claimTestSubject("ada-01")
	scope := "part-alpha"
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "1", Digest: self.DigestBytes([]byte("cfg-a"))}
	method := claimTestMethod(scope, "method-verify")

	// Strong independent verification proof + weaker non-verifying reported proof
	// on preference.declared (which admits both observed and reported).
	evStrongVerify := makeEvidence(scope, "ev-strong-verify", "1", self.OriginObserved, method, now)
	evWeakReport := makeEvidence(scope, "ev-weak-report", "1", self.OriginReported, nil, now)
	evOther := makeEvidence(scope, "ev-other-ok", "1", self.OriginObserved, method, now)

	cA := self.Claim{
		Schema: self.SchemaVersion, ID: "partial-pref-a", Revision: "1", Subject: subj,
		Predicate: self.PredicatePreferenceDeclared, TypedValue: makePrefVal(t, scope, "tone", "brief"),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evStrongVerify.Ref(), evWeakReport.Ref()},
		Contrary: []self.Ref{}, DependsOn: []self.Ref{}, Coverage: self.CoverageComplete,
	}
	refA, _ := self.ClaimRef(cA)

	cB := self.Claim{
		Schema: self.SchemaVersion, ID: "partial-dep-b", Revision: "1", Subject: subj,
		Predicate: self.PredicateStrategyLimited, TypedValue: makeStrategyVal(t, "strat-b", "uses-pref"),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{},
		DependsOn: []self.Ref{refA}, Coverage: self.CoverageComplete,
	}
	refB, _ := self.ClaimRef(cB)

	cC := self.Claim{
		Schema: self.SchemaVersion, ID: "partial-dep-c", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//pc", "1", true),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{},
		DependsOn: []self.Ref{refB}, Coverage: self.CoverageComplete,
	}
	refC, _ := self.ClaimRef(cC)

	cU := self.Claim{
		Schema: self.SchemaVersion, ID: "partial-unrelated-u", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//pu", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evOther.Ref()}, Contrary: []self.Ref{},
		DependsOn: []self.Ref{}, Coverage: self.CoverageComplete,
	}
	refU, _ := self.ClaimRef(cU)

	fullIn := self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
		Records: []self.ClaimRecord{
			{Claim: cA}, {Claim: cB, PolicyRevision: "pol-1"}, {Claim: cC, PolicyRevision: "pol-1"}, {Claim: cU},
		},
		Evidence:          []self.EvidenceInput{evStrongVerify, evWeakReport, evOther},
		InputDependencies: []string{"claims"},
	}
	fullRes, err := self.BuildKnowledge(ctx, fullIn)
	if err != nil {
		t.Fatalf("BuildKnowledge full: %v", err)
	}
	// Pre-revocation: A, B, and C are all verified/current and usable.
	for _, r := range []self.Ref{refA, refB, refC} {
		c, ok := fullRes.Facet.Lookup(r)
		if !ok || c.Finding != self.FindingVerified || c.Currency != self.CurrencyCurrent || !self.ClaimUsable(c) {
			t.Fatalf("expected pre-revocation %s verified/current, got %+v", r.ID, c)
		}
	}

	revSet := self.RevocationSet{RecordIDs: []string{"ev-strong-verify"}}
	supRes, err := self.SuppressAffected(ctx, self.SuppressionRequest{
		Facet:       fullRes.Facet,
		Evidence:    fullRes.Evidence,
		ClaimLabels: fullRes.ClaimLabels,
		Revocations: revSet,
	})
	if err != nil {
		t.Fatalf("SuppressAffected partial revocation: %v", err)
	}

	// 1. Direct target A via historical ExplainClaim: MUST NOT stay verified/current or usable!
	treeA, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: fullRes.Facet, Evidence: fullRes.Evidence,
		Revocations: revSet, Target: refA, Limits: self.DefaultLimits(),
	})
	if err != nil {
		t.Fatalf("ExplainClaim historical A: %v", err)
	}
	if treeA.Root.Finding != self.FindingUnknown || treeA.Root.Currency != self.CurrencyStale || self.ClaimUsable(treeA.Root) {
		t.Fatalf("historical ExplainClaim(A) retained usable pre-revocation finding: %+v", treeA.Root)
	}
	if len(treeA.Supporting) != 1 || treeA.Supporting[0].RecordID != "ev-weak-report" || len(treeA.Root.Supporting) != 1 {
		t.Fatalf("expected only ev-weak-report surviving on A, got supporting=%+v root=%+v", treeA.Supporting, treeA.Root.Supporting)
	}
	treeSupA, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: supRes.Facet, Evidence: supRes.Evidence,
		Target: refA, Limits: self.DefaultLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ba1, _ := self.CanonicalJSON(treeA)
	ba2, _ := self.CanonicalJSON(treeSupA)
	if !bytes.Equal(ba1, ba2) {
		t.Fatalf("historical ExplainClaim(A) diverged from suppressed view:\nhist=%s\nsup =%s", ba1, ba2)
	}

	// 2. Dependent target C (C -> B -> A) via historical ExplainClaim: C, B, and A
	// MUST ALL be unknown/stale and unusable (zero pre-revocation verified finding!).
	treeC, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: fullRes.Facet, Evidence: fullRes.Evidence,
		Revocations: revSet, Target: refC, Limits: self.DefaultLimits(),
	})
	if err != nil {
		t.Fatalf("ExplainClaim historical C: %v", err)
	}
	if treeC.Root.Finding != self.FindingUnknown || treeC.Root.Currency != self.CurrencyStale || self.ClaimUsable(treeC.Root) {
		t.Fatalf("historical ExplainClaim(C) retained usable pre-revocation finding: %+v", treeC.Root)
	}
	if len(treeC.Children) != 1 || treeC.Children[0].Root.ID != "partial-dep-b" {
		t.Fatalf("expected child B in ExplainClaim(C), got %+v", treeC.Children)
	}
	childB := treeC.Children[0]
	if childB.Root.Finding != self.FindingUnknown || childB.Root.Currency != self.CurrencyStale || self.ClaimUsable(childB.Root) {
		t.Fatalf("historical ExplainClaim(C)->B retained usable pre-revocation finding: %+v", childB.Root)
	}
	if len(childB.Children) != 1 || childB.Children[0].Root.ID != "partial-pref-a" {
		t.Fatalf("expected grandchild A in ExplainClaim(C), got %+v", childB.Children)
	}
	grandA := childB.Children[0]
	if grandA.Root.Finding != self.FindingUnknown || grandA.Root.Currency != self.CurrencyStale || self.ClaimUsable(grandA.Root) {
		t.Fatalf("historical ExplainClaim(C)->B->A retained usable pre-revocation finding: %+v", grandA.Root)
	}
	treeSupC, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: supRes.Facet, Evidence: supRes.Evidence,
		Target: refC, Limits: self.DefaultLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	bc1, _ := self.CanonicalJSON(treeC)
	bc2, _ := self.CanonicalJSON(treeSupC)
	if !bytes.Equal(bc1, bc2) {
		t.Fatalf("historical ExplainClaim(C) diverged from suppressed view:\nhist=%s\nsup =%s", bc1, bc2)
	}

	// 3. Unrelated target U remains verified/current and unaffected.
	treeU, err := self.ExplainClaim(ctx, self.ExplainClaimRequest{
		Subject: subj, ScopeRef: scope, Facet: fullRes.Facet, Evidence: fullRes.Evidence,
		Revocations: revSet, Target: refU, Limits: self.DefaultLimits(),
	})
	if err != nil {
		t.Fatalf("ExplainClaim historical U: %v", err)
	}
	if treeU.Root.Finding != self.FindingVerified || treeU.Root.Currency != self.CurrencyCurrent || !self.ClaimUsable(treeU.Root) {
		t.Fatalf("unrelated claim U falsely suppressed: %+v", treeU.Root)
	}

	// 4. Re-evaluated view (RevalidateAffected) downgrades A, B, C from verified to
	// supported (never verified without independent verification proof!) and matches
	// the absent-world build byte-for-byte.
	nextIn := fullIn
	nextIn.Revocations = revSet
	revalRes, err := self.RevalidateAffected(ctx, self.RevalidationRequest{
		Previous:            supRes.Facet,
		PreviousInput:       &fullIn,
		NextInput:           nextIn,
		VerifyAgainstOracle: true,
	})
	if err != nil {
		t.Fatalf("RevalidateAffected partial revocation: %v", err)
	}
	for _, r := range []self.Ref{refA, refB, refC} {
		c, ok := revalRes.Facet.Lookup(r)
		if !ok || c.Finding != self.FindingSupported || c.Currency != self.CurrencyCurrent {
			t.Fatalf("expected re-evaluated %s supported/current (not verified), got %+v", r.ID, c)
		}
	}
}

// C06 gen 4 test: Immediate suppression on config drift MUST require complete
// before/after equality across every predicate-relevant dimension to exempt a
// claim. Missing claim entries in ClaimConfigDims, missing before dimensions,
// or missing after dimensions MUST fail closed (mark stale and propagate to
// dependents), while unrelated claims with complete unchanged relevant
// dimensions (or zero config dimensions) survive current and unaffected.
func TestC06_ConfigDriftFailClosedOnMissingClaimOrDimension(t *testing.T) {
	ctx := context.Background()
	now := claimTestTime()
	subj := claimTestSubject("ada-01")
	scope := "part-alpha"
	cfgA := self.ConfigRef{ID: "cfg-a", Revision: "1", Digest: self.DigestBytes([]byte("cfg-a"))}
	cfgB := self.ConfigRef{ID: "cfg-b", Revision: "2", Digest: self.DigestBytes([]byte("cfg-b"))}
	method := claimTestMethod(scope, "m-cfg")

	evSkill := makeEvidence(scope, "ev-cfg-skill", "1", self.OriginObserved, method, now)
	evBuild := makeEvidence(scope, "ev-cfg-build", "1", self.OriginObserved, method, now)
	evPref := makeEvidence(scope, "ev-cfg-pref", "1", self.OriginReported, nil, now)

	// Model-sensitive skill claim + dependent conclusion.
	cSkill := self.Claim{
		Schema: self.SchemaVersion, ID: "cfg-skill", Revision: "1", Subject: subj,
		Predicate: self.PredicateSkillDemonstrated, TypedValue: makeSkillVal(t, "s-cfg", true, "model-a"),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evSkill.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	refSkill, _ := self.ClaimRef(cSkill)

	cDep := self.Claim{
		Schema: self.SchemaVersion, ID: "cfg-skill-dep", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//dep-of-skill", "1", true),
		ScopeRef: scope, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{refSkill},
		Coverage: self.CoverageComplete,
	}
	refDep, _ := self.ClaimRef(cDep)

	// Unrelated tool/env-only build claim (does NOT depend on modelProfile).
	cBuild := self.Claim{
		Schema: self.SchemaVersion, ID: "cfg-build-survivor", Revision: "1", Subject: subj,
		Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//build-surv", "1", true),
		ScopeRef: scope, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evBuild.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	refBuild, _ := self.ClaimRef(cBuild)

	// Unrelated preference claim (zero config dimensions).
	cPref := self.Claim{
		Schema: self.SchemaVersion, ID: "cfg-pref-survivor", Revision: "1", Subject: subj,
		Predicate: self.PredicatePreferenceDeclared, TypedValue: makePrefVal(t, scope, "fmt", "short"),
		ScopeRef: scope, Origin: self.OriginReported, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
		ValidFrom: now, Supporting: []self.Ref{evPref.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
		Coverage: self.CoverageComplete,
	}
	refPref, _ := self.ClaimRef(cPref)

	dimsA := map[string]string{
		"modelProfile": "model-a", "policyProfile": "pol-1", "toolProfile": "tool-1", "environment": "linux",
	}
	baseRes, err := self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfgA, ConfigDimensions: dimsA, AsOf: now,
		Records: []self.ClaimRecord{
			{Claim: cSkill, ConfigDimensions: dimsA},
			{Claim: cDep, PolicyRevision: "pol-1", ConfigDimensions: dimsA},
			{Claim: cBuild, ConfigDimensions: dimsA},
			{Claim: cPref, ConfigDimensions: dimsA},
		},
		Evidence: []self.EvidenceInput{evSkill, evBuild, evPref},
	})
	if err != nil {
		t.Fatalf("BuildKnowledge base: %v", err)
	}
	if len(baseRes.Facet.UsableClaims()) != 4 {
		t.Fatalf("expected all 4 claims usable initially, got %d", len(baseRes.Facet.UsableClaims()))
	}

	fullNewDims := map[string]string{
		"modelProfile": "model-new", "policyProfile": "pol-1", "toolProfile": "tool-1", "environment": "linux",
	}

	// Case 1 (exact @v-5 repro): swap ConfigRef -> cfgB, ConfigDimensions={modelProfile: model-new},
	// ClaimConfigDims={} (empty non-nil map: missing claim entry!).
	// Skill, its dependent, AND build (missing before/after tool/env equality) MUST be marked stale;
	// only config-independent preference survives current/unaffected.
	supEmptyMap, err := self.SuppressAffected(ctx, self.SuppressionRequest{
		Facet:            baseRes.Facet,
		ConfigRef:        &cfgB,
		ConfigDimensions: map[string]string{"modelProfile": "model-new"},
		ClaimConfigDims:  map[self.Ref]map[string]string{},
	})
	if err != nil {
		t.Fatalf("SuppressAffected empty ClaimConfigDims: %v", err)
	}
	for _, r := range []self.Ref{refSkill, refDep, refBuild} {
		c, ok := supEmptyMap.Facet.Lookup(r)
		if !ok || c.Currency != self.CurrencyStale || self.ClaimUsable(c) {
			t.Fatalf("case 1 (missing claim entry): %s stayed usable/current under new ConfigRef: %+v", r.ID, c)
		}
	}
	if len(supEmptyMap.Unaffected) != 1 || !supEmptyMap.Unaffected[0].Equal(refPref) {
		t.Fatalf("case 1: expected only cfg-pref-survivor unaffected, got %+v", supEmptyMap.Unaffected)
	}

	// Case 2 (missing claim entry for skill, COMPLETE unchanged relevant dims for unrelated build survivor):
	// ClaimConfigDims omits refSkill (and refDep), includes complete dims for refBuild.
	// refSkill and dependent refDep MUST be stale & in AffectedOrder=[refSkill, refDep];
	// refBuild (complete unchanged toolProfile+environment) and refPref survive current/unaffected!
	supMissingClaim, err := self.SuppressAffected(ctx, self.SuppressionRequest{
		Facet:            baseRes.Facet,
		ConfigRef:        &cfgB,
		ConfigDimensions: fullNewDims,
		ClaimConfigDims: map[self.Ref]map[string]string{
			refBuild: {"toolProfile": "tool-1", "environment": "linux"},
		},
	})
	if err != nil {
		t.Fatalf("SuppressAffected missing claim with complete survivor: %v", err)
	}
	if len(supMissingClaim.AffectedOrder) != 2 || !supMissingClaim.AffectedOrder[0].Equal(refSkill) || !supMissingClaim.AffectedOrder[1].Equal(refDep) {
		t.Fatalf("case 2: expected AffectedOrder=[cfg-skill, cfg-skill-dep], got %+v", supMissingClaim.AffectedOrder)
	}
	for _, r := range []self.Ref{refSkill, refDep} {
		c, ok := supMissingClaim.Facet.Lookup(r)
		if !ok || c.Currency != self.CurrencyStale || self.ClaimUsable(c) {
			t.Fatalf("case 2: %s should be stale/unusable, got %+v", r.ID, c)
		}
	}
	for _, r := range []self.Ref{refBuild, refPref} {
		c, ok := supMissingClaim.Facet.Lookup(r)
		if !ok || c.Currency != self.CurrencyCurrent || !self.ClaimUsable(c) {
			t.Fatalf("case 2: unrelated survivor %s falsely suppressed: %+v", r.ID, c)
		}
	}
	if len(supMissingClaim.Unaffected) != 2 || !supMissingClaim.Unaffected[0].Equal(refBuild) || !supMissingClaim.Unaffected[1].Equal(refPref) {
		t.Fatalf("case 2: expected Unaffected=[cfg-build-survivor, cfg-pref-survivor], got %+v", supMissingClaim.Unaffected)
	}

	// Case 3 (missing required dimension on claim's before-dims + complete unchanged survivor):
	// refSkill has modelProfile/policyProfile/toolProfile matching same-model dimsA,
	// BUT is MISSING "environment" — must fail closed (stale) and propagate to refDep,
	// even though refDep itself had complete matching toolProfile+environment dims!
	sameModelDims := map[string]string{
		"modelProfile": "model-a", "policyProfile": "pol-1", "toolProfile": "tool-1", "environment": "linux",
	}
	supMissingBeforeDim, err := self.SuppressAffected(ctx, self.SuppressionRequest{
		Facet:            baseRes.Facet,
		ConfigRef:        &cfgB,
		ConfigDimensions: sameModelDims,
		ClaimConfigDims: map[self.Ref]map[string]string{
			refSkill: {"modelProfile": "model-a", "policyProfile": "pol-1", "toolProfile": "tool-1"}, // missing environment!
			refDep:   {"toolProfile": "tool-1", "environment": "linux"},
			refBuild: {"toolProfile": "tool-1", "environment": "linux"},
		},
	})
	if err != nil {
		t.Fatalf("SuppressAffected missing before dimension: %v", err)
	}
	if len(supMissingBeforeDim.AffectedOrder) != 2 || !supMissingBeforeDim.AffectedOrder[0].Equal(refSkill) || !supMissingBeforeDim.AffectedOrder[1].Equal(refDep) {
		t.Fatalf("case 3: expected AffectedOrder=[cfg-skill, cfg-skill-dep], got %+v", supMissingBeforeDim.AffectedOrder)
	}
	for _, r := range []self.Ref{refSkill, refDep} {
		c, _ := supMissingBeforeDim.Facet.Lookup(r)
		if c.Currency != self.CurrencyStale || self.ClaimUsable(c) {
			t.Fatalf("case 3 (missing before dim): %s stayed current/usable: %+v", r.ID, c)
		}
	}
	for _, r := range []self.Ref{refBuild, refPref} {
		c, _ := supMissingBeforeDim.Facet.Lookup(r)
		if c.Currency != self.CurrencyCurrent || !self.ClaimUsable(c) {
			t.Fatalf("case 3: unrelated complete survivor %s falsely suppressed: %+v", r.ID, c)
		}
	}

	// Case 4 (missing required dimension in after ConfigDimensions):
	// ConfigDimensions supplies only toolProfile (omitting environment); refBuild
	// requires BOTH toolProfile and environment so it MUST NOT be exempted.
	supMissingAfterDim, err := self.SuppressAffected(ctx, self.SuppressionRequest{
		Facet:            baseRes.Facet,
		ConfigRef:        &cfgB,
		ConfigDimensions: map[string]string{"toolProfile": "tool-1"}, // missing environment & modelProfile & policyProfile
		ClaimConfigDims: map[self.Ref]map[string]string{
			refSkill: dimsA,
			refDep:   dimsA,
			refBuild: dimsA,
		},
	})
	if err != nil {
		t.Fatalf("SuppressAffected missing after dimension: %v", err)
	}
	for _, r := range []self.Ref{refSkill, refDep, refBuild} {
		c, _ := supMissingAfterDim.Facet.Lookup(r)
		if c.Currency != self.CurrencyStale || self.ClaimUsable(c) {
			t.Fatalf("case 4 (missing after dim): %s stayed current/usable: %+v", r.ID, c)
		}
	}
	if len(supMissingAfterDim.Unaffected) != 1 || !supMissingAfterDim.Unaffected[0].Equal(refPref) {
		t.Fatalf("case 4: expected only preference unaffected, got %+v", supMissingAfterDim.Unaffected)
	}

	// Case 5 (sibling parity in BuildKnowledge): missing before-dimension on cSkill
	// under ConfigDimensions=fullNewDims must ALSO mark cSkill & cDep stale while
	// preserving cBuild (complete matching toolProfile+environment) & cPref!
	builtPartial, err := self.BuildKnowledge(ctx, self.KnowledgeBuildInput{
		Subject: subj, Partition: scope, PolicyRevision: "pol-1", ConfigRef: cfgB, ConfigDimensions: sameModelDims, AsOf: now,
		Records: []self.ClaimRecord{
			{Claim: cSkill, ConfigRef: &cfgA, ConfigDimensions: map[string]string{"modelProfile": "model-a", "policyProfile": "pol-1", "toolProfile": "tool-1"}}, // missing environment
			{Claim: cDep, PolicyRevision: "pol-1", ConfigRef: &cfgA, ConfigDimensions: dimsA},
			{Claim: cBuild, ConfigRef: &cfgA, ConfigDimensions: map[string]string{"toolProfile": "tool-1", "environment": "linux"}},
			{Claim: cPref, ConfigRef: &cfgA},
		},
		Evidence: []self.EvidenceInput{evSkill, evBuild, evPref},
	})
	if err != nil {
		t.Fatalf("BuildKnowledge missing dim parity: %v", err)
	}
	for _, r := range []self.Ref{refSkill, refDep} {
		c, _ := builtPartial.Facet.Lookup(r)
		if c.Currency != self.CurrencyStale || self.ClaimUsable(c) {
			t.Fatalf("case 5 (BuildKnowledge parity): %s stayed current/usable: %+v", r.ID, c)
		}
	}
	for _, r := range []self.Ref{refBuild, refPref} {
		c, _ := builtPartial.Facet.Lookup(r)
		if c.Currency != self.CurrencyCurrent || !self.ClaimUsable(c) {
			t.Fatalf("case 5 (BuildKnowledge parity): unrelated survivor %s falsely suppressed: %+v", r.ID, c)
		}
	}
}
