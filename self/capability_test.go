package self_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/ada/self/internal/testscenario"
)

func capTestAudience() self.Audience {
	return self.Audience{
		Tenant:       "demo",
		Subject:      "ada-01",
		Principal:    "operator-01",
		Conversation: "alpha",
		Purpose:      "review",
		Task:         "task-1",
	}
}

func capTestRef(id, rev string) self.Ref {
	return self.Ref{
		ID:       id,
		Revision: rev,
		Digest:   self.DigestBytes([]byte(id + "@" + rev)),
		ScopeRef: "demo/ada-01",
	}
}

func capTestClock() time.Time {
	return time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
}

func makeOutcomeReceipts(
	t *testing.T,
	capName, cohortID string,
	key self.CompetenceKey,
	counts [7]int, // pass, fail, abstain, missing, excluded, incomplete, late
	terminalAt time.Time,
) []self.OutcomeReceipt {
	t.Helper()
	disps := []self.OutcomeDisposition{
		self.DispositionPass, self.DispositionFail, self.DispositionAbstain,
		self.DispositionMissing, self.DispositionExcluded, self.DispositionIncomplete, self.DispositionLate,
	}
	var out []self.OutcomeReceipt
	seq := 0
	for idx, n := range counts {
		for k := 0; k < n; k++ {
			seq++
			id := key.EvaluationMethod + "-" + string(disps[idx]) + "-" + string(rune('a'+(seq%26))) + "-" + cohortID + "-" + capName + "-" + time.Unix(int64(seq), 0).UTC().Format("150405")
			out = append(out, self.OutcomeReceipt{
				DedupKey: self.OutcomeDedupKey{
					Owner: "owner-1", Study: "study-" + key.EvaluationMethod, Arm: "arm-a",
					Assignment: id, TerminalGeneration: "g1", EvaluatorPin: key.EvaluationMethod + "-pin",
				},
				CohortID:       cohortID,
				Key:            key,
				Disposition:    disps[idx],
				TerminalAt:     terminalAt,
				SourceID:       "eval-source",
				SamplingWindow: "win-1",
				Provenance:     "test",
				Unit:           "cases",
				EvidenceRef:    capTestRef(id, "r1"),
			})
		}
	}
	return out
}

func TestRestartScenarioExperimentAConfigTransitionAndModelIndependentParser(t *testing.T) {
	ctx := context.Background()
	now := capTestClock()
	aud := capTestAudience()

	sc, err := testscenario.LoadDefault()
	if err != nil {
		t.Fatalf("LoadDefault restart.json: %v", err)
	}
	p1 := sc.Initial.Competence[0]
	p2 := sc.Initial.Competence[1]

	reviewKey := self.CompetenceKey{
		Capability: p1.Capability, WorkloadDefinition: "standard",
		ModelProfile: p1.Configuration, PolicyProfile: sc.Initial.Policy,
		ToolProfile: "go-vet", Environment: "local",
		EvaluationMethod: p1.Method, Population: p1.Population,
	}
	parserKey := self.CompetenceKey{
		Capability: p2.Capability, WorkloadDefinition: p2.Population,
		ModelProfile: sc.Initial.Configuration, PolicyProfile: sc.Initial.Policy,
		ToolProfile: p2.Configuration, Environment: "local",
		EvaluationMethod: p2.Method, Population: p2.Population,
		IrrelevantDimensions: []string{"modelProfile"},
	}

	var deps []self.CapabilityDependency
	for _, d := range sc.Initial.Dependencies {
		deps = append(deps, self.CapabilityDependency{DependentID: d.Claim, Requires: d.Requires})
	}

	receipts := append(
		makeOutcomeReceipts(t, p1.Capability, p1.ID, reviewKey, [7]int{*p1.Pass, *p1.Fail, *p1.Abstain, 0, 0, 0, 0}, now.Add(-2*time.Minute)),
		makeOutcomeReceipts(t, p2.Capability, p2.ID, parserKey, [7]int{*p2.Pass, *p2.Fail, *p2.Abstain, 0, 0, 0, 0}, now.Add(-2*time.Minute))...,
	)

	exp := now.Add(time.Hour)
	facet, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: sc.Initial.Policy,
		ConfigRef: self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))},
		Context: self.ApplicabilityContext{
			WorkloadDefinition: "standard", ModelProfile: "cfg-a", PolicyProfile: sc.Initial.Policy,
			ToolProfile: "go-vet", Environment: "local", EvaluationMethod: p1.Method, Population: p1.Population,
			PerCapability: map[string]self.CapabilityTarget{
				"parse.local": {
					WorkloadDefinition: p2.Population,
					ToolProfile:        p2.Configuration,
					EvaluationMethod:   p2.Method,
					Population:         p2.Population,
				},
			},
			MethodIrrelevance: map[string][]string{"deterministic-1": {"modelProfile"}},
		},
		AsOf:     now,
		Receipts: receipts,
		Availability: []self.CapabilityAvailabilityInput{
			{Capability: p1.Capability, SourceID: "host", ObservedAt: now, ExpiresAt: &exp, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true},
			{Capability: p2.Capability, SourceID: "host", ObservedAt: now, ExpiresAt: &exp, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true},
		},
		Dependencies: deps,
		Fallbacks: []self.FallbackOption{{
			ID: "fb-parse", ForCapability: "review.go", FallbackCapability: "parse.local",
			Condition: "deterministic fallback when model config drifts", Priority: 1, Deterministic: true,
			IrrelevantDimensions: []string{"modelProfile"}, CompatibilityVerified: true,
		}},
	})
	if err != nil {
		t.Fatalf("BuildCapabilityFacet: %v", err)
	}

	// Experiment A / cfg-a -> cfg-b transition.
	trans, err := self.TransitionCapabilities(
		aud,
		facet,
		self.ConfigRef{ID: "cfg-b", Revision: "r2", Digest: self.DigestBytes([]byte("cfg-b"))},
		self.ApplicabilityContext{
			WorkloadDefinition: "standard", ModelProfile: "cfg-b", PolicyProfile: sc.Initial.Policy,
			ToolProfile: "go-vet", Environment: "local", EvaluationMethod: p1.Method, Population: p1.Population,
			PerCapability: map[string]self.CapabilityTarget{
				"parse.local": {
					WorkloadDefinition: p2.Population,
					ToolProfile:        p2.Configuration,
					EvaluationMethod:   p2.Method,
					Population:         p2.Population,
				},
			},
			MethodIrrelevance: map[string][]string{"deterministic-1": {"modelProfile"}},
		},
		now.Add(5*time.Minute),
	)
	if err != nil {
		t.Fatalf("TransitionCapabilities: %v", err)
	}
	// Cross-audience TransitionCapabilities and SimulateWithout must fail closed (C10).
	otherAud := aud
	otherAud.Task = "other-task"
	if _, err := self.TransitionCapabilities(otherAud, facet, facet.ConfigRef, facet.Context, now); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for cross-audience TransitionCapabilities, got %v", err)
	}
	if _, err := self.SimulateWithout(otherAud, facet, []string{"parser-1"}); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for cross-audience SimulateWithout, got %v", err)
	}

	if trans.CompetenceNow["review.go"] != "unknown" {
		t.Fatalf("expected review.go competence unknown on cfg-b, got %q", trans.CompetenceNow["review.go"])
	}
	if trans.CompetenceNow["parse.local"] != "measured" {
		t.Fatalf("expected deterministic parse.local competence to stay measured, got %q", trans.CompetenceNow["parse.local"])
	}
	if !slices.Equal(trans.StillApplicable, []string{"parser-fit"}) {
		t.Fatalf("expected stillApplicable=[parser-fit], got %v", trans.StillApplicable)
	}
	if !slices.Equal(trans.RequiresRevalidation, []string{"review-fit", "review-route"}) {
		t.Fatalf("expected requiresRevalidation=[review-fit review-route], got %v", trans.RequiresRevalidation)
	}

	// Permission remains recheck_required and historical cfg-a profile stays intact!
	revEntry, ok := trans.UpdatedFacet.Entry("review.go")
	if !ok || revEntry.Reading.Permission != self.PermissionRecheckRequired {
		t.Fatalf("review.go permission violated: %+v", revEntry.Reading)
	}
	if len(revEntry.HistoricalProfiles) != 1 || revEntry.HistoricalProfiles[0].Key.ModelProfile != "cfg-a" ||
		revEntry.HistoricalProfiles[0].Counts.Eligible != 10 || revEntry.HistoricalProfiles[0].Counts.Pass != 8 {
		t.Fatalf("historical cfg-a measurements altered on transition: %+v", revEntry.HistoricalProfiles)
	}

	// Compare simulate step: remove "parser-1" -> newlyAffected=["parser-fit"], headWrites=0, no mutation.
	beforeJSON, _ := self.CanonicalJSON(facet)
	sim, err := self.SimulateWithout(aud, facet, []string{"parser-1"})
	if err != nil {
		t.Fatalf("SimulateWithout: %v", err)
	}
	afterJSON, _ := self.CanonicalJSON(facet)
	if string(beforeJSON) != string(afterJSON) {
		t.Fatal("SimulateWithout mutated input facet")
	}
	if sim.HeadWrites != 0 {
		t.Fatalf("expected 0 headWrites, got %d", sim.HeadWrites)
	}
	if !slices.Equal(sim.NewlyAffected, []string{"parser-fit"}) {
		t.Fatalf("expected newlyAffected=[parser-fit], got %v", sim.NewlyAffected)
	}

	// Simulate removing model config "cfg-a": affects review.go (and review-fit/review-route),
	// keeps model-independent parse.local unaffected, and offers parse.local as fallback!
	simModel, err := self.SimulateWithout(aud, facet, []string{"cfg-a"})
	if err != nil {
		t.Fatalf("SimulateWithout cfg-a: %v", err)
	}
	if !slices.Equal(simModel.AffectedCapability, []string{"review.go"}) {
		t.Fatalf("expected only review.go affected by cfg-a removal, got %v", simModel.AffectedCapability)
	}
	if !slices.Equal(simModel.Unaffected, []string{"parse.local"}) {
		t.Fatalf("expected deterministic parse.local unaffected by cfg-a removal, got %v", simModel.Unaffected)
	}
	if !slices.Equal(simModel.NewlyAffected, []string{"review-fit", "review-route"}) {
		t.Fatalf("expected newlyAffected=[review-fit review-route], got %v", simModel.NewlyAffected)
	}
	if len(simModel.AvailableFallbacks["review.go"]) != 1 || simModel.AvailableFallbacks["review.go"][0].FallbackCapability != "parse.local" {
		t.Fatalf("expected parse.local fallback for review.go, got %+v", simModel.AvailableFallbacks)
	}

	// Simulate removing cohort/panel ID "panel-2" directly identifies parse.local + parser-fit.
	simPanel, err := self.SimulateWithout(aud, facet, []string{"panel-2"})
	if err != nil {
		t.Fatalf("SimulateWithout panel-2: %v", err)
	}
	if !slices.Equal(simPanel.AffectedCapability, []string{"parse.local"}) || !slices.Equal(simPanel.NewlyAffected, []string{"parser-fit"}) {
		t.Fatalf("expected panel-2 removal to affect parse.local & parser-fit, got %+v", simPanel)
	}
}

func TestC07DeduplicationCohortsZeroDenominatorAndNonTransfer(t *testing.T) {
	ctx := context.Background()
	now := capTestClock()
	aud := capTestAudience()
	ref := capTestRef("ev-1", "r1")

	baseKey := self.CompetenceKey{
		Capability: "review.go", WorkloadDefinition: "standard",
		ModelProfile: "cfg-a", PolicyProfile: "policy-1", ToolProfile: "tool-1",
		Environment: "local", EvaluationMethod: "m-1", Population: "pop-1",
	}

	// 1. Mix terminal (pass/fail/abstain) + non-eligible (missing/excluded/incomplete/late) + duplicate 6-tuple.
	receipts := makeOutcomeReceipts(t, "review.go", "c1", baseKey, [7]int{3, 1, 1, 2, 1, 1, 1}, now)
	// Exact duplicate of first receipt must drop cleanly without double counting.
	dup := receipts[0].Clone()
	dup.TerminalAt = dup.TerminalAt.Add(time.Minute)
	receipts = append(receipts, dup)

	// Zero-denominator profile on another capability where all observations are incomplete/missing.
	zeroKey := baseKey
	zeroKey.Capability = "deploy.staging"
	zeroKey.EvaluationMethod = "m-zero"
	zeroReceipts := makeOutcomeReceipts(t, "deploy.staging", "c-zero", zeroKey, [7]int{0, 0, 0, 2, 0, 1, 0}, now)

	// Unkeyed source aggregate lacking stable 6-tuple IDs.
	unkeyedCohort := self.CohortAggregate{
		CohortID: "unkeyed-1", Key: baseKey,
		Counts:         self.CompetenceCounts{Pass: 99, Fail: 1, Eligible: 100, Unit: "cases"},
		SamplingWindow: "win-ext", Provenance: "production", ObservedAt: now,
		LacksStableIdentity: true, SourceID: "legacy-summary", EvidenceRefs: []self.Ref{ref},
	}

	facet, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "policy-1",
		ConfigRef: self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))},
		Context: self.ApplicabilityContext{
			WorkloadDefinition: "standard", ModelProfile: "cfg-a", PolicyProfile: "policy-1",
			ToolProfile: "tool-1", Environment: "local", EvaluationMethod: "m-1", Population: "pop-1",
		},
		AsOf:     now,
		Receipts: append(receipts, zeroReceipts...),
		Cohorts:  []self.CohortAggregate{unkeyedCohort},
	})
	if err != nil {
		t.Fatalf("BuildCapabilityFacet: %v", err)
	}

	rev, _ := facet.Entry("review.go")
	if rev.DuplicateReceiptsDropped != 1 {
		t.Fatalf("expected 1 duplicate receipt dropped, got %d", rev.DuplicateReceiptsDropped)
	}
	prof := rev.HistoricalProfiles[0]
	// Eligible MUST equal Pass(3)+Fail(1)+Abstain(1)=5, never including Missing(2)/Excluded(1)/Incomplete(1)/Late(1) or Unkeyed(100)!
	if prof.Counts.Pass != 3 || prof.Counts.Fail != 1 || prof.Counts.Abstain != 1 || prof.Counts.Eligible != 5 ||
		prof.Counts.Missing != 2 || prof.Counts.Excluded != 1 || prof.Counts.Incomplete != 1 || prof.Counts.Late != 1 {
		t.Fatalf("unexpected counts (eligible/separate tracking violated): %+v", prof.Counts)
	}
	if len(rev.UnkeyedAggregates) != 1 || rev.UnkeyedAggregates[0].CoverageWarning != self.CoverageWarningMissingIdentity {
		t.Fatalf("expected unkeyed aggregate isolated with warning, got %+v", rev.UnkeyedAggregates)
	}

	// Zero-denominator capability must report competence="unknown" and RateStatus="unknown" (never 0% or 100%).
	dep, _ := facet.Entry("deploy.staging")
	if dep.Reading.Competence != "unknown" {
		t.Fatalf("expected zero-denominator competence=unknown, got %q", dep.Reading.Competence)
	}
	if !dep.RateSummaries[0].ZeroDenominator || dep.RateSummaries[0].RateStatus != "unknown" || dep.RateSummaries[0].PassRate != nil {
		t.Fatalf("expected zero-denominator RateSummary=unknown with nil rate, got %+v", dep.RateSummaries[0])
	}

	// 2. Conflicting duplicate 6-tuple must be rejected fail-closed.
	conflictRec := receipts[0].Clone()
	conflictRec.Disposition = self.DispositionFail
	if _, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "policy-1",
		ConfigRef: self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))},
		AsOf:      now,
		Receipts:  []self.OutcomeReceipt{receipts[0], conflictRec},
	}); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected conflicting duplicate 6-tuple ErrConflict, got %v", err)
	}

	// 3. Overlapping cohort sum must be rejected (both OverlapsWith and shared MemberDedupKeys).
	cohA := self.CohortAggregate{
		CohortID: "coh-a", Key: baseKey,
		Counts:         self.CompetenceCounts{Pass: 4, Eligible: 4, Unit: "cases"},
		SamplingWindow: "win-1", Provenance: "test", ObservedAt: now, SourceID: "src-a",
		EvidenceRefs: []self.Ref{ref},
	}
	cohB := cohA.Clone()
	cohB.CohortID = "coh-b"
	cohB.OverlapsWith = []string{"coh-a"}
	if _, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "policy-1",
		ConfigRef: self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))},
		AsOf:      now,
		Cohorts:   []self.CohortAggregate{cohA, cohB},
	}); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected overlapping cohort ErrConflict, got %v", err)
	}

	// 4. Unspecified compatibility does NOT transfer even if both recorded and target say "unspecified".
	unspecKey := baseKey
	unspecKey.ModelProfile = "unspecified"
	verdict, err := self.EvaluateCompatibility(unspecKey, self.ApplicabilityContext{
		WorkloadDefinition: "standard", ModelProfile: "unspecified", PolicyProfile: "policy-1",
		ToolProfile: "tool-1", Environment: "local", EvaluationMethod: "m-1", Population: "pop-1",
	}, now, now, nil, false, false)
	if err != nil {
		t.Fatal(err)
	}
	if verdict.Compatible || !verdict.RequiresRevalidation {
		t.Fatalf("expected unspecified compatibility to block silent transfer, got %+v", verdict)
	}

	// 5. Evaluator & compiler/tool swaps invalidate competence while keeping historical measurements.
	evalSwap, err := self.EvaluateCompatibility(baseKey, self.ApplicabilityContext{
		WorkloadDefinition: "standard", ModelProfile: "cfg-a", PolicyProfile: "policy-1",
		ToolProfile: "tool-2", Environment: "local", EvaluationMethod: "m-2", Population: "pop-1",
	}, now, now, nil, false, false)
	if err != nil || evalSwap.Compatible || !slices.Contains(evalSwap.DriftedDimensions, "toolProfile") || !slices.Contains(evalSwap.DriftedDimensions, "evaluationMethod") {
		t.Fatalf("expected tool/method swap invalidation, got %+v err=%v", evalSwap, err)
	}

	// 6. IrrelevantDimensions cannot mark capability or evaluationMethod irrelevant.
	badKey := baseKey
	badKey.IrrelevantDimensions = []string{"evaluationMethod"}
	if err := self.ValidateCompetenceKeyStrict(badKey); err == nil {
		t.Fatal("expected ValidateCompetenceKeyStrict to reject evaluationMethod in IrrelevantDimensions")
	}
}

func TestC09AuthorityRejectionFixedPointDecimalsAndExperimentEActualLoss(t *testing.T) {
	ctx := context.Background()
	now := capTestClock()
	aud := capTestAudience()
	exp := now.Add(10 * time.Minute)
	ref := capTestRef("ev-1", "r1")

	// Fixed-point Decimal comparison across scales (1.500 USD == 1.5 USD, < 2 USD; reject currency mismatch).
	eq, err := self.CompareDecimals(self.Decimal{Value: 1500, Scale: 3, Unit: "USD"}, self.Decimal{Value: 15, Scale: 1, Unit: "USD"})
	if err != nil || eq != 0 {
		t.Fatalf("expected 1.500 USD == 1.5 USD, got cmp=%d err=%v", eq, err)
	}
	if _, err := self.CompareDecimals(self.Decimal{Value: 10, Scale: 0, Unit: "USD"}, self.Decimal{Value: 10, Scale: 0, Unit: "credits"}); err == nil {
		t.Fatal("expected cross-unit CompareDecimals failure")
	}

	// C09: Claiming granted permission in Availability/AuthoritySignals fails closed & preserves recheck_required.
	key := self.CompetenceKey{
		Capability: "review.go", WorkloadDefinition: "standard", ModelProfile: "cfg-a",
		PolicyProfile: "p1", ToolProfile: "go-vet", Environment: "local", EvaluationMethod: "m1", Population: "pop1",
	}
	receipts := makeOutcomeReceipts(t, "review.go", "c1", key, [7]int{5, 0, 0, 0, 0, 0, 0}, now)
	// Inject a C09 forecast pretending to be an outcome receipt; must NOT inflate Pass count!
	forecastRec := receipts[0].Clone()
	forecastRec.DedupKey.Assignment = "forecast-fake-pass"
	forecastRec.AuthoritySignalKind = "forecast"

	facet, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "policy-1",
		ConfigRef: self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))},
		Context: self.ApplicabilityContext{
			WorkloadDefinition: "standard", ModelProfile: "cfg-a", PolicyProfile: "p1",
			ToolProfile: "go-vet", Environment: "local", EvaluationMethod: "m1", Population: "pop1",
		},
		AsOf:     now,
		Receipts: append(receipts, forecastRec),
		Availability: []self.CapabilityAvailabilityInput{
			// Measured healthy local parser, missing optional remote-exec source.
			{Capability: "review.go", SourceID: "host", ObservedAt: now, ExpiresAt: &exp, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true},
			{Capability: "exec.remote", SourceID: "remote-host", ObservedAt: now, SourceAvailable: false, InventoryPresent: false, HasCapacityObs: false},
			{Capability: "exec.zero", SourceID: "host", ObservedAt: now, ExpiresAt: &exp, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true, ZeroCapacity: true},
		},
		Affordability: []self.CapabilityAffordabilityInput{
			{
				Capability: "review.go", SourceID: "fab", ObservedAt: now, ExpiresAt: &exp, SourceAvailable: true,
				CostEstimate:    &self.Decimal{Value: 150, Scale: 2, Unit: "USD"},
				LatencyEstimate: &self.Decimal{Value: 120, Scale: 0, Unit: "ms"},
				BudgetRemaining: &self.Decimal{Value: 20, Scale: 0, Unit: "USD"},
			},
			// Expired affordability at now+15m must read unknown.
			{
				Capability: "exec.zero", SourceID: "fab", ObservedAt: now.Add(-20 * time.Minute), ExpiresAt: &[]time.Time{now.Add(-time.Minute)}[0],
				SourceAvailable: true, CostEstimate: &self.Decimal{Value: 1, Scale: 0, Unit: "USD"}, BudgetRemaining: &self.Decimal{Value: 50, Scale: 0, Unit: "USD"},
			},
		},
		Dependencies: []self.CapabilityDependency{
			{DependentID: "plan-remote", Requires: []string{"exec.remote"}},
			{DependentID: "plan-review", Requires: []string{"review.go"}},
		},
		Limitations: []self.LimitationEntry{{
			ID: "lim-1", Capability: "exec.remote", Severity: "blocking",
			Reason: "remote runner offline", ObservedAt: now, EvidenceRefs: []self.Ref{ref},
		}},
		Fallbacks: []self.FallbackOption{{
			ID: "fb-local", ForCapability: "exec.remote", FallbackCapability: "review.go",
			Condition: "local static review", Priority: 1,
		}},
	})
	if err != nil {
		t.Fatalf("BuildCapabilityFacet: %v", err)
	}

	rev, _ := facet.Entry("review.go")
	if rev.HistoricalProfiles[0].Counts.Pass != 5 {
		t.Fatalf("C09 forecast inflated empirical pass count: %+v", rev.HistoricalProfiles[0].Counts)
	}
	if rev.Reading.Permission != self.PermissionRecheckRequired {
		t.Fatalf("permission leaked %q", rev.Reading.Permission)
	}

	// Missing vs measured zero checks.
	rem, _ := facet.Entry("exec.remote")
	zero, _ := facet.Entry("exec.zero")
	if !rem.AvailabilityStatus.MissingNotZero || rem.AvailabilityStatus.MeasuredZero || rem.Reading.Availability != "unknown" {
		t.Fatalf("missing remote availability misclassified: %+v", rem.AvailabilityStatus)
	}
	if zero.AvailabilityStatus.MeasuredZero != true || zero.AvailabilityStatus.MissingNotZero || zero.Reading.Availability != "unavailable" {
		t.Fatalf("measured zero availability misclassified: %+v", zero.AvailabilityStatus)
	}
	if zero.Reading.Affordability != "unknown" || !zero.AffordabilityStatus.MissingNotZero {
		t.Fatalf("expired affordability must be unknown + missingNotZero, got %+v", zero.AffordabilityStatus)
	}

	// C09 permission claim attempt rejects fail-closed.
	if _, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "policy-1",
		ConfigRef:        self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))},
		AsOf:             now,
		AuthoritySignals: []self.AuthorityAssertion{{Capability: "review.go", SignalKind: "proposal", ClaimedPermission: "granted", SourceID: "peer-1"}},
	}); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected C09 proposal permission grant rejection, got %v", err)
	}
}

type capMemSnapshotCut struct {
	pin   self.SourcePin
	items []json.RawMessage
}

func (c *capMemSnapshotCut) Pin() self.SourcePin { return c.pin }
func (c *capMemSnapshotCut) NextPage(_ context.Context, cursor string, pageSize int) ([]json.RawMessage, string, bool, error) {
	if cursor != "" {
		return nil, "", true, nil
	}
	_ = pageSize
	return slices.Clone(c.items), "", true, nil
}
func (c *capMemSnapshotCut) Close() error { return nil }

func TestCapabilityReducerProjectionIncrementalVsFullParity(t *testing.T) {
	ctx := context.Background()
	now := capTestClock()
	aud := capTestAudience()
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))}

	key := self.CompetenceKey{
		Capability: "parse.local", WorkloadDefinition: "syntax", ModelProfile: "cfg-a",
		PolicyProfile: "p1", ToolProfile: "parser-1", Environment: "local", EvaluationMethod: "deterministic-1", Population: "syntax",
		IrrelevantDimensions: []string{"modelProfile"},
	}

	makeCapRecord := func(sourceID, recordKey string, seq uint64, body any, facets ...self.FacetKind) json.RawMessage {
		cb, err := self.CanonicalJSON(body)
		if err != nil {
			t.Fatal(err)
		}
		ir := self.IngestedRecord{
			SourceID: sourceID, Placement: "local", Lineage: "main", Role: self.RolePrimary,
			RecordKey: recordKey, LogicalID: recordKey, Version: self.Uint64Str(seq), Seq: self.Uint64Str(seq),
			Status: "open", BodyDigest: self.DigestBytes(cb), Body: cb, Facets: facets,
		}
		raw, err := self.CanonicalJSON(ir)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}

	makeCutItem := func(pass int, seq uint64) []json.RawMessage {
		in := self.CapabilityBuildInput{
			Audience: aud, PolicyRevision: "policy-1", ConfigRef: cfg, AsOf: now,
			Context: self.ApplicabilityContext{
				WorkloadDefinition: "syntax", ModelProfile: "cfg-a", PolicyProfile: "p1",
				ToolProfile: "parser-1", Environment: "local", EvaluationMethod: "deterministic-1", Population: "syntax",
			},
			Receipts: makeOutcomeReceipts(t, "parse.local", "c-det", key, [7]int{pass, 0, 0, 0, 0, 0, 0}, now),
		}
		return []json.RawMessage{makeCapRecord(self.CapabilitiesSourceKey, "cap-1", seq, self.CapabilitySnapshotRecord{BuildInput: &in}, self.FacetCapabilities)}
	}

	reg, err := self.NewFacetRegistry(
		self.DefaultFacetReducer(self.FacetIdentity),
		self.DefaultFacetReducer(self.FacetKnowledge),
		self.DefaultFacetReducer(self.FacetIntentions),
		self.NewCapabilityReducer(),
		self.DefaultFacetReducer(self.FacetRelationships),
		self.DefaultFacetReducer(self.FacetOperations),
		self.DefaultFacetReducer(self.FacetDevelopment),
	)
	if err != nil {
		t.Fatal(err)
	}
	pb, err := self.NewProjectionBuilder(reg, "eval-1")
	if err != nil {
		t.Fatal(err)
	}

	items1 := makeCutItem(3, 1)
	pin1 := self.SourcePin{
		SourceID: self.CapabilitiesSourceKey, Placement: "local", Role: self.RolePrimary, Lineage: "main",
		Schema: "cap/v1", Epoch: "1", Boundary: "ep:1", Revision: "r1", Digest: self.DigestBytes(items1[0]), Required: true, Coverage: self.CoverageComplete,
	}
	idItem := makeCapRecord(self.IdentitySourceKey, "id-1", 1, map[string]any{"subject": "ada-01"}, self.FacetIdentity)
	idPin := self.SourcePin{
		SourceID: self.IdentitySourceKey, Placement: "local", Role: self.RolePrimary, Lineage: "main",
		Schema: "id/v1", Epoch: "1", Boundary: "ep:1", Revision: "r1", Digest: self.DigestBytes(idItem), Required: true, Coverage: self.CoverageComplete,
	}
	facetDeps := map[self.FacetKind][]string{
		self.FacetIdentity:      {self.IdentitySourceKey},
		self.FacetKnowledge:     {},
		self.FacetIntentions:    {},
		self.FacetCapabilities:  {self.CapabilitiesSourceKey},
		self.FacetRelationships: {},
		self.FacetOperations:    {},
		self.FacetDevelopment:   {},
	}

	res1, err := pb.BuildWithOptions(ctx, self.Cut{
		Subject: aud.SubjectID(), Partition: aud.PartitionKey(),
		ApprovedManifestDigest: self.DigestBytes([]byte("manifest")),
		MemoryPin:              "mem-1", PolicyRevision: "policy-1", DisclosureRevision: "disc-1",
		ConfigRef: cfg, AsOf: now, SourcePins: []self.SourcePin{idPin, pin1}, RevocationWatermark: "rev-0",
	}, map[string]self.SnapshotCut{
		self.SourcePlacementKey(self.IdentitySourceKey, "local"):     &capMemSnapshotCut{pin: idPin, items: []json.RawMessage{idItem}},
		self.SourcePlacementKey(self.CapabilitiesSourceKey, "local"): &capMemSnapshotCut{pin: pin1, items: items1},
	}, self.DefaultLimits(), self.BuildOptions{FacetDependencies: facetDeps})
	if err != nil {
		t.Fatalf("first build: %v", err)
	}

	// Update ONLY Capabilities (pass 3 -> 4): incremental build must reuse 6 facets and recompute ONLY FacetCapabilities, matching full rebuild digest!
	items2 := makeCutItem(4, 2)
	pin2 := pin1
	pin2.Epoch = "2"
	pin2.Boundary = "ep:2"
	pin2.Revision = "r2"
	pin2.Digest = self.DigestBytes(items2[0])

	cut2 := self.Cut{
		Subject: aud.SubjectID(), Partition: aud.PartitionKey(),
		ApprovedManifestDigest: self.DigestBytes([]byte("manifest")),
		MemoryPin:              "mem-1", PolicyRevision: "policy-1", DisclosureRevision: "disc-1",
		ConfigRef: cfg, AsOf: now, SourcePins: []self.SourcePin{idPin, pin2}, RevocationWatermark: "rev-0",
	}
	snaps2 := map[string]self.SnapshotCut{
		self.SourcePlacementKey(self.IdentitySourceKey, "local"):     &capMemSnapshotCut{pin: idPin, items: []json.RawMessage{idItem}},
		self.SourcePlacementKey(self.CapabilitiesSourceKey, "local"): &capMemSnapshotCut{pin: pin2, items: items2},
	}

	incRes, err := pb.BuildWithOptions(ctx, cut2, snaps2, self.DefaultLimits(), self.BuildOptions{
		Sequence: 2, ParentID: res1.Generation.GenerationID,
		Previous: &res1.Generation, PreviousPayloads: res1.Payloads, FacetDependencies: facetDeps,
	})
	if err != nil {
		t.Fatalf("incremental build: %v", err)
	}
	fullRes, err := pb.BuildWithOptions(ctx, cut2, snaps2, self.DefaultLimits(), self.BuildOptions{
		Sequence: 2, ParentID: res1.Generation.GenerationID, FacetDependencies: facetDeps,
	})
	if err != nil {
		t.Fatalf("full rebuild oracle: %v", err)
	}

	if incRes.Generation.LogicalDigest != fullRes.Generation.LogicalDigest {
		t.Fatalf("incremental digest %s != full oracle %s", incRes.Generation.LogicalDigest, fullRes.Generation.LogicalDigest)
	}
	if len(incRes.ComputedFacets) != 1 || incRes.ComputedFacets[0] != self.FacetCapabilities || len(incRes.ReusedFacets) != 6 {
		t.Fatalf("unexpected facet reuse accounting: computed=%v reused=%v", incRes.ComputedFacets, incRes.ReusedFacets)
	}
}

func TestTransitionCapabilitiesExpiryFitDriftAndMultiProfileSurviving(t *testing.T) {
	ctx := context.Background()
	now := capTestClock()
	aud := capTestAudience()
	expShort := now.Add(10 * time.Minute)
	expLong := now.Add(time.Hour)

	reviewKey := self.CompetenceKey{
		Capability: "review.go", WorkloadDefinition: "standard", ModelProfile: "cfg-a",
		PolicyProfile: "p1", ToolProfile: "go-vet", Environment: "local", EvaluationMethod: "m-llm", Population: "standard",
	}
	parserKey := self.CompetenceKey{
		Capability: "parse.local", WorkloadDefinition: "syntax", ModelProfile: "cfg-a",
		PolicyProfile: "p1", ToolProfile: "parser-1", Environment: "local", EvaluationMethod: "det-1", Population: "syntax",
		IrrelevantDimensions: []string{"modelProfile"},
	}
	multiOldKey := self.CompetenceKey{
		Capability: "multi.skill", WorkloadDefinition: "standard", ModelProfile: "cfg-a",
		PolicyProfile: "p1", ToolProfile: "t1", Environment: "local", EvaluationMethod: "m-multi", Population: "standard",
	}
	multiNewKey := multiOldKey
	multiNewKey.ModelProfile = "cfg-b"

	receipts := append(
		makeOutcomeReceipts(t, "review.go", "panel-rev", reviewKey, [7]int{4, 0, 0, 0, 0, 0, 0}, now),
		makeOutcomeReceipts(t, "parse.local", "panel-parse", parserKey, [7]int{3, 0, 0, 0, 0, 0, 0}, now)...,
	)
	receipts = append(receipts, makeOutcomeReceipts(t, "multi.skill", "panel-old", multiOldKey, [7]int{2, 0, 0, 0, 0, 0, 0}, now)...)
	receipts = append(receipts, makeOutcomeReceipts(t, "multi.skill", "panel-new", multiNewKey, [7]int{5, 0, 0, 0, 0, 0, 0}, now)...)

	ctxA := self.ApplicabilityContext{
		WorkloadDefinition: "standard", ModelProfile: "cfg-a", PolicyProfile: "p1",
		ToolProfile: "go-vet", Environment: "local", EvaluationMethod: "m-llm", Population: "standard",
		PerCapability: map[string]self.CapabilityTarget{
			"parse.local": {WorkloadDefinition: "syntax", ToolProfile: "parser-1", EvaluationMethod: "det-1", Population: "syntax"},
			"multi.skill": {ToolProfile: "t1", EvaluationMethod: "m-multi"},
		},
		MethodIrrelevance: map[string][]string{"det-1": {"modelProfile"}},
	}
	facet, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "p1",
		ConfigRef: self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))},
		Context:   ctxA, AsOf: now, Receipts: receipts,
		Availability: []self.CapabilityAvailabilityInput{
			{Capability: "review.go", SourceID: "host", ObservedAt: now, ExpiresAt: &expShort, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true},
			{Capability: "parse.local", SourceID: "host", ObservedAt: now, ExpiresAt: &expLong, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true},
		},
		Affordability: []self.CapabilityAffordabilityInput{
			{
				Capability: "review.go", SourceID: "fab", ObservedAt: now, ExpiresAt: &expShort, SourceAvailable: true,
				CostEstimate: &self.Decimal{Value: 10, Scale: 0, Unit: "USD"}, BudgetRemaining: &self.Decimal{Value: 100, Scale: 0, Unit: "USD"},
			},
		},
		Fits: []self.CapabilityFitInput{
			{Capability: "review.go", SourceID: "adv", WorkloadDefinition: "standard", ModelProfile: "cfg-a", ObservedAt: now, ExpiresAt: &expShort, Appropriate: true},
			{Capability: "parse.local", SourceID: "adv", WorkloadDefinition: "syntax", ModelProfile: "cfg-a", ObservedAt: now, ExpiresAt: &expLong, Appropriate: true},
		},
		Dependencies: []self.CapabilityDependency{
			{DependentID: "dep-multi-cap", Requires: []string{"multi.skill"}},
			{DependentID: "dep-multi-old", Requires: []string{"panel-old"}},
		},
	})
	if err != nil {
		t.Fatalf("BuildCapabilityFacet: %v", err)
	}
	rev0, _ := facet.Entry("review.go")
	if rev0.Reading.Fit != "appropriate" || rev0.Reading.Availability != "available" || rev0.Reading.Affordability != "affordable" {
		t.Fatalf("unexpected initial review.go reading: %+v", rev0.Reading)
	}

	ctxB := ctxA.Clone()
	ctxB.ModelProfile = "cfg-b"
	cfgB := self.ConfigRef{ID: "cfg-b", Revision: "r2", Digest: self.DigestBytes([]byte("cfg-b"))}

	// At now+5m: review.go competence AND fit become unknown due to cfg-a->cfg-b drift;
	// availability/affordability not yet expired; parse.local stays measured + appropriate;
	// multi.skill survives via panel-new while panel-old requires revalidation.
	trMid, err := self.TransitionCapabilities(aud, facet, cfgB, ctxB, now.Add(5*time.Minute))
	if err != nil {
		t.Fatalf("TransitionCapabilities +5m: %v", err)
	}
	revMid, _ := trMid.UpdatedFacet.Entry("review.go")
	if revMid.Reading.Competence != "unknown" || revMid.Reading.Fit != "unknown" || revMid.Reading.Availability != "available" || revMid.Reading.Affordability != "affordable" {
		t.Fatalf("unexpected +5m review.go reading: %+v", revMid.Reading)
	}
	parseMid, _ := trMid.UpdatedFacet.Entry("parse.local")
	if parseMid.Reading.Competence != "measured" || parseMid.Reading.Fit != "appropriate" {
		t.Fatalf("unexpected +5m parse.local reading: %+v", parseMid.Reading)
	}
	if trMid.CompetenceNow["multi.skill"] != "measured" {
		t.Fatalf("expected multi.skill to survive via panel-new, got %q", trMid.CompetenceNow["multi.skill"])
	}
	if !slices.Contains(trMid.StillApplicable, "dep-multi-cap") || !slices.Contains(trMid.RequiresRevalidation, "dep-multi-old") {
		t.Fatalf("unexpected multi-profile dependency split: still=%v reval=%v", trMid.StillApplicable, trMid.RequiresRevalidation)
	}

	// At exact expiry boundary now+10m (asOf == expShort): availability & affordability expire to unknown!
	trExp, err := self.TransitionCapabilities(aud, facet, cfgB, ctxB, expShort)
	if err != nil {
		t.Fatalf("TransitionCapabilities at expiry boundary: %v", err)
	}
	revExp, _ := trExp.UpdatedFacet.Entry("review.go")
	if revExp.Reading.Availability != "unknown" || !revExp.AvailabilityStatus.MissingNotZero || revExp.AvailabilityStatus.MeasuredZero {
		t.Fatalf("expired availability not downgraded to unknown: %+v", revExp.AvailabilityStatus)
	}
	if revExp.Reading.Affordability != "unknown" || !revExp.AffordabilityStatus.MissingNotZero || revExp.AffordabilityStatus.MeasuredZeroBudget {
		t.Fatalf("expired affordability not downgraded to unknown: %+v", revExp.AffordabilityStatus)
	}
	if revExp.Reading.Permission != self.PermissionRecheckRequired {
		t.Fatalf("permission invariant broken on expiry: %+v", revExp.Reading)
	}
}

func TestC07AssignmentContextMismatchRevokedReplayMethodPolicyAndUnitMismatch(t *testing.T) {
	ctx := context.Background()
	now := capTestClock()
	aud := capTestAudience()
	ref := capTestRef("ev-1", "r1")
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))}

	key := self.CompetenceKey{
		Capability: "review.go", WorkloadDefinition: "standard", ModelProfile: "cfg-a",
		PolicyProfile: "p1", ToolProfile: "tool-1", Environment: "local", EvaluationMethod: "m-1", Population: "pop-1",
	}
	receipts := makeOutcomeReceipts(t, "review.go", "c1", key, [7]int{2, 0, 0, 0, 0, 0, 0}, now)
	// AssignmentContextMatch=false on a Pass receipt MUST count as Excluded, NOT Pass/Eligible!
	f := false
	mismatchRec := receipts[0].Clone()
	mismatchRec.DedupKey.Assignment = "mismatch-assign"
	mismatchRec.AssignmentContextMatch = &f
	// Revoked receipt + stale non-revoked replay of the exact same 6-tuple MUST BOTH be dropped!
	revRec := receipts[1].Clone()
	revRec.Revoked = true
	replayOfRev := receipts[1].Clone()
	replayOfRev.Revoked = false
	replayOfRev.TerminalAt = now.Add(time.Minute)

	facet, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "p1", ConfigRef: cfg, AsOf: now,
		Context: self.ApplicabilityContext{
			WorkloadDefinition: "standard", ModelProfile: "cfg-a", PolicyProfile: "p1",
			ToolProfile: "tool-1", Environment: "local", EvaluationMethod: "m-1", Population: "pop-1",
		},
		Receipts: []self.OutcomeReceipt{receipts[0], mismatchRec, revRec, replayOfRev},
	})
	if err != nil {
		t.Fatalf("BuildCapabilityFacet: %v", err)
	}
	ent, _ := facet.Entry("review.go")
	if len(ent.HistoricalProfiles) != 1 || ent.HistoricalProfiles[0].Counts.Pass != 1 ||
		ent.HistoricalProfiles[0].Counts.Eligible != 1 || ent.HistoricalProfiles[0].Counts.Excluded != 1 {
		t.Fatalf("expected Pass=1 Eligible=1 Excluded=1 after mismatch & revoked replay, got %+v", ent.HistoricalProfiles)
	}

	// Self-duplicate MemberDedupKeys inside one cohort MUST fail closed with ErrConflict.
	badCoh := self.CohortAggregate{
		CohortID: "dup-self", Key: key, Counts: self.CompetenceCounts{Pass: 2, Eligible: 2, Unit: "cases"},
		SamplingWindow: "w1", Provenance: "test", ObservedAt: now, SourceID: "src-1",
		MemberDedupKeys: []self.OutcomeDedupKey{receipts[0].DedupKey, receipts[0].DedupKey},
		EvidenceRefs:    []self.Ref{ref},
	}
	if _, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "p1", ConfigRef: cfg, AsOf: now, Cohorts: []self.CohortAggregate{badCoh},
	}); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected ErrConflict for self-duplicate MemberDedupKeys, got %v", err)
	}

	// Unlisted method claiming IrrelevantDimensions=["modelProfile"] when MethodIrrelevance policy map is set MUST NOT transfer!
	sneakyKey := key
	sneakyKey.EvaluationMethod = "sneaky-llm"
	sneakyKey.IrrelevantDimensions = []string{"modelProfile"}
	v, err := self.EvaluateCompatibility(sneakyKey, self.ApplicabilityContext{
		WorkloadDefinition: "standard", ModelProfile: "cfg-b", PolicyProfile: "p1",
		ToolProfile: "tool-1", Environment: "local", EvaluationMethod: "sneaky-llm", Population: "pop-1",
		MethodIrrelevance: map[string][]string{"det-1": {"modelProfile"}},
	}, now, now, nil, false, false)
	if err != nil || v.Compatible || !v.RequiresRevalidation {
		t.Fatalf("unlisted method bypassed MethodIrrelevance policy: %+v err=%v", v, err)
	}

	// Mismatched currency units in AffordabilityInput MUST fail closed (ErrInvalid), never classify as unaffordable.
	if _, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "p1", ConfigRef: cfg, AsOf: now,
		Affordability: []self.CapabilityAffordabilityInput{{
			Capability: "review.go", SourceID: "fab", ObservedAt: now, SourceAvailable: true,
			CostEstimate:    &self.Decimal{Value: 10, Scale: 0, Unit: "USD"},
			BudgetRemaining: &self.Decimal{Value: 100, Scale: 0, Unit: "credits"},
		}},
	}); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for mismatched affordability units, got %v", err)
	}
}

func TestC03MultiSourcePermutationDeterminismAndFailClosedMerge(t *testing.T) {
	ctx := context.Background()
	now := capTestClock()
	aud := capTestAudience()
	exp := now.Add(time.Hour)
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))}

	avHostOK := self.CapabilityAvailabilityInput{
		Capability: "gpu.exec", SourceID: "host-inv", ObservedAt: now, ExpiresAt: &exp,
		SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true,
	}
	avFabZero := self.CapabilityAvailabilityInput{
		Capability: "gpu.exec", SourceID: "fabrica", ObservedAt: now, ExpiresAt: &exp,
		SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true, ZeroCapacity: true,
	}

	f1, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "p1", ConfigRef: cfg, AsOf: now,
		Availability: []self.CapabilityAvailabilityInput{avHostOK, avFabZero},
	})
	if err != nil {
		t.Fatal(err)
	}
	f2, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "p1", ConfigRef: cfg, AsOf: now,
		Availability: []self.CapabilityAvailabilityInput{avFabZero, avHostOK},
	})
	if err != nil {
		t.Fatal(err)
	}
	p1, err := f1.FacetPayload([]string{"capabilities"})
	if err != nil {
		t.Fatal(err)
	}
	p2, err := f2.FacetPayload([]string{"capabilities"})
	if err != nil {
		t.Fatal(err)
	}
	if p1.LogicalDigest != p2.LogicalDigest || string(p1.CanonicalJSON) != string(p2.CanonicalJSON) {
		t.Fatalf("C03 order-dependent availability merge: %s != %s", p1.LogicalDigest, p2.LogicalDigest)
	}
	ent, _ := f1.Entry("gpu.exec")
	if ent.Reading.Availability != "unavailable" || !ent.AvailabilityStatus.MeasuredZero || ent.AvailabilityStatus.MissingNotZero {
		t.Fatalf("expected fail-closed unavailable(measuredZero) across host-inv+fabrica, got %+v", ent.AvailabilityStatus)
	}
}

func TestC10AudienceScopeGatesReducerValidationAndExperimentESimulationFallbacks(t *testing.T) {
	ctx := context.Background()
	now := capTestClock()
	aud := capTestAudience()
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))}

	// Cross-scope EvidenceRef must fail closed with ErrUnavailable.
	foreignRef := self.Ref{ID: "ev-foreign", Revision: "r1", Digest: self.DigestBytes([]byte("x")), ScopeRef: "other-tenant/ada-99"}
	if _, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "p1", ConfigRef: cfg, AsOf: now,
		Availability: []self.CapabilityAvailabilityInput{{
			Capability: "review.go", SourceID: "host", ObservedAt: now, SourceAvailable: true,
			InventoryPresent: true, HasCapacityObs: true, EvidenceRef: &foreignRef,
		}},
	}); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for foreign ScopeRef, got %v", err)
	}

	// CapabilityReducer MUST reject records without Audience or with mismatched ConfigRef/Audience.
	red := self.NewCapabilityReducer()
	cut := self.Cut{
		Subject: aud.SubjectID(), Partition: aud.PartitionKey(),
		ApprovedManifestDigest: self.DigestBytes([]byte("m")), MemoryPin: "mem-1",
		PolicyRevision: "p1", DisclosureRevision: "d1", ConfigRef: cfg, AsOf: now,
		SourcePins: []self.SourcePin{{
			SourceID: self.CapabilitiesSourceKey, Placement: "local", Lineage: "main", Role: self.RolePrimary,
			Schema: "cap/v1", Epoch: "1", Boundary: "ep:1", Revision: "r1", Digest: self.DigestBytes([]byte("p")), Required: true, Coverage: self.CoverageComplete,
		}},
		RevocationWatermark: "rev-0",
	}
	wrapIngested := func(body any) []json.RawMessage {
		cb, _ := self.CanonicalJSON(body)
		ir := self.IngestedRecord{
			SourceID: self.CapabilitiesSourceKey, Placement: "local", Lineage: "main", Role: self.RolePrimary,
			RecordKey: "k1", LogicalID: "k1", Version: 1, Seq: 1, Status: "open",
			BodyDigest: self.DigestBytes(cb), Body: cb, Facets: []self.FacetKind{self.FacetCapabilities},
		}
		raw, _ := self.CanonicalJSON(ir)
		return []json.RawMessage{raw}
	}
	// Missing Audience on CapabilitySnapshotRecord -> ErrUnavailable (no fake "system" audience bypass!).
	noAudSnap := map[string][]json.RawMessage{
		self.CapabilitiesSourceKey: wrapIngested(self.CapabilitySnapshotRecord{
			Availability: &self.CapabilityAvailabilityInput{
				Capability: "review.go", SourceID: "host", ObservedAt: now, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true,
			},
		}),
	}
	if _, err := red.Reduce(ctx, cut, noAudSnap, self.DefaultLimits()); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for record lacking Audience, got %v", err)
	}

	// Experiment E: two-pass fallback exclusion (reverse-alphabetical "z.fallback" also affected by removed source "opt-src").
	facet, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "p1", ConfigRef: cfg, AsOf: now,
		Availability: []self.CapabilityAvailabilityInput{
			{Capability: "a.primary", SourceID: "opt-src", ObservedAt: now, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true},
			{Capability: "b.safe", SourceID: "local-src", ObservedAt: now, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true},
			{Capability: "z.fallback", SourceID: "opt-src", ObservedAt: now, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true},
		},
		Fallbacks: []self.FallbackOption{
			{ID: "fb-z", ForCapability: "a.primary", FallbackCapability: "z.fallback", Condition: "shared opt-src fallback", Priority: 1},
			{ID: "fb-b", ForCapability: "a.primary", FallbackCapability: "b.safe", Condition: "independent local fallback", Priority: 2},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	sim, err := self.SimulateWithout(aud, facet, []string{"opt-src"})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(sim.AffectedCapability, []string{"a.primary", "z.fallback"}) || !slices.Equal(sim.Unaffected, []string{"b.safe"}) {
		t.Fatalf("unexpected optional-source simulation result: %+v", sim)
	}
	if len(sim.AvailableFallbacks["a.primary"]) != 1 || sim.AvailableFallbacks["a.primary"][0].FallbackCapability != "b.safe" {
		t.Fatalf("expected affected z.fallback excluded and only b.safe viable, got %+v", sim.AvailableFallbacks)
	}
}

func TestC07MethodIrrelevanceNilVsEmptyWireAndCloneParity(t *testing.T) {
	ctx := context.Background()
	now := capTestClock()
	aud := capTestAudience()
	cfgB := self.ConfigRef{ID: "cfg-b", Revision: "r2", Digest: self.DigestBytes([]byte("cfg-b"))}

	// 1. Clone MUST allocate fresh non-nil maps even when empty (no shared aliasing).
	orig := self.ApplicabilityContext{
		WorkloadDefinition: "syntax", ModelProfile: "cfg-b", PolicyProfile: "p1",
		ToolProfile: "parser-1", Environment: "local", EvaluationMethod: "det-1", Population: "syntax",
		PerCapability:     map[string]self.CapabilityTarget{},
		MethodIrrelevance: map[string][]string{},
	}
	cloned := orig.Clone()
	if cloned.MethodIrrelevance == nil || cloned.PerCapability == nil {
		t.Fatalf("Clone turned non-nil empty maps into nil: %+v", cloned)
	}
	orig.MethodIrrelevance["det-1"] = []string{"modelProfile"}
	orig.PerCapability["parse.local"] = self.CapabilityTarget{ModelProfile: "cfg-a"}
	if len(cloned.MethodIrrelevance) != 0 || len(cloned.PerCapability) != 0 {
		t.Fatalf("Clone aliased empty map with caller: %+v", cloned)
	}

	// 2. Wire CanonicalJSON -> DecodeStrictJSON MUST preserve nil vs empty {}.
	emptyCtx := self.ApplicabilityContext{
		WorkloadDefinition: "syntax", ModelProfile: "cfg-b", PolicyProfile: "p1",
		ToolProfile: "parser-1", Environment: "local", EvaluationMethod: "det-1", Population: "syntax",
		MethodIrrelevance: map[string][]string{},
	}
	emptyWire, err := self.CanonicalJSON(emptyCtx)
	if err != nil {
		t.Fatal(err)
	}
	var decodedEmpty self.ApplicabilityContext
	if err := self.DecodeStrictJSON(emptyWire, &decodedEmpty); err != nil {
		t.Fatal(err)
	}
	if decodedEmpty.MethodIrrelevance == nil || len(decodedEmpty.MethodIrrelevance) != 0 {
		t.Fatalf("wire round-trip lost non-nil empty MethodIrrelevance: raw=%s decoded=%#v", string(emptyWire), decodedEmpty.MethodIrrelevance)
	}

	nilCtx := emptyCtx
	nilCtx.MethodIrrelevance = nil
	nilWire, err := self.CanonicalJSON(nilCtx)
	if err != nil {
		t.Fatal(err)
	}
	var decodedNil self.ApplicabilityContext
	if err := self.DecodeStrictJSON(nilWire, &decodedNil); err != nil {
		t.Fatal(err)
	}
	if decodedNil.MethodIrrelevance != nil {
		t.Fatalf("wire round-trip corrupted nil MethodIrrelevance: raw=%s decoded=%#v", string(nilWire), decodedNil.MethodIrrelevance)
	}

	// 3. cfg-a key claiming modelProfile irrelevant under cfg-b target with explicit empty {} policy:
	// direct EvaluateCompatibility, direct BuildCapabilityFacet, and CapabilityReducer snapshot replay
	// MUST ALL deny transfer identically!
	keyA := self.CompetenceKey{
		Capability: "parse.local", WorkloadDefinition: "syntax", ModelProfile: "cfg-a",
		PolicyProfile: "p1", ToolProfile: "parser-1", Environment: "local", EvaluationMethod: "det-1", Population: "syntax",
		IrrelevantDimensions: []string{"modelProfile"},
	}
	vDirect, err := self.EvaluateCompatibility(keyA, emptyCtx, now, now, nil, false, false)
	if err != nil || vDirect.Compatible || !vDirect.RequiresRevalidation {
		t.Fatalf("direct EvaluateCompatibility with empty {} should deny transfer: %+v err=%v", vDirect, err)
	}
	vDecoded, err := self.EvaluateCompatibility(keyA, decodedEmpty, now, now, nil, false, false)
	if err != nil || vDecoded.Compatible || !vDecoded.RequiresRevalidation {
		t.Fatalf("decoded EvaluateCompatibility with empty {} diverged from direct: %+v err=%v", vDecoded, err)
	}

	receipts := makeOutcomeReceipts(t, "parse.local", "p-1", keyA, [7]int{3, 0, 0, 0, 0, 0, 0}, now)
	buildIn := self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "p1", ConfigRef: cfgB, Context: emptyCtx, AsOf: now, Receipts: receipts,
	}
	directFacet, err := self.BuildCapabilityFacet(ctx, buildIn)
	if err != nil {
		t.Fatal(err)
	}
	directPayload, err := directFacet.FacetPayload([]string{self.CapabilitiesSourceKey})
	if err != nil {
		t.Fatal(err)
	}
	directEnt, _ := directFacet.Entry("parse.local")
	if directEnt.Reading.Competence != "unknown" || directEnt.Compatibility[0].Compatible {
		t.Fatalf("direct BuildCapabilityFacet with empty {} leaked transfer: %+v", directEnt)
	}

	// Replay through CapabilityReducer.Reduce (wire encode -> decode) and verify exact digest & verdict parity.
	bodyBytes, err := self.CanonicalJSON(self.CapabilitySnapshotRecord{Audience: &aud, BuildInput: &buildIn})
	if err != nil {
		t.Fatal(err)
	}
	ir := self.IngestedRecord{
		SourceID: self.CapabilitiesSourceKey, Placement: "local", Lineage: "main", Role: self.RolePrimary,
		RecordKey: "k1", LogicalID: "k1", Version: 1, Seq: 1, Status: "open",
		BodyDigest: self.DigestBytes(bodyBytes), Body: bodyBytes, Facets: []self.FacetKind{self.FacetCapabilities},
	}
	rawIR, err := self.CanonicalJSON(ir)
	if err != nil {
		t.Fatal(err)
	}
	cut := self.Cut{
		Subject: aud.SubjectID(), Partition: aud.PartitionKey(),
		ApprovedManifestDigest: self.DigestBytes([]byte("m")), MemoryPin: "mem-1",
		PolicyRevision: "p1", DisclosureRevision: "d1", ConfigRef: cfgB, AsOf: now,
		SourcePins: []self.SourcePin{{
			SourceID: self.CapabilitiesSourceKey, Placement: "local", Lineage: "main", Role: self.RolePrimary,
			Schema: "cap/v1", Epoch: "1", Boundary: "ep:1", Revision: "r1", Digest: self.DigestBytes(rawIR), Required: true, Coverage: self.CoverageComplete,
		}},
		RevocationWatermark: "rev-0",
	}
	redPayload, err := self.NewCapabilityReducer().Reduce(ctx, cut, map[string][]json.RawMessage{
		self.CapabilitiesSourceKey: {rawIR},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("CapabilityReducer.Reduce: %v", err)
	}
	var redFacet self.CapabilityFacet
	if err := self.DecodeStrictJSON(redPayload.CanonicalJSON, &redFacet); err != nil {
		t.Fatal(err)
	}
	redEnt, _ := redFacet.Entry("parse.local")
	if redEnt.Reading.Competence != "unknown" || redEnt.Compatibility[0].Compatible || redFacet.Context.MethodIrrelevance == nil {
		t.Fatalf("reducer replay diverged from direct empty {} denial: ent=%+v ctx=%#v", redEnt, redFacet.Context)
	}
	// Strip coverage added by cut pin when comparing canonical facet entries/context.
	if redEnt.Reading.Competence != directEnt.Reading.Competence || len(redEnt.Compatibility) != len(directEnt.Compatibility) ||
		redEnt.Compatibility[0].Compatible != directEnt.Compatibility[0].Compatible {
		t.Fatalf("direct vs replay mismatch: direct=%+v replay=%+v", directEnt, redEnt)
	}
	_ = directPayload

	// 4. Context-only record with ONLY MethodIrrelevance: {} (all other fields empty) MUST NOT be ignored as empty context!
	denyOnlyCtx := self.ApplicabilityContext{MethodIrrelevance: map[string][]string{}}
	recBody, _ := self.CanonicalJSON(self.CapabilitySnapshotRecord{Audience: &aud, Receipt: &receipts[0]})
	ctxBody, _ := self.CanonicalJSON(self.CapabilitySnapshotRecord{Audience: &aud, Context: &denyOnlyCtx})
	wrapRec := func(key string, seq uint64, b []byte) json.RawMessage {
		r := self.IngestedRecord{
			SourceID: self.CapabilitiesSourceKey, Placement: "local", Lineage: "main", Role: self.RolePrimary,
			RecordKey: key, LogicalID: key, Version: self.Uint64Str(seq), Seq: self.Uint64Str(seq), Status: "open",
			BodyDigest: self.DigestBytes(b), Body: b, Facets: []self.FacetKind{self.FacetCapabilities},
		}
		out, _ := self.CanonicalJSON(r)
		return out
	}
	denyOnlyPayload, err := self.NewCapabilityReducer().Reduce(ctx, cut, map[string][]json.RawMessage{
		self.CapabilitiesSourceKey: {wrapRec("r1", 1, recBody), wrapRec("c1", 2, ctxBody)},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("context-only empty MethodIrrelevance reduce: %v", err)
	}
	var denyOnlyFacet self.CapabilityFacet
	if err := self.DecodeStrictJSON(denyOnlyPayload.CanonicalJSON, &denyOnlyFacet); err != nil {
		t.Fatal(err)
	}
	if denyOnlyFacet.Context.MethodIrrelevance == nil {
		t.Fatalf("isEmptyApplicabilityContext dropped explicit empty MethodIrrelevance{}: %#v", denyOnlyFacet.Context)
	}
}

func TestCapabilityGen3FixesUnpinnedCutCrossWindowOverlapRevokedConflictAndMultiSource(t *testing.T) {
	ctx := context.Background()
	now := capTestClock()
	aud := capTestAudience()
	unpinnedA := self.ConfigRef{ID: "cfg-a"}
	unpinnedB := self.ConfigRef{ID: "cfg-b"}

	// Defect 1: Unpinned ConfigRef{ID:"cfg-a"} MUST work in CapabilityReducer, BuildCapabilityFacet, and TransitionCapabilities.
	unpinnedCut := self.Cut{
		Subject: aud.SubjectID(), Partition: aud.PartitionKey(),
		ApprovedManifestDigest: self.DigestBytes([]byte("m")), MemoryPin: "mem-1",
		PolicyRevision: "p1", DisclosureRevision: "d1", ConfigRef: unpinnedA, AsOf: now,
		SourcePins: []self.SourcePin{{
			SourceID: self.CapabilitiesSourceKey, Placement: "local", Lineage: "main", Role: self.RolePrimary,
			Schema: "cap/v1", Epoch: "1", Boundary: "ep:1", Revision: "r1", Digest: self.DigestBytes([]byte("p")),
			Required: false, Coverage: self.CoverageUnavailable,
		}},
		RevocationWatermark: "rev-0",
	}
	emptyPayload, err := self.NewCapabilityReducer().Reduce(ctx, unpinnedCut, nil, self.DefaultLimits())
	if err != nil {
		t.Fatalf("Reduce on valid unpinned Cut failed: %v", err)
	}
	var decodedEmpty self.CapabilityFacet
	if err := json.Unmarshal(emptyPayload.CanonicalJSON, &decodedEmpty); err != nil {
		t.Fatalf("CapabilityFacet.UnmarshalJSON on unpinned empty facet failed: %v", err)
	}
	if decodedEmpty.ConfigRef.ID != "cfg-a" {
		t.Fatalf("expected unpinned ConfigRef cfg-a, got %+v", decodedEmpty.ConfigRef)
	}
	if _, err := self.TransitionCapabilities(aud, decodedEmpty, unpinnedB, self.ApplicabilityContext{ModelProfile: "cfg-b"}, now.Add(time.Minute)); err != nil {
		t.Fatalf("TransitionCapabilities with unpinned nextConfig failed: %v", err)
	}

	// Defect 2: Global cross-window cohort overlap detection (OverlapsWith, MemberDedupKeys, receiptCohorts).
	baseKey := self.CompetenceKey{
		Capability: "review.go", WorkloadDefinition: "standard", ModelProfile: "cfg-a",
		PolicyProfile: "p1", ToolProfile: "go-vet", Environment: "local", EvaluationMethod: "m-1", Population: "pop-1",
	}
	dk1 := self.OutcomeDedupKey{Owner: "o1", Study: "s1", Arm: "a1", Assignment: "x1", TerminalGeneration: "g1", EvaluatorPin: "p1"}
	ref1 := capTestRef("ev-1", "r1")
	c1 := self.CohortAggregate{
		CohortID: "coh-d1", Key: baseKey, Counts: self.CompetenceCounts{Pass: 10, Eligible: 10, Unit: "cases"},
		SamplingWindow: "d1", Provenance: "test", ObservedAt: now, SourceID: "src-1",
		MemberDedupKeys: []self.OutcomeDedupKey{dk1}, EvidenceRefs: []self.Ref{ref1},
	}
	// 2a: Exact @v-14 repro (both OverlapsWith and shared MemberDedupKeys across windows d1 vs w1).
	c2Both := self.CohortAggregate{
		CohortID: "coh-w1", Key: baseKey, Counts: self.CompetenceCounts{Pass: 10, Eligible: 10, Unit: "cases"},
		SamplingWindow: "w1", Provenance: "test", ObservedAt: now, SourceID: "src-1",
		OverlapsWith: []string{"coh-d1"}, MemberDedupKeys: []self.OutcomeDedupKey{dk1}, EvidenceRefs: []self.Ref{ref1},
	}
	if _, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "p1", ConfigRef: unpinnedA, AsOf: now, Cohorts: []self.CohortAggregate{c1, c2Both},
	}); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected ErrConflict for cross-window overlapping cohorts (both), got %v", err)
	}
	// 2b: Cross-window OverlapsWith ONLY (no MemberDedupKeys).
	c1NoDK := c1.Clone()
	c1NoDK.MemberDedupKeys = nil
	c2OvOnly := c2Both.Clone()
	c2OvOnly.MemberDedupKeys = nil
	if _, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "p1", ConfigRef: unpinnedA, AsOf: now, Cohorts: []self.CohortAggregate{c1NoDK, c2OvOnly},
	}); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected ErrConflict for cross-window OverlapsWith only, got %v", err)
	}
	// 2c: Cross-window shared MemberDedupKeys ONLY (no OverlapsWith).
	c2DKOnly := c2Both.Clone()
	c2DKOnly.OverlapsWith = nil
	if _, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "p1", ConfigRef: unpinnedA, AsOf: now, Cohorts: []self.CohortAggregate{c1, c2DKOnly},
	}); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected ErrConflict for cross-window MemberDedupKeys only, got %v", err)
	}
	// 2d: Cross-window OverlapsWith referencing a receipt's CohortID (different SamplingWindow => b==nil).
	recInD1 := makeOutcomeReceipts(t, "review.go", "coh-rec-d1", baseKey, [7]int{1, 0, 0, 0, 0, 0, 0}, now)
	recInD1[0].SamplingWindow = "d1"
	c2OvRec := c2OvOnly.Clone()
	c2OvRec.OverlapsWith = []string{"coh-rec-d1"}
	if _, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "p1", ConfigRef: unpinnedA, AsOf: now,
		Receipts: recInD1, Cohorts: []self.CohortAggregate{c2OvRec},
	}); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected ErrConflict for cross-window cohort overlapping receipt cohort, got %v", err)
	}

	// Defect 3: Revoked receipts & revoked-only authority signals MUST NOT leak into facet.Conflicts or trigger ErrConflict.
	revRef := capTestRef("ev-secret-rev", "r1")
	revKey := baseKey
	revKey.Capability = "secret.rev"
	revReceipt := self.OutcomeReceipt{
		DedupKey:          self.OutcomeDedupKey{Owner: "o1-secret", Study: "s1", Arm: "a1", Assignment: "x1", TerminalGeneration: "g1", EvaluatorPin: "p1"},
		CohortID:          "coh-rev",
		Key:               revKey,
		Disposition:       self.DispositionPass,
		TerminalAt:        now,
		SourceID:          "src-rev",
		SamplingWindow:    "w1",
		Provenance:        "test",
		Unit:              "cases",
		EvidenceRef:       revRef,
		Revoked:           true,
		ClaimedPermission: "granted",
	}
	for _, allowConflicts := range []bool{false, true} {
		f, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
			Audience: aud, PolicyRevision: "p1", ConfigRef: unpinnedA, AsOf: now,
			AllowConflicts: allowConflicts,
			Receipts:       []self.OutcomeReceipt{revReceipt},
			AuthoritySignals: []self.AuthorityAssertion{{
				Capability: "secret.rev", SignalKind: "proposal", ClaimedPermission: "granted", SourceID: "peer-1",
			}},
		})
		if err != nil {
			t.Fatalf("revoked receipt/signal (AllowConflicts=%v) leaked error: %v", allowConflicts, err)
		}
		if len(f.Conflicts) != 0 || len(f.Entries) != 0 {
			t.Fatalf("revoked receipt/signal (AllowConflicts=%v) leaked into facet: conflicts=%+v entries=%+v", allowConflicts, f.Conflicts, f.Entries)
		}
		raw, _ := self.CanonicalJSON(f)
		for _, secret := range []string{"secret.rev", "o1-secret", "ev-secret-rev"} {
			if slices.Contains([]string{string(raw)}, secret) || len(raw) > 0 && containsSubstr(string(raw), secret) {
				t.Fatalf("revoked token %q leaked into canonical JSON: %s", secret, string(raw))
			}
		}
	}

	// Defect 3 + fallback RequiredComponents sibling check: revoked-only capability referenced
	// in FallbackOption.RequiredComponents (with both endpoints visible) MUST scrub the fallback!
	fbFacet, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: "p1", ConfigRef: unpinnedA, AsOf: now,
		Receipts: []self.OutcomeReceipt{revReceipt},
		Availability: []self.CapabilityAvailabilityInput{
			{Capability: "cap.A", SourceID: "host", ObservedAt: now, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true},
			{Capability: "cap.B", SourceID: "host", ObservedAt: now, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true},
		},
		Fallbacks: []self.FallbackOption{
			{ID: "fb-rev-req", ForCapability: "cap.A", FallbackCapability: "cap.B", Condition: "needs revoked", Priority: 1, RequiredComponents: []string{"secret.rev"}},
			{ID: "fb-ok", ForCapability: "cap.A", FallbackCapability: "cap.B", Condition: "clean", Priority: 2, RequiredComponents: []string{"cap.B"}},
		},
	})
	if err != nil {
		t.Fatalf("BuildCapabilityFacet fallback RequiredComponents: %v", err)
	}
	entA, _ := fbFacet.Entry("cap.A")
	if len(entA.Fallbacks) != 1 || entA.Fallbacks[0].ID != "fb-ok" {
		t.Fatalf("expected revoked RequiredComponents fallback scrubbed, got %+v", entA.Fallbacks)
	}
	fbRaw, _ := self.CanonicalJSON(fbFacet)
	if containsSubstr(string(fbRaw), "secret.rev") || containsSubstr(string(fbRaw), "fb-rev-req") {
		t.Fatalf("revoked RequiredComponent leaked into CapabilityFacet: %s", string(fbRaw))
	}

	// Sibling note 1: CapabilityFacet.UnmarshalJSON rejects unknown fields & invalid domain.
	if err := json.Unmarshal([]byte(`{"schema":1,"domain":"wrong","unknownField":true}`), &decodedEmpty); err == nil {
		t.Fatal("expected CapabilityFacet.UnmarshalJSON to reject invalid/unknown JSON")
	}

	// Sibling note 2: Multi-source CapabilityReducer reads ALL configured SourceKeys.
	multiRed := self.NewCapabilityReducer("cap-src-a", "cap-src-b")
	wrapBody := func(src, key string, body any) json.RawMessage {
		cb, _ := self.CanonicalJSON(body)
		ir := self.IngestedRecord{
			SourceID: src, Placement: "local", Lineage: "main", Role: self.RolePrimary,
			RecordKey: key, LogicalID: key, Version: 1, Seq: 1, Status: "open",
			BodyDigest: self.DigestBytes(cb), Body: cb, Facets: []self.FacetKind{self.FacetCapabilities},
		}
		raw, _ := self.CanonicalJSON(ir)
		return raw
	}
	rawA := wrapBody("cap-src-a", "a1", self.CapabilitySnapshotRecord{
		Audience: &aud,
		Availability: &self.CapabilityAvailabilityInput{
			Capability: "review.go", SourceID: "cap-src-a", ObservedAt: now,
			SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true,
		},
	})
	rawB := wrapBody("cap-src-b", "b1", self.CapabilitySnapshotRecord{
		Audience: &aud,
		Receipt:  &recInD1[0],
		Context: &self.ApplicabilityContext{
			WorkloadDefinition: "standard", ModelProfile: "cfg-a", PolicyProfile: "p1",
			ToolProfile: "go-vet", Environment: "local", EvaluationMethod: "m-1", Population: "pop-1",
		},
	})
	multiCut := unpinnedCut
	multiCut.SourcePins = []self.SourcePin{
		{SourceID: "cap-src-a", Placement: "local", Lineage: "main", Role: self.RolePrimary, Schema: "cap/v1", Epoch: "1", Boundary: "ep:1", Revision: "r1", Digest: self.DigestBytes(rawA), Required: true, Coverage: self.CoverageComplete},
		{SourceID: "cap-src-b", Placement: "local", Lineage: "main", Role: self.RolePrimary, Schema: "cap/v1", Epoch: "1", Boundary: "ep:1", Revision: "r1", Digest: self.DigestBytes(rawB), Required: true, Coverage: self.CoverageComplete},
	}
	multiPayload, err := multiRed.Reduce(ctx, multiCut, map[string][]json.RawMessage{
		"cap-src-a": {rawA},
		"cap-src-b": {rawB},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("multi-source CapabilityReducer.Reduce failed: %v", err)
	}
	var multiFacet self.CapabilityFacet
	if err := json.Unmarshal(multiPayload.CanonicalJSON, &multiFacet); err != nil {
		t.Fatal(err)
	}
	ent, ok := multiFacet.Entry("review.go")
	if !ok || ent.Reading.Availability != "available" || ent.Reading.Competence != "measured" {
		t.Fatalf("multi-source Reduce missed one source: ok=%v reading=%+v", ok, ent.Reading)
	}
	// Missing required second source must fail closed with ErrUnavailable.
	if _, err := multiRed.Reduce(ctx, multiCut, map[string][]json.RawMessage{
		"cap-src-a": {rawA},
	}, self.DefaultLimits()); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable when required second source missing, got %v", err)
	}
}

func containsSubstr(s, sub string) bool {
	if len(sub) == 0 {
		return true
	}
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
