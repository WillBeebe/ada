package reflectionpolicy_test

import (
	"crypto/sha256"
	"encoding/hex"
	"math"
	"os"
	"testing"

	"github.com/WillBeebe/ada/self/internal/reflectionpolicy"
)

func TestFariSourceDigestLock(t *testing.T) {
	raw, err := os.ReadFile("reflection.fari")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	got := hex.EncodeToString(sum[:])
	if got != reflectionpolicy.FariSourceDigest {
		t.Fatalf("reflection.fari digest %s != locked %s; run go generate ./self/internal/reflectionpolicy", got, reflectionpolicy.FariSourceDigest)
	}
	if reflectionpolicy.FariModule != "reflectionpolicy" || reflectionpolicy.FariEdition != "fari 5" || reflectionpolicy.FariTarget != "go_lib" {
		t.Fatalf("unexpected Fari metadata: module=%q edition=%q target=%q",
			reflectionpolicy.FariModule, reflectionpolicy.FariEdition, reflectionpolicy.FariTarget)
	}
}

func validBounds() reflectionpolicy.PolicyBoundsInput {
	return reflectionpolicy.PolicyBoundsInput{
		ReflectionEnabled:       true,
		HasRevision:             true,
		HasPopulation:           true,
		HasAlertMetric:          true,
		MinWindows:              2,
		WindowSize:              10,
		MinEligiblePerWindow:    8,
		MinFailuresPerWindow:    3,
		CooldownSeconds:         60,
		CostWindowSeconds:       3600,
		MaxRecursionDepth:       1,
		MaxWindowCost:           100,
		MaxOpenQuestions:        16,
		MaxJournalEntries:       128,
		MaxProposalsPerQuestion: 8,
		MaxWakesPerWindow:       16,
	}
}

func TestEvaluateBoundsFailClosedOnMissingOrZero(t *testing.T) {
	if dec, err := reflectionpolicy.TryEvaluateBounds(validBounds()); err != nil || !dec.Enabled {
		t.Fatalf("validBounds failed: %+v err=%v", dec, err)
	}
	mutators := []struct {
		name string
		fn   func(*reflectionpolicy.PolicyBoundsInput)
	}{
		{"flag_off", func(b *reflectionpolicy.PolicyBoundsInput) { b.ReflectionEnabled = false }},
		{"no_rev", func(b *reflectionpolicy.PolicyBoundsInput) { b.HasRevision = false }},
		{"no_pop", func(b *reflectionpolicy.PolicyBoundsInput) { b.HasPopulation = false }},
		{"no_metric", func(b *reflectionpolicy.PolicyBoundsInput) { b.HasAlertMetric = false }},
		{"min_windows_0", func(b *reflectionpolicy.PolicyBoundsInput) { b.MinWindows = 0 }},
		{"min_windows_1", func(b *reflectionpolicy.PolicyBoundsInput) { b.MinWindows = 1 }},
		{"window_size_0", func(b *reflectionpolicy.PolicyBoundsInput) { b.WindowSize = 0 }},
		{"min_eligible_0", func(b *reflectionpolicy.PolicyBoundsInput) { b.MinEligiblePerWindow = 0 }},
		{"min_failures_0", func(b *reflectionpolicy.PolicyBoundsInput) { b.MinFailuresPerWindow = 0 }},
		{"cooldown_0", func(b *reflectionpolicy.PolicyBoundsInput) { b.CooldownSeconds = 0 }},
		{"cost_window_0", func(b *reflectionpolicy.PolicyBoundsInput) { b.CostWindowSeconds = 0 }},
		{"recursion_0", func(b *reflectionpolicy.PolicyBoundsInput) { b.MaxRecursionDepth = 0 }},
		{"window_cost_0", func(b *reflectionpolicy.PolicyBoundsInput) { b.MaxWindowCost = 0 }},
		{"open_q_0", func(b *reflectionpolicy.PolicyBoundsInput) { b.MaxOpenQuestions = 0 }},
		{"journal_0", func(b *reflectionpolicy.PolicyBoundsInput) { b.MaxJournalEntries = 0 }},
		{"proposals_0", func(b *reflectionpolicy.PolicyBoundsInput) { b.MaxProposalsPerQuestion = 0 }},
		{"wakes_0", func(b *reflectionpolicy.PolicyBoundsInput) { b.MaxWakesPerWindow = 0 }},
		{"eligible_gt_size", func(b *reflectionpolicy.PolicyBoundsInput) { b.MinEligiblePerWindow = 11 }},
		{"fail_gt_eligible", func(b *reflectionpolicy.PolicyBoundsInput) { b.MinFailuresPerWindow = 9 }},
		{"open_gt_journal", func(b *reflectionpolicy.PolicyBoundsInput) { b.MaxOpenQuestions = 200 }},
		{"recursion_gt_32", func(b *reflectionpolicy.PolicyBoundsInput) { b.MaxRecursionDepth = 33 }},
	}
	for _, tc := range mutators {
		b := validBounds()
		tc.fn(&b)
		if dec, err := reflectionpolicy.TryEvaluateBounds(b); err != nil || dec.Enabled {
			t.Fatalf("%s: expected disabled, got %+v err=%v", tc.name, dec, err)
		}
	}
}

func TestClassifyTriggerAndOutcome(t *testing.T) {
	for _, ok := range []string{"owner_outcome", "discrepancy_window", "verified_evidence", "operator_direction", "bounded_due_condition"} {
		if c, err := reflectionpolicy.TryClassifyTrigger(ok); err != nil || c.Tag != "TriggerAllowed" {
			t.Fatalf("trigger %q = %+v err=%v, want TriggerAllowed", ok, c, err)
		}
	}
	for _, selfKind := range []string{"proposal", "reading", "wake", "reflection_result", "question", "hypothesis", "forecast", "self_output"} {
		if c, err := reflectionpolicy.TryClassifyTrigger(selfKind); err != nil || c.Tag != "TriggerSelfGenerated" {
			t.Fatalf("trigger %q = %+v err=%v, want TriggerSelfGenerated", selfKind, c, err)
		}
	}
	for _, unk := range []string{"", "unknown", "cron"} {
		if c, err := reflectionpolicy.TryClassifyTrigger(unk); err != nil || c.Tag != "TriggerUnknown" {
			t.Fatalf("trigger %q = %+v err=%v, want TriggerUnknown", unk, c, err)
		}
	}
	if oc, err := reflectionpolicy.TryClassifyOutcome("abstain"); err != nil || !oc.Valid || !oc.Eligible || !oc.Abstain || oc.Failure {
		t.Fatalf("abstain outcome = %+v err=%v", oc, err)
	}
	if oc, err := reflectionpolicy.TryClassifyOutcome("excluded"); err != nil || !oc.Valid || oc.Eligible {
		t.Fatalf("excluded outcome = %+v err=%v", oc, err)
	}
	if oc, err := reflectionpolicy.TryClassifyOutcome("bogus"); err != nil || oc.Valid {
		t.Fatalf("bogus outcome = %+v err=%v", oc, err)
	}
}

func TestEvaluateDiscrepancyExperimentD(t *testing.T) {
	base := func(w1e, w1f, w2e, w2f uint32) reflectionpolicy.DiscrepancyInput {
		return reflectionpolicy.DiscrepancyInput{
			BoundsEnabled: true, Disjoint: true, AllTerminal: true, AllOwnerDeduplicated: true,
			PopulationMatches: true, CountsConsistent: true, WindowSize: 10, MinEligible: 8, MinFailures: 3,
			W1Total: 10, W1Eligible: w1e, W1Failures: w1f, W2Total: 10, W2Eligible: w2e, W2Failures: w2f,
		}
	}
	if d, err := reflectionpolicy.TryEvaluateDiscrepancy(base(10, 3, 10, 4)); err != nil || !d.Alert || d.Abstain {
		t.Fatalf("3&4: %+v err=%v", d, err)
	}
	if d, err := reflectionpolicy.TryEvaluateDiscrepancy(base(10, 3, 10, 2)); err != nil || d.Alert || !d.Abstain {
		t.Fatalf("3&2: %+v err=%v", d, err)
	}
	if d, err := reflectionpolicy.TryEvaluateDiscrepancy(base(7, 3, 10, 4)); err != nil || d.Alert || !d.InsufficientSample {
		t.Fatalf("7 eligible: %+v err=%v", d, err)
	}
	ov := base(10, 3, 10, 4)
	ov.Disjoint = false
	if d, err := reflectionpolicy.TryEvaluateDiscrepancy(ov); err != nil || d.Alert || d.Diagnostic != "incompatible" {
		t.Fatalf("overlap: %+v err=%v", d, err)
	}
}

func TestTriggerGateProposalAndWakeInvariants(t *testing.T) {
	// Cost overflow guard on uint64.
	g := reflectionpolicy.TriggerGateInput{
		BoundsEnabled: true, TriggerKind: "discrepancy_window", ScopeExactMatch: true,
		HasAdmittedObjective: true, MaxRecursionDepth: 1, MaxOpenQuestions: 10,
		MaxJournalEntries: 20, WindowCostSpent: math.MaxUint64 - 5, EstimatedCost: 10, MaxWindowCost: math.MaxUint64,
	}
	if dec, err := reflectionpolicy.TryEvaluateTriggerGate(g); err != nil || dec.Admit || dec.Diagnostic != "budget_exceeded" {
		t.Fatalf("overflow cost guard: %+v err=%v", dec, err)
	}

	// Proposal invariants: never increases_evidence, triggers_reflection, triggers_effect, or grants_authority.
	p := reflectionpolicy.ProposalInput{
		BoundsEnabled: true, ScopeExactMatch: true, QuestionExists: true, QuestionOpen: true,
		Origin: "hypothesized", MaxProposalsPerQuestion: 4, MaxJournalEntries: 20, HasContent: true,
	}
	if dec, err := reflectionpolicy.TryEvaluateProposal(p); err != nil || !dec.Admit || dec.Disposition != "hypothesized" ||
		dec.IncreasesEvidence || dec.TriggersReflection || dec.TriggersEffect || dec.GrantsAuthority {
		t.Fatalf("valid proposal: %+v err=%v", dec, err)
	}
	p.Origin = "observed"
	if dec, err := reflectionpolicy.TryEvaluateProposal(p); err != nil || dec.Admit {
		t.Fatalf("observed origin accepted: %+v err=%v", dec, err)
	}

	// Wake blocks self-trigger and coalesces duplicates.
	w := reflectionpolicy.WakeGateInput{
		BoundsEnabled: true, SubjectExactMatch: true, TriggerKind: "proposal", MaxWakesPerWindow: 4,
	}
	if dec, err := reflectionpolicy.TryEvaluateWake(w); err != nil || dec.Emit || !dec.SelfTriggerBlocked {
		t.Fatalf("self-trigger wake: %+v err=%v", dec, err)
	}
	w.TriggerKind = "discrepancy_window"
	w.IsDuplicateDedupKey = true
	if dec, err := reflectionpolicy.TryEvaluateWake(w); err != nil || dec.Emit || !dec.Coalesce {
		t.Fatalf("dup wake: %+v err=%v", dec, err)
	}
}
