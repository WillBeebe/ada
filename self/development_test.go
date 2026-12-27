package self_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/ada/self"
)

func devTestAudience(task string) self.Audience {
	return self.Audience{
		Tenant:       "synth-tenant",
		Subject:      "ada-01",
		Principal:    "op-reviewer",
		Conversation: "conv-dev-1",
		Purpose:      "development_review",
		Task:         task,
	}
}

func devTestRef(id, rev, scope string) *self.Ref {
	return &self.Ref{
		ID:       id,
		Revision: rev,
		Digest:   self.DigestBytes([]byte("synth:" + id + ":" + rev)),
		ScopeRef: scope,
	}
}

func devTestCut(aud self.Audience, cfg self.ConfigRef, asOf time.Time, pins ...self.SourcePin) self.Cut {
	return self.Cut{
		Subject:                aud.SubjectID(),
		Partition:              aud.PartitionKey(),
		ApprovedManifestDigest: self.DigestBytes([]byte("manifest-v1")),
		MemoryPin:              "mem-pin-1",
		PolicyRevision:         "pol-dev-1",
		DisclosureRevision:     "disc-1",
		ConfigRef:              cfg,
		AsOf:                   asOf.UTC(),
		SourcePins:             pins,
		RevocationWatermark:    "rev:v1:0:none",
	}
}

func devTestStudySpec(aud self.Audience, id string, at time.Time) self.ProposedStudySpec {
	pk := aud.PartitionKey()
	return self.ProposedStudySpec{
		Schema:              self.SchemaVersion,
		ID:                  id,
		Audience:            aud,
		QuestionRef:         devTestRef("q-"+id, "r1", pk),
		ProposalRef:         devTestRef("prop-"+id, "r1", pk),
		ControlRef:          "ctrl-cfg-a-v1",
		TreatmentRef:        "trt-cfg-b-v1",
		AssignmentEpoch:     "epoch-2026-q1",
		WorkloadDefinition:  "review.go/standard",
		EvidencePermissions: []string{"lbl-synth-eval"},
		Metrics:             []string{"pass_rate", "wtu_consumed_est"},
		StopRules:           []string{"hard_error_spike_gt_5pp", "max_trials_40"},
		BudgetCeiling:       &self.Decimal{Value: 2500, Scale: 2, Unit: "USD"},
		EvaluatorPin:        "eval-pin-v1",
		HoldoutIdentity:     "holdout-panel-2026-01",
		RollbackCriteria:    "revert to ctrl-cfg-a-v1 on error_delta > 0.02",
		HumanReviewOnly:     true,
		ProposedAt:          at.UTC(),
	}
}

func TestDevelopmentAllEightStagesDistinctAndLifecycle(t *testing.T) {
	ctx := context.Background()
	aud := devTestAudience("task-dev-lifecycle")
	pk := aud.PartitionKey()
	t0 := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	cfgA := self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a-r1"))}
	cfgB := self.ConfigRef{ID: "cfg-b", Revision: "r2", Digest: self.DigestBytes([]byte("cfg-b-r2"))}

	cPilot := devTestRef("claim-pilot", "r1", pk)
	cNarrow := devTestRef("claim-narrow", "r2", pk)
	cAdopt := devTestRef("claim-adopt", "r3", pk)
	cOld := devTestRef("claim-old", "r1", pk)
	cNew := devTestRef("claim-new", "r2", pk)
	cWithdrawn := devTestRef("claim-withdrawn", "r1", pk)

	records := []self.DevelopmentRecordInput{
		// 1. proposed (human-review candidate, never verified)
		{
			Audience: aud,
			Entry: self.DevelopmentEntry{
				Schema: self.SchemaVersion, ID: "dev-01-proposed", Stage: self.DevProposed,
				ChangeReason: "proposed controlled check for narrowed review strategy",
				ConfigRef:    cfgA, ObservedAt: t0,
			},
			Outcome: self.DevelopmentOutcome{
				SourceID: self.TatrixSourceKey, ProvenanceMode: self.DevProvenanceProposalOnly,
				Disposition: self.DevDispositionProposed, VerifiedIndependent: false,
			},
			FromProposalOrForecast: true,
		},
		// 2. tested (pilot pass -> later superseded by narrowed finding)
		{
			Audience: aud,
			Entry: self.DevelopmentEntry{
				Schema: self.SchemaVersion, ID: "dev-02-pilot", NextClaimRef: cPilot,
				Stage: self.DevTested, ChangeReason: "pilot suggested fewer shared review misses",
				TrialRef: devTestRef("trial-pilot", "r1", pk), ConfigRef: cfgA, ObservedAt: t0.Add(time.Minute),
			},
			Outcome: self.DevelopmentOutcome{
				SourceID: self.TatrixSourceKey, ProvenanceMode: self.DevProvenanceStandalone,
				Disposition: self.DevDispositionPass, VerifiedIndependent: true,
				ControlDigest: "ctrl-digest-1", EvaluatorPin: "eval-v1", CohortScope: "eval",
				SyntheticScopeOnly: true,
				Counts:             &self.CompetenceCounts{Pass: 7, Fail: 2, Abstain: 1, Eligible: 10, Incomplete: 1, Unit: "trials"},
				Metric: &self.DevelopmentMetricDelta{
					Name: "miss_rate", ControlMean: &self.Decimal{Value: 250, Scale: 3, Unit: "ratio"},
					TreatmentMean: &self.Decimal{Value: 180, Scale: 3, Unit: "ratio"}, ControlSamples: 10, TreatSamples: 10,
				},
			},
		},
		// 3. tested (failed independent replication preserving failures & abstentions)
		{
			Audience: aud,
			Entry: self.DevelopmentEntry{
				Schema: self.SchemaVersion, ID: "dev-03-failed-rep", PreviousClaimRef: cPilot,
				Stage: self.DevTested, ChangeReason: "independent replication failed on broad workload; no promotion",
				TrialRef: devTestRef("trial-rep-fail", "r1", pk), ConfigRef: cfgA, ObservedAt: t0.Add(2 * time.Minute),
			},
			Outcome: self.DevelopmentOutcome{
				SourceID: self.TatrixSourceKey, ProvenanceMode: self.DevProvenanceStandalone,
				Disposition: self.DevDispositionFail, VerifiedIndependent: true,
				ControlDigest: "ctrl-digest-1", EvaluatorPin: "eval-v1", CohortScope: "eval",
				Counts: &self.CompetenceCounts{Pass: 3, Fail: 5, Abstain: 2, Eligible: 10, Missing: 1, Late: 1, Unit: "trials"},
			},
		},
		// 4. inconclusive (no-win expiry returned to control)
		{
			Audience: aud,
			Entry: self.DevelopmentEntry{
				Schema: self.SchemaVersion, ID: "dev-04-inconclusive", Stage: self.DevInconclusive,
				ChangeReason: "bounded no-win expiry returned to control as inconclusive",
				TrialRef:     devTestRef("trial-inconc", "r1", pk), ConfigRef: cfgA, ObservedAt: t0.Add(3 * time.Minute),
			},
			Outcome: self.DevelopmentOutcome{
				SourceID: self.TatrixSourceKey, ProvenanceMode: self.DevProvenanceManagedCohort,
				Disposition: self.DevDispositionNoWinExpiry, VerifiedIndependent: true,
				ExpiryReason: "max_duration_sec_elapsed_without_msprt_win", CohortScope: "coding",
			},
		},
		// 5. replicated (narrowed finding on fresh holdout with pinned holdout identity)
		{
			Audience: aud,
			Entry: self.DevelopmentEntry{
				Schema: self.SchemaVersion, ID: "dev-05-narrow-replicated",
				PreviousClaimRef: cPilot, NextClaimRef: cNarrow, Stage: self.DevReplicated,
				ChangeReason: "fresh holdout confirmed narrowed deterministic-check population",
				TrialRef:     devTestRef("trial-narrow", "r1", pk), HoldoutRef: devTestRef("holdout-narrow-01", "r1", pk),
				ConfigRef: cfgA, ObservedAt: t0.Add(4 * time.Minute),
			},
			Outcome: self.DevelopmentOutcome{
				SourceID: self.TatrixSourceKey, ProvenanceMode: self.DevProvenanceStandalone,
				Disposition: self.DevDispositionPass, VerifiedIndependent: true,
				ControlDigest: "ctrl-digest-1", HoldoutID: "holdout-narrow-01", EvaluatorPin: "eval-v1",
				Population: "standard-go-reviews", NarrowedScope: "standard Go packages without storage migrations",
				Counts: &self.CompetenceCounts{Pass: 18, Fail: 1, Abstain: 1, Eligible: 20, Unit: "trials"},
			},
		},
		// 6. adopted (owner-reported adoption for narrowed population on cfg-a)
		{
			Audience: aud,
			Entry: self.DevelopmentEntry{
				Schema: self.SchemaVersion, ID: "dev-06-adopted",
				PreviousClaimRef: cNarrow, NextClaimRef: cAdopt, Stage: self.DevAdopted,
				ChangeReason: "owner adopted narrowed policy for standard-go-reviews only",
				TrialRef:     devTestRef("trial-narrow", "r1", pk), HoldoutRef: devTestRef("holdout-narrow-01", "r1", pk),
				AdoptionRef: devTestRef("owner-adopt-104", "r1", pk), ConfigRef: cfgA, ObservedAt: t0.Add(5 * time.Minute),
			},
			Outcome: self.DevelopmentOutcome{
				SourceID: self.TatrixSourceKey, ProvenanceMode: self.DevProvenanceManagedCohort,
				Disposition: self.DevDispositionAdopted, VerifiedIndependent: true, OwnerReportedDecision: true,
				ControlDigest: "ctrl-digest-1", HoldoutID: "holdout-narrow-01", EvaluatorPin: "eval-v1",
				CohortScope: "prod", Population: "standard-go-reviews",
				NarrowedScope: "standard Go packages without storage migrations",
			},
		},
		// 7. superseded (older candidate explicitly superseded by newer one)
		{
			Audience: aud,
			Entry: self.DevelopmentEntry{
				Schema: self.SchemaVersion, ID: "dev-07-superseded",
				PreviousClaimRef: cOld, NextClaimRef: cNew, Stage: self.DevSuperseded,
				ChangeReason: "superseded by newer candidate revision",
				TrialRef:     devTestRef("trial-old", "r1", pk), ConfigRef: cfgA, ObservedAt: t0.Add(6 * time.Minute),
			},
			Outcome: self.DevelopmentOutcome{
				SourceID: self.TatrixSourceKey, ProvenanceMode: self.DevProvenanceManagedCohort,
				Disposition: self.DevDispositionSuperseded, VerifiedIndependent: true, SupersededByID: "exp-replacement-2",
			},
		},
		// 8. withdrawn (owner-reported rollback of a separate adopted branch; must NOT trigger reval on cfg-b!)
		{
			Audience: aud,
			Entry: self.DevelopmentEntry{
				Schema: self.SchemaVersion, ID: "dev-08a-adopted-prior", NextClaimRef: cWithdrawn,
				Stage: self.DevAdopted, ChangeReason: "prior branch adopted before rollback",
				TrialRef: devTestRef("trial-wb", "r1", pk), AdoptionRef: devTestRef("adopt-wb", "r1", pk),
				ConfigRef: cfgA, ObservedAt: t0.Add(7 * time.Minute),
			},
			Outcome: self.DevelopmentOutcome{
				SourceID: self.TatrixSourceKey, ProvenanceMode: self.DevProvenanceManagedCohort,
				Disposition: self.DevDispositionAdopted, VerifiedIndependent: true, OwnerReportedDecision: true,
			},
		},
		{
			Audience: aud,
			Entry: self.DevelopmentEntry{
				Schema: self.SchemaVersion, ID: "dev-08b-withdrawn", PreviousClaimRef: cWithdrawn,
				Stage: self.DevWithdrawn, ChangeReason: "owner rolled back on guardrail breach",
				TrialRef: devTestRef("trial-wb", "r1", pk), AdoptionRef: devTestRef("adopt-wb", "r1", pk),
				WithdrawalRef: devTestRef("owner-rollback-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0.Add(8 * time.Minute),
			},
			Outcome: self.DevelopmentOutcome{
				SourceID: self.TatrixSourceKey, ProvenanceMode: self.DevProvenanceManagedCohort,
				Disposition: self.DevDispositionWithdrawn, VerifiedIndependent: true, OwnerReportedDecision: true,
			},
		},
	}

	study := devTestStudySpec(aud, "study-cfg-b-holdout", t0.Add(9*time.Minute))
	if !study.Untrusted() || study.AuthorizesLaunch() {
		t.Fatalf("ProposedStudySpec must be untrusted and never authorize launch")
	}

	// Build on cfg-a first: no config-shift revalidation yet (7 stages present).
	fA, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0.Add(10 * time.Minute),
		Records: records, ProposedStudies: []self.ProposedStudySpec{study},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildDevelopmentFacet(cfg-a): %v", err)
	}
	if fA.AuthorizesExecution() {
		t.Fatalf("DevelopmentFacet must never authorize execution")
	}
	for _, e := range fA.Entries {
		if e.Stage == self.DevRequiresRevalidation {
			t.Fatalf("unexpected requires_revalidation on unchanged cfg-a: %+v", e)
		}
	}

	// Swap model config cfg-a -> cfg-b: historical cfg-a entries stay intact AND
	// exactly ONE derived requires_revalidation entry appears for the active adopted branch
	// (NOT for the withdrawn branch or superseded pilot!).
	fB, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t0.Add(15 * time.Minute),
		Records: records, ProposedStudies: []self.ProposedStudySpec{study},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildDevelopmentFacet(cfg-b): %v", err)
	}

	stages := map[self.DevelopmentStage]int{}
	var revalEntries []self.DevelopmentEntry
	var revalOutcomes []self.DevelopmentOutcome
	for i, e := range fB.Entries {
		stages[e.Stage]++
		if e.Stage == self.DevRequiresRevalidation {
			revalEntries = append(revalEntries, e)
			revalOutcomes = append(revalOutcomes, fB.Outcomes[i])
		}
	}
	wantStages := []self.DevelopmentStage{
		self.DevProposed, self.DevTested, self.DevReplicated, self.DevAdopted,
		self.DevWithdrawn, self.DevInconclusive, self.DevSuperseded, self.DevRequiresRevalidation,
	}
	for _, st := range wantStages {
		if stages[st] == 0 {
			t.Fatalf("expected all 8 stages distinct and present, missing %q (got %v)", st, stages)
		}
	}
	if len(revalEntries) != 1 {
		t.Fatalf("expected exactly 1 derived requires_revalidation for active adopted branch, got %d: %+v", len(revalEntries), revalEntries)
	}
	if revalEntries[0].PreviousClaimRef == nil || revalEntries[0].PreviousClaimRef.ID != cAdopt.ID {
		t.Fatalf("expected revalidation targeting %q, got %+v", cAdopt.ID, revalEntries[0].PreviousClaimRef)
	}
	if !revalEntries[0].ConfigRef.Equal(cfgB) || revalOutcomes[0].PriorConfigRef == nil || !revalOutcomes[0].PriorConfigRef.Equal(cfgA) {
		t.Fatalf("expected revalidation cfg-a -> cfg-b, got entry=%+v outcome=%+v", revalEntries[0].ConfigRef, revalOutcomes[0].PriorConfigRef)
	}
	if len(fB.ProposedStudies) != 1 || fB.ProposedStudies[0].ID != study.ID || !fB.ProposedStudies[0].HumanReviewOnly {
		t.Fatalf("expected human-review proposed study preserved, got %+v", fB.ProposedStudies)
	}

	// Explicit requires_revalidation on cfg-b must NOT be duplicated by auto-derivation.
	withExplicit := append(slices.Clone(records), self.DevelopmentRecordInput{
		Audience: aud,
		Entry: self.DevelopmentEntry{
			Schema: self.SchemaVersion, ID: "dev-09-explicit-reval", PreviousClaimRef: cAdopt,
			Stage: self.DevRequiresRevalidation, ChangeReason: "explicit revalidation notice on cfg-b",
			TrialRef: devTestRef("trial-narrow", "r1", pk), AdoptionRef: devTestRef("owner-adopt-104", "r1", pk),
			ConfigRef: cfgB, ObservedAt: t0.Add(14 * time.Minute),
		},
		Outcome: self.DevelopmentOutcome{
			SourceID: self.TatrixSourceKey, ProvenanceMode: self.DevProvenanceConfigChange,
			Disposition: self.DevDispositionRevalidationRequired, VerifiedIndependent: true, PriorConfigRef: &cfgA,
		},
	})
	fBExplicit, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t0.Add(15 * time.Minute), Records: withExplicit,
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildDevelopmentFacet(explicit reval): %v", err)
	}
	revalCount := 0
	for _, e := range fBExplicit.Entries {
		if e.Stage == self.DevRequiresRevalidation {
			revalCount++
		}
	}
	if revalCount != 1 {
		t.Fatalf("expected explicit requires_revalidation not to duplicate, got %d", revalCount)
	}
}

func TestDevelopmentAntiPromotionAndValidation(t *testing.T) {
	ctx := context.Background()
	aud := devTestAudience("task-guard")
	pk := aud.PartitionKey()
	t0 := time.Date(2026, 12, 26, 11, 0, 0, 0, time.UTC)
	cfgA := self.ConfigRef{ID: "cfg-a"}

	cases := []struct {
		name string
		rec  self.DevelopmentRecordInput
		want self.DiagnosticCode
	}{
		{
			name: "proposal_promoted_to_tested",
			rec: self.DevelopmentRecordInput{
				Audience: aud, FromProposalOrForecast: true,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-1", Stage: self.DevTested, ChangeReason: "forecast promoted",
					TrialRef: devTestRef("tr-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceStandalone, Disposition: self.DevDispositionPass, VerifiedIndependent: true},
			},
			want: self.DiagConflict,
		},
		{
			name: "unverified_outcome_promoted_to_adopted",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-2", Stage: self.DevAdopted, ChangeReason: "unverified adopt",
					AdoptionRef: devTestRef("ad-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceStandalone, Disposition: self.DevDispositionAdopted, VerifiedIndependent: false, OwnerReportedDecision: true},
			},
			want: self.DiagConflict,
		},
		{
			name: "adopted_without_owner_decision",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-3", Stage: self.DevAdopted, ChangeReason: "recommendation as adopt",
					TrialRef: devTestRef("tr-1", "r1", pk), AdoptionRef: devTestRef("ad-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceStandalone, Disposition: self.DevDispositionAdopted, VerifiedIndependent: true, OwnerReportedDecision: false},
			},
			want: self.DiagConflict,
		},
		{
			name: "replicated_without_holdout_ref",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-4", Stage: self.DevReplicated, ChangeReason: "no holdout",
					TrialRef: devTestRef("tr-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceStandalone, Disposition: self.DevDispositionPass, VerifiedIndependent: true},
			},
			want: self.DiagConflict,
		},
		{
			name: "adopted_across_control_change_without_holdout",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-5", Stage: self.DevAdopted, ChangeReason: "control drifted",
					TrialRef: devTestRef("tr-1", "r1", pk), AdoptionRef: devTestRef("ad-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{
					SourceID: "tatrix", ProvenanceMode: self.DevProvenanceManagedCohort, Disposition: self.DevDispositionAdopted,
					VerifiedIndependent: true, OwnerReportedDecision: true,
					ControlDigest: "ctrl-2", PriorControlDigest: "ctrl-1", ControlChanged: true,
				},
			},
			want: self.DiagConflict,
		},
		{
			name: "synthetic_result_claiming_prod_scope",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-6", Stage: self.DevTested, ChangeReason: "synthetic on prod",
					TrialRef: devTestRef("tr-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{
					SourceID: "tatrix", ProvenanceMode: self.DevProvenanceStandalone, Disposition: self.DevDispositionPass,
					VerifiedIndependent: true, SyntheticScopeOnly: true, CohortScope: "prod",
				},
			},
			want: self.DiagConflict,
		},
		{
			name: "no_win_expiry_missing_reason",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-7", Stage: self.DevInconclusive, ChangeReason: "expired",
					TrialRef: devTestRef("tr-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceManagedCohort, Disposition: self.DevDispositionNoWinExpiry, VerifiedIndependent: true},
			},
			want: self.DiagIncompleteHistory,
		},
		{
			name: "self_supersession_rejected",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-8", Stage: self.DevSuperseded, ChangeReason: "self loop",
					TrialRef: devTestRef("tr-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceManagedCohort, Disposition: self.DevDispositionSuperseded, VerifiedIndependent: true, SupersededByID: "bad-8"},
			},
			want: self.DiagConflict,
		},
		{
			name: "future_observedAt_rejected",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-9", Stage: self.DevProposed, ChangeReason: "future",
					ConfigRef: cfgA, ObservedAt: t0.Add(time.Hour),
				},
				Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceProposalOnly, Disposition: self.DevDispositionProposed},
			},
			want: self.DiagIncompleteHistory,
		},
		{
			name: "adopted_with_fail_disposition_rejected",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-10", Stage: self.DevAdopted, ChangeReason: "adopt fail",
					TrialRef: devTestRef("tr-1", "r1", pk), AdoptionRef: devTestRef("ad-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceManagedCohort, Disposition: self.DevDispositionFail, VerifiedIndependent: true, OwnerReportedDecision: true},
			},
			want: self.DiagConflict,
		},
		{
			name: "adopted_with_zero_pass_failing_counts_rejected",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-11", Stage: self.DevAdopted, ChangeReason: "zero pass fail",
					TrialRef: devTestRef("tr-1", "r1", pk), AdoptionRef: devTestRef("ad-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{
					SourceID: "tatrix", ProvenanceMode: self.DevProvenanceManagedCohort, Disposition: self.DevDispositionAdopted,
					VerifiedIndependent: true, OwnerReportedDecision: true,
					Counts: &self.CompetenceCounts{Eligible: 5, Pass: 0, Fail: 5, Unit: "trials"},
				},
			},
			want: self.DiagConflict,
		},
		{
			name: "adopted_with_abstain_only_counts_rejected",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-12", Stage: self.DevAdopted, ChangeReason: "zero pass abstain",
					TrialRef: devTestRef("tr-1", "r1", pk), AdoptionRef: devTestRef("ad-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{
					SourceID: "tatrix", ProvenanceMode: self.DevProvenanceManagedCohort, Disposition: self.DevDispositionAdopted,
					VerifiedIndependent: true, OwnerReportedDecision: true,
					Counts: &self.CompetenceCounts{Eligible: 5, Pass: 0, Abstain: 5, Unit: "trials"},
				},
			},
			want: self.DiagConflict,
		},
		{
			name: "replicated_with_fail_disposition_rejected",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-13", Stage: self.DevReplicated, ChangeReason: "repl fail",
					TrialRef: devTestRef("tr-1", "r1", pk), HoldoutRef: devTestRef("ho-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceManagedCohort, Disposition: self.DevDispositionFail, VerifiedIndependent: true},
			},
			want: self.DiagConflict,
		},
		{
			name: "replicated_with_zero_pass_counts_rejected",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-14", Stage: self.DevReplicated, ChangeReason: "repl zero pass",
					TrialRef: devTestRef("tr-1", "r1", pk), HoldoutRef: devTestRef("ho-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{
					SourceID: "tatrix", ProvenanceMode: self.DevProvenanceManagedCohort, Disposition: self.DevDispositionPass,
					VerifiedIndependent: true,
					Counts:              &self.CompetenceCounts{Eligible: 5, Pass: 0, Fail: 5, Unit: "trials"},
				},
			},
			want: self.DiagConflict,
		},
		{
			name: "tested_with_adopted_disposition_rejected",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-15", Stage: self.DevTested, ChangeReason: "wrong disp",
					TrialRef: devTestRef("tr-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceStandalone, Disposition: self.DevDispositionAdopted, VerifiedIndependent: true},
			},
			want: self.DiagConflict,
		},
		{
			name: "tested_pass_with_zero_pass_counts_rejected",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-16", Stage: self.DevTested, ChangeReason: "pass zero",
					TrialRef: devTestRef("tr-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{
					SourceID: "tatrix", ProvenanceMode: self.DevProvenanceStandalone, Disposition: self.DevDispositionPass,
					VerifiedIndependent: true,
					Counts:              &self.CompetenceCounts{Eligible: 3, Pass: 0, Fail: 3, Unit: "trials"},
				},
			},
			want: self.DiagConflict,
		},
		{
			name: "proposed_with_pass_disposition_rejected",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-17", Stage: self.DevProposed, ChangeReason: "prop pass",
					ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceProposalOnly, Disposition: self.DevDispositionPass},
			},
			want: self.DiagConflict,
		},
		{
			name: "withdrawn_with_pass_disposition_rejected",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-18", Stage: self.DevWithdrawn, ChangeReason: "wd pass",
					WithdrawalRef: devTestRef("wd-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceManagedCohort, Disposition: self.DevDispositionPass, OwnerReportedDecision: true},
			},
			want: self.DiagConflict,
		},
		{
			name: "inconclusive_with_pass_disposition_rejected",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-19", Stage: self.DevInconclusive, ChangeReason: "inc pass",
					TrialRef: devTestRef("tr-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceManagedCohort, Disposition: self.DevDispositionPass, VerifiedIndependent: true},
			},
			want: self.DiagConflict,
		},
		{
			name: "superseded_with_pass_disposition_rejected",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-20", Stage: self.DevSuperseded, ChangeReason: "sup pass",
					TrialRef: devTestRef("tr-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceManagedCohort, Disposition: self.DevDispositionPass, VerifiedIndependent: true, SupersededByID: "next-1"},
			},
			want: self.DiagConflict,
		},
		{
			name: "requires_revalidation_with_pass_disposition_rejected",
			rec: self.DevelopmentRecordInput{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "bad-21", Stage: self.DevRequiresRevalidation, ChangeReason: "reval pass",
					TrialRef: devTestRef("tr-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceConfigChange, Disposition: self.DevDispositionPass, VerifiedIndependent: true},
			},
			want: self.DiagConflict,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
				Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0,
				Records: []self.DevelopmentRecordInput{tc.rec},
			}, self.DefaultLimits())
			var se *self.SuiError
			if !errors.As(err, &se) || se.Code != tc.want {
				t.Fatalf("expected SuiError(%s), got %v", tc.want, err)
			}
		})
	}

	// ProposedStudySpec with HumanReviewOnly=false fails closed.
	badStudy := devTestStudySpec(aud, "study-auto", t0)
	badStudy.HumanReviewOnly = false
	if _, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0, ProposedStudies: []self.ProposedStudySpec{badStudy},
	}, self.DefaultLimits()); !errors.Is(err, self.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized for HumanReviewOnly=false, got %v", err)
	}

	// Duplicate ID with changed body fails closed; identical duplicate deduplicates cleanly.
	r1 := self.DevelopmentRecordInput{
		Audience: aud,
		Entry: self.DevelopmentEntry{
			Schema: self.SchemaVersion, ID: "dup-1", Stage: self.DevTested, ChangeReason: "body-a",
			TrialRef: devTestRef("tr-dup", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
		},
		Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceStandalone, Disposition: self.DevDispositionPass, VerifiedIndependent: true},
	}
	fDedup, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0, Records: []self.DevelopmentRecordInput{r1, r1.Clone()},
	}, self.DefaultLimits())
	if err != nil || len(fDedup.Entries) != 1 {
		t.Fatalf("identical duplicate should deduplicate to 1, got len=%d err=%v", len(fDedup.Entries), err)
	}
	r2 := r1.Clone()
	r2.Entry.ChangeReason = "body-b-mutated"
	if _, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0, Records: []self.DevelopmentRecordInput{r1, r2},
	}, self.DefaultLimits()); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("duplicate ID with changed body must fail with ErrConflict, got %v", err)
	}
}

func TestDevelopmentScopeRevocationUncertaintyAndTransitiveSuppression(t *testing.T) {
	ctx := context.Background()
	aud := devTestAudience("task-a")
	pk := aud.PartitionKey()
	t0 := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	cfgA := self.ConfigRef{ID: "cfg-a"}
	cfgB := self.ConfigRef{ID: "cfg-b"}

	// Foreign audience and foreign Ref.ScopeRef fail closed with NewNotVisibleError.
	foreignAud := devTestAudience("task-b")
	foreignRec := self.DevelopmentRecordInput{
		Audience: foreignAud,
		Entry: self.DevelopmentEntry{
			Schema: self.SchemaVersion, ID: "e-foreign", Stage: self.DevProposed, ChangeReason: "foreign",
			ConfigRef: cfgA, ObservedAt: t0,
		},
		Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceProposalOnly, Disposition: self.DevDispositionProposed},
	}
	if _, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0, Records: []self.DevelopmentRecordInput{foreignRec},
	}, self.DefaultLimits()); !errors.Is(err, self.NewNotVisibleError()) {
		t.Fatalf("expected NewNotVisibleError for foreign audience, got %v", err)
	}

	foreignScopeRefRec := self.DevelopmentRecordInput{
		Audience: aud,
		Entry: self.DevelopmentEntry{
			Schema: self.SchemaVersion, ID: "e-scope", Stage: self.DevTested, ChangeReason: "bad scope",
			TrialRef: devTestRef("tr-x", "r1", foreignAud.PartitionKey()), ConfigRef: cfgA, ObservedAt: t0,
		},
		Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceStandalone, Disposition: self.DevDispositionPass, VerifiedIndependent: true},
	}
	if _, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0, Records: []self.DevelopmentRecordInput{foreignScopeRefRec},
	}, self.DefaultLimits()); !errors.Is(err, self.NewNotVisibleError()) {
		t.Fatalf("expected NewNotVisibleError for foreign ref scope, got %v", err)
	}

	// Revocation uncertainty fails closed.
	if _, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0, RevocationUncertain: true,
	}, self.DefaultLimits()); err == nil {
		t.Fatalf("expected fail-closed error when RevocationUncertain=true")
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || se.Code != self.DiagOutcomeUncertain {
			t.Fatalf("expected DiagOutcomeUncertain, got %v", err)
		}
	}

	// Transitive revocation: revoking label on upstream trial suppresses trial,
	// downstream adopted entry, AND any derived cfg-b revalidation, producing
	// byte-identical canonical JSON to an absent-world build containing only survivor!
	cSurv := devTestRef("claim-surv", "r1", pk)
	cSecret := devTestRef("claim-secret", "r1", pk)
	cSecretAdopt := devTestRef("claim-secret-adopt", "r2", pk)
	survivor := self.DevelopmentRecordInput{
		Audience: aud,
		Entry: self.DevelopmentEntry{
			Schema: self.SchemaVersion, ID: "dev-survivor", NextClaimRef: cSurv, Stage: self.DevTested,
			ChangeReason: "independent surviving observation", TrialRef: devTestRef("trial-surv", "r1", pk),
			ConfigRef: cfgB, ObservedAt: t0,
		},
		Outcome: self.DevelopmentOutcome{SourceID: "tatrix", ProvenanceMode: self.DevProvenanceStandalone, Disposition: self.DevDispositionPass, VerifiedIndependent: true},
	}
	secretTrial := self.DevelopmentRecordInput{
		Audience: aud,
		Entry: self.DevelopmentEntry{
			Schema: self.SchemaVersion, ID: "dev-secret-trial", NextClaimRef: cSecret, Stage: self.DevReplicated,
			ChangeReason: "secret replicated trial", TrialRef: devTestRef("trial-secret", "r1", pk),
			HoldoutRef: devTestRef("holdout-secret", "r1", pk), ConfigRef: cfgA, ObservedAt: t0.Add(time.Second),
		},
		Outcome: self.DevelopmentOutcome{
			SourceID: "tatrix", ProvenanceMode: self.DevProvenanceStandalone, Disposition: self.DevDispositionPass,
			VerifiedIndependent: true, HoldoutID: "holdout-secret", LabelRefs: []string{"lbl-revoked-secret"},
		},
	}
	downstreamAdopt := self.DevelopmentRecordInput{
		Audience: aud,
		Entry: self.DevelopmentEntry{
			Schema: self.SchemaVersion, ID: "dev-secret-adopt", PreviousClaimRef: cSecret, NextClaimRef: cSecretAdopt,
			Stage: self.DevAdopted, ChangeReason: "adopted based on secret trial",
			TrialRef: devTestRef("trial-secret", "r1", pk), HoldoutRef: devTestRef("holdout-secret", "r1", pk),
			AdoptionRef: devTestRef("adopt-secret", "r1", pk), ConfigRef: cfgA, ObservedAt: t0.Add(2 * time.Second),
		},
		Outcome: self.DevelopmentOutcome{
			SourceID: "tatrix", ProvenanceMode: self.DevProvenanceManagedCohort, Disposition: self.DevDispositionAdopted,
			VerifiedIndependent: true, OwnerReportedDecision: true,
		},
	}
	secretStudy := devTestStudySpec(aud, "study-secret", t0.Add(3*time.Second))
	secretStudy.EvidencePermissions = []string{"lbl-revoked-secret"}
	rev := self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-lbl-1", Subject: aud.SubjectID(), Partition: pk,
		SourceID: "tatrix", LabelRef: "lbl-revoked-secret", Revision: 1, RevokedAt: t0.Add(4 * time.Second),
	}

	fWithRev, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t0.Add(5 * time.Second),
		Records:         []self.DevelopmentRecordInput{survivor, secretTrial, downstreamAdopt},
		ProposedStudies: []self.ProposedStudySpec{secretStudy},
		Revocations:     []self.RevocationRecord{rev},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildDevelopmentFacet(with rev): %v", err)
	}
	fAbsent, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t0.Add(5 * time.Second),
		Records: []self.DevelopmentRecordInput{survivor},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildDevelopmentFacet(absent): %v", err)
	}
	bRev, err := self.CanonicalJSON(fWithRev)
	if err != nil {
		t.Fatal(err)
	}
	bAbs, err := self.CanonicalJSON(fAbsent)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(bRev, bAbs) {
		t.Fatalf("revoked record leaked into canonical bytes:\nrev=%s\nabs=%s", bRev, bAbs)
	}
}

func TestDevelopmentLimitsDeterminismDeepCopyAndStrictJSON(t *testing.T) {
	ctx := context.Background()
	aud := devTestAudience("task-bounds")
	pk := aud.PartitionKey()
	t0 := time.Date(2026, 12, 26, 13, 0, 0, 0, time.UTC)
	cfgA := self.ConfigRef{ID: "cfg-a"}

	// Invalid / missing Limits fail closed.
	if _, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0,
	}, self.Limits{}); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("expected invalid limits failure, got %v", err)
	}

	var recs []self.DevelopmentRecordInput
	for i := 0; i < 4; i++ {
		id := "dev-item-" + string(rune('a'+i))
		recs = append(recs, self.DevelopmentRecordInput{
			Audience: aud,
			Entry: self.DevelopmentEntry{
				Schema: self.SchemaVersion, ID: id, Stage: self.DevTested, ChangeReason: "obs " + id,
				TrialRef: devTestRef("tr-"+id, "r1", pk), ConfigRef: cfgA, ObservedAt: t0.Add(time.Duration(i) * time.Minute),
			},
			Outcome: self.DevelopmentOutcome{
				SourceID: "tatrix", ProvenanceMode: self.DevProvenanceStandalone, Disposition: self.DevDispositionPass,
				VerifiedIndependent: true, LabelRefs: []string{"lbl-b", "lbl-a"},
			},
		})
	}
	study1 := devTestStudySpec(aud, "study-1", t0.Add(5*time.Minute))
	study2 := devTestStudySpec(aud, "study-2", t0.Add(6*time.Minute))

	// MaxItems truncation keeps newest entries and drops optional proposed studies first.
	limItems := self.DefaultLimits()
	limItems.MaxItems = 2
	fTrim, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0.Add(10 * time.Minute),
		Records: recs, ProposedStudies: []self.ProposedStudySpec{study1, study2},
	}, limItems)
	if err != nil {
		t.Fatalf("BuildDevelopmentFacet(MaxItems=2): %v", err)
	}
	if !fTrim.Truncated || len(fTrim.Entries) != 2 || fTrim.Entries[0].ID != "dev-item-c" || fTrim.Entries[1].ID != "dev-item-d" || len(fTrim.ProposedStudies) != 0 {
		t.Fatalf("unexpected MaxItems truncation: truncated=%v entries=%v studies=%d", fTrim.Truncated, fTrim.Entries, len(fTrim.ProposedStudies))
	}
	if !slices.ContainsFunc(fTrim.Coverage, func(c self.SourceCoverage) bool { return c.Status == self.CoveragePartial }) {
		t.Fatalf("expected CoveragePartial on truncated facet, got %+v", fTrim.Coverage)
	}

	// Absurdly tiny MaxBytes fails closed with DiagBudgetExceeded.
	limTiny := self.DefaultLimits()
	limTiny.MaxBytes = 32
	if _, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0.Add(10 * time.Minute), Records: recs,
	}, limTiny); !errors.Is(err, self.ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded for tiny MaxBytes, got %v", err)
	}

	// RFC 8785 determinism across shuffled input order + defensive deep copy.
	revRecs := slices.Clone(recs)
	slices.Reverse(revRecs)
	f1, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0.Add(10 * time.Minute),
		Records: recs, ProposedStudies: []self.ProposedStudySpec{study1, study2},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	f2, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgA, AsOf: t0.Add(10 * time.Minute),
		Records: revRecs, ProposedStudies: []self.ProposedStudySpec{study2, study1},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	p1, err := f1.FacetPayload([]string{"tatrix@r1"})
	if err != nil {
		t.Fatal(err)
	}
	p2, err := f2.FacetPayload([]string{"tatrix@r1"})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(p1.CanonicalJSON, p2.CanonicalJSON) || p1.LogicalDigest != p2.LogicalDigest {
		t.Fatalf("shuffled inputs produced divergent RFC 8785 payload/digest")
	}

	// Strict UnmarshalJSON round-trip and rejection of unknown field.
	var decoded self.DevelopmentFacet
	if err := json.Unmarshal(p1.CanonicalJSON, &decoded); err != nil {
		t.Fatalf("DevelopmentFacet strict UnmarshalJSON failed: %v", err)
	}
	if err := json.Unmarshal([]byte(`{"schema":1,"unknownKey":true}`), &decoded); err == nil {
		t.Fatalf("expected strict UnmarshalJSON to reject unknown key")
	}

	// Mutating caller input slice after build must not mutate built facet.
	recs[0].Outcome.LabelRefs[0] = "mutated"
	if slices.Contains(f1.Outcomes[0].LabelRefs, "mutated") {
		t.Fatalf("input slice mutation leaked into DevelopmentFacet")
	}
}

func TestDevelopmentReducerAndProjectionIntegration(t *testing.T) {
	ctx := context.Background()
	aud := devTestAudience("task-reduce")
	pk := aud.PartitionKey()
	t0 := time.Date(2026, 12, 26, 14, 0, 0, 0, time.UTC)
	cfgA := self.ConfigRef{ID: "cfg-a"}
	reducer := self.NewDevelopmentReducer()
	if reducer.Kind() != self.FacetDevelopment {
		t.Fatalf("expected Kind()==FacetDevelopment, got %q", reducer.Kind())
	}

	// Absent optional source yields explicit CoverageUnavailable (never empty success).
	cut := devTestCut(aud, cfgA, t0)
	emptyPayload, err := reducer.Reduce(ctx, cut, map[string][]json.RawMessage{}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("Reduce(optional absent): %v", err)
	}
	var emptyFacet self.DevelopmentFacet
	if err := json.Unmarshal(emptyPayload.CanonicalJSON, &emptyFacet); err != nil {
		t.Fatal(err)
	}
	if len(emptyFacet.Coverage) == 0 || emptyFacet.Coverage[0].Status != self.CoverageUnavailable {
		t.Fatalf("expected CoverageUnavailable for absent optional development source, got %+v", emptyFacet.Coverage)
	}

	// Missing required pin fails closed.
	reqPin := self.SourcePin{
		SourceID: self.DevelopmentSourceKey, Placement: "local", Lineage: "lin-1", Role: self.RolePrimary,
		Schema: "dev/v1", Boundary: "epoch:1", Revision: "r1", Digest: self.DigestBytes([]byte("pin")),
		Required: true, Coverage: self.CoverageComplete,
	}
	if _, err := reducer.Reduce(ctx, devTestCut(aud, cfgA, t0, reqPin), map[string][]json.RawMessage{}, self.DefaultLimits()); err == nil {
		t.Fatalf("expected failure for missing required development source")
	}

	// Revoked required pin fails closed with ErrRevoked.
	revReqPin := reqPin
	revReqPin.Coverage = self.CoverageRevoked
	if _, err := reducer.Reduce(ctx, devTestCut(aud, cfgA, t0, revReqPin), map[string][]json.RawMessage{}, self.DefaultLimits()); !errors.Is(err, self.ErrRevoked) {
		t.Fatalf("expected ErrRevoked for revoked required pin, got %v", err)
	}

	// Snapshot record reduction with IngestedRecord envelope & mismatched pin rejection.
	rec := self.DevelopmentRecordInput{
		Audience: aud,
		Entry: self.DevelopmentEntry{
			Schema: self.SchemaVersion, ID: "dev-red-1", Stage: self.DevTested, ChangeReason: "verified test",
			TrialRef: devTestRef("tr-red-1", "r1", pk), ConfigRef: cfgA, ObservedAt: t0,
		},
		Outcome: self.DevelopmentOutcome{SourceID: self.DevelopmentSourceKey, ProvenanceMode: self.DevProvenanceStandalone, Disposition: self.DevDispositionPass, VerifiedIndependent: true},
	}
	snapBody, err := self.CanonicalJSON(self.DevelopmentSnapshotRecord{Audience: &aud, Record: &rec})
	if err != nil {
		t.Fatal(err)
	}
	ingested, err := self.CanonicalJSON(self.IngestedRecord{
		SourceID: self.DevelopmentSourceKey, Placement: "local", Lineage: "lin-1", Role: self.RolePrimary,
		RecordKey: "dev-red-1", Version: 1, Seq: 1, Status: "closed",
		BodyDigest: self.DigestBytes(snapBody), Body: json.RawMessage(snapBody),
	})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := reducer.Reduce(ctx, devTestCut(aud, cfgA, t0, reqPin), map[string][]json.RawMessage{
		self.DevelopmentSourceKey: {json.RawMessage(ingested)},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("Reduce(ingested record): %v", err)
	}
	var gotFacet self.DevelopmentFacet
	if err := json.Unmarshal(payload.CanonicalJSON, &gotFacet); err != nil {
		t.Fatal(err)
	}
	if len(gotFacet.Entries) != 1 || gotFacet.Entries[0].ID != "dev-red-1" {
		t.Fatalf("unexpected reduced facet entries: %+v", gotFacet.Entries)
	}

	// BuildInput policy pin mismatch fails closed with DiagPinChanged.
	badBI, _ := self.CanonicalJSON(self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-wrong", ConfigRef: cfgA, AsOf: t0,
	})
	if _, err := reducer.Reduce(ctx, devTestCut(aud, cfgA, t0, reqPin), map[string][]json.RawMessage{
		self.DevelopmentSourceKey: {json.RawMessage(badBI)},
	}, self.DefaultLimits()); err == nil {
		t.Fatalf("expected DiagPinChanged on policy mismatch")
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || se.Code != self.DiagPinChanged {
			t.Fatalf("expected DiagPinChanged, got %v", err)
		}
	}

	// Cross-source RecordID revocation blocks both DevelopmentRecordInput and ProposedStudySpec;
	// shared TrialRef across stages emits only one derived revalidation on config shift;
	// and duplicate ProposedStudies ID fails strict UnmarshalJSON.
	cfgB := self.ConfigRef{ID: "cfg-b"}
	t1 := t0.Add(time.Minute)
	crossRev := self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-cross-src", Subject: aud.SubjectID(), Partition: pk,
		SourceID: "claims", RecordID: "claim-cross-rev", Revision: 1, RevokedAt: t1,
	}
	trShared := devTestRef("tr-shared", "r1", pk)
	hoShared := devTestRef("ho-shared", "r1", pk)
	adShared := devTestRef("ad-shared", "r1", pk)
	fCross, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t1,
		Revocations: []self.RevocationRecord{crossRev},
		Records: []self.DevelopmentRecordInput{
			{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "dev-cross-blocked", Stage: self.DevTested, ChangeReason: "uses revoked claim from claims source",
					PreviousClaimRef: devTestRef("claim-cross-rev", "r1", pk), TrialRef: devTestRef("tr-x", "r1", pk), ConfigRef: cfgB, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{SourceID: self.TatrixSourceKey, ProvenanceMode: self.DevProvenanceStandalone, Disposition: self.DevDispositionPass, VerifiedIndependent: true},
			},
			{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "dev-shared-1", Stage: self.DevTested, ChangeReason: "tested on cfg-a",
					TrialRef: trShared, ConfigRef: cfgA, ObservedAt: t0,
				},
				Outcome: self.DevelopmentOutcome{SourceID: self.TatrixSourceKey, ProvenanceMode: self.DevProvenanceStandalone, Disposition: self.DevDispositionPass, VerifiedIndependent: true},
			},
			{
				Audience: aud,
				Entry: self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "dev-shared-2", Stage: self.DevAdopted, ChangeReason: "adopted on cfg-a",
					TrialRef: trShared, HoldoutRef: hoShared, AdoptionRef: adShared, ConfigRef: cfgA, ObservedAt: t0.Add(time.Second),
				},
				Outcome: self.DevelopmentOutcome{SourceID: self.TatrixSourceKey, ProvenanceMode: self.DevProvenanceStandalone, Disposition: self.DevDispositionAdopted, VerifiedIndependent: true, OwnerReportedDecision: true},
			},
		},
		ProposedStudies: []self.ProposedStudySpec{{
			Schema: self.SchemaVersion, ID: "ps-cross-blocked", Audience: aud,
			QuestionRef: devTestRef("claim-cross-rev", "r1", pk),
			ControlRef:  "ctrl-1", TreatmentRef: "trt-1", AssignmentEpoch: "ep-1", WorkloadDefinition: "wl-1",
			EvidencePermissions: []string{"perm-1"}, Metrics: []string{"m1"}, StopRules: []string{"s1"},
			EvaluatorPin: "eval-1", HoldoutIdentity: "ho-1", RollbackCriteria: "rb", HumanReviewOnly: true, ProposedAt: t0,
		}},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildDevelopmentFacet(cross-src + shared trial): %v", err)
	}
	revalCount := 0
	for _, e := range fCross.Entries {
		if e.ID == "dev-cross-blocked" {
			t.Fatalf("cross-source revoked entry leaked")
		}
		if e.Stage == self.DevRequiresRevalidation {
			revalCount++
		}
	}
	if revalCount != 1 || len(fCross.ProposedStudies) != 0 {
		t.Fatalf("expected 1 derived revalidation and 0 blocked studies, got reval=%d studies=%d", revalCount, len(fCross.ProposedStudies))
	}
	dupFacet := fCross.Clone()
	psDup := self.ProposedStudySpec{
		Schema: self.SchemaVersion, ID: "ps-dup", Audience: aud,
		ControlRef: "ctrl-1", TreatmentRef: "trt-1", AssignmentEpoch: "ep-1", WorkloadDefinition: "wl-1",
		EvidencePermissions: []string{"perm-1"}, Metrics: []string{"m1"}, StopRules: []string{"s1"},
		EvaluatorPin: "eval-1", HoldoutIdentity: "ho-1", RollbackCriteria: "rb", HumanReviewOnly: true, ProposedAt: t0,
	}
	dupFacet.ProposedStudies = []self.ProposedStudySpec{psDup, psDup}
	rawDup, _ := json.Marshal(dupFacet)
	var decoded self.DevelopmentFacet
	if err := json.Unmarshal(rawDup, &decoded); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected ErrConflict for duplicate ProposedStudies on UnmarshalJSON, got %v", err)
	}
}

func TestDevelopmentDerivedRevalidationAndControlDigestRevocation(t *testing.T) {
	ctx := context.Background()
	aud := devTestAudience("task-reval-rev")
	pk := aud.PartitionKey()
	t0 := time.Date(2026, 12, 26, 19, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	cfgA := self.ConfigRef{ID: "cfg-a"}
	cfgB := self.ConfigRef{ID: "cfg-b"}

	adopted := self.DevelopmentRecordInput{
		Audience: aud,
		Entry: self.DevelopmentEntry{
			Schema: self.SchemaVersion, ID: "dev-adopted-a", Stage: self.DevAdopted, ChangeReason: "adopted under cfg-a",
			NextClaimRef: devTestRef("claim-adopted-a", "r1", pk),
			TrialRef:     devTestRef("tr-adopted-a", "r1", pk),
			HoldoutRef:   devTestRef("ho-adopted-a", "r1", pk),
			AdoptionRef:  devTestRef("ad-adopted-a", "r1", pk),
			ConfigRef:    cfgA, ObservedAt: t0,
		},
		Outcome: self.DevelopmentOutcome{
			SourceID: self.DevelopmentSourceKey, ProvenanceMode: self.DevProvenanceStandalone,
			Disposition: self.DevDispositionAdopted, VerifiedIndependent: true, OwnerReportedDecision: true,
			ControlDigest: string(self.DigestBytes([]byte("ctrl-current"))),
		},
	}

	// 1. Initial cfg-a -> cfg-b build produces a derived requires_revalidation entry.
	baseFacet, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t1,
		Records: []self.DevelopmentRecordInput{adopted},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("initial cfg-a->cfg-b build failed: %v", err)
	}
	var revalID string
	for _, e := range baseFacet.Entries {
		if e.Stage == self.DevRequiresRevalidation {
			revalID = e.ID
		}
	}
	if revalID == "" {
		t.Fatalf("expected derived requires_revalidation entry, got %+v", baseFacet.Entries)
	}

	// 2. Putting derived revalID in DeniedRefs OR Revocations must suppress it (and any
	// ProposedStudySpec referencing it) instead of regenerating it.
	studyReferencingReval := self.ProposedStudySpec{
		Schema: self.SchemaVersion, ID: "ps-on-reval", Audience: aud,
		ProposalRef: devTestRef(revalID, "r1", pk),
		ControlRef:  "ctrl-1", TreatmentRef: "trt-1", AssignmentEpoch: "ep-1", WorkloadDefinition: "wl-1",
		EvidencePermissions: []string{"perm-1"}, Metrics: []string{"m1"}, StopRules: []string{"s1"},
		EvaluatorPin: "eval-1", HoldoutIdentity: "ho-1", RollbackCriteria: "rb", HumanReviewOnly: true, ProposedAt: t1,
	}
	for _, mode := range []string{"denied_refs", "record_revocation"} {
		in := self.DevelopmentBuildInput{
			Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t1,
			Records:         []self.DevelopmentRecordInput{adopted},
			ProposedStudies: []self.ProposedStudySpec{studyReferencingReval},
		}
		if mode == "denied_refs" {
			in.DeniedRefs = []string{revalID}
		} else {
			in.Revocations = []self.RevocationRecord{{
				Schema: self.SchemaVersion, ID: "rev-" + revalID, Subject: aud.SubjectID(), Partition: pk,
				RecordID: revalID, Revision: 1, RevokedAt: t1,
			}}
		}
		got, err := self.BuildDevelopmentFacet(ctx, in, self.DefaultLimits())
		if err != nil {
			t.Fatalf("%s rebuild failed: %v", mode, err)
		}
		raw, err := self.CanonicalJSON(got)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(raw, []byte(revalID)) {
			t.Fatalf("%s: denied derived revalidation %q regenerated/leaked: %s", mode, revalID, raw)
		}
		if len(got.Entries) != 1 || got.Entries[0].ID != "dev-adopted-a" || len(got.ProposedStudies) != 0 {
			t.Fatalf("%s: unexpected entries=%+v studies=%+v", mode, got.Entries, got.ProposedStudies)
		}
	}

	// 3. Denying/revoking ControlDigest or PriorControlDigest suppresses the record
	// and transitive dependents byte-identically to the absent world.
	ctrlDig := string(self.DigestBytes([]byte("ctrl-dig-revoked")))
	priorDig := string(self.DigestBytes([]byte("prior-ctrl-dig-revoked")))
	visibleKeep := self.DevelopmentRecordInput{
		Audience: aud,
		Entry: self.DevelopmentEntry{
			Schema: self.SchemaVersion, ID: "dev-keep", Stage: self.DevTested, ChangeReason: "clean control",
			TrialRef: devTestRef("tr-keep", "r1", pk), ConfigRef: cfgB, ObservedAt: t0,
		},
		Outcome: self.DevelopmentOutcome{
			SourceID: self.DevelopmentSourceKey, ProvenanceMode: self.DevProvenanceStandalone,
			Disposition: self.DevDispositionPass, VerifiedIndependent: true,
			ControlDigest: string(self.DigestBytes([]byte("ctrl-clean"))),
		},
	}
	ctrlTarget := self.DevelopmentRecordInput{
		Audience: aud,
		Entry: self.DevelopmentEntry{
			Schema: self.SchemaVersion, ID: "dev-ctrl-rev", Stage: self.DevTested, ChangeReason: "revoked control digest",
			NextClaimRef: devTestRef("claim-ctrl-rev", "r1", pk),
			TrialRef:     devTestRef("tr-ctrl-rev", "r1", pk), ConfigRef: cfgB, ObservedAt: t0.Add(time.Second),
		},
		Outcome: self.DevelopmentOutcome{
			SourceID: self.DevelopmentSourceKey, ProvenanceMode: self.DevProvenanceStandalone,
			Disposition: self.DevDispositionPass, VerifiedIndependent: true,
			ControlDigest: ctrlDig,
		},
	}
	priorTarget := self.DevelopmentRecordInput{
		Audience: aud,
		Entry: self.DevelopmentEntry{
			Schema: self.SchemaVersion, ID: "dev-prior-ctrl-rev", Stage: self.DevRequiresRevalidation, ChangeReason: "prior control changed",
			TrialRef: devTestRef("tr-prior-rev", "r1", pk), ConfigRef: cfgB, ObservedAt: t0.Add(2 * time.Second),
		},
		Outcome: self.DevelopmentOutcome{
			SourceID: self.DevelopmentSourceKey, ProvenanceMode: self.DevProvenanceStandalone,
			Disposition: self.DevDispositionRevalidationRequired, VerifiedIndependent: true,
			ControlDigest: string(self.DigestBytes([]byte("ctrl-new"))), PriorControlDigest: priorDig, ControlChanged: true,
		},
	}
	childOfCtrl := self.DevelopmentRecordInput{
		Audience: aud,
		Entry: self.DevelopmentEntry{
			Schema: self.SchemaVersion, ID: "dev-child-ctrl", Stage: self.DevAdopted, ChangeReason: "depends on revoked ctrl claim",
			PreviousClaimRef: devTestRef("claim-ctrl-rev", "r1", pk),
			TrialRef:         devTestRef("tr-ctrl-rev", "r1", pk),
			AdoptionRef:      devTestRef("ad-ctrl-child", "r1", pk),
			ConfigRef:        cfgB, ObservedAt: t0.Add(3 * time.Second),
		},
		Outcome: self.DevelopmentOutcome{
			SourceID: self.DevelopmentSourceKey, ProvenanceMode: self.DevProvenanceStandalone,
			Disposition: self.DevDispositionAdopted, VerifiedIndependent: true, OwnerReportedDecision: true,
		},
	}
	absFacet, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t1,
		Records: []self.DevelopmentRecordInput{visibleKeep},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	absBytes, _ := self.CanonicalJSON(absFacet)

	revFacet, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t1,
		Records:    []self.DevelopmentRecordInput{visibleKeep, ctrlTarget, priorTarget, childOfCtrl},
		DeniedRefs: []string{ctrlDig},
		Revocations: []self.RevocationRecord{{
			Schema: self.SchemaVersion, ID: "rev-prior-ctrl", Subject: aud.SubjectID(), Partition: pk,
			RecordID: priorDig, Revision: 1, RevokedAt: t1,
		}},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("ControlDigest/PriorControlDigest revocation build failed: %v", err)
	}
	revBytes, _ := self.CanonicalJSON(revFacet)
	if !bytes.Equal(absBytes, revBytes) {
		t.Fatalf("ControlDigest/PriorControlDigest leak vs absent world:\ngot=%s\nabs=%s", revBytes, absBytes)
	}

	// 4. Mixed-source duplicate finalization (both orders) keeps current-config
	// finalization sticky in BuildDevelopmentFacet and two-source DevelopmentReducer.Reduce,
	// retains cfg-c rederivation, and never suppresses unrelated records sharing TrialRef.
	cfgC := self.ConfigRef{ID: "cfg-c"}
	finCfgB := cfgB
	sharedTrial := devTestRef("tr-mixed-shared", "r1", pk)
	recFin := self.DevelopmentRecordInput{
		Audience: aud,
		Entry: self.DevelopmentEntry{
			Schema: self.SchemaVersion, ID: "dev-mixed-a", Stage: self.DevTested, ChangeReason: "cfg-a pass",
			TrialRef: sharedTrial, ConfigRef: cfgA, ObservedAt: t0,
		},
		Outcome: self.DevelopmentOutcome{
			SourceID: self.TatrixSourceKey, ProvenanceMode: self.DevProvenanceStandalone,
			Disposition: self.DevDispositionPass, VerifiedIndependent: true,
		},
		FinalizedForConfig: &finCfgB,
	}
	recRaw := recFin.Clone()
	recRaw.FinalizedForConfig = nil
	unrelatedSameTrial := self.DevelopmentRecordInput{
		Audience: aud,
		Entry: self.DevelopmentEntry{
			Schema: self.SchemaVersion, ID: "dev-unrelated-same-trial", Stage: self.DevTested, ChangeReason: "unrelated record sharing trial",
			TrialRef: sharedTrial, ConfigRef: cfgA, ObservedAt: t0.Add(2 * time.Second),
		},
		Outcome: self.DevelopmentOutcome{
			SourceID: self.DevelopmentSourceKey, ProvenanceMode: self.DevProvenanceStandalone,
			Disposition: self.DevDispositionPass, VerifiedIndependent: true,
		},
	}

	// Capture dev-mixed-a's derived cfg-b ID to verify it is never regenerated.
	baseMixed, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t1,
		Records: []self.DevelopmentRecordInput{recRaw},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	var mixedRevalID string
	for _, e := range baseMixed.Entries {
		if e.Stage == self.DevRequiresRevalidation {
			mixedRevalID = e.ID
		}
	}
	if mixedRevalID == "" {
		t.Fatalf("expected derived reval for dev-mixed-a")
	}

	// Both arrival orders in direct BuildDevelopmentFacet:
	// [finalized, raw, unrelated] and [raw, finalized, unrelated].
	orders := [][]self.DevelopmentRecordInput{
		{recFin, recRaw, unrelatedSameTrial},
		{recRaw, recFin, unrelatedSameTrial},
	}
	var orderBytes [][]byte
	for idx, recs := range orders {
		got, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
			Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgB, AsOf: t1,
			Records: recs,
		}, self.DefaultLimits())
		if err != nil {
			t.Fatalf("mixed order %d BuildDevelopmentFacet failed: %v", idx, err)
		}
		raw, _ := self.CanonicalJSON(got)
		if bytes.Contains(raw, []byte(mixedRevalID)) {
			t.Fatalf("mixed order %d regenerated finalized/suppressed reval %q: %s", idx, mixedRevalID, raw)
		}
		revals := 0
		for _, e := range got.Entries {
			if e.Stage == self.DevRequiresRevalidation {
				revals++
			}
		}
		if revals != 1 {
			t.Fatalf("mixed order %d: expected exactly 1 revalidation (for unrelatedSameTrial), got %d: %+v", idx, revals, got.Entries)
		}
		orderBytes = append(orderBytes, raw)
	}
	if !bytes.Equal(orderBytes[0], orderBytes[1]) {
		t.Fatalf("mixed duplicate order sensitivity:\norder0=%s\norder1=%s", orderBytes[0], orderBytes[1])
	}

	// Shifting to cfg-c on the mixed inputs MUST still derive a fresh cfg-c revalidation for dev-mixed-a.
	gotCfgC, err := self.BuildDevelopmentFacet(ctx, self.DevelopmentBuildInput{
		Audience: aud, PolicyRevision: "pol-1", ConfigRef: cfgC, AsOf: t1.Add(time.Minute),
		Records: []self.DevelopmentRecordInput{recFin, recRaw},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("mixed cfg-c build failed: %v", err)
	}
	cfgCRevals := 0
	for _, e := range gotCfgC.Entries {
		if e.Stage == self.DevRequiresRevalidation && e.ConfigRef.Equal(cfgC) {
			cfgCRevals++
		}
	}
	if cfgCRevals != 1 {
		t.Fatalf("expected 1 fresh cfg-c revalidation on mixed inputs, got %d: %+v", cfgCRevals, gotCfgC.Entries)
	}

	// Two-source DevelopmentReducer.Reduce in both source-key orders:
	// source A carries FinalizedForConfig=&cfgB, source B carries raw clone + unrelatedSameTrial.
	finBody, _ := self.CanonicalJSON(self.DevelopmentSnapshotRecord{Audience: &aud, Record: &recFin})
	rawBody, _ := self.CanonicalJSON(self.DevelopmentSnapshotRecord{Audience: &aud, Record: &recRaw})
	unrelBody, _ := self.CanonicalJSON(self.DevelopmentSnapshotRecord{Audience: &aud, Record: &unrelatedSameTrial})
	reducer := self.NewDevelopmentReducer(self.DevelopmentSourceKey, self.TatrixSourceKey)
	twoSourceCases := []map[string][]json.RawMessage{
		{self.DevelopmentSourceKey: {json.RawMessage(finBody)}, self.TatrixSourceKey: {json.RawMessage(rawBody), json.RawMessage(unrelBody)}},
		{self.DevelopmentSourceKey: {json.RawMessage(rawBody), json.RawMessage(unrelBody)}, self.TatrixSourceKey: {json.RawMessage(finBody)}},
	}
	for idx, snaps := range twoSourceCases {
		payload, err := reducer.Reduce(ctx, devTestCut(aud, cfgB, t1), snaps, self.DefaultLimits())
		if err != nil {
			t.Fatalf("two-source Reduce case %d failed: %v", idx, err)
		}
		if bytes.Contains(payload.CanonicalJSON, []byte(mixedRevalID)) {
			t.Fatalf("two-source Reduce case %d regenerated %q: %s", idx, mixedRevalID, payload.CanonicalJSON)
		}
		var rf self.DevelopmentFacet
		if err := json.Unmarshal(payload.CanonicalJSON, &rf); err != nil {
			t.Fatal(err)
		}
		revals := 0
		for _, e := range rf.Entries {
			if e.Stage == self.DevRequiresRevalidation {
				revals++
			}
		}
		if revals != 1 {
			t.Fatalf("two-source Reduce case %d: expected 1 revalidation (unrelatedSameTrial only), got %d: %+v", idx, revals, rf.Entries)
		}
	}
}
