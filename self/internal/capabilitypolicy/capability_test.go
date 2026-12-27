package capabilitypolicy_test

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"testing"

	"github.com/WillBeebe/ada/self/internal/capabilitypolicy"
)

func TestFariSourceDigestLock(t *testing.T) {
	raw, err := os.ReadFile("capability.fari")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	got := hex.EncodeToString(sum[:])
	if got != capabilitypolicy.FariSourceDigest {
		t.Fatalf("capability.fari digest %s != locked %s; run go generate ./self/internal/capabilitypolicy", got, capabilitypolicy.FariSourceDigest)
	}
	if capabilitypolicy.FariModule != "capabilitypolicy" || capabilitypolicy.FariEdition != "fari 5" || capabilitypolicy.FariTarget != "go_lib" {
		t.Fatalf("unexpected Fari metadata: module=%q edition=%q target=%q",
			capabilitypolicy.FariModule, capabilitypolicy.FariEdition, capabilitypolicy.FariTarget)
	}
}

func TestClassifyPermissionAlwaysRecheckRequired(t *testing.T) {
	claims := []string{"", "recheck_required", "granted", "allowed", "permit", "cached_ok"}
	bools := []bool{false, true}
	for _, cp := range claims {
		for _, hostR := range bools {
			for _, adopt := range bools {
				for _, prop := range bools {
					for _, fc := range bools {
						for _, stale := range bools {
							dec, err := capabilitypolicy.TryClassifyPermission(capabilitypolicy.PermissionInput{
								ClaimedPermission: cp,
								HasHostReceipt:    hostR,
								IsAdoptionReceipt: adopt,
								IsProposal:        prop,
								IsForecast:        fc,
								IsStaleReceipt:    stale,
							})
							if err != nil {
								t.Fatalf("TryClassifyPermission(%q) err: %v", cp, err)
							}
							if dec.Permission != "recheck_required" {
								t.Fatalf("permission leaked %q for claim=%q", dec.Permission, cp)
							}
							if dec.IsReusableGrant || !dec.RequiresOwnerCheck || dec.AdmissibleAsCredential {
								t.Fatalf("credential bypass in %+v", dec)
							}
							wantRejected := cp != "" && cp != "recheck_required"
							if dec.RejectedGrantClaim != wantRejected {
								t.Fatalf("claim=%q rejected=%v want=%v", cp, dec.RejectedGrantClaim, wantRejected)
							}
						}
					}
				}
			}
		}
	}
}

func TestAvailabilityAndAffordabilityDistinguishMissingFromMeasuredZero(t *testing.T) {
	// Missing/unavailable/expired => unknown + MissingNotZero=true.
	for _, tc := range []capabilitypolicy.AvailabilityInput{
		{SourceAvailable: false, InventoryPresent: true, HasCapacityObs: true},
		{SourceAvailable: true, InventoryPresent: false, HasCapacityObs: true},
		{SourceAvailable: true, InventoryPresent: true, HasCapacityObs: false},
		{SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true, Expired: true},
		{SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true, Revoked: true},
	} {
		dec, err := capabilitypolicy.TryClassifyAvailability(tc)
		if err != nil {
			t.Fatal(err)
		}
		if dec.Availability != "unknown" || !dec.MissingNotZero || dec.MeasuredZero {
			t.Fatalf("missing availability %+v -> %+v", tc, dec)
		}
	}
	// Measured zero capacity => unavailable + MeasuredZero=true + MissingNotZero=false.
	zeroDec, err := capabilitypolicy.TryClassifyAvailability(capabilitypolicy.AvailabilityInput{
		SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true, ZeroCapacity: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if zeroDec.Availability != "unavailable" || !zeroDec.MeasuredZero || zeroDec.MissingNotZero {
		t.Fatalf("measured zero availability -> %+v", zeroDec)
	}

	// Affordability: expired/missing => unknown; measured zero budget => unaffordable.
	expAff, err := capabilitypolicy.TryClassifyAffordability(capabilitypolicy.AffordabilityInput{
		SourceAvailable: true, HasCostObs: true, HasBudgetObs: true, CostWithinBudget: true, Expired: true,
	})
	if err != nil || expAff.Affordability != "unknown" || !expAff.MissingNotZero {
		t.Fatalf("expired affordability -> %+v err=%v", expAff, err)
	}
	zeroBud, err := capabilitypolicy.TryClassifyAffordability(capabilitypolicy.AffordabilityInput{
		SourceAvailable: true, HasCostObs: true, HasBudgetObs: true, ZeroRemainingBudget: true, CostWithinBudget: false,
	})
	if err != nil || zeroBud.Affordability != "unaffordable" || !zeroBud.MeasuredZeroBudget || zeroBud.MissingNotZero {
		t.Fatalf("zero remaining budget -> %+v err=%v", zeroBud, err)
	}
}

func TestDimensionCompatibilityAndMaskRules(t *testing.T) {
	// Unspecified compatibility is never transfer even if both sides say "unspecified" or "".
	for _, blank := range []string{"", "unspecified", "unknown", "*"} {
		dec, err := capabilitypolicy.TryCheckDimensionCompatibility(capabilitypolicy.DimensionCompatInput{
			DimensionName:  "modelProfile",
			RecordedValue:  blank,
			CandidateValue: blank,
		})
		if err != nil || dec.Compatible || !dec.UnspecifiedBlocked || !dec.RequiresRevalidation {
			t.Fatalf("unspecified %q unexpectedly compatible: %+v err=%v", blank, dec, err)
		}
	}

	// Capability and evaluationMethod CANNOT be bypassed as irrelevant.
	for _, core := range []string{"capability", "evaluationMethod"} {
		dec, err := capabilitypolicy.TryCheckDimensionCompatibility(capabilitypolicy.DimensionCompatInput{
			DimensionName:          core,
			RecordedValue:          "a",
			CandidateValue:         "b",
			ExplicitlyIrrelevant:   true,
			MethodAllowsIrrelevant: true,
		})
		if err != nil || dec.Compatible || dec.IrrelevantBypass || !dec.RequiresRevalidation {
			t.Fatalf("%s bypassed irrelevance check: %+v err=%v", core, dec, err)
		}
	}

	// ModelProfile explicitly irrelevant for deterministic-1 parser survives cfg-a -> cfg-b.
	parserModel, err := capabilitypolicy.TryCheckDimensionCompatibility(capabilitypolicy.DimensionCompatInput{
		DimensionName:          "modelProfile",
		RecordedValue:          "cfg-a",
		CandidateValue:         "cfg-b",
		ExplicitlyIrrelevant:   true,
		MethodAllowsIrrelevant: true,
	})
	if err != nil || !parserModel.Compatible || !parserModel.IrrelevantBypass || parserModel.RequiresRevalidation {
		t.Fatalf("explicitly irrelevant modelProfile failed: %+v err=%v", parserModel, err)
	}

	// Mask blocks silent transfer on drift while preserving historical context.
	maskDrift, err := capabilitypolicy.TryEvaluateCompatibilityMask(capabilitypolicy.CompatibilityMaskInput{
		CapabilityCompatible:  true,
		WorkloadCompatible:    true,
		ModelCompatible:       false,
		PolicyCompatible:      true,
		ToolCompatible:        true,
		EnvironmentCompatible: true,
		MethodCompatible:      true,
		PopulationCompatible:  true,
		HasPriorEvidence:      true,
	})
	if err != nil || maskDrift.Compatible || maskDrift.StillApplicable || !maskDrift.RequiresRevalidation || !maskDrift.HistoricalPreserved {
		t.Fatalf("maskDrift unexpected: %+v err=%v", maskDrift, err)
	}

	// Explicit transfer CANNOT bypass capability mismatch or unspecified dimensions.
	capMismatch, err := capabilitypolicy.TryEvaluateCompatibilityMask(capabilitypolicy.CompatibilityMaskInput{
		CapabilityCompatible:     false,
		WorkloadCompatible:       true,
		ModelCompatible:          true,
		PolicyCompatible:         true,
		ToolCompatible:           true,
		EnvironmentCompatible:    true,
		MethodCompatible:         true,
		PopulationCompatible:     true,
		ExplicitTransferVerified: true,
		HasPriorEvidence:         true,
	})
	if err != nil || capMismatch.Compatible || !capMismatch.TransferDenied {
		t.Fatalf("capability mismatch bypassed by explicit transfer: %+v err=%v", capMismatch, err)
	}
	unspecTransfer, err := capabilitypolicy.TryEvaluateCompatibilityMask(capabilitypolicy.CompatibilityMaskInput{
		CapabilityCompatible:     true,
		WorkloadCompatible:       true,
		ModelCompatible:          true,
		PolicyCompatible:         true,
		ToolCompatible:           true,
		EnvironmentCompatible:    true,
		MethodCompatible:         true,
		PopulationCompatible:     true,
		AnyUnspecified:           true,
		ExplicitTransferVerified: true,
		HasPriorEvidence:         true,
	})
	if err != nil || unspecTransfer.Compatible || !unspecTransfer.TransferDenied {
		t.Fatalf("unspecified dimension bypassed by explicit transfer: %+v err=%v", unspecTransfer, err)
	}
}

func TestEvaluateCompetenceZeroDenominatorAndCohorts(t *testing.T) {
	// Zero denominator -> unknown, rate_measurable=false, zero_denominator=true.
	zeroDec, err := capabilitypolicy.TryEvaluateCompetence(capabilitypolicy.CompetenceEvalInput{
		HasEvidence: true, Compatible: true, CountsConsistent: true, Eligible: 0,
	})
	if err != nil || zeroDec.Competence != "unknown" || !zeroDec.ZeroDenominator || zeroDec.RateMeasurable || zeroDec.CollapsesEligibilityScalar {
		t.Fatalf("zero denominator -> %+v err=%v", zeroDec, err)
	}

	// Inconsistent pass+fail+abstain != eligible rejected inside Fari even if CountsConsistent=true.
	badSumDec, err := capabilitypolicy.TryEvaluateCompetence(capabilitypolicy.CompetenceEvalInput{
		HasEvidence: true, Compatible: true, CountsConsistent: true,
		Eligible: 5, PassCount: 3, FailCount: 1, AbstainCount: 0,
	})
	if err != nil || badSumDec.Valid || !badSumDec.RejectInput || badSumDec.Competence != "unknown" {
		t.Fatalf("inconsistent sum -> %+v err=%v", badSumDec, err)
	}

	// Overlapping cohort / bad sum rejected.
	overlapDec, err := capabilitypolicy.TryEvaluateCompetence(capabilitypolicy.CompetenceEvalInput{
		HasEvidence: true, Compatible: true, CountsConsistent: true, OverlappingCohort: true,
		Eligible: 5, PassCount: 5,
	})
	if err != nil || overlapDec.Valid || !overlapDec.RejectInput || overlapDec.Competence != "unknown" {
		t.Fatalf("overlapping cohort -> %+v err=%v", overlapDec, err)
	}

	// Partial panel (panel-1 style: pass=8, fail=1, abstain=1, eligible=10) -> limited.
	partDec, err := capabilitypolicy.TryEvaluateCompetence(capabilitypolicy.CompetenceEvalInput{
		HasEvidence: true, Compatible: true, CountsConsistent: true,
		Eligible: 10, PassCount: 8, FailCount: 1, AbstainCount: 1,
	})
	if err != nil || !partDec.Valid || partDec.Competence != "limited" || !partDec.RateMeasurable {
		t.Fatalf("partial panel -> %+v err=%v", partDec, err)
	}

	// Pure deterministic panel (panel-2 style: pass=3, eligible=3) -> measured.
	detDec, err := capabilitypolicy.TryEvaluateCompetence(capabilitypolicy.CompetenceEvalInput{
		HasEvidence: true, Compatible: true, CountsConsistent: true,
		Eligible: 3, PassCount: 3,
	})
	if err != nil || !detDec.Valid || detDec.Competence != "measured" {
		t.Fatalf("deterministic panel -> %+v err=%v", detDec, err)
	}
}

func TestNormalizeFiveDimensionsAndAuthoritySignalsC09(t *testing.T) {
	five, err := capabilitypolicy.TryNormalizeFiveDimensions(capabilitypolicy.FiveDimensionsInput{
		Availability:      "available",
		ClaimedPermission: "granted",
		Competence:        "measured",
		Affordability:     "affordable",
		Fit:               "appropriate",
	})
	if err != nil {
		t.Fatal(err)
	}
	if five.Valid || five.Permission != "recheck_required" || five.CollapsesDimensions {
		t.Fatalf("expected invalid grant permission normalized to recheck_required, got %+v", five)
	}

	for _, sig := range []string{"experiment", "adoption_receipt", "forecast", "proposal", "stale_receipt", "reported_authority", "self_verified_proposal", "capability_reading", "competence_profile"} {
		auth, err := capabilitypolicy.TryClassifyAuthoritySignal(sig)
		if err != nil {
			t.Fatal(err)
		}
		if auth.BecomesGrant || auth.BecomesVerifiedOutcome || auth.ProvesSuperiority || auth.Permission != "recheck_required" || !auth.RequiresOwnerCheck {
			t.Fatalf("signal %q leaked authority: %+v", sig, auth)
		}
		if sig != "adoption_receipt" && auth.BecomesRuntimePolicy {
			t.Fatalf("signal %q unexpectedly adopted runtime policy: %+v", sig, auth)
		}
	}
}
