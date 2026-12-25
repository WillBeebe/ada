package gate_test

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"testing"

	"github.com/WillBeebe/ada/tatrix/internal/gate"
)

func TestFariSourceDigestLock(t *testing.T) {
	raw, err := os.ReadFile("gate.fari")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	got := hex.EncodeToString(sum[:])
	if got != gate.FariSourceDigest {
		t.Fatalf("gate.fari digest %s != locked %s; run go generate ./tatrix", got, gate.FariSourceDigest)
	}
}

func TestReadyAndResolveTruthTables(t *testing.T) {
	for expected := uint32(0); expected <= 3; expected++ {
		for satisfied := uint32(0); satisfied <= 3; satisfied++ {
			for _, started := range []bool{false, true} {
				want := expected == satisfied && !started
				got, err := gate.TryReady(expected, satisfied, started)
				if err != nil || got != want {
					t.Fatalf("ready(%d,%d,%v) = (%v,%v) want %v", expected, satisfied, started, got, err, want)
				}
			}
		}
	}
	for _, adv := range []bool{false, true} {
		for _, sel := range []bool{false, true} {
			for _, fba := range []bool{false, true} {
				for _, fbv := range []bool{false, true} {
					want := uint8(0)
					if adv && sel {
						want = 1
					} else if !adv && fba && fbv {
						want = 2
					}
					got, err := gate.TryResolve(adv, sel, fba, fbv)
					if err != nil || got != want {
						t.Fatalf("resolve(%v,%v,%v,%v) = (%d,%v) want %d", adv, sel, fba, fbv, got, err, want)
					}
				}
			}
		}
	}
}

func TestEdgeReadyModes(t *testing.T) {
	// interface_only allows proceeding once parent completed with verified interface even without a win.
	got, err := gate.TryEdgeReadyStatus(gate.EdgeMode_EdgeInterfaceOnly(), true, true, false, 0, 2, false, false)
	if err != nil || got != 2 {
		t.Fatalf("interface_only baseline got (%d,%v) want 2", got, err)
	}
	// interface_only blocks if parent did not complete or interface failed.
	got, err = gate.TryEdgeReadyStatus(gate.EdgeMode_EdgeInterfaceOnly(), true, false, true, 3, 1, true, true)
	if err != nil || got != 0 {
		t.Fatalf("interface_only bad interface got (%d,%v) want 0", got, err)
	}
	// requires_win blocks without required win tier unless verified substitute allowed.
	got, err = gate.TryEdgeReadyStatus(gate.EdgeMode_EdgeRequiresWin(), true, true, true, 1, 2, false, false)
	if err != nil || got != 0 {
		t.Fatalf("requires_win insufficient tier got (%d,%v) want 0", got, err)
	}
	got, err = gate.TryEdgeReadyStatus(gate.EdgeMode_EdgeRequiresWin(), true, true, true, 2, 2, false, false)
	if err != nil || got != 1 {
		t.Fatalf("requires_win met tier got (%d,%v) want 1", got, err)
	}
	got, err = gate.TryEdgeReadyStatus(gate.EdgeMode_EdgeRequiresWin(), true, true, false, 0, 1, true, true)
	if err != nil || got != 3 {
		t.Fatalf("requires_win verified substitute got (%d,%v) want 3", got, err)
	}
}

func TestStandingAuthorizationAndQuarantine(t *testing.T) {
	base := gate.StandingAuthInput{
		Origin:                       "user",
		Creator:                      "operator",
		PolicyRev:                    1,
		Inherited:                    false,
		Target:                       "offline",
		AllowOffline:                 true,
		AllowCanary:                  true,
		AllowProduction:              false,
		AllowRollback:                true,
		SpendUsedMillicents:          100,
		SpendDeltaMillicents:         50,
		SpendCeilingMillicents:       1000,
		ParentSpendCeilingMillicents: 1000,
		ActiveConcurrency:            1,
		RequestedSlots:               1,
		ConcurrencyCeiling:           4,
		ParentConcurrencyCeiling:     4,
		DataPermitted:                true,
		HasRollback:                  true,
		Quarantined:                  false,
	}
	dec, err := gate.TryAuthorizeStanding(base)
	if err != nil || !dec.Allowed || dec.Code != 0 {
		t.Fatalf("user origin valid should allow: %+v err=%v", dec, err)
	}
	// tatrix inherited child is allowed without manual approval gate.
	child := base
	child.Origin = "tatrix"
	child.Inherited = true
	if dec, err := gate.TryAuthorizeStanding(child); err != nil || !dec.Allowed {
		t.Fatalf("tatrix inherited child should allow: %+v err=%v", dec, err)
	}
	// Unknown / self-authorizing coding agent origin denied.
	badOrigin := base
	badOrigin.Origin = "coding_agent"
	if dec, err := gate.TryAuthorizeStanding(badOrigin); err != nil || dec.Allowed || dec.Code != 1 {
		t.Fatalf("agent origin must deny: %+v err=%v", dec, err)
	}
	// Child trying to reset shared ceiling upwards is denied.
	escalate := child
	escalate.SpendCeilingMillicents = 2000
	if dec, err := gate.TryAuthorizeStanding(escalate); err != nil || dec.Allowed || dec.Code != 7 {
		t.Fatalf("ceiling escalation must deny: %+v err=%v", dec, err)
	}
	// Exceeding shared spend ceiling or concurrency ceiling is denied.
	overspend := child
	overspend.SpendUsedMillicents = 960
	if dec, err := gate.TryAuthorizeStanding(overspend); err != nil || dec.Allowed || dec.Code != 8 {
		t.Fatalf("overspend must deny: %+v err=%v", dec, err)
	}
	overconc := child
	overconc.ActiveConcurrency = 4
	if dec, err := gate.TryAuthorizeStanding(overconc); err != nil || dec.Allowed || dec.Code != 9 {
		t.Fatalf("over concurrency must deny: %+v err=%v", dec, err)
	}
	// Missing rollback path or production without allow flag is denied.
	noRB := base
	noRB.HasRollback = false
	if dec, err := gate.TryAuthorizeStanding(noRB); err != nil || dec.Allowed || dec.Code != 4 {
		t.Fatalf("missing rollback must deny: %+v err=%v", dec, err)
	}
	prodDenied := base
	prodDenied.Target = "production"
	if dec, err := gate.TryAuthorizeStanding(prodDenied); err != nil || dec.Allowed || dec.Code != 6 {
		t.Fatalf("unpermitted target must deny: %+v err=%v", dec, err)
	}
	// Quarantine / no-reopen-by-rename for A3 and E4.
	for _, tc := range []struct {
		id, key, parent string
		flag            bool
		want            bool
	}{
		{"a3", "foo", "", false, true},
		{"E4", "bar", "", false, true},
		{"n99", "rebrand_fixed_560ms_v2", "", false, true},
		{"n100", "threshold_retest_new", "", false, true},
		{"n101", "disable_learning_mode", "", false, true},
		{"n102", "fresh_variant", "A3", false, true},
		{"n103", "valid_hyp", "", true, true},
		{"n104", "a3_v2", "", false, true},
		{"n105", "reopen e4 experiment", "", false, true},
		{"n106", "560 ms endpoint baseline", "", false, true},
		{"b2", "neural_vad_v2", "", false, false},
		{"a300", "acoustic_a300_filter", "", false, false},
	} {
		q, err := gate.TryIsQuarantinedTreatment(tc.id, tc.key, tc.parent, tc.flag)
		if err != nil || q != tc.want {
			t.Fatalf("quarantine(%+v) = (%v,%v) want %v", tc, q, err, tc.want)
		}
	}
	// Delegation guard: fail closed on zero value, missing metadata, tampered contract,
	// mismatched patch digests, failed/skipped checks, missing switch/rollback, or incomplete tests.
	const pDigest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	goodDel := gate.DelegationGuardInput{
		ExpectedEvaluatorDigest:   "eval-sha-frozen",
		ObservedEvaluatorDigest:   "eval-sha-frozen",
		ExpectedEligibilityDigest: "elig-sha-frozen",
		ObservedEligibilityDigest: "elig-sha-frozen",
		ExpectedDataRightsDigest:  "rights-sha-frozen",
		ObservedDataRightsDigest:  "rights-sha-frozen",
		ExpectedBudgetCeiling:     5000,
		ObservedBudgetCeiling:     5000,
		IsolatedDiffVerified:      true,
		WorkAreaContained:         true,
		RedactionOk:               true,
		InspectedPatchDigest:      pDigest,
		FinalPatchDigest:          pDigest,
		BuildPatchDigest:          pDigest,
		RacePatchDigest:           pDigest,
		ParityPatchDigest:         pDigest,
		RegressionPatchDigest:     pDigest,
		CompatPatchDigest:         pDigest,
		AcceptancePatchDigest:     pDigest,
		BuildOk:                   true,
		RaceOk:                    true,
		PolicyParityOk:            true,
		RegressionOk:              true,
		CompatibilityOk:           true,
		ExpectedFeatureSwitch:     "enable_fast_beam",
		ObservedFeatureSwitch:     "enable_fast_beam",
		DefaultOff:                true,
		HasRollback:               true,
		RequiredAcceptanceCount:   2,
		PassedAcceptanceCount:     2,
		AllRequiredTestsPassed:    true,
	}
	if dec, err := gate.TryEvaluateDelegation(goodDel); err != nil || !dec.Allowed || dec.Code != 0 {
		t.Fatalf("good delegation should admit: %+v err=%v", dec, err)
	}
	if ok, err := gate.TryAdmitDelegation(goodDel); err != nil || !ok {
		t.Fatalf("good delegation bool helper should admit: %v %v", ok, err)
	}
	// Zero-value input must fail closed (code 1).
	if dec, err := gate.TryEvaluateDelegation(gate.DelegationGuardInput{}); err != nil || dec.Allowed || dec.Code != 1 {
		t.Fatalf("zero-value delegation must deny with code 1: %+v err=%v", dec, err)
	}
	// Omitted frozen metadata must deny (code 2).
	omittedEval := goodDel
	omittedEval.ObservedEvaluatorDigest = ""
	if dec, err := gate.TryEvaluateDelegation(omittedEval); err != nil || dec.Allowed || dec.Code != 2 {
		t.Fatalf("omitted evaluator digest must deny with code 2: %+v err=%v", dec, err)
	}
	omittedBudget := goodDel
	omittedBudget.ObservedBudgetCeiling = 0
	if dec, err := gate.TryEvaluateDelegation(omittedBudget); err != nil || dec.Allowed || dec.Code != 2 {
		t.Fatalf("omitted budget must deny with code 2: %+v err=%v", dec, err)
	}
	// Altered evaluator or budget must deny (code 3).
	tampered := goodDel
	tampered.ObservedEvaluatorDigest = "eval-hacked"
	if dec, err := gate.TryEvaluateDelegation(tampered); err != nil || dec.Allowed || dec.Code != 3 {
		t.Fatalf("tampered evaluator must deny with code 3: %+v err=%v", dec, err)
	}
	tamperedBudget := goodDel
	tamperedBudget.ObservedBudgetCeiling = 9999
	if dec, err := gate.TryEvaluateDelegation(tamperedBudget); err != nil || dec.Allowed || dec.Code != 3 {
		t.Fatalf("tampered budget must deny with code 3: %+v err=%v", dec, err)
	}
	// Changed patch digest across any check or final re-inspection must deny (code 6).
	changedFinal := goodDel
	changedFinal.FinalPatchDigest = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	if dec, err := gate.TryEvaluateDelegation(changedFinal); err != nil || dec.Allowed || dec.Code != 6 {
		t.Fatalf("changed final patch digest must deny with code 6: %+v err=%v", dec, err)
	}
	missingRaceDigest := goodDel
	missingRaceDigest.RacePatchDigest = ""
	if dec, err := gate.TryEvaluateDelegation(missingRaceDigest); err != nil || dec.Allowed || dec.Code != 6 {
		t.Fatalf("missing race patch digest must deny with code 6: %+v err=%v", dec, err)
	}
	// Skipped/failed check must deny (code 7).
	failedBuild := goodDel
	failedBuild.BuildOk = false
	if dec, err := gate.TryEvaluateDelegation(failedBuild); err != nil || dec.Allowed || dec.Code != 7 {
		t.Fatalf("failed build must deny with code 7: %+v err=%v", dec, err)
	}
	// Incomplete required acceptance tests must deny (code 9).
	missingTests := goodDel
	missingTests.PassedAcceptanceCount = 1
	if dec, err := gate.TryEvaluateDelegation(missingTests); err != nil || dec.Allowed || dec.Code != 9 {
		t.Fatalf("incomplete acceptance tests must deny with code 9: %+v err=%v", dec, err)
	}
	zeroReqTests := goodDel
	zeroReqTests.RequiredAcceptanceCount = 0
	if dec, err := gate.TryEvaluateDelegation(zeroReqTests); err != nil || dec.Allowed || dec.Code != 9 {
		t.Fatalf("zero required acceptance tests must deny with code 9: %+v err=%v", dec, err)
	}
}
