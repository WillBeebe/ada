package claimpolicy_test

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"testing"

	"github.com/WillBeebe/ada/self/internal/claimpolicy"
)

func TestFariSourceDigestLock(t *testing.T) {
	raw, err := os.ReadFile("claim.fari")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	got := hex.EncodeToString(sum[:])
	if got != claimpolicy.FariSourceDigest {
		t.Fatalf("claim.fari digest %s != locked %s; run go generate ./self/internal/claimpolicy", got, claimpolicy.FariSourceDigest)
	}
	if claimpolicy.FariModule != "claimpolicy" || claimpolicy.FariEdition != "fari 5" || claimpolicy.FariTarget != "go_lib" {
		t.Fatalf("unexpected Fari metadata: module=%q edition=%q target=%q",
			claimpolicy.FariModule, claimpolicy.FariEdition, claimpolicy.FariTarget)
	}
}

func TestValidateAxesTruthTable(t *testing.T) {
	origins := []string{"observed", "reported", "inferred", "hypothesized", "bogus", ""}
	findings := []string{"unknown", "supported", "verified", "disputed", "refuted", "bogus", ""}
	currencies := []string{"current", "stale", "superseded", "bogus", ""}

	for _, o := range origins {
		for _, f := range findings {
			for _, c := range currencies {
				dec, err := claimpolicy.TryValidateAxes(o, f, c)
				if err != nil {
					t.Fatalf("TryValidateAxes(%q,%q,%q) err: %v", o, f, c, err)
				}
				oOK := o == "observed" || o == "reported" || o == "inferred" || o == "hypothesized"
				fOK := f == "unknown" || f == "supported" || f == "verified" || f == "disputed" || f == "refuted"
				cOK := c == "current" || c == "stale" || c == "superseded"

				if !oOK || !fOK || !cOK {
					if dec.Valid || dec.UsableForSupport {
						t.Fatalf("invalid axis accepted: (%q,%q,%q) -> %+v", o, f, c, dec)
					}
					continue
				}
				if o == "hypothesized" && (f == "supported" || f == "verified") {
					if dec.Valid || dec.UsableForSupport || dec.Code != "hypothesis_cannot_be_verified" {
						t.Fatalf("hypothesis allowed positive finding: (%q,%q,%q) -> %+v", o, f, c, dec)
					}
					continue
				}
				if o == "reported" && f == "verified" {
					if dec.Valid || dec.UsableForSupport || dec.Code != "utterance_cannot_be_verified" {
						t.Fatalf("reported utterance allowed verified: (%q,%q,%q) -> %+v", o, f, c, dec)
					}
					continue
				}
				if !dec.Valid {
					t.Fatalf("valid axes rejected: (%q,%q,%q) -> %+v", o, f, c, dec)
				}
				wantUsable := c == "current" && (f == "supported" || f == "verified") && o != "hypothesized"
				if dec.UsableForSupport != wantUsable {
					t.Fatalf("usable mismatch for (%q,%q,%q): got %v want %v", o, f, c, dec.UsableForSupport, wantUsable)
				}
				if dec.RequiresReview != !wantUsable {
					t.Fatalf("requires_review mismatch for (%q,%q,%q): got %v want %v", o, f, c, dec.RequiresReview, !wantUsable)
				}
			}
		}
	}
}

func TestClassifyEdgeKindTruthTable(t *testing.T) {
	cases := []struct {
		kind        string
		valid       bool
		propInvalid bool
		acyclic     bool
		linear      bool
		contrary    bool
		taintsHyp   bool
	}{
		{"dependsOn", true, true, true, false, false, true},
		{"derivedFrom", true, true, true, false, false, true},
		{"supersedes", true, true, true, true, false, false},
		{"contradicts", true, false, false, false, true, false},
		{"motivates", true, false, false, false, false, false},
		{"unknown", false, false, false, false, false, false},
		{"", false, false, false, false, false, false},
	}
	for _, tc := range cases {
		dec, err := claimpolicy.TryClassifyEdgeKind(tc.kind)
		if err != nil {
			t.Fatalf("TryClassifyEdgeKind(%q) err: %v", tc.kind, err)
		}
		if dec.Valid != tc.valid ||
			dec.PropagatesInvalidation != tc.propInvalid ||
			dec.EnforcesAcyclic != tc.acyclic ||
			dec.EnforcesLinearChain != tc.linear ||
			dec.RepresentsContrary != tc.contrary ||
			dec.TaintsHypothesis != tc.taintsHyp {
			t.Fatalf("edge %q decision mismatch: got %+v want valid=%v prop=%v acyclic=%v linear=%v contrary=%v taint=%v",
				tc.kind, dec, tc.valid, tc.propInvalid, tc.acyclic, tc.linear, tc.contrary, tc.taintsHyp)
		}
	}
}

func TestEvaluateEvidenceTruthTable(t *testing.T) {
	origins := []string{"observed", "reported", "inferred", "hypothesized", "bogus"}
	bools := []bool{false, true}

	for _, origin := range origins {
		for _, advisory := range bools {
			for _, revoked := range bools {
				for _, stale := range bools {
					for _, selfSup := range bools {
						for _, hypAnc := range bools {
							for _, named := range bools {
								for _, req := range bools {
									for _, indep := range bools {
										for _, scope := range bools {
											for _, predAdmits := range bools {
												inp := claimpolicy.EvidenceAdmissibilityInput{
													SourceOrigin:          origin,
													IsAdvisory:            advisory,
													IsRevoked:             revoked,
													IsStale:               stale,
													IsSelfSupport:         selfSup,
													HasHypothesisAncestor: hypAnc,
													HasNamedMethod:        named,
													MethodRequired:        req,
													MethodIndependent:     indep,
													ScopeMatches:          scope,
													PredicateAdmitsOrigin: predAdmits,
												}
												dec, err := claimpolicy.TryEvaluateEvidence(inp)
												if err != nil {
													t.Fatalf("TryEvaluateEvidence(%+v) err: %v", inp, err)
												}
												// Invariant 1: Revoked MUST be removed and never admissible.
												if revoked {
													if !dec.MustRemove || dec.Admissible || dec.CountsAsIndependentSupport || dec.CountsAsVerification || dec.CountsAsCredibleContrary {
														t.Fatalf("revoked evidence leaked: inp=%+v dec=%+v", inp, dec)
													}
													continue
												}
												if dec.MustRemove {
													t.Fatalf("non-revoked marked must_remove: inp=%+v dec=%+v", inp, dec)
												}
												// Invariant 2: Advisory != evidence (C09).
												if advisory && (dec.Admissible || dec.CountsAsIndependentSupport || dec.CountsAsVerification || dec.CountsAsCredibleContrary) {
													t.Fatalf("advisory admitted as evidence: inp=%+v dec=%+v", inp, dec)
												}
												// Invariant 3: Hypothesis & descendants NEVER independent support/verification/contrary (C09).
												if (origin == "hypothesized" || hypAnc) && (dec.Admissible || dec.CountsAsIndependentSupport || dec.CountsAsVerification || dec.CountsAsCredibleContrary) {
													t.Fatalf("hypothesis/descendant admitted: inp=%+v dec=%+v", inp, dec)
												}
												// Invariant 4: Self-support, stale, out-of-scope, bogus origin NEVER admissible.
												if (selfSup || stale || !scope || origin == "bogus" || !predAdmits) && dec.Admissible {
													t.Fatalf("disallowed evidence admitted: inp=%+v dec=%+v", inp, dec)
												}
												// Invariant 5: Reported utterance NEVER counts as verification (C09).
												if origin == "reported" && dec.CountsAsVerification {
													t.Fatalf("reported utterance counted as verification: inp=%+v dec=%+v", inp, dec)
												}
												if origin == "reported" && req && dec.Admissible {
													t.Fatalf("reported utterance satisfied method_required: inp=%+v dec=%+v", inp, dec)
												}
												// Invariant 6: Verification ALWAYS requires named independent method.
												if dec.CountsAsVerification && (!named || !indep) {
													t.Fatalf("verification without named independent method: inp=%+v dec=%+v", inp, dec)
												}
											}
										}
									}
								}
							}
						}
					}
				}
			}
		}
	}
}

func TestEvaluateClaimStateAndTransitions(t *testing.T) {
	// 1. Revoked claim or sole support -> completely removed, no existence status.
	rev := claimpolicy.EvaluateClaimState(claimpolicy.ClaimStateInput{
		Origin:                "observed",
		HasRevokedSoleSupport: true,
		ScopeValid:            true,
	})
	if rev.Admitted || !rev.RemoveCompletely || rev.Usable || rev.Finding != "" || rev.Currency != "" {
		t.Fatalf("revoked sole support leaked status: %+v", rev)
	}

	// 2. Contradictory credible evidence -> disputed (never last-write-wins).
	disp := claimpolicy.EvaluateClaimState(claimpolicy.ClaimStateInput{
		Origin:                     "observed",
		MethodRequired:             true,
		HasNamedMethod:             true,
		HasIndependentVerification: true,
		HasIndependentSupport:      true,
		HasCredibleContrary:        true,
		MeetsRejectionRule:         false,
		ScopeValid:                 true,
	})
	if !disp.Admitted || disp.Finding != "disputed" || disp.Currency != "current" || disp.Usable {
		t.Fatalf("contradictory evidence should be disputed & unusable: %+v", disp)
	}

	// 3. Refutation meeting rejection rule -> refuted & unusable.
	ref := claimpolicy.EvaluateClaimState(claimpolicy.ClaimStateInput{
		Origin:                     "observed",
		MethodRequired:             true,
		HasNamedMethod:             true,
		HasIndependentVerification: true,
		HasIndependentSupport:      true,
		HasCredibleContrary:        true,
		MeetsRejectionRule:         true,
		ScopeValid:                 true,
	})
	if !ref.Admitted || ref.Finding != "refuted" || ref.Currency != "current" || ref.Usable {
		t.Fatalf("refuted claim mismatch: %+v", ref)
	}

	// 4. Hypothesis descendant cannot be supported or verified even if origin is observed/inferred.
	hypDesc := claimpolicy.EvaluateClaimState(claimpolicy.ClaimStateInput{
		Origin:                     "inferred",
		HasHypothesisAncestor:      true,
		HasNamedMethod:             true,
		HasIndependentVerification: true,
		HasIndependentSupport:      true,
		PolicyRevisionPresent:      true,
		ScopeValid:                 true,
	})
	if !hypDesc.Admitted || hypDesc.Finding != "unknown" || hypDesc.Usable {
		t.Fatalf("hypothesis descendant became positive: %+v", hypDesc)
	}

	// 5. Upstream invalidation marks inferred claim stale & unknown & unusable immediately.
	upInv := claimpolicy.EvaluateClaimState(claimpolicy.ClaimStateInput{
		Origin:                "inferred",
		UpstreamInvalidated:   true,
		HasIndependentSupport: true,
		PolicyRevisionPresent: true,
		ScopeValid:            true,
	})
	if !upInv.Admitted || upInv.Finding != "unknown" || upInv.Currency != "stale" || upInv.Usable {
		t.Fatalf("upstream invalidated claim mismatch: %+v", upInv)
	}

	// 6. Transition table rejects overwriting disputed/refuted with new independent_evidence.
	for _, st := range []string{"disputed", "refuted"} {
		td := claimpolicy.EvaluateClaimTransition(claimpolicy.ClaimTransitionInput{
			CurrentOrigin:     "observed",
			CurrentFinding:    st,
			CurrentCurrency:   "current",
			Trigger:           "independent_evidence",
			HasNamedMethod:    true,
			MethodIndependent: true,
			MethodRequired:    true,
		})
		if td.Allowed || td.NextFinding != st || td.Usable {
			t.Fatalf("transition allowed last-write-wins over %s: %+v", st, td)
		}
	}

	// 7. Chain integrity distinguishes missing_predecessor (incomplete_history) vs fork/cycle/dup (conflict) vs pin_mismatch (pin_changed).
	gap := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasMissingPredecessor: true})
	if gap.Valid || gap.Diagnostic != "incomplete_history" || gap.ConflictKind != "missing_predecessor" {
		t.Fatalf("gap decision mismatch: %+v", gap)
	}
	fork := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasFork: true})
	if fork.Valid || fork.Diagnostic != "conflict" || fork.ConflictKind != "correction_fork" {
		t.Fatalf("fork decision mismatch: %+v", fork)
	}
	pin := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{HasPinMismatch: true})
	if pin.Valid || pin.Diagnostic != "pin_changed" {
		t.Fatalf("pin mismatch decision wrong: %+v", pin)
	}
	ok := claimpolicy.EvaluateChainIntegrity(claimpolicy.ChainIntegrityInput{})
	if !ok.Valid || ok.Diagnostic != "" {
		t.Fatalf("clean chain rejected: %+v", ok)
	}
}
