package intentionpolicy_test

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"strings"
	"testing"

	"github.com/WillBeebe/ada/self/internal/intentionpolicy"
)

func TestFariSourceDigestLock(t *testing.T) {
	raw, err := os.ReadFile("intention.fari")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	got := hex.EncodeToString(sum[:])
	if got != intentionpolicy.FariSourceDigest {
		t.Fatalf("intention.fari digest %s != locked %s; run go generate ./self/internal/intentionpolicy", got, intentionpolicy.FariSourceDigest)
	}
	if intentionpolicy.FariModule != "intentionpolicy" || intentionpolicy.FariEdition != "fari 5" || intentionpolicy.FariTarget != "go_lib" {
		t.Fatalf("unexpected Fari metadata: module=%q edition=%q target=%q",
			intentionpolicy.FariModule, intentionpolicy.FariEdition, intentionpolicy.FariTarget)
	}
}

func TestObjectiveTransitionTruthTable(t *testing.T) {
	// C08/C09: Every combination of proposal adoption / declaration / withdrawal / duty closure.
	for _, kind := range []string{"assigned", "standing", "proposed", "rogue"} {
		for _, propState := range []string{"", "proposed", "withdrawn", "rejected", "adopted"} {
			for _, action := range []string{"declare", "adopt", "withdraw", "close_duty", "reject", "unknown_op"} {
				for _, hasOwner := range []bool{false, true} {
					for _, ownerAuth := range []bool{false, true} {
						for _, openDuty := range []bool{false, true} {
							for _, selfVerified := range []bool{false, true} {
								inp := intentionpolicy.ObjectiveTransitionInput{
									CurrentKind:          kind,
									CurrentProposalState: propState,
									Action:               action,
									TargetKind:           "assigned",
									HasOwnerRef:          hasOwner,
									OwnerAuthorized:      ownerAuth,
									HasOpenDuty:          openDuty,
									SelfVerifiedOnly:     selfVerified,
								}
								dec, err := intentionpolicy.TryEvaluateObjectiveTransition(inp)
								if err != nil {
									t.Fatalf("TryEvaluateObjectiveTransition(%+v) error: %v", inp, err)
								}
								// Invariant 1: Withdrawing an intention NEVER cancels an open signed duty.
								if action == "withdraw" {
									if dec.CancelsOpenDuty {
										t.Fatalf("withdraw canceled open duty: inp=%+v dec=%+v", inp, dec)
									}
									if kind != "rogue" && (propState == "" || propState == "withdrawn" || propState == "adopted" || (kind == "proposed" && (propState == "proposed" || propState == "rejected"))) {
										if dec.DutyRemainsOpen != openDuty {
											t.Fatalf("withdraw duty_remains_open=%v want %v: inp=%+v dec=%+v", dec.DutyRemainsOpen, openDuty, inp, dec)
										}
									}
								}
								// Invariant 2: A proposed objective CANNOT become owed without an independent owner ref & auth.
								if dec.NextKind == "proposed" && dec.IsOwed {
									t.Fatalf("proposed objective became owed: inp=%+v dec=%+v", inp, dec)
								}
								if action == "adopt" && (!hasOwner || !ownerAuth || selfVerified) {
									if dec.Allowed || (kind == "proposed" && dec.IsOwed) || (!openDuty && !hasOwner && dec.IsOwed) {
										t.Fatalf("unverified adoption succeeded or became owed: inp=%+v dec=%+v", inp, dec)
									}
								}
								// Invariant 3: Only independent owner authorization may close an open duty.
								if dec.CancelsOpenDuty && (!hasOwner || !ownerAuth || selfVerified || action != "close_duty") {
									t.Fatalf("duty closed without owner auth: inp=%+v dec=%+v", inp, dec)
								}
							}
						}
					}
				}
			}
		}
	}

	// Explicit positive adoption by owner into standing or assigned.
	for _, target := range []string{"assigned", "standing"} {
		dec, err := intentionpolicy.TryEvaluateObjectiveTransition(intentionpolicy.ObjectiveTransitionInput{
			CurrentKind:          "proposed",
			CurrentProposalState: "proposed",
			Action:               "adopt",
			TargetKind:           target,
			HasOwnerRef:          true,
			OwnerAuthorized:      true,
			HasOpenDuty:          false,
			SelfVerifiedOnly:     false,
		})
		if err != nil || !dec.Allowed || !dec.IsOwed || dec.NextKind != target || dec.NextProposalState != "adopted" {
			t.Fatalf("owner adoption to %s failed: dec=%+v err=%v", target, dec, err)
		}
	}
	// Reject invalid adoption target.
	dec, err := intentionpolicy.TryEvaluateObjectiveTransition(intentionpolicy.ObjectiveTransitionInput{
		CurrentKind:          "proposed",
		CurrentProposalState: "proposed",
		Action:               "adopt",
		TargetKind:           "proposed",
		HasOwnerRef:          true,
		OwnerAuthorized:      true,
	})
	if err != nil || dec.Allowed || dec.IsOwed {
		t.Fatalf("adopt into proposed must deny: dec=%+v err=%v", dec, err)
	}
}

func TestSourceJoinTruthTable(t *testing.T) {
	for _, explicitID := range []bool{false, true} {
		for _, exists := range []bool{false, true} {
			for _, sameAud := range []bool{false, true} {
				for _, heuristic := range []bool{false, true} {
					dec, err := intentionpolicy.TryClassifySourceJoin(intentionpolicy.SourceJoinInput{
						HasExplicitNativeId: explicitID,
						TargetExists:        exists,
						SameAudience:        sameAud,
						HeuristicMatchOnly:  heuristic,
					})
					if err != nil {
						t.Fatalf("TryClassifySourceJoin error: %v", err)
					}
					wantLinked := explicitID && exists && sameAud
					wantStatus := "unlinked"
					if wantLinked {
						wantStatus = "linked"
					}
					if dec.Linked != wantLinked || dec.Status != wantStatus {
						t.Fatalf("join(%v,%v,%v,%v) = %+v want linked=%v status=%s",
							explicitID, exists, sameAud, heuristic, dec, wantLinked, wantStatus)
					}
					if !explicitID && heuristic && !dec.HeuristicRejected {
						t.Fatalf("expected heuristic_rejected=true when explicitID=false and heuristic=true: %+v", dec)
					}
				}
			}
		}
	}
}

func TestObservationStateTruthTable(t *testing.T) {
	for _, applicable := range []bool{false, true} {
		for _, avail := range []bool{false, true} {
			for _, fresh := range []bool{false, true} {
				for _, measured := range []bool{false, true} {
					for _, isZero := range []bool{false, true} {
						for _, hasPrior := range []bool{false, true} {
							dec, err := intentionpolicy.TryClassifyObservationState(intentionpolicy.ObservationClassInput{
								Applicable:          applicable,
								SourceAvailable:     avail,
								SourceFresh:         fresh,
								HasMeasurement:      measured,
								ValueIsZero:         isZero,
								HasPriorObservation: hasPrior,
							})
							if err != nil {
								t.Fatalf("TryClassifyObservationState error: %v", err)
							}
							var wantState string
							var wantCurrent, wantMissing bool
							switch {
							case !applicable:
								wantState, wantCurrent, wantMissing = "not_applicable", true, false
							case !avail:
								if hasPrior {
									wantState = "last_observed"
								} else {
									wantState = "unknown"
								}
								wantCurrent, wantMissing = false, true
							case !fresh:
								if hasPrior || measured {
									wantState = "last_observed"
								} else {
									wantState = "unknown"
								}
								wantCurrent, wantMissing = false, !measured
							case !measured:
								if hasPrior {
									wantState = "last_observed"
								} else {
									wantState = "unknown"
								}
								wantCurrent, wantMissing = false, true
							case isZero:
								wantState, wantCurrent, wantMissing = "zero", true, false
							default:
								wantState, wantCurrent, wantMissing = "observed", true, false
							}
							if dec.State != wantState || dec.IsCurrent != wantCurrent || dec.IsMissingNotZero != wantMissing {
								t.Fatalf("obs(%v,%v,%v,%v,%v,%v) = %+v want (%s,%v,%v)",
									applicable, avail, fresh, measured, isZero, hasPrior,
									dec, wantState, wantCurrent, wantMissing)
							}
						}
					}
				}
			}
		}
	}
}

func TestLedgerOverlayRollbackReceiptsAndBounds(t *testing.T) {
	fresh := intentionpolicy.LedgerOverlayInput{
		LedgerAudienceIsolated: true,
		AudienceMatches:        true,
		LedgerPresent:          true,
		CheckpointMatches:      true,
		PolicyMatches:          true,
		ConfigMatches:          true,
		HostRevMatches:         true,
		LedgerHostRevMatches:   true,
		DisclosureMatches:      true,
		RevocationMatches:      true,
		Expired:                false,
		HostQuarantined:        false,
	}
	if dec, err := intentionpolicy.TryEvaluateLedgerOverlay(fresh); err != nil || !dec.Admit || dec.Verdict != "fresh" {
		t.Fatalf("fresh overlay unexpected: %+v err=%v", dec, err)
	}

	// Non-isolated or mismatched audience MUST return unavailable.
	for name, mut := range map[string]func(*intentionpolicy.LedgerOverlayInput){
		"not_isolated":      func(in *intentionpolicy.LedgerOverlayInput) { in.LedgerAudienceIsolated = false },
		"ledger_absent":     func(in *intentionpolicy.LedgerOverlayInput) { in.LedgerPresent = false },
		"audience_mismatch": func(in *intentionpolicy.LedgerOverlayInput) { in.AudienceMatches = false },
	} {
		in := fresh
		mut(&in)
		dec, err := intentionpolicy.TryEvaluateLedgerOverlay(in)
		if err != nil || dec.Admit || dec.Verdict != "unavailable" || dec.Diagnostic != "unavailable" {
			t.Fatalf("%s overlay got %+v err=%v, want unavailable", name, dec, err)
		}
	}

	// C13 stale checkpoint / policy / config / host_rev / disclosure / revocation / expiry MUST trigger rebuild.
	for name, mut := range map[string]func(*intentionpolicy.LedgerOverlayInput){
		"checkpoint_L9_vs_L10": func(in *intentionpolicy.LedgerOverlayInput) { in.CheckpointMatches = false },
		"policy_only_drift":    func(in *intentionpolicy.LedgerOverlayInput) { in.PolicyMatches = false },
		"config_swap":          func(in *intentionpolicy.LedgerOverlayInput) { in.ConfigMatches = false },
		"host_rev":             func(in *intentionpolicy.LedgerOverlayInput) { in.HostRevMatches = false },
		"ledger_host_rev":      func(in *intentionpolicy.LedgerOverlayInput) { in.LedgerHostRevMatches = false },
		"disclosure_rev":       func(in *intentionpolicy.LedgerOverlayInput) { in.DisclosureMatches = false },
		"revocation_watermark": func(in *intentionpolicy.LedgerOverlayInput) { in.RevocationMatches = false },
		"expired":              func(in *intentionpolicy.LedgerOverlayInput) { in.Expired = true },
	} {
		in := fresh
		mut(&in)
		dec, err := intentionpolicy.TryEvaluateLedgerOverlay(in)
		if err != nil || dec.Admit || dec.Verdict != "pin_changed" || !dec.RebuildRequired {
			t.Fatalf("%s overlay got %+v err=%v, want pin_changed+rebuild", name, dec, err)
		}
	}

	quar := fresh
	quar.HostQuarantined = true
	if dec, err := intentionpolicy.TryEvaluateLedgerOverlay(quar); err != nil || dec.Admit || dec.Verdict != "stale_owner" {
		t.Fatalf("quarantined overlay got %+v err=%v, want stale_owner", dec, err)
	}

	// Rollback preservation checks (C08, C13).
	rbOK := intentionpolicy.RollbackCheckInput{
		LiveCheckpointNonEmpty:         true,
		PreservedCheckpointMatchesLive: true,
		LiveDutyCount:                  2,
		PreservedDutyCount:             2,
		LiveHoldCount:                  1,
		PreservedHoldCount:             1,
		LiveVetoCount:                  0,
		PreservedVetoCount:             0,
		LiveUncertainOpCount:           1,
		PreservedUncertainOpCount:      1,
		SequenceMonotonic:              true,
		CurrentConfigPreserved:         true,
	}
	if dec, err := intentionpolicy.TryEvaluateRollbackPreservation(rbOK); err != nil || !dec.Admitted {
		t.Fatalf("valid rollback denied: %+v err=%v", dec, err)
	}
	for name, mut := range map[string]func(*intentionpolicy.RollbackCheckInput){
		"checkpoint_downgrade": func(r *intentionpolicy.RollbackCheckInput) { r.PreservedCheckpointMatchesLive = false },
		"dropped_duty":         func(r *intentionpolicy.RollbackCheckInput) { r.PreservedDutyCount = 1 },
		"cleared_hold":         func(r *intentionpolicy.RollbackCheckInput) { r.PreservedHoldCount = 0 },
		"dropped_veto":         func(r *intentionpolicy.RollbackCheckInput) { r.LiveVetoCount = 1; r.PreservedVetoCount = 0 },
		"dropped_op7":          func(r *intentionpolicy.RollbackCheckInput) { r.PreservedUncertainOpCount = 0 },
		"seq_regressed":        func(r *intentionpolicy.RollbackCheckInput) { r.SequenceMonotonic = false },
		"config_regressed":     func(r *intentionpolicy.RollbackCheckInput) { r.CurrentConfigPreserved = false },
	} {
		in := rbOK
		mut(&in)
		dec, err := intentionpolicy.TryEvaluateRollbackPreservation(in)
		if err != nil || dec.Admitted {
			t.Fatalf("rollback defect %s unexpectedly admitted: %+v err=%v", name, dec, err)
		}
	}

	// Receipt separation, slot kind enforcement & op-7 & C09 signals.
	rEq, err := intentionpolicy.TryEvaluateReceiptPair(intentionpolicy.ReceiptPairInput{
		HasDelivery: true, DeliveryKindOk: true, DeliveryRefEqReview: true, DeliveryMatchesTarget: true, DeliveryScopeOk: true,
		HasReview: true, ReviewKindOk: true, ReviewMatchesTarget: true, ReviewScopeOk: true,
	})
	if err != nil || rEq.Valid || rEq.Code != "delivery_equals_review" || rEq.ReviewStatus != "unknown" {
		t.Fatalf("delivery==review got %+v err=%v", rEq, err)
	}
	rBadRevKind, err := intentionpolicy.TryEvaluateReceiptPair(intentionpolicy.ReceiptPairInput{
		HasReview: true, ReviewKindOk: false, ReviewMatchesTarget: true, ReviewScopeOk: true,
	})
	if err != nil || rBadRevKind.Valid || rBadRevKind.Code != "invalid_review_kind" || rBadRevKind.ReviewStatus != "unknown" {
		t.Fatalf("invalid review kind got %+v err=%v", rBadRevKind, err)
	}
	rBadDelKind, err := intentionpolicy.TryEvaluateReceiptPair(intentionpolicy.ReceiptPairInput{
		HasDelivery: true, DeliveryKindOk: false, DeliveryMatchesTarget: true, DeliveryScopeOk: true,
	})
	if err != nil || rBadDelKind.Valid || rBadDelKind.Code != "invalid_delivery_kind" || rBadDelKind.DeliveryStatus != "unknown" {
		t.Fatalf("invalid delivery kind got %+v err=%v", rBadDelKind, err)
	}
	rDelOnly, err := intentionpolicy.TryEvaluateReceiptPair(intentionpolicy.ReceiptPairInput{
		HasDelivery: true, DeliveryKindOk: true, DeliveryMatchesTarget: true, DeliveryScopeOk: true,
	})
	if err != nil || !rDelOnly.Valid || rDelOnly.DeliveryStatus != "confirmed" || rDelOnly.ReviewStatus != "unknown" {
		t.Fatalf("delivery only got %+v err=%v", rDelOnly, err)
	}
	rScopeFail, err := intentionpolicy.TryEvaluateReceiptPair(intentionpolicy.ReceiptPairInput{
		HasReview: true, ReviewKindOk: true, ReviewMatchesTarget: true, ReviewScopeOk: false,
	})
	if err != nil || !rScopeFail.Valid || rScopeFail.ReviewStatus != "unknown" {
		t.Fatalf("scope mismatch review got %+v err=%v", rScopeFail, err)
	}

	op7, err := intentionpolicy.TryEvaluateUncertainOp("unknown", 1)
	if err != nil || !op7.LookupRequired || !op7.DoNotRepeat || op7.AssumedFailed {
		t.Fatalf("op-7 got %+v err=%v", op7, err)
	}

	for _, sig := range []string{"report_of_authority", "forecast", "stale_receipt", "self_verified_proposal", "inferred_preference"} {
		dec, err := intentionpolicy.TryEvaluateAuthoritySignal(sig)
		if err != nil || dec.BecomesGrant || dec.BecomesSourceFact || dec.BecomesVerifiedOutcome || dec.BecomesOwedDuty {
			t.Fatalf("untrusted signal %q yielded authority/fact: %+v err=%v", sig, dec, err)
		}
	}

	// Bounds trap: oversized Utf8<0, 32> returns F5TrapError via Try*.
	if _, err := intentionpolicy.TryEvaluateUncertainOp(strings.Repeat("x", 33), 1); err == nil {
		t.Fatal("expected F5-BOUND trap for oversized outcome")
	}
	if _, err := intentionpolicy.TryEvaluateAuthoritySignal(string([]byte{0xff})); err == nil {
		t.Fatal("expected F5 trap for invalid UTF-8")
	}

	// Historic disclosure validation truth table before carrying historic refs on restore.
	for _, tc := range []struct {
		name         string
		in           intentionpolicy.HistoricDisclosureInput
		wantCarry    bool
		wantWithhold bool
	}{
		{
			name: "missing_validation_with_historic_refs",
			in: intentionpolicy.HistoricDisclosureInput{
				HasHistoricRefs: true, DisclosureRevMatches: true, RevocationWmMatches: true,
			},
			wantCarry: false, wantWithhold: true,
		},
		{
			name: "missing_validation_disclosure_changed",
			in: intentionpolicy.HistoricDisclosureInput{
				HasHistoricRefs: false, DisclosureRevMatches: false, RevocationWmMatches: true,
			},
			wantCarry: false, wantWithhold: true,
		},
		{
			name: "missing_validation_revocation_changed",
			in: intentionpolicy.HistoricDisclosureInput{
				HasHistoricRefs: false, DisclosureRevMatches: true, RevocationWmMatches: false,
			},
			wantCarry: false, wantWithhold: true,
		},
		{
			name: "validated_and_denied_ref_filtered",
			in: intentionpolicy.HistoricDisclosureInput{
				HasHistoricRefs: true, CurrentDisclosureValidated: true, RefExplicitlyDenied: true,
			},
			wantCarry: false, wantWithhold: false,
		},
		{
			name: "validated_and_permitted",
			in: intentionpolicy.HistoricDisclosureInput{
				HasHistoricRefs: true, CurrentDisclosureValidated: true,
			},
			wantCarry: true, wantWithhold: false,
		},
	} {
		dec, err := intentionpolicy.TryEvaluateHistoricDisclosure(tc.in)
		if err != nil {
			t.Fatalf("%s error: %v", tc.name, err)
		}
		if dec.CarryRef != tc.wantCarry || dec.MustWithholdRestore != tc.wantWithhold {
			t.Fatalf("%s got %+v want carry=%v withhold=%v", tc.name, dec, tc.wantCarry, tc.wantWithhold)
		}
	}
}
