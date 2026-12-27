package tatrix

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"math"
	"slices"
	"sort"
	"strings"
	"unicode/utf8"

	adptatrix "github.com/WillBeebe/ada/adapters/tatrix"
	"github.com/WillBeebe/ada/self"
	coretatrix "github.com/WillBeebe/ada/tatrix"
)

// ReadJSONFromFS reads a bounded UTF-8 JSON file strictly read-only from fsys.
// Rejects non-positive or oversized maxBytes and files exceeding maxBytes.
func ReadJSONFromFS(fsys fs.FS, name string, maxBytes int) ([]byte, error) {
	if fsys == nil {
		return nil, self.NewError(self.DiagUnavailable, "read-only filesystem is required", self.ErrUnavailable)
	}
	if maxBytes <= 0 || maxBytes > self.MaxObjectBytes {
		return nil, self.NewError(self.DiagBudgetExceeded, "maxBytes out of range", self.ErrInvalid)
	}
	f, err := fsys.Open(name)
	if err != nil {
		return nil, self.NewError(self.DiagUnavailable, fmt.Sprintf("open %s: %v", name, err), self.ErrUnavailable)
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, int64(maxBytes)+1))
	if err != nil {
		return nil, self.NewError(self.DiagUnavailable, fmt.Sprintf("read %s: %v", name, err), self.ErrUnavailable)
	}
	if len(raw) > maxBytes {
		return nil, self.NewError(self.DiagBudgetExceeded, fmt.Sprintf("file %s exceeds %d bytes", name, maxBytes), self.ErrBudgetExceeded)
	}
	return raw, nil
}

// DecodeStandaloneReportJSON strictly decodes a read-only ada/tatrix.Report JSON blob.
func DecodeStandaloneReportJSON(raw []byte, maxBytes int) (coretatrix.Report, error) {
	var out coretatrix.Report
	if err := decodeStrictUpstreamJSON(raw, maxBytes, &out); err != nil {
		return coretatrix.Report{}, err
	}
	return out, nil
}

// DecodeStagingIndexJSON strictly decodes a read-only ada/tatrix.StagingIndex JSON blob.
func DecodeStagingIndexJSON(raw []byte, maxBytes int) (coretatrix.StagingIndex, error) {
	var out coretatrix.StagingIndex
	if err := decodeStrictUpstreamJSON(raw, maxBytes, &out); err != nil {
		return coretatrix.StagingIndex{}, err
	}
	return out, nil
}

// DecodePortfolioStateJSON strictly decodes a read-only ada/tatrix.PortfolioState JSON blob.
func DecodePortfolioStateJSON(raw []byte, maxBytes int) (coretatrix.PortfolioState, error) {
	var out coretatrix.PortfolioState
	if err := decodeStrictUpstreamJSON(raw, maxBytes, &out); err != nil {
		return coretatrix.PortfolioState{}, err
	}
	return out, nil
}

// DecodeRolloutLedgerJSON strictly decodes a read-only ada/adapters/tatrix.RolloutLedger JSON blob.
func DecodeRolloutLedgerJSON(raw []byte, maxBytes int) (adptatrix.RolloutLedger, error) {
	var out adptatrix.RolloutLedger
	if err := decodeStrictUpstreamJSON(raw, maxBytes, &out); err != nil {
		return adptatrix.RolloutLedger{}, err
	}
	return out, nil
}

// DecodeExperimentStatusJSON strictly decodes a read-only ExperimentStatusResponse JSON blob.
func DecodeExperimentStatusJSON(raw []byte, maxBytes int) (adptatrix.ExperimentStatusResponse, error) {
	var out adptatrix.ExperimentStatusResponse
	if err := decodeStrictUpstreamJSON(raw, maxBytes, &out); err != nil {
		return adptatrix.ExperimentStatusResponse{}, err
	}
	return out, nil
}

func decodeStrictUpstreamJSON(raw []byte, maxBytes int, dst any) error {
	if maxBytes <= 0 || maxBytes > self.MaxObjectBytes {
		return self.NewError(self.DiagBudgetExceeded, "maxBytes out of range", self.ErrInvalid)
	}
	if len(raw) == 0 || len(raw) > maxBytes {
		return self.NewError(self.DiagBudgetExceeded, "JSON payload empty or exceeds maxBytes", self.ErrBudgetExceeded)
	}
	if !utf8.Valid(raw) {
		return self.NewError(self.DiagCorrupt, "invalid UTF-8 in upstream Tatrix JSON", self.ErrCorrupt)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return self.NewError(self.DiagIncompatible, fmt.Sprintf("strict decode Tatrix JSON: %v", err), self.ErrInvalid)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return self.NewError(self.DiagIncompatible, "trailing data after Tatrix JSON value", self.ErrInvalid)
	}
	return nil
}

func upstreamIDsRevoked(subj self.Subject, pk, srcID string, ids, labels []string, revs []self.RevocationRecord, denied []string) bool {
	for _, l := range labels {
		if slices.Contains(denied, l) {
			return true
		}
	}
	matchesRecordOrLabel := func(rv self.RevocationRecord, id string) bool {
		if !rv.Subject.Equal(subj) || (rv.Partition != "" && rv.Partition != pk) {
			return false
		}
		if rv.RecordID == "" && rv.LabelRef == "" {
			return srcID != "" && rv.SourceID == srcID
		}
		if rv.RecordID != "" && rv.RecordID != id {
			return false
		}
		return rv.LabelRef == "" || slices.Contains(labels, rv.LabelRef)
	}
	for _, id := range ids {
		if id == "" {
			continue
		}
		if slices.Contains(denied, id) {
			return true
		}
		if slices.ContainsFunc(revs, func(rv self.RevocationRecord) bool {
			return rv.AppliesTo(subj, pk, srcID, id, labels) || matchesRecordOrLabel(rv, id)
		}) {
			return true
		}
	}
	return slices.ContainsFunc(revs, func(rv self.RevocationRecord) bool {
		return rv.AppliesTo(subj, pk, srcID, "", labels) || matchesRecordOrLabel(rv, "")
	})
}

func mapStandaloneReceipt(sr StandaloneReceipt, defaultSrcID string, aud self.Audience, revs []self.RevocationRecord, denied []string) ([]self.DevelopmentRecordInput, []string, error) {
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	srcID := firstNonEmpty(sr.SourceID, defaultSrcID)
	campaign := firstNonEmpty(sr.Report.Campaign, "campaign")
	single := len(sr.Report.Entries) == 1

	entries := slices.Clone(sr.Report.Entries)
	sort.Slice(entries, func(i, j int) bool { return entries[i].ID < entries[j].ID })

	var out []self.DevelopmentRecordInput
	var revokedIDs []string

	for _, e := range entries {
		entryID := buildScopedDevID("standalone", campaign, e.ID)
		adoptRef := resolveNodeRef(sr.NodeOwnerAdoptionRefs, e.ID, sr.OwnerAdoptionRef, single)
		withdrawRef := resolveNodeRef(sr.NodeOwnerWithdrawalRefs, e.ID, sr.OwnerWithdrawalRef, single)
		prevClaim := resolveNodeRef(sr.NodePreviousClaimRefs, e.ID, sr.PreviousClaimRef, single)
		nextClaim := resolveNodeRef(sr.NodeNextClaimRefs, e.ID, sr.NextClaimRef, single)
		trialRef := standaloneTrialRef(campaign, sr.Report.Pin, e, pk)

		var pin *coretatrix.CandidatePin
		var staleReason, rbReason, stagingCtrlDigest string
		if sr.Staging != nil {
			stagingCtrlDigest = sr.Staging.ControlDigest
			if e.CandidatePin != "" {
				if p, ok := sr.Staging.Pins[e.CandidatePin]; ok {
					cp := p
					pin = &cp
				}
				rbReason = sr.Staging.RolledBackPins[e.CandidatePin]
			}
			staleReason = sr.Staging.StaleNodes[e.ID]
		}
		ctrlDigest := firstNonEmpty(sr.ControlDigest, stagingCtrlDigest)
		if e.StaleReason != "" {
			staleReason = e.StaleReason
		}
		controlChanged := sr.PriorControlDigest != "" && ctrlDigest != "" && sr.PriorControlDigest != ctrlDigest
		isRolledBack := withdrawRef != nil || e.RollbackStatus == "rolled_back" || rbReason != "" || (pin != nil && pin.Status == coretatrix.PinRolledBack)
		isSuperseded := sr.SupersededByID != "" || (pin != nil && pin.Status == coretatrix.PinSuperseded)
		isStale := e.Status == "stale" || staleReason != "" || controlChanged

		// Precompute ALL derived IDs and refs BEFORE upstreamIDsRevoked runs.
		holdoutID := firstNonEmpty(sr.NodeHoldoutIDs[e.ID], sr.HoldoutID)
		if holdoutID == "" && e.Result != nil && e.Result.HoldoutVerified {
			holdoutID = buildScopedDevID("holdout", campaign, e.ID)
		}
		var holdoutRef *self.Ref
		if holdoutID != "" {
			holdoutRef = derivedRef(holdoutID, firstNonEmpty(e.CandidatePin, sr.Report.Pin, "r1"), "sui.tatrix.holdout/v1:"+campaign+":"+e.ID+":"+holdoutID, pk)
		}
		var derivedRollbackRef *self.Ref
		if isRolledBack && withdrawRef == nil {
			derivedRollbackRef = derivedRef(buildScopedDevID("rollback", campaign, e.ID), firstNonEmpty(e.CandidatePin, "r1"), "sui.tatrix.rollback/v1:"+campaign+":"+e.ID+":"+rbReason, pk)
		}
		supersededB := ""
		if isSuperseded {
			supersededB = firstNonEmpty(sr.SupersededByID, "superseded-"+e.ID)
		}
		pinNodeID := ""
		stagingCtrlPin := ""
		if sr.Staging != nil {
			stagingCtrlPin = strings.TrimSpace(sr.Staging.ControlPin)
		}
		if pin != nil {
			pinNodeID = strings.TrimSpace(pin.NodeID)
		}
		checkIDs := []string{
			entryID, e.ID, e.Receipt, e.OperationID, e.CandidatePin, sr.Report.Pin,
			sr.EvaluatorPin, holdoutID, sr.SupersededByID, supersededB,
			ctrlDigest, stagingCtrlDigest, stagingCtrlPin, sr.PriorControlDigest, pinNodeID,
			string(sr.ConfigRef.Digest),
		}
		if e.Result != nil {
			if ev := strings.TrimSpace(e.Result.Evidence); ev != "" {
				checkIDs = append(checkIDs, ev)
			}
			if cand := strings.TrimSpace(e.Result.Candidate); cand != "" {
				checkIDs = append(checkIDs, cand)
			}
		}
		for _, r := range []*self.Ref{prevClaim, nextClaim, trialRef, holdoutRef, adoptRef, withdrawRef, derivedRollbackRef} {
			if r != nil {
				checkIDs = append(checkIDs, r.ID, string(r.Digest))
			}
		}
		if sr.Revoked || upstreamIDsRevoked(subj, pk, srcID, checkIDs, sr.LabelRefs, revs, denied) {
			revokedIDs = append(revokedIDs, entryID)
			if holdoutID != "" {
				revokedIDs = append(revokedIDs, holdoutID)
			}
			for _, r := range []*self.Ref{nextClaim, trialRef, holdoutRef, adoptRef, withdrawRef, derivedRollbackRef} {
				if r != nil {
					revokedIDs = append(revokedIDs, r.ID)
				}
			}
			continue
		}
		if err := sr.ConfigRef.Validate(); err != nil {
			return nil, nil, err
		}
		if pinNodeID != "" && pinNodeID != e.ID {
			cause := self.ErrConflict
			if adoptRef != nil {
				cause = self.ErrUnauthorized
			}
			return nil, nil, self.NewError(self.DiagConflict, fmt.Sprintf("standalone staging pin node_id %q mismatches entry %q", pinNodeID, e.ID), cause)
		}
		if sr.ObservedAt.IsZero() {
			return nil, nil, self.NewError(self.DiagUnknown, "standalone receipt observedAt is required", self.ErrInvalid)
		}

		var counts *self.CompetenceCounts
		if c, ok := sr.NodeCounts[e.ID]; ok {
			cp := c
			counts = &cp
		} else if single && sr.Counts != nil {
			cp := *sr.Counts
			counts = &cp
		}

		metric, err := standaloneMetricDelta(e, sr.Portfolio)
		if err != nil {
			return nil, nil, err
		}

		cohortScope := ""
		syntheticOnly := false
		if e.Result != nil {
			cohortScope = strings.TrimSpace(e.Result.Cohort)
			if cohortScope != "" && !strings.EqualFold(cohortScope, "prod") {
				syntheticOnly = true
			}
		}

		var (
			stage      self.DevelopmentStage
			disp       string
			verified   bool
			ownerDec   bool
			fromProp   bool
			provMode   = self.DevProvenanceStandalone
			reason     string
			finalAdopt *self.Ref
			finalWdraw *self.Ref
		)

		hasStandaloneEvidence := e.Result != nil && strings.TrimSpace(e.Result.Evidence) != ""
		hasPositiveStandalone := hasStandaloneEvidence && isPositiveStandaloneDecision(e.Result.Decision) && (counts == nil || counts.Pass > 0)

		switch {
		case isRolledBack:
			if adoptRef != nil && withdrawRef == nil {
				return nil, nil, self.NewError(self.DiagConflict, fmt.Sprintf("standalone entry %q cannot be adopted after rollback", e.ID), self.ErrUnauthorized)
			}
			stage, disp, verified, ownerDec = self.DevWithdrawn, self.DevDispositionWithdrawn, e.Result != nil, true
			if withdrawRef != nil {
				finalWdraw = withdrawRef.Clone()
			} else {
				finalWdraw = derivedRollbackRef.Clone()
			}
			reason = clampReason(firstNonEmpty(rbReason, resultReason(e.Result), "rolled back in standalone Tatrix state"))
		case isSuperseded:
			if adoptRef != nil {
				return nil, nil, self.NewError(self.DiagConflict, fmt.Sprintf("standalone entry %q cannot be adopted after supersession", e.ID), self.ErrUnauthorized)
			}
			stage, disp, verified = self.DevSuperseded, self.DevDispositionSuperseded, e.Result != nil
			reason = clampReason(firstNonEmpty(resultReason(e.Result), "superseded by "+supersededB))
		case isStale:
			if adoptRef != nil {
				return nil, nil, self.NewError(self.DiagConflict, fmt.Sprintf("standalone entry %q cannot be adopted while stale or after control change", e.ID), self.ErrUnauthorized)
			}
			stage, disp, verified = self.DevRequiresRevalidation, self.DevDispositionRevalidationRequired, e.Result != nil
			reason = clampReason(firstNonEmpty(staleReason, "control changed; requires revalidation"))
		case adoptRef != nil:
			// Never promote an unverified, inconclusive, non-positive, unknown, or zero-pass outcome to adopted!
			if !hasPositiveStandalone || (e.Status != "selected" && e.Status != "interface_ok") {
				return nil, nil, self.NewError(self.DiagConflict, fmt.Sprintf("standalone entry %q cannot be adopted without verified positive outcome", e.ID), self.ErrUnauthorized)
			}
			stage, disp, verified, ownerDec = self.DevAdopted, self.DevDispositionAdopted, true, true
			finalAdopt = adoptRef.Clone()
			reason = clampReason(firstNonEmpty(resultReason(e.Result), "owner-reported adoption of verified standalone outcome"))
		case e.Result == nil || e.Status == "waiting" || e.Status == "held" || e.Status == "running" || e.Status == "paused":
			stage, disp, verified, fromProp, provMode = self.DevProposed, self.DevDispositionProposed, false, true, self.DevProvenanceProposalOnly
			trialRef = nil
			reason = clampReason(firstNonEmpty(e.Why, "unrun or pending standalone study proposal"))
		case e.Result.Decision == "inconclusive":
			stage, verified = self.DevInconclusive, true
			if sr.ExpiryReason != "" {
				disp = self.DevDispositionNoWinExpiry
			} else {
				disp = self.DevDispositionInconclusive
			}
			reason = clampReason(firstNonEmpty(e.Result.Reason, sr.ExpiryReason, "inconclusive standalone evaluation"))
		case e.Result.Decision == "retire" || e.Result.Decision == "blocked" || e.Status == "blocked" || e.Status == "fallback":
			stage, verified = self.DevTested, true
			disp = self.DevDispositionFail
			if counts != nil && counts.Pass == 0 && counts.Fail == 0 && counts.Abstain > 0 {
				disp = self.DevDispositionAbstain
			}
			reason = clampReason(firstNonEmpty(e.Result.Reason, "standalone trial failed or retired; preserved without promotion"))
		case e.Result.HoldoutVerified && hasPositiveStandalone && e.Status == "selected":
			// Even if e.Result.Decision == "adopt", standalone evaluator cannot adopt without OwnerAdoptionRef!
			stage, disp, verified = self.DevReplicated, self.DevDispositionPass, true
			reason = clampReason(firstNonEmpty(e.Result.Reason, "independently replicated on held-out cohort"))
		default:
			stage, verified = self.DevTested, true
			switch {
			case counts != nil && counts.Pass == 0 && counts.Fail > 0:
				disp = self.DevDispositionFail
			case counts != nil && counts.Pass == 0 && counts.Fail == 0 && counts.Abstain > 0:
				disp = self.DevDispositionAbstain
			case hasPositiveStandalone:
				disp = self.DevDispositionPass
			default:
				stage, disp = self.DevInconclusive, self.DevDispositionInconclusive
			}
			reason = clampReason(firstNonEmpty(resultReason(e.Result), "standalone evaluation without positive verdict"))
		}

		evalPin := firstNonEmpty(sr.EvaluatorPin, sr.Report.Pin)
		narrow := firstNonEmpty(sr.NodeNarrowedScopes[e.ID], sr.NarrowedScope)
		out = append(out, self.DevelopmentRecordInput{
			Audience:               aud,
			FromProposalOrForecast: fromProp,
			Entry: self.DevelopmentEntry{
				Schema:           self.SchemaVersion,
				ID:               entryID,
				PreviousClaimRef: prevClaim,
				NextClaimRef:     nextClaim,
				Stage:            stage,
				ChangeReason:     reason,
				TrialRef:         trialRef,
				HoldoutRef:       holdoutRef,
				AdoptionRef:      finalAdopt,
				WithdrawalRef:    finalWdraw,
				ConfigRef:        sr.ConfigRef,
				ObservedAt:       sr.ObservedAt.UTC(),
			},
			Outcome: self.DevelopmentOutcome{
				EntryID:               entryID,
				SourceID:              srcID,
				ProvenanceMode:        provMode,
				Disposition:           disp,
				VerifiedIndependent:   verified,
				OwnerReportedDecision: ownerDec,
				SyntheticScopeOnly:    syntheticOnly,
				ControlDigest:         ctrlDigest,
				PriorControlDigest:    sr.PriorControlDigest,
				ControlChanged:        controlChanged,
				HoldoutID:             holdoutID,
				EvaluatorPin:          evalPin,
				CohortScope:           cohortScope,
				Population:            sr.Population,
				NarrowedScope:         narrow,
				ExpiryReason:          sr.ExpiryReason,
				SupersededByID:        supersededB,
				Counts:                counts,
				Metric:                metric,
				LabelRefs:             slices.Clone(sr.LabelRefs),
			},
		})
	}
	return out, revokedIDs, nil
}

func mapManagedCohortRecord(mc ManagedCohortRecord, defaultSrcID string, aud self.Audience, revs []self.RevocationRecord, denied []string) (self.DevelopmentRecordInput, []string, bool, error) {
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	srcID := firstNonEmpty(mc.SourceID, defaultSrcID)
	rec := mc.Record
	if strings.TrimSpace(rec.ExperimentID) == "" {
		return self.DevelopmentRecordInput{}, nil, false, self.NewError(self.DiagIncompatible, "managed cohort record requires experiment_id", self.ErrInvalid)
	}
	entryID := buildScopedDevID("managed", rec.ExperimentID, "")
	trialRef := derivedRef(buildScopedDevID("cohort-trial", rec.ExperimentID, ""), firstNonEmpty(rec.CandidatePin, rec.PolicyRev, "r1"), "sui.nectere.cohort/v1:"+rec.ExperimentID+":"+rec.CandidateDigest+":"+rec.BaselineDigest, pk)
	openGaps := 0
	epochDrift := false
	hasBreach := false
	evalReason := ""
	evalAction := ""
	evalOutcome := ""
	evalExpiry := ""
	evalToState := ""
	policyOutcome := ""
	policyExpiry := ""
	policyIncReturned := false
	policyRolledBack := false
	expState := ""
	specExpID := ""
	evalExpID := ""
	evalPolicyRev := ""
	policyExpID := ""
	policyPolicyRev := ""
	var transExpIDs []string
	schedSHA := ""
	if mc.Status != nil {
		openGaps = mc.Status.OpenGaps
		schedSHA = mc.Status.FariScheduleSHA256
		if mc.Status.Experiment != nil {
			specExpID = strings.TrimSpace(mc.Status.Experiment.ID)
			expState = strings.ToLower(strings.TrimSpace(mc.Status.Experiment.State))
			if mc.Status.CurrentEpoch.Epoch > 0 && mc.Status.Experiment.RuntimeEpoch > 0 &&
				mc.Status.CurrentEpoch.Epoch != mc.Status.Experiment.RuntimeEpoch {
				epochDrift = true
			}
		}
		if mc.Status.Evaluation != nil {
			ev := mc.Status.Evaluation
			evalExpID = strings.TrimSpace(ev.ExperimentID)
			evalPolicyRev = strings.TrimSpace(ev.PolicyRev)
			if ev.OpenGaps > openGaps {
				openGaps = ev.OpenGaps
			}
			epochDrift = epochDrift || ev.EpochDriftWarning
			hasBreach = len(ev.GuardrailBreaches) > 0
			evalReason = ev.Reason
			evalAction = strings.ToLower(strings.TrimSpace(ev.Action))
			evalOutcome = strings.ToLower(strings.TrimSpace(ev.OutcomeClassification))
			evalExpiry = strings.TrimSpace(ev.ExpiryReason)
			evalToState = strings.ToLower(strings.TrimSpace(ev.ToState))
		}
		if mc.Status.Policy != nil {
			pol := mc.Status.Policy
			policyExpID = strings.TrimSpace(pol.ExperimentID)
			policyPolicyRev = strings.TrimSpace(pol.PolicyRev)
			policyOutcome = strings.ToLower(strings.TrimSpace(pol.OutcomeClassification))
			policyExpiry = strings.TrimSpace(pol.ExpiryReason)
			policyIncReturned = pol.RolloutStages[adptatrix.StageInconclusive].Status == "returned_to_control"
			policyRolledBack = pol.RolloutStages[adptatrix.StageRollback].Status == "rolled_back"
		}
		for _, tr := range mc.Status.Transitions {
			if tid := strings.TrimSpace(tr.ExperimentID); tid != "" {
				transExpIDs = append(transExpIDs, tid)
			}
		}
	}
	recOutcome := strings.ToLower(strings.TrimSpace(rec.OutcomeClassification))
	regConfirmed := rec.Receipts[adptatrix.StageRegistration].Status == "confirmed"
	bakeConfirmed := rec.Receipts[adptatrix.StageBakeGraduation].Status == "confirmed"
	codeFoldRec := rec.Receipts[adptatrix.StageCodeFold]
	codeFoldConfirmed := codeFoldRec.Status == "confirmed"
	rbRec := rec.Receipts[adptatrix.StageRollback]
	incRec := rec.Receipts[adptatrix.StageInconclusive]

	anyHarmOutcome := isHarmOutcome(recOutcome) || isHarmOutcome(evalOutcome) || isHarmOutcome(policyOutcome)
	anyInconclusiveOutcome := isInconclusiveOutcome(recOutcome) || isInconclusiveOutcome(evalOutcome) || isInconclusiveOutcome(policyOutcome)
	anyUnknownOutcome := isUnknownManagedOutcome(recOutcome) || isUnknownManagedOutcome(evalOutcome) || isUnknownManagedOutcome(policyOutcome)
	anyWinOutcome := isWinOutcome(recOutcome) || isWinOutcome(evalOutcome) || isWinOutcome(policyOutcome)
	expiry := firstNonEmpty(rec.ExpiryReason, incRec.Reference, evalExpiry, policyExpiry)

	evalNegative := hasBreach || anyHarmOutcome ||
		evalAction == "rollback" || evalAction == "roll_back" || evalAction == "kill" ||
		evalAction == "ramp_down" || evalAction == "abort" || evalAction == "fail" ||
		evalToState == adptatrix.StateRolledBack || evalToState == adptatrix.StateKilled
	evalInconclusiveAction := evalAction == "inconclusive" || evalAction == "expire" ||
		evalAction == "return_to_control" || evalAction == "no_win"
	zeroPassCounts := mc.Counts != nil && mc.Counts.Pass == 0
	hasPositiveEvalAction := isPositiveManagedAction(evalAction)
	hasPositiveCounts := mc.Counts != nil && mc.Counts.Pass > 0 && mc.Counts.Pass > mc.Counts.Fail

	isInconclusive := !anyHarmOutcome && (anyInconclusiveOutcome || evalInconclusiveAction ||
		incRec.Status == "returned_to_control" || policyIncReturned || (expiry != "" && !anyWinOutcome))
	isWithdrawn := mc.OwnerWithdrawalRef != nil || rec.CurrentState == adptatrix.StateRolledBack ||
		rec.CurrentState == adptatrix.StateKilled || expState == adptatrix.StateRolledBack ||
		expState == adptatrix.StateKilled || rbRec.Status == "rolled_back" || policyRolledBack || anyHarmOutcome
	hasPositiveEvidence := !evalNegative && !isInconclusive && !isWithdrawn && !anyUnknownOutcome &&
		openGaps == 0 && !zeroPassCounts && (anyWinOutcome || hasPositiveEvalAction || hasPositiveCounts)
	hasAnyTrialEvidence := (mc.Status != nil && mc.Status.Evaluation != nil) || mc.Counts != nil ||
		recOutcome != "" || policyOutcome != "" || bakeConfirmed || evalNegative || isInconclusive || anyUnknownOutcome

	// Precompute ALL derived IDs and refs BEFORE upstreamIDsRevoked runs.
	ctrlDigest := rec.BaselineDigest
	holdoutID := mc.HoldoutID
	var holdoutRef *self.Ref
	if holdoutID != "" {
		holdoutRef = derivedRef(holdoutID, firstNonEmpty(rec.CandidatePin, rec.PolicyRev, "r1"), "sui.nectere.holdout/v1:"+rec.ExperimentID+":"+holdoutID, pk)
	} else if bakeConfirmed && openGaps == 0 {
		holdoutID = buildScopedDevID("bake-holdout", rec.ExperimentID, "")
		holdoutRef = derivedRef(holdoutID, firstNonEmpty(rec.Receipts[adptatrix.StageBakeGraduation].Reference, rec.PolicyRev, "r1"), "sui.nectere.bake/v1:"+rec.ExperimentID, pk)
	}
	var derivedRollbackRef *self.Ref
	if (isWithdrawn && mc.OwnerWithdrawalRef == nil) || (rec.SupersededBy != "" && (rbRec.Status == "rolled_back" || policyRolledBack)) {
		derivedRollbackRef = derivedRef(buildScopedDevID("rollback", rec.ExperimentID, ""), firstNonEmpty(rbRec.Reference, rec.RollbackRef, "r1"), "sui.nectere.rollback/v1:"+rec.ExperimentID+":"+rec.RollbackReason, pk)
	}
	var derivedCodeFoldRef *self.Ref
	if mc.OwnerAdoptionRef == nil && bakeConfirmed && codeFoldConfirmed {
		derivedCodeFoldRef = derivedRef(buildScopedDevID("code-fold", rec.ExperimentID, ""), firstNonEmpty(codeFoldRec.Reference, "r1"), "sui.nectere.adopt/v1:"+rec.ExperimentID+":"+codeFoldRec.Reference, pk)
	}
	checkIDs := []string{
		entryID, rec.ExperimentID, rec.NodeID, rec.CandidatePin, rec.CandidateDigest,
		rec.PolicyRev, mc.EvaluatorPin, schedSHA, holdoutID, rec.SupersededBy,
		ctrlDigest, mc.PriorControlDigest, string(mc.ConfigRef.Digest),
		specExpID, evalExpID, evalPolicyRev, policyExpID, policyPolicyRev,
	}
	checkIDs = append(checkIDs, transExpIDs...)
	for _, r := range []*self.Ref{mc.PreviousClaimRef, mc.NextClaimRef, trialRef, holdoutRef, mc.OwnerAdoptionRef, mc.OwnerWithdrawalRef, derivedRollbackRef, derivedCodeFoldRef} {
		if r != nil {
			checkIDs = append(checkIDs, r.ID, string(r.Digest))
		}
	}
	if mc.Revoked || upstreamIDsRevoked(subj, pk, srcID, checkIDs, mc.LabelRefs, revs, denied) {
		revIDs := []string{entryID, trialRef.ID, rec.ExperimentID}
		if holdoutID != "" {
			revIDs = append(revIDs, holdoutID)
		}
		for _, r := range []*self.Ref{mc.NextClaimRef, holdoutRef, mc.OwnerAdoptionRef, mc.OwnerWithdrawalRef, derivedRollbackRef, derivedCodeFoldRef} {
			if r != nil {
				revIDs = append(revIDs, r.ID)
			}
		}
		return self.DevelopmentRecordInput{}, revIDs, false, nil
	}
	if err := mc.ConfigRef.Validate(); err != nil {
		return self.DevelopmentRecordInput{}, nil, false, err
	}
	mismatchCause := self.ErrConflict
	if mc.OwnerAdoptionRef != nil || (bakeConfirmed && codeFoldConfirmed) {
		mismatchCause = self.ErrUnauthorized
	}
	if specExpID != "" && specExpID != rec.ExperimentID {
		return self.DevelopmentRecordInput{}, nil, false, self.NewError(self.DiagConflict, "managed cohort status experiment_id mismatch", mismatchCause)
	}
	if evalExpID != "" && evalExpID != rec.ExperimentID {
		return self.DevelopmentRecordInput{}, nil, false, self.NewError(self.DiagConflict, "managed cohort status evaluation experiment_id mismatch", mismatchCause)
	}
	if policyExpID != "" && policyExpID != rec.ExperimentID {
		return self.DevelopmentRecordInput{}, nil, false, self.NewError(self.DiagConflict, "managed cohort status policy experiment_id mismatch", mismatchCause)
	}
	for _, tid := range transExpIDs {
		if tid != rec.ExperimentID {
			return self.DevelopmentRecordInput{}, nil, false, self.NewError(self.DiagConflict, "managed cohort status transition experiment_id mismatch", mismatchCause)
		}
	}

	obsAt := mc.ObservedAt
	if obsAt.IsZero() {
		obsAt = rec.UpdatedAt
	}
	if obsAt.IsZero() {
		return self.DevelopmentRecordInput{}, nil, false, self.NewError(self.DiagUnknown, "managed cohort observedAt is required", self.ErrInvalid)
	}

	controlChanged := epochDrift || (mc.PriorControlDigest != "" && ctrlDigest != "" && mc.PriorControlDigest != ctrlDigest)

	srcKind := strings.ToLower(strings.TrimSpace(rec.AllowedSourceKind))
	if srcKind == "" && mc.Status != nil && mc.Status.Policy != nil {
		srcKind = strings.ToLower(strings.TrimSpace(mc.Status.Policy.AllowedSourceKind))
	}
	syntheticOnly := srcKind == adptatrix.SourceKindEval || srcKind == adptatrix.SourceKindDoc || srcKind == adptatrix.SourceKindTatrixSelf

	var (
		stage      self.DevelopmentStage
		disp       string
		verified   bool
		ownerDec   bool
		fromProp   bool
		provMode   = self.DevProvenanceManagedCohort
		reason     string
		finalAdopt *self.Ref
		finalWdraw *self.Ref
	)

	switch {
	case rec.SupersededBy != "":
		if mc.OwnerAdoptionRef != nil {
			return self.DevelopmentRecordInput{}, nil, false, self.NewError(self.DiagConflict, fmt.Sprintf("managed cohort %q cannot be adopted after supersession", rec.ExperimentID), self.ErrUnauthorized)
		}
		stage, disp, verified = self.DevSuperseded, self.DevDispositionSuperseded, true
		finalWdraw = derivedRollbackRef.Clone()
		reason = clampReason(firstNonEmpty(rec.RollbackReason, "superseded by "+rec.SupersededBy))
	case isInconclusive:
		if mc.OwnerAdoptionRef != nil {
			return self.DevelopmentRecordInput{}, nil, false, self.NewError(self.DiagConflict, fmt.Sprintf("managed cohort %q cannot adopt inconclusive outcome", rec.ExperimentID), self.ErrUnauthorized)
		}
		stage, verified = self.DevInconclusive, true
		if expiry != "" {
			disp = self.DevDispositionNoWinExpiry
		} else {
			disp = self.DevDispositionInconclusive
		}
		reason = clampReason(firstNonEmpty(incRec.Notes, evalReason, expiry, "managed cohort inconclusive or expired without win"))
	case isWithdrawn:
		if mc.OwnerAdoptionRef != nil && mc.OwnerWithdrawalRef == nil {
			return self.DevelopmentRecordInput{}, nil, false, self.NewError(self.DiagConflict, fmt.Sprintf("managed cohort %q cannot adopt rolled-back, killed, or harmful outcome", rec.ExperimentID), self.ErrUnauthorized)
		}
		stage, disp, verified, ownerDec = self.DevWithdrawn, self.DevDispositionWithdrawn, true, true
		if mc.OwnerWithdrawalRef != nil {
			finalWdraw = mc.OwnerWithdrawalRef.Clone()
		} else {
			finalWdraw = derivedRollbackRef.Clone()
		}
		reason = clampReason(firstNonEmpty(rec.RollbackReason, rbRec.Notes, evalReason, "managed cohort rolled back or killed"))
	case anyUnknownOutcome:
		if mc.OwnerAdoptionRef != nil {
			return self.DevelopmentRecordInput{}, nil, false, self.NewError(self.DiagConflict, fmt.Sprintf("managed cohort %q cannot adopt unrecognized outcome classification", rec.ExperimentID), self.ErrUnauthorized)
		}
		stage, disp, verified = self.DevInconclusive, self.DevDispositionInconclusive, true
		reason = clampReason(firstNonEmpty(evalReason, "managed cohort outcome classification unrecognized; withheld from promotion"))
	case controlChanged:
		if mc.OwnerAdoptionRef != nil {
			return self.DevelopmentRecordInput{}, nil, false, self.NewError(self.DiagConflict, fmt.Sprintf("managed cohort %q cannot be adopted across epoch or baseline drift", rec.ExperimentID), self.ErrUnauthorized)
		}
		stage, disp, verified = self.DevRequiresRevalidation, self.DevDispositionRevalidationRequired, true
		reason = clampReason(firstNonEmpty(evalReason, "runtime epoch or baseline control changed; requires revalidation"))
	case mc.OwnerAdoptionRef != nil:
		if openGaps > 0 {
			return self.DevelopmentRecordInput{}, nil, false, self.NewError(self.DiagConflict, fmt.Sprintf("managed cohort %q cannot be adopted with %d open telemetry gaps", rec.ExperimentID, openGaps), self.ErrUnauthorized)
		}
		if !regConfirmed && !bakeConfirmed {
			return self.DevelopmentRecordInput{}, nil, false, self.NewError(self.DiagConflict, fmt.Sprintf("managed cohort %q cannot be adopted without confirmed registration/bake evidence", rec.ExperimentID), self.ErrUnauthorized)
		}
		if !hasPositiveEvidence {
			return self.DevelopmentRecordInput{}, nil, false, self.NewError(self.DiagConflict, fmt.Sprintf("managed cohort %q cannot be adopted without positive independent evaluation evidence", rec.ExperimentID), self.ErrUnauthorized)
		}
		stage, disp, verified, ownerDec = self.DevAdopted, self.DevDispositionAdopted, true, true
		finalAdopt = mc.OwnerAdoptionRef.Clone()
		reason = clampReason(firstNonEmpty(codeFoldRec.Notes, evalReason, "owner-reported adoption after verified positive managed cohort evidence"))
	case bakeConfirmed && codeFoldConfirmed && openGaps == 0 && hasPositiveEvidence:
		stage, disp, verified, ownerDec = self.DevAdopted, self.DevDispositionAdopted, true, true
		finalAdopt = derivedCodeFoldRef.Clone()
		reason = clampReason(firstNonEmpty(codeFoldRec.Notes, evalReason, "owner-reported adoption after confirmed bake graduation and code fold"))
	case openGaps > 0 && (rec.CurrentState == adptatrix.StateGraduated || bakeConfirmed):
		stage, disp, verified = self.DevInconclusive, self.DevDispositionInconclusive, true
		reason = clampReason(fmt.Sprintf("graduation withheld: %d open telemetry gaps", openGaps))
	case hasPositiveEvidence && (bakeConfirmed || (rec.CurrentState == adptatrix.StateGraduated && rec.CurrentPct >= 100 && mc.HoldoutID != "")):
		stage, disp, verified = self.DevReplicated, self.DevDispositionPass, true
		reason = clampReason(firstNonEmpty(evalReason, "confirmed 100% bake graduation with positive evidence without code_fold/owner adoption receipt"))
	case hasAnyTrialEvidence && (rec.CurrentState == adptatrix.StateRunning || rec.CurrentState == adptatrix.StateBaking ||
		rec.CurrentState == adptatrix.StateAwaitingGraduationApproval || (rec.CurrentState == adptatrix.StatePaused && regConfirmed) ||
		rec.CurrentState == adptatrix.StateGraduated || bakeConfirmed):
		stage, verified = self.DevTested, true
		switch {
		case evalNegative || (mc.Counts != nil && mc.Counts.Pass == 0 && mc.Counts.Fail > 0):
			disp = self.DevDispositionFail
		case mc.Counts != nil && mc.Counts.Pass == 0 && mc.Counts.Fail == 0 && mc.Counts.Abstain > 0:
			disp = self.DevDispositionAbstain
		case hasPositiveEvidence:
			disp = self.DevDispositionPass
		default:
			stage, disp = self.DevInconclusive, self.DevDispositionInconclusive
		}
		reason = clampReason(firstNonEmpty(evalReason, fmt.Sprintf("managed cohort %s at %d%% treatment", rec.CurrentState, rec.CurrentPct)))
	default:
		stage, disp, verified, fromProp, provMode = self.DevProposed, self.DevDispositionProposed, false, true, self.DevProvenanceProposalOnly
		trialRef = nil
		reason = clampReason(fmt.Sprintf("managed cohort %s lacks independent evaluation evidence", firstNonEmpty(rec.CurrentState, "draft")))
	}

	var counts *self.CompetenceCounts
	if mc.Counts != nil {
		cp := *mc.Counts
		counts = &cp
	}
	evalPin := firstNonEmpty(mc.EvaluatorPin, schedSHA, rec.PolicyRev)
	return self.DevelopmentRecordInput{
		Audience:               aud,
		FromProposalOrForecast: fromProp,
		Entry: self.DevelopmentEntry{
			Schema:           self.SchemaVersion,
			ID:               entryID,
			PreviousClaimRef: mc.PreviousClaimRef.Clone(),
			NextClaimRef:     mc.NextClaimRef.Clone(),
			Stage:            stage,
			ChangeReason:     reason,
			TrialRef:         trialRef,
			HoldoutRef:       holdoutRef,
			AdoptionRef:      finalAdopt,
			WithdrawalRef:    finalWdraw,
			ConfigRef:        mc.ConfigRef,
			ObservedAt:       obsAt.UTC(),
		},
		Outcome: self.DevelopmentOutcome{
			EntryID:               entryID,
			SourceID:              srcID,
			ProvenanceMode:        provMode,
			Disposition:           disp,
			VerifiedIndependent:   verified,
			OwnerReportedDecision: ownerDec,
			SyntheticScopeOnly:    syntheticOnly,
			ControlDigest:         ctrlDigest,
			PriorControlDigest:    mc.PriorControlDigest,
			ControlChanged:        controlChanged,
			HoldoutID:             holdoutID,
			EvaluatorPin:          evalPin,
			CohortScope:           srcKind,
			Population:            mc.Population,
			NarrowedScope:         mc.NarrowedScope,
			ExpiryReason:          expiry,
			SupersededByID:        rec.SupersededBy,
			Counts:                counts,
			LabelRefs:             slices.Clone(mc.LabelRefs),
		},
	}, nil, true, nil
}

func standaloneMetricDelta(e coretatrix.Entry, portfolio *coretatrix.PortfolioState) (*self.DevelopmentMetricDelta, error) {
	if e.Result == nil || (e.Result.ControlMetrics == nil && e.Result.TreatmentMetrics == nil) {
		return nil, nil
	}
	var name string
	var ctrlMean, trtMean *self.Decimal
	var ctrlN, trtN self.Uint64Str
	if cm := e.Result.ControlMetrics; cm != nil {
		name = firstNonEmpty(name, cm.Name)
		d, err := floatToDecimal(cm.Mean, 6, cm.Unit)
		if err != nil {
			return nil, err
		}
		ctrlMean, ctrlN = d, self.Uint64Str(cm.Samples)
	}
	if tm := e.Result.TreatmentMetrics; tm != nil {
		name = firstNonEmpty(name, tm.Name)
		d, err := floatToDecimal(tm.Mean, 6, tm.Unit)
		if err != nil {
			return nil, err
		}
		trtMean, trtN = d, self.Uint64Str(tm.Samples)
	}
	if name == "" && portfolio != nil {
		if b, ok := portfolio.FlagBindings[e.ID]; ok {
			name = b.PrimaryMetric
		}
	}
	if name == "" {
		name = "primary_metric"
	}
	return &self.DevelopmentMetricDelta{
		Name: name, ControlMean: ctrlMean, TreatmentMean: trtMean,
		ControlSamples: ctrlN, TreatSamples: trtN,
	}, nil
}

func floatToDecimal(v float64, scale int32, unit string) (*self.Decimal, error) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return nil, self.NewError(self.DiagCorrupt, "non-finite Tatrix metric value rejected", self.ErrInvalid)
	}
	scaled := math.Round(v * math.Pow10(int(scale)))
	if scaled > float64(math.MaxInt64/2) || scaled < float64(math.MinInt64/2) {
		return nil, self.NewError(self.DiagIncompatible, "Tatrix metric value overflows fixed-point Decimal", self.ErrInvalid)
	}
	u := strings.TrimSpace(unit)
	if u == "" {
		u = "unit"
	}
	d := &self.Decimal{Value: int64(scaled), Scale: scale, Unit: u}
	if err := d.Validate(); err != nil {
		return nil, err
	}
	return d, nil
}

func standaloneTrialRef(campaign, reportPin string, e coretatrix.Entry, pk string) *self.Ref {
	id := firstNonEmpty(e.Receipt, e.OperationID, buildScopedDevID("trial", campaign, e.ID))
	rev := firstNonEmpty(e.CandidatePin, reportPin, "r1")
	var dig self.Digest
	if e.Result != nil && strings.HasPrefix(e.Result.Evidence, self.DigestPrefixSHA256) {
		if parsed, err := self.ParseDigest(e.Result.Evidence); err == nil {
			dig = parsed
		}
	}
	if dig == "" {
		ev := ""
		if e.Result != nil {
			ev = e.Result.Decision + ":" + e.Result.Evidence + ":" + e.Result.Candidate
		}
		dig = self.DigestBytes([]byte("sui.tatrix.trial/v1:" + campaign + ":" + e.ID + ":" + id + ":" + rev + ":" + ev))
	}
	return &self.Ref{ID: id, Revision: rev, Digest: dig, ScopeRef: pk}
}

func derivedRef(id, rev, seed, pk string) *self.Ref {
	return &self.Ref{ID: id, Revision: rev, Digest: self.DigestBytes([]byte(seed)), ScopeRef: pk}
}

func resolveNodeRef(m map[string]self.Ref, nodeID string, fallback *self.Ref, allowFallback bool) *self.Ref {
	if r, ok := m[nodeID]; ok {
		cp := r
		return &cp
	}
	if allowFallback && fallback != nil {
		return fallback.Clone()
	}
	return nil
}

func isPositiveStandaloneDecision(d string) bool {
	return d == "advance" || d == "finish" || d == "adopt" || d == "proceed"
}

func isWinOutcome(o string) bool  { return o == adptatrix.OutcomeWin }
func isHarmOutcome(o string) bool { return o == adptatrix.OutcomeHarm }

func isInconclusiveOutcome(o string) bool {
	return o == adptatrix.OutcomeInconclusive || o == "no_win" || o == "no_win_expiry" || o == "expired"
}

func isUnknownManagedOutcome(o string) bool {
	return o != "" && !isWinOutcome(o) && !isHarmOutcome(o) && !isInconclusiveOutcome(o)
}

func isPositiveManagedAction(act string) bool {
	return act == "graduate" || act == "ramp_up" || act == "start_bake" || act == "promote" || act == "advance" || act == "adopt"
}

func resultReason(r *coretatrix.Result) string {
	if r == nil {
		return ""
	}
	return r.Reason
}

func buildScopedDevID(prefix, a, b string) string {
	parts := []string{prefix, sanitizeIDPart(a)}
	if b != "" {
		parts = append(parts, sanitizeIDPart(b))
	}
	s := strings.Join(parts, ":")
	if len(s) > self.MaxIDLen {
		d := self.DigestBytes([]byte(s)).Hex()[:16]
		s = s[:self.MaxIDLen-17] + ":" + d
	}
	return s
}

func sanitizeIDPart(s string) string {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return "unknown"
	}
	return strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return '-'
		}
		return r
	}, trimmed)
}

func clampReason(s string) string {
	t := strings.TrimSpace(s)
	if t == "" {
		return "observed development record"
	}
	if len(t) <= self.MaxReasonLen {
		return t
	}
	return strings.TrimSpace(t[:self.MaxReasonLen])
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
