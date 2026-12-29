package ada

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/WillBeebe/ada/internal/commitmentpolicy"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/mater/obligation"
)

func slotBinding(slot OutboxSlot) obligation.Binding {
	dest := slot.Destination
	if dest == "" {
		dest = "unspecified"
	}
	digest := slot.InputDigest
	if digest == "" {
		digest = kernel.ContentDigest([]byte(slot.Payload))
	}
	return obligation.Binding{
		Destination:   dest,
		PayloadDigest: digest,
		Schema:        SchemaFollowupRequestV1,
		Purpose:       slot.Purpose,
	}
}

func receiptDigest(opID string, applied bool, ref string, cost int64) string {
	kind := "rejected"
	if applied {
		kind = "applied"
	}
	return mater.TupleDigest("ada.receipt/v1", opID, kind, ref, strconv.FormatInt(cost, 10))
}

func toObligationState(slot OutboxSlot, held int64, issuer string) obligation.State {
	ceiling := slot.MaxCost
	if ceiling <= 0 {
		ceiling = 1
	}
	st := obligation.State{
		Slot:        slot.SlotName,
		OperationID: slot.OperationID,
		Binding:     slotBinding(slot),
		Ceiling:     ceiling,
		Attempt:     uint64(max(slot.Attempts, 0)),
		Acceptance:  obligation.AcceptancePending,
	}
	switch slot.Status {
	case SlotPlanned:
		st.Status = obligation.StatusPlanned
		st.LastReason = obligation.ReasonPlanned
	case SlotSending:
		st.Status = obligation.StatusSending
		st.Held = held
		if st.Attempt == 0 {
			st.Attempt = 1
		}
		st.LastReason = obligation.ReasonClaimed
	case SlotHeld:
		if slot.HoldReleased {
			st.Status = obligation.StatusRefused
			st.HoldReleased = true
			if st.Attempt == 0 {
				st.Attempt = 1
			}
			st.AbsenceProof = "proof-recorded-absent"
			st.Acceptance = obligation.AcceptanceNotApplicable
			st.LastReason = obligation.ReasonWithdrawnProvenAbsent
		} else {
			st.Status = obligation.StatusHeld
			st.Held = held
			if st.Attempt == 0 {
				st.Attempt = 1
			}
			st.ConflictFence = true
			st.LastReason = obligation.ReasonHeldForReconciliation
		}
	case SlotApplied:
		st.Status = obligation.StatusApplied
		st.SettledCost = slot.ActualCost
		st.Acceptance = obligation.AcceptanceAccepted
		if st.Attempt == 0 {
			st.Attempt = 1
		}
		st.LastReason = obligation.ReasonReceiptApplied
		st.Receipt = &obligation.Receipt{
			ID:         slot.ReceiptRef,
			Issuer:     issuer,
			Digest:     receiptDigest(slot.OperationID, true, slot.ReceiptRef, slot.ActualCost),
			CostKnown:  true,
			Cost:       slot.ActualCost,
			Verified:   true,
			Acceptance: obligation.AcceptanceAccepted,
		}
	case SlotRejected:
		st.Status = obligation.StatusRejected
		st.SettledCost = slot.ActualCost
		st.Acceptance = obligation.AcceptanceDeclined
		if st.Attempt == 0 {
			st.Attempt = 1
		}
		st.LastReason = obligation.ReasonReceiptRejected
		st.Receipt = &obligation.Receipt{
			ID:         slot.ReceiptRef,
			Issuer:     issuer,
			Digest:     receiptDigest(slot.OperationID, false, slot.ReceiptRef, slot.ActualCost),
			CostKnown:  true,
			Cost:       slot.ActualCost,
			Verified:   true,
			Acceptance: obligation.AcceptanceDeclined,
		}
	}
	return st
}

func mapDispatchGateError(reason string) error {
	switch reason {
	case "shadow_only":
		return ErrShadowOnly
	case "store_quarantined":
		return ErrDurabilityQuarantined
	case "followup_right_revoked":
		return fmt.Errorf("%w: followup right not granted", ErrGrantRevoked)
	case "dispatch_right_revoked":
		return fmt.Errorf("%w: dispatch right not granted", ErrGrantRevoked)
	case "window_incomplete":
		return mater.ErrWindowIncomplete
	case "purpose_mismatch":
		return mater.ErrPurposeMismatch
	case "cost_exceeds_ceiling":
		return ErrBudgetCeilingExceeded
	default:
		return fmt.Errorf("%w: %s", ErrInvalidSlotState, reason)
	}
}

// claimPlannedSlot serializes the live authority/gate checks, durable
// SlotPlanned -> SlotSending claim, and per-store in-flight exclusion token
// acquisition against UpdateProfile under h.mu -> store.mu. Both locks are
// released before returning so external receiver I/O and fault hooks never run
// under any global lock. When claimed is true, the caller must invoke release.
func (h *CommitmentHost) claimPlannedSlot(
	opID string,
	gate *mater.WindowGate,
	proof mater.PurposeProof,
) (sending OutboxSlot, claimed bool, rejected bool, token uint64, release func(), err error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	slot, ok := h.store.SlotByID(opID)
	if !ok || slot.Status != SlotPlanned || h.store.isSlotInFlight(opID) {
		return OutboxSlot{}, false, false, 0, nil, nil
	}
	_, quarantined := h.store.Quarantine()
	gateFinal := gate != nil && gate.TryApply() == nil
	rawRetained := gate != nil && gate.RawTracksRetained()
	hasFollowup := slices.Contains(h.activeGrants, CapabilityFollowup)
	hasDispatch := slices.Contains(h.activeGrants, "dispatch")
	purposeOK := mater.VerifyPurpose(slot.PurposeProof, proof) == nil

	gateOut, gerr := commitmentpolicy.TryCheckDispatchGate(commitmentpolicy.DispatchGateInput{
		Quarantined:       quarantined,
		ShadowOnly:        h.shadowOnly,
		HasFollowupRight:  hasFollowup,
		HasDispatchRight:  hasDispatch,
		GateFinal:         gateFinal,
		RawRetained:       rawRetained,
		PurposeMatches:    purposeOK,
		SlotPlanned:       slot.Status == SlotPlanned,
		CostPositive:      slot.MaxCost > 0,
		CostWithinCeiling: slot.MaxCost <= h.slotCeiling,
	})
	if gerr != nil {
		return OutboxSlot{}, false, true, 0, nil, gerr
	}
	if !gateOut.Allowed {
		return OutboxSlot{}, false, true, 0, nil, mapDispatchGateError(gateOut.Reason)
	}

	obState := toObligationState(slot, 0, h.expectedIssuer)
	if _, err := obligation.Evaluate(obState, obligation.Event{
		Kind:           obligation.EventClaim,
		OperationID:    slot.OperationID,
		Binding:        slotBinding(slot),
		Hold:           slot.MaxCost,
		FenceValid:     true,
		LiveGatesValid: true,
	}); err != nil {
		return OutboxSlot{}, false, true, 0, nil, err
	}

	fence := h.store.Fence()
	sending, claimed, token, release, err = h.store.markSlotSendingInFlight(slot.OperationID, fence)
	if err != nil {
		return OutboxSlot{}, false, false, 0, nil, err
	}
	return sending, claimed, false, token, release, nil
}

// claimRetrySlot serializes the live retry authority check and durable
// ReenterSlotSending (plus atomic per-store in-flight exclusion acquisition) or
// conservative HoldSlot fallback against UpdateProfile under h.mu -> store.mu.
// Both locks are released before returning. When claimed is true, the caller
// must invoke release.
func (h *CommitmentHost) claimRetrySlot(
	opID string,
	expectedAttempt int,
	gateCurrent, permissionWithdrawn bool,
) (slot OutboxSlot, claimed bool, held bool, token uint64, release func(), err error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	cur, ok := h.store.SlotByID(opID)
	if !ok || !isOpenUnreleasedSlot(cur) || cur.Attempts != expectedAttempt || h.store.isSlotInFlight(opID) {
		return OutboxSlot{}, false, false, 0, nil, nil
	}
	if h.shadowOnly || !gateCurrent || permissionWithdrawn || !h.hasLiveDispatchRightsLocked() || cur.MaxCost > h.slotCeiling {
		updated, applied, herr := h.store.HoldSlotIfAttempt(cur.OperationID, expectedAttempt, false, effect.Hold)
		if herr != nil {
			return OutboxSlot{}, false, false, 0, nil, herr
		}
		if !applied {
			return OutboxSlot{}, false, false, 0, nil, nil
		}
		return updated, false, true, 0, nil, nil
	}
	fence := h.store.Fence()
	retried, applied, tok, rel, incErr := h.store.reenterSlotSendingInFlight(cur.OperationID, fence, expectedAttempt)
	if incErr != nil {
		return OutboxSlot{}, false, false, 0, nil, incErr
	}
	if !applied {
		return OutboxSlot{}, false, false, 0, nil, nil
	}
	return retried, true, false, tok, rel, nil
}

func (h *CommitmentHost) resolveReceiverIssuer() (string, error) {
	if ir, ok := h.receiver.(issuedReceiver); ok {
		actual := ir.Issuer()
		if strings.TrimSpace(actual) == "" || strings.TrimSpace(actual) != actual {
			return "", fmt.Errorf("%w: receiver issuer is empty or invalid", obligation.ErrReceiptInvalid)
		}
		if actual != h.expectedIssuer {
			return "", fmt.Errorf("%w: receiver issuer=%q expected=%q", obligation.ErrReceiptInvalid, actual, h.expectedIssuer)
		}
		return actual, nil
	}
	return h.expectedIssuer, nil
}

// DispatchPlanned delivers all SlotPlanned commitment slots after enforcing
// Fari check_dispatch_gate (active narrowed rights, quarantine, shadow mode,
// WindowGate finality + raw retention, PurposeProof, slot ceiling), witness
// separation, mater/obligation.Evaluate(EventClaim), and pre-I/O MarkSlotSending.
// Each slot's live authority check and durable claim are serialized against
// UpdateProfile under h.mu, which is released prior to receiver I/O.
func (h *CommitmentHost) DispatchPlanned(
	ctx context.Context,
	gate *mater.WindowGate,
	proof mater.PurposeProof,
) ([]DispatchOutcome, error) {
	if h.shadowOnly {
		h.telemetry.Add("rejectedDispatches", 1)
		return nil, ErrShadowOnly
	}
	if h.receiver == nil {
		h.telemetry.Add("rejectedDispatches", 1)
		return nil, errors.New("ada: receiver is not configured")
	}
	if h.workerFamily != "" || h.witnessFamily != "" {
		if err := mater.CheckWitnessSeparation(h.workerFamily, h.witnessFamily); err != nil {
			h.telemetry.Add("rejectedDispatches", 1)
			return nil, err
		}
	}

	if _, err := h.resolveReceiverIssuer(); err != nil {
		h.telemetry.Add("rejectedDispatches", 1)
		return nil, err
	}

	slots := h.store.Slots()
	var outcomes []DispatchOutcome
	for _, slot := range slots {
		if slot.Status != SlotPlanned {
			continue
		}
		if _, err := h.resolveReceiverIssuer(); err != nil {
			h.telemetry.Add("rejectedDispatches", 1)
			return outcomes, err
		}
		sending, claimed, rejected, token, release, err := h.claimPlannedSlot(slot.OperationID, gate, proof)
		if err != nil {
			if rejected {
				h.telemetry.Add("rejectedDispatches", 1)
			}
			return outcomes, err
		}
		if !claimed {
			continue
		}
		out, err := h.executeClaimedDispatch(ctx, sending, token, release)
		if err != nil {
			return outcomes, err
		}
		outcomes = append(outcomes, out)
	}
	return outcomes, nil
}

func (h *CommitmentHost) executeClaimedDispatch(
	ctx context.Context,
	sending OutboxSlot,
	token uint64,
	release func(),
) (DispatchOutcome, error) {
	defer release()
	h.updateBudgetTelemetry()
	if h.faults != nil && h.faults.AfterMarkSending != nil {
		if fErr := h.faults.AfterMarkSending(sending.OperationID); fErr != nil {
			return DispatchOutcome{}, fErr
		}
	}
	if cur, ok := h.store.SlotByID(sending.OperationID); ok && (cur.Status == SlotApplied || cur.Status == SlotRejected) {
		return DispatchOutcome{
			OperationID: cur.OperationID,
			Status:      cur.Status,
			ReceiptRef:  cur.ReceiptRef,
			ActualCost:  cur.ActualCost,
			Disposition: cur.LastDisposition,
		}, nil
	}

	rcpt, sendErr := h.receiver.Send(ctx, sending)
	if sendErr != nil {
		return DispatchOutcome{}, sendErr
	}
	h.telemetry.Add("sends", 1)
	if h.faults != nil && h.faults.AfterSendBeforeSettle != nil {
		if fErr := h.faults.AfterSendBeforeSettle(sending.OperationID, rcpt); fErr != nil {
			return DispatchOutcome{}, fErr
		}
	}

	settled, _, err := h.applyDispatchReceipt(sending.OperationID, sending.Attempts, token, rcpt)
	if err != nil {
		return DispatchOutcome{}, err
	}
	return DispatchOutcome{
		OperationID: settled.OperationID,
		Status:      settled.Status,
		ReceiptRef:  settled.ReceiptRef,
		ActualCost:  settled.ActualCost,
		Disposition: settled.LastDisposition,
	}, nil
}

func (h *CommitmentHost) executeClaimedRetry(
	ctx context.Context,
	retried OutboxSlot,
	token uint64,
	release func(),
) (OutboxSlot, bool, error) {
	defer release()
	h.updateBudgetTelemetry()
	if cur, ok := h.store.SlotByID(retried.OperationID); ok && (cur.Status == SlotApplied || cur.Status == SlotRejected) {
		return OutboxSlot{}, true, nil
	}
	retryRcpt, sendErr := h.receiver.Send(ctx, retried)
	if sendErr != nil {
		return OutboxSlot{}, false, sendErr
	}
	h.telemetry.Add("sends", 1)
	updated, changed, err := h.applyDispatchReceipt(retried.OperationID, retried.Attempts, token, retryRcpt)
	if err == nil && changed && h.shadow != nil && updated.Status == SlotApplied {
		_ = h.shadow.Add(effect.CounterReceiverChanges, 1)
	}
	if err == nil && !changed && !retryRcpt.Applied && !retryRcpt.Rejected {
		return OutboxSlot{}, true, nil
	}
	return updated, false, err
}

func (h *CommitmentHost) applyDispatchReceipt(opID string, expectedAttempt int, ownerToken uint64, rcpt DeliveryReceipt) (OutboxSlot, bool, error) {
	issuer, err := h.resolveReceiverIssuer()
	if err != nil {
		return OutboxSlot{}, false, err
	}
	switch {
	case rcpt.Applied || rcpt.Rejected:
		slot, obDec, err := h.ApplyLateReceipt(opID, rcpt, issuer, true)
		return slot, err == nil && obDec.Outcome == obligation.OutcomeTransition, err
	case rcpt.Pending:
		if strings.TrimSpace(opID) == "" || strings.TrimSpace(rcpt.OperationID) == "" {
			return OutboxSlot{}, false, fmt.Errorf("%w: receipt operation ID is required", obligation.ErrIdentityMismatch)
		}
		if rcpt.OperationID != opID {
			return OutboxSlot{}, false, obligation.ErrIdentityMismatch
		}
		return h.store.observeSlot(opID, true, expectedAttempt, ownerToken)
	default:
		slot, applied, err := h.store.holdSlot(opID, true, expectedAttempt, ownerToken, false, effect.Hold)
		if applied {
			h.updateBudgetTelemetry()
		}
		return slot, applied, err
	}
}

// ApplyLateReceipt settles an open (SlotSending or conservatively held SlotHeld)
// or checks an already-terminal slot against a verified terminal receipt using
// mater/obligation.Evaluate. It works even after profile rights are revoked or
// SlotCeiling is lowered, and never restores authority. Identical duplicate
// receipts are idempotent; contradictory receipts are quarantined.
func (h *CommitmentHost) ApplyLateReceipt(opID string, rcpt DeliveryReceipt, issuer string, verified bool) (OutboxSlot, obligation.Decision, error) {
	if rcpt.Pending || rcpt.Applied == rcpt.Rejected {
		return OutboxSlot{}, obligation.Decision{}, fmt.Errorf("%w: receipt must be exclusively applied or rejected without pending", obligation.ErrReceiptInvalid)
	}
	if strings.TrimSpace(opID) == "" || strings.TrimSpace(rcpt.OperationID) == "" {
		return OutboxSlot{}, obligation.Decision{}, fmt.Errorf("%w: receipt operation ID is required", obligation.ErrIdentityMismatch)
	}
	if rcpt.OperationID != opID {
		return OutboxSlot{}, obligation.Decision{}, obligation.ErrIdentityMismatch
	}
	slot, ok := h.store.SlotByID(opID)
	if !ok {
		return OutboxSlot{}, obligation.Decision{}, ErrSlotNotFound
	}
	snap := h.store.Budget().Snapshot()
	held := snap.Holds[opID]
	obState := toObligationState(slot, held, h.expectedIssuer)

	evKind := obligation.EventReceiptApplied
	acceptance := obligation.AcceptanceAccepted
	targetStatus := SlotApplied
	disp := effect.RecordApplied
	if rcpt.Rejected {
		evKind = obligation.EventReceiptRejected
		acceptance = obligation.AcceptanceDeclined
		targetStatus = SlotRejected
		disp = effect.RecordRejected
	}
	obDec, obErr := obligation.Evaluate(obState, obligation.Event{
		Kind:           evKind,
		OperationID:    rcpt.OperationID,
		Binding:        slotBinding(slot),
		ExpectedIssuer: h.expectedIssuer,
		Receipt: &obligation.Receipt{
			ID:         rcpt.ReceiptRef,
			Issuer:     issuer,
			Digest:     receiptDigest(rcpt.OperationID, rcpt.Applied, rcpt.ReceiptRef, rcpt.ActualCost),
			CostKnown:  rcpt.ActualCost >= 0,
			Cost:       rcpt.ActualCost,
			Verified:   verified,
			Acceptance: acceptance,
		},
	})
	if obErr != nil {
		if obDec.Quarantine || errors.Is(obErr, obligation.ErrReceiptConflict) {
			updated, _, serr := h.store.ApplySlotReceipt(rcpt.OperationID, targetStatus, rcpt.ActualCost, rcpt.ReceiptRef, disp)
			h.telemetry.Add("quarantinedReceipts", 1)
			if serr != nil {
				return updated, obDec, serr
			}
			return updated, obDec, obErr
		}
		return slot, obDec, obErr
	}
	if obDec.Outcome == obligation.OutcomeIdempotent {
		return slot, obDec, nil
	}
	updated, transitioned, err := h.store.ApplySlotReceipt(rcpt.OperationID, targetStatus, rcpt.ActualCost, rcpt.ReceiptRef, disp)
	if err != nil {
		if errors.Is(err, ErrReceiptConflict) {
			h.telemetry.Add("quarantinedReceipts", 1)
		}
		return updated, obDec, err
	}
	if transitioned {
		h.updateBudgetTelemetry()
	} else {
		obDec.Outcome = obligation.OutcomeIdempotent
	}
	return updated, obDec, nil
}

// ReconcileOpenSlots classifies every open SlotSending and unreleased SlotHeld
// operation via Receiver.Lookup, mater/effect.Recover, and optional independent
// HostClassifier comparison in ShadowRecorder.
// A held reservation is released only when lookup == effect.ProvenAbsent AND
// permissionWithdrawn is true (and a verified exclusion proof is present).
func (h *CommitmentHost) ReconcileOpenSlots(ctx context.Context, gateCurrent, permissionWithdrawn bool) ([]ReconcileOutcome, error) {
	if h.receiver == nil {
		return nil, nil
	}
	if gateCurrent && permissionWithdrawn {
		return nil, errors.New("ada: gateCurrent and permissionWithdrawn are mutually exclusive")
	}
	slots := h.store.Slots()
	var outcomes []ReconcileOutcome
	for _, slot := range slots {
		if !isOpenUnreleasedSlot(slot) || h.store.isSlotInFlight(slot.OperationID) {
			continue
		}
		expectedAttempt := slot.Attempts
		lookup, rcpt, lookupErr := h.receiver.Lookup(ctx, slot.OperationID)
		var healErr string
		if lookupErr != nil {
			if errors.Is(lookupErr, obligation.ErrReceiptInvalid) {
				return outcomes, lookupErr
			}
			if errors.Is(lookupErr, ErrLocalHeal) && (lookup == effect.Applied || lookup == effect.Rejected) {
				healErr = lookupErr.Error()
			} else {
				lookup = effect.Uncertain
			}
		}
		liveGate := gateCurrent && !permissionWithdrawn && h.hasLiveDispatchRights() && !h.shadowOnly
		replay := effect.Replay{
			GateCurrent:          liveGate,
			DurableDeduplication: h.receiver.DurableDeduplication(),
		}
		disp := effect.Recover(lookup, replay)
		var cmpPtr *effect.Comparison
		if h.shadow != nil {
			_ = h.shadow.Add(effect.CounterAttempts, 1)
			if h.hostClassifier != nil {
				hostDisp := h.hostClassifier(lookup, replay)
				cmp := h.shadow.CompareRecovery(hostDisp, lookup, replay, "ada_commitment_reconcile")
				cmpPtr = &cmp
				if !cmp.Match {
					disp = effect.Hold
				}
			}
		}

		var (
			updated OutboxSlot
			err     error
		)
		switch disp {
		case effect.RecordApplied:
			issuer, rerr := h.resolveReceiverIssuer()
			if rerr != nil {
				return outcomes, rerr
			}
			if !rcpt.Applied || rcpt.Rejected || rcpt.Pending {
				return outcomes, fmt.Errorf("%w: applied lookup requires exclusive applied receipt", obligation.ErrReceiptInvalid)
			}
			var obDec obligation.Decision
			updated, obDec, err = h.ApplyLateReceipt(slot.OperationID, rcpt, issuer, true)
			if err == nil && obDec.Outcome == obligation.OutcomeTransition && h.shadow != nil {
				_ = h.shadow.Add(effect.CounterReceiverChanges, 1)
			}
		case effect.RecordRejected:
			issuer, rerr := h.resolveReceiverIssuer()
			if rerr != nil {
				return outcomes, rerr
			}
			if !rcpt.Rejected || rcpt.Applied || rcpt.Pending {
				return outcomes, fmt.Errorf("%w: rejected lookup requires exclusive rejected receipt", obligation.ErrReceiptInvalid)
			}
			updated, _, err = h.ApplyLateReceipt(slot.OperationID, rcpt, issuer, true)
		case effect.Observe:
			if _, rerr := h.resolveReceiverIssuer(); rerr != nil {
				return outcomes, rerr
			}
			var applied bool
			updated, applied, err = h.store.ObserveSlotIfAttempt(slot.OperationID, expectedAttempt)
			if err != nil {
				return outcomes, err
			}
			if !applied {
				continue
			}
			if h.shadow != nil {
				_ = h.shadow.Add(effect.CounterUnresolved, 1)
			}
		case effect.RetrySame:
			if _, rerr := h.resolveReceiverIssuer(); rerr != nil {
				return outcomes, rerr
			}
			retried, claimed, held, token, release, claimErr := h.claimRetrySlot(slot.OperationID, expectedAttempt, gateCurrent, permissionWithdrawn)
			if claimErr != nil {
				return outcomes, claimErr
			}
			if !claimed {
				if !held {
					continue
				}
				updated = retried
				disp = effect.Hold
				if h.shadow != nil {
					_ = h.shadow.Add(effect.CounterUnresolved, 1)
				}
			} else {
				var skip bool
				updated, skip, err = h.executeClaimedRetry(ctx, retried, token, release)
				if err == nil && skip {
					continue
				}
			}
		default:
			if lookup == effect.ProvenAbsent {
				if _, rerr := h.resolveReceiverIssuer(); rerr != nil {
					return outcomes, rerr
				}
			}
			releaseUnused := lookup == effect.ProvenAbsent && permissionWithdrawn
			var applied bool
			updated, applied, err = h.store.HoldSlotIfAttempt(slot.OperationID, expectedAttempt, releaseUnused, disp)
			if err != nil {
				return outcomes, err
			}
			if !applied {
				continue
			}
			if h.shadow != nil && !releaseUnused {
				_ = h.shadow.Add(effect.CounterUnresolved, 1)
			}
		}
		if err != nil {
			return outcomes, err
		}
		h.updateBudgetTelemetry()
		outcomes = append(outcomes, ReconcileOutcome{
			OperationID: slot.OperationID,
			Lookup:      lookup,
			Disposition: disp,
			Comparison:  cmpPtr,
			Status:      updated.Status,
			ReceiptRef:  updated.ReceiptRef,
			HealError:   healErr,
		})
	}
	h.mu.Lock()
	h.lastReconcile = slices.Clone(outcomes)
	h.mu.Unlock()
	return outcomes, nil
}

func (h *CommitmentHost) updateBudgetTelemetry() {
	snap := h.store.Budget().Snapshot()
	openHolds := int64(len(snap.Holds))
	if h.shadow != nil {
		_ = h.shadow.Set(effect.CounterOpenReservations, openHolds)
	}
	if h.telemetry != nil {
		h.telemetry.Set("openReservations", openHolds)
		var unresolved int64
		for _, sl := range h.store.Slots() {
			if sl.Status == SlotSending || (sl.Status == SlotHeld && !sl.HoldReleased) {
				unresolved++
			}
		}
		h.telemetry.Set("unresolved", unresolved)
		if fr, ok := h.receiver.(*FileReceiver); ok {
			if st, err := fr.Stats(); err == nil {
				h.telemetry.Set("receiverChanges", st.ReceiverChanges)
			}
		}
	}
}
