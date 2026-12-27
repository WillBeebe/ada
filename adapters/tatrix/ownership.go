package tatrix

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/ada/adapters/tatrix/internal/ownership"
)

//go:generate sh -c "cd internal/ownership && faric app -experimental-app -profile go -target go_lib -package ownership -o - ownership.fari > ownership_gen.go"

var (
	// ErrHandoffGrantMissing is returned fail-closed when an explicit ownership
	// handoff lacks required operator grant, prior-controller consent, rollback
	// ownership, config digest pin, or runtime epoch pin.
	ErrHandoffGrantMissing = errors.New("tatrix-adapter: ownership handoff requires explicit grant, prior controller consent, rollback ref, and pinned config/epoch")
	// ErrHandoffIneligible is returned fail-closed when an existing experiment
	// cannot be handed off (e.g. missing, stopped/killed/rolled_back/graduated/draft/paused, or quarantined).
	ErrHandoffIneligible = errors.New("tatrix-adapter: experiment is ineligible for ownership handoff")
	// ErrHandoffConfigMismatch is returned fail-closed when live experiment config
	// differs from the pinned config digest or expected structural invariants.
	ErrHandoffConfigMismatch = errors.New("tatrix-adapter: live experiment config does not match pinned handoff digest")
	// ErrHandoffEpochMismatch is returned fail-closed when live or current runtime
	// epoch differs from the pinned epoch or reports epoch drift.
	ErrHandoffEpochMismatch = errors.New("tatrix-adapter: runtime epoch is stale or drifted from pinned epoch")
	// ErrHandoffOwnerMismatch is returned fail-closed when the live experiment
	// owner/controller does not match the expected prior controller or sole owner.
	ErrHandoffOwnerMismatch = errors.New("tatrix-adapter: live experiment owner does not match expected controller")
	// ErrHandoffExclusivityUnavailable is returned fail-closed when the host
	// cannot quiesce the prior controller or guarantee sole write ownership;
	// the coordinator MUST remain strictly observe_only.
	ErrHandoffExclusivityUnavailable = errors.New("tatrix-adapter: host cannot guarantee controller exclusivity; remaining observe_only")
	// ErrHandoffPendingActionsUnreconciled is returned fail-closed when open
	// pending actions, pending launches, or open telemetry gaps block handoff.
	ErrHandoffPendingActionsUnreconciled = errors.New("tatrix-adapter: pending actions or open gaps must be reconciled before handoff")
	// ErrHandoffTrafficMutated is returned fail-closed when post-handoff read-back
	// observes an unintended state, traffic percentage, slice, salt, or creation change.
	ErrHandoffTrafficMutated = errors.New("tatrix-adapter: post-handoff read-back detected unintended traffic, assignment, or lifecycle mutation")
	// ErrLaunchGrantMissing is returned fail-closed when the separate newly-authorized
	// staged-launch path lacks a valid explicit launch authorization grant.
	ErrLaunchGrantMissing = errors.New("tatrix-adapter: newly authorized staged launch requires explicit launch grant")
)

// QuiesceRequest identifies the exact existing experiment, prior controller,
// pinned runtime epoch, and pinned config digest being handed off to Tatrix.
type QuiesceRequest struct {
	ExperimentID             string
	PriorController          string
	PriorControllerConsent   string
	NewController            string
	NewOwner                 string
	PolicyRev                string
	PinnedRuntimeEpoch       int64
	PinnedConfigDigest       string
	PendingActionsReconciled []string
}

// ControllerExclusivity is the host-provided ownership boundary that reconciles
// pending prior-controller actions, quiesces the prior controller (e.g., Fari
// schedule sync or manual controller), and verifies sole write ownership.
//
// When RolloutCoordinatorConfig.Exclusivity is nil (the default for hosts that
// cannot guarantee exclusivity), AdoptExistingExperiment refuses takeover and
// remains strictly observe_only with zero remote or ledger mutations.
type ControllerExclusivity interface {
	ReconcilePendingActions(ctx context.Context, experimentID, priorController string, pinnedEpoch int64) ([]string, error)
	QuiescePriorController(ctx context.Context, req QuiesceRequest) (QuiesceReceipt, error)
	VerifySoleOwnership(ctx context.Context, experimentID, expectedOwner, exclusivityToken string, expectedEpoch int64) error
}

// HandoffRequest defines an explicit, operator-authorized ownership handoff
// for an existing active Nectere study without recreating it or altering traffic.
type HandoffRequest struct {
	ExperimentID              string
	Campaign                  string
	NodeID                    string
	ExpectedPriorController   string
	PriorControllerConsentRef string
	OperatorGrantRef          string
	RollbackOwner             string
	RollbackRef               string
	PinnedConfigDigest        string
	PinnedRuntimeEpoch        int64
	ExpectedFlagKey           string
	ExpectedLayer             string
	ExpectedLayerMode         string
	ExpectedPrimaryMetric     string
	Creator                   string
	PolicyRev                 string
	EnableAutoGraduate        bool
	MaxTrials                 int
	MaxCostUSD                float64
	MaxDurationSec            int64
}

// HandoffResult reports the outcome of AdoptExistingExperiment. When the host
// cannot guarantee exclusivity, OwnershipMode is OwnershipModeObserveOnly,
// Adopted is false, ExclusivityVerified is false, and zero mutations occur.
type HandoffResult struct {
	Record              ManagedRolloutRecord `json:"record,omitempty"`
	OwnershipMode       string               `json:"ownership_mode"`
	Adopted             bool                 `json:"adopted"`
	Reconciled          bool                 `json:"reconciled"`
	ExclusivityVerified bool                 `json:"exclusivity_verified"`
	TrafficUnchanged    bool                 `json:"traffic_unchanged"`
	Reason              string               `json:"reason,omitempty"`
	QuiesceReceipt      *QuiesceReceipt      `json:"quiesce_receipt,omitempty"`
}

func validateHandoffGrant(req HandoffRequest) error {
	switch {
	case strings.TrimSpace(req.ExperimentID) == "":
		return fmt.Errorf("%w: missing experiment_id", ErrHandoffGrantMissing)
	case strings.TrimSpace(req.Campaign) == "":
		return fmt.Errorf("%w: missing campaign", ErrHandoffGrantMissing)
	case strings.TrimSpace(req.NodeID) == "":
		return fmt.Errorf("%w: missing node_id", ErrHandoffGrantMissing)
	case strings.TrimSpace(req.ExpectedPriorController) == "":
		return fmt.Errorf("%w: missing expected_prior_controller", ErrHandoffGrantMissing)
	case strings.TrimSpace(req.PriorControllerConsentRef) == "":
		return fmt.Errorf("%w: missing prior_controller_consent_ref", ErrHandoffGrantMissing)
	case strings.TrimSpace(req.OperatorGrantRef) == "":
		return fmt.Errorf("%w: missing operator_grant_ref", ErrHandoffGrantMissing)
	case strings.TrimSpace(req.RollbackOwner) == "":
		return fmt.Errorf("%w: missing rollback_owner", ErrHandoffGrantMissing)
	case strings.TrimSpace(req.RollbackRef) == "":
		return fmt.Errorf("%w: missing rollback_ref", ErrHandoffGrantMissing)
	case strings.TrimSpace(req.PinnedConfigDigest) == "":
		return fmt.Errorf("%w: missing pinned_config_digest", ErrHandoffGrantMissing)
	case req.PinnedRuntimeEpoch <= 0:
		return fmt.Errorf("%w: pinned_runtime_epoch must be > 0", ErrHandoffGrantMissing)
	case strings.TrimSpace(req.Creator) == "":
		return fmt.Errorf("%w: missing creator", ErrHandoffGrantMissing)
	case strings.TrimSpace(req.PolicyRev) == "":
		return fmt.Errorf("%w: missing policy_rev", ErrHandoffGrantMissing)
	default:
		return nil
	}
}

func matchesPriorController(status ExperimentStatusResponse, expected string) bool {
	want := strings.ToLower(strings.TrimSpace(expected))
	if want == "" || status.Experiment == nil {
		return false
	}
	if status.Policy != nil && strings.TrimSpace(status.Policy.ManagedBy) != "" {
		managedBy := strings.ToLower(strings.TrimSpace(status.Policy.ManagedBy))
		creator := strings.ToLower(strings.TrimSpace(status.Policy.Creator))
		if managedBy == want || (creator != "" && creator == want) {
			return true
		}
		return false
	}
	liveOwner := strings.ToLower(strings.TrimSpace(status.Experiment.Owner))
	if liveOwner == want {
		return true
	}
	isWantFari := want == "fari-schedule" || want == "nectere_fari_schedule"
	isLiveFari := liveOwner == "fari-schedule" || liveOwner == "nectere_fari_schedule" ||
		(liveOwner == "" && strings.TrimSpace(status.FariScheduleSHA256) != "")
	return isWantFari && isLiveFari
}

func verifyHandoffIdentityMatchesRecord(req HandoffRequest, rec ManagedRolloutRecord) error {
	if rec.Handoff == nil {
		return fmt.Errorf("%w: stored record %s lacks handoff provenance", ErrLaunchIdentityConflict, rec.ExperimentID)
	}
	h := rec.Handoff
	return compareHandoffIdentity(req,
		rec.Campaign, rec.NodeID, h.PriorController, h.PriorControllerConsentRef,
		h.OperatorGrantRef, h.RollbackOwner, h.RollbackRef, h.PinnedConfigDigest,
		h.PinnedRuntimeEpoch, rec.Creator, rec.PolicyRev,
	)
}

func verifyHandoffIdentityMatchesPending(req HandoffRequest, intent PendingHandoffIntent) error {
	return compareHandoffIdentity(req,
		intent.Campaign, intent.NodeID, intent.PriorController, intent.PriorControllerConsentRef,
		intent.OperatorGrantRef, intent.RollbackOwner, intent.RollbackRef, intent.PinnedConfigDigest,
		intent.PinnedRuntimeEpoch, intent.Creator, intent.PolicyRev,
	)
}

func compareHandoffIdentity(
	req HandoffRequest,
	storedCampaign, storedNode, storedPrior, storedConsent, storedGrant, storedRBOwner, storedRBRef, storedDigest string,
	storedEpoch int64,
	storedCreator, storedPolicyRev string,
) error {
	switch {
	case storedCampaign != strings.TrimSpace(req.Campaign):
		return fmt.Errorf("%w: campaign %q != stored %q", ErrLaunchIdentityConflict, req.Campaign, storedCampaign)
	case storedNode != strings.TrimSpace(req.NodeID):
		return fmt.Errorf("%w: node_id %q != stored %q", ErrLaunchIdentityConflict, req.NodeID, storedNode)
	case !strings.EqualFold(storedPrior, strings.TrimSpace(req.ExpectedPriorController)):
		return fmt.Errorf("%w: prior_controller %q != stored %q", ErrLaunchIdentityConflict, req.ExpectedPriorController, storedPrior)
	case storedConsent != strings.TrimSpace(req.PriorControllerConsentRef):
		return fmt.Errorf("%w: prior_controller_consent_ref %q != stored %q", ErrLaunchIdentityConflict, req.PriorControllerConsentRef, storedConsent)
	case storedGrant != strings.TrimSpace(req.OperatorGrantRef):
		return fmt.Errorf("%w: operator_grant_ref %q != stored %q", ErrLaunchIdentityConflict, req.OperatorGrantRef, storedGrant)
	case storedRBOwner != strings.TrimSpace(req.RollbackOwner):
		return fmt.Errorf("%w: rollback_owner %q != stored %q", ErrLaunchIdentityConflict, req.RollbackOwner, storedRBOwner)
	case storedRBRef != strings.TrimSpace(req.RollbackRef):
		return fmt.Errorf("%w: rollback_ref %q != stored %q", ErrLaunchIdentityConflict, req.RollbackRef, storedRBRef)
	case storedDigest != strings.TrimSpace(req.PinnedConfigDigest):
		return fmt.Errorf("%w: pinned_config_digest %q != stored %q", ErrLaunchIdentityConflict, req.PinnedConfigDigest, storedDigest)
	case storedEpoch != req.PinnedRuntimeEpoch:
		return fmt.Errorf("%w: pinned_runtime_epoch %d != stored %d", ErrLaunchIdentityConflict, req.PinnedRuntimeEpoch, storedEpoch)
	case storedCreator != strings.TrimSpace(req.Creator):
		return fmt.Errorf("%w: creator %q != stored %q", ErrLaunchIdentityConflict, req.Creator, storedCreator)
	case storedPolicyRev != strings.TrimSpace(req.PolicyRev):
		return fmt.Errorf("%w: policy_rev %q != stored %q", ErrLaunchIdentityConflict, req.PolicyRev, storedPolicyRev)
	default:
		return nil
	}
}

// AdoptExistingExperiment performs a strict, explicit ownership handoff for an
// eligible existing Nectere study without recreating it, resetting assignments,
// changing traffic, or fabricating a StageRegistration launch receipt.
//
// Protocol:
//  1. Validate explicit grant, prior-controller consent, rollback owner/ref, and config/epoch pins.
//  2. Inspect live state via GET and classify eligibility via Fari 5 ownership policy.
//  3. Reconcile pending actions from the prior controller.
//  4. Quiesce the prior controller and verify sole-ownership exclusivity proof.
//     If the host cannot guarantee exclusivity, remain strictly observe_only with zero writes.
//  5. Record management policy metadata on Nectere preserving exact state, pct, slice, salt, and config.
//  6. Verify sole ownership and read back live state proving zero traffic or assignment mutation.
//  7. Atomically commit the StageOwnershipHandoff receipt (never StageRegistration) to the ledger.
func (r *RolloutCoordinator) AdoptExistingExperiment(ctx context.Context, req HandoffRequest) (HandoffResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := validateHandoffGrant(req); err != nil {
		return HandoffResult{OwnershipMode: OwnershipModeObserveOnly, Reason: err.Error()}, err
	}
	expID := strings.TrimSpace(req.ExperimentID)

	r.mu.Lock()
	defer r.mu.Unlock()

	// Prevent mixing new-launch and existing-study handoff paths.
	if _, hasPendingLaunch, err := r.ledger.GetPendingLaunch(expID); err != nil {
		return HandoffResult{OwnershipMode: OwnershipModeObserveOnly}, err
	} else if hasPendingLaunch {
		return HandoffResult{OwnershipMode: OwnershipModeNewStagedLaunch, Reason: "open pending new-launch intent"}, fmt.Errorf("%w: %s has an open pending launch intent", ErrHandoffPendingActionsUnreconciled, expID)
	}

	localRec, hasLocal, err := r.ledger.Get(expID)
	if err != nil {
		return HandoffResult{OwnershipMode: OwnershipModeObserveOnly}, err
	}
	if hasLocal && localRec.IsLaunchedByTatrix() {
		return HandoffResult{OwnershipMode: localRec.EffectiveOwnershipMode()}, fmt.Errorf("%w: %s was launched locally by Tatrix; cannot adopt via existing-study handoff", ErrLaunchIdentityConflict, expID)
	}
	if hasLocal && localRec.IsAdoptedByHandoff() {
		if err := verifyHandoffIdentityMatchesRecord(req, localRec); err != nil {
			return HandoffResult{OwnershipMode: localRec.EffectiveOwnershipMode()}, err
		}
		if r.exclusivity == nil {
			return HandoffResult{OwnershipMode: OwnershipModeObserveOnly, Reason: "host exclusivity boundary unavailable"}, ErrHandoffExclusivityUnavailable
		}
		if err := r.exclusivity.VerifySoleOwnership(ctx, expID, ManagedByTatrix, localRec.Handoff.QuiesceReceipt.ExclusivityToken, localRec.Handoff.PinnedRuntimeEpoch); err != nil {
			return HandoffResult{OwnershipMode: OwnershipModeObserveOnly, Reason: err.Error()}, fmt.Errorf("%w: %v", ErrHandoffOwnerMismatch, err)
		}
		live, err := r.client.GetExperiment(ctx, expID)
		if err != nil {
			return HandoffResult{OwnershipMode: OwnershipModeObserveOnly}, err
		}
		if live.Experiment == nil || live.Experiment.RuntimeEpoch != localRec.Handoff.PinnedRuntimeEpoch || live.CurrentEpoch.Epoch != localRec.Handoff.PinnedRuntimeEpoch {
			return HandoffResult{OwnershipMode: OwnershipModeObserveOnly}, fmt.Errorf("%w: %s epoch drifted on idempotent handoff reconcile", ErrHandoffEpochMismatch, expID)
		}
		if err := VerifyStoredConfig(live, expectationFromRecord(localRec)); err != nil {
			return HandoffResult{OwnershipMode: OwnershipModeObserveOnly}, err
		}
		qCopy := localRec.Handoff.QuiesceReceipt
		return HandoffResult{
			Record:              localRec,
			OwnershipMode:       OwnershipModeManagedTatrix,
			Adopted:             false,
			Reconciled:          true,
			ExclusivityVerified: true,
			TrafficUnchanged:    true,
			Reason:              "reconciled already-verified ownership handoff without mutations",
			QuiesceReceipt:      &qCopy,
		}, nil
	}

	pendingHandoff, hasPendingHandoff, err := r.ledger.GetPendingHandoff(expID)
	if err != nil {
		return HandoffResult{OwnershipMode: OwnershipModeObserveOnly}, err
	}
	if hasPendingHandoff {
		if err := verifyHandoffIdentityMatchesPending(req, pendingHandoff); err != nil {
			return HandoffResult{OwnershipMode: OwnershipModeHandoffPending}, err
		}
	}

	// Step 1: Fetch live state read-only and verify all preconditions BEFORE any mutation.
	preStatus, preRaw, err := r.client.GetExperimentRaw(ctx, expID)
	if err != nil {
		if IsNotFound(err) {
			return HandoffResult{OwnershipMode: OwnershipModeObserveOnly, Reason: "experiment does not exist on Nectere"}, fmt.Errorf("%w: %s does not exist on Nectere (use staged new-launch path instead)", ErrHandoffIneligible, expID)
		}
		return HandoffResult{OwnershipMode: OwnershipModeObserveOnly}, err
	}
	if preStatus.Experiment == nil {
		return HandoffResult{OwnershipMode: OwnershipModeObserveOnly}, fmt.Errorf("%w: missing experiment payload for %s", ErrHandoffIneligible, expID)
	}
	preExp := *preStatus.Experiment
	preRawSHA := fmt.Sprintf("%x", sha256.Sum256(preRaw))

	// Detect safe retry after an ambiguous post-commit 5xx timeout on our own pending handoff.
	interruptedPolicyApplied := hasPendingHandoff &&
		pendingHandoff.QuiesceReceipt != nil &&
		pendingHandoff.QuiesceReceipt.PriorQuiesced &&
		strings.TrimSpace(pendingHandoff.QuiesceReceipt.ExclusivityToken) != "" &&
		preStatus.Policy != nil &&
		strings.EqualFold(strings.TrimSpace(preStatus.Policy.ManagedBy), ManagedByTatrix) &&
		strings.TrimSpace(preStatus.Policy.Creator) == strings.TrimSpace(req.Creator) &&
		strings.TrimSpace(preStatus.Policy.PolicyRev) == strings.TrimSpace(req.PolicyRev)

	notQuarantined := !IsQuarantinedExperiment(expID)
	activeState := IsActiveExperimentState(preExp.State)
	noOpenGaps := preStatus.OpenGaps == 0 && (preStatus.Evaluation == nil || preStatus.Evaluation.OpenGaps == 0)
	epochDriftWarn := preStatus.Evaluation != nil && preStatus.Evaluation.EpochDriftWarning
	epochMatch := preExp.RuntimeEpoch == req.PinnedRuntimeEpoch &&
		preStatus.CurrentEpoch.Epoch == req.PinnedRuntimeEpoch &&
		!epochDriftWarn
	liveConfigDigest := ConfigDigest(preExp)
	configMatch := liveConfigDigest == strings.TrimSpace(req.PinnedConfigDigest) &&
		(strings.TrimSpace(req.ExpectedFlagKey) == "" || preExp.FlagKey == strings.TrimSpace(req.ExpectedFlagKey)) &&
		(strings.TrimSpace(req.ExpectedLayer) == "" || preExp.Layer == strings.TrimSpace(req.ExpectedLayer)) &&
		(strings.TrimSpace(req.ExpectedLayerMode) == "" || preExp.LayerMode == strings.TrimSpace(req.ExpectedLayerMode)) &&
		(strings.TrimSpace(req.ExpectedPrimaryMetric) == "" || preExp.PrimaryMetric == strings.TrimSpace(req.ExpectedPrimaryMetric))
	ownerMatch := interruptedPolicyApplied || matchesPriorController(preStatus, req.ExpectedPriorController)
	hasExclusivityHost := r.exclusivity != nil

	preCode, err := ownership.TryClassifyHandoff(
		true,
		notQuarantined,
		activeState,
		noOpenGaps,
		epochMatch,
		configMatch,
		ownerMatch,
		true,
		hasExclusivityHost,
	)
	if err != nil {
		return HandoffResult{OwnershipMode: OwnershipModeObserveOnly}, err
	}
	if preCode != 0 {
		return handoffRejectionResult(preCode, expID, preExp, preStatus, liveConfigDigest, req, nil)
	}

	var (
		reconciledActions  []string
		qReceipt           QuiesceReceipt
		preserveManualGate bool
		baselineState      = preExp.State
		baselinePct        = preExp.TreatmentPct
		baselineStart      = preExp.BucketStart
		baselineEnd        = preExp.BucketEnd
		baselineSalt       = preExp.Salt
		baselineCreated    = preExp.CreatedAtNs
		baselineLastTrans  = preExp.LastTransitionAtNs
		baselinePreSHA     = preRawSHA
		reconciledRetry    = interruptedPolicyApplied
	)

	maxTrials := req.MaxTrials
	maxCostUSD := req.MaxCostUSD
	maxDurationSec := req.MaxDurationSec
	if preStatus.Policy != nil {
		if maxTrials == 0 {
			maxTrials = preStatus.Policy.MaxTrials
		}
		if maxCostUSD == 0 {
			maxCostUSD = preStatus.Policy.MaxCostUSD
		}
		if maxDurationSec == 0 {
			maxDurationSec = preStatus.Policy.MaxDurationSec
		}
	}

	if interruptedPolicyApplied {
		reconciledActions = slices.Clone(pendingHandoff.ReconciledPendingActions)
		qReceipt = *pendingHandoff.QuiesceReceipt
		preserveManualGate = pendingHandoff.PreserveManualGraduationGate
		baselineState = pendingHandoff.PreHandoffState
		baselinePct = pendingHandoff.PreHandoffPct
		baselineStart = pendingHandoff.PreHandoffBucketStart
		baselineEnd = pendingHandoff.PreHandoffBucketEnd
		baselineSalt = pendingHandoff.PreHandoffSalt
		baselineCreated = pendingHandoff.PreHandoffCreatedAtNs
		baselineLastTrans = pendingHandoff.PreHandoffLastTransitionAtNs
		baselinePreSHA = pendingHandoff.PreHandoffSnapshotSHA256
	} else {
		// Step 2: Reconcile pending actions from the prior controller before quiescence.
		reconciledActions, err = r.exclusivity.ReconcilePendingActions(ctx, expID, strings.TrimSpace(req.ExpectedPriorController), req.PinnedRuntimeEpoch)
		if err != nil {
			return HandoffResult{
				OwnershipMode: OwnershipModeObserveOnly,
				Reason:        fmt.Sprintf("pending actions unreconciled: %v", err),
			}, fmt.Errorf("%w: %v", ErrHandoffPendingActionsUnreconciled, err)
		}

		// Step 3: Determine manual graduation gate preservation fail-closed.
		cfgCopy := preExp.Config
		if req.EnableAutoGraduate {
			fl := false
			cfgCopy.RequireApprovalForGraduate = &fl
		} else if preExp.Config.RequireApprovalForGraduate == nil || *preExp.Config.RequireApprovalForGraduate {
			tr := true
			cfgCopy.RequireApprovalForGraduate = &tr
			preserveManualGate = true
		} else {
			fl := false
			cfgCopy.RequireApprovalForGraduate = &fl
		}

		// Step 4: Quiesce the old controller and verify sole-ownership proof BEFORE mutating Nectere.
		var qErr error
		qReceipt, qErr = r.exclusivity.QuiescePriorController(ctx, QuiesceRequest{
			ExperimentID:             expID,
			PriorController:          strings.TrimSpace(req.ExpectedPriorController),
			PriorControllerConsent:   strings.TrimSpace(req.PriorControllerConsentRef),
			NewController:            ManagedByTatrix,
			NewOwner:                 strings.TrimSpace(req.Creator),
			PolicyRev:                strings.TrimSpace(req.PolicyRev),
			PinnedRuntimeEpoch:       req.PinnedRuntimeEpoch,
			PinnedConfigDigest:       liveConfigDigest,
			PendingActionsReconciled: slices.Clone(reconciledActions),
		})
		exclusivityOK := qErr == nil &&
			qReceipt.PriorQuiesced &&
			strings.EqualFold(strings.TrimSpace(qReceipt.SoleOwner), ManagedByTatrix) &&
			strings.TrimSpace(qReceipt.ExclusivityToken) != "" &&
			qReceipt.VerifiedEpoch == req.PinnedRuntimeEpoch

		finalCode, fErr := ownership.TryClassifyHandoff(
			true,
			notQuarantined,
			activeState,
			noOpenGaps,
			epochMatch,
			configMatch,
			ownerMatch,
			true,
			exclusivityOK,
		)
		if fErr != nil {
			return HandoffResult{OwnershipMode: OwnershipModeObserveOnly}, fErr
		}
		if finalCode != 0 {
			_ = r.ledger.ClearPendingHandoff(expID)
			if qErr != nil && qReceipt.UnverifiedReason == "" {
				qReceipt.UnverifiedReason = qErr.Error()
			}
			return handoffRejectionResult(finalCode, expID, preExp, preStatus, liveConfigDigest, req, &qReceipt)
		}

		// Step 5: Persist durable PendingHandoffIntent (with quiesce proof & pre-handoff baseline)
		// BEFORE upserting policy metadata so ambiguous 5xx timeouts reconcile safely on retry.
		qCopy := qReceipt
		if err := r.ledger.PutPendingHandoff(PendingHandoffIntent{
			ExperimentID:                 expID,
			Campaign:                     strings.TrimSpace(req.Campaign),
			NodeID:                       strings.TrimSpace(req.NodeID),
			PriorController:              strings.TrimSpace(req.ExpectedPriorController),
			PriorControllerConsentRef:    strings.TrimSpace(req.PriorControllerConsentRef),
			OperatorGrantRef:             strings.TrimSpace(req.OperatorGrantRef),
			RollbackOwner:                strings.TrimSpace(req.RollbackOwner),
			RollbackRef:                  strings.TrimSpace(req.RollbackRef),
			PinnedConfigDigest:           liveConfigDigest,
			PinnedRuntimeEpoch:           req.PinnedRuntimeEpoch,
			Creator:                      strings.TrimSpace(req.Creator),
			PolicyRev:                    strings.TrimSpace(req.PolicyRev),
			PreHandoffState:              preExp.State,
			PreHandoffPct:                preExp.TreatmentPct,
			PreHandoffBucketStart:        preExp.BucketStart,
			PreHandoffBucketEnd:          preExp.BucketEnd,
			PreHandoffSalt:               preExp.Salt,
			PreHandoffCreatedAtNs:        preExp.CreatedAtNs,
			PreHandoffLastTransitionAtNs: preExp.LastTransitionAtNs,
			PreHandoffSnapshotSHA256:     preRawSHA,
			PreserveManualGraduationGate: preserveManualGate,
			ReconciledPendingActions:     slices.Clone(reconciledActions),
			QuiesceReceipt:               &qCopy,
			CreatedAt:                    r.nowFn(),
		}); err != nil {
			return HandoffResult{OwnershipMode: OwnershipModeObserveOnly}, err
		}

		// Step 6: Record Tatrix management policy on Nectere preserving exact live state,
		// traffic percentage, bucket slice, hash salt, and structural config.
		bStart, bEnd := preExp.BucketStart, preExp.BucketEnd
		if _, err := r.client.UpsertExperiment(ctx, ExperimentUpsertRequest{
			ExperimentID:      preExp.ID,
			FlagKey:           preExp.FlagKey,
			Layer:             preExp.Layer,
			LayerMode:         preExp.LayerMode,
			Salt:              preExp.Salt,
			State:             preExp.State,
			Description:       preExp.Description,
			Owner:             strings.TrimSpace(req.Creator),
			PrimaryMetric:     preExp.PrimaryMetric,
			ManagedBy:         ManagedByTatrix,
			Creator:           strings.TrimSpace(req.Creator),
			PolicyRev:         strings.TrimSpace(req.PolicyRev),
			AllowedSourceKind: SourceKindProduct,
			RolloutStage:      StageOwnershipHandoff,
			Config:            &cfgCopy,
			BucketStart:       &bStart,
			BucketEnd:         &bEnd,
			MaxCostUSD:        maxCostUSD,
			MaxDurationSec:    maxDurationSec,
			MaxTrials:         maxTrials,
			TreatmentPct:      preExp.TreatmentPct,
		}); err != nil {
			var ae *APIError
			if errors.As(err, &ae) && ae.StatusCode >= 400 && ae.StatusCode < 500 {
				_ = r.ledger.ClearPendingHandoff(expID)
			}
			return HandoffResult{OwnershipMode: OwnershipModeHandoffPending}, fmt.Errorf("tatrix-adapter: record handoff policy for %s: %w", expID, err)
		}
	}

	// Step 7: Verify sole ownership and read back WITHOUT any traffic, slice, salt, or creation mutation.
	if err := r.exclusivity.VerifySoleOwnership(ctx, expID, ManagedByTatrix, qReceipt.ExclusivityToken, req.PinnedRuntimeEpoch); err != nil {
		_ = r.ledger.ClearPendingHandoff(expID)
		return HandoffResult{OwnershipMode: OwnershipModeObserveOnly, Reason: err.Error()}, fmt.Errorf("%w: post-upsert sole ownership check failed: %v", ErrHandoffExclusivityUnavailable, err)
	}
	postStatus, postRaw, err := r.client.GetExperimentRaw(ctx, expID)
	if err != nil {
		return HandoffResult{OwnershipMode: OwnershipModeHandoffPending}, fmt.Errorf("tatrix-adapter: post-handoff read-back GET %s: %w", expID, err)
	}
	if postStatus.Experiment == nil {
		_ = r.ledger.ClearPendingHandoff(expID)
		return HandoffResult{OwnershipMode: OwnershipModeObserveOnly}, fmt.Errorf("%w: missing experiment on post-handoff read-back for %s", ErrHandoffTrafficMutated, expID)
	}
	postExp := *postStatus.Experiment
	postRawSHA := fmt.Sprintf("%x", sha256.Sum256(postRaw))

	if postExp.State != baselineState ||
		postExp.TreatmentPct != baselinePct ||
		postExp.BucketStart != baselineStart ||
		postExp.BucketEnd != baselineEnd ||
		postExp.Salt != baselineSalt ||
		postExp.FlagKey != preExp.FlagKey ||
		postExp.Layer != preExp.Layer ||
		postExp.LayerMode != preExp.LayerMode ||
		postExp.PrimaryMetric != preExp.PrimaryMetric ||
		postExp.CreatedAtNs != baselineCreated ||
		postExp.LastTransitionAtNs != baselineLastTrans {
		_ = r.ledger.ClearPendingHandoff(expID)
		return HandoffResult{
			OwnershipMode:    OwnershipModeObserveOnly,
			TrafficUnchanged: false,
			Reason:           "post-handoff read-back observed unintended traffic, slice, salt, or creation drift",
		}, fmt.Errorf("%w: %s state %q->%q pct %d->%d slice [%d,%d)->[%d,%d) salt %q->%q created %d->%d last_transition %d->%d",
			ErrHandoffTrafficMutated, expID,
			baselineState, postExp.State, baselinePct, postExp.TreatmentPct,
			baselineStart, baselineEnd, postExp.BucketStart, postExp.BucketEnd,
			baselineSalt, postExp.Salt, baselineCreated, postExp.CreatedAtNs,
			baselineLastTrans, postExp.LastTransitionAtNs)
	}
	if postExp.RuntimeEpoch != req.PinnedRuntimeEpoch || postStatus.CurrentEpoch.Epoch != req.PinnedRuntimeEpoch {
		_ = r.ledger.ClearPendingHandoff(expID)
		return HandoffResult{OwnershipMode: OwnershipModeObserveOnly}, fmt.Errorf("%w: post-handoff epoch exp=%d current=%d, want %d", ErrHandoffEpochMismatch, postExp.RuntimeEpoch, postStatus.CurrentEpoch.Epoch, req.PinnedRuntimeEpoch)
	}

	postPct := baselinePct
	postExpect := StoredConfigExpectation{
		ExperimentID:         expID,
		FlagKey:              preExp.FlagKey,
		Layer:                preExp.Layer,
		LayerMode:            preExp.LayerMode,
		PrimaryMetric:        preExp.PrimaryMetric,
		Creator:              strings.TrimSpace(req.Creator),
		PolicyRev:            strings.TrimSpace(req.PolicyRev),
		RampSteps:            slices.Clone(preExp.Config.RampSteps),
		MaxTrials:            maxTrials,
		MaxCostUSD:           maxCostUSD,
		MaxDurationSec:       maxDurationSec,
		BakeHours:            preExp.Config.BakeHours,
		BakeMinTrials:        preExp.Config.BakeMinTrials,
		MinTrialsPerArm:      preExp.Config.MinTrialsPerArm,
		CooldownSec:          preExp.Config.CooldownSec,
		ExpectedState:        baselineState,
		ExpectedPct:          &postPct,
		ExpectedSalt:         baselineSalt,
		ExpectedBucketStart:  &baselineStart,
		ExpectedBucketEnd:    &baselineEnd,
		ExpectedRuntimeEpoch: req.PinnedRuntimeEpoch,
		ExpectedConfigDigest: liveConfigDigest,
	}
	if preserveManualGate {
		tr := true
		postExpect.ExpectedRequireApprovalForGraduate = &tr
	}
	if err := VerifyStoredConfig(postStatus, postExpect); err != nil {
		_ = r.ledger.ClearPendingHandoff(expID)
		return HandoffResult{OwnershipMode: OwnershipModeObserveOnly}, err
	}

	// Step 8: Atomically commit verified handoff to ledger with ONLY StageOwnershipHandoff
	// (NEVER fabricate a StageRegistration launch record!).
	adoptedAt := r.nowFn()
	handoffRec := &OwnershipHandoffRecord{
		PriorController:           strings.TrimSpace(req.ExpectedPriorController),
		PriorControllerConsentRef: strings.TrimSpace(req.PriorControllerConsentRef),
		OperatorGrantRef:          strings.TrimSpace(req.OperatorGrantRef),
		RollbackOwner:             strings.TrimSpace(req.RollbackOwner),
		RollbackRef:               strings.TrimSpace(req.RollbackRef),
		PinnedConfigDigest:        liveConfigDigest,
		PinnedRuntimeEpoch:        req.PinnedRuntimeEpoch,
		PreHandoffState:           baselineState,
		PreHandoffPct:             baselinePct,
		PreHandoffSnapshotSHA256:  baselinePreSHA,
		PostHandoffSnapshotSHA256: postRawSHA,
		ReconciledPendingActions:  slices.Clone(reconciledActions),
		QuiesceReceipt:            qReceipt,
		ExclusivityVerified:       true,
		AdoptedAt:                 adoptedAt,
	}
	rec := ManagedRolloutRecord{
		ExperimentID:                 expID,
		Campaign:                     strings.TrimSpace(req.Campaign),
		NodeID:                       strings.TrimSpace(req.NodeID),
		FlagKey:                      postExp.FlagKey,
		Layer:                        postExp.Layer,
		LayerMode:                    postExp.LayerMode,
		PrimaryMetric:                postExp.PrimaryMetric,
		OwnershipMode:                OwnershipModeManagedTatrix,
		AcquisitionMode:              AcquisitionModeHandoff,
		PreserveManualGraduationGate: preserveManualGate,
		PinnedConfigDigest:           liveConfigDigest,
		Handoff:                      handoffRec,
		RollbackRef:                  strings.TrimSpace(req.RollbackRef),
		Creator:                      strings.TrimSpace(req.Creator),
		PolicyRev:                    strings.TrimSpace(req.PolicyRev),
		RampSteps:                    slices.Clone(postExp.Config.RampSteps),
		MaxTrials:                    maxTrials,
		MaxCostUSD:                   maxCostUSD,
		MaxDurationSec:               maxDurationSec,
		BakeHours:                    postExp.Config.BakeHours,
		BakeMinTrials:                postExp.Config.BakeMinTrials,
		MinTrialsPerArm:              postExp.Config.MinTrialsPerArm,
		CooldownSec:                  postExp.Config.CooldownSec,
		CurrentState:                 postExp.State,
		CurrentPct:                   postExp.TreatmentPct,
		RuntimeEpoch:                 postExp.RuntimeEpoch,
		Receipts: map[string]StageConfirmation{
			StageOwnershipHandoff: {
				Stage:        StageOwnershipHandoff,
				Status:       "confirmed",
				Actor:        strings.TrimSpace(req.Creator),
				Reference:    strings.TrimSpace(req.OperatorGrantRef),
				Notes:        fmt.Sprintf("explicit handoff from %s (consent=%s, rollback_owner=%s); traffic unchanged at %s/%d%%", req.ExpectedPriorController, req.PriorControllerConsentRef, req.RollbackOwner, postExp.State, postExp.TreatmentPct),
				TreatmentPct: postExp.TreatmentPct,
				RuntimeEpoch: postExp.RuntimeEpoch,
				ConfirmedAt:  adoptedAt,
			},
		},
		UpdatedAt: adoptedAt,
	}
	if err := r.ledger.CommitHandoff(rec); err != nil {
		return HandoffResult{OwnershipMode: OwnershipModeObserveOnly}, err
	}
	qCopy := qReceipt
	return HandoffResult{
		Record:              rec,
		OwnershipMode:       OwnershipModeManagedTatrix,
		Adopted:             true,
		Reconciled:          reconciledRetry,
		ExclusivityVerified: true,
		TrafficUnchanged:    true,
		Reason:              "explicit ownership handoff verified with zero traffic mutation",
		QuiesceReceipt:      &qCopy,
	}, nil
}

func handoffRejectionResult(
	code uint8,
	expID string,
	preExp ExperimentSpec,
	preStatus ExperimentStatusResponse,
	liveDigest string,
	req HandoffRequest,
	qReceipt *QuiesceReceipt,
) (HandoffResult, error) {
	res := HandoffResult{
		OwnershipMode:       OwnershipModeObserveOnly,
		Adopted:             false,
		ExclusivityVerified: false,
		TrafficUnchanged:    true,
		QuiesceReceipt:      qReceipt,
	}
	switch code {
	case 1:
		res.Reason = "missing explicit handoff grant"
		return res, fmt.Errorf("%w: %s", ErrHandoffGrantMissing, expID)
	case 2:
		if IsQuarantinedExperiment(expID) {
			res.Reason = "quarantined study cannot be handed off"
			return res, fmt.Errorf("%w: %s is quarantined", ErrHandoffIneligible, expID)
		}
		res.Reason = fmt.Sprintf("experiment state %q is not active", preExp.State)
		return res, fmt.Errorf("%w: %s is in non-active state %q", ErrHandoffIneligible, expID, preExp.State)
	case 3:
		res.Reason = fmt.Sprintf("unresolved open gaps (%d) or pending actions", preStatus.OpenGaps)
		return res, fmt.Errorf("%w: %s has open_gaps=%d", ErrHandoffPendingActionsUnreconciled, expID, preStatus.OpenGaps)
	case 4:
		res.Reason = fmt.Sprintf("stale runtime epoch (exp=%d current=%d pinned=%d)", preExp.RuntimeEpoch, preStatus.CurrentEpoch.Epoch, req.PinnedRuntimeEpoch)
		return res, fmt.Errorf("%w: %s exp=%d current=%d pinned=%d", ErrHandoffEpochMismatch, expID, preExp.RuntimeEpoch, preStatus.CurrentEpoch.Epoch, req.PinnedRuntimeEpoch)
	case 5:
		res.Reason = fmt.Sprintf("config digest mismatch (live=%s pinned=%s)", liveDigest, req.PinnedConfigDigest)
		return res, fmt.Errorf("%w: %s live=%s pinned=%s", ErrHandoffConfigMismatch, expID, liveDigest, req.PinnedConfigDigest)
	case 6:
		liveOwner := strings.TrimSpace(preExp.Owner)
		if preStatus.Policy != nil && strings.TrimSpace(preStatus.Policy.ManagedBy) != "" {
			liveOwner = preStatus.Policy.ManagedBy + ":" + preStatus.Policy.Creator
		}
		res.Reason = fmt.Sprintf("stale or mismatched prior owner (%q != %q)", liveOwner, req.ExpectedPriorController)
		return res, fmt.Errorf("%w: %s live_owner=%q expected=%q", ErrHandoffOwnerMismatch, expID, liveOwner, req.ExpectedPriorController)
	case 7:
		reason := "host cannot guarantee controller exclusivity; remaining observe_only"
		if qReceipt != nil && strings.TrimSpace(qReceipt.UnverifiedReason) != "" {
			reason = qReceipt.UnverifiedReason
		}
		res.Reason = reason
		return res, fmt.Errorf("%w: %s (%s)", ErrHandoffExclusivityUnavailable, expID, reason)
	default:
		res.Reason = "unknown handoff classification"
		return res, fmt.Errorf("%w: unknown classification code %d", ErrHandoffIneligible, code)
	}
}

// authorizeManagedWriteLocked evaluates Fari 5 ownership.TryAuthorizeManagedWrite
// before any mutating write (Evaluate(apply=true), ConfirmCodeFold, ConfirmFlagCleanup).
// For adopted existing studies, stale owner, lost exclusivity, stale epoch, config drift,
// or missing grant immediately block writes fail-closed.
func (r *RolloutCoordinator) authorizeManagedWriteLocked(
	ctx context.Context,
	rec ManagedRolloutRecord,
	status ExperimentStatusResponse,
	requireActiveState bool,
) (allowWrite bool, err error) {
	owned := rec.IsOwnedByTatrix()
	isHandoff := rec.AcquisitionMode == AcquisitionModeHandoff
	activeState := status.Experiment != nil && IsActiveExperimentState(status.Experiment.State)
	if !requireActiveState {
		activeState = status.Experiment != nil && (!IsTerminalExperimentState(status.Experiment.State) || status.Experiment.State == StateGraduated)
	}

	grantValid := true
	exclusivityOK := true
	epochMatch := true
	configMatch := true
	policyMatch := true

	if isHandoff {
		h := rec.Handoff
		grantValid = h != nil &&
			h.ExclusivityVerified &&
			strings.TrimSpace(h.OperatorGrantRef) != "" &&
			strings.TrimSpace(h.PriorControllerConsentRef) != "" &&
			strings.TrimSpace(h.RollbackOwner) != "" &&
			strings.TrimSpace(h.RollbackRef) != "" &&
			strings.TrimSpace(h.QuiesceReceipt.ExclusivityToken) != ""
		if grantValid {
			if r.exclusivity == nil {
				exclusivityOK = false
			} else if vErr := r.exclusivity.VerifySoleOwnership(ctx, rec.ExperimentID, ManagedByTatrix, h.QuiesceReceipt.ExclusivityToken, h.PinnedRuntimeEpoch); vErr != nil {
				exclusivityOK = false
			}
			exp := status.Experiment
			epochDriftWarn := status.Evaluation != nil && status.Evaluation.EpochDriftWarning
			if requireActiveState {
				epochMatch = exp != nil &&
					exp.RuntimeEpoch == h.PinnedRuntimeEpoch &&
					status.CurrentEpoch.Epoch == h.PinnedRuntimeEpoch &&
					!epochDriftWarn
			} else {
				epochMatch = exp != nil &&
					exp.RuntimeEpoch == h.PinnedRuntimeEpoch &&
					status.CurrentEpoch.Epoch >= h.PinnedRuntimeEpoch
			}
			configMatch = exp != nil && ConfigDigest(*exp) == h.PinnedConfigDigest
		}
	}

	code, fErr := ownership.TryAuthorizeManagedWrite(owned, isHandoff, grantValid, exclusivityOK, activeState, epochMatch, configMatch, policyMatch)
	if fErr != nil {
		return false, fErr
	}
	switch code {
	case 0:
		return true, nil
	case 1:
		return false, fmt.Errorf("%w: %s", ErrExperimentUnowned, rec.ExperimentID)
	case 2:
		return false, fmt.Errorf("%w: adopted record %s lacks valid handoff grant", ErrHandoffGrantMissing, rec.ExperimentID)
	case 3:
		if r.exclusivity == nil {
			return false, fmt.Errorf("%w: coordinator has no exclusivity boundary for adopted study %s", ErrHandoffExclusivityUnavailable, rec.ExperimentID)
		}
		return false, fmt.Errorf("%w: sole ownership verification failed for %s", ErrHandoffOwnerMismatch, rec.ExperimentID)
	case 4:
		// Non-active state (paused/stopped/graduated): block mutating apply with zero writes.
		return false, nil
	case 5:
		return false, fmt.Errorf("%w: %s runtime epoch drifted from pinned %d", ErrHandoffEpochMismatch, rec.ExperimentID, rec.Handoff.PinnedRuntimeEpoch)
	case 6:
		return false, fmt.Errorf("%w: %s live config drifted from pinned handoff digest", ErrHandoffConfigMismatch, rec.ExperimentID)
	default:
		return false, fmt.Errorf("%w: unknown write authorization code %d", ErrConfigVerificationFailed, code)
	}
}
