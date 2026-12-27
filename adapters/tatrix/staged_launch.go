package tatrix

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// NewLaunchRequest wraps LaunchRequest with an explicit operator launch grant
// for the separate newly-authorized staged-launch path (paused/0% + read-back).
type NewLaunchRequest struct {
	LaunchRequest
	LaunchGrantRef string
}

// StageLaunchResult summarizes a verified paused/0% staging pass before any
// authorized traffic ramp occurs.
type StageLaunchResult struct {
	ExperimentID     string `json:"experiment_id"`
	OwnershipMode    string `json:"ownership_mode"`
	LaunchGrantRef   string `json:"launch_grant_ref"`
	StagedState      string `json:"staged_state"`
	StagedPct        int    `json:"staged_pct"`
	RuntimeEpoch     int64  `json:"runtime_epoch"`
	ConfigDigest     string `json:"config_digest"`
	VerifiedReadBack bool   `json:"verified_read_back"`
	Created          bool   `json:"created"`
	Reconciled       bool   `json:"reconciled"`
}

// ActivateStagedRequest authorizes moving an already staged & read-back verified
// paused/0% experiment to its initial ramp step (default 10%).
type ActivateStagedRequest struct {
	ExperimentID         string
	LaunchGrantRef       string
	ExpectedConfigDigest string
	ExpectedRuntimeEpoch int64
	InitialPct           int
	Actor                string
	Reason               string
}

// StageNewExperiment is step 1 of the separate newly-authorized launch path.
// It requires an explicit LaunchGrantRef, stages the new experiment PAUSED at
// 0% traffic (zero exposure), reads back and verifies exact stored config via
// GET, and stops WITHOUT calling SetExperimentPct or SetExperimentState.
// Callers must invoke ActivateStagedExperiment separately to authorize ramping.
func (r *RolloutCoordinator) StageNewExperiment(ctx context.Context, req NewLaunchRequest) (StageLaunchResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	grantRef := strings.TrimSpace(req.LaunchGrantRef)
	if grantRef == "" {
		return StageLaunchResult{}, fmt.Errorf("%w: launch_grant_ref is required", ErrLaunchGrantMissing)
	}
	if err := validateLaunchRequest(req.LaunchRequest); err != nil {
		return StageLaunchResult{}, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	expID := strings.TrimSpace(req.ExperimentID)
	if expID == "" {
		expID = ExperimentKey(req.Campaign, req.NodeID, req.HypothesisVersion, req.CandidateDigest, req.BaselineDigest)
	}
	if IsQuarantinedExperiment(expID) {
		return StageLaunchResult{}, fmt.Errorf("%w: %s is quarantined", ErrHandoffIneligible, expID)
	}
	layer := firstNonEmpty(req.Layer, defaultRolloutLayer)
	layerMode := firstNonEmpty(req.LayerMode, defaultRolloutLayerMode)
	primaryMetric := firstNonEmpty(req.PrimaryMetric, defaultRolloutPrimaryMetric)
	rampSteps := effectiveRampSteps(req.RampSteps)

	localRec, hasLocal, err := r.ledger.Get(expID)
	if err != nil {
		return StageLaunchResult{}, err
	}
	if hasLocal && localRec.IsAdoptedByHandoff() {
		return StageLaunchResult{}, fmt.Errorf("%w: %s is managed via existing-study handoff; cannot stage as new launch", ErrLaunchIdentityConflict, expID)
	}
	if hasLocal && localRec.IsLaunchedByTatrix() {
		return StageLaunchResult{}, fmt.Errorf("%w: %s is already launched and registered", ErrLaunchIdentityConflict, expID)
	}
	if _, hasPendingHandoff, err := r.ledger.GetPendingHandoff(expID); err != nil {
		return StageLaunchResult{}, err
	} else if hasPendingHandoff {
		return StageLaunchResult{}, fmt.Errorf("%w: %s has an open pending handoff", ErrHandoffPendingActionsUnreconciled, expID)
	}

	pendingIntent, hasPending, err := r.ledger.GetPendingLaunch(expID)
	if err != nil {
		return StageLaunchResult{}, err
	}
	if hasPending {
		if err := VerifyLaunchIdentityMatchesPending(req.LaunchRequest, expID, layer, layerMode, primaryMetric, pendingIntent); err != nil {
			return StageLaunchResult{}, err
		}
		if pendingIntent.LaunchGrantRef != "" && pendingIntent.LaunchGrantRef != grantRef {
			return StageLaunchResult{}, fmt.Errorf("%w: launch_grant_ref %q != stored %q", ErrLaunchGrantMissing, grantRef, pendingIntent.LaunchGrantRef)
		}
	}

	zeroPct := 0
	stagedExpect := StoredConfigExpectation{
		ExperimentID:    expID,
		FlagKey:         strings.TrimSpace(req.FlagKey),
		Layer:           layer,
		LayerMode:       layerMode,
		PrimaryMetric:   primaryMetric,
		Creator:         strings.TrimSpace(req.Creator),
		PolicyRev:       strings.TrimSpace(req.PolicyRev),
		RampSteps:       rampSteps,
		MaxTrials:       req.MaxTrials,
		MaxCostUSD:      req.MaxCostUSD,
		MaxDurationSec:  req.MaxDurationSec,
		BakeHours:       req.BakeHours,
		BakeMinTrials:   req.BakeMinTrials,
		MinTrialsPerArm: req.MinTrialsPerArm,
		CooldownSec:     req.CooldownSec,
		ExpectedState:   StatePaused,
		ExpectedPct:     &zeroPct,
	}

	var (
		created    bool
		reconciled bool
		staged     ExperimentStatusResponse
	)
	existing, getErr := r.client.GetExperiment(ctx, expID)
	if getErr == nil {
		// Never claim an existing remote study through the new-launch path!
		if !hasPending {
			return StageLaunchResult{}, fmt.Errorf("%w: remote experiment %s exists without matching pending launch intent (use explicit handoff for existing studies)", ErrExperimentUnowned, expID)
		}
		if existing.Experiment != nil && (existing.Experiment.State == StateRolledBack || existing.Experiment.State == StateKilled) {
			_ = r.ledger.ClearPendingLaunch(expID)
			return StageLaunchResult{}, fmt.Errorf("%w: %s is %s", ErrExperimentTerminated, expID, existing.Experiment.State)
		}
		if err := VerifyStoredConfig(existing, stagedExpect); err != nil {
			return StageLaunchResult{}, err
		}
		staged = existing
		reconciled = true
	} else {
		if !IsNotFound(getErr) {
			return StageLaunchResult{}, fmt.Errorf("tatrix-adapter: pre-stage reconciliation GET %s failed: %w", expID, getErr)
		}
		intent := PendingLaunchIntent{
			ExperimentID:      expID,
			Campaign:          strings.TrimSpace(req.Campaign),
			NodeID:            strings.TrimSpace(req.NodeID),
			FlagKey:           strings.TrimSpace(req.FlagKey),
			Layer:             layer,
			LayerMode:         layerMode,
			PrimaryMetric:     primaryMetric,
			HypothesisVersion: max(req.HypothesisVersion, 1),
			CandidateDigest:   strings.TrimSpace(req.CandidateDigest),
			BaselineDigest:    strings.TrimSpace(req.BaselineDigest),
			CandidatePin:      strings.TrimSpace(req.CandidatePin),
			RollbackRef:       strings.TrimSpace(req.RollbackRef),
			Creator:           strings.TrimSpace(req.Creator),
			PolicyRev:         strings.TrimSpace(req.PolicyRev),
			LaunchGrantRef:    grantRef,
			RampSteps:         slices.Clone(rampSteps),
			MaxTrials:         req.MaxTrials,
			MaxCostUSD:        req.MaxCostUSD,
			MaxDurationSec:    req.MaxDurationSec,
			BakeHours:         req.BakeHours,
			BakeMinTrials:     req.BakeMinTrials,
			MinTrialsPerArm:   req.MinTrialsPerArm,
			CooldownSec:       req.CooldownSec,
			CreatedAt:         r.nowFn(),
		}
		if !hasPending {
			if err := r.ledger.PutPendingLaunch(intent); err != nil {
				return StageLaunchResult{}, err
			}
			pendingIntent = intent
		}

		reqApproval := false
		cfg := &ExperimentConfig{
			RequireApprovalForGraduate: &reqApproval,
			RampSteps:                  slices.Clone(rampSteps),
			CooldownSec:                req.CooldownSec,
			BakeHours:                  req.BakeHours,
			BakeMinTrials:              req.BakeMinTrials,
			MinTrialsPerArm:            req.MinTrialsPerArm,
		}
		if _, err := r.client.UpsertExperiment(ctx, ExperimentUpsertRequest{
			ExperimentID:      expID,
			FlagKey:           strings.TrimSpace(req.FlagKey),
			Layer:             layer,
			LayerMode:         layerMode,
			State:             StatePaused,
			Description:       strings.TrimSpace(req.Description),
			Owner:             strings.TrimSpace(req.Creator),
			PrimaryMetric:     primaryMetric,
			ManagedBy:         ManagedByTatrix,
			Creator:           strings.TrimSpace(req.Creator),
			PolicyRev:         strings.TrimSpace(req.PolicyRev),
			AllowedSourceKind: SourceKindProduct,
			Config:            cfg,
			MaxTrials:         req.MaxTrials,
			MaxCostUSD:        req.MaxCostUSD,
			MaxDurationSec:    req.MaxDurationSec,
			TreatmentPct:      0,
		}); err != nil {
			var ae *APIError
			if errors.As(err, &ae) && ae.StatusCode >= 400 && ae.StatusCode < 500 {
				_ = r.ledger.ClearPendingLaunch(expID)
			}
			return StageLaunchResult{}, fmt.Errorf("tatrix-adapter: stage experiment %s at 0%% paused: %w", expID, err)
		}
		created = true

		// Read back staged paused/0% config BEFORE returning staged verification.
		staged, err = r.client.GetExperiment(ctx, expID)
		if err != nil {
			return StageLaunchResult{}, fmt.Errorf("tatrix-adapter: staged read-back GET %s failed (no traffic activated): %w", expID, err)
		}
		if err := VerifyStoredConfig(staged, stagedExpect); err != nil {
			_ = r.ledger.ClearPendingLaunch(expID)
			if staged.Experiment != nil && (staged.Experiment.TreatmentPct != 0 || staged.Experiment.State != StatePaused) {
				haltErr := r.emergencyHaltLocked(ctx, expID, "staged_config_verification_failed")
				return StageLaunchResult{}, errors.Join(err, haltErr)
			}
			return StageLaunchResult{}, err
		}
	}

	cfgDigest := ConfigDigest(*staged.Experiment)
	now := r.nowFn()
	pendingIntent.LaunchGrantRef = grantRef
	pendingIntent.StagedVerified = true
	pendingIntent.StagedConfigDigest = cfgDigest
	pendingIntent.StagedRuntimeEpoch = staged.Experiment.RuntimeEpoch
	pendingIntent.StagedVerifiedAt = now
	pendingIntent.RampSteps = slices.Clone(rampSteps)
	pendingIntent.MaxTrials = req.MaxTrials
	pendingIntent.MaxCostUSD = req.MaxCostUSD
	pendingIntent.MaxDurationSec = req.MaxDurationSec
	pendingIntent.BakeHours = req.BakeHours
	pendingIntent.BakeMinTrials = req.BakeMinTrials
	pendingIntent.MinTrialsPerArm = req.MinTrialsPerArm
	pendingIntent.CooldownSec = req.CooldownSec
	if err := r.ledger.PutPendingLaunch(pendingIntent); err != nil {
		return StageLaunchResult{}, err
	}

	return StageLaunchResult{
		ExperimentID:     expID,
		OwnershipMode:    OwnershipModeNewStagedLaunch,
		LaunchGrantRef:   grantRef,
		StagedState:      staged.Experiment.State,
		StagedPct:        staged.Experiment.TreatmentPct,
		RuntimeEpoch:     staged.Experiment.RuntimeEpoch,
		ConfigDigest:     cfgDigest,
		VerifiedReadBack: true,
		Created:          created,
		Reconciled:       reconciled,
	}, nil
}

// ActivateStagedExperiment is step 2 of the separate newly-authorized launch
// path. It activates an experiment ONLY AFTER StageNewExperiment succeeded and
// read-back verified paused/0%, with matching explicit LaunchGrantRef, config
// digest, and runtime epoch.
func (r *RolloutCoordinator) ActivateStagedExperiment(ctx context.Context, req ActivateStagedRequest) (LaunchResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	expID := strings.TrimSpace(req.ExperimentID)
	if expID == "" {
		return LaunchResult{}, errors.New("tatrix-adapter: experiment_id is required")
	}
	grantRef := strings.TrimSpace(req.LaunchGrantRef)
	if grantRef == "" {
		return LaunchResult{}, fmt.Errorf("%w: launch_grant_ref is required for activation", ErrLaunchGrantMissing)
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	intent, hasPending, err := r.ledger.GetPendingLaunch(expID)
	if err != nil {
		return LaunchResult{}, err
	}
	if !hasPending || !intent.StagedVerified {
		return LaunchResult{}, fmt.Errorf("%w: %s must complete paused/0%% StageNewExperiment read-back before activation", ErrStagePrerequisiteMissing, expID)
	}
	if strings.TrimSpace(intent.LaunchGrantRef) == "" || intent.LaunchGrantRef != grantRef {
		return LaunchResult{}, fmt.Errorf("%w: launch_grant_ref %q does not match staged grant", ErrLaunchGrantMissing, grantRef)
	}
	if req.ExpectedConfigDigest != "" && intent.StagedConfigDigest != "" && strings.TrimSpace(req.ExpectedConfigDigest) != intent.StagedConfigDigest {
		return LaunchResult{}, fmt.Errorf("%w: expected config digest %s != staged %s", ErrConfigVerificationFailed, req.ExpectedConfigDigest, intent.StagedConfigDigest)
	}

	initialPct := req.InitialPct
	if initialPct == 0 {
		initialPct = defaultInitialPct
	}
	rampSteps := effectiveRampSteps(intent.RampSteps)
	if initialPct <= 0 || initialPct > 100 || !slices.Contains(rampSteps, initialPct) {
		return LaunchResult{}, fmt.Errorf("%w: initial_pct=%d is not in authorized ramp_steps %v", ErrConfigVerificationFailed, initialPct, rampSteps)
	}

	// Re-read live state BEFORE activating any traffic.
	current, err := r.client.GetExperiment(ctx, expID)
	if err != nil {
		return LaunchResult{}, fmt.Errorf("tatrix-adapter: pre-activation read-back GET %s: %w", expID, err)
	}
	if current.Experiment == nil {
		return LaunchResult{}, fmt.Errorf("%w: missing experiment %s on pre-activation read-back", ErrConfigVerificationFailed, expID)
	}
	if current.Experiment.State == StateKilled || current.Experiment.State == StateRolledBack {
		_ = r.ledger.ClearPendingLaunch(expID)
		return LaunchResult{}, fmt.Errorf("%w: %s is %s", ErrExperimentTerminated, expID, current.Experiment.State)
	}
	wantEpoch := req.ExpectedRuntimeEpoch
	if wantEpoch == 0 {
		wantEpoch = intent.StagedRuntimeEpoch
	}
	if wantEpoch > 0 && (current.Experiment.RuntimeEpoch != wantEpoch || (current.CurrentEpoch.Epoch > 0 && current.CurrentEpoch.Epoch != wantEpoch)) {
		return LaunchResult{}, fmt.Errorf("%w: %s epoch exp=%d current=%d, want %d", ErrHandoffEpochMismatch, expID, current.Experiment.RuntimeEpoch, current.CurrentEpoch.Epoch, wantEpoch)
	}

	zeroPct := 0
	preExpect := expectationFromPendingLaunch(intent)
	preExpect.ExpectedState = StatePaused
	preExpect.ExpectedPct = &zeroPct
	if err := VerifyStoredConfig(current, preExpect); err != nil {
		return LaunchResult{}, err
	}

	actor := firstNonEmpty(req.Actor, intent.Creator, defaultRolloutActor)
	reason := firstNonEmpty(req.Reason, "tatrix_authorized_staged_activate")
	pct := initialPct
	if _, err := r.client.SetExperimentPct(ctx, expID, SetPctRequest{
		TreatmentPct: &pct,
		Actor:        actor,
		Reason:       reason + "_pct",
	}); err != nil {
		return LaunchResult{}, fmt.Errorf("tatrix-adapter: set %d%% on verified staged experiment %s: %w", initialPct, expID, err)
	}
	if _, err := r.client.SetExperimentState(ctx, expID, SetStateRequest{
		State:  StateRunning,
		Actor:  actor,
		Reason: reason,
	}); err != nil {
		return LaunchResult{}, fmt.Errorf("tatrix-adapter: activate verified staged experiment %s: %w", expID, err)
	}

	activated, err := r.client.GetExperiment(ctx, expID)
	if err != nil {
		return LaunchResult{}, fmt.Errorf("tatrix-adapter: post-activation read-back GET %s: %w", expID, err)
	}
	activeExpect := expectationFromPendingLaunch(intent)
	activeExpect.ExpectedState = StateRunning
	activeExpect.ExpectedPct = &pct
	if err := VerifyStoredConfig(activated, activeExpect); err != nil {
		_ = r.ledger.ClearPendingLaunch(expID)
		haltErr := r.emergencyHaltLocked(ctx, expID, "post_activation_config_verification_failed")
		return LaunchResult{}, errors.Join(err, haltErr)
	}

	now := r.nowFn()
	rec := ManagedRolloutRecord{
		ExperimentID:       expID,
		Campaign:           intent.Campaign,
		NodeID:             intent.NodeID,
		FlagKey:            intent.FlagKey,
		Layer:              intent.Layer,
		LayerMode:          intent.LayerMode,
		PrimaryMetric:      intent.PrimaryMetric,
		OwnershipMode:      OwnershipModeManagedTatrix,
		AcquisitionMode:    AcquisitionModeLaunch,
		LaunchGrantRef:     grantRef,
		PinnedConfigDigest: intent.StagedConfigDigest,
		HypothesisVersion:  max(intent.HypothesisVersion, 1),
		CandidateDigest:    intent.CandidateDigest,
		BaselineDigest:     intent.BaselineDigest,
		CandidatePin:       intent.CandidatePin,
		RollbackRef:        intent.RollbackRef,
		Creator:            intent.Creator,
		PolicyRev:          intent.PolicyRev,
		RampSteps:          slices.Clone(rampSteps),
		MaxTrials:          intent.MaxTrials,
		MaxCostUSD:         intent.MaxCostUSD,
		MaxDurationSec:     intent.MaxDurationSec,
		BakeHours:          intent.BakeHours,
		BakeMinTrials:      intent.BakeMinTrials,
		MinTrialsPerArm:    intent.MinTrialsPerArm,
		CooldownSec:        intent.CooldownSec,
		CurrentState:       activated.Experiment.State,
		CurrentPct:         activated.Experiment.TreatmentPct,
		RuntimeEpoch:       max(activated.CurrentEpoch.Epoch, activated.Experiment.RuntimeEpoch),
		Receipts: map[string]StageConfirmation{
			StageRegistration: {
				Stage:        StageRegistration,
				Status:       "confirmed",
				Actor:        actor,
				Reference:    grantRef,
				Notes:        fmt.Sprintf("staged paused at 0%%, read-back verified, then activated to %d%% under grant %s", initialPct, grantRef),
				TreatmentPct: activated.Experiment.TreatmentPct,
				RuntimeEpoch: max(activated.CurrentEpoch.Epoch, activated.Experiment.RuntimeEpoch),
				ConfirmedAt:  now,
			},
		},
		UpdatedAt: now,
	}
	if err := r.ledger.CommitLaunch(rec); err != nil {
		return LaunchResult{}, err
	}
	return LaunchResult{
		Record:     rec,
		Created:    false,
		Reconciled: true,
	}, nil
}
