package tatrix

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
)

// StoredConfigExpectation defines the exact Nectere experiment & management policy
// invariants verified fail-closed before activating traffic or applying evaluations.
type StoredConfigExpectation struct {
	ExperimentID    string
	FlagKey         string
	Layer           string
	LayerMode       string
	PrimaryMetric   string
	Creator         string
	PolicyRev       string
	RampSteps       []int
	MaxTrials       int
	MaxCostUSD      float64
	MaxDurationSec  int64
	BakeHours       float64
	BakeMinTrials   int
	MinTrialsPerArm int
	CooldownSec     int64
	ExpectedState   string
	ExpectedPct     *int
}

// VerifyStoredConfig enforces that Nectere's persisted experiment and policy
// match every exact Tatrix standing-authorization and rollout invariant before
// any traffic moves, evaluations apply, or receipts are confirmed.
func VerifyStoredConfig(status ExperimentStatusResponse, want StoredConfigExpectation) error {
	if status.Experiment == nil {
		return fmt.Errorf("%w: missing experiment in Nectere response", ErrConfigVerificationFailed)
	}
	exp := status.Experiment
	if want.ExperimentID != "" && exp.ID != want.ExperimentID {
		return fmt.Errorf("%w: experiment_id=%q does not match expected %q", ErrConfigVerificationFailed, exp.ID, want.ExperimentID)
	}
	if want.FlagKey != "" && exp.FlagKey != want.FlagKey {
		return fmt.Errorf("%w: flag_key=%q does not match expected %q", ErrConfigVerificationFailed, exp.FlagKey, want.FlagKey)
	}
	if want.Layer != "" && exp.Layer != want.Layer {
		return fmt.Errorf("%w: layer=%q does not match expected %q", ErrConfigVerificationFailed, exp.Layer, want.Layer)
	}
	if want.LayerMode != "" && exp.LayerMode != want.LayerMode {
		return fmt.Errorf("%w: layer_mode=%q does not match expected %q", ErrConfigVerificationFailed, exp.LayerMode, want.LayerMode)
	}
	if want.PrimaryMetric != "" && exp.PrimaryMetric != want.PrimaryMetric {
		return fmt.Errorf("%w: primary_metric=%q does not match expected %q", ErrConfigVerificationFailed, exp.PrimaryMetric, want.PrimaryMetric)
	}
	if status.Policy == nil {
		return fmt.Errorf("%w: missing management policy for %s", ErrConfigVerificationFailed, exp.ID)
	}
	pol := status.Policy
	if !strings.EqualFold(strings.TrimSpace(pol.ManagedBy), ManagedByTatrix) {
		return fmt.Errorf("%w: managed_by=%q, want %q", ErrConfigVerificationFailed, pol.ManagedBy, ManagedByTatrix)
	}
	creator := strings.TrimSpace(pol.Creator)
	if creator == "" {
		return fmt.Errorf("%w: missing audit creator on policy for %s", ErrConfigVerificationFailed, exp.ID)
	}
	if want.Creator != "" && creator != want.Creator {
		return fmt.Errorf("%w: creator=%q does not match expected %q", ErrConfigVerificationFailed, creator, want.Creator)
	}
	policyRev := strings.TrimSpace(pol.PolicyRev)
	if policyRev == "" {
		return fmt.Errorf("%w: missing audit policy_rev on policy for %s", ErrConfigVerificationFailed, exp.ID)
	}
	if want.PolicyRev != "" && policyRev != want.PolicyRev {
		return fmt.Errorf("%w: policy_rev=%q does not match expected %q", ErrConfigVerificationFailed, policyRev, want.PolicyRev)
	}
	// Require explicit product source_kind isolation (never allow empty or non-product).
	if !strings.EqualFold(strings.TrimSpace(pol.AllowedSourceKind), SourceKindProduct) {
		return fmt.Errorf("%w: allowed_source_kind=%q must explicitly equal %q", ErrConfigVerificationFailed, pol.AllowedSourceKind, SourceKindProduct)
	}
	if exp.Config.RequireApprovalForGraduate == nil || *exp.Config.RequireApprovalForGraduate {
		return fmt.Errorf("%w: require_approval_for_graduate must be explicitly false for Tatrix-managed experiment %s", ErrConfigVerificationFailed, exp.ID)
	}
	if exp.State == StateAwaitingGraduationApproval {
		return fmt.Errorf("%w: Tatrix-managed experiment %s entered manual %q state", ErrConfigVerificationFailed, exp.ID, StateAwaitingGraduationApproval)
	}
	if len(want.RampSteps) > 0 && !slices.Equal(exp.Config.RampSteps, want.RampSteps) {
		return fmt.Errorf("%w: ramp_steps=%v does not match expected %v", ErrConfigVerificationFailed, exp.Config.RampSteps, want.RampSteps)
	}
	if want.MaxTrials > 0 && pol.MaxTrials != want.MaxTrials {
		return fmt.Errorf("%w: max_trials=%d does not match expected %d", ErrConfigVerificationFailed, pol.MaxTrials, want.MaxTrials)
	}
	if want.MaxCostUSD > 0 && math.Abs(pol.MaxCostUSD-want.MaxCostUSD) > 1e-9 {
		return fmt.Errorf("%w: max_cost_usd=%g does not match expected %g", ErrConfigVerificationFailed, pol.MaxCostUSD, want.MaxCostUSD)
	}
	if want.MaxDurationSec > 0 && pol.MaxDurationSec != want.MaxDurationSec {
		return fmt.Errorf("%w: max_duration_sec=%d does not match expected %d", ErrConfigVerificationFailed, pol.MaxDurationSec, want.MaxDurationSec)
	}
	if want.BakeHours > 0 && math.Abs(exp.Config.BakeHours-want.BakeHours) > 1e-9 {
		return fmt.Errorf("%w: bake_hours=%g does not match expected %g", ErrConfigVerificationFailed, exp.Config.BakeHours, want.BakeHours)
	}
	if want.BakeMinTrials > 0 && exp.Config.BakeMinTrials != want.BakeMinTrials {
		return fmt.Errorf("%w: bake_min_trials=%d does not match expected %d", ErrConfigVerificationFailed, exp.Config.BakeMinTrials, want.BakeMinTrials)
	}
	if want.MinTrialsPerArm > 0 && exp.Config.MinTrialsPerArm != want.MinTrialsPerArm {
		return fmt.Errorf("%w: min_trials_per_arm=%d does not match expected %d", ErrConfigVerificationFailed, exp.Config.MinTrialsPerArm, want.MinTrialsPerArm)
	}
	if want.CooldownSec > 0 && exp.Config.CooldownSec != want.CooldownSec {
		return fmt.Errorf("%w: cooldown_sec=%d does not match expected %d", ErrConfigVerificationFailed, exp.Config.CooldownSec, want.CooldownSec)
	}
	if want.ExpectedState != "" && exp.State != want.ExpectedState {
		return fmt.Errorf("%w: state=%q does not match expected %q", ErrConfigVerificationFailed, exp.State, want.ExpectedState)
	}
	if want.ExpectedPct != nil && exp.TreatmentPct != *want.ExpectedPct {
		return fmt.Errorf("%w: treatment_pct=%d does not match expected %d", ErrConfigVerificationFailed, exp.TreatmentPct, *want.ExpectedPct)
	}
	return nil
}

func expectationFromRecord(rec ManagedRolloutRecord) StoredConfigExpectation {
	return StoredConfigExpectation{
		ExperimentID:    rec.ExperimentID,
		FlagKey:         rec.FlagKey,
		Layer:           rec.Layer,
		LayerMode:       rec.LayerMode,
		PrimaryMetric:   rec.PrimaryMetric,
		Creator:         rec.Creator,
		PolicyRev:       rec.PolicyRev,
		RampSteps:       slices.Clone(rec.RampSteps),
		MaxTrials:       rec.MaxTrials,
		MaxCostUSD:      rec.MaxCostUSD,
		MaxDurationSec:  rec.MaxDurationSec,
		BakeHours:       rec.BakeHours,
		BakeMinTrials:   rec.BakeMinTrials,
		MinTrialsPerArm: rec.MinTrialsPerArm,
		CooldownSec:     rec.CooldownSec,
	}
}

// VerifyLaunchIdentityMatchesRecord enforces that a repeated LaunchRequest matches
// every immutable identity field of an already-confirmed rollout record (preventing
// silent CandidatePin, digest, rollback_ref, or campaign/node mutation on retry).
func VerifyLaunchIdentityMatchesRecord(req LaunchRequest, expID, layer, layerMode, primaryMetric string, rec ManagedRolloutRecord) error {
	return compareImmutableLaunchIdentity(
		expID,
		strings.TrimSpace(req.Campaign),
		strings.TrimSpace(req.NodeID),
		strings.TrimSpace(req.FlagKey),
		layer,
		layerMode,
		primaryMetric,
		max(req.HypothesisVersion, 1),
		strings.TrimSpace(req.CandidateDigest),
		strings.TrimSpace(req.BaselineDigest),
		strings.TrimSpace(req.CandidatePin),
		strings.TrimSpace(req.RollbackRef),
		strings.TrimSpace(req.Creator),
		strings.TrimSpace(req.PolicyRev),
		rec.ExperimentID,
		rec.Campaign,
		rec.NodeID,
		rec.FlagKey,
		rec.Layer,
		rec.LayerMode,
		rec.PrimaryMetric,
		max(rec.HypothesisVersion, 1),
		rec.CandidateDigest,
		rec.BaselineDigest,
		rec.CandidatePin,
		rec.RollbackRef,
		rec.Creator,
		rec.PolicyRev,
	)
}

// VerifyLaunchIdentityMatchesPending enforces that a retried LaunchRequest matches
// every immutable identity field recorded in its durable PendingLaunchIntent.
func VerifyLaunchIdentityMatchesPending(req LaunchRequest, expID, layer, layerMode, primaryMetric string, intent PendingLaunchIntent) error {
	return compareImmutableLaunchIdentity(
		expID,
		strings.TrimSpace(req.Campaign),
		strings.TrimSpace(req.NodeID),
		strings.TrimSpace(req.FlagKey),
		layer,
		layerMode,
		primaryMetric,
		max(req.HypothesisVersion, 1),
		strings.TrimSpace(req.CandidateDigest),
		strings.TrimSpace(req.BaselineDigest),
		strings.TrimSpace(req.CandidatePin),
		strings.TrimSpace(req.RollbackRef),
		strings.TrimSpace(req.Creator),
		strings.TrimSpace(req.PolicyRev),
		intent.ExperimentID,
		intent.Campaign,
		intent.NodeID,
		intent.FlagKey,
		intent.Layer,
		intent.LayerMode,
		intent.PrimaryMetric,
		max(intent.HypothesisVersion, 1),
		intent.CandidateDigest,
		intent.BaselineDigest,
		intent.CandidatePin,
		intent.RollbackRef,
		intent.Creator,
		intent.PolicyRev,
	)
}

func compareImmutableLaunchIdentity(
	reqExpID, reqCampaign, reqNode, reqFlag, reqLayer, reqLayerMode, reqMetric string,
	reqHypVer int,
	reqCandDigest, reqBaseDigest, reqPin, reqRollback, reqCreator, reqPolicyRev string,
	storedExpID, storedCampaign, storedNode, storedFlag, storedLayer, storedLayerMode, storedMetric string,
	storedHypVer int,
	storedCandDigest, storedBaseDigest, storedPin, storedRollback, storedCreator, storedPolicyRev string,
) error {
	switch {
	case storedExpID != reqExpID:
		return fmt.Errorf("%w: experiment_id %q != stored %q", ErrLaunchIdentityConflict, reqExpID, storedExpID)
	case storedCampaign != reqCampaign:
		return fmt.Errorf("%w: campaign %q != stored %q", ErrLaunchIdentityConflict, reqCampaign, storedCampaign)
	case storedNode != reqNode:
		return fmt.Errorf("%w: node_id %q != stored %q", ErrLaunchIdentityConflict, reqNode, storedNode)
	case storedFlag != reqFlag:
		return fmt.Errorf("%w: flag_key %q != stored %q", ErrLaunchIdentityConflict, reqFlag, storedFlag)
	case storedLayer != reqLayer:
		return fmt.Errorf("%w: layer %q != stored %q", ErrLaunchIdentityConflict, reqLayer, storedLayer)
	case storedLayerMode != reqLayerMode:
		return fmt.Errorf("%w: layer_mode %q != stored %q", ErrLaunchIdentityConflict, reqLayerMode, storedLayerMode)
	case storedMetric != reqMetric:
		return fmt.Errorf("%w: primary_metric %q != stored %q", ErrLaunchIdentityConflict, reqMetric, storedMetric)
	case storedHypVer != reqHypVer:
		return fmt.Errorf("%w: hypothesis_version %d != stored %d", ErrLaunchIdentityConflict, reqHypVer, storedHypVer)
	case storedCandDigest != reqCandDigest:
		return fmt.Errorf("%w: candidate_digest %q != stored %q", ErrLaunchIdentityConflict, reqCandDigest, storedCandDigest)
	case storedBaseDigest != reqBaseDigest:
		return fmt.Errorf("%w: baseline_digest %q != stored %q", ErrLaunchIdentityConflict, reqBaseDigest, storedBaseDigest)
	case storedPin != reqPin:
		return fmt.Errorf("%w: candidate_pin %q != stored %q", ErrLaunchIdentityConflict, reqPin, storedPin)
	case storedRollback != reqRollback:
		return fmt.Errorf("%w: rollback_ref %q != stored %q", ErrLaunchIdentityConflict, reqRollback, storedRollback)
	case storedCreator != reqCreator:
		return fmt.Errorf("%w: creator %q != stored %q", ErrLaunchIdentityConflict, reqCreator, storedCreator)
	case storedPolicyRev != reqPolicyRev:
		return fmt.Errorf("%w: policy_rev %q != stored %q", ErrLaunchIdentityConflict, reqPolicyRev, storedPolicyRev)
	default:
		return nil
	}
}

func effectiveRampSteps(raw []int) []int {
	if len(raw) == 0 {
		return slices.Clone(defaultRampSteps)
	}
	out := slices.Clone(raw)
	slices.Sort(out)
	return slices.Compact(out)
}

func validateLaunchRequest(req LaunchRequest) error {
	switch {
	case strings.TrimSpace(req.Campaign) == "":
		return errors.New("tatrix-adapter: launch requires non-empty campaign")
	case strings.TrimSpace(req.NodeID) == "":
		return errors.New("tatrix-adapter: launch requires non-empty node_id")
	case strings.TrimSpace(req.FlagKey) == "":
		return errors.New("tatrix-adapter: launch requires non-empty flag_key")
	case strings.TrimSpace(req.CandidateDigest) == "":
		return errors.New("tatrix-adapter: launch requires non-empty candidate_digest")
	case strings.TrimSpace(req.BaselineDigest) == "":
		return errors.New("tatrix-adapter: launch requires non-empty baseline_digest")
	case strings.TrimSpace(req.Creator) == "":
		return errors.New("tatrix-adapter: launch requires non-empty audit creator")
	case strings.TrimSpace(req.PolicyRev) == "":
		return errors.New("tatrix-adapter: launch requires non-empty audit policy_rev")
	case strings.TrimSpace(req.RollbackRef) == "":
		return errors.New("tatrix-adapter: launch requires non-empty rollback_ref")
	case !req.ControlDefaultOff:
		return errors.New("tatrix-adapter: candidate flag must default off before traffic moves")
	case !req.SmokeTested:
		return errors.New("tatrix-adapter: candidate must pass control-path smoke test before launch")
	default:
		return nil
	}
}
