package tatrix

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
)

// ConfigDigest computes a deterministic SHA-256 hex digest over the immutable
// structural, assignment-hashing, and statistical configuration of spec.
// Volatile runtime fields (state, treatment_pct, timestamps, owner) and the
// graduation approval gate (checked separately via StoredConfigExpectation) are
// excluded so the same digest pins configuration before, during, and after an
// ownership handoff or authorized traffic ramp.
func ConfigDigest(spec ExperimentSpec) string {
	type canonicalConfig struct {
		ID                         string  `json:"id"`
		FlagKey                    string  `json:"flag_key"`
		Layer                      string  `json:"layer"`
		LayerMode                  string  `json:"layer_mode"`
		Salt                       string  `json:"salt"`
		BucketStart                int     `json:"bucket_start"`
		BucketEnd                  int     `json:"bucket_end"`
		PrimaryMetric              string  `json:"primary_metric"`
		RampSteps                  []int   `json:"ramp_steps,omitempty"`
		CooldownSec                int64   `json:"cooldown_sec"`
		BakeHours                  float64 `json:"bake_hours"`
		BakeMinTrials              int     `json:"bake_min_trials"`
		MinTrialsPerArm            int     `json:"min_trials_per_arm"`
		SRMAlpha                   float64 `json:"srm_alpha"`
		MSPRTAlpha                 float64 `json:"msprt_alpha"`
		MSPRTTau                   float64 `json:"msprt_tau"`
		HardAcceptDropPP           float64 `json:"hard_accept_drop_pp"`
		HardErrorSpikePP           float64 `json:"hard_error_spike_pp"`
		SoftGen1DropPP             float64 `json:"soft_gen1_drop_pp"`
		SoftCostIncreasePct        float64 `json:"soft_cost_increase_pct"`
		SoftP95DurationIncreasePct float64 `json:"soft_p95_duration_increase_pct"`
		MinWinCostSavedPct         float64 `json:"min_win_cost_saved_pct"`
		MinWinAcceptLiftPP         float64 `json:"min_win_accept_lift_pp"`
		MinWTUValidRatio           float64 `json:"min_wtu_valid_ratio"`
	}
	var ramps []int
	if len(spec.Config.RampSteps) > 0 {
		ramps = slices.Clone(spec.Config.RampSteps)
		slices.Sort(ramps)
		ramps = slices.Compact(ramps)
	}
	cc := canonicalConfig{
		ID:                         strings.TrimSpace(spec.ID),
		FlagKey:                    strings.TrimSpace(spec.FlagKey),
		Layer:                      strings.TrimSpace(spec.Layer),
		LayerMode:                  strings.TrimSpace(spec.LayerMode),
		Salt:                       strings.TrimSpace(spec.Salt),
		BucketStart:                spec.BucketStart,
		BucketEnd:                  spec.BucketEnd,
		PrimaryMetric:              strings.TrimSpace(spec.PrimaryMetric),
		RampSteps:                  ramps,
		CooldownSec:                spec.Config.CooldownSec,
		BakeHours:                  spec.Config.BakeHours,
		BakeMinTrials:              spec.Config.BakeMinTrials,
		MinTrialsPerArm:            spec.Config.MinTrialsPerArm,
		SRMAlpha:                   spec.Config.SRMAlpha,
		MSPRTAlpha:                 spec.Config.MSPRTAlpha,
		MSPRTTau:                   spec.Config.MSPRTTau,
		HardAcceptDropPP:           spec.Config.HardAcceptDropPP,
		HardErrorSpikePP:           spec.Config.HardErrorSpikePP,
		SoftGen1DropPP:             spec.Config.SoftGen1DropPP,
		SoftCostIncreasePct:        spec.Config.SoftCostIncreasePct,
		SoftP95DurationIncreasePct: spec.Config.SoftP95DurationIncreasePct,
		MinWinCostSavedPct:         spec.Config.MinWinCostSavedPct,
		MinWinAcceptLiftPP:         spec.Config.MinWinAcceptLiftPP,
		MinWTUValidRatio:           spec.Config.MinWTUValidRatio,
	}
	raw, _ := json.Marshal(cc)
	h := sha256.New()
	h.Write([]byte("ada.tatrix.config/v1\x00"))
	h.Write(raw)
	return hex.EncodeToString(h.Sum(nil))
}

// StoredConfigExpectation defines the exact Nectere experiment & management policy
// invariants verified fail-closed before activating traffic or applying evaluations.
type StoredConfigExpectation struct {
	ExperimentID                       string
	FlagKey                            string
	Layer                              string
	LayerMode                          string
	PrimaryMetric                      string
	Creator                            string
	PolicyRev                          string
	AllowedSourceKind                  string `json:"allowed_source_kind,omitempty"`
	RampSteps                          []int
	MaxTrials                          int
	MaxCostUSD                         float64
	MaxDurationSec                     int64
	BakeHours                          float64
	BakeMinTrials                      int
	MinTrialsPerArm                    int
	CooldownSec                        int64
	ExpectedState                      string
	ExpectedPct                        *int
	ExpectedRequireApprovalForGraduate *bool
	ExpectedSalt                       string
	ExpectedBucketStart                *int
	ExpectedBucketEnd                  *int
	ExpectedRuntimeEpoch               int64
	ExpectedConfigDigest               string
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
	if want.ExpectedSalt != "" && exp.Salt != want.ExpectedSalt {
		return fmt.Errorf("%w: salt=%q does not match expected %q", ErrConfigVerificationFailed, exp.Salt, want.ExpectedSalt)
	}
	if want.ExpectedBucketStart != nil && exp.BucketStart != *want.ExpectedBucketStart {
		return fmt.Errorf("%w: bucket_start=%d does not match expected %d", ErrConfigVerificationFailed, exp.BucketStart, *want.ExpectedBucketStart)
	}
	if want.ExpectedBucketEnd != nil && exp.BucketEnd != *want.ExpectedBucketEnd {
		return fmt.Errorf("%w: bucket_end=%d does not match expected %d", ErrConfigVerificationFailed, exp.BucketEnd, *want.ExpectedBucketEnd)
	}
	if want.ExpectedRuntimeEpoch > 0 && exp.RuntimeEpoch != want.ExpectedRuntimeEpoch {
		return fmt.Errorf("%w: runtime_epoch=%d does not match expected %d", ErrConfigVerificationFailed, exp.RuntimeEpoch, want.ExpectedRuntimeEpoch)
	}
	if want.ExpectedConfigDigest != "" {
		if got := ConfigDigest(*exp); got != want.ExpectedConfigDigest {
			return fmt.Errorf("%w: config_digest=%s does not match pinned %s", ErrConfigVerificationFailed, got, want.ExpectedConfigDigest)
		}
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
	// Require explicit allowed_source_kind isolation (empty defaults strictly to "product";
	// "coding" is allowed when explicitly requested; "eval", "doc", and "tatrix_self"
	// are always rejected fail-closed).
	wantSourceKind, err := normalizeAllowedSourceKind(want.AllowedSourceKind)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrConfigVerificationFailed, err)
	}
	if !IsAllowedSourceKind(pol.AllowedSourceKind, wantSourceKind) {
		return fmt.Errorf("%w: allowed_source_kind=%q must explicitly equal %q", ErrConfigVerificationFailed, pol.AllowedSourceKind, wantSourceKind)
	}
	if want.ExpectedRequireApprovalForGraduate != nil {
		if exp.Config.RequireApprovalForGraduate == nil || *exp.Config.RequireApprovalForGraduate != *want.ExpectedRequireApprovalForGraduate {
			return fmt.Errorf("%w: require_approval_for_graduate does not match expected %v for %s", ErrConfigVerificationFailed, *want.ExpectedRequireApprovalForGraduate, exp.ID)
		}
		if !*want.ExpectedRequireApprovalForGraduate && exp.State == StateAwaitingGraduationApproval {
			return fmt.Errorf("%w: Tatrix-managed experiment %s entered manual %q state", ErrConfigVerificationFailed, exp.ID, StateAwaitingGraduationApproval)
		}
	} else {
		if exp.Config.RequireApprovalForGraduate == nil || *exp.Config.RequireApprovalForGraduate {
			return fmt.Errorf("%w: require_approval_for_graduate must be explicitly false for Tatrix-managed experiment %s", ErrConfigVerificationFailed, exp.ID)
		}
		if exp.State == StateAwaitingGraduationApproval {
			return fmt.Errorf("%w: Tatrix-managed experiment %s entered manual %q state", ErrConfigVerificationFailed, exp.ID, StateAwaitingGraduationApproval)
		}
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
	exp := StoredConfigExpectation{
		ExperimentID:      rec.ExperimentID,
		FlagKey:           rec.FlagKey,
		Layer:             rec.Layer,
		LayerMode:         rec.LayerMode,
		PrimaryMetric:     rec.PrimaryMetric,
		Creator:           rec.Creator,
		PolicyRev:         rec.PolicyRev,
		AllowedSourceKind: rec.AllowedSourceKind,
		RampSteps:         slices.Clone(rec.RampSteps),
		MaxTrials:         rec.MaxTrials,
		MaxCostUSD:        rec.MaxCostUSD,
		MaxDurationSec:    rec.MaxDurationSec,
		BakeHours:         rec.BakeHours,
		BakeMinTrials:     rec.BakeMinTrials,
		MinTrialsPerArm:   rec.MinTrialsPerArm,
		CooldownSec:       rec.CooldownSec,
	}
	if rec.PreserveManualGraduationGate {
		tr := true
		exp.ExpectedRequireApprovalForGraduate = &tr
	}
	if rec.Handoff != nil && strings.TrimSpace(rec.Handoff.PinnedConfigDigest) != "" {
		exp.ExpectedConfigDigest = strings.TrimSpace(rec.Handoff.PinnedConfigDigest)
	} else if strings.TrimSpace(rec.PinnedConfigDigest) != "" {
		exp.ExpectedConfigDigest = strings.TrimSpace(rec.PinnedConfigDigest)
	}
	return exp
}

func expectationFromPendingLaunch(intent PendingLaunchIntent) StoredConfigExpectation {
	return StoredConfigExpectation{
		ExperimentID:         intent.ExperimentID,
		FlagKey:              intent.FlagKey,
		Layer:                intent.Layer,
		LayerMode:            intent.LayerMode,
		PrimaryMetric:        intent.PrimaryMetric,
		Creator:              intent.Creator,
		PolicyRev:            intent.PolicyRev,
		AllowedSourceKind:    intent.AllowedSourceKind,
		RampSteps:            slices.Clone(intent.RampSteps),
		MaxTrials:            intent.MaxTrials,
		MaxCostUSD:           intent.MaxCostUSD,
		MaxDurationSec:       intent.MaxDurationSec,
		BakeHours:            intent.BakeHours,
		BakeMinTrials:        intent.BakeMinTrials,
		MinTrialsPerArm:      intent.MinTrialsPerArm,
		CooldownSec:          intent.CooldownSec,
		ExpectedConfigDigest: intent.StagedConfigDigest,
	}
}

// VerifyLaunchIdentityMatchesRecord enforces that a repeated LaunchRequest matches
// every immutable identity field of an already-confirmed rollout record (preventing
// silent CandidatePin, digest, rollback_ref, or campaign/node mutation on retry).
func VerifyLaunchIdentityMatchesRecord(req LaunchRequest, expID, layer, layerMode, primaryMetric string, rec ManagedRolloutRecord) error {
	reqKind := firstNonEmpty(strings.ToLower(strings.TrimSpace(req.AllowedSourceKind)), SourceKindProduct)
	recKind := firstNonEmpty(strings.ToLower(strings.TrimSpace(rec.AllowedSourceKind)), SourceKindProduct)
	if reqKind != recKind {
		return fmt.Errorf("%w: allowed_source_kind %q != stored %q", ErrLaunchIdentityConflict, reqKind, recKind)
	}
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
	reqKind := firstNonEmpty(strings.ToLower(strings.TrimSpace(req.AllowedSourceKind)), SourceKindProduct)
	intentKind := firstNonEmpty(strings.ToLower(strings.TrimSpace(intent.AllowedSourceKind)), SourceKindProduct)
	if reqKind != intentKind {
		return fmt.Errorf("%w: allowed_source_kind %q != stored %q", ErrLaunchIdentityConflict, reqKind, intentKind)
	}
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
		if _, err := normalizeAllowedSourceKind(req.AllowedSourceKind); err != nil {
			return err
		}
		return nil
	}
}
