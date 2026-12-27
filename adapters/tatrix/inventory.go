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

const (
	// Coverage classifications aligned with T01 experiment inventory contract.
	CoverageObserved              = "observed"
	CoverageManageableWithHandoff = "manageable_with_verified_ownership"
	CoverageManaged               = "managed"
	CoverageUnsupported           = "unsupported"
	CoverageUnknown               = "unknown"
)

// IsQuarantinedExperiment reports whether experimentID is permanently
// quarantined from autonomous launch or ownership takeover.
func IsQuarantinedExperiment(experimentID string) bool {
	switch strings.ToLower(strings.TrimSpace(experimentID)) {
	case "exp-3p-verifier-tiering", "exp-3p-pace-envelope", "exp-gemini-call-balance":
		return true
	default:
		return false
	}
}

// IsActiveExperimentState reports whether state represents an active running or
// baking experiment eligible for managed evaluation or explicit handoff.
func IsActiveExperimentState(state string) bool {
	s := strings.ToLower(strings.TrimSpace(state))
	return s == StateRunning || s == StateBaking
}

// IsTerminalExperimentState reports whether state is a terminal stopped state.
func IsTerminalExperimentState(state string) bool {
	s := strings.ToLower(strings.TrimSpace(state))
	return s == StateKilled || s == StateRolledBack || s == StateGraduated
}

func isMutatingEvalAction(action string) bool {
	switch strings.ToLower(strings.TrimSpace(action)) {
	case "ramp_up", "ramp", "ramp_down", "start_bake", "bake", "graduate", "kill", "roll_back", "rollback", "expire":
		return true
	default:
		return false
	}
}

func decodeShadowCode(code uint8, state string) (decision, reason string) {
	switch code {
	case 0:
		return "blocked", "Inconsistent status, epoch drift, or open telemetry gaps block shadow advancement."
	case 1:
		return "retire", "Nectere reported harm, a guardrail breach, or a kill recommendation."
	case 2:
		return "stopped", fmt.Sprintf("Experiment is in non-active state %q; read-only shadow only.", state)
	case 3:
		return OwnershipModeObserveOnly, "Existing unowned Nectere study observed read-only; explicit verified handoff required before managed writes."
	case 4:
		return "shadow_recommend_advance", "Shadow dry-run recommends a transition; zero traffic mutated."
	case 5:
		return "hold", "Shadow dry-run recommends holding current traffic."
	default:
		return "blocked", "Unknown shadow classification."
	}
}

// InventoryEntry summarizes one Nectere experiment from a strictly read-only
// inventory pass combining live registry state, optional Fari schedule metadata,
// and local Tatrix rollout ledger state.
type InventoryEntry struct {
	ExperimentID       string `json:"experiment_id"`
	FlagKey            string `json:"flag_key"`
	Layer              string `json:"layer"`
	LayerMode          string `json:"layer_mode"`
	PrimaryMetric      string `json:"primary_metric"`
	State              string `json:"state"`
	TreatmentPct       int    `json:"treatment_pct"`
	BucketStart        int    `json:"bucket_start"`
	BucketEnd          int    `json:"bucket_end"`
	RuntimeEpoch       int64  `json:"runtime_epoch"`
	CurrentEpoch       int64  `json:"current_epoch"`
	EpochDrift         bool   `json:"epoch_drift"`
	RemoteOwner        string `json:"remote_owner,omitempty"`
	RemoteManagedBy    string `json:"remote_managed_by,omitempty"`
	ScheduleManaged    bool   `json:"schedule_managed"`
	ScheduleState      string `json:"schedule_state,omitempty"`
	SchedulePct        int    `json:"schedule_pct,omitempty"`
	LocalOwnershipMode string `json:"local_ownership_mode"`
	LocalOwned         bool   `json:"local_owned"`
	AcquisitionMode    string `json:"acquisition_mode,omitempty"`
	Quarantined        bool   `json:"quarantined"`
	EligibleForHandoff bool   `json:"eligible_for_handoff"`
	IneligibleReason   string `json:"ineligible_reason,omitempty"`
	Coverage           string `json:"coverage"`
	ConfigDigest       string `json:"config_digest"`
}

// InventoryReport is the strictly read-only coverage table produced by RolloutCoordinator.Inventory.
type InventoryReport struct {
	CurrentEpoch      RuntimeEpoch     `json:"current_epoch"`
	ScheduleAvailable bool             `json:"schedule_available"`
	ScheduleSHA256    string           `json:"schedule_sha256,omitempty"`
	Entries           []InventoryEntry `json:"entries"`
}

// ShadowDecision combines a strictly read-only status assessment with a dry-run
// (apply=false) Nectere evaluation pass. It guarantees zero remote mutations
// and zero local ledger writes.
type ShadowDecision struct {
	ExperimentID      string                `json:"experiment_id"`
	OwnershipMode     string                `json:"ownership_mode"`
	LocalOwned        bool                  `json:"local_owned"`
	DryRun            bool                  `json:"dry_run"`
	Applied           bool                  `json:"applied"`
	ShadowVerdict     string                `json:"shadow_verdict"`
	Reason            string                `json:"reason"`
	RecommendedAction string                `json:"recommended_action,omitempty"`
	FromState         string                `json:"from_state"`
	ToState           string                `json:"to_state,omitempty"`
	FromPct           int                   `json:"from_pct"`
	ToPct             int                   `json:"to_pct,omitempty"`
	RuntimeEpoch      int64                 `json:"runtime_epoch"`
	CurrentEpoch      int64                 `json:"current_epoch"`
	OpenGaps          int                   `json:"open_gaps"`
	ConfigDigest      string                `json:"config_digest"`
	RawSHA256         string                `json:"raw_sha256"`
	BlockingReasons   []string              `json:"blocking_reasons,omitempty"`
	Evaluation        *ExperimentEvaluation `json:"evaluation,omitempty"`
	Assessment        ShadowAssessment      `json:"assessment"`
}

// Inventory performs a strictly read-only inventory of Nectere experiments,
// distinguishing active, draft, paused, and stopped/quarantined studies without
// mutating Nectere or the local rollout ledger and without claiming ownership
// by experiment name.
func (r *RolloutCoordinator) Inventory(ctx context.Context) (InventoryReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	listResp, err := r.client.ListExperiments(ctx, "", "", "")
	if err != nil {
		return InventoryReport{}, fmt.Errorf("tatrix-adapter: inventory list experiments: %w", err)
	}
	schedByID := map[string]ScheduledExperimentEntry{}
	var (
		schedAvail bool
		schedSHA   string
	)
	if schedResp, sErr := r.client.GetExperimentSchedule(ctx); sErr == nil {
		schedAvail = true
		schedSHA = strings.TrimSpace(schedResp.ScheduleSHA256)
		for _, se := range schedResp.Experiments {
			schedByID[se.ExperimentID] = se
		}
	} else if !IsNotFound(sErr) {
		// Propagate auth/transport errors rather than silently ignoring them.
		var ae *APIError
		if !errors.As(sErr, &ae) || ae.StatusCode != 405 {
			return InventoryReport{}, fmt.Errorf("tatrix-adapter: inventory get schedule: %w", sErr)
		}
	}

	ledger, err := r.ledger.Load()
	if err != nil {
		return InventoryReport{}, err
	}

	specs := slices.Clone(listResp.Experiments)
	slices.SortFunc(specs, func(a, b ExperimentSpec) int {
		return strings.Compare(a.ID, b.ID)
	})

	entries := make([]InventoryEntry, 0, len(specs))
	for _, spec := range specs {
		pol, hasPol := listResp.Policies[spec.ID]
		sched, inSched := schedByID[spec.ID]
		rec, hasLocal := ledger.Records[spec.ID]
		_, hasPendingLaunch := ledger.PendingLaunches[spec.ID]
		_, hasPendingHandoff := ledger.PendingHandoffs[spec.ID]

		localOwned := hasLocal && rec.IsOwnedByTatrix()
		localMode := OwnershipModeObserveOnly
		var acqMode string
		switch {
		case localOwned:
			localMode = rec.EffectiveOwnershipMode()
			acqMode = rec.AcquisitionMode
			if acqMode == "" && rec.IsLaunchedByTatrix() {
				acqMode = AcquisitionModeLaunch
			}
		case hasPendingHandoff:
			localMode = OwnershipModeHandoffPending
		case hasPendingLaunch:
			localMode = OwnershipModeNewStagedLaunch
		}

		quarantined := IsQuarantinedExperiment(spec.ID)
		epochDrift := spec.RuntimeEpoch > 0 && listResp.CurrentEpoch.Epoch > 0 && spec.RuntimeEpoch != listResp.CurrentEpoch.Epoch

		var remoteManagedBy string
		if hasPol {
			remoteManagedBy = strings.TrimSpace(pol.ManagedBy)
		}

		eligible := false
		var ineligibleReason string
		coverage := CoverageObserved
		switch {
		case localOwned:
			coverage = CoverageManaged
			ineligibleReason = "already_owned_by_local_tatrix_ledger"
		case quarantined:
			coverage = CoverageUnsupported
			ineligibleReason = "quarantined_study"
		case IsTerminalExperimentState(spec.State):
			coverage = CoverageUnsupported
			ineligibleReason = fmt.Sprintf("terminal_state_%s", spec.State)
		case !IsActiveExperimentState(spec.State):
			coverage = CoverageObserved
			ineligibleReason = fmt.Sprintf("non_active_state_%s", spec.State)
		case spec.RuntimeEpoch <= 0 || listResp.CurrentEpoch.Epoch <= 0:
			coverage = CoverageUnknown
			ineligibleReason = "unverified_runtime_epoch"
		case epochDrift:
			coverage = CoverageObserved
			ineligibleReason = fmt.Sprintf("epoch_drift_%d_vs_%d", spec.RuntimeEpoch, listResp.CurrentEpoch.Epoch)
		case hasPendingLaunch:
			coverage = CoverageObserved
			ineligibleReason = "pending_new_launch_intent_open"
		default:
			eligible = true
			coverage = CoverageManageableWithHandoff
		}

		entry := InventoryEntry{
			ExperimentID:       spec.ID,
			FlagKey:            spec.FlagKey,
			Layer:              spec.Layer,
			LayerMode:          spec.LayerMode,
			PrimaryMetric:      spec.PrimaryMetric,
			State:              spec.State,
			TreatmentPct:       spec.TreatmentPct,
			BucketStart:        spec.BucketStart,
			BucketEnd:          spec.BucketEnd,
			RuntimeEpoch:       spec.RuntimeEpoch,
			CurrentEpoch:       listResp.CurrentEpoch.Epoch,
			EpochDrift:         epochDrift,
			RemoteOwner:        strings.TrimSpace(spec.Owner),
			RemoteManagedBy:    remoteManagedBy,
			ScheduleManaged:    inSched,
			LocalOwnershipMode: localMode,
			LocalOwned:         localOwned,
			AcquisitionMode:    acqMode,
			Quarantined:        quarantined,
			EligibleForHandoff: eligible,
			IneligibleReason:   ineligibleReason,
			Coverage:           coverage,
			ConfigDigest:       ConfigDigest(spec),
		}
		if inSched {
			entry.ScheduleState = sched.State
			entry.SchedulePct = sched.TreatmentPct
		}
		entries = append(entries, entry)
	}

	return InventoryReport{
		CurrentEpoch:      listResp.CurrentEpoch,
		ScheduleAvailable: schedAvail,
		ScheduleSHA256:    schedSHA,
		Entries:           entries,
	}, nil
}

// ObserveExperiment performs a strictly read-only live observation and
// assessment of experimentID via GET /api/telemetry/experiments/{id}. Unlike
// ReconcileExperiment, it works on existing unowned Nectere studies (including
// Fari-scheduled studies with policy=nil and require_approval_for_graduate=true)
// while making zero mutations to Nectere or the local ledger.
func (r *RolloutCoordinator) ObserveExperiment(ctx context.Context, experimentID string) (ShadowAssessment, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	expID := strings.TrimSpace(experimentID)
	if expID == "" {
		return ShadowAssessment{}, errors.New("tatrix-adapter: experiment_id is required")
	}
	_, raw, err := r.client.GetExperimentRaw(ctx, expID)
	if err != nil {
		return ShadowAssessment{}, err
	}
	rawSHA := fmt.Sprintf("%x", sha256.Sum256(raw))
	assess, err := AssessFrozenSnapshot(raw, rawSHA)
	if err != nil {
		return ShadowAssessment{}, err
	}
	if rec, ok, lErr := r.ledger.Get(expID); lErr == nil && ok && rec.IsOwnedByTatrix() {
		assess.OwnershipMode = rec.EffectiveOwnershipMode()
	} else if _, pendingH, hErr := r.ledger.GetPendingHandoff(expID); hErr == nil && pendingH {
		assess.OwnershipMode = OwnershipModeHandoffPending
	} else if _, pendingL, pErr := r.ledger.GetPendingLaunch(expID); pErr == nil && pendingL {
		assess.OwnershipMode = OwnershipModeNewStagedLaunch
	} else {
		assess.OwnershipMode = OwnershipModeObserveOnly
	}
	return assess, nil
}

// ShadowEvaluateExperiment runs a strictly read-only status read plus a
// dry-run (apply=false) Nectere evaluation for experimentID and classifies the
// shadow decision with the Fari 5 ownership shadow policy. It never mutates
// Nectere traffic, state, or the local rollout ledger.
func (r *RolloutCoordinator) ShadowEvaluateExperiment(ctx context.Context, experimentID string) (ShadowDecision, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	expID := strings.TrimSpace(experimentID)
	if expID == "" {
		return ShadowDecision{}, errors.New("tatrix-adapter: experiment_id is required")
	}
	status, raw, err := r.client.GetExperimentRaw(ctx, expID)
	if err != nil {
		return ShadowDecision{}, err
	}
	if status.Experiment == nil {
		return ShadowDecision{}, fmt.Errorf("%w: missing experiment in Nectere response", ErrConfigVerificationFailed)
	}
	rawSHA := fmt.Sprintf("%x", sha256.Sum256(raw))
	assess, err := AssessFrozenSnapshot(raw, rawSHA)
	if err != nil {
		return ShadowDecision{}, err
	}

	evalResp, err := r.client.EvaluateExperiments(ctx, EvaluateRequest{
		ExperimentID: expID,
		Actor:        defaultRolloutActor,
		Apply:        false,
	})
	if err != nil {
		return ShadowDecision{}, fmt.Errorf("tatrix-adapter: shadow evaluate %s: %w", expID, err)
	}
	if !evalResp.DryRun {
		return ShadowDecision{}, fmt.Errorf("%w: shadow evaluate expected dry_run=true for %s", ErrConfigVerificationFailed, expID)
	}
	var dryEval *ExperimentEvaluation
	for i := range evalResp.Results {
		if evalResp.Results[i].Applied {
			return ShadowDecision{}, fmt.Errorf("%w: shadow evaluate unexpectedly mutated %s", ErrConfigVerificationFailed, expID)
		}
		if evalResp.Results[i].Evaluation.ExperimentID == expID || len(evalResp.Results) == 1 {
			evCopy := evalResp.Results[i].Evaluation
			dryEval = &evCopy
		}
	}

	rec, hasLocal, err := r.ledger.Get(expID)
	if err != nil {
		return ShadowDecision{}, err
	}
	owned := hasLocal && rec.IsOwnedByTatrix()
	mode := OwnershipModeObserveOnly
	if owned {
		mode = rec.EffectiveOwnershipMode()
	} else if _, pendingH, _ := r.ledger.GetPendingHandoff(expID); pendingH {
		mode = OwnershipModeHandoffPending
	} else if _, pendingL, _ := r.ledger.GetPendingLaunch(expID); pendingL {
		mode = OwnershipModeNewStagedLaunch
	}
	assess.OwnershipMode = mode

	exp := status.Experiment
	openGaps := max(status.OpenGaps, assess.OpenGaps)
	var (
		action            string
		toState           string
		toPct             int
		harm              bool
		epochDriftWarning bool
	)
	if dryEval != nil {
		action = strings.TrimSpace(dryEval.Action)
		toState = dryEval.ToState
		toPct = dryEval.ToPct
		openGaps = max(openGaps, dryEval.OpenGaps)
		epochDriftWarning = dryEval.EpochDriftWarning
		harm = dryEval.OutcomeClassification == OutcomeHarm || action == "kill" || len(dryEval.GuardrailBreaches) > 0
	} else if status.Evaluation != nil {
		action = strings.TrimSpace(status.Evaluation.Action)
		toState = status.Evaluation.ToState
		toPct = status.Evaluation.ToPct
		openGaps = max(openGaps, status.Evaluation.OpenGaps)
		epochDriftWarning = status.Evaluation.EpochDriftWarning
		harm = status.Evaluation.OutcomeClassification == OutcomeHarm || action == "kill" || len(status.Evaluation.GuardrailBreaches) > 0
	}

	consistent := exp.RuntimeEpoch > 0 &&
		(status.CurrentEpoch.Epoch == 0 || exp.RuntimeEpoch == status.CurrentEpoch.Epoch) &&
		!epochDriftWarning
	stopped := !IsActiveExperimentState(exp.State)
	code, err := ownership.TryClassifyShadow(consistent, harm, openGaps > 0, stopped, owned, isMutatingEvalAction(action))
	if err != nil {
		return ShadowDecision{}, err
	}
	verdict, reason := decodeShadowCode(code, exp.State)

	blockers := slices.Clone(assess.BlockingReasons)
	if !owned {
		blockers = appendUniqueString(blockers, "unowned_observe_only")
	}
	if openGaps > 0 {
		blockers = appendUniqueString(blockers, fmt.Sprintf("open_gaps=%d", openGaps))
	}
	if !consistent {
		blockers = appendUniqueString(blockers, "inconsistent_epoch_or_drift")
	}

	return ShadowDecision{
		ExperimentID:      expID,
		OwnershipMode:     mode,
		LocalOwned:        owned,
		DryRun:            true,
		Applied:           false,
		ShadowVerdict:     verdict,
		Reason:            reason,
		RecommendedAction: action,
		FromState:         exp.State,
		ToState:           toState,
		FromPct:           exp.TreatmentPct,
		ToPct:             toPct,
		RuntimeEpoch:      exp.RuntimeEpoch,
		CurrentEpoch:      status.CurrentEpoch.Epoch,
		OpenGaps:          openGaps,
		ConfigDigest:      assess.ConfigDigest,
		RawSHA256:         rawSHA,
		BlockingReasons:   blockers,
		Evaluation:        dryEval,
		Assessment:        assess,
	}, nil
}

func appendUniqueString(in []string, v string) []string {
	if slices.Contains(in, v) {
		return in
	}
	return append(in, v)
}
