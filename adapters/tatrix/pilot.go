package tatrix

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/WillBeebe/ada/adapters/tatrix/internal/ownership"
	"github.com/WillBeebe/ada/adapters/tatrix/internal/pilot"
	core "github.com/WillBeebe/ada/tatrix"
)

//go:generate sh -c "cd internal/pilot && faric app -experimental-app -profile go -target go_lib -package pilot -o - pilot.fari > pilot_gen.go"

// Read only the evidence needed from GET /api/telemetry/experiments/{id}.
// These are Nectere's aggregate outcomes, not independent holdout observations.
type pilotArm struct {
	N     uint64   `json:"n"`
	Valid uint64   `json:"wtu_valid_n"`
	Mean  *float64 `json:"mean_wtu_consumed"`
}
type pilotCompletion struct {
	Assigned  *uint64 `json:"assigned"`
	Completed *uint64 `json:"completed"`
	Late      *uint64 `json:"late"`
}

func (a pilotCompletion) matches(n uint64) bool {
	return a.Assigned != nil && a.Completed != nil && a.Late != nil && *a.Assigned == n && *a.Completed == n && *a.Late == 0
}

type pilotSnapshot struct {
	Experiment ExperimentSpec    `json:"experiment"`
	Current    RuntimeEpoch      `json:"current_epoch"`
	Schedule   string            `json:"fari_schedule_sha256"`
	Gaps       *int              `json:"open_gaps"`
	Policy     *ManagementPolicy `json:"policy,omitempty"`
	Evaluation struct {
		ExperimentEvaluation
		Observed int64 `json:"observed_updated_at_ns"`
		At       int64 `json:"evaluated_at_ns"`
		Stats    struct {
			ID        string   `json:"experiment_id"`
			Multi     *bool    `json:"multi_epoch"`
			Total     uint64   `json:"total_trials"`
			Control   pilotArm `json:"control"`
			Treatment pilotArm `json:"treatment"`
		} `json:"stats"`
		SRM struct {
			Source    string `json:"source"`
			Checked   bool   `json:"checked"`
			Detected  *bool  `json:"detected"`
			Stage     int64  `json:"stage_at_ns"`
			Pct       int    `json:"treatment_pct"`
			Control   uint64 `json:"control_n"`
			Treatment uint64 `json:"treatment_n"`
		} `json:"srm"`
		Completion struct {
			Unlinked  *int            `json:"unlinked_trials"`
			Control   pilotCompletion `json:"control"`
			Treatment pilotCompletion `json:"treatment"`
		} `json:"completion"`
		P struct {
			WTU *float64 `json:"wtu_consumed_est"`
		} `json:"p_values"`
	} `json:"evaluation"`
}

// ShadowAssessment is the strictly read-only assessment of an existing Nectere
// experiment status export or live GET response. It performs zero writes,
// never claims live ownership, and never treats aggregates as holdout proof.
type ShadowAssessment struct {
	ExperimentID       string       `json:"experiment_id"`
	FlagKey            string       `json:"flag_key"`
	Layer              string       `json:"layer"`
	LayerMode          string       `json:"layer_mode"`
	PrimaryMetric      string       `json:"primary_metric"`
	State              string       `json:"state"`
	TreatmentPct       int          `json:"treatment_pct"`
	RuntimeEpoch       int64        `json:"runtime_epoch"`
	CurrentEpoch       int64        `json:"current_epoch"`
	EpochDrift         bool         `json:"epoch_drift"`
	OpenGaps           int          `json:"open_gaps"`
	RemoteOwner        string       `json:"remote_owner,omitempty"`
	RemoteManagedBy    string       `json:"remote_managed_by,omitempty"`
	FariScheduleSHA256 string       `json:"fari_schedule_sha256,omitempty"`
	ConfigDigest       string       `json:"config_digest"`
	RawSHA256          string       `json:"raw_sha256"`
	EvaluatorPin       string       `json:"evaluator_pin,omitempty"`
	PilotSupported     bool         `json:"pilot_supported"`
	OwnershipMode      string       `json:"ownership_mode"`
	Decision           string       `json:"decision"`
	Reason             string       `json:"reason"`
	ShadowAction       string       `json:"shadow_action,omitempty"`
	WouldApply         bool         `json:"would_apply"`
	HoldoutVerified    bool         `json:"holdout_verified"`
	WinTier            int          `json:"win_tier"`
	BlockingReasons    []string     `json:"blocking_reasons,omitempty"`
	Result             *core.Result `json:"result,omitempty"`
}

func pilotRegistrySpec(expID string) (flag, layer, mode string, ok bool) {
	switch expID {
	case "exp-dual-google-verify-std":
		return "dual_google_verify_std", "verification", "exclusive", true
	case "exp-free-flash-precheck":
		return "flash_precheck_witness", "verify_staging", "orthogonal", true
	default:
		return "", "", "", false
	}
}

// NewVerificationTrial binds exactly one operator-pinned, frozen Nectere status
// export. The pin must come from the approved evidence inventory, not the graph.
// No network, no lifecycle mutations, no acceptance authority. The returned pin
// identifies the evaluator and evidence together for durable Tatrix runs.
func NewVerificationTrial(raw []byte, expectedSHA string) (string, core.Trial, error) {
	sum := fmt.Sprintf("%x", sha256.Sum256(raw))
	if len(raw) > maxResponseBytes || sum != expectedSHA {
		return "", nil, errors.New("nectere pilot: oversized evidence or SHA-256 mismatch")
	}
	var s pilotSnapshot
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", nil, fmt.Errorf("nectere pilot: invalid status: %w", err)
	}
	x, e := s.Experiment, s.Evaluation
	flag, layer, mode, ok := pilotRegistrySpec(x.ID)
	if !ok {
		return "", nil, errors.New("nectere pilot: unsupported verification experiment")
	}
	const metric = "wtu_consumed_est"
	if x.ID != e.ExperimentID || x.ID != e.Stats.ID || x.FlagKey != flag || e.FlagKey != flag ||
		x.PrimaryMetric != metric || e.PrimaryMetric != metric {
		return "", nil, errors.New("nectere pilot: mismatched experiment, flag or metric")
	}
	pin := fmt.Sprintf("%x", sha256.Sum256([]byte("nectere-pilot/v1:"+pilot.FariSourceDigest+":"+sum)))
	trial := func(ctx context.Context, req core.Request) (core.Result, error) {
		if err := ctx.Err(); err != nil {
			return core.Result{}, err
		}
		if req.ID != x.ID || req.Target != core.TargetOffline {
			return core.Result{}, errors.New("nectere pilot: only the pinned offline development node is eligible")
		}
		return s.result(sum, x.Layer == layer && x.LayerMode == mode && x.BucketStart == 0 && x.BucketEnd == 100)
	}
	return pin, trial, nil
}

// AssessFrozenSnapshot evaluates any frozen Nectere GET /api/telemetry/experiments/{id}
// JSON payload strictly read-only. For the two supported verification pilot
// studies it runs the Fari 5 pilot classifier (Tier-1 nomination max); for all
// other existing studies it runs the Fari 5 read-only shadow classifier and
// reports exact consistency/gap/harm blockers without mutating state.
func AssessFrozenSnapshot(raw []byte, expectedSHA string) (ShadowAssessment, error) {
	if len(raw) > maxResponseBytes {
		return ShadowAssessment{}, errors.New("nectere pilot: oversized evidence")
	}
	sum := fmt.Sprintf("%x", sha256.Sum256(raw))
	if expected := strings.TrimSpace(expectedSHA); expected != "" && sum != expected {
		return ShadowAssessment{}, errors.New("nectere pilot: oversized evidence or SHA-256 mismatch")
	}
	var s pilotSnapshot
	if err := json.Unmarshal(raw, &s); err != nil {
		return ShadowAssessment{}, fmt.Errorf("nectere pilot: invalid status: %w", err)
	}
	x, e := s.Experiment, s.Evaluation
	if strings.TrimSpace(x.ID) == "" {
		return ShadowAssessment{}, errors.New("nectere pilot: missing experiment_id in status snapshot")
	}

	openGaps := e.OpenGaps
	if s.Gaps != nil && *s.Gaps > openGaps {
		openGaps = *s.Gaps
	}
	epochDrift := e.EpochDriftWarning || (x.RuntimeEpoch > 0 && s.Current.Epoch > 0 && x.RuntimeEpoch != s.Current.Epoch)

	out := ShadowAssessment{
		ExperimentID:       x.ID,
		FlagKey:            x.FlagKey,
		Layer:              x.Layer,
		LayerMode:          x.LayerMode,
		PrimaryMetric:      x.PrimaryMetric,
		State:              x.State,
		TreatmentPct:       x.TreatmentPct,
		RuntimeEpoch:       x.RuntimeEpoch,
		CurrentEpoch:       s.Current.Epoch,
		EpochDrift:         epochDrift,
		OpenGaps:           openGaps,
		RemoteOwner:        strings.TrimSpace(x.Owner),
		FariScheduleSHA256: strings.TrimSpace(s.Schedule),
		ConfigDigest:       ConfigDigest(x),
		RawSHA256:          sum,
		OwnershipMode:      OwnershipModeObserveOnly,
		ShadowAction:       strings.TrimSpace(e.Action),
		WouldApply:         false,
		HoldoutVerified:    false,
	}
	if s.Policy != nil {
		out.RemoteManagedBy = strings.TrimSpace(s.Policy.ManagedBy)
	}

	if openGaps > 0 {
		out.BlockingReasons = append(out.BlockingReasons, fmt.Sprintf("open_gaps=%d", openGaps))
	}
	if epochDrift {
		out.BlockingReasons = append(out.BlockingReasons, fmt.Sprintf("epoch_drift(exp=%d,current=%d)", x.RuntimeEpoch, s.Current.Epoch))
	}
	if IsQuarantinedExperiment(x.ID) {
		out.BlockingReasons = append(out.BlockingReasons, "quarantined_study")
	}
	if len(e.GuardrailBreaches) > 0 {
		out.BlockingReasons = append(out.BlockingReasons, "guardrail_breaches:"+strings.Join(e.GuardrailBreaches, ","))
	}

	const metric = "wtu_consumed_est"
	if flag, layer, mode, ok := pilotRegistrySpec(x.ID); ok &&
		x.ID == e.ExperimentID && x.ID == e.Stats.ID &&
		x.FlagKey == flag && e.FlagKey == flag &&
		x.PrimaryMetric == metric && e.PrimaryMetric == metric {
		res, err := s.result(sum, x.Layer == layer && x.LayerMode == mode && x.BucketStart == 0 && x.BucketEnd == 100)
		if err != nil {
			return ShadowAssessment{}, err
		}
		resCopy := res
		out.PilotSupported = true
		out.EvaluatorPin = fmt.Sprintf("%x", sha256.Sum256([]byte("nectere-pilot/v1:"+pilot.FariSourceDigest+":"+sum)))
		out.Decision = res.Decision
		out.Reason = res.Reason
		out.WinTier = int(res.WinTier)
		out.Result = &resCopy
		if res.Decision == "blocked" && len(out.BlockingReasons) == 0 {
			out.BlockingReasons = append(out.BlockingReasons, "pilot_coverage_or_consistency_check_failed")
		}
		return out, nil
	}

	consistent := x.RuntimeEpoch > 0 && (s.Current.Epoch == 0 || x.RuntimeEpoch == s.Current.Epoch) && !e.EpochDriftWarning &&
		(e.ExperimentID == "" || e.ExperimentID == x.ID) &&
		(e.FlagKey == "" || e.FlagKey == x.FlagKey)
	harm := e.OutcomeClassification == OutcomeHarm || e.Action == "kill" || len(e.GuardrailBreaches) > 0
	stopped := !IsActiveExperimentState(x.State)
	mutating := isMutatingEvalAction(e.Action)
	code, err := ownership.TryClassifyShadow(consistent, harm, openGaps > 0, stopped, false, mutating)
	if err != nil {
		return ShadowAssessment{}, err
	}
	out.Decision, out.Reason = decodeShadowCode(code, x.State)
	return out, nil
}

func (s pilotSnapshot) result(sum string, registryOK bool) (core.Result, error) {
	x, e := s.Experiment, s.Evaluation
	a, b := e.Stats.Control, e.Stats.Treatment
	digest, err := hex.DecodeString(s.Schedule)
	consistent := registryOK && err == nil && len(digest) == sha256.Size &&
		x.RuntimeEpoch > 0 && x.RuntimeEpoch == s.Current.Epoch &&
		e.ExperimentEpoch == x.RuntimeEpoch && e.CurrentEpoch == x.RuntimeEpoch && !e.EpochDriftWarning &&
		x.UpdatedAtNs > 0 && x.UpdatedAtNs == e.Observed && e.At >= e.Observed &&
		x.State == e.FromState && x.TreatmentPct == e.FromPct &&
		x.LastTransitionAtNs >= 0 && x.LastTransitionAtNs <= x.UpdatedAtNs
	harm := e.OutcomeClassification == OutcomeHarm || e.Action == "kill" || len(e.GuardrailBreaches) > 0
	r, c := e.SRM, e.Completion
	coverage := s.Gaps != nil && *s.Gaps == 0 && e.OpenGaps == 0 &&
		e.Stats.Multi != nil && !*e.Stats.Multi &&
		r.Source == "assignments" && r.Stage == x.LastTransitionAtNs && r.Pct == x.TreatmentPct &&
		r.Detected != nil && !*r.Detected && r.Control == a.N && r.Treatment == b.N &&
		c.Unlinked != nil && *c.Unlinked == 0 && c.Control.matches(a.N) && c.Treatment.matches(b.N) &&
		a.N <= e.Stats.Total && e.Stats.Total-a.N == b.N && a.Valid == a.N && b.Valid == b.N
	// Require Nectere's own positive action. A ramp recommendation can only
	// nominate a candidate; production graduation is deliberately not inferred.
	eligible := x.State == StateRunning && x.TreatmentPct > 0 && x.TreatmentPct < 100 && r.Checked &&
		(e.Action == "ramp_up" || e.Action == "start_bake") && e.ToPct > x.TreatmentPct &&
		e.ToPct <= 100 && e.OutcomeClassification == "" && e.ExpiryReason == ""
	alpha := x.Config.MSPRTAlpha
	p := e.P.WTU
	significant := alpha > 0 && alpha <= 1 && p != nil && *p >= 0 && *p <= min(alpha, 0.05)/2
	cheaper := a.Mean != nil && b.Mean != nil && *a.Mean > *b.Mean && *b.Mean >= 0
	code, err := pilot.TryClassify(consistent, harm, coverage, eligible, uint64(max(x.Config.MinTrialsPerArm, 0)), a.N, b.N, significant, cheaper)
	if err != nil {
		return core.Result{}, err
	}
	out := core.Result{Evidence: "sha256:" + sum, Cohort: "eval", OverlapGroup: "verify-reference"}
	switch code {
	case 0:
		out.Decision = "blocked"
		out.Reason = "Inconsistent registry, epoch, stage, assignment coverage, sample ratio or WTU telemetry."
	case 1:
		out.Decision = "inconclusive"
		out.Reason = "No eligible Nectere gain clearing the arm floors and two-study significance gate."
	case 2:
		out.Decision = "retire"
		out.Reason = "Nectere reported harm, a guardrail breach or a kill action."
	case 3:
		out.Decision = "advance"
		out.Reason = "Tier 1 only: request a separate, exposure-stratified holdout. No live change."
		out.Candidate = x.ID
		out.WinTier = 1
		out.ControlMetrics = &core.MetricSummary{Name: x.PrimaryMetric, Mean: *a.Mean, Samples: a.N, Unit: "WTU"}
		out.TreatmentMetrics = &core.MetricSummary{Name: x.PrimaryMetric, Mean: *b.Mean, Samples: b.N, Unit: "WTU"}
	default:
		return core.Result{}, errors.New("nectere pilot: unknown policy decision")
	}
	return out, nil
}
