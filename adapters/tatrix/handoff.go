package tatrix

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	coretatrix "github.com/WillBeebe/ada/tatrix"
)

const (
	defaultRolloutLayer         = "ada-tatrix"
	defaultRolloutLayerMode     = "orthogonal"
	defaultRolloutPrimaryMetric = "trimmed_mean_cost_usd"
	defaultInitialPct           = 10
	defaultRolloutActor         = "ada-tatrix"

	// DefaultNectereCooldownSec is the default 24-hour cooldown between Nectere rollout transitions.
	DefaultNectereCooldownSec = 86400
	// DefaultNectereBakeHours is the default 24-hour bake duration before Nectere graduation.
	DefaultNectereBakeHours = 24
	// DefaultNectereMinSoakSec is the default 24-hour minimum soak gate before applying non-hard-guardrail actions.
	DefaultNectereMinSoakSec = 86400
)

var (
	// ErrExperimentTerminated is returned when LaunchExperiment reconciles an
	// existing experiment with the same deterministic key that is already rolled back or killed.
	ErrExperimentTerminated = errors.New("tatrix-adapter: existing experiment for this key was already rolled back or killed")
	// ErrExperimentUnowned is returned fail-closed when scoped evaluation with apply=true
	// or launch reconciliation encounters an experiment not owned by this Tatrix rollout ledger
	// and without matching local launch intent.
	ErrExperimentUnowned = errors.New("tatrix-adapter: experiment is not owned by this Tatrix rollout ledger")
	// ErrLaunchIdentityConflict is returned fail-closed when a repeated LaunchRequest
	// conflicts with the immutable campaign/node/digests/pin/rollback identity already stored.
	ErrLaunchIdentityConflict = errors.New("tatrix-adapter: launch request conflicts with stored immutable experiment identity")
	// ErrLaunchRequiresMutation is returned when LaunchRequest.ReconcileOnly is true
	// and completing the launch would require creating or mutating remote state/traffic.
	ErrLaunchRequiresMutation = errors.New("tatrix-adapter: launch requires mutation while reconcile-only")
)

var defaultRampSteps = []int{10, 25, 50, 75, 100}

// DefaultNectereRampSteps is the standard 4-step Nectere autonomous rollout ramp (10 -> 25 -> 50 -> 100%).
var DefaultNectereRampSteps = []int{10, 25, 50, 100}

// ApplyNectereDefaults populates Nectere autonomous 24h cadence defaults
// (10->25->50->100% ramp, 86400s cooldown, 24h bake, 86400s min soak) on any
// unset fields of req without altering existing Ada07 callers that omit it.
func ApplyNectereDefaults(req *LaunchRequest) {
	if req == nil {
		return
	}
	if len(req.RampSteps) == 0 {
		req.RampSteps = slices.Clone(DefaultNectereRampSteps)
	}
	if req.CooldownSec <= 0 {
		req.CooldownSec = DefaultNectereCooldownSec
	}
	if req.BakeHours <= 0 {
		req.BakeHours = DefaultNectereBakeHours
	}
	if req.MinSoakSec <= 0 {
		req.MinSoakSec = DefaultNectereMinSoakSec
	}
}

// LaunchRequest specifies one production-eligible Tatrix candidate handoff to Nectere.
type LaunchRequest struct {
	ExperimentID      string
	Campaign          string
	NodeID            string
	FlagKey           string
	Layer             string
	LayerMode         string
	PrimaryMetric     string
	Description       string
	HypothesisVersion int
	CandidateDigest   string
	BaselineDigest    string
	CandidatePin      string
	RollbackRef       string
	Creator           string
	PolicyRev         string
	AllowedSourceKind string `json:"allowed_source_kind,omitempty"`
	ControlDefaultOff bool
	SmokeTested       bool
	RampSteps         []int
	MaxTrials         int
	MaxCostUSD        float64
	MaxDurationSec    int64
	BakeHours         float64
	BakeMinTrials     int
	MinTrialsPerArm   int
	CooldownSec       int64
	MinSoakSec        int64 `json:"min_soak_sec,omitempty"`
	ReconcileOnly     bool  `json:"-"`
}

// LaunchResult reports the outcome of an idempotent LaunchExperiment call.
type LaunchResult struct {
	Record     ManagedRolloutRecord `json:"record"`
	Created    bool                 `json:"created"`
	Reconciled bool                 `json:"reconciled"`
}

// ReconcileOptions configures optional soak-gate enforcement during rollout reconciliation.
type ReconcileOptions struct {
	TriggerEval bool
	MinSoakSec  int64
}

// ReconcileResult reports the observed Nectere rollout status and any local Tatrix rollback effects.
type ReconcileResult struct {
	Record              ManagedRolloutRecord `json:"record"`
	Evaluated           bool                 `json:"evaluated"`
	Observational       bool                 `json:"observational,omitempty"`
	SoakDeferred        bool                 `json:"soak_deferred,omitempty"`
	SoakRemainingSec    int64                `json:"soak_remaining_sec,omitempty"`
	TriggeredRollback   bool                 `json:"triggered_rollback"`
	InvalidatedChildren []string             `json:"invalidated_children,omitempty"`
	TatrixReport        *coretatrix.Report   `json:"tatrix_report,omitempty"`
}

// RollbackResult reports a coordinated Nectere + Tatrix rollback and selective child invalidations.
type RollbackResult struct {
	Record                ManagedRolloutRecord `json:"record"`
	NectereRolledBack     bool                 `json:"nectere_rolled_back"`
	TatrixRolledBack      bool                 `json:"tatrix_rolled_back"`
	TatrixRollbackSkipped bool                 `json:"tatrix_rollback_skipped,omitempty"`
	InvalidatedChildren   []string             `json:"invalidated_children,omitempty"`
	TatrixReport          *coretatrix.Report   `json:"tatrix_report,omitempty"`
}

// SupersedeResult captures the rollback of an existing experiment and the launch of its replacement.
type SupersedeResult struct {
	Rollback RollbackResult `json:"rollback"`
	Launch   LaunchResult   `json:"launch"`
}

// RolloutCoordinatorConfig configures RolloutCoordinator.
type RolloutCoordinatorConfig struct {
	Client      *Client
	StateDir    string
	Ledger      *RolloutLedgerStore
	Exclusivity ControllerExclusivity
	RollbackFn  func(ctx context.Context, dir, targetPinOrNodeID, reason string, opts ...coretatrix.RunOptions) (coretatrix.Report, error)
	Now         func() time.Time
}

// RolloutCoordinator owns the idempotent Ada Tatrix -> Nectere experiment handoff,
// staged-at-0% stored-config verification before activation, 5-stage separate
// receipt tracking, explicit existing-study ownership handoff, and coordinated
// rollback / supersession with selective Tatrix child invalidation.
type RolloutCoordinator struct {
	mu          sync.Mutex
	client      *Client
	stateDir    string
	ledger      *RolloutLedgerStore
	exclusivity ControllerExclusivity
	rollbackFn  func(ctx context.Context, dir, targetPinOrNodeID, reason string, opts ...coretatrix.RunOptions) (coretatrix.Report, error)
	nowFn       func() time.Time
}

// NewRolloutCoordinator constructs a RolloutCoordinator backed by loopback HTTP and durable ledger.
func NewRolloutCoordinator(cfg RolloutCoordinatorConfig) (*RolloutCoordinator, error) {
	if cfg.Client == nil {
		return nil, errors.New("tatrix-adapter: rollout coordinator requires non-nil Client")
	}
	stateDir := strings.TrimSpace(cfg.StateDir)
	if stateDir == "" {
		return nil, errors.New("tatrix-adapter: rollout coordinator requires non-empty StateDir")
	}
	ledger := cfg.Ledger
	if ledger == nil {
		var err error
		ledger, err = NewRolloutLedgerStore(stateDir)
		if err != nil {
			return nil, err
		}
	}
	rollbackFn := cfg.RollbackFn
	if rollbackFn == nil {
		rollbackFn = coretatrix.Rollback
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &RolloutCoordinator{
		client:      cfg.Client,
		stateDir:    stateDir,
		ledger:      ledger,
		exclusivity: cfg.Exclusivity,
		rollbackFn:  rollbackFn,
		nowFn:       nowFn,
	}, nil
}

// Ledger returns the underlying durable RolloutLedgerStore.
func (r *RolloutCoordinator) Ledger() *RolloutLedgerStore {
	return r.ledger
}

// LaunchExperiment idempotently hands off a qualified candidate to Nectere at
// 10% traffic under managed_by=tatrix with require_approval_for_graduate=false.
//
// Two-phase invariant (zero exposure before stored-config proof):
//  1. Reconcile via GET before any POST so ambiguous staged or activated writes
//     never create duplicate experiments.
//  2. Stage new experiments PAUSED at 0% (zero live traffic exposure).
//  3. Read back via GET and verify exact experiment ID, flag, layer, audit
//     creator/policy_rev, explicit product scope, require_approval_for_graduate=false,
//     and rollout constraints BEFORE activating traffic.
//  4. Activate to 10% + running, then verify stored state AGAIN via GET before
//     persisting the StageRegistration receipt (and ONLY registration).
func (r *RolloutCoordinator) LaunchExperiment(ctx context.Context, req LaunchRequest) (LaunchResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := validateLaunchRequest(req); err != nil {
		return LaunchResult{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	expID := strings.TrimSpace(req.ExperimentID)
	if expID == "" {
		expID = ExperimentKey(req.Campaign, req.NodeID, req.HypothesisVersion, req.CandidateDigest, req.BaselineDigest)
	}
	if IsQuarantinedExperiment(expID) {
		return LaunchResult{}, fmt.Errorf("%w: %s is quarantined", ErrHandoffIneligible, expID)
	}
	layer := firstNonEmpty(req.Layer, defaultRolloutLayer)
	layerMode := firstNonEmpty(req.LayerMode, defaultRolloutLayerMode)
	primaryMetric := firstNonEmpty(req.PrimaryMetric, defaultRolloutPrimaryMetric)
	allowedSourceKind, err := normalizeAllowedSourceKind(req.AllowedSourceKind)
	if err != nil {
		return LaunchResult{}, err
	}
	rampSteps := effectiveRampSteps(req.RampSteps)

	baseExpect := StoredConfigExpectation{
		ExperimentID:      expID,
		FlagKey:           strings.TrimSpace(req.FlagKey),
		Layer:             layer,
		LayerMode:         layerMode,
		PrimaryMetric:     primaryMetric,
		Creator:           strings.TrimSpace(req.Creator),
		PolicyRev:         strings.TrimSpace(req.PolicyRev),
		AllowedSourceKind: allowedSourceKind,
		RampSteps:         rampSteps,
		MaxTrials:         req.MaxTrials,
		MaxCostUSD:        req.MaxCostUSD,
		MaxDurationSec:    req.MaxDurationSec,
		BakeHours:         req.BakeHours,
		BakeMinTrials:     req.BakeMinTrials,
		MinTrialsPerArm:   req.MinTrialsPerArm,
		CooldownSec:       req.CooldownSec,
	}

	var (
		created    bool
		reconciled bool
		current    ExperimentStatusResponse
	)

	localRec, hasLocal, err := r.ledger.Get(expID)
	if err != nil {
		return LaunchResult{}, err
	}
	if hasLocal && localRec.IsAdoptedByHandoff() {
		return LaunchResult{}, fmt.Errorf("%w: %s is managed via explicit ownership handoff; cannot re-launch", ErrLaunchIdentityConflict, expID)
	}
	if _, hasPendingHandoff, err := r.ledger.GetPendingHandoff(expID); err != nil {
		return LaunchResult{}, err
	} else if hasPendingHandoff {
		return LaunchResult{}, fmt.Errorf("%w: %s has an open pending handoff", ErrHandoffPendingActionsUnreconciled, expID)
	}
	alreadyRegisteredLocal := hasLocal && localRec.IsLaunchedByTatrix()
	if alreadyRegisteredLocal {
		// Reject any conflicting immutable identity fields BEFORE touching Nectere or the ledger.
		if err := VerifyLaunchIdentityMatchesRecord(req, expID, layer, layerMode, primaryMetric, localRec); err != nil {
			return LaunchResult{}, err
		}
	}
	pendingIntent, hasPending, err := r.ledger.GetPendingLaunch(expID)
	if err != nil {
		return LaunchResult{}, err
	}
	if hasPending {
		if err := VerifyLaunchIdentityMatchesPending(req, expID, layer, layerMode, primaryMetric, pendingIntent); err != nil {
			return LaunchResult{}, err
		}
	}

	// Step 1: Reconcile existing experiment BEFORE any POST to handle ambiguous staged/activated writes
	// idempotently, while rejecting foreign remote IDs lacking local registration or pending intent
	// and never re-activating experiments subsequently paused by an operator.
	existing, getErr := r.client.GetExperiment(ctx, expID)
	if getErr == nil {
		// Require matching local registration OR open durable launch intent before claiming any remote experiment.
		if !alreadyRegisteredLocal && !hasPending {
			return LaunchResult{}, fmt.Errorf("%w: remote experiment %s has no matching local registration or pending launch intent", ErrExperimentUnowned, expID)
		}
		if err := VerifyStoredConfig(existing, baseExpect); err != nil {
			return LaunchResult{}, err
		}
		if existing.Experiment.State == StateRolledBack || existing.Experiment.State == StateKilled {
			if req.ReconcileOnly {
				rec := r.mergeStatusIntoRecordLocked(req, expID, layer, layerMode, primaryMetric, rampSteps, existing, true)
				if err := r.ledger.CommitLaunch(rec); err != nil {
					return LaunchResult{}, err
				}
				return LaunchResult{
					Record:     rec,
					Created:    false,
					Reconciled: true,
				}, nil
			}
			_ = r.ledger.ClearPendingLaunch(expID)
			return LaunchResult{}, fmt.Errorf("%w: %s is %s", ErrExperimentTerminated, expID, existing.Experiment.State)
		}
		reconciled = true
		current = existing

		// Preserve post-registration state (including operator pauses or 0% halts):
		// if this experiment was already confirmed registered locally or already activated
		// previously on Nectere (under our matching durable pending intent), NEVER mutate
		// traffic or re-activate it on retry.
		if alreadyRegisteredLocal || hasPriorActivation(existing) {
			rec := r.mergeStatusIntoRecordLocked(req, expID, layer, layerMode, primaryMetric, rampSteps, existing, true)
			if err := r.ledger.CommitLaunch(rec); err != nil {
				return LaunchResult{}, err
			}
			return LaunchResult{
				Record:     rec,
				Created:    false,
				Reconciled: true,
			}, nil
		}

		// If already active (running/baking/graduated) at >= 10% under our open pending launch,
		// reconcile cleanly without mutating traffic.
		isActive := existing.Experiment.State == StateRunning ||
			existing.Experiment.State == StateBaking ||
			existing.Experiment.State == StateGraduated
		if isActive && existing.Experiment.TreatmentPct >= defaultInitialPct {
			rec := r.mergeStatusIntoRecordLocked(req, expID, layer, layerMode, primaryMetric, rampSteps, existing, true)
			if err := r.ledger.CommitLaunch(rec); err != nil {
				return LaunchResult{}, err
			}
			return LaunchResult{
				Record:     rec,
				Created:    false,
				Reconciled: true,
			}, nil
		}
		if req.ReconcileOnly {
			return LaunchResult{}, ErrLaunchRequiresMutation
		}

		// Only resume activation for our own open pending launch interrupted at paused/draft 0%,
		// paused 10% (mid-activation), or running 0%.
		if existing.Experiment.TreatmentPct != 0 && existing.Experiment.TreatmentPct != defaultInitialPct {
			return LaunchResult{}, fmt.Errorf("%w: staged experiment %s has unexpected treatment_pct=%d", ErrConfigVerificationFailed, expID, existing.Experiment.TreatmentPct)
		}
	} else {
		if !IsNotFound(getErr) {
			return LaunchResult{}, fmt.Errorf("tatrix-adapter: pre-launch reconciliation GET %s failed: %w", expID, getErr)
		}
		if req.ReconcileOnly {
			return LaunchResult{}, ErrLaunchRequiresMutation
		}
		if alreadyRegisteredLocal {
			return LaunchResult{}, fmt.Errorf("%w: locally registered experiment %s no longer exists on Nectere", ErrConfigVerificationFailed, expID)
		}

		// Persist pending launch intent (with full immutable launch identity) BEFORE staging so
		// crash recovery can verify identity and distinguish interrupted launches from operator pauses.
		if !hasPending {
			if err := r.ledger.PutPendingLaunch(PendingLaunchIntent{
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
				AllowedSourceKind: allowedSourceKind,
				RampSteps:         slices.Clone(rampSteps),
				MaxTrials:         req.MaxTrials,
				MaxCostUSD:        req.MaxCostUSD,
				MaxDurationSec:    req.MaxDurationSec,
				BakeHours:         req.BakeHours,
				BakeMinTrials:     req.BakeMinTrials,
				MinTrialsPerArm:   req.MinTrialsPerArm,
				CooldownSec:       req.CooldownSec,
				CreatedAt:         r.nowFn(),
			}); err != nil {
				return LaunchResult{}, err
			}
		}

		// Step 2: Stage experiment PAUSED at 0% (zero traffic exposed until read-back verifies config).
		reqApproval := false
		cfg := &ExperimentConfig{
			RequireApprovalForGraduate: &reqApproval,
			RampSteps:                  slices.Clone(rampSteps),
			CooldownSec:                req.CooldownSec,
			BakeHours:                  req.BakeHours,
			BakeMinTrials:              req.BakeMinTrials,
			MinTrialsPerArm:            req.MinTrialsPerArm,
		}
		upsertReq := ExperimentUpsertRequest{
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
			AllowedSourceKind: allowedSourceKind,
			Config:            cfg,
			MaxTrials:         req.MaxTrials,
			MaxCostUSD:        req.MaxCostUSD,
			MaxDurationSec:    req.MaxDurationSec,
			TreatmentPct:      0,
		}
		if _, err := r.client.UpsertExperiment(ctx, upsertReq); err != nil {
			var ae *APIError
			if errors.As(err, &ae) && ae.StatusCode >= 400 && ae.StatusCode < 500 {
				_ = r.ledger.ClearPendingLaunch(expID)
			}
			return LaunchResult{}, fmt.Errorf("tatrix-adapter: stage experiment %s at 0%% paused: %w", expID, err)
		}
		created = true

		// Step 3: Read back staged config BEFORE activating ANY traffic.
		// If this GET fails or times out, experiment stays safely paused at 0% (zero exposure)
		// while PendingLaunchIntent remains open for idempotent retry.
		staged, err := r.client.GetExperiment(ctx, expID)
		if err != nil {
			return LaunchResult{}, fmt.Errorf("tatrix-adapter: staged config verification GET %s failed (no traffic activated): %w", expID, err)
		}
		zeroPct := 0
		stagedExpect := baseExpect
		stagedExpect.ExpectedState = StatePaused
		stagedExpect.ExpectedPct = &zeroPct
		if err := VerifyStoredConfig(staged, stagedExpect); err != nil {
			_ = r.ledger.ClearPendingLaunch(expID)
			// If a misbehaving server unexpectedly exposed traffic during staging, halt fail-closed.
			if staged.Experiment != nil && (staged.Experiment.TreatmentPct != 0 || staged.Experiment.State != StatePaused) {
				haltErr := r.emergencyHaltLocked(ctx, expID, "staged_config_verification_failed")
				return LaunchResult{}, errors.Join(err, haltErr)
			}
			return LaunchResult{}, err
		}
		current = staged
	}

	// Step 4: Activate verified staged experiment to 10% running.
	// Set 10% while paused first (paused enrolls zero units), then flip state to running.
	if current.Experiment.TreatmentPct != defaultInitialPct {
		ten := defaultInitialPct
		if _, err := r.client.SetExperimentPct(ctx, expID, SetPctRequest{
			TreatmentPct: &ten,
			Actor:        firstNonEmpty(req.Creator, defaultRolloutActor),
			Reason:       "tatrix_verified_staged_launch_10pct",
		}); err != nil {
			return LaunchResult{}, fmt.Errorf("tatrix-adapter: set 10%% on verified staged experiment %s: %w", expID, err)
		}
	}
	if current.Experiment.State != StateRunning {
		if _, err := r.client.SetExperimentState(ctx, expID, SetStateRequest{
			State:  StateRunning,
			Actor:  firstNonEmpty(req.Creator, defaultRolloutActor),
			Reason: "tatrix_verified_staged_launch_activate",
		}); err != nil {
			return LaunchResult{}, fmt.Errorf("tatrix-adapter: activate verified staged experiment %s: %w", expID, err)
		}
	}

	// Step 5: Verify activated state AGAIN via GET before recording StageRegistration receipt.
	activated, err := r.client.GetExperiment(ctx, expID)
	if err != nil {
		return LaunchResult{}, fmt.Errorf("tatrix-adapter: post-activation verification GET %s failed: %w", expID, err)
	}
	tenPct := defaultInitialPct
	activeExpect := baseExpect
	activeExpect.ExpectedState = StateRunning
	activeExpect.ExpectedPct = &tenPct
	if err := VerifyStoredConfig(activated, activeExpect); err != nil {
		_ = r.ledger.ClearPendingLaunch(expID)
		haltErr := r.emergencyHaltLocked(ctx, expID, "post_activation_config_verification_failed")
		return LaunchResult{}, errors.Join(err, haltErr)
	}

	// Step 6: Atomically persist StageRegistration receipt (ONLY registration) and clear PendingLaunchIntent.
	rec := r.mergeStatusIntoRecordLocked(req, expID, layer, layerMode, primaryMetric, rampSteps, activated, reconciled)
	if err := r.ledger.CommitLaunch(rec); err != nil {
		return LaunchResult{}, err
	}
	return LaunchResult{
		Record:     rec,
		Created:    created,
		Reconciled: reconciled,
	}, nil
}

func (r *RolloutCoordinator) emergencyHaltLocked(ctx context.Context, expID, reason string) error {
	haltCtx, haltCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer haltCancel()
	zero := 0
	_, pctErr := r.client.SetExperimentPct(haltCtx, expID, SetPctRequest{
		TreatmentPct: &zero,
		Actor:        defaultRolloutActor,
		Reason:       reason,
	})
	_, stateErr := r.client.SetExperimentState(haltCtx, expID, SetStateRequest{
		State:  StatePaused,
		Actor:  defaultRolloutActor,
		Reason: reason,
	})
	return errors.Join(pctErr, stateErr)
}

// ReconcileExperiment validates ownership and stored configuration FIRST, then
// optionally triggers scoped transactional evaluation (only for ledger-owned
// active experiments that pass full config, exclusivity, grant, and epoch verification),
// updates independent stage receipts for traffic_ramp / bake_graduation / inconclusive
// expiry, and triggers selective Tatrix rollback invalidation if Nectere rolled back or
// killed the experiment.
func (r *RolloutCoordinator) ReconcileExperiment(ctx context.Context, experimentID string, triggerEval bool) (ReconcileResult, error) {
	return r.ReconcileExperimentWithOptions(ctx, experimentID, ReconcileOptions{
		TriggerEval: triggerEval,
		MinSoakSec:  0,
	})
}

// ReconcileExperimentWithOptions performs ReconcileExperiment with optional soak-gate
// enforcement: when TriggerEval is true and effectiveMinSoak > 0, non-hard-guardrail
// actions (including soft guardrails, ramp_up, start_bake, graduate) are deferred
// until the 24h soak elapses, while hard guardrail breaches (kill/roll_back with
// at least one non-soft_ breach) apply immediately. Already rolled-back or killed
// experiments reconcile local rollback immediately regardless of soak.
func (r *RolloutCoordinator) ReconcileExperimentWithOptions(ctx context.Context, experimentID string, opts ReconcileOptions) (ReconcileResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	expID := strings.TrimSpace(experimentID)
	if expID == "" {
		return ReconcileResult{}, errors.New("tatrix-adapter: experiment_id is required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	rec, exists, err := r.ledger.Get(expID)
	if err != nil {
		return ReconcileResult{}, err
	}
	owned := exists && rec.IsOwnedByTatrix()
	// Never apply scoped evaluation to an experiment not owned by this Tatrix rollout ledger.
	if opts.TriggerEval && !owned {
		return ReconcileResult{}, fmt.Errorf("%w: %s", ErrExperimentUnowned, expID)
	}

	// Always read and validate stored ownership/config BEFORE any evaluation/apply call.
	preStatus, err := r.client.GetExperiment(ctx, expID)
	if err != nil {
		return ReconcileResult{}, err
	}
	want := StoredConfigExpectation{ExperimentID: expID}
	if owned {
		want = expectationFromRecord(rec)
	}
	if err := VerifyStoredConfig(preStatus, want); err != nil {
		return ReconcileResult{}, err
	}

	now := r.nowFn()
	// For foreign/unowned Tatrix experiments (TriggerEval=false), return a strictly
	// observational snapshot with ZERO ledger writes, ZERO rollback side effects,
	// and ZERO fabricated registration receipts.
	if !owned {
		obs := ManagedRolloutRecord{
			ExperimentID:      expID,
			FlagKey:           preStatus.Experiment.FlagKey,
			Layer:             preStatus.Experiment.Layer,
			LayerMode:         preStatus.Experiment.LayerMode,
			PrimaryMetric:     preStatus.Experiment.PrimaryMetric,
			OwnershipMode:     OwnershipModeObserveOnly,
			Creator:           preStatus.Policy.Creator,
			PolicyRev:         preStatus.Policy.PolicyRev,
			AllowedSourceKind: preStatus.Policy.AllowedSourceKind,
			RampSteps:         slices.Clone(preStatus.Experiment.Config.RampSteps),
			MaxTrials:         preStatus.Policy.MaxTrials,
			MaxCostUSD:        preStatus.Policy.MaxCostUSD,
			MaxDurationSec:    preStatus.Policy.MaxDurationSec,
			Receipts:          map[string]StageConfirmation{},
			UpdatedAt:         now,
		}
		r.applyLiveStatusToRecord(&obs, preStatus, now)
		return ReconcileResult{
			Record:        obs,
			Observational: true,
		}, nil
	}

	var (
		out    ReconcileResult
		status = preStatus
	)
	if opts.TriggerEval {
		allowApply, authErr := r.authorizeManagedWriteLocked(ctx, rec, preStatus, true)
		if authErr != nil {
			return ReconcileResult{}, authErr
		}
		if allowApply && (preStatus.Experiment.State == StateRunning || preStatus.Experiment.State == StateBaking) {
			effectiveMinSoak := rec.MinSoakSec
			if opts.MinSoakSec > 0 {
				effectiveMinSoak = opts.MinSoakSec
			}
			applyAllowed := true
			if effectiveMinSoak > 0 {
				elapsedSec := soakElapsedSec(preStatus.Experiment, now)
				if elapsedSec < effectiveMinSoak && !hasHardGuardrailBreach(preStatus.Evaluation) {
					applyAllowed = false
					out.SoakDeferred = true
					out.SoakRemainingSec = effectiveMinSoak - elapsedSec
				}
			}
			if applyAllowed {
				if _, err := r.client.EvaluateExperiments(ctx, EvaluateRequest{
					ExperimentID: expID,
					Actor:        defaultRolloutActor,
					Apply:        true,
				}); err != nil {
					return ReconcileResult{}, fmt.Errorf("tatrix-adapter: scoped evaluate %s: %w", expID, err)
				}
				out.Evaluated = true
				status, err = r.client.GetExperiment(ctx, expID)
				if err != nil {
					return ReconcileResult{}, err
				}
				if err := VerifyStoredConfig(status, want); err != nil {
					return ReconcileResult{}, err
				}
			}
		}
	}

	if rec.Receipts == nil {
		rec.Receipts = map[string]StageConfirmation{}
	}
	r.applyLiveStatusToRecord(&rec, status, now)

	// If Nectere rolled back or killed the experiment (and not already rolled back locally),
	// trigger selective Tatrix rollback invalidation so only dependent children are marked stale.
	isHarmOrRollback := status.Experiment.State == StateRolledBack || status.Experiment.State == StateKilled
	isInconclusive := strings.EqualFold(rec.OutcomeClassification, OutcomeInconclusive)
	if isHarmOrRollback && !isInconclusive && rec.Receipts[StageRollback].Status != "rolled_back" {
		reason := firstNonEmpty(rec.RollbackReason, rollbackReasonFromStatus(status), "nectere_"+status.Experiment.State)
		rep, invalidated, rolled, _, rbErr := r.invokeTatrixRollback(ctx, rec, reason)
		if rbErr != nil {
			return ReconcileResult{}, rbErr
		}
		rec.RollbackReason = reason
		rec.InvalidatedChildren = invalidated
		rec.Receipts[StageRollback] = StageConfirmation{
			Stage:        StageRollback,
			Status:       "rolled_back",
			Actor:        defaultRolloutActor,
			Reference:    status.Experiment.State,
			Notes:        reason,
			TreatmentPct: status.Experiment.TreatmentPct,
			RuntimeEpoch: status.CurrentEpoch.Epoch,
			ConfirmedAt:  now,
		}
		out.TriggeredRollback = rolled
		out.InvalidatedChildren = invalidated
		out.TatrixReport = rep
	}

	rec.UpdatedAt = now
	if err := r.ledger.Put(rec); err != nil {
		return ReconcileResult{}, err
	}
	out.Record = rec
	return out, nil
}

// ReconcileAllActive reconciles every non-terminal managed experiment tracked in
// the local rollout ledger in deterministic ExperimentID order.
func (r *RolloutCoordinator) ReconcileAllActive(ctx context.Context, triggerEval bool) ([]ReconcileResult, error) {
	return r.ReconcileAllActiveWithOptions(ctx, ReconcileOptions{
		TriggerEval: triggerEval,
		MinSoakSec:  0,
	})
}

// ReconcileAllActiveWithOptions reconciles every non-terminal managed experiment
// tracked in the local rollout ledger in deterministic ExperimentID order using opts.
func (r *RolloutCoordinator) ReconcileAllActiveWithOptions(ctx context.Context, opts ReconcileOptions) ([]ReconcileResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ledger, err := r.ledger.Load()
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(ledger.Records))
	for id, rec := range ledger.Records {
		if !rec.IsOwnedByTatrix() {
			continue
		}
		if rec.CurrentState == StateRolledBack || rec.CurrentState == StateKilled {
			continue
		}
		if rec.Receipts[StageFlagCleanup].Status == "confirmed" || rec.Receipts[StageInconclusive].Status == "returned_to_control" {
			continue
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	results := make([]ReconcileResult, 0, len(ids))
	for _, id := range ids {
		res, err := r.ReconcileExperimentWithOptions(ctx, id, opts)
		if err != nil {
			return results, err
		}
		results = append(results, res)
	}
	return results, nil
}

func soakElapsedSec(exp *ExperimentSpec, now time.Time) int64 {
	if exp == nil {
		return 0
	}
	var anchorNs int64
	if exp.State == StateBaking && exp.BakeStartedAtNs > 0 {
		anchorNs = exp.BakeStartedAtNs
	}
	if anchorNs <= 0 && exp.LastTransitionAtNs > 0 {
		anchorNs = exp.LastTransitionAtNs
	}
	if anchorNs <= 0 {
		anchorNs = exp.CreatedAtNs
	}
	if anchorNs <= 0 {
		return 0
	}
	elapsed := (now.UTC().UnixNano() - anchorNs) / int64(time.Second)
	if elapsed < 0 {
		return 0
	}
	return elapsed
}

func hasHardGuardrailBreach(ev *ExperimentEvaluation) bool {
	if ev == nil {
		return false
	}
	act := strings.ToLower(strings.TrimSpace(ev.Action))
	if act != "kill" && act != "roll_back" {
		return false
	}
	for _, b := range ev.GuardrailBreaches {
		trimmed := strings.ToLower(strings.TrimSpace(b))
		if trimmed != "" && !strings.HasPrefix(trimmed, "soft_") {
			return true
		}
	}
	return false
}

// ConfirmCodeFold records the independent code_fold receipt after a Tatrix-managed
// experiment has confirmed bake_graduation, bumping Nectere's runtime epoch with
// the folded commit SHA and runtime version.
func (r *RolloutCoordinator) ConfirmCodeFold(ctx context.Context, experimentID, gitSHA, runtimeVersion, actor string) (ManagedRolloutRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	expID := strings.TrimSpace(experimentID)
	gitSHA = strings.TrimSpace(gitSHA)
	if expID == "" || gitSHA == "" {
		return ManagedRolloutRecord{}, errors.New("tatrix-adapter: experiment_id and git_sha are required for code_fold")
	}
	actor = firstNonEmpty(actor, defaultRolloutActor)

	r.mu.Lock()
	defer r.mu.Unlock()

	rec, ok, err := r.ledger.Get(expID)
	if err != nil {
		return ManagedRolloutRecord{}, err
	}
	if !ok || !rec.IsOwnedByTatrix() {
		return ManagedRolloutRecord{}, fmt.Errorf("%w: %s", ErrExperimentUnowned, expID)
	}
	if grad := rec.Receipts[StageBakeGraduation]; grad.Status != "confirmed" {
		return ManagedRolloutRecord{}, fmt.Errorf("%w: %s requires confirmed %s first", ErrStagePrerequisiteMissing, StageCodeFold, StageBakeGraduation)
	}
	status, err := r.client.GetExperiment(ctx, expID)
	if err != nil {
		return ManagedRolloutRecord{}, err
	}
	if err := VerifyStoredConfig(status, expectationFromRecord(rec)); err != nil {
		return ManagedRolloutRecord{}, err
	}
	if allow, authErr := r.authorizeManagedWriteLocked(ctx, rec, status, false); authErr != nil {
		return ManagedRolloutRecord{}, authErr
	} else if !allow {
		return ManagedRolloutRecord{}, fmt.Errorf("%w: %s is not eligible for code_fold in state %q", ErrHandoffIneligible, expID, status.Experiment.State)
	}

	epResp, err := r.client.BumpRuntimeEpoch(ctx, EpochBumpRequest{
		Reason:                fmt.Sprintf("tatrix code_fold %s (%s)", expID, gitSHA),
		RuntimeVersion:        strings.TrimSpace(runtimeVersion),
		GitSHA:                gitSHA,
		GraduatedExperimentID: expID,
		Actor:                 actor,
	})
	if err != nil {
		return ManagedRolloutRecord{}, fmt.Errorf("tatrix-adapter: bump runtime epoch for code_fold %s: %w", expID, err)
	}

	if err := r.upsertStageReceiptOnNectere(ctx, status, rec.PreserveManualGraduationGate, StageCodeFold, actor); err != nil {
		return ManagedRolloutRecord{}, err
	}

	now := r.nowFn()
	rec.RuntimeEpoch = epResp.Epoch.Epoch
	rec.Receipts[StageCodeFold] = StageConfirmation{
		Stage:        StageCodeFold,
		Status:       "confirmed",
		Actor:        actor,
		Reference:    gitSHA,
		Notes:        strings.TrimSpace(runtimeVersion),
		TreatmentPct: status.Experiment.TreatmentPct,
		RuntimeEpoch: epResp.Epoch.Epoch,
		ConfirmedAt:  now,
	}
	rec.UpdatedAt = now
	if err := r.ledger.Put(rec); err != nil {
		return ManagedRolloutRecord{}, err
	}
	return rec, nil
}

// ConfirmFlagCleanup records the independent flag_cleanup receipt ONLY after
// code_fold has been confirmed, completing all five separate rollout proofs.
func (r *RolloutCoordinator) ConfirmFlagCleanup(ctx context.Context, experimentID, cleanupRef, actor string) (ManagedRolloutRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	expID := strings.TrimSpace(experimentID)
	cleanupRef = strings.TrimSpace(cleanupRef)
	if expID == "" || cleanupRef == "" {
		return ManagedRolloutRecord{}, errors.New("tatrix-adapter: experiment_id and cleanup_ref are required for flag_cleanup")
	}
	actor = firstNonEmpty(actor, defaultRolloutActor)

	r.mu.Lock()
	defer r.mu.Unlock()

	rec, ok, err := r.ledger.Get(expID)
	if err != nil {
		return ManagedRolloutRecord{}, err
	}
	if !ok || !rec.IsOwnedByTatrix() {
		return ManagedRolloutRecord{}, fmt.Errorf("%w: %s", ErrExperimentUnowned, expID)
	}
	if fold := rec.Receipts[StageCodeFold]; fold.Status != "confirmed" {
		return ManagedRolloutRecord{}, fmt.Errorf("%w: %s requires confirmed %s first", ErrStagePrerequisiteMissing, StageFlagCleanup, StageCodeFold)
	}
	status, err := r.client.GetExperiment(ctx, expID)
	if err != nil {
		return ManagedRolloutRecord{}, err
	}
	if err := VerifyStoredConfig(status, expectationFromRecord(rec)); err != nil {
		return ManagedRolloutRecord{}, err
	}
	if allow, authErr := r.authorizeManagedWriteLocked(ctx, rec, status, false); authErr != nil {
		return ManagedRolloutRecord{}, authErr
	} else if !allow {
		return ManagedRolloutRecord{}, fmt.Errorf("%w: %s is not eligible for flag_cleanup in state %q", ErrHandoffIneligible, expID, status.Experiment.State)
	}
	if err := r.upsertStageReceiptOnNectere(ctx, status, rec.PreserveManualGraduationGate, StageFlagCleanup, actor); err != nil {
		return ManagedRolloutRecord{}, err
	}

	now := r.nowFn()
	rec.Receipts[StageFlagCleanup] = StageConfirmation{
		Stage:        StageFlagCleanup,
		Status:       "confirmed",
		Actor:        actor,
		Reference:    cleanupRef,
		TreatmentPct: status.Experiment.TreatmentPct,
		RuntimeEpoch: max(rec.RuntimeEpoch, status.CurrentEpoch.Epoch),
		ConfirmedAt:  now,
	}
	rec.UpdatedAt = now
	if err := r.ledger.Put(rec); err != nil {
		return ManagedRolloutRecord{}, err
	}
	return rec, nil
}

// RollbackExperiment stops treatment on Nectere (0% + rolled_back), invokes
// selective Ada Tatrix CAS rollback invalidation so ONLY dependent downstream
// children are marked stale (preserving independent sibling wins and receipts),
// and persists the rollback receipt in the durable ledger.
func (r *RolloutCoordinator) RollbackExperiment(ctx context.Context, experimentID, reason, actor string) (RollbackResult, error) {
	return r.RollbackExperimentWithTarget(ctx, experimentID, "", reason, actor)
}

// RollbackExperimentWithTarget performs RollbackExperiment and falls back to
// targetPinOrNode for selective Tatrix CAS rollback when experimentID has no
// prior NodeID or CandidatePin in the local rollout ledger.
func (r *RolloutCoordinator) RollbackExperimentWithTarget(ctx context.Context, experimentID, targetPinOrNode, reason, actor string) (RollbackResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	expID := strings.TrimSpace(experimentID)
	if expID == "" {
		return RollbackResult{}, errors.New("tatrix-adapter: experiment_id is required")
	}
	reason = firstNonEmpty(reason, "operator_rollback")
	actor = firstNonEmpty(actor, defaultRolloutActor)

	r.mu.Lock()
	defer r.mu.Unlock()
	return r.rollbackLocked(ctx, expID, strings.TrimSpace(targetPinOrNode), reason, actor)
}

// SupersedeExperiment rolls back oldExperimentID (restoring control on Nectere
// and selectively invalidating only affected Tatrix descendants), records the
// supersession link, and idempotently launches replacement at 10%.
func (r *RolloutCoordinator) SupersedeExperiment(ctx context.Context, oldExperimentID string, replacement LaunchRequest, reason string) (SupersedeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := validateLaunchRequest(replacement); err != nil {
		return SupersedeResult{}, err
	}
	reason = firstNonEmpty(reason, "superseded_by_new_candidate")
	rb, err := r.RollbackExperiment(ctx, oldExperimentID, reason, firstNonEmpty(replacement.Creator, defaultRolloutActor))
	if err != nil {
		return SupersedeResult{}, err
	}
	launched, err := r.LaunchExperiment(ctx, replacement)
	if err != nil {
		return SupersedeResult{Rollback: rb}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if oldRec, ok, gErr := r.ledger.Get(oldExperimentID); gErr == nil && ok {
		oldRec.SupersededBy = launched.Record.ExperimentID
		oldRec.UpdatedAt = r.nowFn()
		if pErr := r.ledger.Put(oldRec); pErr != nil {
			return SupersedeResult{Rollback: rb, Launch: launched}, pErr
		}
		rb.Record = oldRec
	}
	return SupersedeResult{
		Rollback: rb,
		Launch:   launched,
	}, nil
}

func (r *RolloutCoordinator) rollbackLocked(ctx context.Context, expID, fallbackTarget, reason, actor string) (RollbackResult, error) {
	rec, exists, err := r.ledger.Get(expID)
	if err != nil {
		return RollbackResult{}, err
	}
	if !exists {
		rec = ManagedRolloutRecord{
			ExperimentID: expID,
			Receipts:     map[string]StageConfirmation{},
		}
	}
	if rec.Receipts == nil {
		rec.Receipts = map[string]StageConfirmation{}
	}
	if rec.CandidatePin == "" && rec.NodeID == "" && fallbackTarget != "" {
		rec.NodeID = fallbackTarget
	}

	zero := 0
	var nectereEpoch int64
	if pctResp, err := r.client.SetExperimentPct(ctx, expID, SetPctRequest{
		TreatmentPct: &zero,
		Reason:       reason,
		Actor:        actor,
	}); err != nil {
		return RollbackResult{}, fmt.Errorf("tatrix-adapter: set pct=0 on rollback for %s: %w", expID, err)
	} else if pctResp.Experiment != nil {
		nectereEpoch = pctResp.Experiment.RuntimeEpoch
	}

	if stResp, err := r.client.SetExperimentState(ctx, expID, SetStateRequest{
		State:  StateRolledBack,
		Reason: reason,
		Actor:  actor,
	}); err != nil {
		return RollbackResult{}, fmt.Errorf("tatrix-adapter: set state=rolled_back for %s: %w", expID, err)
	} else if stResp.Experiment != nil {
		nectereEpoch = max(nectereEpoch, stResp.Experiment.RuntimeEpoch)
	}

	rep, invalidated, rolled, skipped, err := r.invokeTatrixRollback(ctx, rec, reason)
	if err != nil {
		return RollbackResult{}, err
	}

	now := r.nowFn()
	rec.CurrentState = StateRolledBack
	rec.CurrentPct = 0
	if nectereEpoch > 0 {
		rec.RuntimeEpoch = nectereEpoch
	}
	rec.RollbackReason = reason
	rec.InvalidatedChildren = invalidated
	rec.Receipts[StageRollback] = StageConfirmation{
		Stage:        StageRollback,
		Status:       "rolled_back",
		Actor:        actor,
		Reference:    firstNonEmpty(rec.CandidatePin, rec.NodeID, expID),
		Notes:        reason,
		TreatmentPct: 0,
		RuntimeEpoch: rec.RuntimeEpoch,
		ConfirmedAt:  now,
	}
	rec.UpdatedAt = now
	if err := r.ledger.Put(rec); err != nil {
		return RollbackResult{}, err
	}
	return RollbackResult{
		Record:                rec,
		NectereRolledBack:     true,
		TatrixRolledBack:      rolled,
		TatrixRollbackSkipped: skipped,
		InvalidatedChildren:   invalidated,
		TatrixReport:          rep,
	}, nil
}

func (r *RolloutCoordinator) invokeTatrixRollback(
	ctx context.Context,
	rec ManagedRolloutRecord,
	reason string,
) (report *coretatrix.Report, invalidated []string, rolled bool, skipped bool, err error) {
	target := firstNonEmpty(rec.CandidatePin, rec.NodeID)
	if target == "" {
		return nil, nil, false, true, nil
	}
	rep, rbErr := r.rollbackFn(ctx, r.stateDir, target, reason)
	if rbErr != nil {
		if errors.Is(rbErr, coretatrix.ErrRollbackFailed) || strings.Contains(rbErr.Error(), "no campaign state found") {
			return nil, nil, false, true, nil
		}
		return nil, nil, false, false, fmt.Errorf("tatrix-adapter: selective tatrix rollback for %q: %w", target, rbErr)
	}
	invalidated = collectStaleChildren(rep, rec.NodeID)
	repCopy := rep
	return &repCopy, invalidated, true, false, nil
}

func collectStaleChildren(rep coretatrix.Report, rolledNodeID string) []string {
	staleSet := map[string]struct{}{}
	for _, e := range rep.Entries {
		if e.StaleReason != "" && e.ID != rolledNodeID {
			staleSet[e.ID] = struct{}{}
		}
	}
	for _, tn := range rep.LiveTree {
		if (tn.Stale || tn.StaleReason != "") && tn.ID != rolledNodeID {
			staleSet[tn.ID] = struct{}{}
		}
	}
	out := make([]string, 0, len(staleSet))
	for id := range staleSet {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

func (r *RolloutCoordinator) upsertStageReceiptOnNectere(ctx context.Context, status ExperimentStatusResponse, preserveManualGate bool, stage, actor string) error {
	exp := status.Experiment
	pol := status.Policy
	reqApproval := preserveManualGate
	cfgCopy := exp.Config
	cfgCopy.RequireApprovalForGraduate = &reqApproval
	bStart, bEnd := exp.BucketStart, exp.BucketEnd
	_, err := r.client.UpsertExperiment(ctx, ExperimentUpsertRequest{
		ExperimentID:      exp.ID,
		FlagKey:           exp.FlagKey,
		Layer:             exp.Layer,
		LayerMode:         exp.LayerMode,
		Salt:              exp.Salt,
		State:             exp.State,
		Description:       exp.Description,
		Owner:             firstNonEmpty(exp.Owner, pol.Creator),
		PrimaryMetric:     exp.PrimaryMetric,
		ManagedBy:         pol.ManagedBy,
		Creator:           firstNonEmpty(pol.Creator, actor),
		PolicyRev:         pol.PolicyRev,
		AllowedSourceKind: pol.AllowedSourceKind,
		RolloutStage:      stage,
		Config:            &cfgCopy,
		BucketStart:       &bStart,
		BucketEnd:         &bEnd,
		MaxCostUSD:        pol.MaxCostUSD,
		MaxDurationSec:    pol.MaxDurationSec,
		MaxTrials:         pol.MaxTrials,
		TreatmentPct:      exp.TreatmentPct,
	})
	if err != nil {
		return fmt.Errorf("tatrix-adapter: record %s receipt on nectere for %s: %w", stage, exp.ID, err)
	}
	return nil
}

func (r *RolloutCoordinator) mergeStatusIntoRecordLocked(
	req LaunchRequest,
	expID, layer, layerMode, primaryMetric string,
	rampSteps []int,
	status ExperimentStatusResponse,
	reconciled bool,
) ManagedRolloutRecord {
	now := r.nowFn()
	existing, ok, _ := r.ledger.Get(expID)
	var rec ManagedRolloutRecord
	if ok && existing.IsLaunchedByTatrix() {
		// Preserve all immutable identity fields & historical receipts from the confirmed record.
		rec = cloneRolloutRecord(existing)
		rec.UpdatedAt = now
	} else {
		rec = ManagedRolloutRecord{
			ExperimentID:       expID,
			Campaign:           strings.TrimSpace(req.Campaign),
			NodeID:             strings.TrimSpace(req.NodeID),
			FlagKey:            strings.TrimSpace(req.FlagKey),
			Layer:              layer,
			LayerMode:          layerMode,
			PrimaryMetric:      primaryMetric,
			OwnershipMode:      OwnershipModeManagedTatrix,
			AcquisitionMode:    AcquisitionModeLaunch,
			PinnedConfigDigest: ConfigDigest(*status.Experiment),
			HypothesisVersion:  max(req.HypothesisVersion, 1),
			CandidateDigest:    strings.TrimSpace(req.CandidateDigest),
			BaselineDigest:     strings.TrimSpace(req.BaselineDigest),
			CandidatePin:       strings.TrimSpace(req.CandidatePin),
			RollbackRef:        strings.TrimSpace(req.RollbackRef),
			Creator:            strings.TrimSpace(req.Creator),
			PolicyRev:          strings.TrimSpace(req.PolicyRev),
			AllowedSourceKind:  firstNonEmpty(strings.ToLower(strings.TrimSpace(req.AllowedSourceKind)), SourceKindProduct),
			RampSteps:          slices.Clone(rampSteps),
			MaxTrials:          req.MaxTrials,
			MaxCostUSD:         req.MaxCostUSD,
			MaxDurationSec:     req.MaxDurationSec,
			BakeHours:          req.BakeHours,
			BakeMinTrials:      req.BakeMinTrials,
			MinTrialsPerArm:    req.MinTrialsPerArm,
			CooldownSec:        req.CooldownSec,
			MinSoakSec:         req.MinSoakSec,
			Receipts:           map[string]StageConfirmation{},
			UpdatedAt:          now,
		}
		if ok {
			maps.Copy(rec.Receipts, existing.Receipts)
			if rec.CandidatePin == "" {
				rec.CandidatePin = existing.CandidatePin
			}
		}
	}
	if rec.OwnershipMode == "" {
		rec.OwnershipMode = OwnershipModeManagedTatrix
	}
	if rec.AcquisitionMode == "" {
		rec.AcquisitionMode = AcquisitionModeLaunch
	}
	if rec.PinnedConfigDigest == "" && status.Experiment != nil {
		rec.PinnedConfigDigest = ConfigDigest(*status.Experiment)
	}
	if rec.Receipts == nil {
		rec.Receipts = map[string]StageConfirmation{}
	}
	notes := "staged paused at 0%, verified exact config/scope, activated to 10% and re-verified"
	if reconciled {
		notes = "reconciled existing experiment before create; " + notes
	}
	rec.CurrentState = status.Experiment.State
	rec.CurrentPct = status.Experiment.TreatmentPct
	rec.RuntimeEpoch = max(rec.RuntimeEpoch, max(status.CurrentEpoch.Epoch, status.Experiment.RuntimeEpoch))
	if existingReg, hasReg := rec.Receipts[StageRegistration]; !hasReg || existingReg.Status != "confirmed" {
		rec.Receipts[StageRegistration] = StageConfirmation{
			Stage:        StageRegistration,
			Status:       "confirmed",
			Actor:        firstNonEmpty(status.Policy.Creator, req.Creator),
			Reference:    firstNonEmpty(status.Policy.PolicyRev, req.PolicyRev),
			Notes:        notes,
			TreatmentPct: status.Experiment.TreatmentPct,
			RuntimeEpoch: rec.RuntimeEpoch,
			ConfirmedAt:  now,
		}
	}
	if reconciled {
		r.applyLiveStatusToRecord(&rec, status, now)
	}
	return rec
}

func (r *RolloutCoordinator) applyLiveStatusToRecord(rec *ManagedRolloutRecord, status ExperimentStatusResponse, now time.Time) {
	exp := status.Experiment
	pol := status.Policy
	rec.CurrentState = exp.State
	rec.CurrentPct = exp.TreatmentPct
	rec.RuntimeEpoch = max(rec.RuntimeEpoch, max(status.CurrentEpoch.Epoch, exp.RuntimeEpoch))
	if pol != nil {
		if pol.OutcomeClassification != "" {
			rec.OutcomeClassification = pol.OutcomeClassification
		}
		if pol.ExpiryReason != "" {
			rec.ExpiryReason = pol.ExpiryReason
		}
	}
	if status.Evaluation != nil {
		if status.Evaluation.OutcomeClassification != "" {
			rec.OutcomeClassification = status.Evaluation.OutcomeClassification
		}
		if status.Evaluation.ExpiryReason != "" {
			rec.ExpiryReason = status.Evaluation.ExpiryReason
		}
	}

	// Never fabricate StageRegistration here: launched records persist registration
	// explicitly on CommitLaunch, while adopted existing studies carry StageOwnershipHandoff.

	observedPcts := appendUniqueSortedPcts(rec.Receipts[StageTrafficRamp].ObservedPcts, exp.TreatmentPct)
	for _, tr := range status.Transitions {
		if tr.ToPct > 0 {
			observedPcts = appendUniqueSortedPcts(observedPcts, tr.ToPct)
		}
	}
	hasRampProgress := exp.TreatmentPct > defaultInitialPct || containsPctAbove(observedPcts, defaultInitialPct)
	if hasRampProgress && status.OpenGaps == 0 {
		rampStatus := "ramping"
		if exp.TreatmentPct >= 100 || slices.Contains(observedPcts, 100) {
			rampStatus = "confirmed"
		}
		rec.Receipts[StageTrafficRamp] = StageConfirmation{
			Stage:        StageTrafficRamp,
			Status:       rampStatus,
			Actor:        defaultRolloutActor,
			Reference:    fmt.Sprintf("pct=%d", exp.TreatmentPct),
			TreatmentPct: exp.TreatmentPct,
			ObservedPcts: observedPcts,
			RuntimeEpoch: rec.RuntimeEpoch,
			ConfirmedAt:  now,
		}
	}

	if status.OpenGaps == 0 {
		switch exp.State {
		case StateBaking:
			if cur := rec.Receipts[StageBakeGraduation]; cur.Status != "confirmed" {
				rec.Receipts[StageBakeGraduation] = StageConfirmation{
					Stage:        StageBakeGraduation,
					Status:       "baking",
					Actor:        defaultRolloutActor,
					TreatmentPct: exp.TreatmentPct,
					RuntimeEpoch: rec.RuntimeEpoch,
					ConfirmedAt:  now,
				}
			}
		case StateGraduated:
			if exp.TreatmentPct >= 100 {
				rec.OutcomeClassification = OutcomeWin
				var ref string
				if pol != nil {
					ref = pol.PolicyRev
				}
				rec.Receipts[StageBakeGraduation] = StageConfirmation{
					Stage:        StageBakeGraduation,
					Status:       "confirmed",
					Actor:        defaultRolloutActor,
					Reference:    ref,
					Notes:        "graduated at 100% with zero open telemetry gaps",
					TreatmentPct: exp.TreatmentPct,
					RuntimeEpoch: rec.RuntimeEpoch,
					ConfirmedAt:  now,
				}
			}
		}
	}

	if strings.EqualFold(rec.OutcomeClassification, OutcomeInconclusive) {
		rec.Receipts[StageInconclusive] = StageConfirmation{
			Stage:        StageInconclusive,
			Status:       "returned_to_control",
			Actor:        defaultRolloutActor,
			Reference:    rec.ExpiryReason,
			Notes:        "bounded no-win expiry returned to control as inconclusive",
			TreatmentPct: exp.TreatmentPct,
			RuntimeEpoch: rec.RuntimeEpoch,
			ConfirmedAt:  now,
		}
	}
}

func rollbackReasonFromStatus(status ExperimentStatusResponse) string {
	if status.Evaluation != nil && strings.TrimSpace(status.Evaluation.Reason) != "" {
		return status.Evaluation.Reason
	}
	for i := len(status.Transitions) - 1; i >= 0; i-- {
		if r := strings.TrimSpace(status.Transitions[i].Reason); r != "" {
			return r
		}
	}
	return ""
}

// hasPriorActivation reports whether Nectere's transition history or rollout
// stage metadata shows that this experiment was already activated previously
// (so a current paused state reflects a subsequent operator pause rather than
// an interrupted initial staging).
func hasPriorActivation(status ExperimentStatusResponse) bool {
	for _, tr := range status.Transitions {
		if tr.ToState == StateRunning || tr.FromState == StateRunning ||
			tr.ToState == StateBaking || tr.FromState == StateBaking ||
			tr.ToState == StateGraduated || tr.FromState == StateGraduated {
			return true
		}
	}
	if status.Policy != nil {
		if reg, ok := status.Policy.RolloutStages[StageRegistration]; ok && reg.Status == "confirmed" && reg.TreatmentPct >= defaultInitialPct {
			return true
		}
	}
	return false
}

func appendUniqueSortedPcts(existing []int, pct int) []int {
	if pct <= 0 {
		return slices.Clone(existing)
	}
	out := slices.Clone(existing)
	if !slices.Contains(out, pct) {
		out = append(out, pct)
	}
	slices.Sort(out)
	return out
}

func containsPctAbove(pcts []int, threshold int) bool {
	for _, p := range pcts {
		if p > threshold {
			return true
		}
	}
	return false
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
