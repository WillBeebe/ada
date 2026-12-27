package tatrix

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// FiveStages enumerates the five distinct lifecycle phases for newly launched
// experiments that must each carry an independent confirmation receipt (no
// single receipt proves all five).
var FiveStages = []string{
	StageRegistration,
	StageTrafficRamp,
	StageBakeGraduation,
	StageCodeFold,
	StageFlagCleanup,
}

// ExperimentKey derives a deterministic, bounded Nectere experiment_id keyed by
// (campaign, nodeID, hypothesisVersion, candidateDigest, baselineDigest) so
// reconciliation before retry can look up the exact experiment and never start
// a duplicate copy after an ambiguous response.
func ExperimentKey(campaign, nodeID string, hypothesisVersion int, candidateDigest, baselineDigest string) string {
	if hypothesisVersion <= 0 {
		hypothesisVersion = 1
	}
	h := sha256.New()
	fmt.Fprintf(h, "ada.tatrix.exp/v1\x00%s\x00%s\x00%d\x00%s\x00%s",
		strings.TrimSpace(campaign),
		strings.TrimSpace(nodeID),
		hypothesisVersion,
		strings.TrimSpace(candidateDigest),
		strings.TrimSpace(baselineDigest),
	)
	sum := hex.EncodeToString(h.Sum(nil))[:12]
	cleanNode := strings.ToLower(sanitizeIdentifier(nodeID))
	if len(cleanNode) > 24 {
		cleanNode = cleanNode[:24]
	}
	if cleanNode == "" {
		cleanNode = "node"
	}
	return fmt.Sprintf("tatrix-%s-v%d-%s", cleanNode, hypothesisVersion, sum)
}

func sanitizeIdentifier(raw string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(raw) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	return strings.Trim(b.String(), "-")
}

// StageConfirmation records one independent rollout stage receipt.
type StageConfirmation struct {
	Stage        string    `json:"stage"`
	Status       string    `json:"status"` // "confirmed" | "ramping" | "baking" | "returned_to_control" | "rolled_back"
	Actor        string    `json:"actor,omitempty"`
	Reference    string    `json:"reference,omitempty"`
	Notes        string    `json:"notes,omitempty"`
	TreatmentPct int       `json:"treatment_pct,omitempty"`
	ObservedPcts []int     `json:"observed_pcts,omitempty"`
	RuntimeEpoch int64     `json:"runtime_epoch,omitempty"`
	ConfirmedAt  time.Time `json:"confirmed_at"`
}

// QuiesceReceipt is the verifiable proof returned by a host exclusivity boundary
// confirming that the prior controller is quiesced and Tatrix holds sole write ownership.
type QuiesceReceipt struct {
	ExperimentID     string    `json:"experiment_id"`
	PriorController  string    `json:"prior_controller"`
	PriorQuiesced    bool      `json:"prior_quiesced"`
	SoleOwner        string    `json:"sole_owner"`
	ExclusivityToken string    `json:"exclusivity_token,omitempty"`
	VerifiedEpoch    int64     `json:"verified_epoch"`
	VerifiedAt       time.Time `json:"verified_at"`
	QuiescedSources  []string  `json:"quiesced_sources,omitempty"`
	UnverifiedReason string    `json:"unverified_reason,omitempty"`
}

// OwnershipHandoffRecord records immutable provenance for an existing Nectere
// study adopted via explicit ownership handoff (distinct from a new launch).
type OwnershipHandoffRecord struct {
	PriorController           string         `json:"prior_controller"`
	PriorControllerConsentRef string         `json:"prior_controller_consent_ref"`
	OperatorGrantRef          string         `json:"operator_grant_ref"`
	RollbackOwner             string         `json:"rollback_owner"`
	RollbackRef               string         `json:"rollback_ref"`
	PinnedConfigDigest        string         `json:"pinned_config_digest"`
	PinnedRuntimeEpoch        int64          `json:"pinned_runtime_epoch"`
	PreHandoffState           string         `json:"pre_handoff_state"`
	PreHandoffPct             int            `json:"pre_handoff_pct"`
	PreHandoffSnapshotSHA256  string         `json:"pre_handoff_snapshot_sha256"`
	PostHandoffSnapshotSHA256 string         `json:"post_handoff_snapshot_sha256"`
	ReconciledPendingActions  []string       `json:"reconciled_pending_actions,omitempty"`
	QuiesceReceipt            QuiesceReceipt `json:"quiesce_receipt"`
	ExclusivityVerified       bool           `json:"exclusivity_verified"`
	AdoptedAt                 time.Time      `json:"adopted_at"`
}

// ManagedRolloutRecord is the durable local tracking record for one Nectere
// experiment managed under Ada Tatrix standing authorization or verified handoff.
type ManagedRolloutRecord struct {
	ExperimentID                 string                       `json:"experiment_id"`
	Campaign                     string                       `json:"campaign"`
	NodeID                       string                       `json:"node_id"`
	FlagKey                      string                       `json:"flag_key"`
	Layer                        string                       `json:"layer"`
	LayerMode                    string                       `json:"layer_mode"`
	PrimaryMetric                string                       `json:"primary_metric"`
	OwnershipMode                string                       `json:"ownership_mode,omitempty"`
	AcquisitionMode              string                       `json:"acquisition_mode,omitempty"`
	LaunchGrantRef               string                       `json:"launch_grant_ref,omitempty"`
	PreserveManualGraduationGate bool                         `json:"preserve_manual_graduation_gate,omitempty"`
	PinnedConfigDigest           string                       `json:"pinned_config_digest,omitempty"`
	Handoff                      *OwnershipHandoffRecord      `json:"handoff,omitempty"`
	HypothesisVersion            int                          `json:"hypothesis_version"`
	CandidateDigest              string                       `json:"candidate_digest"`
	BaselineDigest               string                       `json:"baseline_digest"`
	CandidatePin                 string                       `json:"candidate_pin,omitempty"`
	RollbackRef                  string                       `json:"rollback_ref"`
	Creator                      string                       `json:"creator"`
	PolicyRev                    string                       `json:"policy_rev"`
	AllowedSourceKind            string                       `json:"allowed_source_kind,omitempty"`
	RampSteps                    []int                        `json:"ramp_steps,omitempty"`
	MaxTrials                    int                          `json:"max_trials,omitempty"`
	MaxCostUSD                   float64                      `json:"max_cost_usd,omitempty"`
	MaxDurationSec               int64                        `json:"max_duration_sec,omitempty"`
	BakeHours                    float64                      `json:"bake_hours,omitempty"`
	BakeMinTrials                int                          `json:"bake_min_trials,omitempty"`
	MinTrialsPerArm              int                          `json:"min_trials_per_arm,omitempty"`
	CooldownSec                  int64                        `json:"cooldown_sec,omitempty"`
	MinSoakSec                   int64                        `json:"min_soak_sec,omitempty"`
	CurrentState                 string                       `json:"current_state"`
	CurrentPct                   int                          `json:"current_pct"`
	RuntimeEpoch                 int64                        `json:"runtime_epoch"`
	OutcomeClassification        string                       `json:"outcome_classification,omitempty"`
	ExpiryReason                 string                       `json:"expiry_reason,omitempty"`
	SupersededBy                 string                       `json:"superseded_by,omitempty"`
	RollbackReason               string                       `json:"rollback_reason,omitempty"`
	InvalidatedChildren          []string                     `json:"invalidated_children,omitempty"`
	Receipts                     map[string]StageConfirmation `json:"receipts"`
	UpdatedAt                    time.Time                    `json:"updated_at"`
}

// IsLaunchedByTatrix reports whether rec has a confirmed local launch
// StageRegistration receipt.
func (r ManagedRolloutRecord) IsLaunchedByTatrix() bool {
	return r.Receipts[StageRegistration].Status == "confirmed"
}

// IsAdoptedByHandoff reports whether rec holds a verified explicit ownership
// handoff receipt with recorded grants and exclusivity proof (without
// fabricating a StageRegistration launch receipt).
func (r ManagedRolloutRecord) IsAdoptedByHandoff() bool {
	return r.AcquisitionMode == AcquisitionModeHandoff &&
		r.OwnershipMode == OwnershipModeManagedTatrix &&
		r.Receipts[StageOwnershipHandoff].Status == "confirmed" &&
		r.Handoff != nil &&
		r.Handoff.ExclusivityVerified &&
		strings.TrimSpace(r.Handoff.OperatorGrantRef) != "" &&
		strings.TrimSpace(r.Handoff.PriorControllerConsentRef) != "" &&
		strings.TrimSpace(r.Handoff.RollbackOwner) != "" &&
		strings.TrimSpace(r.Handoff.RollbackRef) != "" &&
		strings.TrimSpace(r.Handoff.PinnedConfigDigest) != "" &&
		r.Handoff.PinnedRuntimeEpoch > 0 &&
		r.Handoff.QuiesceReceipt.PriorQuiesced &&
		strings.TrimSpace(r.Handoff.QuiesceReceipt.ExclusivityToken) != ""
}

// IsOwnedByTatrix reports whether this rollout ledger holds verified ownership
// of the experiment via either a confirmed local launch OR a verified explicit
// ownership handoff. Observe-only, pending, or foreign records return false.
func (r ManagedRolloutRecord) IsOwnedByTatrix() bool {
	return r.IsLaunchedByTatrix() || r.IsAdoptedByHandoff()
}

// EffectiveOwnershipMode returns the canonical ownership mode for rec.
func (r ManagedRolloutRecord) EffectiveOwnershipMode() string {
	if m := strings.TrimSpace(r.OwnershipMode); m != "" {
		return m
	}
	if r.IsOwnedByTatrix() {
		return OwnershipModeManagedTatrix
	}
	return OwnershipModeObserveOnly
}

// VerifiedLifecycleStages reports the confirmation state of each of the five
// independent stages (registration, traffic_ramp, bake_graduation, code_fold,
// flag_cleanup). Adopted existing studies never fabricate registration.
func (r ManagedRolloutRecord) VerifiedLifecycleStages() map[string]bool {
	out := make(map[string]bool, len(FiveStages))
	for _, stage := range FiveStages {
		rec, ok := r.Receipts[stage]
		out[stage] = ok && rec.Status == "confirmed"
	}
	return out
}

// PendingLaunchIntent records durable local intent for a staged launch that
// has not yet completed post-activation verification and confirmation.
// It pins all immutable launch identity fields separately from RolloutLedger.Records
// so failed staging never pollutes confirmed rollout records and retries can
// verify exact identity and distinguish interrupted launches from operator pauses.
type PendingLaunchIntent struct {
	ExperimentID       string    `json:"experiment_id"`
	Campaign           string    `json:"campaign"`
	NodeID             string    `json:"node_id"`
	FlagKey            string    `json:"flag_key"`
	Layer              string    `json:"layer"`
	LayerMode          string    `json:"layer_mode"`
	PrimaryMetric      string    `json:"primary_metric"`
	HypothesisVersion  int       `json:"hypothesis_version"`
	CandidateDigest    string    `json:"candidate_digest"`
	BaselineDigest     string    `json:"baseline_digest"`
	CandidatePin       string    `json:"candidate_pin,omitempty"`
	RollbackRef        string    `json:"rollback_ref"`
	Creator            string    `json:"creator"`
	PolicyRev          string    `json:"policy_rev"`
	AllowedSourceKind  string    `json:"allowed_source_kind,omitempty"`
	LaunchGrantRef     string    `json:"launch_grant_ref,omitempty"`
	StagedVerified     bool      `json:"staged_verified,omitempty"`
	StagedConfigDigest string    `json:"staged_config_digest,omitempty"`
	StagedRuntimeEpoch int64     `json:"staged_runtime_epoch,omitempty"`
	StagedVerifiedAt   time.Time `json:"staged_verified_at,omitempty"`
	RampSteps          []int     `json:"ramp_steps,omitempty"`
	MaxTrials          int       `json:"max_trials,omitempty"`
	MaxCostUSD         float64   `json:"max_cost_usd,omitempty"`
	MaxDurationSec     int64     `json:"max_duration_sec,omitempty"`
	BakeHours          float64   `json:"bake_hours,omitempty"`
	BakeMinTrials      int       `json:"bake_min_trials,omitempty"`
	MinTrialsPerArm    int       `json:"min_trials_per_arm,omitempty"`
	CooldownSec        int64     `json:"cooldown_sec,omitempty"`
	CreatedAt          time.Time `json:"created_at"`
}

// PendingHandoffIntent records durable in-flight handoff state separately from
// RolloutLedger.Records so an interrupted handoff never claims ownership until
// quiescence, sole ownership, and zero-traffic-change read-back all succeed,
// while retries after ambiguous 5xx timeouts can safely reconcile without duplicate mutations.
type PendingHandoffIntent struct {
	ExperimentID                 string          `json:"experiment_id"`
	Campaign                     string          `json:"campaign"`
	NodeID                       string          `json:"node_id"`
	PriorController              string          `json:"prior_controller"`
	PriorControllerConsentRef    string          `json:"prior_controller_consent_ref"`
	OperatorGrantRef             string          `json:"operator_grant_ref"`
	RollbackOwner                string          `json:"rollback_owner"`
	RollbackRef                  string          `json:"rollback_ref"`
	PinnedConfigDigest           string          `json:"pinned_config_digest"`
	PinnedRuntimeEpoch           int64           `json:"pinned_runtime_epoch"`
	Creator                      string          `json:"creator"`
	PolicyRev                    string          `json:"policy_rev"`
	PreHandoffState              string          `json:"pre_handoff_state"`
	PreHandoffPct                int             `json:"pre_handoff_pct"`
	PreHandoffBucketStart        int             `json:"pre_handoff_bucket_start"`
	PreHandoffBucketEnd          int             `json:"pre_handoff_bucket_end"`
	PreHandoffSalt               string          `json:"pre_handoff_salt,omitempty"`
	PreHandoffCreatedAtNs        int64           `json:"pre_handoff_created_at_ns"`
	PreHandoffLastTransitionAtNs int64           `json:"pre_handoff_last_transition_at_ns"`
	PreHandoffSnapshotSHA256     string          `json:"pre_handoff_snapshot_sha256"`
	PreserveManualGraduationGate bool            `json:"preserve_manual_graduation_gate,omitempty"`
	ReconciledPendingActions     []string        `json:"reconciled_pending_actions,omitempty"`
	QuiesceReceipt               *QuiesceReceipt `json:"quiesce_receipt,omitempty"`
	CreatedAt                    time.Time       `json:"created_at"`
}

// RolloutLedger is persisted atomically under <stateDir>/nectere_rollout_ledger.json.
type RolloutLedger struct {
	Version         int                             `json:"version"`
	Records         map[string]ManagedRolloutRecord `json:"records"`
	PendingLaunches map[string]PendingLaunchIntent  `json:"pending_launches,omitempty"`
	PendingHandoffs map[string]PendingHandoffIntent `json:"pending_handoffs,omitempty"`
}

// RolloutLedgerStore provides concurrency-safe atomic persistence for managed rollouts.
type RolloutLedgerStore struct {
	mu   sync.Mutex
	path string
}

// NewRolloutLedgerStore creates a durable ledger store under stateDir.
func NewRolloutLedgerStore(stateDir string) (*RolloutLedgerStore, error) {
	dir := strings.TrimSpace(stateDir)
	if dir == "" {
		return nil, errors.New("tatrix-adapter: rollout ledger requires non-empty stateDir")
	}
	return &RolloutLedgerStore{
		path: filepath.Join(dir, "nectere_rollout_ledger.json"),
	}, nil
}

// Load reads the current ledger snapshot from disk.
func (s *RolloutLedgerStore) Load() (RolloutLedger, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loadLocked()
}

// Get returns a single managed rollout record by experiment ID.
func (s *RolloutLedgerStore) Get(experimentID string) (ManagedRolloutRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ledger, err := s.loadLocked()
	if err != nil {
		return ManagedRolloutRecord{}, false, err
	}
	rec, ok := ledger.Records[strings.TrimSpace(experimentID)]
	if !ok {
		return ManagedRolloutRecord{}, false, nil
	}
	return cloneRolloutRecord(rec), true, nil
}

// Put atomically stores rec in the durable ledger.
func (s *RolloutLedgerStore) Put(rec ManagedRolloutRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ledger, err := s.loadLocked()
	if err != nil {
		return err
	}
	ledger.Records[rec.ExperimentID] = cloneRolloutRecord(rec)
	return atomicWriteJSON(s.path, ledger)
}

// CommitLaunch atomically records a confirmed launched experiment in Records
// and removes its PendingLaunchIntent in a single atomic file write.
func (s *RolloutLedgerStore) CommitLaunch(rec ManagedRolloutRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ledger, err := s.loadLocked()
	if err != nil {
		return err
	}
	ledger.Records[rec.ExperimentID] = cloneRolloutRecord(rec)
	delete(ledger.PendingLaunches, rec.ExperimentID)
	return atomicWriteJSON(s.path, ledger)
}

// CommitHandoff atomically records a verified explicit ownership handoff in
// Records and removes its PendingHandoffIntent in a single atomic file write.
func (s *RolloutLedgerStore) CommitHandoff(rec ManagedRolloutRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ledger, err := s.loadLocked()
	if err != nil {
		return err
	}
	ledger.Records[rec.ExperimentID] = cloneRolloutRecord(rec)
	delete(ledger.PendingHandoffs, rec.ExperimentID)
	return atomicWriteJSON(s.path, ledger)
}

// GetPendingLaunch returns any open pending launch intent for experimentID.
func (s *RolloutLedgerStore) GetPendingLaunch(experimentID string) (PendingLaunchIntent, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ledger, err := s.loadLocked()
	if err != nil {
		return PendingLaunchIntent{}, false, err
	}
	intent, ok := ledger.PendingLaunches[strings.TrimSpace(experimentID)]
	if !ok {
		return PendingLaunchIntent{}, false, nil
	}
	intent.RampSteps = slices.Clone(intent.RampSteps)
	return intent, true, nil
}

// PutPendingLaunch atomically persists pending launch intent before staging.
func (s *RolloutLedgerStore) PutPendingLaunch(intent PendingLaunchIntent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ledger, err := s.loadLocked()
	if err != nil {
		return err
	}
	if ledger.PendingLaunches == nil {
		ledger.PendingLaunches = map[string]PendingLaunchIntent{}
	}
	intent.RampSteps = slices.Clone(intent.RampSteps)
	ledger.PendingLaunches[intent.ExperimentID] = intent
	return atomicWriteJSON(s.path, ledger)
}

// ClearPendingLaunch atomically removes any pending launch intent for experimentID.
func (s *RolloutLedgerStore) ClearPendingLaunch(experimentID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ledger, err := s.loadLocked()
	if err != nil {
		return err
	}
	id := strings.TrimSpace(experimentID)
	if _, ok := ledger.PendingLaunches[id]; !ok {
		return nil
	}
	delete(ledger.PendingLaunches, id)
	return atomicWriteJSON(s.path, ledger)
}

// GetPendingHandoff returns any open pending handoff intent for experimentID.
func (s *RolloutLedgerStore) GetPendingHandoff(experimentID string) (PendingHandoffIntent, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ledger, err := s.loadLocked()
	if err != nil {
		return PendingHandoffIntent{}, false, err
	}
	intent, ok := ledger.PendingHandoffs[strings.TrimSpace(experimentID)]
	if !ok {
		return PendingHandoffIntent{}, false, nil
	}
	return clonePendingHandoffIntent(intent), true, nil
}

// PutPendingHandoff atomically persists in-flight handoff intent before quiescence/policy write.
func (s *RolloutLedgerStore) PutPendingHandoff(intent PendingHandoffIntent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ledger, err := s.loadLocked()
	if err != nil {
		return err
	}
	if ledger.PendingHandoffs == nil {
		ledger.PendingHandoffs = map[string]PendingHandoffIntent{}
	}
	ledger.PendingHandoffs[intent.ExperimentID] = clonePendingHandoffIntent(intent)
	return atomicWriteJSON(s.path, ledger)
}

// ClearPendingHandoff atomically removes any pending handoff intent for experimentID.
func (s *RolloutLedgerStore) ClearPendingHandoff(experimentID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ledger, err := s.loadLocked()
	if err != nil {
		return err
	}
	id := strings.TrimSpace(experimentID)
	if _, ok := ledger.PendingHandoffs[id]; !ok {
		return nil
	}
	delete(ledger.PendingHandoffs, id)
	return atomicWriteJSON(s.path, ledger)
}

// NodeForExperiment returns the tracked Tatrix node ID for experimentID, if known.
func (s *RolloutLedgerStore) NodeForExperiment(experimentID string) string {
	rec, ok, err := s.Get(experimentID)
	if err != nil || !ok {
		return ""
	}
	return rec.NodeID
}

// NodeForFlag returns the tracked Tatrix node ID for flagKey, if uniquely known.
func (s *RolloutLedgerStore) NodeForFlag(flagKey string) string {
	flagKey = strings.TrimSpace(flagKey)
	if flagKey == "" {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ledger, err := s.loadLocked()
	if err != nil {
		return ""
	}
	var match string
	for _, rec := range ledger.Records {
		if rec.FlagKey == flagKey && rec.NodeID != "" {
			if match != "" && match != rec.NodeID {
				return ""
			}
			match = rec.NodeID
		}
	}
	return match
}

// FindByNode returns all rollout ledger records matching (campaign, nodeID), sorted by ExperimentID.
func (s *RolloutLedgerStore) FindByNode(campaign, nodeID string) ([]ManagedRolloutRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ledger, err := s.loadLocked()
	if err != nil {
		return nil, err
	}
	campaign = strings.TrimSpace(campaign)
	nodeID = strings.TrimSpace(nodeID)
	var out []ManagedRolloutRecord
	for _, rec := range ledger.Records {
		if (campaign == "" || rec.Campaign == campaign) && rec.NodeID == nodeID {
			out = append(out, cloneRolloutRecord(rec))
		}
	}
	slices.SortFunc(out, func(a, b ManagedRolloutRecord) int {
		return strings.Compare(a.ExperimentID, b.ExperimentID)
	})
	return out, nil
}

// PinnedEpochForExperiment returns the pinned runtime epoch for a handed-off
// or managed experiment tracked in the ledger, or 0 if unknown.
func (s *RolloutLedgerStore) PinnedEpochForExperiment(experimentID string) int64 {
	rec, ok, err := s.Get(experimentID)
	if err != nil || !ok {
		return 0
	}
	if rec.Handoff != nil && rec.Handoff.PinnedRuntimeEpoch > 0 {
		return rec.Handoff.PinnedRuntimeEpoch
	}
	return rec.RuntimeEpoch
}

func (s *RolloutLedgerStore) loadLocked() (RolloutLedger, error) {
	raw, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return RolloutLedger{Version: 1, Records: map[string]ManagedRolloutRecord{}}, nil
		}
		return RolloutLedger{}, fmt.Errorf("tatrix-adapter: read rollout ledger: %w", err)
	}
	var ledger RolloutLedger
	if err := json.Unmarshal(raw, &ledger); err != nil {
		return RolloutLedger{}, fmt.Errorf("tatrix-adapter: decode rollout ledger: %w", err)
	}
	if ledger.Records == nil {
		ledger.Records = map[string]ManagedRolloutRecord{}
	}
	if ledger.PendingLaunches == nil {
		ledger.PendingLaunches = map[string]PendingLaunchIntent{}
	}
	if ledger.PendingHandoffs == nil {
		ledger.PendingHandoffs = map[string]PendingHandoffIntent{}
	}
	if ledger.Version == 0 {
		ledger.Version = 1
	}
	return ledger, nil
}

func clonePendingHandoffIntent(in PendingHandoffIntent) PendingHandoffIntent {
	out := in
	out.ReconciledPendingActions = slices.Clone(in.ReconciledPendingActions)
	if in.QuiesceReceipt != nil {
		qc := *in.QuiesceReceipt
		qc.QuiescedSources = slices.Clone(in.QuiesceReceipt.QuiescedSources)
		out.QuiesceReceipt = &qc
	}
	return out
}

func cloneRolloutRecord(in ManagedRolloutRecord) ManagedRolloutRecord {
	out := in
	out.RampSteps = slices.Clone(in.RampSteps)
	out.InvalidatedChildren = slices.Clone(in.InvalidatedChildren)
	if in.Handoff != nil {
		hc := *in.Handoff
		hc.ReconciledPendingActions = slices.Clone(in.Handoff.ReconciledPendingActions)
		hc.QuiesceReceipt.QuiescedSources = slices.Clone(in.Handoff.QuiesceReceipt.QuiescedSources)
		out.Handoff = &hc
	}
	out.Receipts = make(map[string]StageConfirmation, len(in.Receipts))
	for k, v := range in.Receipts {
		v.ObservedPcts = slices.Clone(v.ObservedPcts)
		out.Receipts[k] = v
	}
	return out
}
