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

// FiveStages enumerates the five distinct lifecycle phases that must each carry
// an independent confirmation receipt (no single receipt proves all five).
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

// ManagedRolloutRecord is the durable local tracking record for one Nectere
// experiment managed under Ada Tatrix standing authorization.
type ManagedRolloutRecord struct {
	ExperimentID          string                       `json:"experiment_id"`
	Campaign              string                       `json:"campaign"`
	NodeID                string                       `json:"node_id"`
	FlagKey               string                       `json:"flag_key"`
	Layer                 string                       `json:"layer"`
	LayerMode             string                       `json:"layer_mode"`
	PrimaryMetric         string                       `json:"primary_metric"`
	HypothesisVersion     int                          `json:"hypothesis_version"`
	CandidateDigest       string                       `json:"candidate_digest"`
	BaselineDigest        string                       `json:"baseline_digest"`
	CandidatePin          string                       `json:"candidate_pin,omitempty"`
	RollbackRef           string                       `json:"rollback_ref"`
	Creator               string                       `json:"creator"`
	PolicyRev             string                       `json:"policy_rev"`
	RampSteps             []int                        `json:"ramp_steps,omitempty"`
	MaxTrials             int                          `json:"max_trials,omitempty"`
	MaxCostUSD            float64                      `json:"max_cost_usd,omitempty"`
	MaxDurationSec        int64                        `json:"max_duration_sec,omitempty"`
	BakeHours             float64                      `json:"bake_hours,omitempty"`
	BakeMinTrials         int                          `json:"bake_min_trials,omitempty"`
	MinTrialsPerArm       int                          `json:"min_trials_per_arm,omitempty"`
	CooldownSec           int64                        `json:"cooldown_sec,omitempty"`
	CurrentState          string                       `json:"current_state"`
	CurrentPct            int                          `json:"current_pct"`
	RuntimeEpoch          int64                        `json:"runtime_epoch"`
	OutcomeClassification string                       `json:"outcome_classification,omitempty"`
	ExpiryReason          string                       `json:"expiry_reason,omitempty"`
	SupersededBy          string                       `json:"superseded_by,omitempty"`
	RollbackReason        string                       `json:"rollback_reason,omitempty"`
	InvalidatedChildren   []string                     `json:"invalidated_children,omitempty"`
	Receipts              map[string]StageConfirmation `json:"receipts"`
	UpdatedAt             time.Time                    `json:"updated_at"`
}

// VerifiedLifecycleStages reports the confirmation state of each of the five
// independent stages (registration, traffic_ramp, bake_graduation, code_fold,
// flag_cleanup).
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
	ExperimentID      string    `json:"experiment_id"`
	Campaign          string    `json:"campaign"`
	NodeID            string    `json:"node_id"`
	FlagKey           string    `json:"flag_key"`
	Layer             string    `json:"layer"`
	LayerMode         string    `json:"layer_mode"`
	PrimaryMetric     string    `json:"primary_metric"`
	HypothesisVersion int       `json:"hypothesis_version"`
	CandidateDigest   string    `json:"candidate_digest"`
	BaselineDigest    string    `json:"baseline_digest"`
	CandidatePin      string    `json:"candidate_pin,omitempty"`
	RollbackRef       string    `json:"rollback_ref"`
	Creator           string    `json:"creator"`
	PolicyRev         string    `json:"policy_rev"`
	CreatedAt         time.Time `json:"created_at"`
}

// RolloutLedger is persisted atomically under <stateDir>/nectere_rollout_ledger.json.
type RolloutLedger struct {
	Version         int                             `json:"version"`
	Records         map[string]ManagedRolloutRecord `json:"records"`
	PendingLaunches map[string]PendingLaunchIntent  `json:"pending_launches,omitempty"`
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

// GetPendingLaunch returns any open pending launch intent for experimentID.
func (s *RolloutLedgerStore) GetPendingLaunch(experimentID string) (PendingLaunchIntent, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ledger, err := s.loadLocked()
	if err != nil {
		return PendingLaunchIntent{}, false, err
	}
	intent, ok := ledger.PendingLaunches[strings.TrimSpace(experimentID)]
	return intent, ok, nil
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
	if ledger.Version == 0 {
		ledger.Version = 1
	}
	return ledger, nil
}

func cloneRolloutRecord(in ManagedRolloutRecord) ManagedRolloutRecord {
	out := in
	out.RampSteps = slices.Clone(in.RampSteps)
	out.InvalidatedChildren = slices.Clone(in.InvalidatedChildren)
	out.Receipts = make(map[string]StageConfirmation, len(in.Receipts))
	for k, v := range in.Receipts {
		v.ObservedPcts = slices.Clone(v.ObservedPcts)
		out.Receipts[k] = v
	}
	return out
}
