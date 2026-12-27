// Package localtrial implements Ada Tatrix's standalone, offline local
// evaluator adapter (local_evaluator_v1). It executes operator-installed
// deterministic evaluators using generic tatrix.Trial and tatrix.RunOptions
// without requiring a Nectere daemon, endpoint, credentials, or network access.
package localtrial

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/ada/tatrix"
	"github.com/WillBeebe/mater"
)

const (
	// AdapterSelector identifies the standalone versioned local evaluator adapter.
	AdapterSelector = "local_evaluator_v1"
	// ReceiptSchema versions receipts produced by localtrial.
	ReceiptSchema = "localtrial.receipt/v1"

	// DirectionMinimize favors lower metric values over control.
	DirectionMinimize = "minimize"
	// DirectionMaximize favors higher metric values over control.
	DirectionMaximize = "maximize"

	defaultTimeout = 30 * time.Second
)

var (
	// ErrUnknownEvaluator indicates the requested evaluator selector is not operator-installed.
	ErrUnknownEvaluator = errors.New("localtrial: unknown or unregistered evaluator selector")
	// ErrInvalidConfig indicates invalid or incomplete local evaluator configuration.
	ErrInvalidConfig = errors.New("localtrial: invalid evaluator configuration")
	// ErrUntrustedCommand indicates rejected command-like input or unsafe identifier.
	ErrUntrustedCommand = errors.New("localtrial: untrusted or command-like identifier rejected")
	// ErrBudgetExceeded indicates a trial exceeded its configured evaluator budget.
	ErrBudgetExceeded = errors.New("localtrial: evaluator budget exceeded")
	// ErrEvalTimeout indicates an evaluator invocation exceeded its configured timeout.
	ErrEvalTimeout = errors.New("localtrial: evaluator timed out")
	// ErrInvalidReceipt indicates receipt digest or schema verification failure.
	ErrInvalidReceipt = errors.New("localtrial: invalid receipt")
)

var (
	safeSelectorRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,63}$`)
	safePolicyRE   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)
)

// Evaluator is an operator-installed deterministic local evaluator.
// Implementations must never execute commands supplied by graph nodes or events.
type Evaluator interface {
	Selector() string
	Revision() string
	Evaluate(ctx context.Context, req EvalRequest) (EvalOutput, error)
}

// Registry holds operator-installed Evaluator implementations keyed by selector.
type Registry struct {
	mu    sync.RWMutex
	evals map[string]Evaluator
}

// NewRegistry creates an empty operator evaluator registry.
func NewRegistry() *Registry {
	return &Registry{evals: map[string]Evaluator{}}
}

// DefaultRegistry returns a registry pre-populated with built-in operator evaluators.
func DefaultRegistry() *Registry {
	r := NewRegistry()
	_ = r.Register(QueueEvaluator{})
	return r
}

// Register installs an Evaluator into the registry after validating its selector and revision.
func (r *Registry) Register(ev Evaluator) error {
	if r == nil || ev == nil {
		return fmt.Errorf("%w: nil registry or evaluator", ErrInvalidConfig)
	}
	sel := strings.TrimSpace(ev.Selector())
	rev := strings.TrimSpace(ev.Revision())
	if !safeSelectorRE.MatchString(sel) {
		return fmt.Errorf("%w: invalid evaluator selector %q", ErrUntrustedCommand, ev.Selector())
	}
	if !safePolicyRE.MatchString(rev) {
		return fmt.Errorf("%w: invalid evaluator revision %q", ErrInvalidConfig, ev.Revision())
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.evals == nil {
		r.evals = map[string]Evaluator{}
	}
	r.evals[sel] = ev
	return nil
}

// Get looks up an operator-installed Evaluator by exact selector.
func (r *Registry) Get(selector string) (Evaluator, error) {
	if !safeSelectorRE.MatchString(selector) {
		return nil, fmt.Errorf("%w: selector %q", ErrUntrustedCommand, selector)
	}
	if r == nil {
		return nil, fmt.Errorf("%w: %q", ErrUnknownEvaluator, selector)
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	ev, ok := r.evals[selector]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownEvaluator, selector)
	}
	return ev, nil
}

// NodeBinding describes optional node-level evaluation metadata when Graph is omitted.
type NodeBinding struct {
	TreatmentPolicy        string
	RollbackPath           string
	OverlapGroup           string
	ExpectedCostMillicents uint64
	HoldoutConfirmation    bool
	IsProtocolFreeze       bool
}

// Config binds all immutable inputs, evaluator revision, control, metric direction,
// budget, and timeout for a standalone local trial campaign.
type Config struct {
	Registry          *Registry              `json:"-"`
	StateDir          string                 `json:"-"`
	Graph             *tatrix.Graph          `json:"-"`
	NodeBindings      map[string]NodeBinding `json:"-"`
	EvaluatorSelector string                 `json:"evaluator_selector"`
	EvaluatorRevision string                 `json:"evaluator_revision"`
	ControlPolicy     string                 `json:"control_policy"`
	PrimaryMetric     string                 `json:"primary_metric"`
	MetricDirection   string                 `json:"metric_direction"`
	BudgetMillicents  uint64                 `json:"budget_millicents"`
	TimeoutSec        int                    `json:"timeout_sec"`
	Timeout           time.Duration          `json:"-"`
	WorkloadPath      string                 `json:"workload_path,omitempty"`
	WorkloadBytes     []byte                 `json:"-"`
	CandidatePolicies map[string]string      `json:"candidate_policies,omitempty"`
}

// EvalRequest conveys bound parameters for one isolated node evaluation.
type EvalRequest struct {
	OperationID       string         `json:"operation_id"`
	Campaign          string         `json:"campaign,omitempty"`
	NodeID            string         `json:"node_id"`
	EvaluatorSelector string         `json:"evaluator_selector"`
	EvaluatorRevision string         `json:"evaluator_revision"`
	ControlPolicy     string         `json:"control_policy"`
	TreatmentPolicy   string         `json:"treatment_policy,omitempty"`
	PrimaryMetric     string         `json:"primary_metric"`
	MetricDirection   string         `json:"metric_direction"`
	Split             string         `json:"split"`
	Holdout           bool           `json:"holdout"`
	IsProtocolFreeze  bool           `json:"is_protocol_freeze"`
	BudgetMillicents  uint64         `json:"budget_millicents"`
	TimeoutMS         int64          `json:"timeout_ms"`
	WorkloadDigest    string         `json:"workload_digest"`
	WorkloadBytes     []byte         `json:"-"`
	Parents           []tatrix.Input `json:"parents,omitempty"`
	CandidatePin      string         `json:"candidate_pin,omitempty"`
	RollbackPath      string         `json:"rollback_path,omitempty"`
	OverlapGroup      string         `json:"overlap_group,omitempty"`
}

// EvalOutput is the typed structured result returned by an Evaluator.
type EvalOutput struct {
	Decision         string                  `json:"decision"`
	Candidate        string                  `json:"candidate,omitempty"`
	VerifiedFallback string                  `json:"verified_fallback,omitempty"`
	Reason           string                  `json:"reason"`
	InterfaceOK      bool                    `json:"interface_ok,omitempty"`
	WinTier          uint8                   `json:"win_tier,omitempty"`
	HoldoutVerified  bool                    `json:"holdout_verified,omitempty"`
	ControlMetrics   *tatrix.MetricSummary   `json:"control_metrics,omitempty"`
	TreatmentMetrics *tatrix.MetricSummary   `json:"treatment_metrics,omitempty"`
	SpendMillicents  uint64                  `json:"spend_millicents"`
	ExposedJobs      uint64                  `json:"exposed_jobs,omitempty"`
	Observations     []tatrix.JobObservation `json:"observations,omitempty"`
	Details          map[string]any          `json:"details,omitempty"`
}

// Receipt is the cryptographic, self-verifying record bound to every standalone trial execution.
type Receipt struct {
	Schema            string                `json:"schema"`
	Adapter           string                `json:"adapter"`
	OperationID       string                `json:"operation_id"`
	NodeID            string                `json:"node_id"`
	EvaluatorSelector string                `json:"evaluator_selector"`
	EvaluatorRevision string                `json:"evaluator_revision"`
	EvaluatorPin      string                `json:"evaluator_pin"`
	WorkloadDigest    string                `json:"workload_digest"`
	Split             string                `json:"split"`
	ControlPolicy     string                `json:"control_policy"`
	TreatmentPolicy   string                `json:"treatment_policy,omitempty"`
	PrimaryMetric     string                `json:"primary_metric"`
	MetricDirection   string                `json:"metric_direction"`
	BudgetMillicents  uint64                `json:"budget_millicents"`
	SpendMillicents   uint64                `json:"spend_millicents"`
	TimeoutMS         int64                 `json:"timeout_ms"`
	Decision          string                `json:"decision"`
	Candidate         string                `json:"candidate,omitempty"`
	VerifiedFallback  string                `json:"verified_fallback,omitempty"`
	WinTier           uint8                 `json:"win_tier,omitempty"`
	HoldoutVerified   bool                  `json:"holdout_verified,omitempty"`
	InterfaceOK       bool                  `json:"interface_ok,omitempty"`
	ControlMetrics    *tatrix.MetricSummary `json:"control_metrics,omitempty"`
	TreatmentMetrics  *tatrix.MetricSummary `json:"treatment_metrics,omitempty"`
	RollbackRef       string                `json:"rollback_ref,omitempty"`
	Reason            string                `json:"reason"`
	Details           map[string]any        `json:"details,omitempty"`
	ReceiptDigest     string                `json:"receipt_digest"`
}

// LoadConfigFile decodes a strict local evaluator JSON config with unknown fields rejected.
func LoadConfigFile(path string) (Config, error) {
	if strings.TrimSpace(path) == "" {
		return Config{}, fmt.Errorf("%w: config path is empty", ErrInvalidConfig)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var cfg Config
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("%w: decode config %s: %v", ErrInvalidConfig, path, err)
	}
	if dec.Decode(new(any)) != io.EOF {
		return Config{}, fmt.Errorf("%w: trailing JSON data in %s", ErrInvalidConfig, path)
	}
	if cfg.WorkloadPath != "" && !filepath.IsAbs(cfg.WorkloadPath) {
		cfg.WorkloadPath = filepath.Join(filepath.Dir(path), cfg.WorkloadPath)
	}
	return cfg, nil
}

type resolvedConfig struct {
	Config
	registry       *Registry
	evaluator      Evaluator
	workloadBytes  []byte
	workloadDigest string
	pin            string
	nodes          map[string]NodeBinding
	campaign       string
}

func resolveConfig(cfg Config) (resolvedConfig, error) {
	reg := cfg.Registry
	if reg == nil {
		reg = DefaultRegistry()
	}
	ev, err := reg.Get(strings.TrimSpace(cfg.EvaluatorSelector))
	if err != nil {
		return resolvedConfig{}, err
	}
	rev := strings.TrimSpace(cfg.EvaluatorRevision)
	if rev == "" {
		rev = ev.Revision()
	} else if rev != ev.Revision() {
		return resolvedConfig{}, fmt.Errorf("%w: requested evaluator revision %q != installed %q", ErrInvalidConfig, rev, ev.Revision())
	}

	ctrl := strings.TrimSpace(cfg.ControlPolicy)
	if !safePolicyRE.MatchString(ctrl) {
		return resolvedConfig{}, fmt.Errorf("%w: invalid control_policy %q", ErrUntrustedCommand, cfg.ControlPolicy)
	}
	metric := strings.TrimSpace(cfg.PrimaryMetric)
	if !safePolicyRE.MatchString(metric) {
		return resolvedConfig{}, fmt.Errorf("%w: invalid primary_metric %q", ErrInvalidConfig, cfg.PrimaryMetric)
	}
	dir := strings.ToLower(strings.TrimSpace(cfg.MetricDirection))
	if dir != DirectionMinimize && dir != DirectionMaximize {
		return resolvedConfig{}, fmt.Errorf("%w: metric_direction must be %q or %q, got %q", ErrInvalidConfig, DirectionMinimize, DirectionMaximize, cfg.MetricDirection)
	}
	if cfg.BudgetMillicents == 0 {
		return resolvedConfig{}, fmt.Errorf("%w: budget_millicents must be > 0", ErrInvalidConfig)
	}

	timeout := cfg.Timeout
	if timeout <= 0 && cfg.TimeoutSec > 0 {
		timeout = time.Duration(cfg.TimeoutSec) * time.Second
	}
	if timeout <= 0 {
		timeout = defaultTimeout
	}

	workload := bytes.Clone(cfg.WorkloadBytes)
	if len(workload) == 0 {
		if strings.TrimSpace(cfg.WorkloadPath) == "" {
			return resolvedConfig{}, fmt.Errorf("%w: workload_path or WorkloadBytes is required", ErrInvalidConfig)
		}
		b, err := os.ReadFile(cfg.WorkloadPath)
		if err != nil {
			return resolvedConfig{}, fmt.Errorf("%w: read workload %s: %v", ErrInvalidConfig, cfg.WorkloadPath, err)
		}
		workload = b
	}
	if len(bytes.TrimSpace(workload)) == 0 {
		return resolvedConfig{}, fmt.Errorf("%w: workload is empty", ErrInvalidConfig)
	}
	wSum := sha256.Sum256(workload)
	wDigest := fmt.Sprintf("%x", wSum)

	for nodeID, pol := range cfg.CandidatePolicies {
		if strings.TrimSpace(nodeID) == "" || !safePolicyRE.MatchString(pol) {
			return resolvedConfig{}, fmt.Errorf("%w: unsafe candidate policy mapping %q -> %q", ErrUntrustedCommand, nodeID, pol)
		}
	}

	nodes := map[string]NodeBinding{}
	for k, v := range cfg.NodeBindings {
		if v.TreatmentPolicy != "" && !safePolicyRE.MatchString(v.TreatmentPolicy) {
			return resolvedConfig{}, fmt.Errorf("%w: unsafe treatment policy %q on node %q", ErrUntrustedCommand, v.TreatmentPolicy, k)
		}
		nodes[k] = v
	}
	var campaign string
	if cfg.Graph != nil {
		campaign = cfg.Graph.Campaign
		for _, n := range cfg.Graph.Nodes {
			if n.TreatmentKey != "" && !safePolicyRE.MatchString(n.TreatmentKey) {
				return resolvedConfig{}, fmt.Errorf("%w: unsafe treatment_key %q on node %q", ErrUntrustedCommand, n.TreatmentKey, n.ID)
			}
			nb := nodes[n.ID]
			if nb.TreatmentPolicy == "" {
				nb.TreatmentPolicy = n.TreatmentKey
			}
			if nb.RollbackPath == "" {
				nb.RollbackPath = n.RollbackPath
				if nb.RollbackPath == "" {
					nb.RollbackPath = n.Fallback
				}
			}
			if nb.OverlapGroup == "" {
				nb.OverlapGroup = n.OverlapGroup
			}
			if nb.ExpectedCostMillicents == 0 {
				nb.ExpectedCostMillicents = n.ExpectedCostMillicents
			}
			nb.HoldoutConfirmation = nb.HoldoutConfirmation || n.HoldoutConfirmation
			nb.IsProtocolFreeze = nb.IsProtocolFreeze || n.Wave == "protocol" || strings.HasSuffix(n.ID, ".freeze")
			nodes[n.ID] = nb
		}
	}

	candKeys := make([]string, 0, len(cfg.CandidatePolicies))
	for nodeID := range cfg.CandidatePolicies {
		candKeys = append(candKeys, nodeID)
	}
	slices.Sort(candKeys)
	var candParts []string
	for _, k := range candKeys {
		candParts = append(candParts, k+"="+cfg.CandidatePolicies[k])
	}

	pin := mater.TupleDigest(
		"localtrial.evaluator/v1",
		AdapterSelector,
		ev.Selector(),
		ev.Revision(),
		rev,
		wDigest,
		ctrl,
		metric,
		dir,
		fmt.Sprintf("%d", cfg.BudgetMillicents),
		fmt.Sprintf("%d", timeout.Milliseconds()),
		strings.Join(candParts, ";"),
	)

	cfgCopy := cfg
	cfgCopy.EvaluatorSelector = ev.Selector()
	cfgCopy.EvaluatorRevision = rev
	cfgCopy.ControlPolicy = ctrl
	cfgCopy.PrimaryMetric = metric
	cfgCopy.MetricDirection = dir
	cfgCopy.Timeout = timeout
	return resolvedConfig{
		Config:         cfgCopy,
		registry:       reg,
		evaluator:      ev,
		workloadBytes:  workload,
		workloadDigest: wDigest,
		pin:            pin,
		nodes:          nodes,
		campaign:       campaign,
	}, nil
}

// EvaluatorPin validates cfg and returns the deterministic evaluator pin digest without creating a Trial.
func EvaluatorPin(cfg Config) (string, error) {
	rc, err := resolveConfig(cfg)
	if err != nil {
		return "", err
	}
	return rc.pin, nil
}

// NewTrial validates cfg, binds all execution invariants into the returned evaluator pin,
// and returns a generic tatrix.Trial runnable with tatrix.Run / tatrix.RunWithOptions.
func NewTrial(cfg Config) (string, tatrix.Trial, error) {
	rc, err := resolveConfig(cfg)
	if err != nil {
		return "", nil, err
	}
	trial := func(ctx context.Context, req tatrix.Request) (tatrix.Result, error) {
		if err := ctx.Err(); err != nil {
			return tatrix.Result{}, err
		}
		if req.OperationID == "" || req.ID == "" {
			return tatrix.Result{}, fmt.Errorf("%w: operation_id and node id are required", ErrInvalidConfig)
		}
		if req.Target != "" && req.Target != tatrix.TargetOffline {
			return tatrix.Result{}, fmt.Errorf("%w: standalone local adapter permits only %q target, got %q", ErrInvalidConfig, tatrix.TargetOffline, req.Target)
		}

		nb := rc.nodes[req.ID]
		isFreeze := nb.IsProtocolFreeze || strings.HasSuffix(req.ID, ".freeze")
		isHoldout := nb.HoldoutConfirmation || strings.HasSuffix(req.ID, ".confirm")

		treatment := rc.CandidatePolicies[req.ID]
		if treatment == "" {
			treatment = nb.TreatmentPolicy
		}
		if treatment == "" && !isFreeze {
			treatment = strings.TrimSuffix(req.ID, ".confirm")
		}
		if treatment != "" && !safePolicyRE.MatchString(treatment) {
			return tatrix.Result{}, fmt.Errorf("%w: unsafe treatment policy %q on node %q", ErrUntrustedCommand, treatment, req.ID)
		}

		if nb.ExpectedCostMillicents > rc.BudgetMillicents {
			return tatrix.Result{}, fmt.Errorf("%w: node %s expected cost %d exceeds budget %d", ErrBudgetExceeded, req.ID, nb.ExpectedCostMillicents, rc.BudgetMillicents)
		}

		split := "dev"
		if isHoldout {
			split = "holdout"
		}
		evalReq := EvalRequest{
			OperationID:       req.OperationID,
			Campaign:          rc.campaign,
			NodeID:            req.ID,
			EvaluatorSelector: rc.EvaluatorSelector,
			EvaluatorRevision: rc.EvaluatorRevision,
			ControlPolicy:     rc.ControlPolicy,
			TreatmentPolicy:   treatment,
			PrimaryMetric:     rc.PrimaryMetric,
			MetricDirection:   rc.MetricDirection,
			Split:             split,
			Holdout:           isHoldout,
			IsProtocolFreeze:  isFreeze,
			BudgetMillicents:  rc.BudgetMillicents,
			TimeoutMS:         rc.Timeout.Milliseconds(),
			WorkloadDigest:    rc.workloadDigest,
			WorkloadBytes:     bytes.Clone(rc.workloadBytes),
			Parents:           slices.Clone(req.Parents),
			CandidatePin:      req.CandidatePin,
			RollbackPath:      nb.RollbackPath,
			OverlapGroup:      nb.OverlapGroup,
		}

		evalCtx, cancel := context.WithTimeout(ctx, rc.Timeout)
		defer cancel()

		out, evalErr := rc.evaluator.Evaluate(evalCtx, evalReq)
		if evalErr != nil {
			if errors.Is(evalCtx.Err(), context.DeadlineExceeded) {
				return tatrix.Result{}, fmt.Errorf("%w: %s exceeded %s: %v", ErrEvalTimeout, req.ID, rc.Timeout, evalErr)
			}
			return tatrix.Result{}, evalErr
		}
		if err := evalCtx.Err(); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return tatrix.Result{}, fmt.Errorf("%w: %s exceeded %s", ErrEvalTimeout, req.ID, rc.Timeout)
			}
			return tatrix.Result{}, err
		}

		spend := out.SpendMillicents
		if spend == 0 {
			spend = nb.ExpectedCostMillicents
		}
		if spend == 0 {
			spend = 1
		}
		if spend > rc.BudgetMillicents {
			return tatrix.Result{}, fmt.Errorf("%w: node %s spend %d exceeds budget %d", ErrBudgetExceeded, req.ID, spend, rc.BudgetMillicents)
		}

		rollbackRef := nb.RollbackPath
		if out.VerifiedFallback != "" {
			rollbackRef = out.VerifiedFallback
		}
		rcpt := Receipt{
			Schema:            ReceiptSchema,
			Adapter:           AdapterSelector,
			OperationID:       req.OperationID,
			NodeID:            req.ID,
			EvaluatorSelector: rc.EvaluatorSelector,
			EvaluatorRevision: rc.EvaluatorRevision,
			EvaluatorPin:      rc.pin,
			WorkloadDigest:    rc.workloadDigest,
			Split:             split,
			ControlPolicy:     rc.ControlPolicy,
			TreatmentPolicy:   treatment,
			PrimaryMetric:     rc.PrimaryMetric,
			MetricDirection:   rc.MetricDirection,
			BudgetMillicents:  rc.BudgetMillicents,
			SpendMillicents:   spend,
			TimeoutMS:         rc.Timeout.Milliseconds(),
			Decision:          out.Decision,
			Candidate:         out.Candidate,
			VerifiedFallback:  out.VerifiedFallback,
			WinTier:           out.WinTier,
			HoldoutVerified:   out.HoldoutVerified,
			InterfaceOK:       out.InterfaceOK,
			ControlMetrics:    out.ControlMetrics,
			TreatmentMetrics:  out.TreatmentMetrics,
			RollbackRef:       rollbackRef,
			Reason:            out.Reason,
			Details:           out.Details,
		}
		digest, err := sealReceipt(&rcpt)
		if err != nil {
			return tatrix.Result{}, err
		}
		if rc.StateDir != "" {
			if err := writeReceiptAtomic(rc.StateDir, rcpt); err != nil {
				return tatrix.Result{}, err
			}
		}

		return tatrix.Result{
			Decision:         out.Decision,
			Candidate:        out.Candidate,
			VerifiedFallback: out.VerifiedFallback,
			Evidence:         "sha256:" + digest,
			Reason:           out.Reason,
			InterfaceOK:      out.InterfaceOK,
			WinTier:          out.WinTier,
			Cohort:           "eval",
			ExposedJobs:      out.ExposedJobs,
			ControlMetrics:   out.ControlMetrics,
			TreatmentMetrics: out.TreatmentMetrics,
			OverlapGroup:     nb.OverlapGroup,
			SpendMillicents:  spend,
			RollbackRef:      rollbackRef,
			HoldoutVerified:  out.HoldoutVerified,
			DurationMS:       1,
			Observations:     out.Observations,
		}, nil
	}
	return rc.pin, trial, nil
}

func sealReceipt(r *Receipt) (string, error) {
	cp := *r
	cp.ReceiptDigest = ""
	raw, err := json.Marshal(cp)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	digest := fmt.Sprintf("%x", sum)
	r.ReceiptDigest = digest
	return digest, nil
}

// VerifyReceipt recomputes r's canonical SHA-256 receipt digest and validates schema and required bindings.
func VerifyReceipt(r Receipt) error {
	if r.Schema != ReceiptSchema || r.Adapter != AdapterSelector {
		return fmt.Errorf("%w: unexpected schema %q or adapter %q", ErrInvalidReceipt, r.Schema, r.Adapter)
	}
	if r.OperationID == "" || r.NodeID == "" || r.EvaluatorSelector == "" || r.EvaluatorRevision == "" ||
		r.EvaluatorPin == "" || r.WorkloadDigest == "" || r.ControlPolicy == "" || r.MetricDirection == "" ||
		r.BudgetMillicents == 0 || r.TimeoutMS <= 0 || r.ReceiptDigest == "" {
		return fmt.Errorf("%w: missing required binding fields", ErrInvalidReceipt)
	}
	want := r.ReceiptDigest
	cp := r
	got, err := sealReceipt(&cp)
	if err != nil {
		return err
	}
	if got != want {
		return fmt.Errorf("%w: receipt digest mismatch (%s != %s)", ErrInvalidReceipt, got, want)
	}
	return nil
}

// ReadReceiptFile loads and verifies a persisted receipt from stateDir/localtrial_receipts/<opID>.json.
func ReadReceiptFile(stateDir, opID string) (Receipt, error) {
	path := filepath.Join(stateDir, "localtrial_receipts", opID+".json")
	b, err := os.ReadFile(path)
	if err != nil {
		return Receipt{}, err
	}
	var r Receipt
	if err := json.Unmarshal(b, &r); err != nil {
		return Receipt{}, fmt.Errorf("%w: %v", ErrInvalidReceipt, err)
	}
	if err := VerifyReceipt(r); err != nil {
		return Receipt{}, err
	}
	return r, nil
}

func writeReceiptAtomic(stateDir string, r Receipt) error {
	dir := filepath.Join(stateDir, "localtrial_receipts")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	path := filepath.Join(dir, r.OperationID+".json")
	tmp, err := os.CreateTemp(dir, ".receipt-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err = tmp.Write(append(b, '\n')); err == nil {
		err = tmp.Sync()
	}
	err = errors.Join(err, tmp.Close())
	if err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
