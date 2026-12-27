package tatrix

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	coretatrix "github.com/WillBeebe/ada/tatrix"
)

const (
	// Allowlisted pure-Go offline Nectere replay kinds (no shell, no graph-supplied flags).
	OfflineReplayAdaptiveReasoning = "adaptive-reasoning-replay"
	OfflineReplayContextElastic    = "context-elastic-replay"
	OfflineReplayInlineInquiry     = "inline-inquiry"
	OfflineReplayConsilium         = "consilium"

	defaultAdaptiveResamples = 5000
)

var (
	// ErrInvalidReplayManifest is returned fail-closed when an offline replay manifest
	// is malformed, contains an unknown/duplicate kind, or omits required fields.
	ErrInvalidReplayManifest = errors.New("tatrix-adapter: invalid offline replay manifest")
	// ErrReplayBinaryDigestMismatch is returned fail-closed when an offline replay binary's
	// SHA-256 does not match the operator-pinned OfflineReplaySpec digest.
	ErrReplayBinaryDigestMismatch = errors.New("tatrix-adapter: offline replay binary SHA-256 mismatch")
)

// OfflineReplaySpec defines one operator-pinned, pure-Go offline Nectere replay binary.
type OfflineReplaySpec struct {
	Kind       string `json:"kind"`
	BinaryPath string `json:"binary_path"`
	SHA256     string `json:"sha256"`
	Seed       uint64 `json:"seed,omitempty"`
	Resamples  int    `json:"resamples,omitempty"`
	WorkDir    string `json:"work_dir,omitempty"`
}

// LoadOfflineReplayManifest reads and strictly validates an operator-pinned
// offline Nectere replay manifest JSON file. Accepts either a JSON array of
// OfflineReplaySpec or an object {"specs":[...]} / {"replays":[...]}.
func LoadOfflineReplayManifest(path string) ([]OfflineReplaySpec, error) {
	trimmedPath := strings.TrimSpace(path)
	if trimmedPath == "" {
		return nil, fmt.Errorf("%w: empty manifest path", ErrInvalidReplayManifest)
	}
	f, err := os.Open(trimmedPath)
	if err != nil {
		return nil, fmt.Errorf("%w: open manifest %s: %v", ErrInvalidReplayManifest, trimmedPath, err)
	}
	defer f.Close()

	raw, err := io.ReadAll(io.LimitReader(f, maxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: read manifest %s: %v", ErrInvalidReplayManifest, trimmedPath, err)
	}
	if len(raw) > maxResponseBytes {
		return nil, fmt.Errorf("%w: manifest exceeded %d bytes", ErrInvalidReplayManifest, maxResponseBytes)
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("%w: empty manifest", ErrInvalidReplayManifest)
	}

	var specs []OfflineReplaySpec
	if trimmed[0] == '[' {
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&specs); err != nil {
			return nil, fmt.Errorf("%w: decode manifest array: %v", ErrInvalidReplayManifest, err)
		}
		if dec.Decode(new(any)) != io.EOF {
			return nil, fmt.Errorf("%w: trailing JSON data in manifest", ErrInvalidReplayManifest)
		}
	} else {
		var wrapper struct {
			Specs   []OfflineReplaySpec `json:"specs"`
			Replays []OfflineReplaySpec `json:"replays"`
		}
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&wrapper); err != nil {
			return nil, fmt.Errorf("%w: decode manifest object: %v", ErrInvalidReplayManifest, err)
		}
		if dec.Decode(new(any)) != io.EOF {
			return nil, fmt.Errorf("%w: trailing JSON data in manifest", ErrInvalidReplayManifest)
		}
		if len(wrapper.Specs) > 0 && len(wrapper.Replays) > 0 {
			return nil, fmt.Errorf("%w: manifest must specify either specs or replays, not both", ErrInvalidReplayManifest)
		}
		specs = wrapper.Specs
		if len(specs) == 0 {
			specs = wrapper.Replays
		}
	}

	normalized, err := normalizeReplaySpecs(specs)
	if err != nil {
		return nil, err
	}
	return normalized, nil
}

// NewOfflineNectereTrial binds operator-pinned pure-Go Nectere offline replay
// binaries after verifying every binary's SHA-256 digest and returns a pinned
// evaluator digest plus an offline-only coretatrix.Trial callback.
func NewOfflineNectereTrial(specs []OfflineReplaySpec, workRoot string) (string, coretatrix.Trial, error) {
	normalized, err := normalizeReplaySpecs(specs)
	if err != nil {
		return "", nil, err
	}
	trimmedWorkRoot := strings.TrimSpace(workRoot)
	if trimmedWorkRoot != "" {
		absRoot, err := filepath.Abs(trimmedWorkRoot)
		if err != nil {
			return "", nil, fmt.Errorf("%w: resolve workRoot: %v", ErrInvalidReplayManifest, err)
		}
		trimmedWorkRoot = absRoot
	}

	byKind := make(map[string]OfflineReplaySpec, len(normalized))
	ordered := slices.Clone(normalized)
	slices.SortFunc(ordered, func(a, b OfflineReplaySpec) int {
		return strings.Compare(a.Kind, b.Kind)
	})

	h := sha256.New()
	_, _ = io.WriteString(h, "nectere-offline/v1")
	for _, spec := range ordered {
		absBin, err := verifyBinarySHA256(spec.BinaryPath, spec.SHA256)
		if err != nil {
			return "", nil, err
		}
		spec.BinaryPath = absBin
		if spec.WorkDir != "" {
			absWD, err := filepath.Abs(spec.WorkDir)
			if err != nil {
				return "", nil, fmt.Errorf("%w: resolve work_dir for %s: %v", ErrInvalidReplayManifest, spec.Kind, err)
			}
			spec.WorkDir = absWD
		}
		byKind[spec.Kind] = spec
		fmt.Fprintf(h, "\x00%s\x00%s\x00%d\x00%d\x00%s",
			spec.Kind, spec.SHA256, spec.Seed, spec.Resamples, spec.WorkDir)
	}
	pin := hex.EncodeToString(h.Sum(nil))

	trial := func(ctx context.Context, req coretatrix.Request) (coretatrix.Result, error) {
		if ctx == nil {
			ctx = context.Background()
		}
		if err := ctx.Err(); err != nil {
			return coretatrix.Result{}, err
		}
		if req.Target != coretatrix.TargetOffline {
			return coretatrix.Result{}, fmt.Errorf("nectere-offline: target %q is disallowed; only %q is eligible", req.Target, coretatrix.TargetOffline)
		}
		kind, err := offlineReplayKindForNode(req.ID)
		if err != nil {
			return coretatrix.Result{}, err
		}
		spec, ok := byKind[kind]
		if !ok {
			return coretatrix.Result{}, fmt.Errorf("nectere-offline: no operator-pinned spec configured for kind %q (node %q)", kind, req.ID)
		}
		// Re-verify binary SHA-256 right before execution to guard against tampering.
		if _, err := verifyBinarySHA256(spec.BinaryPath, spec.SHA256); err != nil {
			return coretatrix.Result{}, err
		}
		switch kind {
		case OfflineReplayAdaptiveReasoning:
			return runAdaptiveReasoningReplay(ctx, req.ID, spec)
		case OfflineReplayContextElastic:
			return runContextElasticReplay(ctx, spec, trimmedWorkRoot)
		case OfflineReplayInlineInquiry:
			return runInlineInquiryReplay(ctx, spec, trimmedWorkRoot)
		case OfflineReplayConsilium:
			return runConsiliumReplay(ctx, spec)
		default:
			return coretatrix.Result{}, fmt.Errorf("nectere-offline: unsupported kind %q", kind)
		}
	}
	return pin, trial, nil
}

func offlineReplayKindForNode(nodeID string) (string, error) {
	switch strings.TrimSpace(nodeID) {
	case "depth", "starter", "rework", "critic":
		return OfflineReplayAdaptiveReasoning, nil
	case "context":
		return OfflineReplayContextElastic, nil
	case "inquiry":
		return OfflineReplayInlineInquiry, nil
	case "consilium":
		return OfflineReplayConsilium, nil
	default:
		return "", fmt.Errorf("nectere-offline: unsupported node %q (not mapped to any allowlisted replay)", nodeID)
	}
}

func normalizeReplaySpecs(specs []OfflineReplaySpec) ([]OfflineReplaySpec, error) {
	if len(specs) == 0 {
		return nil, fmt.Errorf("%w: at least one replay spec is required", ErrInvalidReplayManifest)
	}
	seen := make(map[string]struct{}, len(specs))
	out := make([]OfflineReplaySpec, 0, len(specs))
	for i, spec := range specs {
		kind := strings.TrimSpace(spec.Kind)
		switch kind {
		case OfflineReplayAdaptiveReasoning,
			OfflineReplayContextElastic,
			OfflineReplayInlineInquiry,
			OfflineReplayConsilium:
		default:
			return nil, fmt.Errorf("%w: spec[%d] has unsupported kind %q", ErrInvalidReplayManifest, i, spec.Kind)
		}
		if _, dup := seen[kind]; dup {
			return nil, fmt.Errorf("%w: duplicate spec for kind %q", ErrInvalidReplayManifest, kind)
		}
		seen[kind] = struct{}{}

		bin := strings.TrimSpace(spec.BinaryPath)
		if bin == "" {
			return nil, fmt.Errorf("%w: spec[%d] (%s) requires binary_path", ErrInvalidReplayManifest, i, kind)
		}
		sumHex := strings.ToLower(strings.TrimSpace(spec.SHA256))
		decoded, err := hex.DecodeString(sumHex)
		if err != nil || len(decoded) != sha256.Size {
			return nil, fmt.Errorf("%w: spec[%d] (%s) requires 64-char hex sha256", ErrInvalidReplayManifest, i, kind)
		}
		if spec.Resamples < 0 {
			return nil, fmt.Errorf("%w: spec[%d] (%s) negative resamples %d", ErrInvalidReplayManifest, i, kind, spec.Resamples)
		}
		out = append(out, OfflineReplaySpec{
			Kind:       kind,
			BinaryPath: bin,
			SHA256:     sumHex,
			Seed:       spec.Seed,
			Resamples:  spec.Resamples,
			WorkDir:    strings.TrimSpace(spec.WorkDir),
		})
	}
	return out, nil
}

func verifyBinarySHA256(binPath, expectedHex string) (string, error) {
	absBin, err := filepath.Abs(strings.TrimSpace(binPath))
	if err != nil {
		return "", fmt.Errorf("%w: resolve binary %q: %v", ErrReplayBinaryDigestMismatch, binPath, err)
	}
	info, err := os.Stat(absBin)
	if err != nil {
		return "", fmt.Errorf("%w: stat binary %s: %v", ErrReplayBinaryDigestMismatch, absBin, err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("%w: binary %s is not a regular file", ErrReplayBinaryDigestMismatch, absBin)
	}
	f, err := os.Open(absBin)
	if err != nil {
		return "", fmt.Errorf("%w: open binary %s: %v", ErrReplayBinaryDigestMismatch, absBin, err)
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", fmt.Errorf("%w: hash binary %s: %v", ErrReplayBinaryDigestMismatch, absBin, err)
	}
	gotHex := hex.EncodeToString(h.Sum(nil))
	if gotHex != expectedHex {
		return "", fmt.Errorf("%w: binary %s sha256=%s, want %s", ErrReplayBinaryDigestMismatch, absBin, gotHex, expectedHex)
	}
	return absBin, nil
}

type adaptiveReasoningReport struct {
	DepthVsWidth struct {
		Passed bool `json:"passed"`
		Arms   []struct {
			Arm    string `json:"arm"`
			Passed bool   `json:"passed"`
		} `json:"arms"`
	} `json:"depth_vs_width"`
	StarterMemoria struct {
		Passed               bool `json:"passed"`
		TrainedVsColdLogLoss struct {
			ControlEstimate   float64 `json:"control_estimate"`
			CandidateEstimate float64 `json:"candidate_estimate"`
			ObservedDelta     float64 `json:"observed_delta"`
			TaskCount         int     `json:"task_count"`
		} `json:"trained_vs_cold_log_loss"`
	} `json:"starter_memoria"`
	TargetedCogitos struct {
		Passed   bool `json:"passed"`
		ReworkV2 struct {
			Passed         bool `json:"passed"`
			ControlMetrics struct {
				LogLoss float64 `json:"log_loss"`
			} `json:"control_metrics"`
			CandidateMetrics struct {
				LogLoss float64 `json:"log_loss"`
			} `json:"candidate_metrics"`
			CohortStats struct {
				GradedTasks int `json:"graded_tasks"`
			} `json:"cohort_stats"`
		} `json:"rework_v2"`
		Critic struct {
			Passed                   bool    `json:"passed"`
			ChecklistAccuracy        float64 `json:"checklist_accuracy"`
			ConditionalPanelAccuracy float64 `json:"conditional_panel_accuracy"`
			CohortStats              struct {
				GradedTasks int `json:"graded_tasks"`
			} `json:"cohort_stats"`
		} `json:"critic"`
	} `json:"targeted_cogitos"`
	Invariants struct {
		Passed bool `json:"passed"`
		Checks []struct {
			Name   string `json:"name"`
			Passed bool   `json:"passed"`
		} `json:"checks"`
	} `json:"invariants"`
	AllPassed bool `json:"all_passed"`
}

func runAdaptiveReasoningReplay(ctx context.Context, nodeID string, spec OfflineReplaySpec) (coretatrix.Result, error) {
	ablationFlag := nodeID
	if nodeID == "rework" || nodeID == "critic" {
		ablationFlag = "cogitos"
	}
	resamples := spec.Resamples
	if resamples <= 0 {
		resamples = defaultAdaptiveResamples
	}
	args := []string{
		"--format", "json",
		"--ablation", ablationFlag,
		"--seed", strconv.FormatUint(spec.Seed, 10),
		"--resamples", strconv.Itoa(resamples),
	}
	stdout, stderr, runErr := execPinnedBinary(ctx, spec.BinaryPath, spec.WorkDir, args...)
	if ctx.Err() != nil {
		return coretatrix.Result{}, ctx.Err()
	}

	var rep adaptiveReasoningReport
	jsonErr := json.Unmarshal(stdout, &rep)
	if runErr != nil && jsonErr != nil {
		return coretatrix.Result{}, fmt.Errorf("nectere-offline: %s (%s) failed: %v (%s)", spec.Kind, nodeID, runErr, strings.TrimSpace(string(stderr)))
	}
	if jsonErr != nil {
		return coretatrix.Result{}, fmt.Errorf("nectere-offline: decode %s JSON for %s: %w", spec.Kind, nodeID, jsonErr)
	}

	evSum := sha256Hex(stdout)
	invariantsFailed := false
	for _, chk := range rep.Invariants.Checks {
		if !chk.Passed {
			invariantsFailed = true
			break
		}
	}
	if invariantsFailed {
		return coretatrix.Result{
			Decision: "blocked",
			Cohort:   "eval",
			Evidence: "sha256:" + evSum,
			Reason:   fmt.Sprintf("adaptive-reasoning-replay (%s): invariant audit failed", nodeID),
		}, nil
	}

	var (
		passed  bool
		reason  string
		ctrlMet *coretatrix.MetricSummary
		trtMet  *coretatrix.MetricSummary
	)
	switch nodeID {
	case "depth":
		passed = rep.DepthVsWidth.Passed
		reason = fmt.Sprintf("adaptive-reasoning-replay depth passed=%t (%d arms)", passed, len(rep.DepthVsWidth.Arms))
	case "starter":
		passed = rep.StarterMemoria.Passed
		b := rep.StarterMemoria.TrainedVsColdLogLoss
		reason = fmt.Sprintf("adaptive-reasoning-replay starter passed=%t (delta=%.4f)", passed, b.ObservedDelta)
		if b.TaskCount > 0 {
			ctrlMet = &coretatrix.MetricSummary{Name: "cold_log_loss", Mean: b.ControlEstimate, Samples: uint64(b.TaskCount), Unit: "nats"}
			trtMet = &coretatrix.MetricSummary{Name: "cold_log_loss", Mean: b.CandidateEstimate, Samples: uint64(b.TaskCount), Unit: "nats"}
		}
	case "rework":
		passed = rep.TargetedCogitos.Passed && rep.TargetedCogitos.ReworkV2.Passed
		rw := rep.TargetedCogitos.ReworkV2
		reason = fmt.Sprintf("adaptive-reasoning-replay rework passed=%t (log_loss %.4f -> %.4f)", passed, rw.ControlMetrics.LogLoss, rw.CandidateMetrics.LogLoss)
		if rw.CohortStats.GradedTasks > 0 {
			ctrlMet = &coretatrix.MetricSummary{Name: "log_loss", Mean: rw.ControlMetrics.LogLoss, Samples: uint64(rw.CohortStats.GradedTasks), Unit: "nats"}
			trtMet = &coretatrix.MetricSummary{Name: "log_loss", Mean: rw.CandidateMetrics.LogLoss, Samples: uint64(rw.CohortStats.GradedTasks), Unit: "nats"}
		}
	case "critic":
		passed = rep.TargetedCogitos.Passed && rep.TargetedCogitos.Critic.Passed
		cr := rep.TargetedCogitos.Critic
		reason = fmt.Sprintf("adaptive-reasoning-replay critic passed=%t (acc %.3f -> %.3f)", passed, cr.ChecklistAccuracy, cr.ConditionalPanelAccuracy)
		if cr.CohortStats.GradedTasks > 0 {
			ctrlMet = &coretatrix.MetricSummary{Name: "accuracy", Mean: cr.ChecklistAccuracy, Samples: uint64(cr.CohortStats.GradedTasks), Unit: "ratio"}
			trtMet = &coretatrix.MetricSummary{Name: "accuracy", Mean: cr.ConditionalPanelAccuracy, Samples: uint64(cr.CohortStats.GradedTasks), Unit: "ratio"}
		}
	}

	if !passed {
		return coretatrix.Result{
			Decision:         "inconclusive",
			Cohort:           "eval",
			Evidence:         "sha256:" + evSum,
			Reason:           reason,
			ControlMetrics:   ctrlMet,
			TreatmentMetrics: trtMet,
		}, nil
	}
	if runErr != nil {
		// Binary exited non-zero even though section passed (e.g., overall AllPassed false); do not advance.
		return coretatrix.Result{
			Decision:         "inconclusive",
			Cohort:           "eval",
			Evidence:         "sha256:" + evSum,
			Reason:           fmt.Sprintf("%s (command exited non-zero: %v)", reason, runErr),
			ControlMetrics:   ctrlMet,
			TreatmentMetrics: trtMet,
		}, nil
	}
	return coretatrix.Result{
		Decision:         "advance",
		Candidate:        nodeID + "-ablation-v1",
		WinTier:          1,
		InterfaceOK:      true,
		Cohort:           "eval",
		Evidence:         "sha256:" + evSum,
		Reason:           reason,
		ControlMetrics:   ctrlMet,
		TreatmentMetrics: trtMet,
	}, nil
}

type contextElasticReplayReport struct {
	SchemaVersion          string `json:"schema_version"`
	SyntheticQualification bool   `json:"synthetic_qualification"`
	LiveProviderCalls      int    `json:"live_provider_calls"`
	Report                 struct {
		Mode                  string `json:"mode"`
		Arm                   string `json:"arm"`
		UniqueEvents          int    `json:"unique_events"`
		StreamGaps            []any  `json:"stream_gaps"`
		ZeroInterferenceCheck bool   `json:"zero_interference_check"`
		ReportDigest          string `json:"report_digest"`
	} `json:"report"`
}

func runContextElasticReplay(ctx context.Context, spec OfflineReplaySpec, workRoot string) (coretatrix.Result, error) {
	if workRoot != "" {
		if err := os.MkdirAll(workRoot, 0o700); err != nil {
			return coretatrix.Result{}, fmt.Errorf("nectere-offline: create workRoot %s: %w", workRoot, err)
		}
	}
	outDir, err := os.MkdirTemp(workRoot, "context-elastic-*")
	if err != nil {
		return coretatrix.Result{}, fmt.Errorf("nectere-offline: create temp out dir: %w", err)
	}
	defer os.RemoveAll(outDir)

	_, stderr, runErr := execPinnedBinary(ctx, spec.BinaryPath, spec.WorkDir,
		"replay", "-mode", "shadow", "-arm", "A", "-out", outDir)
	if ctx.Err() != nil {
		return coretatrix.Result{}, ctx.Err()
	}
	if runErr != nil {
		return coretatrix.Result{}, fmt.Errorf("nectere-offline: %s failed: %v (%s)", spec.Kind, runErr, strings.TrimSpace(string(stderr)))
	}

	reportPath := filepath.Join(outDir, "replay_report.json")
	f, err := os.Open(reportPath)
	if err != nil {
		return coretatrix.Result{}, fmt.Errorf("nectere-offline: open %s: %w", reportPath, err)
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxResponseBytes+1))
	if err != nil {
		return coretatrix.Result{}, fmt.Errorf("nectere-offline: read %s: %w", reportPath, err)
	}
	if len(raw) > maxResponseBytes {
		return coretatrix.Result{}, fmt.Errorf("nectere-offline: %s exceeded %d bytes", reportPath, maxResponseBytes)
	}
	var rep contextElasticReplayReport
	if err := json.Unmarshal(raw, &rep); err != nil {
		return coretatrix.Result{}, fmt.Errorf("nectere-offline: decode %s: %w", reportPath, err)
	}
	evSum := sha256Hex(raw)
	if rep.SchemaVersion == "" || rep.LiveProviderCalls != 0 || !rep.Report.ZeroInterferenceCheck ||
		len(rep.Report.StreamGaps) > 0 || rep.Report.UniqueEvents <= 0 || rep.Report.ReportDigest == "" {
		return coretatrix.Result{
			Decision:    "blocked",
			InterfaceOK: false,
			Cohort:      "eval",
			Evidence:    "sha256:" + evSum,
			Reason:      fmt.Sprintf("context-elastic-replay shadow invariants failed (live_calls=%d zero_interference=%t gaps=%d events=%d)", rep.LiveProviderCalls, rep.Report.ZeroInterferenceCheck, len(rep.Report.StreamGaps), rep.Report.UniqueEvents),
		}, nil
	}
	// Synthetic qualification fixture verifies interface & zero-interference only, never live causal win.
	return coretatrix.Result{
		Decision:    "proceed",
		InterfaceOK: true,
		Cohort:      "eval",
		Evidence:    "sha256:" + evSum,
		Reason:      fmt.Sprintf("context-elastic-replay synthetic shadow check passed (events=%d zero_interference=true)", rep.Report.UniqueEvents),
	}, nil
}

func runInlineInquiryReplay(ctx context.Context, spec OfflineReplaySpec, workRoot string) (coretatrix.Result, error) {
	workDir := spec.WorkDir
	if workDir == "" {
		workDir = workRoot
	}
	if workDir == "" {
		workDir = filepath.Dir(spec.BinaryPath)
	}
	stdout, stderr, runErr := execPinnedBinary(ctx, spec.BinaryPath, workDir)
	if ctx.Err() != nil {
		return coretatrix.Result{}, ctx.Err()
	}
	if runErr != nil {
		return coretatrix.Result{}, fmt.Errorf("nectere-offline: %s failed: %v (%s)", spec.Kind, runErr, strings.TrimSpace(string(stderr)))
	}

	r := csv.NewReader(bytes.NewReader(stdout))
	records, err := r.ReadAll()
	if err != nil {
		return coretatrix.Result{}, fmt.Errorf("nectere-offline: parse %s CSV: %w", spec.Kind, err)
	}
	evSum := sha256Hex(stdout)
	if len(records) < 2 {
		return coretatrix.Result{
			Decision:    "blocked",
			InterfaceOK: false,
			Cohort:      "eval",
			Evidence:    "sha256:" + evSum,
			Reason:      fmt.Sprintf("inline-inquiry CSV has insufficient rows (%d)", len(records)),
		}, nil
	}

	header := records[0]
	colIdx := make(map[string]int, len(header))
	for i, col := range header {
		colIdx[strings.TrimSpace(col)] = i
	}
	requiredCols := []string{"panel", "policy", "queries", "exact", "reads"}
	for _, reqCol := range requiredCols {
		if _, ok := colIdx[reqCol]; !ok {
			return coretatrix.Result{
				Decision:    "blocked",
				InterfaceOK: false,
				Cohort:      "eval",
				Evidence:    "sha256:" + evSum,
				Reason:      fmt.Sprintf("inline-inquiry CSV missing required column %q", reqCol),
			}, nil
		}
	}
	for rowIdx, row := range records[1:] {
		if len(row) != len(header) {
			return coretatrix.Result{
				Decision:    "blocked",
				InterfaceOK: false,
				Cohort:      "eval",
				Evidence:    "sha256:" + evSum,
				Reason:      fmt.Sprintf("inline-inquiry CSV row %d column count %d != %d", rowIdx+1, len(row), len(header)),
			}, nil
		}
		queries, qErr := strconv.Atoi(strings.TrimSpace(row[colIdx["queries"]]))
		exact, eErr := strconv.Atoi(strings.TrimSpace(row[colIdx["exact"]]))
		reads, rErr := strconv.Atoi(strings.TrimSpace(row[colIdx["reads"]]))
		if qErr != nil || eErr != nil || rErr != nil || queries <= 0 || exact < 0 || exact > queries || reads < 0 {
			return coretatrix.Result{
				Decision:    "blocked",
				InterfaceOK: false,
				Cohort:      "eval",
				Evidence:    "sha256:" + evSum,
				Reason:      fmt.Sprintf("inline-inquiry CSV row %d invalid counters", rowIdx+1),
			}, nil
		}
	}

	return coretatrix.Result{
		Decision:    "proceed",
		InterfaceOK: true,
		Cohort:      "eval",
		Evidence:    "sha256:" + evSum,
		Reason:      fmt.Sprintf("inline-inquiry deterministic CSV verified (%d data rows)", len(records)-1),
	}, nil
}

type consiliumReplayReport struct {
	Windows     int `json:"Windows"`
	Questions   int `json:"Questions"`
	Turns       int `json:"Turns"`
	Changes     int `json:"Changes"`
	Matches     int `json:"Matches"`
	SoloMatches int `json:"SoloMatches"`
}

func runConsiliumReplay(ctx context.Context, spec OfflineReplaySpec) (coretatrix.Result, error) {
	stdout, stderr, runErr := execPinnedBinary(ctx, spec.BinaryPath, spec.WorkDir)
	if ctx.Err() != nil {
		return coretatrix.Result{}, ctx.Err()
	}
	if runErr != nil {
		return coretatrix.Result{}, fmt.Errorf("nectere-offline: %s failed: %v (%s)", spec.Kind, runErr, strings.TrimSpace(string(stderr)))
	}
	var rep consiliumReplayReport
	if err := json.Unmarshal(stdout, &rep); err != nil {
		return coretatrix.Result{}, fmt.Errorf("nectere-offline: decode %s JSON: %w", spec.Kind, err)
	}
	evSum := sha256Hex(stdout)
	valid := rep.Windows > 0 &&
		rep.Questions >= rep.Windows &&
		rep.Turns >= 0 &&
		rep.Changes >= 0 && rep.Changes <= rep.Turns &&
		rep.Matches >= 0 && rep.Matches <= rep.Questions &&
		rep.SoloMatches >= 0 && rep.SoloMatches <= rep.Questions
	if !valid {
		return coretatrix.Result{
			Decision:    "blocked",
			InterfaceOK: false,
			Cohort:      "eval",
			Evidence:    "sha256:" + evSum,
			Reason:      fmt.Sprintf("consilium report invariant violation: %+v", rep),
		}, nil
	}
	return coretatrix.Result{
		Decision:    "proceed",
		InterfaceOK: true,
		Cohort:      "eval",
		Evidence:    "sha256:" + evSum,
		Reason:      fmt.Sprintf("consilium scripted delivery fixture verified (windows=%d matches=%d solo=%d)", rep.Windows, rep.Matches, rep.SoloMatches),
	}, nil
}

func execPinnedBinary(ctx context.Context, binPath, workDir string, args ...string) ([]byte, []byte, error) {
	cmd := exec.CommandContext(ctx, binPath, args...)
	if workDir != "" {
		cmd.Dir = workDir
	}
	var stdout, stderr limitedBuffer
	stdout.max = maxResponseBytes
	stderr.max = 64 << 10
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if stdout.overflow {
		return nil, stderr.buf.Bytes(), fmt.Errorf("stdout exceeded %d bytes", stdout.max)
	}
	return stdout.buf.Bytes(), stderr.buf.Bytes(), err
}

type limitedBuffer struct {
	buf      bytes.Buffer
	max      int
	overflow bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if b.buf.Len()+len(p) > b.max {
		b.overflow = true
		return 0, fmt.Errorf("output exceeded %d bytes", b.max)
	}
	return b.buf.Write(p)
}

func sha256Hex(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
