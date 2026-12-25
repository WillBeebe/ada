package tatrix

import (
	"math"
	"slices"
	"sort"
)

// JobObservation represents a single completed job telemetry event streamed on job finish.
type JobObservation struct {
	JobID              string   `json:"job_id"`
	TerminalGeneration uint64   `json:"terminal_generation"`
	NodeID             string   `json:"node_id"`
	Cohort             string   `json:"cohort"` // "prod" | "eval" | "dev" | "doc"
	ActuallyExposed    bool     `json:"actually_exposed"`
	HoldoutSplit       bool     `json:"holdout_split,omitempty"`
	IsTreatment        bool     `json:"is_treatment"`
	Arm                string   `json:"arm,omitempty"`
	Quality            float64  `json:"quality"`
	ControlBaseline    float64  `json:"control_baseline,omitempty"`
	FirstPassAccept    bool     `json:"first_pass_accept"`
	Rework             bool     `json:"rework"`
	InferenceCostUSD   float64  `json:"inference_cost_usd"`
	EvalCostUSD        float64  `json:"eval_cost_usd"`
	DurationMS         int64    `json:"duration_ms"`
	HasError           bool     `json:"has_error"`
	TailLatencyMS      float64  `json:"tail_latency_ms"`
	RealizedImpactUSD  float64  `json:"realized_impact_usd,omitempty"`
	MissingTelemetry   []string `json:"missing_telemetry,omitempty"`
}

// NodeStatsSnapshot summarizes incremental metrics for one node separated by cohort and holdout.
type NodeStatsSnapshot struct {
	NodeID               string  `json:"node_id"`
	EvidenceVersion      uint64  `json:"evidence_version"`
	ProdExposedCount     uint64  `json:"prod_exposed_count"`
	NonProdEvalCount     uint64  `json:"non_prod_eval_count"`
	HoldoutCount         uint64  `json:"holdout_count"`
	ControlSamples       uint64  `json:"control_samples"`
	TreatmentSamples     uint64  `json:"treatment_samples"`
	ControlMean          float64 `json:"control_mean"`
	TreatmentMean        float64 `json:"treatment_mean"`
	AbsoluteLift         float64 `json:"absolute_lift"`
	RelativeLiftPct      float64 `json:"relative_lift_pct"`
	Uncertainty95        float64 `json:"uncertainty_95"`
	FirstPassAcceptRate  float64 `json:"first_pass_accept_rate"`
	ReworkRate           float64 `json:"rework_rate"`
	ErrorRate            float64 `json:"error_rate"`
	ControlErrorRate     float64 `json:"control_error_rate"`
	TailLatencyP95MS     float64 `json:"tail_latency_p95_ms"`
	ControlTailLatencyMS float64 `json:"control_tail_latency_ms"`
	RealizedImpactUSD    float64 `json:"realized_impact_usd"`
	InferenceCostUSD     float64 `json:"inference_cost_usd"`
	EvalCostUSD          float64 `json:"eval_cost_usd"`
	TotalDurationMS      int64   `json:"total_duration_ms"`
	MissingCount         uint64  `json:"missing_count"`
	TelemetryCoveragePct float64 `json:"telemetry_coverage_pct"`
}

type jobContribution struct {
	Generation uint64
	Obs        JobObservation
}

type welfordAcc struct {
	N    uint64
	Mean float64
	M2   float64
}

func (w *welfordAcc) Add(x float64) {
	w.N++
	delta := x - w.Mean
	w.Mean += delta / float64(w.N)
	delta2 := x - w.Mean
	w.M2 += delta * delta2
}

func (w welfordAcc) StdErr() float64 {
	if w.N < 2 {
		return 0
	}
	varSample := w.M2 / float64(w.N-1)
	if varSample < 0 {
		varSample = 0
	}
	return math.Sqrt(varSample / float64(w.N))
}

type nodeAccumulator struct {
	NodeID          string
	EvidenceVersion uint64
	Jobs            map[string]JobObservation // deduplicated by TerminalGeneration per jobID
}

// StatsStore maintains exact per-node incremental statistics without cross-cohort conflation.
type StatsStore struct {
	jobs  map[string]jobContribution
	nodes map[string]*nodeAccumulator
}

func NewStatsStore() *StatsStore {
	return &StatsStore{
		jobs:  map[string]jobContribution{},
		nodes: map[string]*nodeAccumulator{},
	}
}

// Ingest processes a batch of completed job observations incrementally, deduplicating
// stale terminal generations and returning the sorted list of affected node IDs.
func (s *StatsStore) Ingest(obs []JobObservation) []string {
	if len(obs) == 0 {
		return nil
	}
	affectedSet := map[string]struct{}{}
	for _, o := range obs {
		if o.JobID == "" || o.NodeID == "" {
			continue
		}
		if o.TerminalGeneration == 0 {
			o.TerminalGeneration = 1
		}
		if o.Cohort == "" {
			o.Cohort = "eval"
		}
		if prev, exists := s.jobs[o.JobID]; exists {
			if o.TerminalGeneration <= prev.Generation {
				// Duplicate or older generation row ignored cleanly.
				continue
			}
			// Remove from old node if reassigned, or overwrite on same node.
			if oldAcc := s.nodes[prev.Obs.NodeID]; oldAcc != nil {
				delete(oldAcc.Jobs, o.JobID)
				oldAcc.EvidenceVersion++
				affectedSet[prev.Obs.NodeID] = struct{}{}
			}
		}
		s.jobs[o.JobID] = jobContribution{Generation: o.TerminalGeneration, Obs: o}
		acc := s.nodes[o.NodeID]
		if acc == nil {
			acc = &nodeAccumulator{
				NodeID: o.NodeID,
				Jobs:   map[string]JobObservation{},
			}
			s.nodes[o.NodeID] = acc
		}
		acc.Jobs[o.JobID] = o
		acc.EvidenceVersion++
		affectedSet[o.NodeID] = struct{}{}
	}
	affected := make([]string, 0, len(affectedSet))
	for id := range affectedSet {
		affected = append(affected, id)
	}
	slices.Sort(affected)
	return affected
}

// Snapshot returns an immutable statistical summary for the given node ID.
// Tuning signals must exclude holdout observations; reporting separates prod vs eval/dev/doc.
func (s *StatsStore) Snapshot(nodeID string) (NodeStatsSnapshot, bool) {
	acc := s.nodes[nodeID]
	if acc == nil {
		return NodeStatsSnapshot{NodeID: nodeID}, false
	}
	snap := NodeStatsSnapshot{
		NodeID:          nodeID,
		EvidenceVersion: acc.EvidenceVersion,
	}
	var ctrl, trt welfordAcc
	var acceptCount, reworkCount, errTreat, errCtrl, totalCount, completeCount uint64
	var treatLatencies, ctrlLatencies []float64

	// Sort job IDs for 100% deterministic floating point accumulation.
	keys := make([]string, 0, len(acc.Jobs))
	for k := range acc.Jobs {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	for _, k := range keys {
		o := acc.Jobs[k]
		totalCount++
		if len(o.MissingTelemetry) == 0 {
			completeCount++
		} else {
			snap.MissingCount++
		}
		snap.InferenceCostUSD += o.InferenceCostUSD
		snap.EvalCostUSD += o.EvalCostUSD
		snap.TotalDurationMS += o.DurationMS

		if o.HoldoutSplit {
			snap.HoldoutCount++
		}
		if o.Cohort == "prod" && o.ActuallyExposed {
			snap.ProdExposedCount++
			snap.RealizedImpactUSD += o.RealizedImpactUSD
		} else if o.Cohort != "prod" {
			snap.NonProdEvalCount++
		}

		// Exclude holdout splits from tuning estimators so confirmation data is never tuned on.
		if !o.HoldoutSplit {
			if o.IsTreatment {
				trt.Add(o.Quality)
				if o.FirstPassAccept {
					acceptCount++
				}
				if o.Rework {
					reworkCount++
				}
				if o.HasError {
					errTreat++
				}
				if o.TailLatencyMS > 0 {
					treatLatencies = append(treatLatencies, o.TailLatencyMS)
				}
			} else {
				ctrl.Add(o.Quality)
				if o.HasError {
					errCtrl++
				}
				if o.TailLatencyMS > 0 {
					ctrlLatencies = append(ctrlLatencies, o.TailLatencyMS)
				}
			}
		}
	}

	snap.ControlSamples = ctrl.N
	snap.TreatmentSamples = trt.N
	snap.ControlMean = ctrl.Mean
	snap.TreatmentMean = trt.Mean
	snap.AbsoluteLift = trt.Mean - ctrl.Mean
	if math.Abs(ctrl.Mean) > 1e-9 {
		snap.RelativeLiftPct = (snap.AbsoluteLift / math.Abs(ctrl.Mean)) * 100.0
	}
	se := math.Hypot(trt.StdErr(), ctrl.StdErr())
	snap.Uncertainty95 = 1.96 * se
	if trt.N > 0 {
		snap.FirstPassAcceptRate = float64(acceptCount) / float64(trt.N)
		snap.ReworkRate = float64(reworkCount) / float64(trt.N)
		snap.ErrorRate = float64(errTreat) / float64(trt.N)
	}
	if ctrl.N > 0 {
		snap.ControlErrorRate = float64(errCtrl) / float64(ctrl.N)
	}
	snap.TailLatencyP95MS = percentile95(treatLatencies)
	snap.ControlTailLatencyMS = percentile95(ctrlLatencies)
	if totalCount > 0 {
		snap.TelemetryCoveragePct = (float64(completeCount) / float64(totalCount)) * 100.0
	}
	return snap, true
}

// AllObservations returns all deduplicated job observations sorted deterministically by JobID.
func (s *StatsStore) AllObservations() []JobObservation {
	keys := make([]string, 0, len(s.jobs))
	for k := range s.jobs {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]JobObservation, 0, len(keys))
	for _, k := range keys {
		out = append(out, s.jobs[k].Obs)
	}
	return out
}

func percentile95(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := append([]float64(nil), vals...)
	sort.Float64s(cp)
	idx := int(math.Ceil(0.95*float64(len(cp)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}
