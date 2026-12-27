package localtrial

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/WillBeebe/ada/tatrix"
)

const (
	// QueueEvaluatorSelector identifies the deterministic synthetic queue policy evaluator.
	QueueEvaluatorSelector = "local_queue_policy_v1"
	// QueueWorkloadSchema is the strict schema identifier for queue workload JSON inputs.
	QueueWorkloadSchema = "catena.standalone-queue-workload/v1"
)

// QueueJob represents one synthetic non-preemptive job with integer millisecond timings.
type QueueJob struct {
	JobID      string `json:"job_id"`
	ArrivalMS  int64  `json:"arrival_ms"`
	WorkMS     int64  `json:"work_ms"`
	DeadlineMS int64  `json:"deadline_ms"`
	Priority   int    `json:"priority"`
}

// QueueWorkload contains named disjoint splits of deterministic QueueJobs.
type QueueWorkload struct {
	Schema      string                `json:"schema"`
	Synthetic   bool                  `json:"synthetic"`
	Description string                `json:"description,omitempty"`
	Splits      map[string][]QueueJob `json:"splits"`
}

// QueueSimSummary captures deterministic simulation outcomes for one policy on one split.
type QueueSimSummary struct {
	Policy          string
	TotalJobs       int
	MissedDeadlines int
	MissRateBPS     int64
	TotalFlowMS     int64
	MeanFlowMS      int64
	Order           []string
	JobMissed       map[string]bool
	JobDurationMS   map[string]int64
}

// QueueEvaluator implements deterministic offline queue-ordering evaluation comparing a
// treatment policy against a control policy across separate dev and holdout splits.
type QueueEvaluator struct{}

func (QueueEvaluator) Selector() string { return QueueEvaluatorSelector }
func (QueueEvaluator) Revision() string { return "v1" }

// Evaluate simulates the requested split deterministically under control and treatment policies.
func (QueueEvaluator) Evaluate(ctx context.Context, req EvalRequest) (EvalOutput, error) {
	if err := ctx.Err(); err != nil {
		return EvalOutput{}, err
	}
	w, err := parseQueueWorkload(req.WorkloadBytes)
	if err != nil {
		return EvalOutput{}, err
	}

	if req.IsProtocolFreeze {
		devJobs := w.Splits["dev"]
		holdoutJobs := w.Splits["holdout"]
		r1, err := simulateQueue(devJobs, req.ControlPolicy)
		if err != nil {
			return EvalOutput{}, err
		}
		r2, err := simulateQueue(devJobs, req.ControlPolicy)
		if err != nil {
			return EvalOutput{}, err
		}
		mismatches := 0
		if r1.MissedDeadlines != r2.MissedDeadlines || r1.MissRateBPS != r2.MissRateBPS || !slices.Equal(r1.Order, r2.Order) {
			mismatches++
		}
		if mismatches > 0 {
			return EvalOutput{
				Decision:         "blocked",
				VerifiedFallback: req.RollbackPath,
				Reason:           fmt.Sprintf("nondeterministic replay for control=%s (%d mismatches)", req.ControlPolicy, mismatches),
			}, nil
		}
		return EvalOutput{
			Decision:    "proceed",
			InterfaceOK: true,
			Reason: fmt.Sprintf("verified deterministic replay of control=%s (%d dev jobs, %d disjoint holdout jobs, 0 mismatches, %d bps)",
				req.ControlPolicy, len(devJobs), len(holdoutJobs), r1.MissRateBPS),
			ControlMetrics: &tatrix.MetricSummary{
				Name:    "mismatches",
				Mean:    0,
				Unit:    "count",
				Samples: uint64(len(devJobs)),
			},
			TreatmentMetrics: &tatrix.MetricSummary{
				Name:    "mismatches",
				Mean:    0,
				Unit:    "count",
				Samples: uint64(len(devJobs)),
			},
			Details: map[string]any{
				"control_miss_rate_bps": r1.MissRateBPS,
				"dev_jobs":              len(devJobs),
				"holdout_jobs":          len(holdoutJobs),
				"mismatches":            0,
			},
		}, nil
	}

	splitJobs, ok := w.Splits[req.Split]
	if !ok || len(splitJobs) == 0 {
		return EvalOutput{}, fmt.Errorf("%w: missing split %q", ErrInvalidConfig, req.Split)
	}
	ctrlSim, err := simulateQueue(splitJobs, req.ControlPolicy)
	if err != nil {
		return EvalOutput{}, err
	}
	trtSim, err := simulateQueue(splitJobs, req.TreatmentPolicy)
	if err != nil {
		return EvalOutput{}, err
	}

	ctrlVal, trtVal, unit, err := selectQueueMetric(req.PrimaryMetric, ctrlSim, trtSim)
	if err != nil {
		return EvalOutput{}, err
	}

	improved, harmed := compareDirection(req.MetricDirection, ctrlVal, trtVal)
	ctrlSummary := &tatrix.MetricSummary{
		Name:    req.PrimaryMetric,
		Mean:    ctrlVal,
		Unit:    unit,
		Samples: uint64(ctrlSim.TotalJobs),
	}
	trtSummary := &tatrix.MetricSummary{
		Name:    req.PrimaryMetric,
		Mean:    trtVal,
		Unit:    unit,
		Samples: uint64(trtSim.TotalJobs),
	}

	obs := buildQueueObservations(req, splitJobs, ctrlSim, trtSim)
	details := map[string]any{
		"control_misses":   ctrlSim.MissedDeadlines,
		"treatment_misses": trtSim.MissedDeadlines,
		"control_bps":      ctrlSim.MissRateBPS,
		"treatment_bps":    trtSim.MissRateBPS,
		"split":            req.Split,
	}

	if improved {
		winTier := uint8(1)
		holdoutVerified := false
		if req.Holdout {
			winTier = 2
			holdoutVerified = true
		}
		return EvalOutput{
			Decision:         "advance",
			Candidate:        req.TreatmentPolicy,
			Reason:           fmt.Sprintf("%s improved %s (%s): %.0f vs control %s %.0f on %s split (%d jobs)", req.TreatmentPolicy, req.PrimaryMetric, req.MetricDirection, trtVal, req.ControlPolicy, ctrlVal, req.Split, len(splitJobs)),
			InterfaceOK:      true,
			WinTier:          winTier,
			HoldoutVerified:  holdoutVerified,
			ControlMetrics:   ctrlSummary,
			TreatmentMetrics: trtSummary,
			Observations:     obs,
			Details:          details,
		}, nil
	}
	if harmed {
		return EvalOutput{
			Decision:         "retire",
			VerifiedFallback: req.RollbackPath,
			Reason:           fmt.Sprintf("%s regressed %s (%s): %.0f vs control %s %.0f on %s split", req.TreatmentPolicy, req.PrimaryMetric, req.MetricDirection, trtVal, req.ControlPolicy, ctrlVal, req.Split),
			ControlMetrics:   ctrlSummary,
			TreatmentMetrics: trtSummary,
			Observations:     obs,
			Details:          details,
		}, nil
	}
	return EvalOutput{
		Decision:         "inconclusive",
		VerifiedFallback: req.RollbackPath,
		Reason:           fmt.Sprintf("%s tied control %s on %s (%.0f == %.0f) on %s split", req.TreatmentPolicy, req.ControlPolicy, req.PrimaryMetric, trtVal, ctrlVal, req.Split),
		ControlMetrics:   ctrlSummary,
		TreatmentMetrics: trtSummary,
		Observations:     obs,
		Details:          details,
	}, nil
}

func parseQueueWorkload(raw []byte) (QueueWorkload, error) {
	var w QueueWorkload
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&w); err != nil {
		return QueueWorkload{}, fmt.Errorf("%w: decode queue workload: %v", ErrInvalidConfig, err)
	}
	if dec.Decode(new(any)) != io.EOF {
		return QueueWorkload{}, fmt.Errorf("%w: trailing workload data", ErrInvalidConfig)
	}
	if w.Schema != QueueWorkloadSchema {
		return QueueWorkload{}, fmt.Errorf("%w: unexpected workload schema %q", ErrInvalidConfig, w.Schema)
	}
	if len(w.Splits["dev"]) == 0 || len(w.Splits["holdout"]) == 0 {
		return QueueWorkload{}, fmt.Errorf("%w: queue workload requires non-empty dev and holdout splits", ErrInvalidConfig)
	}
	seenGlobal := map[string]string{}
	for splitName, jobs := range w.Splits {
		for _, j := range jobs {
			if strings.TrimSpace(j.JobID) == "" || j.WorkMS <= 0 || j.ArrivalMS < 0 || j.DeadlineMS <= j.ArrivalMS {
				return QueueWorkload{}, fmt.Errorf("%w: invalid job %+v in split %q", ErrInvalidConfig, j, splitName)
			}
			if prevSplit, dup := seenGlobal[j.JobID]; dup {
				return QueueWorkload{}, fmt.Errorf("%w: duplicate job_id %q across splits (%s, %s)", ErrInvalidConfig, j.JobID, prevSplit, splitName)
			}
			seenGlobal[j.JobID] = splitName
		}
	}
	return w, nil
}

func simulateQueue(jobs []QueueJob, policy string) (QueueSimSummary, error) {
	norm := normalizeQueuePolicy(policy)
	if norm == "" {
		return QueueSimSummary{}, fmt.Errorf("%w: unsupported queue policy %q", ErrInvalidConfig, policy)
	}
	n := len(jobs)
	done := make([]bool, n)
	remaining := n
	var now int64
	misses := 0
	var totalFlow int64
	order := make([]string, 0, n)
	jobMissed := make(map[string]bool, n)
	jobDur := make(map[string]int64, n)

	for remaining > 0 {
		ready := make([]int, 0, remaining)
		minArrival := int64(-1)
		for i, j := range jobs {
			if done[i] {
				continue
			}
			if j.ArrivalMS <= now {
				ready = append(ready, i)
			}
			if minArrival < 0 || j.ArrivalMS < minArrival {
				minArrival = j.ArrivalMS
			}
		}
		if len(ready) == 0 {
			now = minArrival
			for i, j := range jobs {
				if !done[i] && j.ArrivalMS <= now {
					ready = append(ready, i)
				}
			}
		}

		chosen := ready[0]
		for _, idx := range ready[1:] {
			if queueLess(norm, now, jobs[idx], idx, jobs[chosen], chosen) {
				chosen = idx
			}
		}
		j := jobs[chosen]
		done[chosen] = true
		remaining--
		finish := now + j.WorkMS
		now = finish
		missed := finish > j.DeadlineMS
		if missed {
			misses++
		}
		flow := finish - j.ArrivalMS
		totalFlow += flow
		order = append(order, j.JobID)
		jobMissed[j.JobID] = missed
		jobDur[j.JobID] = flow
	}

	missBPS := int64(misses) * 10000 / int64(n)
	meanFlow := totalFlow / int64(n)
	return QueueSimSummary{
		Policy:          policy,
		TotalJobs:       n,
		MissedDeadlines: misses,
		MissRateBPS:     missBPS,
		TotalFlowMS:     totalFlow,
		MeanFlowMS:      meanFlow,
		Order:           order,
		JobMissed:       jobMissed,
		JobDurationMS:   jobDur,
	}, nil
}

func normalizeQueuePolicy(policy string) string {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "fifo":
		return "fifo"
	case "least_slack_first", "lsf":
		return "lsf"
	case "earliest_deadline_first", "edf":
		return "edf"
	case "shortest_job_first", "sjf":
		return "sjf"
	case "longest_job_first", "longest_job_first_bad_branch", "ljf":
		return "ljf"
	default:
		return ""
	}
}

func queueLess(policy string, now int64, a QueueJob, ia int, b QueueJob, ib int) bool {
	switch policy {
	case "fifo":
		if a.ArrivalMS != b.ArrivalMS {
			return a.ArrivalMS < b.ArrivalMS
		}
		return ia < ib
	case "lsf":
		sa := (a.DeadlineMS - now) - a.WorkMS
		sb := (b.DeadlineMS - now) - b.WorkMS
		if sa != sb {
			return sa < sb
		}
		if a.DeadlineMS != b.DeadlineMS {
			return a.DeadlineMS < b.DeadlineMS
		}
		if a.ArrivalMS != b.ArrivalMS {
			return a.ArrivalMS < b.ArrivalMS
		}
		return ia < ib
	case "edf":
		if a.DeadlineMS != b.DeadlineMS {
			return a.DeadlineMS < b.DeadlineMS
		}
		if a.ArrivalMS != b.ArrivalMS {
			return a.ArrivalMS < b.ArrivalMS
		}
		return ia < ib
	case "sjf":
		if a.WorkMS != b.WorkMS {
			return a.WorkMS < b.WorkMS
		}
		if a.DeadlineMS != b.DeadlineMS {
			return a.DeadlineMS < b.DeadlineMS
		}
		return ia < ib
	case "ljf":
		if a.WorkMS != b.WorkMS {
			return a.WorkMS > b.WorkMS
		}
		if a.ArrivalMS != b.ArrivalMS {
			return a.ArrivalMS < b.ArrivalMS
		}
		return ia < ib
	default:
		return ia < ib
	}
}

func selectQueueMetric(metric string, ctrl, trt QueueSimSummary) (ctrlVal, trtVal float64, unit string, err error) {
	switch metric {
	case "deadline_miss_rate_bps":
		return float64(ctrl.MissRateBPS), float64(trt.MissRateBPS), "bps", nil
	case "mean_flow_ms":
		return float64(ctrl.MeanFlowMS), float64(trt.MeanFlowMS), "ms", nil
	case "deadline_miss_count":
		return float64(ctrl.MissedDeadlines), float64(trt.MissedDeadlines), "count", nil
	default:
		return 0, 0, "", fmt.Errorf("%w: unsupported queue primary_metric %q", ErrInvalidConfig, metric)
	}
}

func compareDirection(dir string, ctrl, trt float64) (improved, harmed bool) {
	switch dir {
	case DirectionMinimize:
		return trt < ctrl, trt > ctrl
	case DirectionMaximize:
		return trt > ctrl, trt < ctrl
	default:
		return false, false
	}
}

func buildQueueObservations(req EvalRequest, jobs []QueueJob, ctrlSim, trtSim QueueSimSummary) []tatrix.JobObservation {
	obs := make([]tatrix.JobObservation, 0, len(jobs)*2)
	for _, j := range jobs {
		cMiss := ctrlSim.JobMissed[j.JobID]
		cQual := 0.0
		if cMiss {
			cQual = 10000.0
		}
		obs = append(obs, tatrix.JobObservation{
			JobID:              req.OperationID + ":ctrl:" + j.JobID,
			TerminalGeneration: 1,
			NodeID:             req.NodeID,
			Cohort:             "eval",
			HoldoutSplit:       req.Holdout,
			IsTreatment:        false,
			Arm:                "control",
			Quality:            cQual,
			FirstPassAccept:    !cMiss,
			DurationMS:         ctrlSim.JobDurationMS[j.JobID],
		})
		tMiss := trtSim.JobMissed[j.JobID]
		tQual := 0.0
		if tMiss {
			tQual = 10000.0
		}
		obs = append(obs, tatrix.JobObservation{
			JobID:              req.OperationID + ":trt:" + j.JobID,
			TerminalGeneration: 1,
			NodeID:             req.NodeID,
			Cohort:             "eval",
			HoldoutSplit:       req.Holdout,
			IsTreatment:        true,
			Arm:                "treatment",
			Quality:            tQual,
			FirstPassAccept:    !tMiss,
			DurationMS:         trtSim.JobDurationMS[j.JobID],
		})
	}
	return obs
}
