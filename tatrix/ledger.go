package tatrix

import (
	"math"
	"slices"
	"sort"
	"strings"
)

// LedgerRow contains all receipt-derived scientific, operational, and economic telemetry for a node.
type LedgerRow struct {
	NodeID               string     `json:"node_id"`
	Wave                 string     `json:"wave,omitempty"`
	Title                string     `json:"title,omitempty"`
	Status               string     `json:"status"`
	Stale                bool       `json:"stale,omitempty"`
	StaleReason          string     `json:"stale_reason,omitempty"`
	Hypothesis           string     `json:"hypothesis,omitempty"`
	WhyItExists          string     `json:"why_it_exists,omitempty"`
	Parents              []EdgeSpec `json:"parents,omitempty"`
	BaselineFallback     string     `json:"baseline_or_fallback,omitempty"`
	ExposedJobs          uint64     `json:"exposed_jobs"`
	ControlSamples       uint64     `json:"control_samples"`
	TreatmentSamples     uint64     `json:"treatment_samples"`
	HoldoutSamples       uint64     `json:"holdout_samples,omitempty"`
	ControlMetric        float64    `json:"control_metric"`
	TreatmentMetric      float64    `json:"treatment_metric"`
	AbsoluteLift         float64    `json:"absolute_lift"`
	RelativeLiftPct      float64    `json:"relative_lift_pct"`
	Uncertainty95        float64    `json:"uncertainty_95"`
	ErrorDelta           float64    `json:"error_delta"`
	TailLatencyDeltaMS   float64    `json:"tail_latency_delta_ms"`
	ImplCostUSD          float64    `json:"impl_cost_usd"`
	InferenceCostUSD     float64    `json:"inference_cost_usd"`
	EvalCostUSD          float64    `json:"eval_cost_usd"`
	RollbackCostUSD      float64    `json:"rollback_cost_usd"`
	TotalCostUSD         float64    `json:"total_cost_usd"`
	RealizedImpactUSD    float64    `json:"realized_impact_usd"`
	ProjectedImpactUSD   float64    `json:"projected_impact_usd"`
	OverlapGroup         string     `json:"overlap_group,omitempty"`
	NetRealizedUSD       float64    `json:"net_realized_usd"`
	NetProjectedUSD      float64    `json:"net_projected_usd"`
	ROI                  float64    `json:"roi"`
	NextAction           string     `json:"next_action,omitempty"`
	RollbackStatus       string     `json:"rollback_status,omitempty"`
	CandidatePin         string     `json:"candidate_pin,omitempty"`
	TelemetryCoveragePct float64    `json:"telemetry_coverage_pct"`
	DurationMS           int64      `json:"duration_ms,omitempty"`
	NegativeResult       bool       `json:"negative_result,omitempty"`
}

// ValueLedger is a sortable value ledger rebuilt deterministically from durable receipts.
type ValueLedger struct {
	SortBy     string      `json:"sort_by"`
	Descending bool        `json:"descending"`
	Rows       []LedgerRow `json:"rows"`
}

// PortfolioSummary separates realized impact on exposed jobs vs projected full-adoption
// impact minus total experiment cost without double-counting overlapping gains.
type PortfolioSummary struct {
	RealizedExposedImpactUSD       float64 `json:"realized_exposed_impact_usd"`
	ProjectedFullAdoptionImpactUSD float64 `json:"projected_full_adoption_impact_usd"`
	TotalExperimentCostUSD         float64 `json:"total_experiment_cost_usd"`
	ImplCostUSD                    float64 `json:"impl_cost_usd"`
	InferenceCostUSD               float64 `json:"inference_cost_usd"`
	EvalCostUSD                    float64 `json:"eval_cost_usd"`
	RollbackCostUSD                float64 `json:"rollback_cost_usd"`
	NetRealizedUSD                 float64 `json:"net_realized_usd"`
	NetProjectedUSD                float64 `json:"net_projected_usd"`
	TimeToFirstTrialMS             int64   `json:"time_to_first_trial_ms"`
	GraduationShare                float64 `json:"graduation_share"`
	TenPercentCatchCount           int     `json:"ten_percent_catch_count"`
	MedianRollbackTimeMS           int64   `json:"median_rollback_time_ms"`
	StaleBranchCount               int     `json:"stale_branch_count"`
	BlockedBranchCount             int     `json:"blocked_branch_count"`
	TelemetryCoveragePct           float64 `json:"telemetry_coverage_pct"`
	NegativeResultCount            int     `json:"negative_result_count"`
	CompletedNodeCount             int     `json:"completed_node_count"`
	SelectedNodeCount              int     `json:"selected_node_count"`
}

// JournalEvent records durable append-only decisions, wakeups, rollbacks, and timing.
type JournalEvent struct {
	Seq             uint64           `json:"seq"`
	Kind            string           `json:"kind"` // init|advisor|revision|delegation|pin|rollback|pause|resume|evidence|first_trial|superseded_late
	NodeID          string           `json:"node_id,omitempty"`
	Detail          string           `json:"detail,omitempty"`
	ElapsedMS       int64            `json:"elapsed_ms,omitempty"`
	AdvisorDecision *AdvisorDecision `json:"advisor_decision,omitempty"`
}

// RebuildLedgerAndTree constructs ValueLedger, LiveTree, and PortfolioSummary strictly
// from persisted receipts, StagingIndex, StatsStore, and JournalEvents.
func RebuildLedgerAndTree(
	g Graph,
	entries map[string]Entry,
	staging StagingIndex,
	stats *StatsStore,
	journal []JournalEvent,
	sortBy string,
	desc bool,
) (ValueLedger, []TreeNode, PortfolioSummary) {
	if sortBy == "" {
		sortBy = "net_realized"
	}
	childrenMap := map[string][]string{}
	nodeMap := map[string]Node{}
	for _, n := range g.Nodes {
		nodeMap[n.ID] = n
		specs, _ := g.EdgesFor(n.ID)
		for _, s := range specs {
			childrenMap[s.From] = append(childrenMap[s.From], n.ID)
		}
	}

	rows := make([]LedgerRow, 0, len(g.Nodes))
	tree := make([]TreeNode, 0, len(g.Nodes))

	var summary PortfolioSummary
	var coverageSum float64
	var coverageCount int
	var rollbackDurations []int64

	// Track per-overlap-group maximum projected impact to prevent double-counting overlapping wins.
	bestProjectedByGroup := map[string]float64{}
	bestRealizedByGroup := map[string]float64{}

	for _, n := range g.Nodes {
		e := entries[n.ID]
		if e.ID == "" {
			e = Entry{ID: n.ID, Status: "waiting"}
		}
		specs, _ := g.EdgesFor(n.ID)
		staleReason, isStale := staging.StaleNodes[n.ID]
		if e.StaleReason != "" {
			isStale = true
			staleReason = e.StaleReason
		}

		snap, hasStats := stats.Snapshot(n.ID)
		row := LedgerRow{
			NodeID:           n.ID,
			Wave:             n.Wave,
			Title:            n.Title,
			Status:           e.Status,
			Stale:            isStale,
			StaleReason:      staleReason,
			Hypothesis:       n.Hypothesis,
			WhyItExists:      e.Why,
			Parents:          specs,
			BaselineFallback: firstNonEmpty(n.Baseline, n.Fallback, n.RollbackPath),
			OverlapGroup:     n.OverlapGroup,
			NextAction:       e.NextAction,
			RollbackStatus:   firstNonEmpty(e.RollbackStatus, "ready"),
			CandidatePin:     e.CandidatePin,
		}
		if row.WhyItExists == "" {
			row.WhyItExists = fmtWhyOrigin(n)
		}

		if hasStats {
			row.ExposedJobs = snap.ProdExposedCount
			row.ControlSamples = snap.ControlSamples
			row.TreatmentSamples = snap.TreatmentSamples
			row.HoldoutSamples = snap.HoldoutCount
			row.ControlMetric = snap.ControlMean
			row.TreatmentMetric = snap.TreatmentMean
			row.AbsoluteLift = snap.AbsoluteLift
			row.RelativeLiftPct = snap.RelativeLiftPct
			row.Uncertainty95 = snap.Uncertainty95
			row.ErrorDelta = snap.ErrorRate - snap.ControlErrorRate
			row.TailLatencyDeltaMS = snap.TailLatencyP95MS - snap.ControlTailLatencyMS
			row.InferenceCostUSD += snap.InferenceCostUSD
			row.EvalCostUSD += snap.EvalCostUSD
			row.RealizedImpactUSD += snap.RealizedImpactUSD
			row.TelemetryCoveragePct = snap.TelemetryCoveragePct
			row.DurationMS = snap.TotalDurationMS
		}

		if e.Result != nil {
			r := e.Result
			if r.ExposedJobs > row.ExposedJobs {
				row.ExposedJobs = r.ExposedJobs
			}
			if r.ControlMetrics != nil {
				row.ControlSamples = r.ControlMetrics.Samples
				row.ControlMetric = r.ControlMetrics.Mean
			}
			if r.TreatmentMetrics != nil {
				row.TreatmentSamples = r.TreatmentMetrics.Samples
				row.TreatmentMetric = r.TreatmentMetrics.Mean
			}
			if (r.ControlMetrics != nil || r.TreatmentMetrics != nil) && !hasStats {
				row.AbsoluteLift = row.TreatmentMetric - row.ControlMetric
				if math.Abs(row.ControlMetric) > 1e-9 {
					row.RelativeLiftPct = (row.AbsoluteLift / math.Abs(row.ControlMetric)) * 100.0
				}
			}
			if r.Uncertainty95 > 0 {
				row.Uncertainty95 = r.Uncertainty95
			}
			if r.ErrorDelta != 0 {
				row.ErrorDelta = r.ErrorDelta
			}
			if r.TailLatencyDeltaMS != 0 {
				row.TailLatencyDeltaMS = r.TailLatencyDeltaMS
			}
			row.ImplCostUSD += r.ImplCostUSD
			row.InferenceCostUSD += r.InferenceCostUSD
			row.EvalCostUSD += r.EvalCostUSD
			row.RollbackCostUSD += r.RollbackCostUSD
			if row.RealizedImpactUSD == 0 {
				row.RealizedImpactUSD = r.RealizedImpactUSD
			}
			row.ProjectedImpactUSD = r.ProjectedImpactUSD
			if r.OverlapGroup != "" {
				row.OverlapGroup = r.OverlapGroup
			}
			if r.DurationMS > row.DurationMS {
				row.DurationMS = r.DurationMS
			}
			if row.TelemetryCoveragePct == 0 && (r.ControlMetrics != nil || r.TreatmentMetrics != nil) {
				row.TelemetryCoveragePct = 100.0
			}
			if r.Decision == "retire" || r.Decision == "blocked" || row.AbsoluteLift < 0 {
				row.NegativeResult = true
			}
		}

		// Account for spend in millicents when explicit USD breakdown not provided.
		if row.ImplCostUSD+row.InferenceCostUSD+row.EvalCostUSD+row.RollbackCostUSD == 0 && e.SpendMillicents > 0 {
			row.EvalCostUSD = float64(e.SpendMillicents) / 100_000.0
		}
		row.TotalCostUSD = row.ImplCostUSD + row.InferenceCostUSD + row.EvalCostUSD + row.RollbackCostUSD
		row.NetRealizedUSD = row.RealizedImpactUSD - row.TotalCostUSD
		row.NetProjectedUSD = row.ProjectedImpactUSD - row.TotalCostUSD
		if row.TotalCostUSD > 0 {
			row.ROI = row.RealizedImpactUSD / row.TotalCostUSD
		}
		if e.CandidatePin != "" {
			if p, ok := staging.Pins[e.CandidatePin]; ok && p.Status == PinRolledBack {
				row.RollbackStatus = "rolled_back"
				row.ProjectedImpactUSD = 0
				row.NetProjectedUSD = -row.TotalCostUSD
			}
		}

		// Portfolio tallies
		summary.ImplCostUSD += row.ImplCostUSD
		summary.InferenceCostUSD += row.InferenceCostUSD
		summary.EvalCostUSD += row.EvalCostUSD
		summary.RollbackCostUSD += row.RollbackCostUSD
		summary.TotalExperimentCostUSD += row.TotalCostUSD

		if isStale || e.Status == "stale" {
			summary.StaleBranchCount++
		}
		if e.Status == "blocked" || e.Status == "held" {
			summary.BlockedBranchCount++
		}
		if e.Status == "selected" || e.Status == "fallback" || e.Status == "blocked" {
			summary.CompletedNodeCount++
		}
		if e.Status == "selected" {
			summary.SelectedNodeCount++
		}
		if row.NegativeResult {
			summary.NegativeResultCount++
		}
		if row.TelemetryCoveragePct > 0 {
			coverageSum += row.TelemetryCoveragePct
			coverageCount++
		}

		// Deduplicate overlapping gains: only credit non-rolled-back, non-stale pins once per overlap group.
		if !isStale && row.RollbackStatus != "rolled_back" {
			grp := row.OverlapGroup
			if grp == "" {
				grp = "node:" + n.ID
			}
			if row.RealizedImpactUSD > bestRealizedByGroup[grp] {
				bestRealizedByGroup[grp] = row.RealizedImpactUSD
			}
			if e.Status == "selected" && row.ProjectedImpactUSD > bestProjectedByGroup[grp] {
				bestProjectedByGroup[grp] = row.ProjectedImpactUSD
			}
		}

		rows = append(rows, row)
		tree = append(tree, TreeNode{
			ID:               n.ID,
			Wave:             n.Wave,
			Title:            n.Title,
			Status:           e.Status,
			Stale:            isStale,
			StaleReason:      staleReason,
			Hypothesis:       n.Hypothesis,
			WhyItExists:      row.WhyItExists,
			Parents:          specs,
			BaselineFallback: row.BaselineFallback,
			NextAction:       row.NextAction,
			RollbackStatus:   row.RollbackStatus,
			CandidatePin:     e.CandidatePin,
			Children:         childrenMap[n.ID],
		})
	}

	for _, v := range bestRealizedByGroup {
		summary.RealizedExposedImpactUSD += v
	}
	for _, v := range bestProjectedByGroup {
		summary.ProjectedFullAdoptionImpactUSD += v
	}
	summary.NetRealizedUSD = summary.RealizedExposedImpactUSD - summary.TotalExperimentCostUSD
	summary.NetProjectedUSD = summary.ProjectedFullAdoptionImpactUSD - summary.TotalExperimentCostUSD

	if summary.CompletedNodeCount > 0 {
		summary.GraduationShare = float64(summary.SelectedNodeCount) / float64(summary.CompletedNodeCount)
	}
	if coverageCount > 0 {
		summary.TelemetryCoveragePct = coverageSum / float64(coverageCount)
	}
	for _, ev := range journal {
		switch ev.Kind {
		case "first_trial":
			if summary.TimeToFirstTrialMS == 0 {
				summary.TimeToFirstTrialMS = ev.ElapsedMS
			}
		case "rollback":
			if ev.ElapsedMS > 0 {
				rollbackDurations = append(rollbackDurations, ev.ElapsedMS)
			}
		case "revision":
			if strings.Contains(ev.Detail, "safety") || strings.Contains(ev.Detail, "catch") || strings.Contains(ev.Detail, "retire") {
				summary.TenPercentCatchCount++
			}
		}
	}
	for _, row := range rows {
		if row.ErrorDelta > 0.05 || row.TailLatencyDeltaMS > 100 || (row.NegativeResult && row.Status == "blocked") {
			summary.TenPercentCatchCount++
		}
	}
	if len(rollbackDurations) > 0 {
		slices.Sort(rollbackDurations)
		summary.MedianRollbackTimeMS = rollbackDurations[len(rollbackDurations)/2]
	}

	ledger := ValueLedger{
		SortBy:     sortBy,
		Descending: desc,
		Rows:       rows,
	}
	ledger.Sort(sortBy, desc)
	return ledger, tree, summary
}

// Sort orders ledger rows deterministically by the requested column with NodeID tie-break.
func (l *ValueLedger) Sort(by string, desc bool) {
	if by == "" {
		by = "net_realized"
	}
	l.SortBy = by
	l.Descending = desc
	sort.SliceStable(l.Rows, func(i, j int) bool {
		a, b := l.Rows[i], l.Rows[j]
		cmp := compareRows(a, b, by)
		if cmp == 0 {
			return a.NodeID < b.NodeID
		}
		if desc {
			return cmp > 0
		}
		return cmp < 0
	})
}

func compareRows(a, b LedgerRow, by string) int {
	switch by {
	case "cost", "total_cost":
		return cmpFloat(a.TotalCostUSD, b.TotalCostUSD)
	case "lift", "absolute_lift":
		return cmpFloat(a.AbsoluteLift, b.AbsoluteLift)
	case "rel_lift", "relative_lift":
		return cmpFloat(a.RelativeLiftPct, b.RelativeLiftPct)
	case "realized", "realized_impact":
		return cmpFloat(a.RealizedImpactUSD, b.RealizedImpactUSD)
	case "projected", "projected_impact":
		return cmpFloat(a.ProjectedImpactUSD, b.ProjectedImpactUSD)
	case "net", "net_realized":
		return cmpFloat(a.NetRealizedUSD, b.NetRealizedUSD)
	case "net_projected":
		return cmpFloat(a.NetProjectedUSD, b.NetProjectedUSD)
	case "roi":
		return cmpFloat(a.ROI, b.ROI)
	case "samples":
		if a.TreatmentSamples < b.TreatmentSamples {
			return -1
		}
		if a.TreatmentSamples > b.TreatmentSamples {
			return 1
		}
		return 0
	case "status":
		return strings.Compare(a.Status, b.Status)
	default:
		return strings.Compare(a.NodeID, b.NodeID)
	}
}

func cmpFloat(x, y float64) int {
	if x < y {
		return -1
	}
	if x > y {
		return 1
	}
	return 0
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func fmtWhyOrigin(n Node) string {
	origin := n.Origin
	if origin == "" {
		origin = OriginUser
	}
	if n.Hypothesis != "" {
		return origin + ": " + n.Hypothesis
	}
	return origin + ": configured seed node"
}
