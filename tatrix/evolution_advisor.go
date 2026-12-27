package tatrix

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

const (
	defaultEvolutionAdvisorID = "tatrix:nectere-evolution-advisor"
	defaultMinSoakSec         = int64(86400)
	defaultMinSamplesPerArm   = uint64(20)
	defaultMaxNoWinSoakSec    = int64(7 * 86400)
)

// CohortOutcome summarizes sample count and treatment lift for one named cohort.
type CohortOutcome struct {
	Samples          uint64  `json:"samples,omitempty"`
	ControlSamples   uint64  `json:"control_samples,omitempty"`
	TreatmentSamples uint64  `json:"treatment_samples,omitempty"`
	Lift             float64 `json:"lift"`
	RelativeLiftPct  float64 `json:"relative_lift_pct,omitempty"`
}

func (c CohortOutcome) effectiveSamples() uint64 {
	if c.ControlSamples > 0 || c.TreatmentSamples > 0 {
		return min(c.ControlSamples, c.TreatmentSamples)
	}
	return c.Samples
}

func (c CohortOutcome) effectiveLift() float64 {
	if c.Lift != 0 {
		return c.Lift
	}
	return c.RelativeLiftPct
}

// NectereEvolutionAdvisor is a deterministic CogitamusAdvisor enforcing 24h soak
// gating, immediate hard safety retirement without touching sibling hedges,
// 7-day bounded no-win expiry, and at-most-1 bounded cohort-isolation follow-up
// per winning parent within graph depth, open-node, and quarantine bounds.
type NectereEvolutionAdvisor struct {
	ID               string
	MinSoakSec       int64
	MinSamplesPerArm uint64
	MaxNoWinSoakSec  int64
	Now              func() time.Time
	NodeStartedAt    map[string]time.Time
	NodeElapsedSec   map[string]int64
	CohortStats      map[string]map[string]CohortOutcome
}

// Advise evaluates affected nodes and proposes bounded, quarantine-safe revisions.
func (a NectereEvolutionAdvisor) Advise(ctx context.Context, req AdvisorRequest) (AdvisorDecision, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return AdvisorDecision{}, err
		}
	}
	id := strings.TrimSpace(a.ID)
	if id == "" {
		id = defaultEvolutionAdvisorID
	}
	minSoak := a.MinSoakSec
	if minSoak <= 0 {
		minSoak = defaultMinSoakSec
	}
	minSamples := a.MinSamplesPerArm
	if minSamples == 0 {
		minSamples = defaultMinSamplesPerArm
	}
	maxNoWin := a.MaxNoWinSoakSec
	if maxNoWin <= 0 {
		maxNoWin = defaultMaxNoWinSoakSec
	}
	nowFn := a.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	now := nowFn().UTC()

	if len(req.AffectedNodes) == 0 {
		return AdvisorDecision{
			AdvisorID: id,
			Actions: []RevisionAction{{
				Kind:   ActionNoChange,
				Reason: "no_affected_nodes",
			}},
		}, nil
	}

	pol := cloneStandingAuth(req.Graph.Policy)
	_, depths, _ := req.Graph.orderAndDepths()

	nodeByID := make(map[string]Node, len(req.Graph.Nodes))
	existingIDs := make(map[string]bool, len(req.Graph.Nodes))
	existingSigs := make(map[string]string, len(req.Graph.Nodes))
	hasCohortChild := make(map[string]bool)
	openCount := 0
	for _, n := range req.Graph.Nodes {
		nodeByID[n.ID] = n
		existingIDs[n.ID] = true
		existingSigs[canonicalExperimentSignature(n)] = n.ID
		if strings.Contains(n.ID, ".cohort.") {
			for _, p := range n.After {
				hasCohortChild[p] = true
			}
			if prefix, _, ok := strings.Cut(n.ID, ".cohort."); ok {
				hasCohortChild[prefix] = true
			}
		}
		st := req.EntryStates[n.ID].Status
		if st == "" || st == "waiting" || st == "held" || st == "running" {
			openCount++
		}
	}
	if req.OpenNodeCount > openCount {
		openCount = req.OpenNodeCount
	}

	var actions []RevisionAction
	retiredSet := map[string]bool{}

	// 1. Immediate hard safety limit breaches via deterministic LocalFallbackAdvisor.
	// LocalFallbackAdvisor skips HoldoutConfirmation nodes and never touches sibling hedges.
	fallbackDec, _ := (LocalFallbackAdvisor{ID: id}).Advise(ctx, req)
	for _, act := range fallbackDec.Actions {
		if act.Kind == ActionRetire && act.TargetNodeID != "" {
			actions = append(actions, act)
			retiredSet[act.TargetNodeID] = true
		}
	}

	addedCount := 0
	sawSoaking := false
	suppressedReason := ""

	// 2. Bounded soak / no-win expiry and divergent-cohort follow-up per affected node.
	for _, nodeID := range req.AffectedNodes {
		if retiredSet[nodeID] {
			continue
		}
		n, ok := nodeByID[nodeID]
		if !ok {
			continue
		}
		entry := req.EntryStates[nodeID]
		snap := req.NodeStats[nodeID]

		// Never mutate already-settled non-winning nodes.
		if entry.Status == "fallback" || entry.Status == "blocked" || entry.Status == "stale" {
			continue
		}

		// Enforce minimum soak elapsed gating before win handling for in-flight nodes
		// (and whenever explicit soak timing is tracked); hard safety limits ran above.
		inFlight := entry.Status != "selected"
		elapsed, hasElapsed := a.nodeElapsedSec(nodeID, now)
		if (inFlight || hasElapsed) && elapsed < minSoak {
			sawSoaking = true
			continue
		}

		if isNodeWon(entry) {
			if hasCohortChild[nodeID] {
				continue
			}
			cohorts := a.cohortsForNode(nodeID, entry)
			minCohortN := max(uint64(1), minSamples/2)
			posName, posLift, negName, negLift, divergent := findDivergentCohorts(cohorts, minCohortN)
			if !divergent {
				continue
			}
			slug := sanitizeCohortSlug(negName)
			childID := buildCohortChildID(nodeID, slug)
			if existingIDs[childID] {
				continue
			}
			cand := buildCohortChildNode(n, childID, slug, posName, negName, depths[nodeID]+1)
			if err := CheckQuarantine(&pol, cand); err != nil {
				suppressedReason = "quarantined_candidate_suppressed"
				continue
			}
			if _, dup := existingSigs[canonicalExperimentSignature(cand)]; dup {
				suppressedReason = "duplicate_candidate_suppressed"
				continue
			}
			if openCount+addedCount >= pol.MaxOpenNodes || cand.Depth > pol.MaxDepth {
				actions = append(actions, RevisionAction{
					Kind:           ActionNoChange,
					TargetNodeID:   nodeID,
					EvidenceDigest: statsDigest(snap),
					Reason:         "successor_shard_hint:" + nodeID,
				})
				continue
			}
			actions = append(actions, RevisionAction{
				Kind:           ActionAdd,
				TargetNodeID:   nodeID,
				EvidenceDigest: statsDigest(snap),
				Reason:         fmt.Sprintf("divergent_cohorts:%s(+%.4f)_vs_%s(%.4f)", posName, posLift, negName, negLift),
				NewNode:        &cand,
			})
			existingIDs[cand.ID] = true
			existingSigs[canonicalExperimentSignature(cand)] = cand.ID
			hasCohortChild[nodeID] = true
			addedCount++
			continue
		}

		// Never retire HoldoutConfirmation nodes mid-run.
		if n.HoldoutConfirmation {
			continue
		}
		if elapsed >= maxNoWin && snap.ControlSamples >= minSamples && snap.TreatmentSamples >= minSamples && snap.AbsoluteLift <= 0 {
			actions = append(actions, RevisionAction{
				Kind:           ActionRetire,
				TargetNodeID:   nodeID,
				EvidenceDigest: statsDigest(snap),
				Reason:         "bounded_no_win_expiry",
			})
			retiredSet[nodeID] = true
		}
	}

	if len(actions) == 0 {
		reason := "no_change"
		if sawSoaking {
			reason = "soaking"
		} else if suppressedReason != "" {
			reason = suppressedReason
		}
		actions = []RevisionAction{{
			Kind:           ActionNoChange,
			EvidenceDigest: statsBatchDigest(req.AffectedNodes, req.NodeStats),
			Reason:         reason,
		}}
	}

	return AdvisorDecision{
		AdvisorID: id,
		Actions:   actions,
	}, nil
}

func (a NectereEvolutionAdvisor) nodeElapsedSec(nodeID string, now time.Time) (int64, bool) {
	if a.NodeElapsedSec != nil {
		if sec, ok := a.NodeElapsedSec[nodeID]; ok {
			if sec < 0 {
				return 0, true
			}
			return sec, true
		}
	}
	if a.NodeStartedAt != nil {
		if st, ok := a.NodeStartedAt[nodeID]; ok && !st.IsZero() {
			sec := int64(now.Sub(st).Seconds())
			if sec < 0 {
				return 0, true
			}
			return sec, true
		}
	}
	return 0, false
}

func isNodeWon(e Entry) bool {
	if e.Status == "selected" {
		return true
	}
	if e.Status != "" && e.Status != "waiting" && e.Status != "held" && e.Status != "running" {
		return false
	}
	if e.Result == nil {
		return false
	}
	switch e.Result.Decision {
	case "advance", "finish", "adopt":
		return true
	case "proceed":
		return e.Result.Candidate != ""
	default:
		return false
	}
}

func (a NectereEvolutionAdvisor) cohortsForNode(nodeID string, entry Entry) map[string]CohortOutcome {
	if a.CohortStats != nil {
		if m := a.CohortStats[nodeID]; len(m) > 0 {
			out := make(map[string]CohortOutcome, len(m))
			maps.Copy(out, m)
			return out
		}
	}
	if entry.Result == nil || len(entry.Result.Observations) == 0 {
		return nil
	}
	type cohortAcc struct {
		ctrl welfordAcc
		trt  welfordAcc
	}
	byCohort := map[string]*cohortAcc{}
	for _, obs := range entry.Result.Observations {
		if obs.HoldoutSplit {
			continue
		}
		c := strings.TrimSpace(obs.Cohort)
		if c == "" {
			continue
		}
		acc := byCohort[c]
		if acc == nil {
			acc = &cohortAcc{}
			byCohort[c] = acc
		}
		if obs.IsTreatment {
			acc.trt.Add(obs.Quality)
		} else {
			acc.ctrl.Add(obs.Quality)
		}
	}
	if len(byCohort) == 0 {
		return nil
	}
	out := make(map[string]CohortOutcome, len(byCohort))
	for c, acc := range byCohort {
		out[c] = CohortOutcome{
			ControlSamples:   acc.ctrl.N,
			TreatmentSamples: acc.trt.N,
			Lift:             acc.trt.Mean - acc.ctrl.Mean,
		}
	}
	return out
}

func findDivergentCohorts(cohorts map[string]CohortOutcome, minCohortSamples uint64) (posName string, posLift float64, negName string, negLift float64, ok bool) {
	if len(cohorts) < 2 {
		return "", 0, "", 0, false
	}
	names := make([]string, 0, len(cohorts))
	for name := range cohorts {
		names = append(names, name)
	}
	slices.Sort(names)

	hasPos, hasNeg := false, false
	for _, name := range names {
		c := cohorts[name]
		if c.effectiveSamples() < minCohortSamples {
			continue
		}
		lift := c.effectiveLift()
		if lift > 0 && (!hasPos || lift > posLift) {
			hasPos = true
			posName = name
			posLift = lift
		}
		if lift < 0 && (!hasNeg || lift < negLift) {
			hasNeg = true
			negName = name
			negLift = lift
		}
	}
	return posName, posLift, negName, negLift, hasPos && hasNeg
}

func sanitizeCohortSlug(raw string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(strings.TrimSpace(raw)) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	slug := strings.Trim(b.String(), "-_")
	if slug == "" {
		return "split"
	}
	return slug
}

func buildCohortChildID(parentID, slug string) string {
	const suffixPrefix = ".cohort."
	maxSlug := 96 - len(parentID) - len(suffixPrefix)
	if maxSlug < 1 {
		maxSlug = 1
	}
	if len(slug) > maxSlug {
		slug = strings.TrimRight(slug[:maxSlug], "-_")
		if slug == "" {
			slug = "c"
		}
	}
	return parentID + suffixPrefix + slug
}

func buildCohortChildNode(parent Node, childID, slug, posCohort, negCohort string, depth uint32) Node {
	cost := parent.ExpectedCostMillicents
	if cost == 0 {
		cost = 1
	}
	treatmentKey := firstNonEmpty(parent.TreatmentKey, parent.ID) + "-cohort-" + slug
	return Node{
		ID:                     childID,
		After:                  []string{parent.ID},
		Wave:                   parent.Wave,
		Title:                  fmt.Sprintf("Cohort isolation: %s (%s)", firstNonEmpty(parent.Title, parent.ID), negCohort),
		Hypothesis:             fmt.Sprintf("Excluding negative cohort %s preserves positive gain from %s for %s", negCohort, posCohort, parent.ID),
		Baseline:               firstNonEmpty(parent.Baseline, "control"),
		Comparator:             firstNonEmpty(parent.Comparator, "parent-cohort-baseline"),
		PrimaryMetric:          firstNonEmpty(parent.PrimaryMetric, "wtu_consumed_est"),
		SafetyLimits:           slices.Clone(parent.SafetyLimits),
		ExposureWindow:         firstNonEmpty(parent.ExposureWindow, "24h"),
		StoppingRule:           firstNonEmpty(parent.StoppingRule, "sequential-sprt"),
		ExpectedCostMillicents: cost,
		RollbackPath:           firstNonEmpty(parent.RollbackPath, parent.Fallback, "restore-control"),
		Kind:                   "experiment",
		Origin:                 OriginTatrix,
		Inherited:              true,
		Target:                 TargetOffline,
		TreatmentKey:           treatmentKey,
		Features:               slices.Clone(parent.Features),
		OverlapGroup:           parent.OverlapGroup,
		Depth:                  depth,
	}
}
