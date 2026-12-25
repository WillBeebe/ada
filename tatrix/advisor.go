package tatrix

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
)

const (
	ActionNoChange     = "no_change"
	ActionAdd          = "add"
	ActionReprioritize = "reprioritize"
	ActionCommission   = "commission"
	ActionReplicate    = "replicate"
	ActionCombine      = "combine"
	ActionRetire       = "retire"
)

// AdvisorRequest carries incremental evidence for only the affected nodes after job completion.
type AdvisorRequest struct {
	Campaign        string                       `json:"campaign"`
	Revision        uint64                       `json:"revision"`
	AffectedNodes   []string                     `json:"affected_nodes"`
	NodeStats       map[string]NodeStatsSnapshot `json:"node_stats"`
	LastEvalVersion map[string]uint64            `json:"last_eval_version"`
	EntryStates     map[string]Entry             `json:"entry_states"`
	Graph           Graph                        `json:"graph"`
	SpendUsed       uint64                       `json:"spend_used_millicents"`
	SpendCeiling    uint64                       `json:"spend_ceiling_millicents"`
	OpenNodeCount   int                          `json:"open_node_count"`
}

// RevisionAction represents one validated or proposed graph mutation (or explicit no_change).
type RevisionAction struct {
	Kind           string   `json:"kind"` // no_change|add|reprioritize|commission|replicate|combine|retire
	Reason         string   `json:"reason"`
	EvidenceDigest string   `json:"evidence_digest,omitempty"`
	TargetNodeID   string   `json:"target_node_id,omitempty"`
	NewNode        *Node    `json:"new_node,omitempty"`
	NewPriority    int      `json:"new_priority,omitempty"`
	CombineParents []string `json:"combine_parents,omitempty"`
}

// AdvisorDecision records a Cogitamus advisor verdict (including no_change).
type AdvisorDecision struct {
	AdvisorID     string           `json:"advisor_id"`
	CoalescedJobs int              `json:"coalesced_jobs,omitempty"`
	Actions       []RevisionAction `json:"actions"`
}

// CogitamusAdvisor proposes dynamic graph revisions on every-job completion wakeups.
type CogitamusAdvisor interface {
	Advise(ctx context.Context, req AdvisorRequest) (AdvisorDecision, error)
}

// wakeupQueue coalesces rapid every-job completions into bounded event-driven wakeups (zero cron/polling).
type wakeupQueue struct {
	mu           sync.Mutex
	dirty        map[string]struct{}
	pendingCount int
	notifyCh     chan struct{}
	totalWakes   uint64
}

func newWakeupQueue() *wakeupQueue {
	return &wakeupQueue{
		dirty:    map[string]struct{}{},
		notifyCh: make(chan struct{}, 1),
	}
}

func (q *wakeupQueue) Notify(nodes ...string) {
	q.mu.Lock()
	for _, id := range nodes {
		if id != "" {
			q.dirty[id] = struct{}{}
		}
	}
	q.pendingCount++
	q.mu.Unlock()
	select {
	case q.notifyCh <- struct{}{}:
	default:
	}
}

func (q *wakeupQueue) Drain() (affected []string, count int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.dirty) == 0 && q.pendingCount == 0 {
		return nil, 0
	}
	affected = make([]string, 0, len(q.dirty))
	for id := range q.dirty {
		affected = append(affected, id)
	}
	slices.Sort(affected)
	count = q.pendingCount
	q.dirty = map[string]struct{}{}
	q.pendingCount = 0
	q.totalWakes++
	return affected, count
}

func (q *wakeupQueue) Wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-q.notifyCh:
		return nil
	}
}

// LocalFallbackAdvisor provides deterministic rule-based evaluation whenever no external
// Cogitamus model is configured or when an external advisor fails safely.
type LocalFallbackAdvisor struct {
	ID string
}

func (a LocalFallbackAdvisor) Advise(_ context.Context, req AdvisorRequest) (AdvisorDecision, error) {
	id := a.ID
	if id == "" {
		id = "cogitamus:local-deterministic-fallback"
	}
	dec := AdvisorDecision{AdvisorID: id}
	if len(req.AffectedNodes) == 0 {
		dec.Actions = []RevisionAction{{
			Kind:   ActionNoChange,
			Reason: "no_affected_nodes",
		}}
		return dec, nil
	}
	nodeByID := map[string]Node{}
	for _, n := range req.Graph.Nodes {
		nodeByID[n.ID] = n
	}
	var proposed []RevisionAction
	for _, nodeID := range req.AffectedNodes {
		n, ok := nodeByID[nodeID]
		if !ok {
			continue
		}
		if n.HoldoutConfirmation {
			continue
		}
		snap := req.NodeStats[nodeID]
		if snap.EvidenceVersion <= req.LastEvalVersion[nodeID] && snap.EvidenceVersion > 0 {
			continue
		}
		for _, lim := range n.SafetyLimits {
			if lim.MaxErrorRate > 0 && snap.ErrorRate > lim.MaxErrorRate {
				proposed = append(proposed, RevisionAction{
					Kind:           ActionRetire,
					TargetNodeID:   nodeID,
					EvidenceDigest: statsDigest(snap),
					Reason:         fmt.Sprintf("safety limit exceeded on %s: error_rate=%.4f > %.4f", lim.Metric, snap.ErrorRate, lim.MaxErrorRate),
				})
				break
			}
			if lim.MaxTailLatencyMS > 0 && snap.TailLatencyP95MS > lim.MaxTailLatencyMS {
				proposed = append(proposed, RevisionAction{
					Kind:           ActionRetire,
					TargetNodeID:   nodeID,
					EvidenceDigest: statsDigest(snap),
					Reason:         fmt.Sprintf("safety limit exceeded on %s: p95_ms=%.2f > %.2f", lim.Metric, snap.TailLatencyP95MS, lim.MaxTailLatencyMS),
				})
				break
			}
			if lim.MaxRegressPct > 0 && snap.ControlSamples > 0 && snap.TreatmentSamples > 0 && -snap.RelativeLiftPct > lim.MaxRegressPct {
				proposed = append(proposed, RevisionAction{
					Kind:           ActionRetire,
					TargetNodeID:   nodeID,
					EvidenceDigest: statsDigest(snap),
					Reason:         fmt.Sprintf("safety limit exceeded on %s: regress_pct=%.2f > %.2f", lim.Metric, -snap.RelativeLiftPct, lim.MaxRegressPct),
				})
				break
			}
		}
	}
	if len(proposed) == 0 {
		proposed = []RevisionAction{{
			Kind:           ActionNoChange,
			EvidenceDigest: statsBatchDigest(req.AffectedNodes, req.NodeStats),
			Reason:         "deterministic_no_change_within_bounds",
		}}
	}
	dec.Actions = proposed
	return dec, nil
}

func statsDigest(s NodeStatsSnapshot) string {
	raw := fmt.Sprintf("%s:%d:%.6f:%.6f:%.6f", s.NodeID, s.EvidenceVersion, s.ControlMean, s.TreatmentMean, s.ErrorRate)
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:8])
}

func statsBatchDigest(ids []string, stats map[string]NodeStatsSnapshot) string {
	h := sha256.New()
	for _, id := range ids {
		s := stats[id]
		fmt.Fprintf(h, "%s=%d;", id, s.EvidenceVersion)
	}
	return hex.EncodeToString(h.Sum(nil)[:8])
}

// canonicalExperimentSignature deduplicates proposed experiments across comparator, treatment, and parents.
func canonicalExperimentSignature(n Node) string {
	_, canonKey, fp := CanonicalizeTreatment(n)
	parents := append([]string(nil), n.After...)
	slices.Sort(parents)
	return fmt.Sprintf("%s|%s|%s|%s", normalizeToken(n.Target), canonKey, fp, strings.Join(parents, ","))
}

// RevisionOutcome summarizes applied vs rejected actions from one advisor round.
type RevisionOutcome struct {
	Applied    []RevisionAction
	Rejected   []RevisionAction
	Reasons    []string
	Retired    []string
	Added      []string
	Successors map[string]string
}

// ApplyRevisions validates and applies proposed graph revisions safely:
// - enforces scientific fields, quarantine/no-reopen-by-rename, standing auth & shared caps
// - suppresses churn when no new evidence exists
// - freezes active/in-flight nodes by creating successor nodes rather than mutating running runs
// - preserves acyclic DAG structure and open-node/depth bounds
func ApplyRevisions(
	g *Graph,
	pol *StandingAuthorization,
	entries map[string]Entry,
	stats *StatsStore,
	lastEvalVersion map[string]uint64,
	usedSpendMillicents uint64,
	activeConc uint32,
	revision uint64,
	actions []RevisionAction,
) (RevisionOutcome, error) {
	out := RevisionOutcome{Successors: map[string]string{}}
	if len(actions) == 0 {
		return out, nil
	}
	idxByID := map[string]int{}
	sigs := map[string]string{}
	openCount := 0
	for i, n := range g.Nodes {
		idxByID[n.ID] = i
		sigs[canonicalExperimentSignature(n)] = n.ID
		st := entries[n.ID].Status
		if st == "" || st == "waiting" || st == "held" || st == "running" {
			openCount++
		}
	}

	for _, act := range actions {
		switch act.Kind {
		case ActionNoChange:
			out.Applied = append(out.Applied, act)

		case ActionRetire:
			i, ok := idxByID[act.TargetNodeID]
			if !ok {
				out.Rejected = append(out.Rejected, act)
				out.Reasons = append(out.Reasons, fmt.Sprintf("retire: unknown node %q", act.TargetNodeID))
				continue
			}
			n := &g.Nodes[i]
			n.Priority = -1000
			pol.QuarantineTreatment(*n, n.ID)
			out.Retired = append(out.Retired, n.ID)
			out.Applied = append(out.Applied, act)

		case ActionReprioritize:
			i, ok := idxByID[act.TargetNodeID]
			if !ok {
				out.Rejected = append(out.Rejected, act)
				out.Reasons = append(out.Reasons, fmt.Sprintf("reprioritize: unknown node %q", act.TargetNodeID))
				continue
			}
			snap, _ := stats.Snapshot(act.TargetNodeID)
			if snap.EvidenceVersion <= lastEvalVersion[act.TargetNodeID] {
				out.Rejected = append(out.Rejected, act)
				out.Reasons = append(out.Reasons, fmt.Sprintf("reprioritize %q: no new evidence", act.TargetNodeID))
				continue
			}
			st := entries[act.TargetNodeID].Status
			if st == "running" || st == "selected" || st == "fallback" || st == "blocked" {
				// Frozen in-flight or settled comparison: do not mutate in-place.
				out.Rejected = append(out.Rejected, act)
				out.Reasons = append(out.Reasons, fmt.Sprintf("reprioritize %q: node frozen in state %s", act.TargetNodeID, st))
				continue
			}
			g.Nodes[i].Priority = act.NewPriority
			out.Applied = append(out.Applied, act)

		case ActionAdd, ActionCommission, ActionReplicate, ActionCombine:
			if act.NewNode == nil {
				out.Rejected = append(out.Rejected, act)
				out.Reasons = append(out.Reasons, fmt.Sprintf("%s: missing new_node", act.Kind))
				continue
			}
			cand := cloneNode(*act.NewNode)
			origDepth := cand.Depth
			if cand.Origin == "" {
				cand.Origin = OriginTatrix
				cand.Inherited = true
			}
			resolvedKind, err := resolveAndValidateRevisionNodeKind(act.Kind, cand.Kind)
			if err != nil {
				out.Rejected = append(out.Rejected, act)
				out.Reasons = append(out.Reasons, err.Error())
				continue
			}
			cand.Kind = resolvedKind
			for _, p := range act.CombineParents {
				if !slices.Contains(cand.After, p) {
					cand.After = append(cand.After, p)
				}
			}
			if openCount >= pol.MaxOpenNodes {
				out.Rejected = append(out.Rejected, act)
				out.Reasons = append(out.Reasons, fmt.Sprintf("%s %q: open-node cap %d reached", act.Kind, cand.ID, pol.MaxOpenNodes))
				continue
			}
			// Check churn and resolve running-successor parent insertion BEFORE topology/depth checks.
			runningSuccessorTarget := ""
			if act.TargetNodeID != "" {
				st := entries[act.TargetNodeID].Status
				if st == "running" {
					runningSuccessorTarget = act.TargetNodeID
					// Frozen in-flight run: create non-conflicting successor referencing original parent.
					if _, exists := idxByID[cand.ID]; exists || cand.ID == act.TargetNodeID {
						for suf := revision; ; suf++ {
							nextID := fmt.Sprintf("%s_r%d", act.TargetNodeID, suf)
							if _, taken := idxByID[nextID]; !taken {
								cand.ID = nextID
								break
							}
						}
					}
					if !slices.Contains(cand.After, act.TargetNodeID) {
						cand.After = append([]string{act.TargetNodeID}, cand.After...)
					}
				} else {
					snap, _ := stats.Snapshot(act.TargetNodeID)
					if snap.EvidenceVersion <= lastEvalVersion[act.TargetNodeID] && act.Kind == ActionReplicate && lastEvalVersion[act.TargetNodeID] > 0 {
						out.Rejected = append(out.Rejected, act)
						out.Reasons = append(out.Reasons, fmt.Sprintf("replicate %q: suppressed without new evidence", act.TargetNodeID))
						continue
					}
				}
			}
			if _, exists := idxByID[cand.ID]; exists {
				out.Rejected = append(out.Rejected, act)
				out.Reasons = append(out.Reasons, fmt.Sprintf("%s %q: duplicate node ID", act.Kind, cand.ID))
				continue
			}
			missingParent := false
			for _, p := range cand.After {
				if _, exists := idxByID[p]; !exists {
					missingParent = true
					break
				}
			}
			if missingParent {
				out.Rejected = append(out.Rejected, act)
				out.Reasons = append(out.Reasons, fmt.Sprintf("%s %q: unknown parent", act.Kind, cand.ID))
				continue
			}
			// Require closed kind + full scientific contract fields.
			if err := validateNodeSpec(cand); err != nil {
				out.Rejected = append(out.Rejected, act)
				out.Reasons = append(out.Reasons, err.Error())
				continue
			}
			// Check quarantine / no-reopen-by-rename BEFORE allowing node into graph.
			if err := CheckQuarantine(pol, cand); err != nil {
				out.Rejected = append(out.Rejected, act)
				out.Reasons = append(out.Reasons, err.Error())
				continue
			}
			// Derive depth strictly from final topology AFTER running-successor insertion,
			// ignoring understated caller Depth while still rejecting overstated or topological > MaxDepth.
			candGraph := *g
			effPol := cloneStandingAuth(pol)
			candGraph.Policy = &effPol
			candGraph.Nodes = append(append([]Node(nil), g.Nodes...), cand)
			_, depths, err := candGraph.orderAndDepths()
			if err != nil {
				out.Rejected = append(out.Rejected, act)
				out.Reasons = append(out.Reasons, fmt.Sprintf("%s %q: invalid DAG/depth: %v", act.Kind, cand.ID, err))
				continue
			}
			derivedDepth := depths[cand.ID]
			if origDepth > effPol.MaxDepth {
				out.Rejected = append(out.Rejected, act)
				out.Reasons = append(out.Reasons, fmt.Sprintf("%s %q: depth %d exceeds cap %d", act.Kind, cand.ID, origDepth, effPol.MaxDepth))
				continue
			}
			if derivedDepth > effPol.MaxDepth {
				out.Rejected = append(out.Rejected, act)
				out.Reasons = append(out.Reasons, fmt.Sprintf("%s %q: depth %d exceeds cap %d", act.Kind, cand.ID, derivedDepth, effPol.MaxDepth))
				continue
			}
			cand.Depth = derivedDepth
			candGraph.Nodes[len(candGraph.Nodes)-1].Depth = derivedDepth
			// Standing authorization check (cannot exceed shared ceilings or lack rollback).
			if _, err := AuthorizeNodeLaunch(*pol, cand, OriginTatrix, usedSpendMillicents, activeConc, false); err != nil {
				out.Rejected = append(out.Rejected, act)
				out.Reasons = append(out.Reasons, err.Error())
				continue
			}
			// Deduplicate identical experiments.
			sig := canonicalExperimentSignature(cand)
			if existingID, dup := sigs[sig]; dup {
				out.Rejected = append(out.Rejected, act)
				out.Reasons = append(out.Reasons, fmt.Sprintf("%s %q: duplicates existing node %q", act.Kind, cand.ID, existingID))
				continue
			}
			g.Nodes = candGraph.Nodes
			idxByID[cand.ID] = len(g.Nodes) - 1
			sigs[sig] = cand.ID
			openCount++
			if runningSuccessorTarget != "" {
				out.Successors[runningSuccessorTarget] = cand.ID
			}
			out.Added = append(out.Added, cand.ID)
			out.Applied = append(out.Applied, act)

		default:
			out.Rejected = append(out.Rejected, act)
			out.Reasons = append(out.Reasons, fmt.Sprintf("unknown action kind %q", act.Kind))
		}
	}
	return out, nil
}

func resolveAndValidateRevisionNodeKind(actionKind, nodeKind string) (string, error) {
	if nodeKind == "" {
		switch actionKind {
		case ActionCommission:
			return "commission", nil
		case ActionReplicate:
			return "replication", nil
		case ActionCombine:
			return "combined", nil
		case ActionAdd:
			return "experiment", nil
		default:
			return "", fmt.Errorf("%w: unsupported revision action %q", ErrInvalidRevision, actionKind)
		}
	}
	if !isValidNodeKind(nodeKind) {
		return "", fmt.Errorf("%w: unknown node kind %q", ErrInvalidRevision, nodeKind)
	}
	switch actionKind {
	case ActionCommission:
		if nodeKind != "commission" && nodeKind != "delegation" {
			return "", fmt.Errorf("%w: %s action cannot create node kind %q", ErrInvalidRevision, actionKind, nodeKind)
		}
	case ActionReplicate:
		if nodeKind != "replication" {
			return "", fmt.Errorf("%w: %s action cannot create node kind %q", ErrInvalidRevision, actionKind, nodeKind)
		}
	case ActionCombine:
		if nodeKind != "combined" {
			return "", fmt.Errorf("%w: %s action cannot create node kind %q", ErrInvalidRevision, actionKind, nodeKind)
		}
	case ActionAdd:
		// Closed to isValidNodeKind above.
	}
	return nodeKind, nil
}

func cloneDelegationSpec(d *DelegationSpec) *DelegationSpec {
	if d == nil {
		return nil
	}
	cp := *d
	cp.WorkArea = slices.Clone(d.WorkArea)
	cp.RequiredAcceptanceTests = slices.Clone(d.RequiredAcceptanceTests)
	cp.RequiredCheckNames = slices.Clone(d.RequiredCheckNames)
	return &cp
}

func cloneNode(n Node) Node {
	cp := n
	cp.After = slices.Clone(n.After)
	cp.SafetyLimits = slices.Clone(n.SafetyLimits)
	cp.Features = slices.Clone(n.Features)
	cp.EdgeModes = maps.Clone(n.EdgeModes)
	cp.Delegation = cloneDelegationSpec(n.Delegation)
	return cp
}

func cloneGraph(g Graph) Graph {
	cp := g
	if g.Nodes != nil {
		cp.Nodes = make([]Node, len(g.Nodes))
		for i, n := range g.Nodes {
			cp.Nodes[i] = cloneNode(n)
		}
	}
	cp.Edges = slices.Clone(g.Edges)
	if g.Policy != nil {
		pol := cloneStandingAuth(g.Policy)
		cp.Policy = &pol
	}
	return cp
}

func cloneResult(r *Result) *Result {
	if r == nil {
		return nil
	}
	cp := *r
	if r.ControlMetrics != nil {
		cm := *r.ControlMetrics
		cp.ControlMetrics = &cm
	}
	if r.TreatmentMetrics != nil {
		tm := *r.TreatmentMetrics
		cp.TreatmentMetrics = &tm
	}
	if r.Observations != nil {
		cp.Observations = make([]JobObservation, len(r.Observations))
		for i, obs := range r.Observations {
			obs.MissingTelemetry = slices.Clone(obs.MissingTelemetry)
			cp.Observations[i] = obs
		}
	}
	return &cp
}

func cloneEntry(e Entry) Entry {
	cp := e
	cp.Missing = slices.Clone(e.Missing)
	cp.Result = cloneResult(e.Result)
	return cp
}

func cloneEntryMap(in map[string]Entry) map[string]Entry {
	if in == nil {
		return nil
	}
	out := make(map[string]Entry, len(in))
	for k, v := range in {
		out[k] = cloneEntry(v)
	}
	return out
}

func cloneAdvisorRequest(req AdvisorRequest) AdvisorRequest {
	cp := req
	cp.AffectedNodes = slices.Clone(req.AffectedNodes)
	cp.NodeStats = maps.Clone(req.NodeStats)
	cp.LastEvalVersion = maps.Clone(req.LastEvalVersion)
	cp.EntryStates = cloneEntryMap(req.EntryStates)
	cp.Graph = cloneGraph(req.Graph)
	return cp
}

func cloneRevisionAction(a RevisionAction) RevisionAction {
	cp := a
	cp.CombineParents = slices.Clone(a.CombineParents)
	if a.NewNode != nil {
		nc := cloneNode(*a.NewNode)
		cp.NewNode = &nc
	}
	return cp
}

func cloneRevisionActions(actions []RevisionAction) []RevisionAction {
	if actions == nil {
		return nil
	}
	out := make([]RevisionAction, len(actions))
	for i, a := range actions {
		out[i] = cloneRevisionAction(a)
	}
	return out
}

func cloneAdvisorDecision(dec AdvisorDecision) AdvisorDecision {
	cp := dec
	cp.Actions = cloneRevisionActions(dec.Actions)
	return cp
}
