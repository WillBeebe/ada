package tatrix

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"

	"github.com/WillBeebe/ada/tatrix/internal/gate"
)

// Graph describes a campaign DAG of experiments, coding-agent delegations,
// combined verification tests, and standing authorization boundaries.
type Graph struct {
	Campaign    string                 `json:"campaign"`
	Nodes       []Node                 `json:"nodes"`
	Edges       []Edge                 `json:"edges,omitempty"`
	Policy      *StandingAuthorization `json:"policy,omitempty"`
	Description string                 `json:"description,omitempty"`
}

// Edge declares an explicit dependency mode between parent From and child To.
type Edge struct {
	From               string `json:"from"`
	To                 string `json:"to"`
	Kind               string `json:"kind,omitempty"` // "requires_win" (default) | "interface_only"
	RequiredWinTier    uint8  `json:"required_win_tier,omitempty"`
	SubstituteFallback string `json:"substitute_fallback,omitempty"`
}

// EdgeSpec is the normalized resolved view of a parent dependency edge.
type EdgeSpec struct {
	From               string `json:"from"`
	Kind               string `json:"kind"`
	RequiredWinTier    uint8  `json:"required_win_tier,omitempty"`
	SubstituteFallback string `json:"substitute_fallback,omitempty"`
}

// Node defines a single experiment, delegation, replication, or combined test unit.
type Node struct {
	ID                     string            `json:"id"`
	After                  []string          `json:"after,omitempty"`
	Fallback               string            `json:"fallback,omitempty"`
	Wave                   string            `json:"wave,omitempty"`
	Title                  string            `json:"title,omitempty"`
	Hypothesis             string            `json:"hypothesis,omitempty"`
	Baseline               string            `json:"baseline,omitempty"`
	Comparator             string            `json:"comparator,omitempty"`
	PrimaryMetric          string            `json:"primary_metric,omitempty"`
	SafetyLimits           []SafetyLimit     `json:"safety_limits,omitempty"`
	ExposureWindow         string            `json:"exposure_window,omitempty"`
	StoppingRule           string            `json:"stopping_rule,omitempty"`
	ExpectedCostMillicents uint64            `json:"expected_cost_millicents,omitempty"`
	RollbackPath           string            `json:"rollback_path,omitempty"`
	Kind                   string            `json:"kind,omitempty"` // "experiment"|"delegation"|"combined"|"replication"|"rebalance"|"commission"
	Origin                 string            `json:"origin,omitempty"`
	Inherited              bool              `json:"inherited,omitempty"`
	Target                 string            `json:"target,omitempty"`
	Priority               int               `json:"priority,omitempty"`
	TreatmentKey           string            `json:"treatment_key,omitempty"`
	CanonicalTreatmentID   string            `json:"canonical_treatment_id,omitempty"`
	RetiredParentID        string            `json:"retired_parent_id,omitempty"`
	Features               []string          `json:"features,omitempty"`
	OverlapGroup           string            `json:"overlap_group,omitempty"`
	EdgeModes              map[string]string `json:"edge_modes,omitempty"`
	RequiredWinTier        uint8             `json:"required_win_tier,omitempty"`
	Depth                  uint32            `json:"depth,omitempty"`
	HoldoutConfirmation    bool              `json:"holdout_confirmation,omitempty"`
	Delegation             *DelegationSpec   `json:"delegation,omitempty"`
}

// Input identifies the actual parent contract passed to a child node.
type Input struct {
	ID          string `json:"id"`
	Selection   string `json:"selection"`
	Receipt     string `json:"receipt"`
	PinDigest   string `json:"pin_digest,omitempty"`
	InterfaceOK bool   `json:"interface_ok,omitempty"`
	WinTier     uint8  `json:"win_tier,omitempty"`
	EdgeKind    string `json:"edge_kind,omitempty"`
}

// Request is passed to Trial callbacks when executing a node.
type Request struct {
	OperationID  string  `json:"operation"`
	ID           string  `json:"id"`
	Parents      []Input `json:"parents,omitempty"`
	CandidatePin string  `json:"candidate_pin,omitempty"`
	Target       string  `json:"target,omitempty"`
	Origin       string  `json:"origin,omitempty"`
}

// MetricSummary summarizes observed control or treatment performance.
type MetricSummary struct {
	Name    string  `json:"name"`
	Mean    float64 `json:"mean"`
	Unit    string  `json:"unit,omitempty"`
	Samples uint64  `json:"samples"`
}

// Result must come from a trusted evaluator. VerifiedFallback is a separately
// tested contract, never the name of a losing treatment inferred by Tatrix.
type Result struct {
	Decision           string           `json:"decision"`
	Candidate          string           `json:"candidate,omitempty"`
	VerifiedFallback   string           `json:"verified_fallback,omitempty"`
	Evidence           string           `json:"evidence"`
	Reason             string           `json:"reason"`
	InterfaceOK        bool             `json:"interface_ok,omitempty"`
	WinTier            uint8            `json:"win_tier,omitempty"`
	Cohort             string           `json:"cohort,omitempty"` // "prod"|"eval"|"dev"|"doc"
	ExposedJobs        uint64           `json:"exposed_jobs,omitempty"`
	ControlMetrics     *MetricSummary   `json:"control_metrics,omitempty"`
	TreatmentMetrics   *MetricSummary   `json:"treatment_metrics,omitempty"`
	RealizedImpactUSD  float64          `json:"realized_impact_usd,omitempty"`
	ProjectedImpactUSD float64          `json:"projected_impact_usd,omitempty"`
	OverlapGroup       string           `json:"overlap_group,omitempty"`
	Uncertainty95      float64          `json:"uncertainty_95,omitempty"`
	ErrorDelta         float64          `json:"error_delta,omitempty"`
	TailLatencyDeltaMS float64          `json:"tail_latency_delta_ms,omitempty"`
	InferenceCostUSD   float64          `json:"inference_cost_usd,omitempty"`
	EvalCostUSD        float64          `json:"eval_cost_usd,omitempty"`
	ImplCostUSD        float64          `json:"impl_cost_usd,omitempty"`
	RollbackCostUSD    float64          `json:"rollback_cost_usd,omitempty"`
	SpendMillicents    uint64           `json:"spend_millicents,omitempty"`
	CandidatePin       string           `json:"candidate_pin,omitempty"`
	RollbackRef        string           `json:"rollback_ref,omitempty"`
	HoldoutVerified    bool             `json:"holdout_verified,omitempty"`
	DurationMS         int64            `json:"duration_ms,omitempty"`
	Observations       []JobObservation `json:"observations,omitempty"`
}

// Trial executes an isolated evaluation step and returns a typed Result.
type Trial func(context.Context, Request) (Result, error)

// Entry captures deterministic persisted execution state for a single node.
type Entry struct {
	ID              string   `json:"id"`
	Status          string   `json:"status"`
	Missing         []string `json:"missing,omitempty"`
	Selection       string   `json:"selection,omitempty"`
	Receipt         string   `json:"receipt,omitempty"`
	OperationID     string   `json:"operation,omitempty"`
	Result          *Result  `json:"result,omitempty"`
	Origin          string   `json:"origin,omitempty"`
	Why             string   `json:"why,omitempty"`
	NextAction      string   `json:"next_action,omitempty"`
	RollbackStatus  string   `json:"rollback_status,omitempty"`
	CandidatePin    string   `json:"candidate_pin,omitempty"`
	StaleReason     string   `json:"stale_reason,omitempty"`
	SpendMillicents uint64   `json:"spend_millicents,omitempty"`
}

// Report represents the complete durable campaign state, live tree, and ledger.
type Report struct {
	Campaign  string            `json:"campaign"`
	Pin       string            `json:"pin"`
	Revision  uint64            `json:"revision,omitempty"`
	Paused    bool              `json:"paused,omitempty"`
	PauseWhy  string            `json:"pause_why,omitempty"`
	Entries   []Entry           `json:"entries"`
	Ledger    *ValueLedger      `json:"ledger,omitempty"`
	LiveTree  []TreeNode        `json:"live_tree,omitempty"`
	Portfolio *PortfolioSummary `json:"portfolio,omitempty"`
}

// TreeNode describes a single node's full provenance inside the live experiment tree.
type TreeNode struct {
	ID               string     `json:"id"`
	Wave             string     `json:"wave,omitempty"`
	Title            string     `json:"title,omitempty"`
	Status           string     `json:"status"`
	Stale            bool       `json:"stale,omitempty"`
	StaleReason      string     `json:"stale_reason,omitempty"`
	Hypothesis       string     `json:"hypothesis,omitempty"`
	WhyItExists      string     `json:"why_it_exists,omitempty"`
	Parents          []EdgeSpec `json:"parents,omitempty"`
	BaselineFallback string     `json:"baseline_or_fallback,omitempty"`
	NextAction       string     `json:"next_action,omitempty"`
	RollbackStatus   string     `json:"rollback_status,omitempty"`
	CandidatePin     string     `json:"candidate_pin,omitempty"`
	Children         []string   `json:"children,omitempty"`
}

// WhyExplanation answers why a node exists, blocked, selected, or retired.
type WhyExplanation struct {
	NodeID             string            `json:"node_id"`
	Status             string            `json:"status"`
	Origin             string            `json:"origin"`
	Creator            string            `json:"creator,omitempty"`
	PolicyRev          uint32            `json:"policy_rev,omitempty"`
	Hypothesis         string            `json:"hypothesis,omitempty"`
	Comparator         string            `json:"comparator,omitempty"`
	PrimaryMetric      string            `json:"primary_metric,omitempty"`
	EdgeChecks         []EdgeCheckDetail `json:"edge_checks,omitempty"`
	StandingAuth       string            `json:"standing_auth"`
	AdvisorHistory     []JournalEvent    `json:"advisor_history,omitempty"`
	DelegationStatus   string            `json:"delegation_status,omitempty"`
	Revision           uint64            `json:"revision,omitempty"`
	Source             string            `json:"source,omitempty"`
	Wake               string            `json:"wake,omitempty"`
	Decision           string            `json:"decision,omitempty"`
	OperationID        string            `json:"operation,omitempty"`
	Result             string            `json:"result,omitempty"`
	EvidenceStatus     string            `json:"evidence_status,omitempty"`
	RollbackStatus     string            `json:"rollback_status,omitempty"`
	RollbackConnection string            `json:"rollback_connection,omitempty"`
	CandidatePin       string            `json:"candidate_pin,omitempty"`
	StaleReason        string            `json:"stale_reason,omitempty"`
	RollbackPath       string            `json:"rollback_path,omitempty"`
	Summary            string            `json:"summary"`
}

// EdgeCheckDetail explains the exact readiness check outcome for each parent edge.
type EdgeCheckDetail struct {
	ParentID string `json:"parent_id"`
	EdgeKind string `json:"edge_kind"`
	Ready    bool   `json:"ready"`
	Code     uint8  `json:"code"`
	Reason   string `json:"reason"`
}

var identifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,95}$`)

func normalizeEdgeKind(kind string) (string, error) {
	switch kind {
	case "", EdgeRequiresWin:
		return EdgeRequiresWin, nil
	case EdgeInterfaceOnly:
		return EdgeInterfaceOnly, nil
	default:
		return "", fmt.Errorf("tatrix: unknown edge kind %q", kind)
	}
}

// EdgesFor merges Node.After, Node.EdgeModes, and Graph.Edges in parent declaration order.
func (g Graph) EdgesFor(nodeID string) ([]EdgeSpec, error) {
	var node *Node
	for i := range g.Nodes {
		if g.Nodes[i].ID == nodeID {
			node = &g.Nodes[i]
			break
		}
	}
	if node == nil {
		return nil, fmt.Errorf("tatrix: unknown node %q", nodeID)
	}
	edgeMap := map[string]EdgeSpec{}
	var order []string
	addSpec := func(from string, kind string, tier uint8, sub string) error {
		k, err := normalizeEdgeKind(kind)
		if err != nil {
			return err
		}
		if cur, exists := edgeMap[from]; exists {
			if cur.Kind != k && kind != "" {
				cur.Kind = k
			}
			if tier > cur.RequiredWinTier {
				cur.RequiredWinTier = tier
			}
			if sub != "" {
				cur.SubstituteFallback = sub
			}
			edgeMap[from] = cur
			return nil
		}
		edgeMap[from] = EdgeSpec{From: from, Kind: k, RequiredWinTier: tier, SubstituteFallback: sub}
		order = append(order, from)
		return nil
	}
	for i, p := range node.After {
		if slices.Contains(node.After[:i], p) {
			return nil, fmt.Errorf("%s: duplicate parent %s", node.ID, p)
		}
		k := ""
		if node.EdgeModes != nil {
			k = node.EdgeModes[p]
		}
		if err := addSpec(p, k, node.RequiredWinTier, ""); err != nil {
			return nil, err
		}
	}
	for _, e := range g.Edges {
		if e.To != nodeID {
			continue
		}
		if err := addSpec(e.From, e.Kind, e.RequiredWinTier, e.SubstituteFallback); err != nil {
			return nil, err
		}
	}
	specs := make([]EdgeSpec, 0, len(order))
	for _, p := range order {
		specs = append(specs, edgeMap[p])
	}
	return specs, nil
}

// Order validates the entire graph topology before any side effect, derives node
// depths from the topology (overriding understated caller-supplied depths), and
// enforces Policy.MaxDepth when a policy is attached. A FIFO frontier preserves
// declaration order among siblings, including out-of-order manifests.
func (g Graph) Order() ([]Node, error) {
	order, _, err := g.orderAndDepths()
	return order, err
}

func (g Graph) orderAndDepths() ([]Node, map[string]uint32, error) {
	if !identifier.MatchString(g.Campaign) || len(g.Nodes) == 0 || len(g.Nodes) > 256 {
		return nil, nil, errors.New("tatrix: expected campaign ID and 1..256 nodes")
	}
	nodes := map[string]Node{}
	remaining := map[string]int{}
	parents := map[string][]string{}
	children := map[string][]string{}
	seenEdge := map[[2]string]bool{}
	var order []Node
	for _, n := range g.Nodes {
		if !identifier.MatchString(n.ID) || nodes[n.ID].ID != "" || (n.Fallback != "" && !identifier.MatchString(n.Fallback)) {
			return nil, nil, fmt.Errorf("invalid or duplicate node %q", n.ID)
		}
		nodes[n.ID] = n
	}
	for _, e := range g.Edges {
		if nodes[e.From].ID == "" || nodes[e.To].ID == "" {
			return nil, nil, fmt.Errorf("unknown edge endpoint %q -> %q", e.From, e.To)
		}
		if _, err := normalizeEdgeKind(e.Kind); err != nil {
			return nil, nil, err
		}
		pair := [2]string{e.From, e.To}
		if seenEdge[pair] {
			return nil, nil, fmt.Errorf("duplicate edge %s -> %s", e.From, e.To)
		}
		seenEdge[pair] = true
	}
	for _, n := range g.Nodes {
		specs, err := g.EdgesFor(n.ID)
		if err != nil {
			return nil, nil, err
		}
		remaining[n.ID] = len(specs)
		if len(specs) == 0 {
			order = append(order, n)
		}
		for _, spec := range specs {
			parents[n.ID] = append(parents[n.ID], spec.From)
			children[spec.From] = append(children[spec.From], n.ID)
		}
	}
	for p := range children {
		if nodes[p].ID == "" {
			return nil, nil, fmt.Errorf("unknown parent %q", p)
		}
	}
	for i := 0; i < len(order); i++ {
		for _, id := range children[order[i].ID] {
			remaining[id]--
			if remaining[id] == 0 {
				order = append(order, nodes[id])
			}
		}
	}
	if len(order) != len(nodes) {
		return nil, nil, errors.New("tatrix: cycle in experiment graph")
	}
	depths := make(map[string]uint32, len(order))
	var maxDepth uint32
	if g.Policy != nil {
		maxDepth = cloneStandingAuth(g.Policy).MaxDepth
	}
	for i, n := range order {
		ps := parents[n.ID]
		if len(ps) == 0 {
			// Parentless roots always have topology depth 0; explicit caller-supplied
			// over-cap Depth is validated separately below without offsetting descendants.
			depths[n.ID] = 0
		} else {
			var maxParentDepth uint32
			for _, p := range ps {
				if d := depths[p] + 1; d > maxParentDepth {
					maxParentDepth = d
				}
			}
			// Always use topology-derived depth for non-root nodes so understated caller values cannot bypass caps.
			depths[n.ID] = maxParentDepth
		}
		if g.Policy != nil {
			if depths[n.ID] > maxDepth {
				return nil, nil, fmt.Errorf("%w: node %q topology depth %d exceeds cap %d", ErrInvalidRevision, n.ID, depths[n.ID], maxDepth)
			}
			if n.Depth > maxDepth {
				return nil, nil, fmt.Errorf("%w: node %q depth %d exceeds cap %d", ErrInvalidRevision, n.ID, n.Depth, maxDepth)
			}
		}
		order[i].Depth = depths[n.ID]
	}
	return order, depths, nil
}

// Validate checks topology, depth limits, quarantine / no-reopen-by-rename rules,
// standing authorization invariants, and required scientific fields for structured nodes.
func (g Graph) Validate(pol *StandingAuthorization) ([]Node, error) {
	order, depths, err := g.orderAndDepths()
	if err != nil {
		return nil, err
	}
	eff := cloneStandingAuth(pol)
	if g.Policy != nil && pol == nil {
		eff = cloneStandingAuth(g.Policy)
	}
	origDepths := make(map[string]uint32, len(g.Nodes))
	for _, n := range g.Nodes {
		origDepths[n.ID] = n.Depth
	}
	for _, n := range order {
		if depths[n.ID] > eff.MaxDepth {
			return nil, fmt.Errorf("%w: node %q topology depth %d exceeds cap %d", ErrInvalidRevision, n.ID, depths[n.ID], eff.MaxDepth)
		}
		if origDepths[n.ID] > eff.MaxDepth {
			return nil, fmt.Errorf("%w: node %q depth %d exceeds cap %d", ErrInvalidRevision, n.ID, origDepths[n.ID], eff.MaxDepth)
		}
		if err := CheckQuarantine(&eff, n); err != nil {
			return nil, err
		}
		if g.Policy != nil && n.RollbackPath == "" && n.Fallback == "" {
			return nil, fmt.Errorf("%w: node %q missing rollback path", ErrUnauthorized, n.ID)
		}
		if err := validateNodeSpec(n); err != nil {
			return nil, err
		}
	}
	return order, nil
}

func isValidNodeKind(kind string) bool {
	switch kind {
	case "experiment", "delegation", "combined", "replication", "rebalance", "commission":
		return true
	default:
		return false
	}
}

func validateNodeSpec(n Node) error {
	// Legacy minimal nodes omit both Kind and Hypothesis; any non-empty Kind or
	// Hypothesis selects a structured campaign node and must satisfy closed-kind
	// validation and full scientific controls.
	if n.Kind == "" && n.Hypothesis == "" {
		return nil
	}
	if n.Kind != "" && !isValidNodeKind(n.Kind) {
		return fmt.Errorf("%w: node %q unknown kind %q", ErrInvalidRevision, n.ID, n.Kind)
	}
	if n.Hypothesis == "" || n.Comparator == "" || n.PrimaryMetric == "" || n.ExposureWindow == "" || n.StoppingRule == "" {
		return fmt.Errorf("%w: node %q missing hypothesis, comparator, metric, exposure window, or stopping rule", ErrInvalidRevision, n.ID)
	}
	if n.ExpectedCostMillicents == 0 || (n.RollbackPath == "" && n.Fallback == "") {
		return fmt.Errorf("%w: node %q missing expected cost or rollback path", ErrInvalidRevision, n.ID)
	}
	return nil
}

func classify(n Node, r Result) (string, string, error) {
	if r.Evidence == "" || r.Reason == "" || len(r.Reason) > 4096 || len(r.Evidence) > 256 {
		return "", "", errors.New("missing or oversized evidence or reason")
	}
	expectedFallback := firstNonEmpty(n.Fallback, n.RollbackPath)
	var allowedFallback bool
	switch r.Decision {
	case "advance", "finish", "adopt":
		if !identifier.MatchString(r.Candidate) || r.VerifiedFallback != "" {
			return "", "", errors.New("invalid candidate")
		}
	case "proceed":
		if r.Candidate != "" && !identifier.MatchString(r.Candidate) {
			return "", "", errors.New("invalid candidate")
		}
		if r.Candidate == "" && r.VerifiedFallback == "" && !r.InterfaceOK {
			return "", "", errors.New("proceed without candidate requires interface_ok or verified fallback")
		}
		if r.VerifiedFallback != "" && r.VerifiedFallback != expectedFallback {
			return "", "", errors.New("unapproved substitute")
		}
		allowedFallback = expectedFallback != ""
		if r.Candidate == "" && r.InterfaceOK && r.VerifiedFallback == "" {
			return "interface_ok", n.Baseline, nil
		}
	case "retire", "inconclusive", "blocked":
		allowedFallback = expectedFallback != ""
		if r.Candidate != "" || (r.VerifiedFallback != "" && r.VerifiedFallback != expectedFallback) {
			return "", "", errors.New("unapproved substitute")
		}
	default:
		return "", "", fmt.Errorf("unknown decision %q", r.Decision)
	}
	advanced := r.Decision == "advance" || r.Decision == "finish" || r.Decision == "adopt" || (r.Decision == "proceed" && r.Candidate != "")
	switch gate.Resolve(advanced, r.Candidate != "", allowedFallback, r.VerifiedFallback != "") {
	case 1:
		return "selected", r.Candidate, nil
	case 2:
		return "fallback", r.VerifiedFallback, nil
	default:
		if r.InterfaceOK && r.Decision != "blocked" {
			sel := r.VerifiedFallback
			if sel == "" {
				sel = n.Baseline
			}
			return "interface_ok", sel, nil
		}
		return "blocked", "", nil
	}
}

// CheckEdgeReady evaluates edge readiness against compiled Fari 5 gate policy.
func CheckEdgeReady(spec EdgeSpec, parent Entry, substituteAllowed bool) (Input, bool, EdgeCheckDetail, error) {
	mode := gate.EdgeMode_EdgeRequiresWin()
	if spec.Kind == EdgeInterfaceOnly {
		mode = gate.EdgeMode_EdgeInterfaceOnly()
	}
	parentDone := parent.Status != "" && parent.Status != "waiting" && parent.Status != "held" && parent.Status != "stale" && parent.Status != "running" && parent.Status != "paused"
	parentWon := parent.Status == "selected"
	parentFallback := parent.Status == "fallback"
	parentInterfaceOK := parentDone && (parentWon || parentFallback || parent.Status == "interface_ok" || (parent.Result != nil && parent.Result.InterfaceOK))
	var obsTier uint8
	if parent.Result != nil {
		obsTier = parent.Result.WinTier
	}
	if obsTier == 0 && parentWon {
		obsTier = 1
	}
	subAllowed := substituteAllowed || (parentFallback && spec.RequiredWinTier == 0) || spec.SubstituteFallback != ""
	subVerified := parentFallback && parent.Selection != ""
	if !subVerified && spec.SubstituteFallback != "" && parent.Selection == spec.SubstituteFallback {
		subVerified = true
	}

	code, err := gate.TryEdgeReadyStatus(
		mode,
		parentDone,
		parentInterfaceOK,
		parentWon,
		obsTier,
		spec.RequiredWinTier,
		subAllowed,
		subVerified,
	)
	if err != nil {
		return Input{}, false, EdgeCheckDetail{}, err
	}
	detail := EdgeCheckDetail{
		ParentID: spec.From,
		EdgeKind: spec.Kind,
		Ready:    code != 0,
		Code:     code,
	}
	switch code {
	case 1:
		detail.Reason = "parent_won"
	case 2:
		detail.Reason = "interface_baseline_verified"
	case 3:
		detail.Reason = "verified_substitute_fallback"
	default:
		detail.Reason = fmt.Sprintf("waiting_on_%s", spec.From)
		return Input{}, false, detail, nil
	}
	sel := parent.Selection
	if sel == "" && spec.Kind == EdgeInterfaceOnly {
		sel = spec.SubstituteFallback
		if sel == "" && parent.Result != nil {
			sel = parent.Result.VerifiedFallback
		}
		if sel == "" {
			sel = "interface-baseline"
		}
	}
	inp := Input{
		ID:          spec.From,
		Selection:   sel,
		Receipt:     parent.Receipt,
		PinDigest:   parent.CandidatePin,
		InterfaceOK: parentInterfaceOK,
		WinTier:     obsTier,
		EdgeKind:    spec.Kind,
	}
	return inp, true, detail, nil
}
