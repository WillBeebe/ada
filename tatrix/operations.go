package tatrix

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/tatrix/internal/gate"
	"github.com/WillBeebe/mater"
)

// Plan validates the experiment graph and optionally initializes durable state in dir without launching trials.
func Plan(ctx context.Context, dir string, g Graph, evaluatorPin string, opts ...RunOptions) (Report, error) {
	var opt RunOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	pol := cloneStandingAuth(g.Policy)
	order, err := g.Validate(&pol)
	if err != nil {
		return Report{}, err
	}
	if dir == "" {
		raw, _ := json.Marshal(Graph{Campaign: g.Campaign, Nodes: order, Edges: g.Edges})
		pin := mater.TupleDigest("ada.tatrix/v1", string(raw), evaluatorPin, gate.FariSourceDigest)
		entriesMap := map[string]Entry{}
		var entries []Entry
		for _, n := range order {
			specs, _ := g.EdgesFor(n.ID)
			var missing []string
			for _, s := range specs {
				missing = append(missing, s.From)
			}
			status := "waiting"
			e := Entry{ID: n.ID, Status: status, Missing: missing, Origin: firstNonEmpty(n.Origin, pol.Origin)}
			entriesMap[n.ID] = e
			entries = append(entries, e)
		}
		ledger, tree, summary := RebuildLedgerAndTree(g, entriesMap, StagingIndex{}, NewStatsStore(), nil, opt.SortBy, opt.SortDesc)
		rep := Report{
			Campaign:  g.Campaign,
			Pin:       pin,
			Entries:   entries,
			Ledger:    &ledger,
			LiveTree:  tree,
			Portfolio: &summary,
		}
		return rep, nil
	}
	if evaluatorPin == "" {
		return Report{}, errors.New("tatrix: evaluator pin required")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return Report{}, err
	}
	lock, err := lockDir(dir)
	if err != nil {
		return Report{}, err
	}
	defer lock.Close()

	_, meta, store, owner, err := openOrInitCampaign(dir, &g, evaluatorPin, pol, false)
	if err != nil {
		return Report{}, err
	}
	defer func() { err = errors.Join(err, store.EndOwnership(owner)) }()
	journal, err := loadJournal(dir)
	if err != nil {
		return Report{}, err
	}
	cas := NewCASStore(dir)
	staging, err := cas.LoadOrInit(meta.ScopeSubject)
	if err != nil {
		return Report{}, err
	}
	stats := NewStatsStore()
	stats.Ingest(meta.Observations)
	rep, _, _, err := buildReport(dir, meta, store.Slots(), staging, stats, journal, opt.SortBy, opt.SortDesc, false)
	return rep, err
}

// Status opens dir cleanly under lock and rebuilds live tree, value ledger, and portfolio
// strictly from durable receipts, CAS pins, stats, and journal without advancing trials.
func Status(ctx context.Context, dir string, sortBy string, desc bool) (Report, error) {
	if err := ctx.Err(); err != nil {
		return Report{}, err
	}
	if dir == "" {
		return Report{}, errors.New("tatrix: state directory required")
	}
	lock, err := lockDir(dir)
	if err != nil {
		return Report{}, err
	}
	defer lock.Close()

	meta, ok, err := loadMeta(dir)
	if err != nil {
		return Report{}, err
	}
	if !ok {
		return Report{}, fmt.Errorf("tatrix: no campaign state found in %s", dir)
	}
	scope := mater.Scope{Tenant: "local", Application: "tatrix", Subject: meta.ScopeSubject, Kind: mater.Obligation}
	store, err := ada.OpenDurableStore(dir, scope, meta.TotalBudget)
	if err != nil {
		return Report{}, err
	}
	owner, err := store.BeginOwnership(scope)
	if err != nil {
		return Report{}, err
	}
	defer func() { err = errors.Join(err, store.EndOwnership(owner)) }()

	journal, err := loadJournal(dir)
	if err != nil {
		return Report{}, err
	}
	cas := NewCASStore(dir)
	staging, err := cas.LoadOrInit(meta.ScopeSubject)
	if err != nil {
		return Report{}, err
	}
	stats := NewStatsStore()
	stats.Ingest(meta.Observations)
	rep, _, _, err := buildReport(dir, meta, store.Slots(), staging, stats, journal, sortBy, desc, false)
	return rep, err
}

// Why reconstructs full causal explanation for nodeID strictly from durable state and Fari 5 gate rules.
func Why(ctx context.Context, dir string, nodeID string) (WhyExplanation, error) {
	if err := ctx.Err(); err != nil {
		return WhyExplanation{}, err
	}
	lock, err := lockDir(dir)
	if err != nil {
		return WhyExplanation{}, err
	}
	defer lock.Close()

	meta, ok, err := loadMeta(dir)
	if err != nil {
		return WhyExplanation{}, err
	}
	if !ok {
		return WhyExplanation{}, fmt.Errorf("tatrix: no campaign state found in %s", dir)
	}
	var targetNode *Node
	for i := range meta.Graph.Nodes {
		if meta.Graph.Nodes[i].ID == nodeID {
			targetNode = &meta.Graph.Nodes[i]
			break
		}
	}
	if targetNode == nil {
		return WhyExplanation{}, fmt.Errorf("tatrix: unknown node %q", nodeID)
	}
	scope := mater.Scope{Tenant: "local", Application: "tatrix", Subject: meta.ScopeSubject, Kind: mater.Obligation}
	store, err := ada.OpenDurableStore(dir, scope, meta.TotalBudget)
	if err != nil {
		return WhyExplanation{}, err
	}
	owner, err := store.BeginOwnership(scope)
	if err != nil {
		return WhyExplanation{}, err
	}
	defer func() { err = errors.Join(err, store.EndOwnership(owner)) }()

	journal, err := loadJournal(dir)
	if err != nil {
		return WhyExplanation{}, err
	}
	cas := NewCASStore(dir)
	staging, err := cas.LoadOrInit(meta.ScopeSubject)
	if err != nil {
		return WhyExplanation{}, err
	}
	stats := NewStatsStore()
	stats.Ingest(meta.Observations)
	_, entryMap, _, err := buildReport(dir, meta, store.Slots(), staging, stats, journal, "", false, false)
	if err != nil {
		return WhyExplanation{}, err
	}
	specs, err := meta.Graph.EdgesFor(nodeID)
	if err != nil {
		return WhyExplanation{}, err
	}
	var checks []EdgeCheckDetail
	for _, spec := range specs {
		_, _, detail, _ := CheckEdgeReady(spec, entryMap[spec.From], spec.RequiredWinTier == 0 || spec.SubstituteFallback != "")
		checks = append(checks, detail)
	}
	var relEvents []JournalEvent
	for _, ev := range journal {
		if ev.NodeID == nodeID || (ev.AdvisorDecision != nil && containsAdvisorNode(ev.AdvisorDecision, nodeID)) {
			relEvents = append(relEvents, ev)
		}
	}
	e := entryMap[nodeID]
	authStatus := fmt.Sprintf("origin=%s creator=%s policy_rev=%d", firstNonEmpty(targetNode.Origin, meta.Policy.Origin), meta.Policy.Creator, meta.Policy.PolicyRev)
	summary := fmt.Sprintf("status=%s; %s", e.Status, authStatus)
	if e.StaleReason != "" {
		summary += "; stale=" + e.StaleReason
	}
	if len(e.Missing) > 0 {
		summary += "; waiting_on=" + strings.Join(e.Missing, ",")
	}
	return WhyExplanation{
		NodeID:           nodeID,
		Status:           e.Status,
		Origin:           firstNonEmpty(targetNode.Origin, meta.Policy.Origin),
		Creator:          meta.Policy.Creator,
		PolicyRev:        meta.Policy.PolicyRev,
		Hypothesis:       targetNode.Hypothesis,
		Comparator:       targetNode.Comparator,
		PrimaryMetric:    targetNode.PrimaryMetric,
		EdgeChecks:       checks,
		StandingAuth:     authStatus,
		AdvisorHistory:   relEvents,
		DelegationStatus: meta.DelegationStates[nodeID],
		CandidatePin:     e.CandidatePin,
		StaleReason:      e.StaleReason,
		RollbackPath:     firstNonEmpty(targetNode.RollbackPath, targetNode.Fallback),
		Summary:          summary,
	}, nil
}

func containsAdvisorNode(dec *AdvisorDecision, id string) bool {
	for _, a := range dec.Actions {
		if a.TargetNodeID == id || (a.NewNode != nil && a.NewNode.ID == id) {
			return true
		}
	}
	return false
}

// Pause durably marks the campaign paused so subsequent trials do not dispatch until Resume.
func Pause(ctx context.Context, dir string, reason string) (Report, error) {
	if err := ctx.Err(); err != nil {
		return Report{}, err
	}
	lock, err := lockDir(dir)
	if err != nil {
		return Report{}, err
	}
	defer lock.Close()

	meta, ok, err := loadMeta(dir)
	if err != nil || !ok {
		if !ok {
			err = fmt.Errorf("tatrix: no campaign state found in %s", dir)
		}
		return Report{}, err
	}
	journal, err := loadJournal(dir)
	if err != nil {
		return Report{}, err
	}
	meta.Paused = true
	meta.PauseWhy = firstNonEmpty(reason, "operator_paused")
	if err := saveMeta(dir, meta); err != nil {
		return Report{}, err
	}
	if err := appendJournal(dir, &journal, JournalEvent{Kind: "pause", Detail: meta.PauseWhy}); err != nil {
		return Report{}, err
	}
	scope := mater.Scope{Tenant: "local", Application: "tatrix", Subject: meta.ScopeSubject, Kind: mater.Obligation}
	store, err := ada.OpenDurableStore(dir, scope, meta.TotalBudget)
	if err != nil {
		return Report{}, err
	}
	owner, err := store.BeginOwnership(scope)
	if err != nil {
		return Report{}, err
	}
	defer func() { err = errors.Join(err, store.EndOwnership(owner)) }()
	cas := NewCASStore(dir)
	staging, err := cas.LoadOrInit(meta.ScopeSubject)
	if err != nil {
		return Report{}, err
	}
	stats := NewStatsStore()
	stats.Ingest(meta.Observations)
	rep, _, _, err := buildReport(dir, meta, store.Slots(), staging, stats, journal, "", false, false)
	return rep, err
}

// Resume clears paused state, reconciles interrupted work, and executes remaining eligible nodes.
func Resume(ctx context.Context, dir string, trial Trial, opts ...RunOptions) (Report, error) {
	if trial == nil {
		return Report{}, errors.New("tatrix: trial callback required for resume")
	}
	lock, err := lockDir(dir)
	if err != nil {
		return Report{}, err
	}
	meta, ok, err := loadMeta(dir)
	lock.Close()
	if err != nil {
		return Report{}, err
	}
	if !ok {
		return Report{}, fmt.Errorf("tatrix: no campaign state found in %s", dir)
	}
	if meta.Paused {
		lock, err := lockDir(dir)
		if err != nil {
			return Report{}, err
		}
		meta, _, err = loadMeta(dir)
		if err != nil {
			lock.Close()
			return Report{}, err
		}
		meta.Paused = false
		meta.PauseWhy = ""
		if err := saveMeta(dir, meta); err != nil {
			lock.Close()
			return Report{}, err
		}
		journal, err := loadJournal(dir)
		if err == nil {
			_ = appendJournal(dir, &journal, JournalEvent{Kind: "resume", Detail: "operator_resumed"})
		}
		lock.Close()
	}
	return RunWithOptions(ctx, dir, meta.Graph, meta.EvaluatorPin, trial, opts...)
}

// ImportEvidence ingests every-job completion telemetry into incremental stats,
// wakes the Cogitamus advisor hook (with deterministic fallback), applies safe revisions,
// and persists updated graph/stats/journal state.
func ImportEvidence(ctx context.Context, dir string, evidence []JobObservation, opts ...RunOptions) (Report, error) {
	if err := ctx.Err(); err != nil {
		return Report{}, err
	}
	var opt RunOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	lock, err := lockDir(dir)
	if err != nil {
		return Report{}, err
	}
	defer lock.Close()

	meta, ok, err := loadMeta(dir)
	if err != nil || !ok {
		if !ok {
			err = fmt.Errorf("tatrix: no campaign state found in %s", dir)
		}
		return Report{}, err
	}
	scope := mater.Scope{Tenant: "local", Application: "tatrix", Subject: meta.ScopeSubject, Kind: mater.Obligation}
	store, err := ada.OpenDurableStore(dir, scope, meta.TotalBudget)
	if err != nil {
		return Report{}, err
	}
	owner, err := store.BeginOwnership(scope)
	if err != nil {
		return Report{}, err
	}
	defer func() { err = errors.Join(err, store.EndOwnership(owner)) }()

	journal, err := loadJournal(dir)
	if err != nil {
		return Report{}, err
	}
	cas := NewCASStore(dir)
	staging, err := cas.LoadOrInit(meta.ScopeSubject)
	if err != nil {
		return Report{}, err
	}
	stats := NewStatsStore()
	stats.Ingest(meta.Observations)
	affected := stats.Ingest(evidence)
	meta.Observations = stats.AllObservations()

	_, entryMap, _, err := buildReport(dir, meta, store.Slots(), staging, stats, journal, opt.SortBy, opt.SortDesc, false)
	if err != nil {
		return Report{}, err
	}
	if len(affected) > 0 {
		if err := runAdvisorCycle(ctx, dir, &meta, entryMap, stats, &journal, affected, len(evidence), opt.Advisor); err != nil {
			return Report{}, err
		}
	}
	if err := saveMeta(dir, meta); err != nil {
		return Report{}, err
	}
	rep, _, _, err := buildReport(dir, meta, store.Slots(), staging, stats, journal, opt.SortBy, opt.SortDesc, false)
	return rep, err
}

// Rollback performs CAS selective rollback invalidation on targetPinOrNodeID, restores
// the prior pin, marks ONLY dependent downstream consumers stale, preserves historical receipts,
// and rebuilds the value ledger & live tree.
func Rollback(ctx context.Context, dir string, targetPinOrNodeID string, reason string, opts ...RunOptions) (Report, error) {
	if err := ctx.Err(); err != nil {
		return Report{}, err
	}
	var opt RunOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	nowFn := opt.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	start := nowFn()

	lock, err := lockDir(dir)
	if err != nil {
		return Report{}, err
	}
	defer lock.Close()

	meta, ok, err := loadMeta(dir)
	if err != nil || !ok {
		if !ok {
			err = fmt.Errorf("tatrix: no campaign state found in %s", dir)
		}
		return Report{}, err
	}
	scope := mater.Scope{Tenant: "local", Application: "tatrix", Subject: meta.ScopeSubject, Kind: mater.Obligation}
	store, err := ada.OpenDurableStore(dir, scope, meta.TotalBudget)
	if err != nil {
		return Report{}, err
	}
	owner, err := store.BeginOwnership(scope)
	if err != nil {
		return Report{}, err
	}
	defer func() { err = errors.Join(err, store.EndOwnership(owner)) }()

	journal, err := loadJournal(dir)
	if err != nil {
		return Report{}, err
	}
	cas := NewCASStore(dir)
	staging, err := cas.LoadOrInit(meta.ScopeSubject)
	if err != nil {
		return Report{}, err
	}
	parentsByNode := map[string][]string{}
	for _, n := range meta.Graph.Nodes {
		specs, _ := meta.Graph.EdgesFor(n.ID)
		for _, s := range specs {
			parentsByNode[n.ID] = append(parentsByNode[n.ID], s.From)
		}
	}
	staging, rolled, staleNodes, err := cas.RollbackCAS(staging.Version, targetPinOrNodeID, reason, parentsByNode)
	if err != nil {
		return Report{}, err
	}
	meta.Revision++
	elapsedMS := nowFn().Sub(start).Milliseconds()
	if elapsedMS <= 0 {
		elapsedMS = 1
	}
	if err := saveMeta(dir, meta); err != nil {
		return Report{}, err
	}
	if err := appendJournal(dir, &journal, JournalEvent{
		Seq:       0,
		Kind:      "rollback",
		NodeID:    rolled.NodeID,
		Detail:    fmt.Sprintf("rolled back pin %s (%s); invalidated=%v", rolled.PinDigest, reason, staleNodes),
		ElapsedMS: elapsedMS,
	}); err != nil {
		return Report{}, err
	}
	stats := NewStatsStore()
	stats.Ingest(meta.Observations)
	rep, _, _, err := buildReport(dir, meta, store.Slots(), staging, stats, journal, opt.SortBy, opt.SortDesc, false)
	return rep, err
}
