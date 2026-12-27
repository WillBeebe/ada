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
	var rollbackEvents []string
	for _, ev := range journal {
		if ev.NodeID == nodeID || (ev.AdvisorDecision != nil && containsAdvisorNode(ev.AdvisorDecision, nodeID)) || (ev.Kind == "rollback" && strings.Contains(ev.Detail, nodeID)) {
			relEvents = append(relEvents, ev)
			if ev.Kind == "rollback" {
				rollbackEvents = append(rollbackEvents, ev.Detail)
			}
		}
	}
	e := entryMap[nodeID]
	snap, hasStats := stats.Snapshot(nodeID)
	trace := meta.NodeTraces[nodeID]

	source := firstNonEmpty(trace.Source)
	if source == "" {
		if e.Result != nil || hasStats {
			source = firstNonEmpty(targetNode.Origin, meta.Policy.Origin, "tatrix")
		} else {
			source = "unknown"
		}
	}
	wake := firstNonEmpty(trace.WakeRef, meta.LastWakeRef, "unknown")
	opID := firstNonEmpty(e.OperationID, trace.OperationID, "unknown")
	decision := firstNonEmpty(e.Selection)
	if decision == "" && e.Result != nil {
		decision = e.Result.Decision
	}
	if decision == "" {
		decision = firstNonEmpty(trace.Decision, "unknown")
	}

	evidenceStatus := "unknown"
	resultSummary := "unknown"
	if e.Result != nil {
		resultSummary = fmt.Sprintf("decision=%s receipt=%s", e.Result.Decision, e.Receipt)
		missingObs := false
		for _, obs := range e.Result.Observations {
			if len(obs.MissingTelemetry) > 0 {
				missingObs = true
				break
			}
		}
		if e.Result.Decision != "" && e.Result.Decision != "unknown" && !missingObs && !(hasStats && snap.MissingCount > 0 && snap.ControlSamples == 0 && snap.TreatmentSamples == 0) {
			evidenceStatus = "present"
		}
	} else if hasStats {
		if snap.MissingCount > 0 && snap.TelemetryCoveragePct == 0 {
			evidenceStatus = "unknown"
			resultSummary = "unknown"
		} else if snap.ControlSamples+snap.TreatmentSamples > 0 {
			evidenceStatus = "present"
			resultSummary = fmt.Sprintf("prod_exposed=%d eval=%d control=%.4f treatment=%.4f", snap.ProdExposedCount, snap.NonProdEvalCount, snap.ControlMean, snap.TreatmentMean)
		}
	}

	rollbackPath := firstNonEmpty(targetNode.RollbackPath, targetNode.Fallback)
	rollbackStatus := e.RollbackStatus
	if rollbackStatus == "" && e.StaleReason != "" {
		rollbackStatus = "stale:" + e.StaleReason
	}
	if rollbackStatus == "" && e.CandidatePin != "" {
		if pin, ok := staging.Pins[e.CandidatePin]; ok && pin.Status == PinRolledBack {
			rollbackStatus = "rolled_back"
		}
	}
	if rollbackStatus == "" && len(rollbackEvents) > 0 {
		rollbackStatus = "rolled_back"
	}
	if rollbackStatus == "" && rollbackPath != "" {
		rollbackStatus = "configured"
	}
	if rollbackStatus == "" {
		rollbackStatus = "none"
	}
	rollbackConn := firstNonEmpty(trace.RollbackRef, rollbackPath)
	if len(rollbackEvents) > 0 {
		if rollbackConn != "" {
			rollbackConn += "; "
		}
		rollbackConn += strings.Join(rollbackEvents, "; ")
	}
	if e.StaleReason != "" && !strings.Contains(rollbackConn, e.StaleReason) {
		if rollbackConn != "" {
			rollbackConn += "; "
		}
		rollbackConn += e.StaleReason
	}
	if rollbackConn == "" {
		rollbackConn = rollbackStatus
	}

	authStatus := fmt.Sprintf("origin=%s creator=%s policy_rev=%d", firstNonEmpty(targetNode.Origin, meta.Policy.Origin), meta.Policy.Creator, meta.Policy.PolicyRev)
	summary := fmt.Sprintf("status=%s; source=%s; wake=%s; revision=%d; decision=%s; op=%s; result=%s; evidence=%s; rollback=%s; %s",
		e.Status, source, wake, meta.Revision, decision, opID, resultSummary, evidenceStatus, rollbackStatus, authStatus)
	if e.StaleReason != "" {
		summary += "; stale=" + e.StaleReason
	}
	if len(e.Missing) > 0 {
		summary += "; waiting_on=" + strings.Join(e.Missing, ",")
	}
	return WhyExplanation{
		NodeID:             nodeID,
		Status:             e.Status,
		Origin:             firstNonEmpty(targetNode.Origin, meta.Policy.Origin),
		Creator:            meta.Policy.Creator,
		PolicyRev:          meta.Policy.PolicyRev,
		Revision:           meta.Revision,
		Source:             source,
		Wake:               wake,
		Decision:           decision,
		OperationID:        opID,
		Result:             resultSummary,
		EvidenceStatus:     evidenceStatus,
		RollbackStatus:     rollbackStatus,
		RollbackConnection: rollbackConn,
		Hypothesis:         targetNode.Hypothesis,
		Comparator:         targetNode.Comparator,
		PrimaryMetric:      targetNode.PrimaryMetric,
		EdgeChecks:         checks,
		StandingAuth:       authStatus,
		AdvisorHistory:     relEvents,
		DelegationStatus:   meta.DelegationStates[nodeID],
		CandidatePin:       e.CandidatePin,
		StaleReason:        e.StaleReason,
		RollbackPath:       rollbackPath,
		Summary:            summary,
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

// CampaignSnapshot captures live durable Tatrix campaign metadata and outbox
// slots under single-campaign lock without introducing a second state database.
type CampaignSnapshot struct {
	Campaign            string
	ScopeSubject        string
	TotalBudget         int64
	Revision            uint64
	Paused              bool
	PauseWhy            string
	Graph               Graph
	EvaluatorPin        string
	LastWakeRef         string
	NodeTraces          map[string]NodeTraceRecord
	Slots               []ada.OutboxSlot
	ObservationsCount   int
	SpendUsedMillicents uint64
}

// InspectCampaignSnapshot reads current Tatrix graph, revision, pause state,
// trace markers, and Ada ObligationHost outbox slots under lockDir.
func InspectCampaignSnapshot(ctx context.Context, dir string) (CampaignSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return CampaignSnapshot{}, err
	}
	lock, err := lockDir(dir)
	if err != nil {
		return CampaignSnapshot{}, err
	}
	defer lock.Close()

	meta, ok, err := loadMeta(dir)
	if err != nil || !ok {
		if !ok {
			err = fmt.Errorf("tatrix: no campaign state found in %s", dir)
		}
		return CampaignSnapshot{}, err
	}
	scope := mater.Scope{Tenant: "local", Application: "tatrix", Subject: meta.ScopeSubject, Kind: mater.Obligation}
	store, err := ada.OpenDurableStore(dir, scope, meta.TotalBudget)
	if err != nil {
		return CampaignSnapshot{}, err
	}
	traces := make(map[string]NodeTraceRecord, len(meta.NodeTraces))
	for k, v := range meta.NodeTraces {
		traces[k] = v
	}
	return CampaignSnapshot{
		Campaign:            meta.Campaign,
		ScopeSubject:        meta.ScopeSubject,
		TotalBudget:         meta.TotalBudget,
		Revision:            meta.Revision,
		Paused:              meta.Paused,
		PauseWhy:            meta.PauseWhy,
		Graph:               cloneGraph(meta.Graph),
		EvaluatorPin:        meta.EvaluatorPin,
		LastWakeRef:         meta.LastWakeRef,
		NodeTraces:          traces,
		Slots:               store.Slots(),
		ObservationsCount:   len(meta.Observations),
		SpendUsedMillicents: meta.SpendUsedMillicents,
	}, nil
}

// LookupReceiptRef checks whether a durable Tatrix per-operation receipt (<opID>.json)
// exists on disk and returns its verified tatrix.receipt/v1 digest.
func LookupReceiptRef(dir, opID string) (string, bool) {
	_, ref, err := (&receiver{dir: dir}).read(opID)
	if err != nil {
		return "", false
	}
	return ref, true
}

// RecordBridgeTrace atomically persists wake/source provenance and journal
// records into tatrix_state.json and tatrix_journal.jsonl under campaign lock.
func RecordBridgeTrace(ctx context.Context, dir string, wakeRef string, traces map[string]NodeTraceRecord, events []JournalEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	lock, err := lockDir(dir)
	if err != nil {
		return err
	}
	defer lock.Close()

	meta, ok, err := loadMeta(dir)
	if err != nil || !ok {
		if !ok {
			err = fmt.Errorf("tatrix: no campaign state found in %s", dir)
		}
		return err
	}
	journal, err := loadJournal(dir)
	if err != nil {
		return err
	}
	if w := strings.TrimSpace(wakeRef); w != "" {
		meta.LastWakeRef = w
	}
	for id, nt := range traces {
		cur := meta.NodeTraces[id]
		if nt.Source != "" {
			cur.Source = nt.Source
		}
		if nt.WakeRef != "" {
			cur.WakeRef = nt.WakeRef
		} else if meta.LastWakeRef != "" && cur.WakeRef == "" {
			cur.WakeRef = meta.LastWakeRef
		}
		if nt.Revision > 0 {
			cur.Revision = nt.Revision
		} else if cur.Revision == 0 {
			cur.Revision = meta.Revision
		}
		if nt.Decision != "" {
			cur.Decision = nt.Decision
		}
		if nt.OperationID != "" {
			cur.OperationID = nt.OperationID
		}
		if nt.ResultRef != "" {
			cur.ResultRef = nt.ResultRef
		}
		if nt.ResultSummary != "" {
			cur.ResultSummary = nt.ResultSummary
		}
		if nt.RollbackRef != "" {
			cur.RollbackRef = nt.RollbackRef
		}
		meta.NodeTraces[id] = cur
	}
	if err := saveMeta(dir, meta); err != nil {
		return err
	}
	for _, ev := range events {
		if err := appendJournal(dir, &journal, ev); err != nil {
			return err
		}
	}
	return nil
}

// ImportEvidence ingests every-job completion telemetry into incremental stats,
// wakes the Cogitamus advisor hook (with deterministic fallback), applies safe revisions,
// and persists updated graph/stats/journal state.
func ImportEvidence(ctx context.Context, dir string, evidence []JobObservation, opts ...RunOptions) (Report, error) {
	rep, _, err := ImportEvidenceWithAffected(ctx, dir, evidence, opts...)
	return rep, err
}

// ImportEvidenceWithAffected behaves like ImportEvidence and also returns the
// deduplicated affected node IDs (plus any nodes added/retired by the advisor).
func ImportEvidenceWithAffected(ctx context.Context, dir string, evidence []JobObservation, opts ...RunOptions) (Report, []string, error) {
	if err := ctx.Err(); err != nil {
		return Report{}, nil, err
	}
	var opt RunOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	lock, err := lockDir(dir)
	if err != nil {
		return Report{}, nil, err
	}
	defer lock.Close()

	meta, ok, err := loadMeta(dir)
	if err != nil || !ok {
		if !ok {
			err = fmt.Errorf("tatrix: no campaign state found in %s", dir)
		}
		return Report{}, nil, err
	}
	scope := mater.Scope{Tenant: "local", Application: "tatrix", Subject: meta.ScopeSubject, Kind: mater.Obligation}
	store, err := ada.OpenDurableStore(dir, scope, meta.TotalBudget)
	if err != nil {
		return Report{}, nil, err
	}
	owner, err := store.BeginOwnership(scope)
	if err != nil {
		return Report{}, nil, err
	}
	defer func() { err = errors.Join(err, store.EndOwnership(owner)) }()

	journal, err := loadJournal(dir)
	if err != nil {
		return Report{}, nil, err
	}
	cas := NewCASStore(dir)
	staging, err := cas.LoadOrInit(meta.ScopeSubject)
	if err != nil {
		return Report{}, nil, err
	}
	stats := NewStatsStore()
	stats.Ingest(meta.Observations)
	affected := stats.Ingest(evidence)
	meta.Observations = stats.AllObservations()

	if w := strings.TrimSpace(opt.WakeRef); w != "" {
		meta.LastWakeRef = w
	}
	_, entryMap, _, err := buildReport(dir, meta, store.Slots(), staging, stats, journal, opt.SortBy, opt.SortDesc, false)
	if err != nil {
		return Report{}, nil, err
	}
	if len(affected) > 0 {
		prevRev := meta.Revision
		if err := runAdvisorCycle(ctx, dir, &meta, entryMap, stats, &journal, affected, len(evidence), opt.Advisor); err != nil {
			return Report{}, nil, err
		}
		for _, id := range affected {
			tr := meta.NodeTraces[id]
			tr.Source = firstNonEmpty(opt.Source, tr.Source, "evidence")
			tr.WakeRef = firstNonEmpty(opt.WakeRef, meta.LastWakeRef, tr.WakeRef)
			if meta.Revision > tr.Revision {
				tr.Revision = meta.Revision
			} else if tr.Revision == 0 {
				tr.Revision = prevRev
			}
			meta.NodeTraces[id] = tr
		}
	}
	if err := saveMeta(dir, meta); err != nil {
		return Report{}, nil, err
	}
	rep, _, _, err := buildReport(dir, meta, store.Slots(), staging, stats, journal, opt.SortBy, opt.SortDesc, false)
	return rep, affected, err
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
