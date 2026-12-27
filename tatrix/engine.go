package tatrix

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/tatrix/internal/gate"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
)

// ErrInjectedCrash is returned when a test-configured CrashFault fires.
var ErrInjectedCrash = errors.New("tatrix: injected crash fault")

// ErrStaleRevision is returned fail-closed when a caller or delayed wake targets a superseded campaign revision.
var ErrStaleRevision = errors.New("tatrix: stale campaign revision")

// CrashFault configures deterministic crash injection points across durable state boundaries.
type CrashFault struct {
	AfterCommitBeforeMetaSaveOnNode string
	BeforeSendOnNode                string
	AfterReceiptOnNode              string
	AfterCandidatePinOnNode         string
	OnDynamicRevision               uint64
}

// RunOptions configures advisor hooks, coding-agent delegation, concurrency, sorting, and fault drills.
type RunOptions struct {
	Advisor          CogitamusAdvisor
	CodingAgent      CodingAgent
	Verifier         DelegationVerifier
	Target           string
	SortBy           string
	SortDesc         bool
	Faults           CrashFault
	AutoAdoptWins    bool
	MaxConcurrency   int
	ObligationFaults *ada.ObligationFaults
	Now              func() time.Time
	DisableAutoPin   bool
	ExternalJobs     <-chan []JobObservation
	ExpectedRevision *uint64
	AffectedNodes    []string
	WakeRef          string
	Source           string
	AllowedNodeIDs   []string
}

func RunWithOptions(ctx context.Context, dir string, g Graph, evaluatorPin string, trial Trial, opts ...RunOptions) (report Report, err error) {
	var opt RunOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	if dir == "" || evaluatorPin == "" || trial == nil {
		return report, errors.New("tatrix: state directory, evaluator pin and trial required")
	}
	if _, err := g.Order(); err != nil {
		return report, err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return report, err
	}
	lock, err := lockDir(dir)
	if err != nil {
		return report, err
	}
	defer lock.Close()

	pol := cloneStandingAuth(g.Policy)
	if _, err := g.Validate(&pol); err != nil {
		return report, err
	}
	isNew, meta, store, owner, err := openOrInitCampaign(dir, &g, evaluatorPin, pol, true)
	if err != nil {
		return report, err
	}
	defer func() { err = errors.Join(err, store.EndOwnership(owner)) }()

	journal, err := loadJournal(dir)
	if err != nil {
		return report, err
	}
	cas := NewCASStore(dir)
	staging, err := cas.LoadOrInit(meta.ScopeSubject)
	if err != nil {
		return report, err
	}
	stats := NewStatsStore()
	stats.Ingest(meta.Observations)

	if isNew {
		_ = appendJournal(dir, &journal, JournalEvent{Kind: "init", Detail: "standing authorization initialized"})
	}
	if meta.Paused {
		rep, _, _, bErr := buildReport(dir, meta, store.Slots(), staging, stats, journal, opt.SortBy, opt.SortDesc, g.Policy == nil && !opt.hasExtendedBehavior())
		if bErr != nil {
			return report, bErr
		}
		return rep, ErrCampaignPaused
	}
	if opt.ExpectedRevision != nil && *opt.ExpectedRevision != meta.Revision {
		rep, _, _, bErr := buildReport(dir, meta, store.Slots(), staging, stats, journal, opt.SortBy, opt.SortDesc, g.Policy == nil && !opt.hasExtendedBehavior())
		if bErr != nil {
			return report, bErr
		}
		return rep, fmt.Errorf("%w: dispatch revision %d != current revision %d", ErrStaleRevision, *opt.ExpectedRevision, meta.Revision)
	}
	if strings.TrimSpace(opt.WakeRef) != "" {
		meta.LastWakeRef = strings.TrimSpace(opt.WakeRef)
	}

	rx := &receiver{dir: dir, trial: trial, graph: &meta.Graph}
	manifest := mater.ProfileManifest{
		Scope:             mater.Scope{Tenant: "local", Application: "tatrix", Subject: meta.ScopeSubject, Kind: mater.Obligation},
		ProfileVersion:    "v1",
		InputSchema:       "tatrix.request/v1",
		OutputSchema:      "tatrix.result/v1",
		PermittedEvidence: []string{"trial"},
		AllowedRights:     []string{"plan", "dispatch"},
		Limits:            mater.Limits{MaxItems: 1, MaxBytes: 1 << 20, PassTimeout: time.Minute, Reconcile: time.Minute, Yield: time.Millisecond},
	}
	host, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:        store,
		Manifest:     manifest,
		Receiver:     rx,
		ModelVersion: meta.ScopeSubject,
		Faults:       opt.ObligationFaults,
	})
	if err != nil {
		return report, err
	}
	if _, err = host.ReconcileSending(ctx, true); err != nil {
		return report, err
	}

	nowFn := opt.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	runStart := nowFn()
	wakeups := newWakeupQueue()
	Verifier := opt.Verifier
	if Verifier == nil {
		Verifier = DefaultDelegationVerifier{}
	}
	legacyMode := g.Policy == nil && len(g.Edges) == 0 && !opt.hasExtendedBehavior()
	if !legacyMode {
		if err := reconcilePendingPostSettled(
			ctx, dir, &meta, store, rx, cas, &staging, stats, &journal, &opt, wakeups, nowFn, runStart, legacyMode,
		); err != nil {
			return report, err
		}
	}

	maxConc := opt.MaxConcurrency
	if maxConc <= 0 && meta.Policy.AllowParallelTrials {
		maxConc = int(meta.Policy.SharedConcurrencyCeiling)
	}
	if maxConc > int(meta.Policy.SharedConcurrencyCeiling) && meta.Policy.SharedConcurrencyCeiling > 0 {
		maxConc = int(meta.Policy.SharedConcurrencyCeiling)
	}

	if maxConc > 1 || opt.ExternalJobs != nil {
		if err := runConcurrentLoop(
			ctx, dir, &meta, store, owner, host, rx, cas, &staging, stats, &journal,
			trial, Verifier, evaluatorPin, &opt, wakeups, nowFn, runStart, legacyMode, maxConc,
		); err != nil {
			return report, err
		}
	} else if err := runSerialLoop(
		ctx, dir, &meta, store, owner, host, rx, cas, &staging, stats, &journal,
		Verifier, evaluatorPin, &opt, wakeups, nowFn, runStart, legacyMode,
	); err != nil {
		return report, err
	}

	if err := saveMeta(dir, meta); err != nil {
		return report, err
	}
	report, _, _, err = buildReport(dir, meta, store.Slots(), staging, stats, journal, opt.SortBy, opt.SortDesc, legacyMode)
	if err != nil {
		return report, err
	}
	return report, save(filepath.Join(dir, "report.json"), report)
}

func runSerialLoop(
	ctx context.Context,
	dir string,
	meta *persistentMeta,
	store *ada.DurableStore,
	owner mater.Owner,
	host *ada.ObligationHost,
	rx *receiver,
	cas *CASStore,
	staging *StagingIndex,
	stats *StatsStore,
	journal *[]JournalEvent,
	verifier DelegationVerifier,
	evaluatorPin string,
	opt *RunOptions,
	wakeups *wakeupQueue,
	nowFn func() time.Time,
	runStart time.Time,
	legacyMode bool,
) error {
	// Progress loop: drains ready frontier incrementally until settled, paused, or blocked.
	for stepCount := 0; stepCount < 2048; stepCount++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		order, err := meta.Graph.Order()
		if err != nil {
			return err
		}
		slots := map[string]ada.OutboxSlot{}
		for _, s := range store.Slots() {
			if s.ActionKind == "" || s.ActionKind == "trial" {
				slots[s.SlotName] = s
			}
		}
		_, entryMap, _, err := buildReport(dir, *meta, store.Slots(), *staging, stats, *journal, opt.SortBy, opt.SortDesc, legacyMode)
		if err != nil {
			return err
		}

		// Prioritize ready nodes while preserving declaration order on ties.
		readyOrder := prioritizeOrder(order, func(n Node) int { return n.Priority })

		dispatchedAny := false
		for _, item := range readyOrder {
			i := item.origIdx
			n := item.node
			if err := ctx.Err(); err != nil {
				return err
			}
			slot, started := slots[n.ID]
			if started && slot.Status != ada.SlotPlanned {
				continue
			}
			if _, isStale := staging.StaleNodes[n.ID]; isStale {
				continue
			}
			if _, isRetired := meta.RetiredNodes[n.ID]; isRetired {
				continue
			}
			if !started && len(opt.AffectedNodes) > 0 && !slices.Contains(opt.AffectedNodes, n.ID) {
				continue
			}
			if len(opt.AllowedNodeIDs) > 0 && !slices.Contains(opt.AllowedNodeIDs, n.ID) {
				continue
			}
			inputs, inputPins, missing, edgeWhys, err := evaluateNodeEdges(meta.Graph, n, entryMap, *staging)
			if err != nil {
				return err
			}
			if len(missing) > 0 {
				if started {
					return fmt.Errorf("%s: stale parent evidence", n.ID)
				}
				continue
			}

			effectiveTarget := ResolveEffectiveTarget(n.Target, opt.Target)
			isMinimalLegacy := legacyMode && n.Hypothesis == "" && n.Kind == ""
			if !isMinimalLegacy {
				if err := CheckQuarantine(&meta.Policy, n); err != nil {
					return err
				}
				if _, err := AuthorizeNodeLaunchForTarget(meta.Policy, n, firstNonEmpty(n.Origin, meta.Policy.Origin), effectiveTarget, committedSpendExcluding(*meta, n.ID), 0, false); err != nil {
					return err
				}
			} else if err := CheckQuarantine(&meta.Policy, n); err != nil {
				return err
			}

			candidatePinForTrial, err := ensureDelegationVerified(ctx, dir, meta, n, inputPins, cas, staging, journal, opt, verifier, evaluatorPin)
			if err != nil {
				return err
			}

			meta.InputPinsByNode[n.ID] = append([]string(nil), inputPins...)
			if len(edgeWhys) > 0 {
				meta.EntryWhy[n.ID] = strings.Join(edgeWhys, "+")
			}

			encoded, _ := json.Marshal(inputs)
			digest := mater.TupleDigest("tatrix.input/v1", meta.SeedPin, n.ID, string(encoded))
			proof := mater.NewPurposeProof(mater.Scope{Tenant: "local", Application: "tatrix", Subject: meta.ScopeSubject, Kind: mater.Obligation}, "experiment", digest)
			guard := mater.Guard{Owner: owner, Trigger: n.ID, Version: digest, Step: uint64(i + 1), Revision: store.Fence().Revision}
			op := mater.OperationID(mater.DecisionKeyFromGuard(guard).Digest(), n.ID)

			if gate.Ready(uint32(len(inputs)), uint32(len(inputs)), started) {
				// Re-check expected edge count explicitly via gate.Ready.
				specs, _ := meta.Graph.EdgesFor(n.ID)
				if !gate.Ready(uint32(len(specs)), uint32(len(inputs)), started) {
					continue
				}
				slot = ada.OutboxSlot{SlotName: n.ID, ActionKind: "trial", Payload: string(encoded), InputDigest: digest, Purpose: "experiment", PurposeProof: proof, MaxCost: 1, Status: ada.SlotPlanned}
				gen := store.Fence().TaskGeneration
				committed, x := store.CommitDecisionAndSlots(guard, gen, ada.DecisionProposal{ModelVersion: meta.ScopeSubject, TaskGeneration: gen, Slots: []ada.OutboxSlot{slot}})
				if x != nil {
					return x
				}
				if committed.Status != mater.Applied {
					return errors.New("stale experiment intent")
				}
				if opt.Faults.AfterCommitBeforeMetaSaveOnNode == n.ID {
					return fmt.Errorf("%w: after slot commit before meta save on %s", ErrInjectedCrash, n.ID)
				}
			} else if !started || slot.OperationID != op || slot.InputDigest != digest {
				return fmt.Errorf("%s: inconsistent experiment intent", n.ID)
			}

			// Idempotently reserve spend and durably persist metadata for both new and resumed
			// SlotPlanned intents before any send boundary.
			if !isMinimalLegacy && n.ExpectedCostMillicents > 0 {
				meta.ReservedSpend[n.ID] = n.ExpectedCostMillicents
			}
			if err := saveMeta(dir, *meta); err != nil {
				return err
			}

			if slot.Status == ada.SlotPlanned {
				if opt.Faults.BeforeSendOnNode == n.ID {
					return fmt.Errorf("%w: before send on %s", ErrInjectedCrash, n.ID)
				}
				w, x := mater.NewWindowGate("inputs")
				if x != nil {
					return x
				}
				if x = w.RecordFinal("inputs"); x != nil {
					return x
				}
				rx.node = n
				rx.request = Request{
					OperationID:  op,
					ID:           n.ID,
					Parents:      inputs,
					CandidatePin: firstNonEmpty(candidatePinForTrial, meta.EntryCandidatePins[n.ID]),
					Target:       effectiveTarget,
					Origin:       firstNonEmpty(n.Origin, meta.Policy.Origin),
				}
				out, x := host.DispatchPlanned(ctx, w, proof)
				if x != nil {
					return fmt.Errorf("%s: %w", n.ID, x)
				}
				if len(out) != 1 || out[0].OperationID != op {
					return errors.New("unexpected dispatch")
				}
				if opt.Faults.AfterReceiptOnNode == n.ID {
					return fmt.Errorf("%w: after receipt settled on %s", ErrInjectedCrash, n.ID)
				}
				dispatchedAny = true

				if out[0].Status == ada.SlotApplied {
					if err := handleAppliedResult(ctx, dir, meta, store, rx, cas, staging, stats, journal, wakeups, opt, nowFn, runStart, legacyMode, isMinimalLegacy, n, op, inputPins, nil); err != nil {
						return err
					}
				}
			}
		}

		if !dispatchedAny {
			break
		}
	}
	return nil
}

type orderedNode struct {
	node    Node
	origIdx int
}

func prioritizeOrder(order []Node, prioFn func(Node) int) []orderedNode {
	items := make([]orderedNode, len(order))
	hasNonZero := false
	for i, n := range order {
		items[i] = orderedNode{node: n, origIdx: i}
		if prioFn(n) != 0 {
			hasNonZero = true
		}
	}
	if !hasNonZero {
		return items
	}
	sort.SliceStable(items, func(i, j int) bool {
		return prioFn(items[i].node) > prioFn(items[j].node)
	})
	return items
}

type trialRunResult struct {
	node       Node
	origIdx    int
	req        Request
	inputs     []Input
	inputPins  []string
	proof      mater.PurposeProof
	digest     string
	guard      mater.Guard
	op         string
	res        Result
	receiptRef string
	err        error
}

func committedSpendExcluding(meta persistentMeta, excludeNodeID string) uint64 {
	total := meta.SpendUsedMillicents
	for id, amt := range meta.ReservedSpend {
		if id == excludeNodeID {
			continue
		}
		if ^uint64(0)-total < amt {
			return ^uint64(0)
		}
		total += amt
	}
	return total
}

func runConcurrentLoop(
	ctx context.Context,
	dir string,
	meta *persistentMeta,
	store *ada.DurableStore,
	owner mater.Owner,
	host *ada.ObligationHost,
	rx *receiver,
	cas *CASStore,
	staging *StagingIndex,
	stats *StatsStore,
	journal *[]JournalEvent,
	trial Trial,
	verifier DelegationVerifier,
	evaluatorPin string,
	opt *RunOptions,
	wakeups *wakeupQueue,
	nowFn func() time.Time,
	runStart time.Time,
	legacyMode bool,
	maxConc int,
) error {
	if maxConc <= 0 {
		maxConc = 1
	}
	runCtx, cancelRun := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancelRun()
		wg.Wait()
	}()

	inFlight := map[string]bool{}
	doneCh := make(chan trialRunResult, maxConc+4)
	extCh := opt.ExternalJobs

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		order, err := meta.Graph.Order()
		if err != nil {
			return err
		}
		slots := map[string]ada.OutboxSlot{}
		for _, s := range store.Slots() {
			if s.ActionKind == "" || s.ActionKind == "trial" {
				slots[s.SlotName] = s
			}
		}
		_, entryMap, _, err := buildReportWithRunning(dir, *meta, store.Slots(), *staging, stats, *journal, opt.SortBy, opt.SortDesc, legacyMode, inFlight)
		if err != nil {
			return err
		}

		// Launch all ready nodes up to shared concurrency and reserved-spend ceilings.
		readyOrder := prioritizeOrder(order, func(n Node) int { return n.Priority })
		var budgetErr error
		for _, item := range readyOrder {
			if len(inFlight) >= maxConc {
				break
			}
			i := item.origIdx
			n := item.node
			if inFlight[n.ID] {
				continue
			}
			if len(opt.AllowedNodeIDs) > 0 && !slices.Contains(opt.AllowedNodeIDs, n.ID) {
				continue
			}
			slot, started := slots[n.ID]
			if started && slot.Status != ada.SlotPlanned {
				continue
			}
			if _, isStale := staging.StaleNodes[n.ID]; isStale {
				continue
			}
			if _, isRetired := meta.RetiredNodes[n.ID]; isRetired {
				continue
			}
			if !started && len(opt.AffectedNodes) > 0 && !slices.Contains(opt.AffectedNodes, n.ID) {
				continue
			}
			inputs, inputPins, missing, edgeWhys, err := evaluateNodeEdges(meta.Graph, n, entryMap, *staging)
			if err != nil {
				return err
			}
			if len(missing) > 0 {
				if started {
					return fmt.Errorf("%s: stale parent evidence", n.ID)
				}
				continue
			}
			effectiveTarget := ResolveEffectiveTarget(n.Target, opt.Target)
			isMinimalLegacy := legacyMode && n.Hypothesis == "" && n.Kind == ""
			if !isMinimalLegacy {
				if err := CheckQuarantine(&meta.Policy, n); err != nil {
					return err
				}
				dec, authErr := AuthorizeNodeLaunchForTarget(
					meta.Policy,
					n,
					firstNonEmpty(n.Origin, meta.Policy.Origin),
					effectiveTarget,
					committedSpendExcluding(*meta, n.ID),
					uint32(len(inFlight)),
					false,
				)
				if authErr != nil {
					if dec.Code == 8 { // spend_ceiling_exceeded: defer while siblings settle or remaining budget checked
						budgetErr = authErr
						meta.EntryNextAction[n.ID] = "spend_ceiling_exceeded"
						continue
					}
					if dec.Code == 9 && len(inFlight) > 0 {
						break
					}
					return authErr
				}
			} else if err := CheckQuarantine(&meta.Policy, n); err != nil {
				return err
			}

			candidatePinForTrial, err := ensureDelegationVerified(ctx, dir, meta, n, inputPins, cas, staging, journal, opt, verifier, evaluatorPin)
			if err != nil {
				return err
			}
			meta.InputPinsByNode[n.ID] = append([]string(nil), inputPins...)
			if len(edgeWhys) > 0 {
				meta.EntryWhy[n.ID] = strings.Join(edgeWhys, "+")
			}

			encoded, _ := json.Marshal(inputs)
			digest := mater.TupleDigest("tatrix.input/v1", meta.SeedPin, n.ID, string(encoded))
			proof := mater.NewPurposeProof(mater.Scope{Tenant: "local", Application: "tatrix", Subject: meta.ScopeSubject, Kind: mater.Obligation}, "experiment", digest)
			fence := store.Fence()
			guard := mater.Guard{Owner: owner, Trigger: n.ID, Version: digest, Step: uint64(i + 1), Revision: fence.Revision}
			op := mater.OperationID(mater.DecisionKeyFromGuard(guard).Digest(), n.ID)

			// Durably commit experiment intent (SlotPlanned) and spend reservation BEFORE launching any trial.
			if gate.Ready(uint32(len(inputs)), uint32(len(inputs)), started) {
				specs, _ := meta.Graph.EdgesFor(n.ID)
				if !gate.Ready(uint32(len(specs)), uint32(len(inputs)), started) {
					continue
				}
				slot = ada.OutboxSlot{SlotName: n.ID, ActionKind: "trial", Payload: string(encoded), InputDigest: digest, Purpose: "experiment", PurposeProof: proof, MaxCost: 1, Status: ada.SlotPlanned}
				committed, x := store.CommitDecisionAndSlots(guard, fence.TaskGeneration, ada.DecisionProposal{ModelVersion: meta.ScopeSubject, TaskGeneration: fence.TaskGeneration, Slots: []ada.OutboxSlot{slot}})
				if x != nil {
					return x
				}
				if committed.Status != mater.Applied {
					return errors.New("stale experiment intent")
				}
				slot.OperationID = op
				if opt.Faults.AfterCommitBeforeMetaSaveOnNode == n.ID {
					return fmt.Errorf("%w: after slot commit before meta save on %s", ErrInjectedCrash, n.ID)
				}
			} else if !started || slot.OperationID != op || slot.InputDigest != digest {
				return fmt.Errorf("%s: inconsistent experiment intent", n.ID)
			}

			// Idempotently reserve spend and durably persist metadata for both new and resumed
			// SlotPlanned intents before any MarkSlotSending / trial launch.
			if !isMinimalLegacy && n.ExpectedCostMillicents > 0 {
				meta.ReservedSpend[n.ID] = n.ExpectedCostMillicents
			}
			if err := saveMeta(dir, *meta); err != nil {
				return err
			}

			if opt.Faults.BeforeSendOnNode == n.ID {
				return fmt.Errorf("%w: before send on %s", ErrInjectedCrash, n.ID)
			}

			// Enforce WindowGate + PurposeProof and durably transition SlotPlanned -> SlotSending BEFORE I/O.
			w, x := mater.NewWindowGate("inputs")
			if x != nil {
				return x
			}
			if x = w.RecordFinal("inputs"); x != nil {
				return x
			}
			if x = w.TryApply(); x != nil {
				return x
			}
			if x = mater.VerifyPurpose(slot.PurposeProof, proof); x != nil {
				return x
			}
			sending, x := store.MarkSlotSending(op, store.Fence())
			if x != nil {
				return fmt.Errorf("%s: %w", n.ID, x)
			}
			if opt.ObligationFaults != nil && opt.ObligationFaults.AfterMarkSending != nil {
				if fErr := opt.ObligationFaults.AfterMarkSending(sending.OperationID); fErr != nil {
					return fmt.Errorf("%s: %w", n.ID, fErr)
				}
			}

			req := Request{
				OperationID:  op,
				ID:           n.ID,
				Parents:      inputs,
				CandidatePin: firstNonEmpty(candidatePinForTrial, meta.EntryCandidatePins[n.ID]),
				Target:       effectiveTarget,
				Origin:       firstNonEmpty(n.Origin, meta.Policy.Origin),
			}
			inFlight[n.ID] = true
			wg.Add(1)
			go func(r trialRunResult) {
				defer wg.Done()
				res, tErr := trial(runCtx, r.req)
				if tErr == nil {
					if _, _, cErr := classify(r.node, res); cErr != nil {
						tErr = cErr
					} else if sErr := save(filepath.Join(dir, r.op+".json"), res); sErr != nil {
						tErr = sErr
					} else if _, ref, rdErr := rx.read(r.op); rdErr != nil {
						tErr = rdErr
					} else {
						r.receiptRef = ref
					}
				}
				r.res = res
				r.err = tErr
				doneCh <- r
			}(trialRunResult{
				node:      n,
				origIdx:   i,
				req:       req,
				inputs:    inputs,
				inputPins: inputPins,
				proof:     proof,
				digest:    digest,
				guard:     guard,
				op:        op,
			})
		}

		if len(inFlight) == 0 && extCh == nil {
			if budgetErr != nil {
				_ = saveMeta(dir, *meta)
				return budgetErr
			}
			break
		}

		// Pure event-driven wait (zero cron, zero polling, zero sleep).
		select {
		case <-ctx.Done():
			return ctx.Err()
		case tr := <-doneCh:
			delete(inFlight, tr.node.ID)
			if tr.err != nil {
				return fmt.Errorf("%s: %w", tr.node.ID, tr.err)
			}
			rcpt := ada.DeliveryReceipt{OperationID: tr.op, Applied: true, ReceiptRef: tr.receiptRef, ActualCost: 1}
			if opt.ObligationFaults != nil && opt.ObligationFaults.AfterSendBeforeSettle != nil {
				if fErr := opt.ObligationFaults.AfterSendBeforeSettle(tr.op, rcpt); fErr != nil {
					return fmt.Errorf("%s: %w", tr.node.ID, fErr)
				}
			}
			// Re-verify late input pin validity before settling receipt.
			if err := staging.ValidateLateInput(tr.node.ID, tr.inputPins, tr.res.CandidatePin); err != nil {
				_, _ = store.SettleSlot(tr.op, ada.SlotRejected, 1, tr.receiptRef, effect.RecordRejected)
				delete(meta.ReservedSpend, tr.node.ID)
				_ = saveMeta(dir, *meta)
				_ = appendJournal(dir, journal, JournalEvent{Kind: "superseded_late", NodeID: tr.node.ID, Detail: err.Error()})
				continue
			}
			settled, x := store.SettleSlot(tr.op, ada.SlotApplied, 1, tr.receiptRef, effect.RecordApplied)
			if x != nil {
				return fmt.Errorf("%s: %w", tr.node.ID, x)
			}
			if opt.Faults.AfterReceiptOnNode == tr.node.ID {
				return fmt.Errorf("%w: after receipt settled on %s", ErrInjectedCrash, tr.node.ID)
			}
			if settled.Status == ada.SlotApplied {
				isMinimalLegacy := legacyMode && tr.node.Hypothesis == "" && tr.node.Kind == ""
				if err := handleAppliedResult(ctx, dir, meta, store, rx, cas, staging, stats, journal, wakeups, opt, nowFn, runStart, legacyMode, isMinimalLegacy, tr.node, tr.op, tr.inputPins, inFlight); err != nil {
					return err
				}
			}
		case obs, ok := <-extCh:
			if !ok {
				extCh = nil
				continue
			}
			if len(obs) > 0 {
				affected := stats.Ingest(obs)
				meta.Observations = stats.AllObservations()
				wakeups.Notify(affected...)
			}
		case <-wakeups.notifyCh:
			// Drained immediately below.
		}

		if affected, coalesced := wakeups.Drain(); len(affected) > 0 {
			_, eMap, _, _ := buildReportWithRunning(dir, *meta, store.Slots(), *staging, stats, *journal, opt.SortBy, opt.SortDesc, legacyMode, inFlight)
			if err := runAdvisorCycle(ctx, dir, meta, eMap, stats, journal, affected, coalesced, opt.Advisor); err != nil {
				return err
			}
			if opt.Faults.OnDynamicRevision > 0 && meta.Revision >= opt.Faults.OnDynamicRevision {
				_ = saveMeta(dir, *meta)
				return fmt.Errorf("%w: after dynamic revision %d", ErrInjectedCrash, meta.Revision)
			}
			_ = saveMeta(dir, *meta)
		}
	}
	return nil
}

func evaluateNodeEdges(g Graph, n Node, entryMap map[string]Entry, staging StagingIndex) ([]Input, []string, []string, []string, error) {
	specs, err := g.EdgesFor(n.ID)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	var inputs []Input
	var inputPins []string
	var missing []string
	var edgeWhys []string
	for _, spec := range specs {
		parentEntry := entryMap[spec.From]
		inp, ready, detail, err := CheckEdgeReady(spec, parentEntry, spec.RequiredWinTier == 0 || spec.SubstituteFallback != "")
		if err != nil {
			return nil, nil, nil, nil, err
		}
		if ready {
			if inp.PinDigest != "" {
				if err := staging.ValidateLateInput(n.ID, []string{inp.PinDigest}, ""); err != nil {
					missing = append(missing, spec.From)
					edgeWhys = append(edgeWhys, "stale_parent_pin")
					continue
				}
				inputPins = append(inputPins, inp.PinDigest)
			}
			inputs = append(inputs, inp)
			edgeWhys = append(edgeWhys, detail.Reason)
		} else {
			missing = append(missing, spec.From)
		}
	}
	return inputs, inputPins, missing, edgeWhys, nil
}

func handleAppliedResult(
	ctx context.Context,
	dir string,
	meta *persistentMeta,
	store *ada.DurableStore,
	rx *receiver,
	cas *CASStore,
	staging *StagingIndex,
	stats *StatsStore,
	journal *[]JournalEvent,
	wakeups *wakeupQueue,
	opt *RunOptions,
	nowFn func() time.Time,
	runStart time.Time,
	legacyMode bool,
	isMinimalLegacy bool,
	n Node,
	op string,
	inputPins []string,
	inFlight map[string]bool,
) error {
	r, receiptRef, rErr := rx.read(op)
	if rErr != nil {
		return nil
	}
	if !isMinimalLegacy {
		elapsedMS := nowFn().Sub(runStart).Milliseconds()
		if elapsedMS <= 0 {
			elapsedMS = 1
		}
		hasFirst := false
		for _, ev := range *journal {
			if ev.Kind == "first_trial" {
				hasFirst = true
				break
			}
		}
		if !hasFirst {
			_ = appendJournal(dir, journal, JournalEvent{Kind: "first_trial", NodeID: n.ID, ElapsedMS: elapsedMS})
		}
	}
	if err := staging.ValidateLateInput(n.ID, meta.InputPinsByNode[n.ID], r.CandidatePin); err != nil {
		_ = appendJournal(dir, journal, JournalEvent{Kind: "superseded_late", NodeID: n.ID, Detail: err.Error()})
		return err
	}
	spend := r.SpendMillicents
	if spend == 0 {
		spend = n.ExpectedCostMillicents
	}
	delete(meta.ReservedSpend, n.ID)
	if _, recorded := meta.EntrySpend[n.ID]; !recorded {
		meta.SpendUsedMillicents += spend
		meta.EntrySpend[n.ID] = spend
	}

	if !opt.DisableAutoPin && !isMinimalLegacy && r.Candidate != "" && (r.Decision == "advance" || r.Decision == "finish" || r.Decision == "adopt") && meta.EntryCandidatePins[n.ID] == "" {
		parentPin := staging.ControlPin
		if len(inputPins) > 0 {
			parentPin = inputPins[len(inputPins)-1]
		}
		var combinedPins []string
		if n.Kind == "combined" || len(inputPins) > 1 {
			combinedPins = append([]string(nil), inputPins...)
		}
		nextIdx, pin, err := cas.PinCandidateCAS(staging.Version, n, parentPin, r.Candidate, combinedPins)
		if err != nil {
			return err
		}
		*staging = nextIdx
		meta.EntryCandidatePins[n.ID] = pin.PinDigest
		if opt.AutoAdoptWins || r.Decision == "adopt" {
			adoptedIdx, _, adoptErr := cas.AdoptCAS(staging.Version, pin.PinDigest)
			if adoptErr != nil {
				if r.Decision == "adopt" || !errors.Is(adoptErr, ErrCombinedTestRequired) {
					return adoptErr
				}
				// AutoAdoptWins encountered conflicting sibling win: keep staged and surface combined verification needed.
				meta.EntryNextAction[n.ID] = "combined_verification_required"
				_ = appendJournal(dir, journal, JournalEvent{Kind: "pin", NodeID: n.ID, Detail: adoptErr.Error()})
			} else {
				*staging = adoptedIdx
			}
		}
		if opt.Faults.AfterCandidatePinOnNode == n.ID {
			_ = saveMeta(dir, *meta)
			return fmt.Errorf("%w: after candidate pin %s on %s", ErrInjectedCrash, pin.PinDigest, n.ID)
		}
	}

	obs := r.Observations
	if len(obs) == 0 && (r.ExposedJobs > 0 || r.ControlMetrics != nil || r.TreatmentMetrics != nil) {
		ctrlMean, trtMean := 0.0, 0.0
		if r.ControlMetrics != nil {
			ctrlMean = r.ControlMetrics.Mean
		}
		if r.TreatmentMetrics != nil {
			trtMean = r.TreatmentMetrics.Mean
		}
		obs = []JobObservation{
			{
				JobID:              op + "-ctrl",
				TerminalGeneration: 1,
				NodeID:             n.ID,
				Cohort:             firstNonEmpty(r.Cohort, "eval"),
				IsTreatment:        false,
				Quality:            ctrlMean,
			},
			{
				JobID:              op + "-trt",
				TerminalGeneration: 1,
				NodeID:             n.ID,
				Cohort:             firstNonEmpty(r.Cohort, "eval"),
				ActuallyExposed:    r.ExposedJobs > 0,
				IsTreatment:        true,
				Quality:            trtMean,
				RealizedImpactUSD:  r.RealizedImpactUSD,
				DurationMS:         r.DurationMS,
			},
		}
	}
	if len(obs) > 0 {
		affected := stats.Ingest(obs)
		meta.Observations = stats.AllObservations()
		wakeups.Notify(affected...)
	} else if !isMinimalLegacy || opt.Advisor != nil {
		wakeups.Notify(n.ID)
	}

	if affected, coalesced := wakeups.Drain(); len(affected) > 0 {
		_, eMap, _, _ := buildReportWithRunning(dir, *meta, store.Slots(), *staging, stats, *journal, opt.SortBy, opt.SortDesc, legacyMode, inFlight)
		if err := runAdvisorCycle(ctx, dir, meta, eMap, stats, journal, affected, coalesced, opt.Advisor); err != nil {
			return err
		}
		if opt.Faults.OnDynamicRevision > 0 && meta.Revision >= opt.Faults.OnDynamicRevision {
			_ = saveMeta(dir, *meta)
			return fmt.Errorf("%w: after dynamic revision %d", ErrInjectedCrash, meta.Revision)
		}
	}
	tr := meta.NodeTraces[n.ID]
	tr.Source = firstNonEmpty(opt.Source, tr.Source, n.Origin, meta.Policy.Origin, "tatrix")
	tr.WakeRef = firstNonEmpty(opt.WakeRef, meta.LastWakeRef, tr.WakeRef)
	tr.Revision = meta.Revision
	if r.Decision != "" {
		tr.Decision = r.Decision
	}
	tr.OperationID = op
	tr.ResultRef = receiptRef
	tr.ResultSummary = fmt.Sprintf("decision=%s receipt=%s", r.Decision, receiptRef)
	if rb := firstNonEmpty(r.RollbackRef, r.VerifiedFallback, n.RollbackPath, n.Fallback); rb != "" {
		tr.RollbackRef = rb
	}
	meta.NodeTraces[n.ID] = tr
	meta.SettledPostProcessed[n.ID] = true
	_ = saveMeta(dir, *meta)
	return nil
}

func reconcilePendingPostSettled(
	ctx context.Context,
	dir string,
	meta *persistentMeta,
	store *ada.DurableStore,
	rx *receiver,
	cas *CASStore,
	staging *StagingIndex,
	stats *StatsStore,
	journal *[]JournalEvent,
	opt *RunOptions,
	wakeups *wakeupQueue,
	nowFn func() time.Time,
	runStart time.Time,
	legacyMode bool,
) error {
	order, err := meta.Graph.Order()
	if err != nil {
		return err
	}
	slots := map[string]ada.OutboxSlot{}
	for _, s := range store.Slots() {
		if s.ActionKind == "" || s.ActionKind == "trial" {
			slots[s.SlotName] = s
		}
	}
	metaDirty := false
	for _, n := range order {
		slot, ok := slots[n.ID]
		if !ok {
			continue
		}
		isMinimalLegacy := legacyMode && n.Hypothesis == "" && n.Kind == ""
		if slot.Status == ada.SlotRejected {
			if _, has := meta.ReservedSpend[n.ID]; has {
				delete(meta.ReservedSpend, n.ID)
				metaDirty = true
			}
			continue
		}
		if slot.Status == ada.SlotPlanned || slot.Status == ada.SlotSending || slot.Status == ada.SlotHeld {
			if !isMinimalLegacy && n.ExpectedCostMillicents > 0 && meta.ReservedSpend[n.ID] != n.ExpectedCostMillicents {
				meta.ReservedSpend[n.ID] = n.ExpectedCostMillicents
				metaDirty = true
			}
			continue
		}
		if slot.Status != ada.SlotApplied || meta.SettledPostProcessed[n.ID] {
			continue
		}
		if err := handleAppliedResult(
			ctx, dir, meta, store, rx, cas, staging, stats, journal, wakeups,
			opt, nowFn, runStart, legacyMode, isMinimalLegacy,
			n, slot.OperationID, meta.InputPinsByNode[n.ID], nil,
		); err != nil {
			return err
		}
	}
	if metaDirty {
		if err := saveMeta(dir, *meta); err != nil {
			return err
		}
	}
	return nil
}

func (o RunOptions) hasExtendedBehavior() bool {
	return o.Advisor != nil || o.CodingAgent != nil || o.Verifier != nil || o.AutoAdoptWins ||
		o.SortBy != "" || o.SortDesc || o.Target != "" ||
		o.Faults != (CrashFault{}) || o.MaxConcurrency > 1 || o.ExternalJobs != nil
}

func openOrInitCampaign(
	dir string,
	g *Graph,
	evaluatorPin string,
	pol StandingAuthorization,
	checkSeedOnNew bool,
) (bool, persistentMeta, *ada.DurableStore, mater.Owner, error) {
	meta, exists, err := loadMeta(dir)
	if err != nil {
		return false, meta, nil, mater.Owner{}, err
	}
	raw, _ := json.Marshal(Graph{Campaign: g.Campaign, Nodes: g.Nodes, Edges: g.Edges})
	seedPin := mater.TupleDigest("ada.tatrix/v1", string(raw), evaluatorPin, gate.FariSourceDigest)

	var isNew bool
	var scope mater.Scope
	var totalBudget int64

	if !exists {
		isNew = true
		order, err := g.Order()
		if err != nil {
			return false, meta, nil, mater.Owner{}, err
		}
		rawOrder, _ := json.Marshal(Graph{Campaign: g.Campaign, Nodes: order})
		if len(g.Edges) == 0 && g.Policy == nil && g.Description == "" {
			seedPin = mater.TupleDigest("ada.tatrix/v1", string(rawOrder), evaluatorPin, gate.FariSourceDigest)
		}
		totalBudget = pol.MaxTotalBudgetSlots
		if totalBudget < int64(len(order)) {
			totalBudget = int64(len(order))
		}
		scope = mater.Scope{Tenant: "local", Application: "tatrix", Subject: seedPin, Kind: mater.Obligation}
		meta = persistentMeta{
			Version:      1,
			Campaign:     g.Campaign,
			EvaluatorPin: evaluatorPin,
			SeedPin:      seedPin,
			ScopeSubject: seedPin,
			TotalBudget:  totalBudget,
			Graph:        cloneGraph(*g),
			Policy:       pol,
		}
		ensureMetaMaps(&meta)
	} else {
		// If evaluatorPin changed, construct a differing scope Subject so ada.OpenDurableStore returns ErrScopeMismatch.
		subject := meta.ScopeSubject
		if evaluatorPin != "" && evaluatorPin != meta.EvaluatorPin {
			subject = mater.TupleDigest("ada.tatrix/v1", string(raw), evaluatorPin, gate.FariSourceDigest)
		}
		scope = mater.Scope{Tenant: "local", Application: "tatrix", Subject: subject, Kind: mater.Obligation}
		totalBudget = meta.TotalBudget
	}

	store, err := ada.OpenDurableStore(dir, scope, totalBudget)
	if err != nil {
		return false, meta, nil, mater.Owner{}, err
	}
	owner, err := store.BeginOwnership(scope)
	if err != nil {
		return false, meta, nil, mater.Owner{}, err
	}
	if isNew && checkSeedOnNew {
		if err := saveMeta(dir, meta); err != nil {
			_ = store.EndOwnership(owner)
			return false, meta, nil, mater.Owner{}, err
		}
	} else if isNew {
		if err := saveMeta(dir, meta); err != nil {
			_ = store.EndOwnership(owner)
			return false, meta, nil, mater.Owner{}, err
		}
	}
	return isNew, meta, store, owner, nil
}

func runAdvisorCycle(
	ctx context.Context,
	dir string,
	meta *persistentMeta,
	entryMap map[string]Entry,
	stats *StatsStore,
	journal *[]JournalEvent,
	affected []string,
	coalesced int,
	customAdvisor CogitamusAdvisor,
) error {
	snaps := map[string]NodeStatsSnapshot{}
	for _, id := range affected {
		s, _ := stats.Snapshot(id)
		snaps[id] = s
	}
	openCount := 0
	for _, e := range entryMap {
		if e.Status == "" || e.Status == "waiting" || e.Status == "held" {
			openCount++
		}
	}
	baseReq := cloneAdvisorRequest(AdvisorRequest{
		Campaign:        meta.Campaign,
		Revision:        meta.Revision,
		AffectedNodes:   affected,
		NodeStats:       snaps,
		LastEvalVersion: meta.LastEvalEvidence,
		EntryStates:     entryMap,
		Graph:           meta.Graph,
		SpendUsed:       committedSpendExcluding(*meta, ""),
		SpendCeiling:    meta.Policy.SharedSpendCeilingMillicents,
		OpenNodeCount:   openCount,
	})

	var dec AdvisorDecision
	var advErr error
	if customAdvisor != nil {
		dec, advErr = customAdvisor.Advise(ctx, cloneAdvisorRequest(baseReq))
		dec = cloneAdvisorDecision(dec)
	}
	if customAdvisor == nil || advErr != nil {
		dec, _ = (LocalFallbackAdvisor{}).Advise(ctx, cloneAdvisorRequest(baseReq))
		dec = cloneAdvisorDecision(dec)
		if advErr != nil {
			dec.AdvisorID = "cogitamus:local-fallback-on-error:" + advErr.Error()
		}
	}
	dec.CoalescedJobs = coalesced
	journalDec := cloneAdvisorDecision(dec)
	_ = appendJournal(dir, journal, JournalEvent{
		Kind:            "advisor",
		Detail:          fmt.Sprintf("%s evaluated %d affected node(s), coalesced=%d", dec.AdvisorID, len(affected), coalesced),
		AdvisorDecision: &journalDec,
	})

	outcome, err := ApplyRevisions(
		&meta.Graph,
		&meta.Policy,
		cloneEntryMap(entryMap),
		stats,
		meta.LastEvalEvidence,
		committedSpendExcluding(*meta, ""),
		0,
		meta.Revision+1,
		cloneRevisionActions(dec.Actions),
	)
	if err != nil {
		return err
	}
	for _, id := range affected {
		meta.LastEvalEvidence[id] = snaps[id].EvidenceVersion
	}
	for _, act := range outcome.Applied {
		if act.Kind == ActionRetire && act.TargetNodeID != "" {
			meta.RetiredNodes[act.TargetNodeID] = firstNonEmpty(act.Reason, "retired_by_advisor")
		}
	}
	if len(outcome.Added) > 0 || len(outcome.Retired) > 0 || len(outcome.Applied) > 0 {
		for _, a := range outcome.Applied {
			if a.Kind != ActionNoChange {
				meta.Revision++
				break
			}
		}
	}
	for _, id := range outcome.Added {
		meta.EntryWhy[id] = "advisor:" + dec.AdvisorID
		_ = appendJournal(dir, journal, JournalEvent{Kind: "revision", NodeID: id, Detail: "added dynamic node via " + dec.AdvisorID})
	}
	for _, id := range outcome.Retired {
		_ = appendJournal(dir, journal, JournalEvent{Kind: "revision", NodeID: id, Detail: "retired & quarantined via " + dec.AdvisorID})
	}
	for _, reason := range outcome.Reasons {
		_ = appendJournal(dir, journal, JournalEvent{Kind: "revision", Detail: "rejected revision: " + reason})
	}
	return nil
}

func buildReport(
	dir string,
	meta persistentMeta,
	slotsList []ada.OutboxSlot,
	staging StagingIndex,
	stats *StatsStore,
	journal []JournalEvent,
	sortBy string,
	desc bool,
	legacyMode bool,
) (Report, map[string]Entry, map[string]Input, error) {
	return buildReportWithRunning(dir, meta, slotsList, staging, stats, journal, sortBy, desc, legacyMode, nil)
}

func buildReportWithRunning(
	dir string,
	meta persistentMeta,
	slotsList []ada.OutboxSlot,
	staging StagingIndex,
	stats *StatsStore,
	journal []JournalEvent,
	sortBy string,
	desc bool,
	legacyMode bool,
	inFlight map[string]bool,
) (Report, map[string]Entry, map[string]Input, error) {
	order, err := meta.Graph.Order()
	if err != nil {
		return Report{}, nil, nil, err
	}
	slots := map[string]ada.OutboxSlot{}
	for _, s := range slotsList {
		if s.ActionKind == "" || s.ActionKind == "trial" {
			slots[s.SlotName] = s
		}
	}
	rx := &receiver{dir: dir, graph: &meta.Graph}
	usable := map[string]Input{}
	entryMap := map[string]Entry{}
	entries := make([]Entry, 0, len(order))
	nodeByID := map[string]Node{}
	for _, n := range order {
		nodeByID[n.ID] = n
	}

	for _, n := range order {
		e := Entry{
			ID:     n.ID,
			Status: "waiting",
		}
		if !legacyMode {
			e.Origin = firstNonEmpty(n.Origin, meta.Policy.Origin)
			e.Why = meta.EntryWhy[n.ID]
			e.NextAction = meta.EntryNextAction[n.ID]
			e.CandidatePin = meta.EntryCandidatePins[n.ID]
			e.SpendMillicents = meta.EntrySpend[n.ID]
		}
		specs, _ := meta.Graph.EdgesFor(n.ID)
		slot, started := slots[n.ID]

		if staleReason, isStale := staging.StaleNodes[n.ID]; isStale {
			e.Status = "stale"
			e.StaleReason = staleReason
			if started {
				e.OperationID = slot.OperationID
				if slot.Status == ada.SlotApplied {
					if r, ref, rErr := rx.read(slot.OperationID); rErr == nil && ref == slot.ReceiptRef {
						e.Result = &r
						e.Receipt = ref
					}
				}
			}
			entries = append(entries, e)
			entryMap[n.ID] = e
			continue
		}
		if retireReason, isRetired := meta.RetiredNodes[n.ID]; isRetired && !(started && slot.Status == ada.SlotApplied) {
			e.Status = "blocked"
			e.Why = "retired: " + retireReason
			e.NextAction = "quarantined"
			if started {
				e.OperationID = slot.OperationID
			}
			entries = append(entries, e)
			entryMap[n.ID] = e
			continue
		}

		for _, spec := range specs {
			parentEntry := entryMap[spec.From]
			_, ready, _, _ := CheckEdgeReady(spec, parentEntry, spec.RequiredWinTier == 0 || spec.SubstituteFallback != "")
			if !ready {
				e.Missing = append(e.Missing, spec.From)
			}
		}

		if len(e.Missing) > 0 && !started {
			entries = append(entries, e)
			entryMap[n.ID] = e
			continue
		}
		if started {
			e.OperationID = slot.OperationID
		}
		if inFlight != nil && inFlight[n.ID] {
			e.Status = "running"
			entries = append(entries, e)
			entryMap[n.ID] = e
			continue
		}
		if started && slot.Status == ada.SlotApplied {
			r, ref, x := rx.read(slot.OperationID)
			if x != nil {
				return Report{}, nil, nil, x
			}
			if ref != slot.ReceiptRef {
				return Report{}, nil, nil, fmt.Errorf("%s: changed receipt", n.ID)
			}
			status, sel, x := classify(n, r)
			if x != nil {
				return Report{}, nil, nil, x
			}
			e.Status = status
			e.Selection = sel
			e.Result = &r
			e.Receipt = ref
			if e.CandidatePin == "" && r.CandidatePin != "" {
				e.CandidatePin = r.CandidatePin
			}
			if e.CandidatePin != "" {
				if p, ok := staging.Pins[e.CandidatePin]; ok && p.Status == PinRolledBack {
					e.RollbackStatus = "rolled_back"
				}
			}
			if e.Selection != "" || status == "interface_ok" {
				usable[n.ID] = Input{
					ID:          n.ID,
					Selection:   e.Selection,
					Receipt:     ref,
					PinDigest:   e.CandidatePin,
					InterfaceOK: r.InterfaceOK || status == "selected" || status == "fallback" || status == "interface_ok",
					WinTier:     r.WinTier,
				}
			}
		} else if started {
			e.Status = "held"
		}
		entries = append(entries, e)
		entryMap[n.ID] = e
	}

	rep := Report{
		Campaign: meta.Campaign,
		Pin:      meta.SeedPin,
		Entries:  entries,
	}
	if !legacyMode || meta.Revision > 0 || meta.Paused || len(journal) > 1 || len(meta.Observations) > 0 || sortBy != "" {
		rep.Revision = meta.Revision
		rep.Paused = meta.Paused
		rep.PauseWhy = meta.PauseWhy
		ledger, tree, summary := RebuildLedgerAndTree(meta.Graph, entryMap, staging, stats, journal, sortBy, desc)
		rep.Ledger = &ledger
		rep.LiveTree = tree
		rep.Portfolio = &summary
	}
	return rep, entryMap, usable, nil
}
