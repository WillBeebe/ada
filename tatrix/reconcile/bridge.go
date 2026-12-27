package reconcile

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/ada"
	tatrixadapter "github.com/WillBeebe/ada/adapters/tatrix"
	coretatrix "github.com/WillBeebe/ada/tatrix"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/trigger"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
)

const defaultMaxCatchUpFacts = 512

var (
	// ErrStaleRuntimeEpoch indicates an event or rollout carries a stale runtime_epoch
	// relative to the pinned Nectere rollout ledger epoch.
	ErrStaleRuntimeEpoch = errors.New("tatrix-reconcile: stale runtime_epoch")
	// ErrUnknownOperationAmbiguous indicates an unknown or interrupted operation
	// could not be resolved safely without durable deduplication and was held.
	ErrUnknownOperationAmbiguous = errors.New("tatrix-reconcile: unknown operation held on ambiguous state")
)

// UnknownOpLookupFn checks downstream execution state before any retry is attempted.
type UnknownOpLookupFn func(ctx context.Context, opID string) (effect.Lookup, ada.DeliveryReceipt, error)

// UnknownOpSendFn executes a single external operation on Ada ObligationHost Dispatch/Retry.
type UnknownOpSendFn func(ctx context.Context, slot ada.OutboxSlot) (ada.DeliveryReceipt, error)

// ObservationDecoderFn resolves structured JobObservations for a durable Eventum fact.
type ObservationDecoderFn func(ctx context.Context, fact trigger.FactRecord) ([]coretatrix.JobObservation, bool, error)

// BridgeConfig configures an Ada-owned Eventum-Tatrix reconciliation Bridge.
type BridgeConfig struct {
	CampaignDir        string
	CampaignID         string
	Namespace          string
	ConsumerID         string
	TriggerPort        trigger.LocalPort
	EventumDBPath      string
	AllowedSources     []string
	FeedConsumer       *tatrixadapter.FeedConsumer
	RolloutCoordinator *tatrixadapter.RolloutCoordinator
	Ledger             *tatrixadapter.RolloutLedgerStore
	Trial              coretatrix.Trial
	RunOptions         coretatrix.RunOptions
	UnknownOpLookup    UnknownOpLookupFn
	UnknownOpSend      UnknownOpSendFn
	DurableDedup       bool
	ObservationDecoder ObservationDecoderFn
	DefaultNodeID      string
	ExperimentToNode   map[string]string
	MaxCatchUpFacts    int
	Clock              contract.Clock
	Now                func() time.Time
}

// Bridge coordinates Eventum triggers (T02), standalone offline evaluators (T03),
// and managed Nectere rollouts (T04) through existing Tatrix and Ada ObligationHost state.
type Bridge struct {
	mu           sync.Mutex
	campaignDir  string
	campaignID   string
	namespace    string
	consumerID   string
	port         trigger.LocalPort
	ownsPort     bool
	exec         *WakeExecutor
	feed         *tatrixadapter.FeedConsumer
	coord        *tatrixadapter.RolloutCoordinator
	ledger       *tatrixadapter.RolloutLedgerStore
	trial        coretatrix.Trial
	runOpts      coretatrix.RunOptions
	opLookup     UnknownOpLookupFn
	opSend       UnknownOpSendFn
	durableDedup bool
	obsDecoder   ObservationDecoderFn
	defaultNode  string
	expToNode    map[string]string
	maxCatchUp   int
	clock        contract.Clock
	nowFn        func() time.Time
}

// OpenBridge constructs a Bridge and opens an Eventum LocalPort (trigger.OpenLocal)
// wired directly to Bridge.WakeExecutor when TriggerPort is nil.
func OpenBridge(ctx context.Context, cfg BridgeConfig) (*Bridge, error) {
	b, err := newBridgeSkeleton(cfg)
	if err != nil {
		return nil, err
	}
	if cfg.TriggerPort != nil {
		b.port = cfg.TriggerPort
		return b, nil
	}
	if strings.TrimSpace(cfg.EventumDBPath) == "" {
		return nil, errors.New("tatrix-reconcile: either TriggerPort or EventumDBPath is required")
	}
	port, err := trigger.OpenLocal(ctx, trigger.LocalConfig{
		DBPath:         cfg.EventumDBPath,
		Namespace:      b.namespace,
		Executor:       b.exec,
		AllowedSources: cfg.AllowedSources,
		Clock:          b.clock,
	})
	if err != nil {
		return nil, err
	}
	b.port = port
	b.ownsPort = true
	return b, nil
}

// NewBridge attaches a Bridge to an already-opened trigger.LocalPort (or nil for offline inspection).
// Callers passing an external LocalPort should register b.WakeExecutor() as its Executor.
func NewBridge(cfg BridgeConfig) (*Bridge, error) {
	b, err := newBridgeSkeleton(cfg)
	if err != nil {
		return nil, err
	}
	b.port = cfg.TriggerPort
	return b, nil
}

func newBridgeSkeleton(cfg BridgeConfig) (*Bridge, error) {
	dir := strings.TrimSpace(cfg.CampaignDir)
	if dir == "" {
		return nil, errors.New("tatrix-reconcile: CampaignDir is required")
	}
	ns := strings.TrimSpace(cfg.Namespace)
	if ns == "" {
		ns = trigger.DefaultNamespace
	}
	consumerID := strings.TrimSpace(cfg.ConsumerID)
	if consumerID == "" {
		consumerID = "tatrix-bridge"
	}
	clk := cfg.Clock
	if clk == nil {
		clk = contract.SystemClock{}
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return clk.Now().UTC() }
	}
	ledger := cfg.Ledger
	if ledger == nil {
		if cfg.RolloutCoordinator != nil && cfg.RolloutCoordinator.Ledger() != nil {
			ledger = cfg.RolloutCoordinator.Ledger()
		} else {
			l, err := tatrixadapter.NewRolloutLedgerStore(dir)
			if err != nil {
				return nil, err
			}
			ledger = l
		}
	}
	maxFacts := cfg.MaxCatchUpFacts
	if maxFacts <= 0 {
		maxFacts = defaultMaxCatchUpFacts
	}
	expMap := make(map[string]string, len(cfg.ExperimentToNode))
	for k, v := range cfg.ExperimentToNode {
		expMap[k] = v
	}
	b := &Bridge{
		campaignDir:  dir,
		campaignID:   strings.TrimSpace(cfg.CampaignID),
		namespace:    ns,
		consumerID:   consumerID,
		feed:         cfg.FeedConsumer,
		coord:        cfg.RolloutCoordinator,
		ledger:       ledger,
		trial:        cfg.Trial,
		runOpts:      cfg.RunOptions,
		opLookup:     cfg.UnknownOpLookup,
		opSend:       cfg.UnknownOpSend,
		durableDedup: cfg.DurableDedup,
		obsDecoder:   cfg.ObservationDecoder,
		defaultNode:  firstNonEmpty(cfg.DefaultNodeID, "baseline"),
		expToNode:    expMap,
		maxCatchUp:   maxFacts,
		clock:        clk,
		nowFn:        nowFn,
	}
	b.exec = newWakeExecutor(b)
	return b, nil
}

// Close closes the underlying Eventum LocalPort when owned by Bridge.
func (b *Bridge) Close() error {
	if b.ownsPort && b.port != nil {
		return b.port.Close()
	}
	return nil
}

// WakeExecutor returns the Eventum contract.Executor bound to this Bridge.
func (b *Bridge) WakeExecutor() *WakeExecutor {
	return b.exec
}

// TriggerPort returns the Eventum LocalPort bound to this Bridge.
func (b *Bridge) TriggerPort() trigger.LocalPort {
	return b.port
}

// CampaignID returns the configured campaign ID, lazily reading tatrix_state.json if needed.
func (b *Bridge) CampaignID() string {
	if b.campaignID != "" {
		return b.campaignID
	}
	snap, err := coretatrix.InspectCampaignSnapshot(context.Background(), b.campaignDir)
	if err == nil && snap.Campaign != "" {
		return snap.Campaign
	}
	return ""
}

// SourceFactSubmission submits one input fact (and optional JobObservations from a
// non-replayable source) cleanly into Step 1 persistence before acknowledging.
type SourceFactSubmission struct {
	Fact         FactInput
	Observations []coretatrix.JobObservation
	DeferWake    bool
	DrainNow     bool
	Principal    string
}

// PersistResult confirms Step 1 durable intake + Eventum persistence prior to ack.
type PersistResult struct {
	FactReceipt   trigger.FactReceipt
	IntakeReceipt *ada.IntakeRecord
	ExcludedKind  string
	PublishDrain  *trigger.DrainOutcome
}

// PersistSourceFact executes Step 1: persists observations or filtered markers in
// Ada's existing DurableStore (before acking any non-replayable source) and persists
// the strict Eventum ExperimentFact under a stable namespaced identity.
func (b *Bridge) PersistSourceFact(ctx context.Context, sub SourceFactSubmission) (PersistResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if b.port == nil {
		return PersistResult{}, errors.New("tatrix-reconcile: TriggerPort is required")
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	var (
		intakePtr *ada.IntakeRecord
		recRef    = sub.Fact.RecordRef
		dig       = sub.Fact.PayloadDigest
		excluded  string
	)
	obsToStore := slices.Clone(sub.Observations)
	if sk := strings.TrimSpace(sub.Fact.SourceKind); sk != "" && !tatrixadapter.IsAllowedProductSourceKind(sk) {
		excluded = strings.ToLower(sk)
		obsToStore = nil // Strip non-product feedback fail-closed before durable intake.
	}

	if len(obsToStore) > 0 || sub.Fact.SourceKind != "" {
		snap, err := coretatrix.InspectCampaignSnapshot(ctx, b.campaignDir)
		if err == nil {
			epoch := int64(0)
			if sub.Fact.RuntimeEpoch != nil {
				epoch = *sub.Fact.RuntimeEpoch
			}
			scope := mater.Scope{Tenant: "local", Application: "tatrix", Subject: snap.ScopeSubject, Kind: mater.Obligation}
			rk, binding, spec, computedDig, mErr := makeObservationIntakeSpec(
				scope, sub.Fact.CampaignID, sub.Fact.Source, sub.Fact.LocalKey,
				sub.Fact.SourceKind, sub.Fact.NodeID, sub.Fact.GraphRevision, epoch, obsToStore,
			)
			if mErr != nil {
				return PersistResult{}, mErr
			}
			if recRef == "" {
				recRef = computedDigString(spec.InputDigest)
			}
			if dig == "" {
				dig = computedDig
			}
			store, oErr := ada.OpenDurableStore(b.campaignDir, scope, snap.TotalBudget)
			if oErr != nil {
				return PersistResult{}, oErr
			}
			_, intakeRec, iErr := store.Intake(rk, binding, spec)
			if iErr != nil {
				return PersistResult{}, iErr
			}
			intakePtr = &intakeRec
			recRef = intakeRec.KeyDigest
		}
	}

	in := sub.Fact
	in.RecordRef = recRef
	in.PayloadDigest = dig
	if in.OccurredAt.IsZero() {
		in.OccurredAt = b.nowFn()
	}
	ev, _, err := BuildFact(b.namespace, in)
	if err != nil {
		return PersistResult{}, err
	}

	var opts []trigger.PublishOption
	if sub.DeferWake {
		opts = append(opts, trigger.WithDeferWake(true))
	}
	if strings.TrimSpace(sub.Principal) != "" {
		opts = append(opts, trigger.WithPrincipal(sub.Principal))
	}

	if sub.DrainNow && !sub.DeferWake {
		b.mu.Unlock()
		pubOut, err := b.port.PublishFact(ctx, ev, opts...)
		b.mu.Lock()
		if err != nil {
			return PersistResult{IntakeReceipt: intakePtr, ExcludedKind: excluded}, err
		}
		return PersistResult{
			FactReceipt:   pubOut.Fact,
			IntakeReceipt: intakePtr,
			ExcludedKind:  excluded,
			PublishDrain:  &pubOut.Drain,
		}, nil
	}

	fr, err := b.port.RecordFact(ctx, ev, opts...)
	if err != nil {
		return PersistResult{IntakeReceipt: intakePtr, ExcludedKind: excluded}, err
	}
	return PersistResult{
		FactReceipt:   fr,
		IntakeReceipt: intakePtr,
		ExcludedKind:  excluded,
	}, nil
}

// WakeRequest identifies a wake window delivered by Eventum or startup catch-up.
type WakeRequest struct {
	CampaignID          string
	SinceSeq            uint64
	ThroughSeq          uint64
	GraphRevision       int64
	HasGraphRevision    bool
	WakeGeneration      uint64
	WakeEffectKey       contract.Key
	WakeRunKey          contract.Key
	PollFeed            bool
	ExpectedRuntimeEp   int64
	GapHoldBeforeSeq    uint64
	SkipDispatch        bool
	DispatchOnRevExact  *uint64
	ExplicitDispatchSet []string
}

// WakeOutcome reports every state transition committed during a single ReconcileWake pass.
type WakeOutcome struct {
	CampaignID           string
	CampaignRevision     uint64
	WakeGeneration       uint64
	WakeRef              string
	FactsRead            int
	CoalescedDrained     int
	ImportedObservations int
	FilteredCount        int
	FilteredByKind       map[string]int
	AffectedNodes        []string
	DispatchedNodes      []string
	ReconciledOps        []ada.ReconcileOutcome
	HeldSlots            int
	Paused               bool
	OldRevisionBlocked   bool
	EpochMismatchCount   int
	CursorHeldByGaps     bool
	DrainedThroughSeq    uint64
	AckReceipt           string
	FeedPoll             *tatrixadapter.PollResult
}

// ReconcileWake executes Steps 2 through 5 atomically under single-campaign writer lock:
// re-read live Tatrix + epoch + pause state -> reconcile open/unknown outbox ops ->
// drain all undrained facts -> product filter & dedup import -> evaluate affected nodes
// at current revision -> persist trace & receipt -> acknowledge Eventum through safe seq.
func (b *Bridge) ReconcileWake(ctx context.Context, req WakeRequest) (WakeOutcome, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	snap, err := coretatrix.InspectCampaignSnapshot(ctx, b.campaignDir)
	if err != nil {
		return WakeOutcome{}, err
	}
	campaignID := firstNonEmpty(req.CampaignID, snap.Campaign, b.campaignID)
	if b.campaignID == "" && campaignID != "" {
		b.campaignID = campaignID
	}

	wakeRef := fmt.Sprintf("wake:gen=%d:seq=%d->%d", req.WakeGeneration, req.SinceSeq, req.ThroughSeq)
	if req.WakeEffectKey != "" {
		ek := string(req.WakeEffectKey)
		if len(ek) > 12 {
			ek = ek[:12]
		}
		wakeRef += ":eff=" + ek
	}

	out := WakeOutcome{
		CampaignID:       campaignID,
		CampaignRevision: snap.Revision,
		WakeGeneration:   req.WakeGeneration,
		WakeRef:          wakeRef,
		Paused:           snap.Paused,
		FilteredByKind:   map[string]int{},
	}

	// Step 4 pre-pass: look up any open/unknown SlotSending operations BEFORE considering new work or retries.
	reconciledOps, heldCount, rErr := b.reconcileOpenObligationsLocked(ctx, snap)
	if rErr != nil {
		return out, rErr
	}
	out.ReconciledOps = reconciledOps
	out.HeldSlots = heldCount

	// Step 2 & 3: Drain ALL outstanding Eventum facts past SinceSeq (including trailing facts on coalesced wakes).
	var (
		facts         []trigger.FactRecord
		allObs        []coretatrix.JobObservation
		affectedSet   = map[string]struct{}{}
		sourcesByNode = map[string]string{}
		maxHandledSeq = req.SinceSeq
		journalEvents []coretatrix.JournalEvent
		traces        = map[string]coretatrix.NodeTraceRecord{}
	)

	if b.port != nil {
		facts, err = b.port.ReadCampaignFacts(ctx, campaignID, req.SinceSeq, b.maxCatchUp)
		if err != nil {
			return out, err
		}
	}
	out.FactsRead = len(facts)
	if len(facts) > 1 {
		out.CoalescedDrained = len(facts)
	}

	scope := mater.Scope{Tenant: "local", Application: "tatrix", Subject: snap.ScopeSubject, Kind: mater.Obligation}
	store, err := ada.OpenDurableStore(b.campaignDir, scope, snap.TotalBudget)
	if err != nil {
		return out, err
	}

	var prevFactSeq uint64 = req.SinceSeq
	for _, fr := range facts {
		seq := fr.Record.Seq
		if req.GapHoldBeforeSeq > 0 && seq >= req.GapHoldBeforeSeq {
			out.CursorHeldByGaps = true
			break
		}
		if unresolved, ok := fr.Fact.Extra["unresolved_gap"].(bool); ok && unresolved {
			resolved, gErr := b.isGapFactResolvedLocked(ctx, campaignID, fr)
			if gErr != nil {
				return out, gErr
			}
			if !resolved {
				out.CursorHeldByGaps = true
				break
			}
		}
		if b.feed != nil && seq > prevFactSeq+1 && req.GapHoldBeforeSeq > 0 {
			out.CursorHeldByGaps = true
			break
		}
		prevFactSeq = seq

		// Step 3: preserve strict product-only isolation; record excluded kinds durably before ack.
		if sk := strings.TrimSpace(fr.Fact.SourceKind); sk != "" && !tatrixadapter.IsAllowedProductSourceKind(sk) {
			kind := strings.ToLower(sk)
			out.FilteredCount++
			out.FilteredByKind[kind]++
			journalEvents = append(journalEvents, coretatrix.JournalEvent{
				Kind:   "filtered",
				NodeID: fr.Fact.NodeID,
				Detail: fmt.Sprintf("excluded non-product source_kind=%s source=%s id=%s seq=%d wake=%s", kind, fr.Fact.Source, fr.Fact.ID, seq, wakeRef),
			})
			if seq > maxHandledSeq {
				maxHandledSeq = seq
			}
			continue
		}

		var factObs []coretatrix.JobObservation
		if b.obsDecoder != nil {
			decoded, ok, dErr := b.obsDecoder(ctx, fr)
			if dErr != nil {
				return out, dErr
			}
			if ok {
				factObs = append(factObs, decoded...)
			}
		}
		if len(factObs) == 0 {
			loaded, lErr := b.loadIntakeObservations(store, fr.Fact.RecordRef)
			if lErr != nil {
				return out, lErr
			}
			factObs = append(factObs, loaded...)
		}

		// Apply runtime epoch guard on fact/observations against pinned ledger epoch.
		if fr.Fact.NodeID != "" && fr.Fact.RuntimeEpoch != nil && *fr.Fact.RuntimeEpoch > 0 && b.ledger != nil {
			recs, _ := b.ledger.FindByNode(campaignID, fr.Fact.NodeID)
			for _, rec := range recs {
				if pinned := b.ledger.PinnedEpochForExperiment(rec.ExperimentID); pinned > 0 && *fr.Fact.RuntimeEpoch != pinned {
					out.EpochMismatchCount++
					for i := range factObs {
						if !slices.Contains(factObs[i].MissingTelemetry, "runtime_epoch_mismatch") {
							factObs[i].MissingTelemetry = append(factObs[i].MissingTelemetry, "runtime_epoch_mismatch")
						}
					}
				}
			}
		}

		// Double-check every observation cohort/metadata stays safe and attributed to its original node assignment.
		for _, obs := range factObs {
			if obs.NodeID == "" && fr.Fact.NodeID != "" {
				obs.NodeID = fr.Fact.NodeID
			}
			if obs.NodeID != "" {
				affectedSet[obs.NodeID] = struct{}{}
				sourcesByNode[obs.NodeID] = firstNonEmpty(fr.Fact.Source, sourcesByNode[obs.NodeID])
			}
			allObs = append(allObs, obs)
		}
		if fr.Fact.NodeID != "" {
			affectedSet[fr.Fact.NodeID] = struct{}{}
			sourcesByNode[fr.Fact.NodeID] = firstNonEmpty(fr.Fact.Source, sourcesByNode[fr.Fact.NodeID])
		}
		if seq > maxHandledSeq {
			maxHandledSeq = seq
		}
	}

	// Step 3 (Nectere completion feed): advance feed cursor ONLY after durable import/filtered disposition and zero open gaps.
	if b.feed != nil && req.PollFeed {
		pr, fErr := b.feed.PollOnce(ctx)
		if fErr != nil {
			return out, fErr
		}
		out.FeedPoll = &pr
		out.ImportedObservations += pr.ImportedCount
		out.FilteredCount += pr.FilteredCount
		out.EpochMismatchCount += pr.EpochMismatchCount
		for k, v := range pr.FilteredByKind {
			out.FilteredByKind[k] += v
		}
		if pr.CursorHeldByGaps {
			out.CursorHeldByGaps = true
		}
	}

	// Step 3: Durably ingest Eventum-linked observations (allowed even when campaign is Paused!).
	if len(allObs) > 0 {
		importOpts := b.runOpts
		importOpts.WakeRef = wakeRef
		importOpts.Source = firstPrimarySource(facts)
		rep, advAffected, iErr := coretatrix.ImportEvidenceWithAffected(ctx, b.campaignDir, allObs, importOpts)
		if iErr != nil {
			return out, iErr
		}
		out.ImportedObservations += len(allObs)
		out.CampaignRevision = rep.Revision
		for _, id := range advAffected {
			affectedSet[id] = struct{}{}
		}
	}

	// Collect affected node list + direct children whose readiness may now have unblocked.
	affectedList := make([]string, 0, len(affectedSet))
	for id := range affectedSet {
		affectedList = append(affectedList, id)
	}
	slices.Sort(affectedList)
	closure := expandAffectedClosure(snap.Graph, affectedList, req.ExplicitDispatchSet)
	out.AffectedNodes = closure

	// Record durable source/wake trace markers for affected nodes prior to dispatch/ack.
	for _, id := range affectedList {
		traces[id] = coretatrix.NodeTraceRecord{
			Source:   firstNonEmpty(sourcesByNode[id], firstPrimarySource(facts), "eventum"),
			WakeRef:  wakeRef,
			Revision: out.CampaignRevision,
		}
	}
	if len(journalEvents) > 0 || len(traces) > 0 || wakeRef != "" {
		journalEvents = append(journalEvents, coretatrix.JournalEvent{
			Kind:   "wake",
			Detail: fmt.Sprintf("%s facts=%d imported=%d filtered=%d paused=%v gaps=%v", wakeRef, out.FactsRead, out.ImportedObservations, out.FilteredCount, snap.Paused, out.CursorHeldByGaps),
		})
		if err := coretatrix.RecordBridgeTrace(ctx, b.campaignDir, wakeRef, traces, journalEvents); err != nil {
			return out, err
		}
	}

	// Step 2 & 4: Check Pause & Old Revision guards BEFORE evaluating/dispatching any trial.
	reloaded, err := coretatrix.InspectCampaignSnapshot(ctx, b.campaignDir)
	if err != nil {
		return out, err
	}
	out.CampaignRevision = reloaded.Revision
	out.Paused = reloaded.Paused

	dispatchRev := reloaded.Revision
	if req.DispatchOnRevExact != nil && *req.DispatchOnRevExact != reloaded.Revision {
		out.OldRevisionBlocked = true
		return out, fmt.Errorf("%w: wake/request revision %d != current revision %d", coretatrix.ErrStaleRevision, *req.DispatchOnRevExact, reloaded.Revision)
	}
	if (req.HasGraphRevision || req.GraphRevision > 0) && req.GraphRevision >= 0 && uint64(req.GraphRevision) < reloaded.Revision {
		// Stale-revision wake must NOT dispatch old work (delayed evidence above was still deduplicated safely).
		out.OldRevisionBlocked = true
		journalEvents = []coretatrix.JournalEvent{{
			Kind:   "revision",
			Detail: fmt.Sprintf("old_revision_dispatch_blocked wake_rev=%d current_rev=%d wake=%s", req.GraphRevision, reloaded.Revision, wakeRef),
		}}
		_ = coretatrix.RecordBridgeTrace(ctx, b.campaignDir, wakeRef, nil, journalEvents)
	}

	if !snap.Paused && !reloaded.Paused && !req.SkipDispatch && !out.OldRevisionBlocked && !out.CursorHeldByGaps && b.trial != nil && (len(closure) > 0 || len(facts) > 0) {
		runOpts := b.runOpts
		runOpts.ExpectedRevision = &dispatchRev
		runOpts.AffectedNodes = closure
		runOpts.WakeRef = wakeRef
		if len(sourcesByNode) > 0 && len(closure) == 1 {
			runOpts.Source = sourcesByNode[closure[0]]
		}

		repBefore := slotsAppliedMap(reloaded.Slots)
		repAfter, runErr := coretatrix.RunWithOptions(ctx, b.campaignDir, reloaded.Graph, reloaded.EvaluatorPin, b.trial, runOpts)
		if runErr != nil {
			if errors.Is(runErr, coretatrix.ErrCampaignPaused) {
				out.Paused = true
			} else if errors.Is(runErr, coretatrix.ErrStaleRevision) {
				out.OldRevisionBlocked = true
			} else {
				return out, runErr
			}
		} else {
			out.CampaignRevision = repAfter.Revision
			for _, e := range repAfter.Entries {
				if e.OperationID != "" && repBefore[e.ID] != e.OperationID {
					out.DispatchedNodes = append(out.DispatchedNodes, e.ID)
				}
			}
		}
	}

	// Step 5: Acknowledge Eventum only against a durable committed receipt up to maxHandledSeq (never across unresolved gap).
	out.DrainedThroughSeq = maxHandledSeq
	if b.port != nil && maxHandledSeq > req.SinceSeq {
		dig := digestWakeOutcome(out)
		receipt := trigger.FormatAckReceipt(maxHandledSeq, "tatrix-"+string(dig)[:12])
		out.AckReceipt = receipt
		if _, aErr := b.port.AcknowledgeCampaign(ctx, campaignID, maxHandledSeq, receipt); aErr != nil {
			return out, aErr
		}
	}
	if len(out.FilteredByKind) == 0 {
		out.FilteredByKind = nil
	}
	return out, nil
}

// ReconcileUnknownOperation inspects Ada's durable outbox and queries downstream
// status BEFORE considering any retry, settling known results or holding on
// ambiguous state without durable deduplication.
func (b *Bridge) ReconcileUnknownOperation(ctx context.Context, opID string) (ada.ReconcileOutcome, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	opID = strings.TrimSpace(opID)
	if opID == "" {
		return ada.ReconcileOutcome{}, errors.New("tatrix-reconcile: operation_id is required")
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	snap, err := coretatrix.InspectCampaignSnapshot(ctx, b.campaignDir)
	if err != nil {
		return ada.ReconcileOutcome{}, err
	}
	rx := &bridgeReceiver{bridge: b, campaignDir: b.campaignDir}

	// First look for matching slot in Ada's existing DurableStore outbox.
	foundSending := false
	var foundSlot *ada.OutboxSlot
	slotsByOp := make(map[string]ada.OutboxSlot, len(snap.Slots))
	for i := range snap.Slots {
		slotsByOp[snap.Slots[i].OperationID] = snap.Slots[i]
		if snap.Slots[i].OperationID == opID {
			s := snap.Slots[i]
			foundSlot = &s
			if s.Status == ada.SlotSending {
				foundSending = true
			}
		}
	}
	rx.slotsByOp = slotsByOp

	// Unknown operation NOT in local outbox: MUST look up downstream before ever considering a retry.
	if foundSlot == nil {
		lookup, rcpt, lErr := rx.Lookup(ctx, opID)
		disp := effect.Recover(lookup, effect.Replay{
			GateCurrent:          true,
			DurableDeduplication: rx.DurableDeduplication(),
		})
		out := ada.ReconcileOutcome{
			OperationID: opID,
			Lookup:      lookup,
			Disposition: disp,
			ReceiptRef:  rcpt.ReceiptRef,
		}
		if lookup == effect.Applied {
			out.Status = ada.SlotApplied
		} else if disp == effect.Hold || lErr != nil || lookup == effect.Uncertain {
			out.Status = ada.SlotHeld
			_ = coretatrix.RecordBridgeTrace(ctx, b.campaignDir, snap.LastWakeRef, nil, []coretatrix.JournalEvent{{
				Kind:   "reconcile",
				Detail: fmt.Sprintf("unknown_op_held op=%s lookup=%s disp=%s dedup=%v", opID, lookup, disp, rx.DurableDeduplication()),
			}})
			return out, ErrUnknownOperationAmbiguous
		}
		return out, nil
	}

	if foundSlot.Status == ada.SlotApplied {
		return ada.ReconcileOutcome{
			OperationID: opID,
			Lookup:      effect.Applied,
			Disposition: effect.RecordApplied,
			Status:      ada.SlotApplied,
			ReceiptRef:  foundSlot.ReceiptRef,
		}, nil
	}
	if !foundSending {
		return ada.ReconcileOutcome{
			OperationID: opID,
			Lookup:      effect.Uncertain,
			Disposition: foundSlot.LastDisposition,
			Status:      foundSlot.Status,
			ReceiptRef:  foundSlot.ReceiptRef,
		}, nil
	}

	scope := mater.Scope{Tenant: "local", Application: "tatrix", Subject: snap.ScopeSubject, Kind: mater.Obligation}
	store, err := ada.OpenDurableStore(b.campaignDir, scope, snap.TotalBudget)
	if err != nil {
		return ada.ReconcileOutcome{}, err
	}
	owner, err := store.BeginOwnership(scope)
	if err != nil {
		return ada.ReconcileOutcome{}, err
	}
	defer func() { err = errors.Join(err, store.EndOwnership(owner)) }()

	rx.slotsByOp = slotsMapFromStore(store)
	if foundSlot != nil && foundSlot.ActionKind == actionManagedRollout && b.coord != nil {
		rx.forceDedup = true
	}
	host, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:        store,
		Manifest:     obligationManifest(snap.ScopeSubject),
		Receiver:     rx,
		ModelVersion: snap.ScopeSubject,
	})
	if err != nil {
		return ada.ReconcileOutcome{}, err
	}
	outcomes, err := host.ReconcileSending(ctx, true)
	if err != nil {
		return ada.ReconcileOutcome{}, err
	}
	for _, o := range outcomes {
		if o.OperationID == opID {
			_ = coretatrix.RecordBridgeTrace(ctx, b.campaignDir, snap.LastWakeRef, map[string]coretatrix.NodeTraceRecord{
				foundSlot.SlotName: {
					OperationID: opID,
					ResultRef:   o.ReceiptRef,
					Revision:    snap.Revision,
				},
			}, []coretatrix.JournalEvent{{
				Kind:   "reconcile",
				NodeID: foundSlot.SlotName,
				Detail: fmt.Sprintf("op=%s lookup=%s disposition=%s status=%s receipt=%s", opID, o.Lookup, o.Disposition, o.Status, o.ReceiptRef),
			}})
			return o, nil
		}
	}
	return ada.ReconcileOutcome{OperationID: opID, Lookup: effect.Uncertain, Disposition: effect.Hold, Status: ada.SlotHeld}, nil
}

// DispatchManagedLaunch reserves spend and commits an Ada ObligationHost slot
// BEFORE invoking RolloutCoordinator.LaunchExperiment so traffic mutations stay
// bounded to Nectere while outbox recovery/receipts belong to Ada/Tatrix.
// DispatchAtRevision explicitly evaluates affectedNodes under an expected Tatrix
// campaign revision, refusing stale revisions with coretatrix.ErrStaleRevision.
func (b *Bridge) DispatchAtRevision(ctx context.Context, expectedRev uint64, affectedNodes []string) (coretatrix.Report, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if b.trial == nil {
		return coretatrix.Report{}, errors.New("tatrix-reconcile: Trial is required to dispatch nodes")
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	snap, err := coretatrix.InspectCampaignSnapshot(ctx, b.campaignDir)
	if err != nil {
		return coretatrix.Report{}, err
	}
	runOpts := b.runOpts
	runOpts.ExpectedRevision = &expectedRev
	runOpts.AffectedNodes = slices.Clone(affectedNodes)
	return coretatrix.RunWithOptions(ctx, b.campaignDir, snap.Graph, snap.EvaluatorPin, b.trial, runOpts)
}

func (b *Bridge) DispatchManagedLaunch(ctx context.Context, nodeID string, req tatrixadapter.LaunchRequest, expectedRev *uint64) (res tatrixadapter.LaunchResult, opID string, launchErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if b.coord == nil {
		return tatrixadapter.LaunchResult{}, "", errors.New("tatrix-reconcile: RolloutCoordinator is required for managed launch")
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	snap, err := coretatrix.InspectCampaignSnapshot(ctx, b.campaignDir)
	if err != nil {
		return tatrixadapter.LaunchResult{}, "", err
	}
	if snap.Paused {
		return tatrixadapter.LaunchResult{}, "", coretatrix.ErrCampaignPaused
	}
	if expectedRev != nil && *expectedRev != snap.Revision {
		return tatrixadapter.LaunchResult{}, "", fmt.Errorf("%w: launch revision %d != current revision %d", coretatrix.ErrStaleRevision, *expectedRev, snap.Revision)
	}

	req.Campaign = firstNonEmpty(req.Campaign, snap.Campaign)
	req.NodeID = firstNonEmpty(req.NodeID, nodeID)
	expID := strings.TrimSpace(req.ExperimentID)
	if expID == "" {
		expID = tatrixadapter.ExperimentKey(req.Campaign, req.NodeID, req.HypothesisVersion, req.CandidateDigest, req.BaselineDigest)
		req.ExperimentID = expID
	}

	payloadBytes, _ := json.Marshal(req)
	sum := sha256.Sum256(payloadBytes)
	inputDig := hex.EncodeToString(sum[:])

	scope := mater.Scope{Tenant: "local", Application: "tatrix", Subject: snap.ScopeSubject, Kind: mater.Obligation}
	store, err := ada.OpenDurableStore(b.campaignDir, scope, snap.TotalBudget)
	if err != nil {
		return tatrixadapter.LaunchResult{}, "", err
	}

	managedRx := &managedLaunchReceiver{
		coord: b.coord,
		req:   req,
		out:   &res,
	}
	host, err := ada.NewObligationHost(ada.ObligationConfig{
		Store:        store,
		Manifest:     obligationManifest(snap.ScopeSubject),
		Receiver:     managedRx,
		ModelVersion: snap.ScopeSubject,
	})
	if err != nil {
		return tatrixadapter.LaunchResult{}, "", err
	}

	rk := mater.RequestKey{
		Scope:      scope,
		AuthSource: b.consumerID,
		RequestID:  expID,
	}
	binding := mater.RequestBinding{
		Destination:  "nectere:" + expID,
		Conversation: req.Campaign,
		Purpose:      "experiment",
		BodyDigest:   inputDig,
	}
	if _, _, sErr := host.Submit(rk, binding, ada.IntakeSpec{
		SlotName:    "managed:" + req.NodeID,
		ActionKind:  actionManagedRollout,
		Payload:     string(payloadBytes),
		MaxCost:     1,
		InputDigest: inputDig,
	}); sErr != nil {
		return tatrixadapter.LaunchResult{}, "", sErr
	}

	owner, err := store.BeginOwnership(scope)
	if err != nil {
		return tatrixadapter.LaunchResult{}, "", err
	}
	defer func() { launchErr = errors.Join(launchErr, store.EndOwnership(owner)) }()

	proof := mater.NewPurposeProof(scope, "experiment", inputDig)
	alreadyApplied := false
	var plannedOrSendingOp string
	for _, existing := range store.Slots() {
		if existing.SlotName == "managed:"+req.NodeID && existing.ActionKind == actionManagedRollout && existing.InputDigest == inputDig {
			opID = existing.OperationID
			switch existing.Status {
			case ada.SlotApplied:
				alreadyApplied = true
			case ada.SlotPlanned, ada.SlotSending:
				plannedOrSendingOp = existing.OperationID
			case ada.SlotHeld:
				return tatrixadapter.LaunchResult{}, existing.OperationID, fmt.Errorf("%w: managed rollout slot %s is held pending explicit operator resolution", ErrUnknownOperationAmbiguous, existing.OperationID)
			case ada.SlotRejected:
				return tatrixadapter.LaunchResult{}, existing.OperationID, fmt.Errorf("tatrix-reconcile: managed rollout slot %s was previously rejected", existing.OperationID)
			}
			break
		}
	}

	if !alreadyApplied && plannedOrSendingOp == "" {
		fence := store.Fence()
		guard := mater.Guard{
			Owner:    owner,
			Trigger:  "managed:" + req.NodeID,
			Version:  inputDig,
			Step:     uint64(len(store.Slots()) + 1),
			Revision: fence.Revision,
		}
		slot := ada.OutboxSlot{
			SlotName:     "managed:" + req.NodeID,
			ActionKind:   actionManagedRollout,
			Payload:      string(payloadBytes),
			Destination:  binding.Destination,
			Purpose:      "experiment",
			InputDigest:  inputDig,
			PurposeProof: proof,
			ModelVersion: snap.ScopeSubject,
			Status:       ada.SlotPlanned,
			MaxCost:      1,
		}
		opID = mater.OperationID(mater.DecisionKeyFromGuard(guard).Digest(), slot.SlotName)
		committed, cErr := store.CommitDecisionAndSlots(guard, fence.TaskGeneration, ada.DecisionProposal{
			ModelVersion:   snap.ScopeSubject,
			TaskGeneration: fence.TaskGeneration,
			Slots:          []ada.OutboxSlot{slot},
		})
		if cErr != nil {
			return tatrixadapter.LaunchResult{}, "", cErr
		}
		if committed.Status != mater.Applied {
			return tatrixadapter.LaunchResult{}, "", errors.New("tatrix-reconcile: stale managed launch intent")
		}
	}
	if !alreadyApplied {
		if plannedOrSendingOp != "" {
			recOutcomes, rErr := host.ReconcileSending(ctx, true)
			if rErr != nil {
				return tatrixadapter.LaunchResult{}, "", rErr
			}
			for _, o := range recOutcomes {
				if o.OperationID == opID && o.Status == ada.SlotHeld {
					return tatrixadapter.LaunchResult{}, opID, fmt.Errorf("%w: managed rollout slot %s held during reconciliation", ErrUnknownOperationAmbiguous, opID)
				}
			}
		}
		w, wErr := mater.NewWindowGate("managed-launch")
		if wErr != nil {
			return tatrixadapter.LaunchResult{}, "", wErr
		}
		if wErr = w.RecordFinal("managed-launch"); wErr != nil {
			return tatrixadapter.LaunchResult{}, "", wErr
		}
		if _, dErr := host.DispatchPlanned(ctx, w, proof); dErr != nil {
			return tatrixadapter.LaunchResult{}, "", dErr
		}
	} else {
		// Still reconcile idempotently on Nectere without re-launching or adding another outbox slot.
		reconciled, rErr := b.coord.LaunchExperiment(ctx, req)
		if rErr != nil {
			return tatrixadapter.LaunchResult{}, "", rErr
		}
		res = reconciled
	}
	if res.Record.ExperimentID == "" {
		if rec, ok, gErr := b.ledger.Get(expID); gErr == nil && ok {
			res.Record = rec
			res.Reconciled = true
		}
	}
	_ = coretatrix.RecordBridgeTrace(ctx, b.campaignDir, snap.LastWakeRef, map[string]coretatrix.NodeTraceRecord{
		req.NodeID: {
			Source:        "nectere-rollout",
			Revision:      snap.Revision,
			Decision:      res.Record.OwnershipMode,
			OperationID:   opID,
			ResultRef:     expID,
			ResultSummary: fmt.Sprintf("managed_exp=%s state=%s pct=%d", expID, res.Record.CurrentState, res.Record.CurrentPct),
			RollbackRef:   req.RollbackRef,
		},
	}, []coretatrix.JournalEvent{{
		Kind:   "pin",
		NodeID: req.NodeID,
		Detail: fmt.Sprintf("managed launch %s op=%s state=%s pct=%d", expID, opID, res.Record.CurrentState, res.Record.CurrentPct),
	}})
	return res, opID, launchErr
}

// CatchUpOptions bounds startup missed-wake recovery (never creating a cron loop).
type CatchUpOptions struct {
	PollFeed     bool
	MaxFeedPages int
	// MaxFacts bounds feed completion events pulled during a bounded StartupCatchUp
	// call when PollFeed is true, leaving later events pending on the source feed.
	MaxFacts int
}

// CatchUpResult summarizes startup recovery across Eventum, Ada ObligationHost, and Nectere feed.
type CatchUpResult struct {
	EventumRecovery     trigger.RecoveryOutcome
	MissedWakeFound     bool
	CaughtUpWake        *trigger.WakeReceipt
	FeedPoll            *tatrixadapter.PollResult
	ReconciledOps       []ada.ReconcileOutcome
	EventumFactsDrained int
	FeedEventsProcessed int
	RemainingPending    uint64
	RemainingDirty      bool
}

// BatchCatchUpResult summarizes bounded startup catch-up across multiple dirty campaigns.
type BatchCatchUpResult struct {
	ProcessedCampaigns      int
	RemainingDirtyCampaigns int
	Results                 map[string]CatchUpResult
}

// StartupCatchUp runs once at startup: reconciles open Ada SlotSending ops, recovers
// interrupted Eventum workflows, triggers a single coalesced missed-wake catch-up if
// needed, optionally bounds Nectere feed catch-up, and spawns no background scheduler.
func (b *Bridge) StartupCatchUp(ctx context.Context, opts CatchUpOptions) (CatchUpResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if b.port == nil {
		return CatchUpResult{}, errors.New("tatrix-reconcile: TriggerPort is required")
	}

	b.mu.Lock()
	snap, err := coretatrix.InspectCampaignSnapshot(ctx, b.campaignDir)
	if err != nil {
		b.mu.Unlock()
		return CatchUpResult{}, err
	}
	recs, _, rErr := b.reconcileOpenObligationsLocked(ctx, snap)
	b.mu.Unlock()
	if rErr != nil {
		return CatchUpResult{}, rErr
	}

	res := CatchUpResult{ReconciledOps: recs}
	campaignID := firstNonEmpty(b.campaignID, snap.Campaign)

	var startFactCount uint64
	if campaignID != "" {
		st0, ok0, lErr := b.port.LookupCampaignWake(ctx, campaignID)
		if lErr != nil {
			return res, lErr
		}
		if ok0 {
			startFactCount = st0.DrainedFactCount
		}
	}

	recOut, err := b.port.Recover(ctx)
	if err != nil {
		return res, err
	}
	res.EventumRecovery = recOut
	if recOut.Drain.WakesEmitted > 0 {
		res.MissedWakeFound = true
	}

	if campaignID != "" {
		st, ok, lErr := b.port.LookupCampaignWake(ctx, campaignID)
		if lErr != nil {
			return res, lErr
		}
		if ok && recOut.Drain.WakesEmitted == 0 && recOut.Drain.Deliveries == 0 && (st.PendingFacts > 0 || (st.LatestFactSeq > st.DrainedThroughSeq && !st.WakeActive)) {
			res.MissedWakeFound = true
			wr, wErr := b.port.WakeCampaign(ctx, campaignID)
			if wErr != nil {
				return res, wErr
			}
			res.CaughtUpWake = &wr
			drainOut, dErr := b.port.Drain(ctx)
			if dErr != nil {
				return res, dErr
			}
			res.EventumRecovery.Drain.WakesEmitted += drainOut.WakesEmitted
			res.EventumRecovery.Drain.Completed += drainOut.Completed
		}
	}

	if b.feed != nil && opts.PollFeed {
		pr, fErr := b.feed.PollBounded(ctx, tatrixadapter.PollOptions{
			MaxPages:  opts.MaxFeedPages,
			MaxEvents: opts.MaxFacts,
		})
		if fErr != nil {
			return res, fErr
		}
		res.FeedPoll = &pr
		res.FeedEventsProcessed = pr.EventsSeen
		if pr.LatestSeq > pr.EndSeq {
			res.RemainingPending += uint64(pr.LatestSeq - pr.EndSeq)
			res.RemainingDirty = true
		}
		if pr.CursorHeldByGaps {
			res.RemainingDirty = true
		}
	}

	if campaignID != "" {
		stEnd, okEnd, eErr := b.port.LookupCampaignWake(ctx, campaignID)
		if eErr != nil {
			return res, eErr
		}
		if okEnd {
			res.RemainingPending += stEnd.PendingFacts
			if stEnd.Dirty {
				res.RemainingDirty = true
			}
			if stEnd.DrainedFactCount >= startFactCount {
				res.EventumFactsDrained = int(stEnd.DrainedFactCount - startFactCount)
			}
		}
	}
	return res, nil
}

// CatchUpDirtyCampaigns runs StartupCatchUp sequentially across up to maxCampaigns dirty
// campaigns without spawning background goroutines, leaving remaining dirty campaigns untouched.
func CatchUpDirtyCampaigns(ctx context.Context, bridges []*Bridge, maxCampaigns int) (BatchCatchUpResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	out := BatchCatchUpResult{
		Results: make(map[string]CatchUpResult),
	}
	isDirty := func(b *Bridge) (string, bool, error) {
		if b == nil || b.port == nil {
			return "", false, nil
		}
		cid := b.CampaignID()
		if cid == "" {
			snap, err := coretatrix.InspectCampaignSnapshot(ctx, b.campaignDir)
			if err == nil {
				cid = snap.Campaign
			}
		}
		if cid == "" {
			return "", false, nil
		}
		st, ok, err := b.port.LookupCampaignWake(ctx, cid)
		if err != nil {
			return cid, false, err
		}
		if !ok {
			return cid, false, nil
		}
		dirty := st.Dirty || st.PendingFacts > 0 || (st.LatestFactSeq > st.DrainedThroughSeq && !st.WakeActive)
		return cid, dirty, nil
	}

	for _, b := range bridges {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		cid, dirty, err := isDirty(b)
		if err != nil {
			return out, err
		}
		if !dirty {
			continue
		}
		if maxCampaigns > 0 && out.ProcessedCampaigns >= maxCampaigns {
			out.RemainingDirtyCampaigns++
			continue
		}
		res, err := b.StartupCatchUp(ctx, CatchUpOptions{})
		if err != nil {
			return out, err
		}
		out.ProcessedCampaigns++
		out.Results[cid] = res
		if res.RemainingDirty {
			out.RemainingDirtyCampaigns++
		}
	}
	return out, nil
}

// TransferFeedCursor transfers single-consumer Nectere feed ownership atomically during cutover.
func (b *Bridge) TransferFeedCursor(fromOwner, toOwner string) (tatrixadapter.FeedCursor, error) {
	if b.feed == nil {
		return tatrixadapter.FeedCursor{}, errors.New("tatrix-reconcile: FeedConsumer is not configured")
	}
	return b.feed.TransferCursorOwner(fromOwner, toOwner)
}

func (b *Bridge) isGapFactResolvedLocked(ctx context.Context, campaignID string, gap trigger.FactRecord) (bool, error) {
	if b.port == nil || campaignID == "" {
		return false, nil
	}
	later, err := b.port.ReadCampaignFacts(ctx, campaignID, gap.Record.Seq, 0)
	if err != nil {
		return false, err
	}
	for _, lf := range later {
		if id, _ := lf.Fact.Extra["resolves_gap_id"].(string); id != "" && id == gap.Fact.ID {
			return true, nil
		}
		if seqRaw, ok := lf.Fact.Extra["resolves_gap_seq"]; ok {
			switch tv := seqRaw.(type) {
			case int64:
				if tv > 0 && uint64(tv) == gap.Record.Seq {
					return true, nil
				}
			case float64:
				if tv > 0 && uint64(tv) == gap.Record.Seq {
					return true, nil
				}
			case uint64:
				if tv == gap.Record.Seq {
					return true, nil
				}
			}
		}
	}
	return false, nil
}

func obligationManifest(subject string) mater.ProfileManifest {
	return mater.ProfileManifest{
		Scope:             mater.Scope{Tenant: "local", Application: "tatrix", Subject: subject, Kind: mater.Obligation},
		ProfileVersion:    "v1",
		InputSchema:       "tatrix.request/v1",
		OutputSchema:      "tatrix.result/v1",
		PermittedEvidence: []string{"trial", "experiment"},
		AllowedRights:     []string{"plan", "dispatch"},
		Limits:            mater.Limits{MaxItems: 8, MaxBytes: 1 << 20, PassTimeout: time.Minute, Reconcile: time.Minute, Yield: time.Millisecond},
	}
}

func expandAffectedClosure(g coretatrix.Graph, affected []string, explicit []string) []string {
	set := map[string]struct{}{}
	for _, id := range affected {
		if id != "" {
			set[id] = struct{}{}
		}
	}
	for _, id := range explicit {
		if id != "" {
			set[id] = struct{}{}
		}
	}
	if len(set) == 0 {
		return nil
	}
	// Include direct dependent children whose readiness depends on an affected node.
	for _, n := range g.Nodes {
		specs, _ := g.EdgesFor(n.ID)
		for _, sp := range specs {
			if _, ok := set[sp.From]; ok {
				set[n.ID] = struct{}{}
			}
		}
	}
	out := make([]string, 0, len(set))
	for id := range set {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

func slotsAppliedMap(slots []ada.OutboxSlot) map[string]string {
	m := make(map[string]string, len(slots))
	for _, s := range slots {
		if s.Status == ada.SlotApplied {
			m[s.SlotName] = s.OperationID
		}
	}
	return m
}

func firstPrimarySource(facts []trigger.FactRecord) string {
	for _, fr := range facts {
		if fr.Fact.Source != "" {
			return fr.Fact.Source
		}
	}
	return ""
}

func computedDigString(s string) string {
	if len(s) > 16 {
		return s[:16]
	}
	return s
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
