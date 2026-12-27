package reconcile_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/adapters/localtrial"
	tatrixadapter "github.com/WillBeebe/ada/adapters/tatrix"
	coretatrix "github.com/WillBeebe/ada/tatrix"
	"github.com/WillBeebe/ada/tatrix/reconcile"
	"github.com/WillBeebe/eventum/trigger"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
)

func testAuthPolicy(owner string) coretatrix.StandingAuthorization {
	p := coretatrix.DefaultStandingAuthorization(owner)
	p.SharedSpendCeilingMillicents = 10_000_000
	p.SharedConcurrencyCeiling = 4
	p.MaxTotalBudgetSlots = 16
	return p
}

func testQueueGraph(campaign string, nodes ...coretatrix.Node) coretatrix.Graph {
	pol := testAuthPolicy("operator")
	for i := range nodes {
		if nodes[i].Origin == "" {
			nodes[i].Origin = coretatrix.OriginUser
		}
		if nodes[i].Kind == "" {
			nodes[i].Kind = "experiment"
		}
		if nodes[i].Target == "" {
			nodes[i].Target = "offline"
		}
		if nodes[i].Hypothesis == "" {
			nodes[i].Hypothesis = "test hypothesis for " + nodes[i].ID
		}
		if nodes[i].Comparator == "" {
			nodes[i].Comparator = "fifo"
		}
		if nodes[i].PrimaryMetric == "" {
			nodes[i].PrimaryMetric = "deadline_miss_rate_bps"
		}
		if nodes[i].Baseline == "" {
			nodes[i].Baseline = "fifo"
		}
		if nodes[i].ExposureWindow == "" {
			nodes[i].ExposureWindow = "100_jobs"
		}
		if nodes[i].StoppingRule == "" {
			nodes[i].StoppingRule = "deadline_miss_rate_bps_gt_2x"
		}
		if nodes[i].RollbackPath == "" {
			nodes[i].RollbackPath = "fifo-baseline"
		}
		if len(nodes[i].SafetyLimits) == 0 {
			nodes[i].SafetyLimits = []coretatrix.SafetyLimit{{Metric: "deadline_miss_rate_bps", MaxRegressPct: 5.0}}
		}
	}
	return coretatrix.Graph{
		Campaign: campaign,
		Policy:   &pol,
		Nodes:    nodes,
	}
}

func buildStandaloneTrial(t *testing.T, stateDir string, g coretatrix.Graph, nodeTreatment string) (string, coretatrix.Trial) {
	t.Helper()
	rawWorkload, err := os.ReadFile(filepath.Join("..", "examples", "standalone_queue_workload.json"))
	if err != nil {
		t.Fatalf("read example workload: %v", err)
	}
	workload := string(rawWorkload)
	bindings := map[string]localtrial.NodeBinding{}
	policies := map[string]string{}
	for _, n := range g.Nodes {
		tp := n.TreatmentKey
		if tp == "" {
			tp = nodeTreatment
		}
		bindings[n.ID] = localtrial.NodeBinding{
			TreatmentPolicy:        tp,
			RollbackPath:           n.RollbackPath,
			ExpectedCostMillicents: n.ExpectedCostMillicents,
			HoldoutConfirmation:    n.HoldoutConfirmation,
		}
		policies[n.ID] = tp
	}
	pin, trial, err := localtrial.NewTrial(localtrial.Config{
		Registry:          localtrial.DefaultRegistry(),
		StateDir:          stateDir,
		Graph:             &g,
		NodeBindings:      bindings,
		EvaluatorSelector: "local_queue_policy_v1",
		EvaluatorRevision: "v1",
		ControlPolicy:     "fifo",
		PrimaryMetric:     "deadline_miss_rate_bps",
		MetricDirection:   localtrial.DirectionMinimize,
		BudgetMillicents:  50_000,
		Timeout:           5 * time.Second,
		WorkloadBytes:     []byte(workload),
		CandidatePolicies: policies,
	})
	if err != nil {
		t.Fatalf("localtrial.BuildTrial: %v", err)
	}
	return pin, trial
}

type fakeNectereMock struct {
	mu          sync.Mutex
	token       string
	openGaps    int
	events      []tatrixadapter.CompletionEvent
	experiments map[string]*tatrixadapter.ExperimentSpec
	policies    map[string]*tatrixadapter.ManagementPolicy
	postCount   int
	evalCount   int
	epoch       int64
	srv         *httptest.Server
}

func newFakeNectereMock(t *testing.T) *fakeNectereMock {
	t.Helper()
	m := &fakeNectereMock{
		token:       "t05-loopback-token",
		experiments: map[string]*tatrixadapter.ExperimentSpec{},
		policies:    map[string]*tatrixadapter.ManagementPolicy{},
		epoch:       1,
	}
	m.srv = httptest.NewServer(http.HandlerFunc(m.handle))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *fakeNectereMock) handle(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("X-Sidecar-Token") != m.token && r.Header.Get("Authorization") != "Bearer "+m.token {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	m.mu.Lock()
	defer m.mu.Unlock()

	p := r.URL.Path
	switch {
	case r.Method == http.MethodGet && p == "/api/telemetry/experiments/completions":
		sinceSeq, _ := strconv.ParseInt(r.URL.Query().Get("since_seq"), 10, 64)
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if limit <= 0 {
			limit = 100
		}
		var out []tatrixadapter.CompletionEvent
		var latest int64
		for _, ev := range m.events {
			if ev.Seq > latest {
				latest = ev.Seq
			}
		}
		for _, ev := range m.events {
			if ev.Seq > sinceSeq {
				out = append(out, ev)
				if len(out) >= limit {
					break
				}
			}
		}
		nextSeq := sinceSeq
		if len(out) > 0 {
			nextSeq = out[len(out)-1].Seq
		}
		_ = json.NewEncoder(w).Encode(tatrixadapter.CompletionFeedPage{
			Events:    out,
			SinceSeq:  sinceSeq,
			NextSeq:   nextSeq,
			LatestSeq: latest,
			OpenGaps:  m.openGaps,
		})
	case r.Method == http.MethodPost && p == "/api/telemetry/experiments":
		var req tatrixadapter.ExperimentUpsertRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		m.postCount++
		bStart, bEnd := 0, 100
		if req.BucketStart != nil {
			bStart = *req.BucketStart
		}
		if req.BucketEnd != nil {
			bEnd = *req.BucketEnd
		}
		cfg := tatrixadapter.ExperimentConfig{}
		if req.Config != nil {
			cfg = *req.Config
		}
		spec := &tatrixadapter.ExperimentSpec{
			ID:            req.ExperimentID,
			FlagKey:       req.FlagKey,
			Layer:         req.Layer,
			LayerMode:     req.LayerMode,
			Salt:          req.Salt,
			State:         req.State,
			Description:   req.Description,
			Owner:         req.Owner,
			PrimaryMetric: req.PrimaryMetric,
			Config:        cfg,
			BucketStart:   bStart,
			BucketEnd:     bEnd,
			TreatmentPct:  req.TreatmentPct,
			RuntimeEpoch:  m.epoch,
			CreatedAtNs:   time.Now().UnixNano(),
		}
		pol := &tatrixadapter.ManagementPolicy{
			ExperimentID:      req.ExperimentID,
			ManagedBy:         req.ManagedBy,
			Creator:           req.Creator,
			PolicyRev:         req.PolicyRev,
			AllowedSourceKind: req.AllowedSourceKind,
			MaxTrials:         req.MaxTrials,
			MaxCostUSD:        req.MaxCostUSD,
			MaxDurationSec:    req.MaxDurationSec,
		}
		m.experiments[req.ExperimentID] = spec
		m.policies[req.ExperimentID] = pol
		_ = json.NewEncoder(w).Encode(map[string]any{"experiment": spec, "policy": pol})
	case r.Method == http.MethodPost && strings.HasSuffix(p, "/pct"):
		id := strings.TrimSuffix(strings.TrimPrefix(p, "/api/telemetry/experiments/"), "/pct")
		spec := m.experiments[id]
		if spec == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var req tatrixadapter.SetPctRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.TreatmentPct != nil {
			spec.TreatmentPct = *req.TreatmentPct
		}
		_ = json.NewEncoder(w).Encode(tatrixadapter.ExperimentStatusResponse{
			Experiment:   spec,
			Policy:       m.policies[id],
			CurrentEpoch: tatrixadapter.RuntimeEpoch{Epoch: m.epoch},
		})
	case r.Method == http.MethodPost && strings.HasSuffix(p, "/state"):
		id := strings.TrimSuffix(strings.TrimPrefix(p, "/api/telemetry/experiments/"), "/state")
		spec := m.experiments[id]
		if spec == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var req tatrixadapter.SetStateRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		spec.State = req.State
		_ = json.NewEncoder(w).Encode(tatrixadapter.ExperimentStatusResponse{
			Experiment:   spec,
			Policy:       m.policies[id],
			CurrentEpoch: tatrixadapter.RuntimeEpoch{Epoch: m.epoch},
		})
	case r.Method == http.MethodGet && strings.HasPrefix(p, "/api/telemetry/experiments/"):
		id := strings.TrimPrefix(p, "/api/telemetry/experiments/")
		spec := m.experiments[id]
		if spec == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(tatrixadapter.ExperimentStatusResponse{
			Experiment:   spec,
			Policy:       m.policies[id],
			CurrentEpoch: tatrixadapter.RuntimeEpoch{Epoch: m.epoch},
		})
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func TestDuplicateReorderedDelayedAndInterruptedDeliveryOnce(t *testing.T) {
	ctx := t.Context()
	stateDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "eventum.db")

	n1 := coretatrix.Node{
		ID:                     "queue-lsf",
		ExpectedCostMillicents: 250,
		TreatmentKey:           "least_slack_first",
	}
	g := testQueueGraph("t05-dup-reorder-camp", n1)
	pin, baseTrial := buildStandaloneTrial(t, stateDir, g, "least_slack_first")

	var trialExecs atomic.Int32
	wrappedTrial := func(ctx context.Context, req coretatrix.Request) (coretatrix.Result, error) {
		trialExecs.Add(1)
		return baseTrial(ctx, req)
	}

	if _, err := coretatrix.Plan(ctx, stateDir, g, pin); err != nil {
		t.Fatalf("Plan: %v", err)
	}

	mockSrv := newFakeNectereMock(t)
	client, err := tatrixadapter.NewClient(tatrixadapter.ClientConfig{BaseURL: mockSrv.srv.URL, Token: mockSrv.token})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := tatrixadapter.NewRolloutCoordinator(tatrixadapter.RolloutCoordinatorConfig{
		Client:   client,
		StateDir: stateDir,
	})
	if err != nil {
		t.Fatal(err)
	}

	bridge, err := reconcile.OpenBridge(ctx, reconcile.BridgeConfig{
		CampaignDir:        stateDir,
		CampaignID:         g.Campaign,
		EventumDBPath:      dbPath,
		Trial:              wrappedTrial,
		RolloutCoordinator: coord,
	})
	if err != nil {
		t.Fatalf("OpenBridge: %v", err)
	}

	// Step 1 + 2: Reordered completions for job-1: terminal_gen=2 arrives BEFORE delayed terminal_gen=1,
	// plus an identical duplicate of terminal_gen=2, plus a conflicting payload on same source key.
	obsGen2 := coretatrix.JobObservation{
		JobID: "job-1", TerminalGeneration: 2, NodeID: "queue-lsf",
		Cohort: "prod", ActuallyExposed: true, IsTreatment: true, Quality: 0.92, RealizedImpactUSD: 15,
	}
	obsGen2Ctrl := coretatrix.JobObservation{
		JobID: "job-1-ctrl", TerminalGeneration: 1, NodeID: "queue-lsf",
		Cohort: "prod", ActuallyExposed: true, IsTreatment: false, Quality: 0.70,
	}
	fixedTime := time.Date(2026, 12, 26, 7, 0, 0, 0, time.UTC)
	subGen2 := reconcile.SourceFactSubmission{
		Fact: reconcile.FactInput{
			Topic:         trigger.TopicJobSettled,
			Source:        "nectere-feed",
			LocalKey:      "job-1-gen2",
			CampaignID:    g.Campaign,
			GraphRevision: 0,
			NodeID:        "queue-lsf",
			SourceKind:    "product",
			TerminalGen:   ptrInt64(2),
			OccurredAt:    fixedTime,
		},
		Observations: []coretatrix.JobObservation{obsGen2, obsGen2Ctrl},
		DrainNow:     true,
	}
	res1, err := bridge.PersistSourceFact(ctx, subGen2)
	if err != nil || res1.IntakeReceipt == nil {
		t.Fatalf("PersistSourceFact(gen2): res=%+v err=%v", res1, err)
	}

	// Duplicate exact replay -> idempotent (no duplicate effect/charge/count).
	resDup, err := bridge.PersistSourceFact(ctx, subGen2)
	if err != nil || !resDup.FactReceipt.Duplicate {
		t.Fatalf("expected duplicate Eventum fact on identical replay, got res=%+v err=%v", resDup, err)
	}

	// Conflicting payload on same identity -> fail-closed IntakeConflict before Eventum mutation!
	badSub := subGen2
	badSub.Observations = []coretatrix.JobObservation{{JobID: "job-1", TerminalGeneration: 2, NodeID: "queue-lsf", Quality: 0.11}}
	if _, err := bridge.PersistSourceFact(ctx, badSub); !errors.Is(err, ada.ErrIntakeConflict) {
		t.Fatalf("expected ada.ErrIntakeConflict on tampered replay, got %v", err)
	}

	// Delayed older terminal_gen=1 arrives AFTER gen=2 already counted -> ignored by StatsStore!
	obsDelayedGen1 := coretatrix.JobObservation{
		JobID: "job-1", TerminalGeneration: 1, NodeID: "queue-lsf",
		Cohort: "prod", ActuallyExposed: true, IsTreatment: true, Quality: 0.40, RealizedImpactUSD: 999,
	}
	resDelay, err := bridge.PersistSourceFact(ctx, reconcile.SourceFactSubmission{
		Fact: reconcile.FactInput{
			Topic:         trigger.TopicJobSettled,
			Source:        "nectere-feed",
			LocalKey:      "job-1-gen1-delayed",
			CampaignID:    g.Campaign,
			GraphRevision: 0,
			NodeID:        "queue-lsf",
			SourceKind:    "product",
			TerminalGen:   ptrInt64(1),
		},
		Observations: []coretatrix.JobObservation{obsDelayedGen1},
		DrainNow:     true,
	})
	if err != nil || resDelay.IntakeReceipt == nil {
		t.Fatalf("PersistSourceFact(delayed gen1): %v", err)
	}

	// Managed Nectere launch wrapped via Ada ObligationHost outbox (1 charge, 1 launch).
	curSnap, err := coretatrix.InspectCampaignSnapshot(ctx, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	rev0 := curSnap.Revision
	launchReq := tatrixadapter.LaunchRequest{
		Campaign:          g.Campaign,
		NodeID:            "queue-lsf",
		FlagKey:           "queue_lsf_flag",
		CandidateDigest:   strings.Repeat("a", 64),
		BaselineDigest:    strings.Repeat("b", 64),
		RollbackRef:       "fifo-baseline",
		Creator:           "operator",
		PolicyRev:         "v1",
		ControlDefaultOff: true,
		SmokeTested:       true,
	}
	l1, op1, err := bridge.DispatchManagedLaunch(ctx, "queue-lsf", launchReq, &rev0)
	if err != nil || op1 == "" || l1.Record.CurrentPct != 10 {
		t.Fatalf("DispatchManagedLaunch: l1=%+v op=%q err=%v", l1, op1, err)
	}

	// Simulate interrupted delivery / process crash: close Bridge & Eventum DB and reopen fresh Bridge!
	if err := bridge.Close(); err != nil {
		t.Fatalf("close bridge: %v", err)
	}
	reopened, err := reconcile.OpenBridge(ctx, reconcile.BridgeConfig{
		CampaignDir:        stateDir,
		CampaignID:         g.Campaign,
		EventumDBPath:      dbPath,
		Trial:              wrappedTrial,
		RolloutCoordinator: coord,
	})
	if err != nil {
		t.Fatalf("reopen Bridge: %v", err)
	}
	defer reopened.Close()

	if _, err := reopened.StartupCatchUp(ctx, reconcile.CatchUpOptions{}); err != nil {
		t.Fatalf("StartupCatchUp: %v", err)
	}
	// Replay identical managed launch & exact same wake after restart -> still 1 effect, 1 charge, 1 count.
	l2, op2, err := reopened.DispatchManagedLaunch(ctx, "queue-lsf", launchReq, &rev0)
	if err != nil || op2 != op1 || l2.Record.ExperimentID != l1.Record.ExperimentID {
		t.Fatalf("replayed managed launch diverged: l2=%+v op2=%q vs op1=%q err=%v", l2, op2, op1, err)
	}

	if got := trialExecs.Load(); got != 1 {
		t.Fatalf("expected exactly 1 standalone trial execution, got %d", got)
	}
	mockSrv.mu.Lock()
	posts := mockSrv.postCount
	mockSrv.mu.Unlock()
	if posts != 1 {
		t.Fatalf("expected exactly 1 Nectere stage/launch POST across crash replay, got %d", posts)
	}

	rep, err := coretatrix.Status(ctx, stateDir, "id", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Ledger.Rows) != 1 {
		t.Fatalf("expected 1 ledger row, got %+v", rep.Ledger.Rows)
	}
	row := rep.Ledger.Rows[0]
	// TreatmentSamples == 1 + Eval count from offline trial (TotalCount depends only on job-1 once for prod).
	if row.RealizedImpactUSD != 15 {
		t.Fatalf("expected delayed gen=1 NOT to overwrite gen=2 RealizedImpactUSD=15, got %v", row.RealizedImpactUSD)
	}
	snap, err := coretatrix.InspectCampaignSnapshot(ctx, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	if snap.SpendUsedMillicents != 250 || len(snap.Slots) == 0 {
		t.Fatalf("expected single spend charge 250, got spend=%d slots=%d", snap.SpendUsedMillicents, len(snap.Slots))
	}
}

func TestFeedCursorAdvancesOnlyAfterDurableImportOrFilteredAndNeverAcrossGaps(t *testing.T) {
	ctx := t.Context()
	stateDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "eventum.db")

	n1 := coretatrix.Node{ID: "node-a", ExpectedCostMillicents: 100}
	g := testQueueGraph("t05-gap-cursor", n1)
	pin, trial := buildStandaloneTrial(t, stateDir, g, "least_slack_first")
	if _, err := coretatrix.Plan(ctx, stateDir, g, pin); err != nil {
		t.Fatal(err)
	}

	mockSrv := newFakeNectereMock(t)
	mockSrv.openGaps = 1
	mockSrv.events = []tatrixadapter.CompletionEvent{
		{
			EventID: "ev-1", JobID: "prod-job-1", SourceKind: "product", Seq: 1,
			PrimaryExperimentID: "exp-1", PrimaryArm: "treatment", HasExposure: true,
			QualityScore: 0.88, TerminalGen: 1,
		},
		{
			EventID: "ev-2", JobID: "coding-job-2", SourceKind: "coding", Seq: 2,
			PrimaryExperimentID: "exp-1", QualityScore: 0.99, TerminalGen: 1,
		},
	}

	client, err := tatrixadapter.NewClient(tatrixadapter.ClientConfig{BaseURL: mockSrv.srv.URL, Token: mockSrv.token})
	if err != nil {
		t.Fatal(err)
	}

	var failFilteredCommit atomic.Bool
	failFilteredCommit.Store(true)

	var bridgeRef *reconcile.Bridge
	feed, err := tatrixadapter.NewFeedConsumer(tatrixadapter.FeedConsumerConfig{
		Client:           client,
		StateDir:         stateDir,
		CursorName:       "primary",
		OwnerID:          "tatrix-bridge",
		ExperimentToNode: map[string]string{"exp-1": "node-a"},
		OnPageCommitted: func(ctx context.Context, info tatrixadapter.PageDisposition) error {
			if failFilteredCommit.Load() && info.FilteredCount > 0 {
				return errors.New("injected filtered disposition persistence failure")
			}
			// Record durable filtered/import disposition in Eventum + Tatrix journal before cursor advances.
			if info.FilteredCount > 0 {
				return coretatrix.RecordBridgeTrace(ctx, stateDir, "", nil, []coretatrix.JournalEvent{{
					Kind:   "filtered",
					Detail: fmt.Sprintf("durable filtered=%d kinds=%v through_seq=%d", info.FilteredCount, info.FilteredByKind, info.EndSeq),
				}})
			}
			_ = bridgeRef
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	bridge, err := reconcile.OpenBridge(ctx, reconcile.BridgeConfig{
		CampaignDir:   stateDir,
		CampaignID:    g.Campaign,
		EventumDBPath: dbPath,
		FeedConsumer:  feed,
		Trial:         trial,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer bridge.Close()
	bridgeRef = bridge

	// 1. OpenGaps=1 -> product event imported, coding excluded, cursor MUST stay 0!
	pr1, err := feed.PollOnce(ctx)
	if err != nil {
		t.Fatalf("PollOnce(open_gaps=1): %v", err)
	}
	if !pr1.CursorHeldByGaps || pr1.ImportedCount != 1 || pr1.FilteredCount != 1 {
		t.Fatalf("expected held cursor + 1 imported + 1 filtered, got %+v", pr1)
	}
	cur, err := feed.Cursor()
	if err != nil || cur.LastSeq != 0 {
		t.Fatalf("cursor MUST NOT advance across unresolved gap, got %+v err=%v", cur, err)
	}

	// 2. Clear openGaps=0, inject failure in OnPageCommitted -> cursor STILL MUST NOT advance!
	mockSrv.mu.Lock()
	mockSrv.openGaps = 0
	mockSrv.events = []tatrixadapter.CompletionEvent{
		mockSrv.events[0],
		mockSrv.events[1],
		{EventID: "ev-3", JobID: "eval-job-3", SourceKind: "eval", Seq: 3, QualityScore: 1.0},
		{EventID: "ev-4", JobID: "doc-job-4", SourceKind: "doc", Seq: 4, QualityScore: 1.0},
	}
	mockSrv.mu.Unlock()

	if _, err := feed.PollOnce(ctx); err == nil {
		t.Fatal("expected PollOnce to fail when durable filtered disposition commit fails")
	}
	curAfterFail, err := feed.Cursor()
	if err != nil || curAfterFail.LastSeq != 0 {
		t.Fatalf("cursor advanced despite failed filtered disposition commit: %+v", curAfterFail)
	}

	// 3. Allow OnPageCommitted to succeed -> cursor now advances to 4 and records FilteredByKind.
	failFilteredCommit.Store(false)
	pr3, err := feed.PollOnce(ctx)
	if err != nil {
		t.Fatalf("PollOnce(resolved): %v", err)
	}
	if pr3.CursorHeldByGaps || pr3.EndSeq != 4 || pr3.FilteredByKind["coding"] != 1 || pr3.FilteredByKind["eval"] != 1 || pr3.FilteredByKind["doc"] != 1 {
		t.Fatalf("unexpected resolved poll result: %+v", pr3)
	}
	curFinal, err := feed.Cursor()
	if err != nil || curFinal.LastSeq != 4 || curFinal.TotalImported != 1 || curFinal.TotalFiltered != 3 {
		t.Fatalf("unexpected persisted cursor: %+v err=%v", curFinal, err)
	}
}

func TestProductOnlyFilteringAndCoalescedWakeDrainsAllFacts(t *testing.T) {
	ctx := t.Context()
	stateDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "eventum.db")

	n1 := coretatrix.Node{ID: "node-p", ExpectedCostMillicents: 100}
	g := testQueueGraph("t05-coalesce-camp", n1)
	pin, trial := buildStandaloneTrial(t, stateDir, g, "least_slack_first")
	if _, err := coretatrix.Plan(ctx, stateDir, g, pin); err != nil {
		t.Fatal(err)
	}

	bridge, err := reconcile.OpenBridge(ctx, reconcile.BridgeConfig{
		CampaignDir:   stateDir,
		CampaignID:    g.Campaign,
		EventumDBPath: dbPath,
		Trial:         trial,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer bridge.Close()

	// Defer wake so multiple product + excluded feedback facts queue before a single coalesced wake drains all.
	excludedKinds := []string{"coding", "eval", "doc"}
	for idx, k := range excludedKinds {
		if _, err := bridge.PersistSourceFact(ctx, reconcile.SourceFactSubmission{
			Fact: reconcile.FactInput{
				Topic:         trigger.TopicEvidenceImported,
				Source:        "nectere-feed",
				LocalKey:      fmt.Sprintf("excl-%d-%s", idx, k),
				CampaignID:    g.Campaign,
				GraphRevision: 0,
				NodeID:        "node-p",
				SourceKind:    k,
			},
			Observations: []coretatrix.JobObservation{{JobID: "bad-" + k, TerminalGeneration: 1, NodeID: "node-p", Cohort: "prod", ActuallyExposed: true, IsTreatment: true, Quality: 0.99}},
			DeferWake:    true,
		}); err != nil {
			t.Fatalf("PersistSourceFact(%s): %v", k, err)
		}
	}

	for i := 1; i <= 3; i++ {
		if _, err := bridge.PersistSourceFact(ctx, reconcile.SourceFactSubmission{
			Fact: reconcile.FactInput{
				Topic:         trigger.TopicJobSettled,
				Source:        "nectere-feed",
				LocalKey:      fmt.Sprintf("prod-%d", i),
				CampaignID:    g.Campaign,
				GraphRevision: 0,
				NodeID:        "node-p",
				SourceKind:    "product",
			},
			Observations: []coretatrix.JobObservation{{
				JobID: fmt.Sprintf("prod-job-%d", i), TerminalGeneration: 1,
				NodeID: "node-p", Cohort: "prod", ActuallyExposed: true, IsTreatment: true, Quality: 0.85,
			}},
			DeferWake: true,
		}); err != nil {
			t.Fatalf("PersistSourceFact(prod-%d): %v", i, err)
		}
	}

	// Single wake + drain must drain ALL 6 outstanding facts in one coalesced pass while admitting only the 3 product jobs.
	// Note: ReconcileWake reads from Eventum trigger port during WakeCampaign + Drain.
	portFieldCheck, err := trigger.OpenLocal(ctx, trigger.LocalConfig{
		DBPath:   dbPath,
		ReadOnly: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	stBefore, ok, err := portFieldCheck.LookupCampaignWake(ctx, g.Campaign)
	_ = portFieldCheck.Close()
	if err != nil || !ok || stBefore.PendingFacts != 6 {
		t.Fatalf("expected 6 pending facts before coalesced wake, got (%+v, %v, %v)", stBefore, ok, err)
	}

	// Emit trailing fact concurrently via startup catch-up single wake + drain.
	cu, err := bridge.StartupCatchUp(ctx, reconcile.CatchUpOptions{})
	if err != nil {
		t.Fatalf("StartupCatchUp: %v", err)
	}
	if !cu.MissedWakeFound || cu.EventumRecovery.Drain.WakesEmitted != 1 || cu.EventumRecovery.Drain.Completed != 1 {
		t.Fatalf("expected single coalesced wake drained cleanly during startup catch-up, got %+v", cu)
	}

	rep, err := coretatrix.Status(ctx, stateDir, "id", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Ledger.Rows) != 1 || rep.Ledger.Rows[0].ExposedJobs != 3 {
		t.Fatalf("expected only 3 product exposed jobs counted (excluded coding/eval/doc), got %+v", rep.Ledger.Rows)
	}

	rWhy, err := bridge.Why(ctx, "node-p")
	if err != nil {
		t.Fatal(err)
	}
	if rWhy.EventumWake == nil || rWhy.EventumWake.PendingFacts != 0 || rWhy.EventumWake.DrainedFactCount != 6 {
		t.Fatalf("expected all 6 outstanding facts drained, got wake=%+v", rWhy.EventumWake)
	}
}

type scriptDynamicAdvisor struct{}

func (scriptDynamicAdvisor) Advise(_ context.Context, req coretatrix.AdvisorRequest) (coretatrix.AdvisorDecision, error) {
	if slices.Contains(req.AffectedNodes, "branch-a") {
		child := coretatrix.Node{
			ID:                     "branch-a-child",
			After:                  []string{"branch-a"},
			TreatmentKey:           "earliest_deadline_first",
			Origin:                 coretatrix.OriginTatrix,
			Kind:                   "commission",
			Target:                 "offline",
			Hypothesis:             "dynamic follow-up",
			Comparator:             "fifo",
			PrimaryMetric:          "deadline_miss_rate_bps",
			Baseline:               "fifo",
			ExposureWindow:         "100_jobs",
			ExpectedCostMillicents: 100,
			StoppingRule:           "deadline_miss_rate_bps_gt_2x",
			RollbackPath:           "fifo-baseline",
			SafetyLimits:           []coretatrix.SafetyLimit{{Metric: "deadline_miss_rate_bps", MaxRegressPct: 5.0}},
			Inherited:              true,
		}
		return coretatrix.AdvisorDecision{
			AdvisorID: "test-bump-rev",
			Actions:   []coretatrix.RevisionAction{{Kind: coretatrix.ActionCommission, NewNode: &child}},
		}, nil
	}
	return coretatrix.AdvisorDecision{
		AdvisorID: "test-noop",
		Actions:   []coretatrix.RevisionAction{{Kind: coretatrix.ActionNoChange}},
	}, nil
}

func TestOldRevisionCannotDispatchAndAffectedNodesOnly(t *testing.T) {
	ctx := t.Context()
	stateDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "eventum.db")

	nA := coretatrix.Node{ID: "branch-a", ExpectedCostMillicents: 100}
	nB := coretatrix.Node{ID: "branch-b", ExpectedCostMillicents: 100}
	g := testQueueGraph("t05-rev-fence", nA, nB)
	pin, baseTrial := buildStandaloneTrial(t, stateDir, g, "least_slack_first")

	var ran []string
	var ranMu sync.Mutex
	recTrial := func(ctx context.Context, req coretatrix.Request) (coretatrix.Result, error) {
		ranMu.Lock()
		ran = append(ran, req.ID)
		ranMu.Unlock()
		return baseTrial(ctx, req)
	}

	if _, err := coretatrix.Plan(ctx, stateDir, g, pin); err != nil {
		t.Fatal(err)
	}

	// Bump revision from 0 -> 1 via advisor action on ImportEvidence for branch-a.
	repRev1, _, err := coretatrix.ImportEvidenceWithAffected(ctx, stateDir, []coretatrix.JobObservation{{
		JobID: "seed-a", TerminalGeneration: 1, NodeID: "branch-a",
		Cohort: "prod", ActuallyExposed: true, IsTreatment: true, Quality: 0.90,
	}}, coretatrix.RunOptions{Advisor: scriptDynamicAdvisor{}})
	if err != nil || repRev1.Revision != 1 {
		t.Fatalf("expected revision bumped to 1, got rev=%d err=%v", repRev1.Revision, err)
	}

	bridge, err := reconcile.OpenBridge(ctx, reconcile.BridgeConfig{
		CampaignDir:   stateDir,
		CampaignID:    g.Campaign,
		EventumDBPath: dbPath,
		Trial:         recTrial,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer bridge.Close()

	// 1. Direct dispatch on old revision 0 must fail closed with ErrStaleRevision (0 trials).
	if _, err := bridge.DispatchAtRevision(ctx, 0, []string{"branch-a"}); !errors.Is(err, coretatrix.ErrStaleRevision) {
		t.Fatalf("expected ErrStaleRevision on rev=0 when current=1, got %v", err)
	}

	// 2. Old-revision Eventum wake (GraphRevision=0 < Revision=1): ingests delayed evidence cleanly,
	// blocks dispatch (OldRevisionBlocked=true), and dispatches 0 trials!
	_, err = bridge.PersistSourceFact(ctx, reconcile.SourceFactSubmission{
		Fact: reconcile.FactInput{
			Topic:         trigger.TopicJobSettled,
			Source:        "nectere-feed",
			LocalKey:      "old-rev-delayed",
			CampaignID:    g.Campaign,
			GraphRevision: 0,
			NodeID:        "branch-a",
			SourceKind:    "product",
		},
		Observations: []coretatrix.JobObservation{{
			JobID: "old-rev-job", TerminalGeneration: 1, NodeID: "branch-a",
			Cohort: "prod", ActuallyExposed: true, IsTreatment: true, Quality: 0.86,
		}},
		DrainNow: true,
	})
	if err != nil {
		t.Fatalf("old-rev wake failed: %v", err)
	}
	ranMu.Lock()
	ranBefore := slices.Clone(ran)
	ranMu.Unlock()
	if len(ranBefore) != 0 {
		t.Fatalf("old revision MUST NOT dispatch any trial, ran=%v", ranBefore)
	}

	// 3. Current-revision wake targeting ONLY branch-a executes ONLY branch-a (+ its waiting child once ready),
	// leaving unaffected branch-b untouched!
	_, err = bridge.PersistSourceFact(ctx, reconcile.SourceFactSubmission{
		Fact: reconcile.FactInput{
			Topic:         trigger.TopicCapacityReturned,
			Source:        "ada-tatrix",
			LocalKey:      "cap-branch-a",
			CampaignID:    g.Campaign,
			GraphRevision: 1,
			NodeID:        "branch-a",
		},
		DrainNow: true,
	})
	if err != nil {
		t.Fatalf("current-rev affected wake failed: %v", err)
	}
	ranMu.Lock()
	ranAfter := slices.Clone(ran)
	ranMu.Unlock()
	if !slices.Contains(ranAfter, "branch-a") || slices.Contains(ranAfter, "branch-b") {
		t.Fatalf("expected affected-only evaluation of branch-a without branch-b, got ran=%v", ranAfter)
	}
}

func TestUnknownOperationLookedUpBeforeRetryAndHeldOnAmbiguity(t *testing.T) {
	ctx := t.Context()

	t.Run("ambiguous_sending_slot_looked_up_then_held_when_no_durable_dedup", func(t *testing.T) {
		stateDir := t.TempDir()
		n1 := coretatrix.Node{ID: "node-op", ExpectedCostMillicents: 100}
		g := testQueueGraph("t05-ambig-op", n1)
		pin, _ := buildStandaloneTrial(t, stateDir, g, "least_slack_first")
		if _, err := coretatrix.Plan(ctx, stateDir, g, pin); err != nil {
			t.Fatal(err)
		}
		snap, err := coretatrix.InspectCampaignSnapshot(ctx, stateDir)
		if err != nil {
			t.Fatal(err)
		}

		// Commit SlotPlanned -> MarkSlotSending on Ada's existing DurableStore to simulate in-flight interrupted op.
		scope := mater.Scope{Tenant: "local", Application: "tatrix", Subject: snap.ScopeSubject, Kind: mater.Obligation}
		store, err := ada.OpenDurableStore(stateDir, scope, snap.TotalBudget)
		if err != nil {
			t.Fatal(err)
		}
		owner, err := store.BeginOwnership(scope)
		if err != nil {
			t.Fatal(err)
		}
		digest := mater.TupleDigest("tatrix.input/v1", snap.ScopeSubject, "node-op")
		proof := mater.NewPurposeProof(scope, "experiment", digest)
		guard := mater.Guard{Owner: owner, Trigger: "node-op", Version: digest, Step: 1, Revision: store.Fence().Revision}
		opID := mater.OperationID(mater.DecisionKeyFromGuard(guard).Digest(), "node-op")
		if _, err := store.CommitDecisionAndSlots(guard, store.Fence().TaskGeneration, ada.DecisionProposal{
			ModelVersion: snap.ScopeSubject, TaskGeneration: store.Fence().TaskGeneration,
			Slots: []ada.OutboxSlot{{SlotName: "node-op", ActionKind: "trial", InputDigest: digest, Purpose: "experiment", PurposeProof: proof, MaxCost: 1, Status: ada.SlotPlanned}},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.MarkSlotSending(opID, store.Fence()); err != nil {
			t.Fatal(err)
		}
		if err := store.EndOwnership(owner); err != nil {
			t.Fatal(err)
		}

		var lookupOrder []string
		var sendCalls atomic.Int32
		bridge, err := reconcile.NewBridge(reconcile.BridgeConfig{
			CampaignDir:  stateDir,
			CampaignID:   g.Campaign,
			DurableDedup: false,
			UnknownOpLookup: func(_ context.Context, id string) (effect.Lookup, ada.DeliveryReceipt, error) {
				lookupOrder = append(lookupOrder, id)
				return effect.Uncertain, ada.DeliveryReceipt{OperationID: id}, nil
			},
			UnknownOpSend: func(_ context.Context, _ ada.OutboxSlot) (ada.DeliveryReceipt, error) {
				sendCalls.Add(1)
				return ada.DeliveryReceipt{}, errors.New("must not send on uncertain without durable dedup")
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		ro, err := bridge.ReconcileUnknownOperation(ctx, opID)
		if err != nil {
			t.Fatalf("ReconcileUnknownOperation: %v", err)
		}
		if len(lookupOrder) != 1 || lookupOrder[0] != opID || sendCalls.Load() != 0 || ro.Status != ada.SlotHeld || ro.Disposition != effect.Hold {
			t.Fatalf("expected lookup first + hold on uncertainty without send, got ro=%+v lookups=%v sends=%d", ro, lookupOrder, sendCalls.Load())
		}

		// Out-of-band completely unknown operation ID is also looked up and held fail-closed without retry.
		if _, err := bridge.ReconcileUnknownOperation(ctx, "unknown-op-xyz"); !errors.Is(err, reconcile.ErrUnknownOperationAmbiguous) || sendCalls.Load() != 0 {
			t.Fatalf("expected ErrUnknownOperationAmbiguous + 0 sends for unknown op, got err=%v sends=%d", err, sendCalls.Load())
		}
	})

	t.Run("proven_absent_slot_looked_up_first_then_retried_once", func(t *testing.T) {
		stateDir := t.TempDir()
		n1 := coretatrix.Node{ID: "node-retry", ExpectedCostMillicents: 100}
		g := testQueueGraph("t05-proven-absent", n1)
		pin, _ := buildStandaloneTrial(t, stateDir, g, "least_slack_first")
		if _, err := coretatrix.Plan(ctx, stateDir, g, pin); err != nil {
			t.Fatal(err)
		}
		snap, err := coretatrix.InspectCampaignSnapshot(ctx, stateDir)
		if err != nil {
			t.Fatal(err)
		}
		scope := mater.Scope{Tenant: "local", Application: "tatrix", Subject: snap.ScopeSubject, Kind: mater.Obligation}
		store, err := ada.OpenDurableStore(stateDir, scope, snap.TotalBudget)
		if err != nil {
			t.Fatal(err)
		}
		owner, err := store.BeginOwnership(scope)
		if err != nil {
			t.Fatal(err)
		}
		digest := mater.TupleDigest("tatrix.input/v1", snap.ScopeSubject, "node-retry")
		proof := mater.NewPurposeProof(scope, "experiment", digest)
		guard := mater.Guard{Owner: owner, Trigger: "node-retry", Version: digest, Step: 1, Revision: store.Fence().Revision}
		opID := mater.OperationID(mater.DecisionKeyFromGuard(guard).Digest(), "node-retry")
		_, _ = store.CommitDecisionAndSlots(guard, store.Fence().TaskGeneration, ada.DecisionProposal{
			ModelVersion: snap.ScopeSubject, TaskGeneration: store.Fence().TaskGeneration,
			Slots: []ada.OutboxSlot{{SlotName: "node-retry", ActionKind: "trial", InputDigest: digest, Purpose: "experiment", PurposeProof: proof, MaxCost: 1, Status: ada.SlotPlanned}},
		})
		_, _ = store.MarkSlotSending(opID, store.Fence())
		_ = store.EndOwnership(owner)

		var trace []string
		bridge, err := reconcile.NewBridge(reconcile.BridgeConfig{
			CampaignDir: stateDir,
			CampaignID:  g.Campaign,
			UnknownOpLookup: func(_ context.Context, id string) (effect.Lookup, ada.DeliveryReceipt, error) {
				trace = append(trace, "lookup:"+id)
				return effect.ProvenAbsent, ada.DeliveryReceipt{OperationID: id}, nil
			},
			UnknownOpSend: func(_ context.Context, s ada.OutboxSlot) (ada.DeliveryReceipt, error) {
				trace = append(trace, "send:"+s.OperationID)
				return ada.DeliveryReceipt{OperationID: s.OperationID, Applied: true, ReceiptRef: "rcpt-once", ActualCost: 1}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		ro, err := bridge.ReconcileUnknownOperation(ctx, opID)
		if err != nil {
			t.Fatalf("ReconcileUnknownOperation(proven_absent): %v", err)
		}
		if ro.Status != ada.SlotApplied || !slices.Equal(trace, []string{"lookup:" + opID, "send:" + opID}) {
			t.Fatalf("expected [lookup, send] -> SlotApplied, got ro=%+v trace=%v", ro, trace)
		}
	})
}

func TestSingleConsumerCursorCutoverAndRollback(t *testing.T) {
	ctx := t.Context()
	stateDir := t.TempDir()
	n1 := coretatrix.Node{ID: "node-cut", ExpectedCostMillicents: 100}
	g := testQueueGraph("t05-cutover", n1)
	pin, _ := buildStandaloneTrial(t, stateDir, g, "least_slack_first")
	if _, err := coretatrix.Plan(ctx, stateDir, g, pin); err != nil {
		t.Fatal(err)
	}

	mockSrv := newFakeNectereMock(t)
	mockSrv.events = []tatrixadapter.CompletionEvent{
		{EventID: "c1", JobID: "j1", SourceKind: "product", Seq: 1, PrimaryExperimentID: "exp-cut", QualityScore: 0.8},
	}
	client, err := tatrixadapter.NewClient(tatrixadapter.ClientConfig{BaseURL: mockSrv.srv.URL, Token: mockSrv.token})
	if err != nil {
		t.Fatal(err)
	}

	legacyFeed, err := tatrixadapter.NewFeedConsumer(tatrixadapter.FeedConsumerConfig{
		Client: client, StateDir: stateDir, CursorName: "shared", OwnerID: "legacy-poller", ExperimentToNode: map[string]string{"exp-cut": "node-cut"},
	})
	if err != nil {
		t.Fatal(err)
	}
	bridgeFeed, err := tatrixadapter.NewFeedConsumer(tatrixadapter.FeedConsumerConfig{
		Client: client, StateDir: stateDir, CursorName: "shared", OwnerID: "tatrix-bridge", ExperimentToNode: map[string]string{"exp-cut": "node-cut"},
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := legacyFeed.ClaimCursorOwner("legacy-poller"); err != nil {
		t.Fatal(err)
	}
	if pr, err := legacyFeed.PollOnce(ctx); err != nil || pr.EndSeq != 1 {
		t.Fatalf("legacy poll: pr=%+v err=%v", pr, err)
	}
	// Second concurrent consumer is rejected BEFORE advancing cursor during cutover.
	if _, err := bridgeFeed.PollOnce(ctx); !errors.Is(err, tatrixadapter.ErrCursorOwnerConflict) {
		t.Fatalf("expected ErrCursorOwnerConflict while legacy holds cursor, got %v", err)
	}

	bridge, err := reconcile.NewBridge(reconcile.BridgeConfig{CampaignDir: stateDir, CampaignID: g.Campaign, FeedConsumer: bridgeFeed})
	if err != nil {
		t.Fatal(err)
	}
	cur, err := bridge.TransferFeedCursor("legacy-poller", "tatrix-bridge")
	if err != nil || cur.OwnerID != "tatrix-bridge" || cur.LastSeq != 1 {
		t.Fatalf("TransferFeedCursor: cur=%+v err=%v", cur, err)
	}
	// Old consumer is now blocked; new consumer succeeds without losing LastSeq=1.
	if _, err := legacyFeed.PollOnce(ctx); !errors.Is(err, tatrixadapter.ErrCursorOwnerConflict) {
		t.Fatalf("expected legacy consumer rejected post-cutover, got %v", err)
	}
	mockSrv.mu.Lock()
	mockSrv.events = append(mockSrv.events, tatrixadapter.CompletionEvent{EventID: "c2", JobID: "j2", SourceKind: "product", Seq: 2, PrimaryExperimentID: "exp-cut", QualityScore: 0.9})
	mockSrv.mu.Unlock()
	if pr, err := bridgeFeed.PollOnce(ctx); err != nil || pr.EndSeq != 2 {
		t.Fatalf("new consumer poll post-cutover: pr=%+v err=%v", pr, err)
	}

	// Cutover rollback preserves cursor at seq=2 and re-enables legacy consumer.
	if curBack, err := bridge.TransferFeedCursor("tatrix-bridge", "legacy-poller"); err != nil || curBack.LastSeq != 2 {
		t.Fatalf("rollback TransferFeedCursor: cur=%+v err=%v", curBack, err)
	}
}

func TestWhyCausalTraceMissingEvidenceUnknownAndPausedIngestionNoDispatch(t *testing.T) {
	ctx := t.Context()
	stateDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "eventum.db")

	nParent := coretatrix.Node{ID: "parent-eval", ExpectedCostMillicents: 100, TreatmentKey: "least_slack_first"}
	nChild := coretatrix.Node{ID: "child-followup", After: []string{"parent-eval"}, ExpectedCostMillicents: 100, TreatmentKey: "earliest_deadline_first"}
	nMissing := coretatrix.Node{ID: "missing-ev-node", ExpectedCostMillicents: 100}
	g := testQueueGraph("t05-why-paused", nParent, nChild, nMissing)
	pin, baseTrial := buildStandaloneTrial(t, stateDir, g, "least_slack_first")

	var dispatches atomic.Int32
	wrappedTrial := func(ctx context.Context, req coretatrix.Request) (coretatrix.Result, error) {
		dispatches.Add(1)
		return baseTrial(ctx, req)
	}

	if _, err := coretatrix.Plan(ctx, stateDir, g, pin); err != nil {
		t.Fatal(err)
	}

	// 1. Paused campaign ingests evidence cleanly WITHOUT dispatching any trial!
	if _, err := coretatrix.Pause(ctx, stateDir, "maintenance_window"); err != nil {
		t.Fatal(err)
	}
	bridge, err := reconcile.OpenBridge(ctx, reconcile.BridgeConfig{
		CampaignDir:   stateDir,
		CampaignID:    g.Campaign,
		EventumDBPath: dbPath,
		Trial:         wrappedTrial,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer bridge.Close()

	if _, err := bridge.PersistSourceFact(ctx, reconcile.SourceFactSubmission{
		Fact: reconcile.FactInput{
			Topic:         trigger.TopicJobSettled,
			Source:        "nectere-feed",
			LocalKey:      "paused-obs-1",
			CampaignID:    g.Campaign,
			GraphRevision: 0,
			NodeID:        "parent-eval",
			SourceKind:    "product",
		},
		Observations: []coretatrix.JobObservation{{
			JobID: "paused-job-1", TerminalGeneration: 1, NodeID: "parent-eval",
			Cohort: "prod", ActuallyExposed: true, IsTreatment: true, Quality: 0.91,
		}},
		DrainNow: true,
	}); err != nil {
		t.Fatalf("paused evidence ingest failed: %v", err)
	}
	if dispatches.Load() != 0 {
		t.Fatalf("paused campaign MUST NOT dispatch trials, got dispatches=%d", dispatches.Load())
	}

	// Verify incomplete/missing evidence stays "unknown"!
	missingOnlyObs := []coretatrix.JobObservation{{
		JobID: "incomplete-1", TerminalGeneration: 1, NodeID: "missing-ev-node",
		Cohort: "prod", MissingTelemetry: []string{"quality_missing"},
	}}
	// Brand-new node with zero observations and zero trial results MUST also stay unknown:
	wZero, err := bridge.Why(ctx, "child-followup")
	if err != nil {
		t.Fatal(err)
	}
	if !wZero.EvidenceUnknown || wZero.Explanation.EvidenceStatus != "unknown" || wZero.Explanation.Result != "unknown" {
		t.Fatalf("expected unstarted node evidence to stay unknown, got %+v", wZero.Explanation)
	}

	// Even with an observation whose telemetry is missing and zero complete samples:
	if _, err := bridge.PersistSourceFact(ctx, reconcile.SourceFactSubmission{
		Fact: reconcile.FactInput{
			Topic:         trigger.TopicJobSettled,
			Source:        "nectere-feed",
			LocalKey:      "missing-ev-1",
			CampaignID:    g.Campaign,
			GraphRevision: 0,
			NodeID:        "missing-ev-node",
			SourceKind:    "product",
		},
		Observations: missingOnlyObs,
		DrainNow:     true,
	}); err != nil {
		t.Fatal(err)
	}
	wMiss, err := bridge.Why(ctx, "missing-ev-node")
	if err != nil {
		t.Fatal(err)
	}
	if !wMiss.EvidenceUnknown || wMiss.Explanation.EvidenceStatus != "unknown" || wMiss.Explanation.Result != "unknown" {
		t.Fatalf("expected missing evidence to stay unknown in Why, got %+v", wMiss.Explanation)
	}

	// 2. Resume campaign, run parent & child via Eventum wake, then perform coordinated rollback and check Why!
	if _, err := coretatrix.Resume(ctx, stateDir, wrappedTrial, coretatrix.RunOptions{
		WakeRef: "wake:resume-exec",
		Source:  "operator-cli",
	}); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	// Persist a Nectere rollout record with StageRollback receipt for parent-eval to confirm Bridge.Why links it:
	ledger, err := tatrixadapter.NewRolloutLedgerStore(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.Put(tatrixadapter.ManagedRolloutRecord{
		ExperimentID: "exp-parent-rb",
		Campaign:     g.Campaign,
		NodeID:       "parent-eval",
		RollbackRef:  "fifo-baseline",
		Receipts: map[string]tatrixadapter.StageConfirmation{
			tatrixadapter.StageRollback: {Stage: tatrixadapter.StageRollback, Status: "rolled_back", Reference: "guardrail_breach"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := coretatrix.Rollback(ctx, stateDir, "parent-eval", "post_canary_regression"); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	wParent, err := bridge.Why(ctx, "parent-eval")
	if err == nil && (len(wParent.NectereRollouts) != 1 || !strings.Contains(wParent.Explanation.RollbackConnection, "nectere:exp-parent-rb:rolled_back")) {
		t.Fatalf("expected Bridge.Why to surface linked Nectere rollback record, got %+v", wParent)
	}
	if err != nil {
		t.Fatal(err)
	}
	wChild, err := bridge.Why(ctx, "child-followup")
	if err != nil {
		t.Fatal(err)
	}
	for _, check := range []struct {
		name string
		w    reconcile.ReconcileWhy
	}{
		{"parent-eval", wParent},
		{"child-followup", wChild},
	} {
		exp := check.w.Explanation
		if exp.Source == "" || exp.Source == "unknown" ||
			exp.Wake == "" || exp.Wake == "unknown" ||
			exp.Revision == 0 ||
			exp.Decision == "" || exp.Decision == "unknown" ||
			exp.OperationID == "" || exp.OperationID == "unknown" ||
			exp.Result == "" || exp.Result == "unknown" ||
			!strings.Contains(exp.Summary, "source=") ||
			!strings.Contains(exp.Summary, "wake=") ||
			!strings.Contains(exp.Summary, "revision=") ||
			!strings.Contains(exp.Summary, "decision=") ||
			!strings.Contains(exp.Summary, "op=") ||
			!strings.Contains(exp.Summary, "result=") ||
			!strings.Contains(exp.Summary, "rollback=") {
			t.Fatalf("%s Why missing required causal fields: %+v", check.name, exp)
		}
		if !strings.Contains(strings.ToLower(exp.RollbackConnection+exp.RollbackStatus), "roll") &&
			!strings.Contains(strings.ToLower(exp.StaleReason), "roll") {
			t.Fatalf("%s Why missing rollback connection: status=%q conn=%q stale=%q", check.name, exp.RollbackStatus, exp.RollbackConnection, exp.StaleReason)
		}
	}

	// Ensure unused imports don't creep in (explicit compile assertion of sha256/os invariants on stateDir).
	if _, err := os.Stat(filepath.Join(stateDir, "tatrix_state.json")); err != nil {
		t.Fatal(err)
	}
	_ = sha256.Size
}

func TestStartupCatchUpBoundedNoScheduler(t *testing.T) {
	ctx := t.Context()

	t.Run("bounded_dirty_campaigns_no_scheduler", func(t *testing.T) {
		const numCampaigns = 5
		const bound = 2
		bridges := make([]*reconcile.Bridge, 0, numCampaigns)
		stateDirs := make([]string, 0, numCampaigns)
		dbPaths := make([]string, 0, numCampaigns)

		for i := 0; i < numCampaigns; i++ {
			sd := t.TempDir()
			db := filepath.Join(t.TempDir(), fmt.Sprintf("ev-%d.db", i))
			camp := fmt.Sprintf("camp-dirty-%d", i+1)
			n1 := coretatrix.Node{ID: fmt.Sprintf("n-%d", i+1), ExpectedCostMillicents: 100}
			g := testQueueGraph(camp, n1)
			pin, trial := buildStandaloneTrial(t, sd, g, "least_slack_first")
			if _, err := coretatrix.Plan(ctx, sd, g, pin); err != nil {
				t.Fatalf("Plan(%s): %v", camp, err)
			}
			b, err := reconcile.OpenBridge(ctx, reconcile.BridgeConfig{
				CampaignDir:   sd,
				CampaignID:    camp,
				EventumDBPath: db,
				Trial:         trial,
			})
			if err != nil {
				t.Fatalf("OpenBridge(%s): %v", camp, err)
			}
			defer b.Close()

			if _, err := b.PersistSourceFact(ctx, reconcile.SourceFactSubmission{
				Fact: reconcile.FactInput{
					Topic:         trigger.TopicJobSettled,
					Source:        "nectere-feed",
					LocalKey:      fmt.Sprintf("missed-camp-%d", i+1),
					CampaignID:    camp,
					GraphRevision: 0,
					NodeID:        n1.ID,
					SourceKind:    "product",
				},
				Observations: []coretatrix.JobObservation{{
					JobID:              fmt.Sprintf("missed-camp-job-%d", i+1),
					TerminalGeneration: 1,
					NodeID:             n1.ID,
					Cohort:             "prod",
					ActuallyExposed:    true,
					IsTreatment:        true,
					Quality:            0.91,
				}},
				DeferWake: true,
			}); err != nil {
				t.Fatalf("PersistSourceFact(%s): %v", camp, err)
			}
			bridges = append(bridges, b)
			stateDirs = append(stateDirs, sd)
			dbPaths = append(dbPaths, db)
		}

		runtime.Gosched()
		goroutinesBefore := runtime.NumGoroutine()

		// Call 1 with bound=2: drains at most 2 dirty campaigns, leaving remaining 3 dirty.
		b1, err := reconcile.CatchUpDirtyCampaigns(ctx, bridges, bound)
		if err != nil {
			t.Fatalf("CatchUpDirtyCampaigns #1: %v", err)
		}
		if b1.ProcessedCampaigns != bound || b1.RemainingDirtyCampaigns != numCampaigns-bound {
			t.Fatalf("expected processed=%d remainingDirty=%d, got %+v", bound, numCampaigns-bound, b1)
		}
		assertNoSchedulerGoroutines(t, "CatchUpDirtyCampaigns #1", goroutinesBefore)
		for i := 0; i < numCampaigns; i++ {
			ro, err := trigger.OpenLocal(ctx, trigger.LocalConfig{DBPath: dbPaths[i], ReadOnly: true})
			if err != nil {
				t.Fatal(err)
			}
			st, ok, err := ro.LookupCampaignWake(ctx, fmt.Sprintf("camp-dirty-%d", i+1))
			_ = ro.Close()
			if err != nil || !ok {
				t.Fatalf("LookupCampaignWake(camp-%d): (%+v, %v, %v)", i+1, st, ok, err)
			}
			if i < bound && (st.Dirty || st.PendingFacts != 0) {
				t.Fatalf("expected camp-%d cleaned after call 1, got %+v", i+1, st)
			}
			if i >= bound && (!st.Dirty || st.PendingFacts != 1) {
				t.Fatalf("expected camp-%d still dirty after call 1, got %+v", i+1, st)
			}
		}

		// Call 2 drains the remaining 3 dirty campaigns to quiescence.
		b2, err := reconcile.CatchUpDirtyCampaigns(ctx, bridges, numCampaigns)
		if err != nil {
			t.Fatalf("CatchUpDirtyCampaigns #2: %v", err)
		}
		if b2.ProcessedCampaigns != numCampaigns-bound || b2.RemainingDirtyCampaigns != 0 {
			t.Fatalf("expected remaining=%d drained cleanly, got %+v", numCampaigns-bound, b2)
		}
		assertNoSchedulerGoroutines(t, "CatchUpDirtyCampaigns #2", goroutinesBefore)
		for i := 0; i < numCampaigns; i++ {
			rep, err := coretatrix.Status(ctx, stateDirs[i], "id", false)
			if err != nil || len(rep.Ledger.Rows) != 1 || rep.Ledger.Rows[0].ExposedJobs != 1 {
				t.Fatalf("camp-%d expected 1 exposed product job after catch-up, rep=%+v err=%v", i+1, rep, err)
			}
		}
	})

	t.Run("single_bridge_missed_wake_and_bounded_feed", func(t *testing.T) {
		stateDir := t.TempDir()
		dbPath := filepath.Join(t.TempDir(), "eventum-single.db")
		n1 := coretatrix.Node{ID: "n-single", ExpectedCostMillicents: 100}
		g := testQueueGraph("camp-catchup-single", n1)
		pin, trial := buildStandaloneTrial(t, stateDir, g, "least_slack_first")
		if _, err := coretatrix.Plan(ctx, stateDir, g, pin); err != nil {
			t.Fatal(err)
		}

		const totalEvents = 5
		const bound = 2
		mockSrv := newFakeNectereMock(t)
		for seq := int64(1); seq <= totalEvents; seq++ {
			mockSrv.events = append(mockSrv.events, tatrixadapter.CompletionEvent{
				Seq:                 seq,
				EventID:             fmt.Sprintf("ev-%d", seq),
				JobID:               fmt.Sprintf("feed-job-%d", seq),
				PrimaryExperimentID: "exp-catchup",
				SourceKind:          tatrixadapter.SourceKindProduct,
				PrimaryArm:          "treatment",
				HasExposure:         true,
				QualityScore:        0.88,
				TerminalGen:         1,
			})
		}

		tr := &http.Transport{DisableKeepAlives: true}
		defer tr.CloseIdleConnections()
		client, err := tatrixadapter.NewClient(tatrixadapter.ClientConfig{
			BaseURL:    mockSrv.srv.URL,
			Token:      mockSrv.token,
			HTTPClient: &http.Client{Transport: tr},
		})
		if err != nil {
			t.Fatal(err)
		}
		feed, err := tatrixadapter.NewFeedConsumer(tatrixadapter.FeedConsumerConfig{
			Client:           client,
			StateDir:         stateDir,
			CursorName:       "catchup",
			PageLimit:        bound,
			ExperimentToNode: map[string]string{"exp-catchup": "n-single"},
			OnPageCommitted: func(ctx context.Context, info tatrixadapter.PageDisposition) error {
				return coretatrix.RecordBridgeTrace(ctx, stateDir, "", nil, []coretatrix.JournalEvent{{
					Kind:   "feed",
					Detail: fmt.Sprintf("bounded feed committed seq=%d..%d imported=%d", info.StartSeq, info.EndSeq, info.ImportedCount),
				}})
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		bridge, err := reconcile.OpenBridge(ctx, reconcile.BridgeConfig{
			CampaignDir:   stateDir,
			CampaignID:    g.Campaign,
			EventumDBPath: dbPath,
			FeedConsumer:  feed,
			Trial:         trial,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer bridge.Close()

		// Also seed 2 missed Eventum wakes (DeferWake: true) before StartupCatchUp.
		for i := 1; i <= 2; i++ {
			if _, err := bridge.PersistSourceFact(ctx, reconcile.SourceFactSubmission{
				Fact: reconcile.FactInput{
					Topic:         trigger.TopicJobSettled,
					Source:        "nectere-feed",
					LocalKey:      fmt.Sprintf("missed-%d", i),
					CampaignID:    g.Campaign,
					GraphRevision: 0,
					NodeID:        "n-single",
					SourceKind:    "product",
				},
				DeferWake: true,
			}); err != nil {
				t.Fatal(err)
			}
		}

		runtime.Gosched()
		goroutinesBefore := runtime.NumGoroutine()

		// First StartupCatchUp: drains missed Eventum wakes AND bounds Nectere feed to MaxFacts=2.
		cu1, err := bridge.StartupCatchUp(ctx, reconcile.CatchUpOptions{PollFeed: true, MaxFacts: bound})
		if err != nil {
			t.Fatalf("StartupCatchUp #1: %v", err)
		}
		if !cu1.MissedWakeFound || cu1.EventumFactsDrained < 2 {
			t.Fatalf("expected missed Eventum wakes drained in call #1, got %+v", cu1)
		}
		if cu1.FeedEventsProcessed != bound || cu1.RemainingPending != totalEvents-bound || !cu1.RemainingDirty {
			t.Fatalf("expected bounded feed catch-up (processed=%d remaining=%d dirty=true), got %+v", bound, totalEvents-bound, cu1)
		}
		assertNoSchedulerGoroutines(t, "StartupCatchUp #1", goroutinesBefore)

		// Second StartupCatchUp: drains remaining 3 feed events to quiescence.
		cu2, err := bridge.StartupCatchUp(ctx, reconcile.CatchUpOptions{PollFeed: true, MaxFacts: totalEvents})
		if err != nil {
			t.Fatalf("StartupCatchUp #2: %v", err)
		}
		if cu2.FeedEventsProcessed != totalEvents-bound || cu2.RemainingPending != 0 || cu2.RemainingDirty {
			t.Fatalf("expected remaining %d feed events drained cleanly, got %+v", totalEvents-bound, cu2)
		}
		assertNoSchedulerGoroutines(t, "StartupCatchUp #2", goroutinesBefore)
		rep, err := coretatrix.Status(ctx, stateDir, "id", false)
		if err != nil || len(rep.Ledger.Rows) != 1 || rep.Ledger.Rows[0].ExposedJobs != totalEvents {
			t.Fatalf("expected %d exposed product jobs after 2 StartupCatchUp calls, rep=%+v err=%v", totalEvents, rep, err)
		}
	})
}

func assertNoSchedulerGoroutines(t *testing.T, phase string, before int) {
	t.Helper()
	for i := 0; i < 64 && runtime.NumGoroutine() > before; i++ {
		runtime.Gosched()
	}
	after := runtime.NumGoroutine()
	buf := make([]byte, 1<<16)
	n := runtime.Stack(buf, true)
	stacks := string(buf[:n])
	if strings.Contains(stacks, "tatrix/reconcile.(*Bridge).") || strings.Contains(stacks, "time.NewTicker") {
		t.Fatalf("%s left background scheduler/bridge goroutine:\n%s", phase, stacks)
	}
	if after > before {
		t.Fatalf("%s spawned persistent goroutines: before=%d after=%d\n%s", phase, before, after, stacks)
	}
}

func TestEventumDrainCursorHeldAcrossGapAndOverMaxCatchUp(t *testing.T) {
	ctx := t.Context()

	t.Run("unresolved_gap_holds_eventum_cursor_until_cleared", func(t *testing.T) {
		stateDir := t.TempDir()
		dbPath := filepath.Join(t.TempDir(), "eventum-gap.db")
		n1 := coretatrix.Node{ID: "gap-node", ExpectedCostMillicents: 100}
		g := testQueueGraph("camp-eventum-gap", n1)
		pin, trial := buildStandaloneTrial(t, stateDir, g, "least_slack_first")
		if _, err := coretatrix.Plan(ctx, stateDir, g, pin); err != nil {
			t.Fatal(err)
		}

		bridge, err := reconcile.OpenBridge(ctx, reconcile.BridgeConfig{
			CampaignDir:   stateDir,
			CampaignID:    g.Campaign,
			EventumDBPath: dbPath,
			Trial:         trial,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer bridge.Close()

		// A. Gap on very first fact: DrainedThroughSeq must stay 0, Dirty=true after Eventum Drain().
		gap1, err := bridge.PersistSourceFact(ctx, reconcile.SourceFactSubmission{
			Fact: reconcile.FactInput{
				Topic:         trigger.TopicJobSettled,
				Source:        "nectere-feed",
				LocalKey:      "gap-first",
				CampaignID:    g.Campaign,
				GraphRevision: 0,
				NodeID:        "gap-node",
				SourceKind:    "product",
				Extra:         map[string]any{"unresolved_gap": true},
			},
			Observations: []coretatrix.JobObservation{{
				JobID: "gap-job-1", TerminalGeneration: 1, NodeID: "gap-node",
				Cohort: "prod", ActuallyExposed: true, IsTreatment: true, Quality: 0.85,
			}},
			DeferWake: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := bridge.TriggerPort().Drain(ctx); err != nil {
			t.Fatalf("Drain(gap1): %v", err)
		}
		st1, ok, err := bridge.TriggerPort().LookupCampaignWake(ctx, g.Campaign)
		if err != nil || !ok || st1.DrainedThroughSeq != 0 || st1.PendingFacts != 1 || !st1.Dirty || st1.WakeActive {
			t.Fatalf("expected Eventum cursor held at 0 across first unresolved_gap fact, got st=%+v ok=%v err=%v", st1, ok, err)
		}

		// Clear gap1 via Eventum resolution fact -> drains cleanly to seq 2.
		if _, err := bridge.PersistSourceFact(ctx, reconcile.SourceFactSubmission{
			Fact: reconcile.FactInput{
				Topic:         trigger.TopicEvidenceImported,
				Source:        "nectere-feed",
				LocalKey:      "clear-gap-1",
				CampaignID:    g.Campaign,
				GraphRevision: 0,
				NodeID:        "gap-node",
				SourceKind:    "product",
				Extra:         map[string]any{"resolves_gap_id": gap1.FactReceipt.Fact.ID},
			},
			DrainNow: true,
		}); err != nil {
			t.Fatalf("PersistSourceFact(clear gap1): %v", err)
		}
		stCleared1, ok, err := bridge.TriggerPort().LookupCampaignWake(ctx, g.Campaign)
		if err != nil || !ok || stCleared1.DrainedThroughSeq < gap1.FactReceipt.Record.Seq || stCleared1.PendingFacts != 0 || stCleared1.Dirty {
			t.Fatalf("expected clean drain after clearing gap1, got st=%+v ok=%v err=%v", stCleared1, ok, err)
		}

		// B. Clean fact followed by unresolved_gap fact -> DrainedThroughSeq stops strictly BEFORE gap fact.
		cleanSub, err := bridge.PersistSourceFact(ctx, reconcile.SourceFactSubmission{
			Fact: reconcile.FactInput{
				Topic:         trigger.TopicJobSettled,
				Source:        "nectere-feed",
				LocalKey:      "clean-before-gap2",
				CampaignID:    g.Campaign,
				GraphRevision: 0,
				NodeID:        "gap-node",
				SourceKind:    "product",
			},
			Observations: []coretatrix.JobObservation{{
				JobID: "clean-job-before-gap2", TerminalGeneration: 1, NodeID: "gap-node",
				Cohort: "prod", ActuallyExposed: true, IsTreatment: true, Quality: 0.87,
			}},
			DeferWake: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		gap2, err := bridge.PersistSourceFact(ctx, reconcile.SourceFactSubmission{
			Fact: reconcile.FactInput{
				Topic:         trigger.TopicJobSettled,
				Source:        "nectere-feed",
				LocalKey:      "gap-second",
				CampaignID:    g.Campaign,
				GraphRevision: 0,
				NodeID:        "gap-node",
				SourceKind:    "product",
				Extra:         map[string]any{"unresolved_gap": true},
			},
			Observations: []coretatrix.JobObservation{{
				JobID: "gap-job-2", TerminalGeneration: 1, NodeID: "gap-node",
				Cohort: "prod", ActuallyExposed: true, IsTreatment: true, Quality: 0.90,
			}},
			DeferWake: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := bridge.TriggerPort().Drain(ctx); err != nil {
			t.Fatalf("Drain(clean + gap2): %v", err)
		}
		st2, ok, err := bridge.TriggerPort().LookupCampaignWake(ctx, g.Campaign)
		if err != nil || !ok {
			t.Fatal(err)
		}
		if st2.DrainedThroughSeq != cleanSub.FactReceipt.Record.Seq || st2.PendingFacts != 1 || !st2.Dirty || st2.WakeActive {
			t.Fatalf("expected Eventum cursor held at %d strictly before gap seq=%d with Dirty=true, got st=%+v", cleanSub.FactReceipt.Record.Seq, gap2.FactReceipt.Record.Seq, st2)
		}

		// Clearing gap2 lets both gap2 and resolution drain cleanly with Dirty=false.
		if _, err := bridge.PersistSourceFact(ctx, reconcile.SourceFactSubmission{
			Fact: reconcile.FactInput{
				Topic:         trigger.TopicEvidenceImported,
				Source:        "nectere-feed",
				LocalKey:      "clear-gap-2",
				CampaignID:    g.Campaign,
				GraphRevision: 0,
				NodeID:        "gap-node",
				SourceKind:    "product",
				Extra:         map[string]any{"resolves_gap_id": gap2.FactReceipt.Fact.ID},
			},
			DrainNow: true,
		}); err != nil {
			t.Fatalf("PersistSourceFact(clear gap2): %v", err)
		}
		stFinal, ok, err := bridge.TriggerPort().LookupCampaignWake(ctx, g.Campaign)
		if err != nil || !ok || stFinal.PendingFacts != 0 || stFinal.Dirty || stFinal.DrainedThroughSeq != stFinal.LatestFactSeq {
			t.Fatalf("expected full drain after gap2 resolution, got st=%+v ok=%v err=%v", stFinal, ok, err)
		}
		rep, err := coretatrix.Status(ctx, stateDir, "id", false)
		if err != nil || len(rep.Ledger.Rows) != 1 || rep.Ledger.Rows[0].ExposedJobs != 3 {
			t.Fatalf("expected 3 exposed product jobs after gap clears, rep=%+v err=%v", rep, err)
		}
	})

	t.Run("batch_over_max_catchup_holds_eventum_cursor_until_drained", func(t *testing.T) {
		stateDir := t.TempDir()
		dbPath := filepath.Join(t.TempDir(), "eventum-maxcap.db")
		n1 := coretatrix.Node{ID: "cap-node", ExpectedCostMillicents: 100}
		g := testQueueGraph("camp-eventum-maxcap", n1)
		pin, trial := buildStandaloneTrial(t, stateDir, g, "least_slack_first")
		if _, err := coretatrix.Plan(ctx, stateDir, g, pin); err != nil {
			t.Fatal(err)
		}

		const batchCap = 2
		const totalFacts = 5
		bridge, err := reconcile.OpenBridge(ctx, reconcile.BridgeConfig{
			CampaignDir:     stateDir,
			CampaignID:      g.Campaign,
			EventumDBPath:   dbPath,
			MaxCatchUpFacts: batchCap,
			Trial:           trial,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer bridge.Close()

		var factSeqs []uint64
		for i := 1; i <= totalFacts; i++ {
			pr, err := bridge.PersistSourceFact(ctx, reconcile.SourceFactSubmission{
				Fact: reconcile.FactInput{
					Topic:         trigger.TopicJobSettled,
					Source:        "nectere-feed",
					LocalKey:      fmt.Sprintf("cap-fact-%d", i),
					CampaignID:    g.Campaign,
					GraphRevision: 0,
					NodeID:        "cap-node",
					SourceKind:    "product",
				},
				Observations: []coretatrix.JobObservation{{
					JobID: fmt.Sprintf("cap-job-%d", i), TerminalGeneration: 1,
					NodeID: "cap-node", Cohort: "prod", ActuallyExposed: true, IsTreatment: true, Quality: 0.88,
				}},
				DeferWake: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			factSeqs = append(factSeqs, pr.FactReceipt.Record.Seq)
		}

		// Single Eventum Drain(): only batchCap=2 facts processed -> cursor MUST stop at factSeqs[1] with 3 remaining Dirty=true.
		if _, err := bridge.TriggerPort().Drain(ctx); err != nil {
			t.Fatalf("Drain(over maxCatchUp): %v", err)
		}
		st1, ok, err := bridge.TriggerPort().LookupCampaignWake(ctx, g.Campaign)
		if err != nil || !ok {
			t.Fatal(err)
		}
		if st1.DrainedThroughSeq != factSeqs[batchCap-1] || st1.DrainedFactCount != batchCap || st1.PendingFacts != totalFacts-batchCap || !st1.Dirty || st1.WakeActive {
			t.Fatalf("expected Eventum cursor held at seq=%d (%d/%d facts dirty=true), got st=%+v", factSeqs[batchCap-1], batchCap, totalFacts, st1)
		}

		// Subsequent StartupCatchUp passes drain remaining batches without losing facts.
		cu1, err := bridge.StartupCatchUp(ctx, reconcile.CatchUpOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if !cu1.RemainingDirty || cu1.RemainingPending != 1 {
			t.Fatalf("expected 1 remaining dirty fact after second batch of 2, got %+v", cu1)
		}
		cu2, err := bridge.StartupCatchUp(ctx, reconcile.CatchUpOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if cu2.RemainingDirty || cu2.RemainingPending != 0 {
			t.Fatalf("expected clean state after final batch, got %+v", cu2)
		}

		rep, err := coretatrix.Status(ctx, stateDir, "id", false)
		if err != nil || len(rep.Ledger.Rows) != 1 || rep.Ledger.Rows[0].ExposedJobs != totalFacts {
			t.Fatalf("expected all %d exposed product jobs drained without loss, rep=%+v err=%v", totalFacts, rep, err)
		}
	})
}

func seedManagedSendingSlot(t *testing.T, stateDir string, snap coretatrix.CampaignSnapshot, consumerID string, req tatrixadapter.LaunchRequest) (string, string) {
	t.Helper()
	payloadBytes, _ := json.Marshal(req)
	sum := sha256.Sum256(payloadBytes)
	inputDig := hex.EncodeToString(sum[:])

	scope := mater.Scope{Tenant: "local", Application: "tatrix", Subject: snap.ScopeSubject, Kind: mater.Obligation}
	store, err := ada.OpenDurableStore(stateDir, scope, snap.TotalBudget)
	if err != nil {
		t.Fatal(err)
	}
	rk := mater.RequestKey{Scope: scope, AuthSource: consumerID, RequestID: req.ExperimentID}
	binding := mater.RequestBinding{
		Destination: "nectere:" + req.ExperimentID, Conversation: req.Campaign, Purpose: "experiment", BodyDigest: inputDig,
	}
	if _, _, err := store.Intake(rk, binding, ada.IntakeSpec{
		SlotName:    "managed:" + req.NodeID,
		ActionKind:  "nectere_managed_rollout",
		Payload:     string(payloadBytes),
		MaxCost:     1,
		InputDigest: inputDig,
	}); err != nil {
		t.Fatal(err)
	}
	owner, err := store.BeginOwnership(scope)
	if err != nil {
		t.Fatal(err)
	}
	proof := mater.NewPurposeProof(scope, "experiment", inputDig)
	fence := store.Fence()
	guard := mater.Guard{Owner: owner, Trigger: "managed:" + req.NodeID, Version: inputDig, Step: uint64(len(store.Slots()) + 1), Revision: fence.Revision}
	opID := mater.OperationID(mater.DecisionKeyFromGuard(guard).Digest(), "managed:"+req.NodeID)
	if _, err := store.CommitDecisionAndSlots(guard, fence.TaskGeneration, ada.DecisionProposal{
		ModelVersion:   snap.ScopeSubject,
		TaskGeneration: fence.TaskGeneration,
		Slots: []ada.OutboxSlot{{
			SlotName:     "managed:" + req.NodeID,
			ActionKind:   "nectere_managed_rollout",
			Payload:      string(payloadBytes),
			Destination:  binding.Destination,
			Purpose:      "experiment",
			InputDigest:  inputDig,
			PurposeProof: proof,
			ModelVersion: snap.ScopeSubject,
			Status:       ada.SlotPlanned,
			MaxCost:      1,
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.MarkSlotSending(opID, store.Fence()); err != nil {
		t.Fatal(err)
	}
	if err := store.EndOwnership(owner); err != nil {
		t.Fatal(err)
	}
	return opID, inputDig
}

func TestDispatchManagedLaunchCrashReplayAndHeldGuard(t *testing.T) {
	ctx := t.Context()

	t.Run("slot_sending_after_ledger_commit_recovers_to_applied_without_duplicate_spend", func(t *testing.T) {
		stateDir := t.TempDir()
		dbPath := filepath.Join(t.TempDir(), "eventum-managed-applied.db")
		n1 := coretatrix.Node{ID: "node-m1", ExpectedCostMillicents: 100}
		g := testQueueGraph("camp-managed-crash1", n1)
		pin, trial := buildStandaloneTrial(t, stateDir, g, "least_slack_first")
		if _, err := coretatrix.Plan(ctx, stateDir, g, pin); err != nil {
			t.Fatal(err)
		}
		snap, err := coretatrix.InspectCampaignSnapshot(ctx, stateDir)
		if err != nil {
			t.Fatal(err)
		}

		mockSrv := newFakeNectereMock(t)
		client, err := tatrixadapter.NewClient(tatrixadapter.ClientConfig{BaseURL: mockSrv.srv.URL, Token: mockSrv.token})
		if err != nil {
			t.Fatal(err)
		}
		coord, err := tatrixadapter.NewRolloutCoordinator(tatrixadapter.RolloutCoordinatorConfig{Client: client, StateDir: stateDir})
		if err != nil {
			t.Fatal(err)
		}

		launchReq := tatrixadapter.LaunchRequest{
			Campaign:          g.Campaign,
			NodeID:            "node-m1",
			FlagKey:           "flag_m1",
			CandidateDigest:   strings.Repeat("a", 64),
			BaselineDigest:    strings.Repeat("b", 64),
			RollbackRef:       "fifo-baseline",
			Creator:           "operator",
			PolicyRev:         "v1",
			ControlDefaultOff: true,
			SmokeTested:       true,
		}
		launchReq.ExperimentID = tatrixadapter.ExperimentKey(launchReq.Campaign, launchReq.NodeID, launchReq.HypothesisVersion, launchReq.CandidateDigest, launchReq.BaselineDigest)

		// Commit SlotSending BEFORE LaunchExperiment completes, then commit LaunchExperiment on Nectere+ledger
		// (simulating crash between remote launch/ledger write and Ada SettleSlot).
		opID, _ := seedManagedSendingSlot(t, stateDir, snap, "tatrix-bridge", launchReq)
		l0, err := coord.LaunchExperiment(ctx, launchReq)
		if err != nil {
			t.Fatalf("LaunchExperiment: %v", err)
		}

		// Reopen fresh Bridge and reconcile via StartupCatchUp AND verify ReconcileUnknownOperation -> SlotApplied (NOT SlotHeld).
		reopened, err := reconcile.OpenBridge(ctx, reconcile.BridgeConfig{
			CampaignDir:        stateDir,
			CampaignID:         g.Campaign,
			EventumDBPath:      dbPath,
			Trial:              trial,
			RolloutCoordinator: coord,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()

		cu, err := reopened.StartupCatchUp(ctx, reconcile.CatchUpOptions{})
		if err != nil {
			t.Fatalf("StartupCatchUp: %v", err)
		}
		if len(cu.ReconciledOps) != 1 || cu.ReconciledOps[0].OperationID != opID || cu.ReconciledOps[0].Lookup != effect.Applied || cu.ReconciledOps[0].Status != ada.SlotApplied {
			t.Fatalf("expected SlotSending managed slot reconciled via b.ledger to SlotApplied, got %+v", cu.ReconciledOps)
		}

		// Replay DispatchManagedLaunch -> still 1 OutboxSlot, 1 MaxCost=1 spend, 1 Nectere POST.
		rev := snap.Revision
		l2, op2, err := reopened.DispatchManagedLaunch(ctx, "node-m1", launchReq, &rev)
		if err != nil || op2 != opID || l2.Record.ExperimentID != l0.Record.ExperimentID {
			t.Fatalf("replayed DispatchManagedLaunch mismatch: l2=%+v op2=%q vs %q err=%v", l2, op2, opID, err)
		}

		scope := mater.Scope{Tenant: "local", Application: "tatrix", Subject: snap.ScopeSubject, Kind: mater.Obligation}
		storeCheck, err := ada.OpenDurableStore(stateDir, scope, snap.TotalBudget)
		if err != nil {
			t.Fatal(err)
		}
		slots := storeCheck.Slots()
		if len(slots) != 1 || slots[0].OperationID != opID || slots[0].Status != ada.SlotApplied {
			t.Fatalf("expected exactly 1 SlotApplied outbox slot (no duplicate), got %+v", slots)
		}
		if spent, held := storeCheck.Budget().Spent(), storeCheck.Budget().Held(); spent != 1 || held != 0 {
			t.Fatalf("expected exactly 1 charge (spent=1, held=0), got spent=%d held=%d", spent, held)
		}
		mockSrv.mu.Lock()
		posts := mockSrv.postCount
		mockSrv.mu.Unlock()
		if posts != 1 {
			t.Fatalf("expected 1 Nectere POST across crash recovery + replay, got %d", posts)
		}
	})

	t.Run("slot_sending_before_launch_retried_once_via_reconcile_wake", func(t *testing.T) {
		stateDir := t.TempDir()
		dbPath := filepath.Join(t.TempDir(), "eventum-managed-retry.db")
		n1 := coretatrix.Node{ID: "node-m2", ExpectedCostMillicents: 100}
		g := testQueueGraph("camp-managed-crash2", n1)
		pin, trial := buildStandaloneTrial(t, stateDir, g, "least_slack_first")
		if _, err := coretatrix.Plan(ctx, stateDir, g, pin); err != nil {
			t.Fatal(err)
		}
		snap, err := coretatrix.InspectCampaignSnapshot(ctx, stateDir)
		if err != nil {
			t.Fatal(err)
		}

		mockSrv := newFakeNectereMock(t)
		client, err := tatrixadapter.NewClient(tatrixadapter.ClientConfig{BaseURL: mockSrv.srv.URL, Token: mockSrv.token})
		if err != nil {
			t.Fatal(err)
		}
		coord, err := tatrixadapter.NewRolloutCoordinator(tatrixadapter.RolloutCoordinatorConfig{Client: client, StateDir: stateDir})
		if err != nil {
			t.Fatal(err)
		}

		launchReq := tatrixadapter.LaunchRequest{
			Campaign:          g.Campaign,
			NodeID:            "node-m2",
			FlagKey:           "flag_m2",
			CandidateDigest:   strings.Repeat("c", 64),
			BaselineDigest:    strings.Repeat("d", 64),
			RollbackRef:       "fifo-baseline",
			Creator:           "operator",
			PolicyRev:         "v1",
			ControlDefaultOff: true,
			SmokeTested:       true,
		}
		launchReq.ExperimentID = tatrixadapter.ExperimentKey(launchReq.Campaign, launchReq.NodeID, launchReq.HypothesisVersion, launchReq.CandidateDigest, launchReq.BaselineDigest)

		// Crash BEFORE LaunchExperiment ran while outbox slot is SlotSending.
		opID, _ := seedManagedSendingSlot(t, stateDir, snap, "tatrix-bridge", launchReq)

		reopened, err := reconcile.OpenBridge(ctx, reconcile.BridgeConfig{
			CampaignDir:        stateDir,
			CampaignID:         g.Campaign,
			EventumDBPath:      dbPath,
			Trial:              trial,
			RolloutCoordinator: coord,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()

		// Trigger ReconcileWake path -> reconcileOpenObligationsLocked recovers SlotSending cleanly -> SlotApplied.
		wo, err := reopened.ReconcileWake(ctx, reconcile.WakeRequest{CampaignID: g.Campaign, WakeGeneration: 1})
		if err != nil {
			t.Fatalf("ReconcileWake: %v", err)
		}
		if len(wo.ReconciledOps) != 1 || wo.ReconciledOps[0].OperationID != opID || wo.ReconciledOps[0].Status != ada.SlotApplied {
			t.Fatalf("expected ReconcileWake to recover SlotSending managed rollout -> SlotApplied, got %+v", wo.ReconciledOps)
		}
		mockSrv.mu.Lock()
		posts := mockSrv.postCount
		mockSrv.mu.Unlock()
		if posts != 1 {
			t.Fatalf("expected exactly 1 Nectere launch POST after SlotSending recovery, got %d", posts)
		}
	})

	t.Run("held_managed_slot_rejected_no_second_slot_or_charge", func(t *testing.T) {
		stateDir := t.TempDir()
		dbPath := filepath.Join(t.TempDir(), "eventum-managed-held.db")
		n1 := coretatrix.Node{ID: "node-m3", ExpectedCostMillicents: 100}
		g := testQueueGraph("camp-managed-held", n1)
		pin, trial := buildStandaloneTrial(t, stateDir, g, "least_slack_first")
		if _, err := coretatrix.Plan(ctx, stateDir, g, pin); err != nil {
			t.Fatal(err)
		}
		snap, err := coretatrix.InspectCampaignSnapshot(ctx, stateDir)
		if err != nil {
			t.Fatal(err)
		}

		launchReq := tatrixadapter.LaunchRequest{
			Campaign:          g.Campaign,
			NodeID:            "node-m3",
			FlagKey:           "flag_m3",
			CandidateDigest:   strings.Repeat("e", 64),
			BaselineDigest:    strings.Repeat("f", 64),
			RollbackRef:       "fifo-baseline",
			Creator:           "operator",
			PolicyRev:         "v1",
			ControlDefaultOff: true,
			SmokeTested:       true,
		}
		launchReq.ExperimentID = tatrixadapter.ExperimentKey(launchReq.Campaign, launchReq.NodeID, launchReq.HypothesisVersion, launchReq.CandidateDigest, launchReq.BaselineDigest)
		opID, _ := seedManagedSendingSlot(t, stateDir, snap, "tatrix-bridge", launchReq)

		// Startup without RolloutCoordinator holds ambiguous SlotSending -> SlotHeld fail-closed.
		offlineBridge, err := reconcile.OpenBridge(ctx, reconcile.BridgeConfig{
			CampaignDir:   stateDir,
			CampaignID:    g.Campaign,
			EventumDBPath: dbPath,
			Trial:         trial,
		})
		if err != nil {
			t.Fatal(err)
		}
		cu, err := offlineBridge.StartupCatchUp(ctx, reconcile.CatchUpOptions{})
		_ = offlineBridge.Close()
		if err != nil || len(cu.ReconciledOps) != 1 || cu.ReconciledOps[0].Status != ada.SlotHeld {
			t.Fatalf("expected coordinator-less StartupCatchUp to hold slot safely, got cu=%+v err=%v", cu.ReconciledOps, err)
		}

		// Subsequent DispatchManagedLaunch MUST refuse SlotHeld and NEVER allocate a second slot or charge.
		mockSrv := newFakeNectereMock(t)
		client, err := tatrixadapter.NewClient(tatrixadapter.ClientConfig{BaseURL: mockSrv.srv.URL, Token: mockSrv.token})
		if err != nil {
			t.Fatal(err)
		}
		coord, err := tatrixadapter.NewRolloutCoordinator(tatrixadapter.RolloutCoordinatorConfig{Client: client, StateDir: stateDir})
		if err != nil {
			t.Fatal(err)
		}
		b2, err := reconcile.OpenBridge(ctx, reconcile.BridgeConfig{
			CampaignDir:        stateDir,
			CampaignID:         g.Campaign,
			EventumDBPath:      dbPath,
			Trial:              trial,
			RolloutCoordinator: coord,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer b2.Close()

		rev := snap.Revision
		_, retOp, err := b2.DispatchManagedLaunch(ctx, "node-m3", launchReq, &rev)
		if !errors.Is(err, reconcile.ErrUnknownOperationAmbiguous) || retOp != opID {
			t.Fatalf("expected ErrUnknownOperationAmbiguous with held opID=%q, got op=%q err=%v", opID, retOp, err)
		}

		scope := mater.Scope{Tenant: "local", Application: "tatrix", Subject: snap.ScopeSubject, Kind: mater.Obligation}
		storeCheck, err := ada.OpenDurableStore(stateDir, scope, snap.TotalBudget)
		if err != nil {
			t.Fatal(err)
		}
		slots := storeCheck.Slots()
		if len(slots) != 1 || slots[0].OperationID != opID || slots[0].Status != ada.SlotHeld {
			t.Fatalf("expected single SlotHeld outbox slot without duplicate allocation, got %+v", slots)
		}
		if spent := storeCheck.Budget().Spent(); spent != 0 {
			t.Fatalf("expected 0 spent when slot is held, got spent=%d", spent)
		}
		mockSrv.mu.Lock()
		posts := mockSrv.postCount
		mockSrv.mu.Unlock()
		if posts != 0 {
			t.Fatalf("expected 0 Nectere POSTs when managed slot is held, got %d", posts)
		}
	})
}

func ptrInt64(v int64) *int64 { return &v }
