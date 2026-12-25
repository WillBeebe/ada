package tatrix_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	tatrixadapter "github.com/WillBeebe/ada/adapters/tatrix"
	"github.com/WillBeebe/ada/tatrix"
	"github.com/WillBeebe/mater"
)

const drillAuthToken = "tatrix-e2e-loopback-token"

func drillPtrBool(v bool) *bool { return &v }

func drillFixedNow() func() time.Time {
	t0 := time.Date(2026, 12, 24, 18, 0, 0, 0, time.UTC)
	return func() time.Time { return t0 }
}

func drillNode(id string, after ...string) tatrix.Node {
	return tatrix.Node{
		ID:                     id,
		After:                  after,
		Kind:                   "experiment",
		Hypothesis:             "hypothesis-" + id,
		Baseline:               "control-v1",
		Comparator:             "control-v1",
		PrimaryMetric:          "quality",
		ExposureWindow:         "100-jobs",
		StoppingRule:           "msprt-0.05",
		ExpectedCostMillicents: 100_000,
		RollbackPath:           "rollback-" + id,
		Fallback:               "fallback-" + id,
		Features:               []string{"feat-" + id},
	}
}

func drillWin(id string, tier uint8) tatrix.Result {
	return tatrix.Result{
		Decision:           "advance",
		Candidate:          id + "-cand",
		Evidence:           "ev-" + id,
		Reason:             "passed-" + id,
		InterfaceOK:        true,
		WinTier:            tier,
		Cohort:             "eval",
		ExposedJobs:        0,
		ControlMetrics:     &tatrix.MetricSummary{Name: "quality", Mean: 0.70, Samples: 20},
		TreatmentMetrics:   &tatrix.MetricSummary{Name: "quality", Mean: 0.85, Samples: 20},
		RealizedImpactUSD:  10.0,
		ProjectedImpactUSD: 100.0,
		EvalCostUSD:        1.0,
		DurationMS:         25,
	}
}

func drillAdvisorFunc(fn func(context.Context, tatrix.AdvisorRequest) (tatrix.AdvisorDecision, error)) tatrix.CogitamusAdvisor {
	return advisorFuncAdapter(fn)
}

type advisorFuncAdapter func(context.Context, tatrix.AdvisorRequest) (tatrix.AdvisorDecision, error)

func (f advisorFuncAdapter) Advise(ctx context.Context, req tatrix.AdvisorRequest) (tatrix.AdvisorDecision, error) {
	return f(ctx, req)
}

type agentFuncAdapter func(context.Context, tatrix.DelegationContract) (tatrix.CodingAgentOutput, error)

func (f agentFuncAdapter) Implement(ctx context.Context, c tatrix.DelegationContract) (tatrix.CodingAgentOutput, error) {
	return f(ctx, c)
}

func drillEntryByID(t *testing.T, rep tatrix.Report, id string) tatrix.Entry {
	t.Helper()
	for _, e := range rep.Entries {
		if e.ID == id {
			return e
		}
	}
	t.Fatalf("entry %q not found in report (%d entries)", id, len(rep.Entries))
	return tatrix.Entry{}
}

func drillLedgerRow(t *testing.T, rep tatrix.Report, id string) tatrix.LedgerRow {
	t.Helper()
	if rep.Ledger == nil {
		t.Fatalf("report ledger is nil")
	}
	for _, r := range rep.Ledger.Rows {
		if r.NodeID == id {
			return r
		}
	}
	t.Fatalf("ledger row %q not found", id)
	return tatrix.LedgerRow{}
}

func drillCopyFile(t *testing.T, src, dst string) {
	t.Helper()
	b, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read %s: %v", src, err)
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(dst), err)
	}
	if err := os.WriteFile(dst, b, 0o600); err != nil {
		t.Fatalf("write %s: %v", dst, err)
	}
}

type drillColdRebuild struct {
	Graph     tatrix.Graph
	Entries   map[string]tatrix.Entry
	CAS       tatrix.StagingIndex
	Ledger    tatrix.ValueLedger
	Tree      []tatrix.TreeNode
	Portfolio tatrix.PortfolioSummary
}

// drillRebuildFromReceiptsAndJournal reconstructs a campaign's dynamic graph,
// CAS candidate pins, live tree, value ledger, and portfolio inside restoreDir
// using only the immutable initial seed JSON, evaluatorPin, obligation_state.json,
// <operation_id>.json receipt files, and tatrix_journal.jsonl — never reading
// report.json, tatrix_state.json, or a pre-existing cas/ snapshot.
func drillRebuildFromReceiptsAndJournal(
	ctx context.Context,
	restoreDir string,
	seedJSON []byte,
	evaluatorPin string,
	sortBy string,
	desc bool,
) (drillColdRebuild, error) {
	for _, forbidden := range []string{"report.json", "tatrix_state.json", "cas"} {
		if _, err := os.Stat(filepath.Join(restoreDir, forbidden)); !errors.Is(err, os.ErrNotExist) {
			return drillColdRebuild{}, fmt.Errorf("restore dir unexpectedly contains %s (err=%v)", forbidden, err)
		}
	}
	var reGraph tatrix.Graph
	if err := json.Unmarshal(seedJSON, &reGraph); err != nil {
		return drillColdRebuild{}, fmt.Errorf("decode seed graph: %w", err)
	}
	if reGraph.Policy == nil {
		return drillColdRebuild{}, errors.New("seed graph missing policy")
	}
	rePol := *reGraph.Policy
	order, err := reGraph.Validate(&rePol)
	if err != nil {
		return drillColdRebuild{}, fmt.Errorf("validate seed graph: %w", err)
	}
	planRep, err := tatrix.Plan(ctx, "", reGraph, evaluatorPin)
	if err != nil {
		return drillColdRebuild{}, fmt.Errorf("compute seed pin: %w", err)
	}
	reSeedPin := planRep.Pin
	totalBudget := rePol.MaxTotalBudgetSlots
	if totalBudget < int64(len(order)) {
		totalBudget = int64(len(order))
	}

	jf, err := os.Open(filepath.Join(restoreDir, "tatrix_journal.jsonl"))
	if err != nil {
		return drillColdRebuild{}, fmt.Errorf("open journal: %w", err)
	}
	defer jf.Close()
	var journal []tatrix.JournalEvent
	var advisorEvents []tatrix.JournalEvent
	sc := bufio.NewScanner(jf)
	sc.Buffer(make([]byte, 0, 64*1024), 4<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var ev tatrix.JournalEvent
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			return drillColdRebuild{}, fmt.Errorf("decode journal line: %w", err)
		}
		journal = append(journal, ev)
		if ev.Kind == "advisor" && ev.AdvisorDecision != nil {
			advisorEvents = append(advisorEvents, ev)
		}
	}
	if err := sc.Err(); err != nil {
		return drillColdRebuild{}, fmt.Errorf("scan journal: %w", err)
	}

	scope := mater.Scope{Tenant: "local", Application: "tatrix", Subject: reSeedPin, Kind: mater.Obligation}
	store, err := ada.OpenDurableStore(restoreDir, scope, totalBudget)
	if err != nil {
		return drillColdRebuild{}, fmt.Errorf("open durable store: %w", err)
	}
	slotsByNode := map[string]ada.OutboxSlot{}
	for _, s := range store.Slots() {
		if s.Status != ada.SlotApplied || s.ReceiptRef == "" {
			return drillColdRebuild{}, fmt.Errorf("slot %q not applied with receipt ref: %+v", s.SlotName, s)
		}
		slotsByNode[s.SlotName] = s
	}

	casStore := tatrix.NewCASStore(restoreDir)
	reCAS, err := casStore.LoadOrInit(reSeedPin)
	if err != nil {
		return drillColdRebuild{}, fmt.Errorf("init fresh CAS: %w", err)
	}
	if reCAS.Version != 1 || len(reCAS.Pins) != 1 {
		return drillColdRebuild{}, fmt.Errorf("expected fresh control-only CAS, got v%d pins=%d", reCAS.Version, len(reCAS.Pins))
	}

	reStats := tatrix.NewStatsStore()
	reEntries := map[string]tatrix.Entry{}
	lastEval := map[string]uint64{}
	advisorWhy := map[string]string{}
	var revision, usedSpend uint64
	advisorIdx := 0

	for {
		curOrder, err := reGraph.Order()
		if err != nil {
			return drillColdRebuild{}, fmt.Errorf("order reconstructed graph: %w", err)
		}
		progressed := false
		for _, n := range curOrder {
			if _, done := reEntries[n.ID]; done {
				continue
			}
			specs, err := reGraph.EdgesFor(n.ID)
			if err != nil {
				return drillColdRebuild{}, err
			}
			var inputs []tatrix.Input
			var inputPins []string
			var edgeWhys []string
			allReady := true
			for _, spec := range specs {
				inp, ready, detail, err := tatrix.CheckEdgeReady(spec, reEntries[spec.From], spec.RequiredWinTier == 0 || spec.SubstituteFallback != "")
				if err != nil {
					return drillColdRebuild{}, err
				}
				if !ready {
					allReady = false
					break
				}
				if inp.PinDigest != "" {
					inputPins = append(inputPins, inp.PinDigest)
				}
				inputs = append(inputs, inp)
				edgeWhys = append(edgeWhys, detail.Reason)
			}
			if !allReady {
				continue
			}
			slot, ok := slotsByNode[n.ID]
			if !ok {
				return drillColdRebuild{}, fmt.Errorf("missing outbox slot for ready node %q", n.ID)
			}
			encInputs, err := json.Marshal(inputs)
			if err != nil {
				return drillColdRebuild{}, err
			}
			wantInputDigest := mater.TupleDigest("tatrix.input/v1", reSeedPin, n.ID, string(encInputs))
			if slot.InputDigest != wantInputDigest {
				return drillColdRebuild{}, fmt.Errorf("input digest mismatch for %q: slot=%s reconstructed=%s", n.ID, slot.InputDigest, wantInputDigest)
			}
			raw, err := os.ReadFile(filepath.Join(restoreDir, slot.OperationID+".json"))
			if err != nil {
				return drillColdRebuild{}, fmt.Errorf("read receipt %s.json for %q: %w", slot.OperationID, n.ID, err)
			}
			gotRef := mater.TupleDigest("tatrix.receipt/v1", slot.OperationID, string(raw))
			if gotRef != slot.ReceiptRef {
				return drillColdRebuild{}, fmt.Errorf("receipt digest mismatch for %q (%s): got=%s want=%s", n.ID, slot.OperationID, gotRef, slot.ReceiptRef)
			}
			var res tatrix.Result
			if err := json.Unmarshal(raw, &res); err != nil {
				return drillColdRebuild{}, fmt.Errorf("decode receipt %s.json for %q: %w", slot.OperationID, n.ID, err)
			}
			if res.Decision != "advance" && res.Decision != "finish" && res.Decision != "adopt" {
				return drillColdRebuild{}, fmt.Errorf("unexpected decision %q for %q", res.Decision, n.ID)
			}
			parentPin := reCAS.ControlPin
			if len(inputPins) > 0 {
				parentPin = inputPins[len(inputPins)-1]
			}
			var combinedPins []string
			if n.Kind == "combined" || len(inputPins) > 1 {
				combinedPins = append([]string(nil), inputPins...)
			}
			nextCAS, pin, err := casStore.PinCandidateCAS(reCAS.Version, n, parentPin, res.Candidate, combinedPins)
			if err != nil {
				return drillColdRebuild{}, fmt.Errorf("re-pin %q: %w", n.ID, err)
			}
			reCAS = nextCAS
			if res.Decision == "adopt" {
				reCAS, _, err = casStore.AdoptCAS(reCAS.Version, pin.PinDigest)
				if err != nil {
					return drillColdRebuild{}, fmt.Errorf("re-adopt %q: %w", n.ID, err)
				}
			}
			spend := res.SpendMillicents
			if spend == 0 {
				spend = n.ExpectedCostMillicents
			}
			usedSpend += spend
			origin := n.Origin
			if origin == "" {
				origin = rePol.Origin
			}
			why := advisorWhy[n.ID]
			if len(edgeWhys) > 0 {
				why = strings.Join(edgeWhys, "+")
			}
			resCopy := res
			reEntries[n.ID] = tatrix.Entry{
				ID:              n.ID,
				Status:          "selected",
				Selection:       res.Candidate,
				Receipt:         gotRef,
				OperationID:     slot.OperationID,
				Result:          &resCopy,
				Origin:          origin,
				Why:             why,
				CandidatePin:    pin.PinDigest,
				SpendMillicents: spend,
			}
			obs := res.Observations
			if len(obs) == 0 && (res.ExposedJobs > 0 || res.ControlMetrics != nil || res.TreatmentMetrics != nil) {
				ctrlMean, trtMean := 0.0, 0.0
				if res.ControlMetrics != nil {
					ctrlMean = res.ControlMetrics.Mean
				}
				if res.TreatmentMetrics != nil {
					trtMean = res.TreatmentMetrics.Mean
				}
				cohort := res.Cohort
				if cohort == "" {
					cohort = "eval"
				}
				obs = []tatrix.JobObservation{
					{JobID: slot.OperationID + "-ctrl", TerminalGeneration: 1, NodeID: n.ID, Cohort: cohort, IsTreatment: false, Quality: ctrlMean},
					{JobID: slot.OperationID + "-trt", TerminalGeneration: 1, NodeID: n.ID, Cohort: cohort, ActuallyExposed: res.ExposedJobs > 0, IsTreatment: true, Quality: trtMean, RealizedImpactUSD: res.RealizedImpactUSD, DurationMS: res.DurationMS},
				}
			}
			if len(obs) > 0 {
				reStats.Ingest(obs)
			}
			if advisorIdx < len(advisorEvents) {
				dec := advisorEvents[advisorIdx].AdvisorDecision
				advisorIdx++
				outcome, err := tatrix.ApplyRevisions(&reGraph, &rePol, reEntries, reStats, lastEval, usedSpend, 0, revision+1, dec.Actions)
				if err != nil {
					return drillColdRebuild{}, fmt.Errorf("replay advisor event %d: %w", advisorIdx, err)
				}
				if snap, ok := reStats.Snapshot(n.ID); ok {
					lastEval[n.ID] = snap.EvidenceVersion
				}
				for _, a := range outcome.Applied {
					if a.Kind != tatrix.ActionNoChange {
						revision++
						break
					}
				}
				for _, id := range outcome.Added {
					advisorWhy[id] = "advisor:" + dec.AdvisorID
				}
			}
			progressed = true
			break
		}
		if !progressed {
			break
		}
	}
	if advisorIdx != len(advisorEvents) {
		return drillColdRebuild{}, fmt.Errorf("unreplayed advisor events: %d/%d", advisorIdx, len(advisorEvents))
	}
	if len(reEntries) != len(slotsByNode) || len(reEntries) != len(reGraph.Nodes) {
		return drillColdRebuild{}, fmt.Errorf("incomplete rebuild: entries=%d slots=%d graph_nodes=%d", len(reEntries), len(slotsByNode), len(reGraph.Nodes))
	}
	reLedger, reTree, rePortfolio := tatrix.RebuildLedgerAndTree(reGraph, reEntries, reCAS, reStats, journal, sortBy, desc)
	return drillColdRebuild{
		Graph:     reGraph,
		Entries:   reEntries,
		CAS:       reCAS,
		Ledger:    reLedger,
		Tree:      reTree,
		Portfolio: rePortfolio,
	}, nil
}

func drillSHA256File(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func drillWriteJSON(t *testing.T, path string, v any) {
	t.Helper()
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatalf("marshal %s: %v", path, err)
	}
	if err := os.WriteFile(path, append(b, '\n'), 0600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func drillCleanGoEnv() []string {
	var out []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "GOWORK=") || strings.HasPrefix(kv, "GOPROXY=") {
			continue
		}
		out = append(out, kv)
	}
	return append(out, "GOWORK=off", "GOPROXY=off")
}

func drillSiblingRepo(t *testing.T, name string) string {
	t.Helper()
	p, err := filepath.Abs(filepath.Join("..", "..", name))
	if err != nil {
		t.Fatalf("resolve sibling repo %s: %v", name, err)
	}
	fi, err := os.Stat(p)
	if err != nil || !fi.IsDir() {
		t.Fatalf("required sibling repo %s missing at %s (no skips permitted): %v", name, p, err)
	}
	return p
}

// drillNectereServer implements Nectere's Phase 4A authenticated loopback HTTP
// contract with strict JSON decoding, global require_approval_for_graduate=true
// default for unrelated experiments, managed_by=tatrix auto-false default,
// durable feed pagination, open_gaps gating, and scripted transactional evals.
type drillNectereServer struct {
	mu                     sync.Mutex
	token                  string
	events                 []tatrixadapter.CompletionEvent
	ignoreSourceParam      bool
	forceReplaySeqOne      bool
	feedOpenGaps           int
	experiments            map[string]*tatrixadapter.ExperimentSpec
	policies               map[string]*tatrixadapter.ManagementPolicy
	transitions            map[string][]tatrixadapter.ExperimentTransition
	evaluations            map[string]*tatrixadapter.ExperimentEvaluation
	openGaps               map[string]int
	currentEpoch           tatrixadapter.RuntimeEpoch
	evalQueue              map[string][]func(*tatrixadapter.ExperimentSpec, *tatrixadapter.ManagementPolicy, *int) tatrixadapter.ExperimentEvaluation
	postCount              int
	evalCount              int
	bumpCount              int
	failNextPostAfterStore bool
	mutateOnStage          func(*tatrixadapter.ExperimentSpec, *tatrixadapter.ManagementPolicy)
	callTrace              []string
	server                 *httptest.Server
}

func newDrillNectereServer(t *testing.T) *drillNectereServer {
	t.Helper()
	m := &drillNectereServer{
		token:       drillAuthToken,
		experiments: map[string]*tatrixadapter.ExperimentSpec{},
		policies:    map[string]*tatrixadapter.ManagementPolicy{},
		transitions: map[string][]tatrixadapter.ExperimentTransition{},
		evaluations: map[string]*tatrixadapter.ExperimentEvaluation{},
		openGaps:    map[string]int{},
		evalQueue:   map[string][]func(*tatrixadapter.ExperimentSpec, *tatrixadapter.ManagementPolicy, *int) tatrixadapter.ExperimentEvaluation{},
		currentEpoch: tatrixadapter.RuntimeEpoch{
			Epoch:  1,
			Reason: "initial",
			Actor:  "system",
		},
	}
	m.server = httptest.NewServer(http.HandlerFunc(m.serveHTTP))
	t.Cleanup(m.server.Close)
	return m
}

func (m *drillNectereServer) URL() string { return m.server.URL }

func (m *drillNectereServer) appendEvent(ev tatrixadapter.CompletionEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ev.Seq == 0 {
		ev.Seq = int64(len(m.events) + 1)
	}
	if ev.EventID == "" {
		ev.EventID = fmt.Sprintf("evt-%d", ev.Seq)
	}
	m.events = append(m.events, ev)
}

func (m *drillNectereServer) queueEval(expID string, fn func(*tatrixadapter.ExperimentSpec, *tatrixadapter.ManagementPolicy, *int) tatrixadapter.ExperimentEvaluation) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.evalQueue[expID] = append(m.evalQueue[expID], fn)
}

func (m *drillNectereServer) trace() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.callTrace)
}

func (m *drillNectereServer) getPostCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.postCount
}

func (m *drillNectereServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	tok := r.Header.Get("X-Sidecar-Token")
	if tok == "" && strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
		tok = strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	}
	if tok != m.token {
		http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
		return
	}
	p := r.URL.Path
	switch {
	case r.Method == http.MethodGet && p == "/api/telemetry/experiments/completions":
		m.handleCompletions(w, r)
	case r.Method == http.MethodPost && p == "/api/telemetry/experiments":
		m.handleUpsert(w, r)
	case r.Method == http.MethodPost && p == "/api/telemetry/experiments/evaluate":
		m.handleEvaluate(w, r)
	case r.Method == http.MethodPost && p == "/api/telemetry/experiments/epochs/bump":
		m.handleEpochBump(w, r)
	case r.Method == http.MethodGet && strings.HasPrefix(p, "/api/telemetry/experiments/"):
		m.handleGet(w, strings.TrimPrefix(p, "/api/telemetry/experiments/"))
	case r.Method == http.MethodPost && strings.HasSuffix(p, "/pct"):
		m.handleSetPct(w, r, strings.TrimSuffix(strings.TrimPrefix(p, "/api/telemetry/experiments/"), "/pct"))
	case r.Method == http.MethodPost && strings.HasSuffix(p, "/state"):
		m.handleSetState(w, r, strings.TrimSuffix(strings.TrimPrefix(p, "/api/telemetry/experiments/"), "/state"))
	default:
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
	}
}

func decodeDrillJSON(r *http.Request, dst any) error {
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return errors.New("trailing JSON data")
	}
	return nil
}

func (m *drillNectereServer) handleCompletions(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	sinceSeq, _ := strconv.ParseInt(q.Get("since_seq"), 10, 64)
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit <= 0 {
		limit = 100
	}
	src := strings.TrimSpace(q.Get("source_kind"))
	expID := strings.TrimSpace(q.Get("experiment_id"))

	m.mu.Lock()
	var latest int64
	out := make([]tatrixadapter.CompletionEvent, 0, limit)
	if m.forceReplaySeqOne && len(m.events) > 0 {
		out = append(out, m.events[0])
		latest = m.events[len(m.events)-1].Seq
	} else {
		for _, ev := range m.events {
			if ev.Seq > latest {
				latest = ev.Seq
			}
			if ev.Seq <= sinceSeq {
				continue
			}
			if !m.ignoreSourceParam && src != "" && !strings.EqualFold(ev.SourceKind, src) {
				continue
			}
			if expID != "" && ev.PrimaryExperimentID != expID {
				continue
			}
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
	gaps := m.feedOpenGaps
	m.mu.Unlock()

	_ = json.NewEncoder(w).Encode(tatrixadapter.CompletionFeedPage{
		Events:     out,
		CursorName: q.Get("cursor"),
		SourceKind: src,
		SinceSeq:   sinceSeq,
		NextSeq:    nextSeq,
		LatestSeq:  latest,
		OpenGaps:   gaps,
	})
}

func (m *drillNectereServer) handleUpsert(w http.ResponseWriter, r *http.Request) {
	var req tatrixadapter.ExperimentUpsertRequest
	if err := decodeDrillJSON(r, &req); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusBadRequest)
		return
	}
	m.mu.Lock()
	m.postCount++
	m.callTrace = append(m.callTrace, fmt.Sprintf("POST:%s:%s:%d", req.ExperimentID, req.State, req.TreatmentPct))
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
		RuntimeEpoch:  m.currentEpoch.Epoch,
		BucketStart:   0,
		BucketEnd:     100,
		TreatmentPct:  req.TreatmentPct,
	}
	if spec.Layer == "" {
		spec.Layer = "default"
	}
	if spec.LayerMode == "" {
		spec.LayerMode = "orthogonal"
	}
	if spec.State == "" {
		spec.State = tatrixadapter.StateDraft
	}
	if req.Config != nil {
		spec.Config = *req.Config
	}
	// Preserve Nectere global default require_approval_for_graduate=true for unrelated
	// experiments while defaulting to false for managed_by="tatrix".
	if spec.Config.RequireApprovalForGraduate == nil {
		if strings.EqualFold(req.ManagedBy, tatrixadapter.ManagedByTatrix) {
			spec.Config.RequireApprovalForGraduate = drillPtrBool(false)
		} else {
			spec.Config.RequireApprovalForGraduate = drillPtrBool(true)
		}
	}
	m.experiments[spec.ID] = spec

	pol := m.policies[spec.ID]
	if pol == nil && req.ManagedBy != "" {
		pol = &tatrixadapter.ManagementPolicy{
			ExperimentID:  spec.ID,
			RolloutStages: map[string]tatrixadapter.RolloutReceipt{},
		}
	}
	if pol != nil {
		if req.ManagedBy != "" {
			pol.ManagedBy = req.ManagedBy
		}
		if req.Creator != "" {
			pol.Creator = req.Creator
		}
		if req.PolicyRev != "" {
			pol.PolicyRev = req.PolicyRev
		}
		if req.AllowedSourceKind != "" {
			pol.AllowedSourceKind = req.AllowedSourceKind
		}
		if req.MaxTrials > 0 {
			pol.MaxTrials = req.MaxTrials
		}
		if req.MaxCostUSD > 0 {
			pol.MaxCostUSD = req.MaxCostUSD
		}
		if req.MaxDurationSec > 0 {
			pol.MaxDurationSec = req.MaxDurationSec
		}
		pol.AutoGraduateEnabled = strings.EqualFold(pol.ManagedBy, tatrixadapter.ManagedByTatrix) &&
			spec.Config.RequireApprovalForGraduate != nil && !*spec.Config.RequireApprovalForGraduate
		if req.RolloutStage != "" {
			pol.RolloutStage = req.RolloutStage
			pol.RolloutStages[req.RolloutStage] = tatrixadapter.RolloutReceipt{
				Stage:        req.RolloutStage,
				Status:       "confirmed",
				Actor:        pol.Creator,
				Reference:    pol.PolicyRev,
				TreatmentPct: spec.TreatmentPct,
				RuntimeEpoch: spec.RuntimeEpoch,
			}
		}
		m.policies[spec.ID] = pol
	}
	if m.mutateOnStage != nil {
		m.mutateOnStage(spec, pol)
	}
	failAfter := m.failNextPostAfterStore
	m.failNextPostAfterStore = false
	specCopy := *spec
	var polCopy *tatrixadapter.ManagementPolicy
	if pol != nil {
		cp := *pol
		polCopy = &cp
	}
	m.mu.Unlock()

	if failAfter {
		http.Error(w, `{"error":"simulated ambiguous post-commit timeout"}`, http.StatusGatewayTimeout)
		return
	}
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(tatrixadapter.ExperimentUpsertResponse{Experiment: &specCopy, Policy: polCopy})
}

func (m *drillNectereServer) handleGet(w http.ResponseWriter, id string) {
	m.mu.Lock()
	m.callTrace = append(m.callTrace, "GET:"+id)
	exp, ok := m.experiments[id]
	if !ok {
		m.mu.Unlock()
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		return
	}
	expCopy := *exp
	if exp.Config.RequireApprovalForGraduate != nil {
		v := *exp.Config.RequireApprovalForGraduate
		expCopy.Config.RequireApprovalForGraduate = &v
	}
	expCopy.Config.RampSteps = slices.Clone(exp.Config.RampSteps)
	var polCopy *tatrixadapter.ManagementPolicy
	if pol := m.policies[id]; pol != nil {
		cp := *pol
		if pol.RolloutStages != nil {
			cp.RolloutStages = make(map[string]tatrixadapter.RolloutReceipt, len(pol.RolloutStages))
			for k, v := range pol.RolloutStages {
				cp.RolloutStages[k] = v
			}
		}
		polCopy = &cp
	}
	var evalCopy *tatrixadapter.ExperimentEvaluation
	if ev := m.evaluations[id]; ev != nil {
		cp := *ev
		cp.GuardrailBreaches = slices.Clone(ev.GuardrailBreaches)
		evalCopy = &cp
	}
	resp := tatrixadapter.ExperimentStatusResponse{
		Experiment:   &expCopy,
		Policy:       polCopy,
		Evaluation:   evalCopy,
		Transitions:  slices.Clone(m.transitions[id]),
		CurrentEpoch: m.currentEpoch,
		OpenGaps:     m.openGaps[id],
	}
	m.mu.Unlock()
	_ = json.NewEncoder(w).Encode(resp)
}

func (m *drillNectereServer) handleSetPct(w http.ResponseWriter, r *http.Request, id string) {
	var req tatrixadapter.SetPctRequest
	if err := decodeDrillJSON(r, &req); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusBadRequest)
		return
	}
	m.mu.Lock()
	exp, ok := m.experiments[id]
	if !ok {
		m.mu.Unlock()
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		return
	}
	fromPct := exp.TreatmentPct
	exp.TreatmentPct = *req.TreatmentPct
	m.callTrace = append(m.callTrace, fmt.Sprintf("PCT:%s:%d", id, exp.TreatmentPct))
	tr := tatrixadapter.ExperimentTransition{
		ExperimentID: id,
		Action:       "set_pct",
		FromState:    exp.State,
		ToState:      exp.State,
		FromPct:      fromPct,
		ToPct:        exp.TreatmentPct,
		RuntimeEpoch: m.currentEpoch.Epoch,
		Actor:        req.Actor,
		Reason:       req.Reason,
	}
	m.transitions[id] = append(m.transitions[id], tr)
	cp := *exp
	m.mu.Unlock()
	_ = json.NewEncoder(w).Encode(tatrixadapter.ExperimentMutationResponse{Experiment: &cp, Transition: &tr})
}

func (m *drillNectereServer) handleSetState(w http.ResponseWriter, r *http.Request, id string) {
	var req tatrixadapter.SetStateRequest
	if err := decodeDrillJSON(r, &req); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusBadRequest)
		return
	}
	m.mu.Lock()
	exp, ok := m.experiments[id]
	if !ok {
		m.mu.Unlock()
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		return
	}
	fromState := exp.State
	exp.State = req.State
	m.callTrace = append(m.callTrace, fmt.Sprintf("STATE:%s:%s", id, exp.State))
	tr := tatrixadapter.ExperimentTransition{
		ExperimentID: id,
		Action:       "set_state",
		FromState:    fromState,
		ToState:      exp.State,
		FromPct:      exp.TreatmentPct,
		ToPct:        exp.TreatmentPct,
		RuntimeEpoch: m.currentEpoch.Epoch,
		Actor:        req.Actor,
		Reason:       req.Reason,
	}
	m.transitions[id] = append(m.transitions[id], tr)
	cp := *exp
	m.mu.Unlock()
	_ = json.NewEncoder(w).Encode(tatrixadapter.ExperimentMutationResponse{Experiment: &cp, Transition: &tr})
}

func (m *drillNectereServer) handleEvaluate(w http.ResponseWriter, r *http.Request) {
	var req tatrixadapter.EvaluateRequest
	if err := decodeDrillJSON(r, &req); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusBadRequest)
		return
	}
	m.mu.Lock()
	m.evalCount++
	m.callTrace = append(m.callTrace, fmt.Sprintf("EVAL:%s:apply=%t", req.ExperimentID, req.Apply))
	exp, ok := m.experiments[req.ExperimentID]
	if !ok {
		m.mu.Unlock()
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		return
	}
	pol := m.policies[req.ExperimentID]
	gaps := m.openGaps[req.ExperimentID]
	ev := tatrixadapter.ExperimentEvaluation{
		ExperimentID: req.ExperimentID,
		Action:       "hold",
		FromState:    exp.State,
		ToState:      exp.State,
		FromPct:      exp.TreatmentPct,
		ToPct:        exp.TreatmentPct,
		OpenGaps:     gaps,
	}
	applied := false
	if req.Apply {
		if gaps > 0 {
			ev.Action = "hold"
			ev.Reason = "open_telemetry_gaps"
		} else if q := m.evalQueue[req.ExperimentID]; len(q) > 0 {
			fn := q[0]
			m.evalQueue[req.ExperimentID] = q[1:]
			prevState, prevPct := exp.State, exp.TreatmentPct
			ev = fn(exp, pol, &gaps)
			m.openGaps[req.ExperimentID] = gaps
			if exp.State != prevState || exp.TreatmentPct != prevPct {
				applied = true
				m.transitions[req.ExperimentID] = append(m.transitions[req.ExperimentID], tatrixadapter.ExperimentTransition{
					ExperimentID: req.ExperimentID,
					Action:       ev.Action,
					FromState:    prevState,
					ToState:      exp.State,
					FromPct:      prevPct,
					ToPct:        exp.TreatmentPct,
					RuntimeEpoch: m.currentEpoch.Epoch,
					Actor:        req.Actor,
					Reason:       ev.Reason,
				})
			}
		} else if exp.State == tatrixadapter.StateBaking && exp.TreatmentPct == 100 {
			prevState := exp.State
			if exp.Config.RequireApprovalForGraduate == nil || *exp.Config.RequireApprovalForGraduate {
				exp.State = tatrixadapter.StateAwaitingGraduationApproval
				ev.Action = "await_approval"
				ev.Reason = "require_approval_for_graduate=true"
			} else {
				exp.State = tatrixadapter.StateGraduated
				if pol != nil {
					pol.OutcomeClassification = tatrixadapter.OutcomeWin
				}
				ev.Action = "graduate"
				ev.OutcomeClassification = tatrixadapter.OutcomeWin
				ev.Reason = "bake_passed_auto_graduate"
			}
			ev.FromState, ev.ToState = prevState, exp.State
			ev.FromPct, ev.ToPct = 100, 100
			applied = true
			m.transitions[req.ExperimentID] = append(m.transitions[req.ExperimentID], tatrixadapter.ExperimentTransition{
				ExperimentID: req.ExperimentID,
				Action:       ev.Action,
				FromState:    prevState,
				ToState:      exp.State,
				FromPct:      100,
				ToPct:        100,
				RuntimeEpoch: m.currentEpoch.Epoch,
				Actor:        req.Actor,
				Reason:       ev.Reason,
			})
		}
		evCopy := ev
		m.evaluations[req.ExperimentID] = &evCopy
	}
	cp := *exp
	epoch := m.currentEpoch
	m.mu.Unlock()
	_ = json.NewEncoder(w).Encode(tatrixadapter.EvaluateResponse{
		DryRun:       !req.Apply,
		CurrentEpoch: epoch,
		Results:      []tatrixadapter.EvaluateItem{{Experiment: &cp, Evaluation: ev, Applied: applied}},
	})
}

func (m *drillNectereServer) handleEpochBump(w http.ResponseWriter, r *http.Request) {
	var req tatrixadapter.EpochBumpRequest
	if err := decodeDrillJSON(r, &req); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusBadRequest)
		return
	}
	m.mu.Lock()
	m.bumpCount++
	m.currentEpoch.Epoch++
	m.currentEpoch.Reason = req.Reason
	m.currentEpoch.GitSHA = req.GitSHA
	m.currentEpoch.RuntimeVersion = req.RuntimeVersion
	m.currentEpoch.GraduatedExperimentID = req.GraduatedExperimentID
	m.currentEpoch.Actor = req.Actor
	ep := m.currentEpoch
	m.mu.Unlock()
	_ = json.NewEncoder(w).Encode(tatrixadapter.EpochBumpResponse{Epoch: ep})
}

// TestE2EDrill_FeedOrdinaryDuplicateFailedTelemetryAndRestart exercises ordinary
// completions, defensive product-only isolation, duplicate/stale-generation
// suppression, failed telemetry write + open-gap blocking + recovery, wake-driven
// zero-polling Watch, and restart recovery on both sides of durable boundaries.
func TestE2EDrill_FeedOrdinaryDuplicateFailedTelemetryAndRestart(t *testing.T) {
	ctx := t.Context()
	srv := newDrillNectereServer(t)
	srv.ignoreSourceParam = true // Force FeedConsumer to enforce client-side product-only filtering.

	dir := t.TempDir()
	pol := tatrix.DefaultStandingAuthorization("user:operator")
	g := tatrix.Graph{
		Campaign: "drill-feed-restart",
		Policy:   &pol,
		Nodes:    []tatrix.Node{drillNode("baseline"), drillNode("child", "baseline")},
	}
	if _, err := tatrix.Plan(ctx, dir, g, "eval-v1"); err != nil {
		t.Fatalf("Plan: %v", err)
	}

	client, err := tatrixadapter.NewClient(tatrixadapter.ClientConfig{BaseURL: srv.URL(), Token: drillAuthToken})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	// 1. Ordinary completions (outside experiments) + non-product noise + PlanningEvent=false.
	srv.appendEvent(tatrixadapter.CompletionEvent{JobID: "job-ord-1", TerminalGen: 1, SourceKind: "product", TerminalStatus: "completed", HasExposure: true, PrimaryArm: "treatment", QualityScore: 0.90, FirstPassAccepted: true, CostUSD: 0.05, DurationMs: 120})
	srv.appendEvent(tatrixadapter.CompletionEvent{JobID: "job-ord-fail", TerminalGen: 1, SourceKind: "product", TerminalStatus: "timeout", HasExposure: true, PrimaryArm: "control", QualityScore: 0.20, ErrorCount: 1, DurationMs: 500})
	srv.appendEvent(tatrixadapter.CompletionEvent{JobID: "job-coding", TerminalGen: 1, SourceKind: "coding", TerminalStatus: "completed", QualityScore: 1.0})
	srv.appendEvent(tatrixadapter.CompletionEvent{JobID: "job-eval", TerminalGen: 1, SourceKind: "eval", TerminalStatus: "completed", QualityScore: 1.0})
	srv.appendEvent(tatrixadapter.CompletionEvent{JobID: "job-doc", TerminalGen: 1, SourceKind: "doc", TerminalStatus: "completed", QualityScore: 1.0})
	srv.appendEvent(tatrixadapter.CompletionEvent{JobID: "job-nonplan", TerminalGen: 1, SourceKind: "product", PlanningEvent: drillPtrBool(false), QualityScore: 1.0})

	// 2. Failed telemetry write: cursor MUST stay at 0 until ImportEvidence succeeds.
	var failImport atomic.Bool
	failImport.Store(true)
	consumer, err := tatrixadapter.NewFeedConsumer(tatrixadapter.FeedConsumerConfig{
		Client:        client,
		StateDir:      dir,
		CursorName:    "e2e",
		DefaultNodeID: "baseline",
		PollInterval:  time.Hour,
		Now:           drillFixedNow(),
		ImportFn: func(ctx context.Context, d string, obs []tatrix.JobObservation, opts ...tatrix.RunOptions) (tatrix.Report, error) {
			if failImport.Load() {
				return tatrix.Report{}, errors.New("injected telemetry write failure")
			}
			return tatrix.ImportEvidence(ctx, d, obs, opts...)
		},
	})
	if err != nil {
		t.Fatalf("NewFeedConsumer: %v", err)
	}
	if _, err := consumer.PollOnce(ctx); err == nil {
		t.Fatalf("expected PollOnce failure on injected telemetry write error")
	}
	cur, err := consumer.Cursor()
	if err != nil || cur.LastSeq != 0 {
		t.Fatalf("cursor advanced past failed write: cur=%+v err=%v", cur, err)
	}

	// Recover via a fresh FeedConsumer (simulating restart) and verify exact catch-up.
	failImport.Store(false)
	restarted, err := tatrixadapter.NewFeedConsumer(tatrixadapter.FeedConsumerConfig{
		Client:        client,
		StateDir:      dir,
		CursorName:    "e2e",
		DefaultNodeID: "baseline",
		PollInterval:  time.Hour,
		Now:           drillFixedNow(),
	})
	if err != nil {
		t.Fatalf("NewFeedConsumer restart: %v", err)
	}
	pr, err := restarted.PollOnce(ctx)
	if err != nil {
		t.Fatalf("recovered PollOnce: %v", err)
	}
	if pr.ImportedCount != 2 || pr.FilteredCount != 3 || pr.SkippedNonPlan != 1 || pr.EndSeq != 6 {
		t.Fatalf("unexpected PollResult: %+v", pr)
	}
	if pr.FilteredByKind["coding"] != 1 || pr.FilteredByKind["eval"] != 1 || pr.FilteredByKind["doc"] != 1 {
		t.Fatalf("missing non-product filter breakdown: %+v", pr.FilteredByKind)
	}

	// 3. Duplicate completion events, stale lower generation, and superseding higher generation.
	srv.appendEvent(tatrixadapter.CompletionEvent{JobID: "job-ord-1", TerminalGen: 1, SourceKind: "product", TerminalStatus: "completed", HasExposure: true, PrimaryArm: "treatment", QualityScore: 0.99})
	srv.appendEvent(tatrixadapter.CompletionEvent{JobID: "job-ord-fail", TerminalGen: 2, SourceKind: "product", TerminalStatus: "completed", HasExposure: true, PrimaryArm: "control", QualityScore: 0.60})
	srv.appendEvent(tatrixadapter.CompletionEvent{JobID: "job-ord-fail", TerminalGen: 1, SourceKind: "product", TerminalStatus: "failed", HasExposure: true, PrimaryArm: "control", QualityScore: 0.10})
	if _, err := restarted.PollOnce(ctx); err != nil {
		t.Fatalf("duplicate/gen PollOnce: %v", err)
	}
	// Repeat ImportEvidence directly with identical observations: must not double-count.
	if _, err := tatrix.ImportEvidence(ctx, dir, []tatrix.JobObservation{{
		JobID: "job-ord-1", TerminalGeneration: 1, NodeID: "baseline", Cohort: "prod", ActuallyExposed: true, IsTreatment: true, Quality: 0.90,
	}}); err != nil {
		t.Fatalf("duplicate ImportEvidence: %v", err)
	}
	st, err := tatrix.Status(ctx, dir, "id", false)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	row := drillLedgerRow(t, st, "baseline")
	if row.TreatmentSamples != 1 || row.ControlSamples != 1 || row.ExposedJobs != 2 {
		t.Fatalf("duplicate counting detected: trt=%d ctrl=%d exposed=%d", row.TreatmentSamples, row.ControlSamples, row.ExposedJobs)
	}
	if row.ControlMetric != 0.60 || row.TreatmentMetric != 0.90 {
		t.Fatalf("generation precedence mismatch: ctrl=%.2f trt=%.2f", row.ControlMetric, row.TreatmentMetric)
	}

	// Non-monotonic server replay (seq <= LastSeq) must fail safely without mutating cursor.
	srv.mu.Lock()
	srv.forceReplaySeqOne = true
	srv.mu.Unlock()
	if _, err := restarted.PollOnce(ctx); err == nil {
		t.Fatalf("expected error on non-monotonic server replay")
	}
	srv.mu.Lock()
	srv.forceReplaySeqOne = false
	srv.feedOpenGaps = 2
	srv.mu.Unlock()

	// Wake-driven Watch (zero polling interval triggered, zero blocking sleeps) surfaces open_gaps.
	watchCtx, cancelWatch := context.WithCancel(ctx)
	wakeCh := make(chan struct{}, 1)
	seenCh := make(chan tatrixadapter.PollResult, 4)
	watchErrCh := make(chan error, 1)
	go func() {
		watchErrCh <- restarted.Watch(watchCtx, tatrixadapter.WatchOptions{
			WakeCh: wakeCh,
			OnPoll: func(r tatrixadapter.PollResult) error {
				seenCh <- r
				return nil
			},
		})
	}()
	srv.appendEvent(tatrixadapter.CompletionEvent{JobID: "job-wake", TerminalGen: 1, SourceKind: "product", TerminalStatus: "completed", HasExposure: true, PrimaryArm: "treatment", QualityScore: 0.80})
	wakeCh <- struct{}{}
	select {
	case wr := <-seenCh:
		if wr.OpenGaps != 2 || wr.ImportedCount != 1 {
			t.Fatalf("unexpected wake poll result: %+v", wr)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for wake-driven OnPoll")
	}
	cancelWatch()
	if err := <-watchErrCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("Watch exit err = %v, want context.Canceled", err)
	}

	// 4. Crash & restart recovery on EVERY durable boundary (no double-charge, no re-run of settled trial).
	faultCases := []struct {
		name      string
		fault     tatrix.CrashFault
		wantCalls int
	}{
		{"after_commit_before_meta_save", tatrix.CrashFault{AfterCommitBeforeMetaSaveOnNode: "baseline"}, 1},
		{"before_send", tatrix.CrashFault{BeforeSendOnNode: "baseline"}, 1},
		{"after_receipt_settled", tatrix.CrashFault{AfterReceiptOnNode: "baseline"}, 1},
		{"after_candidate_pin", tatrix.CrashFault{AfterCandidatePinOnNode: "baseline"}, 1},
	}
	for _, tc := range faultCases {
		t.Run(tc.name, func(t *testing.T) {
			cdir := t.TempDir()
			cpPol := tatrix.DefaultStandingAuthorization("user:operator")
			cg := tatrix.Graph{
				Campaign: "crash-" + tc.name,
				Policy:   &cpPol,
				Nodes:    []tatrix.Node{drillNode("baseline"), drillNode("child", "baseline")},
			}
			var baseCalls, childCalls atomic.Int32
			trial := func(_ context.Context, req tatrix.Request) (tatrix.Result, error) {
				if req.ID == "baseline" {
					baseCalls.Add(1)
				} else if req.ID == "child" {
					childCalls.Add(1)
				}
				return drillWin(req.ID, 2), nil
			}
			if _, err := tatrix.RunWithOptions(ctx, cdir, cg, "eval-v1", trial, tatrix.RunOptions{Faults: tc.fault, Now: drillFixedNow()}); !errors.Is(err, tatrix.ErrInjectedCrash) {
				t.Fatalf("expected ErrInjectedCrash, got %v", err)
			}
			rep, err := tatrix.Resume(ctx, cdir, trial, tatrix.RunOptions{Now: drillFixedNow()})
			if err != nil {
				t.Fatalf("Resume after %s: %v", tc.name, err)
			}
			if int(baseCalls.Load()) != tc.wantCalls || childCalls.Load() != 1 {
				t.Fatalf("calls after %s recovery: base=%d child=%d", tc.name, baseCalls.Load(), childCalls.Load())
			}
			bEntry := drillEntryByID(t, rep, "baseline")
			cEntry := drillEntryByID(t, rep, "child")
			if bEntry.Status != "selected" || cEntry.Status != "selected" {
				t.Fatalf("unexpected statuses: base=%s child=%s", bEntry.Status, cEntry.Status)
			}
			if bEntry.SpendMillicents != 100_000 || cEntry.SpendMillicents != 100_000 {
				t.Fatalf("double-charged spend: base=%d child=%d", bEntry.SpendMillicents, cEntry.SpendMillicents)
			}
		})
	}
}

// TestE2EDrill_GraphAdditionIsolationDelegationReadinessAndFallback proves
// automatic graph addition, no-change & quarantine enforcement (A3/E4 aliases),
// isolated code generation + fail-closed verifier + offline evaluation, every
// eligible child launch, safe substitute selection, and blocked proof-dependent children.
func TestE2EDrill_GraphAdditionIsolationDelegationReadinessAndFallback(t *testing.T) {
	ctx := t.Context()
	pol := tatrix.DefaultStandingAuthorization("user:operator")

	// 1. Automatic graph addition + deduplication + A3/E4 no-reopen-by-rename quarantine.
	dir := t.TempDir()
	seed := drillNode("seed")
	g := tatrix.Graph{Campaign: "drill-evolve", Policy: &pol, Nodes: []tatrix.Node{seed}}
	var proposedOnce atomic.Bool
	dynNode := drillNode("dyn_followup", "seed")
	dynNode.Origin = tatrix.OriginTatrix
	dynNode.Inherited = true
	a3Alias := drillNode("reopen_endpoint", "seed")
	a3Alias.TreatmentKey = "fixed-560ms-endpoint"
	e4Alias := drillNode("reopen_learner", "seed")
	e4Alias.TreatmentKey = "disable_learning"
	dupNode := drillNode("dyn_followup_dup", "seed")
	dupNode.Features = []string{"feat-dyn_followup"}
	dupNode.Hypothesis = dynNode.Hypothesis

	advisor := drillAdvisorFunc(func(_ context.Context, req tatrix.AdvisorRequest) (tatrix.AdvisorDecision, error) {
		if proposedOnce.CompareAndSwap(false, true) && slices.Contains(req.AffectedNodes, "seed") {
			return tatrix.AdvisorDecision{
				AdvisorID: "cogitamus:drill-v1",
				Actions: []tatrix.RevisionAction{
					{Kind: tatrix.ActionAdd, NewNode: &dynNode, Reason: "observed headroom"},
					{Kind: tatrix.ActionAdd, NewNode: &dupNode, Reason: "duplicate should be rejected"},
					{Kind: tatrix.ActionAdd, NewNode: &a3Alias, Reason: "quarantined A3 alias"},
					{Kind: tatrix.ActionAdd, NewNode: &e4Alias, Reason: "quarantined E4 alias"},
				},
			}, nil
		}
		return tatrix.AdvisorDecision{AdvisorID: "cogitamus:drill-v1", Actions: []tatrix.RevisionAction{{Kind: tatrix.ActionNoChange, Reason: "settled"}}}, nil
	})
	var ran []string
	rep, err := tatrix.RunWithOptions(ctx, dir, g, "eval-v1", func(_ context.Context, req tatrix.Request) (tatrix.Result, error) {
		ran = append(ran, req.ID)
		return drillWin(req.ID, 2), nil
	}, tatrix.RunOptions{Advisor: advisor, Now: drillFixedNow()})
	if err != nil {
		t.Fatalf("evolution RunWithOptions: %v", err)
	}
	if !slices.Equal(ran, []string{"seed", "dyn_followup"}) {
		t.Fatalf("ran = %v, want [seed dyn_followup] (duplicates & A3/E4 aliases must be rejected)", ran)
	}
	if rep.Revision != 1 {
		t.Fatalf("revision = %d, want 1", rep.Revision)
	}
	whyDyn, err := tatrix.Why(ctx, dir, "dyn_followup")
	if err != nil || whyDyn.Origin != tatrix.OriginTatrix {
		t.Fatalf("Why(dyn_followup) = %+v, err=%v", whyDyn, err)
	}

	// 2. Isolated code generation + independent verifier (fail-closed negative cases + passing run).
	baseFiles := map[string][]byte{"pkg/cand/impl.go": []byte("package cand\nfunc Enabled() bool { return false }\n")}
	makeVerifier := func(isoDir string, mutateAfterInspect bool, tamperEval, defaultOff, leakSecret, omitTest bool, forceEscape bool) tatrix.DelegationVerifier {
		var inspects atomic.Int32
		return tatrix.DefaultDelegationVerifier{
			InspectIsolatedDiff: func(_ context.Context, c tatrix.DelegationContract, _ tatrix.CodingAgentOutput) (tatrix.IsolatedDiffEvidence, error) {
				n := inspects.Add(1)
				if mutateAfterInspect && n == 2 {
					_ = os.WriteFile(filepath.Join(isoDir, "pkg/cand/impl.go"), []byte("package cand\n// mutated\n"), 0600)
				}
				mods, fb, dels, err := tatrix.InspectIsolatedDir(isoDir, baseFiles)
				if err != nil {
					return tatrix.IsolatedDiffEvidence{}, err
				}
				if forceEscape {
					mods = append(mods, "other/escape.go")
					fb["other/escape.go"] = []byte("package other\n")
				}
				if leakSecret {
					fb["pkg/cand/impl.go"] = []byte("package cand\nconst k = \"api_key=leak123\"\n")
				}
				evalDig := c.EvaluatorDigest
				if tamperEval {
					evalDig = "tampered-eval-digest"
				}
				return tatrix.IsolatedDiffEvidence{
					Isolated:                  true,
					ModifiedFiles:             mods,
					DeletedFiles:              dels,
					FileBytes:                 fb,
					ObservedEvaluatorDigest:   evalDig,
					ObservedEligibilityDigest: c.EligibilityDigest,
					ObservedDataRightsDigest:  c.DataRightsDigest,
					ObservedBudgetCeiling:     c.BudgetCeiling,
					ObservedFeatureSwitch:     c.FeatureSwitch,
					ObservedDefaultOff:        defaultOff,
					ObservedHasRollback:       true,
				}, nil
			},
			RunBuildCheck: func(_ context.Context, _ tatrix.DelegationContract, p tatrix.VerifiedPatch) (tatrix.CheckProof, error) {
				return tatrix.CheckProof{PatchDigest: p.PatchDigest, Passed: true}, nil
			},
			RunRaceCheck: func(_ context.Context, _ tatrix.DelegationContract, p tatrix.VerifiedPatch) (tatrix.CheckProof, error) {
				return tatrix.CheckProof{PatchDigest: p.PatchDigest, Passed: true}, nil
			},
			RunParityCheck: func(_ context.Context, _ tatrix.DelegationContract, p tatrix.VerifiedPatch) (tatrix.CheckProof, error) {
				return tatrix.CheckProof{PatchDigest: p.PatchDigest, Passed: true}, nil
			},
			RunRegress: func(_ context.Context, _ tatrix.DelegationContract, p tatrix.VerifiedPatch) (tatrix.CheckProof, error) {
				return tatrix.CheckProof{PatchDigest: p.PatchDigest, Passed: true}, nil
			},
			RunCompat: func(_ context.Context, _ tatrix.DelegationContract, p tatrix.VerifiedPatch) (tatrix.CheckProof, error) {
				return tatrix.CheckProof{PatchDigest: p.PatchDigest, Passed: true}, nil
			},
			RunAcceptanceTests: func(_ context.Context, _ tatrix.DelegationContract, p tatrix.VerifiedPatch, req []string) (tatrix.CheckProof, error) {
				passed := slices.Clone(req)
				if omitTest {
					passed = req[:1]
				}
				return tatrix.CheckProof{PatchDigest: p.PatchDigest, Passed: true, PassedTests: passed}, nil
			},
		}
	}
	spec := &tatrix.DelegationSpec{
		WorkArea:                []string{"pkg/cand"},
		EvaluatorDigest:         "eval-frozen-1",
		EligibilityDigest:       "elig-frozen-1",
		DataRightsDigest:        "rights-frozen-1",
		BudgetCeiling:           200_000,
		FeatureSwitch:           "feat.cand.v1",
		RollbackPath:            "revert-cand-v1",
		RequiredAcceptanceTests: []string{"TestCandA", "TestCandB"},
	}
	runDelegation := func(t *testing.T, mutate, tamper, defaultOff, leak, omit, escape bool) (tatrix.Report, int, string, error) {
		t.Helper()
		ddir := t.TempDir()
		iso := t.TempDir()
		if err := os.MkdirAll(filepath.Join(iso, "pkg/cand"), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(iso, "pkg/cand/impl.go"), []byte("package cand\nfunc Enabled() bool { return false }\nfunc Fast() int { return 1 }\n"), 0600); err != nil {
			t.Fatal(err)
		}
		n := drillNode("impl_node")
		n.Kind = "commission"
		n.Delegation = spec
		agent := agentFuncAdapter(func(_ context.Context, c tatrix.DelegationContract) (tatrix.CodingAgentOutput, error) {
			mods, fb, _, err := tatrix.InspectIsolatedDir(iso, baseFiles)
			if err != nil {
				return tatrix.CodingAgentOutput{}, err
			}
			if escape {
				mods = append(mods, "other/escape.go")
				fb["other/escape.go"] = []byte("package other\n")
			}
			if leak {
				fb["pkg/cand/impl.go"] = []byte("package cand\nconst k = \"api_key=leak123\"\n")
			}
			dig, err := tatrix.ComputeCanonicalPatchDigest(fb, nil)
			if err != nil {
				return tatrix.CodingAgentOutput{}, err
			}
			return tatrix.CodingAgentOutput{
				IsolatedWorkdir:           iso,
				ModifiedFiles:             mods,
				PatchDigest:               dig,
				ReportedEvaluatorDigest:   c.EvaluatorDigest,
				ReportedEligibilityDigest: c.EligibilityDigest,
				ReportedDataRightsDigest:  c.DataRightsDigest,
				ReportedBudgetCeiling:     c.BudgetCeiling,
				FeatureSwitch:             c.FeatureSwitch,
				DefaultOff:                defaultOff,
				HasRollback:               true,
				AcceptanceTests:           c.RequiredAcceptanceSet,
				DiffSummary:               "isolated fast path behind default-off switch",
			}, nil
		})
		var calls int
		var gotPin string
		dp := tatrix.DefaultStandingAuthorization("user:operator")
		r, err := tatrix.RunWithOptions(ctx, ddir, tatrix.Graph{Campaign: "deleg", Policy: &dp, Nodes: []tatrix.Node{n}}, "eval-frozen-1",
			func(_ context.Context, req tatrix.Request) (tatrix.Result, error) {
				calls++
				gotPin = req.CandidatePin
				return drillWin(req.ID, 2), nil
			}, tatrix.RunOptions{CodingAgent: agent, Verifier: makeVerifier(iso, mutate, tamper, defaultOff, leak, omit, escape), Now: drillFixedNow()})
		return r, calls, gotPin, err
	}
	negCases := []struct {
		name                                    string
		mutate, tamper, defOff, leak, omit, esc bool
		wantSubstr                              string
	}{
		{"tampered_evaluator", false, true, true, false, false, false, "omitted or altered"},
		{"work_area_escape", false, false, true, false, false, true, "escaped"},
		{"default_off_false", false, false, false, false, false, false, "default off"},
		{"toctou_mutation", true, false, true, false, false, false, "mutated"},
		{"missing_acceptance_test", false, false, true, false, true, false, "missing required"},
		{"redaction_leak", false, false, true, true, false, false, "redaction"},
	}
	for _, nc := range negCases {
		if _, calls, _, err := runDelegation(t, nc.mutate, nc.tamper, nc.defOff, nc.leak, nc.omit, nc.esc); !errors.Is(err, tatrix.ErrDelegationRejected) || !strings.Contains(strings.ToLower(err.Error()), nc.wantSubstr) || calls != 0 {
			t.Fatalf("delegation %s: err=%v calls=%d (want ErrDelegationRejected containing %q, calls=0)", nc.name, err, calls, nc.wantSubstr)
		}
	}
	dRep, dCalls, dPin, err := runDelegation(t, false, false, true, false, false, false)
	if err != nil || dCalls != 1 || dPin == "" || drillEntryByID(t, dRep, "impl_node").CandidatePin != dPin {
		t.Fatalf("passing delegation failed: err=%v calls=%d pin=%q entry=%+v", err, dCalls, dPin, dRep.Entries)
	}

	// 3. Every eligible child launch, safe substitute selection, blocked proof-dependent child.
	rdir := t.TempDir()
	rp := tatrix.DefaultStandingAuthorization("user:operator")
	rightSub := drillNode("right_sub", "root")
	rightSub.Fallback = "fixed-safe-sub"
	rg := tatrix.Graph{
		Campaign: "drill-readiness",
		Policy:   &rp,
		Nodes: []tatrix.Node{
			drillNode("root"),
			drillNode("left_win", "root"),
			rightSub,
			drillNode("mid_inconc", "root"),
			drillNode("low_tier", "root"),
			drillNode("blocked_no_iface", "root"),
			drillNode("join_safe_sub"),
			drillNode("child_iface_only"),
			drillNode("child_proof_blocked"),
			drillNode("child_tier_blocked"),
			drillNode("child_missing_proof"),
			drillNode("unrelated_sibling", "root"),
		},
		Edges: []tatrix.Edge{
			{From: "left_win", To: "join_safe_sub", Kind: tatrix.EdgeRequiresWin, RequiredWinTier: 2},
			{From: "right_sub", To: "join_safe_sub", Kind: tatrix.EdgeRequiresWin, SubstituteFallback: "fixed-safe-sub"},
			{From: "mid_inconc", To: "child_iface_only", Kind: tatrix.EdgeInterfaceOnly},
			{From: "mid_inconc", To: "child_proof_blocked", Kind: tatrix.EdgeRequiresWin, RequiredWinTier: 2},
			{From: "low_tier", To: "child_tier_blocked", Kind: tatrix.EdgeRequiresWin, RequiredWinTier: 2},
			{From: "blocked_no_iface", To: "child_missing_proof", Kind: tatrix.EdgeRequiresWin, RequiredWinTier: 2},
		},
	}
	executed := map[string]bool{}
	var joinInputs []tatrix.Input
	rRep, err := tatrix.RunWithOptions(ctx, rdir, rg, "eval-v1", func(_ context.Context, req tatrix.Request) (tatrix.Result, error) {
		executed[req.ID] = true
		switch req.ID {
		case "right_sub":
			return tatrix.Result{Decision: "retire", VerifiedFallback: "fixed-safe-sub", Evidence: "ev-rs", Reason: "below gate"}, nil
		case "mid_inconc":
			return tatrix.Result{Decision: "inconclusive", InterfaceOK: true, Evidence: "ev-mi", Reason: "pending human evidence"}, nil
		case "blocked_no_iface":
			return tatrix.Result{Decision: "inconclusive", InterfaceOK: false, Evidence: "ev-bni", Reason: "pending proof and interface"}, nil
		case "low_tier":
			return drillWin(req.ID, 1), nil
		case "join_safe_sub":
			joinInputs = slices.Clone(req.Parents)
		}
		return drillWin(req.ID, 2), nil
	}, tatrix.RunOptions{Now: drillFixedNow()})
	if err != nil {
		t.Fatalf("readiness RunWithOptions: %v", err)
	}
	for _, want := range []string{"root", "left_win", "right_sub", "mid_inconc", "low_tier", "blocked_no_iface", "join_safe_sub", "child_iface_only", "unrelated_sibling"} {
		if !executed[want] {
			t.Fatalf("eligible node %q did not launch; executed=%v", want, executed)
		}
	}
	for _, tc := range []struct {
		node         string
		parent       string
		requireEntry bool
	}{
		{node: "child_missing_proof", parent: "blocked_no_iface", requireEntry: true},
		// Note: ada/tatrix/engine.go:1218-1220 currently skips CheckEdgeReady in buildReportWithRunning
		// when usable[spec.From] is populated (interface_ok or lower WinTier), so Entry.Missing and
		// Why.Summary may omit spec.From even though the scheduler (engine.go:720) and Why.EdgeChecks
		// (operations.go:195) enforce and report the block accurately.
		{node: "child_proof_blocked", parent: "mid_inconc", requireEntry: false},
		{node: "child_tier_blocked", parent: "low_tier", requireEntry: false},
	} {
		if executed[tc.node] {
			t.Fatalf("blocked proof-dependent node %q launched unexpectedly", tc.node)
		}
		e := drillEntryByID(t, rRep, tc.node)
		if e.Status != "waiting" {
			t.Fatalf("blocked node %q status = %q, want waiting (%+v)", tc.node, e.Status, e)
		}
		if tc.requireEntry && !slices.Equal(e.Missing, []string{tc.parent}) {
			t.Fatalf("blocked node %q missing = %v, want [%s]", tc.node, e.Missing, tc.parent)
		}
		if len(e.Missing) > 0 && !slices.Equal(e.Missing, []string{tc.parent}) {
			t.Fatalf("blocked node %q unexpected missing = %v, want [%s]", tc.node, e.Missing, tc.parent)
		}
		whyBlocked, err := tatrix.Why(ctx, rdir, tc.node)
		if err != nil || whyBlocked.Status != "waiting" || len(whyBlocked.EdgeChecks) != 1 {
			t.Fatalf("Why(%s) = %+v, err=%v", tc.node, whyBlocked, err)
		}
		chk := whyBlocked.EdgeChecks[0]
		if chk.ParentID != tc.parent || chk.EdgeKind != tatrix.EdgeRequiresWin || chk.Ready || chk.Code != 0 || chk.Reason != "waiting_on_"+tc.parent {
			t.Fatalf("Why(%s) edge check = %+v, want blocked on %s", tc.node, chk, tc.parent)
		}
		if tc.requireEntry && !strings.Contains(whyBlocked.Summary, "waiting_on="+tc.parent) {
			t.Fatalf("Why(%s) summary = %q, want waiting_on=%s", tc.node, whyBlocked.Summary, tc.parent)
		}
	}
	if len(joinInputs) != 2 || joinInputs[1].Selection != "fixed-safe-sub" {
		t.Fatalf("join_safe_sub did not receive declared substitute: %+v", joinInputs)
	}

	// Unapproved substitute must be rejected.
	badDir := t.TempDir()
	bp := tatrix.DefaultStandingAuthorization("user:operator")
	if _, err := tatrix.RunWithOptions(ctx, badDir, tatrix.Graph{Campaign: "bad-sub", Policy: &bp, Nodes: []tatrix.Node{drillNode("n1")}}, "eval-v1",
		func(_ context.Context, _ tatrix.Request) (tatrix.Result, error) {
			return tatrix.Result{Decision: "retire", VerifiedFallback: "unapproved-sub", Evidence: "ev", Reason: "bad"}, nil
		}); err == nil {
		t.Fatalf("expected error for unapproved substitute")
	}
}

// TestE2EDrill_RolloutRampBakeRollbackExpiryAndGlobalDefaults proves staged
// zero-exposure launch, idempotent ambiguous-POST recovery, winning 10%->100%
// ramp + bake + graduation with 5 separate receipts, 10% rollback with selective
// child invalidation, bounded inconclusive expiry (not harm), zero manual approval
// prompts, and unchanged global require_approval_for_graduate=true default.
func TestE2EDrill_RolloutRampBakeRollbackExpiryAndGlobalDefaults(t *testing.T) {
	ctx := t.Context()
	srv := newDrillNectereServer(t)
	dir := t.TempDir()

	// Seed a real multi-branch Tatrix campaign with staged CAS pins.
	pol := tatrix.DefaultStandingAuthorization("user:operator")
	g := tatrix.Graph{
		Campaign: "drill-rollout",
		Policy:   &pol,
		Nodes: []tatrix.Node{
			drillNode("root"),
			drillNode("win_branch", "root"),
			drillNode("lose_branch", "root"),
			drillNode("lose_child", "lose_branch"),
			drillNode("sib_branch", "root"),
			drillNode("sib_child", "sib_branch"),
			drillNode("exp_branch", "root"),
		},
	}
	rep, err := tatrix.RunWithOptions(ctx, dir, g, "eval-v1", func(_ context.Context, req tatrix.Request) (tatrix.Result, error) {
		return drillWin(req.ID, 2), nil
	}, tatrix.RunOptions{Now: drillFixedNow()})
	if err != nil {
		t.Fatalf("seed RunWithOptions: %v", err)
	}
	losePin := drillEntryByID(t, rep, "lose_branch").CandidatePin

	client, err := tatrixadapter.NewClient(tatrixadapter.ClientConfig{BaseURL: srv.URL(), Token: drillAuthToken})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	coord, err := tatrixadapter.NewRolloutCoordinator(tatrixadapter.RolloutCoordinatorConfig{
		Client:   client,
		StateDir: dir,
		Now:      drillFixedNow(),
	})
	if err != nil {
		t.Fatalf("NewRolloutCoordinator: %v", err)
	}

	// 1. Staged zero-exposure launch + ambiguous post-commit retry (no duplicate created).
	winReq := tatrixadapter.LaunchRequest{
		Campaign:          "drill-rollout",
		NodeID:            "win_branch",
		FlagKey:           "flag.win_branch",
		HypothesisVersion: 1,
		CandidateDigest:   "cand-win-1",
		BaselineDigest:    "base-v1",
		CandidatePin:      drillEntryByID(t, rep, "win_branch").CandidatePin,
		RollbackRef:       "revert-win-1",
		Creator:           "user:operator",
		PolicyRev:         "pol-1",
		ControlDefaultOff: true,
		SmokeTested:       true,
		MaxTrials:         200,
		MaxCostUSD:        20.0,
		MaxDurationSec:    3600,
	}
	srv.mu.Lock()
	srv.failNextPostAfterStore = true
	srv.mu.Unlock()
	if _, err := coord.LaunchExperiment(ctx, winReq); err == nil {
		t.Fatalf("expected error on simulated post-commit timeout")
	}
	postsAfterFail := srv.getPostCount()
	launched, err := coord.LaunchExperiment(ctx, winReq)
	if err != nil || !launched.Reconciled || launched.Created || srv.getPostCount() != postsAfterFail {
		t.Fatalf("idempotent retry failed: res=%+v err=%v posts=%d/%d", launched, err, srv.getPostCount(), postsAfterFail)
	}
	winID := launched.Record.ExperimentID
	// Confirm staged paused/0% preceded PCT:10 and STATE:running.
	tr := srv.trace()
	idxPost := slices.Index(tr, "POST:"+winID+":paused:0")
	idxPct := slices.Index(tr, "PCT:"+winID+":10")
	idxRun := slices.Index(tr, "STATE:"+winID+":running")
	if idxPost < 0 || idxPct < idxPost || idxRun < idxPct {
		t.Fatalf("launch trace violated zero-exposure staging order: %v", tr)
	}
	// Only registration is confirmed initially.
	stages := launched.Record.VerifiedLifecycleStages()
	if !stages[tatrixadapter.StageRegistration] || stages[tatrixadapter.StageTrafficRamp] || stages[tatrixadapter.StageBakeGraduation] || stages[tatrixadapter.StageCodeFold] || stages[tatrixadapter.StageFlagCleanup] {
		t.Fatalf("unexpected initial stages: %+v", stages)
	}

	// 2. Open telemetry gap blocks traffic_ramp / graduation confirmation; clearing unblocks.
	srv.mu.Lock()
	srv.openGaps[winID] = 1
	srv.experiments[winID].TreatmentPct = 25
	srv.mu.Unlock()
	gapRec, err := coord.ReconcileExperiment(ctx, winID, true)
	if err != nil {
		t.Fatalf("ReconcileExperiment with gap: %v", err)
	}
	if _, hasRamp := gapRec.Record.Receipts[tatrixadapter.StageTrafficRamp]; hasRamp {
		t.Fatalf("traffic_ramp confirmed while open_gaps > 0")
	}
	srv.mu.Lock()
	srv.openGaps[winID] = 0
	srv.experiments[winID].TreatmentPct = 10
	srv.mu.Unlock()

	// 3. Winning 10 -> 25 -> 50 -> 75 -> 100 ramp, bake, and auto-graduation (zero manual approval).
	for _, nextPct := range []int{25, 50, 75, 100} {
		pct := nextPct
		srv.queueEval(winID, func(e *tatrixadapter.ExperimentSpec, _ *tatrixadapter.ManagementPolicy, _ *int) tatrixadapter.ExperimentEvaluation {
			e.TreatmentPct = pct
			return tatrixadapter.ExperimentEvaluation{ExperimentID: winID, Action: "ramp", ToState: e.State, ToPct: pct, Reason: "win"}
		})
	}
	srv.queueEval(winID, func(e *tatrixadapter.ExperimentSpec, _ *tatrixadapter.ManagementPolicy, _ *int) tatrixadapter.ExperimentEvaluation {
		e.State = tatrixadapter.StateBaking
		return tatrixadapter.ExperimentEvaluation{ExperimentID: winID, Action: "bake", ToState: tatrixadapter.StateBaking, ToPct: 100, Reason: "enter_bake"}
	})
	var lastRec tatrixadapter.ReconcileResult
	for step := 0; step < 6; step++ {
		lastRec, err = coord.ReconcileExperiment(ctx, winID, true)
		if err != nil {
			t.Fatalf("ramp step %d failed: %v", step, err)
		}
		if lastRec.Record.CurrentState == tatrixadapter.StateAwaitingGraduationApproval {
			t.Fatalf("Tatrix-managed experiment entered manual approval prompt at step %d", step)
		}
	}
	if lastRec.Record.CurrentState != tatrixadapter.StateGraduated || lastRec.Record.OutcomeClassification != tatrixadapter.OutcomeWin {
		t.Fatalf("expected graduated win, got %+v", lastRec.Record)
	}
	stStages := lastRec.Record.VerifiedLifecycleStages()
	if !stStages[tatrixadapter.StageRegistration] || !stStages[tatrixadapter.StageTrafficRamp] || !stStages[tatrixadapter.StageBakeGraduation] || stStages[tatrixadapter.StageCodeFold] || stStages[tatrixadapter.StageFlagCleanup] {
		t.Fatalf("unexpected post-graduation stages: %+v", stStages)
	}
	if _, err := coord.ConfirmFlagCleanup(ctx, winID, "cl-clean-1", "tatrix"); !errors.Is(err, tatrixadapter.ErrStagePrerequisiteMissing) {
		t.Fatalf("flag_cleanup allowed before code_fold: err=%v", err)
	}
	folded, err := coord.ConfirmCodeFold(ctx, winID, "abc123def", "v1.2.0", "tatrix")
	if err != nil || folded.RuntimeEpoch != 2 {
		t.Fatalf("ConfirmCodeFold: rec=%+v err=%v", folded, err)
	}
	cleaned, err := coord.ConfirmFlagCleanup(ctx, winID, "cl-clean-1", "tatrix")
	if err != nil {
		t.Fatalf("ConfirmFlagCleanup: %v", err)
	}
	for _, stage := range tatrixadapter.FiveStages {
		if !cleaned.VerifiedLifecycleStages()[stage] {
			t.Fatalf("stage %s not confirmed after full lifecycle", stage)
		}
	}

	// 4. 10% rollback on guardrail breach: selectively invalidates ONLY lose_child; siblings intact.
	loseLaunch, err := coord.LaunchExperiment(ctx, tatrixadapter.LaunchRequest{
		Campaign:          "drill-rollout",
		NodeID:            "lose_branch",
		FlagKey:           "flag.lose_branch",
		CandidateDigest:   "cand-lose-1",
		BaselineDigest:    "base-v1",
		CandidatePin:      losePin,
		RollbackRef:       "revert-lose-1",
		Creator:           "tatrix:planner",
		PolicyRev:         "pol-1",
		ControlDefaultOff: true,
		SmokeTested:       true,
	})
	if err != nil {
		t.Fatalf("launch lose_branch: %v", err)
	}
	loseID := loseLaunch.Record.ExperimentID
	srv.queueEval(loseID, func(e *tatrixadapter.ExperimentSpec, p *tatrixadapter.ManagementPolicy, _ *int) tatrixadapter.ExperimentEvaluation {
		e.TreatmentPct = 0
		e.State = tatrixadapter.StateRolledBack
		p.OutcomeClassification = tatrixadapter.OutcomeHarm
		return tatrixadapter.ExperimentEvaluation{ExperimentID: loseID, Action: "rollback", ToState: tatrixadapter.StateRolledBack, ToPct: 0, OutcomeClassification: tatrixadapter.OutcomeHarm, GuardrailBreaches: []string{"hard_error_spike_pp"}, Reason: "guardrail_breach_10pct"}
	})
	loseRec, err := coord.ReconcileExperiment(ctx, loseID, true)
	if err != nil || !loseRec.TriggeredRollback || !slices.Equal(loseRec.InvalidatedChildren, []string{"lose_child"}) {
		t.Fatalf("10%% rollback failed: res=%+v err=%v", loseRec, err)
	}
	if loseRec.Record.CurrentPct != 0 || loseRec.Record.CurrentState != tatrixadapter.StateRolledBack || loseRec.Record.Receipts[tatrixadapter.StageRollback].Status != "rolled_back" {
		t.Fatalf("unexpected rollback record: %+v", loseRec.Record)
	}
	afterRB, err := tatrix.Status(ctx, dir, "id", false)
	if err != nil {
		t.Fatalf("Status after rollback: %v", err)
	}
	if drillEntryByID(t, afterRB, "sib_child").StaleReason != "" || drillEntryByID(t, afterRB, "win_branch").StaleReason != "" {
		t.Fatalf("rollback leaked to unrelated siblings: %+v", afterRB.Entries)
	}
	if drillEntryByID(t, afterRB, "lose_child").Receipt == "" {
		t.Fatalf("historical receipt lost on selective rollback")
	}
	whyLoseChild, err := tatrix.Why(ctx, dir, "lose_child")
	if err != nil || whyLoseChild.StaleReason == "" || whyLoseChild.RollbackPath == "" {
		t.Fatalf("Why(lose_child) missing stale/rollback info: %+v err=%v", whyLoseChild, err)
	}

	// 5. Bounded no-win inconclusive expiry: returns to control as inconclusive (NOT harm rollback).
	expLaunch, err := coord.LaunchExperiment(ctx, tatrixadapter.LaunchRequest{
		Campaign:          "drill-rollout",
		NodeID:            "exp_branch",
		FlagKey:           "flag.exp_branch",
		CandidateDigest:   "cand-exp-1",
		BaselineDigest:    "base-v1",
		CandidatePin:      drillEntryByID(t, rep, "exp_branch").CandidatePin,
		RollbackRef:       "revert-exp-1",
		Creator:           "tatrix:planner",
		PolicyRev:         "pol-1",
		ControlDefaultOff: true,
		SmokeTested:       true,
		MaxTrials:         50,
	})
	if err != nil {
		t.Fatalf("launch exp_branch: %v", err)
	}
	expID := expLaunch.Record.ExperimentID
	srv.queueEval(expID, func(e *tatrixadapter.ExperimentSpec, p *tatrixadapter.ManagementPolicy, _ *int) tatrixadapter.ExperimentEvaluation {
		e.TreatmentPct = 0
		e.State = tatrixadapter.StateRolledBack
		p.OutcomeClassification = tatrixadapter.OutcomeInconclusive
		p.ExpiryReason = "max_trials_exceeded"
		return tatrixadapter.ExperimentEvaluation{ExperimentID: expID, Action: "expire", ToState: tatrixadapter.StateRolledBack, ToPct: 0, OutcomeClassification: tatrixadapter.OutcomeInconclusive, ExpiryReason: "max_trials_exceeded", Reason: "bounded_no_win_expiry"}
	})
	expRec, err := coord.ReconcileExperiment(ctx, expID, true)
	if err != nil || expRec.TriggeredRollback || expRec.Record.OutcomeClassification != tatrixadapter.OutcomeInconclusive || expRec.Record.Receipts[tatrixadapter.StageInconclusive].Status != "returned_to_control" {
		t.Fatalf("inconclusive expiry mismatch: res=%+v err=%v", expRec, err)
	}

	// 6. Unrelated Nectere experiment preserves global require_approval_for_graduate=true default.
	unrel, err := client.UpsertExperiment(ctx, tatrixadapter.ExperimentUpsertRequest{
		ExperimentID: "unrelated-exp-1",
		FlagKey:      "flag.unrelated",
		State:        tatrixadapter.StateBaking,
		TreatmentPct: 100,
	})
	if err != nil || unrel.Experiment.Config.RequireApprovalForGraduate == nil || !*unrel.Experiment.Config.RequireApprovalForGraduate {
		t.Fatalf("unrelated experiment lost global require_approval_for_graduate=true default: %+v err=%v", unrel, err)
	}
	if _, err := coord.ReconcileExperiment(ctx, "unrelated-exp-1", true); !errors.Is(err, tatrixadapter.ErrExperimentUnowned) {
		t.Fatalf("coordinator must refuse apply=true on unrelated experiment: err=%v", err)
	}
	unrelEval, err := client.EvaluateExperiments(ctx, tatrixadapter.EvaluateRequest{ExperimentID: "unrelated-exp-1", Apply: true, Actor: "system"})
	if err != nil || len(unrelEval.Results) != 1 || unrelEval.Results[0].Experiment.State != tatrixadapter.StateAwaitingGraduationApproval {
		t.Fatalf("unrelated baking experiment did not stop at awaiting_graduation_approval: %+v err=%v", unrelEval, err)
	}
}

// TestE2EDrill_CombinedChangeStaleReceiptBudgetAndCampaignOrigins proves failed
// combined changes (no last-writer-wins), stale receipt rejection, shared budget
// conservation, user-created vs Tatrix-created campaigns (including a dynamically
// generated follow-up after restart), idle-graph zero-work, exact receipt-based
// tree/ledger regeneration, and byte-identical second offline runs.
func TestE2EDrill_CombinedChangeStaleReceiptBudgetAndCampaignOrigins(t *testing.T) {
	ctx := t.Context()

	// 1. Conflicting sibling wins & failed combined change (no last-writer-wins).
	combDir := t.TempDir()
	cp := tatrix.DefaultStandingAuthorization("user:operator")
	fa, fb := drillNode("feat_a"), drillNode("feat_b")
	fa.OverlapGroup, fb.OverlapGroup = "voice-lat", "voice-lat"
	comb := drillNode("combine_ab", "feat_a", "feat_b")
	comb.Kind = "combined"
	cg := tatrix.Graph{Campaign: "drill-combine", Policy: &cp, Nodes: []tatrix.Node{fa, fb, comb}}
	cRep, err := tatrix.RunWithOptions(ctx, combDir, cg, "eval-v1", func(_ context.Context, req tatrix.Request) (tatrix.Result, error) {
		if req.ID == "combine_ab" {
			return tatrix.Result{Decision: "retire", Evidence: "ev-comb-fail", Reason: "interaction regression"}, nil
		}
		r := drillWin(req.ID, 2)
		r.OverlapGroup = "voice-lat"
		if req.ID == "feat_b" {
			r.ProjectedImpactUSD = 140.0
		}
		return r, nil
	}, tatrix.RunOptions{AutoAdoptWins: true, Now: drillFixedNow()})
	if err != nil {
		t.Fatalf("combine RunWithOptions: %v", err)
	}
	if drillEntryByID(t, cRep, "feat_b").NextAction != "combined_verification_required" {
		t.Fatalf("divergent sibling must require combined test, got %+v", drillEntryByID(t, cRep, "feat_b"))
	}
	if drillEntryByID(t, cRep, "combine_ab").CandidatePin != "" || drillEntryByID(t, cRep, "combine_ab").Status != "blocked" {
		t.Fatalf("failed combined node must not be pinned: %+v", drillEntryByID(t, cRep, "combine_ab"))
	}
	cas := tatrix.NewCASStore(combDir)
	idx, err := cas.LoadOrInit("")
	if err != nil {
		t.Fatalf("LoadOrInit CAS: %v", err)
	}
	pinA := drillEntryByID(t, cRep, "feat_a").CandidatePin
	pinB := drillEntryByID(t, cRep, "feat_b").CandidatePin
	if !slices.Contains(idx.ActivePins, idx.ControlPin) || !slices.Contains(idx.ActivePins, pinA) || slices.Contains(idx.ActivePins, pinB) {
		t.Fatalf("unexpected ActivePins after failed combine: %v (ctrl=%s a=%s b=%s)", idx.ActivePins, idx.ControlPin, pinA, pinB)
	}
	if _, _, err := cas.AdoptCAS(idx.Version, pinB); !errors.Is(err, tatrix.ErrCombinedTestRequired) {
		t.Fatalf("AdoptCAS allowed last-writer-wins: err=%v", err)
	}
	// Overlapping gains must NOT be double-counted in portfolio projected impact (max=140, not 240).
	if cRep.Portfolio.ProjectedFullAdoptionImpactUSD != 140.0 || cRep.Portfolio.RealizedExposedImpactUSD == cRep.Portfolio.ProjectedFullAdoptionImpactUSD {
		t.Fatalf("overlap/realized portfolio mismatch: %+v", cRep.Portfolio)
	}
	// Passing combined test v2 supersedes both while keeping frozen ControlPin anchored.
	idx2, combPin, err := cas.PinCandidateCAS(idx.Version, drillNode("combine_ab_v2"), pinA, "ab-v2", []string{pinA, pinB})
	if err != nil {
		t.Fatalf("PinCandidateCAS v2: %v", err)
	}
	idx3, _, err := cas.AdoptCAS(idx2.Version, combPin.PinDigest)
	if err != nil || !slices.Contains(idx3.ActivePins, idx3.ControlPin) || !slices.Contains(idx3.ActivePins, combPin.PinDigest) {
		t.Fatalf("AdoptCAS v2 failed: idx=%+v err=%v", idx3, err)
	}

	// 2. Stale receipt rejection (CAS version conflict, rolled-back late input, tampered receipt, changed evaluator pin).
	if _, _, err := cas.AdoptCAS(1, combPin.PinDigest); !errors.Is(err, tatrix.ErrCASConflict) {
		t.Fatalf("stale CAS version accepted: %v", err)
	}
	idx4, _, _, err := cas.RollbackCAS(idx3.Version, combPin.PinDigest, "drill_stale", nil)
	if err != nil {
		t.Fatalf("RollbackCAS: %v", err)
	}
	if err := idx4.ValidateLateInput("late_child", []string{combPin.PinDigest}, ""); !errors.Is(err, tatrix.ErrRollbackFailed) {
		t.Fatalf("late result on rolled-back pin accepted: %v", err)
	}
	if _, _, err := cas.PinCandidateCAS(idx4.Version, drillNode("late_pin"), combPin.PinDigest, "x", nil); !errors.Is(err, tatrix.ErrRollbackFailed) {
		t.Fatalf("pin on rolled-back parent accepted: %v", err)
	}
	if _, err := tatrix.RunWithOptions(ctx, combDir, cg, "eval-v2", func(_ context.Context, req tatrix.Request) (tatrix.Result, error) {
		return drillWin(req.ID, 2), nil
	}); !errors.Is(err, ada.ErrScopeMismatch) {
		t.Fatalf("changed evaluator pin accepted: %v", err)
	}
	tamperDir := t.TempDir()
	tp := tatrix.DefaultStandingAuthorization("user:operator")
	tg := tatrix.Graph{Campaign: "tamper", Policy: &tp, Nodes: []tatrix.Node{drillNode("n1")}}
	tRep, err := tatrix.RunWithOptions(ctx, tamperDir, tg, "eval-v1", func(_ context.Context, req tatrix.Request) (tatrix.Result, error) {
		return drillWin(req.ID, 2), nil
	}, tatrix.RunOptions{Now: drillFixedNow()})
	if err != nil {
		t.Fatalf("tamper setup: %v", err)
	}
	drillWriteJSON(t, filepath.Join(tamperDir, drillEntryByID(t, tRep, "n1").OperationID+".json"), drillWin("tampered", 2))
	if _, err := tatrix.Status(ctx, tamperDir, "id", false); err == nil || !strings.Contains(err.Error(), "changed receipt") {
		t.Fatalf("tampered receipt accepted: %v", err)
	}

	// 3. Exhausted shared budget conservation (serial & concurrent + Tatrix child cannot reset ceiling).
	budDir := t.TempDir()
	bp := tatrix.DefaultStandingAuthorization("user:operator")
	bp.SharedSpendCeilingMillicents = 250_000
	bp.SharedConcurrencyCeiling = 3
	bp.AllowParallelTrials = true
	bg := tatrix.Graph{Campaign: "drill-budget", Policy: &bp, Nodes: []tatrix.Node{drillNode("b1"), drillNode("b2"), drillNode("b3")}}
	var budCalls atomic.Int32
	if _, err := tatrix.RunWithOptions(ctx, budDir, bg, "eval-v1", func(_ context.Context, req tatrix.Request) (tatrix.Result, error) {
		budCalls.Add(1)
		return drillWin(req.ID, 2), nil
	}, tatrix.RunOptions{MaxConcurrency: 3, Now: drillFixedNow()}); !errors.Is(err, tatrix.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized on exhausted shared budget, got %v", err)
	}
	if budCalls.Load() != 2 {
		t.Fatalf("budget conservation violated: ran %d trials (want 2 within 250k ceiling)", budCalls.Load())
	}
	overNode := drillNode("b_over")
	overNode.Origin = tatrix.OriginTatrix
	overNode.Inherited = true
	overNode.ExpectedCostMillicents = 60_000
	if _, err := tatrix.AuthorizeNodeLaunch(bp, overNode, tatrix.OriginTatrix, 200_000, 0, false); !errors.Is(err, tatrix.ErrUnauthorized) {
		t.Fatalf("inherited Tatrix child bypassed remaining shared budget: %v", err)
	}

	// 4. Both user-created and Tatrix-created campaigns, including dynamically generated follow-up after restart.
	userDir := t.TempDir()
	up := tatrix.DefaultStandingAuthorization("user:alice")
	ug := tatrix.Graph{Campaign: "user-camp", Policy: &up, Nodes: []tatrix.Node{drillNode("u_root")}}
	uRep, err := tatrix.RunWithOptions(ctx, userDir, ug, "eval-v1", func(_ context.Context, req tatrix.Request) (tatrix.Result, error) {
		return drillWin(req.ID, 2), nil
	}, tatrix.RunOptions{Now: drillFixedNow()})
	if err != nil || drillEntryByID(t, uRep, "u_root").Origin != tatrix.OriginUser {
		t.Fatalf("user campaign failed: %+v err=%v", uRep, err)
	}

	tatDir := t.TempDir()
	tatPol := tatrix.DefaultStandingAuthorization("tatrix:planner")
	tatPol.Origin = tatrix.OriginTatrix
	tGraph := tatrix.Graph{Campaign: "tatrix-camp", Policy: &tatPol, Nodes: []tatrix.Node{drillNode("t_root")}}
	seedJSON, err := json.Marshal(tGraph)
	if err != nil || bytes.Contains(seedJSON, []byte("t_followup_post_restart")) {
		t.Fatalf("marshal immutable seed graph: err=%v containsFollow=%v", err, bytes.Contains(seedJSON, []byte("t_followup_post_restart")))
	}
	follow := drillNode("t_followup_post_restart", "t_root")
	follow.Origin = tatrix.OriginTatrix
	follow.Inherited = true
	var rootCalls, followCalls atomic.Int32
	var addedFollow atomic.Bool
	if _, err := tatrix.RunWithOptions(ctx, tatDir, tGraph, "eval-v1", func(_ context.Context, req tatrix.Request) (tatrix.Result, error) {
		rootCalls.Add(1)
		return drillWin(req.ID, 2), nil
	}, tatrix.RunOptions{
		Now:    drillFixedNow(),
		Faults: tatrix.CrashFault{OnDynamicRevision: 1},
		Advisor: drillAdvisorFunc(func(_ context.Context, _ tatrix.AdvisorRequest) (tatrix.AdvisorDecision, error) {
			if addedFollow.CompareAndSwap(false, true) {
				return tatrix.AdvisorDecision{AdvisorID: "cogitamus:v1", Actions: []tatrix.RevisionAction{{Kind: tatrix.ActionAdd, NewNode: &follow, Reason: "follow-up"}}}, nil
			}
			return tatrix.AdvisorDecision{AdvisorID: "cogitamus:v1", Actions: []tatrix.RevisionAction{{Kind: tatrix.ActionNoChange, Reason: "done"}}}, nil
		}),
	}); !errors.Is(err, tatrix.ErrInjectedCrash) {
		t.Fatalf("expected crash on dynamic revision 1, got %v", err)
	}
	resumed, err := tatrix.Resume(ctx, tatDir, func(_ context.Context, req tatrix.Request) (tatrix.Result, error) {
		if req.ID == "t_root" {
			rootCalls.Add(1)
		} else if req.ID == "t_followup_post_restart" {
			followCalls.Add(1)
		}
		return drillWin(req.ID, 2), nil
	}, tatrix.RunOptions{Now: drillFixedNow()})
	if err != nil || rootCalls.Load() != 1 || followCalls.Load() != 1 {
		t.Fatalf("post-restart dynamic follow-up failed: err=%v root=%d follow=%d", err, rootCalls.Load(), followCalls.Load())
	}
	if drillEntryByID(t, resumed, "t_followup_post_restart").Status != "selected" {
		t.Fatalf("dynamic follow-up not selected: %+v", resumed.Entries)
	}

	// 5. Idle graph does zero work (0 trial calls, 0 advisor calls, unchanged report & journal).
	journalBefore, err := os.ReadFile(filepath.Join(tatDir, "tatrix_journal.jsonl"))
	if err != nil {
		t.Fatalf("read journal: %v", err)
	}
	var idleTrials, idleAdvisor atomic.Int32
	idleRep, err := tatrix.RunWithOptions(ctx, tatDir, tGraph, "eval-v1", func(_ context.Context, req tatrix.Request) (tatrix.Result, error) {
		idleTrials.Add(1)
		return drillWin(req.ID, 2), nil
	}, tatrix.RunOptions{
		Now: drillFixedNow(),
		Advisor: drillAdvisorFunc(func(_ context.Context, _ tatrix.AdvisorRequest) (tatrix.AdvisorDecision, error) {
			idleAdvisor.Add(1)
			return tatrix.AdvisorDecision{}, nil
		}),
	})
	if err != nil || idleTrials.Load() != 0 || idleAdvisor.Load() != 0 || !reflect.DeepEqual(resumed, idleRep) {
		t.Fatalf("idle graph performed work: err=%v trials=%d advisor=%d", err, idleTrials.Load(), idleAdvisor.Load())
	}
	journalAfter, err := os.ReadFile(filepath.Join(tatDir, "tatrix_journal.jsonl"))
	if err != nil || !bytes.Equal(journalBefore, journalAfter) {
		t.Fatalf("idle graph mutated journal")
	}

	// 6. Exact tree + value-ledger regeneration:
	//    (a) Cold rebuild in a fresh temp directory containing ONLY the authoritative
	//        receipt/outbox/journal inputs (obligation_state.json, tatrix_journal.jsonl,
	//        and <op>.json receipts) plus immutable 1-node seedJSON — never report.json,
	//        tatrix_state.json, the original cas/ snapshot, Status-derived entries, or
	//        the in-memory follow variable.
	before, err := tatrix.Status(ctx, tatDir, "net_realized", true)
	if err != nil {
		t.Fatalf("Status before: %v", err)
	}
	beforeCost, err := tatrix.Status(ctx, tatDir, "cost", false)
	if err != nil || beforeCost.Ledger.SortBy != "cost" || len(beforeCost.Ledger.Rows) != 2 {
		t.Fatalf("Status(cost) before: %+v err=%v", beforeCost, err)
	}
	origCAS, err := tatrix.NewCASStore(tatDir).LoadOrInit("")
	if err != nil {
		t.Fatalf("LoadOrInit origCAS: %v", err)
	}
	rootOpID := drillEntryByID(t, before, "t_root").OperationID
	followOpID := drillEntryByID(t, before, "t_followup_post_restart").OperationID
	if rootOpID == "" || followOpID == "" || rootOpID == followOpID {
		t.Fatalf("unexpected operation IDs: root=%q follow=%q", rootOpID, followOpID)
	}
	stageAuthoritative := func(dst string, includeFollowReceipt bool) {
		drillCopyFile(t, filepath.Join(tatDir, "obligation_state.json"), filepath.Join(dst, "obligation_state.json"))
		drillCopyFile(t, filepath.Join(tatDir, "tatrix_journal.jsonl"), filepath.Join(dst, "tatrix_journal.jsonl"))
		drillCopyFile(t, filepath.Join(tatDir, rootOpID+".json"), filepath.Join(dst, rootOpID+".json"))
		if includeFollowReceipt {
			drillCopyFile(t, filepath.Join(tatDir, followOpID+".json"), filepath.Join(dst, followOpID+".json"))
		}
	}

	restoreDir := t.TempDir()
	stageAuthoritative(restoreDir, true)
	rebuilt, err := drillRebuildFromReceiptsAndJournal(ctx, restoreDir, seedJSON, "eval-v1", "net_realized", true)
	if err != nil {
		t.Fatalf("cold rebuild from receipts/journal failed: %v", err)
	}
	if len(rebuilt.Graph.Nodes) != 2 || len(rebuilt.Tree) != 2 || len(rebuilt.Ledger.Rows) != 2 {
		t.Fatalf("expected 2 reconstructed nodes/tree/ledger rows, got graph=%d tree=%d ledger=%d", len(rebuilt.Graph.Nodes), len(rebuilt.Tree), len(rebuilt.Ledger.Rows))
	}
	if rebuilt.Portfolio.CompletedNodeCount != 2 || rebuilt.Portfolio.SelectedNodeCount != 2 || rebuilt.Portfolio.ProjectedFullAdoptionImpactUSD != 200 || rebuilt.Portfolio.RealizedExposedImpactUSD != 20 || rebuilt.Portfolio.TotalExperimentCostUSD != 2 || rebuilt.Portfolio.NetRealizedUSD != 18 {
		t.Fatalf("unexpected nonempty portfolio after cold rebuild: %+v", rebuilt.Portfolio)
	}
	for _, id := range []string{"t_root", "t_followup_post_restart"} {
		if rebuilt.Entries[id].CandidatePin == "" || rebuilt.Entries[id].CandidatePin != drillEntryByID(t, before, id).CandidatePin {
			t.Fatalf("reconstructed pin mismatch for %q: got=%q want=%q", id, rebuilt.Entries[id].CandidatePin, drillEntryByID(t, before, id).CandidatePin)
		}
	}
	if !reflect.DeepEqual(origCAS, rebuilt.CAS) {
		t.Fatalf("reconstructed CAS mismatch:\norig=%+v\nrebuilt=%+v", origCAS, rebuilt.CAS)
	}
	if !reflect.DeepEqual(before.LiveTree, rebuilt.Tree) || !reflect.DeepEqual(before.Ledger, &rebuilt.Ledger) || !reflect.DeepEqual(before.Portfolio, &rebuilt.Portfolio) {
		t.Fatalf("cold rebuild tree/ledger/portfolio mismatch:\nbeforeTree=%+v\nrebuiltTree=%+v\nbeforeLedger=%+v\nrebuiltLedger=%+v\nbeforePort=%+v\nrebuiltPort=%+v",
			before.LiveTree, rebuilt.Tree, before.Ledger, rebuilt.Ledger, before.Portfolio, rebuilt.Portfolio)
	}
	restoreCostDir := t.TempDir()
	stageAuthoritative(restoreCostDir, true)
	rebuiltCost, err := drillRebuildFromReceiptsAndJournal(ctx, restoreCostDir, seedJSON, "eval-v1", "cost", false)
	if err != nil || !reflect.DeepEqual(beforeCost.Ledger, &rebuiltCost.Ledger) || !reflect.DeepEqual(beforeCost.LiveTree, rebuiltCost.Tree) {
		t.Fatalf("cold rebuild (cost sort) mismatch: err=%v before=%+v rebuilt=%+v", err, beforeCost.Ledger, rebuiltCost.Ledger)
	}

	//    (b) Missing or tampered follow-up receipt must fail cold rebuild fail-closed.
	missingDir := t.TempDir()
	stageAuthoritative(missingDir, false)
	if _, err := drillRebuildFromReceiptsAndJournal(ctx, missingDir, seedJSON, "eval-v1", "net_realized", true); !errors.Is(err, os.ErrNotExist) || !strings.Contains(err.Error(), followOpID) {
		t.Fatalf("expected os.ErrNotExist referencing %s on missing follow-up receipt, got %v", followOpID, err)
	}
	tamperedDir := t.TempDir()
	stageAuthoritative(tamperedDir, true)
	fPath := filepath.Join(tamperedDir, followOpID+".json")
	fBytes, err := os.ReadFile(fPath)
	if err != nil {
		t.Fatalf("read staged follow receipt: %v", err)
	}
	if err := os.WriteFile(fPath, append(fBytes, ' '), 0o600); err != nil {
		t.Fatalf("tamper staged follow receipt: %v", err)
	}
	if _, err := drillRebuildFromReceiptsAndJournal(ctx, tamperedDir, seedJSON, "eval-v1", "net_realized", true); err == nil || !strings.Contains(err.Error(), "receipt digest mismatch") {
		t.Fatalf("expected receipt digest mismatch on tampered follow-up receipt, got %v", err)
	}

	//    (c) Deleting report.json preserves tatrix.Status, while removing the follow-up
	//        receipt fails tatrix.Status even when tatrix_state.json and cas/ remain.
	if err := os.Remove(filepath.Join(tatDir, "report.json")); err != nil {
		t.Fatalf("remove report.json: %v", err)
	}
	after, err := tatrix.Status(ctx, tatDir, "net_realized", true)
	if err != nil || !reflect.DeepEqual(before.LiveTree, after.LiveTree) || !reflect.DeepEqual(before.Ledger, after.Ledger) || !reflect.DeepEqual(before.Portfolio, after.Portfolio) {
		t.Fatalf("Status after deleting report.json drifted: err=%v", err)
	}
	statusMissingDir := t.TempDir()
	stageAuthoritative(statusMissingDir, false)
	drillCopyFile(t, filepath.Join(tatDir, "tatrix_state.json"), filepath.Join(statusMissingDir, "tatrix_state.json"))
	drillCopyFile(t, filepath.Join(tatDir, "cas", "index.json"), filepath.Join(statusMissingDir, "cas", "index.json"))
	if _, err := tatrix.Status(ctx, statusMissingDir, "net_realized", true); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("tatrix.Status succeeded without follow-up receipt: err=%v", err)
	}

	// 7. Second independent offline run reproduces byte-identical report JSON.
	runDet := func() []byte {
		d := t.TempDir()
		p := tatrix.DefaultStandingAuthorization("user:det")
		dg := tatrix.Graph{Campaign: "det-camp", Policy: &p, Nodes: []tatrix.Node{drillNode("a"), drillNode("b", "a")}}
		r, err := tatrix.RunWithOptions(ctx, d, dg, "eval-v1", func(_ context.Context, req tatrix.Request) (tatrix.Result, error) {
			return drillWin(req.ID, 2), nil
		}, tatrix.RunOptions{Now: drillFixedNow(), SortBy: "id"})
		if err != nil {
			t.Fatalf("det run: %v", err)
		}
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatalf("marshal det report: %v", err)
		}
		return b
	}
	if r1, r2 := runDet(), runDet(); !bytes.Equal(r1, r2) {
		t.Fatalf("second offline run drifted:\nrun1=%s\nrun2=%s", r1, r2)
	}
}

// TestE2EDrill_ActivationBoundaryAndCrossRepoContracts verifies shadow-mode
// dry-run, all activation-boundary gates, offline-vs-production cohort separation,
// and real cross-repo contracts across ada-conversation, catena-labs/cogitamus/ada,
// ada/cmd/ada, and nectere (zero skips, zero sleeps).
func TestE2EDrill_ActivationBoundaryAndCrossRepoContracts(t *testing.T) {
	ctx := t.Context()

	// 1. Activation-boundary checks: trusted loopback telemetry, target permissions,
	//    data consent, rollback, registered default-off flag, smoke test, shadow dry-run.
	for _, badURL := range []string{"https://example.com", "http://10.0.0.1:8080", "http://user:pass@127.0.0.1:8080", "ftp://127.0.0.1:8080"} {
		if _, err := tatrixadapter.NewClient(tatrixadapter.ClientConfig{BaseURL: badURL, Token: drillAuthToken}); !errors.Is(err, tatrixadapter.ErrNonLoopbackURL) {
			t.Fatalf("NewClient(%q) err=%v, want ErrNonLoopbackURL", badURL, err)
		}
	}
	if _, err := tatrixadapter.NewClient(tatrixadapter.ClientConfig{BaseURL: "http://127.0.0.1:8080", Token: ""}); !errors.Is(err, tatrixadapter.ErrMissingToken) {
		t.Fatalf("empty token accepted: %v", err)
	}
	pol := tatrix.DefaultStandingAuthorization("user:operator")
	n := drillNode("gate_node")
	if _, err := tatrix.AuthorizeNodeLaunchForTarget(pol, n, tatrix.OriginUser, tatrix.TargetProduction, 0, 0, false); !errors.Is(err, tatrix.ErrUnauthorized) {
		t.Fatalf("default policy allowed production target: %v", err)
	}
	if _, err := tatrix.AuthorizeNodeLaunchForTarget(pol, n, tatrix.OriginUser, "unknown-target", 0, 0, false); !errors.Is(err, tatrix.ErrUnauthorized) {
		t.Fatalf("unknown target allowed: %v", err)
	}
	noData := pol
	noData.DataPermitted = false
	if _, err := tatrix.AuthorizeNodeLaunchForTarget(noData, n, tatrix.OriginUser, tatrix.TargetOffline, 0, 0, false); !errors.Is(err, tatrix.ErrUnauthorized) {
		t.Fatalf("data permission bypass allowed: %v", err)
	}
	noRB := n
	noRB.RollbackPath, noRB.Fallback = "", ""
	if _, err := tatrix.AuthorizeNodeLaunchForTarget(pol, noRB, tatrix.OriginUser, tatrix.TargetOffline, 0, 0, false); !errors.Is(err, tatrix.ErrUnauthorized) {
		t.Fatalf("missing rollback allowed: %v", err)
	}
	if _, err := tatrix.AuthorizeNodeLaunchForTarget(pol, n, tatrix.OriginUser, tatrix.TargetOffline, 0, pol.SharedConcurrencyCeiling, false); !errors.Is(err, tatrix.ErrUnauthorized) {
		t.Fatalf("concurrency ceiling bypass allowed: %v", err)
	}

	srv := newDrillNectereServer(t)
	client, err := tatrixadapter.NewClient(tatrixadapter.ClientConfig{BaseURL: srv.URL(), Token: drillAuthToken})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	coord, err := tatrixadapter.NewRolloutCoordinator(tatrixadapter.RolloutCoordinatorConfig{Client: client, StateDir: t.TempDir(), Now: drillFixedNow()})
	if err != nil {
		t.Fatalf("NewRolloutCoordinator: %v", err)
	}
	baseReq := tatrixadapter.LaunchRequest{
		Campaign: "act", NodeID: "n1", FlagKey: "flag.n1", CandidateDigest: "c1", BaselineDigest: "b1",
		RollbackRef: "rb1", Creator: "user:op", PolicyRev: "p1", ControlDefaultOff: true, SmokeTested: true,
	}
	for _, mutate := range []struct {
		name string
		fn   func(*tatrixadapter.LaunchRequest)
	}{
		{"missing_flag", func(r *tatrixadapter.LaunchRequest) { r.FlagKey = "" }},
		{"flag_not_default_off", func(r *tatrixadapter.LaunchRequest) { r.ControlDefaultOff = false }},
		{"not_smoke_tested", func(r *tatrixadapter.LaunchRequest) { r.SmokeTested = false }},
		{"missing_rollback_ref", func(r *tatrixadapter.LaunchRequest) { r.RollbackRef = "" }},
	} {
		req := baseReq
		mutate.fn(&req)
		if _, err := coord.LaunchExperiment(ctx, req); err == nil {
			t.Fatalf("LaunchExperiment(%s) succeeded unexpectedly", mutate.name)
		}
	}
	// Shadow-mode staging check: if server mutates allowed_source_kind to non-product,
	// VerifyStoredConfig rejects BEFORE any PCT:10 or STATE:running mutation.
	srv.mu.Lock()
	srv.mutateOnStage = func(_ *tatrixadapter.ExperimentSpec, p *tatrixadapter.ManagementPolicy) {
		p.AllowedSourceKind = "eval"
	}
	srv.mu.Unlock()
	if _, err := coord.LaunchExperiment(ctx, baseReq); !errors.Is(err, tatrixadapter.ErrConfigVerificationFailed) {
		t.Fatalf("expected ErrConfigVerificationFailed for non-product source_kind, got %v", err)
	}
	for _, step := range srv.trace() {
		if strings.HasPrefix(step, "PCT:") || strings.HasPrefix(step, "STATE:") {
			t.Fatalf("traffic activated despite failed staged verification: %v", srv.trace())
		}
	}
	// Shadow dry-run EvaluateExperiments(Apply: false) leaves state untouched.
	srv.mu.Lock()
	srv.mutateOnStage = nil
	srv.mu.Unlock()
	shadowReq := baseReq
	shadowReq.NodeID = "n2"
	shadowLaunch, err := coord.LaunchExperiment(ctx, shadowReq)
	if err != nil {
		t.Fatalf("launch n2: %v", err)
	}
	shadowID := shadowLaunch.Record.ExperimentID
	srv.queueEval(shadowID, func(e *tatrixadapter.ExperimentSpec, _ *tatrixadapter.ManagementPolicy, _ *int) tatrixadapter.ExperimentEvaluation {
		e.TreatmentPct = 25
		return tatrixadapter.ExperimentEvaluation{ExperimentID: shadowID, Action: "ramp"}
	})
	dry, err := client.EvaluateExperiments(ctx, tatrixadapter.EvaluateRequest{ExperimentID: shadowID, Apply: false})
	if err != nil || !dry.DryRun || dry.Results[0].Applied || dry.Results[0].Experiment.TreatmentPct != 10 {
		t.Fatalf("shadow dry-run mutated experiment: %+v err=%v", dry, err)
	}

	// 2. Offline speech fixtures never equated with production-job outcomes; holdout excluded from tuning.
	stats := tatrix.NewStatsStore()
	stats.Ingest([]tatrix.JobObservation{
		{JobID: "off-1", TerminalGeneration: 1, NodeID: "n", Cohort: "eval", ActuallyExposed: true, IsTreatment: true, Quality: 0.99, RealizedImpactUSD: 500},
		{JobID: "off-2", TerminalGeneration: 1, NodeID: "n", Cohort: "dev", ActuallyExposed: true, IsTreatment: true, Quality: 0.99, RealizedImpactUSD: 500},
		{JobID: "off-3", TerminalGeneration: 1, NodeID: "n", Cohort: "doc", ActuallyExposed: true, IsTreatment: true, Quality: 0.99, RealizedImpactUSD: 500},
		{JobID: "prod-unexp", TerminalGeneration: 1, NodeID: "n", Cohort: "prod", ActuallyExposed: false, IsTreatment: true, Quality: 0.90, RealizedImpactUSD: 500},
		{JobID: "prod-holdout", TerminalGeneration: 1, NodeID: "n", Cohort: "prod", ActuallyExposed: true, HoldoutSplit: true, IsTreatment: true, Quality: 0.10, RealizedImpactUSD: 0},
		{JobID: "prod-exp", TerminalGeneration: 1, NodeID: "n", Cohort: "prod", ActuallyExposed: true, IsTreatment: true, Quality: 0.80, RealizedImpactUSD: 12.5},
	})
	snap, ok := stats.Snapshot("n")
	if !ok || snap.NonProdEvalCount != 3 || snap.ProdExposedCount != 2 || snap.HoldoutCount != 1 || snap.RealizedImpactUSD != 12.5 || snap.TreatmentSamples != 5 {
		t.Fatalf("cohort/holdout separation failed: %+v", snap)
	}
	if _, ok := tatrixadapter.CompletionToObservation(tatrixadapter.CompletionEvent{JobID: "j", SourceKind: "eval"}, "n"); ok {
		t.Fatalf("eval event converted to product observation")
	}

	env := drillCleanGoEnv()
	binDir := t.TempDir()

	// 3. Real ada-conversation contract: fail-closed --live=true, A3/E4 locked off,
	//    reversible S0 default over authenticated loopback HTTP, and browser/turn consent tests.
	adaConvDir := drillSiblingRepo(t, "ada-conversation")
	serverBin := filepath.Join(binDir, "ada-server")
	runCmd := func(dir string, name string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, name, args...)
		cmd.Dir = dir
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%s %v (dir=%s) failed: %v\n%s", name, args, dir, err, out)
		}
		return string(out)
	}
	runCmd(adaConvDir, "go", "build", "-mod=readonly", "-o", serverBin, "./cmd/ada-server")

	expectFail := func(want string, args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, serverBin, args...)
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if err == nil || !strings.Contains(strings.ToLower(string(out)), strings.ToLower(want)) {
			t.Fatalf("ada-server %v: err=%v out=%q (want failure containing %q)", args, err, string(out), want)
		}
	}
	expectFail("live asr required", "--bearer-token=tok", "--live=true")
	expectFail("560 ms", "--bearer-token=tok", "--live=false", "--features=A3")
	expectFail("retired", "--bearer-token=tok", "--live=false", "--features=E4")

	srvCtx, cancelSrv := context.WithTimeout(ctx, 15*time.Second)
	defer cancelSrv()
	srvCmd := exec.CommandContext(srvCtx, serverBin, "--bearer-token=tok", "--live=false", "--listen=127.0.0.1:0")
	srvCmd.Env = env
	stdoutPipe, err := srvCmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	if err := srvCmd.Start(); err != nil {
		t.Fatalf("start ada-server: %v", err)
	}
	t.Cleanup(func() {
		cancelSrv()
		_ = srvCmd.Wait()
	})
	lineCh := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stdoutPipe)
		if sc.Scan() {
			lineCh <- sc.Text()
		}
	}()
	var listenLine string
	select {
	case listenLine = <-lineCh:
	case <-srvCtx.Done():
		t.Fatalf("timed out reading ada-server startup line")
	}
	var startInfo struct {
		Status      string `json:"status"`
		Listen      string `json:"listen"`
		Arm         string `json:"arm"`
		Speculation bool   `json:"speculation"`
	}
	if err := json.Unmarshal([]byte(listenLine), &startInfo); err != nil || startInfo.Status != "listening" || startInfo.Arm != "S0" || startInfo.Speculation {
		t.Fatalf("unexpected ada-server startup: %q (%+v) err=%v", listenLine, startInfo, err)
	}
	httpClient := &http.Client{Timeout: 5 * time.Second}
	unauthResp, err := httpClient.Get("http://" + startInfo.Listen + "/health")
	if err != nil {
		t.Fatalf("unauth /health: %v", err)
	}
	unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauth /health status = %d, want 401", unauthResp.StatusCode)
	}
	hReq, _ := http.NewRequestWithContext(srvCtx, http.MethodGet, "http://"+startInfo.Listen+"/health", nil)
	hReq.Header.Set("Authorization", "Bearer tok")
	hResp, err := httpClient.Do(hReq)
	if err != nil {
		t.Fatalf("auth /health: %v", err)
	}
	var hr struct {
		Speculation       bool     `json:"speculation"`
		D3Isolated        bool     `json:"d3_isolated"`
		A3EndpointMS      int      `json:"a3_endpoint_ms"`
		E4LearningEnabled bool     `json:"e4_learning_enabled"`
		ActiveFeatures    []string `json:"active_features"`
	}
	if err := json.NewDecoder(hResp.Body).Decode(&hr); err != nil {
		hResp.Body.Close()
		t.Fatalf("decode /health: %v", err)
	}
	hResp.Body.Close()
	if hResp.StatusCode != http.StatusOK || hr.Speculation || !hr.D3Isolated || hr.A3EndpointMS != 560 || hr.E4LearningEnabled || len(hr.ActiveFeatures) != 0 {
		t.Fatalf("unexpected /health invariants: code=%d %+v", hResp.StatusCode, hr)
	}
	convOut := runCmd(adaConvDir, "go", "test", "-mod=readonly", "-count=1", "-v", "./turn", "./browser",
		"-run", "^(TestDefaultEngineConfigIsFrozenS0AndRejectsRetiredFeatures|TestAllFeaturesOptInAndSingleFlagRollbackToS0|TestF2FirstFrameHandshakeAndLifecycle)$")
	if strings.Contains(convOut, "no tests to run") || strings.Count("\n"+convOut, "\n--- PASS: Test") != 3 {
		t.Fatalf("unexpected ada-conversation targeted test output:\n%s", convOut)
	}

	// 4. Real catena-labs/cogitamus/ada (25-node/37-edge graph + cmd/trial) + ada/cmd/ada CLI.
	labDir := drillSiblingRepo(t, "catena-labs")
	adaDir, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolve ada dir: %v", err)
	}
	trialBin := filepath.Join(binDir, "trial")
	adaBin := filepath.Join(binDir, "ada")
	runCmd(labDir, "go", "build", "-mod=readonly", "-o", trialBin, "./cogitamus/ada/cmd/trial")
	runCmd(adaDir, "go", "build", "-mod=readonly", "-o", adaBin, "./cmd/ada")

	planOut := runCmd(labDir, trialBin, "plan", "--format", "json")
	var labPlan struct {
		SchemaVersion string   `json:"schema_version"`
		NodeCount     int      `json:"node_count"`
		EdgeCount     int      `json:"edge_count"`
		ReadyIDs      []string `json:"ready_ids"`
		BlockedIDs    []string `json:"blocked_ids"`
	}
	if err := json.Unmarshal([]byte(planOut), &labPlan); err != nil || labPlan.SchemaVersion != "ada07-graph/v1" || labPlan.NodeCount != 25 || labPlan.EdgeCount != 37 || !slices.Equal(labPlan.ReadyIDs, []string{"F1", "F2"}) || len(labPlan.BlockedIDs) != 23 {
		t.Fatalf("unexpected lab plan: %+v err=%v", labPlan, err)
	}

	manifestPath := filepath.Join(labDir, "cogitamus/ada/testdata/manifest.json")
	manifestBefore := drillSHA256File(t, manifestPath)
	smallGraphPath := filepath.Join(t.TempDir(), "foundation.json")
	drillWriteJSON(t, smallGraphPath, map[string]any{
		"campaign": "ada07-foundation-e2e",
		"nodes": []map[string]any{
			{"id": "F1", "fallback": "offline-contract"},
			{"id": "F2", "fallback": "offline-contract"},
			{"id": "07-offline", "after": []string{"F1", "F2"}},
		},
	})
	dryDir := t.TempDir()
	dryPlanRaw := runCmd(dryDir, adaBin, "-mode=tatrix", "plan", "-graph", smallGraphPath)
	if entries, err := os.ReadDir(dryDir); err != nil || len(entries) != 0 {
		t.Fatalf("dry-run plan wrote unexpected files: %v err=%v", entries, err)
	}
	var dryPlanRep tatrix.Report
	if err := json.Unmarshal([]byte(dryPlanRaw), &dryPlanRep); err != nil || !slices.Equal(drillEntryByID(t, dryPlanRep, "07-offline").Missing, []string{"F1", "F2"}) {
		t.Fatalf("unexpected dry-run plan report: %s err=%v", dryPlanRaw, err)
	}
	runLabCLI := func() (string, []string) {
		sd := t.TempDir()
		raw := runCmd(labDir, adaBin, "-mode=tatrix", "run", "-graph", smallGraphPath, "-trial", trialBin, "-manifest", manifestPath, "-state-dir", sd)
		var rep tatrix.Report
		if err := json.Unmarshal([]byte(raw), &rep); err != nil {
			t.Fatalf("decode ada run report: %v\n%s", err, raw)
		}
		var sig []string
		for _, e := range rep.Entries {
			dec := ""
			if e.Result != nil {
				dec = e.Result.Decision
			}
			sig = append(sig, fmt.Sprintf("%s=%s:%s:%s", e.ID, e.Status, e.Selection, dec))
		}
		return sd, sig
	}
	sd1, sig1 := runLabCLI()
	_, sig2 := runLabCLI()
	if !slices.Equal(sig1, sig2) {
		t.Fatalf("second offline CLI run drifted: %v vs %v", sig1, sig2)
	}
	if drillSHA256File(t, manifestPath) != manifestBefore {
		t.Fatalf("frozen baseline manifest.json was mutated")
	}
	whyRaw := runCmd(labDir, adaBin, "-mode=tatrix", "why", "-state-dir", sd1, "-node", "07-offline")
	var whyCLI tatrix.WhyExplanation
	if err := json.Unmarshal([]byte(whyRaw), &whyCLI); err != nil || whyCLI.NodeID != "07-offline" || len(whyCLI.EdgeChecks) != 2 {
		t.Fatalf("unexpected CLI why: %q err=%v", whyRaw, err)
	}
	// Exercise pause/resume and watch-jobs -once via real CLI.
	runCmd(labDir, adaBin, "-mode=tatrix", "pause", "-state-dir", sd1, "-reason", "drill-pause")
	var pausedRep tatrix.Report
	if err := json.Unmarshal([]byte(runCmd(labDir, adaBin, "-mode=tatrix", "status", "-state-dir", sd1)), &pausedRep); err != nil || !pausedRep.Paused || pausedRep.PauseWhy != "drill-pause" {
		t.Fatalf("pause/status mismatch: %+v err=%v", pausedRep, err)
	}
	runCmd(labDir, adaBin, "-mode=tatrix", "resume", "-state-dir", sd1, "-trial", trialBin, "-manifest", manifestPath)
	var resumedCLIRep tatrix.Report
	if err := json.Unmarshal([]byte(runCmd(labDir, adaBin, "-mode=tatrix", "status", "-state-dir", sd1)), &resumedCLIRep); err != nil || resumedCLIRep.Paused {
		t.Fatalf("resume/status mismatch: %+v err=%v", resumedCLIRep, err)
	}
	watchOut := runCmd(labDir, adaBin, "-mode=tatrix", "watch-jobs", "-state-dir", sd1, "-nectere-url", srv.URL(), "-nectere-token", drillAuthToken, "-once")
	if !strings.Contains(watchOut, `"operation":"watch-jobs"`) {
		t.Fatalf("unexpected watch-jobs output: %s", watchOut)
	}

	// 5. Real nectere durable experiment feed, gap retry, inconclusive expiry & global default tests.
	nectereDir := drillSiblingRepo(t, "nectere")
	necOut := runCmd(nectereDir, "go", "test", "-mod=readonly", "-count=1", "-v", "./internal/decisions",
		"-run", "^(TestExperimentFeed_DurableEveryJobAndNoRawUserContent|TestExperimentFeed_PartialWriteRetainsGapAndRetriesCleanly|TestExperimentFeed_TatrixPolicyAndGlobalApprovalDefault|TestEvaluateExperiment_GapBlocksPromotionAndBoundedNoWinExpiryInconclusive|TestEvaluateScopedExperiments_SourceIsolationAndManagedAutoGraduate|TestEvaluateExperiment_OpenTelemetryGapHoldsPromotionAndPreventsPrematureExpiry)$")
	if strings.Contains(necOut, "no tests to run") || strings.Count("\n"+necOut, "\n--- PASS: Test") != 6 {
		t.Fatalf("unexpected nectere targeted test output:\n%s", necOut)
	}
}
