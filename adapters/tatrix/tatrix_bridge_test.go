package tatrix

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	coretatrix "github.com/WillBeebe/ada/tatrix"
)

const testAuthToken = "nectere-loopback-test-token"

type mockNectereServer struct {
	mu                sync.Mutex
	token             string
	events            []CompletionEvent
	ignoreSourceParam bool

	experiments           map[string]*ExperimentSpec
	policies              map[string]*ManagementPolicy
	transitions           map[string][]ExperimentTransition
	evaluations           map[string]*ExperimentEvaluation
	openGaps              map[string]int
	currentEpoch          RuntimeEpoch
	postCount             int
	getCount              int
	evalCount             int
	bumpCount             int
	pctCalls              int
	stateCalls            int
	failFirstPostAfterPut bool
	failGetAtCall         int
	failSetStateBeforePut bool
	failSetStateAfterPut  bool
	forceApprovalTrue     bool
	forceManagedBy        string
	mutateOnStage         func(*ExperimentSpec, *ManagementPolicy)
	mutateOnActivate      func(*ExperimentSpec, *ManagementPolicy)
	callTrace             []string
	server                *httptest.Server
}

func newMockNectereServer(t *testing.T) *mockNectereServer {
	t.Helper()
	m := &mockNectereServer{
		token:       testAuthToken,
		experiments: map[string]*ExperimentSpec{},
		policies:    map[string]*ManagementPolicy{},
		transitions: map[string][]ExperimentTransition{},
		evaluations: map[string]*ExperimentEvaluation{},
		openGaps:    map[string]int{},
		currentEpoch: RuntimeEpoch{
			Epoch:  1,
			Reason: "initial",
			Actor:  "system",
		},
	}
	m.server = httptest.NewServer(http.HandlerFunc(m.serveHTTP))
	t.Cleanup(m.server.Close)
	return m
}

func (m *mockNectereServer) URL() string { return m.server.URL }

func (m *mockNectereServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	got := r.Header.Get("X-Sidecar-Token")
	if got == "" {
		if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
			got = strings.TrimPrefix(auth, "Bearer ")
		}
	}
	if got != m.token {
		http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
		return
	}

	path := r.URL.Path
	switch {
	case r.Method == http.MethodGet && path == "/api/telemetry/experiments/completions":
		m.handleCompletions(w, r)
	case r.Method == http.MethodGet && path == "/api/telemetry/experiments":
		m.handleList(w, r)
	case r.Method == http.MethodPost && path == "/api/telemetry/experiments":
		m.handleUpsert(w, r)
	case r.Method == http.MethodPost && path == "/api/telemetry/experiments/evaluate":
		m.handleEvaluate(w, r)
	case r.Method == http.MethodPost && path == "/api/telemetry/experiments/epochs/bump":
		m.handleEpochBump(w, r)
	case r.Method == http.MethodGet && strings.HasPrefix(path, "/api/telemetry/experiments/"):
		id := strings.TrimPrefix(path, "/api/telemetry/experiments/")
		m.handleGet(w, r, id)
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/pct"):
		id := strings.TrimSuffix(strings.TrimPrefix(path, "/api/telemetry/experiments/"), "/pct")
		m.handleSetPct(w, r, id)
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/state"):
		id := strings.TrimSuffix(strings.TrimPrefix(path, "/api/telemetry/experiments/"), "/state")
		m.handleSetState(w, r, id)
	default:
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
	}
}

func decodeStrict(r *http.Request, dst any) error {
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("trailing JSON data")
	}
	return nil
}

func (m *mockNectereServer) handleCompletions(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	sinceSeq, _ := strconv.ParseInt(q.Get("since_seq"), 10, 64)
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit <= 0 {
		limit = 100
	}
	sourceKind := strings.TrimSpace(q.Get("source_kind"))
	expID := strings.TrimSpace(q.Get("experiment_id"))
	cursorName := strings.TrimSpace(q.Get("cursor"))
	if cursorName == "" {
		cursorName = "default"
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	var latestSeq int64
	out := make([]CompletionEvent, 0, limit)
	for _, ev := range m.events {
		if ev.Seq > latestSeq {
			latestSeq = ev.Seq
		}
		if ev.Seq <= sinceSeq {
			continue
		}
		if !m.ignoreSourceParam && sourceKind != "" && !strings.EqualFold(ev.SourceKind, sourceKind) {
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
	nextSeq := sinceSeq
	if len(out) > 0 {
		nextSeq = out[len(out)-1].Seq
	}
	_ = json.NewEncoder(w).Encode(CompletionFeedPage{
		Events:     out,
		CursorName: cursorName,
		SourceKind: sourceKind,
		SinceSeq:   sinceSeq,
		NextSeq:    nextSeq,
		LatestSeq:  latestSeq,
	})
}

func (m *mockNectereServer) handleList(w http.ResponseWriter, _ *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	exps := make([]ExperimentSpec, 0, len(m.experiments))
	pols := make(map[string]ManagementPolicy, len(m.policies))
	for _, e := range m.experiments {
		exps = append(exps, *e)
	}
	for id, p := range m.policies {
		pols[id] = *p
	}
	_ = json.NewEncoder(w).Encode(ListExperimentsResponse{
		Experiments:  exps,
		CurrentEpoch: m.currentEpoch,
		Policies:     pols,
	})
}

func (m *mockNectereServer) handleUpsert(w http.ResponseWriter, r *http.Request) {
	var req ExperimentUpsertRequest
	if err := decodeStrict(r, &req); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusBadRequest)
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.postCount++
	m.callTrace = append(m.callTrace, fmt.Sprintf("POST:%s:%s:%d", req.ExperimentID, req.State, req.TreatmentPct))

	spec := &ExperimentSpec{
		ID:            req.ExperimentID,
		FlagKey:       req.FlagKey,
		Layer:         firstNonEmpty(req.Layer, "default"),
		LayerMode:     firstNonEmpty(req.LayerMode, "orthogonal"),
		Salt:          req.Salt,
		State:         firstNonEmpty(req.State, StateRunning),
		Description:   req.Description,
		Owner:         req.Owner,
		PrimaryMetric: firstNonEmpty(req.PrimaryMetric, defaultRolloutPrimaryMetric),
		RuntimeEpoch:  m.currentEpoch.Epoch,
		BucketStart:   0,
		BucketEnd:     100,
		TreatmentPct:  req.TreatmentPct,
	}
	if req.BucketStart != nil {
		spec.BucketStart = *req.BucketStart
	}
	if req.BucketEnd != nil {
		spec.BucketEnd = *req.BucketEnd
	}
	if req.Config != nil {
		spec.Config = *req.Config
	}
	if m.forceApprovalTrue {
		tr := true
		spec.Config.RequireApprovalForGraduate = &tr
	}
	m.experiments[spec.ID] = spec

	managedBy := req.ManagedBy
	if m.forceManagedBy != "" {
		managedBy = m.forceManagedBy
	}
	pol := m.policies[spec.ID]
	if pol == nil {
		pol = &ManagementPolicy{
			ExperimentID:  spec.ID,
			RolloutStages: map[string]RolloutReceipt{},
		}
	}
	pol.ManagedBy = firstNonEmpty(managedBy, pol.ManagedBy)
	pol.Creator = firstNonEmpty(req.Creator, pol.Creator)
	pol.PolicyRev = firstNonEmpty(req.PolicyRev, pol.PolicyRev)
	pol.AllowedSourceKind = firstNonEmpty(req.AllowedSourceKind, pol.AllowedSourceKind)
	pol.MaxTrials = max(req.MaxTrials, pol.MaxTrials)
	if req.MaxCostUSD > 0 {
		pol.MaxCostUSD = req.MaxCostUSD
	}
	if req.MaxDurationSec > 0 {
		pol.MaxDurationSec = req.MaxDurationSec
	}
	if spec.Config.RequireApprovalForGraduate != nil && !*spec.Config.RequireApprovalForGraduate && pol.ManagedBy == ManagedByTatrix {
		pol.AutoGraduateEnabled = true
	}
	if req.RolloutStage != "" {
		pol.RolloutStage = req.RolloutStage
		pol.RolloutStages[req.RolloutStage] = RolloutReceipt{
			Stage:         req.RolloutStage,
			Status:        "confirmed",
			Actor:         pol.Creator,
			Reference:     pol.PolicyRev,
			ConfirmedAtNs: time.Now().UTC().UnixNano(),
			TreatmentPct:  spec.TreatmentPct,
			RuntimeEpoch:  spec.RuntimeEpoch,
		}
	}
	if m.mutateOnStage != nil {
		m.mutateOnStage(spec, pol)
	}
	m.policies[spec.ID] = pol

	if m.failFirstPostAfterPut && m.postCount == 1 {
		// Simulate ambiguous HTTP failure AFTER persistence on Nectere.
		http.Error(w, `{"error":"simulated post-commit gateway timeout"}`, http.StatusGatewayTimeout)
		return
	}

	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(ExperimentUpsertResponse{
		Experiment: spec,
		Policy:     pol,
	})
}

func (m *mockNectereServer) handleGet(w http.ResponseWriter, _ *http.Request, id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.getCount++
	m.callTrace = append(m.callTrace, "GET:"+id)
	if m.failGetAtCall > 0 && m.getCount == m.failGetAtCall {
		http.Error(w, `{"error":"simulated staged GET timeout"}`, http.StatusGatewayTimeout)
		return
	}
	exp, ok := m.experiments[id]
	if !ok {
		http.Error(w, `{"error":"decisions: experiment not found"}`, http.StatusNotFound)
		return
	}
	resp := ExperimentStatusResponse{
		Experiment:   exp,
		Evaluation:   m.evaluations[id],
		Transitions:  m.transitions[id],
		CurrentEpoch: m.currentEpoch,
		OpenGaps:     m.openGaps[id],
		Policy:       m.policies[id],
	}
	_ = json.NewEncoder(w).Encode(resp)
}

func (m *mockNectereServer) handleSetPct(w http.ResponseWriter, r *http.Request, id string) {
	var req SetPctRequest
	if err := decodeStrict(r, &req); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusBadRequest)
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pctCalls++
	m.callTrace = append(m.callTrace, fmt.Sprintf("PCT:%s:%d", id, *req.TreatmentPct))
	exp, ok := m.experiments[id]
	if !ok {
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		return
	}
	fromPct := exp.TreatmentPct
	exp.TreatmentPct = *req.TreatmentPct
	tr := ExperimentTransition{
		ExperimentID: id,
		Action:       "manual_set_pct",
		FromState:    exp.State,
		ToState:      exp.State,
		FromPct:      fromPct,
		ToPct:        exp.TreatmentPct,
		RuntimeEpoch: m.currentEpoch.Epoch,
		Actor:        req.Actor,
		Reason:       req.Reason,
	}
	m.transitions[id] = append(m.transitions[id], tr)
	_ = json.NewEncoder(w).Encode(ExperimentMutationResponse{Experiment: exp, Transition: &tr})
}

func (m *mockNectereServer) handleSetState(w http.ResponseWriter, r *http.Request, id string) {
	var req SetStateRequest
	if err := decodeStrict(r, &req); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusBadRequest)
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stateCalls++
	m.callTrace = append(m.callTrace, fmt.Sprintf("STATE:%s:%s", id, req.State))
	if m.failSetStateBeforePut {
		m.failSetStateBeforePut = false
		http.Error(w, `{"error":"simulated state write failure before commit"}`, http.StatusServiceUnavailable)
		return
	}
	exp, ok := m.experiments[id]
	if !ok {
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		return
	}
	fromState := exp.State
	exp.State = req.State
	if m.mutateOnActivate != nil && req.State == StateRunning {
		m.mutateOnActivate(exp, m.policies[id])
	}
	tr := ExperimentTransition{
		ExperimentID: id,
		Action:       "manual_" + req.State,
		FromState:    fromState,
		ToState:      req.State,
		FromPct:      exp.TreatmentPct,
		ToPct:        exp.TreatmentPct,
		RuntimeEpoch: m.currentEpoch.Epoch,
		Actor:        req.Actor,
		Reason:       req.Reason,
	}
	m.transitions[id] = append(m.transitions[id], tr)
	if m.failSetStateAfterPut {
		m.failSetStateAfterPut = false
		http.Error(w, `{"error":"simulated post-commit timeout on state activation"}`, http.StatusGatewayTimeout)
		return
	}
	_ = json.NewEncoder(w).Encode(ExperimentMutationResponse{Experiment: exp, Transition: &tr})
}

func (m *mockNectereServer) handleEvaluate(w http.ResponseWriter, r *http.Request) {
	var req EvaluateRequest
	if err := decodeStrict(r, &req); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusBadRequest)
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.evalCount++
	m.callTrace = append(m.callTrace, fmt.Sprintf("EVAL:%s:apply=%v", req.ExperimentID, req.Apply))
	exp, ok := m.experiments[req.ExperimentID]
	if !ok {
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		return
	}
	ev := ExperimentEvaluation{
		ExperimentID: exp.ID,
		FlagKey:      exp.FlagKey,
		Action:       "hold",
		FromState:    exp.State,
		ToState:      exp.State,
		FromPct:      exp.TreatmentPct,
		ToPct:        exp.TreatmentPct,
		OpenGaps:     m.openGaps[exp.ID],
	}
	if custom := m.evaluations[exp.ID]; custom != nil {
		ev = *custom
	}
	item := EvaluateItem{Evaluation: ev}
	if req.Apply {
		switch {
		case ev.Action == "graduate" && m.openGaps[exp.ID] == 0:
			fromState := exp.State
			exp.State = StateGraduated
			exp.TreatmentPct = 100
			tr := ExperimentTransition{
				ExperimentID: exp.ID,
				Action:       "graduate",
				FromState:    fromState,
				ToState:      StateGraduated,
				FromPct:      ev.FromPct,
				ToPct:        100,
				RuntimeEpoch: m.currentEpoch.Epoch,
				Actor:        req.Actor,
				Reason:       ev.Reason,
			}
			m.transitions[exp.ID] = append(m.transitions[exp.ID], tr)
			item.Applied = true
			item.Transition = &tr
			item.Experiment = exp
		case (ev.Action == "ramp_up" || ev.Action == "ramp_down" || ev.Action == "start_bake") && m.openGaps[exp.ID] == 0:
			fromState := exp.State
			fromPct := exp.TreatmentPct
			if ev.ToState != "" {
				exp.State = ev.ToState
			}
			exp.TreatmentPct = ev.ToPct
			tr := ExperimentTransition{
				ExperimentID: exp.ID,
				Action:       ev.Action,
				FromState:    fromState,
				ToState:      exp.State,
				FromPct:      fromPct,
				ToPct:        exp.TreatmentPct,
				RuntimeEpoch: m.currentEpoch.Epoch,
				Actor:        req.Actor,
				Reason:       ev.Reason,
			}
			m.transitions[exp.ID] = append(m.transitions[exp.ID], tr)
			item.Applied = true
			item.Transition = &tr
			item.Experiment = exp
		case ev.Action == "kill" || ev.Action == "roll_back":
			fromState := exp.State
			fromPct := exp.TreatmentPct
			toState := ev.ToState
			if toState == "" {
				if ev.Action == "kill" {
					toState = StateKilled
				} else {
					toState = StateRolledBack
				}
			}
			exp.State = toState
			exp.TreatmentPct = 0
			tr := ExperimentTransition{
				ExperimentID: exp.ID,
				Action:       ev.Action,
				FromState:    fromState,
				ToState:      exp.State,
				FromPct:      fromPct,
				ToPct:        0,
				RuntimeEpoch: m.currentEpoch.Epoch,
				Actor:        req.Actor,
				Reason:       ev.Reason,
			}
			m.transitions[exp.ID] = append(m.transitions[exp.ID], tr)
			item.Applied = true
			item.Transition = &tr
			item.Experiment = exp
		}
	}
	_ = json.NewEncoder(w).Encode(EvaluateResponse{
		DryRun:       !req.Apply,
		CurrentEpoch: m.currentEpoch,
		Results:      []EvaluateItem{item},
	})
}

func (m *mockNectereServer) handleEpochBump(w http.ResponseWriter, r *http.Request) {
	var req EpochBumpRequest
	if err := decodeStrict(r, &req); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusBadRequest)
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.bumpCount++
	m.currentEpoch = RuntimeEpoch{
		Epoch:                 m.currentEpoch.Epoch + 1,
		RuntimeVersion:        req.RuntimeVersion,
		GitSHA:                req.GitSHA,
		Reason:                req.Reason,
		GraduatedExperimentID: req.GraduatedExperimentID,
		Actor:                 req.Actor,
		CreatedAtNs:           time.Now().UTC().UnixNano(),
	}
	_ = json.NewEncoder(w).Encode(EpochBumpResponse{Epoch: m.currentEpoch})
}

func TestClientLoopbackAndAuth(t *testing.T) {
	badURLs := []string{
		"",
		"http://example.com:8080",
		"https://10.0.0.1:443",
		"http://192.168.1.50:8080",
		"http://0.0.0.0:8080",
		"http://[::]:8080",
		"http://user:pass@127.0.0.1:8080",
		"file:///etc/passwd",
	}
	for _, raw := range badURLs {
		if _, err := NewClient(ClientConfig{BaseURL: raw, Token: testAuthToken}); !errors.Is(err, ErrNonLoopbackURL) {
			t.Fatalf("NewClient(%q) err = %v, want ErrNonLoopbackURL", raw, err)
		}
	}
	if _, err := NewClient(ClientConfig{BaseURL: "http://127.0.0.1:8080", Token: ""}); !errors.Is(err, ErrMissingToken) {
		t.Fatalf("NewClient(empty token) err = %v, want ErrMissingToken", err)
	}
	for _, okURL := range []string{"http://127.0.0.1:8080", "http://localhost:8080", "http://[::1]:8080"} {
		if _, err := NewClient(ClientConfig{BaseURL: okURL, Token: testAuthToken}); err != nil {
			t.Fatalf("NewClient(%q) unexpected error: %v", okURL, err)
		}
	}

	// Verify redirects are rejected fail-closed so loopback cannot redirect externally.
	redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://example.com/leak", http.StatusFound)
	}))
	defer redir.Close()
	c, err := NewClient(ClientConfig{BaseURL: redir.URL, Token: testAuthToken})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ListExperiments(t.Context(), "", "", ""); err == nil || !strings.Contains(err.Error(), "redirects are disallowed") {
		t.Fatalf("redirect request err = %v, want redirect disallowed error", err)
	}

	// Verify authentication rejection.
	srv := newMockNectereServer(t)
	badAuth, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: "wrong-token"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := badAuth.GetCompletions(t.Context(), CompletionsQuery{SinceSeq: 0}); err == nil {
		t.Fatal("expected 401 unauthorized with wrong token")
	}
}

func TestFeedConsumerPaginationFilteringAndCrashRecovery(t *testing.T) {
	srv := newMockNectereServer(t)
	srv.ignoreSourceParam = true // Force client-side defensive exclusion of coding/eval/doc!

	const expID = "tatrix-a1-v1-deadbeefcafe"
	boolFalse := false
	boolTrue := true

	var (
		seq             int64
		expectedProduct int
	)
	for i := 1; i <= 265; i++ {
		seq++
		ev := CompletionEvent{
			EventID:           fmt.Sprintf("ev-%03d", i),
			JobID:             fmt.Sprintf("job-%03d", i),
			Seq:               seq,
			TerminalGen:       1,
			TerminalStatus:    "completed",
			QualityScore:      0.91,
			FirstPassAccepted: true,
			CostUSD:           0.04,
			DurationMs:        240,
			TelemetryComplete: &boolTrue,
			PlanningEvent:     &boolTrue,
		}
		switch i % 10 {
		case 1:
			ev.SourceKind = SourceKindCoding
		case 2:
			ev.SourceKind = SourceKindEval
		case 3:
			ev.SourceKind = SourceKindDoc
		case 4:
			ev.SourceKind = "" // unknown/empty -> excluded fail-closed
		case 5:
			ev.SourceKind = SourceKindProduct
			ev.PlanningEvent = &boolFalse // non-planning auxiliary row -> skipped
		case 6:
			ev.SourceKind = SourceKindProduct
			ev.HasExposure = false // ordinary product job outside any experiment
			expectedProduct++
		default:
			ev.SourceKind = SourceKindProduct
			ev.HasExposure = true
			ev.PrimaryExperimentID = expID
			ev.PrimaryArm = "treatment"
			if i%2 == 0 {
				ev.PrimaryArm = "control"
			}
			if i%20 == 0 {
				ev.TerminalStatus = "timed_out"
				ev.FirstPassAccepted = false
				ev.TelemetryComplete = &boolFalse
			}
			expectedProduct++
		}
		srv.events = append(srv.events, ev)
	}

	// Initialize real Tatrix campaign state in stateDir.
	stateDir := t.TempDir()
	g := coretatrix.Graph{
		Campaign: "feed-test",
		Nodes: []coretatrix.Node{
			{
				ID:                     "A1",
				Title:                  "Candidate A1",
				Hypothesis:             "Improve latency",
				Comparator:             "control",
				PrimaryMetric:          "quality_score",
				ExposureWindow:         "24h",
				StoppingRule:           "msprt_alpha_0.05",
				ExpectedCostMillicents: 100,
				RollbackPath:           "flag:ada.a1=off",
			},
		},
	}
	if _, err := coretatrix.Plan(t.Context(), stateDir, g, "eval-pin-v1"); err != nil {
		t.Fatalf("tatrix.Plan: %v", err)
	}

	client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
	if err != nil {
		t.Fatal(err)
	}

	// Inject a crash/failure on the 3rd ImportEvidence call (before cursor persist for page 3).
	var importCalls int
	injectedErr := errors.New("simulated disk full during ImportEvidence")
	consumer1, err := NewFeedConsumer(FeedConsumerConfig{
		Client:           client,
		StateDir:         stateDir,
		CursorName:       "tatrix-main",
		PageLimit:        50,
		ExperimentToNode: map[string]string{expID: "A1"},
		ImportFn: func(ctx context.Context, dir string, obs []coretatrix.JobObservation, opts ...coretatrix.RunOptions) (coretatrix.Report, error) {
			importCalls++
			if importCalls == 3 {
				return coretatrix.Report{}, injectedErr
			}
			return coretatrix.ImportEvidence(ctx, dir, obs, opts...)
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	res1, err := consumer1.PollOnce(t.Context())
	if !errors.Is(err, injectedErr) {
		t.Fatalf("PollOnce with fault = %v, want %v", err, injectedErr)
	}
	// Cursor MUST have committed pages 1 & 2 (seq=100) and NOT page 3 (seq=150)!
	curAfterCrash, err := consumer1.Cursor()
	if err != nil {
		t.Fatal(err)
	}
	if curAfterCrash.LastSeq != 100 {
		t.Fatalf("cursor after page-3 failure = %d, want 100 (pages 1-2 committed, page 3 unadvanced)", curAfterCrash.LastSeq)
	}

	// Restart a fresh FeedConsumer against the same stateDir with no fault.
	consumer2, err := NewFeedConsumer(FeedConsumerConfig{
		Client:           client,
		StateDir:         stateDir,
		CursorName:       "tatrix-main",
		PageLimit:        50,
		ExperimentToNode: map[string]string{expID: "A1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	res2, err := consumer2.PollOnce(t.Context())
	if err != nil {
		t.Fatalf("PollOnce after restart: %v", err)
	}
	if res2.StartSeq != 100 || res2.EndSeq != 265 {
		t.Fatalf("restart catch-up range = (%d, %d], want (100, 265]", res2.StartSeq, res2.EndSeq)
	}
	totalImported := res1.ImportedCount + res2.ImportedCount
	if totalImported != expectedProduct {
		t.Fatalf("total imported product observations = %d, want %d", totalImported, expectedProduct)
	}
	curFinal, err := consumer2.Cursor()
	if err != nil {
		t.Fatal(err)
	}
	if curFinal.LastSeq != 265 || curFinal.TotalImported != uint64(expectedProduct) {
		t.Fatalf("final cursor = %+v, want LastSeq=265 TotalImported=%d", curFinal, expectedProduct)
	}
	if curFinal.TotalFiltered == 0 {
		t.Fatalf("expected non-zero filtered non-product events (coding/eval/doc/unknown), got 0")
	}

	// Verify Tatrix persisted observations include A1 and zero coding/eval/doc leaks.
	rep, err := coretatrix.Status(t.Context(), stateDir, "", false)
	if err != nil {
		t.Fatalf("tatrix.Status: %v", err)
	}
	var a1Exposed uint64
	if rep.Ledger != nil {
		for _, row := range rep.Ledger.Rows {
			if row.NodeID == "A1" {
				a1Exposed = row.ExposedJobs
				if row.ControlSamples+row.TreatmentSamples != a1Exposed {
					t.Fatalf("A1 control+treatment=%d != exposed=%d", row.ControlSamples+row.TreatmentSamples, a1Exposed)
				}
			}
		}
	}
	if a1Exposed == 0 {
		t.Fatalf("expected A1 ExposedJobs > 0 after product feed catch-up, got 0")
	}

	// Verify Watch loop with WakeCh and clean cancellation.
	wakeCh := make(chan struct{}, 1)
	watchCtx, cancel := context.WithCancel(t.Context())
	var polled atomicInt
	errCh := make(chan error, 1)
	go func() {
		errCh <- consumer2.Watch(watchCtx, WatchOptions{
			WakeCh: wakeCh,
			OnPoll: func(pr PollResult) error {
				polled.Add(pr.ImportedCount)
				return nil
			},
		})
	}()
	srv.mu.Lock()
	srv.events = append(srv.events, CompletionEvent{
		EventID:             "ev-266",
		JobID:               "job-266",
		Seq:                 266,
		SourceKind:          SourceKindProduct,
		TerminalStatus:      "completed",
		TerminalGen:         1,
		HasExposure:         true,
		PrimaryExperimentID: expID,
		PrimaryArm:          "treatment",
		QualityScore:        0.95,
		FirstPassAccepted:   true,
		PlanningEvent:       &boolTrue,
	})
	srv.mu.Unlock()
	wakeCh <- struct{}{}

	deadline := time.Now().Add(3 * time.Second)
	for polled.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if watchErr := <-errCh; !errors.Is(watchErr, context.Canceled) {
		t.Fatalf("Watch exit err = %v, want context.Canceled", watchErr)
	}
	if polled.Load() != 1 {
		t.Fatalf("Watch imported %d events after wake, want 1", polled.Load())
	}
}

type atomicInt struct {
	mu sync.Mutex
	v  int
}

func (a *atomicInt) Add(n int) {
	a.mu.Lock()
	a.v += n
	a.mu.Unlock()
}

func (a *atomicInt) Load() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.v
}

func TestRolloutCoordinatorFiveStageLifecycleAndAmbiguousRetry(t *testing.T) {
	srv := newMockNectereServer(t)
	srv.failFirstPostAfterPut = true // First POST persists on Nectere then returns 504!

	client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
		Client:   client,
		StateDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}

	req := LaunchRequest{
		Campaign:          "ada07-prod",
		NodeID:            "A1",
		FlagKey:           "ada.a1.endpoint_v2",
		HypothesisVersion: 1,
		CandidateDigest:   "sha256:cand-a1-111",
		BaselineDigest:    "sha256:base-000",
		RollbackRef:       "pin:base-000",
		Creator:           "tatrix-supervisor",
		PolicyRev:         "rev-4",
		ControlDefaultOff: true,
		SmokeTested:       true,
		MaxTrials:         200,
		MaxCostUSD:        25.0,
		MaxDurationSec:    86400,
	}

	// Pre-launch safety checks fail closed if flag isn't default-off or smoke-tested.
	badReq := req
	badReq.SmokeTested = false
	if _, err := coord.LaunchExperiment(t.Context(), badReq); err == nil {
		t.Fatal("expected LaunchExperiment to reject untested candidate")
	}

	// First attempt hits simulated 504 AFTER Nectere persisted the experiment.
	if _, err := coord.LaunchExperiment(t.Context(), req); err == nil {
		t.Fatal("expected first launch attempt to return simulated 504 error")
	}

	// Retry MUST reconcile existing experiment via GET and NEVER send a second POST!
	launched, err := coord.LaunchExperiment(t.Context(), req)
	if err != nil {
		t.Fatalf("retry LaunchExperiment failed: %v", err)
	}
	if launched.Created || !launched.Reconciled {
		t.Fatalf("retry result Created=%v Reconciled=%v, want false/true", launched.Created, launched.Reconciled)
	}
	if srv.postCount != 1 {
		t.Fatalf("POST /api/telemetry/experiments count = %d, want 1 (no duplicate experiment launched)", srv.postCount)
	}

	expID := launched.Record.ExperimentID
	stages := launched.Record.VerifiedLifecycleStages()
	if !stages[StageRegistration] || stages[StageTrafficRamp] || stages[StageBakeGraduation] || stages[StageCodeFold] || stages[StageFlagCleanup] {
		t.Fatalf("after launch, stages = %+v, want ONLY registration confirmed", stages)
	}

	// Out-of-order code_fold MUST fail before graduation.
	if _, err := coord.ConfirmCodeFold(t.Context(), expID, "abc1234", "v0.3.0", "tatrix"); !errors.Is(err, ErrStagePrerequisiteMissing) {
		t.Fatalf("ConfirmCodeFold before graduation err = %v, want ErrStagePrerequisiteMissing", err)
	}

	// Ramp 10 -> 25 -> 50 -> 75 -> 100 with open_gaps=1 first (must NOT confirm ramp while gaps open!).
	srv.mu.Lock()
	srv.experiments[expID].TreatmentPct = 100
	srv.experiments[expID].State = StateBaking
	srv.openGaps[expID] = 1
	srv.mu.Unlock()
	recGaps, err := coord.ReconcileExperiment(t.Context(), expID, false)
	if err != nil {
		t.Fatalf("ReconcileExperiment with open gaps: %v", err)
	}
	if recGaps.Record.VerifiedLifecycleStages()[StageTrafficRamp] {
		t.Fatal("traffic_ramp must not confirm while open_gaps > 0")
	}

	// Clear gaps and observe 100% baking -> traffic_ramp confirmed, bake_graduation still baking!
	srv.mu.Lock()
	srv.openGaps[expID] = 0
	srv.transitions[expID] = []ExperimentTransition{
		{ExperimentID: expID, Action: "ramp_up", FromPct: 10, ToPct: 25},
		{ExperimentID: expID, Action: "ramp_up", FromPct: 25, ToPct: 50},
		{ExperimentID: expID, Action: "ramp_up", FromPct: 50, ToPct: 75},
		{ExperimentID: expID, Action: "ramp_up", FromPct: 75, ToPct: 100},
	}
	srv.mu.Unlock()
	recBake, err := coord.ReconcileExperiment(t.Context(), expID, false)
	if err != nil {
		t.Fatalf("ReconcileExperiment baking: %v", err)
	}
	stages = recBake.Record.VerifiedLifecycleStages()
	if !stages[StageRegistration] || !stages[StageTrafficRamp] || stages[StageBakeGraduation] || stages[StageCodeFold] || stages[StageFlagCleanup] {
		t.Fatalf("during bake, stages = %+v, want registration+traffic_ramp only", stages)
	}
	if wantPcts := []int{25, 50, 75, 100}; !slices.Equal(recBake.Record.Receipts[StageTrafficRamp].ObservedPcts, wantPcts) {
		t.Fatalf("ObservedPcts = %v, want %v", recBake.Record.Receipts[StageTrafficRamp].ObservedPcts, wantPcts)
	}

	// Scoped evaluation triggers automatic graduation (require_approval_for_graduate=false).
	srv.mu.Lock()
	srv.evaluations[expID] = &ExperimentEvaluation{
		ExperimentID: expID,
		FlagKey:      req.FlagKey,
		Action:       "graduate",
		FromState:    StateBaking,
		ToState:      StateGraduated,
		FromPct:      100,
		ToPct:        100,
		Reason:       "bake_complete_msprt_win",
	}
	srv.mu.Unlock()
	recGrad, err := coord.ReconcileExperiment(t.Context(), expID, true)
	if err != nil {
		t.Fatalf("ReconcileExperiment graduate: %v", err)
	}
	if !recGrad.Evaluated {
		t.Fatal("expected Evaluated=true")
	}
	stages = recGrad.Record.VerifiedLifecycleStages()
	if !stages[StageRegistration] || !stages[StageTrafficRamp] || !stages[StageBakeGraduation] || stages[StageCodeFold] || stages[StageFlagCleanup] {
		t.Fatalf("after graduation, stages = %+v, want first 3 stages only", stages)
	}

	// Out-of-order flag_cleanup MUST fail before code_fold.
	if _, err := coord.ConfirmFlagCleanup(t.Context(), expID, "cl/cleanup-1", "tatrix"); !errors.Is(err, ErrStagePrerequisiteMissing) {
		t.Fatalf("ConfirmFlagCleanup before code_fold err = %v, want ErrStagePrerequisiteMissing", err)
	}

	// Confirm code_fold (bumps runtime epoch + records receipt).
	recFold, err := coord.ConfirmCodeFold(t.Context(), expID, "deadbeef1234", "v0.3.1", "tatrix")
	if err != nil {
		t.Fatalf("ConfirmCodeFold: %v", err)
	}
	if recFold.RuntimeEpoch != 2 || srv.bumpCount != 1 {
		t.Fatalf("after code_fold RuntimeEpoch=%d bumpCount=%d, want 2/1", recFold.RuntimeEpoch, srv.bumpCount)
	}
	stages = recFold.VerifiedLifecycleStages()
	if !stages[StageCodeFold] || stages[StageFlagCleanup] {
		t.Fatalf("after code_fold stages = %+v, want code_fold=true flag_cleanup=false", stages)
	}

	// Confirm flag_cleanup -> all 5 independent receipts verified!
	recClean, err := coord.ConfirmFlagCleanup(t.Context(), expID, "cl/retire-a1-flag", "tatrix")
	if err != nil {
		t.Fatalf("ConfirmFlagCleanup: %v", err)
	}
	stages = recClean.VerifiedLifecycleStages()
	for _, st := range FiveStages {
		if !stages[st] {
			t.Fatalf("expected stage %q confirmed after full lifecycle, got %+v", st, stages)
		}
	}
}

func TestRolloutConfigVerificationFailsClosed(t *testing.T) {
	srv := newMockNectereServer(t)
	srv.forceApprovalTrue = true // Violates require_approval_for_graduate=false!

	client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
		Client:   client,
		StateDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}

	req := LaunchRequest{
		Campaign:          "ada07-prod",
		NodeID:            "B1",
		FlagKey:           "ada.b1.flag",
		HypothesisVersion: 1,
		CandidateDigest:   "sha256:cand-b1",
		BaselineDigest:    "sha256:base-000",
		RollbackRef:       "pin:base-000",
		Creator:           "tatrix-supervisor",
		PolicyRev:         "rev-4",
		ControlDefaultOff: true,
		SmokeTested:       true,
	}
	if _, err := coord.LaunchExperiment(t.Context(), req); !errors.Is(err, ErrConfigVerificationFailed) {
		t.Fatalf("LaunchExperiment with require_approval=true err = %v, want ErrConfigVerificationFailed", err)
	}
	// Verify zero traffic was ever activated (staged at 0% paused, never promoted) and NO registration receipt persisted.
	if srv.pctCalls != 0 || srv.stateCalls != 0 {
		t.Fatalf("expected ZERO activation calls on staged config failure, got pctCalls=%d stateCalls=%d", srv.pctCalls, srv.stateCalls)
	}
	expID := ExperimentKey(req.Campaign, req.NodeID, req.HypothesisVersion, req.CandidateDigest, req.BaselineDigest)
	if got := srv.experiments[expID]; got == nil || got.State != StatePaused || got.TreatmentPct != 0 {
		t.Fatalf("expected experiment to stay paused at 0%%, got %+v", got)
	}
	ledger, err := coord.Ledger().Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(ledger.Records) != 0 {
		t.Fatalf("expected 0 ledger records after config verification failure, got %d", len(ledger.Records))
	}
}

func TestRolloutRollbackAndSupersessionSelectiveInvalidation(t *testing.T) {
	srv := newMockNectereServer(t)
	stateDir := t.TempDir()

	// Build a real Tatrix DAG with two independent branches:
	// Branch A: F1 -> A1 -> A2
	// Branch B: F1 -> B1 -> B2
	// Rolling back A1 must invalidate ONLY A2, leaving independent wins B1 & B2 intact!
	makeNode := func(id string, after []string, group string) coretatrix.Node {
		return coretatrix.Node{
			ID:                     id,
			After:                  after,
			Title:                  id,
			Hypothesis:             "Hypothesis for " + id,
			Comparator:             "control",
			PrimaryMetric:          "quality_score",
			ExposureWindow:         "24h",
			StoppingRule:           "msprt_alpha_0.05",
			ExpectedCostMillicents: 100,
			RollbackPath:           "pin:base",
			OverlapGroup:           group,
		}
	}
	g := coretatrix.Graph{
		Campaign: "selective-rb",
		Nodes: []coretatrix.Node{
			makeNode("F1", nil, "base"),
			makeNode("A1", []string{"F1"}, "track-a"),
			makeNode("A2", []string{"A1"}, "track-a"),
			makeNode("B1", []string{"F1"}, "track-b"),
			makeNode("B2", []string{"B1"}, "track-b"),
		},
	}
	trial := func(_ context.Context, req coretatrix.Request) (coretatrix.Result, error) {
		return coretatrix.Result{
			Decision:     "advance",
			Candidate:    req.ID + "-cand",
			Evidence:     "sha256:ev-" + req.ID,
			Reason:       "offline_win",
			InterfaceOK:  true,
			WinTier:      1,
			OverlapGroup: "track-" + strings.ToLower(req.ID[:1]),
		}, nil
	}
	rep, err := coretatrix.RunWithOptions(t.Context(), stateDir, g, "eval-pin-rb", trial, coretatrix.RunOptions{
		AutoAdoptWins: true,
	})
	if err != nil {
		t.Fatalf("tatrix.RunWithOptions: %v", err)
	}
	var a1Pin string
	for _, e := range rep.Entries {
		if e.ID == "A1" {
			a1Pin = e.CandidatePin
		}
	}
	if a1Pin == "" {
		t.Fatal("expected A1 to receive a CAS CandidatePin")
	}

	client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
		Client:   client,
		StateDir: stateDir,
	})
	if err != nil {
		t.Fatal(err)
	}

	reqV1 := LaunchRequest{
		Campaign:          "selective-rb",
		NodeID:            "A1",
		FlagKey:           "ada.a1.feature",
		HypothesisVersion: 1,
		CandidateDigest:   "sha256:a1-v1",
		BaselineDigest:    "sha256:base",
		CandidatePin:      a1Pin,
		RollbackRef:       "pin:base",
		Creator:           "tatrix-supervisor",
		PolicyRev:         "rev-1",
		ControlDefaultOff: true,
		SmokeTested:       true,
	}
	launchedV1, err := coord.LaunchExperiment(t.Context(), reqV1)
	if err != nil {
		t.Fatalf("LaunchExperiment v1: %v", err)
	}

	// Supersede v1 with v2: rolls back v1 on Nectere + Tatrix CAS (marking ONLY A2 stale!) and launches v2 at 10%.
	reqV2 := reqV1
	reqV2.HypothesisVersion = 2
	reqV2.CandidateDigest = "sha256:a1-v2"
	reqV2.CandidatePin = ""
	sup, err := coord.SupersedeExperiment(t.Context(), launchedV1.Record.ExperimentID, reqV2, "p95_tail_regression")
	if err != nil {
		t.Fatalf("SupersedeExperiment: %v", err)
	}
	if !sup.Rollback.NectereRolledBack || !sup.Rollback.TatrixRolledBack {
		t.Fatalf("expected both Nectere and Tatrix rollback, got %+v", sup.Rollback)
	}
	if !slices.Equal(sup.Rollback.InvalidatedChildren, []string{"A2"}) {
		t.Fatalf("InvalidatedChildren = %v, want [A2] only (B1/B2 independent wins must remain intact)", sup.Rollback.InvalidatedChildren)
	}
	if sup.Rollback.Record.SupersededBy != sup.Launch.Record.ExperimentID {
		t.Fatalf("SupersededBy = %q, want %q", sup.Rollback.Record.SupersededBy, sup.Launch.Record.ExperimentID)
	}
	if !sup.Launch.Created || sup.Launch.Record.CurrentPct != 10 {
		t.Fatalf("replacement launch = %+v, want Created=true at 10%%", sup.Launch)
	}

	// Attempting to relaunch the already rolled-back v1 key MUST fail closed.
	if _, err := coord.LaunchExperiment(t.Context(), reqV1); !errors.Is(err, ErrExperimentTerminated) {
		t.Fatalf("relaunching rolled-back key err = %v, want ErrExperimentTerminated", err)
	}

	// Verify B1 and B2 remained non-stale in Tatrix durable state.
	afterStatus, err := coretatrix.Status(t.Context(), stateDir, "", false)
	if err != nil {
		t.Fatalf("tatrix.Status: %v", err)
	}
	for _, e := range afterStatus.Entries {
		if (e.ID == "B1" || e.ID == "B2") && e.StaleReason != "" {
			t.Fatalf("independent sibling %s unexpectedly invalidated: %s", e.ID, e.StaleReason)
		}
	}

	// Verify bounded no-win expiry records inconclusive without marking harm.
	v2ID := sup.Launch.Record.ExperimentID
	srv.mu.Lock()
	srv.experiments[v2ID].TreatmentPct = 0
	srv.experiments[v2ID].State = StateRolledBack
	srv.policies[v2ID].OutcomeClassification = OutcomeInconclusive
	srv.policies[v2ID].ExpiryReason = "max_trials_reached_without_win"
	srv.mu.Unlock()
	incRes, err := coord.ReconcileExperiment(t.Context(), v2ID, false)
	if err != nil {
		t.Fatalf("ReconcileExperiment inconclusive: %v", err)
	}
	if incRes.TriggeredRollback {
		t.Fatal("inconclusive expiry must NOT trigger harm rollback")
	}
	if incRes.Record.Receipts[StageInconclusive].Status != "returned_to_control" {
		t.Fatalf("expected inconclusive returned_to_control receipt, got %+v", incRes.Record.Receipts[StageInconclusive])
	}
}

func TestReconcileNectereInitiatedKillTriggersSelectiveRollback(t *testing.T) {
	srv := newMockNectereServer(t)
	stateDir := t.TempDir()

	makeNode := func(id string, after []string, group string) coretatrix.Node {
		return coretatrix.Node{
			ID:                     id,
			After:                  after,
			Title:                  id,
			Hypothesis:             "Hypothesis for " + id,
			Comparator:             "control",
			PrimaryMetric:          "quality_score",
			ExposureWindow:         "24h",
			StoppingRule:           "msprt_alpha_0.05",
			ExpectedCostMillicents: 100,
			RollbackPath:           "pin:base",
			OverlapGroup:           group,
		}
	}
	g := coretatrix.Graph{
		Campaign: "kill-rb",
		Nodes: []coretatrix.Node{
			makeNode("F1", nil, "base"),
			makeNode("B1", []string{"F1"}, "track-b"),
			makeNode("B2", []string{"B1"}, "track-b"),
			makeNode("C1", []string{"F1"}, "track-c"),
		},
	}
	trial := func(_ context.Context, req coretatrix.Request) (coretatrix.Result, error) {
		return coretatrix.Result{
			Decision:     "advance",
			Candidate:    req.ID + "-cand",
			Evidence:     "sha256:ev-" + req.ID,
			Reason:       "offline_win",
			InterfaceOK:  true,
			WinTier:      1,
			OverlapGroup: "track-" + strings.ToLower(req.ID[:1]),
		}, nil
	}
	rep, err := coretatrix.RunWithOptions(t.Context(), stateDir, g, "eval-pin-kill", trial, coretatrix.RunOptions{
		AutoAdoptWins: true,
	})
	if err != nil {
		t.Fatalf("tatrix.RunWithOptions: %v", err)
	}
	var b1Pin string
	for _, e := range rep.Entries {
		if e.ID == "B1" {
			b1Pin = e.CandidatePin
		}
	}
	client, err := NewClient(ClientConfig{BaseURL: srv.URL(), Token: testAuthToken})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
		Client:   client,
		StateDir: stateDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	launched, err := coord.LaunchExperiment(t.Context(), LaunchRequest{
		Campaign:          "kill-rb",
		NodeID:            "B1",
		FlagKey:           "ada.b1.flag",
		HypothesisVersion: 1,
		CandidateDigest:   "sha256:b1-v1",
		BaselineDigest:    "sha256:base",
		CandidatePin:      b1Pin,
		RollbackRef:       "pin:base",
		Creator:           "tatrix-supervisor",
		PolicyRev:         "rev-2",
		ControlDefaultOff: true,
		SmokeTested:       true,
	})
	if err != nil {
		t.Fatalf("LaunchExperiment: %v", err)
	}
	expID := launched.Record.ExperimentID

	// FeedConsumer wired with coord.Ledger() automatically maps expID -> B1 without manual map.
	boolTrue := true
	srv.mu.Lock()
	srv.events = append(srv.events,
		CompletionEvent{
			EventID:             "ev-kill-1",
			JobID:               "job-kill-1",
			Seq:                 1,
			SourceKind:          SourceKindProduct,
			TerminalStatus:      "failed",
			TerminalGen:         1,
			HasExposure:         true,
			PrimaryExperimentID: expID,
			PrimaryArm:          "treatment",
			ErrorCount:          1,
			QualityScore:        0.1,
			PlanningEvent:       &boolTrue,
		},
		// Duplicate job/generation must never double-count in Tatrix StatsStore.
		CompletionEvent{
			EventID:             "ev-kill-1-dup",
			JobID:               "job-kill-1",
			Seq:                 2,
			SourceKind:          SourceKindProduct,
			TerminalStatus:      "failed",
			TerminalGen:         1,
			HasExposure:         true,
			PrimaryExperimentID: expID,
			PrimaryArm:          "treatment",
			ErrorCount:          1,
			QualityScore:        0.1,
			PlanningEvent:       &boolTrue,
		},
	)
	srv.mu.Unlock()

	consumer, err := NewFeedConsumer(FeedConsumerConfig{
		Client:   client,
		StateDir: stateDir,
		Ledger:   coord.Ledger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	pr, err := consumer.PollOnce(t.Context())
	if err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if pr.EndSeq != 2 {
		t.Fatalf("EndSeq = %d, want 2", pr.EndSeq)
	}
	stAfterFeed, err := coretatrix.Status(t.Context(), stateDir, "", false)
	if err != nil {
		t.Fatal(err)
	}
	var b1Samples uint64
	for _, row := range stAfterFeed.Ledger.Rows {
		if row.NodeID == "B1" {
			b1Samples = row.ExposedJobs
		}
	}
	if b1Samples != 1 {
		t.Fatalf("B1 ExposedJobs = %d, want 1 (ledger auto-mapped expID->B1 and deduplicated duplicate job/gen)", b1Samples)
	}

	// Simulate Nectere hard guardrail kill on B1.
	srv.mu.Lock()
	srv.experiments[expID].State = StateKilled
	srv.experiments[expID].TreatmentPct = 0
	srv.evaluations[expID] = &ExperimentEvaluation{
		ExperimentID: expID,
		FlagKey:      "ada.b1.flag",
		Action:       "kill",
		Reason:       "hard_error_spike_breach",
	}
	srv.mu.Unlock()

	allRes, err := coord.ReconcileAllActive(t.Context(), false)
	if err != nil {
		t.Fatalf("ReconcileAllActive: %v", err)
	}
	if len(allRes) != 1 || !allRes[0].TriggeredRollback {
		t.Fatalf("expected 1 triggered rollback from Nectere kill, got %+v", allRes)
	}
	if !slices.Equal(allRes[0].InvalidatedChildren, []string{"B2"}) {
		t.Fatalf("InvalidatedChildren = %v, want [B2] only (C1 untouched)", allRes[0].InvalidatedChildren)
	}

	// Second ReconcileExperiment must be idempotent (no duplicate rollback error).
	again, err := coord.ReconcileExperiment(t.Context(), expID, false)
	if err != nil {
		t.Fatalf("idempotent ReconcileExperiment after kill: %v", err)
	}
	if again.TriggeredRollback {
		t.Fatal("expected second reconcile after kill not to re-trigger rollback")
	}
}
