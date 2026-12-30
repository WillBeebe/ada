package adacli

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	tatrixadapter "github.com/WillBeebe/ada/adapters/tatrix"
	"github.com/WillBeebe/ada/tatrix"
)

const testSuperviseToken = "nectere-supervise-test-token"

type fakeNectereMock struct {
	t             *testing.T
	mu            sync.Mutex
	srv           *httptest.Server
	nowFn         func() time.Time
	currentEpoch  tatrixadapter.RuntimeEpoch
	experiments   map[string]*tatrixadapter.ExperimentSpec
	policies      map[string]*tatrixadapter.ManagementPolicy
	evaluations   map[string]*tatrixadapter.ExperimentEvaluation
	transitions   map[string][]tatrixadapter.ExperimentTransition
	completions   []tatrixadapter.CompletionEvent
	openGaps      int
	getCount      int
	postCount     int
	evalCount     int
	failGetAtCall int
	onGetExp      func(id string, spec *tatrixadapter.ExperimentSpec)
	callTrace     []string
}

func newFakeNectereMock(t *testing.T, nowFn func() time.Time) *fakeNectereMock {
	t.Helper()
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	m := &fakeNectereMock{
		t:            t,
		nowFn:        nowFn,
		currentEpoch: tatrixadapter.RuntimeEpoch{Epoch: 1},
		experiments:  map[string]*tatrixadapter.ExperimentSpec{},
		policies:     map[string]*tatrixadapter.ManagementPolicy{},
		evaluations:  map[string]*tatrixadapter.ExperimentEvaluation{},
		transitions:  map[string][]tatrixadapter.ExperimentTransition{},
	}
	m.srv = httptest.NewServer(http.HandlerFunc(m.handle))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *fakeNectereMock) URL() string { return m.srv.URL }

func (m *fakeNectereMock) handle(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("X-Sidecar-Token") != testSuperviseToken {
		http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	if r.Method == http.MethodGet {
		m.getCount++
		if m.failGetAtCall > 0 && m.getCount == m.failGetAtCall {
			m.callTrace = append(m.callTrace, "GET "+r.URL.Path+" [504]")
			http.Error(w, `{"error":"gateway timeout"}`, http.StatusGatewayTimeout)
			return
		}
	} else if r.Method == http.MethodPost {
		m.postCount++
	}
	m.callTrace = append(m.callTrace, r.Method+" "+r.URL.Path)

	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/api/telemetry/experiments":
		exps := make([]tatrixadapter.ExperimentSpec, 0, len(m.experiments))
		for _, e := range m.experiments {
			exps = append(exps, *e)
		}
		slices.SortFunc(exps, func(a, b tatrixadapter.ExperimentSpec) int {
			return strings.Compare(a.ID, b.ID)
		})
		pols := make(map[string]tatrixadapter.ManagementPolicy, len(m.policies))
		for k, v := range m.policies {
			pols[k] = *v
		}
		_ = json.NewEncoder(w).Encode(tatrixadapter.ListExperimentsResponse{
			Experiments:  exps,
			CurrentEpoch: m.currentEpoch,
			Policies:     pols,
		})

	case r.Method == http.MethodPost && r.URL.Path == "/api/telemetry/experiments":
		var req tatrixadapter.ExperimentUpsertRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, `{"error":"bad request"}`, http.StatusBadRequest)
			return
		}
		if _, exists := m.experiments[req.ExperimentID]; exists {
			http.Error(w, `{"error":"already exists"}`, http.StatusConflict)
			return
		}
		nowNs := m.nowFn().UTC().UnixNano()
		state := req.State
		if state == "" {
			state = tatrixadapter.StatePaused
		}
		var cfg tatrixadapter.ExperimentConfig
		if req.Config != nil {
			cfg = *req.Config
		}
		spec := &tatrixadapter.ExperimentSpec{
			ID:                 req.ExperimentID,
			FlagKey:            req.FlagKey,
			Layer:              req.Layer,
			LayerMode:          req.LayerMode,
			State:              state,
			Description:        req.Description,
			Owner:              req.Creator,
			PrimaryMetric:      req.PrimaryMetric,
			Config:             cfg,
			RuntimeEpoch:       m.currentEpoch.Epoch,
			CreatedAtNs:        nowNs,
			UpdatedAtNs:        nowNs,
			LastTransitionAtNs: nowNs,
			BucketEnd:          100,
			TreatmentPct:       req.TreatmentPct,
		}
		if req.BucketStart != nil {
			spec.BucketStart = *req.BucketStart
		}
		if req.BucketEnd != nil {
			spec.BucketEnd = *req.BucketEnd
		}
		pol := &tatrixadapter.ManagementPolicy{
			ExperimentID:        req.ExperimentID,
			ManagedBy:           req.ManagedBy,
			Creator:             req.Creator,
			PolicyRev:           req.PolicyRev,
			AllowedSourceKind:   req.AllowedSourceKind,
			MaxTrials:           req.MaxTrials,
			MaxCostUSD:          req.MaxCostUSD,
			MaxDurationSec:      req.MaxDurationSec,
			AutoGraduateEnabled: true,
			UpdatedAtNs:         nowNs,
		}
		m.experiments[req.ExperimentID] = spec
		m.policies[req.ExperimentID] = pol
		_ = json.NewEncoder(w).Encode(tatrixadapter.ExperimentUpsertResponse{
			Experiment: spec,
			Policy:     pol,
		})

	case r.Method == http.MethodGet && r.URL.Path == "/api/telemetry/experiments/completions":
		since := int64(0)
		if raw := r.URL.Query().Get("since_seq"); raw != "" {
			since, _ = strconv.ParseInt(raw, 10, 64)
		}
		var out []tatrixadapter.CompletionEvent
		var maxSeq, latestSeq int64
		for _, ev := range m.completions {
			if ev.Seq > latestSeq {
				latestSeq = ev.Seq
			}
			if ev.Seq > since {
				out = append(out, ev)
				if ev.Seq > maxSeq {
					maxSeq = ev.Seq
				}
			}
		}
		if maxSeq == 0 {
			maxSeq = since
		}
		_ = json.NewEncoder(w).Encode(tatrixadapter.CompletionFeedPage{
			Events:    out,
			SinceSeq:  since,
			NextSeq:   maxSeq,
			LatestSeq: latestSeq,
			OpenGaps:  m.openGaps,
		})

	case r.Method == http.MethodPost && r.URL.Path == "/api/telemetry/experiments/evaluate":
		m.evalCount++
		var req tatrixadapter.EvaluateRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, `{"error":"bad request"}`, http.StatusBadRequest)
			return
		}
		var ids []string
		if req.ExperimentID != "" {
			ids = []string{req.ExperimentID}
		} else {
			for id := range m.experiments {
				ids = append(ids, id)
			}
			slices.Sort(ids)
		}
		nowNs := m.nowFn().UTC().UnixNano()
		var items []tatrixadapter.EvaluateItem
		for _, id := range ids {
			ev, ok := m.evaluations[id]
			if !ok {
				continue
			}
			copyEv := *ev
			var specCopy *tatrixadapter.ExperimentSpec
			if spec, exists := m.experiments[id]; exists {
				if req.Apply {
					if copyEv.ToState != "" {
						spec.State = copyEv.ToState
					}
					spec.TreatmentPct = copyEv.ToPct
					spec.UpdatedAtNs = nowNs
					spec.LastTransitionAtNs = nowNs
					if spec.State == tatrixadapter.StateBaking && spec.BakeStartedAtNs == 0 {
						spec.BakeStartedAtNs = nowNs
					}
				}
				c := *spec
				specCopy = &c
			}
			if pol, exists := m.policies[id]; exists && req.Apply && copyEv.OutcomeClassification != "" {
				pol.OutcomeClassification = copyEv.OutcomeClassification
			}
			items = append(items, tatrixadapter.EvaluateItem{
				Evaluation: copyEv,
				Experiment: specCopy,
				Applied:    req.Apply,
			})
		}
		_ = json.NewEncoder(w).Encode(tatrixadapter.EvaluateResponse{
			DryRun:       !req.Apply,
			CurrentEpoch: m.currentEpoch,
			Results:      items,
		})

	case strings.HasPrefix(r.URL.Path, "/api/telemetry/experiments/"):
		rest := strings.TrimPrefix(r.URL.Path, "/api/telemetry/experiments/")
		id, action, hasAction := strings.Cut(rest, "/")
		spec, ok := m.experiments[id]
		if !ok {
			http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
			return
		}
		nowNs := m.nowFn().UTC().UnixNano()
		if !hasAction && r.Method == http.MethodGet {
			if m.onGetExp != nil {
				m.onGetExp(id, spec)
			}
			_ = json.NewEncoder(w).Encode(tatrixadapter.ExperimentStatusResponse{
				Experiment:   spec,
				Evaluation:   m.evaluations[id],
				Transitions:  slices.Clone(m.transitions[id]),
				CurrentEpoch: m.currentEpoch,
				Policy:       m.policies[id],
			})
			return
		}
		if hasAction && action == "pct" && r.Method == http.MethodPost {
			var req tatrixadapter.SetPctRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, `{"error":"bad request"}`, http.StatusBadRequest)
				return
			}
			if req.TreatmentPct != nil {
				spec.TreatmentPct = *req.TreatmentPct
			}
			if req.BucketStart != nil {
				spec.BucketStart = *req.BucketStart
			}
			if req.BucketEnd != nil {
				spec.BucketEnd = *req.BucketEnd
			}
			spec.UpdatedAtNs = nowNs
			spec.LastTransitionAtNs = nowNs
			_ = json.NewEncoder(w).Encode(tatrixadapter.ExperimentMutationResponse{Experiment: spec})
			return
		}
		if hasAction && action == "state" && r.Method == http.MethodPost {
			var req tatrixadapter.SetStateRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, `{"error":"bad request"}`, http.StatusBadRequest)
				return
			}
			spec.State = req.State
			if req.State == tatrixadapter.StateRolledBack || req.State == tatrixadapter.StateKilled {
				spec.TreatmentPct = 0
			}
			spec.UpdatedAtNs = nowNs
			spec.LastTransitionAtNs = nowNs
			_ = json.NewEncoder(w).Encode(tatrixadapter.ExperimentMutationResponse{Experiment: spec})
			return
		}
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)

	default:
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
	}
}

func makeSuperviseGraph(campaign string, nodes ...tatrix.Node) tatrix.Graph {
	pol := tatrix.DefaultStandingAuthorization("atlas-draft")
	pol.AllowOffline = false
	pol.AllowProduction = false
	return tatrix.Graph{
		Campaign: campaign,
		Policy:   &pol,
		Nodes:    nodes,
	}
}

func makeSuperviseNode(id string, after ...string) tatrix.Node {
	return tatrix.Node{
		ID:                     id,
		After:                  after,
		Title:                  "Title " + id,
		Hypothesis:             "Improve " + id,
		Comparator:             "control",
		PrimaryMetric:          "wtu_consumed_est",
		ExposureWindow:         "24h",
		StoppingRule:           "msprt_alpha_0.05",
		ExpectedCostMillicents: 100,
		RollbackPath:           "pin:control",
		SafetyLimits: []tatrix.SafetyLimit{
			{Metric: "error_rate", MaxErrorRate: 0.05, MaxTailLatencyMS: 500},
		},
		Target: tatrix.TargetProduction,
		Kind:   "experiment",
	}
}

func writeSeedDirAndZip(t *testing.T, graphs []tatrix.Graph) (dirPath, zipPath string) {
	t.Helper()
	dirPath = filepath.Join(t.TempDir(), "seed-dir")
	if err := os.MkdirAll(dirPath, 0o700); err != nil {
		t.Fatal(err)
	}
	zipPath = filepath.Join(t.TempDir(), "seed.zip")
	zf, err := os.Create(zipPath)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(zf)
	for _, g := range graphs {
		raw, err := json.MarshalIndent(g, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dirPath, g.Campaign+".json"), raw, 0o600); err != nil {
			t.Fatal(err)
		}
		w, err := zw.Create(g.Campaign + ".json")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(raw); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := zf.Close(); err != nil {
		t.Fatal(err)
	}
	return dirPath, zipPath
}

func buildFakeReplayBinaryForCLI(t *testing.T, name, goSrc string) (string, string) {
	t.Helper()
	srcDir := filepath.Join(t.TempDir(), name+"-src")
	if err := os.MkdirAll(srcDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "go.mod"), []byte("module fakereplaycli\n\ngo 1.26\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "main.go"), []byte(goSrc), 0o600); err != nil {
		t.Fatal(err)
	}
	outBin := filepath.Join(t.TempDir(), name)
	cmd := exec.Command("go", "build", "-o", outBin, ".")
	cmd.Dir = srcDir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build fake %s: %v\n%s", name, err, string(out))
	}
	raw, err := os.ReadFile(outBin)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	return outBin, hex.EncodeToString(sum[:])
}

func TestNectereInitZipAndDirZeroNetworkAndValidation(t *testing.T) {
	graphs := []tatrix.Graph{
		makeSuperviseGraph("atlas-verify-1", makeSuperviseNode("exp-free-flash-precheck")),
		makeSuperviseGraph("atlas-review-1", makeSuperviseNode("rework")),
		makeSuperviseGraph("atlas-tools-1", makeSuperviseNode("select")),
	}
	seedDir, seedZip := writeSeedDirAndZip(t, graphs)

	bindingsPath := filepath.Join(t.TempDir(), "bindings.json")
	bindingsPayload := map[string]tatrix.FlagBinding{
		"exp-free-flash-precheck": {
			NodeID:        "exp-free-flash-precheck",
			FlagKey:       "flash_precheck_witness",
			Layer:         "verify-layer",
			LayerMode:     "orthogonal",
			PrimaryMetric: "wtu_consumed_est",
			Runner:        tatrix.RunnerLiveFlag,
			Enabled:       true,
		},
	}
	bRaw, _ := json.Marshal(bindingsPayload)
	if err := os.WriteFile(bindingsPath, bRaw, 0o600); err != nil {
		t.Fatal(err)
	}

	// Reject disallowed source_kind fail-closed.
	for _, badKind := range []string{tatrixadapter.SourceKindTatrixSelf, tatrixadapter.SourceKindEval, tatrixadapter.SourceKindDoc} {
		var errBuf bytes.Buffer
		if err := runTatrixArgs(t.Context(), &errBuf, tatrixCLIOptions{}, []string{
			"nectere-init", "-state-dir", t.TempDir(), "-seed-atlas", seedDir, "-source-kind", badKind,
		}); err == nil {
			t.Fatalf("expected nectere-init to reject -source-kind=%q", badKind)
		}
	}

	// Verify both dir and zip init cleanly without -nectere-url (zero network calls).
	for name, seedPath := range map[string]string{"dir": seedDir, "zip": seedZip} {
		stateDir := filepath.Join(t.TempDir(), name)
		var out bytes.Buffer
		if err := runTatrixArgs(t.Context(), &out, tatrixCLIOptions{}, []string{
			"nectere-init",
			"-state-dir", stateDir,
			"-seed-atlas", seedPath,
			"-bindings", bindingsPath,
			"-spend-cap-usd", "75",
			"-max-live", "2",
			"-max-active-shards", "2",
		}); err != nil {
			t.Fatalf("nectere-init (%s): %v", name, err)
		}

		var initOut nectereInitSummary
		if err := json.Unmarshal(out.Bytes(), &initOut); err != nil {
			t.Fatalf("decode nectere-init (%s): %v", name, err)
		}
		if initOut.Operation != "nectere-init" || initOut.SourceKind != tatrixadapter.SourceKindCoding {
			t.Fatalf("unexpected init header (%s): %+v", name, initOut)
		}
		if len(initOut.PlannedShards) != 2 {
			t.Fatalf("planned_shards (%s) = %v, want 2 wave-1 shards", name, initOut.PlannedShards)
		}

		p, err := tatrix.LoadPortfolio(stateDir)
		if err != nil {
			t.Fatalf("LoadPortfolio (%s): %v", name, err)
		}
		if p.Limits.MaxActiveShards != 2 || p.Limits.MaxConcurrentLive != 2 || p.Limits.CampaignSpendCeilingMillicents != 7_500_000 {
			t.Fatalf("unexpected portfolio limits (%s): %+v", name, p.Limits)
		}

		// Planned wave-1 shard must preserve allow_production=false until apply.
		stateRaw, err := os.ReadFile(filepath.Join(p.Shards[0].StateDir, "tatrix_state.json"))
		if err != nil {
			t.Fatalf("read shard state (%s): %v", name, err)
		}
		var stateMeta struct {
			Policy tatrix.StandingAuthorization `json:"policy"`
		}
		if err := json.Unmarshal(stateRaw, &stateMeta); err != nil {
			t.Fatal(err)
		}
		if stateMeta.Policy.AllowProduction {
			t.Fatalf("expected allow_production=false after nectere-init (%s)", name)
		}

		// Verify initial atlas-live.json.
		snapRaw, err := os.ReadFile(filepath.Join(stateDir, "atlas-live.json"))
		if err != nil {
			t.Fatalf("read atlas-live.json (%s): %v", name, err)
		}
		var snap tatrix.AtlasLiveSnapshot
		if err := json.Unmarshal(snapRaw, &snap); err != nil {
			t.Fatalf("decode atlas-live.json (%s): %v", name, err)
		}
		if snap.SchemaVersion != tatrix.AtlasLiveSchemaVersion || snap.Mode != tatrix.AtlasModeDryRun || snap.Summary.ActiveShards != 2 {
			t.Fatalf("unexpected atlas-live.json (%s): %+v", name, snap)
		}
	}
}

func TestNectereTickDryRunZeroPostsSourceIsolationAndAdvisor(t *testing.T) {
	t0 := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	mock := newFakeNectereMock(t, func() time.Time { return t0 })
	mock.currentEpoch = tatrixadapter.RuntimeEpoch{Epoch: 7}
	mock.experiments["obs-manual-exp"] = &tatrixadapter.ExperimentSpec{
		ID:           "obs-manual-exp",
		FlagKey:      "obs_flag",
		Layer:        "obs-layer",
		LayerMode:    "orthogonal",
		State:        tatrixadapter.StateRunning,
		TreatmentPct: 5,
		CreatedAtNs:  t0.Add(-2 * time.Hour).UnixNano(),
		UpdatedAtNs:  t0.UnixNano(),
	}
	boolTrue := true
	mock.completions = []tatrixadapter.CompletionEvent{
		{
			EventID: "ev-coding", JobID: "j-coding", Seq: 1,
			SourceKind: tatrixadapter.SourceKindCoding, TerminalStatus: "completed", TerminalGen: 1,
			HasExposure: true, PrimaryExperimentID: "exp-unmapped", PrimaryArm: "treatment",
			PrimaryFlagKey: "flash_precheck_witness",
			QualityScore:   0.90, FirstPassAccepted: true, CostUSD: 0.04, DurationMs: 120, PlanningEvent: &boolTrue,
		},
		{
			EventID: "ev-self", JobID: "j-self", Seq: 2,
			SourceKind: tatrixadapter.SourceKindTatrixSelf, TerminalStatus: "completed", TerminalGen: 1,
			HasExposure: true, PrimaryFlagKey: "flash_precheck_witness", PrimaryArm: "treatment",
			ErrorCount: 1, QualityScore: 0.01, PlanningEvent: &boolTrue,
		},
		{
			EventID: "ev-prod", JobID: "j-prod", Seq: 3,
			SourceKind: tatrixadapter.SourceKindProduct, TerminalStatus: "completed", TerminalGen: 1,
			HasExposure: true, PrimaryFlagKey: "flash_precheck_witness", PrimaryArm: "control",
			QualityScore: 0.50, PlanningEvent: &boolTrue,
		},
		{
			EventID: "ev-eval", JobID: "j-eval", Seq: 4,
			SourceKind: tatrixadapter.SourceKindEval, TerminalStatus: "completed", TerminalGen: 1,
			HasExposure: true, PrimaryFlagKey: "flash_precheck_witness", PrimaryArm: "treatment",
			QualityScore: 0.50, PlanningEvent: &boolTrue,
		},
		{
			EventID: "ev-doc", JobID: "j-doc", Seq: 5,
			SourceKind: tatrixadapter.SourceKindDoc, TerminalStatus: "completed", TerminalGen: 1,
			HasExposure: true, PrimaryFlagKey: "flash_precheck_witness", PrimaryArm: "treatment",
			QualityScore: 0.50, PlanningEvent: &boolTrue,
		},
	}

	graphs := []tatrix.Graph{
		makeSuperviseGraph("atlas-verify-1", makeSuperviseNode("exp-free-flash-precheck")),
	}
	seedDir, _ := writeSeedDirAndZip(t, graphs)
	stateDir := filepath.Join(t.TempDir(), "state")

	var buf bytes.Buffer
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return t0 }}, []string{
		"nectere-init", "-state-dir", stateDir, "-seed-atlas", seedDir,
	}); err != nil {
		t.Fatalf("nectere-init: %v", err)
	}

	// Reject disallowed -source-kind on nectere-tick too.
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-source-kind", tatrixadapter.SourceKindTatrixSelf,
	}); err == nil {
		t.Fatal("expected nectere-tick to reject tatrix_self")
	}

	// Dry-run nectere-tick (-apply-rollouts=false default, -once=true default, -source-kind=coding default).
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return t0 }}, []string{
		"nectere-tick",
		"-state-dir", stateDir,
		"-nectere-url", mock.URL(),
		"-nectere-token", testSuperviseToken,
	}); err != nil {
		t.Fatalf("dry-run nectere-tick: %v", err)
	}

	// Assert single-line JSON summary and ZERO HTTP POST calls!
	rawLine := strings.TrimSuffix(buf.String(), "\n")
	if strings.Contains(rawLine, "\n") {
		t.Fatalf("expected single-line JSON summary, got multiple lines: %q", buf.String())
	}
	var tickOut nectereTickSummary
	if err := json.Unmarshal([]byte(rawLine), &tickOut); err != nil {
		t.Fatalf("decode dry-run tick summary: %v", err)
	}
	mock.mu.Lock()
	postCnt := mock.postCount
	evalCnt := mock.evalCount
	mock.mu.Unlock()
	if postCnt != 0 || evalCnt != 0 {
		t.Fatalf("dry-run nectere-tick sent mutations: postCount=%d evalCount=%d", postCnt, evalCnt)
	}
	if tickOut.RunMode != tatrix.AtlasModeDryRun || tickOut.ApplyRollouts || tickOut.SourceKind != tatrixadapter.SourceKindCoding || tickOut.SoakSec != 86400 {
		t.Fatalf("unexpected dry-run metadata: %+v", tickOut)
	}
	if tickOut.CurrentEpoch != 7 || len(tickOut.ObservationalExperiments) != 1 || tickOut.Launched != nil {
		t.Fatalf("unexpected dry-run observation/launch state: %+v", tickOut)
	}
	if len(tickOut.Shards) != 1 || tickOut.Shards[0].Poll.ImportedCount != 1 || tickOut.Shards[0].Poll.FilteredCount != 4 {
		t.Fatalf("unexpected feed source filtering: %+v", tickOut.Shards)
	}

	// Verify valid atlas-live.json written atomically.
	snapRaw, err := os.ReadFile(filepath.Join(stateDir, "atlas-live.json"))
	if err != nil {
		t.Fatal(err)
	}
	var snap tatrix.AtlasLiveSnapshot
	if err := json.Unmarshal(snapRaw, &snap); err != nil {
		t.Fatal(err)
	}
	if snap.SchemaVersion != tatrix.AtlasLiveSchemaVersion || snap.Mode != tatrix.AtlasModeDryRun || snap.CurrentEpoch != 7 {
		t.Fatalf("unexpected dry-run atlas-live.json: %+v", snap)
	}

	// Verify NectereEvolutionAdvisor triggers ActionRetire and safe rollback on hard error spike.
	mock.mu.Lock()
	mock.completions = append(mock.completions, tatrixadapter.CompletionEvent{
		EventID: "ev-err", JobID: "j-err", Seq: 6,
		SourceKind: tatrixadapter.SourceKindCoding, TerminalStatus: "failed", TerminalGen: 1,
		HasExposure: true, PrimaryFlagKey: "flash_precheck_witness", PrimaryArm: "treatment",
		ErrorCount: 1, QualityScore: 0.10, PlanningEvent: &boolTrue,
	})
	mock.mu.Unlock()
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return t0.Add(time.Minute) }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken,
	}); err != nil {
		t.Fatalf("advisor tick: %v", err)
	}
	p, err := tatrix.LoadPortfolio(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	st, err := tatrix.Status(t.Context(), p.Shards[0].StateDir, "", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Entries) != 1 || st.Entries[0].Status != "blocked" || st.Entries[0].NextAction != "quarantined" {
		t.Fatalf("expected NectereEvolutionAdvisor to quarantine hard-error node, got %+v", st.Entries)
	}
}

func TestNectereTickApplyLaunchRampSoakGateCadenceAndExclusiveLayer(t *testing.T) {
	t0 := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	now := t0
	mock := newFakeNectereMock(t, func() time.Time { return now })

	graphs := []tatrix.Graph{
		makeSuperviseGraph("atlas-verify-1", makeSuperviseNode("node-v1")),
		makeSuperviseGraph("atlas-review-1", makeSuperviseNode("node-r1"), makeSuperviseNode("node-r2")),
	}
	seedDir, _ := writeSeedDirAndZip(t, graphs)
	bindingsPath := filepath.Join(t.TempDir(), "bindings.json")
	bindingsPayload := map[string]tatrix.FlagBinding{
		"node-v1": {NodeID: "node-v1", FlagKey: "flag_v1", Layer: "layer-verify", LayerMode: "orthogonal", PrimaryMetric: "wtu", Runner: tatrix.RunnerLiveFlag, Enabled: true},
		"node-r1": {NodeID: "node-r1", FlagKey: "flag_r1", Layer: "layer-excl", LayerMode: "exclusive", PrimaryMetric: "wtu", Runner: tatrix.RunnerLiveFlag, Enabled: true},
		"node-r2": {NodeID: "node-r2", FlagKey: "flag_r2", Layer: "layer-excl", LayerMode: "exclusive", PrimaryMetric: "wtu", Runner: tatrix.RunnerLiveFlag, Enabled: true},
	}
	bRaw, _ := json.Marshal(bindingsPayload)
	if err := os.WriteFile(bindingsPath, bRaw, 0o600); err != nil {
		t.Fatal(err)
	}

	stateDir := filepath.Join(t.TempDir(), "state")
	var buf bytes.Buffer
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-init", "-state-dir", stateDir, "-seed-atlas", seedDir, "-bindings", bindingsPath, "-max-live", "3", "-max-active-shards", "2",
	}); err != nil {
		t.Fatalf("nectere-init: %v", err)
	}

	// Tick 1 at t0: -apply-rollouts launches node-v1 ONLY (paused 0% -> verify -> 10%), 10->25->50->100%, 86400s cooldown, 24h bake.
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("tick 1 launch: %v", err)
	}
	var t1 nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &t1); err != nil {
		t.Fatal(err)
	}
	if t1.RunMode != tatrix.AtlasModeAutonomous || t1.Launched == nil || t1.Launched.NodeID != "node-v1" || t1.Launched.TreatmentPct != 10 || t1.Launched.State != tatrixadapter.StateRunning {
		t.Fatalf("tick 1 launch mismatch: %+v", t1.Launched)
	}
	expV1 := t1.Launched.ExperimentID

	mock.mu.Lock()
	specV1 := *mock.experiments[expV1]
	polV1 := *mock.policies[expV1]
	trace1 := slices.Clone(mock.callTrace)
	mock.mu.Unlock()
	if !slices.Equal(specV1.Config.RampSteps, []int{10, 25, 50, 100}) || specV1.Config.CooldownSec != 86400 || specV1.Config.BakeHours != 24 || polV1.AllowedSourceKind != tatrixadapter.SourceKindCoding {
		t.Fatalf("stored config mismatch: spec=%+v pol=%+v", specV1.Config, polV1)
	}
	// Verify paused 0% -> GET verify -> /pct -> /state -> GET confirm order.
	expectedCreateIdx := slices.Index(trace1, "POST /api/telemetry/experiments")
	expectedPctIdx := slices.Index(trace1, "POST /api/telemetry/experiments/"+expV1+"/pct")
	expectedStateIdx := slices.Index(trace1, "POST /api/telemetry/experiments/"+expV1+"/state")
	if expectedCreateIdx < 0 || expectedPctIdx <= expectedCreateIdx || expectedStateIdx <= expectedPctIdx {
		t.Fatalf("unexpected launch sequence trace: %v", trace1)
	}

	// Queue evaluation 10 -> 25% on server.
	mock.mu.Lock()
	mock.evaluations[expV1] = &tatrixadapter.ExperimentEvaluation{
		ExperimentID: expV1, FlagKey: "flag_v1", Action: "ramp_up",
		FromState: tatrixadapter.StateRunning, ToState: tatrixadapter.StateRunning,
		FromPct: 10, ToPct: 25, Reason: "primary_win",
	}
	mock.mu.Unlock()

	// Tick 2 at 23h59m: BOTH 24h soak gate (60s left) AND 24h second-launch block MUST hold!
	now = t0.Add(23*time.Hour + 59*time.Minute)
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("tick 2 (23h59m): %v", err)
	}
	var t2 nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &t2); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	evalCnt := mock.evalCount
	mock.mu.Unlock()
	if evalCnt != 0 || t2.Launched != nil || t2.LaunchBlockedReason == "" {
		t.Fatalf("expected 23h59m soak hold + 24h launch block, got evalCnt=%d t2=%+v", evalCnt, t2)
	}
	if len(t2.Shards) == 0 || len(t2.Shards[0].Reconciles) == 0 || !t2.Shards[0].Reconciles[0].SoakDeferred || t2.Shards[0].Reconciles[0].SoakRemainingSec != 60 {
		t.Fatalf("expected SoakDeferred=true Remaining=60, got %+v", t2.Shards)
	}

	// Tick 3 at 24h01m: 10->25% eval executes AND node-r1 launches on exclusive layer!
	now = t0.Add(24*time.Hour + time.Minute)
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("tick 3 (24h01m): %v", err)
	}
	var t3 nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &t3); err != nil {
		t.Fatal(err)
	}
	if t3.Shards[0].Reconciles[0].Record.CurrentPct != 25 || !t3.Shards[0].Reconciles[0].Evaluated {
		t.Fatalf("expected node-v1 ramped to 25%%, got %+v", t3.Shards[0].Reconciles)
	}
	if t3.Launched == nil || t3.Launched.NodeID != "node-r1" {
		t.Fatalf("expected node-r1 launched after 24h01m, got %+v (blocked=%q)", t3.Launched, t3.LaunchBlockedReason)
	}

	// Verify 25->50->100% ramp steps + exclusive-layer lock preventing node-r2 launch even 25h later.
	for _, step := range []struct {
		from, to int
		state    string
	}{
		{25, 50, tatrixadapter.StateRunning},
		{50, 100, tatrixadapter.StateBaking},
	} {
		now = now.Add(25 * time.Hour)
		mock.mu.Lock()
		mock.evaluations[expV1] = &tatrixadapter.ExperimentEvaluation{
			ExperimentID: expV1, FlagKey: "flag_v1", Action: "ramp_up",
			FromState: tatrixadapter.StateRunning, ToState: step.state,
			FromPct: step.from, ToPct: step.to, Reason: "primary_win",
		}
		mock.mu.Unlock()
		buf.Reset()
		if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
			"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
		}); err != nil {
			t.Fatalf("ramp %d->%d: %v", step.from, step.to, err)
		}
		var tr nectereTickSummary
		if err := json.Unmarshal(buf.Bytes(), &tr); err != nil {
			t.Fatal(err)
		}
		if tr.Launched != nil || !strings.Contains(tr.LaunchBlockedReason, "exclusive layer") {
			t.Fatalf("expected node-r2 blocked by exclusive layer lock during ramp %d->%d, got launched=%+v reason=%q", step.from, step.to, tr.Launched, tr.LaunchBlockedReason)
		}
		if tr.Shards[0].Reconciles[0].Record.CurrentPct != step.to {
			t.Fatalf("expected node-v1 at %d%%, got %+v", step.to, tr.Shards[0].Reconciles[0].Record)
		}
	}

	// Settled 7d no-win advisor check on node-v1 does not panic or error.
	now = now.Add(7 * 24 * time.Hour)
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("settled advisor tick: %v", err)
	}
	var tSettled nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &tSettled); err != nil {
		t.Fatal(err)
	}
	if len(tSettled.Shards) == 0 || len(tSettled.Shards[0].AdvisorDecisions) == 0 {
		t.Fatalf("expected NectereEvolutionAdvisor decision recorded for settled/reconciled node, got %+v", tSettled.Shards)
	}
}

func TestNectereTickPostReconcileAdvisorRunsWhenFeedEmpty(t *testing.T) {
	t0 := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	now := t0
	mock := newFakeNectereMock(t, func() time.Time { return now })
	graphs := []tatrix.Graph{
		makeSuperviseGraph("atlas-verify-1", makeSuperviseNode("node-v1")),
	}
	seedDir, _ := writeSeedDirAndZip(t, graphs)
	bindingsPath := filepath.Join(t.TempDir(), "bindings.json")
	bRaw, _ := json.Marshal(map[string]tatrix.FlagBinding{
		"node-v1": {NodeID: "node-v1", FlagKey: "flag_v1", Layer: "layer-verify", LayerMode: "orthogonal", PrimaryMetric: "wtu", Runner: tatrix.RunnerLiveFlag, Enabled: true},
	})
	_ = os.WriteFile(bindingsPath, bRaw, 0o600)
	stateDir := filepath.Join(t.TempDir(), "state")

	var buf bytes.Buffer
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-init", "-state-dir", stateDir, "-seed-atlas", seedDir, "-bindings", bindingsPath,
	}); err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	now = t0.Add(time.Hour)
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken,
	}); err != nil {
		t.Fatal(err)
	}
	var out nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if len(out.Shards) != 1 || len(out.Shards[0].AdvisorDecisions) != 1 || out.Shards[0].AdvisorDecisions[0].AdvisorID == "" {
		t.Fatalf("expected post-reconcile NectereEvolutionAdvisor decision, got %+v", out.Shards)
	}
	if _, err := tatrix.LoadPortfolio(stateDir); err != nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("portfolio missing: %v", err)
	}

	// Verify continuous -once=false mode runs at least one tick and exits cleanly on context cancellation.
	loopCtx, cancelLoop := context.WithCancel(t.Context())
	defer cancelLoop()
	var loopBuf bytes.Buffer
	w := &cancelOnWriteWriter{buf: &loopBuf, cancel: cancelLoop}
	if err := runTatrixArgs(loopCtx, w, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-once=false", "-poll-interval", "5ms",
	}); err != nil {
		t.Fatalf("nectere-tick -once=false exited with error: %v", err)
	}
	if loopBuf.Len() == 0 {
		t.Fatal("expected -once=false to emit at least one tick summary before cancel")
	}
}

type cancelOnWriteWriter struct {
	buf    *bytes.Buffer
	cancel context.CancelFunc
}

func (w *cancelOnWriteWriter) Write(p []byte) (int, error) {
	n, err := w.buf.Write(p)
	w.cancel()
	return n, err
}

func TestNectereTickPendingIntentRecoveryFailClosedAndCadenceDedup(t *testing.T) {
	t0 := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	now := t0
	mock := newFakeNectereMock(t, func() time.Time { return now })

	graphs := []tatrix.Graph{
		makeSuperviseGraph("atlas-verify-1", makeSuperviseNode("node-a"), makeSuperviseNode("node-b"), makeSuperviseNode("node-c")),
	}
	seedDir, _ := writeSeedDirAndZip(t, graphs)
	bindingsPath := filepath.Join(t.TempDir(), "bindings.json")
	bRaw, _ := json.Marshal(map[string]tatrix.FlagBinding{
		"node-a": {NodeID: "node-a", FlagKey: "flag_a", Layer: "layer-a", LayerMode: "orthogonal", PrimaryMetric: "wtu", Runner: tatrix.RunnerLiveFlag, Enabled: true},
		"node-b": {NodeID: "node-b", FlagKey: "flag_b", Layer: "layer-b", LayerMode: "orthogonal", PrimaryMetric: "wtu", Runner: tatrix.RunnerLiveFlag, Enabled: true},
		"node-c": {NodeID: "node-c", FlagKey: "flag_c", Layer: "layer-c", LayerMode: "orthogonal", PrimaryMetric: "wtu", Runner: tatrix.RunnerLiveFlag, Enabled: true},
	})
	if err := os.WriteFile(bindingsPath, bRaw, 0o600); err != nil {
		t.Fatal(err)
	}

	stateDir := filepath.Join(t.TempDir(), "state")
	var buf bytes.Buffer
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-init", "-state-dir", stateDir, "-seed-atlas", seedDir, "-bindings", bindingsPath, "-max-live", "3",
	}); err != nil {
		t.Fatalf("nectere-init: %v", err)
	}

	// Inject 504 on staged verification readback GET during Tick 1 launch of node-a:
	// GET 1 = initial ListExperiments, GET 2 = completions feed, GET 3 = refresh ListExperiments,
	// GET 4 = pre-launch GetExperiment(404), POST /experiments (staged paused 0%), GET 5 = staged readback -> 504!
	mock.mu.Lock()
	mock.failGetAtCall = 5
	mock.mu.Unlock()

	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err == nil {
		t.Fatal("expected tick 1 to fail when staged verification readback returns 504")
	}

	// Verify staging stopped at paused 0% with PendingLaunchIntent persisted and 0 Records / 0 RecentLaunches.
	p, err := tatrix.LoadPortfolio(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.RecentLaunches) != 0 {
		t.Fatalf("expected 0 RecentLaunches after failed readback, got %+v", p.RecentLaunches)
	}
	ledgerStore, err := tatrixadapter.NewRolloutLedgerStore(p.Shards[0].StateDir)
	if err != nil {
		t.Fatal(err)
	}
	st1, err := ledgerStore.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(st1.PendingLaunches) != 1 || len(st1.Records) != 0 {
		t.Fatalf("expected 1 PendingLaunch and 0 Records, got pending=%d records=%d", len(st1.PendingLaunches), len(st1.Records))
	}
	var pendExpID string
	var pendIntent tatrixadapter.PendingLaunchIntent
	for k, v := range st1.PendingLaunches {
		pendExpID = k
		pendIntent = v
	}
	mock.mu.Lock()
	specPaused := *mock.experiments[pendExpID]
	mock.failGetAtCall = 0
	mock.mu.Unlock()
	if specPaused.State != tatrixadapter.StatePaused || specPaused.TreatmentPct != 0 {
		t.Fatalf("expected staged experiment paused 0%%, got state=%q pct=%d", specPaused.State, specPaused.TreatmentPct)
	}

	// Tick 2 at t0+1m: MUST recover node-a (NOT skip it or launch node-b), with ZERO duplicate POST /experiments.
	now = t0.Add(time.Minute)
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("tick 2 pending recovery: %v", err)
	}
	var t2 nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &t2); err != nil {
		t.Fatal(err)
	}
	if t2.Launched == nil || t2.Launched.NodeID != "node-a" || t2.Launched.ExperimentID != pendExpID || t2.Launched.TreatmentPct != 10 || t2.Launched.State != tatrixadapter.StateRunning {
		t.Fatalf("expected tick 2 to recover node-a (%s) to 10%% running, got %+v", pendExpID, t2.Launched)
	}
	createPosts := 0
	mock.mu.Lock()
	for _, entry := range mock.callTrace {
		if entry == "POST /api/telemetry/experiments" {
			createPosts++
		}
	}
	mock.mu.Unlock()
	if createPosts != 1 {
		t.Fatalf("expected exactly 1 POST /api/telemetry/experiments across interrupted stage + recovery, got %d", createPosts)
	}
	st2, err := ledgerStore.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(st2.PendingLaunches) != 0 || len(st2.Records) != 1 {
		t.Fatalf("expected 0 PendingLaunches and 1 Record after recovery, got pending=%d records=%d", len(st2.PendingLaunches), len(st2.Records))
	}

	// Cadence deduplication: simulate crash leaving matching PendingLaunchIntent alongside recorded launch.
	if err := ledgerStore.PutPendingLaunch(pendIntent); err != nil {
		t.Fatal(err)
	}
	now = t0.Add(2 * time.Minute)
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("tick 3 idempotent dedup recovery: %v", err)
	}
	pDedup, err := tatrix.LoadPortfolio(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(pDedup.RecentLaunches) != 1 || pDedup.LaunchesInLast24h(now) != 1 {
		t.Fatalf("expected deduplicated RecentLaunches=1 after repeated recovery, got %+v", pDedup.RecentLaunches)
	}

	// 24h02m after recovery: second eligible node (node-b) now launches cleanly.
	now = t0.Add(24*time.Hour + 2*time.Minute)
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("tick 4 second eligible node-b launch: %v", err)
	}
	var t4 nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &t4); err != nil {
		t.Fatal(err)
	}
	if t4.Launched == nil || t4.Launched.NodeID != "node-b" {
		t.Fatalf("expected second eligible node-b to launch after 24h, got %+v (blocked=%q)", t4.Launched, t4.LaunchBlockedReason)
	}

	// Fail closed on unresolved PendingLaunchIntent identity: MUST error, zero launch POSTs, and MUST NOT launch node-c.
	badIntent := pendIntent
	badIntent.ExperimentID = "exp-corrupt-unresolved"
	badIntent.NodeID = "unknown-ghost-node"
	if err := ledgerStore.PutPendingLaunch(badIntent); err != nil {
		t.Fatal(err)
	}
	countCreatePosts := func(trace []string) int {
		n := 0
		for _, entry := range trace {
			if entry == "POST /api/telemetry/experiments" {
				n++
			}
		}
		return n
	}
	mock.mu.Lock()
	createsBeforeBad := countCreatePosts(mock.callTrace)
	expsBeforeBad := len(mock.experiments)
	mock.mu.Unlock()
	now = now.Add(time.Minute)
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err == nil {
		t.Fatal("expected unresolved PendingLaunchIntent to fail closed")
	}
	mock.mu.Lock()
	createsAfterBad := countCreatePosts(mock.callTrace)
	expsAfterBad := len(mock.experiments)
	mock.mu.Unlock()
	if createsAfterBad != createsBeforeBad || expsAfterBad != expsBeforeBad {
		t.Fatalf("expected 0 launch POST/experiment mutations when pending intent unresolved, got createDelta=%d expDelta=%d", createsAfterBad-createsBeforeBad, expsAfterBad-expsBeforeBad)
	}

	// Clean isolated check: unresolved PendingLaunchIntent produces zero HTTP POSTs of any kind.
	isoState := filepath.Join(t.TempDir(), "isolated-bad-pending")
	if err := runTatrixArgs(t.Context(), &bytes.Buffer{}, tatrixCLIOptions{Now: func() time.Time { return t0 }}, []string{
		"nectere-init", "-state-dir", isoState, "-seed-atlas", seedDir, "-bindings", bindingsPath,
	}); err != nil {
		t.Fatal(err)
	}
	isoPortfolio, err := tatrix.LoadPortfolio(isoState)
	if err != nil {
		t.Fatal(err)
	}
	isoLedger, err := tatrixadapter.NewRolloutLedgerStore(isoPortfolio.Shards[0].StateDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := isoLedger.PutPendingLaunch(badIntent); err != nil {
		t.Fatal(err)
	}
	isoMock := newFakeNectereMock(t, func() time.Time { return t0 })
	if err := runTatrixArgs(t.Context(), &bytes.Buffer{}, tatrixCLIOptions{Now: func() time.Time { return t0 }}, []string{
		"nectere-tick", "-state-dir", isoState, "-nectere-url", isoMock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err == nil {
		t.Fatal("expected isolated unresolved PendingLaunchIntent to fail closed")
	}
	isoMock.mu.Lock()
	isoPosts := isoMock.postCount
	isoMock.mu.Unlock()
	if isoPosts != 0 {
		t.Fatalf("expected 0 POSTs on isolated unresolved pending intent, got %d", isoPosts)
	}
}

func TestNectereTickPausedPendingRetryAtCapSlotReleaseAndAlreadyActivated(t *testing.T) {
	t0 := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	now := t0
	mock := newFakeNectereMock(t, func() time.Time { return now })

	graphs := []tatrix.Graph{
		makeSuperviseGraph("atlas-verify-1", makeSuperviseNode("node-a"), makeSuperviseNode("node-b")),
	}
	seedDir, _ := writeSeedDirAndZip(t, graphs)
	bindingsPath := filepath.Join(t.TempDir(), "bindings.json")
	bRaw, _ := json.Marshal(map[string]tatrix.FlagBinding{
		"node-a": {NodeID: "node-a", FlagKey: "flag_a", Layer: "layer-a", LayerMode: "orthogonal", PrimaryMetric: "wtu", Runner: tatrix.RunnerLiveFlag, Enabled: true},
		"node-b": {NodeID: "node-b", FlagKey: "flag_b", Layer: "layer-b", LayerMode: "orthogonal", PrimaryMetric: "wtu", Runner: tatrix.RunnerLiveFlag, Enabled: true},
	})
	if err := os.WriteFile(bindingsPath, bRaw, 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Initialize with -max-live=1.
	stateDir := filepath.Join(t.TempDir(), "state")
	var buf bytes.Buffer
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-init", "-state-dir", stateDir, "-seed-atlas", seedDir, "-bindings", bindingsPath, "-max-live", "1",
	}); err != nil {
		t.Fatalf("nectere-init: %v", err)
	}

	// Inject 504 on staged verification readback GET -> node-a staged paused 0% with PendingLaunchIntent.
	mock.mu.Lock()
	mock.failGetAtCall = 5
	mock.mu.Unlock()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err == nil {
		t.Fatal("expected staged readback timeout failure")
	}
	p, err := tatrix.LoadPortfolio(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	ledgerStore, err := tatrixadapter.NewRolloutLedgerStore(p.Shards[0].StateDir)
	if err != nil {
		t.Fatal(err)
	}
	stPend, err := ledgerStore.Load()
	if err != nil || len(stPend.PendingLaunches) != 1 {
		t.Fatalf("expected 1 PendingLaunch after interrupted staging, got %d (err=%v)", len(stPend.PendingLaunches), err)
	}
	var expAID string
	var savedPendIntent tatrixadapter.PendingLaunchIntent
	for k, v := range stPend.PendingLaunches {
		expAID = k
		savedPendIntent = v
	}

	// Another live experiment occupies max-live=1 on a different layer -> paused 0% retry MUST block & NOT fall through to node-b.
	mock.mu.Lock()
	mock.failGetAtCall = 0
	mock.experiments["exp-other-running"] = &tatrixadapter.ExperimentSpec{
		ID: "exp-other-running", FlagKey: "flag_other", Layer: "layer-other", LayerMode: "orthogonal",
		State: tatrixadapter.StateRunning, TreatmentPct: 25, CreatedAtNs: t0.Add(-30 * time.Minute).UnixNano(),
	}
	mock.policies["exp-other-running"] = &tatrixadapter.ManagementPolicy{
		ExperimentID: "exp-other-running", ManagedBy: tatrixadapter.ManagedByTatrix, Creator: "tatrix-supervisor", PolicyRev: "rev-1",
	}
	postsBeforeCap := mock.postCount
	mock.mu.Unlock()

	now = t0.Add(time.Minute)
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("paused retry at cap should block cleanly, got err=%v", err)
	}
	var capOut nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &capOut); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	postsAfterCap := mock.postCount
	expASpecCap := *mock.experiments[expAID]
	_, hasNodeB := mock.experiments["exp-node-b"]
	totalExpsCap := len(mock.experiments)
	mock.mu.Unlock()
	if capOut.Launched != nil || !strings.Contains(capOut.LaunchBlockedReason, "blocked:") {
		t.Fatalf("expected paused retry blocked at cap, got %+v", capOut)
	}
	if postsAfterCap != postsBeforeCap || expASpecCap.State != tatrixadapter.StatePaused || expASpecCap.TreatmentPct != 0 || hasNodeB || totalExpsCap != 2 {
		t.Fatalf("expected 0 POSTs, paused 0%% preserved, and no fall-through to node-b; postsDelta=%d spec=%+v totalExps=%d", postsAfterCap-postsBeforeCap, expASpecCap, totalExpsCap)
	}

	// 2. Also verify 24h cadence held by ANOTHER launch blocks paused 0% retry even when capacity opens (max-live=2).
	p.Limits.MaxConcurrentLive = 2
	p.RecentLaunches = []tatrix.LaunchRecord{{
		Timestamp: t0.Add(-1 * time.Hour), Campaign: p.Shards[0].Campaign, NodeID: "other-node", ExperimentID: "exp-other-running",
	}}
	if err := tatrix.SavePortfolio(stateDir, p); err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("paused retry at 24h cadence block: %v", err)
	}
	var cadenceOut nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &cadenceOut); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	postsAfterCadence := mock.postCount
	mock.mu.Unlock()
	if cadenceOut.Launched != nil || !strings.Contains(cadenceOut.LaunchBlockedReason, "blocked:") || postsAfterCadence != postsBeforeCap {
		t.Fatalf("expected paused retry blocked by another launch's 24h cadence, got %+v (postsDelta=%d)", cadenceOut, postsAfterCadence-postsBeforeCap)
	}

	// 3. Slot release (exp-other graduates, max-live restored to 1, past 24h window) -> paused retry activates node-a cleanly!
	p.Limits.MaxConcurrentLive = 1
	if err := tatrix.SavePortfolio(stateDir, p); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	mock.experiments["exp-other-running"].State = tatrixadapter.StateGraduated
	mock.mu.Unlock()
	now = t0.Add(24 * time.Hour)
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("paused retry after slot release: %v", err)
	}
	var releaseOut nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &releaseOut); err != nil {
		t.Fatal(err)
	}
	if releaseOut.Launched == nil || releaseOut.Launched.NodeID != "node-a" || releaseOut.Launched.ExperimentID != expAID || releaseOut.Launched.TreatmentPct != 10 || releaseOut.Launched.State != tatrixadapter.StateRunning {
		t.Fatalf("expected paused retry to activate node-a after slot release, got %+v (blocked=%q)", releaseOut.Launched, releaseOut.LaunchBlockedReason)
	}
	stAfterRelease, err := ledgerStore.Load()
	if err != nil || len(stAfterRelease.PendingLaunches) != 0 || len(stAfterRelease.Records) != 1 {
		t.Fatalf("expected 0 pending & 1 confirmed record after release, got pending=%d records=%d (err=%v)", len(stAfterRelease.PendingLaunches), len(stAfterRelease.Records), err)
	}

	// 4. Already-activated intent (StateRunning 10% on Nectere after crash before CommitLaunch/ClearPendingLaunch)
	// completes read-only registration (0 Records -> 1 Record) EVEN AT FULL CAPACITY (max-live=1, activeLive=1) with ZERO POSTs!
	if err := ledgerStore.PutPendingLaunch(savedPendIntent); err != nil {
		t.Fatal(err)
	}
	ledgerFile := filepath.Join(p.Shards[0].StateDir, "nectere_rollout_ledger.json")
	rawCrashLedger, err := json.Marshal(tatrixadapter.RolloutLedger{
		Version:         stAfterRelease.Version,
		Records:         map[string]tatrixadapter.ManagedRolloutRecord{},
		PendingLaunches: map[string]tatrixadapter.PendingLaunchIntent{expAID: savedPendIntent},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ledgerFile, rawCrashLedger, 0o600); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	postsBeforeReadOnly := mock.postCount
	mock.mu.Unlock()
	now = now.Add(time.Minute)
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("read-only registration of already-activated intent at full cap failed: %v", err)
	}
	var regOut nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &regOut); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	postsAfterReadOnly := mock.postCount
	mock.mu.Unlock()
	if regOut.Launched == nil || regOut.Launched.ExperimentID != expAID || postsAfterReadOnly != postsBeforeReadOnly {
		t.Fatalf("expected read-only registration of already-activated %s with 0 POSTs, got launched=%+v postDelta=%d", expAID, regOut.Launched, postsAfterReadOnly-postsBeforeReadOnly)
	}
	stFinal, err := ledgerStore.Load()
	if err != nil || len(stFinal.PendingLaunches) != 0 || len(stFinal.Records) != 1 {
		t.Fatalf("expected 0 pending & 1 committed record after read-only registration, got pending=%d records=%d (err=%v)", len(stFinal.PendingLaunches), len(stFinal.Records), err)
	}
	pFinal, err := tatrix.LoadPortfolio(stateDir)
	if err != nil || pFinal.LaunchesInLast24h(now) != 1 {
		t.Fatalf("expected deduplicated LaunchesInLast24h=1, got %v (err=%v)", pFinal.RecentLaunches, err)
	}
}

func TestNectereTickRunningZeroAndUnactivatedStatesGatedOnCadenceAndCap(t *testing.T) {
	t0 := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	now := t0
	mock := newFakeNectereMock(t, func() time.Time { return now })

	graphs := []tatrix.Graph{
		makeSuperviseGraph("atlas-verify-1", makeSuperviseNode("node-a"), makeSuperviseNode("node-b")),
	}
	seedDir, _ := writeSeedDirAndZip(t, graphs)
	bindingsPath := filepath.Join(t.TempDir(), "bindings.json")
	bRaw, _ := json.Marshal(map[string]tatrix.FlagBinding{
		"node-a": {NodeID: "node-a", FlagKey: "flag_a", Layer: "layer-a", LayerMode: "orthogonal", PrimaryMetric: "wtu", Runner: tatrix.RunnerLiveFlag, Enabled: true},
		"node-b": {NodeID: "node-b", FlagKey: "flag_b", Layer: "layer-b", LayerMode: "orthogonal", PrimaryMetric: "wtu", Runner: tatrix.RunnerLiveFlag, Enabled: true},
	})
	if err := os.WriteFile(bindingsPath, bRaw, 0o600); err != nil {
		t.Fatal(err)
	}

	stateDir := filepath.Join(t.TempDir(), "state")
	var buf bytes.Buffer
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-init", "-state-dir", stateDir, "-seed-atlas", seedDir, "-bindings", bindingsPath, "-max-live", "2",
	}); err != nil {
		t.Fatalf("nectere-init: %v", err)
	}

	// Stage node-a via interrupted readback, then set Nectere state to running 0% with NO prior activation.
	mock.mu.Lock()
	mock.failGetAtCall = 5
	mock.mu.Unlock()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err == nil {
		t.Fatal("expected staged readback timeout failure")
	}
	p, err := tatrix.LoadPortfolio(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	ledgerStore, err := tatrixadapter.NewRolloutLedgerStore(p.Shards[0].StateDir)
	if err != nil {
		t.Fatal(err)
	}
	stPend, err := ledgerStore.Load()
	if err != nil || len(stPend.PendingLaunches) != 1 {
		t.Fatalf("expected 1 pending launch, got %d (err=%v)", len(stPend.PendingLaunches), err)
	}
	var expAID string
	var pendIntent tatrixadapter.PendingLaunchIntent
	for k, v := range stPend.PendingLaunches {
		expAID = k
		pendIntent = v
	}

	mock.mu.Lock()
	mock.failGetAtCall = 0
	// Simulate partial crash/retry leaving expA at running 0% with NO prior activation.
	mock.experiments[expAID].State = tatrixadapter.StateRunning
	mock.experiments[expAID].TreatmentPct = 0
	// Add another recent launch within the last hour (exp-other).
	mock.experiments["exp-other-recent"] = &tatrixadapter.ExperimentSpec{
		ID: "exp-other-recent", FlagKey: "flag_other", Layer: "layer-other", LayerMode: "orthogonal",
		State: tatrixadapter.StateRunning, TreatmentPct: 10, CreatedAtNs: t0.Add(-30 * time.Minute).UnixNano(),
	}
	mock.policies["exp-other-recent"] = &tatrixadapter.ManagementPolicy{
		ExperimentID: "exp-other-recent", ManagedBy: tatrixadapter.ManagedByTatrix, Creator: "tatrix-supervisor", PolicyRev: "rev-1",
	}
	postsBeforeCadence := mock.postCount
	traceStart := len(mock.callTrace)
	mock.mu.Unlock()

	p.RecentLaunches = []tatrix.LaunchRecord{{
		Timestamp: t0.Add(-30 * time.Minute), Campaign: p.Shards[0].Campaign, NodeID: "other-node", ExperimentID: "exp-other-recent",
	}}
	if err := tatrix.SavePortfolio(stateDir, p); err != nil {
		t.Fatal(err)
	}

	// 1. running 0% (no prior activation) + another recent launch in last hour MUST be gated: 0 POSTs, NO /pct POST, NO fall-through!
	now = t0.Add(time.Minute)
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("running 0%% pending at 24h cadence block should not error: %v", err)
	}
	var out1 nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &out1); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	postsAfterCadence := mock.postCount
	expASpec1 := *mock.experiments[expAID]
	recentTrace1 := slices.Clone(mock.callTrace[traceStart:])
	mock.mu.Unlock()
	if out1.Launched != nil || !strings.Contains(out1.LaunchBlockedReason, "blocked:") {
		t.Fatalf("expected running 0%% pending blocked on recent cadence, got %+v", out1)
	}
	if postsAfterCadence != postsBeforeCadence || expASpec1.TreatmentPct != 0 {
		t.Fatalf("expected 0 POSTs and pct=0 when running 0%% gated, got postDelta=%d pct=%d trace=%v", postsAfterCadence-postsBeforeCadence, expASpec1.TreatmentPct, recentTrace1)
	}
	for _, call := range recentTrace1 {
		if strings.HasPrefix(call, "POST ") {
			t.Fatalf("unexpected POST %q while running 0%% pending gated", call)
		}
	}

	// 2. Also verify running 0% at max-live=1 capacity (with exp-other-recent live) MUST block with 0 POSTs!
	p.Limits.MaxConcurrentLive = 1
	p.RecentLaunches = nil
	if err := tatrix.SavePortfolio(stateDir, p); err != nil {
		t.Fatal(err)
	}
	now = t0.Add(25 * time.Hour)
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("running 0%% pending at max-live=1 should block cleanly: %v", err)
	}
	var outCap nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &outCap); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	postsAfterCap := mock.postCount
	expASpecCap := *mock.experiments[expAID]
	mock.mu.Unlock()
	if outCap.Launched != nil || !strings.Contains(outCap.LaunchBlockedReason, "blocked:") || postsAfterCap != postsBeforeCadence || expASpecCap.TreatmentPct != 0 {
		t.Fatalf("expected running 0%% pending blocked at cap with 0 POSTs, got out=%+v postDelta=%d pct=%d", outCap, postsAfterCap-postsBeforeCadence, expASpecCap.TreatmentPct)
	}

	// 3. Slot release (exp-other-recent graduated, max-live=1): running 0% self-excludes from activeLive and resumes to 10%!
	mock.mu.Lock()
	mock.experiments["exp-other-recent"].State = tatrixadapter.StateGraduated
	mock.mu.Unlock()
	now = t0.Add(25*time.Hour + time.Minute)
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("running 0%% resume after slot release: %v", err)
	}
	var outResumed nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &outResumed); err != nil {
		t.Fatal(err)
	}
	if outResumed.Launched == nil || outResumed.Launched.ExperimentID != expAID || outResumed.Launched.TreatmentPct != 10 || outResumed.Launched.State != tatrixadapter.StateRunning {
		t.Fatalf("expected running 0%% pending to resume to 10%% running, got %+v (blocked=%q)", outResumed.Launched, outResumed.LaunchBlockedReason)
	}

	// 4. paused 0% WITH prior activation (operator pause transition) completes read-only at max-live=1 with 0 POSTs, preserving 0%!
	if err := ledgerStore.PutPendingLaunch(pendIntent); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	mock.experiments[expAID].State = tatrixadapter.StatePaused
	mock.experiments[expAID].TreatmentPct = 0
	mock.transitions[expAID] = []tatrixadapter.ExperimentTransition{{
		ExperimentID: expAID, Action: "activate", FromState: tatrixadapter.StatePaused, ToState: tatrixadapter.StateRunning, FromPct: 10, ToPct: 10,
	}}
	postsBeforeRO := mock.postCount
	mock.mu.Unlock()
	now = now.Add(time.Minute)
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("read-only reconciliation of paused 0%% with prior activation failed: %v", err)
	}
	var outRO nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &outRO); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	postsAfterRO := mock.postCount
	specAfterRO := *mock.experiments[expAID]
	mock.mu.Unlock()
	if outRO.Launched == nil || outRO.Launched.ExperimentID != expAID || postsAfterRO != postsBeforeRO || specAfterRO.State != tatrixadapter.StatePaused || specAfterRO.TreatmentPct != 0 {
		t.Fatalf("expected read-only reconciliation preserving paused 0%% with 0 POSTs, got out=%+v postDelta=%d spec=%+v", outRO, postsAfterRO-postsBeforeRO, specAfterRO)
	}
}

func TestNectereTickSequentialGetTOCTOURunning10ThenRunning0(t *testing.T) {
	t0 := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	now := t0
	mock := newFakeNectereMock(t, func() time.Time { return now })

	graphs := []tatrix.Graph{
		makeSuperviseGraph("atlas-verify-1", makeSuperviseNode("node-a"), makeSuperviseNode("node-b")),
	}
	seedDir, _ := writeSeedDirAndZip(t, graphs)
	bindingsPath := filepath.Join(t.TempDir(), "bindings.json")
	bRaw, _ := json.Marshal(map[string]tatrix.FlagBinding{
		"node-a": {NodeID: "node-a", FlagKey: "flag_a", Layer: "layer-a", LayerMode: "orthogonal", PrimaryMetric: "wtu", Runner: tatrix.RunnerLiveFlag, Enabled: true},
		"node-b": {NodeID: "node-b", FlagKey: "flag_b", Layer: "layer-b", LayerMode: "orthogonal", PrimaryMetric: "wtu", Runner: tatrix.RunnerLiveFlag, Enabled: true},
	})
	if err := os.WriteFile(bindingsPath, bRaw, 0o600); err != nil {
		t.Fatal(err)
	}

	stateDir := filepath.Join(t.TempDir(), "state")
	var buf bytes.Buffer
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-init", "-state-dir", stateDir, "-seed-atlas", seedDir, "-bindings", bindingsPath, "-max-live", "1",
	}); err != nil {
		t.Fatalf("nectere-init: %v", err)
	}

	// Interrupt staging so expA has an open PendingLaunchIntent.
	mock.mu.Lock()
	mock.failGetAtCall = 5
	mock.mu.Unlock()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err == nil {
		t.Fatal("expected staged readback timeout")
	}

	p, err := tatrix.LoadPortfolio(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	ledgerStore, err := tatrixadapter.NewRolloutLedgerStore(p.Shards[0].StateDir)
	if err != nil {
		t.Fatal(err)
	}
	stPend, err := ledgerStore.Load()
	if err != nil || len(stPend.PendingLaunches) != 1 {
		t.Fatalf("expected 1 PendingLaunch, got %d (err=%v)", len(stPend.PendingLaunches), err)
	}
	var expAID string
	for k := range stPend.PendingLaunches {
		expAID = k
	}

	// Sequential TOCTOU scenario:
	// - ListExperiments reports expA as running 10% (plus recent cadence block from exp-other-recent at max-live=2, OR exp-other-running at max-live=1).
	// - The single authoritative GetExperiment inside LaunchExperiment instead flips expA to running 0% with no prior activation!
	// Wait: with ReconcileOnly:true passed when gated, LaunchExperiment rejects at 0 POSTs and only ONE GET/experiments/{id} runs!
	var getExpCalls int
	mock.mu.Lock()
	mock.failGetAtCall = 0
	mock.experiments[expAID].State = tatrixadapter.StateRunning
	mock.experiments[expAID].TreatmentPct = 10
	mock.transitions[expAID] = nil
	mock.experiments["exp-other-running"] = &tatrixadapter.ExperimentSpec{
		ID: "exp-other-running", FlagKey: "flag_other", Layer: "layer-other", LayerMode: "orthogonal",
		State: tatrixadapter.StateRunning, TreatmentPct: 25, CreatedAtNs: t0.Add(-30 * time.Minute).UnixNano(),
	}
	mock.policies["exp-other-running"] = &tatrixadapter.ManagementPolicy{
		ExperimentID: "exp-other-running", ManagedBy: tatrixadapter.ManagedByTatrix, Creator: "tatrix-supervisor", PolicyRev: "rev-1",
	}
	mock.onGetExp = func(id string, spec *tatrixadapter.ExperimentSpec) {
		if id == expAID {
			getExpCalls++
			spec.State = tatrixadapter.StateRunning
			spec.TreatmentPct = 0
		}
	}
	postsBefore := mock.postCount
	traceStart := len(mock.callTrace)
	mock.mu.Unlock()

	p.RecentLaunches = []tatrix.LaunchRecord{{
		Timestamp: t0.Add(-30 * time.Minute), Campaign: p.Shards[0].Campaign, NodeID: "other-node", ExperimentID: "exp-other-running",
	}}
	if err := tatrix.SavePortfolio(stateDir, p); err != nil {
		t.Fatal(err)
	}

	now = t0.Add(time.Minute)
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("sequential TOCTOU tick failed: %v", err)
	}
	var out nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	postsAfter := mock.postCount
	gotExpCalls := getExpCalls
	expASpec := *mock.experiments[expAID]
	recentTrace := slices.Clone(mock.callTrace[traceStart:])
	_, hasNodeB := mock.experiments["exp-node-b"]
	totalExps := len(mock.experiments)
	mock.onGetExp = nil
	mock.mu.Unlock()

	if out.Launched != nil || !strings.Contains(out.LaunchBlockedReason, "blocked:") {
		t.Fatalf("expected TOCTOU tick blocked cleanly without launching, got %+v", out)
	}
	if postsAfter != postsBefore {
		t.Fatalf("expected 0 POSTs on sequential running 10%% -> running 0%% TOCTOU, got delta=%d trace=%v", postsAfter-postsBefore, recentTrace)
	}
	if gotExpCalls != 1 {
		t.Fatalf("expected exactly 1 authoritative GET /experiments/%s (no duplicate GET), got %d trace=%v", expAID, gotExpCalls, recentTrace)
	}
	if expASpec.TreatmentPct != 0 || hasNodeB || totalExps != 2 {
		t.Fatalf("expected expA at 0%% and zero fall-through to node-b, spec=%+v totalExps=%d", expASpec, totalExps)
	}
	for _, call := range recentTrace {
		if strings.HasPrefix(call, "POST ") {
			t.Fatalf("unexpected POST %q during gated TOCTOU tick", call)
		}
	}
	stAfter, err := ledgerStore.Load()
	if err != nil || len(stAfter.PendingLaunches) != 1 || len(stAfter.Records) != 0 {
		t.Fatalf("expected PendingLaunch preserved & 0 Records after ErrLaunchRequiresMutation, got pending=%d records=%d (err=%v)", len(stAfter.PendingLaunches), len(stAfter.Records), err)
	}

	// Sub-check: at full cap (max-live=1), if single authoritative GET returns terminal rolled_back, ReconcileOnly:true commits it with 0 POSTs.
	mock.mu.Lock()
	mock.experiments[expAID].State = tatrixadapter.StateRolledBack
	mock.experiments[expAID].TreatmentPct = 0
	postsBeforeTerm := mock.postCount
	mock.mu.Unlock()

	now = t0.Add(2 * time.Minute)
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("terminal rolled_back ReconcileOnly recovery failed: %v", err)
	}
	var outTerm nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &outTerm); err != nil {
		t.Fatal(err)
	}
	mock.mu.Lock()
	postsAfterTerm := mock.postCount
	mock.mu.Unlock()
	if outTerm.Launched == nil || outTerm.Launched.ExperimentID != expAID || outTerm.Launched.State != tatrixadapter.StateRolledBack || postsAfterTerm != postsBeforeTerm {
		t.Fatalf("expected read-only reconciliation of terminal rolled_back with 0 POSTs, got launched=%+v postDelta=%d", outTerm.Launched, postsAfterTerm-postsBeforeTerm)
	}
	stFinal, err := ledgerStore.Load()
	if err != nil || len(stFinal.PendingLaunches) != 0 || len(stFinal.Records) != 1 {
		t.Fatalf("expected pending cleared & terminal record committed, got pending=%d records=%d (err=%v)", len(stFinal.PendingLaunches), len(stFinal.Records), err)
	}
}

func TestNectereTickDecoupledSpendCapAndFreezeVerification(t *testing.T) {
	t0 := time.Date(2026, 12, 26, 13, 0, 0, 0, time.UTC)
	now := t0
	freeze := makeSuperviseNode("atlas-verify-1.freeze")
	freeze.Wave = "protocol"
	freeze.After = nil
	freeze.Target = tatrix.TargetOffline
	freeze.ExpectedCostMillicents = 1
	freeze.RollbackPath = "discard-draft"

	child := makeSuperviseNode("exp-free-flash-precheck", "atlas-verify-1.freeze")
	child.Wave = "reference eligibility"
	child.Target = tatrix.TargetOffline
	child.EdgeModes = map[string]string{"atlas-verify-1.freeze": tatrix.EdgeInterfaceOnly}
	child.ExpectedCostMillicents = 1
	child.RollbackPath = "restore-frozen-reference"

	seedDir, _ := writeSeedDirAndZip(t, []tatrix.Graph{
		makeSuperviseGraph("atlas-verify-1", freeze, child),
	})

	// Negative -spend-cap-usd must be rejected.
	var errBuf bytes.Buffer
	if err := runTatrixArgs(t.Context(), &errBuf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-init", "-state-dir", filepath.Join(t.TempDir(), "neg"), "-seed-atlas", seedDir, "-spend-cap-usd", "-1",
	}); err == nil {
		t.Fatal("expected nectere-init to reject -spend-cap-usd -1")
	}

	// Default nectere-init writes CampaignSpendCeilingMillicents == 0 while keeping positive gate ceiling.
	stateDir := filepath.Join(t.TempDir(), "state-decoupled")
	var buf bytes.Buffer
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-init", "-state-dir", stateDir, "-seed-atlas", seedDir,
	}); err != nil {
		t.Fatalf("nectere-init: %v", err)
	}
	p, err := tatrix.LoadPortfolio(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	if p.Limits.CampaignSpendCeilingMillicents != 0 {
		t.Fatalf("default CampaignSpendCeilingMillicents = %d, want 0", p.Limits.CampaignSpendCeilingMillicents)
	}
	shardDir := p.Shards[0].StateDir
	stateRaw, err := os.ReadFile(filepath.Join(shardDir, "tatrix_state.json"))
	if err != nil {
		t.Fatal(err)
	}
	var stateMeta struct {
		Policy tatrix.StandingAuthorization `json:"policy"`
	}
	if err := json.Unmarshal(stateRaw, &stateMeta); err != nil {
		t.Fatal(err)
	}
	if stateMeta.Policy.AllowProduction || stateMeta.Policy.SharedSpendCeilingMillicents == 0 {
		t.Fatalf("unexpected init policy: allow_production=%v ceiling=%d", stateMeta.Policy.AllowProduction, stateMeta.Policy.SharedSpendCeilingMillicents)
	}

	mock := newFakeNectereMock(t, func() time.Time { return now })
	// Reject negative -spend-cap-usd on nectere-tick too.
	errBuf.Reset()
	if err := runTatrixArgs(t.Context(), &errBuf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-spend-cap-usd", "-1",
	}); err == nil {
		t.Fatal("expected nectere-tick to reject -spend-cap-usd -1")
	}

	entryStatus := func(dir, id string) tatrix.Entry {
		t.Helper()
		rep, err := tatrix.Status(t.Context(), dir, "", false)
		if err != nil {
			t.Fatalf("status %s: %v", dir, err)
		}
		for _, e := range rep.Entries {
			if e.ID == id {
				return e
			}
		}
		t.Fatalf("entry %s not found in %s", id, dir)
		return tatrix.Entry{}
	}

	// Epoch 0 and open_gaps > 0 must keep freeze waiting with 0 POSTs.
	for _, tc := range []struct {
		name  string
		epoch int64
		gaps  int
	}{
		{name: "epoch0", epoch: 0, gaps: 0},
		{name: "openGaps", epoch: 3, gaps: 1},
	} {
		mock.mu.Lock()
		mock.currentEpoch = tatrixadapter.RuntimeEpoch{Epoch: tc.epoch}
		mock.openGaps = tc.gaps
		mock.mu.Unlock()
		buf.Reset()
		if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
			"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken,
		}); err != nil {
			t.Fatalf("dry-run (%s): %v", tc.name, err)
		}
		var tick nectereTickSummary
		if err := json.Unmarshal(buf.Bytes(), &tick); err != nil {
			t.Fatal(err)
		}
		if len(tick.Shards) != 1 || len(tick.Shards[0].FreezeVerified) != 0 {
			t.Fatalf("(%s) expected no freeze verified, got %+v", tc.name, tick.Shards)
		}
		if got := entryStatus(shardDir, "atlas-verify-1.freeze"); got.Status != "waiting" {
			t.Fatalf("(%s) freeze status = %q, want waiting", tc.name, got.Status)
		}
		if mock.postCount != 0 {
			t.Fatalf("(%s) expected 0 POSTs, got %d", tc.name, mock.postCount)
		}
	}

	// Epoch 3 + 0 open gaps: dry-run verifies freeze as interface_ok, unlocks child, 0 POSTs, no SlotPlanned on child.
	mock.mu.Lock()
	mock.currentEpoch = tatrixadapter.RuntimeEpoch{Epoch: 3}
	mock.openGaps = 0
	mock.mu.Unlock()
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken,
	}); err != nil {
		t.Fatalf("dry-run verify freeze: %v", err)
	}
	var tick nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &tick); err != nil {
		t.Fatal(err)
	}
	if len(tick.Shards) != 1 || !slices.Equal(tick.Shards[0].FreezeVerified, []string{"atlas-verify-1.freeze"}) {
		t.Fatalf("freeze_verified = %+v, want [atlas-verify-1.freeze]", tick.Shards)
	}
	if mock.postCount != 0 {
		t.Fatalf("expected 0 POSTs during freeze dry-run, got %d", mock.postCount)
	}
	if got := entryStatus(shardDir, "atlas-verify-1.freeze"); got.Status != "interface_ok" {
		t.Fatalf("freeze status = %q, want interface_ok", got.Status)
	}
	if got := entryStatus(shardDir, "exp-free-flash-precheck"); got.Status != "waiting" || len(got.Missing) != 0 {
		t.Fatalf("child entry = %+v, want waiting with empty missing", got)
	}
	obRaw, err := os.ReadFile(filepath.Join(shardDir, "obligation_state.json"))
	if err != nil {
		t.Fatal(err)
	}
	var ob struct {
		Outbox map[string]struct {
			SlotName string `json:"slotName"`
			Status   string `json:"status"`
		} `json:"outbox"`
	}
	if err := json.Unmarshal(obRaw, &ob); err != nil {
		t.Fatal(err)
	}
	for k, slot := range ob.Outbox {
		if k == "exp-free-flash-precheck" || slot.SlotName == "exp-free-flash-precheck" {
			t.Fatalf("unexpected outbox slot committed for child node: %s=%+v", k, slot)
		}
	}

	// Second dry-run tick is idempotent.
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken,
	}); err != nil {
		t.Fatalf("idempotent dry-run: %v", err)
	}
	var tick2 nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &tick2); err != nil {
		t.Fatal(err)
	}
	if len(tick2.Shards[0].FreezeVerified) != 0 || mock.postCount != 0 {
		t.Fatalf("expected idempotent 0-POST tick, got freeze=%v posts=%d", tick2.Shards[0].FreezeVerified, mock.postCount)
	}

	// Ingest $500 synthetic CostUSD; decoupled default still launches with MaxCostUSD == 0.
	boolTrue := true
	mock.mu.Lock()
	mock.completions = []tatrixadapter.CompletionEvent{
		{
			EventID: "ev-cost-500", JobID: "j-cost-500", Seq: 1,
			SourceKind: tatrixadapter.SourceKindCoding, TerminalStatus: "completed", TerminalGen: 1,
			HasExposure: true, PrimaryExperimentID: "exp-legacy", PrimaryArm: "treatment",
			PrimaryFlagKey: "flash_precheck_witness",
			QualityScore:   0.85, FirstPassAccepted: true, CostUSD: 500.0, DurationMs: 200, PlanningEvent: &boolTrue,
		},
	}
	mock.mu.Unlock()
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", stateDir, "-nectere-url", mock.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("apply-rollouts decoupled: %v", err)
	}
	var tickApply nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &tickApply); err != nil {
		t.Fatal(err)
	}
	if tickApply.Launched == nil || tickApply.Launched.NodeID != "exp-free-flash-precheck" {
		t.Fatalf("expected decoupled launch despite $500 synthetic CostUSD, got launched=%+v blocked=%q", tickApply.Launched, tickApply.LaunchBlockedReason)
	}
	pol := mock.policies[tickApply.Launched.ExperimentID]
	if pol == nil || pol.MaxCostUSD != 0 {
		t.Fatalf("expected MaxCostUSD == 0 on decoupled launch, got %+v", pol)
	}

	// Explicit -spend-cap-usd 50 still blocks launch once $500 synthetic CostUSD is recorded,
	// while an explicit -spend-cap-usd 0 override on nectere-tick unblocks it.
	cappedDir := filepath.Join(t.TempDir(), "state-capped")
	mockCap := newFakeNectereMock(t, func() time.Time { return now })
	mockCap.currentEpoch = tatrixadapter.RuntimeEpoch{Epoch: 3}
	mockCap.completions = slices.Clone(mock.completions)
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-init", "-state-dir", cappedDir, "-seed-atlas", seedDir, "-spend-cap-usd", "50",
	}); err != nil {
		t.Fatalf("nectere-init capped: %v", err)
	}
	pCap, err := tatrix.LoadPortfolio(cappedDir)
	if err != nil {
		t.Fatal(err)
	}
	if pCap.Limits.CampaignSpendCeilingMillicents != 5_000_000 {
		t.Fatalf("capped CampaignSpendCeilingMillicents = %d, want 5000000", pCap.Limits.CampaignSpendCeilingMillicents)
	}
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", cappedDir, "-nectere-url", mockCap.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts",
	}); err != nil {
		t.Fatalf("apply-rollouts capped: %v", err)
	}
	var tickCap nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &tickCap); err != nil {
		t.Fatal(err)
	}
	repCap, err := tatrix.Status(t.Context(), pCap.Shards[0].StateDir, "", false)
	if err != nil {
		t.Fatal(err)
	}
	if repCap.Portfolio == nil || repCap.Portfolio.TotalExperimentCostUSD < 500.0 {
		t.Fatalf("expected ingested TotalExperimentCostUSD >= 500, got %+v", repCap.Portfolio)
	}
	if tickCap.Launched != nil || !strings.Contains(strings.ToLower(tickCap.LaunchBlockedReason), "spend") {
		t.Fatalf("expected capped launch blocked by spend, got launched=%+v blocked=%q", tickCap.Launched, tickCap.LaunchBlockedReason)
	}
	if mockCap.postCount != 0 {
		t.Fatalf("expected 0 POSTs when spend-capped, got %d", mockCap.postCount)
	}
	buf.Reset()
	if err := runTatrixArgs(t.Context(), &buf, tatrixCLIOptions{Now: func() time.Time { return now }}, []string{
		"nectere-tick", "-state-dir", cappedDir, "-nectere-url", mockCap.URL(), "-nectere-token", testSuperviseToken, "-apply-rollouts", "-spend-cap-usd", "0",
	}); err != nil {
		t.Fatalf("apply-rollouts override 0: %v", err)
	}
	var tickOverride nectereTickSummary
	if err := json.Unmarshal(buf.Bytes(), &tickOverride); err != nil {
		t.Fatal(err)
	}
	if tickOverride.Launched == nil || tickOverride.Launched.NodeID != "exp-free-flash-precheck" {
		t.Fatalf("expected -spend-cap-usd 0 override to launch, got launched=%+v blocked=%q", tickOverride.Launched, tickOverride.LaunchBlockedReason)
	}
	if polCap := mockCap.policies[tickOverride.Launched.ExperimentID]; polCap == nil || polCap.MaxCostUSD != 0 {
		t.Fatalf("expected MaxCostUSD == 0 on override launch, got %+v", polCap)
	}
}
