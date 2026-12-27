package tatrix

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/ada/adapters/tatrix/internal/ownership"
	coretatrix "github.com/WillBeebe/ada/tatrix"
)

const synthScheduleSHA = "ebf5c559f108aba013804bf4fc3cc87b069c68b1917fb5131fb17de1a1cc3b77"

type syntheticAssignment struct {
	ExperimentID string
	UnitKey      string
	Arm          string
	Bucket       int
	RuntimeEpoch int64
	TreatmentPct int
	AssignedAtNs int64
}

// syntheticManagedHarness models an isolated authenticated loopback Nectere
// experiment runtime with sticky unit assignments, compiled Fari schedule,
// strict JSON decoding, and controllable controller exclusivity.
type syntheticManagedHarness struct {
	mu    sync.Mutex
	token string

	experiments           map[string]*ExperimentSpec
	policies              map[string]*ManagementPolicy
	transitions           map[string][]ExperimentTransition
	evaluations           map[string]*ExperimentEvaluation
	rawStatusJSON         map[string][]byte
	openGaps              map[string]int
	schedule              []ScheduledExperimentEntry
	scheduleSHA           string
	currentEpoch          RuntimeEpoch
	assignments           map[string]map[string]syntheticAssignment
	events                []CompletionEvent
	feedOpenGaps          int
	ignoreSourceParam     bool
	createCount           int
	postCount             int
	pctCalls              int
	stateCalls            int
	evalApplyCount        int
	evalDryRunCount       int
	failNextUpsert504Post bool
	mutateOnUpsert        func(exp *ExperimentSpec, pol *ManagementPolicy)
	onEvalApply           func(exp *ExperimentSpec, pol *ManagementPolicy) *ExperimentEvaluation
	callTrace             []string
	server                *httptest.Server
}

func newSyntheticManagedHarness(t *testing.T) *syntheticManagedHarness {
	t.Helper()
	h := &syntheticManagedHarness{
		token:         testAuthToken,
		experiments:   map[string]*ExperimentSpec{},
		policies:      map[string]*ManagementPolicy{},
		transitions:   map[string][]ExperimentTransition{},
		evaluations:   map[string]*ExperimentEvaluation{},
		rawStatusJSON: map[string][]byte{},
		openGaps:      map[string]int{},
		scheduleSHA:   synthScheduleSHA,
		currentEpoch: RuntimeEpoch{
			Epoch:          2,
			RuntimeVersion: "v2.6.2-synth",
			GitSHA:         "a2256523bb52",
			Reason:         "synthetic_harness_epoch",
			Actor:          "harness",
			CreatedAtNs:    1797552000000000000,
		},
		assignments: map[string]map[string]syntheticAssignment{},
	}
	h.server = httptest.NewServer(http.HandlerFunc(h.serveHTTP))
	t.Cleanup(h.server.Close)
	return h
}

func (h *syntheticManagedHarness) URL() string { return h.server.URL }

// Assign deterministically assigns unitKey to an active experiment and retains
// sticky assignment records so tests can assert zero recreation or duplication.
func (h *syntheticManagedHarness) Assign(expID, unitKey string, nowNs int64) (syntheticAssignment, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	exp, ok := h.experiments[expID]
	if !ok || !IsActiveExperimentState(exp.State) || exp.TreatmentPct <= 0 {
		return syntheticAssignment{}, false
	}
	if h.assignments[expID] == nil {
		h.assignments[expID] = map[string]syntheticAssignment{}
	}
	if existing, found := h.assignments[expID][unitKey]; found {
		return existing, true
	}
	salt := firstNonEmpty(exp.Salt, exp.ID)
	sum := sha256.Sum256([]byte(salt + "\x00" + unitKey))
	bucket := int(binary.BigEndian.Uint64(sum[:8]) % 100)
	if bucket < exp.BucketStart || bucket >= exp.BucketEnd {
		return syntheticAssignment{}, false
	}
	armSum := sha256.Sum256([]byte(exp.ID + ":arm\x00" + unitKey))
	armBucket := int(binary.BigEndian.Uint64(armSum[:8]) % 100)
	arm := "control"
	if armBucket < exp.TreatmentPct {
		arm = "treatment"
	}
	rec := syntheticAssignment{
		ExperimentID: expID,
		UnitKey:      unitKey,
		Arm:          arm,
		Bucket:       bucket,
		RuntimeEpoch: exp.RuntimeEpoch,
		TreatmentPct: exp.TreatmentPct,
		AssignedAtNs: nowNs,
	}
	h.assignments[expID][unitKey] = rec
	return rec, true
}

func (h *syntheticManagedHarness) SnapshotAssignments(expID string) map[string]syntheticAssignment {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make(map[string]syntheticAssignment, len(h.assignments[expID]))
	maps.Copy(out, h.assignments[expID])
	return out
}

func (h *syntheticManagedHarness) seedT01ScheduledStudies() {
	h.mu.Lock()
	defer h.mu.Unlock()
	tr := true
	baseCfg := ExperimentConfig{
		RequireApprovalForGraduate: &tr,
		RampSteps:                  []int{10, 25, 50, 75, 100},
		CooldownSec:                1800,
		BakeHours:                  6,
		BakeMinTrials:              20,
		MinTrialsPerArm:            20,
		SRMAlpha:                   0.001,
		MSPRTAlpha:                 0.05,
		MSPRTTau:                   0.1,
		MinWTUValidRatio:           0.80,
	}
	add := func(id, flag, layer, mode, state, salt string, pct int, createdNs int64) {
		h.experiments[id] = &ExperimentSpec{
			ID:                 id,
			FlagKey:            flag,
			Layer:              layer,
			LayerMode:          mode,
			Salt:               salt,
			State:              state,
			Owner:              "fari-schedule",
			PrimaryMetric:      "wtu_consumed_est",
			Config:             baseCfg,
			RuntimeEpoch:       2,
			LastTransitionAtNs: createdNs,
			CreatedAtNs:        createdNs,
			UpdatedAtNs:        1798200000000000000,
			BucketStart:        0,
			BucketEnd:          100,
			TreatmentPct:       pct,
		}
		h.schedule = append(h.schedule, ScheduledExperimentEntry{
			ExperimentID:   id,
			FlagKey:        flag,
			Layer:          layer,
			LayerMode:      mode,
			State:          state,
			PrimaryMetric:  "wtu_consumed_est",
			ScheduleSHA256: h.scheduleSHA,
			TreatmentPct:   pct,
			BucketStart:    0,
			BucketEnd:      100,
		})
	}
	add("exp-dual-google-verify-std", "dual_google_verify_std", "verification", "exclusive", StateRunning, "layer:verification", 50, 1797552000000000000)
	add("exp-free-flash-precheck", "flash_precheck_witness", "verify_staging", "orthogonal", StateRunning, "exp-free-flash-precheck", 75, 1797580800000000000)
	add("exp-wtu-ver-rotate-2", "wtu_verifier_rotate_2", "verifier_lifecycle", "orthogonal", StateRunning, "exp-wtu-ver-rotate-2", 100, 1797552000000000000)
	add("exp-fari-candidate-emit", "fari_candidate_telemetry", "code_hygiene", "orthogonal", StateRunning, "exp-fari-candidate-emit", 100, 1797552000000000000)
	add("exp-3p-verifier-tiering", "3p_verifier_tiering", "verification", "exclusive", StateKilled, "layer:verification", 0, 1797500000000000000)
	add("exp-3p-pace-envelope", "3p_pace_envelope", "quota_pacing", "orthogonal", StateKilled, "exp-3p-pace-envelope", 0, 1797500000000000000)
	add("exp-gemini-call-balance", "gemini_call_balance", "cascade_scoring", "orthogonal", StateKilled, "exp-gemini-call-balance", 0, 1797500000000000000)

	// Rich pilot status payload for exp-dual-google-verify-std (matching T01 synthetic schema).
	h.rawStatusJSON["exp-dual-google-verify-std"] = []byte(`{
		"open_gaps": 0,
		"current_epoch": {"epoch": 2, "runtime_version": "v2.6.2-synth", "git_sha": "a2256523bb52"},
		"fari_schedule_sha256": "` + synthScheduleSHA + `",
		"experiment": {
			"experiment_id": "exp-dual-google-verify-std",
			"flag_key": "dual_google_verify_std",
			"layer": "verification",
			"layer_mode": "exclusive",
			"salt": "layer:verification",
			"bucket_start": 0,
			"bucket_end": 100,
			"treatment_pct": 50,
			"state": "running",
			"owner": "fari-schedule",
			"primary_metric": "wtu_consumed_est",
			"runtime_epoch": 2,
			"last_transition_at_ns": 1797552000000000000,
			"created_at_ns": 1797552000000000000,
			"updated_at_ns": 1798200000000000000,
			"config": {"require_approval_for_graduate": true, "ramp_steps": [10,25,50,75,100], "cooldown_sec": 1800, "bake_hours": 6, "bake_min_trials": 20, "min_trials_per_arm": 20, "srm_alpha": 0.001, "msprt_alpha": 0.05, "msprt_tau": 0.1, "min_wtu_valid_ratio": 0.8}
		},
		"evaluation": {
			"experiment_id": "exp-dual-google-verify-std",
			"flag_key": "dual_google_verify_std",
			"primary_metric": "wtu_consumed_est",
			"action": "ramp_up",
			"reason": "synthetic_wtu_win_tier1_preview",
			"from_state": "running",
			"to_state": "running",
			"from_pct": 50,
			"to_pct": 75,
			"experiment_epoch": 2,
			"current_epoch": 2,
			"epoch_drift_warning": false,
			"open_gaps": 0,
			"observed_updated_at_ns": 1798200000000000000,
			"evaluated_at_ns": 1798200060000000000,
			"stats": {
				"experiment_id": "exp-dual-google-verify-std",
				"multi_epoch": false,
				"total_trials": 80,
				"control": {"n": 40, "wtu_valid_n": 40, "mean_wtu_consumed": 1000.0},
				"treatment": {"n": 40, "wtu_valid_n": 40, "mean_wtu_consumed": 820.0}
			},
			"srm": {"source": "assignments", "checked": true, "detected": false, "stage_at_ns": 1797552000000000000, "treatment_pct": 50, "control_n": 40, "treatment_n": 40},
			"completion": {"unlinked_trials": 0, "control": {"assigned": 40, "completed": 40, "late": 0}, "treatment": {"assigned": 40, "completed": 40, "late": 0}},
			"p_values": {"wtu_consumed_est": 0.012}
		},
		"transitions": []
	}`)

	h.evaluations["exp-dual-google-verify-std"] = &ExperimentEvaluation{
		ExperimentID:    "exp-dual-google-verify-std",
		FlagKey:         "dual_google_verify_std",
		PrimaryMetric:   "wtu_consumed_est",
		Action:          "ramp_up",
		Reason:          "synthetic_wtu_win_tier1_preview",
		FromState:       StateRunning,
		ToState:         StateRunning,
		FromPct:         50,
		ToPct:           75,
		ExperimentEpoch: 2,
		CurrentEpoch:    2,
	}
}

func (h *syntheticManagedHarness) serveHTTP(w http.ResponseWriter, r *http.Request) {
	got := r.Header.Get("X-Sidecar-Token")
	if got == "" {
		if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
			got = strings.TrimPrefix(auth, "Bearer ")
		}
	}
	if got != h.token {
		http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
		return
	}
	path := r.URL.Path
	switch {
	case r.Method == http.MethodGet && path == "/api/telemetry/experiments/completions":
		h.handleCompletions(w, r)
	case r.Method == http.MethodGet && path == "/api/telemetry/experiments/schedule":
		h.mu.Lock()
		resp := ScheduleResponse{
			ScheduleSHA256: h.scheduleSHA,
			NowUTC:         "2026-12-26T07:00:00Z",
			Experiments:    slices.Clone(h.schedule),
		}
		h.mu.Unlock()
		_ = json.NewEncoder(w).Encode(resp)
	case r.Method == http.MethodGet && path == "/api/telemetry/experiments":
		h.mu.Lock()
		exps := make([]ExperimentSpec, 0, len(h.experiments))
		pols := make(map[string]ManagementPolicy, len(h.policies))
		for _, e := range h.experiments {
			exps = append(exps, *e)
		}
		for id, p := range h.policies {
			pols[id] = *p
		}
		resp := ListExperimentsResponse{
			Experiments:  exps,
			CurrentEpoch: h.currentEpoch,
			Policies:     pols,
		}
		h.mu.Unlock()
		_ = json.NewEncoder(w).Encode(resp)
	case r.Method == http.MethodPost && path == "/api/telemetry/experiments":
		h.handleUpsert(w, r)
	case r.Method == http.MethodPost && path == "/api/telemetry/experiments/evaluate":
		h.handleEvaluate(w, r)
	case r.Method == http.MethodGet && strings.HasPrefix(path, "/api/telemetry/experiments/"):
		id := strings.TrimPrefix(path, "/api/telemetry/experiments/")
		h.handleGet(w, id)
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/pct"):
		id := strings.TrimSuffix(strings.TrimPrefix(path, "/api/telemetry/experiments/"), "/pct")
		h.handleSetPct(w, r, id)
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/state"):
		id := strings.TrimSuffix(strings.TrimPrefix(path, "/api/telemetry/experiments/"), "/state")
		h.handleSetState(w, r, id)
	default:
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
	}
}

func (h *syntheticManagedHarness) handleCompletions(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	sinceSeq, _ := strconv.ParseInt(q.Get("since_seq"), 10, 64)
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit <= 0 {
		limit = 100
	}
	sourceKind := strings.TrimSpace(q.Get("source_kind"))
	expID := strings.TrimSpace(q.Get("experiment_id"))

	h.mu.Lock()
	defer h.mu.Unlock()
	var latest int64
	out := make([]CompletionEvent, 0, limit)
	for _, ev := range h.events {
		if ev.Seq > latest {
			latest = ev.Seq
		}
		if ev.Seq <= sinceSeq {
			continue
		}
		if !h.ignoreSourceParam && sourceKind != "" && !strings.EqualFold(ev.SourceKind, sourceKind) {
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
		Events:    out,
		SinceSeq:  sinceSeq,
		NextSeq:   nextSeq,
		LatestSeq: latest,
		OpenGaps:  h.feedOpenGaps,
	})
}

func (h *syntheticManagedHarness) handleGet(w http.ResponseWriter, id string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.callTrace = append(h.callTrace, "GET:"+id)
	if raw, ok := h.rawStatusJSON[id]; ok {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(raw)
		return
	}
	exp, ok := h.experiments[id]
	if !ok {
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		return
	}
	_ = json.NewEncoder(w).Encode(ExperimentStatusResponse{
		Experiment:         exp,
		Evaluation:         h.evaluations[id],
		Transitions:        h.transitions[id],
		CurrentEpoch:       h.currentEpoch,
		OpenGaps:           h.openGaps[id],
		Policy:             h.policies[id],
		FariScheduleSHA256: h.scheduleSHA,
	})
}

func (h *syntheticManagedHarness) handleUpsert(w http.ResponseWriter, r *http.Request) {
	var req ExperimentUpsertRequest
	if err := decodeStrict(r, &req); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusBadRequest)
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.postCount++
	h.callTrace = append(h.callTrace, fmt.Sprintf("POST:%s:%s:%d", req.ExperimentID, req.State, req.TreatmentPct))
	delete(h.rawStatusJSON, req.ExperimentID)

	existing, existed := h.experiments[req.ExperimentID]
	if !existed {
		h.createCount++
	}
	spec := &ExperimentSpec{
		ID:            req.ExperimentID,
		FlagKey:       req.FlagKey,
		Layer:         firstNonEmpty(req.Layer, "default"),
		LayerMode:     firstNonEmpty(req.LayerMode, "orthogonal"),
		Salt:          req.Salt,
		State:         firstNonEmpty(req.State, StatePaused),
		Description:   req.Description,
		Owner:         req.Owner,
		PrimaryMetric: firstNonEmpty(req.PrimaryMetric, defaultRolloutPrimaryMetric),
		RuntimeEpoch:  h.currentEpoch.Epoch,
		BucketStart:   0,
		BucketEnd:     100,
		TreatmentPct:  req.TreatmentPct,
		CreatedAtNs:   time.Now().UTC().UnixNano(),
		UpdatedAtNs:   time.Now().UTC().UnixNano(),
	}
	if existed {
		// Mirror real Nectere UpsertExperiment: preserve CreatedAtNs, RuntimeEpoch,
		// LastTransitionAtNs (when state & pct unchanged), and NEVER reset sticky assignments!
		spec.CreatedAtNs = existing.CreatedAtNs
		spec.RuntimeEpoch = existing.RuntimeEpoch
		spec.BakeStartedAtNs = existing.BakeStartedAtNs
		spec.LastTransitionAtNs = existing.LastTransitionAtNs
		if spec.State != existing.State || spec.TreatmentPct != existing.TreatmentPct {
			spec.LastTransitionAtNs = time.Now().UTC().UnixNano()
		}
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
	pol := h.policies[spec.ID]
	if pol == nil {
		pol = &ManagementPolicy{
			ExperimentID:  spec.ID,
			RolloutStages: map[string]RolloutReceipt{},
		}
	}
	pol.ManagedBy = firstNonEmpty(req.ManagedBy, pol.ManagedBy)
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
	if h.mutateOnUpsert != nil {
		h.mutateOnUpsert(spec, pol)
	}
	h.experiments[spec.ID] = spec
	h.policies[spec.ID] = pol

	if h.failNextUpsert504Post {
		h.failNextUpsert504Post = false
		http.Error(w, `{"error":"simulated post-commit 504 timeout"}`, http.StatusGatewayTimeout)
		return
	}
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(ExperimentUpsertResponse{Experiment: spec, Policy: pol})
}

func (h *syntheticManagedHarness) handleSetPct(w http.ResponseWriter, r *http.Request, id string) {
	var req SetPctRequest
	if err := decodeStrict(r, &req); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusBadRequest)
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pctCalls++
	h.callTrace = append(h.callTrace, fmt.Sprintf("PCT:%s:%d", id, *req.TreatmentPct))
	delete(h.rawStatusJSON, id)
	exp, ok := h.experiments[id]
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
		RuntimeEpoch: h.currentEpoch.Epoch,
		Actor:        req.Actor,
		Reason:       req.Reason,
	}
	h.transitions[id] = append(h.transitions[id], tr)
	_ = json.NewEncoder(w).Encode(ExperimentMutationResponse{Experiment: exp, Transition: &tr})
}

func (h *syntheticManagedHarness) handleSetState(w http.ResponseWriter, r *http.Request, id string) {
	var req SetStateRequest
	if err := decodeStrict(r, &req); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusBadRequest)
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.stateCalls++
	h.callTrace = append(h.callTrace, fmt.Sprintf("STATE:%s:%s", id, req.State))
	delete(h.rawStatusJSON, id)
	exp, ok := h.experiments[id]
	if !ok {
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		return
	}
	fromState := exp.State
	exp.State = req.State
	tr := ExperimentTransition{
		ExperimentID: id,
		Action:       "manual_" + req.State,
		FromState:    fromState,
		ToState:      req.State,
		FromPct:      exp.TreatmentPct,
		ToPct:        exp.TreatmentPct,
		RuntimeEpoch: h.currentEpoch.Epoch,
		Actor:        req.Actor,
		Reason:       req.Reason,
	}
	h.transitions[id] = append(h.transitions[id], tr)
	_ = json.NewEncoder(w).Encode(ExperimentMutationResponse{Experiment: exp, Transition: &tr})
}

func (h *syntheticManagedHarness) handleEvaluate(w http.ResponseWriter, r *http.Request) {
	var req EvaluateRequest
	if err := decodeStrict(r, &req); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), http.StatusBadRequest)
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if req.Apply {
		h.evalApplyCount++
	} else {
		h.evalDryRunCount++
	}
	h.callTrace = append(h.callTrace, fmt.Sprintf("EVAL:%s:apply=%v", req.ExperimentID, req.Apply))
	exp, ok := h.experiments[req.ExperimentID]
	if !ok {
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		return
	}
	ev := ExperimentEvaluation{
		ExperimentID:    exp.ID,
		FlagKey:         exp.FlagKey,
		PrimaryMetric:   exp.PrimaryMetric,
		Action:          "hold",
		FromState:       exp.State,
		ToState:         exp.State,
		FromPct:         exp.TreatmentPct,
		ToPct:           exp.TreatmentPct,
		ExperimentEpoch: exp.RuntimeEpoch,
		CurrentEpoch:    h.currentEpoch.Epoch,
		OpenGaps:        h.openGaps[exp.ID],
	}
	if custom := h.evaluations[exp.ID]; custom != nil {
		ev = *custom
	}
	item := EvaluateItem{Evaluation: ev}
	if req.Apply {
		delete(h.rawStatusJSON, exp.ID)
		if h.onEvalApply != nil {
			if updated := h.onEvalApply(exp, h.policies[exp.ID]); updated != nil {
				item.Evaluation = *updated
				item.Experiment = exp
				item.Applied = true
			}
		} else if ev.Action == "ramp_up" && ev.ToPct > exp.TreatmentPct && h.openGaps[exp.ID] == 0 {
			fromPct := exp.TreatmentPct
			exp.TreatmentPct = ev.ToPct
			tr := ExperimentTransition{
				ExperimentID: exp.ID,
				Action:       "ramp_up",
				FromState:    exp.State,
				ToState:      exp.State,
				FromPct:      fromPct,
				ToPct:        exp.TreatmentPct,
				RuntimeEpoch: h.currentEpoch.Epoch,
				Actor:        req.Actor,
				Reason:       ev.Reason,
			}
			h.transitions[exp.ID] = append(h.transitions[exp.ID], tr)
			item.Transition = &tr
			item.Experiment = exp
			item.Applied = true
		}
	}
	_ = json.NewEncoder(w).Encode(EvaluateResponse{
		DryRun:       !req.Apply,
		CurrentEpoch: h.currentEpoch,
		Results:      []EvaluateItem{item},
	})
}

// syntheticExclusivityController simulates a host-side controller exclusivity
// and quiescence boundary for isolated tests.
type syntheticExclusivityController struct {
	mu                sync.Mutex
	pendingErr        error
	pendingReconciled []string
	denyExclusivity   bool
	quiesceErr        error
	soleOwners        map[string]struct {
		owner string
		token string
		epoch int64
	}
	quiesceCalls int
	verifyCalls  int
}

func newSyntheticExclusivityController() *syntheticExclusivityController {
	return &syntheticExclusivityController{
		pendingReconciled: []string{"reconciled-pending-sync-1"},
		soleOwners: map[string]struct {
			owner string
			token string
			epoch int64
		}{},
	}
}

func (e *syntheticExclusivityController) ReconcilePendingActions(_ context.Context, _, _ string, _ int64) ([]string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.pendingErr != nil {
		return nil, e.pendingErr
	}
	return slices.Clone(e.pendingReconciled), nil
}

func (e *syntheticExclusivityController) QuiescePriorController(_ context.Context, req QuiesceRequest) (QuiesceReceipt, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.quiesceCalls++
	if e.quiesceErr != nil {
		return QuiesceReceipt{
			ExperimentID:     req.ExperimentID,
			PriorController:  req.PriorController,
			PriorQuiesced:    false,
			UnverifiedReason: e.quiesceErr.Error(),
		}, e.quiesceErr
	}
	if e.denyExclusivity {
		return QuiesceReceipt{
			ExperimentID:     req.ExperimentID,
			PriorController:  req.PriorController,
			PriorQuiesced:    false,
			SoleOwner:        req.PriorController,
			VerifiedEpoch:    req.PinnedRuntimeEpoch,
			VerifiedAt:       time.Now().UTC(),
			UnverifiedReason: "prior schedule controller cannot be quiesced",
		}, nil
	}
	tok := fmt.Sprintf("excl-%s-ep%d-%d", req.ExperimentID, req.PinnedRuntimeEpoch, e.quiesceCalls)
	e.soleOwners[req.ExperimentID] = struct {
		owner string
		token string
		epoch int64
	}{
		owner: req.NewController,
		token: tok,
		epoch: req.PinnedRuntimeEpoch,
	}
	return QuiesceReceipt{
		ExperimentID:     req.ExperimentID,
		PriorController:  req.PriorController,
		PriorQuiesced:    true,
		SoleOwner:        req.NewController,
		ExclusivityToken: tok,
		VerifiedEpoch:    req.PinnedRuntimeEpoch,
		VerifiedAt:       time.Now().UTC(),
		QuiescedSources:  []string{req.PriorController, "scheduled-wakes"},
	}, nil
}

func (e *syntheticExclusivityController) VerifySoleOwnership(_ context.Context, experimentID, expectedOwner, exclusivityToken string, expectedEpoch int64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.verifyCalls++
	cur, ok := e.soleOwners[experimentID]
	if !ok {
		return errors.New("no exclusivity grant recorded")
	}
	if !strings.EqualFold(cur.owner, expectedOwner) {
		return fmt.Errorf("sole owner changed to %q", cur.owner)
	}
	if cur.token != exclusivityToken {
		return errors.New("stale exclusivity token")
	}
	if cur.epoch != expectedEpoch {
		return fmt.Errorf("exclusivity epoch %d != expected %d", cur.epoch, expectedEpoch)
	}
	return nil
}

func TestInventoryReadOnlyAssessmentAndShadowDecisions(t *testing.T) {
	h := newSyntheticManagedHarness(t)
	h.seedT01ScheduledStudies()

	// Add draft and paused studies to verify lifecycle classification.
	h.mu.Lock()
	h.experiments["exp-draft-only"] = &ExperimentSpec{
		ID: "exp-draft-only", FlagKey: "draft_flag", Layer: "l1", LayerMode: "orthogonal",
		State: StateDraft, Owner: "human", PrimaryMetric: "wtu_consumed_est", RuntimeEpoch: 2, BucketEnd: 100,
	}
	h.experiments["exp-paused-only"] = &ExperimentSpec{
		ID: "exp-paused-only", FlagKey: "paused_flag", Layer: "l2", LayerMode: "orthogonal",
		State: StatePaused, Owner: "human", PrimaryMetric: "wtu_consumed_est", RuntimeEpoch: 2, BucketEnd: 100, TreatmentPct: 25,
	}
	h.mu.Unlock()

	client, err := NewClient(ClientConfig{BaseURL: h.URL(), Token: testAuthToken})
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

	// 1. Read-only inventory classifies all 9 studies accurately with zero mutations.
	inv, err := coord.Inventory(t.Context())
	if err != nil {
		t.Fatalf("Inventory: %v", err)
	}
	if !inv.ScheduleAvailable || inv.ScheduleSHA256 != synthScheduleSHA {
		t.Fatalf("unexpected schedule metadata: avail=%v sha=%q", inv.ScheduleAvailable, inv.ScheduleSHA256)
	}
	if len(inv.Entries) != 9 {
		t.Fatalf("inventory count = %d, want 9", len(inv.Entries))
	}
	byID := map[string]InventoryEntry{}
	for _, e := range inv.Entries {
		byID[e.ExperimentID] = e
	}
	if e := byID["exp-dual-google-verify-std"]; e.Coverage != CoverageManageableWithHandoff || !e.EligibleForHandoff || e.LocalOwnershipMode != OwnershipModeObserveOnly || e.LocalOwned || !e.ScheduleManaged {
		t.Fatalf("unexpected inventory entry for exp-dual-google-verify-std: %+v", e)
	}
	if e := byID["exp-3p-verifier-tiering"]; e.Coverage != CoverageUnsupported || e.EligibleForHandoff || !e.Quarantined {
		t.Fatalf("unexpected inventory entry for quarantined exp-3p-verifier-tiering: %+v", e)
	}
	if e := byID["exp-draft-only"]; e.Coverage != CoverageObserved || e.EligibleForHandoff {
		t.Fatalf("draft study must be observed-only and ineligible for handoff: %+v", e)
	}
	if e := byID["exp-paused-only"]; e.Coverage != CoverageObserved || e.EligibleForHandoff {
		t.Fatalf("paused study must be observed-only and ineligible for handoff: %+v", e)
	}

	// 2. ObserveExperiment works on unowned Fari-scheduled studies (policy=nil, require_approval=true)
	//    and runs Fari 5 pilot classifier (Tier-1 max, HoldoutVerified=false).
	obs, err := coord.ObserveExperiment(t.Context(), "exp-dual-google-verify-std")
	if err != nil {
		t.Fatalf("ObserveExperiment(exp-dual-google-verify-std): %v", err)
	}
	if !obs.PilotSupported || obs.Decision != "advance" || obs.WinTier != 1 || obs.HoldoutVerified || obs.OwnershipMode != OwnershipModeObserveOnly || obs.WouldApply {
		t.Fatalf("unexpected pilot shadow assessment: %+v", obs)
	}

	// 3. ObserveExperiment works on non-pilot existing studies via Fari 5 ownership shadow policy.
	obsNonPilot, err := coord.ObserveExperiment(t.Context(), "exp-wtu-ver-rotate-2")
	if err != nil {
		t.Fatalf("ObserveExperiment(exp-wtu-ver-rotate-2): %v", err)
	}
	if obsNonPilot.PilotSupported || obsNonPilot.Decision != OwnershipModeObserveOnly || obsNonPilot.WinTier != 0 {
		t.Fatalf("unexpected non-pilot shadow assessment: %+v", obsNonPilot)
	}

	// 4. ObserveExperiment flags quarantined/stopped studies cleanly.
	obsKilled, err := coord.ObserveExperiment(t.Context(), "exp-3p-verifier-tiering")
	if err != nil {
		t.Fatalf("ObserveExperiment(exp-3p-verifier-tiering): %v", err)
	}
	if obsKilled.Decision != "stopped" || !slices.Contains(obsKilled.BlockingReasons, "quarantined_study") {
		t.Fatalf("unexpected quarantined assessment: %+v", obsKilled)
	}

	// 5. ShadowEvaluateExperiment executes dry-run (apply=false) ONLY with zero mutations.
	sd, err := coord.ShadowEvaluateExperiment(t.Context(), "exp-dual-google-verify-std")
	if err != nil {
		t.Fatalf("ShadowEvaluateExperiment: %v", err)
	}
	if !sd.DryRun || sd.Applied || sd.LocalOwned || sd.OwnershipMode != OwnershipModeObserveOnly || sd.ShadowVerdict != OwnershipModeObserveOnly || sd.RecommendedAction != "ramp_up" {
		t.Fatalf("unexpected shadow decision: %+v", sd)
	}

	// 6. Unowned rejection is NEVER weakened: ReconcileExperiment(..., true) still fails closed.
	if _, err := coord.ReconcileExperiment(t.Context(), "exp-dual-google-verify-std", true); !errors.Is(err, ErrExperimentUnowned) {
		t.Fatalf("ReconcileExperiment(unowned, true) err = %v, want ErrExperimentUnowned", err)
	}

	// 7. Verify ZERO mutations occurred on Nectere and ZERO ledger records written.
	h.mu.Lock()
	postCnt, pctCnt, stateCnt, applyCnt, dryCnt := h.postCount, h.pctCalls, h.stateCalls, h.evalApplyCount, h.evalDryRunCount
	h.mu.Unlock()
	if postCnt != 0 || pctCnt != 0 || stateCnt != 0 || applyCnt != 0 || dryCnt != 1 {
		t.Fatalf("read-only inventory/shadow caused writes: post=%d pct=%d state=%d evalApply=%d evalDryRun=%d", postCnt, pctCnt, stateCnt, applyCnt, dryCnt)
	}
	ledger, err := coord.Ledger().Load()
	if err != nil || len(ledger.Records) != 0 {
		t.Fatalf("read-only observation polluted ledger: records=%d err=%v", len(ledger.Records), err)
	}
}

func TestExplicitOwnershipHandoffPreservesAssignmentsAndResumesWithoutRecreation(t *testing.T) {
	h := newSyntheticManagedHarness(t)
	h.seedT01ScheduledStudies()
	excl := newSyntheticExclusivityController()

	const expID = "exp-dual-google-verify-std"
	// Pre-assign 50 synthetic units BEFORE ownership handoff.
	for i := 0; i < 50; i++ {
		unit := fmt.Sprintf("swm-synth-01:task-%02d", i)
		if _, ok := h.Assign(expID, unit, int64(1798000000000000000+i)); !ok {
			t.Fatalf("failed pre-handoff assignment for %s", unit)
		}
	}
	beforeAssignments := h.SnapshotAssignments(expID)
	if len(beforeAssignments) != 50 {
		t.Fatalf("expected 50 pre-handoff assignments, got %d", len(beforeAssignments))
	}

	h.mu.Lock()
	preExp := *h.experiments[expID]
	delete(h.rawStatusJSON, expID) // use live dynamic state from harness
	h.mu.Unlock()
	pinnedDigest := ConfigDigest(preExp)

	stateDir := t.TempDir()
	// Plan a matching Tatrix campaign graph so FeedConsumer can import into real StatsStore.
	g := coretatrix.Graph{
		Campaign: "atlas-verify-1",
		Nodes: []coretatrix.Node{{
			ID:                     expID,
			Title:                  "Dual Google verify std",
			Hypothesis:             "Reduce WTU on standard verification",
			Comparator:             "control",
			PrimaryMetric:          "wtu_consumed_est",
			ExposureWindow:         "24h",
			StoppingRule:           "msprt_alpha_0.05",
			ExpectedCostMillicents: 100,
			RollbackPath:           "restore-frozen-reference",
		}},
	}
	if _, err := coretatrix.Plan(t.Context(), stateDir, g, "eval-pin-t04"); err != nil {
		t.Fatalf("tatrix.Plan: %v", err)
	}

	client, err := NewClient(ClientConfig{BaseURL: h.URL(), Token: testAuthToken})
	if err != nil {
		t.Fatal(err)
	}
	coord, err := NewRolloutCoordinator(RolloutCoordinatorConfig{
		Client:      client,
		StateDir:    stateDir,
		Exclusivity: excl,
	})
	if err != nil {
		t.Fatal(err)
	}

	req := HandoffRequest{
		ExperimentID:              expID,
		Campaign:                  "atlas-verify-1",
		NodeID:                    expID,
		ExpectedPriorController:   "fari-schedule",
		PriorControllerConsentRef: "consent:fari-schedule:2026-12-26",
		OperatorGrantRef:          "grant:op-handoff-verify-1",
		RollbackOwner:             "oncall:wbeebe",
		RollbackRef:               "restore-frozen-reference",
		PinnedConfigDigest:        pinnedDigest,
		PinnedRuntimeEpoch:        2,
		ExpectedFlagKey:           "dual_google_verify_std",
		ExpectedLayer:             "verification",
		ExpectedLayerMode:         "exclusive",
		ExpectedPrimaryMetric:     "wtu_consumed_est",
		Creator:                   "tatrix-supervisor",
		PolicyRev:                 "rev-t04-1",
		EnableAutoGraduate:        true,
		MaxTrials:                 500,
		MaxCostUSD:                50.0,
		MaxDurationSec:            604800,
	}

	// Simulate an ambiguous 504 timeout AFTER Nectere commits the handoff policy upsert,
	// then verify retry reconciles PendingHandoffIntent safely without a second POST!
	h.mu.Lock()
	h.failNextUpsert504Post = true
	h.mu.Unlock()
	if _, err := coord.AdoptExistingExperiment(t.Context(), req); err == nil {
		t.Fatal("expected first AdoptExistingExperiment to fail on simulated post-commit 504")
	}
	// While PendingHandoffIntent is open, experiment is NOT yet owned: apply=true MUST fail closed!
	if _, err := coord.ReconcileExperiment(t.Context(), expID, true); !errors.Is(err, ErrExperimentUnowned) {
		t.Fatalf("pending handoff must NOT grant ownership; err = %v, want ErrExperimentUnowned", err)
	}

	// Retry completes handoff idempotently with ZERO extra Upsert calls!
	res, err := coord.AdoptExistingExperiment(t.Context(), req)
	if err != nil {
		t.Fatalf("retry AdoptExistingExperiment: %v", err)
	}
	if !res.Adopted || !res.Reconciled || !res.ExclusivityVerified || !res.TrafficUnchanged || res.OwnershipMode != OwnershipModeManagedTatrix {
		t.Fatalf("unexpected handoff result: %+v", res)
	}
	if res.Record.AcquisitionMode != AcquisitionModeHandoff || !res.Record.IsAdoptedByHandoff() || !res.Record.IsOwnedByTatrix() {
		t.Fatalf("record ownership metadata incorrect: %+v", res.Record)
	}
	// CRITICAL: NEVER fabricate StageRegistration launch receipt!
	if _, hasFakeLaunch := res.Record.Receipts[StageRegistration]; hasFakeLaunch || res.Record.IsLaunchedByTatrix() || res.Record.VerifiedLifecycleStages()[StageRegistration] {
		t.Fatalf("handoff fabricated StageRegistration launch receipt: %+v", res.Record.Receipts)
	}
	if res.Record.Receipts[StageOwnershipHandoff].Status != "confirmed" {
		t.Fatalf("missing confirmed StageOwnershipHandoff receipt: %+v", res.Record.Receipts)
	}
	if res.Record.Handoff == nil || res.Record.Handoff.RollbackOwner != "oncall:wbeebe" || res.Record.Handoff.PriorControllerConsentRef != req.PriorControllerConsentRef || res.Record.Handoff.PinnedConfigDigest != pinnedDigest {
		t.Fatalf("handoff provenance incomplete: %+v", res.Record.Handoff)
	}

	// Assert ZERO recreation, ZERO traffic mutation, and ZERO duplicate/altered assignments!
	h.mu.Lock()
	postExp := *h.experiments[expID]
	createCnt, postCnt, pctCnt, stateCnt := h.createCount, h.postCount, h.pctCalls, h.stateCalls
	h.mu.Unlock()
	if createCnt != 0 || postCnt != 1 || pctCnt != 0 || stateCnt != 0 {
		t.Fatalf("handoff recreated or mutated traffic: create=%d post=%d pct=%d state=%d, want 0/1/0/0", createCnt, postCnt, pctCnt, stateCnt)
	}
	if postExp.State != preExp.State || postExp.TreatmentPct != preExp.TreatmentPct || postExp.CreatedAtNs != preExp.CreatedAtNs || postExp.LastTransitionAtNs != preExp.LastTransitionAtNs || postExp.Salt != preExp.Salt || postExp.RuntimeEpoch != preExp.RuntimeEpoch {
		t.Fatalf("handoff altered experiment state/traffic/identity: before=%+v after=%+v", preExp, postExp)
	}
	// Re-assigning all 50 existing units produces byte-identical sticky assignments (zero duplicates).
	for i := 0; i < 50; i++ {
		unit := fmt.Sprintf("swm-synth-01:task-%02d", i)
		got, ok := h.Assign(expID, unit, 1798300000000000000)
		if !ok || got != beforeAssignments[unit] {
			t.Fatalf("sticky assignment drifted for %s: got=%+v want=%+v", unit, got, beforeAssignments[unit])
		}
	}
	if after := h.SnapshotAssignments(expID); len(after) != 50 {
		t.Fatalf("assignment count changed across handoff: %d != 50", len(after))
	}

	// Idempotent third call returns Reconciled=true with ZERO writes; conflicting identity fails closed.
	idem, err := coord.AdoptExistingExperiment(t.Context(), req)
	if err != nil || idem.Adopted || !idem.Reconciled || h.postCount != 1 {
		t.Fatalf("idempotent AdoptExistingExperiment failed: res=%+v err=%v postCount=%d", idem, err, h.postCount)
	}
	conflictReq := req
	conflictReq.RollbackRef = "tampered-ref"
	if _, err := coord.AdoptExistingExperiment(t.Context(), conflictReq); !errors.Is(err, ErrLaunchIdentityConflict) {
		t.Fatalf("conflicting re-handoff err = %v, want ErrLaunchIdentityConflict", err)
	}

	// LaunchExperiment MUST refuse to mix with an adopted study.
	if _, err := coord.LaunchExperiment(t.Context(), LaunchRequest{
		ExperimentID: expID, Campaign: "atlas-verify-1", NodeID: expID, FlagKey: "dual_google_verify_std",
		CandidateDigest: "c1", BaselineDigest: "b1", RollbackRef: "rb", Creator: "tatrix-supervisor", PolicyRev: "rev-t04-1",
		ControlDefaultOff: true, SmokeTested: true,
	}); !errors.Is(err, ErrLaunchIdentityConflict) {
		t.Fatalf("LaunchExperiment on adopted study err = %v, want ErrLaunchIdentityConflict", err)
	}

	// Resume managed evaluation on the adopted study: 50% -> 75% ramp executes cleanly!
	recRes, err := coord.ReconcileExperiment(t.Context(), expID, true)
	if err != nil {
		t.Fatalf("resumed ReconcileExperiment(adopted, true): %v", err)
	}
	if !recRes.Evaluated || recRes.Record.CurrentPct != 75 || recRes.Record.CurrentState != StateRunning {
		t.Fatalf("resumed adopted study did not ramp cleanly: %+v", recRes)
	}
	// Still ZERO fabricated StageRegistration after managed reconciliation!
	if _, hasFakeLaunch := recRes.Record.Receipts[StageRegistration]; hasFakeLaunch {
		t.Fatalf("ReconcileExperiment fabricated StageRegistration on adopted study: %+v", recRes.Record.Receipts)
	}
	// Verify all 50 pre-handoff units STILL retain their exact original arms after the ramp!
	for i := 0; i < 50; i++ {
		unit := fmt.Sprintf("swm-synth-01:task-%02d", i)
		got, ok := h.Assign(expID, unit, 1798400000000000000)
		if !ok || got != beforeAssignments[unit] {
			t.Fatalf("sticky assignment changed after managed ramp for %s: got=%+v want=%+v", unit, got, beforeAssignments[unit])
		}
	}

	// Verify FeedConsumer with adopted ledger: delayed product event (25% stage, epoch 2),
	// non-product filtering, stale-epoch flagging, shadow poll, and open-gap cursor hold!
	boolTrue := true
	h.mu.Lock()
	h.ignoreSourceParam = true
	h.events = []CompletionEvent{
		{Seq: 1, EventID: "e1", JobID: "swm-synth-01:task-01", SourceKind: SourceKindProduct, TerminalStatus: "accepted", TerminalGen: 1, RuntimeEpoch: 2, PrimaryExperimentID: expID, PrimaryArm: "treatment", HasExposure: true, ExposurePct: 25, QualityScore: 0.96, FirstPassAccepted: true, PlanningEvent: &boolTrue},
		{Seq: 2, EventID: "e2", JobID: "swm-synth-02:code-1", SourceKind: SourceKindCoding, TerminalStatus: "accepted", TerminalGen: 1, RuntimeEpoch: 2, PrimaryExperimentID: expID, PrimaryArm: "treatment", HasExposure: true, PlanningEvent: &boolTrue},
		{Seq: 3, EventID: "e3", JobID: "swm-synth-01:task-old-ep", SourceKind: SourceKindProduct, TerminalStatus: "accepted", TerminalGen: 1, RuntimeEpoch: 1, PrimaryExperimentID: expID, PrimaryArm: "control", HasExposure: true, QualityScore: 0.85, FirstPassAccepted: true, PlanningEvent: &boolTrue},
	}
	h.feedOpenGaps = 1
	h.mu.Unlock()

	consumer, err := NewFeedConsumer(FeedConsumerConfig{
		Client:   client,
		StateDir: stateDir,
		Ledger:   coord.Ledger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	// PollShadow reads without importing or advancing cursor.
	shadowRes, shadowObs, err := consumer.PollShadow(t.Context())
	if err != nil {
		t.Fatalf("PollShadow: %v", err)
	}
	if !shadowRes.ObserveOnly || shadowRes.FilteredCount != 1 || len(shadowObs) != 2 || shadowRes.EpochMismatchCount != 1 || !shadowRes.CursorHeldByGaps {
		t.Fatalf("unexpected PollShadow result: res=%+v obs=%d", shadowRes, len(shadowObs))
	}
	if !slices.Contains(shadowObs[1].MissingTelemetry, "runtime_epoch_mismatch") {
		t.Fatalf("stale-epoch observation not flagged: %+v", shadowObs[1].MissingTelemetry)
	}
	if cur, err := consumer.Cursor(); err != nil || cur.LastSeq != 0 {
		t.Fatalf("PollShadow mutated cursor: %+v err=%v", cur, err)
	}

	// PollOnce with open_gaps=1 holds cursor (does NOT advance LastSeq across unresolved gap).
	gapPoll, err := consumer.PollOnce(t.Context())
	if err != nil {
		t.Fatalf("PollOnce with open gaps: %v", err)
	}
	if !gapPoll.CursorHeldByGaps || gapPoll.OpenGaps != 1 || gapPoll.ImportedCount != 2 {
		t.Fatalf("expected CursorHeldByGaps=true with OpenGaps=1, got %+v", gapPoll)
	}
	if cur, err := consumer.Cursor(); err != nil || cur.LastSeq != 0 {
		t.Fatalf("cursor advanced across open gap: %+v err=%v", cur, err)
	}

	// Clear open gaps -> replay deduplicates safely in Tatrix and advances cursor to seq=3!
	h.mu.Lock()
	h.feedOpenGaps = 0
	h.mu.Unlock()
	cleanPoll, err := consumer.PollOnce(t.Context())
	if err != nil {
		t.Fatalf("PollOnce after gaps cleared: %v", err)
	}
	if cleanPoll.CursorHeldByGaps || cleanPoll.EndSeq != 3 || cleanPoll.ExperimentCounts[expID] != 2 {
		t.Fatalf("unexpected clean poll: %+v", cleanPoll)
	}
	if cur, err := consumer.Cursor(); err != nil || cur.LastSeq != 3 {
		t.Fatalf("cursor did not advance after gaps cleared: %+v err=%v", cur, err)
	}
}

func TestHandoffRemainsObserveOnlyWhenHostCannotGuaranteeExclusivity(t *testing.T) {
	const expID = "exp-dual-google-verify-std"

	makeBaseReq := func(h *syntheticManagedHarness) HandoffRequest {
		h.mu.Lock()
		delete(h.rawStatusJSON, expID)
		spec := *h.experiments[expID]
		h.mu.Unlock()
		return HandoffRequest{
			ExperimentID:              expID,
			Campaign:                  "atlas-verify-1",
			NodeID:                    expID,
			ExpectedPriorController:   "fari-schedule",
			PriorControllerConsentRef: "consent:fari-1",
			OperatorGrantRef:          "grant:op-1",
			RollbackOwner:             "oncall:wbeebe",
			RollbackRef:               "restore-frozen-reference",
			PinnedConfigDigest:        ConfigDigest(spec),
			PinnedRuntimeEpoch:        2,
			Creator:                   "tatrix-supervisor",
			PolicyRev:                 "rev-1",
		}
	}

	t.Run("no_exclusivity_boundary_configured", func(t *testing.T) {
		h := newSyntheticManagedHarness(t)
		h.seedT01ScheduledStudies()
		client, _ := NewClient(ClientConfig{BaseURL: h.URL(), Token: testAuthToken})
		coord, _ := NewRolloutCoordinator(RolloutCoordinatorConfig{
			Client:   client,
			StateDir: t.TempDir(),
			// Exclusivity intentionally nil!
		})
		res, err := coord.AdoptExistingExperiment(t.Context(), makeBaseReq(h))
		if !errors.Is(err, ErrHandoffExclusivityUnavailable) {
			t.Fatalf("err = %v, want ErrHandoffExclusivityUnavailable", err)
		}
		if res.OwnershipMode != OwnershipModeObserveOnly || res.Adopted || res.ExclusivityVerified {
			t.Fatalf("expected strict observe_only fallback, got %+v", res)
		}
		if h.postCount != 0 || h.pctCalls != 0 || h.stateCalls != 0 || h.evalApplyCount != 0 {
			t.Fatalf("mutations occurred without exclusivity: post=%d pct=%d state=%d eval=%d", h.postCount, h.pctCalls, h.stateCalls, h.evalApplyCount)
		}
		if _, err := coord.ReconcileExperiment(t.Context(), expID, true); !errors.Is(err, ErrExperimentUnowned) {
			t.Fatalf("unowned rejection weakened after observe_only fallback: %v", err)
		}
	})

	t.Run("quiesce_refused_by_host", func(t *testing.T) {
		h := newSyntheticManagedHarness(t)
		h.seedT01ScheduledStudies()
		excl := newSyntheticExclusivityController()
		excl.denyExclusivity = true
		client, _ := NewClient(ClientConfig{BaseURL: h.URL(), Token: testAuthToken})
		coord, _ := NewRolloutCoordinator(RolloutCoordinatorConfig{
			Client:      client,
			StateDir:    t.TempDir(),
			Exclusivity: excl,
		})
		res, err := coord.AdoptExistingExperiment(t.Context(), makeBaseReq(h))
		if !errors.Is(err, ErrHandoffExclusivityUnavailable) {
			t.Fatalf("err = %v, want ErrHandoffExclusivityUnavailable", err)
		}
		if res.OwnershipMode != OwnershipModeObserveOnly || res.Adopted || res.ExclusivityVerified {
			t.Fatalf("expected strict observe_only fallback when quiesce refused, got %+v", res)
		}
		if h.postCount != 0 || h.pctCalls != 0 || h.stateCalls != 0 {
			t.Fatalf("mutations occurred after refused quiesce: post=%d pct=%d state=%d", h.postCount, h.pctCalls, h.stateCalls)
		}
		ledger, _ := coord.Ledger().Load()
		if len(ledger.Records) != 0 || len(ledger.PendingHandoffs) != 0 {
			t.Fatalf("ledger polluted on refused quiesce: records=%d pending=%d", len(ledger.Records), len(ledger.PendingHandoffs))
		}
	})

	t.Run("post_handoff_traffic_mutation_rejected_on_readback", func(t *testing.T) {
		h := newSyntheticManagedHarness(t)
		h.seedT01ScheduledStudies()
		h.mutateOnUpsert = func(exp *ExperimentSpec, _ *ManagementPolicy) {
			exp.TreatmentPct = 75 // misbehaving host silently bumped traffic during handoff!
		}
		excl := newSyntheticExclusivityController()
		client, _ := NewClient(ClientConfig{BaseURL: h.URL(), Token: testAuthToken})
		coord, _ := NewRolloutCoordinator(RolloutCoordinatorConfig{
			Client:      client,
			StateDir:    t.TempDir(),
			Exclusivity: excl,
		})
		res, err := coord.AdoptExistingExperiment(t.Context(), makeBaseReq(h))
		if !errors.Is(err, ErrHandoffTrafficMutated) {
			t.Fatalf("err = %v, want ErrHandoffTrafficMutated", err)
		}
		if res.Adopted || res.TrafficUnchanged || res.OwnershipMode != OwnershipModeObserveOnly {
			t.Fatalf("expected observe_only rejection on traffic mutation, got %+v", res)
		}
		ledger, _ := coord.Ledger().Load()
		if len(ledger.Records) != 0 {
			t.Fatalf("ledger must not commit after traffic mutation; got %d records", len(ledger.Records))
		}
	})
}

func TestNegativeHandoffAndWriteGuardsStaleOwnerEpochStoppedMissingGrant(t *testing.T) {
	const expID = "exp-dual-google-verify-std"

	h := newSyntheticManagedHarness(t)
	h.seedT01ScheduledStudies()
	h.mu.Lock()
	delete(h.rawStatusJSON, expID)
	spec := *h.experiments[expID]
	h.mu.Unlock()
	pinnedDigest := ConfigDigest(spec)

	excl := newSyntheticExclusivityController()
	client, _ := NewClient(ClientConfig{BaseURL: h.URL(), Token: testAuthToken})
	coord, _ := NewRolloutCoordinator(RolloutCoordinatorConfig{
		Client:      client,
		StateDir:    t.TempDir(),
		Exclusivity: excl,
	})

	validReq := HandoffRequest{
		ExperimentID:              expID,
		Campaign:                  "atlas-verify-1",
		NodeID:                    expID,
		ExpectedPriorController:   "fari-schedule",
		PriorControllerConsentRef: "consent:fari-1",
		OperatorGrantRef:          "grant:op-1",
		RollbackOwner:             "oncall:wbeebe",
		RollbackRef:               "restore-frozen-reference",
		PinnedConfigDigest:        pinnedDigest,
		PinnedRuntimeEpoch:        2,
		Creator:                   "tatrix-supervisor",
		PolicyRev:                 "rev-1",
		EnableAutoGraduate:        true,
	}

	// 1. Missing grant fields block handoff before any HTTP calls.
	for _, tc := range []struct {
		name   string
		mutate func(*HandoffRequest)
	}{
		{"missing_operator_grant", func(r *HandoffRequest) { r.OperatorGrantRef = "" }},
		{"missing_prior_consent", func(r *HandoffRequest) { r.PriorControllerConsentRef = "" }},
		{"missing_rollback_owner", func(r *HandoffRequest) { r.RollbackOwner = "" }},
		{"missing_rollback_ref", func(r *HandoffRequest) { r.RollbackRef = "" }},
		{"missing_config_digest", func(r *HandoffRequest) { r.PinnedConfigDigest = "" }},
		{"zero_pinned_epoch", func(r *HandoffRequest) { r.PinnedRuntimeEpoch = 0 }},
	} {
		req := validReq
		tc.mutate(&req)
		if _, err := coord.AdoptExistingExperiment(t.Context(), req); !errors.Is(err, ErrHandoffGrantMissing) {
			t.Fatalf("%s: err = %v, want ErrHandoffGrantMissing", tc.name, err)
		}
	}

	// 2. Stale / mismatched owner blocks handoff.
	staleOwnerReq := validReq
	staleOwnerReq.ExpectedPriorController = "stale-other-controller"
	if _, err := coord.AdoptExistingExperiment(t.Context(), staleOwnerReq); !errors.Is(err, ErrHandoffOwnerMismatch) {
		t.Fatalf("stale owner err = %v, want ErrHandoffOwnerMismatch", err)
	}

	// 3. Stale runtime epoch blocks handoff.
	staleEpochReq := validReq
	staleEpochReq.PinnedRuntimeEpoch = 1
	if _, err := coord.AdoptExistingExperiment(t.Context(), staleEpochReq); !errors.Is(err, ErrHandoffEpochMismatch) {
		t.Fatalf("stale epoch err = %v, want ErrHandoffEpochMismatch", err)
	}

	// 4. Drifted config digest blocks handoff.
	driftedCfgReq := validReq
	driftedCfgReq.PinnedConfigDigest = "deadbeef"
	if _, err := coord.AdoptExistingExperiment(t.Context(), driftedCfgReq); !errors.Is(err, ErrHandoffConfigMismatch) {
		t.Fatalf("drifted config err = %v, want ErrHandoffConfigMismatch", err)
	}

	// 5. Stopped / quarantined experiment blocks handoff.
	stoppedReq := validReq
	stoppedReq.ExperimentID = "exp-3p-verifier-tiering"
	stoppedReq.NodeID = "exp-3p-verifier-tiering"
	stoppedReq.PinnedConfigDigest = ConfigDigest(*h.experiments["exp-3p-verifier-tiering"])
	if _, err := coord.AdoptExistingExperiment(t.Context(), stoppedReq); !errors.Is(err, ErrHandoffIneligible) {
		t.Fatalf("quarantined/killed study err = %v, want ErrHandoffIneligible", err)
	}

	// 6. Nonexistent study blocks handoff (must use separate new-launch path).
	missingReq := validReq
	missingReq.ExperimentID = "exp-does-not-exist"
	if _, err := coord.AdoptExistingExperiment(t.Context(), missingReq); !errors.Is(err, ErrHandoffIneligible) {
		t.Fatalf("missing study err = %v, want ErrHandoffIneligible", err)
	}

	// 7. Unreconciled open gaps and pending actions block handoff.
	h.mu.Lock()
	h.openGaps[expID] = 1
	h.mu.Unlock()
	if _, err := coord.AdoptExistingExperiment(t.Context(), validReq); !errors.Is(err, ErrHandoffPendingActionsUnreconciled) {
		t.Fatalf("open gaps err = %v, want ErrHandoffPendingActionsUnreconciled", err)
	}
	h.mu.Lock()
	h.openGaps[expID] = 0
	h.mu.Unlock()

	excl.pendingErr = errors.New("inflight_transition_pending")
	if _, err := coord.AdoptExistingExperiment(t.Context(), validReq); !errors.Is(err, ErrHandoffPendingActionsUnreconciled) {
		t.Fatalf("unreconciled pending action err = %v, want ErrHandoffPendingActionsUnreconciled", err)
	}
	excl.pendingErr = nil

	if h.postCount != 0 || h.pctCalls != 0 || h.stateCalls != 0 || h.evalApplyCount != 0 {
		t.Fatalf("negative handoff guards allowed mutations: post=%d pct=%d state=%d eval=%d", h.postCount, h.pctCalls, h.stateCalls, h.evalApplyCount)
	}

	// Now complete a valid handoff and verify post-handoff write guards block writes on
	// stale owner, missing exclusivity boundary, stale epoch, and stopped experiment!
	if _, err := coord.AdoptExistingExperiment(t.Context(), validReq); err != nil {
		t.Fatalf("valid AdoptExistingExperiment: %v", err)
	}

	// 8a. Stale owner / lost sole ownership blocks writes!
	excl.mu.Lock()
	origOwner := excl.soleOwners[expID]
	excl.soleOwners[expID] = struct {
		owner string
		token string
		epoch int64
	}{owner: "competing-controller", token: "other-token", epoch: 2}
	excl.mu.Unlock()
	if _, err := coord.ReconcileExperiment(t.Context(), expID, true); !errors.Is(err, ErrHandoffOwnerMismatch) {
		t.Fatalf("stale sole owner err = %v, want ErrHandoffOwnerMismatch", err)
	}
	if h.evalApplyCount != 0 {
		t.Fatalf("stale owner did not block Evaluate(apply=true): evalApplyCount=%d", h.evalApplyCount)
	}
	excl.mu.Lock()
	excl.soleOwners[expID] = origOwner
	excl.mu.Unlock()

	// 8b. Stale runtime epoch blocks writes!
	h.mu.Lock()
	h.currentEpoch.Epoch = 3
	h.mu.Unlock()
	if _, err := coord.ReconcileExperiment(t.Context(), expID, true); !errors.Is(err, ErrHandoffEpochMismatch) {
		t.Fatalf("stale runtime epoch err = %v, want ErrHandoffEpochMismatch", err)
	}
	if h.evalApplyCount != 0 {
		t.Fatalf("stale epoch did not block Evaluate(apply=true): evalApplyCount=%d", h.evalApplyCount)
	}
	h.mu.Lock()
	h.currentEpoch.Epoch = 2
	h.mu.Unlock()

	// 8c. Stopped (paused) adopted experiment blocks mutating Evaluate(apply=true) writes!
	h.mu.Lock()
	h.experiments[expID].State = StatePaused
	h.mu.Unlock()
	pausedRes, err := coord.ReconcileExperiment(t.Context(), expID, true)
	if err != nil {
		t.Fatalf("ReconcileExperiment(paused adopted): %v", err)
	}
	if pausedRes.Evaluated || h.evalApplyCount != 0 {
		t.Fatalf("stopped/paused adopted experiment executed write: evaluated=%v evalApplyCount=%d", pausedRes.Evaluated, h.evalApplyCount)
	}
	h.mu.Lock()
	h.experiments[expID].State = StateRunning
	h.mu.Unlock()

	// 8d. Coordinator restarted WITHOUT exclusivity boundary blocks writes on adopted study!
	coordNoExcl, _ := NewRolloutCoordinator(RolloutCoordinatorConfig{
		Client:   client,
		StateDir: coord.stateDir,
	})
	if _, err := coordNoExcl.ReconcileExperiment(t.Context(), expID, true); !errors.Is(err, ErrHandoffExclusivityUnavailable) {
		t.Fatalf("restarted coordinator without exclusivity err = %v, want ErrHandoffExclusivityUnavailable", err)
	}
	if h.evalApplyCount != 0 {
		t.Fatalf("coordinator without exclusivity allowed apply write: evalApplyCount=%d", h.evalApplyCount)
	}

	// 8e. Missing grant in corrupted ledger record blocks writes with ErrExperimentUnowned!
	rec, ok, err := coord.Ledger().Get(expID)
	if err != nil || !ok {
		t.Fatalf("ledger.Get: ok=%v err=%v", ok, err)
	}
	rec.Handoff.OperatorGrantRef = ""
	if err := coord.Ledger().Put(rec); err != nil {
		t.Fatal(err)
	}
	if _, err := coord.ReconcileExperiment(t.Context(), expID, true); !errors.Is(err, ErrExperimentUnowned) {
		t.Fatalf("missing grant in adopted record err = %v, want ErrExperimentUnowned", err)
	}
	if h.evalApplyCount != 0 {
		t.Fatalf("missing grant allowed apply write: evalApplyCount=%d", h.evalApplyCount)
	}
}

func TestSeparateStagedNewLaunchPathPausedZeroReadBackThenAuthorizedRamp(t *testing.T) {
	h := newSyntheticManagedHarness(t)
	h.seedT01ScheduledStudies()

	client, err := NewClient(ClientConfig{BaseURL: h.URL(), Token: testAuthToken})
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

	newReq := NewLaunchRequest{
		LaunchRequest: LaunchRequest{
			Campaign:          "atlas-new-1",
			NodeID:            "cand-new-1",
			FlagKey:           "tatrix.new_candidate_v1",
			Layer:             "new_layer",
			LayerMode:         "orthogonal",
			PrimaryMetric:     "wtu_consumed_est",
			HypothesisVersion: 1,
			CandidateDigest:   "sha256:cand-new-1",
			BaselineDigest:    "sha256:base-v2",
			RollbackRef:       "revert:cand-new-1",
			Creator:           "tatrix-supervisor",
			PolicyRev:         "rev-new-1",
			ControlDefaultOff: true,
			SmokeTested:       true,
			RampSteps:         []int{10, 25, 50, 75, 100},
			MaxTrials:         400,
			MaxCostUSD:        40.0,
			MaxDurationSec:    86400,
		},
		LaunchGrantRef: "grant:new-launch-1",
	}

	// 1. Missing launch grant blocks staging with ZERO HTTP calls.
	noGrant := newReq
	noGrant.LaunchGrantRef = ""
	if _, err := coord.StageNewExperiment(t.Context(), noGrant); !errors.Is(err, ErrLaunchGrantMissing) {
		t.Fatalf("StageNewExperiment without grant err = %v, want ErrLaunchGrantMissing", err)
	}

	// 2. Staging against an existing unowned study ID MUST be rejected (use explicit handoff instead).
	existingReq := newReq
	existingReq.ExperimentID = "exp-dual-google-verify-std"
	if _, err := coord.StageNewExperiment(t.Context(), existingReq); !errors.Is(err, ErrExperimentUnowned) {
		t.Fatalf("StageNewExperiment on existing study err = %v, want ErrExperimentUnowned", err)
	}

	// 3. Activation BEFORE paused/0% staging read-back MUST fail closed.
	expID := ExperimentKey(newReq.Campaign, newReq.NodeID, newReq.HypothesisVersion, newReq.CandidateDigest, newReq.BaselineDigest)
	if _, err := coord.ActivateStagedExperiment(t.Context(), ActivateStagedRequest{
		ExperimentID:   expID,
		LaunchGrantRef: newReq.LaunchGrantRef,
	}); !errors.Is(err, ErrStagePrerequisiteMissing) {
		t.Fatalf("ActivateStagedExperiment before staging err = %v, want ErrStagePrerequisiteMissing", err)
	}

	// 4. StageNewExperiment creates PAUSED at 0% + verifies via read-back GET, issuing ZERO /pct or /state calls!
	staged, err := coord.StageNewExperiment(t.Context(), newReq)
	if err != nil {
		t.Fatalf("StageNewExperiment: %v", err)
	}
	if !staged.Created || staged.Reconciled || !staged.VerifiedReadBack || staged.StagedState != StatePaused || staged.StagedPct != 0 || staged.OwnershipMode != OwnershipModeNewStagedLaunch {
		t.Fatalf("unexpected staged result: %+v", staged)
	}
	if h.postCount != 1 || h.pctCalls != 0 || h.stateCalls != 0 {
		t.Fatalf("staging activated traffic prematurely: post=%d pct=%d state=%d", h.postCount, h.pctCalls, h.stateCalls)
	}
	if ledger, _ := coord.Ledger().Load(); len(ledger.Records) != 0 || !ledger.PendingLaunches[expID].StagedVerified {
		t.Fatalf("expected 0 confirmed records and StagedVerified=true pending intent, got records=%d pending=%+v", len(ledger.Records), ledger.PendingLaunches[expID])
	}

	// Idempotent re-stage reconciles without duplicate POST!
	stagedAgain, err := coord.StageNewExperiment(t.Context(), newReq)
	if err != nil || stagedAgain.Created || !stagedAgain.Reconciled || h.postCount != 1 {
		t.Fatalf("idempotent re-stage failed: res=%+v err=%v postCount=%d", stagedAgain, err, h.postCount)
	}

	// 5. Negative activation guards (wrong grant, drifted digest, stale epoch, bad pct) block writes!
	if _, err := coord.ActivateStagedExperiment(t.Context(), ActivateStagedRequest{
		ExperimentID:   expID,
		LaunchGrantRef: "wrong-grant",
	}); !errors.Is(err, ErrLaunchGrantMissing) {
		t.Fatalf("wrong grant err = %v, want ErrLaunchGrantMissing", err)
	}
	if _, err := coord.ActivateStagedExperiment(t.Context(), ActivateStagedRequest{
		ExperimentID:         expID,
		LaunchGrantRef:       newReq.LaunchGrantRef,
		ExpectedConfigDigest: "wrong-digest",
	}); !errors.Is(err, ErrConfigVerificationFailed) {
		t.Fatalf("wrong digest err = %v, want ErrConfigVerificationFailed", err)
	}
	if _, err := coord.ActivateStagedExperiment(t.Context(), ActivateStagedRequest{
		ExperimentID:         expID,
		LaunchGrantRef:       newReq.LaunchGrantRef,
		ExpectedRuntimeEpoch: 99,
	}); !errors.Is(err, ErrHandoffEpochMismatch) {
		t.Fatalf("stale epoch on activation err = %v, want ErrHandoffEpochMismatch", err)
	}
	if _, err := coord.ActivateStagedExperiment(t.Context(), ActivateStagedRequest{
		ExperimentID:   expID,
		LaunchGrantRef: newReq.LaunchGrantRef,
		InitialPct:     15, // not in [10,25,50,75,100]
	}); !errors.Is(err, ErrConfigVerificationFailed) {
		t.Fatalf("invalid initial_pct err = %v, want ErrConfigVerificationFailed", err)
	}
	if h.pctCalls != 0 || h.stateCalls != 0 {
		t.Fatalf("blocked activation mutated traffic: pct=%d state=%d", h.pctCalls, h.stateCalls)
	}

	// 6. Authorized activation moves paused/0% -> 10% running, verifies read-back, and commits StageRegistration!
	activated, err := coord.ActivateStagedExperiment(t.Context(), ActivateStagedRequest{
		ExperimentID:         expID,
		LaunchGrantRef:       newReq.LaunchGrantRef,
		ExpectedConfigDigest: staged.ConfigDigest,
		ExpectedRuntimeEpoch: staged.RuntimeEpoch,
		InitialPct:           10,
	})
	if err != nil {
		t.Fatalf("ActivateStagedExperiment: %v", err)
	}
	if activated.Record.CurrentState != StateRunning || activated.Record.CurrentPct != 10 || activated.Record.AcquisitionMode != AcquisitionModeLaunch || activated.Record.LaunchGrantRef != newReq.LaunchGrantRef || !activated.Record.IsLaunchedByTatrix() {
		t.Fatalf("unexpected activated record: %+v", activated.Record)
	}
	if _, hasHandoff := activated.Record.Receipts[StageOwnershipHandoff]; hasHandoff {
		t.Fatalf("new launch should not carry StageOwnershipHandoff: %+v", activated.Record.Receipts)
	}

	// 7. Authorized isolated test ramp 10 -> 25 -> 50 -> 75 -> 100 works cleanly on the activated study!
	for _, nextPct := range []int{25, 50, 75, 100} {
		h.mu.Lock()
		h.evaluations[expID] = &ExperimentEvaluation{
			ExperimentID: expID, FlagKey: newReq.FlagKey, PrimaryMetric: newReq.PrimaryMetric,
			Action: "ramp_up", FromState: StateRunning, ToState: StateRunning,
			FromPct: h.experiments[expID].TreatmentPct, ToPct: nextPct, Reason: "isolated_test_ramp",
		}
		h.mu.Unlock()
		rr, err := coord.ReconcileExperiment(t.Context(), expID, true)
		if err != nil || rr.Record.CurrentPct != nextPct {
			t.Fatalf("ramp to %d%% failed: res=%+v err=%v", nextPct, rr, err)
		}
	}
	finalRec, ok, err := coord.Ledger().Get(expID)
	if err != nil || !ok || !finalRec.VerifiedLifecycleStages()[StageTrafficRamp] {
		t.Fatalf("expected traffic_ramp confirmed at 100%%, got rec=%+v ok=%v err=%v", finalRec, ok, err)
	}

	// 8. Stopped/killed staged study blocks activation fail-closed.
	stoppedReq := newReq
	stoppedReq.NodeID = "cand-stopped-before-activate"
	stoppedStaged, err := coord.StageNewExperiment(t.Context(), stoppedReq)
	if err != nil {
		t.Fatalf("stage stopped test study: %v", err)
	}
	h.mu.Lock()
	h.experiments[stoppedStaged.ExperimentID].State = StateKilled
	h.mu.Unlock()
	if _, err := coord.ActivateStagedExperiment(t.Context(), ActivateStagedRequest{
		ExperimentID:   stoppedStaged.ExperimentID,
		LaunchGrantRef: stoppedReq.LaunchGrantRef,
	}); !errors.Is(err, ErrExperimentTerminated) {
		t.Fatalf("activating killed staged study err = %v, want ErrExperimentTerminated", err)
	}
}

func TestFari5OwnershipPolicyDecisionTables(t *testing.T) {
	// Verify compiled Fari 5 classify_handoff codes.
	for _, tc := range []struct {
		name                                                          string
		grant, notQ, active, noGaps, epoch, cfg, owner, pend, exclOK  bool
		want                                                          uint8
	}{
		{"allow", true, true, true, true, true, true, true, true, true, 0},
		{"missing_grant", false, true, true, true, true, true, true, true, true, 1},
		{"quarantined", true, false, true, true, true, true, true, true, true, 2},
		{"stopped", true, true, false, true, true, true, true, true, true, 2},
		{"epoch_mismatch", true, true, true, true, false, true, true, true, true, 4},
		{"config_mismatch", true, true, true, true, true, false, true, true, true, 5},
		{"owner_mismatch", true, true, true, true, true, true, false, true, true, 6},
		{"open_gaps", true, true, true, false, true, true, true, true, true, 3},
		{"pending_unreconciled", true, true, true, true, true, true, true, false, true, 3},
		{"observe_only_no_exclusivity", true, true, true, true, true, true, true, true, false, 7},
	} {
		got, err := ownership.TryClassifyHandoff(tc.grant, tc.notQ, tc.active, tc.noGaps, tc.epoch, tc.cfg, tc.owner, tc.pend, tc.exclOK)
		if err != nil || got != tc.want {
			t.Fatalf("TryClassifyHandoff(%s) = (%d, %v), want (%d, nil)", tc.name, got, err, tc.want)
		}
	}

	// Verify compiled Fari 5 authorize_managed_write codes.
	for _, tc := range []struct {
		name                                                     string
		owned, handoff, grant, excl, active, epoch, cfg, policy  bool
		want                                                     uint8
	}{
		{"allow_launch", true, false, true, true, true, true, true, true, 0},
		{"allow_handoff", true, true, true, true, true, true, true, true, 0},
		{"unowned", false, false, true, true, true, true, true, true, 1},
		{"missing_grant", true, true, false, true, true, true, true, true, 2},
		{"lost_exclusivity", true, true, true, false, true, true, true, true, 3},
		{"stale_epoch", true, true, true, true, true, false, true, true, 5},
		{"config_drift", true, true, true, true, true, true, false, true, 6},
		{"stopped_inactive", true, true, true, true, false, true, true, true, 4},
	} {
		got, err := ownership.TryAuthorizeManagedWrite(tc.owned, tc.handoff, tc.grant, tc.excl, tc.active, tc.epoch, tc.cfg, tc.policy)
		if err != nil || got != tc.want {
			t.Fatalf("TryAuthorizeManagedWrite(%s) = (%d, %v), want (%d, nil)", tc.name, got, err, tc.want)
		}
	}

	// Verify compiled Fari 5 classify_shadow codes.
	for _, tc := range []struct {
		name                                         string
		consistent, harm, gaps, stopped, owned, mut  bool
		want                                         uint8
	}{
		{"inconsistent", false, false, false, false, false, false, 0},
		{"open_gaps", true, false, true, false, true, true, 0},
		{"harm", true, true, false, false, false, true, 1},
		{"stopped", true, false, false, true, false, false, 2},
		{"unowned_observe_only", true, false, false, false, false, true, 3},
		{"owned_advance", true, false, false, false, true, true, 4},
		{"owned_hold", true, false, false, false, true, false, 5},
	} {
		got, err := ownership.TryClassifyShadow(tc.consistent, tc.harm, tc.gaps, tc.stopped, tc.owned, tc.mut)
		if err != nil || got != tc.want {
			t.Fatalf("TryClassifyShadow(%s) = (%d, %v), want (%d, nil)", tc.name, got, err, tc.want)
		}
	}
}
