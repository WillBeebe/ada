package adacli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	tatrixadapter "github.com/WillBeebe/ada/adapters/tatrix"
	"github.com/WillBeebe/ada/tatrix"
	"github.com/WillBeebe/mater"
)

const (
	defaultNectereRunner       = "ada07"
	runnerNectereOffline       = "nectere-offline"
	defaultNectereSpendCapUSD  = 0.0 // 0 = no synthetic USD cap for in-Nectere feature-flag runs
	defaultNectereMaxLive      = 2
	defaultNectereMaxShards    = 2
	defaultNecterePollInterval = 2 * time.Second
	millicentsPerUSD           = 100_000.0
)

type trackedBool struct {
	val *bool
	set *bool
}

func (t trackedBool) String() string {
	if t.val == nil {
		return "false"
	}
	return strconv.FormatBool(*t.val)
}

func (t trackedBool) Set(s string) error {
	v, err := strconv.ParseBool(s)
	if err != nil {
		return err
	}
	*t.val = v
	if t.set != nil {
		*t.set = true
	}
	return nil
}

func (t trackedBool) IsBoolFlag() bool { return true }

type numericFlag interface{ ~int | ~int64 | ~float64 }

type trackedNum[T numericFlag] struct {
	val *T
	set *bool
	def T
}

func (t trackedNum[T]) String() string {
	v := t.def
	if t.val != nil && ((t.set != nil && *t.set) || *t.val != 0) {
		v = *t.val
	}
	return fmt.Sprint(v)
}

func (t trackedNum[T]) Set(s string) error {
	var v T
	switch any(v).(type) {
	case int:
		parsed, err := strconv.Atoi(s)
		if err != nil {
			return err
		}
		v = T(parsed)
	case int64:
		parsed, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return err
		}
		v = T(parsed)
	case float64:
		parsed, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return err
		}
		v = T(parsed)
	}
	*t.val = v
	if t.set != nil {
		*t.set = true
	}
	return nil
}

type (
	trackedInt     = trackedNum[int]
	trackedInt64   = trackedNum[int64]
	trackedFloat64 = trackedNum[float64]
)

type nectereInitSummary struct {
	Mode          string                  `json:"mode"`
	Operation     string                  `json:"operation"`
	StateDir      string                  `json:"state_dir"`
	SourceKind    string                  `json:"source_kind"`
	AtlasLivePath string                  `json:"atlas_live_path"`
	PlannedShards []string                `json:"planned_shards"`
	Portfolio     tatrix.PortfolioState   `json:"portfolio"`
	AtlasSummary  tatrix.AtlasLiveSummary `json:"atlas_summary"`
}

type nectereShardTickSummary struct {
	Campaign         string                          `json:"campaign"`
	Poll             tatrixadapter.PollResult        `json:"poll"`
	FreezeVerified   []string                        `json:"freeze_verified,omitempty"`
	Reconciles       []tatrixadapter.ReconcileResult `json:"reconciles,omitempty"`
	AdvisorDecisions []tatrix.AdvisorDecision        `json:"advisor_decisions,omitempty"`
}

type nectereLaunchedSummary struct {
	Campaign     string `json:"campaign"`
	NodeID       string `json:"node_id"`
	ExperimentID string `json:"experiment_id"`
	FlagKey      string `json:"flag_key"`
	Layer        string `json:"layer"`
	LayerMode    string `json:"layer_mode"`
	TreatmentPct int    `json:"treatment_pct"`
	State        string `json:"state"`
}

type nectereTickSummary struct {
	Mode                     string                    `json:"mode"`
	Operation                string                    `json:"operation"`
	RunMode                  string                    `json:"run_mode"`
	SourceKind               string                    `json:"source_kind"`
	ApplyRollouts            bool                      `json:"apply_rollouts"`
	SoakSec                  int64                     `json:"soak_sec"`
	CurrentEpoch             int64                     `json:"current_epoch"`
	ActiveLiveCount          int                       `json:"active_live_count"`
	ObservationalExperiments []string                  `json:"observational_experiments,omitempty"`
	ActivatedShards          []string                  `json:"activated_shards,omitempty"`
	Shards                   []nectereShardTickSummary `json:"shards,omitempty"`
	Launched                 *nectereLaunchedSummary   `json:"launched,omitempty"`
	LaunchBlockedReason      string                    `json:"launch_blocked_reason,omitempty"`
	AtlasLivePath            string                    `json:"atlas_live_path"`
	AtlasSummary             tatrix.AtlasLiveSummary   `json:"atlas_summary"`
}

func nowFunc(opts tatrixCLIOptions) func() time.Time {
	if opts.Now != nil {
		return opts.Now
	}
	return func() time.Time { return time.Now().UTC() }
}

func resolveNectereSourceKind(raw string) (string, error) {
	sk := strings.ToLower(strings.TrimSpace(raw))
	if sk == "" {
		sk = tatrixadapter.SourceKindCoding
	}
	if !tatrixadapter.IsAllowedSourceKind(sk, sk) {
		return "", fmt.Errorf("tatrix: disallowed -source-kind %q (allow product|coding; always reject eval|doc|tatrix_self)", raw)
	}
	return sk, nil
}

func effectiveSpendCapUSD(opts tatrixCLIOptions) (float64, error) {
	v := opts.SpendCapUSD
	if !opts.spendCapSet && v == 0 {
		v = defaultNectereSpendCapUSD
	}
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0, fmt.Errorf("tatrix: -spend-cap-usd must be >= 0, got %v", v)
	}
	return v, nil
}

func effectivePositiveInt(flagName string, val int, isSet bool, def int) (int, error) {
	if !isSet && val == 0 {
		val = def
	}
	if val <= 0 {
		return 0, fmt.Errorf("tatrix: %s must be > 0, got %d", flagName, val)
	}
	return val, nil
}

func effectiveSoakSec(opts tatrixCLIOptions) (int64, error) {
	v := opts.SoakSec
	if !opts.soakSecSet && v == 0 {
		v = tatrixadapter.DefaultNectereMinSoakSec
	}
	if v < 0 {
		return 0, fmt.Errorf("tatrix: -soak-sec must be >= 0, got %d", v)
	}
	return v, nil
}

func effectiveNectereOnce(opts tatrixCLIOptions) bool {
	if opts.onceSet {
		return opts.Once
	}
	if opts.Once {
		return true
	}
	return true
}

func buildNectereOfflineTrial(replayManifest, stateDir string) (string, tatrix.Trial, error) {
	if strings.TrimSpace(stateDir) == "" {
		return "", nil, errors.New("tatrix: -state-dir required for -runner=nectere-offline")
	}
	if strings.TrimSpace(replayManifest) == "" {
		return "", nil, errors.New("tatrix: -replay-manifest required for -runner=nectere-offline")
	}
	specs, err := tatrixadapter.LoadOfflineReplayManifest(replayManifest)
	if err != nil {
		return "", nil, err
	}
	return tatrixadapter.NewOfflineNectereTrial(specs, filepath.Join(stateDir, "offline_runs"))
}

func loadBindingsFile(path string) (map[string]tatrix.FlagBinding, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("tatrix nectere-init: read -bindings: %w", err)
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, errors.New("tatrix nectere-init: -bindings file is empty")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	var parsed map[string]tatrix.FlagBinding
	if err := dec.Decode(&parsed); err != nil {
		return nil, fmt.Errorf("tatrix nectere-init: decode -bindings: %w", err)
	}
	if dec.Decode(new(any)) != io.EOF {
		return nil, errors.New("tatrix nectere-init: trailing JSON in -bindings")
	}
	if len(parsed) == 0 {
		return nil, errors.New("tatrix nectere-init: -bindings must contain at least one binding")
	}
	out := make(map[string]tatrix.FlagBinding, len(parsed))
	for k, b := range parsed {
		if strings.TrimSpace(b.NodeID) == "" {
			b.NodeID = k
		}
		out[k] = b
	}
	return out, nil
}

func shardStateDir(shard *tatrix.ShardEntry, rootDir string) string {
	if strings.TrimSpace(shard.StateDir) != "" {
		return shard.StateDir
	}
	d := filepath.Join(rootDir, "shards", shard.Campaign, "state")
	shard.StateDir = d
	return d
}

func applySafeInitPolicy(seedPol *tatrix.StandingAuthorization, limits tatrix.PortfolioLimits) tatrix.StandingAuthorization {
	pol := tatrix.DefaultStandingAuthorization("ada-tatrix")
	if seedPol != nil {
		if seedPol.Origin != "" {
			pol.Origin = seedPol.Origin
		}
		if seedPol.Creator != "" {
			pol.Creator = seedPol.Creator
		}
		if seedPol.PolicyRev > 0 {
			pol.PolicyRev = seedPol.PolicyRev
		}
		if seedPol.MaxOpenNodes > 0 {
			pol.MaxOpenNodes = seedPol.MaxOpenNodes
		}
		if seedPol.MaxDepth > 0 {
			pol.MaxDepth = seedPol.MaxDepth
		}
		if seedPol.MaxTotalBudgetSlots > 0 {
			pol.MaxTotalBudgetSlots = seedPol.MaxTotalBudgetSlots
		}
		pol.AllowParallelTrials = seedPol.AllowParallelTrials
		if len(seedPol.QuarantinedTreatments) > 0 {
			pol.QuarantinedTreatments = maps.Clone(seedPol.QuarantinedTreatments)
		}
		if len(seedPol.QuarantinedFingerprints) > 0 {
			pol.QuarantinedFingerprints = maps.Clone(seedPol.QuarantinedFingerprints)
		}
	}
	pol.AllowOffline = true
	pol.AllowCanary = false
	pol.AllowProduction = false // Seed stays non-production until -apply-rollouts=true.
	pol.AllowRollback = true
	pol.DataPermitted = true
	pol.RollbackRequired = true
	// Keep DefaultStandingAuthorization's positive ceiling when CampaignSpendCeilingMillicents == 0
	// (decoupled synthetic USD cap for in-Nectere feature-flag runs) because gate.fari requires a
	// positive ceiling for 1-millicent sentinel costs and future delegated/external spend.
	if limits.CampaignSpendCeilingMillicents > 0 {
		pol.SharedSpendCeilingMillicents = limits.CampaignSpendCeilingMillicents
	}
	conc := max(limits.MaxConcurrentLive, limits.MaxConcurrentOffline, 1)
	pol.SharedConcurrencyCeiling = uint32(conc)
	return pol
}

func planShard(ctx context.Context, shard *tatrix.ShardEntry, opts tatrixCLIOptions, limits tatrix.PortfolioLimits) (tatrix.Report, error) {
	g, err := decodeGraphFile(shard.File)
	if err != nil {
		return tatrix.Report{}, fmt.Errorf("tatrix: decode shard %s: %w", shard.Campaign, err)
	}
	pol := applySafeInitPolicy(g.Policy, limits)
	g.Policy = &pol
	evalPin := strings.TrimSpace(opts.EvaluatorPin)
	if evalPin == "" {
		fp, err := filePin(shard.File)
		if err != nil {
			return tatrix.Report{}, fmt.Errorf("tatrix: pin shard %s: %w", shard.Campaign, err)
		}
		evalPin = mater.TupleDigest("ada.tatrix.plan/v1", fp)
	}
	return tatrix.Plan(ctx, shardStateDir(shard, opts.StateDir), g, evalPin, tatrix.RunOptions{
		SortBy:   opts.SortBy,
		SortDesc: opts.SortDesc,
	})
}

func activateReadyShards(ctx context.Context, p *tatrix.PortfolioState, opts tatrixCLIOptions) ([]string, error) {
	var activated []string
	// Ensure any already-active shard missing durable state gets planned too.
	for i := range p.Shards {
		if p.Shards[i].State != tatrix.ShardStateActive {
			continue
		}
		dir := shardStateDir(&p.Shards[i], opts.StateDir)
		if _, err := os.Stat(filepath.Join(dir, "tatrix_state.json")); os.IsNotExist(err) {
			rep, err := planShard(ctx, &p.Shards[i], opts, p.Limits)
			if err != nil {
				return nil, err
			}
			p.RefreshShardSummary(i, rep)
		}
	}
	ready := p.NextReadyShards(p.Limits.MaxActiveShards)
	for _, idx := range ready {
		rep, err := planShard(ctx, &p.Shards[idx], opts, p.Limits)
		if err != nil {
			return nil, err
		}
		p.Shards[idx].State = tatrix.ShardStateActive
		p.RefreshShardSummary(idx, rep)
		activated = append(activated, p.Shards[idx].Campaign)
	}
	return activated, nil
}

// runNectereInit seeds portfolio.json, plans wave-1 shard(s) safely with
// allow_production=false, and writes initial atlas-live.json without Nectere network calls.
func runNectereInit(ctx context.Context, out io.Writer, opts tatrixCLIOptions) error {
	stateDir := strings.TrimSpace(opts.StateDir)
	if stateDir == "" {
		return errors.New("tatrix nectere-init: -state-dir is required")
	}
	opts.StateDir = stateDir
	seedPath := strings.TrimSpace(opts.SeedAtlas)
	if seedPath == "" {
		return errors.New("tatrix nectere-init: -seed-atlas is required")
	}
	sourceKind, err := resolveNectereSourceKind(opts.SourceKind)
	if err != nil {
		return err
	}
	spendCapUSD, err := effectiveSpendCapUSD(opts)
	if err != nil {
		return err
	}
	maxLive, err := effectivePositiveInt("-max-live", opts.MaxLive, opts.maxLiveSet, defaultNectereMaxLive)
	if err != nil {
		return err
	}
	maxShards, err := effectivePositiveInt("-max-active-shards", opts.MaxActiveShards, opts.maxShardsSet, defaultNectereMaxShards)
	if err != nil {
		return err
	}

	limits := tatrix.DefaultPortfolioLimits()
	limits.MaxActiveShards = maxShards
	limits.MaxConcurrentLive = maxLive
	limits.MaxLaunchesPer24h = 1
	limits.CampaignSpendCeilingMillicents = uint64(math.Round(spendCapUSD * millicentsPerUSD))

	var bindings map[string]tatrix.FlagBinding
	if strings.TrimSpace(opts.BindingsPath) != "" {
		bindings, err = loadBindingsFile(opts.BindingsPath)
		if err != nil {
			return err
		}
	} else {
		bindings = tatrix.DefaultNectereFlagBindings()
	}

	now := nowFunc(opts)().UTC()
	p, err := tatrix.SeedPortfolio(stateDir, seedPath, limits, bindings, now)
	if err != nil {
		return fmt.Errorf("tatrix nectere-init: %w", err)
	}
	plannedShards, err := activateReadyShards(ctx, &p, opts)
	if err != nil {
		return fmt.Errorf("tatrix nectere-init: %w", err)
	}

	reports, seedNodeIDs, rollouts := collectPortfolioArtifacts(ctx, &p, stateDir, opts, nil, nil, nil, tatrixadapter.DefaultNectereMinSoakSec, now)
	snap := tatrix.BuildAtlasLiveSnapshot(p, reports, rollouts, tatrix.AtlasModeDryRun, 0, now, seedNodeIDs)
	atlasLivePath := filepath.Join(stateDir, "atlas-live.json")
	if err := tatrix.WriteAtlasLiveSnapshot(atlasLivePath, snap); err != nil {
		return fmt.Errorf("tatrix nectere-init: write atlas-live.json: %w", err)
	}
	if err := tatrix.SavePortfolio(stateDir, p); err != nil {
		return fmt.Errorf("tatrix nectere-init: save portfolio: %w", err)
	}

	return json.NewEncoder(out).Encode(nectereInitSummary{
		Mode:          "tatrix",
		Operation:     "nectere-init",
		StateDir:      stateDir,
		SourceKind:    sourceKind,
		AtlasLivePath: atlasLivePath,
		PlannedShards: plannedShards,
		Portfolio:     p,
		AtlasSummary:  snap.Summary,
	})
}

func runNectereTick(ctx context.Context, out io.Writer, opts tatrixCLIOptions) error {
	once := effectiveNectereOnce(opts)
	if once {
		return runNectereTickOnce(ctx, out, opts)
	}
	interval := opts.PollInterval
	if interval <= 0 {
		interval = defaultNecterePollInterval
	}
	for {
		if err := runNectereTickOnce(ctx, out, opts); err != nil {
			if errors.Is(err, context.Canceled) && ctx.Err() != nil {
				return nil
			}
			return err
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}

func runNectereTickOnce(ctx context.Context, out io.Writer, opts tatrixCLIOptions) error {
	stateDir := strings.TrimSpace(opts.StateDir)
	if stateDir == "" {
		return errors.New("tatrix nectere-tick: -state-dir is required")
	}
	opts.StateDir = stateDir
	sourceKind, err := resolveNectereSourceKind(opts.SourceKind)
	if err != nil {
		return err
	}
	soakSec, err := effectiveSoakSec(opts)
	if err != nil {
		return err
	}
	spendCapUSD, err := effectiveSpendCapUSD(opts)
	if err != nil {
		return err
	}
	userExpMap, err := parseExpNodeMap(opts.ExpNodeMap)
	if err != nil {
		return err
	}

	client, err := tatrixadapter.NewClient(tatrixadapter.ClientConfig{
		BaseURL: opts.NectereURL,
		Token:   resolveNectereToken(opts.NectereToken),
	})
	if err != nil {
		return err
	}
	p, err := tatrix.LoadPortfolio(stateDir)
	if err != nil {
		return fmt.Errorf("tatrix nectere-tick: %w", err)
	}
	if !opts.spendCapSet && p.Limits.CampaignSpendCeilingMillicents > 0 {
		spendCapUSD = float64(p.Limits.CampaignSpendCeilingMillicents) / millicentsPerUSD
	}
	nowFn := nowFunc(opts)
	now := nowFn().UTC()

	listed, err := client.ListExperiments(ctx, "", "", "")
	if err != nil {
		return fmt.Errorf("tatrix nectere-tick: list experiments: %w", err)
	}
	activated, err := activateReadyShards(ctx, &p, opts)
	if err != nil {
		return fmt.Errorf("tatrix nectere-tick: %w", err)
	}

	var (
		shardSummaries []nectereShardTickSummary
		allReconciles  []tatrixadapter.ReconcileResult
	)
	for i := range p.Shards {
		if p.Shards[i].State != tatrix.ShardStateActive {
			continue
		}
		shardDir := shardStateDir(&p.Shards[i], stateDir)
		ledger, err := tatrixadapter.NewRolloutLedgerStore(shardDir)
		if err != nil {
			return err
		}
		ledgerState, err := ledger.Load()
		if err != nil {
			return err
		}
		g, err := decodeGraphFile(p.Shards[i].File)
		if err != nil {
			return err
		}
		shardNodes := make(map[string]bool, len(g.Nodes))
		for _, n := range g.Nodes {
			shardNodes[n.ID] = true
		}

		expToNode, flagToNode := buildShardMappings(p, p.Shards[i].Campaign, shardNodes, ledgerState, userExpMap)
		defaultNode := ""
		if shardNodes[opts.DefaultNode] {
			defaultNode = opts.DefaultNode
		}
		nodeStartedAt := buildNodeStartedAt(p, p.Shards[i].Campaign, ledgerState, listed.Experiments, shardNodes)
		advisor := tatrix.NectereEvolutionAdvisor{
			MinSoakSec:    soakSec,
			Now:           nowFn,
			NodeStartedAt: nodeStartedAt,
		}

		consumer, err := tatrixadapter.NewFeedConsumer(tatrixadapter.FeedConsumerConfig{
			Client:            client,
			StateDir:          shardDir,
			CursorName:        firstNonEmpty(opts.CursorName, "nectere-"+p.Shards[i].Campaign),
			ExperimentID:      opts.ExperimentID,
			AllowedSourceKind: sourceKind,
			DefaultNodeID:     defaultNode,
			ExperimentToNode:  expToNode,
			FlagToNode:        flagToNode,
			Ledger:            ledger,
			PageLimit:         opts.PageLimit,
			PollInterval:      opts.PollInterval,
			RunOptions: tatrix.RunOptions{
				SortBy:   opts.SortBy,
				SortDesc: opts.SortDesc,
				Advisor:  advisor,
				Now:      nowFn,
			},
			Now: nowFn,
		})
		if err != nil {
			return err
		}
		pollRes, err := consumer.PollOnce(ctx)
		if err != nil {
			return err
		}

		freezeVerified, err := verifyShardFreezeNodes(ctx, shardDir, g, p, p.Shards[i], listed, pollRes.OpenGaps, sourceKind, nowFn, opts)
		if err != nil {
			return err
		}

		coord, err := tatrixadapter.NewRolloutCoordinator(tatrixadapter.RolloutCoordinatorConfig{
			Client:   client,
			StateDir: shardDir,
			Ledger:   ledger,
			Now:      nowFn,
		})
		if err != nil {
			return err
		}
		recRes, err := coord.ReconcileAllActiveWithOptions(ctx, tatrixadapter.ReconcileOptions{
			TriggerEval: opts.ApplyRollouts,
			MinSoakSec:  soakSec,
		})
		if err != nil {
			return err
		}
		allReconciles = append(allReconciles, recRes...)

		advDecisions, err := evaluateSettledShardNodes(ctx, shardDir, g, p, advisor, recRes, opts, opts.ApplyRollouts)
		if err != nil {
			return err
		}

		if rep, rErr := tatrix.Status(ctx, shardDir, opts.SortBy, opts.SortDesc); rErr == nil {
			p.RefreshShardSummary(i, rep)
		}
		shardSummaries = append(shardSummaries, nectereShardTickSummary{
			Campaign:         p.Shards[i].Campaign,
			Poll:             pollRes,
			FreezeVerified:   freezeVerified,
			Reconciles:       recRes,
			AdvisorDecisions: advDecisions,
		})
	}

	// Activate newly opened queued shards if any active shard completed during reconciliation/poll.
	moreActivated, err := activateReadyShards(ctx, &p, opts)
	if err != nil {
		return err
	}
	activated = append(activated, moreActivated...)

	// Refresh cluster state after reconciliations before deciding whether to launch a new live rollout.
	listed, err = client.ListExperiments(ctx, "", "", "")
	if err != nil {
		return fmt.Errorf("tatrix nectere-tick: refresh experiments: %w", err)
	}
	activeLive, observational, occupiedExclusiveLayers, occupiedAnyLayers, activeFlags := inspectClusterExperiments(listed, p.FlagBindings)

	var (
		launched    *nectereLaunchedSummary
		blockReason string
	)
	if opts.ApplyRollouts {
		launched, blockReason, err = tryLaunchNextReadyLiveNode(
			ctx, &p, stateDir, client, sourceKind, spendCapUSD, nowFn, opts, listed.Experiments, activeLive, occupiedExclusiveLayers, occupiedAnyLayers, activeFlags,
		)
		if err != nil {
			// Persist already-drained feed/reconcile artifacts before returning launch error.
			persistErrSafe(ctx, &p, stateDir, opts, &listed, allReconciles, userExpMap, soakSec, now)
			return err
		}
		if launched != nil {
			listedAfter, lErr := client.ListExperiments(ctx, "", "", "")
			if lErr == nil {
				listed = listedAfter
				activeLive, observational, _, _, _ = inspectClusterExperiments(listed, p.FlagBindings)
			}
		}
	}

	runMode := tatrix.AtlasModeDryRun
	if opts.ApplyRollouts {
		runMode = tatrix.AtlasModeAutonomous
	}
	reports, seedNodeIDs, rollouts := collectPortfolioArtifacts(ctx, &p, stateDir, opts, &listed, allReconciles, userExpMap, soakSec, now)
	snap := tatrix.BuildAtlasLiveSnapshot(p, reports, rollouts, runMode, listed.CurrentEpoch.Epoch, now, seedNodeIDs)
	atlasLivePath := filepath.Join(stateDir, "atlas-live.json")
	if err := tatrix.WriteAtlasLiveSnapshot(atlasLivePath, snap); err != nil {
		return fmt.Errorf("tatrix nectere-tick: write atlas-live.json: %w", err)
	}
	if err := tatrix.SavePortfolio(stateDir, p); err != nil {
		return fmt.Errorf("tatrix nectere-tick: save portfolio: %w", err)
	}

	return json.NewEncoder(out).Encode(nectereTickSummary{
		Mode:                     "tatrix",
		Operation:                "nectere-tick",
		RunMode:                  runMode,
		SourceKind:               sourceKind,
		ApplyRollouts:            opts.ApplyRollouts,
		SoakSec:                  soakSec,
		CurrentEpoch:             listed.CurrentEpoch.Epoch,
		ActiveLiveCount:          activeLive,
		ObservationalExperiments: observational,
		ActivatedShards:          activated,
		Shards:                   shardSummaries,
		Launched:                 launched,
		LaunchBlockedReason:      blockReason,
		AtlasLivePath:            atlasLivePath,
		AtlasSummary:             snap.Summary,
	})
}

func persistErrSafe(
	ctx context.Context,
	p *tatrix.PortfolioState,
	stateDir string,
	opts tatrixCLIOptions,
	listed *tatrixadapter.ListExperimentsResponse,
	reconciles []tatrixadapter.ReconcileResult,
	expMap map[string]string,
	soakSec int64,
	now time.Time,
) {
	mode := tatrix.AtlasModeDryRun
	if opts.ApplyRollouts {
		mode = tatrix.AtlasModeAutonomous
	}
	reports, seedNodeIDs, rollouts := collectPortfolioArtifacts(ctx, p, stateDir, opts, listed, reconciles, expMap, soakSec, now)
	var epoch int64
	if listed != nil {
		epoch = listed.CurrentEpoch.Epoch
	}
	snap := tatrix.BuildAtlasLiveSnapshot(*p, reports, rollouts, mode, epoch, now, seedNodeIDs)
	_ = tatrix.WriteAtlasLiveSnapshot(filepath.Join(stateDir, "atlas-live.json"), snap)
	_ = tatrix.SavePortfolio(stateDir, *p)
}

func buildShardMappings(
	p tatrix.PortfolioState,
	campaign string,
	shardNodes map[string]bool,
	ledger tatrixadapter.RolloutLedger,
	userExpMap map[string]string,
) (map[string]string, map[string]string) {
	expToNode := map[string]string{}
	flagToNode := map[string]string{}
	for expID, rec := range ledger.Records {
		if shardNodes[rec.NodeID] {
			expToNode[expID] = rec.NodeID
			if rec.FlagKey != "" {
				flagToNode[rec.FlagKey] = rec.NodeID
			}
		}
	}
	for _, lr := range p.RecentLaunches {
		if lr.Campaign == campaign && shardNodes[lr.NodeID] && lr.ExperimentID != "" {
			expToNode[lr.ExperimentID] = lr.NodeID
		}
	}
	for nodeID, b := range p.FlagBindings {
		effectiveNode := firstNonEmpty(b.NodeID, nodeID)
		if shardNodes[effectiveNode] && b.FlagKey != "" {
			flagToNode[b.FlagKey] = effectiveNode
		}
	}
	for expID, nodeID := range userExpMap {
		if shardNodes[nodeID] {
			expToNode[expID] = nodeID
		}
	}
	return expToNode, flagToNode
}

func buildNodeStartedAt(
	p tatrix.PortfolioState,
	campaign string,
	ledger tatrixadapter.RolloutLedger,
	experiments []tatrixadapter.ExperimentSpec,
	shardNodes map[string]bool,
) map[string]time.Time {
	started := map[string]time.Time{}
	byExp := map[string]tatrixadapter.ExperimentSpec{}
	for _, exp := range experiments {
		byExp[exp.ID] = exp
	}
	for expID, rec := range ledger.Records {
		if !shardNodes[rec.NodeID] {
			continue
		}
		var st time.Time
		if spec, ok := byExp[expID]; ok {
			if spec.CreatedAtNs > 0 {
				st = time.Unix(0, spec.CreatedAtNs).UTC()
			}
		}
		if st.IsZero() {
			if rc, ok := rec.Receipts[tatrixadapter.StageTrafficRamp]; ok && !rc.ConfirmedAt.IsZero() {
				st = rc.ConfirmedAt.UTC()
			} else if !rec.UpdatedAt.IsZero() {
				st = rec.UpdatedAt.UTC()
			}
		}
		if !st.IsZero() {
			started[rec.NodeID] = st
		}
	}
	for _, lr := range p.RecentLaunches {
		if lr.Campaign == campaign && shardNodes[lr.NodeID] && !lr.Timestamp.IsZero() {
			if _, exists := started[lr.NodeID]; !exists {
				started[lr.NodeID] = lr.Timestamp.UTC()
			}
		}
	}
	return started
}

func evaluateSettledShardNodes(
	ctx context.Context,
	shardDir string,
	g tatrix.Graph,
	p tatrix.PortfolioState,
	advisor tatrix.NectereEvolutionAdvisor,
	recRes []tatrixadapter.ReconcileResult,
	opts tatrixCLIOptions,
	apply bool,
) ([]tatrix.AdvisorDecision, error) {
	if len(recRes) == 0 {
		return nil, nil
	}
	rep, err := tatrix.Status(ctx, shardDir, opts.SortBy, opts.SortDesc)
	if err != nil {
		return nil, err
	}
	entryStates := make(map[string]tatrix.Entry, len(rep.Entries))
	for _, e := range rep.Entries {
		entryStates[e.ID] = e
	}
	nodeStats := map[string]tatrix.NodeStatsSnapshot{}
	lastEval := map[string]uint64{}
	if rep.Ledger != nil {
		for _, row := range rep.Ledger.Rows {
			evVer := row.ExposedJobs
			if evVer == 0 && (row.ControlSamples > 0 || row.TreatmentSamples > 0) {
				evVer = min(row.ControlSamples, row.TreatmentSamples)
			}
			nodeStats[row.NodeID] = tatrix.NodeStatsSnapshot{
				NodeID:            row.NodeID,
				EvidenceVersion:   evVer,
				ControlSamples:    row.ControlSamples,
				TreatmentSamples:  row.TreatmentSamples,
				ControlMean:       row.ControlMetric,
				TreatmentMean:     row.TreatmentMetric,
				AbsoluteLift:      row.AbsoluteLift,
				RelativeLiftPct:   row.RelativeLiftPct,
				ErrorRate:         row.ErrorDelta,
				TailLatencyP95MS:  row.TailLatencyDeltaMS,
				RealizedImpactUSD: row.RealizedImpactUSD,
			}
		}
	}

	seen := map[string]bool{}
	var affected []string
	for _, res := range recRes {
		nid := res.Record.NodeID
		if nid != "" && !seen[nid] {
			seen[nid] = true
			affected = append(affected, nid)
		}
	}
	if len(affected) == 0 {
		return nil, nil
	}
	slices.Sort(affected)

	var spendUsed float64
	if rep.Portfolio != nil {
		spendUsed = rep.Portfolio.TotalExperimentCostUSD
	}
	openCount := 0
	for _, e := range rep.Entries {
		if e.Status == "" || e.Status == "waiting" || e.Status == "held" || e.Status == "running" {
			openCount++
		}
	}
	req := tatrix.AdvisorRequest{
		Campaign:        g.Campaign,
		Revision:        rep.Revision,
		AffectedNodes:   affected,
		NodeStats:       nodeStats,
		LastEvalVersion: lastEval,
		EntryStates:     entryStates,
		Graph:           g,
		SpendUsed:       uint64(math.Round(spendUsed * millicentsPerUSD)),
		SpendCeiling:    p.Limits.CampaignSpendCeilingMillicents,
		OpenNodeCount:   openCount,
	}
	dec, err := advisor.Advise(ctx, req)
	if err != nil {
		return nil, err
	}
	if apply {
		for _, act := range dec.Actions {
			if act.Kind == tatrix.ActionRetire && act.TargetNodeID != "" {
				e := entryStates[act.TargetNodeID]
				if e.Status != "blocked" && e.Status != "stale" {
					if _, rbErr := tatrix.Rollback(ctx, shardDir, act.TargetNodeID, act.Reason); rbErr != nil && !errors.Is(rbErr, context.Canceled) {
						// Best-effort if target was never pinned in CAS; ignore unpinned target errors.
						_ = rbErr
					}
				}
			}
		}
	}
	return []tatrix.AdvisorDecision{dec}, nil
}

func inspectClusterExperiments(
	listed tatrixadapter.ListExperimentsResponse,
	bindings map[string]tatrix.FlagBinding,
) (activeLive int, observational []string, occupiedExclusiveLayers, occupiedAnyLayers map[string]string, activeFlags map[string]bool) {
	occupiedExclusiveLayers = map[string]string{}
	occupiedAnyLayers = map[string]string{}
	activeFlags = map[string]bool{}
	exclusiveConfiguredLayers := map[string]bool{}
	for _, b := range bindings {
		if strings.EqualFold(strings.TrimSpace(b.LayerMode), "exclusive") && strings.TrimSpace(b.Layer) != "" {
			exclusiveConfiguredLayers[b.Layer] = true
		}
	}

	for _, exp := range listed.Experiments {
		pol, hasPol := listed.Policies[exp.ID]
		if !hasPol || !strings.EqualFold(strings.TrimSpace(pol.ManagedBy), tatrixadapter.ManagedByTatrix) {
			observational = append(observational, fmt.Sprintf("%s:%s(%d%%)", exp.ID, exp.State, exp.TreatmentPct))
		}
		isLive := isSpecLiveState(exp.State)
		holdsLayer := isLive || exp.State == tatrixadapter.StatePaused
		if isLive {
			activeLive++
			if exp.FlagKey != "" {
				activeFlags[exp.FlagKey] = true
			}
		}
		if holdsLayer && exp.Layer != "" {
			occupiedAnyLayers[exp.Layer] = exp.ID
			if strings.EqualFold(strings.TrimSpace(exp.LayerMode), "exclusive") || exclusiveConfiguredLayers[exp.Layer] {
				occupiedExclusiveLayers[exp.Layer] = exp.ID
			}
		}
	}
	slices.Sort(observational)
	return activeLive, observational, occupiedExclusiveLayers, occupiedAnyLayers, activeFlags
}

func isSpecLiveState(state string) bool {
	return state == tatrixadapter.StateRunning ||
		state == tatrixadapter.StateBaking ||
		state == tatrixadapter.StateAwaitingGraduationApproval
}

func tryLaunchNextReadyLiveNode(
	ctx context.Context,
	p *tatrix.PortfolioState,
	stateDir string,
	client *tatrixadapter.Client,
	sourceKind string,
	spendCapUSD float64,
	nowFn func() time.Time,
	opts tatrixCLIOptions,
	experiments []tatrixadapter.ExperimentSpec,
	activeLive int,
	occupiedExclusiveLayers map[string]string,
	occupiedAnyLayers map[string]string,
	activeFlags map[string]bool,
) (*nectereLaunchedSummary, string, error) {
	// Phase 1: handle durable pending launch intents BEFORE scanning fresh candidates
	// so interrupted staging cannot be skipped indefinitely or bypassed by another node.
	recovered, pendBlockReason, hasPending, err := recoverPendingLaunchIntents(
		ctx, p, stateDir, client, sourceKind, spendCapUSD, nowFn, opts, experiments, activeLive, occupiedExclusiveLayers, occupiedAnyLayers,
	)
	if err != nil {
		return nil, "", err
	}
	if hasPending {
		if recovered != nil {
			return recovered, "", nil
		}
		return nil, pendBlockReason, nil
	}

	now := nowFn().UTC()
	if canLaunch, reason := p.CanLaunchLive(now, activeLive); !canLaunch {
		return nil, reason, nil
	}

	var firstSkipReason string
	for i := range p.Shards {
		if p.Shards[i].State != tatrix.ShardStateActive {
			continue
		}
		shardDir := shardStateDir(&p.Shards[i], stateDir)
		rep, err := tatrix.Status(ctx, shardDir, opts.SortBy, opts.SortDesc)
		if err != nil {
			continue
		}
		g, err := decodeGraphFile(p.Shards[i].File)
		if err != nil {
			continue
		}
		ledger, err := tatrixadapter.NewRolloutLedgerStore(shardDir)
		if err != nil {
			return nil, "", err
		}
		ledgerState, err := ledger.Load()
		if err != nil {
			return nil, "", err
		}

		var usedSpendMillicents uint64
		if spendCapUSD > 0 {
			usedSpendMillicents = shardUsedSpendMillicents(rep)
		}
		applyPol := applySafeInitPolicy(g.Policy, p.Limits)
		if spendCapUSD > 0 {
			applyPol.SharedSpendCeilingMillicents = uint64(math.Round(spendCapUSD * millicentsPerUSD))
		}
		applyPol.AllowProduction = true // Authorized solely under -apply-rollouts.

		entryByID := make(map[string]tatrix.Entry, len(rep.Entries))
		for _, e := range rep.Entries {
			entryByID[e.ID] = e
		}

		for _, n := range g.Nodes {
			b, hasBinding := p.FlagBindings[n.ID]
			if !hasBinding || !b.Enabled || b.Runner != tatrix.RunnerLiveFlag || strings.TrimSpace(b.FlagKey) == "" {
				continue
			}
			e, ok := entryByID[n.ID]
			if !ok || e.Status != "waiting" || len(e.Missing) > 0 {
				continue
			}
			if nodeHasLedgerOrRecentLaunch(n.ID, p.Shards[i].Campaign, ledgerState, p.RecentLaunches) {
				continue
			}
			if activeFlags[b.FlagKey] {
				if firstSkipReason == "" {
					firstSkipReason = fmt.Sprintf("flag %q already active on Nectere", b.FlagKey)
				}
				continue
			}

			layer := firstNonEmpty(b.Layer, "ada-tatrix")
			layerMode := firstNonEmpty(b.LayerMode, "orthogonal")
			if reason := exclusiveLayerConflict(layer, layerMode, "", occupiedExclusiveLayers, occupiedAnyLayers); reason != "" {
				if firstSkipReason == "" {
					firstSkipReason = reason
				}
				continue
			}

			authNode := n
			authNode.Target = tatrix.TargetProduction
			if _, aErr := tatrix.AuthorizeNodeLaunchForTarget(applyPol, authNode, firstNonEmpty(n.Origin, applyPol.Origin), tatrix.TargetProduction, usedSpendMillicents, 0, false); aErr != nil {
				if firstSkipReason == "" {
					firstSkipReason = aErr.Error()
				}
				continue
			}

			req := buildNodeLaunchRequest(p.Shards[i].Campaign, n, b, applyPol, sourceKind, spendCapUSD)
			launched, err := executeShardLaunch(ctx, p, shardDir, client, ledger, req, nowFn, now)
			if err != nil {
				return nil, "", fmt.Errorf("tatrix nectere-tick: launch %s/%s: %w", p.Shards[i].Campaign, n.ID, err)
			}
			return launched, "", nil
		}
	}
	return nil, firstSkipReason, nil
}

func recoverPendingLaunchIntents(
	ctx context.Context,
	p *tatrix.PortfolioState,
	stateDir string,
	client *tatrixadapter.Client,
	sourceKind string,
	spendCapUSD float64,
	nowFn func() time.Time,
	opts tatrixCLIOptions,
	experiments []tatrixadapter.ExperimentSpec,
	activeLive int,
	occupiedExclusiveLayers map[string]string,
	occupiedAnyLayers map[string]string,
) (*nectereLaunchedSummary, string, bool, error) {
	expByID := make(map[string]tatrixadapter.ExperimentSpec, len(experiments))
	for _, exp := range experiments {
		expByID[exp.ID] = exp
	}
	now := nowFn().UTC()
	for i := range p.Shards {
		if p.Shards[i].State != tatrix.ShardStateActive {
			continue
		}
		shardDir := shardStateDir(&p.Shards[i], stateDir)
		ledger, err := tatrixadapter.NewRolloutLedgerStore(shardDir)
		if err != nil {
			return nil, "", false, err
		}
		ledgerState, err := ledger.Load()
		if err != nil {
			return nil, "", false, err
		}
		if len(ledgerState.PendingLaunches) == 0 {
			continue
		}

		rep, err := tatrix.Status(ctx, shardDir, opts.SortBy, opts.SortDesc)
		if err != nil {
			return nil, "", true, fmt.Errorf("tatrix nectere-tick: pending recovery status %s: %w", p.Shards[i].Campaign, err)
		}
		g, err := decodeGraphFile(p.Shards[i].File)
		if err != nil {
			return nil, "", true, fmt.Errorf("tatrix nectere-tick: pending recovery graph %s: %w", p.Shards[i].Campaign, err)
		}

		intents := make([]tatrixadapter.PendingLaunchIntent, 0, len(ledgerState.PendingLaunches))
		for expID, intent := range ledgerState.PendingLaunches {
			if strings.TrimSpace(intent.ExperimentID) == "" {
				intent.ExperimentID = expID
			}
			intents = append(intents, intent)
		}
		slices.SortFunc(intents, func(a, b tatrixadapter.PendingLaunchIntent) int {
			if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
				return c
			}
			return strings.Compare(a.ExperimentID, b.ExperimentID)
		})

		nodeByID := make(map[string]tatrix.Node, len(g.Nodes))
		for _, n := range g.Nodes {
			nodeByID[n.ID] = n
		}
		entryByID := make(map[string]tatrix.Entry, len(rep.Entries))
		for _, e := range rep.Entries {
			entryByID[e.ID] = e
		}
		var usedSpendMillicents uint64
		if spendCapUSD > 0 {
			usedSpendMillicents = shardUsedSpendMillicents(rep)
		}
		applyPol := applySafeInitPolicy(g.Policy, p.Limits)
		if spendCapUSD > 0 {
			applyPol.SharedSpendCeilingMillicents = uint64(math.Round(spendCapUSD * millicentsPerUSD))
		}
		applyPol.AllowProduction = true // Authorized solely under -apply-rollouts.

		pend := intents[0]
		if err := validatePendingIntentFields(pend, p.Shards[i].Campaign, sourceKind); err != nil {
			return nil, "", true, err
		}
		node, ok := nodeByID[pend.NodeID]
		if !ok {
			return nil, "", true, fmt.Errorf("tatrix nectere-tick: pending intent %q references unknown node %q in shard %s", pend.ExperimentID, pend.NodeID, p.Shards[i].Campaign)
		}
		if e, hasEntry := entryByID[pend.NodeID]; hasEntry && (e.Status == "blocked" || e.Status == "stale") {
			return nil, "", true, fmt.Errorf("tatrix nectere-tick: pending intent %q node %q is %s", pend.ExperimentID, pend.NodeID, e.Status)
		}
		b, hasBinding := p.FlagBindings[pend.NodeID]
		if !hasBinding || !b.Enabled || b.Runner != tatrix.RunnerLiveFlag || strings.TrimSpace(b.FlagKey) != pend.FlagKey {
			return nil, "", true, fmt.Errorf("tatrix nectere-tick: pending intent %q flag/binding unresolved for node %q", pend.ExperimentID, pend.NodeID)
		}

		layer := firstNonEmpty(b.Layer, "ada-tatrix")
		layerMode := firstNonEmpty(b.LayerMode, "orthogonal")
		primaryMetric := firstNonEmpty(b.PrimaryMetric, node.PrimaryMetric, "wtu_consumed_est")
		req := buildNodeLaunchRequest(p.Shards[i].Campaign, node, b, applyPol, sourceKind, spendCapUSD)
		if pend.CandidatePin != "" {
			req.CandidatePin = pend.CandidatePin
		}
		if err := tatrixadapter.VerifyLaunchIdentityMatchesPending(req, pend.ExperimentID, layer, layerMode, primaryMetric, pend); err != nil {
			return nil, "", true, fmt.Errorf("tatrix nectere-tick: pending intent %q identity mismatch: %w", pend.ExperimentID, err)
		}

		authNode := node
		authNode.Target = tatrix.TargetProduction
		if _, aErr := tatrix.AuthorizeNodeLaunchForTarget(applyPol, authNode, firstNonEmpty(node.Origin, applyPol.Origin), tatrix.TargetProduction, usedSpendMillicents, 0, false); aErr != nil {
			return nil, "", true, fmt.Errorf("tatrix nectere-tick: pending intent %q unauthorized: %w", pend.ExperimentID, aErr)
		}

		// Evaluate capacity + self-excluded 24h cadence + exclusive-layer gate ONCE.
		// When blocked, run LaunchExperiment with ReconcileOnly:true so a single authoritative GET
		// reconciles read-only states (0 POSTs) and rejects mutating states via ErrLaunchRequiresMutation.
		effectiveActiveLive := activeLive
		if spec, ok := expByID[pend.ExperimentID]; ok && isSpecLiveState(spec.State) && effectiveActiveLive > 0 {
			effectiveActiveLive--
		}
		var blockReason string
		if canLaunch, reason := canLaunchExcludingSelf(*p, now, effectiveActiveLive, pend.ExperimentID); !canLaunch {
			blockReason = fmt.Sprintf("pending %s blocked: %s", pend.ExperimentID, reason)
		} else if reason := exclusiveLayerConflict(layer, layerMode, pend.ExperimentID, occupiedExclusiveLayers, occupiedAnyLayers); reason != "" {
			blockReason = fmt.Sprintf("pending %s blocked: %s", pend.ExperimentID, reason)
		}
		req.ReconcileOnly = blockReason != ""

		launched, err := executeShardLaunch(ctx, p, shardDir, client, ledger, req, nowFn, now)
		if err != nil {
			if req.ReconcileOnly && errors.Is(err, tatrixadapter.ErrLaunchRequiresMutation) {
				return nil, blockReason, true, nil
			}
			return nil, "", true, fmt.Errorf("tatrix nectere-tick: recover pending %s/%s: %w", p.Shards[i].Campaign, pend.NodeID, err)
		}
		return launched, "", true, nil
	}
	return nil, "", false, nil
}

func executeShardLaunch(
	ctx context.Context,
	p *tatrix.PortfolioState,
	shardDir string,
	client *tatrixadapter.Client,
	ledger *tatrixadapter.RolloutLedgerStore,
	req tatrixadapter.LaunchRequest,
	nowFn func() time.Time,
	now time.Time,
) (*nectereLaunchedSummary, error) {
	coord, err := tatrixadapter.NewRolloutCoordinator(tatrixadapter.RolloutCoordinatorConfig{
		Client:   client,
		StateDir: shardDir,
		Ledger:   ledger,
		Now:      nowFn,
	})
	if err != nil {
		return nil, err
	}
	res, err := coord.LaunchExperiment(ctx, req)
	if err != nil {
		return nil, err
	}
	recordLaunchDedup(p, now, req.Campaign, req.NodeID, res.Record.ExperimentID)
	return launchedSummaryFromRecord(res.Record), nil
}

func canLaunchExcludingSelf(p tatrix.PortfolioState, now time.Time, activeLive int, selfExpID string) (bool, string) {
	filtered := p
	if len(p.RecentLaunches) > 0 {
		kept := make([]tatrix.LaunchRecord, 0, len(p.RecentLaunches))
		for _, lr := range p.RecentLaunches {
			if lr.ExperimentID != selfExpID {
				kept = append(kept, lr)
			}
		}
		filtered.RecentLaunches = kept
	}
	return filtered.CanLaunchLive(now, activeLive)
}

func validatePendingIntentFields(pend tatrixadapter.PendingLaunchIntent, shardCampaign, sourceKind string) error {
	for _, s := range []string{
		pend.ExperimentID, pend.Campaign, pend.NodeID, pend.FlagKey, pend.Layer,
		pend.LayerMode, pend.PrimaryMetric, pend.CandidateDigest, pend.BaselineDigest,
		pend.RollbackRef, pend.Creator, pend.PolicyRev,
	} {
		if strings.TrimSpace(s) == "" {
			return fmt.Errorf("tatrix nectere-tick: pending intent %q has incomplete identity", pend.ExperimentID)
		}
	}
	if pend.HypothesisVersion <= 0 {
		return fmt.Errorf("tatrix nectere-tick: pending intent %q has incomplete identity", pend.ExperimentID)
	}
	if pend.Campaign != shardCampaign {
		return fmt.Errorf("tatrix nectere-tick: pending intent %q campaign %q != shard %q", pend.ExperimentID, pend.Campaign, shardCampaign)
	}
	if pend.AllowedSourceKind != "" && !strings.EqualFold(strings.TrimSpace(pend.AllowedSourceKind), sourceKind) {
		return fmt.Errorf("tatrix nectere-tick: pending intent %q allowed_source_kind %q != %q", pend.ExperimentID, pend.AllowedSourceKind, sourceKind)
	}
	return nil
}

func exclusiveLayerConflict(layer, layerMode, selfExpID string, occupiedExclusiveLayers, occupiedAnyLayers map[string]string) string {
	if holder := occupiedExclusiveLayers[layer]; holder != "" && holder != selfExpID {
		return fmt.Sprintf("exclusive layer %q occupied by %s", layer, holder)
	}
	if strings.EqualFold(layerMode, "exclusive") {
		if holder := occupiedAnyLayers[layer]; holder != "" && holder != selfExpID {
			return fmt.Sprintf("exclusive layer %q already active with %s", layer, holder)
		}
	}
	return ""
}

// verifyShardFreezeNodes deterministically verifies a shard's root protocol
// freeze node (<campaign>.freeze) against the pinned shard file, active Nectere
// runtime epoch, and zero open completion-feed gaps. When all checks pass, it
// settles only that offline node via tatrix.Resume with InterfaceOK=true (zero
// Nectere HTTP mutations and zero SlotPlanned commits on downstream nodes).
func verifyShardFreezeNodes(
	ctx context.Context,
	shardDir string,
	g tatrix.Graph,
	p tatrix.PortfolioState,
	shard tatrix.ShardEntry,
	listed tatrixadapter.ListExperimentsResponse,
	openGaps int,
	sourceKind string,
	nowFn func() time.Time,
	opts tatrixCLIOptions,
) ([]string, error) {
	if listed.CurrentEpoch.Epoch <= 0 || openGaps > 0 || strings.TrimSpace(p.SeedDigest) == "" {
		return nil, nil
	}
	freezeID := shard.Campaign + ".freeze"
	var freezeNode *tatrix.Node
	for i := range g.Nodes {
		n := &g.Nodes[i]
		if n.ID == freezeID && strings.EqualFold(strings.TrimSpace(n.Wave), "protocol") && len(n.After) == 0 {
			freezeNode = n
			break
		}
	}
	if freezeNode == nil || (strings.TrimSpace(freezeNode.RollbackPath) == "" && strings.TrimSpace(freezeNode.Fallback) == "") {
		return nil, nil
	}
	rep, err := tatrix.Status(ctx, shardDir, opts.SortBy, opts.SortDesc)
	if err != nil {
		return nil, fmt.Errorf("tatrix nectere-tick: freeze status %s: %w", shard.Campaign, err)
	}
	readyToVerify := false
	for _, e := range rep.Entries {
		if e.ID == freezeID {
			readyToVerify = e.Status == "waiting" && len(e.Missing) == 0
			break
		}
	}
	if !readyToVerify {
		return nil, nil
	}

	fp1, err := filePin(shard.File)
	if err != nil {
		return nil, fmt.Errorf("tatrix nectere-tick: freeze pin1 %s: %w", shard.Campaign, err)
	}
	g2, err := decodeGraphFile(shard.File)
	if err != nil {
		return nil, fmt.Errorf("tatrix nectere-tick: freeze decode2 %s: %w", shard.Campaign, err)
	}
	fp2, err := filePin(shard.File)
	if err != nil {
		return nil, fmt.Errorf("tatrix nectere-tick: freeze pin2 %s: %w", shard.Campaign, err)
	}
	if fp1 != fp2 {
		return nil, fmt.Errorf("tatrix nectere-tick: freeze digest mismatch on %s", shard.Campaign)
	}
	pol1 := applySafeInitPolicy(g.Policy, p.Limits)
	ord1, err := g.Validate(&pol1)
	if err != nil {
		return nil, fmt.Errorf("tatrix nectere-tick: freeze validate1 %s: %w", shard.Campaign, err)
	}
	pol2 := applySafeInitPolicy(g2.Policy, p.Limits)
	ord2, err := g2.Validate(&pol2)
	if err != nil {
		return nil, fmt.Errorf("tatrix nectere-tick: freeze validate2 %s: %w", shard.Campaign, err)
	}
	if len(ord1) != len(ord2) {
		return nil, fmt.Errorf("tatrix nectere-tick: freeze order length mismatch on %s", shard.Campaign)
	}
	for i := range ord1 {
		if ord1[i].ID != ord2[i].ID {
			return nil, fmt.Errorf("tatrix nectere-tick: freeze order mismatch at %d on %s", i, shard.Campaign)
		}
	}

	expectedCost := freezeNode.ExpectedCostMillicents
	evidence := mater.TupleDigest("tatrix.freeze/v1", p.SeedDigest, fp1, fmt.Sprintf("epoch:%d", listed.CurrentEpoch.Epoch), sourceKind)
	reason := fmt.Sprintf("pinned shard %s validated deterministically on epoch %d (%s, 0 open gaps)", shard.Campaign, listed.CurrentEpoch.Epoch, sourceKind)
	if _, err := tatrix.Resume(ctx, shardDir, func(_ context.Context, req tatrix.Request) (tatrix.Result, error) {
		if req.ID != freezeID {
			return tatrix.Result{}, fmt.Errorf("tatrix nectere-tick: unexpected node %q during freeze verification of %q", req.ID, freezeID)
		}
		return tatrix.Result{
			Decision:        "proceed",
			InterfaceOK:     true,
			Evidence:        evidence,
			Reason:          reason,
			SpendMillicents: expectedCost,
		}, nil
	}, tatrix.RunOptions{
		MaxConcurrency: 1,
		AllowedNodeIDs: []string{freezeID},
		Now:            nowFn,
		SortBy:         opts.SortBy,
		SortDesc:       opts.SortDesc,
	}); err != nil {
		return nil, fmt.Errorf("tatrix nectere-tick: freeze resume %s: %w", shard.Campaign, err)
	}
	return []string{freezeID}, nil
}

func shardUsedSpendMillicents(rep tatrix.Report) uint64 {
	if rep.Portfolio != nil && rep.Portfolio.TotalExperimentCostUSD > 0 {
		return uint64(math.Round(rep.Portfolio.TotalExperimentCostUSD * millicentsPerUSD))
	}
	return 0
}

func buildNodeLaunchRequest(
	campaign string,
	n tatrix.Node,
	b tatrix.FlagBinding,
	applyPol tatrix.StandingAuthorization,
	sourceKind string,
	spendCapUSD float64,
) tatrixadapter.LaunchRequest {
	layer := firstNonEmpty(b.Layer, "ada-tatrix")
	layerMode := firstNonEmpty(b.LayerMode, "orthogonal")
	req := tatrixadapter.LaunchRequest{
		Campaign:          campaign,
		NodeID:            n.ID,
		FlagKey:           b.FlagKey,
		Layer:             layer,
		LayerMode:         layerMode,
		PrimaryMetric:     firstNonEmpty(b.PrimaryMetric, n.PrimaryMetric, "wtu_consumed_est"),
		Description:       firstNonEmpty(n.Hypothesis, n.Title, n.ID),
		HypothesisVersion: 1,
		CandidateDigest:   mater.TupleDigest("tatrix-candidate/v1", campaign, n.ID, firstNonEmpty(n.TreatmentKey, n.ID), b.FlagKey, layer),
		BaselineDigest:    mater.TupleDigest("tatrix-baseline/v1", campaign, firstNonEmpty(n.Baseline, "control")),
		RollbackRef:       firstNonEmpty(n.RollbackPath, n.Fallback, "restore-control"),
		Creator:           firstNonEmpty(applyPol.Creator, "tatrix-supervisor"),
		PolicyRev:         fmt.Sprintf("rev-%d", max(applyPol.PolicyRev, 1)),
		AllowedSourceKind: sourceKind,
		ControlDefaultOff: true,
		SmokeTested:       true,
		MaxTrials:         200,
		MaxCostUSD:        spendCapUSD,
		MaxDurationSec:    7 * tatrixadapter.DefaultNectereCooldownSec,
		BakeMinTrials:     20,
		MinTrialsPerArm:   20,
	}
	tatrixadapter.ApplyNectereDefaults(&req)
	return req
}

func launchedSummaryFromRecord(rec tatrixadapter.ManagedRolloutRecord) *nectereLaunchedSummary {
	return &nectereLaunchedSummary{
		Campaign:     rec.Campaign,
		NodeID:       rec.NodeID,
		ExperimentID: rec.ExperimentID,
		FlagKey:      rec.FlagKey,
		Layer:        rec.Layer,
		LayerMode:    rec.LayerMode,
		TreatmentPct: rec.CurrentPct,
		State:        rec.CurrentState,
	}
}

func recordLaunchDedup(p *tatrix.PortfolioState, now time.Time, campaign, nodeID, expID string) {
	for _, lr := range p.RecentLaunches {
		if lr.ExperimentID == expID {
			return
		}
	}
	p.RecordLaunch(now, campaign, nodeID, expID)
}

func nodeHasLedgerOrRecentLaunch(nodeID, campaign string, ledger tatrixadapter.RolloutLedger, recent []tatrix.LaunchRecord) bool {
	for _, rec := range ledger.Records {
		if rec.NodeID == nodeID {
			return true
		}
	}
	for _, lr := range recent {
		if lr.Campaign == campaign && lr.NodeID == nodeID {
			return true
		}
	}
	return false
}

func collectPortfolioArtifacts(
	ctx context.Context,
	p *tatrix.PortfolioState,
	stateDir string,
	opts tatrixCLIOptions,
	listed *tatrixadapter.ListExperimentsResponse,
	reconciles []tatrixadapter.ReconcileResult,
	userExpMap map[string]string,
	soakSec int64,
	now time.Time,
) (map[string]tatrix.Report, map[string]bool, []tatrix.AtlasRolloutOverlay) {
	reports := map[string]tatrix.Report{}
	seedNodeIDs := map[string]bool{}
	rowByNode := map[string]tatrix.LedgerRow{}
	rolloutsByExp := map[string]tatrix.AtlasRolloutOverlay{}

	specByExp := map[string]tatrixadapter.ExperimentSpec{}
	if listed != nil {
		for _, spec := range listed.Experiments {
			specByExp[spec.ID] = spec
		}
	}

	for i := range p.Shards {
		if g, err := decodeGraphFile(p.Shards[i].File); err == nil {
			for _, n := range g.Nodes {
				seedNodeIDs[n.ID] = true
			}
		}
		shardDir := shardStateDir(&p.Shards[i], stateDir)
		if rep, err := tatrix.Status(ctx, shardDir, opts.SortBy, opts.SortDesc); err == nil {
			reports[p.Shards[i].Campaign] = rep
			if rep.Ledger != nil {
				for _, row := range rep.Ledger.Rows {
					rowByNode[row.NodeID] = row
				}
			}
		}
		if store, err := tatrixadapter.NewRolloutLedgerStore(shardDir); err == nil {
			if st, err := store.Load(); err == nil {
				for expID, rec := range st.Records {
					rolloutsByExp[expID] = buildOverlayFromRecord(rec, 0, rowByNode[rec.NodeID], specByExp[expID], soakSec, now, "")
				}
			}
		}
	}

	for _, r := range reconciles {
		rec := r.Record
		reason := ""
		if r.SoakDeferred {
			reason = fmt.Sprintf("soak_deferred:%ds", r.SoakRemainingSec)
		} else if r.Observational {
			reason = "observational"
		}
		rolloutsByExp[rec.ExperimentID] = buildOverlayFromRecord(rec, r.SoakRemainingSec, rowByNode[rec.NodeID], specByExp[rec.ExperimentID], soakSec, now, reason)
	}

	if listed != nil {
		flagToNode := map[string]string{}
		for nodeID, b := range p.FlagBindings {
			if b.FlagKey != "" {
				flagToNode[b.FlagKey] = firstNonEmpty(b.NodeID, nodeID)
			}
		}
		for _, spec := range listed.Experiments {
			if _, ok := rolloutsByExp[spec.ID]; ok {
				continue
			}
			nodeID := firstNonEmpty(userExpMap[spec.ID], flagToNode[spec.FlagKey])
			if nodeID == "" {
				continue
			}
			row := rowByNode[nodeID]
			rem := remainingSoakForSpec(spec, soakSec, now)
			var updated time.Time
			if spec.UpdatedAtNs > 0 {
				updated = time.Unix(0, spec.UpdatedAtNs).UTC()
			}
			rolloutsByExp[spec.ID] = tatrix.AtlasRolloutOverlay{
				NodeID:           nodeID,
				ExperimentID:     spec.ID,
				Status:           spec.State,
				Pct:              spec.TreatmentPct,
				SoakRemainingSec: rem,
				ControlN:         row.ControlSamples,
				TreatmentN:       row.TreatmentSamples,
				Reason:           "observed:" + spec.State,
				UpdatedAt:        updated,
			}
		}
	}

	keys := make([]string, 0, len(rolloutsByExp))
	for k := range rolloutsByExp {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	rollouts := make([]tatrix.AtlasRolloutOverlay, 0, len(keys))
	for _, k := range keys {
		rollouts = append(rollouts, rolloutsByExp[k])
	}
	return reports, seedNodeIDs, rollouts
}

func buildOverlayFromRecord(
	rec tatrixadapter.ManagedRolloutRecord,
	soakRemainingSec int64,
	row tatrix.LedgerRow,
	spec tatrixadapter.ExperimentSpec,
	soakSec int64,
	now time.Time,
	explicitReason string,
) tatrix.AtlasRolloutOverlay {
	if soakRemainingSec <= 0 && spec.ID != "" {
		effSoak := soakSec
		if rec.MinSoakSec > 0 && effSoak <= 0 {
			effSoak = rec.MinSoakSec
		}
		soakRemainingSec = remainingSoakForSpec(spec, effSoak, now)
	}
	reason := firstNonEmpty(explicitReason, rec.RollbackReason, rec.ExpiryReason, rec.OutcomeClassification, "state:"+rec.CurrentState)
	return tatrix.AtlasRolloutOverlay{
		NodeID:           rec.NodeID,
		ExperimentID:     rec.ExperimentID,
		Status:           rec.CurrentState,
		Pct:              rec.CurrentPct,
		SoakRemainingSec: soakRemainingSec,
		ControlN:         row.ControlSamples,
		TreatmentN:       row.TreatmentSamples,
		Reason:           reason,
		UpdatedAt:        rec.UpdatedAt,
	}
}

func remainingSoakForSpec(spec tatrixadapter.ExperimentSpec, soakSec int64, now time.Time) int64 {
	if soakSec <= 0 || (spec.State != tatrixadapter.StateRunning && spec.State != tatrixadapter.StateBaking) {
		return 0
	}
	var anchorNs int64
	if spec.State == tatrixadapter.StateBaking && spec.BakeStartedAtNs > 0 {
		anchorNs = spec.BakeStartedAtNs
	} else if spec.LastTransitionAtNs > 0 {
		anchorNs = spec.LastTransitionAtNs
	} else {
		anchorNs = spec.CreatedAtNs
	}
	if anchorNs <= 0 {
		return 0
	}
	elapsed := int64(now.Sub(time.Unix(0, anchorNs).UTC()).Seconds())
	if elapsed < 0 {
		elapsed = 0
	}
	if elapsed >= soakSec {
		return 0
	}
	return soakSec - elapsed
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
