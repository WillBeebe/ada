package adacli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/adapters/localtrial"
	tatrixadapter "github.com/WillBeebe/ada/adapters/tatrix"
	"github.com/WillBeebe/ada/tatrix"
	"github.com/WillBeebe/mater"
)

// Runner choice belongs to the operator, never the graph. No shell or
// arbitrary graph-supplied flags. This adapter only admits offline studies.
var offlineStudy = regexp.MustCompile(`^(F1|F2|07-offline|[A-E][1-4])$`)

// tatrixAdapterKind is the typed adapter selector routing trial execution
// before any adapter-specific graph or node ID checks.
type tatrixAdapterKind string

const (
	adapterAda07Offline     tatrixAdapterKind = "ada07_offline"
	adapterLocalEvaluatorV1 tatrixAdapterKind = localtrial.AdapterSelector
)

func parseTatrixAdapter(raw string) (tatrixAdapterKind, error) {
	switch strings.TrimSpace(raw) {
	case "", string(adapterAda07Offline):
		return adapterAda07Offline, nil
	case string(adapterLocalEvaluatorV1):
		return adapterLocalEvaluatorV1, nil
	default:
		return "", fmt.Errorf("tatrix: unknown -adapter %q (want %s|%s)", raw, adapterAda07Offline, adapterLocalEvaluatorV1)
	}
}

type tatrixCLIOptions struct {
	Op                string
	Adapter           string
	Graph             string
	Trial             string
	Manifest          string
	Evaluator         string
	EvaluatorRev      string
	EvaluatorConfig   string
	Workload          string
	ControlPolicy     string
	PrimaryMetric     string
	MetricDirection   string
	EvalBudget        uint64
	EvalTimeout       time.Duration
	StateDir          string
	EvaluatorPin      string
	Node              string
	Reason            string
	Target            string
	EvidencePath      string
	EvidenceSHA       string
	SortBy            string
	SortDesc          bool
	MaxConcurrency    int
	AutoAdoptWins     bool
	NectereURL        string
	NectereToken      string
	CursorName        string
	ExperimentID      string
	DefaultNode       string
	ExpNodeMap        string
	PollInterval      time.Duration
	PageLimit         int
	Once              bool
	ReconcileRollouts bool
	SourceKind        string
	ApplyRollouts     bool
	SeedAtlas         string
	BindingsPath      string
	SpendCapUSD       float64
	MaxLive           int
	MaxActiveShards   int
	SoakSec           int64
	Runner            string
	ReplayManifest    string
	Now               func() time.Time
	onceSet           bool
	spendCapSet       bool
	maxLiveSet        bool
	maxShardsSet      bool
	soakSecSet        bool
}

func bindTatrixFlags(fs *flag.FlagSet, o *tatrixCLIOptions) {
	fs.StringVar(&o.Op, "tatrix-op", o.Op, "Tatrix operation: plan|run|status|why|pause|resume|import-evidence|assess-nectere|rollback|watch-jobs|nectere-init|nectere-tick")
	fs.StringVar(&o.Adapter, "adapter", o.Adapter, "Tatrix trial adapter selector: ada07_offline|local_evaluator_v1 (default ada07_offline)")
	fs.StringVar(&o.Graph, "graph", o.Graph, "Tatrix campaign JSON (for plan and run)")
	fs.StringVar(&o.Trial, "trial", o.Trial, "trusted local Ada 07 offline trial binary (for ada07_offline run and resume)")
	fs.StringVar(&o.Manifest, "manifest", o.Manifest, "Ada 07 fixture manifest for -trial")
	fs.StringVar(&o.Evaluator, "evaluator", o.Evaluator, "operator-installed evaluator selector for -adapter=local_evaluator_v1 (e.g. local_queue_policy_v1)")
	fs.StringVar(&o.EvaluatorRev, "evaluator-revision", o.EvaluatorRev, "expected revision of the operator-installed evaluator for -adapter=local_evaluator_v1")
	fs.StringVar(&o.EvaluatorConfig, "evaluator-config", o.EvaluatorConfig, "JSON config file for -adapter=local_evaluator_v1")
	fs.StringVar(&o.Workload, "workload", o.Workload, "workload/input fixture JSON path for -adapter=local_evaluator_v1")
	fs.StringVar(&o.ControlPolicy, "control-policy", o.ControlPolicy, "baseline control policy name for -adapter=local_evaluator_v1")
	fs.StringVar(&o.PrimaryMetric, "primary-metric", o.PrimaryMetric, "primary metric name for -adapter=local_evaluator_v1")
	fs.StringVar(&o.MetricDirection, "metric-direction", o.MetricDirection, "metric direction (minimize|maximize) for -adapter=local_evaluator_v1")
	fs.Uint64Var(&o.EvalBudget, "eval-budget", o.EvalBudget, "per-trial budget cap in millicents for -adapter=local_evaluator_v1")
	fs.DurationVar(&o.EvalTimeout, "eval-timeout", o.EvalTimeout, "per-trial timeout for -adapter=local_evaluator_v1 (default 30s)")
	fs.StringVar(&o.StateDir, "state-dir", o.StateDir, "optional directory for durable local FileStore, SQLite, Obligation, and Tatrix campaign state")
	fs.StringVar(&o.EvaluatorPin, "evaluator-pin", o.EvaluatorPin, "optional evaluator pin override for Tatrix plan")
	fs.StringVar(&o.Node, "node", o.Node, "node ID for Tatrix why")
	fs.StringVar(&o.Reason, "reason", o.Reason, "operator reason for Tatrix pause or rollback")
	fs.StringVar(&o.Target, "target", o.Target, "candidate pin digest or node ID for Tatrix rollback")
	fs.StringVar(&o.EvidencePath, "evidence", o.EvidencePath, "JobObservation JSON for import-evidence or frozen Nectere status for assess-nectere")
	fs.StringVar(&o.EvidenceSHA, "evidence-sha256", o.EvidenceSHA, "approved status export SHA-256 for assess-nectere")
	fs.StringVar(&o.SortBy, "sort-by", o.SortBy, "ledger sort key for plan|run|status|resume (id|realized_impact|projected_impact|cost|uncertainty|roi)")
	fs.BoolVar(&o.SortDesc, "sort-desc", o.SortDesc, "sort Tatrix ledger descending")
	fs.IntVar(&o.MaxConcurrency, "max-concurrency", o.MaxConcurrency, "maximum concurrent offline trials for Tatrix run|resume")
	fs.BoolVar(&o.AutoAdoptWins, "auto-adopt", o.AutoAdoptWins, "automatically adopt winning CAS candidate pins during run|resume")
	fs.StringVar(&o.NectereURL, "nectere-url", o.NectereURL, "authenticated loopback Nectere HTTP base URL for watch-jobs, nectere-tick, or live rollback")
	fs.StringVar(&o.NectereToken, "nectere-token", o.NectereToken, "Nectere bearer/sidecar auth token (falls back to ADA_NECTERE_TOKEN / NECTERE_TOKEN)")
	fs.StringVar(&o.CursorName, "cursor-name", o.CursorName, "durable Nectere completion feed cursor name for watch-jobs or nectere-tick")
	fs.StringVar(&o.ExperimentID, "experiment-id", o.ExperimentID, "optional Nectere experiment_id filter (watch-jobs/nectere-tick) or target (live rollback)")
	fs.StringVar(&o.DefaultNode, "default-node", o.DefaultNode, "default Tatrix node ID for unmapped ordinary product completions in watch-jobs")
	fs.StringVar(&o.ExpNodeMap, "exp-node-map", o.ExpNodeMap, "optional comma-separated experiment_id=node_id mappings for watch-jobs/nectere-tick")
	fs.DurationVar(&o.PollInterval, "poll-interval", o.PollInterval, "poll interval for watch-jobs or continuous nectere-tick (default 2s)")
	fs.IntVar(&o.PageLimit, "page-limit", o.PageLimit, "completion feed page size for watch-jobs or nectere-tick (default 100)")
	fs.Var(trackedBool{val: &o.Once, set: &o.onceSet}, "once", "drain currently available completion feed pages once and exit in watch-jobs, or run a single nectere-tick (default true for nectere-tick)")
	fs.BoolVar(&o.ReconcileRollouts, "reconcile-rollouts", o.ReconcileRollouts, "reconcile active managed rollouts from local ledger during watch-jobs")
	fs.StringVar(&o.SourceKind, "source-kind", o.SourceKind, "completion source kind filter (watch-jobs default: product; nectere-init/nectere-tick default: coding)")
	fs.BoolVar(&o.ApplyRollouts, "apply-rollouts", o.ApplyRollouts, "apply sequential rollout transitions and live launches in watch-jobs or nectere-tick")
	fs.StringVar(&o.SeedAtlas, "seed-atlas", o.SeedAtlas, "seed atlas ZIP or directory of campaign graphs for nectere-init")
	fs.StringVar(&o.BindingsPath, "bindings", o.BindingsPath, "optional JSON flag bindings map for nectere-init")
	fs.Var(trackedFloat64{val: &o.SpendCapUSD, set: &o.spendCapSet, def: defaultNectereSpendCapUSD}, "spend-cap-usd", "optional synthetic USD spend ceiling for nectere-init/nectere-tick (default 0: decoupled for in-Nectere feature-flag runs; pass >0 to enforce)")
	fs.Var(trackedInt{val: &o.MaxLive, set: &o.maxLiveSet, def: defaultNectereMaxLive}, "max-live", "maximum concurrent live experiments for nectere-init")
	fs.Var(trackedInt{val: &o.MaxActiveShards, set: &o.maxShardsSet, def: defaultNectereMaxShards}, "max-active-shards", "maximum concurrent active shards for nectere-init")
	fs.Var(trackedInt64{val: &o.SoakSec, set: &o.soakSecSet, def: tatrixadapter.DefaultNectereMinSoakSec}, "soak-sec", "minimum soak seconds before evaluation (default 86400 for nectere-tick)")
	fs.StringVar(&o.Runner, "runner", o.Runner, "offline runner implementation for run|resume (ada07|nectere-offline)")
	fs.StringVar(&o.ReplayManifest, "replay-manifest", o.ReplayManifest, "operator-pinned pure-Go replay manifest JSON for -runner=nectere-offline")
}

func filePin(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err = io.Copy(h, f); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

// runTatrix preserves backwards compatibility with legacy `-mode=tatrix -graph ...`
// preview and direct offline trial callers.
func runTatrix(ctx context.Context, out io.Writer, graph, trial, manifest, state string) error {
	return runTatrixCmd(ctx, out, tatrixCLIOptions{
		Graph:    graph,
		Trial:    trial,
		Manifest: manifest,
		StateDir: state,
	})
}

// runTatrixArgs supports `-tatrix-op=<op>` flags as well as positional subcommands
// (both `ada -mode=tatrix -state-dir ... status` and `ada -mode=tatrix status -state-dir ...`).
func runTatrixArgs(ctx context.Context, out io.Writer, opts tatrixCLIOptions, args []string) error {
	if len(args) > 0 {
		if opts.Op == "" {
			opts.Op = strings.TrimSpace(args[0])
			args = args[1:]
		}
		if len(args) > 0 {
			fs := flag.NewFlagSet("tatrix-"+opts.Op, flag.ContinueOnError)
			fs.SetOutput(io.Discard)
			bindTatrixFlags(fs, &opts)
			if err := fs.Parse(args); err != nil {
				return fmt.Errorf("tatrix %s: %w", opts.Op, err)
			}
			if fs.NArg() > 0 {
				return fmt.Errorf("tatrix %s: unexpected positional arguments %v", opts.Op, fs.Args())
			}
		}
	}
	return runTatrixCmd(ctx, out, opts)
}

func (o tatrixCLIOptions) hasLocalEvalInputs() bool {
	return strings.TrimSpace(o.Evaluator) != "" ||
		strings.TrimSpace(o.EvaluatorConfig) != "" ||
		strings.TrimSpace(o.Workload) != ""
}

func runTatrixCmd(ctx context.Context, out io.Writer, opts tatrixCLIOptions) error {
	op := strings.ToLower(strings.TrimSpace(opts.Op))
	if op == "" {
		adapter, err := parseTatrixAdapter(opts.Adapter)
		if err != nil {
			return err
		}
		// Legacy default behavior: preview topological order when no execution inputs
		// are provided (without writing state), or run trials when provided.
		if adapter == adapterLocalEvaluatorV1 && opts.hasLocalEvalInputs() {
			op = "run"
		} else if strings.EqualFold(strings.TrimSpace(opts.Runner), runnerNectereOffline) && strings.TrimSpace(opts.ReplayManifest) != "" {
			op = "run"
		} else if opts.Trial == "" {
			return runTatrixLegacyPreview(out, opts.Graph)
		} else {
			op = "run"
		}
	}

	switch op {
	case "plan":
		return runTatrixPlan(ctx, out, opts)
	case "run":
		return runTatrixRun(ctx, out, opts)
	case "status":
		return runTatrixStatus(ctx, out, opts)
	case "why":
		return runTatrixWhy(ctx, out, opts)
	case "pause":
		return runTatrixPause(ctx, out, opts)
	case "resume":
		return runTatrixResume(ctx, out, opts)
	case "assess-nectere":
		return assessNectere(ctx, out, opts)
	case "import-evidence":
		return runTatrixImportEvidence(ctx, out, opts)
	case "rollback":
		return runTatrixRollback(ctx, out, opts)
	case "watch-jobs":
		return runTatrixWatchJobs(ctx, out, opts)
	case "nectere-init":
		return runNectereInit(ctx, out, opts)
	case "nectere-tick":
		return runNectereTick(ctx, out, opts)
	default:
		return fmt.Errorf("tatrix: unknown operation %q (want plan|run|status|why|pause|resume|import-evidence|assess-nectere|rollback|watch-jobs|nectere-init|nectere-tick)", op)
	}
}

// assessNectere previews one frozen pilot result without writing campaign state.
func assessNectere(ctx context.Context, out io.Writer, opts tatrixCLIOptions) error {
	if opts.Node == "" || opts.EvidencePath == "" || opts.EvidenceSHA == "" {
		return errors.New("assess-nectere requires -node, -evidence and -evidence-sha256")
	}
	f, err := os.Open(opts.EvidencePath)
	if err != nil {
		return err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, (4<<20)+1))
	if err != nil {
		return err
	}
	pin, trial, err := tatrixadapter.NewVerificationTrial(raw, opts.EvidenceSHA)
	if err != nil {
		return err
	}
	result, err := trial(ctx, tatrix.Request{ID: opts.Node, Target: tatrix.TargetOffline})
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(struct {
		Node   string        `json:"node"`
		Pin    string        `json:"evaluator_pin"`
		Result tatrix.Result `json:"result"`
	}{opts.Node, pin, result})
}

func decodeGraphFile(path string) (tatrix.Graph, error) {
	if strings.TrimSpace(path) == "" {
		return tatrix.Graph{}, errors.New("tatrix: -graph is required")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return tatrix.Graph{}, err
	}
	var g tatrix.Graph
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err = dec.Decode(&g); err != nil {
		return tatrix.Graph{}, err
	}
	if dec.Decode(new(any)) != io.EOF {
		return tatrix.Graph{}, errors.New("trailing graph data")
	}
	return g, nil
}

func runTatrixLegacyPreview(out io.Writer, graphPath string) error {
	g, err := decodeGraphFile(graphPath)
	if err != nil {
		return err
	}
	order, err := g.Order()
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(tatrix.Graph{Campaign: g.Campaign, Nodes: order})
}

func runTatrixPlan(ctx context.Context, out io.Writer, opts tatrixCLIOptions) error {
	adapter, err := parseTatrixAdapter(opts.Adapter)
	if err != nil {
		return err
	}
	g, err := decodeGraphFile(opts.Graph)
	if err != nil {
		return err
	}
	evalPin := strings.TrimSpace(opts.EvaluatorPin)
	if evalPin == "" {
		if adapter == adapterLocalEvaluatorV1 && opts.hasLocalEvalInputs() {
			pinOpts := opts
			pinOpts.StateDir = "" // plan must not persist receipt artifacts
			evalPin, _, err = buildLocalEvalTrial(pinOpts, &g)
			if err != nil {
				return err
			}
		} else {
			gp, err := filePin(opts.Graph)
			if err != nil {
				return err
			}
			evalPin = mater.TupleDigest("ada.tatrix.plan/v1", gp)
		}
	}
	rep, err := tatrix.Plan(ctx, opts.StateDir, g, evalPin, tatrix.RunOptions{
		SortBy:   opts.SortBy,
		SortDesc: opts.SortDesc,
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(rep)
}

func buildLocalEvalTrial(opts tatrixCLIOptions, g *tatrix.Graph) (string, tatrix.Trial, error) {
	var cfg localtrial.Config
	if strings.TrimSpace(opts.EvaluatorConfig) != "" {
		var err error
		cfg, err = localtrial.LoadConfigFile(opts.EvaluatorConfig)
		if err != nil {
			return "", nil, err
		}
	}
	if v := strings.TrimSpace(opts.Evaluator); v != "" {
		cfg.EvaluatorSelector = v
	}
	if v := strings.TrimSpace(opts.EvaluatorRev); v != "" {
		cfg.EvaluatorRevision = v
	}
	if v := strings.TrimSpace(opts.Workload); v != "" {
		cfg.WorkloadPath = v
	}
	if v := strings.TrimSpace(opts.ControlPolicy); v != "" {
		cfg.ControlPolicy = v
	}
	if v := strings.TrimSpace(opts.PrimaryMetric); v != "" {
		cfg.PrimaryMetric = v
	}
	if v := strings.TrimSpace(opts.MetricDirection); v != "" {
		cfg.MetricDirection = v
	}
	if opts.EvalBudget > 0 {
		cfg.BudgetMillicents = opts.EvalBudget
	} else if strings.TrimSpace(opts.EvaluatorConfig) == "" && cfg.BudgetMillicents == 0 {
		cfg.BudgetMillicents = 100
	}
	if opts.EvalTimeout > 0 {
		cfg.Timeout = opts.EvalTimeout
	} else if cfg.Timeout <= 0 && cfg.TimeoutSec == 0 {
		cfg.Timeout = 30 * time.Second
	}
	cfg.StateDir = opts.StateDir
	cfg.Graph = g
	cfg.Registry = localtrial.DefaultRegistry()
	return localtrial.NewTrial(cfg)
}

func buildOfflineTrial(trial, manifest, state string) (string, tatrix.Trial, error) {
	if strings.TrimSpace(trial) == "" {
		return "", nil, errors.New("tatrix: -trial is required")
	}
	if strings.TrimSpace(state) == "" || strings.TrimSpace(manifest) == "" {
		return "", nil, errors.New("tatrix: -state-dir and -manifest required for trials")
	}
	bin, err := filepath.Abs(trial)
	if err != nil {
		return "", nil, err
	}
	bp, err := filePin(bin)
	if err != nil {
		return "", nil, err
	}
	mp, err := filePin(manifest)
	if err != nil {
		return "", nil, err
	}
	pin := mater.TupleDigest("ada07.offline/v1", bp, mp)
	execute := func(ctx context.Context, req tatrix.Request) (tatrix.Result, error) {
		if !offlineStudy.MatchString(req.ID) {
			return tatrix.Result{}, fmt.Errorf("%s: not an offline Ada 07 study", req.ID)
		}
		root := filepath.Join(state, "runs", req.OperationID)
		dir := root
		if err := os.MkdirAll(filepath.Dir(root), 0700); err != nil {
			return tatrix.Result{}, err
		}
		if err := os.Mkdir(root, 0700); err != nil {
			return tatrix.Result{}, err
		}
		args := []string{"study", "--id", req.ID, "--rev", bp, "--manifest", manifest, "--out", root, "--run-id", "result"}
		switch req.ID {
		case "F1", "F2": // Dedicated commands also enforce their offline checks by exit status.
			args = []string{strings.ToLower(req.ID), "--out", root}
		case "07-offline":
			args = []string{"offline", "--manifest", manifest, "--out", root}
		default:
			dir = filepath.Join(root, req.ID, "result")
		}
		if err := exec.CommandContext(ctx, bin, args...).Run(); err != nil {
			return tatrix.Result{}, fmt.Errorf("offline trial: %w", err)
		}
		if err := exec.CommandContext(ctx, bin, "report", "--input", dir).Run(); err != nil {
			return tatrix.Result{}, fmt.Errorf("trial artifact validation: %w", err)
		}
		return offlineResult(dir, req.ID)
	}
	return pin, execute, nil
}

// routeTatrixTrial routes by typed adapter selector BEFORE both graph-level and
// trial-level Ada 07 study ID checks so Ada 07 regex rules remain intact inside
// the ada07_offline path without constraining independent local evaluators.
func routeTatrixTrial(opts tatrixCLIOptions, g *tatrix.Graph) (tatrixAdapterKind, string, tatrix.Trial, error) {
	adapter, err := parseTatrixAdapter(opts.Adapter)
	if err != nil {
		return "", "", nil, err
	}
	switch adapter {
	case adapterAda07Offline:
		if g != nil {
			order, err := g.Order()
			if err != nil {
				return "", "", nil, err
			}
			for _, n := range order {
				if !offlineStudy.MatchString(n.ID) {
					return "", "", nil, fmt.Errorf("%s: not an offline Ada 07 study", n.ID)
				}
			}
		}
		pin, execute, err := buildOfflineTrial(opts.Trial, opts.Manifest, opts.StateDir)
		return adapter, pin, execute, err
	case adapterLocalEvaluatorV1:
		if strings.TrimSpace(opts.StateDir) == "" {
			return "", "", nil, errors.New("tatrix: -state-dir is required for trials")
		}
		pin, execute, err := buildLocalEvalTrial(opts, g)
		if err != nil {
			return "", "", nil, err
		}
		if want := strings.TrimSpace(opts.EvaluatorPin); want != "" && want != pin {
			return "", "", nil, fmt.Errorf("%w: evaluator pin mismatch (%s != %s)", ada.ErrScopeMismatch, pin, want)
		}
		return adapter, pin, execute, nil
	default:
		return "", "", nil, fmt.Errorf("tatrix: unsupported adapter %q", adapter)
	}
}

func runTatrixRun(ctx context.Context, out io.Writer, opts tatrixCLIOptions) error {
	adapter, err := parseTatrixAdapter(opts.Adapter)
	if err != nil {
		return err
	}
	g, err := decodeGraphFile(opts.Graph)
	if err != nil {
		return err
	}
	runner := strings.ToLower(strings.TrimSpace(opts.Runner))
	if adapter == adapterLocalEvaluatorV1 && runner != "" && runner != defaultNectereRunner {
		return fmt.Errorf("tatrix run: cannot combine -adapter=%s with -runner=%s", adapter, opts.Runner)
	}
	var (
		pin     string
		execute tatrix.Trial
	)
	if adapter == adapterLocalEvaluatorV1 {
		_, pin, execute, err = routeTatrixTrial(opts, &g)
	} else {
		if runner == "" {
			runner = defaultNectereRunner
		}
		switch runner {
		case defaultNectereRunner:
			_, pin, execute, err = routeTatrixTrial(opts, &g)
		case runnerNectereOffline:
			if _, err = g.Order(); err != nil {
				return err
			}
			pin, execute, err = buildNectereOfflineTrial(opts.ReplayManifest, opts.StateDir)
		default:
			return fmt.Errorf("tatrix run: unknown -runner %q (want ada07|nectere-offline)", opts.Runner)
		}
	}
	if err != nil {
		return err
	}
	var report tatrix.Report
	if opts.SortBy != "" || opts.SortDesc || opts.MaxConcurrency > 0 || opts.AutoAdoptWins {
		report, err = tatrix.RunWithOptions(ctx, opts.StateDir, g, pin, execute, tatrix.RunOptions{
			SortBy:         opts.SortBy,
			SortDesc:       opts.SortDesc,
			MaxConcurrency: opts.MaxConcurrency,
			AutoAdoptWins:  opts.AutoAdoptWins,
		})
	} else {
		report, err = tatrix.Run(ctx, opts.StateDir, g, pin, execute)
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(report)
}

func runTatrixStatus(ctx context.Context, out io.Writer, opts tatrixCLIOptions) error {
	if strings.TrimSpace(opts.StateDir) == "" {
		return errors.New("tatrix status: -state-dir is required")
	}
	rep, err := tatrix.Status(ctx, opts.StateDir, opts.SortBy, opts.SortDesc)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(rep)
}

func runTatrixWhy(ctx context.Context, out io.Writer, opts tatrixCLIOptions) error {
	if strings.TrimSpace(opts.StateDir) == "" {
		return errors.New("tatrix why: -state-dir is required")
	}
	if strings.TrimSpace(opts.Node) == "" {
		return errors.New("tatrix why: -node is required")
	}
	why, err := tatrix.Why(ctx, opts.StateDir, opts.Node)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(why)
}

func runTatrixPause(ctx context.Context, out io.Writer, opts tatrixCLIOptions) error {
	if strings.TrimSpace(opts.StateDir) == "" {
		return errors.New("tatrix pause: -state-dir is required")
	}
	rep, err := tatrix.Pause(ctx, opts.StateDir, opts.Reason)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(rep)
}

func readPersistedTatrixContext(stateDir, graphPath string) (*tatrix.Graph, string, error) {
	var gPtr *tatrix.Graph
	if strings.TrimSpace(graphPath) != "" {
		g, err := decodeGraphFile(graphPath)
		if err != nil {
			return nil, "", err
		}
		gPtr = &g
	}
	raw, err := os.ReadFile(filepath.Join(stateDir, "tatrix_state.json"))
	if err != nil {
		if os.IsNotExist(err) {
			return gPtr, "", nil
		}
		return gPtr, "", err
	}
	var persisted struct {
		EvaluatorPin string       `json:"evaluator_pin"`
		Graph        tatrix.Graph `json:"graph"`
	}
	if err := json.Unmarshal(raw, &persisted); err != nil {
		return gPtr, "", err
	}
	if gPtr == nil && persisted.Graph.Campaign != "" {
		gPtr = &persisted.Graph
	}
	return gPtr, persisted.EvaluatorPin, nil
}

func runTatrixResume(ctx context.Context, out io.Writer, opts tatrixCLIOptions) error {
	if strings.TrimSpace(opts.StateDir) == "" {
		return errors.New("tatrix resume: -state-dir is required")
	}
	adapter, err := parseTatrixAdapter(opts.Adapter)
	if err != nil {
		return err
	}
	runner := strings.ToLower(strings.TrimSpace(opts.Runner))
	if adapter == adapterLocalEvaluatorV1 && runner != "" && runner != defaultNectereRunner {
		return fmt.Errorf("tatrix resume: cannot combine -adapter=%s with -runner=%s", adapter, opts.Runner)
	}
	var execute tatrix.Trial
	switch adapter {
	case adapterAda07Offline:
		if runner == "" {
			runner = defaultNectereRunner
		}
		switch runner {
		case defaultNectereRunner:
			_, execute, err = buildOfflineTrial(opts.Trial, opts.Manifest, opts.StateDir)
		case runnerNectereOffline:
			_, execute, err = buildNectereOfflineTrial(opts.ReplayManifest, opts.StateDir)
		default:
			return fmt.Errorf("tatrix resume: unknown -runner %q (want ada07|nectere-offline)", opts.Runner)
		}
		if err != nil {
			return err
		}
	case adapterLocalEvaluatorV1:
		gPtr, storedPin, rErr := readPersistedTatrixContext(opts.StateDir, opts.Graph)
		if rErr != nil {
			return rErr
		}
		var pin string
		pin, execute, err = buildLocalEvalTrial(opts, gPtr)
		if err != nil {
			return err
		}
		if storedPin != "" && storedPin != pin {
			return fmt.Errorf("%w: evaluator changed before resume (%s != %s)", ada.ErrScopeMismatch, pin, storedPin)
		}
	}
	rep, err := tatrix.Resume(ctx, opts.StateDir, execute, tatrix.RunOptions{
		SortBy:         opts.SortBy,
		SortDesc:       opts.SortDesc,
		MaxConcurrency: opts.MaxConcurrency,
		AutoAdoptWins:  opts.AutoAdoptWins,
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(rep)
}

func runTatrixImportEvidence(ctx context.Context, out io.Writer, opts tatrixCLIOptions) error {
	if strings.TrimSpace(opts.StateDir) == "" {
		return errors.New("tatrix import-evidence: -state-dir is required")
	}
	if strings.TrimSpace(opts.EvidencePath) == "" {
		return errors.New("tatrix import-evidence: -evidence is required")
	}
	obs, err := decodeObservationsFile(opts.EvidencePath)
	if err != nil {
		return err
	}
	rep, err := tatrix.ImportEvidence(ctx, opts.StateDir, obs, tatrix.RunOptions{
		SortBy:   opts.SortBy,
		SortDesc: opts.SortDesc,
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(rep)
}

func decodeObservationsFile(path string) ([]tatrix.JobObservation, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, errors.New("tatrix import-evidence: evidence file is empty")
	}
	if trimmed[0] == '[' {
		var list []tatrix.JobObservation
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&list); err != nil {
			return nil, fmt.Errorf("tatrix import-evidence: decode observation array: %w", err)
		}
		if dec.Decode(new(any)) != io.EOF {
			return nil, errors.New("tatrix import-evidence: trailing JSON data")
		}
		return list, nil
	}
	var wrapper struct {
		Observations []tatrix.JobObservation `json:"observations"`
	}
	decWrap := json.NewDecoder(bytes.NewReader(trimmed))
	decWrap.DisallowUnknownFields()
	if err := decWrap.Decode(&wrapper); err == nil && decWrap.Decode(new(any)) == io.EOF && wrapper.Observations != nil {
		return wrapper.Observations, nil
	}
	var single tatrix.JobObservation
	decOne := json.NewDecoder(bytes.NewReader(trimmed))
	decOne.DisallowUnknownFields()
	if err := decOne.Decode(&single); err != nil {
		return nil, fmt.Errorf("tatrix import-evidence: decode observation: %w", err)
	}
	if decOne.Decode(new(any)) != io.EOF {
		return nil, errors.New("tatrix import-evidence: trailing JSON data")
	}
	return []tatrix.JobObservation{single}, nil
}

func resolveNectereToken(explicit string) string {
	if tok := strings.TrimSpace(explicit); tok != "" {
		return tok
	}
	if tok := strings.TrimSpace(os.Getenv("ADA_NECTERE_TOKEN")); tok != "" {
		return tok
	}
	return strings.TrimSpace(os.Getenv("NECTERE_TOKEN"))
}

func runTatrixRollback(ctx context.Context, out io.Writer, opts tatrixCLIOptions) error {
	if strings.TrimSpace(opts.StateDir) == "" {
		return errors.New("tatrix rollback: -state-dir is required")
	}
	if strings.TrimSpace(opts.NectereURL) != "" && strings.TrimSpace(opts.ExperimentID) != "" {
		client, err := tatrixadapter.NewClient(tatrixadapter.ClientConfig{
			BaseURL: opts.NectereURL,
			Token:   resolveNectereToken(opts.NectereToken),
		})
		if err != nil {
			return err
		}
		coord, err := tatrixadapter.NewRolloutCoordinator(tatrixadapter.RolloutCoordinatorConfig{
			Client:   client,
			StateDir: opts.StateDir,
		})
		if err != nil {
			return err
		}
		res, err := coord.RollbackExperimentWithTarget(ctx, opts.ExperimentID, opts.Target, opts.Reason, "ada-cli")
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(res)
	}
	if strings.TrimSpace(opts.Target) == "" {
		return errors.New("tatrix rollback: -target (candidate pin or node ID) is required")
	}
	rep, err := tatrix.Rollback(ctx, opts.StateDir, opts.Target, opts.Reason, tatrix.RunOptions{
		SortBy:   opts.SortBy,
		SortDesc: opts.SortDesc,
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(rep)
}

func parseExpNodeMap(raw string) (map[string]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	out := map[string]string{}
	for _, pair := range strings.Split(raw, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		expID, nodeID, ok := strings.Cut(pair, "=")
		expID = strings.TrimSpace(expID)
		nodeID = strings.TrimSpace(nodeID)
		if !ok || expID == "" || nodeID == "" {
			return nil, fmt.Errorf("tatrix watch-jobs: invalid -exp-node-map entry %q (want expID=nodeID)", pair)
		}
		out[expID] = nodeID
	}
	return out, nil
}

func runTatrixWatchJobs(ctx context.Context, out io.Writer, opts tatrixCLIOptions) error {
	if strings.TrimSpace(opts.StateDir) == "" {
		return errors.New("tatrix watch-jobs: -state-dir is required")
	}
	expMap, err := parseExpNodeMap(opts.ExpNodeMap)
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
	ledger, err := tatrixadapter.NewRolloutLedgerStore(opts.StateDir)
	if err != nil {
		return err
	}
	var coord *tatrixadapter.RolloutCoordinator
	if opts.ReconcileRollouts || opts.ApplyRollouts {
		coord, err = tatrixadapter.NewRolloutCoordinator(tatrixadapter.RolloutCoordinatorConfig{
			Client:   client,
			StateDir: opts.StateDir,
			Ledger:   ledger,
		})
		if err != nil {
			return err
		}
	}
	consumer, err := tatrixadapter.NewFeedConsumer(tatrixadapter.FeedConsumerConfig{
		Client:            client,
		StateDir:          opts.StateDir,
		CursorName:        opts.CursorName,
		ExperimentID:      opts.ExperimentID,
		AllowedSourceKind: opts.SourceKind,
		DefaultNodeID:     opts.DefaultNode,
		ExperimentToNode:  expMap,
		Ledger:            ledger,
		PageLimit:         opts.PageLimit,
		PollInterval:      opts.PollInterval,
		RunOptions: tatrix.RunOptions{
			SortBy:   opts.SortBy,
			SortDesc: opts.SortDesc,
		},
	})
	if err != nil {
		return err
	}
	enc := json.NewEncoder(out)
	err = consumer.Watch(ctx, tatrixadapter.WatchOptions{
		Once: opts.Once,
		OnPoll: func(pr tatrixadapter.PollResult) error {
			payload := struct {
				Mode      string                          `json:"mode"`
				Operation string                          `json:"operation"`
				Poll      tatrixadapter.PollResult        `json:"poll"`
				Rollouts  []tatrixadapter.ReconcileResult `json:"rollouts,omitempty"`
			}{
				Mode:      "tatrix",
				Operation: "watch-jobs",
				Poll:      pr,
			}
			if coord != nil {
				var (
					recs []tatrixadapter.ReconcileResult
					rErr error
				)
				if opts.ApplyRollouts {
					if opts.soakSecSet {
						recs, rErr = coord.ReconcileAllActiveWithOptions(ctx, tatrixadapter.ReconcileOptions{
							TriggerEval: true,
							MinSoakSec:  opts.SoakSec,
						})
					} else {
						recs, rErr = coord.ReconcileAllActive(ctx, true)
					}
				} else {
					recs, rErr = coord.ReconcileAllActive(ctx, false)
				}
				if rErr != nil {
					return rErr
				}
				payload.Rollouts = recs
			}
			return enc.Encode(payload)
		},
	})
	if !opts.Once && errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

// Gate only research dependencies, never enable a production feature. The
// current lab CLI tests self-contained fixtures, not composed live treatments.
func offlineResult(dir, id string) (tatrix.Result, error) {
	var s struct {
		ID        string   `json:"experiment_id"`
		Schema    string   `json:"schema_version"`
		Decision  string   `json:"decision"`
		Candidate string   `json:"chosen_arm"`
		Reason    string   `json:"chosen_reason"`
		Errors    []string `json:"errors"`
		Gate      *struct {
			Passed bool `json:"passed"`
			Safe   bool `json:"safety_passed"`
			Stop   bool `json:"stop_and_rollback_required"`
		} `json:"gate"`
	}
	b, err := os.ReadFile(filepath.Join(dir, "summary.json"))
	if err != nil {
		return tatrix.Result{}, err
	}
	if err = json.Unmarshal(b, &s); err != nil {
		return tatrix.Result{}, err
	}
	if s.Schema != "ada-experiment-artifact/v1" || s.ID != id || len(s.Errors) > 0 {
		return tatrix.Result{}, errors.New("unexpected or unsuccessful trial summary")
	}
	var pins []string
	for _, name := range []string{"manifest.json", "rows.jsonl", "summary.json", "report.md"} {
		p, err := filePin(filepath.Join(dir, name))
		if err != nil {
			return tatrix.Result{}, err
		}
		pins = append(pins, p)
	}
	r := tatrix.Result{Decision: s.Decision, Reason: s.Reason, Evidence: mater.TupleDigest("ada07.artifacts/v1", pins...)}
	if s.Gate != nil && (!s.Gate.Safe || s.Gate.Stop || (s.Decision == "advance" && !s.Gate.Passed)) {
		r.Decision = "blocked"
		return r, nil
	}
	switch s.Decision {
	case "advance":
		r.Candidate = s.Candidate
		if id == "07-offline" {
			r.Candidate = "offline-contract"
		}
	case "inconclusive":
		if id == "F1" || id == "F2" {
			r.VerifiedFallback = "offline-contract"
		}
	}
	return r, nil
}
