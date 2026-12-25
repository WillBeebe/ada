package main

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

	tatrixadapter "github.com/WillBeebe/ada/adapters/tatrix"
	"github.com/WillBeebe/ada/tatrix"
	"github.com/WillBeebe/mater"
)

// Runner choice belongs to the operator, never the graph. No shell or
// arbitrary graph-supplied flags. This adapter only admits offline studies.
var offlineStudy = regexp.MustCompile(`^(F1|F2|07-offline|[A-E][1-4])$`)

type tatrixCLIOptions struct {
	Op                string
	Graph             string
	Trial             string
	Manifest          string
	StateDir          string
	EvaluatorPin      string
	Node              string
	Reason            string
	Target            string
	EvidencePath      string
	SortBy            string
	SortDesc          bool
	MaxConcurrency    int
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
}

func bindTatrixFlags(fs *flag.FlagSet, o *tatrixCLIOptions) {
	fs.StringVar(&o.Op, "tatrix-op", o.Op, "Tatrix operation: plan|run|status|why|pause|resume|import-evidence|rollback|watch-jobs")
	fs.StringVar(&o.Graph, "graph", o.Graph, "Tatrix campaign JSON (for plan and run)")
	fs.StringVar(&o.Trial, "trial", o.Trial, "trusted local Ada 07 offline trial binary (for run and resume)")
	fs.StringVar(&o.Manifest, "manifest", o.Manifest, "Ada 07 fixture manifest for -trial")
	fs.StringVar(&o.StateDir, "state-dir", o.StateDir, "optional directory for durable local FileStore, SQLite, Obligation, and Tatrix campaign state")
	fs.StringVar(&o.EvaluatorPin, "evaluator-pin", o.EvaluatorPin, "optional evaluator pin override for Tatrix plan")
	fs.StringVar(&o.Node, "node", o.Node, "node ID for Tatrix why")
	fs.StringVar(&o.Reason, "reason", o.Reason, "operator reason for Tatrix pause or rollback")
	fs.StringVar(&o.Target, "target", o.Target, "candidate pin digest or node ID for Tatrix rollback")
	fs.StringVar(&o.EvidencePath, "evidence", o.EvidencePath, "path to JobObservation JSON file for Tatrix import-evidence")
	fs.StringVar(&o.SortBy, "sort-by", o.SortBy, "ledger sort key for plan|run|status|resume (id|realized_impact|projected_impact|cost|uncertainty|roi)")
	fs.BoolVar(&o.SortDesc, "sort-desc", o.SortDesc, "sort Tatrix ledger descending")
	fs.IntVar(&o.MaxConcurrency, "max-concurrency", o.MaxConcurrency, "maximum concurrent offline trials for Tatrix run|resume")
	fs.StringVar(&o.NectereURL, "nectere-url", o.NectereURL, "authenticated loopback Nectere HTTP base URL for watch-jobs or live rollback")
	fs.StringVar(&o.NectereToken, "nectere-token", o.NectereToken, "Nectere bearer/sidecar auth token (falls back to ADA_NECTERE_TOKEN / NECTERE_TOKEN)")
	fs.StringVar(&o.CursorName, "cursor-name", o.CursorName, "durable Nectere completion feed cursor name for watch-jobs")
	fs.StringVar(&o.ExperimentID, "experiment-id", o.ExperimentID, "optional Nectere experiment_id filter (watch-jobs) or target (live rollback)")
	fs.StringVar(&o.DefaultNode, "default-node", o.DefaultNode, "default Tatrix node ID for unmapped ordinary product completions in watch-jobs")
	fs.StringVar(&o.ExpNodeMap, "exp-node-map", o.ExpNodeMap, "optional comma-separated experiment_id=node_id mappings for watch-jobs")
	fs.DurationVar(&o.PollInterval, "poll-interval", o.PollInterval, "poll interval for watch-jobs (default 2s)")
	fs.IntVar(&o.PageLimit, "page-limit", o.PageLimit, "completion feed page size for watch-jobs (default 100)")
	fs.BoolVar(&o.Once, "once", o.Once, "drain currently available completion feed pages once and exit in watch-jobs")
	fs.BoolVar(&o.ReconcileRollouts, "reconcile-rollouts", o.ReconcileRollouts, "reconcile active managed rollouts from local ledger during watch-jobs")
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

func runTatrixCmd(ctx context.Context, out io.Writer, opts tatrixCLIOptions) error {
	op := strings.ToLower(strings.TrimSpace(opts.Op))
	if op == "" {
		// Legacy default behavior: preview topological order when -trial is empty
		// (without writing state), or run offline trials when -trial is provided.
		if opts.Trial == "" {
			return runTatrixLegacyPreview(out, opts.Graph)
		}
		op = "run"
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
	case "import-evidence":
		return runTatrixImportEvidence(ctx, out, opts)
	case "rollback":
		return runTatrixRollback(ctx, out, opts)
	case "watch-jobs":
		return runTatrixWatchJobs(ctx, out, opts)
	default:
		return fmt.Errorf("tatrix: unknown operation %q (want plan|run|status|why|pause|resume|import-evidence|rollback|watch-jobs)", op)
	}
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
	g, err := decodeGraphFile(opts.Graph)
	if err != nil {
		return err
	}
	evalPin := strings.TrimSpace(opts.EvaluatorPin)
	if evalPin == "" {
		gp, err := filePin(opts.Graph)
		if err != nil {
			return err
		}
		evalPin = mater.TupleDigest("ada.tatrix.plan/v1", gp)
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

func runTatrixRun(ctx context.Context, out io.Writer, opts tatrixCLIOptions) error {
	g, err := decodeGraphFile(opts.Graph)
	if err != nil {
		return err
	}
	order, err := g.Order()
	if err != nil {
		return err
	}
	for _, n := range order {
		if !offlineStudy.MatchString(n.ID) {
			return fmt.Errorf("%s: not an offline Ada 07 study", n.ID)
		}
	}
	pin, execute, err := buildOfflineTrial(opts.Trial, opts.Manifest, opts.StateDir)
	if err != nil {
		return err
	}
	var report tatrix.Report
	if opts.SortBy != "" || opts.SortDesc || opts.MaxConcurrency > 0 {
		report, err = tatrix.RunWithOptions(ctx, opts.StateDir, g, pin, execute, tatrix.RunOptions{
			SortBy:         opts.SortBy,
			SortDesc:       opts.SortDesc,
			MaxConcurrency: opts.MaxConcurrency,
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

func runTatrixResume(ctx context.Context, out io.Writer, opts tatrixCLIOptions) error {
	if strings.TrimSpace(opts.StateDir) == "" {
		return errors.New("tatrix resume: -state-dir is required")
	}
	_, execute, err := buildOfflineTrial(opts.Trial, opts.Manifest, opts.StateDir)
	if err != nil {
		return err
	}
	rep, err := tatrix.Resume(ctx, opts.StateDir, execute, tatrix.RunOptions{
		SortBy:         opts.SortBy,
		SortDesc:       opts.SortDesc,
		MaxConcurrency: opts.MaxConcurrency,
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
	if opts.ReconcileRollouts {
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
		Client:           client,
		StateDir:         opts.StateDir,
		CursorName:       opts.CursorName,
		ExperimentID:     opts.ExperimentID,
		DefaultNodeID:    opts.DefaultNode,
		ExperimentToNode: expMap,
		Ledger:           ledger,
		PageLimit:        opts.PageLimit,
		PollInterval:     opts.PollInterval,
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
				recs, rErr := coord.ReconcileAllActive(ctx, false)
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
