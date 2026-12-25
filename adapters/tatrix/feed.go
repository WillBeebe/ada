package tatrix

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	coretatrix "github.com/WillBeebe/ada/tatrix"
)

const (
	defaultCursorName    = "ada-tatrix"
	defaultFeedPageLimit = 100
	maxFeedPageLimit     = 1000
	maxPagesPerPoll      = 1024
	defaultPollInterval  = 2 * time.Second
	defaultOrdinaryNode  = "baseline"
)

// FeedCursor records durable replay state for one Nectere completion feed consumer.
// LastSeq is advanced and atomically persisted ONLY after Tatrix commits ImportEvidence.
type FeedCursor struct {
	CursorName    string    `json:"cursor_name"`
	LastSeq       int64     `json:"last_seq"`
	LastEventID   string    `json:"last_event_id,omitempty"`
	TotalImported uint64    `json:"total_imported"`
	TotalFiltered uint64    `json:"total_filtered"`
	UpdatedAt     time.Time `json:"updated_at"`
}

// FeedConsumerConfig configures the loopback Nectere completion feed consumer.
type FeedConsumerConfig struct {
	Client           *Client
	StateDir         string
	CursorName       string
	ExperimentID     string
	DefaultNodeID    string
	ExperimentToNode map[string]string
	FlagToNode       map[string]string
	Ledger           *RolloutLedgerStore
	PageLimit        int
	PollInterval     time.Duration
	RunOptions       coretatrix.RunOptions
	ImportFn         func(ctx context.Context, dir string, obs []coretatrix.JobObservation, opts ...coretatrix.RunOptions) (coretatrix.Report, error)
	Now              func() time.Time
}

// PollResult summarizes one complete paginated drain pass from the durable feed.
type PollResult struct {
	CursorName     string             `json:"cursor_name"`
	StartSeq       int64              `json:"start_seq"`
	EndSeq         int64              `json:"end_seq"`
	LatestSeq      int64              `json:"latest_seq"`
	PagesFetched   int                `json:"pages_fetched"`
	EventsSeen     int                `json:"events_seen"`
	ImportedCount  int                `json:"imported_count"`
	FilteredCount  int                `json:"filtered_count"`
	SkippedNonPlan int                `json:"skipped_non_planning"`
	OpenGaps       int                `json:"open_gaps"`
	Report         *coretatrix.Report `json:"report,omitempty"`
	FilteredByKind map[string]int     `json:"filtered_by_kind,omitempty"`
}

// FeedConsumer polls Nectere's durable every-job completion feed over loopback HTTP,
// strictly excludes coding/eval/doc source_kinds to prevent self-feedback loops,
// imports product outcomes into Ada Tatrix, and advances its durable replay cursor
// only after ImportEvidence succeeds.
type FeedConsumer struct {
	mu               sync.Mutex
	client           *Client
	stateDir         string
	cursorName       string
	cursorPath       string
	experimentID     string
	defaultNodeID    string
	experimentToNode map[string]string
	flagToNode       map[string]string
	ledger           *RolloutLedgerStore
	pageLimit        int
	pollInterval     time.Duration
	runOptions       coretatrix.RunOptions
	importFn         func(ctx context.Context, dir string, obs []coretatrix.JobObservation, opts ...coretatrix.RunOptions) (coretatrix.Report, error)
	nowFn            func() time.Time
}

// NewFeedConsumer creates a durable Nectere completion feed consumer.
func NewFeedConsumer(cfg FeedConsumerConfig) (*FeedConsumer, error) {
	if cfg.Client == nil {
		return nil, errors.New("tatrix-adapter: feed consumer requires a non-nil Client")
	}
	stateDir := strings.TrimSpace(cfg.StateDir)
	if stateDir == "" {
		return nil, errors.New("tatrix-adapter: feed consumer requires a non-empty StateDir")
	}
	cursorName := strings.TrimSpace(cfg.CursorName)
	if cursorName == "" {
		cursorName = defaultCursorName
	}
	limit := cfg.PageLimit
	if limit <= 0 {
		limit = defaultFeedPageLimit
	}
	if limit > maxFeedPageLimit {
		limit = maxFeedPageLimit
	}
	pollInterval := cfg.PollInterval
	if pollInterval <= 0 {
		pollInterval = defaultPollInterval
	}
	defaultNode := strings.TrimSpace(cfg.DefaultNodeID)
	if defaultNode == "" {
		defaultNode = defaultOrdinaryNode
	}
	importFn := cfg.ImportFn
	if importFn == nil {
		importFn = coretatrix.ImportEvidence
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	expMap := make(map[string]string, len(cfg.ExperimentToNode))
	maps.Copy(expMap, cfg.ExperimentToNode)
	flagMap := make(map[string]string, len(cfg.FlagToNode))
	maps.Copy(flagMap, cfg.FlagToNode)

	return &FeedConsumer{
		client:           cfg.Client,
		stateDir:         stateDir,
		cursorName:       cursorName,
		cursorPath:       filepath.Join(stateDir, "nectere_feed_cursor_"+sanitizeFilename(cursorName)+".json"),
		experimentID:     strings.TrimSpace(cfg.ExperimentID),
		defaultNodeID:    defaultNode,
		experimentToNode: expMap,
		flagToNode:       flagMap,
		ledger:           cfg.Ledger,
		pageLimit:        limit,
		pollInterval:     pollInterval,
		runOptions:       cfg.RunOptions,
		importFn:         importFn,
		nowFn:            nowFn,
	}, nil
}

// IsAllowedProductSourceKind enforces strict isolation: only "product" events
// may enter Ada Tatrix planning evidence. "coding", "eval", "doc", empty, and
// unknown values are excluded fail-closed to prevent self-feedback loops.
func IsAllowedProductSourceKind(sourceKind string) bool {
	return strings.EqualFold(strings.TrimSpace(sourceKind), SourceKindProduct)
}

// Cursor loads the current persisted replay cursor from disk.
func (f *FeedConsumer) Cursor() (FeedCursor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.loadCursorLocked()
}

// SetExperimentNodeMapping registers or updates a runtime experiment_id -> node_id mapping.
func (f *FeedConsumer) SetExperimentNodeMapping(experimentID, nodeID string) {
	experimentID = strings.TrimSpace(experimentID)
	nodeID = strings.TrimSpace(nodeID)
	if experimentID == "" || nodeID == "" {
		return
	}
	f.mu.Lock()
	f.experimentToNode[experimentID] = nodeID
	f.mu.Unlock()
}

// PollOnce drains all currently available completion pages starting from the
// persisted replay cursor. Each page commits Tatrix ImportEvidence BEFORE
// persisting the updated cursor sequence so restarts never drop events and
// replay idempotently without duplicate counting.
func (f *FeedConsumer) PollOnce(ctx context.Context) (PollResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	cursor, err := f.loadCursorLocked()
	if err != nil {
		return PollResult{}, err
	}
	res := PollResult{
		CursorName:     f.cursorName,
		StartSeq:       cursor.LastSeq,
		EndSeq:         cursor.LastSeq,
		FilteredByKind: map[string]int{},
	}

	for pageIdx := 0; pageIdx < maxPagesPerPoll; pageIdx++ {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		page, err := f.client.GetCompletions(ctx, CompletionsQuery{
			SinceSeq:     cursor.LastSeq,
			Limit:        f.pageLimit,
			SourceKind:   SourceKindProduct,
			CursorName:   f.cursorName,
			ExperimentID: f.experimentID,
		})
		if err != nil {
			return res, err
		}
		res.PagesFetched++
		res.LatestSeq = max(res.LatestSeq, page.LatestSeq)
		res.OpenGaps = page.OpenGaps

		if len(page.Events) == 0 {
			break
		}

		var (
			pageObs       []coretatrix.JobObservation
			pageFiltered  int
			pageMaxSeq    = cursor.LastSeq
			pageLastEvent = cursor.LastEventID
			progressed    bool
		)
		for _, ev := range page.Events {
			if ev.Seq <= cursor.LastSeq {
				// Defensive guard against duplicate or non-monotonic server replay.
				continue
			}
			res.EventsSeen++
			if ev.Seq > pageMaxSeq {
				pageMaxSeq = ev.Seq
				pageLastEvent = ev.EventID
				progressed = true
			}
			// Defensively enforce product-only isolation even if server returned other kinds.
			if !IsAllowedProductSourceKind(ev.SourceKind) {
				kind := strings.ToLower(strings.TrimSpace(ev.SourceKind))
				if kind == "" {
					kind = "unknown"
				}
				pageFiltered++
				res.FilteredCount++
				res.FilteredByKind[kind]++
				continue
			}
			if ev.PlanningEvent != nil && !*ev.PlanningEvent {
				res.SkippedNonPlan++
				continue
			}
			nodeID := f.resolveNodeIDLocked(ev)
			obs, ok := CompletionToObservation(ev, nodeID)
			if !ok {
				res.SkippedNonPlan++
				continue
			}
			pageObs = append(pageObs, obs)
		}

		if !progressed {
			return res, fmt.Errorf("tatrix-adapter: completion feed made no sequence progress past seq=%d", cursor.LastSeq)
		}

		// Commit invariant: persist Tatrix evidence BEFORE advancing the durable replay cursor.
		if len(pageObs) > 0 {
			rep, err := f.importFn(ctx, f.stateDir, pageObs, f.runOptions)
			if err != nil {
				return res, fmt.Errorf("tatrix-adapter: import evidence for seq (%d,%d]: %w", cursor.LastSeq, pageMaxSeq, err)
			}
			repCopy := rep
			res.Report = &repCopy
			res.ImportedCount += len(pageObs)
		}

		cursor.LastSeq = pageMaxSeq
		cursor.LastEventID = pageLastEvent
		cursor.TotalImported += uint64(len(pageObs))
		cursor.TotalFiltered += uint64(pageFiltered)
		cursor.UpdatedAt = f.nowFn()
		if err := f.saveCursorLocked(cursor); err != nil {
			return res, err
		}
		res.EndSeq = cursor.LastSeq

		// Stop once we received a short final page and caught up to LatestSeq (when reported).
		if len(page.Events) < f.pageLimit && (page.LatestSeq == 0 || cursor.LastSeq >= page.LatestSeq) {
			break
		}
	}

	if len(res.FilteredByKind) == 0 {
		res.FilteredByKind = nil
	}
	return res, nil
}

// WatchOptions configures FeedConsumer.Watch execution.
type WatchOptions struct {
	Once   bool
	WakeCh <-chan struct{}
	OnPoll func(PollResult) error
}

// Watch catches up from the persisted replay cursor on startup and then reacts
// to explicit wake hints or bounded poll intervals until ctx is cancelled (or
// after the initial catch-up when Once is true).
func (f *FeedConsumer) Watch(ctx context.Context, opts WatchOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	runPass := func() error {
		res, err := f.PollOnce(ctx)
		if err != nil {
			return err
		}
		if opts.OnPoll != nil && (opts.Once || res.EventsSeen > 0 || res.ImportedCount > 0) {
			if err := opts.OnPoll(res); err != nil {
				return err
			}
		}
		return nil
	}

	if err := runPass(); err != nil {
		return err
	}
	if opts.Once {
		return nil
	}

	ticker := time.NewTicker(f.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-opts.WakeCh:
			if err := runPass(); err != nil {
				return err
			}
		case <-ticker.C:
			if err := runPass(); err != nil {
				return err
			}
		}
	}
}

// CompletionToObservation converts one Nectere CompletionEvent into a structured
// Ada Tatrix JobObservation (zero raw user content). Returns ok=false if the
// event is not a valid product planning record.
func CompletionToObservation(ev CompletionEvent, nodeID string) (coretatrix.JobObservation, bool) {
	if !IsAllowedProductSourceKind(ev.SourceKind) {
		return coretatrix.JobObservation{}, false
	}
	if ev.PlanningEvent != nil && !*ev.PlanningEvent {
		return coretatrix.JobObservation{}, false
	}
	jobID := strings.TrimSpace(ev.JobID)
	if jobID == "" {
		jobID = strings.TrimSpace(ev.EventID)
	}
	nodeID = strings.TrimSpace(nodeID)
	if jobID == "" || nodeID == "" {
		return coretatrix.JobObservation{}, false
	}
	gen := uint64(ev.TerminalGen)
	if gen == 0 {
		gen = 1
	}
	arm := strings.ToLower(strings.TrimSpace(ev.PrimaryArm))
	if arm == "" {
		arm = "control"
	}
	isTreatment := ev.HasExposure && arm == "treatment"
	holdout := strings.EqualFold(strings.TrimSpace(ev.Cohort), "holdout")

	status := strings.ToLower(strings.TrimSpace(ev.TerminalStatus))
	hasError := ev.ErrorCount > 0 || status == "failed" || status == "error" || status == "timeout" || status == "timed_out"

	missing := slices.Clone(ev.MissingDataFlags)
	if ev.TelemetryComplete != nil && !*ev.TelemetryComplete && len(missing) == 0 {
		missing = append(missing, "telemetry_incomplete")
	}

	var tailLatency float64
	if ev.DurationMs > 0 {
		tailLatency = float64(ev.DurationMs)
	}

	return coretatrix.JobObservation{
		JobID:              jobID,
		TerminalGeneration: gen,
		NodeID:             nodeID,
		Cohort:             "prod",
		ActuallyExposed:    ev.HasExposure,
		HoldoutSplit:       holdout,
		IsTreatment:        isTreatment,
		Arm:                arm,
		Quality:            ev.QualityScore,
		FirstPassAccept:    ev.FirstPassAccepted,
		Rework:             ev.ReworkCount > 0,
		InferenceCostUSD:   ev.CostUSD,
		DurationMS:         ev.DurationMs,
		HasError:           hasError,
		TailLatencyMS:      tailLatency,
		MissingTelemetry:   missing,
	}, true
}

func (f *FeedConsumer) resolveNodeIDLocked(ev CompletionEvent) string {
	expID := strings.TrimSpace(ev.PrimaryExperimentID)
	if expID != "" {
		if nodeID := f.experimentToNode[expID]; nodeID != "" {
			return nodeID
		}
		if f.ledger != nil {
			if nodeID := f.ledger.NodeForExperiment(expID); nodeID != "" {
				return nodeID
			}
		}
	}
	flagKey := strings.TrimSpace(ev.PrimaryFlagKey)
	if flagKey != "" {
		if nodeID := f.flagToNode[flagKey]; nodeID != "" {
			return nodeID
		}
		if f.ledger != nil {
			if nodeID := f.ledger.NodeForFlag(flagKey); nodeID != "" {
				return nodeID
			}
		}
	}
	if expID != "" {
		return expID
	}
	return f.defaultNodeID
}

func (f *FeedConsumer) loadCursorLocked() (FeedCursor, error) {
	raw, err := os.ReadFile(f.cursorPath)
	if err != nil {
		if os.IsNotExist(err) {
			return FeedCursor{CursorName: f.cursorName}, nil
		}
		return FeedCursor{}, fmt.Errorf("tatrix-adapter: read feed cursor: %w", err)
	}
	var cur FeedCursor
	if err := json.Unmarshal(raw, &cur); err != nil {
		return FeedCursor{}, fmt.Errorf("tatrix-adapter: decode feed cursor: %w", err)
	}
	if cur.CursorName == "" {
		cur.CursorName = f.cursorName
	}
	return cur, nil
}

func (f *FeedConsumer) saveCursorLocked(cur FeedCursor) error {
	return atomicWriteJSON(f.cursorPath, cur)
}

func sanitizeFilename(name string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(name) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return defaultCursorName
	}
	return b.String()
}

func atomicWriteJSON(path string, v any) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return fmt.Errorf("tatrix-adapter: mkdir %s: %w", dir, err)
	}
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("tatrix-adapter: marshal %s: %w", filepath.Base(path), err)
	}
	raw = append(raw, '\n')
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("tatrix-adapter: create temp for %s: %w", filepath.Base(path), err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}
