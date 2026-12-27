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

// ErrCursorOwnerConflict is returned fail-closed when another consumer owns
// a campaign completion cursor during cutover or active polling.
var ErrCursorOwnerConflict = errors.New("tatrix-adapter: completion feed cursor owned by another active consumer")

// FeedCursor records durable replay state for one Nectere completion feed consumer.
// LastSeq is advanced and atomically persisted ONLY after Tatrix commits ImportEvidence
// and durable filtered dispositions, and only when no unresolved telemetry gaps exist.
type FeedCursor struct {
	CursorName      string            `json:"cursor_name"`
	OwnerID         string            `json:"owner_id,omitempty"`
	LastSeq         int64             `json:"last_seq"`
	LastFilteredSeq int64             `json:"last_filtered_seq,omitempty"`
	LastEventID     string            `json:"last_event_id,omitempty"`
	TotalImported   uint64            `json:"total_imported"`
	TotalFiltered   uint64            `json:"total_filtered"`
	FilteredByKind  map[string]uint64 `json:"filtered_by_kind,omitempty"`
	UpdatedAt       time.Time         `json:"updated_at"`
}

// PageDisposition summarizes a verified page immediately before durable cursor commit.
type PageDisposition struct {
	CursorName     string
	StartSeq       int64
	EndSeq         int64
	LastEventID    string
	EventsSeen     int
	ImportedCount  int
	FilteredCount  int
	FilteredByKind map[string]int
	Observations   []coretatrix.JobObservation
	Report         *coretatrix.Report
}

// FeedConsumerConfig configures the loopback Nectere completion feed consumer.
type FeedConsumerConfig struct {
	Client            *Client
	StateDir          string
	CursorName        string
	OwnerID           string
	ExperimentID      string
	AllowedSourceKind string `json:"allowed_source_kind,omitempty"`
	DefaultNodeID     string
	ExperimentToNode  map[string]string
	FlagToNode        map[string]string
	Ledger            *RolloutLedgerStore
	PageLimit         int
	PollInterval      time.Duration
	ObserveOnly       bool
	RunOptions        coretatrix.RunOptions
	ImportFn          func(ctx context.Context, dir string, obs []coretatrix.JobObservation, opts ...coretatrix.RunOptions) (coretatrix.Report, error)
	OnPageCommitted   func(ctx context.Context, info PageDisposition) error
	Now               func() time.Time
}

// PollResult summarizes one complete paginated drain pass from the durable feed.
type PollResult struct {
	CursorName         string             `json:"cursor_name"`
	StartSeq           int64              `json:"start_seq"`
	EndSeq             int64              `json:"end_seq"`
	LatestSeq          int64              `json:"latest_seq"`
	PagesFetched       int                `json:"pages_fetched"`
	EventsSeen         int                `json:"events_seen"`
	ImportedCount      int                `json:"imported_count"`
	FilteredCount      int                `json:"filtered_count"`
	SkippedNonPlan     int                `json:"skipped_non_planning"`
	OpenGaps           int                `json:"open_gaps"`
	CursorHeldByGaps   bool               `json:"cursor_held_by_gaps,omitempty"`
	ObserveOnly        bool               `json:"observe_only,omitempty"`
	EpochMismatchCount int                `json:"epoch_mismatch_count,omitempty"`
	ExperimentCounts   map[string]int     `json:"experiment_counts,omitempty"`
	Report             *coretatrix.Report `json:"report,omitempty"`
	FilteredByKind     map[string]int     `json:"filtered_by_kind,omitempty"`
}

// FeedConsumer polls Nectere's durable every-job completion feed over loopback HTTP,
// strictly enforces AllowedSourceKind isolation (defaulting to "product", supporting
// "coding", and always rejecting "eval", "doc", and "tatrix_self") to prevent
// self-feedback loops, imports outcomes into Ada Tatrix, and advances its durable
// replay cursor only after ImportEvidence succeeds and with zero open telemetry gaps.
type FeedConsumer struct {
	mu                sync.Mutex
	client            *Client
	stateDir          string
	cursorName        string
	cursorPath        string
	ownerID           string
	experimentID      string
	allowedSourceKind string
	defaultNodeID     string
	experimentToNode  map[string]string
	flagToNode        map[string]string
	ledger            *RolloutLedgerStore
	pageLimit         int
	pollInterval      time.Duration
	observeOnly       bool
	runOptions        coretatrix.RunOptions
	importFn          func(ctx context.Context, dir string, obs []coretatrix.JobObservation, opts ...coretatrix.RunOptions) (coretatrix.Report, error)
	onPageCommitted   func(ctx context.Context, info PageDisposition) error
	nowFn             func() time.Time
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
	allowedSourceKind, err := normalizeAllowedSourceKind(cfg.AllowedSourceKind)
	if err != nil {
		return nil, err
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
		client:            cfg.Client,
		stateDir:          stateDir,
		cursorName:        cursorName,
		cursorPath:        filepath.Join(stateDir, "nectere_feed_cursor_"+sanitizeFilename(cursorName)+".json"),
		ownerID:           strings.TrimSpace(cfg.OwnerID),
		experimentID:      strings.TrimSpace(cfg.ExperimentID),
		allowedSourceKind: allowedSourceKind,
		defaultNodeID:     defaultNode,
		experimentToNode:  expMap,
		flagToNode:        flagMap,
		ledger:            cfg.Ledger,
		pageLimit:         limit,
		pollInterval:      pollInterval,
		observeOnly:       cfg.ObserveOnly,
		runOptions:        cfg.RunOptions,
		importFn:          importFn,
		onPageCommitted:   cfg.OnPageCommitted,
		nowFn:             nowFn,
	}, nil
}

func normalizeAllowedSourceKind(raw string) (string, error) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" {
		return SourceKindProduct, nil
	}
	switch trimmed {
	case SourceKindProduct, SourceKindCoding:
		return trimmed, nil
	default:
		return "", fmt.Errorf("tatrix-adapter: unsupported allowed_source_kind %q (must be %q or %q)", raw, SourceKindProduct, SourceKindCoding)
	}
}

// IsAllowedSourceKind enforces strict completion feed isolation: empty allowed
// defaults strictly to "product"; only "product" and "coding" may be admitted when
// matching allowed, while "eval", "doc", "tatrix_self", empty, and unknown
// source_kinds are ALWAYS rejected fail-closed to prevent self-feedback loops.
func IsAllowedSourceKind(sourceKind, allowed string) bool {
	sk := strings.ToLower(strings.TrimSpace(sourceKind))
	al := strings.ToLower(strings.TrimSpace(allowed))
	if al == "" {
		al = SourceKindProduct
	}
	switch al {
	case SourceKindProduct, SourceKindCoding:
	default:
		return false
	}
	switch sk {
	case SourceKindProduct, SourceKindCoding:
		return sk == al
	default:
		return false
	}
}

// IsAllowedProductSourceKind enforces strict isolation: only "product" events
// may enter Ada Tatrix planning evidence. "coding", "eval", "doc", "tatrix_self",
// empty, and unknown values are excluded fail-closed to prevent self-feedback loops.
func IsAllowedProductSourceKind(sourceKind string) bool {
	return IsAllowedSourceKind(sourceKind, SourceKindProduct)
}

// Cursor loads the current persisted replay cursor from disk.
func (f *FeedConsumer) Cursor() (FeedCursor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.loadCursorLocked()
}

// ClaimCursorOwner acquires single-consumer ownership of this cursor when
// unowned or already owned by ownerID, failing closed if held by another consumer.
func (f *FeedConsumer) ClaimCursorOwner(ownerID string) (FeedCursor, error) {
	ownerID = strings.TrimSpace(ownerID)
	if ownerID == "" {
		ownerID = f.ownerID
	}
	if ownerID == "" {
		return FeedCursor{}, errors.New("tatrix-adapter: owner_id is required to claim cursor")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	lk, err := lockCursorFile(f.cursorPath + ".lock")
	if err != nil {
		return FeedCursor{}, err
	}
	if lk != nil {
		defer lk.Close()
	}
	cur, err := f.loadCursorLocked()
	if err != nil {
		return FeedCursor{}, err
	}
	if cur.OwnerID != "" && cur.OwnerID != ownerID {
		return FeedCursor{}, fmt.Errorf("%w: cursor %q held by %q (caller=%q)", ErrCursorOwnerConflict, f.cursorName, cur.OwnerID, ownerID)
	}
	cur.OwnerID = ownerID
	cur.UpdatedAt = f.nowFn()
	if err := f.saveCursorLocked(cur); err != nil {
		return FeedCursor{}, err
	}
	f.ownerID = ownerID
	return cur, nil
}

// ReleaseCursorOwner clears active cursor ownership on behalf of ownerID
// while preserving replay sequence, filtered counts, and receipts for cutover/rollback.
func (f *FeedConsumer) ReleaseCursorOwner(ownerID string) (FeedCursor, error) {
	ownerID = strings.TrimSpace(ownerID)
	if ownerID == "" {
		ownerID = f.ownerID
	}
	if ownerID == "" {
		return FeedCursor{}, errors.New("tatrix-adapter: owner_id is required to release cursor")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	lk, err := lockCursorFile(f.cursorPath + ".lock")
	if err != nil {
		return FeedCursor{}, err
	}
	if lk != nil {
		defer lk.Close()
	}
	cur, err := f.loadCursorLocked()
	if err != nil {
		return FeedCursor{}, err
	}
	if cur.OwnerID != "" && cur.OwnerID != ownerID {
		return FeedCursor{}, fmt.Errorf("%w: cannot release cursor %q owned by %q", ErrCursorOwnerConflict, f.cursorName, cur.OwnerID)
	}
	cur.OwnerID = ""
	cur.UpdatedAt = f.nowFn()
	if err := f.saveCursorLocked(cur); err != nil {
		return FeedCursor{}, err
	}
	return cur, nil
}

// TransferCursorOwner atomically transfers single-consumer cursor ownership
// from fromOwner to toOwner while preserving exact LastSeq and receipt state.
func (f *FeedConsumer) TransferCursorOwner(fromOwner, toOwner string) (FeedCursor, error) {
	fromOwner = strings.TrimSpace(fromOwner)
	toOwner = strings.TrimSpace(toOwner)
	if toOwner == "" {
		return FeedCursor{}, errors.New("tatrix-adapter: destination owner_id is required")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	lk, err := lockCursorFile(f.cursorPath + ".lock")
	if err != nil {
		return FeedCursor{}, err
	}
	if lk != nil {
		defer lk.Close()
	}
	cur, err := f.loadCursorLocked()
	if err != nil {
		return FeedCursor{}, err
	}
	if cur.OwnerID != "" && cur.OwnerID != fromOwner && cur.OwnerID != toOwner {
		return FeedCursor{}, fmt.Errorf("%w: cursor %q held by %q (expected %q)", ErrCursorOwnerConflict, f.cursorName, cur.OwnerID, fromOwner)
	}
	cur.OwnerID = toOwner
	cur.UpdatedAt = f.nowFn()
	if err := f.saveCursorLocked(cur); err != nil {
		return FeedCursor{}, err
	}
	f.ownerID = toOwner
	return cur, nil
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

// PollShadow reads currently available completion pages starting from the
// persisted replay cursor strictly read-only: it applies product-only filtering,
// experiment-to-node mapping, and epoch-mismatch diagnostics without calling
// ImportEvidence and without advancing or modifying the persisted cursor.
func (f *FeedConsumer) PollShadow(ctx context.Context) (PollResult, []coretatrix.JobObservation, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pollLocked(ctx, true, PollOptions{})
}

// PollOptions bounds a single bounded feed catch-up pass without spawning a scheduler.
type PollOptions struct {
	MaxPages  int
	MaxEvents int
}

// PollOnce drains all currently available completion pages starting from the
// persisted replay cursor. Each page commits Tatrix ImportEvidence BEFORE
// persisting the updated cursor sequence so restarts never drop events and
// replay idempotently without duplicate counting. When open telemetry gaps are
// reported on a page, cursor advancement is held until the gaps resolve.
func (f *FeedConsumer) PollOnce(ctx context.Context) (PollResult, error) {
	return f.PollBounded(ctx, PollOptions{})
}

// PollBounded drains up to opts.MaxPages / opts.MaxEvents starting from the
// persisted replay cursor while leaving any remaining events dirty on the server.
func (f *FeedConsumer) PollBounded(ctx context.Context, opts PollOptions) (PollResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	res, _, err := f.pollLocked(ctx, f.observeOnly, opts)
	return res, err
}

func (f *FeedConsumer) pollLocked(ctx context.Context, observeOnly bool, opts PollOptions) (PollResult, []coretatrix.JobObservation, error) {
	if !observeOnly {
		lk, err := lockCursorFile(f.cursorPath + ".lock")
		if err != nil {
			return PollResult{}, nil, err
		}
		if lk != nil {
			defer lk.Close()
		}
	}
	cursor, err := f.loadCursorLocked()
	if err != nil {
		return PollResult{}, nil, err
	}
	if !observeOnly && f.ownerID != "" && cursor.OwnerID != "" && cursor.OwnerID != f.ownerID {
		return PollResult{}, nil, fmt.Errorf("%w: cursor %q held by %q (caller=%q)", ErrCursorOwnerConflict, f.cursorName, cursor.OwnerID, f.ownerID)
	}
	res := PollResult{
		CursorName:       f.cursorName,
		StartSeq:         cursor.LastSeq,
		EndSeq:           cursor.LastSeq,
		ObserveOnly:      observeOnly,
		FilteredByKind:   map[string]int{},
		ExperimentCounts: map[string]int{},
	}
	var (
		shadowObs []coretatrix.JobObservation
		sinceSeq  = cursor.LastSeq
	)

	maxPages := maxPagesPerPoll
	if opts.MaxPages > 0 && opts.MaxPages < maxPages {
		maxPages = opts.MaxPages
	}
	for pageIdx := 0; pageIdx < maxPages; pageIdx++ {
		if err := ctx.Err(); err != nil {
			return res, shadowObs, err
		}
		reqLimit := f.pageLimit
		if opts.MaxEvents > 0 {
			rem := opts.MaxEvents - res.EventsSeen
			if rem <= 0 {
				break
			}
			if reqLimit <= 0 || rem < reqLimit {
				reqLimit = rem
			}
		}
		page, err := f.client.GetCompletions(ctx, CompletionsQuery{
			SinceSeq:     sinceSeq,
			Limit:        reqLimit,
			SourceKind:   f.allowedSourceKind,
			CursorName:   f.cursorName,
			ExperimentID: f.experimentID,
		})
		if err != nil {
			return res, shadowObs, err
		}
		res.PagesFetched++
		res.LatestSeq = max(res.LatestSeq, page.LatestSeq)
		res.OpenGaps = page.OpenGaps

		if len(page.Events) == 0 {
			break
		}
		events := page.Events
		if opts.MaxEvents > 0 {
			rem := opts.MaxEvents - res.EventsSeen
			if len(events) > rem {
				events = events[:rem]
			}
		}

		var (
			pageObs            []coretatrix.JobObservation
			pageFiltered       int
			pageFilteredByKind = map[string]int{}
			pageFilteredMaxSeq int64
			pageMaxSeq         = sinceSeq
			pageLastEvent      = cursor.LastEventID
			progressed         bool
		)
		for _, ev := range events {
			if ev.Seq <= sinceSeq {
				// Defensive guard against duplicate or non-monotonic server replay.
				continue
			}
			res.EventsSeen++
			if ev.Seq > pageMaxSeq {
				pageMaxSeq = ev.Seq
				pageLastEvent = ev.EventID
				progressed = true
			}
			// Defensively enforce allowed source_kind isolation even if server returned other kinds.
			if !IsAllowedSourceKind(ev.SourceKind, f.allowedSourceKind) {
				kind := strings.ToLower(strings.TrimSpace(ev.SourceKind))
				if kind == "" {
					kind = "unknown"
				}
				pageFiltered++
				pageFilteredByKind[kind]++
				if ev.Seq > pageFilteredMaxSeq {
					pageFilteredMaxSeq = ev.Seq
				}
				res.FilteredCount++
				res.FilteredByKind[kind]++
				continue
			}
			if ev.PlanningEvent != nil && !*ev.PlanningEvent {
				res.SkippedNonPlan++
				continue
			}
			nodeID := f.resolveNodeIDLocked(ev)
			obs, ok := CompletionToObservationForSourceKind(ev, nodeID, f.allowedSourceKind)
			if !ok {
				res.SkippedNonPlan++
				continue
			}
			if expID := strings.TrimSpace(ev.PrimaryExperimentID); expID != "" {
				res.ExperimentCounts[expID]++
				if f.ledger != nil && ev.RuntimeEpoch > 0 {
					if pinnedEpoch := f.ledger.PinnedEpochForExperiment(expID); pinnedEpoch > 0 && ev.RuntimeEpoch != pinnedEpoch {
						res.EpochMismatchCount++
						if !slices.Contains(obs.MissingTelemetry, "runtime_epoch_mismatch") {
							obs.MissingTelemetry = append(obs.MissingTelemetry, "runtime_epoch_mismatch")
						}
					}
				}
			}
			pageObs = append(pageObs, obs)
		}

		if !progressed {
			return res, shadowObs, fmt.Errorf("tatrix-adapter: completion feed made no sequence progress past seq=%d", sinceSeq)
		}

		if observeOnly {
			shadowObs = append(shadowObs, pageObs...)
			sinceSeq = pageMaxSeq
			res.EndSeq = pageMaxSeq
			if page.OpenGaps > 0 {
				res.CursorHeldByGaps = true
			}
			if len(events) < reqLimit && (page.LatestSeq == 0 || sinceSeq >= page.LatestSeq) {
				break
			}
			continue
		}

		// Commit invariant: persist Tatrix evidence BEFORE advancing the durable replay cursor.
		var pageRep *coretatrix.Report
		if len(pageObs) > 0 {
			rep, err := f.importFn(ctx, f.stateDir, pageObs, f.runOptions)
			if err != nil {
				return res, shadowObs, fmt.Errorf("tatrix-adapter: import evidence for seq (%d,%d]: %w", cursor.LastSeq, pageMaxSeq, err)
			}
			repCopy := rep
			res.Report = &repCopy
			pageRep = &repCopy
			res.ImportedCount += len(pageObs)
		}

		// Never advance durable cursor past an unresolved telemetry gap.
		if page.OpenGaps > 0 {
			res.CursorHeldByGaps = true
			break
		}

		if f.onPageCommitted != nil {
			if err := f.onPageCommitted(ctx, PageDisposition{
				CursorName:     f.cursorName,
				StartSeq:       sinceSeq,
				EndSeq:         pageMaxSeq,
				LastEventID:    pageLastEvent,
				EventsSeen:     res.EventsSeen,
				ImportedCount:  len(pageObs),
				FilteredCount:  pageFiltered,
				FilteredByKind: maps.Clone(pageFilteredByKind),
				Observations:   slices.Clone(pageObs),
				Report:         pageRep,
			}); err != nil {
				return res, shadowObs, fmt.Errorf("tatrix-adapter: persist page disposition for seq (%d,%d]: %w", sinceSeq, pageMaxSeq, err)
			}
		}

		if f.ownerID != "" && cursor.OwnerID == "" {
			cursor.OwnerID = f.ownerID
		}
		cursor.LastSeq = pageMaxSeq
		cursor.LastEventID = pageLastEvent
		cursor.TotalImported += uint64(len(pageObs))
		cursor.TotalFiltered += uint64(pageFiltered)
		if pageFilteredMaxSeq > cursor.LastFilteredSeq {
			cursor.LastFilteredSeq = pageFilteredMaxSeq
		}
		if len(pageFilteredByKind) > 0 {
			if cursor.FilteredByKind == nil {
				cursor.FilteredByKind = map[string]uint64{}
			}
			for k, cnt := range pageFilteredByKind {
				cursor.FilteredByKind[k] += uint64(cnt)
			}
		}
		cursor.UpdatedAt = f.nowFn()
		if err := f.saveCursorLocked(cursor); err != nil {
			return res, shadowObs, err
		}
		sinceSeq = cursor.LastSeq
		res.EndSeq = cursor.LastSeq

		// Stop once we received a short final page and caught up to LatestSeq (when reported).
		if len(events) < reqLimit && (page.LatestSeq == 0 || cursor.LastSeq >= page.LatestSeq) {
			break
		}
	}

	if len(res.FilteredByKind) == 0 {
		res.FilteredByKind = nil
	}
	if len(res.ExperimentCounts) == 0 {
		res.ExperimentCounts = nil
	}
	return res, shadowObs, nil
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
// Ada Tatrix JobObservation (zero raw user content) under strict product-only isolation.
// Returns ok=false if the event is not a valid product planning record.
func CompletionToObservation(ev CompletionEvent, nodeID string) (coretatrix.JobObservation, bool) {
	return CompletionToObservationForSourceKind(ev, nodeID, SourceKindProduct)
}

// CompletionToObservationForSourceKind converts one Nectere CompletionEvent into
// a structured Ada Tatrix JobObservation (zero raw user content) when its source_kind
// satisfies IsAllowedSourceKind(ev.SourceKind, allowedSourceKind).
func CompletionToObservationForSourceKind(ev CompletionEvent, nodeID, allowedSourceKind string) (coretatrix.JobObservation, bool) {
	if !IsAllowedSourceKind(ev.SourceKind, allowedSourceKind) {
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
