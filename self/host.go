// Package self implements the I1 local composition root (SelfHost) in this
// file, wiring accepted Q0 (SelfReader + SelfExplainer), S6 (ReflectionEngine,
// opt-in host-owned sealed QuestionJournal persistence, WakeSink, and a single
// bounded serialized event consumer), and S7 (ExperimentReader) behind
// independent default-off FeatureFlags.
//
// This file stays strictly pure stdlib + self/internal/... (never imports
// ada/adapters/self/... or sharedstore). FeatureFlags.SharedStore and
// FeatureFlags.Enabled==false both fail closed.
package self

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/ada/self/internal/reflectionpolicy"
)

// JournalPersistence is the strictly host-owned, opt-in persistence boundary
// for a single audience's sealed QuestionJournalSnapshot. Neither method is
// invoked when FeatureFlags.Reflection is false, and Save is never invoked
// during read-only inspection.
type JournalPersistence interface {
	Load(ctx context.Context, audience Audience) (QuestionJournalSnapshot, bool, error)
	Save(ctx context.Context, snapshot QuestionJournalSnapshot) error
}

// EventConsumerConfig sets explicit hard bounds for the single serialized
// reflection event consumer. All-zero bounds leave the consumer disabled (fail
// closed on enqueue/consume); partial, negative, or out-of-range bounds are
// rejected at NewSelfHost.
type EventConsumerConfig struct {
	MaxQueue     int
	MaxBatch     int
	MaxItemBytes int
}

// Validate checks that every bound is strictly positive and within v1 ceilings.
func (c EventConsumerConfig) Validate() error {
	if c.MaxQueue <= 0 || c.MaxQueue > MaxListItems {
		return NewError(DiagIncompatible, fmt.Sprintf("event consumer maxQueue %d out of range 1..%d", c.MaxQueue, MaxListItems), ErrInvalid)
	}
	if c.MaxBatch <= 0 || c.MaxBatch > c.MaxQueue {
		return NewError(DiagIncompatible, fmt.Sprintf("event consumer maxBatch %d out of range 1..%d", c.MaxBatch, c.MaxQueue), ErrInvalid)
	}
	if c.MaxItemBytes <= 0 || c.MaxItemBytes > MaxObjectBytes {
		return NewError(DiagIncompatible, fmt.Sprintf("event consumer maxItemBytes %d out of range 1..%d", c.MaxItemBytes, MaxObjectBytes), ErrInvalid)
	}
	return nil
}

// HostEventKind identifies the closed set of events accepted by SelfHost's
// bounded serialized event consumer.
type HostEventKind string

const (
	HostEventDiscrepancy HostEventKind = "discrepancy_window"
	HostEventQuestion    HostEventKind = "question_request"
	HostEventDevelopment HostEventKind = "development_outcome"
	HostEventRetryWake   HostEventKind = "retry_wake"
	HostEventProposal    HostEventKind = "proposal"
)

// HostEvent is one bounded, audience-scoped event presented to SelfHost's
// serialized event consumer. Self-generated events and execution/launch
// requests are rejected fail-closed without executing external effects.
type HostEvent struct {
	ID               string              `json:"id"`
	Kind             HostEventKind       `json:"kind"`
	SourceKind       string              `json:"sourceKind,omitempty"`
	Audience         Audience            `json:"audience"`
	TriggerRef       *Ref                `json:"triggerRef,omitempty"`
	QuestionRef      *Ref                `json:"questionRef,omitempty"`
	DedupKey         string              `json:"dedupKey,omitempty"`
	Discrepancy      *DiscrepancyRequest `json:"discrepancy,omitempty"`
	Question         *QuestionRequest    `json:"question,omitempty"`
	DevelopmentEntry *DevelopmentEntry   `json:"developmentEntry,omitempty"`
	RetryReason      string              `json:"retryReason,omitempty"`
	RequestedAction  string              `json:"requestedAction,omitempty"`
}

// Clone returns a defensive deep copy of e.
func (e HostEvent) Clone() HostEvent {
	e.TriggerRef = e.TriggerRef.Clone()
	e.QuestionRef = e.QuestionRef.Clone()
	if e.DevelopmentEntry != nil {
		cp := e.DevelopmentEntry.Clone()
		e.DevelopmentEntry = &cp
	}
	if e.Discrepancy != nil {
		cp := *e.Discrepancy
		cp.Dependencies = slices.Clone(cp.Dependencies)
		cp.SourceIDs = slices.Clone(cp.SourceIDs)
		cp.LabelRefs = slices.Clone(cp.LabelRefs)
		cp.WindowA.Receipts = cloneSlice(cp.WindowA.Receipts)
		cp.WindowB.Receipts = cloneSlice(cp.WindowB.Receipts)
		e.Discrepancy = &cp
	}
	if e.Question != nil {
		cp := *e.Question
		cp.Dependencies = slices.Clone(cp.Dependencies)
		cp.SourceIDs = slices.Clone(cp.SourceIDs)
		cp.LabelRefs = slices.Clone(cp.LabelRefs)
		cp.EvidenceDigests = slices.Clone(cp.EvidenceDigests)
		e.Question = &cp
	}
	return e
}

// HostEventOutcome records the deterministic result of processing one event.
type HostEventOutcome struct {
	EventID            string             `json:"eventId"`
	Kind               HostEventKind      `json:"kind"`
	Processed          bool               `json:"processed"`
	SelfTriggerBlocked bool               `json:"selfTriggerBlocked,omitempty"`
	LaunchBlocked      bool               `json:"launchBlocked,omitempty"`
	DuplicateCoalesced bool               `json:"duplicateCoalesced,omitempty"`
	WakeEmitted        bool               `json:"wakeEmitted,omitempty"`
	WakeCoalesced      bool               `json:"wakeCoalesced,omitempty"`
	Result             *DiscrepancyResult `json:"result,omitempty"`
	Diagnostic         DiagnosticCode     `json:"diagnostic,omitempty"`
	Reason             string             `json:"reason,omitempty"`
}

// SelfHostConfig configures one single-audience I1 local SelfHost.
// FeatureFlags default to all-false (dark by default).
type SelfHostConfig struct {
	Flags          FeatureFlags
	Audience       Audience
	Reader         ReaderConfig
	Development    ExperimentReader
	EvidenceByRef  map[Ref]EvidenceRef
	ClaimLabels    map[Ref][]string
	EvidenceLabels map[Ref][]string
	Reflection     ReflectionPolicy
	Journal        *QuestionJournal
	Persistence    JournalPersistence
	Proposer       Proposer
	WakeSink       WakeSink
	Events         EventConsumerConfig
}

// SelfHost is the single-audience I1 composition root keeping Q0 inspection,
// S7 development reading, and S6 reflection/journal/event consumption strictly
// separated behind independent default-off switches.
//
// Lock ordering (never inverted, never held across re-entrant AdmissionGuard):
// consumeMu -> opMu -> ReflectionEngine.journal.mu -> AdmissionGuard.
type SelfHost struct {
	flags          FeatureFlags
	audience       Audience
	reader         *SelfReader
	explainer      *SelfExplainer
	dev            ExperimentReader
	evidenceByRef  map[Ref]EvidenceRef
	claimLabels    map[Ref][]string
	evidenceLabels map[Ref][]string

	policy      ReflectionPolicy
	persistence JournalPersistence
	proposer    Proposer
	rawWake     WakeSink
	revStore    RevocationStore
	revUnc      func(context.Context, Audience) (bool, error)
	clock       func() time.Time
	eventCfg    EventConsumerConfig

	stateMu    sync.Mutex
	closed     bool
	consumeMu  sync.Mutex
	opMu       sync.Mutex
	reflection *ReflectionEngine
	lastSaved  Digest
	wakeHook   *persistBeforeWakeSink

	queueMu sync.Mutex
	queue   []HostEvent
}

// NewSelfHost validates cfg and constructs a single-audience local SelfHost.
// SharedStore==true and Enabled==false both fail closed with ErrUnavailable.
func NewSelfHost(ctx context.Context, cfg SelfHostConfig) (*SelfHost, error) {
	if err := ctx.Err(); err != nil {
		return nil, NewError(DiagUnavailable, "self host init cancelled", err)
	}
	if cfg.Flags.SharedStore || cfg.Reader.Flags.SharedStore {
		return nil, NewError(DiagUnavailable, "shared store is disabled in Q1/I1 local host", ErrUnavailable)
	}
	if !cfg.Flags.Enabled {
		return nil, NewError(DiagUnavailable, "self host is disabled", ErrUnavailable)
	}
	if err := cfg.Audience.Validate(); err != nil {
		return nil, err
	}
	if cfg.Reader.Flags != (FeatureFlags{}) && cfg.Reader.Flags != cfg.Flags {
		return nil, NewError(DiagIncompatible, "reader feature flags must match host flags or be zero", ErrInvalid)
	}
	if cfg.Journal != nil && cfg.Persistence != nil {
		return nil, NewError(DiagIncompatible, "host accepts either Journal or Persistence, not both", ErrInvalid)
	}
	if cfg.Events != (EventConsumerConfig{}) {
		if err := cfg.Events.Validate(); err != nil {
			return nil, err
		}
	}

	rc := cfg.Reader
	rc.Flags = cfg.Flags
	if rc.Clock == nil {
		rc.Clock = func() time.Time { return time.Now().UTC() }
	}
	reader, err := NewSelfReader(rc)
	if err != nil {
		return nil, err
	}
	h := &SelfHost{
		flags:          cfg.Flags,
		audience:       cfg.Audience,
		reader:         reader,
		evidenceByRef:  maps.Clone(cfg.EvidenceByRef),
		claimLabels:    cloneLabelMap(cfg.ClaimLabels),
		evidenceLabels: cloneLabelMap(cfg.EvidenceLabels),
		policy:         cfg.Reflection,
		clock:          rc.Clock,
		eventCfg:       cfg.Events,
	}
	if cfg.Flags.DevelopmentReader && cfg.Development != nil {
		h.dev = &guardedExperimentReader{host: h, inner: cfg.Development}
	}
	exp, err := h.newExplainer(h.dev, nil)
	if err != nil {
		_ = reader.Close()
		return nil, err
	}
	h.explainer = exp

	if cfg.Flags.Reflection {
		h.persistence = cfg.Persistence
		h.proposer = cfg.Proposer
		h.rawWake = cfg.WakeSink
		if rc.Revocations != nil {
			h.revStore = &guardedRevocationStore{reader: reader, audience: cfg.Audience, inner: rc.Revocations}
		}
		if rc.RevocationUncertain != nil {
			h.revUnc = func(rctx context.Context, aud Audience) (bool, error) {
				var (
					unc  bool
					uerr error
				)
				if gerr := reader.withAdmissionGuard(rctx, aud, func() error {
					unc, uerr = rc.RevocationUncertain(rctx, aud)
					return nil
				}); gerr != nil {
					return true, gerr
				}
				return unc, uerr
			}
		}
		var journal *QuestionJournal
		switch {
		case cfg.Persistence != nil:
			snap, found, lerr := cfg.Persistence.Load(ctx, cfg.Audience)
			if lerr != nil {
				_ = reader.Close()
				return nil, NewError(DiagOutcomeUncertain, "load reflection journal failed", errors.Join(ErrOutcomeUncertain, lerr))
			}
			if found {
				journal, err = RestoreQuestionJournal(cfg.Audience, cfg.Reflection, snap)
				if err != nil {
					_ = reader.Close()
					return nil, err
				}
				h.lastSaved = snap.SnapshotDigest
			} else {
				journal, err = NewQuestionJournal(cfg.Audience)
			}
		case cfg.Journal != nil:
			if !cfg.Journal.Audience().Equal(cfg.Audience) {
				_ = reader.Close()
				return nil, NewNotVisibleError()
			}
			journal = cfg.Journal
		default:
			journal, err = NewQuestionJournal(cfg.Audience)
		}
		if err != nil {
			_ = reader.Close()
			return nil, err
		}
		if err := h.installReflectionLocked(journal); err != nil {
			_ = reader.Close()
			return nil, err
		}
	}
	return h, nil
}

func cloneLabelMap(in map[Ref][]string) map[Ref][]string {
	if in == nil {
		return nil
	}
	out := make(map[Ref][]string, len(in))
	for k, v := range in {
		out[k] = slices.Clone(v)
	}
	return out
}

func (h *SelfHost) installReflectionLocked(journal *QuestionJournal) error {
	var sink WakeSink
	if h.rawWake != nil {
		hook := &persistBeforeWakeSink{host: h, inner: h.rawWake}
		h.wakeHook = hook
		sink = hook
	} else {
		h.wakeHook = nil
	}
	eng, err := NewReflectionEngine(ReflectionConfig{
		Flags:               h.flags,
		Audience:            h.audience,
		Policy:              h.policy,
		Journal:             journal,
		Proposer:            h.proposer,
		WakeSink:            sink,
		Revocations:         h.revStore,
		RevocationUncertain: h.revUnc,
		Clock:               h.clock,
	})
	if err != nil {
		return err
	}
	h.stateMu.Lock()
	h.reflection = eng
	h.stateMu.Unlock()
	return nil
}

func (h *SelfHost) currentReflection() *ReflectionEngine {
	if h == nil {
		return nil
	}
	h.stateMu.Lock()
	eng := h.reflection
	h.stateMu.Unlock()
	return eng
}

func (h *SelfHost) newExplainer(dev ExperimentReader, qs []Question) (*SelfExplainer, error) {
	return NewSelfExplainer(ExplainerConfig{
		Reader:         h.reader,
		Development:    dev,
		EvidenceByRef:  h.evidenceByRef,
		ClaimLabels:    h.claimLabels,
		EvidenceLabels: h.evidenceLabels,
		Questions:      qs,
	})
}

func (h *SelfHost) checkOpen() error {
	if h == nil || !h.flags.Enabled || h.flags.SharedStore {
		return NewError(DiagUnavailable, "self host is disabled", ErrUnavailable)
	}
	h.stateMu.Lock()
	closed := h.closed
	h.stateMu.Unlock()
	if closed {
		return NewError(DiagUnavailable, "self host closed", ErrUnavailable)
	}
	return nil
}

func (h *SelfHost) checkReflectionEnabled() error {
	if err := h.checkOpen(); err != nil {
		return err
	}
	if !h.flags.Reflection || h.currentReflection() == nil {
		return NewError(DiagUnavailable, "self reflection is disabled", ErrUnavailable)
	}
	return nil
}

// Flags returns a copy of the immutable FeatureFlags bound to h.
func (h *SelfHost) Flags() FeatureFlags {
	if h == nil {
		return FeatureFlags{}
	}
	return h.flags
}

// Audience returns a copy of the exact Audience bound to h.
func (h *SelfHost) Audience() Audience {
	if h == nil {
		return Audience{}
	}
	return h.audience
}

// Reader returns the host's read-only SelfReader.
func (h *SelfHost) Reader() *SelfReader {
	if h == nil {
		return nil
	}
	return h.reader
}

// Explainer returns the host's read-only SelfExplainer (wired with Development
// only when Flags.DevelopmentReader is true).
func (h *SelfHost) Explainer() *SelfExplainer {
	if h == nil {
		return nil
	}
	return h.explainer
}

// AutoReflectionEnabled reports whether reflection and its policy bounds are active.
func (h *SelfHost) AutoReflectionEnabled() bool {
	if h.checkOpen() != nil || !h.flags.Reflection {
		return false
	}
	eng := h.currentReflection()
	return eng != nil && eng.AutoReflectionEnabled()
}

// EventConsumerEnabled reports whether reflection is active and explicit event
// consumer bounds are configured.
func (h *SelfHost) EventConsumerEnabled() bool {
	return h.checkReflectionEnabled() == nil && h.eventCfg.Validate() == nil
}

// QueueLen returns the current number of buffered events in the bounded queue.
func (h *SelfHost) QueueLen() int {
	if h == nil {
		return 0
	}
	h.queueMu.Lock()
	defer h.queueMu.Unlock()
	return len(h.queue)
}

// Close idempotently closes h, clears buffered events, and closes the reader
// (detaching subscriptions and dropping caches) without writing to persistence.
func (h *SelfHost) Close() error {
	if h == nil {
		return nil
	}
	h.stateMu.Lock()
	if h.closed {
		h.stateMu.Unlock()
		return nil
	}
	h.closed = true
	h.stateMu.Unlock()
	h.queueMu.Lock()
	h.queue = nil
	h.queueMu.Unlock()
	if h.reader != nil {
		return h.reader.Close()
	}
	return nil
}

// Read compiles one bounded immutable Reading strictly for h's bound Audience.
func (h *SelfHost) Read(ctx context.Context, binding ReadingBinding, ledger LiveLedgerSnapshot, limits Limits) (Reading, error) {
	if err := h.checkOpen(); err != nil {
		return Reading{}, err
	}
	if !binding.Audience.Equal(h.audience) {
		return Reading{}, NewNotVisibleError()
	}
	return h.reader.Read(ctx, binding, ledger, limits)
}

// ReadPrepared compiles and validates one PreparedReading for h's bound Audience.
func (h *SelfHost) ReadPrepared(ctx context.Context, req ReadRequest) (PreparedReading, error) {
	if err := h.checkOpen(); err != nil {
		return PreparedReading{}, err
	}
	if !req.Binding.Audience.Equal(h.audience) {
		return PreparedReading{}, NewNotVisibleError()
	}
	return h.reader.ReadPrepared(ctx, req)
}

// Development inspects visible development evidence independently of Reflection.
// Produces zero reflection calls, wakes, or journal writes.
func (h *SelfHost) Development(ctx context.Context, binding ReadingBinding, limits Limits) (DevelopmentResult, error) {
	if err := h.checkOpen(); err != nil {
		return DevelopmentResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return DevelopmentResult{}, NewError(DiagUnavailable, "development read cancelled", err)
	}
	if !binding.Audience.Equal(h.audience) {
		return DevelopmentResult{}, NewNotVisibleError()
	}
	if !h.flags.DevelopmentReader || h.dev == nil {
		return h.explainer.Development(ctx, binding, limits)
	}
	var (
		hasVer bool
		expVer uint64
	)
	if h.reader.cfg.AdmissionVersion != nil {
		if err := h.reader.withAdmissionGuard(ctx, h.audience, func() error {
			v, verr := h.reader.cfg.AdmissionVersion(ctx, h.audience)
			if verr != nil {
				return NewError(DiagOutcomeUncertain, "admission version error", ErrOutcomeUncertain)
			}
			expVer, hasVer = v, true
			return nil
		}); err != nil {
			return DevelopmentResult{}, err
		}
	}
	probe := &guardedExperimentReader{
		host:    h,
		inner:   h.dev.(*guardedExperimentReader).inner,
		pinned:  true,
		binding: binding,
		hasVer:  hasVer,
		expVer:  expVer,
	}
	exp, err := h.newExplainer(probe, nil)
	if err != nil {
		return DevelopmentResult{}, err
	}
	res, err := exp.Development(ctx, binding, limits)
	if err != nil {
		return DevelopmentResult{}, err
	}
	if probe.fatalErr != nil {
		return DevelopmentResult{}, probe.fatalErr
	}
	return res, nil
}

// Questions returns deep-cloned visible open questions using the host's
// admission guard, live revocation set, and SelfExplainer's visibility filter.
// Produces zero journal writes.
func (h *SelfHost) Questions(ctx context.Context, binding ReadingBinding, limits Limits) (QuestionResult, error) {
	if err := h.checkOpen(); err != nil {
		return QuestionResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return QuestionResult{}, NewError(DiagUnavailable, "questions read cancelled", err)
	}
	if !binding.Audience.Equal(h.audience) {
		return QuestionResult{}, NewNotVisibleError()
	}
	eng := h.currentReflection()
	if !h.flags.Reflection || eng == nil {
		return h.explainer.Questions(ctx, binding, limits)
	}
	allQR, err := eng.Questions(h.audience, nil)
	if err != nil {
		return QuestionResult{}, err
	}
	snap1, err := h.captureRevocationState(ctx, binding)
	if err != nil {
		return QuestionResult{}, err
	}
	visible := make([]Question, 0, len(allQR))
	for _, qr := range allQR {
		if qr.Question.Status != QuestionStatusOpen {
			continue
		}
		if h.questionRecordVisible(qr, snap1.recs, snap1.denied, snap1.dropAll) {
			visible = append(visible, qr.Question.Clone())
		}
	}
	exp, err := h.newExplainer(h.dev, visible)
	if err != nil {
		return QuestionResult{}, err
	}
	res, err := exp.Questions(ctx, binding, limits)
	if err != nil {
		return QuestionResult{}, err
	}
	snap2, err := h.captureRevocationState(ctx, binding)
	if err != nil {
		return QuestionResult{}, err
	}
	if !snap1.sameDisclosure(snap2) {
		return QuestionResult{}, NewError(DiagPinChanged, "revocation state changed during question read", ErrRevoked)
	}
	return res, nil
}

type revocationSnapshot struct {
	recs      []RevocationRecord
	denied    []string
	dropAll   bool
	watermark string
	digest    Digest
	version   uint64
	hostPin   string
}

func (r revocationSnapshot) sameDisclosure(other revocationSnapshot) bool {
	return r.watermark == other.watermark && r.digest == other.digest && r.version == other.version &&
		r.dropAll == other.dropAll && r.hostPin == other.hostPin && slices.Equal(r.denied, other.denied)
}

func (h *SelfHost) captureRevocationState(ctx context.Context, binding ReadingBinding) (revocationSnapshot, error) {
	var out revocationSnapshot
	subj, pk := h.audience.SubjectID(), h.audience.PartitionKey()
	err := h.reader.withAdmissionGuard(ctx, h.audience, func() error {
		if h.reader.cfg.AdmissionVersion != nil {
			v, verr := h.reader.cfg.AdmissionVersion(ctx, h.audience)
			if verr != nil {
				return NewError(DiagOutcomeUncertain, "admission version error", ErrOutcomeUncertain)
			}
			out.version = v
		}
		if unc, uerr := h.reader.checkRevocationUncertain(ctx, h.audience); uerr != nil || unc {
			return NewError(DiagOutcomeUncertain, "revocation state uncertain", ErrOutcomeUncertain)
		}
		recs, wm, hasRev, rerr := h.reader.loadRevocations(ctx, subj, pk)
		if rerr != nil {
			return NewError(DiagOutcomeUncertain, "revocation load uncertain", ErrOutcomeUncertain)
		}
		if hasRev && binding.RevocationWatermark != "" && wm != binding.RevocationWatermark {
			return NewError(DiagPinChanged, "revocation watermark mismatch", ErrRevoked)
		}
		if h.reader.cfg.LiveHostState != nil {
			hs, herr := h.reader.cfg.LiveHostState(ctx, h.audience)
			if herr != nil {
				return NewError(DiagOutcomeUncertain, "live host state unavailable", ErrOutcomeUncertain)
			}
			if binding.GenerationID != "" {
				if verr := validateExplainerHostState(hs, binding); verr != nil {
					return verr
				}
			} else if hs.Quarantined {
				return NewError(DiagOutcomeUncertain, "host quarantined", ErrQuarantined)
			}
			out.hostPin = hs.PolicyRevision + "\x00" + hs.DisclosureRevision + "\x00" + hs.RevocationWatermark + "\x00" + hs.HostStateRevision
			if hs.HistoricDisclosure != nil {
				out.denied = sortedUniqueStrings(hs.HistoricDisclosure.DeniedRefs)
				out.dropAll = hs.HistoricDisclosure.DropAllHistoricRefs
			}
		}
		dig, derr := DomainDigest("sui.host.revset/v1", 1, recs)
		if derr != nil {
			return derr
		}
		out.recs = recs
		out.watermark = wm
		out.digest = dig
		return nil
	})
	return out, err
}

func recordSupportBlocked(subj Subject, pk string, refs []Ref, sourceIDs, extraIDs, labelRefs []string, pairs []SourceRecordRef, recs []RevocationRecord, denied []string) bool {
	col := &itemCollector{subject: subj, partKey: pk, revs: recs, denied: denied}
	allIDs := make([]string, 0, len(extraIDs)+len(refs)*2)
	for _, r := range refs {
		if r.ScopeRef != pk || refBlockedInScope(subj, pk, r.ID, r.ScopeRef, recs, denied) || refBlockedInScope(subj, pk, string(r.Digest), r.ScopeRef, recs, denied) {
			return true
		}
		allIDs = append(allIDs, r.ID, string(r.Digest))
	}
	for _, id := range extraIDs {
		if id == "" {
			continue
		}
		if refBlockedInScope(subj, pk, id, pk, recs, denied) || labelsBlocked(subj, pk, id, labelRefs, recs, denied) {
			return true
		}
		allIDs = append(allIDs, id)
	}
	if labelsBlocked(subj, pk, "", labelRefs, recs, denied) ||
		slices.ContainsFunc(sourceIDs, col.sourceBlocked) ||
		slices.ContainsFunc(pairs, func(sr SourceRecordRef) bool {
			return col.sourceBlocked(sr.SourceID) || refBlockedInScope(subj, pk, sr.RecordID, pk, recs, denied)
		}) {
		return true
	}
	for _, rev := range recs {
		if rev.AppliesTo(subj, pk, "", "", labelRefs) ||
			slices.ContainsFunc(allIDs, func(id string) bool { return rev.AppliesTo(subj, pk, "", id, labelRefs) }) ||
			slices.ContainsFunc(pairs, func(sr SourceRecordRef) bool { return rev.AppliesTo(subj, pk, sr.SourceID, sr.RecordID, labelRefs) }) {
			return true
		}
		for _, sid := range sourceIDs {
			if rev.AppliesTo(subj, pk, sid, "", labelRefs) ||
				slices.ContainsFunc(allIDs, func(id string) bool { return rev.AppliesTo(subj, pk, sid, id, labelRefs) }) {
				return true
			}
		}
	}
	return false
}

func (h *SelfHost) questionRecordVisible(qr QuestionRecord, recs []RevocationRecord, denied []string, dropAll bool) bool {
	if dropAll || !qr.Question.Audience.Equal(h.audience) {
		return false
	}
	subj, pk := h.audience.SubjectID(), h.audience.PartitionKey()
	refs := slices.Concat([]Ref{qr.Question.ObjectiveRef, qr.Question.TriggerRef}, qr.Question.Dependencies)
	if qr.ResolutionRef != nil {
		refs = append(refs, *qr.ResolutionRef)
	}
	extraIDs := make([]string, 0, len(qr.EvidenceRecordIDs)+len(qr.EvidenceSetDigests)+3)
	extraIDs = append(extraIDs, qr.Question.ID, qr.Question.DedupKey, string(qr.EvidenceSetDigest))
	for _, d := range qr.EvidenceSetDigests {
		extraIDs = append(extraIDs, string(d))
	}
	extraIDs = append(extraIDs, qr.EvidenceRecordIDs...)
	revSet := buildExplainRevocationSet(subj, pk, recs, denied, nil)
	return !questionRecordHiddenByRevocation(qr, &revSet) &&
		!recordSupportBlocked(subj, pk, refs, qr.SourceIDs, extraIDs, qr.LabelRefs, qr.SourceRecordRefs, recs, denied)
}

func (h *SelfHost) journalSnapshotVisible(js QuestionJournalSnapshot, rs revocationSnapshot) bool {
	subj, pk := h.audience.SubjectID(), h.audience.PartitionKey()
	if rs.dropAll || !js.Audience.Equal(h.audience) || !js.Subject.Equal(subj) || js.Partition != pk ||
		slices.ContainsFunc(rs.recs, func(rev RevocationRecord) bool { return rev.AppliesTo(subj, pk, "", "", nil) }) {
		return false
	}
	revSet := buildExplainRevocationSet(subj, pk, rs.recs, rs.denied, nil)
	for _, qr := range js.Questions {
		if !h.questionRecordVisible(qr, rs.recs, rs.denied, false) {
			return false
		}
	}
	for _, pr := range js.Proposals {
		refs := slices.Concat([]Ref{pr.Proposal.QuestionRef}, pr.Proposal.EvidenceRefs)
		if !pr.Audience.Equal(h.audience) || proposalHiddenByRevocation(pr, &revSet) ||
			recordSupportBlocked(subj, pk, refs, pr.SourceIDs, []string{pr.Proposal.ID, string(pr.ContentDigest)}, pr.LabelRefs, nil, rs.recs, rs.denied) {
			return false
		}
	}
	for _, e := range js.Entries {
		if !e.Audience.Equal(h.audience) ||
			recordSupportBlocked(subj, pk, nil, nil, []string{e.QuestionID, e.ProposalID, e.DedupKey, string(e.EvidenceSetDigest), string(e.ContentDigest)}, nil, nil, rs.recs, rs.denied) {
			return false
		}
	}
	return !slices.ContainsFunc(js.EmittedWakes, func(wk string) bool {
		return recordSupportBlocked(subj, pk, nil, nil, []string{wk}, nil, nil, rs.recs, rs.denied)
	})
}

// SnapshotJournal returns a read-only digest-sealed QuestionJournalSnapshot
// without invoking JournalPersistence.Save. Bracketed under opMu with live
// admission/version/disclosure checks; fails closed with an empty snapshot if
// any question, proposal, resolution, entry, or wake support is blocked, or if
// revocation/disclosure state changes mid-capture. Internal persistence uses
// ReflectionEngine.Snapshot directly so host sealing remains independent.
func (h *SelfHost) SnapshotJournal(ctx context.Context) (QuestionJournalSnapshot, error) {
	if err := h.checkReflectionEnabled(); err != nil {
		return QuestionJournalSnapshot{}, err
	}
	if err := ctx.Err(); err != nil {
		return QuestionJournalSnapshot{}, NewError(DiagUnavailable, "snapshot cancelled", err)
	}
	h.opMu.Lock()
	defer h.opMu.Unlock()
	if err := h.checkReflectionEnabled(); err != nil {
		return QuestionJournalSnapshot{}, err
	}
	if err := ctx.Err(); err != nil {
		return QuestionJournalSnapshot{}, NewError(DiagUnavailable, "snapshot cancelled", err)
	}
	snap1, err := h.captureRevocationState(ctx, ReadingBinding{})
	if err != nil {
		return QuestionJournalSnapshot{}, err
	}
	js, err := h.reflection.Snapshot(h.audience)
	if err != nil {
		return QuestionJournalSnapshot{}, err
	}
	if !h.journalSnapshotVisible(js, snap1) {
		return QuestionJournalSnapshot{}, NewNotVisibleError()
	}
	snap2, err := h.captureRevocationState(ctx, ReadingBinding{})
	if err != nil {
		return QuestionJournalSnapshot{}, err
	}
	if !snap1.sameDisclosure(snap2) {
		return QuestionJournalSnapshot{}, NewError(DiagPinChanged, "revocation or disclosure state changed during journal snapshot", ErrRevoked)
	}
	return js, nil
}

func (h *SelfHost) withPersistedMutationLocked(ctx context.Context, fn func() error) (bool, error) {
	var before QuestionJournalSnapshot
	var err error
	if h.persistence != nil {
		before, err = h.reflection.Snapshot(h.audience)
		if err != nil {
			return false, err
		}
		if h.lastSaved == "" {
			h.lastSaved = before.SnapshotDigest
		}
	}
	if h.wakeHook != nil {
		h.wakeHook.resetOp()
	}
	opErr := fn()
	if h.persistence == nil {
		return false, opErr
	}
	preFailed := h.wakeHook != nil && h.wakeHook.preSaveFailed.Load()
	preSaved := h.wakeHook != nil && h.wakeHook.preSaved.Load()
	forwarded := h.wakeHook != nil && h.wakeHook.forwarded.Load()
	after, serr := h.reflection.Snapshot(h.audience)
	if serr != nil {
		return true, NewError(DiagOutcomeUncertain, "snapshot reflection journal failed", errors.Join(ErrOutcomeUncertain, serr))
	}
	if preFailed && !forwarded {
		if opErr == nil && h.wakeHook != nil {
			opErr = h.wakeHook.preSaveErr
		}
		return true, h.rollbackOrInvalidateLocked(before, opErr)
	}
	if after.SnapshotDigest != h.lastSaved {
		if saveErr := h.persistence.Save(ctx, after); saveErr != nil {
			if !preSaved && !forwarded {
				return true, h.rollbackOrInvalidateLocked(before, NewError(DiagOutcomeUncertain, "persist reflection journal failed", errors.Join(ErrOutcomeUncertain, saveErr)))
			}
			return false, NewError(DiagOutcomeUncertain, "persist post-wake reflection journal failed", errors.Join(ErrOutcomeUncertain, saveErr))
		}
		h.lastSaved = after.SnapshotDigest
	}
	return false, opErr
}

func (h *SelfHost) rollbackOrInvalidateLocked(before QuestionJournalSnapshot, cause error) error {
	if rbErr := h.rollbackJournalLocked(before); rbErr != nil {
		h.stateMu.Lock()
		h.reflection = nil
		h.stateMu.Unlock()
		return NewError(DiagOutcomeUncertain, "reflection journal rollback failed", errors.Join(ErrOutcomeUncertain, cause, rbErr))
	}
	return cause
}

func (h *SelfHost) rollbackJournalLocked(snap QuestionJournalSnapshot) error {
	restored, err := RestoreQuestionJournal(h.audience, h.policy, snap)
	if err != nil {
		return err
	}
	if err := h.installReflectionLocked(restored); err != nil {
		return err
	}
	h.lastSaved = snap.SnapshotDigest
	return nil
}

func (h *SelfHost) checkReflectionAudience(aud Audience) error {
	if err := h.checkReflectionEnabled(); err != nil {
		return err
	}
	if !aud.Equal(h.audience) {
		return NewNotVisibleError()
	}
	return nil
}

func runPersistedReflectionLocked[T any](h *SelfHost, ctx context.Context, fn func() (T, error)) (T, error) {
	var zero, res T
	rolledBack, err := h.withPersistedMutationLocked(ctx, func() error {
		var rerr error
		res, rerr = fn()
		return rerr
	})
	if rolledBack {
		return zero, err
	}
	return res, err
}

func runPersistedReflection[T any](h *SelfHost, ctx context.Context, aud Audience, fn func() (T, error)) (T, error) {
	var zero T
	if err := h.checkReflectionAudience(aud); err != nil {
		return zero, err
	}
	h.opMu.Lock()
	defer h.opMu.Unlock()
	if err := h.checkReflectionEnabled(); err != nil {
		return zero, err
	}
	return runPersistedReflectionLocked(h, ctx, fn)
}

func (h *SelfHost) runTriggerMutationLocked(ctx context.Context, triggerID string, fn func() (DiscrepancyResult, error)) (DiscrepancyResult, error) {
	if err := h.checkReflectionEnabled(); err != nil {
		return DiscrepancyResult{}, err
	}
	if selfBlk, err := h.checkNotSelfTriggerRefLocked(triggerID); err != nil {
		return DiscrepancyResult{}, err
	} else if selfBlk {
		return DiscrepancyResult{SelfTriggerBlocked: true, Diagnostic: DiagIncompatible, Reason: "self-generated trigger ref blocked"}, NewError(DiagIncompatible, "self-generated trigger ref blocked", ErrInvalid)
	}
	return runPersistedReflectionLocked(h, ctx, fn)
}

// EvaluateDiscrepancy runs deterministic two-window discrepancy evaluation
// through ReflectionEngine with anti-self-trigger and host-owned persistence.
func (h *SelfHost) EvaluateDiscrepancy(ctx context.Context, req DiscrepancyRequest) (DiscrepancyResult, error) {
	if err := h.checkReflectionAudience(req.Audience); err != nil {
		return DiscrepancyResult{}, err
	}
	h.opMu.Lock()
	defer h.opMu.Unlock()
	return h.evaluateDiscrepancyLocked(ctx, req)
}

func (h *SelfHost) evaluateDiscrepancyLocked(ctx context.Context, req DiscrepancyRequest) (DiscrepancyResult, error) {
	return h.runTriggerMutationLocked(ctx, req.TriggerRef.ID, func() (DiscrepancyResult, error) {
		return h.reflection.EvaluateDiscrepancy(ctx, req)
	})
}

// RecordQuestion admits a scoped question through ReflectionEngine with
// anti-self-trigger checks and host-owned persistence.
func (h *SelfHost) RecordQuestion(ctx context.Context, req QuestionRequest) (DiscrepancyResult, error) {
	if err := h.checkReflectionAudience(req.Audience); err != nil {
		return DiscrepancyResult{}, err
	}
	h.opMu.Lock()
	defer h.opMu.Unlock()
	return h.recordQuestionLocked(ctx, req)
}

func (h *SelfHost) recordQuestionLocked(ctx context.Context, req QuestionRequest) (DiscrepancyResult, error) {
	return h.runTriggerMutationLocked(ctx, req.TriggerRef.ID, func() (DiscrepancyResult, error) {
		return h.reflection.RecordQuestion(ctx, req)
	})
}

// RetryWake safely retries wake delivery for an open question.
func (h *SelfHost) RetryWake(ctx context.Context, audience Audience, dedupKey, reason string) (bool, bool, error) {
	if err := h.checkReflectionAudience(audience); err != nil {
		return false, false, err
	}
	h.opMu.Lock()
	defer h.opMu.Unlock()
	return h.retryWakeLocked(ctx, audience, dedupKey, reason)
}

func (h *SelfHost) retryWakeLocked(ctx context.Context, audience Audience, dedupKey, reason string) (bool, bool, error) {
	if err := h.checkReflectionEnabled(); err != nil {
		return false, false, err
	}
	r, err := runPersistedReflectionLocked(h, ctx, func() ([2]bool, error) {
		em, co, rerr := h.reflection.RetryWake(ctx, audience, dedupKey, reason)
		return [2]bool{em, co}, rerr
	})
	return r[0], r[1], err
}

// ProposeForQuestion runs the optional Proposer or validates ManualProposal as
// strictly hypothesized and persists updated journal state when configured.
func (h *SelfHost) ProposeForQuestion(ctx context.Context, req ProposeRequest) (ProposalResult, error) {
	return runPersistedReflection(h, ctx, req.Audience, func() (ProposalResult, error) {
		return h.reflection.ProposeForQuestion(ctx, req)
	})
}

// ResolveQuestion resolves or dismisses an open question and persists the
// updated journal snapshot when configured.
func (h *SelfHost) ResolveQuestion(ctx context.Context, req ResolveRequest) (QuestionRecord, error) {
	return runPersistedReflection(h, ctx, req.Audience, func() (QuestionRecord, error) {
		return h.reflection.ResolveQuestion(ctx, req)
	})
}

// EnqueueEvent validates bounds and scope, deep-clones ev, and appends it to
// the single bounded reflection event queue. Fails closed when reflection or
// consumer bounds are disabled, when ev exceeds MaxItemBytes, or on overflow.
func (h *SelfHost) EnqueueEvent(ev HostEvent) error {
	if err := h.checkReflectionEnabled(); err != nil {
		return err
	}
	if err := h.eventCfg.Validate(); err != nil {
		return err
	}
	if err := validateID("hostEvent.id", ev.ID); err != nil {
		return err
	}
	if !ev.Audience.Equal(h.audience) {
		return NewNotVisibleError()
	}
	cp := ev.Clone()
	raw, err := CanonicalJSON(cp)
	if err != nil {
		return err
	}
	if len(raw) > h.eventCfg.MaxItemBytes {
		return NewError(DiagBudgetExceeded, "host event exceeds maxItemBytes", ErrBudgetExceeded)
	}
	h.queueMu.Lock()
	defer h.queueMu.Unlock()
	if err := h.checkReflectionEnabled(); err != nil {
		return err
	}
	for _, existing := range h.queue {
		if existing.ID == cp.ID {
			return NewError(DiagConflict, "duplicate host event id queued", ErrConflict)
		}
	}
	if len(h.queue) >= h.eventCfg.MaxQueue {
		return NewError(DiagBudgetExceeded, "host event queue full", ErrBudgetExceeded)
	}
	h.queue = append(h.queue, cp)
	return nil
}

// ConsumeNext synchronously pops and processes at most one buffered event on
// the caller's goroutine (serialized via consumeMu; zero spawned goroutines).
func (h *SelfHost) ConsumeNext(ctx context.Context) (HostEventOutcome, bool, error) {
	if err := h.checkReflectionEnabled(); err != nil {
		return HostEventOutcome{}, false, err
	}
	if err := h.eventCfg.Validate(); err != nil {
		return HostEventOutcome{}, false, err
	}
	if err := ctx.Err(); err != nil {
		return HostEventOutcome{}, false, NewError(DiagUnavailable, "event consume cancelled", err)
	}
	h.consumeMu.Lock()
	defer h.consumeMu.Unlock()
	ev, ok := h.popEvent()
	if !ok {
		return HostEventOutcome{}, false, nil
	}
	out, err := h.processEvent(ctx, ev)
	return out, true, err
}

// DrainEvents synchronously processes up to maxItems buffered events (default
// MaxBatch when maxItems == 0; rejects > MaxBatch) with zero spawned goroutines.
func (h *SelfHost) DrainEvents(ctx context.Context, maxItems int) ([]HostEventOutcome, error) {
	if err := h.checkReflectionEnabled(); err != nil {
		return nil, err
	}
	if err := h.eventCfg.Validate(); err != nil {
		return nil, err
	}
	if maxItems < 0 || maxItems > h.eventCfg.MaxBatch {
		return nil, NewError(DiagBudgetExceeded, "drain maxItems exceeds maxBatch", ErrBudgetExceeded)
	}
	if maxItems == 0 {
		maxItems = h.eventCfg.MaxBatch
	}
	h.consumeMu.Lock()
	defer h.consumeMu.Unlock()
	outcomes := make([]HostEventOutcome, 0)
	var firstFailure error
	for len(outcomes) < maxItems {
		if err := ctx.Err(); err != nil {
			if firstFailure == nil {
				firstFailure = NewError(DiagUnavailable, "event drain cancelled", err)
			}
			break
		}
		ev, ok := h.popEvent()
		if !ok {
			break
		}
		out, err := h.processEvent(ctx, ev)
		outcomes = append(outcomes, out)
		if err != nil && firstFailure == nil {
			firstFailure = err
		}
	}
	return outcomes, firstFailure
}

func (h *SelfHost) popEvent() (HostEvent, bool) {
	h.queueMu.Lock()
	defer h.queueMu.Unlock()
	if len(h.queue) == 0 {
		return HostEvent{}, false
	}
	ev := h.queue[0]
	h.queue[0] = HostEvent{}
	h.queue = h.queue[1:]
	return ev, true
}

func (h *SelfHost) processEvent(ctx context.Context, ev HostEvent) (HostEventOutcome, error) {
	out := HostEventOutcome{EventID: ev.ID, Kind: ev.Kind}
	if !ev.Audience.Equal(h.audience) {
		return out, NewNotVisibleError()
	}
	if isForbiddenHostAction(ev.RequestedAction) || isForbiddenHostAction(string(ev.Kind)) {
		out.LaunchBlocked, out.Diagnostic, out.Reason = true, DiagIncompatible, "study launch or external action blocked"
		return out, NewError(DiagIncompatible, out.Reason, ErrUnauthorized)
	}
	if isSelfTriggerSource(ev.SourceKind) || ev.Kind == HostEventProposal || isSelfTriggerSource(string(ev.Kind)) {
		out.SelfTriggerBlocked, out.Diagnostic, out.Reason = true, DiagIncompatible, "self-generated event blocked"
		return out, NewError(DiagIncompatible, out.Reason, ErrInvalid)
	}
	if ev.Kind != HostEventRetryWake && ev.QuestionRef != nil {
		out.SelfTriggerBlocked, out.Diagnostic, out.Reason = true, DiagIncompatible, "question-referencing event blocked"
		return out, NewError(DiagIncompatible, out.Reason, ErrInvalid)
	}

	h.opMu.Lock()
	defer h.opMu.Unlock()
	if err := h.checkReflectionEnabled(); err != nil {
		return out, err
	}
	if ev.Kind != HostEventRetryWake {
		if blk, err := h.checkEventNotSelfTriggerLocked(ev); err != nil {
			return out, err
		} else if blk {
			out.SelfTriggerBlocked, out.Diagnostic, out.Reason = true, DiagIncompatible, "event matches existing question, proposal, or wake"
			return out, NewError(DiagIncompatible, out.Reason, ErrInvalid)
		}
	}

	switch ev.Kind {
	case HostEventDiscrepancy:
		return h.dispatchDiscrepancyLocked(ctx, out, ev.Discrepancy)

	case HostEventQuestion:
		return h.dispatchQuestionLocked(ctx, out, ev.Question)

	case HostEventDevelopment:
		if !h.flags.DevelopmentReader {
			out.Diagnostic, out.Reason = DiagUnavailable, "development reader disabled"
			return out, NewError(DiagUnavailable, out.Reason, ErrUnavailable)
		}
		if ev.DevelopmentEntry == nil {
			return out, NewError(DiagIncompatible, "development event missing entry", ErrInvalid)
		}
		if err := ev.DevelopmentEntry.Validate(); err != nil {
			return out, err
		}
		if ev.DevelopmentEntry.Stage == DevProposed {
			out.SelfTriggerBlocked, out.Diagnostic, out.Reason = true, DiagIncompatible, "proposed development entry cannot trigger reflection"
			return out, NewError(DiagIncompatible, out.Reason, ErrInvalid)
		}
		if ev.Discrepancy != nil && ev.Question != nil {
			return out, NewError(DiagIncompatible, "development event cannot carry both discrepancy and question", ErrInvalid)
		}
		revSnap, err := h.captureRevocationState(ctx, ReadingBinding{})
		if err != nil {
			return out, err
		}
		subj, pk := h.audience.SubjectID(), h.audience.PartitionKey()
		col := &itemCollector{subject: subj, partKey: pk, revs: revSnap.recs, denied: revSnap.denied}
		if revSnap.dropAll || devEntryBlockedByRevocation(col, pk, *ev.DevelopmentEntry) {
			return out, NewNotVisibleError()
		}
		if ev.Discrepancy != nil {
			return h.dispatchDiscrepancyLocked(ctx, out, ev.Discrepancy)
		}
		if ev.Question != nil {
			return h.dispatchQuestionLocked(ctx, out, ev.Question)
		}
		out.Processed, out.Reason = true, "development outcome observed without launch"
		return out, nil

	case HostEventRetryWake:
		if strings.TrimSpace(ev.DedupKey) == "" {
			return out, NewError(DiagIncompatible, "retry_wake event requires dedupKey", ErrInvalid)
		}
		reason := ev.RetryReason
		if reason == "" {
			reason = "admitted_question:retry"
		}
		em, co, err := h.retryWakeLocked(ctx, h.audience, ev.DedupKey, reason)
		out.WakeEmitted, out.WakeCoalesced, out.Processed = em, co, err == nil
		return out, err

	default:
		return out, NewError(DiagIncompatible, fmt.Sprintf("unsupported host event kind %q", ev.Kind), ErrInvalid)
	}
}

func (h *SelfHost) dispatchDiscrepancyLocked(ctx context.Context, out HostEventOutcome, req *DiscrepancyRequest) (HostEventOutcome, error) {
	if req == nil {
		return out, NewError(DiagIncompatible, "discrepancy event missing payload", ErrInvalid)
	}
	if !req.Audience.Equal(h.audience) {
		return out, NewNotVisibleError()
	}
	return out.finishDiscrepancy(h.evaluateDiscrepancyLocked(ctx, *req))
}

func (h *SelfHost) dispatchQuestionLocked(ctx context.Context, out HostEventOutcome, req *QuestionRequest) (HostEventOutcome, error) {
	if req == nil {
		return out, NewError(DiagIncompatible, "question event missing payload", ErrInvalid)
	}
	if !req.Audience.Equal(h.audience) {
		return out, NewNotVisibleError()
	}
	return out.finishDiscrepancy(h.recordQuestionLocked(ctx, *req))
}

func (out HostEventOutcome) finishDiscrepancy(res DiscrepancyResult, err error) (HostEventOutcome, error) {
	out.Result, out.DuplicateCoalesced, out.SelfTriggerBlocked, out.WakeEmitted, out.WakeCoalesced = &res, res.DuplicateCoalesced, res.SelfTriggerBlocked, res.WakeEmitted, res.WakeCoalesced
	out.Processed, out.Diagnostic, out.Reason = err == nil, res.Diagnostic, res.Reason
	return out, err
}

func devEntryBlockedByRevocation(col *itemCollector, pk string, de DevelopmentEntry) bool {
	if col.refBlocked(de.ID, pk) || col.refBlocked(string(de.ConfigRef.Digest), "") || devEntryBlocked(col, pk, de) {
		return true
	}
	return slices.ContainsFunc([]*Ref{de.PreviousClaimRef, de.NextClaimRef, de.TrialRef, de.HoldoutRef, de.AdoptionRef, de.WithdrawalRef}, func(ref *Ref) bool {
		return ref != nil && col.refBlocked(string(ref.Digest), ref.ScopeRef)
	})
}

func (h *SelfHost) checkNotSelfTriggerRefLocked(refID string) (bool, error) {
	if refID == "" {
		return false, nil
	}
	snap, err := h.reflection.Snapshot(h.audience)
	if err != nil {
		return false, err
	}
	return matchesJournalArtifactID(snap, refID), nil
}

func (h *SelfHost) checkEventNotSelfTriggerLocked(ev HostEvent) (bool, error) {
	snap, err := h.reflection.Snapshot(h.audience)
	if err != nil {
		return false, err
	}
	ids := []string{ev.ID, ev.DedupKey}
	if ev.TriggerRef != nil {
		ids = append(ids, ev.TriggerRef.ID)
	}
	if ev.QuestionRef != nil {
		ids = append(ids, ev.QuestionRef.ID)
	}
	if ev.Discrepancy != nil {
		ids = append(ids, ev.Discrepancy.TriggerRef.ID)
	}
	if ev.Question != nil {
		ids = append(ids, ev.Question.TriggerRef.ID)
	}
	for _, id := range ids {
		if matchesJournalArtifactID(snap, id) {
			return true, nil
		}
	}
	return false, nil
}

func matchesJournalArtifactID(snap QuestionJournalSnapshot, id string) bool {
	if id == "" {
		return false
	}
	for _, qr := range snap.Questions {
		if qr.Question.ID == id || matchesQuestionWakeKey(qr.Question.DedupKey, qr.ReopenCount, id) {
			return true
		}
	}
	for _, pr := range snap.Proposals {
		if pr.Proposal.ID == id || string(pr.ContentDigest) == id {
			return true
		}
	}
	return slices.Contains(snap.EmittedWakes, id)
}

func matchesQuestionWakeKey(dedupKey string, reopenCount Uint64Str, id string) bool {
	if dedupKey == "" {
		return false
	}
	if id == dedupKey {
		return true
	}
	if reopenCount == 0 {
		return false
	}
	suf, ok := strings.CutPrefix(id, dedupKey+"-r")
	if !ok {
		return false
	}
	n, err := strconv.ParseUint(suf, 10, 64)
	return err == nil && n > 0 && n <= uint64(reopenCount) && questionWakeKey(dedupKey, Uint64Str(n)) == id
}

func isSelfTriggerSource(kind string) bool {
	low := strings.ToLower(strings.TrimSpace(kind))
	if low == "" {
		return false
	}
	if tc, err := reflectionpolicy.TryClassifyTrigger(clampPolicyStr(low, 32)); err == nil && tc.Tag == "TriggerSelfGenerated" {
		return true
	}
	switch low {
	case "reflection", "journal", "question_journal", "proposer", "host_event",
		"question_opened", "question_reopened", "proposal_recorded", "emitted_wake":
		return true
	}
	return false
}

func isForbiddenHostAction(action string) bool {
	low := strings.ToLower(strings.TrimSpace(action))
	if low == "" {
		return false
	}
	for _, tok := range []string{"launch", "takeover", "apply", "rollback", "promote", "enroll", "purchase", "dispatch", "grant", "execute"} {
		if strings.Contains(low, tok) {
			return true
		}
	}
	return false
}

type guardedRevocationStore struct {
	reader   *SelfReader
	audience Audience
	inner    RevocationStore
}

func (*guardedRevocationStore) PutRevocation(context.Context, RevocationRecord) error {
	return NewError(DiagUnavailable, "read-only host revocation store", ErrUnavailable)
}

func runGuardedRev[T any](g *guardedRevocationStore, ctx context.Context, subj Subject, part string, fn func() (T, error)) (T, error) {
	var zero, out T
	var err error
	if !subj.Equal(g.audience.SubjectID()) || part != g.audience.PartitionKey() {
		return zero, NewNotVisibleError()
	}
	if gerr := g.reader.withAdmissionGuard(ctx, g.audience, func() error { out, err = fn(); return nil }); gerr != nil {
		return zero, gerr
	}
	return out, err
}

func (g *guardedRevocationStore) ListRevocations(ctx context.Context, subj Subject, part string) ([]RevocationRecord, error) {
	return runGuardedRev(g, ctx, subj, part, func() ([]RevocationRecord, error) { return g.inner.ListRevocations(ctx, subj, part) })
}

func (g *guardedRevocationStore) RevocationWatermark(ctx context.Context, subj Subject, part string) (string, error) {
	return runGuardedRev(g, ctx, subj, part, func() (string, error) { return g.inner.RevocationWatermark(ctx, subj, part) })
}

type guardedExperimentReader struct {
	host     *SelfHost
	inner    ExperimentReader
	pinned   bool
	binding  ReadingBinding
	hasVer   bool
	expVer   uint64
	fatalErr error
}

func (g *guardedExperimentReader) ReadDevelopment(ctx context.Context, aud Audience, limits Limits) ([]DevelopmentEntry, SourceCoverage, error) {
	if err := g.host.checkOpen(); err != nil {
		if g.pinned {
			g.fatalErr = err
		}
		return nil, SourceCoverage{}, err
	}
	if !g.host.flags.DevelopmentReader {
		return nil, SourceCoverage{SourceID: string(FacetDevelopment), Facet: FacetDevelopment, Status: CoverageUnavailable, Reason: "development reader disabled", Diagnostic: DiagUnavailable}, nil
	}
	if !aud.Equal(g.host.audience) {
		return nil, SourceCoverage{}, NewNotVisibleError()
	}
	var (
		entries []DevelopmentEntry
		cov     SourceCoverage
		rerr    error
		dropAll bool
		recs    []RevocationRecord
		denied  []string
	)
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	if gerr := g.host.reader.withAdmissionGuard(ctx, aud, func() error {
		if g.pinned && !g.binding.ValidUntil.IsZero() && !g.host.clock().UTC().Before(g.binding.ValidUntil.UTC()) {
			return NewError(DiagPinChanged, "reading binding expired", ErrConflict)
		}
		if g.pinned && g.hasVer && g.host.reader.cfg.AdmissionVersion != nil {
			v, verr := g.host.reader.cfg.AdmissionVersion(ctx, aud)
			if verr != nil {
				return NewError(DiagOutcomeUncertain, "admission version error", ErrOutcomeUncertain)
			}
			if v != g.expVer {
				return NewError(DiagPinChanged, "concurrent admission version mutation", ErrRevoked)
			}
		}
		if unc, uerr := g.host.reader.checkRevocationUncertain(ctx, aud); uerr != nil || unc {
			return NewError(DiagOutcomeUncertain, "revocation state uncertain", ErrOutcomeUncertain)
		}
		var (
			wm     string
			hasRev bool
			lerr   error
		)
		recs, wm, hasRev, lerr = g.host.reader.loadRevocations(ctx, subj, pk)
		if lerr != nil {
			return NewError(DiagOutcomeUncertain, "revocation load uncertain", ErrOutcomeUncertain)
		}
		if g.pinned && hasRev && g.binding.RevocationWatermark != "" && wm != g.binding.RevocationWatermark {
			return NewError(DiagPinChanged, "revocation watermark drifted", ErrRevoked)
		}
		if g.host.reader.cfg.LiveHostState != nil {
			hs, herr := g.host.reader.cfg.LiveHostState(ctx, aud)
			if herr != nil {
				return NewError(DiagOutcomeUncertain, "live host state unavailable", ErrOutcomeUncertain)
			}
			if g.pinned && g.binding.GenerationID != "" {
				if verr := validateExplainerHostState(hs, g.binding); verr != nil {
					return verr
				}
			}
			if hs.HistoricDisclosure != nil {
				dropAll = hs.HistoricDisclosure.DropAllHistoricRefs
				denied = sortedUniqueStrings(hs.HistoricDisclosure.DeniedRefs)
			}
		}
		entries, cov, rerr = g.inner.ReadDevelopment(ctx, aud, limits)
		return nil
	}); gerr != nil {
		if g.pinned {
			g.fatalErr = gerr
		}
		return nil, SourceCoverage{}, gerr
	}
	if rerr != nil {
		if g.pinned && (errors.Is(rerr, ErrRevoked) || errors.Is(rerr, ErrConflict) || errors.Is(rerr, ErrOutcomeUncertain) || errors.Is(rerr, ErrQuarantined)) {
			g.fatalErr = rerr
		}
		return nil, SourceCoverage{}, rerr
	}
	col := &itemCollector{subject: subj, partKey: pk, revs: recs, denied: denied}
	if cov.Status == CoverageRevoked || col.sourceBlocked(cov.SourceID) {
		return []DevelopmentEntry{}, SourceCoverage{SourceID: string(FacetDevelopment), Facet: FacetDevelopment, Status: CoverageUnavailable, Reason: "development source unavailable", Diagnostic: DiagUnavailable}, nil
	}
	if dropAll {
		return []DevelopmentEntry{}, cov, nil
	}
	kept := make([]DevelopmentEntry, 0, len(entries))
	for _, de := range entries {
		if !devEntryBlockedByRevocation(col, pk, de) {
			kept = append(kept, de.Clone())
		}
	}
	return kept, cov, nil
}

type persistBeforeWakeSink struct {
	host          *SelfHost
	inner         WakeSink
	preSaved      atomic.Bool
	preSaveFailed atomic.Bool
	forwarded     atomic.Bool
	preSaveErr    error
}

func (s *persistBeforeWakeSink) resetOp() {
	s.preSaved.Store(false)
	s.preSaveFailed.Store(false)
	s.forwarded.Store(false)
	s.preSaveErr = nil
}

func (s *persistBeforeWakeSink) RequestWake(ctx context.Context, subject Subject, dedupKey, reason string) error {
	if s.host.persistence != nil {
		snap, err := s.host.currentReflection().Snapshot(s.host.audience)
		if err != nil {
			s.preSaveErr = NewError(DiagOutcomeUncertain, "snapshot before wake failed", errors.Join(ErrOutcomeUncertain, err))
			s.preSaveFailed.Store(true)
			return s.preSaveErr
		}
		if snap.SnapshotDigest != s.host.lastSaved {
			if err := s.host.persistence.Save(ctx, snap); err != nil {
				s.preSaveErr = NewError(DiagOutcomeUncertain, "persist question journal before wake failed", errors.Join(ErrOutcomeUncertain, err))
				s.preSaveFailed.Store(true)
				return s.preSaveErr
			}
			s.host.lastSaved = snap.SnapshotDigest
			s.preSaved.Store(true)
		}
	}
	s.forwarded.Store(true)
	return s.inner.RequestWake(ctx, subject, dedupKey, reason)
}
