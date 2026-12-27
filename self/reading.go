package self

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/ada/self/internal/readingpolicy"
)

// ReadStage identifies deterministic pipeline hooks for C11 concurrent
// revocation barriers (always invoked outside internal locks).
type ReadStage string

const (
	StageCacheHit ReadStage = "cache_hit"
	StageLoad     ReadStage = "load"
	StageReduce   ReadStage = "reduce"
	StagePublish  ReadStage = "publish"
	StageAdmit    ReadStage = "admit"
)

// InvalidationSource supplies a scoped, detachable revocation subscription.
// Epoch must be lock-free and monotonic; onInvalidate runs synchronously before
// a matching revocation returns.
type InvalidationSource interface {
	Subscribe(audience Audience, onInvalidate func()) (epoch func() uint64, detach func())
}

// ReadEpoch captures the monotonic invalidation epochs pinned to a Reading or
// derived summary. Local starts at 1, so the zero value never matches.
type ReadEpoch struct {
	Local     uint64 `json:"local,string"`
	Subject   uint64 `json:"subject,string"`
	Partition uint64 `json:"partition,string"`
	Source    uint64 `json:"source,string"`
}

// ReaderConfig configures a strictly read-only, audience-bound SelfReader.
type ReaderConfig struct {
	Flags               FeatureFlags
	Generations         GenerationReader
	Revocations         RevocationStore
	Authorizer          ScopedAuthorizer
	LiveHostState       func(ctx context.Context, audience Audience) (HostState, error)
	LiveLedger          func(ctx context.Context, audience Audience) (LiveLedgerSnapshot, bool, error)
	LedgerIsolated      bool
	Invalidation        InvalidationSource
	EnableCache         bool
	RevocationUncertain func(ctx context.Context, audience Audience) (bool, error)
	// AdmissionGuard enforces shared synchronization between SelfReader live
	// reads/admission-through-emit and concurrent host mutations (for example,
	// acquiring hostMu.RLock() while writers hold hostMu.Lock()).
	//
	// Required whenever any mutable live input is configured (Revocations,
	// LiveHostState, LiveLedger, RevocationUncertain, or Authorizer), whenever
	// AdmissionVersion is set, or for any non-historical (live head) admission.
	// SelfReader always invokes those callbacks (and AdmissionVersion) inside
	// AdmissionGuard, so callbacks must NOT re-acquire a non-reentrant lock
	// already held by AdmissionGuard.
	//
	// When AdmissionVersion is nil, final LoadHeadGeneration also executes
	// inside AdmissionGuard through emit, so the guard must serialize all head
	// and live-input mutations. When AdmissionVersion is non-nil, final
	// LoadHeadGeneration executes outside AdmissionGuard bracketed by
	// AdmissionVersion reads taken inside AdmissionGuard.
	AdmissionGuard func(ctx context.Context, audience Audience, checkAndEmit func() error) error
	// AdmissionVersion supplies a monotonic head/host version counter (invoked
	// inside AdmissionGuard) used to allow potentially blocking final
	// LoadHeadGeneration I/O outside AdmissionGuard. Any change between the
	// pre-head read and final guarded admission check (or any error) fails
	// admission closed. Requires a non-nil AdmissionGuard.
	AdmissionVersion func(ctx context.Context, audience Audience) (uint64, error)
	TokenCounter     func(canonicalJSON []byte) int
	Clock            func() time.Time
	OnStage          func(ctx context.Context, stage ReadStage) error
}

// ReadRequest specifies one host-bound, read-only reading compilation request.
type ReadRequest struct {
	Binding              ReadingBinding
	Ledger               *LiveLedgerSnapshot
	LedgerIsolated       bool
	HostState            *HostState
	Limits               Limits
	ClaimID              string
	FromGenerationID     string
	ApplicabilityContext *ApplicabilityContext
	RefreshBinding       func(ctx context.Context) (ReadingBinding, error)
}

// PreparedReading bundles a validated, immutable Reading with its canonical RFC
// 8785 bytes and the ReadEpoch pinned at assembly time.
type PreparedReading struct {
	Reading   Reading
	Canonical []byte
	Epoch     ReadEpoch
	FromCache bool
}

// AdmitRequest supplies live gate expectations for AdmitOutput / StreamOutput.
type AdmitRequest struct {
	ExpectedEpoch       ReadEpoch
	HostState           *HostState
	Ledger              *LiveLedgerSnapshot
	LedgerIsolated      *bool
	AllowHistorical     bool
	Revoked             bool
	RevocationUncertain bool
}

// ReadingChunk carries one admitted unit of a streamed Reading. Chunk 0 always
// contains the complete mandatory section atomically; optional items follow.
type ReadingChunk struct {
	Index             int              `json:"index"`
	Final             bool             `json:"final"`
	Binding           *ReadingBinding  `json:"binding,omitempty"`
	Required          []ReadingItem    `json:"required,omitempty"`
	Optional          []ReadingItem    `json:"optional,omitempty"`
	Unavailable       []SourceCoverage `json:"unavailable,omitempty"`
	TruncatedOptional bool             `json:"truncatedOptional,omitempty"`
}

type readerSub struct {
	epoch  func() uint64
	detach func()
}

type readingCacheKey struct {
	partKey       string
	profile       ReadingProfile
	claimID       string
	fromGenID     string
	bindingDigest Digest
	inputDigest   Digest
}

type cachedReading struct {
	subject   Subject
	epoch     ReadEpoch
	reading   Reading
	canonical []byte
}

type derivedEntry struct {
	subject Subject
	epoch   ReadEpoch
	data    []byte
}

// SelfReader compiles bounded, immutable, revocation-safe Readings across all
// six Sui v1 profiles and enforces a final synchronized AdmitOutput gate.
type SelfReader struct {
	cfg           ReaderConfig
	mu            sync.Mutex
	closed        bool
	localEpoch    uint64
	subjectEpochs map[string]uint64
	partEpochs    map[string]uint64
	subs          map[string]*readerSub
	cache         map[readingCacheKey]cachedReading
	summaries     map[string]map[string]derivedEntry
}

var _ Reader = (*SelfReader)(nil)

func (c ReaderConfig) hasMutableLiveInputs() bool {
	return c.Revocations != nil || c.LiveHostState != nil || c.LiveLedger != nil ||
		c.RevocationUncertain != nil || c.Authorizer != nil
}

// NewSelfReader constructs a validated, strictly read-only SelfReader.
func NewSelfReader(cfg ReaderConfig) (*SelfReader, error) {
	if cfg.Generations == nil {
		return nil, NewError(DiagIncompatible, "reader requires a non-nil GenerationReader", ErrInvalid)
	}
	if cfg.AdmissionGuard == nil && (cfg.hasMutableLiveInputs() || cfg.AdmissionVersion != nil) {
		return nil, NewError(DiagIncompatible, "reader requires AdmissionGuard when mutable live inputs or AdmissionVersion are configured", ErrInvalid)
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.TokenCounter == nil {
		cfg.TokenCounter = func(raw []byte) int { return (len(raw) + 3) / 4 }
	}
	return &SelfReader{
		cfg: cfg, localEpoch: 1,
		subjectEpochs: make(map[string]uint64), partEpochs: make(map[string]uint64),
		subs: make(map[string]*readerSub), cache: make(map[readingCacheKey]cachedReading),
		summaries: make(map[string]map[string]derivedEntry),
	}, nil
}

func (r *SelfReader) withAdmissionGuard(ctx context.Context, aud Audience, fn func() error) error {
	if r.cfg.AdmissionGuard == nil {
		return fn()
	}
	ran := false
	err := r.cfg.AdmissionGuard(ctx, aud, func() error {
		ran = true
		return fn()
	})
	if err != nil {
		return err
	}
	if !ran {
		return NewError(DiagUnavailable, "admission guard did not execute callback", ErrUnavailable)
	}
	return nil
}

func (r *SelfReader) checkAuthorizedGuarded(ctx context.Context, aud Audience, prof ReadingProfile, policyRev string) error {
	if r.cfg.Authorizer == nil {
		return nil
	}
	var authErr error
	if gerr := r.withAdmissionGuard(ctx, aud, func() error {
		authErr = r.cfg.Authorizer.AuthorizeRead(ctx, aud, prof, policyRev)
		return nil
	}); gerr != nil {
		return gerr
	}
	if authErr != nil {
		return NewNotVisibleError()
	}
	return nil
}

func (r *SelfReader) now() time.Time { return r.cfg.Clock().UTC() }

// Close permanently closes r, clears cached readings and derived summaries, and
// idempotently detaches every invalidation subscription outside locks.
func (r *SelfReader) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	r.localEpoch++
	r.cache = make(map[readingCacheKey]cachedReading)
	r.summaries = make(map[string]map[string]derivedEntry)
	detaches := make([]func(), 0, len(r.subs))
	for _, s := range r.subs {
		if s != nil && s.detach != nil {
			detaches = append(detaches, s.detach)
		}
	}
	r.subs = make(map[string]*readerSub)
	r.mu.Unlock()
	for _, d := range detaches {
		d()
	}
	return nil
}

// Detach removes one audience's subscription and purges its cached state.
func (r *SelfReader) Detach(audience Audience) {
	if r == nil {
		return
	}
	pk := audience.PartitionKey()
	r.mu.Lock()
	r.partEpochs[pk]++
	r.clearPartitionCacheLocked(pk)
	sub := r.subs[pk]
	delete(r.subs, pk)
	r.mu.Unlock()
	if sub != nil && sub.detach != nil {
		sub.detach()
	}
}

// Invalidate synchronously invalidates cached readings and derived summaries
// for the exact audience partition (empty Task never expands to all tasks).
func (r *SelfReader) Invalidate(audience Audience) {
	if r != nil {
		r.invalidatePartition(audience.PartitionKey())
	}
}

// InvalidateSubject synchronously invalidates every partition of subject.
func (r *SelfReader) InvalidateSubject(subject Subject) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.subjectEpochs[subject.Key()]++
	for k, v := range r.cache {
		if v.subject.Equal(subject) {
			delete(r.cache, k)
		}
	}
	for pk, m := range r.summaries {
		for sk, v := range m {
			if v.subject.Equal(subject) {
				delete(m, sk)
			}
		}
		if len(m) == 0 {
			delete(r.summaries, pk)
		}
	}
}

// InvalidateAll synchronously invalidates all partitions and derived summaries.
func (r *SelfReader) InvalidateAll() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.localEpoch++
	r.cache = make(map[readingCacheKey]cachedReading)
	r.summaries = make(map[string]map[string]derivedEntry)
}

func (r *SelfReader) invalidatePartition(pk string) {
	r.mu.Lock()
	r.partEpochs[pk]++
	r.clearPartitionCacheLocked(pk)
	r.mu.Unlock()
}

func (r *SelfReader) clearPartitionCacheLocked(pk string) {
	for k := range r.cache {
		if k.partKey == pk {
			delete(r.cache, k)
		}
	}
	delete(r.summaries, pk)
}

func (r *SelfReader) ensureSubscription(aud Audience) (ReadEpoch, error) {
	pk, sk := aud.PartitionKey(), aud.SubjectID().Key()
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return ReadEpoch{}, NewError(DiagUnavailable, "reader closed", ErrUnavailable)
	}
	if r.cfg.Invalidation != nil && r.subs[pk] == nil {
		r.mu.Unlock()
		epFn, detFn := r.cfg.Invalidation.Subscribe(aud, func() { r.invalidatePartition(pk) })
		r.mu.Lock()
		if r.closed || r.subs[pk] != nil {
			closed, ep := r.closed, r.captureEpochLocked(sk, pk)
			r.mu.Unlock()
			if detFn != nil {
				detFn()
			}
			if closed {
				return ReadEpoch{}, NewError(DiagUnavailable, "reader closed", ErrUnavailable)
			}
			return ep, nil
		}
		if epFn == nil {
			epFn = func() uint64 { return 0 }
		}
		r.subs[pk] = &readerSub{epoch: epFn, detach: detFn}
	}
	ep := r.captureEpochLocked(sk, pk)
	r.mu.Unlock()
	return ep, nil
}

func (r *SelfReader) captureEpochLocked(sk, pk string) ReadEpoch {
	var src uint64
	if sub := r.subs[pk]; sub != nil && sub.epoch != nil {
		src = sub.epoch()
	}
	return ReadEpoch{Local: r.localEpoch, Subject: r.subjectEpochs[sk], Partition: r.partEpochs[pk], Source: src}
}

// CurrentEpoch ensures any configured subscription is attached and returns the
// current monotonic ReadEpoch for audience.
func (r *SelfReader) CurrentEpoch(audience Audience) (ReadEpoch, error) {
	if r == nil {
		return ReadEpoch{}, NewError(DiagUnavailable, "nil reader", ErrUnavailable)
	}
	if err := audience.Validate(); err != nil {
		return ReadEpoch{}, err
	}
	return r.ensureSubscription(audience)
}

// PutDerivedSummary caches a derived summary copy only when caching is enabled
// with an active InvalidationSource and expectedEpoch still matches live state.
func (r *SelfReader) PutDerivedSummary(audience Audience, key string, expectedEpoch ReadEpoch, data []byte) bool {
	if r == nil || !r.cfg.EnableCache || r.cfg.Invalidation == nil || key == "" || audience.Validate() != nil {
		return false
	}
	subj, pk := audience.SubjectID(), audience.PartitionKey()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.subs[pk] == nil || r.captureEpochLocked(subj.Key(), pk) != expectedEpoch {
		return false
	}
	if r.summaries[pk] == nil {
		r.summaries[pk] = make(map[string]derivedEntry)
	}
	r.summaries[pk][key] = derivedEntry{subject: subj, epoch: expectedEpoch, data: slices.Clone(data)}
	return true
}

// GetDerivedSummary returns a defensive copy only when caching is active and
// both stored and expected epochs still match.
func (r *SelfReader) GetDerivedSummary(audience Audience, key string, expectedEpoch ReadEpoch) ([]byte, bool) {
	if r == nil || !r.cfg.EnableCache || r.cfg.Invalidation == nil || key == "" || audience.Validate() != nil {
		return nil, false
	}
	subj, pk := audience.SubjectID(), audience.PartitionKey()
	r.mu.Lock()
	defer r.mu.Unlock()
	cur := r.captureEpochLocked(subj.Key(), pk)
	if r.closed || r.subs[pk] == nil || cur != expectedEpoch {
		return nil, false
	}
	ent, ok := r.summaries[pk][key]
	if !ok || !ent.subject.Equal(subj) || ent.epoch != cur {
		return nil, false
	}
	return slices.Clone(ent.data), true
}

func (r *SelfReader) cacheStats() (readings, summaries, subs int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, m := range r.summaries {
		summaries += len(m)
	}
	return len(r.cache), summaries, len(r.subs)
}

func (r *SelfReader) runStage(ctx context.Context, stage ReadStage) error {
	if err := ctx.Err(); err != nil {
		return NewError(DiagUnavailable, "read cancelled", errors.Join(ErrUnavailable, err))
	}
	if r.cfg.OnStage != nil {
		return r.cfg.OnStage(ctx, stage)
	}
	return nil
}

// Read implements self.Reader over the single ReadPrepared pipeline.
func (r *SelfReader) Read(ctx context.Context, binding ReadingBinding, ledger LiveLedgerSnapshot, limits Limits) (Reading, error) {
	prep, err := r.ReadPrepared(ctx, ReadRequest{
		Binding: binding, Ledger: &ledger, LedgerIsolated: r.cfg.LedgerIsolated, Limits: limits,
	})
	if err != nil {
		return Reading{}, err
	}
	return prep.Reading, nil
}

// ReadPrepared compiles, validates, and admits one immutable Reading, retrying
// on benign drift up to Limits.StaleRetries.
func (r *SelfReader) ReadPrepared(ctx context.Context, req ReadRequest) (PreparedReading, error) {
	if r == nil {
		return PreparedReading{}, NewError(DiagUnavailable, "nil reader", ErrUnavailable)
	}
	r.mu.Lock()
	closed := r.closed
	r.mu.Unlock()
	if closed {
		return PreparedReading{}, NewError(DiagUnavailable, "reader closed", ErrUnavailable)
	}
	if err := ctx.Err(); err != nil {
		return PreparedReading{}, NewError(DiagUnavailable, "read cancelled", errors.Join(ErrUnavailable, err))
	}
	if err := req.Binding.Audience.ValidateForProfile(req.Binding.Profile); err != nil {
		return PreparedReading{}, err
	}
	pdec, err := readingpolicy.TryEvaluateProfile(clampPolicyStr(string(req.Binding.Profile), 32), req.Binding.Audience.IsTaskScoped())
	if err != nil {
		return PreparedReading{}, NewError(DiagIncompatible, fmt.Sprintf("profile policy error: %v", err), ErrInvalid)
	}
	if !pdec.Allowed || pdec.ExpandsAllTasks {
		if DiagnosticCode(pdec.Diagnostic) == DiagUnavailable {
			return PreparedReading{}, NewNotVisibleError()
		}
		return PreparedReading{}, NewError(DiagnosticCode(pdec.Diagnostic), pdec.Reason, ErrInvalid)
	}
	if req.ClaimID != "" {
		if !pdec.AllowsClaimFilter {
			return PreparedReading{}, NewError(DiagIncompatible, "claim filter requires investigation profile", ErrInvalid)
		}
		if err := validateID("readRequest.claimId", req.ClaimID); err != nil {
			return PreparedReading{}, err
		}
	}
	if err := validateOptionalID("readRequest.fromGenerationId", req.FromGenerationID); err != nil {
		return PreparedReading{}, err
	}
	effLimits, err := stricterLimits(req.Binding.Limits, req.Limits)
	if err != nil {
		return PreparedReading{}, err
	}
	if err := r.checkAuthorizedGuarded(ctx, req.Binding.Audience, req.Binding.Profile, req.Binding.PolicyRevision); err != nil {
		return PreparedReading{}, err
	}
	origAud, origProf := req.Binding.Audience, req.Binding.Profile
	maxAttempts := 1 + effLimits.StaleRetries
	for attempt := 0; attempt < maxAttempts; attempt++ {
		passCtx, cancel := context.WithTimeout(ctx, effLimits.PassTimeout)
		prep, retryable, rerr := r.readOnce(passCtx, req, effLimits, attempt > 0)
		cancel()
		if rerr == nil {
			return prep, nil
		}
		if !retryable || attempt+1 >= maxAttempts || ctx.Err() != nil {
			return PreparedReading{}, rerr
		}
		if req.RefreshBinding != nil {
			next, berr := req.RefreshBinding(ctx)
			if berr != nil {
				return PreparedReading{}, berr
			}
			if !next.Audience.Equal(origAud) || next.Profile != origProf {
				return PreparedReading{}, NewNotVisibleError()
			}
			if next.PolicyRevision != req.Binding.PolicyRevision {
				if err := r.checkAuthorizedGuarded(ctx, next.Audience, next.Profile, next.PolicyRevision); err != nil {
					return PreparedReading{}, err
				}
			}
			req.Binding = next
			if effLimits, err = stricterLimits(next.Limits, req.Limits); err != nil {
				return PreparedReading{}, err
			}
		}
	}
	return PreparedReading{}, NewError(DiagPinChanged, "reading drifted past retry limit", ErrConflict)
}

func (r *SelfReader) readOnce(ctx context.Context, req ReadRequest, effLimits Limits, refreshed bool) (PreparedReading, bool, error) {
	binding := req.Binding
	binding.Limits = effLimits
	binding.ValidUntil = binding.ValidUntil.UTC()
	aud, subject, pk := binding.Audience, binding.Audience.SubjectID(), binding.Audience.PartitionKey()

	if req.Ledger != nil && !refreshed {
		if !req.LedgerIsolated || !req.Ledger.Audience.Equal(aud) {
			return PreparedReading{}, false, NewNotVisibleError()
		}
		if err := checkLedgerNestedIsolation(*req.Ledger); err != nil {
			return PreparedReading{}, false, err
		}
	}
	if err := binding.Validate(); err != nil {
		return PreparedReading{}, false, err
	}
	epStart, err := r.ensureSubscription(aud)
	if err != nil {
		return PreparedReading{}, false, err
	}
	collapseRevoked := func(err error) error {
		if req.ClaimID != "" && errors.Is(err, ErrRevoked) {
			return NewNotVisibleError()
		}
		return err
	}

	var (
		revs        []RevocationRecord
		liveWM      string
		hasRevStore bool
		host        HostState
		ledger      LiveLedgerSnapshot
		ledgerIso   bool
	)
	if gerr := r.withAdmissionGuard(ctx, aud, func() error {
		if u, uerr := r.checkRevocationUncertain(ctx, aud); uerr != nil || u {
			return NewError(DiagOutcomeUncertain, "revocation state uncertain", ErrOutcomeUncertain)
		}
		var lerr error
		revs, liveWM, hasRevStore, lerr = r.loadRevocations(ctx, subject, pk)
		if lerr != nil {
			return NewError(DiagOutcomeUncertain, "revocation state unavailable", errors.Join(ErrOutcomeUncertain, lerr))
		}
		host, ledger, ledgerIso, lerr = r.resolveLiveInputs(ctx, req, refreshed)
		return lerr
	}); gerr != nil {
		return PreparedReading{}, false, gerr
	}
	if !ledgerIso || !ledger.Audience.Equal(aud) || checkLedgerNestedIsolation(ledger) != nil ||
		!host.Subject.Equal(subject) || !host.Incarnation.Subject.Equal(subject) || externalSourcesCrossAudience(host.ExternalSources, aud) {
		return PreparedReading{}, false, NewNotVisibleError()
	}
	if req.Ledger != nil && !refreshed && (req.Ledger.Checkpoint != ledger.Checkpoint || req.Ledger.HostStateRevision != ledger.HostStateRevision) {
		return PreparedReading{}, true, NewError(DiagPinChanged, "ledger snapshot stale relative to live ledger", ErrConflict)
	}
	if err := firstErr(host.Validate(), ledger.Validate()); err != nil {
		return PreparedReading{}, false, err
	}
	if host.Quarantined {
		return PreparedReading{}, false, NewError(DiagOutcomeUncertain, "host quarantined", ErrQuarantined)
	}
	if !hasRevStore {
		liveWM = host.RevocationWatermark
	}
	if binding.RevocationWatermark != liveWM || host.RevocationWatermark != liveWM {
		return PreparedReading{}, false, collapseRevoked(NewError(DiagPinChanged, "revocation watermark mismatch", ErrRevoked))
	}

	var ck readingCacheKey
	if r.cfg.EnableCache && r.cfg.Invalidation != nil {
		bindDigest, derr := DomainDigest("sui.reading-binding/v1", SchemaVersion, binding)
		if derr != nil {
			return PreparedReading{}, false, derr
		}
		revList := revs
		if revList == nil {
			revList = []RevocationRecord{}
		}
		inDigest, derr := DomainDigest("sui.reading-input/v1", SchemaVersion, []any{host, ledger, req.ApplicabilityContext, revList})
		if derr != nil {
			return PreparedReading{}, false, derr
		}
		ck = readingCacheKey{partKey: pk, profile: binding.Profile, claimID: req.ClaimID, fromGenID: req.FromGenerationID, bindingDigest: bindDigest, inputDigest: inDigest}
		if hit, ok := r.lookupCache(ck, subject, epStart); ok {
			if err := r.runStage(ctx, StageCacheHit); err != nil {
				return PreparedReading{}, false, err
			}
			ar := AdmitRequest{ExpectedEpoch: epStart, HostState: &host, Ledger: &ledger, LedgerIsolated: &ledgerIso, AllowHistorical: req.FromGenerationID != ""}
			if err := r.admitInternal(ctx, hit, nil, ar, 0, true, nil); err == nil {
				canon, _ := CanonicalJSON(hit)
				return PreparedReading{Reading: hit, Canonical: canon, Epoch: epStart, FromCache: true}, false, nil
			} else {
				r.invalidatePartition(pk)
				return PreparedReading{}, isRetryableDrift(err), collapseRevoked(err)
			}
		}
	}

	gen, err := r.loadGeneration(ctx, binding, req.FromGenerationID, req.ClaimID != "")
	if err != nil {
		return PreparedReading{}, false, err
	}
	if err := checkGenerationRevocations(gen, revs); err != nil {
		return PreparedReading{}, false, collapseRevoked(err)
	}
	if req.FromGenerationID == "" {
		if gen.GenerationID != binding.GenerationID || gen.Cut.MemoryPin != binding.MemoryPin ||
			gen.Cut.PolicyRevision != binding.PolicyRevision || gen.Cut.DisclosureRevision != binding.DisclosureRevision {
			return PreparedReading{}, true, NewError(DiagPinChanged, "generation pin mismatch", ErrConflict)
		}
		if hasRevStore && gen.Cut.RevocationWatermark != liveWM {
			return PreparedReading{}, false, collapseRevoked(NewError(DiagPinChanged, "generation revocation watermark stale", ErrRevoked))
		}
	} else if gen.Cut.DisclosureRevision != binding.DisclosureRevision || (host.HistoricDisclosure != nil && host.HistoricDisclosure.DropAllHistoricRefs) {
		hd := host.HistoricDisclosure
		if hd == nil || hd.DropAllHistoricRefs || hd.ValidatedForDisclosureRevision != binding.DisclosureRevision || hd.ValidatedForRevocationWatermark != liveWM {
			if req.ClaimID != "" {
				return PreparedReading{}, false, NewNotVisibleError()
			}
			return PreparedReading{}, false, NewError(DiagPinChanged, "historic disclosure validation required", ErrConflict)
		}
	}

	facets, err := r.loadAllFacets(ctx, gen, effLimits, revs)
	if err != nil {
		return PreparedReading{}, false, collapseRevoked(err)
	}
	if err := r.runStage(ctx, StageLoad); err != nil {
		return PreparedReading{}, false, err
	}
	reading, canon, err := r.compileReading(ctx, binding, gen, facets, ledger, host, revs, req)
	if err != nil {
		return PreparedReading{}, isRetryableDrift(err), err
	}
	if err := r.runStage(ctx, StageReduce); err != nil {
		return PreparedReading{}, false, err
	}
	if err := r.runStage(ctx, StagePublish); err != nil {
		return PreparedReading{}, false, err
	}
	ar := AdmitRequest{
		ExpectedEpoch: epStart, HostState: &host, Ledger: &ledger,
		LedgerIsolated: &ledgerIso, AllowHistorical: req.FromGenerationID != "",
	}
	if err := r.admitInternal(ctx, reading, canon, ar, 0, true, nil); err != nil {
		return PreparedReading{}, isRetryableDrift(err), collapseRevoked(err)
	}
	r.storeCache(ck, cachedReading{subject: subject, epoch: epStart, reading: reading.Clone(), canonical: slices.Clone(canon)})
	return PreparedReading{Reading: reading.Clone(), Canonical: slices.Clone(canon), Epoch: epStart}, false, nil
}

func (r *SelfReader) lookupCache(ck readingCacheKey, subject Subject, ep ReadEpoch) (Reading, bool) {
	if !r.cfg.EnableCache || r.cfg.Invalidation == nil {
		return Reading{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	ent, ok := r.cache[ck]
	if !ok || !ent.subject.Equal(subject) {
		return Reading{}, false
	}
	dec, err := readingpolicy.TryCheckCachePolicy(readingpolicy.CachePolicyInput{
		HasInvalidationSource: r.subs[ck.partKey] != nil, CacheRequested: true,
		EpochMatches: ent.epoch == ep, WatermarkMatches: true,
		Expired: r.now().After(ent.reading.Binding.ValidUntil.UTC()),
	})
	if err != nil || !dec.AllowHit {
		if err == nil && dec.ClearCache {
			delete(r.cache, ck)
		}
		return Reading{}, false
	}
	return ent.reading.Clone(), true
}

func (r *SelfReader) storeCache(ck readingCacheKey, ent cachedReading) {
	if !r.cfg.EnableCache || r.cfg.Invalidation == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.subs[ck.partKey] == nil || r.captureEpochLocked(ent.subject.Key(), ck.partKey) != ent.epoch {
		return
	}
	if dec, err := readingpolicy.TryCheckCachePolicy(readingpolicy.CachePolicyInput{
		HasInvalidationSource: true, CacheRequested: true, EpochMatches: true, WatermarkMatches: true,
		Expired: r.now().After(ent.reading.Binding.ValidUntil.UTC()),
	}); err == nil && dec.AllowCache && dec.AllowHit {
		r.cache[ck] = ent
	}
}

// AdmitOutput atomically rechecks binding, invalidation epoch, durable
// revocation watermark, live head/ledger/host state, and expiry under the
// synchronization gate before invoking emit. Emit must be non-blocking and
// must not re-enter SelfReader lock-acquiring methods.
func (r *SelfReader) AdmitOutput(ctx context.Context, reading Reading, req AdmitRequest, emit func(Reading, []byte) error) error {
	if r == nil {
		return NewError(DiagUnavailable, "nil reader", ErrUnavailable)
	}
	return r.admitInternal(ctx, reading, nil, req, 0, true, emit)
}

// StreamOutput streams reading in bounded chunks, keeping the complete
// mandatory section inside chunk 0 and re-running AdmitOutput per chunk.
func (r *SelfReader) StreamOutput(ctx context.Context, reading Reading, req AdmitRequest, maxChunkBytes int, onChunk func(ReadingChunk) error) error {
	if r == nil {
		return NewError(DiagUnavailable, "nil reader", ErrUnavailable)
	}
	if maxChunkBytes < 0 {
		return NewError(DiagBudgetExceeded, "maxChunkBytes must be >= 0", ErrInvalid)
	}
	if err := reading.Validate(); err != nil {
		return err
	}
	cp := reading.Clone()
	chunks := []ReadingChunk{{
		Index: 0, Final: len(cp.Optional) == 0, Binding: &cp.Binding,
		Required: cp.Required, Unavailable: cp.Unavailable, TruncatedOptional: cp.TruncatedOptional,
	}}
	ch0Raw, err := CanonicalJSON(chunks[0])
	if err != nil {
		return err
	}
	if maxChunkBytes > 0 && len(ch0Raw) > maxChunkBytes {
		return r.admitInternal(ctx, cp, nil, req, 0, false, nil)
	}
	for i := 0; i < len(cp.Optional); {
		ch := ReadingChunk{Index: len(chunks), Optional: []ReadingItem{cp.Optional[i]}}
		i++
		if maxChunkBytes == 0 {
			ch.Optional = append(ch.Optional, cp.Optional[i:]...)
			i = len(cp.Optional)
			ch.Final = true
		} else {
			for {
				ch.Final = i >= len(cp.Optional)
				raw, merr := CanonicalJSON(ch)
				if merr != nil {
					return merr
				}
				if len(raw) > maxChunkBytes {
					if len(ch.Optional) == 1 {
						return NewError(DiagBudgetExceeded, "optional streaming chunk exceeds maxChunkBytes", ErrBudgetExceeded)
					}
					ch.Optional = ch.Optional[:len(ch.Optional)-1]
					i--
					ch.Final = false
					break
				}
				if i >= len(cp.Optional) {
					break
				}
				ch.Optional = append(ch.Optional, cp.Optional[i])
				i++
			}
		}
		chunks = append(chunks, ch)
	}
	for idx, ch := range chunks {
		if err := r.admitInternal(ctx, cp, nil, req, uint64(idx), true, func(_ Reading, _ []byte) error {
			if onChunk != nil {
				return onChunk(cloneReadingChunk(ch))
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func (r *SelfReader) admitInternal(
	ctx context.Context, reading Reading, preCanon []byte, req AdmitRequest,
	chunkIndex uint64, mandatoryComplete bool, emit func(Reading, []byte) error,
) error {
	if err := r.runStage(ctx, StageAdmit); err != nil {
		return err
	}
	if err := reading.Validate(); err != nil {
		return NewError(DiagIncompatible, "invalid reading binding or envelope", ErrInvalid)
	}
	canon := preCanon
	if len(canon) == 0 {
		var err error
		if canon, err = CanonicalJSON(reading); err != nil {
			return err
		}
	}
	lim := reading.Binding.Limits
	tok := r.cfg.TokenCounter(canon)
	refs := countReadingRefs(reading.Required) + countReadingRefs(reading.Optional)
	if tok < 0 || len(canon) != reading.ByteSize || len(canon) > lim.MaxBytes || lim.MaxBytes > MaxReadingBytes ||
		(lim.MaxTokens > 0 && tok > lim.MaxTokens) || (lim.MaxReferences > 0 && refs > lim.MaxReferences) {
		return NewError(DiagIncompatible, "invalid reading binding or envelope", ErrInvalid)
	}

	aud := reading.Binding.Audience
	subject, pk, sk := aud.SubjectID(), aud.PartitionKey(), aud.SubjectID().Key()

	// Preflight static caller-supplied scope before any guard or I/O (C10).
	if r.cfg.LiveLedger == nil && req.Ledger != nil {
		if req.LedgerIsolated == nil || !*req.LedgerIsolated || !req.Ledger.Audience.Equal(aud) || checkLedgerNestedIsolation(*req.Ledger) != nil {
			return NewNotVisibleError()
		}
	}
	if r.cfg.LiveHostState == nil && req.HostState != nil {
		if !req.HostState.Subject.Equal(subject) || !req.HostState.Incarnation.Subject.Equal(subject) || externalSourcesCrossAudience(req.HostState.ExternalSources, aud) {
			return NewNotVisibleError()
		}
	}

	// Fail closed if synchronization is unavailable for mutable live inputs or
	// live head admission (C11/C13).
	if r.cfg.AdmissionGuard == nil && (!req.AllowHistorical || r.cfg.hasMutableLiveInputs()) {
		return NewError(DiagOutcomeUncertain, "admission guard required for mutable live sources", ErrOutcomeUncertain)
	}

	headGenMatches, headMemPinMatches, headPolicyMatches, headDiscMatches := true, true, true, true
	headRevoked := req.Revoked
	headUncertain := req.RevocationUncertain
	headScopeMismatch, headLoaded := false, false
	headCutRevWM := ""
	var headErr error
	loadHead := func() {
		head, headGen, ok, herr := r.cfg.Generations.LoadHeadGeneration(ctx, subject, pk)
		switch {
		case errors.Is(herr, ErrRevoked):
			headRevoked = true
		case errors.Is(herr, ErrQuarantined) || errors.Is(herr, ErrOutcomeUncertain):
			headUncertain = true
		case herr != nil:
			headErr = herr
		case !ok:
			headGenMatches = false
		case !head.Subject.Equal(subject) || head.Partition != pk || !headGen.Subject.Equal(subject) || headGen.Partition != pk:
			headScopeMismatch = true
		default:
			headLoaded = true
			headGenMatches = head.GenerationID == reading.Binding.GenerationID && headGen.GenerationID == head.GenerationID && headGen.LogicalDigest == head.LogicalDigest
			headMemPinMatches = headGen.Cut.MemoryPin == reading.Binding.MemoryPin
			headPolicyMatches = headGen.Cut.PolicyRevision == reading.Binding.PolicyRevision
			headDiscMatches = headGen.Cut.DisclosureRevision == reading.Binding.DisclosureRevision
			headCutRevWM = headGen.Cut.RevocationWatermark
		}
	}

	// When AdmissionVersion is configured, final head I/O runs outside
	// AdmissionGuard bracketed by mandatory version checks inside the guard.
	// Without AdmissionVersion, final head I/O runs strictly inside AdmissionGuard.
	headOutsideGuard := !req.AllowHistorical && r.cfg.AdmissionVersion != nil
	var verBefore uint64
	verUncertain := false
	if headOutsideGuard {
		var authDenied bool
		if gerr := r.withAdmissionGuard(ctx, aud, func() error {
			if r.cfg.Authorizer != nil {
				if err := r.cfg.Authorizer.AuthorizeRead(ctx, aud, reading.Binding.Profile, reading.Binding.PolicyRevision); err != nil {
					authDenied = true
					return nil
				}
			}
			if v, verr := r.cfg.AdmissionVersion(ctx, aud); verr != nil {
				verUncertain = true
			} else {
				verBefore = v
			}
			return nil
		}); gerr != nil {
			return gerr
		}
		if authDenied {
			r.invalidatePartition(pk)
			return NewNotVisibleError()
		}
		headUncertain = headUncertain || verUncertain
		loadHead()
	}

	runAdmit := func() error {
		if r.cfg.Authorizer != nil {
			if err := r.cfg.Authorizer.AuthorizeRead(ctx, aud, reading.Binding.Profile, reading.Binding.PolicyRevision); err != nil {
				r.invalidatePartition(pk)
				return NewNotVisibleError()
			}
		}
		if !req.AllowHistorical && !headOutsideGuard {
			loadHead()
		}
		wmKnown, liveWM, hasRevStore := true, "", r.cfg.Revocations != nil
		if hasRevStore {
			if wm, werr := r.cfg.Revocations.RevocationWatermark(ctx, subject, pk); werr != nil || wm == "" {
				wmKnown = false
			} else {
				liveWM = wm
			}
		}
		host, hostOK := r.fetchLiveHost(ctx, aud, req.HostState)
		if !hostOK {
			return NewError(DiagUnavailable, "live host state unavailable", ErrUnavailable)
		}
		ledger, ledgerIso, ledgerOK := r.fetchLiveLedger(ctx, aud, req.Ledger, req.LedgerIsolated)
		if !ledgerOK || !ledgerIso || !ledger.Audience.Equal(aud) || checkLedgerNestedIsolation(ledger) != nil ||
			!host.Subject.Equal(subject) || !host.Incarnation.Subject.Equal(subject) || externalSourcesCrossAudience(host.ExternalSources, aud) ||
			headScopeMismatch {
			return NewNotVisibleError()
		}
		if err := firstErr(host.Validate(), ledger.Validate()); err != nil {
			return err
		}
		if headErr != nil {
			return headErr
		}
		if !hasRevStore {
			liveWM, wmKnown = host.RevocationWatermark, host.RevocationWatermark != ""
		}

		uncertain := headUncertain
		if !uncertain {
			if u, uerr := r.checkRevocationUncertain(ctx, aud); uerr != nil || u {
				uncertain = true
			}
		}
		versionMatches := true
		if r.cfg.AdmissionVersion != nil && !verUncertain {
			if v, verr := r.cfg.AdmissionVersion(ctx, aud); verr != nil {
				uncertain = true
			} else if headOutsideGuard && v != verBefore {
				versionMatches = false
			}
		}
		revoked := headRevoked || (headLoaded && hasRevStore && wmKnown && headCutRevWM != liveWM)
		policyMatches := headPolicyMatches && reading.Binding.PolicyRevision == host.PolicyRevision
		discMatches := headDiscMatches && reading.Binding.DisclosureRevision == host.DisclosureRevision

		r.mu.Lock()
		defer r.mu.Unlock()
		if r.closed {
			return NewError(DiagUnavailable, "reader closed", ErrUnavailable)
		}
		epochMatches := versionMatches && req.ExpectedEpoch == r.captureEpochLocked(sk, pk) && (r.cfg.Invalidation == nil || r.subs[pk] != nil)
		wmMatches := wmKnown && reading.Binding.RevocationWatermark == liveWM && host.RevocationWatermark == liveWM
		dec, err := readingpolicy.TryAdmitOutput(readingpolicy.AdmissionInput{
			BindingValid: true, AudienceMatches: true, ProfileMatches: reading.Binding.Profile.Valid(),
			GenerationMatches: headGenMatches, MemoryPinMatches: headMemPinMatches, PolicyMatches: policyMatches,
			DisclosureMatches: discMatches, ConfigMatches: reading.Binding.CurrentConfigRef.Equal(host.ConfigRef),
			HostRevMatches:          reading.Binding.HostStateRevision == host.HostStateRevision && reading.Binding.HostStateRevision == ledger.HostStateRevision,
			LedgerCheckpointMatches: reading.Binding.LedgerCheckpoint == ledger.Checkpoint, LedgerIsolated: ledgerIso,
			EpochMatches: epochMatches, WatermarkKnown: wmKnown, WatermarkMatches: wmMatches,
			RevocationUncertain: uncertain, Revoked: revoked, Quarantined: host.Quarantined,
			Expired: r.now().After(reading.Binding.ValidUntil.UTC()), EnvelopeValid: true,
			ChunkIndex: chunkIndex, MandatoryCompleteInChunk: mandatoryComplete,
		})
		if err != nil {
			return NewError(DiagIncompatible, fmt.Sprintf("admission policy error: %v", err), ErrInvalid)
		}
		if !dec.Admit {
			if dec.ClearCache {
				r.clearPartitionCacheLocked(pk)
			}
			if dec.CollapseNotVisible {
				return NewNotVisibleError()
			}
			code := DiagnosticCode(dec.Diagnostic)
			switch code {
			case DiagOutcomeUncertain:
				if host.Quarantined {
					return NewError(code, dec.Reason, ErrQuarantined)
				}
				return NewError(code, dec.Reason, ErrOutcomeUncertain)
			case DiagBudgetExceeded:
				return NewError(code, dec.Reason, ErrBudgetExceeded)
			case DiagPinChanged:
				if revoked || !wmMatches || !epochMatches {
					return NewError(code, dec.Reason, ErrRevoked)
				}
				return NewError(code, dec.Reason, ErrConflict)
			default:
				return NewError(code, dec.Reason, ErrUnavailable)
			}
		}
		if emit != nil {
			return emit(reading.Clone(), slices.Clone(canon))
		}
		return nil
	}
	return r.withAdmissionGuard(ctx, aud, runAdmit)
}

func (r *SelfReader) checkRevocationUncertain(ctx context.Context, aud Audience) (bool, error) {
	if r.cfg.RevocationUncertain == nil {
		return false, nil
	}
	return r.cfg.RevocationUncertain(ctx, aud)
}

func (r *SelfReader) loadRevocations(ctx context.Context, subject Subject, pk string) ([]RevocationRecord, string, bool, error) {
	if r.cfg.Revocations == nil {
		return nil, "", false, nil
	}
	recs, err := r.cfg.Revocations.ListRevocations(ctx, subject, pk)
	if err != nil {
		return nil, "", true, err
	}
	for _, rec := range recs {
		if err := rec.Validate(); err != nil || !rec.Subject.Equal(subject) || (rec.Partition != "" && rec.Partition != pk) {
			return nil, "", true, NewError(DiagCorrupt, "invalid or foreign revocation record", ErrCorrupt)
		}
	}
	wm, err := r.cfg.Revocations.RevocationWatermark(ctx, subject, pk)
	if err != nil || wm == "" {
		return nil, "", true, NewError(DiagOutcomeUncertain, "missing revocation watermark", ErrOutcomeUncertain)
	}
	return recs, wm, true, nil
}

func (r *SelfReader) resolveLiveInputs(ctx context.Context, req ReadRequest, refreshed bool) (HostState, LiveLedgerSnapshot, bool, error) {
	var hReq *HostState
	var lReq *LiveLedgerSnapshot
	var isoReq *bool
	if !refreshed {
		iso := req.LedgerIsolated
		hReq, lReq, isoReq = req.HostState, req.Ledger, &iso
	}
	host, hOK := r.fetchLiveHost(ctx, req.Binding.Audience, hReq)
	if !hOK {
		return HostState{}, LiveLedgerSnapshot{}, false, NewError(DiagUnavailable, "live host state is required", ErrUnavailable)
	}
	ledger, iso, lOK := r.fetchLiveLedger(ctx, req.Binding.Audience, lReq, isoReq)
	if !lOK {
		return HostState{}, LiveLedgerSnapshot{}, false, NewNotVisibleError()
	}
	return host, ledger, iso, nil
}

func (r *SelfReader) fetchLiveHost(ctx context.Context, aud Audience, fallback *HostState) (HostState, bool) {
	if r.cfg.LiveHostState != nil {
		h, err := r.cfg.LiveHostState(ctx, aud)
		return h, err == nil
	}
	if fallback != nil {
		return fallback.Clone(), true
	}
	return HostState{}, false
}

func (r *SelfReader) fetchLiveLedger(ctx context.Context, aud Audience, fallback *LiveLedgerSnapshot, fallbackIso *bool) (LiveLedgerSnapshot, bool, bool) {
	if r.cfg.LiveLedger != nil {
		l, iso, err := r.cfg.LiveLedger(ctx, aud)
		return l, iso, err == nil
	}
	if fallback != nil {
		iso := fallbackIso != nil && *fallbackIso
		return fallback.Clone(), iso, true
	}
	return LiveLedgerSnapshot{}, false, false
}

func (r *SelfReader) loadGeneration(ctx context.Context, binding ReadingBinding, fromGenID string, collapseRevoked bool) (Generation, error) {
	subject, pk := binding.Audience.SubjectID(), binding.Audience.PartitionKey()
	if fromGenID != "" {
		gen, err := r.cfg.Generations.LoadGeneration(ctx, subject, pk, fromGenID)
		if err != nil {
			if errors.Is(err, ErrNotFound) || errors.Is(err, ErrTombstoned) || (collapseRevoked && errors.Is(err, ErrRevoked)) {
				return Generation{}, NewNotVisibleError()
			}
			return Generation{}, err
		}
		if !gen.Subject.Equal(subject) || gen.Partition != pk || !gen.Cut.Subject.Equal(subject) || gen.Cut.Partition != pk {
			return Generation{}, NewNotVisibleError()
		}
		if err := gen.Validate(); err != nil || gen.GenerationID != fromGenID {
			return Generation{}, NewError(DiagCorrupt, "invalid generation manifest", ErrCorrupt)
		}
		return gen, nil
	}
	head, gen, ok, err := r.cfg.Generations.LoadHeadGeneration(ctx, subject, pk)
	if err != nil {
		if errors.Is(err, ErrNotFound) || (collapseRevoked && errors.Is(err, ErrRevoked)) {
			return Generation{}, NewNotVisibleError()
		}
		if errors.Is(err, ErrRevoked) {
			return Generation{}, NewError(DiagPinChanged, "generation revoked", ErrRevoked)
		}
		return Generation{}, err
	}
	if !ok {
		return Generation{}, NewNotVisibleError()
	}
	if !head.Subject.Equal(subject) || head.Partition != pk || !gen.Subject.Equal(subject) || gen.Partition != pk {
		return Generation{}, NewNotVisibleError()
	}
	if err := firstErr(head.Validate(), gen.Validate()); err != nil {
		return Generation{}, err
	}
	if head.GenerationID != gen.GenerationID || head.LogicalDigest != gen.LogicalDigest {
		return Generation{}, NewError(DiagCorrupt, "head and generation manifest mismatch", ErrCorrupt)
	}
	return gen, nil
}

func checkGenerationRevocations(gen Generation, recs []RevocationRecord) error {
	if len(recs) == 0 {
		return nil
	}
	revoked := func(src string) bool {
		return slices.ContainsFunc(recs, func(rec RevocationRecord) bool {
			return rec.AppliesTo(gen.Subject, gen.Partition, src, "", nil)
		})
	}
	for _, pin := range gen.Cut.SourcePins {
		if revoked(pin.SourceID) && (pin.Required || pin.Coverage != CoverageRevoked) {
			return NewError(DiagPinChanged, "source revoked", ErrRevoked)
		}
	}
	for _, cov := range gen.Coverage {
		if revoked(cov.SourceID) && cov.Status != CoverageRevoked {
			return NewError(DiagPinChanged, "coverage source revoked", ErrRevoked)
		}
	}
	for _, f := range gen.Facets {
		if slices.ContainsFunc(f.InputDependencies, revoked) {
			return NewError(DiagPinChanged, "facet dependency revoked", ErrRevoked)
		}
	}
	return nil
}

func (r *SelfReader) loadAllFacets(ctx context.Context, gen Generation, limits Limits, recs []RevocationRecord) (map[FacetKind]FacetPayload, error) {
	out := make(map[FacetKind]FacetPayload, FacetCount)
	totalBytes := 0
	for _, fref := range gen.Facets {
		if fref.Kind == FacetDevelopment && !r.cfg.Flags.DevelopmentReader {
			continue
		}
		if fref.ObjectRef.ScopeRef != "" && fref.ObjectRef.ScopeRef != gen.Partition {
			return nil, NewNotVisibleError()
		}
		raw, err := r.cfg.Generations.LoadObject(ctx, gen.Subject, gen.Partition, fref.ObjectRef.Digest)
		if err != nil {
			if errors.Is(err, ErrNotFound) || errors.Is(err, ErrTombstoned) {
				return nil, NewNotVisibleError()
			}
			return nil, err
		}
		totalBytes += len(raw)
		if limits.MaxSourceBytes > 0 && totalBytes > limits.MaxSourceBytes {
			return nil, NewError(DiagBudgetExceeded, "facet bytes exceed limits.maxSourceBytes", ErrBudgetExceeded)
		}
		if DigestBytes(raw) != fref.ObjectRef.Digest {
			return nil, NewError(DiagCorrupt, "facet object digest mismatch", ErrCorrupt)
		}
		var fp FacetPayload
		if err := DecodeStrictJSON(raw, &fp); err != nil {
			return nil, NewError(DiagCorrupt, fmt.Sprintf("decode facet %q payload: %v", fref.Kind, err), ErrCorrupt)
		}
		if !fp.Subject.Equal(gen.Subject) || fp.Partition != gen.Partition {
			return nil, NewNotVisibleError()
		}
		if err := fp.Validate(); err != nil || fp.Kind != fref.Kind || fp.Schema != fref.Schema ||
			fp.LogicalDigest != fref.LogicalDigest {
			return nil, NewError(DiagCorrupt, "facet payload header mismatch", ErrCorrupt)
		}
		if slices.ContainsFunc(fp.InputDependencies, func(dep string) bool {
			return slices.ContainsFunc(recs, func(rec RevocationRecord) bool {
				return rec.AppliesTo(gen.Subject, gen.Partition, dep, "", nil)
			})
		}) {
			return nil, NewError(DiagPinChanged, "facet payload dependency revoked", ErrRevoked)
		}
		canon, err := CanonicalizeRawJSON(fp.CanonicalJSON)
		if err != nil {
			return nil, NewError(DiagCorrupt, "facet canonical JSON invalid", ErrCorrupt)
		}
		fp.CanonicalJSON = canon
		out[fref.Kind] = fp
	}
	return out, nil
}

func decodeScopedFacet[T validator](facets map[FacetKind]FacetPayload, kind FacetKind, inScope func(T) bool) (*T, error) {
	fp, ok := facets[kind]
	if !ok || bytes.Equal(bytes.TrimSpace(fp.CanonicalJSON), []byte("{}")) {
		return nil, nil
	}
	var v T
	if err := DecodeStrictJSON(fp.CanonicalJSON, &v); err != nil {
		return nil, NewError(DiagCorrupt, fmt.Sprintf("decode %s facet: %v", kind, err), ErrCorrupt)
	}
	if !inScope(v) {
		return nil, NewNotVisibleError()
	}
	if err := v.Validate(); err != nil {
		return nil, NewError(DiagCorrupt, err.Error(), ErrCorrupt)
	}
	return &v, nil
}

type rankedItem struct {
	bucket uint8
	prio   uint32
	item   ReadingItem
}

type itemCollector struct {
	profile    string
	subject    Subject
	partKey    string
	revs       []RevocationRecord
	denied     []string
	droppedIDs map[string]bool
	required   []rankedItem
	optional   []rankedItem
	unavail    []SourceCoverage
	err        error
}

func (c *itemCollector) markDropped(id string) {
	if id == "" {
		return
	}
	if c.droppedIDs == nil {
		c.droppedIDs = make(map[string]bool)
	}
	c.droppedIDs[id] = true
}

func (c *itemCollector) markDroppedMap(m map[string]bool) {
	for id, ok := range m {
		if ok {
			c.markDropped(id)
		}
	}
}

func (c *itemCollector) filterVisibleRefs(refs []Ref) []Ref {
	if len(refs) == 0 {
		return nil
	}
	out := make([]Ref, 0, len(refs))
	for _, r := range refs {
		if c.refBlocked(r.ID, r.ScopeRef) {
			continue
		}
		out = append(out, r)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (c *itemCollector) addCov(cov SourceCoverage) {
	if cov.Status != CoverageComplete && cov.Status != CoverageRevoked && !c.sourceBlocked(cov.SourceID) {
		c.unavail = append(c.unavail, cov)
	}
}

func (c *itemCollector) add(facet FacetKind, key, kind string, payload any, refs []Ref) {
	if c.err != nil {
		return
	}
	dec, err := readingpolicy.TryClassifyItemOrder(c.profile, clampPolicyStr(string(facet), 32), clampPolicyStr(kind, 32))
	if err != nil {
		c.err = NewError(DiagIncompatible, fmt.Sprintf("item order policy error: %v", err), ErrInvalid)
		return
	}
	if !dec.Included {
		return
	}
	raw, err := CanonicalJSON(payload)
	if err != nil {
		c.err = err
		return
	}
	rk := rankedItem{
		bucket: dec.OrderBucket, prio: dec.Priority,
		item: ReadingItem{
			Key: safeReadingKey(key), Facet: facet, Kind: kind,
			Mandatory: dec.Mandatory, Priority: int(dec.Priority),
			Payload:      json.RawMessage(raw),
			EvidenceRefs: c.filterVisibleRefs(refs),
		},
	}
	if dec.Mandatory {
		c.required = append(c.required, rk)
	} else {
		c.optional = append(c.optional, rk)
	}
}

func (c *itemCollector) refBlocked(id, scopeRef string) bool {
	return (id != "" && c.droppedIDs[id]) || refBlockedInScope(c.subject, c.partKey, id, scopeRef, c.revs, c.denied)
}

func (c *itemCollector) sourceBlocked(src string) bool {
	return src != "" && (slices.Contains(c.denied, src) || entryRevoked(c.subject, c.partKey, src, "", nil, c.revs))
}

func (c *itemCollector) prefVisible(p Preference) bool {
	return !p.Suppressed && p.ScopeRef == c.partKey && !c.refBlocked(p.ID, "") && !c.refBlocked(p.Source.ID, p.Source.ScopeRef)
}

func (c *itemCollector) addConflict(prefix string, defaultFacet FacetKind, cf Conflict) {
	if c.sourceBlocked(cf.SourceID) || c.refBlocked(cf.ID, "") || c.droppedIDs[cf.ID] {
		return
	}
	cp := cf.Clone()
	cp.Refs = nonNilSlice(c.filterVisibleRefs(cp.Refs))
	if len(cf.Refs) > 0 && len(cp.Refs) == 0 {
		return
	}
	kind, facet := "conflict", cp.Facet
	if cp.Blocking {
		kind = "blocking_conflict"
	}
	if facet == "" {
		facet = defaultFacet
	}
	c.add(facet, prefix+cp.ID, kind, cp, cp.Refs)
}

func (r *SelfReader) compileReading(
	ctx context.Context, binding ReadingBinding, gen Generation, facets map[FacetKind]FacetPayload,
	ledger LiveLedgerSnapshot, host HostState, revs []RevocationRecord, req ReadRequest,
) (Reading, []byte, error) {
	aud, subject, pk, now := binding.Audience, binding.Audience.SubjectID(), binding.Audience.PartitionKey(), r.now()
	var denied []string
	if host.HistoricDisclosure != nil {
		denied = host.HistoricDisclosure.DeniedRefs
	}
	col := &itemCollector{profile: clampPolicyStr(string(binding.Profile), 32), subject: subject, partKey: pk, revs: revs, denied: denied}
	for _, c := range gen.Coverage {
		col.addCov(c)
	}
	var devFacet *DevelopmentFacet
	if !r.cfg.Flags.DevelopmentReader {
		col.addCov(SourceCoverage{SourceID: "development", Facet: FacetDevelopment, Status: CoverageUnavailable, Reason: "development reader disabled", Diagnostic: DiagUnavailable})
	} else {
		var derr error
		devFacet, derr = decodeDevelopmentFacetForReading(facets, subject, pk, aud, r.cfg.Flags.Enabled)
		if derr != nil {
			return Reading{}, nil, derr
		}
		if devFacet == nil {
			col.addCov(SourceCoverage{SourceID: "development", Facet: FacetDevelopment, Status: CoverageUnavailable, Reason: "development facet unwired", Diagnostic: DiagUnavailable})
		}
	}

	idFacet, err := decodeScopedFacet(facets, FacetIdentity, func(f IdentityFacet) bool {
		return f.Audience.Equal(aud) && f.Subject.Equal(subject) && f.Partition == pk
	})
	if err != nil {
		return Reading{}, nil, err
	}
	knowFacet, err := decodeScopedFacet(facets, FacetKnowledge, func(f KnowledgeFacet) bool { return f.Subject.Equal(subject) && f.Partition == pk })
	if err != nil {
		return Reading{}, nil, err
	}
	intentFacet, err := decodeScopedFacet(facets, FacetIntentions, func(f IntentionFacet) bool { return f.Subject.Equal(subject) && f.Partition == pk })
	if err != nil {
		return Reading{}, nil, err
	}
	capFacet, err := decodeScopedFacet(facets, FacetCapabilities, func(f CapabilityFacet) bool { return f.Subject.Equal(subject) && f.Partition == pk })
	if err != nil {
		return Reading{}, nil, err
	}
	relFacet, err := decodeScopedFacet(facets, FacetRelationships, func(f RelationshipFacet) bool {
		return f.Audience.Equal(aud) && f.Subject.Equal(subject) && f.Partition == pk
	})
	if err != nil {
		return Reading{}, nil, err
	}
	opPtr, err := decodeScopedFacet(facets, FacetOperations, func(f OperationalFacet) bool { return f.Subject.Equal(subject) && f.Partition == pk })
	if err != nil {
		return Reading{}, nil, err
	}
	opFacet := OperationalFacet{
		Schema: SchemaVersion, Subject: subject, Partition: pk,
		Snapshot: OperationalSnapshot{Schema: SchemaVersion, Subject: subject, IncarnationID: host.Incarnation.InstanceID, ConfigRef: host.ConfigRef, SourceHealth: []SourceCoverage{}, UnresolvedRefs: []string{}, ObservedAt: host.ObservedAt},
		Metrics:  []ObservedMetric{}, StaleEvidenceRefs: []string{}, PendingDecisions: []string{}, Coverage: []SourceCoverage{},
	}
	if opPtr != nil {
		opFacet = *opPtr
	} else {
		col.addCov(SourceCoverage{SourceID: "operations", Facet: FacetOperations, Status: CoverageUnavailable, Reason: "operations facet unavailable", Diagnostic: DiagUnavailable})
	}

	dropAllHistoric := host.HistoricDisclosure != nil && host.HistoricDisclosure.DropAllHistoricRefs
	collectDroppedIDs(col, aud, idFacet, opFacet, knowFacet, capFacet, intentFacet, relFacet)
	if devFacet != nil {
		for {
			before := len(col.droppedIDs)
			collectDroppedDevelopmentIDs(col, aud, devFacet, dropAllHistoric)
			if len(col.droppedIDs) == before {
				break
			}
			collectDroppedIDs(col, aud, idFacet, opFacet, knowFacet, capFacet, intentFacet, relFacet)
		}
	}
	visClaims, targetClaim, claimByID := filterVisibleClaims(col, knowFacet, req.ClaimID)
	if req.ClaimID != "" {
		if _, ok := claimByID[req.ClaimID]; !ok {
			return Reading{}, nil, NewNotVisibleError()
		}
	}
	if err := checkReceiptsViaPolicy(ledger.Delivery, ledger.Review, targetClaim, aud); err != nil {
		return Reading{}, nil, err
	}
	overlay, err := OverlayOperational(ctx, binding, opFacet, &ledger, true, host, targetClaim, now)
	if err != nil {
		return Reading{}, nil, err
	}

	col.add(FacetIdentity, "identity:subject", "subject_identity", map[string]any{"tenant": subject.Tenant, "subject": subject.ID, "permission": PermissionRecheckRequired}, nil)
	col.add(FacetIdentity, "identity:incarnation", "incarnation", map[string]any{
		"instanceId": host.Incarnation.InstanceID, "predecessor": host.Incarnation.Predecessor,
		"role": string(host.Incarnation.Role), "configuration": binding.CurrentConfigRef.ID,
		"configRevision": binding.CurrentConfigRef.Revision, "generationConfig": gen.Cut.ConfigRef.ID,
	}, nil)
	if !gen.Cut.ConfigRef.Equal(binding.CurrentConfigRef) || (idFacet != nil && !idFacet.Config.Ref.Equal(binding.CurrentConfigRef)) {
		from := gen.Cut.ConfigRef.ID
		if idFacet != nil {
			from = idFacet.Config.Ref.ID
		}
		col.add(FacetIdentity, "identity:config-change", "config_change", map[string]any{"from": from, "to": binding.CurrentConfigRef.ID}, nil)
	}
	if idFacet != nil {
		emitIdentityItems(col, idFacet)
	}

	col.add(FacetOperations, "ops:checkpoint", "ledger_checkpoint", map[string]any{"checkpoint": overlay.Checkpoint, "hostStateRevision": overlay.HostStateRevision, "permission": PermissionRecheckRequired}, nil)
	col.add(FacetOperations, "ops:receipts", "receipt", map[string]any{
		"targetClaim": targetClaim, "deliveryStatus": overlay.Receipts.DeliveryStatus, "reviewStatus": overlay.Receipts.ReviewStatus,
		"deliveryRef": overlay.Receipts.DeliveryRef, "reviewRef": overlay.Receipts.ReviewRef, "permission": PermissionRecheckRequired,
	}, nil)
	for _, v := range overlay.Vetoes {
		col.add(FacetOperations, "ops:veto:"+DigestBytes([]byte(v)).Hex()[:16], "veto", map[string]any{"veto": v}, nil)
	}
	for _, h := range overlay.Holds {
		col.add(FacetOperations, "ops:hold:"+h, "hold", map[string]any{"hold": h}, nil)
	}
	for _, d := range overlay.OpenDuties {
		col.add(FacetOperations, "ops:duty:"+d.ID, "duty", d, nil)
	}
	for _, op := range overlay.Operations {
		kind := "operation"
		if op.LookupRequired || op.DoNotRepeat || op.Operation.Outcome == "unknown" {
			kind = "operation_uncertain"
		}
		col.add(FacetOperations, "ops:op:"+op.Operation.ID, kind, op, nil)
	}
	for _, m := range opFacet.Metrics {
		if col.refBlocked(m.Key, "") {
			col.markDropped(m.Key)
			continue
		}
		col.add(FacetOperations, "ops:metric:"+m.Key, "operational_metric", m, nil)
	}
	for _, c := range opFacet.Coverage {
		col.addCov(c)
	}

	emitKnowledgeItems(col, visClaims, claimByID, knowFacet, req.ClaimID)
	if err := emitCapabilityItems(col, aud, capFacet, binding, req.ApplicabilityContext, now); err != nil {
		return Reading{}, nil, err
	}
	if intentFacet != nil {
		for _, c := range intentFacet.Coverage {
			col.addCov(c)
		}
		for _, e := range intentFacet.Objectives {
			cp, ok := scrubIntentionEntry(col, aud, e)
			if !ok {
				continue
			}
			kind := "objective"
			if cp.Owed && cp.Objective.Kind != ObjectiveProposed {
				kind = "objective_owed"
			}
			col.add(FacetIntentions, "intent:obj:"+cp.Objective.ID, kind, cp, cp.Objective.OwnerRefs)
		}
	}
	if relFacet != nil {
		if relFacet.Coverage != CoverageComplete {
			col.addCov(SourceCoverage{SourceID: "relationships", Facet: FacetRelationships, Status: relFacet.Coverage})
		}
		for _, e := range relFacet.Entries {
			if e.ScopeRef != pk || col.refBlocked(e.ID, e.ScopeRef) || col.refBlocked(e.Counterparty, "") ||
				entryRevoked(subject, pk, "", e.ID, e.DisclosureLabels, revs) {
				col.markDropped(e.ID)
				continue
			}
			cp := e.Clone()
			cp.InteractionRefs = nonNilSlice(col.filterVisibleRefs(cp.InteractionRefs))
			prefs := make([]Preference, 0, len(cp.Preferences))
			for _, p := range cp.Preferences {
				if col.prefVisible(p) {
					prefs = append(prefs, p)
				} else {
					col.markDropped(p.ID)
				}
			}
			cp.Preferences = prefs
			col.add(FacetRelationships, "rel:entry:"+cp.ID, "relationship", cp, cp.InteractionRefs)
		}
		for _, p := range relFacet.EffectivePreferences {
			if col.prefVisible(p) {
				col.add(FacetRelationships, "rel:pref:"+p.ID, "preference", p, []Ref{p.Source})
			} else {
				col.markDropped(p.ID)
			}
		}
		for _, cf := range relFacet.Conflicts {
			col.addConflict("rel:conflict:", FacetRelationships, cf)
		}
	}
	emitDevelopmentItems(col, aud, devFacet, dropAllHistoric)
	for _, cf := range gen.Conflicts {
		col.addConflict("gen:conflict:", FacetOperations, cf)
	}
	if col.err != nil {
		return Reading{}, nil, col.err
	}
	return r.packReading(binding, col.required, col.optional, col.unavail)
}

func (r *SelfReader) packReading(binding ReadingBinding, reqItems, optItems []rankedItem, unavail []SourceCoverage) (Reading, []byte, error) {
	order := func(a, b rankedItem) int {
		return cmp.Or(cmp.Compare(a.bucket, b.bucket), cmp.Compare(b.prio, a.prio), strings.Compare(a.item.Key, b.item.Key))
	}
	slices.SortFunc(reqItems, order)
	slices.SortFunc(optItems, order)
	required := make([]ReadingItem, len(reqItems))
	for i, x := range reqItems {
		required[i] = x.item
	}
	reading := Reading{
		Schema: SchemaVersion, Binding: binding, Required: required,
		Optional: []ReadingItem{}, Unavailable: dedupSortedCoverage(unavail),
	}
	lim := binding.Limits
	totalRefs := countReadingRefs(required)
	raw, err := measureReadingEnvelope(&reading)
	if err != nil {
		return Reading{}, nil, err
	}
	if dec, berr := r.evalBudget(true, raw, len(required), totalRefs, lim); berr != nil {
		return Reading{}, nil, berr
	} else if !dec.Admit {
		return Reading{}, nil, NewError(DiagBudgetExceeded, "mandatory reading content exceeds budget", ErrBudgetExceeded)
	}
	skipped := false
	for i, oi := range optItems {
		if len(reading.Required)+len(reading.Optional) >= lim.MaxItems {
			skipped = true
			break
		}
		reading.Optional = append(reading.Optional, oi.item)
		reading.TruncatedOptional = skipped || i < len(optItems)-1
		candRaw, merr := measureReadingEnvelope(&reading)
		if merr != nil {
			return Reading{}, nil, merr
		}
		odec, berr := r.evalBudget(false, candRaw, len(reading.Required)+len(reading.Optional), totalRefs+len(oi.item.EvidenceRefs), lim)
		if berr != nil {
			return Reading{}, nil, berr
		}
		if odec.Admit {
			totalRefs += len(oi.item.EvidenceRefs)
		} else {
			reading.Optional = reading.Optional[:len(reading.Optional)-1]
			skipped = true
		}
	}
	reading.TruncatedOptional = skipped
	raw, err = measureReadingEnvelope(&reading)
	if err != nil {
		return Reading{}, nil, err
	}
	if dec, berr := r.evalBudget(true, raw, len(reading.Required)+len(reading.Optional), totalRefs, lim); berr != nil {
		return Reading{}, nil, berr
	} else if !dec.Admit {
		return Reading{}, nil, NewError(DiagBudgetExceeded, "reading envelope exceeds budget", ErrBudgetExceeded)
	}
	if err := reading.Validate(); err != nil {
		return Reading{}, nil, err
	}
	return reading, raw, nil
}

func (r *SelfReader) evalBudget(mandatory bool, raw []byte, items, refs int, lim Limits) (readingpolicy.BudgetDecision, error) {
	tok := r.cfg.TokenCounter(raw)
	if tok < 0 {
		return readingpolicy.BudgetDecision{}, NewError(DiagIncompatible, "token counter returned negative count", ErrInvalid)
	}
	dec, err := readingpolicy.TryAdmitBudget(readingpolicy.BudgetInput{
		IsMandatory: mandatory, SerializedBytes: uint64(len(raw)), MaxBytes: uint64(lim.MaxBytes),
		ItemCount: uint64(items), MaxItems: uint64(lim.MaxItems),
		TokenCount: uint64(tok), MaxTokens: uint64(lim.MaxTokens), EnforceTokens: lim.MaxTokens > 0,
		RefCount: uint64(refs), MaxReferences: uint64(lim.MaxReferences), EnforceReferences: lim.MaxReferences > 0,
	})
	if err != nil {
		return readingpolicy.BudgetDecision{}, NewError(DiagIncompatible, fmt.Sprintf("budget policy error: %v", err), ErrInvalid)
	}
	return dec, nil
}

func measureReadingEnvelope(r *Reading) ([]byte, error) {
	r.ByteSize = 0
	for range 5 {
		raw, err := CanonicalJSON(*r)
		if err != nil {
			return nil, err
		}
		if len(raw) == r.ByteSize {
			return raw, nil
		}
		r.ByteSize = len(raw)
	}
	return nil, NewError(DiagIncompatible, "reading byteSize failed to converge", ErrInvalid)
}

func decodeDevelopmentFacetForReading(facets map[FacetKind]FacetPayload, subject Subject, pk string, aud Audience, strict bool) (*DevelopmentFacet, error) {
	fp, ok := facets[FacetDevelopment]
	if !ok {
		return nil, nil
	}
	trimmed := bytes.TrimSpace(fp.CanonicalJSON)
	if bytes.Equal(trimmed, []byte("{}")) {
		return nil, nil
	}
	if !strict {
		// Preserve legacy pre-S7 untyped placeholder (no schema/domain) when
		// SelfReader is invoked directly with Flags.Enabled=false.
		var hdr struct {
			Schema *int    `json:"schema"`
			Domain *string `json:"domain"`
		}
		if err := json.Unmarshal(trimmed, &hdr); err == nil && hdr.Schema == nil && hdr.Domain == nil {
			return nil, nil
		}
	}
	return decodeScopedFacet(facets, FacetDevelopment, func(f DevelopmentFacet) bool {
		return f.Subject.Equal(subject) && f.Partition == pk && (f.Audience == nil || f.Audience.Equal(aud))
	})
}

func collectDroppedDevelopmentIDs(col *itemCollector, aud Audience, devFacet *DevelopmentFacet, dropAllHistoric bool) {
	if devFacet == nil {
		return
	}
	subject, pk := col.subject, col.partKey
	for i := range devFacet.Entries {
		rec := DevelopmentRecordInput{Audience: aud, Entry: devFacet.Entries[i], Outcome: devFacet.Outcomes[i]}
		if col.droppedIDs[rec.Entry.ID] {
			continue
		}
		if dropAllHistoric || recordInputBlocked(col, subject, pk, rec) {
			markDroppedRecordOutputs(col, rec)
		}
	}
	for _, ps := range devFacet.ProposedStudies {
		if col.droppedIDs[ps.ID] {
			continue
		}
		if dropAllHistoric || !ps.Audience.Equal(aud) || proposedStudyBlocked(col, subject, pk, ps) {
			col.markDropped(ps.ID)
		}
	}
}

func emitDevelopmentItems(col *itemCollector, aud Audience, devFacet *DevelopmentFacet, dropAllHistoric bool) {
	if devFacet == nil {
		return
	}
	subject, pk := col.subject, col.partKey
	for i := range devFacet.Entries {
		e, o := devFacet.Entries[i], devFacet.Outcomes[i]
		rec := DevelopmentRecordInput{Audience: aud, Entry: e, Outcome: o}
		if dropAllHistoric || col.droppedIDs[e.ID] || recordInputBlocked(col, subject, pk, rec) {
			continue
		}
		var refs []Ref
		for _, r := range []*Ref{e.PreviousClaimRef, e.NextClaimRef, e.TrialRef, e.HoldoutRef, e.AdoptionRef, e.WithdrawalRef} {
			if r != nil {
				refs = append(refs, *r)
			}
		}
		col.add(FacetDevelopment, "dev:entry:"+e.ID, "development", struct {
			Entry      DevelopmentEntry   `json:"entry"`
			Outcome    DevelopmentOutcome `json:"outcome"`
			Permission string             `json:"permission"`
		}{Entry: e.Clone(), Outcome: o.Clone(), Permission: PermissionRecheckRequired}, refs)
	}
	for _, ps := range devFacet.ProposedStudies {
		if dropAllHistoric || !ps.Audience.Equal(aud) || col.droppedIDs[ps.ID] || proposedStudyBlocked(col, subject, pk, ps) {
			continue
		}
		var refs []Ref
		if ps.QuestionRef != nil {
			refs = append(refs, *ps.QuestionRef)
		}
		if ps.ProposalRef != nil {
			refs = append(refs, *ps.ProposalRef)
		}
		col.add(FacetDevelopment, "dev:proposal:"+ps.ID, "development", struct {
			ProposedStudy    ProposedStudySpec `json:"proposedStudy"`
			HumanReviewOnly  bool              `json:"humanReviewOnly"`
			AuthorizesLaunch bool              `json:"authorizesLaunch"`
			Permission       string            `json:"permission"`
		}{ProposedStudy: ps.Clone(), HumanReviewOnly: true, AuthorizesLaunch: false, Permission: PermissionRecheckRequired}, refs)
	}
	for _, cf := range devFacet.Conflicts {
		col.addConflict("dev:conflict:", FacetDevelopment, cf)
	}
	for _, c := range devFacet.Coverage {
		col.addCov(c)
	}
}

func collectDroppedIDs(
	col *itemCollector, aud Audience,
	idFacet *IdentityFacet, opFacet OperationalFacet,
	knowFacet *KnowledgeFacet, capFacet *CapabilityFacet,
	intentFacet *IntentionFacet, relFacet *RelationshipFacet,
) {
	subject, pk, revs, denied := col.subject, col.partKey, col.revs, col.denied
	for {
		before := len(col.droppedIDs)
		if idFacet != nil {
			for _, h := range idFacet.DevelopedHabits {
				if h.ScopeRef != pk || col.refBlocked(h.ID, h.ScopeRef) {
					col.markDropped(h.ID)
				}
			}
		}
		for _, m := range opFacet.Metrics {
			if col.refBlocked(m.Key, "") {
				col.markDropped(m.Key)
			}
		}
		if relFacet != nil {
			for _, e := range relFacet.Entries {
				if e.ScopeRef != pk || col.refBlocked(e.ID, e.ScopeRef) || col.refBlocked(e.Counterparty, "") ||
					entryRevoked(subject, pk, "", e.ID, e.DisclosureLabels, revs) {
					col.markDropped(e.ID)
				}
				for _, p := range e.Preferences {
					if !col.prefVisible(p) {
						col.markDropped(p.ID)
					}
				}
			}
			for _, p := range relFacet.EffectivePreferences {
				if !col.prefVisible(p) {
					col.markDropped(p.ID)
				}
			}
		}
		if capFacet != nil {
			_, droppedCaps, droppedCohorts, droppedExtras := scrubCapabilityFacet(col, aud, *capFacet)
			col.markDroppedMap(droppedCaps)
			col.markDroppedMap(droppedCohorts)
			col.markDroppedMap(droppedExtras)
		}
		if knowFacet != nil {
			for _, c := range knowFacet.Claims {
				if col.droppedIDs[c.ID] {
					continue
				}
				if !c.Subject.Equal(subject) || c.ScopeRef != pk || c.Coverage == CoverageRevoked || claimRevoked(subject, pk, c, revs, denied) {
					col.markDropped(c.ID)
					continue
				}
				if c.MethodRef != nil && col.refBlocked(c.MethodRef.ID, c.MethodRef.ScopeRef) {
					col.markDropped(c.ID)
					continue
				}
				for _, ref := range slices.Concat(c.Supporting, c.DependsOn) {
					if col.refBlocked(ref.ID, ref.ScopeRef) {
						col.markDropped(c.ID)
						break
					}
				}
			}
		}
		if intentFacet != nil {
			for _, e := range intentFacet.Objectives {
				if col.droppedIDs[e.Objective.ID] {
					continue
				}
				if _, ok := scrubIntentionEntry(col, aud, e); !ok {
					col.markDropped(e.Objective.ID)
				}
			}
		}
		if len(col.droppedIDs) == before {
			break
		}
	}
}

func scrubIntentionEntry(col *itemCollector, aud Audience, e IntentionEntry) (IntentionEntry, bool) {
	if e.Objective.ScopeRef != col.partKey || col.refBlocked(e.Objective.ID, "") ||
		col.refBlocked(e.Objective.PrioritySource, "") || col.sourceBlocked(e.Objective.PrioritySource) ||
		(len(e.Objective.TaskLinks) > 0 && (aud.Task == "" || !slices.Contains(e.Objective.TaskLinks, aud.Task))) {
		return IntentionEntry{}, false
	}
	cp := e.Clone()
	cp.Objective.OwnerRefs = nonNilSlice(col.filterVisibleRefs(cp.Objective.OwnerRefs))
	if len(cp.Objective.TaskLinks) > 0 {
		cp.Objective.TaskLinks = []string{aud.Task}
	}
	origDutyID := cp.Objective.DutyID
	dutyBlocked := false
	if origDutyID != "" && col.refBlocked(origDutyID, "") {
		cp.Objective.DutyID = ""
		dutyBlocked = true
	}
	var blockedDutyIDs, blockedPlans map[string]bool
	cp.Links = nonNilSlice(slices.DeleteFunc(slices.Clone(cp.Links), func(lnk SourceNativeLink) bool {
		if isTaskNativeLinkRole(lnk.Role) && (aud.Task == "" || lnk.NativeID != aud.Task) {
			return true
		}
		blocked := col.refBlocked(lnk.NativeID, "") || col.refBlocked(lnk.Owner, "") || col.sourceBlocked(lnk.Owner) ||
			(lnk.Ref != nil && col.refBlocked(lnk.Ref.ID, lnk.Ref.ScopeRef))
		if blocked && lnk.NativeID != "" {
			switch strings.ToLower(strings.TrimSpace(lnk.Role)) {
			case "duty":
				if blockedDutyIDs == nil {
					blockedDutyIDs = make(map[string]bool)
				}
				blockedDutyIDs[lnk.NativeID] = true
				if origDutyID == "" || lnk.NativeID == origDutyID {
					cp.Objective.DutyID = ""
					dutyBlocked = true
				}
			case "plan":
				if blockedPlans == nil {
					blockedPlans = make(map[string]bool)
				}
				blockedPlans[lnk.NativeID] = true
			}
		}
		return blocked
	}))
	if len(blockedDutyIDs) > 0 || len(blockedPlans) > 0 {
		cp.Links = nonNilSlice(slices.DeleteFunc(cp.Links, func(lnk SourceNativeLink) bool {
			switch strings.ToLower(strings.TrimSpace(lnk.Role)) {
			case "duty":
				return blockedDutyIDs[lnk.NativeID]
			case "plan":
				return blockedPlans[lnk.NativeID]
			default:
				return false
			}
		}))
	}
	cp.Objective.PlanLinks = nonNilSlice(slices.DeleteFunc(slices.Clone(cp.Objective.PlanLinks), func(pl string) bool {
		return col.refBlocked(pl, "") || blockedPlans[pl]
	}))
	if dutyBlocked && cp.Objective.DutyID == "" && cp.DutyStatus == "open" {
		cp.DutyStatus = "unknown"
	}
	// Preserve intention.go's independent proof invariant for owed objectives
	// after scrubbing OwnerRefs and blocked DutyIDs.
	if err := cp.Validate(); err != nil {
		return IntentionEntry{}, false
	}
	return cp, true
}

func filterVisibleClaims(col *itemCollector, f *KnowledgeFacet, explicit string) ([]Claim, string, map[string]Claim) {
	byID := make(map[string]Claim)
	if f == nil {
		return nil, explicit, byID
	}
	var vis []Claim
	for _, c := range f.Claims {
		if !c.Subject.Equal(col.subject) || c.ScopeRef != col.partKey || c.Coverage == CoverageRevoked || col.refBlocked(c.ID, c.ScopeRef) {
			continue
		}
		vis = append(vis, c)
		byID[c.ID] = c
	}
	if explicit != "" {
		return vis, explicit, byID
	}
	sup := supersededClaimIDs(vis)
	target := ""
	for _, pass := range []bool{true, false} {
		for _, c := range vis {
			visSup := c.Supersedes != nil && !col.refBlocked(c.Supersedes.ID, c.Supersedes.ScopeRef)
			if c.Currency == CurrencyCurrent && !sup[c.ID] && (!pass || visSup) && (target == "" || c.ID < target) {
				target = c.ID
			}
		}
		if target != "" {
			break
		}
	}
	return vis, target, byID
}

func supersededClaimIDs(claims []Claim) map[string]bool {
	sup := make(map[string]bool, len(claims))
	for _, c := range claims {
		if c.Supersedes != nil {
			sup[c.Supersedes.ID] = true
		}
	}
	return sup
}

func refBlockedInScope(subject Subject, pk, id, scopeRef string, revs []RevocationRecord, denied []string) bool {
	if scopeRef != "" && scopeRef != pk {
		return true
	}
	return id != "" && (slices.Contains(denied, id) || entryRevoked(subject, pk, "", id, nil, revs))
}

func claimRevoked(subject Subject, pk string, c Claim, revs []RevocationRecord, denied []string) bool {
	if refBlockedInScope(subject, pk, c.ID, c.ScopeRef, revs, denied) {
		return true
	}
	if c.MethodRef != nil && refBlockedInScope(subject, pk, c.MethodRef.ID, c.MethodRef.ScopeRef, revs, denied) {
		return true
	}
	for _, ref := range slices.Concat(c.Supporting, c.DependsOn) {
		if refBlockedInScope(subject, pk, ref.ID, ref.ScopeRef, revs, denied) {
			return true
		}
	}
	return false
}

func entryRevoked(subject Subject, pk, sourceID, recordID string, labels []string, revs []RevocationRecord) bool {
	return slices.ContainsFunc(revs, func(rec RevocationRecord) bool {
		if !rec.Subject.Equal(subject) || (rec.Partition != "" && rec.Partition != pk) {
			return false
		}
		if rec.SourceID != "" && sourceID != "" && rec.SourceID != sourceID {
			return false
		}
		if rec.RecordID == "" && rec.LabelRef == "" {
			return sourceID != "" && rec.SourceID == sourceID
		}
		if rec.RecordID != "" && rec.RecordID != recordID {
			return false
		}
		return rec.LabelRef == "" || slices.Contains(labels, rec.LabelRef)
	})
}

func emitIdentityItems(col *itemCollector, f *IdentityFacet) {
	lin := f.Lineage.Clone()
	if lin.OriginRef != nil && col.refBlocked(lin.OriginRef.ID, lin.OriginRef.ScopeRef) {
		lin.OriginRef = nil
	}
	if lin.OriginSubject != nil && (col.refBlocked(lin.OriginSubject.ID, "") || col.refBlocked(lin.OriginSubject.String(), "")) {
		lin.OriginSubject = nil
	}
	col.add(FacetIdentity, "identity:lineage", "lineage", lin, nil)
	if !col.refBlocked(f.Charter.Ref.ID, f.Charter.Ref.ScopeRef) {
		col.add(FacetIdentity, "identity:charter", "charter", f.Charter, []Ref{f.Charter.Ref})
	}
	if f.Character.ScopeRef == col.partKey && !col.refBlocked(f.Character.Ref.ID, f.Character.Ref.ScopeRef) {
		col.add(FacetIdentity, "identity:character", "character", f.Character, []Ref{f.Character.Ref})
	}
	for _, h := range f.DevelopedHabits {
		if h.ScopeRef != col.partKey || col.refBlocked(h.ID, h.ScopeRef) {
			col.markDropped(h.ID)
			continue
		}
		hp := h.Clone()
		if hp.AdoptionRef != nil && col.refBlocked(hp.AdoptionRef.ID, hp.AdoptionRef.ScopeRef) {
			hp.AdoptionRef = nil
		}
		hp.EvidenceRefs = nonNilSlice(col.filterVisibleRefs(hp.EvidenceRefs))
		col.add(FacetIdentity, "identity:habit:"+hp.ID, "habit", hp, nil)
	}
}

func emitKnowledgeItems(col *itemCollector, vis []Claim, byID map[string]Claim, f *KnowledgeFacet, claimID string) {
	if f != nil {
		for _, c := range f.Coverage {
			col.addCov(c)
		}
		for _, cf := range f.Conflicts {
			col.addConflict("knowledge:conflict:", FacetKnowledge, cf)
		}
	}
	supersedesVisible := func(c Claim) bool {
		return c.Supersedes != nil && !col.refBlocked(c.Supersedes.ID, c.Supersedes.ScopeRef)
	}
	payload := func(c Claim) map[string]any {
		m := map[string]any{
			"id": c.ID, "revision": c.Revision, "predicate": c.Predicate, "typedValue": c.TypedValue,
			"origin": string(c.Origin), "finding": string(c.Finding), "currency": string(c.Currency),
			"coverage": string(c.Coverage), "grants": 0, "permission": PermissionRecheckRequired,
		}
		if supersedesVisible(c) {
			m["supersedes"] = c.Supersedes.ID
		}
		return m
	}
	if claimID != "" {
		c := byID[claimID]
		col.add(FacetKnowledge, "knowledge:claim:"+c.ID, "claim_target", payload(c), slices.Concat(c.Supporting, c.Contrary))
		for _, cr := range c.Contrary {
			if col.refBlocked(cr.ID, cr.ScopeRef) {
				continue
			}
			if cc, ok := byID[cr.ID]; ok {
				col.add(FacetKnowledge, "knowledge:contrary:"+cc.ID, "claim_contrary", payload(cc), cc.Supporting)
			}
		}
		for _, sr := range c.Supporting {
			if col.refBlocked(sr.ID, sr.ScopeRef) {
				continue
			}
			if sc, ok := byID[sr.ID]; ok {
				col.add(FacetKnowledge, "knowledge:support:"+sc.ID, "claim_support", payload(sc), sc.Supporting)
			}
		}
		return
	}
	sup := supersededClaimIDs(vis)
	for _, c := range vis {
		kind := "claim"
		if c.Currency == CurrencyCurrent && supersedesVisible(c) && !sup[c.ID] {
			kind = "claim_correction"
		}
		col.add(FacetKnowledge, "knowledge:claim:"+c.ID+"@"+c.Revision, kind, payload(c), slices.Concat(c.Supporting, c.Contrary))
	}
}

func scrubCapabilityFacet(col *itemCollector, aud Audience, f CapabilityFacet) (CapabilityFacet, map[string]bool, map[string]bool, map[string]bool) {
	cur := f.Clone()
	droppedCaps := make(map[string]bool)
	droppedCohorts := make(map[string]bool)
	droppedExtras := make(map[string]bool)
	blockedProfsByCap := make(map[string]map[string]bool)

	for _, e := range cur.Entries {
		for _, u := range e.UnkeyedAggregates {
			if (col.refBlocked(u.CohortID, "") || col.refBlocked(u.Key.EvaluationMethod, "")) && u.CohortID != "" {
				droppedCohorts[u.CohortID] = true
			}
		}
		if col.refBlocked(e.Capability, "") || slices.ContainsFunc(e.SourceIDs, col.sourceBlocked) {
			droppedCaps[e.Capability] = true
			for _, u := range e.UnkeyedAggregates {
				if u.CohortID != "" {
					droppedCohorts[u.CohortID] = true
				}
			}
			continue
		}
		knownProfs := make(map[string]bool, len(e.HistoricalProfiles)+1)
		if e.Reading.Profile != nil {
			knownProfs[competenceProfileID(*e.Reading.Profile)] = true
		}
		for _, p := range e.HistoricalProfiles {
			knownProfs[competenceProfileID(p)] = true
		}
		var blocked map[string]bool
		unmatched := false
		for profID, cids := range e.ProfileCohortIDs {
			hit := col.refBlocked(profID, "")
			for _, cid := range cids {
				if col.refBlocked(cid, "") {
					hit = true
					droppedCohorts[cid] = true
				}
			}
			if hit {
				if blocked == nil {
					blocked = make(map[string]bool)
				}
				blocked[profID] = true
				if !knownProfs[profID] {
					unmatched = true
				}
			}
		}
		if unmatched {
			droppedCaps[e.Capability] = true
			continue
		}
		if len(blocked) > 0 {
			blockedProfsByCap[e.Capability] = blocked
		}
	}

	keptEntries := make([]CapabilityEntry, 0, len(cur.Entries))
	for _, e := range cur.Entries {
		if droppedCaps[e.Capability] {
			continue
		}
		blockedProfs := blockedProfsByCap[e.Capability]

		droppedLimStrings := make(map[string]bool)
		keptLims := make([]LimitationEntry, 0, len(e.Limitations))
		for _, lim := range e.Limitations {
			if lim.Revoked || (lim.ScopeRef != "" && lim.ScopeRef != col.partKey) ||
				col.refBlocked(lim.ID, lim.ScopeRef) || col.refBlocked(lim.Capability, "") || droppedCaps[lim.Capability] {
				droppedLimStrings[lim.ID] = true
				droppedLimStrings[lim.Reason] = true
				if lim.ID != "" {
					droppedExtras[lim.ID] = true
				}
				continue
			}
			lp := lim.Clone()
			keptRefs := col.filterVisibleRefs(lp.EvidenceRefs)
			if len(lim.EvidenceRefs) > 0 && len(keptRefs) == 0 {
				droppedLimStrings[lim.ID] = true
				droppedLimStrings[lim.Reason] = true
				if lim.ID != "" {
					droppedExtras[lim.ID] = true
				}
				continue
			}
			lp.EvidenceRefs = nonNilSlice(keptRefs)
			keptLims = append(keptLims, lp)
		}
		e.Limitations = nonNilSlice(keptLims)

		droppedFallbackCaps := make(map[string]bool)
		survivingFallbackCaps := make(map[string]bool)
		keptFBs := make([]FallbackOption, 0, len(e.Fallbacks))
		for _, fb := range e.Fallbacks {
			if col.refBlocked(fb.ID, "") || col.refBlocked(fb.FallbackCapability, "") || droppedCaps[fb.FallbackCapability] ||
				slices.ContainsFunc(fb.RequiredComponents, func(rc string) bool { return col.refBlocked(rc, "") || droppedCaps[rc] || droppedCohorts[rc] }) {
				droppedFallbackCaps[fb.FallbackCapability] = true
				if fb.ID != "" {
					droppedExtras[fb.ID] = true
				}
				continue
			}
			survivingFallbackCaps[fb.FallbackCapability] = true
			keptFBs = append(keptFBs, fb)
		}
		for capName := range survivingFallbackCaps {
			delete(droppedFallbackCaps, capName)
		}
		e.Fallbacks = nonNilSlice(keptFBs)

		scrubProfile := func(p CompetenceProfile) (CompetenceProfile, bool) {
			profID := competenceProfileID(p)
			if blockedProfs[profID] || col.refBlocked(p.Key.EvaluationMethod, "") {
				return CompetenceProfile{}, false
			}
			cp := p.Clone()
			keptRefs := col.filterVisibleRefs(cp.EvidenceRefs)
			if len(p.EvidenceRefs) > 0 && len(keptRefs) == 0 {
				// Preserve already partition-scoped profiles whose receipt refs use
				// subject-level ScopeRef (per refVisibleToAudience) when unrevoked and
				// undenied, while still stripping non-partition refs from EvidenceRefs.
				hasSubjectBacking := slices.ContainsFunc(p.EvidenceRefs, func(r Ref) bool {
					return refVisibleToAudience(r.ScopeRef, aud) && !col.refBlocked(r.ID, "")
				})
				if !hasSubjectBacking {
					return CompetenceProfile{}, false
				}
			}
			cp.EvidenceRefs = nonNilSlice(keptRefs)
			cp.Limitations = nonNilSlice(slices.DeleteFunc(cp.Limitations, func(ls string) bool {
				return col.refBlocked(ls, "") || droppedLimStrings[ls]
			}))
			cp.Fallbacks = nonNilSlice(slices.DeleteFunc(cp.Fallbacks, func(fb string) bool {
				return col.refBlocked(fb, "") || droppedCaps[fb] || droppedFallbackCaps[fb]
			}))
			return cp, true
		}

		droppedProfIDs := make(map[string]bool, len(blockedProfs))
		for profID := range blockedProfs {
			droppedProfIDs[profID] = true
		}
		if e.Reading.Profile != nil {
			profID := competenceProfileID(*e.Reading.Profile)
			if sp, ok := scrubProfile(*e.Reading.Profile); ok {
				e.Reading.Profile = &sp
			} else {
				droppedProfIDs[profID] = true
				e.Reading.Profile = nil
				e.Reading.Competence = "unknown"
			}
		}
		keptProfs := make([]CompetenceProfile, 0, len(e.HistoricalProfiles))
		for _, p := range e.HistoricalProfiles {
			if sp, ok := scrubProfile(p); ok {
				keptProfs = append(keptProfs, sp)
			} else {
				droppedProfIDs[competenceProfileID(p)] = true
			}
		}
		e.HistoricalProfiles = nonNilSlice(keptProfs)
		for profID := range droppedProfIDs {
			delete(e.ProfileCohortIDs, profID)
			delete(e.ProfileExpirations, profID)
		}
		if len(e.UnkeyedAggregates) > 0 {
			e.UnkeyedAggregates = nonNilSlice(slices.DeleteFunc(e.UnkeyedAggregates, func(u UnkeyedAggregate) bool {
				if col.refBlocked(u.CohortID, "") || col.refBlocked(u.Key.EvaluationMethod, "") {
					if u.CohortID != "" {
						droppedCohorts[u.CohortID] = true
					}
					return true
				}
				return false
			}))
		}
		keptEntries = append(keptEntries, e)
	}
	cur.Entries = nonNilSlice(keptEntries)
	cur.Dependencies = nonNilSlice(slices.DeleteFunc(cur.Dependencies, func(d CapabilityDependency) bool {
		return col.refBlocked(d.DependentID, "") || droppedCaps[d.DependentID]
	}))
	return cur, droppedCaps, droppedCohorts, droppedExtras
}

func emitCapabilityItems(col *itemCollector, aud Audience, f *CapabilityFacet, binding ReadingBinding, overrideCtx *ApplicabilityContext, now time.Time) error {
	if f == nil {
		return nil
	}
	for _, c := range f.Coverage {
		col.addCov(c)
	}
	cur, droppedCaps, droppedCohorts, droppedExtras := scrubCapabilityFacet(col, aud, *f)
	col.markDroppedMap(droppedCaps)
	col.markDroppedMap(droppedCohorts)
	col.markDroppedMap(droppedExtras)
	if !cur.ConfigRef.Equal(binding.CurrentConfigRef) || overrideCtx != nil {
		nextCtx := cur.Context.Clone()
		if overrideCtx != nil {
			nextCtx = overrideCtx.Clone()
		} else {
			if nextCtx.ModelProfile == "" || nextCtx.ModelProfile == cur.ConfigRef.ID {
				nextCtx.ModelProfile = binding.CurrentConfigRef.ID
			}
			for capName, tgt := range nextCtx.PerCapability {
				if tgt.ModelProfile == cur.ConfigRef.ID {
					tgt.ModelProfile = binding.CurrentConfigRef.ID
					nextCtx.PerCapability[capName] = tgt
				}
			}
		}
		tr, err := TransitionCapabilities(aud, cur, binding.CurrentConfigRef, nextCtx, now)
		if err != nil {
			return err
		}
		cur = tr.UpdatedFacet
		filterIDs := func(in []string) []string {
			out := make([]string, 0, len(in))
			for _, id := range in {
				if !col.refBlocked(id, "") && !droppedCaps[id] && !droppedCohorts[id] {
					out = append(out, id)
				}
			}
			return out
		}
		compNow := make(map[string]string, len(tr.CompetenceNow))
		for k, v := range tr.CompetenceNow {
			if !col.refBlocked(k, "") && !droppedCaps[k] {
				compNow[k] = v
			}
		}
		col.add(FacetCapabilities, "cap:revalidation", "capability_revalidation", map[string]any{
			"stillApplicable": filterIDs(tr.StillApplicable), "requiresRevalidation": filterIDs(tr.RequiresRevalidation),
			"competenceNow": compNow, "permission": PermissionRecheckRequired,
		}, nil)
	}
	for _, cf := range cur.Conflicts {
		col.addConflict("cap:conflict:", FacetCapabilities, cf)
	}
	for _, e := range cur.Entries {
		rd := e.Reading.Clone()
		rd.Permission = PermissionRecheckRequired
		col.add(FacetCapabilities, "cap:entry:"+e.Capability, "capability", map[string]any{
			"capability": e.Capability, "reading": rd, "limitations": e.Limitations, "fallbacks": e.Fallbacks,
		}, nil)
	}
	return nil
}

func checkReceiptsViaPolicy(delivery, review *ReceiptRef, targetClaim string, aud Audience) error {
	if receiptCrossesAudience(delivery, aud) || receiptCrossesAudience(review, aud) {
		return NewNotVisibleError()
	}
	dec, err := readingpolicy.TryEvaluateReceiptPair(readingpolicy.ReceiptCheckInput{
		HasDelivery: delivery != nil, DeliveryKindOk: delivery != nil && delivery.Kind == "delivery",
		DeliveryMatchesTarget: delivery != nil && targetClaim != "" && delivery.For == targetClaim,
		DeliveryScopeOk:       delivery != nil && scopeMatchesAudience(delivery.Task, delivery.Purpose, aud),
		HasReview:             review != nil, ReviewKindOk: review != nil && review.Kind == "review",
		ReviewMatchesTarget: review != nil && targetClaim != "" && review.For == targetClaim,
		ReviewScopeOk:       review != nil && scopeMatchesAudience(review.Task, review.Purpose, aud),
		SameRef:             delivery != nil && review != nil && delivery.Ref == review.Ref,
	})
	if err != nil {
		return NewError(DiagIncompatible, fmt.Sprintf("receipt policy error: %v", err), ErrInvalid)
	}
	if !dec.Valid {
		if dec.CollapseNotVisible {
			return NewNotVisibleError()
		}
		return NewError(DiagnosticCode(dec.Diagnostic), dec.Reason, ErrConflict)
	}
	return nil
}

func stricterLimits(a, b Limits) (Limits, error) {
	if err := firstErr(a.Validate(), b.Validate()); err != nil {
		return Limits{}, err
	}
	minPos := func(x, y int) int {
		if x == 0 {
			return y
		}
		if y == 0 {
			return x
		}
		return min(x, y)
	}
	out := Limits{
		MaxItems: min(a.MaxItems, b.MaxItems), MaxBytes: min(a.MaxBytes, b.MaxBytes),
		MaxSourceBytes: minPos(a.MaxSourceBytes, b.MaxSourceBytes), MaxDepth: minPos(a.MaxDepth, b.MaxDepth),
		MaxReferences: minPos(a.MaxReferences, b.MaxReferences), MaxTokens: minPos(a.MaxTokens, b.MaxTokens),
		PassTimeout: min(a.PassTimeout, b.PassTimeout), StaleRetries: min(a.StaleRetries, b.StaleRetries),
	}
	if out.MaxBytes > MaxReadingBytes {
		return Limits{}, NewError(DiagBudgetExceeded, "limits.maxBytes exceeds MaxReadingBytes", ErrInvalid)
	}
	return out, nil
}

func isRetryableDrift(err error) bool {
	var se *SuiError
	return errors.As(err, &se) && se.Code == DiagPinChanged && !errors.Is(err, ErrRevoked) && !errors.Is(err, ErrOutcomeUncertain)
}

func countReadingRefs(items []ReadingItem) int {
	n := 0
	for _, it := range items {
		n += len(it.EvidenceRefs)
	}
	return n
}

func dedupSortedCoverage(in []SourceCoverage) []SourceCoverage {
	if len(in) == 0 {
		return []SourceCoverage{}
	}
	seen := make(map[string]SourceCoverage, len(in))
	for _, c := range in {
		k := string(c.Facet) + "\x00" + c.SourceID + "\x00" + string(c.Status)
		if _, ok := seen[k]; !ok {
			seen[k] = c
		}
	}
	out := make([]SourceCoverage, 0, len(seen))
	for _, c := range seen {
		out = append(out, c)
	}
	slices.SortFunc(out, func(a, b SourceCoverage) int {
		return cmp.Or(strings.Compare(string(a.Facet), string(b.Facet)), strings.Compare(a.SourceID, b.SourceID), strings.Compare(string(a.Status), string(b.Status)))
	})
	return out
}

func cloneReadingChunk(ch ReadingChunk) ReadingChunk {
	if ch.Binding != nil {
		b := *ch.Binding
		ch.Binding = &b
	}
	ch.Required = cloneSlice(ch.Required)
	ch.Optional = cloneSlice(ch.Optional)
	ch.Unavailable = slices.Clone(ch.Unavailable)
	return ch
}

func isTaskNativeLinkRole(role string) bool {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case "nectere_task", "nectere-task", "task":
		return true
	default:
		return false
	}
}

func safeReadingKey(raw string) string {
	if validateID("readingItem.key", raw) == nil {
		return raw
	}
	prefix := "item"
	if p, _, ok := strings.Cut(raw, ":"); ok && validateID("k", p) == nil && len(p) <= 32 {
		prefix = p
	}
	return prefix + ":" + DigestBytes([]byte(raw)).Hex()[:24]
}
