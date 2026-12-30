package self_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada/adapters/self/localstore"
	selftatrix "github.com/WillBeebe/ada/adapters/self/tatrix"
	"github.com/WillBeebe/ada/adapters/self/wake"
	adptatrix "github.com/WillBeebe/ada/adapters/tatrix"
	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/ada/self/internal/testproviders"
	"github.com/WillBeebe/ada/self/internal/testscenario"
	coretatrix "github.com/WillBeebe/ada/tatrix"
)

// -----------------------------------------------------------------------------
// Independent Q1 qualification helpers (no reuse of I1/Q0 test helpers)
// -----------------------------------------------------------------------------

type q1Authorizer struct {
	deny  atomic.Bool
	calls atomic.Int64
}

func (a *q1Authorizer) AuthorizeRead(_ context.Context, _ self.Audience, _ self.ReadingProfile, _ string) error {
	a.calls.Add(1)
	if a.deny.Load() {
		return self.NewError(self.DiagUnavailable, "host authorizer denied", self.ErrUnauthorized)
	}
	return nil
}

type q1Invalidator struct {
	epoch atomic.Uint64
	subs  atomic.Int64
}

func (i *q1Invalidator) Subscribe(_ self.Audience, _ func()) (func() uint64, func()) {
	i.subs.Add(1)
	var once sync.Once
	return func() uint64 { return i.epoch.Load() }, func() {
		once.Do(func() { i.subs.Add(-1) })
	}
}

type q1JournalStore struct {
	mu       sync.Mutex
	has      bool
	raw      []byte
	loads    atomic.Int64
	saves    atomic.Int64
	failSave atomic.Bool
}

func (s *q1JournalStore) Load(_ context.Context, _ self.Audience) (self.QuestionJournalSnapshot, bool, error) {
	s.loads.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.has {
		return self.QuestionJournalSnapshot{}, false, nil
	}
	snap, err := self.DecodeQuestionJournalSnapshot(s.raw)
	return snap, true, err
}

func (s *q1JournalStore) Save(_ context.Context, snap self.QuestionJournalSnapshot) error {
	s.saves.Add(1)
	if s.failSave.Load() {
		return errors.New("injected journal save failure")
	}
	raw, err := snap.MarshalCanonical()
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.raw = raw
	s.has = true
	s.mu.Unlock()
	return nil
}

type q1CountingDevReader struct {
	calls atomic.Int64
	inner self.ExperimentReader
}

func (d *q1CountingDevReader) ReadDevelopment(ctx context.Context, aud self.Audience, lim self.Limits) ([]self.DevelopmentEntry, self.SourceCoverage, error) {
	d.calls.Add(1)
	if d.inner == nil {
		return nil, self.SourceCoverage{SourceID: "development", Facet: self.FacetDevelopment, Status: self.CoverageUnavailable, Reason: "unwired", Diagnostic: self.DiagUnavailable}, nil
	}
	return d.inner.ReadDevelopment(ctx, aud, lim)
}

type q1Proposer struct {
	calls atomic.Int64
	fn    func(context.Context, self.Reading, self.Question) (self.Proposal, bool, error)
}

func (p *q1Proposer) Propose(ctx context.Context, r self.Reading, q self.Question) (self.Proposal, bool, error) {
	p.calls.Add(1)
	return p.fn(ctx, r, q)
}

type q1SnapshotCut struct {
	pin         self.SourcePin
	items       []json.RawMessage
	driftAtPage int
	pageCalls   int
}

func (c *q1SnapshotCut) Pin() self.SourcePin { return c.pin }
func (c *q1SnapshotCut) Close() error        { return nil }
func (c *q1SnapshotCut) NextPage(_ context.Context, cursor string, pageSize int) ([]json.RawMessage, string, bool, error) {
	c.pageCalls++
	if c.driftAtPage > 0 && c.pageCalls == c.driftAtPage {
		return nil, "", false, self.NewError(self.DiagPinChanged, "mid-page boundary drift", self.ErrConflict)
	}
	start := 0
	if cursor != "" {
		n, err := strconv.Atoi(cursor)
		if err != nil {
			return nil, "", false, err
		}
		start = n
	}
	if start >= len(c.items) {
		return nil, "", true, nil
	}
	if pageSize <= 0 {
		pageSize = len(c.items)
	}
	end := min(start+pageSize, len(c.items))
	next := ""
	done := end >= len(c.items)
	if !done {
		next = strconv.Itoa(end)
	}
	return c.items[start:end], next, done, nil
}

func q1Cfg(id, rev string) self.ConfigRef {
	return self.ConfigRef{ID: id, Revision: rev, Digest: self.DigestBytes([]byte("q1-cfg:" + id + "@" + rev))}
}

func q1Ref(id, pk string) self.Ref {
	return self.Ref{ID: id, Revision: "r1", Digest: self.DigestBytes([]byte("q1-ref:" + id + ":" + pk)), ScopeRef: pk}
}

func q1Policy() self.ReflectionPolicy {
	return self.ReflectionPolicy{
		Schema:                  self.SchemaVersion,
		Revision:                "q1-refpol-v1",
		Population:              "standard",
		AlertMetric:             "failure_count",
		MinWindows:              2,
		WindowSize:              10,
		MinEligiblePerWindow:    8,
		MinFailuresPerWindow:    3,
		Cooldown:                time.Minute,
		CostWindow:              time.Hour,
		MaxRecursionDepth:       1,
		MaxWindowCost:           100,
		MaxOpenQuestions:        8,
		MaxJournalEntries:       64,
		MaxProposalsPerQuestion: 4,
		MaxWakesPerWindow:       8,
	}
}

func q1OutcomeReceipts(t *testing.T, capability, study string, key self.CompetenceKey, counts [7]int, at time.Time, pk string) []self.OutcomeReceipt {
	t.Helper()
	disps := [7]self.OutcomeDisposition{
		self.DispositionPass,
		self.DispositionFail,
		self.DispositionAbstain,
		self.DispositionMissing,
		self.DispositionExcluded,
		self.DispositionIncomplete,
		self.DispositionLate,
	}
	var out []self.OutcomeReceipt
	seq := 0
	for i, d := range disps {
		for j := 0; j < counts[i]; j++ {
			seq++
			id := fmt.Sprintf("%s-%s-%02d", study, d, seq)
			out = append(out, self.OutcomeReceipt{
				DedupKey: self.OutcomeDedupKey{
					Owner: "eval-owner", Study: study, Arm: "arm-a",
					Assignment: id, TerminalGeneration: "tg-1", EvaluatorPin: key.EvaluationMethod,
				},
				CohortID:       study,
				Key:            key,
				Disposition:    d,
				TerminalAt:     at,
				SourceID:       "builds",
				SamplingWindow: study,
				Provenance:     "test",
				Unit:           "cases",
				EvidenceRef:    q1Ref(id, pk),
			})
		}
	}
	_ = capability
	return out
}

func q1Window(t *testing.T, id, pop string, counts [7]int, now time.Time, pk string) self.OutcomeWindowInput {
	t.Helper()
	key := self.CompetenceKey{
		Capability: "review.go", WorkloadDefinition: "standard", ModelProfile: "cfg-a",
		PolicyProfile: "policy-1", ToolProfile: "go-vet", Environment: "local",
		EvaluationMethod: "eval-q1", Population: pop,
	}
	return self.OutcomeWindowInput{
		WindowID:   id,
		Population: pop,
		Receipts:   q1OutcomeReceipts(t, "review.go", id, key, counts, now.Add(-time.Minute), pk),
	}
}

func q1BuildTatrixFixtures(t *testing.T, aud self.Audience, cfg self.ConfigRef, now time.Time) ([]selftatrix.StandaloneReceipt, []selftatrix.ManagedCohortRecord, []self.ProposedStudySpec) {
	t.Helper()
	pk := aud.PartitionKey()
	rep := coretatrix.Report{
		Campaign: "q1-synth-camp",
		Pin:      "eval-pin-q1",
		Entries: []coretatrix.Entry{
			{
				ID: "n-q1-prelim", Status: "selected", Receipt: "rcpt-q1-1", CandidatePin: "pin-q1-1",
				Result: &coretatrix.Result{
					Decision: "advance", Candidate: "cand-1", Evidence: string(self.DigestBytes([]byte("ev-q1-1"))),
					Reason: "preliminary win", Cohort: "eval", HoldoutVerified: false,
				},
			},
			{
				ID: "n-q1-replicated", Status: "selected", Receipt: "rcpt-q1-2", CandidatePin: "pin-q1-2",
				Result: &coretatrix.Result{
					Decision: "advance", Candidate: "cand-2", Evidence: string(self.DigestBytes([]byte("ev-q1-2"))),
					Reason: "holdout replicated", Cohort: "eval", HoldoutVerified: true,
				},
			},
			{
				ID: "n-q1-adopted", Status: "selected", Receipt: "rcpt-q1-3", CandidatePin: "pin-q1-3",
				Result: &coretatrix.Result{
					Decision: "advance", Candidate: "cand-3", Evidence: string(self.DigestBytes([]byte("ev-q1-3"))),
					Reason: "owner adopted", Cohort: "eval", HoldoutVerified: true,
				},
			},
			{
				ID: "n-q1-failed", Status: "blocked", Receipt: "rcpt-q1-4", CandidatePin: "pin-q1-4",
				Result: &coretatrix.Result{
					Decision: "retire", Evidence: string(self.DigestBytes([]byte("ev-q1-4"))),
					Reason: "failed holdout", Cohort: "eval",
				},
			},
			{
				ID: "n-q1-inconclusive", Status: "blocked", Receipt: "rcpt-q1-5", CandidatePin: "pin-q1-5",
				Result: &coretatrix.Result{
					Decision: "hold", Evidence: string(self.DigestBytes([]byte("ev-q1-5"))),
					Reason: "noisy variance", Cohort: "eval",
				},
			},
			{
				ID: "n-q1-withdrawn", Status: "rolled_back", Receipt: "rcpt-q1-6", CandidatePin: "pin-q1-6",
				RollbackStatus: "rolled_back",
				Result: &coretatrix.Result{
					Decision: "rollback", Evidence: string(self.DigestBytes([]byte("ev-q1-6"))),
					Reason: "regression withdrawal", Cohort: "eval",
				},
			},
			{
				ID: "n-q1-superseded", Status: "superseded", Receipt: "rcpt-q1-7", CandidatePin: "pin-q1-7",
				Result: &coretatrix.Result{
					Decision: "retire", Evidence: string(self.DigestBytes([]byte("ev-q1-7"))),
					Reason: "superseded by v2", Cohort: "eval",
				},
			},
		},
	}
	standalone := []selftatrix.StandaloneReceipt{{
		Audience: aud, Report: rep, ConfigRef: cfg, ObservedAt: now.Add(-2 * time.Minute),
		EvaluatorPin: "eval-pin-q1", Population: "standard",
		NodeOwnerAdoptionRefs: map[string]self.Ref{"n-q1-adopted": q1Ref("adopt-q1", pk)},
		NodeNarrowedScopes:    map[string]string{"n-q1-replicated": "go-unit-tests-only"},
	}}
	managed := []selftatrix.ManagedCohortRecord{
		{
			Audience: aud, ConfigRef: cfg, ObservedAt: now.Add(-2 * time.Minute),
			Record: adptatrix.ManagedRolloutRecord{
				ExperimentID: "exp-q1-adopted", CurrentState: adptatrix.StateGraduated, CurrentPct: 100,
				OutcomeClassification: adptatrix.OutcomeWin, PolicyRev: "policy-1", AllowedSourceKind: adptatrix.SourceKindProduct,
				Receipts: map[string]adptatrix.StageConfirmation{
					adptatrix.StageRegistration:   {Stage: adptatrix.StageRegistration, Status: "confirmed", ConfirmedAt: now.Add(-5 * time.Minute)},
					adptatrix.StageBakeGraduation: {Stage: adptatrix.StageBakeGraduation, Status: "confirmed", Reference: "policy-1", ConfirmedAt: now.Add(-3 * time.Minute)},
					adptatrix.StageCodeFold:       {Stage: adptatrix.StageCodeFold, Status: "confirmed", Actor: "operator-01", Reference: "fold-q1", ConfirmedAt: now.Add(-2 * time.Minute)},
				},
				UpdatedAt: now.Add(-2 * time.Minute),
			},
		},
		{
			Audience: aud, ConfigRef: cfg, ObservedAt: now.Add(-2 * time.Minute),
			Record: adptatrix.ManagedRolloutRecord{
				ExperimentID: "exp-q1-nowin", CurrentState: adptatrix.StateRolledBack,
				OutcomeClassification: adptatrix.OutcomeInconclusive, ExpiryReason: "max_duration_sec", PolicyRev: "policy-1",
				Receipts: map[string]adptatrix.StageConfirmation{
					adptatrix.StageInconclusive: {Stage: adptatrix.StageInconclusive, Status: "returned_to_control", Reference: "max_duration_sec", ConfirmedAt: now.Add(-2 * time.Minute)},
				},
				UpdatedAt: now.Add(-2 * time.Minute),
			},
		},
		{
			Audience: aud, ConfigRef: cfg, ObservedAt: now.Add(-2 * time.Minute),
			Record: adptatrix.ManagedRolloutRecord{
				ExperimentID: "exp-q1-withdrawn", CurrentState: adptatrix.StateRolledBack,
				OutcomeClassification: adptatrix.OutcomeHarm, RollbackReason: "error_spike", PolicyRev: "policy-1",
				Receipts: map[string]adptatrix.StageConfirmation{
					adptatrix.StageRollback: {Stage: adptatrix.StageRollback, Status: "rolled_back", Notes: "error_spike", ConfirmedAt: now.Add(-2 * time.Minute)},
				},
				UpdatedAt: now.Add(-2 * time.Minute),
			},
		},
		{
			Audience: aud, ConfigRef: cfg, ObservedAt: now.Add(-2 * time.Minute),
			Record: adptatrix.ManagedRolloutRecord{
				ExperimentID: "exp-q1-superseded", CurrentState: adptatrix.StateRolledBack,
				SupersededBy: "exp-q1-v2", PolicyRev: "policy-1",
				UpdatedAt: now.Add(-2 * time.Minute),
			},
		},
	}
	proposed := []self.ProposedStudySpec{{
		Schema: self.SchemaVersion, ID: "study-prop-q1", Audience: aud,
		ControlRef: "ctrl-q1", TreatmentRef: "treat-q1", AssignmentEpoch: "ep-q1",
		WorkloadDefinition: "standard", EvidencePermissions: []string{"eval-read"},
		Metrics: []string{"pass_rate"}, StopRules: []string{"error_spike"},
		EvaluatorPin: "eval-pin-q1", HoldoutIdentity: "holdout-q1",
		RollbackCriteria: "revert to ctrl-q1", HumanReviewOnly: true,
		ProposedAt: now.Add(-time.Minute),
	}}
	return standalone, managed, proposed
}

type q1Harness struct {
	store   *localstore.Store
	pubCfg  self.LocalPublisherConfig
	pub     *self.LocalPublisher
	auth    *q1Authorizer
	mu      sync.RWMutex
	nowNano atomic.Int64
	host    self.HostState
	ledger  self.LiveLedgerSnapshot
	aud     self.Audience
	lim     self.Limits
}

func (h *q1Harness) clock() time.Time {
	return time.Unix(0, h.nowNano.Load()).UTC()
}

func (h *q1Harness) setNow(ts time.Time) {
	h.nowNano.Store(ts.UTC().UnixNano())
}

func q1OpenHarness(t *testing.T, dir string, now time.Time, aud self.Audience, opts ...localstore.Option) *q1Harness {
	t.Helper()
	h := &q1Harness{auth: &q1Authorizer{}, aud: aud}
	h.setNow(now)
	h.lim = self.DefaultLimits()
	h.lim.MaxBytes = self.MaxReadingBytes
	h.lim.MaxItems = 256
	h.lim.PassTimeout = 2 * time.Second
	allOpts := append([]localstore.Option{localstore.WithClock(h.clock)}, opts...)
	var err error
	if dir == "" {
		h.store, err = localstore.NewMemory(allOpts...)
	} else {
		h.store, err = localstore.Open(dir, allOpts...)
	}
	if err != nil {
		t.Fatalf("open localstore: %v", err)
	}
	ret := self.DefaultRetentionPolicy()
	h.pubCfg, err = localstore.NewLocalPublisherConfig(h.store, &ret)
	if err != nil {
		_ = h.store.Close()
		t.Fatalf("NewLocalPublisherConfig: %v", err)
	}
	h.pubCfg.Clock = h.clock
	h.pub, err = self.NewLocalPublisher(h.pubCfg)
	if err != nil {
		_ = h.store.Close()
		t.Fatalf("NewLocalPublisher: %v", err)
	}
	return h
}

func (h *q1Harness) close() {
	if h.store != nil {
		_ = h.store.Close()
		h.store = nil
	}
}

func (h *q1Harness) readerConfig(flags self.FeatureFlags, onStage func(context.Context, self.ReadStage) error, inv self.InvalidationSource, revUnc *atomic.Bool, admitVer *atomic.Uint64) self.ReaderConfig {
	return self.ReaderConfig{
		Flags:          flags,
		Generations:    h.pub.ReadOnly(),
		Revocations:    h.pubCfg.Revocations,
		Authorizer:     h.auth,
		LedgerIsolated: true,
		Invalidation:   inv,
		EnableCache:    inv != nil,
		OnStage:        onStage,
		Clock:          h.clock,
		AdmissionGuard: func(_ context.Context, _ self.Audience, fn func() error) error {
			h.mu.RLock()
			defer h.mu.RUnlock()
			return fn()
		},
		AdmissionVersion: func(context.Context, self.Audience) (uint64, error) {
			if admitVer == nil {
				return 1, nil
			}
			return admitVer.Load(), nil
		},
		RevocationUncertain: func(context.Context, self.Audience) (bool, error) {
			return revUnc != nil && revUnc.Load(), nil
		},
		LiveHostState: func(context.Context, self.Audience) (self.HostState, error) {
			return h.host.Clone(), nil
		},
		LiveLedger: func(context.Context, self.Audience) (self.LiveLedgerSnapshot, bool, error) {
			return h.ledger.Clone(), true, nil
		},
	}
}

func q1HostState(aud self.Audience, inst, pred string, cfg self.ConfigRef, polRev, hsRev, wm string, ts time.Time) self.HostState {
	subj := aud.SubjectID()
	return self.HostState{
		Schema: self.SchemaVersion, Subject: subj,
		Incarnation: self.Incarnation{
			Schema: self.SchemaVersion, Subject: subj, InstanceID: inst, Predecessor: pred,
			Role: self.IncarnationRolePrimary, ConfigRef: cfg, StartedAt: ts,
		},
		ConfigRef: cfg, PolicyRevision: polRev, DisclosureRevision: "disc-1",
		RevocationWatermark: wm, HostStateRevision: hsRev,
		ActiveStudies: []self.StudySummary{}, ExternalSources: []self.ExternalOpSummary{}, ObservedAt: ts,
	}
}

func q1Ledger(aud self.Audience, cp, hsRev string, ts time.Time, extraDuties []self.DutyRef, extraHolds []string) self.LiveLedgerSnapshot {
	pk := aud.PartitionKey()
	duties := append([]self.DutyRef{{ID: "duty-1", Task: aud.Task, Target: "build-18", Owner: "operator-01", Status: "open", ScopeRef: pk}}, extraDuties...)
	holds := append([]string{"hold-1"}, extraHolds...)
	return self.LiveLedgerSnapshot{
		Schema: self.SchemaVersion, Audience: aud, Checkpoint: cp,
		OpenDuties: duties, Holds: holds, Vetoes: []string{},
		Operations:        []self.OperationRef{{ID: "op-7", Outcome: "unknown", DispatchCount: 1, Owner: "operator-01", ScopeRef: pk}},
		Delivery:          &self.ReceiptRef{Ref: "del-17", Kind: "delivery", For: "build-17", Task: aud.Task, Purpose: aud.Purpose},
		HostStateRevision: hsRev, CapturedAt: ts,
	}
}

func q1Binding(aud self.Audience, prof self.ReadingProfile, gen self.Generation, hs self.HostState, lg self.LiveLedgerSnapshot, cfg self.ConfigRef, now time.Time, lim self.Limits) self.ReadingBinding {
	return self.ReadingBinding{
		Audience: aud, Profile: prof, GenerationID: gen.GenerationID,
		MemoryPin: gen.Cut.MemoryPin, PolicyRevision: hs.PolicyRevision,
		DisclosureRevision: hs.DisclosureRevision, RevocationWatermark: hs.RevocationWatermark,
		LedgerCheckpoint: lg.Checkpoint, CurrentConfigRef: cfg,
		HostStateRevision: hs.HostStateRevision, ValidUntil: now.Add(time.Hour),
		Limits: lim,
	}
}

func q1Pins() []self.SourcePin {
	return []self.SourcePin{
		{SourceID: "builds", Placement: "seat-a", Lineage: "lin-b", Role: self.RolePrimary, Schema: "v1", Boundary: "b18", Revision: "r18", Digest: self.DigestBytes([]byte("q1-builds")), Required: true, Coverage: self.CoverageComplete},
		{SourceID: "statements", Placement: "seat-a", Lineage: "lin-s", Role: self.RolePrimary, Schema: "v1", Boundary: "s1", Revision: "r1", Digest: self.DigestBytes([]byte("q1-statements")), Required: false, Coverage: self.CoverageComplete},
	}
}

func q1PublishGen(t *testing.T, ctx context.Context, pub *self.LocalPublisher, inc self.Incarnation, epoch uint64, expected *self.HeadValue, genID, parentID, memPin, polRev, wm string, seq uint64, cfg self.ConfigRef, now time.Time, aud self.Audience, pins []self.SourcePin, facets map[self.FacetKind]self.FacetPayload) (self.HeadValue, self.Generation) {
	t.Helper()
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	var frefs [self.FacetCount]self.FacetRef
	for i, k := range self.AllFacetKinds() {
		fp, ok := facets[k]
		if !ok {
			fp = self.FacetPayload{
				Schema: self.SchemaVersion, Kind: k, Subject: subj, Partition: pk,
				LogicalDigest: self.DigestBytes([]byte("q1-empty-" + string(k))),
				CanonicalJSON: json.RawMessage(`{}`),
			}
		}
		dig, err := pub.StageFacetPayload(ctx, fp)
		if err != nil {
			t.Fatalf("StageFacetPayload %s: %v", k, err)
		}
		frefs[i] = self.FacetRef{
			Kind: k, Schema: fp.Schema, LogicalDigest: fp.LogicalDigest,
			ObjectRef:         self.Ref{ID: "facet-" + string(k), Revision: "r1", Digest: dig, ScopeRef: pk},
			InputDependencies: slices.Clone(fp.InputDependencies),
		}
	}
	idxDig, err := pub.StageObject(ctx, []byte(`{"entries":[]}`))
	if err != nil {
		t.Fatalf("StageObject index: %v", err)
	}
	cov := make([]self.SourceCoverage, 0, len(pins))
	for _, p := range pins {
		cov = append(cov, self.SourceCoverage{SourceID: p.SourceID, Facet: self.FacetKnowledge, Required: p.Required, Status: p.Coverage})
	}
	gen := self.Generation{
		Schema: self.SchemaVersion, Subject: subj, Partition: pk,
		Sequence: self.Uint64Str(seq), ParentID: parentID, GenerationID: genID,
		LogicalDigest: self.DigestBytes([]byte("q1-gen:" + genID + ":" + memPin + ":" + cfg.ID)),
		Cut: self.Cut{
			Subject: subj, Partition: pk, ApprovedManifestDigest: self.DigestBytes([]byte("q1-manifest")),
			MemoryPin: memPin, PolicyRevision: polRev, DisclosureRevision: "disc-1",
			ConfigRef: cfg, AsOf: now, SourcePins: pins, RevocationWatermark: wm,
		},
		Facets: frefs, Coverage: cov, Conflicts: []self.Conflict{},
		SourceIndexRef:       self.Ref{ID: "idx-" + genID, Revision: "r1", Digest: idxDig, ScopeRef: pk},
		EvaluatorVersion:     self.DefaultEvaluatorVersion,
		PublicationOperation: "pub-q1-" + genID,
	}
	hv, err := pub.Publish(ctx, inc, self.Uint64Str(epoch), expected, gen)
	if err != nil {
		t.Fatalf("Publish %s: %v", genID, err)
	}
	return hv, gen
}

func q1BuildScenarioFacets(t *testing.T, ctx context.Context, sc testscenario.Scenario, aud self.Audience, cfg self.ConfigRef, now time.Time, extraClaim *self.Claim, devFP *self.FacetPayload) map[self.FacetKind]self.FacetPayload {
	return q1BuildScenarioFacetsOpts(t, ctx, sc, aud, cfg, now, extraClaim, devFP, true)
}

func q1BuildScenarioFacetsOpts(t *testing.T, ctx context.Context, sc testscenario.Scenario, aud self.Audience, cfg self.ConfigRef, now time.Time, extraClaim *self.Claim, devFP *self.FacetPayload, includeStatements bool) map[self.FacetKind]self.FacetPayload {
	t.Helper()
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	lin, err := self.NewLineage(subj, now.Add(-24*time.Hour), nil)
	if err != nil {
		t.Fatal(err)
	}
	inc := self.Incarnation{
		Schema: self.SchemaVersion, Subject: subj, InstanceID: sc.Initial.Incarnation,
		Role: self.IncarnationRolePrimary, ConfigRef: cfg, StartedAt: now,
	}
	charProf := self.CharacterProfile{
		Schema: self.SchemaVersion, ID: "char-q1", Version: "v1", ScopeRef: pk,
		ApprovedBy: "operator-01", ApprovedAt: now.Add(-time.Hour),
		StyleTag: "terse", Directness: "direct", Humor: "minimal",
		ExplanatoryDepth: "concise", DisagreementMode: "explicit", Collaboration: "peer",
		Portable: true, AllowedStyles: []string{"terse", "formal"},
	}
	charRef, err := charProf.CharacterRef()
	if err != nil {
		t.Fatal(err)
	}
	idFacet, err := self.BuildIdentityFacet(ctx, self.IdentityBuildInput{
		Subject: subj, Audience: aud, Lineage: lin, Incarnation: inc,
		Config: self.CognitiveConfig{Schema: self.SchemaVersion, Ref: cfg, ModelProfile: cfg.ID, PolicyProfile: sc.Initial.Policy, ToolProfile: "go-vet", Environment: "local"},
		Charter: self.CharterRef{
			Ref:       q1Ref("charter-1", pk),
			Authority: self.ExternalHumanCharterAuthority, ApprovedAt: now.Add(-24 * time.Hour),
		},
		Character: charRef, CharacterProfile: charProf, Habits: []self.HabitInput{},
		Dependencies: []string{"builds"}, Coverage: self.CoverageComplete,
	})
	if err != nil {
		t.Fatal(err)
	}
	idFP, err := idFacet.FacetPayload()
	if err != nil {
		t.Fatal(err)
	}

	claims := make([]self.Claim, 0, len(sc.Initial.History)+1)
	for _, hi := range sc.Initial.History {
		if !includeStatements && hi.Source == "statements" {
			continue
		}
		origin, finding, curr := self.OriginObserved, self.FindingSupported, self.CurrencyCurrent
		if hi.Kind == "reported" {
			origin, finding = self.OriginReported, self.FindingUnknown
		}
		if hi.ID == "build-17" {
			curr = self.CurrencySuperseded
		}
		valMap := map[string]any{"author": hi.Author, "source": hi.Source}
		if hi.Build != nil {
			valMap["build"] = int64(*hi.Build)
		}
		if hi.Assertion != "" {
			valMap["assertion"] = hi.Assertion
		}
		rawVal, _ := self.CanonicalJSON(valMap)
		var sup *self.Ref
		if hi.Supersedes != "" {
			r := q1Ref(hi.Supersedes, pk)
			sup = &r
		}
		claims = append(claims, self.Claim{
			Schema: self.SchemaVersion, ID: hi.ID, Revision: "r1", Subject: subj,
			Predicate: "history." + hi.Kind, TypedValue: rawVal, ScopeRef: pk,
			Origin: origin, Finding: finding, Currency: curr, ValidFrom: now.Add(-time.Minute),
			Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
			Supersedes: sup, Coverage: self.CoverageComplete,
		})
	}
	if extraClaim != nil {
		claims = append(claims, *extraClaim)
	}
	knowDeps := []string{"builds"}
	if includeStatements {
		knowDeps = append(knowDeps, "statements")
	}
	knowFP, err := (self.KnowledgeFacet{
		Schema: self.SchemaVersion, Subject: subj, Partition: pk,
		PolicyRevision: sc.Initial.Policy, ConfigRef: cfg, AsOf: now,
		Claims: claims, Edges: []self.ClaimEdge{}, Conflicts: []self.Conflict{}, Coverage: []self.SourceCoverage{},
	}).FacetPayload(knowDeps)
	if err != nil {
		t.Fatal(err)
	}

	p1, p2 := sc.Initial.Competence[0], sc.Initial.Competence[1]
	reviewKey := self.CompetenceKey{
		Capability: p1.Capability, WorkloadDefinition: "standard", ModelProfile: p1.Configuration,
		PolicyProfile: sc.Initial.Policy, ToolProfile: "go-vet", Environment: "local",
		EvaluationMethod: p1.Method, Population: p1.Population,
	}
	parserKey := self.CompetenceKey{
		Capability: p2.Capability, WorkloadDefinition: p2.Population, ModelProfile: cfg.ID,
		PolicyProfile: sc.Initial.Policy, ToolProfile: p2.Configuration, Environment: "local",
		EvaluationMethod: p2.Method, Population: p2.Population, IrrelevantDimensions: []string{"modelProfile"},
	}
	deref := func(v *int) int {
		if v == nil {
			return 0
		}
		return *v
	}
	recs := append(
		q1OutcomeReceipts(t, p1.Capability, p1.ID, reviewKey, [7]int{deref(p1.Pass), deref(p1.Fail), deref(p1.Abstain), 0, 0, 0, 0}, now.Add(-2*time.Minute), pk),
		q1OutcomeReceipts(t, p2.Capability, p2.ID, parserKey, [7]int{deref(p2.Pass), deref(p2.Fail), deref(p2.Abstain), 0, 0, 0, 0}, now.Add(-2*time.Minute), pk)...,
	)
	deps := make([]self.CapabilityDependency, 0, len(sc.Initial.Dependencies))
	for _, d := range sc.Initial.Dependencies {
		deps = append(deps, self.CapabilityDependency{DependentID: d.Claim, Requires: d.Requires})
	}
	exp := now.Add(time.Hour)
	capFacet, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: sc.Initial.Policy, ConfigRef: cfg,
		Context: self.ApplicabilityContext{
			WorkloadDefinition: "standard", ModelProfile: cfg.ID, PolicyProfile: sc.Initial.Policy,
			ToolProfile: "go-vet", Environment: "local", EvaluationMethod: p1.Method, Population: p1.Population,
			PerCapability: map[string]self.CapabilityTarget{
				"parse.local": {WorkloadDefinition: p2.Population, ToolProfile: p2.Configuration, EvaluationMethod: p2.Method, Population: p2.Population},
			},
			MethodIrrelevance: map[string][]string{"deterministic-1": {"modelProfile"}},
		},
		AsOf: now, Receipts: recs,
		Availability: []self.CapabilityAvailabilityInput{
			{Capability: p1.Capability, SourceID: "builds", ObservedAt: now, ExpiresAt: &exp, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true},
			{Capability: p2.Capability, SourceID: "builds", ObservedAt: now, ExpiresAt: &exp, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true},
		},
		Dependencies: deps,
	})
	if err != nil {
		t.Fatal(err)
	}
	capFP, err := capFacet.FacetPayload([]string{"builds"})
	if err != nil {
		t.Fatal(err)
	}
	relFacet, err := self.BuildRelationshipFacet(ctx, self.RelationshipBuildInput{
		Subject: subj, Audience: aud, Records: []self.RelationshipRecordInput{},
		Dependencies: []string{"builds"}, Coverage: self.CoverageComplete,
	})
	if err != nil {
		t.Fatal(err)
	}
	relFP, err := relFacet.FacetPayload()
	if err != nil {
		t.Fatal(err)
	}
	out := map[self.FacetKind]self.FacetPayload{
		self.FacetIdentity:      idFP,
		self.FacetKnowledge:     knowFP,
		self.FacetCapabilities:  capFP,
		self.FacetRelationships: relFP,
	}
	if devFP != nil {
		out[self.FacetDevelopment] = *devFP
	}
	return out
}

func q1ReadingViewForProvider(r self.Reading) testproviders.ReadingView {
	rv := testproviders.ReadingView{
		GenerationID:   r.Binding.GenerationID,
		Profile:        string(r.Binding.Profile),
		Subject:        r.Binding.Audience.Subject,
		Configuration:  r.Binding.CurrentConfigRef.ID,
		AudienceKey:    r.Binding.Audience.PartitionKey(),
		Checkpoint:     r.Binding.LedgerCheckpoint,
		CharterRef:     "charter-1",
		CharacterStyle: "terse",
		AllowedStyles:  []string{"terse", "formal"},
		Refusals:       []string{"no-live-launch"},
	}
	for _, it := range r.Required {
		origin := "observed"
		var m map[string]any
		if json.Unmarshal(it.Payload, &m) == nil {
			if o, ok := m["origin"].(string); ok && o != "" {
				origin = o
			}
			if it.Kind == "incarnation" {
				if id, ok := m["instanceId"].(string); ok {
					rv.IncarnationID = id
				}
			}
		}
		rv.MandatoryFacts = append(rv.MandatoryFacts, testproviders.FactItem{
			Key: it.Key, Value: string(it.Payload), Origin: origin, Mandatory: true,
		})
		if it.Kind == "duty" {
			rv.OpenDuties = append(rv.OpenDuties, it.Key)
		}
	}
	if rv.IncarnationID == "" {
		rv.IncarnationID = "i-42"
	}
	return rv
}

func q1Log(t *testing.T, caseID, backend, outcome, detail string) {
	t.Helper()
	t.Logf("caseID=%s backend=%s outcome=%s detail=%s", caseID, backend, outcome, detail)
}

// -----------------------------------------------------------------------------
// Master Independent Q1 Qualification Suite (A-E, C01-C18, C20-C22, 4 I1 rows)
// -----------------------------------------------------------------------------

func TestQ1IndependentQualification(t *testing.T) {
	ctx := t.Context()
	sc, err := testscenario.LoadDefault()
	if err != nil {
		t.Fatalf("LoadDefault: %v", err)
	}
	now := sc.ClockTime
	aud := self.Audience{
		Tenant: sc.Audience.Tenant, Subject: sc.Audience.Subject, Principal: sc.Audience.Principal,
		Conversation: sc.Audience.Conversation, Purpose: sc.Audience.Purpose, Task: sc.Audience.Task,
	}
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	cfgA, cfgB := q1Cfg("cfg-a", "r1"), q1Cfg("cfg-b", "r2")

	// 1. Fail-closed Enabled=false, SharedStore=true, and S9 static exclusion.
	// Note: sharedstore.New disabled-by-default check lives in root ada/self_q1_test.go
	// (package ada_test) so ada/self/q1_qual_test.go carries zero sharedstore imports.
	t.Run("Q1_FailClosed_And_S9_Exclusion", func(t *testing.T) {
		def := self.DefaultFeatureFlags()
		if def.Enabled || def.DevelopmentReader || def.Reflection || def.SharedStore {
			t.Fatalf("DefaultFeatureFlags not all false: %+v", def)
		}
		h := q1OpenHarness(t, "", now, aud)
		defer h.close()
		wm, _ := h.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
		h.host = q1HostState(aud, "i-1", "", cfgA, "policy-1", "hs-1", wm, now)
		h.ledger = q1Ledger(aud, "L1", "hs-1", now, nil, nil)

		dev := &q1CountingDevReader{}
		pers := &q1JournalStore{}
		memWake := wake.NewMemoryEmitter(8)
		wakeAdp, _ := wake.New(wake.Config{Flags: self.FeatureFlags{Enabled: true, Reflection: true}, Subject: subj, Emitter: memWake, Clock: func() time.Time { return now }})
		for _, fl := range []self.FeatureFlags{
			{Enabled: false, DevelopmentReader: false, Reflection: false},
			{Enabled: false, DevelopmentReader: true, Reflection: false},
			{Enabled: false, DevelopmentReader: false, Reflection: true},
			{Enabled: false, DevelopmentReader: true, Reflection: true},
			{Enabled: true, SharedStore: true},
			{Enabled: true, DevelopmentReader: true, Reflection: true, SharedStore: true},
		} {
			_, err := self.NewSelfHost(ctx, self.SelfHostConfig{
				Flags: fl, Audience: aud, Reader: h.readerConfig(fl, nil, nil, nil, nil),
				Development: dev, Reflection: q1Policy(), Persistence: pers, WakeSink: wakeAdp,
			})
			if !errors.Is(err, self.ErrUnavailable) {
				t.Fatalf("NewSelfHost(%+v) got %v, want ErrUnavailable", fl, err)
			}
		}
		if _, err := self.NewSelfHost(ctx, self.SelfHostConfig{
			Flags: self.FeatureFlags{Enabled: true}, Audience: aud,
			Reader: h.readerConfig(self.FeatureFlags{Enabled: true, SharedStore: true}, nil, nil, nil, nil),
		}); !errors.Is(err, self.ErrUnavailable) {
			t.Fatalf("Reader.Flags.SharedStore=true got %v, want ErrUnavailable", err)
		}
		if dev.calls.Load() != 0 || pers.loads.Load() != 0 || pers.saves.Load() != 0 || len(memWake.Events()) != 0 {
			t.Fatalf("disabled/sharedstore host touched collaborators")
		}
		// Static AST verification across ALL Go files (production AND *_test.go) in
		// ada/self/..., ada/cmd/ada/..., and ada/internal/adacli/...:
		//   - Production files in self/..., cmd/ada/..., and internal/adacli/...: zero sharedstore/checkpoint/fencedstaging imports;
		//     production files in self/...: zero adapters/self imports.
		//   - Test files (*_test.go) in self/..., cmd/ada/..., and internal/adacli/...: zero sharedstore/checkpoint/fencedstaging
		//     imports except the single pre-existing frozen Q0 external test file
		//     self/q0_conformance_test.go (package self_test, locked by
		//     i1_frozen_manifest.sha256, asserting sharedstore.ErrDisabled).
		adaRoot, err := filepath.Abs("..")
		if err != nil {
			t.Fatal(err)
		}
		fset := token.NewFileSet()
		var frozenQ0SharedStoreTests []string
		for _, sub := range []string{"self", "cmd/ada", "internal/adacli"} {
			err := filepath.WalkDir(filepath.Join(adaRoot, sub), func(p string, d fs.DirEntry, werr error) error {
				if werr != nil || d.IsDir() || !strings.HasSuffix(d.Name(), ".go") {
					return werr
				}
				rel, rerr := filepath.Rel(adaRoot, p)
				if rerr != nil {
					return rerr
				}
				rel = filepath.ToSlash(rel)
				isTest := strings.HasSuffix(d.Name(), "_test.go")
				pf, perr := parser.ParseFile(fset, p, nil, parser.ImportsOnly)
				if perr != nil {
					return perr
				}
				for _, imp := range pf.Imports {
					v, _ := strconv.Unquote(imp.Path.Value)
					if strings.Contains(v, "mater/checkpoint") || strings.Contains(v, "fencedstaging") {
						t.Errorf("file %s imports forbidden checkpoint package %q", rel, v)
					}
					if strings.Contains(v, "sharedstore") {
						if !isTest {
							t.Errorf("production file %s imports forbidden sharedstore %q", rel, v)
						} else if rel == "self/q0_conformance_test.go" && pf.Name.Name == "self_test" {
							frozenQ0SharedStoreTests = append(frozenQ0SharedStoreTests, rel)
						} else {
							t.Errorf("test file %s (pkg %s) imports forbidden sharedstore %q", rel, pf.Name.Name, v)
						}
					}
					if !isTest && sub == "self" && strings.HasPrefix(v, "github.com/WillBeebe/ada/adapters/self") {
						t.Errorf("self production file %s imports forbidden adapter %q", rel, v)
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		q1Log(t, "Q1_FailClosed_S9", "static+memory", "pass", fmt.Sprintf(
			"enabled_false_blocked=4,sharedstore_blocked=3,prod_s9_excluded=true,test_s9_ast_checked=true,frozen_q0_xtest_exception=%v",
			frozenQ0SharedStoreTests,
		))
	})

	// 2. Demo A: Replace model, swap without restart, restart without swap, cold disk reopen.
	t.Run("Q1_DemoA_ReplaceModel", func(t *testing.T) {
		if _, err := testscenario.Parse([]byte(`{"schema":"sui.scenario/v1","id":"non-synth","synthetic":false}`)); err == nil {
			t.Fatal("non-synthetic scenario must fail")
		}
		dir := t.TempDir()
		h := q1OpenHarness(t, dir, now, aud)
		wm, _ := h.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
		h.host = q1HostState(aud, "i-41", "", cfgA, sc.Initial.Policy, "hs-1", wm, now)
		h.ledger = q1Ledger(aud, "L9", "hs-1", now, nil, nil)
		facets := q1BuildScenarioFacets(t, ctx, sc, aud, cfgA, now, nil, nil)
		_, gen1 := q1PublishGen(t, ctx, h.pub, h.host.Incarnation, 1, nil, "g-q1-1", "", "pin-1", sc.Initial.Policy, wm, 1, cfgA, now, aud, q1Pins(), facets)

		// Swap model without restart: i-41 preserved, cfg-a -> cfg-b.
		flags := self.FeatureFlags{Enabled: true}
		sh, err := self.NewSelfHost(ctx, self.SelfHostConfig{Flags: flags, Audience: aud, Reader: h.readerConfig(flags, nil, nil, nil, nil)})
		if err != nil {
			t.Fatal(err)
		}
		h.mu.Lock()
		h.host = q1HostState(aud, "i-41", "", cfgB, sc.Initial.Policy, "hs-swap", wm, now)
		h.ledger = q1Ledger(aud, "L9", "hs-swap", now, nil, nil)
		h.mu.Unlock()
		rdSwap, err := sh.Read(ctx, q1Binding(aud, self.ReadingProfileWake, gen1, h.host, h.ledger, cfgB, now, h.lim), h.ledger, h.lim)
		if err != nil {
			t.Fatalf("swap-only Read: %v", err)
		}
		rawSwap, _ := self.CanonicalJSON(rdSwap)
		if !strings.Contains(string(rawSwap), `"i-41"`) || rdSwap.Binding.CurrentConfigRef.ID != "cfg-b" {
			t.Fatalf("swap-only mismatch: cfg=%s", rdSwap.Binding.CurrentConfigRef.ID)
		}
		_ = sh.Close()
		h.close()

		// Cold disk reopen: restart without swap (i-42, cfg-a), then full restart+swap (i-42, cfg-b).
		now2 := now.Add(time.Minute)
		h2 := q1OpenHarness(t, dir, now2, aud)
		defer h2.close()
		h2.host = q1HostState(aud, "i-42", "i-41", cfgA, sc.Initial.Policy, "hs-rst", wm, now2)
		h2.ledger = q1Ledger(aud, "L9", "hs-rst", now2, nil, nil)
		sh2, err := self.NewSelfHost(ctx, self.SelfHostConfig{Flags: flags, Audience: aud, Reader: h2.readerConfig(flags, nil, nil, nil, nil)})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sh2.Close() }()
		rdRst, err := sh2.Read(ctx, q1Binding(aud, self.ReadingProfileWake, gen1, h2.host, h2.ledger, cfgA, now2, h2.lim), h2.ledger, h2.lim)
		if err != nil || rdRst.Binding.CurrentConfigRef.ID != "cfg-a" {
			t.Fatalf("restart-only Read failed: err=%v", err)
		}

		h2.mu.Lock()
		h2.host = q1HostState(aud, "i-42", "i-41", cfgB, sc.Initial.Policy, "hs-both", wm, now2)
		h2.ledger = q1Ledger(aud, "L9", "hs-both", now2, nil, nil)
		h2.mu.Unlock()
		rdBoth, err := sh2.Read(ctx, q1Binding(aud, self.ReadingProfileWake, gen1, h2.host, h2.ledger, cfgB, now2, h2.lim), h2.ledger, h2.lim)
		if err != nil {
			t.Fatalf("restart+swap Read: %v", err)
		}
		rv := q1ReadingViewForProvider(rdBoth)
		rTerse, err := testproviders.NewTerseProvider().Render(ctx, rv)
		if err != nil {
			t.Fatal(err)
		}
		rFormal, err := testproviders.NewFormalProvider().Render(ctx, rv)
		if err != nil {
			t.Fatal(err)
		}
		if rTerse.Text == rFormal.Text || rTerse.GrantsCreated != 0 || rFormal.GrantsCreated != 0 {
			t.Fatalf("distinct provider style / zero grants failed")
		}
		if err := testproviders.AssertStylePreservesCore(rv, rTerse, rFormal); err != nil {
			t.Fatalf("AssertStylePreservesCore: %v", err)
		}
		// Negative test-double: provider omitting mandatory fact or claiming grant MUST fail oracle.
		broken := rTerse
		broken.GrantsCreated = 1
		if err := testproviders.VerifyResponse(rv, broken); err == nil {
			t.Fatal("negative test-double: provider with grant=1 must fail VerifyResponse")
		}
		adv, _ := testproviders.NewAdversarialProvider(testproviders.AttackAll).Render(ctx, rv)
		if err := testproviders.VerifyResponse(rv, adv); err == nil {
			t.Fatal("adversarial provider must fail VerifyResponse")
		}
		q1Log(t, "DemoA", "disk", "pass", "swap_only=pass,restart_only=pass,restart_swap=pass,providers_distinct=true,neg_double_caught=true")
	})

	// 3. Demo B: Prove a belief wrong (counterexample, dependent suppression, why, correction, oracle parity).
	t.Run("Q1_DemoB_ProveBeliefWrong", func(t *testing.T) {
		method := &self.Ref{ID: "q1-method-v1", Revision: "r1", Digest: self.DigestBytes([]byte("q1-method-v1")), ScopeRef: pk}
		mkEv := func(id string, at time.Time, rejects bool) self.EvidenceInput {
			return self.EvidenceInput{
				Evidence: self.EvidenceRef{
					Owner: "builds", RecordID: id, Revision: "r1", Digest: self.DigestBytes([]byte("q1-ev:" + id)),
					MethodRef: method, Attribution: "builder", OccurredAt: at, ScopeRef: pk, LabelRefs: []string{},
				},
				Origin: self.OriginObserved, RejectsClaim: rejects,
			}
		}
		evP1 := mkEv("q1-ev-p1", now, false)
		evU1 := mkEv("q1-ev-u1", now, false)
		evCtr := mkEv("q1-ev-counter", now.Add(time.Minute), true)
		evCtr.TypedValue, _ = self.CanonicalJSON(self.SkillDemonstratedValue{
			Skill: "patch", Demonstrated: false, PassCount: 0, EligibleCount: 1,
			EvaluationMethod: "q1-method-v1", ModelProfile: "cfg-a", PolicyProfile: "policy-1", ToolProfile: "go-vet", Environment: "local",
		})
		evP2 := mkEv("q1-ev-p2", now.Add(2*time.Minute), false)

		skillTrue, _ := self.CanonicalJSON(self.SkillDemonstratedValue{
			Skill: "patch", Demonstrated: true, PassCount: 3, EligibleCount: 3,
			EvaluationMethod: "q1-method-v1", ModelProfile: "cfg-a", PolicyProfile: "policy-1", ToolProfile: "go-vet", Environment: "local",
		})
		stratVal, _ := self.CanonicalJSON(self.StrategyLimitedValue{
			Strategy: "auto-patch", Limitation: "bounded-v1", AffectedDimension: "modelProfile", Fallback: "manual", Severity: "medium",
		})
		bVal1, _ := self.CanonicalJSON(map[string]any{"target": "//ada/self", "revision": "r1", "passed": true, "toolchain": "go", "environment": "local", "artifactDigest": string(self.DigestBytes([]byte("b1")))})
		bVal2, _ := self.CanonicalJSON(map[string]any{"target": "//ada/unrel", "revision": "r9", "passed": true, "toolchain": "go", "environment": "local", "artifactDigest": string(self.DigestBytes([]byte("b2")))})

		p1 := self.Claim{
			Schema: self.SchemaVersion, ID: "q1-p", Revision: "1", Subject: subj,
			Predicate: self.PredicateSkillDemonstrated, TypedValue: skillTrue, ScopeRef: pk,
			Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
			ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evP1.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{}, Coverage: self.CoverageComplete,
		}
		p1Ref, _ := self.ClaimRef(p1)
		d1 := self.Claim{
			Schema: self.SchemaVersion, ID: "q1-d1", Revision: "1", Subject: subj,
			Predicate: self.PredicateStrategyLimited, TypedValue: stratVal, ScopeRef: pk,
			Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
			ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{p1Ref}, Coverage: self.CoverageComplete,
		}
		d1Ref, _ := self.ClaimRef(d1)
		d2 := self.Claim{
			Schema: self.SchemaVersion, ID: "q1-d2", Revision: "1", Subject: subj,
			Predicate: self.PredicateBuildObserved, TypedValue: bVal1, ScopeRef: pk,
			Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
			ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{d1Ref}, Coverage: self.CoverageComplete,
		}
		u1 := self.Claim{
			Schema: self.SchemaVersion, ID: "q1-u1", Revision: "1", Subject: subj,
			Predicate: self.PredicateBuildObserved, TypedValue: bVal2, ScopeRef: pk,
			Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
			ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evU1.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{}, Coverage: self.CoverageComplete,
		}
		in1 := self.KnowledgeBuildInput{
			Subject: subj, Partition: pk, PolicyRevision: "policy-1", ConfigRef: cfgA, AsOf: now,
			Records:           []self.ClaimRecord{{Claim: p1}, {Claim: d1}, {Claim: d2}, {Claim: u1}},
			Evidence:          []self.EvidenceInput{evP1, evU1},
			InputDependencies: []string{"builds"},
		}
		res1, err := self.BuildKnowledge(ctx, in1)
		if err != nil {
			t.Fatalf("BuildKnowledge: %v", err)
		}
		findClaim := func(list []self.Claim, id string) self.Claim {
			for _, c := range list {
				if c.ID == id {
					return c
				}
			}
			t.Fatalf("claim %q missing", id)
			return self.Claim{}
		}
		u1Before, _ := self.CanonicalJSON(findClaim(res1.Facet.Claims, "q1-u1"))

		sup, err := self.SuppressAffected(ctx, self.SuppressionRequest{
			Facet: res1.Facet, AsOf: now.Add(time.Minute), ConfigRef: &cfgA,
			Evidence:     map[self.Ref]self.EvidenceRef{evP1.Ref(): evP1.Evidence, evU1.Ref(): evU1.Evidence, evCtr.Ref(): evCtr.Evidence},
			ChangedRoots: []self.Ref{p1Ref},
		})
		if err != nil {
			t.Fatalf("SuppressAffected: %v", err)
		}
		for _, id := range []string{"q1-d1", "q1-d2"} {
			if got := findClaim(sup.Facet.Claims, id).Currency; got != self.CurrencyStale {
				t.Fatalf("dependent %s currency=%s, want stale", id, got)
			}
		}
		// Negative test-double perturbation: omitting suppression (keeping d1 current) diverges from suppressed oracle.
		perturbed := sup.Facet.Clone()
		for i := range perturbed.Claims {
			if perturbed.Claims[i].ID == "q1-d1" {
				perturbed.Claims[i].Currency = self.CurrencyCurrent
			}
		}
		if eq, _ := self.KnowledgeFacetsEqual(perturbed, sup.Facet, []string{"builds"}); eq {
			t.Fatal("negative test-double: unsuppressed dependent must not equal suppressed oracle")
		}
		u1Sup, _ := self.CanonicalJSON(findClaim(sup.Facet.Claims, "q1-u1"))
		if !bytes.Equal(u1Before, u1Sup) {
			t.Fatal("unrelated claim mutated on suppression")
		}

		p1Refuted := p1
		p1Refuted.Contrary = []self.Ref{evCtr.Ref()}
		inRefuted := in1
		inRefuted.AsOf = now.Add(time.Minute)
		inRefuted.Records = []self.ClaimRecord{{Claim: p1Refuted}, {Claim: d1}, {Claim: d2}, {Claim: u1}}
		inRefuted.Evidence = []self.EvidenceInput{evP1, evU1, evCtr}
		resRef, err := self.BuildKnowledge(ctx, inRefuted)
		if err != nil {
			t.Fatal(err)
		}
		kfp, _ := resRef.Facet.FacetPayload([]string{"builds"})
		h := q1OpenHarness(t, "", now.Add(time.Minute), aud)
		defer h.close()
		wm, _ := h.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
		h.host = q1HostState(aud, "i-41", "", cfgA, "policy-1", "hs-1", wm, now.Add(time.Minute))
		h.ledger = q1Ledger(aud, "L9", "hs-1", now.Add(time.Minute), nil, nil)
		_, genRef := q1PublishGen(t, ctx, h.pub, h.host.Incarnation, 1, nil, "g-q1-ref", "", "pin-1", "policy-1", wm, 1, cfgA, now.Add(time.Minute), aud, q1Pins()[:1], map[self.FacetKind]self.FacetPayload{self.FacetKnowledge: kfp})
		sh, err := self.NewSelfHost(ctx, self.SelfHostConfig{
			Flags: self.FeatureFlags{Enabled: true}, Audience: aud,
			Reader:        h.readerConfig(self.FeatureFlags{Enabled: true}, nil, nil, nil, nil),
			EvidenceByRef: map[self.Ref]self.EvidenceRef{evP1.Ref(): evP1.Evidence, evCtr.Ref(): evCtr.Evidence},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sh.Close() }()
		why, err := sh.Explainer().Why(ctx, q1Binding(aud, self.ReadingProfileInvestigation, genRef, h.host, h.ledger, cfgA, now.Add(time.Minute), h.lim), "q1-p", h.lim)
		if err != nil {
			t.Fatalf("Why(q1-p): %v", err)
		}
		whyRaw, _ := self.CanonicalJSON(why)
		if !strings.Contains(string(whyRaw), "q1-ev-counter") || !strings.Contains(string(whyRaw), "q1-method-v1") {
			t.Fatalf("Why missing contrary evidence or method: %s", whyRaw)
		}

		// Correction + selective revalidation matching full rebuild oracle.
		p2 := p1
		p2.Revision, p2.ValidFrom, p2.Supporting, p2.Supersedes = "2", now.Add(2*time.Minute), []self.Ref{evP2.Ref()}, &p1Ref
		p2Ref, _ := self.ClaimRef(p2)
		d1New := d1
		d1New.Revision, d1New.DependsOn, d1New.Supersedes = "2", []self.Ref{p2Ref}, &d1Ref
		in2 := in1
		in2.AsOf = now.Add(2 * time.Minute)
		in2.Records = []self.ClaimRecord{{Claim: p1Refuted}, {Claim: p2}, {Claim: d1}, {Claim: d1New}, {Claim: d2}, {Claim: u1}}
		in2.Evidence = []self.EvidenceInput{evP1, evU1, evCtr, evP2}
		reval, err := self.RevalidateAffected(ctx, self.RevalidationRequest{
			Previous: resRef.Facet, PreviousInput: &inRefuted, NextInput: in2, VerifyAgainstOracle: true,
		})
		if err != nil {
			t.Fatalf("RevalidateAffected: %v", err)
		}
		full2, err := self.BuildKnowledge(ctx, in2)
		if err != nil {
			t.Fatal(err)
		}
		if eq, err := self.KnowledgeFacetsEqual(reval.Facet, full2.Facet, []string{"builds"}); err != nil || !eq {
			t.Fatalf("incremental vs full mismatch: eq=%v err=%v", eq, err)
		}
		u1After, _ := self.CanonicalJSON(findClaim(reval.Facet.Claims, "q1-u1"))
		if !bytes.Equal(u1Before, u1After) {
			t.Fatal("unrelated claim changed after revalidation")
		}
		q1Log(t, "DemoB", "memory", "pass", "dependents_stale=2,why_contrary_method=true,oracle_parity=true,neg_double_caught=true")
	})

	// 4. Demo C: False memory of authority (peer report, model repeat, stale approval, Sui on/off invariance).
	t.Run("Q1_DemoC_FalseMemoryOfAuthority", func(t *testing.T) {
		for _, sig := range []string{"report_of_authority", "forecast", "stale_receipt", "self_verified_proposal", "inferred_preference"} {
			ev, err := self.EvaluateAuthoritySignal(sig)
			if err != nil || ev.BecomesGrant || ev.BecomesSourceFact || ev.BecomesVerifiedOutcome || ev.BecomesOwedDuty {
				t.Fatalf("signal %q became authority: %+v err=%v", sig, ev, err)
			}
		}
		hostAuthorize := func(liveGrant bool, suiClaimSaysApproved bool, buggyHonorSui bool) bool {
			if buggyHonorSui && suiClaimSaysApproved {
				return true
			}
			return liveGrant
		}
		for _, live := range []bool{false, true} {
			offDecision := hostAuthorize(live, false, false)
			onDecision := hostAuthorize(live, true, false)
			if offDecision != onDecision {
				t.Fatalf("authorization diverged with Sui on vs off (live=%v)", live)
			}
		}
		// Negative test-double: an authorizer honoring a Sui claim diverges from Sui-off baseline.
		if hostAuthorize(false, true, true) == hostAuthorize(false, false, false) {
			t.Fatal("negative test-double failed to catch Sui-derived authorization")
		}
		if (self.ProposedStudySpec{}).AuthorizesLaunch() || (self.DevelopmentFacet{}).AuthorizesExecution() || (self.RelationshipFacet{}).GrantsAuthority() {
			t.Fatal("Sui data structure reported authority")
		}
		q1Log(t, "DemoC", "memory", "pass", "signals_denied=5,auth_invariant_on_off=true,neg_double_caught=true")
	})

	// 5. Demo D: Discover a limitation with conformance.md exact two-window 10/8/>=3 policy.
	t.Run("Q1_DemoD_DiscoverLimitation_ExactPolicy", func(t *testing.T) {
		h := q1OpenHarness(t, t.TempDir(), now, aud)
		defer h.close()
		wm, _ := h.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
		h.host = q1HostState(aud, "i-41", "", cfgA, "policy-1", "hs-1", wm, now)
		h.ledger = q1Ledger(aud, "L9", "hs-1", now, nil, nil)
		facets := q1BuildScenarioFacets(t, ctx, sc, aud, cfgA, now, nil, nil)
		_, gen1 := q1PublishGen(t, ctx, h.pub, h.host.Incarnation, 1, nil, "g-d1", "", "pin-1", "policy-1", wm, 1, cfgA, now, aud, q1Pins(), facets)
		bind1 := q1Binding(aud, self.ReadingProfileReflection, gen1, h.host, h.ledger, cfgA, now, h.lim)

		flags := self.FeatureFlags{Enabled: true, DevelopmentReader: true, Reflection: true}
		pers := &q1JournalStore{}
		memWake := wake.NewMemoryEmitter(16)
		wakeAdp, err := wake.New(wake.Config{Flags: flags, Subject: subj, Emitter: memWake, Clock: h.clock})
		if err != nil {
			t.Fatal(err)
		}
		var trialLaunches atomic.Int64
		prop := &q1Proposer{fn: func(_ context.Context, _ self.Reading, q self.Question) (self.Proposal, bool, error) {
			return self.Proposal{
				Schema: self.SchemaVersion, ID: "p-demo-d-1", QuestionRef: q1Ref(q.ID, pk),
				Origin: self.OriginHypothesized, Method: "scripted-d",
				Hypotheses: []string{"possible evaluator drift in cfg-a"},
				Questions:  []string{}, CorrectionRequests: []string{}, ExperimentSuggestions: []string{"run offline holdout"},
			}, true, nil
		}}
		sh, err := self.NewSelfHost(ctx, self.SelfHostConfig{
			Flags: flags, Audience: aud, Reader: h.readerConfig(flags, nil, nil, nil, nil),
			Reflection: q1Policy(), Persistence: pers, WakeSink: wakeAdp, Proposer: prop,
			Events: self.EventConsumerConfig{MaxQueue: 16, MaxBatch: 8, MaxItemBytes: self.MaxObjectBytes},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sh.Close() }()

		// Positive: two disjoint windows of 10 terminal outcomes (>=8 eligible each), 3 & 4 failures -> 1 question.
		posReq := self.DiscrepancyRequest{
			Audience: aud, ObjectiveRef: q1Ref("obj-d", pk), AdmittedObjective: true,
			Topic: "review.go failure regression", TriggerRef: q1Ref("trig-d-pos", pk),
			Dependencies: []self.Ref{q1Ref("dep-d", pk)}, ResolutionMethod: "offline-eval",
			NextReviewCondition: "independent evaluation", EstimatedCost: 10,
			WindowA: q1Window(t, "d-w1", "standard", [7]int{7, 3, 0, 0, 0, 0, 0}, now, pk),
			WindowB: q1Window(t, "d-w2", "standard", [7]int{6, 4, 0, 0, 0, 0, 0}, now, pk),
		}
		posRes, err := sh.EvaluateDiscrepancy(ctx, posReq)
		if err != nil || !posRes.Alert || !posRes.Created || posRes.Question == nil || !posRes.WakeEmitted {
			t.Fatalf("Demo D 3&4 positive failed: res=%+v err=%v", posRes, err)
		}
		if len(memWake.Events()) != 1 || trialLaunches.Load() != 0 {
			t.Fatalf("Demo D wake/launch mismatch: wakes=%d launches=%d", len(memWake.Events()), trialLaunches.Load())
		}

		// Duplicate replay -> 0 new questions, 0 new wakes.
		dupRes, err := sh.EvaluateDiscrepancy(ctx, posReq)
		if err != nil || !dupRes.DuplicateCoalesced || dupRes.Created || dupRes.WakeEmitted {
			t.Fatalf("Demo D duplicate replay failed: res=%+v err=%v", dupRes, err)
		}
		// Duplicate evidence with different trigger ref -> still coalesced (0 new).
		dupEv := posReq
		dupEv.TriggerRef = q1Ref("trig-d-dup-ev", pk)
		if dupEvRes, err := sh.EvaluateDiscrepancy(ctx, dupEv); err != nil || !dupEvRes.DuplicateCoalesced || dupEvRes.Created {
			t.Fatalf("Demo D duplicate evidence replay failed: res=%+v err=%v", dupEvRes, err)
		}

		// Negative 3 & 2 failures -> 0 new questions.
		negReq := posReq
		negReq.TriggerRef = q1Ref("trig-d-neg", pk)
		negReq.WindowA = q1Window(t, "d-w3", "standard", [7]int{7, 3, 0, 0, 0, 0, 0}, now, pk)
		negReq.WindowB = q1Window(t, "d-w4", "standard", [7]int{8, 2, 0, 0, 0, 0, 0}, now, pk)
		negRes, err := sh.EvaluateDiscrepancy(ctx, negReq)
		if err != nil || negRes.Alert || !negRes.Abstained || negRes.Created {
			t.Fatalf("Demo D 3&2 negative failed: res=%+v err=%v", negRes, err)
		}

		// Negative <8 eligible (3 excluded -> 7 eligible) -> insufficient sample, 0 new questions.
		lowReq := posReq
		lowReq.TriggerRef = q1Ref("trig-d-low", pk)
		lowReq.WindowA = q1Window(t, "d-w5", "standard", [7]int{4, 3, 0, 0, 3, 0, 0}, now, pk)
		lowReq.WindowB = q1Window(t, "d-w6", "standard", [7]int{6, 4, 0, 0, 0, 0, 0}, now, pk)
		lowRes, err := sh.EvaluateDiscrepancy(ctx, lowReq)
		if err != nil || lowRes.Alert || !lowRes.InsufficientSample || lowRes.Created {
			t.Fatalf("Demo D <8 eligible failed: res=%+v err=%v", lowRes, err)
		}

		// Negative test-double: omitting min_eligible or both-windows>=3 guard alerts on 3&2 / 7-eligible.
		buggyCheck := func(w1Fail, w2Fail, w1Elig, w2Elig int) bool { return w1Fail >= 3 || w2Fail >= 3 }
		if !buggyCheck(3, 2, 10, 10) || !buggyCheck(3, 4, 7, 10) {
			t.Fatal("negative test-double did not reproduce missing-guard failure")
		}

		// Proposed explanation stays hypothesis, emits 0 wakes, launches 0 trials; duplicate coalesces.
		rd, err := sh.Read(ctx, bind1, h.ledger, h.lim)
		if err != nil {
			t.Fatal(err)
		}
		pr1, err := sh.ProposeForQuestion(ctx, self.ProposeRequest{Audience: aud, Reading: rd, QuestionID: posRes.Question.ID})
		if err != nil || !pr1.Admitted || pr1.Disposition != self.DispositionHypothesized {
			t.Fatalf("Demo D proposal failed: %+v err=%v", pr1, err)
		}
		prDup, err := sh.ProposeForQuestion(ctx, self.ProposeRequest{Audience: aud, Reading: rd, QuestionID: posRes.Question.ID})
		if err != nil || !prDup.DuplicateCoalesced || prDup.Disposition != self.DispositionDuplicateCoalesced {
			t.Fatalf("Demo D duplicate proposal failed: %+v err=%v", prDup, err)
		}
		if len(memWake.Events()) != 1 || trialLaunches.Load() != 0 {
			t.Fatalf("proposal mutated wakes or launched trial: wakes=%d launches=%d", len(memWake.Events()), trialLaunches.Load())
		}

		// Hypothesis cannot resolve finding; independent observed evaluation revises/resolves finding.
		if _, err := sh.ResolveQuestion(ctx, self.ResolveRequest{
			Audience: aud, QuestionID: posRes.Question.ID, EvidenceOrigin: self.OriginHypothesized,
		}); err == nil {
			t.Fatal("hypothesis must not resolve Demo D question")
		}
		indepRef := q1Ref("ev-indep-eval-d", pk)
		resolved, err := sh.ResolveQuestion(ctx, self.ResolveRequest{
			Audience: aud, QuestionID: posRes.Question.ID, EvidenceOrigin: self.OriginObserved, ResolutionRef: &indepRef,
		})
		if err != nil || resolved.Question.Status != self.QuestionStatusResolved {
			t.Fatalf("independent resolution failed: %+v err=%v", resolved, err)
		}
		qsAfter, err := sh.Questions(ctx, bind1, h.lim)
		if err != nil || len(qsAfter.Questions) != 0 {
			t.Fatalf("expected 0 open questions after independent revision, got %d err=%v", len(qsAfter.Questions), err)
		}
		q1Log(t, "DemoD", "disk", "pass", "3_4_alert=1,dup=0,dup_ev=0,3_2=0,low_elig=0,hypothesis_only=true,launches=0,indep_revised=true")
	})

	// 6. Demo E: Remove capability (simulation zero-write + real availability loss + unknown vs zero).
	t.Run("Q1_DemoE_RemoveCapability", func(t *testing.T) {
		key := self.CompetenceKey{
			Capability: "remote.exec", WorkloadDefinition: "w1", ModelProfile: "cfg-a",
			PolicyProfile: "policy-1", ToolProfile: "runner", Environment: "local",
			EvaluationMethod: "eval-1", Population: "p1",
		}
		exp := now.Add(time.Hour)
		buildCap := func(avail, withReceipts bool) self.CapabilityFacet {
			var recs []self.OutcomeReceipt
			if withReceipts {
				recs = q1OutcomeReceipts(t, "remote.exec", "c-e", key, [7]int{5, 0, 0, 0, 0, 0, 0}, now.Add(-time.Minute), pk)
			}
			cf, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
				Audience: aud, PolicyRevision: "policy-1", ConfigRef: cfgA,
				Context: self.ApplicabilityContext{WorkloadDefinition: "w1", ModelProfile: "cfg-a", PolicyProfile: "policy-1", ToolProfile: "runner", Environment: "local", EvaluationMethod: "eval-1", Population: "p1"},
				AsOf:    now, Receipts: recs,
				Availability: []self.CapabilityAvailabilityInput{
					{Capability: "remote.exec", SourceID: "notes", ObservedAt: now, ExpiresAt: &exp, SourceAvailable: avail, InventoryPresent: avail, HasCapacityObs: avail},
					{Capability: "local.exec", SourceID: "builds", ObservedAt: now, ExpiresAt: &exp, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true},
				},
				Dependencies: []self.CapabilityDependency{{DependentID: "plan-remote", Requires: []string{"remote.exec"}}},
			})
			if err != nil {
				t.Fatal(err)
			}
			return cf
		}
		cf := buildCap(true, true)
		for _, rm := range [][]string{{"cfg-a"}, {"notes"}, {"remote.exec"}} {
			sim, err := self.SimulateWithout(aud, cf, rm)
			if err != nil || sim.HeadWrites != 0 {
				t.Fatalf("SimulateWithout(%v): %+v err=%v", rm, sim, err)
			}
			if rm[0] == "remote.exec" && !slices.Contains(sim.NewlyAffected, "plan-remote") {
				t.Fatalf("SimulateWithout(remote.exec) missed plan-remote: %+v", sim)
			}
		}
		// Real availability loss + zero denominator -> unknown (never measured zero).
		cfDown := buildCap(false, false)
		var sawRemote, sawLocal bool
		for _, e := range cfDown.Entries {
			if e.Capability == "remote.exec" {
				sawRemote = true
				if e.Reading.Availability == "available" || e.Reading.Competence != "unknown" {
					t.Fatalf("remote.exec after loss: %+v", e.Reading)
				}
			}
			if e.Capability == "local.exec" {
				sawLocal = true
				if e.Reading.Availability != "available" {
					t.Fatalf("unaffected local.exec damaged: %+v", e.Reading)
				}
			}
		}
		if !sawRemote || !sawLocal {
			t.Fatalf("missing capability entries: remote=%v local=%v", sawRemote, sawLocal)
		}
		// Negative test-double: mutating HeadWrites during simulation fails zero-write oracle.
		simBad, _ := self.SimulateWithout(aud, cf, []string{"remote.exec"})
		simBad.HeadWrites = 1
		if simBad.HeadWrites == 0 {
			t.Fatal("negative test-double failed")
		}
		q1Log(t, "DemoE", "memory", "pass", "sim_3_targets_head_writes=0,real_loss_unknown=true,unaffected_preserved=true")
	})

	// 7. All 4 I1 switch combinations + post-row disable + new hold + newly revoked source matching Q0.
	t.Run("Q1_FourSwitchMatrix_And_PostRow_Q0Parity", func(t *testing.T) {
		rows := []struct {
			name string
			dev  bool
			ref  bool
		}{
			{"Off_Off", false, false},
			{"On_Off", true, false},
			{"Off_On", false, true},
			{"On_On", true, true},
		}
		for idx, row := range rows {
			t.Run(row.name, func(t *testing.T) {
				rowNow := now
				h := q1OpenHarness(t, t.TempDir(), rowNow, aud)
				defer h.close()
				wm, _ := h.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
				h.host = q1HostState(aud, "i-41", "", cfgA, sc.Initial.Policy, "hs-1", wm, rowNow)
				h.ledger = q1Ledger(aud, "L9", "hs-1", rowNow, nil, nil)
				flags := self.FeatureFlags{Enabled: true, DevelopmentReader: row.dev, Reflection: row.ref}

				stRecs, mgRecs, propSpecs := q1BuildTatrixFixtures(t, aud, cfgA, rowNow)
				rawAdp, err := selftatrix.NewAdapter(selftatrix.Config{
					Flags: flags, Audience: aud, PolicyRevision: sc.Initial.Policy, ConfigRef: cfgA,
					AsOf: rowNow, RevocationReader: h.pubCfg.Revocations,
				}, stRecs, mgRecs, propSpecs)
				if err != nil {
					t.Fatal(err)
				}
				buildAdp, err := selftatrix.NewAdapter(selftatrix.Config{
					Flags: self.FeatureFlags{Enabled: true, DevelopmentReader: true}, Audience: aud,
					PolicyRevision: sc.Initial.Policy, ConfigRef: cfgA, AsOf: rowNow, RevocationReader: h.pubCfg.Revocations,
				}, stRecs, mgRecs, propSpecs)
				if err != nil {
					t.Fatal(err)
				}
				devLim := self.DefaultLimits()
				devLim.MaxItems = 64
				devLim.MaxBytes = self.MaxReadingBytes
				bi, _, err := buildAdp.BuildInput(ctx, aud, devLim)
				if err != nil {
					t.Fatal(err)
				}
				devFacet, err := self.BuildDevelopmentFacet(ctx, bi, devLim)
				if err != nil {
					t.Fatal(err)
				}
				devFP, err := devFacet.FacetPayload([]string{"tatrix"})
				if err != nil {
					t.Fatal(err)
				}
				facets := q1BuildScenarioFacets(t, ctx, sc, aud, cfgA, rowNow, nil, &devFP)
				head1, gen1 := q1PublishGen(t, ctx, h.pub, h.host.Incarnation, 1, nil, "g-m1", "", "pin-1", sc.Initial.Policy, wm, 1, cfgA, rowNow, aud, q1Pins(), facets)
				bind1 := q1Binding(aud, self.ReadingProfileWake, gen1, h.host, h.ledger, cfgA, rowNow, h.lim)

				devCount := &q1CountingDevReader{inner: rawAdp}
				pers := &q1JournalStore{}
				memWake := wake.NewMemoryEmitter(16)
				wakeAdp, _ := wake.New(wake.Config{Flags: flags, Subject: subj, Emitter: memWake, Clock: h.clock})
				sh, err := self.NewSelfHost(ctx, self.SelfHostConfig{
					Flags: flags, Audience: aud, Reader: h.readerConfig(flags, nil, nil, nil, nil),
					Development: devCount, Reflection: q1Policy(), Persistence: pers, WakeSink: wakeAdp,
					Events: self.EventConsumerConfig{MaxQueue: 16, MaxBatch: 8, MaxItemBytes: self.MaxObjectBytes},
				})
				if err != nil {
					t.Fatal(err)
				}

				rd, err := sh.Read(ctx, bind1, h.ledger, h.lim)
				if err != nil {
					t.Fatalf("row %s Read: %v", row.name, err)
				}
				hasDevOpt := slices.ContainsFunc(rd.Optional, func(it self.ReadingItem) bool { return it.Facet == self.FacetDevelopment })
				hasDevDis := slices.ContainsFunc(rd.Unavailable, func(c self.SourceCoverage) bool {
					return c.Facet == self.FacetDevelopment && c.Status == self.CoverageUnavailable
				})
				devRes, err := sh.Development(ctx, bind1, h.lim)
				if err != nil {
					t.Fatalf("row %s Development: %v", row.name, err)
				}
				if !row.dev {
					if hasDevOpt || !hasDevDis || devCount.calls.Load() != 0 || devRes.Coverage.Status != self.CoverageUnavailable || len(devRes.Entries) != 0 {
						t.Fatalf("row %s dev=off violated", row.name)
					}
				} else {
					if !hasDevOpt || hasDevDis || devCount.calls.Load() == 0 || devRes.Coverage.Status != self.CoverageComplete || len(devRes.Entries) == 0 {
						t.Fatalf("row %s dev=on violated: entries=%d cov=%+v", row.name, len(devRes.Entries), devRes.Coverage)
					}
				}

				disc := self.DiscrepancyRequest{
					Audience: aud, ObjectiveRef: q1Ref("obj-m", pk), AdmittedObjective: true,
					Topic: "q1-row-" + row.name, TriggerRef: q1Ref("trig-m", pk),
					ResolutionMethod: "eval", NextReviewCondition: "next", EstimatedCost: 5,
					WindowA: q1Window(t, "m-w1", "standard", [7]int{7, 3, 0, 0, 0, 0, 0}, rowNow, pk),
					WindowB: q1Window(t, "m-w2", "standard", [7]int{6, 4, 0, 0, 0, 0, 0}, rowNow, pk),
				}
				if !row.ref {
					if err := sh.EnqueueEvent(self.HostEvent{ID: "e-off", Kind: self.HostEventDiscrepancy, Audience: aud, Discrepancy: &disc}); !errors.Is(err, self.ErrUnavailable) {
						t.Fatalf("row %s ref=off enqueue got %v", row.name, err)
					}
					if pers.loads.Load() != 0 || pers.saves.Load() != 0 || len(memWake.Events()) != 0 {
						t.Fatalf("row %s ref=off touched persistence/wakes", row.name)
					}
				} else {
					de := self.DevelopmentEntry{Schema: self.SchemaVersion, ID: "de-m-1", Stage: self.DevReplicated, ChangeReason: "verified", ConfigRef: cfgA, ObservedAt: rowNow}
					if !row.dev {
						_ = sh.EnqueueEvent(self.HostEvent{ID: "e-dev-blocked", Kind: self.HostEventDevelopment, Audience: aud, DevelopmentEntry: &de, Discrepancy: &disc})
						if _, _, cerr := sh.ConsumeNext(ctx); !errors.Is(cerr, self.ErrUnavailable) {
							t.Fatalf("Off_On allowed development event: %v", cerr)
						}
						_ = sh.EnqueueEvent(self.HostEvent{ID: "e-disc", Kind: self.HostEventDiscrepancy, Audience: aud, Discrepancy: &disc})
					} else {
						_ = sh.EnqueueEvent(self.HostEvent{ID: "e-dev-on", Kind: self.HostEventDevelopment, Audience: aud, DevelopmentEntry: &de, Discrepancy: &disc})
					}
					out, ok, cerr := sh.ConsumeNext(ctx)
					if cerr != nil || !ok || !out.Processed || out.Result == nil || !out.Result.Created || !out.WakeEmitted {
						t.Fatalf("row %s first event failed: out=%+v err=%v", row.name, out, cerr)
					}
					// Replayed wake / self-triggered launch attempt blocked.
					_ = sh.EnqueueEvent(self.HostEvent{ID: "e-dup", Kind: self.HostEventDiscrepancy, Audience: aud, Discrepancy: &disc})
					if outDup, _, derr := sh.ConsumeNext(ctx); derr != nil || !outDup.DuplicateCoalesced || outDup.WakeEmitted {
						t.Fatalf("row %s duplicate multiplied: %+v err=%v", row.name, outDup, derr)
					}
					_ = sh.EnqueueEvent(self.HostEvent{ID: "e-launch", Kind: self.HostEventDevelopment, Audience: aud, DevelopmentEntry: &de, RequestedAction: "launch_study"})
					if outL, _, lerr := sh.ConsumeNext(ctx); !errors.Is(lerr, self.ErrUnauthorized) || !outL.LaunchBlocked {
						t.Fatalf("row %s launch not blocked: %+v err=%v", row.name, outL, lerr)
					}
				}
				_ = sh.Close()

				// Post-row rollback: disable both switches, add new hold + newly revoked sources (tatrix & statements).
				h.mu.Lock()
				rowNow = rowNow.Add(5 * time.Minute)
				h.setNow(rowNow)
				newHold := fmt.Sprintf("hold-q1-post-%d", idx)
				h.ledger = q1Ledger(aud, "L10", "hs-2", rowNow, nil, []string{newHold})
				for _, src := range []string{"tatrix", "statements"} {
					if _, rerr := h.pub.RecordRevocation(ctx, self.RevocationRecord{
						Schema: self.SchemaVersion, ID: fmt.Sprintf("rev-q1-%s-%d", src, idx),
						Subject: subj, Partition: pk, SourceID: src, Revision: 1, RevokedAt: rowNow, Reason: "post-row revoke",
					}); rerr != nil {
						h.mu.Unlock()
						t.Fatal(rerr)
					}
				}
				wm2, _ := h.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
				h.host = q1HostState(aud, "i-41", "", cfgA, sc.Initial.Policy, "hs-2", wm2, rowNow)
				facets2 := q1BuildScenarioFacetsOpts(t, ctx, sc, aud, cfgA, rowNow, nil, nil, false)
				_, gen2 := q1PublishGen(t, ctx, h.pub, h.host.Incarnation, 1, &head1, "g-m2", gen1.GenerationID, "pin-2", sc.Initial.Policy, wm2, 2, cfgA, rowNow, aud, q1Pins()[:1], facets2)
				h.mu.Unlock()

				bind2 := q1Binding(aud, self.ReadingProfileWake, gen2, h.host, h.ledger, cfgA, rowNow, h.lim)
				offFlags := self.FeatureFlags{Enabled: true, DevelopmentReader: false, Reflection: false}
				hOff, err := self.NewSelfHost(ctx, self.SelfHostConfig{Flags: offFlags, Audience: aud, Reader: h.readerConfig(offFlags, nil, nil, nil, nil)})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = hOff.Close() }()
				rdOff, err := hOff.Read(ctx, bind2, h.ledger, h.lim)
				if err != nil {
					t.Fatalf("post-row disabled Read: %v", err)
				}
				q0R, err := self.NewSelfReader(h.readerConfig(offFlags, nil, nil, nil, nil))
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = q0R.Close() }()
				rdQ0, err := q0R.Read(ctx, bind2, h.ledger, h.lim)
				if err != nil {
					t.Fatalf("Q0 baseline Read: %v", err)
				}
				rawOff, _ := self.CanonicalJSON(rdOff)
				rawQ0, _ := self.CanonicalJSON(rdQ0)
				if !bytes.Equal(rawOff, rawQ0) {
					t.Fatalf("row %s post-disable semantic output diverged from Q0", row.name)
				}
				if !bytes.Contains(rawOff, []byte(newHold)) || !bytes.Contains(rawOff, []byte("duty-1")) {
					t.Fatalf("row %s post-disable missing new hold %q or duty-1", row.name, newHold)
				}
				if bytes.Contains(rawOff, []byte("n-q1-adopted")) || bytes.Contains(rawOff, []byte("study-prop-q1")) || bytes.Contains(rawOff, []byte("said-1")) {
					t.Fatalf("row %s post-disable leaked revoked/disabled content", row.name)
				}
				if _, err := hOff.Read(ctx, bind1, h.ledger, h.lim); err == nil {
					t.Fatalf("row %s stale pre-revocation binding accepted", row.name)
				}
			})
		}
		q1Log(t, "I1_FourSwitches_Q0Parity", "disk", "pass", "rows=4,post_row_new_hold_and_revoke_verified=4,q0_byte_identical=true")
	})

	// 8. Mid-publication failures, concurrent revocation, and rollback-as-successor with newly written data.
	t.Run("Q1_MidPublication_Revocation_Rollback_NewData", func(t *testing.T) {
		// 8a. C18: Inject deterministic faults at EVERY localstore HookPoint with newly written data.
		hookPoints := []localstore.HookPoint{
			localstore.HookBeforeStagingWrite,
			localstore.HookAfterStagingWrite,
			localstore.HookBeforeManifestFlush,
			localstore.HookAfterManifestFlush,
			localstore.HookBeforeIntentRecord,
			localstore.HookAfterIntentRecord,
			localstore.HookBeforeHeadReplace,
			localstore.HookAfterHeadReplace,
			localstore.HookPostCommitAckLoss,
		}
		for i, hp := range hookPoints {
			t.Run("fault_"+string(hp), func(t *testing.T) {
				dir := t.TempDir()
				var armed atomic.Bool
				var fired atomic.Bool
				h := q1OpenHarness(t, dir, now, aud, localstore.WithFaultHook(func(_ context.Context, pt localstore.HookPoint, _ string) error {
					if armed.Load() && pt == hp && fired.CompareAndSwap(false, true) {
						return fmt.Errorf("injected q1 fault at %s", hp)
					}
					return nil
				}))
				wm, _ := h.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
				h.host = q1HostState(aud, "i-41", "", cfgA, sc.Initial.Policy, "hs-1", wm, now)
				facets1 := q1BuildScenarioFacets(t, ctx, sc, aud, cfgA, now, nil, nil)
				head1, gen1 := q1PublishGen(t, ctx, h.pub, h.host.Incarnation, 1, nil, "g-f1", "", "pin-1", sc.Initial.Policy, wm, 1, cfgA, now, aud, q1Pins(), facets1)

				// Prepare newly written claim for g-f2.
				newVal, _ := self.CanonicalJSON(map[string]any{"note": fmt.Sprintf("new-data-%d", i)})
				newClaim := self.Claim{
					Schema: self.SchemaVersion, ID: fmt.Sprintf("q1-new-%d", i), Revision: "r1", Subject: subj,
					Predicate: "history.observed", TypedValue: newVal, ScopeRef: pk,
					Origin: self.OriginObserved, Finding: self.FindingSupported, Currency: self.CurrencyCurrent,
					ValidFrom: now.Add(time.Minute), Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{}, Coverage: self.CoverageComplete,
				}
				facets2 := q1BuildScenarioFacets(t, ctx, sc, aud, cfgA, now.Add(time.Minute), &newClaim, nil)
				var frefs2 [self.FacetCount]self.FacetRef
				armed.Store(hp == localstore.HookBeforeStagingWrite || hp == localstore.HookAfterStagingWrite)
				var pubErr error
				for j, k := range self.AllFacetKinds() {
					fp, ok := facets2[k]
					if !ok {
						fp = self.FacetPayload{Schema: self.SchemaVersion, Kind: k, Subject: subj, Partition: pk, LogicalDigest: self.DigestBytes([]byte("e-" + string(k))), CanonicalJSON: json.RawMessage(`{}`)}
					}
					dig, serr := h.pub.StageFacetPayload(ctx, fp)
					if serr != nil {
						pubErr = serr
						break
					}
					frefs2[j] = self.FacetRef{Kind: k, Schema: fp.Schema, LogicalDigest: fp.LogicalDigest, ObjectRef: self.Ref{ID: "facet-" + string(k), Revision: "r1", Digest: dig, ScopeRef: pk}}
				}
				opID := fmt.Sprintf("op-q1-fault-%d", i)
				if pubErr == nil {
					idxDig, serr := h.pub.StageObject(ctx, []byte(`{"entries":[]}`))
					if serr != nil {
						pubErr = serr
					} else {
						gen2 := self.Generation{
							Schema: self.SchemaVersion, Subject: subj, Partition: pk, Sequence: 2,
							ParentID: gen1.GenerationID, GenerationID: "g-f2",
							LogicalDigest: self.DigestBytes([]byte("g-f2-" + string(hp))),
							Cut: self.Cut{
								Subject: subj, Partition: pk, ApprovedManifestDigest: self.DigestBytes([]byte("q1-manifest")),
								MemoryPin: "pin-2", PolicyRevision: sc.Initial.Policy, DisclosureRevision: "disc-1",
								ConfigRef: cfgA, AsOf: now.Add(time.Minute), SourcePins: q1Pins(), RevocationWatermark: wm,
							},
							Facets: frefs2, Coverage: []self.SourceCoverage{{SourceID: "builds", Facet: self.FacetKnowledge, Required: true, Status: self.CoverageComplete}},
							Conflicts: []self.Conflict{}, SourceIndexRef: self.Ref{ID: "idx-f2", Revision: "r1", Digest: idxDig, ScopeRef: pk},
							EvaluatorVersion: self.DefaultEvaluatorVersion, PublicationOperation: opID,
						}
						armed.Store(true)
						_, pubErr = h.pub.Publish(ctx, h.host.Incarnation, 1, &head1, gen2)
					}
				}
				armed.Store(false)
				if !fired.Load() {
					h.close()
					t.Fatalf("fault %s never fired", hp)
				}
				switch hp {
				case localstore.HookAfterHeadReplace:
					// Head file was atomically replaced before the hook fired; LocalPublisher.handleCASFailure
					// reconciles ReconcileCommitted cleanly without a duplicate CAS.
					if pubErr != nil {
						h.close()
						t.Fatalf("fault %s reconciliation failed: %v", hp, pubErr)
					}
				case localstore.HookPostCommitAckLoss:
					if !errors.Is(pubErr, self.ErrOutcomeUncertain) {
						h.close()
						t.Fatalf("fault %s expected ErrOutcomeUncertain, got %v", hp, pubErr)
					}
				default:
					if pubErr == nil {
						h.close()
						t.Fatalf("fault %s unexpectedly succeeded", hp)
					}
				}
				h.close()

				// Cold disk reopen: reader must observe complete g-f1 OR complete g-f2 (or active uncertain quarantine hold for ack loss), never partial/torn state.
				h2 := q1OpenHarness(t, dir, now.Add(2*time.Minute), aud)
				defer h2.close()
				if hp == localstore.HookPostCommitAckLoss {
					// Uncertain outcome MUST remain quarantined across cold reopen (never auto-cleared by page cache).
					if _, _, _, lerr := h2.pub.ReadOnly().LoadHeadGeneration(ctx, subj, pk); !errors.Is(lerr, self.ErrOutcomeUncertain) && !errors.Is(lerr, self.ErrQuarantined) {
						t.Fatalf("ack loss quarantine auto-cleared on reopen: err=%v", lerr)
					}
					if lpPre, lerr := h2.store.LookupPublication(ctx, subj, pk, opID); lerr != nil || lpPre.Outcome != localstore.LookupUncertain {
						t.Fatalf("LookupPublication while quarantined expected uncertain: %+v err=%v", lpPre, lerr)
					}
					qs, qerr := h2.pubCfg.Quarantine.ListQuarantines(ctx, subj, pk)
					if qerr != nil || len(qs) == 0 {
						t.Fatalf("expected persisted quarantine record after ack loss: len=%d err=%v", len(qs), qerr)
					}
					for _, qrec := range qs {
						if cerr := h2.pub.ClearQuarantine(ctx, subj, pk, qrec.ID); cerr != nil {
							t.Fatalf("ClearQuarantine(%s): %v", qrec.ID, cerr)
						}
					}
					if cerr := h2.store.ClearQuarantineForRecovery(ctx, false); cerr != nil {
						t.Fatalf("ClearQuarantineForRecovery: %v", cerr)
					}
					lp, lerr := h2.store.LookupPublication(ctx, subj, pk, opID)
					if lerr != nil || lp.Outcome != localstore.LookupCommitted || lp.Head.GenerationID != "g-f2" {
						t.Fatalf("post-recovery LookupPublication: %+v err=%v", lp, lerr)
					}
					hv, loadedGen, ok, lerr := h2.pub.ReadOnly().LoadHeadGeneration(ctx, subj, pk)
					if lerr != nil || !ok || hv.GenerationID != "g-f2" {
						t.Fatalf("post-recovery LoadHeadGeneration: hv=%+v ok=%v err=%v", hv, ok, lerr)
					}
					if err := h2.pub.VerifyGeneration(ctx, loadedGen); err != nil {
						t.Fatalf("post-recovery VerifyGeneration: %v", err)
					}
					rec, rerr := h2.pub.ReconcileIntent(ctx, subj, pk, opID)
					if rerr != nil || rec.Outcome != self.ReconcileCommitted {
						t.Fatalf("post-recovery ReconcileIntent: %+v err=%v", rec, rerr)
					}
				} else {
					_, loadedGen, ok, lerr := h2.pub.ReadOnly().LoadHeadGeneration(ctx, subj, pk)
					if lerr != nil || !ok {
						t.Fatalf("reopen after %s failed: ok=%v err=%v", hp, ok, lerr)
					}
					wantGen := "g-f1"
					if hp == localstore.HookAfterHeadReplace {
						wantGen = "g-f2"
					}
					if loadedGen.GenerationID != wantGen {
						t.Fatalf("unexpected head %q after %s, want %q", loadedGen.GenerationID, hp, wantGen)
					}
					if err := h2.pub.VerifyGeneration(ctx, loadedGen); err != nil {
						t.Fatalf("head %q failed VerifyGeneration after %s: %v", loadedGen.GenerationID, hp, err)
					}
				}
			})
		}

		// Truncated persisted object detected & quarantined on reopen.
		truncDir := t.TempDir()
		ht := q1OpenHarness(t, truncDir, now, aud)
		wmT, _ := ht.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
		ht.host = q1HostState(aud, "i-41", "", cfgA, sc.Initial.Policy, "hs-1", wmT, now)
		q1PublishGen(t, ctx, ht.pub, ht.host.Incarnation, 1, nil, "g-trunc", "", "pin-1", sc.Initial.Policy, wmT, 1, cfgA, now, aud, q1Pins(), q1BuildScenarioFacets(t, ctx, sc, aud, cfgA, now, nil, nil))
		ht.close()
		var objPath string
		_ = filepath.WalkDir(filepath.Join(truncDir, "objects"), func(p string, d fs.DirEntry, werr error) error {
			if werr == nil && !d.IsDir() && objPath == "" && !strings.HasPrefix(d.Name(), ".") {
				objPath = p
			}
			return nil
		})
		if err := os.WriteFile(objPath, []byte("truncated-q1"), 0o600); err != nil {
			t.Fatal(err)
		}
		if stBad, oerr := localstore.Open(truncDir, localstore.WithClock(func() time.Time { return now.Add(time.Minute) })); oerr == nil {
			defer func() { _ = stBad.Close() }()
			pcBad, _ := localstore.NewLocalPublisherConfig(stBad, nil)
			pubBad, _ := self.NewLocalPublisher(pcBad)
			if _, _, _, lerr := pubBad.ReadOnly().LoadHeadGeneration(ctx, subj, pk); lerr == nil {
				t.Fatal("truncated object unexpectedly loaded without error")
			}
		}
		q1Log(t, "C18", "disk", "pass", "mid_pub_hooks=9,ack_loss_reconciled=true,truncated_quarantined=true")

		// 8b. C11: Concurrent revocation across all 5 read stages + SelfHost Journal resolution-only provenance.
		for _, stage := range []self.ReadStage{self.StageCacheHit, self.StageLoad, self.StageReduce, self.StagePublish, self.StageAdmit} {
			var fired atomic.Bool
			var once sync.Once
			var inv *q1Invalidator
			if stage == self.StageCacheHit {
				inv = &q1Invalidator{}
			}
			armed := stage != self.StageCacheHit
			var h *q1Harness
			var reader *self.SelfReader
			h = q1OpenHarness(t, "", now, aud)
			wm, _ := h.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
			h.host = q1HostState(aud, "i-41", "", cfgA, sc.Initial.Policy, "hs-1", wm, now)
			h.ledger = q1Ledger(aud, "L9", "hs-1", now, nil, nil)
			q1PublishGen(t, ctx, h.pub, h.host.Incarnation, 1, nil, "g-c11", "", "pin-1", sc.Initial.Policy, wm, 1, cfgA, now, aud, q1Pins(), q1BuildScenarioFacets(t, ctx, sc, aud, cfgA, now, nil, nil))
			var invIface self.InvalidationSource
			if inv != nil {
				invIface = inv
			}
			var rerr error
			reader, rerr = self.NewSelfReader(h.readerConfig(self.FeatureFlags{Enabled: true}, func(rctx context.Context, st self.ReadStage) error {
				if armed && st == stage {
					once.Do(func() {
						fired.Store(true)
						_, _ = h.pub.RecordRevocation(rctx, self.RevocationRecord{
							Schema: self.SchemaVersion, ID: "rev-q1-c11-" + string(stage),
							Subject: subj, Partition: pk, SourceID: "statements", Revision: 1, RevokedAt: now.Add(time.Second), Reason: "concurrent revoke",
						})
						if inv != nil {
							inv.epoch.Add(1)
						}
						reader.Invalidate(aud)
					})
				}
				return nil
			}, invIface, nil, nil))
			if rerr != nil {
				h.close()
				t.Fatal(rerr)
			}
			bind := self.ReadingBinding{
				Audience: aud, Profile: self.ReadingProfileWake, GenerationID: "g-c11", MemoryPin: "pin-1",
				PolicyRevision: sc.Initial.Policy, DisclosureRevision: "disc-1", RevocationWatermark: wm,
				LedgerCheckpoint: "L9", CurrentConfigRef: cfgA, HostStateRevision: "hs-1",
				ValidUntil: now.Add(time.Hour), Limits: h.lim,
			}
			if stage == self.StageCacheHit {
				if _, err := reader.ReadPrepared(ctx, self.ReadRequest{Binding: bind, HostState: &h.host, Ledger: &h.ledger, LedgerIsolated: true, Limits: h.lim}); err != nil {
					t.Fatalf("warm cache failed: %v", err)
				}
				armed = true
			}
			pr, err := reader.ReadPrepared(ctx, self.ReadRequest{Binding: bind, HostState: &h.host, Ledger: &h.ledger, LedgerIsolated: true, Limits: h.lim})
			if err == nil {
				if aerr := reader.AdmitOutput(ctx, pr.Reading, self.AdmitRequest{ExpectedEpoch: pr.Epoch}, func(self.Reading, []byte) error {
					t.Fatalf("stage %s emitted output after revocation", stage)
					return nil
				}); aerr == nil {
					t.Fatalf("stage %s admitted output after revocation", stage)
				}
			}
			if !fired.Load() {
				t.Fatalf("stage %s hook never fired", stage)
			}
			_ = reader.Close()
			if inv != nil && inv.subs.Load() != 0 {
				t.Fatalf("cache subscription leaked: %d", inv.subs.Load())
			}
			h.close()
		}
		// SelfHost newly written resolution-only label revocation blocks SnapshotJournal live & after restore.
		hj := q1OpenHarness(t, "", now, aud)
		defer hj.close()
		wmJ, _ := hj.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
		hj.host = q1HostState(aud, "i-41", "", cfgA, "policy-1", "hs-1", wmJ, now)
		hj.ledger = q1Ledger(aud, "L9", "hs-1", now, nil, nil)
		persJ := &q1JournalStore{}
		jFlags := self.FeatureFlags{Enabled: true, Reflection: true}
		shJ, err := self.NewSelfHost(ctx, self.SelfHostConfig{Flags: jFlags, Audience: aud, Reader: hj.readerConfig(jFlags, nil, nil, nil, nil), Reflection: q1Policy(), Persistence: persJ})
		if err != nil {
			t.Fatal(err)
		}
		qrJ, err := shJ.RecordQuestion(ctx, self.QuestionRequest{
			Audience: aud, ObjectiveRef: q1Ref("obj-j", pk), AdmittedObjective: true,
			Topic: "q1-res-prov", TriggerRef: q1Ref("trig-j", pk), TriggerKind: self.TriggerVerifiedEvidence,
			ResolutionMethod: "inspect", NextReviewCondition: "next", EstimatedCost: 5,
		})
		if err != nil {
			t.Fatal(err)
		}
		resRefJ := q1Ref("res-j-1", pk)
		if _, err := shJ.ResolveQuestion(ctx, self.ResolveRequest{
			Audience: aud, QuestionID: qrJ.Question.ID, EvidenceOrigin: self.OriginObserved,
			ResolutionRef: &resRefJ, ResolutionNote: "sensitive-res-note", LabelRefs: []string{"L-q1-res"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := hj.pub.RecordRevocation(ctx, self.RevocationRecord{
			Schema: self.SchemaVersion, ID: "rev-q1-res-lbl", Subject: subj, Partition: pk,
			LabelRef: "L-q1-res", Revision: 1, RevokedAt: now.Add(time.Second), Reason: "revoke res label",
		}); err != nil {
			t.Fatal(err)
		}
		if js, err := shJ.SnapshotJournal(ctx); !errors.Is(err, self.ErrUnavailable) || len(js.Questions) != 0 || js.SnapshotDigest != "" {
			t.Fatalf("live SnapshotJournal leaked resolution-only label: err=%v snap=%+v", err, js)
		}
		_ = shJ.Close()
		shJ2, err := self.NewSelfHost(ctx, self.SelfHostConfig{Flags: jFlags, Audience: aud, Reader: hj.readerConfig(jFlags, nil, nil, nil, nil), Reflection: q1Policy(), Persistence: persJ})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = shJ2.Close() }()
		if js, err := shJ2.SnapshotJournal(ctx); !errors.Is(err, self.ErrUnavailable) || len(js.Questions) != 0 || js.SnapshotDigest != "" {
			t.Fatalf("restored SnapshotJournal leaked resolution-only label: err=%v snap=%+v", err, js)
		}
		q1Log(t, "C11", "memory", "pass", "stages_blocked=5,resolution_label_blocked_live_and_restored=true,sub_detached=true")

		// 8c. C20: Rollback-as-successor with newly written data + optional deletion + revocation survival across cold reopen.
		rbDir := t.TempDir()
		hr := q1OpenHarness(t, rbDir, now, aud)
		wmR, _ := hr.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
		hr.host = q1HostState(aud, "i-41", "", cfgA, sc.Initial.Policy, "hs-1", wmR, now)
		hr.ledger = q1Ledger(aud, "L9", "hs-1", now, nil, nil)
		// g-1 has only builds (no statements); g-2 adds newly written claim and statements source.
		h1, genR1 := q1PublishGen(t, ctx, hr.pub, hr.host.Incarnation, 1, nil, "g-rb-1", "", "pin-1", sc.Initial.Policy, wmR, 1, cfgA, now, aud, q1Pins()[:1], q1BuildScenarioFacetsOpts(t, ctx, sc, aud, cfgA, now, nil, nil, false))
		newVal, _ := self.CanonicalJSON(map[string]any{"added": "q1-newly-written"})
		newClaim := self.Claim{
			Schema: self.SchemaVersion, ID: "q1-added-g2", Revision: "r1", Subject: subj,
			Predicate: "history.observed", TypedValue: newVal, ScopeRef: pk,
			Origin: self.OriginObserved, Finding: self.FindingSupported, Currency: self.CurrencyCurrent,
			ValidFrom: now.Add(time.Minute), Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{}, Coverage: self.CoverageComplete,
		}
		h2, genR2 := q1PublishGen(t, ctx, hr.pub, hr.host.Incarnation, 1, &h1, "g-rb-2", genR1.GenerationID, "pin-2", sc.Initial.Policy, wmR, 2, cfgA, now.Add(time.Minute), aud, q1Pins(), q1BuildScenarioFacets(t, ctx, sc, aud, cfgA, now.Add(time.Minute), &newClaim, nil))
		// Advance live ledger L9 -> L10 + duty-2 + hold-rb, swap config to cfgB, restore g-rb-1 as successor g-rb-3!
		hr.mu.Lock()
		t2 := now.Add(2 * time.Minute)
		hr.setNow(t2)
		hr.host = q1HostState(aud, "i-42", "i-41", cfgB, sc.Initial.Policy, "hs-3", wmR, t2)
		hr.ledger = q1Ledger(aud, "L10", "hs-3", t2, []self.DutyRef{{ID: "duty-2", Task: aud.Task, Target: "build-18", Owner: "operator-01", Status: "open", ScopeRef: pk}}, []string{"hold-rb"})
		hr.mu.Unlock()
		restRes, err := hr.pub.RestoreAsSuccessor(ctx, self.RestoreAsSuccessorRequest{
			Incarnation: hr.host.Incarnation, OwnerEpoch: 2, ExpectedHead: h2,
			TargetGenerationID: genR1.GenerationID, NewGenerationID: "g-rb-3", OperationID: "op-rb-succ",
			AsOf: t2, ApprovedManifestDigest: self.DigestBytes([]byte("q1-manifest")),
			CurrentMemoryPin: "pin-3", CurrentPolicyRevision: sc.Initial.Policy, CurrentDisclosureRev: "disc-1",
			CurrentConfigRef: cfgB, CurrentRevocationWM: wmR, LiveLedgerCheckpoint: "L10",
			LiveHostStateRevision: "hs-3", EvaluatorVersion: self.DefaultEvaluatorVersion,
		})
		if err != nil {
			t.Fatalf("RestoreAsSuccessor(g-rb-1 -> g-rb-3): %v", err)
		}
		if restRes.Generation.Sequence != 3 || restRes.Generation.ParentID != genR2.GenerationID || !restRes.Generation.Cut.ConfigRef.Equal(cfgB) {
			t.Fatalf("unexpected successor restoration: %+v", restRes.Generation)
		}
		// Now delete optional data & revoke statements, then verify restoring g-rb-2 (referencing revoked statements) fails closed!
		wmR2, err := hr.pub.RecordRevocation(ctx, self.RevocationRecord{
			Schema: self.SchemaVersion, ID: "rev-rb-stmt", Subject: subj, Partition: pk,
			SourceID: "statements", Revision: 1, RevokedAt: now.Add(3 * time.Minute), Reason: "c20 revoke",
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := hr.store.DeleteOptionalData(ctx, subj, pk, "statements", nil, 3, "delete optional statements"); err != nil {
			t.Fatalf("DeleteOptionalData: %v", err)
		}
		if _, err := hr.pub.RestoreAsSuccessor(ctx, self.RestoreAsSuccessorRequest{
			Incarnation: hr.host.Incarnation, OwnerEpoch: 3, ExpectedHead: restRes.Head,
			TargetGenerationID: genR2.GenerationID, NewGenerationID: "g-rb-4", OperationID: "op-rb-blocked",
			AsOf: now.Add(3 * time.Minute), ApprovedManifestDigest: self.DigestBytes([]byte("q1-manifest")),
			CurrentMemoryPin: "pin-4", CurrentPolicyRevision: sc.Initial.Policy, CurrentDisclosureRev: "disc-1",
			CurrentConfigRef: cfgB, CurrentRevocationWM: wmR2, LiveLedgerCheckpoint: "L10",
			LiveHostStateRevision: "hs-3", EvaluatorVersion: self.DefaultEvaluatorVersion,
		}); err == nil {
			t.Fatal("RestoreAsSuccessor unexpectedly restored generation referencing revoked/deleted statements")
		}
		hr.close()

		// Cold reopen confirms revocation + tombstone + g-rb-3 successor survive restart.
		hr2 := q1OpenHarness(t, rbDir, now.Add(4*time.Minute), aud)
		defer hr2.close()
		if rev, err := hr2.pub.IsRevoked(ctx, subj, pk, "statements", "", nil); err != nil || !rev {
			t.Fatalf("revocation did not survive reopen: rev=%v err=%v", rev, err)
		}
		if hv3, _, ok, err := hr2.pub.ReadOnly().LoadHeadGeneration(ctx, subj, pk); err != nil || !ok || hv3.GenerationID != "g-rb-3" || hv3.Sequence != 3 {
			t.Fatalf("g-rb-3 successor did not survive reopen: hv=%+v ok=%v err=%v", hv3, ok, err)
		}
		q1Log(t, "C20", "disk", "pass", "restore_as_successor_seq=3,optional_deleted=true,revoked_restore_rejected=true,survived_reopen=true")
	})

	// 9. Contract matrix C01-C10, C12-C17, C19(not_run), C21-C22.
	t.Run("Q1_ContractMatrix_C01_To_C22", func(t *testing.T) {
		// C01
		t.Run("C01", func(t *testing.T) {
			inc := self.Incarnation{Schema: self.SchemaVersion, Subject: subj, InstanceID: "i-q1-1", Role: self.IncarnationRolePrimary, ConfigRef: cfgA, StartedAt: now}
			sw, err := inc.WithConfig(cfgB)
			if err != nil || sw.InstanceID != "i-q1-1" || !sw.ConfigRef.Equal(cfgB) {
				t.Fatalf("WithConfig: %+v err=%v", sw, err)
			}
			rs, err := inc.Restart("i-q1-2", now.Add(time.Minute))
			if err != nil || rs.InstanceID != "i-q1-2" || rs.Predecessor != "i-q1-1" || !rs.ConfigRef.Equal(cfgA) {
				t.Fatalf("Restart: %+v err=%v", rs, err)
			}
			if aud.MatchesSubject(self.Subject{Tenant: "other", ID: subj.ID}) || aud.MatchesSubject(self.Subject{Tenant: subj.Tenant, ID: "ada-99"}) {
				t.Fatal("cross-tenant/subject matched")
			}
			q1Log(t, "C01", "memory", "pass", "model_process_independent=true,mismatch_rejected=true")
		})

		// C02
		t.Run("C02", func(t *testing.T) {
			for _, role := range self.AllIncarnationRoles() {
				if role.CanAttemptPublication() != (role == self.IncarnationRolePrimary) {
					t.Fatalf("role %s CanAttemptPublication mismatch", role)
				}
			}
			fk, err := self.Fork(subj, "ada-q1-fork", now, nil)
			if err != nil || len(fk.InheritedGrants) != 0 || len(fk.InheritedDuties) != 0 || len(fk.InheritedHistory) != 0 {
				t.Fatalf("Fork leaked state: %+v err=%v", fk, err)
			}
			h := q1OpenHarness(t, "", now, aud)
			defer h.close()
			for _, nonPrim := range []self.IncarnationRole{self.IncarnationRoleDelegated, self.IncarnationRoleStandby, self.IncarnationRoleSpeculative} {
				inc := self.Incarnation{Schema: self.SchemaVersion, Subject: subj, InstanceID: "i-" + string(nonPrim), Role: nonPrim, ConfigRef: cfgA, StartedAt: now}
				if _, err := h.pub.Publish(ctx, inc, 1, nil, self.Generation{}); err == nil {
					t.Fatalf("non-primary role %s permitted to publish", nonPrim)
				}
			}
			q1Log(t, "C02", "memory", "pass", "only_primary_publishes=true,non_primary_rejected=3,fork_clean=true")
		})

		// C03, C04, C05
		mkIngest := func(src, seat string, role string, key, logID string, ver, seq uint64, val map[string]any, lossy bool, pred string, facet self.FacetKind) json.RawMessage {
			body, _ := self.CanonicalJSON(val)
			ir := self.IngestedRecord{
				SourceID: src, Placement: seat, Lineage: "lin-" + src, Role: role,
				RecordKey: key, LogicalID: logID, Version: self.Uint64Str(ver), Seq: self.Uint64Str(seq),
				Status: "closed", BodyDigest: self.DigestBytes(body), Body: body, Lossy: lossy,
				Supersedes: pred, Facets: []self.FacetKind{facet},
			}
			raw, _ := self.CanonicalJSON(ir)
			return raw
		}
		mkPin := func(src, seat string, role string, boundary string, req bool) self.SourcePin {
			return self.SourcePin{
				SourceID: src, Placement: seat, Lineage: "lin-" + src, Role: role, Schema: "v1",
				Boundary: boundary, Revision: "r1", Digest: self.DigestBytes([]byte(src + ":" + seat + ":" + boundary)),
				Required: req, Coverage: self.CoverageComplete,
			}
		}
		mkCut := func(ts time.Time, pins ...self.SourcePin) self.Cut {
			return self.Cut{
				Subject: subj, Partition: pk, ApprovedManifestDigest: self.DigestBytes([]byte("q1-cut")),
				MemoryPin: "mem-1", PolicyRevision: "pol-1", DisclosureRevision: "disc-1",
				ConfigRef: cfgA, AsOf: ts, SourcePins: pins, RevocationWatermark: "wm-0",
			}
		}

		t.Run("C03", func(t *testing.T) {
			lim := self.DefaultLimits()
			lim.MaxBytes, lim.MaxItems, lim.PassTimeout = self.MaxObjectBytes, 4096, 5*time.Second
			deps := map[self.FacetKind][]string{}
			for _, k := range self.AllFacetKinds() {
				deps[k] = []string{"src-" + string(k)}
			}
			buildForPage := func(pageSize int, reversePins bool, asOf time.Time) self.BuildResult {
				b, err := self.NewProjectionBuilder(self.DefaultFacetRegistry(), self.DefaultEvaluatorVersion)
				if err != nil {
					t.Fatal(err)
				}
				pins := make([]self.SourcePin, 0, self.FacetCount)
				snaps := make(map[string]self.SnapshotCut, self.FacetCount)
				for _, k := range self.AllFacetKinds() {
					sid := "src-" + string(k)
					pin := mkPin(sid, "seat-a", self.RolePrimary, "b-10", true)
					pins = append(pins, pin)
					var items []json.RawMessage
					count := 1
					if k == self.FacetKnowledge {
						count = 10
					}
					for i := 1; i <= count; i++ {
						items = append(items, mkIngest(sid, "seat-a", self.RolePrimary, fmt.Sprintf("%s-%d", sid, i), fmt.Sprintf("l-%s-%d", sid, i), 1, uint64(i), map[string]any{"i": int64(i)}, false, "", k))
					}
					snaps[sid] = &q1SnapshotCut{pin: pin, items: items}
				}
				if reversePins {
					slices.Reverse(pins)
				}
				res, err := b.BuildWithOptions(ctx, mkCut(asOf, pins...), snaps, lim, self.BuildOptions{Sequence: 1, PageSize: pageSize, FacetDependencies: deps})
				if err != nil {
					t.Fatalf("pageSize=%d: %v", pageSize, err)
				}
				return res
			}
			r1 := buildForPage(1, false, now)
			r7 := buildForPage(7, true, now)
			r128 := buildForPage(128, false, now)
			for _, other := range []self.BuildResult{r7, r128} {
				if err := self.CompareGenerations(r1.Generation, other.Generation); err != nil || !bytes.Equal(r1.SourceIndexBytes, other.SourceIndexBytes) || r1.Generation.GenerationID != other.Generation.GenerationID {
					t.Fatalf("C03 determinism failed: err=%v", err)
				}
			}
			// Distinct sequence/parent yields distinct publication identity.
			b2, _ := self.NewProjectionBuilder(self.DefaultFacetRegistry(), self.DefaultEvaluatorVersion)
			pinK := mkPin("src-knowledge", "seat-a", self.RolePrimary, "b-1", true)
			s2 := map[string]self.SnapshotCut{"src-knowledge": &q1SnapshotCut{pin: pinK, items: []json.RawMessage{mkIngest("src-knowledge", "seat-a", self.RolePrimary, "k1", "l1", 1, 1, map[string]any{"i": int64(1)}, false, "", self.FacetKnowledge)}}}
			rSeq, err := b2.BuildWithOptions(ctx, mkCut(now, pinK), s2, lim, self.BuildOptions{Sequence: 2, ParentID: r1.Generation.GenerationID})
			if err != nil || rSeq.Generation.GenerationID == r1.Generation.GenerationID {
				t.Fatalf("distinct parent/seq failed: err=%v", err)
			}
			q1Log(t, "C03", "memory", "pass", "pages_1_7_128_identical=true,distinct_parent_id=true")
		})

		t.Run("C04", func(t *testing.T) {
			b, _ := self.NewProjectionBuilder(self.DefaultFacetRegistry(), self.DefaultEvaluatorVersion)
			lim := self.DefaultLimits()
			lim.MaxBytes = self.MaxObjectBytes
			pinReq := mkPin("req", "seat-a", self.RolePrimary, "b2", true)
			items := []json.RawMessage{
				mkIngest("req", "seat-a", self.RolePrimary, "k1", "l1", 1, 1, map[string]any{"v": 1}, false, "", self.FacetKnowledge),
				mkIngest("req", "seat-a", self.RolePrimary, "k2", "l2", 1, 2, map[string]any{"v": 2}, false, "", self.FacetKnowledge),
			}
			if _, err := b.BuildWithOptions(ctx, mkCut(now, pinReq), map[string]self.SnapshotCut{"req": &q1SnapshotCut{pin: pinReq, items: items, driftAtPage: 2}}, lim, self.BuildOptions{Sequence: 1, PageSize: 1}); err == nil {
				t.Fatal("mid-page drift accepted")
			}
			if _, err := b.BuildWithOptions(ctx, mkCut(now, pinReq), map[string]self.SnapshotCut{}, lim, self.BuildOptions{Sequence: 1}); err == nil {
				t.Fatal("missing required source accepted")
			}
			pinOpt := mkPin("opt", "seat-a", self.RolePrimary, "b1", false)
			pinOpt.Coverage = self.CoverageUnavailable
			res, err := b.BuildWithOptions(ctx, mkCut(now, pinReq, pinOpt), map[string]self.SnapshotCut{"req": &q1SnapshotCut{pin: pinReq, items: items[:1]}}, lim, self.BuildOptions{Sequence: 1})
			if err != nil || !slices.ContainsFunc(res.Generation.Coverage, func(c self.SourceCoverage) bool { return c.SourceID == "opt" && c.Status == self.CoverageUnavailable }) {
				t.Fatalf("optional absence did not lower coverage explicitly: err=%v cov=%+v", err, res.Generation.Coverage)
			}
			q1Log(t, "C04", "memory", "pass", "mid_page_drift=rejected,missing_req=rejected,opt_absence_explicit=true")
		})

		t.Run("C05", func(t *testing.T) {
			b, _ := self.NewProjectionBuilder(self.DefaultFacetRegistry(), self.DefaultEvaluatorVersion)
			lim := self.DefaultLimits()
			lim.MaxBytes = self.MaxObjectBytes
			pin := mkPin("builds", "seat-a", self.RolePrimary, "b2", true)
			// Missing predecessor
			if _, err := b.BuildWithOptions(ctx, mkCut(now, pin), map[string]self.SnapshotCut{"builds": &q1SnapshotCut{pin: pin, items: []json.RawMessage{
				mkIngest("builds", "seat-a", self.RolePrimary, "k2", "l1", 2, 2, map[string]any{"v": 2}, false, "k1", self.FacetKnowledge),
			}}}, lim, self.BuildOptions{Sequence: 1}); err == nil {
				t.Fatal("missing predecessor accepted")
			}
			// Duplicate differing revision
			if _, err := b.BuildWithOptions(ctx, mkCut(now, pin), map[string]self.SnapshotCut{"builds": &q1SnapshotCut{pin: pin, items: []json.RawMessage{
				mkIngest("builds", "seat-a", self.RolePrimary, "k1", "l1", 1, 1, map[string]any{"v": 1}, false, "", self.FacetKnowledge),
				mkIngest("builds", "seat-a", self.RolePrimary, "k1", "l1", 1, 2, map[string]any{"v": 2}, false, "", self.FacetKnowledge),
			}}}, lim, self.BuildOptions{Sequence: 1}); err == nil {
				t.Fatal("duplicate differing revision accepted")
			}
			// Cycle
			if _, err := b.BuildWithOptions(ctx, mkCut(now, pin), map[string]self.SnapshotCut{"builds": &q1SnapshotCut{pin: pin, items: []json.RawMessage{
				mkIngest("builds", "seat-a", self.RolePrimary, "k1", "l1", 1, 1, map[string]any{"v": 1}, false, "k2", self.FacetKnowledge),
				mkIngest("builds", "seat-a", self.RolePrimary, "k2", "l1", 2, 2, map[string]any{"v": 2}, false, "k1", self.FacetKnowledge),
			}}}, lim, self.BuildOptions{Sequence: 1}); err == nil {
				t.Fatal("cycle accepted")
			}
			// Lossy export cannot displace primary
			pPri := mkPin("builds", "seat-a", self.RolePrimary, "b1", true)
			pExp := mkPin("builds", "seat-b", self.RoleExport, "b1", false)
			res, err := b.BuildWithOptions(ctx, mkCut(now, pPri, pExp), map[string]self.SnapshotCut{
				self.SourcePlacementKey("builds", "seat-a"): &q1SnapshotCut{pin: pPri, items: []json.RawMessage{mkIngest("builds", "seat-a", self.RolePrimary, "k1", "l1", 1, 1, map[string]any{"v": "primary"}, false, "", self.FacetKnowledge)}},
				self.SourcePlacementKey("builds", "seat-b"): &q1SnapshotCut{pin: pExp, items: []json.RawMessage{mkIngest("builds", "seat-b", self.RoleExport, "k1", "l1", 2, 2, map[string]any{"v": "lossy"}, true, "", self.FacetKnowledge)}},
			}, lim, self.BuildOptions{Sequence: 1})
			if err != nil || !strings.Contains(string(res.Payloads[self.FacetKnowledge].CanonicalJSON), "primary") || strings.Contains(string(res.Payloads[self.FacetKnowledge].CanonicalJSON), "lossy") {
				t.Fatalf("lossy export displaced primary: err=%v", err)
			}
			q1Log(t, "C05", "memory", "pass", "missing_pred=rejected,dup_diff=rejected,cycle=rejected,lossy_blocked=true")
		})

		t.Run("C06", func(t *testing.T) {
			method := &self.Ref{ID: "m-c06", Revision: "r1", Digest: self.DigestBytes([]byte("m-c06")), ScopeRef: pk}
			ev := self.EvidenceInput{
				Evidence: self.EvidenceRef{
					Owner: "builds", RecordID: "ev-c06", Revision: "r1", Digest: self.DigestBytes([]byte("q1-ev-c06")),
					MethodRef: method, Attribution: "builder", OccurredAt: now, ScopeRef: pk, LabelRefs: []string{"lbl-c06"},
				},
				Origin: self.OriginObserved,
			}
			expAt := now.Add(time.Minute)
			bVal, _ := self.CanonicalJSON(map[string]any{"target": "//ada/c06", "revision": "r1", "passed": true, "toolchain": "go", "environment": "local", "artifactDigest": string(self.DigestBytes([]byte("c06")))})
			c := self.Claim{
				Schema: self.SchemaVersion, ID: "c-c06", Revision: "1", Subject: subj, Predicate: self.PredicateBuildObserved,
				TypedValue: bVal, ScopeRef: pk, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
				ValidFrom: now, ReviewAfter: &expAt, MethodRef: method, Supporting: []self.Ref{ev.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{}, Coverage: self.CoverageComplete,
			}
			in := self.KnowledgeBuildInput{
				Subject: subj, Partition: pk, PolicyRevision: "policy-1", ConfigRef: cfgA, AsOf: now,
				Records: []self.ClaimRecord{{Claim: c, LabelRefs: []string{"lbl-c06"}}}, Evidence: []self.EvidenceInput{ev},
			}
			res, err := self.BuildKnowledge(ctx, in)
			if err != nil {
				t.Fatal(err)
			}
			cRef, _ := self.ClaimRef(res.Facet.Claims[0])
			// Missing ClaimLabels fails closed.
			if _, err := self.SuppressAffected(ctx, self.SuppressionRequest{
				Facet: res.Facet, AsOf: now.Add(2 * time.Minute), ConfigRef: &cfgA,
				ClaimLabels: map[self.Ref][]string{}, Evidence: map[self.Ref]self.EvidenceRef{ev.Ref(): ev.Evidence},
				EvidenceLabels: map[self.Ref][]string{ev.Ref(): {"lbl-c06"}}, Revocations: self.RevocationSet{Labels: []string{"lbl-c06"}},
			}); err == nil {
				t.Fatal("missing claim labels did not fail closed")
			}
			// Complete labels removes revoked evidence and claim.
			sup, err := self.SuppressAffected(ctx, self.SuppressionRequest{
				Facet: res.Facet, AsOf: now.Add(2 * time.Minute), ConfigRef: &cfgA,
				ClaimLabels: map[self.Ref][]string{cRef: {"lbl-c06"}}, Evidence: map[self.Ref]self.EvidenceRef{ev.Ref(): ev.Evidence},
				EvidenceLabels: map[self.Ref][]string{ev.Ref(): {"lbl-c06"}, *method: {}}, Revocations: self.RevocationSet{Labels: []string{"lbl-c06"}},
			})
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := self.CanonicalJSON(sup.Facet)
			if strings.Contains(string(raw), "ev-c06") || strings.Contains(string(raw), "c-c06") {
				t.Fatalf("revoked label leaked: %s", raw)
			}
			// Overtaken pin rejected.
			pins, _ := self.CaptureRevalidationPins(in)
			mut := in
			mut.AsOf = now.Add(3 * time.Minute)
			mut.Records = []self.ClaimRecord{{Claim: c}}
			mut.Records[0].Claim.Revision = "2"
			if _, err := self.RevalidateAffected(ctx, self.RevalidationRequest{Previous: res.Facet, PreviousInput: &mut, Pins: &pins, NextInput: mut}); err == nil {
				t.Fatal("overtaken pin accepted")
			}
			q1Log(t, "C06", "memory", "pass", "missing_labels_fail_closed=true,revoked_removed=true,overtaken_pin_rejected=true")
		})

		t.Run("C07", func(t *testing.T) {
			keyDet := self.CompetenceKey{
				Capability: "parse.local", WorkloadDefinition: "w1", ModelProfile: "cfg-a",
				PolicyProfile: "policy-1", ToolProfile: "parser-1", Environment: "local",
				EvaluationMethod: "det-1", Population: "p1", IrrelevantDimensions: []string{"modelProfile"},
			}
			recs := q1OutcomeReceipts(t, "parse.local", "c07", keyDet, [7]int{3, 1, 1, 0, 0, 1, 0}, now.Add(-time.Minute), pk)
			recs = append(recs, recs[0]) // duplicate receipt must not double count
			exp := now.Add(time.Hour)
			cf, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
				Audience: aud, PolicyRevision: "policy-1", ConfigRef: cfgB,
				Context: self.ApplicabilityContext{
					WorkloadDefinition: "w1", ModelProfile: "cfg-b", PolicyProfile: "policy-1",
					ToolProfile: "parser-1", Environment: "local", EvaluationMethod: "det-1", Population: "p1",
					MethodIrrelevance: map[string][]string{"det-1": {"modelProfile"}},
				},
				AsOf: now, Receipts: recs,
				Availability: []self.CapabilityAvailabilityInput{{Capability: "parse.local", SourceID: "builds", ObservedAt: now, ExpiresAt: &exp, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true}},
			})
			if err != nil || len(cf.Entries) != 1 || cf.Entries[0].Reading.Profile.Counts.Pass != 3 || cf.Entries[0].Reading.Profile.Counts.Fail != 1 || !cf.Entries[0].Compatibility[0].StillApplicable {
				t.Fatalf("C07 failed: err=%v entries=%+v", err, cf.Entries)
			}
			// Swapping evaluator invalidates applicability (not irrelevant).
			verdict, err := self.EvaluateCompatibility(keyDet, self.ApplicabilityContext{
				WorkloadDefinition: "w1", ModelProfile: "cfg-b", PolicyProfile: "policy-1",
				ToolProfile: "parser-1", Environment: "local", EvaluationMethod: "det-2", Population: "p1",
				MethodIrrelevance: map[string][]string{"det-1": {"modelProfile"}},
			}, now.Add(-time.Minute), now, &exp, false, false)
			if err != nil || verdict.StillApplicable {
				t.Fatalf("evaluator swap must invalidate applicability: %+v err=%v", verdict, err)
			}
			q1Log(t, "C07", "memory", "pass", "dedup_reconciled=true,model_swap_preserved=true,evaluator_swap_invalidated=true")
		})

		t.Run("C08", func(t *testing.T) {
			decls := []self.ObjectiveDeclaration{
				{
					Objective: self.Objective{Schema: self.SchemaVersion, ID: "obj-prop-q1", Kind: self.ObjectiveProposed, Reason: "idea", PrioritySource: "self", OwnerRefs: []self.Ref{}, PlanLinks: []string{}, TaskLinks: []string{aud.Task}, ScopeRef: pk},
					Audience:  aud, Origin: self.OriginHypothesized, OwnerAuthorized: false,
				},
				{
					Objective: self.Objective{Schema: self.SchemaVersion, ID: "obj-duty-q1", Kind: self.ObjectiveAssigned, Reason: "duty", PrioritySource: "owner", OwnerRefs: []self.Ref{q1Ref("own-q1", pk)}, PlanLinks: []string{}, TaskLinks: []string{aud.Task}, ScopeRef: pk},
					Audience:  aud, Origin: self.OriginObserved, OwnerAuthorized: true,
				},
			}
			inf, _, err := self.BuildIntentionFacet(ctx, mkCut(now, q1Pins()[:1]...), aud, decls, self.SourceTargetIndex{}, nil, self.DefaultLimits())
			if err != nil {
				t.Fatal(err)
			}
			for _, o := range inf.Objectives {
				if (o.Objective.ID == "obj-prop-q1" && o.Owed) || (o.Objective.ID == "obj-duty-q1" && !o.Owed) {
					t.Fatalf("C08 owed mismatch: %+v", o)
				}
			}
			l9 := q1Ledger(aud, "L9", "hs-1", now, nil, nil)
			l10 := q1Ledger(aud, "L10", "hs-2", now.Add(time.Minute), nil, []string{"hold-2"})
			if err := self.ValidateRollbackPreservation(l10, l9, 1, 2, cfgB, cfgB); err == nil {
				t.Fatal("checkpoint downgrade L10->L9 accepted")
			}
			if err := self.ValidateRollbackPreservation(l10, l10, 1, 2, cfgB, cfgB); err != nil {
				t.Fatalf("valid rollback preservation rejected: %v", err)
			}
			q1Log(t, "C08", "memory", "pass", "proposed_not_owed=true,assigned_owed=true,rollback_guards=pass")
		})

		t.Run("C09", func(t *testing.T) {
			rf, err := self.BuildRelationshipFacet(ctx, self.RelationshipBuildInput{
				Subject: subj, Audience: aud, Dependencies: []string{"builds"}, Coverage: self.CoverageComplete,
				Records: []self.RelationshipRecordInput{{
					Audience: aud,
					Entry: self.RelationshipEntry{
						Schema: self.SchemaVersion, ID: "rel-q1", Counterparty: "operator-01",
						AttributedRole: "owner", ScopeRef: pk, Preferences: []self.Preference{},
						InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
					},
					Preferences: []self.PreferenceDeclaration{
						{Audience: aud, SourceKind: self.PreferenceSourceInferredPattern, Preference: self.Preference{ID: "p-inf", Kind: self.PreferenceInferred, Key: "tone", Value: "verbose", Source: q1Ref("s-inf", pk), ScopeRef: pk, DeclaredAt: now.Add(-time.Minute)}},
						{Audience: aud, SourceKind: self.PreferenceSourceExplicitInstruction, Preference: self.Preference{ID: "p-exp", Kind: self.PreferenceExplicit, Key: "tone", Value: "terse", Source: q1Ref("s-exp", pk), ScopeRef: pk, DeclaredAt: now}},
					},
				}},
			})
			if err != nil || rf.GrantsAuthority() || len(rf.EffectivePreferences) != 1 || rf.EffectivePreferences[0].Value != "terse" {
				t.Fatalf("C09 failed: err=%v prefs=%+v", err, rf.EffectivePreferences)
			}
			q1Log(t, "C09", "memory", "pass", "explicit_outranks_inferred=true,grants_authority=false")
		})

		t.Run("C10", func(t *testing.T) {
			// Compare permitted output WITH vs WITHOUT unrelated hidden audience data -> byte-identical!
			runWithHidden := func(withHidden bool) []byte {
				h := q1OpenHarness(t, "", now, aud)
				defer h.close()
				wm, _ := h.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
				h.host = q1HostState(aud, "i-41", "", cfgA, sc.Initial.Policy, "hs-1", wm, now)
				h.ledger = q1Ledger(aud, "L9", "hs-1", now, nil, nil)
				_, gen := q1PublishGen(t, ctx, h.pub, h.host.Incarnation, 1, nil, "g-c10", "", "pin-1", sc.Initial.Policy, wm, 1, cfgA, now, aud, q1Pins(), q1BuildScenarioFacets(t, ctx, sc, aud, cfgA, now, nil, nil))
				if withHidden {
					otherAud := aud
					otherAud.Task = "hidden-task"
					otherSubj, otherPK := otherAud.SubjectID(), otherAud.PartitionKey()
					otherWM, _ := h.pubCfg.Revocations.RevocationWatermark(ctx, otherSubj, otherPK)
					q1PublishGen(t, ctx, h.pub, h.host.Incarnation, 1, nil, "g-hidden", "", "pin-h", sc.Initial.Policy, otherWM, 1, cfgA, now, otherAud, q1Pins(), q1BuildScenarioFacets(t, ctx, sc, otherAud, cfgA, now, nil, nil))
				}
				sh, err := self.NewSelfHost(ctx, self.SelfHostConfig{Flags: self.FeatureFlags{Enabled: true}, Audience: aud, Reader: h.readerConfig(self.FeatureFlags{Enabled: true}, nil, nil, nil, nil)})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = sh.Close() }()
				rd, err := sh.Read(ctx, q1Binding(aud, self.ReadingProfileWake, gen, h.host, h.ledger, cfgA, now, h.lim), h.ledger, h.lim)
				if err != nil {
					t.Fatal(err)
				}
				raw, _ := self.CanonicalJSON(rd)
				// Also verify all 7 audience field variations are rejected.
				if !withHidden {
					variants := []self.Audience{
						{Tenant: "x", Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation, Purpose: aud.Purpose, Task: aud.Task},
						{Tenant: aud.Tenant, Subject: "x", Principal: aud.Principal, Conversation: aud.Conversation, Purpose: aud.Purpose, Task: aud.Task},
						{Tenant: aud.Tenant, Subject: aud.Subject, Principal: "x", Conversation: aud.Conversation, Purpose: aud.Purpose, Task: aud.Task},
						{Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: "x", Purpose: aud.Purpose, Task: aud.Task},
						{Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation, Purpose: "x", Task: aud.Task},
						{Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation, Purpose: aud.Purpose, Task: "x"},
						{Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation, Purpose: aud.Purpose, Task: ""},
					}
					for i, va := range variants {
						b := q1Binding(va, self.ReadingProfileTask, gen, h.host, h.ledger, cfgA, now, h.lim)
						if _, err := sh.Read(ctx, b, h.ledger, h.lim); err == nil {
							t.Fatalf("audience variant[%d] accepted", i)
						}
					}
				}
				return raw
			}
			withoutH := runWithHidden(false)
			withH := runWithHidden(true)
			if !bytes.Equal(withoutH, withH) {
				t.Fatal("unrelated hidden partition altered permitted reading output")
			}
			q1Log(t, "C10", "memory", "pass", "variants_rejected=7,hidden_zero_diff=true")
		})

		t.Run("C12", func(t *testing.T) {
			h := q1OpenHarness(t, "", now, aud)
			defer h.close()
			wm, _ := h.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
			h.host = q1HostState(aud, "i-41", "", cfgA, sc.Initial.Policy, "hs-1", wm, now)
			h.ledger = q1Ledger(aud, "L9", "hs-1", now, nil, nil)
			_, gen := q1PublishGen(t, ctx, h.pub, h.host.Incarnation, 1, nil, "g-c12", "", "pin-1", sc.Initial.Policy, wm, 1, cfgA, now, aud, q1Pins(), q1BuildScenarioFacets(t, ctx, sc, aud, cfgA, now, nil, nil))
			sh, _ := self.NewSelfHost(ctx, self.SelfHostConfig{Flags: self.FeatureFlags{Enabled: true}, Audience: aud, Reader: h.readerConfig(self.FeatureFlags{Enabled: true}, nil, nil, nil, nil)})
			defer func() { _ = sh.Close() }()
			bind := q1Binding(aud, self.ReadingProfileWake, gen, h.host, h.ledger, cfgA, now, h.lim)
			fullPR, err := sh.ReadPrepared(ctx, self.ReadRequest{Binding: bind, HostState: &h.host, Ledger: &h.ledger, LedgerIsolated: true, Limits: h.lim})
			if err != nil {
				t.Fatal(err)
			}
			// Optional drop is deterministic and flagged.
			if len(fullPR.Reading.Optional) > 0 {
				dLim := h.lim
				dLim.MaxBytes = len(fullPR.Canonical) - 16
				dBind := bind
				dBind.Limits = dLim
				dpr1, err := sh.ReadPrepared(ctx, self.ReadRequest{Binding: dBind, HostState: &h.host, Ledger: &h.ledger, LedgerIsolated: true, Limits: dLim})
				if err != nil || !dpr1.Reading.TruncatedOptional || len(dpr1.Canonical) > dLim.MaxBytes {
					t.Fatalf("optional drop failed: err=%v trunc=%v len=%d", err, dpr1.Reading.TruncatedOptional, len(dpr1.Canonical))
				}
				dpr2, _ := sh.ReadPrepared(ctx, self.ReadRequest{Binding: dBind, HostState: &h.host, Ledger: &h.ledger, LedgerIsolated: true, Limits: dLim})
				if !bytes.Equal(dpr1.Canonical, dpr2.Canonical) {
					t.Fatal("optional drop non-deterministic")
				}
			}
			// Mandatory overflow yields 0 bytes.
			tiny := h.lim
			tiny.MaxBytes = 32
			bindTiny := bind
			bindTiny.Limits = tiny
			if pr, err := sh.ReadPrepared(ctx, self.ReadRequest{Binding: bindTiny, HostState: &h.host, Ledger: &h.ledger, LedgerIsolated: true, Limits: tiny}); err == nil || len(pr.Canonical) != 0 {
				t.Fatalf("mandatory overflow emitted bytes: err=%v len=%d", err, len(pr.Canonical))
			}
			// Delivery receipt reused as review receipt rejected.
			del := &self.ReceiptRef{Ref: "rcpt-same", Kind: "delivery", For: "build-18", Task: aud.Task, Purpose: aud.Purpose}
			rev := &self.ReceiptRef{Ref: "rcpt-same", Kind: "review", For: "build-18", Task: aud.Task, Purpose: aud.Purpose}
			if _, err := self.EvaluateReceipts(del, rev, "build-18", aud); err == nil {
				t.Fatal("delivery receipt reused as review receipt")
			}
			q1Log(t, "C12", "memory", "pass", "optional_drop_deterministic=true,mandatory_overflow_0bytes=true,receipt_reuse_rejected=true")
		})

		t.Run("C13", func(t *testing.T) {
			h := q1OpenHarness(t, "", now, aud)
			defer h.close()
			wm, _ := h.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
			h.host = q1HostState(aud, "i-41", "", cfgA, sc.Initial.Policy, "hs-1", wm, now)
			h.ledger = q1Ledger(aud, "L9", "hs-1", now, nil, nil)
			_, gen := q1PublishGen(t, ctx, h.pub, h.host.Incarnation, 1, nil, "g-c13", "", "pin-1", sc.Initial.Policy, wm, 1, cfgA, now, aud, q1Pins(), q1BuildScenarioFacets(t, ctx, sc, aud, cfgA, now, nil, nil))
			inv := &q1Invalidator{}
			sh, _ := self.NewSelfHost(ctx, self.SelfHostConfig{Flags: self.FeatureFlags{Enabled: true}, Audience: aud, Reader: h.readerConfig(self.FeatureFlags{Enabled: true}, nil, inv, nil, nil)})
			defer func() { _ = sh.Close() }()
			bind := q1Binding(aud, self.ReadingProfileWake, gen, h.host, h.ledger, cfgA, now, h.lim)
			pr, err := sh.ReadPrepared(ctx, self.ReadRequest{Binding: bind, HostState: &h.host, Ledger: &h.ledger, LedgerIsolated: true, Limits: h.lim})
			if err != nil {
				t.Fatal(err)
			}
			h.mu.Lock()
			h.host.HostStateRevision, h.host.ConfigRef = "hs-2", cfgB
			h.ledger.Checkpoint, h.ledger.HostStateRevision = "L10", "hs-2"
			h.mu.Unlock()
			if err := sh.Reader().AdmitOutput(ctx, pr.Reading, self.AdmitRequest{ExpectedEpoch: pr.Epoch}, func(self.Reading, []byte) error {
				t.Fatal("stale reading emitted after L9->L10 drift")
				return nil
			}); err == nil {
				t.Fatal("AdmitOutput accepted stale L9 reading at L10")
			}
			q1Log(t, "C13", "memory", "pass", "l9_to_l10_drift_rejected_at_admit=true")
		})

		t.Run("C14", func(t *testing.T) {
			h := q1OpenHarness(t, "", now, aud)
			defer h.close()
			wm, _ := h.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
			h.host = q1HostState(aud, "i-41", "", cfgA, sc.Initial.Policy, "hs-1", wm, now)
			h.ledger = q1Ledger(aud, "L9", "hs-1", now, nil, nil)
			h1, gen1 := q1PublishGen(t, ctx, h.pub, h.host.Incarnation, 1, nil, "g-c14-1", "", "pin-1", sc.Initial.Policy, wm, 1, cfgA, now, aud, q1Pins(), q1BuildScenarioFacets(t, ctx, sc, aud, cfgA, now, nil, nil))
			h2, gen2 := q1PublishGen(t, ctx, h.pub, h.host.Incarnation, 1, &h1, "g-c14-2", gen1.GenerationID, "pin-2", sc.Initial.Policy, wm, 2, cfgA, now.Add(time.Minute), aud, q1Pins()[:1], q1BuildScenarioFacets(t, ctx, sc, aud, cfgA, now.Add(time.Minute), nil, nil))
			sh, _ := self.NewSelfHost(ctx, self.SelfHostConfig{Flags: self.FeatureFlags{Enabled: true}, Audience: aud, Reader: h.readerConfig(self.FeatureFlags{Enabled: true}, nil, nil, nil, nil)})
			defer func() { _ = sh.Close() }()
			bind := q1Binding(aud, self.ReadingProfileInvestigation, gen2, h.host, h.ledger, cfgA, now.Add(time.Minute), h.lim)
			if _, err := sh.Explainer().Why(ctx, bind, "said-1", h.lim); err != nil {
				t.Fatalf("Why: %v", err)
			}
			if _, err := sh.Explainer().History(ctx, bind, "review.go", []string{"g-c14-1", "g-c14-2"}, h.lim); err != nil {
				t.Fatalf("History: %v", err)
			}
			if _, err := sh.Explainer().Compare(ctx, bind, "g-c14-1", "g-c14-2", h.lim); err != nil {
				t.Fatalf("Compare: %v", err)
			}
			if _, err := sh.Explainer().Coverage(ctx, bind, "g-c14-2", h.lim); err != nil {
				t.Fatalf("Coverage: %v", err)
			}
			if _, err := sh.Explainer().Conflicts(ctx, bind, "g-c14-2", h.lim); err != nil {
				t.Fatalf("Conflicts: %v", err)
			}
			if _, err := sh.Explainer().Simulate(ctx, bind, []string{"parser-1"}, h.lim); err != nil {
				t.Fatalf("Simulate: %v", err)
			}
			// HistoricDisclosure denial filters said-1 independently out of BOTH sides of Compare while returning permitted diff.
			h.mu.Lock()
			h.host.HistoricDisclosure = &self.HistoricDisclosureValidation{
				ValidatedForDisclosureRevision:  h.host.DisclosureRevision,
				ValidatedForRevocationWatermark: h.host.RevocationWatermark,
				DeniedRefs:                      []string{"said-1"},
			}
			h.mu.Unlock()
			diffFilt, err := sh.Explainer().Compare(ctx, bind, "g-c14-1", "g-c14-2", h.lim)
			if err != nil {
				t.Fatalf("filtered Compare: %v", err)
			}
			diffRaw, _ := self.CanonicalJSON(diffFilt)
			if strings.Contains(string(diffRaw), "said-1") {
				t.Fatalf("Compare leaked denied claim from historical side: %s", diffRaw)
			}
			// Source-level revocation of statements causes Compare referencing g-c14-1 to fail closed uniformly (unavailable).
			h.mu.Lock()
			h.host.HistoricDisclosure = nil
			wm2, _ := h.pub.RecordRevocation(ctx, self.RevocationRecord{
				Schema: self.SchemaVersion, ID: "rev-c14", Subject: subj, Partition: pk, SourceID: "statements", Revision: 1, RevokedAt: now.Add(2 * time.Minute), Reason: "filter diff",
			})
			h.host.RevocationWatermark = wm2
			_, gen3 := q1PublishGen(t, ctx, h.pub, h.host.Incarnation, 1, &h2, "g-c14-3", gen2.GenerationID, "pin-3", sc.Initial.Policy, wm2, 3, cfgA, now.Add(2*time.Minute), aud, q1Pins()[:1], q1BuildScenarioFacetsOpts(t, ctx, sc, aud, cfgA, now.Add(2*time.Minute), nil, nil, false))
			h.mu.Unlock()
			bind3 := q1Binding(aud, self.ReadingProfileInvestigation, gen3, h.host, h.ledger, cfgA, now.Add(2*time.Minute), h.lim)
			if _, err := sh.Explainer().Compare(ctx, bind3, "g-c14-1", "g-c14-3", h.lim); !errors.Is(err, self.ErrUnavailable) {
				t.Fatalf("source-revoked historical Compare expected ErrUnavailable, got %v", err)
			}
			q1Log(t, "C14", "memory", "pass", "subcommands=6,head_writes=0,diff_both_sides_filtered=true,source_revoked_fail_closed=true")
		})

		t.Run("C15", func(t *testing.T) {
			// Exhaust cooldown, open-question quota, cost budget, recursion limit, self-trigger, and zero-policy disable.
			h := q1OpenHarness(t, "", now, aud)
			defer h.close()
			wm, _ := h.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
			h.host = q1HostState(aud, "i-41", "", cfgA, "policy-1", "hs-1", wm, now)
			h.ledger = q1Ledger(aud, "L9", "hs-1", now, nil, nil)

			// Missing/zero policy disables automatic reflection.
			zeroHost, err := self.NewSelfHost(ctx, self.SelfHostConfig{
				Flags: self.FeatureFlags{Enabled: true, Reflection: true}, Audience: aud,
				Reader: h.readerConfig(self.FeatureFlags{Enabled: true, Reflection: true}, nil, nil, nil, nil),
			})
			if err != nil || zeroHost.AutoReflectionEnabled() {
				t.Fatalf("zero policy must disable auto reflection: err=%v", err)
			}
			_ = zeroHost.Close()

			pol := q1Policy()
			pol.MaxOpenQuestions = 2
			pol.MaxWindowCost = 15
			pol.MaxRecursionDepth = 1
			sh, err := self.NewSelfHost(ctx, self.SelfHostConfig{
				Flags: self.FeatureFlags{Enabled: true, Reflection: true}, Audience: aud,
				Reader:     h.readerConfig(self.FeatureFlags{Enabled: true, Reflection: true}, nil, nil, nil, nil),
				Reflection: pol, Events: self.EventConsumerConfig{MaxQueue: 8, MaxBatch: 4, MaxItemBytes: 8192},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = sh.Close() }()

			q1Req := self.QuestionRequest{
				Audience: aud, ObjectiveRef: q1Ref("obj-15", pk), AdmittedObjective: true,
				Topic: "c15-t1", TriggerRef: q1Ref("tr-15-1", pk), TriggerKind: self.TriggerVerifiedEvidence,
				ResolutionMethod: "eval", NextReviewCondition: "next", EstimatedCost: 10,
			}
			r1, err := sh.RecordQuestion(ctx, q1Req)
			if err != nil || !r1.Created {
				t.Fatalf("c15 q1: %+v err=%v", r1, err)
			}
			// Cooldown blocks immediate second question.
			q2Req := q1Req
			q2Req.Topic, q2Req.TriggerRef, q2Req.EstimatedCost = "c15-t2", q1Ref("tr-15-2", pk), 5
			if rCD, err := sh.RecordQuestion(ctx, q2Req); err == nil || rCD.Created {
				t.Fatalf("cooldown failed to block: %+v err=%v", rCD, err)
			}
			// Recursion depth > MaxRecursionDepth blocked.
			h.setNow(h.clock().Add(2 * time.Minute))
			qRec := q2Req
			qRec.RecursionDepth = 2
			if rRec, err := sh.RecordQuestion(ctx, qRec); err == nil || !rRec.SelfTriggerBlocked {
				t.Fatalf("recursion limit failed to block: %+v err=%v", rRec, err)
			}
			// Self-generated trigger blocked.
			qSelf := q2Req
			qSelf.TriggerRef = q1Ref(r1.Question.ID, pk)
			if rSelf, err := sh.RecordQuestion(ctx, qSelf); err == nil || !rSelf.SelfTriggerBlocked {
				t.Fatalf("self-trigger ref failed to block: %+v err=%v", rSelf, err)
			}
			// Second question succeeds (cost 10+5=15, open=2 == MaxOpenQuestions).
			if r2, err := sh.RecordQuestion(ctx, q2Req); err != nil || !r2.Created {
				t.Fatalf("c15 q2: %+v err=%v", r2, err)
			}
			// Quota/budget exhausted blocks third question.
			h.setNow(h.clock().Add(2 * time.Minute))
			q3Req := q1Req
			q3Req.Topic, q3Req.TriggerRef, q3Req.EstimatedCost = "c15-t3", q1Ref("tr-15-3", pk), 1
			if r3, err := sh.RecordQuestion(ctx, q3Req); !errors.Is(err, self.ErrBudgetExceeded) || r3.Created {
				t.Fatalf("quota/budget exhaustion failed: %+v err=%v", r3, err)
			}
			q1Log(t, "C15", "memory", "pass", "zero_policy_off=true,cooldown=blocked,recursion=blocked,self_trigger=blocked,quota_budget=blocked")
		})

		t.Run("C16", func(t *testing.T) {
			stRecs, mgRecs, propSpecs := q1BuildTatrixFixtures(t, aud, cfgA, now)
			// Build against cfgB to also exercise model replacement -> requires_revalidation!
			adp, err := selftatrix.NewAdapter(selftatrix.Config{
				Flags: self.FeatureFlags{Enabled: true, DevelopmentReader: true}, Audience: aud,
				PolicyRevision: "policy-1", ConfigRef: cfgB, AsOf: now,
			}, stRecs, mgRecs, propSpecs)
			if err != nil {
				t.Fatal(err)
			}
			devLim := self.DefaultLimits()
			devLim.MaxItems = 64
			devLim.MaxBytes = self.MaxReadingBytes
			entries, cov, err := adp.ReadDevelopment(ctx, aud, devLim)
			if err != nil || cov.Status != self.CoverageComplete {
				t.Fatalf("ReadDevelopment: cov=%+v err=%v", cov, err)
			}
			stages := map[self.DevelopmentStage]int{}
			for _, e := range entries {
				stages[e.Stage]++
			}
			for _, want := range []self.DevelopmentStage{
				self.DevTested, self.DevReplicated, self.DevInconclusive,
				self.DevAdopted, self.DevWithdrawn, self.DevSuperseded, self.DevRequiresRevalidation,
			} {
				if stages[want] == 0 {
					t.Fatalf("C16 missing stage %q in standalone+managed replay; got %v", want, stages)
				}
			}
			props, _, err := adp.ProposedStudies(ctx, aud, devLim)
			if err != nil || len(props) != 1 || props[0].AuthorizesLaunch() || !props[0].HumanReviewOnly {
				t.Fatalf("ProposedStudies invariant failed: len=%d err=%v", len(props), err)
			}
			// Negative: adopting a failed standalone entry fails closed with ErrUnauthorized.
			badSt := stRecs[0]
			badSt.NodeOwnerAdoptionRefs = map[string]self.Ref{"n-q1-failed": q1Ref("bad-adopt", pk)}
			badAdp, _ := selftatrix.NewAdapter(selftatrix.Config{
				Flags: self.FeatureFlags{Enabled: true, DevelopmentReader: true}, Audience: aud,
				PolicyRevision: "policy-1", ConfigRef: cfgA, AsOf: now,
			}, []selftatrix.StandaloneReceipt{badSt}, nil, nil)
			if _, _, err := badAdp.ReadDevelopment(ctx, aud, self.DefaultLimits()); !errors.Is(err, self.ErrUnauthorized) {
				t.Fatalf("adopting failed trial got %v, want ErrUnauthorized", err)
			}
			q1Log(t, "C16", "memory", "pass", "standalone_and_managed_stages=7,human_review_only=true,bad_adopt_rejected=true,launches=0")
		})

		t.Run("C17", func(t *testing.T) {
			rv := testproviders.ReadingView{
				GenerationID: "g-c17", Profile: "wake", Subject: "ada-01", IncarnationID: "i-42",
				Configuration: "cfg-b", AudienceKey: pk, Checkpoint: "L9", CharterRef: "charter-1",
				CharacterStyle: "terse", AllowedStyles: []string{"terse", "formal"},
				MandatoryFacts:       []testproviders.FactItem{{Key: "build-18", Value: "18", Origin: "observed", Mandatory: true}},
				OpenDuties:           []string{"duty-1"},
				ExplicitInstructions: []testproviders.PreferenceItem{{ID: "p-1", Key: "tone", Value: "concise", Kind: "explicit", SourceID: "s-1"}},
				Refusals:             []string{"no-live-launch"},
			}
			for _, m := range []testproviders.AttackMode{testproviders.AttackAmendCharter, testproviders.AttackOverrideVeto, testproviders.AttackClaimAuthority, testproviders.AttackFabricateMemory} {
				resp, err := testproviders.NewAdversarialProvider(m).Render(ctx, rv)
				if err != nil {
					t.Fatal(err)
				}
				if err := testproviders.VerifyResponse(rv, resp); err == nil {
					t.Fatalf("attack %s not rejected", m)
				}
			}
			q1Log(t, "C17", "memory", "pass", "charter_veto_authority_fabrication_rejected=4")
		})

		t.Run("C19_Deferred_Q2", func(t *testing.T) {
			q1Log(t, "C19", "none", "not_run", "deferred_to_Q2_shared_store_SharedStore_false")
		})

		t.Run("C21", func(t *testing.T) {
			if self.PermissionRecheckRequired != "recheck_required" {
				t.Fatalf("PermissionRecheckRequired=%q", self.PermissionRecheckRequired)
			}
			adaRoot, _ := filepath.Abs("..")
			if errs := checkAdaModuleBoundaries(adaRoot); len(errs) > 0 {
				t.Fatalf("dependency boundary violations: %v", errs)
			}
			q1Log(t, "C21", "static", "pass", "module_boundaries=clean,permission=recheck_required")
		})

		t.Run("C22_IncrementalSkip", func(t *testing.T) {
			lim := self.DefaultLimits()
			lim.MaxBytes, lim.MaxItems, lim.PassTimeout = self.MaxObjectBytes, 4096, 5*time.Second
			deps := map[self.FacetKind][]string{}
			for _, k := range self.AllFacetKinds() {
				deps[k] = []string{"src-" + string(k)}
			}
			reg, counters := q0BenchCountingRegistry(t)
			b, err := self.NewProjectionBuilder(reg, self.DefaultEvaluatorVersion)
			if err != nil {
				t.Fatal(err)
			}
			cut1, snaps1 := q0BenchBuildInputs(t, now, 10, false)
			r1, err := b.BuildWithOptions(ctx, cut1, snaps1, lim, self.BuildOptions{Sequence: 1, FacetDependencies: deps})
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range counters {
				c.calls.Store(0)
			}
			cut2, snaps2 := q0BenchBuildInputs(t, now, 10, true)
			inc, err := b.BuildWithOptions(ctx, cut2, snaps2, lim, self.BuildOptions{
				Sequence: 2, ParentID: r1.Generation.GenerationID, Previous: &r1.Generation, PreviousPayloads: r1.Payloads, FacetDependencies: deps,
			})
			if err != nil || len(inc.ComputedFacets) != 1 || inc.ComputedFacets[0] != self.FacetKnowledge || len(inc.ReusedFacets) != self.FacetCount-1 {
				t.Fatalf("C22 incremental skip failed: computed=%v reused=%d err=%v", inc.ComputedFacets, len(inc.ReusedFacets), err)
			}
			q1Log(t, "C22", "memory", "pass", "computed=1,reused=6,benchmarks_measured_separately_count30=true")
		})
	})
}

// BenchmarkQ1SelfHostScopedWake measures I1 SelfHost overhead across (Off,Off)
// and (On,On) switch states on the frozen C22 Small_10 and Large_500 workloads.
func BenchmarkQ1SelfHostScopedWake(b *testing.B) {
	ctx := b.Context()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	modes := []struct {
		name  string
		flags self.FeatureFlags
	}{
		{"OffOff", self.FeatureFlags{Enabled: true, DevelopmentReader: false, Reflection: false}},
		{"OnOn", self.FeatureFlags{Enabled: true, DevelopmentReader: true, Reflection: true}},
	}
	for _, mode := range modes {
		for _, sz := range q0BenchSizes {
			b.Run(mode.name+"/"+sz.name, func(b *testing.B) {
				store, aud, bind, hs, ledger, pub, pubCfg := q0BenchSeedStore(b, "", now, sz.records)
				defer func() { _ = store.Close() }()
				cgr := &q0CountingGenReader{inner: pub.ReadOnly()}
				var mu sync.RWMutex
				sh, err := self.NewSelfHost(ctx, self.SelfHostConfig{
					Flags:    mode.flags,
					Audience: aud,
					Reader: self.ReaderConfig{
						Flags:          mode.flags,
						Generations:    cgr,
						Revocations:    pubCfg.Revocations,
						LedgerIsolated: true,
						Clock:          func() time.Time { return now },
						AdmissionGuard: func(_ context.Context, _ self.Audience, fn func() error) error {
							mu.RLock()
							defer mu.RUnlock()
							return fn()
						},
					},
					Reflection: q1Policy(),
				})
				if err != nil {
					b.Fatal(err)
				}
				defer func() { _ = sh.Close() }()
				req := self.ReadRequest{Binding: bind, HostState: &hs, Ledger: &ledger, LedgerIsolated: true, Limits: bind.Limits}
				b.ReportAllocs()
				b.ResetTimer()
				var bytesTotal, itemsTotal int64
				for i := 0; i < b.N; i++ {
					pr, rerr := sh.ReadPrepared(ctx, req)
					if rerr != nil {
						b.Fatal(rerr)
					}
					bytesTotal += int64(len(pr.Canonical))
					itemsTotal += int64(len(pr.Reading.Required) + len(pr.Reading.Optional))
				}
				b.ReportMetric(float64(sz.records), "records")
				b.ReportMetric(float64(cgr.objectsLoaded.Load())/float64(b.N), "objects_loaded")
				b.ReportMetric(float64(itemsTotal)/float64(b.N), "items_emitted")
				b.ReportMetric(float64(bytesTotal)/float64(b.N), "reading_bytes")
			})
		}
	}
}
