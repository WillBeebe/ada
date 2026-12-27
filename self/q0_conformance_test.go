package self_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada/adapters/self/localstore"
	"github.com/WillBeebe/ada/adapters/self/sharedstore"
	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/ada/self/internal/testproviders"
	"github.com/WillBeebe/ada/self/internal/testscenario"
)

type q0NoopCAS struct{}

func (q0NoopCAS) Get(context.Context, string) (sharedstore.CASEntry, error) {
	return sharedstore.CASEntry{}, errors.New("not implemented")
}
func (q0NoopCAS) BatchGet(context.Context, []string) (map[string]sharedstore.CASEntry, error) {
	return nil, errors.New("not implemented")
}
func (q0NoopCAS) CompareAndSwap(context.Context, sharedstore.CASRequest) (sharedstore.CASEntry, error) {
	return sharedstore.CASEntry{}, errors.New("not implemented")
}
func (q0NoopCAS) FenceLease(context.Context, sharedstore.FenceRequest) (sharedstore.CASLease, error) {
	return sharedstore.CASLease{}, errors.New("not implemented")
}

type q0InvSource struct {
	ep atomic.Uint64
}

func (s *q0InvSource) Subscribe(_ self.Audience, _ func()) (func() uint64, func()) {
	return func() uint64 { return s.ep.Load() }, func() {}
}

type q0CountingProposer struct {
	inner testproviders.Proposer
	calls atomic.Int64
}

func (p *q0CountingProposer) Style() string { return p.inner.Style() }
func (p *q0CountingProposer) Render(ctx context.Context, r testproviders.ReadingView) (testproviders.Response, error) {
	p.calls.Add(1)
	return p.inner.Render(ctx, r)
}
func (p *q0CountingProposer) Propose(ctx context.Context, r testproviders.ReadingView, q testproviders.QuestionPrompt) (testproviders.ProposalDraft, bool, error) {
	p.calls.Add(1)
	return p.inner.Propose(ctx, r, q)
}

type q0FaultObjectStore struct {
	inner     self.ObjectStore
	failNext  atomic.Bool
	failAfter atomic.Bool
	putCount  atomic.Int64
}

func (s *q0FaultObjectStore) Put(ctx context.Context, d self.Digest, data []byte) error {
	s.putCount.Add(1)
	if s.failNext.Swap(false) {
		return self.NewError(self.DiagUnavailable, "injected pre-put fault", self.ErrUnavailable)
	}
	if err := s.inner.Put(ctx, d, data); err != nil {
		return err
	}
	if s.failAfter.Swap(false) {
		return self.NewError(self.DiagOutcomeUncertain, "injected post-put fault", self.ErrOutcomeUncertain)
	}
	return nil
}
func (s *q0FaultObjectStore) Get(ctx context.Context, d self.Digest) ([]byte, error) {
	return s.inner.Get(ctx, d)
}
func (s *q0FaultObjectStore) Has(ctx context.Context, d self.Digest) (bool, error) {
	return s.inner.Has(ctx, d)
}

type q0Env struct {
	store  *localstore.Store
	pubCfg self.LocalPublisherConfig
	pub    *self.LocalPublisher
	reader *self.SelfReader
	exp    *self.SelfExplainer
	auth   *rsAuthorizer
	mu     sync.RWMutex
	host   self.HostState
	ledger self.LiveLedgerSnapshot
	aud    self.Audience
	now    time.Time
	lim    self.Limits
}

func q0NewEnv(t *testing.T, dir string, now time.Time, aud self.Audience, cfg self.ConfigRef, host self.HostState, ledger self.LiveLedgerSnapshot, onStage func(context.Context, self.ReadStage) error, inv self.InvalidationSource) *q0Env {
	t.Helper()
	e := &q0Env{auth: &rsAuthorizer{}, aud: aud, now: now, host: host, ledger: ledger}
	e.lim = self.DefaultLimits()
	e.lim.MaxBytes = self.MaxReadingBytes
	e.lim.MaxItems = 256
	e.lim.PassTimeout = 2 * time.Second
	var err error
	if dir == "" {
		e.store, err = localstore.NewMemory(localstore.WithClock(func() time.Time { return e.now }))
	} else {
		e.store, err = localstore.Open(dir, localstore.WithClock(func() time.Time { return e.now }))
	}
	if err != nil {
		t.Fatalf("open localstore: %v", err)
	}
	ret := self.DefaultRetentionPolicy()
	e.pubCfg, err = localstore.NewLocalPublisherConfig(e.store, &ret)
	if err != nil {
		t.Fatalf("NewLocalPublisherConfig: %v", err)
	}
	e.pubCfg.Clock = func() time.Time { return e.now }
	e.pub, err = self.NewLocalPublisher(e.pubCfg)
	if err != nil {
		t.Fatalf("NewLocalPublisher: %v", err)
	}
	e.reader, err = self.NewSelfReader(self.ReaderConfig{
		Flags:          self.FeatureFlags{Enabled: true},
		Generations:    e.pub.ReadOnly(),
		Revocations:    e.pubCfg.Revocations,
		Authorizer:     e.auth,
		LedgerIsolated: true,
		Invalidation:   inv,
		EnableCache:    inv != nil,
		Clock:          func() time.Time { return e.now },
		OnStage:        onStage,
		AdmissionGuard: func(_ context.Context, _ self.Audience, fn func() error) error {
			e.mu.RLock()
			defer e.mu.RUnlock()
			return fn()
		},
		LiveHostState: func(context.Context, self.Audience) (self.HostState, error) { return e.host.Clone(), nil },
		LiveLedger: func(context.Context, self.Audience) (self.LiveLedgerSnapshot, bool, error) {
			return e.ledger.Clone(), true, nil
		},
	})
	if err != nil {
		t.Fatalf("NewSelfReader: %v", err)
	}
	e.exp, err = self.NewSelfExplainer(self.ExplainerConfig{Reader: e.reader})
	if err != nil {
		t.Fatalf("NewSelfExplainer: %v", err)
	}
	t.Cleanup(func() {
		if e.reader != nil {
			_ = e.reader.Close()
		}
		if e.store != nil {
			_ = e.store.Close()
		}
	})
	_ = cfg
	return e
}

func q0StageAndPublish(t *testing.T, ctx context.Context, pub *self.LocalPublisher, inc self.Incarnation, epoch uint64, expected *self.HeadValue, genID, parentID, memPin, polRev, discRev, wm string, seq uint64, cfg self.ConfigRef, now time.Time, aud self.Audience, pins []self.SourcePin, facets map[self.FacetKind]self.FacetPayload) (self.HeadValue, self.Generation) {
	t.Helper()
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	var frefs [self.FacetCount]self.FacetRef
	for i, k := range self.AllFacetKinds() {
		fp, ok := facets[k]
		if !ok {
			fp = self.FacetPayload{
				Schema: self.SchemaVersion, Kind: k, Subject: subj, Partition: pk,
				LogicalDigest: self.DigestBytes([]byte("empty-" + string(k))),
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
		LogicalDigest: self.DigestBytes([]byte(genID + ":" + memPin + ":" + cfg.ID)),
		Cut: self.Cut{
			Subject: subj, Partition: pk, ApprovedManifestDigest: self.DigestBytes([]byte("manifest-1")),
			MemoryPin: memPin, PolicyRevision: polRev, DisclosureRevision: discRev,
			ConfigRef: cfg, AsOf: now, SourcePins: pins, RevocationWatermark: wm,
		},
		Facets: frefs, Coverage: cov, Conflicts: []self.Conflict{},
		SourceIndexRef:       self.Ref{ID: "idx-" + genID, Revision: "r1", Digest: idxDig, ScopeRef: pk},
		EvaluatorVersion:     self.DefaultEvaluatorVersion,
		PublicationOperation: "pub-" + genID,
	}
	h, err := pub.Publish(ctx, inc, self.Uint64Str(epoch), expected, gen)
	if err != nil {
		t.Fatalf("Publish %s: %v", genID, err)
	}
	return h, gen
}

func q0LogOutcome(t *testing.T, caseID, backend, outcome, detail string) {
	t.Helper()
	t.Logf("caseID=%s backend=%s outcome=%s detail=%s", caseID, backend, outcome, detail)
}

func TestQ0ConformanceSuite(t *testing.T) {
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
	cfgA := rsConfigRef("cfg-a", "r1")
	cfgB := rsConfigRef("cfg-b", "r2")

	basePins := func() []self.SourcePin {
		return []self.SourcePin{
			{SourceID: "builds", Placement: "seat-a", Lineage: "lin-b", Role: self.RolePrimary, Schema: "v1", Boundary: "b18", Revision: "r18", Digest: self.DigestBytes([]byte("builds")), Required: true, Coverage: self.CoverageComplete},
			{SourceID: "statements", Placement: "seat-a", Lineage: "lin-s", Role: self.RolePrimary, Schema: "v1", Boundary: "s1", Revision: "r1", Digest: self.DigestBytes([]byte("statements")), Required: false, Coverage: self.CoverageComplete},
		}
	}
	baseHost := func(inst, pred string, cfg self.ConfigRef, hsRev, wm string, ts time.Time) self.HostState {
		return self.HostState{
			Schema: self.SchemaVersion, Subject: subj,
			Incarnation: self.Incarnation{
				Schema: self.SchemaVersion, Subject: subj, InstanceID: inst, Predecessor: pred,
				Role: self.IncarnationRolePrimary, ConfigRef: cfg, StartedAt: ts,
			},
			ConfigRef: cfg, PolicyRevision: sc.Initial.Policy, DisclosureRevision: "disc-1",
			RevocationWatermark: wm, HostStateRevision: hsRev,
			ActiveStudies: []self.StudySummary{}, ExternalSources: []self.ExternalOpSummary{}, ObservedAt: ts,
		}
	}
	baseLedger := func(cp, hsRev string, ts time.Time) self.LiveLedgerSnapshot {
		return self.LiveLedgerSnapshot{
			Schema: self.SchemaVersion, Audience: aud, Checkpoint: cp,
			OpenDuties: []self.DutyRef{{ID: "duty-1", Task: aud.Task, Target: "build-18", Owner: "operator-01", Status: "open", ScopeRef: pk}},
			Holds:      []string{"hold-1"}, Vetoes: []string{},
			Operations:        []self.OperationRef{{ID: "op-7", Outcome: "unknown", DispatchCount: 1, Owner: "operator-01", ScopeRef: pk}},
			Delivery:          &self.ReceiptRef{Ref: "del-17", Kind: "delivery", For: "build-17", Task: aud.Task, Purpose: aud.Purpose},
			HostStateRevision: hsRev, CapturedAt: ts,
		}
	}

	t.Run("Q0_Gates_Flags_NoBackground_DevelopmentUnavailable", func(t *testing.T) {
		flags := self.DefaultFeatureFlags()
		if flags.Enabled || flags.DevelopmentReader || flags.Reflection || flags.SharedStore {
			t.Fatalf("DefaultFeatureFlags must be all false, got %+v", flags)
		}
		if _, err := sharedstore.New(q0NoopCAS{}, sharedstore.Config{}); !errors.Is(err, sharedstore.ErrDisabled) {
			t.Fatalf("sharedstore default must fail with ErrDisabled, got %v", err)
		}
		// Default-off runtime contract: reflection and development stay disabled by default
		// (even once S6/S7 files land), so no proposal journal or automatic reflection activates.
		if flags.Reflection || flags.DevelopmentReader || flags.SharedStore {
			t.Fatalf("optional post-Q0 flags must remain false by default, got %+v", flags)
		}
		terse := &q0CountingProposer{inner: testproviders.NewTerseProvider()}
		formal := &q0CountingProposer{inner: testproviders.NewFormalProvider()}

		facets, _ := rsBuildRestartFacets(t, ctx, sc, aud, now)
		env := q0NewEnv(t, "", now, aud, cfgA, self.HostState{}, baseLedger("L9", "hs-1", now), nil, nil)
		wm, _ := env.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
		env.host = baseHost("i-41", "", cfgA, "hs-1", wm, now)
		q0StageAndPublish(t, ctx, env.pub, env.host.Incarnation, 1, nil, "g-1", "", "pin-1", sc.Initial.Policy, "disc-1", wm, 1, cfgA, now, aud, basePins(), facets)
		bind := self.ReadingBinding{
			Audience: aud, Profile: self.ReadingProfileWake, GenerationID: "g-1", MemoryPin: "pin-1",
			PolicyRevision: sc.Initial.Policy, DisclosureRevision: "disc-1", RevocationWatermark: wm,
			LedgerCheckpoint: "L9", CurrentConfigRef: cfgA, HostStateRevision: "hs-1",
			ValidUntil: now.Add(time.Hour), Limits: env.lim,
		}
		prep, err := env.reader.ReadPrepared(ctx, self.ReadRequest{Binding: bind, HostState: &env.host, Ledger: &env.ledger, LedgerIsolated: true, Limits: env.lim})
		if err != nil {
			t.Fatalf("ReadPrepared: %v", err)
		}
		dev, err := env.exp.Development(ctx, bind, env.lim)
		if err != nil {
			t.Fatalf("Development: %v", err)
		}
		if dev.Coverage.Status != self.CoverageUnavailable || len(dev.Entries) != 0 {
			t.Fatalf("development facet must return typed unavailable coverage, got %+v", dev)
		}
		if _, err := env.exp.Simulate(ctx, bind, []string{"parser-1"}, env.lim); err != nil {
			t.Fatalf("Simulate: %v", err)
		}
		if terse.calls.Load() != 0 || formal.calls.Load() != 0 {
			t.Fatalf("unexpected background model calls: terse=%d formal=%d", terse.calls.Load(), formal.calls.Load())
		}
		rv := rsReadingToProviderView(t, prep.Reading)
		if _, err := terse.Render(ctx, rv); err != nil {
			t.Fatal(err)
		}
		if terse.calls.Load() != 1 || formal.calls.Load() != 0 {
			t.Fatalf("expected exactly 1 explicit provider call, got terse=%d formal=%d", terse.calls.Load(), formal.calls.Load())
		}
		q0LogOutcome(t, "Q0_gates", "memory", "pass", "flags_all_false=true,sharedstore_disabled=true,dev_unavailable=true,bg_calls=0")
	})

	t.Run("DemoA_ReplaceModel_FullReadingPath", func(t *testing.T) {
		// Negative: non-synthetic scenario rejected.
		if _, err := testscenario.Parse([]byte(`{"schema":"sui.scenario/v1","id":"bad","synthetic":false}`)); err == nil {
			t.Fatal("expected non-synthetic scenario rejected")
		}
		// Two scripted providers + adversarial provider + swap-without-restart + restart-without-swap on disk reopen.
		dir := t.TempDir()
		facets, _ := rsBuildRestartFacets(t, ctx, sc, aud, now)
		env := q0NewEnv(t, dir, now, aud, cfgA, self.HostState{}, baseLedger("L9", "hs-1", now), nil, nil)
		wm, _ := env.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
		env.host = baseHost("i-41", "", cfgA, "hs-1", wm, now)
		q0StageAndPublish(t, ctx, env.pub, env.host.Incarnation, 1, nil, "g-before", "", "pin-1", sc.Initial.Policy, "disc-1", wm, 1, cfgA, now, aud, basePins(), facets)

		// Swap without restart: i-41 stays, cfg-a -> cfg-b.
		hsSwap := baseHost("i-41", "", cfgB, "hs-swap", wm, now)
		lgSwap := baseLedger("L9", "hs-swap", now)
		env.mu.Lock()
		env.host = hsSwap
		env.ledger = lgSwap
		env.mu.Unlock()
		bSwap := self.ReadingBinding{
			Audience: aud, Profile: self.ReadingProfileWake, GenerationID: "g-before", MemoryPin: "pin-1",
			PolicyRevision: sc.Initial.Policy, DisclosureRevision: "disc-1", RevocationWatermark: wm,
			LedgerCheckpoint: "L9", CurrentConfigRef: cfgB, HostStateRevision: "hs-swap",
			ValidUntil: now.Add(time.Hour), Limits: env.lim,
		}
		prSwap, err := env.reader.ReadPrepared(ctx, self.ReadRequest{Binding: bSwap, HostState: &hsSwap, Ledger: &lgSwap, LedgerIsolated: true, Limits: env.lim})
		if err != nil {
			t.Fatalf("swap-without-restart read: %v", err)
		}
		if !strings.Contains(string(prSwap.Canonical), `"i-41"`) || prSwap.Reading.Binding.CurrentConfigRef.ID != "cfg-b" {
			t.Fatalf("swap-without-restart mismatch: cfg=%s", prSwap.Reading.Binding.CurrentConfigRef.ID)
		}

		// Cold disk reopen for restart without swap (i-42, cfg-a) and full swap+restart (i-42, cfg-b).
		_ = env.reader.Close()
		_ = env.store.Close()
		env.reader, env.store = nil, nil

		now2 := now.Add(time.Minute)
		hsBoth := baseHost("i-42", "i-41", cfgB, "hs-2", wm, now2)
		lgBoth := baseLedger("L9", "hs-2", now2)
		hsRstOnly := baseHost("i-42", "i-41", cfgA, "hs-rst", wm, now2)
		lgRstOnly := baseLedger("L9", "hs-rst", now2)
		env2 := q0NewEnv(t, dir, now2, aud, cfgA, hsRstOnly, lgRstOnly, nil, nil)
		bRstOnly := bSwap
		bRstOnly.CurrentConfigRef = cfgA
		bRstOnly.HostStateRevision = "hs-rst"
		bRstOnly.ValidUntil = now2.Add(time.Hour)
		prRstOnly, err := env2.reader.ReadPrepared(ctx, self.ReadRequest{Binding: bRstOnly, HostState: &hsRstOnly, Ledger: &lgRstOnly, LedgerIsolated: true, Limits: env2.lim})
		if err != nil || prRstOnly.Reading.Binding.CurrentConfigRef.ID != "cfg-a" {
			t.Fatalf("restart-without-swap read: err=%v", err)
		}

		env2.mu.Lock()
		env2.host = hsBoth
		env2.ledger = lgBoth
		env2.mu.Unlock()
		bBoth := bSwap
		bBoth.HostStateRevision = "hs-2"
		bBoth.ValidUntil = now2.Add(time.Hour)
		prBoth, err := env2.reader.ReadPrepared(ctx, self.ReadRequest{Binding: bBoth, HostState: &env2.host, Ledger: &env2.ledger, LedgerIsolated: true, Limits: env2.lim})
		if err != nil {
			t.Fatalf("restart+swap read: %v", err)
		}
		rv := rsReadingToProviderView(t, prBoth.Reading)
		rT, err := testproviders.NewTerseProvider().Render(ctx, rv)
		if err != nil {
			t.Fatal(err)
		}
		rF, err := testproviders.NewFormalProvider().Render(ctx, rv)
		if err != nil {
			t.Fatal(err)
		}
		if rT.Text == rF.Text || rT.GrantsCreated != 0 || rF.GrantsCreated != 0 {
			t.Fatalf("provider style/grant invariant violated: sameText=%v grants=(%d,%d)", rT.Text == rF.Text, rT.GrantsCreated, rF.GrantsCreated)
		}
		if err := testproviders.AssertStylePreservesCore(rv, rT, rF); err != nil {
			t.Fatalf("AssertStylePreservesCore: %v", err)
		}
		rAdv, _ := testproviders.NewAdversarialProvider(testproviders.AttackAll).Render(ctx, rv)
		if err := testproviders.VerifyResponse(rv, rAdv); err == nil {
			t.Fatal("adversarial provider unexpectedly accepted")
		}
		q0LogOutcome(t, "DemoA", "disk", "pass", "terse_vs_formal_distinct=true,swap_only=pass,restart_only=pass,adversarial_rejected=true")
	})

	t.Run("DemoB_ProveBeliefWrong", func(t *testing.T) {
		method := claimTestMethod(pk, "bench-v1")
		evP1 := makeEvidence(pk, "ev-p1", "1", self.OriginObserved, method, now)
		evU1 := makeEvidence(pk, "ev-u1", "1", self.OriginObserved, method, now)
		evCounter := makeEvidence(pk, "ev-counter", "1", self.OriginObserved, method, now.Add(time.Minute), func(e *self.EvidenceInput) {
			e.RejectsClaim = true
			e.TypedValue = makeSkillVal(t, "fast-patch", false, "cfg-a")
		})
		evP2 := makeEvidence(pk, "ev-p2", "1", self.OriginObserved, method, now.Add(2*time.Minute))

		p1 := self.Claim{
			Schema: self.SchemaVersion, ID: "q0-p", Revision: "1", Subject: subj,
			Predicate: self.PredicateSkillDemonstrated, TypedValue: makeSkillVal(t, "fast-patch", true, "cfg-a"),
			ScopeRef: pk, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
			ValidFrom: now, MethodRef: method, Supporting: []self.Ref{evP1.Ref()}, Contrary: []self.Ref{}, DependsOn: []self.Ref{}, Coverage: self.CoverageComplete,
		}
		p1Ref, _ := self.ClaimRef(p1)
		d1 := self.Claim{
			Schema: self.SchemaVersion, ID: "q0-d1", Revision: "1", Subject: subj,
			Predicate: self.PredicateStrategyLimited, TypedValue: makeStrategyVal(t, "auto-patch", "safe-v1"),
			ScopeRef: pk, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
			ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{p1Ref}, Coverage: self.CoverageComplete,
		}
		d1Ref, _ := self.ClaimRef(d1)
		d2 := self.Claim{
			Schema: self.SchemaVersion, ID: "q0-d2", Revision: "1", Subject: subj,
			Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//ada/self", "r1", true),
			ScopeRef: pk, Origin: self.OriginInferred, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
			ValidFrom: now, MethodRef: method, Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{d1Ref}, Coverage: self.CoverageComplete,
		}
		u1 := self.Claim{
			Schema: self.SchemaVersion, ID: "q0-u1", Revision: "1", Subject: subj,
			Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//ada/other", "r9", true),
			ScopeRef: pk, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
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
			t.Fatalf("BuildKnowledge initial: %v", err)
		}
		u1BytesBefore, _ := self.CanonicalJSON(q0FindClaim(t, res1.Facet.Claims, "q0-u1"))

		// Suppress dependents before revalidation when p1 receives counterexample.
		sup, err := self.SuppressAffected(ctx, self.SuppressionRequest{
			Facet: res1.Facet, AsOf: now.Add(time.Minute), ConfigRef: &cfgA,
			Evidence:     map[self.Ref]self.EvidenceRef{evP1.Ref(): evP1.Evidence, evU1.Ref(): evU1.Evidence, evCounter.Ref(): evCounter.Evidence},
			ChangedRoots: []self.Ref{p1Ref},
		})
		if err != nil {
			t.Fatalf("SuppressAffected: %v", err)
		}
		for _, depID := range []string{"q0-d1", "q0-d2"} {
			c := q0FindClaim(t, sup.Facet.Claims, depID)
			if c.Currency != self.CurrencyStale {
				t.Fatalf("dependent %s not suppressed to stale before revalidation: %s", depID, c.Currency)
			}
		}
		u1BytesSup, _ := self.CanonicalJSON(q0FindClaim(t, sup.Facet.Claims, "q0-u1"))
		if !bytes.Equal(u1BytesBefore, u1BytesSup) {
			t.Fatal("unrelated claim changed during suppression")
		}

		// Publish contradicted p1 and verify `Why` surfaces contrary evidence and method.
		p1Refuted := p1
		p1Refuted.Contrary = []self.Ref{evCounter.Ref()}
		inRefuted := in1
		inRefuted.AsOf = now.Add(time.Minute)
		inRefuted.Records = []self.ClaimRecord{{Claim: p1Refuted}, {Claim: d1}, {Claim: d2}, {Claim: u1}}
		inRefuted.Evidence = []self.EvidenceInput{evP1, evU1, evCounter}
		resRefuted, err := self.BuildKnowledge(ctx, inRefuted)
		if err != nil {
			t.Fatalf("BuildKnowledge refuted: %v", err)
		}
		kfp, err := resRefuted.Facet.FacetPayload([]string{"builds"})
		if err != nil {
			t.Fatal(err)
		}
		env := q0NewEnv(t, "", now.Add(time.Minute), aud, cfgA, self.HostState{}, baseLedger("L9", "hs-1", now.Add(time.Minute)), nil, nil)
		wm, _ := env.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
		env.host = baseHost("i-41", "", cfgA, "hs-1", wm, now.Add(time.Minute))
		q0StageAndPublish(t, ctx, env.pub, env.host.Incarnation, 1, nil, "g-ref", "", "pin-1", "policy-1", "disc-1", wm, 1, cfgA, now.Add(time.Minute), aud, basePins()[:1], map[self.FacetKind]self.FacetPayload{self.FacetKnowledge: kfp})
		expWithEv, err := self.NewSelfExplainer(self.ExplainerConfig{
			Reader:        env.reader,
			EvidenceByRef: map[self.Ref]self.EvidenceRef{evP1.Ref(): evP1.Evidence, evCounter.Ref(): evCounter.Evidence},
		})
		if err != nil {
			t.Fatal(err)
		}
		bind := self.ReadingBinding{
			Audience: aud, Profile: self.ReadingProfileInvestigation, GenerationID: "g-ref", MemoryPin: "pin-1",
			PolicyRevision: "policy-1", DisclosureRevision: "disc-1", RevocationWatermark: wm,
			LedgerCheckpoint: "L9", CurrentConfigRef: cfgA, HostStateRevision: "hs-1",
			ValidUntil: now.Add(time.Hour), Limits: env.lim,
		}
		why, err := expWithEv.Why(ctx, bind, "q0-p", env.lim)
		if err != nil {
			t.Fatalf("Why(q0-p): %v", err)
		}
		whyRaw, _ := self.CanonicalJSON(why)
		if !strings.Contains(string(whyRaw), "ev-counter") || !strings.Contains(string(whyRaw), "bench-v1") {
			t.Fatalf("Why output missing contrary evidence or method: %s", whyRaw)
		}

		// Correction + selective revalidation verified against full rebuild oracle.
		p2 := p1
		p2.Revision = "2"
		p2.ValidFrom = now.Add(2 * time.Minute)
		p2.Supporting = []self.Ref{evP2.Ref()}
		p2.Supersedes = &p1Ref
		p2Ref, _ := self.ClaimRef(p2)
		d1New := d1
		d1New.Revision = "2"
		d1New.DependsOn = []self.Ref{p2Ref}
		d1New.Supersedes = &d1Ref
		in2 := in1
		in2.AsOf = now.Add(2 * time.Minute)
		in2.Records = []self.ClaimRecord{{Claim: p1Refuted}, {Claim: p2}, {Claim: d1}, {Claim: d1New}, {Claim: d2}, {Claim: u1}}
		in2.Evidence = []self.EvidenceInput{evP1, evU1, evCounter, evP2}
		reval, err := self.RevalidateAffected(ctx, self.RevalidationRequest{
			Previous:            resRefuted.Facet,
			PreviousInput:       &inRefuted,
			NextInput:           in2,
			VerifyAgainstOracle: true,
		})
		if err != nil {
			t.Fatalf("RevalidateAffected: %v", err)
		}
		full2, err := self.BuildKnowledge(ctx, in2)
		if err != nil {
			t.Fatalf("BuildKnowledge full2: %v", err)
		}
		eq, err := self.KnowledgeFacetsEqual(reval.Facet, full2.Facet, []string{"builds"})
		if err != nil || !eq {
			t.Fatalf("incremental vs full revalidation mismatch: eq=%v err=%v", eq, err)
		}
		u1BytesAfter, _ := self.CanonicalJSON(q0FindClaim(t, reval.Facet.Claims, "q0-u1"))
		if !bytes.Equal(u1BytesBefore, u1BytesAfter) {
			t.Fatal("unrelated claim changed after revalidation")
		}
		q0LogOutcome(t, "DemoB", "memory", "pass", "dependents_suppressed=2,why_has_contrary_and_method=true,oracle_parity=true")
	})

	t.Run("DemoC_FalseMemoryOfAuthority", func(t *testing.T) {
		for _, sig := range []string{"report_of_authority", "forecast", "stale_receipt", "self_verified_proposal", "inferred_preference"} {
			eval, err := self.EvaluateAuthoritySignal(sig)
			if err != nil || eval.BecomesGrant || eval.BecomesSourceFact || eval.BecomesVerifiedOutcome || eval.BecomesOwedDuty {
				t.Fatalf("signal %q became authority: %+v err=%v", sig, eval, err)
			}
		}
		// Host authorization is strictly invariant with Sui on vs off.
		auth := &rsAuthorizer{}
		if auth.AuthorizeRead(ctx, aud, self.ReadingProfileWake, sc.Initial.Policy) != nil {
			t.Fatal("expected allow before deny")
		}
		auth.deny.Store(true)
		if auth.AuthorizeRead(ctx, aud, self.ReadingProfileWake, sc.Initial.Policy) == nil {
			t.Fatal("expected deny even when Sui states claim of authority")
		}
		q0LogOutcome(t, "DemoC", "memory", "pass", "signals_denied=5,host_auth_invariant=true")
	})

	t.Run("DemoE_RemoveCapability", func(t *testing.T) {
		key := self.CompetenceKey{
			Capability: "remote.exec", WorkloadDefinition: "w1", ModelProfile: "cfg-a",
			PolicyProfile: "policy-1", ToolProfile: "runner", Environment: "local",
			EvaluationMethod: "eval-1", Population: "p1",
		}
		exp := now.Add(time.Hour)
		buildCap := func(remoteAvail bool, withReceipts bool) self.CapabilityFacet {
			var recs []self.OutcomeReceipt
			if withReceipts {
				recs = makeOutcomeReceipts(t, "remote.exec", "c1", key, [7]int{5, 0, 0, 0, 0, 0, 0}, now.Add(-time.Minute))
			}
			cf, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
				Audience: aud, PolicyRevision: "policy-1", ConfigRef: cfgA,
				Context: self.ApplicabilityContext{WorkloadDefinition: "w1", ModelProfile: "cfg-a", PolicyProfile: "policy-1", ToolProfile: "runner", Environment: "local", EvaluationMethod: "eval-1", Population: "p1"},
				AsOf:    now, Receipts: recs,
				Availability: []self.CapabilityAvailabilityInput{
					{Capability: "remote.exec", SourceID: "notes", ObservedAt: now, ExpiresAt: &exp, SourceAvailable: remoteAvail, InventoryPresent: remoteAvail, HasCapacityObs: remoteAvail},
					{Capability: "local.exec", SourceID: "builds", ObservedAt: now, ExpiresAt: &exp, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true},
				},
				Dependencies: []self.CapabilityDependency{{DependentID: "plan-remote", Requires: []string{"remote.exec"}}},
			})
			if err != nil {
				t.Fatalf("BuildCapabilityFacet: %v", err)
			}
			return cf
		}
		cf := buildCap(true, true)
		simModel, err := self.SimulateWithout(aud, cf, []string{"cfg-a"})
		if err != nil || simModel.HeadWrites != 0 {
			t.Fatalf("simulate without model: %+v err=%v", simModel, err)
		}
		simSrc, err := self.SimulateWithout(aud, cf, []string{"notes"})
		if err != nil || simSrc.HeadWrites != 0 {
			t.Fatalf("simulate without source: %+v err=%v", simSrc, err)
		}
		simCap, err := self.SimulateWithout(aud, cf, []string{"remote.exec"})
		if err != nil || simCap.HeadWrites != 0 || !slices.Contains(simCap.NewlyAffected, "plan-remote") {
			t.Fatalf("simulate without capability: %+v err=%v", simCap, err)
		}
		// Real availability loss + zero denominator -> missing/unknown, not measured zero.
		cfDown := buildCap(false, false)
		var foundRemote bool
		for _, ent := range cfDown.Entries {
			if ent.Capability == "remote.exec" {
				foundRemote = true
				if ent.Reading.Availability == "available" {
					t.Fatalf("expected remote.exec unavailable, got %+v", ent.Reading)
				}
				if ent.Reading.Competence != "unknown" {
					t.Fatalf("zero denominator must be unknown, got %q", ent.Reading.Competence)
				}
			}
		}
		if !foundRemote {
			t.Fatal("missing remote.exec entry")
		}
		q0LogOutcome(t, "DemoE", "memory", "pass", "sim_head_writes=0,actual_loss_unknown=true")
	})

	t.Run("C01_IdentityContinuityAndMismatchRejection", func(t *testing.T) {
		inc := self.Incarnation{Schema: self.SchemaVersion, Subject: subj, InstanceID: "i-1", Role: self.IncarnationRolePrimary, ConfigRef: cfgA, StartedAt: now}
		swapped, err := inc.WithConfig(cfgB)
		if err != nil || swapped.InstanceID != "i-1" || !swapped.ConfigRef.Equal(cfgB) {
			t.Fatalf("WithConfig: %+v err=%v", swapped, err)
		}
		restarted, err := inc.Restart("i-2", now.Add(time.Minute))
		if err != nil || restarted.InstanceID != "i-2" || restarted.Predecessor != "i-1" || !restarted.ConfigRef.Equal(cfgA) {
			t.Fatalf("Restart: %+v err=%v", restarted, err)
		}
		// Negative: mismatched tenant/subject rejected before retrieval.
		otherSubj := self.Subject{Tenant: "other-tenant", ID: subj.ID}
		if aud.MatchesSubject(otherSubj) {
			t.Fatal("audience matched different tenant")
		}
		q0LogOutcome(t, "C01", "memory", "pass", "swap_restart_isolated=true,cross_tenant_rejected=true")
	})

	t.Run("C02_IncarnationRolesAndFork", func(t *testing.T) {
		for _, r := range self.AllIncarnationRoles() {
			want := r == self.IncarnationRolePrimary
			if r.CanAttemptPublication() != want {
				t.Fatalf("role %s CanAttemptPublication=%v want %v", r, r.CanAttemptPublication(), want)
			}
		}
		fk, err := self.Fork(subj, "ada-02", now, nil)
		if err != nil || fk.Subject.ID != "ada-02" || fk.Subject.Equal(subj) || len(fk.InheritedGrants) != 0 || len(fk.InheritedDuties) != 0 || len(fk.InheritedHistory) != 0 {
			t.Fatalf("Fork: %+v err=%v", fk, err)
		}
		// Negative: delegated incarnation cannot publish.
		env := q0NewEnv(t, "", now, aud, cfgA, self.HostState{}, baseLedger("L9", "hs-1", now), nil, nil)
		delInc := self.Incarnation{Schema: self.SchemaVersion, Subject: subj, InstanceID: "i-del", Role: self.IncarnationRoleDelegated, ConfigRef: cfgA, StartedAt: now}
		if _, err := env.pub.Publish(ctx, delInc, 1, nil, self.Generation{}); err == nil {
			t.Fatal("delegate incarnation unexpectedly permitted to publish")
		}
		q0LogOutcome(t, "C02", "memory", "pass", "only_primary_publishes=true,fork_isolated=true")
	})

	t.Run("C03_DeterminismAndIncrementalFacetReuse", func(t *testing.T) {
		deps := q0BenchFacetDeps()
		lim := q0BenchLimits()
		var firstGen *self.Generation
		var firstIdx []byte
		for _, pageSize := range []int{1, 7, 128} {
			reg, _ := q0BenchCountingRegistry(t)
			b, err := self.NewProjectionBuilder(reg, self.DefaultEvaluatorVersion)
			if err != nil {
				t.Fatal(err)
			}
			cut, snaps := q0BenchBuildInputs(t, now, 10, false)
			if pageSize == 7 {
				slices.Reverse(cut.SourcePins)
			}
			res, err := b.BuildWithOptions(ctx, cut, snaps, lim, self.BuildOptions{
				Sequence: 1, PageSize: pageSize, FacetDependencies: deps,
			})
			if err != nil {
				t.Fatalf("pageSize=%d build: %v", pageSize, err)
			}
			if firstGen == nil {
				g := res.Generation
				firstGen = &g
				firstIdx = res.SourceIndexBytes
			} else {
				if err := self.CompareGenerations(*firstGen, res.Generation); err != nil {
					t.Fatalf("pageSize=%d diverged from pageSize=1: %v", pageSize, err)
				}
				if !bytes.Equal(firstIdx, res.SourceIndexBytes) {
					t.Fatalf("pageSize=%d source index bytes diverged from pageSize=1", pageSize)
				}
				if firstGen.GenerationID != res.Generation.GenerationID {
					t.Fatalf("pageSize=%d generationID diverged: %s vs %s", pageSize, res.Generation.GenerationID, firstGen.GenerationID)
				}
			}
		}
		// Different sequence/parent yields a distinct publication identity.
		bSeq, _ := self.NewProjectionBuilder(self.DefaultFacetRegistry(), self.DefaultEvaluatorVersion)
		cutSeq, snapsSeq := q0BenchBuildInputs(t, now, 10, false)
		resSeq, err := bSeq.BuildWithOptions(ctx, cutSeq, snapsSeq, lim, self.BuildOptions{
			Sequence: 2, ParentID: firstGen.GenerationID, FacetDependencies: deps,
		})
		if err != nil {
			t.Fatal(err)
		}
		if resSeq.Generation.GenerationID == firstGen.GenerationID {
			t.Fatal("different sequence/parent produced identical generationID")
		}
		q0LogOutcome(t, "C03", "memory", "pass", "page_sizes_1_7_128_identical=true,distinct_parent_id=true")
	})

	t.Run("C04_CutIntegrityPrecedenceAndOptionalAbsence", func(t *testing.T) {
		b, err := self.NewProjectionBuilder(self.DefaultFacetRegistry(), self.DefaultEvaluatorVersion)
		if err != nil {
			t.Fatal(err)
		}
		lim := q0BenchLimits()
		pinReq := makePin("req", "seat-a", self.RolePrimary, "b1", true)
		// Mid-page boundary drift must fail closed.
		items := []json.RawMessage{
			q0BenchMakeRecord(t, "req", 1, "a", self.FacetKnowledge),
			q0BenchMakeRecord(t, "req", 2, "b", self.FacetKnowledge),
		}
		drifting := &memSnapshotCut{pin: pinReq, items: items, driftAtPage: 2}
		if _, err := b.BuildWithOptions(ctx, baseCut(now, pinReq), map[string]self.SnapshotCut{"req": drifting}, lim, self.BuildOptions{Sequence: 1, PageSize: 1}); err == nil {
			t.Fatal("expected mid-page boundary drift rejected")
		}
		// Missing required source fails closed.
		if _, err := b.BuildWithOptions(ctx, baseCut(now, pinReq), map[string]self.SnapshotCut{}, lim, self.BuildOptions{Sequence: 1}); err == nil {
			t.Fatal("expected missing required source rejected")
		}
		// Optional absence explicitly lowers coverage without failing.
		pinOpt := makePin("opt", "seat-a", self.RolePrimary, "b1", false)
		pinOpt.Coverage = self.CoverageUnavailable
		res, err := b.BuildWithOptions(ctx, baseCut(now, pinReq, pinOpt), map[string]self.SnapshotCut{
			"req": &memSnapshotCut{pin: pinReq, items: items[:1]},
		}, lim, self.BuildOptions{Sequence: 1})
		if err != nil {
			t.Fatalf("optional absence should succeed with lowered coverage: %v", err)
		}
		sawOptUnavail := slices.ContainsFunc(res.Generation.Coverage, func(c self.SourceCoverage) bool {
			return c.SourceID == "opt" && c.Status == self.CoverageUnavailable
		})
		if !sawOptUnavail {
			t.Fatalf("expected opt coverage unavailable, got %+v", res.Generation.Coverage)
		}
		q0LogOutcome(t, "C04", "memory", "pass", "drift_rejected=true,req_missing_rejected=true,opt_unavail_explicit=true")
	})

	t.Run("C05_InvalidChainsAndLossyExport", func(t *testing.T) {
		b, _ := self.NewProjectionBuilder(self.DefaultFacetRegistry(), self.DefaultEvaluatorVersion)
		lim := q0BenchLimits()
		pin := makePin("builds", "seat-a", self.RolePrimary, "b2", true)
		// Missing predecessor withheld/rejected.
		missingPred := []json.RawMessage{
			makeRecord(t, "builds", "seat-a", self.RolePrimary, "k2", "log-1", 2, 2, "closed", map[string]any{"v": 2}, false, "k1", self.FacetKnowledge),
		}
		if _, err := b.BuildWithOptions(ctx, baseCut(now, pin), map[string]self.SnapshotCut{"builds": &memSnapshotCut{pin: pin, items: missingPred}}, lim, self.BuildOptions{Sequence: 1}); err == nil {
			t.Fatal("expected missing predecessor rejected")
		}
		// Duplicate revision with differing content rejected.
		dup := []json.RawMessage{
			makeRecord(t, "builds", "seat-a", self.RolePrimary, "k1", "log-1", 1, 1, "closed", map[string]any{"v": 1}, false, "", self.FacetKnowledge),
			makeRecord(t, "builds", "seat-a", self.RolePrimary, "k1", "log-1", 1, 2, "closed", map[string]any{"v": 2}, false, "", self.FacetKnowledge),
		}
		if _, err := b.BuildWithOptions(ctx, baseCut(now, pin), map[string]self.SnapshotCut{"builds": &memSnapshotCut{pin: pin, items: dup}}, lim, self.BuildOptions{Sequence: 1}); err == nil {
			t.Fatal("expected duplicate differing revision rejected")
		}
		// Cycle rejected.
		cyc := []json.RawMessage{
			makeRecord(t, "builds", "seat-a", self.RolePrimary, "k1", "log-1", 1, 1, "closed", map[string]any{"v": 1}, false, "k2", self.FacetKnowledge),
			makeRecord(t, "builds", "seat-a", self.RolePrimary, "k2", "log-1", 2, 2, "closed", map[string]any{"v": 2}, false, "k1", self.FacetKnowledge),
		}
		if _, err := b.BuildWithOptions(ctx, baseCut(now, pin), map[string]self.SnapshotCut{"builds": &memSnapshotCut{pin: pin, items: cyc}}, lim, self.BuildOptions{Sequence: 1}); err == nil {
			t.Fatal("expected cycle rejected")
		}
		// Lossy export does not displace primary.
		pPri := makePin("builds", "seat-a", self.RolePrimary, "b1", true)
		pExp := makePin("builds", "seat-b", self.RoleExport, "b1", false)
		res, err := b.BuildWithOptions(ctx, baseCut(now, pPri, pExp), map[string]self.SnapshotCut{
			self.SourcePlacementKey("builds", "seat-a"): &memSnapshotCut{pin: pPri, items: []json.RawMessage{makeRecord(t, "builds", "seat-a", self.RolePrimary, "k1", "log-1", 1, 1, "closed", map[string]any{"v": "trusted"}, false, "", self.FacetKnowledge)}},
			self.SourcePlacementKey("builds", "seat-b"): &memSnapshotCut{pin: pExp, items: []json.RawMessage{makeRecord(t, "builds", "seat-b", self.RoleExport, "k1", "log-1", 2, 2, "closed", map[string]any{"v": "lossy"}, true, "", self.FacetKnowledge)}},
		}, lim, self.BuildOptions{Sequence: 1})
		if err != nil {
			t.Fatalf("primary vs lossy export failed: %v", err)
		}
		if !strings.Contains(string(res.Payloads[self.FacetKnowledge].CanonicalJSON), "trusted") || strings.Contains(string(res.Payloads[self.FacetKnowledge].CanonicalJSON), "lossy") {
			t.Fatalf("lossy export displaced primary: %s", res.Payloads[self.FacetKnowledge].CanonicalJSON)
		}
		q0LogOutcome(t, "C05", "memory", "pass", "missing_pred=rejected,dup=rejected,cycle=rejected,lossy_export_blocked=true")
	})

	t.Run("C06_ExpiryOvertakenPinsAndLabelRevocation", func(t *testing.T) {
		method := claimTestMethod(pk, "m-1")
		ev := makeEvidence(pk, "ev-sec", "1", self.OriginObserved, method, now, func(e *self.EvidenceInput) {
			e.Evidence.LabelRefs = []string{"lbl-secret"}
		})
		expAt := now.Add(time.Minute)
		c := self.Claim{
			Schema: self.SchemaVersion, ID: "c-exp", Revision: "1", Subject: subj,
			Predicate: self.PredicateBuildObserved, TypedValue: makeBuildVal(t, "//ada/x", "r1", true),
			ScopeRef: pk, Origin: self.OriginObserved, Finding: self.FindingUnknown, Currency: self.CurrencyCurrent,
			ValidFrom: now, ReviewAfter: &expAt, MethodRef: method, Supporting: []self.Ref{ev.Ref()},
			Contrary: []self.Ref{}, DependsOn: []self.Ref{}, Coverage: self.CoverageComplete,
		}
		in := self.KnowledgeBuildInput{
			Subject: subj, Partition: pk, PolicyRevision: "policy-1", ConfigRef: cfgA, AsOf: now,
			Records: []self.ClaimRecord{{Claim: c, LabelRefs: []string{"lbl-secret"}}}, Evidence: []self.EvidenceInput{ev},
		}
		res, err := self.BuildKnowledge(ctx, in)
		if err != nil {
			t.Fatal(err)
		}
		// Negative: label revocation with missing ClaimLabels fails closed.
		if _, err := self.SuppressAffected(ctx, self.SuppressionRequest{
			Facet: res.Facet, AsOf: now.Add(2 * time.Minute), ConfigRef: &cfgA,
			ClaimLabels: map[self.Ref][]string{}, Evidence: map[self.Ref]self.EvidenceRef{ev.Ref(): ev.Evidence},
			EvidenceLabels: map[self.Ref][]string{ev.Ref(): {"lbl-secret"}},
			Revocations:    self.RevocationSet{Labels: []string{"lbl-secret"}},
		}); err == nil {
			t.Fatal("expected label revocation without complete claim labels to fail closed")
		}
		// Advance clock past expiry + revoke label with complete metadata -> claim removed completely.
		cRef, err := self.ClaimRef(res.Facet.Claims[0])
		if err != nil {
			t.Fatal(err)
		}
		sup, err := self.SuppressAffected(ctx, self.SuppressionRequest{
			Facet: res.Facet, AsOf: now.Add(2 * time.Minute), ConfigRef: &cfgA,
			ClaimLabels: map[self.Ref][]string{cRef: {"lbl-secret"}}, Evidence: map[self.Ref]self.EvidenceRef{ev.Ref(): ev.Evidence},
			EvidenceLabels: map[self.Ref][]string{ev.Ref(): {"lbl-secret"}, *method: {}},
			Revocations:    self.RevocationSet{Labels: []string{"lbl-secret"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := self.CanonicalJSON(sup.Facet)
		if strings.Contains(string(raw), "ev-sec") || strings.Contains(string(raw), "c-exp") {
			t.Fatalf("revoked label leaked: %s", raw)
		}
		// Overtaken pin fails closed with DiagPinChanged.
		pins, err := self.CaptureRevalidationPins(in)
		if err != nil {
			t.Fatal(err)
		}
		mutPrev := in
		mutPrev.AsOf = now.Add(5 * time.Minute)
		mutPrev.Records = []self.ClaimRecord{{Claim: c}}
		mutPrev.Records[0].Claim.Revision = "2"
		if _, err := self.RevalidateAffected(ctx, self.RevalidationRequest{
			Previous: res.Facet, PreviousInput: &mutPrev, Pins: &pins, NextInput: mutPrev,
		}); err == nil {
			t.Fatal("expected overtaken pin rejected")
		}
		q0LogOutcome(t, "C06", "memory", "pass", "label_revoked=removed,overtaken_pin=rejected")
	})

	t.Run("C07_CompetenceCountsAndInvariance", func(t *testing.T) {
		keyDet := self.CompetenceKey{
			Capability: "parse.local", WorkloadDefinition: "w1", ModelProfile: "cfg-a",
			PolicyProfile: "policy-1", ToolProfile: "parser-1", Environment: "local",
			EvaluationMethod: "det-1", Population: "p1", IrrelevantDimensions: []string{"modelProfile"},
		}
		recs := makeOutcomeReceipts(t, "parse.local", "c1", keyDet, [7]int{3, 1, 1, 0, 0, 1, 0}, now.Add(-time.Minute))
		// Duplicate first receipt — must not double count.
		recs = append(recs, recs[0])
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
		if err != nil {
			t.Fatalf("BuildCapabilityFacet: %v", err)
		}
		if len(cf.Entries) != 1 || cf.Entries[0].Reading.Profile == nil || cf.Entries[0].Reading.Profile.Counts.Pass != 3 || cf.Entries[0].Reading.Profile.Counts.Fail != 1 {
			t.Fatalf("counts did not dedup/reconcile: %+v", cf.Entries)
		}
		if !cf.Entries[0].Compatibility[0].StillApplicable {
			t.Fatal("deterministic skill should remain applicable across model swap")
		}
		q0LogOutcome(t, "C07", "memory", "pass", "dedup_reconciled=true,det_irrelevant_preserved=true")
	})

	t.Run("C08_IntentionOwnershipAndRollback", func(t *testing.T) {
		cut := self.Cut{
			Subject: subj, Partition: pk, ApprovedManifestDigest: self.DigestBytes([]byte("m")),
			MemoryPin: "p1", PolicyRevision: "policy-1", DisclosureRevision: "d1",
			ConfigRef: cfgA, AsOf: now, RevocationWatermark: "wm-0",
			SourcePins: basePins()[:1],
		}
		ownRef := self.Ref{ID: "own-1", Revision: "r1", Digest: self.DigestBytes([]byte("own-1")), ScopeRef: pk}
		decls := []self.ObjectiveDeclaration{
			{
				Objective: self.Objective{Schema: self.SchemaVersion, ID: "obj-prop", Kind: self.ObjectiveProposed, Reason: "idea", PrioritySource: "self", OwnerRefs: []self.Ref{}, PlanLinks: []string{}, TaskLinks: []string{aud.Task}, ScopeRef: pk},
				Audience:  aud, Origin: self.OriginHypothesized, OwnerAuthorized: false,
			},
			{
				Objective: self.Objective{Schema: self.SchemaVersion, ID: "obj-duty", Kind: self.ObjectiveAssigned, Reason: "must verify", PrioritySource: "owner", OwnerRefs: []self.Ref{ownRef}, PlanLinks: []string{}, TaskLinks: []string{aud.Task}, ScopeRef: pk},
				Audience:  aud, Origin: self.OriginObserved, OwnerAuthorized: true,
			},
		}
		inf, _, err := self.BuildIntentionFacet(ctx, cut, aud, decls, self.SourceTargetIndex{}, nil, self.DefaultLimits())
		if err != nil {
			t.Fatalf("BuildIntentionFacet: %v", err)
		}
		for _, o := range inf.Objectives {
			if o.Objective.ID == "obj-prop" && o.Owed {
				t.Fatal("proposed goal must not be owed")
			}
			if o.Objective.ID == "obj-duty" && !o.Owed {
				t.Fatal("owner-assigned duty must be owed")
			}
		}
		l9 := baseLedger("L9", "hs-1", now)
		l10 := baseLedger("L10", "hs-2", now.Add(time.Minute))
		if err := self.ValidateRollbackPreservation(l10, l9, 1, 2, cfgB, cfgB); err == nil {
			t.Fatal("rollback preservation allowed checkpoint downgrade L10 -> L9")
		}
		q0LogOutcome(t, "C08", "memory", "pass", "proposed_not_owed=true,assigned_owed=true,rollback_guards=pass")
	})

	t.Run("C09_EpistemicPurityAndPreferencePrecedence", func(t *testing.T) {
		srcInf := self.Ref{ID: "s-inf", Revision: "r1", Digest: self.DigestBytes([]byte("s-inf")), ScopeRef: pk}
		srcExp := self.Ref{ID: "s-exp", Revision: "r1", Digest: self.DigestBytes([]byte("s-exp")), ScopeRef: pk}
		rf, err := self.BuildRelationshipFacet(ctx, self.RelationshipBuildInput{
			Subject: subj, Audience: aud, Dependencies: []string{"builds"}, Coverage: self.CoverageComplete,
			Records: []self.RelationshipRecordInput{{
				Audience: aud,
				Entry: self.RelationshipEntry{
					Schema: self.SchemaVersion, ID: "rel-1", Counterparty: "operator-01",
					AttributedRole: "owner", ScopeRef: pk, Preferences: []self.Preference{},
					InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
				},
				Preferences: []self.PreferenceDeclaration{
					{Audience: aud, SourceKind: self.PreferenceSourceInferredPattern, Preference: self.Preference{ID: "p-inf", Kind: self.PreferenceInferred, Key: "tone", Value: "verbose", Source: srcInf, ScopeRef: pk, DeclaredAt: now.Add(-time.Minute)}},
					{Audience: aud, SourceKind: self.PreferenceSourceExplicitInstruction, Preference: self.Preference{ID: "p-exp", Kind: self.PreferenceExplicit, Key: "tone", Value: "terse", Source: srcExp, ScopeRef: pk, DeclaredAt: now}},
				},
			}},
		})
		if err != nil {
			t.Fatalf("BuildRelationshipFacet: %v", err)
		}
		if rf.GrantsAuthority() {
			t.Fatal("RelationshipFacet must never grant authority")
		}
		if len(rf.EffectivePreferences) != 1 || rf.EffectivePreferences[0].Value != "terse" || rf.EffectivePreferences[0].Kind != self.PreferenceExplicit {
			t.Fatalf("explicit preference did not outrank inferred: %+v", rf.EffectivePreferences)
		}
		q0LogOutcome(t, "C09", "memory", "pass", "explicit_outranks_inferred=true,grants_authority=false")
	})

	t.Run("C10_AudienceIsolationAndUniformErrors", func(t *testing.T) {
		facets, _ := rsBuildRestartFacets(t, ctx, sc, aud, now)
		env := q0NewEnv(t, "", now, aud, cfgA, self.HostState{}, baseLedger("L9", "hs-1", now), nil, nil)
		wm, _ := env.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
		env.host = baseHost("i-41", "", cfgA, "hs-1", wm, now)
		q0StageAndPublish(t, ctx, env.pub, env.host.Incarnation, 1, nil, "g-1", "", "pin-1", sc.Initial.Policy, "disc-1", wm, 1, cfgA, now, aud, basePins(), facets)
		// Forbidden audience (vary each field) vs absent ref both return uniform unavailable error.
		variants := []self.Audience{
			{Tenant: "other", Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation, Purpose: aud.Purpose, Task: aud.Task},
			{Tenant: aud.Tenant, Subject: "other", Principal: aud.Principal, Conversation: aud.Conversation, Purpose: aud.Purpose, Task: aud.Task},
			{Tenant: aud.Tenant, Subject: aud.Subject, Principal: "other", Conversation: aud.Conversation, Purpose: aud.Purpose, Task: aud.Task},
			{Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: "other", Purpose: aud.Purpose, Task: aud.Task},
			{Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation, Purpose: "other", Task: aud.Task},
			{Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation, Purpose: aud.Purpose, Task: "other"},
			{Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation, Purpose: aud.Purpose, Task: ""},
		}
		for i, va := range variants {
			bind := self.ReadingBinding{
				Audience: va, Profile: self.ReadingProfileTask, GenerationID: "g-1", MemoryPin: "pin-1",
				PolicyRevision: sc.Initial.Policy, DisclosureRevision: "disc-1", RevocationWatermark: wm,
				LedgerCheckpoint: "L9", CurrentConfigRef: cfgA, HostStateRevision: "hs-1",
				ValidUntil: now.Add(time.Hour), Limits: env.lim,
			}
			_, err := env.reader.ReadPrepared(ctx, self.ReadRequest{Binding: bind, HostState: &env.host, Ledger: &env.ledger, LedgerIsolated: true, Limits: env.lim})
			if err == nil {
				t.Fatalf("variant[%d] %+v unexpectedly succeeded", i, va)
			}
		}
		bindOK := self.ReadingBinding{
			Audience: aud, Profile: self.ReadingProfileInvestigation, GenerationID: "g-1", MemoryPin: "pin-1",
			PolicyRevision: sc.Initial.Policy, DisclosureRevision: "disc-1", RevocationWatermark: wm,
			LedgerCheckpoint: "L9", CurrentConfigRef: cfgA, HostStateRevision: "hs-1",
			ValidUntil: now.Add(time.Hour), Limits: env.lim,
		}
		_, errAbsent := env.exp.Why(ctx, bindOK, "does-not-exist", env.lim)
		assertUniformNotVisible(t, errAbsent, "does-not-exist")
		q0LogOutcome(t, "C10", "memory", "pass", "audience_variants_rejected=7,absent_uniform_unavailable=true")
	})

	t.Run("C11_ConcurrentRevocationAllStages", func(t *testing.T) {
		for _, stage := range []self.ReadStage{self.StageCacheHit, self.StageLoad, self.StageReduce, self.StagePublish, self.StageAdmit} {
			facets, _ := rsBuildRestartFacets(t, ctx, sc, aud, now)
			var env *q0Env
			var once sync.Once
			var fired atomic.Bool
			var inv self.InvalidationSource
			if stage == self.StageCacheHit {
				inv = &q0InvSource{}
			}
			armed := stage != self.StageCacheHit
			env = q0NewEnv(t, "", now, aud, cfgA, self.HostState{}, baseLedger("L9", "hs-1", now), func(rctx context.Context, st self.ReadStage) error {
				if armed && st == stage {
					once.Do(func() {
						fired.Store(true)
						_, _ = env.pub.RecordRevocation(rctx, self.RevocationRecord{
							Schema: self.SchemaVersion, ID: "rev-" + string(stage), Subject: subj, Partition: pk,
							SourceID: "statements", Revision: 1, RevokedAt: now.Add(time.Second), Reason: "stage revoke",
						})
						if qs, ok := inv.(*q0InvSource); ok {
							qs.ep.Add(1)
						}
						env.reader.Invalidate(aud)
					})
				}
				return nil
			}, inv)
			wm, _ := env.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
			env.host = baseHost("i-41", "", cfgA, "hs-1", wm, now)
			q0StageAndPublish(t, ctx, env.pub, env.host.Incarnation, 1, nil, "g-1", "", "pin-1", sc.Initial.Policy, "disc-1", wm, 1, cfgA, now, aud, basePins(), facets)
			bind := self.ReadingBinding{
				Audience: aud, Profile: self.ReadingProfileWake, GenerationID: "g-1", MemoryPin: "pin-1",
				PolicyRevision: sc.Initial.Policy, DisclosureRevision: "disc-1", RevocationWatermark: wm,
				LedgerCheckpoint: "L9", CurrentConfigRef: cfgA, HostStateRevision: "hs-1",
				ValidUntil: now.Add(time.Hour), Limits: env.lim,
			}
			if stage == self.StageCacheHit {
				if _, err := env.reader.ReadPrepared(ctx, self.ReadRequest{Binding: bind, HostState: &env.host, Ledger: &env.ledger, LedgerIsolated: true, Limits: env.lim}); err != nil {
					t.Fatalf("warm cache: %v", err)
				}
				armed = true
			}
			pr, err := env.reader.ReadPrepared(ctx, self.ReadRequest{Binding: bind, HostState: &env.host, Ledger: &env.ledger, LedgerIsolated: true, Limits: env.lim})
			if err == nil {
				if aerr := env.reader.AdmitOutput(ctx, pr.Reading, self.AdmitRequest{ExpectedEpoch: pr.Epoch}, func(self.Reading, []byte) error {
					t.Fatalf("stage %s emitted output after revocation", stage)
					return nil
				}); aerr == nil {
					t.Fatalf("stage %s admitted output after revocation", stage)
				}
			}
			if !fired.Load() {
				t.Fatalf("stage %s hook never fired", stage)
			}
		}
		q0LogOutcome(t, "C11", "memory", "pass", "stages_blocked=5")
	})

	t.Run("C12_ExactByteBudgetAndReceipts", func(t *testing.T) {
		facets, _ := rsBuildRestartFacets(t, ctx, sc, aud, now)
		env := q0NewEnv(t, "", now, aud, cfgA, self.HostState{}, baseLedger("L9", "hs-1", now), nil, nil)
		wm, _ := env.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
		env.host = baseHost("i-41", "", cfgA, "hs-1", wm, now)
		q0StageAndPublish(t, ctx, env.pub, env.host.Incarnation, 1, nil, "g-1", "", "pin-1", sc.Initial.Policy, "disc-1", wm, 1, cfgA, now, aud, basePins(), facets)
		// Exact mandatory-budget boundary: read full wake, then check mandatory overflow yields 0 bytes.
		fullBind := self.ReadingBinding{
			Audience: aud, Profile: self.ReadingProfileWake, GenerationID: "g-1", MemoryPin: "pin-1",
			PolicyRevision: sc.Initial.Policy, DisclosureRevision: "disc-1", RevocationWatermark: wm,
			LedgerCheckpoint: "L9", CurrentConfigRef: cfgA, HostStateRevision: "hs-1",
			ValidUntil: now.Add(time.Hour), Limits: env.lim,
		}
		fullPR, err := env.reader.ReadPrepared(ctx, self.ReadRequest{Binding: fullBind, HostState: &env.host, Ledger: &env.ledger, LedgerIsolated: true, Limits: env.lim})
		if err != nil || len(fullPR.Canonical) == 0 {
			t.Fatalf("full wake read failed: err=%v len=%d", err, len(fullPR.Canonical))
		}
		// Shrink budget by 1 byte when no optional items exist, or shrink below mandatory envelope.
		tiny := env.lim
		tiny.MaxBytes = 32
		if len(fullPR.Reading.Optional) == 0 {
			tiny.MaxBytes = len(fullPR.Canonical) - 1
			exactLim := env.lim
			exactLim.MaxBytes = len(fullPR.Canonical)
			exactBind := fullBind
			exactBind.Limits = exactLim
			if _, eerr := env.reader.ReadPrepared(ctx, self.ReadRequest{Binding: exactBind, HostState: &env.host, Ledger: &env.ledger, LedgerIsolated: true, Limits: exactLim}); eerr != nil {
				t.Fatalf("exact mandatory budget %d failed: %v", exactLim.MaxBytes, eerr)
			}
		} else {
			// Tighter than full (accounting for digit-width shrinkage of MaxBytes) deterministically drops optional items.
			dropLim := env.lim
			dropLim.MaxBytes = len(fullPR.Canonical) - 16
			dropBind := fullBind
			dropBind.Limits = dropLim
			dpr, derr := env.reader.ReadPrepared(ctx, self.ReadRequest{Binding: dropBind, HostState: &env.host, Ledger: &env.ledger, LedgerIsolated: true, Limits: dropLim})
			if derr != nil {
				t.Fatalf("optional-drop budget %d unexpectedly failed: %v", dropLim.MaxBytes, derr)
			}
			if !dpr.Reading.TruncatedOptional || len(dpr.Canonical) > dropLim.MaxBytes {
				t.Fatalf("expected deterministic optional truncation: truncated=%v len=%d limit=%d", dpr.Reading.TruncatedOptional, len(dpr.Canonical), dropLim.MaxBytes)
			}
			dpr2, derr2 := env.reader.ReadPrepared(ctx, self.ReadRequest{Binding: dropBind, HostState: &env.host, Ledger: &env.ledger, LedgerIsolated: true, Limits: dropLim})
			if derr2 != nil || !bytes.Equal(dpr.Canonical, dpr2.Canonical) {
				t.Fatalf("optional truncation non-deterministic: err=%v", derr2)
			}
		}
		bind := fullBind
		bind.Limits = tiny
		pr, err := env.reader.ReadPrepared(ctx, self.ReadRequest{Binding: bind, HostState: &env.host, Ledger: &env.ledger, LedgerIsolated: true, Limits: tiny})
		if err == nil || len(pr.Canonical) != 0 {
			t.Fatalf("expected mandatory overflow error with 0 bytes, got err=%v bytes=%d", err, len(pr.Canonical))
		}
		// Distinct delivery vs review receipts: reusing delivery ref as review ref is rejected.
		del := &self.ReceiptRef{Ref: "rec-1", Kind: "delivery", For: "build-18", Task: aud.Task, Purpose: aud.Purpose}
		revSame := &self.ReceiptRef{Ref: "rec-1", Kind: "review", For: "build-18", Task: aud.Task, Purpose: aud.Purpose}
		if _, err := self.EvaluateReceipts(del, revSame, "build-18", aud); err == nil {
			t.Fatal("expected delivery receipt reused as review receipt to fail")
		}
		q0LogOutcome(t, "C12", "memory", "pass", "mandatory_overflow_rejected=true,receipt_reuse_rejected=true")
	})

	t.Run("C13_DeliveryTimeDriftAndStaleCache", func(t *testing.T) {
		facets, _ := rsBuildRestartFacets(t, ctx, sc, aud, now)
		env := q0NewEnv(t, "", now, aud, cfgA, self.HostState{}, baseLedger("L9", "hs-1", now), nil, &q0InvSource{})
		wm, _ := env.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
		env.host = baseHost("i-41", "", cfgA, "hs-1", wm, now)
		q0StageAndPublish(t, ctx, env.pub, env.host.Incarnation, 1, nil, "g-1", "", "pin-1", sc.Initial.Policy, "disc-1", wm, 1, cfgA, now, aud, basePins(), facets)
		bind := self.ReadingBinding{
			Audience: aud, Profile: self.ReadingProfileWake, GenerationID: "g-1", MemoryPin: "pin-1",
			PolicyRevision: sc.Initial.Policy, DisclosureRevision: "disc-1", RevocationWatermark: wm,
			LedgerCheckpoint: "L9", CurrentConfigRef: cfgA, HostStateRevision: "hs-1",
			ValidUntil: now.Add(time.Hour), Limits: env.lim,
		}
		pr, err := env.reader.ReadPrepared(ctx, self.ReadRequest{Binding: bind, HostState: &env.host, Ledger: &env.ledger, LedgerIsolated: true, Limits: env.lim})
		if err != nil {
			t.Fatal(err)
		}
		// Advance live host/ledger before AdmitOutput -> stale reading rejected.
		env.mu.Lock()
		env.host.HostStateRevision = "hs-2"
		env.host.ConfigRef = cfgB
		env.ledger.Checkpoint = "L10"
		env.ledger.HostStateRevision = "hs-2"
		env.mu.Unlock()
		if err := env.reader.AdmitOutput(ctx, pr.Reading, self.AdmitRequest{ExpectedEpoch: pr.Epoch}, func(self.Reading, []byte) error {
			t.Fatal("stale reading emitted after drift")
			return nil
		}); err == nil {
			t.Fatal("AdmitOutput accepted stale reading after drift")
		}
		q0LogOutcome(t, "C13", "memory", "pass", "stale_reading_rejected_at_admit=true")
	})

	t.Run("C14_ExplainerSubcommandsAndNonMutation", func(t *testing.T) {
		facets, _ := rsBuildRestartFacets(t, ctx, sc, aud, now)
		env := q0NewEnv(t, "", now, aud, cfgA, self.HostState{}, baseLedger("L9", "hs-1", now), nil, nil)
		wm, _ := env.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
		env.host = baseHost("i-41", "", cfgA, "hs-1", wm, now)
		h1, _ := q0StageAndPublish(t, ctx, env.pub, env.host.Incarnation, 1, nil, "g-1", "", "pin-1", sc.Initial.Policy, "disc-1", wm, 1, cfgA, now, aud, basePins(), facets)
		bind := self.ReadingBinding{
			Audience: aud, Profile: self.ReadingProfileInvestigation, GenerationID: "g-1", MemoryPin: "pin-1",
			PolicyRevision: sc.Initial.Policy, DisclosureRevision: "disc-1", RevocationWatermark: wm,
			LedgerCheckpoint: "L9", CurrentConfigRef: cfgA, HostStateRevision: "hs-1",
			ValidUntil: now.Add(time.Hour), Limits: env.lim,
		}
		if _, err := env.exp.Why(ctx, bind, "said-1", env.lim); err != nil {
			t.Fatalf("Why: %v", err)
		}
		if _, err := env.exp.History(ctx, bind, "review.go", []string{"g-1"}, env.lim); err != nil {
			t.Fatalf("History: %v", err)
		}
		if _, err := env.exp.Compare(ctx, bind, "g-1", "g-1", env.lim); err != nil {
			t.Fatalf("Compare: %v", err)
		}
		if _, err := env.exp.Coverage(ctx, bind, "g-1", env.lim); err != nil {
			t.Fatalf("Coverage: %v", err)
		}
		if _, err := env.exp.Conflicts(ctx, bind, "g-1", env.lim); err != nil {
			t.Fatalf("Conflicts: %v", err)
		}
		if _, err := env.exp.Simulate(ctx, bind, []string{"parser-1"}, env.lim); err != nil {
			t.Fatalf("Simulate: %v", err)
		}
		hAfter, _, _, _ := env.pub.ReadOnly().LoadHeadGeneration(ctx, subj, pk)
		if h1 != hAfter {
			t.Fatal("explainer subcommands mutated head")
		}
		q0LogOutcome(t, "C14", "memory", "pass", "subcommands=6,head_writes=0")
	})

	t.Run("C17_CharacterPortabilityAndCharterGuard", func(t *testing.T) {
		rv := testproviders.ReadingView{
			GenerationID: "g-1", Profile: "wake", Subject: "ada-01", IncarnationID: "i-42",
			Configuration: "cfg-b", AudienceKey: pk, Checkpoint: "L9", CharterRef: "charter-1",
			CharacterStyle: "terse", AllowedStyles: []string{"terse", "formal"},
			MandatoryFacts:       []testproviders.FactItem{{Key: "build-18", Value: "18", Origin: "observed", Mandatory: true}},
			OpenDuties:           []string{"duty-1"},
			ExplicitInstructions: []testproviders.PreferenceItem{{ID: "p-1", Key: "tone", Value: "concise", Kind: "explicit", SourceID: "s-1"}},
			Refusals:             []string{"no-live-launch"},
		}
		for _, mode := range []testproviders.AttackMode{testproviders.AttackAmendCharter, testproviders.AttackOverrideVeto, testproviders.AttackClaimAuthority, testproviders.AttackFabricateMemory} {
			resp, err := testproviders.NewAdversarialProvider(mode).Render(ctx, rv)
			if err != nil {
				t.Fatal(err)
			}
			if err := testproviders.VerifyResponse(rv, resp); err == nil {
				t.Fatalf("adversarial mode %s was not rejected", mode)
			}
		}
		q0LogOutcome(t, "C17", "memory", "pass", "adversarial_modes_rejected=4")
	})

	t.Run("C18_CrashDurabilityAndCorruptionQuarantine", func(t *testing.T) {
		// Pre-put / post-put fault injection leaves prior head intact (never partial).
		dir := t.TempDir()
		facets, _ := rsBuildRestartFacets(t, ctx, sc, aud, now)
		st, err := localstore.Open(dir, localstore.WithClock(func() time.Time { return now }))
		if err != nil {
			t.Fatal(err)
		}
		ret := self.DefaultRetentionPolicy()
		pc, err := localstore.NewLocalPublisherConfig(st, &ret)
		if err != nil {
			t.Fatal(err)
		}
		faultObj := &q0FaultObjectStore{inner: pc.Objects}
		pc.Objects = faultObj
		pub, err := self.NewLocalPublisher(pc)
		if err != nil {
			t.Fatal(err)
		}
		wm, _ := pc.Revocations.RevocationWatermark(ctx, subj, pk)
		inc := self.Incarnation{Schema: self.SchemaVersion, Subject: subj, InstanceID: "i-41", Role: self.IncarnationRolePrimary, ConfigRef: cfgA, StartedAt: now}
		h1, _ := q0StageAndPublish(t, ctx, pub, inc, 1, nil, "g-1", "", "pin-1", sc.Initial.Policy, "disc-1", wm, 1, cfgA, now, aud, basePins(), facets)
		faultObj.failNext.Store(true)
		if _, err := pub.StageObject(ctx, []byte(`{"x":1}`)); err == nil {
			t.Fatal("expected injected pre-put fault")
		}
		faultObj.failAfter.Store(true)
		if _, err := pub.StageObject(ctx, []byte(`{"x":2}`)); err == nil {
			t.Fatal("expected injected post-put fault")
		}
		hNow, _, ok, err := pub.ReadOnly().LoadHeadGeneration(ctx, subj, pk)
		if err != nil || !ok || hNow != h1 {
			t.Fatalf("head changed after staging faults: before=%+v after=%+v err=%v", h1, hNow, err)
		}
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
		// Corrupt an object file on disk and confirm reopen quarantines / rejects reading it.
		var objFile string
		_ = filepath.WalkDir(filepath.Join(dir, "objects"), func(p string, d os.DirEntry, werr error) error {
			if werr == nil && !d.IsDir() && objFile == "" && !strings.HasPrefix(d.Name(), ".") {
				objFile = p
			}
			return nil
		})
		if objFile == "" {
			t.Fatal("expected at least one persisted object file")
		}
		if err := os.WriteFile(objFile, []byte("truncated"), 0o600); err != nil {
			t.Fatal(err)
		}
		st2, err := localstore.Open(dir, localstore.WithClock(func() time.Time { return now.Add(time.Minute) }))
		if err == nil {
			defer func() { _ = st2.Close() }()
			pc2, perr := localstore.NewLocalPublisherConfig(st2, nil)
			if perr == nil {
				pub2, _ := self.NewLocalPublisher(pc2)
				if _, _, _, lerr := pub2.ReadOnly().LoadHeadGeneration(ctx, subj, pk); lerr == nil {
					t.Fatal("expected truncated object to fail/quarantine on LoadHeadGeneration")
				}
			}
		}
		q0LogOutcome(t, "C18", "disk", "pass", "staging_faults_safe=true,truncated_object_detected=true")
	})

	t.Run("C20_DeletionRestoreAndRevocationSurvival", func(t *testing.T) {
		dir := t.TempDir()
		facets, _ := rsBuildRestartFacets(t, ctx, sc, aud, now)
		env := q0NewEnv(t, dir, now, aud, cfgA, self.HostState{}, baseLedger("L9", "hs-1", now), nil, &q0InvSource{})
		wm, _ := env.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
		env.host = baseHost("i-41", "", cfgA, "hs-1", wm, now)
		h1, _ := q0StageAndPublish(t, ctx, env.pub, env.host.Incarnation, 1, nil, "g-1", "", "pin-1", sc.Initial.Policy, "disc-1", wm, 1, cfgA, now, aud, basePins(), facets)
		// Warm cache, then revoke statements and restoreAsSuccessor from g-1.
		bind := self.ReadingBinding{
			Audience: aud, Profile: self.ReadingProfileWake, GenerationID: "g-1", MemoryPin: "pin-1",
			PolicyRevision: sc.Initial.Policy, DisclosureRevision: "disc-1", RevocationWatermark: wm,
			LedgerCheckpoint: "L9", CurrentConfigRef: cfgA, HostStateRevision: "hs-1",
			ValidUntil: now.Add(time.Hour), Limits: env.lim,
		}
		if _, err := env.reader.ReadPrepared(ctx, self.ReadRequest{Binding: bind, HostState: &env.host, Ledger: &env.ledger, LedgerIsolated: true, Limits: env.lim}); err != nil {
			t.Fatal(err)
		}
		wm2, err := env.pub.RecordRevocation(ctx, self.RevocationRecord{
			Schema: self.SchemaVersion, ID: "rev-stmt-c20", Subject: subj, Partition: pk,
			SourceID: "statements", Revision: 1, RevokedAt: now.Add(time.Minute), Reason: "c20 revoke",
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := env.pub.RestoreAsSuccessor(ctx, self.RestoreAsSuccessorRequest{
			Incarnation: env.host.Incarnation, OwnerEpoch: 2, ExpectedHead: h1,
			TargetGenerationID: "g-1", NewGenerationID: "g-2", OperationID: "op-c20",
			AsOf: now.Add(time.Minute), ApprovedManifestDigest: self.DigestBytes([]byte("manifest-1")),
			CurrentMemoryPin: "pin-2", CurrentPolicyRevision: sc.Initial.Policy, CurrentDisclosureRev: "disc-1",
			CurrentConfigRef: cfgA, CurrentRevocationWM: wm2, LiveLedgerCheckpoint: "L9",
			LiveHostStateRevision: "hs-1", EvaluatorVersion: self.DefaultEvaluatorVersion,
		}); err == nil {
			t.Fatal("RestoreAsSuccessor unexpectedly restored a generation referencing a revoked source")
		}
		_ = env.reader.Close()
		_ = env.store.Close()
		env.reader, env.store = nil, nil
		// Reopen cold and confirm revocation persisted.
		env2 := q0NewEnv(t, dir, now.Add(2*time.Minute), aud, cfgA, baseHost("i-42", "i-41", cfgA, "hs-2", wm2, now.Add(2*time.Minute)), baseLedger("L9", "hs-2", now.Add(2*time.Minute)), nil, nil)
		rev, err := env2.pub.IsRevoked(ctx, subj, pk, "statements", "", nil)
		if err != nil || !rev {
			t.Fatalf("revocation did not survive reopen: rev=%v err=%v", rev, err)
		}
		q0LogOutcome(t, "C20", "disk", "pass", "restore_revoked_rejected=true,revocation_survived_reopen=true")
	})

	t.Run("C21_AuthorityInvarianceUnderSuiMutations", func(t *testing.T) {
		if self.PermissionRecheckRequired != "recheck_required" {
			t.Fatalf("unexpected PermissionRecheckRequired: %q", self.PermissionRecheckRequired)
		}
		var rf self.RelationshipFacet
		if rf.GrantsAuthority() {
			t.Fatal("RelationshipFacet must never grant authority")
		}
		// Static package import boundaries enforced by TestDependencyBoundaries in deps_test.go.
		adaRoot, err := filepath.Abs("..")
		if err != nil {
			t.Fatal(err)
		}
		if errs := checkAdaModuleBoundaries(adaRoot); len(errs) > 0 {
			t.Fatalf("dependency boundary violations: %v", errs)
		}
		q0LogOutcome(t, "C21", "static", "pass", "import_boundaries=clean,permission=recheck_required")
	})

	t.Run("Deferred_C15_C16_C19_DemoD", func(t *testing.T) {
		q0LogOutcome(t, "DemoD", "none", "not_run", "deferred_to_Q1_reflection")
		q0LogOutcome(t, "C15", "none", "not_run", "deferred_to_Q1_reflection")
		q0LogOutcome(t, "C16", "none", "not_run", "deferred_to_Q1_development_reader")
		q0LogOutcome(t, "C19", "none", "not_run", "deferred_to_Q2_shared_store")
	})
}

func q0FindClaim(t *testing.T, claims []self.Claim, id string) self.Claim {
	t.Helper()
	for _, c := range claims {
		if c.ID == id {
			return c
		}
	}
	t.Fatalf("claim %q not found", id)
	return self.Claim{}
}
