package self_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	selftatrix "github.com/WillBeebe/ada/adapters/self/tatrix"
	"github.com/WillBeebe/ada/adapters/self/wake"
	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/ada/self/internal/testscenario"
	coretatrix "github.com/WillBeebe/ada/tatrix"
)

type i1CountingDev struct {
	calls atomic.Int64
	inner self.ExperimentReader
}

func (d *i1CountingDev) ReadDevelopment(ctx context.Context, aud self.Audience, lim self.Limits) ([]self.DevelopmentEntry, self.SourceCoverage, error) {
	d.calls.Add(1)
	if d.inner == nil {
		return nil, self.SourceCoverage{SourceID: "development", Facet: self.FacetDevelopment, Status: self.CoverageUnavailable, Reason: "no inner", Diagnostic: self.DiagUnavailable}, nil
	}
	return d.inner.ReadDevelopment(ctx, aud, lim)
}

type i1Persistence struct {
	mu       sync.Mutex
	has      bool
	raw      []byte
	loads    atomic.Int64
	saves    atomic.Int64
	failSave atomic.Bool
}

func (p *i1Persistence) Load(_ context.Context, _ self.Audience) (self.QuestionJournalSnapshot, bool, error) {
	p.loads.Add(1)
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.has {
		return self.QuestionJournalSnapshot{}, false, nil
	}
	snap, err := self.DecodeQuestionJournalSnapshot(p.raw)
	return snap, true, err
}

func (p *i1Persistence) Save(_ context.Context, snap self.QuestionJournalSnapshot) error {
	p.saves.Add(1)
	if p.failSave.Load() {
		return errors.New("simulated journal save failure")
	}
	raw, err := snap.MarshalCanonical()
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.raw = raw
	p.has = true
	p.mu.Unlock()
	return nil
}

func i1MakeDevAdapter(t *testing.T, aud self.Audience, flags self.FeatureFlags, polRev string, cfg self.ConfigRef, now time.Time, rev selftatrix.RevocationReader) (*selftatrix.Adapter, self.DevelopmentFacet) {
	t.Helper()
	pk := aud.PartitionKey()
	rep := coretatrix.Report{
		Campaign: "synth-i1-camp",
		Pin:      "eval-pin-i1",
		Entries: []coretatrix.Entry{
			{
				ID: "n-i1-adopted", Status: "selected", Receipt: "rcpt-i1-1", CandidatePin: "pin-i1-1",
				Result: &coretatrix.Result{
					Decision: "advance", Candidate: "cand-i1-1",
					Evidence: string(self.DigestBytes([]byte("ev-i1-1"))),
					Reason:   "verified on independent holdout", Cohort: "eval", HoldoutVerified: true,
				},
			},
			{
				ID: "n-i1-failed", Status: "blocked", Receipt: "rcpt-i1-2", CandidatePin: "pin-i1-2",
				Result: &coretatrix.Result{
					Decision: "retire", Evidence: string(self.DigestBytes([]byte("ev-i1-2"))),
					Reason: "failed replication", Cohort: "eval",
				},
			},
		},
	}
	adoptRef := self.Ref{ID: "owner-adopt-i1", Revision: "r1", Digest: self.DigestBytes([]byte("adopt-i1")), ScopeRef: pk}
	receipt := selftatrix.StandaloneReceipt{
		Audience: aud, Report: rep, ConfigRef: cfg, ObservedAt: now.Add(-2 * time.Minute),
		EvaluatorPin: "eval-pin-i1", Population: "standard",
		NodeOwnerAdoptionRefs: map[string]self.Ref{"n-i1-adopted": adoptRef},
	}
	ps := self.ProposedStudySpec{
		Schema: self.SchemaVersion, ID: "study-prop-i1", Audience: aud,
		ControlRef: "ctrl-1", TreatmentRef: "treat-1", AssignmentEpoch: "ep-1",
		WorkloadDefinition: "w1", EvidencePermissions: []string{"eval-read"},
		Metrics: []string{"pass_rate"}, StopRules: []string{"stop on regression"},
		EvaluatorPin: "eval-pin-i1", HoldoutIdentity: "holdout-i1",
		RollbackCriteria: "revert if pass_rate drops", HumanReviewOnly: true,
		ProposedAt: now.Add(-time.Minute),
	}
	adp, err := selftatrix.NewAdapter(selftatrix.Config{
		Flags: flags, Audience: aud, PolicyRevision: polRev, ConfigRef: cfg,
		AsOf: now, RevocationReader: rev,
	}, []selftatrix.StandaloneReceipt{receipt}, nil, []self.ProposedStudySpec{ps})
	if err != nil {
		t.Fatalf("selftatrix.NewAdapter: %v", err)
	}
	buildFlags := flags
	buildFlags.DevelopmentReader = true
	buildAdp, err := selftatrix.NewAdapter(selftatrix.Config{
		Flags: buildFlags, Audience: aud, PolicyRevision: polRev, ConfigRef: cfg,
		AsOf: now, RevocationReader: rev,
	}, []selftatrix.StandaloneReceipt{receipt}, nil, []self.ProposedStudySpec{ps})
	if err != nil {
		t.Fatalf("buildAdp: %v", err)
	}
	bi, _, err := buildAdp.BuildInput(t.Context(), aud, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildInput: %v", err)
	}
	df, err := self.BuildDevelopmentFacet(t.Context(), bi, self.DefaultLimits())
	if err != nil {
		t.Fatalf("BuildDevelopmentFacet: %v", err)
	}
	return adp, df
}

func i1ReaderCfg(env *q0Env, flags self.FeatureFlags, revUnc *atomic.Bool, admitVer *atomic.Uint64) self.ReaderConfig {
	return self.ReaderConfig{
		Flags:          flags,
		Generations:    env.pub.ReadOnly(),
		Revocations:    env.pubCfg.Revocations,
		Authorizer:     env.auth,
		LedgerIsolated: true,
		Clock: func() time.Time {
			env.mu.RLock()
			defer env.mu.RUnlock()
			return env.now
		},
		AdmissionGuard: func(_ context.Context, _ self.Audience, fn func() error) error {
			env.mu.RLock()
			defer env.mu.RUnlock()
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
			return env.host.Clone(), nil
		},
		LiveLedger: func(context.Context, self.Audience) (self.LiveLedgerSnapshot, bool, error) {
			return env.ledger.Clone(), true, nil
		},
	}
}

func i1Pins() []self.SourcePin {
	return []self.SourcePin{
		{SourceID: "builds", Placement: "seat-a", Lineage: "lin-b", Role: self.RolePrimary, Schema: "v1", Boundary: "b18", Revision: "r18", Digest: self.DigestBytes([]byte("builds")), Required: true, Coverage: self.CoverageComplete},
		{SourceID: "statements", Placement: "seat-a", Lineage: "lin-s", Role: self.RolePrimary, Schema: "v1", Boundary: "s1", Revision: "r1", Digest: self.DigestBytes([]byte("statements")), Required: false, Coverage: self.CoverageComplete},
	}
}

func i1Host(aud self.Audience, inst, pred string, cfg self.ConfigRef, polRev, hsRev, wm string, ts time.Time) self.HostState {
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

func i1Ledger(aud self.Audience, cp, hsRev string, ts time.Time) self.LiveLedgerSnapshot {
	pk := aud.PartitionKey()
	return self.LiveLedgerSnapshot{
		Schema: self.SchemaVersion, Audience: aud, Checkpoint: cp,
		OpenDuties: []self.DutyRef{{ID: "duty-1", Task: aud.Task, Target: "build-18", Owner: "operator-01", Status: "open", ScopeRef: pk}},
		Holds:      []string{"hold-1"}, Vetoes: []string{},
		Operations:        []self.OperationRef{{ID: "op-7", Outcome: "unknown", DispatchCount: 1, Owner: "operator-01", ScopeRef: pk}},
		Delivery:          &self.ReceiptRef{Ref: "del-17", Kind: "delivery", For: "build-17", Task: aud.Task, Purpose: aud.Purpose},
		HostStateRevision: hsRev, CapturedAt: ts,
	}
}

func i1Binding(aud self.Audience, prof self.ReadingProfile, gen self.Generation, host self.HostState, ledger self.LiveLedgerSnapshot, cfg self.ConfigRef, now time.Time, lim self.Limits) self.ReadingBinding {
	return self.ReadingBinding{
		Audience: aud, Profile: prof, GenerationID: gen.GenerationID,
		MemoryPin: gen.Cut.MemoryPin, PolicyRevision: host.PolicyRevision,
		DisclosureRevision: host.DisclosureRevision, RevocationWatermark: host.RevocationWatermark,
		LedgerCheckpoint: ledger.Checkpoint, CurrentConfigRef: cfg,
		HostStateRevision: host.HostStateRevision, ValidUntil: now.Add(time.Hour),
		Limits: lim,
	}
}

// TestI1StaticImportBoundaries (C21) verifies production ada/self never imports
// ada/adapters/self or sharedstore, and production ada/cmd/ada and
// ada/internal/adacli never import sharedstore, mater/checkpoint, or fencedstaging.
func TestI1StaticImportBoundaries(t *testing.T) {
	adaRoot, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, sub := range []string{"self", "cmd/ada", "internal/adacli"} {
		dir := filepath.Join(adaRoot, sub)
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, werr error) error {
			if werr != nil || d.IsDir() || !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
				return werr
			}
			f, perr := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
			if perr != nil {
				return perr
			}
			for _, spec := range f.Imports {
				imp, uerr := strconv.Unquote(spec.Path.Value)
				if uerr != nil {
					continue
				}
				if strings.Contains(imp, "sharedstore") || strings.Contains(imp, "mater/checkpoint") || strings.Contains(imp, "fencedstaging") {
					t.Errorf("%s imports forbidden sharedstore/checkpoint package %q", path, imp)
				}
				if sub == "self" && strings.HasPrefix(imp, "github.com/WillBeebe/ada/adapters/self") {
					t.Errorf("%s imports forbidden adapter %q", path, imp)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("caseID=I1_C21_imports backend=static outcome=pass detail=self_no_adapters=true,self_and_cmd_no_sharedstore=true")
}

func TestI1FailClosedFlagsSharedStoreAndPersistenceRollback(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 2, 1, 18, 0, 0, 0, time.UTC)
	aud := s6Audience("task-i1-fc")
	pk := aud.PartitionKey()
	cfg := rsConfigRef("cfg-a", "r1")
	env := q0NewEnv(t, "", now, aud, cfg, i1Host(aud, "i-1", "", cfg, "policy-1", "hs-1", "wm-0", now), i1Ledger(aud, "L1", "hs-1", now), nil, nil)
	defer func() { _ = env.store.Close(); _ = env.reader.Close() }()

	dev := &i1CountingDev{}
	pers := &i1Persistence{}
	ws := &s6WakeSink{}
	prop := &s6Proposer{fn: func(context.Context, self.Reading, self.Question) (self.Proposal, bool, error) {
		return self.Proposal{}, false, nil
	}}

	// Enabled=false across all 4 (dev, ref) pairs + SharedStore=true in host or reader flags fail closed.
	for _, flags := range []self.FeatureFlags{
		{Enabled: false, DevelopmentReader: false, Reflection: false},
		{Enabled: false, DevelopmentReader: true, Reflection: false},
		{Enabled: false, DevelopmentReader: false, Reflection: true},
		{Enabled: false, DevelopmentReader: true, Reflection: true},
		{Enabled: true, SharedStore: true},
		{Enabled: true, DevelopmentReader: true, Reflection: true, SharedStore: true},
	} {
		rc := i1ReaderCfg(env, flags, nil, nil)
		if _, err := self.NewSelfHost(ctx, self.SelfHostConfig{
			Flags: flags, Audience: aud, Reader: rc, Development: dev,
			Reflection: s6Policy(), Persistence: pers, WakeSink: ws, Proposer: prop,
		}); !errors.Is(err, self.ErrUnavailable) {
			t.Fatalf("flags=%+v got %v, want ErrUnavailable", flags, err)
		}
	}
	rcShared := i1ReaderCfg(env, self.FeatureFlags{Enabled: true, SharedStore: true}, nil, nil)
	if _, err := self.NewSelfHost(ctx, self.SelfHostConfig{
		Flags: self.FeatureFlags{Enabled: true}, Audience: aud, Reader: rcShared,
	}); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("reader SharedStore got %v, want ErrUnavailable", err)
	}
	if dev.calls.Load() != 0 || pers.loads.Load() != 0 || pers.saves.Load() != 0 || ws.calls.Load() != 0 || prop.calls.Load() != 0 {
		t.Fatalf("disabled/sharedstore construction touched collaborators: dev=%d load=%d save=%d wake=%d prop=%d",
			dev.calls.Load(), pers.loads.Load(), pers.saves.Load(), ws.calls.Load(), prop.calls.Load())
	}

	// Mismatched reader flags, Journal+Persistence ambiguity, and partial/invalid event bounds fail closed.
	rcMis := i1ReaderCfg(env, self.FeatureFlags{Enabled: true, Reflection: false}, nil, nil)
	if _, err := self.NewSelfHost(ctx, self.SelfHostConfig{
		Flags: self.FeatureFlags{Enabled: true, Reflection: true}, Audience: aud, Reader: rcMis,
	}); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("mismatched reader flags got %v, want ErrInvalid", err)
	}
	j, _ := self.NewQuestionJournal(aud)
	if _, err := self.NewSelfHost(ctx, self.SelfHostConfig{
		Flags: self.FeatureFlags{Enabled: true, Reflection: true}, Audience: aud,
		Reader: i1ReaderCfg(env, self.FeatureFlags{}, nil, nil), Journal: j, Persistence: pers,
	}); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("both Journal and Persistence got %v, want ErrInvalid", err)
	}
	for _, badEv := range []self.EventConsumerConfig{
		{MaxQueue: 4, MaxBatch: 0, MaxItemBytes: 1024},
		{MaxQueue: 4, MaxBatch: 5, MaxItemBytes: 1024},
		{MaxQueue: -1, MaxBatch: 1, MaxItemBytes: 1024},
		{MaxQueue: self.MaxListItems + 1, MaxBatch: 1, MaxItemBytes: 1024},
		{MaxQueue: 1, MaxBatch: 1, MaxItemBytes: self.MaxObjectBytes + 1},
	} {
		if _, err := self.NewSelfHost(ctx, self.SelfHostConfig{
			Flags: self.FeatureFlags{Enabled: true, Reflection: true}, Audience: aud,
			Reader: i1ReaderCfg(env, self.FeatureFlags{}, nil, nil), Events: badEv,
		}); !errors.Is(err, self.ErrInvalid) {
			t.Fatalf("badEv=%+v got %v, want ErrInvalid", badEv, err)
		}
	}

	// Zero event consumer bounds disable enqueue/consume fail-closed; pre-wake save failure rolls back with 0 wakes.
	pers.failSave.Store(true)
	h, err := self.NewSelfHost(ctx, self.SelfHostConfig{
		Flags: self.FeatureFlags{Enabled: true, Reflection: true}, Audience: aud,
		Reader: i1ReaderCfg(env, self.FeatureFlags{}, nil, nil), Reflection: s6Policy(),
		Persistence: pers, WakeSink: ws,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = h.Close() }()
	if h.EventConsumerEnabled() {
		t.Fatal("expected EventConsumerEnabled=false on zero bounds")
	}
	if err := h.EnqueueEvent(self.HostEvent{ID: "e-1", Kind: self.HostEventQuestion, Audience: aud}); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("zero-bounds EnqueueEvent got %v, want ErrInvalid", err)
	}
	if _, err := h.DrainEvents(ctx, 1); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("zero-bounds DrainEvents got %v, want ErrInvalid", err)
	}
	qReq := self.QuestionRequest{
		Audience: aud, ObjectiveRef: s6Ref("obj-1", pk), AdmittedObjective: true,
		Topic: "rollback-on-save-fail", TriggerRef: s6Ref("t-rb", pk), TriggerKind: self.TriggerVerifiedEvidence,
		ResolutionMethod: "inspect", NextReviewCondition: "next", EstimatedCost: 5,
	}
	if res, err := h.RecordQuestion(ctx, qReq); !errors.Is(err, self.ErrOutcomeUncertain) || res.Created || ws.calls.Load() != 0 {
		t.Fatalf("pre-wake save fail: res=%+v err=%v wakes=%d", res, err, ws.calls.Load())
	}
	snap, err := h.SnapshotJournal(ctx)
	if err != nil || len(snap.Questions) != 0 {
		t.Fatalf("journal not rolled back after save failure: len=%d err=%v", len(snap.Questions), err)
	}
	// Recover save and confirm the exact same question now commits & wakes once.
	pers.failSave.Store(false)
	if res, err := h.RecordQuestion(ctx, qReq); err != nil || !res.Created || !res.WakeEmitted || ws.calls.Load() != 1 {
		t.Fatalf("post-recovery RecordQuestion: res=%+v err=%v wakes=%d", res, err, ws.calls.Load())
	}
	t.Logf("caseID=I1_fail_closed backend=memory outcome=pass detail=sharedstore_rejected=true,enabled_false_rejected=true,pre_wake_rollback=true")
}

func TestI1FourSwitchMatrixAndRollbackDrill(t *testing.T) {
	ctx := t.Context()
	sc, err := testscenario.LoadDefault()
	if err != nil {
		t.Fatal(err)
	}
	now := sc.ClockTime
	aud := self.Audience{
		Tenant: sc.Audience.Tenant, Subject: sc.Audience.Subject, Principal: sc.Audience.Principal,
		Conversation: sc.Audience.Conversation, Purpose: sc.Audience.Purpose, Task: sc.Audience.Task,
	}
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	cfgA := rsConfigRef("cfg-a", "r1")

	rows := []struct {
		name string
		dev  bool
		ref  bool
	}{
		{"off_off", false, false},
		{"on_off", true, false},
		{"off_on", false, true},
		{"on_on", true, true},
	}
	for idx, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			rowNow := now
			env := q0NewEnv(t, t.TempDir(), rowNow, aud, cfgA, self.HostState{}, i1Ledger(aud, "L9", "hs-1", rowNow), nil, nil)
			defer func() { _ = env.store.Close(); _ = env.reader.Close() }()
			wm, _ := env.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
			env.host = i1Host(aud, "i-41", "", cfgA, sc.Initial.Policy, "hs-1", wm, rowNow)
			flags := self.FeatureFlags{Enabled: true, DevelopmentReader: row.dev, Reflection: row.ref}

			rawAdp, devFacet := i1MakeDevAdapter(t, aud, flags, sc.Initial.Policy, cfgA, rowNow, env.pubCfg.Revocations)
			devCount := &i1CountingDev{inner: rawAdp}
			facets, _ := rsBuildRestartFacets(t, ctx, sc, aud, rowNow)
			devFP, err := devFacet.FacetPayload([]string{"tatrix"})
			if err != nil {
				t.Fatal(err)
			}
			facets[self.FacetDevelopment] = devFP
			head1, gen1 := q0StageAndPublish(t, ctx, env.pub, env.host.Incarnation, 1, nil, "g-1", "", "pin-1", sc.Initial.Policy, "disc-1", wm, 1, cfgA, rowNow, aud, i1Pins(), facets)
			bind1 := i1Binding(aud, self.ReadingProfileWake, gen1, env.host, env.ledger, cfgA, rowNow, env.lim)

			pers := &i1Persistence{}
			memWake := wake.NewMemoryEmitter(16)
			wakeAdp, err := wake.New(wake.Config{Flags: flags, Subject: subj, Emitter: memWake, Clock: func() time.Time { return rowNow }})
			if err != nil {
				t.Fatal(err)
			}
			prop := &s6Proposer{fn: func(_ context.Context, _ self.Reading, q self.Question) (self.Proposal, bool, error) {
				return self.Proposal{
					Schema: self.SchemaVersion, ID: "p-row-" + row.name, QuestionRef: s6Ref(q.ID, pk),
					Origin: self.OriginHypothesized, Method: "scripted", Hypotheses: []string{"check holdout"},
					Questions: []string{}, CorrectionRequests: []string{}, ExperimentSuggestions: []string{},
				}, true, nil
			}}
			h, err := self.NewSelfHost(ctx, self.SelfHostConfig{
				Flags: flags, Audience: aud, Reader: i1ReaderCfg(env, flags, nil, nil),
				Development: devCount, Reflection: s6Policy(), Persistence: pers,
				WakeSink: wakeAdp, Proposer: prop,
				Events: self.EventConsumerConfig{MaxQueue: 16, MaxBatch: 8, MaxItemBytes: self.MaxObjectBytes},
			})
			if err != nil {
				t.Fatal(err)
			}

			// 1. Inspect reading and development facet (read-only ops must never write persistence).
			savesBeforeRead := pers.saves.Load()
			rd, err := h.Read(ctx, bind1, env.ledger, env.lim)
			if err != nil {
				t.Fatal(err)
			}
			hasDevItem := slices.ContainsFunc(rd.Optional, func(it self.ReadingItem) bool { return it.Facet == self.FacetDevelopment })
			hasDevDisabled := slices.ContainsFunc(rd.Unavailable, func(c self.SourceCoverage) bool {
				return c.Facet == self.FacetDevelopment && c.Status == self.CoverageUnavailable && c.Reason == "development reader disabled"
			})
			devRes, err := h.Development(ctx, bind1, env.lim)
			if err != nil {
				t.Fatal(err)
			}
			if row.ref {
				if _, qerr := h.Questions(ctx, bind1, env.lim); qerr != nil {
					t.Fatalf("read-only Questions: %v", qerr)
				}
				if _, serr := h.SnapshotJournal(ctx); serr != nil {
					t.Fatalf("read-only SnapshotJournal: %v", serr)
				}
				if pers.saves.Load() != savesBeforeRead {
					t.Fatalf("read-only inspection wrote journal persistence: before=%d after=%d", savesBeforeRead, pers.saves.Load())
				}
			}
			if !row.dev {
				if hasDevItem || !hasDevDisabled || devCount.calls.Load() != 0 || devRes.Coverage.Status != self.CoverageUnavailable || len(devRes.Entries) != 0 {
					t.Fatalf("dev=off mismatch: hasDevItem=%v hasDevDisabled=%v devCalls=%d devRes=%+v", hasDevItem, hasDevDisabled, devCount.calls.Load(), devRes)
				}
			} else {
				if !hasDevItem || hasDevDisabled || devCount.calls.Load() == 0 || devRes.Coverage.Status != self.CoverageComplete || len(devRes.Entries) == 0 {
					t.Fatalf("dev=on mismatch: hasDevItem=%v hasDevDisabled=%v devCalls=%d devRes=%+v", hasDevItem, hasDevDisabled, devCount.calls.Load(), devRes)
				}
			}

			// 2. Reflection & event consumer independence.
			disc := self.DiscrepancyRequest{
				Audience: aud, ObjectiveRef: s6Ref("obj-1", pk), AdmittedObjective: true,
				Topic: "row-" + row.name, TriggerRef: s6Ref("trig-d", pk),
				ResolutionMethod: "eval", NextReviewCondition: "next", EstimatedCost: 5,
				WindowA: s6Window(t, "w1", "standard", [7]int{7, 3, 0, 0, 0, 0, 0}, rowNow),
				WindowB: s6Window(t, "w2", "standard", [7]int{6, 4, 0, 0, 0, 0, 0}, rowNow),
			}
			if !row.ref {
				if err := h.EnqueueEvent(self.HostEvent{ID: "ev-d1", Kind: self.HostEventDiscrepancy, Audience: aud, Discrepancy: &disc}); !errors.Is(err, self.ErrUnavailable) {
					t.Fatalf("ref=off EnqueueEvent got %v, want ErrUnavailable", err)
				}
				if _, err := h.RecordQuestion(ctx, self.QuestionRequest{Audience: aud}); !errors.Is(err, self.ErrUnavailable) {
					t.Fatalf("ref=off RecordQuestion got %v, want ErrUnavailable", err)
				}
				if _, err := h.SnapshotJournal(ctx); !errors.Is(err, self.ErrUnavailable) {
					t.Fatalf("ref=off SnapshotJournal got %v, want ErrUnavailable", err)
				}
				if pers.loads.Load() != 0 || pers.saves.Load() != 0 || len(memWake.Events()) != 0 || prop.calls.Load() != 0 {
					t.Fatalf("ref=off touched reflection deps: loads=%d saves=%d wakes=%d prop=%d",
						pers.loads.Load(), pers.saves.Load(), len(memWake.Events()), prop.calls.Load())
				}
			} else {
				// Development event rejected when dev=off; allowed (no launch) when dev=on.
				de := self.DevelopmentEntry{
					Schema: self.SchemaVersion, ID: "de-obs-1", Stage: self.DevReplicated,
					ChangeReason: "verified cohort", ConfigRef: cfgA, ObservedAt: rowNow,
				}
				if !row.dev {
					if err := h.EnqueueEvent(self.HostEvent{ID: "ev-dev-off", Kind: self.HostEventDevelopment, Audience: aud, DevelopmentEntry: &de, Discrepancy: &disc}); err != nil {
						t.Fatal(err)
					}
					if _, _, cerr := h.ConsumeNext(ctx); !errors.Is(cerr, self.ErrUnavailable) {
						t.Fatalf("off/on dev event got %v, want ErrUnavailable", cerr)
					}
					// Qualifying non-study discrepancy creates 1 question + 1 wake; replay creates 0.
					if err := h.EnqueueEvent(self.HostEvent{ID: "ev-d1", Kind: self.HostEventDiscrepancy, Audience: aud, Discrepancy: &disc}); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := h.EnqueueEvent(self.HostEvent{ID: "ev-dev-on", Kind: self.HostEventDevelopment, Audience: aud, DevelopmentEntry: &de, Discrepancy: &disc}); err != nil {
						t.Fatal(err)
					}
				}
				out1, ok, cerr := h.ConsumeNext(ctx)
				if cerr != nil || !ok || !out1.Processed || out1.Result == nil || !out1.Result.Created || !out1.WakeEmitted {
					t.Fatalf("ref=on first discrepancy: out=%+v ok=%v err=%v", out1, ok, cerr)
				}
				// Duplicate replay does not multiply questions or wakes.
				if err := h.EnqueueEvent(self.HostEvent{ID: "ev-d-dup", Kind: self.HostEventDiscrepancy, Audience: aud, Discrepancy: &disc}); err != nil {
					t.Fatal(err)
				}
				outDup, ok, cerr := h.ConsumeNext(ctx)
				if cerr != nil || !ok || !outDup.DuplicateCoalesced || outDup.WakeEmitted {
					t.Fatalf("ref=on dup discrepancy: out=%+v ok=%v err=%v", outDup, ok, cerr)
				}
				// Propose hypothesized explanation (never multiplies or wakes).
				rdProp := s6Reading(aud, rowNow)
				rdProp.Binding.RevocationWatermark = wm
				pr, perr := h.ProposeForQuestion(ctx, self.ProposeRequest{
					Audience: aud, Reading: rdProp, QuestionID: out1.Result.Question.ID,
				})
				if perr != nil || !pr.Admitted || pr.Disposition != self.DispositionHypothesized {
					t.Fatalf("ProposeForQuestion: %+v err=%v", pr, perr)
				}
				qs, qerr := h.Questions(ctx, bind1, env.lim)
				if qerr != nil || len(qs.Questions) != 1 || len(memWake.Events()) != 1 {
					t.Fatalf("expected 1 open question and 1 wake, got qs=%d wakes=%d err=%v", len(qs.Questions), len(memWake.Events()), qerr)
				}
			}
			if err := h.Close(); err != nil {
				t.Fatal(err)
			}

			// 3. Post-row rollback drill (conformance.md): disable both switches, add a new hold AND a newly revoked source.
			env.mu.Lock()
			rowNow = rowNow.Add(5 * time.Minute)
			env.now = rowNow
			holdID := fmt.Sprintf("hold-rollback-%d", idx)
			env.ledger.Checkpoint = "L10"
			env.ledger.HostStateRevision = "hs-2"
			env.ledger.Holds = append(slices.Clone(env.ledger.Holds), holdID)
			env.ledger.CapturedAt = rowNow
			revSrc := "tatrix"
			if _, err := env.pub.RecordRevocation(ctx, self.RevocationRecord{
				Schema: self.SchemaVersion, ID: "rev-rb-" + row.name, Subject: subj, Partition: pk,
				SourceID: revSrc, Revision: 1, RevokedAt: rowNow, Reason: "post-row revoke",
			}); err != nil {
				env.mu.Unlock()
				t.Fatal(err)
			}
			wm2, _ := env.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
			env.host = i1Host(aud, "i-41", "", cfgA, sc.Initial.Policy, "hs-2", wm2, rowNow)
			facets2, _ := rsBuildRestartFacets(t, ctx, sc, aud, rowNow)
			pins2 := i1Pins()
			_, gen2 := q0StageAndPublish(t, ctx, env.pub, env.host.Incarnation, 1, &head1, "g-2", gen1.GenerationID, "pin-2", sc.Initial.Policy, "disc-1", wm2, 2, cfgA, rowNow, aud, pins2, facets2)
			env.mu.Unlock()

			bind2 := i1Binding(aud, self.ReadingProfileWake, gen2, env.host, env.ledger, cfgA, rowNow, env.lim)
			offFlags := self.FeatureFlags{Enabled: true, DevelopmentReader: false, Reflection: false}
			hOff, err := self.NewSelfHost(ctx, self.SelfHostConfig{
				Flags: offFlags, Audience: aud, Reader: i1ReaderCfg(env, offFlags, nil, nil),
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = hOff.Close() }()
			rdOff, err := hOff.Read(ctx, bind2, env.ledger, env.lim)
			if err != nil {
				t.Fatalf("rollback Read: %v", err)
			}
			// Compare directly against a plain Q0 SelfReader on identical current inputs.
			q0Reader, err := self.NewSelfReader(i1ReaderCfg(env, offFlags, nil, nil))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = q0Reader.Close() }()
			rdQ0, err := q0Reader.Read(ctx, bind2, env.ledger, env.lim)
			if err != nil {
				t.Fatalf("q0 Read: %v", err)
			}
			rawOff, _ := self.CanonicalJSON(rdOff)
			rawQ0, _ := self.CanonicalJSON(rdQ0)
			if !bytes.Equal(rawOff, rawQ0) {
				t.Fatalf("rollback reading diverged from Q0:\noff=%s\nq0=%s", rawOff, rawQ0)
			}
			// Stale pre-revocation binding is rejected against the updated revocation watermark.
			if _, serr := hOff.Read(ctx, bind1, env.ledger, env.lim); serr == nil {
				t.Fatal("stale pre-revocation binding unexpectedly succeeded after rollback")
			}
			if !bytes.Contains(rawOff, []byte(holdID)) {
				t.Fatalf("rollback reading missing new hold %q", holdID)
			}
			if bytes.Contains(rawOff, []byte("n-i1-adopted")) || bytes.Contains(rawOff, []byte("study-prop-i1")) {
				t.Fatalf("rollback reading leaked revoked/disabled development content")
			}
			if len(env.ledger.OpenDuties) > 0 && !bytes.Contains(rawOff, []byte(env.ledger.OpenDuties[0].ID)) {
				t.Fatalf("rollback dropped live duty %q", env.ledger.OpenDuties[0].ID)
			}
		})
	}
	t.Logf("caseID=I1_matrix_4rows backend=disk outcome=pass detail=rows=4,rollback_hold_and_revoke_verified=4,q0_parity=byte_identical")
}

func TestI1EventConsumerBoundsAntiSelfTriggerAntiLaunchAndRevocation(t *testing.T) {
	ctx := t.Context()
	sc, err := testscenario.LoadDefault()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 2, 1, 20, 0, 0, 0, time.UTC)
	aud := s6Audience("task-i1-ev")
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	cfgA := rsConfigRef("cfg-a", "r1")
	env := q0NewEnv(t, "", now, aud, cfgA, self.HostState{}, i1Ledger(aud, "L1", "hs-1", now), nil, nil)
	defer func() { _ = env.store.Close(); _ = env.reader.Close() }()
	wm, _ := env.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
	env.host = i1Host(aud, "i-1", "", cfgA, sc.Initial.Policy, "hs-1", wm, now)
	facets, _ := rsBuildRestartFacets(t, ctx, sc, aud, now)
	head1, gen1 := q0StageAndPublish(t, ctx, env.pub, env.host.Incarnation, 1, nil, "g-1", "", "pin-1", sc.Initial.Policy, "disc-1", wm, 1, cfgA, now, aud, i1Pins(), facets)
	bind1 := i1Binding(aud, self.ReadingProfileWake, gen1, env.host, env.ledger, cfgA, now, env.lim)

	var revUnc atomic.Bool
	var admitVer atomic.Uint64
	admitVer.Store(1)
	flags := self.FeatureFlags{Enabled: true, DevelopmentReader: true, Reflection: true}
	rawAdp, _ := i1MakeDevAdapter(t, aud, flags, sc.Initial.Policy, cfgA, now, env.pubCfg.Revocations)
	pers := &i1Persistence{}
	ws := &s6WakeSink{}
	evCfg := self.EventConsumerConfig{MaxQueue: 3, MaxBatch: 2, MaxItemBytes: 8192}
	newHost := func() *self.SelfHost {
		t.Helper()
		h, herr := self.NewSelfHost(ctx, self.SelfHostConfig{
			Flags: flags, Audience: aud, Reader: i1ReaderCfg(env, flags, &revUnc, &admitVer),
			Development: rawAdp, Reflection: s6Policy(), Persistence: pers, WakeSink: ws, Events: evCfg,
		})
		if herr != nil {
			t.Fatal(herr)
		}
		return h
	}
	h := newHost()
	defer func() { _ = h.Close() }()

	// Seed one open question with LabelRefs=["L-open"] and one proposal.
	qRes, err := h.RecordQuestion(ctx, self.QuestionRequest{
		Audience: aud, ObjectiveRef: s6Ref("obj-1", pk), AdmittedObjective: true,
		Topic: "unanswered-q", TriggerRef: s6Ref("t-open", pk), TriggerKind: self.TriggerVerifiedEvidence,
		ResolutionMethod: "inspect", NextReviewCondition: "next", EstimatedCost: 5,
		LabelRefs: []string{"L-open"},
	})
	if err != nil || !qRes.Created || !qRes.WakeEmitted {
		t.Fatalf("seed question: res=%+v err=%v", qRes, err)
	}
	openQID, openDK := qRes.Question.ID, qRes.DedupKey
	mp := self.Proposal{
		Schema: self.SchemaVersion, ID: "p-seed-1", QuestionRef: s6Ref(openQID, pk),
		Origin: self.OriginHypothesized, Method: "scripted", Hypotheses: []string{"h1"},
		Questions: []string{}, CorrectionRequests: []string{}, ExperimentSuggestions: []string{},
	}
	rdSeed := s6Reading(aud, now)
	rdSeed.Binding.RevocationWatermark = wm
	if _, err := h.ProposeForQuestion(ctx, self.ProposeRequest{
		Audience: aud, Reading: rdSeed, QuestionID: openQID, ManualProposal: &mp,
	}); err != nil {
		t.Fatal(err)
	}

	// Queue bounds: cross-audience, oversized, duplicate ID, overflow, and DrainEvents > MaxBatch.
	if err := h.EnqueueEvent(self.HostEvent{ID: "x-aud", Kind: self.HostEventQuestion, Audience: s6Audience("other")}); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("cross-audience enqueue got %v, want ErrUnavailable", err)
	}
	huge := self.HostEvent{ID: "huge", Kind: self.HostEventRetryWake, Audience: aud, RetryReason: strings.Repeat("x", 9000)}
	if err := h.EnqueueEvent(huge); !errors.Is(err, self.ErrBudgetExceeded) {
		t.Fatalf("oversized enqueue got %v, want ErrBudgetExceeded", err)
	}
	for i := 1; i <= 3; i++ {
		if err := h.EnqueueEvent(self.HostEvent{ID: fmt.Sprintf("q-%d", i), Kind: self.HostEventRetryWake, Audience: aud, DedupKey: openDK}); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}
	if err := h.EnqueueEvent(self.HostEvent{ID: "q-1", Kind: self.HostEventRetryWake, Audience: aud, DedupKey: openDK}); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("dup queued id got %v, want ErrConflict", err)
	}
	if err := h.EnqueueEvent(self.HostEvent{ID: "q-4", Kind: self.HostEventRetryWake, Audience: aud, DedupKey: openDK}); !errors.Is(err, self.ErrBudgetExceeded) {
		t.Fatalf("queue overflow got %v, want ErrBudgetExceeded", err)
	}
	if _, err := h.DrainEvents(ctx, 3); !errors.Is(err, self.ErrBudgetExceeded) {
		t.Fatalf("drain > maxBatch got %v, want ErrBudgetExceeded", err)
	}
	goroutinesBefore := runtime.NumGoroutine()
	outs, err := h.DrainEvents(ctx, 0) // defaults to MaxBatch=2
	if err != nil || len(outs) != 2 || h.QueueLen() != 1 || runtime.NumGoroutine() > goroutinesBefore {
		t.Fatalf("drain batch=2: len=%d qlen=%d err=%v", len(outs), h.QueueLen(), err)
	}
	if _, _, err := h.ConsumeNext(ctx); err != nil || h.QueueLen() != 0 {
		t.Fatalf("consume remaining: qlen=%d err=%v", h.QueueLen(), err)
	}

	// Anti-self-trigger (live AND after restore from persistence) + anti-launch.
	qRef := s6Ref(openQID, pk)
	pRef := s6Ref("p-seed-1", pk)
	deVerified := self.DevelopmentEntry{
		Schema: self.SchemaVersion, ID: "de-ok", Stage: self.DevTested,
		ChangeReason: "tested", ConfigRef: cfgA, ObservedAt: now,
	}
	deProposed := deVerified
	deProposed.ID, deProposed.Stage = "de-prop", self.DevProposed
	selfEvents := []self.HostEvent{
		{ID: "st-src-q", Kind: self.HostEventQuestion, SourceKind: "question", Audience: aud},
		{ID: "st-src-p", Kind: self.HostEventQuestion, SourceKind: "proposal", Audience: aud},
		{ID: "st-src-w", Kind: self.HostEventQuestion, SourceKind: "wake", Audience: aud},
		{ID: "st-src-r", Kind: self.HostEventQuestion, SourceKind: "reflection_result", Audience: aud},
		{ID: "st-src-j", Kind: self.HostEventQuestion, SourceKind: "journal", Audience: aud},
		{ID: "st-kind-p", Kind: self.HostEventProposal, Audience: aud},
		{ID: "st-qref", Kind: self.HostEventQuestion, Audience: aud, QuestionRef: &qRef},
		{ID: "st-tref-q", Kind: self.HostEventQuestion, Audience: aud, TriggerRef: &qRef},
		{ID: "st-tref-p", Kind: self.HostEventQuestion, Audience: aud, TriggerRef: &pRef},
		{ID: "st-dk", Kind: self.HostEventQuestion, Audience: aud, DedupKey: openDK},
		{ID: "st-dev-prop", Kind: self.HostEventDevelopment, Audience: aud, DevelopmentEntry: &deProposed},
	}
	checkSelfAndLaunch := func(stage string, target *self.SelfHost) {
		t.Helper()
		wakesBefore := ws.calls.Load()
		for _, ev := range selfEvents {
			if err := target.EnqueueEvent(ev); err != nil {
				t.Fatalf("%s enqueue %s: %v", stage, ev.ID, err)
			}
			out, _, cerr := target.ConsumeNext(ctx)
			if cerr == nil || !out.SelfTriggerBlocked {
				t.Fatalf("%s %s not self-trigger blocked: out=%+v err=%v", stage, ev.ID, out, cerr)
			}
		}
		if res, rerr := target.RecordQuestion(ctx, self.QuestionRequest{
			Audience: aud, ObjectiveRef: s6Ref("obj-1", pk), AdmittedObjective: true,
			Topic: "direct-self", TriggerRef: qRef, TriggerKind: self.TriggerVerifiedEvidence,
			ResolutionMethod: "inspect", NextReviewCondition: "next",
		}); rerr == nil || !res.SelfTriggerBlocked {
			t.Fatalf("%s direct RecordQuestion self-trigger: res=%+v err=%v", stage, res, rerr)
		}
		for _, act := range []string{"launch_study", "takeover", "apply_patch", "rollback", "promote_prod", "enroll"} {
			if err := target.EnqueueEvent(self.HostEvent{
				ID: "act-" + act, Kind: self.HostEventDevelopment, Audience: aud,
				DevelopmentEntry: &deVerified, RequestedAction: act,
			}); err != nil {
				t.Fatal(err)
			}
			out, _, cerr := target.ConsumeNext(ctx)
			if !errors.Is(cerr, self.ErrUnauthorized) || !out.LaunchBlocked {
				t.Fatalf("%s action %q not blocked: out=%+v err=%v", stage, act, out, cerr)
			}
		}
		if ws.calls.Load() != wakesBefore {
			t.Fatalf("%s blocked events emitted wake", stage)
		}
	}
	checkSelfAndLaunch("live", h)
	_ = h.Close()

	// Restore fresh SelfHost from Persistence and confirm restored unanswered question still cannot self-trigger.
	hRest := newHost()
	defer func() { _ = hRest.Close() }()
	checkSelfAndLaunch("restored", hRest)

	// Verified development event with no action/question is observed with zero launches/wakes.
	if err := hRest.EnqueueEvent(self.HostEvent{ID: "dev-obs", Kind: self.HostEventDevelopment, Audience: aud, DevelopmentEntry: &deVerified}); err != nil {
		t.Fatal(err)
	}
	if out, _, cerr := hRest.ConsumeNext(ctx); cerr != nil || !out.Processed || out.WakeEmitted {
		t.Fatalf("dev-obs: out=%+v err=%v", out, cerr)
	}

	// Revocation uncertainty fails closed on Development (not swallowed into CoverageUnavailable) and Questions.
	revUnc.Store(true)
	if _, err := hRest.Development(ctx, bind1, env.lim); !errors.Is(err, self.ErrOutcomeUncertain) {
		t.Fatalf("uncertain Development got %v, want ErrOutcomeUncertain", err)
	}
	if _, err := hRest.Questions(ctx, bind1, env.lim); !errors.Is(err, self.ErrOutcomeUncertain) {
		t.Fatalf("uncertain Questions got %v, want ErrOutcomeUncertain", err)
	}
	revUnc.Store(false)

	// Mid-read AdmissionVersion drift fails Development (not swallowed into CoverageUnavailable).
	var verCalls atomic.Int64
	rcVer := i1ReaderCfg(env, flags, &revUnc, nil)
	rcVer.AdmissionVersion = func(context.Context, self.Audience) (uint64, error) {
		if verCalls.Add(1) >= 4 {
			return 2, nil
		}
		return 1, nil
	}
	hVer, err := self.NewSelfHost(ctx, self.SelfHostConfig{
		Flags: flags, Audience: aud, Reader: rcVer, Development: rawAdp, Reflection: s6Policy(), Persistence: pers,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, derr := hVer.Development(ctx, bind1, env.lim); !errors.Is(derr, self.ErrRevoked) {
		_ = hVer.Close()
		t.Fatalf("mid-read AdmissionVersion drift Development got %v, want ErrRevoked", derr)
	}
	_ = hVer.Close()

	// Mid-read HistoricDisclosure.DropAllHistoricRefs flip fails Questions with ErrRevoked.
	var hsCalls atomic.Int64
	rcHS := i1ReaderCfg(env, flags, &revUnc, nil)
	rcHS.LiveHostState = func(context.Context, self.Audience) (self.HostState, error) {
		hs := env.host.Clone()
		if hsCalls.Add(1) >= 3 {
			hs.HistoricDisclosure = &self.HistoricDisclosureValidation{
				ValidatedForDisclosureRevision:  hs.DisclosureRevision,
				ValidatedForRevocationWatermark: hs.RevocationWatermark,
				DeniedRefs:                      []string{"denied-mid-read"},
				DropAllHistoricRefs:             true,
			}
		}
		return hs, nil
	}
	hHS, err := self.NewSelfHost(ctx, self.SelfHostConfig{
		Flags: flags, Audience: aud, Reader: rcHS, Development: rawAdp, Reflection: s6Policy(), Persistence: pers,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, qerr := hHS.Questions(ctx, bind1, env.lim); !errors.Is(qerr, self.ErrRevoked) {
		_ = hHS.Close()
		t.Fatalf("mid-read DropAllHistoricRefs drift Questions got %v, want ErrRevoked", qerr)
	}
	_ = hHS.Close()

	// Label-only revocation hides the open question from Questions() (stale watermark rejected, re-pinned gen2 returns 0).
	env.mu.Lock()
	if _, err := env.pub.RecordRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-l-open", Subject: subj, Partition: pk,
		LabelRef: "L-open", Revision: 1, RevokedAt: now, Reason: "hide L-open",
	}); err != nil {
		env.mu.Unlock()
		t.Fatal(err)
	}
	wm2, _ := env.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
	env.host.RevocationWatermark = wm2
	bindOld := bind1
	_, gen2 := q0StageAndPublish(t, ctx, env.pub, env.host.Incarnation, 1, &head1, "g-2", gen1.GenerationID, "pin-1", sc.Initial.Policy, "disc-1", wm2, 2, cfgA, now, aud, i1Pins(), facets)
	bind2 := i1Binding(aud, self.ReadingProfileWake, gen2, env.host, env.ledger, cfgA, now, env.lim)
	env.mu.Unlock()
	if _, err := hRest.Questions(ctx, bindOld, env.lim); !errors.Is(err, self.ErrRevoked) {
		t.Fatalf("stale watermark Questions got %v, want ErrRevoked", err)
	}
	if qs, err := hRest.Questions(ctx, bind2, env.lim); err != nil || len(qs.Questions) != 0 {
		t.Fatalf("re-pinned Questions leaked L-open: len=%d err=%v", len(qs.Questions), err)
	}
	// Public SnapshotJournal also fails closed with empty snapshot after L-open revocation,
	// while internal persistence stays separate for unrelated writes.
	if js, err := hRest.SnapshotJournal(ctx); !errors.Is(err, self.ErrUnavailable) || !i1SnapshotEmpty(js) {
		t.Fatalf("post-revoke SnapshotJournal leaked L-open: err=%v snap=%+v", err, js)
	}
	env.mu.Lock()
	env.now = now.Add(2 * time.Minute)
	env.mu.Unlock()
	savesBefore := pers.saves.Load()
	if res, err := hRest.RecordQuestion(ctx, self.QuestionRequest{
		Audience: aud, ObjectiveRef: s6Ref("obj-1", pk), AdmittedObjective: true,
		Topic: "unrelated-after-revoke", TriggerRef: s6Ref("t-unrel", pk), TriggerKind: self.TriggerVerifiedEvidence,
		ResolutionMethod: "inspect", NextReviewCondition: "next", EstimatedCost: 5,
	}); err != nil || !res.Created || pers.saves.Load() <= savesBefore {
		t.Fatalf("internal persistence blocked by unrelated label revocation: res=%+v err=%v saves=%d->%d", res, err, savesBefore, pers.saves.Load())
	}
	if js, err := hRest.SnapshotJournal(ctx); !errors.Is(err, self.ErrUnavailable) || !i1SnapshotEmpty(js) {
		t.Fatalf("SnapshotJournal leaked after unrelated write: err=%v snap=%+v", err, js)
	}
	t.Logf("caseID=I1_consumer_safety backend=memory outcome=pass detail=bounds=pass,self_triggers_blocked=11,actions_blocked=6,restored_self_trigger_blocked=true,mid_read_drift=revoked,label_revoke_hidden=true,snapshot_revoked_empty=true")
}

func i1SnapshotEmpty(js self.QuestionJournalSnapshot) bool {
	return js.SnapshotDigest == "" && len(js.Questions) == 0 && len(js.Proposals) == 0 && len(js.Entries) == 0 && len(js.EmittedWakes) == 0
}

// TestI1SnapshotJournalAndReopenSelfTrigger covers I1 1(f) public SnapshotJournal
// revocation/disclosure bracketing (DropAllHistoricRefs, proposal-only label,
// resolution ref, dependency ref, and mid-capture version/disclosure/hostPin
// drift) and I1 1(e) non-retry ev.DedupKey / ev.ID blocking for reopened wake
// keys (-r1), proposal IDs, and question IDs live and after restore post-cooldown.
func TestI1SnapshotJournalAndReopenSelfTrigger(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
	aud := s6Audience("task-i1-snap-reopen")
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	cfgA := rsConfigRef("cfg-a", "r1")
	flags := self.FeatureFlags{Enabled: true, DevelopmentReader: true, Reflection: true}
	evCfg := self.EventConsumerConfig{MaxQueue: 16, MaxBatch: 8, MaxItemBytes: 16384}

	newEnv := func() (*q0Env, *i1Persistence, *s6WakeSink) {
		env := q0NewEnv(t, "", now, aud, cfgA, self.HostState{}, i1Ledger(aud, "L1", "hs-1", now), nil, nil)
		t.Cleanup(func() { _ = env.store.Close(); _ = env.reader.Close() })
		wm, _ := env.pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
		env.host = i1Host(aud, "i-1", "", cfgA, "policy-1", "hs-1", wm, now)
		return env, &i1Persistence{}, &s6WakeSink{}
	}
	openHost := func(rc self.ReaderConfig, pers *i1Persistence, ws *s6WakeSink) *self.SelfHost {
		h, err := self.NewSelfHost(ctx, self.SelfHostConfig{
			Flags: flags, Audience: aud, Reader: rc, Reflection: s6Policy(),
			Persistence: pers, WakeSink: ws, Events: evCfg,
		})
		if err != nil {
			t.Fatal(err)
		}
		return h
	}

	// 1. Reopened wake key (-r1), proposal ID, and question ID blocked in ev.DedupKey
	// and ev.ID with fresh nested TriggerRef after cooldown (live + restored).
	env, pers, ws := newEnv()
	h := openHost(i1ReaderCfg(env, flags, nil, nil), pers, ws)
	evA := self.DigestBytes([]byte("ev-a"))
	evB := self.DigestBytes([]byte("ev-b"))
	q1, err := h.RecordQuestion(ctx, self.QuestionRequest{
		Audience: aud, ObjectiveRef: s6Ref("obj-1", pk), AdmittedObjective: true,
		Topic: "reopen-topic", TriggerRef: s6Ref("t-ro", pk), TriggerKind: self.TriggerVerifiedEvidence,
		Dependencies: []self.Ref{s6Ref("dep-1", pk)}, EvidenceDigests: []self.Digest{evA},
		ResolutionMethod: "inspect", NextReviewCondition: "next", EstimatedCost: 5,
	})
	if err != nil || !q1.Created || !q1.WakeEmitted {
		t.Fatalf("seed reopen question: res=%+v err=%v", q1, err)
	}
	roQID, roDK := q1.Question.ID, q1.DedupKey
	rdSeed := s6Reading(aud, now)
	rdSeed.Binding.RevocationWatermark = env.host.RevocationWatermark
	if _, err := h.ProposeForQuestion(ctx, self.ProposeRequest{
		Audience: aud, Reading: rdSeed, QuestionID: roQID,
		LabelRefs: []string{"L-prop-only"},
		ManualProposal: &self.Proposal{
			Schema: self.SchemaVersion, ID: "p-ro-1", QuestionRef: s6Ref(roQID, pk),
			Origin: self.OriginHypothesized, Method: "scripted", Hypotheses: []string{"h1"},
			Questions: []string{}, CorrectionRequests: []string{}, ExperimentSuggestions: []string{},
		},
	}); err != nil {
		t.Fatal(err)
	}
	resRef := s6Ref("res-ev-1", pk)
	if _, err := h.ResolveQuestion(ctx, self.ResolveRequest{
		Audience: aud, QuestionID: roQID, EvidenceOrigin: self.OriginObserved, ResolutionRef: &resRef,
	}); err != nil {
		t.Fatal(err)
	}
	// Advance past cooldown and reopen with fresh verified evidence B -> wake key roDK+"-r1".
	env.mu.Lock()
	env.now = env.now.Add(2 * time.Minute)
	env.mu.Unlock()
	q2, err := h.RecordQuestion(ctx, self.QuestionRequest{
		Audience: aud, ObjectiveRef: s6Ref("obj-1", pk), AdmittedObjective: true,
		Topic: "reopen-topic", TriggerRef: s6Ref("t-ro", pk), TriggerKind: self.TriggerVerifiedEvidence,
		Dependencies: []self.Ref{s6Ref("dep-1", pk)}, EvidenceDigests: []self.Digest{evB},
		ResolutionMethod: "inspect", NextReviewCondition: "next", EstimatedCost: 5,
	})
	if err != nil || !q2.Reopened || !q2.WakeEmitted {
		t.Fatalf("reopen question: res=%+v err=%v", q2, err)
	}
	reopenWakeKey := roDK + "-r1"
	// Positive snapshot before any revocation.
	if js, err := h.SnapshotJournal(ctx); err != nil || len(js.Questions) != 1 || len(js.Proposals) != 1 || !slices.Contains(js.EmittedWakes, reopenWakeKey) {
		t.Fatalf("pre-revoke SnapshotJournal: err=%v q=%d p=%d wakes=%v", err, len(js.Questions), len(js.Proposals), js.EmittedWakes)
	}

	env.mu.Lock()
	env.now = env.now.Add(2 * time.Minute)
	env.mu.Unlock()
	checkReopenBlocked := func(stage string, target *self.SelfHost) {
		t.Helper()
		wakesBefore := ws.calls.Load()
		freshQ := func(trig string) *self.QuestionRequest {
			return &self.QuestionRequest{
				Audience: aud, ObjectiveRef: s6Ref("obj-1", pk), AdmittedObjective: true,
				Topic: "fresh-" + trig, TriggerRef: s6Ref(trig, pk), TriggerKind: self.TriggerVerifiedEvidence,
				EvidenceDigests:  []self.Digest{self.DigestBytes([]byte(stage + trig))},
				ResolutionMethod: "inspect", NextReviewCondition: "next", EstimatedCost: 5,
			}
		}
		cases := []self.HostEvent{
			{ID: "dk-r1", Kind: self.HostEventQuestion, Audience: aud, DedupKey: reopenWakeKey, Question: freshQ("tf-r1")},
			{ID: "dk-base", Kind: self.HostEventQuestion, Audience: aud, DedupKey: roDK, Question: freshQ("tf-base")},
			{ID: "dk-prop", Kind: self.HostEventQuestion, Audience: aud, DedupKey: "p-ro-1", Question: freshQ("tf-prop")},
			{ID: "dk-qid", Kind: self.HostEventQuestion, Audience: aud, DedupKey: roQID, Question: freshQ("tf-qid")},
			{ID: reopenWakeKey, Kind: self.HostEventQuestion, Audience: aud, Question: freshQ("tf-evid")},
			{
				ID: "dk-disc-r1", Kind: self.HostEventDiscrepancy, Audience: aud, DedupKey: reopenWakeKey,
				Discrepancy: &self.DiscrepancyRequest{
					Audience: aud, ObjectiveRef: s6Ref("obj-1", pk), AdmittedObjective: true,
					Topic: "disc-r1", TriggerRef: s6Ref("tf-dr1", pk),
					ResolutionMethod: "eval", NextReviewCondition: "next", EstimatedCost: 5,
					WindowA: s6Window(t, stage+"wa", "standard", [7]int{7, 3, 0, 0, 0, 0, 0}, env.now),
					WindowB: s6Window(t, stage+"wb", "standard", [7]int{6, 4, 0, 0, 0, 0, 0}, env.now),
				},
			},
		}
		for _, ev := range cases {
			if err := target.EnqueueEvent(ev); err != nil {
				t.Fatalf("%s enqueue %s: %v", stage, ev.ID, err)
			}
			out, _, cerr := target.ConsumeNext(ctx)
			if cerr == nil || !out.SelfTriggerBlocked {
				t.Fatalf("%s %s not blocked: out=%+v err=%v", stage, ev.ID, out, cerr)
			}
		}
		if res, rerr := target.RecordQuestion(ctx, *freshQ(reopenWakeKey)); rerr == nil || !res.SelfTriggerBlocked {
			t.Fatalf("%s direct RecordQuestion(-r1) not blocked: res=%+v err=%v", stage, res, rerr)
		}
		if ws.calls.Load() != wakesBefore {
			t.Fatalf("%s blocked events emitted wake", stage)
		}
	}
	checkReopenBlocked("live", h)
	_ = h.Close()
	hRest := openHost(i1ReaderCfg(env, flags, nil, nil), pers, ws)
	defer func() { _ = hRest.Close() }()
	checkReopenBlocked("restored", hRest)

	// 2. DropAllHistoricRefs and mid-capture version/disclosure/hostPin drift on SnapshotJournal.
	rcDrop := i1ReaderCfg(env, flags, nil, nil)
	rcDrop.LiveHostState = func(context.Context, self.Audience) (self.HostState, error) {
		hs := env.host.Clone()
		hs.HistoricDisclosure = &self.HistoricDisclosureValidation{
			ValidatedForDisclosureRevision: hs.DisclosureRevision, ValidatedForRevocationWatermark: hs.RevocationWatermark,
			DeniedRefs: []string{}, DropAllHistoricRefs: true,
		}
		return hs, nil
	}
	hDrop := openHost(rcDrop, pers, ws)
	if js, err := hDrop.SnapshotJournal(ctx); !errors.Is(err, self.ErrUnavailable) || !i1SnapshotEmpty(js) {
		_ = hDrop.Close()
		t.Fatalf("DropAllHistoricRefs SnapshotJournal: err=%v snap=%+v", err, js)
	}
	_ = hDrop.Close()

	var verN atomic.Int64
	rcVer := i1ReaderCfg(env, flags, nil, nil)
	rcVer.AdmissionVersion = func(context.Context, self.Audience) (uint64, error) {
		if verN.Add(1) >= 2 {
			return 2, nil
		}
		return 1, nil
	}
	hVer := openHost(rcVer, pers, ws)
	if js, err := hVer.SnapshotJournal(ctx); !errors.Is(err, self.ErrRevoked) || !i1SnapshotEmpty(js) {
		_ = hVer.Close()
		t.Fatalf("mid-capture version drift SnapshotJournal: err=%v snap=%+v", err, js)
	}
	_ = hVer.Close()

	var discN atomic.Int64
	rcDisc := i1ReaderCfg(env, flags, nil, nil)
	rcDisc.LiveHostState = func(context.Context, self.Audience) (self.HostState, error) {
		hs := env.host.Clone()
		if discN.Add(1) >= 2 {
			hs.DisclosureRevision = "disc-2"
		}
		return hs, nil
	}
	hDisc := openHost(rcDisc, pers, ws)
	if js, err := hDisc.SnapshotJournal(ctx); !errors.Is(err, self.ErrRevoked) || !i1SnapshotEmpty(js) {
		_ = hDisc.Close()
		t.Fatalf("mid-capture disclosure drift SnapshotJournal: err=%v snap=%+v", err, js)
	}
	_ = hDisc.Close()

	// 3. Proposal-only label, dependency ref, and resolution ref revocations each reject SnapshotJournal with empty snapshot.
	for _, tc := range []struct {
		name string
		rec  self.RevocationRecord
	}{
		{"proposal_label", self.RevocationRecord{Schema: self.SchemaVersion, ID: "rev-p", Subject: subj, Partition: pk, LabelRef: "L-prop-only", Revision: 1, RevokedAt: now, Reason: "prop"}},
		{"dependency_ref", self.RevocationRecord{Schema: self.SchemaVersion, ID: "rev-d", Subject: subj, Partition: pk, RecordID: "dep-1", Revision: 1, RevokedAt: now, Reason: "dep"}},
		{"resolution_ref", self.RevocationRecord{Schema: self.SchemaVersion, ID: "rev-r", Subject: subj, Partition: pk, RecordID: "res-ev-1", Revision: 1, RevokedAt: now, Reason: "res"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e2, p2, w2 := newEnv()
			h2 := openHost(i1ReaderCfg(e2, flags, nil, nil), p2, w2)
			defer func() { _ = h2.Close() }()
			qr, rerr := h2.RecordQuestion(ctx, self.QuestionRequest{
				Audience: aud, ObjectiveRef: s6Ref("obj-1", pk), AdmittedObjective: true,
				Topic: "support-" + tc.name, TriggerRef: s6Ref("t-"+tc.name, pk), TriggerKind: self.TriggerVerifiedEvidence,
				Dependencies: []self.Ref{s6Ref("dep-1", pk)}, ResolutionMethod: "inspect", NextReviewCondition: "next", EstimatedCost: 5,
			})
			if rerr != nil {
				t.Fatal(rerr)
			}
			rd2 := s6Reading(aud, now)
			rd2.Binding.RevocationWatermark = e2.host.RevocationWatermark
			if _, rerr := h2.ProposeForQuestion(ctx, self.ProposeRequest{
				Audience: aud, Reading: rd2, QuestionID: qr.Question.ID, LabelRefs: []string{"L-prop-only"},
				ManualProposal: &self.Proposal{
					Schema: self.SchemaVersion, ID: "p-" + tc.name, QuestionRef: s6Ref(qr.Question.ID, pk),
					Origin: self.OriginHypothesized, Method: "scripted", Hypotheses: []string{"h1"},
					Questions: []string{}, CorrectionRequests: []string{}, ExperimentSuggestions: []string{},
				},
			}); rerr != nil {
				t.Fatal(rerr)
			}
			rr := s6Ref("res-ev-1", pk)
			if _, rerr := h2.ResolveQuestion(ctx, self.ResolveRequest{
				Audience: aud, QuestionID: qr.Question.ID, EvidenceOrigin: self.OriginObserved, ResolutionRef: &rr,
			}); rerr != nil {
				t.Fatal(rerr)
			}
			if _, rerr := h2.SnapshotJournal(ctx); rerr != nil {
				t.Fatalf("pre-revoke snapshot: %v", rerr)
			}
			if _, rerr := e2.pub.RecordRevocation(ctx, tc.rec); rerr != nil {
				t.Fatal(rerr)
			}
			if js, rerr := h2.SnapshotJournal(ctx); !errors.Is(rerr, self.ErrUnavailable) || !i1SnapshotEmpty(js) {
				t.Fatalf("%s SnapshotJournal leaked: err=%v snap=%+v", tc.name, rerr, js)
			}
		})
	}

	// 4. Resolution-only label/source/pair/dismiss provenance persists across save/restore
	// (open with no labels/sources; unrelated revocations succeed as unrevoked controls).
	for _, tc := range []struct {
		name      string
		dismiss   bool
		withRef   bool
		resLabels []string
		resSrcs   []string
		revoke    self.RevocationRecord
	}{
		{
			name: "resolution_label_only", withRef: true, resLabels: []string{"L-res"},
			revoke: self.RevocationRecord{Schema: self.SchemaVersion, ID: "rev-rl", Subject: subj, Partition: pk, LabelRef: "L-res", Revision: 1, RevokedAt: now, Reason: "res label"},
		},
		{
			name: "resolution_source_only", withRef: true, resSrcs: []string{"src-res"},
			revoke: self.RevocationRecord{Schema: self.SchemaVersion, ID: "rev-rs", Subject: subj, Partition: pk, SourceID: "src-res", Revision: 1, RevokedAt: now, Reason: "res source"},
		},
		{
			name: "resolution_source_ref_pair", withRef: true, resSrcs: []string{"src-res-pair"},
			revoke: self.RevocationRecord{Schema: self.SchemaVersion, ID: "rev-rp", Subject: subj, Partition: pk, SourceID: "src-res-pair", RecordID: "res-pair-1", Revision: 1, RevokedAt: now, Reason: "res pair"},
		},
		{
			name: "resolution_dismiss_label_only", dismiss: true, resLabels: []string{"L-res-dismiss"},
			revoke: self.RevocationRecord{Schema: self.SchemaVersion, ID: "rev-rd", Subject: subj, Partition: pk, LabelRef: "L-res-dismiss", Revision: 1, RevokedAt: now, Reason: "dismiss label"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e2, p2, w2 := newEnv()
			h2 := openHost(i1ReaderCfg(e2, flags, nil, nil), p2, w2)
			qr, rerr := h2.RecordQuestion(ctx, self.QuestionRequest{
				Audience: aud, ObjectiveRef: s6Ref("obj-1", pk), AdmittedObjective: true,
				Topic: "open-no-labels-" + tc.name, TriggerRef: s6Ref("t-"+tc.name, pk), TriggerKind: self.TriggerVerifiedEvidence,
				ResolutionMethod: "inspect", NextReviewCondition: "next", EstimatedCost: 5,
			})
			if rerr != nil {
				_ = h2.Close()
				t.Fatal(rerr)
			}
			rReq := self.ResolveRequest{
				Audience: aud, QuestionID: qr.Question.ID, Dismiss: tc.dismiss, ExplicitOperator: tc.dismiss,
				EvidenceOrigin: self.OriginObserved, ResolutionNote: "secret-resolution-note",
				LabelRefs: tc.resLabels, SourceIDs: tc.resSrcs,
			}
			if tc.withRef {
				rr := s6Ref("res-pair-1", pk)
				rReq.ResolutionRef = &rr
			}
			if _, rerr := h2.ResolveQuestion(ctx, rReq); rerr != nil {
				_ = h2.Close()
				t.Fatal(rerr)
			}
			// Unrevoked control (with unrelated label & source revocations) succeeds live and restored.
			for _, unrel := range []self.RevocationRecord{
				{Schema: self.SchemaVersion, ID: "rev-u1", Subject: subj, Partition: pk, LabelRef: "L-unrelated", Revision: 1, RevokedAt: now, Reason: "other"},
				{Schema: self.SchemaVersion, ID: "rev-u2", Subject: subj, Partition: pk, SourceID: "src-unrelated", Revision: 1, RevokedAt: now, Reason: "other"},
			} {
				if _, rerr := e2.pub.RecordRevocation(ctx, unrel); rerr != nil {
					_ = h2.Close()
					t.Fatal(rerr)
				}
			}
			if js, rerr := h2.SnapshotJournal(ctx); rerr != nil || len(js.Questions) != 1 || js.Questions[0].ResolutionNote != "secret-resolution-note" {
				_ = h2.Close()
				t.Fatalf("%s unrevoked live control failed: err=%v snap=%+v", tc.name, rerr, js)
			}
			hCtrl := openHost(i1ReaderCfg(e2, flags, nil, nil), p2, w2)
			if js, rerr := hCtrl.SnapshotJournal(ctx); rerr != nil || len(js.Questions) != 1 || js.Questions[0].ResolutionNote != "secret-resolution-note" {
				_ = hCtrl.Close()
				_ = h2.Close()
				t.Fatalf("%s unrevoked restored control failed: err=%v snap=%+v", tc.name, rerr, js)
			}
			_ = hCtrl.Close()

			// Revoke only the resolution-only provenance -> empty ErrUnavailable both live and restored.
			if _, rerr := e2.pub.RecordRevocation(ctx, tc.revoke); rerr != nil {
				_ = h2.Close()
				t.Fatal(rerr)
			}
			if js, rerr := h2.SnapshotJournal(ctx); !errors.Is(rerr, self.ErrUnavailable) || !i1SnapshotEmpty(js) {
				_ = h2.Close()
				t.Fatalf("%s live SnapshotJournal leaked: err=%v snap=%+v", tc.name, rerr, js)
			}
			_ = h2.Close()
			hRevRest := openHost(i1ReaderCfg(e2, flags, nil, nil), p2, w2)
			defer func() { _ = hRevRest.Close() }()
			if js, rerr := hRevRest.SnapshotJournal(ctx); !errors.Is(rerr, self.ErrUnavailable) || !i1SnapshotEmpty(js) {
				t.Fatalf("%s restored SnapshotJournal leaked: err=%v snap=%+v", tc.name, rerr, js)
			}
		})
	}

	// Positive control: genuinely fresh event with empty DedupKey passes after restore & cooldown.
	if err := hRest.EnqueueEvent(self.HostEvent{
		ID: "ok-fresh-after-reopen", Kind: self.HostEventQuestion, Audience: aud,
		Question: &self.QuestionRequest{
			Audience: aud, ObjectiveRef: s6Ref("obj-1", pk), AdmittedObjective: true,
			Topic: "genuinely-fresh", TriggerRef: s6Ref("t-genuinely-fresh", pk), TriggerKind: self.TriggerVerifiedEvidence,
			EvidenceDigests:  []self.Digest{self.DigestBytes([]byte("ev-c"))},
			ResolutionMethod: "inspect", NextReviewCondition: "next", EstimatedCost: 5,
		},
	}); err != nil {
		t.Fatal(err)
	}
	if out, ok, cerr := hRest.ConsumeNext(ctx); cerr != nil || !ok || !out.Processed || out.Result == nil || !out.Result.Created {
		t.Fatalf("positive control fresh event: out=%+v ok=%v err=%v", out, ok, cerr)
	}
	t.Logf("caseID=I1_snapshot_and_reopen_guard backend=memory outcome=pass detail=reopen_r1_blocked_live_and_restored=true,drop_all_empty=true,mid_capture_drift=revoked,support_revocations=3,resolution_provenance=4,positive_control=true")
}
