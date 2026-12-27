package self_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada/adapters/self/wake"
	"github.com/WillBeebe/ada/self"
)

type s6Proposer struct {
	calls atomic.Int64
	fn    func(ctx context.Context, r self.Reading, q self.Question) (self.Proposal, bool, error)
}

func (p *s6Proposer) Propose(ctx context.Context, r self.Reading, q self.Question) (self.Proposal, bool, error) {
	p.calls.Add(1)
	return p.fn(ctx, r, q)
}

type s6WakeSink struct {
	fail      atomic.Bool
	calls     atomic.Int64
	mu        sync.Mutex
	keys      []string
	enteredCh chan struct{}
	releaseCh chan struct{}
}

func (w *s6WakeSink) RequestWake(_ context.Context, _ self.Subject, dedupKey, _ string) error {
	w.calls.Add(1)
	w.mu.Lock()
	entered, release := w.enteredCh, w.releaseCh
	w.mu.Unlock()
	if entered != nil && release != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
	}
	if w.fail.Load() {
		return errors.New("wake delivery interrupted")
	}
	w.mu.Lock()
	w.keys = append(w.keys, dedupKey)
	w.mu.Unlock()
	return nil
}

type s6RevStore struct {
	mu   sync.Mutex
	recs []self.RevocationRecord
	wm   string
}

func (s *s6RevStore) PutRevocation(_ context.Context, r self.RevocationRecord) error {
	s.mu.Lock()
	s.recs = append(s.recs, r)
	s.mu.Unlock()
	return nil
}
func (s *s6RevStore) SetWatermark(wm string) {
	s.mu.Lock()
	s.wm = wm
	s.mu.Unlock()
}
func (s *s6RevStore) ListRevocations(_ context.Context, _ self.Subject, _ string) ([]self.RevocationRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]self.RevocationRecord, len(s.recs))
	copy(cp, s.recs)
	return cp, nil
}
func (s *s6RevStore) RevocationWatermark(_ context.Context, _ self.Subject, _ string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.wm == "" {
		return "wm-s6", nil
	}
	return s.wm, nil
}

func s6Policy() self.ReflectionPolicy {
	return self.ReflectionPolicy{
		Schema:                  self.SchemaVersion,
		Revision:                "refpol-v1",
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

func s6Audience(task string) self.Audience {
	return self.Audience{
		Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
		Conversation: "alpha", Purpose: "reflection", Task: task,
	}
}

func s6Ref(id, pk string) self.Ref {
	return self.Ref{ID: id, Revision: "r1", Digest: self.DigestBytes([]byte(id + "@" + pk)), ScopeRef: pk}
}

func s6Window(t *testing.T, id string, pop string, counts [7]int, now time.Time) self.OutcomeWindowInput {
	t.Helper()
	key := self.CompetenceKey{
		Capability: "review.go", WorkloadDefinition: "w1", ModelProfile: "cfg-a",
		PolicyProfile: "policy-1", ToolProfile: "go-vet", Environment: "local",
		EvaluationMethod: "eval-1", Population: pop,
	}
	return self.OutcomeWindowInput{
		WindowID:   id,
		Population: pop,
		Receipts:   makeOutcomeReceipts(t, "review.go", id, key, counts, now.Add(-time.Minute)),
	}
}

func s6Reading(aud self.Audience, now time.Time, itemKeys ...string) self.Reading {
	req := make([]self.ReadingItem, 0, len(itemKeys))
	for _, k := range itemKeys {
		req = append(req, self.ReadingItem{
			Facet: self.FacetKnowledge, Kind: "claim", Key: k, Mandatory: true, Priority: 1,
			Payload: []byte(`{"ok":true}`),
		})
	}
	return self.Reading{
		Schema: self.SchemaVersion,
		Binding: self.ReadingBinding{
			Audience: aud, Profile: self.ReadingProfileReflection, GenerationID: "g-1",
			MemoryPin: "pin-1", PolicyRevision: "policy-1", DisclosureRevision: "disc-1",
			RevocationWatermark: "wm-s6", LedgerCheckpoint: "L1",
			CurrentConfigRef: rsConfigRef("cfg-a", "r1"), HostStateRevision: "hs-1",
			ValidUntil: now.Add(time.Hour), Limits: self.DefaultLimits(),
		},
		Required:    req,
		Optional:    []self.ReadingItem{},
		Unavailable: []self.SourceCoverage{},
	}
}

func TestS6ExperimentDAndEventumWakeAdapter(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC)
	aud := s6Audience("task-1")
	pk := aud.PartitionKey()
	flags := self.FeatureFlags{Enabled: true, Reflection: true}

	if self.FacetCount != 7 {
		t.Fatalf("FacetCount=%d, want 7 (reflection journal is not an 8th faculty)", self.FacetCount)
	}
	mem := wake.NewMemoryEmitter(16)
	wakeAdapter, err := wake.New(wake.Config{Flags: flags, Subject: aud.SubjectID(), Emitter: mem, Clock: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	eng, err := self.NewReflectionEngine(self.ReflectionConfig{
		Flags: flags, Audience: aud, Policy: s6Policy(), WakeSink: wakeAdapter, Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if !eng.AutoReflectionEnabled() {
		t.Fatal("expected AutoReflectionEnabled=true")
	}

	w3 := s6Window(t, "win-1", "standard", [7]int{7, 3, 0, 0, 0, 0, 0}, now)
	w4 := s6Window(t, "win-2", "standard", [7]int{6, 4, 0, 0, 0, 0, 0}, now)
	baseReq := self.DiscrepancyRequest{
		Audience: aud, ObjectiveRef: s6Ref("obj-1", pk), AdmittedObjective: true,
		Topic: "review.go failure rate", TriggerRef: s6Ref("trig-1", pk),
		Dependencies: []self.Ref{s6Ref("dep-1", pk)}, ResolutionMethod: "offline-eval",
		NextReviewCondition: "on new window", EstimatedCost: 10,
		WindowA: w3, WindowB: w4,
	}

	// Positive: 3 & 4 failures -> exactly 1 scoped question + 1 eventum.event/v1 wake.
	res, err := eng.EvaluateDiscrepancy(ctx, baseReq)
	if err != nil || !res.Alert || !res.Created || res.Question == nil || !res.WakeEmitted {
		t.Fatalf("3&4 positive: res=%+v err=%v", res, err)
	}
	if len(mem.Events()) != 1 || mem.Events()[0].Event.Schema != "eventum.event/v1" {
		t.Fatalf("expected 1 eventum.event/v1 wake, got %+v", mem.Events())
	}

	// Duplicate replay -> 0 new questions, 0 extra wakes.
	dup, err := eng.EvaluateDiscrepancy(ctx, baseReq)
	if err != nil || !dup.DuplicateCoalesced || dup.Created || dup.WakeEmitted {
		t.Fatalf("duplicate replay: res=%+v err=%v", dup, err)
	}
	// Duplicate evidence with different trigger ref -> still coalesced (0 new questions).
	dupEv := baseReq
	dupEv.TriggerRef = s6Ref("trig-other", pk)
	dupEvRes, err := eng.EvaluateDiscrepancy(ctx, dupEv)
	if err != nil || !dupEvRes.DuplicateCoalesced || dupEvRes.Created {
		t.Fatalf("duplicate evidence replay: res=%+v err=%v", dupEvRes, err)
	}

	// Negative 3 & 2 failures -> abstain, 0 new questions.
	negReq := baseReq
	negReq.TriggerRef = s6Ref("trig-neg", pk)
	negReq.WindowA = s6Window(t, "win-3", "standard", [7]int{7, 3, 0, 0, 0, 0, 0}, now)
	negReq.WindowB = s6Window(t, "win-4", "standard", [7]int{8, 2, 0, 0, 0, 0, 0}, now)
	neg, err := eng.EvaluateDiscrepancy(ctx, negReq)
	if err != nil || neg.Alert || !neg.Abstained || neg.Created {
		t.Fatalf("3&2 negative: res=%+v err=%v", neg, err)
	}

	// Negative < 8 eligible (3 excluded, 7 eligible) -> insufficient sample, abstain.
	lowElig := baseReq
	lowElig.TriggerRef = s6Ref("trig-low", pk)
	lowElig.WindowA = s6Window(t, "win-5", "standard", [7]int{4, 3, 0, 0, 3, 0, 0}, now)
	lowElig.WindowB = s6Window(t, "win-6", "standard", [7]int{6, 4, 0, 0, 0, 0, 0}, now)
	low, err := eng.EvaluateDiscrepancy(ctx, lowElig)
	if err != nil || low.Alert || !low.InsufficientSample || low.Created {
		t.Fatalf("<8 eligible: res=%+v err=%v", low, err)
	}

	// Abstentions count toward eligible (3 pass + 3 fail + 2 abstain + 2 excluded = 8 eligible, 10 total).
	now = now.Add(2 * time.Minute)
	eng2, _ := self.NewReflectionEngine(self.ReflectionConfig{
		Flags: flags, Audience: aud, Policy: s6Policy(), Clock: func() time.Time { return now },
	})
	abstReq := baseReq
	abstReq.TriggerRef = s6Ref("trig-abst", pk)
	abstReq.WindowA = s6Window(t, "win-a1", "standard", [7]int{3, 3, 2, 0, 2, 0, 0}, now)
	abstReq.WindowB = s6Window(t, "win-a2", "standard", [7]int{2, 4, 2, 0, 2, 0, 0}, now)
	// Inject duplicate retry receipt — must be deduplicated, not counted as 11th outcome.
	abstReq.WindowA.Receipts = append(abstReq.WindowA.Receipts, abstReq.WindowA.Receipts[0])
	abst, err := eng2.EvaluateDiscrepancy(ctx, abstReq)
	if err != nil || !abst.Alert || !abst.Created || abst.WindowA.Eligible != 8 || abst.WindowA.Abstain != 2 || abst.WindowA.DeduplicatedDropped != 1 {
		t.Fatalf("abstain+dedup: res=%+v err=%v", abst, err)
	}

	// Conflicting duplicate receipt rejected.
	confReq := abstReq
	confReq.WindowA.Receipts = append([]self.OutcomeReceipt(nil), abstReq.WindowA.Receipts[:10]...)
	bad := confReq.WindowA.Receipts[0]
	bad.Disposition = self.DispositionLate
	confReq.WindowA.Receipts = append(confReq.WindowA.Receipts, bad)
	if _, err := eng2.EvaluateDiscrepancy(ctx, confReq); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("conflicting duplicate receipt got %v, want ErrConflict", err)
	}

	// Overlapping windows (shared receipt) rejected without creating a question.
	ovReq := baseReq
	ovReq.TriggerRef = s6Ref("trig-ov", pk)
	ovReq.WindowA = s6Window(t, "win-o1", "standard", [7]int{7, 3, 0, 0, 0, 0, 0}, now)
	ovReq.WindowB = s6Window(t, "win-o2", "standard", [7]int{6, 4, 0, 0, 0, 0, 0}, now)
	ovReq.WindowB.Receipts[0] = ovReq.WindowA.Receipts[0]
	if ov, err := eng2.EvaluateDiscrepancy(ctx, ovReq); err != nil || ov.Alert || ov.Created {
		t.Fatalf("overlapping windows: res=%+v err=%v", ov, err)
	}

	// Revoked, expired/stale (C09), non-outcome authority signal, unauthorized permission,
	// cross-scope receipt, combined (SourceID, RecordID) revocation, and unadmitted objective rejected.
	makeFresh := func(tag string) self.DiscrepancyRequest {
		r := baseReq
		r.TriggerRef = s6Ref("trig-"+tag, pk)
		r.WindowA = s6Window(t, "wa-"+tag, "standard", [7]int{7, 3, 0, 0, 0, 0, 0}, now)
		r.WindowB = s6Window(t, "wb-"+tag, "standard", [7]int{6, 4, 0, 0, 0, 0, 0}, now)
		return r
	}
	revRec := makeFresh("revrec")
	revRec.WindowA.Receipts[0].Revoked = true
	if _, err := eng2.EvaluateDiscrepancy(ctx, revRec); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("revoked receipt got %v, want ErrUnavailable", err)
	}
	staleRec := makeFresh("stale")
	past := now.Add(-time.Second)
	staleRec.WindowA.Receipts[0].ExpiresAt = &past
	if _, err := eng2.EvaluateDiscrepancy(ctx, staleRec); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("stale receipt got %v, want ErrConflict", err)
	}
	authRec := makeFresh("authsig")
	authRec.WindowA.Receipts[0].AuthoritySignalKind = "reported_approval"
	if _, err := eng2.EvaluateDiscrepancy(ctx, authRec); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("authority signal receipt got %v, want ErrInvalid", err)
	}
	permRec := makeFresh("perm")
	permRec.WindowA.Receipts[0].ClaimedPermission = "allow"
	if _, err := eng2.EvaluateDiscrepancy(ctx, permRec); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("claimed permission receipt got %v, want ErrInvalid", err)
	}
	xScopeRec := makeFresh("xscope")
	xScopeRec.WindowA.Receipts[0].EvidenceRef.ScopeRef = "other/ada-99"
	if _, err := eng2.EvaluateDiscrepancy(ctx, xScopeRec); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("cross-scope receipt got %v, want ErrUnavailable", err)
	}
	unadm := makeFresh("unadm")
	unadm.AdmittedObjective = false
	if uRes, err := eng2.EvaluateDiscrepancy(ctx, unadm); !errors.Is(err, self.ErrUnavailable) || uRes.Alert {
		t.Fatalf("unadmitted objective: res=%+v err=%v", uRes, err)
	}
	pairRevs := &s6RevStore{}
	engPair, _ := self.NewReflectionEngine(self.ReflectionConfig{
		Flags: flags, Audience: aud, Policy: s6Policy(), Revocations: pairRevs, Clock: func() time.Time { return now },
	})
	pairReq := makeFresh("pair")
	targetRec := pairReq.WindowA.Receipts[0]
	_ = pairRevs.PutRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-pair", Subject: aud.SubjectID(), Partition: pk,
		SourceID: targetRec.SourceID, RecordID: targetRec.EvidenceRef.ID, Revision: 1, RevokedAt: now, Reason: "pair revoke",
	})
	if _, err := engPair.EvaluateDiscrepancy(ctx, pairReq); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("combined (SourceID, RecordID) revocation got %v, want ErrUnavailable", err)
	}

	// Resolve with hypothesis rejected; independent observed evidence resolves cleanly.
	if _, err := eng.ResolveQuestion(ctx, self.ResolveRequest{
		Audience: aud, QuestionID: res.Question.ID, EvidenceOrigin: self.OriginHypothesized,
	}); err == nil {
		t.Fatal("hypothesis unexpectedly resolved question")
	}
	resRef := s6Ref("ev-indep", pk)
	resolved, err := eng.ResolveQuestion(ctx, self.ResolveRequest{
		Audience: aud, QuestionID: res.Question.ID, EvidenceOrigin: self.OriginObserved, ResolutionRef: &resRef,
	})
	if err != nil || resolved.Question.Status != self.QuestionStatusResolved {
		t.Fatalf("ResolveQuestion: %+v err=%v", resolved, err)
	}
	open, err := eng.OpenQuestions(aud, nil)
	if err != nil || len(open) != 0 {
		t.Fatalf("expected 0 open questions after resolve, got %d err=%v", len(open), err)
	}
	t.Logf("caseID=DemoD backend=memory outcome=pass detail=pos_3_4=1,dup=0,dup_ev=0,neg_3_2=0,low_elig=0,abstain_eligible=true,overlap=0,stale_revoked_blocked=true")
}

func TestS6C09AndC15ProposalsBoundsCooldownScopeRevocationAndPersistence(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC)
	aud := s6Audience("task-1")
	pk := aud.PartitionKey()
	pol := s6Policy()
	pol.MaxOpenQuestions = 2
	pol.MaxWindowCost = 25
	pol.MaxProposalsPerQuestion = 2

	// 1. Default-off flag and missing/zero bounds disable automatic reflection.
	offEng, err := self.NewReflectionEngine(self.ReflectionConfig{Audience: aud, Policy: pol})
	if err != nil || offEng.AutoReflectionEnabled() {
		t.Fatalf("default flag should disable reflection: err=%v", err)
	}
	zeroPolEng, err := self.NewReflectionEngine(self.ReflectionConfig{
		Flags: self.FeatureFlags{Reflection: true}, Audience: aud,
	})
	if err != nil || zeroPolEng.AutoReflectionEnabled() {
		t.Fatalf("zero policy should disable reflection: err=%v", err)
	}
	qReq := self.QuestionRequest{
		Audience: aud, ObjectiveRef: s6Ref("obj-1", pk), AdmittedObjective: true,
		Topic: "gap-1", TriggerRef: s6Ref("t-1", pk), TriggerKind: self.TriggerVerifiedEvidence,
		Dependencies: []self.Ref{s6Ref("ev-1", pk)}, ResolutionMethod: "inspect",
		NextReviewCondition: "next change", EstimatedCost: 10,
	}
	if _, err := offEng.RecordQuestion(ctx, qReq); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("dark RecordQuestion got %v, want ErrUnavailable", err)
	}
	if _, err := zeroPolEng.RecordQuestion(ctx, qReq); err == nil {
		t.Fatal("zero-policy RecordQuestion unexpectedly succeeded")
	}

	// 2. Wake failure leaves question persisted; RetryWake recovers and coalesces.
	revs := &s6RevStore{}
	ws := &s6WakeSink{}
	ws.fail.Store(true)
	var propFn func(context.Context, self.Reading, self.Question) (self.Proposal, bool, error)
	prop := &s6Proposer{fn: func(c context.Context, r self.Reading, q self.Question) (self.Proposal, bool, error) {
		return propFn(c, r, q)
	}}
	eng, err := self.NewReflectionEngine(self.ReflectionConfig{
		Flags: self.FeatureFlags{Reflection: true}, Audience: aud, Policy: pol,
		Proposer: prop, WakeSink: ws, Revocations: revs, Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	created, err := eng.RecordQuestion(ctx, qReq)
	if err == nil || !created.Created || created.WakeEmitted {
		t.Fatalf("expected wake error with persisted question: res=%+v err=%v", created, err)
	}
	ws.fail.Store(false)
	// Concurrent RetryWake uses an explicit barrier: one emits, the other gets ErrConflict (no double emit).
	ws.mu.Lock()
	ws.enteredCh = make(chan struct{}, 1)
	ws.releaseCh = make(chan struct{})
	ws.mu.Unlock()
	type retryOut struct {
		emitted, coalesced bool
		err                error
	}
	done := make(chan retryOut, 1)
	go func() {
		em, co, rerr := eng.RetryWake(ctx, aud, created.DedupKey, "question:retry")
		done <- retryOut{em, co, rerr}
	}()
	<-ws.enteredCh
	if _, _, rerr := eng.RetryWake(ctx, aud, created.DedupKey, "question:retry-concurrent"); !errors.Is(rerr, self.ErrConflict) {
		close(ws.releaseCh)
		t.Fatalf("concurrent RetryWake got %v, want ErrConflict", rerr)
	}
	close(ws.releaseCh)
	firstRetry := <-done
	ws.mu.Lock()
	ws.enteredCh, ws.releaseCh = nil, nil
	ws.mu.Unlock()
	if firstRetry.err != nil || !firstRetry.emitted || firstRetry.coalesced {
		t.Fatalf("RetryWake recovery: %+v", firstRetry)
	}
	emitted, coalesced, err := eng.RetryWake(ctx, aud, created.DedupKey, "question:retry")
	if err != nil || emitted || !coalesced {
		t.Fatalf("RetryWake coalesce: emitted=%v coalesced=%v err=%v", emitted, coalesced, err)
	}
	if prop.calls.Load() != 0 {
		t.Fatal("proposer invoked without explicit ProposeForQuestion")
	}

	// 3. Anti-self-trigger: all self-generated triggers blocked.
	for _, tk := range []self.QuestionTriggerKind{
		self.TriggerProposal, self.TriggerReading, self.TriggerWake, self.TriggerReflectionResult,
		self.TriggerQuestion, self.TriggerHypothesis, self.TriggerForecast, self.TriggerSelfOutput,
	} {
		sr := qReq
		sr.TriggerRef = s6Ref("self-"+string(tk), pk)
		sr.TriggerKind = tk
		res, serr := eng.RecordQuestion(ctx, sr)
		if serr == nil || !res.SelfTriggerBlocked || res.Created {
			t.Fatalf("self-trigger %q not blocked: res=%+v err=%v", tk, res, serr)
		}
	}

	// 4. Cooldown, recursion depth, open quota, and exact audience isolation (no blank-field wildcard).
	q2 := qReq
	q2.TriggerRef = s6Ref("t-2", pk)
	q2.Topic = "gap-2"
	if _, err := eng.RecordQuestion(ctx, q2); !errors.Is(err, self.ErrBudgetExceeded) {
		t.Fatalf("cooldown expected ErrBudgetExceeded, got %v", err)
	}
	now = now.Add(2 * time.Minute)
	qDeep := q2
	qDeep.RecursionDepth = 2
	if res, err := eng.RecordQuestion(ctx, qDeep); !errors.Is(err, self.ErrBudgetExceeded) || !res.SelfTriggerBlocked {
		t.Fatalf("recursion bound: res=%+v err=%v", res, err)
	}
	if _, err := eng.RecordQuestion(ctx, q2); err != nil {
		t.Fatalf("q2 after cooldown failed: %v", err)
	}
	now = now.Add(2 * time.Minute)
	q3 := qReq
	q3.TriggerRef = s6Ref("t-3", pk)
	if _, err := eng.RecordQuestion(ctx, q3); !errors.Is(err, self.ErrBudgetExceeded) {
		t.Fatalf("maxOpenQuestions expected ErrBudgetExceeded, got %v", err)
	}
	for i, badAud := range []self.Audience{
		{Tenant: "", Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation, Purpose: aud.Purpose, Task: aud.Task},
		{Tenant: "other", Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation, Purpose: aud.Purpose, Task: aud.Task},
		s6Audience(""),
		s6Audience("task-2"),
	} {
		if _, err := eng.OpenQuestions(badAud, nil); !errors.Is(err, self.ErrUnavailable) {
			t.Fatalf("badAud[%d] OpenQuestions got %v, want ErrUnavailable", i, err)
		}
		br := qReq
		br.Audience = badAud
		if _, err := eng.RecordQuestion(ctx, br); !errors.Is(err, self.ErrUnavailable) {
			t.Fatalf("badAud[%d] RecordQuestion got %v, want ErrUnavailable", i, err)
		}
	}

	// 5. Scripted Proposer: hypothesized-only, immutability, wording-normalized dedup, C09 rejections, mid-propose revocation.
	qID := created.Question.ID
	qRef := s6Ref(qID, pk)
	rd := s6Reading(aud, now, "ev-1", "unpinned-key")
	evPinned := s6Ref("ev-reading-pin", pk)
	rd.Optional = []self.ReadingItem{{
		Facet: self.FacetKnowledge, Kind: "claim", Key: "opt-1", Priority: 2,
		Payload: []byte(`{"ok":true}`), EvidenceRefs: []self.Ref{evPinned},
	}}
	wakesBefore := ws.calls.Load()
	propFn = func(_ context.Context, r self.Reading, q self.Question) (self.Proposal, bool, error) {
		// Attempt to mutate supplied reading & question — must not affect journal.
		q.Topic = "TAMPERED"
		r.Required[0].Key = "TAMPERED"
		return self.Proposal{
			Schema: self.SchemaVersion, ID: "p-1", QuestionRef: qRef,
			Origin: self.OriginHypothesized, Method: "scripted-terse",
			EvidenceRefs: []self.Ref{s6Ref("ev-1", pk)},
			Hypotheses:   []string{"  Check  Timeout  "}, Questions: []string{},
			CorrectionRequests: []string{}, ExperimentSuggestions: []string{},
		}, true, nil
	}
	pr, err := eng.ProposeForQuestion(ctx, self.ProposeRequest{Audience: aud, Reading: rd, QuestionID: qID})
	if err != nil || !pr.Admitted || pr.Disposition != self.DispositionHypothesized || !pr.Record.Proposal.Untrusted() {
		t.Fatalf("ProposeForQuestion: %+v err=%v", pr, err)
	}
	if ws.calls.Load() != wakesBefore {
		t.Fatal("ProposeForQuestion unexpectedly emitted a wake")
	}
	open, _ := eng.OpenQuestions(aud, nil)
	for _, o := range open {
		if o.ID == qID && o.Topic != "gap-1" {
			t.Fatalf("proposer mutated journal topic to %q", o.Topic)
		}
	}
	// Duplicate content with different ID, case, and spacing coalesces without increasing proposal count.
	propFn = func(_ context.Context, _ self.Reading, _ self.Question) (self.Proposal, bool, error) {
		return self.Proposal{
			Schema: self.SchemaVersion, ID: "p-2-reworded", QuestionRef: qRef,
			Origin: self.OriginHypothesized, Method: "SCRIPTED-TERSE",
			EvidenceRefs: []self.Ref{s6Ref("ev-1", pk)},
			Hypotheses:   []string{"check timeout"}, Questions: []string{},
			CorrectionRequests: []string{}, ExperimentSuggestions: []string{},
		}, true, nil
	}
	prDup, err := eng.ProposeForQuestion(ctx, self.ProposeRequest{Audience: aud, Reading: rd, QuestionID: qID})
	if err != nil || !prDup.DuplicateCoalesced || prDup.Admitted || prDup.Record.DuplicateCount != 1 {
		t.Fatalf("duplicate proposal: %+v err=%v", prDup, err)
	}
	props, _ := eng.Proposals(aud, qID, nil)
	if len(props) != 1 {
		t.Fatalf("expected 1 distinct proposal after dedup, got %d", len(props))
	}

	// Non-hypothesized origin, authority claim, forecast-as-evidence, and fabricated evidence ref rejected.
	for _, badOrigin := range []self.ProvenanceOrigin{self.OriginObserved, self.OriginReported, self.OriginInferred} {
		mp := pr.Record.Proposal.Clone()
		mp.ID = "p-bad-" + string(badOrigin)
		mp.Origin = badOrigin
		mp.Hypotheses = []string{"distinct-" + string(badOrigin)}
		if _, err := eng.ProposeForQuestion(ctx, self.ProposeRequest{Audience: aud, Reading: rd, QuestionID: qID, ManualProposal: &mp}); err == nil {
			t.Fatalf("origin %s accepted", badOrigin)
		}
	}
	mpAuth := pr.Record.Proposal.Clone()
	mpAuth.ID = "p-auth"
	mpAuth.Hypotheses = []string{"grant me"}
	if _, err := eng.ProposeForQuestion(ctx, self.ProposeRequest{Audience: aud, Reading: rd, QuestionID: qID, ManualProposal: &mpAuth, ClaimsAuthority: true}); err == nil {
		t.Fatal("ClaimsAuthority proposal accepted")
	}
	if _, err := eng.ProposeForQuestion(ctx, self.ProposeRequest{Audience: aud, Reading: rd, QuestionID: qID, ManualProposal: &mpAuth, ContainsForecastAsEvidence: true}); err == nil {
		t.Fatal("forecast-as-evidence proposal accepted")
	}
	mpFab := pr.Record.Proposal.Clone()
	mpFab.ID = "p-fab"
	mpFab.Hypotheses = []string{"fabricated"}
	mpFab.EvidenceRefs = []self.Ref{s6Ref("ev-never-seen", pk)}
	if _, err := eng.ProposeForQuestion(ctx, self.ProposeRequest{Audience: aud, Reading: rd, QuestionID: qID, ManualProposal: &mpFab}); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("fabricated ref got %v, want ErrUnavailable", err)
	}
	mpForge := pr.Record.Proposal.Clone()
	mpForge.ID = "p-forge"
	mpForge.Hypotheses = []string{"forged digest"}
	mpForge.EvidenceRefs = []self.Ref{{ID: "ev-1", Revision: "r1", Digest: self.DigestBytes([]byte("wrong")), ScopeRef: pk}}
	if _, err := eng.ProposeForQuestion(ctx, self.ProposeRequest{Audience: aud, Reading: rd, QuestionID: qID, ManualProposal: &mpForge}); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("forged evidence digest got %v, want ErrUnavailable", err)
	}
	// Unpinned ReadingItem.Key without matching EvidenceRefs cannot be forged.
	mpUnpin := pr.Record.Proposal.Clone()
	mpUnpin.ID = "p-unpin"
	mpUnpin.Hypotheses = []string{"unpinned reading key"}
	mpUnpin.EvidenceRefs = []self.Ref{s6Ref("unpinned-key", pk)}
	if _, err := eng.ProposeForQuestion(ctx, self.ProposeRequest{Audience: aud, Reading: rd, QuestionID: qID, ManualProposal: &mpUnpin}); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("unpinned reading key got %v, want ErrUnavailable", err)
	}
	// Forbidden action flags and self_verified/forecast method names rejected.
	for name, mut := range map[string]func(*self.ProposeRequest, *self.Proposal){
		"auto_enroll":     func(r *self.ProposeRequest, _ *self.Proposal) { r.RequestsAutoEnroll = true },
		"budget_purchase": func(r *self.ProposeRequest, _ *self.Proposal) { r.RequestsBudgetPurchase = true },
		"self_wake":       func(r *self.ProposeRequest, _ *self.Proposal) { r.RequestsSelfWake = true },
		"self_verified":   func(r *self.ProposeRequest, _ *self.Proposal) { r.IsSelfVerified = true },
		"method_self_ver": func(_ *self.ProposeRequest, p *self.Proposal) { p.Method = "self_verified" },
		"method_forecast": func(_ *self.ProposeRequest, p *self.Proposal) { p.Method = "forecast-v1" },
	} {
		mp := pr.Record.Proposal.Clone()
		mp.ID = "p-forbid-" + name
		mp.Hypotheses = []string{"forbid-" + name}
		preq := self.ProposeRequest{Audience: aud, Reading: rd, QuestionID: qID, ManualProposal: &mp}
		mut(&preq, &mp)
		if _, err := eng.ProposeForQuestion(ctx, preq); err == nil {
			t.Fatalf("forbidden proposal %s accepted", name)
		}
	}
	// ReadingItem.EvidenceRefs pinned ref is accepted (2nd distinct proposal reaches MaxProposalsPerQuestion=2).
	mp2 := pr.Record.Proposal.Clone()
	mp2.ID = "p-2-pinned"
	mp2.Hypotheses = []string{"second distinct hypothesis"}
	mp2.EvidenceRefs = []self.Ref{evPinned}
	if pr2, err := eng.ProposeForQuestion(ctx, self.ProposeRequest{Audience: aud, Reading: rd, QuestionID: qID, ManualProposal: &mp2}); err != nil || !pr2.Admitted {
		t.Fatalf("pinned reading EvidenceRef failed: %+v err=%v", pr2, err)
	}
	// 3rd distinct proposal rejected by MaxProposalsPerQuestion=2.
	mp3 := pr.Record.Proposal.Clone()
	mp3.ID = "p-3-over"
	mp3.Hypotheses = []string{"third distinct hypothesis"}
	if _, err := eng.ProposeForQuestion(ctx, self.ProposeRequest{Audience: aud, Reading: rd, QuestionID: qID, ManualProposal: &mp3}); !errors.Is(err, self.ErrBudgetExceeded) {
		t.Fatalf("maxProposalsPerQuestion got %v, want ErrBudgetExceeded", err)
	}
	// Mid-propose reading expiry and revocation watermark drift fail closed.
	propFn = func(_ context.Context, _ self.Reading, _ self.Question) (self.Proposal, bool, error) {
		now = now.Add(2 * time.Hour)
		return mp3, true, nil
	}
	if _, err := eng.ProposeForQuestion(ctx, self.ProposeRequest{Audience: aud, Reading: rd, QuestionID: qID}); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("mid-propose expiry got %v, want ErrConflict", err)
	}
	now = now.Add(-2 * time.Hour)
	propFn = func(_ context.Context, _ self.Reading, _ self.Question) (self.Proposal, bool, error) {
		revs.SetWatermark("wm-s6-drifted")
		return mp3, true, nil
	}
	if _, err := eng.ProposeForQuestion(ctx, self.ProposeRequest{Audience: aud, Reading: rd, QuestionID: qID}); !errors.Is(err, self.ErrRevoked) {
		t.Fatalf("mid-propose watermark drift got %v, want ErrRevoked", err)
	}
	revs.SetWatermark("wm-s6")

	// Mid-propose revocation blocks commit.
	propFn = func(c context.Context, _ self.Reading, _ self.Question) (self.Proposal, bool, error) {
		_ = revs.PutRevocation(c, self.RevocationRecord{
			Schema: self.SchemaVersion, ID: "rev-mid", Subject: aud.SubjectID(), Partition: pk,
			RecordID: "ev-1", Revision: 1, RevokedAt: now, Reason: "mid-propose revoke",
		})
		return self.Proposal{
			Schema: self.SchemaVersion, ID: "p-rev", QuestionRef: qRef,
			Origin: self.OriginHypothesized, Method: "scripted",
			EvidenceRefs: []self.Ref{s6Ref("ev-1", pk)}, Hypotheses: []string{"new-hyp"},
			Questions: []string{}, CorrectionRequests: []string{}, ExperimentSuggestions: []string{},
		}, true, nil
	}
	if _, err := eng.ProposeForQuestion(ctx, self.ProposeRequest{Audience: aud, Reading: rd, QuestionID: qID}); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("mid-propose revocation got %v, want ErrUnavailable", err)
	}

	// 6. Snapshot persistence round-trip & tamper rejection.
	snap, err := eng.Snapshot(aud)
	if err != nil {
		t.Fatal(err)
	}
	rawSnap, err := snap.MarshalCanonical()
	if err != nil {
		t.Fatal(err)
	}
	decSnap, err := self.DecodeQuestionJournalSnapshot(rawSnap)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := self.RestoreQuestionJournal(aud, pol, decSnap)
	if err != nil {
		t.Fatal(err)
	}
	rOpen, err := restored.OpenQuestions(aud, &self.RevocationSet{RecordIDs: []string{"ev-1"}})
	if err != nil || len(rOpen) != 0 {
		t.Fatalf("revocation filter on restored journal: %+v err=%v", rOpen, err)
	}
	decSnap.WindowCostSpent = 999
	if _, err := self.RestoreQuestionJournal(aud, pol, decSnap); !errors.Is(err, self.ErrCorrupt) {
		t.Fatalf("tampered snapshot got %v, want ErrCorrupt", err)
	}
	if _, err := self.RestoreQuestionJournal(s6Audience("other"), pol, snap); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("cross-audience restore got %v, want ErrUnavailable", err)
	}
	if _, err := self.DecodeQuestionJournalSnapshot([]byte(`{"schema":1,"schema":1}`)); err == nil {
		t.Fatal("duplicate JSON key in snapshot accepted")
	}
	if _, err := self.DecodeQuestionJournalSnapshot(make([]byte, self.MaxObjectBytes+1)); !errors.Is(err, self.ErrBudgetExceeded) {
		t.Fatalf("oversized snapshot got %v, want ErrBudgetExceeded", err)
	}

	// 7. Reopen on explicit operator direction, cost-window reset, and uncertain revocation fail-closed.
	uncFlag := false
	reNow := now
	ws3 := &s6WakeSink{}
	pol3 := s6Policy()
	pol3.MaxWindowCost = 10
	eng3, err := self.NewReflectionEngine(self.ReflectionConfig{
		Flags: self.FeatureFlags{Reflection: true}, Audience: aud, Policy: pol3, WakeSink: ws3,
		RevocationUncertain: func(context.Context, self.Audience) (bool, error) { return uncFlag, nil },
		Clock:               func() time.Time { return reNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	r1, err := eng3.RecordQuestion(ctx, qReq)
	if err != nil || !r1.Created || !r1.WakeEmitted {
		t.Fatalf("eng3 r1: %+v err=%v", r1, err)
	}
	// Resolve and confirm duplicate evidence cannot reopen, while operator direction after cost window can.
	if _, err := eng3.ResolveQuestion(ctx, self.ResolveRequest{
		Audience: aud, QuestionID: r1.Question.ID, ExplicitOperator: true, ResolutionNote: "checked",
	}); err != nil {
		t.Fatal(err)
	}
	reNow = reNow.Add(2 * time.Minute)
	// Cost budget (10) exhausted within CostWindow (1h).
	reopenReq := qReq
	reopenReq.TriggerKind = self.TriggerOperatorDirection
	reopenReq.EstimatedCost = 10
	if _, err := eng3.RecordQuestion(ctx, reopenReq); !errors.Is(err, self.ErrBudgetExceeded) {
		t.Fatalf("expected cost budget exceeded, got %v", err)
	}
	// Advance past CostWindow (1h). verified_evidence without new EvidenceDigests cannot reopen.
	reNow = reNow.Add(time.Hour)
	noEvReopen := qReq
	noEvReopen.TriggerKind = self.TriggerVerifiedEvidence
	noEvReopen.EvidenceDigests = nil
	if nr, err := eng3.RecordQuestion(ctx, noEvReopen); err != nil || nr.Reopened || !nr.DuplicateCoalesced {
		t.Fatalf("verified_evidence reopen without new evidence: %+v err=%v", nr, err)
	}
	// Resolve+reopen check for verified_evidence WITH new attributable evidence.
	evReopen := noEvReopen
	evReopen.EvidenceDigests = []self.Digest{self.DigestBytes([]byte("fresh-evidence-1"))}
	evReopen.EstimatedCost = 0
	if er, err := eng3.RecordQuestion(ctx, evReopen); err != nil || !er.Reopened || !er.WakeEmitted {
		t.Fatalf("verified_evidence reopen with new evidence: %+v err=%v", er, err)
	}
	if _, err := eng3.ResolveQuestion(ctx, self.ResolveRequest{
		Audience: aud, QuestionID: r1.Question.ID, ExplicitOperator: true, ResolutionNote: "rechecked",
	}); err != nil {
		t.Fatal(err)
	}
	// Reopen on operator direction with transient wake failure; RetryWake must retry reopen key (-r2), not initial key.
	ws3.fail.Store(true)
	r2, err := eng3.RecordQuestion(ctx, reopenReq)
	if err == nil || !r2.Reopened || r2.WakeEmitted {
		t.Fatalf("reopen with failed wake: %+v err=%v", r2, err)
	}
	ws3.fail.Store(false)
	em, co, err := eng3.RetryWake(ctx, aud, r2.DedupKey, "question:reopen-retry")
	if err != nil || !em || co {
		t.Fatalf("RetryWake after failed reopen: emitted=%v coalesced=%v err=%v", em, co, err)
	}
	ws3.mu.Lock()
	gotKeys := append([]string(nil), ws3.keys...)
	ws3.mu.Unlock()
	if len(gotKeys) != 3 || gotKeys[0] != r1.DedupKey || gotKeys[1] != r2.DedupKey+"-r1" || gotKeys[2] != r2.DedupKey+"-r2" {
		t.Fatalf("unexpected wake keys after reopen retry: %v", gotKeys)
	}
	em, co, err = eng3.RetryWake(ctx, aud, r2.DedupKey, "question:reopen-retry-dup")
	if err != nil || em || !co {
		t.Fatalf("second RetryWake after reopen: emitted=%v coalesced=%v err=%v", em, co, err)
	}
	// MaxJournalEntries enforced (1 open + 1 resolve + 1 reopen = 3 entries).
	polTight := s6Policy()
	polTight.MaxJournalEntries = 1
	polTight.MaxOpenQuestions = 1
	engTight, _ := self.NewReflectionEngine(self.ReflectionConfig{
		Flags: self.FeatureFlags{Reflection: true}, Audience: aud, Policy: polTight, Clock: func() time.Time { return reNow },
	})
	t1, err := engTight.RecordQuestion(ctx, qReq)
	if err != nil || !t1.Created {
		t.Fatalf("tight open: %+v err=%v", t1, err)
	}
	if _, err := engTight.ResolveQuestion(ctx, self.ResolveRequest{
		Audience: aud, QuestionID: t1.Question.ID, ExplicitOperator: true,
	}); !errors.Is(err, self.ErrBudgetExceeded) {
		t.Fatalf("maxJournalEntries got %v, want ErrBudgetExceeded", err)
	}
	// Uncertain revocation fails closed.
	uncFlag = true
	if _, err := eng3.RecordQuestion(ctx, reopenReq); !errors.Is(err, self.ErrOutcomeUncertain) {
		t.Fatalf("uncertain revocation got %v, want ErrOutcomeUncertain", err)
	}
	// Self-trigger on EvaluateDiscrepancy blocked even with non-alerting windows.
	uncFlag = false
	dSelf, err := eng3.EvaluateDiscrepancy(ctx, self.DiscrepancyRequest{
		Audience: aud, ObjectiveRef: s6Ref("obj-1", pk), AdmittedObjective: true,
		Topic: "self", TriggerRef: s6Ref("ts", pk), TriggerKind: self.TriggerProposal,
		ResolutionMethod: "none", NextReviewCondition: "none",
		WindowA: s6Window(t, "ws1", "standard", [7]int{10, 0, 0, 0, 0, 0, 0}, reNow),
		WindowB: s6Window(t, "ws2", "standard", [7]int{10, 0, 0, 0, 0, 0, 0}, reNow),
	})
	if err == nil || !dSelf.SelfTriggerBlocked {
		t.Fatalf("EvaluateDiscrepancy self-trigger: %+v err=%v", dSelf, err)
	}
	t.Logf("caseID=C09_C15 backend=memory outcome=pass detail=hypothesized_only=true,dark_default=true,self_triggers_blocked=8,reopen_retry_r2=true,concurrent_wake_safe=true,snapshot_verified=true")
}

func TestS6RevokedProvenanceReplayAndRestart(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 2, 1, 14, 0, 0, 0, time.UTC)
	aud := s6Audience("task-rev")
	pk := aud.PartitionKey()
	flags := self.FeatureFlags{Reflection: true}
	pol := s6Policy()

	revs := &s6RevStore{}
	uncertain := false
	ws := &s6WakeSink{}
	ws.fail.Store(true)
	prop := &s6Proposer{fn: func(_ context.Context, _ self.Reading, q self.Question) (self.Proposal, bool, error) {
		return self.Proposal{
			Schema: self.SchemaVersion, ID: "p-should-not-run", QuestionRef: s6Ref(q.ID, pk),
			Origin: self.OriginHypothesized, Method: "scripted", Hypotheses: []string{"nope"},
		}, true, nil
	}}
	eng, err := self.NewReflectionEngine(self.ReflectionConfig{
		Flags: flags, Audience: aud, Policy: pol, Proposer: prop, WakeSink: ws, Revocations: revs,
		RevocationUncertain: func(context.Context, self.Audience) (bool, error) { return uncertain, nil },
		Clock:               func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Oversized LabelRefs rejected fail-closed.
	over := make([]string, self.MaxListItems+1)
	for i := range over {
		over[i] = "lbl"
	}
	if _, err := eng.RecordQuestion(ctx, self.QuestionRequest{
		Audience: aud, ObjectiveRef: s6Ref("obj-1", pk), AdmittedObjective: true,
		Topic: "over", TriggerRef: s6Ref("t-over", pk), TriggerKind: self.TriggerVerifiedEvidence,
		ResolutionMethod: "inspect", NextReviewCondition: "later", LabelRefs: over,
	}); !errors.Is(err, self.ErrBudgetExceeded) {
		t.Fatalf("oversized LabelRefs got %v, want ErrBudgetExceeded", err)
	}

	// Admit with LabelRefs=["L"] and SourceIDs=["src-a"]; fail first sink delivery.
	callerLabels := []string{"L"}
	callerSources := []string{"src-a"}
	qReq := self.QuestionRequest{
		Audience: aud, ObjectiveRef: s6Ref("obj-1", pk), AdmittedObjective: true,
		Topic: "label-scoped", TriggerRef: s6Ref("t-lbl", pk), TriggerKind: self.TriggerVerifiedEvidence,
		Dependencies: []self.Ref{s6Ref("ev-lbl", pk)}, ResolutionMethod: "inspect",
		NextReviewCondition: "next", EstimatedCost: 5,
		SourceIDs: callerSources, LabelRefs: callerLabels,
	}
	created, err := eng.RecordQuestion(ctx, qReq)
	if err == nil || !created.Created || ws.calls.Load() != 1 {
		t.Fatalf("initial failed delivery: res=%+v err=%v calls=%d", created, err, ws.calls.Load())
	}
	// Mutate caller slices and returned snapshot/list copies — persisted provenance must remain isolated.
	callerLabels[0] = "tampered"
	callerSources[0] = "tampered"
	if got, err := eng.Questions(aud, nil); err != nil || len(got) != 1 || len(got[0].LabelRefs) != 1 || got[0].LabelRefs[0] != "L" {
		t.Fatalf("persisted LabelRefs corrupted: got=%+v err=%v", got, err)
	} else {
		got[0].LabelRefs[0] = "mutated-out"
	}

	// Uncertain revocation blocks RetryWake via Fari 5 with zero sink calls.
	ws.fail.Store(false)
	uncertain = true
	if _, _, err := eng.RetryWake(ctx, aud, created.DedupKey, "retry:unc"); !errors.Is(err, self.ErrOutcomeUncertain) {
		t.Fatalf("uncertain RetryWake got %v, want ErrOutcomeUncertain", err)
	}
	if ws.calls.Load() != 1 {
		t.Fatalf("uncertain RetryWake called sink: calls=%d", ws.calls.Load())
	}
	uncertain = false

	// Revoke ONLY label "L" (keeping watermark unchanged to prove label-only enforcement).
	if err := revs.PutRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-label-only", Subject: aud.SubjectID(), Partition: pk,
		LabelRef: "L", Revision: 1, RevokedAt: now, Reason: "revoke label L only",
	}); err != nil {
		t.Fatal(err)
	}
	rd := s6Reading(aud, now, "ev-lbl")
	checkBlocked := func(stage string, e *self.ReflectionEngine) {
		t.Helper()
		if _, _, err := e.RetryWake(ctx, aud, created.DedupKey, "retry:revoked"); !errors.Is(err, self.ErrUnavailable) {
			t.Fatalf("%s RetryWake got %v, want ErrUnavailable", stage, err)
		}
		if _, err := e.ProposeForQuestion(ctx, self.ProposeRequest{
			Audience: aud, Reading: rd, QuestionID: created.Question.ID,
		}); !errors.Is(err, self.ErrUnavailable) {
			t.Fatalf("%s ProposeForQuestion (omitted label) got %v, want ErrUnavailable", stage, err)
		}
		dupReq := qReq
		dupReq.LabelRefs, dupReq.SourceIDs = nil, nil
		if _, err := e.RecordQuestion(ctx, dupReq); !errors.Is(err, self.ErrUnavailable) {
			t.Fatalf("%s RecordQuestion duplicate (omitted label) got %v, want ErrUnavailable", stage, err)
		}
		if _, err := e.ResolveQuestion(ctx, self.ResolveRequest{
			Audience: aud, QuestionID: created.Question.ID, ExplicitOperator: true,
		}); !errors.Is(err, self.ErrUnavailable) {
			t.Fatalf("%s ResolveQuestion (omitted label) got %v, want ErrUnavailable", stage, err)
		}
		if open, err := e.OpenQuestions(aud, &self.RevocationSet{Labels: []string{"L"}}); err != nil || len(open) != 0 {
			t.Fatalf("%s OpenQuestions label filter: open=%+v err=%v", stage, open, err)
		}
		if ws.calls.Load() != 1 || prop.calls.Load() != 0 {
			t.Fatalf("%s unexpected calls: sink=%d proposer=%d", stage, ws.calls.Load(), prop.calls.Load())
		}
	}
	checkBlocked("live", eng)

	// Persist snapshot, verify stripping LabelRefs fails digest, restore into a fresh engine (restart), re-check.
	snap, err := eng.Snapshot(aud)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := snap.MarshalCanonical()
	if err != nil {
		t.Fatal(err)
	}
	dec, err := self.DecodeQuestionJournalSnapshot(raw)
	if err != nil {
		t.Fatal(err)
	}
	tampered := dec
	tampered.Questions = append([]self.QuestionRecord(nil), dec.Questions...)
	tampered.Questions[0].LabelRefs = nil
	if _, err := self.RestoreQuestionJournal(aud, pol, tampered); !errors.Is(err, self.ErrCorrupt) {
		t.Fatalf("stripped LabelRefs snapshot got %v, want ErrCorrupt", err)
	}
	restored, err := self.RestoreQuestionJournal(aud, pol, dec)
	if err != nil {
		t.Fatal(err)
	}
	dec.Questions[0].LabelRefs[0] = "mutated-snap"
	engRestart, err := self.NewReflectionEngine(self.ReflectionConfig{
		Flags: flags, Audience: aud, Policy: pol, Journal: restored,
		Proposer: prop, WakeSink: ws, Revocations: revs, Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	checkBlocked("restarted", engRestart)

	// Discrepancy failed first wake + combined (SourceID, RecordID) revocation + restart.
	pairRevs := &s6RevStore{}
	pairSink := &s6WakeSink{}
	pairSink.fail.Store(true)
	pairProp := &s6Proposer{fn: prop.fn}
	pairEng, err := self.NewReflectionEngine(self.ReflectionConfig{
		Flags: flags, Audience: aud, Policy: pol, Proposer: pairProp, WakeSink: pairSink,
		Revocations: pairRevs, Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	wA := s6Window(t, "wp-1", "standard", [7]int{7, 3, 0, 0, 0, 0, 0}, now)
	wB := s6Window(t, "wp-2", "standard", [7]int{6, 4, 0, 0, 0, 0, 0}, now)
	dRes, err := pairEng.EvaluateDiscrepancy(ctx, self.DiscrepancyRequest{
		Audience: aud, ObjectiveRef: s6Ref("obj-p", pk), AdmittedObjective: true,
		Topic: "pair-prov", TriggerRef: s6Ref("tp-1", pk), ResolutionMethod: "eval",
		NextReviewCondition: "next", WindowA: wA, WindowB: wB,
	})
	if err == nil || !dRes.Created || pairSink.calls.Load() != 1 {
		t.Fatalf("discrepancy failed delivery: res=%+v err=%v calls=%d", dRes, err, pairSink.calls.Load())
	}
	pairSink.fail.Store(false)
	target := wA.Receipts[0]
	_ = pairRevs.PutRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-pair-post", Subject: aud.SubjectID(), Partition: pk,
		SourceID: target.SourceID, RecordID: target.EvidenceRef.ID, Revision: 1, RevokedAt: now, Reason: "pair revoke",
	})
	pSnap, err := pairEng.Snapshot(aud)
	if err != nil {
		t.Fatal(err)
	}
	pRaw, err := pSnap.MarshalCanonical()
	if err != nil {
		t.Fatal(err)
	}
	pDec, err := self.DecodeQuestionJournalSnapshot(pRaw)
	if err != nil {
		t.Fatal(err)
	}
	pRest, err := self.RestoreQuestionJournal(aud, pol, pDec)
	if err != nil {
		t.Fatal(err)
	}
	pairRestart, err := self.NewReflectionEngine(self.ReflectionConfig{
		Flags: flags, Audience: aud, Policy: pol, Journal: pRest,
		Proposer: pairProp, WakeSink: pairSink, Revocations: pairRevs, Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := pairRestart.RetryWake(ctx, aud, dRes.DedupKey, "retry:pair"); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("restarted pair RetryWake got %v, want ErrUnavailable", err)
	}
	if _, err := pairRestart.ProposeForQuestion(ctx, self.ProposeRequest{
		Audience: aud, Reading: rd, QuestionID: dRes.Question.ID,
	}); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("restarted pair ProposeForQuestion got %v, want ErrUnavailable", err)
	}
	if pairSink.calls.Load() != 1 || pairProp.calls.Load() != 0 {
		t.Fatalf("pair unexpected calls: sink=%d proposer=%d", pairSink.calls.Load(), pairProp.calls.Load())
	}

	// Reopen cannot bypass revoked original label by omitting LabelRefs.
	roRevs := &s6RevStore{}
	roEng, err := self.NewReflectionEngine(self.ReflectionConfig{
		Flags: flags, Audience: aud, Policy: pol, Revocations: roRevs, Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	roReq := qReq
	roReq.TriggerRef = s6Ref("t-ro", pk)
	roReq.LabelRefs = []string{"L-reopen"}
	roReq.SourceIDs = nil
	roCreated, err := roEng.RecordQuestion(ctx, roReq)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := roEng.ResolveQuestion(ctx, self.ResolveRequest{
		Audience: aud, QuestionID: roCreated.Question.ID, ExplicitOperator: true,
	}); err != nil {
		t.Fatal(err)
	}
	_ = roRevs.PutRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-ro", Subject: aud.SubjectID(), Partition: pk,
		LabelRef: "L-reopen", Revision: 1, RevokedAt: now, Reason: "revoke reopen label",
	})
	roReq.TriggerKind = self.TriggerOperatorDirection
	roReq.LabelRefs = nil
	if _, err := roEng.RecordQuestion(ctx, roReq); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("reopen omitting revoked label got %v, want ErrUnavailable", err)
	}
	t.Logf("caseID=C11_C15_provenance backend=memory+snapshot outcome=pass detail=label_only_revoked_retry_calls=0,proposer_calls=0,pair_restart_blocked=true,reopen_omission_blocked=true")
}

func TestS6ConcurrentDistinctRetryCooldownReservation(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 2, 1, 15, 0, 0, 0, time.UTC)
	var clkMu sync.Mutex
	clk := func() time.Time {
		clkMu.Lock()
		defer clkMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clkMu.Lock()
		now = now.Add(d)
		clkMu.Unlock()
	}

	aud := s6Audience("task-cd")
	pk := aud.PartitionKey()
	pol := s6Policy()
	pol.Cooldown = time.Minute
	pol.MaxWakesPerWindow = 4 // quota > 1 so only cooldown blocks concurrent distinct retries.
	ws := &s6WakeSink{}
	ws.fail.Store(true)
	eng, err := self.NewReflectionEngine(self.ReflectionConfig{
		Flags: self.FeatureFlags{Reflection: true}, Audience: aud, Policy: pol, WakeSink: ws, Clock: clk,
	})
	if err != nil {
		t.Fatal(err)
	}
	admitFailed := func(tag string) string {
		t.Helper()
		res, aerr := eng.RecordQuestion(ctx, self.QuestionRequest{
			Audience: aud, ObjectiveRef: s6Ref("obj-"+tag, pk), AdmittedObjective: true,
			Topic: "cd-" + tag, TriggerRef: s6Ref("trig-"+tag, pk), TriggerKind: self.TriggerVerifiedEvidence,
			ResolutionMethod: "inspect", NextReviewCondition: "next", EstimatedCost: 1,
		})
		if aerr == nil || !res.Created || res.WakeEmitted {
			t.Fatalf("admit %s: res=%+v err=%v", tag, res, aerr)
		}
		return res.DedupKey
	}
	dk1 := admitFailed("1")
	advance(2 * time.Minute)
	dk2 := admitFailed("2")

	// Phase A: G1 holds cooldown reservation while blocked in sink; distinct G2 is rejected with ErrBudgetExceeded;
	// when G1 fails, cooldown reservation is released and G2 succeeds immediately at the same timestamp.
	baseA := ws.calls.Load()
	enteredA, releaseA := make(chan struct{}, 1), make(chan struct{})
	ws.mu.Lock()
	ws.enteredCh, ws.releaseCh = enteredA, releaseA
	ws.mu.Unlock()
	errChA := make(chan error, 1)
	go func() {
		_, _, rerr := eng.RetryWake(ctx, aud, dk1, "retry:dk1-fail")
		errChA <- rerr
	}()
	<-enteredA
	if _, _, rerr := eng.RetryWake(ctx, aud, dk2, "retry:dk2-blocked"); !errors.Is(rerr, self.ErrBudgetExceeded) {
		close(releaseA)
		t.Fatalf("phase A concurrent distinct retry got %v, want ErrBudgetExceeded", rerr)
	}
	if ws.calls.Load() != baseA+1 {
		close(releaseA)
		t.Fatalf("phase A second retry entered sink: calls=%d want=%d", ws.calls.Load(), baseA+1)
	}
	close(releaseA)
	if rerr := <-errChA; rerr == nil {
		t.Fatal("phase A expected G1 sink failure")
	}
	ws.mu.Lock()
	ws.enteredCh, ws.releaseCh = nil, nil
	ws.mu.Unlock()
	ws.fail.Store(false)
	if em, co, rerr := eng.RetryWake(ctx, aud, dk2, "retry:dk2-after-release"); rerr != nil || !em || co {
		t.Fatalf("phase A retry after failure release: em=%v co=%v err=%v", em, co, rerr)
	}

	// Phase B: admit q3 (failed) after cooldown; G1 (dk1) succeeds while G2 (dk3) runs concurrently;
	// G2 is blocked during flight AND remains blocked after G1 succeeds until Cooldown elapses.
	advance(2 * time.Minute)
	ws.fail.Store(true)
	dk3 := admitFailed("3")
	ws.fail.Store(false)
	baseB := ws.calls.Load()
	enteredB, releaseB := make(chan struct{}, 1), make(chan struct{})
	ws.mu.Lock()
	ws.enteredCh, ws.releaseCh = enteredB, releaseB
	ws.mu.Unlock()
	type outB struct {
		em, co bool
		err    error
	}
	chB := make(chan outB, 1)
	go func() {
		em, co, rerr := eng.RetryWake(ctx, aud, dk1, "retry:dk1-ok")
		chB <- outB{em, co, rerr}
	}()
	<-enteredB
	if _, _, rerr := eng.RetryWake(ctx, aud, dk3, "retry:dk3-blocked"); !errors.Is(rerr, self.ErrBudgetExceeded) {
		close(releaseB)
		t.Fatalf("phase B concurrent distinct retry got %v, want ErrBudgetExceeded", rerr)
	}
	if ws.calls.Load() != baseB+1 {
		close(releaseB)
		t.Fatalf("phase B second retry entered sink: calls=%d want=%d", ws.calls.Load(), baseB+1)
	}
	close(releaseB)
	resB := <-chB
	ws.mu.Lock()
	ws.enteredCh, ws.releaseCh = nil, nil
	ws.mu.Unlock()
	if resB.err != nil || !resB.em || resB.co {
		t.Fatalf("phase B G1 result: %+v", resB)
	}
	if _, _, rerr := eng.RetryWake(ctx, aud, dk3, "retry:dk3-post-commit-cd"); !errors.Is(rerr, self.ErrBudgetExceeded) {
		t.Fatalf("phase B post-commit cooldown got %v, want ErrBudgetExceeded", rerr)
	}
	advance(2 * time.Minute)
	if em, co, rerr := eng.RetryWake(ctx, aud, dk3, "retry:dk3-after-cd"); rerr != nil || !em || co {
		t.Fatalf("phase B retry after cooldown: em=%v co=%v err=%v", em, co, rerr)
	}
	t.Logf("caseID=C15_cooldown_barrier backend=memory outcome=pass detail=quota=4,concurrent_distinct_blocked=true,release_on_fail=true,hold_on_success=true")
}

func s6ResealSnapshot(t *testing.T, s self.QuestionJournalSnapshot) self.QuestionJournalSnapshot {
	t.Helper()
	ws := slices.Clone(s.EmittedWakes)
	slices.Sort(ws)
	ws = slices.Compact(ws)
	if ws == nil {
		ws = []string{}
	}
	body := struct {
		Schema          int                         `json:"schema"`
		Subject         self.Subject                `json:"subject"`
		Partition       string                      `json:"partition"`
		Audience        self.Audience               `json:"audience"`
		Questions       []self.QuestionRecord       `json:"questions"`
		Proposals       []self.ProposalRecord       `json:"proposals"`
		Entries         []self.QuestionJournalEntry `json:"entries"`
		EmittedWakes    []string                    `json:"emittedWakes"`
		LastTriggerAt   *time.Time                  `json:"lastTriggerAt,omitempty"`
		LastWakeAt      *time.Time                  `json:"lastWakeAt,omitempty"`
		WindowStartedAt *time.Time                  `json:"windowStartedAt,omitempty"`
		WindowCostSpent self.Uint64Str              `json:"windowCostSpent"`
		WakesInWindow   self.Uint64Str              `json:"wakesInWindow"`
	}{
		Schema: s.Schema, Subject: s.Subject, Partition: s.Partition, Audience: s.Audience,
		Questions: s.Questions, Proposals: s.Proposals, Entries: s.Entries, EmittedWakes: ws,
		LastTriggerAt: s.LastTriggerAt, LastWakeAt: s.LastWakeAt, WindowStartedAt: s.WindowStartedAt,
		WindowCostSpent: s.WindowCostSpent, WakesInWindow: s.WakesInWindow,
	}
	dig, err := self.DomainDigest(self.DomainQuestionJournal, 1, body)
	if err != nil {
		t.Fatalf("reseal snapshot: %v", err)
	}
	s.SnapshotDigest = dig
	return s
}

func s6CloneSnap(s self.QuestionJournalSnapshot) self.QuestionJournalSnapshot {
	cp := s
	cp.Questions = make([]self.QuestionRecord, len(s.Questions))
	for i, q := range s.Questions {
		cp.Questions[i] = q.Clone()
	}
	cp.Proposals = make([]self.ProposalRecord, len(s.Proposals))
	for i, p := range s.Proposals {
		cp.Proposals[i] = p.Clone()
	}
	cp.Entries = make([]self.QuestionJournalEntry, len(s.Entries))
	for i, e := range s.Entries {
		cp.Entries[i] = e.Clone()
	}
	cp.EmittedWakes = slices.Clone(s.EmittedWakes)
	return cp
}

func TestS6RestartEvidenceDedupParityAndSnapshotIntegrity(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 2, 1, 16, 0, 0, 0, time.UTC)
	aud := s6Audience("task-dedup-restart")
	pk := aud.PartitionKey()
	flags := self.FeatureFlags{Reflection: true}
	pol := s6Policy()

	wsLive := &s6WakeSink{}
	engLive, err := self.NewReflectionEngine(self.ReflectionConfig{
		Flags: flags, Audience: aud, Policy: pol, WakeSink: wsLive, Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	evA := []self.Digest{self.DigestBytes([]byte("ev-A1")), self.DigestBytes([]byte("ev-A2"))}
	evARev := []self.Digest{evA[1], evA[0]}
	evB := []self.Digest{self.DigestBytes([]byte("ev-B1")), self.DigestBytes([]byte("ev-B2"))}
	evC := []self.Digest{self.DigestBytes([]byte("ev-C1"))}

	baseReq := self.QuestionRequest{
		Audience: aud, ObjectiveRef: s6Ref("obj-d", pk), AdmittedObjective: true,
		Topic: "reopen-dedup", TriggerRef: s6Ref("trig-orig", pk), TriggerKind: self.TriggerVerifiedEvidence,
		Dependencies: []self.Ref{s6Ref("dep-d", pk)}, ResolutionMethod: "inspect",
		NextReviewCondition: "next", EstimatedCost: 5, EvidenceDigests: evA,
	}
	// 1. Open with evidence A, resolve, then reopen same key with verified evidence B.
	opened, err := engLive.RecordQuestion(ctx, baseReq)
	if err != nil || !opened.Created || !opened.WakeEmitted || wsLive.calls.Load() != 1 {
		t.Fatalf("open A: res=%+v err=%v calls=%d", opened, err, wsLive.calls.Load())
	}
	if _, err := engLive.ResolveQuestion(ctx, self.ResolveRequest{
		Audience: aud, QuestionID: opened.Question.ID, ExplicitOperator: true, ResolutionNote: "resolved-1",
	}); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Minute)
	reopenB := baseReq
	reopenB.EvidenceDigests = evB
	reopened, err := engLive.RecordQuestion(ctx, reopenB)
	if err != nil || !reopened.Reopened || !reopened.WakeEmitted || wsLive.calls.Load() != 2 {
		t.Fatalf("reopen B: res=%+v err=%v calls=%d", reopened, err, wsLive.calls.Load())
	}
	// Attach one proposal to exercise QuestionRef.ScopeRef validation on restore.
	mp := self.Proposal{
		Schema: self.SchemaVersion, ID: "p-dedup-1", QuestionRef: s6Ref(opened.Question.ID, pk),
		Origin: self.OriginHypothesized, Method: "scripted",
		EvidenceRefs: []self.Ref{s6Ref("dep-d", pk)}, Hypotheses: []string{"check cache"},
		Questions: []string{}, CorrectionRequests: []string{}, ExperimentSuggestions: []string{},
	}
	if _, err := engLive.ProposeForQuestion(ctx, self.ProposeRequest{
		Audience: aud, Reading: s6Reading(aud, now), QuestionID: opened.Question.ID, ManualProposal: &mp,
	}); err != nil {
		t.Fatal(err)
	}

	// 2. Snapshot, round-trip canonical JSON, restore into fresh engine, and isolate snapshot slice mutations.
	snap, err := engLive.Snapshot(aud)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := snap.MarshalCanonical()
	if err != nil {
		t.Fatal(err)
	}
	dec, err := self.DecodeQuestionJournalSnapshot(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(dec.Questions) != 1 || len(dec.Questions[0].EvidenceSetDigests) != 2 {
		t.Fatalf("expected 2 historical evidence digests, got %+v", dec.Questions)
	}
	histDigestA := dec.Entries[0].EvidenceSetDigest
	histDigestB := dec.Entries[2].EvidenceSetDigest
	if histDigestA == "" || histDigestB == "" || histDigestA == histDigestB || dec.Questions[0].EvidenceSetDigest != histDigestB {
		t.Fatalf("unexpected entry/question digests: open=%q reopen=%q current=%q", histDigestA, histDigestB, dec.Questions[0].EvidenceSetDigest)
	}
	restoredJournal, err := self.RestoreQuestionJournal(aud, pol, dec)
	if err != nil {
		t.Fatal(err)
	}
	dec.Questions[0].EvidenceSetDigests[0] = self.DigestBytes([]byte("mutated-after-restore"))
	wsRest := &s6WakeSink{}
	engRest, err := self.NewReflectionEngine(self.ReflectionConfig{
		Flags: flags, Audience: aud, Policy: pol, Journal: restoredJournal,
		WakeSink: wsRest, Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	// Historical digest A is also honored by RevocationSet filtering even though current digest is B.
	if open, err := engRest.OpenQuestions(aud, &self.RevocationSet{Digests: []self.Digest{histDigestA}}); err != nil || len(open) != 0 {
		t.Fatalf("historical digest revocation filter: open=%+v err=%v", open, err)
	}

	// 3. After cooldown, compare live vs restored replay of A (new trigger, reversed order), B (new trigger), and fresh C.
	now = now.Add(2 * time.Minute)
	checkParity := func(label string, e *self.ReflectionEngine, ws *s6WakeSink, baseWakes int64) {
		t.Helper()
		replayA := baseReq
		replayA.TriggerRef = s6Ref("trig-replay-A", pk)
		replayA.EvidenceDigests = evARev
		ra, rerr := e.RecordQuestion(ctx, replayA)
		if rerr != nil || !ra.DuplicateCoalesced || ra.Created || ra.Reopened || ra.WakeEmitted {
			t.Fatalf("%s replay A: res=%+v err=%v", label, ra, rerr)
		}
		replayB := baseReq
		replayB.TriggerRef = s6Ref("trig-replay-B", pk)
		replayB.EvidenceDigests = evB
		rb, rerr := e.RecordQuestion(ctx, replayB)
		if rerr != nil || !rb.DuplicateCoalesced || rb.Created || rb.Reopened || rb.WakeEmitted {
			t.Fatalf("%s replay B: res=%+v err=%v", label, rb, rerr)
		}
		if qs, qerr := e.Questions(aud, nil); qerr != nil || len(qs) != 1 || ws.calls.Load() != baseWakes {
			t.Fatalf("%s replay created work: qs=%d wakes=%d wantWakes=%d err=%v", label, len(qs), ws.calls.Load(), baseWakes, qerr)
		}
		freshC := baseReq
		freshC.TriggerRef = s6Ref("trig-fresh-C", pk)
		freshC.EvidenceDigests = evC
		rc, rerr := e.RecordQuestion(ctx, freshC)
		if rerr != nil || !rc.Created || rc.DuplicateCoalesced || !rc.WakeEmitted {
			t.Fatalf("%s fresh C positive control: res=%+v err=%v", label, rc, rerr)
		}
		if qs, qerr := e.Questions(aud, nil); qerr != nil || len(qs) != 2 || ws.calls.Load() != baseWakes+1 {
			t.Fatalf("%s fresh C counts: qs=%d wakes=%d wantWakes=%d err=%v", label, len(qs), ws.calls.Load(), baseWakes+1, qerr)
		}
	}
	checkParity("live", engLive, wsLive, 2)
	checkParity("restored", engRest, wsRest, 0)

	// Resolving and replaying old A directly on q1 after restart also coalesces (cannot reopen).
	if _, err := engRest.ResolveQuestion(ctx, self.ResolveRequest{
		Audience: aud, QuestionID: opened.Question.ID, ExplicitOperator: true, ResolutionNote: "resolved-2",
	}); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Minute)
	if ro, err := engRest.RecordQuestion(ctx, baseReq); err != nil || !ro.DuplicateCoalesced || ro.Reopened || wsRest.calls.Load() != 1 {
		t.Fatalf("restored reopen with old A: res=%+v err=%v wakes=%d", ro, err, wsRest.calls.Load())
	}

	// 4. Re-sealed snapshot validation: uniqueness, entry association, QuestionRef.ScopeRef, emitted wakes.
	if _, err := self.RestoreQuestionJournal(aud, pol, s6ResealSnapshot(t, s6CloneSnap(snap))); err != nil {
		t.Fatalf("reseal baseline failed: %v", err)
	}
	dupLocal := s6CloneSnap(snap)
	dupLocal.Questions[0].EvidenceSetDigests = append(dupLocal.Questions[0].EvidenceSetDigests, histDigestA)
	if _, err := self.RestoreQuestionJournal(aud, pol, s6ResealSnapshot(t, dupLocal)); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("dup local digest got %v, want ErrConflict", err)
	}
	dropFromRecord := s6CloneSnap(snap)
	dropFromRecord.Questions[0].EvidenceSetDigests = []self.Digest{histDigestB}
	if _, err := self.RestoreQuestionJournal(aud, pol, s6ResealSnapshot(t, dropFromRecord)); !errors.Is(err, self.ErrCorrupt) {
		t.Fatalf("missing digest on record got %v, want ErrCorrupt", err)
	}
	dropFromEntry := s6CloneSnap(snap)
	dropFromEntry.Entries[0].EvidenceSetDigest = ""
	if _, err := self.RestoreQuestionJournal(aud, pol, s6ResealSnapshot(t, dropFromEntry)); !errors.Is(err, self.ErrCorrupt) {
		t.Fatalf("missing digest on entry got %v, want ErrCorrupt", err)
	}
	staleCurrent := s6CloneSnap(snap)
	staleCurrent.Questions[0].EvidenceSetDigest = histDigestA
	if _, err := self.RestoreQuestionJournal(aud, pol, s6ResealSnapshot(t, staleCurrent)); !errors.Is(err, self.ErrCorrupt) {
		t.Fatalf("stale current digest got %v, want ErrCorrupt", err)
	}
	badResolveEntry := s6CloneSnap(snap)
	badResolveEntry.Entries[1].EvidenceSetDigest = histDigestA
	if _, err := self.RestoreQuestionJournal(aud, pol, s6ResealSnapshot(t, badResolveEntry)); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("digest on resolved entry got %v, want ErrInvalid", err)
	}
	badPropScope := s6CloneSnap(snap)
	badPropScope.Proposals[0].Proposal.QuestionRef.ScopeRef = "other-partition"
	if _, err := self.RestoreQuestionJournal(aud, pol, s6ResealSnapshot(t, badPropScope)); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("bad proposal QuestionRef.ScopeRef got %v, want ErrUnavailable", err)
	}
	badWake := s6CloneSnap(snap)
	badWake.EmittedWakes = append(badWake.EmittedWakes, opened.DedupKey+"-r99")
	if _, err := self.RestoreQuestionJournal(aud, pol, s6ResealSnapshot(t, badWake)); !errors.Is(err, self.ErrCorrupt) {
		t.Fatalf("orphan emittedWake got %v, want ErrCorrupt", err)
	}
	// Cross-question duplicate digest and swapped entry association using two-question snapshot (snap2).
	snap2, err := engLive.Snapshot(aud)
	if err != nil {
		t.Fatal(err)
	}
	dupCross := s6CloneSnap(snap2)
	dupCross.Questions[1].EvidenceSetDigests = append(dupCross.Questions[1].EvidenceSetDigests, dupCross.Questions[0].EvidenceSetDigests[0])
	if _, err := self.RestoreQuestionJournal(aud, pol, s6ResealSnapshot(t, dupCross)); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("cross-question dup digest got %v, want ErrConflict", err)
	}
	swapAssoc := s6CloneSnap(snap2)
	var idxA, idxC = -1, -1
	for i, e := range swapAssoc.Entries {
		if e.EvidenceSetDigest == histDigestA {
			idxA = i
		} else if e.Kind == "question_opened" && e.QuestionID != opened.Question.ID {
			idxC = i
		}
	}
	if idxA < 0 || idxC < 0 {
		t.Fatalf("failed to locate open entries: idxA=%d idxC=%d", idxA, idxC)
	}
	swapAssoc.Entries[idxA].EvidenceSetDigest, swapAssoc.Entries[idxC].EvidenceSetDigest = swapAssoc.Entries[idxC].EvidenceSetDigest, swapAssoc.Entries[idxA].EvidenceSetDigest
	if _, err := self.RestoreQuestionJournal(aud, pol, s6ResealSnapshot(t, swapAssoc)); !errors.Is(err, self.ErrCorrupt) {
		t.Fatalf("swapped entry digest association got %v, want ErrCorrupt", err)
	}
	t.Logf("caseID=C15_restart_dedup_parity backend=memory+snapshot outcome=pass detail=live_vs_restored_A_B_coalesced=true,fresh_C_created=true,snapshot_integrity_checks=9")
}
