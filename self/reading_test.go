package self

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type rtMemStore struct {
	mu         sync.RWMutex
	heads      map[string]HeadValue
	gens       map[string]Generation
	objects    map[Digest][]byte
	revs       map[string][]RevocationRecord
	wm         map[string]string
	revListErr error
	revWMErr   error
	headErr    error
	loadGenErr error
	loadObjErr error
	onLoadHead func(call int)
	headCalls  int
	onRevWM    func(call int)
	revWMCalls int
}

func newRTMemStore() *rtMemStore {
	return &rtMemStore{
		heads:   make(map[string]HeadValue),
		gens:    make(map[string]Generation),
		objects: make(map[Digest][]byte),
		revs:    make(map[string][]RevocationRecord),
		wm:      make(map[string]string),
	}
}

func (s *rtMemStore) putPayload(t *testing.T, fp FacetPayload) FacetRef {
	t.Helper()
	raw, err := CanonicalJSON(fp)
	if err != nil {
		t.Fatalf("CanonicalJSON facet %s: %v", fp.Kind, err)
	}
	dig := DigestBytes(raw)
	s.mu.Lock()
	s.objects[dig] = raw
	s.mu.Unlock()
	return FacetRef{
		Kind:              fp.Kind,
		Schema:            fp.Schema,
		LogicalDigest:     fp.LogicalDigest,
		ObjectRef:         Ref{ID: "facet-" + string(fp.Kind) + "-" + dig.Hex()[:8], Revision: "r1", Digest: dig, ScopeRef: fp.Partition},
		InputDependencies: slices.Clone(fp.InputDependencies),
	}
}

func (s *rtMemStore) putRawObject(raw []byte) Digest {
	dig := DigestBytes(raw)
	s.mu.Lock()
	s.objects[dig] = slices.Clone(raw)
	s.mu.Unlock()
	return dig
}

func (s *rtMemStore) putGen(t *testing.T, gen Generation, setHead bool) {
	t.Helper()
	if err := gen.Validate(); err != nil {
		t.Fatalf("putGen.Validate(%s): %v", gen.GenerationID, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gens[gen.Partition+"/"+gen.GenerationID] = gen.Clone()
	if _, ok := s.wm[gen.Partition]; !ok {
		s.wm[gen.Partition] = gen.Cut.RevocationWatermark
	}
	if setHead {
		s.heads[gen.Partition] = HeadValue{
			Schema:               SchemaVersion,
			Subject:              gen.Subject,
			Partition:            gen.Partition,
			GenerationID:         gen.GenerationID,
			Sequence:             gen.Sequence,
			LogicalDigest:        gen.LogicalDigest,
			OwnerEpoch:           1,
			PublicationOperation: gen.PublicationOperation,
			ParentID:             gen.ParentID,
		}
	}
}

func (s *rtMemStore) LoadHeadGeneration(_ context.Context, subj Subject, pk string) (HeadValue, Generation, bool, error) {
	s.mu.Lock()
	s.headCalls++
	call := s.headCalls
	hook := s.onLoadHead
	s.mu.Unlock()
	if hook != nil {
		hook(call)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.headErr != nil {
		return HeadValue{}, Generation{}, false, s.headErr
	}
	h, ok := s.heads[pk]
	if !ok || !h.Subject.Equal(subj) {
		return HeadValue{}, Generation{}, false, nil
	}
	g, ok := s.gens[pk+"/"+h.GenerationID]
	if !ok {
		return HeadValue{}, Generation{}, false, ErrNotFound
	}
	return h, g.Clone(), true, nil
}

func (s *rtMemStore) LoadGeneration(_ context.Context, subj Subject, pk, genID string) (Generation, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.loadGenErr != nil {
		return Generation{}, s.loadGenErr
	}
	g, ok := s.gens[pk+"/"+genID]
	if !ok || !g.Subject.Equal(subj) {
		return Generation{}, ErrNotFound
	}
	return g.Clone(), nil
}

func (s *rtMemStore) LoadObject(_ context.Context, _ Subject, _ string, dig Digest) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.loadObjErr != nil {
		return nil, s.loadObjErr
	}
	raw, ok := s.objects[dig]
	if !ok {
		return nil, ErrNotFound
	}
	return slices.Clone(raw), nil
}

func (s *rtMemStore) PutRevocation(_ context.Context, rec RevocationRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.revs[rec.Subject.Key()] = append(s.revs[rec.Subject.Key()], rec.Clone())
	nextWM := fmt.Sprintf("wm-%d", len(s.revs[rec.Subject.Key()])+1)
	if rec.Partition != "" {
		s.wm[rec.Partition] = nextWM
	} else {
		for pk := range s.wm {
			s.wm[pk] = nextWM
		}
	}
	return nil
}

func (s *rtMemStore) ListRevocations(_ context.Context, subj Subject, pk string) ([]RevocationRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.revListErr != nil {
		return nil, s.revListErr
	}
	var out []RevocationRecord
	for _, r := range s.revs[subj.Key()] {
		if r.Partition == "" || r.Partition == pk {
			out = append(out, r.Clone())
		}
	}
	return out, nil
}

func (s *rtMemStore) RevocationWatermark(_ context.Context, _ Subject, pk string) (string, error) {
	s.mu.Lock()
	s.revWMCalls++
	call := s.revWMCalls
	hook := s.onRevWM
	s.mu.Unlock()
	if hook != nil {
		hook(call)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.revWMErr != nil {
		return "", s.revWMErr
	}
	return s.wm[pk], nil
}

type rtInvSource struct {
	mu     sync.Mutex
	nextID int
	epochs map[string]*atomic.Uint64
	subs   map[int]struct {
		pk string
		fn func()
	}
	active atomic.Int64
}

func newRTInvSource() *rtInvSource {
	return &rtInvSource{
		epochs: make(map[string]*atomic.Uint64),
		subs: make(map[int]struct {
			pk string
			fn func()
		}),
	}
}

func (src *rtInvSource) Subscribe(aud Audience, onInvalidate func()) (func() uint64, func()) {
	pk := aud.PartitionKey()
	src.mu.Lock()
	src.nextID++
	id := src.nextID
	ep := src.epochs[pk]
	if ep == nil {
		ep = &atomic.Uint64{}
		src.epochs[pk] = ep
	}
	src.subs[id] = struct {
		pk string
		fn func()
	}{pk: pk, fn: onInvalidate}
	src.active.Add(1)
	src.mu.Unlock()
	var once sync.Once
	return ep.Load, func() {
		once.Do(func() {
			src.mu.Lock()
			delete(src.subs, id)
			src.mu.Unlock()
			src.active.Add(-1)
		})
	}
}

func (src *rtInvSource) trigger(aud Audience) {
	pk := aud.PartitionKey()
	src.mu.Lock()
	ep := src.epochs[pk]
	if ep == nil {
		ep = &atomic.Uint64{}
		src.epochs[pk] = ep
	}
	ep.Add(1)
	var fns []func()
	for _, sub := range src.subs {
		if sub.pk == pk && sub.fn != nil {
			fns = append(fns, sub.fn)
		}
	}
	src.mu.Unlock()
	for _, fn := range fns {
		fn()
	}
}

type rtAuth struct {
	mu      sync.Mutex
	deny    bool
	denyPol string
	calls   int
}

func (a *rtAuth) AuthorizeRead(_ context.Context, _ Audience, _ ReadingProfile, policyRev string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls++
	if a.deny || (a.denyPol != "" && policyRev == a.denyPol) {
		return errors.New("denied")
	}
	return nil
}

func rtAudience(task string) Audience {
	return Audience{
		Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
		Conversation: "alpha", Purpose: "review", Task: task,
	}
}

func rtNow() time.Time { return time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC) }

func rtGuard(mu *sync.RWMutex) func(context.Context, Audience, func() error) error {
	return func(_ context.Context, _ Audience, fn func() error) error {
		mu.RLock()
		defer mu.RUnlock()
		return fn()
	}
}

func rtStaticGuard() func(context.Context, Audience, func() error) error {
	var mu sync.RWMutex
	return rtGuard(&mu)
}

func rtLimits() Limits {
	l := DefaultLimits()
	l.MaxBytes = MaxReadingBytes
	l.MaxItems = 256
	l.PassTimeout = 2 * time.Second
	l.StaleRetries = 2
	return l
}

func rtRef(id, rev, pk string) Ref {
	return Ref{ID: id, Revision: rev, Digest: DigestBytes([]byte(id + "@" + rev)), ScopeRef: pk}
}

func rtPayloadFromVal(t *testing.T, kind FacetKind, subj Subject, pk string, val any, deps []string) FacetPayload {
	t.Helper()
	raw, err := CanonicalJSON(val)
	if err != nil {
		t.Fatalf("CanonicalJSON %s: %v", kind, err)
	}
	return FacetPayload{
		Schema:            SchemaVersion,
		Kind:              kind,
		Subject:           subj,
		Partition:         pk,
		LogicalDigest:     DigestBytes(append([]byte(string(kind)+":"), raw...)),
		CanonicalJSON:     raw,
		InputDependencies: deps,
	}
}

type rtSeedOpts struct {
	genID      string
	seq        Uint64Str
	parentID   string
	memPin     string
	policyRev  string
	discRev    string
	wm         string
	cfg        ConfigRef
	facets     map[FacetKind]FacetPayload
	sourcePins []SourcePin
	coverage   []SourceCoverage
	conflicts  []Conflict
	setHead    bool
}

func rtSeedGen(t *testing.T, store *rtMemStore, aud Audience, opts rtSeedOpts) Generation {
	t.Helper()
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	if opts.genID == "" {
		opts.genID = "g-1"
	}
	if opts.seq == 0 {
		opts.seq = 1
	}
	if opts.memPin == "" {
		opts.memPin = "pin-1"
	}
	if opts.policyRev == "" {
		opts.policyRev = "policy-1"
	}
	if opts.discRev == "" {
		opts.discRev = "disc-1"
	}
	if opts.wm == "" {
		opts.wm = "wm-1"
	}
	if opts.cfg.ID == "" {
		opts.cfg = ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	}
	if opts.sourcePins == nil {
		opts.sourcePins = []SourcePin{{
			SourceID: "builds", Placement: "seat-a", Lineage: "lin-1",
			Role: "primary", Schema: "v1", Boundary: "b1", Revision: "r1",
			Digest: DigestBytes([]byte("src-builds")), Required: true, Coverage: CoverageComplete,
		}}
	}
	if opts.coverage == nil {
		opts.coverage = []SourceCoverage{{SourceID: "builds", Facet: FacetKnowledge, Status: CoverageComplete}}
	}
	if opts.conflicts == nil {
		opts.conflicts = []Conflict{}
	}
	var refs [FacetCount]FacetRef
	for i, k := range AllFacetKinds() {
		fp, ok := opts.facets[k]
		if !ok {
			fp = FacetPayload{
				Schema:        SchemaVersion,
				Kind:          k,
				Subject:       subj,
				Partition:     pk,
				LogicalDigest: DigestBytes([]byte("empty-" + string(k) + "-" + opts.genID)),
				CanonicalJSON: json.RawMessage(`{}`),
			}
		}
		refs[i] = store.putPayload(t, fp)
	}
	idxDig := store.putRawObject([]byte(`{"entries":[]}`))
	gen := Generation{
		Schema:        SchemaVersion,
		Subject:       subj,
		Partition:     pk,
		Sequence:      opts.seq,
		GenerationID:  opts.genID,
		ParentID:      opts.parentID,
		LogicalDigest: DigestBytes([]byte(fmt.Sprintf("gen-%s-%s-%d", opts.genID, pk, opts.seq))),
		Cut: Cut{
			Subject:                subj,
			Partition:              pk,
			ApprovedManifestDigest: DigestBytes([]byte("manifest-1")),
			MemoryPin:              opts.memPin,
			PolicyRevision:         opts.policyRev,
			DisclosureRevision:     opts.discRev,
			ConfigRef:              opts.cfg,
			AsOf:                   rtNow(),
			SourcePins:             opts.sourcePins,
			RevocationWatermark:    opts.wm,
		},
		Facets:               refs,
		Coverage:             opts.coverage,
		Conflicts:            opts.conflicts,
		SourceIndexRef:       Ref{ID: "idx-" + opts.genID, Revision: "r1", Digest: idxDig, ScopeRef: pk},
		EvaluatorVersion:     "eval-1",
		PublicationOperation: "op-" + opts.genID,
	}
	store.putGen(t, gen, opts.setHead)
	return gen
}

func rtHostState(aud Audience, cfg ConfigRef, policyRev, discRev, wm, hsRev string) HostState {
	subj := aud.SubjectID()
	return HostState{
		Schema:  SchemaVersion,
		Subject: subj,
		Incarnation: Incarnation{
			Schema: SchemaVersion, Subject: subj, InstanceID: "i-41",
			Role: IncarnationRolePrimary, ConfigRef: cfg, StartedAt: rtNow(),
		},
		ConfigRef:           cfg,
		PolicyRevision:      policyRev,
		DisclosureRevision:  discRev,
		RevocationWatermark: wm,
		HostStateRevision:   hsRev,
		ActiveStudies:       []StudySummary{},
		ExternalSources:     []ExternalOpSummary{},
		ObservedAt:          rtNow(),
	}
}

func rtLedger(aud Audience, cp, hsRev string) LiveLedgerSnapshot {
	return LiveLedgerSnapshot{
		Schema:            SchemaVersion,
		Audience:          aud,
		Checkpoint:        cp,
		OpenDuties:        []DutyRef{},
		Holds:             []string{},
		Vetoes:            []string{},
		Operations:        []OperationRef{},
		HostStateRevision: hsRev,
		CapturedAt:        rtNow(),
	}
}

func rtBinding(aud Audience, prof ReadingProfile, genID, memPin, policyRev, discRev, wm, cp, hsRev string, cfg ConfigRef) ReadingBinding {
	return ReadingBinding{
		Audience:            aud,
		Profile:             prof,
		GenerationID:        genID,
		MemoryPin:           memPin,
		PolicyRevision:      policyRev,
		DisclosureRevision:  discRev,
		RevocationWatermark: wm,
		LedgerCheckpoint:    cp,
		CurrentConfigRef:    cfg,
		HostStateRevision:   hsRev,
		ValidUntil:          rtNow().Add(time.Hour),
		Limits:              rtLimits(),
	}
}

func rtMakeClaim(aud Audience, id, rev string, origin ProvenanceOrigin, finding ClaimFinding, curr ClaimCurrency, val string, sup *Ref) Claim {
	return Claim{
		Schema:     SchemaVersion,
		ID:         id,
		Revision:   rev,
		Subject:    aud.SubjectID(),
		Predicate:  "release.state",
		TypedValue: json.RawMessage(val),
		ScopeRef:   aud.PartitionKey(),
		Origin:     origin,
		Finding:    finding,
		Currency:   curr,
		ValidFrom:  rtNow().Add(-time.Minute),
		Supporting: []Ref{},
		Contrary:   []Ref{},
		DependsOn:  []Ref{},
		Supersedes: sup,
		Coverage:   CoverageComplete,
	}
}

func assertNotVisible(t *testing.T, label string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected NewNotVisibleError, got nil", label)
	}
	var se *SuiError
	if !errors.As(err, &se) {
		t.Fatalf("%s: expected *SuiError, got %T: %v", label, err, err)
	}
	want := NewNotVisibleError()
	if se.Code != want.Code || se.Message != want.Message {
		t.Fatalf("%s: got (%q, %q), want (%q, %q)", label, se.Code, se.Message, want.Code, want.Message)
	}
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("%s: expected errors.Is(ErrUnavailable), got %v", label, err)
	}
}

func hasItemKey(items []ReadingItem, key string) bool {
	return slices.ContainsFunc(items, func(it ReadingItem) bool { return it.Key == key })
}

func hasItemKind(items []ReadingItem, kind string) bool {
	return slices.ContainsFunc(items, func(it ReadingItem) bool { return it.Kind == kind })
}

func TestSelfReaderAllProfilesAndDevelopmentCoverage(t *testing.T) {
	ctx := t.Context()
	cfg := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	aud := rtAudience("task-1")
	subj, pk := aud.SubjectID(), aud.PartitionKey()

	store := newRTMemStore()
	c17 := rtMakeClaim(aud, "build-17", "r1", OriginObserved, FindingSupported, CurrencySuperseded, `{"build":17}`, nil)
	sup := rtRef("build-17", "r1", pk)
	c18 := rtMakeClaim(aud, "build-18", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"build":18}`, &sup)
	said := rtMakeClaim(aud, "said-1", "r1", OriginReported, FindingUnknown, CurrencyCurrent, `{"note":"hi"}`, nil)
	know := KnowledgeFacet{
		Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
		ConfigRef: cfg, AsOf: rtNow(), Claims: []Claim{c17, c18, said},
		Edges: []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
	}
	intent := IntentionFacet{
		Schema: SchemaVersion, Subject: subj, Partition: pk, ConfigRef: cfg,
		UnlinkedCount: 0, Coverage: []SourceCoverage{}, ObservedAt: rtNow(),
		Objectives: []IntentionEntry{{
			Objective: Objective{
				Schema: SchemaVersion, ID: "obj-task1", Kind: ObjectiveAssigned,
				Reason: "ship", PrioritySource: "owner", OwnerRefs: []Ref{rtRef("owner-1", "r1", pk)},
				PlanLinks: []string{}, TaskLinks: []string{"task-1"}, ScopeRef: pk,
			},
			Origin: OriginObserved, Owed: true, DutyStatus: "open", Links: []SourceNativeLink{},
		}},
	}
	rel := RelationshipFacet{
		Schema: SchemaVersion, Subject: subj, Partition: pk, Audience: aud,
		Coverage: CoverageComplete, Conflicts: []Conflict{}, InputDependencies: []string{"builds"},
		Entries: []RelationshipEntry{{
			Schema: SchemaVersion, ID: "rel-1", Counterparty: "peer-1", AttributedRole: "reviewer",
			ScopeRef: pk, Preferences: []Preference{}, InteractionRefs: []Ref{rtRef("ix-1", "r1", pk)},
			DisclosureLabels: []string{"pub"}, Uncertainty: "low",
		}},
		EffectivePreferences: []Preference{{
			ID: "pref-1", Kind: PreferenceExplicit, Key: "tone", Value: "terse",
			Source: rtRef("src-p1", "r1", pk), ScopeRef: pk, DeclaredAt: rtNow(),
		}},
	}
	rtSeedGen(t, store, aud, rtSeedOpts{
		setHead: true,
		facets: map[FacetKind]FacetPayload{
			FacetKnowledge:     rtPayloadFromVal(t, FacetKnowledge, subj, pk, know, []string{"builds"}),
			FacetIntentions:    rtPayloadFromVal(t, FacetIntentions, subj, pk, intent, []string{"builds"}),
			FacetRelationships: rtPayloadFromVal(t, FacetRelationships, subj, pk, rel, []string{"builds"}),
			FacetDevelopment:   rtPayloadFromVal(t, FacetDevelopment, subj, pk, map[string]any{"trial": "unwired"}, nil),
		},
	})

	host := rtHostState(aud, cfg, "policy-1", "disc-1", "wm-1", "hs-1")
	ledger := rtLedger(aud, "L9", "hs-1")

	for _, devEnabled := range []bool{false, true} {
		reader, err := NewSelfReader(ReaderConfig{
			Flags:          FeatureFlags{DevelopmentReader: devEnabled},
			Generations:    store,
			Revocations:    store,
			AdmissionGuard: rtStaticGuard(),
			LedgerIsolated: true,
			Clock:          rtNow,
			LiveHostState:  func(context.Context, Audience) (HostState, error) { return host, nil },
		})
		if err != nil {
			t.Fatalf("NewSelfReader: %v", err)
		}
		for _, prof := range AllReadingProfiles() {
			b := rtBinding(aud, prof, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg)
			r, err := reader.Read(ctx, b, ledger, rtLimits())
			if err != nil {
				t.Fatalf("Read(dev=%v, prof=%s): %v", devEnabled, prof, err)
			}
			raw, _ := CanonicalJSON(r)
			if r.ByteSize != len(raw) {
				t.Fatalf("prof=%s byteSize=%d len=%d", prof, r.ByteSize, len(raw))
			}
			if !hasItemKey(r.Required, "identity:subject") {
				t.Fatalf("prof=%s missing mandatory identity:subject", prof)
			}
			wantReason := "development reader disabled"
			if devEnabled {
				wantReason = "development facet unwired"
			}
			foundDev := slices.ContainsFunc(r.Unavailable, func(c SourceCoverage) bool {
				return c.Facet == FacetDevelopment && c.Status == CoverageUnavailable && c.Reason == wantReason
			})
			if !foundDev {
				t.Fatalf("dev=%v prof=%s missing typed unavailable development coverage (%q): %+v", devEnabled, prof, wantReason, r.Unavailable)
			}
		}
		_ = reader.Close()
	}

	// Taskless audience: task profile rejected; non-task profile never expands task-linked objectives.
	tl := rtAudience("")
	tlPK := tl.PartitionKey()
	tlIntent := IntentionFacet{
		Schema: SchemaVersion, Subject: subj, Partition: tlPK, ConfigRef: cfg,
		UnlinkedCount: 0, Coverage: []SourceCoverage{}, ObservedAt: rtNow(),
		Objectives: []IntentionEntry{{
			Objective: Objective{
				Schema: SchemaVersion, ID: "obj-scoped-leak", Kind: ObjectiveAssigned,
				Reason: "only task-1", PrioritySource: "owner", OwnerRefs: []Ref{},
				PlanLinks: []string{}, TaskLinks: []string{"task-1"}, ScopeRef: tlPK,
			},
			Origin: OriginObserved, Owed: true, DutyStatus: "open", Links: []SourceNativeLink{},
		}},
	}
	rtSeedGen(t, store, tl, rtSeedOpts{
		genID: "g-tl", setHead: true,
		facets: map[FacetKind]FacetPayload{
			FacetIntentions: rtPayloadFromVal(t, FacetIntentions, subj, tlPK, tlIntent, nil),
		},
	})
	reader, _ := NewSelfReader(ReaderConfig{Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow})
	defer func() { _ = reader.Close() }()
	tlHost := rtHostState(tl, cfg, "policy-1", "disc-1", "wm-1", "hs-1")
	tlLedger := rtLedger(tl, "L9", "hs-1")
	if _, err := reader.ReadPrepared(ctx, ReadRequest{
		Binding:   rtBinding(tl, ReadingProfileTask, "g-tl", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg),
		HostState: &tlHost, Ledger: &tlLedger, LedgerIsolated: true, Limits: rtLimits(),
	}); err == nil {
		t.Fatal("expected task profile with empty task to be rejected")
	}
	prep, err := reader.ReadPrepared(ctx, ReadRequest{
		Binding:   rtBinding(tl, ReadingProfileWake, "g-tl", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg),
		HostState: &tlHost, Ledger: &tlLedger, LedgerIsolated: true, Limits: rtLimits(),
	})
	if err != nil {
		t.Fatalf("taskless wake read: %v", err)
	}
	if hasItemKey(prep.Reading.Required, "intent:obj:obj-scoped-leak") || hasItemKey(prep.Reading.Optional, "intent:obj:obj-scoped-leak") {
		t.Fatal("taskless wake expanded task-linked objective")
	}
}

func TestSelfReaderC10AudienceIsolationAndUniformErrors(t *testing.T) {
	ctx := t.Context()
	cfg := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	base := rtAudience("task-1")
	subj, pk := base.SubjectID(), base.PartitionKey()

	variants := []Audience{
		{Tenant: "other-t", Subject: base.Subject, Principal: base.Principal, Conversation: base.Conversation, Purpose: base.Purpose, Task: base.Task},
		{Tenant: base.Tenant, Subject: "ada-02", Principal: base.Principal, Conversation: base.Conversation, Purpose: base.Purpose, Task: base.Task},
		{Tenant: base.Tenant, Subject: base.Subject, Principal: "operator-02", Conversation: base.Conversation, Purpose: base.Purpose, Task: base.Task},
		{Tenant: base.Tenant, Subject: base.Subject, Principal: base.Principal, Conversation: "beta", Purpose: base.Purpose, Task: base.Task},
		{Tenant: base.Tenant, Subject: base.Subject, Principal: base.Principal, Conversation: base.Conversation, Purpose: "audit", Task: base.Task},
		{Tenant: base.Tenant, Subject: base.Subject, Principal: base.Principal, Conversation: base.Conversation, Purpose: base.Purpose, Task: "task-2"},
		{Tenant: base.Tenant, Subject: base.Subject, Principal: base.Principal, Conversation: base.Conversation, Purpose: base.Purpose, Task: ""},
	}

	buildAndRead := func(withHidden bool) []byte {
		store := newRTMemStore()
		claims := []Claim{rtMakeClaim(base, "c-pub", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"ok":true}`, nil)}
		objs := []IntentionEntry{{
			Objective: Objective{
				Schema: SchemaVersion, ID: "o-pub", Kind: ObjectiveStanding, Reason: "pub",
				PrioritySource: "owner", OwnerRefs: []Ref{rtRef("own-pub", "r1", pk)},
				PlanLinks: []string{}, TaskLinks: []string{"task-1"}, ScopeRef: pk,
			},
			Origin: OriginObserved, DutyStatus: "open", Links: []SourceNativeLink{},
		}}
		entries := []RelationshipEntry{{
			Schema: SchemaVersion, ID: "rel-pub", Counterparty: "peer-1", AttributedRole: "reviewer",
			ScopeRef: pk, Preferences: []Preference{{
				ID: "p-pub", Kind: PreferenceExplicit, Key: "tone", Value: "clear",
				Source: rtRef("s-pub", "r1", pk), ScopeRef: pk, DeclaredAt: rtNow(),
			}},
			InteractionRefs: []Ref{rtRef("ix-pub", "r1", pk)}, DisclosureLabels: []string{"ok"}, Uncertainty: "low",
		}}
		if withHidden {
			// Inject records into every one of the 7 distinct audience partitions.
			for i, v := range variants {
				vk := v.PartitionKey()
				vkKnow := KnowledgeFacet{
					Schema: SchemaVersion, Subject: v.SubjectID(), Partition: vk, PolicyRevision: "policy-1",
					ConfigRef: cfg, AsOf: rtNow(),
					Claims: []Claim{rtMakeClaim(v, fmt.Sprintf("secret-%d", i), "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"secret":"yes"}`, nil)},
					Edges:  []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
				}
				rtSeedGen(t, store, v, rtSeedOpts{
					genID: fmt.Sprintf("g-v%d", i), setHead: true,
					facets: map[FacetKind]FacetPayload{FacetKnowledge: rtPayloadFromVal(t, FacetKnowledge, v.SubjectID(), vk, vkKnow, nil)},
				})
			}
			// Inject foreign-scope & revoked/denied embedded items directly inside base's facets (must be stripped before ranking/packing).
			otherPK := variants[3].PartitionKey()
			objs[0].Objective.OwnerRefs = append(objs[0].Objective.OwnerRefs, rtRef("own-foreign", "r1", otherPK))
			objs = append(objs, IntentionEntry{
				Objective: Objective{
					Schema: SchemaVersion, ID: "o-task2", Kind: ObjectiveAssigned, Reason: "hidden",
					PrioritySource: "owner", OwnerRefs: []Ref{}, PlanLinks: []string{}, TaskLinks: []string{"task-2"}, ScopeRef: pk,
				},
				Origin: OriginObserved, Owed: true, DutyStatus: "open", Links: []SourceNativeLink{},
			})
			entries[0].InteractionRefs = append(entries[0].InteractionRefs, rtRef("ix-foreign", "r1", otherPK), rtRef("ix-denied", "r1", pk))
			entries[0].Preferences = append(entries[0].Preferences, Preference{
				ID: "p-denied-src", Kind: PreferenceExplicit, Key: "secret", Value: "no",
				Source: rtRef("src-denied", "r1", pk), ScopeRef: pk, DeclaredAt: rtNow(),
			})
		}
		know := KnowledgeFacet{
			Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
			ConfigRef: cfg, AsOf: rtNow(), Claims: claims,
			Edges: []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
		}
		intent := IntentionFacet{
			Schema: SchemaVersion, Subject: subj, Partition: pk, ConfigRef: cfg,
			UnlinkedCount: 0, Coverage: []SourceCoverage{}, ObservedAt: rtNow(), Objectives: objs,
		}
		rel := RelationshipFacet{
			Schema: SchemaVersion, Subject: subj, Partition: pk, Audience: base,
			Coverage: CoverageComplete, Conflicts: []Conflict{}, InputDependencies: []string{"builds"},
			Entries: entries, EffectivePreferences: []Preference{},
		}
		rtSeedGen(t, store, base, rtSeedOpts{
			setHead: true,
			facets: map[FacetKind]FacetPayload{
				FacetKnowledge:     rtPayloadFromVal(t, FacetKnowledge, subj, pk, know, []string{"builds"}),
				FacetIntentions:    rtPayloadFromVal(t, FacetIntentions, subj, pk, intent, nil),
				FacetRelationships: rtPayloadFromVal(t, FacetRelationships, subj, pk, rel, nil),
			},
		})
		host := rtHostState(base, cfg, "policy-1", "disc-1", "wm-1", "hs-1")
		if withHidden {
			host.HistoricDisclosure = &HistoricDisclosureValidation{
				ValidatedForDisclosureRevision: "disc-1", ValidatedForRevocationWatermark: "wm-1",
				DeniedRefs: []string{"ix-denied", "src-denied"},
			}
		}
		ledger := rtLedger(base, "L9", "hs-1")
		reader, _ := NewSelfReader(ReaderConfig{Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow})
		defer func() { _ = reader.Close() }()
		prep, err := reader.ReadPrepared(ctx, ReadRequest{
			Binding:   rtBinding(base, ReadingProfileWake, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg),
			HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits(),
		})
		if err != nil {
			t.Fatalf("buildAndRead(withHidden=%v): %v", withHidden, err)
		}
		return prep.Canonical
	}

	withoutHidden := buildAndRead(false)
	withHidden := buildAndRead(true)
	if !bytes.Equal(withoutHidden, withHidden) {
		t.Fatalf("hidden/foreign records changed permitted output!\nwithout=%s\nwith=%s", withoutHidden, withHidden)
	}
	if bytes.Contains(withHidden, []byte("secret-")) || bytes.Contains(withHidden, []byte("ix-foreign")) || bytes.Contains(withHidden, []byte("src-denied")) {
		t.Fatalf("hidden identifier leaked into output: %s", withHidden)
	}

	// Uniform NewNotVisibleError across auth denial, nonexistent, revoked (incl. SourceID+RecordID & label), unisolated ledger, missing head.
	store := newRTMemStore()
	cPub := rtMakeClaim(base, "c-pub", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"ok":true}`, nil)
	cRev := rtMakeClaim(base, "c-rev", "r1", OriginReported, FindingUnknown, CurrencyCurrent, `{"secret":1}`, nil)
	supRev := rtRef("c-rev", "r1", pk)
	cAfter := rtMakeClaim(base, "c-after", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"ok":2}`, &supRev)
	know := KnowledgeFacet{
		Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
		ConfigRef: cfg, AsOf: rtNow(), Claims: []Claim{cPub, cRev, cAfter},
		Edges: []ClaimEdge{}, Coverage: []SourceCoverage{},
		Conflicts: []Conflict{{ID: "cf-rev", Kind: "ev", SourceID: "rev-src", Refs: []Ref{rtRef("c-rev", "r1", pk)}, Reason: "secret"}},
	}
	rel := RelationshipFacet{
		Schema: SchemaVersion, Subject: subj, Partition: pk, Audience: base,
		Coverage: CoverageComplete, Conflicts: []Conflict{}, InputDependencies: []string{"builds"},
		Entries: []RelationshipEntry{{
			Schema: SchemaVersion, ID: "rel-lbl", Counterparty: "peer-x", AttributedRole: "x",
			ScopeRef: pk, Preferences: []Preference{}, InteractionRefs: []Ref{},
			DisclosureLabels: []string{"lbl-secret"}, Uncertainty: "low",
		}},
		EffectivePreferences: []Preference{{
			ID: "p-rev", Kind: PreferenceExplicit, Key: "k", Value: "v",
			Source: rtRef("c-rev", "r1", pk), ScopeRef: pk, DeclaredAt: rtNow(),
		}},
	}
	rtSeedGen(t, store, base, rtSeedOpts{
		setHead: true, wm: "wm-4",
		facets: map[FacetKind]FacetPayload{
			FacetKnowledge:     rtPayloadFromVal(t, FacetKnowledge, subj, pk, know, []string{"builds"}),
			FacetRelationships: rtPayloadFromVal(t, FacetRelationships, subj, pk, rel, nil),
		},
	})
	_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "r1", Subject: subj, Partition: pk, SourceID: "statements", RecordID: "c-rev", Revision: 1, RevokedAt: rtNow()})
	_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "r2", Subject: subj, Partition: pk, LabelRef: "lbl-secret", Revision: 2, RevokedAt: rtNow()})
	_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "r3", Subject: subj, Partition: pk, SourceID: "rev-src", Revision: 3, RevokedAt: rtNow()})

	auth := &rtAuth{}
	inv := newRTInvSource()
	reader, _ := NewSelfReader(ReaderConfig{
		Generations: store, Revocations: store, Authorizer: auth,
		AdmissionGuard: rtStaticGuard(),
		Invalidation:   inv, EnableCache: true, LedgerIsolated: true, Clock: rtNow,
	})
	defer func() { _ = reader.Close() }()
	host := rtHostState(base, cfg, "policy-1", "disc-1", "wm-4", "hs-1")
	ledger := rtLedger(base, "L9", "hs-1")
	invBind := rtBinding(base, ReadingProfileInvestigation, "g-1", "pin-1", "policy-1", "disc-1", "wm-4", "L9", "hs-1", cfg)

	// Revoked supersedes ID, label-revoked relationship, revoked conflict, revoked preference source are all absent from normal read.
	prep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: rtBinding(base, ReadingProfileWake, "g-1", "pin-1", "policy-1", "disc-1", "wm-4", "L9", "hs-1", cfg), HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
	if err != nil {
		t.Fatalf("wake read with partial revocations: %v", err)
	}
	for _, forbidden := range []string{"c-rev", "rel-lbl", "cf-rev", "p-rev"} {
		if bytes.Contains(prep.Canonical, []byte(forbidden)) {
			t.Fatalf("revoked artifact %q leaked in output: %s", forbidden, prep.Canonical)
		}
	}

	// Nonexistent vs revoked ClaimID vs unisolated ledger vs missing head vs auth denial: ALL identical NewNotVisibleError.
	p1, e1 := reader.ReadPrepared(ctx, ReadRequest{Binding: invBind, ClaimID: "does-not-exist", HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
	p2, e2 := reader.ReadPrepared(ctx, ReadRequest{Binding: invBind, ClaimID: "c-rev", HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
	p3, e3 := reader.ReadPrepared(ctx, ReadRequest{Binding: invBind, ClaimID: "c-pub", HostState: &host, Ledger: &ledger, LedgerIsolated: false, Limits: rtLimits()})
	auth.deny = true
	p4, e4 := reader.ReadPrepared(ctx, ReadRequest{Binding: invBind, ClaimID: "c-pub", HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
	auth.deny = false
	otherAud := variants[3]
	store.mu.Lock()
	store.wm[otherAud.PartitionKey()] = "wm-1"
	store.mu.Unlock()
	otherLedger := rtLedger(otherAud, "L9", "hs-1")
	otherHost := host.Clone()
	otherHost.RevocationWatermark = "wm-1"
	p5, e5 := reader.ReadPrepared(ctx, ReadRequest{
		Binding: rtBinding(otherAud, ReadingProfileInvestigation, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg),
		ClaimID: "c-pub", HostState: &otherHost, Ledger: &otherLedger, LedgerIsolated: true, Limits: rtLimits(),
	})
	for i, tc := range []struct {
		p PreparedReading
		e error
	}{{p1, e1}, {p2, e2}, {p3, e3}, {p4, e4}, {p5, e5}} {
		assertNotVisible(t, fmt.Sprintf("case-%d", i), tc.e)
		if len(tc.p.Canonical) != 0 || tc.p.Reading.ByteSize != 0 {
			t.Fatalf("case-%d leaked body bytes: %+v", i, tc.p)
		}
	}

	// Derived summary & cache isolation across audiences.
	epBase, _ := reader.CurrentEpoch(base)
	epOther, _ := reader.CurrentEpoch(otherAud)
	if !reader.PutDerivedSummary(base, "k1", epBase, []byte("secret-summary")) {
		t.Fatal("PutDerivedSummary base failed")
	}
	if _, ok := reader.GetDerivedSummary(otherAud, "k1", epOther); ok {
		t.Fatal("derived summary leaked across audiences")
	}
}

func TestSelfReaderC11ConcurrentRevocationAllStages(t *testing.T) {
	ctx := t.Context()
	cfg := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	aud := rtAudience("task-1")
	subj, pk := aud.SubjectID(), aud.PartitionKey()

	for _, stage := range []ReadStage{StageCacheHit, StageLoad, StageReduce, StagePublish, StageAdmit} {
		t.Run(string(stage), func(t *testing.T) {
			store := newRTMemStore()
			know := KnowledgeFacet{
				Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
				ConfigRef: cfg, AsOf: rtNow(),
				Claims: []Claim{rtMakeClaim(aud, "c-1", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"x":1}`, nil)},
				Edges:  []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
			}
			rtSeedGen(t, store, aud, rtSeedOpts{
				setHead: true,
				facets:  map[FacetKind]FacetPayload{FacetKnowledge: rtPayloadFromVal(t, FacetKnowledge, subj, pk, know, []string{"builds"})},
			})
			inv := newRTInvSource()
			var (
				hookMu  sync.Mutex
				armed   bool
				entered = make(chan struct{})
				release = make(chan struct{})
				once    sync.Once
			)
			reader, _ := NewSelfReader(ReaderConfig{
				Generations: store, Revocations: store, Invalidation: inv,
				AdmissionGuard: rtStaticGuard(),
				EnableCache:    true, LedgerIsolated: true, Clock: rtNow,
				OnStage: func(_ context.Context, st ReadStage) error {
					hookMu.Lock()
					on := armed && st == stage
					hookMu.Unlock()
					if on {
						once.Do(func() {
							close(entered)
							<-release
						})
					}
					return nil
				},
			})
			defer func() { _ = reader.Close() }()
			host := rtHostState(aud, cfg, "policy-1", "disc-1", "wm-1", "hs-1")
			ledger := rtLedger(aud, "L9", "hs-1")
			req := ReadRequest{
				Binding:   rtBinding(aud, ReadingProfileInvestigation, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg),
				ClaimID:   "c-1",
				HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits(),
			}
			if stage == StageCacheHit {
				if _, err := reader.ReadPrepared(ctx, req); err != nil {
					t.Fatalf("warm cache: %v", err)
				}
			}
			hookMu.Lock()
			armed = true
			hookMu.Unlock()

			type res struct {
				prep PreparedReading
				err  error
			}
			ch := make(chan res, 1)
			go func() {
				p, e := reader.ReadPrepared(ctx, req)
				ch <- res{p, e}
			}()

			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for stage %s", stage)
			}
			_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "rev-now", Subject: subj, Partition: pk, SourceID: "builds", Revision: 1, RevokedAt: rtNow()})
			inv.trigger(aud)
			close(release)

			out := <-ch
			assertNotVisible(t, "stage="+string(stage), out.err)
			if len(out.prep.Canonical) != 0 {
				t.Fatalf("stage %s emitted stale bytes", stage)
			}
			rc, sc, _ := reader.cacheStats()
			if rc != 0 || sc != 0 {
				t.Fatalf("stage %s left stale cache entries: readings=%d summaries=%d", stage, rc, sc)
			}
		})
	}
}

func TestSelfReaderC11CacheInvalidationUncertainAndAdmitOutput(t *testing.T) {
	ctx := t.Context()
	cfg := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	aud := rtAudience("task-1")
	store := newRTMemStore()
	rtSeedGen(t, store, aud, rtSeedOpts{setHead: true})
	host := rtHostState(aud, cfg, "policy-1", "disc-1", "wm-1", "hs-1")
	ledger := rtLedger(aud, "L9", "hs-1")
	bind := rtBinding(aud, ReadingProfileWake, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg)

	// Uncached fallback when Invalidation == nil even with EnableCache: true.
	uncached, _ := NewSelfReader(ReaderConfig{Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), EnableCache: true, LedgerIsolated: true, Clock: rtNow})
	defer func() { _ = uncached.Close() }()
	p1, err := uncached.ReadPrepared(ctx, ReadRequest{Binding: bind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
	if err != nil || p1.FromCache {
		t.Fatalf("uncached read 1: err=%v fromCache=%v", err, p1.FromCache)
	}
	p2, err := uncached.ReadPrepared(ctx, ReadRequest{Binding: bind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
	if err != nil || p2.FromCache {
		t.Fatalf("uncached read 2 unexpectedly served from cache: err=%v", err)
	}
	if uncached.PutDerivedSummary(aud, "s1", p1.Epoch, []byte("x")) {
		t.Fatal("PutDerivedSummary succeeded without InvalidationSource")
	}

	// Cached path clears both readings and derived summaries synchronously on invalidation.
	inv := newRTInvSource()
	auth := &rtAuth{}
	var uncertainFlag atomic.Bool
	curNow := rtNow()
	var nowMu sync.Mutex
	iso := true
	reader, _ := NewSelfReader(ReaderConfig{
		Generations: store, Revocations: store, Authorizer: auth,
		AdmissionGuard: rtStaticGuard(),
		Invalidation:   inv, EnableCache: true, LedgerIsolated: true,
		Clock:               func() time.Time { nowMu.Lock(); defer nowMu.Unlock(); return curNow },
		RevocationUncertain: func(context.Context, Audience) (bool, error) { return uncertainFlag.Load(), nil },
	})
	defer func() { _ = reader.Close() }()

	prep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
	if err != nil || prep.FromCache {
		t.Fatalf("first cached read: err=%v fromCache=%v", err, prep.FromCache)
	}
	if !reader.PutDerivedSummary(aud, "s1", prep.Epoch, []byte("derived")) {
		t.Fatal("PutDerivedSummary failed")
	}
	hit, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
	if err != nil || !hit.FromCache {
		t.Fatalf("expected cache hit: err=%v fromCache=%v", err, hit.FromCache)
	}
	// Mutating ledger vetoes, HistoricDisclosure.DeniedRefs, or ApplicabilityContext without bumping binding must miss cache.
	ledgerVeto := ledger.Clone()
	ledgerVeto.Vetoes = []string{"veto-new"}
	pVeto, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, HostState: &host, Ledger: &ledgerVeto, LedgerIsolated: true, Limits: rtLimits()})
	if err != nil || pVeto.FromCache || !bytes.Contains(pVeto.Canonical, []byte("veto-new")) {
		t.Fatalf("veto change must bypass cache: err=%v fromCache=%v", err, pVeto.FromCache)
	}
	hostDeny := host.Clone()
	hostDeny.HistoricDisclosure = &HistoricDisclosureValidation{ValidatedForDisclosureRevision: "disc-1", ValidatedForRevocationWatermark: "wm-1", DeniedRefs: []string{"x"}}
	pDeny, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, HostState: &hostDeny, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
	if err != nil || pDeny.FromCache {
		t.Fatalf("HistoricDisclosure change must bypass cache: err=%v fromCache=%v", err, pDeny.FromCache)
	}
	appCtx := ApplicabilityContext{ModelProfile: "cfg-override", MethodIrrelevance: map[string][]string{}}
	pCtx, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits(), ApplicabilityContext: &appCtx})
	if err != nil || pCtx.FromCache {
		t.Fatalf("ApplicabilityContext change must bypass cache: err=%v fromCache=%v", err, pCtx.FromCache)
	}
	// Mutating returned summary slice does not mutate cached copy.
	gotSum, ok := reader.GetDerivedSummary(aud, "s1", prep.Epoch)
	if !ok || string(gotSum) != "derived" {
		t.Fatalf("GetDerivedSummary: ok=%v val=%q", ok, gotSum)
	}
	gotSum[0] = 'X'
	gotSum2, _ := reader.GetDerivedSummary(aud, "s1", prep.Epoch)
	if string(gotSum2) != "derived" {
		t.Fatal("derived summary cache was mutated via returned slice")
	}

	// AdmitOutput negative matrix.
	goodAR := AdmitRequest{ExpectedEpoch: prep.Epoch, HostState: &host, Ledger: &ledger, LedgerIsolated: &iso}
	if err := reader.AdmitOutput(ctx, prep.Reading, goodAR, nil); err != nil {
		t.Fatalf("AdmitOutput fresh: %v", err)
	}
	// Zero epoch.
	if err := reader.AdmitOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: ReadEpoch{}, HostState: &host, Ledger: &ledger, LedgerIsolated: &iso}, nil); !errors.Is(err, ErrRevoked) {
		t.Fatalf("zero epoch: got %v, want ErrRevoked", err)
	}
	// Mutated byteSize.
	mut := prep.Reading.Clone()
	mut.ByteSize++
	if err := reader.AdmitOutput(ctx, mut, goodAR, nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("mutated reading: got %v, want ErrInvalid", err)
	}
	// Uncertain revocation.
	uncertainFlag.Store(true)
	if err := reader.AdmitOutput(ctx, prep.Reading, goodAR, nil); !errors.Is(err, ErrOutcomeUncertain) {
		t.Fatalf("uncertain revocation: got %v, want ErrOutcomeUncertain", err)
	}
	uncertainFlag.Store(false)
	// Revocation store error fails closed.
	store.mu.Lock()
	store.revWMErr = errors.New("wm io error")
	store.mu.Unlock()
	if err := reader.AdmitOutput(ctx, prep.Reading, goodAR, nil); !errors.Is(err, ErrOutcomeUncertain) {
		t.Fatalf("revWM error: got %v, want ErrOutcomeUncertain", err)
	}
	store.mu.Lock()
	store.revWMErr = nil
	store.mu.Unlock()
	// Expired ValidUntil.
	nowMu.Lock()
	curNow = rtNow().Add(2 * time.Hour)
	nowMu.Unlock()
	if err := reader.AdmitOutput(ctx, prep.Reading, goodAR, nil); !errors.Is(err, ErrConflict) {
		t.Fatalf("expired reading: got %v, want ErrConflict(pin_changed)", err)
	}
	nowMu.Lock()
	curNow = rtNow()
	nowMu.Unlock()
	// Revoked authorizer blocks AdmitOutput.
	auth.mu.Lock()
	auth.deny = true
	auth.mu.Unlock()
	assertNotVisible(t, "revoked auth admit", reader.AdmitOutput(ctx, prep.Reading, goodAR, nil))
	auth.mu.Lock()
	auth.deny = false
	auth.mu.Unlock()

	// Re-warm and verify synchronous invalidation clears BOTH reading cache and derived summaries.
	prep, err = reader.ReadPrepared(ctx, ReadRequest{Binding: bind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
	if err != nil {
		t.Fatalf("rewarm: %v", err)
	}
	reader.PutDerivedSummary(aud, "s1", prep.Epoch, []byte("derived"))
	inv.trigger(aud)
	if rc, sc, _ := reader.cacheStats(); rc != 0 || sc != 0 {
		t.Fatalf("after invalidation: readings=%d summaries=%d, want 0/0", rc, sc)
	}
	if err := reader.AdmitOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch, HostState: &host, Ledger: &ledger, LedgerIsolated: &iso}, nil); !errors.Is(err, ErrRevoked) {
		t.Fatalf("stale epoch after trigger: got %v, want ErrRevoked", err)
	}

	// Head generation advance fails AdmitOutput when AllowHistorical=false.
	prep, _ = reader.ReadPrepared(ctx, ReadRequest{Binding: bind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
	rtSeedGen(t, store, aud, rtSeedOpts{genID: "g-2", seq: 2, parentID: "g-1", setHead: true})
	if err := reader.AdmitOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch, HostState: &host, Ledger: &ledger, LedgerIsolated: &iso}, nil); !errors.Is(err, ErrConflict) {
		t.Fatalf("advanced head admit: got %v, want ErrConflict", err)
	}
	if err := reader.AdmitOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch, HostState: &host, Ledger: &ledger, LedgerIsolated: &iso, AllowHistorical: true}, nil); err != nil {
		t.Fatalf("historical admit should succeed when watermark/epoch match: %v", err)
	}
}

func TestSelfReaderC11StreamOutputPackingAndRevocation(t *testing.T) {
	ctx := t.Context()
	cfg := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	aud := rtAudience("task-1")
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	store := newRTMemStore()
	var claims []Claim
	for i := range 5 {
		claims = append(claims, rtMakeClaim(aud, fmt.Sprintf("opt-%d", i), "r1", OriginObserved, FindingSupported, CurrencyCurrent, fmt.Sprintf(`{"pad":%q}`, strings.Repeat("a", 80)), nil))
	}
	know := KnowledgeFacet{
		Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
		ConfigRef: cfg, AsOf: rtNow(), Claims: claims,
		Edges: []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
	}
	rtSeedGen(t, store, aud, rtSeedOpts{
		setHead: true,
		facets:  map[FacetKind]FacetPayload{FacetKnowledge: rtPayloadFromVal(t, FacetKnowledge, subj, pk, know, []string{"builds"})},
	})
	inv := newRTInvSource()
	reader, _ := NewSelfReader(ReaderConfig{Generations: store, Revocations: store, Invalidation: inv, AdmissionGuard: rtStaticGuard(), EnableCache: true, LedgerIsolated: true, Clock: rtNow})
	defer func() { _ = reader.Close() }()
	host := rtHostState(aud, cfg, "policy-1", "disc-1", "wm-1", "hs-1")
	ledger := rtLedger(aud, "L9", "hs-1")
	iso := true
	prep, err := reader.ReadPrepared(ctx, ReadRequest{
		Binding:   rtBinding(aud, ReadingProfileWake, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg),
		HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits(),
	})
	if err != nil {
		t.Fatalf("ReadPrepared: %v", err)
	}
	if len(prep.Reading.Optional) != 5 {
		t.Fatalf("expected 5 optional items, got %d", len(prep.Reading.Optional))
	}
	ar := AdmitRequest{ExpectedEpoch: prep.Epoch, HostState: &host, Ledger: &ledger, LedgerIsolated: &iso}

	// Chunk 0 size - 1 rejects with ErrBudgetExceeded and emits zero chunks.
	ch0Raw, _ := CanonicalJSON(ReadingChunk{
		Index: 0, Final: false, Binding: &prep.Reading.Binding,
		Required: prep.Reading.Required, Unavailable: prep.Reading.Unavailable,
		TruncatedOptional: prep.Reading.TruncatedOptional,
	})
	emitted := 0
	if err := reader.StreamOutput(ctx, prep.Reading, ar, len(ch0Raw)-1, func(ReadingChunk) error {
		emitted++
		return nil
	}); !errors.Is(err, ErrBudgetExceeded) || emitted != 0 {
		t.Fatalf("undersized chunk 0: err=%v emitted=%d", err, emitted)
	}

	// Pack optional items across multiple chunks — verify ZERO optional items dropped (regression for i-- fix)
	// and callback mutation on chunk 0 cannot taint subsequent chunks.
	var gotKeys []string
	chunkCount := 0
	if err := reader.StreamOutput(ctx, prep.Reading, ar, len(ch0Raw), func(ch ReadingChunk) error {
		raw, _ := CanonicalJSON(ch)
		if len(raw) > len(ch0Raw) {
			t.Errorf("chunk %d bytes %d > max %d", ch.Index, len(raw), len(ch0Raw))
		}
		if ch.Index == 0 {
			if len(ch.Required) != len(prep.Reading.Required) {
				t.Errorf("chunk 0 dropped mandatory items: %d vs %d", len(ch.Required), len(prep.Reading.Required))
			}
			ch.Required[0].Key = "mutated-by-caller"
			ch.Binding.GenerationID = "mutated"
		}
		for _, it := range ch.Optional {
			gotKeys = append(gotKeys, it.Key)
		}
		chunkCount++
		return nil
	}); err != nil {
		t.Fatalf("StreamOutput: %v", err)
	}
	if chunkCount < 3 || len(gotKeys) != 5 {
		t.Fatalf("expected >=3 chunks and all 5 optional items, got chunks=%d keys=%v", chunkCount, gotKeys)
	}

	// Single optional item larger than maxChunkBytes fails cleanly before emitting.
	big := prep.Reading.Clone()
	big.Optional = []ReadingItem{big.Optional[0]}
	big.Optional[0].Payload = json.RawMessage(fmt.Sprintf(`{"big":%q}`, strings.Repeat("z", len(ch0Raw)+200)))
	if err := reader.StreamOutput(ctx, big, ar, len(ch0Raw)+50, nil); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("oversized single optional chunk: got %v, want ErrBudgetExceeded", err)
	}

	// Revocation between chunk 0 and chunk 1 blocks chunk 1.
	seen := 0
	err = reader.StreamOutput(ctx, prep.Reading, ar, len(ch0Raw), func(ch ReadingChunk) error {
		seen++
		if ch.Index == 0 {
			// Mutate store watermark & trigger invalidation from another goroutine? Cannot re-enter reader.mu inside emit,
			// so bump durable watermark in store (checked outside reader.mu on chunk 1!).
			_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "rev-mid-stream", Subject: subj, Partition: pk, SourceID: "builds", Revision: 1, RevokedAt: rtNow()})
		}
		return nil
	})
	if !errors.Is(err, ErrRevoked) || seen != 1 {
		t.Fatalf("mid-stream revocation: err=%v seen=%d (want ErrRevoked, 1)", err, seen)
	}
}

func TestSelfReaderC12ExactByteBudgetTokensRefsAndReceipts(t *testing.T) {
	ctx := t.Context()
	cfg := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	aud := rtAudience("task-1")
	subj, pk := aud.SubjectID(), aud.PartitionKey()

	makeStore := func(optPad int, reverse bool) *rtMemStore {
		store := newRTMemStore()
		sup := rtRef("b-1", "r1", pk)
		claims := []Claim{
			rtMakeClaim(aud, "b-1", "r1", OriginObserved, FindingSupported, CurrencySuperseded, `{"b":1}`, nil),
			rtMakeClaim(aud, "b-2", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"b":2}`, &sup),
		}
		if optPad > 0 {
			cHuge := rtMakeClaim(aud, "opt-huge", "r1", OriginReported, FindingUnknown, CurrencyCurrent, fmt.Sprintf(`{"pad":%q}`, strings.Repeat("x", optPad)), nil)
			cHuge.Supporting = []Ref{rtRef("e1", "r1", pk), rtRef("e2", "r1", pk), rtRef("e3", "r1", pk)}
			claims = append(claims, cHuge)
		}
		if reverse {
			slices.Reverse(claims)
		}
		know := KnowledgeFacet{
			Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
			ConfigRef: cfg, AsOf: rtNow(), Claims: claims,
			Edges: []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
		}
		rtSeedGen(t, store, aud, rtSeedOpts{
			setHead: true,
			facets:  map[FacetKind]FacetPayload{FacetKnowledge: rtPayloadFromVal(t, FacetKnowledge, subj, pk, know, []string{"builds"})},
		})
		return store
	}

	host := rtHostState(aud, cfg, "policy-1", "disc-1", "wm-1", "hs-1")
	ledger := rtLedger(aud, "L9", "hs-1")
	ledger.Vetoes = []string{"v-b", "v-a"}
	ledger.OpenDuties = []DutyRef{
		{ID: "d-2", Task: "task-1", Owner: "op", Status: "open", ScopeRef: pk},
		{ID: "d-1", Task: "task-1", Owner: "op", Status: "open", ScopeRef: pk},
	}

	// Shuffle determinism: reversed claims/duties/vetoes -> byte-identical output.
	rA, _ := NewSelfReader(ReaderConfig{Generations: makeStore(0, false), Revocations: makeStore(0, false), AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow})
	pA, err := rA.ReadPrepared(ctx, ReadRequest{
		Binding:   rtBinding(aud, ReadingProfileIdentity, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg),
		HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits(),
	})
	if err != nil {
		t.Fatalf("read A: %v", err)
	}
	ledgerRev := ledger.Clone()
	slices.Reverse(ledgerRev.Vetoes)
	slices.Reverse(ledgerRev.OpenDuties)
	rB, _ := NewSelfReader(ReaderConfig{Generations: makeStore(0, true), Revocations: makeStore(0, true), AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow})
	pB, err := rB.ReadPrepared(ctx, ReadRequest{
		Binding:   rtBinding(aud, ReadingProfileIdentity, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg),
		HostState: &host, Ledger: &ledgerRev, LedgerIsolated: true, Limits: rtLimits(),
	})
	if err != nil || !bytes.Equal(pA.Canonical, pB.Canonical) {
		t.Fatalf("shuffled inputs diverged: err=%v", err)
	}

	// Exact byte boundary + 1-byte mandatory overflow.
	// Identity profile on empty-optional store has optional=ledger_checkpoint only; use Limits exact to pA.Reading.ByteSize.
	exact := rtLimits()
	exact.MaxBytes = pA.Reading.ByteSize
	bExact := rtBinding(aud, ReadingProfileIdentity, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg)
	bExact.Limits = exact
	// Measure with exact digits so binding.limits.maxBytes digit count is stabilized.
	pExact, err := rA.ReadPrepared(ctx, ReadRequest{Binding: bExact, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: exact})
	if err != nil {
		t.Fatalf("exact boundary read failed (maxBytes=%d): %v", exact.MaxBytes, err)
	}
	if pExact.Reading.ByteSize > exact.MaxBytes {
		t.Fatalf("byteSize %d > maxBytes %d", pExact.Reading.ByteSize, exact.MaxBytes)
	}
	// Shrink to mandatory-only (strip optional via MaxItems = len(Required)), then minus 1 byte -> ErrBudgetExceeded.
	reqOnlyLim := rtLimits()
	reqOnlyLim.MaxItems = len(pA.Reading.Required)
	reqOnlyBind := bExact
	reqOnlyBind.Limits = reqOnlyLim
	pReqOnly, err := rA.ReadPrepared(ctx, ReadRequest{Binding: reqOnlyBind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: reqOnlyLim})
	if err != nil {
		t.Fatalf("reqOnly read: %v", err)
	}
	// Stabilize with exactMaxBytes == pReqOnly.Reading.ByteSize, then test exact - 1.
	reqOnlyLim.MaxBytes = pReqOnly.Reading.ByteSize
	reqOnlyBind.Limits = reqOnlyLim
	if pFit, err := rA.ReadPrepared(ctx, ReadRequest{Binding: reqOnlyBind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: reqOnlyLim}); err != nil {
		t.Fatalf("reqOnly exact fit (maxBytes=%d): %v", reqOnlyLim.MaxBytes, err)
	} else {
		overLim := reqOnlyLim
		overLim.MaxBytes = pFit.Reading.ByteSize - 1
		overBind := reqOnlyBind
		overBind.Limits = overLim
		if pOver, err := rA.ReadPrepared(ctx, ReadRequest{Binding: overBind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: overLim}); !errors.Is(err, ErrBudgetExceeded) || pOver.Reading.ByteSize != 0 {
			t.Fatalf("1-byte overflow: err=%v reading=%+v", err, pOver.Reading)
		}
	}

	// Huge optional item dropped deterministically with TruncatedOptional=true.
	hugeStore := makeStore(4000, false)
	rHuge, _ := NewSelfReader(ReaderConfig{Generations: hugeStore, Revocations: hugeStore, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow})
	dropLim := rtLimits()
	dropLim.MaxBytes = 3500
	dropBind := rtBinding(aud, ReadingProfileWake, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg)
	dropBind.Limits = dropLim
	pDrop, err := rHuge.ReadPrepared(ctx, ReadRequest{Binding: dropBind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: dropLim})
	if err != nil || !pDrop.Reading.TruncatedOptional || pDrop.Reading.ByteSize > 3500 {
		t.Fatalf("huge optional drop: err=%v trunc=%v bytes=%d", err, pDrop.Reading.TruncatedOptional, pDrop.Reading.ByteSize)
	}

	// MaxTokens ceiling drops optional item while fitting mandatory reading.
	tokLim := rtLimits()
	tokLim.MaxTokens = (pDrop.Reading.ByteSize+3)/4 + 20
	tokBind := dropBind
	tokBind.Limits = tokLim
	pTok, err := rHuge.ReadPrepared(ctx, ReadRequest{Binding: tokBind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: tokLim})
	if err != nil || !pTok.Reading.TruncatedOptional {
		t.Fatalf("token ceiling drop: err=%v trunc=%v", err, pTok.Reading.TruncatedOptional)
	}

	// MaxReferences ceiling drops optional item carrying 3 supporting refs.
	refLim := rtLimits()
	refLim.MaxReferences = 1
	refBind := dropBind
	refBind.Limits = refLim
	pRef, err := rHuge.ReadPrepared(ctx, ReadRequest{Binding: refBind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: refLim})
	if err != nil || !pRef.Reading.TruncatedOptional {
		t.Fatalf("reference ceiling drop: err=%v trunc=%v", err, pRef.Reading.TruncatedOptional)
	}

	// MaxSourceBytes rejects oversized facet load.
	srcLim := rtLimits()
	srcLim.MaxSourceBytes = 100
	srcBind := dropBind
	srcBind.Limits = srcLim
	if _, err := rHuge.ReadPrepared(ctx, ReadRequest{Binding: srcBind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: srcLim}); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("maxSourceBytes: got %v, want ErrBudgetExceeded", err)
	}

	// Distinct delivery vs review receipts; same ref -> DiagConflict; out-of-scope -> NewNotVisibleError.
	lSame := rtLedger(aud, "L9", "hs-1")
	lSame.Delivery = &ReceiptRef{Ref: "rcpt-1", Kind: "delivery", For: "b-2", Task: "task-1", Purpose: "review"}
	lSame.Review = &ReceiptRef{Ref: "rcpt-1", Kind: "review", For: "b-2", Task: "task-1", Purpose: "review"}
	if _, err := rA.ReadPrepared(ctx, ReadRequest{
		Binding:   rtBinding(aud, ReadingProfileWake, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg),
		HostState: &host, Ledger: &lSame, LedgerIsolated: true, Limits: rtLimits(),
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("same delivery/review ref: got %v, want ErrConflict", err)
	}
	lForeign := lSame.Clone()
	lForeign.Delivery.Task = "" // blank task against scoped task-1 must collapse to unavailable!
	_, ferr := rA.ReadPrepared(ctx, ReadRequest{
		Binding:   rtBinding(aud, ReadingProfileWake, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg),
		HostState: &host, Ledger: &lForeign, LedgerIsolated: true, Limits: rtLimits(),
	})
	assertNotVisible(t, "blank task foreign receipt", ferr)
}

func TestSelfReaderC13DriftAndRefreshBinding(t *testing.T) {
	ctx := t.Context()
	cfgA := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	cfgB := ConfigRef{ID: "cfg-b", Revision: "r2", Digest: DigestBytes([]byte("cfg-b"))}
	aud := rtAudience("task-1")
	store := newRTMemStore()
	rtSeedGen(t, store, aud, rtSeedOpts{setHead: true})

	var mu sync.RWMutex
	host := rtHostState(aud, cfgA, "policy-1", "disc-1", "wm-1", "hs-1")
	ledger := rtLedger(aud, "L9", "hs-1")
	inv := newRTInvSource()
	auth := &rtAuth{denyPol: "policy-denied"}
	reader, _ := NewSelfReader(ReaderConfig{
		Generations: store, Revocations: store, Authorizer: auth,
		AdmissionGuard: rtGuard(&mu),
		Invalidation:   inv, EnableCache: true, LedgerIsolated: true, Clock: rtNow,
		LiveHostState: func(context.Context, Audience) (HostState, error) {
			return host.Clone(), nil
		},
		LiveLedger: func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) {
			return ledger.Clone(), true, nil
		},
	})
	defer func() { _ = reader.Close() }()

	b9 := rtBinding(aud, ReadingProfileWake, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfgA)
	p9, err := reader.ReadPrepared(ctx, ReadRequest{Binding: b9, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
	if err != nil {
		t.Fatalf("read L9: %v", err)
	}

	// Advance L9 -> L10 and cfg-a -> cfg-b; AdmitOutput & stale Read reject; RefreshBinding rebuilds.
	mu.Lock()
	ledger.Checkpoint = "L10"
	ledger.HostStateRevision = "hs-2"
	host.HostStateRevision = "hs-2"
	host.ConfigRef = cfgB
	mu.Unlock()

	if err := reader.AdmitOutput(ctx, p9.Reading, AdmitRequest{ExpectedEpoch: p9.Epoch}, nil); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale L9 admit after L10: got %v, want ErrConflict(pin_changed)", err)
	}
	staleLedger := rtLedger(aud, "L9", "hs-1")
	if _, err := reader.Read(ctx, b9, staleLedger, rtLimits()); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale L9 Read after L10: got %v, want ErrConflict", err)
	}

	p10, err := reader.ReadPrepared(ctx, ReadRequest{
		Binding: b9, Ledger: &staleLedger, LedgerIsolated: true, Limits: rtLimits(),
		RefreshBinding: func(context.Context) (ReadingBinding, error) {
			return rtBinding(aud, ReadingProfileWake, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L10", "hs-2", cfgB), nil
		},
	})
	if err != nil || p10.Reading.Binding.LedgerCheckpoint != "L10" || p10.Reading.Binding.CurrentConfigRef.ID != "cfg-b" {
		t.Fatalf("RefreshBinding L10 failed: err=%v binding=%+v", err, p10.Reading.Binding)
	}

	// RefreshBinding attempting to widen audience, change profile, or switch to denied policy fails with NewNotVisibleError.
	badRefreshes := []struct {
		name string
		fn   func() ReadingBinding
	}{
		{"widen_audience", func() ReadingBinding {
			b := p10.Reading.Binding
			b.Audience = rtAudience("task-2")
			return b
		}},
		{"change_profile", func() ReadingBinding {
			b := p10.Reading.Binding
			b.Profile = ReadingProfileInvestigation
			return b
		}},
		{"denied_policy", func() ReadingBinding {
			b := p10.Reading.Binding
			b.PolicyRevision = "policy-denied"
			return b
		}},
	}
	for _, tc := range badRefreshes {
		_, err := reader.ReadPrepared(ctx, ReadRequest{
			Binding: b9, Limits: rtLimits(),
			RefreshBinding: func(context.Context) (ReadingBinding, error) { return tc.fn(), nil },
		})
		assertNotVisible(t, tc.name, err)
	}
}

func TestSelfReaderHistoricDisclosureAndCorruption(t *testing.T) {
	ctx := t.Context()
	cfg := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	aud := rtAudience("task-1")
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	store := newRTMemStore()
	know := KnowledgeFacet{
		Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
		ConfigRef: cfg, AsOf: rtNow(),
		Claims: []Claim{
			rtMakeClaim(aud, "c-keep", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"k":1}`, nil),
			rtMakeClaim(aud, "c-drop", "r1", OriginReported, FindingUnknown, CurrencyCurrent, `{"k":2}`, nil),
		},
		Edges: []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
	}
	gen := rtSeedGen(t, store, aud, rtSeedOpts{
		genID: "g-old", discRev: "disc-1", setHead: true,
		facets: map[FacetKind]FacetPayload{FacetKnowledge: rtPayloadFromVal(t, FacetKnowledge, subj, pk, know, []string{"builds"})},
	})
	reader, _ := NewSelfReader(ReaderConfig{Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow})
	defer func() { _ = reader.Close() }()
	ledger := rtLedger(aud, "L9", "hs-1")
	host := rtHostState(aud, cfg, "policy-1", "disc-2", "wm-1", "hs-1")
	bind := rtBinding(aud, ReadingProfileInvestigation, "g-cur", "pin-1", "policy-1", "disc-2", "wm-1", "L9", "hs-1", cfg)

	// Missing HistoricDisclosureValidation -> rejected.
	if _, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, FromGenerationID: "g-old", HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()}); !errors.Is(err, ErrConflict) {
		t.Fatalf("missing historic validation: got %v, want ErrConflict", err)
	}
	// DropAllHistoricRefs -> rejected.
	host.HistoricDisclosure = &HistoricDisclosureValidation{ValidatedForDisclosureRevision: "disc-2", ValidatedForRevocationWatermark: "wm-1", DropAllHistoricRefs: true, DeniedRefs: []string{}}
	if _, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, FromGenerationID: "g-old", HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()}); !errors.Is(err, ErrConflict) {
		t.Fatalf("DropAllHistoricRefs: got %v, want ErrConflict", err)
	}
	// Valid historic validation with DeniedRefs filters c-drop while admitting c-keep.
	host.HistoricDisclosure = &HistoricDisclosureValidation{ValidatedForDisclosureRevision: "disc-2", ValidatedForRevocationWatermark: "wm-1", DeniedRefs: []string{"c-drop"}}
	prep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, FromGenerationID: "g-old", HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
	if err != nil || bytes.Contains(prep.Canonical, []byte("c-drop")) || !bytes.Contains(prep.Canonical, []byte("c-keep")) {
		t.Fatalf("historic validation filtered read: err=%v body=%s", err, prep.Canonical)
	}

	// Corrupt facet digest -> DiagCorrupt.
	kRef, _ := gen.Facet(FacetKnowledge)
	store.mu.Lock()
	origBytes := slices.Clone(store.objects[kRef.ObjectRef.Digest])
	store.objects[kRef.ObjectRef.Digest] = []byte(`{"tampered":true}`)
	store.mu.Unlock()
	if _, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, FromGenerationID: "g-old", HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("corrupt facet digest: got %v, want ErrCorrupt", err)
	}
	store.mu.Lock()
	store.objects[kRef.ObjectRef.Digest] = origBytes
	// Head-vs-generation logical digest mismatch -> DiagCorrupt.
	h := store.heads[pk]
	h.LogicalDigest = DigestBytes([]byte("wrong-digest"))
	store.heads[pk] = h
	store.mu.Unlock()
	host.DisclosureRevision = "disc-1"
	host.HistoricDisclosure = nil
	curBind := rtBinding(aud, ReadingProfileWake, "g-old", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg)
	if _, err := reader.ReadPrepared(ctx, ReadRequest{Binding: curBind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("head/gen digest mismatch: got %v, want ErrCorrupt", err)
	}
}

func TestSelfReaderCloseDetachAndSubjectInvalidation(t *testing.T) {
	ctx := t.Context()
	inv := newRTInvSource()
	store := newRTMemStore()
	reader, _ := NewSelfReader(ReaderConfig{Generations: store, Invalidation: inv, AdmissionGuard: rtStaticGuard(), EnableCache: true, Clock: rtNow})
	a1, a2 := rtAudience("t1"), rtAudience("t2")
	ep1, err := reader.CurrentEpoch(a1)
	if err != nil {
		t.Fatalf("CurrentEpoch a1: %v", err)
	}
	ep2, _ := reader.CurrentEpoch(a2)
	reader.PutDerivedSummary(a1, "k", ep1, []byte("1"))
	reader.PutDerivedSummary(a2, "k", ep2, []byte("2"))
	if inv.active.Load() != 2 {
		t.Fatalf("active subs = %d, want 2", inv.active.Load())
	}
	reader.InvalidateSubject(a1.SubjectID())
	if _, ok := reader.GetDerivedSummary(a1, "k", ep1); ok {
		t.Fatal("InvalidateSubject failed to clear a1")
	}
	if _, ok := reader.GetDerivedSummary(a2, "k", ep2); ok {
		t.Fatal("InvalidateSubject failed to clear a2")
	}
	reader.Detach(a1)
	if inv.active.Load() != 1 {
		t.Fatalf("active subs after Detach = %d, want 1", inv.active.Load())
	}
	reader.InvalidateAll()
	if err := reader.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if inv.active.Load() != 0 {
		t.Fatalf("active subs after Close = %d, want 0", inv.active.Load())
	}
	if _, err := reader.CurrentEpoch(a2); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("CurrentEpoch after Close: got %v, want ErrUnavailable", err)
	}
	if _, err := reader.ReadPrepared(ctx, ReadRequest{Binding: rtBinding(a2, ReadingProfileWake, "g-1", "p", "pol", "d", "w", "L1", "h", ConfigRef{ID: "c", Revision: "r", Digest: DigestBytes([]byte("c"))}), Limits: rtLimits()}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("ReadPrepared after Close: got %v, want ErrUnavailable", err)
	}
}

func TestSelfReaderC11C13AdmissionBarrierInsideLoadHeadGeneration(t *testing.T) {
	ctx := t.Context()
	cfg := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	aud := rtAudience("task-1")
	subj, pk := aud.SubjectID(), aud.PartitionKey()

	type mutKind struct {
		name    string
		mutate  func(store *rtMemStore, mu *sync.RWMutex, host *HostState, ledger *LiveLedgerSnapshot, uncertain *atomic.Bool, auth *rtAuth)
		wantErr error
		wantNV  bool
	}
	cases := []mutKind{
		{
			name: "ledger_L9_to_L10",
			mutate: func(_ *rtMemStore, mu *sync.RWMutex, _ *HostState, ledger *LiveLedgerSnapshot, _ *atomic.Bool, _ *rtAuth) {
				mu.Lock()
				ledger.Checkpoint = "L10"
				mu.Unlock()
			},
			wantErr: ErrConflict,
		},
		{
			name: "revocation_uncertain_true",
			mutate: func(_ *rtMemStore, _ *sync.RWMutex, _ *HostState, _ *LiveLedgerSnapshot, uncertain *atomic.Bool, _ *rtAuth) {
				uncertain.Store(true)
			},
			wantErr: ErrOutcomeUncertain,
		},
		{
			name: "durable_revocation_watermark",
			mutate: func(store *rtMemStore, mu *sync.RWMutex, _ *HostState, _ *LiveLedgerSnapshot, _ *atomic.Bool, _ *rtAuth) {
				mu.Lock()
				_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "rev-head", Subject: subj, Partition: pk, SourceID: "builds", Revision: 1, RevokedAt: rtNow()})
				mu.Unlock()
			},
			wantErr: ErrRevoked,
		},
		{
			name: "authorizer_revoked",
			mutate: func(_ *rtMemStore, mu *sync.RWMutex, _ *HostState, _ *LiveLedgerSnapshot, _ *atomic.Bool, auth *rtAuth) {
				mu.Lock()
				auth.deny = true
				mu.Unlock()
			},
			wantNV: true,
		},
	}

	setup := func(t *testing.T) (*rtMemStore, *sync.RWMutex, *HostState, *LiveLedgerSnapshot, *atomic.Bool, *rtAuth, *SelfReader, PreparedReading, int) {
		t.Helper()
		store := newRTMemStore()
		claims := []Claim{
			rtMakeClaim(aud, "opt-1", "r1", OriginObserved, FindingSupported, CurrencyCurrent, fmt.Sprintf(`{"pad":%q}`, strings.Repeat("a", 80)), nil),
			rtMakeClaim(aud, "opt-2", "r1", OriginObserved, FindingSupported, CurrencyCurrent, fmt.Sprintf(`{"pad":%q}`, strings.Repeat("b", 80)), nil),
		}
		know := KnowledgeFacet{
			Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
			ConfigRef: cfg, AsOf: rtNow(), Claims: claims,
			Edges: []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
		}
		rtSeedGen(t, store, aud, rtSeedOpts{
			setHead: true,
			facets:  map[FacetKind]FacetPayload{FacetKnowledge: rtPayloadFromVal(t, FacetKnowledge, subj, pk, know, []string{"builds"})},
		})
		var mu sync.RWMutex
		var headVer uint64 = 1
		host := rtHostState(aud, cfg, "policy-1", "disc-1", "wm-1", "hs-1")
		ledger := rtLedger(aud, "L9", "hs-1")
		var uncertain atomic.Bool
		auth := &rtAuth{}
		// Deliberately NO InvalidationSource; Mode B (AdmissionGuard + head-only AdmissionVersion).
		// Note headVer stays unchanged during the 4 live-input mutations below, proving guarded
		// post-head-I/O live checks catch all 4 independently of AdmissionVersion.
		reader, err := NewSelfReader(ReaderConfig{
			Generations:         store,
			Revocations:         store,
			Authorizer:          auth,
			LedgerIsolated:      true,
			Clock:               rtNow,
			AdmissionGuard:      rtGuard(&mu),
			AdmissionVersion:    func(context.Context, Audience) (uint64, error) { return headVer, nil },
			LiveHostState:       func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
			LiveLedger:          func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ledger.Clone(), true, nil },
			RevocationUncertain: func(context.Context, Audience) (bool, error) { return uncertain.Load(), nil },
		})
		if err != nil {
			t.Fatalf("NewSelfReader: %v", err)
		}
		bind := rtBinding(aud, ReadingProfileWake, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg)
		prep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, Limits: rtLimits()})
		if err != nil {
			t.Fatalf("ReadPrepared: %v", err)
		}
		ch0Raw, _ := CanonicalJSON(ReadingChunk{
			Index: 0, Final: false, Binding: &prep.Reading.Binding,
			Required: prep.Reading.Required, Unavailable: prep.Reading.Unavailable,
			TruncatedOptional: prep.Reading.TruncatedOptional,
		})
		return store, &mu, &host, &ledger, &uncertain, auth, reader, prep, len(ch0Raw)
	}

	armHeadBarrier := func(store *rtMemStore, targetCall int) (entered, release chan struct{}) {
		entered = make(chan struct{})
		release = make(chan struct{})
		var once sync.Once
		store.mu.Lock()
		store.headCalls = 0
		store.onLoadHead = func(call int) {
			if call == targetCall {
				once.Do(func() {
					close(entered)
					<-release
				})
			}
		}
		store.mu.Unlock()
		return entered, release
	}

	checkErr := func(t *testing.T, label string, tc mutKind, err error) {
		t.Helper()
		if tc.wantNV {
			assertNotVisible(t, label, err)
			return
		}
		if !errors.Is(err, tc.wantErr) {
			t.Fatalf("%s: got %v, want %v", label, err, tc.wantErr)
		}
	}

	for _, tc := range cases {
		t.Run("AdmitOutput/"+tc.name, func(t *testing.T) {
			store, mu, host, ledger, uncertain, auth, reader, prep, _ := setup(t)
			defer func() { _ = reader.Close() }()
			entered, release := armHeadBarrier(store, 1)
			var emitted atomic.Int32
			errCh := make(chan error, 1)
			go func() {
				errCh <- reader.AdmitOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch}, func(Reading, []byte) error {
					emitted.Add(1)
					return nil
				})
			}()
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for LoadHeadGeneration barrier")
			}
			tc.mutate(store, mu, host, ledger, uncertain, auth)
			close(release)
			checkErr(t, "AdmitOutput/"+tc.name, tc, <-errCh)
			if emitted.Load() != 0 {
				t.Fatalf("expected 0 emits, got %d", emitted.Load())
			}
		})

		t.Run("StreamOutput_chunk0/"+tc.name, func(t *testing.T) {
			store, mu, host, ledger, uncertain, auth, reader, prep, ch0Size := setup(t)
			defer func() { _ = reader.Close() }()
			entered, release := armHeadBarrier(store, 1)
			var emitted atomic.Int32
			errCh := make(chan error, 1)
			go func() {
				errCh <- reader.StreamOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch}, ch0Size, func(ReadingChunk) error {
					emitted.Add(1)
					return nil
				})
			}()
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for StreamOutput chunk0 barrier")
			}
			tc.mutate(store, mu, host, ledger, uncertain, auth)
			close(release)
			checkErr(t, "StreamOutput_chunk0/"+tc.name, tc, <-errCh)
			if emitted.Load() != 0 {
				t.Fatalf("expected 0 streamed chunks, got %d", emitted.Load())
			}
		})

		t.Run("StreamOutput_chunk1/"+tc.name, func(t *testing.T) {
			store, mu, host, ledger, uncertain, auth, reader, prep, ch0Size := setup(t)
			defer func() { _ = reader.Close() }()
			entered, release := armHeadBarrier(store, 2)
			var emitted atomic.Int32
			errCh := make(chan error, 1)
			go func() {
				errCh <- reader.StreamOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch}, ch0Size, func(ReadingChunk) error {
					emitted.Add(1)
					return nil
				})
			}()
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for StreamOutput chunk1 barrier")
			}
			tc.mutate(store, mu, host, ledger, uncertain, auth)
			close(release)
			checkErr(t, "StreamOutput_chunk1/"+tc.name, tc, <-errCh)
			if emitted.Load() != 1 {
				t.Fatalf("expected exactly 1 streamed chunk (chunk 1 blocked), got %d", emitted.Load())
			}
		})
	}

	// ReadPrepared final admission head-load barrier (2nd LoadHeadGeneration call):
	// L9 -> L10 rejects when StaleRetries=0 and rebuilds to L10 with RefreshBinding.
	t.Run("ReadPrepared_final_admit_head_barrier", func(t *testing.T) {
		for _, retry := range []bool{false, true} {
			store, mu, host, ledger, _, _, reader, _, _ := setup(t)
			entered, release := armHeadBarrier(store, 2)
			lim := rtLimits()
			if !retry {
				lim.StaleRetries = 0
			} else {
				lim.StaleRetries = 1
			}
			bind := rtBinding(aud, ReadingProfileWake, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg)
			bind.Limits = lim
			req := ReadRequest{Binding: bind, Limits: lim}
			if retry {
				req.RefreshBinding = func(context.Context) (ReadingBinding, error) {
					b := rtBinding(aud, ReadingProfileWake, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L10", "hs-2", cfg)
					b.Limits = lim
					return b, nil
				}
			}
			type out struct {
				prep PreparedReading
				err  error
			}
			ch := make(chan out, 1)
			go func() {
				p, err := reader.ReadPrepared(ctx, req)
				ch <- out{p, err}
			}()
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatalf("retry=%v: timed out waiting for ReadPrepared final head barrier", retry)
			}
			mu.Lock()
			ledger.Checkpoint = "L10"
			ledger.HostStateRevision = "hs-2"
			host.HostStateRevision = "hs-2"
			mu.Unlock()
			close(release)
			res := <-ch
			_ = reader.Close()
			if !retry {
				if !errors.Is(res.err, ErrConflict) || res.prep.Reading.ByteSize != 0 {
					t.Fatalf("retry=false: got err=%v bytes=%d, want ErrConflict", res.err, res.prep.Reading.ByteSize)
				}
			} else if res.err != nil || res.prep.Reading.Binding.LedgerCheckpoint != "L10" {
				t.Fatalf("retry=true: got err=%v cp=%q, want L10", res.err, res.prep.Reading.Binding.LedgerCheckpoint)
			}
		}
	})

	// Shared AdmissionGuard + AdmissionVersion catches a head advance occurring after
	// LoadHeadGeneration returns and before emission, rejects version errors as
	// ErrOutcomeUncertain, and rejects a no-op AdmissionGuard.
	t.Run("AdmissionGuard_and_AdmissionVersion", func(t *testing.T) {
		store := newRTMemStore()
		rtSeedGen(t, store, aud, rtSeedOpts{setHead: true})
		var (
			hostMu sync.RWMutex
			ver    uint64 = 1
			verErr error
			host   = rtHostState(aud, cfg, "policy-1", "disc-1", "wm-1", "hs-1")
			ledger = rtLedger(aud, "L9", "hs-1")
		)
		var (
			guardCalls atomic.Int32
			armed      atomic.Bool
			entered    = make(chan struct{})
			release    = make(chan struct{})
			once       sync.Once
		)
		reader, err := NewSelfReader(ReaderConfig{
			Generations:    store,
			Revocations:    store,
			LedgerIsolated: true,
			Clock:          rtNow,
			AdmissionGuard: func(_ context.Context, _ Audience, fn func() error) error {
				if armed.Load() && guardCalls.Add(1) == 2 {
					once.Do(func() {
						close(entered)
						<-release
					})
				}
				hostMu.RLock()
				defer hostMu.RUnlock()
				return fn()
			},
			AdmissionVersion: func(context.Context, Audience) (uint64, error) { return ver, verErr },
			LiveHostState:    func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
			LiveLedger:       func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ledger.Clone(), true, nil },
		})
		if err != nil {
			t.Fatalf("NewSelfReader: %v", err)
		}
		defer func() { _ = reader.Close() }()
		bind := rtBinding(aud, ReadingProfileWake, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg)
		prep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, Limits: rtLimits()})
		if err != nil {
			t.Fatalf("ReadPrepared: %v", err)
		}
		armed.Store(true)
		var emitted atomic.Int32
		errCh := make(chan error, 1)
		go func() {
			errCh <- reader.AdmitOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch}, func(Reading, []byte) error {
				emitted.Add(1)
				return nil
			})
		}()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for AdmissionGuard barrier")
		}
		hostMu.Lock()
		rtSeedGen(t, store, aud, rtSeedOpts{genID: "g-2", seq: 2, parentID: "g-1", setHead: true})
		ver++
		hostMu.Unlock()
		close(release)
		if err := <-errCh; !errors.Is(err, ErrRevoked) || emitted.Load() != 0 {
			t.Fatalf("AdmissionVersion mismatch: err=%v emitted=%d", err, emitted.Load())
		}

		// AdmissionVersion error fails closed with ErrOutcomeUncertain.
		hostMu.Lock()
		verErr = errors.New("version probe failed")
		hostMu.Unlock()
		if err := reader.AdmitOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch, AllowHistorical: true}, func(Reading, []byte) error {
			emitted.Add(1)
			return nil
		}); !errors.Is(err, ErrOutcomeUncertain) || emitted.Load() != 0 {
			t.Fatalf("AdmissionVersion error: err=%v emitted=%d", err, emitted.Load())
		}

		// No-op AdmissionGuard that skips checkAndEmit must fail closed.
		badReader, _ := NewSelfReader(ReaderConfig{
			Generations: store,
			AdmissionGuard: func(context.Context, Audience, func() error) error {
				return nil
			},
			LiveHostState: func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
			LiveLedger:    func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ledger.Clone(), true, nil },
		})
		defer func() { _ = badReader.Close() }()
		if err := badReader.AdmitOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: ReadEpoch{Local: 1}, AllowHistorical: true}, func(Reading, []byte) error {
			emitted.Add(1)
			return nil
		}); !errors.Is(err, ErrUnavailable) || emitted.Load() != 0 {
			t.Fatalf("no-op AdmissionGuard: err=%v emitted=%d", err, emitted.Load())
		}
	})
}

func TestSelfReaderC11C13SyncContractWatermarkAndHeadBeforeGuard(t *testing.T) {
	ctx := t.Context()
	cfg := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	aud := rtAudience("task-1")
	subj, pk := aud.SubjectID(), aud.PartitionKey()

	newTwoOptStore := func(t *testing.T) (*rtMemStore, HostState, LiveLedgerSnapshot, ReadingBinding) {
		t.Helper()
		store := newRTMemStore()
		know := KnowledgeFacet{
			Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
			ConfigRef: cfg, AsOf: rtNow(),
			Claims: []Claim{
				rtMakeClaim(aud, "opt-1", "r1", OriginObserved, FindingSupported, CurrencyCurrent, fmt.Sprintf(`{"pad":%q}`, strings.Repeat("a", 80)), nil),
				rtMakeClaim(aud, "opt-2", "r1", OriginObserved, FindingSupported, CurrencyCurrent, fmt.Sprintf(`{"pad":%q}`, strings.Repeat("b", 80)), nil),
			},
			Edges: []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
		}
		rtSeedGen(t, store, aud, rtSeedOpts{
			setHead: true,
			facets:  map[FacetKind]FacetPayload{FacetKnowledge: rtPayloadFromVal(t, FacetKnowledge, subj, pk, know, []string{"builds"})},
		})
		return store, rtHostState(aud, cfg, "policy-1", "disc-1", "wm-1", "hs-1"), rtLedger(aud, "L9", "hs-1"),
			rtBinding(aud, ReadingProfileWake, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg)
	}
	chunk0Bytes := func(r Reading) int {
		raw, _ := CanonicalJSON(ReadingChunk{
			Index: 0, Final: false, Binding: &r.Binding, Required: r.Required,
			Unavailable: r.Unavailable, TruncatedOptional: r.TruncatedOptional,
		})
		return len(raw)
	}

	// 1. Missing AdmissionGuard fails closed for every mutable live source and for live-head admission.
	t.Run("missing_guard_fails_closed", func(t *testing.T) {
		store, host, ledger, bind := newTwoOptStore(t)
		badCfgs := []struct {
			name string
			cfg  ReaderConfig
		}{
			{"revocations", ReaderConfig{Generations: store, Revocations: store}},
			{"live_host", ReaderConfig{Generations: store, LiveHostState: func(context.Context, Audience) (HostState, error) { return host, nil }}},
			{"live_ledger", ReaderConfig{Generations: store, LiveLedger: func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ledger, true, nil }}},
			{"revocation_uncertain", ReaderConfig{Generations: store, RevocationUncertain: func(context.Context, Audience) (bool, error) { return false, nil }}},
			{"authorizer", ReaderConfig{Generations: store, Authorizer: &rtAuth{}}},
			{"version_without_guard", ReaderConfig{Generations: store, AdmissionVersion: func(context.Context, Audience) (uint64, error) { return 1, nil }}},
		}
		for _, tc := range badCfgs {
			if _, err := NewSelfReader(tc.cfg); !errors.Is(err, ErrInvalid) {
				t.Fatalf("%s: expected ErrInvalid when AdmissionGuard is nil, got %v", tc.name, err)
			}
		}

		staticReader, err := NewSelfReader(ReaderConfig{Generations: store, Clock: rtNow})
		if err != nil {
			t.Fatalf("static reader: %v", err)
		}
		defer func() { _ = staticReader.Close() }()
		prep, err := staticReader.ReadPrepared(ctx, ReadRequest{
			Binding: bind, FromGenerationID: "g-1", HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits(),
		})
		if err != nil {
			t.Fatalf("static historical read failed: %v", err)
		}
		if _, err := staticReader.ReadPrepared(ctx, ReadRequest{
			Binding: bind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits(),
		}); !errors.Is(err, ErrOutcomeUncertain) {
			t.Fatalf("unguarded live ReadPrepared: got %v, want ErrOutcomeUncertain", err)
		}
		iso := true
		var emitted atomic.Int32
		if err := staticReader.AdmitOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch, HostState: &host, Ledger: &ledger, LedgerIsolated: &iso}, func(Reading, []byte) error {
			emitted.Add(1)
			return nil
		}); !errors.Is(err, ErrOutcomeUncertain) || emitted.Load() != 0 {
			t.Fatalf("unguarded live AdmitOutput: err=%v emitted=%d", err, emitted.Load())
		}
		if err := staticReader.StreamOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch, HostState: &host, Ledger: &ledger, LedgerIsolated: &iso}, chunk0Bytes(prep.Reading), func(ReadingChunk) error {
			emitted.Add(1)
			return nil
		}); !errors.Is(err, ErrOutcomeUncertain) || emitted.Load() != 0 {
			t.Fatalf("unguarded live StreamOutput: err=%v emitted=%d", err, emitted.Load())
		}
		if err := staticReader.AdmitOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch, HostState: &host, Ledger: &ledger, LedgerIsolated: &iso, AllowHistorical: true}, nil); err != nil {
			t.Fatalf("static historical AdmitOutput: %v", err)
		}
	})

	// 2. Head change right before AdmissionGuard acquisition is caught in both guard-only (Mode A)
	// and guard+AdmissionVersion (Mode B) for direct and streaming admission.
	for _, withVersion := range []bool{false, true} {
		for _, stream := range []bool{false, true} {
			name := fmt.Sprintf("head_change_before_guard/version=%v/stream=%v", withVersion, stream)
			t.Run(name, func(t *testing.T) {
				store, host, ledger, bind := newTwoOptStore(t)
				var (
					hostMu     sync.RWMutex
					ver        uint64 = 1
					armed      atomic.Bool
					guardCalls atomic.Int32
					entered    = make(chan struct{})
					release    = make(chan struct{})
					once       sync.Once
				)
				targetCall := int32(1)
				if withVersion {
					targetCall = 2
				}
				rcfg := ReaderConfig{
					Generations: store, Revocations: store, LedgerIsolated: true, Clock: rtNow,
					AdmissionGuard: func(_ context.Context, _ Audience, fn func() error) error {
						if armed.Load() && guardCalls.Add(1) == targetCall {
							once.Do(func() {
								close(entered)
								<-release
							})
						}
						hostMu.RLock()
						defer hostMu.RUnlock()
						return fn()
					},
					LiveHostState: func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
					LiveLedger:    func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ledger.Clone(), true, nil },
				}
				wantErr := ErrConflict
				if withVersion {
					rcfg.AdmissionVersion = func(context.Context, Audience) (uint64, error) { return ver, nil }
					wantErr = ErrRevoked
				}
				reader, err := NewSelfReader(rcfg)
				if err != nil {
					t.Fatalf("NewSelfReader: %v", err)
				}
				defer func() { _ = reader.Close() }()
				prep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, Limits: rtLimits()})
				if err != nil {
					t.Fatalf("ReadPrepared: %v", err)
				}
				armed.Store(true)
				var emitted atomic.Int32
				errCh := make(chan error, 1)
				go func() {
					if stream {
						errCh <- reader.StreamOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch}, chunk0Bytes(prep.Reading), func(ReadingChunk) error {
							emitted.Add(1)
							return nil
						})
					} else {
						errCh <- reader.AdmitOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch}, func(Reading, []byte) error {
							emitted.Add(1)
							return nil
						})
					}
				}()
				select {
				case <-entered:
				case <-time.After(2 * time.Second):
					t.Fatal("timed out waiting for pre-guard barrier")
				}
				hostMu.Lock()
				rtSeedGen(t, store, aud, rtSeedOpts{genID: "g-2", seq: 2, parentID: "g-1", setHead: true})
				ver++
				hostMu.Unlock()
				close(release)
				if err := <-errCh; !errors.Is(err, wantErr) || emitted.Load() != 0 {
					t.Fatalf("got err=%v emitted=%d, want %v / 0", err, emitted.Load(), wantErr)
				}
			})
		}
	}

	// 3. Watermark barrier regressions: shared guard blocks concurrent L9->L10 writer until emit
	// completes, and next admission/chunk sees L10.
	t.Run("watermark_barrier_mutual_exclusion_direct", func(t *testing.T) {
		store, host, ledger, bind := newTwoOptStore(t)
		var hostMu sync.RWMutex
		reader, err := NewSelfReader(ReaderConfig{
			Generations: store, Revocations: store, LedgerIsolated: true, Clock: rtNow,
			AdmissionGuard: rtGuard(&hostMu),
			LiveHostState:  func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
			LiveLedger:     func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ledger.Clone(), true, nil },
		})
		if err != nil {
			t.Fatalf("NewSelfReader: %v", err)
		}
		defer func() { _ = reader.Close() }()
		prep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, Limits: rtLimits()})
		if err != nil {
			t.Fatalf("ReadPrepared: %v", err)
		}
		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		store.mu.Lock()
		store.onRevWM = func(int) {
			once.Do(func() { close(entered); <-release })
		}
		store.mu.Unlock()

		var emitted atomic.Int32
		errCh := make(chan error, 1)
		go func() {
			errCh <- reader.AdmitOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch}, func(Reading, []byte) error {
				emitted.Add(1)
				return nil
			})
		}()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for RevocationWatermark barrier")
		}
		if hostMu.TryLock() {
			hostMu.Unlock()
			t.Fatal("AdmissionGuard was not held during RevocationWatermark")
		}
		writerStarted, writerDone := make(chan struct{}), make(chan struct{})
		go func() {
			close(writerStarted)
			hostMu.Lock()
			ledger.Checkpoint = "L10"
			ledger.HostStateRevision = "hs-2"
			host.HostStateRevision = "hs-2"
			hostMu.Unlock()
			close(writerDone)
		}()
		<-writerStarted
		select {
		case <-writerDone:
			t.Fatal("L9->L10 writer completed while AdmissionGuard was held")
		default:
		}
		close(release)
		if err := <-errCh; err != nil || emitted.Load() != 1 {
			t.Fatalf("in-flight L9 before L10 lock: err=%v emitted=%d", err, emitted.Load())
		}
		<-writerDone
		if err := reader.AdmitOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch}, func(Reading, []byte) error {
			emitted.Add(1)
			return nil
		}); !errors.Is(err, ErrConflict) || emitted.Load() != 1 {
			t.Fatalf("post-L10 AdmitOutput: err=%v emitted=%d", err, emitted.Load())
		}
	})

	t.Run("watermark_barrier_mutual_exclusion_streaming", func(t *testing.T) {
		store, host, ledger, bind := newTwoOptStore(t)
		var (
			hostMu     sync.RWMutex
			armed      atomic.Bool
			guardCalls atomic.Int32
			writerDone = make(chan struct{})
		)
		reader, err := NewSelfReader(ReaderConfig{
			Generations: store, Revocations: store, LedgerIsolated: true, Clock: rtNow,
			AdmissionGuard: func(_ context.Context, _ Audience, fn func() error) error {
				if armed.Load() && guardCalls.Add(1) == 2 {
					<-writerDone
				}
				hostMu.RLock()
				defer hostMu.RUnlock()
				return fn()
			},
			LiveHostState: func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
			LiveLedger:    func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ledger.Clone(), true, nil },
		})
		if err != nil {
			t.Fatalf("NewSelfReader: %v", err)
		}
		defer func() { _ = reader.Close() }()
		prep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, Limits: rtLimits()})
		if err != nil {
			t.Fatalf("ReadPrepared: %v", err)
		}
		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		store.mu.Lock()
		store.onRevWM = func(int) {
			once.Do(func() { close(entered); <-release })
		}
		store.mu.Unlock()
		armed.Store(true)

		var emitted atomic.Int32
		errCh := make(chan error, 1)
		go func() {
			errCh <- reader.StreamOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch}, chunk0Bytes(prep.Reading), func(ReadingChunk) error {
				emitted.Add(1)
				return nil
			})
		}()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for streaming RevocationWatermark barrier")
		}
		if hostMu.TryLock() {
			hostMu.Unlock()
			t.Fatal("AdmissionGuard was not held during streaming RevocationWatermark")
		}
		go func() {
			hostMu.Lock()
			ledger.Checkpoint = "L10"
			ledger.HostStateRevision = "hs-2"
			host.HostStateRevision = "hs-2"
			hostMu.Unlock()
			close(writerDone)
		}()
		close(release)
		if err := <-errCh; !errors.Is(err, ErrConflict) || emitted.Load() != 1 {
			t.Fatalf("streaming L9->L10 across chunks: err=%v emitted=%d (want ErrConflict, 1)", err, emitted.Load())
		}
	})

	// 4. Watermark-barrier writer-ordering defense: advancing ledger L9->L10 while
	// RevocationWatermark is paused (returning unchanged watermark) is still rejected
	// because LiveLedger runs after RevocationWatermark.
	for _, mode := range []string{"direct", "stream_chunk0", "stream_chunk1"} {
		t.Run("watermark_barrier_ledger_advance/"+mode, func(t *testing.T) {
			store, host, ledger, bind := newTwoOptStore(t)
			var lMu sync.Mutex
			reader, err := NewSelfReader(ReaderConfig{
				Generations:    store,
				Revocations:    store,
				LedgerIsolated: true,
				Clock:          rtNow,
				AdmissionGuard: rtStaticGuard(),
				LiveHostState: func(context.Context, Audience) (HostState, error) {
					lMu.Lock()
					defer lMu.Unlock()
					return host.Clone(), nil
				},
				LiveLedger: func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) {
					lMu.Lock()
					defer lMu.Unlock()
					return ledger.Clone(), true, nil
				},
			})
			if err != nil {
				t.Fatalf("NewSelfReader: %v", err)
			}
			defer func() { _ = reader.Close() }()
			prep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, Limits: rtLimits()})
			if err != nil {
				t.Fatalf("ReadPrepared: %v", err)
			}
			target := 1
			if mode == "stream_chunk1" {
				target = 2
			}
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			store.mu.Lock()
			store.revWMCalls = 0
			store.onRevWM = func(call int) {
				if call == target {
					once.Do(func() { close(entered); <-release })
				}
			}
			store.mu.Unlock()
			var emitted atomic.Int32
			errCh := make(chan error, 1)
			go func() {
				if mode == "direct" {
					errCh <- reader.AdmitOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch}, func(Reading, []byte) error {
						emitted.Add(1)
						return nil
					})
				} else {
					errCh <- reader.StreamOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch}, chunk0Bytes(prep.Reading), func(ReadingChunk) error {
						emitted.Add(1)
						return nil
					})
				}
			}()
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatalf("%s: timed out waiting for RevocationWatermark barrier", mode)
			}
			lMu.Lock()
			ledger.Checkpoint = "L10"
			lMu.Unlock()
			close(release)
			wantEmitted := int32(0)
			if mode == "stream_chunk1" {
				wantEmitted = 1
			}
			if err := <-errCh; !errors.Is(err, ErrConflict) || emitted.Load() != wantEmitted {
				t.Fatalf("%s: got err=%v emitted=%d, want ErrConflict / %d", mode, err, emitted.Load(), wantEmitted)
			}
		})
	}

	// 5. AdmissionGuard returning an error fails closed with 0 emits.
	t.Run("guard_error_fails_closed", func(t *testing.T) {
		store, host, ledger, bind := newTwoOptStore(t)
		var hostMu sync.RWMutex
		var failGuard atomic.Bool
		reader, err := NewSelfReader(ReaderConfig{
			Generations: store, Revocations: store, LedgerIsolated: true, Clock: rtNow,
			AdmissionGuard: func(c context.Context, a Audience, fn func() error) error {
				if failGuard.Load() {
					return ErrOutcomeUncertain
				}
				return rtGuard(&hostMu)(c, a, fn)
			},
			LiveHostState: func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
			LiveLedger:    func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ledger.Clone(), true, nil },
		})
		if err != nil {
			t.Fatalf("NewSelfReader: %v", err)
		}
		defer func() { _ = reader.Close() }()
		prep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, Limits: rtLimits()})
		if err != nil {
			t.Fatalf("ReadPrepared: %v", err)
		}
		failGuard.Store(true)
		var emitted atomic.Int32
		if err := reader.AdmitOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch}, func(Reading, []byte) error {
			emitted.Add(1)
			return nil
		}); !errors.Is(err, ErrOutcomeUncertain) || emitted.Load() != 0 {
			t.Fatalf("guard error AdmitOutput: err=%v emitted=%d", err, emitted.Load())
		}
		if err := reader.StreamOutput(ctx, prep.Reading, AdmitRequest{ExpectedEpoch: prep.Epoch}, chunk0Bytes(prep.Reading), func(ReadingChunk) error {
			emitted.Add(1)
			return nil
		}); !errors.Is(err, ErrOutcomeUncertain) || emitted.Load() != 0 {
			t.Fatalf("guard error StreamOutput: err=%v emitted=%d", err, emitted.Load())
		}
	})
}

func TestSelfReaderC06C10C11CapabilityIdentityIntentionScrubbing(t *testing.T) {
	ctx := context.Background()
	aud := rtAudience("task-1")
	otherAud := rtAudience("task-2")
	subj, pk, otherPK := aud.SubjectID(), aud.PartitionKey(), otherAud.PartitionKey()
	cfgA := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	cfgB := ConfigRef{ID: "cfg-b", Revision: "r2", Digest: DigestBytes([]byte("cfg-b"))}
	now := rtNow()

	t.Run("capability_limitations_cohorts_profiles_fallbacks_and_transition", func(t *testing.T) {
		mkProf := func(capName, method, window string, evRefs []Ref, lims, fbs []string) CompetenceProfile {
			return CompetenceProfile{
				Schema: SchemaVersion,
				Key: CompetenceKey{
					Capability: capName, WorkloadDefinition: "standard", ModelProfile: "cfg-a",
					PolicyProfile: "policy-1", ToolProfile: "go-vet", Environment: "local",
					EvaluationMethod: method, Population: "pop-1", IrrelevantDimensions: []string{"modelProfile"},
				},
				Counts:         CompetenceCounts{Unit: "tasks", Eligible: 10, Pass: 9, Fail: 1},
				SamplingWindow: window, Provenance: "test", ObservedAt: now.Add(-time.Minute),
				Limitations: lims, Fallbacks: fbs, EvidenceRefs: evRefs,
			}
		}
		// 1. Primary capability surviving with mixed clean/blocked limitations, fallbacks, and partial EvidenceRefs.
		profMain := mkProf("cap.main.keep", "panel-main-keep", "w-main",
			[]Ref{rtRef("ev-prof-keep", "r1", pk), rtRef("ev-prof-rev", "r1", pk), rtRef("ev-prof-deny", "r1", pk), rtRef("ev-prof-foreign", "r1", otherPK)},
			[]string{"lim-rev-reason-secret", "lim-deny-reason-secret", "lim-keep-reason"},
			[]string{"fb.cap.keep", "fb.cap.rev", "cap.src.denied"},
		)
		profHistRevCoh := mkProf("cap.main.keep", "panel-coh-rev-secret", "w-coh-rev",
			[]Ref{rtRef("ev-hist-coh-secret", "r1", pk)}, []string{}, []string{},
		)
		profHistDenyCoh := mkProf("cap.main.keep", "panel-coh-deny-secret", "w-coh-deny",
			[]Ref{rtRef("ev-hist-deny-secret", "r1", pk)}, []string{}, []string{},
		)
		profHistKeep := mkProf("cap.main.keep", "panel-hist-keep", "w-hist-keep",
			[]Ref{rtRef("ev-hist-keep", "r1", pk), rtRef("ev-hist-rev", "r1", pk)}, []string{}, []string{},
		)
		// 2. Capability whose active Reading.Profile is backed by a revoked cohort -> Profile cleared & competence unknown.
		profCohActive := mkProf("cap.coh.cleared", "panel-active-coh-secret", "w-act-coh",
			[]Ref{rtRef("ev-act-coh-secret", "r1", pk)}, []string{}, []string{},
		)
		// 3. Capability whose active Reading.Profile has its sole EvidenceRef denied -> Profile cleared & competence unknown.
		profEvEmpty := mkProf("cap.ev.emptied", "panel-ev-empty-secret", "w-ev-empty",
			[]Ref{rtRef("ev-sole-deny", "r1", pk)}, []string{}, []string{},
		)
		// 3b. Capability whose sole EvidenceRef has foreign partition ScopeRef -> Profile cleared & competence unknown.
		profEvForeign := mkProf("cap.ev.foreign", "panel-ev-foreign-secret", "w-ev-foreign",
			[]Ref{rtRef("ev-sole-foreign", "r1", otherPK)}, []string{}, []string{},
		)
		// 3c. Capability whose sole EvidenceRef uses subject-level ScopeRef (unrevoked) -> ref stripped, profile kept.
		profEvSubjKeep := mkProf("cap.ev.subjkeep", "panel-main-keep", "w-ev-subjkeep",
			[]Ref{rtRef("ev-subj-unrev", "r1", subj.Key())}, []string{}, []string{},
		)
		// 3d. Capability whose sole EvidenceRef uses subject-level ScopeRef AND is revoked -> Profile cleared & competence unknown.
		profEvSubjRev := mkProf("cap.ev.subjrev", "panel-ev-subjrev-secret", "w-ev-subjrev",
			[]Ref{rtRef("ev-subj-rev", "r1", subj.Key())}, []string{}, []string{},
		)
		// 4. Capability with an unmatched arbitrary ProfileCohortIDs key carrying a revoked cohort -> whole entry dropped fail-closed.
		profOrphan := mkProf("cap.orphan.dropped", "panel-orphan-secret", "w-orphan",
			[]Ref{rtRef("ev-orphan-secret", "r1", pk)}, []string{}, []string{},
		)

		mkReading := func(capName, comp string, p *CompetenceProfile) CapabilityReading {
			rd := NewCapabilityReading(capName, now)
			rd.Competence = comp
			rd.Profile = p
			return rd
		}
		capFacet := CapabilityFacet{
			Schema: SchemaVersion, Domain: DomainCapabilitiesFacet, Subject: subj, Partition: pk,
			PolicyRevision: "policy-1", ConfigRef: cfgA, AsOf: now,
			Context: ApplicabilityContext{
				WorkloadDefinition: "standard", ModelProfile: "cfg-a", PolicyProfile: "policy-1",
				ToolProfile: "go-vet", Environment: "local", EvaluationMethod: "panel-main-keep", Population: "pop-1",
				MethodIrrelevance: map[string][]string{"panel-main-keep": {"modelProfile"}, "panel-hist-keep": {"modelProfile"}},
			},
			Entries: []CapabilityEntry{
				{
					Capability: "cap.main.keep",
					Reading:    mkReading("cap.main.keep", "high", &profMain),
					SourceIDs:  []string{"cap-src"},
					HistoricalProfiles: []CompetenceProfile{
						profMain, profHistRevCoh, profHistDenyCoh, profHistKeep,
					},
					ProfileCohortIDs: map[string][]string{
						competenceProfileID(profMain):        {"coh-main-keep"},
						competenceProfileID(profHistRevCoh):  {"coh-rev-1"},
						competenceProfileID(profHistDenyCoh): {"coh-deny-1"},
						competenceProfileID(profHistKeep):    {"coh-hist-keep"},
					},
					Limitations: []LimitationEntry{
						{ID: "lim-rev-1", Capability: "cap.main.keep", Severity: "blocking", Reason: "lim-rev-reason-secret", ScopeRef: pk, ObservedAt: now, EvidenceRefs: []Ref{rtRef("ev-lim-rev", "r1", pk)}},
						{ID: "lim-deny-1", Capability: "cap.main.keep", Severity: "blocking", Reason: "lim-deny-reason-secret", ScopeRef: pk, ObservedAt: now, EvidenceRefs: []Ref{rtRef("ev-lim-deny", "r1", pk)}},
						{ID: "lim-foreign-1", Capability: "cap.main.keep", Severity: "blocking", Reason: "lim-foreign-reason-secret", ScopeRef: otherPK, ObservedAt: now, EvidenceRefs: []Ref{rtRef("ev-lim-foreign", "r1", pk)}},
						{ID: "lim-flag-1", Capability: "cap.main.keep", Severity: "degraded", Reason: "lim-flag-reason-secret", ScopeRef: pk, ObservedAt: now, Revoked: true, EvidenceRefs: []Ref{rtRef("ev-lim-flag", "r1", pk)}},
						{ID: "lim-emptied-1", Capability: "cap.main.keep", Severity: "blocking", Reason: "lim-emptied-reason-secret", ScopeRef: pk, ObservedAt: now, EvidenceRefs: []Ref{rtRef("ev-lim-sole-rev", "r1", pk)}},
						{ID: "lim-keep-1", Capability: "cap.main.keep", Severity: "advisory", Reason: "lim-keep-reason", ScopeRef: pk, ObservedAt: now, EvidenceRefs: []Ref{rtRef("ev-lim-keep", "r1", pk), rtRef("ev-lim-partial-deny", "r1", pk)}},
						{ID: "lim-unscoped-keep", Capability: "cap.main.keep", Severity: "advisory", Reason: "lim-unscoped-reason", ScopeRef: "", ObservedAt: now, EvidenceRefs: []Ref{}},
					},
					Fallbacks: []FallbackOption{
						{ID: "fb-id-rev", ForCapability: "cap.main.keep", FallbackCapability: "fb.cap.onlyid", Condition: "c", Priority: 1},
						{ID: "fb-cap-rev", ForCapability: "cap.main.keep", FallbackCapability: "fb.cap.rev", Condition: "c", Priority: 2},
						{ID: "fb-cap-dropped", ForCapability: "cap.main.keep", FallbackCapability: "cap.src.denied", Condition: "c", Priority: 3},
						{ID: "fb-comp-denied", ForCapability: "cap.main.keep", FallbackCapability: "fb.cap.comp", Condition: "c", Priority: 4, RequiredComponents: []string{"comp-denied"}},
						{ID: "fb-keep", ForCapability: "cap.main.keep", FallbackCapability: "fb.cap.keep", Condition: "c", Priority: 5, RequiredComponents: []string{"comp-keep"}},
					},
					UnkeyedAggregates: []UnkeyedAggregate{}, RateSummaries: []CompetenceRateSummary{}, Compatibility: []CompatibilityVerdict{},
				},
				{
					Capability:         "cap.coh.cleared",
					Reading:            mkReading("cap.coh.cleared", "high", &profCohActive),
					SourceIDs:          []string{"cap-src"},
					HistoricalProfiles: []CompetenceProfile{profCohActive},
					ProfileCohortIDs:   map[string][]string{competenceProfileID(profCohActive): {"coh-active-rev"}},
					Limitations:        []LimitationEntry{}, Fallbacks: []FallbackOption{}, UnkeyedAggregates: []UnkeyedAggregate{}, RateSummaries: []CompetenceRateSummary{}, Compatibility: []CompatibilityVerdict{},
				},
				{
					Capability:         "cap.ev.emptied",
					Reading:            mkReading("cap.ev.emptied", "high", &profEvEmpty),
					SourceIDs:          []string{"cap-src"},
					HistoricalProfiles: []CompetenceProfile{profEvEmpty},
					Limitations:        []LimitationEntry{}, Fallbacks: []FallbackOption{}, UnkeyedAggregates: []UnkeyedAggregate{}, RateSummaries: []CompetenceRateSummary{}, Compatibility: []CompatibilityVerdict{},
				},
				{
					Capability:         "cap.ev.foreign",
					Reading:            mkReading("cap.ev.foreign", "high", &profEvForeign),
					SourceIDs:          []string{"cap-src"},
					HistoricalProfiles: []CompetenceProfile{profEvForeign},
					Limitations:        []LimitationEntry{}, Fallbacks: []FallbackOption{}, UnkeyedAggregates: []UnkeyedAggregate{}, RateSummaries: []CompetenceRateSummary{}, Compatibility: []CompatibilityVerdict{},
				},
				{
					Capability:         "cap.ev.subjkeep",
					Reading:            mkReading("cap.ev.subjkeep", "high", &profEvSubjKeep),
					SourceIDs:          []string{"cap-src"},
					HistoricalProfiles: []CompetenceProfile{profEvSubjKeep},
					Limitations:        []LimitationEntry{}, Fallbacks: []FallbackOption{}, UnkeyedAggregates: []UnkeyedAggregate{}, RateSummaries: []CompetenceRateSummary{}, Compatibility: []CompatibilityVerdict{},
				},
				{
					Capability:         "cap.ev.subjrev",
					Reading:            mkReading("cap.ev.subjrev", "high", &profEvSubjRev),
					SourceIDs:          []string{"cap-src"},
					HistoricalProfiles: []CompetenceProfile{profEvSubjRev},
					Limitations:        []LimitationEntry{}, Fallbacks: []FallbackOption{}, UnkeyedAggregates: []UnkeyedAggregate{}, RateSummaries: []CompetenceRateSummary{}, Compatibility: []CompatibilityVerdict{},
				},
				{
					Capability:         "cap.orphan.dropped",
					Reading:            mkReading("cap.orphan.dropped", "high", &profOrphan),
					SourceIDs:          []string{"cap-src"},
					HistoricalProfiles: []CompetenceProfile{profOrphan},
					ProfileCohortIDs:   map[string][]string{"unmatched-bucket-key": {"coh-orphan-rev"}},
					Limitations:        []LimitationEntry{}, Fallbacks: []FallbackOption{}, UnkeyedAggregates: []UnkeyedAggregate{}, RateSummaries: []CompetenceRateSummary{}, Compatibility: []CompatibilityVerdict{},
				},
				{
					Capability: "cap.id.denied", Reading: mkReading("cap.id.denied", "high", nil), SourceIDs: []string{"cap-src"},
					HistoricalProfiles: []CompetenceProfile{}, Limitations: []LimitationEntry{}, Fallbacks: []FallbackOption{}, UnkeyedAggregates: []UnkeyedAggregate{}, RateSummaries: []CompetenceRateSummary{}, Compatibility: []CompatibilityVerdict{},
				},
				{
					Capability: "cap.src.denied", Reading: mkReading("cap.src.denied", "high", nil), SourceIDs: []string{"cap-src-denied"},
					HistoricalProfiles: []CompetenceProfile{}, Limitations: []LimitationEntry{}, Fallbacks: []FallbackOption{}, UnkeyedAggregates: []UnkeyedAggregate{}, RateSummaries: []CompetenceRateSummary{}, Compatibility: []CompatibilityVerdict{},
				},
			},
			Dependencies: []CapabilityDependency{
				{DependentID: "dep-keep-claim", Requires: []string{"coh-main-keep"}},
				{DependentID: "dep-denied-claim", Requires: []string{"coh-main-keep"}},
				{DependentID: "dep-rev-coh-claim", Requires: []string{"coh-rev-1"}},
				{DependentID: "dep-dropped-cap-claim", Requires: []string{"cap.src.denied"}},
			},
			Coverage: []SourceCoverage{
				{SourceID: "cap-src-denied", Facet: FacetCapabilities, Status: CoverageUnavailable, Reason: "cov-denied-secret"},
				{SourceID: "cap-src-keep-unavail", Facet: FacetCapabilities, Status: CoverageUnavailable, Reason: "cov-keep-reason"},
			},
			Conflicts: []Conflict{
				{ID: "cf-src-denied", Kind: "ev", SourceID: "cap-src-denied", Refs: []Ref{rtRef("ev-cf-1", "r1", pk)}, Reason: "cf-src-secret"},
				{ID: "cf-refs-emptied", Kind: "ev", SourceID: "cap-src", Refs: []Ref{rtRef("ev-cf-sole-deny", "r1", pk)}, Reason: "cf-emptied-secret"},
				{ID: "cf-keep", Kind: "ev", SourceID: "cap-src", Refs: []Ref{rtRef("ev-cf-keep", "r1", pk), rtRef("ev-cf-sole-deny", "r1", pk)}, Reason: "cf-keep-reason"},
			},
		}

		store := newRTMemStore()
		revs := []RevocationRecord{
			{Schema: SchemaVersion, ID: "rv-1", Subject: subj, SourceID: "cap-src", RecordID: "lim-rev-1", Revision: 1, RevokedAt: now},
			{Schema: SchemaVersion, ID: "rv-2", Subject: subj, SourceID: "cap-src", RecordID: "ev-lim-sole-rev", Revision: 2, RevokedAt: now},
			{Schema: SchemaVersion, ID: "rv-3", Subject: subj, SourceID: "cap-src", RecordID: "ev-prof-rev", Revision: 3, RevokedAt: now},
			{Schema: SchemaVersion, ID: "rv-4", Subject: subj, SourceID: "cap-src", RecordID: "ev-hist-rev", Revision: 4, RevokedAt: now},
			{Schema: SchemaVersion, ID: "rv-5", Subject: subj, SourceID: "cap-src", RecordID: "coh-rev-1", Revision: 5, RevokedAt: now},
			{Schema: SchemaVersion, ID: "rv-6", Subject: subj, SourceID: "cap-src", RecordID: "coh-active-rev", Revision: 6, RevokedAt: now},
			{Schema: SchemaVersion, ID: "rv-7", Subject: subj, SourceID: "cap-src", RecordID: "coh-orphan-rev", Revision: 7, RevokedAt: now},
			{Schema: SchemaVersion, ID: "rv-8", Subject: subj, SourceID: "cap-src", RecordID: "fb-id-rev", Revision: 8, RevokedAt: now},
			{Schema: SchemaVersion, ID: "rv-9", Subject: subj, SourceID: "cap-src", RecordID: "fb.cap.rev", Revision: 9, RevokedAt: now},
			{Schema: SchemaVersion, ID: "rv-10", Subject: subj, SourceID: "cap-src", RecordID: "ev-subj-rev", Revision: 10, RevokedAt: now},
		}
		wm := fmt.Sprintf("wm-%d", len(revs)+1)
		rtSeedGen(t, store, aud, rtSeedOpts{
			setHead: true, wm: wm, cfg: cfgA,
			facets: map[FacetKind]FacetPayload{
				FacetCapabilities: rtPayloadFromVal(t, FacetCapabilities, subj, pk, capFacet, []string{"builds"}),
			},
		})
		for _, rv := range revs {
			if err := store.PutRevocation(ctx, rv); err != nil {
				t.Fatalf("PutRevocation %s: %v", rv.ID, err)
			}
		}

		reader, err := NewSelfReader(ReaderConfig{
			Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow,
		})
		if err != nil {
			t.Fatalf("NewSelfReader: %v", err)
		}
		defer func() { _ = reader.Close() }()

		denied := []string{
			"lim-deny-1", "ev-lim-partial-deny", "ev-prof-deny", "ev-sole-deny",
			"coh-deny-1", "cap.id.denied", "cap-src-denied", "comp-denied",
			"dep-denied-claim", "ev-cf-sole-deny",
		}
		for _, tc := range []struct {
			name string
			cfg  ConfigRef
		}{
			{name: "same_config", cfg: cfgA},
			{name: "config_transition", cfg: cfgB},
		} {
			t.Run(tc.name, func(t *testing.T) {
				host := rtHostState(aud, tc.cfg, "policy-1", "disc-1", wm, "hs-1")
				host.HistoricDisclosure = &HistoricDisclosureValidation{
					ValidatedForDisclosureRevision: "disc-1", ValidatedForRevocationWatermark: wm, DeniedRefs: denied,
				}
				ledger := rtLedger(aud, "L9", "hs-1")
				bind := rtBinding(aud, ReadingProfileTask, "g-1", "pin-1", "policy-1", "disc-1", wm, "L9", "hs-1", tc.cfg)
				prep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
				if err != nil {
					t.Fatalf("ReadPrepared(%s): %v", tc.name, err)
				}
				forbidden := []string{
					"lim-rev-1", "lim-rev-reason-secret", "ev-lim-rev",
					"lim-deny-1", "lim-deny-reason-secret", "ev-lim-deny",
					"lim-foreign-1", "lim-foreign-reason-secret", "ev-lim-foreign",
					"lim-flag-1", "lim-flag-reason-secret", "ev-lim-flag",
					"lim-emptied-1", "lim-emptied-reason-secret", "ev-lim-sole-rev",
					"ev-lim-partial-deny", "ev-prof-rev", "ev-prof-deny", "ev-prof-foreign",
					"ev-hist-coh-secret", "ev-hist-deny-secret", "ev-hist-rev",
					"panel-coh-rev-secret", "panel-coh-deny-secret", "coh-rev-1", "coh-deny-1",
					"panel-active-coh-secret", "ev-act-coh-secret", "coh-active-rev",
					"panel-ev-empty-secret", "ev-sole-deny",
					"panel-ev-foreign-secret", "ev-sole-foreign",
					"ev-subj-unrev", "panel-ev-subjrev-secret", "ev-subj-rev",
					"cap.orphan.dropped", "panel-orphan-secret", "ev-orphan-secret", "coh-orphan-rev",
					"cap.id.denied", "cap.src.denied", "cap-src-denied", "cov-denied-secret",
					"fb-id-rev", "fb-cap-rev", "fb.cap.rev", "fb-cap-dropped", "fb-comp-denied", "comp-denied",
					"dep-denied-claim", "dep-rev-coh-claim", "dep-dropped-cap-claim",
					"cf-src-denied", "cf-src-secret", "cf-refs-emptied", "cf-emptied-secret", "ev-cf-sole-deny",
				}
				for _, bad := range forbidden {
					if bytes.Contains(prep.Canonical, []byte(bad)) {
						t.Fatalf("%s: forbidden token %q leaked in output: %s", tc.name, bad, prep.Canonical)
					}
				}
				required := []string{
					"cap.main.keep", "ev-prof-keep", "lim-keep-1", "ev-lim-keep", "lim-unscoped-keep",
					"fb-keep", "fb.cap.keep", "cap-src-keep-unavail", "cf-keep", "ev-cf-keep",
				}
				if tc.name == "config_transition" {
					required = append(required, "dep-keep-claim")
				}
				for _, want := range required {
					if !bytes.Contains(prep.Canonical, []byte(want)) {
						t.Fatalf("%s: expected clean token %q missing from output: %s", tc.name, want, prep.Canonical)
					}
				}
				// Verify cap.coh.cleared and cap.ev.emptied remain with competence=unknown and nil profile.
				byKey := make(map[string]json.RawMessage)
				for _, it := range append(slices.Clone(prep.Reading.Required), prep.Reading.Optional...) {
					byKey[it.Key] = it.Payload
				}
				for _, capKey := range []string{"cap:entry:cap.coh.cleared", "cap:entry:cap.ev.emptied", "cap:entry:cap.ev.foreign", "cap:entry:cap.ev.subjrev"} {
					raw, ok := byKey[capKey]
					if !ok {
						t.Fatalf("%s: expected %s entry", tc.name, capKey)
					}
					var decoded struct {
						Reading struct {
							Competence string          `json:"competence"`
							Profile    json.RawMessage `json:"profile"`
						} `json:"reading"`
					}
					if err := json.Unmarshal(raw, &decoded); err != nil {
						t.Fatalf("unmarshal %s: %v", capKey, err)
					}
					if decoded.Reading.Competence != "unknown" || len(decoded.Reading.Profile) != 0 {
						t.Fatalf("%s: %s got competence=%q profile=%s, want unknown / omitted", tc.name, capKey, decoded.Reading.Competence, decoded.Reading.Profile)
					}
				}
				rawSubj, ok := byKey["cap:entry:cap.ev.subjkeep"]
				if !ok {
					t.Fatalf("%s: expected cap:entry:cap.ev.subjkeep", tc.name)
				}
				var decodedSubj struct {
					Reading struct {
						Competence string `json:"competence"`
						Profile    *struct {
							EvidenceRefs []Ref `json:"evidenceRefs"`
						} `json:"profile"`
					} `json:"reading"`
				}
				if err := json.Unmarshal(rawSubj, &decodedSubj); err != nil {
					t.Fatalf("unmarshal subjkeep: %v", err)
				}
				if decodedSubj.Reading.Competence == "unknown" || decodedSubj.Reading.Profile == nil || len(decodedSubj.Reading.Profile.EvidenceRefs) != 0 {
					t.Fatalf("%s: subjkeep got competence=%q profile=%+v, want retained profile with scrubbed evidenceRefs", tc.name, decodedSubj.Reading.Competence, decodedSubj.Reading.Profile)
				}
			})
		}
	})

	t.Run("identity_intention_claims_relationships_and_metrics", func(t *testing.T) {
		mkIdentity := func(originRef *Ref, charterRef Ref, charID, charScope string) IdentityFacet {
			t.Helper()
			charProf := CharacterProfile{
				Schema: SchemaVersion, ID: charID, Version: "v1", ScopeRef: charScope,
				ApprovedBy: "operator-01", ApprovedAt: now.Add(-time.Hour),
				StyleTag: "terse", Directness: "direct", Humor: "minimal",
				ExplanatoryDepth: "concise", DisagreementMode: "explicit", Collaboration: "peer",
				Portable: true, AllowedStyles: []string{"terse"},
			}
			charRef, err := charProf.CharacterRef()
			if err != nil {
				t.Fatalf("CharacterRef(%s): %v", charID, err)
			}
			return IdentityFacet{
				Schema: SchemaVersion, Subject: subj, Partition: pk, Audience: aud,
				Lineage: Lineage{
					Schema: SchemaVersion, Subject: subj, CreatedAt: now.Add(-time.Hour),
					OriginRef: originRef, OriginSubject: &Subject{Tenant: subj.Tenant, ID: "origin-subj-denied"},
				},
				Incarnation:      Incarnation{Schema: SchemaVersion, Subject: subj, InstanceID: "i-41", Role: IncarnationRolePrimary, ConfigRef: cfgA, StartedAt: now},
				Config:           CognitiveConfig{Schema: SchemaVersion, Ref: cfgA, ModelProfile: "cfg-a", PolicyProfile: "policy-1", ToolProfile: "go-vet", Environment: "local"},
				Charter:          CharterRef{Ref: charterRef, Authority: "owner-council", ApprovedAt: now.Add(-time.Hour)},
				Character:        charRef,
				CharacterProfile: charProf,
				DevelopedHabits: []HabitEntry{
					{ID: "habit-rev", Summary: "secret-habit-rev", ScopeRef: pk, Stage: DevAdopted, AdoptionRef: ptrRef(rtRef("adopt-hr", "r1", pk)), EvidenceRefs: []Ref{rtRef("ev-hr", "r1", pk)}},
					{ID: "habit-deny", Summary: "secret-habit-deny", ScopeRef: pk, Stage: DevAdopted, AdoptionRef: ptrRef(rtRef("adopt-hd", "r1", pk)), EvidenceRefs: []Ref{rtRef("ev-hd", "r1", pk)}},
					{
						ID: "habit-keep", Summary: "clean habit summary", ScopeRef: pk, Stage: DevAdopted,
						AdoptionRef:  ptrRef(rtRef("adopt-rev", "r1", pk)),
						EvidenceRefs: []Ref{rtRef("ev-habit-keep", "r1", pk), rtRef("ev-habit-rev", "r1", pk), rtRef("ev-habit-deny", "r1", pk), rtRef("ev-habit-foreign", "r1", otherPK)},
					},
					{
						ID: "habit-haf-keep", Summary: "clean habit foreign adopt", ScopeRef: pk, Stage: DevAdopted,
						AdoptionRef:  ptrRef(rtRef("adopt-secret-foreign", "r1", otherPK)),
						EvidenceRefs: []Ref{rtRef("ev-haf-keep", "r1", pk)},
					},
				},
				InputDependencies: []string{"builds"},
				Coverage:          CoverageComplete,
			}
		}

		// Intention with blocked Links, PlanLinks, DutyID, and extra TaskLink.
		intent := IntentionFacet{
			Schema: SchemaVersion, Subject: subj, Partition: pk, ConfigRef: cfgA, ObservedAt: now,
			Coverage: []SourceCoverage{},
			Objectives: []IntentionEntry{{
				Objective: Objective{
					Schema: SchemaVersion, ID: "obj-keep", Kind: ObjectiveStanding, Reason: "clean objective",
					PrioritySource: "owner", OwnerRefs: []Ref{rtRef("own-keep", "r1", pk), rtRef("own-deny", "r1", pk)},
					PlanLinks: []string{"plan-keep", "plan-deny"},
					TaskLinks: []string{"task-1", "task-2-leak"},
					DutyID:    "duty-deny", ScopeRef: pk,
				},
				Origin: OriginObserved, DutyStatus: "open",
				Links: []SourceNativeLink{
					{Role: "issue", NativeID: "link-nat-rev", Status: LinkStatusLinked},
					{Role: "issue", NativeID: "link-nat-deny", Status: LinkStatusLinked},
					{Role: "issue", NativeID: "link-owner-deny", Status: LinkStatusLinked, Owner: "owner-secret-deny"},
					{Role: "issue", NativeID: "link-ref-rev", Status: LinkStatusLinked, Ref: ptrRef(rtRef("lref-rev", "r1", pk))},
					{Role: "issue", NativeID: "link-ref-deny", Status: LinkStatusLinked, Ref: ptrRef(rtRef("lref-deny", "r1", pk))},
					{Role: "issue", NativeID: "link-ref-foreign", Status: LinkStatusLinked, Ref: ptrRef(rtRef("lref-foreign", "r1", otherPK))},
					{Role: "issue", NativeID: "link-keep", Status: LinkStatusLinked, Ref: ptrRef(rtRef("lref-keep", "r1", pk))},
				},
			}},
		}

		// Operational metric denied.
		opFacet := OperationalFacet{
			Schema: SchemaVersion, Subject: subj, Partition: pk,
			Snapshot: OperationalSnapshot{Schema: SchemaVersion, Subject: subj, IncarnationID: "i-41", ConfigRef: cfgA, SourceHealth: []SourceCoverage{}, UnresolvedRefs: []string{}, ObservedAt: now},
			Metrics: []ObservedMetric{
				{Key: "metric-deny", State: ObsObserved, Value: &Decimal{Value: 7, Scale: 0, Unit: "ms"}, ObservedAt: &now},
				{Key: "metric-keep", State: ObsObserved, Value: &Decimal{Value: 3, Scale: 0, Unit: "ms"}, ObservedAt: &now},
			},
			StaleEvidenceRefs: []string{}, PendingDecisions: []string{}, Coverage: []SourceCoverage{},
		}

		// Knowledge claims with foreign MethodRef / Supporting / Contrary ref.
		cForeignMethod := rtMakeClaim(aud, "c-foreign-method", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"ok":1}`, nil)
		cForeignMethod.MethodRef = ptrRef(rtRef("m-foreign", "r1", otherPK))
		cKeep := rtMakeClaim(aud, "c-keep", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"ok":2}`, nil)
		cKeep.Contrary = []Ref{rtRef("c-target-peer", "r1", otherPK)}
		cTargetPeer := rtMakeClaim(aud, "c-target-peer", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"ok":3}`, nil)
		know := KnowledgeFacet{
			Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1", ConfigRef: cfgA, AsOf: now,
			Claims: []Claim{cForeignMethod, cKeep, cTargetPeer}, Edges: []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
		}

		// Relationship with denied Counterparty.
		rel := RelationshipFacet{
			Schema: SchemaVersion, Subject: subj, Partition: pk, Audience: aud, Coverage: CoverageComplete,
			Conflicts: []Conflict{}, InputDependencies: []string{"builds"}, EffectivePreferences: []Preference{},
			Entries: []RelationshipEntry{
				{Schema: SchemaVersion, ID: "rel-cp-deny", Counterparty: "peer-deny", AttributedRole: "reviewer", ScopeRef: pk, Preferences: []Preference{}, InteractionRefs: []Ref{}, DisclosureLabels: []string{}, Uncertainty: "low"},
				{Schema: SchemaVersion, ID: "rel-keep", Counterparty: "peer-keep", AttributedRole: "reviewer", ScopeRef: pk, Preferences: []Preference{}, InteractionRefs: []Ref{}, DisclosureLabels: []string{}, Uncertainty: "low"},
			},
		}

		revs := []RevocationRecord{
			{Schema: SchemaVersion, ID: "ir-1", Subject: subj, SourceID: "id-src", RecordID: "origin-rev", Revision: 1, RevokedAt: now},
			{Schema: SchemaVersion, ID: "ir-2", Subject: subj, SourceID: "id-src", RecordID: "charter-rev", Revision: 2, RevokedAt: now},
			{Schema: SchemaVersion, ID: "ir-3", Subject: subj, SourceID: "id-src", RecordID: "char-rev", Revision: 3, RevokedAt: now},
			{Schema: SchemaVersion, ID: "ir-4", Subject: subj, SourceID: "id-src", RecordID: "habit-rev", Revision: 4, RevokedAt: now},
			{Schema: SchemaVersion, ID: "ir-5", Subject: subj, SourceID: "id-src", RecordID: "adopt-rev", Revision: 5, RevokedAt: now},
			{Schema: SchemaVersion, ID: "ir-6", Subject: subj, SourceID: "id-src", RecordID: "ev-habit-rev", Revision: 6, RevokedAt: now},
			{Schema: SchemaVersion, ID: "ir-7", Subject: subj, SourceID: "int-src", RecordID: "link-nat-rev", Revision: 7, RevokedAt: now},
			{Schema: SchemaVersion, ID: "ir-8", Subject: subj, SourceID: "int-src", RecordID: "lref-rev", Revision: 8, RevokedAt: now},
		}
		wm := fmt.Sprintf("wm-%d", len(revs)+1)
		denied := []string{
			"origin-subj-denied", "habit-deny", "ev-habit-deny",
			"own-deny", "plan-deny", "duty-deny", "link-nat-deny", "owner-secret-deny", "lref-deny",
			"metric-deny", "peer-deny", "charter-deny", "char-deny",
		}

		for _, tc := range []struct {
			name        string
			origin      *Ref
			charter     Ref
			charID      string
			wantCharter bool
			wantChar    bool
		}{
			{"revoked_refs", ptrRef(rtRef("origin-rev", "r1", pk)), rtRef("charter-rev", "r1", pk), "char-rev", false, false},
			{"denied_and_foreign_origin", ptrRef(rtRef("origin-foreign", "r1", otherPK)), rtRef("charter-deny", "r1", pk), "char-deny", false, false},
			{"foreign_charter_scope", ptrRef(rtRef("origin-keep", "r1", pk)), rtRef("charter-foreign", "r1", otherPK), "char-keep", false, true},
			{"clean_controls", ptrRef(rtRef("origin-keep", "r1", pk)), rtRef("charter-keep", "r1", pk), "char-keep", true, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				store := newRTMemStore()
				idF := mkIdentity(tc.origin, tc.charter, tc.charID, pk)
				rtSeedGen(t, store, aud, rtSeedOpts{
					setHead: true, wm: wm, cfg: cfgA,
					facets: map[FacetKind]FacetPayload{
						FacetIdentity:      rtPayloadFromVal(t, FacetIdentity, subj, pk, idF, []string{"builds"}),
						FacetIntentions:    rtPayloadFromVal(t, FacetIntentions, subj, pk, intent, nil),
						FacetOperations:    rtPayloadFromVal(t, FacetOperations, subj, pk, opFacet, nil),
						FacetKnowledge:     rtPayloadFromVal(t, FacetKnowledge, subj, pk, know, []string{"builds"}),
						FacetRelationships: rtPayloadFromVal(t, FacetRelationships, subj, pk, rel, nil),
					},
				})
				for _, rv := range revs {
					_ = store.PutRevocation(ctx, rv)
				}
				reader, err := NewSelfReader(ReaderConfig{
					Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow,
				})
				if err != nil {
					t.Fatalf("NewSelfReader: %v", err)
				}
				defer func() { _ = reader.Close() }()
				host := rtHostState(aud, cfgA, "policy-1", "disc-1", wm, "hs-1")
				host.HistoricDisclosure = &HistoricDisclosureValidation{
					ValidatedForDisclosureRevision: "disc-1", ValidatedForRevocationWatermark: wm, DeniedRefs: denied,
				}
				ledger := rtLedger(aud, "L9", "hs-1")

				for _, prof := range []ReadingProfile{ReadingProfileIdentity, ReadingProfileWake, ReadingProfileTask, ReadingProfileRelationship} {
					bind := rtBinding(aud, prof, "g-1", "pin-1", "policy-1", "disc-1", wm, "L9", "hs-1", cfgA)
					prep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
					if err != nil {
						t.Fatalf("ReadPrepared(%s/%s): %v", tc.name, prof, err)
					}
					forbidden := []string{
						"origin-rev", "origin-foreign", "origin-subj-denied",
						"charter-rev", "charter-deny", "charter-foreign", "char-rev", "char-deny",
						"habit-rev", "secret-habit-rev", "adopt-hr", "habit-deny", "secret-habit-deny", "adopt-hd",
						"adopt-rev", "adopt-secret-foreign", "ev-habit-rev", "ev-habit-deny", "ev-habit-foreign",
						"own-deny", "plan-deny", "duty-deny", "task-2-leak",
						"link-nat-rev", "link-nat-deny", "link-owner-deny", "owner-secret-deny",
						"link-ref-rev", "lref-rev", "link-ref-deny", "lref-deny", "link-ref-foreign", "lref-foreign",
						"metric-deny", "c-foreign-method", "m-foreign", "rel-cp-deny", "peer-deny",
					}
					if !tc.wantChar {
						forbidden = append(forbidden, "identity:character")
					}
					if !tc.wantCharter {
						forbidden = append(forbidden, "identity:charter")
					}
					for _, bad := range forbidden {
						if bytes.Contains(prep.Canonical, []byte(bad)) {
							t.Fatalf("%s/%s: forbidden token %q leaked: %s", tc.name, prof, bad, prep.Canonical)
						}
					}
					if prof == ReadingProfileIdentity {
						for _, want := range []string{"identity:lineage", "habit-keep", "ev-habit-keep", "habit-haf-keep", "ev-haf-keep"} {
							if !bytes.Contains(prep.Canonical, []byte(want)) {
								t.Fatalf("%s/identity: missing %q: %s", tc.name, want, prep.Canonical)
							}
						}
						if tc.wantCharter && !bytes.Contains(prep.Canonical, []byte("charter-keep")) {
							t.Fatalf("%s/identity: missing clean charter-keep", tc.name)
						}
						if tc.wantChar && !bytes.Contains(prep.Canonical, []byte("char-keep")) {
							t.Fatalf("%s/identity: missing clean char-keep", tc.name)
						}
						if tc.wantCharter && !bytes.Contains(prep.Canonical, []byte("origin-keep")) {
							t.Fatalf("%s/identity: missing clean origin-keep", tc.name)
						}
					}
					if prof == ReadingProfileTask {
						for _, want := range []string{"obj-keep", "own-keep", "plan-keep", "link-keep", "lref-keep", "metric-keep"} {
							if !bytes.Contains(prep.Canonical, []byte(want)) {
								t.Fatalf("%s/task: missing %q: %s", tc.name, want, prep.Canonical)
							}
						}
					}
					if prof == ReadingProfileRelationship && !bytes.Contains(prep.Canonical, []byte("rel-keep")) {
						t.Fatalf("%s/relationship: missing rel-keep: %s", tc.name, prep.Canonical)
					}
				}
				// Investigation read on c-keep must not traverse foreign-scoped Contrary ref to c-target-peer.
				invBind := rtBinding(aud, ReadingProfileInvestigation, "g-1", "pin-1", "policy-1", "disc-1", wm, "L9", "hs-1", cfgA)
				invPrep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: invBind, ClaimID: "c-keep", HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
				if err != nil {
					t.Fatalf("investigation read c-keep: %v", err)
				}
				if bytes.Contains(invPrep.Canonical, []byte("c-target-peer")) {
					t.Fatalf("foreign contrary ref traversed in investigation: %s", invPrep.Canonical)
				}
			})
		}

		// Defense-in-depth: foreign Character.ScopeRef and HabitEntry.ScopeRef fail closed in ReadPrepared (IdentityFacet.Validate) and are withheld by emitIdentityItems.
		t.Run("foreign_character_and_habit_scope", func(t *testing.T) {
			foreignID := mkIdentity(nil, rtRef("charter-keep", "r1", pk), "char-foreign-secret", otherPK)
			foreignID.DevelopedHabits = append(foreignID.DevelopedHabits, HabitEntry{
				ID: "habit-foreign", Summary: "secret-habit-foreign", ScopeRef: otherPK, Stage: DevAdopted,
				AdoptionRef: ptrRef(rtRef("adopt-hf", "r1", otherPK)), EvidenceRefs: []Ref{rtRef("ev-hf", "r1", otherPK)},
			})
			col := &itemCollector{profile: string(ReadingProfileIdentity), subject: subj, partKey: pk}
			emitIdentityItems(col, &foreignID)
			for _, it := range append(slices.Clone(col.required), col.optional...) {
				if it.item.Key == "identity:character" || bytes.Contains(it.item.Payload, []byte("char-foreign-secret")) ||
					bytes.Contains(it.item.Payload, []byte("habit-foreign")) || bytes.Contains(it.item.Payload, []byte("secret-habit-foreign")) {
					t.Fatalf("emitIdentityItems leaked foreign identity record: %s %s", it.item.Key, it.item.Payload)
				}
			}
			for _, tc := range []struct {
				name string
				idF  IdentityFacet
			}{
				{"character_scope", mkIdentity(nil, rtRef("charter-keep", "r1", pk), "char-foreign-secret", otherPK)},
				{"habit_scope", func() IdentityFacet {
					f := mkIdentity(nil, rtRef("charter-keep", "r1", pk), "char-keep", pk)
					f.DevelopedHabits = append(f.DevelopedHabits, HabitEntry{
						ID: "habit-foreign", Summary: "secret-habit-foreign", ScopeRef: otherPK, Stage: DevAdopted,
						AdoptionRef: ptrRef(rtRef("adopt-hf", "r1", pk)), EvidenceRefs: []Ref{rtRef("ev-hf", "r1", pk)},
					})
					return f
				}()},
			} {
				store := newRTMemStore()
				rtSeedGen(t, store, aud, rtSeedOpts{
					setHead: true, wm: "wm-1", cfg: cfgA,
					facets: map[FacetKind]FacetPayload{FacetIdentity: rtPayloadFromVal(t, FacetIdentity, subj, pk, tc.idF, []string{"builds"})},
				})
				reader, err := NewSelfReader(ReaderConfig{Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow})
				if err != nil {
					t.Fatalf("NewSelfReader: %v", err)
				}
				host := rtHostState(aud, cfgA, "policy-1", "disc-1", "wm-1", "hs-1")
				ledger := rtLedger(aud, "L9", "hs-1")
				bind := rtBinding(aud, ReadingProfileIdentity, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfgA)
				prep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
				_ = reader.Close()
				if err == nil || len(prep.Canonical) != 0 {
					t.Fatalf("%s: expected fail-closed error with 0 bytes, got err=%v bytes=%d", tc.name, err, len(prep.Canonical))
				}
			}
		})
	})
}

func TestSelfReaderC10NativeTaskLinkAndOwedOwnerRefsScrub(t *testing.T) {
	ctx := t.Context()
	now := rtNow()
	cfgA := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}

	runIntentRead := func(
		t *testing.T, aud Audience, prof ReadingProfile, objs []IntentionEntry,
		revs []RevocationRecord, denied []string,
	) PreparedReading {
		t.Helper()
		subj, pk := aud.SubjectID(), aud.PartitionKey()
		wm := "wm-1"
		if len(revs) > 0 {
			wm = fmt.Sprintf("wm-%d", len(revs)+1)
		}
		intent := IntentionFacet{
			Schema: SchemaVersion, Subject: subj, Partition: pk, ConfigRef: cfgA,
			UnlinkedCount: 0, Coverage: []SourceCoverage{}, ObservedAt: now, Objectives: objs,
		}
		if err := intent.Validate(); err != nil {
			t.Fatalf("seed IntentionFacet.Validate: %v", err)
		}
		store := newRTMemStore()
		rtSeedGen(t, store, aud, rtSeedOpts{
			setHead: true, wm: wm, cfg: cfgA,
			facets: map[FacetKind]FacetPayload{
				FacetIntentions: rtPayloadFromVal(t, FacetIntentions, subj, pk, intent, nil),
			},
		})
		for _, rv := range revs {
			if err := store.PutRevocation(ctx, rv); err != nil {
				t.Fatalf("PutRevocation(%s): %v", rv.ID, err)
			}
		}
		reader, err := NewSelfReader(ReaderConfig{
			Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow,
		})
		if err != nil {
			t.Fatalf("NewSelfReader: %v", err)
		}
		defer func() { _ = reader.Close() }()
		host := rtHostState(aud, cfgA, "policy-1", "disc-1", wm, "hs-1")
		if len(denied) > 0 {
			host.HistoricDisclosure = &HistoricDisclosureValidation{
				ValidatedForDisclosureRevision: "disc-1", ValidatedForRevocationWatermark: wm, DeniedRefs: denied,
			}
		}
		ledger := rtLedger(aud, "L9", "hs-1")
		bind := rtBinding(aud, prof, "g-1", "pin-1", "policy-1", "disc-1", wm, "L9", "hs-1", cfgA)
		prep, err := reader.ReadPrepared(ctx, ReadRequest{
			Binding: bind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits(),
		})
		if err != nil {
			t.Fatalf("ReadPrepared(%s): %v", prof, err)
		}
		// Every emitted intention item must remain a valid IntentionEntry.
		for _, it := range append(slices.Clone(prep.Reading.Required), prep.Reading.Optional...) {
			if it.Facet != FacetIntentions {
				continue
			}
			var got IntentionEntry
			if err := DecodeStrictJSON(it.Payload, &got); err != nil {
				t.Fatalf("decode emitted intention item %s: %v", it.Key, err)
			}
			if err := got.Validate(); err != nil {
				t.Fatalf("emitted intention item %s violates IntentionEntry.Validate: %v (payload=%s)", it.Key, err, it.Payload)
			}
		}
		return prep
	}

	t.Run("task_A_paired_canonical_bytes_sibling_nectere_task_links", func(t *testing.T) {
		aud := rtAudience("task-1")
		pk := aud.PartitionKey()
		refT1 := rtRef("task-1-ref", "r1", pk)
		refT2 := rtRef("task-2-ref", "r1", pk)
		refGoal := rtRef("goal-1-ref", "r1", pk)

		ctrlObjs := []IntentionEntry{{
			Objective: Objective{
				Schema: SchemaVersion, ID: "obj-shared", Kind: ObjectiveAssigned, Reason: "deliver task-1",
				PrioritySource: "owner", OwnerRefs: []Ref{rtRef("own-1", "r1", pk)},
				PlanLinks: []string{}, TaskLinks: []string{"task-1"}, ScopeRef: pk,
			},
			Origin: OriginObserved, Owed: true, DutyStatus: "unlinked",
			Links: []SourceNativeLink{
				{Role: "goal", NativeID: "goal-1", Status: LinkStatusLinked, Ref: &refGoal},
				{Role: "nectere_task", NativeID: "task-1", Status: LinkStatusLinked, Ref: &refT1},
			},
		}}
		pertObjs := []IntentionEntry{{
			Objective: Objective{
				Schema: SchemaVersion, ID: "obj-shared", Kind: ObjectiveAssigned, Reason: "deliver task-1",
				PrioritySource: "owner", OwnerRefs: []Ref{rtRef("own-1", "r1", pk)},
				PlanLinks: []string{}, TaskLinks: []string{"task-1", "task-2"}, ScopeRef: pk,
			},
			Origin: OriginObserved, Owed: true, DutyStatus: "unlinked",
			Links: []SourceNativeLink{
				{Role: "goal", NativeID: "goal-1", Status: LinkStatusLinked, Ref: &refGoal},
				{Role: "nectere_task", NativeID: "task-1", Status: LinkStatusLinked, Ref: &refT1},
				{Role: "nectere_task", NativeID: "task-2", Status: LinkStatusUnlinked, Ref: nil},
				{Role: "nectere_task", NativeID: "task-2", Status: LinkStatusLinked, Ref: &refT2},
				{Role: "task", NativeID: "task-2", Status: LinkStatusUnlinked, Ref: nil},
				{Role: "nectere_task", NativeID: "", Status: LinkStatusUnlinked, Ref: nil},
			},
		}}

		for _, prof := range []ReadingProfile{ReadingProfileTask, ReadingProfileWake} {
			ctrl := runIntentRead(t, aud, prof, ctrlObjs, nil, nil)
			pert := runIntentRead(t, aud, prof, pertObjs, nil, nil)
			if !bytes.Equal(ctrl.Canonical, pert.Canonical) {
				t.Fatalf("%s: C10 canonical bytes diverged with sibling nectere_task link\nctrl=%s\npert=%s", prof, ctrl.Canonical, pert.Canonical)
			}
			for _, bad := range []string{"task-2", "task-2-ref"} {
				if bytes.Contains(pert.Canonical, []byte(bad)) {
					t.Fatalf("%s: sibling task token %q leaked: %s", prof, bad, pert.Canonical)
				}
			}
			for _, want := range []string{"obj-shared", "task-1", "goal-1"} {
				if !bytes.Contains(pert.Canonical, []byte(want)) {
					t.Fatalf("%s: expected visible token %q missing: %s", prof, want, pert.Canonical)
				}
			}
		}
	})

	t.Run("taskless_paired_canonical_bytes_sibling_nectere_task_links", func(t *testing.T) {
		aud := rtAudience("")
		pk := aud.PartitionKey()
		refT2 := rtRef("task-2-ref", "r1", pk)
		refGoal := rtRef("goal-1-ref", "r1", pk)

		mkObj := func(links []SourceNativeLink) []IntentionEntry {
			return []IntentionEntry{{
				Objective: Objective{
					Schema: SchemaVersion, ID: "obj-standing", Kind: ObjectiveStanding, Reason: "standing safety",
					PrioritySource: "owner", OwnerRefs: []Ref{rtRef("own-1", "r1", pk)},
					PlanLinks: []string{}, TaskLinks: []string{}, ScopeRef: pk,
				},
				Origin: OriginObserved, Owed: false, DutyStatus: "unlinked", Links: links,
			}}
		}
		ctrlClean := mkObj([]SourceNativeLink{
			{Role: "goal", NativeID: "goal-1", Status: LinkStatusLinked, Ref: &refGoal},
		})
		ctrlPlaceholder := mkObj([]SourceNativeLink{
			{Role: "goal", NativeID: "goal-1", Status: LinkStatusLinked, Ref: &refGoal},
			{Role: "nectere_task", NativeID: "", Status: LinkStatusUnlinked, Ref: nil},
		})
		pertSibling := mkObj([]SourceNativeLink{
			{Role: "goal", NativeID: "goal-1", Status: LinkStatusLinked, Ref: &refGoal},
			{Role: "nectere_task", NativeID: "task-2", Status: LinkStatusUnlinked, Ref: nil},
			{Role: "nectere_task", NativeID: "task-2", Status: LinkStatusLinked, Ref: &refT2},
			{Role: "task", NativeID: "task-2", Status: LinkStatusUnlinked, Ref: nil},
		})

		for _, prof := range []ReadingProfile{ReadingProfileWake, ReadingProfileIdentity} {
			c1 := runIntentRead(t, aud, prof, ctrlClean, nil, nil)
			c2 := runIntentRead(t, aud, prof, ctrlPlaceholder, nil, nil)
			p := runIntentRead(t, aud, prof, pertSibling, nil, nil)
			if !bytes.Equal(c1.Canonical, c2.Canonical) {
				t.Fatalf("%s: taskless placeholder diverged from clean control\nc1=%s\nc2=%s", prof, c1.Canonical, c2.Canonical)
			}
			if !bytes.Equal(c1.Canonical, p.Canonical) {
				t.Fatalf("%s: taskless C10 canonical bytes diverged with sibling nectere_task link\nctrl=%s\npert=%s", prof, c1.Canonical, p.Canonical)
			}
			for _, bad := range []string{"task-2", "task-2-ref", "nectere_task"} {
				if bytes.Contains(p.Canonical, []byte(bad)) {
					t.Fatalf("%s: taskless reading leaked %q: %s", prof, bad, p.Canonical)
				}
			}
			if prof == ReadingProfileWake {
				for _, want := range []string{"obj-standing", "goal-1"} {
					if !bytes.Contains(p.Canonical, []byte(want)) {
						t.Fatalf("wake: expected visible token %q missing: %s", want, p.Canonical)
					}
				}
			}
		}
	})

	t.Run("owed_entries_rechecked_after_owner_refs_and_duty_scrub", func(t *testing.T) {
		aud := rtAudience("task-1")
		subj, pk := aud.SubjectID(), aud.PartitionKey()
		otherPK := Audience{
			Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal,
			Conversation: "beta", Purpose: aud.Purpose, Task: aud.Task,
		}.PartitionKey()

		revs := []RevocationRecord{
			{Schema: SchemaVersion, ID: "rv-own-1", Subject: subj, SourceID: "intent-src", RecordID: "own-rev", Revision: 1, RevokedAt: now},
			{Schema: SchemaVersion, ID: "rv-duty-1", Subject: subj, SourceID: "intent-src", RecordID: "duty-rev", Revision: 2, RevokedAt: now},
		}
		denied := []string{"own-deny"}

		perturbedObjs := []IntentionEntry{
			{
				// All OwnerRefs revoked, DutyStatus != "open" -> independent proof gone, must be withheld.
				Objective: Objective{
					Schema: SchemaVersion, ID: "obj-owed-rev-owner", Kind: ObjectiveAssigned, Reason: "revoked owner proof",
					PrioritySource: "owner", OwnerRefs: []Ref{rtRef("own-rev", "r1", pk)},
					PlanLinks: []string{}, TaskLinks: []string{"task-1"}, ScopeRef: pk,
				},
				Origin: OriginObserved, Owed: true, DutyStatus: "unlinked", Links: []SourceNativeLink{},
			},
			{
				// All OwnerRefs denied AND DutyID revoked -> DutyStatus downgraded from "open", must be withheld.
				Objective: Objective{
					Schema: SchemaVersion, ID: "obj-owed-deny-owner-and-duty", Kind: ObjectiveAssigned, Reason: "revoked duty and denied owner",
					PrioritySource: "owner", OwnerRefs: []Ref{rtRef("own-deny", "r1", pk)},
					PlanLinks: []string{}, TaskLinks: []string{"task-1"}, DutyID: "duty-rev", ScopeRef: pk,
				},
				Origin: OriginObserved, Owed: true, DutyStatus: "open",
				Links: []SourceNativeLink{{Role: "duty", NativeID: "duty-rev", Status: LinkStatusLinked}},
			},
			{
				// Sole OwnerRef belongs to another partition -> scrubbed to empty, must be withheld.
				Objective: Objective{
					Schema: SchemaVersion, ID: "obj-owed-foreign-owner", Kind: ObjectiveAssigned, Reason: "foreign owner proof",
					PrioritySource: "owner", OwnerRefs: []Ref{rtRef("own-foreign", "r1", otherPK)},
					PlanLinks: []string{}, TaskLinks: []string{"task-1"}, ScopeRef: pk,
				},
				Origin: OriginObserved, Owed: true, DutyStatus: "closed_by_owner", Links: []SourceNativeLink{},
			},
			{
				// OwnerRef denied, but unrevoked open live duty survives -> valid owed entry per intention.go:165-167.
				Objective: Objective{
					Schema: SchemaVersion, ID: "obj-owed-live-duty", Kind: ObjectiveAssigned, Reason: "backed by open live duty",
					PrioritySource: "owner", OwnerRefs: []Ref{rtRef("own-deny", "r1", pk)},
					PlanLinks: []string{}, TaskLinks: []string{"task-1"}, DutyID: "duty-live", ScopeRef: pk,
				},
				Origin: OriginObserved, Owed: true, DutyStatus: "open",
				Links: []SourceNativeLink{{Role: "duty", NativeID: "duty-live", Status: LinkStatusLinked}},
			},
		}

		controlObjs := []IntentionEntry{{
			Objective: Objective{
				Schema: SchemaVersion, ID: "obj-owed-live-duty", Kind: ObjectiveAssigned, Reason: "backed by open live duty",
				PrioritySource: "owner", OwnerRefs: []Ref{},
				PlanLinks: []string{}, TaskLinks: []string{"task-1"}, DutyID: "duty-live", ScopeRef: pk,
			},
			Origin: OriginObserved, Owed: true, DutyStatus: "open",
			Links: []SourceNativeLink{{Role: "duty", NativeID: "duty-live", Status: LinkStatusLinked}},
		}}

		for _, prof := range []ReadingProfile{ReadingProfileTask, ReadingProfileWake} {
			pert := runIntentRead(t, aud, prof, perturbedObjs, revs, denied)
			ctrl := runIntentRead(t, aud, prof, controlObjs, revs, denied)
			if !bytes.Equal(ctrl.Canonical, pert.Canonical) {
				t.Fatalf("%s: scrubbed owed entries diverged from control world\nctrl=%s\npert=%s", prof, ctrl.Canonical, pert.Canonical)
			}
			for _, bad := range []string{
				"obj-owed-rev-owner", "obj-owed-deny-owner-and-duty", "obj-owed-foreign-owner",
				"own-rev", "own-deny", "own-foreign", "duty-rev",
			} {
				if bytes.Contains(pert.Canonical, []byte(bad)) {
					t.Fatalf("%s: scrubbed owed token %q leaked: %s", prof, bad, pert.Canonical)
				}
			}
			for _, want := range []string{"intent:obj:obj-owed-live-duty", "objective_owed", "duty-live"} {
				if !bytes.Contains(pert.Canonical, []byte(want)) {
					t.Fatalf("%s: surviving open-duty owed entry missing %q: %s", prof, want, pert.Canonical)
				}
			}
		}
	})
	t.Run("source_revoked_link_owner_and_transitive_claim_method_revocation", func(t *testing.T) {
		aud := rtAudience("task-1")
		subj, pk := aud.SubjectID(), aud.PartitionKey()
		revs := []RevocationRecord{
			{Schema: SchemaVersion, ID: "rv-src-owner", Subject: subj, SourceID: "revoked-owner-src", Revision: 1, RevokedAt: now},
			{Schema: SchemaVersion, ID: "rv-method", Subject: subj, SourceID: "builds", RecordID: "method-rev", Revision: 2, RevokedAt: now},
		}
		wm := "wm-3"
		objs := []IntentionEntry{{
			Objective: Objective{
				Schema: SchemaVersion, ID: "obj-src-owner", Kind: ObjectiveStanding, Reason: "clean standing",
				PrioritySource: "owner", OwnerRefs: []Ref{rtRef("own-1", "r1", pk)},
				PlanLinks: []string{}, TaskLinks: []string{"task-1"}, ScopeRef: pk,
			},
			Origin: OriginObserved, DutyStatus: "unlinked",
			Links: []SourceNativeLink{
				{Role: "goal", NativeID: "goal-secret-owner", Status: LinkStatusLinked, Owner: "revoked-owner-src"},
				{Role: "goal", NativeID: "goal-keep", Status: LinkStatusLinked, Owner: "live-owner-src"},
			},
		}}
		prep := runIntentRead(t, aud, ReadingProfileTask, objs, revs[:1], nil)
		for _, bad := range []string{"goal-secret-owner", "revoked-owner-src"} {
			if bytes.Contains(prep.Canonical, []byte(bad)) {
				t.Fatalf("source-revoked link owner token %q leaked: %s", bad, prep.Canonical)
			}
		}
		if !bytes.Contains(prep.Canonical, []byte("goal-keep")) {
			t.Fatalf("expected goal-keep missing: %s", prep.Canonical)
		}

		// Transitive claim withholding when upstream claim's MethodRef is revoked.
		cBase := rtMakeClaim(aud, "c-base", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"v":1}`, nil)
		cBase.MethodRef = ptrRef(rtRef("method-rev", "r1", pk))
		cDep := rtMakeClaim(aud, "c-dep", "r1", OriginInferred, FindingSupported, CurrencyCurrent, `{"v":2}`, nil)
		cDep.DependsOn = []Ref{rtRef("c-base", "r1", pk)}
		cClean := rtMakeClaim(aud, "c-clean", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"v":3}`, nil)
		know := KnowledgeFacet{
			Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
			ConfigRef: cfgA, AsOf: now, Claims: []Claim{cBase, cDep, cClean},
			Edges: []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
		}
		store := newRTMemStore()
		rtSeedGen(t, store, aud, rtSeedOpts{
			setHead: true, wm: wm, cfg: cfgA,
			facets: map[FacetKind]FacetPayload{FacetKnowledge: rtPayloadFromVal(t, FacetKnowledge, subj, pk, know, nil)},
		})
		for _, rv := range revs {
			_ = store.PutRevocation(ctx, rv)
		}
		reader, err := NewSelfReader(ReaderConfig{
			Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow,
		})
		if err != nil {
			t.Fatalf("NewSelfReader: %v", err)
		}
		defer func() { _ = reader.Close() }()
		host := rtHostState(aud, cfgA, "policy-1", "disc-1", wm, "hs-1")
		ledger := rtLedger(aud, "L9", "hs-1")
		bind := rtBinding(aud, ReadingProfileWake, "g-1", "pin-1", "policy-1", "disc-1", wm, "L9", "hs-1", cfgA)
		kPrep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
		if err != nil {
			t.Fatalf("ReadPrepared knowledge: %v", err)
		}
		for _, bad := range []string{"c-base", "c-dep", "method-rev"} {
			if bytes.Contains(kPrep.Canonical, []byte(bad)) {
				t.Fatalf("revoked/dependent claim token %q leaked: %s", bad, kPrep.Canonical)
			}
		}
		if !bytes.Contains(kPrep.Canonical, []byte("c-clean")) {
			t.Fatalf("expected c-clean missing: %s", kPrep.Canonical)
		}
	})
	t.Run("duty_and_plan_link_owner_or_ref_block_clears_objective_fields_and_withholds_owed", func(t *testing.T) {
		aud := rtAudience("task-1")
		subj, pk := aud.SubjectID(), aud.PartitionKey()
		otherPK := Audience{
			Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal,
			Conversation: "beta", Purpose: aud.Purpose, Task: aud.Task,
		}.PartitionKey()
		revs := []RevocationRecord{
			{Schema: SchemaVersion, ID: "rv-owner-src", Subject: subj, SourceID: "revoked-owner-src", Revision: 1, RevokedAt: now},
		}
		denied := []string{"own-deny"}
		foreignRef := rtRef("foreign-ref-1", "r1", otherPK)
		keepPlanRef := rtRef("plan-keep-ref", "r1", pk)

		perturbedObjs := []IntentionEntry{
			{
				// DutyID itself is NOT in revs/denied, but matching Role=="duty" link has revoked Owner.
				Objective: Objective{
					Schema: SchemaVersion, ID: "obj-owed-duty-owner-rev", Kind: ObjectiveAssigned, Reason: "duty blocked via owner",
					PrioritySource: "owner", OwnerRefs: []Ref{rtRef("own-deny", "r1", pk)},
					PlanLinks: []string{}, TaskLinks: []string{"task-1"}, DutyID: "duty-owner-rev", ScopeRef: pk,
				},
				Origin: OriginObserved, Owed: true, DutyStatus: "open",
				Links: []SourceNativeLink{
					{Role: "duty", NativeID: "duty-owner-rev", Status: LinkStatusLinked, Owner: "revoked-owner-src"},
				},
			},
			{
				// DutyID itself is NOT in revs/denied, but matching Role=="duty" link has foreign ScopeRef.
				Objective: Objective{
					Schema: SchemaVersion, ID: "obj-owed-duty-foreign-ref", Kind: ObjectiveAssigned, Reason: "duty blocked via foreign ref",
					PrioritySource: "owner", OwnerRefs: []Ref{rtRef("own-deny", "r1", pk)},
					PlanLinks: []string{}, TaskLinks: []string{"task-1"}, DutyID: "duty-foreign-ref", ScopeRef: pk,
				},
				Origin: OriginObserved, Owed: true, DutyStatus: "open",
				Links: []SourceNativeLink{
					{Role: "duty", NativeID: "duty-foreign-ref", Status: LinkStatusLinked, Ref: &foreignRef},
				},
			},
			{
				// Distinct live DutyID must NOT be cleared by an unrelated secondary blocked duty link,
				// while Owner/Ref-blocked Role=="plan" links scrub matching PlanLinks.
				Objective: Objective{
					Schema: SchemaVersion, ID: "obj-owed-live-duty-and-plans", Kind: ObjectiveAssigned, Reason: "surviving duty with scrubbed plans",
					PrioritySource: "owner", OwnerRefs: []Ref{rtRef("own-deny", "r1", pk)},
					PlanLinks: []string{"plan-keep", "plan-owner-rev", "plan-foreign-ref"},
					TaskLinks: []string{"task-1"}, DutyID: "duty-live", ScopeRef: pk,
				},
				Origin: OriginObserved, Owed: true, DutyStatus: "open",
				Links: []SourceNativeLink{
					{Role: "duty", NativeID: "duty-live", Status: LinkStatusLinked},
					{Role: "duty", NativeID: "duty-side-blocked", Status: LinkStatusLinked, Owner: "revoked-owner-src"},
					{Role: "plan", NativeID: "plan-keep", Status: LinkStatusLinked, Ref: &keepPlanRef},
					{Role: "plan", NativeID: "plan-owner-rev", Status: LinkStatusLinked, Owner: "revoked-owner-src"},
					{Role: "plan", NativeID: "plan-foreign-ref", Status: LinkStatusLinked, Ref: &foreignRef},
				},
			},
		}

		controlObjs := []IntentionEntry{{
			Objective: Objective{
				Schema: SchemaVersion, ID: "obj-owed-live-duty-and-plans", Kind: ObjectiveAssigned, Reason: "surviving duty with scrubbed plans",
				PrioritySource: "owner", OwnerRefs: []Ref{},
				PlanLinks: []string{"plan-keep"},
				TaskLinks: []string{"task-1"}, DutyID: "duty-live", ScopeRef: pk,
			},
			Origin: OriginObserved, Owed: true, DutyStatus: "open",
			Links: []SourceNativeLink{
				{Role: "duty", NativeID: "duty-live", Status: LinkStatusLinked},
				{Role: "plan", NativeID: "plan-keep", Status: LinkStatusLinked, Ref: &keepPlanRef},
			},
		}}

		for _, prof := range []ReadingProfile{ReadingProfileTask, ReadingProfileWake} {
			pert := runIntentRead(t, aud, prof, perturbedObjs, revs, denied)
			ctrl := runIntentRead(t, aud, prof, controlObjs, revs, denied)
			if !bytes.Equal(ctrl.Canonical, pert.Canonical) {
				t.Fatalf("%s: owner/ref-blocked duty & plan scrubbing diverged from control\nctrl=%s\npert=%s", prof, ctrl.Canonical, pert.Canonical)
			}
			for _, bad := range []string{
				"obj-owed-duty-owner-rev", "duty-owner-rev",
				"obj-owed-duty-foreign-ref", "duty-foreign-ref",
				"duty-side-blocked", "plan-owner-rev", "plan-foreign-ref",
				"revoked-owner-src", "foreign-ref-1", "own-deny",
			} {
				if bytes.Contains(pert.Canonical, []byte(bad)) {
					t.Fatalf("%s: blocked token %q leaked: %s", prof, bad, pert.Canonical)
				}
			}
			for _, want := range []string{"intent:obj:obj-owed-live-duty-and-plans", "objective_owed", "duty-live", "plan-keep"} {
				if !bytes.Contains(pert.Canonical, []byte(want)) {
					t.Fatalf("%s: expected surviving token %q missing: %s", prof, want, pert.Canonical)
				}
			}
		}
	})

	t.Run("knowledge_supersedes_and_contrary_omit_transitively_dropped_predecessor", func(t *testing.T) {
		aud := rtAudience("task-1")
		subj, pk := aud.SubjectID(), aud.PartitionKey()
		revs := []RevocationRecord{
			{Schema: SchemaVersion, ID: "rv-method-sup", Subject: subj, SourceID: "builds", RecordID: "method-rev", Revision: 1, RevokedAt: now},
		}
		wm := "wm-2"

		readKnowledge := func(t *testing.T, claims []Claim, knowConflicts, genConflicts []Conflict, prof ReadingProfile, claimID string) PreparedReading {
			t.Helper()
			if knowConflicts == nil {
				knowConflicts = []Conflict{}
			}
			know := KnowledgeFacet{
				Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
				ConfigRef: cfgA, AsOf: now, Claims: claims,
				Edges: []ClaimEdge{}, Conflicts: knowConflicts, Coverage: []SourceCoverage{},
			}
			store := newRTMemStore()
			rtSeedGen(t, store, aud, rtSeedOpts{
				setHead: true, wm: wm, cfg: cfgA, conflicts: genConflicts,
				facets: map[FacetKind]FacetPayload{FacetKnowledge: rtPayloadFromVal(t, FacetKnowledge, subj, pk, know, nil)},
			})
			for _, rv := range revs {
				if err := store.PutRevocation(ctx, rv); err != nil {
					t.Fatalf("PutRevocation: %v", err)
				}
			}
			reader, err := NewSelfReader(ReaderConfig{
				Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow,
			})
			if err != nil {
				t.Fatalf("NewSelfReader: %v", err)
			}
			defer func() { _ = reader.Close() }()
			host := rtHostState(aud, cfgA, "policy-1", "disc-1", wm, "hs-1")
			ledger := rtLedger(aud, "L9", "hs-1")
			bind := rtBinding(aud, prof, "g-1", "pin-1", "policy-1", "disc-1", wm, "L9", "hs-1", cfgA)
			prep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, ClaimID: claimID, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
			if err != nil {
				t.Fatalf("ReadPrepared(%s, %q): %v", prof, claimID, err)
			}
			return prep
		}

		// c-root has revoked MethodRef; c-pred depends on c-root (dropped transitively, NOT directly in col.refBlocked).
		// c-next supersedes c-pred; c-other cites c-pred as Contrary.
		cRoot := rtMakeClaim(aud, "c-root", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"v":0}`, nil)
		cRoot.MethodRef = ptrRef(rtRef("method-rev", "r1", pk))
		cPred := rtMakeClaim(aud, "c-pred", "r1", OriginInferred, FindingSupported, CurrencySuperseded, `{"v":1}`, nil)
		cPred.DependsOn = []Ref{rtRef("c-root", "r1", pk)}
		predRef := rtRef("c-pred", "r1", pk)
		otherRef := rtRef("c-other", "r1", pk)
		extRef := rtRef("ext-unrelated", "r1", pk)
		cNext := rtMakeClaim(aud, "c-next", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"v":2}`, &predRef)
		cOther := rtMakeClaim(aud, "c-other", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"v":3}`, nil)
		cOther.Contrary = []Ref{predRef}

		cNextClean := rtMakeClaim(aud, "c-next", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"v":2}`, nil)
		cOtherClean := rtMakeClaim(aud, "c-other", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"v":3}`, nil)

		pertWake := readKnowledge(t, []Claim{cRoot, cPred, cNext, cOther}, nil, nil, ReadingProfileWake, "")
		ctrlWake := readKnowledge(t, []Claim{cNextClean, cOtherClean}, nil, nil, ReadingProfileWake, "")
		if !bytes.Equal(ctrlWake.Canonical, pertWake.Canonical) {
			t.Fatalf("wake: superseded/contrary transitively-dropped predecessor diverged from absent world\nctrl=%s\npert=%s", ctrlWake.Canonical, pertWake.Canonical)
		}
		for _, bad := range []string{"c-root", "c-pred", "method-rev", "supersedes", "claim_correction"} {
			if bytes.Contains(pertWake.Canonical, []byte(bad)) {
				t.Fatalf("wake: dropped predecessor token %q leaked: %s", bad, pertWake.Canonical)
			}
		}
		for _, want := range []string{"c-next", "c-other"} {
			if !bytes.Contains(pertWake.Canonical, []byte(want)) {
				t.Fatalf("wake: surviving claim %q missing: %s", want, pertWake.Canonical)
			}
		}

		for _, targetID := range []string{"c-next", "c-other"} {
			pertInv := readKnowledge(t, []Claim{cRoot, cPred, cNext, cOther}, nil, nil, ReadingProfileInvestigation, targetID)
			ctrlInv := readKnowledge(t, []Claim{cNextClean, cOtherClean}, nil, nil, ReadingProfileInvestigation, targetID)
			if !bytes.Equal(ctrlInv.Canonical, pertInv.Canonical) {
				t.Fatalf("investigation(%s): diverged from absent world\nctrl=%s\npert=%s", targetID, ctrlInv.Canonical, pertInv.Canonical)
			}
			for _, bad := range []string{"c-root", "c-pred", "method-rev", "supersedes"} {
				if bytes.Contains(pertInv.Canonical, []byte(bad)) {
					t.Fatalf("investigation(%s): dropped predecessor token %q leaked: %s", targetID, bad, pertInv.Canonical)
				}
			}
		}

		// Blocking knowledge and generation conflicts referencing transitively-dropped c-pred:
		// 1) Mixed [c-pred, c-other] narrows to [c-other] (preserving unrelated ext-unrelated too).
		// 2) All-dropped [c-pred] is withheld completely (identical to absent conflict).
		pertKnowConflicts := []Conflict{
			{ID: "cf-know-mixed", Facet: FacetKnowledge, Kind: "claim_conflict", SourceID: "builds", Blocking: true, Refs: []Ref{predRef, otherRef}, Reason: "mixed conflict"},
			{ID: "cf-know-all-dropped", Facet: FacetKnowledge, Kind: "claim_conflict", SourceID: "builds", Blocking: true, Refs: []Ref{predRef}, Reason: "dropped-only secret"},
		}
		ctrlKnowConflicts := []Conflict{
			{ID: "cf-know-mixed", Facet: FacetKnowledge, Kind: "claim_conflict", SourceID: "builds", Blocking: true, Refs: []Ref{otherRef}, Reason: "mixed conflict"},
		}
		pertGenConflicts := []Conflict{
			{ID: "cf-gen-mixed", Facet: FacetOperations, Kind: "gen_conflict", SourceID: "builds", Blocking: true, Refs: []Ref{predRef, otherRef, extRef}, Reason: "gen mixed"},
			{ID: "cf-gen-all-dropped", Facet: FacetOperations, Kind: "gen_conflict", SourceID: "builds", Blocking: true, Refs: []Ref{predRef}, Reason: "gen dropped-only secret"},
			{ID: "cf-gen-ext-only", Facet: FacetOperations, Kind: "gen_conflict", SourceID: "builds", Blocking: true, Refs: []Ref{extRef}, Reason: "unrelated ref preserved"},
		}
		ctrlGenConflicts := []Conflict{
			{ID: "cf-gen-mixed", Facet: FacetOperations, Kind: "gen_conflict", SourceID: "builds", Blocking: true, Refs: []Ref{otherRef, extRef}, Reason: "gen mixed"},
			{ID: "cf-gen-ext-only", Facet: FacetOperations, Kind: "gen_conflict", SourceID: "builds", Blocking: true, Refs: []Ref{extRef}, Reason: "unrelated ref preserved"},
		}
		for _, tc := range []struct {
			name    string
			prof    ReadingProfile
			claimID string
		}{
			{"wake", ReadingProfileWake, ""},
			{"investigation_next", ReadingProfileInvestigation, "c-next"},
			{"investigation_other", ReadingProfileInvestigation, "c-other"},
		} {
			pert := readKnowledge(t, []Claim{cRoot, cPred, cNext, cOther}, pertKnowConflicts, pertGenConflicts, tc.prof, tc.claimID)
			ctrl := readKnowledge(t, []Claim{cNextClean, cOtherClean}, ctrlKnowConflicts, ctrlGenConflicts, tc.prof, tc.claimID)
			if !bytes.Equal(ctrl.Canonical, pert.Canonical) {
				t.Fatalf("%s: conflict ref scrubbing diverged from control world\nctrl=%s\npert=%s", tc.name, ctrl.Canonical, pert.Canonical)
			}
			for _, bad := range []string{"c-root", "c-pred", "method-rev", "cf-know-all-dropped", "dropped-only secret", "cf-gen-all-dropped", "gen dropped-only secret"} {
				if bytes.Contains(pert.Canonical, []byte(bad)) {
					t.Fatalf("%s: dropped conflict token %q leaked: %s", tc.name, bad, pert.Canonical)
				}
			}
			for _, want := range []string{"cf-know-mixed", "cf-gen-mixed", "cf-gen-ext-only", "c-other", "ext-unrelated"} {
				if !bytes.Contains(pert.Canonical, []byte(want)) {
					t.Fatalf("%s: expected surviving conflict/ref token %q missing: %s", tc.name, want, pert.Canonical)
				}
			}
		}
	})

	t.Run("capability_fallback_scrubs_unkeyed_aggregate_blocked_method_cohort", func(t *testing.T) {
		aud := rtAudience("task-1")
		subj, pk := aud.SubjectID(), aud.PartitionKey()
		capFacet := CapabilityFacet{
			Schema: SchemaVersion, Domain: DomainCapabilitiesFacet, Subject: subj, Partition: pk,
			PolicyRevision: "policy-1", ConfigRef: cfgA, AsOf: now,
			Context: ApplicabilityContext{
				WorkloadDefinition: "wl", ModelProfile: cfgA.ID, PolicyProfile: "policy-1",
				ToolProfile: "tools-1", Environment: "env-1", EvaluationMethod: "eval-keep", Population: "pop",
			},
			Dependencies: []CapabilityDependency{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
			Entries: []CapabilityEntry{{
				Capability: "cap-main", SourceIDs: []string{"cap-src"},
				Reading:            NewCapabilityReading("cap-main", now),
				HistoricalProfiles: []CompetenceProfile{},
				Limitations:        []LimitationEntry{},
				Fallbacks: []FallbackOption{
					{ID: "fb-bad-unkeyed", ForCapability: "cap-main", FallbackCapability: "cap-fb-bad", Condition: "c", Priority: 1, RequiredComponents: []string{"coh-unkeyed-method-rev"}},
					{ID: "fb-keep", ForCapability: "cap-main", FallbackCapability: "cap-fb-keep", Condition: "c", Priority: 2, RequiredComponents: []string{"comp-keep"}},
				},
				UnkeyedAggregates: []UnkeyedAggregate{{
					CohortID: "coh-unkeyed-method-rev",
					Key: CompetenceKey{
						Capability: "cap-main", WorkloadDefinition: "wl", ModelProfile: cfgA.ID,
						PolicyProfile: "policy-1", ToolProfile: "tools-1", Environment: "env-1",
						EvaluationMethod: "eval-method-rev", Population: "pop",
					},
					Counts:          CompetenceCounts{Eligible: 5, Pass: 4, Fail: 1},
					SamplingWindow:  "w1",
					Provenance:      "external-eval",
					ObservedAt:      now,
					CoverageWarning: "unkeyed cohort",
				}},
				RateSummaries: []CompetenceRateSummary{},
				Compatibility: []CompatibilityVerdict{},
			}},
		}
		store := newRTMemStore()
		rtSeedGen(t, store, aud, rtSeedOpts{
			setHead: true, wm: "wm-2", cfg: cfgA,
			facets: map[FacetKind]FacetPayload{FacetCapabilities: rtPayloadFromVal(t, FacetCapabilities, subj, pk, capFacet, nil)},
		})
		_ = store.PutRevocation(ctx, RevocationRecord{
			Schema: SchemaVersion, ID: "rv-eval-m", Subject: subj, SourceID: "cap-src", RecordID: "eval-method-rev", Revision: 1, RevokedAt: now,
		})
		reader, err := NewSelfReader(ReaderConfig{
			Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow,
		})
		if err != nil {
			t.Fatalf("NewSelfReader: %v", err)
		}
		defer func() { _ = reader.Close() }()
		host := rtHostState(aud, cfgA, "policy-1", "disc-1", "wm-2", "hs-1")
		ledger := rtLedger(aud, "L9", "hs-1")
		bind := rtBinding(aud, ReadingProfileTask, "g-1", "pin-1", "policy-1", "disc-1", "wm-2", "L9", "hs-1", cfgA)
		prep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
		if err != nil {
			t.Fatalf("ReadPrepared: %v", err)
		}
		for _, bad := range []string{"fb-bad-unkeyed", "cap-fb-bad", "coh-unkeyed-method-rev", "eval-method-rev"} {
			if bytes.Contains(prep.Canonical, []byte(bad)) {
				t.Fatalf("blocked unkeyed-cohort fallback token %q leaked: %s", bad, prep.Canonical)
			}
		}
		if !bytes.Contains(prep.Canonical, []byte("fb-keep")) {
			t.Fatalf("expected fb-keep missing: %s", prep.Canonical)
		}
	})
	t.Run("owed_owner_refs_and_link_ref_scrub_transitively_dropped_claim", func(t *testing.T) {
		aud := rtAudience("task-1")
		subj, pk := aud.SubjectID(), aud.PartitionKey()
		revs := []RevocationRecord{
			{Schema: SchemaVersion, ID: "rv-method-owed", Subject: subj, SourceID: "builds", RecordID: "method-rev", Revision: 1, RevokedAt: now},
		}
		wm := "wm-2"

		cRoot := rtMakeClaim(aud, "c-root", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"v":0}`, nil)
		cRoot.MethodRef = ptrRef(rtRef("method-rev", "r1", pk))
		cPred := rtMakeClaim(aud, "c-pred", "r1", OriginInferred, FindingSupported, CurrencySuperseded, `{"v":1}`, nil)
		cPred.DependsOn = []Ref{rtRef("c-root", "r1", pk)}
		cClean := rtMakeClaim(aud, "c-clean", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"v":2}`, nil)

		predRef := rtRef("c-pred", "r1", pk)
		ownKeepRef := rtRef("own-keep", "r1", pk)
		goalKeepRef := rtRef("goal-keep-ref", "r1", pk)

		readCombined := func(t *testing.T, claims []Claim, objs []IntentionEntry, prof ReadingProfile) PreparedReading {
			t.Helper()
			if objs == nil {
				objs = []IntentionEntry{}
			}
			know := KnowledgeFacet{
				Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
				ConfigRef: cfgA, AsOf: now, Claims: claims,
				Edges: []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
			}
			intent := IntentionFacet{
				Schema: SchemaVersion, Subject: subj, Partition: pk, ConfigRef: cfgA,
				UnlinkedCount: 0, Coverage: []SourceCoverage{}, ObservedAt: now, Objectives: objs,
			}
			if err := intent.Validate(); err != nil {
				t.Fatalf("seed IntentionFacet.Validate: %v", err)
			}
			store := newRTMemStore()
			rtSeedGen(t, store, aud, rtSeedOpts{
				setHead: true, wm: wm, cfg: cfgA,
				facets: map[FacetKind]FacetPayload{
					FacetKnowledge:  rtPayloadFromVal(t, FacetKnowledge, subj, pk, know, nil),
					FacetIntentions: rtPayloadFromVal(t, FacetIntentions, subj, pk, intent, nil),
				},
			})
			for _, rv := range revs {
				if err := store.PutRevocation(ctx, rv); err != nil {
					t.Fatalf("PutRevocation: %v", err)
				}
			}
			reader, err := NewSelfReader(ReaderConfig{
				Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow,
			})
			if err != nil {
				t.Fatalf("NewSelfReader: %v", err)
			}
			defer func() { _ = reader.Close() }()
			host := rtHostState(aud, cfgA, "policy-1", "disc-1", wm, "hs-1")
			ledger := rtLedger(aud, "L9", "hs-1")
			bind := rtBinding(aud, prof, "g-1", "pin-1", "policy-1", "disc-1", wm, "L9", "hs-1", cfgA)
			prep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
			if err != nil {
				t.Fatalf("ReadPrepared(%s): %v", prof, err)
			}
			return prep
		}

		// Case 1: Sole OwnerRef is transitively dropped c-pred (DutyStatus unlinked, no direct denial on c-pred).
		// Must be withheld completely (identical canonical bytes to absent objective).
		soleDroppedObj := []IntentionEntry{{
			Objective: Objective{
				Schema: SchemaVersion, ID: "obj-owed-dropped-sole", Kind: ObjectiveAssigned, Reason: "owed solely via c-pred",
				PrioritySource: "owner", OwnerRefs: []Ref{predRef},
				PlanLinks: []string{}, TaskLinks: []string{"task-1"}, ScopeRef: pk,
			},
			Origin: OriginObserved, Owed: true, DutyStatus: "unlinked", Links: []SourceNativeLink{},
		}}
		for _, prof := range []ReadingProfile{ReadingProfileWake, ReadingProfileTask} {
			pert := readCombined(t, []Claim{cRoot, cPred, cClean}, soleDroppedObj, prof)
			ctrl := readCombined(t, []Claim{cClean}, nil, prof)
			if !bytes.Equal(ctrl.Canonical, pert.Canonical) {
				t.Fatalf("%s sole-dropped-owner: diverged from absent control\nctrl=%s\npert=%s", prof, ctrl.Canonical, pert.Canonical)
			}
			for _, bad := range []string{"c-root", "c-pred", "method-rev", "obj-owed-dropped-sole", "objective_owed"} {
				if bytes.Contains(pert.Canonical, []byte(bad)) {
					t.Fatalf("%s sole-dropped-owner: withheld token %q leaked: %s", prof, bad, pert.Canonical)
				}
			}
		}

		// Case 2: Mixed OwnerRefs [predRef, ownKeepRef] + lnk.Ref pointing to dropped c-pred,
		// alongside an owed objective whose sole Duty link's Ref points to dropped c-pred.
		mixedPertObjs := []IntentionEntry{
			{
				Objective: Objective{
					Schema: SchemaVersion, ID: "obj-owed-mixed", Kind: ObjectiveAssigned, Reason: "owed with visible owner",
					PrioritySource: "owner", OwnerRefs: []Ref{predRef, ownKeepRef},
					PlanLinks: []string{}, TaskLinks: []string{"task-1"}, ScopeRef: pk,
				},
				Origin: OriginObserved, Owed: true, DutyStatus: "unlinked",
				Links: []SourceNativeLink{
					{Role: "goal", NativeID: "goal-dropped-ref", Status: LinkStatusLinked, Ref: &predRef},
					{Role: "goal", NativeID: "goal-keep", Status: LinkStatusLinked, Ref: &goalKeepRef},
				},
			},
			{
				Objective: Objective{
					Schema: SchemaVersion, ID: "obj-owed-duty-dropped-ref", Kind: ObjectiveAssigned, Reason: "duty ref dropped",
					PrioritySource: "owner", OwnerRefs: []Ref{predRef},
					PlanLinks: []string{}, TaskLinks: []string{"task-1"}, DutyID: "duty-dropped-ref", ScopeRef: pk,
				},
				Origin: OriginObserved, Owed: true, DutyStatus: "open",
				Links: []SourceNativeLink{
					{Role: "duty", NativeID: "duty-dropped-ref", Status: LinkStatusLinked, Ref: &predRef},
				},
			},
		}
		mixedCtrlObjs := []IntentionEntry{{
			Objective: Objective{
				Schema: SchemaVersion, ID: "obj-owed-mixed", Kind: ObjectiveAssigned, Reason: "owed with visible owner",
				PrioritySource: "owner", OwnerRefs: []Ref{ownKeepRef},
				PlanLinks: []string{}, TaskLinks: []string{"task-1"}, ScopeRef: pk,
			},
			Origin: OriginObserved, Owed: true, DutyStatus: "unlinked",
			Links: []SourceNativeLink{
				{Role: "goal", NativeID: "goal-keep", Status: LinkStatusLinked, Ref: &goalKeepRef},
			},
		}}
		for _, prof := range []ReadingProfile{ReadingProfileWake, ReadingProfileTask} {
			pert := readCombined(t, []Claim{cRoot, cPred, cClean}, mixedPertObjs, prof)
			ctrl := readCombined(t, []Claim{cClean}, mixedCtrlObjs, prof)
			if !bytes.Equal(ctrl.Canonical, pert.Canonical) {
				t.Fatalf("%s mixed-owner: diverged from clean control\nctrl=%s\npert=%s", prof, ctrl.Canonical, pert.Canonical)
			}
			for _, bad := range []string{"c-root", "c-pred", "method-rev", "goal-dropped-ref", "obj-owed-duty-dropped-ref", "duty-dropped-ref"} {
				if bytes.Contains(pert.Canonical, []byte(bad)) {
					t.Fatalf("%s mixed-owner: dropped token %q leaked: %s", prof, bad, pert.Canonical)
				}
			}
			var found *ReadingItem
			for _, it := range append(slices.Clone(pert.Reading.Required), pert.Reading.Optional...) {
				if it.Key == "intent:obj:obj-owed-mixed" {
					cp := it
					found = &cp
					break
				}
			}
			if found == nil {
				t.Fatalf("%s mixed-owner: missing intent:obj:obj-owed-mixed", prof)
			}
			if found.Kind != "objective_owed" {
				t.Fatalf("%s mixed-owner: got kind=%q want objective_owed", prof, found.Kind)
			}
			var got IntentionEntry
			if err := DecodeStrictJSON(found.Payload, &got); err != nil {
				t.Fatalf("%s mixed-owner: decode payload: %v", prof, err)
			}
			if err := got.Validate(); err != nil {
				t.Fatalf("%s mixed-owner: payload Validate: %v", prof, err)
			}
			if !slices.Equal(got.Objective.OwnerRefs, []Ref{ownKeepRef}) {
				t.Fatalf("%s mixed-owner: payload OwnerRefs=%+v want [%+v]", prof, got.Objective.OwnerRefs, ownKeepRef)
			}
			if !slices.Equal(found.EvidenceRefs, []Ref{ownKeepRef}) {
				t.Fatalf("%s mixed-owner: EvidenceRefs=%+v want [%+v]", prof, found.EvidenceRefs, ownKeepRef)
			}
			if len(got.Links) != 1 || got.Links[0].NativeID != "goal-keep" {
				t.Fatalf("%s mixed-owner: Links=%+v want single goal-keep", prof, got.Links)
			}
		}
	})

	t.Run("cross_facet_label_revoked_relationship_scrubs_earlier_facets_and_owed_proof", func(t *testing.T) {
		aud := rtAudience("task-1")
		subj, pk := aud.SubjectID(), aud.PartitionKey()
		// Revoke ONLY via LabelRef ("secret-lbl"), NOT via RecordID — rel-label-rev is withheld
		// by relFacet (which emits AFTER knowFacet and intentFacet).
		revs := []RevocationRecord{
			{Schema: SchemaVersion, ID: "rv-rel-lbl", Subject: subj, SourceID: "rel-src", LabelRef: "secret-lbl", Revision: 1, RevokedAt: now},
		}
		wm := "wm-2"
		relRef := rtRef("rel-label-rev", "r1", pk)
		cleanRef := rtRef("c-keep", "r1", pk)

		readCrossFacet := func(t *testing.T, withHidden bool) PreparedReading {
			t.Helper()
			relEntries := []RelationshipEntry{{
				Schema: SchemaVersion, ID: "rel-keep", Counterparty: "peer-keep", AttributedRole: "reviewer",
				ScopeRef: pk, Preferences: []Preference{}, InteractionRefs: []Ref{}, DisclosureLabels: []string{"public"}, Uncertainty: "low",
			}}
			claims := []Claim{rtMakeClaim(aud, "c-keep", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"v":2}`, nil)}
			knowConflicts := []Conflict{
				{ID: "cf-cross", Facet: FacetKnowledge, Kind: "claim_conflict", SourceID: "builds", Blocking: true, Refs: []Ref{cleanRef}, Reason: "cross conflict"},
			}
			objs := []IntentionEntry{}
			if withHidden {
				relEntries = append(relEntries, RelationshipEntry{
					Schema: SchemaVersion, ID: "rel-label-rev", Counterparty: "peer-secret", AttributedRole: "reviewer",
					ScopeRef: pk, Preferences: []Preference{}, InteractionRefs: []Ref{}, DisclosureLabels: []string{"secret-lbl"}, Uncertainty: "low",
				})
				cFromRel := rtMakeClaim(aud, "c-from-rel", "r1", OriginInferred, FindingSupported, CurrencySuperseded, `{"v":1}`, nil)
				cFromRel.Supporting = []Ref{relRef}
				fromRelRef := rtRef("c-from-rel", "r1", pk)
				claims[0].Supersedes = &fromRelRef
				claims = append([]Claim{cFromRel}, claims...)
				knowConflicts[0].Refs = []Ref{relRef, fromRelRef, cleanRef}
				objs = append(objs, IntentionEntry{
					Objective: Objective{
						Schema: SchemaVersion, ID: "obj-owed-from-rel", Kind: ObjectiveAssigned, Reason: "owed via label-revoked rel",
						PrioritySource: "owner", OwnerRefs: []Ref{relRef},
						PlanLinks: []string{}, TaskLinks: []string{"task-1"}, ScopeRef: pk,
					},
					Origin: OriginObserved, Owed: true, DutyStatus: "unlinked", Links: []SourceNativeLink{},
				})
			}
			know := KnowledgeFacet{
				Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
				ConfigRef: cfgA, AsOf: now, Claims: claims,
				Edges: []ClaimEdge{}, Conflicts: knowConflicts, Coverage: []SourceCoverage{},
			}
			intent := IntentionFacet{
				Schema: SchemaVersion, Subject: subj, Partition: pk, ConfigRef: cfgA,
				UnlinkedCount: 0, Coverage: []SourceCoverage{}, ObservedAt: now, Objectives: objs,
			}
			rel := RelationshipFacet{
				Schema: SchemaVersion, Subject: subj, Partition: pk, Audience: aud, Coverage: CoverageComplete,
				Conflicts: []Conflict{}, InputDependencies: []string{"builds"},
				Entries: relEntries, EffectivePreferences: []Preference{},
			}
			store := newRTMemStore()
			rtSeedGen(t, store, aud, rtSeedOpts{
				setHead: true, wm: wm, cfg: cfgA,
				facets: map[FacetKind]FacetPayload{
					FacetKnowledge:     rtPayloadFromVal(t, FacetKnowledge, subj, pk, know, nil),
					FacetIntentions:    rtPayloadFromVal(t, FacetIntentions, subj, pk, intent, nil),
					FacetRelationships: rtPayloadFromVal(t, FacetRelationships, subj, pk, rel, nil),
				},
			})
			for _, rv := range revs {
				if err := store.PutRevocation(ctx, rv); err != nil {
					t.Fatalf("PutRevocation: %v", err)
				}
			}
			reader, err := NewSelfReader(ReaderConfig{
				Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow,
			})
			if err != nil {
				t.Fatalf("NewSelfReader: %v", err)
			}
			defer func() { _ = reader.Close() }()
			host := rtHostState(aud, cfgA, "policy-1", "disc-1", wm, "hs-1")
			ledger := rtLedger(aud, "L9", "hs-1")
			bind := rtBinding(aud, ReadingProfileWake, "g-1", "pin-1", "policy-1", "disc-1", wm, "L9", "hs-1", cfgA)
			prep, err := reader.ReadPrepared(ctx, ReadRequest{Binding: bind, HostState: &host, Ledger: &ledger, LedgerIsolated: true, Limits: rtLimits()})
			if err != nil {
				t.Fatalf("ReadPrepared: %v", err)
			}
			return prep
		}

		ctrl := readCrossFacet(t, false)
		pert := readCrossFacet(t, true)
		if !bytes.Equal(ctrl.Canonical, pert.Canonical) {
			t.Fatalf("cross-facet label-revoked rel diverged from absent control\nctrl=%s\npert=%s", ctrl.Canonical, pert.Canonical)
		}
		for _, bad := range []string{"rel-label-rev", "peer-secret", "secret-lbl", "c-from-rel", "obj-owed-from-rel", "supersedes", "objective_owed"} {
			if bytes.Contains(pert.Canonical, []byte(bad)) {
				t.Fatalf("cross-facet withheld token %q leaked: %s", bad, pert.Canonical)
			}
		}
		for _, want := range []string{"c-keep", "cf-cross"} {
			if !bytes.Contains(pert.Canonical, []byte(want)) {
				t.Fatalf("expected surviving token %q missing: %s", want, pert.Canonical)
			}
		}
	})
}

func ptrRef(r Ref) *Ref { return &r }
