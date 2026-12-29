package ada

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/durable"
	"github.com/WillBeebe/mater/memory"
)

type stubSelfGenReader struct {
	mu      sync.RWMutex
	heads   map[string]self.HeadValue
	gens    map[string]self.Generation
	objects map[self.Digest][]byte
	revoked bool
	onLoad  func()
}

func newStubSelfGenReader() *stubSelfGenReader {
	return &stubSelfGenReader{
		heads:   make(map[string]self.HeadValue),
		gens:    make(map[string]self.Generation),
		objects: make(map[self.Digest][]byte),
	}
}

func (s *stubSelfGenReader) seed(t *testing.T, aud self.Audience, genID, memPin, policyRev, discRev, wm string, cfg self.ConfigRef, now time.Time) self.Generation {
	t.Helper()
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	var facets [self.FacetCount]self.FacetRef
	for i, k := range self.AllFacetKinds() {
		fp := self.FacetPayload{
			Schema:        self.SchemaVersion,
			Kind:          k,
			Subject:       subj,
			Partition:     pk,
			LogicalDigest: self.DigestBytes([]byte("empty-" + string(k) + "-" + genID)),
			CanonicalJSON: []byte(`{}`),
		}
		raw, err := self.CanonicalJSON(fp)
		if err != nil {
			t.Fatalf("CanonicalJSON facet %s: %v", k, err)
		}
		dig := self.DigestBytes(raw)
		s.mu.Lock()
		s.objects[dig] = raw
		s.mu.Unlock()
		facets[i] = self.FacetRef{
			Kind:          k,
			Schema:        self.SchemaVersion,
			LogicalDigest: fp.LogicalDigest,
			ObjectRef:     self.Ref{ID: "facet-" + string(k), Revision: "r1", Digest: dig, ScopeRef: pk},
		}
	}
	idxRaw := []byte(`{"entries":[]}`)
	idxDig := self.DigestBytes(idxRaw)
	gen := self.Generation{
		Schema:        self.SchemaVersion,
		Subject:       subj,
		Partition:     pk,
		Sequence:      1,
		GenerationID:  genID,
		LogicalDigest: self.DigestBytes([]byte("gen-" + genID + "-" + pk)),
		Cut: self.Cut{
			Subject:                subj,
			Partition:              pk,
			ApprovedManifestDigest: self.DigestBytes([]byte("manifest-1")),
			MemoryPin:              memPin,
			PolicyRevision:         policyRev,
			DisclosureRevision:     discRev,
			ConfigRef:              cfg,
			AsOf:                   now,
			SourcePins: []self.SourcePin{{
				SourceID: "builds", Placement: "seat-a", Lineage: "lin-1",
				Role: "primary", Schema: "v1", Boundary: "b1", Revision: "r1",
				Digest: self.DigestBytes([]byte("src-builds")), Required: true,
				Coverage: self.CoverageComplete,
			}},
			RevocationWatermark: wm,
		},
		Facets:               facets,
		Coverage:             []self.SourceCoverage{{SourceID: "builds", Facet: self.FacetKnowledge, Status: self.CoverageComplete}},
		Conflicts:            []self.Conflict{},
		SourceIndexRef:       self.Ref{ID: "idx-1", Revision: "r1", Digest: idxDig, ScopeRef: pk},
		EvaluatorVersion:     "eval-1",
		PublicationOperation: "op-pub-" + genID,
	}
	if err := gen.Validate(); err != nil {
		t.Fatalf("seed gen.Validate: %v", err)
	}
	s.mu.Lock()
	s.objects[idxDig] = idxRaw
	s.gens[pk+"/"+genID] = gen
	s.heads[pk] = self.HeadValue{
		Schema:               self.SchemaVersion,
		Subject:              subj,
		Partition:            pk,
		Sequence:             gen.Sequence,
		GenerationID:         gen.GenerationID,
		LogicalDigest:        gen.LogicalDigest,
		OwnerEpoch:           1,
		PublicationOperation: gen.PublicationOperation,
	}
	s.mu.Unlock()
	return gen
}

func (s *stubSelfGenReader) setRevoked(v bool) {
	s.mu.Lock()
	s.revoked = v
	s.mu.Unlock()
}

func (s *stubSelfGenReader) LoadHeadGeneration(_ context.Context, subj self.Subject, pk string) (self.HeadValue, self.Generation, bool, error) {
	s.mu.RLock()
	fn := s.onLoad
	rev := s.revoked
	h, ok := s.heads[pk]
	g := s.gens[pk+"/"+h.GenerationID]
	s.mu.RUnlock()
	if fn != nil {
		fn()
	}
	if rev {
		return self.HeadValue{}, self.Generation{}, false, self.ErrRevoked
	}
	if !ok || !h.Subject.Equal(subj) {
		return self.HeadValue{}, self.Generation{}, false, nil
	}
	return h, g, true, nil
}

func (s *stubSelfGenReader) LoadGeneration(_ context.Context, subj self.Subject, pk, genID string) (self.Generation, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	g, ok := s.gens[pk+"/"+genID]
	if !ok || !g.Subject.Equal(subj) {
		return self.Generation{}, self.ErrNotFound
	}
	return g, nil
}

func (s *stubSelfGenReader) LoadObject(_ context.Context, _ self.Subject, _ string, dig self.Digest) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	raw, ok := s.objects[dig]
	if !ok {
		return nil, self.ErrNotFound
	}
	cp := make([]byte, len(raw))
	copy(cp, raw)
	return cp, nil
}

func makeSelfViewFixture(t *testing.T, aud self.Audience, memPin string) (*stubSelfGenReader, *self.SelfReader, func() time.Time, *self.HostState, *self.LiveLedgerSnapshot, *sync.RWMutex) {
	t.Helper()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	cfgRef := self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))}
	store := newStubSelfGenReader()
	store.seed(t, aud, "g-1", memPin, "policy-v1", "disc-1", "wm-1", cfgRef, now)

	var stateMu sync.RWMutex
	hostState := &self.HostState{
		Schema:  self.SchemaVersion,
		Subject: aud.SubjectID(),
		Incarnation: self.Incarnation{
			Schema:     self.SchemaVersion,
			Subject:    aud.SubjectID(),
			InstanceID: "i-1",
			Role:       self.IncarnationRolePrimary,
			ConfigRef:  cfgRef,
			StartedAt:  now,
		},
		ConfigRef:           cfgRef,
		PolicyRevision:      "policy-v1",
		DisclosureRevision:  "disc-1",
		RevocationWatermark: "wm-1",
		HostStateRevision:   "hs-1",
		ActiveStudies:       []self.StudySummary{},
		ExternalSources:     []self.ExternalOpSummary{},
		ObservedAt:          now,
	}
	ledger := &self.LiveLedgerSnapshot{
		Schema:            self.SchemaVersion,
		Audience:          aud,
		Checkpoint:        "L1",
		OpenDuties:        []self.DutyRef{},
		Holds:             []string{},
		Vetoes:            []string{},
		Operations:        []self.OperationRef{},
		HostStateRevision: "hs-1",
		CapturedAt:        now,
	}
	reader, err := self.NewSelfReader(self.ReaderConfig{
		Generations:    store,
		LedgerIsolated: true,
		Clock:          func() time.Time { return now },
		AdmissionGuard: func(_ context.Context, _ self.Audience, fn func() error) error {
			stateMu.RLock()
			defer stateMu.RUnlock()
			return fn()
		},
		LiveHostState: func(_ context.Context, _ self.Audience) (self.HostState, error) {
			return hostState.Clone(), nil
		},
		LiveLedger: func(_ context.Context, _ self.Audience) (self.LiveLedgerSnapshot, bool, error) {
			return ledger.Clone(), true, nil
		},
	})
	if err != nil {
		t.Fatalf("NewSelfReader: %v", err)
	}
	return store, reader, func() time.Time { return now }, hostState, ledger, &stateMu
}

func defaultSelfViewLimits() self.Limits {
	lim := self.DefaultLimits()
	lim.MaxBytes = self.MaxReadingBytes
	lim.MaxItems = 256
	lim.PassTimeout = 2 * time.Second
	lim.StaleRetries = 1
	return lim
}

func waitSelfPublished(t *testing.T, v *View[self.Reading]) self.Reading {
	t.Helper()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	for {
		if cur, ok := v.Current(); ok {
			return cur
		}
		select {
		case <-v.Published():
		case <-deadline.C:
			t.Fatal("timed out waiting for self reading view publication")
		}
	}
}

func TestSelfReadingViewObservableAndFallbackSingleSubscription(t *testing.T) {
	ctx := t.Context()
	aud := self.Audience{
		Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
		Conversation: "alpha", Purpose: "review", Task: "task-1",
	}

	modes := []struct {
		name         string
		observable   bool
		fileStore    bool
		directRevoke bool
	}{
		{name: "memory_observable_host_revoke", observable: true},
		{name: "memory_observable_direct_engine_revoke", observable: true, directRevoke: true},
		{name: "file_observable_direct_engine_revoke", observable: true, fileStore: true, directRevoke: true},
		{name: "non_observable_fallback_hub", observable: false},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			var (
				host *MemoryHost
				err  error
			)
			switch {
			case !tc.observable:
				st, serr := memory.NewStore("demo", "ada-01")
				if serr != nil {
					t.Fatalf("memory.NewStore: %v", serr)
				}
				host, err = newMemoryHostWithEngine(&customNonObservableEngine{inner: st}, "")
			case tc.fileStore:
				host, err = OpenMemoryHost(t.TempDir(), "demo", "ada-01")
			default:
				host, err = NewMemoryHost("demo", "ada-01")
			}
			if err != nil {
				t.Fatalf("create MemoryHost: %v", err)
			}
			if got := host.invalidationSubscriberCount(); got != 0 {
				t.Fatalf("initial subscriber count = %d, want 0", got)
			}

			store, reader, nowFn, _, _, _ := makeSelfViewFixture(t, aud, "pin-1")
			defer func() { _ = reader.Close() }()

			var pubCount atomic.Int32
			pubCh := make(chan struct{}, 1)
			lim := defaultSelfViewLimits()
			v, err := host.NewSelfReadingView(SelfReadingViewConfig{
				Audience: aud,
				Profile:  self.ReadingProfileWake,
				Reader:   reader,
				Limits:   lim,
				BindingForPin: func(_ context.Context, a self.Audience, p self.ReadingProfile, pin string, l self.Limits) (self.ReadRequest, error) {
					return self.ReadRequest{
						Binding: self.ReadingBinding{
							Audience: a, Profile: p, GenerationID: "g-1", MemoryPin: pin,
							PolicyRevision: "policy-v1", DisclosureRevision: "disc-1",
							RevocationWatermark: "wm-1", LedgerCheckpoint: "L1",
							CurrentConfigRef:  self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))},
							HostStateRevision: "hs-1",
							ValidUntil:        nowFn().Add(time.Hour),
							Limits:            l,
						},
					}, nil
				},
				OnPublish: func(_ mater.Guard, _ self.Reading) {
					pubCount.Add(1)
					select {
					case pubCh <- struct{}{}:
					default:
					}
				},
			})
			if err != nil {
				t.Fatalf("NewSelfReadingView: %v", err)
			}
			// Exactly ONE subscription (never double-subscribed).
			if got := host.invalidationSubscriberCount(); got != 1 {
				t.Fatalf("subscriber count after attach = %d, want 1", got)
			}

			runCtx, cancel := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- v.Run(runCtx) }()

			epBefore, err := reader.CurrentEpoch(aud)
			if err != nil {
				t.Fatalf("CurrentEpoch: %v", err)
			}
			v.Approve("pin-1")
			cur := waitSelfPublished(t, v)
			pubTimer := time.NewTimer(3 * time.Second)
			select {
			case <-pubCh:
			case <-pubTimer.C:
				t.Fatalf("timed out waiting for OnPublish callback (pubCount=%d)", pubCount.Load())
			}
			pubTimer.Stop()
			if cur.Binding.MemoryPin != "pin-1" || cur.ByteSize == 0 || pubCount.Load() < 1 {
				t.Fatalf("unexpected reading: pin=%q byteSize=%d pubCount=%d", cur.Binding.MemoryPin, cur.ByteSize, pubCount.Load())
			}
			// AdmitSelfReading succeeds while fresh and isolates emit callback from v.Current().
			var emittedBytes int
			if err := AdmitSelfReading(ctx, v, reader, self.AdmitRequest{ExpectedEpoch: epBefore}, func(emitted self.Reading, raw []byte) error {
				emittedBytes = len(raw)
				emitted.Required[0].Key = "mutated-in-emit"
				return nil
			}); err != nil || emittedBytes != cur.ByteSize {
				t.Fatalf("AdmitSelfReading fresh: err=%v bytes=%d want=%d", err, emittedBytes, cur.ByteSize)
			}

			cur2, ok := v.Current()
			if !ok || len(cur2.Required) == 0 || cur2.Required[0].Key == "mutated-in-emit" {
				t.Fatal("mutating AdmitSelfReading callback argument affected v.Current()")
			}

			// Revoke synchronously clears v.Current() and advances reader epoch.
			copied := cur2.Clone()
			store.setRevoked(true)
			rev := memory.Revocation{ID: "rev-1", Tenant: "demo", Subject: "ada-01", SourceID: "builds"}
			if tc.directRevoke {
				err = host.Engine().Revoke(rev)
			} else {
				err = host.Revoke(rev)
			}
			if err != nil {
				t.Fatalf("Revoke: %v", err)
			}
			if _, ok := v.Current(); ok {
				t.Fatal("v.Current() still populated after synchronous revocation")
			}
			if err := AdmitSelfReading(ctx, v, reader, self.AdmitRequest{ExpectedEpoch: epBefore}, nil); !errors.Is(err, self.ErrUnavailable) {
				t.Fatalf("AdmitSelfReading after revoke: got %v, want ErrUnavailable", err)
			}
			if err := reader.AdmitOutput(ctx, copied, self.AdmitRequest{ExpectedEpoch: epBefore}, nil); err == nil {
				t.Fatal("AdmitOutput accepted stale copied reading after host revocation")
			}
			epAfter, err := reader.CurrentEpoch(aud)
			if err != nil || epAfter == epBefore {
				t.Fatalf("expected reader epoch to advance on host revoke: before=%+v after=%+v err=%v", epBefore, epAfter, err)
			}

			cancel()
			<-done
			if got := host.invalidationSubscriberCount(); got != 0 {
				t.Fatalf("subscriber count after Run cancel = %d, want 0", got)
			}
			if err := v.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if err := v.Close(); err != nil {
				t.Fatalf("second Close: %v", err)
			}
			if got := host.invalidationSubscriberCount(); got != 0 {
				t.Fatalf("subscriber count after close = %d, want 0", got)
			}
		})
	}
}

func TestSelfReadingViewRevokePersistenceFailureFailClosed(t *testing.T) {
	ctx := t.Context()
	st, err := memory.NewStore("demo", "ada-01")
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	wrap := &customNonObservableEngine{inner: st}
	host, err := newMemoryHostWithEngine(wrap, "")
	if err != nil {
		t.Fatalf("newMemoryHostWithEngine: %v", err)
	}
	aud := self.Audience{
		Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
		Conversation: "alpha", Purpose: "review", Task: "task-1",
	}
	_, reader, nowFn, _, _, _ := makeSelfViewFixture(t, aud, "pin-1")
	defer func() { _ = reader.Close() }()

	v, err := host.NewSelfReadingView(SelfReadingViewConfig{
		Audience: aud,
		Profile:  self.ReadingProfileWake,
		Reader:   reader,
		Limits:   defaultSelfViewLimits(),
		BindingForPin: func(_ context.Context, a self.Audience, p self.ReadingProfile, pin string, l self.Limits) (self.ReadRequest, error) {
			return self.ReadRequest{
				Binding: self.ReadingBinding{
					Audience: a, Profile: p, GenerationID: "g-1", MemoryPin: pin,
					PolicyRevision: "policy-v1", DisclosureRevision: "disc-1",
					RevocationWatermark: "wm-1", LedgerCheckpoint: "L1",
					CurrentConfigRef:  self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))},
					HostStateRevision: "hs-1",
					ValidUntil:        nowFn().Add(time.Hour),
					Limits:            l,
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewSelfReadingView: %v", err)
	}
	defer func() { _ = v.Close() }()

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- v.Run(runCtx) }()
	defer func() { cancel(); <-done }()

	v.Approve("pin-1")
	waitSelfPublished(t, v)

	// Not-replaced error does NOT falsely revoke.
	wrap.failErr = &durable.Error{Outcome: durable.OutcomeNotReplaced, Phase: durable.PhaseRename, Err: errors.New("pre-rename")}
	if err := host.Revoke(memory.Revocation{ID: "rev-nr", Tenant: "demo", Subject: "ada-01", SourceID: "builds"}); !durable.IsNotReplaced(err) {
		t.Fatalf("expected NotReplacedError, got %v", err)
	}
	if _, ok := v.Current(); !ok {
		t.Fatal("NotReplacedError should not clear published view")
	}

	// Ambiguous persistence failure MUST fail closed and clear view + invalidate reader.
	epBefore, _ := reader.CurrentEpoch(aud)
	wrap.failErr = errors.New("fsync ambiguous")
	wrap.mutateErr = false
	if err := host.Revoke(memory.Revocation{ID: "rev-amb", Tenant: "demo", Subject: "ada-01", SourceID: "builds"}); err == nil {
		t.Fatal("expected ambiguous error")
	}
	if _, ok := v.Current(); ok {
		t.Fatal("ambiguous persistence failure failed open; view still populated")
	}
	if epAfter, _ := reader.CurrentEpoch(aud); epAfter == epBefore {
		t.Fatal("ambiguous persistence failure did not invalidate SelfReader epoch")
	}
}

func TestSelfReadingViewTasklessValidationAndDrainDetach(t *testing.T) {
	ctx := t.Context()
	host, err := NewMemoryHost("demo", "ada-01")
	if err != nil {
		t.Fatalf("NewMemoryHost: %v", err)
	}
	taskless := self.Audience{
		Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
		Conversation: "alpha", Purpose: "review",
	}
	scoped := taskless
	scoped.Task = "task-1"
	_, reader, nowFn, _, _, _ := makeSelfViewFixture(t, taskless, "pin-1")
	defer func() { _ = reader.Close() }()

	bindFn := func(_ context.Context, a self.Audience, p self.ReadingProfile, pin string, l self.Limits) (self.ReadRequest, error) {
		return self.ReadRequest{
			Binding: self.ReadingBinding{
				Audience: a, Profile: p, GenerationID: "g-1", MemoryPin: pin,
				PolicyRevision: "policy-v1", DisclosureRevision: "disc-1",
				RevocationWatermark: "wm-1", LedgerCheckpoint: "L1",
				CurrentConfigRef:  self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))},
				HostStateRevision: "hs-1",
				ValidUntil:        nowFn().Add(time.Hour),
				Limits:            l,
			},
		}, nil
	}
	lim := defaultSelfViewLimits()

	// Invalid configs must fail with 0 leaked subscriptions.
	var nilHost *MemoryHost
	if _, err := nilHost.NewSelfReadingView(SelfReadingViewConfig{}); err == nil {
		t.Fatal("expected error for nil host")
	}
	if _, err := host.NewSelfReadingView(SelfReadingViewConfig{Audience: taskless, Profile: self.ReadingProfileWake, Limits: lim}); err == nil {
		t.Fatal("expected error for incomplete config")
	}
	if _, err := host.NewSelfReadingView(SelfReadingViewConfig{Audience: taskless, Profile: self.ReadingProfileTask, Reader: reader, BindingForPin: bindFn, Limits: lim}); err == nil {
		t.Fatal("expected error for task profile with empty task")
	}
	wrongSubj := taskless
	wrongSubj.Subject = "ada-02"
	if _, err := host.NewSelfReadingView(SelfReadingViewConfig{Audience: wrongSubj, Profile: self.ReadingProfileWake, Reader: reader, BindingForPin: bindFn, Limits: lim}); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("wrong subject: got %v, want ErrUnavailable", err)
	}
	bigLim := lim
	bigLim.MaxBytes = self.MaxReadingBytes + 1
	if _, err := host.NewSelfReadingView(SelfReadingViewConfig{Audience: taskless, Profile: self.ReadingProfileWake, Reader: reader, BindingForPin: bindFn, Limits: bigLim}); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("oversize maxBytes: got %v, want ErrInvalid", err)
	}
	if err := AdmitSelfReading(ctx, nil, reader, self.AdmitRequest{}, nil); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("AdmitSelfReading nil view: got %v", err)
	}
	if got := host.invalidationSubscriberCount(); got != 0 {
		t.Fatalf("leaked subscriptions after rejected configs: %d", got)
	}

	// Taskless wake view and task-scoped view are distinct and detach cleanly on Drain.
	_, readerScoped, _, _, _, _ := makeSelfViewFixture(t, scoped, "pin-1")
	defer func() { _ = readerScoped.Close() }()
	vs, err := host.NewSelfReadingView(SelfReadingViewConfig{
		Audience: scoped, Profile: self.ReadingProfileTask, Reader: readerScoped, BindingForPin: bindFn, Limits: lim,
	})
	if err != nil {
		t.Fatalf("scoped NewSelfReadingView: %v", err)
	}
	v, err := host.NewSelfReadingView(SelfReadingViewConfig{
		Audience: taskless, Profile: self.ReadingProfileWake, Reader: reader, BindingForPin: bindFn, Limits: lim,
	})
	if err != nil {
		_ = vs.Close()
		t.Fatalf("taskless NewSelfReadingView: %v", err)
	}
	if got := host.invalidationSubscriberCount(); got != 2 {
		t.Fatalf("subscriber count with 2 distinct views = %d, want 2", got)
	}
	done := make(chan error, 1)
	go func() { done <- v.Run(ctx) }()
	doneS := make(chan error, 1)
	go func() { doneS <- vs.Run(ctx) }()
	v.Approve("pin-1")
	vs.Approve("pin-1")
	cur := waitSelfPublished(t, v)
	curS := waitSelfPublished(t, vs)
	if cur.Binding.Audience.Task != "" || curS.Binding.Audience.Task != "task-1" ||
		cur.Binding.Audience.PartitionKey() == curS.Binding.Audience.PartitionKey() {
		t.Fatalf("taskless/scoped views collided: taskless=%+v scoped=%+v", cur.Binding.Audience, curS.Binding.Audience)
	}
	drainCtx, drainCancel := context.WithTimeout(ctx, 2*time.Second)
	defer drainCancel()
	if err := v.Drain(drainCtx); err != nil {
		t.Fatalf("Drain taskless: %v", err)
	}
	<-done
	if err := vs.Drain(drainCtx); err != nil {
		t.Fatalf("Drain scoped: %v", err)
	}
	<-doneS
	if got := host.invalidationSubscriberCount(); got != 0 {
		t.Fatalf("subscriber count after Drain = %d, want 0", got)
	}

	// BindingForPin returning mismatched audience or pin fails closed (never publishes).
	for _, tc := range []struct {
		name string
		aud  self.Audience
		pin  string
	}{
		{name: "mismatched_audience", aud: scoped, pin: "pin-1"},
		{name: "mismatched_pin", aud: taskless, pin: "pin-other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calledCh := make(chan struct{}, 1)
			vb, err := host.NewSelfReadingView(SelfReadingViewConfig{
				Audience: taskless, Profile: self.ReadingProfileWake, Reader: reader, Limits: lim,
				BindingForPin: func(c context.Context, _ self.Audience, p self.ReadingProfile, _ string, l self.Limits) (self.ReadRequest, error) {
					select {
					case calledCh <- struct{}{}:
					default:
					}
					return bindFn(c, tc.aud, p, tc.pin, l)
				},
			})
			if err != nil {
				t.Fatalf("NewSelfReadingView: %v", err)
			}
			rctx, rcancel := context.WithCancel(ctx)
			rdone := make(chan error, 1)
			go func() { rdone <- vb.Run(rctx) }()
			vb.Approve("pin-1")
			select {
			case <-calledCh:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for BindingForPin call")
			}
			rcancel()
			<-rdone
			if _, ok := vb.Current(); ok {
				t.Fatal("mismatched binding unexpectedly published")
			}
			_ = vb.Close()
		})
	}
	if got := host.invalidationSubscriberCount(); got != 0 {
		t.Fatalf("subscriber count after mismatched tests = %d, want 0", got)
	}
}

func TestSelfReadingViewConcurrentRevokeMidLoad(t *testing.T) {
	ctx := t.Context()
	host, err := NewMemoryHost("demo", "ada-01")
	if err != nil {
		t.Fatalf("NewMemoryHost: %v", err)
	}
	aud := self.Audience{
		Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
		Conversation: "alpha", Purpose: "review", Task: "task-1",
	}
	store, reader, nowFn, _, _, _ := makeSelfViewFixture(t, aud, "pin-1")
	defer func() { _ = reader.Close() }()

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	store.mu.Lock()
	store.onLoad = func() {
		once.Do(func() {
			close(entered)
			<-release
		})
	}
	store.mu.Unlock()

	v, err := host.NewSelfReadingView(SelfReadingViewConfig{
		Audience: aud, Profile: self.ReadingProfileWake, Reader: reader, Limits: defaultSelfViewLimits(),
		BindingForPin: func(_ context.Context, a self.Audience, p self.ReadingProfile, pin string, l self.Limits) (self.ReadRequest, error) {
			return self.ReadRequest{
				Binding: self.ReadingBinding{
					Audience: a, Profile: p, GenerationID: "g-1", MemoryPin: pin,
					PolicyRevision: "policy-v1", DisclosureRevision: "disc-1",
					RevocationWatermark: "wm-1", LedgerCheckpoint: "L1",
					CurrentConfigRef:  self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))},
					HostStateRevision: "hs-1",
					ValidUntil:        nowFn().Add(time.Hour),
					Limits:            l,
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewSelfReadingView: %v", err)
	}
	rctx, rcancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- v.Run(rctx) }()

	v.Approve("pin-1")
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for load entry")
	}
	if err := host.Engine().Revoke(memory.Revocation{ID: "rev-mid", Tenant: "demo", Subject: "ada-01", SourceID: "builds"}); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	close(release)

	drainCtx, drainCancel := context.WithTimeout(ctx, 2*time.Second)
	defer drainCancel()
	if err := v.Drain(drainCtx); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	rcancel()
	<-done
	if _, ok := v.Current(); ok {
		t.Fatal("in-flight load published stale reading after mid-load revocation")
	}
	if got := host.invalidationSubscriberCount(); got != 0 {
		t.Fatalf("subscriber count = %d, want 0", got)
	}
}

func TestSelfReadingViewRefreshBindingPinRecheck(t *testing.T) {
	ctx := t.Context()
	aud := self.Audience{
		Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
		Conversation: "alpha", Purpose: "review", Task: "task-1",
	}
	cfgRef := self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))}

	cases := []struct {
		name        string
		approvePin  string
		initGen     string
		initMemPin  string
		nextGen     string
		nextMemPin  string
		wantPublish bool
	}{
		{name: "benign_ledger_refresh_same_pin", approvePin: "pin-1", initGen: "g-1", initMemPin: "pin-1", nextGen: "g-1", nextMemPin: "pin-1", wantPublish: true},
		{name: "both_pins_changed_rejected", approvePin: "pin-1", initGen: "g-1", initMemPin: "pin-1", nextGen: "g-2", nextMemPin: "pin-2", wantPublish: false},
		{name: "swapped_mempin_to_genid_rejected", approvePin: "pin-1", initGen: "g-1", initMemPin: "pin-1", nextGen: "pin-1", nextMemPin: "pin-2", wantPublish: false},
		{name: "gen_pinned_swapped_to_mempin_rejected", approvePin: "g-1", initGen: "g-1", initMemPin: "pin-1", nextGen: "g-2", nextMemPin: "g-1", wantPublish: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			host, err := NewMemoryHost("demo", "ada-01")
			if err != nil {
				t.Fatalf("NewMemoryHost: %v", err)
			}
			store, reader, nowFn, hostState, ledger, stateMu := makeSelfViewFixture(t, aud, tc.initMemPin)
			defer func() { _ = reader.Close() }()

			// Seed the candidate post-refresh generation if distinct so ReadPrepared would succeed
			// without the pin guard, and advance live ledger L1 -> L2 to force RefreshBinding.
			stateMu.Lock()
			ledger.Checkpoint = "L2"
			ledger.HostStateRevision = "hs-2"
			hostState.HostStateRevision = "hs-2"
			stateMu.Unlock()

			refreshedCh := make(chan struct{}, 1)
			var pubCount atomic.Int32
			v, err := host.NewSelfReadingView(SelfReadingViewConfig{
				Audience: aud, Profile: self.ReadingProfileWake, Reader: reader,
				Limits: defaultSelfViewLimits(),
				BindingForPin: func(_ context.Context, a self.Audience, p self.ReadingProfile, _ string, l self.Limits) (self.ReadRequest, error) {
					return self.ReadRequest{
						Binding: self.ReadingBinding{
							Audience: a, Profile: p, GenerationID: tc.initGen, MemoryPin: tc.initMemPin,
							PolicyRevision: "policy-v1", DisclosureRevision: "disc-1",
							RevocationWatermark: "wm-1", LedgerCheckpoint: "L1",
							CurrentConfigRef: cfgRef, HostStateRevision: "hs-1",
							ValidUntil: nowFn().Add(time.Hour), Limits: l,
						},
						RefreshBinding: func(context.Context) (self.ReadingBinding, error) {
							if tc.nextGen != tc.initGen || tc.nextMemPin != tc.initMemPin {
								store.seed(t, aud, tc.nextGen, tc.nextMemPin, "policy-v1", "disc-1", "wm-1", cfgRef, nowFn())
							}
							select {
							case refreshedCh <- struct{}{}:
							default:
							}
							return self.ReadingBinding{
								Audience: a, Profile: p, GenerationID: tc.nextGen, MemoryPin: tc.nextMemPin,
								PolicyRevision: "policy-v1", DisclosureRevision: "disc-1",
								RevocationWatermark: "wm-1", LedgerCheckpoint: "L2",
								CurrentConfigRef: cfgRef, HostStateRevision: "hs-2",
								ValidUntil: nowFn().Add(time.Hour), Limits: l,
							}, nil
						},
					}, nil
				},
				OnPublish: func(_ mater.Guard, _ self.Reading) { pubCount.Add(1) },
			})
			if err != nil {
				t.Fatalf("NewSelfReadingView: %v", err)
			}
			rctx, rcancel := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- v.Run(rctx) }()

			v.Approve(tc.approvePin)
			if tc.wantPublish {
				cur := waitSelfPublished(t, v)
				if cur.Binding.LedgerCheckpoint != "L2" || cur.Binding.MemoryPin != tc.nextMemPin || cur.Binding.GenerationID != tc.nextGen {
					t.Fatalf("unexpected published binding: %+v", cur.Binding)
				}
			} else {
				select {
				case <-refreshedCh:
				case <-time.After(2 * time.Second):
					t.Fatal("timed out waiting for RefreshBinding invocation")
				}
			}
			drainCtx, drainCancel := context.WithTimeout(ctx, 2*time.Second)
			defer drainCancel()
			derr := v.Drain(drainCtx)
			rcancel()
			rerr := <-done
			if tc.wantPublish {
				if derr != nil {
					t.Fatalf("Drain: %v", derr)
				}
			} else {
				if !errors.Is(derr, self.ErrConflict) && !errors.Is(rerr, self.ErrConflict) {
					t.Fatalf("expected ErrConflict from Drain/Run for unapproved refreshed pin, got drain=%v run=%v", derr, rerr)
				}
				if pubCount.Load() != 0 {
					t.Fatalf("unapproved refreshed pin published (%d times) under guard %q", pubCount.Load(), tc.approvePin)
				}
				if _, ok := v.Current(); ok {
					t.Fatal("v.Current() populated for unapproved refreshed pin")
				}
			}
			if got := host.invalidationSubscriberCount(); got != 0 {
				t.Fatalf("subscriber count = %d, want 0", got)
			}
		})
	}
}

func TestSelfReadingViewTenThousandOpenCloseCycles(t *testing.T) {
	aud := self.Audience{
		Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
		Conversation: "alpha", Purpose: "review", Task: "task-1",
	}
	_, reader, _, _, _, _ := makeSelfViewFixture(t, aud, "pin-1")
	defer func() { _ = reader.Close() }()
	lim := defaultSelfViewLimits()
	noopBind := func(_ context.Context, _ self.Audience, _ self.ReadingProfile, _ string, _ self.Limits) (self.ReadRequest, error) {
		return self.ReadRequest{}, errors.New("unused")
	}

	for _, observable := range []bool{true, false} {
		name := "observable"
		if !observable {
			name = "fallback_hub"
		}
		t.Run(name, func(t *testing.T) {
			var (
				host *MemoryHost
				err  error
			)
			if observable {
				host, err = NewMemoryHost("demo", "ada-01")
			} else {
				st, serr := memory.NewStore("demo", "ada-01")
				if serr != nil {
					t.Fatalf("NewStore: %v", serr)
				}
				host, err = newMemoryHostWithEngine(&customNonObservableEngine{inner: st}, "")
			}
			if err != nil {
				t.Fatalf("MemoryHost: %v", err)
			}
			baseline := host.invalidationSubscriberCount()
			for i := range 10000 {
				v, err := host.NewSelfReadingView(SelfReadingViewConfig{
					Audience: aud, Profile: self.ReadingProfileWake,
					Reader: reader, BindingForPin: noopBind, Limits: lim,
				})
				if err != nil {
					t.Fatalf("cycle %d open: %v", i, err)
				}
				if err := v.Close(); err != nil {
					t.Fatalf("cycle %d close: %v", i, err)
				}
			}
			if got := host.invalidationSubscriberCount(); got != baseline {
				t.Fatalf("subscriber count after 10000 cycles = %d, want baseline %d", got, baseline)
			}
		})
	}
}
