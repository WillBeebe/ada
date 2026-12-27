package self_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada/adapters/self/localstore"
	"github.com/WillBeebe/ada/self"
)

const (
	q0BenchSmall = 10
	q0BenchLarge = 500
)

type q0BenchSpec struct {
	name    string
	records int
}

var q0BenchSizes = []q0BenchSpec{
	{name: "Small_10", records: q0BenchSmall},
	{name: "Large_500", records: q0BenchLarge},
}

func q0BenchMakeRecord(tb testing.TB, sourceID string, seq uint64, val string, facet self.FacetKind) json.RawMessage {
	tb.Helper()
	body, err := self.CanonicalJSON(map[string]any{"seq": int64(seq), "val": val})
	if err != nil {
		tb.Fatalf("CanonicalJSON body: %v", err)
	}
	ir := self.IngestedRecord{
		SourceID:   sourceID,
		Placement:  "seat-a",
		Lineage:    "lin-" + sourceID,
		Role:       self.RolePrimary,
		RecordKey:  fmt.Sprintf("%s-%05d", sourceID, seq),
		LogicalID:  fmt.Sprintf("%s-%05d", sourceID, seq),
		Version:    self.Uint64Str(1),
		Seq:        self.Uint64Str(seq),
		Status:     "closed",
		BodyDigest: self.DigestBytes(body),
		Body:       body,
		Facets:     []self.FacetKind{facet},
	}
	raw, err := self.CanonicalJSON(ir)
	if err != nil {
		tb.Fatalf("CanonicalJSON record: %v", err)
	}
	return raw
}

func q0BenchFacetDeps() map[self.FacetKind][]string {
	out := make(map[self.FacetKind][]string, self.FacetCount)
	for _, k := range self.AllFacetKinds() {
		out[k] = []string{"src-" + string(k)}
	}
	return out
}

type q0CountingSnapshotCut struct {
	memSnapshotCut
	itemsRead atomic.Int64
	pagesRead atomic.Int64
}

func (c *q0CountingSnapshotCut) NextPage(ctx context.Context, cursor string, pageSize int) ([]json.RawMessage, string, bool, error) {
	items, next, done, err := c.memSnapshotCut.NextPage(ctx, cursor, pageSize)
	if len(items) > 0 {
		c.itemsRead.Add(int64(len(items)))
		c.pagesRead.Add(1)
	}
	return items, next, done, err
}

type q0CountingReducer struct {
	inner          self.FacetReducer
	calls          atomic.Int32
	reducedRecords atomic.Int64
}

func (c *q0CountingReducer) Kind() self.FacetKind { return c.inner.Kind() }
func (c *q0CountingReducer) Reduce(ctx context.Context, cut self.Cut, snaps map[string][]json.RawMessage, lim self.Limits) (self.FacetPayload, error) {
	c.calls.Add(1)
	for _, recs := range snaps {
		c.reducedRecords.Add(int64(len(recs)))
	}
	return c.inner.Reduce(ctx, cut, snaps, lim)
}

type q0CountingGenReader struct {
	inner         self.GenerationReader
	headsLoaded   atomic.Int64
	gensLoaded    atomic.Int64
	objectsLoaded atomic.Int64
	objectBytes   atomic.Int64
}

func (g *q0CountingGenReader) LoadHeadGeneration(ctx context.Context, s self.Subject, p string) (self.HeadValue, self.Generation, bool, error) {
	h, gen, ok, err := g.inner.LoadHeadGeneration(ctx, s, p)
	if err == nil && ok {
		g.headsLoaded.Add(1)
	}
	return h, gen, ok, err
}
func (g *q0CountingGenReader) LoadGeneration(ctx context.Context, s self.Subject, p, id string) (self.Generation, error) {
	gen, err := g.inner.LoadGeneration(ctx, s, p, id)
	if err == nil {
		g.gensLoaded.Add(1)
	}
	return gen, err
}
func (g *q0CountingGenReader) LoadObject(ctx context.Context, s self.Subject, p string, d self.Digest) ([]byte, error) {
	raw, err := g.inner.LoadObject(ctx, s, p, d)
	if err == nil {
		g.objectsLoaded.Add(1)
		g.objectBytes.Add(int64(len(raw)))
	}
	return raw, err
}

func q0BenchCountingRegistry(tb testing.TB) (*self.FacetRegistry, map[self.FacetKind]*q0CountingReducer) {
	tb.Helper()
	counters := make(map[self.FacetKind]*q0CountingReducer, self.FacetCount)
	reducers := make([]self.FacetReducer, 0, self.FacetCount)
	for _, k := range self.AllFacetKinds() {
		cr := &q0CountingReducer{inner: self.DefaultFacetReducer(k)}
		counters[k] = cr
		reducers = append(reducers, cr)
	}
	reg, err := self.NewFacetRegistry(reducers...)
	if err != nil {
		tb.Fatalf("NewFacetRegistry: %v", err)
	}
	return reg, counters
}

func q0BenchBuildInputs(tb testing.TB, now time.Time, n int, extraClaim bool) (self.Cut, map[string]self.SnapshotCut) {
	tb.Helper()
	pins := make([]self.SourcePin, 0, self.FacetCount)
	snaps := make(map[string]self.SnapshotCut, self.FacetCount)
	for _, k := range self.AllFacetKinds() {
		sid := "src-" + string(k)
		var items []json.RawMessage
		boundary := "b-1"
		if k == self.FacetKnowledge {
			count := n
			if extraClaim {
				count = n + 1
				boundary = fmt.Sprintf("b-%d", count)
			} else {
				boundary = fmt.Sprintf("b-%d", count)
			}
			items = make([]json.RawMessage, count)
			for i := 0; i < count; i++ {
				items[i] = q0BenchMakeRecord(tb, sid, uint64(i+1), fmt.Sprintf("claim-%d", i+1), k)
			}
		} else {
			items = []json.RawMessage{q0BenchMakeRecord(tb, sid, 1, string(k)+"-base", k)}
		}
		pin := makePin(sid, "seat-a", self.RolePrimary, boundary, true)
		pins = append(pins, pin)
		snaps[sid] = &memSnapshotCut{pin: pin, items: items}
	}
	return baseCut(now, pins...), snaps
}

func q0BenchLimits() self.Limits {
	lim := self.DefaultLimits()
	lim.MaxBytes = self.MaxObjectBytes
	lim.MaxItems = 4096
	lim.PassTimeout = 5 * time.Second
	return lim
}

func TestQ0C22IncrementalSkipsUnrelatedFacets(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	deps := q0BenchFacetDeps()
	lim := q0BenchLimits()

	for _, sz := range q0BenchSizes {
		t.Run(sz.name, func(t *testing.T) {
			reg, counters := q0BenchCountingRegistry(t)
			builder, err := self.NewProjectionBuilder(reg, self.DefaultEvaluatorVersion)
			if err != nil {
				t.Fatalf("NewProjectionBuilder: %v", err)
			}
			cut1, snaps1 := q0BenchBuildInputs(t, now, sz.records, false)
			res1, err := builder.BuildWithOptions(ctx, cut1, snaps1, lim, self.BuildOptions{
				Sequence:          1,
				FacetDependencies: deps,
			})
			if err != nil {
				t.Fatalf("initial BuildWithOptions: %v", err)
			}
			for _, cr := range counters {
				cr.calls.Store(0)
			}
			cut2, snaps2 := q0BenchBuildInputs(t, now, sz.records, true)
			inc, err := builder.BuildWithOptions(ctx, cut2, snaps2, lim, self.BuildOptions{
				Sequence:          2,
				ParentID:          res1.Generation.GenerationID,
				Previous:          &res1.Generation,
				PreviousPayloads:  res1.Payloads,
				FacetDependencies: deps,
			})
			if err != nil {
				t.Fatalf("incremental BuildWithOptions: %v", err)
			}
			if len(inc.ComputedFacets) != 1 || inc.ComputedFacets[0] != self.FacetKnowledge {
				t.Fatalf("computed=%v, want [knowledge]", inc.ComputedFacets)
			}
			if len(inc.ReusedFacets) != self.FacetCount-1 {
				t.Fatalf("reused=%d, want %d", len(inc.ReusedFacets), self.FacetCount-1)
			}
			for k, cr := range counters {
				want := int32(0)
				if k == self.FacetKnowledge {
					want = 1
				}
				if got := cr.calls.Load(); got != want {
					t.Fatalf("reducer %s calls=%d, want %d", k, got, want)
				}
			}
			_, snaps2Full := q0BenchBuildInputs(t, now, sz.records, true)
			full, err := builder.BuildWithOptions(ctx, cut2, snaps2Full, lim, self.BuildOptions{
				Sequence:             2,
				ParentID:             res1.Generation.GenerationID,
				PublicationOperation: inc.Generation.PublicationOperation,
				FacetDependencies:    deps,
			})
			if err != nil {
				t.Fatalf("full BuildWithOptions: %v", err)
			}
			if err := self.CompareGenerations(full.Generation, inc.Generation); err != nil {
				t.Fatalf("CompareGenerations(full, inc): %v", err)
			}
			t.Logf("caseID=C22_incremental_skip size=%s records=%d computed=%v reused=%d outcome=pass",
				sz.name, sz.records, inc.ComputedFacets, len(inc.ReusedFacets))
		})
	}
}

func BenchmarkQ0ColdRebuild(b *testing.B) {
	ctx := b.Context()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	deps := q0BenchFacetDeps()
	lim := q0BenchLimits()
	for _, sz := range q0BenchSizes {
		b.Run(sz.name, func(b *testing.B) {
			reg, counters := q0BenchCountingRegistry(b)
			builder, err := self.NewProjectionBuilder(reg, self.DefaultEvaluatorVersion)
			if err != nil {
				b.Fatal(err)
			}
			cut, templateSnaps := q0BenchBuildInputs(b, now, sz.records, false)
			b.ReportAllocs()
			b.ResetTimer()
			var computedTotal, scannedTotal, reducedTotal int64
			for i := 0; i < b.N; i++ {
				for _, cr := range counters {
					cr.calls.Store(0)
					cr.reducedRecords.Store(0)
				}
				snaps := make(map[string]self.SnapshotCut, len(templateSnaps))
				cutCounters := make([]*q0CountingSnapshotCut, 0, len(templateSnaps))
				for k, v := range templateSnaps {
					ms := v.(*memSnapshotCut)
					cc := &q0CountingSnapshotCut{memSnapshotCut: memSnapshotCut{pin: ms.pin, items: ms.items}}
					snaps[k] = cc
					cutCounters = append(cutCounters, cc)
				}
				res, berr := builder.BuildWithOptions(ctx, cut, snaps, lim, self.BuildOptions{
					Sequence:          1,
					FacetDependencies: deps,
				})
				if berr != nil {
					b.Fatal(berr)
				}
				computedTotal += int64(len(res.ComputedFacets))
				for _, cc := range cutCounters {
					scannedTotal += cc.itemsRead.Load()
				}
				for _, cr := range counters {
					reducedTotal += cr.reducedRecords.Load()
				}
			}
			b.ReportMetric(float64(sz.records), "records")
			b.ReportMetric(float64(scannedTotal)/float64(b.N), "scanned_records")
			b.ReportMetric(float64(reducedTotal)/float64(b.N), "reduced_records")
			b.ReportMetric(float64(computedTotal)/float64(b.N), "computed_facets")
			b.ReportMetric(0, "reused_facets")
		})
	}
}

func BenchmarkQ0OneClaimIncrementalUpdate(b *testing.B) {
	ctx := b.Context()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	deps := q0BenchFacetDeps()
	lim := q0BenchLimits()
	for _, sz := range q0BenchSizes {
		b.Run(sz.name, func(b *testing.B) {
			reg, counters := q0BenchCountingRegistry(b)
			builder, err := self.NewProjectionBuilder(reg, self.DefaultEvaluatorVersion)
			if err != nil {
				b.Fatal(err)
			}
			cut1, snaps1 := q0BenchBuildInputs(b, now, sz.records, false)
			base, err := builder.BuildWithOptions(ctx, cut1, snaps1, lim, self.BuildOptions{
				Sequence:          1,
				FacetDependencies: deps,
			})
			if err != nil {
				b.Fatal(err)
			}
			cut2, templateSnaps2 := q0BenchBuildInputs(b, now, sz.records, true)
			b.ReportAllocs()
			b.ResetTimer()
			var computedTotal, reusedTotal, scannedTotal, reducedTotal int64
			for i := 0; i < b.N; i++ {
				for _, cr := range counters {
					cr.calls.Store(0)
					cr.reducedRecords.Store(0)
				}
				snaps2 := make(map[string]self.SnapshotCut, len(templateSnaps2))
				cutCounters := make([]*q0CountingSnapshotCut, 0, len(templateSnaps2))
				for k, v := range templateSnaps2 {
					ms := v.(*memSnapshotCut)
					cc := &q0CountingSnapshotCut{memSnapshotCut: memSnapshotCut{pin: ms.pin, items: ms.items}}
					snaps2[k] = cc
					cutCounters = append(cutCounters, cc)
				}
				res, berr := builder.BuildWithOptions(ctx, cut2, snaps2, lim, self.BuildOptions{
					Sequence:          2,
					ParentID:          base.Generation.GenerationID,
					Previous:          &base.Generation,
					PreviousPayloads:  base.Payloads,
					FacetDependencies: deps,
				})
				if berr != nil {
					b.Fatal(berr)
				}
				if counters[self.FacetKnowledge].calls.Load() != 1 || len(res.ReusedFacets) != self.FacetCount-1 {
					b.Fatalf("expected 1 knowledge call and %d reused facets", self.FacetCount-1)
				}
				computedTotal += int64(len(res.ComputedFacets))
				reusedTotal += int64(len(res.ReusedFacets))
				for _, cc := range cutCounters {
					scannedTotal += cc.itemsRead.Load()
				}
				for _, cr := range counters {
					reducedTotal += cr.reducedRecords.Load()
				}
			}
			b.ReportMetric(float64(sz.records+1), "records")
			b.ReportMetric(float64(scannedTotal)/float64(b.N), "scanned_records")
			b.ReportMetric(float64(reducedTotal)/float64(b.N), "reduced_records")
			b.ReportMetric(float64(computedTotal)/float64(b.N), "computed_facets")
			b.ReportMetric(float64(reusedTotal)/float64(b.N), "reused_facets")
		})
	}
}

func q0BenchSeedStore(tb testing.TB, dir string, now time.Time, n int) (*localstore.Store, self.Audience, self.ReadingBinding, self.HostState, self.LiveLedgerSnapshot, *self.LocalPublisher, self.LocalPublisherConfig) {
	tb.Helper()
	ctx := tb.Context()
	aud := self.Audience{Tenant: "demo", Subject: "ada-01", Principal: "operator-01", Conversation: "bench", Purpose: "review", Task: "task-1"}
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	cfg := rsConfigRef("cfg-a", "r1")
	var (
		store *localstore.Store
		err   error
	)
	if dir == "" {
		store, err = localstore.NewMemory(localstore.WithClock(func() time.Time { return now }))
	} else {
		store, err = localstore.Open(dir, localstore.WithClock(func() time.Time { return now }))
	}
	if err != nil {
		tb.Fatal(err)
	}
	ret := self.DefaultRetentionPolicy()
	pubCfg, err := localstore.NewLocalPublisherConfig(store, &ret)
	if err != nil {
		tb.Fatal(err)
	}
	pubCfg.Clock = func() time.Time { return now }
	pub, err := self.NewLocalPublisher(pubCfg)
	if err != nil {
		tb.Fatal(err)
	}
	claims := make([]self.Claim, n)
	for i := 0; i < n; i++ {
		val, _ := self.CanonicalJSON(map[string]any{"idx": int64(i)})
		claims[i] = self.Claim{
			Schema: self.SchemaVersion, ID: fmt.Sprintf("c-%05d", i), Revision: "r1", Subject: subj,
			Predicate: "history.observed", TypedValue: val, ScopeRef: pk,
			Origin: self.OriginObserved, Finding: self.FindingSupported, Currency: self.CurrencyCurrent,
			ValidFrom: now.Add(-time.Minute), Supporting: []self.Ref{}, Contrary: []self.Ref{},
			DependsOn: []self.Ref{}, Coverage: self.CoverageComplete,
		}
	}
	kf := self.KnowledgeFacet{
		Schema: self.SchemaVersion, Subject: subj, Partition: pk,
		PolicyRevision: "policy-1", ConfigRef: cfg, AsOf: now,
		Claims: claims, Edges: []self.ClaimEdge{}, Conflicts: []self.Conflict{}, Coverage: []self.SourceCoverage{},
	}
	kfp, err := kf.FacetPayload([]string{"builds"})
	if err != nil {
		tb.Fatal(err)
	}
	lin, err := self.NewLineage(subj, now.Add(-time.Hour), nil)
	if err != nil {
		tb.Fatal(err)
	}
	charProf := self.CharacterProfile{
		Schema: self.SchemaVersion, ID: "char-1", Version: "v1", ScopeRef: pk,
		ApprovedBy: "operator-01", ApprovedAt: now.Add(-time.Hour),
		StyleTag: "terse", Directness: "direct", Humor: "minimal",
		ExplanatoryDepth: "concise", DisagreementMode: "explicit", Collaboration: "peer",
		Portable: true, AllowedStyles: []string{"terse"},
	}
	charRef, err := charProf.CharacterRef()
	if err != nil {
		tb.Fatal(err)
	}
	inc := self.Incarnation{
		Schema: self.SchemaVersion, Subject: subj, InstanceID: "i-1",
		Role: self.IncarnationRolePrimary, ConfigRef: cfg, StartedAt: now,
	}
	idf, err := self.BuildIdentityFacet(ctx, self.IdentityBuildInput{
		Subject: subj, Audience: aud, Lineage: lin, Incarnation: inc,
		Config: self.CognitiveConfig{Schema: self.SchemaVersion, Ref: cfg, ModelProfile: "cfg-a", PolicyProfile: "policy-1", ToolProfile: "go-vet", Environment: "local"},
		Charter: self.CharterRef{
			Ref:       self.Ref{ID: "charter-1", Revision: "v1", Digest: self.DigestBytes([]byte("charter-1")), ScopeRef: pk},
			Authority: self.ExternalHumanCharterAuthority, ApprovedAt: now.Add(-time.Hour),
		},
		Character: charRef, CharacterProfile: charProf, Habits: []self.HabitInput{},
		Dependencies: []string{"builds"}, Coverage: self.CoverageComplete,
	})
	if err != nil {
		tb.Fatal(err)
	}
	idfp, err := idf.FacetPayload()
	if err != nil {
		tb.Fatal(err)
	}
	var frefs [self.FacetCount]self.FacetRef
	for i, k := range self.AllFacetKinds() {
		fp := self.FacetPayload{
			Schema: self.SchemaVersion, Kind: k, Subject: subj, Partition: pk,
			LogicalDigest: self.DigestBytes([]byte("empty-" + string(k))),
			CanonicalJSON: json.RawMessage(`{}`),
		}
		if k == self.FacetKnowledge {
			fp = kfp
		} else if k == self.FacetIdentity {
			fp = idfp
		}
		dig, serr := pub.StageFacetPayload(ctx, fp)
		if serr != nil {
			tb.Fatal(serr)
		}
		frefs[i] = self.FacetRef{
			Kind: k, Schema: fp.Schema, LogicalDigest: fp.LogicalDigest,
			ObjectRef:         self.Ref{ID: "facet-" + string(k), Revision: "r1", Digest: dig, ScopeRef: pk},
			InputDependencies: fp.InputDependencies,
		}
	}
	idxDig, err := pub.StageObject(ctx, []byte(`{"entries":[]}`))
	if err != nil {
		tb.Fatal(err)
	}
	wm, err := pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
	if err != nil {
		tb.Fatal(err)
	}
	gen := self.Generation{
		Schema: self.SchemaVersion, Subject: subj, Partition: pk, Sequence: 1,
		GenerationID:  "gen-bench",
		LogicalDigest: self.DigestBytes([]byte("gen-bench")),
		Cut: self.Cut{
			Subject: subj, Partition: pk, ApprovedManifestDigest: self.DigestBytes([]byte("manifest-1")),
			MemoryPin: "mem-1", PolicyRevision: "policy-1", DisclosureRevision: "disc-1",
			ConfigRef: cfg, AsOf: now, RevocationWatermark: wm,
			SourcePins: []self.SourcePin{{
				SourceID: "builds", Placement: "seat-a", Lineage: "lin-b", Role: self.RolePrimary,
				Schema: "v1", Boundary: "b1", Revision: "r1", Digest: self.DigestBytes([]byte("builds")),
				Required: true, Coverage: self.CoverageComplete,
			}},
		},
		Facets: frefs, Coverage: []self.SourceCoverage{{SourceID: "builds", Facet: self.FacetKnowledge, Status: self.CoverageComplete}},
		Conflicts: []self.Conflict{}, SourceIndexRef: self.Ref{ID: "idx-1", Revision: "r1", Digest: idxDig, ScopeRef: pk},
		EvaluatorVersion: "eval-1", PublicationOperation: "pub-bench",
	}
	if _, err := pub.Publish(ctx, inc, 1, nil, gen); err != nil {
		tb.Fatal(err)
	}
	hs := self.HostState{
		Schema: self.SchemaVersion, Subject: subj, Incarnation: inc, ConfigRef: cfg,
		PolicyRevision: "policy-1", DisclosureRevision: "disc-1", RevocationWatermark: wm,
		HostStateRevision: "hs-1", ActiveStudies: []self.StudySummary{},
		ExternalSources: []self.ExternalOpSummary{}, ObservedAt: now,
	}
	ledger := self.LiveLedgerSnapshot{
		Schema: self.SchemaVersion, Audience: aud, Checkpoint: "L1",
		OpenDuties: []self.DutyRef{{ID: "duty-1", Task: "task-1", Target: "c-00000", Owner: "operator-01", Status: "open", ScopeRef: pk}},
		Holds:      []string{}, Vetoes: []string{}, Operations: []self.OperationRef{},
		HostStateRevision: "hs-1", CapturedAt: now,
	}
	rlim := self.DefaultLimits()
	bind := self.ReadingBinding{
		Audience: aud, Profile: self.ReadingProfileWake, GenerationID: gen.GenerationID,
		MemoryPin: "mem-1", PolicyRevision: "policy-1", DisclosureRevision: "disc-1",
		RevocationWatermark: wm, LedgerCheckpoint: "L1", CurrentConfigRef: cfg,
		HostStateRevision: "hs-1", ValidUntil: now.Add(time.Hour), Limits: rlim,
	}
	return store, aud, bind, hs, ledger, pub, pubCfg
}

func BenchmarkQ0ScopedWake(b *testing.B) {
	ctx := b.Context()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	for _, sz := range q0BenchSizes {
		b.Run(sz.name, func(b *testing.B) {
			store, _, bind, hs, ledger, pub, pubCfg := q0BenchSeedStore(b, "", now, sz.records)
			defer func() { _ = store.Close() }()
			cgr := &q0CountingGenReader{inner: pub.ReadOnly()}
			var mu sync.RWMutex
			reader, err := self.NewSelfReader(self.ReaderConfig{
				Flags:          self.FeatureFlags{Enabled: true},
				Generations:    cgr,
				Revocations:    pubCfg.Revocations,
				LedgerIsolated: true,
				Clock:          func() time.Time { return now },
				AdmissionGuard: func(_ context.Context, _ self.Audience, fn func() error) error {
					mu.RLock()
					defer mu.RUnlock()
					return fn()
				},
			})
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = reader.Close() }()
			req := self.ReadRequest{Binding: bind, HostState: &hs, Ledger: &ledger, LedgerIsolated: true, Limits: bind.Limits}
			b.ReportAllocs()
			b.ResetTimer()
			var bytesTotal, itemsTotal int64
			for i := 0; i < b.N; i++ {
				pr, rerr := reader.ReadPrepared(ctx, req)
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

func BenchmarkQ0Invalidation(b *testing.B) {
	ctx := b.Context()
	now := claimTestTime()
	subj := claimTestSubject("ada-01")
	scope := "part-bench"
	cfg := rsConfigRef("cfg-a", "r1")
	method := claimTestMethod(scope, "bench-v1")
	for _, sz := range q0BenchSizes {
		b.Run(sz.name, func(b *testing.B) {
			claims := make([]self.Claim, 0, sz.records)
			ev := make(map[self.Ref]self.EvidenceRef, sz.records)
			for i := 0; i < sz.records; i++ {
				ei := makeEvidence(scope, fmt.Sprintf("ev-%05d", i), "1", self.OriginObserved, method, now)
				ev[ei.Ref()] = ei.Evidence
				var deps []self.Ref
				if i == 1 || i == 2 {
					prevRef, err := self.ClaimRef(claims[i-1])
					if err != nil {
						b.Fatal(err)
					}
					deps = []self.Ref{prevRef}
				}
				val, _ := self.CanonicalJSON(map[string]any{"target": "//ada/mod", "revision": fmt.Sprintf("r%d", i), "passed": true, "toolchain": "go", "environment": "local", "artifactDigest": string(self.DigestBytes([]byte{byte(i)}))})
				claims = append(claims, self.Claim{
					Schema: self.SchemaVersion, ID: fmt.Sprintf("c-%05d", i), Revision: "1", Subject: subj,
					Predicate: self.PredicateBuildObserved, TypedValue: val, ScopeRef: scope,
					Origin: self.OriginObserved, Finding: self.FindingSupported, Currency: self.CurrencyCurrent,
					ValidFrom: now, MethodRef: method, Supporting: []self.Ref{ei.Ref()},
					Contrary: []self.Ref{}, DependsOn: deps, Coverage: self.CoverageComplete,
				})
			}
			rootRef, err := self.ClaimRef(claims[0])
			if err != nil {
				b.Fatal(err)
			}
			facet := self.KnowledgeFacet{
				Schema: self.SchemaVersion, Subject: subj, Partition: scope,
				PolicyRevision: "pol-1", ConfigRef: cfg, AsOf: now,
				Claims: claims, Edges: []self.ClaimEdge{}, Conflicts: []self.Conflict{}, Coverage: []self.SourceCoverage{},
			}
			b.ReportAllocs()
			b.ResetTimer()
			var touchedTotal, unaffectedTotal int64
			for i := 0; i < b.N; i++ {
				res, serr := self.SuppressAffected(ctx, self.SuppressionRequest{
					Facet: facet, AsOf: now, ConfigRef: &cfg,
					Evidence: ev, ChangedRoots: []self.Ref{rootRef},
				})
				if serr != nil {
					b.Fatal(serr)
				}
				touchedTotal += int64(len(res.AffectedOrder))
				unaffectedTotal += int64(len(res.Unaffected))
			}
			b.ReportMetric(float64(len(facet.Claims)), "records")
			b.ReportMetric(float64(touchedTotal)/float64(b.N), "affected_claims")
			b.ReportMetric(float64(unaffectedTotal)/float64(b.N), "unaffected_claims")
		})
	}
}

func BenchmarkQ0ColdRestart(b *testing.B) {
	ctx := b.Context()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	for _, sz := range q0BenchSizes {
		b.Run(sz.name, func(b *testing.B) {
			dir := b.TempDir()
			store, aud, _, _, _, _, _ := q0BenchSeedStore(b, dir, now, sz.records)
			if err := store.Close(); err != nil {
				b.Fatal(err)
			}
			subj, pk := aud.SubjectID(), aud.PartitionKey()
			var persistedObjects int64
			_ = filepath.WalkDir(filepath.Join(dir, "objects"), func(_ string, d fs.DirEntry, werr error) error {
				if werr == nil && !d.IsDir() && !strings.HasPrefix(d.Name(), ".") {
					persistedObjects++
				}
				return nil
			})
			var headsLoaded int64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				st, err := localstore.Open(dir, localstore.WithClock(func() time.Time { return now }))
				if err != nil {
					b.Fatal(err)
				}
				pc, err := localstore.NewLocalPublisherConfig(st, nil)
				if err != nil {
					_ = st.Close()
					b.Fatal(err)
				}
				pub, err := self.NewLocalPublisher(pc)
				if err != nil {
					_ = st.Close()
					b.Fatal(err)
				}
				cgr := &q0CountingGenReader{inner: pub.ReadOnly()}
				if _, _, ok, err := cgr.LoadHeadGeneration(ctx, subj, pk); err != nil || !ok {
					_ = st.Close()
					b.Fatalf("LoadHeadGeneration: ok=%v err=%v", ok, err)
				}
				headsLoaded += cgr.headsLoaded.Load()
				if err := st.Close(); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(sz.records), "records")
			b.ReportMetric(float64(persistedObjects), "persisted_objects")
			b.ReportMetric(float64(headsLoaded)/float64(b.N), "heads_loaded")
		})
	}
}
