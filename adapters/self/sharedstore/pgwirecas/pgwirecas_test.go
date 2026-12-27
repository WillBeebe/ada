package pgwirecas_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada/adapters/self/sharedstore"
	"github.com/WillBeebe/ada/adapters/self/sharedstore/pgwirecas"
	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/pgwire/cas"
	"github.com/WillBeebe/pgwire/cas/mem"
	"github.com/WillBeebe/pgwire/cas/rpc"
	"github.com/WillBeebe/pgwire/cas/wal"
)

// inverseBridge converts a sharedstore.CASStore back to pgwire/cas.Store so we
// can run pgwire/cas.RunStoreConformance directly against sharedstore.MemCAS
// and against round-tripped pgwirecas.Adapter instances.
type inverseBridge struct {
	s sharedstore.CASStore
}

func (b inverseBridge) Close() error {
	if c, ok := b.s.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

func (b inverseBridge) Get(ctx context.Context, key string) (cas.Entry, error) {
	e, err := b.s.Get(ctx, key)
	if err != nil {
		return cas.Entry{}, unmapErr(err)
	}
	return cas.Entry{Key: e.Key, Value: cas.CloneBytes(e.Value), Version: e.Version, Epoch: e.Epoch, UpdatedAt: e.UpdatedAt}, nil
}

func (b inverseBridge) BatchGet(ctx context.Context, keys []string) (map[string]cas.Entry, error) {
	m, err := b.s.BatchGet(ctx, keys)
	if err != nil {
		return nil, unmapErr(err)
	}
	out := make(map[string]cas.Entry, len(m))
	for k, e := range m {
		out[k] = cas.Entry{Key: e.Key, Value: cas.CloneBytes(e.Value), Version: e.Version, Epoch: e.Epoch, UpdatedAt: e.UpdatedAt}
	}
	return out, nil
}

func (b inverseBridge) CompareAndSwap(ctx context.Context, req cas.CASRequest) (cas.Entry, error) {
	e, err := b.s.CompareAndSwap(ctx, sharedstore.CASRequest{
		Key: req.Key, ExpectedVersion: req.ExpectedVersion, Value: cas.CloneBytes(req.Value),
		LeaseToken: req.LeaseToken, FenceEpoch: req.FenceEpoch,
	})
	if err != nil {
		return cas.Entry{}, unmapErr(err)
	}
	return cas.Entry{Key: e.Key, Value: cas.CloneBytes(e.Value), Version: e.Version, Epoch: e.Epoch, UpdatedAt: e.UpdatedAt}, nil
}

func (b inverseBridge) FenceLease(ctx context.Context, req cas.FenceRequest) (cas.Lease, error) {
	l, err := b.s.FenceLease(ctx, sharedstore.FenceRequest{Key: req.Key, Owner: req.Owner, MinEpoch: req.MinEpoch, TTL: req.TTL})
	if err != nil {
		return cas.Lease{}, unmapErr(err)
	}
	return cas.Lease{Key: l.Key, Owner: l.Owner, Epoch: l.Epoch, Token: l.Token, ExpiresAt: l.ExpiresAt}, nil
}

func unmapErr(err error) error {
	switch {
	case errors.Is(err, sharedstore.ErrNotFound):
		return cas.ErrNotFound
	case errors.Is(err, sharedstore.ErrCASMismatch):
		return cas.ErrCASMismatch
	case errors.Is(err, sharedstore.ErrFenced):
		return cas.ErrFenced
	case errors.Is(err, sharedstore.ErrInvalidKey):
		return cas.ErrInvalidKey
	case errors.Is(err, sharedstore.ErrInvalidLease):
		return cas.ErrInvalidLease
	case errors.Is(err, sharedstore.ErrClosed):
		return cas.ErrClosed
	default:
		return err
	}
}

func TestPGWireCASConformanceIsomorphism(t *testing.T) {
	t.Run("SharedStoreMemCAS", func(t *testing.T) {
		cas.RunStoreConformance(t, func(*testing.T) cas.Store {
			return inverseBridge{s: sharedstore.NewMemCAS()}
		})
	})
	t.Run("AdapterOverPGWireMem", func(t *testing.T) {
		cas.RunStoreConformance(t, func(t *testing.T) cas.Store {
			a, err := pgwirecas.New(mem.New())
			if err != nil {
				t.Fatal(err)
			}
			return inverseBridge{s: a}
		})
	})
	t.Run("AdapterOverPGWireWAL", func(t *testing.T) {
		cas.RunStoreConformance(t, func(t *testing.T) cas.Store {
			w, err := wal.OpenCASStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = w.Close() })
			a, err := pgwirecas.New(w)
			if err != nil {
				t.Fatal(err)
			}
			return inverseBridge{s: a}
		})
	})
}

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func TestWALReopenFencingLostAckAndRevocation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	clk := &fakeClock{t: time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)}
	subj := self.Subject{Tenant: "demo", ID: "ada-01"}

	w1, err := wal.OpenCASStore(dir, wal.WithClock(clk.Now))
	if err != nil {
		t.Fatal(err)
	}
	a1, err := pgwirecas.New(w1)
	if err != nil {
		t.Fatal(err)
	}
	fc := sharedstore.NewFaultCAS(a1)
	cfg := sharedstore.Config{Flags: self.FeatureFlags{SharedStore: true}, Clock: clk.Now, MaxLineage: 2, MaxIntents: 2}
	sA, err := sharedstore.New(fc, cfg)
	if err != nil {
		t.Fatal(err)
	}

	epA, tokA, err := sA.AcquirePublishFence(ctx, subj, "inst-a", 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	wm0, err := self.ComputeRevocationWatermark(nil)
	if err != nil {
		t.Fatal(err)
	}
	c1 := makeGen(t, sA, subj, "alpha", 1, "gen-1", "", "op-1", wm0, clk.Now())
	incA := self.Incarnation{
		Schema: self.SchemaVersion, Subject: subj, InstanceID: "inst-a",
		Role: self.IncarnationRolePrimary, ConfigRef: self.ConfigRef{ID: "cfg-a"}, StartedAt: clk.Now(),
	}
	subjKey := sA.SubjectKey(subj)
	var dropped atomic.Bool
	fc.SetFaultHook(func(_ context.Context, point sharedstore.FaultPoint, key string) error {
		if point == sharedstore.FaultAfterCASCommit && key == subjKey && dropped.CompareAndSwap(false, true) {
			return errors.New("simulated wal ack drop")
		}
		return nil
	})
	if _, err := sA.Publish(ctx, incA, epA, nil, c1); !errors.Is(err, self.ErrOutcomeUncertain) {
		t.Fatalf("expected ErrOutcomeUncertain on WAL ack drop, got %v", err)
	}
	fc.ClearFaults()
	if err := sA.PutRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-1", Subject: subj, Partition: "alpha",
		SourceID: "src-mem", Revision: 1, RevokedAt: clk.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	_ = sA.Close()
	_ = w1.Close()

	// Reopen WAL (simulating restart) and verify state, reconciliation, revocation, and stale lease expiry.
	w2, err := wal.OpenCASStore(dir, wal.WithClock(clk.Now))
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	sReopen, err := pgwirecas.NewStore(w2, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer sReopen.Close()

	res, err := sReopen.ReconcileOperation(ctx, sharedstore.ReconcileRequest{
		Subject: subj, Partition: "alpha", OperationID: "op-1", Candidate: &c1,
	})
	if err != nil || res.Outcome != self.ReconcileCommitted || !res.ProvenInAncestry {
		t.Fatalf("reconcile after WAL reopen = (%+v, %v), want committed", res, err)
	}
	wmAfter, err := sReopen.RevocationWatermark(ctx, subj, "alpha")
	if err != nil || wmAfter == wm0 {
		t.Fatalf("revocation watermark did not survive WAL reopen: %q (err=%v)", wmAfter, err)
	}
	// Revoked head must fail closed with DiagPinChanged/ErrRevoked after WAL reopen; historical LoadGeneration stays readable.
	if _, _, _, err := sReopen.Reader().LoadHeadGeneration(ctx, subj, "alpha"); !errors.Is(err, self.ErrRevoked) {
		t.Fatalf("LoadHeadGeneration after WAL reopen on revoked alpha: expected ErrRevoked, got %v", err)
	} else {
		var se *self.SuiError
		if !errors.As(err, &se) || se.Code != self.DiagPinChanged {
			t.Fatalf("LoadHeadGeneration after WAL reopen: expected DiagPinChanged, got %v", err)
		}
	}
	if _, err := sReopen.Reader().LoadGeneration(ctx, subj, "alpha", "gen-1"); err != nil {
		t.Fatalf("LoadGeneration historical after WAL reopen: %v", err)
	}
	// Advance clock past TTL -> old token from before restart rejected by WAL.
	clk.Advance(15 * time.Second)
	if err := sReopen.ValidatePublishFence(ctx, subj, epA, tokA); !errors.Is(err, self.ErrStaleOwner) {
		t.Fatalf("expired token after WAL reopen: expected ErrStaleOwner, got %v", err)
	}
	cBeta := makeGen(t, sReopen, subj, "beta", 1, "gen-b1", "", "op-b1", wm0, clk.Now())
	if _, err := sReopen.PublishWithFence(ctx, incA, epA, tokA, nil, cBeta); !errors.Is(err, self.ErrStaleOwner) {
		t.Fatalf("publish with expired token after WAL reopen: expected ErrStaleOwner, got %v", err)
	}
	// New epoch strictly > epA.
	epB, _, err := sReopen.AcquirePublishFence(ctx, subj, "inst-b", 10*time.Second)
	if err != nil || epB <= epA {
		t.Fatalf("epB = (%d, %v), want > %d", epB, err, epA)
	}
}

func TestRPCWALTwoClientsCrossPartitionFencing(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	w, err := wal.OpenCASStore(filepath.Join(dir, "wal"))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	sock := filepath.Join(dir, "cas.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := rpc.NewServer(w)
	go func() { _ = srv.Serve(ln) }()
	defer func() { _ = srv.Close() }()

	cA, err := rpc.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer cA.Close()
	cB, err := rpc.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer cB.Close()

	cfg := sharedstore.Config{Flags: self.FeatureFlags{SharedStore: true}}
	sA, err := pgwirecas.NewStore(cA, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer sA.Close()
	sB, err := pgwirecas.NewStore(cB, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer sB.Close()

	subj := self.Subject{Tenant: "demo", ID: "ada-01"}
	epA, tokA, err := sA.AcquirePublishFence(ctx, subj, "inst-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	epB, _, err := sB.AcquirePublishFence(ctx, subj, "inst-b", 30*time.Second)
	if err != nil || epB <= epA {
		t.Fatalf("epB = (%d, %v), want > %d", epB, err, epA)
	}
	wm, _ := self.ComputeRevocationWatermark(nil)
	now := time.Now().UTC()
	candA := makeGen(t, sA, subj, "beta", 1, "gen-a", "", "op-a", wm, now)
	incA := self.Incarnation{
		Schema: self.SchemaVersion, Subject: subj, InstanceID: "inst-a",
		Role: self.IncarnationRolePrimary, ConfigRef: self.ConfigRef{ID: "cfg-a"}, StartedAt: now,
	}
	if _, err := sA.PublishWithFence(ctx, incA, epA, tokA, nil, candA); !errors.Is(err, self.ErrStaleOwner) {
		t.Fatalf("RPC stale client A: expected ErrStaleOwner, got %v", err)
	}
	candB := makeGen(t, sB, subj, "beta", 1, "gen-b", "", "op-b", wm, now)
	incB := self.Incarnation{
		Schema: self.SchemaVersion, Subject: subj, InstanceID: "inst-b",
		Role: self.IncarnationRolePrimary, ConfigRef: self.ConfigRef{ID: "cfg-a"}, StartedAt: now,
	}
	if _, err := sB.Publish(ctx, incB, epB, nil, candB); err != nil {
		t.Fatalf("RPC client B publish: %v", err)
	}
}

func TestNilInnerRejectedAndNoReplaceDirective(t *testing.T) {
	if _, err := pgwirecas.New(nil); err == nil {
		t.Fatal("expected error for nil inner cas.Store")
	}
	raw, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatal(err)
	}
	for i, line := range strings.Split(string(raw), "\n") {
		tr := strings.TrimSpace(line)
		if strings.HasPrefix(tr, "//") {
			continue
		}
		if tr == "replace (" || strings.HasPrefix(tr, "replace ") || strings.HasPrefix(tr, "replace\t") {
			t.Fatalf("pgwirecas/go.mod:%d contains disallowed replace directive", i+1)
		}
	}
}

func makeGen(t *testing.T, s *sharedstore.Store, subj self.Subject, partition string, seq uint64, genID, parentID, opID, revWM string, now time.Time) self.Generation {
	t.Helper()
	ctx := context.Background()
	var facets [self.FacetCount]self.FacetRef
	for i, k := range self.AllFacetKinds() {
		raw := []byte(fmt.Sprintf(`{"facet":%q,"gen":%q}`, string(k), genID))
		d := self.DigestBytes(raw)
		if err := s.Put(ctx, d, raw); err != nil {
			t.Fatal(err)
		}
		facets[i] = self.FacetRef{
			Kind: k, Schema: self.SchemaVersion, LogicalDigest: d,
			ObjectRef: self.Ref{ID: string(k) + "-" + genID, Revision: "r1", Digest: d}, InputDependencies: []string{},
		}
	}
	idxRaw := []byte(fmt.Sprintf(`{"idx":%q}`, genID))
	idxD := self.DigestBytes(idxRaw)
	if err := s.Put(ctx, idxD, idxRaw); err != nil {
		t.Fatal(err)
	}
	cut := self.Cut{
		Subject: subj, Partition: partition,
		ApprovedManifestDigest: self.DigestBytes([]byte(`{"m":1}`)),
		MemoryPin:              "mem-1", PolicyRevision: "pol-1", DisclosureRevision: "disc-1",
		ConfigRef: self.ConfigRef{ID: "cfg-a"}, AsOf: now.UTC(),
		SourcePins: []self.SourcePin{{
			SourceID: "src-mem", Placement: "primary", Lineage: "l1", Role: "primary",
			Schema: "v1", Boundary: "b1", Revision: "r1",
			Digest: self.DigestBytes([]byte(`{"p":1}`)), Required: true, Coverage: self.CoverageComplete,
		}},
		RevocationWatermark: revWM,
	}
	logical, err := self.ComputeLogicalDigest(subj, partition, cut.PolicyRevision, cut.ConfigRef, facets, []self.SourceCoverage{}, []self.Conflict{})
	if err != nil {
		t.Fatal(err)
	}
	return self.Generation{
		Schema: self.SchemaVersion, Subject: subj, Partition: partition,
		Sequence: self.Uint64Str(seq), GenerationID: genID, ParentID: parentID,
		LogicalDigest: logical, Cut: cut, Facets: facets,
		Coverage: []self.SourceCoverage{}, Conflicts: []self.Conflict{},
		SourceIndexRef:   self.Ref{ID: "idx-" + genID, Revision: "r1", Digest: idxD},
		EvaluatorVersion: self.DefaultEvaluatorVersion, PublicationOperation: opID,
	}
}
