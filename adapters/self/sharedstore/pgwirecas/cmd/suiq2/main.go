// Command suiq2 runs a reproducible, synthetic, single-host distributed-fencing
// drill exercising Ada Sui S9 (C02, C10, C18, C19, C20) against pgwire/cas.
//
// Per catena-docs/ada/sui/conformance.md and handoff.md, single-host exercises
// (memory, WAL, or loopback Unix-socket RPC+WAL) NEVER establish physically
// independent two-host Q2 qualification; this binary always emits
// q2Qualified=false and qualification="single_host_only_q2_blocked".
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/ada/adapters/self/sharedstore"
	"github.com/WillBeebe/ada/adapters/self/sharedstore/pgwirecas"
	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/pgwire/cas"
	"github.com/WillBeebe/pgwire/cas/mem"
	"github.com/WillBeebe/pgwire/cas/rpc"
	"github.com/WillBeebe/pgwire/cas/wal"
)

type checkResult struct {
	ID     string   `json:"id"`
	Cases  []string `json:"cases"`
	Passed bool     `json:"passed"`
	Detail string   `json:"detail"`
}

type drillReport struct {
	Schema        string        `json:"schema"`
	Backend       string        `json:"backend"`
	BackendLevel  string        `json:"backendLevel"`
	Qualification string        `json:"qualification"`
	Q2Qualified   bool          `json:"q2Qualified"`
	Reason        string        `json:"reason"`
	Seed          int64         `json:"seed"`
	SyntheticOnly bool          `json:"syntheticOnly"`
	Passed        int           `json:"passed"`
	Failed        int           `json:"failed"`
	Checks        []checkResult `json:"checks"`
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

type harness struct {
	backend string
	level   string
	dir     string
	ownDir  bool
	sockDir string
	seed    int64
	clk     *fakeClock
	walDir  string
	closeFn func()
	newCAS  func() (cas.Store, func(), error)
	reopen  func() error
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("suiq2", flag.ContinueOnError)
	fs.SetOutput(stderr)
	backend := fs.String("backend", "wal", "CAS backend: mem, wal, or rpc-wal")
	walDir := fs.String("wal-dir", "", "optional WAL directory (temp dir created and removed if empty)")
	seed := fs.Int64("seed", 1, "deterministic synthetic seed")
	asJSON := fs.Bool("json", true, "emit structured JSON report")
	if err := fs.Parse(args); err != nil {
		return 1
	}
	if fs.NArg() != 0 {
		fmt.Fprintln(stderr, "suiq2: unexpected positional arguments")
		return 1
	}

	h, err := openHarness(*backend, *walDir, *seed)
	if err != nil {
		fmt.Fprintf(stderr, "suiq2: %v\n", err)
		return 1
	}
	defer h.cleanup()

	rep := drillReport{
		Schema:        "sui.q2-drill/v1",
		Backend:       h.backend,
		BackendLevel:  h.level,
		Qualification: "single_host_only_q2_blocked",
		Q2Qualified:   false,
		Reason:        "Single-host synthetic exercise cannot satisfy physically independent two-host Q2 qualification (conformance.md, handoff.md).",
		Seed:          *seed,
		SyntheticOnly: true,
		Checks:        make([]checkResult, 0, 6),
	}

	runCheck := func(id string, cases []string, fn func() (string, error)) {
		detail, cerr := fn()
		if cerr != nil {
			rep.Failed++
			rep.Checks = append(rep.Checks, checkResult{ID: id, Cases: cases, Passed: false, Detail: cerr.Error()})
			return
		}
		rep.Passed++
		rep.Checks = append(rep.Checks, checkResult{ID: id, Cases: cases, Passed: true, Detail: detail})
	}

	ctx := context.Background()
	runCheck("default_off_flag", []string{"C02"}, func() (string, error) { return checkDefaultOff(h) })
	runCheck("role_and_fork_isolation", []string{"C02", "C10"}, func() (string, error) { return checkRolesAndFork(ctx, h) })
	runCheck("concurrent_parent_race", []string{"C19"}, func() (string, error) { return checkConcurrentRace(ctx, h) })
	runCheck("cross_partition_fencing_and_expiry", []string{"C19"}, func() (string, error) { return checkFencingAndExpiry(ctx, h) })
	runCheck("lost_ack_and_lineage_eviction", []string{"C18", "C19"}, func() (string, error) { return checkLostAck(ctx, h) })
	runCheck("corrupt_object_and_reopen", []string{"C18", "C20"}, func() (string, error) { return checkCorruptAndReopen(ctx, h) })

	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(rep); err != nil {
			fmt.Fprintf(stderr, "suiq2: encode report: %v\n", err)
			return 1
		}
	} else {
		fmt.Fprintf(stdout, "suiq2 backend=%s passed=%d failed=%d qualification=%s\n", rep.Backend, rep.Passed, rep.Failed, rep.Qualification)
	}
	if rep.Failed > 0 {
		return 1
	}
	return 0
}

func openHarness(backend, walDir string, seed int64) (*harness, error) {
	clk := &fakeClock{t: time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)}
	h := &harness{backend: backend, seed: seed, clk: clk}
	switch backend {
	case "mem":
		h.level = "memory"
		ms := mem.New(mem.WithClock(clk.Now))
		h.closeFn = func() { _ = ms.Close() }
		h.newCAS = func() (cas.Store, func(), error) { return ms, func() {}, nil }
		return h, nil
	case "wal", "rpc-wal":
		if walDir == "" {
			d, err := os.MkdirTemp("", "suiq2-*")
			if err != nil {
				return nil, err
			}
			h.dir = d
			h.ownDir = true
			walDir = filepath.Join(d, "wal")
		} else {
			h.dir = walDir
		}
		h.walDir = walDir
		if backend == "wal" {
			h.level = "single_host_wal"
			var ws *wal.CASStore
			openWAL := func() error {
				if ws != nil {
					_ = ws.Close()
				}
				var err error
				ws, err = wal.OpenCASStore(h.walDir, wal.WithClock(clk.Now))
				return err
			}
			if err := openWAL(); err != nil {
				h.cleanup()
				return nil, err
			}
			h.closeFn = func() {
				if ws != nil {
					_ = ws.Close()
				}
			}
			h.newCAS = func() (cas.Store, func(), error) { return ws, func() {}, nil }
			h.reopen = openWAL
			return h, nil
		}
		h.level = "single_host_rpc_wal"
		sockDir, err := os.MkdirTemp("", "suiq2-sock-*")
		if err != nil {
			h.cleanup()
			return nil, err
		}
		h.sockDir = sockDir
		sock := filepath.Join(sockDir, "cas.sock")
		var ws *wal.CASStore
		var srv *rpc.Server
		openRPC := func() error {
			if srv != nil {
				_ = srv.Close()
			}
			if ws != nil {
				_ = ws.Close()
			}
			_ = os.Remove(sock)
			var err error
			ws, err = wal.OpenCASStore(h.walDir, wal.WithClock(clk.Now))
			if err != nil {
				return err
			}
			ln, err := net.Listen("unix", sock)
			if err != nil {
				_ = ws.Close()
				return err
			}
			srv = rpc.NewServer(ws)
			go func() { _ = srv.Serve(ln) }()
			return nil
		}
		if err := openRPC(); err != nil {
			h.cleanup()
			return nil, err
		}
		h.closeFn = func() {
			if srv != nil {
				_ = srv.Close()
			}
			if ws != nil {
				_ = ws.Close()
			}
			_ = os.Remove(sock)
		}
		h.newCAS = func() (cas.Store, func(), error) {
			c, err := rpc.Dial("unix", sock)
			if err != nil {
				return nil, nil, err
			}
			return c, func() { _ = c.Close() }, nil
		}
		h.reopen = openRPC
		return h, nil
	default:
		return nil, fmt.Errorf("unsupported backend %q (want mem, wal, or rpc-wal)", backend)
	}
}

func (h *harness) cleanup() {
	if h.closeFn != nil {
		h.closeFn()
	}
	if h.sockDir != "" {
		_ = os.RemoveAll(h.sockDir)
	}
	if h.ownDir && h.dir != "" {
		_ = os.RemoveAll(h.dir)
	}
}

func (h *harness) openStore(ns string, maxLineage, maxIntents int) (*sharedstore.Store, *sharedstore.FaultCAS, func(), error) {
	raw, done, err := h.newCAS()
	if err != nil {
		return nil, nil, nil, err
	}
	a, err := pgwirecas.New(raw)
	if err != nil {
		done()
		return nil, nil, nil, err
	}
	fc := sharedstore.NewFaultCAS(a)
	s, err := sharedstore.New(fc, sharedstore.Config{
		Flags:      self.FeatureFlags{SharedStore: true},
		Namespace:  fmt.Sprintf("%s-s%d", ns, h.seed),
		Clock:      h.clk.Now,
		MaxLineage: maxLineage,
		MaxIntents: maxIntents,
	})
	if err != nil {
		done()
		return nil, nil, nil, err
	}
	return s, fc, func() { _ = s.Close(); done() }, nil
}

func checkDefaultOff(h *harness) (string, error) {
	raw, done, err := h.newCAS()
	if err != nil {
		return "", err
	}
	defer done()
	if _, err := pgwirecas.NewStore(raw, sharedstore.Config{}); !errors.Is(err, sharedstore.ErrDisabled) {
		return "", fmt.Errorf("expected ErrDisabled, got %v", err)
	}
	return "default FeatureFlags{} rejected with ErrDisabled", nil
}

func checkRolesAndFork(ctx context.Context, h *harness) (string, error) {
	s, _, done, err := h.openStore("sui/q2-roles", 0, 0)
	if err != nil {
		return "", err
	}
	defer done()
	subj := self.Subject{Tenant: "demo", ID: "ada-01"}
	ep, tok, err := s.AcquirePublishFence(ctx, subj, "inst-a", 10*time.Second)
	if err != nil {
		return "", err
	}
	wm, _ := self.ComputeRevocationWatermark(nil)
	cand, err := stageGen(ctx, s, subj, "alpha", 1, "gen-1", "", "op-1", wm, h.clk.Now())
	if err != nil {
		return "", err
	}
	for _, r := range []self.IncarnationRole{self.IncarnationRoleStandby, self.IncarnationRoleDelegated, self.IncarnationRoleSpeculative} {
		inc := mkInc(subj, "inst-a", r, h.clk.Now())
		if _, err := s.PublishWithFence(ctx, inc, ep, tok, nil, cand); !errors.Is(err, self.ErrUnauthorized) {
			return "", fmt.Errorf("role %s not rejected: %v", r, err)
		}
	}
	if _, err := s.Publish(ctx, mkInc(subj, "inst-a", self.IncarnationRolePrimary, h.clk.Now()), ep, nil, cand); err != nil {
		return "", err
	}
	fork, err := self.Fork(subj, "ada-02", h.clk.Now(), nil)
	if err != nil {
		return "", err
	}
	if _, err := s.Reader().LoadObject(ctx, fork.Subject, "alpha", cand.Facets[0].ObjectRef.Digest); !errors.Is(err, self.ErrUnavailable) {
		return "", fmt.Errorf("forked subject read parent object: %v", err)
	}
	return "non-primary roles rejected; fork isolated from parent objects", nil
}

func checkConcurrentRace(ctx context.Context, h *harness) (string, error) {
	subj := self.Subject{Tenant: "demo", ID: "ada-01"}
	wm, _ := self.ComputeRevocationWatermark(nil)
	const n = 8
	start := make(chan struct{})
	var wins atomic.Int64
	var wg sync.WaitGroup
	wg.Add(n)
	for i := range n {
		go func(id int) {
			defer wg.Done()
			s, _, done, err := h.openStore("sui/q2-race", 0, 0)
			if err != nil {
				return
			}
			defer done()
			inst := fmt.Sprintf("inst-%d", id)
			c, err := stageGen(ctx, s, subj, "alpha", 1, fmt.Sprintf("gen-%d", id), "", fmt.Sprintf("op-%d", id), wm, h.clk.Now())
			if err != nil {
				return
			}
			<-start
			ep, _, err := s.AcquirePublishFence(ctx, subj, inst, 30*time.Second)
			if err != nil {
				return
			}
			if _, err := s.Publish(ctx, mkInc(subj, inst, self.IncarnationRolePrimary, h.clk.Now()), ep, nil, c); err == nil {
				wins.Add(1)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	if wins.Load() != 1 {
		return "", fmt.Errorf("expected 1 winner among %d racers, got %d", n, wins.Load())
	}
	return fmt.Sprintf("1/%d racers committed for expected parent nil", n), nil
}

func checkFencingAndExpiry(ctx context.Context, h *harness) (string, error) {
	sA, _, doneA, err := h.openStore("sui/q2-fence", 0, 0)
	if err != nil {
		return "", err
	}
	defer doneA()
	sB, _, doneB, err := h.openStore("sui/q2-fence", 0, 0)
	if err != nil {
		return "", err
	}
	defer doneB()
	subj := self.Subject{Tenant: "demo", ID: "ada-01"}
	wm, _ := self.ComputeRevocationWatermark(nil)
	epA, tokA, err := sA.AcquirePublishFence(ctx, subj, "inst-a", 10*time.Second)
	if err != nil {
		return "", err
	}
	epB, _, err := sB.AcquirePublishFence(ctx, subj, "inst-b", 5*time.Second)
	if err != nil || epB <= epA {
		return "", fmt.Errorf("handoff epoch %d not > %d (err=%v)", epB, epA, err)
	}
	cBeta, err := stageGen(ctx, sA, subj, "beta", 1, "gen-b", "", "op-b", wm, h.clk.Now())
	if err != nil {
		return "", err
	}
	if _, err := sA.PublishWithFence(ctx, mkInc(subj, "inst-a", self.IncarnationRolePrimary, h.clk.Now()), epA, tokA, nil, cBeta); !errors.Is(err, self.ErrStaleOwner) {
		return "", fmt.Errorf("stale A bypassed handoff on beta: %v", err)
	}
	h.clk.Advance(6 * time.Second)
	cExp, err := stageGen(ctx, sB, subj, "beta", 1, "gen-exp", "", "op-exp", wm, h.clk.Now())
	if err != nil {
		return "", err
	}
	if _, err := sB.Publish(ctx, mkInc(subj, "inst-b", self.IncarnationRolePrimary, h.clk.Now()), epB, nil, cExp); !errors.Is(err, self.ErrStaleOwner) {
		return "", fmt.Errorf("expired B lease accepted: %v", err)
	}
	return "cross-partition stale epoch and expired lease rejected", nil
}

func checkLostAck(ctx context.Context, h *harness) (string, error) {
	sA, fcA, doneA, err := h.openStore("sui/q2-ack", 2, 2)
	if err != nil {
		return "", err
	}
	defer doneA()
	sB, _, doneB, err := h.openStore("sui/q2-ack", 2, 2)
	if err != nil {
		return "", err
	}
	defer doneB()
	subj := self.Subject{Tenant: "demo", ID: "ada-01"}
	wm, _ := self.ComputeRevocationWatermark(nil)
	epA, _, err := sA.AcquirePublishFence(ctx, subj, "inst-a", 30*time.Second)
	if err != nil {
		return "", err
	}
	c1, err := stageGen(ctx, sA, subj, "alpha", 1, "gen-1", "", "op-1", wm, h.clk.Now())
	if err != nil {
		return "", err
	}
	key := sA.SubjectKey(subj)
	var dropped atomic.Bool
	fcA.SetFaultHook(func(_ context.Context, pt sharedstore.FaultPoint, k string) error {
		if pt == sharedstore.FaultAfterCASCommit && k == key && dropped.CompareAndSwap(false, true) {
			return errors.New("injected ack drop")
		}
		return nil
	})
	if _, err := sA.Publish(ctx, mkInc(subj, "inst-a", self.IncarnationRolePrimary, h.clk.Now()), epA, nil, c1); !errors.Is(err, self.ErrOutcomeUncertain) {
		return "", fmt.Errorf("expected ErrOutcomeUncertain, got %v", err)
	}
	fcA.ClearFaults()
	epB, _, err := sB.AcquirePublishFence(ctx, subj, "inst-b", 30*time.Second)
	if err != nil {
		return "", err
	}
	h1, ok, err := sB.GetHead(ctx, subj, "alpha")
	if err != nil || !ok {
		return "", fmt.Errorf("expected op-1 visible to B: %v", err)
	}
	incB := mkInc(subj, "inst-b", self.IncarnationRolePrimary, h.clk.Now())
	cur := h1
	for seq := uint64(2); seq <= 4; seq++ {
		h.clk.Advance(time.Second)
		cn, err := stageGen(ctx, sB, subj, "alpha", seq, fmt.Sprintf("gen-%d", seq), cur.GenerationID, fmt.Sprintf("op-%d", seq), wm, h.clk.Now())
		if err != nil {
			return "", err
		}
		cur, err = sB.Publish(ctx, incB, epB, &cur, cn)
		if err != nil {
			return "", err
		}
		if seq == 2 {
			r, err := sA.ReconcileOperation(ctx, sharedstore.ReconcileRequest{Subject: subj, Partition: "alpha", OperationID: "op-1", Candidate: &c1})
			if err != nil || r.Outcome != self.ReconcileCommitted || !r.ProvenInAncestry {
				return "", fmt.Errorf("expected committed in ancestry at seq 2: (%+v, %v)", r, err)
			}
		}
	}
	rEv, err := sA.ReconcileOperation(ctx, sharedstore.ReconcileRequest{Subject: subj, Partition: "alpha", OperationID: "op-1", Candidate: &c1})
	if err != nil || rEv.Outcome != self.ReconcileUncertain {
		return "", fmt.Errorf("expected uncertain after eviction: (%+v, %v)", rEv, err)
	}
	return "reconciled committed inside ring; held uncertain after ring eviction", nil
}

func checkCorruptAndReopen(ctx context.Context, h *harness) (string, error) {
	s, fc, done, err := h.openStore("sui/q2-reopen", 0, 0)
	if err != nil {
		return "", err
	}
	subj := self.Subject{Tenant: "demo", ID: "ada-01"}
	wm0, _ := self.ComputeRevocationWatermark(nil)
	ep, tok, err := s.AcquirePublishFence(ctx, subj, "inst-a", 5*time.Second)
	if err != nil {
		done()
		return "", err
	}
	c1, err := stageGen(ctx, s, subj, "alpha", 1, "gen-1", "", "op-1", wm0, h.clk.Now())
	if err != nil {
		done()
		return "", err
	}
	if _, err := s.Publish(ctx, mkInc(subj, "inst-a", self.IncarnationRolePrimary, h.clk.Now()), ep, nil, c1); err != nil {
		done()
		return "", err
	}
	fc.SetCorruptRead(s.ObjectKey(c1.Facets[0].ObjectRef.Digest), []byte(`{"bad":true}`))
	if _, _, _, err := s.Reader().LoadHeadGeneration(ctx, subj, "alpha"); !errors.Is(err, self.ErrCorrupt) {
		done()
		return "", fmt.Errorf("corrupt facet not rejected: %v", err)
	}
	fc.ClearFaults()
	if err := s.PutRevocation(ctx, self.RevocationRecord{
		Schema: self.SchemaVersion, ID: "rev-1", Subject: subj, Partition: "alpha",
		SourceID: "src-mem", Revision: 1, RevokedAt: h.clk.Now(),
	}); err != nil {
		done()
		return "", err
	}
	done()

	if h.reopen == nil {
		return "corrupt read rejected (mem backend has no durable reopen)", nil
	}
	if err := h.reopen(); err != nil {
		return "", err
	}
	s2, _, done2, err := h.openStore("sui/q2-reopen", 0, 0)
	if err != nil {
		return "", err
	}
	defer done2()
	wm1, err := s2.RevocationWatermark(ctx, subj, "alpha")
	if err != nil || wm1 == wm0 {
		return "", fmt.Errorf("revocation lost across reopen: %q (%v)", wm1, err)
	}
	h.clk.Advance(6 * time.Second)
	if err := s2.ValidatePublishFence(ctx, subj, ep, tok); !errors.Is(err, self.ErrStaleOwner) {
		return "", fmt.Errorf("expired pre-reopen fence accepted: %v", err)
	}
	return "corrupt read rejected; revocation and lease expiry survived reopen", nil
}

func mkInc(subj self.Subject, inst string, role self.IncarnationRole, now time.Time) self.Incarnation {
	return self.Incarnation{
		Schema: self.SchemaVersion, Subject: subj, InstanceID: inst,
		Role: role, ConfigRef: self.ConfigRef{ID: "cfg-a"}, StartedAt: now.UTC(),
	}
}

func stageGen(ctx context.Context, s *sharedstore.Store, subj self.Subject, part string, seq uint64, genID, parentID, opID, revWM string, now time.Time) (self.Generation, error) {
	var facets [self.FacetCount]self.FacetRef
	for i, k := range self.AllFacetKinds() {
		raw := []byte(fmt.Sprintf(`{"f":%q,"g":%q}`, string(k), genID))
		d := self.DigestBytes(raw)
		if err := s.Put(ctx, d, raw); err != nil {
			return self.Generation{}, err
		}
		facets[i] = self.FacetRef{
			Kind: k, Schema: self.SchemaVersion, LogicalDigest: d,
			ObjectRef: self.Ref{ID: string(k) + "-" + genID, Revision: "r1", Digest: d}, InputDependencies: []string{},
		}
	}
	idxRaw := []byte(fmt.Sprintf(`{"i":%q}`, genID))
	idxD := self.DigestBytes(idxRaw)
	if err := s.Put(ctx, idxD, idxRaw); err != nil {
		return self.Generation{}, err
	}
	cut := self.Cut{
		Subject: subj, Partition: part,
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
	logical, err := self.ComputeLogicalDigest(subj, part, cut.PolicyRevision, cut.ConfigRef, facets, []self.SourceCoverage{}, []self.Conflict{})
	if err != nil {
		return self.Generation{}, err
	}
	return self.Generation{
		Schema: self.SchemaVersion, Subject: subj, Partition: part,
		Sequence: self.Uint64Str(seq), GenerationID: genID, ParentID: parentID,
		LogicalDigest: logical, Cut: cut, Facets: facets,
		Coverage: []self.SourceCoverage{}, Conflicts: []self.Conflict{},
		SourceIndexRef:   self.Ref{ID: "idx-" + genID, Revision: "r1", Digest: idxD},
		EvaluatorVersion: self.DefaultEvaluatorVersion, PublicationOperation: opID,
	}, nil
}
