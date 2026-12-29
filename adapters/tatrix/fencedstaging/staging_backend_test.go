package fencedstaging

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada/tatrix"
	"github.com/WillBeebe/mater/checkpoint"
	"github.com/WillBeebe/pgwire/cas"
	"github.com/WillBeebe/pgwire/cas/wal"
)

type stagingCAS interface {
	LoadOrInit(controlDigest string) (tatrix.StagingIndex, error)
	PinCandidateCAS(expectedVersion uint64, n tatrix.Node, parentPinDigest, candidateName string, combinedFromPins []string) (tatrix.StagingIndex, tatrix.CandidatePin, error)
	PinCandidateWithPatchCAS(expectedVersion uint64, n tatrix.Node, parentPinDigest, candidateName, patchDigest string, combinedFromPins []string) (tatrix.StagingIndex, tatrix.CandidatePin, error)
	AdoptCAS(expectedVersion uint64, pinDigest string) (tatrix.StagingIndex, tatrix.CandidatePin, error)
	RollbackCAS(expectedVersion uint64, targetPinOrNode, reason string, parentEdgesByNode map[string][]string) (tatrix.StagingIndex, tatrix.CandidatePin, []string, error)
	VerifyAllObjects(ctx context.Context) (tatrix.PinAuditReport, error)
}

func structuredNode(id string, after ...string) tatrix.Node {
	return tatrix.Node{
		ID:                     id,
		After:                  after,
		Hypothesis:             "hypothesis-" + id,
		Baseline:               "control",
		Comparator:             "control-v1",
		PrimaryMetric:          "quality_score",
		SafetyLimits:           []tatrix.SafetyLimit{{Metric: "error_rate", MaxErrorRate: 0.05, MaxTailLatencyMS: 250}},
		ExposureWindow:         "24h",
		StoppingRule:           "sequential-sprt",
		ExpectedCostMillicents: 1000,
		RollbackPath:           "revert-" + id,
		Target:                 tatrix.TargetOffline,
		Origin:                 tatrix.OriginUser,
	}
}

func win(id string) tatrix.Result {
	return tatrix.Result{Decision: "advance", Candidate: id + "-on", Reason: "passed", Evidence: "fixture-" + id}
}

// faultInjectCASStore wraps a real cas.Store (e.g., *wal.CASStore) to inject
// deterministic interrupted responses and observe issued lease tokens so tests
// can prove raw lease material is never logged or persisted to disk.
type faultInjectCASStore struct {
	inner cas.Store

	mu             sync.Mutex
	failNextCAS    faultMode
	failErr        error
	observedTokens []string
	closeCalled    atomic.Bool
}

type faultMode int

const (
	faultNone faultMode = iota
	faultAfterCommit
	faultBeforeCommit
)

func (f *faultInjectCASStore) Get(ctx context.Context, key string) (cas.Entry, error) {
	return f.inner.Get(ctx, key)
}

func (f *faultInjectCASStore) BatchGet(ctx context.Context, keys []string) (map[string]cas.Entry, error) {
	return f.inner.BatchGet(ctx, keys)
}

func (f *faultInjectCASStore) CompareAndSwap(ctx context.Context, req cas.CASRequest) (cas.Entry, error) {
	f.mu.Lock()
	mode := f.failNextCAS
	err := f.failErr
	if mode != faultNone {
		f.failNextCAS = faultNone
	}
	f.mu.Unlock()

	if err == nil {
		err = context.DeadlineExceeded
	}
	switch mode {
	case faultBeforeCommit:
		return cas.Entry{}, err
	case faultAfterCommit:
		if _, casErr := f.inner.CompareAndSwap(ctx, req); casErr != nil {
			return cas.Entry{}, casErr
		}
		return cas.Entry{}, err
	default:
		return f.inner.CompareAndSwap(ctx, req)
	}
}

func (f *faultInjectCASStore) FenceLease(ctx context.Context, req cas.FenceRequest) (cas.Lease, error) {
	l, err := f.inner.FenceLease(ctx, req)
	if err == nil && l.Token != "" {
		f.mu.Lock()
		f.observedTokens = append(f.observedTokens, l.Token)
		f.mu.Unlock()
	}
	return l, err
}

func (f *faultInjectCASStore) Close() error {
	f.closeCalled.Store(true)
	return nil
}

func (f *faultInjectCASStore) setFault(mode faultMode, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failNextCAS = mode
	f.failErr = err
}

func (f *faultInjectCASStore) tokens() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.observedTokens...)
}

func runStagingLifecycleSequence(t *testing.T, st stagingCAS) ([]tatrix.StagingIndex, tatrix.PinAuditReport) {
	t.Helper()
	var snapshots []tatrix.StagingIndex

	idx, err := st.LoadOrInit("ctrl-digest-v1")
	if err != nil {
		t.Fatalf("LoadOrInit: %v", err)
	}
	snapshots = append(snapshots, idx)

	// Frozen control digest mutation must fail on both file and WAL.
	if _, err := st.LoadOrInit("ctrl-digest-mutated"); err == nil {
		t.Fatalf("expected error on mutated control digest")
	}

	// Pin node A (child of control) and adopt it.
	idx, pinA, err := st.PinCandidateCAS(idx.Version, tatrix.Node{ID: "feat-a", Features: []string{"alpha"}}, "", "alpha-v1", nil)
	if err != nil {
		t.Fatalf("PinCandidateCAS(feat-a): %v", err)
	}
	snapshots = append(snapshots, idx)

	idx, _, err = st.AdoptCAS(idx.Version, pinA.PinDigest)
	if err != nil {
		t.Fatalf("AdoptCAS(feat-a): %v", err)
	}
	snapshots = append(snapshots, idx)

	// Pin divergent sibling B from control -> AdoptCAS must reject with ErrCombinedTestRequired.
	idx, pinB, err := st.PinCandidateCAS(idx.Version, tatrix.Node{ID: "feat-b", Features: []string{"beta"}}, "", "beta-v1", nil)
	if err != nil {
		t.Fatalf("PinCandidateCAS(feat-b): %v", err)
	}
	snapshots = append(snapshots, idx)

	if _, _, err := st.AdoptCAS(idx.Version, pinB.PinDigest); !errors.Is(err, tatrix.ErrCombinedTestRequired) {
		t.Fatalf("expected ErrCombinedTestRequired for divergent sibling, got %v", err)
	}

	// Pin combined node AB with patch digest referencing both A and B -> AdoptCAS succeeds.
	idx, pinAB, err := st.PinCandidateWithPatchCAS(
		idx.Version,
		tatrix.Node{ID: "feat-ab", Features: []string{"alpha", "beta"}},
		pinA.PinDigest,
		"combined-ab",
		"sha256:patch-ab-001",
		[]string{pinA.PinDigest, pinB.PinDigest},
	)
	if err != nil {
		t.Fatalf("PinCandidateWithPatchCAS(feat-ab): %v", err)
	}
	snapshots = append(snapshots, idx)

	idx, _, err = st.AdoptCAS(idx.Version, pinAB.PinDigest)
	if err != nil {
		t.Fatalf("AdoptCAS(feat-ab): %v", err)
	}
	snapshots = append(snapshots, idx)

	// Pin linear descendant C on top of AB (plus unrelated sibling D pinned from control).
	idx, pinC, err := st.PinCandidateCAS(idx.Version, tatrix.Node{ID: "feat-c", Features: []string{"gamma"}}, pinAB.PinDigest, "gamma-v1", nil)
	if err != nil {
		t.Fatalf("PinCandidateCAS(feat-c): %v", err)
	}
	snapshots = append(snapshots, idx)

	idx, pinD, err := st.PinCandidateCAS(idx.Version, tatrix.Node{ID: "feat-d", Features: []string{"delta"}}, "", "delta-v1", nil)
	if err != nil {
		t.Fatalf("PinCandidateCAS(feat-d): %v", err)
	}
	snapshots = append(snapshots, idx)

	// Roll back feat-ab: must invalidate descendant feat-c, mark downstream node-after-c stale,
	// restore fallback pinA into ActivePins, and leave independent sibling feat-d non-stale & non-rolled-back.
	parentEdges := map[string][]string{
		"feat-c":       {"feat-ab"},
		"node-after-c": {"feat-c"},
		"feat-d":       {"control"},
	}
	idx, rolled, stale, err := st.RollbackCAS(idx.Version, pinAB.PinDigest, "regression_in_ab", parentEdges)
	if err != nil {
		t.Fatalf("RollbackCAS(feat-ab): %v", err)
	}
	if rolled.PinDigest != pinAB.PinDigest {
		t.Fatalf("rolled pin = %s, want %s", rolled.PinDigest, pinAB.PinDigest)
	}
	if !reflect.DeepEqual(stale, []string{"feat-c", "node-after-c"}) {
		t.Fatalf("stale nodes = %v, want [feat-c node-after-c]", stale)
	}
	if _, bad := idx.StaleNodes["feat-d"]; bad {
		t.Fatalf("independent sibling feat-d should not be marked stale: %+v", idx.StaleNodes)
	}
	if _, bad := idx.RolledBackPins[pinD.PinDigest]; bad {
		t.Fatalf("independent sibling pinD should not be rolled back")
	}
	snapshots = append(snapshots, idx)

	// Late input validation must reject stale node and rolled-back pins, and accept restored pinA/feat-d.
	if err := idx.ValidateLateInput("node-after-c", nil, ""); !errors.Is(err, tatrix.ErrRollbackFailed) {
		t.Fatalf("expected ValidateLateInput rejection for stale node, got %v", err)
	}
	if err := idx.ValidateLateInput("other", []string{pinC.PinDigest}, ""); !errors.Is(err, tatrix.ErrRollbackFailed) {
		t.Fatalf("expected ValidateLateInput rejection for descendant rolled-back pin, got %v", err)
	}
	if err := idx.ValidateLateInput("feat-d", []string{pinA.PinDigest}, pinD.PinDigest); err != nil {
		t.Fatalf("expected ValidateLateInput to accept independent sibling & restored fallback, got %v", err)
	}

	audit, err := st.VerifyAllObjects(t.Context())
	if err != nil {
		t.Fatalf("VerifyAllObjects: %v", err)
	}
	return snapshots, audit
}

// TestStagingFileAndWALIdenticalOutcomes proves identical StagingIndex state transitions,
// validation verdicts, audits, and full Tatrix RunWithOptions/Status/Why/Pause/Resume/Rollback
// replay across file mode and WAL mode.
func TestStagingFileAndWALIdenticalOutcomes(t *testing.T) {
	fileDir := t.TempDir()
	walDir := t.TempDir()

	fileStore := tatrix.NewCASStore(fileDir)
	walStore, err := OpenWALCASStore(walDir)
	if err != nil {
		t.Fatalf("OpenWALCASStore: %v", err)
	}
	defer func() { _ = walStore.Close() }()

	fileSnaps, fileAudit := runStagingLifecycleSequence(t, fileStore)
	walSnaps, walAudit := runStagingLifecycleSequence(t, walStore)

	if len(fileSnaps) != len(walSnaps) {
		t.Fatalf("snapshot count mismatch: file=%d wal=%d", len(fileSnaps), len(walSnaps))
	}
	for i := range fileSnaps {
		if !reflect.DeepEqual(fileSnaps[i], walSnaps[i]) {
			t.Fatalf("snapshot[%d] mismatch:\nfile=%+v\nwal =%+v", i, fileSnaps[i], walSnaps[i])
		}
	}
	if fileAudit.Version != walAudit.Version ||
		fileAudit.ControlDigest != walAudit.ControlDigest ||
		fileAudit.PinCount != walAudit.PinCount ||
		fileAudit.ActiveCount != walAudit.ActiveCount ||
		fileAudit.IndexDigest != walAudit.IndexDigest {
		t.Fatalf("audit mismatch:\nfile=%+v\nwal =%+v", fileAudit, walAudit)
	}

	// Verify independent active sibling preservation in BOTH backends (when two active pins exist
	// and one branch is rolled back, the independent active sibling stays active).
	for _, mode := range []tatrix.StagingBackend{tatrix.StagingBackendFile, tatrix.StagingBackendWAL} {
		t.Run("preserve_active_sibling_"+string(mode), func(t *testing.T) {
			d := t.TempDir()
			var st stagingCAS
			if mode == tatrix.StagingBackendWAL {
				s, err := OpenWALCASStore(d)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = s.Close() }()
				st = s
			} else {
				st = tatrix.NewCASStore(d)
			}
			idx, err := st.LoadOrInit("ctrl-sib")
			if err != nil {
				t.Fatal(err)
			}
			idx, p1, err := st.PinCandidateCAS(idx.Version, tatrix.Node{ID: "branch-1", Features: []string{"f1"}}, "", "c1", nil)
			if err != nil {
				t.Fatal(err)
			}
			idx, _, err = st.AdoptCAS(idx.Version, p1.PinDigest)
			if err != nil {
				t.Fatal(err)
			}
			idx, p2, err := st.PinCandidateCAS(idx.Version, tatrix.Node{ID: "branch-1-child", Features: []string{"f2"}}, p1.PinDigest, "c2", nil)
			if err != nil {
				t.Fatal(err)
			}
			idx, _, err = st.AdoptCAS(idx.Version, p2.PinDigest)
			if err != nil {
				t.Fatal(err)
			}
			// Roll back child -> restores p1 and keeps control anchored.
			idx, _, _, err = st.RollbackCAS(idx.Version, p2.PinDigest, "revert_child", map[string][]string{"branch-1-child": {"branch-1"}})
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(idx.ActivePins, []string{idx.ControlPin, p1.PinDigest}) {
				t.Fatalf("active pins = %v, want [%s %s]", idx.ActivePins, idx.ControlPin, p1.PinDigest)
			}
		})
	}

	// Full Tatrix RunWithOptions + Status + Why + Pause + Resume + Rollback + Replay parity.
	t.Run("full_tatrix_engine_and_replay_parity", func(t *testing.T) {
		pol := tatrix.DefaultStandingAuthorization("operator")
		pol.SharedSpendCeilingMillicents = 10_000_000
		root := structuredNode("root")
		root.Features = []string{"base"}
		child := structuredNode("child")
		child.After = []string{"root"}
		child.Features = []string{"ext"}
		leaf := structuredNode("leaf")
		leaf.After = []string{"child"}
		leaf.Features = []string{"leaf"}
		g := tatrix.Graph{
			Campaign: "parity-demo",
			Policy:   &pol,
			Nodes:    []tatrix.Node{root, child, leaf},
		}
		trial := func(ctx context.Context, req tatrix.Request) (tatrix.Result, error) {
			r := win(req.ID)
			r.RealizedImpactUSD = 50.0
			r.ImplCostUSD = 5.0
			return r, nil
		}

		runCampaign := func(enableWAL bool) (tatrix.Report, tatrix.Report, tatrix.Report, tatrix.StagingIndex, tatrix.WhyExplanation) {
			fixedNow := func() time.Time { return time.Date(2026, 12, 26, 13, 0, 0, 0, time.UTC) }
			dir := t.TempDir()
			if enableWAL {
				if _, err := EnableWALStagingBackend(t.Context(), dir); err != nil {
					t.Fatalf("EnableWALStagingBackend: %v", err)
				}
			}
			rep1, err := tatrix.RunWithOptions(t.Context(), dir, g, "eval-pin-1", trial, tatrix.RunOptions{SortBy: "realized", SortDesc: true, AutoAdoptWins: true, Now: fixedNow})
			if err != nil {
				t.Fatalf("RunWithOptions(wal=%v): %v", enableWAL, err)
			}
			// Delete report.json and rebuild via Status to prove existing replay works identically.
			if err := os.Remove(filepath.Join(dir, "report.json")); err != nil && !os.IsNotExist(err) {
				t.Fatalf("remove report.json: %v", err)
			}
			rebuilt, err := tatrix.Status(t.Context(), dir, "realized", true)
			if err != nil {
				t.Fatalf("Status replay(wal=%v): %v", enableWAL, err)
			}
			if !reflect.DeepEqual(rebuilt.LiveTree, rep1.LiveTree) || !reflect.DeepEqual(rebuilt.Ledger, rep1.Ledger) || !reflect.DeepEqual(rebuilt.Portfolio, rep1.Portfolio) {
				t.Fatalf("Status replay diverged from RunWithOptions (wal=%v)", enableWAL)
			}
			why, err := tatrix.Why(t.Context(), dir, "leaf")
			if err != nil {
				t.Fatalf("Why(wal=%v): %v", enableWAL, err)
			}
			paused, err := tatrix.Pause(t.Context(), dir, "operator_check")
			if err != nil || !paused.Paused {
				t.Fatalf("Pause(wal=%v): paused=%v err=%v", enableWAL, paused.Paused, err)
			}
			resumed, err := tatrix.Resume(t.Context(), dir, trial, tatrix.RunOptions{SortBy: "realized", SortDesc: true, AutoAdoptWins: true, Now: fixedNow})
			if err != nil || resumed.Paused {
				t.Fatalf("Resume(wal=%v): paused=%v err=%v", enableWAL, resumed.Paused, err)
			}
			rolledRep, err := tatrix.Rollback(t.Context(), dir, "child", "parity_rollback", tatrix.RunOptions{SortBy: "realized", SortDesc: true, Now: fixedNow})
			if err != nil {
				t.Fatalf("Rollback(wal=%v): %v", enableWAL, err)
			}
			idx, err := tatrix.NewCASStore(dir).LoadOrInit("")
			if err != nil {
				t.Fatalf("LoadOrInit after rollback(wal=%v): %v", enableWAL, err)
			}
			if enableWAL {
				if _, err := os.Stat(filepath.Join(dir, "cas", "index.json")); !os.IsNotExist(err) {
					t.Fatalf("WAL mode should not create cas/index.json during normal run")
				}
				if _, err := os.Stat(filepath.Join(dir, "cas", "wal", "wal.log")); err != nil {
					t.Fatalf("expected WAL file in cas/wal/wal.log: %v", err)
				}
			}
			return rep1, rebuilt, rolledRep, idx, why
		}

		fRun, fRebuilt, fRoll, fIdx, fWhy := runCampaign(false)
		wRun, wRebuilt, wRoll, wIdx, wWhy := runCampaign(true)

		if !reflect.DeepEqual(fRun, wRun) {
			fb, _ := json.MarshalIndent(fRun, "", "  ")
			wb, _ := json.MarshalIndent(wRun, "", "  ")
			t.Fatalf("RunWithOptions report mismatch between file and WAL:\nfile=%s\nwal=%s", fb, wb)
		}
		if !reflect.DeepEqual(fRebuilt, wRebuilt) {
			t.Fatalf("Status replay report mismatch between file and WAL")
		}
		if !reflect.DeepEqual(fRoll, wRoll) {
			t.Fatalf("Rollback report mismatch between file and WAL")
		}
		if !reflect.DeepEqual(fIdx, wIdx) {
			t.Fatalf("StagingIndex mismatch after full campaign:\nfile=%+v\nwal =%+v", fIdx, wIdx)
		}
		if !reflect.DeepEqual(fWhy, wWhy) {
			t.Fatalf("Why mismatch:\nfile=%+v\nwal =%+v", fWhy, wWhy)
		}
	})
}

// TestStagingConflictingWritersSingleWinner verifies that concurrent writers racing
// on the same expectedVersion produce exactly ONE winner and zero silent overwrites.
func TestStagingConflictingWritersSingleWinner(t *testing.T) {
	dir := t.TempDir()
	ws, err := wal.OpenCASStore(filepath.Join(dir, "cas", "wal"))
	if err != nil {
		t.Fatalf("wal.OpenCASStore: %v", err)
	}
	defer func() { _ = ws.Close() }()

	host, err := NewCASStoreWithConfig(dir, CASStoreConfig{
		Backend: tatrix.StagingBackendInjected,
		Store:   ws,
		Owner:   "host-init",
	})
	if err != nil {
		t.Fatalf("NewCASStoreWithConfig: %v", err)
	}
	baseIdx, err := host.LoadOrInit("ctrl-race")
	if err != nil {
		t.Fatalf("LoadOrInit: %v", err)
	}

	const writers = 8
	start := make(chan struct{})
	// A writer that first reads after the winner commits fails before
	// staging an object. To exercise orphan cleanup for every losing pin,
	// race the commits only once every object has been written.
	var staged atomic.Int32
	allStaged := make(chan struct{})
	beforeCommit := func(tatrix.StagingIndex, *tatrix.CandidatePin) error {
		if staged.Add(1) == writers {
			close(allStaged)
		}
		select {
		case <-allStaged:
			return nil
		case <-time.After(5 * time.Second):
			return errors.New("not all racers staged a candidate")
		}
	}
	var wg sync.WaitGroup
	var winners atomic.Int32
	var conflicts atomic.Int32
	errs := make(chan error, writers)

	for i := 0; i < writers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			w, wErr := NewCASStoreWithConfig(dir, CASStoreConfig{
				Backend:           tatrix.StagingBackendInjected,
				Store:             ws,
				Owner:             fmt.Sprintf("racer-%d", i),
				BeforeIndexCommit: beforeCommit,
			})
			if wErr != nil {
				errs <- wErr
				return
			}
			<-start
			_, _, err := w.PinCandidateCAS(
				baseIdx.Version,
				tatrix.Node{ID: fmt.Sprintf("cand-%d", i), Features: []string{fmt.Sprintf("f-%d", i)}},
				"",
				fmt.Sprintf("cand-%d", i),
				nil,
			)
			if err == nil {
				winners.Add(1)
				return
			}
			if errors.Is(err, tatrix.ErrCASConflict) || errors.Is(err, tatrix.ErrStagingFenced) {
				conflicts.Add(1)
				return
			}
			errs <- fmt.Errorf("racer-%d unexpected err: %w", i, err)
		}()
	}

	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	if winners.Load() != 1 {
		t.Fatalf("winners = %d, want exactly 1", winners.Load())
	}
	if conflicts.Load() != writers-1 {
		t.Fatalf("conflicts/fenced = %d, want %d", conflicts.Load(), writers-1)
	}

	after, err := host.LoadOrInit("ctrl-race")
	if err != nil {
		t.Fatalf("LoadOrInit after race: %v", err)
	}
	if after.Version != baseIdx.Version+1 {
		t.Fatalf("version after race = %d, want %d", after.Version, baseIdx.Version+1)
	}
	if len(after.Pins) != len(baseIdx.Pins)+1 {
		t.Fatalf("pins after race = %d, want %d", len(after.Pins), len(baseIdx.Pins)+1)
	}
	if _, err := host.VerifyAllObjects(t.Context()); err != nil {
		t.Fatalf("VerifyAllObjects after race: %v", err)
	}
	// Clean up unreferenced losing pin objects left by losing racers.
	rec, err := host.RecoverOrphanObjects(t.Context())
	if err != nil {
		t.Fatalf("RecoverOrphanObjects after race: %v", err)
	}
	if len(rec.OrphanFilesRemoved) != writers-1 {
		t.Fatalf("removed orphans = %d, want %d", len(rec.OrphanFilesRemoved), writers-1)
	}

	// Also verify concurrent AdoptCAS race on two staged pins produces exactly one winner.
	var winningPin string
	for d := range after.Pins {
		if d != after.ControlPin {
			winningPin = d
			break
		}
	}
	adoptStart := make(chan struct{})
	var adoptWG sync.WaitGroup
	var adoptWinners atomic.Int32
	var adoptConflicts atomic.Int32
	adoptErrs := make(chan error, 4)
	for i := 0; i < 4; i++ {
		i := i
		adoptWG.Add(1)
		go func() {
			defer adoptWG.Done()
			w, wErr := NewCASStoreWithConfig(dir, CASStoreConfig{
				Backend: tatrix.StagingBackendInjected,
				Store:   ws,
				Owner:   fmt.Sprintf("adopter-%d", i),
			})
			if wErr != nil {
				adoptErrs <- wErr
				return
			}
			<-adoptStart
			_, _, err := w.AdoptCAS(after.Version, winningPin)
			if err == nil {
				adoptWinners.Add(1)
				return
			}
			if errors.Is(err, tatrix.ErrCASConflict) || errors.Is(err, tatrix.ErrStagingFenced) {
				adoptConflicts.Add(1)
				return
			}
			adoptErrs <- fmt.Errorf("adopter-%d unexpected err: %w", i, err)
		}()
	}
	close(adoptStart)
	adoptWG.Wait()
	close(adoptErrs)
	for err := range adoptErrs {
		t.Fatal(err)
	}
	if adoptWinners.Load() != 1 || adoptConflicts.Load() != 3 {
		t.Fatalf("AdoptCAS race: winners=%d conflicts=%d, want 1 and 3", adoptWinners.Load(), adoptConflicts.Load())
	}

	// Also verify host-injected cas.Store is NEVER closed by Store.Close().
	if err := host.Close(); err != nil {
		t.Fatalf("host.Close: %v", err)
	}
	if _, err := ws.Get(t.Context(), "nonexistent-probe"); !errors.Is(err, cas.ErrNotFound) {
		t.Fatalf("expected injected WAL store to stay open after host.Close, got %v", err)
	}
}

// TestStagingStaleLeaseRejection verifies monotonic epoch fencing across writers,
// WAL close/reopen persistence of fencing state, fake-clock lease expiration,
// and StrictLease enforcement.
func TestStagingStaleLeaseRejection(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	walPath := filepath.Join(dir, "cas", "wal")
	ws, err := wal.OpenCASStore(walPath, wal.WithClock(clock))
	if err != nil {
		t.Fatalf("wal.OpenCASStore: %v", err)
	}
	spy := &faultInjectCASStore{inner: ws}

	writerA, err := NewCASStoreWithConfig(dir, CASStoreConfig{
		Backend:     tatrix.StagingBackendInjected,
		Store:       spy,
		Owner:       "writer-a",
		LeaseTTL:    10 * time.Second,
		Clock:       clock,
		StrictLease: true,
	})
	if err != nil {
		t.Fatalf("NewCASStoreWithConfig(A): %v", err)
	}

	// StrictLease must reject writes before AcquireIndexLease.
	if _, err := writerA.LoadOrInit("ctrl-lease"); !errors.Is(err, tatrix.ErrStagingInvalidLease) || !errors.Is(err, checkpoint.ErrInvalidLease) {
		t.Fatalf("expected ErrStagingInvalidLease without lease in StrictLease mode, got %v", err)
	}

	leaseA, err := writerA.AcquireIndexLease(t.Context(), "writer-a", 10*time.Second)
	if err != nil {
		t.Fatalf("AcquireIndexLease(A): %v", err)
	}
	idx, err := writerA.LoadOrInit("ctrl-lease")
	if err != nil {
		t.Fatalf("LoadOrInit(A): %v", err)
	}
	idx, pinA, err := writerA.PinCandidateCAS(idx.Version, tatrix.Node{ID: "n1", Features: []string{"f1"}}, "", "c1", nil)
	if err != nil {
		t.Fatalf("PinCandidateCAS(A): %v", err)
	}

	// Writer B acquires newer epoch, fencing writer A.
	writerB, err := NewCASStoreWithConfig(dir, CASStoreConfig{
		Backend:     tatrix.StagingBackendInjected,
		Store:       spy,
		Owner:       "writer-b",
		LeaseTTL:    10 * time.Second,
		Clock:       clock,
		StrictLease: true,
	})
	if err != nil {
		t.Fatalf("NewCASStoreWithConfig(B): %v", err)
	}
	leaseB, err := writerB.AcquireIndexLease(t.Context(), "writer-b", 10*time.Second)
	if err != nil {
		t.Fatalf("AcquireIndexLease(B): %v", err)
	}
	if leaseB.Epoch <= leaseA.Epoch {
		t.Fatalf("expected monotonic epoch: B=%d <= A=%d", leaseB.Epoch, leaseA.Epoch)
	}

	// Stale writer A must be fenced on Pin, Adopt, and Rollback.
	_, _, pinErr := writerA.PinCandidateCAS(idx.Version, tatrix.Node{ID: "stale-pin", Features: []string{"fs"}}, "", "cs", nil)
	if !errors.Is(pinErr, tatrix.ErrStagingFenced) || !errors.Is(pinErr, checkpoint.ErrFenced) {
		t.Fatalf("expected ErrStagingFenced on stale Pin, got %v", pinErr)
	}
	_, _, adoptErr := writerA.AdoptCAS(idx.Version, pinA.PinDigest)
	if !errors.Is(adoptErr, tatrix.ErrStagingFenced) || !errors.Is(adoptErr, checkpoint.ErrFenced) {
		t.Fatalf("expected ErrStagingFenced on stale Adopt, got %v", adoptErr)
	}
	_, _, _, rbErr := writerA.RollbackCAS(idx.Version, pinA.PinDigest, "stale_rb", nil)
	if !errors.Is(rbErr, tatrix.ErrStagingFenced) || !errors.Is(rbErr, checkpoint.ErrFenced) {
		t.Fatalf("expected ErrStagingFenced on stale Rollback, got %v", rbErr)
	}

	// Writer B succeeds cleanly with its active lease.
	idx, _, err = writerB.AdoptCAS(idx.Version, pinA.PinDigest)
	if err != nil {
		t.Fatalf("AdoptCAS(B): %v", err)
	}

	// Close & reopen WAL: verify index & fencing epoch survive reopen.
	if err := ws.Close(); err != nil {
		t.Fatalf("ws.Close: %v", err)
	}
	wsReopened, err := wal.OpenCASStore(walPath, wal.WithClock(clock))
	if err != nil {
		t.Fatalf("wal.OpenCASStore(reopen): %v", err)
	}
	defer func() { _ = wsReopened.Close() }()

	staleReopen, err := NewCASStoreWithConfig(dir, CASStoreConfig{
		Backend:     tatrix.StagingBackendInjected,
		Store:       wsReopened,
		Clock:       clock,
		StrictLease: true,
	})
	if err != nil {
		t.Fatalf("NewCASStoreWithConfig(staleReopen): %v", err)
	}
	staleReopen.SetIndexLease(leaseA)
	loadedAfterReopen, err := staleReopen.LoadOrInit("ctrl-lease")
	if err != nil {
		t.Fatalf("LoadOrInit after reopen: %v", err)
	}
	if !reflect.DeepEqual(loadedAfterReopen, idx) {
		t.Fatalf("reopened index mismatch: got %+v want %+v", loadedAfterReopen, idx)
	}
	if _, _, err := staleReopen.PinCandidateCAS(idx.Version, tatrix.Node{ID: "after-reopen"}, "", "ar", nil); !errors.Is(err, tatrix.ErrStagingFenced) {
		t.Fatalf("expected ErrStagingFenced after WAL reopen for stale leaseA, got %v", err)
	}

	// Advance fake clock past leaseB's TTL: writerB's lease must fail with ErrStagingLeaseExpired.
	advance(11 * time.Second)
	expiredWriter, err := NewCASStoreWithConfig(dir, CASStoreConfig{
		Backend:     tatrix.StagingBackendInjected,
		Store:       wsReopened,
		Clock:       clock,
		StrictLease: true,
	})
	if err != nil {
		t.Fatalf("NewCASStoreWithConfig(expired): %v", err)
	}
	expiredWriter.SetIndexLease(leaseB)
	_, _, expErr := expiredWriter.PinCandidateCAS(idx.Version, tatrix.Node{ID: "after-expiry"}, "", "ae", nil)
	if !errors.Is(expErr, tatrix.ErrStagingLeaseExpired) || !errors.Is(expErr, checkpoint.ErrExpiredLease) {
		t.Fatalf("expected ErrStagingLeaseExpired after TTL expiry, got %v", expErr)
	}

	// Zero lease material logging invariant: none of the observed raw lease tokens
	// may appear in returned errors or any JSON file under <dir>/cas.
	allErrs := strings.Join([]string{
		fmt.Sprint(pinErr),
		fmt.Sprint(adoptErr),
		fmt.Sprint(rbErr),
		fmt.Sprint(expErr),
		fmt.Sprint(leaseA),
		fmt.Sprint(leaseB),
	}, "\n")
	for _, tok := range spy.tokens() {
		if strings.Contains(allErrs, tok) {
			t.Fatalf("raw lease token leaked into error/redacted lease string")
		}
	}
	if spy.closeCalled.Load() {
		t.Fatalf("Store must never close injected cas.Store")
	}
}

// TestStagingCrashBetweenObjectWriteAndIndexCASOrphanRecovery verifies:
// (1) immutable <pinDigest>.json is written & verified BEFORE conditional index CAS;
// (2) crashing between object write and index CAS leaves the index unchanged;
// (3) RecoverOrphanObjects removes only unreferenced orphans and preserves committed pins;
// (4) idempotent re-pin reuses verified immutable object; tampered objects fail closed.
func TestStagingCrashBetweenObjectWriteAndIndexCASOrphanRecovery(t *testing.T) {
	dir := t.TempDir()
	crashErr := errors.New("simulated_power_loss_before_index_cas")
	var crashNext atomic.Bool
	var observedWrittenPin string

	st, err := OpenWALCASStore(dir, func(cfg *CASStoreConfig) {
		cfg.BeforeIndexCommit = func(idx tatrix.StagingIndex, writtenPin *tatrix.CandidatePin) error {
			if !crashNext.Load() {
				return nil
			}
			crashNext.Store(false)
			if writtenPin == nil {
				return errors.New("expected non-nil writtenPin before index commit")
			}
			// Assert immutable object already exists and passes verification on disk BEFORE CAS!
			if _, err := tatrix.VerifyPinObjectOnDisk(filepath.Join(dir, "cas"), *writtenPin); err != nil {
				return fmt.Errorf("object not written/verified before index CAS: %w", err)
			}
			observedWrittenPin = writtenPin.PinDigest
			return crashErr
		}
	})
	if err != nil {
		t.Fatalf("OpenWALCASStore: %v", err)
	}
	defer func() { _ = st.Close() }()

	idx, err := st.LoadOrInit("ctrl-crash")
	if err != nil {
		t.Fatalf("LoadOrInit: %v", err)
	}
	idx, committedPin, err := st.PinCandidateCAS(idx.Version, tatrix.Node{ID: "committed", Features: []string{"ok"}}, "", "ok-v1", nil)
	if err != nil {
		t.Fatalf("PinCandidateCAS(committed): %v", err)
	}

	// Arm crash between immutable object write and index CAS.
	crashNext.Store(true)
	_, _, err = st.PinCandidateCAS(idx.Version, tatrix.Node{ID: "orphaned", Features: []string{"orph"}}, "", "orph-v1", nil)
	if !errors.Is(err, crashErr) {
		t.Fatalf("expected crashErr, got %v", err)
	}
	if observedWrittenPin == "" {
		t.Fatalf("expected BeforeIndexCommit hook to observe written orphan pin")
	}

	// Index must remain at prior version without the orphaned pin.
	afterCrash, err := st.LoadOrInit("ctrl-crash")
	if err != nil {
		t.Fatalf("LoadOrInit after crash: %v", err)
	}
	if afterCrash.Version != idx.Version {
		t.Fatalf("index version changed across crash: got %d want %d", afterCrash.Version, idx.Version)
	}
	if _, exists := afterCrash.Pins[observedWrittenPin]; exists {
		t.Fatalf("uncommitted orphan pin %s should not exist in index", observedWrittenPin)
	}

	// Orphan file exists on disk while VerifyAllObjects still passes for committed index.
	orphanPath := filepath.Join(dir, "cas", observedWrittenPin+".json")
	if _, err := os.Stat(orphanPath); err != nil {
		t.Fatalf("expected orphan object file %s on disk: %v", orphanPath, err)
	}
	if _, err := st.VerifyAllObjects(t.Context()); err != nil {
		t.Fatalf("VerifyAllObjects after crash: %v", err)
	}

	// RecoverOrphanObjects removes ONLY the unreferenced orphan and keeps committed objects.
	rec, err := st.RecoverOrphanObjects(t.Context())
	if err != nil {
		t.Fatalf("RecoverOrphanObjects: %v", err)
	}
	wantRemoved := []string{observedWrittenPin + ".json"}
	if !reflect.DeepEqual(rec.OrphanFilesRemoved, wantRemoved) {
		t.Fatalf("OrphanFilesRemoved = %v, want %v", rec.OrphanFilesRemoved, wantRemoved)
	}
	if _, err := os.Stat(orphanPath); !os.IsNotExist(err) {
		t.Fatalf("expected orphan file to be removed, stat err = %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "cas", committedPin.PinDigest+".json")); err != nil {
		t.Fatalf("committed pin object must remain intact: %v", err)
	}

	// Crash again, do NOT sweep, and verify idempotent retry reuses the verified immutable object.
	crashNext.Store(true)
	if _, _, err := st.PinCandidateCAS(afterCrash.Version, tatrix.Node{ID: "retry-node", Features: []string{"r"}}, "", "r-v1", nil); !errors.Is(err, crashErr) {
		t.Fatalf("expected second crashErr, got %v", err)
	}
	retriedIdx, retriedPin, err := st.PinCandidateCAS(afterCrash.Version, tatrix.Node{ID: "retry-node", Features: []string{"r"}}, "", "r-v1", nil)
	if err != nil {
		t.Fatalf("idempotent retry after crash failed: %v", err)
	}
	if retriedPin.PinDigest != observedWrittenPin || retriedIdx.Version != afterCrash.Version+1 {
		t.Fatalf("unexpected retry result: pin=%s ver=%d", retriedPin.PinDigest, retriedIdx.Version)
	}

	// Tampering with an immutable object on disk must fail closed with ErrCorruptPinObject.
	tamperPath := filepath.Join(dir, "cas", retriedPin.PinDigest+".json")
	tampered := retriedPin
	tampered.Candidate = "tampered-candidate"
	if err := tatrix.SaveJSON(tamperPath, tampered); err != nil {
		t.Fatalf("save tampered object: %v", err)
	}
	if _, _, err := st.AdoptCAS(retriedIdx.Version, retriedPin.PinDigest); !errors.Is(err, tatrix.ErrCorruptPinObject) {
		t.Fatalf("expected ErrCorruptPinObject on tampered pin adopt, got %v", err)
	}
	if _, err := st.VerifyAllObjects(t.Context()); !errors.Is(err, tatrix.ErrCorruptPinObject) {
		t.Fatalf("expected ErrCorruptPinObject from VerifyAllObjects, got %v", err)
	}
}

// TestStagingInterruptedResponseReconciliation exercises:
// (A) Commit succeeded before response timeout -> automatic read-back reconciliation;
// (B) Commit succeeded with auto-reconcile disabled -> durable hold, refusal of fallback/export/mutations,
//
//	and ReconcilePendingWrite after reopen;
//
// (C) Timeout BEFORE commit -> ReconcilePendingWrite holds (never treated as absence), refuses fallback,
//
//	and FenceAndResolvePendingWrite fences the interrupted epoch and commits cleanly.
func TestStagingInterruptedResponseReconciliation(t *testing.T) {
	t.Run("auto_readback_after_committed_timeout", func(t *testing.T) {
		dir := t.TempDir()
		ws, err := wal.OpenCASStore(filepath.Join(dir, "cas", "wal"))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ws.Close() }()
		faulty := &faultInjectCASStore{inner: ws}

		st, err := NewCASStoreWithConfig(dir, CASStoreConfig{
			Backend: tatrix.StagingBackendInjected,
			Store:   faulty,
		})
		if err != nil {
			t.Fatal(err)
		}
		idx, err := st.LoadOrInit("ctrl-auto")
		if err != nil {
			t.Fatal(err)
		}

		// Commit succeeds on WAL, then returns DeadlineExceeded; auto read-back must reconcile cleanly.
		faulty.setFault(faultAfterCommit, context.DeadlineExceeded)
		idx2, pin, err := st.PinCandidateCAS(idx.Version, tatrix.Node{ID: "auto-rec", Features: []string{"a"}}, "", "a-v1", nil)
		if err != nil {
			t.Fatalf("expected automatic read-back reconciliation, got error: %v", err)
		}
		if idx2.Version != idx.Version+1 || idx2.Pins[pin.PinDigest].NodeID != "auto-rec" {
			t.Fatalf("unexpected reconciled index: %+v", idx2)
		}
		pending, err := st.HasPendingAmbiguousWrite()
		if err != nil || pending {
			t.Fatalf("expected no pending hold after auto-reconcile: pending=%v err=%v", pending, err)
		}
	})

	t.Run("held_ambiguous_committed_then_reconcile_after_reopen", func(t *testing.T) {
		dir := t.TempDir()
		// Seed a stale file-mode index.json to prove we NEVER fall back to a stale file after ambiguous write.
		staleFileStore := tatrix.NewCASStore(dir)
		staleIdx, err := staleFileStore.LoadOrInit("ctrl-held")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := EnableWALStagingBackend(t.Context(), dir); err != nil {
			t.Fatal(err)
		}

		walPath := filepath.Join(dir, "cas", "wal")
		ws, err := wal.OpenCASStore(walPath)
		if err != nil {
			t.Fatal(err)
		}
		faulty := &faultInjectCASStore{inner: ws}

		st, err := NewCASStoreWithConfig(dir, CASStoreConfig{
			Backend:              tatrix.StagingBackendInjected,
			Store:                faulty,
			DisableAutoReconcile: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Advance to v2 cleanly while stale file index.json stays at v1.
		idx2, _, err := st.PinCandidateCAS(staleIdx.Version, tatrix.Node{ID: "n2", Features: []string{"f2"}}, "", "c2", nil)
		if err != nil {
			t.Fatal(err)
		}

		// Commit v3 lands on WAL, then response drops with auto-reconcile disabled -> durable hold!
		faulty.setFault(faultAfterCommit, context.DeadlineExceeded)
		_, _, err = st.PinCandidateCAS(idx2.Version, tatrix.Node{ID: "n3", Features: []string{"f3"}}, "", "c3", nil)
		if !errors.Is(err, tatrix.ErrStagingUncertainCommit) || !errors.Is(err, checkpoint.ErrUncertainCommit) {
			t.Fatalf("expected ErrStagingUncertainCommit, got %v", err)
		}
		pending, err := st.HasPendingAmbiguousWrite()
		if err != nil || !pending {
			t.Fatalf("expected pending ambiguous write hold: pending=%v err=%v", pending, err)
		}

		// Inspect pending_ambiguous.json: must NEVER contain any raw lease token!
		rawPending, err := os.ReadFile(filepath.Join(dir, "cas", tatrix.StagingPendingWriteFile))
		if err != nil {
			t.Fatalf("read pending_ambiguous.json: %v", err)
		}
		for _, tok := range faulty.tokens() {
			if strings.Contains(string(rawPending), tok) {
				t.Fatalf("raw lease token leaked into pending_ambiguous.json")
			}
		}

		// Every normal read/write/sweep/export — AND forced file-mode fallback — MUST refuse with ErrAmbiguousWritePending!
		if _, err := st.LoadOrInit("ctrl-held"); !errors.Is(err, tatrix.ErrAmbiguousWritePending) {
			t.Fatalf("LoadOrInit must refuse while pending: %v", err)
		}
		if _, _, err := st.PinCandidateCAS(idx2.Version, tatrix.Node{ID: "n4"}, "", "c4", nil); !errors.Is(err, tatrix.ErrAmbiguousWritePending) {
			t.Fatalf("PinCandidateCAS must refuse while pending: %v", err)
		}
		if _, err := st.RecoverOrphanObjects(t.Context()); !errors.Is(err, tatrix.ErrAmbiguousWritePending) {
			t.Fatalf("RecoverOrphanObjects must refuse while pending: %v", err)
		}
		if _, err := st.VerifyAllObjects(t.Context()); !errors.Is(err, tatrix.ErrAmbiguousWritePending) {
			t.Fatalf("VerifyAllObjects must refuse while pending: %v", err)
		}
		if _, err := st.ExportToFileMode(t.Context()); !errors.Is(err, tatrix.ErrAmbiguousWritePending) {
			t.Fatalf("ExportToFileMode must refuse while pending: %v", err)
		}
		forcedFile, err := NewCASStoreWithConfig(dir, CASStoreConfig{Backend: tatrix.StagingBackendFile})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := forcedFile.LoadOrInit("ctrl-held"); !errors.Is(err, tatrix.ErrAmbiguousWritePending) {
			t.Fatalf("forced file-mode LoadOrInit must NEVER fall back to stale index.json while pending: %v", err)
		}
		if _, err := forcedFile.VerifyAllObjects(t.Context()); !errors.Is(err, tatrix.ErrAmbiguousWritePending) {
			t.Fatalf("forced file-mode VerifyAllObjects must refuse while pending: %v", err)
		}

		// Close WAL, reopen fresh store via auto-detected backend.json, and reconcile via read-back!
		if err := ws.Close(); err != nil {
			t.Fatal(err)
		}
		reopened := WrapCASStore(tatrix.NewCASStore(dir))
		confirmedIdx, res, err := reopened.ReconcilePendingWrite(t.Context())
		if err != nil {
			t.Fatalf("ReconcilePendingWrite after reopen: %v", err)
		}
		if res.Outcome != checkpoint.OutcomeReconciled {
			t.Fatalf("outcome = %s, want %s", res.Outcome, checkpoint.OutcomeReconciled)
		}
		if confirmedIdx.Version != 3 {
			t.Fatalf("confirmed version = %d, want 3", confirmedIdx.Version)
		}
		pending, err = reopened.HasPendingAmbiguousWrite()
		if err != nil || pending {
			t.Fatalf("hold should be cleared after reconciliation: pending=%v err=%v", pending, err)
		}
		// Subsequent operations work cleanly.
		idx4, _, err := reopened.PinCandidateCAS(confirmedIdx.Version, tatrix.Node{ID: "n4", Features: []string{"f4"}}, "", "c4", nil)
		if err != nil || idx4.Version != 4 {
			t.Fatalf("post-reconcile pin failed: ver=%d err=%v", idx4.Version, err)
		}
	})

	t.Run("timeout_before_commit_holds_then_fences_and_resolves", func(t *testing.T) {
		dir := t.TempDir()
		ws, err := wal.OpenCASStore(filepath.Join(dir, "cas", "wal"))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ws.Close() }()
		faulty := &faultInjectCASStore{inner: ws}

		writerA, err := NewCASStoreWithConfig(dir, CASStoreConfig{
			Backend:     tatrix.StagingBackendInjected,
			Store:       faulty,
			Owner:       "writer-a",
			StrictLease: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := writerA.AcquireIndexLease(t.Context(), "writer-a", 30*time.Second); err != nil {
			t.Fatal(err)
		}
		idx, err := writerA.LoadOrInit("ctrl-before")
		if err != nil {
			t.Fatal(err)
		}

		// Timeout BEFORE commit reaches WAL.
		faulty.setFault(faultBeforeCommit, context.DeadlineExceeded)
		_, _, err = writerA.PinCandidateCAS(idx.Version, tatrix.Node{ID: "delayed", Features: []string{"d"}}, "", "d-v1", nil)
		if !errors.Is(err, tatrix.ErrStagingUncertainCommit) {
			t.Fatalf("expected ErrStagingUncertainCommit, got %v", err)
		}

		// Pure read-back ReconcilePendingWrite MUST hold (never treat as absence) and keep pending marker.
		_, recRes, recErr := writerA.ReconcilePendingWrite(t.Context())
		if !errors.Is(recErr, tatrix.ErrStagingUncertainCommit) || errors.Is(recErr, checkpoint.ErrMissing) {
			t.Fatalf("expected ErrStagingUncertainCommit (never ErrMissing), got %v", recErr)
		}
		if recRes.Observed == nil || recRes.Observed.Version != 1 {
			t.Fatalf("expected observed pre-write snapshot v1, got %+v", recRes.Observed)
		}
		if pending, _ := writerA.HasPendingAmbiguousWrite(); !pending {
			t.Fatalf("pending hold must remain intact after inconclusive read-back")
		}

		// Explicit FenceAndResolvePendingWrite acquires a newer fencing epoch (fencing writerA's
		// old lease), verifies immutable objects, commits cleanly, and clears the hold.
		resolvedIdx, res, err := writerA.FenceAndResolvePendingWrite(t.Context())
		if err != nil {
			t.Fatalf("FenceAndResolvePendingWrite: %v", err)
		}
		if res.Outcome != checkpoint.OutcomeApplied || resolvedIdx.Version != 2 {
			t.Fatalf("unexpected fence-resolve result: outcome=%s ver=%d", res.Outcome, resolvedIdx.Version)
		}
		if pending, _ := writerA.HasPendingAmbiguousWrite(); pending {
			t.Fatalf("expected pending hold cleared after FenceAndResolvePendingWrite")
		}
		// WriterA's old pre-timeout lease must now be FENCED!
		if _, _, err := writerA.PinCandidateCAS(resolvedIdx.Version, tatrix.Node{ID: "stale-after-fence"}, "", "s", nil); !errors.Is(err, tatrix.ErrStagingFenced) {
			t.Fatalf("expected timed-out writerA's old lease to be fenced, got %v", err)
		}
	})
}

// TestStagingReversibleMigrationAndAmbiguousFallbackRefusal verifies the full
// file -> WAL -> advance (with stale index.json on disk) -> refuse export on ambiguous write
// -> reconcile -> verified export back to file mode (quiesce fencing + counts/digests check)
// -> advance in file mode -> re-enable WAL lifecycle.
func TestStagingReversibleMigrationAndAmbiguousFallbackRefusal(t *testing.T) {
	dir := t.TempDir()

	// 1. Start in file mode and build v1..v4.
	fileStore := tatrix.NewCASStore(dir)
	idx, err := fileStore.LoadOrInit("ctrl-mig")
	if err != nil {
		t.Fatal(err)
	}
	idx, p1, err := fileStore.PinCandidateCAS(idx.Version, tatrix.Node{ID: "n1", Features: []string{"f1"}}, "", "c1", nil)
	if err != nil {
		t.Fatal(err)
	}
	idx, _, err = fileStore.AdoptCAS(idx.Version, p1.PinDigest)
	if err != nil {
		t.Fatal(err)
	}
	idx, _, err = fileStore.PinCandidateCAS(idx.Version, tatrix.Node{ID: "n2", Features: []string{"f2"}}, p1.PinDigest, "c2", nil)
	if err != nil {
		t.Fatal(err)
	}
	if idx.Version != 4 {
		t.Fatalf("expected file mode v4, got v%d", idx.Version)
	}
	fileAuditV4, err := fileStore.VerifyAllObjects(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	// 2. Migrate file -> WAL and verify identical counts & digests.
	migToWAL, err := EnableWALStagingBackend(t.Context(), dir)
	if err != nil {
		t.Fatalf("EnableWALStagingBackend: %v", err)
	}
	if migToWAL.FromBackend != tatrix.StagingBackendFile || migToWAL.ToBackend != tatrix.StagingBackendWAL {
		t.Fatalf("unexpected migration report: %+v", migToWAL)
	}
	if migToWAL.Audit.IndexDigest != fileAuditV4.IndexDigest || migToWAL.Audit.PinCount != fileAuditV4.PinCount {
		t.Fatalf("migration audit mismatch: wal=%+v file=%+v", migToWAL.Audit, fileAuditV4)
	}
	// Idempotent re-invocation at identical version/digest must succeed cleanly and report FromBackend=wal.
	idempRep, err := EnableWALStagingBackend(t.Context(), dir)
	if err != nil {
		t.Fatalf("idempotent EnableWALStagingBackend failed: %v", err)
	}
	if idempRep.FromBackend != tatrix.StagingBackendWAL || idempRep.ToBackend != tatrix.StagingBackendWAL || idempRep.Audit.IndexDigest != fileAuditV4.IndexDigest {
		t.Fatalf("unexpected idempotent EnableWALStagingBackend report: %+v", idempRep)
	}

	// 3. Advance in WAL mode to v5..v6 using a shared WAL store (leaving stale v4 index.json on disk!).
	ws, err := wal.OpenCASStore(filepath.Join(dir, "cas", "wal"))
	if err != nil {
		t.Fatal(err)
	}
	faulty := &faultInjectCASStore{inner: ws}
	oldWALWriter, err := NewCASStoreWithConfig(dir, CASStoreConfig{
		Backend:              tatrix.StagingBackendInjected,
		Store:                faulty,
		Owner:                "wal-writer",
		StrictLease:          true,
		DisableAutoReconcile: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := oldWALWriter.AcquireIndexLease(t.Context(), "wal-writer", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	idx5, p3, err := oldWALWriter.PinCandidateCAS(4, tatrix.Node{ID: "n3", Features: []string{"f3"}}, p1.PinDigest, "c3", nil)
	if err != nil {
		t.Fatalf("WAL pin v5: %v", err)
	}
	idx6, _, err := oldWALWriter.AdoptCAS(idx5.Version, p3.PinDigest)
	if err != nil {
		t.Fatalf("WAL adopt v6: %v", err)
	}
	if idx6.Version != 6 {
		t.Fatalf("expected WAL v6, got v%d", idx6.Version)
	}

	// Stale v4 index.json is still on disk; verify WAL mode ignores it and refuses stale-file re-migration.
	rawStale, err := os.ReadFile(filepath.Join(dir, "cas", "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	var staleOnDisk tatrix.StagingIndex
	if err := json.Unmarshal(rawStale, &staleOnDisk); err != nil || staleOnDisk.Version != 4 {
		t.Fatalf("expected stale v4 index.json on disk, got v%d err=%v", staleOnDisk.Version, err)
	}

	// 4. Inject an ambiguous write v6 -> v7 (committed on WAL, lost response) and verify ExportToFileMode REFUSES!
	faulty.setFault(faultAfterCommit, context.DeadlineExceeded)
	if _, _, err := oldWALWriter.PinCandidateCAS(idx6.Version, tatrix.Node{ID: "n4", Features: []string{"f4"}}, p3.PinDigest, "c4", nil); !errors.Is(err, tatrix.ErrStagingUncertainCommit) {
		t.Fatalf("expected ErrStagingUncertainCommit, got %v", err)
	}
	if _, err := oldWALWriter.ExportToFileMode(t.Context()); !errors.Is(err, tatrix.ErrAmbiguousWritePending) {
		t.Fatalf("ExportToFileMode must refuse while ambiguous write pending, got %v", err)
	}
	if _, err := ExportStagingToFileMode(t.Context(), dir); !errors.Is(err, tatrix.ErrAmbiguousWritePending) {
		t.Fatalf("ExportStagingToFileMode must refuse while ambiguous write pending, got %v", err)
	}
	// Backend marker must still be WAL and stale index.json must still be untouched at v4.
	if b, err := tatrix.NewCASStore(dir).Backend(); err != nil || b != tatrix.StagingBackendWAL {
		t.Fatalf("backend marker must remain WAL after refused export: backend=%q err=%v", b, err)
	}

	// 5. Reconcile the ambiguous write (v7 confirmed), then run verified reversible export back to file mode.
	idx7, res, err := oldWALWriter.ReconcilePendingWrite(t.Context())
	if err != nil || res.Outcome != checkpoint.OutcomeReconciled || idx7.Version != 7 {
		t.Fatalf("ReconcilePendingWrite: ver=%d outcome=%s err=%v", idx7.Version, res.Outcome, err)
	}

	exporter, err := NewCASStoreWithConfig(dir, CASStoreConfig{
		Backend: tatrix.StagingBackendInjected,
		Store:   faulty,
	})
	if err != nil {
		t.Fatal(err)
	}
	exportRep, err := exporter.ExportToFileMode(t.Context())
	if err != nil {
		t.Fatalf("ExportToFileMode: %v", err)
	}
	if exportRep.ToBackend != tatrix.StagingBackendFile || exportRep.Audit.Version != 7 || exportRep.Audit.PinCount != len(idx7.Pins) {
		t.Fatalf("unexpected export report: %+v", exportRep)
	}

	// 6. Export quiescing must have fenced oldWALWriter!
	if _, _, err := oldWALWriter.PinCandidateCAS(idx7.Version, tatrix.Node{ID: "after-export"}, p3.PinDigest, "ae", nil); !errors.Is(err, tatrix.ErrStagingFenced) {
		t.Fatalf("expected oldWALWriter to be fenced by ExportToFileMode quiesce, got %v", err)
	}
	if err := ws.Close(); err != nil {
		t.Fatal(err)
	}

	// 7. Auto-detected tatrix.NewCASStore(dir) now operates in file mode at v7 and advances cleanly to v8.
	reverted := tatrix.NewCASStore(dir)
	if b, err := reverted.Backend(); err != nil || b != tatrix.StagingBackendFile {
		t.Fatalf("expected file backend after export, got %q err=%v", b, err)
	}
	loadedFile, err := reverted.LoadOrInit("ctrl-mig")
	if err != nil {
		t.Fatalf("LoadOrInit in file mode after export: %v", err)
	}
	if !reflect.DeepEqual(loadedFile, idx7) {
		t.Fatalf("exported file StagingIndex mismatch:\nfile=%+v\nwal =%+v", loadedFile, idx7)
	}
	idx8, _, err := reverted.PinCandidateCAS(loadedFile.Version, tatrix.Node{ID: "n5", Features: []string{"f5"}}, p3.PinDigest, "c5", nil)
	if err != nil || idx8.Version != 8 {
		t.Fatalf("advance in file mode after export failed: ver=%d err=%v", idx8.Version, err)
	}

	// 8. Re-migrating file v8 -> WAL succeeds and preserves v8 cleanly.
	remig, err := EnableWALStagingBackend(t.Context(), dir)
	if err != nil {
		t.Fatalf("re-migration file v8 -> WAL failed: %v", err)
	}
	if remig.Audit.Version != 8 || remig.ToBackend != tatrix.StagingBackendWAL {
		t.Fatalf("unexpected re-migration report: %+v", remig)
	}
	finalIdx, err := tatrix.NewCASStore(dir).LoadOrInit("ctrl-mig")
	if err != nil || !reflect.DeepEqual(finalIdx, idx8) {
		t.Fatalf("final WAL index mismatch after re-migration: err=%v", err)
	}

	// Check EnableWALStagingBackend refuses if WAL is newer than file index.json!
	if _, _, err := tatrix.NewCASStore(dir).PinCandidateCAS(8, tatrix.Node{ID: "n6", Features: []string{"f6"}}, p3.PinDigest, "c6", nil); err != nil {
		t.Fatalf("advance WAL to v9: %v", err)
	}
	if _, err := EnableWALStagingBackend(t.Context(), dir); !errors.Is(err, tatrix.ErrCASConflict) {
		t.Fatalf("expected ErrCASConflict when WAL (v9) is newer than file index.json (v8), got %v", err)
	}
}

// TestStagingCampaignLockPreservedInWALMode verifies that enabling WAL staging
// preserves campaign lockDir serialization for all other campaign file state.
func TestStagingCampaignLockPreservedInWALMode(t *testing.T) {
	dir := t.TempDir()
	if _, err := EnableWALStagingBackend(t.Context(), dir); err != nil {
		t.Fatalf("EnableWALStagingBackend: %v", err)
	}
	lk, err := tatrix.LockDir(dir)
	if err != nil {
		t.Fatalf("LockDir: %v", err)
	}
	g := tatrix.Graph{Campaign: "locked-wal", Nodes: []tatrix.Node{{ID: "root"}}}
	trial := func(ctx context.Context, req tatrix.Request) (tatrix.Result, error) {
		return win(req.ID), nil
	}
	// While campaign lock is held, RunWithOptions must still fail with a lock error.
	if _, err := tatrix.RunWithOptions(t.Context(), dir, g, "eval-1", trial); err == nil {
		_ = lk.Close()
		t.Fatalf("expected lockDir failure while campaign lock held under WAL mode, got nil")
	}
	if err := lk.Close(); err != nil {
		t.Fatalf("unlock: %v", err)
	}
	// After lock release, RunWithOptions succeeds cleanly under WAL mode.
	rep, err := tatrix.RunWithOptions(t.Context(), dir, g, "eval-1", trial)
	if err != nil {
		t.Fatalf("RunWithOptions after unlock: %v", err)
	}
	if rep.Campaign != "locked-wal" {
		t.Fatalf("unexpected campaign report: %+v", rep)
	}
}

// TestStagingFreshDirDirectMutationsFileAndFenced verifies that direct calls to
// PinCandidateCAS, AdoptCAS, and RollbackCAS on a brand-new directory create
// <dir>/cas cleanly in both file and fenced modes without requiring LoadOrInit first.
func TestStagingFreshDirDirectMutationsFileAndFenced(t *testing.T) {
	t.Run("file_mode_direct_pin_adopt_rollback", func(t *testing.T) {
		st := tatrix.NewCASStore(t.TempDir())
		idx, pin, err := st.PinCandidateCAS(1, tatrix.Node{ID: "n1", Features: []string{"f1"}}, "", "c1", nil)
		if err != nil {
			t.Fatalf("direct file-mode PinCandidateCAS on fresh dir failed: %v", err)
		}
		if idx.Version != 2 || pin.NodeID != "n1" {
			t.Fatalf("unexpected index/pin: ver=%d pin=%+v", idx.Version, pin)
		}

		// Direct AdoptCAS and RollbackCAS on brand-new dirs must create cas/ and return logical errors, not ENOENT.
		if _, _, err := tatrix.NewCASStore(t.TempDir()).AdoptCAS(1, "nonexistent-pin"); err == nil || os.IsNotExist(err) {
			t.Fatalf("direct AdoptCAS on fresh dir: got %v, want unknown candidate pin error (not ENOENT)", err)
		}
		if _, _, _, err := tatrix.NewCASStore(t.TempDir()).RollbackCAS(1, "nonexistent-pin", "r", nil); !errors.Is(err, tatrix.ErrRollbackFailed) {
			t.Fatalf("direct RollbackCAS on fresh dir: got %v, want ErrRollbackFailed", err)
		}
	})

	t.Run("fenced_mode_adopt_rollback_recreate_cas_dir", func(t *testing.T) {
		dir := t.TempDir()
		ws, err := wal.OpenCASStore(filepath.Join(t.TempDir(), "external-wal"))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ws.Close() }()

		st, err := NewCASStoreWithConfig(dir, CASStoreConfig{
			Backend: tatrix.StagingBackendInjected,
			Store:   ws,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Remove <dir>/cas after construction to verify adoptFenced/rollbackFenced recreate it cleanly.
		if err := os.RemoveAll(filepath.Join(dir, "cas")); err != nil {
			t.Fatal(err)
		}
		if _, _, err := st.AdoptCAS(1, "nonexistent-pin"); err == nil || os.IsNotExist(err) {
			t.Fatalf("adopt on missing cas dir: got %v, want unknown candidate pin error (not ENOENT)", err)
		}
		if err := os.RemoveAll(filepath.Join(dir, "cas")); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := st.RollbackCAS(1, "nonexistent-pin", "r", nil); !errors.Is(err, tatrix.ErrRollbackFailed) {
			t.Fatalf("rollback on missing cas dir: got %v, want ErrRollbackFailed", err)
		}
	})
}

// TestStagingEnableWALIdempotentAuditsAndReportsWALBackend verifies that calling
// EnableWALStagingBackend on a directory already in WAL mode (with no index.json)
// runs VerifyAllObjects, reports FromBackend=wal with populated audit, and fails
// closed if any referenced immutable pin object on disk is corrupt.
func TestStagingEnableWALIdempotentAuditsAndReportsWALBackend(t *testing.T) {
	dir := t.TempDir()

	// 1. Fresh dir -> EnableWALStagingBackend transitions file -> wal.
	rep1, err := EnableWALStagingBackend(t.Context(), dir)
	if err != nil {
		t.Fatalf("initial EnableWALStagingBackend: %v", err)
	}
	if rep1.FromBackend != tatrix.StagingBackendFile || rep1.ToBackend != tatrix.StagingBackendWAL {
		t.Fatalf("initial report = %+v, want file -> wal", rep1)
	}

	// 2. Idempotent call on still-empty WAL reports wal -> wal without error.
	repEmpty, err := EnableWALStagingBackend(t.Context(), dir)
	if err != nil {
		t.Fatalf("empty WAL idempotent EnableWALStagingBackend: %v", err)
	}
	if repEmpty.FromBackend != tatrix.StagingBackendWAL || repEmpty.ToBackend != tatrix.StagingBackendWAL || repEmpty.Audit.PinCount != 0 {
		t.Fatalf("unexpected empty WAL idempotent report: %+v", repEmpty)
	}

	// 3. Populate WAL directly (no index.json exists on disk).
	st := tatrix.NewCASStore(dir)
	idx, err := st.LoadOrInit("ctrl-wal-only")
	if err != nil {
		t.Fatal(err)
	}
	idx, pin, err := st.PinCandidateCAS(idx.Version, tatrix.Node{ID: "wal-node", Features: []string{"w"}}, "", "w-v1", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "cas", "index.json")); !os.IsNotExist(err) {
		t.Fatalf("expected no index.json in WAL-only directory")
	}

	// 4. Second EnableWALStagingBackend must audit WAL objects and report FromBackend=wal + populated PinAuditReport.
	rep2, err := EnableWALStagingBackend(t.Context(), dir)
	if err != nil {
		t.Fatalf("populated WAL idempotent EnableWALStagingBackend: %v", err)
	}
	if rep2.FromBackend != tatrix.StagingBackendWAL || rep2.ToBackend != tatrix.StagingBackendWAL {
		t.Fatalf("rep2 backends = %s -> %s, want wal -> wal", rep2.FromBackend, rep2.ToBackend)
	}
	if rep2.Audit.Version != idx.Version || rep2.Audit.PinCount != 2 || rep2.Audit.IndexDigest == "" {
		t.Fatalf("expected populated WAL audit on idempotent call, got %+v", rep2.Audit)
	}

	// 5. Corrupting a referenced immutable pin object must cause idempotent EnableWALStagingBackend to fail closed.
	corrupt := pin
	corrupt.Candidate = "corrupted-in-place"
	if err := tatrix.SaveJSON(filepath.Join(dir, "cas", pin.PinDigest+".json"), corrupt); err != nil {
		t.Fatal(err)
	}
	if _, err := EnableWALStagingBackend(t.Context(), dir); !errors.Is(err, tatrix.ErrCorruptPinObject) {
		t.Fatalf("expected ErrCorruptPinObject from idempotent EnableWALStagingBackend on corrupt object, got %v", err)
	}
}

// TestStagingUseAfterCloseReturnsErrStoreClosed verifies that closing an owned
// WAL Store marks it permanently closed (matching StagingBackendInjected /
// checkpoint.ErrStoreClosed) instead of silently reopening a transient WAL,
// and that custom WALDir is not overridden by backend.json's WALSubdir.
func TestStagingUseAfterCloseReturnsErrStoreClosed(t *testing.T) {
	dir := t.TempDir()
	// Also write a backend.json pointing to the default "wal" subdir to verify custom WALDir is respected.
	if _, err := EnableWALStagingBackend(t.Context(), dir); err != nil {
		t.Fatal(err)
	}
	customWAL := filepath.Join(t.TempDir(), "custom-wal-dir")
	st, err := OpenWALCASStore(dir, func(cfg *CASStoreConfig) {
		cfg.WALDir = customWAL
	})
	if err != nil {
		t.Fatalf("OpenWALCASStore(custom): %v", err)
	}
	idx, err := st.LoadOrInit("ctrl-close")
	if err != nil {
		t.Fatalf("LoadOrInit: %v", err)
	}
	if _, _, err := st.PinCandidateCAS(idx.Version, tatrix.Node{ID: "n1", Features: []string{"f1"}}, "", "c1", nil); err != nil {
		t.Fatalf("PinCandidateCAS: %v", err)
	}
	if _, err := os.Stat(filepath.Join(customWAL, "wal.log")); err != nil {
		t.Fatalf("expected WAL file in customWAL dir: %v", err)
	}

	// Close once and verify Close is idempotent.
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	// Every WAL operation after Close() must return checkpoint.ErrStoreClosed (never silently reopen!).
	if _, err := st.LoadOrInit("ctrl-close"); !errors.Is(err, checkpoint.ErrStoreClosed) {
		t.Fatalf("LoadOrInit after Close = %v, want checkpoint.ErrStoreClosed", err)
	}
	if _, _, err := st.PinCandidateCAS(2, tatrix.Node{ID: "n2"}, "", "c2", nil); !errors.Is(err, checkpoint.ErrStoreClosed) {
		t.Fatalf("PinCandidateCAS after Close = %v, want checkpoint.ErrStoreClosed", err)
	}
	if _, _, err := st.AdoptCAS(2, idx.ControlPin); !errors.Is(err, checkpoint.ErrStoreClosed) {
		t.Fatalf("AdoptCAS after Close = %v, want checkpoint.ErrStoreClosed", err)
	}
	if _, _, _, err := st.RollbackCAS(2, "n1", "r", nil); !errors.Is(err, checkpoint.ErrStoreClosed) {
		t.Fatalf("RollbackCAS after Close = %v, want checkpoint.ErrStoreClosed", err)
	}
	if _, err := st.VerifyAllObjects(t.Context()); !errors.Is(err, checkpoint.ErrStoreClosed) {
		t.Fatalf("VerifyAllObjects after Close = %v, want checkpoint.ErrStoreClosed", err)
	}
	if _, err := st.AcquireIndexLease(t.Context(), "w", 10*time.Second); !errors.Is(err, checkpoint.ErrStoreClosed) {
		t.Fatalf("AcquireIndexLease after Close = %v, want checkpoint.ErrStoreClosed", err)
	}
	if _, err := st.ExportToFileMode(t.Context()); !errors.Is(err, checkpoint.ErrStoreClosed) {
		t.Fatalf("ExportToFileMode after Close = %v, want checkpoint.ErrStoreClosed", err)
	}
}

// TestStagingFileModeVerifySaveErrorsAndPendingHoldErrors verifies:
// (1) commitFencedIndex surfaces persistence errors when pending_ambiguous.json cannot be saved;
// (2) file-mode AdoptCAS and RollbackCAS verify immutable pin objects on disk before mutating;
// (3) file-mode AdoptCAS and RollbackCAS propagate save errors rather than discarding them.
func TestStagingFileModeVerifySaveErrorsAndPendingHoldErrors(t *testing.T) {
	t.Run("pending_hold_save_error_joined_not_dropped", func(t *testing.T) {
		dir := t.TempDir()
		ws, err := wal.OpenCASStore(filepath.Join(t.TempDir(), "wal"))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ws.Close() }()
		faulty := &faultInjectCASStore{inner: ws}
		blockerDir := filepath.Join(dir, "cas", tatrix.StagingPendingWriteFile)
		t.Cleanup(func() { _ = os.RemoveAll(blockerDir) })
		var armBlocker atomic.Bool
		st, err := NewCASStoreWithConfig(dir, CASStoreConfig{
			Backend:              tatrix.StagingBackendInjected,
			Store:                faulty,
			DisableAutoReconcile: true,
			BeforeIndexCommit: func(tatrix.StagingIndex, *tatrix.CandidatePin) error {
				if !armBlocker.Load() {
					return nil
				}
				// Create a non-empty directory at pending_ambiguous.json right before Commit
				// so savePendingAmbiguousWrite fails deterministically on os.Rename.
				if err := os.MkdirAll(blockerDir, 0700); err != nil {
					return err
				}
				return os.WriteFile(filepath.Join(blockerDir, "keep"), []byte("x"), 0600)
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		idx, err := st.LoadOrInit("ctrl-hold-err")
		if err != nil {
			t.Fatal(err)
		}

		armBlocker.Store(true)
		faulty.setFault(faultAfterCommit, context.DeadlineExceeded)
		_, _, err = st.PinCandidateCAS(idx.Version, tatrix.Node{ID: "n1", Features: []string{"f1"}}, "", "c1", nil)
		if !errors.Is(err, tatrix.ErrStagingUncertainCommit) || !errors.Is(err, checkpoint.ErrUncertainCommit) {
			t.Fatalf("expected ErrStagingUncertainCommit, got %v", err)
		}
		if !strings.Contains(err.Error(), "persist pending ambiguous write hold") {
			t.Fatalf("expected joined pending-hold persistence error, got %v", err)
		}
	})

	t.Run("file_mode_adopt_and_rollback_verify_objects_and_check_save_errors", func(t *testing.T) {
		dir := t.TempDir()
		st := tatrix.NewCASStore(dir)
		idx, err := st.LoadOrInit("ctrl-file-check")
		if err != nil {
			t.Fatal(err)
		}
		idx, p1, err := st.PinCandidateCAS(idx.Version, tatrix.Node{ID: "n1", Features: []string{"f1"}}, "", "c1", nil)
		if err != nil {
			t.Fatal(err)
		}

		// Tamper p1 on disk -> file-mode AdoptCAS must fail closed with ErrCorruptPinObject.
		tampered := p1
		tampered.Candidate = "tampered-file-p1"
		if err := tatrix.SaveJSON(filepath.Join(dir, "cas", p1.PinDigest+".json"), tampered); err != nil {
			t.Fatal(err)
		}
		if _, _, err := st.AdoptCAS(idx.Version, p1.PinDigest); !errors.Is(err, tatrix.ErrCorruptPinObject) {
			t.Fatalf("file-mode AdoptCAS on tampered pin = %v, want ErrCorruptPinObject", err)
		}
		// Restore valid p1 object and adopt cleanly.
		if err := tatrix.SaveJSON(filepath.Join(dir, "cas", p1.PinDigest+".json"), p1); err != nil {
			t.Fatal(err)
		}
		idx, _, err = st.AdoptCAS(idx.Version, p1.PinDigest)
		if err != nil {
			t.Fatalf("AdoptCAS after restore: %v", err)
		}

		// Tamper p1 again -> file-mode RollbackCAS must fail closed with ErrCorruptPinObject.
		if err := tatrix.SaveJSON(filepath.Join(dir, "cas", p1.PinDigest+".json"), tampered); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := st.RollbackCAS(idx.Version, p1.PinDigest, "test", nil); !errors.Is(err, tatrix.ErrCorruptPinObject) {
			t.Fatalf("file-mode RollbackCAS on tampered pin = %v, want ErrCorruptPinObject", err)
		}
		if err := tatrix.SaveJSON(filepath.Join(dir, "cas", p1.PinDigest+".json"), p1); err != nil {
			t.Fatal(err)
		}

		// Pin linear child p2 so AdoptCAS supersedes p1 and RollbackCAS updates multiple pin files.
		idx, p2, err := st.PinCandidateCAS(idx.Version, tatrix.Node{ID: "n2", Features: []string{"f2"}}, p1.PinDigest, "c2", nil)
		if err != nil {
			t.Fatal(err)
		}
		// Make cas/ read-only so object save() fails; AdoptCAS and RollbackCAS must surface the error.
		casDir := filepath.Join(dir, "cas")
		if err := os.Chmod(casDir, 0500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(casDir, 0700) })

		if os.Geteuid() != 0 {
			if _, _, err := st.AdoptCAS(idx.Version, p2.PinDigest); err == nil {
				t.Fatalf("expected file-mode AdoptCAS save error on read-only cas dir")
			}
			if _, _, _, err := st.RollbackCAS(idx.Version, p2.PinDigest, "ro_test", nil); err == nil {
				t.Fatalf("expected file-mode RollbackCAS save error on read-only cas dir")
			}
		}
		if err := os.Chmod(casDir, 0700); err != nil {
			t.Fatal(err)
		}
	})
}
