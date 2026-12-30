package nectere_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/adapters/internal/adaptertest"
	"github.com/WillBeebe/ada/adapters/internal/delivery"
	adanectere "github.com/WillBeebe/ada/adapters/nectere"
	"github.com/WillBeebe/ada/adapters/nectere/internal/loopbacktest"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/mater/memory"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
)

type spySnapshotSource struct {
	*adanectere.PagedSource
	openCalls     atomic.Int64
	readCalls     atomic.Int64
	closeCalls    atomic.Int64
	afterFirst    func()
	injectDrift   bool
	injectMissing bool
}

func (s *spySnapshotSource) OpenSnapshot(ctx context.Context, entry memory.SourceEntry, cursor memory.PageCursor) (memory.SnapshotSession, error) {
	sess, err := s.PagedSource.OpenSnapshot(ctx, entry, cursor)
	if err != nil {
		return nil, err
	}
	s.openCalls.Add(1)
	return &spySnapshotSession{parent: s, inner: sess}, nil
}

type spySnapshotSession struct {
	parent *spySnapshotSource
	inner  memory.SnapshotSession
	closed atomic.Bool
}

func (s *spySnapshotSession) Meta() memory.SnapshotMeta {
	return s.inner.Meta()
}

func (s *spySnapshotSession) ReadPage(ctx context.Context, offset int, pageSize int) (memory.SourcePage, error) {
	call := s.parent.readCalls.Add(1)
	pg, err := s.inner.ReadPage(ctx, offset, pageSize)
	if err != nil {
		return pg, err
	}
	if call == 1 && pg.HasMore && s.parent.afterFirst != nil {
		s.parent.afterFirst()
	}
	if call == 2 {
		if s.parent.injectDrift {
			pg.ReadBoundary = "nectere:turnloop:sha256=" + fmt.Sprintf("%064x", 1)
		}
		if s.parent.injectMissing {
			pg.SourceMissing = true
		}
	}
	return pg, nil
}

func (s *spySnapshotSession) Close() error {
	if s.closed.CompareAndSwap(false, true) {
		s.parent.closeCalls.Add(1)
	}
	return s.inner.Close()
}

func TestNectereSnapshotSourceMutationEquivalence(t *testing.T) {
	now := time.Date(2026, 12, 24, 14, 0, 0, 0, time.UTC)
	aud := ada.Audience{Tenant: "t1", Subject: "s1", Principal: "p1", Conversation: "c1", Purpose: "p", Task: "k"}
	entry := memory.SourceEntry{SourceID: "src", Placement: "outbox", Lineage: "lin", Role: memory.RolePrimary, Writer: "w", Required: true}
	srcKey := memory.SourceKey(entry.SourceID, entry.Placement)

	commit := func(t *testing.T, st *turnloopapi.OutboxStore, swarmID, dec, act string) {
		t.Helper()
		if _, _, err := st.CommitVerificationAction(t.Context(), turnloopapi.VerificationActionSpec{
			DecisionID:     dec,
			ActionID:       act,
			SwarmID:        swarmID,
			TaskName:       "t",
			ReviewID:       "r",
			PlanHead:       "h",
			TriggerEventID: "tr-" + dec,
			Now:            now,
		}); err != nil {
			t.Fatalf("CommitVerificationAction(%s,%s): %v", dec, act, err)
		}
	}
	settle := func(t *testing.T, st *turnloopapi.OutboxStore, dec, act string, dispatches int) {
		t.Helper()
		for range dispatches {
			if _, err := st.MarkActionDispatched(t.Context(), dec, act, now); err != nil {
				t.Fatalf("MarkActionDispatched(%s,%s): %v", dec, act, err)
			}
		}
		if err := st.RecordActionOutcome(t.Context(), turnloopapi.ActionOutcome{
			DecisionID: dec,
			ActionID:   act,
			Status:     turnloopapi.ApplyApplied,
			ReceiptRef: "r-" + dec,
			RecordedAt: now,
		}); err != nil {
			t.Fatalf("RecordActionOutcome(%s,%s): %v", dec, act, err)
		}
	}
	openSeeded := func(t *testing.T, swarmID string, n, settled int, keepOpen bool) (string, *turnloopapi.OutboxStore, *adanectere.PagedSource) {
		t.Helper()
		dbPath := filepath.Join(t.TempDir(), "outbox.db")
		st, err := turnloopapi.OpenOutboxStore(t.Context(), dbPath)
		if err != nil {
			t.Fatalf("OpenOutboxStore: %v", err)
		}
		for i := 1; i <= n; i++ {
			dec, act := fmt.Sprintf("dec-%03d", i), fmt.Sprintf("act-%03d", i)
			commit(t, st, swarmID, dec, act)
			if i <= settled {
				settle(t, st, dec, act, 1)
			}
		}
		cfg := adanectere.PagedSourceConfig{Outbox: st, SwarmID: swarmID, Audience: aud}
		if keepOpen {
			t.Cleanup(func() { _ = st.Close() })
		} else {
			if err := st.Close(); err != nil {
				t.Fatalf("close seeded outbox: %v", err)
			}
			cfg.Outbox, cfg.OutboxPath = nil, dbPath
		}
		src, err := adanectere.NewPagedSource(cfg)
		if err != nil {
			t.Fatalf("NewPagedSource: %v", err)
		}
		return dbPath, st, src
	}
	runBuild := func(t *testing.T, ms *memory.Store, src memory.PagedSource, req bool, ps int, inc bool) (memory.Generation, error) {
		t.Helper()
		if ms == nil {
			var err error
			ms, err = memory.NewStore("t1", "s1")
			if err != nil {
				t.Fatalf("memory.NewStore: %v", err)
			}
		}
		e := entry
		e.Required = req
		mf := memory.SourceManifest{
			ManifestID: "m1", Tenant: "t1", Subject: "s1", PolicyRevision: "r1",
			Sources: []memory.SourceEntry{e},
		}
		return ms.BuildGeneration(t.Context(), mf, map[string]memory.PagedSource{srcKey: src}, memory.BuildOptions{
			PageSize: ps, Incremental: inc, AutoActivate: true, Now: now,
		})
	}
	mustBuild := func(t *testing.T, ms *memory.Store, src memory.PagedSource, req bool, ps int, inc bool) memory.Generation {
		t.Helper()
		g, err := runBuild(t, ms, src, req, ps, inc)
		if err != nil {
			t.Fatalf("BuildGeneration: %v", err)
		}
		return g
	}

	// Hazard 1 (r_outbox_v3): repeated ActionID across distinct DecisionIDs never causes self-referential
	// cycles or conflicting LogicalIDs across page sizes.
	t.Run("repeated_action_id_preserved_composite", func(t *testing.T) {
		for idx, pair := range [][2]string{{"dec-a", "dec-b"}, {"dec-000", "dec-999"}} {
			_, st, src := openSeeded(t, "swm", 32, 0, true)
			commit(t, st, "swm", pair[0], "shared-act")
			if idx > 0 {
				settle(t, st, pair[0], "shared-act", 2)
			}
			commit(t, st, "swm", pair[1], "shared-act")
			oracle := mustBuild(t, nil, src, true, 1000, false)
			for _, ps := range []int{1, 32, 256} {
				beforeMat := src.Materializations()
				spy := &spySnapshotSource{PagedSource: src}
				g := mustBuild(t, nil, spy, true, ps, false)
				if g.Report.Status != memory.GenerationActive || g.Report.Indexed != 68 || g.Report.Quarantined != 0 || len(g.Report.Conflicts) != 0 {
					t.Fatalf("%s ps=%d: status=%s idx=%d quar=%d conflicts=%v", pair[0], ps, g.Report.Status, g.Report.Indexed, g.Report.Quarantined, g.Report.Conflicts)
				}
				if g.Report.LogicalDigest != oracle.Report.LogicalDigest {
					t.Fatalf("%s ps=%d: digest %s != oracle %s", pair[0], ps, g.Report.LogicalDigest, oracle.Report.LogicalDigest)
				}
				if got := src.Materializations() - beforeMat; got != 1 || spy.openCalls.Load() != 1 || spy.closeCalls.Load() != 1 {
					t.Fatalf("%s ps=%d: mat=%d open=%d close=%d, want 1/1/1", pair[0], ps, got, spy.openCalls.Load(), spy.closeCalls.Load())
				}
			}
		}
	})

	// Hazard 2 (r_outbox_v3): single materialization per BuildGeneration eliminates O(N*ceil(N/ps)) amplification.
	t.Run("single_materialization_per_build", func(t *testing.T) {
		_, _, src68 := openSeeded(t, "swm", 34, 10, true)
		oracle := mustBuild(t, nil, src68, true, 1000, false)
		for _, ps := range []int{1, 32, 256, 1000} {
			beforeMat := src68.Materializations()
			spy := &spySnapshotSource{PagedSource: src68}
			g := mustBuild(t, nil, spy, true, ps, false)
			if g.Report.LogicalDigest != oracle.Report.LogicalDigest || g.Report.Indexed != 68 {
				t.Fatalf("ps=%d: indexed=%d digest=%s, want 68/%s", ps, g.Report.Indexed, g.Report.LogicalDigest, oracle.Report.LogicalDigest)
			}
			if got := src68.Materializations() - beforeMat; got != 1 || spy.openCalls.Load() != 1 || spy.closeCalls.Load() != 1 {
				t.Fatalf("ps=%d: materializations=%d open=%d close=%d, want 1/1/1", ps, got, spy.openCalls.Load(), spy.closeCalls.Load())
			}
		}

		// Also verify ReviewPort.SnapshotCalls() executes strictly once at PageSize=1.
		lp := loopbacktest.StartLoopbackPort(t, "ada-mat-port", "mat-token")
		_ = lp.CreateRepairableSlot(t, "task-mat-1", "deliv-1", "loss-1")
		_, st, _ := openSeeded(t, lp.SwarmID, 12, 4, true)
		cp := adaptertest.NewCountingReviewPort(lp.Client)
		portSrc, err := adanectere.NewPagedSource(adanectere.PagedSourceConfig{
			Outbox: st, ReviewPort: cp, SwarmID: lp.SwarmID, Principal: lp.Principal, Audience: aud,
		})
		if err != nil {
			t.Fatalf("NewPagedSource(port): %v", err)
		}
		if g := mustBuild(t, nil, portSrc, true, 1, false); g.Report.Indexed < 25 {
			t.Fatalf("portSrc indexed=%d, want >=25", g.Report.Indexed)
		}
		if portSrc.Materializations() != 1 || cp.SnapshotCalls() != 1 {
			t.Fatalf("PageSize=1 port build: materializations=%d snapshotCalls=%d, want 1/1", portSrc.Materializations(), cp.SnapshotCalls())
		}
	})

	// Hazard 3 (r_outbox_v3): same-count mid-scan settle after Page 0 never yields torn act=open/dec=closed state.
	t.Run("same_count_mid_scan_mutation_equivalence", func(t *testing.T) {
		for _, tc := range [][2]int{{1, 34}, {32, 34}, {256, 257}} {
			_, st, src := openSeeded(t, "swm", tc[1], 0, true)
			pre := mustBuild(t, nil, src, true, 1000, false)
			spy := &spySnapshotSource{
				PagedSource: src,
				afterFirst:  func() { settle(t, st, "dec-001", "act-001", 2) },
			}
			beforeMat := src.Materializations()
			g := mustBuild(t, nil, spy, true, tc[0], false)
			gMat := src.Materializations() - beforeMat
			post := mustBuild(t, nil, src, true, 1000, false)

			if g.Report.Status != memory.GenerationActive || g.Report.LogicalDigest != pre.Report.LogicalDigest {
				t.Fatalf("ps=%d rows=%d: status=%s g=%s != pre=%s", tc[0], tc[1]*2, g.Report.Status, g.Report.LogicalDigest, pre.Report.LogicalDigest)
			}
			if g.Report.Sources[0].ReadBoundary != pre.Report.Sources[0].ReadBoundary {
				t.Fatalf("ps=%d: boundary drifted against pre=%q vs g=%q", tc[0], pre.Report.Sources[0].ReadBoundary, g.Report.Sources[0].ReadBoundary)
			}
			if post.Report.LogicalDigest == pre.Report.LogicalDigest || post.Report.Sources[0].ReadBoundary == pre.Report.Sources[0].ReadBoundary {
				t.Fatalf("ps=%d: post settle must change LogicalDigest and ReadBoundary (non-count-only)", tc[0])
			}
			if gMat != 1 || spy.openCalls.Load() != 1 || spy.closeCalls.Load() != 1 {
				t.Fatalf("ps=%d: mat=%d open=%d close=%d, want 1/1/1", tc[0], gMat, spy.openCalls.Load(), spy.closeCalls.Load())
			}
		}
	})

	// Hazard 4 (r_outbox_v3): SourceModeReplacement clears incremental cursors so late-settled actions/decisions are never dropped.
	t.Run("late_settlement_replacement_cursor_equivalence", func(t *testing.T) {
		for _, ps := range []int{1, 32, 256} {
			_, st, src := openSeeded(t, "swm", 33, 32, true)
			if err := st.CommitTurnObservation(t.Context(), turnloopapi.TurnObservation{
				EventID: "e1", SwarmID: "swm", SessionIncarnation: "inc", MemberName: "w1", MonotonicSeq: 1, ObservedAt: now,
			}); err != nil {
				t.Fatalf("CommitTurnObservation(e1): %v", err)
			}
			if err := st.CommitTurnObservation(t.Context(), turnloopapi.TurnObservation{
				EventID: "e2", SwarmID: "swm", SessionIncarnation: "inc", MemberName: "w1", MonotonicSeq: 2, ObservedAt: now,
			}); err != nil {
				t.Fatalf("CommitTurnObservation(e2): %v", err)
			}
			ms, err := memory.NewStore("t1", "s1")
			if err != nil {
				t.Fatalf("memory.NewStore: %v", err)
			}
			g1 := mustBuild(t, ms, src, true, ps, true)
			if cur := g1.Report.Sources[0].Cursor; cur.HighWaterSeq != 0 || len(cur.OpenKeys) != 0 {
				t.Fatalf("ps=%d: replacement source cursor = %+v, want zeroed", ps, cur)
			}
			settle(t, st, "dec-033", "act-033", 1)
			commit(t, st, "swm", "dec-034", "act-034")
			settle(t, st, "dec-034", "act-034", 1)

			beforeMat := src.Materializations()
			g2 := mustBuild(t, ms, src, true, ps, true)
			oracle := mustBuild(t, nil, src, true, 1000, false)
			if src.Materializations()-beforeMat != 2 { // 1 for g2 + 1 for oracle
				t.Fatalf("ps=%d: expected 1 materialization for g2 + 1 for oracle", ps)
			}
			if len(g2.Evidence) != len(oracle.Evidence) || len(g2.Evidence) != 70 || g2.Report.LogicalDigest != oracle.Report.LogicalDigest {
				t.Fatalf("ps=%d: g2(ev=%d, dig=%s) != oracle(ev=%d, dig=%s)", ps, len(g2.Evidence), g2.Report.LogicalDigest, len(oracle.Evidence), oracle.Report.LogicalDigest)
			}
		}
	})

	// Hazard 5 (r_outbox_v3): mid-scan unlink cannot truncate a snapshot, pre-scan missing obeys Required,
	// and faulty session boundary/missing transitions fail closed with ErrSnapshotDrift.
	t.Run("missing_source_mid_scan_and_drift_fail_closed", func(t *testing.T) {
		for _, ps := range []int{1, 32, 256} {
			dbPath, _, src := openSeeded(t, "swm", 150, 0, false) // 300 rows > 256
			oracle := mustBuild(t, nil, src, false, 1000, false)
			spy := &spySnapshotSource{
				PagedSource: src,
				afterFirst:  func() { _ = os.Remove(dbPath) },
			}
			g := mustBuild(t, nil, spy, false, ps, false)
			if g.Report.Indexed != 300 || g.Report.LogicalDigest != oracle.Report.LogicalDigest {
				t.Fatalf("ps=%d mid-scan unlink: idx=%d/300 dig=%s != oracle=%s", ps, g.Report.Indexed, g.Report.LogicalDigest, oracle.Report.LogicalDigest)
			}
			// Subsequent build after file removal handles missing path cleanly for optional vs required.
			gOpt := mustBuild(t, nil, src, false, ps, false)
			if gOpt.Report.Status != memory.GenerationActive || len(gOpt.Report.MissingSources) != 0 || gOpt.Report.Sources[0].Error != "optional source absent" || gOpt.Report.Sources[0].Accessible {
				t.Fatalf("ps=%d post-unlink optional build = %+v", ps, gOpt.Report.Sources[0])
			}
			if _, err := runBuild(t, nil, src, true, ps, false); !errors.Is(err, memory.ErrMissingRequiredSource) {
				t.Fatalf("ps=%d post-unlink required err = %v, want ErrMissingRequiredSource", ps, err)
			}
		}

		// Session-level boundary drift or mid-scan SourceMissing must abort with ErrSnapshotDrift.
		_, _, src := openSeeded(t, "swm", 4, 0, true)
		if _, err := runBuild(t, nil, &spySnapshotSource{PagedSource: src, injectDrift: true}, false, 2, false); !errors.Is(err, memory.ErrSnapshotDrift) {
			t.Fatalf("injected boundary drift err = %v, want ErrSnapshotDrift", err)
		}
		if _, err := runBuild(t, nil, &spySnapshotSource{PagedSource: src, injectMissing: true}, false, 2, false); !errors.Is(err, memory.ErrSnapshotDrift) {
			t.Fatalf("injected mid-scan SourceMissing err = %v, want ErrSnapshotDrift", err)
		}
	})

	// Regression: injective composite escaping (% before :) keeps ("a:b","c"), ("a","b:c"),
	// and ("a%3Ab","c") distinct across RecordKey, LogicalID, and ClaimRef.
	t.Run("injective_composite_key_escaping", func(t *testing.T) {
		k1 := adanectere.ActionCompositeKey("a:b", "c")
		k2 := adanectere.ActionCompositeKey("a", "b:c")
		k3 := adanectere.ActionCompositeKey("a%3Ab", "c")
		if k1 == k2 || k1 == k3 || k2 == k3 {
			t.Fatalf("non-injective composite keys: k1=%q k2=%q k3=%q", k1, k2, k3)
		}
		if k1 != "a%3Ab:c" || k2 != "a:b%3Ac" || k3 != "a%253Ab:c" {
			t.Fatalf("unexpected escaping: k1=%q k2=%q k3=%q", k1, k2, k3)
		}

		_, st, src := openSeeded(t, "swm", 2, 0, true)
		commit(t, st, "swm", "a:b", "c")
		commit(t, st, "swm", "a", "b:c")
		commit(t, st, "swm", "a%3Ab", "c")

		oracle := mustBuild(t, nil, src, true, 1000, false)
		for _, ps := range []int{1, 32} {
			g := mustBuild(t, nil, src, true, ps, false)
			if g.Report.Status != memory.GenerationActive || g.Report.Quarantined != 0 || len(g.Report.Conflicts) != 0 {
				t.Fatalf("ps=%d: status=%s quar=%d conflicts=%v", ps, g.Report.Status, g.Report.Quarantined, g.Report.Conflicts)
			}
			if g.Report.LogicalDigest != oracle.Report.LogicalDigest {
				t.Fatalf("ps=%d: digest %s != oracle %s", ps, g.Report.LogicalDigest, oracle.Report.LogicalDigest)
			}
			gotKeys := make([]string, 0, len(g.Evidence))
			for _, ev := range g.Evidence {
				gotKeys = append(gotKeys, ev.RecordKey)
				if ev.LogicalID != ev.RecordKey {
					t.Fatalf("ps=%d: RecordKey %q != LogicalID %q", ps, ev.RecordKey, ev.LogicalID)
				}
			}
			for _, want := range []string{"nectere:action:a%3Ab:c", "nectere:action:a:b%3Ac", "nectere:action:a%253Ab:c"} {
				if !slices.Contains(gotKeys, want) {
					t.Fatalf("ps=%d: missing %q in evidence keys=%v", ps, want, gotKeys)
				}
			}
		}
	})
}

func TestNectereSnapshotSessionContractsAndProducerGap(t *testing.T) {
	now := time.Date(2026, 12, 24, 14, 30, 0, 0, time.UTC)
	aud := ada.Audience{Tenant: "catena", Subject: "snap-contract", Principal: "op", Conversation: "c1", Purpose: "p", Task: "k"}
	entry := memory.SourceEntry{SourceID: "src-c", Placement: "local", Lineage: "lin", Role: memory.RolePrimary, Writer: "nectere", Required: true}

	// 1. Fail closed when ReviewPort is set without SwarmID (prevents silent SnapshotReviews skip).
	lp := loopbacktest.StartLoopbackPort(t, "ada-gap", "gap-token")
	if _, err := adanectere.NewPagedSource(adanectere.PagedSourceConfig{
		ReviewPort: lp.Client, Audience: aud,
	}); err == nil {
		t.Fatal("NewPagedSource(ReviewPort != nil, SwarmID == empty) succeeded, want error")
	}

	// 2. Non-count-only SHA-256 boundary, Replacement mode, idempotent Close, and post-close ReadPage error.
	dbPath := filepath.Join(t.TempDir(), "session.db")
	st, err := turnloopapi.OpenOutboxStore(t.Context(), dbPath)
	if err != nil {
		t.Fatalf("OpenOutboxStore: %v", err)
	}
	if _, _, err := st.CommitVerificationAction(t.Context(), turnloopapi.VerificationActionSpec{
		DecisionID: "dec-s1", ActionID: "act-s1", SwarmID: lp.SwarmID, TaskName: "t", ReviewID: "r", PlanHead: "h", TriggerEventID: "tr1", Now: now,
	}); err != nil {
		t.Fatalf("CommitVerificationAction: %v", err)
	}
	_ = st.Close()

	src, err := adanectere.NewPagedSource(adanectere.PagedSourceConfig{
		OutboxPath: dbPath, SwarmID: lp.SwarmID, Audience: aud,
	})
	if err != nil {
		t.Fatalf("NewPagedSource: %v", err)
	}
	sess, err := src.OpenSnapshot(t.Context(), entry, memory.PageCursor{HighWaterSeq: 99, OpenKeys: []string{"stale"}})
	if err != nil {
		t.Fatalf("OpenSnapshot: %v", err)
	}
	meta := sess.Meta()
	if meta.Mode != memory.SourceModeReplacement || memory.IsCountOnlyBoundary(meta.Boundary) || meta.Epoch == "" {
		t.Fatalf("unexpected SnapshotMeta: %+v", meta)
	}
	if err := meta.Validate(entry); err != nil {
		t.Fatalf("SnapshotMeta.Validate: %v", err)
	}
	pg, err := sess.ReadPage(t.Context(), 0, 10)
	if err != nil || len(pg.Records) != 2 || pg.ReadBoundary != meta.Boundary {
		t.Fatalf("sess.ReadPage = (%+v, %v), want 2 records", pg, err)
	}
	for range 3 {
		if err := sess.Close(); err != nil {
			t.Fatalf("sess.Close: %v", err)
		}
	}
	if _, err := sess.ReadPage(t.Context(), 0, 10); !errors.Is(err, memory.ErrSourceInaccessible) {
		t.Fatalf("post-close sess.ReadPage err = %v, want ErrSourceInaccessible", err)
	}

	// 3. Cancellation check before OpenSnapshot.
	cancelCtx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := src.OpenSnapshot(cancelCtx, entry, memory.PageCursor{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled OpenSnapshot err = %v, want context.Canceled", err)
	}

	// 4. Fail-closed on corrupt/inaccessible DB path (turnloopapi opens SQLite schema; non-SQLite fails closed).
	badDB := filepath.Join(t.TempDir(), "corrupt.db")
	if err := os.WriteFile(badDB, []byte("not-a-sqlite-file"), 0o600); err != nil {
		t.Fatalf("WriteFile corrupt db: %v", err)
	}
	badSrc, err := adanectere.NewPagedSource(adanectere.PagedSourceConfig{
		OutboxPath: badDB, SwarmID: lp.SwarmID, Audience: aud,
	})
	if err != nil {
		t.Fatalf("NewPagedSource(corrupt): %v", err)
	}
	if _, err := badSrc.OpenSnapshot(t.Context(), entry, memory.PageCursor{}); err == nil {
		t.Fatal("OpenSnapshot(corrupt db) succeeded, want error")
	}

	// 5. Observable torn-read guard: reject contradictory (DecisionSettled + non-terminal action)
	// deterministically before hashing, while permitting valid partial commits (DecisionCommitted + OutboxApplied)
	// and terminal OutboxUnknown (OutboxActionStatus.IsTerminal() == true in turnloopapi).
	if err := adanectere.ValidateOutboxSnapshotConsistency(
		[]turnloopapi.OutboxAction{
			{DecisionID: "dec-ok", ActionID: "act-ok", Status: turnloopapi.OutboxApplied},
			{DecisionID: "dec-unk", ActionID: "act-unk", Status: turnloopapi.OutboxUnknown},
			{DecisionID: "dec-partial", ActionID: "act-partial", Status: turnloopapi.OutboxApplied},
		},
		[]turnloopapi.DecisionRecord{
			{DecisionID: "dec-ok", Status: turnloopapi.DecisionSettled},
			{DecisionID: "dec-unk", Status: turnloopapi.DecisionSettled},
			{DecisionID: "dec-partial", Status: turnloopapi.DecisionCommitted},
		},
	); err != nil {
		t.Fatalf("valid mixed decisions+partial-commit rejected: %v", err)
	}
	for _, nonTerm := range []turnloopapi.OutboxStatus{
		turnloopapi.OutboxPending,
		turnloopapi.OutboxDispatched,
		turnloopapi.OutboxStatus(""),
	} {
		err := adanectere.ValidateOutboxSnapshotConsistency(
			[]turnloopapi.OutboxAction{
				{DecisionID: "dec-ok", ActionID: "act-ok", Status: turnloopapi.OutboxApplied},
				{DecisionID: "dec-torn", ActionID: "act-torn", Status: nonTerm},
			},
			[]turnloopapi.DecisionRecord{
				{DecisionID: "dec-ok", Status: turnloopapi.DecisionSettled},
				{DecisionID: "dec-torn", Status: turnloopapi.DecisionSettled},
			},
		)
		if !errors.Is(err, memory.ErrSnapshotDrift) || !errors.Is(err, memory.ErrSourceInaccessible) {
			t.Fatalf("mixed settled+%q err = %v, want ErrSnapshotDrift+ErrSourceInaccessible", nonTerm, err)
		}
	}

	// End-to-end SQLite torn pair: OutboxPending/OutboxDispatched action alongside DecisionSettled.
	tornPath := filepath.Join(t.TempDir(), "torn.db")
	tornOutbox, err := turnloopapi.OpenOutboxStore(t.Context(), tornPath)
	if err != nil {
		t.Fatalf("OpenOutboxStore(torn): %v", err)
	}
	if _, _, err := tornOutbox.CommitVerificationAction(t.Context(), turnloopapi.VerificationActionSpec{
		DecisionID: "dec-torn-ok", ActionID: "act-torn-ok", SwarmID: lp.SwarmID, TaskName: "t", ReviewID: "r", PlanHead: "h", TriggerEventID: "tr-ok", Now: now,
	}); err != nil {
		t.Fatalf("CommitVerificationAction(ok): %v", err)
	}
	if err := tornOutbox.RecordActionOutcome(t.Context(), turnloopapi.ActionOutcome{
		DecisionID: "dec-torn-ok", ActionID: "act-torn-ok", Status: turnloopapi.ApplyApplied, ReceiptRef: "r-ok", RecordedAt: now,
	}); err != nil {
		t.Fatalf("RecordActionOutcome(ok): %v", err)
	}
	if _, _, err := tornOutbox.CommitVerificationAction(t.Context(), turnloopapi.VerificationActionSpec{
		DecisionID: "dec-torn-bad", ActionID: "act-torn-bad", SwarmID: lp.SwarmID, TaskName: "t", ReviewID: "r", PlanHead: "h", TriggerEventID: "tr-bad", Now: now,
	}); err != nil {
		t.Fatalf("CommitVerificationAction(bad): %v", err)
	}
	_ = tornOutbox.Close()

	rawDB, err := sql.Open("sqlite", "file:"+filepath.ToSlash(tornPath)+"?_txlock=immediate&_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("sql.Open(torn): %v", err)
	}
	if _, err := rawDB.ExecContext(t.Context(), `UPDATE decisions SET status = 'settled' WHERE decision_id = 'dec-torn-bad'`); err != nil {
		t.Fatalf("inject torn DecisionSettled: %v", err)
	}
	_ = rawDB.Close()

	tornSrc, err := adanectere.NewPagedSource(adanectere.PagedSourceConfig{
		OutboxPath: tornPath, SwarmID: lp.SwarmID, Audience: aud,
	})
	if err != nil {
		t.Fatalf("NewPagedSource(torn): %v", err)
	}
	if _, err := tornSrc.OpenSnapshot(t.Context(), entry, memory.PageCursor{}); !errors.Is(err, memory.ErrSnapshotDrift) || !errors.Is(err, memory.ErrSourceInaccessible) {
		t.Fatalf("OpenSnapshot(torn) err = %v, want ErrSnapshotDrift+ErrSourceInaccessible", err)
	}
	msTorn, err := memory.NewStore(aud.Tenant, aud.Subject)
	if err != nil {
		t.Fatalf("memory.NewStore(torn): %v", err)
	}
	optEntry := entry
	optEntry.Required = false
	if _, err := msTorn.BuildGeneration(t.Context(), memory.SourceManifest{
		ManifestID: "m-torn", Tenant: aud.Tenant, Subject: aud.Subject, PolicyRevision: "r1",
		Sources: []memory.SourceEntry{optEntry},
	}, map[string]memory.PagedSource{memory.SourceKey(optEntry.SourceID, optEntry.Placement): tornSrc}, memory.BuildOptions{
		PageSize: 2, AutoActivate: true, Now: now,
	}); !errors.Is(err, memory.ErrSnapshotDrift) {
		t.Fatalf("BuildGeneration(torn, Required=false) err = %v, want ErrSnapshotDrift abort", err)
	}

	// 6. StabilizeOutboxSnapshot catches transient intra-materialization contention (decision committed
	// after LoadOutboxActions -> decision with no action), stabilizes on retry, and fails closed if contention persists.
	var fetchCalls int
	stableSnap, err := adanectere.StabilizeOutboxSnapshot(t.Context(), 3, func(context.Context) (adanectere.OutboxSnapshot, error) {
		fetchCalls++
		if fetchCalls == 1 {
			return adanectere.OutboxSnapshot{
				Decisions: []turnloopapi.DecisionRecord{{DecisionID: "dec-race", Status: turnloopapi.DecisionCommitted}},
			}, nil
		}
		return adanectere.OutboxSnapshot{
			Actions:   []turnloopapi.OutboxAction{{DecisionID: "dec-race", ActionID: "act-race", Status: turnloopapi.OutboxPending, CreatedAt: now, UpdatedAt: now}},
			Decisions: []turnloopapi.DecisionRecord{{DecisionID: "dec-race", Status: turnloopapi.DecisionCommitted, CreatedAt: now, UpdatedAt: now}},
		}, nil
	})
	if err != nil || fetchCalls != 3 || len(stableSnap.Actions) != 1 {
		t.Fatalf("StabilizeOutboxSnapshot retry = (%+v, calls=%d, err=%v), want 3 calls + 1 action", stableSnap, fetchCalls, err)
	}
	var driftCalls int
	if _, err := adanectere.StabilizeOutboxSnapshot(t.Context(), 2, func(context.Context) (adanectere.OutboxSnapshot, error) {
		driftCalls++
		return adanectere.OutboxSnapshot{
			Observations: []turnloopapi.TurnObservation{{EventID: fmt.Sprintf("evt-%d", driftCalls)}},
		}, nil
	}); !errors.Is(err, memory.ErrSnapshotDrift) || !errors.Is(err, memory.ErrSourceInaccessible) {
		t.Fatalf("persistent StabilizeOutboxSnapshot drift err = %v, want ErrSnapshotDrift+ErrSourceInaccessible", err)
	}
}

type captureRepairPort struct {
	reqs []evnectere.RepairPendingSlotRequest
}

func (c *captureRepairPort) ReviewCapabilities(context.Context) (evnectere.ReviewPortCapabilities, error) {
	return evnectere.ReviewPortCapabilities{}, nil
}

func (c *captureRepairPort) ObserveReviews(context.Context, evnectere.ReviewScope, evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, error) {
	return evnectere.ObserveReviewsResponse{}, nil
}

func (c *captureRepairPort) SnapshotReviews(context.Context, evnectere.ReviewScope) (evnectere.ReviewSnapshot, error) {
	return evnectere.ReviewSnapshot{}, nil
}

func (c *captureRepairPort) RepairPendingSlot(_ context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	c.reqs = append(c.reqs, req)
	return evnectere.RepairPendingSlotResult{
		EffectKey:       req.EffectKey,
		Outcome:         evnectere.RepairApplied,
		CanonicalDigest: "candig",
		ReceiptDigest:   "sha256:captured",
	}, nil
}

func (c *captureRepairPort) LookupRepair(context.Context, evnectere.ReviewScope, string, string) (evnectere.RepairLookupResult, error) {
	return evnectere.RepairLookupResult{}, nil
}

func TestNectereSendExplicitIDsAndDigestMatchHEAD(t *testing.T) {
	now := time.Date(2026, 12, 24, 15, 0, 0, 0, time.UTC)
	clk := adaptertest.NewFixedClock(now)
	long125 := strings.Repeat("k", 125) // > SanitizeToken 120B cap, <= turnloopapi 128B EvidenceRef limit
	long200 := strings.Repeat("m", 200) // > SanitizeToken 120B cap, <= review_port 256B ExpectedAssignment limit

	type vector struct {
		name           string
		defaultSwarmID string
		principal      string
		slot           ada.OutboxSlot
		headExpect     func() evnectere.RepairPendingSlotRequest
	}

	makeJSON := func(p adanectere.ActionPayload) string {
		b, err := json.Marshal(p)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		return string(b)
	}

	vectors := []vector{
		{
			name:           "at_assignment_space_task_trailing_underscore",
			defaultSwarmID: "swm-raw",
			principal:      "adap-1",
			slot: ada.OutboxSlot{
				OperationID: "op-vec-1", DecisionID: "dec-1", SlotName: "s1", ActionKind: "k1",
				InputDigest: "sha256:ada-input", Purpose: "repair", Destination: "nectere", MaxCost: 10,
				Payload: makeJSON(adanectere.ActionPayload{
					SwarmID:            "swm-raw",
					TaskName:           "Fix login",
					SlotID:             "slot-alpha_",
					ExpectedAssignment: "@w1",
					ReasonRef:          "ref-1",
				}),
			},
			headExpect: func() evnectere.RepairPendingSlotRequest {
				req, err := evnectere.NewRepairPendingSlotRequest("op-vec-1", evnectere.ReviewSubject{
					SwarmID: "swm-raw", TaskName: "Fix login", SubjectDigest: "sha256:ada-input", Generation: 1, RequiresWitness: true,
				}, evnectere.ReviewSlotRef{SlotID: "slot-alpha_", Role: "witness"}, 1, "@w1", "ref-1")
				if err != nil {
					t.Fatalf("headExpect 1: %v", err)
				}
				req.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
				req.RequestedBy = "adap-1"
				req.RequestedAt = now.UTC()
				return req
			},
		},
		{
			name:           "over_120_byte_ids_and_200_byte_assignment",
			defaultSwarmID: long125,
			principal:      "adap-200",
			slot: ada.OutboxSlot{
				OperationID: "op-vec-200", DecisionID: "dec-200", MaxCost: 10,
				Payload: makeJSON(adanectere.ActionPayload{
					TaskName:           long125,
					SlotID:             long125,
					ExpectedAssignment: long200,
					ReasonRef:          "ref-200",
				}),
			},
			headExpect: func() evnectere.RepairPendingSlotRequest {
				req, err := evnectere.NewRepairPendingSlotRequest("op-vec-200", evnectere.ReviewSubject{
					SwarmID: long125, TaskName: long125, SubjectDigest: "sha256:ada", Generation: 1, RequiresWitness: true,
				}, evnectere.ReviewSlotRef{SlotID: long125, Role: "witness"}, 1, long200, "ref-200")
				if err != nil {
					t.Fatalf("headExpect 200: %v", err)
				}
				req.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
				req.RequestedBy = "adap-200"
				req.RequestedAt = now.UTC()
				return req
			},
		},
		{
			name:           "subject_empty_digest_and_non_token_default_swarm",
			defaultSwarmID: "my swarm",
			principal:      "adap-subj",
			slot: ada.OutboxSlot{
				OperationID: "op-vec-subj", DecisionID: "dec-subj", InputDigest: "sha256:ada-input", MaxCost: 10,
				Payload: makeJSON(adanectere.ActionPayload{
					Subject: &evnectere.ReviewSubject{
						TaskName:        "Fix auth",
						Generation:      3,
						RequiresWitness: true,
					},
					Slot: &evnectere.ReviewSlotRef{
						SlotID: "slot_end_",
						Role:   "witness",
					},
					ExpectedEpoch:      2,
					ExpectedAssignment: "@w1",
					ReasonRef:          "explicit-ref",
				}),
			},
			headExpect: func() evnectere.RepairPendingSlotRequest {
				req, err := evnectere.NewRepairPendingSlotRequest("op-vec-subj", evnectere.ReviewSubject{
					SwarmID: "my swarm", TaskName: "Fix auth", Generation: 3, RequiresWitness: true,
				}, evnectere.ReviewSlotRef{SlotID: "slot_end_", Role: "witness"}, 2, "@w1", "explicit-ref")
				if err != nil {
					t.Fatalf("headExpect subj: %v", err)
				}
				req.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
				req.RequestedBy = "adap-subj"
				req.RequestedAt = now.UTC()
				return req
			},
		},
	}

	for _, tc := range vectors {
		t.Run(tc.name, func(t *testing.T) {
			ob, err := turnloopapi.OpenOutboxStore(t.Context(), filepath.Join(t.TempDir(), "ob.db"))
			if err != nil {
				t.Fatalf("OpenOutboxStore: %v", err)
			}
			defer func() { _ = ob.Close() }()

			capPort := &captureRepairPort{}
			rx, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
				Outbox: ob, ReviewPort: capPort, Clock: clk, DefaultSwarmID: tc.defaultSwarmID, CallerPrincipal: tc.principal, DefaultCost: 5,
			})
			if err != nil {
				t.Fatalf("NewReceiver: %v", err)
			}
			if rcpt, err := rx.Send(t.Context(), tc.slot); err != nil || !rcpt.Applied {
				t.Fatalf("Send = (%+v, %v), want Applied", rcpt, err)
			}
			if len(capPort.reqs) != 1 {
				t.Fatalf("captured %d requests, want 1", len(capPort.reqs))
			}
			got, want := capPort.reqs[0], tc.headExpect()
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("captured request mismatch vs HEAD:\ngot = %+v\nwant= %+v", got, want)
			}
			gotDig, err := got.CanonicalDigest()
			if err != nil {
				t.Fatalf("got.CanonicalDigest: %v", err)
			}
			wantDig, err := want.CanonicalDigest()
			if err != nil {
				t.Fatalf("want.CanonicalDigest: %v", err)
			}
			if gotDig != wantDig {
				t.Fatalf("CanonicalDigest %s != HEAD %s", gotDig, wantDig)
			}
			// Non-token DefaultSwarmID must also remain queryable via PagedSource{SwarmID: tc.defaultSwarmID}.
			psrc, err := adanectere.NewPagedSource(adanectere.PagedSourceConfig{
				Outbox: ob, SwarmID: tc.defaultSwarmID, Audience: ada.Audience{Tenant: "t", Subject: "s", Principal: "p", Conversation: "c", Purpose: "p", Task: "k"},
			})
			if err != nil {
				t.Fatalf("NewPagedSource: %v", err)
			}
			sess, err := psrc.OpenSnapshot(t.Context(), memory.SourceEntry{SourceID: "src", Placement: "local", Role: memory.RolePrimary, Writer: "w"}, memory.PageCursor{})
			if err != nil {
				t.Fatalf("OpenSnapshot(%q): %v", tc.defaultSwarmID, err)
			}
			pg, err := sess.ReadPage(t.Context(), 0, 10)
			if err != nil || len(pg.Records) != 2 {
				t.Fatalf("ReadPage(%q) = (%+v, %v), want 2 records", tc.defaultSwarmID, pg, err)
			}
			_ = sess.Close()
		})
	}

	// Oversized JSON payload (> DefaultMaxPayloadBytes = 1 MiB) fails closed.
	obOver, err := turnloopapi.OpenOutboxStore(t.Context(), filepath.Join(t.TempDir(), "over.db"))
	if err != nil {
		t.Fatalf("OpenOutboxStore(over): %v", err)
	}
	defer func() { _ = obOver.Close() }()
	rxOver, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{Outbox: obOver, Clock: clk})
	bigPayload := `{"reasonRef":"` + strings.Repeat("x", int(delivery.DefaultMaxPayloadBytes)+32) + `"}`
	if _, err := rxOver.Send(t.Context(), ada.OutboxSlot{OperationID: "op-over", Payload: bigPayload}); !errors.Is(err, delivery.ErrPayloadTooLarge) {
		t.Fatalf("oversize JSON Send err = %v, want ErrPayloadTooLarge", err)
	}
}
