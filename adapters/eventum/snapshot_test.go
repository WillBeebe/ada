package eventum_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	adaeventum "github.com/WillBeebe/ada/adapters/eventum"
	"github.com/WillBeebe/ada/adapters/internal/adaptertest"
	"github.com/WillBeebe/ada/adapters/internal/delivery"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/memory"
)

var (
	_ func(adaeventum.PagedSourceConfig) (*adaeventum.PagedSource, error) = adaeventum.NewPagedSource
	_ func(adaeventum.PagedSourceConfig) (*adaeventum.PagedSource, error) = adaeventum.NewSnapshotSource
	_ *reviewwatch.SQLiteStore                                            = adaeventum.PagedSourceConfig{}.Store
	_ *sql.DB                                                             = adaeventum.PagedSourceConfig{}.DB
)

type spySnapshotSource struct {
	inner     *adaeventum.PagedSource
	opens     int
	closes    int
	pageReads int
	afterPage func(pageCall int, pg memory.SourcePage)
}

var _ memory.SnapshotSource = (*spySnapshotSource)(nil)

func (s *spySnapshotSource) ReadPage(ctx context.Context, entry memory.SourceEntry, cursor memory.PageCursor, offset, pageSize int) (memory.SourcePage, error) {
	return s.inner.ReadPage(ctx, entry, cursor, offset, pageSize)
}

func (s *spySnapshotSource) OpenSnapshot(ctx context.Context, entry memory.SourceEntry, cursor memory.PageCursor) (memory.SnapshotSession, error) {
	sess, err := s.inner.OpenSnapshot(ctx, entry, cursor)
	if err != nil {
		return nil, err
	}
	s.opens++
	return &spySnapshotSession{parent: s, inner: sess}, nil
}

type spySnapshotSession struct {
	parent *spySnapshotSource
	inner  memory.SnapshotSession
}

func (s *spySnapshotSession) Meta() memory.SnapshotMeta { return s.inner.Meta() }

func (s *spySnapshotSession) ReadPage(ctx context.Context, offset, pageSize int) (memory.SourcePage, error) {
	pg, err := s.inner.ReadPage(ctx, offset, pageSize)
	if err == nil {
		s.parent.pageReads++
		if s.parent.afterPage != nil {
			s.parent.afterPage(s.parent.pageReads, pg)
		}
	}
	return pg, err
}

func (s *spySnapshotSession) Close() error {
	err := s.inner.Close()
	if err == nil {
		s.parent.closes++
	}
	return err
}

func makeSnapshotObligation(swarmID, suf string, st reviewwatch.ObligationState, ep uint64, ts time.Time) reviewwatch.ReviewObligation {
	subj := evnectere.ReviewSubject{SwarmID: swarmID, TaskName: "task-" + suf, ProtocolID: "p1", StageID: "s1"}
	slot := evnectere.ReviewSlotRef{SlotID: suf, Role: "witness"}
	return reviewwatch.ReviewObligation{
		SlotKey:   reviewwatch.SlotKey(subj, slot),
		Scope:     evnectere.ReviewScope{SwarmID: swarmID, TaskName: subj.TaskName},
		Subject:   subj,
		Slot:      slot,
		Epoch:     ep,
		State:     st,
		UpdatedAt: ts,
	}
}

func makeSnapshotDecision(swarmID, suf string, ts time.Time) reviewwatch.DecisionRecord {
	subj := evnectere.ReviewSubject{SwarmID: swarmID, TaskName: "task-" + suf, ProtocolID: "p1", StageID: "s1"}
	slot := evnectere.ReviewSlotRef{SlotID: suf, Role: "witness"}
	return reviewwatch.DecisionRecord{
		SlotKey:     reviewwatch.SlotKey(subj, slot),
		Action:      "noop",
		State:       reviewwatch.StateNoOpTerminal,
		Explanation: "seeded decision " + suf,
		EvaluatedAt: ts,
	}
}

func makeSnapshotIntent(swarmID, key string, status reviewwatch.RepairIntentStatus, attempts int, ts time.Time) reviewwatch.RepairIntent {
	req, _ := evnectere.NewRepairPendingSlotRequest(
		key,
		evnectere.ReviewSubject{SwarmID: swarmID, TaskName: "task-" + key, SubjectDigest: "sha256:" + key, Generation: 1, RequiresWitness: true},
		evnectere.ReviewSlotRef{SlotID: "slot-" + key, Role: "witness"},
		1,
		"asg-"+key,
		"ada:repair",
	)
	out := evnectere.RepairApplied
	if status == reviewwatch.IntentPrepared || status == reviewwatch.IntentSentUnknown {
		out = ""
	}
	return reviewwatch.RepairIntent{
		EffectKey:       key,
		CanonicalDigest: "sha256:" + key,
		SlotKey:         reviewwatch.SlotKey(req.Subject, req.Slot),
		SwarmID:         swarmID,
		Request:         req,
		Status:          status,
		Outcome:         out,
		AttemptCount:    attempts,
		CreatedAt:       ts,
		UpdatedAt:       ts,
	}
}

func assertGenerationsEquivalent(t *testing.T, label string, got, want memory.Generation) {
	t.Helper()
	if got.Report.LogicalDigest != want.Report.LogicalDigest {
		t.Fatalf("%s: LogicalDigest = %q, want %q (gotEv=%d wantEv=%d)",
			label, got.Report.LogicalDigest, want.Report.LogicalDigest, len(got.Evidence), len(want.Evidence))
	}
	if len(got.Evidence) != len(want.Evidence) {
		t.Fatalf("%s: Evidence len = %d, want %d", label, len(got.Evidence), len(want.Evidence))
	}
	if got.Report.CorpusSize != want.Report.CorpusSize {
		t.Fatalf("%s: CorpusSize = %d, want %d", label, got.Report.CorpusSize, want.Report.CorpusSize)
	}
}

func TestEventumSnapshotSingleAcquisitionAcrossPageSizes(t *testing.T) {
	ctx := t.Context()
	ts := time.Date(2026, 12, 24, 13, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "eventum.db")
	const swarmID = "swm-snap-ps"

	st, err := reviewwatch.OpenSQLite(ctx, dbPath, reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatalf("OpenSQLite() failed: %v", err)
	}
	for i := range 200 {
		if err := st.UpsertObligation(ctx, makeSnapshotObligation(swarmID, fmt.Sprintf("ob-%04d", 100+i), reviewwatch.StateNoOpTerminal, 1, ts)); err != nil {
			t.Fatalf("UpsertObligation(%d): %v", i, err)
		}
	}
	for i := range 60 {
		if err := st.AppendDecisionLog(ctx, makeSnapshotDecision(swarmID, fmt.Sprintf("d-%04d", i), ts)); err != nil {
			t.Fatalf("AppendDecisionLog(%d): %v", i, err)
		}
	}
	for i := range 4 {
		if err := st.SaveRepairIntent(ctx, makeSnapshotIntent(swarmID, fmt.Sprintf("intent-%02d", i), reviewwatch.IntentResolved, i+1, ts)); err != nil {
			t.Fatalf("SaveRepairIntent(%d): %v", i, err)
		}
	}
	_ = st.Close()

	aud := ada.Audience{Tenant: "catena", Subject: swarmID, Principal: "op", Conversation: "conv-1", Purpose: "audit", Task: "t-1"}
	entry := memory.SourceEntry{SourceID: "eventum-rw", Placement: "local", Lineage: "lin-1", Role: memory.RolePrimary, Writer: "eventum", Required: true}
	man := memory.SourceManifest{
		ManifestID:     "m-snap-ps",
		Tenant:         aud.Tenant,
		Subject:        aud.Subject,
		PolicyRevision: "pol-1",
		CreatedAt:      ts,
		Sources:        []memory.SourceEntry{entry},
	}
	sk := memory.SourceKey(entry.SourceID, entry.Placement)

	const totalRows = 264
	var baseline *memory.Generation
	for _, ps := range []int{1, 32, 256} {
		var raw *adaeventum.PagedSource
		raw, err = adaeventum.NewPagedSource(adaeventum.PagedSourceConfig{
			StorePath: dbPath,
			SwarmID:   swarmID,
			Audience:  aud,
		})
		if err != nil {
			t.Fatalf("NewPagedSource(ps=%d): %v", ps, err)
		}
		spy := &spySnapshotSource{
			inner: raw,
			afterPage: func(_ int, pg memory.SourcePage) {
				if memory.IsCountOnlyBoundary(pg.ReadBoundary) {
					t.Errorf("ps=%d emitted count-only ReadBoundary %q", ps, pg.ReadBoundary)
				}
			},
		}

		mh, err := ada.OpenMemoryHost(filepath.Join(dir, fmt.Sprintf("mem-ps-%d", ps)), aud.Tenant, aud.Subject)
		if err != nil {
			t.Fatalf("OpenMemoryHost(ps=%d): %v", ps, err)
		}
		gen, err := mh.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: spy}, memory.BuildOptions{
			PageSize:     ps,
			AutoActivate: true,
			Now:          ts,
		})
		if err != nil {
			t.Fatalf("BuildGeneration(ps=%d) failed: %v", ps, err)
		}

		// Inspect opened metadata directly via a separate single check? Already validated via ScanSnapshotWithBudget; verify via SourceCoverage + OpenCount.
		if raw.OpenCount() != 1 || raw.CloseCount() != 1 {
			t.Fatalf("ps=%d: raw OpenCount=%d CloseCount=%d, want (1, 1) (single snapshot per build)", ps, raw.OpenCount(), raw.CloseCount())
		}
		if spy.opens != 1 || spy.closes != 1 {
			t.Fatalf("ps=%d: spy opens=%d closes=%d, want (1, 1)", ps, spy.opens, spy.closes)
		}
		if wantReads := (totalRows + ps - 1) / ps; spy.pageReads != wantReads {
			t.Fatalf("ps=%d: pageReads=%d, want %d", ps, spy.pageReads, wantReads)
		}
		if len(gen.Report.Sources) != 1 || memory.IsCountOnlyBoundary(gen.Report.Sources[0].ReadBoundary) {
			t.Fatalf("ps=%d: invalid/count-only boundary in report: %+v", ps, gen.Report.Sources)
		}
		if !strings.HasPrefix(gen.Report.Sources[0].ReadBoundary, "eventum:reviewwatch:replacement:sha256=") {
			t.Fatalf("ps=%d: ReadBoundary=%q missing replacement sha256 prefix", ps, gen.Report.Sources[0].ReadBoundary)
		}
		if baseline == nil {
			baseline = &gen
		} else {
			assertGenerationsEquivalent(t, fmt.Sprintf("ps=%d_vs_ps=1", ps), gen, *baseline)
		}
	}

	// Verify Meta fields explicitly + canceled context does zero acquisitions.
	checkSrc, err := adaeventum.NewSnapshotSource(adaeventum.PagedSourceConfig{StorePath: dbPath, SwarmID: swarmID, Audience: aud})
	if err != nil {
		t.Fatal(err)
	}
	sess, err := checkSrc.OpenSnapshot(ctx, entry, memory.PageCursor{})
	if err != nil {
		t.Fatalf("OpenSnapshot() failed: %v", err)
	}
	meta := sess.Meta()
	if meta.Mode != memory.SourceModeReplacement || memory.IsCountOnlyBoundary(meta.Boundary) || meta.Schema != "eventum.reviewwatch.memory/v1" {
		t.Fatalf("unexpected SnapshotMeta: %+v", meta)
	}
	if err := sess.Close(); err != nil {
		t.Fatalf("sess.Close(): %v", err)
	}
	if err := sess.Close(); err != nil {
		t.Fatalf("second sess.Close() not idempotent: %v", err)
	}
	if _, err := sess.ReadPage(ctx, 0, 16); !errors.Is(err, memory.ErrSourceInaccessible) {
		t.Fatalf("post-close ReadPage err = %v, want ErrSourceInaccessible", err)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := checkSrc.OpenSnapshot(canceled, entry, memory.PageCursor{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("OpenSnapshot(canceled) err = %v, want context.Canceled", err)
	}
	if checkSrc.OpenCount() != 1 {
		t.Fatalf("canceled OpenSnapshot incremented OpenCount to %d, want 1", checkSrc.OpenCount())
	}

	// Optional missing DB succeeds with coverage marked "optional source absent"; required missing DB fails with ErrMissingRequiredSource; symlink refuses cleanly.
	missingSrc, _ := adaeventum.NewSnapshotSource(adaeventum.PagedSourceConfig{StorePath: filepath.Join(dir, "absent.db"), SwarmID: swarmID, Audience: aud})
	optEntry := memory.SourceEntry{SourceID: "eventum-rw", Placement: "local", Lineage: "lin-1", Role: memory.RolePrimary, Writer: "eventum", Required: false}
	if optSess, optErr := missingSrc.OpenSnapshot(ctx, optEntry, memory.PageCursor{}); optErr != nil {
		t.Fatalf("missingSrc.OpenSnapshot() err = %v, want nil", optErr)
	} else {
		if !optSess.Meta().SourceMissing {
			t.Fatalf("missingSrc.OpenSnapshot().Meta().SourceMissing = false, want true")
		}
		_ = optSess.Close()
	}
	if optPg, optPgErr := missingSrc.ReadPage(ctx, optEntry, memory.PageCursor{}, 0, 16); optPgErr != nil || !optPg.SourceMissing {
		t.Fatalf("missingSrc.ReadPage() = (missing=%v, err=%v), want (true, nil)", optPg.SourceMissing, optPgErr)
	}
	mhOpt, _ := ada.OpenMemoryHost(filepath.Join(dir, "mem-opt"), aud.Tenant, aud.Subject)
	reqErrMan := man
	if _, err := mhOpt.BuildGeneration(ctx, reqErrMan, map[string]memory.PagedSource{sk: missingSrc}, memory.BuildOptions{AutoActivate: true}); !errors.Is(err, memory.ErrMissingRequiredSource) {
		t.Fatalf("required missing DB err = %v, want ErrMissingRequiredSource", err)
	}
	optMan := man
	optMan.Sources = []memory.SourceEntry{optEntry}
	gOpt, err := mhOpt.BuildGeneration(ctx, optMan, map[string]memory.PagedSource{sk: missingSrc}, memory.BuildOptions{AutoActivate: true})
	if err != nil || len(gOpt.Report.MissingSources) != 0 {
		t.Fatalf("optional missing DB = (err=%v, missing=%v), want nil / []", err, gOpt.Report.MissingSources)
	}
	if !slices.ContainsFunc(gOpt.Report.Sources, func(sc memory.SourceCoverage) bool {
		return sc.SourceID == "eventum-rw" && sc.Placement == "local" && !sc.Accessible && sc.Error == "optional source absent"
	}) {
		t.Fatalf("optional missing DB coverage missing \"optional source absent\": %+v", gOpt.Report.Sources)
	}

	symPath := filepath.Join(dir, "sym.db")
	if err := os.Symlink(dbPath, symPath); err != nil {
		t.Fatalf("os.Symlink: %v", err)
	}
	symSrc, _ := adaeventum.NewSnapshotSource(adaeventum.PagedSourceConfig{StorePath: symPath, SwarmID: swarmID, Audience: aud})
	if _, err := mhOpt.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: symSrc}, memory.BuildOptions{AutoActivate: true}); !errors.Is(err, memory.ErrSourceInaccessible) {
		t.Fatalf("symlink DB err = %v, want ErrSourceInaccessible", err)
	}
}

func TestEventumSnapshotFullIncrementalEquivalenceRScanV2(t *testing.T) {
	ctx := t.Context()
	ts := time.Date(2026, 12, 24, 14, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "rscan.db")
	const swarmID = "swm-rscan"

	st, err := reviewwatch.OpenSQLite(ctx, dbPath, reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatalf("OpenSQLite() failed: %v", err)
	}
	for i := range 200 {
		if err := st.UpsertObligation(ctx, makeSnapshotObligation(swarmID, fmt.Sprintf("ob-%04d", 100+i), reviewwatch.StateNoOpTerminal, 1, ts)); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 60 {
		if err := st.AppendDecisionLog(ctx, makeSnapshotDecision(swarmID, fmt.Sprintf("d-%04d", i), ts)); err != nil {
			t.Fatal(err)
		}
	}
	// Seed resolved intents so earlier-key insert before intent-b verifies ClaimRef/Supersedes/Build independence.
	for _, key := range []string{"intent-b", "intent-c"} {
		if err := st.SaveRepairIntent(ctx, makeSnapshotIntent(swarmID, key, reviewwatch.IntentResolved, 1, ts)); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	aud := ada.Audience{Tenant: "catena", Subject: swarmID, Principal: "op", Conversation: "conv-1", Purpose: "audit", Task: "t-1"}
	entry := memory.SourceEntry{SourceID: "eventum-rw", Placement: "local", Lineage: "lin-1", Role: memory.RolePrimary, Writer: "eventum", Required: true}
	man := memory.SourceManifest{
		ManifestID:     "m-rscan",
		Tenant:         aud.Tenant,
		Subject:        aud.Subject,
		PolicyRevision: "pol-1",
		CreatedAt:      ts,
		Sources:        []memory.SourceEntry{entry},
	}
	sk := memory.SourceKey(entry.SourceID, entry.Placement)

	// Build initial generations across page sizes 1, 32, 256 so each incremental host starts identically.
	mhByPS := make(map[int]*ada.MemoryHost)
	for _, ps := range []int{1, 32, 256} {
		mh, err := ada.OpenMemoryHost(filepath.Join(dir, fmt.Sprintf("inc-%d", ps)), aud.Tenant, aud.Subject)
		if err != nil {
			t.Fatal(err)
		}
		src, err := adaeventum.NewSnapshotSource(adaeventum.PagedSourceConfig{StorePath: dbPath, SwarmID: swarmID, Audience: aud})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mh.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: src}, memory.BuildOptions{PageSize: ps, AutoActivate: true, Now: ts}); err != nil {
			t.Fatalf("seed build ps=%d failed: %v", ps, err)
		}
		if src.OpenCount() != 1 || src.CloseCount() != 1 {
			t.Fatalf("seed ps=%d OpenCount=%d CloseCount=%d, want (1,1)", ps, src.OpenCount(), src.CloseCount())
		}
		mhByPS[ps] = mh
	}

	// Apply ALL r_scan_v2 mutations:
	// 1) earlier-key obligation insert (ob-0001)
	// 2) earlier-key intent insert (intent-a sorting before intent-b)
	// 3) closed->open obligation transition with epoch bump (ob-0105: ep 1 -> 2, StateSafetyHold)
	// 4) PruneDecisionLogs(50) hard-deleting 10 oldest rows without tombstones + AppendDecisionLog(d-9001)
	ts2 := ts.Add(time.Minute)
	st2, err := reviewwatch.OpenSQLite(ctx, dbPath, reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := st2.UpsertObligation(ctx, makeSnapshotObligation(swarmID, "ob-0001", reviewwatch.StateFollowJob, 1, ts2)); err != nil {
		t.Fatal(err)
	}
	if err := st2.SaveRepairIntent(ctx, makeSnapshotIntent(swarmID, "intent-a", reviewwatch.IntentResolved, 1, ts2)); err != nil {
		t.Fatal(err)
	}
	if err := st2.UpsertObligation(ctx, makeSnapshotObligation(swarmID, "ob-0105", reviewwatch.StateSafetyHold, 2, ts2)); err != nil {
		t.Fatal(err)
	}
	pruned, err := st2.PruneDecisionLogs(ctx, 50)
	if err != nil || pruned != 10 {
		t.Fatalf("PruneDecisionLogs(50) = (%d, %v), want (10, nil)", pruned, err)
	}
	if err := st2.AppendDecisionLog(ctx, makeSnapshotDecision(swarmID, "d-9001", ts2)); err != nil {
		t.Fatal(err)
	}
	if err := st2.Close(); err != nil {
		t.Fatal(err)
	}

	// Stateless full reference build vs Incremental builds across PageSize 1, 32, 256.
	mhFull, _ := ada.OpenMemoryHost(filepath.Join(dir, "full-ref"), aud.Tenant, aud.Subject)
	fullSrc, _ := adaeventum.NewSnapshotSource(adaeventum.PagedSourceConfig{StorePath: dbPath, SwarmID: swarmID, Audience: aud})
	fullGen, err := mhFull.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: fullSrc}, memory.BuildOptions{PageSize: 32, AutoActivate: true, Now: ts2})
	if err != nil {
		t.Fatalf("full build failed: %v", err)
	}
	if fullSrc.OpenCount() != 1 || fullSrc.CloseCount() != 1 {
		t.Fatalf("full build OpenCount=%d CloseCount=%d, want (1,1)", fullSrc.OpenCount(), fullSrc.CloseCount())
	}

	for _, ps := range []int{1, 32, 256} {
		incSrc, _ := adaeventum.NewSnapshotSource(adaeventum.PagedSourceConfig{StorePath: dbPath, SwarmID: swarmID, Audience: aud})
		incGen, err := mhByPS[ps].BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: incSrc}, memory.BuildOptions{
			PageSize:     ps,
			Incremental:  true,
			AutoActivate: true,
			Now:          ts2,
		})
		if err != nil {
			t.Fatalf("incremental build ps=%d failed: %v", ps, err)
		}
		if incSrc.OpenCount() != 1 || incSrc.CloseCount() != 1 {
			t.Fatalf("inc ps=%d OpenCount=%d CloseCount=%d, want (1,1)", ps, incSrc.OpenCount(), incSrc.CloseCount())
		}
		assertGenerationsEquivalent(t, fmt.Sprintf("rscan_v2_ps=%d", ps), incGen, fullGen)
	}

	// Verify exact logical contents after r_scan_v2 mutations:
	// 201 obligations + 51 decisions + 3 intents = 255 total evidence rows.
	if len(fullGen.Evidence) != 255 {
		t.Fatalf("len(fullGen.Evidence) = %d, want 255", len(fullGen.Evidence))
	}
	evByKey := make(map[string]memory.Evidence, len(fullGen.Evidence))
	for _, ev := range fullGen.Evidence {
		evByKey[ev.RecordKey] = ev
	}
	ob0001Key := "eventum:obligation:" + makeSnapshotObligation(swarmID, "ob-0001", reviewwatch.StateFollowJob, 1, ts2).SlotKey
	if _, ok := evByKey[ob0001Key]; !ok {
		t.Fatalf("missing earlier-key obligation %q", ob0001Key)
	}
	ob0105Key := "eventum:obligation:" + makeSnapshotObligation(swarmID, "ob-0105", reviewwatch.StateSafetyHold, 2, ts2).SlotKey
	if ev105, ok := evByKey[ob0105Key]; !ok || ev105.Status != memory.RecordOpen || ev105.Version != 2 {
		t.Fatalf("ob-0105 = (found=%v, %+v), want RecordOpen Version=2", ok, ev105)
	}
	// Pruned decision d-0000 (id=1) MUST be gone; d-0010 MUST keep stable id=11; d-9001 appended at id=61.
	prunedKey := fmt.Sprintf("eventum:decision:%06d:%s", 1, makeSnapshotDecision(swarmID, "d-0000", ts).SlotKey)
	if _, exists := evByKey[prunedKey]; exists {
		t.Fatalf("pruned decision %q leaked into generation", prunedKey)
	}
	keptKey := fmt.Sprintf("eventum:decision:%06d:%s", 11, makeSnapshotDecision(swarmID, "d-0010", ts).SlotKey)
	if _, ok := evByKey[keptKey]; !ok {
		t.Fatalf("surviving decision did not preserve stable SQLite id key %q", keptKey)
	}
	appendedKey := fmt.Sprintf("eventum:decision:%06d:%s", 61, makeSnapshotDecision(swarmID, "d-9001", ts2).SlotKey)
	if _, ok := evByKey[appendedKey]; !ok {
		t.Fatalf("missing appended decision %q", appendedKey)
	}
}

func TestEventumSnapshotCrossPageMutationIsolation5A(t *testing.T) {
	ctx := t.Context()
	ts := time.Date(2026, 12, 24, 15, 0, 0, 0, time.UTC)
	const swarmID = "swm-5a"
	aud := ada.Audience{Tenant: "catena", Subject: swarmID, Principal: "op", Conversation: "c1", Purpose: "audit", Task: "t1"}
	entry := memory.SourceEntry{SourceID: "eventum-rw", Placement: "local", Lineage: "lin-5a", Role: memory.RolePrimary, Writer: "ev", Required: true}
	man := memory.SourceManifest{ManifestID: "m-5a", Tenant: aud.Tenant, Subject: aud.Subject, PolicyRevision: "p1", CreatedAt: ts, Sources: []memory.SourceEntry{entry}}
	sk := memory.SourceKey(entry.SourceID, entry.Placement)

	// 5A Full: 260 closed obligations paged at PageSize=256 while ob-0001 is inserted after page 1.
	t.Run("5A_full_isolated_snapshot", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "xfull.db")
		st, err := reviewwatch.OpenSQLite(ctx, dbPath, reviewwatch.SQLiteOptions{})
		if err != nil {
			t.Fatal(err)
		}
		for i := range 260 {
			if err := st.UpsertObligation(ctx, makeSnapshotObligation(swarmID, fmt.Sprintf("ob-%04d", 100+i), reviewwatch.StateNoOpTerminal, 1, ts)); err != nil {
				t.Fatal(err)
			}
		}
		_ = st.Close()

		src, _ := adaeventum.NewSnapshotSource(adaeventum.PagedSourceConfig{StorePath: dbPath, SwarmID: swarmID, Audience: aud})
		mutated := false
		spy := &spySnapshotSource{
			inner: src,
			afterPage: func(pageCall int, _ memory.SourcePage) {
				if pageCall == 1 && !mutated {
					mutated = true
					w, err := reviewwatch.OpenSQLite(ctx, dbPath, reviewwatch.SQLiteOptions{})
					if err != nil {
						t.Fatalf("writer OpenSQLite: %v", err)
					}
					if err := w.UpsertObligation(ctx, makeSnapshotObligation(swarmID, "ob-0001", reviewwatch.StateNoOpTerminal, 1, ts.Add(time.Second))); err != nil {
						t.Fatalf("mid-scan UpsertObligation: %v", err)
					}
					_ = w.Close()
				}
			},
		}

		mh, _ := ada.OpenMemoryHost(filepath.Join(dir, "mem"), aud.Tenant, aud.Subject)
		g1, err := mh.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: spy}, memory.BuildOptions{PageSize: 256, AutoActivate: true, Now: ts})
		if err != nil {
			t.Fatalf("5A full build failed: %v", err)
		}
		if g1.Report.Duplicates != 0 || len(g1.Evidence) != 260 {
			t.Fatalf("5A full build saw torn snapshot: dups=%d ev=%d, want (0, 260)", g1.Report.Duplicates, len(g1.Evidence))
		}
		if src.OpenCount() != 1 || src.CloseCount() != 1 {
			t.Fatalf("OpenCount=%d CloseCount=%d, want (1, 1)", src.OpenCount(), src.CloseCount())
		}

		// Follow-up incremental build picks up ob-0001 cleanly and matches fresh full build.
		srcNext, _ := adaeventum.NewPagedSource(adaeventum.PagedSourceConfig{StorePath: dbPath, SwarmID: swarmID, Audience: aud})
		g2, err := mh.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: srcNext}, memory.BuildOptions{PageSize: 256, Incremental: true, AutoActivate: true, Now: ts.Add(time.Minute)})
		if err != nil {
			t.Fatalf("follow-up build failed: %v", err)
		}
		mhRef, _ := ada.OpenMemoryHost(filepath.Join(dir, "ref"), aud.Tenant, aud.Subject)
		srcRef, _ := adaeventum.NewPagedSource(adaeventum.PagedSourceConfig{StorePath: dbPath, SwarmID: swarmID, Audience: aud})
		gRef, _ := mhRef.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: srcRef}, memory.BuildOptions{PageSize: 32, AutoActivate: true, Now: ts.Add(time.Minute)})
		assertGenerationsEquivalent(t, "5A_full_followup", g2, gRef)
		if len(g2.Evidence) != 261 {
			t.Fatalf("follow-up len(Evidence) = %d, want 261", len(g2.Evidence))
		}
	})

	// 5A Incremental: prior gen has 10 rows, +260 new rows paged at PageSize=256 while ob-0001 inserted mid-scan.
	t.Run("5A_incremental_isolated_snapshot", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "xinc.db")
		st, _ := reviewwatch.OpenSQLite(ctx, dbPath, reviewwatch.SQLiteOptions{})
		for i := range 10 {
			if err := st.UpsertObligation(ctx, makeSnapshotObligation(swarmID, fmt.Sprintf("ob-%04d", 10+i), reviewwatch.StateNoOpTerminal, 1, ts)); err != nil {
				t.Fatal(err)
			}
		}
		_ = st.Close()

		mh, _ := ada.OpenMemoryHost(filepath.Join(dir, "mem"), aud.Tenant, aud.Subject)
		src1, _ := adaeventum.NewSnapshotSource(adaeventum.PagedSourceConfig{StorePath: dbPath, SwarmID: swarmID, Audience: aud})
		if _, err := mh.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: src1}, memory.BuildOptions{PageSize: 32, AutoActivate: true, Now: ts}); err != nil {
			t.Fatalf("seed g1 failed: %v", err)
		}

		st2, _ := reviewwatch.OpenSQLite(ctx, dbPath, reviewwatch.SQLiteOptions{})
		for i := range 260 {
			if err := st2.UpsertObligation(ctx, makeSnapshotObligation(swarmID, fmt.Sprintf("ob-%04d", 100+i), reviewwatch.StateNoOpTerminal, 1, ts.Add(time.Second))); err != nil {
				t.Fatal(err)
			}
		}
		_ = st2.Close()

		src2, _ := adaeventum.NewSnapshotSource(adaeventum.PagedSourceConfig{StorePath: dbPath, SwarmID: swarmID, Audience: aud})
		mutated := false
		spy := &spySnapshotSource{
			inner: src2,
			afterPage: func(pageCall int, _ memory.SourcePage) {
				if pageCall == 1 && !mutated {
					mutated = true
					w, err := reviewwatch.OpenSQLite(ctx, dbPath, reviewwatch.SQLiteOptions{})
					if err != nil {
						t.Fatalf("writer OpenSQLite: %v", err)
					}
					if err := w.UpsertObligation(ctx, makeSnapshotObligation(swarmID, "ob-0001", reviewwatch.StateNoOpTerminal, 1, ts.Add(2*time.Second))); err != nil {
						t.Fatalf("mid-scan UpsertObligation: %v", err)
					}
					_ = w.Close()
				}
			},
		}

		g2, err := mh.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: spy}, memory.BuildOptions{PageSize: 256, Incremental: true, AutoActivate: true, Now: ts.Add(time.Minute)})
		if err != nil {
			t.Fatalf("5A incremental build failed: %v", err)
		}
		if g2.Report.Duplicates != 0 || len(g2.Evidence) != 270 {
			t.Fatalf("5A incremental saw torn snapshot: dups=%d ev=%d, want (0, 270)", g2.Report.Duplicates, len(g2.Evidence))
		}
		if src2.OpenCount() != 1 || src2.CloseCount() != 1 {
			t.Fatalf("OpenCount=%d CloseCount=%d, want (1, 1)", src2.OpenCount(), src2.CloseCount())
		}

		src3, _ := adaeventum.NewSnapshotSource(adaeventum.PagedSourceConfig{StorePath: dbPath, SwarmID: swarmID, Audience: aud})
		g3, err := mh.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: src3}, memory.BuildOptions{PageSize: 256, Incremental: true, AutoActivate: true, Now: ts.Add(2 * time.Minute)})
		if err != nil {
			t.Fatalf("follow-up g3 failed: %v", err)
		}
		mhRef, _ := ada.OpenMemoryHost(filepath.Join(dir, "ref"), aud.Tenant, aud.Subject)
		srcRef, _ := adaeventum.NewPagedSource(adaeventum.PagedSourceConfig{StorePath: dbPath, SwarmID: swarmID, Audience: aud})
		gRef, _ := mhRef.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: srcRef}, memory.BuildOptions{PageSize: 32, AutoActivate: true, Now: ts.Add(2 * time.Minute)})
		assertGenerationsEquivalent(t, "5A_inc_followup", g3, gRef)
		if len(g3.Evidence) != 271 {
			t.Fatalf("follow-up g3 len(Evidence) = %d, want 271", len(g3.Evidence))
		}
	})
}

func TestEventumDeliveryIntegrationContracts(t *testing.T) {
	ctx := t.Context()
	st, _ := openTempReviewWatchStore(t, reviewwatch.SQLiteOptions{})

	// 1. Oversized (>1 MiB) and trailing-token JSON payloads fail closed via delivery before touching SQLite.
	rxLocal, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: st, DefaultSwarmID: "swm-deliv", DefaultCost: 5})
	oversize := `{"taskName":"` + strings.Repeat("x", int(delivery.DefaultMaxPayloadBytes)+32) + `"}`
	if _, err := rxLocal.Send(ctx, ada.OutboxSlot{OperationID: "op-oversize", Payload: oversize, MaxCost: 10}); !errors.Is(err, delivery.ErrPayloadTooLarge) {
		t.Fatalf("Send(oversize) err = %v, want ErrPayloadTooLarge", err)
	}
	if _, found, _ := st.GetRepairIntent(ctx, "op-oversize"); found {
		t.Fatal("oversize JSON wrote SQLite row, want zero writes")
	}

	if _, err := rxLocal.Send(ctx, ada.OutboxSlot{OperationID: "op-trailing", Payload: `{"taskName":"a"}{"b":1}`, MaxCost: 10}); !errors.Is(err, delivery.ErrTrailingJSONData) {
		t.Fatalf("Send(trailing JSON) err = %v, want ErrTrailingJSONData", err)
	}
	if _, found, _ := st.GetRepairIntent(ctx, "op-trailing"); found {
		t.Fatal("trailing JSON wrote SQLite row, want zero writes")
	}

	// 2. Canonical digest mismatch from ReviewPort fails closed (ErrDigestMismatch / ErrConflict) without settling.
	mismatchPort := &stubReviewPort{
		repairFn: func(_ context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
			return evnectere.RepairPendingSlotResult{
				EffectKey:       req.EffectKey,
				CanonicalDigest: "sha256:wrong-digest",
				Outcome:         evnectere.RepairApplied,
			}, nil
		},
		lookupFn: func(_ context.Context, _ evnectere.ReviewScope, effectKey, _ string) (evnectere.RepairLookupResult, error) {
			return evnectere.RepairLookupResult{
				Found:     true,
				EffectKey: effectKey,
				Result: &evnectere.RepairPendingSlotResult{
					EffectKey:       effectKey,
					CanonicalDigest: "sha256:wrong-digest",
					Outcome:         evnectere.RepairApplied,
				},
			}, nil
		},
	}
	rxMismatch, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: st, Port: mismatchPort, DefaultSwarmID: "swm-deliv", DefaultCost: 5})
	if _, err := rxMismatch.Send(ctx, ada.OutboxSlot{OperationID: "op-mismatch", Payload: `{"taskName":"a"}`, MaxCost: 10}); !errors.Is(err, delivery.ErrDigestMismatch) {
		t.Fatalf("Send(digest mismatch) err = %v, want ErrDigestMismatch", err)
	}
	if lk, _, err := rxMismatch.Lookup(ctx, "op-mismatch"); !errors.Is(err, delivery.ErrDigestMismatch) || lk != effect.Uncertain {
		t.Fatalf("Lookup(digest mismatch) = (%q, %v), want (Uncertain, ErrDigestMismatch)", lk, err)
	}
}

type sqliteHookConnector struct {
	drv     driver.Driver
	dsn     string
	onQuery func(query string)
}

func (c *sqliteHookConnector) Connect(_ context.Context) (driver.Conn, error) {
	inner, err := c.drv.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return &sqliteHookConn{inner: inner, onQuery: c.onQuery}, nil
}

func (c *sqliteHookConnector) Driver() driver.Driver { return c.drv }

type sqliteHookConn struct {
	inner   driver.Conn
	onQuery func(query string)
}

func (c *sqliteHookConn) Prepare(query string) (driver.Stmt, error) { return c.inner.Prepare(query) }
func (c *sqliteHookConn) Close() error                              { return c.inner.Close() }
func (c *sqliteHookConn) Begin() (driver.Tx, error)                 { return c.inner.Begin() }

func (c *sqliteHookConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if bt, ok := c.inner.(driver.ConnBeginTx); ok {
		return bt.BeginTx(ctx, opts)
	}
	return c.inner.Begin()
}

func (c *sqliteHookConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if c.onQuery != nil {
		c.onQuery(query)
	}
	if qc, ok := c.inner.(driver.QueryerContext); ok {
		return qc.QueryContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

func TestEventumHandleSnapshotTransactionsAndRejection(t *testing.T) {
	ctx := t.Context()
	ts := time.Date(2026, 12, 24, 16, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "handle.db")
	const swarmID = "swm-handle"

	st, err := reviewwatch.OpenSQLite(ctx, dbPath, reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatalf("OpenSQLite() failed: %v", err)
	}
	defer func() { _ = st.Close() }()

	for i := range 15 {
		if err := st.AppendDecisionLog(ctx, makeSnapshotDecision(swarmID, fmt.Sprintf("d-%02d", i), ts)); err != nil {
			t.Fatal(err)
		}
	}
	if pruned, err := st.PruneDecisionLogs(ctx, 5); err != nil || pruned != 10 {
		t.Fatalf("PruneDecisionLogs(5) = (%d, %v), want (10, nil)", pruned, err)
	}
	initIntent := makeSnapshotIntent(swarmID, "intent-01", reviewwatch.IntentResolved, 1, ts)
	initOb := makeSnapshotObligation(swarmID, "ob-01", reviewwatch.StateNoOpTerminal, 1, ts)
	if err := st.SaveRepairIntentAndObligation(ctx, initIntent, initOb); err != nil {
		t.Fatal(err)
	}

	aud := ada.Audience{Tenant: "catena", Subject: swarmID, Principal: "op", Conversation: "c1", Purpose: "audit", Task: "t1"}
	entry := memory.SourceEntry{SourceID: "eventum-rw", Placement: "local", Lineage: "lin-h", Role: memory.RolePrimary, Writer: "ev", Required: true}
	man := memory.SourceManifest{ManifestID: "m-handle", Tenant: aud.Tenant, Subject: aud.Subject, PolicyRevision: "pol-1", CreatedAt: ts, Sources: []memory.SourceEntry{entry}}
	sk := memory.SourceKey(entry.SourceID, entry.Placement)

	// 1. Concrete Store typed-nil returns clean error (no panic); plain Store-only
	// PagedSource fails closed in OpenSnapshot and BuildGeneration (never silently
	// falling back to positional cursors) while preserving direct legacy ReadPage.
	var typedNilStore *reviewwatch.SQLiteStore
	if _, err := adaeventum.NewPagedSource(adaeventum.PagedSourceConfig{Store: typedNilStore, SwarmID: swarmID, Audience: aud}); err == nil {
		t.Fatal("NewPagedSource(typed-nil Store) succeeded, want error")
	}
	if _, err := adaeventum.NewSnapshotSource(adaeventum.PagedSourceConfig{Store: typedNilStore, SwarmID: swarmID, Audience: aud}); err == nil {
		t.Fatal("NewSnapshotSource(typed-nil Store) succeeded, want error")
	}
	if _, err := adaeventum.NewSnapshotSource(adaeventum.PagedSourceConfig{Store: st, SwarmID: swarmID, Audience: aud}); !errors.Is(err, memory.ErrSourceInaccessible) {
		t.Fatalf("NewSnapshotSource(Store-only) err = %v, want ErrSourceInaccessible", err)
	}
	if _, err := (&adaeventum.PagedSource{}).OpenSnapshot(ctx, entry, memory.PageCursor{}); !errors.Is(err, memory.ErrSourceInaccessible) {
		t.Fatalf("zero *PagedSource OpenSnapshot err = %v, want ErrSourceInaccessible", err)
	}

	var storeOnlySrc *adaeventum.PagedSource
	storeOnlySrc, err = adaeventum.NewPagedSource(adaeventum.PagedSourceConfig{Store: st, SwarmID: swarmID, Audience: aud})
	if err != nil {
		t.Fatalf("NewPagedSource(Store-only) failed: %v", err)
	}
	if _, ok := any(storeOnlySrc).(memory.SnapshotSource); !ok {
		t.Fatalf("*adaeventum.PagedSource does not implement memory.SnapshotSource")
	}
	if _, err := storeOnlySrc.OpenSnapshot(ctx, entry, memory.PageCursor{}); !errors.Is(err, memory.ErrSourceInaccessible) {
		t.Fatalf("Store-only OpenSnapshot err = %v, want ErrSourceInaccessible", err)
	}
	mhFail, _ := ada.OpenMemoryHost(filepath.Join(dir, "mem-fail-closed"), aud.Tenant, aud.Subject)
	if _, err := mhFail.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: storeOnlySrc}, memory.BuildOptions{PageSize: 4, AutoActivate: true, Now: ts}); !errors.Is(err, memory.ErrSourceInaccessible) {
		t.Fatalf("BuildGeneration(Store-only) err = %v, want ErrSourceInaccessible (must not fall back to positional cursors)", err)
	}
	if _, err := storeOnlySrc.ReadPage(ctx, entry, memory.PageCursor{}, -1, 4); err == nil {
		t.Fatal("Store-only ReadPage(offset=-1) succeeded, want error")
	}
	var legacyRecs []memory.SourceRecord
	for off := 0; ; {
		pg, perr := storeOnlySrc.ReadPage(ctx, entry, memory.PageCursor{}, off, 4)
		if perr != nil {
			t.Fatalf("Store-only direct ReadPage(off=%d) failed: %v", off, perr)
		}
		legacyRecs = append(legacyRecs, pg.Records...)
		if !pg.HasMore {
			break
		}
		off = pg.NextOffset
	}
	if len(legacyRecs) != 7 {
		t.Fatalf("Store-only direct ReadPage yielded %d records, want 7 (1 intent + 1 ob + 5 decisions)", len(legacyRecs))
	}

	// 2. Reference snapshot built from StorePath before mid-tx atomic write:
	// survives PruneDecisionLogs(5) with real SQLite id=11..15 (NOT 1..5).
	mhPathRef, _ := ada.OpenMemoryHost(filepath.Join(dir, "mem-path-pre"), aud.Tenant, aud.Subject)
	srcPathPre, _ := adaeventum.NewSnapshotSource(adaeventum.PagedSourceConfig{StorePath: dbPath, SwarmID: swarmID, Audience: aud})
	gPathPre, err := mhPathRef.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: srcPathPre}, memory.BuildOptions{PageSize: 4, AutoActivate: true, Now: ts})
	if err != nil {
		t.Fatalf("StorePath pre-commit build failed: %v", err)
	}

	// 3. PagedSourceConfig{Store: st, DB: roDB} (without StorePath) opens ONE read transaction and isolates
	// against an atomic SaveRepairIntentAndObligation committed between repair_intents and review_obligations queries.
	absPath, err := filepath.Abs(dbPath)
	if err != nil {
		absPath = dbPath
	}
	roDSN := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(5000)", absPath)
	baseRO, err := sql.Open("sqlite", roDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = baseRO.Close() }()

	midCommitted := false
	midIntent := makeSnapshotIntent(swarmID, "intent-mid", reviewwatch.IntentResolved, 1, ts.Add(time.Second))
	midOb := makeSnapshotObligation(swarmID, "ob-mid", reviewwatch.StateSafetyHold, 2, ts.Add(time.Second))

	roDB := sql.OpenDB(&sqliteHookConnector{
		drv: baseRO.Driver(),
		dsn: roDSN,
		onQuery: func(query string) {
			if strings.Contains(query, "FROM review_obligations") && !midCommitted {
				midCommitted = true
				if cerr := st.SaveRepairIntentAndObligation(ctx, midIntent, midOb); cerr != nil {
					t.Errorf("mid-tx SaveRepairIntentAndObligation failed: %v", cerr)
				}
			}
		},
	})
	defer func() { _ = roDB.Close() }()

	var txSrc *adaeventum.PagedSource
	txSrc, err = adaeventum.NewPagedSource(adaeventum.PagedSourceConfig{
		Store:    st,
		DB:       roDB,
		SwarmID:  swarmID,
		Audience: aud,
	})
	if err != nil {
		t.Fatalf("NewPagedSource(Store+DB) failed: %v", err)
	}
	mhTxPre, _ := ada.OpenMemoryHost(filepath.Join(dir, "mem-tx-pre"), aud.Tenant, aud.Subject)
	gTxPre, err := mhTxPre.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: txSrc}, memory.BuildOptions{PageSize: 2, AutoActivate: true, Now: ts})
	if err != nil {
		t.Fatalf("Store+DB BuildGeneration failed: %v", err)
	}
	if !midCommitted {
		t.Fatal("onQuery hook did not fire between repair_intents and review_obligations")
	}
	// Must match pre-commit snapshot identically: ZERO torn ob-mid without intent-mid, and real IDs 11..15!
	assertGenerationsEquivalent(t, "StoreDB_vs_pre_commit_StorePath", gTxPre, gPathPre)
	evMap := make(map[string]memory.Evidence, len(gTxPre.Evidence))
	for _, ev := range gTxPre.Evidence {
		evMap[ev.RecordKey] = ev
	}
	if _, ok := evMap["eventum:obligation:"+midOb.SlotKey]; ok {
		t.Fatalf("Store+DB saw torn post-tx-start obligation %q without intent", midOb.SlotKey)
	}
	if _, ok := evMap["eventum:intent:"+midIntent.EffectKey]; ok {
		t.Fatalf("Store+DB saw post-tx-start intent %q", midIntent.EffectKey)
	}
	keptDec11 := fmt.Sprintf("eventum:decision:%06d:%s", 11, makeSnapshotDecision(swarmID, "d-10", ts).SlotKey)
	if _, ok := evMap[keptDec11]; !ok {
		t.Fatalf("Store+DB synthesized index instead of real SQLite id=11 (%q missing)", keptDec11)
	}

	// Follow-up snapshot sees BOTH midIntent and midOb atomically, matching Dual(Store+StorePath) and DB-only.
	gTxPost, err := mhTxPre.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: txSrc}, memory.BuildOptions{PageSize: 2, Incremental: true, AutoActivate: true, Now: ts.Add(2 * time.Second)})
	if err != nil {
		t.Fatalf("Store+DB post-commit BuildGeneration failed: %v", err)
	}
	if txSrc.OpenCount() != 2 || txSrc.CloseCount() != 2 {
		t.Fatalf("txSrc OpenCount=%d CloseCount=%d, want (2, 2)", txSrc.OpenCount(), txSrc.CloseCount())
	}
	dualSrc, err := adaeventum.NewSnapshotSource(adaeventum.PagedSourceConfig{Store: st, StorePath: dbPath, SwarmID: swarmID, Audience: aud})
	if err != nil {
		t.Fatalf("NewSnapshotSource(Store+StorePath) failed: %v", err)
	}
	mhDual, _ := ada.OpenMemoryHost(filepath.Join(dir, "mem-dual"), aud.Tenant, aud.Subject)
	gDual, err := mhDual.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: dualSrc}, memory.BuildOptions{PageSize: 2, AutoActivate: true, Now: ts.Add(2 * time.Second)})
	if err != nil {
		t.Fatalf("Dual(Store+StorePath) BuildGeneration failed: %v", err)
	}
	if dualSrc.OpenCount() != 1 || dualSrc.CloseCount() != 1 {
		t.Fatalf("dualSrc OpenCount=%d CloseCount=%d, want (1, 1)", dualSrc.OpenCount(), dualSrc.CloseCount())
	}
	assertGenerationsEquivalent(t, "StoreDB_post_vs_DualStorePath", gTxPost, gDual)

	dbOnlySrc, err := adaeventum.NewSnapshotSource(adaeventum.PagedSourceConfig{DB: baseRO, SwarmID: swarmID, Audience: aud})
	if err != nil {
		t.Fatalf("NewSnapshotSource(DB) failed: %v", err)
	}
	mhDBOnly, _ := ada.OpenMemoryHost(filepath.Join(dir, "mem-db-only"), aud.Tenant, aud.Subject)
	gDBOnly, err := mhDBOnly.BuildGeneration(ctx, man, map[string]memory.PagedSource{sk: dbOnlySrc}, memory.BuildOptions{PageSize: 2, AutoActivate: true, Now: ts.Add(2 * time.Second)})
	if err != nil {
		t.Fatalf("DB-only BuildGeneration failed: %v", err)
	}
	if dbOnlySrc.OpenCount() != 1 || dbOnlySrc.CloseCount() != 1 {
		t.Fatalf("dbOnlySrc OpenCount=%d CloseCount=%d, want (1, 1)", dbOnlySrc.OpenCount(), dbOnlySrc.CloseCount())
	}
	assertGenerationsEquivalent(t, "DBOnly_vs_DualStorePath", gDBOnly, gDual)
	// Confirm snapshot acquisition did not close caller-owned *sql.DB.
	if err := baseRO.PingContext(ctx); err != nil {
		t.Fatalf("caller baseRO was closed by snapshot acquisition: %v", err)
	}

	// Non-blocking (b): SQLite StorePath containing '?', '#', and '%' preserves URI mode=ro via url.URL.
	// Note: OpenSQLite itself interpolates path unescaped into a file: URI, so create on a plain path and rename.
	plainSpecPath := filepath.Join(dir, "plain-spec.db")
	specialPath := filepath.Join(dir, "ev?a#b%25.db")
	stSpec, err := reviewwatch.OpenSQLite(ctx, plainSpecPath, reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatalf("OpenSQLite(plainSpecPath): %v", err)
	}
	if err := stSpec.UpsertObligation(ctx, makeSnapshotObligation("swm-uri", "ob-uri", reviewwatch.StateNoOpTerminal, 1, ts)); err != nil {
		t.Fatal(err)
	}
	_ = stSpec.Close()
	if err := os.Rename(plainSpecPath, specialPath); err != nil {
		t.Fatalf("os.Rename to specialPath: %v", err)
	}
	specSrc, err := adaeventum.NewSnapshotSource(adaeventum.PagedSourceConfig{StorePath: specialPath, SwarmID: "swm-uri", Audience: aud})
	if err != nil {
		t.Fatalf("NewSnapshotSource(specialPath): %v", err)
	}
	specSess, err := specSrc.OpenSnapshot(ctx, entry, memory.PageCursor{})
	if err != nil {
		t.Fatalf("OpenSnapshot(specialPath): %v", err)
	}
	if specPg, err := specSess.ReadPage(ctx, 0, 8); err != nil || len(specPg.Records) != 1 {
		t.Fatalf("ReadPage(specialPath) = (%+v, %v), want 1 record", specPg, err)
	}
	_ = specSess.Close()
}

func TestEventumSendExplicitIDsAndDigestMatchHEAD(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 24, 15, 30, 0, 0, time.UTC)
	clk := adaptertest.NewFixedClock(now)
	long125 := strings.Repeat("k", 125)
	long200 := strings.Repeat("m", 200)

	makeJSON := func(p adaeventum.RepairPayload) string {
		b, err := json.Marshal(p)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		return string(b)
	}

	type vector struct {
		name           string
		defaultSwarmID string
		principal      string
		slot           ada.OutboxSlot
		headExpect     func() evnectere.RepairPendingSlotRequest
		wantScope      evnectere.ReviewScope
	}

	vectors := []vector{
		{
			name:           "at_assignment_space_task_trailing_underscore",
			defaultSwarmID: "swm-raw",
			principal:      "adap-1",
			slot: ada.OutboxSlot{
				OperationID: "op-ev-vec-1", DecisionID: "dec-1", SlotName: "s1", ActionKind: "k1",
				InputDigest: "sha256:ada-input", Purpose: "repair", Destination: "eventum", MaxCost: 10,
				Payload: makeJSON(adaeventum.RepairPayload{
					SwarmID:            "swm-raw",
					TaskName:           "Fix login",
					SlotID:             "slot-alpha_",
					ExpectedAssignment: "@w1",
					ReasonRef:          "ref-1",
				}),
			},
			headExpect: func() evnectere.RepairPendingSlotRequest {
				req, err := evnectere.NewRepairPendingSlotRequest("op-ev-vec-1", evnectere.ReviewSubject{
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
			wantScope: evnectere.ReviewScope{SwarmID: "swm-raw", TaskName: "Fix login"},
		},
		{
			name:           "over_120_byte_ids_and_200_byte_assignment",
			defaultSwarmID: long125,
			principal:      "adap-200",
			slot: ada.OutboxSlot{
				OperationID: "op-ev-vec-200", DecisionID: "dec-200", MaxCost: 10,
				Payload: makeJSON(adaeventum.RepairPayload{
					TaskName:           long125,
					SlotID:             long125,
					ExpectedAssignment: long200,
					ReasonRef:          "ref-200",
				}),
			},
			headExpect: func() evnectere.RepairPendingSlotRequest {
				req, err := evnectere.NewRepairPendingSlotRequest("op-ev-vec-200", evnectere.ReviewSubject{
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
			wantScope: evnectere.ReviewScope{SwarmID: long125, TaskName: long125},
		},
		{
			name:           "subject_with_goal_protocol_stage_and_non_token_default_swarm",
			defaultSwarmID: "my swarm",
			principal:      "adap-subj",
			slot: ada.OutboxSlot{
				OperationID: "op-ev-vec-subj", DecisionID: "dec-subj", InputDigest: "sha256:ada-input", MaxCost: 10,
				Payload: makeJSON(adaeventum.RepairPayload{
					Subject: &evnectere.ReviewSubject{
						TaskName:        "Fix auth",
						GoalID:          "goal-9",
						ProtocolID:      "proto-v3",
						StageID:         "stage-2",
						Generation:      3,
						SubjectDigest:   "sha256:explicit-subj",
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
				req, err := evnectere.NewRepairPendingSlotRequest("op-ev-vec-subj", evnectere.ReviewSubject{
					SwarmID:         "my swarm",
					TaskName:        "Fix auth",
					GoalID:          "goal-9",
					ProtocolID:      "proto-v3",
					StageID:         "stage-2",
					Generation:      3,
					SubjectDigest:   "sha256:explicit-subj",
					RequiresWitness: true,
				}, evnectere.ReviewSlotRef{SlotID: "slot_end_", Role: "witness"}, 2, "@w1", "explicit-ref")
				if err != nil {
					t.Fatalf("headExpect subj: %v", err)
				}
				req.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
				req.RequestedBy = "adap-subj"
				req.RequestedAt = now.UTC()
				return req
			},
			wantScope: evnectere.ReviewScope{
				SwarmID:    "my swarm",
				TaskName:   "Fix auth",
				GoalID:     "goal-9",
				ProtocolID: "proto-v3",
				StageID:    "stage-2",
			},
		},
	}

	for _, tc := range vectors {
		t.Run(tc.name, func(t *testing.T) {
			st, dbPath := openTempReviewWatchStore(t, reviewwatch.SQLiteOptions{Clock: clk})
			var captured []evnectere.RepairPendingSlotRequest
			capPort := &stubReviewPort{
				repairFn: func(_ context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
					captured = append(captured, req)
					dig, derr := req.CanonicalDigest()
					if derr != nil {
						return evnectere.RepairPendingSlotResult{}, derr
					}
					return evnectere.RepairPendingSlotResult{
						EffectKey:       req.EffectKey,
						CanonicalDigest: dig,
						Outcome:         evnectere.RepairApplied,
						SlotStatus:      evnectere.SlotPending,
						Epoch:           req.ExpectedEpoch + 1,
						AssignmentID:    req.ExpectedAssignment,
						ReceiptDigest:   "rcpt:" + req.EffectKey,
						RecordedAt:      now,
					}, nil
				},
			}
			rx, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
				Store: st, Port: capPort, Clock: clk, DefaultSwarmID: tc.defaultSwarmID, CallerPrincipal: tc.principal, DefaultCost: 5,
			})
			if err != nil {
				t.Fatalf("NewReceiver: %v", err)
			}
			if rcpt, err := rx.Send(ctx, tc.slot); err != nil || !rcpt.Applied {
				t.Fatalf("Send = (%+v, %v), want Applied", rcpt, err)
			}
			if len(captured) != 1 {
				t.Fatalf("captured %d requests, want 1", len(captured))
			}
			got, want := captured[0], tc.headExpect()
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("captured request mismatch vs HEAD:\ngot = %+v\nwant= %+v", got, want)
			}
			if got.Scope != tc.wantScope {
				t.Fatalf("Scope = %+v, want %+v", got.Scope, tc.wantScope)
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

			// Verify persisted intent+obligation remain queryable under the un-rewritten DefaultSwarmID.
			psrc, err := adaeventum.NewSnapshotSource(adaeventum.PagedSourceConfig{
				StorePath: dbPath, SwarmID: tc.defaultSwarmID,
				Audience: ada.Audience{Tenant: "t", Subject: "s", Principal: "p", Conversation: "c", Purpose: "p", Task: "k"},
			})
			if err != nil {
				t.Fatalf("NewSnapshotSource: %v", err)
			}
			sess, err := psrc.OpenSnapshot(ctx, memory.SourceEntry{SourceID: "ev", Placement: "local", Role: memory.RolePrimary, Writer: "w"}, memory.PageCursor{})
			if err != nil {
				t.Fatalf("OpenSnapshot(%q): %v", tc.defaultSwarmID, err)
			}
			pg, err := sess.ReadPage(ctx, 0, 16)
			if err != nil || len(pg.Records) < 3 {
				t.Fatalf("ReadPage(%q) = (%+v, %v), want >=3 records (intent+ob+dec)", tc.defaultSwarmID, pg, err)
			}
			_ = sess.Close()
		})
	}

	// Retry of a pre-upgrade persisted IntentSentUnknown constructed with HEAD request matches CanonicalDigest cleanly.
	t.Run("retry_persisted_sent_unknown_from_head", func(t *testing.T) {
		st, _ := openTempReviewWatchStore(t, reviewwatch.SQLiteOptions{Clock: clk})
		headSlot := vectors[2].slot
		headReq := vectors[2].headExpect()
		headDig, err := headReq.CanonicalDigest()
		if err != nil {
			t.Fatalf("headReq.CanonicalDigest: %v", err)
		}
		slotKey := reviewwatch.SlotKey(headReq.Subject, headReq.Slot)
		preIntent := reviewwatch.RepairIntent{
			EffectKey:       headSlot.OperationID,
			CanonicalDigest: headDig,
			SlotKey:         slotKey,
			SwarmID:         headReq.Scope.SwarmID,
			Request:         headReq,
			Status:          reviewwatch.IntentSentUnknown,
			AttemptCount:    1,
			CreatedAt:       now.Add(-time.Minute),
			UpdatedAt:       now.Add(-time.Minute),
		}
		preOb := reviewwatch.ReviewObligation{
			SlotKey:   slotKey,
			Scope:     headReq.Scope,
			Subject:   headReq.Subject,
			Slot:      headReq.Slot,
			Epoch:     headReq.ExpectedEpoch,
			State:     reviewwatch.StateRepairPending,
			UpdatedAt: now.Add(-time.Minute),
		}
		if err := st.SaveRepairIntentAndObligation(ctx, preIntent, preOb); err != nil {
			t.Fatalf("seed pre-upgrade SentUnknown intent: %v", err)
		}

		retryPort := &stubReviewPort{
			repairFn: func(_ context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
				if gotDig, derr := req.CanonicalDigest(); derr != nil || gotDig != headDig {
					t.Errorf("retry CanonicalDigest = (%s, %v), want %s", gotDig, derr, headDig)
				}
				return evnectere.RepairPendingSlotResult{
					EffectKey:       req.EffectKey,
					CanonicalDigest: headDig,
					Outcome:         evnectere.RepairApplied,
					SlotStatus:      evnectere.SlotPending,
					Epoch:           req.ExpectedEpoch + 1,
					AssignmentID:    req.ExpectedAssignment,
					ReceiptDigest:   "rcpt:retry-ok",
					RecordedAt:      now,
				}, nil
			},
		}
		rx, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
			Store: st, Port: retryPort, Clock: clk, DefaultSwarmID: "my swarm", CallerPrincipal: "adap-subj", DefaultCost: 5,
		})
		if err != nil {
			t.Fatalf("NewReceiver: %v", err)
		}
		rcpt, err := rx.Send(ctx, headSlot)
		if err != nil || !rcpt.Applied {
			t.Fatalf("retry Send(IntentSentUnknown) = (%+v, %v), want Applied (no conflicting digest)", rcpt, err)
		}
		stored, found, err := st.GetRepairIntent(ctx, headSlot.OperationID)
		if err != nil || !found || stored.Status != reviewwatch.IntentResolved || stored.AttemptCount != 2 {
			t.Fatalf("stored retry intent = (%+v, found=%v, err=%v), want IntentResolved AttemptCount=2", stored, found, err)
		}
	})
}
