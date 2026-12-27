package memory_test

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	selfmem "github.com/WillBeebe/ada/adapters/self/memory"
	"github.com/WillBeebe/ada/self"
	matermem "github.com/WillBeebe/mater/memory"
)

type fakeSnapSession struct {
	meta      matermem.SnapshotMeta
	records   []matermem.SourceRecord
	driftMeta func(pageCall int, m *matermem.SnapshotMeta)
	driftPage func(pageCall int, p *matermem.SourcePage)
	calls     int
	closed    atomic.Int32
}

func (s *fakeSnapSession) Meta() matermem.SnapshotMeta { return s.meta }
func (s *fakeSnapSession) Close() error {
	s.closed.Add(1)
	return nil
}
func (s *fakeSnapSession) ReadPage(_ context.Context, offset, pageSize int) (matermem.SourcePage, error) {
	s.calls++
	if s.driftMeta != nil {
		s.driftMeta(s.calls, &s.meta)
	}
	if offset >= len(s.records) {
		return matermem.SourcePage{ReadBoundary: s.meta.Boundary, Schema: s.meta.Schema}, nil
	}
	end := offset + pageSize
	if end > len(s.records) {
		end = len(s.records)
	}
	p := matermem.SourcePage{
		Records:      s.records[offset:end],
		NextOffset:   end,
		HasMore:      end < len(s.records),
		ReadBoundary: s.meta.Boundary,
		Schema:       s.meta.Schema,
	}
	if s.driftPage != nil {
		s.driftPage(s.calls, &p)
	}
	return p, nil
}

type fakeSnapSource struct {
	meta       matermem.SnapshotMeta
	records    []matermem.SourceRecord
	openCalls  atomic.Int32
	lastCursor matermem.PageCursor
	lastSess   *fakeSnapSession
	driftMeta  func(int, *matermem.SnapshotMeta)
	driftPage  func(int, *matermem.SourcePage)
}

func (f *fakeSnapSource) ReadPage(ctx context.Context, _ matermem.SourceEntry, cursor matermem.PageCursor, offset, pageSize int) (matermem.SourcePage, error) {
	f.lastCursor = cursor
	s := &fakeSnapSession{meta: f.meta, records: f.records}
	return s.ReadPage(ctx, offset, pageSize)
}

func (f *fakeSnapSource) OpenSnapshot(_ context.Context, _ matermem.SourceEntry, cursor matermem.PageCursor) (matermem.SnapshotSession, error) {
	f.openCalls.Add(1)
	f.lastCursor = cursor
	s := &fakeSnapSession{meta: f.meta, records: f.records, driftMeta: f.driftMeta, driftPage: f.driftPage}
	f.lastSess = s
	return s, nil
}

type plainPagedSource struct {
	boundary  string
	schema    string
	records   []matermem.SourceRecord
	driftPage func(offset int, p *matermem.SourcePage)
}

func (p *plainPagedSource) ReadPage(_ context.Context, _ matermem.SourceEntry, _ matermem.PageCursor, offset, pageSize int) (matermem.SourcePage, error) {
	end := offset + pageSize
	if end > len(p.records) {
		end = len(p.records)
	}
	pg := matermem.SourcePage{
		Records:      p.records[offset:end],
		NextOffset:   end,
		HasMore:      end < len(p.records),
		ReadBoundary: p.boundary,
		Schema:       p.schema,
	}
	if p.driftPage != nil {
		p.driftPage(offset, &pg)
	}
	return pg, nil
}

func testManifest() matermem.SourceManifest {
	return matermem.SourceManifest{
		ManifestID: "m-1", Tenant: "demo", Subject: "ada-01", PolicyRevision: "pol-1",
		Sources: []matermem.SourceEntry{
			{SourceID: "builds", Placement: "main", Lineage: "lin-1", Role: matermem.RolePrimary, Writer: "w", SchemaFingerprint: "build/v1", Required: true},
			{SourceID: "notes", Placement: "main", Lineage: "lin-2", Role: matermem.RoleReplica, Writer: "w", SchemaFingerprint: "note/v1", Required: false},
		},
	}
}

func TestAudienceMappingParityAndBeforeRetrievalEnforcement(t *testing.T) {
	aud := self.Audience{
		Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
		Conversation: "alpha", Purpose: "review", Task: "task-1",
	}
	ma := selfmem.ToMemoryAudience(aud)
	if selfmem.FromMemoryAudience(ma) != aud {
		t.Fatal("audience 1:1 round-trip mismatch")
	}
	if aud.PartitionKey() != ma.Key() {
		t.Fatalf("PartitionKey %s != mater memory Audience.Key %s", aud.PartitionKey(), ma.Key())
	}

	src := &fakeSnapSource{
		meta: matermem.SnapshotMeta{SourceID: "builds", Placement: "main", Mode: matermem.SourceModeDurableJournal, Boundary: "lsn:1", Epoch: "e1", Schema: "build/v1"},
	}
	r, err := selfmem.NewReader(selfmem.Config{
		Manifest: testManifest(),
		Sources:  map[string]matermem.PagedSource{"builds@main": src},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Wrong tenant/subject must be rejected BEFORE calling OpenSnapshot.
	wrong := aud
	wrong.Subject = "ada-other"
	if _, err := r.OpenSnapshot(context.Background(), wrong, "builds@main", self.DefaultLimits()); err == nil {
		t.Fatal("expected rejection for wrong subject")
	}
	wrongTenant := aud
	wrongTenant.Tenant = "other"
	if _, err := r.OpenSnapshot(context.Background(), wrongTenant, "builds@main", self.DefaultLimits()); err == nil {
		t.Fatal("expected rejection for wrong tenant")
	}
	if _, err := r.OpenSnapshot(context.Background(), self.Audience{}, "builds@main", self.DefaultLimits()); err == nil {
		t.Fatal("expected rejection for invalid audience")
	}
	if src.openCalls.Load() != 0 {
		t.Fatalf("upstream source was invoked %d times on rejected audience", src.openCalls.Load())
	}
}

func TestReaderDriftFilteringAndEngineIntegration(t *testing.T) {
	ctx := context.Background()
	aud := self.Audience{Tenant: "demo", Subject: "ada-01", Principal: "operator-01", Conversation: "alpha", Purpose: "review", Task: "task-1"}
	recs := []matermem.SourceRecord{
		{RecordKey: "r-1", Seq: 1, Version: 1, Status: matermem.RecordClosed, Tenant: "demo", Subject: "ada-01", Principal: "operator-01", Conversation: "alpha", Purpose: "review", Task: "task-1", Author: "builder", Attribution: matermem.AttributionSystem, Body: "ok-1"},
		{RecordKey: "r-2", Seq: 2, Version: 1, Status: matermem.RecordClosed, Tenant: "demo", Subject: "ada-01", Principal: "operator-01", Conversation: "alpha", Purpose: "review", Task: "task-1", Author: "builder", Attribution: matermem.AttributionSystem, Body: "ok-2"},
		{RecordKey: "r-other-conv", Seq: 3, Version: 1, Status: matermem.RecordClosed, Tenant: "demo", Subject: "ada-01", Principal: "operator-01", Conversation: "beta", Purpose: "review", Task: "task-1", Author: "builder", Attribution: matermem.AttributionSystem, Body: "secret"},
		{RecordKey: "r-cred", Seq: 4, Version: 1, Status: matermem.RecordClosed, Tenant: "demo", Subject: "ada-01", Principal: "operator-01", Conversation: "alpha", Purpose: "review", Task: "task-1", Author: "builder", Attribution: matermem.AttributionSystem, Body: "tok", HasCredentials: true},
		{RecordKey: "r-priv", Seq: 5, Version: 1, Status: matermem.RecordClosed, Tenant: "demo", Subject: "ada-01", Principal: "operator-01", Conversation: "alpha", Purpose: "review", Task: "task-1", Author: "builder", Attribution: matermem.AttributionSystem, Body: "think", PrivateReasoning: true},
	}

	// Normal SnapshotSource + optional missing source -> OpenAll + ProjectionBuilder.
	src := &fakeSnapSource{
		meta:    matermem.SnapshotMeta{SourceID: "builds", Placement: "main", Mode: matermem.SourceModeDurableJournal, Boundary: "lsn:5", Epoch: "e1", Schema: "build/v1"},
		records: recs,
	}
	r, err := selfmem.NewReader(selfmem.Config{
		Manifest: testManifest(),
		Sources:  map[string]matermem.PagedSource{"builds@main": src},
		Cursors:  map[string]matermem.PageCursor{"builds@main": {HighWaterSeq: 10, OpenKeys: []string{"r-1"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	cuts, pins, err := r.OpenAll(ctx, aud, self.DefaultLimits())
	if err != nil {
		t.Fatalf("OpenAll: %v", err)
	}
	defer func() {
		for _, c := range cuts {
			_ = c.Close()
		}
	}()
	if len(src.lastCursor.OpenKeys) != 1 || src.lastCursor.OpenKeys[0] != "r-1" {
		t.Fatalf("cursor OpenKeys not forwarded: %+v", src.lastCursor)
	}

	// Verify only the 2 matching clean records survive (no other-conv, creds, or private reasoning).
	builder, _ := self.NewProjectionBuilder(self.DefaultFacetRegistry(), "")
	cut := self.Cut{
		Subject: aud.SubjectID(), Partition: aud.PartitionKey(),
		ApprovedManifestDigest: self.DigestBytes([]byte("m-1")),
		MemoryPin:              "pin-1", PolicyRevision: "pol-1", DisclosureRevision: "d-1",
		ConfigRef: self.ConfigRef{ID: "cfg-a"}, AsOf: time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC),
		SourcePins: pins, RevocationWatermark: "ep:0:sha256:00",
	}
	res, err := builder.BuildWithOptions(ctx, cut, cuts, self.DefaultLimits(), self.BuildOptions{PageSize: 1})
	if err != nil {
		t.Fatalf("ProjectionBuilder.BuildWithOptions: %v", err)
	}
	if len(res.Payloads) != 7 {
		t.Fatalf("expected 7 payloads, got %d", len(res.Payloads))
	}
	kBytes := res.Payloads[self.FacetKnowledge].CanonicalJSON
	for _, want := range []string{"ok-1", "ok-2"} {
		if !bytes.Contains(kBytes, []byte(want)) {
			t.Fatalf("expected clean record %q in payload: %s", want, kBytes)
		}
	}
	for _, forbid := range []string{"secret", "tok", "think", "r-other-conv", "r-cred", "r-priv"} {
		if bytes.Contains(kBytes, []byte(forbid)) {
			t.Fatalf("forbidden/filtered record token %q leaked into payload: %s", forbid, kBytes)
		}
	}
	if err := cuts["builds@main"].Close(); err != nil {
		t.Fatal(err)
	}
	if err := cuts["builds@main"].Close(); err != nil {
		t.Fatal("idempotent Close failed")
	}
	if src.lastSess.closed.Load() != 1 {
		t.Fatalf("expected underlying session closed once, got %d", src.lastSess.closed.Load())
	}

	// Epoch drift mid-scan -> wrapped ErrSnapshotDrift + DiagPinChanged.
	driftEpoch := &fakeSnapSource{
		meta:    matermem.SnapshotMeta{SourceID: "builds", Placement: "main", Mode: matermem.SourceModeDurableJournal, Boundary: "lsn:5", Epoch: "e1", Schema: "build/v1"},
		records: recs[:2],
		driftMeta: func(call int, m *matermem.SnapshotMeta) {
			if call == 2 {
				m.Epoch = "e2"
			}
		},
	}
	rDrift, _ := selfmem.NewReader(selfmem.Config{Manifest: testManifest(), Sources: map[string]matermem.PagedSource{"builds@main": driftEpoch}})
	dc, err := rDrift.OpenSnapshot(ctx, aud, "builds@main", self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer dc.Close()
	_, next, done, err := dc.NextPage(ctx, "", 1)
	if err != nil || done {
		t.Fatalf("page 1: done=%v err=%v", done, err)
	}
	if _, _, _, err := dc.NextPage(ctx, next, 1); !errors.Is(err, matermem.ErrSnapshotDrift) || !errors.Is(err, &self.SuiError{Code: self.DiagPinChanged}) {
		t.Fatalf("expected ErrSnapshotDrift + DiagPinChanged on epoch drift, got %v", err)
	}

	// Plain PagedSource mid-page schema drift -> wrapped ErrSnapshotDrift.
	plain := &plainPagedSource{
		boundary: "lsn:5", schema: "build/v1", records: recs[:2],
		driftPage: func(offset int, p *matermem.SourcePage) {
			if offset > 0 {
				p.Schema = "build/v2"
			}
		},
	}
	rPlain, _ := selfmem.NewReader(selfmem.Config{Manifest: testManifest(), Sources: map[string]matermem.PagedSource{"builds@main": plain}})
	pc, err := rPlain.OpenSnapshot(ctx, aud, "builds@main", self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	_, next, done, err = pc.NextPage(ctx, "", 1)
	if err != nil || done {
		t.Fatalf("plain page 1: done=%v err=%v", done, err)
	}
	if _, _, _, err := pc.NextPage(ctx, next, 1); !errors.Is(err, matermem.ErrSnapshotDrift) {
		t.Fatalf("expected ErrSnapshotDrift on plain paged schema drift, got %v", err)
	}

	// Real mater/memory.Store EngineGenerationCut & SubscribeRevocation (read-only).
	st, err := matermem.NewStore("demo", "ada-01")
	if err != nil {
		t.Fatal(err)
	}
	man := matermem.SourceManifest{
		ManifestID: "m-eng", Tenant: "demo", Subject: "ada-01", PolicyRevision: "pol-1",
		Sources: []matermem.SourceEntry{{SourceID: "builds", Placement: "main", Lineage: "lin-1", Role: matermem.RolePrimary, Writer: "w", Required: true}},
	}
	_, err = st.BuildGeneration(ctx, man, map[string]matermem.PagedSource{
		"builds@main": &plainPagedSource{boundary: "lsn:1", schema: "build/v1", records: recs[:1]},
	}, matermem.BuildOptions{AutoActivate: true, Now: time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)})
	if err != nil {
		t.Fatal(err)
	}
	var invalidated atomic.Int32
	epFn, detach, ok := selfmem.SubscribeRevocation(st, aud, func() { invalidated.Add(1) })
	if !ok {
		t.Fatal("expected Store to implement RevocationObservable")
	}
	defer detach()
	wm0 := selfmem.RevocationWatermark(st)
	engCut, engGen, err := selfmem.EngineGenerationCut(st, aud, self.ConfigRef{ID: "cfg-a"}, "disc-1", time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC))
	if err != nil || engGen.Pin == "" || engCut.RevocationWatermark != wm0 {
		t.Fatalf("EngineGenerationCut failed: err=%v wm=%s", err, engCut.RevocationWatermark)
	}
	// Taskless audience (Task=="") never matches records scoped to Task=="task-1".
	tasklessAud := aud
	tasklessAud.Task = ""
	tc, err := r.OpenSnapshot(ctx, tasklessAud, "builds@main", self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer tc.Close()
	tItems, _, _, err := tc.NextPage(ctx, "", 64)
	if err != nil || len(tItems) != 0 {
		t.Fatalf("taskless audience received %d task-scoped items (err=%v)", len(tItems), err)
	}

	// Meta().SourceMissing / Inaccessible flipping mid-scan -> wrapped ErrSnapshotDrift + DiagPinChanged.
	for _, tc := range []struct {
		name string
		flip func(m *matermem.SnapshotMeta)
	}{
		{"meta_source_missing", func(m *matermem.SnapshotMeta) { m.SourceMissing = true }},
		{"meta_inaccessible", func(m *matermem.SnapshotMeta) { m.Inaccessible = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			metaDrift := &fakeSnapSource{
				meta:    matermem.SnapshotMeta{SourceID: "builds", Placement: "main", Mode: matermem.SourceModeDurableJournal, Boundary: "lsn:5", Epoch: "e1", Schema: "build/v1"},
				records: recs[:2],
				driftMeta: func(call int, m *matermem.SnapshotMeta) {
					if call == 2 {
						tc.flip(m)
					}
				},
			}
			rm, _ := selfmem.NewReader(selfmem.Config{Manifest: testManifest(), Sources: map[string]matermem.PagedSource{"builds@main": metaDrift}})
			mc, err := rm.OpenSnapshot(ctx, aud, "builds@main", self.DefaultLimits())
			if err != nil {
				t.Fatal(err)
			}
			defer mc.Close()
			if _, nextM, doneM, err := mc.NextPage(ctx, "", 1); err != nil || doneM {
				t.Fatalf("page 1: done=%v err=%v", doneM, err)
			} else if _, _, _, err := mc.NextPage(ctx, nextM, 1); !errors.Is(err, matermem.ErrSnapshotDrift) || !errors.Is(err, &self.SuiError{Code: self.DiagPinChanged}) {
				t.Fatalf("expected ErrSnapshotDrift + DiagPinChanged, got %v", err)
			}
		})
	}

	// SourceMissing mid-scan (page 2) -> wrapped ErrSnapshotDrift + DiagPinChanged.
	vanish := &fakeSnapSource{
		meta:    matermem.SnapshotMeta{SourceID: "builds", Placement: "main", Mode: matermem.SourceModeDurableJournal, Boundary: "lsn:5", Epoch: "e1", Schema: "build/v1"},
		records: recs[:2],
		driftPage: func(call int, p *matermem.SourcePage) {
			if call == 2 {
				p.SourceMissing = true
			}
		},
	}
	rVanish, _ := selfmem.NewReader(selfmem.Config{Manifest: testManifest(), Sources: map[string]matermem.PagedSource{"builds@main": vanish}})
	vc, err := rVanish.OpenSnapshot(ctx, aud, "builds@main", self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer vc.Close()
	if _, nextV, doneV, err := vc.NextPage(ctx, "", 1); err != nil || doneV {
		t.Fatalf("vanish page 1: done=%v err=%v", doneV, err)
	} else if _, _, _, err := vc.NextPage(ctx, nextV, 1); !errors.Is(err, matermem.ErrSnapshotDrift) || !errors.Is(err, &self.SuiError{Code: self.DiagPinChanged}) {
		t.Fatalf("expected ErrSnapshotDrift + DiagPinChanged on mid-scan disappearance, got %v", err)
	}

	// Multi-placement manifest must NOT alias an unqualified source map key across placements.
	multiMan := matermem.SourceManifest{
		ManifestID: "m-multi", Tenant: "demo", Subject: "ada-01", PolicyRevision: "pol-1",
		Sources: []matermem.SourceEntry{
			{SourceID: "builds", Placement: "pri", Lineage: "lin-1", Role: matermem.RolePrimary, Writer: "w", Required: true},
			{SourceID: "builds", Placement: "exp", Lineage: "lin-1", Role: matermem.RoleExport, Writer: "w", Required: false},
		},
	}
	rMulti, _ := selfmem.NewReader(selfmem.Config{Manifest: multiMan, Sources: map[string]matermem.PagedSource{"builds": src}})
	if _, err := rMulti.OpenSnapshot(ctx, aud, "builds@pri", self.DefaultLimits()); !errors.Is(err, &self.SuiError{Code: self.DiagUnavailable}) {
		t.Fatalf("expected DiagUnavailable when unqualified key used with multi-placement manifest, got %v", err)
	}

	// Spoofed record role (primary inside export entry) fails closed with DiagConflict.
	spoofRec := recs[0]
	spoofRec.Role = matermem.RolePrimary
	expMan := matermem.SourceManifest{
		ManifestID: "m-exp", Tenant: "demo", Subject: "ada-01", PolicyRevision: "pol-1",
		Sources: []matermem.SourceEntry{{SourceID: "builds", Placement: "exp", Lineage: "lin-1", Role: matermem.RoleExport, Writer: "w", Required: true}},
	}
	rSpoof, _ := selfmem.NewReader(selfmem.Config{Manifest: expMan, Sources: map[string]matermem.PagedSource{
		"builds@exp": &plainPagedSource{boundary: "lsn:1", schema: "build/v1", records: []matermem.SourceRecord{spoofRec}},
	}})
	sc, err := rSpoof.OpenSnapshot(ctx, aud, "builds@exp", self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer sc.Close()
	if _, _, _, err := sc.NextPage(ctx, "", 16); !errors.Is(err, &self.SuiError{Code: self.DiagConflict}) {
		t.Fatalf("expected DiagConflict on spoofed record role, got %v", err)
	}

	// EngineGenerationCut rejects wrong subject.
	wrongAud := aud
	wrongAud.Subject = "ada-other"
	if _, _, err := selfmem.EngineGenerationCut(st, wrongAud, self.ConfigRef{ID: "cfg-a"}, "disc-1", time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)); err == nil {
		t.Fatal("expected EngineGenerationCut to reject mismatched subject")
	}

	if err := st.Revoke(matermem.Revocation{ID: "rev-1", Tenant: "demo", Subject: "ada-01", SourceID: "builds", Reason: "test"}); err != nil {
		t.Fatal(err)
	}
	if epFn() == 0 || invalidated.Load() == 0 || selfmem.RevocationWatermark(st) == wm0 {
		t.Fatalf("revocation did not advance epoch/watermark: ep=%d inv=%d wm=%s", epFn(), invalidated.Load(), selfmem.RevocationWatermark(st))
	}
}
