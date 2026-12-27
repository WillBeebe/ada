package self_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada/self"
)

type memSnapshotCut struct {
	pin                 self.SourcePin
	items               []json.RawMessage
	driftAtPage         int // >=1 mutates pin boundary before returning that page (1-indexed)
	driftCoverageAtPage int // >=1 mutates pin coverage before returning that page (1-indexed)
	driftCoverageTo     self.CoverageStatus
	stallAtPage         int // >=1 returns same cursor with done=false
	readCount           int
}

func (m *memSnapshotCut) Pin() self.SourcePin { return m.pin }
func (m *memSnapshotCut) Close() error        { return nil }
func (m *memSnapshotCut) NextPage(_ context.Context, cursor string, pageSize int) ([]json.RawMessage, string, bool, error) {
	m.readCount++
	if m.driftAtPage > 0 && m.readCount == m.driftAtPage {
		m.pin.Boundary = m.pin.Boundary + "-drifted"
	}
	if m.driftCoverageAtPage > 0 && m.readCount == m.driftCoverageAtPage {
		cov := m.driftCoverageTo
		if cov == "" {
			cov = self.CoverageUnavailable
		}
		m.pin.Coverage = cov
	}
	if m.stallAtPage > 0 && m.readCount == m.stallAtPage {
		return nil, cursor, false, nil
	}
	off := 0
	if cursor != "" {
		off, _ = strconv.Atoi(cursor)
	}
	if off >= len(m.items) {
		return nil, "", true, nil
	}
	end := off + pageSize
	if end > len(m.items) {
		end = len(m.items)
	}
	batch := m.items[off:end]
	if end >= len(m.items) {
		return batch, "", true, nil
	}
	return batch, strconv.Itoa(end), false, nil
}

func makePin(sourceID, placement, role, boundary string, required bool) self.SourcePin {
	dig, _ := self.DomainDigest(self.DomainSourcePin, 1, []string{sourceID, placement, role, boundary})
	return self.SourcePin{
		SourceID: sourceID, Placement: placement, Lineage: "lin-" + sourceID,
		Role: role, Schema: "rec/v1", Boundary: boundary, Revision: boundary,
		Digest: dig, Required: required, Coverage: self.CoverageComplete,
	}
}

func makeRecord(t *testing.T, sourceID, placement, role, key, logicalID string, ver, seq uint64, status string, body any, lossy bool, supersedes string, facets ...self.FacetKind) json.RawMessage {
	t.Helper()
	cb, err := self.CanonicalJSON(body)
	if err != nil {
		t.Fatal(err)
	}
	ir := self.IngestedRecord{
		SourceID: sourceID, Placement: placement, Lineage: "lin-" + sourceID,
		Role: role, RecordKey: key, LogicalID: logicalID,
		Version: self.Uint64Str(ver), Seq: self.Uint64Str(seq),
		Status: status, BodyDigest: self.DigestBytes(cb), Body: cb,
		Lossy: lossy, Supersedes: supersedes, Facets: facets,
	}
	raw, err := self.CanonicalJSON(ir)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func baseCut(now time.Time, pins ...self.SourcePin) self.Cut {
	aud := testAudience()
	return self.Cut{
		Subject:                aud.SubjectID(),
		Partition:              aud.PartitionKey(),
		ApprovedManifestDigest: testDigest("manifest"),
		MemoryPin:              "mpin-1",
		PolicyRevision:         "pol-1",
		DisclosureRevision:     "disc-1",
		ConfigRef:              self.ConfigRef{ID: "cfg-a"},
		AsOf:                   now,
		SourcePins:             pins,
		RevocationWatermark:    "ep:0:sha256:00",
	}
}

type countingReducer struct {
	inner self.FacetReducer
	calls atomic.Int32
}

func (c *countingReducer) Kind() self.FacetKind { return c.inner.Kind() }
func (c *countingReducer) Reduce(ctx context.Context, cut self.Cut, snaps map[string][]json.RawMessage, lim self.Limits) (self.FacetPayload, error) {
	c.calls.Add(1)
	return c.inner.Reduce(ctx, cut, snaps, lim)
}

func TestProjectionDeterminismPageSizesAndShuffledPlacements_C03(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	b, err := self.NewProjectionBuilder(self.DefaultFacetRegistry(), "")
	if err != nil {
		t.Fatal(err)
	}
	pinA := makePin("builds", "main", self.RolePrimary, "lsn:20", true)
	pinB := makePin("notes", "main", self.RoleReplica, "lsn:10", false)

	var recsA []json.RawMessage
	for i := 1; i <= 15; i++ {
		recsA = append(recsA, makeRecord(t, "builds", "main", self.RolePrimary, "b-"+strconv.Itoa(i), "", 1, uint64(i), "closed", map[string]any{"n": i}, false, ""))
	}
	recsB := []json.RawMessage{
		makeRecord(t, "notes", "main", self.RoleReplica, "n-2", "", 1, 2, "closed", map[string]any{"k": "two", "a": 2}, false, ""),
		makeRecord(t, "notes", "main", self.RoleReplica, "n-1", "", 1, 1, "closed", map[string]any{"a": 1, "k": "one"}, false, ""),
	}

	var refDigest self.Digest
	for _, ps := range []int{1, 7, 128} {
		// Reverse pin order on ps==7 and reverse record insertion order on ps==128.
		pins := []self.SourcePin{pinA, pinB}
		rA := append([]json.RawMessage{}, recsA...)
		if ps == 7 {
			pins = []self.SourcePin{pinB, pinA}
		}
		if ps == 128 {
			for i, j := 0, len(rA)-1; i < j; i, j = i+1, j-1 {
				rA[i], rA[j] = rA[j], rA[i]
			}
		}
		res, err := b.BuildWithOptions(ctx, baseCut(now, pins...), map[string]self.SnapshotCut{
			"builds@main": &memSnapshotCut{pin: pinA, items: rA},
			"notes@main":  &memSnapshotCut{pin: pinB, items: recsB},
		}, self.DefaultLimits(), self.BuildOptions{PageSize: ps, PublicationOperation: "op-fixed"})
		if err != nil {
			t.Fatalf("pageSize=%d build failed: %v", ps, err)
		}
		if refDigest == "" {
			refDigest = res.Generation.LogicalDigest
		} else if res.Generation.LogicalDigest != refDigest {
			t.Fatalf("pageSize=%d logicalDigest=%s != %s", ps, res.Generation.LogicalDigest, refDigest)
		}
	}

	// Equal semantics with different sequence/parent/disclosure/asOf/opID -> same LogicalDigest, distinct PublicationDigest.
	cut2 := baseCut(now.Add(time.Hour), pinA, pinB)
	cut2.DisclosureRevision = "disc-2"
	r1, err := b.BuildWithOptions(ctx, baseCut(now, pinA, pinB), map[string]self.SnapshotCut{
		"builds@main": &memSnapshotCut{pin: pinA, items: recsA},
		"notes@main":  &memSnapshotCut{pin: pinB, items: recsB},
	}, self.DefaultLimits(), self.BuildOptions{Sequence: 1, PublicationOperation: "op-1"})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := b.BuildWithOptions(ctx, cut2, map[string]self.SnapshotCut{
		"builds@main": &memSnapshotCut{pin: pinA, items: recsA},
		"notes@main":  &memSnapshotCut{pin: pinB, items: recsB},
	}, self.DefaultLimits(), self.BuildOptions{Sequence: 2, ParentID: r1.Generation.GenerationID, PublicationOperation: "op-2"})
	if err != nil {
		t.Fatal(err)
	}
	if r1.Generation.LogicalDigest != r2.Generation.LogicalDigest {
		t.Fatal("expected equal LogicalDigest for equal semantics")
	}
	if r1.Generation.PublicationDigest == r2.Generation.PublicationDigest || r1.Generation.GenerationID == r2.Generation.GenerationID {
		t.Fatal("expected distinct PublicationDigest and GenerationID for different parent/seq/cut/opID")
	}
}

type revisionSensitiveReducer struct {
	kind  self.FacetKind
	calls atomic.Int32
}

func (r *revisionSensitiveReducer) Kind() self.FacetKind { return r.kind }
func (r *revisionSensitiveReducer) Reduce(_ context.Context, cut self.Cut, snaps map[string][]json.RawMessage, lim self.Limits) (self.FacetPayload, error) {
	r.calls.Add(1)
	type pinInfo struct {
		ID     string `json:"id"`
		Rev    string `json:"rev"`
		Schema string `json:"schema"`
	}
	pis := make([]pinInfo, 0, len(cut.SourcePins))
	for _, p := range cut.SourcePins {
		pis = append(pis, pinInfo{ID: p.SourceID, Rev: p.Revision, Schema: p.Schema})
	}
	recCount := 0
	for _, v := range snaps {
		recCount += len(v)
	}
	doc := struct {
		Pins      []pinInfo   `json:"pins"`
		Manifest  self.Digest `json:"manifest"`
		MemoryPin string      `json:"memoryPin"`
		MaxItems  int         `json:"maxItems"`
		MaxTokens int         `json:"maxTokens"`
		TimeoutNS int64       `json:"timeoutNs"`
		RecCount  int         `json:"recCount"`
	}{
		Pins:      pis,
		Manifest:  cut.ApprovedManifestDigest,
		MemoryPin: cut.MemoryPin,
		MaxItems:  lim.MaxItems,
		MaxTokens: lim.MaxTokens,
		TimeoutNS: int64(lim.PassTimeout),
		RecCount:  recCount,
	}
	canon, err := self.CanonicalJSON(doc)
	if err != nil {
		return self.FacetPayload{}, err
	}
	return self.FacetPayload{
		Schema:        self.SchemaVersion,
		Kind:          r.kind,
		Subject:       cut.Subject,
		Partition:     cut.Partition,
		CanonicalJSON: canon,
	}, nil
}

func TestProjectionIncrementalReuseAndOracle_C03(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

	counters := make(map[self.FacetKind]*countingReducer)
	var reducers []self.FacetReducer
	for _, k := range self.AllFacetKinds() {
		cr := &countingReducer{inner: self.DefaultFacetReducer(k)}
		counters[k] = cr
		reducers = append(reducers, cr)
	}
	reg, err := self.NewFacetRegistry(reducers...)
	if err != nil {
		t.Fatal(err)
	}
	b, err := self.NewProjectionBuilder(reg, "eval-v1")
	if err != nil {
		t.Fatal(err)
	}
	facetDeps := map[self.FacetKind][]string{
		self.FacetKnowledge:     {"src-k"},
		self.FacetCapabilities:  {"src-c"},
		self.FacetIdentity:      {},
		self.FacetIntentions:    {},
		self.FacetRelationships: {},
		self.FacetOperations:    {},
		self.FacetDevelopment:   {},
	}

	pinK := makePin("src-k", "main", self.RolePrimary, "lsn:1", true)
	pinC1 := makePin("src-c", "main", self.RolePrimary, "lsn:1", true)
	itemsK := []json.RawMessage{
		makeRecord(t, "src-k", "main", self.RolePrimary, "k-1", "", 1, 1, "closed", map[string]any{"v": 1}, false, "", self.FacetKnowledge),
	}
	itemsC1 := []json.RawMessage{
		makeRecord(t, "src-c", "main", self.RolePrimary, "c-1", "", 1, 2, "closed", map[string]any{"pass": 8}, false, "", self.FacetCapabilities),
	}
	r1, err := b.BuildWithOptions(ctx, baseCut(now, pinK, pinC1), map[string]self.SnapshotCut{
		"src-k": &memSnapshotCut{pin: pinK, items: itemsK},
		"src-c": &memSnapshotCut{pin: pinC1, items: itemsC1},
	}, self.DefaultLimits(), self.BuildOptions{FacetDependencies: facetDeps, PublicationOperation: "op-1"})
	if err != nil {
		t.Fatal(err)
	}
	resetCounters := func() {
		for _, k := range self.AllFacetKinds() {
			counters[k].calls.Store(0)
		}
	}

	// Reversed SourcePins order with identical inputs & intact PreviousPayloads -> reuse all 7 facets.
	resetCounters()
	same, err := b.BuildWithOptions(ctx, baseCut(now, pinC1, pinK), map[string]self.SnapshotCut{
		"src-k": &memSnapshotCut{pin: pinK, items: itemsK},
		"src-c": &memSnapshotCut{pin: pinC1, items: itemsC1},
	}, self.DefaultLimits(), self.BuildOptions{Previous: &r1.Generation, PreviousPayloads: r1.Payloads, FacetDependencies: facetDeps, PublicationOperation: "op-same"})
	if err != nil {
		t.Fatalf("identical reuse failed: %v", err)
	}
	if len(same.ReusedFacets) != 7 || len(same.ComputedFacets) != 0 || string(same.Payloads[self.FacetKnowledge].CanonicalJSON) != string(r1.Payloads[self.FacetKnowledge].CanonicalJSON) {
		t.Fatalf("expected all 7 facets reused cleanly: reused=%v computed=%v", same.ReusedFacets, same.ComputedFacets)
	}

	// Tampered PreviousPayloads / ObjectRef must be rejected with DiagCorrupt.
	tamperCases := []struct {
		name   string
		mutate func(prev *self.Generation, pps map[self.FacetKind]self.FacetPayload)
	}{
		{
			name: "replaced_canonical_json_same_header",
			mutate: func(_ *self.Generation, pps map[self.FacetKind]self.FacetPayload) {
				pp := pps[self.FacetKnowledge].Clone()
				pp.CanonicalJSON = json.RawMessage(`{"facet":"knowledge","sources":[{"records":[],"sourceId":"tampered"}]}`)
				pps[self.FacetKnowledge] = pp
			},
		},
		{
			name: "non_canonical_whitespace_same_facts",
			mutate: func(_ *self.Generation, pps map[self.FacetKind]self.FacetPayload) {
				pp := pps[self.FacetKnowledge].Clone()
				pp.CanonicalJSON = append([]byte(" "), pp.CanonicalJSON...)
				pps[self.FacetKnowledge] = pp
			},
		},
		{
			name: "mutated_input_dependencies",
			mutate: func(_ *self.Generation, pps map[self.FacetKind]self.FacetPayload) {
				pp := pps[self.FacetKnowledge].Clone()
				pp.InputDependencies = append(pp.InputDependencies, "extra-dep")
				pps[self.FacetKnowledge] = pp
			},
		},
		{
			name: "mutated_payload_logical_digest",
			mutate: func(_ *self.Generation, pps map[self.FacetKind]self.FacetPayload) {
				pp := pps[self.FacetKnowledge].Clone()
				pp.LogicalDigest = self.DigestBytes([]byte("other"))
				pps[self.FacetKnowledge] = pp
			},
		},
		{
			name: "mutated_prev_object_ref_digest",
			mutate: func(prev *self.Generation, _ map[self.FacetKind]self.FacetPayload) {
				prev.Facets[self.FacetKnowledge.Index()].ObjectRef.Digest = self.DigestBytes([]byte("bad-obj"))
			},
		},
	}
	for _, tc := range tamperCases {
		t.Run("tamper_"+tc.name, func(t *testing.T) {
			prevCopy := r1.Generation.Clone()
			ppsCopy := make(map[self.FacetKind]self.FacetPayload, len(r1.Payloads))
			for k, v := range r1.Payloads {
				ppsCopy[k] = v.Clone()
			}
			tc.mutate(&prevCopy, ppsCopy)
			_, err := b.BuildWithOptions(ctx, baseCut(now, pinK, pinC1), map[string]self.SnapshotCut{
				"src-k": &memSnapshotCut{pin: pinK, items: itemsK},
				"src-c": &memSnapshotCut{pin: pinC1, items: itemsC1},
			}, self.DefaultLimits(), self.BuildOptions{Previous: &prevCopy, PreviousPayloads: ppsCopy, FacetDependencies: facetDeps, PublicationOperation: "op-tamper"})
			if !errors.Is(err, &self.SuiError{Code: self.DiagCorrupt}) {
				t.Fatalf("expected DiagCorrupt for %s, got %v", tc.name, err)
			}
		})
	}

	// Tampered prev.LogicalDigest (without PreviousPayloads) forces full recompute instead of reusing.
	resetCounters()
	badPrev := r1.Generation.Clone()
	badPrev.LogicalDigest = self.DigestBytes([]byte("stale-root"))
	rebuilt, err := b.BuildWithOptions(ctx, baseCut(now, pinK, pinC1), map[string]self.SnapshotCut{
		"src-k": &memSnapshotCut{pin: pinK, items: itemsK},
		"src-c": &memSnapshotCut{pin: pinC1, items: itemsC1},
	}, self.DefaultLimits(), self.BuildOptions{Previous: &badPrev, FacetDependencies: facetDeps, PublicationOperation: "op-rebuilt"})
	if err != nil || len(rebuilt.ReusedFacets) != 0 || len(rebuilt.ComputedFacets) != 7 {
		t.Fatalf("corrupted prev.LogicalDigest must disable reuse: err=%v reused=%v", err, rebuilt.ReusedFacets)
	}

	// Change ONLY src-c; 6 other facets (with unchanged scoped dependencies) must be reused without invoking reducers.
	resetCounters()
	pinC2 := makePin("src-c", "main", self.RolePrimary, "lsn:2", true)
	itemsC2 := []json.RawMessage{
		makeRecord(t, "src-c", "main", self.RolePrimary, "c-1", "", 2, 3, "closed", map[string]any{"pass": 9}, false, "", self.FacetCapabilities),
	}
	inc, err := b.BuildWithOptions(ctx, baseCut(now, pinK, pinC2), map[string]self.SnapshotCut{
		"src-k": &memSnapshotCut{pin: pinK, items: itemsK},
		"src-c": &memSnapshotCut{pin: pinC2, items: itemsC2},
	}, self.DefaultLimits(), self.BuildOptions{Previous: &r1.Generation, PreviousPayloads: r1.Payloads, FacetDependencies: facetDeps, PublicationOperation: "op-2"})
	if err != nil {
		t.Fatalf("incremental build failed: %v", err)
	}
	if len(inc.ReusedFacets) != 6 || len(inc.ComputedFacets) != 1 || inc.ComputedFacets[0] != self.FacetCapabilities {
		t.Fatalf("reused=%v computed=%v, want 6 reused + only capabilities computed", inc.ReusedFacets, inc.ComputedFacets)
	}
	if counters[self.FacetKnowledge].calls.Load() != 0 || counters[self.FacetCapabilities].calls.Load() != 1 {
		t.Fatalf("unexpected reducer call counts: knowledge=%d capabilities=%d", counters[self.FacetKnowledge].calls.Load(), counters[self.FacetCapabilities].calls.Load())
	}

	// Full rebuild oracle must agree on every semantic facet digest.
	full, err := b.BuildWithOptions(ctx, baseCut(now, pinK, pinC2), map[string]self.SnapshotCut{
		"src-k": &memSnapshotCut{pin: pinK, items: itemsK},
		"src-c": &memSnapshotCut{pin: pinC2, items: itemsC2},
	}, self.DefaultLimits(), self.BuildOptions{FacetDependencies: facetDeps, PublicationOperation: "op-full"})
	if err != nil {
		t.Fatal(err)
	}
	if err := self.CompareGenerations(full.Generation, inc.Generation); err != nil {
		t.Fatalf("oracle mismatch: %v", err)
	}

	// Revision-, schema-, manifest-, memoryPin-, and limits-sensitive reducer:
	// identical records with any changed observable input must recompute and match full rebuild.
	relRed := &revisionSensitiveReducer{kind: self.FacetRelationships}
	kbRed := &revisionSensitiveReducer{kind: self.FacetKnowledge}
	rsReducers := make([]self.FacetReducer, 0, self.FacetCount)
	for _, k := range self.AllFacetKinds() {
		switch k {
		case self.FacetRelationships:
			rsReducers = append(rsReducers, relRed)
		case self.FacetKnowledge:
			rsReducers = append(rsReducers, kbRed)
		default:
			rsReducers = append(rsReducers, self.DefaultFacetReducer(k))
		}
	}
	rsReg, err := self.NewFacetRegistry(rsReducers...)
	if err != nil {
		t.Fatal(err)
	}
	rsB, err := self.NewProjectionBuilder(rsReg, "eval-v1")
	if err != nil {
		t.Fatal(err)
	}
	rsDeps := map[self.FacetKind][]string{
		self.FacetRelationships: {"rel"},
		self.FacetKnowledge:     {"kb"},
		self.FacetIdentity:      {},
		self.FacetCapabilities:  {},
		self.FacetIntentions:    {},
		self.FacetOperations:    {},
		self.FacetDevelopment:   {},
	}
	pinRel := makePin("rel", "main", self.RolePrimary, "lsn:1", true)
	pinKB := makePin("kb", "main", self.RolePrimary, "lsn:1", true)
	recRel := []json.RawMessage{makeRecord(t, "rel", "main", self.RolePrimary, "p-1", "", 1, 1, "closed", map[string]any{"pref": "terse"}, false, "")}
	recKB := []json.RawMessage{makeRecord(t, "kb", "main", self.RolePrimary, "k-1", "", 1, 1, "closed", map[string]any{"fact": "ok"}, false, "")}
	rsBase, err := rsB.BuildWithOptions(ctx, baseCut(now, pinRel, pinKB), map[string]self.SnapshotCut{
		"rel": &memSnapshotCut{pin: pinRel, items: recRel},
		"kb":  &memSnapshotCut{pin: pinKB, items: recKB},
	}, self.DefaultLimits(), self.BuildOptions{FacetDependencies: rsDeps, PublicationOperation: "rs-1"})
	if err != nil {
		t.Fatal(err)
	}

	perturbations := []struct {
		name           string
		wantReused     int
		wantKBReused   bool
		wantDigestDiff bool
		apply          func(pRel *self.SourcePin, cut *self.Cut, lim *self.Limits)
	}{
		{"pin_revision", 6, true, true, func(pRel *self.SourcePin, _ *self.Cut, _ *self.Limits) { pRel.Revision = "lsn:1-rev2" }},
		{"pin_schema", 6, true, true, func(pRel *self.SourcePin, _ *self.Cut, _ *self.Limits) { pRel.Schema = "rec/v2" }},
		{"approved_manifest", 0, false, true, func(_ *self.SourcePin, c *self.Cut, _ *self.Limits) {
			c.ApprovedManifestDigest = self.DigestBytes([]byte("manifest-2"))
		}},
		{"memory_pin", 0, false, true, func(_ *self.SourcePin, c *self.Cut, _ *self.Limits) { c.MemoryPin = "mpin-2" }},
		{"limits_max_items", 0, false, true, func(_ *self.SourcePin, _ *self.Cut, l *self.Limits) { l.MaxItems = 12 }},
		{"limits_max_tokens", 0, false, true, func(_ *self.SourcePin, _ *self.Cut, l *self.Limits) { l.MaxTokens = 999 }},
		{"limits_pass_timeout", 0, false, true, func(_ *self.SourcePin, _ *self.Cut, l *self.Limits) { l.PassTimeout = 9 * time.Second }},
		{"policy_revision", 0, false, true, func(_ *self.SourcePin, c *self.Cut, _ *self.Limits) { c.PolicyRevision = "pol-2" }},
		{"disclosure_revision", 0, false, false, func(_ *self.SourcePin, c *self.Cut, _ *self.Limits) { c.DisclosureRevision = "disc-2" }},
		{"revocation_watermark", 0, false, false, func(_ *self.SourcePin, c *self.Cut, _ *self.Limits) { c.RevocationWatermark = "ep:1:sha256:11" }},
		{"config_ref", 0, false, true, func(_ *self.SourcePin, c *self.Cut, _ *self.Limits) { c.ConfigRef = self.ConfigRef{ID: "cfg-b"} }},
		{"as_of", 0, false, false, func(_ *self.SourcePin, c *self.Cut, _ *self.Limits) { c.AsOf = now.Add(time.Minute) }},
	}
	for _, pt := range perturbations {
		t.Run("reuse_invalidated_by_"+pt.name, func(t *testing.T) {
			pRel := pinRel
			lim := self.DefaultLimits()
			cut := baseCut(now, pRel, pinKB)
			pt.apply(&pRel, &cut, &lim)
			cut.SourcePins = []self.SourcePin{pRel, pinKB}

			relRed.calls.Store(0)
			kbRed.calls.Store(0)
			incRes, err := rsB.BuildWithOptions(ctx, cut, map[string]self.SnapshotCut{
				"rel": &memSnapshotCut{pin: pRel, items: recRel},
				"kb":  &memSnapshotCut{pin: pinKB, items: recKB},
			}, lim, self.BuildOptions{Previous: &rsBase.Generation, PreviousPayloads: rsBase.Payloads, FacetDependencies: rsDeps, PublicationOperation: "rs-inc"})
			if err != nil {
				t.Fatalf("incremental build failed: %v", err)
			}
			fullRes, err := rsB.BuildWithOptions(ctx, cut, map[string]self.SnapshotCut{
				"rel": &memSnapshotCut{pin: pRel, items: recRel},
				"kb":  &memSnapshotCut{pin: pinKB, items: recKB},
			}, lim, self.BuildOptions{FacetDependencies: rsDeps, PublicationOperation: "rs-full"})
			if err != nil {
				t.Fatalf("full build failed: %v", err)
			}
			if err := self.CompareGenerations(fullRes.Generation, incRes.Generation); err != nil {
				t.Fatalf("oracle mismatch: %v", err)
			}
			if relRed.calls.Load() != 2 { // 1 incremental recompute + 1 full rebuild
				t.Fatalf("expected relationship reducer recomputed (2 calls incl full), got %d", relRed.calls.Load())
			}
			if len(incRes.ReusedFacets) != pt.wantReused {
				t.Fatalf("reused=%d (%v), want %d", len(incRes.ReusedFacets), incRes.ReusedFacets, pt.wantReused)
			}
			wantKBCalls := int32(2)
			if pt.wantKBReused {
				wantKBCalls = 1 // skipped in incremental, called only in full rebuild
			}
			if kbRed.calls.Load() != wantKBCalls {
				t.Fatalf("kb reducer calls=%d, want %d", kbRed.calls.Load(), wantKBCalls)
			}
			if pt.wantDigestDiff && incRes.Generation.LogicalDigest == rsBase.Generation.LogicalDigest {
				t.Fatalf("expected LogicalDigest to change on %s", pt.name)
			}
		})
	}
}

func TestProjectionPrecedenceConflictsDriftAndMissing_C04_C05(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	b, _ := self.NewProjectionBuilder(self.DefaultFacetRegistry(), "")

	// Placement precedence order: primary > segment > replica > export > unresolved.
	roles := []string{self.RolePrimary, self.RoleSegment, self.RoleReplica, self.RoleExport, self.RoleUnresolved}
	prev := 999
	for _, r := range roles {
		p, err := self.PlacementPrecedence(r)
		if err != nil || p >= prev {
			t.Fatalf("bad precedence for %s: %d (prev %d) err=%v", r, p, prev, err)
		}
		prev = p
	}
	if _, err := self.PlacementPrecedence("bogus"); err == nil {
		t.Fatal("expected bogus role error")
	}

	// Missing required source fails closed with DiagUnavailable.
	reqPin := makePin("req", "main", self.RolePrimary, "lsn:1", true)
	if _, err := b.Build(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{}, self.DefaultLimits()); !errors.Is(err, &self.SuiError{Code: self.DiagUnavailable}) {
		t.Fatalf("expected DiagUnavailable for missing required source, got %v", err)
	}

	// Missing optional source yields explicit unavailable coverage without failure.
	optPin := makePin("opt", "main", self.RoleReplica, "lsn:1", false)
	resOpt, err := b.BuildWithOptions(ctx, baseCut(now, reqPin, optPin), map[string]self.SnapshotCut{
		"req@main": &memSnapshotCut{pin: reqPin, items: nil},
	}, self.DefaultLimits(), self.BuildOptions{})
	if err != nil {
		t.Fatalf("missing optional source failed: %v", err)
	}
	foundOptUnavail := false
	for _, c := range resOpt.Generation.Coverage {
		if c.SourceID == "opt" && c.Status == self.CoverageUnavailable && !c.Required && c.Diagnostic == self.DiagUnavailable {
			foundOptUnavail = true
		}
	}
	if !foundOptUnavail {
		t.Fatalf("expected explicit unavailable coverage for optional source, got %+v", resOpt.Generation.Coverage)
	}

	// Mid-page drift fails closed with DiagPinChanged.
	driftItems := []json.RawMessage{
		makeRecord(t, "req", "main", self.RolePrimary, "r-1", "", 1, 1, "closed", map[string]any{"x": 1}, false, ""),
		makeRecord(t, "req", "main", self.RolePrimary, "r-2", "", 1, 2, "closed", map[string]any{"x": 2}, false, ""),
	}
	if _, err := b.BuildWithOptions(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{
		"req@main": &memSnapshotCut{pin: reqPin, items: driftItems, driftAtPage: 2},
	}, self.DefaultLimits(), self.BuildOptions{PageSize: 1}); !errors.Is(err, &self.SuiError{Code: self.DiagPinChanged}) {
		t.Fatalf("expected DiagPinChanged on mid-page drift, got %v", err)
	}

	// Coverage drift at open and at page boundaries fails closed with DiagPinChanged (required and optional).
	for _, required := range []bool{true, false} {
		covPin := makePin("req", "main", self.RolePrimary, "lsn:1", required)
		openUnavail := covPin
		openUnavail.Coverage = self.CoverageUnavailable
		if _, err := b.BuildWithOptions(ctx, baseCut(now, covPin), map[string]self.SnapshotCut{
			"req@main": &memSnapshotCut{pin: openUnavail, items: driftItems},
		}, self.DefaultLimits(), self.BuildOptions{PageSize: 1}); !errors.Is(err, &self.SuiError{Code: self.DiagPinChanged}) {
			t.Fatalf("expected DiagPinChanged on open coverage drift (required=%v), got %v", required, err)
		}
		if _, err := b.BuildWithOptions(ctx, baseCut(now, covPin), map[string]self.SnapshotCut{
			"req@main": &memSnapshotCut{pin: covPin, items: driftItems, driftCoverageAtPage: 2, driftCoverageTo: self.CoverageUnavailable},
		}, self.DefaultLimits(), self.BuildOptions{PageSize: 1}); !errors.Is(err, &self.SuiError{Code: self.DiagPinChanged}) {
			t.Fatalf("expected DiagPinChanged on mid-page coverage drift (required=%v), got %v", required, err)
		}
	}

	// Also verify mid-scan coverage drift before page 2 stops before calling NextPage a second time.
	var pinCalls int
	preCut := &memSnapshotCut{pin: reqPin, items: driftItems}
	preWrap := &pinHookCut{inner: preCut, pinFn: func() self.SourcePin {
		pinCalls++
		p := preCut.Pin()
		if pinCalls >= 4 { // 1: open, 2: pre-page-1, 3: post-page-1, 4: pre-page-2
			p.Coverage = self.CoverageUnavailable
		}
		return p
	}}
	if _, err := b.BuildWithOptions(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{
		"req@main": preWrap,
	}, self.DefaultLimits(), self.BuildOptions{PageSize: 1}); !errors.Is(err, &self.SuiError{Code: self.DiagPinChanged}) {
		t.Fatalf("expected DiagPinChanged on pre-page-2 coverage drift, got %v", err)
	}
	if preCut.readCount != 1 {
		t.Fatalf("expected scan to stop before page 2 read, got readCount=%d", preCut.readCount)
	}

	// Count-only boundaries rejected (matching mater/memory.IsCountOnlyBoundary).
	for _, bnd := range []string{"total=42", "count-42", "42-items", "count:42", "42"} {
		badPin := makePin("req", "main", self.RolePrimary, bnd, true)
		if _, err := b.Build(ctx, baseCut(now, badPin), map[string]self.SnapshotCut{}, self.DefaultLimits()); err == nil {
			t.Fatalf("expected count-only boundary %q rejection", bnd)
		}
	}

	// Lossy export cannot displace primary (no conflict, primary wins, coverage collapses to 1 complete required entry).
	pPri := makePin("s", "pri", self.RolePrimary, "lsn:5", true)
	pExp := makePin("s", "exp", self.RoleExport, "lsn:5", false)
	priRec := makeRecord(t, "s", "pri", self.RolePrimary, "k-1", "log-1", 1, 1, "closed", map[string]any{"v": "authoritative"}, false, "")
	expRec := makeRecord(t, "s", "exp", self.RoleExport, "k-1", "log-1", 9, 9, "closed", map[string]any{"v": "lossy-truncated"}, true, "")
	rPriOnly, err := b.Build(ctx, baseCut(now, pPri), map[string]self.SnapshotCut{"s@pri": &memSnapshotCut{pin: pPri, items: []json.RawMessage{priRec}}}, self.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	rBoth, err := b.Build(ctx, baseCut(now, pPri, pExp), map[string]self.SnapshotCut{
		"s@pri": &memSnapshotCut{pin: pPri, items: []json.RawMessage{priRec}},
		"s@exp": &memSnapshotCut{pin: pExp, items: []json.RawMessage{expRec}},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("lossy export caused unexpected failure: %v", err)
	}
	if rPriOnly.LogicalDigest != rBoth.LogicalDigest {
		t.Fatalf("lossy export altered primary logical digest: pri=%s both=%s covPri=%+v covBoth=%+v", rPriOnly.LogicalDigest, rBoth.LogicalDigest, rPriOnly.Coverage, rBoth.Coverage)
	}
	if len(rBoth.Coverage) != 1 || rBoth.Coverage[0].SourceID != "s" || !rBoth.Coverage[0].Required || rBoth.Coverage[0].Status != self.CoverageComplete {
		t.Fatalf("unexpected collapsed coverage: %+v", rBoth.Coverage)
	}
	rBothRev, err := b.Build(ctx, baseCut(now, pExp, pPri), map[string]self.SnapshotCut{
		"s@exp": &memSnapshotCut{pin: pExp, items: []json.RawMessage{expRec}},
		"s@pri": &memSnapshotCut{pin: pPri, items: []json.RawMessage{priRec}},
	}, self.DefaultLimits())
	if err != nil || rBothRev.LogicalDigest != rPriOnly.LogicalDigest {
		t.Fatalf("reversed placement order altered logical digest: err=%v", err)
	}

	// Higher-precedence optional primary unavailable + lower-precedence export complete -> partial (never promoted to complete).
	pOptPri := makePin("s", "pri", self.RolePrimary, "lsn:5", false)
	rFallback, err := b.Build(ctx, baseCut(now, pOptPri, pExp), map[string]self.SnapshotCut{
		"s@exp": &memSnapshotCut{pin: pExp, items: []json.RawMessage{expRec}},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("optional fallback build failed: %v", err)
	}
	if len(rFallback.Coverage) != 1 || rFallback.Coverage[0].Status != self.CoveragePartial {
		t.Fatalf("expected partial coverage when primary unavailable and export complete, got %+v", rFallback.Coverage)
	}

	// Two equal-precedence primary placements with conflicting bodies -> DiagConflict; AllowConflicts surfaces CoverageConflict.
	pPri2 := makePin("s", "pri2", self.RolePrimary, "lsn:5", true)
	priRec2 := makeRecord(t, "s", "pri2", self.RolePrimary, "k-1", "log-1", 1, 1, "closed", map[string]any{"v": "conflicting"}, false, "")
	if _, err := b.Build(ctx, baseCut(now, pPri, pPri2), map[string]self.SnapshotCut{
		"s@pri":  &memSnapshotCut{pin: pPri, items: []json.RawMessage{priRec}},
		"s@pri2": &memSnapshotCut{pin: pPri2, items: []json.RawMessage{priRec2}},
	}, self.DefaultLimits()); !errors.Is(err, &self.SuiError{Code: self.DiagConflict}) {
		t.Fatalf("expected DiagConflict on conflicting primaries, got %v", err)
	}
	resAllow, err := b.BuildWithOptions(ctx, baseCut(now, pPri, pPri2), map[string]self.SnapshotCut{
		"s@pri":  &memSnapshotCut{pin: pPri, items: []json.RawMessage{priRec}},
		"s@pri2": &memSnapshotCut{pin: pPri2, items: []json.RawMessage{priRec2}},
	}, self.DefaultLimits(), self.BuildOptions{AllowConflicts: true})
	if err != nil || len(resAllow.Conflicts) == 0 || len(resAllow.Generation.Coverage) != 1 || resAllow.Generation.Coverage[0].Status != self.CoverageConflict {
		t.Fatalf("AllowConflicts failed to surface conflict coverage: err=%v cov=%+v", err, resAllow.Generation.Coverage)
	}

	// Same (RecordKey, Version) with identical body but conflicting status -> DiagConflict regardless of order.
	sameOpen := makeRecord(t, "req", "main", self.RolePrimary, "k-9", "", 1, 1, "open", map[string]any{"x": 1}, false, "")
	sameClosed := makeRecord(t, "req", "main", self.RolePrimary, "k-9", "", 1, 1, "closed", map[string]any{"x": 1}, false, "")
	if _, err := b.Build(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin, items: []json.RawMessage{sameOpen, sameClosed}}}, self.DefaultLimits()); !errors.Is(err, &self.SuiError{Code: self.DiagConflict}) {
		t.Fatalf("expected DiagConflict for same version with conflicting status, got %v", err)
	}

	// Conflicting Facets routing on duplicate revisions (same placement, both permutations) -> DiagConflict.
	fID := makeRecord(t, "req", "main", self.RolePrimary, "k-f", "", 1, 1, "closed", map[string]any{"x": 1}, false, "", self.FacetIdentity)
	fRel := makeRecord(t, "req", "main", self.RolePrimary, "k-f", "", 1, 1, "closed", map[string]any{"x": 1}, false, "", self.FacetRelationships)
	fAll := makeRecord(t, "req", "main", self.RolePrimary, "k-f", "", 1, 1, "closed", map[string]any{"x": 1}, false, "")
	for _, tc := range []struct {
		name  string
		items []json.RawMessage
	}{
		{"dup_facets_id_then_rel", []json.RawMessage{fID, fRel}},
		{"dup_facets_rel_then_id", []json.RawMessage{fRel, fID}},
		{"dup_facets_id_then_all", []json.RawMessage{fID, fAll}},
		{"dup_facets_all_then_id", []json.RawMessage{fAll, fID}},
	} {
		if _, err := b.Build(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin, items: tc.items}}, self.DefaultLimits()); !errors.Is(err, &self.SuiError{Code: self.DiagConflict}) {
			t.Fatalf("%s: expected DiagConflict, got %v", tc.name, err)
		}
	}

	// Equal-version placement tie with conflicting Facets (both pin/key permutations, same and distinct RecordKey) -> DiagConflict.
	pfID := makeRecord(t, "s", "pri", self.RolePrimary, "k-a", "log-f", 1, 1, "closed", map[string]any{"x": 1}, false, "", self.FacetIdentity)
	pfRel := makeRecord(t, "s", "pri2", self.RolePrimary, "k-b", "log-f", 1, 1, "closed", map[string]any{"x": 1}, false, "", self.FacetRelationships)
	for _, pins := range [][]self.SourcePin{{pPri, pPri2}, {pPri2, pPri}} {
		if _, err := b.Build(ctx, baseCut(now, pins...), map[string]self.SnapshotCut{
			"s@pri":  &memSnapshotCut{pin: pPri, items: []json.RawMessage{pfID}},
			"s@pri2": &memSnapshotCut{pin: pPri2, items: []json.RawMessage{pfRel}},
		}, self.DefaultLimits()); !errors.Is(err, &self.SuiError{Code: self.DiagConflict}) {
			t.Fatalf("expected DiagConflict on cross-placement facet routing tie, got %v", err)
		}
	}

	// Equivalent reordered Facets sets and empty vs explicit all-7 normalize cleanly with identical LogicalDigest.
	fAB := makeRecord(t, "req", "main", self.RolePrimary, "k-eq", "", 1, 1, "closed", map[string]any{"x": 1}, false, "", self.FacetIdentity, self.FacetRelationships)
	fBA := makeRecord(t, "req", "main", self.RolePrimary, "k-eq", "", 1, 1, "closed", map[string]any{"x": 1}, false, "", self.FacetRelationships, self.FacetIdentity)
	gEq1, err := b.Build(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin, items: []json.RawMessage{fAB, fBA}}}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("reordered equivalent facet set rejected: %v", err)
	}
	gEq2, err := b.Build(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin, items: []json.RawMessage{fBA, fAB}}}, self.DefaultLimits())
	if err != nil || gEq1.LogicalDigest != gEq2.LogicalDigest {
		t.Fatalf("reordered equivalent facet set digest diverged: err=%v", err)
	}
	allKinds := self.AllFacetKinds()
	fExplicitAll := makeRecord(t, "req", "main", self.RolePrimary, "k-f", "", 1, 1, "closed", map[string]any{"x": 1}, false, "", allKinds[:]...)
	gAll1, err := b.Build(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin, items: []json.RawMessage{fAll, fExplicitAll}}}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("empty vs explicit all-7 facet set rejected: %v", err)
	}
	gAll2, err := b.Build(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin, items: []json.RawMessage{fExplicitAll}}}, self.DefaultLimits())
	if err != nil || gAll1.LogicalDigest != gAll2.LogicalDigest {
		t.Fatalf("empty vs explicit all-7 facet set digest diverged: err=%v", err)
	}

	// Foreign record Lineage mismatched against expected SourcePin.Lineage -> DiagConflict.
	cbLin, _ := self.CanonicalJSON(map[string]any{"x": 1})
	badLinRaw, _ := self.CanonicalJSON(self.IngestedRecord{
		SourceID: "req", Placement: "main", Lineage: "lin-foreign", Role: self.RolePrimary,
		RecordKey: "k-lin", Version: 1, Seq: 1, Status: "closed",
		BodyDigest: self.DigestBytes(cbLin), Body: cbLin,
	})
	if _, err := b.Build(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin, items: []json.RawMessage{badLinRaw}}}, self.DefaultLimits()); !errors.Is(err, &self.SuiError{Code: self.DiagConflict}) {
		t.Fatalf("expected DiagConflict for mismatched record lineage, got %v", err)
	}

	// C05: duplicate native RecordKey mapping to different EffectiveLogicalIDs (same placement,
	// both orders, explicit A vs B, alias via omitted LogicalID, across versions, and with a
	// successor referencing k) -> DiagConflict, never dual independent facts or silent overwrite.
	rkA := makeRecord(t, "req", "main", self.RolePrimary, "k-dup", "A", 1, 1, "closed", map[string]any{"v": "x"}, false, "")
	rkB := makeRecord(t, "req", "main", self.RolePrimary, "k-dup", "B", 1, 2, "closed", map[string]any{"v": "y"}, false, "")
	rkOmit := makeRecord(t, "req", "main", self.RolePrimary, "k-dup", "", 1, 1, "closed", map[string]any{"v": "x"}, false, "")
	rkBSameBody := makeRecord(t, "req", "main", self.RolePrimary, "k-dup", "B", 1, 2, "closed", map[string]any{"v": "x"}, false, "")
	rkBv2 := makeRecord(t, "req", "main", self.RolePrimary, "k-dup", "B", 2, 2, "closed", map[string]any{"v": "y"}, false, "")
	rkSucc := makeRecord(t, "req", "main", self.RolePrimary, "k-succ", "k-succ", 1, 3, "closed", map[string]any{"v": "z"}, false, "k-dup")
	for _, tc := range []struct {
		name     string
		items    []json.RawMessage
		wantKind string
	}{
		{"same_ver_A_B", []json.RawMessage{rkA, rkB}, "duplicate_identity"},
		{"same_ver_B_A", []json.RawMessage{rkB, rkA}, "duplicate_identity"},
		{"omit_vs_A", []json.RawMessage{rkOmit, rkA}, "duplicate_identity"},
		{"A_vs_omit", []json.RawMessage{rkA, rkOmit}, "duplicate_identity"},
		{"omit_vs_B_same_body", []json.RawMessage{rkOmit, rkBSameBody}, "duplicate_identity"},
		{"cross_ver_A_v1_B_v2", []json.RawMessage{rkA, rkBv2}, "duplicate_identity"},
		{"cross_ver_B_v2_A_v1", []json.RawMessage{rkBv2, rkA}, "duplicate_identity"},
		{"with_successor_A_B", []json.RawMessage{rkA, rkB, rkSucc}, "duplicate_identity"},
		{"with_successor_B_A", []json.RawMessage{rkB, rkA, rkSucc}, "duplicate_identity"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, err := b.BuildWithOptions(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin, items: tc.items}}, self.DefaultLimits(), self.BuildOptions{})
			if !errors.Is(err, &self.SuiError{Code: self.DiagConflict}) {
				t.Fatalf("expected DiagConflict, got %v (conflicts=%+v)", err, res.Conflicts)
			}
			found := false
			for _, c := range res.Conflicts {
				if c.Kind == tc.wantKind {
					found = true
				}
			}
			if !found {
				t.Fatalf("expected conflict kind %q, got %+v", tc.wantKind, res.Conflicts)
			}
		})
	}
	// With AllowConflicts=true, both A/B input orders yield identical LogicalDigest and flag k-succ's predecessor as ambiguous (neither A nor B survives).
	resAllowAB, err := b.BuildWithOptions(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin, items: []json.RawMessage{rkA, rkB, rkSucc}}}, self.DefaultLimits(), self.BuildOptions{AllowConflicts: true})
	resAllowBA, err2 := b.BuildWithOptions(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin, items: []json.RawMessage{rkB, rkA, rkSucc}}}, self.DefaultLimits(), self.BuildOptions{AllowConflicts: true})
	if err != nil || err2 != nil || resAllowAB.Generation.LogicalDigest != resAllowBA.Generation.LogicalDigest {
		t.Fatalf("AllowConflicts order mismatch: err=%v err2=%v", err, err2)
	}
	hasAmbig := false
	for _, c := range resAllowAB.Conflicts {
		if c.Kind == "ambiguous_predecessor" {
			hasAmbig = true
		}
	}
	if !hasAmbig {
		t.Fatalf("expected ambiguous_predecessor for k-succ, got %+v", resAllowAB.Conflicts)
	}
	kbPayload := resAllowAB.Payloads[self.FacetKnowledge].CanonicalJSON
	for _, forbid := range []string{`"recordKey":"k-dup"`, `"logicalId":"A"`, `"logicalId":"B"`, `"v":"x"`, `"v":"y"`, `"recordKey":"k-succ"`, `"v":"z"`} {
		if bytes.Contains(kbPayload, []byte(forbid)) {
			t.Fatalf("conflicted k-dup/k-succ token %s leaked into facet payload: %s", forbid, kbPayload)
		}
	}
	succEnv := make(map[string]any)
	_ = json.Unmarshal([]byte(`{"body":{"v":"z"}}`), &succEnv)
	succCanonBody, _ := self.CanonicalJSON(map[string]any{"v": "z"})
	if bytes.Contains(resAllowAB.SourceIndexBytes, []byte(self.DigestBytes(succCanonBody))) {
		t.Fatalf("conflicted successor k-succ digest leaked into SourceIndexBytes: %s", resAllowAB.SourceIndexBytes)
	}

	// Same placement duplicate (RecordKey, Version) with differing Lossy/Body must fail closed (not drop lossy copy).
	rkNonLossy := makeRecord(t, "req", "main", self.RolePrimary, "k-l", "k-l", 1, 1, "closed", map[string]any{"v": "full"}, false, "")
	rkLossySame := makeRecord(t, "req", "main", self.RolePrimary, "k-l", "k-l", 1, 1, "closed", map[string]any{"v": "trunc"}, true, "")
	if _, err := b.Build(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin, items: []json.RawMessage{rkNonLossy, rkLossySame}}}, self.DefaultLimits()); !errors.Is(err, &self.SuiError{Code: self.DiagConflict}) {
		t.Fatalf("expected DiagConflict for same-placement lossy duplicate, got %v", err)
	}

	// Equal-precedence placements mapping same RecordKey to different LogicalIDs -> DiagConflict (not DiagIncompleteHistory even with successor).
	p1Rec := makeRecord(t, "s", "pri", self.RolePrimary, "k-1", "A", 1, 1, "closed", map[string]any{"v": "x"}, false, "")
	p2Rec := makeRecord(t, "s", "pri2", self.RolePrimary, "k-1", "B", 1, 1, "closed", map[string]any{"v": "y"}, false, "")
	p1Succ := makeRecord(t, "s", "pri", self.RolePrimary, "k-2", "k-2", 1, 2, "closed", map[string]any{"v": "z"}, false, "k-1")
	for _, pins := range [][]self.SourcePin{{pPri, pPri2}, {pPri2, pPri}} {
		if _, err := b.Build(ctx, baseCut(now, pins...), map[string]self.SnapshotCut{
			"s@pri":  &memSnapshotCut{pin: pPri, items: []json.RawMessage{p1Rec, p1Succ}},
			"s@pri2": &memSnapshotCut{pin: pPri2, items: []json.RawMessage{p2Rec}},
		}, self.DefaultLimits()); !errors.Is(err, &self.SuiError{Code: self.DiagConflict}) {
			t.Fatalf("expected DiagConflict for cross-placement recordKey->logicalID conflict with successor, got %v", err)
		}
	}

	// Legitimate lower-ranked lossy export omitting/changing LogicalID for the same RecordKey is suppressed by primary without conflict.
	expDropLID := makeRecord(t, "s", "exp", self.RoleExport, "k-1", "", 9, 9, "closed", map[string]any{"v": "lossy-no-lid"}, true, "")
	rDropLID, err := b.Build(ctx, baseCut(now, pPri, pExp), map[string]self.SnapshotCut{
		"s@pri": &memSnapshotCut{pin: pPri, items: []json.RawMessage{priRec}},
		"s@exp": &memSnapshotCut{pin: pExp, items: []json.RawMessage{expDropLID}},
	}, self.DefaultLimits())
	if err != nil || rDropLID.LogicalDigest != rPriOnly.LogicalDigest {
		t.Fatalf("lossy export dropping LogicalID broke primary build: err=%v", err)
	}

	// Explicit LogicalID == RecordKey equals omitted LogicalID (no false conflict).
	rkExplicit := makeRecord(t, "req", "main", self.RolePrimary, "k-dup", "k-dup", 1, 1, "closed", map[string]any{"v": "x"}, false, "")
	if _, err := b.Build(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin, items: []json.RawMessage{rkOmit, rkExplicit}}}, self.DefaultLimits()); err != nil {
		t.Fatalf("explicit LogicalID==RecordKey rejected as conflict: %v", err)
	}

	// Cancelled context triggered mid-scan on an optional source returns cancellation error instead of treating as unavailable.
	optScanPin := makePin("opt", "main", self.RoleReplica, "lsn:1", false)
	optItems := []json.RawMessage{
		makeRecord(t, "opt", "main", self.RoleReplica, "o-1", "", 1, 1, "closed", map[string]any{"x": 1}, false, ""),
		makeRecord(t, "opt", "main", self.RoleReplica, "o-2", "", 1, 2, "closed", map[string]any{"x": 2}, false, ""),
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	var optPinCalls int
	optCut := &pinHookCut{
		inner: &memSnapshotCut{pin: optScanPin, items: optItems},
		pinFn: func() self.SourcePin {
			optPinCalls++
			if optPinCalls == 2 { // triggered during page 1 inside scanSnapshotCut; caught on page 2
				cancel()
			}
			return optScanPin
		},
	}
	if _, err := b.BuildWithOptions(cancelCtx, baseCut(now, optScanPin), map[string]self.SnapshotCut{"opt": optCut}, self.DefaultLimits(), self.BuildOptions{PageSize: 1}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// FacetDependencies referencing an unknown source must fail closed.
	if _, err := b.BuildWithOptions(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin}}, self.DefaultLimits(), self.BuildOptions{
		FacetDependencies: map[self.FacetKind][]string{self.FacetKnowledge: {"nonexistent"}},
	}); err == nil {
		t.Fatal("expected error for unknown source in FacetDependencies")
	}

	// C05: missing predecessor, fork, cycle.
	missPred := []json.RawMessage{makeRecord(t, "req", "main", self.RolePrimary, "b-18", "", 1, 1, "closed", map[string]any{"b": 18}, false, "b-17")}
	if _, err := b.Build(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin, items: missPred}}, self.DefaultLimits()); !errors.Is(err, &self.SuiError{Code: self.DiagIncompleteHistory}) {
		t.Fatalf("expected DiagIncompleteHistory for missing predecessor, got %v", err)
	}
	forkItems := []json.RawMessage{
		makeRecord(t, "req", "main", self.RolePrimary, "b-17", "", 1, 1, "closed", map[string]any{"b": 17}, false, ""),
		makeRecord(t, "req", "main", self.RolePrimary, "b-18a", "", 1, 2, "closed", map[string]any{"b": 18}, false, "b-17"),
		makeRecord(t, "req", "main", self.RolePrimary, "b-18b", "", 1, 3, "closed", map[string]any{"b": 18}, false, "b-17"),
	}
	if _, err := b.Build(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin, items: forkItems}}, self.DefaultLimits()); !errors.Is(err, &self.SuiError{Code: self.DiagConflict}) {
		t.Fatalf("expected DiagConflict for correction fork, got %v", err)
	}
	cycleItems := []json.RawMessage{
		makeRecord(t, "req", "main", self.RolePrimary, "a", "", 1, 1, "closed", map[string]any{"x": 1}, false, "b"),
		makeRecord(t, "req", "main", self.RolePrimary, "b", "", 1, 2, "closed", map[string]any{"x": 2}, false, "a"),
	}
	if _, err := b.Build(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin, items: cycleItems}}, self.DefaultLimits()); !errors.Is(err, &self.SuiError{Code: self.DiagConflict}) {
		t.Fatalf("expected DiagConflict for correction cycle, got %v", err)
	}

	// C05: late completion below high-water mark transitions open -> closed once.
	openItems := []json.RawMessage{
		makeRecord(t, "req", "main", self.RolePrimary, "k-2", "", 1, 2, "open", map[string]any{"s": "open"}, false, ""),
		makeRecord(t, "req", "main", self.RolePrimary, "k-10", "", 1, 10, "closed", map[string]any{"s": "done"}, false, ""),
	}
	resOpen, err := b.BuildWithOptions(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin, items: openItems}}, self.DefaultLimits(), self.BuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	curOpen := resOpen.SourceCursors["req@main"]
	if curOpen.HighWaterSeq != 10 || len(curOpen.OpenKeys) != 1 || curOpen.OpenKeys[0] != "k-2" {
		t.Fatalf("unexpected cursor after open build: %+v", curOpen)
	}
	// Late closure of k-2 at seq=2 (<= HWM 10) with version=2, delivered before or after v1.
	closedItems := []json.RawMessage{
		makeRecord(t, "req", "main", self.RolePrimary, "k-2", "", 2, 2, "closed", map[string]any{"s": "closed"}, false, ""),
		makeRecord(t, "req", "main", self.RolePrimary, "k-2", "", 1, 2, "open", map[string]any{"s": "open"}, false, ""),
		makeRecord(t, "req", "main", self.RolePrimary, "k-10", "", 1, 10, "closed", map[string]any{"s": "done"}, false, ""),
	}
	resClosed, err := b.BuildWithOptions(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin, items: closedItems}}, self.DefaultLimits(), self.BuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(resClosed.SourceCursors["req@main"].OpenKeys) != 0 || resClosed.Generation.LogicalDigest == resOpen.Generation.LogicalDigest {
		t.Fatalf("late closure failed to resolve open key: cursor=%+v", resClosed.SourceCursors["req@main"])
	}
	// Re-running with duplicate identical closed record yields same LogicalDigest.
	dupClosed := append(append([]json.RawMessage{}, closedItems...), closedItems[0])
	resDup, err := b.BuildWithOptions(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{"req": &memSnapshotCut{pin: reqPin, items: dupClosed}}, self.DefaultLimits(), self.BuildOptions{})
	if err != nil || resDup.Generation.LogicalDigest != resClosed.Generation.LogicalDigest {
		t.Fatalf("duplicate closed record changed digest or errored: err=%v", err)
	}
}

func TestProjectionGoldenDigests_C03(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	aud := self.Audience{
		Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
		Conversation: "alpha", Purpose: "review", Task: "task-1",
	}
	b, err := self.NewProjectionBuilder(self.DefaultFacetRegistry(), "")
	if err != nil {
		t.Fatal(err)
	}
	pin := makePin("builds", "main", self.RolePrimary, "lsn:1", true)
	rec := makeRecord(t, "builds", "main", self.RolePrimary, "b-1", "", 1, 1, "closed", map[string]any{"b": 2, "a": 1}, false, "", self.FacetKnowledge)
	cut1 := self.Cut{
		Subject:                aud.SubjectID(),
		Partition:              aud.PartitionKey(),
		ApprovedManifestDigest: self.DigestBytes([]byte("manifest-v1")),
		MemoryPin:              "mpin-1",
		PolicyRevision:         "pol-1",
		DisclosureRevision:     "disc-1",
		ConfigRef:              self.ConfigRef{ID: "cfg-a"},
		AsOf:                   now,
		SourcePins:             []self.SourcePin{pin},
		RevocationWatermark:    "ep:0:sha256:00",
	}
	r1, err := b.BuildWithOptions(ctx, cut1, map[string]self.SnapshotCut{
		"builds@main": &memSnapshotCut{pin: pin, items: []json.RawMessage{rec}},
	}, self.DefaultLimits(), self.BuildOptions{Sequence: 1, PublicationOperation: "op-1"})
	if err != nil {
		t.Fatal(err)
	}
	cut2 := cut1
	cut2.DisclosureRevision = "disc-2"
	r2, err := b.BuildWithOptions(ctx, cut2, map[string]self.SnapshotCut{
		"builds@main": &memSnapshotCut{pin: pin, items: []json.RawMessage{rec}},
	}, self.DefaultLimits(), self.BuildOptions{Sequence: 2, ParentID: r1.Generation.GenerationID, PublicationOperation: "op-2"})
	if err != nil {
		t.Fatal(err)
	}
	const (
		wantSourceIndex = `{"coverage":[{"required":true,"sourceId":"builds","status":"complete"}],"cursors":{"builds@main":{"highWaterSeq":"1","openKeys":[]}},"schema":1,"sources":[{"recordDigests":["sha256:43258cff783fe7036d8a43033f830adfc60ec037382473548ac742b888292777"],"sourceId":"builds"}]}`
		wantLogical     = self.Digest("sha256:afa194d8bd2b18fb3f228bee2dfceeced8b6f2f6d460fec6827076de336c7837")
		wantPub1        = self.Digest("sha256:b5ea75c5f6a928a08d0559e4240167fa4642cc5022bd0437acfb514f16a3831e")
		wantPub2        = self.Digest("sha256:d791a7a4de966cbcf389b2b251c5282f039245b8fd8d937918f92a3b49d367f9")
	)
	if string(r1.SourceIndexBytes) != wantSourceIndex {
		t.Fatalf("sourceIndex golden mismatch:\ngot  %s\nwant %s", r1.SourceIndexBytes, wantSourceIndex)
	}
	if r1.Generation.LogicalDigest != wantLogical || r2.Generation.LogicalDigest != wantLogical {
		t.Fatalf("logical golden mismatch: r1=%s r2=%s want=%s", r1.Generation.LogicalDigest, r2.Generation.LogicalDigest, wantLogical)
	}
	if r1.Generation.PublicationDigest != wantPub1 || r2.Generation.PublicationDigest != wantPub2 {
		t.Fatalf("publication golden mismatch: pub1=%s pub2=%s want=(%s, %s)", r1.Generation.PublicationDigest, r2.Generation.PublicationDigest, wantPub1, wantPub2)
	}
}

type pinHookCut struct {
	inner self.SnapshotCut
	pinFn func() self.SourcePin
}

func (p *pinHookCut) Pin() self.SourcePin { return p.pinFn() }
func (p *pinHookCut) Close() error        { return p.inner.Close() }
func (p *pinHookCut) NextPage(ctx context.Context, cursor string, pageSize int) ([]json.RawMessage, string, bool, error) {
	return p.inner.NextPage(ctx, cursor, pageSize)
}

type captureReducer struct {
	inner     self.FacetReducer
	lastSnaps map[string][]json.RawMessage
}

func (c *captureReducer) Kind() self.FacetKind { return c.inner.Kind() }
func (c *captureReducer) Reduce(ctx context.Context, cut self.Cut, snaps map[string][]json.RawMessage, lim self.Limits) (self.FacetPayload, error) {
	cp := make(map[string][]json.RawMessage, len(snaps))
	for k, v := range snaps {
		cp[k] = slices.Clone(v)
	}
	c.lastSnaps = cp
	return c.inner.Reduce(ctx, cut, snaps, lim)
}

func makeCapturerRegistry(t *testing.T) (*self.FacetRegistry, map[self.FacetKind]*captureReducer) {
	t.Helper()
	captured := make(map[self.FacetKind]*captureReducer, self.FacetCount)
	var list []self.FacetReducer
	for _, k := range self.AllFacetKinds() {
		cr := &captureReducer{inner: self.DefaultFacetReducer(k)}
		captured[k] = cr
		list = append(list, cr)
	}
	reg, err := self.NewFacetRegistry(list...)
	if err != nil {
		t.Fatalf("NewFacetRegistry: %v", err)
	}
	return reg, captured
}

func assertSentinelsWithheld(
	t *testing.T,
	res self.BuildResult,
	captured map[self.FacetKind]*captureReducer,
	forbiddenSentinels []string,
	forbiddenBodies []any,
	requiredSentinels []string,
	requiredBodies []any,
) {
	t.Helper()
	var buf bytes.Buffer
	for _, k := range self.AllFacetKinds() {
		cr := captured[k]
		for _, raws := range cr.lastSnaps {
			for _, raw := range raws {
				buf.Write(raw)
				buf.WriteByte('\n')
			}
		}
		buf.Write(res.Payloads[k].CanonicalJSON)
		buf.WriteByte('\n')
	}
	combinedFacetSpace := buf.Bytes()
	for _, tok := range forbiddenSentinels {
		if bytes.Contains(combinedFacetSpace, []byte(tok)) {
			t.Fatalf("forbidden invalid-chain token %q leaked into reducer input/payload:\n%s", tok, combinedFacetSpace)
		}
		if bytes.Contains(res.SourceIndexBytes, []byte(tok)) {
			t.Fatalf("forbidden invalid-chain token %q leaked into SourceIndexBytes:\n%s", tok, res.SourceIndexBytes)
		}
		for pk, cur := range res.SourceCursors {
			for _, okKey := range cur.OpenKeys {
				if okKey == tok {
					t.Fatalf("forbidden invalid-chain open key %q leaked into SourceCursors[%s]: %+v", tok, pk, cur)
				}
			}
		}
	}
	for _, body := range forbiddenBodies {
		cb, err := self.CanonicalJSON(body)
		if err != nil {
			t.Fatal(err)
		}
		dig := string(self.DigestBytes(cb))
		if bytes.Contains(res.SourceIndexBytes, []byte(dig)) {
			t.Fatalf("forbidden body digest %s (%s) leaked into SourceIndexBytes", dig, cb)
		}
		if bytes.Contains(combinedFacetSpace, []byte(dig)) {
			t.Fatalf("forbidden body digest %s (%s) leaked into reducer inputs/payloads", dig, cb)
		}
	}
	kbPl := res.Payloads[self.FacetKnowledge].CanonicalJSON
	for _, tok := range requiredSentinels {
		if !bytes.Contains(kbPl, []byte(tok)) {
			t.Fatalf("expected surviving valid token %q missing from FacetKnowledge payload:\n%s", tok, kbPl)
		}
	}
	for _, body := range requiredBodies {
		cb, err := self.CanonicalJSON(body)
		if err != nil {
			t.Fatal(err)
		}
		dig := string(self.DigestBytes(cb))
		if !bytes.Contains(res.SourceIndexBytes, []byte(dig)) {
			t.Fatalf("expected valid body digest %s (%s) missing from SourceIndexBytes:\n%s", dig, cb, res.SourceIndexBytes)
		}
		if !bytes.Contains(kbPl, []byte(dig)) {
			t.Fatalf("expected valid body digest %s (%s) missing from FacetKnowledge payload", dig, cb)
		}
	}
}

func TestProjectionInvalidChainWithholdingAndTransitiveClosure_C05(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 2, 10, 12, 0, 0, 0, time.UTC)
	reqPin := makePin("req", "main", self.RolePrimary, "lsn:10", true)

	validBody1 := map[string]any{"sentinel": "VALID_SURVIVOR_1", "dependsOn": []string{"external-method-ref"}}
	validBody2 := map[string]any{"sentinel": "VALID_SURVIVOR_2"}
	validRec1 := makeRecord(t, "req", "main", self.RolePrimary, "k-valid-1", "L-valid-1", 1, 1, "closed", validBody1, false, "", self.FacetKnowledge)
	validRec2 := makeRecord(t, "req", "main", self.RolePrimary, "k-valid-2", "L-valid-2", 1, 2, "closed", validBody2, false, "", self.FacetKnowledge)

	cases := []struct {
		name           string
		items          []json.RawMessage
		wantDefaultErr self.DiagnosticCode
		wantConflict   string
		forbidTokens   []string
		forbidBodies   []any
		keepTokens     []string
		keepBodies     []any
	}{
		{
			name: "missing_predecessor_and_multihop_dependents",
			items: []json.RawMessage{
				validRec1,
				makeRecord(t, "req", "main", self.RolePrimary, "k-miss-succ", "L-miss-succ", 1, 3, "closed", map[string]any{"sentinel": "MISS_SUCC_LEAK"}, false, "nonexistent-pred", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "k-miss-sup2", "L-miss-sup2", 1, 4, "closed", map[string]any{"sentinel": "MISS_SUP2_LEAK"}, false, "k-miss-succ", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "k-miss-dep", "L-miss-dep", 1, 5, "closed", map[string]any{"sentinel": "MISS_DEP_LEAK", "dependsOn": []map[string]any{{"id": "k-miss-succ", "revision": "1"}}}, false, "", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "k-miss-der", "L-miss-der", 1, 6, "closed", map[string]any{"sentinel": "MISS_DER_LEAK", "derivedFrom": []string{"L-miss-dep"}}, false, "", self.FacetKnowledge),
				validRec2,
			},
			wantDefaultErr: self.DiagIncompleteHistory,
			wantConflict:   "missing_predecessor",
			forbidTokens:   []string{"MISS_SUCC_LEAK", "MISS_SUP2_LEAK", "MISS_DEP_LEAK", "MISS_DER_LEAK", "k-miss-succ", "k-miss-sup2", "k-miss-dep", "k-miss-der"},
			forbidBodies: []any{
				map[string]any{"sentinel": "MISS_SUCC_LEAK"},
				map[string]any{"sentinel": "MISS_SUP2_LEAK"},
				map[string]any{"sentinel": "MISS_DEP_LEAK", "dependsOn": []map[string]any{{"id": "k-miss-succ", "revision": "1"}}},
				map[string]any{"sentinel": "MISS_DER_LEAK", "derivedFrom": []string{"L-miss-dep"}},
			},
			keepTokens: []string{"VALID_SURVIVOR_1", "VALID_SURVIVOR_2"},
			keepBodies: []any{validBody1, validBody2},
		},
		{
			name: "ambiguous_predecessor_duplicate_identity_and_body_mismatch_plus_dependents",
			items: []json.RawMessage{
				validRec1,
				makeRecord(t, "req", "main", self.RolePrimary, "k-dup", "A-amb", 1, 3, "closed", map[string]any{"sentinel": "DUP_A_LEAK"}, false, "", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "k-dup", "B-amb", 1, 4, "closed", map[string]any{"sentinel": "DUP_B_LEAK"}, false, "", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "k-bdup", "L-bdup", 1, 5, "closed", map[string]any{"sentinel": "BDUP_1_LEAK"}, false, "", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "k-bdup", "L-bdup", 1, 6, "closed", map[string]any{"sentinel": "BDUP_2_LEAK"}, false, "", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "k-amb-open-succ", "L-amb-open", 1, 7, "open", map[string]any{"sentinel": "AMB_OPEN_SUCC_LEAK"}, false, "k-dup", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "k-amb-bsucc", "L-amb-bsucc", 1, 8, "closed", map[string]any{"sentinel": "AMB_BSUCC_LEAK"}, false, "k-bdup", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "k-amb-d1", "L-amb-d1", 1, 9, "closed", map[string]any{"sentinel": "AMB_D1_LEAK", "dependsOn": []string{"k-amb-open-succ"}}, false, "", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "k-amb-d2", "L-amb-d2", 1, 10, "closed", map[string]any{"sentinel": "AMB_D2_LEAK", "metadata": map[string]string{"derivedFrom": "B-amb,k-amb-d1"}}, false, "", self.FacetKnowledge),
				validRec2,
			},
			wantDefaultErr: self.DiagConflict,
			wantConflict:   "ambiguous_predecessor",
			forbidTokens:   []string{"DUP_A_LEAK", "DUP_B_LEAK", "BDUP_1_LEAK", "BDUP_2_LEAK", "AMB_OPEN_SUCC_LEAK", "AMB_BSUCC_LEAK", "AMB_D1_LEAK", "AMB_D2_LEAK", "k-amb-open-succ", "k-amb-bsucc", "k-amb-d1", "k-amb-d2"},
			forbidBodies: []any{
				map[string]any{"sentinel": "DUP_A_LEAK"},
				map[string]any{"sentinel": "AMB_OPEN_SUCC_LEAK"},
				map[string]any{"sentinel": "AMB_BSUCC_LEAK"},
				map[string]any{"sentinel": "AMB_D1_LEAK", "dependsOn": []string{"k-amb-open-succ"}},
			},
			keepTokens: []string{"VALID_SURVIVOR_1", "VALID_SURVIVOR_2"},
			keepBodies: []any{validBody1, validBody2},
		},
		{
			name: "fork_children_and_descendants_withheld_while_base_and_unrelated_survive",
			items: []json.RawMessage{
				validRec1,
				makeRecord(t, "req", "main", self.RolePrimary, "b-base", "L-base", 1, 3, "closed", map[string]any{"sentinel": "FORK_BASE_VALID"}, false, "", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "b-on-base", "L-on-base", 1, 4, "closed", map[string]any{"sentinel": "DEPENDS_ON_VALID_BASE", "dependsOn": []string{"b-base"}}, false, "", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "b-fork-a", "L-fork-a", 1, 5, "closed", map[string]any{"sentinel": "FORK_A_LEAK"}, false, "b-base", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "b-fork-b", "L-fork-b", 1, 6, "closed", map[string]any{"sentinel": "FORK_B_LEAK"}, false, "b-base", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "b-fork-child", "L-fork-child", 1, 7, "closed", map[string]any{"sentinel": "FORK_CHILD_LEAK"}, false, "b-fork-a", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "b-fork-dep", "L-fork-dep", 1, 8, "closed", map[string]any{"sentinel": "FORK_DEP_LEAK", "derivedFrom": "L-fork-child"}, false, "", self.FacetKnowledge),
			},
			wantDefaultErr: self.DiagConflict,
			wantConflict:   "correction_fork",
			forbidTokens:   []string{"FORK_A_LEAK", "FORK_B_LEAK", "FORK_CHILD_LEAK", "FORK_DEP_LEAK", "b-fork-a", "b-fork-b", "b-fork-child", "b-fork-dep"},
			forbidBodies: []any{
				map[string]any{"sentinel": "FORK_A_LEAK"},
				map[string]any{"sentinel": "FORK_B_LEAK"},
				map[string]any{"sentinel": "FORK_CHILD_LEAK"},
				map[string]any{"sentinel": "FORK_DEP_LEAK", "derivedFrom": "L-fork-child"},
			},
			keepTokens: []string{"VALID_SURVIVOR_1", "FORK_BASE_VALID", "DEPENDS_ON_VALID_BASE"},
			keepBodies: []any{validBody1, map[string]any{"sentinel": "FORK_BASE_VALID"}},
		},
		{
			name: "supersedes_cycle_members_tail_and_derived_dependents",
			items: []json.RawMessage{
				validRec1,
				makeRecord(t, "req", "main", self.RolePrimary, "c-1", "L-c1", 1, 3, "closed", map[string]any{"sentinel": "CYC_1_LEAK"}, false, "c-2", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "c-2", "L-c2", 1, 4, "closed", map[string]any{"sentinel": "CYC_2_LEAK"}, false, "c-1", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "c-tail", "L-ctail", 1, 5, "closed", map[string]any{"sentinel": "CYC_TAIL_LEAK"}, false, "c-1", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "c-dep", "L-cdep", 1, 6, "closed", map[string]any{"sentinel": "CYC_DEP_LEAK", "dependsOn": []string{"L-ctail"}}, false, "", self.FacetKnowledge),
				validRec2,
			},
			wantDefaultErr: self.DiagConflict,
			wantConflict:   "correction_cycle",
			forbidTokens:   []string{"CYC_1_LEAK", "CYC_2_LEAK", "CYC_TAIL_LEAK", "CYC_DEP_LEAK", "c-1", "c-2", "c-tail", "c-dep"},
			forbidBodies: []any{
				map[string]any{"sentinel": "CYC_1_LEAK"},
				map[string]any{"sentinel": "CYC_2_LEAK"},
				map[string]any{"sentinel": "CYC_TAIL_LEAK"},
				map[string]any{"sentinel": "CYC_DEP_LEAK", "dependsOn": []string{"L-ctail"}},
			},
			keepTokens: []string{"VALID_SURVIVOR_1", "VALID_SURVIVOR_2"},
			keepBodies: []any{validBody1, validBody2},
		},
		{
			name: "dependency_cycle_dependsOn_derivedFrom",
			items: []json.RawMessage{
				validRec1,
				makeRecord(t, "req", "main", self.RolePrimary, "dep-cyc-1", "L-depcyc-1", 1, 3, "closed", map[string]any{"sentinel": "DCYC_1_LEAK", "dependsOn": []string{"dep-cyc-2"}}, false, "", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "dep-cyc-2", "L-depcyc-2", 1, 4, "closed", map[string]any{"sentinel": "DCYC_2_LEAK", "derivedFrom": []string{"dep-cyc-1"}}, false, "", self.FacetKnowledge),
				makeRecord(t, "req", "main", self.RolePrimary, "dep-cyc-3", "L-depcyc-3", 1, 5, "closed", map[string]any{"sentinel": "DCYC_3_LEAK", "dependsOn": []string{"L-depcyc-1"}}, false, "", self.FacetKnowledge),
				validRec2,
			},
			wantDefaultErr: self.DiagConflict,
			wantConflict:   "dependency_cycle",
			forbidTokens:   []string{"DCYC_1_LEAK", "DCYC_2_LEAK", "DCYC_3_LEAK", "dep-cyc-1", "dep-cyc-2", "dep-cyc-3"},
			forbidBodies: []any{
				map[string]any{"sentinel": "DCYC_1_LEAK", "dependsOn": []string{"dep-cyc-2"}},
				map[string]any{"sentinel": "DCYC_2_LEAK", "derivedFrom": []string{"dep-cyc-1"}},
				map[string]any{"sentinel": "DCYC_3_LEAK", "dependsOn": []string{"L-depcyc-1"}},
			},
			keepTokens: []string{"VALID_SURVIVOR_1", "VALID_SURVIVOR_2"},
			keepBodies: []any{validBody1, validBody2},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			regDef, _ := makeCapturerRegistry(t)
			bDef, err := self.NewProjectionBuilder(regDef, "")
			if err != nil {
				t.Fatal(err)
			}
			// Default fail-closed mode must fail and return no Generation/SourceIndex/Payloads.
			resDef, err := bDef.BuildWithOptions(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{
				"req": &memSnapshotCut{pin: reqPin, items: tc.items},
			}, self.DefaultLimits(), self.BuildOptions{})
			if !errors.Is(err, &self.SuiError{Code: tc.wantDefaultErr}) {
				t.Fatalf("default mode expected Diag=%s, got %v (conflicts=%+v)", tc.wantDefaultErr, err, resDef.Conflicts)
			}
			if resDef.SourceIndexBytes != nil || resDef.Payloads != nil {
				t.Fatal("failed default build returned non-empty SourceIndexBytes or Payloads")
			}

			// Diagnostic AllowConflicts=true mode withholds invalid members + transitive dependents
			// from SourceIndex, reducer inputs, and Payloads, while preserving unrelated valid records.
			regAllow, captured := makeCapturerRegistry(t)
			bAllow, err := self.NewProjectionBuilder(regAllow, "")
			if err != nil {
				t.Fatal(err)
			}
			resAllow, err := bAllow.BuildWithOptions(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{
				"req": &memSnapshotCut{pin: reqPin, items: tc.items},
			}, self.DefaultLimits(), self.BuildOptions{AllowConflicts: true, PageSize: 1})
			if err != nil {
				t.Fatalf("AllowConflicts build failed: %v", err)
			}
			foundConflict := false
			for _, c := range resAllow.Conflicts {
				if c.Kind == tc.wantConflict {
					foundConflict = true
					break
				}
			}
			if !foundConflict {
				t.Fatalf("expected conflict kind %q, got %+v", tc.wantConflict, resAllow.Conflicts)
			}
			assertSentinelsWithheld(t, resAllow, captured, tc.forbidTokens, tc.forbidBodies, tc.keepTokens, tc.keepBodies)

			// Reversed input order produces identical LogicalDigest & SourceIndexRef (order independence).
			rev := slices.Clone(tc.items)
			slices.Reverse(rev)
			regRev, _ := makeCapturerRegistry(t)
			bRev, _ := self.NewProjectionBuilder(regRev, "")
			resRev, err := bRev.BuildWithOptions(ctx, baseCut(now, reqPin), map[string]self.SnapshotCut{
				"req": &memSnapshotCut{pin: reqPin, items: rev},
			}, self.DefaultLimits(), self.BuildOptions{AllowConflicts: true, PageSize: 2})
			if err != nil || resRev.Generation.LogicalDigest != resAllow.Generation.LogicalDigest || resRev.Generation.SourceIndexRef != resAllow.Generation.SourceIndexRef {
				t.Fatalf("reversed input order diverged under AllowConflicts: err=%v rev=%s vs fwd=%s", err, resRev.Generation.LogicalDigest, resAllow.Generation.LogicalDigest)
			}
		})
	}

	// Cross-source invalid dependency within the snapshot + incremental vs full rebuild parity.
	t.Run("cross_source_transitive_withholding_and_reuse_oracle", func(t *testing.T) {
		pinA := makePin("src-a", "main", self.RolePrimary, "lsn:a1", true)
		pinB := makePin("src-b", "main", self.RolePrimary, "lsn:b1", true)

		bodyAOK := map[string]any{"sentinel": "SRC_A_VALID"}
		bodyBOK := map[string]any{"sentinel": "SRC_B_VALID"}
		itemsCleanA := []json.RawMessage{makeRecord(t, "src-a", "main", self.RolePrimary, "a-ok", "L-a-ok", 1, 1, "closed", bodyAOK, false, "", self.FacetKnowledge)}
		itemsCleanB := []json.RawMessage{makeRecord(t, "src-b", "main", self.RolePrimary, "b-ok", "L-b-ok", 1, 1, "closed", bodyBOK, false, "", self.FacetKnowledge)}

		itemsBadA := []json.RawMessage{
			makeRecord(t, "src-a", "main", self.RolePrimary, "a-ok", "L-a-ok", 1, 1, "closed", bodyAOK, false, "", self.FacetKnowledge),
			makeRecord(t, "src-a", "main", self.RolePrimary, "a-dup", "LA1", 1, 2, "closed", map[string]any{"sentinel": "A_DUP1_LEAK"}, false, "", self.FacetKnowledge),
			makeRecord(t, "src-a", "main", self.RolePrimary, "a-dup", "LA2", 1, 3, "closed", map[string]any{"sentinel": "A_DUP2_LEAK"}, false, "", self.FacetKnowledge),
			makeRecord(t, "src-a", "main", self.RolePrimary, "a-succ", "LA-succ", 1, 4, "closed", map[string]any{"sentinel": "A_SUCC_LEAK"}, false, "a-dup", self.FacetKnowledge),
		}
		itemsBadB := []json.RawMessage{
			makeRecord(t, "src-b", "main", self.RolePrimary, "b-ok", "L-b-ok", 1, 1, "closed", bodyBOK, false, "", self.FacetKnowledge),
			makeRecord(t, "src-b", "main", self.RolePrimary, "b-dep1", "LB-dep1", 1, 2, "closed", map[string]any{"sentinel": "CROSS_B_DEP1_LEAK", "dependsOn": []string{"a-succ"}}, false, "", self.FacetKnowledge),
			makeRecord(t, "src-b", "main", self.RolePrimary, "b-hop2", "LB-hop2", 1, 3, "closed", map[string]any{"sentinel": "CROSS_B_HOP2_LEAK", "derivedFrom": []map[string]any{{"id": "b-dep1"}}}, false, "", self.FacetKnowledge),
			makeRecord(t, "src-b", "main", self.RolePrimary, "b-sup3", "LB-sup3", 1, 4, "closed", map[string]any{"sentinel": "CROSS_B_SUP3_LEAK"}, false, "b-hop2", self.FacetKnowledge),
		}

		reg1, _ := makeCapturerRegistry(t)
		b1, _ := self.NewProjectionBuilder(reg1, "")
		cleanRes, err := b1.BuildWithOptions(ctx, baseCut(now, pinA, pinB), map[string]self.SnapshotCut{
			"src-a@main": &memSnapshotCut{pin: pinA, items: itemsCleanA},
			"src-b@main": &memSnapshotCut{pin: pinB, items: itemsCleanB},
		}, self.DefaultLimits(), self.BuildOptions{Sequence: 1, AllowConflicts: true})
		if err != nil {
			t.Fatalf("clean baseline build: %v", err)
		}

		// Passing clean PreviousPayloads into conflicted build MUST NOT reuse old clean facets,
		// MUST fail closed under default mode, and under AllowConflicts=true MUST exclude cross-source sentinels.
		if _, err := b1.BuildWithOptions(ctx, baseCut(now, pinA, pinB), map[string]self.SnapshotCut{
			"src-a@main": &memSnapshotCut{pin: pinA, items: itemsBadA},
			"src-b@main": &memSnapshotCut{pin: pinB, items: itemsBadB},
		}, self.DefaultLimits(), self.BuildOptions{
			Sequence: 2, Previous: &cleanRes.Generation, PreviousPayloads: cleanRes.Payloads,
		}); !errors.Is(err, &self.SuiError{Code: self.DiagConflict}) {
			t.Fatalf("expected DiagConflict on default build with cross-source invalid chain, got %v", err)
		}

		regAllow, capturedAllow := makeCapturerRegistry(t)
		bAllow, _ := self.NewProjectionBuilder(regAllow, "")
		incAllow, err := bAllow.BuildWithOptions(ctx, baseCut(now, pinA, pinB), map[string]self.SnapshotCut{
			"src-a@main": &memSnapshotCut{pin: pinA, items: itemsBadA},
			"src-b@main": &memSnapshotCut{pin: pinB, items: itemsBadB},
		}, self.DefaultLimits(), self.BuildOptions{
			Sequence: 2, Previous: &cleanRes.Generation, PreviousPayloads: cleanRes.Payloads, AllowConflicts: true, PageSize: 1,
		})
		if err != nil {
			t.Fatalf("AllowConflicts incremental cross-source build failed: %v", err)
		}
		if len(incAllow.ReusedFacets) != 0 {
			t.Fatalf("expected zero reused facets when new conflict alters coverage/conflicts, got %v", incAllow.ReusedFacets)
		}
		assertSentinelsWithheld(t, incAllow, capturedAllow,
			[]string{"A_DUP1_LEAK", "A_DUP2_LEAK", "A_SUCC_LEAK", "CROSS_B_DEP1_LEAK", "CROSS_B_HOP2_LEAK", "CROSS_B_SUP3_LEAK", "b-dep1", "b-hop2", "b-sup3", "a-succ"},
			[]any{
				map[string]any{"sentinel": "A_SUCC_LEAK"},
				map[string]any{"sentinel": "CROSS_B_DEP1_LEAK", "dependsOn": []string{"a-succ"}},
				map[string]any{"sentinel": "CROSS_B_HOP2_LEAK", "derivedFrom": []map[string]any{{"id": "b-dep1"}}},
				map[string]any{"sentinel": "CROSS_B_SUP3_LEAK"},
			},
			[]string{"SRC_A_VALID", "SRC_B_VALID"},
			[]any{bodyAOK, bodyBOK},
		)

		// Both src-a and src-b report CoverageConflict.
		covBySrc := map[string]self.CoverageStatus{}
		for _, c := range incAllow.Generation.Coverage {
			covBySrc[c.SourceID] = c.Status
		}
		if covBySrc["src-a"] != self.CoverageConflict || covBySrc["src-b"] != self.CoverageConflict {
			t.Fatalf("expected CoverageConflict for both src-a and src-b, got %+v", incAllow.Generation.Coverage)
		}

		// Incremental reuse on repeated AllowConflicts build matches full rebuild oracle via CompareGenerations.
		regFull, _ := makeCapturerRegistry(t)
		bFull, _ := self.NewProjectionBuilder(regFull, "")
		fullAllow, err := bFull.BuildWithOptions(ctx, baseCut(now, pinA, pinB), map[string]self.SnapshotCut{
			"src-a@main": &memSnapshotCut{pin: pinA, items: itemsBadA},
			"src-b@main": &memSnapshotCut{pin: pinB, items: itemsBadB},
		}, self.DefaultLimits(), self.BuildOptions{AllowConflicts: true})
		if err != nil {
			t.Fatalf("fullAllow build failed: %v", err)
		}
		if err := self.CompareGenerations(fullAllow.Generation, incAllow.Generation); err != nil {
			t.Fatalf("full vs conflicted build oracle mismatch: %v", err)
		}
		resReuse, err := bFull.BuildWithOptions(ctx, baseCut(now, pinA, pinB), map[string]self.SnapshotCut{
			"src-a@main": &memSnapshotCut{pin: pinA, items: itemsBadA},
			"src-b@main": &memSnapshotCut{pin: pinB, items: itemsBadB},
		}, self.DefaultLimits(), self.BuildOptions{
			Sequence: 3, Previous: &incAllow.Generation, PreviousPayloads: incAllow.Payloads, AllowConflicts: true,
		})
		if err != nil {
			t.Fatalf("reuse build failed: %v", err)
		}
		if len(resReuse.ReusedFacets) != self.FacetCount {
			t.Fatalf("expected all %d facets reused on identical cut, got %v", self.FacetCount, resReuse.ReusedFacets)
		}
		if err := self.CompareGenerations(fullAllow.Generation, resReuse.Generation); err != nil {
			t.Fatalf("full vs reused AllowConflicts build oracle mismatch: %v", err)
		}
	})

	// Multi-hop cross-source cycle traversing intra-source hops (dependsOn + Supersedes)
	// plus downstream dependents must fail closed by default and be withheld under AllowConflicts.
	t.Run("cross_source_multihop_with_intrasource_edges_cycle", func(t *testing.T) {
		pinA := makePin("src-cyc-a", "main", self.RolePrimary, "lsn:a1", true)
		pinB := makePin("src-cyc-b", "main", self.RolePrimary, "lsn:b1", true)

		bodyAValid := map[string]any{"sentinel": "CYC_SRC_A_SURVIVOR"}
		bodyBValid := map[string]any{"sentinel": "CYC_SRC_B_SURVIVOR"}
		itemsA := []json.RawMessage{
			makeRecord(t, "src-cyc-a", "main", self.RolePrimary, "ca-ok", "LA-ok", 1, 1, "closed", bodyAValid, false, "", self.FacetKnowledge),
			makeRecord(t, "src-cyc-a", "main", self.RolePrimary, "ca-1", "LA-1", 1, 2, "closed", map[string]any{"sentinel": "MCYC_A1_LEAK", "dependsOn": []string{"cb-1"}}, false, "", self.FacetKnowledge),
			makeRecord(t, "src-cyc-a", "main", self.RolePrimary, "ca-tail", "LA-tail", 1, 3, "open", map[string]any{"sentinel": "MCYC_ATAIL_LEAK", "derivedFrom": []string{"cb-tail"}}, false, "", self.FacetKnowledge),
		}
		itemsB := []json.RawMessage{
			makeRecord(t, "src-cyc-b", "main", self.RolePrimary, "cb-ok", "LB-ok", 1, 1, "closed", bodyBValid, false, "", self.FacetKnowledge),
			makeRecord(t, "src-cyc-b", "main", self.RolePrimary, "cb-2", "LB-2", 1, 2, "closed", map[string]any{"sentinel": "MCYC_B2_LEAK", "dependsOn": []string{"ca-1"}}, false, "", self.FacetKnowledge),
			makeRecord(t, "src-cyc-b", "main", self.RolePrimary, "cb-1", "LB-1", 1, 3, "closed", map[string]any{"sentinel": "MCYC_B1_LEAK"}, false, "cb-2", self.FacetKnowledge),
			makeRecord(t, "src-cyc-b", "main", self.RolePrimary, "cb-tail", "LB-tail", 1, 4, "closed", map[string]any{"sentinel": "MCYC_BTAIL_LEAK"}, false, "cb-1", self.FacetKnowledge),
		}

		regDef, _ := makeCapturerRegistry(t)
		bDef, _ := self.NewProjectionBuilder(regDef, "")
		if _, err := bDef.BuildWithOptions(ctx, baseCut(now, pinA, pinB), map[string]self.SnapshotCut{
			"src-cyc-a@main": &memSnapshotCut{pin: pinA, items: itemsA},
			"src-cyc-b@main": &memSnapshotCut{pin: pinB, items: itemsB},
		}, self.DefaultLimits(), self.BuildOptions{}); !errors.Is(err, &self.SuiError{Code: self.DiagConflict}) {
			t.Fatalf("expected DiagConflict for cross-source multi-hop cycle, got %v", err)
		}

		regAllow, capturedAllow := makeCapturerRegistry(t)
		bAllow, _ := self.NewProjectionBuilder(regAllow, "")
		resAllow, err := bAllow.BuildWithOptions(ctx, baseCut(now, pinA, pinB), map[string]self.SnapshotCut{
			"src-cyc-a@main": &memSnapshotCut{pin: pinA, items: itemsA},
			"src-cyc-b@main": &memSnapshotCut{pin: pinB, items: itemsB},
		}, self.DefaultLimits(), self.BuildOptions{AllowConflicts: true, PageSize: 1})
		if err != nil {
			t.Fatalf("AllowConflicts cross-source multi-hop cycle build failed: %v", err)
		}
		assertSentinelsWithheld(t, resAllow, capturedAllow,
			[]string{"MCYC_A1_LEAK", "MCYC_ATAIL_LEAK", "MCYC_B2_LEAK", "MCYC_B1_LEAK", "MCYC_BTAIL_LEAK", "ca-1", "ca-tail", "cb-1", "cb-2", "cb-tail"},
			[]any{
				map[string]any{"sentinel": "MCYC_A1_LEAK", "dependsOn": []string{"cb-1"}},
				map[string]any{"sentinel": "MCYC_ATAIL_LEAK", "derivedFrom": []string{"cb-tail"}},
				map[string]any{"sentinel": "MCYC_B2_LEAK", "dependsOn": []string{"ca-1"}},
				map[string]any{"sentinel": "MCYC_B1_LEAK"},
				map[string]any{"sentinel": "MCYC_BTAIL_LEAK"},
			},
			[]string{"CYC_SRC_A_SURVIVOR", "CYC_SRC_B_SURVIVOR"},
			[]any{bodyAValid, bodyBValid},
		)
	})

	// Recognized body.supersedes edge with empty envelope Supersedes: missing predecessor,
	// body-only fork, mixed envelope+body fork, mixed cycle, multi-hop descendants, and
	// deduped envelope+body identical edge (no false self-fork).
	t.Run("recognized_body_supersedes_missing_fork_cycle_and_dedup", func(t *testing.T) {
		pin := makePin("req", "main", self.RolePrimary, "lsn:20", true)
		validBaseBody := map[string]any{"sentinel": "BODY_VALID_BASE"}
		validDedupBody := map[string]any{"sentinel": "BODY_DEDUP_SURVIVOR", "supersedes": "v-base"}

		bodyCases := []struct {
			name           string
			items          []json.RawMessage
			wantDefaultErr self.DiagnosticCode
			wantConflict   string
			forbidTokens   []string
			forbidBodies   []any
			keepTokens     []string
			keepBodies     []any
		}{
			{
				name: "body_supersedes_missing_and_multihop_descendants",
				items: []json.RawMessage{
					validRec1,
					makeRecord(t, "req", "main", self.RolePrimary, "bm-0", "L-bm-0", 1, 3, "closed", map[string]any{"sentinel": "BODY_MISS_LEAK", "supersedes": "absent"}, false, "", self.FacetKnowledge),
					makeRecord(t, "req", "main", self.RolePrimary, "bm-1", "L-bm-1", 1, 4, "closed", map[string]any{"sentinel": "BODY_MISS_DER_LEAK", "derivedFrom": []string{"bm-0"}}, false, "", self.FacetKnowledge),
					makeRecord(t, "req", "main", self.RolePrimary, "bm-2", "L-bm-2", 1, 5, "closed", map[string]any{"sentinel": "BODY_MISS_DEP_LEAK", "dependsOn": []string{"L-bm-1"}}, false, "", self.FacetKnowledge),
					makeRecord(t, "req", "main", self.RolePrimary, "bm-3", "L-bm-3", 1, 6, "closed", map[string]any{"sentinel": "BODY_MISS_SUP_LEAK"}, false, "bm-2", self.FacetKnowledge),
					validRec2,
				},
				wantDefaultErr: self.DiagIncompleteHistory,
				wantConflict:   "missing_predecessor",
				forbidTokens:   []string{"BODY_MISS_LEAK", "BODY_MISS_DER_LEAK", "BODY_MISS_DEP_LEAK", "BODY_MISS_SUP_LEAK", "bm-0", "bm-1", "bm-2", "bm-3"},
				forbidBodies: []any{
					map[string]any{"sentinel": "BODY_MISS_LEAK", "supersedes": "absent"},
					map[string]any{"sentinel": "BODY_MISS_DER_LEAK", "derivedFrom": []string{"bm-0"}},
					map[string]any{"sentinel": "BODY_MISS_DEP_LEAK", "dependsOn": []string{"L-bm-1"}},
					map[string]any{"sentinel": "BODY_MISS_SUP_LEAK"},
				},
				keepTokens: []string{"VALID_SURVIVOR_1", "VALID_SURVIVOR_2"},
				keepBodies: []any{validBody1, validBody2},
			},
			{
				name: "body_only_fork_on_valid_parent_with_multihop_descendants",
				items: []json.RawMessage{
					validRec1,
					makeRecord(t, "req", "main", self.RolePrimary, "v-base", "L-vbase", 1, 3, "closed", validBaseBody, false, "", self.FacetKnowledge),
					makeRecord(t, "req", "main", self.RolePrimary, "bf-1", "L-bf1", 1, 4, "closed", map[string]any{"sentinel": "BODY_FORK1_LEAK", "supersedes": "v-base"}, false, "", self.FacetKnowledge),
					makeRecord(t, "req", "main", self.RolePrimary, "bf-2", "L-bf2", 1, 5, "closed", map[string]any{"sentinel": "BODY_FORK2_LEAK", "supersedes": "v-base"}, false, "", self.FacetKnowledge),
					makeRecord(t, "req", "main", self.RolePrimary, "bf-child", "L-bfchild", 1, 6, "closed", map[string]any{"sentinel": "BODY_FORK_CHILD_LEAK", "derivedFrom": []string{"bf-1"}}, false, "", self.FacetKnowledge),
					makeRecord(t, "req", "main", self.RolePrimary, "bf-hop2", "L-bfhop2", 1, 7, "closed", map[string]any{"sentinel": "BODY_FORK_HOP2_LEAK", "dependsOn": []string{"bf-child"}}, false, "", self.FacetKnowledge),
				},
				wantDefaultErr: self.DiagConflict,
				wantConflict:   "correction_fork",
				forbidTokens:   []string{"BODY_FORK1_LEAK", "BODY_FORK2_LEAK", "BODY_FORK_CHILD_LEAK", "BODY_FORK_HOP2_LEAK", "bf-1", "bf-2", "bf-child", "bf-hop2"},
				forbidBodies: []any{
					map[string]any{"sentinel": "BODY_FORK1_LEAK", "supersedes": "v-base"},
					map[string]any{"sentinel": "BODY_FORK2_LEAK", "supersedes": "v-base"},
					map[string]any{"sentinel": "BODY_FORK_CHILD_LEAK", "derivedFrom": []string{"bf-1"}},
					map[string]any{"sentinel": "BODY_FORK_HOP2_LEAK", "dependsOn": []string{"bf-child"}},
				},
				keepTokens: []string{"VALID_SURVIVOR_1", "BODY_VALID_BASE"},
				keepBodies: []any{validBody1, validBaseBody},
			},
			{
				name: "mixed_envelope_and_body_fork_with_multihop_descendants",
				items: []json.RawMessage{
					validRec1,
					makeRecord(t, "req", "main", self.RolePrimary, "v-base", "L-vbase", 1, 3, "closed", validBaseBody, false, "", self.FacetKnowledge),
					makeRecord(t, "req", "main", self.RolePrimary, "mf-env", "L-mfenv", 1, 4, "closed", map[string]any{"sentinel": "MIX_ENV_LEAK"}, false, "v-base", self.FacetKnowledge),
					makeRecord(t, "req", "main", self.RolePrimary, "mf-body", "L-mfbody", 1, 5, "closed", map[string]any{"sentinel": "MIX_BODY_LEAK", "supersedes": "L-vbase"}, false, "", self.FacetKnowledge),
					makeRecord(t, "req", "main", self.RolePrimary, "mf-der", "L-mfder", 1, 6, "closed", map[string]any{"sentinel": "MIX_DER_LEAK", "derivedFrom": []string{"mf-body"}}, false, "", self.FacetKnowledge),
					makeRecord(t, "req", "main", self.RolePrimary, "mf-sup", "L-mfsup", 1, 7, "closed", map[string]any{"sentinel": "MIX_SUP_LEAK"}, false, "mf-der", self.FacetKnowledge),
				},
				wantDefaultErr: self.DiagConflict,
				wantConflict:   "correction_fork",
				forbidTokens:   []string{"MIX_ENV_LEAK", "MIX_BODY_LEAK", "MIX_DER_LEAK", "MIX_SUP_LEAK", "mf-env", "mf-body", "mf-der", "mf-sup"},
				forbidBodies: []any{
					map[string]any{"sentinel": "MIX_ENV_LEAK"},
					map[string]any{"sentinel": "MIX_BODY_LEAK", "supersedes": "L-vbase"},
					map[string]any{"sentinel": "MIX_DER_LEAK", "derivedFrom": []string{"mf-body"}},
					map[string]any{"sentinel": "MIX_SUP_LEAK"},
				},
				keepTokens: []string{"VALID_SURVIVOR_1", "BODY_VALID_BASE"},
				keepBodies: []any{validBody1, validBaseBody},
			},
			{
				name: "mixed_envelope_and_body_correction_cycle_with_descendants",
				items: []json.RawMessage{
					validRec1,
					makeRecord(t, "req", "main", self.RolePrimary, "mc-1", "L-mc1", 1, 3, "closed", map[string]any{"sentinel": "MIX_CYC1_LEAK", "supersedes": "mc-2"}, false, "", self.FacetKnowledge),
					makeRecord(t, "req", "main", self.RolePrimary, "mc-2", "L-mc2", 1, 4, "closed", map[string]any{"sentinel": "MIX_CYC2_LEAK"}, false, "mc-1", self.FacetKnowledge),
					makeRecord(t, "req", "main", self.RolePrimary, "mc-tail", "L-mctail", 1, 5, "closed", map[string]any{"sentinel": "MIX_CYC_TAIL_LEAK", "derivedFrom": []string{"mc-1"}}, false, "", self.FacetKnowledge),
					validRec2,
				},
				wantDefaultErr: self.DiagConflict,
				wantConflict:   "correction_cycle",
				forbidTokens:   []string{"MIX_CYC1_LEAK", "MIX_CYC2_LEAK", "MIX_CYC_TAIL_LEAK", "mc-1", "mc-2", "mc-tail"},
				forbidBodies: []any{
					map[string]any{"sentinel": "MIX_CYC1_LEAK", "supersedes": "mc-2"},
					map[string]any{"sentinel": "MIX_CYC2_LEAK"},
					map[string]any{"sentinel": "MIX_CYC_TAIL_LEAK", "derivedFrom": []string{"mc-1"}},
				},
				keepTokens: []string{"VALID_SURVIVOR_1", "VALID_SURVIVOR_2"},
				keepBodies: []any{validBody1, validBody2},
			},
		}

		for _, tc := range bodyCases {
			t.Run(tc.name, func(t *testing.T) {
				regDef, _ := makeCapturerRegistry(t)
				bDef, _ := self.NewProjectionBuilder(regDef, "")
				resDef, err := bDef.BuildWithOptions(ctx, baseCut(now, pin), map[string]self.SnapshotCut{
					"req": &memSnapshotCut{pin: pin, items: tc.items},
				}, self.DefaultLimits(), self.BuildOptions{})
				if !errors.Is(err, &self.SuiError{Code: tc.wantDefaultErr}) {
					t.Fatalf("default mode expected Diag=%s, got %v (conflicts=%+v)", tc.wantDefaultErr, err, resDef.Conflicts)
				}
				if resDef.SourceIndexBytes != nil || resDef.Payloads != nil {
					t.Fatal("failed default build returned non-empty SourceIndexBytes or Payloads")
				}

				regAllow, capturedAllow := makeCapturerRegistry(t)
				bAllow, _ := self.NewProjectionBuilder(regAllow, "")
				resAllow, err := bAllow.BuildWithOptions(ctx, baseCut(now, pin), map[string]self.SnapshotCut{
					"req": &memSnapshotCut{pin: pin, items: tc.items},
				}, self.DefaultLimits(), self.BuildOptions{AllowConflicts: true, PageSize: 1})
				if err != nil {
					t.Fatalf("AllowConflicts failed: %v", err)
				}
				assertSentinelsWithheld(t, resAllow, capturedAllow, tc.forbidTokens, tc.forbidBodies, tc.keepTokens, tc.keepBodies)
			})
		}

		// Positive check: single record repeating identical envelope Supersedes + body.supersedes
		// deduplicates cleanly without false correction_fork in either mode.
		dedupItems := []json.RawMessage{
			makeRecord(t, "req", "main", self.RolePrimary, "v-base", "L-vbase", 1, 1, "closed", validBaseBody, false, "", self.FacetKnowledge),
			makeRecord(t, "req", "main", self.RolePrimary, "v-dedup", "L-vdedup", 1, 2, "closed", validDedupBody, false, "v-base", self.FacetKnowledge),
		}
		regDedup, capturedDedup := makeCapturerRegistry(t)
		bDedup, _ := self.NewProjectionBuilder(regDedup, "")
		resDedup, err := bDedup.BuildWithOptions(ctx, baseCut(now, pin), map[string]self.SnapshotCut{
			"req": &memSnapshotCut{pin: pin, items: dedupItems},
		}, self.DefaultLimits(), self.BuildOptions{})
		if err != nil {
			t.Fatalf("expected matching envelope/body supersedes to deduplicate cleanly, got %v", err)
		}
		assertSentinelsWithheld(t, resDedup, capturedDedup, nil, nil, []string{"BODY_VALID_BASE", "BODY_DEDUP_SURVIVOR"}, []any{validBaseBody, validDedupBody})
	})

	// Explicit cross-source body.supersedes referencing missing/conflicted target must fail closed
	// in default mode and withhold record + multi-hop dependents in AllowConflicts=true.
	t.Run("cross_source_scoped_body_supersedes_missing_and_descendants", func(t *testing.T) {
		pinA := makePin("src-xa", "main", self.RolePrimary, "lsn:a1", true)
		pinB := makePin("src-xb", "main", self.RolePrimary, "lsn:b1", true)

		bodyAOK := map[string]any{"sentinel": "XA_VALID"}
		bodyBOK := map[string]any{"sentinel": "XB_VALID"}
		itemsA := []json.RawMessage{
			makeRecord(t, "src-xa", "main", self.RolePrimary, "xa-ok", "LXA-ok", 1, 1, "closed", bodyAOK, false, "", self.FacetKnowledge),
			makeRecord(t, "src-xa", "main", self.RolePrimary, "xa-miss", "LXA-miss", 1, 2, "closed", map[string]any{
				"sentinel":   "CROSS_BSUP_MISS_LEAK",
				"supersedes": map[string]any{"id": "absent-in-xb", "scopeRef": "src-xb"},
			}, false, "", self.FacetKnowledge),
			makeRecord(t, "src-xa", "main", self.RolePrimary, "xa-der", "LXA-der", 1, 3, "closed", map[string]any{
				"sentinel":    "CROSS_BSUP_DER_LEAK",
				"derivedFrom": []string{"xa-miss"},
			}, false, "", self.FacetKnowledge),
		}
		itemsB := []json.RawMessage{
			makeRecord(t, "src-xb", "main", self.RolePrimary, "xb-ok", "LXB-ok", 1, 1, "closed", bodyBOK, false, "", self.FacetKnowledge),
			makeRecord(t, "src-xb", "main", self.RolePrimary, "xb-dep", "LXB-dep", 1, 2, "closed", map[string]any{
				"sentinel":  "CROSS_BSUP_BDEP_LEAK",
				"dependsOn": []string{"xa-der"},
			}, false, "", self.FacetKnowledge),
		}

		regDef, _ := makeCapturerRegistry(t)
		bDef, _ := self.NewProjectionBuilder(regDef, "")
		if _, err := bDef.BuildWithOptions(ctx, baseCut(now, pinA, pinB), map[string]self.SnapshotCut{
			"src-xa@main": &memSnapshotCut{pin: pinA, items: itemsA},
			"src-xb@main": &memSnapshotCut{pin: pinB, items: itemsB},
		}, self.DefaultLimits(), self.BuildOptions{}); !errors.Is(err, &self.SuiError{Code: self.DiagIncompleteHistory}) {
			t.Fatalf("expected DiagIncompleteHistory for missing scoped cross-source body.supersedes, got %v", err)
		}

		regAllow, capturedAllow := makeCapturerRegistry(t)
		bAllow, _ := self.NewProjectionBuilder(regAllow, "")
		resAllow, err := bAllow.BuildWithOptions(ctx, baseCut(now, pinA, pinB), map[string]self.SnapshotCut{
			"src-xa@main": &memSnapshotCut{pin: pinA, items: itemsA},
			"src-xb@main": &memSnapshotCut{pin: pinB, items: itemsB},
		}, self.DefaultLimits(), self.BuildOptions{AllowConflicts: true, PageSize: 1})
		if err != nil {
			t.Fatalf("AllowConflicts cross-source scoped body.supersedes failed: %v", err)
		}
		assertSentinelsWithheld(t, resAllow, capturedAllow,
			[]string{"CROSS_BSUP_MISS_LEAK", "CROSS_BSUP_DER_LEAK", "CROSS_BSUP_BDEP_LEAK", "xa-miss", "xa-der", "xb-dep"},
			[]any{
				map[string]any{"sentinel": "CROSS_BSUP_MISS_LEAK", "supersedes": map[string]any{"id": "absent-in-xb", "scopeRef": "src-xb"}},
				map[string]any{"sentinel": "CROSS_BSUP_DER_LEAK", "derivedFrom": []string{"xa-miss"}},
				map[string]any{"sentinel": "CROSS_BSUP_BDEP_LEAK", "dependsOn": []string{"xa-der"}},
			},
			[]string{"XA_VALID", "XB_VALID"},
			[]any{bodyAOK, bodyBOK},
		)
	})

	// Cross-source fork counting counterexamples (#263):
	// 1. 2 local fork children (A:x, A:y) superseding A:p + 1 remote child B:z superseding A:p
	//    plus downstream dependents -> fail closed in default AND withhold ALL children+descendants in AllowConflicts.
	// 2. Single remote B:z referencing A:p multiple times via recordKey + logicalId aliases + repeated refs
	//    counts as 1 distinct child and succeeds in BOTH default and AllowConflicts modes.
	// 3. Two distinct remote children referencing A:p via recordKey vs logicalId trigger correction_fork.
	t.Run("cross_source_fork_counting_local_fork_plus_remote_and_alias_dedup", func(t *testing.T) {
		pinA := makePin("A", "main", self.RolePrimary, "lsn:a1", true)
		pinB := makePin("B", "main", self.RolePrimary, "lsn:b1", true)

		bodyParent := map[string]any{"sentinel": "A_PARENT_VALID"}
		bodyAOK := map[string]any{"sentinel": "A_UNRELATED_VALID"}
		bodyBOK := map[string]any{"sentinel": "B_UNRELATED_VALID"}
		bodyOnP := map[string]any{"sentinel": "A_DEP_ON_P_VALID", "dependsOn": []string{"p"}}

		// Case 1: 2 local fork children (A:x, A:y) + 1 remote child (B:z) + multi-hop downstream.
		itemsA1 := []json.RawMessage{
			makeRecord(t, "A", "main", self.RolePrimary, "a-ok", "LA-ok", 1, 1, "closed", bodyAOK, false, "", self.FacetKnowledge),
			makeRecord(t, "A", "main", self.RolePrimary, "p", "Lp", 1, 2, "closed", bodyParent, false, "", self.FacetKnowledge),
			makeRecord(t, "A", "main", self.RolePrimary, "a-on-p", "LA-on-p", 1, 3, "closed", bodyOnP, false, "", self.FacetKnowledge),
			makeRecord(t, "A", "main", self.RolePrimary, "x", "Lx", 1, 4, "closed", map[string]any{"sentinel": "LOCAL_FORK_X_LEAK"}, false, "p", self.FacetKnowledge),
			makeRecord(t, "A", "main", self.RolePrimary, "y", "Ly", 1, 5, "closed", map[string]any{"sentinel": "LOCAL_FORK_Y_LEAK", "supersedes": "Lp"}, false, "", self.FacetKnowledge),
			makeRecord(t, "A", "main", self.RolePrimary, "a-x-dep", "LA-x-dep", 1, 6, "closed", map[string]any{"sentinel": "LOCAL_FORK_XDEP_LEAK", "derivedFrom": []string{"x"}}, false, "", self.FacetKnowledge),
		}
		itemsB1 := []json.RawMessage{
			makeRecord(t, "B", "main", self.RolePrimary, "b-ok", "LB-ok", 1, 1, "closed", bodyBOK, false, "", self.FacetKnowledge),
			makeRecord(t, "B", "main", self.RolePrimary, "z", "Lz", 1, 2, "closed", map[string]any{
				"sentinel":   "REMOTE_FORK_Z_LEAK",
				"supersedes": map[string]any{"id": "p", "scopeRef": "A"},
			}, false, "", self.FacetKnowledge),
			makeRecord(t, "B", "main", self.RolePrimary, "b-z-dep1", "LB-zdep1", 1, 3, "closed", map[string]any{
				"sentinel":  "REMOTE_ZDEP1_LEAK",
				"dependsOn": []string{"z"},
			}, false, "", self.FacetKnowledge),
			makeRecord(t, "B", "main", self.RolePrimary, "b-z-dep2", "LB-zdep2", 1, 4, "open", map[string]any{
				"sentinel":    "REMOTE_ZDEP2_LEAK",
				"derivedFrom": []string{"b-z-dep1"},
			}, false, "", self.FacetKnowledge),
		}

		regDef1, _ := makeCapturerRegistry(t)
		bDef1, _ := self.NewProjectionBuilder(regDef1, "")
		if _, err := bDef1.BuildWithOptions(ctx, baseCut(now, pinA, pinB), map[string]self.SnapshotCut{
			"A@main": &memSnapshotCut{pin: pinA, items: itemsA1},
			"B@main": &memSnapshotCut{pin: pinB, items: itemsB1},
		}, self.DefaultLimits(), self.BuildOptions{}); !errors.Is(err, &self.SuiError{Code: self.DiagConflict}) {
			t.Fatalf("2 local + 1 remote fork default mode expected DiagConflict, got %v", err)
		}

		regAllow1, capAllow1 := makeCapturerRegistry(t)
		bAllow1, _ := self.NewProjectionBuilder(regAllow1, "")
		resAllow1, err := bAllow1.BuildWithOptions(ctx, baseCut(now, pinA, pinB), map[string]self.SnapshotCut{
			"A@main": &memSnapshotCut{pin: pinA, items: itemsA1},
			"B@main": &memSnapshotCut{pin: pinB, items: itemsB1},
		}, self.DefaultLimits(), self.BuildOptions{AllowConflicts: true, PageSize: 1})
		if err != nil {
			t.Fatalf("2 local + 1 remote fork AllowConflicts failed: %v", err)
		}
		assertSentinelsWithheld(t, resAllow1, capAllow1,
			[]string{"LOCAL_FORK_X_LEAK", "LOCAL_FORK_Y_LEAK", "LOCAL_FORK_XDEP_LEAK", "REMOTE_FORK_Z_LEAK", "REMOTE_ZDEP1_LEAK", "REMOTE_ZDEP2_LEAK", "a-x-dep", "b-z-dep1", "b-z-dep2"},
			[]any{
				map[string]any{"sentinel": "LOCAL_FORK_X_LEAK"},
				map[string]any{"sentinel": "LOCAL_FORK_Y_LEAK", "supersedes": "Lp"},
				map[string]any{"sentinel": "LOCAL_FORK_XDEP_LEAK", "derivedFrom": []string{"x"}},
				map[string]any{"sentinel": "REMOTE_FORK_Z_LEAK", "supersedes": map[string]any{"id": "p", "scopeRef": "A"}},
				map[string]any{"sentinel": "REMOTE_ZDEP1_LEAK", "dependsOn": []string{"z"}},
				map[string]any{"sentinel": "REMOTE_ZDEP2_LEAK", "derivedFrom": []string{"b-z-dep1"}},
			},
			[]string{"A_UNRELATED_VALID", "A_PARENT_VALID", "A_DEP_ON_P_VALID", "B_UNRELATED_VALID"},
			[]any{bodyAOK, bodyParent, bodyOnP, bodyBOK},
		)

		// Case 2: Single remote B:z repeating A:p via recordKey + logicalId aliases succeeds in both modes.
		itemsAValid := []json.RawMessage{
			makeRecord(t, "A", "main", self.RolePrimary, "p", "Lp", 1, 1, "closed", bodyParent, false, "", self.FacetKnowledge),
		}
		bodyAliasZ := map[string]any{
			"sentinel": "REMOTE_ALIAS_VALID",
			"supersedes": []any{
				map[string]any{"id": "p", "scopeRef": "A"},
				map[string]any{"logicalId": "Lp", "scopeRef": "A@main"},
				map[string]any{"id": "p", "scopeRef": "A"},
			},
		}
		itemsBValid := []json.RawMessage{
			makeRecord(t, "B", "main", self.RolePrimary, "z", "Lz", 1, 1, "closed", bodyAliasZ, false, "", self.FacetKnowledge),
		}
		for _, allow := range []bool{false, true} {
			regAlias, capAlias := makeCapturerRegistry(t)
			bAlias, _ := self.NewProjectionBuilder(regAlias, "")
			resAlias, err := bAlias.BuildWithOptions(ctx, baseCut(now, pinA, pinB), map[string]self.SnapshotCut{
				"A@main": &memSnapshotCut{pin: pinA, items: itemsAValid},
				"B@main": &memSnapshotCut{pin: pinB, items: itemsBValid},
			}, self.DefaultLimits(), self.BuildOptions{AllowConflicts: allow, PageSize: 1})
			if err != nil {
				t.Fatalf("repeated remote alias (AllowConflicts=%v) falsely failed: %v", allow, err)
			}
			assertSentinelsWithheld(t, resAlias, capAlias, nil, nil, []string{"A_PARENT_VALID", "REMOTE_ALIAS_VALID"}, []any{bodyParent, bodyAliasZ})
		}

		// Case 3: Two distinct remote children referencing A:p by recordKey vs logicalId trigger fork.
		itemsBDistinctFork := []json.RawMessage{
			makeRecord(t, "B", "main", self.RolePrimary, "b-ok", "LB-ok", 1, 1, "closed", bodyBOK, false, "", self.FacetKnowledge),
			makeRecord(t, "B", "main", self.RolePrimary, "z1", "Lz1", 1, 2, "closed", map[string]any{
				"sentinel":   "REMOTE_Z1_FORK_LEAK",
				"supersedes": map[string]any{"id": "p", "scopeRef": "A"},
			}, false, "", self.FacetKnowledge),
			makeRecord(t, "B", "main", self.RolePrimary, "z2", "Lz2", 1, 3, "closed", map[string]any{
				"sentinel":   "REMOTE_Z2_FORK_LEAK",
				"supersedes": map[string]any{"logicalId": "Lp", "scopeRef": "A"},
			}, false, "", self.FacetKnowledge),
			makeRecord(t, "B", "main", self.RolePrimary, "z2-dep", "Lz2-dep", 1, 4, "closed", map[string]any{
				"sentinel":  "REMOTE_Z2DEP_LEAK",
				"dependsOn": []string{"z2"},
			}, false, "", self.FacetKnowledge),
		}
		regDef3, _ := makeCapturerRegistry(t)
		bDef3, _ := self.NewProjectionBuilder(regDef3, "")
		if _, err := bDef3.BuildWithOptions(ctx, baseCut(now, pinA, pinB), map[string]self.SnapshotCut{
			"A@main": &memSnapshotCut{pin: pinA, items: itemsAValid},
			"B@main": &memSnapshotCut{pin: pinB, items: itemsBDistinctFork},
		}, self.DefaultLimits(), self.BuildOptions{}); !errors.Is(err, &self.SuiError{Code: self.DiagConflict}) {
			t.Fatalf("distinct remote alias fork default mode expected DiagConflict, got %v", err)
		}
		regAllow3, capAllow3 := makeCapturerRegistry(t)
		bAllow3, _ := self.NewProjectionBuilder(regAllow3, "")
		resAllow3, err := bAllow3.BuildWithOptions(ctx, baseCut(now, pinA, pinB), map[string]self.SnapshotCut{
			"A@main": &memSnapshotCut{pin: pinA, items: itemsAValid},
			"B@main": &memSnapshotCut{pin: pinB, items: itemsBDistinctFork},
		}, self.DefaultLimits(), self.BuildOptions{AllowConflicts: true, PageSize: 1})
		if err != nil {
			t.Fatalf("distinct remote alias fork AllowConflicts failed: %v", err)
		}
		assertSentinelsWithheld(t, resAllow3, capAllow3,
			[]string{"REMOTE_Z1_FORK_LEAK", "REMOTE_Z2_FORK_LEAK", "REMOTE_Z2DEP_LEAK", "z1", "z2", "z2-dep"},
			[]any{
				map[string]any{"sentinel": "REMOTE_Z1_FORK_LEAK", "supersedes": map[string]any{"id": "p", "scopeRef": "A"}},
				map[string]any{"sentinel": "REMOTE_Z2_FORK_LEAK", "supersedes": map[string]any{"logicalId": "Lp", "scopeRef": "A"}},
				map[string]any{"sentinel": "REMOTE_Z2DEP_LEAK", "dependsOn": []string{"z2"}},
			},
			[]string{"A_PARENT_VALID", "B_UNRELATED_VALID"},
			[]any{bodyParent, bodyBOK},
		)
	})

	// Mirrored local/remote invalid-child symmetry (#274):
	// Even when one fork child is ALREADY pruned upstream for missing dependency or cycle
	// (either remote invalid + local valid, local invalid + remote valid, or remote in cross-source cycle),
	// the surviving fork child and all its descendants MUST fail closed by default and be withheld under AllowConflicts,
	// while the valid parent A:p and unrelated branch survive.
	t.Run("mirrored_local_and_remote_invalid_fork_children_withhold_survivor_peer", func(t *testing.T) {
		pinA := makePin("MA", "main", self.RolePrimary, "lsn:a1", true)
		pinB := makePin("MB", "main", self.RolePrimary, "lsn:b1", true)
		pinC := makePin("MC", "main", self.RolePrimary, "lsn:c1", true)

		bodyParent := map[string]any{"sentinel": "MIRROR_PARENT_P_VALID"}
		bodyAOK := map[string]any{"sentinel": "MIRROR_A_UNRELATED_VALID"}
		bodyBOK := map[string]any{"sentinel": "MIRROR_B_UNRELATED_VALID"}
		bodyCOK := map[string]any{"sentinel": "MIRROR_C_UNRELATED_VALID"}
		bodyOnP := map[string]any{"sentinel": "MIRROR_DEP_ON_P_VALID", "dependsOn": []string{"p"}}

		// Mirror 1: local A:x + A:x-dep valid relative to A; remote B:z supersedes A:p AND dependsOn B:d (B:d supersedes missing).
		itemsA_localValid := []json.RawMessage{
			makeRecord(t, "MA", "main", self.RolePrimary, "a-ok", "LA-ok", 1, 1, "closed", bodyAOK, false, "", self.FacetKnowledge),
			makeRecord(t, "MA", "main", self.RolePrimary, "p", "Lp", 1, 2, "closed", bodyParent, false, "", self.FacetKnowledge),
			makeRecord(t, "MA", "main", self.RolePrimary, "a-on-p", "LA-on-p", 1, 3, "closed", bodyOnP, false, "", self.FacetKnowledge),
			makeRecord(t, "MA", "main", self.RolePrimary, "x", "Lx", 1, 4, "closed", map[string]any{"sentinel": "M1_LOCAL_X_LEAK"}, false, "p", self.FacetKnowledge),
			makeRecord(t, "MA", "main", self.RolePrimary, "x-dep", "Lx-dep", 1, 5, "open", map[string]any{"sentinel": "M1_LOCAL_XDEP_LEAK", "derivedFrom": []string{"x"}}, false, "", self.FacetKnowledge),
		}
		itemsB_remoteInvalid := []json.RawMessage{
			makeRecord(t, "MB", "main", self.RolePrimary, "b-ok", "LB-ok", 1, 1, "closed", bodyBOK, false, "", self.FacetKnowledge),
			makeRecord(t, "MB", "main", self.RolePrimary, "d", "Ld", 1, 2, "closed", map[string]any{"sentinel": "M1_REMOTE_D_LEAK"}, false, "absent-in-b", self.FacetKnowledge),
			makeRecord(t, "MB", "main", self.RolePrimary, "z", "Lz", 1, 3, "closed", map[string]any{
				"sentinel":   "M1_REMOTE_Z_LEAK",
				"supersedes": map[string]any{"id": "p", "scopeRef": "MA"},
				"dependsOn":  []string{"d"},
			}, false, "", self.FacetKnowledge),
			makeRecord(t, "MB", "main", self.RolePrimary, "z-dep", "Lz-dep", 1, 4, "closed", map[string]any{"sentinel": "M1_REMOTE_ZDEP_LEAK", "derivedFrom": []string{"z"}}, false, "", self.FacetKnowledge),
		}

		// Mirror 2: local A:x supersedes A:p AND dependsOn A:d (A:d supersedes missing); remote B:z + B:z-dep clean relative to B.
		itemsA_localInvalid := []json.RawMessage{
			makeRecord(t, "MA", "main", self.RolePrimary, "a-ok", "LA-ok", 1, 1, "closed", bodyAOK, false, "", self.FacetKnowledge),
			makeRecord(t, "MA", "main", self.RolePrimary, "p", "Lp", 1, 2, "closed", bodyParent, false, "", self.FacetKnowledge),
			makeRecord(t, "MA", "main", self.RolePrimary, "a-on-p", "LA-on-p", 1, 3, "closed", bodyOnP, false, "", self.FacetKnowledge),
			makeRecord(t, "MA", "main", self.RolePrimary, "d", "Ld", 1, 4, "closed", map[string]any{"sentinel": "M2_LOCAL_D_LEAK"}, false, "absent-in-a", self.FacetKnowledge),
			makeRecord(t, "MA", "main", self.RolePrimary, "x", "Lx", 1, 5, "closed", map[string]any{
				"sentinel":  "M2_LOCAL_X_LEAK",
				"dependsOn": []string{"d"},
			}, false, "p", self.FacetKnowledge),
			makeRecord(t, "MA", "main", self.RolePrimary, "x-dep", "Lx-dep", 1, 6, "closed", map[string]any{"sentinel": "M2_LOCAL_XDEP_LEAK", "derivedFrom": []string{"x"}}, false, "", self.FacetKnowledge),
		}
		itemsB_remoteValid := []json.RawMessage{
			makeRecord(t, "MB", "main", self.RolePrimary, "b-ok", "LB-ok", 1, 1, "closed", bodyBOK, false, "", self.FacetKnowledge),
			makeRecord(t, "MB", "main", self.RolePrimary, "z", "Lz", 1, 2, "closed", map[string]any{
				"sentinel":   "M2_REMOTE_Z_LEAK",
				"supersedes": map[string]any{"logicalId": "Lp", "scopeRef": "MA"},
			}, false, "", self.FacetKnowledge),
			makeRecord(t, "MB", "main", self.RolePrimary, "z-dep", "Lz-dep", 1, 3, "open", map[string]any{"sentinel": "M2_REMOTE_ZDEP_LEAK", "derivedFrom": []string{"z"}}, false, "", self.FacetKnowledge),
		}

		// Mirror 3: local A:x valid + remote B:z in cross-source cycle B:z <-> MC:c while also superseding A:p.
		itemsB_remoteCycle := []json.RawMessage{
			makeRecord(t, "MB", "main", self.RolePrimary, "b-ok", "LB-ok", 1, 1, "closed", bodyBOK, false, "", self.FacetKnowledge),
			makeRecord(t, "MB", "main", self.RolePrimary, "z", "Lz", 1, 2, "closed", map[string]any{
				"sentinel":   "M3_REMOTE_Z_LEAK",
				"supersedes": map[string]any{"id": "p", "scopeRef": "MA"},
				"dependsOn":  []map[string]any{{"id": "mc-cyc", "scopeRef": "MC"}},
			}, false, "", self.FacetKnowledge),
		}
		itemsC_cycle := []json.RawMessage{
			makeRecord(t, "MC", "main", self.RolePrimary, "c-ok", "LC-ok", 1, 1, "closed", bodyCOK, false, "", self.FacetKnowledge),
			makeRecord(t, "MC", "main", self.RolePrimary, "mc-cyc", "LMC-cyc", 1, 2, "closed", map[string]any{
				"sentinel":  "M3_CYCLE_C_LEAK",
				"dependsOn": []map[string]any{{"id": "z", "scopeRef": "MB"}},
			}, false, "", self.FacetKnowledge),
		}

		type mirrorCase struct {
			name         string
			pins         []self.SourcePin
			snaps        map[string]self.SnapshotCut
			forbidTokens []string
			forbidBodies []any
			keepTokens   []string
			keepBodies   []any
		}
		mirrors := []mirrorCase{
			{
				name:         "local_valid_plus_remote_invalid_child",
				pins:         []self.SourcePin{pinA, pinB},
				snaps:        map[string]self.SnapshotCut{"MA@main": &memSnapshotCut{pin: pinA, items: itemsA_localValid}, "MB@main": &memSnapshotCut{pin: pinB, items: itemsB_remoteInvalid}},
				forbidTokens: []string{"M1_LOCAL_X_LEAK", "M1_LOCAL_XDEP_LEAK", "M1_REMOTE_D_LEAK", "M1_REMOTE_Z_LEAK", "M1_REMOTE_ZDEP_LEAK", "x-dep", "z-dep"},
				forbidBodies: []any{
					map[string]any{"sentinel": "M1_LOCAL_X_LEAK"},
					map[string]any{"sentinel": "M1_LOCAL_XDEP_LEAK", "derivedFrom": []string{"x"}},
					map[string]any{"sentinel": "M1_REMOTE_D_LEAK"},
					map[string]any{"sentinel": "M1_REMOTE_Z_LEAK", "supersedes": map[string]any{"id": "p", "scopeRef": "MA"}, "dependsOn": []string{"d"}},
					map[string]any{"sentinel": "M1_REMOTE_ZDEP_LEAK", "derivedFrom": []string{"z"}},
				},
				keepTokens: []string{"MIRROR_PARENT_P_VALID", "MIRROR_DEP_ON_P_VALID", "MIRROR_A_UNRELATED_VALID", "MIRROR_B_UNRELATED_VALID"},
				keepBodies: []any{bodyParent, bodyOnP, bodyAOK, bodyBOK},
			},
			{
				name:         "local_invalid_plus_remote_valid_child",
				pins:         []self.SourcePin{pinA, pinB},
				snaps:        map[string]self.SnapshotCut{"MA@main": &memSnapshotCut{pin: pinA, items: itemsA_localInvalid}, "MB@main": &memSnapshotCut{pin: pinB, items: itemsB_remoteValid}},
				forbidTokens: []string{"M2_LOCAL_D_LEAK", "M2_LOCAL_X_LEAK", "M2_LOCAL_XDEP_LEAK", "M2_REMOTE_Z_LEAK", "M2_REMOTE_ZDEP_LEAK", "x-dep", "z-dep"},
				forbidBodies: []any{
					map[string]any{"sentinel": "M2_LOCAL_D_LEAK"},
					map[string]any{"sentinel": "M2_LOCAL_X_LEAK", "dependsOn": []string{"d"}},
					map[string]any{"sentinel": "M2_LOCAL_XDEP_LEAK", "derivedFrom": []string{"x"}},
					map[string]any{"sentinel": "M2_REMOTE_Z_LEAK", "supersedes": map[string]any{"logicalId": "Lp", "scopeRef": "MA"}},
					map[string]any{"sentinel": "M2_REMOTE_ZDEP_LEAK", "derivedFrom": []string{"z"}},
				},
				keepTokens: []string{"MIRROR_PARENT_P_VALID", "MIRROR_DEP_ON_P_VALID", "MIRROR_A_UNRELATED_VALID", "MIRROR_B_UNRELATED_VALID"},
				keepBodies: []any{bodyParent, bodyOnP, bodyAOK, bodyBOK},
			},
			{
				name: "local_valid_plus_remote_in_cross_source_cycle",
				pins: []self.SourcePin{pinA, pinB, pinC},
				snaps: map[string]self.SnapshotCut{
					"MA@main": &memSnapshotCut{pin: pinA, items: itemsA_localValid},
					"MB@main": &memSnapshotCut{pin: pinB, items: itemsB_remoteCycle},
					"MC@main": &memSnapshotCut{pin: pinC, items: itemsC_cycle},
				},
				forbidTokens: []string{"M1_LOCAL_X_LEAK", "M1_LOCAL_XDEP_LEAK", "M3_REMOTE_Z_LEAK", "M3_CYCLE_C_LEAK", "x-dep", "mc-cyc"},
				forbidBodies: []any{
					map[string]any{"sentinel": "M1_LOCAL_X_LEAK"},
					map[string]any{"sentinel": "M1_LOCAL_XDEP_LEAK", "derivedFrom": []string{"x"}},
					map[string]any{"sentinel": "M3_REMOTE_Z_LEAK", "supersedes": map[string]any{"id": "p", "scopeRef": "MA"}, "dependsOn": []map[string]any{{"id": "mc-cyc", "scopeRef": "MC"}}},
					map[string]any{"sentinel": "M3_CYCLE_C_LEAK", "dependsOn": []map[string]any{{"id": "z", "scopeRef": "MB"}}},
				},
				keepTokens: []string{"MIRROR_PARENT_P_VALID", "MIRROR_DEP_ON_P_VALID", "MIRROR_A_UNRELATED_VALID", "MIRROR_B_UNRELATED_VALID", "MIRROR_C_UNRELATED_VALID"},
				keepBodies: []any{bodyParent, bodyOnP, bodyAOK, bodyBOK, bodyCOK},
			},
		}

		for _, mc := range mirrors {
			t.Run(mc.name, func(t *testing.T) {
				regDef, _ := makeCapturerRegistry(t)
				bDef, _ := self.NewProjectionBuilder(regDef, "")
				resDef, err := bDef.BuildWithOptions(ctx, baseCut(now, mc.pins...), mc.snaps, self.DefaultLimits(), self.BuildOptions{})
				if !errors.Is(err, &self.SuiError{Code: self.DiagConflict}) {
					t.Fatalf("%s default mode expected DiagConflict, got %v (conflicts=%+v)", mc.name, err, resDef.Conflicts)
				}
				if resDef.SourceIndexBytes != nil || resDef.Payloads != nil {
					t.Fatalf("%s default failure leaked SourceIndexBytes or Payloads", mc.name)
				}

				regAllow, capAllow := makeCapturerRegistry(t)
				bAllow, _ := self.NewProjectionBuilder(regAllow, "")
				resAllow, err := bAllow.BuildWithOptions(ctx, baseCut(now, mc.pins...), mc.snaps, self.DefaultLimits(), self.BuildOptions{AllowConflicts: true, PageSize: 1})
				if err != nil {
					t.Fatalf("%s AllowConflicts failed: %v", mc.name, err)
				}
				assertSentinelsWithheld(t, resAllow, capAllow, mc.forbidTokens, mc.forbidBodies, mc.keepTokens, mc.keepBodies)
			})
		}
	})
}
