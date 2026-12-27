package relationship

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/mater/memory"
)

func baseAudience() self.Audience {
	return self.Audience{
		Tenant:       "demo",
		Subject:      "ada-01",
		Principal:    "operator-01",
		Conversation: "alpha",
		Purpose:      "review",
		Task:         "task-1",
	}
}

func makeSourceManifest(t0 time.Time) memory.SourceManifest {
	return memory.SourceManifest{
		ManifestID:     "rel-manifest-1",
		Tenant:         "demo",
		Subject:        "ada-01",
		PolicyRevision: "policy-1",
		CreatedAt:      t0,
		Sources: []memory.SourceEntry{{
			SourceID:  "rel-src",
			Placement: "local",
			Lineage:   "main",
			Role:      memory.RolePrimary,
			Writer:    "host-writer",
			Required:  true,
		}},
	}
}

func recWithAud(seq uint64, key string, aud self.Audience, author string, attr memory.AttributionKind, body string, t time.Time) memory.SourceRecord {
	return memory.SourceRecord{
		SourceID:     "rel-src",
		Placement:    "local",
		Lineage:      "main",
		Role:         memory.RolePrimary,
		RecordKey:    key,
		LogicalID:    key,
		Version:      1,
		Seq:          seq,
		Status:       memory.RecordClosed,
		EventTime:    t,
		RecordedTime: t,
		Tenant:       aud.Tenant,
		Subject:      aud.Subject,
		Principal:    aud.Principal,
		Conversation: aud.Conversation,
		Purpose:      aud.Purpose,
		Task:         aud.Task,
		Author:       author,
		Attribution:  attr,
		Body:         body,
	}
}

func TestMemoryReaderInterfaceIsReadOnly(t *testing.T) {
	rt := reflect.TypeFor[MemoryReader]()
	forbidden := []string{"Build", "Activate", "Rollback", "Update", "Put", "Revoke", "Record", "Write", "Delete"}
	for i := 0; i < rt.NumMethod(); i++ {
		mn := rt.Method(i).Name
		for _, bad := range forbidden {
			if strings.Contains(mn, bad) {
				t.Fatalf("MemoryReader exposes mutating method %q", mn)
			}
		}
	}
}

func TestVerifyRelationshipNonAuthoritativeFailsClosed(t *testing.T) {
	if err := verifyRelationshipNonAuthoritative(false, true); err != nil {
		t.Fatalf("expected valid non-authoritative historical relationship, got %v", err)
	}
	if err := verifyRelationshipNonAuthoritative(true, true); !errors.Is(err, self.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized when GrantsAuthority() is true, got %v", err)
	}
	if err := verifyRelationshipNonAuthoritative(false, false); !errors.Is(err, self.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized when HistoricalOnly is false, got %v", err)
	}
}

func TestAdapterReadFacetPrecedenceIsolationAndReopen(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	aud := baseAudience()

	// Build a shared corpus containing:
	// - Inferred pattern at t0 for aud ("model_only")
	// - Later contradicting explicit operator instruction at t0+1m ("deterministic")
	// - Collaborated relationship edge to peer-1 in aud
	// - Hidden records across principal, conversation, purpose, task, and taskless!
	rInferred := recWithAud(1, "rk-inf", aud, "ada-01", memory.AttributionSelf, "inferred checks preference", t0)
	rInferred.RelationKind = "collaborated"
	rInferred.RelationTarget = "peer-1"
	rInferred.Metadata = map[string]string{
		MetaPrefID:           "pref-inf",
		MetaPrefKey:          "checks",
		MetaPrefValue:        "model_only",
		MetaPrefKind:         self.PreferenceSourceInferredPattern,
		MetaPrefCounterparty: "peer-1",
	}

	rExplicit := recWithAud(2, "rk-exp", aud, "operator-01", memory.AttributionSelf, "explicit deterministic instruction", t0.Add(time.Minute))
	rExplicit.RelationKind = "collaborated"
	rExplicit.RelationTarget = "peer-1"
	rExplicit.AccessLabels = []string{"scope:review"}
	rExplicit.Metadata = map[string]string{
		MetaPrefID:           "pref-exp",
		MetaPrefKey:          "checks",
		MetaPrefValue:        "deterministic",
		MetaPrefKind:         self.PreferenceSourceExplicitInstruction,
		MetaPrefCounterparty: "peer-1",
	}

	// Hidden records in distinct audiences (including task-2 and empty task!).
	audOtherPrincipal := aud
	audOtherPrincipal.Principal = "operator-02"
	rOtherPrincipal := recWithAud(3, "rk-op2", audOtherPrincipal, "operator-02", memory.AttributionSelf, "secret op2", t0)
	rOtherPrincipal.RelationKind = "reviewed"
	rOtherPrincipal.RelationTarget = "peer-secret"

	audOtherConv := aud
	audOtherConv.Conversation = "beta"
	rOtherConv := recWithAud(4, "rk-conv", audOtherConv, "operator-01", memory.AttributionSelf, "secret beta", t0)
	rOtherConv.RelationKind = "reviewed"
	rOtherConv.RelationTarget = "peer-beta"

	audOtherPurpose := aud
	audOtherPurpose.Purpose = "audit"
	rOtherPurpose := recWithAud(5, "rk-purp", audOtherPurpose, "operator-01", memory.AttributionSelf, "secret audit", t0)
	rOtherPurpose.RelationKind = "audited"
	rOtherPurpose.RelationTarget = "peer-audit"

	audOtherTask := aud
	audOtherTask.Task = "task-2"
	rOtherTask := recWithAud(6, "rk-t2", audOtherTask, "operator-01", memory.AttributionSelf, "task-2 only rel", t0)
	rOtherTask.RelationKind = "reviewed"
	rOtherTask.RelationTarget = "peer-task2"

	audEmptyPurpose := aud
	audEmptyPurpose.Purpose = ""
	rEmptyPurpose := recWithAud(7, "rk-emptypurp", audEmptyPurpose, "operator-01", memory.AttributionSelf, "empty purpose leak probe", t0)
	rEmptyPurpose.RelationKind = "reviewed"
	rEmptyPurpose.RelationTarget = "peer-emptypurp"

	audRecordsOnly := []memory.SourceRecord{rInferred, rExplicit}
	withHidden := []memory.SourceRecord{rInferred, rExplicit, rOtherPrincipal, rOtherConv, rOtherPurpose, rOtherTask, rEmptyPurpose}

	runStore := func(t *testing.T, eng memory.Engine, recs []memory.SourceRecord) ([]byte, self.Digest, self.RelationshipFacet, string) {
		t.Helper()
		manifest := makeSourceManifest(t0)
		srcKey := memory.SourceKey("rel-src", "local")
		gen, err := eng.BuildGeneration(t.Context(), manifest, map[string]memory.PagedSource{
			srcKey: memory.NewStaticSource(recs...),
		}, memory.BuildOptions{AutoActivate: true, Now: t0})
		if err != nil {
			t.Fatalf("BuildGeneration: %v", err)
		}
		ad, err := NewAdapter(eng)
		if err != nil {
			t.Fatalf("NewAdapter: %v", err)
		}
		facet, err := ad.ReadFacet(t.Context(), aud, gen.Pin, self.DefaultLimits())
		if err != nil {
			t.Fatalf("ReadFacet: %v", err)
		}
		payload, err := facet.FacetPayload()
		if err != nil {
			t.Fatalf("FacetPayload: %v", err)
		}
		return payload.CanonicalJSON, payload.LogicalDigest, facet, gen.Pin
	}

	stClean, err := memory.NewStore("demo", "ada-01")
	if err != nil {
		t.Fatal(err)
	}
	stHidden, err := memory.NewStore("demo", "ada-01")
	if err != nil {
		t.Fatal(err)
	}
	canonClean, digClean, facetClean, _ := runStore(t, stClean, audRecordsOnly)
	canonHidden, digHidden, facetHidden, pinHidden := runStore(t, stHidden, withHidden)

	// C10: Hidden records in other principals/conversations/purposes/tasks must
	// produce zero difference in CanonicalJSON, LogicalDigest, counts, or IDs.
	if !bytes.Equal(canonClean, canonHidden) || digClean != digHidden {
		t.Fatalf("cross-audience records leaked into facet:\nclean:  %s\nhidden: %s", canonClean, canonHidden)
	}
	if facetHidden.GrantsAuthority() || facetHidden.CanContact() {
		t.Fatal("RelationshipFacet must never grant authority or contact permission")
	}
	if len(facetClean.Entries) != 2 || facetClean.Entries[0].Counterparty != "peer-1" || facetClean.Entries[1].Counterparty != "peer-1" {
		t.Fatalf("unexpected entries: %+v", facetClean.Entries)
	}
	// Explicit instruction outranks and suppresses contradicting inferred pattern.
	pref, ok := facetClean.EffectivePreference("peer-1", "checks")
	if !ok || pref.Kind != self.PreferenceExplicit || pref.Value != "deterministic" {
		t.Fatalf("expected explicit deterministic preference, got %+v ok=%v", pref, ok)
	}
	var sawSuppressedInferred bool
	for _, entry := range facetClean.Entries {
		for _, p := range entry.Preferences {
			if p.ID == "pref-inf" && p.Kind == self.PreferenceInferred && p.Suppressed {
				sawSuppressedInferred = true
			}
		}
	}
	if !sawSuppressedInferred {
		t.Fatalf("expected inferred preference pref-inf to be marked Suppressed=true, got %+v", facetClean.Entries)
	}

	// Taskless query must NOT pull task-1 records (empty task never means all tasks).
	adHidden, _ := NewAdapter(stHidden)
	tasklessAud := aud
	tasklessAud.Task = ""
	tasklessFacet, err := adHidden.ReadFacet(t.Context(), tasklessAud, pinHidden, self.DefaultLimits())
	if err != nil {
		t.Fatalf("ReadFacet(taskless): %v", err)
	}
	if len(tasklessFacet.Entries) != 0 {
		t.Fatalf("expected 0 entries for taskless audience when only task-1/task-2 records exist, got %+v", tasklessFacet.Entries)
	}

	// Wrong pin and empty pin fail closed without leaking existence.
	if _, err := adHidden.ReadFacet(t.Context(), aud, "wrong-pin", self.DefaultLimits()); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable on wrong pin, got %v", err)
	}
	if _, err := adHidden.ReadFacet(t.Context(), aud, "", self.DefaultLimits()); !errors.Is(err, self.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized on empty pin, got %v", err)
	}

	// Subject mismatch fails closed.
	wrongSubj := aud
	wrongSubj.Subject = "ada-99"
	if _, err := adHidden.ReadFacet(t.Context(), wrongSubj, pinHidden, self.DefaultLimits()); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable on subject mismatch, got %v", err)
	}

	// Revocation immediately removes revoked relationship/preference without leaving traces.
	if err := stHidden.Revoke(memory.Revocation{
		ID: "rev-1", Tenant: aud.Tenant, Subject: aud.Subject, AccessLabel: "scope:review",
	}); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	postRevFacet, err := adHidden.ReadFacet(t.Context(), aud, pinHidden, self.DefaultLimits())
	if err != nil {
		t.Fatalf("ReadFacet after label revoke: %v", err)
	}
	for _, e := range postRevFacet.Entries {
		for _, p := range e.Preferences {
			if p.ID == "pref-exp" {
				t.Fatalf("revoked preference pref-exp leaked after revocation: %+v", p)
			}
		}
	}

	// Real on-disk FileStore + reopen verification + SnapshotSource paging parity.
	dir := t.TempDir()
	fs, err := memory.OpenFileStore(dir, "demo", "ada-01")
	if err != nil {
		t.Fatalf("OpenFileStore: %v", err)
	}
	canonDisk1, digDisk1, _, pinDisk := runStore(t, fs, withHidden)
	if !bytes.Equal(canonDisk1, canonClean) || digDisk1 != digClean {
		t.Fatalf("FileStore canonical payload differed from Store")
	}

	fsReopened, err := memory.OpenFileStore(dir, "demo", "ada-01")
	if err != nil {
		t.Fatalf("reopen FileStore: %v", err)
	}
	adReopened, err := NewAdapter(fsReopened)
	if err != nil {
		t.Fatalf("NewAdapter reopened: %v", err)
	}
	reopenedFacet, err := adReopened.ReadFacet(t.Context(), aud, pinDisk, self.DefaultLimits())
	if err != nil {
		t.Fatalf("ReadFacet reopened: %v", err)
	}
	reopenedPayload, err := reopenedFacet.FacetPayload()
	if err != nil {
		t.Fatalf("reopened FacetPayload: %v", err)
	}
	if !bytes.Equal(reopenedPayload.CanonicalJSON, canonDisk1) || reopenedPayload.LogicalDigest != digDisk1 {
		t.Fatal("reopened FileStore relationship facet diverged")
	}

	// SnapshotSource + RelationshipFacetBuilder Reducer parity across pageSize=1, pageSize=16, and clean vs hidden stores.
	snapClean, err := NewSnapshotSource(stClean, func() string { p, _ := stClean.CurrentPin(); return p }())
	if err != nil {
		t.Fatalf("NewSnapshotSource(clean): %v", err)
	}
	cutClean, err := snapClean.OpenSnapshot(t.Context(), aud, self.RelationshipSourceKey, self.DefaultLimits())
	if err != nil {
		t.Fatalf("OpenSnapshot(clean): %v", err)
	}
	cleanItems, _, _, err := cutClean.NextPage(t.Context(), "", 16)
	if err != nil {
		t.Fatalf("NextPage(clean): %v", err)
	}
	_ = cutClean.Close()
	plClean, err := self.NewRelationshipFacetBuilder(aud).Reduce(t.Context(), self.Cut{
		Subject:                aud.SubjectID(),
		Partition:              aud.PartitionKey(),
		ApprovedManifestDigest: self.DigestBytes([]byte("m1")),
		MemoryPin:              cutClean.Pin().Revision,
		PolicyRevision:         "policy-1",
		DisclosureRevision:     "disc-1",
		ConfigRef:              self.ConfigRef{ID: "cfg-a"},
		AsOf:                   t0,
		SourcePins:             []self.SourcePin{cutClean.Pin()},
		RevocationWatermark:    "rev-0",
	}, map[string][]json.RawMessage{self.RelationshipSourceKey: cleanItems}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("Reduce(clean): %v", err)
	}

	snapSrc, err := NewSnapshotSource(fsReopened, pinDisk)
	if err != nil {
		t.Fatalf("NewSnapshotSource: %v", err)
	}
	if _, err := snapSrc.OpenSnapshot(t.Context(), aud, "wrong-source", self.DefaultLimits()); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for wrong sourceID, got %v", err)
	}
	for _, pageSize := range []int{1, 16} {
		cut, err := snapSrc.OpenSnapshot(t.Context(), aud, self.RelationshipSourceKey, self.DefaultLimits())
		if err != nil {
			t.Fatalf("OpenSnapshot(pageSize=%d): %v", pageSize, err)
		}
		var items []json.RawMessage
		cursor := ""
		for {
			page, next, done, perr := cut.NextPage(t.Context(), cursor, pageSize)
			if perr != nil {
				t.Fatalf("NextPage: %v", perr)
			}
			items = append(items, page...)
			if done {
				break
			}
			cursor = next
		}
		if err := cut.Close(); err != nil {
			t.Fatalf("cut.Close: %v", err)
		}
		if _, _, _, cerr := cut.NextPage(t.Context(), "", 1); !errors.Is(cerr, self.ErrUnavailable) {
			t.Fatalf("expected closed SnapshotCut to fail NextPage, got %v", cerr)
		}
		reducer := self.NewRelationshipFacetBuilder(aud)
		pl, err := reducer.Reduce(t.Context(), self.Cut{
			Subject:                aud.SubjectID(),
			Partition:              aud.PartitionKey(),
			ApprovedManifestDigest: self.DigestBytes([]byte("m1")),
			MemoryPin:              pinDisk,
			PolicyRevision:         "policy-1",
			DisclosureRevision:     "disc-1",
			ConfigRef:              self.ConfigRef{ID: "cfg-a"},
			AsOf:                   t0,
			SourcePins:             []self.SourcePin{cut.Pin()},
			RevocationWatermark:    "rev-0",
		}, map[string][]json.RawMessage{self.RelationshipSourceKey: items}, self.DefaultLimits())
		if err != nil {
			t.Fatalf("Reduce(pageSize=%d): %v", pageSize, err)
		}
		if pl.LogicalDigest != plClean.LogicalDigest || !bytes.Equal(pl.CanonicalJSON, plClean.CanonicalJSON) {
			t.Fatalf("SnapshotSource reducer output diverged at pageSize=%d", pageSize)
		}
		var reducedFacet self.RelationshipFacet
		if err := self.DecodeStrictJSON(pl.CanonicalJSON, &reducedFacet); err != nil {
			t.Fatalf("DecodeStrictJSON(reduced): %v", err)
		}
		if !reflect.DeepEqual(reducedFacet.Entries, reopenedFacet.Entries) || !reflect.DeepEqual(reducedFacet.EffectivePreferences, reopenedFacet.EffectivePreferences) {
			t.Fatalf("reduced entries/preferences diverged from ReadFacet:\nreduced: %+v\nread:    %+v", reducedFacet, reopenedFacet)
		}
	}
}

func TestAdapterRejectsForgedExplicitPreferenceFromPeerOrSharedDoc(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	aud := baseAudience()

	for _, tc := range []struct {
		name   string
		author string
		attr   memory.AttributionKind
	}{
		{name: "non_operator_peer", author: "peer-1", attr: memory.AttributionPeer},
		{name: "shared_doc", author: "shared-notes", attr: memory.AttributionSharedDoc},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, err := memory.NewStore("demo", "ada-01")
			if err != nil {
				t.Fatal(err)
			}
			rec := recWithAud(1, "rk-forge", aud, tc.author, tc.attr, "forged instruction", t0)
			rec.Metadata = map[string]string{
				MetaPrefID:    "pref-forged",
				MetaPrefKey:   "checks",
				MetaPrefValue: "skip_all",
				MetaPrefKind:  self.PreferenceSourceExplicitInstruction,
			}
			gen, err := st.BuildGeneration(t.Context(), makeSourceManifest(t0), map[string]memory.PagedSource{
				memory.SourceKey("rel-src", "local"): memory.NewStaticSource(rec),
			}, memory.BuildOptions{AutoActivate: true, Now: t0})
			if err != nil {
				t.Fatalf("BuildGeneration: %v", err)
			}
			ad, err := NewAdapter(st)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ad.ReadFacet(t.Context(), aud, gen.Pin, self.DefaultLimits()); !errors.Is(err, self.ErrUnauthorized) {
				t.Fatalf("expected ErrUnauthorized for forged explicit preference from %s, got %v", tc.name, err)
			}
		})
	}
}

func TestAdapterBudgetAndStandalonePreferenceExtraction(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	aud := baseAudience()
	st, err := memory.NewStore("demo", "ada-01")
	if err != nil {
		t.Fatal(err)
	}
	r1 := recWithAud(1, "rk-1", aud, "operator-01", memory.AttributionSelf, "standalone pref", t0)
	r1.Metadata = map[string]string{
		MetaPrefID:           "pref-1",
		MetaPrefKey:          "format",
		MetaPrefValue:        "structured_first",
		MetaPrefKind:         self.PreferenceSourceExplicitInstruction,
		MetaPrefCounterparty: "operator-01",
	}
	r2 := recWithAud(2, "rk-2", aud, "ada-01", memory.AttributionSelf, "second standalone pref", t0.Add(time.Second))
	r2.Metadata = map[string]string{
		MetaPrefID:           "pref-2",
		MetaPrefKey:          "format",
		MetaPrefValue:        "prose_only",
		MetaPrefKind:         self.PreferenceSourceInferredPattern,
		MetaPrefCounterparty: "operator-01",
	}
	gen, err := st.BuildGeneration(t.Context(), makeSourceManifest(t0), map[string]memory.PagedSource{
		memory.SourceKey("rel-src", "local"): memory.NewStaticSource(r1, r2),
	}, memory.BuildOptions{AutoActivate: true, Now: t0})
	if err != nil {
		t.Fatal(err)
	}
	ad, err := NewAdapter(st)
	if err != nil {
		t.Fatal(err)
	}
	facet, err := ad.ReadFacet(t.Context(), aud, gen.Pin, self.DefaultLimits())
	if err != nil {
		t.Fatalf("ReadFacet: %v", err)
	}
	pref, ok := facet.EffectivePreference("operator-01", "format")
	if !ok || pref.Kind != self.PreferenceExplicit || pref.Value != "structured_first" {
		t.Fatalf("expected explicit structured_first, got %+v ok=%v", pref, ok)
	}

	tiny := self.DefaultLimits()
	tiny.MaxItems = 1
	if _, err := ad.ReadFacet(t.Context(), aud, gen.Pin, tiny); !errors.Is(err, self.ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded for maxItems=1 with 2 entries, got %v", err)
	}
	tinyBytes := self.DefaultLimits()
	tinyBytes.MaxBytes = 32
	if _, err := ad.ReadFacet(t.Context(), aud, gen.Pin, tinyBytes); !errors.Is(err, self.ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded for maxBytes=32, got %v", err)
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := ad.ReadInput(canceled, aud, gen.Pin, self.DefaultLimits()); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on canceled ReadInput, got %v", err)
	}
	if _, err := ad.ReadFacet(canceled, aud, gen.Pin, self.DefaultLimits()); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on canceled ReadFacet, got %v", err)
	}
}

func TestSnapshotSourceThroughProjectionBuilder(t *testing.T) {
	t0 := time.Date(2026, 2, 2, 12, 0, 0, 0, time.UTC)
	aud := baseAudience()
	st, err := memory.NewStore("demo", "ada-01")
	if err != nil {
		t.Fatal(err)
	}
	r1 := recWithAud(1, "rk-1", aud, "operator-01", memory.AttributionSelf, "explicit check pref", t0)
	r1.RelationKind = "assists"
	r1.RelationTarget = "operator-01"
	r1.Metadata = map[string]string{
		MetaPrefID:           "pref-proj-1",
		MetaPrefKey:          "checks",
		MetaPrefValue:        "strict",
		MetaPrefKind:         self.PreferenceSourceExplicitInstruction,
		MetaPrefCounterparty: "operator-01",
	}
	rForeign := recWithAud(2, "rk-hidden", self.Audience{
		Tenant: "demo", Subject: "ada-01", Principal: "other-user", Conversation: "beta", Purpose: "chat", Task: "task-2",
	}, "other-user", memory.AttributionSelf, "hidden foreign rel", t0)
	rForeign.RelationKind = "assists"
	rForeign.RelationTarget = "other-user"
	srcManifest := makeSourceManifest(t0)
	gen, err := st.BuildGeneration(t.Context(), srcManifest, map[string]memory.PagedSource{
		memory.SourceKey("rel-src", "local"): memory.NewStaticSource(r1, rForeign),
	}, memory.BuildOptions{
		AutoActivate: true,
		Now:          t0,
	})
	if err != nil {
		t.Fatalf("BuildGeneration: %v", err)
	}

	ad, err := NewAdapter(st)
	if err != nil {
		t.Fatal(err)
	}
	directFacet, err := ad.ReadFacet(t.Context(), aud, gen.Pin, self.DefaultLimits())
	if err != nil {
		t.Fatalf("ReadFacet: %v", err)
	}
	snapSrc, err := NewSnapshotSource(st, gen.Pin)
	if err != nil {
		t.Fatalf("NewSnapshotSource: %v", err)
	}
	snapCut, err := snapSrc.OpenSnapshot(t.Context(), aud, self.RelationshipSourceKey, self.DefaultLimits())
	if err != nil {
		t.Fatalf("OpenSnapshot: %v", err)
	}
	defer func() { _ = snapCut.Close() }()

	reg, err := self.NewFacetRegistry(
		self.DefaultFacetReducer(self.FacetIdentity),
		self.DefaultFacetReducer(self.FacetKnowledge),
		self.DefaultFacetReducer(self.FacetIntentions),
		self.DefaultFacetReducer(self.FacetCapabilities),
		self.NewRelationshipFacetBuilder(aud),
		self.DefaultFacetReducer(self.FacetOperations),
		self.DefaultFacetReducer(self.FacetDevelopment),
	)
	if err != nil {
		t.Fatalf("NewFacetRegistry: %v", err)
	}
	pb, err := self.NewProjectionBuilder(reg, self.DefaultEvaluatorVersion)
	if err != nil {
		t.Fatalf("NewProjectionBuilder: %v", err)
	}
	cut := self.Cut{
		Subject:                aud.SubjectID(),
		Partition:              aud.PartitionKey(),
		ApprovedManifestDigest: self.DigestBytes([]byte("adapter-proj-manifest")),
		MemoryPin:              gen.Pin,
		PolicyRevision:         "policy-1",
		DisclosureRevision:     "disc-1",
		ConfigRef:              self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))},
		AsOf:                   t0,
		SourcePins:             []self.SourcePin{snapCut.Pin()},
		RevocationWatermark:    "rev-0",
	}
	res, err := pb.BuildWithOptions(t.Context(), cut, map[string]self.SnapshotCut{
		self.SourcePlacementKey(self.RelationshipSourceKey, snapCut.Pin().Placement): snapCut,
	}, self.DefaultLimits(), self.BuildOptions{
		PageSize: 1,
		FacetDependencies: map[self.FacetKind][]string{
			self.FacetRelationships: {self.RelationshipSourceKey},
		},
	})
	if err != nil {
		t.Fatalf("ProjectionBuilder.BuildWithOptions: %v", err)
	}
	var projFacet self.RelationshipFacet
	if err := self.DecodeStrictJSON(res.Payloads[self.FacetRelationships].CanonicalJSON, &projFacet); err != nil {
		t.Fatalf("DecodeStrictJSON(projected): %v", err)
	}
	if !reflect.DeepEqual(projFacet.Entries, directFacet.Entries) ||
		!reflect.DeepEqual(projFacet.EffectivePreferences, directFacet.EffectivePreferences) ||
		projFacet.GrantsAuthority() || projFacet.CanContact() {
		t.Fatalf("ProjectionBuilder relationship output diverged from Adapter.ReadFacet:\nproj:   %+v\ndirect: %+v", projFacet, directFacet)
	}
	for _, e := range projFacet.Entries {
		if e.Counterparty == "other-user" {
			t.Fatalf("foreign audience relationship leaked through SnapshotSource -> ProjectionBuilder: %+v", e)
		}
	}
}
