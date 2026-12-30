package adacli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/ada/self"
)

type cliMemStore struct {
	mu      sync.RWMutex
	heads   map[string]self.HeadValue
	gens    map[string]self.Generation
	objects map[self.Digest][]byte
	revs    map[string][]self.RevocationRecord
	wm      map[string]string
}

func newCLIMemStore() *cliMemStore {
	return &cliMemStore{
		heads:   make(map[string]self.HeadValue),
		gens:    make(map[string]self.Generation),
		objects: make(map[self.Digest][]byte),
		revs:    make(map[string][]self.RevocationRecord),
		wm:      make(map[string]string),
	}
}

func (s *cliMemStore) LoadHeadGeneration(_ context.Context, _ self.Subject, pk string) (self.HeadValue, self.Generation, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	h, ok := s.heads[pk]
	if !ok {
		return self.HeadValue{}, self.Generation{}, false, nil
	}
	return h, s.gens[pk+"/"+h.GenerationID], true, nil
}

func (s *cliMemStore) LoadGeneration(_ context.Context, _ self.Subject, pk, genID string) (self.Generation, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	g, ok := s.gens[pk+"/"+genID]
	if !ok {
		return self.Generation{}, self.ErrNotFound
	}
	return g, nil
}

func (s *cliMemStore) LoadObject(_ context.Context, _ self.Subject, _ string, dig self.Digest) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	raw, ok := s.objects[dig]
	if !ok {
		return nil, self.ErrNotFound
	}
	return slices.Clone(raw), nil
}

func (s *cliMemStore) PutRevocation(_ context.Context, rec self.RevocationRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.revs[rec.Partition] = append(s.revs[rec.Partition], rec)
	return nil
}

func (s *cliMemStore) ListRevocations(_ context.Context, _ self.Subject, pk string) ([]self.RevocationRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.revs[pk]), nil
}

func (s *cliMemStore) RevocationWatermark(_ context.Context, _ self.Subject, pk string) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.wm[pk], nil
}

func (s *cliMemStore) snapshotDigest(t *testing.T) string {
	t.Helper()
	s.mu.RLock()
	defer s.mu.RUnlock()
	raw, err := self.CanonicalJSON(map[string]any{
		"heads": len(s.heads), "gens": len(s.gens), "objects": len(s.objects), "revs": len(s.revs), "wm": s.wm,
	})
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func cliNow() time.Time { return time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC) }

func cliRef(id, rev, pk string) self.Ref {
	return self.Ref{ID: id, Revision: rev, Digest: self.DigestBytes([]byte(id + "@" + rev + "@" + pk)), ScopeRef: pk}
}

func cliMakeClaim(aud self.Audience, id, rev, pred, val string, sup *self.Ref) self.Claim {
	return self.Claim{
		Schema: self.SchemaVersion, ID: id, Revision: rev, Subject: aud.SubjectID(),
		Predicate: pred, TypedValue: json.RawMessage(val), ScopeRef: aud.PartitionKey(),
		Origin: self.OriginObserved, Finding: self.FindingSupported, Currency: self.CurrencyCurrent,
		ValidFrom: cliNow().Add(-time.Minute), Supporting: []self.Ref{}, Contrary: []self.Ref{},
		DependsOn: []self.Ref{}, Supersedes: sup, Coverage: self.CoverageComplete,
	}
}

func cliCap(name, model string, srcs []string, comp string, lims []self.LimitationEntry, fbs []self.FallbackOption) self.CapabilityEntry {
	rd := self.NewCapabilityReading(name, cliNow())
	rd.Availability, rd.Competence, rd.Affordability, rd.Fit = "available", comp, "affordable", "appropriate"
	prof := self.CompetenceProfile{
		Schema: self.SchemaVersion,
		Key: self.CompetenceKey{
			Capability: name, WorkloadDefinition: "wl-1", ModelProfile: model,
			PolicyProfile: "policy-1", ToolProfile: "tools-1", Environment: "env-1",
			EvaluationMethod: "eval-1", Population: "pop-1",
		},
		Counts:         self.CompetenceCounts{Unit: "trials", Eligible: 10, Pass: 9, Fail: 1},
		SamplingWindow: "w-1", Provenance: "test", ObservedAt: cliNow(),
		Limitations: []string{}, Fallbacks: []string{}, EvidenceRefs: []self.Ref{},
	}
	rd.Profile = &prof
	return self.CapabilityEntry{
		Capability: name, Reading: rd,
		AvailabilityStatus:  self.AvailabilityStatus{Capability: name, Availability: "available", Reason: "ok"},
		AffordabilityStatus: self.AffordabilityStatus{Capability: name, Affordability: "affordable", Reason: "ok"},
		FitStatus:           self.FitStatus{Capability: name, Fit: "appropriate", HasObservation: true, Appropriate: true, ModelProfile: model, Reason: "ok"},
		HistoricalProfiles:  []self.CompetenceProfile{prof}, SourceIDs: slices.Clone(srcs),
		UnkeyedAggregates: []self.UnkeyedAggregate{}, RateSummaries: []self.CompetenceRateSummary{},
		Compatibility: []self.CompatibilityVerdict{{Key: prof.Key, Compatible: true, StillApplicable: true, Reason: "exact", Diagnostic: string(self.CoverageComplete)}},
		Limitations:   lims, Fallbacks: fbs,
	}
}

func cliPutFacet(t *testing.T, store *cliMemStore, kind self.FacetKind, subj self.Subject, pk string, v any, deps []string) self.FacetRef {
	t.Helper()
	var body []byte
	var err error
	if v == nil {
		body = []byte(`{}`)
	} else {
		body, err = self.CanonicalJSON(v)
		if err != nil {
			t.Fatalf("facet %s json: %v", kind, err)
		}
	}
	if deps == nil {
		deps = []string{}
	}
	fp := self.FacetPayload{
		Schema: self.SchemaVersion, Kind: kind, Subject: subj, Partition: pk,
		LogicalDigest: self.DigestBytes(body), CanonicalJSON: body, InputDependencies: deps,
	}
	raw, err := self.CanonicalJSON(fp)
	if err != nil {
		t.Fatal(err)
	}
	dig := self.DigestBytes(raw)
	store.objects[dig] = raw
	return self.FacetRef{
		Schema: self.SchemaVersion, Kind: kind, LogicalDigest: fp.LogicalDigest,
		ObjectRef:         self.Ref{ID: string(kind), Revision: "r1", Digest: dig, ScopeRef: pk},
		InputDependencies: deps,
	}
}

func buildCLISelfFixture(t *testing.T, withHidden bool) (*cliMemStore, *selfCLISession, self.Ref) {
	t.Helper()
	ctx := t.Context()
	store := newCLIMemStore()
	aud := self.Audience{Tenant: "demo", Subject: "ada-01", Principal: "operator-01", Conversation: "conv-1", Purpose: "inspect", Task: "task-1"}
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	cfg := self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: self.DigestBytes([]byte("cfg-a"))}
	evPub := cliRef("ev-pub", "r1", pk)
	wm := "wm-1"
	denied := []string{}
	if withHidden {
		wm = "wm-2"
		_ = store.PutRevocation(ctx, self.RevocationRecord{Schema: self.SchemaVersion, ID: "rev-1", Subject: subj, Partition: pk, RecordID: "c-secret", Revision: 1, RevokedAt: cliNow()})
		_ = store.PutRevocation(ctx, self.RevocationRecord{Schema: self.SchemaVersion, ID: "rev-2", Subject: subj, Partition: pk, RecordID: "g-revoked", Revision: 2, RevokedAt: cliNow()})
		denied = []string{"plan-secret", "c-denied"}
	}
	store.wm[pk] = wm

	charProf := self.CharacterProfile{
		Schema: self.SchemaVersion, ID: "char-1", Version: "v1", ScopeRef: pk, ApprovedBy: "operator-01", ApprovedAt: cliNow(),
		StyleTag: "direct", Directness: "direct", Humor: "minimal", ExplanatoryDepth: "balanced", DisagreementMode: "explicit",
		Collaboration: "peer", Portable: true, AllowedStyles: []string{"direct"}, Traits: []self.CharacterTrait{},
	}
	charRef, err := charProf.CharacterRef()
	if err != nil {
		t.Fatal(err)
	}
	lin, err := self.NewLineage(subj, cliNow(), nil)
	if err != nil {
		t.Fatal(err)
	}
	idFacet := self.IdentityFacet{
		Schema: self.SchemaVersion, Subject: subj, Partition: pk, Audience: aud, Lineage: lin,
		Incarnation: self.Incarnation{Schema: self.SchemaVersion, Subject: subj, InstanceID: "i-1", Role: self.IncarnationRolePrimary, ConfigRef: cfg, StartedAt: cliNow()},
		Config:      self.CognitiveConfig{Schema: self.SchemaVersion, Ref: cfg, ModelProfile: "cfg-a", PolicyProfile: "policy-1", ToolProfile: "tools-1", Environment: "env-1"},
		Charter:     self.CharterRef{Ref: cliRef("charter-1", "r1", pk), Authority: self.ExternalHumanCharterAuthority, ApprovedAt: cliNow()},
		Character:   charRef, CharacterProfile: charProf, DevelopedHabits: []self.HabitEntry{}, Coverage: self.CoverageComplete,
	}

	cBase := cliMakeClaim(aud, "c-base", "r1", "release.state", `{"v":1}`, nil)
	cBase.Supporting = []self.Ref{evPub}
	cBaseRef, err := self.ClaimRef(cBase)
	if err != nil {
		t.Fatal(err)
	}
	cTop := cliMakeClaim(aud, "c-top", "r1", "strategy.limited", `{"v":"top"}`, nil)
	cTop.Origin = self.OriginInferred
	cTop.DependsOn = []self.Ref{cBaseRef}
	cTopRef, err := self.ClaimRef(cTop)
	if err != nil {
		t.Fatal(err)
	}
	cDisp := cliMakeClaim(aud, "c-disp", "r1", "release.state", `{"v":"maybe"}`, nil)
	cDisp.Finding = self.FindingDisputed
	cSecret := cliMakeClaim(aud, "c-secret", "r1", "release.state", `{"secret":"body-sentinel-99"}`, nil)
	cDenied := cliMakeClaim(aud, "c-denied", "r1", "release.state", `{"secret":"denied-sentinel-88"}`, nil)

	seedGen := func(gid, parent, pin, disc, genWM, comp string, seq self.Uint64Str, setHead bool, extraHidden bool) {
		claims := []self.Claim{cBase, cTop, cDisp}
		if extraHidden {
			claims = append(claims, cSecret, cDenied)
		}
		det := cliCap("det-parse", "cfg-a", []string{"local"}, "capable", nil, nil)
		det.Reading.Profile.Key.EvaluationMethod = "deterministic"
		det.Reading.Profile.Key.IrrelevantDimensions = []string{"modelProfile"}
		det.HistoricalProfiles[0].Key = det.Reading.Profile.Key
		det.Compatibility[0].Key = det.Reading.Profile.Key

		capF := self.CapabilityFacet{
			Schema: self.SchemaVersion, Domain: self.DomainCapabilitiesFacet, Subject: subj, Partition: pk,
			PolicyRevision: "policy-1", ConfigRef: cfg,
			Context: self.ApplicabilityContext{ModelProfile: "cfg-a", MethodIrrelevance: map[string][]string{"deterministic": {"modelProfile"}}},
			AsOf:    cliNow(),
			Entries: []self.CapabilityEntry{
				cliCap("remote-exec", "cfg-a", []string{"runner"}, comp,
					[]self.LimitationEntry{{ID: "lim-1", Capability: "remote-exec", Severity: "advisory", Reason: "cold start", ObservedAt: cliNow(), EvidenceRefs: []self.Ref{evPub}}},
					[]self.FallbackOption{{ID: "fb-1", ForCapability: "remote-exec", FallbackCapability: "local-exec", Condition: "down", Priority: 1, Deterministic: true, RequiredComponents: []string{"local-exec"}}},
				),
				cliCap("local-exec", "cfg-b", []string{"local"}, "capable", nil, nil),
				cliCap("mem-recall", "cfg-b", []string{"memoria"}, "capable", nil, nil),
				det,
			},
			Dependencies: []self.CapabilityDependency{{DependentID: "plan-1", Requires: []string{"remote-exec"}}},
			Coverage:     []self.SourceCoverage{{SourceID: "builds", Facet: self.FacetCapabilities, Required: true, Status: self.CoverageComplete}},
			Conflicts:    []self.Conflict{},
		}
		obj := self.IntentionEntry{
			Objective: self.Objective{
				Schema: self.SchemaVersion, ID: "obj-1", Kind: self.ObjectiveAssigned, Reason: "verify",
				PrioritySource: "owner", OwnerRefs: []self.Ref{cliRef("own-1", "r1", pk)},
				PlanLinks: []string{"plan-1"}, TaskLinks: []string{"task-1"}, ScopeRef: pk,
			},
			Origin: self.OriginObserved, Owed: true, DutyStatus: "open", Links: []self.SourceNativeLink{},
		}
		if extraHidden {
			obj.Links = append(obj.Links, self.SourceNativeLink{Role: "nectere_task", NativeID: "nt-sibling-77", Status: self.LinkStatusLinked})
			obj.Objective.PlanLinks = append(obj.Objective.PlanLinks, "plan-secret")
		}
		intF := self.IntentionFacet{
			Schema: self.SchemaVersion, Subject: subj, Partition: pk, ConfigRef: cfg,
			Objectives: []self.IntentionEntry{obj}, ObservedAt: cliNow(),
			Coverage: []self.SourceCoverage{{SourceID: "intentions", Facet: self.FacetIntentions, Required: true, Status: self.CoverageComplete}},
		}
		kF := self.KnowledgeFacet{
			Schema: self.SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1", ConfigRef: cfg, AsOf: cliNow(),
			Claims: claims, Edges: []self.ClaimEdge{},
			Conflicts: []self.Conflict{{ID: "cf-1", Kind: "evidential", SourceID: "builds", Facet: self.FacetKnowledge, Refs: []self.Ref{cBaseRef}, Reason: "variance"}},
			Coverage:  []self.SourceCoverage{{SourceID: "builds", Facet: self.FacetKnowledge, Required: true, Status: self.CoverageComplete}},
		}
		facetVals := map[self.FacetKind]struct {
			v    any
			deps []string
		}{
			self.FacetIdentity:     {idFacet, []string{"builds"}},
			self.FacetKnowledge:    {kF, []string{"builds"}},
			self.FacetIntentions:   {intF, []string{"intentions"}},
			self.FacetCapabilities: {capF, []string{"builds"}},
		}
		var refs [self.FacetCount]self.FacetRef
		for i, k := range self.AllFacetKinds() {
			fv := facetVals[k]
			refs[i] = cliPutFacet(t, store, k, subj, pk, fv.v, fv.deps)
		}
		idxRaw := []byte(`{"entries":[]}`)
		idxDig := self.DigestBytes(idxRaw)
		store.objects[idxDig] = idxRaw
		gen := self.Generation{
			Schema: self.SchemaVersion, GenerationID: gid, Sequence: seq, ParentID: parent, Subject: subj, Partition: pk,
			LogicalDigest: self.DigestBytes([]byte(gid + ":" + pin + ":" + disc)),
			Cut: self.Cut{
				Subject: subj, Partition: pk, ApprovedManifestDigest: self.DigestBytes([]byte("manifest-1")),
				AsOf: cliNow(), MemoryPin: pin, PolicyRevision: "policy-1", DisclosureRevision: disc,
				RevocationWatermark: genWM, ConfigRef: cfg,
				SourcePins: []self.SourcePin{{
					SourceID: "builds", Placement: "seat-a", Lineage: "lin-1", Role: "primary",
					Schema: "v1", Boundary: "b1", Revision: "r1", Digest: self.DigestBytes([]byte("builds")),
					Required: true, Coverage: self.CoverageComplete,
				}},
			},
			Facets: refs, Coverage: []self.SourceCoverage{{SourceID: "builds", Facet: self.FacetKnowledge, Required: true, Status: self.CoverageComplete}},
			Conflicts: []self.Conflict{}, SourceIndexRef: self.Ref{ID: "idx-" + gid, Revision: "r1", Digest: idxDig, ScopeRef: pk},
			EvaluatorVersion: "eval-1", PublicationOperation: "op-" + gid,
		}
		if err := gen.Validate(); err != nil {
			t.Fatalf("gen %s validate: %v", gid, err)
		}
		store.gens[pk+"/"+gid] = gen
		if setHead {
			store.heads[pk] = self.HeadValue{
				Schema: self.SchemaVersion, Subject: subj, Partition: pk,
				GenerationID: gid, Sequence: seq, LogicalDigest: gen.LogicalDigest,
				OwnerEpoch: 1, PublicationOperation: gen.PublicationOperation, ParentID: parent,
			}
		}
	}
	seedGen("g-1", "", "pin-1", "disc-1", "wm-1", "unknown", 1, false, withHidden)
	seedGen("g-2", "g-1", "pin-2", "disc-2", wm, "capable", 2, true, withHidden)
	if withHidden {
		seedGen("g-revoked", "g-1", "pin-3", "disc-2", wm, "capable", 3, false, true)
	}

	host := self.HostState{
		Schema: self.SchemaVersion, Subject: subj,
		Incarnation: self.Incarnation{Schema: self.SchemaVersion, Subject: subj, InstanceID: "i-1", Role: self.IncarnationRolePrimary, ConfigRef: cfg, StartedAt: cliNow()},
		ConfigRef:   cfg, PolicyRevision: "policy-1", DisclosureRevision: "disc-2", RevocationWatermark: wm,
		HostStateRevision: "hs-2", ObservedAt: cliNow(),
		ActiveStudies:   []self.StudySummary{},
		ExternalSources: []self.ExternalOpSummary{},
		HistoricDisclosure: &self.HistoricDisclosureValidation{
			ValidatedForDisclosureRevision: "disc-2", ValidatedForRevocationWatermark: wm, DeniedRefs: denied,
		},
	}
	ledger := self.LiveLedgerSnapshot{
		Schema: self.SchemaVersion, Audience: aud, Checkpoint: "L2", HostStateRevision: "hs-2", CapturedAt: cliNow(),
		Holds: []string{}, Vetoes: []string{}, Operations: []self.OperationRef{},
		OpenDuties: []self.DutyRef{{ID: "duty-1", Task: "task-1", Target: "deploy", Owner: "operator-01", Status: "open", ScopeRef: pk}},
	}
	var mu sync.Mutex
	reader, err := self.NewSelfReader(self.ReaderConfig{
		Flags:       self.FeatureFlags{Enabled: true, DevelopmentReader: false},
		Generations: store, Revocations: store, LedgerIsolated: true, Clock: cliNow,
		AdmissionGuard: func(_ context.Context, _ self.Audience, fn func() error) error {
			mu.Lock()
			defer mu.Unlock()
			return fn()
		},
		LiveHostState: func(context.Context, self.Audience) (self.HostState, error) { return host.Clone(), nil },
		LiveLedger: func(context.Context, self.Audience) (self.LiveLedgerSnapshot, bool, error) {
			return ledger.Clone(), true, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	exp, err := self.NewSelfExplainer(self.ExplainerConfig{
		Reader: reader,
		EvidenceByRef: map[self.Ref]self.EvidenceRef{
			evPub: {Owner: "builds", RecordID: "ev-pub", Revision: "r1", Digest: evPub.Digest, Attribution: "independent", OccurredAt: cliNow(), ScopeRef: pk, LabelRefs: []string{"public"}},
		},
		Questions: []self.Question{{
			Schema: self.SchemaVersion, ID: "q-1", Audience: aud, ObjectiveRef: cliRef("obj-1", "r1", pk),
			Topic: "remote risk", TriggerRef: cliRef("remote-exec", "r1", pk), Dependencies: []self.Ref{evPub},
			ResolutionMethod: "check", NextReviewCondition: "on change", Status: "open",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	lim := self.DefaultLimits()
	lim.MaxBytes = self.MaxReadingBytes
	lim.MaxItems = 256
	bind := self.ReadingBinding{
		Audience: aud, Profile: self.ReadingProfileInvestigation, GenerationID: "g-2", MemoryPin: "pin-2",
		PolicyRevision: "policy-1", DisclosureRevision: "disc-2", RevocationWatermark: wm,
		LedgerCheckpoint: "L2", CurrentConfigRef: cfg, HostStateRevision: "hs-2",
		ValidUntil: cliNow().Add(time.Hour), Limits: lim,
	}
	return store, &selfCLISession{Reader: reader, Explainer: exp, Binding: bind, Ledger: ledger, LedgerIsolated: true, Limits: lim}, cTopRef
}

func TestSelfCLIDarkByDefaultAndValidation(t *testing.T) {
	ctx := t.Context()
	openCalls := 0
	var opts selfCLIOptions
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	bindSelfFlags(fs, &opts)
	if opts.EnableSelf {
		t.Fatal("EnableSelf must default to false")
	}
	opts.Open = func(context.Context) (*selfCLISession, error) {
		openCalls++
		return nil, errors.New("must not be called while dark")
	}
	for _, args := range [][]string{
		nil, {"identity"}, {"capabilities"}, {"commitments"}, {"limitations"}, {"questions"}, {"development"},
		{"why", "c-top"}, {"explain", "c-top"}, {"diff", "g-1", "g-2"}, {"history", "--capability", "remote-exec"},
		{"coverage"}, {"conflicts"}, {"simulate", "--without-model", "cfg-a"}, {"--json", "identity"},
	} {
		var buf bytes.Buffer
		err := runSelfArgs(ctx, &buf, opts, args)
		if err == nil || !errors.Is(err, self.ErrUnavailable) || buf.Len() != 0 {
			t.Fatalf("dark args %v: err=%v out=%q", args, err, buf.String())
		}
	}
	if openCalls != 0 {
		t.Fatalf("Open called %d times while dark", openCalls)
	}

	// Enabled without Open fails closed; bad flags (including principal spoofing) and bad args fail without opening.
	for _, bad := range [][]string{
		{"--enable-self", "--principal", "other"},
		{"--enable-self", "--tenant", "other"},
		{"--enable-self", "--subject", "other"},
		{"--enable-self", "bogus"},
		{"--enable-self", "why"},
		{"--enable-self", "explain"},
		{"--enable-self", "explain", "c-top", "--revision", "r1"},
		{"--enable-self", "diff", "g-1"},
		{"--enable-self", "history"},
		{"--enable-self", "simulate"},
		{"--enable-self", "coverage", "--gen", "g-1", "--gen", "g-2"},
		{"--enable-self", "identity", "--capability", "x"},
	} {
		var buf bytes.Buffer
		if err := runSelfArgs(ctx, &buf, opts, bad); err == nil || buf.Len() != 0 {
			t.Fatalf("expected error for %v, got err=%v out=%q", bad, err, buf.String())
		}
	}
	if openCalls != 0 {
		t.Fatalf("Open called %d times on invalid args", openCalls)
	}
	var buf bytes.Buffer
	if err := runSelfArgs(ctx, &buf, selfCLIOptions{EnableSelf: true}, []string{"identity"}); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable when Open==nil, got %v", err)
	}
}

func TestSelfCLIAllSubcommandsParityAndC10C14E(t *testing.T) {
	ctx := t.Context()
	storeClean, sessClean, topRef := buildCLISelfFixture(t, false)
	storeHidden, sessHidden, _ := buildCLISelfFixture(t, true)
	snapCleanBefore := storeClean.snapshotDigest(t)
	snapHiddenBefore := storeHidden.snapshotDigest(t)
	// Also verify an untouched temp directory (simulating state dir) receives zero writes.
	dir := t.TempDir()
	marker := filepath.Join(dir, "state.txt")
	if err := os.WriteFile(marker, []byte("immutable"), 0o600); err != nil {
		t.Fatal(err)
	}
	dirBefore := hashDir(t, dir)

	mkOpts := func(s *selfCLISession) selfCLIOptions {
		return selfCLIOptions{Open: func(context.Context) (*selfCLISession, error) { return s, nil }}
	}
	cases := []struct {
		name string
		args []string
		want []string
	}{
		{"self", []string{}, []string{"permission: recheck_required", "commitments: consult current ledger"}},
		{"identity", []string{"identity"}, []string{"command: identity", "char-1"}},
		{"capabilities", []string{"capabilities"}, []string{"remote-exec", "recheck_required"}},
		{"commitments", []string{"commitments"}, []string{"obj-1", "commitments: consult current ledger"}},
		{"limitations", []string{"limitations"}, []string{"lim-1", "strategy.limited"}},
		{"questions", []string{"questions"}, []string{"q-1", "remote risk"}},
		{"development", []string{"development"}, []string{"status=unavailable", "development reader disabled"}},
		{"why", []string{"why", "c-top"}, []string{"kind=claim", "c-base"}},
		{"explain", []string{"explain", "c-top"}, []string{"claim: c-top@r1", "c-base@r1"}},
		{"explain_ref", []string{"explain", "c-top", "--revision", topRef.Revision, "--digest", string(topRef.Digest)}, []string{"claim: c-top@r1"}},
		{"diff", []string{"diff", "g-1", "g-2"}, []string{"diff: g-1 -> g-2", "live permissions: not part of this comparison"}},
		{"history", []string{"history", "--capability", "remote-exec"}, []string{"g-2", "g-1", "remote-exec"}},
		{"coverage", []string{"coverage"}, []string{"development", "unavailable"}},
		{"conflicts", []string{"conflicts"}, []string{"cf-1", "c-disp"}},
		{"sim_cap", []string{"simulate", "--without-capability", "remote-exec"}, []string{"headWrites=0", "local-exec", "plan-1", "q-1", "duty-1"}},
		{"sim_model", []string{"simulate", "--without-model", "cfg-a"}, []string{"headWrites=0", "det-parse", "local-exec"}},
		{"sim_source", []string{"simulate", "--without-source", "memoria"}, []string{"headWrites=0", "unavailable: mem-recall"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			jArgs := append([]string{"--enable-self", "--json"}, tc.args...)
			hArgs := append(slices.Clone(tc.args), "--enable-self")
			var j1, j2, h1, h2 bytes.Buffer
			if err := runSelfArgs(ctx, &j1, mkOpts(sessClean), jArgs); err != nil {
				t.Fatalf("clean json: %v", err)
			}
			if err := runSelfArgs(ctx, &j2, mkOpts(sessClean), jArgs); err != nil {
				t.Fatalf("clean json repeat: %v", err)
			}
			if !bytes.Equal(j1.Bytes(), j2.Bytes()) {
				t.Fatalf("non-deterministic JSON:\n%s\nvs\n%s", j1.String(), j2.String())
			}
			if err := runSelfArgs(ctx, &h1, mkOpts(sessClean), hArgs); err != nil {
				t.Fatalf("clean human: %v", err)
			}
			if err := runSelfArgs(ctx, &h2, mkOpts(sessHidden), hArgs); err != nil {
				t.Fatalf("hidden human: %v", err)
			}
			var decoded selfCLIOutput
			if err := self.DecodeStrictJSON(bytes.TrimSpace(j1.Bytes()), &decoded); err != nil {
				t.Fatalf("DecodeStrictJSON: %v\nraw=%s", err, j1.String())
			}
			if recanon, err := self.CanonicalJSON(decoded); err != nil || !bytes.Equal(recanon, bytes.TrimSpace(j1.Bytes())) {
				t.Fatalf("CanonicalJSON round-trip mismatch: err=%v\ngot=%s\nwant=%s", err, recanon, j1.String())
			}
			if got := renderSelfHuman(decoded); got != h1.String() {
				t.Fatalf("human output diverged from JSON struct:\nrendered=%s\ncli=%s", got, h1.String())
			}
			// Compare hidden vs clean after normalizing only the watermark string (wm-2 vs wm-1).
			var jh bytes.Buffer
			if err := runSelfArgs(ctx, &jh, mkOpts(sessHidden), jArgs); err != nil {
				t.Fatalf("hidden json: %v", err)
			}
			for _, secret := range []string{"c-secret", "body-sentinel-99", "c-denied", "denied-sentinel-88", "nt-sibling-77", "plan-secret", "g-revoked"} {
				if bytes.Contains(jh.Bytes(), []byte(secret)) || bytes.Contains(h2.Bytes(), []byte(secret)) {
					t.Fatalf("leaked protected secret %q", secret)
				}
			}
			norm := func(b []byte) []byte { return bytes.ReplaceAll(b, []byte("wm-2"), []byte("wm-1")) }
			if !bytes.Equal(j1.Bytes(), norm(jh.Bytes())) {
				t.Fatalf("C10 paired JSON mismatch:\nclean=%s\nhidden=%s", j1.String(), jh.String())
			}
			if !bytes.Equal(h1.Bytes(), norm(h2.Bytes())) {
				t.Fatalf("C10 paired human mismatch:\nclean=%s\nhidden=%s", h1.String(), h2.String())
			}
			for _, w := range tc.want {
				if !strings.Contains(h1.String(), w) {
					t.Fatalf("human output missing %q:\n%s", w, h1.String())
				}
			}
			if tc.name == "sim_model" && (decoded.Simulate == nil || !slices.Contains(decoded.Simulate.Revalidation, "remote-exec") || !slices.Contains(decoded.Simulate.Unaffected, "det-parse") || !slices.Contains(decoded.Simulate.Unaffected, "local-exec")) {
				t.Fatalf("unexpected sim_model result: %+v", decoded.Simulate)
			}
		})
	}

	// C10 non-oracle: forbidden and nonexistent return identical errors and 0 stdout bytes.
	checkParity := func(label string, noneArgs, badArgs []string) {
		t.Helper()
		var bn, bb bytes.Buffer
		en := runSelfArgs(ctx, &bn, mkOpts(sessHidden), append([]string{"--enable-self", "--json"}, noneArgs...))
		eb := runSelfArgs(ctx, &bb, mkOpts(sessHidden), append([]string{"--enable-self", "--json"}, badArgs...))
		if en == nil || eb == nil || !errors.Is(en, self.ErrUnavailable) || en.Error() != eb.Error() || bn.Len() != 0 || bb.Len() != 0 {
			t.Fatalf("%s parity broken: none=(%v,%q) bad=(%v,%q)", label, en, bn.String(), eb, bb.String())
		}
	}
	checkParity("why", []string{"why", "absent"}, []string{"why", "c-secret"})
	checkParity("why_denied", []string{"why", "absent"}, []string{"why", "c-denied"})
	checkParity("explain", []string{"explain", "absent"}, []string{"explain", "c-secret"})
	checkParity("diff", []string{"diff", "g-999", "g-2"}, []string{"diff", "g-revoked", "g-2"})
	checkParity("history", []string{"history", "--capability", "absent"}, []string{"history", "--capability", "remote-exec", "--gen", "g-revoked"})

	if storeClean.snapshotDigest(t) != snapCleanBefore || storeHidden.snapshotDigest(t) != snapHiddenBefore || hashDir(t, dir) != dirBefore {
		t.Fatal("read-only CLI mutated store or directory")
	}

	// Existing first-wake CLI mode remains intact.
	var wakeBuf bytes.Buffer
	if err := RunCoreMode(ctx, &wakeBuf, "wake", true, ""); err != nil || wakeBuf.Len() == 0 {
		t.Fatalf("existing wake mode broken: err=%v len=%d", err, wakeBuf.Len())
	}
}

func hashDir(t *testing.T, root string) string {
	t.Helper()
	h := sha256.New()
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		h.Write([]byte(rel))
		if !d.IsDir() {
			data, rerr := os.ReadFile(p)
			if rerr != nil {
				return rerr
			}
			h.Write(data)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(h.Sum(nil))
}
