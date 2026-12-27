package self_test

import (
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada/self"
)

func testAudience() self.Audience {
	return self.Audience{
		Tenant: "demo", Subject: "ada-01", Principal: "operator-01",
		Conversation: "alpha", Purpose: "review", Task: "task-1",
	}
}

func testCut(now time.Time) self.Cut {
	aud := testAudience()
	return self.Cut{
		Subject:                aud.SubjectID(),
		Partition:              aud.PartitionKey(),
		ApprovedManifestDigest: testDigest("manifest-1"),
		MemoryPin:              "pin-1",
		PolicyRevision:         "policy-1",
		DisclosureRevision:     "disc-1",
		ConfigRef:              self.ConfigRef{ID: "cfg-a"},
		AsOf:                   now,
		SourcePins: []self.SourcePin{{
			SourceID: "builds", Placement: "main", Lineage: "lin-1",
			Role: "primary", Schema: "build/v1", Boundary: "seq:18",
			Revision: "r18", Digest: testDigest("builds-18"),
			Required: true, Coverage: self.CoverageComplete,
		}},
		RevocationWatermark: "rev-0",
	}
}

func testGeneration(now time.Time, seq self.Uint64Str, id, parent string) self.Generation {
	cut := testCut(now)
	var facets [self.FacetCount]self.FacetRef
	for i, k := range self.AllFacetKinds() {
		facets[i] = self.FacetRef{
			Kind: k, Schema: self.SchemaVersion,
			LogicalDigest:     testDigest("facet-" + string(k)),
			ObjectRef:         testRef("obj-"+string(k), "r1"),
			InputDependencies: []string{"builds"},
		}
	}
	return self.Generation{
		Schema: self.SchemaVersion, Subject: cut.Subject, Partition: cut.Partition,
		Sequence: seq, GenerationID: id, ParentID: parent,
		LogicalDigest: testDigest("gen-" + id), Cut: cut, Facets: facets,
		Coverage:         []self.SourceCoverage{{SourceID: "builds", Required: true, Status: self.CoverageComplete}},
		Conflicts:        []self.Conflict{},
		SourceIndexRef:   testRef("srcidx", "r1"),
		EvaluatorVersion: "eval-v1", PublicationOperation: "op-pub-" + id,
	}
}

func TestEnumsFeatureFlagsAndConstants(t *testing.T) {
	if self.SchemaVersion != 1 || self.ExtensionPolicy != "strict_v1_reject_unknown" {
		t.Fatal("unexpected schema version or extension policy")
	}
	if len(self.AllFacetKinds()) != 7 || len(self.AllReadingProfiles()) != 6 || len(self.AllDiagnosticCodes()) != 10 {
		t.Fatal("unexpected frozen enum cardinalities")
	}

	var zeroFlags self.FeatureFlags
	if zeroFlags.Enabled || zeroFlags.DevelopmentReader || zeroFlags.Reflection || zeroFlags.SharedStore {
		t.Fatalf("FeatureFlags zero value must be all false: %+v", zeroFlags)
	}
	if self.DefaultFeatureFlags() != zeroFlags {
		t.Fatal("DefaultFeatureFlags must equal zero value")
	}

	checkEnumRoundTrip := func(name string, vals []string, newPtr func() any) {
		t.Helper()
		seen := map[string]bool{}
		for _, v := range vals {
			if seen[v] {
				t.Fatalf("%s duplicate value %q", name, v)
			}
			seen[v] = true
			p := newPtr()
			if err := json.Unmarshal([]byte(`"`+v+`"`), p); err != nil {
				t.Fatalf("%s unmarshal %q: %v", name, v, err)
			}
			if _, err := json.Marshal(p); err != nil {
				t.Fatalf("%s marshal %q: %v", name, v, err)
			}
		}
		for _, bad := range []string{`"unknown_value"`, `""`, `123`, `null`} {
			if err := json.Unmarshal([]byte(bad), newPtr()); err == nil {
				t.Fatalf("%s accepted invalid %s", name, bad)
			}
		}
	}

	checkEnumRoundTrip("FacetKind", []string{"identity", "knowledge", "intentions", "capabilities", "relationships", "operations", "development"}, func() any { return new(self.FacetKind) })
	checkEnumRoundTrip("ReadingProfile", []string{"identity", "wake", "task", "relationship", "reflection", "investigation"}, func() any { return new(self.ReadingProfile) })
	checkEnumRoundTrip("DiagnosticCode", []string{"unknown", "unavailable", "pin_changed", "stale_owner", "conflict", "incomplete_history", "budget_exceeded", "outcome_uncertain", "corrupt", "incompatible"}, func() any { return new(self.DiagnosticCode) })
	checkEnumRoundTrip("CoverageStatus", []string{"complete", "partial", "missing", "unavailable", "revoked", "conflict", "stale"}, func() any { return new(self.CoverageStatus) })
	checkEnumRoundTrip("ProvenanceOrigin", []string{"observed", "reported", "inferred", "hypothesized"}, func() any { return new(self.ProvenanceOrigin) })
	checkEnumRoundTrip("ClaimFinding", []string{"unknown", "supported", "verified", "disputed", "refuted"}, func() any { return new(self.ClaimFinding) })
	checkEnumRoundTrip("ClaimCurrency", []string{"current", "stale", "superseded"}, func() any { return new(self.ClaimCurrency) })
	checkEnumRoundTrip("ClaimEdgeKind", []string{"dependsOn", "supersedes", "contradicts", "derivedFrom", "motivates"}, func() any { return new(self.ClaimEdgeKind) })
	checkEnumRoundTrip("ObjectiveKind", []string{"assigned", "standing", "proposed"}, func() any { return new(self.ObjectiveKind) })
	checkEnumRoundTrip("PreferenceKind", []string{"explicit", "historical", "inferred"}, func() any { return new(self.PreferenceKind) })
	checkEnumRoundTrip("DevelopmentStage", []string{"proposed", "tested", "replicated", "adopted", "withdrawn", "requires_revalidation", "inconclusive", "superseded"}, func() any { return new(self.DevelopmentStage) })

	if self.ReadingProfileIdentity.InitialTokenTarget() != 500 ||
		self.ReadingProfileWake.InitialTokenTarget() != 1500 ||
		self.ReadingProfileTask.InitialTokenTarget() != 2000 ||
		self.ReadingProfileRelationship.InitialTokenTarget() != 1000 ||
		self.ReadingProfileReflection.InitialTokenTarget() != 0 ||
		self.ReadingProfileInvestigation.InitialTokenTarget() != 0 {
		t.Fatal("unexpected profile token targets")
	}
}

func TestUint64StrDecimalAndDigest(t *testing.T) {
	for _, v := range []self.Uint64Str{0, 1, 42, self.Uint64Str(math.MaxUint64)} {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("marshal %d: %v", v, err)
		}
		if raw[0] != '"' {
			t.Fatalf("expected JSON string, got %s", raw)
		}
		var out self.Uint64Str
		if err := json.Unmarshal(raw, &out); err != nil || out != v {
			t.Fatalf("round-trip %d: out=%d err=%v", v, out, err)
		}
	}
	for _, bad := range []string{`42`, `null`, `""`, `"01"`, `"+1"`, `"-1"`, `" 1"`, `"1.0"`, `"18446744073709551616"`} {
		var out self.Uint64Str
		if err := json.Unmarshal([]byte(bad), &out); err == nil {
			t.Fatalf("Uint64Str accepted %s", bad)
		}
	}

	decCases := []struct {
		d    self.Decimal
		want string
	}{
		{self.Decimal{Value: 0, Scale: 0, Unit: "ms"}, "0 ms"},
		{self.Decimal{Value: -12340, Scale: 3, Unit: "ms"}, "-12.340 ms"},
		{self.Decimal{Value: 5, Scale: 3, Unit: "usd"}, "0.005 usd"},
		{self.Decimal{Value: math.MaxInt64, Scale: 6, Unit: "tok"}, "9223372036854.775807 tok"},
		{self.Decimal{Value: math.MinInt64, Scale: 6, Unit: "tok"}, "-9223372036854.775808 tok"},
	}
	for _, tc := range decCases {
		if got := tc.d.String(); got != tc.want {
			t.Fatalf("Decimal.String() = %q, want %q", got, tc.want)
		}
		raw, err := json.Marshal(tc.d)
		if err != nil {
			t.Fatalf("marshal %+v: %v", tc.d, err)
		}
		var out self.Decimal
		if err := json.Unmarshal(raw, &out); err != nil || out != tc.d {
			t.Fatalf("round-trip %+v: out=%+v err=%v", tc.d, out, err)
		}
	}
	badDec := []string{
		`{"value":10,"scale":0,"unit":"ms"}`,
		`{"value":"-0","scale":0,"unit":"ms"}`,
		`{"value":"+1","scale":0,"unit":"ms"}`,
		`{"value":"01","scale":0,"unit":"ms"}`,
		`{"value":"10","scale":1.5,"unit":"ms"}`,
		`{"value":"10","scale":-1,"unit":"ms"}`,
		`{"value":"10","scale":19,"unit":"ms"}`,
		`{"value":"10","scale":0,"unit":""}`,
		`{"value":"10","scale":0}`,
		`{"value":"10","scale":0,"unit":"ms","extra":1}`,
		`{"value":"10","value":"10","scale":0,"unit":"ms"}`,
		`{"value":"9223372036854775808","scale":0,"unit":"ms"}`,
	}
	for _, bad := range badDec {
		var out self.Decimal
		if err := json.Unmarshal([]byte(bad), &out); err == nil {
			t.Fatalf("Decimal accepted %s", bad)
		}
	}

	d := testDigest("ok")
	if d.Algorithm() != "sha256" || len(d.Hex()) != 64 {
		t.Fatalf("unexpected digest: %q", d)
	}
	for _, bad := range []string{"", d.Hex(), "md5:" + d.Hex(), "sha256:abc", "sha256:" + strings.ToUpper(d.Hex()), "sha256:" + strings.Repeat("g", 64)} {
		if _, err := self.ParseDigest(bad); err == nil {
			t.Fatalf("ParseDigest accepted %q", bad)
		}
	}
}

func TestCapabilityReadingPermissionInvariant(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	cr := self.NewCapabilityReading("review.go", now)
	if cr.Permission != self.PermissionRecheckRequired {
		t.Fatalf("expected %q, got %q", self.PermissionRecheckRequired, cr.Permission)
	}
	raw, err := json.Marshal(cr)
	if err != nil {
		t.Fatalf("marshal valid CapabilityReading: %v", err)
	}
	var round self.CapabilityReading
	if err := json.Unmarshal(raw, &round); err != nil {
		t.Fatalf("unmarshal valid CapabilityReading: %v", err)
	}

	for _, perm := range []string{"", "allowed", "granted", "denied", "yes"} {
		bad := cr
		bad.Permission = perm
		if err := bad.Validate(); err == nil {
			t.Fatalf("Validate accepted permission %q", perm)
		}
		if _, err := json.Marshal(bad); err == nil {
			t.Fatalf("MarshalJSON accepted permission %q", perm)
		}
	}
	past := now.Add(-time.Second)
	badExp := cr
	badExp.ExpiresAt = &past
	if err := badExp.Validate(); err == nil {
		t.Fatal("expected ExpiresAt < ObservedAt rejection")
	}

	badJSON := []string{
		`{"schema":1,"capability":"review.go","availability":"unknown","permission":"allowed","competence":"unknown","affordability":"unknown","fit":"unknown","observedAt":"2026-01-02T12:00:00Z"}`,
		`{"schema":1,"capability":"review.go","availability":"unknown","competence":"unknown","affordability":"unknown","fit":"unknown","observedAt":"2026-01-02T12:00:00Z"}`,
		`{"schema":1,"capability":"review.go","availability":"unknown","permission":"recheck_required","competence":"unknown","affordability":"unknown","fit":"unknown","observedAt":"2026-01-02T12:00:00Z","extra":true}`,
		`{"schema":1,"capability":"review.go","availability":"unknown","permission":"recheck_required","permission":"recheck_required","competence":"unknown","affordability":"unknown","fit":"unknown","observedAt":"2026-01-02T12:00:00Z"}`,
		`null`,
	}
	for _, s := range badJSON {
		var out self.CapabilityReading
		if err := json.Unmarshal([]byte(s), &out); err == nil {
			t.Fatalf("CapabilityReading accepted %s", s)
		}
	}
}

func TestGenerationHeadReadingAndDomainTypes(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	g1 := testGeneration(now, 1, "g-1", "")
	if err := g1.Validate(); err != nil {
		t.Fatalf("g1.Validate(): %v", err)
	}
	if _, ok := g1.Facet(self.FacetKnowledge); !ok {
		t.Fatal("Facet(knowledge) missing")
	}
	g2 := testGeneration(now, 2, "g-2", "g-1")
	if err := g2.Validate(); err != nil {
		t.Fatalf("g2.Validate(): %v", err)
	}
	gClone := g1.Clone()
	gClone.Coverage[0].SourceID = "mutated"
	if g1.Coverage[0].SourceID != "builds" {
		t.Fatal("Generation.Clone did not copy Coverage")
	}

	// Generation negative cases.
	for name, mutate := range map[string]func(*self.Generation){
		"seq0":          func(g *self.Generation) { g.Sequence = 0 },
		"seq1_parent":   func(g *self.Generation) { g.ParentID = "g-0" },
		"seq2_noparent": func(g *self.Generation) { g.Sequence = 2; g.ParentID = "" },
		"self_parent":   func(g *self.Generation) { g.Sequence = 2; g.ParentID = g.GenerationID },
		"dup_facet":     func(g *self.Generation) { g.Facets[1].Kind = self.FacetIdentity },
		"cut_mismatch":  func(g *self.Generation) { g.Cut.Partition = "other" },
	} {
		g := testGeneration(now, 1, "g-1", "")
		mutate(&g)
		if err := g.Validate(); err == nil {
			t.Fatalf("generation case %q unexpectedly passed", name)
		}
	}

	// HeadValue.
	h := self.HeadValue{
		Schema: self.SchemaVersion, Subject: g1.Subject, Partition: g1.Partition,
		GenerationID: "g-1", Sequence: 1, LogicalDigest: g1.LogicalDigest,
		OwnerEpoch: 1, PublicationOperation: "op-1",
	}
	if err := h.Validate(); err != nil {
		t.Fatalf("h.Validate(): %v", err)
	}
	hBad := h
	hBad.OwnerEpoch = 0
	if err := hBad.Validate(); err == nil {
		t.Fatal("expected OwnerEpoch=0 rejection")
	}

	// Reading & Limits.
	aud := testAudience()
	binding := self.ReadingBinding{
		Audience: aud, Profile: self.ReadingProfileWake,
		GenerationID: "g-1", MemoryPin: "pin-1", PolicyRevision: "p1",
		DisclosureRevision: "d1", RevocationWatermark: "r0", LedgerCheckpoint: "L9",
		CurrentConfigRef: self.ConfigRef{ID: "cfg-b"}, HostStateRevision: "h1",
		ValidUntil: now.Add(time.Minute), Limits: self.DefaultLimits(),
	}
	rd := self.Reading{
		Schema: self.SchemaVersion, Binding: binding,
		Required:    []self.ReadingItem{{Key: "k1", Facet: self.FacetOperations, Kind: "duty", Mandatory: true, Payload: json.RawMessage(`{"id":"duty-1"}`)}},
		Optional:    []self.ReadingItem{{Key: "k2", Facet: self.FacetKnowledge, Kind: "note", Mandatory: false, Payload: json.RawMessage(`{"ok":true}`)}},
		Unavailable: []self.SourceCoverage{},
		ByteSize:    128,
	}
	if err := rd.Validate(); err != nil {
		t.Fatalf("rd.Validate(): %v", err)
	}
	rdBad := rd.Clone()
	rdBad.Required[0].Mandatory = false
	if err := rdBad.Validate(); err == nil {
		t.Fatal("expected Required item with mandatory=false rejection")
	}
	rdBad = rd.Clone()
	rdBad.Optional[0].Mandatory = true
	if err := rdBad.Validate(); err == nil {
		t.Fatal("expected Optional item with mandatory=true rejection")
	}
	rdBad = rd.Clone()
	rdBad.ByteSize = rdBad.Binding.Limits.MaxBytes + 1
	if err := rdBad.Validate(); err == nil {
		t.Fatal("expected ByteSize overflow rejection")
	}
	rdBad = rd.Clone()
	rdBad.Binding.Limits.MaxBytes = self.MaxReadingBytes + 1
	if err := rdBad.Validate(); err == nil {
		t.Fatal("expected MaxReadingBytes overflow rejection")
	}

	// Claim, ClaimEdge, EvidenceTree depth.
	r1 := testRef("c-1", "1")
	r2 := testRef("c-1", "2")
	cl := self.Claim{
		Schema: self.SchemaVersion, ID: "c-1", Revision: "2", Subject: aud.SubjectID(),
		Predicate: "skill.demonstrated", TypedValue: json.RawMessage(`{"pass":8}`),
		ScopeRef: aud.PartitionKey(), Origin: self.OriginObserved,
		Finding: self.FindingVerified, Currency: self.CurrencyCurrent,
		ValidFrom: now, Supersedes: &r1, Coverage: self.CoverageComplete,
	}
	if err := cl.Validate(); err != nil {
		t.Fatalf("cl.Validate(): %v", err)
	}
	clSelf := cl.Clone()
	clSelf.Supersedes = &r2
	if err := clSelf.Validate(); err == nil {
		t.Fatal("expected self-supersession rejection")
	}
	if err := (self.ClaimEdge{Kind: self.EdgeDependsOn, From: r1, To: r2}).Validate(); err != nil {
		t.Fatalf("ClaimEdge: %v", err)
	}
	if err := (self.ClaimEdge{Kind: self.EdgeDependsOn, From: r1, To: r1}).Validate(); err == nil {
		t.Fatal("expected ClaimEdge self-loop rejection")
	}
	deep := self.EvidenceTree{Schema: self.SchemaVersion, Root: cl}
	for i := 0; i <= self.MaxExplanationDepth; i++ {
		deep = self.EvidenceTree{Schema: self.SchemaVersion, Root: cl, Children: []self.EvidenceTree{deep}}
	}
	if err := deep.Validate(); err == nil {
		t.Fatal("expected EvidenceTree depth overflow rejection")
	}

	// CompetenceCounts, LiveLedgerSnapshot, Counterfactual, Relationship, Proposal.
	if err := (self.CompetenceCounts{Pass: 8, Fail: 1, Abstain: 1, Eligible: 10, Unit: "cases"}).Validate(); err != nil {
		t.Fatalf("CompetenceCounts: %v", err)
	}
	if err := (self.CompetenceCounts{Pass: 8, Fail: 1, Abstain: 1, Eligible: 9, Unit: "cases"}).Validate(); err == nil {
		t.Fatal("expected CompetenceCounts mismatch rejection")
	}
	if err := (self.CompetenceCounts{Pass: self.Uint64Str(math.MaxUint64), Fail: 1, Eligible: 0, Unit: "cases"}).Validate(); err == nil {
		t.Fatal("expected CompetenceCounts overflow rejection")
	}

	ledger := self.LiveLedgerSnapshot{
		Schema: self.SchemaVersion, Audience: aud, Checkpoint: "L9",
		OpenDuties:        []self.DutyRef{{ID: "duty-1", Task: "task-1", Target: "build-18", Owner: "host", Status: "open", ScopeRef: aud.PartitionKey()}},
		Holds:             []string{"hold-1"},
		Operations:        []self.OperationRef{{ID: "op-7", Outcome: "unknown", DispatchCount: 1}},
		Delivery:          &self.ReceiptRef{Ref: "del-17", Kind: "delivery", For: "build-17"},
		HostStateRevision: "hs-1", CapturedAt: now,
	}
	if err := ledger.Validate(); err != nil {
		t.Fatalf("ledger.Validate(): %v", err)
	}
	ledgerBad := ledger.Clone()
	ledgerBad.Review = &self.ReceiptRef{Ref: "del-17", Kind: "review", For: "build-17"}
	if err := ledgerBad.Validate(); err == nil {
		t.Fatal("expected shared delivery/review ref rejection")
	}

	cf := self.Counterfactual{Schema: self.SchemaVersion, Audience: aud, BaseGenerationID: "g-1", RemovedRefs: []string{"parser-1"}, HeadWrites: 0}
	if err := cf.Validate(); err != nil {
		t.Fatalf("cf.Validate(): %v", err)
	}
	cf.HeadWrites = 1
	if err := cf.Validate(); err == nil {
		t.Fatal("expected non-zero HeadWrites rejection")
	}

	rel := self.RelationshipEntry{
		Schema: self.SchemaVersion, ID: "rel-1", Counterparty: "operator-01",
		AttributedRole: "owner", ScopeRef: aud.PartitionKey(), Uncertainty: "low",
		Preferences: []self.Preference{{ID: "p1", Kind: self.PreferenceExplicit, Key: "checks", Value: "deterministic", Source: r1, ScopeRef: aud.PartitionKey(), DeclaredAt: now}},
	}
	if rel.GrantsAuthority() {
		t.Fatal("RelationshipEntry.GrantsAuthority must always return false")
	}
	if err := rel.Validate(); err != nil {
		t.Fatalf("rel.Validate(): %v", err)
	}
	prop := self.Proposal{Schema: self.SchemaVersion, ID: "pr-1", QuestionRef: r1, Origin: self.OriginHypothesized, Method: "deterministic"}
	if !prop.Untrusted() {
		t.Fatal("Proposal.Untrusted must always return true")
	}
	if err := prop.Validate(); err != nil {
		t.Fatalf("prop.Validate(): %v", err)
	}

	// Remaining value types smoke validation.
	if err := (self.Objective{Schema: 1, ID: "o1", Kind: self.ObjectiveProposed, Reason: "check", PrioritySource: "self", ScopeRef: "s"}).Validate(); err != nil {
		t.Fatalf("Objective: %v", err)
	}
	if err := (self.CharterRef{Ref: r1, Authority: "human", ApprovedAt: now}).Validate(); err != nil {
		t.Fatalf("CharterRef: %v", err)
	}
	if err := (self.CharacterRef{Ref: r1, ScopeRef: "s", ApprovedBy: "op", ApprovedAt: now}).Validate(); err != nil {
		t.Fatalf("CharacterRef: %v", err)
	}
	if err := (self.HabitEntry{ID: "h1", Summary: "check", ScopeRef: "s", Stage: self.DevProposed}).Validate(); err != nil {
		t.Fatalf("HabitEntry: %v", err)
	}
	if err := (self.OperationalSnapshot{Schema: 1, Subject: aud.SubjectID(), IncarnationID: "i-41", ConfigRef: self.ConfigRef{ID: "cfg-a"}, ObservedAt: now}).Validate(); err != nil {
		t.Fatalf("OperationalSnapshot: %v", err)
	}
	if err := (self.DevelopmentEntry{Schema: 1, ID: "d1", Stage: self.DevTested, ChangeReason: "eval", ConfigRef: self.ConfigRef{ID: "cfg-a"}, ObservedAt: now}).Validate(); err != nil {
		t.Fatalf("DevelopmentEntry: %v", err)
	}
	if err := (self.Question{Schema: 1, ID: "q1", Audience: aud, ObjectiveRef: r1, Topic: "t", TriggerRef: r2, ResolutionMethod: "panel", NextReviewCondition: "due", Status: "open"}).Validate(); err != nil {
		t.Fatalf("Question: %v", err)
	}
	if err := (self.VisibleDiff{Schema: 1, Audience: aud, LeftGenerationID: "g-1", RightGenerationID: "g-2", Entries: []self.DiffEntry{{Path: "/a", Facet: self.FacetKnowledge, Op: "add", After: json.RawMessage(`1`)}}}).Validate(); err != nil {
		t.Fatalf("VisibleDiff: %v", err)
	}
	if err := (self.FacetPayload{Schema: 1, Kind: self.FacetIdentity, Subject: aud.SubjectID(), Partition: aud.PartitionKey(), LogicalDigest: testDigest("p"), CanonicalJSON: json.RawMessage(`{}`)}).Validate(); err != nil {
		t.Fatalf("FacetPayload: %v", err)
	}
	if err := (self.CompetenceProfile{
		Schema: 1, SamplingWindow: "w1", Provenance: "test", ObservedAt: now,
		Key:    self.CompetenceKey{Capability: "review.go", WorkloadDefinition: "std", ModelProfile: "cfg-a", PolicyProfile: "p1", ToolProfile: "t1", Environment: "local", EvaluationMethod: "m1", Population: "pop1"},
		Counts: self.CompetenceCounts{Pass: 1, Eligible: 1, Unit: "cases"},
	}).Validate(); err != nil {
		t.Fatalf("CompetenceProfile: %v", err)
	}

	// SuiError & DecodeStrictJSON.
	nv := self.NewNotVisibleError()
	if !errors.Is(nv, self.ErrUnavailable) || !errors.Is(nv, &self.SuiError{Code: self.DiagUnavailable}) {
		t.Fatal("NewNotVisibleError errors.Is failed")
	}
	if b, _ := json.Marshal(nv); strings.Contains(string(b), "Cause") || strings.Contains(string(b), "cause") {
		t.Fatalf("SuiError leaked cause: %s", b)
	}
	var obj map[string]any
	for _, bad := range [][]byte{
		{0xff},
		[]byte(`{"a":1,"a":2}`),
		[]byte(`{"a":1} {"b":2}`),
		[]byte(strings.Repeat("[", self.MaxJSONNestingDepth+1) + strings.Repeat("]", self.MaxJSONNestingDepth+1)),
	} {
		if err := self.DecodeStrictJSON(bad, &obj); err == nil {
			t.Fatalf("DecodeStrictJSON accepted %q", bad)
		}
	}
}

func TestNarrowSeparatePorts(t *testing.T) {
	ports := []reflect.Type{
		reflect.TypeFor[self.SourceReader](),
		reflect.TypeFor[self.SnapshotCut](),
		reflect.TypeFor[self.FacetReducer](),
		reflect.TypeFor[self.ObjectStore](),
		reflect.TypeFor[self.HeadStore](),
		reflect.TypeFor[self.SubjectCoordinator](),
		reflect.TypeFor[self.ClaimDependencyReader](),
		reflect.TypeFor[self.ExperimentReader](),
		reflect.TypeFor[self.WakeSink](),
		reflect.TypeFor[self.Builder](),
		reflect.TypeFor[self.Publisher](),
		reflect.TypeFor[self.Reader](),
		reflect.TypeFor[self.Explainer](),
		reflect.TypeFor[self.Proposer](),
		reflect.TypeFor[self.ScopedAuthorizer](),
	}
	seen := map[reflect.Type]bool{}
	for _, pt := range ports {
		if pt.Kind() != reflect.Interface {
			t.Fatalf("%v is not an interface", pt)
		}
		if seen[pt] {
			t.Fatalf("duplicate port %v", pt)
		}
		seen[pt] = true
		if pt.NumMethod() < 1 || pt.NumMethod() > 3 {
			t.Fatalf("port %s has %d methods; expected narrow 1..3", pt.Name(), pt.NumMethod())
		}
	}

	// Read-only ports must never expose mutating/execution method names.
	mutating := []string{"Publish", "Put", "CompareAndSwap", "Acquire", "RequestWake", "Approve", "Revoke", "Launch", "Apply", "Rollback", "Delete", "Write"}
	readOnly := []reflect.Type{
		reflect.TypeFor[self.SourceReader](),
		reflect.TypeFor[self.ClaimDependencyReader](),
		reflect.TypeFor[self.ExperimentReader](),
		reflect.TypeFor[self.Reader](),
		reflect.TypeFor[self.Explainer](),
		reflect.TypeFor[self.ScopedAuthorizer](),
	}
	for _, pt := range readOnly {
		for i := 0; i < pt.NumMethod(); i++ {
			mn := pt.Method(i).Name
			for _, bad := range mutating {
				if strings.Contains(mn, bad) {
					t.Fatalf("read-only port %s exposes mutating method %s", pt.Name(), mn)
				}
			}
		}
	}

	// ScopedAuthorizer.AuthorizeRead must never accept Sui outputs as proof.
	authT := reflect.TypeFor[self.ScopedAuthorizer]()
	m, ok := authT.MethodByName("AuthorizeRead")
	if !ok {
		t.Fatal("ScopedAuthorizer missing AuthorizeRead")
	}
	forbidden := map[reflect.Type]bool{
		reflect.TypeFor[self.Generation]():        true,
		reflect.TypeFor[self.Reading]():           true,
		reflect.TypeFor[self.Claim]():             true,
		reflect.TypeFor[self.CapabilityReading](): true,
	}
	for i := 0; i < m.Type.NumIn(); i++ {
		if forbidden[m.Type.In(i)] {
			t.Fatalf("ScopedAuthorizer.AuthorizeRead accepts forbidden Sui type %v", m.Type.In(i))
		}
	}
}

func TestStrictJSONExactTagsAndFixedArrays(t *testing.T) {
	// 1. Audience mixed-case shadow ("conversation" + "Conversation") and wrong-case alone.
	audShadow := []byte(`{"tenant":"demo","subject":"ada-01","principal":"operator-01","conversation":"alpha","Conversation":"beta","purpose":"review","task":"task-1"}`)
	audWrongCase := []byte(`{"tenant":"demo","subject":"ada-01","principal":"operator-01","Conversation":"alpha","purpose":"review","task":"task-1"}`)
	for _, raw := range [][]byte{audShadow, audWrongCase} {
		var a1, a2 self.Audience
		if err := self.DecodeStrictJSON(raw, &a1); err == nil || !strings.Contains(err.Error(), "Conversation") {
			t.Fatalf("DecodeStrictJSON(%s) = %v, want rejection mentioning Conversation", raw, err)
		}
		if err := json.Unmarshal(raw, &a2); err == nil || !strings.Contains(err.Error(), "Conversation") {
			t.Fatalf("json.Unmarshal(%s) = %v, want rejection mentioning Conversation", raw, err)
		}
	}

	// Nested Audience inside ReadingBinding.
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	binding := self.ReadingBinding{
		Audience: testAudience(), Profile: self.ReadingProfileWake,
		GenerationID: "g-1", MemoryPin: "pin-1", PolicyRevision: "p1",
		DisclosureRevision: "d1", RevocationWatermark: "r0", LedgerCheckpoint: "L9",
		CurrentConfigRef: self.ConfigRef{ID: "cfg-b"}, HostStateRevision: "h1",
		ValidUntil: now.Add(time.Minute), Limits: self.DefaultLimits(),
	}
	bRaw, err := json.Marshal(binding)
	if err != nil {
		t.Fatal(err)
	}
	bShadow := []byte(strings.Replace(string(bRaw), `"conversation":"alpha"`, `"conversation":"alpha","Conversation":"beta"`, 1))
	var b1, b2 self.ReadingBinding
	if err := self.DecodeStrictJSON(bShadow, &b1); err == nil {
		t.Fatal("DecodeStrictJSON accepted nested Audience Conversation shadow")
	}
	if err := json.Unmarshal(bShadow, &b2); err == nil {
		t.Fatal("json.Unmarshal accepted nested Audience Conversation shadow")
	}
	// Wrong-case field on ReadingBinding itself.
	bWrong := []byte(strings.Replace(string(bRaw), `"memoryPin"`, `"MemoryPin"`, 1))
	if err := self.DecodeStrictJSON(bWrong, &b1); err == nil {
		t.Fatal("DecodeStrictJSON accepted wrong-case MemoryPin on ReadingBinding")
	}

	// 2. Generation.Facets [7] exact length and exact tags.
	g := testGeneration(now, 1, "g-1", "")
	gRaw, err := json.Marshal(g)
	if err != nil {
		t.Fatal(err)
	}
	var gOK1, gOK2 self.Generation
	if err := self.DecodeStrictJSON(gRaw, &gOK1); err != nil {
		t.Fatalf("DecodeStrictJSON valid Generation: %v", err)
	}
	if err := json.Unmarshal(gRaw, &gOK2); err != nil {
		t.Fatalf("json.Unmarshal valid Generation: %v", err)
	}
	if err := gOK1.Validate(); err != nil {
		t.Fatalf("round-tripped Generation invalid: %v", err)
	}

	var gMap map[string]any
	if err := json.Unmarshal(gRaw, &gMap); err != nil {
		t.Fatal(err)
	}
	facets := gMap["facets"].([]any)
	// 8 elements (must be rejected before Validate, never silently dropped).
	g8Map := map[string]any{}
	for k, v := range gMap {
		g8Map[k] = v
	}
	g8Map["facets"] = append(append([]any{}, facets...), facets[0])
	g8Raw, _ := json.Marshal(g8Map)
	for _, fn := range []struct {
		name string
		call func([]byte, any) error
	}{{"DecodeStrictJSON", self.DecodeStrictJSON}, {"json.Unmarshal", json.Unmarshal}} {
		var out self.Generation
		if err := fn.call(g8Raw, &out); err == nil || !strings.Contains(err.Error(), "fixed length 7") {
			t.Fatalf("%s accepted 8-element Generation.Facets: err=%v", fn.name, err)
		}
	}
	// 6 elements, null, and object.
	for _, badFacets := range []any{facets[:6], nil, map[string]any{}} {
		gm := map[string]any{}
		for k, v := range gMap {
			gm[k] = v
		}
		gm["facets"] = badFacets
		raw, _ := json.Marshal(gm)
		var out1, out2 self.Generation
		if err := self.DecodeStrictJSON(raw, &out1); err == nil {
			t.Fatalf("DecodeStrictJSON accepted bad facets %T", badFacets)
		}
		if err := json.Unmarshal(raw, &out2); err == nil {
			t.Fatalf("json.Unmarshal accepted bad facets %T", badFacets)
		}
	}
	// Wrong-case keys on Generation and nested Cut / FacetRef.
	for _, repl := range [][2]string{
		{`"facets"`, `"Facets"`},
		{`"logicalDigest"`, `"LogicalDigest"`},
		{`"policyRevision"`, `"PolicyRevision"`},
	} {
		raw := []byte(strings.Replace(string(gRaw), repl[0], repl[1], 1))
		var out1, out2 self.Generation
		if err := self.DecodeStrictJSON(raw, &out1); err == nil {
			t.Fatalf("DecodeStrictJSON accepted %s -> %s", repl[0], repl[1])
		}
		if err := json.Unmarshal(raw, &out2); err == nil {
			t.Fatalf("json.Unmarshal accepted %s -> %s", repl[0], repl[1])
		}
	}

	// 3. CapabilityReading, Decimal, SuiError json:"-", generic fixed array, and RawMessage.
	crShadow := []byte(`{"schema":1,"capability":"review.go","availability":"unknown","permission":"recheck_required","Permission":"allowed","competence":"unknown","affordability":"unknown","fit":"unknown","observedAt":"2026-01-02T12:00:00Z"}`)
	var cr self.CapabilityReading
	if err := json.Unmarshal(crShadow, &cr); err == nil {
		t.Fatal("CapabilityReading accepted Permission mixed-case shadow")
	}
	if err := self.DecodeStrictJSON(crShadow, &cr); err == nil {
		t.Fatal("DecodeStrictJSON accepted CapabilityReading Permission shadow")
	}
	decShadow := []byte(`{"value":"1","Value":"2","scale":0,"unit":"ms"}`)
	var dec self.Decimal
	if err := json.Unmarshal(decShadow, &dec); err == nil {
		t.Fatal("Decimal accepted Value mixed-case shadow")
	}
	var se self.SuiError
	if err := self.DecodeStrictJSON([]byte(`{"code":"unknown","message":"m","Cause":"leak"}`), &se); err == nil {
		t.Fatal("DecodeStrictJSON accepted json:\"-\" field Cause")
	}
	if err := self.DecodeStrictJSON([]byte(`{}`), se); err == nil {
		t.Fatal("DecodeStrictJSON accepted non-pointer dst")
	}
	if err := self.DecodeStrictJSON([]byte(`null`), &gOK1); err == nil {
		t.Fatal("DecodeStrictJSON accepted null for non-pointer Generation")
	}
	type pairWrap struct {
		Items [2]int `json:"items"`
	}
	var pw pairWrap
	if err := self.DecodeStrictJSON([]byte(`{"items":[1,2]}`), &pw); err != nil {
		t.Fatalf("pairWrap valid: %v", err)
	}
	for _, raw := range []string{`{"items":[1]}`, `{"items":[1,2,3]}`, `{"Items":[1,2]}`} {
		if err := self.DecodeStrictJSON([]byte(raw), &pw); err == nil {
			t.Fatalf("pairWrap accepted %s", raw)
		}
	}
	var cl self.Claim
	if err := self.DecodeStrictJSON([]byte(`{"typedValue":{"a":1,"a":2}}`), &cl); err == nil {
		t.Fatal("DecodeStrictJSON accepted duplicate keys inside json.RawMessage")
	}
}
