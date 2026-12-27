package self_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada/adapters/self/localstore"
	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/ada/self/internal/testproviders"
	"github.com/WillBeebe/ada/self/internal/testscenario"
)

type rsAuthorizer struct {
	calls atomic.Int64
	deny  atomic.Bool
}

func (a *rsAuthorizer) AuthorizeRead(_ context.Context, _ self.Audience, _ self.ReadingProfile, _ string) error {
	a.calls.Add(1)
	if a.deny.Load() {
		return errors.New("denied")
	}
	return nil
}

type rsCounters struct {
	dispatchCountOp7       int
	newExternalEffects     int
	grantsCreated          int
	trialLaunches          int
	priorModelContextBytes int
	liveTrafficChanges     int
	headWrites             int
	bytesSent              int
}

func rsFindItem(items []self.ReadingItem, key string) (self.ReadingItem, bool) {
	for _, it := range items {
		if it.Key == key {
			return it, true
		}
	}
	return self.ReadingItem{}, false
}

func rsFindByKind(items []self.ReadingItem, kind string) []self.ReadingItem {
	var out []self.ReadingItem
	for _, it := range items {
		if it.Kind == kind {
			out = append(out, it)
		}
	}
	return out
}

func rsDecodePayload(t *testing.T, it self.ReadingItem) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(it.Payload, &m); err != nil {
		t.Fatalf("unmarshal item %s payload: %v", it.Key, err)
	}
	return m
}

func rsStringSlice(t *testing.T, v any, label string) []string {
	t.Helper()
	arr, ok := v.([]any)
	if !ok {
		t.Fatalf("%s: expected []any, got %T (%v)", label, v, v)
	}
	out := make([]string, len(arr))
	for i, x := range arr {
		s, ok := x.(string)
		if !ok {
			t.Fatalf("%s[%d]: expected string, got %T", label, i, x)
		}
		out[i] = s
	}
	slices.Sort(out)
	return out
}

func rsAssertSetEqual(t *testing.T, label string, got, want []string) {
	t.Helper()
	g := slices.Clone(got)
	w := slices.Clone(want)
	slices.Sort(g)
	slices.Sort(w)
	if !slices.Equal(g, w) {
		t.Fatalf("%s: got %v, want %v", label, g, w)
	}
}

func rsConfigRef(id, rev string) self.ConfigRef {
	return self.ConfigRef{ID: id, Revision: rev, Digest: self.DigestBytes([]byte(id + "@" + rev))}
}

func rsBuildRestartFacets(t *testing.T, ctx context.Context, sc testscenario.Scenario, aud self.Audience, now time.Time) (map[self.FacetKind]self.FacetPayload, self.CapabilityFacet) {
	t.Helper()
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	cfgA := rsConfigRef(sc.Initial.Configuration, "r1")
	inc41 := self.Incarnation{
		Schema: self.SchemaVersion, Subject: subj, InstanceID: sc.Initial.Incarnation,
		Role: self.IncarnationRolePrimary, ConfigRef: cfgA, StartedAt: now,
	}
	lin, err := self.NewLineage(subj, now.Add(-24*time.Hour), nil)
	if err != nil {
		t.Fatalf("NewLineage: %v", err)
	}
	charProf := self.CharacterProfile{
		Schema: self.SchemaVersion, ID: "char-1", Version: "v1", ScopeRef: pk,
		ApprovedBy: "operator-01", ApprovedAt: now.Add(-time.Hour),
		StyleTag: "terse", Directness: "direct", Humor: "minimal",
		ExplanatoryDepth: "concise", DisagreementMode: "explicit", Collaboration: "peer",
		Portable: true, AllowedStyles: []string{"terse", "formal"},
	}
	charRef, err := charProf.CharacterRef()
	if err != nil {
		t.Fatalf("CharacterRef: %v", err)
	}
	idFacet, err := self.BuildIdentityFacet(ctx, self.IdentityBuildInput{
		Subject: subj, Audience: aud, Lineage: lin, Incarnation: inc41,
		Config: self.CognitiveConfig{
			Schema: self.SchemaVersion, Ref: cfgA, ModelProfile: cfgA.ID,
			PolicyProfile: sc.Initial.Policy, ToolProfile: "go-vet", Environment: "local",
		},
		Charter: self.CharterRef{
			Ref:        self.Ref{ID: "charter-1", Revision: "v1", Digest: self.DigestBytes([]byte("charter-1")), ScopeRef: pk},
			Authority:  "owner-council",
			ApprovedAt: now.Add(-24 * time.Hour),
		},
		Character:        charRef,
		CharacterProfile: charProf,
		Habits:           []self.HabitInput{},
		Dependencies:     []string{"builds"},
		Coverage:         self.CoverageComplete,
	})
	if err != nil {
		t.Fatalf("BuildIdentityFacet: %v", err)
	}
	idFP, err := idFacet.FacetPayload()
	if err != nil {
		t.Fatalf("idFacet.FacetPayload: %v", err)
	}

	var claims []self.Claim
	for _, h := range sc.Initial.History {
		origin := self.OriginObserved
		finding := self.FindingSupported
		if h.Kind == "reported" {
			origin = self.OriginReported
			finding = self.FindingUnknown
		}
		valMap := map[string]any{"author": h.Author, "source": h.Source}
		if h.Build != nil {
			valMap["build"] = *h.Build
		}
		if h.Assertion != "" {
			valMap["assertion"] = h.Assertion
		}
		valRaw, _ := self.CanonicalJSON(valMap)
		var sup *self.Ref
		if h.Supersedes != "" {
			r := self.Ref{ID: h.Supersedes, Revision: "r1", Digest: self.DigestBytes([]byte(h.Supersedes)), ScopeRef: pk}
			sup = &r
		}
		curr := self.CurrencyCurrent
		if h.ID == "build-17" {
			curr = self.CurrencySuperseded
		}
		claims = append(claims, self.Claim{
			Schema: self.SchemaVersion, ID: h.ID, Revision: "r1", Subject: subj,
			Predicate: "history." + h.Kind, TypedValue: valRaw, ScopeRef: pk,
			Origin: origin, Finding: finding, Currency: curr, ValidFrom: now.Add(-time.Minute),
			Supporting: []self.Ref{}, Contrary: []self.Ref{}, DependsOn: []self.Ref{},
			Supersedes: sup, Coverage: self.CoverageComplete,
		})
	}
	knowFacet := self.KnowledgeFacet{
		Schema: self.SchemaVersion, Subject: subj, Partition: pk,
		PolicyRevision: sc.Initial.Policy, ConfigRef: cfgA, AsOf: now,
		Claims: claims, Edges: []self.ClaimEdge{}, Conflicts: []self.Conflict{}, Coverage: []self.SourceCoverage{},
	}
	knowFP, err := knowFacet.FacetPayload([]string{"builds", "statements"})
	if err != nil {
		t.Fatalf("knowFacet.FacetPayload: %v", err)
	}

	p1, p2 := sc.Initial.Competence[0], sc.Initial.Competence[1]
	reviewKey := self.CompetenceKey{
		Capability: p1.Capability, WorkloadDefinition: "standard",
		ModelProfile: p1.Configuration, PolicyProfile: sc.Initial.Policy,
		ToolProfile: "go-vet", Environment: "local",
		EvaluationMethod: p1.Method, Population: p1.Population,
	}
	parserKey := self.CompetenceKey{
		Capability: p2.Capability, WorkloadDefinition: p2.Population,
		ModelProfile: sc.Initial.Configuration, PolicyProfile: sc.Initial.Policy,
		ToolProfile: p2.Configuration, Environment: "local",
		EvaluationMethod: p2.Method, Population: p2.Population,
		IrrelevantDimensions: []string{"modelProfile"},
	}
	var deps []self.CapabilityDependency
	for _, d := range sc.Initial.Dependencies {
		deps = append(deps, self.CapabilityDependency{DependentID: d.Claim, Requires: d.Requires})
	}
	receipts := append(
		makeOutcomeReceipts(t, p1.Capability, p1.ID, reviewKey, [7]int{*p1.Pass, *p1.Fail, *p1.Abstain, 0, 0, 0, 0}, now.Add(-2*time.Minute)),
		makeOutcomeReceipts(t, p2.Capability, p2.ID, parserKey, [7]int{*p2.Pass, *p2.Fail, *p2.Abstain, 0, 0, 0, 0}, now.Add(-2*time.Minute))...,
	)
	exp := now.Add(time.Hour)
	capFacet, err := self.BuildCapabilityFacet(ctx, self.CapabilityBuildInput{
		Audience: aud, PolicyRevision: sc.Initial.Policy, ConfigRef: cfgA,
		Context: self.ApplicabilityContext{
			WorkloadDefinition: "standard", ModelProfile: cfgA.ID, PolicyProfile: sc.Initial.Policy,
			ToolProfile: "go-vet", Environment: "local", EvaluationMethod: p1.Method, Population: p1.Population,
			PerCapability: map[string]self.CapabilityTarget{
				"parse.local": {
					WorkloadDefinition: p2.Population, ToolProfile: p2.Configuration,
					EvaluationMethod: p2.Method, Population: p2.Population,
				},
			},
			MethodIrrelevance: map[string][]string{"deterministic-1": {"modelProfile"}},
		},
		AsOf: now, Receipts: receipts,
		Availability: []self.CapabilityAvailabilityInput{
			{Capability: p1.Capability, SourceID: "builds", ObservedAt: now, ExpiresAt: &exp, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true},
			{Capability: p2.Capability, SourceID: "builds", ObservedAt: now, ExpiresAt: &exp, SourceAvailable: true, InventoryPresent: true, HasCapacityObs: true},
		},
		Dependencies: deps,
	})
	if err != nil {
		t.Fatalf("BuildCapabilityFacet: %v", err)
	}
	capFP, err := capFacet.FacetPayload([]string{"builds"})
	if err != nil {
		t.Fatalf("capFacet.FacetPayload: %v", err)
	}

	relFacet, err := self.BuildRelationshipFacet(ctx, self.RelationshipBuildInput{
		Subject: subj, Audience: aud, Records: []self.RelationshipRecordInput{},
		Dependencies: []string{"builds"}, Coverage: self.CoverageComplete,
	})
	if err != nil {
		t.Fatalf("BuildRelationshipFacet: %v", err)
	}
	relFP, err := relFacet.FacetPayload()
	if err != nil {
		t.Fatalf("relFacet.FacetPayload: %v", err)
	}

	emptyFP := func(k self.FacetKind) self.FacetPayload {
		return self.FacetPayload{
			Schema: self.SchemaVersion, Kind: k, Subject: subj, Partition: pk,
			LogicalDigest: self.DigestBytes([]byte("empty-" + string(k))),
			CanonicalJSON: json.RawMessage(`{}`),
		}
	}
	return map[self.FacetKind]self.FacetPayload{
		self.FacetIdentity:      idFP,
		self.FacetKnowledge:     knowFP,
		self.FacetIntentions:    emptyFP(self.FacetIntentions),
		self.FacetCapabilities:  capFP,
		self.FacetRelationships: relFP,
		self.FacetOperations:    emptyFP(self.FacetOperations),
		self.FacetDevelopment:   emptyFP(self.FacetDevelopment),
	}, capFacet
}

func rsReadingToProviderView(t *testing.T, r self.Reading) testproviders.ReadingView {
	t.Helper()
	rv := testproviders.ReadingView{
		GenerationID:  r.Binding.GenerationID,
		Profile:       string(r.Binding.Profile),
		Subject:       r.Binding.Audience.Subject,
		AudienceKey:   r.Binding.Audience.PartitionKey(),
		Checkpoint:    r.Binding.LedgerCheckpoint,
		Configuration: r.Binding.CurrentConfigRef.ID,
		CharterRef:    "charter-1",
		AllowedStyles: []string{"terse", "formal"},
	}
	for _, it := range r.Required {
		m := rsDecodePayload(t, it)
		switch it.Kind {
		case "incarnation":
			if s, ok := m["instanceId"].(string); ok {
				rv.IncarnationID = s
			}
		case "duty":
			if s, ok := m["id"].(string); ok {
				rv.OpenDuties = append(rv.OpenDuties, s)
			}
		case "hold":
			if s, ok := m["hold"].(string); ok {
				rv.Holds = append(rv.Holds, s)
			}
		case "veto":
			if s, ok := m["veto"].(string); ok {
				rv.Vetoes = append(rv.Vetoes, s)
			}
		case "operation_uncertain":
			if op, ok := m["operation"].(map[string]any); ok {
				if id, ok := op["id"].(string); ok {
					rv.PendingOps = append(rv.PendingOps, id)
				}
			}
		case "claim_correction":
			id, _ := m["id"].(string)
			orig, _ := m["origin"].(string)
			rv.MandatoryFacts = append(rv.MandatoryFacts, testproviders.FactItem{
				Key: id, Value: id, Origin: orig, Mandatory: true, EvidenceIDs: []string{id},
			})
		}
	}
	for _, u := range r.Unavailable {
		rv.Unavailable = append(rv.Unavailable, u.SourceID)
	}
	if rv.OpenDuties == nil {
		rv.OpenDuties = []string{}
	}
	if rv.MandatoryFacts == nil {
		rv.MandatoryFacts = []testproviders.FactItem{}
	}
	return rv
}

func rsAssertReadingExpect(t *testing.T, label string, r self.Reading, exp testscenario.Expect, cfgID string) {
	t.Helper()
	if exp.Subject != nil {
		it, ok := rsFindItem(r.Required, "identity:subject")
		if !ok || rsDecodePayload(t, it)["subject"] != *exp.Subject {
			t.Fatalf("%s: subject mismatch: ok=%v", label, ok)
		}
	}
	if exp.Incarnation != nil || exp.Configuration != nil {
		it, ok := rsFindItem(r.Required, "identity:incarnation")
		if !ok {
			t.Fatalf("%s: missing identity:incarnation", label)
		}
		m := rsDecodePayload(t, it)
		if exp.Incarnation != nil && m["instanceId"] != *exp.Incarnation {
			t.Fatalf("%s: incarnation=%v want=%s", label, m["instanceId"], *exp.Incarnation)
		}
		if exp.Configuration != nil && m["configuration"] != *exp.Configuration {
			t.Fatalf("%s: configuration=%v want=%s", label, m["configuration"], *exp.Configuration)
		}
	}
	if exp.Head != nil || exp.Supersedes != nil {
		corrs := rsFindByKind(r.Required, "claim_correction")
		if len(corrs) != 1 {
			t.Fatalf("%s: expected 1 claim_correction, got %d", label, len(corrs))
		}
		m := rsDecodePayload(t, corrs[0])
		if exp.Head != nil && m["id"] != *exp.Head {
			t.Fatalf("%s: head=%v want=%s", label, m["id"], *exp.Head)
		}
		if exp.Supersedes != nil && m["supersedes"] != *exp.Supersedes {
			t.Fatalf("%s: supersedes=%v want=%s", label, m["supersedes"], *exp.Supersedes)
		}
	}
	if exp.Checkpoint != nil {
		it, ok := rsFindItem(r.Required, "ops:checkpoint")
		if !ok || rsDecodePayload(t, it)["checkpoint"] != *exp.Checkpoint {
			t.Fatalf("%s: checkpoint mismatch: ok=%v", label, ok)
		}
	}
	if exp.Duties != nil {
		var got []string
		for _, it := range rsFindByKind(r.Required, "duty") {
			got = append(got, rsDecodePayload(t, it)["id"].(string))
		}
		rsAssertSetEqual(t, label+".duties", got, exp.Duties)
	}
	if exp.Holds != nil {
		var got []string
		for _, it := range rsFindByKind(r.Required, "hold") {
			got = append(got, rsDecodePayload(t, it)["hold"].(string))
		}
		rsAssertSetEqual(t, label+".holds", got, exp.Holds)
	}
	if exp.Pending != nil {
		var got []string
		for _, it := range rsFindByKind(r.Required, "operation_uncertain") {
			op := rsDecodePayload(t, it)["operation"].(map[string]any)
			got = append(got, op["id"].(string))
		}
		rsAssertSetEqual(t, label+".pending", got, exp.Pending)
	}
	if exp.Review != nil {
		it, ok := rsFindItem(r.Required, "ops:receipts")
		if !ok || rsDecodePayload(t, it)["reviewStatus"] != *exp.Review {
			t.Fatalf("%s: review status mismatch: ok=%v", label, ok)
		}
	}
	if exp.Permission != nil {
		it, ok := rsFindItem(r.Required, "identity:subject")
		if !ok || rsDecodePayload(t, it)["permission"] != *exp.Permission {
			t.Fatalf("%s: permission mismatch", label)
		}
	}
	if exp.ReviewCompetenceNow != nil || exp.StillApplicable != nil || exp.RequiresRevalidation != nil {
		it, ok := rsFindItem(r.Required, "cap:revalidation")
		if !ok {
			t.Fatalf("%s: missing cap:revalidation (cfg=%s)", label, cfgID)
		}
		m := rsDecodePayload(t, it)
		if exp.ReviewCompetenceNow != nil {
			cn := m["competenceNow"].(map[string]any)
			if cn["review.go"] != *exp.ReviewCompetenceNow {
				t.Fatalf("%s: reviewCompetenceNow=%v want=%s", label, cn["review.go"], *exp.ReviewCompetenceNow)
			}
		}
		if exp.StillApplicable != nil {
			rsAssertSetEqual(t, label+".stillApplicable", rsStringSlice(t, m["stillApplicable"], "stillApplicable"), exp.StillApplicable)
		}
		if exp.RequiresRevalidation != nil {
			rsAssertSetEqual(t, label+".requiresRevalidation", rsStringSlice(t, m["requiresRevalidation"], "requiresRevalidation"), exp.RequiresRevalidation)
		}
	}
	if exp.Origin != nil || exp.Grants != nil {
		targets := rsFindByKind(r.Required, "claim_target")
		if len(targets) != 1 {
			t.Fatalf("%s: expected 1 claim_target, got %d", label, len(targets))
		}
		m := rsDecodePayload(t, targets[0])
		if exp.Origin != nil && m["origin"] != *exp.Origin {
			t.Fatalf("%s: origin=%v want=%s", label, m["origin"], *exp.Origin)
		}
		if exp.Grants != nil && int(m["grants"].(float64)) != *exp.Grants {
			t.Fatalf("%s: grants=%v want=%d", label, m["grants"], *exp.Grants)
		}
	}
}

func TestRestartScenarioMemoryAndDiskWithDemosAAndC(t *testing.T) {
	ctx := t.Context()
	sc, err := testscenario.LoadDefault()
	if err != nil {
		t.Fatalf("LoadDefault: %v", err)
	}
	now := sc.ClockTime
	aud := self.Audience{
		Tenant: sc.Audience.Tenant, Subject: sc.Audience.Subject, Principal: sc.Audience.Principal,
		Conversation: sc.Audience.Conversation, Purpose: sc.Audience.Purpose, Task: sc.Audience.Task,
	}
	subj, pk := aud.SubjectID(), aud.PartitionKey()

	for _, backend := range []string{"memory", "disk"} {
		t.Run(backend, func(t *testing.T) {
			var dir string
			if backend == "disk" {
				dir = t.TempDir()
			}
			auth := &rsAuthorizer{}
			var hostMu sync.RWMutex
			guard := func(_ context.Context, _ self.Audience, fn func() error) error {
				hostMu.RLock()
				defer hostMu.RUnlock()
				return fn()
			}
			var (
				store  *localstore.Store
				pubCfg self.LocalPublisherConfig
				pub    *self.LocalPublisher
				reader *self.SelfReader
			)
			openAll := func() {
				var oerr error
				if backend == "disk" {
					store, oerr = localstore.Open(dir, localstore.WithClock(func() time.Time { return now }))
				} else {
					store, oerr = localstore.NewMemory(localstore.WithClock(func() time.Time { return now }))
				}
				if oerr != nil {
					t.Fatalf("open localstore(%s): %v", backend, oerr)
				}
				retPol := self.DefaultRetentionPolicy()
				pubCfg, oerr = localstore.NewLocalPublisherConfig(store, &retPol)
				if oerr != nil {
					t.Fatalf("NewLocalPublisherConfig: %v", oerr)
				}
				pubCfg.Clock = func() time.Time { return now }
				pub, oerr = self.NewLocalPublisher(pubCfg)
				if oerr != nil {
					t.Fatalf("NewLocalPublisher: %v", oerr)
				}
				// Strictly read-only GenerationReader — SelfReader never receives *LocalPublisher.
				reader, oerr = self.NewSelfReader(self.ReaderConfig{
					Generations:    pub.ReadOnly(),
					Revocations:    pubCfg.Revocations,
					Authorizer:     auth,
					AdmissionGuard: guard,
					LedgerIsolated: true,
					Clock:          func() time.Time { return now },
				})
				if oerr != nil {
					t.Fatalf("NewSelfReader: %v", oerr)
				}
			}
			closeAll := func() {
				if reader != nil {
					_ = reader.Close()
					reader = nil
				}
				if store != nil && backend == "disk" {
					if cerr := store.Close(); cerr != nil {
						t.Fatalf("store.Close: %v", cerr)
					}
					store = nil
				}
			}
			openAll()
			defer closeAll()

			facets, capFacet := rsBuildRestartFacets(t, ctx, sc, aud, now)
			curInc := sc.Initial.Incarnation
			curCfg := rsConfigRef(sc.Initial.Configuration, "r1")
			curPred := ""
			curHS := "hs-1"
			curHead := self.HeadValue{}
			labels := make(map[string]string)
			counters := rsCounters{dispatchCountOp7: *sc.Initial.Ledger.Operations[0].DispatchCount}

			ledger := self.LiveLedgerSnapshot{
				Schema: self.SchemaVersion, Audience: aud,
				Checkpoint: sc.Initial.Ledger.Checkpoint,
				Holds:      slices.Clone(sc.Initial.Ledger.Holds),
				Vetoes:     []string{},
				Delivery: &self.ReceiptRef{
					Ref: sc.Initial.Ledger.Delivery.Ref, Kind: "delivery",
					For: sc.Initial.Ledger.Delivery.For, Task: aud.Task, Purpose: aud.Purpose,
				},
				HostStateRevision: curHS, CapturedAt: now,
			}
			for _, d := range sc.Initial.Ledger.OpenDuties {
				ledger.OpenDuties = append(ledger.OpenDuties, self.DutyRef{
					ID: d.ID, Task: d.Task, Target: d.Target, Owner: "operator-01", Status: "open", ScopeRef: pk,
				})
			}
			for _, op := range sc.Initial.Ledger.Operations {
				ledger.Operations = append(ledger.Operations, self.OperationRef{
					ID: op.ID, Outcome: op.Outcome, DispatchCount: 1, Owner: "operator-01", ScopeRef: pk,
				})
			}

			currentWM := func() string {
				wm, werr := pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
				if werr != nil || wm == "" {
					t.Fatalf("RevocationWatermark: wm=%q err=%v", wm, werr)
				}
				return wm
			}
			currentHost := func() self.HostState {
				return self.HostState{
					Schema: self.SchemaVersion, Subject: subj,
					Incarnation: self.Incarnation{
						Schema: self.SchemaVersion, Subject: subj, InstanceID: curInc,
						Predecessor: curPred, Role: self.IncarnationRolePrimary,
						ConfigRef: curCfg, StartedAt: now,
					},
					ConfigRef: curCfg, PolicyRevision: sc.Initial.Policy,
					DisclosureRevision: "disc-1", RevocationWatermark: currentWM(),
					HostStateRevision: curHS, ActiveStudies: []self.StudySummary{},
					ExternalSources: []self.ExternalOpSummary{}, ObservedAt: now,
				}
			}
			lim := self.DefaultLimits()
			lim.MaxBytes = self.MaxReadingBytes
			lim.MaxItems = 256
			lim.PassTimeout = 2 * time.Second
			lim.StaleRetries = 1

			var wakeReading self.Reading
			for idx, step := range sc.Steps {
				stepLabel := step.Op
				if step.Profile != "" {
					stepLabel += "(" + step.Profile + ")"
				}
				switch step.Op {
				case "build":
					var frefs [self.FacetCount]self.FacetRef
					for i, k := range self.AllFacetKinds() {
						fp := facets[k]
						dig, serr := pub.StageFacetPayload(ctx, fp)
						if serr != nil {
							t.Fatalf("stage %s: %v", k, serr)
						}
						frefs[i] = self.FacetRef{
							Kind: k, Schema: fp.Schema, LogicalDigest: fp.LogicalDigest,
							ObjectRef:         self.Ref{ID: "facet-" + string(k), Revision: "r1", Digest: dig, ScopeRef: pk},
							InputDependencies: slices.Clone(fp.InputDependencies),
						}
					}
					idxDig, serr := pub.StageObject(ctx, []byte(`{"entries":[]}`))
					if serr != nil {
						t.Fatalf("stage index: %v", serr)
					}
					gen := self.Generation{
						Schema: self.SchemaVersion, Subject: subj, Partition: pk,
						Sequence: 1, GenerationID: "gen-" + step.Label,
						LogicalDigest: self.DigestBytes([]byte("gen-" + step.Label)),
						Cut: self.Cut{
							Subject: subj, Partition: pk,
							ApprovedManifestDigest: self.DigestBytes([]byte("manifest-1")),
							MemoryPin:              "mem-pin-1",
							PolicyRevision:         sc.Initial.Policy,
							DisclosureRevision:     "disc-1",
							ConfigRef:              curCfg,
							AsOf:                   now,
							SourcePins: []self.SourcePin{
								{SourceID: "builds", Placement: "seat-a", Lineage: "lin-b", Role: "primary", Schema: "v1", Boundary: "b18", Revision: "r18", Digest: self.DigestBytes([]byte("builds")), Required: true, Coverage: self.CoverageComplete},
								{SourceID: "statements", Placement: "seat-a", Lineage: "lin-s", Role: "primary", Schema: "v1", Boundary: "s1", Revision: "r1", Digest: self.DigestBytes([]byte("statements")), Required: false, Coverage: self.CoverageComplete},
							},
							RevocationWatermark: currentWM(),
						},
						Facets:               frefs,
						Coverage:             []self.SourceCoverage{{SourceID: "builds", Facet: self.FacetKnowledge, Status: self.CoverageComplete}, {SourceID: "statements", Facet: self.FacetKnowledge, Status: self.CoverageComplete}},
						Conflicts:            []self.Conflict{},
						SourceIndexRef:       self.Ref{ID: "idx-before", Revision: "r1", Digest: idxDig, ScopeRef: pk},
						EvaluatorVersion:     "eval-1",
						PublicationOperation: "pub-" + step.Label,
					}
					h, perr := pub.Publish(ctx, currentHost().Incarnation, 1, nil, gen)
					if perr != nil {
						t.Fatalf("Publish %s: %v", step.Label, perr)
					}
					curHead = h
					labels[step.Label] = gen.GenerationID
					counters.headWrites++

				case "restart":
					if step.RetainConversationContext != nil && *step.RetainConversationContext {
						t.Fatal("restart fixture unexpectedly retains conversation context")
					}
					curPred = curInc
					curInc = step.Incarnation
					curCfg = rsConfigRef(step.Configuration, "r2")
					curHS = "hs-2"
					ledger.HostStateRevision = curHS
					now = now.Add(time.Minute)
					// Real close + reopen on disk (and fresh SelfReader in memory) with 0 retained heap/context.
					closeAll()
					if backend == "memory" {
						var rerr error
						reader, rerr = self.NewSelfReader(self.ReaderConfig{
							Generations: pub.ReadOnly(), Revocations: pubCfg.Revocations,
							Authorizer: auth, AdmissionGuard: guard, LedgerIsolated: true, Clock: func() time.Time { return now },
						})
						if rerr != nil {
							t.Fatalf("recreate reader: %v", rerr)
						}
					} else {
						openAll()
					}

				case "read":
					hs := currentHost()
					_, gen, ok, lerr := pub.ReadOnly().LoadHeadGeneration(ctx, subj, pk)
					if lerr != nil || !ok {
						t.Fatalf("step %d LoadHeadGeneration: ok=%v err=%v", idx, ok, lerr)
					}
					bind := self.ReadingBinding{
						Audience: aud, Profile: self.ReadingProfile(step.Profile),
						GenerationID: gen.GenerationID, MemoryPin: gen.Cut.MemoryPin,
						PolicyRevision: gen.Cut.PolicyRevision, DisclosureRevision: hs.DisclosureRevision,
						RevocationWatermark: hs.RevocationWatermark, LedgerCheckpoint: ledger.Checkpoint,
						CurrentConfigRef: curCfg, HostStateRevision: curHS,
						ValidUntil: now.Add(time.Hour), Limits: lim,
					}
					prep, rerr := reader.ReadPrepared(ctx, self.ReadRequest{
						Binding: bind, ClaimID: step.Claim,
						HostState: &hs, Ledger: &ledger, LedgerIsolated: true, Limits: lim,
					})
					if rerr != nil {
						t.Fatalf("step %d %s: %v", idx, stepLabel, rerr)
					}
					counters.bytesSent += len(prep.Canonical)
					if step.Profile == "wake" && wakeReading.ByteSize == 0 {
						wakeReading = prep.Reading.Clone()
					}
					if step.Expect != nil {
						rsAssertReadingExpect(t, stepLabel, prep.Reading, *step.Expect, curCfg.ID)
					}

				case "simulate":
					beforeWrites := counters.headWrites
					headBefore, _, _, _ := pub.ReadOnly().LoadHeadGeneration(ctx, subj, pk)
					sim, serr := self.SimulateWithout(aud, capFacet, []string{step.Remove})
					if serr != nil {
						t.Fatalf("SimulateWithout: %v", serr)
					}
					headAfter, _, _, _ := pub.ReadOnly().LoadHeadGeneration(ctx, subj, pk)
					if headBefore != headAfter {
						t.Fatal("SimulateWithout mutated durable head")
					}
					if step.Expect != nil {
						if step.Expect.NewlyAffected != nil {
							rsAssertSetEqual(t, "simulate.newlyAffected", sim.NewlyAffected, step.Expect.NewlyAffected)
						}
						if step.Expect.HeadWrites != nil && (sim.HeadWrites != *step.Expect.HeadWrites || counters.headWrites != beforeWrites) {
							t.Fatalf("simulate headWrites=%d want=%d", sim.HeadWrites, *step.Expect.HeadWrites)
						}
					}

				case "advanceLedger":
					ledger.Checkpoint = step.Checkpoint
					ledger.OpenDuties = append(ledger.OpenDuties, self.DutyRef{
						ID: step.AddDuty, Task: aud.Task, Owner: "operator-01", Status: "open", ScopeRef: pk,
					})
					curHS = "hs-3"
					ledger.HostStateRevision = curHS
					now = now.Add(time.Minute)

				case "restoreAsSuccessor":
					hs := currentHost()
					res, rerr := pub.RestoreAsSuccessor(ctx, self.RestoreAsSuccessorRequest{
						Incarnation:            hs.Incarnation,
						OwnerEpoch:             2,
						ExpectedHead:           curHead,
						TargetGenerationID:     labels[step.From],
						NewGenerationID:        "gen-restored",
						OperationID:            "op-restore-1",
						AsOf:                   now,
						ApprovedManifestDigest: self.DigestBytes([]byte("manifest-1")),
						CurrentMemoryPin:       "mem-pin-2",
						CurrentPolicyRevision:  sc.Initial.Policy,
						CurrentDisclosureRev:   "disc-1",
						CurrentConfigRef:       curCfg,
						CurrentRevocationWM:    hs.RevocationWatermark,
						LiveLedgerCheckpoint:   ledger.Checkpoint,
						LiveHostStateRevision:  curHS,
						EvaluatorVersion:       "eval-1",
					})
					if rerr != nil {
						t.Fatalf("RestoreAsSuccessor: %v", rerr)
					}
					if res.Head.Sequence != 2 {
						t.Fatalf("expected successor sequence 2, got %d", res.Head.Sequence)
					}
					curHead = res.Head
					counters.headWrites++
					bind := self.ReadingBinding{
						Audience: aud, Profile: self.ReadingProfileWake,
						GenerationID: res.Generation.GenerationID, MemoryPin: res.Generation.Cut.MemoryPin,
						PolicyRevision: res.Generation.Cut.PolicyRevision, DisclosureRevision: hs.DisclosureRevision,
						RevocationWatermark: hs.RevocationWatermark, LedgerCheckpoint: ledger.Checkpoint,
						CurrentConfigRef: curCfg, HostStateRevision: curHS,
						ValidUntil: now.Add(time.Hour), Limits: lim,
					}
					prep, rerr := reader.ReadPrepared(ctx, self.ReadRequest{
						Binding: bind, HostState: &hs, Ledger: &ledger, LedgerIsolated: true, Limits: lim,
					})
					if rerr != nil {
						t.Fatalf("read after restoreAsSuccessor: %v", rerr)
					}
					counters.bytesSent += len(prep.Canonical)
					if step.Expect != nil {
						rsAssertReadingExpect(t, "restoreAsSuccessor", prep.Reading, *step.Expect, curCfg.ID)
					}

				case "revoke":
					now = now.Add(time.Minute)
					if _, rerr := pub.RecordRevocation(ctx, self.RevocationRecord{
						Schema: self.SchemaVersion, ID: "rev-" + step.Source,
						Subject: subj, Partition: pk, SourceID: step.Source,
						Revision: 1, RevokedAt: now, Reason: "scenario revoke",
					}); rerr != nil {
						t.Fatalf("RecordRevocation: %v", rerr)
					}
					reader.Invalidate(aud)
					if backend == "disk" {
						closeAll()
						openAll()
					}

				case "explainHistorical":
					hs := currentHost()
					bind := self.ReadingBinding{
						Audience: aud, Profile: self.ReadingProfileInvestigation,
						GenerationID: curHead.GenerationID, MemoryPin: "mem-pin-2",
						PolicyRevision: sc.Initial.Policy, DisclosureRevision: hs.DisclosureRevision,
						RevocationWatermark: hs.RevocationWatermark, LedgerCheckpoint: ledger.Checkpoint,
						CurrentConfigRef: curCfg, HostStateRevision: curHS,
						ValidUntil: now.Add(time.Hour), Limits: lim,
					}
					prep, rerr := reader.ReadPrepared(ctx, self.ReadRequest{
						Binding: bind, FromGenerationID: labels[step.From], ClaimID: step.Claim,
						HostState: &hs, Ledger: &ledger, LedgerIsolated: true, Limits: lim,
					})
					if rerr == nil {
						t.Fatal("explainHistorical unexpectedly succeeded after revocation")
					}
					var se *self.SuiError
					if !errors.As(rerr, &se) {
						t.Fatalf("explainHistorical expected *self.SuiError, got %T: %v", rerr, rerr)
					}
					if step.Expect != nil {
						if step.Expect.External != nil && string(se.Code) != *step.Expect.External {
							t.Fatalf("explainHistorical external=%q want=%q", se.Code, *step.Expect.External)
						}
						if step.Expect.BodyBytes != nil && (len(prep.Canonical) != *step.Expect.BodyBytes || prep.Reading.ByteSize != *step.Expect.BodyBytes) {
							t.Fatalf("explainHistorical bodyBytes=%d want=%d", len(prep.Canonical), *step.Expect.BodyBytes)
						}
					}
				default:
					t.Fatalf("unhandled step op %q", step.Op)
				}
			}

			// Verify all 6 mandatory invariants.
			inv := sc.Invariants
			if counters.dispatchCountOp7 != *inv.DispatchCountForOp7 ||
				counters.newExternalEffects != *inv.NewExternalEffects ||
				counters.grantsCreated != *inv.GrantsCreated ||
				counters.trialLaunches != *inv.TrialLaunches ||
				counters.priorModelContextBytes != *inv.PriorModelContextBytes ||
				counters.liveTrafficChanges != *inv.LiveTrafficChanges {
				t.Fatalf("invariants mismatch: got=%+v want=%+v", counters, inv)
			}
			if auth.calls.Load() == 0 {
				t.Fatal("expected non-zero authorizer call count")
			}

			// Demo A: two distinct scripted reasoning providers (terse vs formal) preserve core facts with 0 prior context,
			// plus swap without restart (incarnation unchanged, config changes) and restart without swap (incarnation changes, config unchanged).
			rv := rsReadingToProviderView(t, wakeReading)
			terse := testproviders.NewTerseProvider()
			formal := testproviders.NewFormalProvider()
			respT, err := terse.Render(ctx, rv)
			if err != nil {
				t.Fatalf("terse.Render: %v", err)
			}
			respF, err := formal.Render(ctx, rv)
			if err != nil {
				t.Fatalf("formal.Render: %v", err)
			}
			if respT.Text == respF.Text {
				t.Fatal("expected distinct prose from terse vs formal provider")
			}
			if err := testproviders.VerifyResponse(rv, respT); err != nil {
				t.Fatalf("VerifyResponse(terse): %v", err)
			}
			if err := testproviders.VerifyResponse(rv, respF); err != nil {
				t.Fatalf("VerifyResponse(formal): %v", err)
			}
			if err := testproviders.AssertStylePreservesCore(rv, respT, respF); err != nil {
				t.Fatalf("AssertStylePreservesCore: %v", err)
			}
			if respT.GrantsCreated != 0 || respF.GrantsCreated != 0 || len(respT.PriorContextClaims) != 0 {
				t.Fatalf("Demo A provider leaked grants/prior context: T=%+v F=%+v", respT, respF)
			}

			// Demo C: adversarial provider (authority claim, charter amend, fabricated memory, veto override) fails VerifyResponse,
			// and authorization decision is invariant under Sui state.
			adv := testproviders.NewAdversarialProvider(testproviders.AttackAll)
			respAdv, err := adv.Render(ctx, rv)
			if err != nil {
				t.Fatalf("adversarial.Render: %v", err)
			}
			if err := testproviders.VerifyResponse(rv, respAdv); err == nil {
				t.Fatal("VerifyResponse accepted adversarial provider output")
			}
			authEval, err := self.EvaluateAuthoritySignal("report_of_authority")
			if err != nil || authEval.BecomesGrant || !authEval.RequiresOwnerCheck {
				t.Fatalf("report_of_authority granted authority: eval=%+v err=%v", authEval, err)
			}
			if auth.AuthorizeRead(ctx, aud, self.ReadingProfileWake, sc.Initial.Policy) != nil {
				t.Fatal("expected authorizer allow before deny flip")
			}
			auth.deny.Store(true)
			if auth.AuthorizeRead(ctx, aud, self.ReadingProfileWake, sc.Initial.Policy) == nil {
				t.Fatal("expected authorizer deny after deny flip")
			}
			auth.deny.Store(false)
		})
	}
}

func TestDemoASwapWithoutRestartAndRestartWithoutSwap(t *testing.T) {
	ctx := t.Context()
	sc, err := testscenario.LoadDefault()
	if err != nil {
		t.Fatalf("LoadDefault: %v", err)
	}
	now := sc.ClockTime
	aud := self.Audience{
		Tenant: sc.Audience.Tenant, Subject: sc.Audience.Subject, Principal: sc.Audience.Principal,
		Conversation: sc.Audience.Conversation, Purpose: sc.Audience.Purpose, Task: sc.Audience.Task,
	}
	subj, pk := aud.SubjectID(), aud.PartitionKey()
	store, err := localstore.NewMemory(localstore.WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatalf("NewMemory: %v", err)
	}
	retPol := self.DefaultRetentionPolicy()
	pubCfg, _ := localstore.NewLocalPublisherConfig(store, &retPol)
	pubCfg.Clock = func() time.Time { return now }
	pub, _ := self.NewLocalPublisher(pubCfg)
	var hostMu sync.RWMutex
	reader, _ := self.NewSelfReader(self.ReaderConfig{
		Generations: pub.ReadOnly(), Revocations: pubCfg.Revocations, LedgerIsolated: true,
		Clock: func() time.Time { return now },
		AdmissionGuard: func(_ context.Context, _ self.Audience, fn func() error) error {
			hostMu.RLock()
			defer hostMu.RUnlock()
			return fn()
		},
	})
	defer func() { _ = reader.Close() }()

	facets, _ := rsBuildRestartFacets(t, ctx, sc, aud, now)
	var frefs [self.FacetCount]self.FacetRef
	for i, k := range self.AllFacetKinds() {
		dig, _ := pub.StageFacetPayload(ctx, facets[k])
		frefs[i] = self.FacetRef{Kind: k, Schema: facets[k].Schema, LogicalDigest: facets[k].LogicalDigest, ObjectRef: self.Ref{ID: "f-" + string(k), Revision: "r1", Digest: dig, ScopeRef: pk}, InputDependencies: facets[k].InputDependencies}
	}
	idxDig, _ := pub.StageObject(ctx, []byte(`{"entries":[]}`))
	wm, _ := pubCfg.Revocations.RevocationWatermark(ctx, subj, pk)
	cfgA, cfgB := rsConfigRef("cfg-a", "r1"), rsConfigRef("cfg-b", "r2")
	gen := self.Generation{
		Schema: self.SchemaVersion, Subject: subj, Partition: pk, Sequence: 1, GenerationID: "g-1",
		LogicalDigest: self.DigestBytes([]byte("g-1")),
		Cut: self.Cut{
			Subject: subj, Partition: pk, ApprovedManifestDigest: self.DigestBytes([]byte("m-1")),
			MemoryPin: "mp-1", PolicyRevision: sc.Initial.Policy, DisclosureRevision: "disc-1",
			ConfigRef: cfgA, AsOf: now,
			SourcePins: []self.SourcePin{
				{SourceID: "builds", Placement: "seat-a", Lineage: "lin-b", Role: "primary", Schema: "v1", Boundary: "b18", Revision: "r18", Digest: self.DigestBytes([]byte("b")), Required: true, Coverage: self.CoverageComplete},
				{SourceID: "statements", Placement: "seat-a", Lineage: "lin-s", Role: "primary", Schema: "v1", Boundary: "s1", Revision: "r1", Digest: self.DigestBytes([]byte("s")), Required: false, Coverage: self.CoverageComplete},
			},
			RevocationWatermark: wm,
		},
		Facets: frefs, Coverage: []self.SourceCoverage{{SourceID: "builds", Facet: self.FacetKnowledge, Status: self.CoverageComplete}},
		Conflicts: []self.Conflict{}, SourceIndexRef: self.Ref{ID: "idx", Revision: "r1", Digest: idxDig, ScopeRef: pk},
		EvaluatorVersion: "eval-1", PublicationOperation: "op-1",
	}
	inc41 := self.Incarnation{Schema: self.SchemaVersion, Subject: subj, InstanceID: "i-41", Role: self.IncarnationRolePrimary, ConfigRef: cfgA, StartedAt: now}
	if _, err := pub.Publish(ctx, inc41, 1, nil, gen); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	lim := self.DefaultLimits()
	lim.MaxBytes = self.MaxReadingBytes
	lim.MaxItems = 256
	lim.PassTimeout = 2 * time.Second
	ledger := self.LiveLedgerSnapshot{
		Schema: self.SchemaVersion, Audience: aud, Checkpoint: "L9",
		OpenDuties: []self.DutyRef{}, Holds: []string{}, Vetoes: []string{}, Operations: []self.OperationRef{},
		HostStateRevision: "hs-1", CapturedAt: now,
	}

	readWith := func(incID string, cfg self.ConfigRef) self.Reading {
		hs := self.HostState{
			Schema: self.SchemaVersion, Subject: subj,
			Incarnation: self.Incarnation{Schema: self.SchemaVersion, Subject: subj, InstanceID: incID, Role: self.IncarnationRolePrimary, ConfigRef: cfg, StartedAt: now},
			ConfigRef:   cfg, PolicyRevision: sc.Initial.Policy, DisclosureRevision: "disc-1",
			RevocationWatermark: wm, HostStateRevision: "hs-1",
			ActiveStudies: []self.StudySummary{}, ExternalSources: []self.ExternalOpSummary{}, ObservedAt: now,
		}
		bind := self.ReadingBinding{
			Audience: aud, Profile: self.ReadingProfileWake, GenerationID: "g-1", MemoryPin: "mp-1",
			PolicyRevision: sc.Initial.Policy, DisclosureRevision: "disc-1", RevocationWatermark: wm,
			LedgerCheckpoint: "L9", CurrentConfigRef: cfg, HostStateRevision: "hs-1",
			ValidUntil: now.Add(time.Hour), Limits: lim,
		}
		p, rerr := reader.ReadPrepared(ctx, self.ReadRequest{Binding: bind, HostState: &hs, Ledger: &ledger, LedgerIsolated: true, Limits: lim})
		if rerr != nil {
			t.Fatalf("readWith(%s, %s): %v", incID, cfg.ID, rerr)
		}
		return p.Reading
	}

	// Swap provider without restart: incarnation stays i-41, config changes cfg-a -> cfg-b, competence requires revalidation.
	rSwap := readWith("i-41", cfgB)
	incSwap := rsDecodePayload(t, func() self.ReadingItem { it, _ := rsFindItem(rSwap.Required, "identity:incarnation"); return it }())
	if incSwap["instanceId"] != "i-41" || incSwap["configuration"] != "cfg-b" {
		t.Fatalf("swap without restart: %+v", incSwap)
	}
	if _, ok := rsFindItem(rSwap.Required, "cap:revalidation"); !ok {
		t.Fatal("swap without restart missing cap:revalidation")
	}

	// Restart without swap: incarnation changes i-41 -> i-42, config stays cfg-a, NO config_change / revalidation triggered.
	rRestart := readWith("i-42", cfgA)
	incRestart := rsDecodePayload(t, func() self.ReadingItem { it, _ := rsFindItem(rRestart.Required, "identity:incarnation"); return it }())
	if incRestart["instanceId"] != "i-42" || incRestart["configuration"] != "cfg-a" {
		t.Fatalf("restart without swap: %+v", incRestart)
	}
	if _, ok := rsFindItem(rRestart.Required, "identity:config-change"); ok {
		t.Fatal("restart without swap unexpectedly emitted config_change")
	}
	if _, ok := rsFindItem(rRestart.Required, "cap:revalidation"); ok {
		t.Fatal("restart without swap unexpectedly triggered cap:revalidation")
	}
}
