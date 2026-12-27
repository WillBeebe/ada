package self

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
)

type stubExpReader struct {
	mu      sync.Mutex
	calls   int
	entries []DevelopmentEntry
	cov     SourceCoverage
	err     error
}

func (s *stubExpReader) ReadDevelopment(_ context.Context, _ Audience, _ Limits) ([]DevelopmentEntry, SourceCoverage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.err != nil {
		return nil, SourceCoverage{}, s.err
	}
	return cloneSlice(s.entries), s.cov, nil
}

type mutTrackingGenReader struct {
	*rtMemStore
	headReads int
	genReads  int
	objReads  int
}

func (m *mutTrackingGenReader) LoadHeadGeneration(ctx context.Context, subj Subject, pk string) (HeadValue, Generation, bool, error) {
	m.headReads++
	return m.rtMemStore.LoadHeadGeneration(ctx, subj, pk)
}

func (m *mutTrackingGenReader) LoadGeneration(ctx context.Context, subj Subject, pk, genID string) (Generation, error) {
	m.genReads++
	return m.rtMemStore.LoadGeneration(ctx, subj, pk, genID)
}

func (m *mutTrackingGenReader) LoadObject(ctx context.Context, subj Subject, pk string, dig Digest) ([]byte, error) {
	m.objReads++
	return m.rtMemStore.LoadObject(ctx, subj, pk, dig)
}

func expCapEntry(capName, model string, sources []string, avail, comp, afford, fit string, lims []LimitationEntry, fbs []FallbackOption) CapabilityEntry {
	reading := NewCapabilityReading(capName, rtNow())
	reading.Availability = avail
	reading.Competence = comp
	reading.Affordability = afford
	reading.Fit = fit
	prof := CompetenceProfile{
		Schema: SchemaVersion,
		Key: CompetenceKey{
			Capability:         capName,
			WorkloadDefinition: "wl-1",
			ModelProfile:       model,
			PolicyProfile:      "policy-1",
			ToolProfile:        "tools-1",
			Environment:        "env-1",
			EvaluationMethod:   "eval-1",
			Population:         "pop-1",
		},
		Counts:         CompetenceCounts{Unit: "trials", Eligible: 10, Pass: 9, Fail: 1, Abstain: 0},
		SamplingWindow: "w-1",
		Provenance:     "test",
		ObservedAt:     rtNow(),
		Limitations:    []string{},
		Fallbacks:      []string{},
		EvidenceRefs:   []Ref{},
	}
	reading.Profile = &prof
	return CapabilityEntry{
		Capability:          capName,
		Reading:             reading,
		AvailabilityStatus:  AvailabilityStatus{Capability: capName, Availability: avail, Reason: "measured"},
		AffordabilityStatus: AffordabilityStatus{Capability: capName, Affordability: afford, Reason: "within_budget"},
		FitStatus:           FitStatus{Capability: capName, Fit: fit, HasObservation: true, Appropriate: fit == "appropriate", ModelProfile: model, Reason: "assessed"},
		HistoricalProfiles:  []CompetenceProfile{prof},
		SourceIDs:           slices.Clone(sources),
		UnkeyedAggregates:   []UnkeyedAggregate{},
		RateSummaries:       []CompetenceRateSummary{},
		Compatibility: []CompatibilityVerdict{{
			Key: prof.Key, Compatible: true, StillApplicable: true, Reason: "exact match", Diagnostic: string(CoverageComplete),
		}},
		Limitations: lims,
		Fallbacks:   fbs,
	}
}

func TestSelfExplainerExplainWhyAndC10NonOracle(t *testing.T) {
	ctx := t.Context()
	cfg := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	aud := rtAudience("task-1")
	otherAud := rtAudience("task-2")
	subj, pk := aud.SubjectID(), aud.PartitionKey()

	buildWorld := func(t *testing.T, withHidden bool) (*rtMemStore, *SelfReader, *SelfExplainer, ReadingBinding, HostState, LiveLedgerSnapshot, Ref, Ref, Ref, Ref) {
		t.Helper()
		store := newRTMemStore()
		evMethod := rtRef("method-independent", "r1", pk)
		evMethodRev := rtRef("method-revoked", "r1", pk)
		evPub := rtRef("ev-pub", "r1", pk)
		evCon := rtRef("ev-con", "r1", pk)
		evRevLbl := rtRef("ev-rev-lbl", "r1", pk)

		cBase := rtMakeClaim(aud, "c-base", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"fact":"base"}`, nil)
		cBase.MethodRef = &evMethod
		cBase.Supporting = []Ref{evPub}
		cBase.Contrary = []Ref{evCon}
		cBaseRef, err := ClaimRef(cBase)
		if err != nil {
			t.Fatal(err)
		}

		cTop := rtMakeClaim(aud, "c-top", "r1", OriginInferred, FindingSupported, CurrencyCurrent, `{"fact":"top"}`, nil)
		cTop.MethodRef = &evMethod
		cTop.DependsOn = []Ref{cBaseRef}
		cTopRef, err := ClaimRef(cTop)
		if err != nil {
			t.Fatal(err)
		}

		cGrand := rtMakeClaim(aud, "c-grand", "r1", OriginInferred, FindingSupported, CurrencyCurrent, `{"fact":"grand"}`, nil)
		cGrand.MethodRef = &evMethod
		cGrand.DependsOn = []Ref{cTopRef}
		cGrandRef := cRefOrPanic(t, cGrand)

		cSupClean := rtMakeClaim(aud, "c-sup-clean", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"fact":"sup-ok"}`, nil)
		cSupCleanRef := cRefOrPanic(t, cSupClean)

		claims := []Claim{cBase, cTop, cSupClean, cGrand}
		var conflicts []Conflict
		var denied []string

		cRev := rtMakeClaim(aud, "c-revoked", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"secret":"rev"}`, nil)
		cRevRef, _ := ClaimRef(cRev)
		cLbl := rtMakeClaim(aud, "c-label-revoked", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"secret":"lbl"}`, nil)
		cLblRef, _ := ClaimRef(cLbl)
		cDepRev := rtMakeClaim(aud, "c-depends-on-revoked", "r1", OriginInferred, FindingSupported, CurrencyCurrent, `{"secret":"upstream"}`, nil)
		cDepRev.DependsOn = []Ref{cRevRef}
		cDepRevRef, _ := ClaimRef(cDepRev)
		cTransRev := rtMakeClaim(aud, "c-trans-revoked", "r1", OriginInferred, FindingSupported, CurrencyCurrent, `{"secret":"transitive"}`, nil)
		cTransRev.DependsOn = []Ref{cDepRevRef}
		cDenied := rtMakeClaim(aud, "c-denied", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"secret":"denied"}`, nil)
		cEvLbl := rtMakeClaim(aud, "c-ev-lbl-rev", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"secret":"ev-lbl"}`, nil)
		cEvLbl.MethodRef = &evMethodRev
		cEvLbl.Supporting = []Ref{evRevLbl}

		objs := []IntentionEntry{{
			Objective: Objective{
				Schema: SchemaVersion, ID: "obj-visible", Kind: ObjectiveAssigned,
				Reason: "deliver review", PrioritySource: "owner", OwnerRefs: []Ref{rtRef("own-1", "r1", pk)},
				PlanLinks: []string{"plan-1"}, TaskLinks: []string{"task-1"}, ScopeRef: pk,
			},
			Origin: OriginObserved, Owed: true, DutyStatus: "open", Links: []SourceNativeLink{},
		}}
		caps := []CapabilityEntry{
			expCapEntry("verification", "cfg-a", []string{"builds"}, "available", "capable", "affordable", "appropriate",
				[]LimitationEntry{{
					ID: "lim-latency", Capability: "verification", Severity: "advisory", Reason: "cold start",
					ObservedAt: rtNow(), EvidenceRefs: []Ref{evPub},
				}},
				[]FallbackOption{{
					ID: "fb-fast", ForCapability: "verification", FallbackCapability: "quick-check",
					Condition: "degraded", Priority: 1, RequiredComponents: []string{"quick-check"},
				}},
			),
			expCapEntry("quick-check", "cfg-a", []string{"builds"}, "available", "capable", "affordable", "appropriate", nil, nil),
		}
		habits := []HabitEntry{{
			ID: "hab-visible", Summary: "run offline vet", ScopeRef: pk, Stage: DevAdopted,
			EvidenceRefs: []Ref{evPub}, AdoptionRef: &evMethod,
		}}
		relEntries := []RelationshipEntry{{
			Schema: SchemaVersion, ID: "rel-visible", Counterparty: "peer-1", AttributedRole: "reviewer",
			ScopeRef: pk, Preferences: []Preference{{
				ID: "pref-visible", Kind: PreferenceExplicit, Key: "format", Value: "concise",
				Source: rtRef("src-pref", "r1", pk), ScopeRef: pk, DeclaredAt: rtNow(),
			}},
			InteractionRefs: []Ref{evPub}, DisclosureLabels: []string{"public"}, Uncertainty: "low",
		}}
		effPrefs := []Preference{relEntries[0].Preferences[0]}

		conflicts = append(conflicts, Conflict{
			ID: "cf-visible", Kind: "evidential", SourceID: "builds", Facet: FacetKnowledge,
			Refs: []Ref{cBaseRef}, Reason: "minor variance",
		})

		claimLabels := map[Ref][]string{}
		evidenceLabels := map[Ref][]string{}
		evidenceByRef := map[Ref]EvidenceRef{
			evPub: {Owner: "builds", RecordID: "ev-pub", Revision: "r1", Digest: evPub.Digest, Attribution: "independent", OccurredAt: rtNow(), ScopeRef: pk, LabelRefs: []string{"public"}},
			evCon: {Owner: "builds", RecordID: "ev-con", Revision: "r1", Digest: evCon.Digest, Attribution: "independent", OccurredAt: rtNow(), ScopeRef: pk, LabelRefs: []string{"public"}},
		}

		if withHidden {
			// In the hidden world, c-sup-clean supersedes the revoked claim and also carries a revoked contrary ref;
			// after scrubbing it must match cSupClean byte-for-byte with Supersedes==nil and no c-revoked leak.
			cSupHidden := rtMakeClaim(aud, "c-sup-clean", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"fact":"sup-ok"}`, &cRevRef)
			cSupHidden.Contrary = []Ref{cRevRef}
			cSupHiddenRef, _ := ClaimRef(cSupHidden)
			claims[2] = cSupHidden
			claims = append(claims, cRev, cLbl, cDepRev, cTransRev, cDenied, cEvLbl)
			claimLabels[cBaseRef] = []string{"public"}
			claimLabels[cTopRef] = []string{"public"}
			claimLabels[cGrandRef] = []string{"public"}
			claimLabels[cSupHiddenRef] = []string{"public"}
			claimLabels[cSupCleanRef] = []string{"public"}
			claimLabels[cLblRef] = []string{"lbl-secret"}
			evidenceLabels[evMethod] = []string{"public"}
			evidenceLabels[evRevLbl] = []string{"lbl-ev-secret"}
			evidenceByRef[evRevLbl] = EvidenceRef{
				Owner: "builds", RecordID: "ev-rev-lbl", Revision: "r1", Digest: evRevLbl.Digest,
				Attribution: "independent", OccurredAt: rtNow(), ScopeRef: pk, LabelRefs: []string{"lbl-ev-secret"},
			}
			// Sibling nectere_task NativeID and denied plan link on obj-visible must be stripped cleanly.
			objs[0].Links = append(objs[0].Links,
				SourceNativeLink{Role: "nectere_task", NativeID: "nt-sibling", Status: LinkStatusLinked},
				SourceNativeLink{Role: "plan", NativeID: "plan-secret", Status: LinkStatusLinked},
			)
			objs[0].Objective.PlanLinks = append(objs[0].Objective.PlanLinks, "plan-secret")
			objs = append(objs,
				IntentionEntry{
					Objective: Objective{
						Schema: SchemaVersion, ID: "obj-revoked-link", Kind: ObjectiveAssigned,
						Reason: "hidden task", PrioritySource: "rev-src", OwnerRefs: []Ref{rtRef("own-1", "r1", pk)},
						PlanLinks: []string{"plan-secret"}, TaskLinks: []string{"task-1"}, ScopeRef: pk,
					},
					Origin: OriginObserved, Owed: true, DutyStatus: "open",
					Links: []SourceNativeLink{{Role: "nectere_task", NativeID: "nt-secret", Status: LinkStatusLinked}},
				},
				IntentionEntry{
					Objective: Objective{
						Schema: SchemaVersion, ID: "obj-other-task", Kind: ObjectiveAssigned,
						Reason: "task-2 only", PrioritySource: "owner", OwnerRefs: []Ref{rtRef("own-1", "r1", pk)},
						PlanLinks: []string{}, TaskLinks: []string{"task-2"}, ScopeRef: pk,
					},
					Origin: OriginObserved, Owed: true, DutyStatus: "open", Links: []SourceNativeLink{},
				},
			)
			caps = append(caps, expCapEntry("revoked-cap", "cfg-a", []string{"rev-src"}, "available", "capable", "affordable", "appropriate", nil, nil))
			habits = append(habits, HabitEntry{
				ID: "hab-revoked", Summary: "secret habit", ScopeRef: pk, Stage: DevAdopted,
				EvidenceRefs: []Ref{cRevRef}, AdoptionRef: &evMethod,
			})
			relEntries = append(relEntries, RelationshipEntry{
				Schema: SchemaVersion, ID: "rel-hidden-lbl", Counterparty: "peer-x", AttributedRole: "x",
				ScopeRef: pk, Preferences: []Preference{}, InteractionRefs: []Ref{cRevRef},
				DisclosureLabels: []string{"lbl-secret"}, Uncertainty: "low",
			})
			effPrefs = append(effPrefs, Preference{
				ID: "pref-revoked", Kind: PreferenceExplicit, Key: "secret", Value: "hide",
				Source: cRevRef, ScopeRef: pk, DeclaredAt: rtNow(),
			})
			conflicts = append(conflicts,
				Conflict{ID: "cf-rev-src", Kind: "evidential", SourceID: "rev-src", Facet: FacetKnowledge, Refs: []Ref{cBaseRef}, Reason: "hidden src conflict"},
				Conflict{ID: "cf-rev-ref", Kind: "evidential", SourceID: "builds", Facet: FacetKnowledge, Refs: []Ref{cRevRef}, Reason: "hidden ref conflict"},
				Conflict{ID: "cf-trans-ref", Kind: "evidential", SourceID: "builds", Facet: FacetKnowledge, Refs: []Ref{cRefOrPanic(t, cTransRev)}, Reason: "hidden transitive conflict"},
			)
			denied = append(denied, "c-denied", "plan-secret")
		}

		charProf := CharacterProfile{
			Schema: SchemaVersion, ID: "char-1", Version: "v1", ScopeRef: pk,
			ApprovedBy: "operator-01", ApprovedAt: rtNow(),
			StyleTag: "direct", Directness: "direct", Humor: "minimal",
			ExplanatoryDepth: "balanced", DisagreementMode: "explicit",
			Collaboration: "peer", Portable: true, AllowedStyles: []string{"direct"},
			Traits: []CharacterTrait{},
		}
		charRef, err := charProf.CharacterRef()
		if err != nil {
			t.Fatal(err)
		}
		lin, err := NewLineage(subj, rtNow(), nil)
		if err != nil {
			t.Fatal(err)
		}
		idFacet := IdentityFacet{
			Schema: SchemaVersion, Subject: subj, Partition: pk, Audience: aud,
			Lineage:          lin,
			Incarnation:      Incarnation{Schema: SchemaVersion, Subject: subj, InstanceID: "i-41", Role: IncarnationRolePrimary, ConfigRef: cfg, StartedAt: rtNow()},
			Config:           CognitiveConfig{Schema: SchemaVersion, Ref: cfg, ModelProfile: "cfg-a", PolicyProfile: "policy-1", ToolProfile: "tools-1", Environment: "env-1"},
			Charter:          CharterRef{Ref: rtRef("charter-1", "r1", pk), Authority: ExternalHumanCharterAuthority, ApprovedAt: rtNow()},
			Character:        charRef,
			CharacterProfile: charProf,
			DevelopedHabits:  habits, InputDependencies: []string{"builds"}, Coverage: CoverageComplete,
		}
		knowFacet := KnowledgeFacet{
			Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
			ConfigRef: cfg, AsOf: rtNow(), Claims: claims, Edges: []ClaimEdge{}, Conflicts: conflicts, Coverage: []SourceCoverage{{SourceID: "builds", Facet: FacetKnowledge, Required: true, Status: CoverageComplete}},
		}
		intentFacet := IntentionFacet{
			Schema: SchemaVersion, Subject: subj, Partition: pk, ConfigRef: cfg,
			Objectives: objs, Coverage: []SourceCoverage{{SourceID: "intentions", Facet: FacetIntentions, Required: true, Status: CoverageComplete}}, ObservedAt: rtNow(),
		}
		capFacet := CapabilityFacet{
			Schema: SchemaVersion, Domain: DomainCapabilitiesFacet, Subject: subj, Partition: pk,
			PolicyRevision: "policy-1", ConfigRef: cfg, Context: ApplicabilityContext{ModelProfile: "cfg-a", MethodIrrelevance: map[string][]string{}},
			AsOf: rtNow(), Entries: caps, Dependencies: []CapabilityDependency{},
			Coverage: []SourceCoverage{{SourceID: "builds", Facet: FacetCapabilities, Required: true, Status: CoverageComplete}}, Conflicts: []Conflict{},
		}
		relFacet := RelationshipFacet{
			Schema: SchemaVersion, Subject: subj, Partition: pk, Audience: aud,
			Entries: relEntries, EffectivePreferences: effPrefs, Conflicts: []Conflict{},
			InputDependencies: []string{"builds"}, Coverage: CoverageComplete,
		}

		wm := "wm-clean"
		if withHidden {
			wm = "wm-rev4"
			_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "rev-1", Subject: subj, Partition: pk, RecordID: "c-revoked", Revision: 1, RevokedAt: rtNow()})
			_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "rev-2", Subject: subj, Partition: pk, LabelRef: "lbl-secret", Revision: 2, RevokedAt: rtNow()})
			_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "rev-3", Subject: subj, Partition: pk, LabelRef: "lbl-ev-secret", Revision: 3, RevokedAt: rtNow()})
			_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "rev-4", Subject: subj, Partition: pk, SourceID: "rev-src", Revision: 4, RevokedAt: rtNow()})
			_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "rev-5", Subject: subj, Partition: pk, RecordID: "nt-secret", Revision: 5, RevokedAt: rtNow()})
		}
		store.mu.Lock()
		store.wm[pk] = wm
		store.mu.Unlock()

		rtSeedGen(t, store, aud, rtSeedOpts{
			genID: "g-1", setHead: true, wm: wm,
			facets: map[FacetKind]FacetPayload{
				FacetIdentity:      rtPayloadFromVal(t, FacetIdentity, subj, pk, idFacet, []string{"builds"}),
				FacetKnowledge:     rtPayloadFromVal(t, FacetKnowledge, subj, pk, knowFacet, []string{"builds"}),
				FacetIntentions:    rtPayloadFromVal(t, FacetIntentions, subj, pk, intentFacet, []string{"intentions"}),
				FacetCapabilities:  rtPayloadFromVal(t, FacetCapabilities, subj, pk, capFacet, []string{"builds"}),
				FacetRelationships: rtPayloadFromVal(t, FacetRelationships, subj, pk, relFacet, []string{"builds"}),
			},
		})

		// Seed cross-task generation to verify foreign audience never leaks.
		rtSeedGen(t, store, otherAud, rtSeedOpts{
			genID: "g-other", setHead: true, wm: wm,
			facets: map[FacetKind]FacetPayload{
				FacetKnowledge: rtPayloadFromVal(t, FacetKnowledge, otherAud.SubjectID(), otherAud.PartitionKey(), KnowledgeFacet{
					Schema: SchemaVersion, Subject: otherAud.SubjectID(), Partition: otherAud.PartitionKey(),
					PolicyRevision: "policy-1", ConfigRef: cfg, AsOf: rtNow(),
					Claims: []Claim{rtMakeClaim(otherAud, "c-foreign-aud", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"foreign":true}`, nil)},
					Edges:  []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
				}, []string{"builds"}),
			},
		})

		host := rtHostState(aud, cfg, "policy-1", "disc-1", wm, "hs-1")
		if len(denied) > 0 {
			host.HistoricDisclosure = &HistoricDisclosureValidation{
				ValidatedForDisclosureRevision:  "disc-1",
				ValidatedForRevocationWatermark: wm,
				DeniedRefs:                      denied,
			}
		}
		ledger := rtLedger(aud, "L9", "hs-1")
		reader, err := NewSelfReader(ReaderConfig{
			Generations:    store,
			Revocations:    store,
			Authorizer:     &rtAuth{},
			AdmissionGuard: rtStaticGuard(),
			LedgerIsolated: true,
			Clock:          rtNow,
			LiveHostState:  func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
			LiveLedger:     func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ledger.Clone(), true, nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reader.Close() })
		exp, err := NewSelfExplainer(ExplainerConfig{
			Reader:         reader,
			EvidenceByRef:  evidenceByRef,
			ClaimLabels:    claimLabels,
			EvidenceLabels: evidenceLabels,
		})
		if err != nil {
			t.Fatal(err)
		}
		bind := rtBinding(aud, ReadingProfileInvestigation, "g-1", "pin-1", "policy-1", "disc-1", wm, "L9", "hs-1", cfg)
		return store, reader, exp, bind, host, ledger, cTopRef, cRevRef, cGrandRef, cSupCleanRef
	}

	_, _, expClean, bindClean, _, _, topClean, _, grandClean, supCleanRef := buildWorld(t, false)
	_, _, expHidden, bindHidden, _, _, topHidden, revRef, grandHidden, _ := buildWorld(t, true)

	// 1. Paired CanonicalJSON byte equality across Explain, Why, Conflicts, and Coverage.
	treeClean, err := expClean.Explain(ctx, bindClean, topClean, Limits{})
	if err != nil {
		t.Fatalf("Explain clean: %v", err)
	}
	treeHidden, err := expHidden.Explain(ctx, bindHidden, topHidden, Limits{})
	if err != nil {
		t.Fatalf("Explain hidden: %v", err)
	}
	if len(treeHidden.Children) != 1 || treeHidden.Children[0].Root.ID != "c-base" {
		t.Fatalf("expected c-base child in EvidenceTree, got %+v", treeHidden)
	}
	assertCanonEqual(t, "Explain", treeClean, treeHidden)

	// Bounded MaxDepth=1 leaves a 2-level chain (c-top -> c-base) untruncated, and truncates a 3-level chain (c-grand -> c-top -> c-base).
	shallow := rtLimits()
	shallow.MaxDepth = 1
	treeShallow, err := expHidden.Explain(ctx, bindHidden, topHidden, shallow)
	if err != nil || len(treeShallow.Children) != 1 || treeShallow.Children[0].Truncated {
		t.Fatalf("expected 2-level chain untruncated at depth 1: err=%v tree=%+v", err, treeShallow)
	}
	grandCleanTree, err := expClean.Explain(ctx, bindClean, grandClean, shallow)
	if err != nil {
		t.Fatalf("Explain grand clean: %v", err)
	}
	grandHiddenTree, err := expHidden.Explain(ctx, bindHidden, grandHidden, shallow)
	if err != nil || len(grandHiddenTree.Children) != 1 || !grandHiddenTree.Children[0].Truncated || len(grandHiddenTree.Children[0].Children) != 0 {
		t.Fatalf("expected 3-level chain truncated at depth 1: err=%v tree=%+v", err, grandHiddenTree)
	}
	assertCanonEqual(t, "Explain(grand,depth=1)", grandCleanTree, grandHiddenTree)

	// Explain on c-sup-clean via its scrubbed ref matches clean world byte-for-byte with Supersedes==nil.
	supTreeClean, err := expClean.Explain(ctx, bindClean, supCleanRef, Limits{})
	if err != nil {
		t.Fatalf("Explain sup clean: %v", err)
	}
	supTreeHidden, err := expHidden.Explain(ctx, bindHidden, supCleanRef, Limits{})
	if err != nil || supTreeHidden.Root.Supersedes != nil || len(supTreeHidden.Root.Contrary) != 0 {
		t.Fatalf("Explain sup hidden leaked supersedes/contrary: err=%v root=%+v", err, supTreeHidden.Root)
	}
	assertCanonEqual(t, "Explain(c-sup-clean)", supTreeClean, supTreeHidden)

	for _, target := range []string{"capability.verification", "c-top", "c-sup-clean", "obj-visible", "hab-visible", "rel-visible", "pref-visible"} {
		wc, err := expClean.Why(ctx, bindClean, target, Limits{})
		if err != nil {
			t.Fatalf("Why clean %s: %v", target, err)
		}
		wh, err := expHidden.Why(ctx, bindHidden, target, Limits{})
		if err != nil {
			t.Fatalf("Why hidden %s: %v", target, err)
		}
		assertCanonEqual(t, "Why("+target+")", wc, wh)
		rawH, _ := CanonicalJSON(wh)
		for _, needle := range []string{"c-revoked", "nt-sibling", "nt-secret", "plan-secret", "c-trans-revoked"} {
			if bytes.Contains(rawH, []byte(needle)) {
				t.Fatalf("Why(%s) leaked %q: %s", target, needle, rawH)
			}
		}
	}

	cfClean, err := expClean.Conflicts(ctx, bindClean, "", Limits{})
	if err != nil {
		t.Fatal(err)
	}
	cfHidden, err := expHidden.Conflicts(ctx, bindHidden, "", Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if len(cfHidden.Conflicts) != 1 || cfHidden.Conflicts[0].ID != "cf-visible" {
		t.Fatalf("expected only cf-visible, got %+v", cfHidden.Conflicts)
	}
	assertCanonEqual(t, "Conflicts", cfClean, cfHidden)

	// 2. Uniform NewNotVisibleError with 0 body bytes across forbidden and nonexistent targets.
	noneRef := Ref{ID: "nonexistent", Revision: "r1", Digest: DigestBytes([]byte("none")), ScopeRef: pk}
	treeNone, errNone := expHidden.Explain(ctx, bindHidden, noneRef, Limits{})
	assertNotVisible(t, "Explain(nonexistent)", errNone)
	if treeNone.Root.ID != "" {
		t.Fatalf("nonexistent explain leaked root: %+v", treeNone)
	}
	for _, badRef := range []Ref{
		revRef,
		{ID: "c-depends-on-revoked", Revision: "r1", Digest: DigestBytes([]byte("d")), ScopeRef: pk},
		{ID: "c-label-revoked", Revision: "r1", Digest: DigestBytes([]byte("l")), ScopeRef: pk},
		{ID: "c-ev-lbl-rev", Revision: "r1", Digest: DigestBytes([]byte("e")), ScopeRef: pk},
		{ID: "c-denied", Revision: "r1", Digest: DigestBytes([]byte("n")), ScopeRef: pk},
		{ID: "c-foreign-aud", Revision: "r1", Digest: DigestBytes([]byte("f")), ScopeRef: otherAud.PartitionKey()},
	} {
		tr, err := expHidden.Explain(ctx, bindHidden, badRef, Limits{})
		assertNotVisible(t, "Explain("+badRef.ID+")", err)
		if err.Error() != errNone.Error() || tr.Root.ID != "" {
			t.Fatalf("Explain(%s) broke non-oracle parity: err=%v vs %v", badRef.ID, err, errNone)
		}
	}

	_, whyNone := expHidden.Why(ctx, bindHidden, "nonexistent", Limits{})
	assertNotVisible(t, "Why(nonexistent)", whyNone)
	for _, forbiddenTarget := range []string{
		"c-revoked", "c-depends-on-revoked", "c-trans-revoked", "c-label-revoked", "c-ev-lbl-rev", "c-denied",
		"obj-revoked-link", "obj-other-task", "nt-secret", "nt-sibling", "plan-secret", "capability.revoked-cap",
		"hab-revoked", "rel-hidden-lbl", "pref-revoked", "c-foreign-aud",
	} {
		wRes, err := expHidden.Why(ctx, bindHidden, forbiddenTarget, Limits{})
		assertNotVisible(t, "Why("+forbiddenTarget+")", err)
		if err.Error() != whyNone.Error() || wRes.Kind != "" || wRes.Summary != "" {
			t.Fatalf("Why(%s) leaked existence or body: err=%v res=%+v", forbiddenTarget, err, wRes)
		}
	}

	// Taskless binding rejects task-scoped inspection uniformly.
	tasklessBind := bindHidden
	tasklessBind.Audience = rtAudience("")
	_, errTL := expHidden.Why(ctx, tasklessBind, "c-top", Limits{})
	assertNotVisible(t, "Why(taskless task-profile)", errTL)
}

func TestSelfExplainerCompareHistoryRevokeAndDisclosureC10(t *testing.T) {
	ctx := t.Context()
	cfgA := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	cfgB := ConfigRef{ID: "cfg-b", Revision: "r2", Digest: DigestBytes([]byte("cfg-b"))}
	aud := rtAudience("task-1")
	subj, pk := aud.SubjectID(), aud.PartitionKey()

	seedHistory := func(t *testing.T, withRevoked bool) (*rtMemStore, *HostState, *LiveLedgerSnapshot, *SelfExplainer, ReadingBinding) {
		t.Helper()
		store := newRTMemStore()
		wm := "wm-1"
		if withRevoked {
			wm = "wm-2"
			_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "r-hist", Subject: subj, Partition: pk, RecordID: "c-hist-secret", Revision: 1, RevokedAt: rtNow()})
			_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "r-gen", Subject: subj, Partition: pk, RecordID: "g-revoked", Revision: 2, RevokedAt: rtNow()})
			_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "r-cap", Subject: subj, Partition: pk, SourceID: "rev-cap-src", Revision: 3, RevokedAt: rtNow()})
		}
		store.mu.Lock()
		store.wm[pk] = wm
		store.mu.Unlock()

		// g-1 under disc-1: has c-pub@r1 and (when withRevoked) c-hist-secret + DeniedRefs target c-denied-hist.
		claims1 := []Claim{rtMakeClaim(aud, "c-pub", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"v":1}`, nil)}
		if withRevoked {
			claims1 = append(claims1,
				rtMakeClaim(aud, "c-hist-secret", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"secret":1}`, nil),
				rtMakeClaim(aud, "c-denied-hist", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"denied":1}`, nil),
			)
		}
		caps1 := []CapabilityEntry{expCapEntry("verification", "cfg-a", []string{"builds"}, "available", "unknown", "affordable", "appropriate", nil, nil)}
		if withRevoked {
			caps1 = append(caps1, expCapEntry("secret-cap", "cfg-a", []string{"rev-cap-src"}, "available", "capable", "affordable", "appropriate", nil, nil))
		}
		// g-1 was originally built under disc-1 with older watermark wm-1 (before revocations arrived at wm-2).
		rtSeedGen(t, store, aud, rtSeedOpts{
			genID: "g-1", seq: 1, memPin: "pin-1", discRev: "disc-1", wm: "wm-1", setHead: false,
			facets: map[FacetKind]FacetPayload{
				FacetKnowledge: rtPayloadFromVal(t, FacetKnowledge, subj, pk, KnowledgeFacet{
					Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1", ConfigRef: cfgA, AsOf: rtNow(),
					Claims: claims1, Edges: []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
				}, []string{"builds"}),
				FacetCapabilities: rtPayloadFromVal(t, FacetCapabilities, subj, pk, CapabilityFacet{
					Schema: SchemaVersion, Domain: DomainCapabilitiesFacet, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
					ConfigRef: cfgA, Context: ApplicabilityContext{ModelProfile: "cfg-a", MethodIrrelevance: map[string][]string{}}, AsOf: rtNow(),
					Entries: caps1, Dependencies: []CapabilityDependency{}, Coverage: []SourceCoverage{}, Conflicts: []Conflict{},
				}, []string{"builds"}),
			},
		})

		// g-2 under disc-2: updated verification competence, plus c-pub@r2.
		claims2 := []Claim{rtMakeClaim(aud, "c-pub", "r2", OriginObserved, FindingSupported, CurrencyCurrent, `{"v":2}`, nil)}
		rtSeedGen(t, store, aud, rtSeedOpts{
			genID: "g-2", seq: 2, parentID: "g-1", memPin: "pin-2", cfg: cfgB, discRev: "disc-2", wm: wm, setHead: true,
			facets: map[FacetKind]FacetPayload{
				FacetKnowledge: rtPayloadFromVal(t, FacetKnowledge, subj, pk, KnowledgeFacet{
					Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1", ConfigRef: cfgB, AsOf: rtNow(),
					Claims: claims2, Edges: []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
				}, []string{"builds"}),
				FacetCapabilities: rtPayloadFromVal(t, FacetCapabilities, subj, pk, CapabilityFacet{
					Schema: SchemaVersion, Domain: DomainCapabilitiesFacet, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
					ConfigRef: cfgB, Context: ApplicabilityContext{ModelProfile: "cfg-b", MethodIrrelevance: map[string][]string{}}, AsOf: rtNow(),
					Entries:      []CapabilityEntry{expCapEntry("verification", "cfg-b", []string{"builds"}, "available", "capable", "affordable", "appropriate", nil, nil)},
					Dependencies: []CapabilityDependency{}, Coverage: []SourceCoverage{}, Conflicts: []Conflict{},
				}, []string{"builds"}),
			},
		})

		if withRevoked {
			rtSeedGen(t, store, aud, rtSeedOpts{
				genID: "g-revoked", seq: 3, parentID: "g-1", cfg: cfgB, discRev: "disc-2", wm: wm, setHead: false,
			})
		}

		host := rtHostState(aud, cfgB, "policy-1", "disc-2", wm, "hs-2")
		host.HistoricDisclosure = &HistoricDisclosureValidation{
			ValidatedForDisclosureRevision:  "disc-2",
			ValidatedForRevocationWatermark: wm,
			DeniedRefs:                      []string{"c-denied-hist"},
		}
		ledger := rtLedger(aud, "L10", "hs-2")
		reader, err := NewSelfReader(ReaderConfig{
			Generations:    store,
			Revocations:    store,
			AdmissionGuard: rtStaticGuard(),
			LedgerIsolated: true,
			Clock:          rtNow,
			LiveHostState:  func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
			LiveLedger:     func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ledger.Clone(), true, nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reader.Close() })
		exp, err := NewSelfExplainer(ExplainerConfig{Reader: reader})
		if err != nil {
			t.Fatal(err)
		}
		bind := rtBinding(aud, ReadingProfileInvestigation, "g-2", "pin-2", "policy-1", "disc-2", wm, "L10", "hs-2", cfgB)
		return store, &host, &ledger, exp, bind
	}

	_, _, _, expClean, bindClean := seedHistory(t, false)
	_, host, _, expRev, bindRev := seedHistory(t, true)

	diffClean, err := expClean.Compare(ctx, bindClean, "g-1", "g-2", Limits{})
	if err != nil {
		t.Fatalf("Compare clean: %v", err)
	}
	diffRev, err := expRev.Compare(ctx, bindRev, "g-1", "g-2", Limits{})
	if err != nil {
		t.Fatalf("Compare revoked/denied: %v", err)
	}
	if len(diffRev.Entries) != 2 {
		t.Fatalf("expected 2 visible diffs (claim c-pub + capability verification), got %d: %+v", len(diffRev.Entries), diffRev.Entries)
	}
	// Crucial C10 guarantee: revoked/denied items in g-1 MUST NOT surface as "remove" entries.
	assertCanonEqual(t, "Compare(g-1,g-2)", diffClean, diffRev)

	// Missing HistoricDisclosure OR DropAllHistoricRefs rejects historical Compare identically to absent.
	savedHD := host.HistoricDisclosure
	host.HistoricDisclosure = nil
	_, errMissingHD := expRev.Compare(ctx, bindRev, "g-1", "g-2", Limits{})
	host.HistoricDisclosure = &HistoricDisclosureValidation{
		ValidatedForDisclosureRevision: "disc-2", ValidatedForRevocationWatermark: bindRev.RevocationWatermark, DropAllHistoricRefs: true, DeniedRefs: []string{},
	}
	_, errDropAll := expRev.Compare(ctx, bindRev, "g-1", "g-2", Limits{})
	host.HistoricDisclosure = savedHD
	_, errNonexistent := expRev.Compare(ctx, bindRev, "g-999", "g-2", Limits{})
	_, errRevokedGen := expRev.Compare(ctx, bindRev, "g-revoked", "g-2", Limits{})
	for _, errCase := range []error{errMissingHD, errDropAll, errNonexistent, errRevokedGen} {
		assertNotVisible(t, "Compare historical blocked/nonexistent", errCase)
	}

	// History across parent chain returns g-2 -> g-1 identically cleanly, and hides secret-cap uniformly.
	histClean, err := expClean.History(ctx, bindClean, "verification", nil, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	histRev, err := expRev.History(ctx, bindRev, "verification", nil, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if len(histRev.Entries) != 2 || histRev.Entries[0].GenerationID != "g-2" || histRev.Entries[1].GenerationID != "g-1" {
		t.Fatalf("unexpected history entries: %+v", histRev.Entries)
	}
	assertCanonEqual(t, "History(verification)", histClean, histRev)

	_, errSecretCap := expRev.History(ctx, bindRev, "secret-cap", nil, Limits{})
	_, errAbsentCap := expRev.History(ctx, bindRev, "nonexistent-cap", nil, Limits{})
	assertNotVisible(t, "History(secret-cap)", errSecretCap)
	assertNotVisible(t, "History(nonexistent-cap)", errAbsentCap)
}

func TestSelfExplainerCoverageDevelopmentAndUncertainRevocations(t *testing.T) {
	ctx := t.Context()
	cfg := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	aud := rtAudience("task-1")
	subj, pk := aud.SubjectID(), aud.PartitionKey()

	store := newRTMemStore()
	cPub := rtMakeClaim(aud, "c-pub", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"ok":1}`, nil)
	cPubRef, _ := ClaimRef(cPub)
	cRev := rtMakeClaim(aud, "c-rev", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"rev":1}`, nil)
	cRevRef, _ := ClaimRef(cRev)
	_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "r1", Subject: subj, Partition: pk, RecordID: "c-rev", Revision: 1, RevokedAt: rtNow()})
	store.mu.Lock()
	store.wm[pk] = "wm-2"
	store.mu.Unlock()

	rtSeedGen(t, store, aud, rtSeedOpts{
		genID: "g-1", setHead: true, wm: "wm-2",
		coverage: []SourceCoverage{
			{SourceID: "builds", Facet: FacetKnowledge, Required: true, Status: CoverageComplete},
			{SourceID: "secret-revoked-src", Facet: FacetKnowledge, Status: CoverageRevoked, Reason: "revoked"},
		},
		facets: map[FacetKind]FacetPayload{
			FacetKnowledge: rtPayloadFromVal(t, FacetKnowledge, subj, pk, KnowledgeFacet{
				Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1", ConfigRef: cfg, AsOf: rtNow(),
				Claims: []Claim{cPub, cRev}, Edges: []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
			}, []string{"builds"}),
			FacetDevelopment: rtPayloadFromVal(t, FacetDevelopment, subj, pk, map[string]any{"trial": "raw-should-not-leak"}, nil),
		},
	})
	host := rtHostState(aud, cfg, "policy-1", "disc-1", "wm-2", "hs-1")
	ledger := rtLedger(aud, "L9", "hs-1")
	bind := rtBinding(aud, ReadingProfileInvestigation, "g-1", "pin-1", "policy-1", "disc-1", "wm-2", "L9", "hs-1", cfg)

	// 1. Disabled development reader -> typed CoverageUnavailable ("development reader disabled").
	rDisabled, _ := NewSelfReader(ReaderConfig{
		Flags:       FeatureFlags{Enabled: true, DevelopmentReader: false},
		Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow,
		LiveHostState: func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
		LiveLedger:    func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ledger.Clone(), true, nil },
	})
	defer func() { _ = rDisabled.Close() }()
	expDisabled, _ := NewSelfExplainer(ExplainerConfig{Reader: rDisabled})
	covDis, err := expDisabled.Coverage(ctx, bind, "", Limits{})
	if err != nil {
		t.Fatal(err)
	}
	assertDevCoverageReason(t, covDis.Unavailable, "development reader disabled")
	rawCovDis, _ := CanonicalJSON(covDis)
	if bytes.Contains(rawCovDis, []byte("secret-revoked-src")) {
		t.Fatalf("Coverage leaked CoverageRevoked source: %s", rawCovDis)
	}
	devResDis, err := expDisabled.Development(ctx, bind, Limits{})
	if err != nil || devResDis.Coverage.Status != CoverageUnavailable || devResDis.Coverage.Diagnostic != DiagUnavailable || devResDis.Coverage.Reason != "development reader disabled" || len(devResDis.Entries) != 0 {
		t.Fatalf("unexpected disabled Development result: err=%v res=%+v", err, devResDis)
	}

	// 2. Enabled flag but nil devReader -> typed CoverageUnavailable ("development facet unwired").
	rUnwired, _ := NewSelfReader(ReaderConfig{
		Flags:       FeatureFlags{Enabled: true, DevelopmentReader: true},
		Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow,
		LiveHostState: func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
		LiveLedger:    func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ledger.Clone(), true, nil },
	})
	defer func() { _ = rUnwired.Close() }()
	expUnwired, _ := NewSelfExplainer(ExplainerConfig{Reader: rUnwired})
	covUnw, err := expUnwired.Coverage(ctx, bind, "", Limits{})
	if err != nil {
		t.Fatal(err)
	}
	assertDevCoverageReason(t, covUnw.Unavailable, "development facet unwired")

	// 3. Wired devReader filters entries touching revoked claims while surfacing valid ones.
	devStub := &stubExpReader{
		cov: SourceCoverage{SourceID: "development", Facet: FacetDevelopment, Status: CoverageComplete},
		entries: []DevelopmentEntry{
			{
				Schema: SchemaVersion, ID: "dev-keep", Stage: DevAdopted, ChangeReason: "verified upgrade",
				NextClaimRef: &cPubRef, ConfigRef: cfg, ObservedAt: rtNow(),
			},
			{
				Schema: SchemaVersion, ID: "dev-drop", Stage: DevProposed, ChangeReason: "uses revoked claim",
				NextClaimRef: &cRevRef, ConfigRef: cfg, ObservedAt: rtNow(),
			},
		},
	}
	expWired, _ := NewSelfExplainer(ExplainerConfig{Reader: rUnwired, Development: devStub})
	devResWired, err := expWired.Development(ctx, bind, Limits{})
	if err != nil || len(devResWired.Entries) != 1 || devResWired.Entries[0].ID != "dev-keep" {
		t.Fatalf("expected only dev-keep, got err=%v entries=%+v", err, devResWired.Entries)
	}

	// 4. Uncertain persisted revocation fails closed with ErrOutcomeUncertain across methods.
	rUncertain, _ := NewSelfReader(ReaderConfig{
		Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow,
		RevocationUncertain: func(context.Context, Audience) (bool, error) { return true, nil },
		LiveLedger:          func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ledger.Clone(), true, nil },
	})
	defer func() { _ = rUncertain.Close() }()
	expUnc, _ := NewSelfExplainer(ExplainerConfig{Reader: rUncertain})
	for name, err := range map[string]error{
		"Explain":  func() error { _, e := expUnc.Explain(ctx, bind, cPubRef, Limits{}); return e }(),
		"Why":      func() error { _, e := expUnc.Why(ctx, bind, "c-pub", Limits{}); return e }(),
		"Compare":  func() error { _, e := expUnc.Compare(ctx, bind, "g-1", "g-1", Limits{}); return e }(),
		"Simulate": func() error { _, e := expUnc.Simulate(ctx, bind, []string{"x"}, Limits{}); return e }(),
		"Coverage": func() error { _, e := expUnc.Coverage(ctx, bind, "", Limits{}); return e }(),
	} {
		if !errors.Is(err, ErrOutcomeUncertain) || !hasDiagCode(err, DiagOutcomeUncertain) {
			t.Fatalf("%s with uncertain revocation: got err=%v, want DiagOutcomeUncertain/ErrOutcomeUncertain", name, err)
		}
	}
}

func TestSelfExplainerSimulateExperimentEAndZeroMutations(t *testing.T) {
	ctx := t.Context()
	cfg := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	aud := rtAudience("task-1")
	otherAud := rtAudience("task-2")
	subj, pk := aud.SubjectID(), aud.PartitionKey()

	baseStore := newRTMemStore()
	evPub := rtRef("ev-1", "r1", pk)
	cDep := rtMakeClaim(aud, "c-dep", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"dep":true}`, nil)
	cDep.DependsOn = []Ref{{ID: "remote-execution", Revision: "r1", Digest: DigestBytes([]byte("remote-execution")), ScopeRef: pk}}

	detEntry := expCapEntry("deterministic-parse", "cfg-a", []string{"local"}, "available", "capable", "affordable", "appropriate", nil, nil)
	detEntry.Reading.Profile.Key.EvaluationMethod = "deterministic"
	detEntry.Reading.Profile.Key.IrrelevantDimensions = []string{"modelProfile"}
	detEntry.HistoricalProfiles[0].Key = detEntry.Reading.Profile.Key
	detEntry.Compatibility[0].Key = detEntry.Reading.Profile.Key

	cTransDep := rtMakeClaim(aud, "c-trans-dep", "r1", OriginInferred, FindingSupported, CurrencyCurrent, `{"trans":true}`, nil)
	cTransDep.DependsOn = []Ref{cRefOrPanic(t, cDep)}

	capFacet := CapabilityFacet{
		Schema: SchemaVersion, Domain: DomainCapabilitiesFacet, Subject: subj, Partition: pk,
		PolicyRevision: "policy-1", ConfigRef: cfg,
		Context: ApplicabilityContext{ModelProfile: "cfg-a", MethodIrrelevance: map[string][]string{"deterministic": {"modelProfile"}}},
		AsOf:    rtNow(),
		Entries: []CapabilityEntry{
			expCapEntry("remote-execution", "cfg-a", []string{"runner"}, "available", "capable", "affordable", "appropriate", nil, []FallbackOption{{
				ID: "fb-local", ForCapability: "remote-execution", FallbackCapability: "local-execution",
				Condition: "remote unavailable", Priority: 1, Deterministic: true, RequiredComponents: []string{"local-execution"},
			}}),
			expCapEntry("local-execution", "cfg-b", []string{"local"}, "available", "capable", "affordable", "appropriate", nil, nil),
			expCapEntry("memoria-recall", "cfg-b", []string{"memoria"}, "available", "capable", "affordable", "appropriate", nil, nil),
			detEntry,
			expCapEntry("already-down", "cfg-b", []string{"down-src"}, "unavailable", "unknown", "unknown", "unknown", nil, nil),
		},
		Dependencies: []CapabilityDependency{
			{DependentID: "plan-deploy", Requires: []string{"remote-execution"}},
			{DependentID: "plan-release", Requires: []string{"plan-deploy"}},
		},
		Coverage:  []SourceCoverage{},
		Conflicts: []Conflict{},
	}
	intentFacet := IntentionFacet{
		Schema: SchemaVersion, Subject: subj, Partition: pk, ConfigRef: cfg,
		ObservedAt: rtNow(), Coverage: []SourceCoverage{},
		Objectives: []IntentionEntry{{
			Objective: Objective{
				Schema: SchemaVersion, ID: "obj-deploy", Kind: ObjectiveAssigned, Reason: "deploy",
				PrioritySource: "owner", OwnerRefs: []Ref{rtRef("own-1", "r1", pk)},
				PlanLinks: []string{"plan-deploy"}, TaskLinks: []string{"task-1"}, ScopeRef: pk,
			},
			Origin: OriginObserved, Owed: true, DutyStatus: "open", Links: []SourceNativeLink{},
		}},
	}
	knowFacet := KnowledgeFacet{
		Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1", ConfigRef: cfg, AsOf: rtNow(),
		Claims: []Claim{cDep, cTransDep}, Edges: []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
	}

	rtSeedGen(t, baseStore, aud, rtSeedOpts{
		genID: "g-1", setHead: true, wm: "wm-1",
		facets: map[FacetKind]FacetPayload{
			FacetKnowledge:    rtPayloadFromVal(t, FacetKnowledge, subj, pk, knowFacet, []string{"builds"}),
			FacetIntentions:   rtPayloadFromVal(t, FacetIntentions, subj, pk, intentFacet, []string{"intentions"}),
			FacetCapabilities: rtPayloadFromVal(t, FacetCapabilities, subj, pk, capFacet, []string{"builds", "memoria", "runner", "local"}),
		},
	})

	baseStore.mu.Lock()
	baseStore.wm[pk] = "wm-1"
	baseStore.mu.Unlock()
	store := &mutTrackingGenReader{rtMemStore: baseStore}
	host := rtHostState(aud, cfg, "policy-1", "disc-1", "wm-1", "hs-1")
	ledger := rtLedger(aud, "L9", "hs-1")
	ledger.OpenDuties = []DutyRef{
		{ID: "duty-1", Task: "task-1", Target: "deploy", Owner: "operator-01", Status: "open", ScopeRef: pk},
	}
	bind := rtBinding(aud, ReadingProfileInvestigation, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg)
	headBefore := baseStore.heads[pk]
	objCountBefore, genCountBefore, revCountBefore := len(baseStore.objects), len(baseStore.gens), len(baseStore.revs)

	reader, err := NewSelfReader(ReaderConfig{
		Generations: store, Revocations: baseStore, AdmissionGuard: rtStaticGuard(),
		LedgerIsolated: true, Clock: rtNow,
		LiveHostState: func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
		LiveLedger:    func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ledger.Clone(), true, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()

	exp, err := NewSelfExplainer(ExplainerConfig{
		Reader: reader,
		Questions: []Question{
			{
				Schema: SchemaVersion, ID: "q-deploy", Audience: aud,
				ObjectiveRef: rtRef("obj-deploy", "r1", pk), Topic: "deploy impact",
				TriggerRef: rtRef("remote-execution", "r1", pk), Dependencies: []Ref{evPub},
				ResolutionMethod: "check", NextReviewCondition: "on change", Status: "open",
			},
			{
				Schema: SchemaVersion, ID: "q-other-aud", Audience: otherAud,
				ObjectiveRef: rtRef("remote-execution", "r1", otherAud.PartitionKey()), Topic: "foreign",
				TriggerRef: rtRef("remote-execution", "r1", otherAud.PartitionKey()), Dependencies: []Ref{},
				ResolutionMethod: "check", NextReviewCondition: "on change", Status: "open",
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. --without-capability remote-execution
	cfCap, err := exp.Simulate(ctx, bind, []string{"remote-execution"}, Limits{})
	if err != nil {
		t.Fatalf("Simulate(--without-capability): %v", err)
	}
	if cfCap.HeadWrites != 0 || baseStore.heads[pk].GenerationID != headBefore.GenerationID ||
		len(baseStore.objects) != objCountBefore || len(baseStore.gens) != genCountBefore || len(baseStore.revs) != revCountBefore {
		t.Fatalf("Simulate mutated store/head or HeadWrites != 0: %+v", cfCap)
	}
	for _, want := range []string{"remote-execution", "plan-deploy", "plan-release", "obj-deploy", "c-dep", "c-trans-dep"} {
		if !slices.Contains(cfCap.NewlyAffected, want) {
			t.Fatalf("expected %q in NewlyAffected, got %+v", want, cfCap.NewlyAffected)
		}
	}
	if !slices.Contains(cfCap.Fallbacks, "local-execution") {
		t.Fatalf("expected local-execution fallback, got %+v", cfCap.Fallbacks)
	}
	if !slices.Contains(cfCap.Unaffected, "memoria-recall") {
		t.Fatalf("expected memoria-recall unaffected, got %+v", cfCap.Unaffected)
	}
	if !slices.Contains(cfCap.Unavailable, "remote-execution") {
		t.Fatalf("expected remote-execution unavailable, got %+v", cfCap.Unavailable)
	}
	if !slices.Equal(cfCap.AffectedQuestions, []string{"q-deploy"}) {
		t.Fatalf("expected only visible q-deploy affected, got %+v", cfCap.AffectedQuestions)
	}
	if len(cfCap.OutstandingDuties) != 1 || cfCap.OutstandingDuties[0].ID != "duty-1" {
		t.Fatalf("expected live duty-1 preserved without foreign duties, got %+v", cfCap.OutstandingDuties)
	}

	// 2. --without-model cfg-a: hits remote-execution, leaves cfg-b and deterministic model-independent parser unaffected.
	cfModel, err := exp.Simulate(ctx, bind, []string{"cfg-a"}, Limits{})
	if err != nil {
		t.Fatalf("Simulate(--without-model): %v", err)
	}
	if !slices.Contains(cfModel.Revalidation, "remote-execution") || cfModel.HeadWrites != 0 {
		t.Fatalf("expected remote-execution in Revalidation on model removal, got %+v", cfModel)
	}
	for _, keep := range []string{"local-execution", "memoria-recall", "deterministic-parse"} {
		if !slices.Contains(cfModel.Unaffected, keep) || slices.Contains(cfModel.Revalidation, keep) {
			t.Fatalf("expected %q unaffected by --without-model cfg-a, got unaff=%v reval=%v", keep, cfModel.Unaffected, cfModel.Revalidation)
		}
	}

	// 3. --without-source memoria
	cfSrc, err := exp.Simulate(ctx, bind, []string{"memoria"}, Limits{})
	if err != nil {
		t.Fatalf("Simulate(--without-source): %v", err)
	}
	if !slices.Contains(cfSrc.Unavailable, "memoria-recall") || !slices.Contains(cfSrc.NewlyAffected, "memoria-recall") || cfSrc.HeadWrites != 0 {
		t.Fatalf("expected memoria-recall unavailable/affected on source removal, got %+v", cfSrc)
	}

	// 4. Stale HostStateRevision on LiveLedger / unisolated ledger fail closed.
	badLedger := ledger.Clone()
	badLedger.Audience = otherAud
	rBadAud, _ := NewSelfReader(ReaderConfig{
		Generations: store, Revocations: baseStore, AdmissionGuard: rtStaticGuard(),
		LedgerIsolated: true, Clock: rtNow,
		LiveHostState: func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
		LiveLedger:    func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return badLedger.Clone(), true, nil },
	})
	defer func() { _ = rBadAud.Close() }()
	expBadAud, _ := NewSelfExplainer(ExplainerConfig{Reader: rBadAud})
	_, errBadAud := expBadAud.Simulate(ctx, bind, []string{"remote-execution"}, Limits{})
	assertNotVisible(t, "Simulate(cross-audience ledger)", errBadAud)

	badRevLedger := ledger.Clone()
	badRevLedger.HostStateRevision = "hs-stale"
	rStale, _ := NewSelfReader(ReaderConfig{
		Generations: store, Revocations: baseStore, AdmissionGuard: rtStaticGuard(),
		LedgerIsolated: true, Clock: rtNow,
		LiveHostState: func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
		LiveLedger: func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) {
			return badRevLedger.Clone(), true, nil
		},
	})
	defer func() { _ = rStale.Close() }()
	expStale, _ := NewSelfExplainer(ExplainerConfig{Reader: rStale})
	if _, err := expStale.Simulate(ctx, bind, []string{"remote-execution"}, Limits{}); !hasDiagCode(err, DiagPinChanged) {
		t.Fatalf("expected DiagPinChanged on ledger HostStateRevision drift, got %v", err)
	}

	// 4b. Nested foreign duty inside same-audience ledger fails closed (matches SelfReader isolation).
	nestedBadLedger := ledger.Clone()
	nestedBadLedger.OpenDuties = append(nestedBadLedger.OpenDuties, DutyRef{
		ID: "duty-foreign", Task: "task-2", Target: "other", Owner: "operator-01", Status: "open", ScopeRef: otherAud.PartitionKey(),
	})
	rNestedBad, _ := NewSelfReader(ReaderConfig{
		Generations: store, Revocations: baseStore, AdmissionGuard: rtStaticGuard(),
		LedgerIsolated: true, Clock: rtNow,
		LiveHostState: func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
		LiveLedger: func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) {
			return nestedBadLedger.Clone(), true, nil
		},
	})
	defer func() { _ = rNestedBad.Close() }()
	expNestedBad, _ := NewSelfExplainer(ExplainerConfig{Reader: rNestedBad})
	if _, err := expNestedBad.Simulate(ctx, bind, []string{"remote-execution"}, Limits{}); err == nil {
		t.Fatal("expected nested foreign duty ledger to fail closed")
	} else {
		assertNotVisible(t, "Simulate(nested foreign duty)", err)
	}

	// 5. Non-reentrant sync.Mutex AdmissionGuard with Authorizer must never deadlock.
	var strictMu sync.Mutex
	rMutex, err := NewSelfReader(ReaderConfig{
		Generations: store, Revocations: baseStore, Authorizer: &rtAuth{}, LedgerIsolated: true, Clock: rtNow,
		AdmissionGuard: func(_ context.Context, _ Audience, fn func() error) error {
			strictMu.Lock()
			defer strictMu.Unlock()
			return fn()
		},
		LiveHostState: func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
		LiveLedger:    func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ledger.Clone(), true, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rMutex.Close() }()
	expMutex, err := NewSelfExplainer(ExplainerConfig{Reader: rMutex})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := expMutex.Coverage(ctx, bind, "", Limits{}); err != nil {
		t.Fatalf("non-reentrant mutex guard failed: %v", err)
	}
	if _, err := expMutex.Simulate(ctx, bind, []string{"memoria"}, Limits{}); err != nil {
		t.Fatalf("non-reentrant mutex guard Simulate failed: %v", err)
	}
}

func assertCanonEqual(t *testing.T, label string, clean, hidden any) {
	t.Helper()
	bc, err := CanonicalJSON(clean)
	if err != nil {
		t.Fatalf("%s clean CanonicalJSON: %v", label, err)
	}
	bh, err := CanonicalJSON(hidden)
	if err != nil {
		t.Fatalf("%s hidden CanonicalJSON: %v", label, err)
	}
	if !bytes.Equal(bc, bh) {
		t.Fatalf("%s diverged between clean and hidden worlds:\nclean=%s\nhidden=%s", label, bc, bh)
	}
}

func assertDevCoverageReason(t *testing.T, cov []SourceCoverage, wantReason string) {
	t.Helper()
	ok := slices.ContainsFunc(cov, func(c SourceCoverage) bool {
		return c.Facet == FacetDevelopment && c.Status == CoverageUnavailable && c.Diagnostic == DiagUnavailable && c.Reason == wantReason
	})
	if !ok {
		t.Fatalf("missing typed development CoverageUnavailable(%q) in %+v", wantReason, cov)
	}
}

func cRefOrPanic(t *testing.T, c Claim) Ref {
	t.Helper()
	r, err := ClaimRef(c)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestSelfExplainerAudienceIdentityDiffAndLabelPreflight(t *testing.T) {
	ctx := t.Context()
	cfg := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	aud := rtAudience("task-1")
	subj, pk := aud.SubjectID(), aud.PartitionKey()

	// 1. Identity facet Charter/Character/Lineage scrubbing in Compare (paired canonical bytes).
	makeIDWorld := func(t *testing.T, withRevoked bool) (*SelfExplainer, ReadingBinding, *HostState) {
		t.Helper()
		store := newRTMemStore()
		wm := "wm-1"
		if withRevoked {
			wm = "wm-2"
			_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "r-ch", Subject: subj, Partition: pk, RecordID: "charter-rev", Revision: 1, RevokedAt: rtNow()})
			_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "r-orig", Subject: subj, Partition: pk, RecordID: "orig-secret", Revision: 2, RevokedAt: rtNow()})
			_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "r-char", Subject: subj, Partition: pk, RecordID: "char-rev", Revision: 3, RevokedAt: rtNow()})
		}
		store.mu.Lock()
		store.wm[pk] = wm
		store.mu.Unlock()
		charProf := CharacterProfile{
			Schema: SchemaVersion, ID: "char-1", Version: "v1", ScopeRef: pk, ApprovedBy: "operator-01", ApprovedAt: rtNow(),
			StyleTag: "direct", Directness: "direct", Humor: "minimal", ExplanatoryDepth: "balanced", DisagreementMode: "explicit",
			Collaboration: "peer", Portable: true, AllowedStyles: []string{"direct"}, Traits: []CharacterTrait{},
		}
		if withRevoked {
			charProf.ID = "char-rev"
		}
		charRef, _ := charProf.CharacterRef()
		lin, _ := NewLineage(subj, rtNow(), nil)
		if withRevoked {
			origRef := rtRef("orig-secret", "r1", pk)
			lin.OriginRef = &origRef
		}
		chID := "charter-1"
		if withRevoked {
			chID = "charter-rev"
		}
		seed := func(gid string, seq Uint64Str, parent, pin string, setHead bool, val string) {
			idF := IdentityFacet{
				Schema: SchemaVersion, Subject: subj, Partition: pk, Audience: aud, Lineage: lin,
				Incarnation: Incarnation{Schema: SchemaVersion, Subject: subj, InstanceID: "i-1", Role: IncarnationRolePrimary, ConfigRef: cfg, StartedAt: rtNow()},
				Config:      CognitiveConfig{Schema: SchemaVersion, Ref: cfg, ModelProfile: "cfg-a", PolicyProfile: "policy-1", ToolProfile: "tools-1", Environment: "env-1"},
				Charter:     CharterRef{Ref: rtRef(chID, "r1", pk), Authority: ExternalHumanCharterAuthority, ApprovedAt: rtNow()},
				Character:   charRef, CharacterProfile: charProf, DevelopedHabits: []HabitEntry{}, Coverage: CoverageComplete,
			}
			c := rtMakeClaim(aud, "c-1", "r1", OriginObserved, FindingSupported, CurrencyCurrent, val, nil)
			kF := KnowledgeFacet{
				Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1", ConfigRef: cfg, AsOf: rtNow(),
				Claims: []Claim{c}, Edges: []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
			}
			rtSeedGen(t, store, aud, rtSeedOpts{
				genID: gid, seq: seq, parentID: parent, memPin: pin, wm: wm, setHead: setHead,
				facets: map[FacetKind]FacetPayload{
					FacetIdentity:  rtPayloadFromVal(t, FacetIdentity, subj, pk, idF, nil),
					FacetKnowledge: rtPayloadFromVal(t, FacetKnowledge, subj, pk, kF, nil),
				},
			})
		}
		seed("g-1", 1, "", "pin-1", false, `{"v":1}`)
		// Change revoked charter/character in g-2 when withRevoked so any leak would appear in Compare.
		if withRevoked {
			charProf.Version = "v2"
			charRef, _ = charProf.CharacterRef()
		}
		seed("g-2", 2, "g-1", "pin-2", true, `{"v":2}`)

		host := rtHostState(aud, cfg, "policy-1", "disc-1", wm, "hs-1")
		ledger := rtLedger(aud, "L1", "hs-1")
		r, err := NewSelfReader(ReaderConfig{
			Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow,
			LiveHostState: func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
			LiveLedger:    func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ledger.Clone(), true, nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.Close() })
		exp, err := NewSelfExplainer(ExplainerConfig{
			Reader: r,
			Questions: []Question{
				{Schema: SchemaVersion, ID: "q-b", Audience: aud, ObjectiveRef: rtRef("o-1", "r1", pk), Topic: "b", TriggerRef: rtRef("c-1", "r1", pk), Dependencies: []Ref{}, ResolutionMethod: "m", NextReviewCondition: "n", Status: "open"},
				{Schema: SchemaVersion, ID: "q-a", Audience: aud, ObjectiveRef: rtRef("o-1", "r1", pk), Topic: "a", TriggerRef: rtRef("c-1", "r1", pk), Dependencies: []Ref{}, ResolutionMethod: "m", NextReviewCondition: "n", Status: "open"},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return exp, rtBinding(aud, ReadingProfileInvestigation, "g-2", "pin-2", "policy-1", "disc-1", wm, "L1", "hs-1", cfg), &host
	}
	expClean, bindClean, _ := makeIDWorld(t, false)
	expRev, bindRev, hostRev := makeIDWorld(t, true)
	dc, err := expClean.Compare(ctx, bindClean, "g-1", "g-2", Limits{})
	if err != nil {
		t.Fatal(err)
	}
	dr, err := expRev.Compare(ctx, bindRev, "g-1", "g-2", Limits{})
	if err != nil {
		t.Fatal(err)
	}
	assertCanonEqual(t, "Compare(identity-scrub)", dc, dr)
	rawDR, _ := CanonicalJSON(dr)
	for _, secret := range []string{"charter-rev", "char-rev", "orig-secret"} {
		if bytes.Contains(rawDR, []byte(secret)) {
			t.Fatalf("Compare leaked revoked identity field %q: %s", secret, rawDR)
		}
	}

	// 2. Questions sorted by ID BEFORE MaxItems truncation.
	lim1 := rtLimits()
	lim1.MaxItems = 1
	qr, err := expClean.Questions(ctx, bindClean, lim1)
	if err != nil || len(qr.Questions) != 1 || qr.Questions[0].ID != "q-a" {
		t.Fatalf("expected q-a after sort-before-truncate, got err=%v qs=%+v", err, qr.Questions)
	}

	// 3. Every individual Audience field mismatch and ReadingProfileTask without Task fail with NewNotVisibleError.
	_, errNone := expClean.Why(ctx, bindClean, "absent", Limits{})
	variants := []Audience{
		{Tenant: "other", Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation, Purpose: aud.Purpose, Task: aud.Task},
		{Tenant: aud.Tenant, Subject: "ada-99", Principal: aud.Principal, Conversation: aud.Conversation, Purpose: aud.Purpose, Task: aud.Task},
		{Tenant: aud.Tenant, Subject: aud.Subject, Principal: "other-op", Conversation: aud.Conversation, Purpose: aud.Purpose, Task: aud.Task},
		{Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: "other-conv", Purpose: aud.Purpose, Task: aud.Task},
		{Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation, Purpose: "other-purpose", Task: aud.Task},
		{Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation, Purpose: aud.Purpose, Task: "task-99"},
	}
	for i, va := range variants {
		vb := bindClean
		vb.Audience = va
		_, e := expClean.Why(ctx, vb, "c-1", Limits{})
		assertNotVisible(t, "Audience variant", e)
		if e.Error() != errNone.Error() {
			t.Fatalf("variant %d broke non-oracle error parity: %v vs %v", i, e, errNone)
		}
	}
	tasklessTask := bindClean
	tasklessTask.Profile = ReadingProfileTask
	tasklessTask.Audience.Task = ""
	if _, err := expClean.Why(ctx, tasklessTask, "c-1", Limits{}); err == nil || !hasDiagCode(err, DiagUnavailable) {
		t.Fatalf("expected unavailable for taskless ReadingProfileTask, got %v", err)
	}

	// 4. Quarantined host fails closed with DiagOutcomeUncertain / ErrQuarantined.
	hostRev.Quarantined = true
	if _, err := expRev.Coverage(ctx, bindRev, "", Limits{}); !errors.Is(err, ErrQuarantined) || !hasDiagCode(err, DiagOutcomeUncertain) {
		t.Fatalf("expected ErrQuarantined, got %v", err)
	}
	hostRev.Quarantined = false

	// 5. Missing surviving claim label metadata under active label revocation fails closed in Explain.
	lblStore := newRTMemStore()
	_ = lblStore.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "r-lbl", Subject: subj, Partition: pk, LabelRef: "secret", Revision: 1, RevokedAt: rtNow()})
	lblStore.mu.Lock()
	lblStore.wm[pk] = "wm-l1"
	lblStore.mu.Unlock()
	c1 := rtMakeClaim(aud, "c-unlabeled", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"x":1}`, nil)
	rtSeedGen(t, lblStore, aud, rtSeedOpts{
		genID: "g-1", setHead: true, wm: "wm-l1",
		facets: map[FacetKind]FacetPayload{FacetKnowledge: rtPayloadFromVal(t, FacetKnowledge, subj, pk, KnowledgeFacet{
			Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1", ConfigRef: cfg, AsOf: rtNow(),
			Claims: []Claim{c1}, Edges: []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
		}, nil)},
	})
	lh := rtHostState(aud, cfg, "policy-1", "disc-1", "wm-l1", "hs-1")
	ll := rtLedger(aud, "L1", "hs-1")
	lr, _ := NewSelfReader(ReaderConfig{
		Generations: lblStore, Revocations: lblStore, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow,
		LiveHostState: func(context.Context, Audience) (HostState, error) { return lh.Clone(), nil },
		LiveLedger:    func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ll.Clone(), true, nil },
	})
	defer func() { _ = lr.Close() }()
	le, _ := NewSelfExplainer(ExplainerConfig{Reader: lr})
	lb := rtBinding(aud, ReadingProfileInvestigation, "g-1", "pin-1", "policy-1", "disc-1", "wm-l1", "L1", "hs-1", cfg)
	if _, err := le.Explain(ctx, lb, cRefOrPanic(t, c1), Limits{}); err == nil {
		t.Fatal("expected Explain to fail closed when label revocation lacks surviving claim label metadata")
	} else {
		assertNotVisible(t, "Explain(missing-label-meta)", err)
	}
}

func TestSelfExplainerRawRefRemapLabelSourceScopingAndSimFallbacks(t *testing.T) {
	ctx := t.Context()
	cfg := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	aud := rtAudience("task-1")
	subj, pk := aud.SubjectID(), aud.PartitionKey()

	// 1. Raw persisted ClaimRef + EdgeDerivedFrom traversal after scrubbing revoked Contrary/Supersedes,
	//    plus label-only revocation carrying SourceID:"builds" must NOT falsely revoke source "builds".
	mkExplainWorld := func(t *testing.T, withHidden bool) (*SelfExplainer, ReadingBinding, Ref, Ref, Ref) {
		t.Helper()
		store := newRTMemStore()
		evPub := rtRef("ev-pub", "r1", pk)
		cBase := rtMakeClaim(aud, "c-base", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"v":1}`, nil)
		cBase.Supporting = []Ref{evPub}
		cBaseRef := cRefOrPanic(t, cBase)

		cRev := rtMakeClaim(aud, "c-rev", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"secret":1}`, nil)
		cRevRef := cRefOrPanic(t, cRev)

		cSecLbl := rtMakeClaim(aud, "c-sec-lbl", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"secret":2}`, nil)
		cSecLblRef := cRefOrPanic(t, cSecLbl)

		cDerived := rtMakeClaim(aud, "c-derived", "r1", OriginInferred, FindingSupported, CurrencyCurrent, `{"v":2}`, nil)
		if withHidden {
			cDerived.Supersedes = &cRevRef
			cDerived.Contrary = []Ref{cRevRef}
		}
		cDerivedRef := cRefOrPanic(t, cDerived)

		claims := []Claim{cBase, cDerived}
		edges := []ClaimEdge{{Kind: EdgeDerivedFrom, From: cDerivedRef, To: cBaseRef}}
		claimLabels := map[Ref][]string{
			cBaseRef:    {"public"},
			cDerivedRef: {"public"},
		}
		if withHidden {
			claims = append(claims, cRev, cSecLbl)
			claimLabels[cSecLblRef] = []string{"secret-lbl"}
		}

		wm := "wm-1"
		if withHidden {
			wm = "wm-2"
			_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "r-rec", Subject: subj, Partition: pk, SourceID: "builds", RecordID: "c-rev", Revision: 1, RevokedAt: rtNow()})
			// Label-only revocation WITH SourceID:"builds" must revoke only "secret-lbl", NOT source "builds".
			_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "r-lbl-src", Subject: subj, Partition: pk, SourceID: "builds", LabelRef: "secret-lbl", Revision: 2, RevokedAt: rtNow()})
		}
		store.mu.Lock()
		store.wm[pk] = wm
		store.mu.Unlock()

		rtSeedGen(t, store, aud, rtSeedOpts{
			genID: "g-1", setHead: true, wm: wm,
			facets: map[FacetKind]FacetPayload{
				FacetKnowledge: rtPayloadFromVal(t, FacetKnowledge, subj, pk, KnowledgeFacet{
					Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1", ConfigRef: cfg, AsOf: rtNow(),
					Claims: claims, Edges: edges, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
				}, []string{"builds"}),
			},
		})
		host := rtHostState(aud, cfg, "policy-1", "disc-1", wm, "hs-1")
		ledger := rtLedger(aud, "L9", "hs-1")
		r, err := NewSelfReader(ReaderConfig{
			Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow,
			LiveHostState: func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
			LiveLedger:    func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ledger.Clone(), true, nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.Close() })
		exp, err := NewSelfExplainer(ExplainerConfig{
			Reader: r,
			EvidenceByRef: map[Ref]EvidenceRef{
				evPub: {Owner: "builds", RecordID: "ev-pub", Revision: "r1", Digest: evPub.Digest, Attribution: "independent", OccurredAt: rtNow(), ScopeRef: pk, LabelRefs: []string{"public"}},
			},
			ClaimLabels:    claimLabels,
			EvidenceLabels: map[Ref][]string{evPub: {"public"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		bind := rtBinding(aud, ReadingProfileInvestigation, "g-1", "pin-1", "policy-1", "disc-1", wm, "L9", "hs-1", cfg)
		return exp, bind, cDerivedRef, cSecLblRef, cBaseRef
	}

	expClean, bindClean, cleanDerivedRef, _, _ := mkExplainWorld(t, false)
	expHidden, bindHidden, rawHiddenDerivedRef, secLblRef, _ := mkExplainWorld(t, true)

	treeClean, err := expClean.Explain(ctx, bindClean, cleanDerivedRef, Limits{})
	if err != nil {
		t.Fatalf("Explain clean derived: %v", err)
	}
	// Passing the raw persisted ClaimRef (with pre-scrub digest) must resolve, remap EdgeDerivedFrom, and match clean world.
	treeHiddenRaw, err := expHidden.Explain(ctx, bindHidden, rawHiddenDerivedRef, Limits{})
	if err != nil {
		t.Fatalf("Explain hidden raw persisted ref: %v", err)
	}
	if len(treeHiddenRaw.Children) != 1 || treeHiddenRaw.Children[0].Root.ID != "c-base" {
		t.Fatalf("expected EdgeDerivedFrom child c-base after raw-to-scrub remap, got %+v", treeHiddenRaw.Children)
	}
	assertCanonEqual(t, "Explain(raw-ref-remap)", treeClean, treeHiddenRaw)

	// Bogus digest and label-revoked claim still fail closed with uniform NewNotVisibleError.
	bogusRef := rawHiddenDerivedRef
	bogusRef.Digest = DigestBytes([]byte("wrong-digest"))
	_, errBogus := expHidden.Explain(ctx, bindHidden, bogusRef, Limits{})
	_, errSecLbl := expHidden.Explain(ctx, bindHidden, secLblRef, Limits{})
	assertNotVisible(t, "Explain(bogus-digest)", errBogus)
	assertNotVisible(t, "Explain(label-revoked-with-source)", errSecLbl)

	// 2. Simulate --without-source and --without-model surface surviving Fallbacks, and revoked ResolutionMethod hides Question.
	simStore := newRTMemStore()
	_ = simStore.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "r-qmeth", Subject: subj, Partition: pk, SourceID: "q-src", RecordID: "rev-res-method", Revision: 1, RevokedAt: rtNow()})
	simStore.mu.Lock()
	simStore.wm[pk] = "wm-2"
	simStore.mu.Unlock()

	capF := CapabilityFacet{
		Schema: SchemaVersion, Domain: DomainCapabilitiesFacet, Subject: subj, Partition: pk,
		PolicyRevision: "policy-1", ConfigRef: cfg, Context: ApplicabilityContext{ModelProfile: "cfg-a", MethodIrrelevance: map[string][]string{}},
		AsOf: rtNow(),
		Entries: []CapabilityEntry{
			expCapEntry("remote-exec", "cfg-a", []string{"runner"}, "available", "capable", "affordable", "appropriate", nil, []FallbackOption{{
				ID: "fb-local", ForCapability: "remote-exec", FallbackCapability: "local-exec",
				Condition: "degraded", Priority: 1, Deterministic: true, RequiredComponents: []string{"local-exec"},
			}}),
			expCapEntry("local-exec", "cfg-b", []string{"local"}, "available", "capable", "affordable", "appropriate", nil, nil),
		},
		Dependencies: []CapabilityDependency{{DependentID: "plan-deploy", Requires: []string{"remote-exec"}}},
		Coverage:     []SourceCoverage{}, Conflicts: []Conflict{},
	}
	rtSeedGen(t, simStore, aud, rtSeedOpts{
		genID: "g-1", setHead: true, wm: "wm-2",
		facets: map[FacetKind]FacetPayload{FacetCapabilities: rtPayloadFromVal(t, FacetCapabilities, subj, pk, capF, []string{"builds"})},
	})
	simHost := rtHostState(aud, cfg, "policy-1", "disc-1", "wm-2", "hs-1")
	simLedger := rtLedger(aud, "L9", "hs-1")
	simReader, _ := NewSelfReader(ReaderConfig{
		Generations: simStore, Revocations: simStore, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow,
		LiveHostState: func(context.Context, Audience) (HostState, error) { return simHost.Clone(), nil },
		LiveLedger:    func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return simLedger.Clone(), true, nil },
	})
	defer func() { _ = simReader.Close() }()
	simExp, err := NewSelfExplainer(ExplainerConfig{
		Reader: simReader,
		Questions: []Question{
			{
				Schema: SchemaVersion, ID: "q-visible", Audience: aud,
				ObjectiveRef: rtRef("plan-deploy", "r1", pk), Topic: "deploy",
				TriggerRef: rtRef("remote-exec", "r1", pk), Dependencies: []Ref{},
				ResolutionMethod: "ok-method", NextReviewCondition: "on change", Status: "open",
			},
			{
				Schema: SchemaVersion, ID: "q-rev-method", Audience: aud,
				ObjectiveRef: rtRef("plan-deploy", "r1", pk), Topic: "secret method",
				TriggerRef: rtRef("remote-exec", "r1", pk), Dependencies: []Ref{},
				ResolutionMethod: "rev-res-method", NextReviewCondition: "on change", Status: "open",
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	simBind := rtBinding(aud, ReadingProfileInvestigation, "g-1", "pin-1", "policy-1", "disc-1", "wm-2", "L9", "hs-1", cfg)

	qRes, err := simExp.Questions(ctx, simBind, Limits{})
	if err != nil || len(qRes.Questions) != 1 || qRes.Questions[0].ID != "q-visible" {
		t.Fatalf("expected only q-visible after ResolutionMethod revocation, got err=%v qs=%+v", err, qRes.Questions)
	}
	for _, removed := range [][]string{{"runner"}, {"cfg-a"}} {
		cf, err := simExp.Simulate(ctx, simBind, removed, Limits{})
		if err != nil {
			t.Fatalf("Simulate(%v): %v", removed, err)
		}
		if !slices.Contains(cf.Fallbacks, "local-exec") {
			t.Fatalf("Simulate(%v): expected local-exec fallback, got %+v", removed, cf.Fallbacks)
		}
		if !slices.Equal(cf.AffectedQuestions, []string{"q-visible"}) {
			t.Fatalf("Simulate(%v): expected only q-visible in AffectedQuestions, got %+v", removed, cf.AffectedQuestions)
		}
	}
}

func TestSelfExplainerHistoryHiddenParentAndSimulateClosureFallbacks(t *testing.T) {
	ctx := t.Context()
	cfg := ConfigRef{ID: "cfg-a", Revision: "r1", Digest: DigestBytes([]byte("cfg-a"))}
	aud := rtAudience("task-1")
	subj, pk := aud.SubjectID(), aud.PartitionKey()

	// 1. C10 paired History: visible child with denied/revoked/drop-all parent vs absent parent.
	mkHistWorld := func(t *testing.T, mode string) (*SelfExplainer, ReadingBinding) {
		t.Helper()
		store := newRTMemStore()
		wm := "wm-1"
		denied := []string{}
		dropAll := false
		parentID := ""
		if mode == "absent" {
			parentID = "g-missing-parent"
		} else {
			parentID = "g-hidden-parent"
			rtSeedGen(t, store, aud, rtSeedOpts{
				genID: parentID, seq: 1, memPin: "pin-1", discRev: "disc-1", wm: "wm-1", setHead: false,
				facets: map[FacetKind]FacetPayload{
					FacetCapabilities: rtPayloadFromVal(t, FacetCapabilities, subj, pk, CapabilityFacet{
						Schema: SchemaVersion, Domain: DomainCapabilitiesFacet, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
						ConfigRef: cfg, Context: ApplicabilityContext{ModelProfile: "cfg-a", MethodIrrelevance: map[string][]string{}}, AsOf: rtNow(),
						Entries:      []CapabilityEntry{expCapEntry("verification", "cfg-a", []string{"builds"}, "available", "unknown", "affordable", "appropriate", nil, nil)},
						Dependencies: []CapabilityDependency{}, Coverage: []SourceCoverage{}, Conflicts: []Conflict{},
					}, []string{"builds"}),
				},
			})
		}
		switch mode {
		case "denied_parent":
			denied = []string{parentID}
		case "revoked_parent":
			wm = "wm-2"
			_ = store.PutRevocation(ctx, RevocationRecord{Schema: SchemaVersion, ID: "r-par", Subject: subj, Partition: pk, SourceID: "gen-src", RecordID: parentID, Revision: 1, RevokedAt: rtNow()})
		case "drop_all_historic":
			dropAll = true
		}
		store.mu.Lock()
		store.wm[pk] = wm
		store.mu.Unlock()

		rtSeedGen(t, store, aud, rtSeedOpts{
			genID: "g-2", seq: 2, parentID: parentID, memPin: "pin-2", discRev: "disc-2", wm: wm, setHead: true,
			facets: map[FacetKind]FacetPayload{
				FacetCapabilities: rtPayloadFromVal(t, FacetCapabilities, subj, pk, CapabilityFacet{
					Schema: SchemaVersion, Domain: DomainCapabilitiesFacet, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
					ConfigRef: cfg, Context: ApplicabilityContext{ModelProfile: "cfg-a", MethodIrrelevance: map[string][]string{}}, AsOf: rtNow(),
					Entries:      []CapabilityEntry{expCapEntry("verification", "cfg-a", []string{"builds"}, "available", "capable", "affordable", "appropriate", nil, nil)},
					Dependencies: []CapabilityDependency{}, Coverage: []SourceCoverage{}, Conflicts: []Conflict{},
				}, []string{"builds"}),
			},
		})
		host := rtHostState(aud, cfg, "policy-1", "disc-2", wm, "hs-2")
		host.HistoricDisclosure = &HistoricDisclosureValidation{
			ValidatedForDisclosureRevision: "disc-2", ValidatedForRevocationWatermark: wm,
			DropAllHistoricRefs: dropAll, DeniedRefs: denied,
		}
		ledger := rtLedger(aud, "L9", "hs-2")
		r, err := NewSelfReader(ReaderConfig{
			Generations: store, Revocations: store, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow,
			LiveHostState: func(context.Context, Audience) (HostState, error) { return host.Clone(), nil },
			LiveLedger:    func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return ledger.Clone(), true, nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.Close() })
		exp, err := NewSelfExplainer(ExplainerConfig{Reader: r})
		if err != nil {
			t.Fatal(err)
		}
		return exp, rtBinding(aud, ReadingProfileInvestigation, "g-2", "pin-2", "policy-1", "disc-2", wm, "L9", "hs-2", cfg)
	}

	expAbsent, bindAbsent := mkHistWorld(t, "absent")
	lim1 := rtLimits()
	lim1.MaxItems = 1
	absExplicit, err := expAbsent.History(ctx, bindAbsent, "verification", []string{"g-2"}, Limits{})
	if err != nil {
		t.Fatalf("absent explicit History: %v", err)
	}
	absWalk, err := expAbsent.History(ctx, bindAbsent, "verification", nil, lim1)
	if err != nil {
		t.Fatalf("absent walk History: %v", err)
	}

	for _, mode := range []string{"denied_parent", "revoked_parent", "drop_all_historic"} {
		expHid, bindHid := mkHistWorld(t, mode)
		hidExplicit, err := expHid.History(ctx, bindHid, "verification", []string{"g-2"}, Limits{})
		if err != nil {
			t.Fatalf("%s explicit History: %v", mode, err)
		}
		assertCanonEqual(t, "History explicit ("+mode+")", absExplicit, hidExplicit)
		rawExp, _ := CanonicalJSON(hidExplicit)
		if bytes.Contains(rawExp, []byte("g-hidden-parent")) || hidExplicit.Entries[0].ParentID != "" {
			t.Fatalf("%s explicit History leaked hidden ParentID: %s", mode, rawExp)
		}

		hidWalk, err := expHid.History(ctx, bindHid, "verification", nil, lim1)
		if err != nil {
			t.Fatalf("%s walk History: %v", mode, err)
		}
		assertCanonEqual(t, "History walk maxItems=1 ("+mode+")", absWalk, hidWalk)
		if hidWalk.Truncated || hidWalk.Entries[0].ParentID != "" {
			t.Fatalf("%s walk History leaked truncation or parent: %+v", mode, hidWalk)
		}
	}

	// 2. Experiment E: full closure before subtracting Unaffected & deriving Fallbacks.
	//    - local-exec fallback requires plan-deploy (which requires remote-exec) -> MUST NOT appear in Fallbacks.
	//    - claim-fallback requires c-dep (which depends on remote-exec) -> MUST NOT appear in Fallbacks.
	//    - clean-fallback has only unaffected requirements -> MUST appear in Fallbacks.
	//    - cap-dep & cap-dep-2 are CapabilityEntries that depend transitively on remote-exec -> MUST be in
	//      NewlyAffected & Revalidation and MUST NOT remain in Unaffected.
	simStore := newRTMemStore()
	simStore.mu.Lock()
	simStore.wm[pk] = "wm-1"
	simStore.mu.Unlock()
	cDep := rtMakeClaim(aud, "c-dep", "r1", OriginObserved, FindingSupported, CurrencyCurrent, `{"dep":1}`, nil)
	cDep.DependsOn = []Ref{{ID: "remote-exec", Revision: "r1", Digest: DigestBytes([]byte("remote-exec")), ScopeRef: pk}}

	capF := CapabilityFacet{
		Schema: SchemaVersion, Domain: DomainCapabilitiesFacet, Subject: subj, Partition: pk,
		PolicyRevision: "policy-1", ConfigRef: cfg, Context: ApplicabilityContext{ModelProfile: "cfg-a", MethodIrrelevance: map[string][]string{}},
		AsOf: rtNow(),
		Entries: []CapabilityEntry{
			expCapEntry("remote-exec", "cfg-a", []string{"runner"}, "available", "capable", "affordable", "appropriate", nil, []FallbackOption{
				{ID: "fb-broken-dep", ForCapability: "remote-exec", FallbackCapability: "local-exec", Condition: "down", Priority: 1, RequiredComponents: []string{"local-exec", "plan-deploy"}},
				{ID: "fb-broken-claim", ForCapability: "remote-exec", FallbackCapability: "claim-fallback", Condition: "down", Priority: 2, RequiredComponents: []string{"claim-fallback", "c-dep"}},
				{ID: "fb-clean", ForCapability: "remote-exec", FallbackCapability: "clean-fallback", Condition: "down", Priority: 3, RequiredComponents: []string{"clean-fallback"}},
			}),
			expCapEntry("local-exec", "cfg-b", []string{"local"}, "available", "capable", "affordable", "appropriate", nil, nil),
			expCapEntry("claim-fallback", "cfg-b", []string{"local"}, "available", "capable", "affordable", "appropriate", nil, nil),
			expCapEntry("clean-fallback", "cfg-b", []string{"local"}, "available", "capable", "affordable", "appropriate", nil, nil),
			expCapEntry("cap-dep", "cfg-b", []string{"local"}, "available", "capable", "affordable", "appropriate", nil, nil),
			expCapEntry("cap-dep-2", "cfg-b", []string{"local"}, "available", "capable", "affordable", "appropriate", nil, nil),
		},
		Dependencies: []CapabilityDependency{
			{DependentID: "plan-deploy", Requires: []string{"remote-exec"}},
			{DependentID: "cap-dep", Requires: []string{"remote-exec"}},
			{DependentID: "cap-dep-2", Requires: []string{"cap-dep"}},
		},
		Coverage: []SourceCoverage{}, Conflicts: []Conflict{},
	}
	rtSeedGen(t, simStore, aud, rtSeedOpts{
		genID: "g-1", setHead: true, wm: "wm-1",
		facets: map[FacetKind]FacetPayload{
			FacetKnowledge: rtPayloadFromVal(t, FacetKnowledge, subj, pk, KnowledgeFacet{
				Schema: SchemaVersion, Subject: subj, Partition: pk, PolicyRevision: "policy-1", ConfigRef: cfg, AsOf: rtNow(),
				Claims: []Claim{cDep}, Edges: []ClaimEdge{}, Conflicts: []Conflict{}, Coverage: []SourceCoverage{},
			}, []string{"builds"}),
			FacetCapabilities: rtPayloadFromVal(t, FacetCapabilities, subj, pk, capF, []string{"builds"}),
		},
	})
	simHost := rtHostState(aud, cfg, "policy-1", "disc-1", "wm-1", "hs-1")
	simLedger := rtLedger(aud, "L9", "hs-1")
	simReader, err := NewSelfReader(ReaderConfig{
		Generations: simStore, Revocations: simStore, AdmissionGuard: rtStaticGuard(), LedgerIsolated: true, Clock: rtNow,
		LiveHostState: func(context.Context, Audience) (HostState, error) { return simHost.Clone(), nil },
		LiveLedger:    func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return simLedger.Clone(), true, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = simReader.Close() }()
	simExp, err := NewSelfExplainer(ExplainerConfig{Reader: simReader})
	if err != nil {
		t.Fatal(err)
	}
	simBind := rtBinding(aud, ReadingProfileInvestigation, "g-1", "pin-1", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg)

	cf, err := simExp.Simulate(ctx, simBind, []string{"remote-exec"}, Limits{})
	if err != nil {
		t.Fatalf("Simulate(remote-exec): %v", err)
	}
	if !slices.Equal(cf.Fallbacks, []string{"clean-fallback"}) {
		t.Fatalf("expected only [clean-fallback] after closure-aware requirement checks, got %+v", cf.Fallbacks)
	}
	for _, depCap := range []string{"plan-deploy", "cap-dep", "cap-dep-2", "c-dep"} {
		if !slices.Contains(cf.NewlyAffected, depCap) || !slices.Contains(cf.Revalidation, depCap) {
			t.Fatalf("expected %q in NewlyAffected & Revalidation, got newly=%v reval=%v", depCap, cf.NewlyAffected, cf.Revalidation)
		}
		if slices.Contains(cf.Unaffected, depCap) {
			t.Fatalf("dependent %q remained in Unaffected alongside NewlyAffected: unaff=%v", depCap, cf.Unaffected)
		}
	}
	for _, u := range cf.Unaffected {
		if slices.Contains(cf.NewlyAffected, u) || slices.Contains(cf.Revalidation, u) ||
			slices.Contains(cf.Unavailable, u) || slices.Contains(cf.RemovedRefs, u) {
			t.Fatalf("Unaffected %q overlaps affected sets: %+v", u, cf)
		}
	}

	// 3. History admission races between head (g-2) and parent (g-1):
	//    watermark change, uncertain revocation, and context cancellation MUST fail closed
	//    with zero history entries and a typed error (never emitting g-2 as if g-1 were absent).
	for _, raceKind := range []string{"watermark_flip", "uncertain_revocation", "ctx_cancel"} {
		t.Run("history_parent_race_"+raceKind, func(t *testing.T) {
			rStore := newRTMemStore()
			rStore.mu.Lock()
			rStore.wm[pk] = "wm-1"
			rStore.mu.Unlock()
			rtSeedGen(t, rStore, aud, rtSeedOpts{
				genID: "g-1", seq: 1, memPin: "pin-1", discRev: "disc-1", wm: "wm-1", setHead: false,
				facets: map[FacetKind]FacetPayload{
					FacetCapabilities: rtPayloadFromVal(t, FacetCapabilities, subj, pk, CapabilityFacet{
						Schema: SchemaVersion, Domain: DomainCapabilitiesFacet, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
						ConfigRef: cfg, Context: ApplicabilityContext{ModelProfile: "cfg-a", MethodIrrelevance: map[string][]string{}}, AsOf: rtNow(),
						Entries:      []CapabilityEntry{expCapEntry("verification", "cfg-a", []string{"builds"}, "available", "unknown", "affordable", "appropriate", nil, nil)},
						Dependencies: []CapabilityDependency{}, Coverage: []SourceCoverage{}, Conflicts: []Conflict{},
					}, []string{"builds"}),
				},
			})
			rtSeedGen(t, rStore, aud, rtSeedOpts{
				genID: "g-2", seq: 2, parentID: "g-1", memPin: "pin-2", discRev: "disc-1", wm: "wm-1", setHead: true,
				facets: map[FacetKind]FacetPayload{
					FacetCapabilities: rtPayloadFromVal(t, FacetCapabilities, subj, pk, CapabilityFacet{
						Schema: SchemaVersion, Domain: DomainCapabilitiesFacet, Subject: subj, Partition: pk, PolicyRevision: "policy-1",
						ConfigRef: cfg, Context: ApplicabilityContext{ModelProfile: "cfg-a", MethodIrrelevance: map[string][]string{}}, AsOf: rtNow(),
						Entries:      []CapabilityEntry{expCapEntry("verification", "cfg-a", []string{"builds"}, "available", "capable", "affordable", "appropriate", nil, nil)},
						Dependencies: []CapabilityDependency{}, Coverage: []SourceCoverage{}, Conflicts: []Conflict{},
					}, []string{"builds"}),
				},
			})

			for _, explicitGens := range [][]string{nil, {"g-2"}} {
				rStore.mu.Lock()
				rStore.wm[pk] = "wm-1"
				rStore.mu.Unlock()

				callCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				admissions := 0
				uncertainNow := false
				rHost := rtHostState(aud, cfg, "policy-1", "disc-1", "wm-1", "hs-1")
				rLedger := rtLedger(aud, "L9", "hs-1")
				rReader, err := NewSelfReader(ReaderConfig{
					Generations: rStore, Revocations: rStore, LedgerIsolated: true, Clock: rtNow,
					AdmissionGuard: func(_ context.Context, _ Audience, fn func() error) error {
						admissions++
						if admissions == 2 {
							switch raceKind {
							case "watermark_flip":
								rStore.mu.Lock()
								rStore.wm[pk] = "wm-2"
								rStore.mu.Unlock()
							case "uncertain_revocation":
								uncertainNow = true
							case "ctx_cancel":
								cancel()
							}
						}
						return fn()
					},
					RevocationUncertain: func(context.Context, Audience) (bool, error) { return uncertainNow, nil },
					LiveHostState:       func(context.Context, Audience) (HostState, error) { return rHost.Clone(), nil },
					LiveLedger:          func(context.Context, Audience) (LiveLedgerSnapshot, bool, error) { return rLedger.Clone(), true, nil },
				})
				if err != nil {
					t.Fatal(err)
				}
				rExp, err := NewSelfExplainer(ExplainerConfig{Reader: rReader})
				if err != nil {
					_ = rReader.Close()
					t.Fatal(err)
				}
				rBind := rtBinding(aud, ReadingProfileInvestigation, "g-2", "pin-2", "policy-1", "disc-1", "wm-1", "L9", "hs-1", cfg)
				got, err := rExp.History(callCtx, rBind, "verification", explicitGens, Limits{})
				_ = rReader.Close()
				if err == nil {
					t.Fatalf("race=%s explicit=%v: expected fail-closed error, got history=%+v", raceKind, explicitGens, got)
				}
				if len(got.Entries) != 0 || got.Capability != "" || got.Schema != 0 {
					t.Fatalf("race=%s explicit=%v: expected zero CapabilityHistory on error, got %+v", raceKind, explicitGens, got)
				}
				switch raceKind {
				case "watermark_flip":
					if !hasDiagCode(err, DiagPinChanged) || !errors.Is(err, ErrRevoked) {
						t.Fatalf("watermark_flip explicit=%v: got err=%v, want DiagPinChanged/ErrRevoked", explicitGens, err)
					}
				case "uncertain_revocation":
					if !hasDiagCode(err, DiagOutcomeUncertain) || !errors.Is(err, ErrOutcomeUncertain) {
						t.Fatalf("uncertain_revocation explicit=%v: got err=%v, want DiagOutcomeUncertain/ErrOutcomeUncertain", explicitGens, err)
					}
				case "ctx_cancel":
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("ctx_cancel explicit=%v: got err=%v, want context.Canceled", explicitGens, err)
					}
				}
			}
		})
	}
}
