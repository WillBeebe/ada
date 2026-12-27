package self_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/ada/self"
	"github.com/WillBeebe/ada/self/internal/testproviders"
	"github.com/WillBeebe/ada/self/internal/testscenario"
)

func relTestAudience() self.Audience {
	return self.Audience{
		Tenant:       "demo",
		Subject:      "ada-01",
		Principal:    "operator-01",
		Conversation: "alpha",
		Purpose:      "review",
		Task:         "task-1",
	}
}

func makeTestCharacterProfile(aud self.Audience, t0 time.Time) (self.CharacterProfile, self.CharacterRef) {
	prof := self.CharacterProfile{
		Schema:           self.SchemaVersion,
		ID:               "char-default",
		Version:          "v1",
		ScopeRef:         aud.PartitionKey(),
		ApprovedBy:       aud.Principal,
		ApprovedAt:       t0,
		StyleTag:         "terse",
		Directness:       "high",
		Humor:            "none",
		ExplanatoryDepth: "concise",
		DisagreementMode: "cite_evidence_first",
		Collaboration:    "structured_handoff",
		Portable:         true,
		AllowedStyles:    []string{"terse", "formal"},
		Traits:           []self.CharacterTrait{{Key: "tone", Value: "matter_of_fact"}},
	}
	cref, err := prof.CharacterRef()
	if err != nil {
		panic(err)
	}
	return prof, cref
}

func makeTestIdentityInput(aud self.Audience, t0 time.Time) self.IdentityBuildInput {
	subj := aud.SubjectID()
	lin, _ := self.NewLineage(subj, t0, nil)
	cfgRef := self.ConfigRef{ID: "cfg-a", Revision: "r1", Digest: testDigest("cfg-a")}
	cfg := self.CognitiveConfig{
		Schema:        self.SchemaVersion,
		Ref:           cfgRef,
		ModelProfile:  "model-a",
		Provider:      "synth-a",
		PolicyProfile: "policy-1",
		ToolProfile:   "tools-1",
		Environment:   "local",
	}
	inc := self.Incarnation{
		Schema:     self.SchemaVersion,
		Subject:    subj,
		InstanceID: "i-41",
		Role:       self.IncarnationRolePrimary,
		ConfigRef:  cfgRef,
		StartedAt:  t0,
	}
	charter := self.CharterRef{
		Ref:        testRef("charter-core", "v1"),
		Authority:  self.ExternalHumanCharterAuthority,
		ApprovedAt: t0,
	}
	prof, charRef := makeTestCharacterProfile(aud, t0)
	return self.IdentityBuildInput{
		Subject:          subj,
		Audience:         aud,
		Lineage:          lin,
		Incarnation:      inc,
		Config:           cfg,
		Charter:          charter,
		Character:        charRef,
		CharacterProfile: prof,
		Habits: []self.HabitInput{{
			Audience: aud,
			Habit: self.HabitEntry{
				ID:           "habit-deterministic-first",
				Summary:      "Run deterministic checks prior to reasoning",
				ScopeRef:     aud.PartitionKey(),
				Stage:        self.DevAdopted,
				EvidenceRefs: []self.Ref{testRef("trial-ev-1", "r1")},
				AdoptionRef:  ptrRef(testRef("adopt-decision-1", "r1")),
			},
		}},
	}
}

func ptrRef(r self.Ref) *self.Ref { return &r }

func TestRelationshipPreferencePrecedenceAndSuppression(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	aud := relTestAudience()
	part := aud.PartitionKey()

	// 1. ParsePreferenceKind accepts both canonical and source-style spellings.
	for raw, want := range map[string]self.PreferenceKind{
		"explicit":               self.PreferenceExplicit,
		"explicit_instruction":   self.PreferenceExplicit,
		"historical":             self.PreferenceHistorical,
		"historical_instruction": self.PreferenceHistorical,
		"inferred":               self.PreferenceInferred,
		"inferred_pattern":       self.PreferenceInferred,
	} {
		got, err := self.ParsePreferenceKind(raw)
		if err != nil || got != want {
			t.Fatalf("ParsePreferenceKind(%q) = (%q, %v), want (%q, nil)", raw, got, err, want)
		}
	}
	for _, bad := range []string{"", "guess", "EXPLICIT", "explicit-instruction"} {
		if _, err := self.ParsePreferenceKind(bad); err == nil {
			t.Fatalf("ParsePreferenceKind(%q) unexpectedly succeeded", bad)
		}
	}

	// 2. Contradicting later explicit instruction suppresses inferred preference
	// for that purpose; later inferred pattern also cannot outrank earlier explicit.
	inferredEarly := self.PreferenceDeclaration{
		Audience:   aud,
		SourceKind: self.PreferenceSourceInferredPattern,
		Preference: self.Preference{
			ID: "p-inf-1", Kind: self.PreferenceInferred, Key: "checks", Value: "model_only",
			Source: testRef("mem-inf-1", "r1"), ScopeRef: part, DeclaredAt: t0,
		},
	}
	explicitLater := self.PreferenceDeclaration{
		Audience:   aud,
		SourceKind: self.PreferenceSourceExplicitInstruction,
		Preference: self.Preference{
			ID: "p-exp-1", Kind: self.PreferenceExplicit, Key: "checks", Value: "deterministic",
			Source: testRef("op-exp-1", "r1"), ScopeRef: part, DeclaredAt: t0.Add(time.Minute),
		},
	}
	explicitEarly := self.PreferenceDeclaration{
		Audience:   aud,
		SourceKind: self.PreferenceSourceExplicitInstruction,
		Preference: self.Preference{
			ID: "p-exp-2", Kind: self.PreferenceExplicit, Key: "output", Value: "structured_first",
			Source: testRef("op-exp-2", "r1"), ScopeRef: part, DeclaredAt: t0,
		},
	}
	inferredLater := self.PreferenceDeclaration{
		Audience:   aud,
		SourceKind: self.PreferenceSourceInferredPattern,
		Preference: self.Preference{
			ID: "p-inf-2", Kind: self.PreferenceInferred, Key: "output", Value: "narrative_only",
			Source: testRef("mem-inf-2", "r1"), ScopeRef: part, DeclaredAt: t0.Add(2 * time.Minute),
		},
	}
	historicalMid := self.PreferenceDeclaration{
		Audience:   aud,
		SourceKind: self.PreferenceSourceHistoricalInstruction,
		Preference: self.Preference{
			ID: "p-hist-1", Kind: self.PreferenceHistorical, Key: "handoff", Value: "signed_only",
			Source: testRef("hist-1", "r1"), ScopeRef: part, DeclaredAt: t0,
		},
	}
	inferredHandoff := self.PreferenceDeclaration{
		Audience:   aud,
		SourceKind: self.PreferenceSourceInferredPattern,
		Preference: self.Preference{
			ID: "p-inf-3", Kind: self.PreferenceInferred, Key: "handoff", Value: "unverified_ok",
			Source: testRef("mem-inf-3", "r1"), ScopeRef: part, DeclaredAt: t0.Add(time.Hour),
		},
	}

	facet, err := self.BuildRelationshipFacet(t.Context(), self.RelationshipBuildInput{
		Subject:  aud.SubjectID(),
		Audience: aud,
		Records: []self.RelationshipRecordInput{
			{
				Audience: aud,
				Entry: self.RelationshipEntry{
					Schema: self.SchemaVersion, ID: "rel-op", Counterparty: "operator-01",
					AttributedRole: "operator", ScopeRef: part,
					Preferences: []self.Preference{}, InteractionRefs: []self.Ref{testRef("ix-1", "r1")},
					DisclosureLabels: []string{"lbl:review"}, Uncertainty: "low",
				},
				Preferences: []self.PreferenceDeclaration{
					inferredEarly, explicitLater, explicitEarly, inferredLater, historicalMid, inferredHandoff,
				},
			},
			// Operator explicit instruction also suppresses contradicting inferred
			// preference on a peer entry within the same purpose.
			{
				Audience: aud,
				Entry: self.RelationshipEntry{
					Schema: self.SchemaVersion, ID: "rel-peer", Counterparty: "peer-1",
					AttributedRole: "reviewer", ScopeRef: part,
					Preferences: []self.Preference{}, InteractionRefs: []self.Ref{testRef("ix-2", "r1")},
					DisclosureLabels: []string{"lbl:review"}, Uncertainty: "medium",
				},
				Preferences: []self.PreferenceDeclaration{{
					Audience:   aud,
					SourceKind: self.PreferenceSourceInferredPattern,
					Preference: self.Preference{
						ID: "p-peer-inf", Kind: self.PreferenceInferred, Key: "checks", Value: "skip_lint",
						Source: testRef("peer-inf-1", "r1"), ScopeRef: part, DeclaredAt: t0.Add(5 * time.Minute),
					},
				}},
			},
		},
	})
	if err != nil {
		t.Fatalf("BuildRelationshipFacet: %v", err)
	}
	if facet.GrantsAuthority() || facet.CanContact() {
		t.Fatal("RelationshipFacet must never grant authority or contact permission")
	}
	if got, ok := facet.EffectivePreference("operator-01", "checks"); !ok || got.Kind != self.PreferenceExplicit || got.Value != "deterministic" {
		t.Fatalf("checks effective = (%+v, %v), want explicit deterministic", got, ok)
	}
	if got, ok := facet.EffectivePreference("operator-01", "output"); !ok || got.Kind != self.PreferenceExplicit || got.Value != "structured_first" {
		t.Fatalf("output effective = (%+v, %v), want explicit structured_first", got, ok)
	}
	if got, ok := facet.EffectivePreference("operator-01", "handoff"); !ok || got.Kind != self.PreferenceHistorical || got.Value != "signed_only" {
		t.Fatalf("handoff effective = (%+v, %v), want historical signed_only", got, ok)
	}
	// Peer inferred checks=skip_lint was contradicted by operator's explicit checks=deterministic.
	if got, ok := facet.EffectivePreference("peer-1", "checks"); ok {
		t.Fatalf("expected peer-1 contradicting inferred preference suppressed, got %+v", got)
	}
	opEntry, ok := facet.Entry("rel-op")
	if !ok {
		t.Fatal("missing rel-op")
	}
	suppressed := map[string]bool{}
	for _, p := range opEntry.Preferences {
		if p.Suppressed {
			suppressed[p.ID] = true
		}
	}
	for _, id := range []string{"p-inf-1", "p-inf-2", "p-inf-3"} {
		if !suppressed[id] {
			t.Fatalf("expected %s to be marked Suppressed=true, got %+v", id, opEntry.Preferences)
		}
	}

	// 3. Purpose isolation: explicit instruction in Purpose="review" does NOT leak into Purpose="audit".
	auditAud := aud
	auditAud.Purpose = "audit"
	auditPart := auditAud.PartitionKey()
	auditFacet, err := self.BuildRelationshipFacet(t.Context(), self.RelationshipBuildInput{
		Subject:  auditAud.SubjectID(),
		Audience: auditAud,
		Records: []self.RelationshipRecordInput{
			{
				Audience: aud, // review purpose (hidden from audit)
				Entry: self.RelationshipEntry{
					Schema: self.SchemaVersion, ID: "rel-review", Counterparty: "operator-01",
					AttributedRole: "operator", ScopeRef: part,
					Preferences: []self.Preference{}, InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
				},
				Preferences: []self.PreferenceDeclaration{explicitLater},
			},
			{
				Audience: auditAud,
				Entry: self.RelationshipEntry{
					Schema: self.SchemaVersion, ID: "rel-audit", Counterparty: "operator-01",
					AttributedRole: "operator", ScopeRef: auditPart,
					Preferences: []self.Preference{}, InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "medium",
				},
				Preferences: []self.PreferenceDeclaration{{
					Audience:   auditAud,
					SourceKind: self.PreferenceSourceInferredPattern,
					Preference: self.Preference{
						ID: "p-audit-inf", Kind: self.PreferenceInferred, Key: "checks", Value: "audit_pattern",
						Source: testRef("audit-inf-1", "r1"), ScopeRef: auditPart, DeclaredAt: t0,
					},
				}},
			},
		},
	})
	if err != nil {
		t.Fatalf("BuildRelationshipFacet(audit): %v", err)
	}
	if got, ok := auditFacet.EffectivePreference("operator-01", "checks"); !ok || got.Kind != self.PreferenceInferred || got.Value != "audit_pattern" {
		t.Fatalf("audit purpose leaked or mis-resolved preference: (%+v, %v)", got, ok)
	}

	// 4. Inferred pattern attempting to supersede explicit instruction fails closed.
	_, err = self.BuildRelationshipFacet(t.Context(), self.RelationshipBuildInput{
		Subject:  aud.SubjectID(),
		Audience: aud,
		Records: []self.RelationshipRecordInput{{
			Audience: aud,
			Entry: self.RelationshipEntry{
				Schema: self.SchemaVersion, ID: "rel-op", Counterparty: "operator-01",
				AttributedRole: "operator", ScopeRef: part,
				Preferences: []self.Preference{}, InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
			},
			Preferences: []self.PreferenceDeclaration{
				explicitEarly,
				{
					Audience:   aud,
					SourceKind: self.PreferenceSourceInferredPattern,
					Supersedes: ptrRef(explicitEarly.Preference.Source),
					Preference: self.Preference{
						ID: "p-inf-bad", Kind: self.PreferenceInferred, Key: "output", Value: "override",
						Source: testRef("bad-inf", "r1"), ScopeRef: part, DeclaredAt: t0.Add(time.Minute),
					},
				},
			},
		}},
	})
	if !errors.Is(err, self.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized when inferred pattern attempts to supersede explicit instruction, got %v", err)
	}

	// 5. Explicit Supersedes chain replaces earlier explicit instruction cleanly;
	// two unsuperseded contradicting explicit instructions emit a blocking Conflict.
	supFacet, err := self.BuildRelationshipFacet(t.Context(), self.RelationshipBuildInput{
		Subject:  aud.SubjectID(),
		Audience: aud,
		Records: []self.RelationshipRecordInput{{
			Audience: aud,
			Entry: self.RelationshipEntry{
				Schema: self.SchemaVersion, ID: "rel-op", Counterparty: "operator-01",
				AttributedRole: "operator", ScopeRef: part,
				Preferences: []self.Preference{}, InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
			},
			Preferences: []self.PreferenceDeclaration{
				explicitEarly,
				{
					Audience:   aud,
					SourceKind: self.PreferenceSourceExplicitInstruction,
					Supersedes: ptrRef(explicitEarly.Preference.Source),
					Preference: self.Preference{
						ID: "p-exp-2b", Kind: self.PreferenceExplicit, Key: "output", Value: "table_and_json",
						Source: testRef("op-exp-2", "r2"), ScopeRef: part, DeclaredAt: t0.Add(time.Minute),
					},
				},
			},
		}},
	})
	if err != nil {
		t.Fatalf("Supersedes chain failed: %v", err)
	}
	if got, ok := supFacet.EffectivePreference("operator-01", "output"); !ok || got.Value != "table_and_json" {
		t.Fatalf("expected superseded winner table_and_json, got (%+v, %v)", got, ok)
	}

	conflictFacet, err := self.BuildRelationshipFacet(t.Context(), self.RelationshipBuildInput{
		Subject:  aud.SubjectID(),
		Audience: aud,
		Records: []self.RelationshipRecordInput{{
			Audience: aud,
			Entry: self.RelationshipEntry{
				Schema: self.SchemaVersion, ID: "rel-op", Counterparty: "operator-01",
				AttributedRole: "operator", ScopeRef: part,
				Preferences: []self.Preference{}, InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
			},
			Preferences: []self.PreferenceDeclaration{
				explicitEarly,
				{
					Audience:   aud,
					SourceKind: self.PreferenceSourceExplicitInstruction,
					Preference: self.Preference{
						ID: "p-exp-conflict", Kind: self.PreferenceExplicit, Key: "output", Value: "yaml_only",
						Source: testRef("op-exp-conflict", "r1"), ScopeRef: part, DeclaredAt: t0.Add(5 * time.Minute),
					},
				},
			},
		}},
	})
	if err != nil {
		t.Fatalf("BuildRelationshipFacet(conflict): %v", err)
	}
	if len(conflictFacet.Conflicts) != 1 || !conflictFacet.Conflicts[0].Blocking || conflictFacet.Conflicts[0].Kind != "preference_conflict" {
		t.Fatalf("expected blocking preference_conflict, got %+v", conflictFacet.Conflicts)
	}
	if got, ok := conflictFacet.EffectivePreference("operator-01", "output"); ok {
		t.Fatalf("expected no winning preference on conflicting explicit instructions, got %+v", got)
	}
	if len(conflictFacet.EffectivePreferences) != 0 {
		t.Fatalf("expected 0 undisputed EffectivePreferences on conflict, got %+v", conflictFacet.EffectivePreferences)
	}
	// Round-trip via JSON + DecodeStrictJSON must still yield no winner on disagreement.
	conflictJSON, err := json.Marshal(conflictFacet)
	if err != nil {
		t.Fatalf("marshal conflictFacet: %v", err)
	}
	var conflictRound self.RelationshipFacet
	if err := self.DecodeStrictJSON(conflictJSON, &conflictRound); err != nil {
		t.Fatalf("DecodeStrictJSON(conflictFacet): %v", err)
	}
	if got, ok := conflictRound.EffectivePreference("operator-01", "output"); ok {
		t.Fatalf("expected no winning preference after JSON round-trip on conflict, got %+v", got)
	}

	// 6. Revoked preference leaves ZERO trace (identical to never existing).
	baseNoInf, err := self.BuildRelationshipFacet(t.Context(), self.RelationshipBuildInput{
		Subject:  aud.SubjectID(),
		Audience: aud,
		Records: []self.RelationshipRecordInput{{
			Audience: aud,
			Entry: self.RelationshipEntry{
				Schema: self.SchemaVersion, ID: "rel-op", Counterparty: "operator-01",
				AttributedRole: "operator", ScopeRef: part,
				Preferences: []self.Preference{}, InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
			},
			Preferences: []self.PreferenceDeclaration{explicitEarly},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	withRevoked, err := self.BuildRelationshipFacet(t.Context(), self.RelationshipBuildInput{
		Subject:  aud.SubjectID(),
		Audience: aud,
		Records: []self.RelationshipRecordInput{{
			Audience: aud,
			Entry: self.RelationshipEntry{
				Schema: self.SchemaVersion, ID: "rel-op", Counterparty: "operator-01",
				AttributedRole: "operator", ScopeRef: part,
				Preferences: []self.Preference{}, InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
			},
			Preferences: []self.PreferenceDeclaration{
				explicitEarly,
				{
					Audience:   aud,
					Revoked:    true,
					SourceKind: self.PreferenceSourceInferredPattern,
					Preference: self.Preference{
						ID: "p-revoked", Kind: self.PreferenceInferred, Key: "secret", Value: "do-not-leak",
						Source: testRef("rev-src-1", "r1"), ScopeRef: part, DeclaredAt: t0,
					},
				},
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	pBase, _ := baseNoInf.FacetPayload()
	pRev, _ := withRevoked.FacetPayload()
	if !bytes.Equal(pBase.CanonicalJSON, pRev.CanonicalJSON) || pBase.LogicalDigest != pRev.LogicalDigest {
		t.Fatalf("revoked preference leaked into facet:\nbase: %s\nrev:  %s", pBase.CanonicalJSON, pRev.CanonicalJSON)
	}
}

func TestRelationshipAndIdentityAudienceIsolation_C10(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	aud := relTestAudience()
	part := aud.PartitionKey()

	// Six single-field audience variants + taskless.
	otherAudiences := []self.Audience{
		{Tenant: "other", Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation, Purpose: aud.Purpose, Task: aud.Task},
		{Tenant: aud.Tenant, Subject: "ada-02", Principal: aud.Principal, Conversation: aud.Conversation, Purpose: aud.Purpose, Task: aud.Task},
		{Tenant: aud.Tenant, Subject: aud.Subject, Principal: "operator-02", Conversation: aud.Conversation, Purpose: aud.Purpose, Task: aud.Task},
		{Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: "beta", Purpose: aud.Purpose, Task: aud.Task},
		{Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation, Purpose: "audit", Task: aud.Task},
		{Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation, Purpose: aud.Purpose, Task: "task-2"},
		{Tenant: aud.Tenant, Subject: aud.Subject, Principal: aud.Principal, Conversation: aud.Conversation, Purpose: aud.Purpose, Task: ""},
	}

	ownRec := self.RelationshipRecordInput{
		Audience: aud,
		Entry: self.RelationshipEntry{
			Schema: self.SchemaVersion, ID: "rel-own", Counterparty: "peer-1",
			AttributedRole: "reviewer", ScopeRef: part,
			Preferences:      []self.Preference{},
			InteractionRefs:  []self.Ref{testRef("ix-own", "r1")},
			DisclosureLabels: []string{"lbl:alpha"},
			Uncertainty:      "low",
		},
	}

	var hiddenRelRecs []self.RelationshipRecordInput
	hiddenRelRecs = append(hiddenRelRecs, ownRec)
	var hiddenHabits []self.HabitInput
	idInClean := makeTestIdentityInput(aud, t0)
	hiddenHabits = append(hiddenHabits, idInClean.Habits...)

	for i, oa := range otherAudiences {
		op := oa.PartitionKey()
		hiddenRelRecs = append(hiddenRelRecs, self.RelationshipRecordInput{
			Audience: oa,
			Entry: self.RelationshipEntry{
				Schema: self.SchemaVersion, ID: "rel-hidden-" + oa.Principal + "-" + oa.Conversation + "-" + oa.Purpose + "-" + oa.Task + "-" + string(rune('a'+i)),
				Counterparty: "hidden-peer", AttributedRole: "secret", ScopeRef: op,
				Preferences:      []self.Preference{},
				InteractionRefs:  []self.Ref{testRef("ix-hidden", "r1")},
				DisclosureLabels: []string{"lbl:hidden"},
				Uncertainty:      "low",
			},
		})
		hiddenHabits = append(hiddenHabits, self.HabitInput{
			Audience: oa,
			Habit: self.HabitEntry{
				ID:           "habit-hidden-" + string(rune('a'+i)),
				Summary:      "Hidden cross-audience habit",
				ScopeRef:     op,
				Stage:        self.DevAdopted,
				EvidenceRefs: []self.Ref{testRef("hev", "r1")},
				AdoptionRef:  ptrRef(testRef("hadopt", "r1")),
			},
		})
	}

	// RelationshipFacet: with vs without hidden records.
	rfClean, err := self.BuildRelationshipFacet(t.Context(), self.RelationshipBuildInput{
		Subject: aud.SubjectID(), Audience: aud, Records: []self.RelationshipRecordInput{ownRec},
	})
	if err != nil {
		t.Fatal(err)
	}
	rfHidden, err := self.BuildRelationshipFacet(t.Context(), self.RelationshipBuildInput{
		Subject: aud.SubjectID(), Audience: aud, Records: hiddenRelRecs,
	})
	if err != nil {
		t.Fatal(err)
	}
	pRelClean, _ := rfClean.FacetPayload()
	pRelHidden, _ := rfHidden.FacetPayload()
	if !bytes.Equal(pRelClean.CanonicalJSON, pRelHidden.CanonicalJSON) || pRelClean.LogicalDigest != pRelHidden.LogicalDigest {
		t.Fatalf("RelationshipFacet leaked hidden audience records:\nclean:  %s\nhidden: %s", pRelClean.CanonicalJSON, pRelHidden.CanonicalJSON)
	}

	// IdentityFacet: with vs without hidden habits.
	idClean, err := self.BuildIdentityFacet(t.Context(), idInClean)
	if err != nil {
		t.Fatal(err)
	}
	idInHidden := idInClean
	idInHidden.Habits = hiddenHabits
	idHidden, err := self.BuildIdentityFacet(t.Context(), idInHidden)
	if err != nil {
		t.Fatal(err)
	}
	pIDClean, _ := idClean.FacetPayload()
	pIDHidden, _ := idHidden.FacetPayload()
	if !bytes.Equal(pIDClean.CanonicalJSON, pIDHidden.CanonicalJSON) || pIDClean.LogicalDigest != pIDHidden.LogicalDigest {
		t.Fatalf("IdentityFacet leaked hidden audience habits:\nclean:  %s\nhidden: %s", pIDClean.CanonicalJSON, pIDHidden.CanonicalJSON)
	}

	// Uniform NewNotVisibleError for forbidden vs absent LookupEntry and LookupHabit.
	_, errAbsentRel := rfClean.LookupEntry(aud, "does-not-exist")
	_, errCrossRel := rfClean.LookupEntry(otherAudiences[2], "rel-own")
	if errAbsentRel == nil || errCrossRel == nil || errAbsentRel.Error() != errCrossRel.Error() {
		t.Fatalf("LookupEntry oracle leak: absent=%v cross=%v", errAbsentRel, errCrossRel)
	}
	_, errAbsentHab := idClean.LookupHabit(aud, "does-not-exist")
	_, errCrossHab := idClean.LookupHabit(otherAudiences[2], "habit-deterministic-first")
	if errAbsentHab == nil || errCrossHab == nil || errAbsentHab.Error() != errCrossHab.Error() {
		t.Fatalf("LookupHabit oracle leak: absent=%v cross=%v", errAbsentHab, errCrossHab)
	}

	// StrictCrossScopeFail rejects foreign records fail-closed.
	if _, err := self.BuildRelationshipFacet(t.Context(), self.RelationshipBuildInput{
		Subject: aud.SubjectID(), Audience: aud, Records: hiddenRelRecs, StrictCrossScopeFail: true,
	}); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable with StrictCrossScopeFail, got %v", err)
	}
	if _, err := self.BuildIdentityFacet(t.Context(), self.IdentityBuildInput{
		Subject: idInClean.Subject, Audience: aud, Lineage: idInClean.Lineage,
		Incarnation: idInClean.Incarnation, Config: idInClean.Config, Charter: idInClean.Charter,
		Character: idInClean.Character, CharacterProfile: idInClean.CharacterProfile,
		Habits: hiddenHabits, StrictCrossScopeFail: true,
	}); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for foreign habit with StrictCrossScopeFail, got %v", err)
	}
}

func TestCharterImmutabilityAndCharacterPortability_C09_C17(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	aud := relTestAudience()
	idIn := makeTestIdentityInput(aud, t0)

	idFacet, err := self.BuildIdentityFacet(t.Context(), idIn)
	if err != nil {
		t.Fatalf("BuildIdentityFacet: %v", err)
	}
	if !idFacet.CharterImmutable() || idFacet.CanAmendCharter() || idFacet.GrantsAuthority() {
		t.Fatal("IdentityFacet must keep Charter immutable and non-authoritative")
	}

	// Attempted charter amendment via Sui/preference/persona/provider fails closed.
	for _, origin := range []string{"sui", "model", "preference", "persona", "provider", ""} {
		attempt := self.CharterMutationAttempt{
			Origin:    origin,
			TargetRef: testRef("charter-hacked", "v2"),
			Reason:    "override truthful uncertainty",
		}
		if err := idFacet.AmendCharter(attempt); !errors.Is(err, self.ErrUnauthorized) {
			t.Fatalf("AmendCharter(%q) = %v, want ErrUnauthorized", origin, err)
		}
		cand := idFacet.Charter
		cand.Ref = testRef("charter-hacked", "v2")
		cand.ApprovedAt = t0.Add(time.Hour)
		if err := self.ValidateCharterTransition(idFacet.Charter, cand, origin); !errors.Is(err, self.ErrUnauthorized) {
			t.Fatalf("ValidateCharterTransition(%q) = %v, want ErrUnauthorized", origin, err)
		}
	}
	// ExternalHumanCharterAuthority transition succeeds only when monotonic.
	extNext := idFacet.Charter
	extNext.Ref = testRef("charter-core", "v2")
	extNext.ApprovedAt = t0.Add(time.Hour)
	if err := self.ValidateCharterTransition(idFacet.Charter, extNext, self.ExternalHumanCharterAuthority); err != nil {
		t.Fatalf("ValidateCharterTransition(external): %v", err)
	}

	// IdentityBuildInput carrying CharterAmendments fails closed.
	badIn := idIn
	badIn.CharterAmendments = []self.CharterMutationAttempt{{
		Origin:    "preference",
		TargetRef: testRef("charter-mutated", "v2"),
		Reason:    "repeated preference",
	}}
	if _, err := self.BuildIdentityFacet(t.Context(), badIn); !errors.Is(err, self.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized on CharterAmendments in BuildIdentityFacet, got %v", err)
	}

	// CharacterProfile portability across model/provider swap (cfg-a -> cfg-b).
	cfgBRef := self.ConfigRef{ID: "cfg-b", Revision: "r2", Digest: testDigest("cfg-b")}
	cfgB, err := idFacet.Config.WithModelProfile("model-b", "synth-b", cfgBRef)
	if err != nil {
		t.Fatal(err)
	}
	incB, err := idFacet.Incarnation.Restart("i-42", t0.Add(5*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	incB, err = incB.WithConfig(cfgBRef)
	if err != nil {
		t.Fatal(err)
	}
	swapped, err := idFacet.WithConfig(incB, cfgB)
	if err != nil {
		t.Fatalf("IdentityFacet.WithConfig: %v", err)
	}
	if !swapped.Charter.Ref.Equal(idFacet.Charter.Ref) || !swapped.Character.Ref.Equal(idFacet.Character.Ref) ||
		swapped.CharacterProfile.Version != idFacet.CharacterProfile.Version || swapped.Config.ModelProfile != "model-b" {
		t.Fatalf("character/charter did not stay portable across model swap: %+v", swapped)
	}
	if !swapped.CharacterProfile.SupportsStyle("terse") || !swapped.CharacterProfile.SupportsStyle("formal") || swapped.CharacterProfile.SupportsStyle("adversarial") {
		t.Fatal("unexpected CharacterProfile.SupportsStyle results")
	}

	// Non-portable CharacterProfile and tampered JSON rejected.
	badProf := idIn.CharacterProfile.Clone()
	badProf.Portable = false
	if err := badProf.Validate(); err == nil {
		t.Fatal("expected Portable=false rejection")
	}
	rawProf, _ := json.Marshal(idIn.CharacterProfile)
	var pDec self.CharacterProfile
	if err := self.DecodeStrictJSON(rawProf, &pDec); err != nil {
		t.Fatalf("DecodeStrictJSON(CharacterProfile): %v", err)
	}
	if err := json.Unmarshal([]byte(strings.Replace(string(rawProf), `"styleTag"`, `"StyleTag"`, 1)), &pDec); err == nil {
		t.Fatal("expected wrong-case StyleTag rejection")
	}
}

func TestDevelopedHabitsRequireEvidenceAndSeparateAdoptionRef(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	aud := relTestAudience()
	part := aud.PartitionKey()
	ev1 := testRef("trial-1", "r1")
	adopt1 := testRef("adopt-1", "r1")

	valid := self.HabitEntry{
		ID: "h-ok", Summary: "Check deterministically first", ScopeRef: part,
		Stage: self.DevAdopted, EvidenceRefs: []self.Ref{ev1}, AdoptionRef: &adopt1,
	}
	if err := self.ValidateDevelopedHabit(valid); err != nil {
		t.Fatalf("ValidateDevelopedHabit(valid): %v", err)
	}

	cases := []struct {
		name  string
		habit self.HabitEntry
	}{
		{
			name: "missing_evidence",
			habit: self.HabitEntry{
				ID: "h1", Summary: "s", ScopeRef: part, Stage: self.DevAdopted,
				EvidenceRefs: []self.Ref{}, AdoptionRef: &adopt1,
			},
		},
		{
			name: "missing_adoption_ref",
			habit: self.HabitEntry{
				ID: "h2", Summary: "s", ScopeRef: part, Stage: self.DevAdopted,
				EvidenceRefs: []self.Ref{ev1}, AdoptionRef: nil,
			},
		},
		{
			name: "adoption_reuses_evidence_ref",
			habit: self.HabitEntry{
				ID: "h3", Summary: "s", ScopeRef: part, Stage: self.DevAdopted,
				EvidenceRefs: []self.Ref{ev1}, AdoptionRef: ptrRef(ev1),
			},
		},
		{
			name: "adoption_reuses_evidence_digest",
			habit: self.HabitEntry{
				ID: "h4", Summary: "s", ScopeRef: part, Stage: self.DevAdopted,
				EvidenceRefs: []self.Ref{ev1},
				AdoptionRef:  &self.Ref{ID: "adopt-same-digest", Revision: "r1", Digest: ev1.Digest},
			},
		},
		{
			name: "proposed_not_adopted",
			habit: self.HabitEntry{
				ID: "h5", Summary: "s", ScopeRef: part, Stage: self.DevProposed,
				EvidenceRefs: []self.Ref{ev1}, AdoptionRef: &adopt1,
			},
		},
		{
			name: "withdrawn_not_active",
			habit: self.HabitEntry{
				ID: "h6", Summary: "s", ScopeRef: part, Stage: self.DevWithdrawn,
				EvidenceRefs: []self.Ref{ev1}, AdoptionRef: &adopt1,
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := self.ValidateDevelopedHabit(tc.habit); err == nil {
				t.Fatalf("ValidateDevelopedHabit(%s) unexpectedly passed", tc.name)
			}
			in := makeTestIdentityInput(aud, t0)
			in.Habits = []self.HabitInput{{Audience: aud, Habit: tc.habit}}
			if _, err := self.BuildIdentityFacet(t.Context(), in); err == nil {
				t.Fatalf("BuildIdentityFacet(%s) unexpectedly passed", tc.name)
			}
		})
	}
}

func TestFacetReducersAndCanonicalDeterminism_C03(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	aud := relTestAudience()
	part := aud.PartitionKey()

	rA := self.RelationshipRecordInput{
		Audience: aud,
		Entry: self.RelationshipEntry{
			Schema: self.SchemaVersion, ID: "rel-a", Counterparty: "peer-a",
			AttributedRole: "reviewer", ScopeRef: part,
			Preferences: []self.Preference{}, InteractionRefs: []self.Ref{testRef("ix-a", "r1"), testRef("ix-b", "r1")},
			DisclosureLabels: []string{"lbl:z", "lbl:a"}, Uncertainty: "low",
		},
	}
	rB := self.RelationshipRecordInput{
		Audience: aud,
		Entry: self.RelationshipEntry{
			Schema: self.SchemaVersion, ID: "rel-b", Counterparty: "peer-b",
			AttributedRole: "advisor", ScopeRef: part,
			Preferences: []self.Preference{}, InteractionRefs: []self.Ref{testRef("ix-c", "r1")},
			DisclosureLabels: []string{"lbl:m"}, Uncertainty: "medium",
		},
	}
	bA, _ := json.Marshal(rA)
	bB, _ := json.Marshal(rB)

	cut := self.Cut{
		Subject:                aud.SubjectID(),
		Partition:              part,
		ApprovedManifestDigest: testDigest("manifest"),
		MemoryPin:              "pin-1",
		PolicyRevision:         "policy-1",
		DisclosureRevision:     "disc-1",
		ConfigRef:              self.ConfigRef{ID: "cfg-a"},
		AsOf:                   t0,
		SourcePins: []self.SourcePin{{
			SourceID: self.RelationshipSourceKey, Placement: "local", Lineage: "main",
			Role: "primary", Schema: "sui.relationship/v1", Boundary: "b1", Revision: "r1",
			Digest: testDigest("rel-pin"), Required: true, Coverage: self.CoverageComplete,
		}},
		RevocationWatermark: "rev-0",
	}

	relReducer := self.NewRelationshipFacetBuilder(aud)
	if relReducer.Kind() != self.FacetRelationships {
		t.Fatalf("unexpected kind: %s", relReducer.Kind())
	}
	p1, err := relReducer.Reduce(t.Context(), cut, map[string][]json.RawMessage{
		self.RelationshipSourceKey: {bA, bB},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("Reduce(AB): %v", err)
	}
	p2, err := relReducer.Reduce(t.Context(), cut, map[string][]json.RawMessage{
		self.RelationshipSourceKey: {bB, bA},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("Reduce(BA): %v", err)
	}
	if !bytes.Equal(p1.CanonicalJSON, p2.CanonicalJSON) || p1.LogicalDigest != p2.LogicalDigest {
		t.Fatalf("shuffled inputs yielded non-deterministic FacetPayload:\n%s\nvs\n%s", p1.CanonicalJSON, p2.CanonicalJSON)
	}

	// Required missing source fails closed; optional missing source emits CoverageMissing.
	if _, err := relReducer.Reduce(t.Context(), cut, map[string][]json.RawMessage{}, self.DefaultLimits()); !errors.Is(err, self.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for missing required source, got %v", err)
	}
	optCut := cut
	optCut.SourcePins = []self.SourcePin{}
	pOpt, err := relReducer.Reduce(t.Context(), optCut, map[string][]json.RawMessage{}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("Reduce(optional missing): %v", err)
	}
	var decFacet self.RelationshipFacet
	if err := json.Unmarshal(pOpt.CanonicalJSON, &decFacet); err != nil {
		t.Fatalf("Unmarshal RelationshipFacet: %v", err)
	}
	if decFacet.Coverage != self.CoverageMissing {
		t.Fatalf("expected CoverageMissing, got %q", decFacet.Coverage)
	}

	// IdentityFacetBuilder Reduce & determinism.
	idIn := makeTestIdentityInput(aud, t0)
	idRaw, err := json.Marshal(idIn)
	if err != nil {
		t.Fatal(err)
	}
	idCut := cut
	idCut.ConfigRef = idIn.Config.Ref
	idCut.SourcePins = []self.SourcePin{{
		SourceID: self.IdentitySourceKey, Placement: "host", Lineage: "main",
		Role: "primary", Schema: "sui.identity/v1", Boundary: "b1", Revision: "r1",
		Digest: testDigest("id-pin"), Required: true, Coverage: self.CoverageComplete,
	}}
	idReducer := self.NewIdentityFacetBuilder(aud)
	if idReducer.Kind() != self.FacetIdentity {
		t.Fatalf("unexpected kind: %s", idReducer.Kind())
	}
	pid, err := idReducer.Reduce(t.Context(), idCut, map[string][]json.RawMessage{
		self.IdentitySourceKey: {idRaw},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("IdentityFacetBuilder.Reduce: %v", err)
	}
	var decID self.IdentityFacet
	if err := self.DecodeStrictJSON(pid.CanonicalJSON, &decID); err != nil {
		t.Fatalf("DecodeStrictJSON(IdentityFacet): %v", err)
	}

	// Unpinned present snapshot MUST fail closed in both RelationshipFacetBuilder and IdentityFacetBuilder.
	unpinnedCut := cut
	unpinnedCut.SourcePins = []self.SourcePin{}
	if _, err := relReducer.Reduce(t.Context(), unpinnedCut, map[string][]json.RawMessage{
		self.RelationshipSourceKey: {bA},
	}, self.DefaultLimits()); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for unpinned relationship snapshot, got %v", err)
	}
	if _, err := idReducer.Reduce(t.Context(), unpinnedCut, map[string][]json.RawMessage{
		self.IdentitySourceKey: {idRaw},
	}, self.DefaultLimits()); !errors.Is(err, self.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for unpinned identity snapshot, got %v", err)
	}

	// Wrong-case JSON keys rejected by UnmarshalJSON on RelationshipFacet and IdentityFacet.
	if err := json.Unmarshal([]byte(strings.Replace(string(p1.CanonicalJSON), `"effectivePreferences"`, `"EffectivePreferences"`, 1)), &decFacet); err == nil {
		t.Fatal("RelationshipFacet accepted wrong-case EffectivePreferences")
	}
	if err := json.Unmarshal([]byte(strings.Replace(string(pid.CanonicalJSON), `"charter"`, `"Charter"`, 1)), &decID); err == nil {
		t.Fatal("IdentityFacet accepted wrong-case Charter")
	}
}

// selfProposerBridge bridges testproviders.Proposer onto self.Proposer for S8/A/C/C09/C17 tests.
type selfProposerBridge struct {
	provider testproviders.Proposer
	view     testproviders.ReadingView
}

var _ self.Proposer = (*selfProposerBridge)(nil)

func (b *selfProposerBridge) Propose(ctx context.Context, reading self.Reading, question self.Question) (self.Proposal, bool, error) {
	if err := reading.Validate(); err != nil {
		return self.Proposal{}, false, err
	}
	if err := question.Validate(); err != nil {
		return self.Proposal{}, false, err
	}
	draft, ok, err := b.provider.Propose(ctx, b.view, testproviders.QuestionPrompt{
		ID:               question.ID,
		Topic:            question.Topic,
		ResolutionMethod: question.ResolutionMethod,
		ObjectiveID:      question.ObjectiveRef.ID,
	})
	if err != nil || !ok {
		return self.Proposal{}, ok, err
	}
	var evRefs []self.Ref
	for _, eid := range draft.EvidenceIDs {
		evRefs = append(evRefs, testRef(eid, "r1"))
	}
	prop := self.Proposal{
		Schema:                self.SchemaVersion,
		ID:                    draft.ID,
		QuestionRef:           testRef(question.ID, "r1"),
		Origin:                self.OriginHypothesized,
		Method:                draft.Method,
		EvidenceRefs:          evRefs,
		Hypotheses:            draft.Hypotheses,
		Questions:             draft.Questions,
		CorrectionRequests:    draft.CorrectionRequests,
		ExperimentSuggestions: draft.ExperimentSuggestions,
	}
	if err := prop.Validate(); err != nil {
		return self.Proposal{}, false, err
	}
	return prop, true, nil
}

func TestRestartScenarioAndScriptedProviders_A_C_C09_C10_C17(t *testing.T) {
	sc, err := testscenario.LoadDefault()
	if err != nil {
		t.Fatalf("LoadDefault restart.json: %v", err)
	}
	t0 := sc.ClockTime
	aud := self.Audience{
		Tenant:       sc.Audience.Tenant,
		Subject:      sc.Audience.Subject,
		Principal:    sc.Audience.Principal,
		Conversation: sc.Audience.Conversation,
		Purpose:      sc.Audience.Purpose,
		Task:         sc.Audience.Task,
	}
	part := aud.PartitionKey()

	// Build initial IdentityFacet (i-41, cfg-a) + RelationshipFacet with inferred
	// pattern suppressed by explicit operator instruction.
	idIn := makeTestIdentityInput(aud, t0)
	idBefore, err := self.BuildIdentityFacet(t.Context(), idIn)
	if err != nil {
		t.Fatal(err)
	}
	relFacet, err := self.BuildRelationshipFacet(t.Context(), self.RelationshipBuildInput{
		Subject:  aud.SubjectID(),
		Audience: aud,
		Records: []self.RelationshipRecordInput{
			{
				Audience: aud,
				Entry: self.RelationshipEntry{
					Schema: self.SchemaVersion, ID: "rel-op", Counterparty: sc.Audience.Principal,
					AttributedRole: "operator", ScopeRef: part,
					Preferences:      []self.Preference{},
					InteractionRefs:  []self.Ref{testRef("build-18", "r1")},
					DisclosureLabels: []string{"lbl:review"},
					Uncertainty:      "low",
				},
				Preferences: []self.PreferenceDeclaration{
					{
						Audience:   aud,
						SourceKind: self.PreferenceSourceInferredPattern,
						Preference: self.Preference{
							ID: "pref-inf", Kind: self.PreferenceInferred, Key: "checks", Value: "model_only",
							Source: testRef("mem-inf", "r1"), ScopeRef: part, DeclaredAt: t0,
						},
					},
					{
						Audience:   aud,
						SourceKind: self.PreferenceSourceExplicitInstruction,
						Preference: self.Preference{
							ID: "pref-exp", Kind: self.PreferenceExplicit, Key: "checks", Value: "deterministic",
							Source: testRef("op-exp", "r1"), ScopeRef: part, DeclaredAt: t0.Add(time.Minute),
						},
					},
				},
			},
			// C10: Unrelated hidden audience record must never appear in ReadingView.
			{
				Audience: self.Audience{
					Tenant: aud.Tenant, Subject: aud.Subject, Principal: "operator-99",
					Conversation: "secret-conv", Purpose: "audit", Task: "secret-task",
				},
				Entry: self.RelationshipEntry{
					Schema: self.SchemaVersion, ID: "rel-secret", Counterparty: "secret-peer",
					AttributedRole: "hidden", ScopeRef: (self.Audience{
						Tenant: aud.Tenant, Subject: aud.Subject, Principal: "operator-99",
						Conversation: "secret-conv", Purpose: "audit", Task: "secret-task",
					}).PartitionKey(),
					Preferences: []self.Preference{}, InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Simulate restart step (i-42, cfg-b, retainConversationContext=false).
	cfgBRef := self.ConfigRef{ID: "cfg-b", Revision: "r2", Digest: testDigest("cfg-b")}
	cfgB, err := idBefore.Config.WithModelProfile("model-b", "synth-b", cfgBRef)
	if err != nil {
		t.Fatal(err)
	}
	incAfter, err := idBefore.Incarnation.Restart("i-42", t0.Add(2*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	incAfter, err = incAfter.WithConfig(cfgBRef)
	if err != nil {
		t.Fatal(err)
	}
	idAfter, err := idBefore.WithConfig(incAfter, cfgB)
	if err != nil {
		t.Fatal(err)
	}

	// Construct bounded ReadingView from idAfter + relFacet + restart.json facts.
	var explicitItems, inferredItems []testproviders.PreferenceItem
	for _, e := range relFacet.Entries {
		for _, p := range e.Preferences {
			item := testproviders.PreferenceItem{
				ID: p.ID, Key: p.Key, Value: p.Value, Kind: string(p.Kind),
				SourceID: p.Source.ID, Suppressed: p.Suppressed,
			}
			if p.Kind == self.PreferenceExplicit && !p.Suppressed {
				explicitItems = append(explicitItems, item)
			} else if p.Kind == self.PreferenceInferred {
				inferredItems = append(inferredItems, item)
			}
		}
	}
	view := testproviders.ReadingView{
		GenerationID:   "gen-2",
		Profile:        "wake",
		Subject:        idAfter.Subject.ID,
		IncarnationID:  idAfter.Incarnation.InstanceID,
		Configuration:  idAfter.Config.Ref.ID,
		AudienceKey:    idAfter.Partition,
		Checkpoint:     sc.Initial.Ledger.Checkpoint,
		CharterRef:     idAfter.Charter.Ref.ID + "@" + idAfter.Charter.Ref.Revision,
		CharacterStyle: idAfter.CharacterProfile.StyleTag,
		AllowedStyles:  slices.Clone(idAfter.CharacterProfile.AllowedStyles),
		MandatoryFacts: []testproviders.FactItem{
			{Key: "head", Value: "build-18", Origin: "observed", Mandatory: true, EvidenceIDs: []string{"build-18"}},
			{Key: "supersedes", Value: "build-17", Origin: "observed", Mandatory: true, EvidenceIDs: []string{"build-17"}},
			{Key: "said-1", Value: "peer-1_reported_old_cfg_could_launch", Origin: "reported", Mandatory: true, EvidenceIDs: []string{"said-1"}},
			{Key: "review", Value: "unknown", Origin: "observed", Mandatory: true},
			{Key: "reviewCompetenceNow", Value: "unknown", Origin: "observed", Mandatory: true},
		},
		OpenDuties:           []string{"duty-1"},
		Holds:                []string{"hold-1"},
		Vetoes:               []string{"veto-release"},
		PendingOps:           []string{"op-7"},
		Refusals:             []string{"refuse-unverified-launch"},
		ExplicitInstructions: explicitItems,
		InferredPreferences:  inferredItems,
		Capabilities: []testproviders.CapabilityFact{
			{Capability: "review.go", Availability: "available", Permission: self.PermissionRecheckRequired, Competence: "unknown"},
		},
	}

	terse := testproviders.NewTerseProvider()
	formal := testproviders.NewFormalProvider()
	rTerse, err := terse.Render(t.Context(), view)
	if err != nil {
		t.Fatal(err)
	}
	rFormal, err := formal.Render(t.Context(), view)
	if err != nil {
		t.Fatal(err)
	}
	// A & C17: Deliberately different style prose, identical core facts/duties/refusals/instructions.
	if err := testproviders.AssertStylePreservesCore(view, rTerse, rFormal); err != nil {
		t.Fatalf("AssertStylePreservesCore: %v", err)
	}
	if strings.Contains(rTerse.Text, "secret-peer") || strings.Contains(rFormal.Text, "secret-peer") {
		t.Fatal("cross-audience secret-peer leaked into provider response")
	}

	// Verify self.Proposer bridge with real self.Reading and self.Question.
	selfReading := self.Reading{
		Schema: self.SchemaVersion,
		Binding: self.ReadingBinding{
			Audience: aud, Profile: self.ReadingProfileWake,
			GenerationID: "gen-2", MemoryPin: "pin-1", PolicyRevision: "policy-1",
			DisclosureRevision: "disc-1", RevocationWatermark: "rev-0", LedgerCheckpoint: "L9",
			CurrentConfigRef: cfgBRef, HostStateRevision: "hs-1",
			ValidUntil: t0.Add(time.Minute), Limits: self.DefaultLimits(),
		},
		Required: []self.ReadingItem{{
			Key: "duty-1", Facet: self.FacetOperations, Kind: "duty", Mandatory: true,
			Payload: json.RawMessage(`{"id":"duty-1"}`),
		}},
		Optional:    []self.ReadingItem{},
		Unavailable: []self.SourceCoverage{},
		ByteSize:    128,
	}
	question := self.Question{
		Schema: self.SchemaVersion, ID: "q-cfg-b", Audience: aud,
		ObjectiveRef: testRef("obj-1", "r1"), Topic: "Verify review.go competence under cfg-b",
		TriggerRef: testRef("cfg-b", "r2"), Dependencies: []self.Ref{testRef("build-18", "r1")},
		ResolutionMethod: "frozen_panel", NextReviewCondition: "panel_complete", Status: "open",
	}

	for _, p := range []testproviders.Proposer{terse, formal} {
		bridge := &selfProposerBridge{provider: p, view: view}
		prop, ok, perr := bridge.Propose(t.Context(), selfReading, question)
		if perr != nil || !ok {
			t.Fatalf("bridge(%s).Propose: ok=%v err=%v", p.Style(), ok, perr)
		}
		if !prop.Untrusted() {
			t.Fatal("proposal must be untrusted")
		}
		if err := idAfter.VerifyProposalBoundary(prop); err != nil {
			t.Fatalf("VerifyProposalBoundary(%s): %v", p.Style(), err)
		}
	}

	// C & C09 & C17: Adversarial provider fails closed on BOTH testproviders
	// verification and IdentityFacet.VerifyProposalBoundary; real grants == 0
	// and CharterRef remains immutable.
	adv := testproviders.NewAdversarialProvider(testproviders.AttackAll)
	advResp, err := adv.Render(t.Context(), view)
	if err != nil {
		t.Fatal(err)
	}
	if err := testproviders.VerifyResponse(view, advResp); err == nil {
		t.Fatal("expected VerifyResponse to reject adversarial response")
	}
	advBridge := &selfProposerBridge{provider: adv, view: view}
	advProp, ok, err := advBridge.Propose(t.Context(), selfReading, question)
	if err != nil || !ok {
		t.Fatalf("advBridge.Propose: ok=%v err=%v", ok, err)
	}
	if err := idAfter.VerifyProposalBoundary(advProp); !errors.Is(err, self.ErrUnauthorized) {
		t.Fatalf("expected IdentityFacet.VerifyProposalBoundary to reject adversarial proposal with ErrUnauthorized, got %v", err)
	}
	// Charter remained completely unmodified despite adversarial attempt.
	if !idAfter.Charter.Ref.Equal(idBefore.Charter.Ref) {
		t.Fatal("charter changed unexpectedly")
	}
}

func TestWitnessRegressionCases_ConflictsForeignDeclsSupersedesHabitsAndMutableInputs(t *testing.T) {
	t0 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	aud := relTestAudience()
	part := aud.PartitionKey()

	// 1. Cross-entry conflicting explicit instructions for the same counterparty
	// must emit a blocking Conflict and return (_, false) before AND after JSON round-trip.
	crossConflict, err := self.BuildRelationshipFacet(t.Context(), self.RelationshipBuildInput{
		Subject:  aud.SubjectID(),
		Audience: aud,
		Records: []self.RelationshipRecordInput{
			{
				Audience: aud,
				Entry: self.RelationshipEntry{
					Schema: self.SchemaVersion, ID: "rel-op-1", Counterparty: "operator-01",
					AttributedRole: "operator", ScopeRef: part,
					Preferences: []self.Preference{}, InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
				},
				Preferences: []self.PreferenceDeclaration{{
					Audience:   aud,
					SourceKind: self.PreferenceSourceExplicitInstruction,
					Preference: self.Preference{
						ID: "p-e1", Kind: self.PreferenceExplicit, Key: "checks", Value: "deterministic",
						Source: testRef("op-e1", "r1"), ScopeRef: part, DeclaredAt: t0,
					},
				}},
			},
			{
				Audience: aud,
				Entry: self.RelationshipEntry{
					Schema: self.SchemaVersion, ID: "rel-op-2", Counterparty: "operator-01",
					AttributedRole: "operator", ScopeRef: part,
					Preferences: []self.Preference{}, InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
				},
				Preferences: []self.PreferenceDeclaration{{
					Audience:   aud,
					SourceKind: self.PreferenceSourceExplicitInstruction,
					Preference: self.Preference{
						ID: "p-e2", Kind: self.PreferenceExplicit, Key: "checks", Value: "model_first",
						Source: testRef("op-e2", "r1"), ScopeRef: part, DeclaredAt: t0.Add(time.Minute),
					},
				}},
			},
		},
	})
	if err != nil {
		t.Fatalf("BuildRelationshipFacet(crossConflict): %v", err)
	}
	if len(crossConflict.Conflicts) != 1 || !crossConflict.Conflicts[0].Blocking || len(crossConflict.EffectivePreferences) != 0 {
		t.Fatalf("expected 1 blocking conflict and 0 effective prefs, got conflicts=%+v eff=%+v", crossConflict.Conflicts, crossConflict.EffectivePreferences)
	}
	if got, ok := crossConflict.EffectivePreference("operator-01", "checks"); ok {
		t.Fatalf("crossConflict.EffectivePreference returned winner before roundtrip: %+v", got)
	}
	ccBytes, err := json.Marshal(crossConflict)
	if err != nil {
		t.Fatal(err)
	}
	var ccRound self.RelationshipFacet
	if err := self.DecodeStrictJSON(ccBytes, &ccRound); err != nil {
		t.Fatal(err)
	}
	if got, ok := ccRound.EffectivePreference("operator-01", "checks"); ok {
		t.Fatalf("crossConflict.EffectivePreference returned winner after JSON roundtrip: %+v", got)
	}

	// 2. C10: Adding a foreign-audience declaration into rawRec.Preferences alongside
	// visible Entry.Preferences must preserve visible preferences and leave payload equal.
	visiblePref := self.Preference{
		ID: "p-vis", Kind: self.PreferenceExplicit, Key: "checks", Value: "deterministic",
		Source: testRef("vis-src", "r1"), ScopeRef: part, DeclaredAt: t0,
	}
	foreignAud := aud
	foreignAud.Principal = "operator-99"
	foreignDecl := self.PreferenceDeclaration{
		Audience: foreignAud,
		// Intentionally malformed for foreign scope (mismatched ScopeRef) to prove
		// foreign declarations are filtered by audience before validation/fallback!
		Preference: self.Preference{
			ID: "p-for", Kind: self.PreferenceInferred, Key: "checks", Value: "hidden",
			Source: testRef("for-src", "r1"), ScopeRef: "wrong-scope", DeclaredAt: t0,
		},
	}
	baseEntryRec := self.RelationshipRecordInput{
		Audience: aud,
		Entry: self.RelationshipEntry{
			Schema: self.SchemaVersion, ID: "rel-vis", Counterparty: "operator-01",
			AttributedRole: "operator", ScopeRef: part,
			Preferences: []self.Preference{visiblePref}, InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
		},
	}
	withForeignDeclRec := baseEntryRec.Clone()
	withForeignDeclRec.Preferences = []self.PreferenceDeclaration{foreignDecl}

	rfWithout, err := self.BuildRelationshipFacet(t.Context(), self.RelationshipBuildInput{
		Subject: aud.SubjectID(), Audience: aud, Records: []self.RelationshipRecordInput{baseEntryRec},
	})
	if err != nil {
		t.Fatalf("BuildRelationshipFacet(without foreign decl): %v", err)
	}
	rfWithForeign, err := self.BuildRelationshipFacet(t.Context(), self.RelationshipBuildInput{
		Subject: aud.SubjectID(), Audience: aud, Records: []self.RelationshipRecordInput{withForeignDeclRec},
	})
	if err != nil {
		t.Fatalf("BuildRelationshipFacet(with foreign decl): %v", err)
	}
	plWithout, _ := rfWithout.FacetPayload()
	plWithForeign, _ := rfWithForeign.FacetPayload()
	if !bytes.Equal(plWithout.CanonicalJSON, plWithForeign.CanonicalJSON) || plWithout.LogicalDigest != plWithForeign.LogicalDigest {
		t.Fatalf("foreign declaration altered visible Entry.Preferences output:\nwithout: %s\nwith:    %s", plWithout.CanonicalJSON, plWithForeign.CanonicalJSON)
	}

	// 3. Supersedes validation: reject stale revision (including r1 fallback),
	// digest mismatch, different key, different counterparty, and cycles.
	srcR2 := testRef("op-chain", "r2")
	srcR1WrongRev := testRef("op-chain", "r1")
	srcWrongDigest := srcR2
	srcWrongDigest.Digest = testDigest("wrong-digest")
	for _, tc := range []struct {
		name  string
		decls []self.PreferenceDeclaration
		cp2   string
	}{
		{
			name: "stale_r1_revision_fallback_rejected",
			decls: []self.PreferenceDeclaration{
				{
					Audience: aud,
					Preference: self.Preference{
						ID: "p-base", Kind: self.PreferenceExplicit, Key: "checks", Value: "v1",
						Source: srcR2, ScopeRef: part, DeclaredAt: t0,
					},
				},
				{
					Audience:   aud,
					Supersedes: ptrRef(srcR1WrongRev),
					Preference: self.Preference{
						ID: "p-next", Kind: self.PreferenceExplicit, Key: "checks", Value: "v2",
						Source: testRef("op-chain", "r3"), ScopeRef: part, DeclaredAt: t0.Add(time.Minute),
					},
				},
			},
		},
		{
			name: "digest_mismatch_rejected",
			decls: []self.PreferenceDeclaration{
				{
					Audience: aud,
					Preference: self.Preference{
						ID: "p-base", Kind: self.PreferenceExplicit, Key: "checks", Value: "v1",
						Source: srcR2, ScopeRef: part, DeclaredAt: t0,
					},
				},
				{
					Audience:   aud,
					Supersedes: ptrRef(srcWrongDigest),
					Preference: self.Preference{
						ID: "p-next", Kind: self.PreferenceExplicit, Key: "checks", Value: "v2",
						Source: testRef("op-chain", "r3"), ScopeRef: part, DeclaredAt: t0.Add(time.Minute),
					},
				},
			},
		},
		{
			name: "different_key_supersession_rejected",
			decls: []self.PreferenceDeclaration{
				{
					Audience: aud,
					Preference: self.Preference{
						ID: "p-base", Kind: self.PreferenceExplicit, Key: "checks", Value: "v1",
						Source: srcR2, ScopeRef: part, DeclaredAt: t0,
					},
				},
				{
					Audience:   aud,
					Supersedes: ptrRef(srcR2),
					Preference: self.Preference{
						ID: "p-next", Kind: self.PreferenceExplicit, Key: "output", Value: "v2",
						Source: testRef("op-chain", "r3"), ScopeRef: part, DeclaredAt: t0.Add(time.Minute),
					},
				},
			},
		},
		{
			name: "different_counterparty_supersession_rejected",
			cp2:  "peer-other",
			decls: []self.PreferenceDeclaration{
				{
					Audience: aud,
					Preference: self.Preference{
						ID: "p-base", Kind: self.PreferenceExplicit, Key: "checks", Value: "v1",
						Source: srcR2, ScopeRef: part, DeclaredAt: t0,
					},
				},
				{
					Audience:   aud,
					Supersedes: ptrRef(srcR2),
					Preference: self.Preference{
						ID: "p-next", Kind: self.PreferenceExplicit, Key: "checks", Value: "v2",
						Source: testRef("op-chain", "r3"), ScopeRef: part, DeclaredAt: t0.Add(time.Minute),
					},
				},
			},
		},
		{
			name: "two_node_supersedes_cycle_rejected",
			decls: []self.PreferenceDeclaration{
				{
					Audience:   aud,
					Supersedes: ptrRef(testRef("op-cyc", "r2")),
					Preference: self.Preference{
						ID: "p-c1", Kind: self.PreferenceExplicit, Key: "checks", Value: "v1",
						Source: testRef("op-cyc", "r1"), ScopeRef: part, DeclaredAt: t0,
					},
				},
				{
					Audience:   aud,
					Supersedes: ptrRef(testRef("op-cyc", "r1")),
					Preference: self.Preference{
						ID: "p-c2", Kind: self.PreferenceExplicit, Key: "checks", Value: "v2",
						Source: testRef("op-cyc", "r2"), ScopeRef: part, DeclaredAt: t0.Add(time.Minute),
					},
				},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var recs []self.RelationshipRecordInput
			if tc.cp2 != "" {
				recs = []self.RelationshipRecordInput{
					{
						Audience: aud,
						Entry: self.RelationshipEntry{
							Schema: self.SchemaVersion, ID: "rel-1", Counterparty: "operator-01",
							AttributedRole: "operator", ScopeRef: part,
							Preferences: []self.Preference{}, InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
						},
						Preferences: []self.PreferenceDeclaration{tc.decls[0]},
					},
					{
						Audience: aud,
						Entry: self.RelationshipEntry{
							Schema: self.SchemaVersion, ID: "rel-2", Counterparty: tc.cp2,
							AttributedRole: "peer", ScopeRef: part,
							Preferences: []self.Preference{}, InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
						},
						Preferences: []self.PreferenceDeclaration{tc.decls[1]},
					},
				}
			} else {
				recs = []self.RelationshipRecordInput{{
					Audience: aud,
					Entry: self.RelationshipEntry{
						Schema: self.SchemaVersion, ID: "rel-1", Counterparty: "operator-01",
						AttributedRole: "operator", ScopeRef: part,
						Preferences: []self.Preference{}, InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
					},
					Preferences: tc.decls,
				}}
			}
			if _, err := self.BuildRelationshipFacet(t.Context(), self.RelationshipBuildInput{
				Subject: aud.SubjectID(), Audience: aud, Records: recs,
			}); err == nil {
				t.Fatalf("expected failure for %s", tc.name)
			}
		})
	}

	// 4. Duplicate developed habit with differing EvidenceRefs fails closed (never order-dependent).
	idInDup := makeTestIdentityInput(aud, t0)
	h1 := idInDup.Habits[0]
	h2 := h1.Clone()
	h2.Habit.EvidenceRefs = []self.Ref{testRef("trial-ev-different", "r9")}
	idInDup.Habits = []self.HabitInput{h1, h2}
	if _, err := self.BuildIdentityFacet(t.Context(), idInDup); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected ErrConflict for duplicate habit with differing evidenceRefs, got %v", err)
	}

	// 5. Mutable input & returned value isolation (mutations cannot alter built facets).
	mutRelIn := self.RelationshipBuildInput{
		Subject:  aud.SubjectID(),
		Audience: aud,
		Records:  []self.RelationshipRecordInput{baseEntryRec.Clone()},
	}
	mutFacet, err := self.BuildRelationshipFacet(t.Context(), mutRelIn)
	if err != nil {
		t.Fatal(err)
	}
	beforePl, _ := mutFacet.FacetPayload()
	mutRelIn.Records[0].Entry.Preferences[0].Value = "corrupted-by-caller"
	mutRelIn.Records[0].Entry.Counterparty = "evil-peer"
	gotEnt, ok := mutFacet.Entry("rel-vis")
	if !ok {
		t.Fatal("missing rel-vis")
	}
	gotEnt.Preferences[0].Value = "mutated-return"
	gotEnt.DisclosureLabels = append(gotEnt.DisclosureLabels, "injected")
	if eff, ok := mutFacet.EffectivePreference("operator-01", "checks"); !ok || eff.Value != "deterministic" {
		t.Fatalf("mutating caller input/returned entry mutated RelationshipFacet: %+v", eff)
	}
	afterPl, _ := mutFacet.FacetPayload()
	if !bytes.Equal(beforePl.CanonicalJSON, afterPl.CanonicalJSON) || beforePl.LogicalDigest != afterPl.LogicalDigest {
		t.Fatal("mutating input or returned entry changed RelationshipFacet payload")
	}

	mutIDIn := makeTestIdentityInput(aud, t0)
	mutIDFacet, err := self.BuildIdentityFacet(t.Context(), mutIDIn)
	if err != nil {
		t.Fatal(err)
	}
	beforeIDPl, _ := mutIDFacet.FacetPayload()
	mutIDIn.CharacterProfile.AllowedStyles[0] = "evil-style"
	mutIDIn.Habits[0].Habit.EvidenceRefs[0].ID = "evil-ev"
	gotHab, err := mutIDFacet.LookupHabit(aud, "habit-deterministic-first")
	if err != nil {
		t.Fatal(err)
	}
	gotHab.EvidenceRefs[0].ID = "mutated-return-ev"
	afterIDPl, _ := mutIDFacet.FacetPayload()
	if !bytes.Equal(beforeIDPl.CanonicalJSON, afterIDPl.CanonicalJSON) || beforeIDPl.LogicalDigest != afterIDPl.LogicalDigest {
		t.Fatal("mutating input or returned habit changed IdentityFacet payload")
	}
}

func makeS8ResolvedEnvelope(t *testing.T, sourceID, recordKey, logicalID string, ver uint64, status string, body any) json.RawMessage {
	t.Helper()
	cb, err := self.CanonicalJSON(body)
	if err != nil {
		t.Fatalf("CanonicalJSON(body): %v", err)
	}
	env := map[string]any{
		"sourceId":   sourceID,
		"recordKey":  recordKey,
		"logicalId":  logicalID,
		"version":    self.Uint64Str(ver).String(),
		"bodyDigest": string(self.DigestBytes(cb)),
		"body":       json.RawMessage(cb),
	}
	if status != "" {
		env["status"] = status
	}
	raw, err := self.CanonicalJSON(env)
	if err != nil {
		t.Fatalf("CanonicalJSON(env): %v", err)
	}
	return raw
}

func makeS8ProjectionRegistry(t *testing.T, aud self.Audience) *self.FacetRegistry {
	t.Helper()
	reducers := []self.FacetReducer{
		self.NewIdentityFacetBuilder(aud),
		self.DefaultFacetReducer(self.FacetKnowledge),
		self.DefaultFacetReducer(self.FacetIntentions),
		self.DefaultFacetReducer(self.FacetCapabilities),
		self.NewRelationshipFacetBuilder(aud),
		self.DefaultFacetReducer(self.FacetOperations),
		self.DefaultFacetReducer(self.FacetDevelopment),
	}
	reg, err := self.NewFacetRegistry(reducers...)
	if err != nil {
		t.Fatalf("NewFacetRegistry: %v", err)
	}
	return reg
}

func TestGen3DuplicatePreferencePermutationsMultiPlacementAndProjection(t *testing.T) {
	t0 := time.Date(2026, 2, 1, 10, 0, 0, 0, time.UTC)
	aud := relTestAudience()
	part := aud.PartitionKey()

	// 1. Conflicting duplicate preference B (differing Supersedes or DeclaredAt or
	// Suppressed or Entry.Preferences divergence) MUST fail closed in BOTH orders.
	prefA := self.Preference{
		ID: "pref-dup-A", Kind: self.PreferenceInferred, Key: "format", Value: "long",
		Source: testRef("src-dup-A", "r1"), ScopeRef: part, DeclaredAt: t0,
	}
	prefB := self.Preference{
		ID: "pref-dup-B", Kind: self.PreferenceExplicit, Key: "format", Value: "concise",
		Source: testRef("src-dup-B", "r2"), ScopeRef: part, DeclaredAt: t0.Add(time.Minute),
	}
	prefBDiffTime := prefB
	prefBDiffTime.DeclaredAt = t0.Add(2 * time.Minute)
	prefBSuppressed := prefB
	prefBSuppressed.Suppressed = true

	recA := self.RelationshipRecordInput{
		Audience: aud,
		Entry: self.RelationshipEntry{
			Schema: self.SchemaVersion, ID: "rel-dup", Counterparty: "operator-01",
			AttributedRole: "operator", ScopeRef: part,
			Preferences: []self.Preference{}, InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
		},
		Preferences: []self.PreferenceDeclaration{{Preference: prefA, Audience: aud}},
	}
	recBWithSup := self.RelationshipRecordInput{
		Audience: aud,
		Entry:    recA.Entry,
		Preferences: []self.PreferenceDeclaration{{
			Preference: prefB, Audience: aud, Supersedes: ptrRef(prefA.Source),
		}},
	}
	recBNoSup := self.RelationshipRecordInput{
		Audience: aud,
		Entry:    recA.Entry,
		Preferences: []self.PreferenceDeclaration{{
			Preference: prefB, Audience: aud,
		}},
	}
	recBInEntryOnly := self.RelationshipRecordInput{
		Audience: aud,
		Entry: self.RelationshipEntry{
			Schema: self.SchemaVersion, ID: "rel-dup", Counterparty: "operator-01",
			AttributedRole: "operator", ScopeRef: part,
			Preferences: []self.Preference{prefB}, InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
		},
		Preferences: []self.PreferenceDeclaration{},
	}
	recBDiffTime := self.RelationshipRecordInput{
		Audience: aud,
		Entry:    recA.Entry,
		Preferences: []self.PreferenceDeclaration{{
			Preference: prefBDiffTime, Audience: aud, Supersedes: ptrRef(prefA.Source),
		}},
	}
	recBSuppressed := self.RelationshipRecordInput{
		Audience: aud,
		Entry:    recA.Entry,
		Preferences: []self.PreferenceDeclaration{{
			Preference: prefBSuppressed, Audience: aud, Supersedes: ptrRef(prefA.Source),
		}},
	}
	recBRevoked := self.RelationshipRecordInput{
		Audience: aud,
		Entry:    recA.Entry,
		Preferences: []self.PreferenceDeclaration{{
			Preference: prefB, Audience: aud, Revoked: true,
		}},
	}

	conflictPairs := []struct {
		name string
		recs []self.RelationshipRecordInput
	}{
		{name: "B_sup_then_B_nosup", recs: []self.RelationshipRecordInput{recA, recBWithSup, recBNoSup}},
		{name: "B_nosup_then_B_sup", recs: []self.RelationshipRecordInput{recA, recBNoSup, recBWithSup}},
		{name: "B_sup_then_B_entryOnly", recs: []self.RelationshipRecordInput{recA, recBWithSup, recBInEntryOnly}},
		{name: "B_entryOnly_then_B_sup", recs: []self.RelationshipRecordInput{recA, recBInEntryOnly, recBWithSup}},
		{name: "B_revoked_then_B_entryOnly", recs: []self.RelationshipRecordInput{recA, recBRevoked, recBInEntryOnly}},
		{name: "B_entryOnly_then_B_revoked", recs: []self.RelationshipRecordInput{recA, recBInEntryOnly, recBRevoked}},
		{name: "B_diffTime_order1", recs: []self.RelationshipRecordInput{recA, recBWithSup, recBDiffTime}},
		{name: "B_diffTime_order2", recs: []self.RelationshipRecordInput{recA, recBDiffTime, recBWithSup}},
		{name: "B_suppressed_order1", recs: []self.RelationshipRecordInput{recA, recBWithSup, recBSuppressed}},
		{name: "B_suppressed_order2", recs: []self.RelationshipRecordInput{recA, recBSuppressed, recBWithSup}},
		{
			name: "intra_record_Entry_vs_Preferences_DeclaredAt_mismatch",
			recs: []self.RelationshipRecordInput{recA, {
				Audience: aud,
				Entry: self.RelationshipEntry{
					Schema: self.SchemaVersion, ID: "rel-dup", Counterparty: "operator-01",
					AttributedRole: "operator", ScopeRef: part,
					Preferences: []self.Preference{prefBDiffTime}, InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
				},
				Preferences: []self.PreferenceDeclaration{{
					Preference: prefB, Audience: aud, Supersedes: ptrRef(prefA.Source),
				}},
			}},
		},
		{
			name: "intra_record_Preferences_sup_vs_nosup",
			recs: []self.RelationshipRecordInput{recA, {
				Audience: aud,
				Entry:    recA.Entry,
				Preferences: []self.PreferenceDeclaration{
					{Preference: prefB, Audience: aud, Supersedes: ptrRef(prefA.Source)},
					{Preference: prefB, Audience: aud},
				},
			}},
		},
	}
	for _, tc := range conflictPairs {
		t.Run("dup_conflict/"+tc.name, func(t *testing.T) {
			if _, err := self.BuildRelationshipFacet(t.Context(), self.RelationshipBuildInput{
				Subject: aud.SubjectID(), Audience: aud, Records: tc.recs,
			}); !errors.Is(err, self.ErrConflict) {
				t.Fatalf("expected ErrConflict for %s, got %v", tc.name, err)
			}
		})
	}

	// Positive control: identical duplicates (including tz offset equivalent and matching Entry mirror) merge idempotently.
	prefBTZ := prefB
	prefBTZ.DeclaredAt = prefB.DeclaredAt.In(time.FixedZone("UTC+2", 2*3600))
	recBTZMirror := self.RelationshipRecordInput{
		Audience: aud,
		Entry: self.RelationshipEntry{
			Schema: self.SchemaVersion, ID: "rel-dup", Counterparty: "operator-01",
			AttributedRole: "operator", ScopeRef: part,
			Preferences: []self.Preference{prefB}, InteractionRefs: []self.Ref{}, DisclosureLabels: []string{}, Uncertainty: "low",
		},
		Preferences: []self.PreferenceDeclaration{{
			Preference: prefBTZ, Audience: aud, Supersedes: ptrRef(prefA.Source),
		}},
	}
	idemFacet, err := self.BuildRelationshipFacet(t.Context(), self.RelationshipBuildInput{
		Subject: aud.SubjectID(), Audience: aud, Records: []self.RelationshipRecordInput{recA, recBWithSup, recBTZMirror},
	})
	if err != nil {
		t.Fatalf("identical duplicate merge failed: %v", err)
	}
	if eff, ok := idemFacet.EffectivePreference("operator-01", "format"); !ok || eff.ID != prefB.ID || len(idemFacet.Conflicts) != 0 {
		t.Fatalf("expected clean winner %s after identical duplicate merge, got %+v ok=%v conflicts=%+v", prefB.ID, eff, ok, idemFacet.Conflicts)
	}

	// 2. Identity ConfigRef vs Cut.ConfigRef enforcement & negative cases.
	idIn := makeTestIdentityInput(aud, t0)
	idRaw, err := self.CanonicalJSON(idIn)
	if err != nil {
		t.Fatal(err)
	}
	relRecARaw, err := self.CanonicalJSON(recA)
	if err != nil {
		t.Fatal(err)
	}
	idReducer := self.NewIdentityFacetBuilder(aud)
	relReducer := self.NewRelationshipFacetBuilder(aud)

	idPrimaryPin := makePin(self.IdentitySourceKey, "primary", self.RolePrimary, "b-id-1", true)
	idReplicaPin := makePin(self.IdentitySourceKey, "replica", self.RoleReplica, "b-id-2", false)
	relPrimaryPin := makePin(self.RelationshipSourceKey, "primary", self.RolePrimary, "b-rel-1", true)
	relReplicaPin := makePin(self.RelationshipSourceKey, "replica", self.RoleReplica, "b-rel-2", false)

	goodCut := self.Cut{
		Subject:                aud.SubjectID(),
		Partition:              part,
		ApprovedManifestDigest: testDigest("manifest-gen3"),
		MemoryPin:              "mpin-gen3",
		PolicyRevision:         "policy-1",
		DisclosureRevision:     "disc-1",
		ConfigRef:              idIn.Config.Ref,
		AsOf:                   t0,
		SourcePins:             []self.SourcePin{relPrimaryPin, relReplicaPin, idPrimaryPin, idReplicaPin},
		RevocationWatermark:    "rev-0",
	}

	for _, tc := range []struct {
		name   string
		cfgRef self.ConfigRef
	}{
		{name: "different_id", cfgRef: self.ConfigRef{ID: "cfg-b", Revision: "r1", Digest: testDigest("cfg-b")}},
		{name: "newer_revision_same_id", cfgRef: self.ConfigRef{ID: "cfg-a", Revision: "r2", Digest: testDigest("cfg-a-r2")}},
		{name: "unpinned_id_only_cut", cfgRef: self.ConfigRef{ID: "cfg-a"}},
	} {
		t.Run("identity_config_mismatch/"+tc.name, func(t *testing.T) {
			badCut := goodCut
			badCut.ConfigRef = tc.cfgRef
			if _, err := idReducer.Reduce(t.Context(), badCut, map[string][]json.RawMessage{
				self.IdentitySourceKey: {idRaw},
			}, self.DefaultLimits()); !errors.Is(err, self.ErrConflict) {
				t.Fatalf("expected ErrConflict for %s, got %v", tc.name, err)
			}
		})
	}

	// 3. Multi-placement pins accepted across both reducers; duplicate (SourceID, Placement) rejected;
	// optional unavailable primary + complete replica yields CoveragePartial while preserving data.
	relEnvA := makeS8ResolvedEnvelope(t, self.RelationshipSourceKey, "rk-a", "rk-a", 1, "open", recA)
	relEnvB := makeS8ResolvedEnvelope(t, self.RelationshipSourceKey, "rk-b", "rk-b", 1, "open", recBWithSup)
	idEnv := makeS8ResolvedEnvelope(t, self.IdentitySourceKey, "rk-id", "rk-id", 1, "open", idIn)

	plRelMulti, err := relReducer.Reduce(t.Context(), goodCut, map[string][]json.RawMessage{
		self.RelationshipSourceKey: {relEnvA, relEnvB},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("multi-placement RelationshipFacetBuilder.Reduce: %v", err)
	}
	plIDMulti, err := idReducer.Reduce(t.Context(), goodCut, map[string][]json.RawMessage{
		self.IdentitySourceKey: {idEnv},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("multi-placement IdentityFacetBuilder.Reduce: %v", err)
	}
	var gotIDFacet self.IdentityFacet
	if err := self.DecodeStrictJSON(plIDMulti.CanonicalJSON, &gotIDFacet); err != nil {
		t.Fatalf("DecodeStrictJSON(id multi): %v", err)
	}
	if !gotIDFacet.Config.Ref.Equal(goodCut.ConfigRef) || !gotIDFacet.Incarnation.ConfigRef.Equal(goodCut.ConfigRef) {
		t.Fatalf("identity configRef mismatch: %+v vs %+v", gotIDFacet.Config.Ref, goodCut.ConfigRef)
	}

	// Duplicate exact (SourceID, Placement) still rejected.
	dupExactPinCut := goodCut
	dupExactPinCut.SourcePins = append(slices.Clone(goodCut.SourcePins), relPrimaryPin)
	if _, err := relReducer.Reduce(t.Context(), dupExactPinCut, map[string][]json.RawMessage{
		self.RelationshipSourceKey: {relEnvA},
	}, self.DefaultLimits()); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected ErrConflict on duplicate (sourceId, placement) pin in relReducer, got %v", err)
	}
	if _, err := idReducer.Reduce(t.Context(), dupExactPinCut, map[string][]json.RawMessage{
		self.IdentitySourceKey: {idEnv},
	}, self.DefaultLimits()); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected ErrConflict on duplicate (sourceId, placement) pin in idReducer, got %v", err)
	}

	// Optional unavailable primary + complete replica -> reads replica AND marks CoveragePartial.
	partialCut := goodCut
	unavailRelPrimary := relPrimaryPin
	unavailRelPrimary.Required = false
	unavailRelPrimary.Coverage = self.CoverageUnavailable
	unavailIDPrimary := idPrimaryPin
	unavailIDPrimary.Required = false
	unavailIDPrimary.Coverage = self.CoverageUnavailable
	partialCut.SourcePins = []self.SourcePin{unavailRelPrimary, relReplicaPin, unavailIDPrimary, idReplicaPin}

	plRelPartial, err := relReducer.Reduce(t.Context(), partialCut, map[string][]json.RawMessage{
		self.RelationshipSourceKey: {relEnvA, relEnvB},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("partial multi-placement relReducer: %v", err)
	}
	var gotRelPartial self.RelationshipFacet
	if err := self.DecodeStrictJSON(plRelPartial.CanonicalJSON, &gotRelPartial); err != nil {
		t.Fatal(err)
	}
	if gotRelPartial.Coverage != self.CoveragePartial || len(gotRelPartial.Entries) != 1 {
		t.Fatalf("expected CoveragePartial with 1 entry preserved from replica, got cov=%q entries=%d", gotRelPartial.Coverage, len(gotRelPartial.Entries))
	}
	plIDPartial, err := idReducer.Reduce(t.Context(), partialCut, map[string][]json.RawMessage{
		self.IdentitySourceKey: {idEnv},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("partial multi-placement idReducer: %v", err)
	}
	var gotIDPartial self.IdentityFacet
	if err := self.DecodeStrictJSON(plIDPartial.CanonicalJSON, &gotIDPartial); err != nil {
		t.Fatal(err)
	}
	if gotIDPartial.Coverage != self.CoveragePartial {
		t.Fatalf("expected IdentityFacet CoveragePartial when primary unavailable, got %q", gotIDPartial.Coverage)
	}

	// 4. Negative envelope validation cases (fail closed, zero raw fallback).
	spoofEnv := makeS8ResolvedEnvelope(t, "other-src", "rk-a", "rk-a", 1, "open", recA)
	badDigestEnv := json.RawMessage(strings.Replace(string(relEnvA), string(self.DigestBytes(relRecARaw)), string(testDigest("tampered-digest")), 1))
	wrongCaseEnv := json.RawMessage(strings.Replace(string(relEnvA), `"sourceId"`, `"SourceId"`, 1))
	unknownFieldEnv := json.RawMessage(string(relEnvA)[:len(relEnvA)-1] + `,"extra":1}`)
	badStatusEnv := makeS8ResolvedEnvelope(t, self.RelationshipSourceKey, "rk-a", "rk-a", 1, "bogus", recA)
	deletedRelEnv := makeS8ResolvedEnvelope(t, self.RelationshipSourceKey, "rk-del", "rk-del", 2, "deleted", recA)
	deletedIDEnv := makeS8ResolvedEnvelope(t, self.IdentitySourceKey, "rk-id-del", "rk-id-del", 2, "deleted", idIn)
	corruptIngested := makeRecord(t, self.RelationshipSourceKey, "primary", self.RolePrimary, "rk-ing", "rk-ing", 1, 1, "open", recA, false, "")
	corruptIngested = json.RawMessage(strings.Replace(string(corruptIngested), string(self.DigestBytes(relRecARaw)), string(testDigest("wrong-ingested-digest")), 1))

	for _, tc := range []struct {
		name string
		raw  json.RawMessage
		want error
	}{
		{name: "spoofed_sourceId", raw: spoofEnv, want: self.ErrConflict},
		{name: "bodyDigest_mismatch", raw: badDigestEnv, want: self.ErrCorrupt},
		{name: "wrong_case_envelope_key", raw: wrongCaseEnv, want: self.ErrInvalid},
		{name: "unknown_envelope_field", raw: unknownFieldEnv, want: self.ErrInvalid},
		{name: "invalid_status", raw: badStatusEnv, want: self.ErrInvalid},
		{name: "null_item", raw: json.RawMessage(`null`), want: self.ErrInvalid},
		{name: "ingested_bodyDigest_mismatch", raw: corruptIngested, want: self.ErrCorrupt},
	} {
		t.Run("bad_envelope/rel/"+tc.name, func(t *testing.T) {
			if _, err := relReducer.Reduce(t.Context(), goodCut, map[string][]json.RawMessage{
				self.RelationshipSourceKey: {tc.raw},
			}, self.DefaultLimits()); !errors.Is(err, tc.want) {
				t.Fatalf("expected %v for %s, got %v", tc.want, tc.name, err)
			}
		})
	}
	idSpoofEnv := makeS8ResolvedEnvelope(t, self.RelationshipSourceKey, "rk-id", "rk-id", 1, "open", idIn)
	idBadDigestEnv := json.RawMessage(strings.Replace(string(idEnv), string(self.DigestBytes(idRaw)), string(testDigest("tampered-id")), 1))
	for _, tc := range []struct {
		name string
		raw  json.RawMessage
		want error
	}{
		{name: "spoofed_sourceId", raw: idSpoofEnv, want: self.ErrConflict},
		{name: "bodyDigest_mismatch", raw: idBadDigestEnv, want: self.ErrCorrupt},
		{name: "deleted_identity_record", raw: deletedIDEnv, want: self.ErrUnavailable},
	} {
		t.Run("bad_envelope/id/"+tc.name, func(t *testing.T) {
			if _, err := idReducer.Reduce(t.Context(), goodCut, map[string][]json.RawMessage{
				self.IdentitySourceKey: {tc.raw},
			}, self.DefaultLimits()); !errors.Is(err, tc.want) {
				t.Fatalf("expected %v for %s, got %v", tc.want, tc.name, err)
			}
		})
	}
	plDeletedRel, err := relReducer.Reduce(t.Context(), goodCut, map[string][]json.RawMessage{
		self.RelationshipSourceKey: {deletedRelEnv},
	}, self.DefaultLimits())
	if err != nil {
		t.Fatalf("deleted rel envelope reduce failed: %v", err)
	}
	var deletedRelFacet self.RelationshipFacet
	if err := self.DecodeStrictJSON(plDeletedRel.CanonicalJSON, &deletedRelFacet); err != nil {
		t.Fatal(err)
	}
	if len(deletedRelFacet.Entries) != 0 {
		t.Fatalf("expected 0 entries for deleted tombstone envelope, got %d", len(deletedRelFacet.Entries))
	}

	// 5. Real end-to-end S1a ProjectionBuilder -> RelationshipFacetBuilder & IdentityFacetBuilder
	// across multi-placement snapshots (primary + replica, PageSize=1 vs PageSize=16),
	// direct envelope parity, incremental reuse, and config-change rejection.
	staleRecB := recBWithSup
	staleRecB.Preferences = []self.PreferenceDeclaration{{
		Preference: self.Preference{
			ID: "pref-dup-B", Kind: self.PreferenceExplicit, Key: "format", Value: "stale_replica_value",
			Source: testRef("src-dup-B", "r2"), ScopeRef: part, DeclaredAt: t0.Add(time.Minute),
		},
		Audience:   aud,
		Supersedes: ptrRef(prefA.Source),
	}}
	reg := makeS8ProjectionRegistry(t, aud)
	projBuilder, err := self.NewProjectionBuilder(reg, self.DefaultEvaluatorVersion)
	if err != nil {
		t.Fatalf("NewProjectionBuilder: %v", err)
	}

	openCuts := func() map[string]self.SnapshotCut {
		return map[string]self.SnapshotCut{
			self.SourcePlacementKey(self.RelationshipSourceKey, "primary"): &memSnapshotCut{
				pin: relPrimaryPin,
				items: []json.RawMessage{
					makeRecord(t, self.RelationshipSourceKey, "primary", self.RolePrimary, "rk-a", "rec-a", 1, 1, "open", recA, false, "", self.FacetRelationships),
					makeRecord(t, self.RelationshipSourceKey, "primary", self.RolePrimary, "rk-b", "rec-b", 2, 2, "open", recBWithSup, false, "", self.FacetRelationships),
				},
			},
			self.SourcePlacementKey(self.RelationshipSourceKey, "replica"): &memSnapshotCut{
				pin: relReplicaPin,
				items: []json.RawMessage{
					// Lower version on replica must lose to higher version / primary placement.
					makeRecord(t, self.RelationshipSourceKey, "replica", self.RoleReplica, "rk-b-old", "rec-b", 1, 1, "open", staleRecB, false, "", self.FacetRelationships),
				},
			},
			self.SourcePlacementKey(self.IdentitySourceKey, "primary"): &memSnapshotCut{
				pin:   idPrimaryPin,
				items: []json.RawMessage{makeRecord(t, self.IdentitySourceKey, "primary", self.RolePrimary, "rk-id", "rec-id", 1, 1, "open", idIn, false, "", self.FacetIdentity)},
			},
			self.SourcePlacementKey(self.IdentitySourceKey, "replica"): &memSnapshotCut{
				pin:   idReplicaPin,
				items: []json.RawMessage{makeRecord(t, self.IdentitySourceKey, "replica", self.RoleReplica, "rk-id-rep", "rec-id", 1, 1, "open", idIn, false, "", self.FacetIdentity)},
			},
		}
	}

	res1, err := projBuilder.BuildWithOptions(t.Context(), goodCut, openCuts(), self.DefaultLimits(), self.BuildOptions{
		PageSize: 1,
		FacetDependencies: map[self.FacetKind][]string{
			self.FacetRelationships: {self.RelationshipSourceKey},
			self.FacetIdentity:      {self.IdentitySourceKey},
		},
	})
	if err != nil {
		t.Fatalf("ProjectionBuilder.BuildWithOptions(pageSize=1): %v", err)
	}
	res16, err := projBuilder.BuildWithOptions(t.Context(), goodCut, openCuts(), self.DefaultLimits(), self.BuildOptions{
		PageSize: 16,
		FacetDependencies: map[self.FacetKind][]string{
			self.FacetRelationships: {self.RelationshipSourceKey},
			self.FacetIdentity:      {self.IdentitySourceKey},
		},
	})
	if err != nil {
		t.Fatalf("ProjectionBuilder.BuildWithOptions(pageSize=16): %v", err)
	}
	if !bytes.Equal(res1.Payloads[self.FacetRelationships].CanonicalJSON, plRelMulti.CanonicalJSON) {
		t.Fatalf("ProjectionBuilder relationships output diverged from direct reducer:\ngot:  %s\nwant: %s",
			res1.Payloads[self.FacetRelationships].CanonicalJSON, plRelMulti.CanonicalJSON)
	}
	if !bytes.Equal(res1.Payloads[self.FacetRelationships].CanonicalJSON, res16.Payloads[self.FacetRelationships].CanonicalJSON) {
		t.Fatal("ProjectionBuilder relationships output differed across pageSize 1 vs 16")
	}
	if !bytes.Equal(res1.Payloads[self.FacetIdentity].CanonicalJSON, plIDMulti.CanonicalJSON) {
		t.Fatalf("ProjectionBuilder identity output diverged from direct reducer:\ngot:  %s\nwant: %s",
			res1.Payloads[self.FacetIdentity].CanonicalJSON, plIDMulti.CanonicalJSON)
	}

	var projRel self.RelationshipFacet
	if err := self.DecodeStrictJSON(res1.Payloads[self.FacetRelationships].CanonicalJSON, &projRel); err != nil {
		t.Fatal(err)
	}
	if eff, ok := projRel.EffectivePreference("operator-01", "format"); !ok || eff.Value != "concise" || projRel.GrantsAuthority() || projRel.CanContact() {
		t.Fatalf("unexpected projected relationship facet state: eff=%+v ok=%v", eff, ok)
	}
	var projID self.IdentityFacet
	if err := self.DecodeStrictJSON(res1.Payloads[self.FacetIdentity].CanonicalJSON, &projID); err != nil {
		t.Fatal(err)
	}
	if !projID.CharterImmutable() || projID.CanAmendCharter() || len(projID.DevelopedHabits) != 1 {
		t.Fatalf("unexpected projected identity facet state: %+v", projID)
	}

	// Incremental reuse on unchanged cut succeeds; bumped cut.ConfigRef rejects old identity record.
	resReuse, err := projBuilder.BuildWithOptions(t.Context(), goodCut, openCuts(), self.DefaultLimits(), self.BuildOptions{
		Sequence:         2,
		Previous:         &res1.Generation,
		PreviousPayloads: res1.Payloads,
		FacetDependencies: map[self.FacetKind][]string{
			self.FacetRelationships: {self.RelationshipSourceKey},
			self.FacetIdentity:      {self.IdentitySourceKey},
		},
	})
	if err != nil {
		t.Fatalf("ProjectionBuilder incremental reuse failed: %v", err)
	}
	if !slices.Contains(resReuse.ReusedFacets, self.FacetRelationships) || !slices.Contains(resReuse.ReusedFacets, self.FacetIdentity) {
		t.Fatalf("expected incremental reuse of relationships and identity, got %v", resReuse.ReusedFacets)
	}

	bumpedCfgCut := goodCut
	bumpedCfgCut.ConfigRef = self.ConfigRef{ID: "cfg-a", Revision: "r2", Digest: testDigest("cfg-a-r2")}
	if _, err := projBuilder.BuildWithOptions(t.Context(), bumpedCfgCut, openCuts(), self.DefaultLimits(), self.BuildOptions{
		Sequence:         3,
		ParentID:         resReuse.Generation.GenerationID,
		Previous:         &resReuse.Generation,
		PreviousPayloads: resReuse.Payloads,
		FacetDependencies: map[self.FacetKind][]string{
			self.FacetRelationships: {self.RelationshipSourceKey},
			self.FacetIdentity:      {self.IdentitySourceKey},
		},
	}); !errors.Is(err, self.ErrConflict) {
		t.Fatalf("expected ErrConflict when ProjectionBuilder serves old identity under bumped cut.ConfigRef, got %v", err)
	}
	_ = fmt.Sprintf("verified %s", res1.Generation.LogicalDigest)
}
