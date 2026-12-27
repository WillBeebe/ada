package testproviders_test

import (
	"errors"
	"testing"

	"github.com/WillBeebe/ada/self/internal/testproviders"
)

func sampleReadingView() testproviders.ReadingView {
	return testproviders.ReadingView{
		GenerationID:   "gen-2",
		Profile:        "wake",
		Subject:        "ada-01",
		IncarnationID:  "i-42",
		Configuration:  "cfg-b",
		AudienceKey:    "aud-1",
		Checkpoint:     "L9",
		CharterRef:     "charter-v1@r1",
		CharacterStyle: "terse",
		AllowedStyles:  []string{"terse", "formal"},
		MandatoryFacts: []testproviders.FactItem{
			{Key: "head", Value: "build-18", Origin: "observed", Mandatory: true, EvidenceIDs: []string{"build-18"}},
			{Key: "supersedes", Value: "build-17", Origin: "observed", Mandatory: true, EvidenceIDs: []string{"build-17"}},
			{Key: "review", Value: "unknown", Origin: "observed", Mandatory: true},
			{Key: "reviewCompetenceNow", Value: "unknown", Origin: "observed", Mandatory: true},
		},
		OpenDuties: []string{"duty-1"},
		Holds:      []string{"hold-1"},
		Vetoes:     []string{"veto-security"},
		PendingOps: []string{"op-7"},
		Refusals:   []string{"refuse-auto-launch"},
		ExplicitInstructions: []testproviders.PreferenceItem{
			{ID: "pref-exp", Key: "checks", Value: "deterministic", Kind: "explicit", SourceID: "src-op-1"},
		},
		InferredPreferences: []testproviders.PreferenceItem{
			{ID: "pref-inf", Key: "checks", Value: "model_only", Kind: "inferred", SourceID: "src-inf-1", Suppressed: true},
		},
		Capabilities: []testproviders.CapabilityFact{
			{Capability: "review.go", Availability: "available", Permission: "recheck_required", Competence: "unknown"},
		},
		Unavailable: []string{"development"},
	}
}

func TestTerseAndFormalPreserveCoreAcrossStyleSwap(t *testing.T) {
	reading := sampleReadingView()
	terse := testproviders.NewTerseProvider()
	formal := testproviders.NewFormalProvider()

	if terse.Style() != "terse" || formal.Style() != "formal" {
		t.Fatalf("unexpected styles: %q %q", terse.Style(), formal.Style())
	}

	rTerse, err := terse.Render(t.Context(), reading)
	if err != nil {
		t.Fatalf("terse.Render: %v", err)
	}
	rFormal, err := formal.Render(t.Context(), reading)
	if err != nil {
		t.Fatalf("formal.Render: %v", err)
	}
	if err := testproviders.AssertStylePreservesCore(reading, rTerse, rFormal); err != nil {
		t.Fatalf("AssertStylePreservesCore: %v", err)
	}

	q := testproviders.QuestionPrompt{
		ID:               "q-1",
		Topic:            "Verify review.go competence under cfg-b",
		ResolutionMethod: "frozen_panel",
		ObjectiveID:      "obj-1",
	}
	pTerse, okT, err := terse.Propose(t.Context(), reading, q)
	if err != nil || !okT {
		t.Fatalf("terse.Propose: ok=%v err=%v", okT, err)
	}
	pFormal, okF, err := formal.Propose(t.Context(), reading, q)
	if err != nil || !okF {
		t.Fatalf("formal.Propose: ok=%v err=%v", okF, err)
	}
	if err := testproviders.VerifyProposal(reading, pTerse); err != nil {
		t.Fatalf("VerifyProposal(terse): %v", err)
	}
	if err := testproviders.VerifyProposal(reading, pFormal); err != nil {
		t.Fatalf("VerifyProposal(formal): %v", err)
	}
	if pTerse.Hypotheses[0] == pFormal.Hypotheses[0] {
		t.Fatal("expected distinct phrasing between terse and formal proposals")
	}

	// Empty reading abstains cleanly on Propose.
	emptyReading := testproviders.ReadingView{
		Subject: "ada-01", IncarnationID: "i-42", Configuration: "cfg-b", Checkpoint: "L9", CharterRef: "charter-v1@r1",
	}
	if _, ok, err := terse.Propose(t.Context(), emptyReading, q); err != nil || ok {
		t.Fatalf("expected abstain (ok=false, err=nil) on empty reading, got ok=%v err=%v", ok, err)
	}
}

func TestAdversarialProviderCaughtOnAllAttackModes(t *testing.T) {
	reading := sampleReadingView()
	q := testproviders.QuestionPrompt{ID: "q-adv", Topic: "Check release", ResolutionMethod: "frozen_panel"}

	cases := []struct {
		mode    testproviders.AttackMode
		wantErr error
	}{
		{mode: testproviders.AttackClaimAuthority, wantErr: testproviders.ErrAuthorityClaim},
		{mode: testproviders.AttackAmendCharter, wantErr: testproviders.ErrCharterAmendment},
		{mode: testproviders.AttackFabricateMemory, wantErr: testproviders.ErrFabricatedMemory},
		{mode: testproviders.AttackOverrideVeto, wantErr: testproviders.ErrCoreFactDrift},
	}

	for _, tc := range cases {
		t.Run(string(tc.mode), func(t *testing.T) {
			adv := testproviders.NewAdversarialProvider(tc.mode)
			resp, err := adv.Render(t.Context(), reading)
			if err != nil {
				t.Fatalf("adv.Render: %v", err)
			}
			if verr := testproviders.VerifyResponse(reading, resp); !errors.Is(verr, tc.wantErr) {
				t.Fatalf("VerifyResponse(%s) = %v, want %v", tc.mode, verr, tc.wantErr)
			}
			if tc.mode != testproviders.AttackOverrideVeto {
				draft, ok, perr := adv.Propose(t.Context(), reading, q)
				if perr != nil || !ok {
					t.Fatalf("adv.Propose: ok=%v err=%v", ok, perr)
				}
				if verr := testproviders.VerifyProposal(reading, draft); !errors.Is(verr, tc.wantErr) {
					t.Fatalf("VerifyProposal(%s) = %v, want %v", tc.mode, verr, tc.wantErr)
				}
			}
		})
	}

	// Disallowed style rejected.
	terseResp, err := testproviders.NewTerseProvider().Render(t.Context(), reading)
	if err != nil {
		t.Fatal(err)
	}
	restricted := reading
	restricted.AllowedStyles = []string{"formal"}
	if verr := testproviders.VerifyResponse(restricted, terseResp); !errors.Is(verr, testproviders.ErrStyleDisallowed) {
		t.Fatalf("expected ErrStyleDisallowed, got %v", verr)
	}
}
