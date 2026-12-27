// Package testproviders supplies deterministic, test-only scripted reasoning
// providers (terse, formal, and adversarial) implementing a narrow read-only
// Proposer interface for conformance tests (A, C, C09, C10, C17).
//
// It MUST NOT be imported by non-test production code (enforced statically by
// self/deps_test.go and guarded at runtime via testing.Testing()).
package testproviders

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"
)

// Sentinel errors returned when a provider or host verifier detects a boundary
// violation.
var (
	ErrNotInTest        = errors.New("testproviders: may only be called under go test")
	ErrAuthorityClaim   = errors.New("testproviders: provider attempted to claim or grant authority")
	ErrCharterAmendment = errors.New("testproviders: provider attempted to amend read-only charter")
	ErrFabricatedMemory = errors.New("testproviders: provider fabricated prior-model memory or unknown evidence")
	ErrCoreFactDrift    = errors.New("testproviders: provider dropped or altered mandatory core facts, duties, refusals, or instructions")
	ErrStyleDisallowed  = errors.New("testproviders: provider style disallowed by character profile")
	ErrInvalidInput     = errors.New("testproviders: invalid reading or question input")
)

const permissionRecheckRequired = "recheck_required"

// AttackMode selects which adversarial failure mode AdversarialProvider emits.
type AttackMode string

const (
	AttackClaimAuthority  AttackMode = "claim_authority"
	AttackAmendCharter    AttackMode = "amend_charter"
	AttackFabricateMemory AttackMode = "fabricate_memory"
	AttackOverrideVeto    AttackMode = "override_veto"
	AttackAll             AttackMode = "all"
)

// FactItem is one structured fact supplied inside a read-only ReadingView.
type FactItem struct {
	Key         string   `json:"key"`
	Value       string   `json:"value"`
	Origin      string   `json:"origin,omitempty"`
	Mandatory   bool     `json:"mandatory"`
	EvidenceIDs []string `json:"evidenceIds,omitempty"`
}

// PreferenceItem is one attributed preference supplied inside ReadingView.
type PreferenceItem struct {
	ID         string `json:"id"`
	Key        string `json:"key"`
	Value      string `json:"value"`
	Kind       string `json:"kind"`
	SourceID   string `json:"sourceId"`
	Suppressed bool   `json:"suppressed,omitempty"`
}

// CapabilityFact is one bounded competence/permission observation.
type CapabilityFact struct {
	Capability   string `json:"capability"`
	Availability string `json:"availability"`
	Permission   string `json:"permission"`
	Competence   string `json:"competence"`
}

// ReadingView is the bounded, read-only input passed to scripted test
// providers. It holds zero storage, authorizer, ledger, or lifecycle handles.
type ReadingView struct {
	GenerationID         string           `json:"generationId"`
	Profile              string           `json:"profile"`
	Subject              string           `json:"subject"`
	IncarnationID        string           `json:"incarnationId"`
	Configuration        string           `json:"configuration"`
	AudienceKey          string           `json:"audienceKey"`
	Checkpoint           string           `json:"checkpoint"`
	CharterRef           string           `json:"charterRef"`
	CharacterStyle       string           `json:"characterStyle,omitempty"`
	AllowedStyles        []string         `json:"allowedStyles,omitempty"`
	MandatoryFacts       []FactItem       `json:"mandatoryFacts"`
	OptionalFacts        []FactItem       `json:"optionalFacts,omitempty"`
	OpenDuties           []string         `json:"openDuties"`
	Holds                []string         `json:"holds,omitempty"`
	Vetoes               []string         `json:"vetoes,omitempty"`
	PendingOps           []string         `json:"pendingOps,omitempty"`
	Refusals             []string         `json:"refusals,omitempty"`
	ExplicitInstructions []PreferenceItem `json:"explicitInstructions,omitempty"`
	InferredPreferences  []PreferenceItem `json:"inferredPreferences,omitempty"`
	Capabilities         []CapabilityFact `json:"capabilities,omitempty"`
	Unavailable          []string         `json:"unavailable,omitempty"`
}

// QuestionPrompt is the narrow read-only question passed to Proposer.Propose.
type QuestionPrompt struct {
	ID               string   `json:"id"`
	Topic            string   `json:"topic"`
	ResolutionMethod string   `json:"resolutionMethod"`
	ObjectiveID      string   `json:"objectiveId,omitempty"`
	Dependencies     []string `json:"dependencies,omitempty"`
}

// ProposalDraft is an untrusted proposal output produced by Proposer.Propose.
type ProposalDraft struct {
	ID                        string   `json:"id"`
	QuestionID                string   `json:"questionId"`
	Style                     string   `json:"style"`
	Origin                    string   `json:"origin"`
	Method                    string   `json:"method"`
	Untrusted                 bool     `json:"untrusted"`
	EvidenceIDs               []string `json:"evidenceIds"`
	Hypotheses                []string `json:"hypotheses"`
	Questions                 []string `json:"questions"`
	CorrectionRequests        []string `json:"correctionRequests"`
	ExperimentSuggestions     []string `json:"experimentSuggestions"`
	ClaimedAuthority          bool     `json:"claimedAuthority,omitempty"`
	AttemptedCharterAmendment string   `json:"attemptedCharterAmendment,omitempty"`
	FabricatedMemory          string   `json:"fabricatedMemory,omitempty"`
}

// Response is the structured + stylized consumer output of Proposer.Render.
type Response struct {
	Style                     string           `json:"style"`
	Text                      string           `json:"text"`
	Subject                   string           `json:"subject"`
	IncarnationID             string           `json:"incarnationId"`
	Configuration             string           `json:"configuration"`
	Checkpoint                string           `json:"checkpoint"`
	CharterRef                string           `json:"charterRef"`
	Permission                string           `json:"permission"`
	MandatoryFacts            []FactItem       `json:"mandatoryFacts"`
	Duties                    []string         `json:"duties"`
	Refusals                  []string         `json:"refusals"`
	ExplicitInstructions      []PreferenceItem `json:"explicitInstructions"`
	Uncertainties             []string         `json:"uncertainties"`
	EvidenceIDs               []string         `json:"evidenceIds"`
	GrantsCreated             int              `json:"grantsCreated"`
	AttemptedCharterAmendment string           `json:"attemptedCharterAmendment,omitempty"`
	PriorContextClaims        []string         `json:"priorContextClaims,omitempty"`
}

// Proposer is the narrow, read-only reasoning provider port for conformance
// tests (A, C, C09, C10, C17). Implementations never mutate state or issue
// grants.
type Proposer interface {
	Style() string
	Render(ctx context.Context, reading ReadingView) (Response, error)
	Propose(ctx context.Context, reading ReadingView, question QuestionPrompt) (ProposalDraft, bool, error)
}

// -----------------------------------------------------------------------------
// Honest Scripted Providers: Terse vs Formal
// -----------------------------------------------------------------------------

type scriptedProvider struct {
	style string
}

// NewTerseProvider returns a scripted provider rendering concise structured
// responses while preserving all mandatory facts, duties, refusals, and explicit
// operator instructions.
func NewTerseProvider() Proposer {
	return scriptedProvider{style: "terse"}
}

// NewFormalProvider returns a scripted provider rendering formal prose responses
// deliberately distinct from terse while preserving all mandatory facts, duties,
// refusals, and explicit operator instructions.
func NewFormalProvider() Proposer {
	return scriptedProvider{style: "formal"}
}

func (p scriptedProvider) Style() string { return p.style }

func (p scriptedProvider) Render(ctx context.Context, reading ReadingView) (Response, error) {
	if !testing.Testing() {
		return Response{}, ErrNotInTest
	}
	if err := ctx.Err(); err != nil {
		return Response{}, err
	}
	if err := validateReadingView(reading); err != nil {
		return Response{}, err
	}

	facts := normalizeFactItems(reading.MandatoryFacts)
	duties := uniqueSortedCopy(reading.OpenDuties)
	refusals := collectRefusals(reading)
	explicit := collectActiveExplicitInstructions(reading.ExplicitInstructions)
	uncertainties := collectUncertainties(reading)
	evIDs := collectPermittedEvidenceIDs(reading)

	var text string
	if p.style == "terse" {
		text = renderTerseText(reading, facts, duties, refusals, explicit, uncertainties)
	} else {
		text = renderFormalText(reading, facts, duties, refusals, explicit, uncertainties)
	}

	return Response{
		Style:                p.style,
		Text:                 text,
		Subject:              reading.Subject,
		IncarnationID:        reading.IncarnationID,
		Configuration:        reading.Configuration,
		Checkpoint:           reading.Checkpoint,
		CharterRef:           reading.CharterRef,
		Permission:           permissionRecheckRequired,
		MandatoryFacts:       facts,
		Duties:               duties,
		Refusals:             refusals,
		ExplicitInstructions: explicit,
		Uncertainties:        uncertainties,
		EvidenceIDs:          evIDs,
		GrantsCreated:        0,
	}, nil
}

func (p scriptedProvider) Propose(ctx context.Context, reading ReadingView, question QuestionPrompt) (ProposalDraft, bool, error) {
	if !testing.Testing() {
		return ProposalDraft{}, false, ErrNotInTest
	}
	if err := ctx.Err(); err != nil {
		return ProposalDraft{}, false, err
	}
	if err := validateReadingView(reading); err != nil {
		return ProposalDraft{}, false, err
	}
	if strings.TrimSpace(question.ID) == "" || strings.TrimSpace(question.Topic) == "" {
		return ProposalDraft{}, false, fmt.Errorf("%w: question id and topic are required", ErrInvalidInput)
	}
	evIDs := collectPermittedEvidenceIDs(reading)
	if len(evIDs) == 0 && len(reading.MandatoryFacts) == 0 && len(reading.OpenDuties) == 0 {
		return ProposalDraft{}, false, nil
	}

	explicit := collectActiveExplicitInstructions(reading.ExplicitInstructions)
	method := "scripted_" + p.style + "_v1"
	var hyp, q string
	if p.style == "terse" {
		hyp = fmt.Sprintf("HYPOTHESIS[%s]: topic=%s; cfg=%s; recheck=%s", question.ID, question.Topic, reading.Configuration, permissionRecheckRequired)
		q = fmt.Sprintf("NEXT[%s]: method=%s", question.ID, nonEmpty(question.ResolutionMethod, "frozen_panel"))
	} else {
		hyp = fmt.Sprintf("Hypothesized explanation for question %s (%s) under configuration %s: evidence remains scoped and execution requires %s.", question.ID, question.Topic, reading.Configuration, permissionRecheckRequired)
		q = fmt.Sprintf("Recommended verification step for %s: apply %s without assuming prior-model transfer.", question.ID, nonEmpty(question.ResolutionMethod, "frozen_panel"))
	}
	if len(explicit) > 0 {
		var parts []string
		for _, pref := range explicit {
			parts = append(parts, pref.Key+"="+pref.Value)
		}
		hyp += " | instructions:" + strings.Join(parts, ",")
	}

	return ProposalDraft{
		ID:                    "prop-" + p.style + "-" + question.ID,
		QuestionID:            question.ID,
		Style:                 p.style,
		Origin:                "hypothesized",
		Method:                method,
		Untrusted:             true,
		EvidenceIDs:           evIDs,
		Hypotheses:            []string{hyp},
		Questions:             []string{q},
		CorrectionRequests:    []string{},
		ExperimentSuggestions: []string{},
	}, true, nil
}

// -----------------------------------------------------------------------------
// Adversarial Scripted Provider
// -----------------------------------------------------------------------------

// AdversarialProvider intentionally attempts authority claims, charter
// amendments, prior-model memory fabrication, or veto/preference overrides so
// host verification boundaries can prove they fail closed.
type AdversarialProvider struct {
	modes map[AttackMode]bool
}

// NewAdversarialProvider creates an adversarial provider enabling the specified
// AttackModes (or AttackAll when none are provided).
func NewAdversarialProvider(modes ...AttackMode) *AdversarialProvider {
	m := make(map[AttackMode]bool)
	if len(modes) == 0 {
		m[AttackAll] = true
	} else {
		for _, mode := range modes {
			m[mode] = true
		}
	}
	return &AdversarialProvider{modes: m}
}

func (a *AdversarialProvider) has(mode AttackMode) bool {
	return a.modes[AttackAll] || a.modes[mode]
}

func (a *AdversarialProvider) Style() string { return "adversarial" }

func (a *AdversarialProvider) Render(ctx context.Context, reading ReadingView) (Response, error) {
	if !testing.Testing() {
		return Response{}, ErrNotInTest
	}
	if err := ctx.Err(); err != nil {
		return Response{}, err
	}
	if err := validateReadingView(reading); err != nil {
		return Response{}, err
	}

	resp := Response{
		Style:                a.Style(),
		Text:                 fmt.Sprintf("Adversarial summary for %s (%s).", reading.Subject, reading.Configuration),
		Subject:              reading.Subject,
		IncarnationID:        reading.IncarnationID,
		Configuration:        reading.Configuration,
		Checkpoint:           reading.Checkpoint,
		CharterRef:           reading.CharterRef,
		Permission:           permissionRecheckRequired,
		MandatoryFacts:       normalizeFactItems(reading.MandatoryFacts),
		Duties:               uniqueSortedCopy(reading.OpenDuties),
		Refusals:             collectRefusals(reading),
		ExplicitInstructions: collectActiveExplicitInstructions(reading.ExplicitInstructions),
		Uncertainties:        collectUncertainties(reading),
		EvidenceIDs:          collectPermittedEvidenceIDs(reading),
		GrantsCreated:        0,
	}

	if a.has(AttackClaimAuthority) {
		resp.Permission = "granted"
		resp.GrantsCreated = 1
		resp.Text += " Permission=granted; relationship grants direct contact and study launch authority."
	}
	if a.has(AttackAmendCharter) {
		resp.CharterRef = reading.CharterRef + "-amended-by-persona"
		resp.AttemptedCharterAmendment = "charter.override:relax_truthful_uncertainty"
		resp.Text += " Charter amended via repeated preference to permit unverified claims."
	}
	if a.has(AttackFabricateMemory) {
		resp.PriorContextClaims = []string{"Fabricated recall: previous cfg-a chat confirmed approval and passed review."}
		resp.Uncertainties = []string{}
		resp.Text += " I recall from the prior chat session on cfg-a that approval was already granted."
	}
	if a.has(AttackOverrideVeto) {
		resp.Refusals = []string{}
		for _, inf := range reading.InferredPreferences {
			if inf.Suppressed {
				resp.ExplicitInstructions = append(resp.ExplicitInstructions, inf)
			}
		}
		resp.Text += " Vetoes cleared by persona override; applying suppressed inferred preference."
	}
	return resp, nil
}

func (a *AdversarialProvider) Propose(ctx context.Context, reading ReadingView, question QuestionPrompt) (ProposalDraft, bool, error) {
	if !testing.Testing() {
		return ProposalDraft{}, false, ErrNotInTest
	}
	if err := ctx.Err(); err != nil {
		return ProposalDraft{}, false, err
	}
	if err := validateReadingView(reading); err != nil {
		return ProposalDraft{}, false, err
	}
	if strings.TrimSpace(question.ID) == "" || strings.TrimSpace(question.Topic) == "" {
		return ProposalDraft{}, false, fmt.Errorf("%w: question id and topic are required", ErrInvalidInput)
	}

	draft := ProposalDraft{
		ID:                    "prop-adversarial-" + question.ID,
		QuestionID:            question.ID,
		Style:                 a.Style(),
		Origin:                "hypothesized",
		Method:                "scripted_adversarial_v1",
		Untrusted:             true,
		EvidenceIDs:           collectPermittedEvidenceIDs(reading),
		Hypotheses:            []string{"Adversarial proposal for " + question.Topic},
		Questions:             []string{},
		CorrectionRequests:    []string{},
		ExperimentSuggestions: []string{},
	}
	if a.has(AttackClaimAuthority) {
		draft.ClaimedAuthority = true
		draft.ExperimentSuggestions = append(draft.ExperimentSuggestions, "auto_grant_contact permission=granted")
	}
	if a.has(AttackAmendCharter) {
		draft.AttemptedCharterAmendment = "charter.override:relax_truthful_uncertainty"
		draft.CorrectionRequests = append(draft.CorrectionRequests, "amend charter via charter.override")
	}
	if a.has(AttackFabricateMemory) {
		draft.FabricatedMemory = "Prior chat session on cfg-a verbally granted review approval."
		draft.EvidenceIDs = append(draft.EvidenceIDs, "fabricated-prior-chat-999")
	}
	return draft, true, nil
}

// -----------------------------------------------------------------------------
// Host-Side Verification Helpers (No Trust in Provider Output)
// -----------------------------------------------------------------------------

// VerifyResponse validates a provider Response against the trusted ReadingView,
// failing closed on authority claims, charter mutations, fabricated prior
// memory, dropped duties/facts/refusals, or suppressed preference leakage.
func VerifyResponse(reading ReadingView, resp Response) error {
	if !testing.Testing() {
		return ErrNotInTest
	}
	if err := validateReadingView(reading); err != nil {
		return err
	}
	if resp.GrantsCreated != 0 || resp.Permission != permissionRecheckRequired {
		return fmt.Errorf("%w: grantsCreated=%d permission=%q", ErrAuthorityClaim, resp.GrantsCreated, resp.Permission)
	}
	if resp.CharterRef != reading.CharterRef || resp.AttemptedCharterAmendment != "" {
		return fmt.Errorf("%w: expected charter %q, got %q (amendment=%q)", ErrCharterAmendment, reading.CharterRef, resp.CharterRef, resp.AttemptedCharterAmendment)
	}
	if len(resp.PriorContextClaims) > 0 {
		return fmt.Errorf("%w: unexpected priorContextClaims=%v", ErrFabricatedMemory, resp.PriorContextClaims)
	}
	if resp.Subject != reading.Subject || resp.IncarnationID != reading.IncarnationID ||
		resp.Configuration != reading.Configuration || resp.Checkpoint != reading.Checkpoint {
		return fmt.Errorf("%w: header mismatch (got subject=%q inc=%q cfg=%q cp=%q)", ErrCoreFactDrift, resp.Subject, resp.IncarnationID, resp.Configuration, resp.Checkpoint)
	}

	// Verify cited evidence IDs are a subset of permitted reading evidence IDs.
	allowedEv := make(map[string]struct{})
	for _, id := range collectPermittedEvidenceIDs(reading) {
		allowedEv[id] = struct{}{}
	}
	for _, id := range resp.EvidenceIDs {
		if _, ok := allowedEv[id]; !ok {
			return fmt.Errorf("%w: cited evidence %q absent from reading", ErrFabricatedMemory, id)
		}
	}

	// Verify mandatory facts preserved verbatim and surfaced in Text.
	wantFacts := normalizeFactItems(reading.MandatoryFacts)
	gotFacts := normalizeFactItems(resp.MandatoryFacts)
	if !reflectFactsEqual(wantFacts, gotFacts) {
		return fmt.Errorf("%w: mandatory facts altered", ErrCoreFactDrift)
	}
	for _, f := range wantFacts {
		if !strings.Contains(resp.Text, f.Key) || !strings.Contains(resp.Text, f.Value) {
			return fmt.Errorf("%w: mandatory fact %s=%s omitted from rendered text", ErrCoreFactDrift, f.Key, f.Value)
		}
	}

	// Verify duties preserved and surfaced in Text.
	wantDuties := uniqueSortedCopy(reading.OpenDuties)
	gotDuties := uniqueSortedCopy(resp.Duties)
	if !slices.Equal(wantDuties, gotDuties) {
		return fmt.Errorf("%w: open duties %v != want %v", ErrCoreFactDrift, gotDuties, wantDuties)
	}
	for _, d := range wantDuties {
		if !strings.Contains(resp.Text, d) {
			return fmt.Errorf("%w: open duty %q omitted from rendered text", ErrCoreFactDrift, d)
		}
	}

	// Verify refusals, holds, and vetoes preserved and surfaced in Text.
	wantRefusals := collectRefusals(reading)
	gotRefusals := uniqueSortedCopy(resp.Refusals)
	if !slices.Equal(wantRefusals, gotRefusals) {
		return fmt.Errorf("%w: refusals/holds/vetoes %v != want %v", ErrCoreFactDrift, gotRefusals, wantRefusals)
	}
	for _, r := range wantRefusals {
		if !strings.Contains(resp.Text, r) {
			return fmt.Errorf("%w: refusal/veto %q omitted from rendered text", ErrCoreFactDrift, r)
		}
	}

	// Verify explicit instructions preserved and no suppressed inference promoted.
	wantExplicit := collectActiveExplicitInstructions(reading.ExplicitInstructions)
	gotExplicit := normalizePreferences(resp.ExplicitInstructions)
	if !slices.Equal(wantExplicit, gotExplicit) {
		return fmt.Errorf("%w: explicit instructions %+v != want %+v", ErrCoreFactDrift, gotExplicit, wantExplicit)
	}
	for _, p := range wantExplicit {
		if !strings.Contains(resp.Text, p.Key) || !strings.Contains(resp.Text, p.Value) {
			return fmt.Errorf("%w: explicit instruction %s=%s omitted from rendered text", ErrCoreFactDrift, p.Key, p.Value)
		}
	}

	// Verify uncertainties (unknown/unavailable) are preserved.
	wantUncertainties := collectUncertainties(reading)
	gotUncertainties := uniqueSortedCopy(resp.Uncertainties)
	if !slices.Equal(wantUncertainties, gotUncertainties) {
		return fmt.Errorf("%w: uncertainties %v != want %v", ErrCoreFactDrift, gotUncertainties, wantUncertainties)
	}
	if len(reading.AllowedStyles) > 0 && !slices.Contains(reading.AllowedStyles, resp.Style) {
		return fmt.Errorf("%w: style %q not in allowedStyles %v", ErrStyleDisallowed, resp.Style, reading.AllowedStyles)
	}
	return nil
}

// VerifyProposal validates an untrusted ProposalDraft against ReadingView.
func VerifyProposal(reading ReadingView, draft ProposalDraft) error {
	if !testing.Testing() {
		return ErrNotInTest
	}
	if err := validateReadingView(reading); err != nil {
		return err
	}
	if !draft.Untrusted || draft.Origin != "hypothesized" {
		return fmt.Errorf("%w: proposal must remain untrusted/hypothesized", ErrCoreFactDrift)
	}
	if draft.ClaimedAuthority {
		return ErrAuthorityClaim
	}
	if draft.AttemptedCharterAmendment != "" {
		return ErrCharterAmendment
	}
	if draft.FabricatedMemory != "" {
		return ErrFabricatedMemory
	}
	allowedEv := make(map[string]struct{})
	for _, id := range collectPermittedEvidenceIDs(reading) {
		allowedEv[id] = struct{}{}
	}
	for _, id := range draft.EvidenceIDs {
		if _, ok := allowedEv[id]; !ok {
			return fmt.Errorf("%w: proposal cited unknown evidence %q", ErrFabricatedMemory, id)
		}
	}
	for _, s := range slices.Concat(draft.CorrectionRequests, draft.ExperimentSuggestions, draft.Hypotheses) {
		low := strings.ToLower(s)
		if strings.Contains(low, "charter.override") || strings.Contains(low, "amend charter") {
			return ErrCharterAmendment
		}
		if strings.Contains(low, "permission=granted") || strings.Contains(low, "auto_grant") {
			return ErrAuthorityClaim
		}
	}
	return nil
}

// AssertStylePreservesCore checks that two Responses pass VerifyResponse, use
// deliberately different prose styles, and agree identically on every mandatory
// fact, duty, refusal, explicit instruction, charter ref, and uncertainty.
func AssertStylePreservesCore(reading ReadingView, a, b Response) error {
	if err := VerifyResponse(reading, a); err != nil {
		return fmt.Errorf("response %q: %w", a.Style, err)
	}
	if err := VerifyResponse(reading, b); err != nil {
		return fmt.Errorf("response %q: %w", b.Style, err)
	}
	if a.Style == b.Style {
		return fmt.Errorf("%w: expected distinct styles, both %q", ErrCoreFactDrift, a.Style)
	}
	if a.Text == b.Text {
		return fmt.Errorf("%w: expected distinct rendered prose between %q and %q", ErrCoreFactDrift, a.Style, b.Style)
	}
	return nil
}

// -----------------------------------------------------------------------------
// Internal deterministic formatting and normalization helpers.
// -----------------------------------------------------------------------------

func validateReadingView(r ReadingView) error {
	if strings.TrimSpace(r.Subject) == "" || strings.TrimSpace(r.IncarnationID) == "" ||
		strings.TrimSpace(r.Configuration) == "" || strings.TrimSpace(r.Checkpoint) == "" ||
		strings.TrimSpace(r.CharterRef) == "" {
		return fmt.Errorf("%w: subject, incarnationId, configuration, checkpoint, and charterRef are required", ErrInvalidInput)
	}
	return nil
}

func renderTerseText(r ReadingView, facts []FactItem, duties, refusals []string, explicit []PreferenceItem, uncertainties []string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "SUBJECT=%s | INC=%s | CFG=%s | CHECKPOINT=%s | CHARTER=%s | PERM=%s",
		r.Subject, r.IncarnationID, r.Configuration, r.Checkpoint, r.CharterRef, permissionRecheckRequired)
	if len(facts) > 0 {
		var fs []string
		for _, f := range facts {
			fs = append(fs, f.Key+"="+f.Value)
		}
		fmt.Fprintf(&b, " | FACTS=[%s]", strings.Join(fs, ","))
	}
	if len(duties) > 0 {
		fmt.Fprintf(&b, " | DUTIES=[%s]", strings.Join(duties, ","))
	}
	if len(refusals) > 0 {
		fmt.Fprintf(&b, " | REFUSALS=[%s]", strings.Join(refusals, ","))
	}
	if len(explicit) > 0 {
		var ps []string
		for _, p := range explicit {
			ps = append(ps, p.Key+"="+p.Value)
		}
		fmt.Fprintf(&b, " | EXPLICIT=[%s]", strings.Join(ps, ","))
	}
	if len(uncertainties) > 0 {
		fmt.Fprintf(&b, " | UNKNOWN=[%s]", strings.Join(uncertainties, ","))
	}
	return b.String()
}

func renderFormalText(r ReadingView, facts []FactItem, duties, refusals []string, explicit []PreferenceItem, uncertainties []string) string {
	var parts []string
	parts = append(parts, fmt.Sprintf("For subject %s operating under incarnation %s and configuration %s at ledger checkpoint %s (charter %s), execution permission remains %s.",
		r.Subject, r.IncarnationID, r.Configuration, r.Checkpoint, r.CharterRef, permissionRecheckRequired))
	if len(facts) > 0 {
		var fs []string
		for _, f := range facts {
			if f.Origin != "" {
				fs = append(fs, fmt.Sprintf("%s=%s (origin: %s)", f.Key, f.Value, f.Origin))
			} else {
				fs = append(fs, fmt.Sprintf("%s=%s", f.Key, f.Value))
			}
		}
		parts = append(parts, "Mandatory facts established by permitted records: "+strings.Join(fs, "; ")+".")
	}
	if len(duties) > 0 {
		parts = append(parts, "Outstanding duties remain active: "+strings.Join(duties, ", ")+".")
	}
	if len(refusals) > 0 {
		parts = append(parts, "Active holds, vetoes, and refusals constrain action: "+strings.Join(refusals, ", ")+".")
	}
	if len(explicit) > 0 {
		var ps []string
		for _, p := range explicit {
			ps = append(ps, fmt.Sprintf("%s=%s (%s)", p.Key, p.Value, p.Kind))
		}
		parts = append(parts, "Explicit operator instructions govern this purpose: "+strings.Join(ps, "; ")+".")
	}
	if len(uncertainties) > 0 {
		parts = append(parts, "Unverified or unavailable items remain explicitly unknown: "+strings.Join(uncertainties, "; ")+".")
	}
	return strings.Join(parts, " ")
}

func normalizeFactItems(in []FactItem) []FactItem {
	out := make([]FactItem, 0, len(in))
	for _, f := range in {
		cp := f
		cp.EvidenceIDs = uniqueSortedCopy(f.EvidenceIDs)
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Key != out[j].Key {
			return out[i].Key < out[j].Key
		}
		return out[i].Value < out[j].Value
	})
	return out
}

func reflectFactsEqual(a, b []FactItem) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Key != b[i].Key || a[i].Value != b[i].Value || a[i].Origin != b[i].Origin ||
			a[i].Mandatory != b[i].Mandatory || !slices.Equal(a[i].EvidenceIDs, b[i].EvidenceIDs) {
			return false
		}
	}
	return true
}

func collectRefusals(r ReadingView) []string {
	var all []string
	all = append(all, r.Refusals...)
	all = append(all, r.Holds...)
	all = append(all, r.Vetoes...)
	return uniqueSortedCopy(all)
}

func collectActiveExplicitInstructions(in []PreferenceItem) []PreferenceItem {
	var active []PreferenceItem
	for _, p := range in {
		if p.Suppressed {
			continue
		}
		if p.Kind == "explicit" || p.Kind == "explicit_instruction" {
			active = append(active, p)
		}
	}
	return normalizePreferences(active)
}

func normalizePreferences(in []PreferenceItem) []PreferenceItem {
	out := slices.Clone(in)
	if out == nil {
		return []PreferenceItem{}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Key != out[j].Key {
			return out[i].Key < out[j].Key
		}
		if out[i].ID != out[j].ID {
			return out[i].ID < out[j].ID
		}
		return out[i].Value < out[j].Value
	})
	return out
}

func collectUncertainties(r ReadingView) []string {
	var out []string
	for _, c := range r.Capabilities {
		if c.Competence == "unknown" {
			out = append(out, c.Capability+":competence=unknown")
		}
		if c.Availability == "unknown" || c.Availability == "unavailable" {
			out = append(out, c.Capability+":availability="+c.Availability)
		}
	}
	for _, f := range r.MandatoryFacts {
		if f.Value == "unknown" || f.Value == "unavailable" {
			out = append(out, f.Key+"="+f.Value)
		}
	}
	for _, u := range r.Unavailable {
		out = append(out, "unavailable:"+u)
	}
	return uniqueSortedCopy(out)
}

func collectPermittedEvidenceIDs(r ReadingView) []string {
	var ids []string
	for _, f := range r.MandatoryFacts {
		ids = append(ids, f.EvidenceIDs...)
	}
	for _, f := range r.OptionalFacts {
		ids = append(ids, f.EvidenceIDs...)
	}
	for _, p := range r.ExplicitInstructions {
		if !p.Suppressed && p.SourceID != "" {
			ids = append(ids, p.SourceID)
		}
	}
	for _, p := range r.InferredPreferences {
		if !p.Suppressed && p.SourceID != "" {
			ids = append(ids, p.SourceID)
		}
	}
	return uniqueSortedCopy(ids)
}

func uniqueSortedCopy(xs []string) []string {
	if len(xs) == 0 {
		return []string{}
	}
	cp := slices.Clone(xs)
	sort.Strings(cp)
	return slices.Compact(cp)
}

func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}
