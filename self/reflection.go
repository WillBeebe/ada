// Package self implements bounded, Fari 5-gated reflection and deterministic
// discrepancy evaluation (Sui S6: Experiment D, C09, C15) in this file.
//
// No model I/O occurs unless the host explicitly configures a Proposer and
// invokes ProposeForQuestion. Reflection stays dark when Flags.Reflection is
// false or any required ReflectionPolicy bound is missing or zero. Proposals
// are recorded strictly as untrusted hypothesized dispositions and never
// increase evidence, trigger reflection, emit wakes, purchase budget, enroll
// studies, or execute effects.
package self

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/ada/self/internal/capabilitypolicy"
	"github.com/WillBeebe/ada/self/internal/reflectionpolicy"
)

// ReflectionPolicy defines the frozen policy bounds governing automatic
// reflection. Any missing or zero bound disables automatic reflection (C15).
// Cooldown and CostWindow must be at least 1s (sub-second durations truncate
// to zero seconds and fail closed).
type ReflectionPolicy struct {
	Schema                  int           `json:"schema"`
	Revision                string        `json:"revision"`
	Population              string        `json:"population"`
	AlertMetric             string        `json:"alertMetric"`
	MinWindows              uint32        `json:"minWindows"`
	WindowSize              uint32        `json:"windowSize"`
	MinEligiblePerWindow    uint32        `json:"minEligiblePerWindow"`
	MinFailuresPerWindow    uint32        `json:"minFailuresPerWindow"`
	Cooldown                time.Duration `json:"cooldown"`
	CostWindow              time.Duration `json:"costWindow"`
	MaxRecursionDepth       uint32        `json:"maxRecursionDepth"`
	MaxWindowCost           uint64        `json:"maxWindowCost"`
	MaxOpenQuestions        uint32        `json:"maxOpenQuestions"`
	MaxJournalEntries       uint32        `json:"maxJournalEntries"`
	MaxProposalsPerQuestion uint32        `json:"maxProposalsPerQuestion"`
	MaxWakesPerWindow       uint32        `json:"maxWakesPerWindow"`
}

func (p ReflectionPolicy) toFariInput(flagEnabled bool) reflectionpolicy.PolicyBoundsInput {
	var cdSec, cwSec uint64
	if p.Cooldown > 0 {
		cdSec = uint64(p.Cooldown / time.Second)
	}
	if p.CostWindow > 0 {
		cwSec = uint64(p.CostWindow / time.Second)
	}
	return reflectionpolicy.PolicyBoundsInput{
		ReflectionEnabled:       flagEnabled,
		HasRevision:             p.Schema == SchemaVersion && strings.TrimSpace(p.Revision) != "",
		HasPopulation:           strings.TrimSpace(p.Population) != "",
		HasAlertMetric:          strings.TrimSpace(p.AlertMetric) != "",
		MinWindows:              p.MinWindows,
		WindowSize:              p.WindowSize,
		MinEligiblePerWindow:    p.MinEligiblePerWindow,
		MinFailuresPerWindow:    p.MinFailuresPerWindow,
		CooldownSeconds:         cdSec,
		CostWindowSeconds:       cwSec,
		MaxRecursionDepth:       p.MaxRecursionDepth,
		MaxWindowCost:           p.MaxWindowCost,
		MaxOpenQuestions:        p.MaxOpenQuestions,
		MaxJournalEntries:       p.MaxJournalEntries,
		MaxProposalsPerQuestion: p.MaxProposalsPerQuestion,
		MaxWakesPerWindow:       p.MaxWakesPerWindow,
	}
}

// Validate checks p's fields and evaluates the Fari 5 bounds policy.
func (p ReflectionPolicy) Validate() error {
	if err := firstErr(
		validateSchema("reflectionPolicy", p.Schema),
		validateID("reflectionPolicy.revision", p.Revision),
		validateLabel("reflectionPolicy.population", p.Population),
		validateLabel("reflectionPolicy.alertMetric", p.AlertMetric),
	); err != nil {
		return err
	}
	dec, err := reflectionpolicy.TryEvaluateBounds(p.toFariInput(true))
	if err != nil {
		return NewError(DiagIncompatible, fmt.Sprintf("reflection policy error: %v", err), ErrInvalid)
	}
	if !dec.Enabled {
		return diagToError(dec.Diagnostic, dec.Reason)
	}
	return nil
}

// ReflectionConfig configures a single-audience ReflectionEngine.
type ReflectionConfig struct {
	Flags               FeatureFlags
	Audience            Audience
	Policy              ReflectionPolicy
	Journal             *QuestionJournal
	Proposer            Proposer
	WakeSink            WakeSink
	Revocations         RevocationStore
	RevocationUncertain func(ctx context.Context, audience Audience) (bool, error)
	Clock               func() time.Time
}

// ReflectionEngine is the single gated entry point for S6 discrepancy
// evaluation, question journal updates, untrusted proposal admission, and
// deduplicated wake requests.
type ReflectionEngine struct {
	flags       FeatureFlags
	audience    Audience
	partition   string
	policy      ReflectionPolicy
	journal     *QuestionJournal
	proposer    Proposer
	wake        WakeSink
	revocations RevocationStore
	revUnc      func(context.Context, Audience) (bool, error)
	clock       func() time.Time
}

// NewReflectionEngine constructs a ReflectionEngine strictly bound to one exact
// Audience. Missing/zero Policy bounds or Flags.Reflection=false are accepted
// and disable automatic reflection (every gated entry point fails closed).
func NewReflectionEngine(cfg ReflectionConfig) (*ReflectionEngine, error) {
	if err := cfg.Audience.Validate(); err != nil {
		return nil, err
	}
	j := cfg.Journal
	if j == nil {
		var err error
		j, err = NewQuestionJournal(cfg.Audience)
		if err != nil {
			return nil, err
		}
	} else if !j.audience.Equal(cfg.Audience) {
		return nil, NewNotVisibleError()
	}
	clk := cfg.Clock
	if clk == nil {
		clk = func() time.Time { return time.Now().UTC() }
	}
	return &ReflectionEngine{
		flags:       cfg.Flags,
		audience:    cfg.Audience,
		partition:   cfg.Audience.PartitionKey(),
		policy:      cfg.Policy,
		journal:     j,
		proposer:    cfg.Proposer,
		wake:        cfg.WakeSink,
		revocations: cfg.Revocations,
		revUnc:      cfg.RevocationUncertain,
		clock:       clk,
	}, nil
}

// AutoReflectionEnabled reports whether Flags.Reflection is true and all
// ReflectionPolicy bounds pass the compiled Fari 5 bounds check.
func (e *ReflectionEngine) AutoReflectionEnabled() bool {
	if e == nil {
		return false
	}
	dec, err := reflectionpolicy.TryEvaluateBounds(e.policy.toFariInput(e.flags.Reflection))
	return err == nil && dec.Enabled
}

// OutcomeWindowInput holds one owner-attributed terminal outcome window for
// deterministic two-window discrepancy evaluation (Experiment D).
type OutcomeWindowInput struct {
	WindowID   string
	Population string
	Receipts   []OutcomeReceipt
}

// WindowSummary records deterministic deduplicated counts for one window.
type WindowSummary struct {
	WindowID            string   `json:"windowId"`
	Population          string   `json:"population"`
	Total               uint32   `json:"total"`
	Eligible            uint32   `json:"eligible"`
	Pass                uint32   `json:"pass"`
	Fail                uint32   `json:"fail"`
	Abstain             uint32   `json:"abstain"`
	Missing             uint32   `json:"missing"`
	Excluded            uint32   `json:"excluded"`
	Incomplete          uint32   `json:"incomplete"`
	Late                uint32   `json:"late"`
	DeduplicatedDropped uint32   `json:"deduplicatedDropped"`
	ReceiptDigests      []Digest `json:"receiptDigests"`
}

// DiscrepancyRequest carries two candidate disjoint outcome windows and exact
// scope/objective metadata.
type DiscrepancyRequest struct {
	Audience            Audience
	ObjectiveRef        Ref
	AdmittedObjective   bool
	Topic               string
	TriggerRef          Ref
	TriggerKind         QuestionTriggerKind
	Dependencies        []Ref
	ResolutionMethod    string
	NextReviewCondition string
	EstimatedCost       uint64
	RecursionDepth      uint32
	SourceUncertain     bool
	SourceIDs           []string
	LabelRefs           []string
	WindowA             OutcomeWindowInput
	WindowB             OutcomeWindowInput
}

// DiscrepancyResult reports the deterministic Fari 5 evaluation and any
// created/reopened question or emitted wake.
type DiscrepancyResult struct {
	Alert              bool           `json:"alert"`
	Abstained          bool           `json:"abstained"`
	InsufficientSample bool           `json:"insufficientSample"`
	DuplicateCoalesced bool           `json:"duplicateCoalesced"`
	SelfTriggerBlocked bool           `json:"selfTriggerBlocked"`
	Created            bool           `json:"created"`
	Reopened           bool           `json:"reopened"`
	WakeEmitted        bool           `json:"wakeEmitted"`
	WakeCoalesced      bool           `json:"wakeCoalesced"`
	DedupKey           string         `json:"dedupKey,omitempty"`
	WindowA            WindowSummary  `json:"windowA"`
	WindowB            WindowSummary  `json:"windowB"`
	Question           *Question      `json:"question,omitempty"`
	Diagnostic         DiagnosticCode `json:"diagnostic,omitempty"`
	Reason             string         `json:"reason,omitempty"`
}

// QuestionRequest records a non-discrepancy question (e.g. verified evidence,
// explicit operator direction, or bounded due condition) through the exact same
// Fari 5 trigger/scope/cooldown/dedup/anti-self-trigger/budget gate.
type QuestionRequest struct {
	Audience            Audience
	ObjectiveRef        Ref
	AdmittedObjective   bool
	Topic               string
	TriggerRef          Ref
	TriggerKind         QuestionTriggerKind
	Dependencies        []Ref
	ResolutionMethod    string
	NextReviewCondition string
	EstimatedCost       uint64
	RecursionDepth      uint32
	SourceUncertain     bool
	SourceIDs           []string
	LabelRefs           []string
	EvidenceDigests     []Digest
}

// ProposeRequest runs the optional scripted Proposer (or validates an explicit
// ManualProposal) for an open question.
type ProposeRequest struct {
	Audience                   Audience
	Reading                    Reading
	QuestionID                 string
	ManualProposal             *Proposal
	PermittedEvidenceRefs      []Ref
	SourceIDs                  []string
	LabelRefs                  []string
	ClaimsAuthority            bool
	ContainsForecastAsEvidence bool
	RequestsAutoEnroll         bool
	RequestsBudgetPurchase     bool
	RequestsSelfWake           bool
	IsSelfVerified             bool
}

// ProposalResult reports the recorded untrusted proposal disposition.
// Proposals never increase evidence, trigger reflection, or execute effects.
type ProposalResult struct {
	Admitted           bool                `json:"admitted"`
	Abstained          bool                `json:"abstained"`
	DuplicateCoalesced bool                `json:"duplicateCoalesced"`
	Disposition        ProposalDisposition `json:"disposition"`
	Record             *ProposalRecord     `json:"record,omitempty"`
	Diagnostic         DiagnosticCode      `json:"diagnostic,omitempty"`
	Reason             string              `json:"reason,omitempty"`
}

// ResolveRequest resolves or dismisses an open question using independently
// verified evidence or explicit operator direction (never a hypothesis).
type ResolveRequest struct {
	Audience         Audience
	QuestionID       string
	Dismiss          bool
	ExplicitOperator bool
	EvidenceOrigin   ProvenanceOrigin
	ResolutionRef    *Ref
	ResolutionNote   string
	SourceIDs        []string
	LabelRefs        []string
}

func diagToError(diag, reason string) error {
	code := DiagnosticCode(diag)
	if !code.Valid() {
		code = DiagUnavailable
	}
	switch code {
	case DiagUnavailable:
		if reason == "unavailable" {
			return NewNotVisibleError()
		}
		return NewError(code, reason, ErrUnavailable)
	case DiagOutcomeUncertain:
		return NewError(code, reason, ErrOutcomeUncertain)
	case DiagBudgetExceeded:
		return NewError(code, reason, ErrBudgetExceeded)
	case DiagConflict:
		return NewError(code, reason, ErrConflict)
	case DiagCorrupt:
		return NewError(code, reason, ErrCorrupt)
	default:
		return NewError(code, reason, ErrInvalid)
	}
}

func (e *ReflectionEngine) checkScopeAndRevocations(ctx context.Context, aud Audience, refs []Ref, sourceIDs, extraRecordIDs, labelRefs []string, pairs []SourceRecordRef) (bool, bool, error) {
	if err := ctx.Err(); err != nil {
		return false, false, NewError(DiagUnavailable, "reflection cancelled", err)
	}
	if err := aud.Validate(); err != nil || !aud.Equal(e.audience) {
		return false, false, NewNotVisibleError()
	}
	for _, r := range refs {
		if r.ScopeRef != e.partition {
			return false, false, NewNotVisibleError()
		}
	}
	if e.revUnc != nil {
		unc, err := e.revUnc(ctx, aud)
		if err != nil || unc {
			return false, true, nil
		}
	}
	if e.revocations == nil {
		return false, false, nil
	}
	recs, err := e.revocations.ListRevocations(ctx, e.audience.SubjectID(), e.partition)
	if err != nil {
		return false, true, nil
	}
	subj := e.audience.SubjectID()
	for _, rev := range recs {
		if rev.AppliesTo(subj, e.partition, "", "", labelRefs) {
			return true, false, nil
		}
		for _, sid := range sourceIDs {
			if rev.AppliesTo(subj, e.partition, sid, "", labelRefs) {
				return true, false, nil
			}
		}
		for _, r := range refs {
			if rev.AppliesTo(subj, e.partition, "", r.ID, labelRefs) {
				return true, false, nil
			}
		}
		for _, rid := range extraRecordIDs {
			if rev.AppliesTo(subj, e.partition, "", rid, labelRefs) {
				return true, false, nil
			}
		}
		for _, p := range pairs {
			if rev.AppliesTo(subj, e.partition, p.SourceID, p.RecordID, labelRefs) {
				return true, false, nil
			}
		}
		if rev.SourceID != "" && rev.RecordID != "" {
			for _, sid := range sourceIDs {
				if sid != rev.SourceID {
					continue
				}
				for _, r := range refs {
					if rev.AppliesTo(subj, e.partition, sid, r.ID, labelRefs) {
						return true, false, nil
					}
				}
				for _, rid := range extraRecordIDs {
					if rev.AppliesTo(subj, e.partition, sid, rid, labelRefs) {
						return true, false, nil
					}
				}
			}
		}
	}
	return false, false, nil
}

func (e *ReflectionEngine) checkReadingWatermark(ctx context.Context, want string) error {
	if e.revocations == nil {
		return nil
	}
	wm, err := e.revocations.RevocationWatermark(ctx, e.audience.SubjectID(), e.partition)
	if err != nil {
		return NewError(DiagOutcomeUncertain, "revocation watermark unavailable", ErrOutcomeUncertain)
	}
	if wm != want {
		return NewError(DiagPinChanged, "reading revocation watermark drifted", ErrRevoked)
	}
	return nil
}

func summarizeWindow(w OutcomeWindowInput, aud Audience, policyPop string, now time.Time) (WindowSummary, map[string]struct{}, bool, bool, error) {
	if err := firstErr(validateID("window.id", w.WindowID), validateLabel("window.population", w.Population)); err != nil {
		return WindowSummary{}, nil, false, false, err
	}
	if len(w.Receipts) > MaxListItems {
		return WindowSummary{}, nil, false, false, NewError(DiagBudgetExceeded, "window receipt count exceeds limit", ErrBudgetExceeded)
	}
	sum := WindowSummary{WindowID: w.WindowID, Population: w.Population, ReceiptDigests: []Digest{}}
	seen := make(map[string]Digest, len(w.Receipts))
	keys := make(map[string]struct{}, len(w.Receipts))
	popMatch := w.Population == policyPop
	allTerminal := true

	// Sort receipts by dedup key for order-independent validation.
	sorted := slices.Clone(w.Receipts)
	sort.SliceStable(sorted, func(i, j int) bool {
		return compareDedupKeys(sorted[i].DedupKey, sorted[j].DedupKey) < 0
	})
	for _, rec := range sorted {
		if err := rec.Validate(); err != nil {
			return WindowSummary{}, nil, false, false, err
		}
		if rec.Revoked {
			return WindowSummary{}, nil, false, false, NewNotVisibleError()
		}
		if rec.EvidenceRef.ScopeRef == "" || !refVisibleToAudience(rec.EvidenceRef.ScopeRef, aud) {
			return WindowSummary{}, nil, false, false, NewNotVisibleError()
		}
		if rec.ExpiresAt != nil && !now.Before(rec.ExpiresAt.UTC()) {
			return WindowSummary{}, nil, false, false, NewError(DiagPinChanged, "outcome receipt expired", ErrConflict)
		}
		if rec.ClaimedPermission != "" && rec.ClaimedPermission != PermissionRecheckRequired {
			return WindowSummary{}, nil, false, false, NewError(DiagIncompatible, "outcome receipt claims unauthorized permission", ErrInvalid)
		}
		if rec.AuthoritySignalKind != "" {
			sigDec, serr := capabilitypolicy.TryClassifyAuthoritySignal(clampPolicyStr(rec.AuthoritySignalKind, 32))
			if serr != nil || !sigDec.BecomesVerifiedOutcome {
				return WindowSummary{}, nil, false, false, NewError(DiagIncompatible, "non-outcome authority signal rejected", ErrInvalid)
			}
		}
		if rec.AssignmentContextMatch != nil && !*rec.AssignmentContextMatch {
			return WindowSummary{}, nil, false, false, NewError(DiagIncompatible, "outcome receipt assignmentContextMatch is false", ErrInvalid)
		}
		if rec.Key.Population != policyPop || rec.Key.Population != w.Population {
			popMatch = false
		}
		dig, err := DomainDigest("sui.outcome-receipt/v1", 1, rec)
		if err != nil {
			return WindowSummary{}, nil, false, false, err
		}
		dk := rec.DedupKey.String()
		if prev, dup := seen[dk]; dup {
			if prev != dig {
				return WindowSummary{}, nil, false, false, NewError(DiagConflict, "conflicting duplicate outcome receipt for dedupKey", ErrConflict)
			}
			sum.DeduplicatedDropped++
			continue
		}
		seen[dk] = dig
		keys[dk] = struct{}{}
		sum.ReceiptDigests = append(sum.ReceiptDigests, dig)
		oc, err := reflectionpolicy.TryClassifyOutcome(clampPolicyStr(string(rec.Disposition), 32))
		if err != nil || !oc.Valid {
			return WindowSummary{}, nil, false, false, NewError(DiagIncompatible, fmt.Sprintf("unknown outcome disposition %q", rec.Disposition), ErrInvalid)
		}
		if !oc.Terminal {
			allTerminal = false
		}
		sum.Total++
		switch rec.Disposition {
		case DispositionPass:
			sum.Pass++
			sum.Eligible++
		case DispositionFail:
			sum.Fail++
			sum.Eligible++
		case DispositionAbstain:
			sum.Abstain++
			sum.Eligible++
		case DispositionMissing:
			sum.Missing++
		case DispositionExcluded:
			sum.Excluded++
		case DispositionIncomplete:
			sum.Incomplete++
		case DispositionLate:
			sum.Late++
		}
	}
	slices.Sort(sum.ReceiptDigests)
	return sum, keys, popMatch, allTerminal, nil
}

// EvaluateDiscrepancy evaluates two disjoint terminal outcome windows against
// the frozen ReflectionPolicy via Fari 5 (Experiment D, C15).
func (e *ReflectionEngine) EvaluateDiscrepancy(ctx context.Context, req DiscrepancyRequest) (DiscrepancyResult, error) {
	if e == nil {
		return DiscrepancyResult{}, NewError(DiagUnavailable, "nil reflection engine", ErrUnavailable)
	}
	bdec, err := reflectionpolicy.TryEvaluateBounds(e.policy.toFariInput(e.flags.Reflection))
	if err != nil {
		return DiscrepancyResult{}, NewError(DiagIncompatible, err.Error(), ErrInvalid)
	}
	if !bdec.Enabled {
		return DiscrepancyResult{Abstained: true, Diagnostic: DiagnosticCode(bdec.Diagnostic), Reason: bdec.Reason}, diagToError(bdec.Diagnostic, bdec.Reason)
	}
	if req.TriggerKind == "" {
		req.TriggerKind = TriggerDiscrepancyWindow
	}
	// Block self-generated or invalid triggers even before reading outcome windows.
	if tc, terr := reflectionpolicy.TryClassifyTrigger(clampPolicyStr(string(req.TriggerKind), 32)); terr != nil {
		return DiscrepancyResult{}, NewError(DiagIncompatible, terr.Error(), ErrInvalid)
	} else if tc.Tag == "TriggerSelfGenerated" {
		return DiscrepancyResult{SelfTriggerBlocked: true, Diagnostic: DiagIncompatible, Reason: "self-generated trigger blocked"}, NewError(DiagIncompatible, "self-generated trigger blocked", ErrInvalid)
	} else if tc.Tag != "TriggerAllowed" {
		return DiscrepancyResult{Diagnostic: DiagIncompatible, Reason: "unsupported trigger kind"}, NewError(DiagIncompatible, "unsupported trigger kind", ErrInvalid)
	}
	if len(req.WindowA.Receipts) > MaxListItems || len(req.WindowB.Receipts) > MaxListItems {
		return DiscrepancyResult{}, NewError(DiagBudgetExceeded, "window receipt count exceeds limit", ErrBudgetExceeded)
	}
	collectWin := func(rs []OutcomeReceipt) ([]string, []string, []SourceRecordRef) {
		var srcs, evs []string
		var ps []SourceRecordRef
		for _, r := range rs {
			if r.SourceID != "" {
				srcs = append(srcs, r.SourceID)
			}
			if r.EvidenceRef.ID != "" {
				evs = append(evs, r.EvidenceRef.ID)
			}
			if r.SourceID != "" && r.EvidenceRef.ID != "" {
				ps = append(ps, SourceRecordRef{SourceID: r.SourceID, RecordID: r.EvidenceRef.ID})
			}
		}
		return srcs, evs, ps
	}
	srcA, evA, pairA := collectWin(req.WindowA.Receipts)
	srcB, evB, pairB := collectWin(req.WindowB.Receipts)
	srcIDs, err := mergeBoundedIDs("discrepancy.sourceIds", req.SourceIDs, srcA, srcB)
	if err != nil {
		return DiscrepancyResult{}, err
	}
	recEvIDs, err := mergeBoundedIDs("discrepancy.evidenceRecordIds", evA, evB)
	if err != nil {
		return DiscrepancyResult{}, err
	}
	labelRefs, err := mergeBoundedIDs("discrepancy.labelRefs", req.LabelRefs)
	if err != nil {
		return DiscrepancyResult{}, err
	}
	pairs, err := mergeBoundedSourceRecordRefs("discrepancy.sourceRecordRefs", pairA, pairB)
	if err != nil {
		return DiscrepancyResult{}, err
	}
	allRefs := slices.Concat([]Ref{req.ObjectiveRef, req.TriggerRef}, req.Dependencies)
	revoked, revUnc, err := e.checkScopeAndRevocations(ctx, req.Audience, allRefs, srcIDs, recEvIDs, labelRefs, pairs)
	if err != nil {
		return DiscrepancyResult{}, err
	}
	if revoked {
		return DiscrepancyResult{}, NewNotVisibleError()
	}
	if revUnc || req.SourceUncertain {
		return DiscrepancyResult{}, NewError(DiagOutcomeUncertain, "revocation or source state uncertain", ErrOutcomeUncertain)
	}

	now := e.clock().UTC()
	sumA, keysA, popA, termA, err := summarizeWindow(req.WindowA, e.audience, e.policy.Population, now)
	if err != nil {
		return DiscrepancyResult{}, err
	}
	sumB, keysB, popB, termB, err := summarizeWindow(req.WindowB, e.audience, e.policy.Population, now)
	if err != nil {
		return DiscrepancyResult{}, err
	}
	disjoint := req.WindowA.WindowID != req.WindowB.WindowID
	if disjoint {
		for k := range keysA {
			if _, overlap := keysB[k]; overlap {
				disjoint = false
				break
			}
		}
	}
	consistent := sumA.Eligible == sumA.Pass+sumA.Fail+sumA.Abstain &&
		sumB.Eligible == sumB.Pass+sumB.Fail+sumB.Abstain &&
		sumA.Total == sumA.Eligible+sumA.Missing+sumA.Excluded+sumA.Incomplete+sumA.Late &&
		sumB.Total == sumB.Eligible+sumB.Missing+sumB.Excluded+sumB.Incomplete+sumB.Late

	ddec, err := reflectionpolicy.TryEvaluateDiscrepancy(reflectionpolicy.DiscrepancyInput{
		BoundsEnabled:        bdec.Enabled,
		Disjoint:             disjoint,
		AllTerminal:          termA && termB,
		AllOwnerDeduplicated: true,
		PopulationMatches:    popA && popB,
		CountsConsistent:     consistent,
		WindowSize:           e.policy.WindowSize,
		MinEligible:          e.policy.MinEligiblePerWindow,
		MinFailures:          e.policy.MinFailuresPerWindow,
		W1Total:              sumA.Total,
		W1Eligible:           sumA.Eligible,
		W1Failures:           sumA.Fail,
		W2Total:              sumB.Total,
		W2Eligible:           sumB.Eligible,
		W2Failures:           sumB.Fail,
	})
	if err != nil {
		return DiscrepancyResult{}, NewError(DiagIncompatible, err.Error(), ErrInvalid)
	}
	res := DiscrepancyResult{
		Alert:              ddec.Alert,
		Abstained:          ddec.Abstain,
		InsufficientSample: ddec.InsufficientSample,
		WindowA:            sumA,
		WindowB:            sumB,
		Diagnostic:         DiagnosticCode(ddec.Diagnostic),
		Reason:             ddec.Reason,
	}
	if !ddec.Alert {
		if ddec.Diagnostic == string(DiagCorrupt) {
			return res, diagToError(ddec.Diagnostic, ddec.Reason)
		}
		return res, nil
	}
	evDigests := slices.Concat(sumA.ReceiptDigests, sumB.ReceiptDigests)
	qRes, qErr := e.admitQuestion(ctx, QuestionRequest{
		Audience:            req.Audience,
		ObjectiveRef:        req.ObjectiveRef,
		AdmittedObjective:   req.AdmittedObjective,
		Topic:               req.Topic,
		TriggerRef:          req.TriggerRef,
		TriggerKind:         req.TriggerKind,
		Dependencies:        req.Dependencies,
		ResolutionMethod:    req.ResolutionMethod,
		NextReviewCondition: req.NextReviewCondition,
		EstimatedCost:       req.EstimatedCost,
		RecursionDepth:      req.RecursionDepth,
		SourceUncertain:     req.SourceUncertain,
		SourceIDs:           srcIDs,
		LabelRefs:           labelRefs,
		EvidenceDigests:     evDigests,
	}, recEvIDs, pairs)
	if qErr != nil && !qRes.Created && !qRes.Reopened && errors.Is(qErr, ErrUnavailable) {
		return DiscrepancyResult{}, qErr
	}
	qRes.Alert = true
	qRes.WindowA = sumA
	qRes.WindowB = sumB
	return qRes, qErr
}

// RecordQuestion evaluates and records one scoped question through the compiled
// Fari 5 trigger/scope/relevance/cooldown/dedup/anti-self-trigger/budget gate.
func (e *ReflectionEngine) RecordQuestion(ctx context.Context, req QuestionRequest) (DiscrepancyResult, error) {
	if e == nil {
		return DiscrepancyResult{}, NewError(DiagUnavailable, "nil reflection engine", ErrUnavailable)
	}
	return e.admitQuestion(ctx, req, nil, nil)
}

func (e *ReflectionEngine) admitQuestion(ctx context.Context, req QuestionRequest, extraRecordIDs []string, pairs []SourceRecordRef) (DiscrepancyResult, error) {
	bdec, err := reflectionpolicy.TryEvaluateBounds(e.policy.toFariInput(e.flags.Reflection))
	if err != nil {
		return DiscrepancyResult{}, NewError(DiagIncompatible, err.Error(), ErrInvalid)
	}
	if !bdec.Enabled {
		return DiscrepancyResult{Abstained: true, Diagnostic: DiagnosticCode(bdec.Diagnostic), Reason: bdec.Reason}, diagToError(bdec.Diagnostic, bdec.Reason)
	}
	if err := req.Audience.Validate(); err != nil || !req.Audience.Equal(e.audience) {
		return DiscrepancyResult{}, NewNotVisibleError()
	}
	inSources, err := mergeBoundedIDs("question.sourceIds", req.SourceIDs)
	if err != nil {
		return DiscrepancyResult{}, err
	}
	inRecIDs, err := mergeBoundedIDs("question.evidenceRecordIds", extraRecordIDs)
	if err != nil {
		return DiscrepancyResult{}, err
	}
	inLabels, err := mergeBoundedIDs("question.labelRefs", req.LabelRefs)
	if err != nil {
		return DiscrepancyResult{}, err
	}
	inPairs, err := mergeBoundedSourceRecordRefs("question.sourceRecordRefs", pairs)
	if err != nil {
		return DiscrepancyResult{}, err
	}
	allRefs := slices.Concat([]Ref{req.ObjectiveRef, req.TriggerRef}, req.Dependencies)
	dedupKey, err := ComputeQuestionDedupKey(req.Audience, req.ObjectiveRef, req.TriggerRef, req.Dependencies, e.policy.Revision)
	if err != nil {
		return DiscrepancyResult{}, err
	}
	var evDig Digest
	if len(req.EvidenceDigests) > 0 {
		evDig, err = computeEvidenceSetDigest(req.EvidenceDigests)
		if err != nil {
			return DiscrepancyResult{}, err
		}
	}

	// Check scope and revocations (merged with any persisted provenance on duplicate/reopen)
	// under the journal lock right before commit (no TOCTOU, no omission bypass).
	e.journal.mu.Lock()
	now := e.clock().UTC()
	e.journal.rollWindowLocked(now, e.policy.CostWindow)
	existingID, isDup := e.journal.byDedupKey[dedupKey]
	existingOpen := false
	checkSources, checkRecIDs, checkLabels, checkPairs := inSources, inRecIDs, inLabels, inPairs
	if isDup {
		existing := e.journal.questions[existingID]
		existingOpen = existing.Question.Status == QuestionStatusOpen
		checkSources, err = mergeBoundedIDs("question.sourceIds", existing.SourceIDs, inSources)
		if err == nil {
			checkRecIDs, err = mergeBoundedIDs("question.evidenceRecordIds", existing.EvidenceRecordIDs, inRecIDs)
		}
		if err == nil {
			checkLabels, err = mergeBoundedIDs("question.labelRefs", existing.LabelRefs, inLabels)
		}
		if err == nil {
			checkPairs, err = mergeBoundedSourceRecordRefs("question.sourceRecordRefs", existing.SourceRecordRefs, inPairs)
		}
		if err != nil {
			e.journal.mu.Unlock()
			return DiscrepancyResult{}, err
		}
	}
	revRecIDs := checkRecIDs
	if isDup {
		revRecIDs = slices.Concat(checkRecIDs, []string{existingID})
	}
	revoked, revUnc, err := e.checkScopeAndRevocations(ctx, req.Audience, allRefs, checkSources, revRecIDs, checkLabels, checkPairs)
	if err != nil {
		e.journal.mu.Unlock()
		return DiscrepancyResult{}, err
	}
	dupEv := false
	if evDig != "" {
		_, dupEv = e.journal.evidenceDigests[evDig]
	}
	// verified_evidence may reopen a closed question only with new attributable evidence.
	if req.TriggerKind == TriggerVerifiedEvidence && isDup && !existingOpen && evDig == "" {
		dupEv = true
	}
	cooldownActive := e.journal.lastTriggerAt != nil && now.Before(e.journal.lastTriggerAt.Add(e.policy.Cooldown))
	gdec, ferr := reflectionpolicy.TryEvaluateTriggerGate(reflectionpolicy.TriggerGateInput{
		BoundsEnabled:        bdec.Enabled,
		TriggerKind:          clampPolicyStr(string(req.TriggerKind), 32),
		ScopeExactMatch:      req.Audience.Equal(e.audience),
		HasBlankScopeField:   req.Audience.Validate() != nil,
		HasAdmittedObjective: req.AdmittedObjective,
		Revoked:              revoked,
		RevocationUncertain:  revUnc,
		SourceUncertain:      req.SourceUncertain,
		IsDuplicate:          isDup,
		ExistingOpen:         existingOpen,
		IsDuplicateEvidence:  dupEv,
		CooldownActive:       cooldownActive,
		RecursionDepth:       req.RecursionDepth,
		MaxRecursionDepth:    e.policy.MaxRecursionDepth,
		OpenQuestions:        e.journal.openCountLocked(),
		MaxOpenQuestions:     e.policy.MaxOpenQuestions,
		JournalEntries:       uint32(len(e.journal.entries)),
		MaxJournalEntries:    e.policy.MaxJournalEntries,
		WindowCostSpent:      e.journal.windowCostSpent,
		EstimatedCost:        req.EstimatedCost,
		MaxWindowCost:        e.policy.MaxWindowCost,
	})
	if ferr != nil {
		e.journal.mu.Unlock()
		return DiscrepancyResult{}, NewError(DiagIncompatible, ferr.Error(), ErrInvalid)
	}
	if !gdec.Admit {
		e.journal.mu.Unlock()
		res := DiscrepancyResult{
			Abstained:          gdec.Abstain,
			DuplicateCoalesced: gdec.CoalesceDuplicate,
			SelfTriggerBlocked: gdec.SelfTriggerBlocked,
			DedupKey:           dedupKey,
			Diagnostic:         DiagnosticCode(gdec.Diagnostic),
			Reason:             gdec.Reason,
		}
		if gdec.CoalesceDuplicate {
			return res, nil
		}
		if gdec.Diagnostic != "" {
			return res, diagToError(gdec.Diagnostic, gdec.Reason)
		}
		return res, nil
	}

	var estCost *Decimal
	if req.EstimatedCost > 0 && req.EstimatedCost <= (1<<53)-1 {
		c := Decimal{Value: int64(req.EstimatedCost), Scale: 0, Unit: "units"}
		estCost = &c
	}
	var saved Question
	reopened := false
	if gdec.Reopen {
		qr := e.journal.questions[existingID].Clone()
		if qr.ReopenCount == math.MaxUint64 {
			e.journal.mu.Unlock()
			return DiscrepancyResult{}, NewError(DiagBudgetExceeded, "reopen count overflow", ErrBudgetExceeded)
		}
		qr.Question.Status = QuestionStatusOpen
		qr.UpdatedAt = now
		qr.ReopenCount++
		qr.TriggerKind = req.TriggerKind
		qr.SourceIDs = checkSources
		qr.EvidenceRecordIDs = checkRecIDs
		qr.LabelRefs = checkLabels
		qr.SourceRecordRefs = checkPairs
		qr.ResolvedAt = nil
		qr.ResolutionRef = nil
		qr.ResolutionNote = ""
		if evDig != "" {
			var herr error
			qr.EvidenceSetDigests, herr = appendBoundedDigest("questionRecord.evidenceSetDigests", qr.EvidenceSetDigests, evDig)
			if herr != nil {
				e.journal.mu.Unlock()
				return DiscrepancyResult{}, herr
			}
			qr.EvidenceSetDigest = evDig
		}
		if verr := qr.Validate(); verr != nil {
			e.journal.mu.Unlock()
			return DiscrepancyResult{}, verr
		}
		if evDig != "" {
			e.journal.evidenceDigests[evDig] = qr.Question.ID
		}
		e.journal.questions[existingID] = qr
		e.journal.appendEntryLocked(QuestionJournalEntry{
			Kind: "question_reopened", QuestionID: qr.Question.ID, DedupKey: dedupKey,
			EvidenceSetDigest: evDig, Status: QuestionStatusOpen, RecordedAt: now,
		})
		saved = qr.Question.Clone()
		reopened = true
	} else {
		idDig, derr := DomainDigest(DomainQuestionID, 1, []string{dedupKey, e.partition})
		if derr != nil {
			e.journal.mu.Unlock()
			return DiscrepancyResult{}, derr
		}
		q := Question{
			Schema: SchemaVersion, ID: "q-" + idDig.Hex()[:24], Audience: e.audience,
			ObjectiveRef: req.ObjectiveRef, Topic: req.Topic, TriggerRef: req.TriggerRef,
			Dependencies: normalizeRefs(req.Dependencies), EstimatedCost: estCost,
			ResolutionMethod: req.ResolutionMethod, NextReviewCondition: req.NextReviewCondition,
			Status: QuestionStatusOpen, DedupKey: dedupKey,
		}
		var evHist []Digest
		if evDig != "" {
			evHist = []Digest{evDig}
		}
		qr := QuestionRecord{
			Question: q, PolicyRevision: e.policy.Revision, TriggerKind: req.TriggerKind,
			EvidenceSetDigest: evDig, EvidenceSetDigests: evHist, SourceIDs: inSources,
			EvidenceRecordIDs: inRecIDs, LabelRefs: inLabels, SourceRecordRefs: inPairs,
			CreatedAt: now, UpdatedAt: now,
		}
		if verr := qr.Validate(); verr != nil {
			e.journal.mu.Unlock()
			return DiscrepancyResult{}, verr
		}
		e.journal.questions[q.ID] = qr
		e.journal.byDedupKey[dedupKey] = q.ID
		if evDig != "" {
			e.journal.evidenceDigests[evDig] = q.ID
		}
		e.journal.appendEntryLocked(QuestionJournalEntry{
			Kind: "question_opened", QuestionID: q.ID, DedupKey: dedupKey,
			EvidenceSetDigest: evDig, Status: QuestionStatusOpen, RecordedAt: now,
		})
		saved = q.Clone()
	}
	tCopy := now
	e.journal.lastTriggerAt = &tCopy
	e.journal.windowCostSpent += req.EstimatedCost
	e.journal.mu.Unlock()

	res := DiscrepancyResult{
		Created:  !reopened,
		Reopened: reopened,
		DedupKey: dedupKey,
		Question: &saved,
		Reason:   gdec.Reason,
	}
	if e.wake != nil {
		emitted, coalesced, werr := e.emitWake(ctx, req.Audience, saved.ID, "admitted_question:"+saved.ID, now)
		res.WakeEmitted = emitted
		res.WakeCoalesced = coalesced
		if werr != nil {
			return res, werr
		}
	}
	return res, nil
}

// RetryWake safely retries emitting a wake request for an existing open
// question using its persisted revocation provenance, stored TriggerKind, and
// current reopen generation wake key, without creating a new question, spoofing
// trigger class, or duplicating evidence.
func (e *ReflectionEngine) RetryWake(ctx context.Context, audience Audience, dedupKey, reason string) (bool, bool, error) {
	if e == nil {
		return false, false, NewError(DiagUnavailable, "nil reflection engine", ErrUnavailable)
	}
	if !audience.Equal(e.audience) {
		return false, false, NewNotVisibleError()
	}
	if e.wake == nil {
		return false, false, NewError(DiagUnavailable, "no wake sink configured", ErrUnavailable)
	}
	e.journal.mu.Lock()
	qid, ok := e.journal.byDedupKey[dedupKey]
	e.journal.mu.Unlock()
	if !ok {
		return false, false, NewNotVisibleError()
	}
	return e.emitWake(ctx, audience, qid, reason, e.clock().UTC())
}

func (e *ReflectionEngine) emitWake(ctx context.Context, audience Audience, questionID, reason string, now time.Time) (bool, bool, error) {
	bdec, err := reflectionpolicy.TryEvaluateBounds(e.policy.toFariInput(e.flags.Reflection))
	if err != nil || !bdec.Enabled {
		return false, false, NewError(DiagUnavailable, "reflection disabled or bounds missing", ErrUnavailable)
	}
	nowUTC := now.UTC()
	e.journal.mu.Lock()
	qr, ok := e.journal.questions[questionID]
	if !ok || qr.Question.Status != QuestionStatusOpen {
		e.journal.mu.Unlock()
		return false, false, NewNotVisibleError()
	}
	wakeKey := questionWakeKey(qr.Question.DedupKey, qr.ReopenCount)
	refs := slices.Concat([]Ref{qr.Question.ObjectiveRef, qr.Question.TriggerRef}, qr.Question.Dependencies)
	recIDs := slices.Concat(qr.EvidenceRecordIDs, []string{qr.Question.ID})
	revoked, revUnc, err := e.checkScopeAndRevocations(ctx, audience, refs, qr.SourceIDs, recIDs, qr.LabelRefs, qr.SourceRecordRefs)
	if err != nil {
		e.journal.mu.Unlock()
		return false, false, err
	}
	e.journal.rollWindowLocked(nowUTC, e.policy.CostWindow)
	_, dupWake := e.journal.emittedWakes[wakeKey]
	if !revoked && !revUnc && !dupWake {
		if _, busy := e.journal.inFlightWakes[wakeKey]; busy {
			e.journal.mu.Unlock()
			return false, false, NewError(DiagOutcomeUncertain, "wake already in flight", ErrConflict)
		}
	}
	inFlight := uint32(len(e.journal.inFlightWakes))
	effectiveWakes := e.journal.wakesInWindow
	if effectiveWakes <= math.MaxUint32-inFlight {
		effectiveWakes += inFlight
	} else {
		effectiveWakes = math.MaxUint32
	}
	cdActive := e.journal.lastWakeAt != nil && nowUTC.Before(e.journal.lastWakeAt.Add(e.policy.Cooldown))
	if !cdActive {
		for _, heldAt := range e.journal.inFlightWakes {
			if nowUTC.Before(heldAt.Add(e.policy.Cooldown)) {
				cdActive = true
				break
			}
		}
	}
	wdec, ferr := reflectionpolicy.TryEvaluateWake(reflectionpolicy.WakeGateInput{
		BoundsEnabled:       bdec.Enabled,
		SubjectExactMatch:   audience.SubjectID().Equal(e.audience.SubjectID()),
		TriggerKind:         clampPolicyStr(string(qr.TriggerKind), 32),
		Revoked:             revoked,
		Uncertain:           revUnc,
		IsDuplicateDedupKey: dupWake,
		CooldownActive:      cdActive,
		WakesInWindow:       effectiveWakes,
		MaxWakesPerWindow:   e.policy.MaxWakesPerWindow,
	})
	if ferr != nil {
		e.journal.mu.Unlock()
		return false, false, NewError(DiagIncompatible, ferr.Error(), ErrInvalid)
	}
	if wdec.Coalesce {
		e.journal.mu.Unlock()
		return false, true, nil
	}
	if !wdec.Emit {
		e.journal.mu.Unlock()
		return false, false, diagToError(wdec.Diagnostic, wdec.Reason)
	}
	// Atomically reserve key, quota slot, and cooldown timestamp; released on failure/panic.
	e.journal.inFlightWakes[wakeKey] = nowUTC
	e.journal.mu.Unlock()

	recorded := false
	defer func() {
		if !recorded {
			e.journal.mu.Lock()
			delete(e.journal.inFlightWakes, wakeKey)
			e.journal.mu.Unlock()
		}
	}()
	if err := e.wake.RequestWake(ctx, e.audience.SubjectID(), wakeKey, reason); err != nil {
		return false, false, err
	}
	// Record wake key ONLY after RequestWake succeeds so failed deliveries may retry.
	e.journal.mu.Lock()
	delete(e.journal.inFlightWakes, wakeKey)
	if _, already := e.journal.emittedWakes[wakeKey]; !already {
		e.journal.emittedWakes[wakeKey] = struct{}{}
		if e.journal.lastWakeAt == nil || nowUTC.After(*e.journal.lastWakeAt) {
			tCopy := nowUTC
			e.journal.lastWakeAt = &tCopy
		}
		if e.journal.wakesInWindow < math.MaxUint32 {
			e.journal.wakesInWindow++
		}
	}
	recorded = true
	e.journal.mu.Unlock()
	return true, false, nil
}

// ProposeForQuestion obtains an optional untrusted Proposal (via the configured
// Proposer or ManualProposal) for an open question and admits it strictly as a
// hypothesized disposition through Fari 5. Never converts a forecast into
// evidence, triggers reflection, emits a wake, or executes effects.
func (e *ReflectionEngine) ProposeForQuestion(ctx context.Context, req ProposeRequest) (ProposalResult, error) {
	if e == nil {
		return ProposalResult{}, NewError(DiagUnavailable, "nil reflection engine", ErrUnavailable)
	}
	bdec, err := reflectionpolicy.TryEvaluateBounds(e.policy.toFariInput(e.flags.Reflection))
	if err != nil {
		return ProposalResult{}, NewError(DiagIncompatible, err.Error(), ErrInvalid)
	}
	if !bdec.Enabled {
		return ProposalResult{Disposition: DispositionRejected, Diagnostic: DiagnosticCode(bdec.Diagnostic), Reason: bdec.Reason}, diagToError(bdec.Diagnostic, bdec.Reason)
	}
	now := e.clock().UTC()
	if !req.Audience.Equal(e.audience) || !req.Reading.Binding.Audience.Equal(e.audience) {
		return ProposalResult{}, NewNotVisibleError()
	}
	if err := req.Reading.Validate(); err != nil {
		return ProposalResult{}, err
	}
	if req.Reading.Binding.ValidUntil.IsZero() || !now.Before(req.Reading.Binding.ValidUntil.UTC()) {
		return ProposalResult{}, NewError(DiagPinChanged, "reading binding expired", ErrConflict)
	}
	reqSources, err := mergeBoundedIDs("proposal.sourceIds", req.SourceIDs)
	if err != nil {
		return ProposalResult{}, err
	}
	reqLabels, err := mergeBoundedIDs("proposal.labelRefs", req.LabelRefs)
	if err != nil {
		return ProposalResult{}, err
	}
	e.journal.mu.Lock()
	qr, ok := e.journal.questions[req.QuestionID]
	if ok {
		qr = qr.Clone()
	}
	e.journal.mu.Unlock()
	if !ok {
		return ProposalResult{}, NewNotVisibleError()
	}
	preSources, err := mergeBoundedIDs("proposal.sourceIds", qr.SourceIDs, reqSources)
	if err != nil {
		return ProposalResult{}, err
	}
	preLabels, err := mergeBoundedIDs("proposal.labelRefs", qr.LabelRefs, reqLabels)
	if err != nil {
		return ProposalResult{}, err
	}
	preRecIDs := slices.Concat(qr.EvidenceRecordIDs, []string{qr.Question.ID})
	qRefs := slices.Concat([]Ref{qr.Question.ObjectiveRef, qr.Question.TriggerRef}, qr.Question.Dependencies)
	if err := e.checkReadingWatermark(ctx, req.Reading.Binding.RevocationWatermark); err != nil {
		return ProposalResult{}, err
	}
	revoked, revUnc, err := e.checkScopeAndRevocations(ctx, req.Audience, qRefs, preSources, preRecIDs, preLabels, qr.SourceRecordRefs)
	if err != nil {
		return ProposalResult{}, err
	}
	if revoked {
		return ProposalResult{}, NewNotVisibleError()
	}
	if revUnc {
		return ProposalResult{}, NewError(DiagOutcomeUncertain, "revocation state uncertain", ErrOutcomeUncertain)
	}
	if qr.Question.Status != QuestionStatusOpen {
		return ProposalResult{Disposition: DispositionRejected, Diagnostic: DiagConflict, Reason: "question is not open"}, NewError(DiagConflict, "question is not open", ErrConflict)
	}

	var cand Proposal
	if req.ManualProposal != nil {
		cand = req.ManualProposal.Clone()
	} else {
		if e.proposer == nil {
			return ProposalResult{Abstained: true, Disposition: DispositionAbstained, Reason: "no proposer configured"}, nil
		}
		p, produced, perr := e.proposer.Propose(ctx, req.Reading.Clone(), qr.Question.Clone())
		if perr != nil {
			return ProposalResult{}, perr
		}
		if !produced {
			return ProposalResult{Abstained: true, Disposition: DispositionAbstained, Reason: "proposer abstained"}, nil
		}
		cand = p.Clone()
	}
	if err := cand.Validate(); err != nil {
		return ProposalResult{}, err
	}
	if cand.QuestionRef.ID != qr.Question.ID || cand.QuestionRef.ScopeRef != e.partition {
		return ProposalResult{}, NewNotVisibleError()
	}
	// Verify every cited evidence ref stays in scope and matches a pinned Ref (no fabrication or digest forgery).
	pinned := make(map[Ref]struct{}, len(req.PermittedEvidenceRefs)+len(qRefs))
	addPinned := func(refs []Ref) {
		for _, r := range refs {
			if r.ScopeRef == e.partition {
				pinned[r] = struct{}{}
			}
		}
	}
	addPinned(qRefs)
	for _, it := range req.Reading.Required {
		addPinned(it.EvidenceRefs)
	}
	for _, it := range req.Reading.Optional {
		addPinned(it.EvidenceRefs)
	}
	addPinned(req.PermittedEvidenceRefs)
	for _, er := range cand.EvidenceRefs {
		if er.ScopeRef != e.partition {
			return ProposalResult{}, NewNotVisibleError()
		}
		if _, hasPin := pinned[er]; !hasPin {
			return ProposalResult{Disposition: DispositionRejected, Diagnostic: DiagUnavailable, Reason: "unavailable"}, NewNotVisibleError()
		}
	}
	contentDig, err := ComputeProposalContentDigest(cand)
	if err != nil {
		return ProposalResult{}, err
	}
	hasContent := len(cand.Hypotheses)+len(cand.Questions)+len(cand.CorrectionRequests)+len(cand.ExperimentSuggestions) > 0
	lowMethod := strings.ToLower(cand.Method)
	isSelfVer := req.IsSelfVerified || strings.Contains(lowMethod, "self_verified")
	forecastEv := req.ContainsForecastAsEvidence || strings.Contains(lowMethod, "forecast")

	// Re-check expiry, watermark, and revocations under journal lock right before commit (prevents TOCTOU drift).
	e.journal.mu.Lock()
	defer e.journal.mu.Unlock()
	recNow := e.clock().UTC()
	if !recNow.Before(req.Reading.Binding.ValidUntil.UTC()) {
		return ProposalResult{}, NewError(DiagPinChanged, "reading binding expired", ErrConflict)
	}
	if err := e.checkReadingWatermark(ctx, req.Reading.Binding.RevocationWatermark); err != nil {
		return ProposalResult{}, err
	}
	qrLive, stillExists := e.journal.questions[req.QuestionID]
	stillOpen := stillExists && qrLive.Question.Status == QuestionStatusOpen
	liveSources, liveLabels := preSources, preLabels
	liveRecIDs := preRecIDs
	livePairs := qr.SourceRecordRefs
	liveQRefs := qRefs
	if stillExists {
		liveSources, err = mergeBoundedIDs("proposal.sourceIds", qrLive.SourceIDs, reqSources)
		if err != nil {
			return ProposalResult{}, err
		}
		liveLabels, err = mergeBoundedIDs("proposal.labelRefs", qrLive.LabelRefs, reqLabels)
		if err != nil {
			return ProposalResult{}, err
		}
		liveRecIDs = slices.Concat(qrLive.EvidenceRecordIDs, []string{qrLive.Question.ID})
		livePairs = qrLive.SourceRecordRefs
		liveQRefs = slices.Concat([]Ref{qrLive.Question.ObjectiveRef, qrLive.Question.TriggerRef}, qrLive.Question.Dependencies)
	}
	dupKey := req.QuestionID + "\x00" + string(contentDig)
	dupPropID, isDupContent := e.journal.proposalByKey[dupKey]
	if isDupContent {
		prev := e.journal.proposals[dupPropID]
		liveSources, err = mergeBoundedIDs("proposal.sourceIds", liveSources, prev.SourceIDs)
		if err != nil {
			return ProposalResult{}, err
		}
		liveLabels, err = mergeBoundedIDs("proposal.labelRefs", liveLabels, prev.LabelRefs)
		if err != nil {
			return ProposalResult{}, err
		}
	}
	allPropRefs := slices.Concat(liveQRefs, cand.EvidenceRefs)
	revoked2, revUnc2, err := e.checkScopeAndRevocations(ctx, req.Audience, allPropRefs, liveSources, liveRecIDs, liveLabels, livePairs)
	if err != nil {
		return ProposalResult{}, err
	}
	pdec, ferr := reflectionpolicy.TryEvaluateProposal(reflectionpolicy.ProposalInput{
		BoundsEnabled:              bdec.Enabled,
		ScopeExactMatch:            req.Audience.Equal(e.audience),
		QuestionExists:             stillExists,
		QuestionOpen:               stillOpen,
		Origin:                     clampPolicyStr(string(cand.Origin), 32),
		Revoked:                    revoked2,
		Uncertain:                  revUnc2,
		IsDuplicateContent:         isDupContent,
		ProposalsForQuestion:       e.journal.proposalCountLocked(req.QuestionID),
		MaxProposalsPerQuestion:    e.policy.MaxProposalsPerQuestion,
		JournalEntries:             uint32(len(e.journal.entries)),
		MaxJournalEntries:          e.policy.MaxJournalEntries,
		ClaimsAuthority:            req.ClaimsAuthority,
		ContainsForecastAsEvidence: forecastEv,
		RequestsAutoEnroll:         req.RequestsAutoEnroll,
		RequestsBudgetPurchase:     req.RequestsBudgetPurchase,
		RequestsSelfWake:           req.RequestsSelfWake,
		IsSelfVerified:             isSelfVer,
		HasContent:                 hasContent,
	})
	if ferr != nil {
		return ProposalResult{}, NewError(DiagIncompatible, ferr.Error(), ErrInvalid)
	}
	if pdec.IsDuplicate {
		rec := e.journal.proposals[dupPropID]
		if rec.DuplicateCount < math.MaxUint64 {
			rec.DuplicateCount++
		}
		e.journal.proposals[dupPropID] = rec
		cp := rec.Clone()
		return ProposalResult{
			DuplicateCoalesced: true,
			Disposition:        DispositionDuplicateCoalesced,
			Record:             &cp,
			Reason:             pdec.Reason,
		}, nil
	}
	if !pdec.Admit {
		out := ProposalResult{
			Abstained:   pdec.Disposition == string(DispositionAbstained),
			Disposition: ProposalDisposition(pdec.Disposition),
			Diagnostic:  DiagnosticCode(pdec.Diagnostic),
			Reason:      pdec.Reason,
		}
		if pdec.Diagnostic != "" {
			return out, diagToError(pdec.Diagnostic, pdec.Reason)
		}
		return out, nil
	}
	if _, dupID := e.journal.proposals[cand.ID]; dupID {
		return ProposalResult{}, NewError(DiagConflict, "duplicate proposal id", ErrConflict)
	}
	rec := ProposalRecord{
		Proposal:      cand,
		Audience:      e.audience,
		ContentDigest: contentDig,
		Disposition:   DispositionHypothesized,
		SourceIDs:     liveSources,
		LabelRefs:     liveLabels,
		RecordedAt:    recNow,
		Reason:        pdec.Reason,
	}
	e.journal.proposals[cand.ID] = rec
	e.journal.proposalByKey[dupKey] = cand.ID
	e.journal.appendEntryLocked(QuestionJournalEntry{
		Kind: "proposal_recorded", QuestionID: req.QuestionID, ProposalID: cand.ID,
		ContentDigest: contentDig, Disposition: DispositionHypothesized, RecordedAt: recNow,
	})
	cp := rec.Clone()
	return ProposalResult{Admitted: true, Disposition: DispositionHypothesized, Record: &cp, Reason: pdec.Reason}, nil
}

// ResolveQuestion closes an open question using independently observed evidence
// or explicit operator direction (never a hypothesis/forecast).
func (e *ReflectionEngine) ResolveQuestion(ctx context.Context, req ResolveRequest) (QuestionRecord, error) {
	if e == nil {
		return QuestionRecord{}, NewError(DiagUnavailable, "nil reflection engine", ErrUnavailable)
	}
	if !req.Audience.Equal(e.audience) {
		return QuestionRecord{}, NewNotVisibleError()
	}
	if !req.ExplicitOperator && req.EvidenceOrigin != OriginObserved {
		return QuestionRecord{}, NewError(DiagIncompatible, "resolution requires independently observed evidence or explicit operator direction", ErrInvalid)
	}
	var refs []Ref
	if req.ResolutionRef != nil {
		if err := req.ResolutionRef.Validate(); err != nil {
			return QuestionRecord{}, err
		}
		refs = append(refs, *req.ResolutionRef)
	} else if !req.Dismiss && !req.ExplicitOperator {
		return QuestionRecord{}, NewError(DiagIncompatible, "resolution requires ResolutionRef", ErrInvalid)
	}
	if req.ResolutionNote != "" {
		if err := validateReason("resolve.resolutionNote", req.ResolutionNote); err != nil {
			return QuestionRecord{}, err
		}
	}
	reqSources, err := mergeBoundedIDs("resolve.sourceIds", req.SourceIDs)
	if err != nil {
		return QuestionRecord{}, err
	}
	reqLabels, err := mergeBoundedIDs("resolve.labelRefs", req.LabelRefs)
	if err != nil {
		return QuestionRecord{}, err
	}
	e.journal.mu.Lock()
	defer e.journal.mu.Unlock()
	qr, ok := e.journal.questions[req.QuestionID]
	if !ok {
		return QuestionRecord{}, NewNotVisibleError()
	}
	resSources, err := mergeBoundedIDs("resolve.sourceIds", qr.SourceIDs, reqSources)
	if err != nil {
		return QuestionRecord{}, err
	}
	resLabels, err := mergeBoundedIDs("resolve.labelRefs", qr.LabelRefs, reqLabels)
	if err != nil {
		return QuestionRecord{}, err
	}
	resRefs := slices.Concat(refs, []Ref{qr.Question.ObjectiveRef, qr.Question.TriggerRef}, qr.Question.Dependencies)
	resRecIDs := slices.Concat(qr.EvidenceRecordIDs, []string{qr.Question.ID})
	revoked, revUnc, err := e.checkScopeAndRevocations(ctx, req.Audience, resRefs, resSources, resRecIDs, resLabels, qr.SourceRecordRefs)
	if err != nil {
		return QuestionRecord{}, err
	}
	if revoked {
		return QuestionRecord{}, NewNotVisibleError()
	}
	if revUnc {
		return QuestionRecord{}, NewError(DiagOutcomeUncertain, "revocation state uncertain", ErrOutcomeUncertain)
	}
	now := e.clock().UTC()
	if qr.Question.Status != QuestionStatusOpen {
		return QuestionRecord{}, NewError(DiagConflict, "question is not open", ErrConflict)
	}
	if e.policy.MaxJournalEntries > 0 && uint32(len(e.journal.entries)) >= e.policy.MaxJournalEntries {
		return QuestionRecord{}, NewError(DiagBudgetExceeded, "max journal entries reached", ErrBudgetExceeded)
	}
	nextStatus := QuestionStatusResolved
	entryKind := "question_resolved"
	if req.Dismiss {
		nextStatus = QuestionStatusDismissed
		entryKind = "question_dismissed"
	}
	qr = qr.Clone()
	qr.Question.Status = nextStatus
	qr.UpdatedAt = now
	qr.ResolvedAt = &now
	qr.ResolutionRef = req.ResolutionRef.Clone()
	qr.ResolutionNote = req.ResolutionNote
	qr.SourceIDs = resSources
	qr.LabelRefs = resLabels
	if verr := qr.Validate(); verr != nil {
		return QuestionRecord{}, verr
	}
	e.journal.questions[req.QuestionID] = qr
	e.journal.appendEntryLocked(QuestionJournalEntry{
		Kind: entryKind, QuestionID: req.QuestionID, DedupKey: qr.Question.DedupKey,
		Status: nextStatus, RecordedAt: now,
	})
	return qr.Clone(), nil
}

// OpenQuestions returns deep-cloned open questions visible to audience,
// filtered by the caller-supplied RevocationSet (does not query RevocationStore).
func (e *ReflectionEngine) OpenQuestions(audience Audience, rev *RevocationSet) ([]Question, error) {
	if e == nil {
		return nil, NewNotVisibleError()
	}
	return e.journal.OpenQuestions(audience, rev)
}

// Questions returns deep-cloned question records visible to audience,
// filtered by the caller-supplied RevocationSet (does not query RevocationStore).
func (e *ReflectionEngine) Questions(audience Audience, rev *RevocationSet) ([]QuestionRecord, error) {
	if e == nil {
		return nil, NewNotVisibleError()
	}
	return e.journal.Questions(audience, rev)
}

// Proposals returns deep-cloned proposal records visible to audience,
// filtered by the caller-supplied RevocationSet (does not query RevocationStore).
func (e *ReflectionEngine) Proposals(audience Audience, questionID string, rev *RevocationSet) ([]ProposalRecord, error) {
	if e == nil {
		return nil, NewNotVisibleError()
	}
	return e.journal.Proposals(audience, questionID, rev)
}

// Snapshot returns a digest-sealed snapshot of the underlying input journal.
func (e *ReflectionEngine) Snapshot(audience Audience) (QuestionJournalSnapshot, error) {
	if e == nil {
		return QuestionJournalSnapshot{}, NewNotVisibleError()
	}
	return e.journal.Snapshot(audience)
}
