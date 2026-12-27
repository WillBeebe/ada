package ada

import (
	"bytes"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/kernel"
)

// ParityDiff identifies the first semantic mismatch between two kernel Proposals.
type ParityDiff struct {
	Field      string `json:"field"`
	LeftValue  string `json:"leftValue"`
	RightValue string `json:"rightValue"`
}

func (d *ParityDiff) Error() string {
	if d == nil {
		return "<nil>"
	}
	return fmt.Sprintf("parity mismatch at %s: left=%s right=%s", d.Field, d.LeftValue, d.RightValue)
}

// CompareCommitmentProposals returns the first semantic difference between left
// and right Proposals across version, affected nodes, views, decisions, slots,
// and traces, or nil when all semantic fields match identically.
func CompareCommitmentProposals(left, right kernel.Proposal) *ParityDiff {
	if left.Version() != right.Version() {
		return &ParityDiff{Field: "version", LeftValue: left.Version(), RightValue: right.Version()}
	}
	if left.IsReadOnlyRebuild() != right.IsReadOnlyRebuild() {
		return &ParityDiff{Field: "read_only_rebuild", LeftValue: fmt.Sprint(left.IsReadOnlyRebuild()), RightValue: fmt.Sprint(right.IsReadOnlyRebuild())}
	}
	if !slices.Equal(left.Affected(), right.Affected()) {
		return &ParityDiff{Field: "affected", LeftValue: fmt.Sprint(left.Affected()), RightValue: fmt.Sprint(right.Affected())}
	}
	lv, rv := left.Views(), right.Views()
	if len(lv) != len(rv) {
		return &ParityDiff{Field: "views.len", LeftValue: fmt.Sprint(len(lv)), RightValue: fmt.Sprint(len(rv))}
	}
	for i := range lv {
		a, b := lv[i], rv[i]
		p := fmt.Sprintf("views[%d]", i)
		if a.NodeID != b.NodeID || a.Schema != b.Schema || a.Outcome != b.Outcome || a.Reason != b.Reason ||
			a.ContentDigest != b.ContentDigest || a.ProducerPolicy != b.ProducerPolicy ||
			a.PlanDigest != b.PlanDigest || a.ProfileDigest != b.ProfileDigest ||
			!slices.Equal(a.Support, b.Support) || !bytes.Equal(a.Value.Bytes(), b.Value.Bytes()) {
			return &ParityDiff{Field: p, LeftValue: fmt.Sprintf("%+v", a), RightValue: fmt.Sprintf("%+v", b)}
		}
	}
	ld, rd := left.Decisions(), right.Decisions()
	if len(ld) != len(rd) {
		return &ParityDiff{Field: "decisions.len", LeftValue: fmt.Sprint(len(ld)), RightValue: fmt.Sprint(len(rd))}
	}
	for i := range ld {
		a, b := ld[i], rd[i]
		p := fmt.Sprintf("decisions[%d]", i)
		if a.NodeID != b.NodeID || a.Schema != b.Schema || a.Outcome != b.Outcome || a.Reason != b.Reason ||
			a.ContentDigest != b.ContentDigest || a.ProducerPolicy != b.ProducerPolicy ||
			!slices.Equal(a.SlotNames, b.SlotNames) || !bytes.Equal(a.Value.Bytes(), b.Value.Bytes()) {
			return &ParityDiff{Field: p, LeftValue: fmt.Sprintf("%+v", a), RightValue: fmt.Sprintf("%+v", b)}
		}
	}
	ls, rs := left.Slots(), right.Slots()
	if len(ls) != len(rs) {
		return &ParityDiff{Field: "slots.len", LeftValue: fmt.Sprint(len(ls)), RightValue: fmt.Sprint(len(rs))}
	}
	for i := range ls {
		a, b := ls[i], rs[i]
		p := fmt.Sprintf("slots[%d]", i)
		if a.NodeID != b.NodeID || a.Name != b.Name || a.Capability != b.Capability || a.Purpose != b.Purpose ||
			a.Schema != b.Schema || a.Cost != b.Cost || a.Ceiling != b.Ceiling ||
			a.Payload.Digest() != b.Payload.Digest() || !bytes.Equal(a.Payload.Bytes(), b.Payload.Bytes()) {
			return &ParityDiff{Field: p, LeftValue: fmt.Sprintf("%+v", a), RightValue: fmt.Sprintf("%+v", b)}
		}
	}
	lt, rt := left.Trace(), right.Trace()
	if len(lt) != len(rt) {
		return &ParityDiff{Field: "trace.len", LeftValue: fmt.Sprint(len(lt)), RightValue: fmt.Sprint(len(rt))}
	}
	for i := range lt {
		a, b := lt[i], rt[i]
		p := fmt.Sprintf("trace[%d]", i)
		if a.NodeID != b.NodeID || a.Kind != b.Kind || a.Policy != b.Policy || a.Outcome != b.Outcome ||
			a.Reason != b.Reason || a.OutputDigest != b.OutputDigest || a.Propagated != b.Propagated ||
			a.SlotsSuppressed != b.SlotsSuppressed || !slices.Equal(a.Inputs, b.Inputs) || !slices.Equal(a.Slots, b.Slots) {
			return &ParityDiff{Field: p, LeftValue: fmt.Sprintf("%+v", a), RightValue: fmt.Sprintf("%+v", b)}
		}
	}
	return nil
}

// CommitmentDecisionSummary normalizes a decision path's output into a bounded,
// payload-free record for independent shadow comparisons.
type CommitmentDecisionSummary struct {
	Action      string `json:"action"`
	Disposition string `json:"disposition"`
	Reason      string `json:"reason"`
	SlotCount   int    `json:"slotCount"`
	Destination string `json:"destination,omitempty"`
	Purpose     string `json:"purpose,omitempty"`
	MaxCost     int64  `json:"maxCost"`
}

// CommitmentComparison records one comparison between Ada's existing
// DecideObligation path and an independently named candidate decision path.
type CommitmentComparison struct {
	TriggerDigest       string                    `json:"triggerDigest"`
	LegacyClassifier    string                    `json:"legacyClassifier"`
	CandidateClassifier string                    `json:"candidateClassifier"`
	Legacy              CommitmentDecisionSummary `json:"legacy"`
	Candidate           CommitmentDecisionSummary `json:"candidate"`
	Match               bool                      `json:"match"`
	FirstMismatch       string                    `json:"firstMismatch,omitempty"`
}

// CommitmentShadowInput is the cloned intake context fed to independent
// legacy and candidate decision classifiers.
type CommitmentShadowInput struct {
	Scope          mater.Scope
	ModelVersion   string
	TaskGeneration uint64
	CursorBefore   int
	Record         IntakeRecord
}

// CommitmentDecisionClassifier classifies one cloned intake record.
type CommitmentDecisionClassifier func(CommitmentShadowInput) (CommitmentDecisionSummary, error)

func sameFuncPointer(a, b any) bool {
	if a == nil || b == nil {
		return false
	}
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	if va.Kind() != reflect.Func || vb.Kind() != reflect.Func {
		return false
	}
	return va.Pointer() != 0 && va.Pointer() == vb.Pointer()
}

// ValidateIndependentRecoveryClassifier rejects using mater/effect.Recover or
// ClassifyObligationRecovery as a shadow HostClassifier against itself.
func ValidateIndependentRecoveryClassifier(fn func(effect.Lookup, effect.Replay) effect.Disposition) error {
	if fn == nil {
		return nil
	}
	if sameFuncPointer(fn, effect.Recover) || sameFuncPointer(fn, ClassifyObligationRecovery) {
		return fmt.Errorf("%w: recovery HostClassifier aliases mater/effect.Recover", ErrSelfComparison)
	}
	return nil
}

// LegacyObligationClassifier returns a CommitmentDecisionClassifier backed
// directly by Ada's existing pure DecideObligation reducer.
func LegacyObligationClassifier() CommitmentDecisionClassifier {
	return func(in CommitmentShadowInput) (CommitmentDecisionSummary, error) {
		prop, err := DecideObligation(obligationInput{
			Scope:          in.Scope,
			ModelVersion:   in.ModelVersion,
			TaskGeneration: in.TaskGeneration,
			CursorBefore:   in.CursorBefore,
			Batch:          []IntakeRecord{in.Record},
		})
		if err != nil {
			return CommitmentDecisionSummary{}, err
		}
		if len(prop.Slots) == 0 {
			return CommitmentDecisionSummary{Action: "no_slot", Disposition: DispositionDefer, Reason: "empty_slots"}, nil
		}
		sl := prop.Slots[0]
		return CommitmentDecisionSummary{
			Action:      "plan_slot",
			Disposition: DispositionFollowup,
			Reason:      "legacy_unconditional_plan",
			SlotCount:   len(prop.Slots),
			Destination: sl.Destination,
			Purpose:     sl.Purpose,
			MaxCost:     sl.MaxCost,
		}, nil
	}
}

func summarizeCandidateProposal(rec IntakeRecord, disp, reason string, slots []kernel.RequestedSlot) CommitmentDecisionSummary {
	if len(slots) > 0 {
		return CommitmentDecisionSummary{
			Action:      "plan_slot",
			Disposition: disp,
			Reason:      reason,
			SlotCount:   len(slots),
			Destination: rec.Binding.Destination,
			Purpose:     slots[0].Purpose,
			MaxCost:     slots[0].Cost,
		}
	}
	action := "no_slot"
	switch disp {
	case DispositionDefer:
		action = "defer"
	case DispositionRefuse:
		action = "refuse"
	case DispositionAbstain:
		action = "abstain"
	}
	return CommitmentDecisionSummary{
		Action:      action,
		Disposition: disp,
		Reason:      reason,
		SlotCount:   0,
	}
}

// CompareLegacyAndCandidate compares two independently identified and distinct
// classifiers on a cloned input, failing closed with ErrSelfComparison if they
// share the same identifier or function pointer.
func CompareLegacyAndCandidate(
	legacyName string,
	legacyFn CommitmentDecisionClassifier,
	candidateName string,
	candidateFn CommitmentDecisionClassifier,
	in CommitmentShadowInput,
) (CommitmentComparison, error) {
	if strings.TrimSpace(legacyName) == "" || strings.TrimSpace(candidateName) == "" {
		return CommitmentComparison{}, fmt.Errorf("%w: classifier names are required", ErrSelfComparison)
	}
	if legacyName == candidateName || sameFuncPointer(legacyFn, candidateFn) {
		return CommitmentComparison{}, fmt.Errorf("%w: %q vs %q", ErrSelfComparison, legacyName, candidateName)
	}
	if legacyFn == nil || candidateFn == nil {
		return CommitmentComparison{}, fmt.Errorf("%w: classifier function cannot be nil", ErrSelfComparison)
	}
	legacyOut, err := legacyFn(in)
	if err != nil {
		return CommitmentComparison{}, err
	}
	candOut, err := candidateFn(in)
	if err != nil {
		return CommitmentComparison{}, err
	}
	return buildCommitmentComparison(in.Record.KeyDigest, legacyName, candidateName, legacyOut, candOut)
}

func buildCommitmentComparison(triggerDigest, legacyName, candidateName string, legacyOut, candOut CommitmentDecisionSummary) (CommitmentComparison, error) {
	if strings.TrimSpace(legacyName) == "" || strings.TrimSpace(candidateName) == "" || legacyName == candidateName {
		return CommitmentComparison{}, fmt.Errorf("%w: %q vs %q", ErrSelfComparison, legacyName, candidateName)
	}
	cmp := CommitmentComparison{
		TriggerDigest:       triggerDigest,
		LegacyClassifier:    legacyName,
		CandidateClassifier: candidateName,
		Legacy:              legacyOut,
		Candidate:           candOut,
		Match:               true,
	}
	switch {
	case legacyOut.SlotCount != candOut.SlotCount:
		cmp.Match = false
		cmp.FirstMismatch = fmt.Sprintf("slotCount: legacy=%d candidate=%d (disposition=%s reason=%s)", legacyOut.SlotCount, candOut.SlotCount, candOut.Disposition, candOut.Reason)
	case legacyOut.Action != candOut.Action:
		cmp.Match = false
		cmp.FirstMismatch = fmt.Sprintf("action: legacy=%s candidate=%s", legacyOut.Action, candOut.Action)
	case legacyOut.Destination != candOut.Destination:
		cmp.Match = false
		cmp.FirstMismatch = fmt.Sprintf("destination: legacy=%s candidate=%s", legacyOut.Destination, candOut.Destination)
	case legacyOut.Purpose != candOut.Purpose:
		cmp.Match = false
		cmp.FirstMismatch = fmt.Sprintf("purpose: legacy=%s candidate=%s", legacyOut.Purpose, candOut.Purpose)
	case legacyOut.MaxCost != candOut.MaxCost:
		cmp.Match = false
		cmp.FirstMismatch = fmt.Sprintf("maxCost: legacy=%d candidate=%d", legacyOut.MaxCost, candOut.MaxCost)
	}
	return cmp, nil
}

// CommitmentTelemetryReport is the redacted aggregate-count JSON report for
// comparing Ada's commitment graph path against the legacy DecideObligation path.
// Unmeasured counters serialize as JSON null, never conflated with 0.
type CommitmentTelemetryReport struct {
	Contract            string `json:"contract"`
	Mode                string `json:"mode"`
	Case                string `json:"case"`
	LegacyClassifier    string `json:"legacyClassifier"`
	CandidateClassifier string `json:"candidateClassifier"`
	Total               *int64 `json:"total"`
	Matches             *int64 `json:"matches"`
	Disagreements       *int64 `json:"disagreements"`
	Followups           *int64 `json:"followups"`
	Defers              *int64 `json:"defers"`
	Refusals            *int64 `json:"refusals"`
	Abstentions         *int64 `json:"abstentions"`
	LegacyPlanned       *int64 `json:"legacyPlanned"`
	ShadowWrites        *int64 `json:"shadowWrites"`
	ModelCalls          *int64 `json:"modelCalls"`
	NetworkCalls        *int64 `json:"networkCalls"`
	Sends               *int64 `json:"sends"`
	ReceiverChanges     *int64 `json:"receiverChanges"`
	OpenReservations    *int64 `json:"openReservations"`
	Unresolved          *int64 `json:"unresolved"`
	RejectedDispatches  *int64 `json:"rejectedDispatches"`
	StaleCommits        *int64 `json:"staleCommits"`
	QuarantinedReceipts *int64 `json:"quarantinedReceipts"`
}

// CommitmentTelemetryRecorder records independent legacy-vs-candidate decision
// comparisons and aggregate counters.
type CommitmentTelemetryRecorder struct {
	mu                  sync.Mutex
	mode                string
	caseName            string
	legacyClassifier    string
	candidateClassifier string
	counters            map[string]int64
	comparisons         []CommitmentComparison
}

// NewCommitmentTelemetryRecorder constructs a recorder enforcing distinct
// legacy and candidate classifier identities.
func NewCommitmentTelemetryRecorder(mode, caseName, legacyClassifier, candidateClassifier string) (*CommitmentTelemetryRecorder, error) {
	lc := strings.TrimSpace(legacyClassifier)
	cc := strings.TrimSpace(candidateClassifier)
	if lc == "" || cc == "" || lc == cc {
		return nil, fmt.Errorf("%w: %q vs %q", ErrSelfComparison, lc, cc)
	}
	m := strings.TrimSpace(mode)
	if m == "" {
		m = "shadow"
	}
	r := &CommitmentTelemetryRecorder{
		mode:                m,
		caseName:            strings.TrimSpace(caseName),
		legacyClassifier:    lc,
		candidateClassifier: cc,
		counters: map[string]int64{
			"total":               0,
			"matches":             0,
			"disagreements":       0,
			"followups":           0,
			"defers":              0,
			"refusals":            0,
			"abstentions":         0,
			"legacyPlanned":       0,
			"shadowWrites":        0,
			"modelCalls":          0,
			"networkCalls":        0,
			"sends":               0,
			"rejectedDispatches":  0,
			"staleCommits":        0,
			"quarantinedReceipts": 0,
		},
	}
	return r, nil
}

// RecordComparison validates and records a single CommitmentComparison.
func (r *CommitmentTelemetryRecorder) RecordComparison(cmp CommitmentComparison) error {
	if r == nil {
		return nil
	}
	if cmp.LegacyClassifier == "" || cmp.CandidateClassifier == "" || cmp.LegacyClassifier == cmp.CandidateClassifier {
		return fmt.Errorf("%w: %q vs %q", ErrSelfComparison, cmp.LegacyClassifier, cmp.CandidateClassifier)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if cmp.LegacyClassifier != r.legacyClassifier || cmp.CandidateClassifier != r.candidateClassifier {
		return fmt.Errorf("ada: classifier identity mismatch: got (%s,%s) want (%s,%s)",
			cmp.LegacyClassifier, cmp.CandidateClassifier, r.legacyClassifier, r.candidateClassifier)
	}
	r.counters["total"]++
	if cmp.Match {
		r.counters["matches"]++
	} else {
		r.counters["disagreements"]++
	}
	if cmp.Legacy.SlotCount > 0 {
		r.counters["legacyPlanned"]++
	}
	switch cmp.Candidate.Disposition {
	case DispositionFollowup:
		r.counters["followups"]++
	case DispositionDefer:
		r.counters["defers"]++
	case DispositionRefuse:
		r.counters["refusals"]++
	case DispositionAbstain:
		r.counters["abstentions"]++
	}
	r.comparisons = append(r.comparisons, cmp)
	return nil
}

// Add increments a named nonnegative counter.
func (r *CommitmentTelemetryRecorder) Add(name string, delta int64) {
	if r == nil || delta < 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counters[name] += delta
}

// Set assigns a named nonnegative gauge counter (marking it measured).
func (r *CommitmentTelemetryRecorder) Set(name string, val int64) {
	if r == nil || val < 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counters[name] = val
}

// Comparisons returns a defensive copy of all recorded comparisons.
func (r *CommitmentTelemetryRecorder) Comparisons() []CommitmentComparison {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.comparisons)
}

func optCounter(m map[string]int64, k string) *int64 {
	v, ok := m[k]
	if !ok {
		return nil
	}
	cp := v
	return &cp
}

// Report returns a point-in-time redacted aggregate CommitmentTelemetryReport.
func (r *CommitmentTelemetryRecorder) Report() CommitmentTelemetryReport {
	if r == nil {
		return CommitmentTelemetryReport{Contract: CommitmentTelemetryContract}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return CommitmentTelemetryReport{
		Contract:            CommitmentTelemetryContract,
		Mode:                r.mode,
		Case:                r.caseName,
		LegacyClassifier:    r.legacyClassifier,
		CandidateClassifier: r.candidateClassifier,
		Total:               optCounter(r.counters, "total"),
		Matches:             optCounter(r.counters, "matches"),
		Disagreements:       optCounter(r.counters, "disagreements"),
		Followups:           optCounter(r.counters, "followups"),
		Defers:              optCounter(r.counters, "defers"),
		Refusals:            optCounter(r.counters, "refusals"),
		Abstentions:         optCounter(r.counters, "abstentions"),
		LegacyPlanned:       optCounter(r.counters, "legacyPlanned"),
		ShadowWrites:        optCounter(r.counters, "shadowWrites"),
		ModelCalls:          optCounter(r.counters, "modelCalls"),
		NetworkCalls:        optCounter(r.counters, "networkCalls"),
		Sends:               optCounter(r.counters, "sends"),
		ReceiverChanges:     optCounter(r.counters, "receiverChanges"),
		OpenReservations:    optCounter(r.counters, "openReservations"),
		Unresolved:          optCounter(r.counters, "unresolved"),
		RejectedDispatches:  optCounter(r.counters, "rejectedDispatches"),
		StaleCommits:        optCounter(r.counters, "staleCommits"),
		QuarantinedReceipts: optCounter(r.counters, "quarantinedReceipts"),
	}
}
