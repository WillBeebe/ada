package eventum

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/adapters/internal/delivery"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/kernel"
)

// AuthorityVerdict, DutyType, VetoOutcome, and related types alias adapters/internal/delivery
// so callers share one dual-veto contract across Ada's Eventum and Nectere adapters.
type (
	AuthorityVerdict     = delivery.AuthorityVerdict
	DutyType             = delivery.DutyType
	VetoOutcome          = delivery.VetoOutcome
	SideAssessment       = delivery.SideAssessment
	AuthorityEnvelope    = delivery.AuthorityEnvelope
	AuthorityRequest     = delivery.AuthorityRequest
	RuntimeAuthority     = delivery.RuntimeAuthority
	RuntimeAuthorityFunc = delivery.RuntimeAuthorityFunc
	DualVetoDecision     = delivery.DualVetoDecision
	AuthorityError       = delivery.AuthorityError
	PortAuthorityOptions = delivery.PortAuthorityOptions
)

const (
	AuthorityEnvelopeSchemaV1  = delivery.AuthorityEnvelopeSchemaV1
	VerdictAllow               = delivery.VerdictAllow
	VerdictRefuse              = delivery.VerdictRefuse
	VerdictMissing             = delivery.VerdictMissing
	VerdictStale               = delivery.VerdictStale
	DutyAdmission              = delivery.DutyAdmission
	DutyCommitted              = delivery.DutyCommitted
	DutyInFlight               = delivery.DutyInFlight
	VetoAllow                  = delivery.VetoAllow
	VetoRefuse                 = delivery.VetoRefuse
	VetoHold                   = delivery.VetoHold
	VetoAbstain                = delivery.VetoAbstain
	VetoRowAllowAllow          = delivery.VetoRowAllowAllow
	VetoRowRefuseAllow         = delivery.VetoRowRefuseAllow
	VetoRowAllowRefuse         = delivery.VetoRowAllowRefuse
	VetoRowRefuseRefuse        = delivery.VetoRowRefuseRefuse
	VetoRowMissingOrStaleByAny = delivery.VetoRowMissingOrStaleByAny
)

var (
	ErrRuntimeAuthorityDenied      = delivery.ErrRuntimeAuthorityDenied
	ErrRuntimeAuthorityUnavailable = delivery.ErrRuntimeAuthorityUnavailable
	ErrInvalidAuthorityEnvelope    = delivery.ErrInvalidAuthorityEnvelope
	ErrInvalidDutyType             = delivery.ErrInvalidDutyType
	ErrTargetMismatch              = delivery.ErrTargetMismatch
	ErrAuthorityOwnershipFenced    = delivery.ErrAuthorityOwnershipFenced

	EvaluateDualVeto          = delivery.EvaluateDualVeto
	ValidateAuthorityEnvelope = delivery.ValidateAuthorityEnvelope
	ValidateDutyType          = delivery.ValidateDutyType
	ProbeReviewPortAuthority  = delivery.ProbeReviewPortAuthority
)

// DecodeFollowupRequest decodes an ada.FollowupRequest JSON payload emitted by
// CommitmentHost into req without adding Eventum/Nectere vocabulary to Mater.
func DecodeFollowupRequest(slot ada.OutboxSlot) (ada.FollowupRequest, error) {
	var req ada.FollowupRequest
	ok, err := delivery.DecodeJSONObjectPrefix(slot.Payload, &req, delivery.DecodeOptions{MaxBytes: delivery.DefaultMaxPayloadBytes})
	if err != nil {
		return ada.FollowupRequest{}, fmt.Errorf("adapters/eventum: decode followup request: %w", err)
	}
	if !ok || strings.TrimSpace(req.CommitmentID) == "" {
		return ada.FollowupRequest{}, fmt.Errorf("adapters/eventum: %w: missing commitmentId", delivery.ErrInvalidPayload)
	}
	return req, nil
}

// BlockedReason returns the last preserved runtime refusal or blocked reason recorded for opID.
func (r *Receiver) BlockedReason(opID string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.blockedReasons[strings.TrimSpace(opID)]
}

// PersistedBlockedReason returns the blocked/refusal reason for opID, checking
// in-memory records first and then Eventum's public SQLiteStore APIs across restarts.
func (r *Receiver) PersistedBlockedReason(ctx context.Context, opID string) (string, error) {
	norm := strings.TrimSpace(opID)
	if norm == "" {
		return "", nil
	}
	if why := r.BlockedReason(norm); why != "" {
		return why, nil
	}
	intent, found, err := r.store.GetRepairIntent(ctx, norm)
	if err != nil {
		return "", err
	}
	if found && intent.Result != nil && strings.TrimSpace(intent.Result.BlockedReason) != "" {
		return delivery.SanitizeReason(intent.Result.BlockedReason, ""), nil
	}
	if found && intent.SlotKey != "" {
		ob, hasOb, obErr := r.store.GetObligation(ctx, intent.SlotKey)
		if obErr != nil {
			return "", obErr
		}
		if hasOb {
			return delivery.SanitizeReason(firstNonEmptyStr(ob.BlockedReason, ob.SafetyHoldReason, ob.PriorRejectionReason), ""), nil
		}
	}
	return "", nil
}

// LastAuthority returns the most recent pre-dispatch runtime authority assessment for opID.
func (r *Receiver) LastAuthority(opID string) (SideAssessment, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	dec, ok := r.authorityDecisions[strings.TrimSpace(opID)]
	return dec, ok
}

func (r *Receiver) recordBlockedReason(opID, reason string) {
	norm := strings.TrimSpace(opID)
	if norm == "" {
		return
	}
	cleaned := delivery.SanitizeReason(reason, "")
	if cleaned == "" {
		return
	}
	r.mu.Lock()
	r.blockedReasons[norm] = cleaned
	r.mu.Unlock()
}

func (r *Receiver) recordAuthority(opID string, side SideAssessment) {
	norm := strings.TrimSpace(opID)
	if norm == "" {
		return
	}
	side.Reason = delivery.SanitizeReason(side.Reason, "")
	r.mu.Lock()
	r.authorityDecisions[norm] = side
	if side.Verdict != VerdictAllow && side.Reason != "" {
		r.blockedReasons[norm] = side.Reason
	}
	r.mu.Unlock()
}

func (r *Receiver) buildAuthorityRequest(slot ada.OutboxSlot, req evnectere.RepairPendingSlotRequest, digest string) AuthorityRequest {
	ns := strings.TrimSpace(req.Scope.Namespace)
	if ns == "" {
		ns = r.namespace
	}
	purpose := strings.TrimSpace(slot.Purpose)
	if purpose == "" {
		purpose = strings.TrimSpace(req.ReasonCode)
	}
	if purpose == "" {
		purpose = "repair"
	}
	gen := req.Subject.Generation
	if gen == 0 {
		gen = 1
	}
	return AuthorityRequest{
		OperationID: strings.TrimSpace(slot.OperationID),
		Envelope: AuthorityEnvelope{
			Namespace:   ns,
			Schema:      AuthorityEnvelopeSchemaV1,
			Principal:   r.principal,
			Purpose:     purpose,
			Generation:  gen,
			SwarmID:     req.Scope.SwarmID,
			OperationID: strings.TrimSpace(slot.OperationID),
			SlotID:      req.Slot.SlotID,
			Label:       strings.TrimSpace(slot.SlotName),
			PayloadSize: int64(len(slot.Payload)),
			Digest:      digest,
			OwnerIssuer: r.issuer,
		},
		Repair:     req,
		SlotStatus: string(slot.Status),
		MaxCost:    slot.MaxCost,
	}
}

// PortAuthorityConfig configures a strictly read-only RuntimeAuthority backed by
// Eventum's public reviewwatch.SQLiteStore methods and an authenticated evnectere.ReviewPort.
type PortAuthorityConfig struct {
	Store            *reviewwatch.SQLiteStore
	Port             evnectere.ReviewPort
	Clock            contract.Clock
	MaxAge           time.Duration
	RequireRepairCap bool
}

type portAuthority struct {
	cfg PortAuthorityConfig
}

// NewPortAuthority returns a read-only RuntimeAuthority that checks Eventum's
// public obligation/pending-intent store state (fencing safety holds and pending
// operations by other IDs) and probes the authenticated ReviewPort without mutating state.
func NewPortAuthority(cfg PortAuthorityConfig) RuntimeAuthority {
	if cfg.Clock == nil {
		cfg.Clock = contract.SystemClock{}
	}
	return &portAuthority{cfg: cfg}
}

func (p *portAuthority) CheckAuthority(ctx context.Context, req AuthorityRequest) SideAssessment {
	cfg := p.cfg
	if cfg.Store != nil {
		slotKey := reviewwatch.SlotKey(req.Repair.Subject, req.Repair.Slot)
		ob, hasOb, err := cfg.Store.GetObligation(ctx, slotKey)
		if err != nil {
			return SideAssessment{Verdict: VerdictMissing, Reason: delivery.SanitizeReason("eventum_store_unavailable:"+err.Error(), "eventum_store_unavailable")}
		}
		opID := strings.TrimSpace(req.OperationID)
		if hasOb {
			switch ob.State {
			case reviewwatch.StateSafetyHold, reviewwatch.StateSuperseded, reviewwatch.StateIncidentOpened:
				why := firstNonEmptyStr(ob.BlockedReason, ob.SafetyHoldReason, "eventum_obligation_"+string(ob.State))
				return SideAssessment{Verdict: VerdictRefuse, Reason: delivery.SanitizeReason(why, "eventum_obligation_blocked")}
			}
			if pend := strings.TrimSpace(ob.PendingEffectKey); pend != "" && pend != opID {
				return SideAssessment{Verdict: VerdictRefuse, Reason: "eventum_duty_locked_by_pending_op"}
			}
		}
		if strings.TrimSpace(req.Repair.Scope.SwarmID) != "" {
			intents, lerr := cfg.Store.ListRepairIntents(ctx, req.Repair.Scope.SwarmID)
			if lerr != nil {
				return SideAssessment{Verdict: VerdictMissing, Reason: delivery.SanitizeReason("eventum_store_unavailable:"+lerr.Error(), "eventum_store_unavailable")}
			}
			for _, it := range intents {
				if it.SlotKey == slotKey && it.EffectKey != "" && it.EffectKey != opID &&
					it.Status != reviewwatch.IntentResolved && it.Status != reviewwatch.IntentSuperseded {
					return SideAssessment{Verdict: VerdictRefuse, Reason: "eventum_duty_locked_by_pending_op"}
				}
			}
		}
	}
	return delivery.ProbeReviewPortAuthority(ctx, cfg.Port, req.Repair.Scope, PortAuthorityOptions{
		Now:                cfg.Clock.Now().UTC(),
		NowFn:              func() time.Time { return cfg.Clock.Now().UTC() },
		MaxAge:             cfg.MaxAge,
		TaskName:           req.Repair.Subject.TaskName,
		SlotID:             req.Repair.Slot.SlotID,
		ExpectedEpoch:      req.Repair.ExpectedEpoch,
		ExpectedAssignment: req.Repair.ExpectedAssignment,
		RequireRepairCap:   cfg.RequireRepairCap,
	})
}

// DispatchVetoRequest parameterizes a pre-dispatch dual-veto evaluation and optional guarded dispatch.
type DispatchVetoRequest struct {
	Host                *ada.CommitmentHost
	Gate                *mater.WindowGate
	Proof               mater.PurposeProof
	Duty                DutyType
	Envelope            AuthorityEnvelope
	OperationID         string
	RequestKey          mater.RequestKey
	Intake              *ada.CommitmentIntake
	RepairTarget        *RepairPayload
	Authority           RuntimeAuthority
	AdaOverride         *SideAssessment
	AdaExpiresAt        time.Time
	Now                 time.Time
	ExpectedOwnerIssuer string
}

// AssessAdaAdmission evaluates Ada-side eligibility and budget for an unadmitted
// commitment strictly via CommitmentHost.ReadOnlyRebuild (zero store writes, zero sends).
func AssessAdaAdmission(host *ada.CommitmentHost, intake *ada.CommitmentIntake, now, expiresAt time.Time) SideAssessment {
	if host == nil || host.Store() == nil || intake == nil {
		return SideAssessment{Verdict: VerdictMissing, Reason: "ada_admission_input_missing"}
	}
	if !expiresAt.IsZero() {
		if now.IsZero() || !now.Before(expiresAt) {
			return SideAssessment{Verdict: VerdictStale, Reason: "ada_authority_expired_at_boundary", ExpiresAt: expiresAt}
		}
	}
	for _, st := range []struct {
		name   string
		status kernel.SourceStatus
	}{
		{"commitment", intake.CommitmentStatus},
		{"observation", intake.ObservationStatus},
		{"budget", intake.BudgetStatus},
		{"permission", intake.PermissionStatus},
	} {
		switch st.status {
		case kernel.SourceMissing:
			return SideAssessment{Verdict: VerdictMissing, Reason: "ada_" + st.name + "_missing"}
		case kernel.SourceExpired:
			return SideAssessment{Verdict: VerdictStale, Reason: "ada_" + st.name + "_expired"}
		}
	}
	if _, quarantined := host.Store().Quarantine(); quarantined {
		return SideAssessment{Verdict: VerdictRefuse, Reason: "ada_store_quarantined"}
	}
	grants := host.ActiveGrants()
	if !slices.Contains(grants, ada.CapabilityFollowup) {
		return SideAssessment{Verdict: VerdictRefuse, Reason: "ada_followup_right_revoked"}
	}
	if !slices.Contains(grants, "dispatch") {
		return SideAssessment{Verdict: VerdictRefuse, Reason: "ada_dispatch_right_revoked"}
	}
	prop, _, err := host.ReadOnlyRebuild(*intake)
	if err != nil {
		return SideAssessment{Verdict: VerdictMissing, Reason: delivery.SanitizeReason("ada_rebuild_unavailable:"+err.Error(), "ada_rebuild_unavailable")}
	}
	for _, dr := range prop.Decisions() {
		if dr.NodeID != ada.NodeCommitmentDecision {
			continue
		}
		switch dr.Outcome {
		case kernel.OutcomeDeny:
			return SideAssessment{Verdict: VerdictRefuse, Reason: delivery.SanitizeReason(dr.Reason, "ada_denied")}
		case kernel.OutcomeAbstain:
			return SideAssessment{Verdict: VerdictMissing, Reason: delivery.SanitizeReason(dr.Reason, "ada_abstained")}
		case kernel.OutcomeValue:
			var dec ada.CommitmentDecision
			if jerr := json.Unmarshal(dr.Value.Bytes(), &dec); jerr != nil {
				return SideAssessment{Verdict: VerdictMissing, Reason: "ada_decision_decode_failed"}
			}
			if dec.Disposition == ada.DispositionFollowup {
				if intake.Commitment.EstimatedCost <= 0 {
					return SideAssessment{Verdict: VerdictRefuse, Reason: "invalid_cost"}
				}
				if intake.Commitment.EstimatedCost > host.SlotCeiling() {
					return SideAssessment{Verdict: VerdictRefuse, Reason: "budget_ceiling_exceeded"}
				}
				if intake.Commitment.EstimatedCost > host.Store().Budget().Available() {
					return SideAssessment{Verdict: VerdictRefuse, Reason: "ada_budget_insufficient"}
				}
				return SideAssessment{Verdict: VerdictAllow, Reason: delivery.SanitizeReason(dec.Reason, "followup_due"), ExpiresAt: expiresAt}
			}
			return SideAssessment{Verdict: VerdictRefuse, Reason: delivery.SanitizeReason(dec.Reason, "ada_"+dec.Disposition)}
		}
	}
	return SideAssessment{Verdict: VerdictMissing, Reason: "ada_no_decision"}
}

// AssessAdaSlot evaluates live Ada-side eligibility, grants, window finality, purpose,
// and budget bounds for a committed or in-flight operation without mutating state.
func AssessAdaSlot(host *ada.CommitmentHost, key mater.RequestKey, opID string, gate *mater.WindowGate, proof mater.PurposeProof, now, expiresAt time.Time) SideAssessment {
	if host == nil || host.Store() == nil {
		return SideAssessment{Verdict: VerdictMissing, Reason: "ada_host_unavailable"}
	}
	if !expiresAt.IsZero() {
		if now.IsZero() || !now.Before(expiresAt) {
			return SideAssessment{Verdict: VerdictStale, Reason: "ada_authority_expired_at_boundary", ExpiresAt: expiresAt}
		}
	}
	if key.RequestID != "" {
		if dec, ok := host.LookupDecision(key); ok && dec.Assignment != nil {
			switch dec.Assignment.Disposition {
			case ada.DispositionFollowup:
			case ada.DispositionRefuse:
				return SideAssessment{Verdict: VerdictRefuse, Reason: delivery.SanitizeReason(dec.Assignment.Reason, "ada_refused")}
			case ada.DispositionAbstain:
				return SideAssessment{Verdict: VerdictMissing, Reason: delivery.SanitizeReason(dec.Assignment.Reason, "ada_abstained")}
			case ada.DispositionDefer:
				return SideAssessment{Verdict: VerdictRefuse, Reason: delivery.SanitizeReason(dec.Assignment.Reason, "ada_deferred")}
			default:
				return SideAssessment{Verdict: VerdictMissing, Reason: delivery.SanitizeReason("ada_unexpected_disposition:"+dec.Assignment.Disposition, "ada_unexpected_disposition")}
			}
		}
	}
	slot, ok := host.LookupSlot(strings.TrimSpace(opID))
	if !ok {
		return SideAssessment{Verdict: VerdictMissing, Reason: "ada_slot_missing"}
	}
	if _, quarantined := host.Store().Quarantine(); quarantined {
		return SideAssessment{Verdict: VerdictRefuse, Reason: "ada_store_quarantined"}
	}
	grants := host.ActiveGrants()
	if !slices.Contains(grants, ada.CapabilityFollowup) {
		return SideAssessment{Verdict: VerdictRefuse, Reason: "ada_followup_right_revoked"}
	}
	if !slices.Contains(grants, "dispatch") {
		return SideAssessment{Verdict: VerdictRefuse, Reason: "ada_dispatch_right_revoked"}
	}
	switch slot.Status {
	case ada.SlotPlanned:
		if gate == nil || gate.TryApply() != nil {
			return SideAssessment{Verdict: VerdictMissing, Reason: "ada_window_incomplete"}
		}
		if mater.VerifyPurpose(slot.PurposeProof, proof) != nil {
			return SideAssessment{Verdict: VerdictRefuse, Reason: "ada_purpose_mismatch"}
		}
		if slot.MaxCost <= 0 {
			return SideAssessment{Verdict: VerdictRefuse, Reason: "invalid_cost"}
		}
		if slot.MaxCost > host.SlotCeiling() {
			return SideAssessment{Verdict: VerdictRefuse, Reason: "ada_cost_exceeds_slot_ceiling"}
		}
		if slot.MaxCost > host.Store().Budget().Available() {
			return SideAssessment{Verdict: VerdictRefuse, Reason: "ada_budget_insufficient"}
		}
	case ada.SlotSending, ada.SlotHeld:
	case ada.SlotApplied, ada.SlotRejected:
		return SideAssessment{Verdict: VerdictRefuse, Reason: "ada_slot_already_" + string(slot.Status)}
	default:
		return SideAssessment{Verdict: VerdictMissing, Reason: delivery.SanitizeReason("ada_slot_invalid_status:"+string(slot.Status), "ada_slot_invalid_status")}
	}
	return SideAssessment{Verdict: VerdictAllow, Reason: "ada_slot_eligible", ExpiresAt: expiresAt}
}

type sendGuardKey struct{}

type sendDispatchGuard struct {
	receiver    *Receiver
	host        *ada.CommitmentHost
	store       *ada.DurableStore
	requestKey  mater.RequestKey
	gate        *mater.WindowGate
	proof       mater.PurposeProof
	opID        string
	rAuth       RuntimeAuthority
	reqAuth     RuntimeAuthority
	adaSide     SideAssessment
	expectedReq evnectere.RepairPendingSlotRequest
	expectedDig string
	envelope    AuthorityEnvelope
	evalNow     time.Time
	invoked     atomic.Bool
}

func (r *Receiver) sampleNow(floor time.Time) time.Time {
	now := r.clock.Now().UTC()
	if !floor.IsZero() && floor.After(now) {
		return floor.UTC()
	}
	return now
}

func withSendDispatchGuard(ctx context.Context, g *sendDispatchGuard) context.Context {
	return context.WithValue(ctx, sendGuardKey{}, g)
}

func sendDispatchGuardFromContext(ctx context.Context) *sendDispatchGuard {
	g, _ := ctx.Value(sendGuardKey{}).(*sendDispatchGuard)
	return g
}

func (r *Receiver) enforceSendAuthority(ctx context.Context, guard *sendDispatchGuard, slot ada.OutboxSlot, req evnectere.RepairPendingSlotRequest, digest string) error {
	if guard == nil && r.authority == nil {
		return nil
	}
	var floor time.Time
	if guard != nil {
		floor = guard.evalNow
	}
	evalNow := r.sampleNow(floor)
	var sendAuth RuntimeAuthority
	if guard != nil {
		if !guard.invoked.CompareAndSwap(false, true) {
			return delivery.NewAuthorityError(SideAssessment{Verdict: VerdictRefuse, Reason: "runtime_dispatch_guard_already_consumed"})
		}
		if guard.store != nil && guard.envelope.OwnerEpoch > 0 {
			if got := guard.store.Fence().OwnerEpoch; got != guard.envelope.OwnerEpoch {
				return fmt.Errorf("adapters/eventum: %w: owner epoch=%d want=%d", ErrAuthorityOwnershipFenced, guard.envelope.OwnerEpoch, got)
			}
		}
		baseNow := evalNow
		sendAuth = delivery.IntersectAuthorities(guard.rAuth, guard.reqAuth, func() time.Time { return r.sampleNow(baseNow) })
	} else {
		sendAuth = r.authority
	}
	if sendAuth == nil {
		side := SideAssessment{Verdict: VerdictMissing, Reason: "runtime_authority_not_configured"}
		r.recordAuthority(slot.OperationID, side)
		return delivery.NewAuthorityError(side)
	}
	authReq := r.buildAuthorityRequest(slot, req, digest)
	if guard != nil {
		env := guard.envelope
		env.OperationID = strings.TrimSpace(slot.OperationID)
		env.PayloadSize = int64(len(slot.Payload))
		env.Digest = digest
		authReq.Envelope = env
		authReq.OperationID = env.OperationID
	}
	if verr := delivery.ValidateAuthorityEnvelope(authReq.Envelope); verr != nil {
		side := SideAssessment{Verdict: VerdictRefuse, Reason: delivery.SanitizeReason(verr.Error(), "invalid_authority_envelope")}
		r.recordAuthority(slot.OperationID, side)
		return fmt.Errorf("adapters/eventum: %w", verr)
	}
	rawSide := sendAuth.CheckAuthority(ctx, authReq)
	// Resample after the potentially blocking authority check so neither side can
	// proceed on a permission that expired before or during send-time evaluation.
	evalNow = r.sampleNow(evalNow)
	if guard != nil && guard.store != nil && guard.envelope.OwnerEpoch > 0 {
		if got := guard.store.Fence().OwnerEpoch; got != guard.envelope.OwnerEpoch {
			return fmt.Errorf("adapters/eventum: %w: owner epoch=%d want=%d", ErrAuthorityOwnershipFenced, guard.envelope.OwnerEpoch, got)
		}
	}
	adaSide := SideAssessment{Verdict: VerdictAllow, Reason: "ada_send"}
	if guard != nil {
		adaSide = guard.adaSide
		if guard.host != nil {
			// Pass zero expiresAt so live grant/quarantine/decision checks are retained
			// alongside guard.adaSide's merged ExpiresAt/ObservedAt/MaxAge bounds.
			liveAda := AssessAdaSlot(guard.host, guard.requestKey, authReq.OperationID, guard.gate, guard.proof, evalNow, time.Time{})
			adaSide = delivery.CombineSideAssessments("ada", liveAda, guard.adaSide, evalNow)
		}
	}
	eval := EvaluateDualVeto(DutyCommitted, adaSide, rawSide, evalNow)
	side := SideAssessment{
		Verdict:    eval.RuntimeVerdict,
		Reason:     eval.RuntimeReason,
		ObservedAt: rawSide.ObservedAt,
		ExpiresAt:  rawSide.ExpiresAt,
		MaxAge:     rawSide.MaxAge,
		SourceRef:  rawSide.SourceRef,
	}
	r.recordAuthority(slot.OperationID, side)
	if !eval.Allowed || side.Verdict != VerdictAllow {
		authErr := delivery.NewAuthorityError(side)
		if guard != nil {
			adaCopy := SideAssessment{
				Verdict:    eval.AdaVerdict,
				Reason:     eval.AdaReason,
				ObservedAt: adaSide.ObservedAt,
				ExpiresAt:  adaSide.ExpiresAt,
				MaxAge:     adaSide.MaxAge,
				SourceRef:  adaSide.SourceRef,
			}
			evalCopy := eval
			authErr.Ada = &adaCopy
			authErr.Veto = &evalCopy
		}
		return authErr
	}
	return nil
}

// DispatchWithVeto validates req.Duty, req.Envelope, owner issuer/epoch, and target
// identity, evaluates both Ada and intersected Nectere runtime authority (always probing
// runtime read-only so Refuse x Refuse retains both reasons), and dispatches at most one
// planned slot when explicit DutyCommitted and both sides allow. The exact authority
// checker and canonical target digest are propagated to Send so post-eligibility
// withdrawal or target drift blocks before any store or ReviewPort mutation.
// req.Host must be wired with r as its Receiver.
func (r *Receiver) DispatchWithVeto(ctx context.Context, req DispatchVetoRequest) (DualVetoDecision, error) {
	now := r.sampleNow(req.Now)
	env := req.Envelope
	if reqOp := strings.TrimSpace(req.OperationID); env.OperationID != "" && reqOp != "" && strings.TrimSpace(env.OperationID) != reqOp {
		err := fmt.Errorf("%w: envelope operationId %q does not match request operationId %q", ErrInvalidAuthorityEnvelope, env.OperationID, reqOp)
		return invalidEnvelopeDecision(req.Duty, reqOp, err, now), fmt.Errorf("adapters/eventum: %w", err)
	}
	if env.OperationID == "" {
		env.OperationID = strings.TrimSpace(req.OperationID)
	}
	if err := delivery.ValidateDutyType(req.Duty); err != nil {
		return invalidRequestDecision(req.Duty, env.OperationID, "not_reached_invalid_duty", err, now), fmt.Errorf("adapters/eventum: %w", err)
	}
	if env.OwnerIssuer == "" {
		env.OwnerIssuer = r.issuer
	}
	if err := delivery.ValidateAuthorityEnvelope(env); err != nil {
		return invalidEnvelopeDecision(req.Duty, env.OperationID, err, now), fmt.Errorf("adapters/eventum: %w", err)
	}
	if r.namespace != "" && env.Namespace != r.namespace {
		err := fmt.Errorf("%w: envelope namespace %q does not match receiver namespace %q", ErrInvalidAuthorityEnvelope, env.Namespace, r.namespace)
		return invalidEnvelopeDecision(req.Duty, env.OperationID, err, now), fmt.Errorf("adapters/eventum: %w", err)
	}
	if want := strings.TrimSpace(req.ExpectedOwnerIssuer); want != "" && want != r.issuer {
		dec := EvaluateDualVeto(req.Duty, SideAssessment{Verdict: VerdictRefuse, Reason: "ownership_issuer_mismatch"}, SideAssessment{Verdict: VerdictRefuse, Reason: "ownership_issuer_mismatch"}, now)
		dec.OperationID = env.OperationID
		dec.ScopeKey = env.ScopeKey()
		return dec, fmt.Errorf("adapters/eventum: %w: receiver issuer=%q want=%q", ErrAuthorityOwnershipFenced, r.issuer, want)
	}
	if env.OwnerIssuer != r.issuer {
		dec := EvaluateDualVeto(req.Duty, SideAssessment{Verdict: VerdictRefuse, Reason: "ownership_issuer_mismatch"}, SideAssessment{Verdict: VerdictRefuse, Reason: "ownership_issuer_mismatch"}, now)
		dec.OperationID = env.OperationID
		dec.ScopeKey = env.ScopeKey()
		return dec, fmt.Errorf("adapters/eventum: %w: envelope owner issuer=%q receiver=%q", ErrAuthorityOwnershipFenced, env.OwnerIssuer, r.issuer)
	}
	if env.OwnerEpoch > 0 && req.Host != nil && req.Host.Store() != nil {
		if got := req.Host.Store().Fence().OwnerEpoch; got != env.OwnerEpoch {
			dec := EvaluateDualVeto(req.Duty, SideAssessment{Verdict: VerdictRefuse, Reason: "ownership_epoch_mismatch"}, SideAssessment{Verdict: VerdictRefuse, Reason: "ownership_epoch_mismatch"}, now)
			dec.OperationID = env.OperationID
			dec.ScopeKey = env.ScopeKey()
			return dec, fmt.Errorf("adapters/eventum: %w: owner epoch=%d want=%d", ErrAuthorityOwnershipFenced, env.OwnerEpoch, got)
		}
	}

	var (
		slot    ada.OutboxSlot
		hasSlot bool
	)
	if req.Host != nil && env.OperationID != "" {
		slot, hasSlot = req.Host.LookupSlot(env.OperationID)
	}

	// Build and verify canonical target before invoking CheckAuthority so a caller-supplied
	// RepairTarget cannot differ from the actual planned slot payload.
	probeSlot := slot
	if probeSlot.OperationID == "" {
		probeSlot.OperationID = firstNonEmptyStr(env.OperationID, "probe-admission")
	}
	if probeSlot.Purpose == "" {
		probeSlot.Purpose = env.Purpose
	}
	if probeSlot.SlotName == "" {
		probeSlot.SlotName = env.SlotID
	}
	buildOverride := func(base ada.OutboxSlot) (evnectere.RepairPendingSlotRequest, string, error) {
		raw, merr := json.Marshal(req.RepairTarget)
		if merr != nil {
			return evnectere.RepairPendingSlotRequest{}, "", fmt.Errorf("marshal repair target: %w", merr)
		}
		probe := &Receiver{
			defaultSwarmID: r.defaultSwarmID,
			principal:      r.principal,
			namespace:      r.namespace,
			clock:          r.clock,
		}
		base.Payload = string(raw)
		rr, berr := probe.buildRepairRequest(ctx, base)
		if berr != nil {
			return evnectere.RepairPendingSlotRequest{}, "", berr
		}
		d, derr := rr.CanonicalDigest()
		if derr != nil {
			return evnectere.RepairPendingSlotRequest{}, "", derr
		}
		return rr, d, nil
	}

	var (
		repairReq evnectere.RepairPendingSlotRequest
		dig       string
		rerr      error
	)
	if hasSlot {
		actualReq, aerr := r.buildRepairRequest(ctx, slot)
		if aerr != nil {
			err := fmt.Errorf("%w: %v", ErrInvalidAuthorityEnvelope, aerr)
			return invalidRequestDecision(req.Duty, env.OperationID, "not_reached_invalid_target", err, now), fmt.Errorf("adapters/eventum: %w", err)
		}
		actualDig, derr := actualReq.CanonicalDigest()
		if derr != nil {
			err := fmt.Errorf("%w: canonical digest: %v", ErrInvalidAuthorityEnvelope, derr)
			return invalidRequestDecision(req.Duty, env.OperationID, "not_reached_invalid_target", err, now), fmt.Errorf("adapters/eventum: %w", err)
		}
		if req.RepairTarget != nil {
			overReq, overDig, oerr := buildOverride(slot)
			if oerr != nil || !delivery.SameRepairTarget(overReq, overDig, actualReq, actualDig) {
				err := fmt.Errorf("%w: %w: repair target override does not match planned slot", ErrInvalidAuthorityEnvelope, ErrTargetMismatch)
				return invalidRequestDecision(req.Duty, env.OperationID, "not_reached_target_mismatch", err, now), fmt.Errorf("adapters/eventum: %w", err)
			}
		}
		repairReq, dig = actualReq, actualDig
	} else if req.RepairTarget != nil {
		repairReq, dig, rerr = buildOverride(probeSlot)
	} else {
		repairReq, rerr = r.buildRepairRequest(ctx, probeSlot)
		if rerr == nil {
			dig, rerr = repairReq.CanonicalDigest()
		}
	}
	if rerr == nil {
		if err := checkEnvelopeMatchesTarget(env, repairReq, dig); err != nil {
			return invalidRequestDecision(req.Duty, env.OperationID, "not_reached_target_mismatch", err, now), fmt.Errorf("adapters/eventum: %w", err)
		}
	}

	var adaSide SideAssessment
	switch req.Duty {
	case DutyAdmission:
		if req.AdaOverride != nil {
			adaSide = delivery.ClampAssessmentExpiry(*req.AdaOverride, req.AdaExpiresAt)
		} else {
			adaSide = AssessAdaAdmission(req.Host, req.Intake, now, req.AdaExpiresAt)
		}
	case DutyCommitted:
		if req.AdaOverride != nil {
			if req.Host != nil {
				live := AssessAdaSlot(req.Host, req.RequestKey, env.OperationID, req.Gate, req.Proof, now, req.AdaExpiresAt)
				adaSide = delivery.CombineSideAssessments("ada", live, *req.AdaOverride, now)
			} else {
				adaSide = delivery.ClampAssessmentExpiry(*req.AdaOverride, req.AdaExpiresAt)
			}
		} else {
			adaSide = AssessAdaSlot(req.Host, req.RequestKey, env.OperationID, req.Gate, req.Proof, now, req.AdaExpiresAt)
		}
	case DutyInFlight:
		if req.AdaOverride != nil {
			adaSide = delivery.ClampAssessmentExpiry(*req.AdaOverride, req.AdaExpiresAt)
		} else {
			adaSide = AssessAdaSlot(req.Host, req.RequestKey, env.OperationID, req.Gate, req.Proof, now, req.AdaExpiresAt)
		}
	default:
		err := delivery.ValidateDutyType(req.Duty)
		return invalidRequestDecision(req.Duty, env.OperationID, "not_reached_invalid_duty", err, now), fmt.Errorf("adapters/eventum: %w", err)
	}

	// Always evaluate runtime authority read-only (never mutate) so Refuse x Refuse
	// and Missing|Stale x Refuse retain both observed reasons. Intersect receiver and
	// per-request authorities so neither can weaken the other.
	var rtSide SideAssessment
	baseNow := now
	auth := delivery.IntersectAuthorities(r.authority, req.Authority, func() time.Time { return r.sampleNow(baseNow) })
	if auth == nil {
		rtSide = SideAssessment{Verdict: VerdictMissing, Reason: "runtime_authority_not_configured"}
	} else if rerr != nil {
		rtSide = SideAssessment{Verdict: VerdictRefuse, Reason: delivery.SanitizeReason("invalid_repair_request:"+rerr.Error(), "invalid_repair_request")}
	} else {
		authReq := r.buildAuthorityRequest(probeSlot, repairReq, dig)
		authReq.OperationID = env.OperationID
		authReq.Envelope = env
		rtSide = auth.CheckAuthority(ctx, authReq)
	}
	now = r.sampleNow(now)

	dec := EvaluateDualVeto(req.Duty, adaSide, rtSide, now)
	if env.OperationID != "" {
		r.recordAuthority(env.OperationID, SideAssessment{
			Verdict:    dec.RuntimeVerdict,
			Reason:     dec.RuntimeReason,
			ObservedAt: rtSide.ObservedAt,
			ExpiresAt:  rtSide.ExpiresAt,
			MaxAge:     rtSide.MaxAge,
			SourceRef:  rtSide.SourceRef,
		})
	}
	dec.OperationID = env.OperationID
	dec.ScopeKey = env.ScopeKey()
	if hasSlot {
		dec.SlotStatus = string(slot.Status)
		dec.ReceiptRef = slot.ReceiptRef
	}

	if !dec.Allowed || dec.Outcome != VetoAllow {
		if req.Duty == DutyInFlight && dec.Outcome == VetoHold && hasSlot && slot.Status == ada.SlotSending && req.Host != nil {
			if held, herr := req.Host.Store().HoldSlot(slot.OperationID, false, effect.Hold); herr == nil {
				dec.SlotStatus = string(held.Status)
			}
		}
		return dec, nil
	}

	switch req.Duty {
	case DutyAdmission, DutyInFlight:
		return dec, nil
	case DutyCommitted:
	default:
		err := delivery.ValidateDutyType(req.Duty)
		return invalidRequestDecision(req.Duty, env.OperationID, "not_reached_invalid_duty", err, now), fmt.Errorf("adapters/eventum: %w", err)
	}

	if req.Host == nil {
		return dec, errors.New("adapters/eventum: CommitmentHost is required for committed dispatch")
	}
	if !hasSlot {
		return dec, fmt.Errorf("adapters/eventum: %w: %s", ada.ErrSlotNotFound, env.OperationID)
	}
	if slot.Status != ada.SlotPlanned {
		return dec, fmt.Errorf("adapters/eventum: %w: slot %s is %s", ada.ErrInvalidSlotState, env.OperationID, slot.Status)
	}
	if auth == nil || dig == "" {
		dec.Allowed = false
		dec.Outcome = VetoHold
		dec.KeepReservation = true
		return dec, ErrRuntimeAuthorityUnavailable
	}
	for _, sl := range req.Host.Store().Slots() {
		if sl.Status == ada.SlotPlanned && sl.OperationID != env.OperationID {
			return dec, fmt.Errorf("adapters/eventum: %w: cannot dispatch %s while sibling planned slot %s is pending", ada.ErrInvalidSlotState, env.OperationID, sl.OperationID)
		}
	}

	guard := &sendDispatchGuard{
		receiver:    r,
		host:        req.Host,
		store:       req.Host.Store(),
		requestKey:  req.RequestKey,
		gate:        req.Gate,
		proof:       req.Proof,
		opID:        env.OperationID,
		rAuth:       r.authority,
		reqAuth:     req.Authority,
		adaSide:     adaSide,
		expectedReq: repairReq,
		expectedDig: dig,
		envelope:    env,
		evalNow:     now,
	}
	outcomes, derr := req.Host.DispatchPlanned(withSendDispatchGuard(ctx, guard), req.Gate, req.Proof)
	if derr != nil {
		var authErr *AuthorityError
		if errors.As(derr, &authErr) {
			if authErr.Veto != nil {
				dec = *authErr.Veto
			} else {
				now = r.sampleNow(now)
				dec = EvaluateDualVeto(req.Duty, adaSide, authErr.Decision, now)
			}
			dec.OperationID = env.OperationID
			dec.ScopeKey = env.ScopeKey()
			releaseUnused := false
			if dec.Outcome == VetoRefuse {
				releaseUnused = r.canReleaseUnusedHold(ctx, req.Host, env.OperationID)
			}
			_, _ = req.Host.Store().HoldSlot(env.OperationID, releaseUnused, effect.Hold)
			if !releaseUnused {
				dec.KeepReservation = true
			}
			if cur, ok := req.Host.LookupSlot(env.OperationID); ok {
				dec.SlotStatus = string(cur.Status)
				dec.ReceiptRef = cur.ReceiptRef
			}
			return dec, nil
		}
		if errors.Is(derr, ErrTargetMismatch) {
			now = r.sampleNow(now)
			releaseUnused := r.canReleaseUnusedHold(ctx, req.Host, env.OperationID)
			_, _ = req.Host.Store().HoldSlot(env.OperationID, releaseUnused, effect.Hold)
			dec = invalidRequestDecision(req.Duty, env.OperationID, "runtime_target_mismatch", derr, now)
			dec.ScopeKey = env.ScopeKey()
			dec.KeepReservation = !releaseUnused
		}
		if cur, ok := req.Host.LookupSlot(env.OperationID); ok {
			dec.SlotStatus = string(cur.Status)
			dec.ReceiptRef = cur.ReceiptRef
		}
		return dec, derr
	}
	for _, out := range outcomes {
		if out.OperationID == env.OperationID {
			if !guard.invoked.Load() {
				return dec, fmt.Errorf("adapters/eventum: %w: host dispatched slot via a different receiver than vetoed", ErrAuthorityOwnershipFenced)
			}
			dec.Dispatched = true
			dec.SlotStatus = string(out.Status)
			dec.ReceiptRef = out.ReceiptRef
			break
		}
	}
	return dec, nil
}

func (r *Receiver) canReleaseUnusedHold(ctx context.Context, host *ada.CommitmentHost, opID string) bool {
	if cur, ok := host.LookupSlot(opID); ok && cur.Attempts == 1 && r.Executions(opID) == 0 {
		if _, found, ierr := r.store.GetRepairIntent(ctx, opID); ierr == nil && !found {
			return true
		}
	}
	return false
}

func checkEnvelopeMatchesTarget(env AuthorityEnvelope, target evnectere.RepairPendingSlotRequest, dig string) error {
	if target.Scope.Namespace != "" && target.Scope.Namespace != env.Namespace {
		return fmt.Errorf("%w: envelope namespace %q does not match target namespace %q", ErrInvalidAuthorityEnvelope, env.Namespace, target.Scope.Namespace)
	}
	if env.SwarmID != "" && target.Scope.SwarmID != "" && env.SwarmID != target.Scope.SwarmID {
		return fmt.Errorf("%w: %w: envelope swarmId %q does not match target swarmId %q", ErrInvalidAuthorityEnvelope, ErrTargetMismatch, env.SwarmID, target.Scope.SwarmID)
	}
	if env.SlotID != "" && target.Slot.SlotID != "" && env.SlotID != target.Slot.SlotID {
		return fmt.Errorf("%w: %w: envelope slotId %q does not match target slotId %q", ErrInvalidAuthorityEnvelope, ErrTargetMismatch, env.SlotID, target.Slot.SlotID)
	}
	if env.Digest != "" && dig != "" && env.Digest != dig {
		return fmt.Errorf("%w: %w: envelope digest does not match target digest", ErrInvalidAuthorityEnvelope, ErrTargetMismatch)
	}
	return nil
}

func invalidEnvelopeDecision(duty DutyType, opID string, err error, now time.Time) DualVetoDecision {
	return invalidRequestDecision(duty, opID, "not_reached_invalid_envelope", err, now)
}

func invalidRequestDecision(duty DutyType, opID, runtimeReason string, err error, now time.Time) DualVetoDecision {
	why := delivery.SanitizeReason(err.Error(), "invalid_authority_request")
	dec := DualVetoDecision{
		Duty:            duty,
		Outcome:         VetoRefuse,
		Allowed:         false,
		AdaVerdict:      VerdictRefuse,
		RuntimeVerdict:  VerdictMissing,
		AdaReason:       why,
		RuntimeReason:   runtimeReason,
		RetainedReasons: []string{"ada:" + why},
		CombinedReason:  "ada:" + why,
		OperationID:     opID,
	}
	if !now.IsZero() {
		dec.EvaluatedAt = now.UTC()
	}
	return dec
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
