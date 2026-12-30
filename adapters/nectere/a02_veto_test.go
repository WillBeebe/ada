package nectere_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	"github.com/WillBeebe/ada/adapters/internal/adaptertest"
	adanectere "github.com/WillBeebe/ada/adapters/nectere"
	"github.com/WillBeebe/ada/adapters/nectere/internal/loopbacktest"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/mater/obligation"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
)

type a02PinnedPort struct {
	evnectere.ReviewPort
	capturedAt time.Time
}

func (p *a02PinnedPort) SnapshotReviews(ctx context.Context, scope evnectere.ReviewScope) (evnectere.ReviewSnapshot, error) {
	snap, err := p.ReviewPort.SnapshotReviews(ctx, scope)
	if err != nil {
		return snap, err
	}
	snap.CapturedAt = p.capturedAt
	return snap, nil
}

type a02SwitchablePort struct {
	mu    sync.RWMutex
	inner evnectere.ReviewPort
}

func (s *a02SwitchablePort) Set(p evnectere.ReviewPort) {
	s.mu.Lock()
	s.inner = p
	s.mu.Unlock()
}

func (s *a02SwitchablePort) get() evnectere.ReviewPort {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.inner
}

func (s *a02SwitchablePort) ReviewCapabilities(ctx context.Context) (evnectere.ReviewPortCapabilities, error) {
	return s.get().ReviewCapabilities(ctx)
}

func (s *a02SwitchablePort) ObserveReviews(ctx context.Context, scope evnectere.ReviewScope, after evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, error) {
	return s.get().ObserveReviews(ctx, scope, after)
}

func (s *a02SwitchablePort) SnapshotReviews(ctx context.Context, scope evnectere.ReviewScope) (evnectere.ReviewSnapshot, error) {
	return s.get().SnapshotReviews(ctx, scope)
}

func (s *a02SwitchablePort) RepairPendingSlot(ctx context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	return s.get().RepairPendingSlot(ctx, req)
}

func (s *a02SwitchablePort) LookupRepair(ctx context.Context, scope evnectere.ReviewScope, effectKey, expectedDigest string) (evnectere.RepairLookupResult, error) {
	return s.get().LookupRepair(ctx, scope, effectKey, expectedDigest)
}

func a02CommitmentIntake(id string, cost, avail, ceil int64, obsStatus kernel.SourceStatus, allowed, revoked bool) ada.CommitmentIntake {
	return ada.CommitmentIntake{
		Commitment: ada.PendingCommitment{
			ID:            id,
			Destination:   "nectere",
			Purpose:       ada.PurposeFollowup,
			Status:        "pending",
			DueAt:         100,
			EstimatedCost: cost,
			PayloadDigest: "sha256:" + id,
		},
		Observation: ada.DueObservation{
			ObservedAt: 150,
			State:      "due",
			ReadingRef: "read-" + id,
		},
		Budget: ada.BudgetState{
			Available: avail,
			Ceiling:   ceil,
		},
		Permission: ada.OperatorPermission{
			Allowed:      allowed,
			Revoked:      revoked,
			Purpose:      ada.PurposeFollowup,
			PrincipalRef: "op-a02",
		},
		ObservationStatus: obsStatus,
	}
}

func a02Wait(t *testing.T, label string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if !cond() {
		t.Fatalf("timed out waiting for %s", label)
	}
}

func a02RunHost(t *testing.T, ch *ada.CommitmentHost) func() {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- ch.Run(t.Context()) }()
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		dCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := ch.Drain(dCtx); err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("CommitmentHost.Drain: %v", err)
		}
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("CommitmentHost.Run: %v", err)
		}
	}
	t.Cleanup(stop)
	return stop
}

func a02ActionFromProj(ns, swarmID string, proj evnectere.ReviewSlotProjection, ref string) adanectere.ActionPayload {
	return adanectere.ActionPayload{
		Namespace:          ns,
		SwarmID:            swarmID,
		Subject:            &proj.Subject,
		Slot:               &proj.Slot,
		ExpectedEpoch:      proj.Epoch,
		ExpectedAssignment: proj.CurrentAssignment.AssignmentID,
		ReasonCode:         evnectere.RepairReasonConfirmedTerminalLoss,
		ReasonRef:          ref,
	}
}

func a02Env(ns, principal, swarmID, opID, slotID, label string) adanectere.AuthorityEnvelope {
	return adanectere.AuthorityEnvelope{
		Namespace:   ns,
		Schema:      adanectere.AuthorityEnvelopeSchemaV1,
		Principal:   principal,
		Purpose:     ada.PurposeFollowup,
		Generation:  1,
		SwarmID:     swarmID,
		OperationID: opID,
		SlotID:      slotID,
		Label:       label,
		PayloadSize: 64,
	}
}

func TestA02IssuerAndCommitmentHostWiring(t *testing.T) {
	ob, err := turnloopapi.OpenOutboxStore(t.Context(), filepath.Join(t.TempDir(), "ob.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ob.Close() }()

	rxDef, err := adanectere.NewReceiver(adanectere.ReceiverConfig{Outbox: ob})
	if err != nil {
		t.Fatal(err)
	}
	if rxDef.Issuer() != "ada-nectere" {
		t.Fatalf("default Issuer = %q, want ada-nectere", rxDef.Issuer())
	}
	rxCustom, err := adanectere.NewReceiver(adanectere.ReceiverConfig{Outbox: ob, Issuer: "ada-nectere-west"})
	if err != nil {
		t.Fatal(err)
	}
	if rxCustom.Issuer() != "ada-nectere-west" {
		t.Fatalf("custom Issuer = %q, want ada-nectere-west", rxCustom.Issuer())
	}
	for _, bad := range []string{" ", " ada-nectere", "ada-nectere ", "ada/nectere"} {
		if _, err := adanectere.NewReceiver(adanectere.ReceiverConfig{Outbox: ob, Issuer: bad}); err == nil {
			t.Fatalf("NewReceiver accepted invalid issuer %q", bad)
		}
	}

	scope := mater.Scope{Tenant: "t1", Application: "a02-issuer", Subject: "s1", Kind: mater.Obligation}
	ds, _ := ada.OpenDurableStore(filepath.Join(t.TempDir(), "ds"), scope, 100)
	manifest := ada.DefaultCommitmentManifest(scope, "v1", nil)
	if _, err := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds, Manifest: manifest, Receiver: rxDef, ExpectedIssuer: "ada-nectere",
	}); err != nil {
		t.Fatalf("matching ExpectedIssuer failed: %v", err)
	}
	if _, err := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds, Manifest: manifest, Receiver: rxDef, ExpectedIssuer: "wrong-issuer",
	}); !errors.Is(err, obligation.ErrReceiptInvalid) {
		t.Fatalf("mismatched ExpectedIssuer err = %v, want ErrReceiptInvalid", err)
	}
}

func TestA02DualVetoMatrixAndBoundaryValidation(t *testing.T) {
	ctx := t.Context()
	const (
		ns        = "tenant-beta"
		principal = "ada-nec-a02"
		bearer    = "nec-a02-ephemeral-token"
		maxAge    = 20 * time.Second
	)
	lp := loopbacktest.StartLoopbackPort(t, principal, bearer)
	cp := adaptertest.NewCountingReviewPort(lp.Client)
	unauth401 := adaptertest.NewCountingReviewPort(lp.NewUnauthorizedClient(t, bearer+"-bad"))
	forbidClient, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL: lp.Server.URL, BearerToken: bearer, CallerPrincipal: "unlisted-principal", HTTPClient: lp.Server.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	unauth403 := adaptertest.NewCountingReviewPort(forbidClient)

	projAllow := lp.CreateRepairableSlot(t, "nec-allow", "deliv-allow", "loss_allow")
	projBlocked := lp.CreateRepairableSlot(t, "nec-blocked", "deliv-blocked", "loss_blocked")

	outbox, err := turnloopapi.OpenOutboxStore(ctx, filepath.Join(t.TempDir(), "outbox.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = outbox.Close() }()

	snap0, err := cp.SnapshotReviews(ctx, evnectere.ReviewScope{Namespace: ns, SwarmID: lp.SwarmID, CallerPrincipal: principal})
	if err != nil {
		t.Fatal(err)
	}
	pinnedAt := snap0.CapturedAt.UTC()
	clk := adaptertest.NewFixedClock(pinnedAt.Add(maxAge))
	pinned := &a02PinnedPort{ReviewPort: cp, capturedAt: pinnedAt}

	targets := map[string]adanectere.ActionPayload{
		"cmt-allow":   a02ActionFromProj(ns, lp.SwarmID, projAllow, "allow"),
		"cmt-blocked": a02ActionFromProj(ns, lp.SwarmID, projBlocked, "blocked"),
	}
	resolve := func(_ context.Context, sl ada.OutboxSlot) (adanectere.ActionPayload, bool, error) {
		fr, ferr := adanectere.DecodeFollowupRequest(sl)
		if ferr != nil {
			return adanectere.ActionPayload{}, false, ferr
		}
		tp, ok := targets[fr.CommitmentID]
		return tp, ok, nil
	}

	freshAuth := adanectere.NewPortAuthority(adanectere.PortAuthorityConfig{Outbox: outbox, Port: cp, RequireRepairCap: true})
	deny401Auth := adanectere.NewPortAuthority(adanectere.PortAuthorityConfig{Outbox: outbox, Port: unauth401, RequireRepairCap: true})
	deny403Auth := adanectere.NewPortAuthority(adanectere.PortAuthorityConfig{Outbox: outbox, Port: unauth403, RequireRepairCap: true})
	staleAuth := adanectere.NewPortAuthority(adanectere.PortAuthorityConfig{Outbox: outbox, Port: pinned, Clock: clk, MaxAge: maxAge, RequireRepairCap: true})
	missAuth := adanectere.NewPortAuthority(adanectere.PortAuthorityConfig{Outbox: outbox, Port: nil})

	rx, err := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox: outbox, ReviewPort: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 12, ResolveTarget: resolve, Authority: freshAuth,
	})
	if err != nil {
		t.Fatal(err)
	}
	gate := adaptertest.FinalizedGate(t)

	// Row 1: Allow x Allow.
	scope1 := mater.Scope{Tenant: ns, Application: "nec-r1", Subject: lp.SwarmID, Kind: mater.Obligation}
	st1, _ := ada.OpenDurableStore(filepath.Join(t.TempDir(), "st1"), scope1, 100)
	ch1, err := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: st1, Manifest: ada.DefaultCommitmentManifest(scope1, "v1", nil),
		Receiver: rx, ExpectedIssuer: "ada-nectere", SlotCeiling: 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	stop1 := a02RunHost(t, ch1)
	inAllow := a02CommitmentIntake("cmt-allow", 12, 100, 20, kernel.SourceValid, true, false)
	k1, _, _, _ := ch1.BuildCommitmentRequest("op", "r1", inAllow)
	_, _, _ = ch1.Submit("op", "r1", inAllow)
	a02Wait(t, "r1 slot", func() bool { return len(st1.Slots()) == 1 })
	sl1 := st1.Slots()[0]
	dec1, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: ch1, Gate: gate, Proof: mater.NewPurposeProof(scope1, ada.PurposeFollowup, sl1.InputDigest),
		Duty: adanectere.DutyCommitted, Envelope: a02Env(ns, principal, lp.SwarmID, sl1.OperationID, projAllow.Slot.SlotID, "lbl"),
		OperationID: sl1.OperationID, RequestKey: k1, Authority: freshAuth,
	})
	if err != nil || !dec1.Dispatched || dec1.Outcome != adanectere.VetoAllow || cp.RepairCalls() != 1 || st1.Budget().Spent() != 12 || st1.Budget().Held() != 0 {
		t.Fatalf("row1 failed: dec=%+v err=%v repairs=%d spent=%d held=%d", dec1, err, cp.RepairCalls(), st1.Budget().Spent(), st1.Budget().Held())
	}
	stop1()

	// Rows 2-4 + Row 5 subcases against projBlocked (0 mutations).
	scopeM := mater.Scope{Tenant: ns, Application: "nec-rm", Subject: lp.SwarmID, Kind: mater.Obligation}
	stM, _ := ada.OpenDurableStore(filepath.Join(t.TempDir(), "stm"), scopeM, 100)
	chM, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: stM, Manifest: ada.DefaultCommitmentManifest(scopeM, "v1", nil),
		Receiver: rx, ExpectedIssuer: "ada-nectere", SlotCeiling: 50,
	})
	stopM := a02RunHost(t, chM)
	inBlk := a02CommitmentIntake("cmt-blocked", 12, 100, 50, kernel.SourceValid, true, false)
	kM, _, _, _ := chM.BuildCommitmentRequest("op", "rm", inBlk)
	_, _, _ = chM.Submit("op", "rm", inBlk)
	a02Wait(t, "rm slot", func() bool { return len(stM.Slots()) == 1 })
	slM := stM.Slots()[0]
	proofM := mater.NewPurposeProof(scopeM, ada.PurposeFollowup, slM.InputDigest)
	blkTarget := targets["cmt-blocked"]
	evalNow := pinnedAt.Add(maxAge)

	inDeny := a02CommitmentIntake("cmt-deny", 12, 100, 50, kernel.SourceValid, false, false)
	inRev := a02CommitmentIntake("cmt-rev", 12, 100, 50, kernel.SourceValid, true, true)
	inMiss := a02CommitmentIntake("cmt-miss", 12, 100, 50, kernel.SourceMissing, true, false)

	d2, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: chM, Duty: adanectere.DutyAdmission, Intake: &inDeny, ActionTarget: &blkTarget,
		Envelope: a02Env(ns, principal, lp.SwarmID, "", projBlocked.Slot.SlotID, "r2"), Authority: freshAuth, Now: evalNow,
	})
	if err != nil || d2.Outcome != adanectere.VetoRefuse || d2.Dispatched || d2.AdaReason != "permission_denied" {
		t.Fatalf("row2 = (%+v, %v)", d2, err)
	}

	for label, auth := range map[string]adanectere.RuntimeAuthority{"401": deny401Auth, "403": deny403Auth} {
		d3, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
			Host: chM, Gate: gate, Proof: proofM, Duty: adanectere.DutyCommitted,
			OperationID: slM.OperationID, RequestKey: kM,
			Envelope:  a02Env(ns, principal, lp.SwarmID, slM.OperationID, projBlocked.Slot.SlotID, "r3-"+label),
			Authority: auth, Now: evalNow,
		})
		if err != nil || d3.Outcome != adanectere.VetoRefuse || d3.Dispatched || !strings.Contains(d3.RuntimeReason, "runtime_auth_denied") {
			t.Fatalf("row3(%s) = (%+v, %v)", label, d3, err)
		}
		if rx.BlockedReason(slM.OperationID) == "" {
			t.Fatalf("row3(%s) discarded BlockedReason", label)
		}
		if cur, _ := chM.LookupSlot(slM.OperationID); cur.Status != ada.SlotPlanned {
			t.Fatalf("row3(%s) slot stuck in %s, want planned", label, cur.Status)
		}
	}

	d4, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: chM, Duty: adanectere.DutyAdmission, Intake: &inRev, ActionTarget: &blkTarget,
		Envelope: a02Env(ns, principal, lp.SwarmID, "", projBlocked.Slot.SlotID, "r4"), Authority: deny403Auth, Now: evalNow,
	})
	if err != nil || d4.Outcome != adanectere.VetoRefuse || d4.Dispatched ||
		d4.AdaReason != "permission_revoked" || !strings.Contains(d4.RuntimeReason, "runtime_auth_denied") || len(d4.RetainedReasons) != 2 {
		t.Fatalf("row4 = (%+v, %v)", d4, err)
	}

	subcases := []struct {
		name string
		req  adanectere.DispatchVetoRequest
		want adanectere.VetoOutcome
	}{
		{"ada_miss_allow_adm", adanectere.DispatchVetoRequest{Duty: adanectere.DutyAdmission, Intake: &inMiss, ActionTarget: &blkTarget, Authority: freshAuth}, adanectere.VetoAbstain},
		{"ada_miss_refuse_adm", adanectere.DispatchVetoRequest{Duty: adanectere.DutyAdmission, Intake: &inMiss, ActionTarget: &blkTarget, Authority: deny401Auth}, adanectere.VetoAbstain},
		{"ada_miss_allow_cmt", adanectere.DispatchVetoRequest{Duty: adanectere.DutyCommitted, OperationID: "no-such-op", ActionTarget: &blkTarget, Authority: freshAuth}, adanectere.VetoHold},
		{"ada_miss_refuse_cmt", adanectere.DispatchVetoRequest{Duty: adanectere.DutyCommitted, OperationID: "no-such-op", ActionTarget: &blkTarget, Authority: deny403Auth}, adanectere.VetoHold},
		{"ada_stale_allow_adm", adanectere.DispatchVetoRequest{Duty: adanectere.DutyAdmission, Intake: &inBlk, ActionTarget: &blkTarget, AdaExpiresAt: evalNow, Authority: freshAuth}, adanectere.VetoAbstain},
		{"ada_stale_refuse_adm", adanectere.DispatchVetoRequest{Duty: adanectere.DutyAdmission, Intake: &inBlk, ActionTarget: &blkTarget, AdaExpiresAt: evalNow, Authority: deny401Auth}, adanectere.VetoAbstain},
		{"ada_stale_allow_cmt", adanectere.DispatchVetoRequest{Duty: adanectere.DutyCommitted, OperationID: slM.OperationID, RequestKey: kM, AdaExpiresAt: evalNow, Authority: freshAuth}, adanectere.VetoHold},
		{"ada_stale_refuse_cmt", adanectere.DispatchVetoRequest{Duty: adanectere.DutyCommitted, OperationID: slM.OperationID, RequestKey: kM, AdaExpiresAt: evalNow, Authority: deny403Auth}, adanectere.VetoHold},
		{"rt_miss_allow_adm", adanectere.DispatchVetoRequest{Duty: adanectere.DutyAdmission, Intake: &inBlk, ActionTarget: &blkTarget, Authority: missAuth}, adanectere.VetoAbstain},
		{"rt_miss_refuse_adm", adanectere.DispatchVetoRequest{Duty: adanectere.DutyAdmission, Intake: &inDeny, ActionTarget: &blkTarget, Authority: missAuth}, adanectere.VetoAbstain},
		{"rt_miss_allow_cmt", adanectere.DispatchVetoRequest{Duty: adanectere.DutyCommitted, OperationID: slM.OperationID, RequestKey: kM, Authority: missAuth}, adanectere.VetoHold},
		{"rt_miss_refuse_cmt", adanectere.DispatchVetoRequest{Duty: adanectere.DutyCommitted, AdaOverride: &adanectere.SideAssessment{Verdict: adanectere.VerdictRefuse, Reason: "r"}, OperationID: slM.OperationID, Authority: missAuth}, adanectere.VetoHold},
		{"rt_stale_allow_adm", adanectere.DispatchVetoRequest{Duty: adanectere.DutyAdmission, Intake: &inBlk, ActionTarget: &blkTarget, Authority: staleAuth}, adanectere.VetoAbstain},
		{"rt_stale_refuse_adm", adanectere.DispatchVetoRequest{Duty: adanectere.DutyAdmission, Intake: &inRev, ActionTarget: &blkTarget, Authority: staleAuth}, adanectere.VetoAbstain},
		{"rt_stale_allow_cmt", adanectere.DispatchVetoRequest{Duty: adanectere.DutyCommitted, OperationID: slM.OperationID, RequestKey: kM, Authority: staleAuth}, adanectere.VetoHold},
		{"rt_stale_refuse_cmt", adanectere.DispatchVetoRequest{Duty: adanectere.DutyCommitted, AdaOverride: &adanectere.SideAssessment{Verdict: adanectere.VerdictRefuse, Reason: "r"}, OperationID: slM.OperationID, Authority: staleAuth}, adanectere.VetoHold},
	}
	for _, sc := range subcases {
		sc.req.Host = chM
		sc.req.Gate = gate
		sc.req.Proof = proofM
		sc.req.Now = evalNow
		sc.req.Envelope = a02Env(ns, principal, lp.SwarmID, sc.req.OperationID, projBlocked.Slot.SlotID, sc.name)
		got, gerr := rx.DispatchWithVeto(ctx, sc.req)
		if gerr != nil || got.Outcome != sc.want || got.Dispatched {
			t.Fatalf("%s: got=(%+v, %v), want outcome=%s dispatched=false", sc.name, got, gerr, sc.want)
		}
		if sc.want == adanectere.VetoHold && !got.KeepReservation {
			t.Fatalf("%s: Hold must keep reservation", sc.name)
		}
	}

	clk.Advance(-time.Nanosecond)
	freshAdm, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: chM, Duty: adanectere.DutyAdmission, Intake: &inBlk, ActionTarget: &blkTarget,
		AdaExpiresAt: evalNow, Now: evalNow.Add(-time.Nanosecond),
		Envelope: a02Env(ns, principal, lp.SwarmID, "", projBlocked.Slot.SlotID, "before-exp"), Authority: staleAuth,
	})
	if err != nil || freshAdm.Outcome != adanectere.VetoAllow {
		t.Fatalf("-1ns boundary = (%+v, %v), want allow", freshAdm, err)
	}
	clk.Advance(time.Nanosecond)

	if cp.RepairCalls() != 1 || unauth401.RepairCalls() != 0 || unauth403.RepairCalls() != 0 || rx.Executions(slM.OperationID) != 0 {
		t.Fatalf("unexpected mutation: cp=%d 401=%d 403=%d execs=%d", cp.RepairCalls(), unauth401.RepairCalls(), unauth403.RepairCalls(), rx.Executions(slM.OperationID))
	}
	if _, found, _ := outbox.LookupAction(ctx, adanectere.DecisionIDForOperation(slM.OperationID), slM.OperationID); found {
		t.Fatalf("vetoed op %s wrote row to OutboxStore", slM.OperationID)
	}

	// Direct Send defense-in-depth + BlockedReason preservation.
	rxDeny, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox: outbox, ReviewPort: unauth403, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 12, ResolveTarget: resolve, Authority: deny403Auth,
	})
	if _, err := rxDeny.Send(ctx, slM); !errors.Is(err, adanectere.ErrRuntimeAuthorityDenied) {
		t.Fatalf("direct Send with deny authority err = %v, want ErrRuntimeAuthorityDenied", err)
	}
	if _, found, _ := outbox.LookupAction(ctx, adanectere.DecisionIDForOperation(slM.OperationID), slM.OperationID); found {
		t.Fatalf("direct Send wrote row to OutboxStore despite deny authority")
	}

	stub := adaptertest.NewStubReviewPort(evnectere.RepairBlocked, "rp-blk-nec")
	stub.SetOutcome(evnectere.RepairBlocked, "rp-blk-nec", "nectere_witness_dissent")
	rxStub, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{Outbox: outbox, ReviewPort: stub, DefaultSwarmID: lp.SwarmID, DefaultCost: 10})
	if rcpt, err := rxStub.Send(ctx, ada.OutboxSlot{OperationID: "op-blk-nec", MaxCost: 10}); err != nil || !rcpt.Rejected {
		t.Fatalf("RepairBlocked send = (%+v, %v)", rcpt, err)
	}
	if why := rxStub.BlockedReason("op-blk-nec"); why != "nectere_witness_dissent" {
		t.Fatalf("BlockedReason = %q, want nectere_witness_dissent", why)
	}

	// Envelope validation & tenant isolation.
	badEnv := a02Env(ns, principal, lp.SwarmID, slM.OperationID, projBlocked.Slot.SlotID, "x")
	badEnv.Schema = "bad/v0"
	if badDec, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{Host: chM, Duty: adanectere.DutyAdmission, Envelope: badEnv}); !errors.Is(err, adanectere.ErrInvalidAuthorityEnvelope) || badDec.RuntimeVerdict == adanectere.VerdictAllow {
		t.Fatalf("bad schema = (%+v, %v), want ErrInvalidAuthorityEnvelope without VerdictAllow", badDec, err)
	}
	wrongNS := a02Env("other-tenant", principal, lp.SwarmID, slM.OperationID, projBlocked.Slot.SlotID, "x")
	if badDec, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{Host: chM, Duty: adanectere.DutyAdmission, Envelope: wrongNS}); !errors.Is(err, adanectere.ErrInvalidAuthorityEnvelope) || badDec.RuntimeVerdict == adanectere.VerdictAllow {
		t.Fatalf("mismatched namespace = (%+v, %v), want ErrInvalidAuthorityEnvelope", badDec, err)
	}
	wrongIssuerEnv := a02Env(ns, principal, lp.SwarmID, slM.OperationID, projBlocked.Slot.SlotID, "x")
	wrongIssuerEnv.OwnerIssuer = "forged-issuer"
	if _, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{Host: chM, Duty: adanectere.DutyAdmission, Envelope: wrongIssuerEnv}); !errors.Is(err, adanectere.ErrAuthorityOwnershipFenced) {
		t.Fatalf("mismatched envelope OwnerIssuer err = %v, want ErrAuthorityOwnershipFenced", err)
	}
	wrongEpochEnv := a02Env(ns, principal, lp.SwarmID, slM.OperationID, projBlocked.Slot.SlotID, "x")
	wrongEpochEnv.OwnerEpoch = stM.Fence().OwnerEpoch + 7
	if _, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{Host: chM, Duty: adanectere.DutyAdmission, Envelope: wrongEpochEnv}); !errors.Is(err, adanectere.ErrAuthorityOwnershipFenced) {
		t.Fatalf("mismatched envelope OwnerEpoch err = %v, want ErrAuthorityOwnershipFenced", err)
	}
	// Blank or unknown Duty on an otherwise valid planned slot must be rejected before evaluation
	// with zero probes, zero sends, zero LastAuthority writes, and slot/holds untouched.
	var badDutyProbes atomic.Int64
	probeCountingAllow := adanectere.RuntimeAuthorityFunc(func(context.Context, adanectere.AuthorityRequest) adanectere.SideAssessment {
		badDutyProbes.Add(1)
		return adanectere.SideAssessment{Verdict: adanectere.VerdictAllow, Reason: "ok"}
	})
	for _, badDuty := range []adanectere.DutyType{"", " ", " committed ", "bogus"} {
		beforeRepairs := cp.RepairCalls()
		beforeHeld := stM.Budget().Held()
		beforeSpent := stM.Budget().Spent()
		beforeAuth, beforeAuthOK := rx.LastAuthority(slM.OperationID)
		badDec, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
			Host: chM, Gate: gate, Proof: proofM, Duty: badDuty,
			OperationID: slM.OperationID, RequestKey: kM,
			Envelope:  a02Env(ns, principal, lp.SwarmID, slM.OperationID, projBlocked.Slot.SlotID, "bad-duty"),
			Authority: probeCountingAllow, Now: evalNow,
		})
		if !errors.Is(err, adanectere.ErrInvalidDutyType) || badDec.Allowed || badDec.Dispatched || badDec.Outcome != adanectere.VetoRefuse || badDec.RuntimeVerdict == adanectere.VerdictAllow {
			t.Fatalf("bad duty %q = (%+v, %v), want ErrInvalidDutyType without allow/dispatch", badDuty, badDec, err)
		}
		if afterAuth, afterAuthOK := rx.LastAuthority(slM.OperationID); afterAuthOK != beforeAuthOK || afterAuth != beforeAuth {
			t.Fatalf("bad duty %q mutated LastAuthority: before=(%+v,%v) after=(%+v,%v)", badDuty, beforeAuth, beforeAuthOK, afterAuth, afterAuthOK)
		}
		if badDutyProbes.Load() != 0 || cp.RepairCalls() != beforeRepairs || rx.Executions(slM.OperationID) != 0 {
			t.Fatalf("bad duty %q probed=%d repairs=%d execs=%d, want 0/unchanged/0", badDuty, badDutyProbes.Load(), cp.RepairCalls()-beforeRepairs, rx.Executions(slM.OperationID))
		}
		if cur, _ := stM.SlotByID(slM.OperationID); cur.Status != ada.SlotPlanned || cur.HoldReleased || stM.Budget().Held() != beforeHeld || stM.Budget().Spent() != beforeSpent {
			t.Fatalf("bad duty %q mutated slot/budget: slot=%+v held=%d spent=%d", badDuty, cur, stM.Budget().Held(), stM.Budget().Spent())
		}
	}
	// Terminal slot status is refused by AssessAdaSlot.
	if term := adanectere.AssessAdaSlot(ch1, k1, sl1.OperationID, gate, mater.NewPurposeProof(scope1, ada.PurposeFollowup, sl1.InputDigest), evalNow, time.Time{}); term.Verdict != adanectere.VerdictRefuse {
		t.Fatalf("AssessAdaSlot on applied slot = %+v, want refuse", term)
	}

	// Sanitization across both retained reasons, LastAuthority, and BlockedReason for Unicode-prefix, quoted, and multiple markers.
	const sanOp = "op-nec-sanitize"
	sanAuth := adanectere.RuntimeAuthorityFunc(func(context.Context, adanectere.AuthorityRequest) adanectere.SideAssessment {
		return adanectere.SideAssessment{Verdict: adanectere.VerdictRefuse, Reason: "\u0130 bearer 'nec-rt-1'; BEARER=\"nec rt 2\""}
	})
	sanAda := adanectere.SideAssessment{Verdict: adanectere.VerdictRefuse, Reason: "\u212a Bearer nec-ada-1 token=\"nec-ada-2\""}
	sanDec, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: chM, Duty: adanectere.DutyAdmission, OperationID: sanOp, ActionTarget: &blkTarget,
		Envelope: a02Env(ns, principal, lp.SwarmID, sanOp, projBlocked.Slot.SlotID, "san"), AdaOverride: &sanAda, Authority: sanAuth,
	})
	if err != nil || sanDec.Outcome != adanectere.VetoRefuse || len(sanDec.RetainedReasons) != 2 {
		t.Fatalf("sanitize Refuse x Refuse = (%+v, %v)", sanDec, err)
	}
	lastAuth, ok := rx.LastAuthority(sanOp)
	if !ok {
		t.Fatalf("LastAuthority(%q) missing", sanOp)
	}
	for _, field := range []string{sanDec.AdaReason, sanDec.RuntimeReason, sanDec.CombinedReason, sanDec.RetainedReasons[0], sanDec.RetainedReasons[1], lastAuth.Reason, rx.BlockedReason(sanOp)} {
		for _, sec := range []string{"nec-ada-1", "nec-ada-2", "nec-rt-1", "nec rt 2"} {
			if strings.Contains(field, sec) {
				t.Fatalf("nectere reason leaked %q in %q", sec, field)
			}
		}
	}
	stopM()

	// TOCTOU race inside AfterMarkSending.
	for _, mode := range []string{"refuse", "stale"} {
		t.Run("toctou_"+mode, func(t *testing.T) {
			var toggled atomic.Bool
			togAuth := adanectere.RuntimeAuthorityFunc(func(context.Context, adanectere.AuthorityRequest) adanectere.SideAssessment {
				if !toggled.Load() {
					return adanectere.SideAssessment{Verdict: adanectere.VerdictAllow}
				}
				if mode == "refuse" {
					return adanectere.SideAssessment{Verdict: adanectere.VerdictRefuse, Reason: "revoked_mid_dispatch"}
				}
				return adanectere.SideAssessment{Verdict: adanectere.VerdictStale, Reason: "stale_mid_dispatch"}
			})
			rxT, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{
				Outbox: outbox, ReviewPort: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
				CallerPrincipal: principal, DefaultCost: 12, ResolveTarget: resolve, Authority: togAuth,
			})
			sc := mater.Scope{Tenant: ns, Application: "toctou-" + mode, Subject: lp.SwarmID, Kind: mater.Obligation}
			ds, _ := ada.OpenDurableStore(filepath.Join(t.TempDir(), "ds"), sc, 100)
			ch, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
				Store: ds, Manifest: ada.DefaultCommitmentManifest(sc, "v1", nil),
				Receiver: rxT, ExpectedIssuer: "ada-nectere", SlotCeiling: 50,
				Faults: &ada.ObligationFaults{AfterMarkSending: func(string) error { toggled.Store(true); return nil }},
			})
			stop := a02RunHost(t, ch)
			in := a02CommitmentIntake("cmt-blocked", 12, 100, 50, kernel.SourceValid, true, false)
			k, _, _, _ := ch.BuildCommitmentRequest("op", "rt", in)
			_, _, _ = ch.Submit("op", "rt", in)
			a02Wait(t, "toctou slot", func() bool { return len(ds.Slots()) == 1 })
			sl := ds.Slots()[0]
			before := cp.RepairCalls()
			dec, err := rxT.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
				Host: ch, Gate: gate, Proof: mater.NewPurposeProof(sc, ada.PurposeFollowup, sl.InputDigest),
				Duty: adanectere.DutyCommitted, OperationID: sl.OperationID, RequestKey: k,
				Envelope: a02Env(ns, principal, lp.SwarmID, sl.OperationID, projBlocked.Slot.SlotID, "t"), Authority: togAuth,
			})
			if err != nil || dec.Dispatched || cp.RepairCalls() != before {
				t.Fatalf("toctou %s: dec=%+v err=%v", mode, dec, err)
			}
			cur, _ := ch.LookupSlot(sl.OperationID)
			if mode == "refuse" && (!cur.HoldReleased || ds.Budget().Held() != 0) {
				t.Fatalf("toctou refuse slot=%+v held=%d", cur, ds.Budget().Held())
			}
			if mode == "stale" && (cur.HoldReleased || ds.Budget().Held() != 12) {
				t.Fatalf("toctou stale slot=%+v held=%d", cur, ds.Budget().Held())
			}
			stop()
		})
	}
}

func TestA02OneSideOfflineAndRecovery(t *testing.T) {
	ctx := t.Context()
	const (
		ns        = "tenant-off"
		principal = "ada-nec-off"
		bearer    = "nec-off-token"
	)
	lp := loopbacktest.StartLoopbackPort(t, principal, bearer)
	proj := lp.CreateRepairableSlot(t, "nec-offline-task", "deliv-off", "loss_off")

	var return503 atomic.Bool
	handler, closeSrv, err := lp.Host.NewHTTPHandler(bearer, map[string][]string{principal: {lp.SwarmID}})
	if err != nil {
		t.Fatal(err)
	}
	defer closeSrv()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if return503.Load() {
			http.Error(w, `{"error":"service unavailable"}`, http.StatusServiceUnavailable)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	defer srv.Close()
	httpPort, _ := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL: srv.URL, BearerToken: bearer, CallerPrincipal: principal, HTTPClient: srv.Client(),
	})
	cp := adaptertest.NewCountingReviewPort(httpPort)

	obPath := filepath.Join(t.TempDir(), "outbox.db")
	ob1, err := turnloopapi.OpenOutboxStore(ctx, obPath)
	if err != nil {
		t.Fatal(err)
	}
	payload := a02ActionFromProj(ns, lp.SwarmID, proj, "off")
	resolve := func(_ context.Context, _ ada.OutboxSlot) (adanectere.ActionPayload, bool, error) {
		return payload, true, nil
	}
	auth1 := adanectere.NewPortAuthority(adanectere.PortAuthorityConfig{Outbox: ob1, Port: cp, RequireRepairCap: true})
	rx1, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox: ob1, ReviewPort: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 12, ResolveTarget: resolve, Authority: auth1,
	})

	scope := mater.Scope{Tenant: ns, Application: "nec-off", Subject: lp.SwarmID, Kind: mater.Obligation}
	ds, _ := ada.OpenDurableStore(filepath.Join(t.TempDir(), "ds"), scope, 100)
	ch1, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds, Manifest: ada.DefaultCommitmentManifest(scope, "v1", nil),
		Receiver: rx1, ExpectedIssuer: "ada-nectere", SlotCeiling: 50,
	})
	stop1 := a02RunHost(t, ch1)
	in := a02CommitmentIntake("cmt-off", 12, 100, 50, kernel.SourceValid, true, false)
	key, _, _, _ := ch1.BuildCommitmentRequest("op", "req-off", in)
	_, _, _ = ch1.Submit("op", "req-off", in)
	a02Wait(t, "off slot", func() bool { return len(ds.Slots()) == 1 })
	sl := ds.Slots()[0]
	gate := adaptertest.FinalizedGate(t)
	proof := mater.NewPurposeProof(scope, ada.PurposeFollowup, sl.InputDigest)
	env := a02Env(ns, principal, lp.SwarmID, sl.OperationID, proj.Slot.SlotID, "off")

	// 503 offline -> Hold / Abstain.
	return503.Store(true)
	if d, err := rx1.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: ch1, Gate: gate, Proof: proof, Duty: adanectere.DutyCommitted, OperationID: sl.OperationID, RequestKey: key, Envelope: env, Authority: auth1,
	}); err != nil || d.Outcome != adanectere.VetoHold || d.Dispatched || cp.RepairCalls() != 0 {
		t.Fatalf("503 = (%+v, %v)", d, err)
	}
	return503.Store(false)

	// Ada unavailable (nil) -> Hold, 0 dispatch.
	if d, err := rx1.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: nil, Duty: adanectere.DutyCommitted, OperationID: sl.OperationID, ActionTarget: &payload, Envelope: env, Authority: auth1,
	}); err != nil || d.Outcome != adanectere.VetoHold || d.Dispatched {
		t.Fatalf("nil ada = (%+v, %v)", d, err)
	}

	// OutboxStore closed -> Hold, 0 dispatch; reopen -> recovers and settles.
	if err := ob1.Close(); err != nil {
		t.Fatal(err)
	}
	if d, err := rx1.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: ch1, Gate: gate, Proof: proof, Duty: adanectere.DutyCommitted, OperationID: sl.OperationID, RequestKey: key, Envelope: env, Authority: auth1,
	}); err != nil || d.Outcome != adanectere.VetoHold || d.Dispatched || !strings.Contains(d.RuntimeReason, "nectere_outbox_unavailable") {
		t.Fatalf("outbox closed = (%+v, %v)", d, err)
	}
	ob2, err := turnloopapi.OpenOutboxStore(ctx, obPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ob2.Close() }()
	auth2 := adanectere.NewPortAuthority(adanectere.PortAuthorityConfig{Outbox: ob2, Port: cp, RequireRepairCap: true})
	rx2, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox: ob2, ReviewPort: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 12, ResolveTarget: resolve, Authority: auth2,
	})
	stop1()
	ch2, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds, Manifest: ada.DefaultCommitmentManifest(scope, "v1", nil),
		Receiver: rx2, ExpectedIssuer: "ada-nectere", SlotCeiling: 50,
	})
	stop2 := a02RunHost(t, ch2)
	if d, err := rx2.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: ch2, Gate: gate, Proof: proof, Duty: adanectere.DutyCommitted, OperationID: sl.OperationID, RequestKey: key, Envelope: env, Authority: auth2,
	}); err != nil || !d.Dispatched || d.Outcome != adanectere.VetoAllow || cp.RepairCalls() != 1 {
		t.Fatalf("recovery = (%+v, %v) repairs=%d", d, err, cp.RepairCalls())
	}
	stop2()
}

func TestA02EvidenceCorrectedAfterAdmissionAndLateReceipt(t *testing.T) {
	ctx := t.Context()
	const (
		ns        = "tenant-corr"
		principal = "ada-nec-corr"
		bearer    = "nec-corr-token"
	)
	lp := loopbacktest.StartLoopbackPort(t, principal, bearer)
	cp := adaptertest.NewCountingReviewPort(lp.Client)
	proj := lp.CreateRepairableSlot(t, "nec-corr-task", "deliv-corr", "loss_corr")
	outbox, _ := turnloopapi.OpenOutboxStore(ctx, filepath.Join(t.TempDir(), "ob.db"))
	defer func() { _ = outbox.Close() }()

	payload := a02ActionFromProj(ns, lp.SwarmID, proj, "corr")
	resolve := func(_ context.Context, _ ada.OutboxSlot) (adanectere.ActionPayload, bool, error) {
		return payload, true, nil
	}
	auth := adanectere.NewPortAuthority(adanectere.PortAuthorityConfig{Outbox: outbox, Port: cp, RequireRepairCap: true})
	rx, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox: outbox, ReviewPort: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 14, ResolveTarget: resolve, Authority: auth,
	})

	dir := filepath.Join(t.TempDir(), "ds")
	scope := mater.Scope{Tenant: ns, Application: "nec-corr", Subject: lp.SwarmID, Kind: mater.Obligation}
	ds1, _ := ada.OpenDurableStore(dir, scope, 100)
	crashSettle := errors.New("crash after send before settle")
	ch1, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds1, Manifest: ada.DefaultCommitmentManifest(scope, "v1", nil),
		Receiver: rx, ExpectedIssuer: "ada-nectere", SlotCeiling: 50,
		Faults: &ada.ObligationFaults{AfterSendBeforeSettle: func(string, ada.DeliveryReceipt) error { return crashSettle }},
	})
	stop1 := a02RunHost(t, ch1)

	inMiss := a02CommitmentIntake("cmt-c", 14, 100, 50, kernel.SourceExpired, true, false)
	kMiss, _, _, _ := ch1.BuildCommitmentRequest("op", "req-0", inMiss)
	_, _, _ = ch1.Submit("op", "req-0", inMiss)
	a02Wait(t, "abstain", func() bool {
		d, ok := ch1.LookupDecision(kMiss)
		return ok && d.Assignment != nil && d.Assignment.Disposition == ada.DispositionAbstain
	})

	inOK := a02CommitmentIntake("cmt-c", 14, 100, 50, kernel.SourceValid, true, false)
	inOK.FollowUp = true
	kOK, _, _, _ := ch1.BuildCommitmentRequest("op", "req-1", inOK)
	_, _, _ = ch1.Submit("op", "req-1", inOK)
	a02Wait(t, "corrected slot", func() bool { return len(ds1.Slots()) == 1 })
	origOpID := ds1.Slots()[0].OperationID

	if _, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: ch1, Gate: adaptertest.FinalizedGate(t), Proof: mater.NewPurposeProof(scope, ada.PurposeFollowup, ds1.Slots()[0].InputDigest),
		Duty: adanectere.DutyCommitted, OperationID: origOpID, RequestKey: kOK,
		Envelope: a02Env(ns, principal, lp.SwarmID, origOpID, proj.Slot.SlotID, "corr"), Authority: auth,
	}); !errors.Is(err, crashSettle) || cp.RepairCalls() != 1 {
		t.Fatalf("dispatch err=%v repairs=%d", err, cp.RepairCalls())
	}
	stop1()

	ds2, _ := ada.OpenDurableStore(dir, scope, 100)
	ch2, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds2, Manifest: ada.DefaultCommitmentManifest(scope, "v2", []string{"plan"}),
		Receiver: rx, ExpectedIssuer: "ada-nectere", SlotCeiling: 10,
	})
	if adaSide := adanectere.AssessAdaAdmission(ch2, &inOK, time.Now().UTC(), time.Time{}); adaSide.Verdict != adanectere.VerdictRefuse {
		t.Fatalf("post-revoke admission = %+v, want refuse", adaSide)
	}

	lk, rcpt, err := rx.Lookup(ctx, origOpID)
	if err != nil || lk != effect.Applied || rcpt.OperationID != origOpID {
		t.Fatalf("Lookup = (%q, %+v, %v)", lk, rcpt, err)
	}
	settled, dec, err := ch2.ApplyLateReceipt(origOpID, rcpt, rx.Issuer(), true)
	if err != nil || dec.Outcome != obligation.OutcomeTransition || settled.Status != ada.SlotApplied || settled.OperationID != origOpID {
		t.Fatalf("ApplyLateReceipt = (%+v, %+v, %v)", settled, dec, err)
	}
	if cp.RepairCalls() != 1 || ds2.Budget().Spent() != 14 || ds2.Budget().Held() != 0 {
		t.Fatalf("post-settle repairs=%d spent=%d held=%d", cp.RepairCalls(), ds2.Budget().Spent(), ds2.Budget().Held())
	}

	// Verify Nectere DecisionIDForOperation(origOpID) + origOpID preserved in OutboxStore.
	act, found, err := outbox.LookupAction(ctx, adanectere.DecisionIDForOperation(origOpID), origOpID)
	if err != nil || !found || act.Status != turnloopapi.OutboxApplied || act.ActionID != origOpID {
		t.Fatalf("outbox action = (%+v, %v, %v)", act, found, err)
	}
	if _, dupDec, err := ch2.ApplyLateReceipt(origOpID, rcpt, rx.Issuer(), true); err != nil || dupDec.Outcome != obligation.OutcomeIdempotent {
		t.Fatalf("duplicate = (%+v, %v)", dupDec, err)
	}
	conflict := rcpt
	conflict.ActualCost = 9
	if _, _, err := ch2.ApplyLateReceipt(origOpID, conflict, rx.Issuer(), true); !errors.Is(err, ada.ErrReceiptConflict) && !errors.Is(err, obligation.ErrReceiptConflict) {
		t.Fatalf("conflict err = %v", err)
	}
}

func TestA02IndependentStoreRestarts(t *testing.T) {
	ctx := t.Context()
	const (
		ns        = "tenant-rst"
		principal = "ada-nec-rst"
		bearer    = "nec-rst-token"
	)
	root := t.TempDir()
	hostDir := filepath.Join(root, "nectere-host")
	obPath := filepath.Join(root, "outbox.db")
	dsDir := filepath.Join(root, "ada-ds")

	rh1, err := turnloopapi.OpenReviewHost(hostDir)
	if err != nil {
		t.Fatal(err)
	}
	sw, err := rh1.InitLocalSwarm(ctx, "Nectere Restart", "Independent store restarts")
	if err != nil {
		t.Fatal(err)
	}
	projHeld, err := rh1.CreateRepairableSlot(ctx, sw.SwarmID, "rst-held", "d1", "loss1")
	if err != nil {
		t.Fatal(err)
	}
	projFly, err := rh1.CreateRepairableSlot(ctx, sw.SwarmID, "rst-fly", "d2", "loss2")
	if err != nil {
		t.Fatal(err)
	}
	mountHTTP := func(h *turnloopapi.ReviewHost) (*httptest.Server, func(), evnectere.ReviewPort) {
		hd, closeSrv, merr := h.NewHTTPHandler(bearer, map[string][]string{principal: {sw.SwarmID}})
		if merr != nil {
			t.Fatal(merr)
		}
		ts := httptest.NewServer(hd)
		cl, cerr := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
			BaseURL: ts.URL, BearerToken: bearer, CallerPrincipal: principal, HTTPClient: ts.Client(),
		})
		if cerr != nil {
			t.Fatal(cerr)
		}
		return ts, closeSrv, cl
	}
	ts1, closeSrv1, cl1 := mountHTTP(rh1)
	swPort := &a02SwitchablePort{}
	swPort.Set(cl1)
	cp := adaptertest.NewCountingReviewPort(swPort)

	ob1, err := turnloopapi.OpenOutboxStore(ctx, obPath)
	if err != nil {
		t.Fatal(err)
	}
	targets := map[string]adanectere.ActionPayload{
		"cmt-held": a02ActionFromProj(ns, sw.SwarmID, projHeld, "held"),
		"cmt-fly":  a02ActionFromProj(ns, sw.SwarmID, projFly, "fly"),
	}
	resolve := func(_ context.Context, sl ada.OutboxSlot) (adanectere.ActionPayload, bool, error) {
		fr, _ := adanectere.DecodeFollowupRequest(sl)
		tp, ok := targets[fr.CommitmentID]
		return tp, ok, nil
	}
	var denyHeld atomic.Bool
	denyHeld.Store(true)
	newRx := func(ob *turnloopapi.OutboxStore) (*adanectere.Receiver, adanectere.RuntimeAuthority) {
		base := adanectere.NewPortAuthority(adanectere.PortAuthorityConfig{Outbox: ob, Port: cp, RequireRepairCap: true})
		auth := adanectere.RuntimeAuthorityFunc(func(c context.Context, req adanectere.AuthorityRequest) adanectere.SideAssessment {
			if denyHeld.Load() && req.Repair.Subject.TaskName == "rst-held" {
				return adanectere.SideAssessment{Verdict: adanectere.VerdictMissing, Reason: "held_pending_peer"}
			}
			return base.CheckAuthority(c, req)
		})
		r, rerr := adanectere.NewReceiver(adanectere.ReceiverConfig{
			Outbox: ob, ReviewPort: cp, Namespace: ns, DefaultSwarmID: sw.SwarmID,
			CallerPrincipal: principal, DefaultCost: 11, ResolveTarget: resolve, Authority: auth,
		})
		if rerr != nil {
			t.Fatal(rerr)
		}
		return r, auth
	}
	rx1, auth1 := newRx(ob1)

	scope := mater.Scope{Tenant: ns, Application: "nec-rst", Subject: sw.SwarmID, Kind: mater.Obligation}
	ds1, _ := ada.OpenDurableStore(dsDir, scope, 100)
	crashSettle := errors.New("interrupt fly before settle")
	ch1, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds1, Manifest: ada.DefaultCommitmentManifest(scope, "v1", nil),
		Receiver: rx1, ExpectedIssuer: "ada-nectere", SlotCeiling: 50,
		Faults: &ada.ObligationFaults{AfterSendBeforeSettle: func(string, ada.DeliveryReceipt) error { return crashSettle }},
	})
	stop1 := a02RunHost(t, ch1)
	inFly := a02CommitmentIntake("cmt-fly", 11, 100, 50, kernel.SourceValid, true, false)
	kFly, _, _, _ := ch1.BuildCommitmentRequest("op", "fly", inFly)
	_, _, _ = ch1.Submit("op", "fly", inFly)
	a02Wait(t, "fly slot", func() bool { return len(ds1.Slots()) == 1 })
	opFly := ds1.Slots()[0].OperationID
	gate := adaptertest.FinalizedGate(t)
	if _, err := rx1.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: ch1, Gate: gate, Proof: mater.NewPurposeProof(scope, ada.PurposeFollowup, ds1.Slots()[0].InputDigest),
		Duty: adanectere.DutyCommitted, OperationID: opFly, RequestKey: kFly,
		Envelope: a02Env(ns, principal, sw.SwarmID, opFly, projFly.Slot.SlotID, "fly"), Authority: auth1,
	}); !errors.Is(err, crashSettle) {
		t.Fatalf("fly err=%v", err)
	}
	if _, err := ds1.HoldSlot(opFly, false, effect.Hold); err != nil {
		t.Fatal(err)
	}
	inHeld := a02CommitmentIntake("cmt-held", 11, 100, 50, kernel.SourceValid, true, false)
	kHeld, _, _, _ := ch1.BuildCommitmentRequest("op", "held", inHeld)
	_, _, _ = ch1.Submit("op", "held", inHeld)
	a02Wait(t, "held slot", func() bool { return len(ds1.Slots()) == 2 })
	slHeld := ds1.Slots()[1]
	if d, err := rx1.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: ch1, Gate: gate, Proof: mater.NewPurposeProof(scope, ada.PurposeFollowup, slHeld.InputDigest),
		Duty: adanectere.DutyCommitted, OperationID: slHeld.OperationID, RequestKey: kHeld,
		Envelope: a02Env(ns, principal, sw.SwarmID, slHeld.OperationID, projHeld.Slot.SlotID, "held"), Authority: auth1,
	}); err != nil || d.Outcome != adanectere.VetoHold || d.Dispatched {
		t.Fatalf("held = (%+v, %v)", d, err)
	}

	// 1. Restart Ada DurableStore ALONE (ob1 and rh1 remain open).
	stop1()
	ds2, err := ada.OpenDurableStore(dsDir, scope, 100)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := ds2.SlotByID(opFly); got.Status != ada.SlotHeld || got.HoldReleased {
		t.Fatalf("after Ada restart: fly = %+v", got)
	}

	// 2. Restart Nectere OutboxStore ALONE (ds2 and rh1 remain open).
	if err := ob1.Close(); err != nil {
		t.Fatal(err)
	}
	ob2, err := turnloopapi.OpenOutboxStore(ctx, obPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ob2.Close() }()
	rx2, auth2 := newRx(ob2)

	// 3. Restart Nectere ReviewHost + HTTP server ALONE (ds2 and ob2 remain open).
	ts1.Close()
	closeSrv1()
	if err := rh1.Close(); err != nil {
		t.Fatal(err)
	}
	rh2, err := turnloopapi.OpenReviewHost(hostDir)
	if err != nil {
		t.Fatalf("reopen ReviewHost: %v", err)
	}
	defer func() { _ = rh2.Close() }()
	ts2, closeSrv2, cl2 := mountHTTP(rh2)
	defer func() {
		ts2.Close()
		closeSrv2()
	}()
	swPort.Set(cl2)

	ch2, err := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds2, Manifest: ada.DefaultCommitmentManifest(scope, "v1", nil),
		Receiver: rx2, ExpectedIssuer: "ada-nectere", SlotCeiling: 50,
	})
	if err != nil {
		t.Fatal(err)
	}
	lk, rcpt, err := rx2.Lookup(ctx, opFly)
	if err != nil || lk != effect.Applied || rcpt.OperationID != opFly {
		t.Fatalf("Lookup(opFly) after restarts = (%q, %+v, %v)", lk, rcpt, err)
	}
	if _, _, err := ch2.ApplyLateReceipt(opFly, rcpt, rx2.Issuer(), true); err != nil {
		t.Fatalf("ApplyLateReceipt(opFly): %v", err)
	}
	denyHeld.Store(false)
	if d, err := rx2.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: ch2, Gate: gate, Proof: mater.NewPurposeProof(scope, ada.PurposeFollowup, slHeld.InputDigest),
		Duty: adanectere.DutyCommitted, OperationID: slHeld.OperationID, RequestKey: kHeld,
		Envelope: a02Env(ns, principal, sw.SwarmID, slHeld.OperationID, projHeld.Slot.SlotID, "held"), Authority: auth2,
	}); err != nil || !d.Dispatched || d.Outcome != adanectere.VetoAllow {
		t.Fatalf("slHeld after restart = (%+v, %v)", d, err)
	}
	if cp.RepairCalls() != 2 || ds2.Budget().Spent() != 22 || ds2.Budget().Held() != 0 {
		t.Fatalf("final repairs=%d spent=%d held=%d", cp.RepairCalls(), ds2.Budget().Spent(), ds2.Budget().Held())
	}
}

func TestA02ChangeAfterEligibilityBeforeDispatchAndOwnershipFence(t *testing.T) {
	ctx := t.Context()
	const (
		ns        = "tenant-chg"
		principal = "ada-nec-chg"
		bearer    = "nec-chg-token"
	)
	lp := loopbacktest.StartLoopbackPort(t, principal, bearer)
	cp := adaptertest.NewCountingReviewPort(lp.Client)
	proj := lp.CreateRepairableSlot(t, "nec-chg-task", "deliv-chg", "loss_chg")
	outbox, _ := turnloopapi.OpenOutboxStore(ctx, filepath.Join(t.TempDir(), "ob.db"))
	defer func() { _ = outbox.Close() }()

	payload := a02ActionFromProj(ns, lp.SwarmID, proj, "chg")
	resolve := func(_ context.Context, _ ada.OutboxSlot) (adanectere.ActionPayload, bool, error) {
		return payload, true, nil
	}
	auth := adanectere.NewPortAuthority(adanectere.PortAuthorityConfig{Outbox: outbox, Port: cp, RequireRepairCap: true})
	rx, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox: outbox, ReviewPort: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 12, ResolveTarget: resolve, Authority: auth,
	})
	gate := adaptertest.FinalizedGate(t)

	// (a) Ada UpdateProfile revokes permission after Commit before dispatch.
	sc1 := mater.Scope{Tenant: ns, Application: "nec-chg-rev", Subject: lp.SwarmID, Kind: mater.Obligation}
	ds1, _ := ada.OpenDurableStore(filepath.Join(t.TempDir(), "ds1"), sc1, 100)
	ch1, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds1, Manifest: ada.DefaultCommitmentManifest(sc1, "v1", nil), Receiver: rx, ExpectedIssuer: "ada-nectere", SlotCeiling: 50,
	})
	stop1 := a02RunHost(t, ch1)
	in := a02CommitmentIntake("cmt-chg", 12, 100, 50, kernel.SourceValid, true, false)
	k1, _, _, _ := ch1.BuildCommitmentRequest("op", "r1", in)
	_, _, _ = ch1.Submit("op", "r1", in)
	a02Wait(t, "chg slot", func() bool { return len(ds1.Slots()) == 1 })
	sl1 := ds1.Slots()[0]
	if err := ch1.UpdateProfile(ada.DefaultCommitmentManifest(sc1, "v2", []string{"plan"})); err != nil {
		t.Fatal(err)
	}
	if d, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: ch1, Gate: gate, Proof: mater.NewPurposeProof(sc1, ada.PurposeFollowup, sl1.InputDigest),
		Duty: adanectere.DutyCommitted, OperationID: sl1.OperationID, RequestKey: k1,
		Envelope: a02Env(ns, principal, lp.SwarmID, sl1.OperationID, proj.Slot.SlotID, "rev"), Authority: auth,
	}); err != nil || d.Outcome != adanectere.VetoRefuse || d.Dispatched || ds1.Budget().Available() != 100 {
		t.Fatalf("post-commit revoke = (%+v, %v)", d, err)
	}
	stop1()

	// (b) Nectere runtime authority revokes or becomes stale after Ada eligibility before dispatch.
	sc2 := mater.Scope{Tenant: ns, Application: "nec-chg-rt", Subject: lp.SwarmID, Kind: mater.Obligation}
	ds2, _ := ada.OpenDurableStore(filepath.Join(t.TempDir(), "ds2"), sc2, 100)
	ch2, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds2, Manifest: ada.DefaultCommitmentManifest(sc2, "v1", nil), Receiver: rx, ExpectedIssuer: "ada-nectere", SlotCeiling: 50,
	})
	stop2 := a02RunHost(t, ch2)
	_, _, _ = ch2.Submit("op", "r2", in)
	a02Wait(t, "chg slot2", func() bool { return len(ds2.Slots()) == 1 })
	sl2 := ds2.Slots()[0]
	stop2()

	badAuth := adanectere.NewPortAuthority(adanectere.PortAuthorityConfig{Outbox: outbox, Port: lp.NewUnauthorizedClient(t, "bad"), RequireRepairCap: true})
	if d, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: ch2, Gate: gate, Proof: mater.NewPurposeProof(sc2, ada.PurposeFollowup, sl2.InputDigest),
		Duty: adanectere.DutyCommitted, OperationID: sl2.OperationID,
		Envelope: a02Env(ns, principal, lp.SwarmID, sl2.OperationID, proj.Slot.SlotID, "rt-rev"), Authority: badAuth,
	}); err != nil || d.Outcome != adanectere.VetoRefuse || d.Dispatched || cp.RepairCalls() != 0 {
		t.Fatalf("runtime revoke = (%+v, %v)", d, err)
	}

	// (c) Non-terminal outbox action fences second operation ID from stealing slot; issuer mismatch fenced.
	if _, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: ch2, Duty: adanectere.DutyAdmission, Intake: &in, ActionTarget: &payload,
		Envelope: a02Env(ns, principal, lp.SwarmID, "op-x", proj.Slot.SlotID, "own"), ExpectedOwnerIssuer: "other-owner",
	}); !errors.Is(err, adanectere.ErrAuthorityOwnershipFenced) {
		t.Fatalf("issuer fence err = %v", err)
	}

	crashAfter := errors.New("simulated timeout after port repair")
	rxCrash, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox: outbox, ReviewPort: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 12, ResolveTarget: resolve, Authority: auth,
		Faults: &adanectere.Faults{AfterPortBeforePersist: func(context.Context, string) error { return crashAfter }},
	})
	rawPayload, _ := json.Marshal(payload)
	if _, err := rxCrash.Send(ctx, ada.OutboxSlot{OperationID: "op-owner-1", Payload: string(rawPayload), Purpose: ada.PurposeFollowup, MaxCost: 12}); !errors.Is(err, crashAfter) {
		t.Fatalf("op-owner-1 err = %v, want crashAfter", err)
	}
	if _, err := rx.Send(ctx, ada.OutboxSlot{OperationID: "op-stealer-2", Payload: string(rawPayload), Purpose: ada.PurposeFollowup, MaxCost: 12}); !errors.Is(err, adanectere.ErrRuntimeAuthorityDenied) {
		t.Fatalf("op-stealer-2 err = %v, want ErrRuntimeAuthorityDenied", err)
	}
	if why := rx.BlockedReason("op-stealer-2"); why != "nectere_duty_locked_by_pending_op" {
		t.Fatalf("op-stealer-2 reason = %q, want nectere_duty_locked_by_pending_op", why)
	}
	if dBlank, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: ch2, Duty: adanectere.DutyAdmission, Intake: &in, ActionTarget: &payload,
		Envelope: a02Env(ns, principal, lp.SwarmID, "", proj.Slot.SlotID, "blank-op"), Authority: auth,
	}); err != nil || dBlank.Outcome != adanectere.VetoRefuse || dBlank.RuntimeReason != "nectere_duty_locked_by_pending_op" {
		t.Fatalf("blank-op admission fence = (%+v, %v), want refuse/nectere_duty_locked_by_pending_op", dBlank, err)
	}
	if lk, rcpt, err := rx.Lookup(ctx, "op-owner-1"); err != nil || lk != effect.Applied || rcpt.OperationID != "op-owner-1" {
		t.Fatalf("Lookup(op-owner-1) = (%q, %+v, %v)", lk, rcpt, err)
	}
	// OutboxUnknown (ambiguous outcome) must also fence a competing op even though OutboxStatus.IsTerminal() is true in nectere.
	projUnk := lp.CreateRepairableSlot(t, "nec-unk-task", "deliv-unk", "loss_unk")
	if _, _, err := outbox.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
		DecisionID: adanectere.DecisionIDForOperation("op-unk-1"), ActionID: "op-unk-1", SwarmID: lp.SwarmID,
		TaskName: projUnk.Subject.TaskName, ReviewID: projUnk.Slot.SlotID, PlanHead: "head-unk",
		TriggerEventID: "ev-unk", SubjectDigest: projUnk.Subject.SubjectDigest, TaskGeneration: 1, Now: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := outbox.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
		DecisionID: adanectere.DecisionIDForOperation("op-unk-1"), ActionID: "op-unk-1",
		Status: turnloopapi.ApplyUnknown, RecordedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	unkPayload := a02ActionFromProj(ns, lp.SwarmID, projUnk, "unk")
	if dUnk, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: ch2, Duty: adanectere.DutyAdmission, Intake: &in, ActionTarget: &unkPayload,
		Envelope: a02Env(ns, principal, lp.SwarmID, "op-unk-stealer", projUnk.Slot.SlotID, "unk"), Authority: auth,
	}); err != nil || dUnk.Outcome != adanectere.VetoRefuse || dUnk.RuntimeReason != "nectere_duty_locked_by_pending_op" {
		t.Fatalf("OutboxUnknown fence = (%+v, %v), want refuse/nectere_duty_locked_by_pending_op", dUnk, err)
	}
	if cp.RepairCalls() != 1 {
		t.Fatalf("expected 1 repair call, got %d", cp.RepairCalls())
	}

	// (d) Lowered SlotCeiling, runtime staleness, Ada ownership fence, and DutyInFlight durable hold.
	chLow, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds2, Manifest: ada.DefaultCommitmentManifest(sc2, "v1", nil), Receiver: rx, ExpectedIssuer: "ada-nectere", SlotCeiling: 5,
	})
	if dLow, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: chLow, Gate: gate, Proof: mater.NewPurposeProof(sc2, ada.PurposeFollowup, sl2.InputDigest),
		Duty: adanectere.DutyCommitted, OperationID: sl2.OperationID,
		Envelope: a02Env(ns, principal, lp.SwarmID, sl2.OperationID, proj.Slot.SlotID, "low-ceil"), Authority: auth,
	}); err != nil || dLow.Outcome != adanectere.VetoRefuse || dLow.AdaReason != "ada_cost_exceeds_slot_ceiling" {
		t.Fatalf("lowered ceiling = (%+v, %v)", dLow, err)
	}
	staleSnap, err := cp.SnapshotReviews(ctx, evnectere.ReviewScope{Namespace: ns, SwarmID: lp.SwarmID, CallerPrincipal: principal})
	if err != nil {
		t.Fatal(err)
	}
	staleClk := adaptertest.NewFixedClock(staleSnap.CapturedAt.UTC().Add(5 * time.Second))
	staleAuth := adanectere.NewPortAuthority(adanectere.PortAuthorityConfig{
		Outbox: outbox, Port: &a02PinnedPort{ReviewPort: cp, capturedAt: staleSnap.CapturedAt.UTC()},
		Clock: staleClk, MaxAge: 5 * time.Second, RequireRepairCap: true,
	})
	if dStale, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: ch2, Gate: gate, Proof: mater.NewPurposeProof(sc2, ada.PurposeFollowup, sl2.InputDigest),
		Duty: adanectere.DutyCommitted, OperationID: sl2.OperationID, Now: staleClk.Now(),
		Envelope: a02Env(ns, principal, lp.SwarmID, sl2.OperationID, proj.Slot.SlotID, "rt-stale"), Authority: staleAuth,
	}); err != nil || dStale.Outcome != adanectere.VetoHold || dStale.Dispatched || !strings.Contains(dStale.RuntimeReason, "stale") {
		t.Fatalf("runtime stale = (%+v, %v)", dStale, err)
	}
	owner1, err := ds2.BeginOwnership(sc2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ds2.BeginOwnership(sc2); !errors.Is(err, ada.ErrOwnerBusy) {
		t.Fatalf("second BeginOwnership err = %v, want ErrOwnerBusy", err)
	}
	if err := ds2.EndOwnership(mater.Owner{Scope: sc2, Epoch: owner1.Epoch + 1}); !errors.Is(err, ada.ErrOwnerMismatch) {
		t.Fatalf("wrong owner err = %v, want ErrOwnerMismatch", err)
	}
	staleFence := ds2.Fence()
	if err := ds2.EndOwnership(owner1); err != nil {
		t.Fatal(err)
	}
	owner2, err := ds2.BeginOwnership(sc2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ds2.MarkSlotSending(sl2.OperationID, staleFence); err == nil {
		t.Fatal("stale fence MarkSlotSending succeeded")
	}
	if err := ds2.EndOwnership(owner2); err != nil {
		t.Fatal(err)
	}
	if _, err := ds2.MarkSlotSending(sl2.OperationID, ds2.Fence()); err != nil {
		t.Fatal(err)
	}
	// Blank/unknown duty on an in-flight sending slot must reject before evaluation and leave hold/status unchanged.
	var flyProbes atomic.Int64
	for _, badDuty := range []adanectere.DutyType{"", "bogus"} {
		if _, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
			Host: ch2, Gate: gate, Proof: mater.NewPurposeProof(sc2, ada.PurposeFollowup, sl2.InputDigest),
			Duty: badDuty, OperationID: sl2.OperationID, Now: staleClk.Now(),
			Envelope: a02Env(ns, principal, lp.SwarmID, sl2.OperationID, proj.Slot.SlotID, "bad-fly"),
			Authority: adanectere.RuntimeAuthorityFunc(func(context.Context, adanectere.AuthorityRequest) adanectere.SideAssessment {
				flyProbes.Add(1)
				return adanectere.SideAssessment{Verdict: adanectere.VerdictMissing}
			}),
		}); !errors.Is(err, adanectere.ErrInvalidDutyType) {
			t.Fatalf("bad duty %q on sending slot err = %v, want ErrInvalidDutyType", badDuty, err)
		}
		if cur, _ := ds2.SlotByID(sl2.OperationID); cur.Status != ada.SlotSending || cur.HoldReleased || ds2.Budget().Held() != 12 || flyProbes.Load() != 0 {
			t.Fatalf("bad duty %q mutated sending slot/hold: slot=%+v held=%d probes=%d", badDuty, cur, ds2.Budget().Held(), flyProbes.Load())
		}
	}
	if dFly, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: ch2, Gate: gate, Proof: mater.NewPurposeProof(sc2, ada.PurposeFollowup, sl2.InputDigest),
		Duty: adanectere.DutyInFlight, OperationID: sl2.OperationID, Now: staleClk.Now(),
		Envelope: a02Env(ns, principal, lp.SwarmID, sl2.OperationID, proj.Slot.SlotID, "rt-fly-hold"), Authority: staleAuth,
	}); err != nil || dFly.Outcome != adanectere.VetoHold || !dFly.KeepReservation {
		t.Fatalf("in-flight hold = (%+v, %v)", dFly, err)
	}
	if cur, _ := ds2.SlotByID(sl2.OperationID); cur.Status != ada.SlotHeld || cur.HoldReleased || ds2.Budget().Held() != 12 {
		t.Fatalf("in-flight slot = %+v held=%d, want SlotHeld unreleased held=12", cur, ds2.Budget().Held())
	}
	// Stale expected epoch on ReviewHost after op-owner-1 advanced epoch -> refused pre-dispatch with 0 mutations.
	if dEpoch, err := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: ch2, Duty: adanectere.DutyAdmission, Intake: &in, ActionTarget: &payload,
		Envelope: a02Env(ns, principal, lp.SwarmID, "op-stale-epoch", proj.Slot.SlotID, "epoch"), Authority: auth,
	}); err != nil || dEpoch.Outcome != adanectere.VetoRefuse || !strings.Contains(dEpoch.RuntimeReason, "epoch_mismatch") || cp.RepairCalls() != 1 {
		t.Fatalf("epoch mismatch = (%+v, %v) repairs=%d", dEpoch, err, cp.RepairCalls())
	}
}

type a02NestedMetaAuth struct {
	Metadata any
	side     adanectere.SideAssessment
	calls    *atomic.Int64
}

func (a a02NestedMetaAuth) CheckAuthority(context.Context, adanectere.AuthorityRequest) adanectere.SideAssessment {
	a.calls.Add(1)
	return a.side
}

func TestA02SendTimeAuthorityPropagationAndTargetBinding(t *testing.T) {
	ctx := t.Context()
	const (
		ns        = "tenant-bind"
		principal = "ada-nec-bind"
		bearer    = "nec-bind-token"
	)
	lp := loopbacktest.StartLoopbackPort(t, principal, bearer)
	projA := lp.CreateRepairableSlot(t, "nec-bind-a", "deliv-a", "loss_a")
	projB := lp.CreateRepairableSlot(t, "nec-bind-b", "deliv-b", "loss_b")
	cp := adaptertest.NewCountingReviewPort(lp.Client)
	outbox, err := turnloopapi.OpenOutboxStore(ctx, filepath.Join(t.TempDir(), "nec-bind.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = outbox.Close() })
	targetA := a02ActionFromProj(ns, lp.SwarmID, projA, "a")
	targetB := a02ActionFromProj(ns, lp.SwarmID, projB, "b")
	gate := adaptertest.FinalizedGate(t)

	planOne := func(t *testing.T, label, cmtID string, ceiling int64, rx ada.Receiver, afterMark func(string) error) (*ada.DurableStore, *ada.CommitmentHost, *ada.CommitmentTelemetryRecorder, mater.Scope, mater.RequestKey, ada.OutboxSlot) {
		t.Helper()
		sc := mater.Scope{Tenant: ns, Application: "nec-bind-" + label, Subject: lp.SwarmID, Kind: mater.Obligation}
		ds, derr := ada.OpenDurableStore(filepath.Join(t.TempDir(), "ds-"+label), sc, 100)
		if derr != nil {
			t.Fatal(derr)
		}
		tel, terr := ada.NewCommitmentTelemetryRecorder("local integration", "nec-bind-"+label, ada.LegacyDecisionClassifierID, "ada.commitment.fari")
		if terr != nil {
			t.Fatal(terr)
		}
		var faults *ada.ObligationFaults
		if afterMark != nil {
			faults = &ada.ObligationFaults{AfterMarkSending: afterMark}
		}
		ch, herr := ada.NewCommitmentHost(ada.CommitmentConfig{
			Store: ds, Manifest: ada.DefaultCommitmentManifest(sc, "v1", nil),
			Receiver: rx, ExpectedIssuer: "ada-nectere", SlotCeiling: ceiling, Telemetry: tel, Faults: faults,
		})
		if herr != nil {
			t.Fatal(herr)
		}
		stop := a02RunHost(t, ch)
		t.Cleanup(stop)
		in := a02CommitmentIntake(cmtID, 12, 100, ceiling, kernel.SourceValid, true, false)
		k, _, _, berr := ch.BuildCommitmentRequest("op", "req-"+label, in)
		if berr != nil {
			t.Fatal(berr)
		}
		if _, _, serr := ch.Submit("op", "req-"+label, in); serr != nil {
			t.Fatal(serr)
		}
		a02Wait(t, "slot "+label, func() bool { return len(ds.Slots()) == 1 })
		return ds, ch, tel, sc, k, ds.Slots()[0]
	}

	resolveB := func(_ context.Context, sl ada.OutboxSlot) (adanectere.ActionPayload, bool, error) {
		fr, ferr := adanectere.DecodeFollowupRequest(sl)
		if ferr != nil {
			return adanectere.ActionPayload{}, false, ferr
		}
		if fr.CommitmentID == "cmt-b" {
			return targetB, true, nil
		}
		return targetA, true, nil
	}

	// (a) Request-only authority (r.authority == nil) flipping allow -> refuse / stale inside AfterMarkSending.
	for _, mode := range []string{"refuse", "stale"} {
		t.Run("req_only_"+mode, func(t *testing.T) {
			var toggled atomic.Bool
			var checks atomic.Int64
			reqAuth := adanectere.RuntimeAuthorityFunc(func(context.Context, adanectere.AuthorityRequest) adanectere.SideAssessment {
				checks.Add(1)
				if !toggled.Load() {
					return adanectere.SideAssessment{Verdict: adanectere.VerdictAllow, Reason: "ok"}
				}
				if mode == "refuse" {
					return adanectere.SideAssessment{Verdict: adanectere.VerdictRefuse, Reason: "req_only_revoked"}
				}
				return adanectere.SideAssessment{Verdict: adanectere.VerdictStale, Reason: "req_only_stale"}
			})
			rx, rerr := adanectere.NewReceiver(adanectere.ReceiverConfig{
				Outbox: outbox, ReviewPort: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
				CallerPrincipal: principal, DefaultCost: 12, ResolveTarget: resolveB, Authority: nil,
			})
			if rerr != nil {
				t.Fatal(rerr)
			}
			ds, ch, tel, sc, k, sl := planOne(t, "ro-"+mode, "cmt-b", 50, rx, func(string) error { toggled.Store(true); return nil })
			before := cp.RepairCalls()
			dec, derr := rx.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
				Host: ch, Gate: gate, Proof: mater.NewPurposeProof(sc, ada.PurposeFollowup, sl.InputDigest),
				Duty: adanectere.DutyCommitted, OperationID: sl.OperationID, RequestKey: k,
				Envelope: a02Env(ns, principal, lp.SwarmID, sl.OperationID, projB.Slot.SlotID, "ro"), Authority: reqAuth,
			})
			if derr != nil || dec.Dispatched || checks.Load() != 2 || cp.RepairCalls() != before || rx.Executions(sl.OperationID) != 0 {
				t.Fatalf("req_only_%s: dec=%+v err=%v checks=%d repairs=%d execs=%d", mode, dec, derr, checks.Load(), cp.RepairCalls()-before, rx.Executions(sl.OperationID))
			}
			if _, found, _ := outbox.LookupAction(ctx, adanectere.DecisionIDForOperation(sl.OperationID), sl.OperationID); found {
				t.Fatalf("req_only_%s wrote OutboxAction", mode)
			}
			if s := tel.Report().Sends; s == nil || *s != 0 {
				t.Fatalf("req_only_%s telemetry.sends=%v, want 0", mode, s)
			}
			cur, _ := ch.LookupSlot(sl.OperationID)
			if mode == "refuse" && (!cur.HoldReleased || ds.Budget().Held() != 0 || cur.Status != ada.SlotHeld) {
				t.Fatalf("req_only_refuse slot=%+v held=%d", cur, ds.Budget().Held())
			}
			if mode == "stale" && (cur.HoldReleased || ds.Budget().Held() != 12 || cur.Status != ada.SlotHeld) {
				t.Fatalf("req_only_stale slot=%+v held=%d", cur, ds.Budget().Held())
			}
		})
	}

	// (b) Receiver vs per-request intersection.
	denyAuth := adanectere.RuntimeAuthorityFunc(func(context.Context, adanectere.AuthorityRequest) adanectere.SideAssessment {
		return adanectere.SideAssessment{Verdict: adanectere.VerdictRefuse, Reason: "rx_denied"}
	})
	allowAuth := adanectere.RuntimeAuthorityFunc(func(context.Context, adanectere.AuthorityRequest) adanectere.SideAssessment {
		return adanectere.SideAssessment{Verdict: adanectere.VerdictAllow, Reason: "ok"}
	})
	rxDeny, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox: outbox, ReviewPort: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 12, ResolveTarget: resolveB, Authority: denyAuth,
	})
	_, chD, _, scD, kD, slD := planOne(t, "rxdeny", "cmt-b", 50, rxDeny, nil)
	if d, derr := rxDeny.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: chD, Gate: gate, Proof: mater.NewPurposeProof(scD, ada.PurposeFollowup, slD.InputDigest),
		Duty: adanectere.DutyCommitted, OperationID: slD.OperationID, RequestKey: kD,
		Envelope: a02Env(ns, principal, lp.SwarmID, slD.OperationID, projB.Slot.SlotID, "rxd"), Authority: allowAuth,
	}); derr != nil || d.Dispatched || d.Outcome != adanectere.VetoRefuse || cp.RepairCalls() != 0 {
		t.Fatalf("req.Authority bypassed denying r.authority: dec=%+v err=%v repairs=%d", d, derr, cp.RepairCalls())
	}

	var strictToggled atomic.Bool
	strictReq := adanectere.RuntimeAuthorityFunc(func(context.Context, adanectere.AuthorityRequest) adanectere.SideAssessment {
		if strictToggled.Load() {
			return adanectere.SideAssessment{Verdict: adanectere.VerdictRefuse, Reason: "strict_revoked"}
		}
		return adanectere.SideAssessment{Verdict: adanectere.VerdictAllow, Reason: "ok"}
	})
	rxAllow, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox: outbox, ReviewPort: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 12, ResolveTarget: resolveB, Authority: allowAuth,
	})
	dsS, chS, _, scS, kS, slS := planOne(t, "strict", "cmt-b", 50, rxAllow, func(string) error { strictToggled.Store(true); return nil })
	if d, derr := rxAllow.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: chS, Gate: gate, Proof: mater.NewPurposeProof(scS, ada.PurposeFollowup, slS.InputDigest),
		Duty: adanectere.DutyCommitted, OperationID: slS.OperationID, RequestKey: kS,
		Envelope: a02Env(ns, principal, lp.SwarmID, slS.OperationID, projB.Slot.SlotID, "st"), Authority: strictReq,
	}); derr != nil || d.Dispatched || d.Outcome != adanectere.VetoRefuse || cp.RepairCalls() != 0 || dsS.Budget().Held() != 0 {
		t.Fatalf("allowing r.authority bypassed stricter req.Authority: dec=%+v err=%v repairs=%d held=%d", d, derr, cp.RepairCalls(), dsS.Budget().Held())
	}

	// (c) Target mismatch: ActionTarget A vs planned slot B (same namespace, r.authority == nil, allow A only).
	var probes atomic.Int64
	allowOnlyA := adanectere.RuntimeAuthorityFunc(func(_ context.Context, req adanectere.AuthorityRequest) adanectere.SideAssessment {
		probes.Add(1)
		if req.Repair.Subject.TaskName == projA.Subject.TaskName && req.Repair.Slot.SlotID == projA.Slot.SlotID {
			return adanectere.SideAssessment{Verdict: adanectere.VerdictAllow, Reason: "allow_a"}
		}
		return adanectere.SideAssessment{Verdict: adanectere.VerdictRefuse, Reason: "deny_b"}
	})
	rxNil, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox: outbox, ReviewPort: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 12, ResolveTarget: resolveB, Authority: nil,
	})
	dsM, chM, _, scM, kM, slM := planOne(t, "mismatch", "cmt-b", 50, rxNil, nil)
	for _, envSlot := range []string{projA.Slot.SlotID, projB.Slot.SlotID, ""} {
		if d, derr := rxNil.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
			Host: chM, Gate: gate, Proof: mater.NewPurposeProof(scM, ada.PurposeFollowup, slM.InputDigest),
			Duty: adanectere.DutyCommitted, OperationID: slM.OperationID, RequestKey: kM,
			ActionTarget: &targetA, Envelope: a02Env(ns, principal, lp.SwarmID, slM.OperationID, envSlot, "mm"),
			Authority: allowOnlyA,
		}); !errors.Is(derr, adanectere.ErrTargetMismatch) || !errors.Is(derr, adanectere.ErrInvalidAuthorityEnvelope) || d.Dispatched || d.Allowed {
			t.Fatalf("mismatch (envSlot=%q) = (%+v, %v), want ErrTargetMismatch", envSlot, d, derr)
		}
	}
	if _, derr := rxNil.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: chM, Gate: gate, Proof: mater.NewPurposeProof(scM, ada.PurposeFollowup, slM.InputDigest),
		Duty: adanectere.DutyCommitted, OperationID: slM.OperationID, RequestKey: kM,
		Envelope: a02Env(ns, principal, lp.SwarmID, slM.OperationID, "other-slot-id", "badslot"), Authority: allowOnlyA,
	}); !errors.Is(derr, adanectere.ErrTargetMismatch) {
		t.Fatalf("mismatched Envelope.SlotID err=%v, want ErrTargetMismatch", derr)
	}
	if _, derr := rxNil.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: chM, Gate: gate, Proof: mater.NewPurposeProof(scM, ada.PurposeFollowup, slM.InputDigest),
		Duty: adanectere.DutyCommitted, OperationID: slM.OperationID, RequestKey: kM,
		Envelope: a02Env(ns, principal, lp.SwarmID, "other-op", projB.Slot.SlotID, "badop"), Authority: allowOnlyA,
	}); !errors.Is(derr, adanectere.ErrInvalidAuthorityEnvelope) {
		t.Fatalf("mismatched Envelope.OperationID err=%v, want ErrInvalidAuthorityEnvelope", derr)
	}
	if probes.Load() != 0 || cp.RepairCalls() != 0 || rxNil.Executions(slM.OperationID) != 0 {
		t.Fatalf("mismatch triggered effects: probes=%d repairs=%d execs=%d", probes.Load(), cp.RepairCalls(), rxNil.Executions(slM.OperationID))
	}
	if _, found, _ := outbox.LookupAction(ctx, adanectere.DecisionIDForOperation(slM.OperationID), slM.OperationID); found {
		t.Fatal("mismatch wrote OutboxAction")
	}
	if cur, _ := dsM.SlotByID(slM.OperationID); cur.Status != ada.SlotPlanned || dsM.Budget().Held() != 0 || dsM.Budget().Spent() != 0 {
		t.Fatalf("mismatch mutated slot/budget: slot=%+v held=%d spent=%d", cur, dsM.Budget().Held(), dsM.Budget().Spent())
	}

	// Matching ActionTarget B reaches allowOnlyA cleanly (refused with 0 repairs, not ErrTargetMismatch).
	if d, derr := rxNil.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: chM, Gate: gate, Proof: mater.NewPurposeProof(scM, ada.PurposeFollowup, slM.InputDigest),
		Duty: adanectere.DutyCommitted, OperationID: slM.OperationID, RequestKey: kM,
		ActionTarget: &targetB, Envelope: a02Env(ns, principal, lp.SwarmID, slM.OperationID, projB.Slot.SlotID, "okb"),
		Authority: allowOnlyA,
	}); derr != nil || d.Outcome != adanectere.VetoRefuse || d.RuntimeReason != "deny_b" || cp.RepairCalls() != 0 {
		t.Fatalf("matching ActionTarget B = (%+v, %v), want refuse/deny_b", d, derr)
	}

	// (d) Send-time ResolveTarget drift (A -> B inside AfterMarkSending) with r.authority == nil.
	var drift atomic.Bool
	rxDrift, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox: outbox, ReviewPort: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID, CallerPrincipal: principal, DefaultCost: 12,
		ResolveTarget: func(context.Context, ada.OutboxSlot) (adanectere.ActionPayload, bool, error) {
			if drift.Load() {
				return targetB, true, nil
			}
			return targetA, true, nil
		},
	})
	dsDr, chDr, _, scDr, kDr, slDr := planOne(t, "drift", "cmt-a", 50, rxDrift, func(string) error { drift.Store(true); return nil })
	if d, derr := rxDrift.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: chDr, Gate: gate, Proof: mater.NewPurposeProof(scDr, ada.PurposeFollowup, slDr.InputDigest),
		Duty: adanectere.DutyCommitted, OperationID: slDr.OperationID, RequestKey: kDr,
		Envelope: a02Env(ns, principal, lp.SwarmID, slDr.OperationID, projA.Slot.SlotID, "dr"), Authority: allowOnlyA,
	}); !errors.Is(derr, adanectere.ErrTargetMismatch) || d.Dispatched || cp.RepairCalls() != 0 {
		t.Fatalf("send-time drift = (%+v, %v) repairs=%d, want ErrTargetMismatch", d, derr, cp.RepairCalls())
	}
	if _, found, _ := outbox.LookupAction(ctx, adanectere.DecisionIDForOperation(slDr.OperationID), slDr.OperationID); found {
		t.Fatal("send-time drift wrote OutboxAction")
	}
	if cur, _ := dsDr.SlotByID(slDr.OperationID); !cur.HoldReleased || dsDr.Budget().Held() != 0 {
		t.Fatalf("send-time drift leaked hold: slot=%+v held=%d", cur, dsDr.Budget().Held())
	}

	// (e) AdaOverride=Allow cannot bypass lowered SlotCeiling on DutyCommitted.
	chLow, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: dsM, Manifest: ada.DefaultCommitmentManifest(scM, "v1", nil), Receiver: rxAllow, ExpectedIssuer: "ada-nectere", SlotCeiling: 5,
	})
	overrideAllow := adanectere.SideAssessment{Verdict: adanectere.VerdictAllow, Reason: "forged"}
	if d, derr := rxAllow.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: chLow, Gate: gate, Proof: mater.NewPurposeProof(scM, ada.PurposeFollowup, slM.InputDigest),
		Duty: adanectere.DutyCommitted, OperationID: slM.OperationID, RequestKey: kM,
		Envelope: a02Env(ns, principal, lp.SwarmID, slM.OperationID, projB.Slot.SlotID, "ov"), AdaOverride: &overrideAllow, Authority: allowAuth,
	}); derr != nil || d.Dispatched || d.Outcome != adanectere.VetoRefuse || cp.RepairCalls() != 0 {
		t.Fatalf("AdaOverride bypassed live Ada ceiling refusal: dec=%+v err=%v", d, derr)
	}

	// (f) Value-receiver authorities holding uncomparable nested slices do not panic and both run.
	var metaRxCalls, metaReqCalls atomic.Int64
	rxMeta, _ := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox: outbox, ReviewPort: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID, CallerPrincipal: principal, DefaultCost: 12, ResolveTarget: resolveB,
		Authority: a02NestedMetaAuth{Metadata: []string{"x"}, side: adanectere.SideAssessment{Verdict: adanectere.VerdictAllow, Reason: "rx_ok"}, calls: &metaRxCalls},
	})
	_, chMeta, _, scMeta, kMeta, slMeta := planOne(t, "meta", "cmt-b", 50, rxMeta, nil)
	if d, derr := rxMeta.DispatchWithVeto(ctx, adanectere.DispatchVetoRequest{
		Host: chMeta, Gate: gate, Proof: mater.NewPurposeProof(scMeta, ada.PurposeFollowup, slMeta.InputDigest),
		Duty: adanectere.DutyCommitted, OperationID: slMeta.OperationID, RequestKey: kMeta,
		Envelope:  a02Env(ns, principal, lp.SwarmID, slMeta.OperationID, projB.Slot.SlotID, "meta"),
		Authority: a02NestedMetaAuth{Metadata: []string{"x"}, side: adanectere.SideAssessment{Verdict: adanectere.VerdictRefuse, Reason: "meta_deny"}, calls: &metaReqCalls},
	}); derr != nil || d.Dispatched || d.Outcome != adanectere.VetoRefuse || d.RuntimeReason != "meta_deny" || metaRxCalls.Load() != 1 || metaReqCalls.Load() != 1 || cp.RepairCalls() != 0 {
		t.Fatalf("nested slice authorities = (%+v, %v) calls=%d/%d repairs=%d", d, derr, metaRxCalls.Load(), metaReqCalls.Load(), cp.RepairCalls())
	}
}

func TestA02SendTimeFreshnessAndClockAdvance(t *testing.T) {
	ctx := t.Context()
	const (
		ns        = "tenant-fresh"
		principal = "ada-nec-fresh"
		bearer    = "nec-fresh-token"
	)
	lp := loopbacktest.StartLoopbackPort(t, principal, bearer)
	proj := lp.CreateRepairableSlot(t, "nec-fresh-task", "deliv-f", "loss_f")
	cp := adaptertest.NewCountingReviewPort(lp.Client)
	outbox, err := turnloopapi.OpenOutboxStore(ctx, filepath.Join(t.TempDir(), "nec-fresh.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = outbox.Close() })
	target := a02ActionFromProj(ns, lp.SwarmID, proj, "f")
	gate := adaptertest.FinalizedGate(t)
	resolve := func(context.Context, ada.OutboxSlot) (adanectere.ActionPayload, bool, error) {
		return target, true, nil
	}

	type tcSpec struct {
		name            string
		passNow         bool
		adaTTL          time.Duration
		adaOverride     func(t0 time.Time) *adanectere.SideAssessment
		advanceInMark   bool
		checkFn         func(clk *adaptertest.FixedClock, t0 time.Time, call int64) adanectere.SideAssessment
		wantChecks      int64
		wantAdaVerdict  adanectere.AuthorityVerdict
		wantAdaReason   string
		wantRTVerdict   adanectere.AuthorityVerdict
		wantRTReason    string
		wantSlotStatus  ada.SlotStatus
		wantHeld        int64
		wantLastRTStale bool
	}
	cases := []tcSpec{
		{
			name:    "ada_expires_first_check_nil_now",
			passNow: false,
			adaTTL:  time.Second,
			checkFn: func(clk *adaptertest.FixedClock, _ time.Time, call int64) adanectere.SideAssessment {
				if call == 1 {
					clk.Advance(2 * time.Second)
				}
				return adanectere.SideAssessment{Verdict: adanectere.VerdictAllow, Reason: "ok"}
			},
			wantChecks: 1, wantAdaVerdict: adanectere.VerdictStale, wantAdaReason: "ada_authority_expired_at_boundary",
			wantRTVerdict: adanectere.VerdictAllow, wantSlotStatus: ada.SlotPlanned, wantHeld: 0,
		},
		{
			name:    "ada_expires_first_check_explicit_now",
			passNow: true,
			adaTTL:  time.Second,
			checkFn: func(clk *adaptertest.FixedClock, _ time.Time, call int64) adanectere.SideAssessment {
				if call == 1 {
					clk.Advance(2 * time.Second)
				}
				return adanectere.SideAssessment{Verdict: adanectere.VerdictAllow, Reason: "ok"}
			},
			wantChecks: 1, wantAdaVerdict: adanectere.VerdictStale, wantAdaReason: "ada_authority_expired_at_boundary",
			wantRTVerdict: adanectere.VerdictAllow, wantSlotStatus: ada.SlotPlanned, wantHeld: 0,
		},
		{
			name:    "ada_expires_second_check",
			passNow: true,
			adaTTL:  time.Second,
			checkFn: func(clk *adaptertest.FixedClock, _ time.Time, call int64) adanectere.SideAssessment {
				if call == 2 {
					clk.Advance(2 * time.Second)
				}
				return adanectere.SideAssessment{Verdict: adanectere.VerdictAllow, Reason: "ok"}
			},
			wantChecks: 2, wantAdaVerdict: adanectere.VerdictStale, wantAdaReason: "ada_authority_expired_at_boundary",
			wantRTVerdict: adanectere.VerdictAllow, wantSlotStatus: ada.SlotHeld, wantHeld: 12,
		},
		{
			name:   "ada_override_maxage_expires_after_mark_sending",
			adaTTL: 10 * time.Second,
			adaOverride: func(t0 time.Time) *adanectere.SideAssessment {
				return &adanectere.SideAssessment{Verdict: adanectere.VerdictAllow, Reason: "ov", ObservedAt: t0, MaxAge: time.Second}
			},
			advanceInMark: true,
			checkFn: func(*adaptertest.FixedClock, time.Time, int64) adanectere.SideAssessment {
				return adanectere.SideAssessment{Verdict: adanectere.VerdictAllow, Reason: "ok"}
			},
			wantChecks: 2, wantAdaVerdict: adanectere.VerdictStale, wantAdaReason: "ada_authority_stale_at_boundary",
			wantRTVerdict: adanectere.VerdictAllow, wantSlotStatus: ada.SlotHeld, wantHeld: 12,
		},
		{
			name:   "runtime_expires_first_check",
			adaTTL: 10 * time.Second,
			checkFn: func(clk *adaptertest.FixedClock, t0 time.Time, call int64) adanectere.SideAssessment {
				if call == 1 {
					clk.Advance(2 * time.Second)
				}
				return adanectere.SideAssessment{Verdict: adanectere.VerdictAllow, Reason: "ok", ExpiresAt: t0.Add(time.Second)}
			},
			wantChecks: 1, wantAdaVerdict: adanectere.VerdictAllow,
			wantRTVerdict: adanectere.VerdictStale, wantRTReason: "runtime_authority_expired_at_boundary",
			wantSlotStatus: ada.SlotPlanned, wantHeld: 0, wantLastRTStale: true,
		},
		{
			name:   "runtime_expires_second_check",
			adaTTL: 10 * time.Second,
			checkFn: func(clk *adaptertest.FixedClock, t0 time.Time, call int64) adanectere.SideAssessment {
				if call == 2 {
					clk.Advance(2 * time.Second)
				}
				return adanectere.SideAssessment{Verdict: adanectere.VerdictAllow, Reason: "ok", ExpiresAt: t0.Add(time.Second)}
			},
			wantChecks: 2, wantAdaVerdict: adanectere.VerdictAllow,
			wantRTVerdict: adanectere.VerdictStale, wantRTReason: "runtime_authority_expired_at_boundary",
			wantSlotStatus: ada.SlotHeld, wantHeld: 12, wantLastRTStale: true,
		},
		{
			name:   "runtime_maxage_expires_second_check",
			adaTTL: 10 * time.Second,
			checkFn: func(clk *adaptertest.FixedClock, t0 time.Time, call int64) adanectere.SideAssessment {
				if call == 2 {
					clk.Advance(2 * time.Second)
				}
				return adanectere.SideAssessment{Verdict: adanectere.VerdictAllow, Reason: "ok", ObservedAt: t0, MaxAge: time.Second}
			},
			wantChecks: 2, wantAdaVerdict: adanectere.VerdictAllow,
			wantRTVerdict: adanectere.VerdictStale, wantRTReason: "runtime_authority_stale_at_boundary",
			wantSlotStatus: ada.SlotHeld, wantHeld: 12, wantLastRTStale: true,
		},
		{
			name:   "ada_stale_and_runtime_refuse_second_check_keeps_hold",
			adaTTL: time.Second,
			checkFn: func(clk *adaptertest.FixedClock, _ time.Time, call int64) adanectere.SideAssessment {
				if call == 2 {
					clk.Advance(2 * time.Second)
					return adanectere.SideAssessment{Verdict: adanectere.VerdictRefuse, Reason: "late_deny"}
				}
				return adanectere.SideAssessment{Verdict: adanectere.VerdictAllow, Reason: "ok"}
			},
			wantChecks: 2, wantAdaVerdict: adanectere.VerdictStale, wantAdaReason: "ada_authority_expired_at_boundary",
			wantRTVerdict: adanectere.VerdictRefuse, wantRTReason: "late_deny",
			wantSlotStatus: ada.SlotHeld, wantHeld: 12,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
			clk := adaptertest.NewFixedClock(t0)
			var checks atomic.Int64
			auth := adanectere.RuntimeAuthorityFunc(func(context.Context, adanectere.AuthorityRequest) adanectere.SideAssessment {
				return tc.checkFn(clk, t0, checks.Add(1))
			})
			rx, rerr := adanectere.NewReceiver(adanectere.ReceiverConfig{
				Outbox: outbox, ReviewPort: cp, Clock: clk, Namespace: ns, DefaultSwarmID: lp.SwarmID,
				CallerPrincipal: principal, DefaultCost: 12, ResolveTarget: resolve, Authority: nil,
			})
			if rerr != nil {
				t.Fatal(rerr)
			}
			sc := mater.Scope{Tenant: ns, Application: "nec-f-" + tc.name, Subject: lp.SwarmID, Kind: mater.Obligation}
			ds, derr := ada.OpenDurableStore(filepath.Join(t.TempDir(), "ds"), sc, 100)
			if derr != nil {
				t.Fatal(derr)
			}
			tel, terr := ada.NewCommitmentTelemetryRecorder("local integration", tc.name, ada.LegacyDecisionClassifierID, "ada.commitment.fari")
			if terr != nil {
				t.Fatal(terr)
			}
			var faults *ada.ObligationFaults
			if tc.advanceInMark {
				faults = &ada.ObligationFaults{AfterMarkSending: func(string) error { clk.Advance(2 * time.Second); return nil }}
			}
			ch, herr := ada.NewCommitmentHost(ada.CommitmentConfig{
				Store: ds, Manifest: ada.DefaultCommitmentManifest(sc, "v1", nil),
				Receiver: rx, ExpectedIssuer: "ada-nectere", SlotCeiling: 50, Telemetry: tel, Faults: faults,
			})
			if herr != nil {
				t.Fatal(herr)
			}
			stop := a02RunHost(t, ch)
			defer stop()
			in := a02CommitmentIntake("cmt-"+tc.name, 12, 100, 50, kernel.SourceValid, true, false)
			k, _, _, berr := ch.BuildCommitmentRequest("op", "req-"+tc.name, in)
			if berr != nil {
				t.Fatal(berr)
			}
			if _, _, serr := ch.Submit("op", "req-"+tc.name, in); serr != nil {
				t.Fatal(serr)
			}
			a02Wait(t, "slot", func() bool { return len(ds.Slots()) == 1 })
			sl := ds.Slots()[0]

			req := adanectere.DispatchVetoRequest{
				Host: ch, Gate: gate, Proof: mater.NewPurposeProof(sc, ada.PurposeFollowup, sl.InputDigest),
				Duty: adanectere.DutyCommitted, OperationID: sl.OperationID, RequestKey: k,
				Envelope:     a02Env(ns, principal, lp.SwarmID, sl.OperationID, proj.Slot.SlotID, "fr"),
				Authority:    auth,
				AdaExpiresAt: t0.Add(tc.adaTTL),
			}
			if tc.passNow {
				req.Now = t0
			}
			if tc.adaOverride != nil {
				req.AdaOverride = tc.adaOverride(t0)
			}
			before := cp.RepairCalls()
			dec, err := rx.DispatchWithVeto(ctx, req)
			if err != nil || dec.Allowed || dec.Dispatched || dec.Outcome != adanectere.VetoHold || !dec.KeepReservation {
				t.Fatalf("dec=(%+v, %v), want VetoHold KeepReservation=true", dec, err)
			}
			if dec.AdaVerdict != tc.wantAdaVerdict || (tc.wantAdaReason != "" && dec.AdaReason != tc.wantAdaReason) {
				t.Fatalf("ada=(%s,%q), want (%s,%q)", dec.AdaVerdict, dec.AdaReason, tc.wantAdaVerdict, tc.wantAdaReason)
			}
			if dec.RuntimeVerdict != tc.wantRTVerdict || (tc.wantRTReason != "" && dec.RuntimeReason != tc.wantRTReason) {
				t.Fatalf("runtime=(%s,%q), want (%s,%q)", dec.RuntimeVerdict, dec.RuntimeReason, tc.wantRTVerdict, tc.wantRTReason)
			}
			if !dec.EvaluatedAt.Equal(t0.Add(2 * time.Second)) {
				t.Fatalf("EvaluatedAt=%v, want %v", dec.EvaluatedAt, t0.Add(2*time.Second))
			}
			if checks.Load() != tc.wantChecks || cp.RepairCalls() != before || rx.Executions(sl.OperationID) != 0 {
				t.Fatalf("checks=%d want=%d repairs=%d execs=%d", checks.Load(), tc.wantChecks, cp.RepairCalls()-before, rx.Executions(sl.OperationID))
			}
			if _, found, _ := outbox.LookupAction(ctx, adanectere.DecisionIDForOperation(sl.OperationID), sl.OperationID); found {
				t.Fatal("stale dispatch wrote OutboxAction")
			}
			if s := tel.Report().Sends; s == nil || *s != 0 {
				t.Fatalf("telemetry.sends=%v, want 0", s)
			}
			cur, _ := ds.SlotByID(sl.OperationID)
			if cur.Status != tc.wantSlotStatus || cur.HoldReleased || ds.Budget().Held() != tc.wantHeld {
				t.Fatalf("slot=%+v held=%d, want status=%s released=false held=%d", cur, ds.Budget().Held(), tc.wantSlotStatus, tc.wantHeld)
			}
			if tc.wantLastRTStale {
				if last, ok := rx.LastAuthority(sl.OperationID); !ok || last.Verdict != adanectere.VerdictStale || last.Reason != tc.wantRTReason {
					t.Fatalf("LastAuthority=(%+v,%v), want stale/%s", last, ok, tc.wantRTReason)
				}
			}
		})
	}

	// Direct Send (no DispatchWithVeto guard) also resamples clock after r.authority.CheckAuthority.
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	clk := adaptertest.NewFixedClock(t0)
	rxDir, rerr := adanectere.NewReceiver(adanectere.ReceiverConfig{
		Outbox: outbox, ReviewPort: cp, Clock: clk, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 12, ResolveTarget: resolve,
		Authority: adanectere.RuntimeAuthorityFunc(func(context.Context, adanectere.AuthorityRequest) adanectere.SideAssessment {
			clk.Advance(2 * time.Second)
			return adanectere.SideAssessment{Verdict: adanectere.VerdictAllow, Reason: "ok", ExpiresAt: t0.Add(time.Second)}
		}),
	})
	if rerr != nil {
		t.Fatal(rerr)
	}
	if _, serr := rxDir.Send(ctx, ada.OutboxSlot{OperationID: "op-direct-stale", Purpose: "repair", MaxCost: 12}); !errors.Is(serr, adanectere.ErrRuntimeAuthorityUnavailable) {
		t.Fatalf("direct Send err=%v, want ErrRuntimeAuthorityUnavailable", serr)
	}
	if cp.RepairCalls() != 0 {
		t.Fatalf("direct Send performed %d repairs", cp.RepairCalls())
	}
	if _, found, _ := outbox.LookupAction(ctx, adanectere.DecisionIDForOperation("op-direct-stale"), "op-direct-stale"); found {
		t.Fatal("direct Send wrote OutboxAction")
	}
}
