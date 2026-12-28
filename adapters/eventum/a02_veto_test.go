package eventum_test

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/ada"
	adaeventum "github.com/WillBeebe/ada/adapters/eventum"
	"github.com/WillBeebe/ada/adapters/internal/adaptertest"
	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/reviewwatch"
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
			Destination:   "eventum",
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

func a02PayloadFromProj(ns, swarmID string, proj evnectere.ReviewSlotProjection, ref string) adaeventum.RepairPayload {
	return adaeventum.RepairPayload{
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

func a02Env(ns, principal, swarmID, opID, slotID, label string) adaeventum.AuthorityEnvelope {
	return adaeventum.AuthorityEnvelope{
		Namespace:   ns,
		Schema:      adaeventum.AuthorityEnvelopeSchemaV1,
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
	st, err := reviewwatch.OpenSQLite(t.Context(), filepath.Join(t.TempDir(), "ev.db"), reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	rxDef, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: st})
	if err != nil {
		t.Fatal(err)
	}
	if rxDef.Issuer() != "ada-eventum" {
		t.Fatalf("default Issuer = %q, want ada-eventum", rxDef.Issuer())
	}

	rxCustom, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: st, Issuer: "ada-eventum-east"})
	if err != nil {
		t.Fatal(err)
	}
	if rxCustom.Issuer() != "ada-eventum-east" {
		t.Fatalf("custom Issuer = %q, want ada-eventum-east", rxCustom.Issuer())
	}

	for _, bad := range []string{" ", " ada-eventum", "ada-eventum ", "ada/eventum"} {
		if _, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: st, Issuer: bad}); err == nil {
			t.Fatalf("NewReceiver accepted invalid issuer %q", bad)
		}
	}

	scope := mater.Scope{Tenant: "t1", Application: "a02-issuer", Subject: "s1", Kind: mater.Obligation}
	obStore, err := ada.OpenDurableStore(filepath.Join(t.TempDir(), "ob"), scope, 100)
	if err != nil {
		t.Fatal(err)
	}
	manifest := ada.DefaultCommitmentManifest(scope, "v1", nil)
	if _, err := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: obStore, Manifest: manifest, Receiver: rxDef, ExpectedIssuer: "ada-eventum",
	}); err != nil {
		t.Fatalf("matching ExpectedIssuer failed: %v", err)
	}
	if _, err := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: obStore, Manifest: manifest, Receiver: rxDef, ExpectedIssuer: "wrong-issuer",
	}); !errors.Is(err, obligation.ErrReceiptInvalid) {
		t.Fatalf("mismatched ExpectedIssuer err = %v, want ErrReceiptInvalid", err)
	}
}

func TestA02DualVetoMatrixAndBoundaryValidation(t *testing.T) {
	ctx := t.Context()
	const (
		ns        = "tenant-alpha"
		principal = "ada-ev-a02"
		bearer    = "ev-a02-ephemeral-token"
		maxAge    = 20 * time.Second
	)
	lp := adaptertest.StartLoopbackPort(t, principal, bearer)
	cp := adaptertest.NewCountingReviewPort(lp.Client)
	unauth401 := adaptertest.NewCountingReviewPort(lp.NewUnauthorizedClient(t, bearer+"-bad"))
	forbidClient, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL: lp.Server.URL, BearerToken: bearer, CallerPrincipal: "unlisted-principal", HTTPClient: lp.Server.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	unauth403 := adaptertest.NewCountingReviewPort(forbidClient)

	projAllow := lp.CreateRepairableSlot(t, "ev-allow", "deliv-allow", "loss_allow")
	projBlocked := lp.CreateRepairableSlot(t, "ev-blocked", "deliv-blocked", "loss_blocked")

	evStore, err := reviewwatch.OpenSQLite(ctx, filepath.Join(t.TempDir(), "ev.db"), reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = evStore.Close() }()

	snap0, err := cp.SnapshotReviews(ctx, evnectere.ReviewScope{Namespace: ns, SwarmID: lp.SwarmID, CallerPrincipal: principal})
	if err != nil {
		t.Fatal(err)
	}
	pinnedAt := snap0.CapturedAt.UTC()
	clk := adaptertest.NewFixedClock(pinnedAt.Add(maxAge))
	pinned := &a02PinnedPort{ReviewPort: cp, capturedAt: pinnedAt}

	targets := map[string]adaeventum.RepairPayload{
		"cmt-allow":   a02PayloadFromProj(ns, lp.SwarmID, projAllow, "allow"),
		"cmt-blocked": a02PayloadFromProj(ns, lp.SwarmID, projBlocked, "blocked"),
	}
	resolve := func(_ context.Context, sl ada.OutboxSlot) (adaeventum.RepairPayload, bool, error) {
		fr, ferr := adaeventum.DecodeFollowupRequest(sl)
		if ferr != nil {
			return adaeventum.RepairPayload{}, false, ferr
		}
		tp, ok := targets[fr.CommitmentID]
		return tp, ok, nil
	}

	freshAuth := adaeventum.NewPortAuthority(adaeventum.PortAuthorityConfig{Store: evStore, Port: cp, RequireRepairCap: true})
	deny401Auth := adaeventum.NewPortAuthority(adaeventum.PortAuthorityConfig{Store: evStore, Port: unauth401, RequireRepairCap: true})
	deny403Auth := adaeventum.NewPortAuthority(adaeventum.PortAuthorityConfig{Store: evStore, Port: unauth403, RequireRepairCap: true})
	staleAuth := adaeventum.NewPortAuthority(adaeventum.PortAuthorityConfig{Store: evStore, Port: pinned, Clock: clk, MaxAge: maxAge, RequireRepairCap: true})
	missAuth := adaeventum.NewPortAuthority(adaeventum.PortAuthorityConfig{Store: evStore, Port: nil})

	rx, err := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store: evStore, Port: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 15, ResolveTarget: resolve, Authority: freshAuth,
	})
	if err != nil {
		t.Fatal(err)
	}
	gate := adaptertest.FinalizedGate(t)

	// Row 1: Allow x Allow -> 1 dispatch, bounded by BudgetLedger & SlotCeiling, 0 duplicates.
	scope1 := mater.Scope{Tenant: ns, Application: "ev-r1", Subject: lp.SwarmID, Kind: mater.Obligation}
	st1, _ := ada.OpenDurableStore(filepath.Join(t.TempDir(), "st1"), scope1, 100)
	ch1, err := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: st1, Manifest: ada.DefaultCommitmentManifest(scope1, "v1", nil),
		Receiver: rx, ExpectedIssuer: "ada-eventum", SlotCeiling: 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	stop1 := a02RunHost(t, ch1)
	inAllow := a02CommitmentIntake("cmt-allow", 15, 100, 20, kernel.SourceValid, true, false)
	k1, _, _, _ := ch1.BuildCommitmentRequest("op", "r1", inAllow)
	if _, _, err := ch1.Submit("op", "r1", inAllow); err != nil {
		t.Fatal(err)
	}
	a02Wait(t, "r1 slot", func() bool { return len(st1.Slots()) == 1 })
	sl1 := st1.Slots()[0]
	dec1, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch1, Gate: gate, Proof: mater.NewPurposeProof(scope1, ada.PurposeFollowup, sl1.InputDigest),
		Duty: adaeventum.DutyCommitted, Envelope: a02Env(ns, principal, lp.SwarmID, sl1.OperationID, projAllow.Slot.SlotID, "lbl"),
		OperationID: sl1.OperationID, RequestKey: k1, Authority: freshAuth,
	})
	if err != nil || !dec1.Dispatched || dec1.Outcome != adaeventum.VetoAllow || cp.RepairCalls() != 1 || st1.Budget().Spent() != 15 || st1.Budget().Held() != 0 {
		t.Fatalf("row1 failed: dec=%+v err=%v repairs=%d spent=%d held=%d", dec1, err, cp.RepairCalls(), st1.Budget().Spent(), st1.Budget().Held())
	}
	stop1()

	// Rows 2-4 + Row 5 subcases against projBlocked (must produce 0 mutations and leave slot planned).
	scopeM := mater.Scope{Tenant: ns, Application: "ev-rm", Subject: lp.SwarmID, Kind: mater.Obligation}
	stM, _ := ada.OpenDurableStore(filepath.Join(t.TempDir(), "stm"), scopeM, 100)
	chM, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: stM, Manifest: ada.DefaultCommitmentManifest(scopeM, "v1", nil),
		Receiver: rx, ExpectedIssuer: "ada-eventum", SlotCeiling: 50,
	})
	stopM := a02RunHost(t, chM)
	inBlk := a02CommitmentIntake("cmt-blocked", 15, 100, 50, kernel.SourceValid, true, false)
	kM, _, _, _ := chM.BuildCommitmentRequest("op", "rm", inBlk)
	if _, _, err := chM.Submit("op", "rm", inBlk); err != nil {
		t.Fatal(err)
	}
	a02Wait(t, "rm slot", func() bool { return len(stM.Slots()) == 1 })
	slM := stM.Slots()[0]
	proofM := mater.NewPurposeProof(scopeM, ada.PurposeFollowup, slM.InputDigest)
	blkTarget := targets["cmt-blocked"]
	evalNow := pinnedAt.Add(maxAge)

	inDeny := a02CommitmentIntake("cmt-deny", 15, 100, 50, kernel.SourceValid, false, false)
	inRev := a02CommitmentIntake("cmt-rev", 15, 100, 50, kernel.SourceValid, true, true)
	inMiss := a02CommitmentIntake("cmt-miss", 15, 100, 50, kernel.SourceMissing, true, false)

	// Row 2: Refuse x Allow.
	d2, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: chM, Duty: adaeventum.DutyAdmission, Intake: &inDeny, RepairTarget: &blkTarget,
		Envelope: a02Env(ns, principal, lp.SwarmID, "", projBlocked.Slot.SlotID, "r2"), Authority: freshAuth, Now: evalNow,
	})
	if err != nil || d2.Outcome != adaeventum.VetoRefuse || d2.Dispatched || d2.AdaReason != "permission_denied" {
		t.Fatalf("row2 = (%+v, %v)", d2, err)
	}

	// Row 3: Allow x Refuse (both 401 and 403 over real loopback HTTP).
	for label, auth := range map[string]adaeventum.RuntimeAuthority{"401": deny401Auth, "403": deny403Auth} {
		d3, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
			Host: chM, Gate: gate, Proof: proofM, Duty: adaeventum.DutyCommitted,
			OperationID: slM.OperationID, RequestKey: kM,
			Envelope:  a02Env(ns, principal, lp.SwarmID, slM.OperationID, projBlocked.Slot.SlotID, "r3-"+label),
			Authority: auth, Now: evalNow,
		})
		if err != nil || d3.Outcome != adaeventum.VetoRefuse || d3.Dispatched || !strings.Contains(d3.RuntimeReason, "runtime_auth_denied") {
			t.Fatalf("row3(%s) = (%+v, %v)", label, d3, err)
		}
		if rx.BlockedReason(slM.OperationID) == "" {
			t.Fatalf("row3(%s) discarded BlockedReason", label)
		}
		if cur, _ := chM.LookupSlot(slM.OperationID); cur.Status != ada.SlotPlanned {
			t.Fatalf("row3(%s) slot stuck in %s, want planned", label, cur.Status)
		}
	}

	// Row 4: Refuse x Refuse retains BOTH observed reasons.
	d4, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: chM, Duty: adaeventum.DutyAdmission, Intake: &inRev, RepairTarget: &blkTarget,
		Envelope: a02Env(ns, principal, lp.SwarmID, "", projBlocked.Slot.SlotID, "r4"), Authority: deny403Auth, Now: evalNow,
	})
	if err != nil || d4.Outcome != adaeventum.VetoRefuse || d4.Dispatched ||
		d4.AdaReason != "permission_revoked" || !strings.Contains(d4.RuntimeReason, "runtime_auth_denied") || len(d4.RetainedReasons) != 2 {
		t.Fatalf("row4 = (%+v, %v)", d4, err)
	}

	// Row 5: all 4 subcases x {allow, refuse} x {admission -> abstain, committed -> hold}.
	subcases := []struct {
		name string
		req  adaeventum.DispatchVetoRequest
		want adaeventum.VetoOutcome
	}{
		{"ada_miss_allow_adm", adaeventum.DispatchVetoRequest{Duty: adaeventum.DutyAdmission, Intake: &inMiss, RepairTarget: &blkTarget, Authority: freshAuth}, adaeventum.VetoAbstain},
		{"ada_miss_refuse_adm", adaeventum.DispatchVetoRequest{Duty: adaeventum.DutyAdmission, Intake: &inMiss, RepairTarget: &blkTarget, Authority: deny401Auth}, adaeventum.VetoAbstain},
		{"ada_miss_allow_cmt", adaeventum.DispatchVetoRequest{Duty: adaeventum.DutyCommitted, OperationID: "no-such-op", RepairTarget: &blkTarget, Authority: freshAuth}, adaeventum.VetoHold},
		{"ada_miss_refuse_cmt", adaeventum.DispatchVetoRequest{Duty: adaeventum.DutyCommitted, OperationID: "no-such-op", RepairTarget: &blkTarget, Authority: deny403Auth}, adaeventum.VetoHold},
		{"ada_stale_allow_adm", adaeventum.DispatchVetoRequest{Duty: adaeventum.DutyAdmission, Intake: &inBlk, RepairTarget: &blkTarget, AdaExpiresAt: evalNow, Authority: freshAuth}, adaeventum.VetoAbstain},
		{"ada_stale_refuse_adm", adaeventum.DispatchVetoRequest{Duty: adaeventum.DutyAdmission, Intake: &inBlk, RepairTarget: &blkTarget, AdaExpiresAt: evalNow, Authority: deny401Auth}, adaeventum.VetoAbstain},
		{"ada_stale_allow_cmt", adaeventum.DispatchVetoRequest{Duty: adaeventum.DutyCommitted, OperationID: slM.OperationID, RequestKey: kM, AdaExpiresAt: evalNow, Authority: freshAuth}, adaeventum.VetoHold},
		{"ada_stale_refuse_cmt", adaeventum.DispatchVetoRequest{Duty: adaeventum.DutyCommitted, OperationID: slM.OperationID, RequestKey: kM, AdaExpiresAt: evalNow, Authority: deny403Auth}, adaeventum.VetoHold},
		{"rt_miss_allow_adm", adaeventum.DispatchVetoRequest{Duty: adaeventum.DutyAdmission, Intake: &inBlk, RepairTarget: &blkTarget, Authority: missAuth}, adaeventum.VetoAbstain},
		{"rt_miss_refuse_adm", adaeventum.DispatchVetoRequest{Duty: adaeventum.DutyAdmission, Intake: &inDeny, RepairTarget: &blkTarget, Authority: missAuth}, adaeventum.VetoAbstain},
		{"rt_miss_allow_cmt", adaeventum.DispatchVetoRequest{Duty: adaeventum.DutyCommitted, OperationID: slM.OperationID, RequestKey: kM, Authority: missAuth}, adaeventum.VetoHold},
		{"rt_miss_refuse_cmt", adaeventum.DispatchVetoRequest{Duty: adaeventum.DutyCommitted, AdaOverride: &adaeventum.SideAssessment{Verdict: adaeventum.VerdictRefuse, Reason: "r"}, OperationID: slM.OperationID, Authority: missAuth}, adaeventum.VetoHold},
		{"rt_stale_allow_adm", adaeventum.DispatchVetoRequest{Duty: adaeventum.DutyAdmission, Intake: &inBlk, RepairTarget: &blkTarget, Authority: staleAuth}, adaeventum.VetoAbstain},
		{"rt_stale_refuse_adm", adaeventum.DispatchVetoRequest{Duty: adaeventum.DutyAdmission, Intake: &inRev, RepairTarget: &blkTarget, Authority: staleAuth}, adaeventum.VetoAbstain},
		{"rt_stale_allow_cmt", adaeventum.DispatchVetoRequest{Duty: adaeventum.DutyCommitted, OperationID: slM.OperationID, RequestKey: kM, Authority: staleAuth}, adaeventum.VetoHold},
		{"rt_stale_refuse_cmt", adaeventum.DispatchVetoRequest{Duty: adaeventum.DutyCommitted, AdaOverride: &adaeventum.SideAssessment{Verdict: adaeventum.VerdictRefuse, Reason: "r"}, OperationID: slM.OperationID, Authority: staleAuth}, adaeventum.VetoHold},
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
		if sc.want == adaeventum.VetoHold && !got.KeepReservation {
			t.Fatalf("%s: Hold must keep reservation", sc.name)
		}
	}

	// Exact -1ns boundary before expiry allows admission on both sides.
	clk.Advance(-time.Nanosecond)
	freshAdmission, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: chM, Duty: adaeventum.DutyAdmission, Intake: &inBlk, RepairTarget: &blkTarget,
		AdaExpiresAt: evalNow, Now: evalNow.Add(-time.Nanosecond),
		Envelope: a02Env(ns, principal, lp.SwarmID, "", projBlocked.Slot.SlotID, "before-exp"), Authority: staleAuth,
	})
	if err != nil || freshAdmission.Outcome != adaeventum.VetoAllow {
		t.Fatalf("-1ns boundary = (%+v, %v), want allow", freshAdmission, err)
	}
	clk.Advance(time.Nanosecond)

	// Zero extra repair calls, zero Eventum intents for slM, zero Send executions on slM.
	if cp.RepairCalls() != 1 || unauth401.RepairCalls() != 0 || unauth403.RepairCalls() != 0 || rx.Executions(slM.OperationID) != 0 {
		t.Fatalf("unexpected mutation during vetoes: cp=%d 401=%d 403=%d execs=%d", cp.RepairCalls(), unauth401.RepairCalls(), unauth403.RepairCalls(), rx.Executions(slM.OperationID))
	}
	if _, found, _ := evStore.GetRepairIntent(ctx, slM.OperationID); found {
		t.Fatalf("vetoed op %s wrote RepairIntent to Eventum SQLiteStore", slM.OperationID)
	}

	// Boundary validation + distinct tenant scope keys.
	badEnv := a02Env("", principal, lp.SwarmID, slM.OperationID, projBlocked.Slot.SlotID, "same")
	if badDec, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{Host: chM, Duty: adaeventum.DutyAdmission, Envelope: badEnv}); !errors.Is(err, adaeventum.ErrInvalidAuthorityEnvelope) || badDec.RuntimeVerdict == adaeventum.VerdictAllow {
		t.Fatalf("empty namespace = (%+v, %v), want ErrInvalidAuthorityEnvelope without VerdictAllow", badDec, err)
	}
	wrongNS := a02Env("other-tenant", principal, lp.SwarmID, slM.OperationID, projBlocked.Slot.SlotID, "same")
	if badDec, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{Host: chM, Duty: adaeventum.DutyAdmission, Envelope: wrongNS}); !errors.Is(err, adaeventum.ErrInvalidAuthorityEnvelope) || badDec.RuntimeVerdict == adaeventum.VerdictAllow {
		t.Fatalf("mismatched namespace = (%+v, %v), want ErrInvalidAuthorityEnvelope", badDec, err)
	}
	wrongIssuerEnv := a02Env(ns, principal, lp.SwarmID, slM.OperationID, projBlocked.Slot.SlotID, "same")
	wrongIssuerEnv.OwnerIssuer = "forged-issuer"
	if _, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{Host: chM, Duty: adaeventum.DutyAdmission, Envelope: wrongIssuerEnv}); !errors.Is(err, adaeventum.ErrAuthorityOwnershipFenced) {
		t.Fatalf("mismatched envelope OwnerIssuer err = %v, want ErrAuthorityOwnershipFenced", err)
	}
	wrongEpochEnv := a02Env(ns, principal, lp.SwarmID, slM.OperationID, projBlocked.Slot.SlotID, "same")
	wrongEpochEnv.OwnerEpoch = stM.Fence().OwnerEpoch + 7
	if _, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{Host: chM, Duty: adaeventum.DutyAdmission, Envelope: wrongEpochEnv}); !errors.Is(err, adaeventum.ErrAuthorityOwnershipFenced) {
		t.Fatalf("mismatched envelope OwnerEpoch err = %v, want ErrAuthorityOwnershipFenced", err)
	}
	// Blank or unknown Duty on an otherwise valid planned slot must be rejected before evaluation
	// with zero probes, zero sends, zero LastAuthority writes, and slot/holds untouched.
	var badDutyProbes atomic.Int64
	probeCountingAllow := adaeventum.RuntimeAuthorityFunc(func(context.Context, adaeventum.AuthorityRequest) adaeventum.SideAssessment {
		badDutyProbes.Add(1)
		return adaeventum.SideAssessment{Verdict: adaeventum.VerdictAllow, Reason: "ok"}
	})
	for _, badDuty := range []adaeventum.DutyType{"", " ", " committed ", "bogus"} {
		beforeRepairs := cp.RepairCalls()
		beforeHeld := stM.Budget().Held()
		beforeSpent := stM.Budget().Spent()
		beforeAuth, beforeAuthOK := rx.LastAuthority(slM.OperationID)
		badDec, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
			Host: chM, Gate: gate, Proof: proofM, Duty: badDuty,
			OperationID: slM.OperationID, RequestKey: kM,
			Envelope:  a02Env(ns, principal, lp.SwarmID, slM.OperationID, projBlocked.Slot.SlotID, "bad-duty"),
			Authority: probeCountingAllow, Now: evalNow,
		})
		if !errors.Is(err, adaeventum.ErrInvalidDutyType) || badDec.Allowed || badDec.Dispatched || badDec.Outcome != adaeventum.VetoRefuse || badDec.RuntimeVerdict == adaeventum.VerdictAllow {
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
	if term := adaeventum.AssessAdaSlot(ch1, k1, sl1.OperationID, gate, mater.NewPurposeProof(scope1, ada.PurposeFollowup, sl1.InputDigest), evalNow, time.Time{}); term.Verdict != adaeventum.VerdictRefuse {
		t.Fatalf("AssessAdaSlot on applied slot = %+v, want refuse", term)
	}

	// Sanitization across both retained reasons, LastAuthority, and BlockedReason for Unicode-prefix, quoted, and multiple markers.
	const sanOp = "op-ev-sanitize"
	sanAuth := adaeventum.RuntimeAuthorityFunc(func(context.Context, adaeventum.AuthorityRequest) adaeventum.SideAssessment {
		return adaeventum.SideAssessment{Verdict: adaeventum.VerdictRefuse, Reason: "\u0130 bearer 'ev-rt-1'; BEARER=\"ev rt 2\""}
	})
	sanAda := adaeventum.SideAssessment{Verdict: adaeventum.VerdictRefuse, Reason: "\u212a Bearer ev-ada-1 token=\"ev-ada-2\""}
	sanDec, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: chM, Duty: adaeventum.DutyAdmission, OperationID: sanOp, RepairTarget: &blkTarget,
		Envelope: a02Env(ns, principal, lp.SwarmID, sanOp, projBlocked.Slot.SlotID, "san"), AdaOverride: &sanAda, Authority: sanAuth,
	})
	if err != nil || sanDec.Outcome != adaeventum.VetoRefuse || len(sanDec.RetainedReasons) != 2 {
		t.Fatalf("sanitize Refuse x Refuse = (%+v, %v)", sanDec, err)
	}
	lastAuth, ok := rx.LastAuthority(sanOp)
	if !ok {
		t.Fatalf("LastAuthority(%q) missing", sanOp)
	}
	for _, field := range []string{sanDec.AdaReason, sanDec.RuntimeReason, sanDec.CombinedReason, sanDec.RetainedReasons[0], sanDec.RetainedReasons[1], lastAuth.Reason, rx.BlockedReason(sanOp)} {
		for _, sec := range []string{"ev-ada-1", "ev-ada-2", "ev-rt-1", "ev rt 2"} {
			if strings.Contains(field, sec) {
				t.Fatalf("eventum reason leaked %q in %q", sec, field)
			}
		}
	}
	eA := a02Env("tenant-a", principal, lp.SwarmID, "op-x", "slot-x", "same-label")
	eB := a02Env("tenant-b", principal, lp.SwarmID, "op-x", "slot-x", "same-label")
	if eA.ScopeKey() == eB.ScopeKey() {
		t.Fatalf("tenants collided on same label: %q", eA.ScopeKey())
	}

	// Direct rx.Send defense-in-depth with Authority refusing: 0 writes, 0 port repairs, typed AuthorityError.
	rxDeny, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store: evStore, Port: unauth401, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 15, ResolveTarget: resolve, Authority: deny401Auth,
	})
	if _, err := rxDeny.Send(ctx, slM); !errors.Is(err, adaeventum.ErrRuntimeAuthorityDenied) {
		t.Fatalf("direct Send with deny authority err = %v, want ErrRuntimeAuthorityDenied", err)
	}
	if unauth401.RepairCalls() != 0 || rxDeny.Executions(slM.OperationID) != 0 {
		t.Fatalf("direct Send mutated despite deny authority")
	}
	if _, found, _ := evStore.GetRepairIntent(ctx, slM.OperationID); found {
		t.Fatalf("direct Send wrote RepairIntent despite deny authority")
	}

	// Persisted BlockedReason preserved across RepairBlocked + receiver restart.
	stub := adaptertest.NewStubReviewPort(evnectere.RepairBlocked, "rp-blk-1")
	stub.SetOutcome(evnectere.RepairBlocked, "rp-blk-1", "policy_quorum_blocked")
	rxStub, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: evStore, Port: stub, DefaultSwarmID: lp.SwarmID, DefaultCost: 10})
	if rcpt, err := rxStub.Send(ctx, ada.OutboxSlot{OperationID: "op-blk-reason", MaxCost: 10}); err != nil || !rcpt.Rejected {
		t.Fatalf("RepairBlocked send = (%+v, %v)", rcpt, err)
	}
	rxStub2, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{Store: evStore, Port: stub, DefaultSwarmID: lp.SwarmID, DefaultCost: 10})
	if why, err := rxStub2.PersistedBlockedReason(ctx, "op-blk-reason"); err != nil || why != "policy_quorum_blocked" {
		t.Fatalf("PersistedBlockedReason = (%q, %v), want policy_quorum_blocked", why, err)
	}

	// TOCTOU race inside AfterMarkSending: runtime switches to Refuse -> released (not stuck), Stale -> held intact.
	stopM()
	for _, mode := range []string{"refuse", "stale"} {
		t.Run("toctou_"+mode, func(t *testing.T) {
			var toggled atomic.Bool
			togAuth := adaeventum.RuntimeAuthorityFunc(func(context.Context, adaeventum.AuthorityRequest) adaeventum.SideAssessment {
				if !toggled.Load() {
					return adaeventum.SideAssessment{Verdict: adaeventum.VerdictAllow, Reason: "ok"}
				}
				if mode == "refuse" {
					return adaeventum.SideAssessment{Verdict: adaeventum.VerdictRefuse, Reason: "revoked_mid_dispatch"}
				}
				return adaeventum.SideAssessment{Verdict: adaeventum.VerdictStale, Reason: "stale_mid_dispatch"}
			})
			rxT, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
				Store: evStore, Port: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
				CallerPrincipal: principal, DefaultCost: 15, ResolveTarget: resolve, Authority: togAuth,
			})
			tel, _ := ada.NewCommitmentTelemetryRecorder("local integration", "toctou-"+mode, ada.LegacyDecisionClassifierID, "ada.commitment.fari")
			sc := mater.Scope{Tenant: ns, Application: "toctou-" + mode, Subject: lp.SwarmID, Kind: mater.Obligation}
			ds, _ := ada.OpenDurableStore(filepath.Join(t.TempDir(), "ds"), sc, 100)
			ch, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
				Store: ds, Manifest: ada.DefaultCommitmentManifest(sc, "v1", nil),
				Receiver: rxT, ExpectedIssuer: "ada-eventum", SlotCeiling: 50, Telemetry: tel,
				Faults: &ada.ObligationFaults{
					AfterMarkSending: func(string) error {
						toggled.Store(true)
						return nil
					},
				},
			})
			stop := a02RunHost(t, ch)
			in := a02CommitmentIntake("cmt-blocked", 15, 100, 50, kernel.SourceValid, true, false)
			k, _, _, _ := ch.BuildCommitmentRequest("op", "rt", in)
			_, _, _ = ch.Submit("op", "rt", in)
			a02Wait(t, "toctou slot", func() bool { return len(ds.Slots()) == 1 })
			sl := ds.Slots()[0]
			before := cp.RepairCalls()
			dec, err := rxT.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
				Host: ch, Gate: gate, Proof: mater.NewPurposeProof(sc, ada.PurposeFollowup, sl.InputDigest),
				Duty: adaeventum.DutyCommitted, OperationID: sl.OperationID, RequestKey: k,
				Envelope: a02Env(ns, principal, lp.SwarmID, sl.OperationID, projBlocked.Slot.SlotID, "t"), Authority: togAuth,
			})
			if err != nil || dec.Dispatched || cp.RepairCalls() != before {
				t.Fatalf("toctou %s: dec=%+v err=%v repairs=%d", mode, dec, err, cp.RepairCalls()-before)
			}
			if got := tel.Report().Sends; got == nil || *got != 0 {
				t.Fatalf("toctou %s: telemetry.sends = %v, want 0", mode, got)
			}
			cur, _ := ch.LookupSlot(sl.OperationID)
			if mode == "refuse" && (!cur.HoldReleased || ds.Budget().Held() != 0 || cur.Status != ada.SlotHeld) {
				t.Fatalf("toctou refuse slot=%+v held=%d", cur, ds.Budget().Held())
			}
			if mode == "stale" && (cur.HoldReleased || ds.Budget().Held() != 15 || cur.Status != ada.SlotHeld) {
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
		principal = "ada-ev-off"
		bearer    = "ev-off-token"
	)
	lp := adaptertest.StartLoopbackPort(t, principal, bearer)
	proj := lp.CreateRepairableSlot(t, "ev-offline-task", "deliv-off", "loss_off")

	// 503 toggle middleware in front of real loopback ReviewHost handler.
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

	httpPort, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL: srv.URL, BearerToken: bearer, CallerPrincipal: principal, HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	cp := adaptertest.NewCountingReviewPort(httpPort)

	evPath := filepath.Join(t.TempDir(), "ev-off.db")
	evStore, err := reviewwatch.OpenSQLite(ctx, evPath, reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	payload := a02PayloadFromProj(ns, lp.SwarmID, proj, "off")
	resolve := func(_ context.Context, _ ada.OutboxSlot) (adaeventum.RepairPayload, bool, error) {
		return payload, true, nil
	}
	auth := adaeventum.NewPortAuthority(adaeventum.PortAuthorityConfig{Store: evStore, Port: cp, RequireRepairCap: true})
	rx, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store: evStore, Port: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 10, ResolveTarget: resolve, Authority: auth,
	})

	scope := mater.Scope{Tenant: ns, Application: "ev-off", Subject: lp.SwarmID, Kind: mater.Obligation}
	ds, _ := ada.OpenDurableStore(filepath.Join(t.TempDir(), "ds"), scope, 100)
	ch, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds, Manifest: ada.DefaultCommitmentManifest(scope, "v1", nil),
		Receiver: rx, ExpectedIssuer: "ada-eventum", SlotCeiling: 50,
	})
	stop := a02RunHost(t, ch)
	in := a02CommitmentIntake("cmt-off", 10, 100, 50, kernel.SourceValid, true, false)
	key, _, _, _ := ch.BuildCommitmentRequest("op", "req-off", in)
	_, _, _ = ch.Submit("op", "req-off", in)
	a02Wait(t, "off slot", func() bool { return len(ds.Slots()) == 1 })
	sl := ds.Slots()[0]
	gate := adaptertest.FinalizedGate(t)
	proof := mater.NewPurposeProof(scope, ada.PurposeFollowup, sl.InputDigest)
	env := a02Env(ns, principal, lp.SwarmID, sl.OperationID, proj.Slot.SlotID, "off")

	// (a1) Nectere HTTP 503 -> Hold (committed) & Abstain (admission), 0 dispatch.
	return503.Store(true)
	d503, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch, Gate: gate, Proof: proof, Duty: adaeventum.DutyCommitted, OperationID: sl.OperationID, RequestKey: key, Envelope: env, Authority: auth,
	})
	if err != nil || d503.Outcome != adaeventum.VetoHold || d503.Dispatched || cp.RepairCalls() != 0 {
		t.Fatalf("503 committed = (%+v, %v) repairs=%d", d503, err, cp.RepairCalls())
	}
	d503Adm, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch, Duty: adaeventum.DutyAdmission, Intake: &in, RepairTarget: &payload, Envelope: env, Authority: auth,
	})
	if err != nil || d503Adm.Outcome != adaeventum.VetoAbstain || d503Adm.Dispatched {
		t.Fatalf("503 admission = (%+v, %v)", d503Adm, err)
	}
	return503.Store(false)

	// (a2) Connection refused (offline loopback dial, no port reuse race) -> Hold, 0 dispatch.
	deadClient := &http.Client{
		Transport: &http.Transport{
			DialContext: func(context.Context, string, string) (net.Conn, error) {
				return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connect: connection refused")}
			},
		},
	}
	deadPort, _ := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL: "http://127.0.0.1:1", BearerToken: bearer, CallerPrincipal: principal, HTTPClient: deadClient,
	})
	deadAuth := adaeventum.NewPortAuthority(adaeventum.PortAuthorityConfig{Store: evStore, Port: deadPort, RequireRepairCap: true})
	dDead, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch, Gate: gate, Proof: proof, Duty: adaeventum.DutyCommitted, OperationID: sl.OperationID, RequestKey: key, Envelope: env, Authority: deadAuth,
	})
	if err != nil || dDead.Outcome != adaeventum.VetoHold || dDead.Dispatched {
		t.Fatalf("conn refused = (%+v, %v)", dDead, err)
	}

	// (b1) Ada unavailable (nil host) while Nectere online -> Hold/Abstain, 0 dispatch.
	dNoAda, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: nil, Duty: adaeventum.DutyCommitted, OperationID: sl.OperationID, RepairTarget: &payload, Envelope: env, Authority: auth,
	})
	if err != nil || dNoAda.Outcome != adaeventum.VetoHold || dNoAda.Dispatched {
		t.Fatalf("nil ada = (%+v, %v)", dNoAda, err)
	}

	// (b2) Eventum SQLiteStore closed while Nectere online -> Hold, 0 dispatch; reopen -> recovers and settles.
	if err := evStore.Close(); err != nil {
		t.Fatal(err)
	}
	dEvClosed, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch, Gate: gate, Proof: proof, Duty: adaeventum.DutyCommitted, OperationID: sl.OperationID, RequestKey: key, Envelope: env, Authority: auth,
	})
	if err != nil || dEvClosed.Outcome != adaeventum.VetoHold || dEvClosed.Dispatched || !strings.Contains(dEvClosed.RuntimeReason, "eventum_store_unavailable") {
		t.Fatalf("eventum closed = (%+v, %v)", dEvClosed, err)
	}
	evStore2, err := reviewwatch.OpenSQLite(ctx, evPath, reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = evStore2.Close() }()
	auth2 := adaeventum.NewPortAuthority(adaeventum.PortAuthorityConfig{Store: evStore2, Port: cp, RequireRepairCap: true})
	rx2, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store: evStore2, Port: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 10, ResolveTarget: resolve, Authority: auth2,
	})
	stop()
	ch2, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds, Manifest: ada.DefaultCommitmentManifest(scope, "v1", nil),
		Receiver: rx2, ExpectedIssuer: "ada-eventum", SlotCeiling: 50,
	})
	stop2 := a02RunHost(t, ch2)
	dRec, err := rx2.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch2, Gate: gate, Proof: proof, Duty: adaeventum.DutyCommitted, OperationID: sl.OperationID, RequestKey: key, Envelope: env, Authority: auth2,
	})
	if err != nil || !dRec.Dispatched || dRec.Outcome != adaeventum.VetoAllow || cp.RepairCalls() != 1 {
		t.Fatalf("recovery dispatch = (%+v, %v) repairs=%d", dRec, err, cp.RepairCalls())
	}
	stop2()
}

func TestA02EvidenceCorrectedAfterAdmissionAndLateReceipt(t *testing.T) {
	ctx := t.Context()
	const (
		ns        = "tenant-corr"
		principal = "ada-ev-corr"
		bearer    = "ev-corr-token"
	)
	lp := adaptertest.StartLoopbackPort(t, principal, bearer)
	cp := adaptertest.NewCountingReviewPort(lp.Client)
	proj := lp.CreateRepairableSlot(t, "ev-corr-task", "deliv-corr", "loss_corr")
	evStore, _ := reviewwatch.OpenSQLite(ctx, filepath.Join(t.TempDir(), "ev.db"), reviewwatch.SQLiteOptions{})
	defer func() { _ = evStore.Close() }()

	payload := a02PayloadFromProj(ns, lp.SwarmID, proj, "corr")
	resolve := func(_ context.Context, _ ada.OutboxSlot) (adaeventum.RepairPayload, bool, error) {
		return payload, true, nil
	}
	auth := adaeventum.NewPortAuthority(adaeventum.PortAuthorityConfig{Store: evStore, Port: cp, RequireRepairCap: true})
	rx, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store: evStore, Port: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 15, ResolveTarget: resolve, Authority: auth,
	})

	dir := filepath.Join(t.TempDir(), "ds")
	scope := mater.Scope{Tenant: ns, Application: "ev-corr", Subject: lp.SwarmID, Kind: mater.Obligation}
	ds1, _ := ada.OpenDurableStore(dir, scope, 100)
	crashSettle := errors.New("crash after send before settle")
	ch1, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds1, Manifest: ada.DefaultCommitmentManifest(scope, "v1", nil),
		Receiver: rx, ExpectedIssuer: "ada-eventum", SlotCeiling: 50,
		Faults: &ada.ObligationFaults{
			AfterSendBeforeSettle: func(string, ada.DeliveryReceipt) error { return crashSettle },
		},
	})
	stop1 := a02RunHost(t, ch1)
	var trace []string

	// Initial missing admission -> abstain.
	inMiss := a02CommitmentIntake("cmt-c", 15, 100, 50, kernel.SourceMissing, true, false)
	kMiss, _, _, _ := ch1.BuildCommitmentRequest("op", "req-0", inMiss)
	_, _, _ = ch1.Submit("op", "req-0", inMiss)
	a02Wait(t, "abstain", func() bool {
		d, ok := ch1.LookupDecision(kMiss)
		return ok && d.Assignment != nil && d.Assignment.Disposition == ada.DispositionAbstain
	})
	trace = append(trace, "abstain_missing")
	if len(ds1.Slots()) != 0 {
		t.Fatalf("missing intake emitted slots: %d", len(ds1.Slots()))
	}

	// Evidence corrected -> emits slot.
	inOK := a02CommitmentIntake("cmt-c", 15, 100, 50, kernel.SourceValid, true, false)
	inOK.FollowUp = true
	kOK, _, _, _ := ch1.BuildCommitmentRequest("op", "req-1", inOK)
	_, _, _ = ch1.Submit("op", "req-1", inOK)
	a02Wait(t, "corrected slot", func() bool { return len(ds1.Slots()) == 1 })
	origOpID := ds1.Slots()[0].OperationID
	trace = append(trace, "corrected_admitted:"+origOpID)

	// Dispatch interrupted after send before settle.
	_, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch1, Gate: adaptertest.FinalizedGate(t), Proof: mater.NewPurposeProof(scope, ada.PurposeFollowup, ds1.Slots()[0].InputDigest),
		Duty: adaeventum.DutyCommitted, OperationID: origOpID, RequestKey: kOK,
		Envelope: a02Env(ns, principal, lp.SwarmID, origOpID, proj.Slot.SlotID, "corr"), Authority: auth,
	})
	if !errors.Is(err, crashSettle) || cp.RepairCalls() != 1 || ds1.Budget().Held() != 15 {
		t.Fatalf("interrupted dispatch err=%v repairs=%d held=%d", err, cp.RepairCalls(), ds1.Budget().Held())
	}
	trace = append(trace, "interrupted_after_send:"+origOpID)
	stop1()

	// Reopen with revoked rights AND lowered SlotCeiling (10 < 15), with lookup temporarily blocked during Recover.
	ds2, _ := ada.OpenDurableStore(dir, scope, 100)
	revManifest := ada.DefaultCommitmentManifest(scope, "v2-revoked", []string{"plan", "reconcile"})
	ch2, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds2, Manifest: revManifest, Receiver: rx, ExpectedIssuer: "ada-eventum", SlotCeiling: 10,
	})
	// New work blocked.
	if adaSide := adaeventum.AssessAdaAdmission(ch2, &inOK, time.Now().UTC(), time.Time{}); adaSide.Verdict != adaeventum.VerdictRefuse {
		t.Fatalf("post-revoke admission = %+v, want refuse", adaSide)
	}
	trace = append(trace, "revoked_and_ceiling_lowered")

	// Verified late receipt retrieved from Eventum/ReviewPort settles under original OperationID.
	lk, rcpt, err := rx.Lookup(ctx, origOpID)
	if err != nil || lk != effect.Applied || rcpt.OperationID != origOpID {
		t.Fatalf("Lookup(%s) = (%q, %+v, %v)", origOpID, lk, rcpt, err)
	}
	// Negative controls before applying.
	if _, _, err := ch2.ApplyLateReceipt(origOpID, rcpt, "wrong-issuer", true); !errors.Is(err, obligation.ErrReceiptInvalid) {
		t.Fatalf("wrong issuer err = %v, want ErrReceiptInvalid", err)
	}
	if _, _, err := ch2.ApplyLateReceipt(origOpID, rcpt, rx.Issuer(), false); !errors.Is(err, obligation.ErrReceiptInvalid) {
		t.Fatalf("unverified receipt err = %v, want ErrReceiptInvalid", err)
	}
	badID := rcpt
	badID.OperationID = "other-op"
	if _, _, err := ch2.ApplyLateReceipt(origOpID, badID, rx.Issuer(), true); !errors.Is(err, obligation.ErrIdentityMismatch) {
		t.Fatalf("mismatched opID err = %v, want ErrIdentityMismatch", err)
	}

	settled, dec, err := ch2.ApplyLateReceipt(origOpID, rcpt, rx.Issuer(), true)
	if err != nil || dec.Outcome != obligation.OutcomeTransition || settled.Status != ada.SlotApplied || settled.OperationID != origOpID {
		t.Fatalf("ApplyLateReceipt = (%+v, %+v, %v)", settled, dec, err)
	}
	trace = append(trace, "late_receipt_settled:"+settled.OperationID)
	if cp.RepairCalls() != 1 || ds2.Budget().Spent() != 15 || ds2.Budget().Held() != 0 {
		t.Fatalf("post-settle repairs=%d spent=%d held=%d", cp.RepairCalls(), ds2.Budget().Spent(), ds2.Budget().Held())
	}

	// Verify Eventum EffectKey == origOpID.
	intent, found, err := evStore.GetRepairIntent(ctx, origOpID)
	if err != nil || !found || intent.EffectKey != origOpID {
		t.Fatalf("Eventum intent = (%+v, %v, %v)", intent, found, err)
	}

	// Duplicate identical receipt is idempotent no-op.
	if _, dupDec, err := ch2.ApplyLateReceipt(origOpID, rcpt, rx.Issuer(), true); err != nil || dupDec.Outcome != obligation.OutcomeIdempotent {
		t.Fatalf("duplicate receipt = (%+v, %v), want OutcomeIdempotent", dupDec, err)
	}

	// Conflicting receipt fails closed and records conflict.
	conflict := rcpt
	conflict.ReceiptRef = rcpt.ReceiptRef + "-tampered"
	if _, _, err := ch2.ApplyLateReceipt(origOpID, conflict, rx.Issuer(), true); !errors.Is(err, ada.ErrReceiptConflict) && !errors.Is(err, obligation.ErrReceiptConflict) {
		t.Fatalf("conflicting receipt err = %v, want ErrReceiptConflict", err)
	}
	if len(trace) != 5 {
		t.Fatalf("unexpected trace: %v", trace)
	}
}

func TestA02IndependentStoreRestarts(t *testing.T) {
	ctx := t.Context()
	const (
		ns        = "tenant-rst"
		principal = "ada-ev-rst"
		bearer    = "ev-rst-token"
	)
	root := t.TempDir()
	hostDir := filepath.Join(root, "nectere-host")
	evPath := filepath.Join(root, "eventum.db")
	dsDir := filepath.Join(root, "ada-ds")

	startHost := func() (*turnloopapi.ReviewHost, *httptest.Server, func(), evnectere.ReviewPort, string) {
		h, err := turnloopapi.OpenReviewHost(hostDir)
		if err != nil {
			t.Fatalf("OpenReviewHost: %v", err)
		}
		return h, nil, nil, nil, ""
	}
	rh1, _, _, _, _ := startHost()
	sw, err := rh1.InitLocalSwarm(ctx, "Eventum Restart", "Independent store restarts")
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

	ev1, err := reviewwatch.OpenSQLite(ctx, evPath, reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	targets := map[string]adaeventum.RepairPayload{
		"cmt-held": a02PayloadFromProj(ns, sw.SwarmID, projHeld, "held"),
		"cmt-fly":  a02PayloadFromProj(ns, sw.SwarmID, projFly, "fly"),
	}
	resolve := func(_ context.Context, sl ada.OutboxSlot) (adaeventum.RepairPayload, bool, error) {
		fr, _ := adaeventum.DecodeFollowupRequest(sl)
		tp, ok := targets[fr.CommitmentID]
		return tp, ok, nil
	}
	var denyHeld atomic.Bool
	denyHeld.Store(true)
	newRx := func(st *reviewwatch.SQLiteStore) (*adaeventum.Receiver, adaeventum.RuntimeAuthority) {
		base := adaeventum.NewPortAuthority(adaeventum.PortAuthorityConfig{Store: st, Port: cp, RequireRepairCap: true})
		auth := adaeventum.RuntimeAuthorityFunc(func(c context.Context, req adaeventum.AuthorityRequest) adaeventum.SideAssessment {
			if denyHeld.Load() && req.Repair.Subject.TaskName == "rst-held" {
				return adaeventum.SideAssessment{Verdict: adaeventum.VerdictMissing, Reason: "held_pending_peer"}
			}
			return base.CheckAuthority(c, req)
		})
		r, rerr := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
			Store: st, Port: cp, Namespace: ns, DefaultSwarmID: sw.SwarmID,
			CallerPrincipal: principal, DefaultCost: 12, ResolveTarget: resolve, Authority: auth,
		})
		if rerr != nil {
			t.Fatal(rerr)
		}
		return r, auth
	}
	rx1, auth1 := newRx(ev1)

	scope := mater.Scope{Tenant: ns, Application: "ev-rst", Subject: sw.SwarmID, Kind: mater.Obligation}
	ds1, _ := ada.OpenDurableStore(dsDir, scope, 100)
	crashSettle := errors.New("interrupt fly before settle")
	ch1, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds1, Manifest: ada.DefaultCommitmentManifest(scope, "v1", nil),
		Receiver: rx1, ExpectedIssuer: "ada-eventum", SlotCeiling: 50,
		Faults: &ada.ObligationFaults{AfterSendBeforeSettle: func(string, ada.DeliveryReceipt) error { return crashSettle }},
	})
	stop1 := a02RunHost(t, ch1)
	inFly := a02CommitmentIntake("cmt-fly", 12, 100, 50, kernel.SourceValid, true, false)
	kFly, _, _, _ := ch1.BuildCommitmentRequest("op", "fly", inFly)
	_, _, _ = ch1.Submit("op", "fly", inFly)
	a02Wait(t, "fly slot", func() bool { return len(ds1.Slots()) == 1 })
	opFly := ds1.Slots()[0].OperationID
	gate := adaptertest.FinalizedGate(t)
	if _, err := rx1.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch1, Gate: gate, Proof: mater.NewPurposeProof(scope, ada.PurposeFollowup, ds1.Slots()[0].InputDigest),
		Duty: adaeventum.DutyCommitted, OperationID: opFly, RequestKey: kFly,
		Envelope: a02Env(ns, principal, sw.SwarmID, opFly, projFly.Slot.SlotID, "fly"), Authority: auth1,
	}); !errors.Is(err, crashSettle) {
		t.Fatalf("fly dispatch err=%v, want crashSettle", err)
	}
	// Mark in-flight slot held (reservation kept intact) and submit a second slot held back by veto.
	if _, err := ds1.HoldSlot(opFly, false, effect.Hold); err != nil {
		t.Fatal(err)
	}
	inHeld := a02CommitmentIntake("cmt-held", 12, 100, 50, kernel.SourceValid, true, false)
	kHeld, _, _, _ := ch1.BuildCommitmentRequest("op", "held", inHeld)
	_, _, _ = ch1.Submit("op", "held", inHeld)
	a02Wait(t, "held slot", func() bool { return len(ds1.Slots()) == 2 })
	slHeld := ds1.Slots()[1]
	dH, err := rx1.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch1, Gate: gate, Proof: mater.NewPurposeProof(scope, ada.PurposeFollowup, slHeld.InputDigest),
		Duty: adaeventum.DutyCommitted, OperationID: slHeld.OperationID, RequestKey: kHeld,
		Envelope: a02Env(ns, principal, sw.SwarmID, slHeld.OperationID, projHeld.Slot.SlotID, "held"), Authority: auth1,
	})
	if err != nil || dH.Outcome != adaeventum.VetoHold || dH.Dispatched {
		t.Fatalf("held veto = (%+v, %v)", dH, err)
	}

	// 1. Restart Ada DurableStore ALONE (ev1 and rh1 remain open).
	stop1()
	ds2, err := ada.OpenDurableStore(dsDir, scope, 100)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := ds2.SlotByID(opFly); got.Status != ada.SlotHeld || got.HoldReleased {
		t.Fatalf("after Ada restart: fly = %+v, want held unreleased", got)
	}

	// 2. Restart Eventum SQLiteStore ALONE (ds2 and rh1 remain open).
	if err := ev1.Close(); err != nil {
		t.Fatal(err)
	}
	ev2, err := reviewwatch.OpenSQLite(ctx, evPath, reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ev2.Close() }()
	rx2, auth2 := newRx(ev2)

	// 3. Restart Nectere ReviewHost + HTTP server ALONE (ds2 and ev2 remain open).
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

	// Verify opFly settles via lookup + ApplyLateReceipt under original ID with 0 duplicate repair.
	ch2, err := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds2, Manifest: ada.DefaultCommitmentManifest(scope, "v1", nil),
		Receiver: rx2, ExpectedIssuer: "ada-eventum", SlotCeiling: 50,
	})
	if err != nil {
		t.Fatal(err)
	}
	lk, rcpt, err := rx2.Lookup(ctx, opFly)
	if err != nil || lk != effect.Applied || rcpt.OperationID != opFly {
		t.Fatalf("Lookup(opFly) after independent restarts = (%q, %+v, %v)", lk, rcpt, err)
	}
	if _, _, err := ch2.ApplyLateReceipt(opFly, rcpt, rx2.Issuer(), true); err != nil {
		t.Fatalf("ApplyLateReceipt(opFly): %v", err)
	}
	// Clear held veto and verify slHeld now dispatches cleanly.
	denyHeld.Store(false)
	dNow, err := rx2.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch2, Gate: gate, Proof: mater.NewPurposeProof(scope, ada.PurposeFollowup, slHeld.InputDigest),
		Duty: adaeventum.DutyCommitted, OperationID: slHeld.OperationID, RequestKey: kHeld,
		Envelope: a02Env(ns, principal, sw.SwarmID, slHeld.OperationID, projHeld.Slot.SlotID, "held"), Authority: auth2,
	})
	if err != nil || !dNow.Dispatched || dNow.Outcome != adaeventum.VetoAllow {
		t.Fatalf("slHeld after restart + clear = (%+v, %v)", dNow, err)
	}
	if cp.RepairCalls() != 2 || ds2.Budget().Spent() != 24 || ds2.Budget().Held() != 0 {
		t.Fatalf("final repairs=%d spent=%d held=%d", cp.RepairCalls(), ds2.Budget().Spent(), ds2.Budget().Held())
	}

	// Run real reviewwatch.Reconciler on restarted store + restarted ReviewHost.
	rec, err := reviewwatch.NewReconciler(reviewwatch.Config{Store: ev2, Port: cp})
	if err != nil {
		t.Fatal(err)
	}
	rep, err := rec.ReconcileScope(ctx, evnectere.ReviewScope{Namespace: ns, SwarmID: sw.SwarmID, CallerPrincipal: principal})
	if err != nil || len(rep.Obligations) < 2 {
		t.Fatalf("ReconcileScope after restart = (%+v, %v)", rep, err)
	}
}

func TestA02ChangeAfterEligibilityBeforeDispatchAndOwnershipFence(t *testing.T) {
	ctx := t.Context()
	const (
		ns        = "tenant-chg"
		principal = "ada-ev-chg"
		bearer    = "ev-chg-token"
	)
	lp := adaptertest.StartLoopbackPort(t, principal, bearer)
	cp := adaptertest.NewCountingReviewPort(lp.Client)
	proj := lp.CreateRepairableSlot(t, "ev-chg-task", "deliv-chg", "loss_chg")
	evStore, _ := reviewwatch.OpenSQLite(ctx, filepath.Join(t.TempDir(), "ev.db"), reviewwatch.SQLiteOptions{})
	defer func() { _ = evStore.Close() }()

	payload := a02PayloadFromProj(ns, lp.SwarmID, proj, "chg")
	resolve := func(_ context.Context, _ ada.OutboxSlot) (adaeventum.RepairPayload, bool, error) {
		return payload, true, nil
	}
	auth := adaeventum.NewPortAuthority(adaeventum.PortAuthorityConfig{Store: evStore, Port: cp, RequireRepairCap: true})
	rx, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store: evStore, Port: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 15, ResolveTarget: resolve, Authority: auth,
	})
	gate := adaptertest.FinalizedGate(t)

	// (a1) Ada UpdateProfile revokes permission after Commit before dispatch -> blocked, 0 dispatch, budget conserved.
	sc1 := mater.Scope{Tenant: ns, Application: "ev-chg-rev", Subject: lp.SwarmID, Kind: mater.Obligation}
	ds1, _ := ada.OpenDurableStore(filepath.Join(t.TempDir(), "ds1"), sc1, 100)
	ch1, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds1, Manifest: ada.DefaultCommitmentManifest(sc1, "v1", nil), Receiver: rx, ExpectedIssuer: "ada-eventum", SlotCeiling: 50,
	})
	stop1 := a02RunHost(t, ch1)
	in := a02CommitmentIntake("cmt-chg", 15, 100, 50, kernel.SourceValid, true, false)
	k1, _, _, _ := ch1.BuildCommitmentRequest("op", "r1", in)
	_, _, _ = ch1.Submit("op", "r1", in)
	a02Wait(t, "chg slot1", func() bool { return len(ds1.Slots()) == 1 })
	sl1 := ds1.Slots()[0]
	if err := ch1.UpdateProfile(ada.DefaultCommitmentManifest(sc1, "v2", []string{"plan"})); err != nil {
		t.Fatal(err)
	}
	dRev, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch1, Gate: gate, Proof: mater.NewPurposeProof(sc1, ada.PurposeFollowup, sl1.InputDigest),
		Duty: adaeventum.DutyCommitted, OperationID: sl1.OperationID, RequestKey: k1,
		Envelope: a02Env(ns, principal, lp.SwarmID, sl1.OperationID, proj.Slot.SlotID, "rev"), Authority: auth,
	})
	if err != nil || dRev.Outcome != adaeventum.VetoRefuse || dRev.Dispatched || cp.RepairCalls() != 0 || ds1.Budget().Available() != 100 {
		t.Fatalf("post-commit revoke = (%+v, %v) repairs=%d avail=%d", dRev, err, cp.RepairCalls(), ds1.Budget().Available())
	}
	stop1()

	// (a2) Reopen with lowered SlotCeiling after Commit before dispatch -> blocked, 0 dispatch, budget conserved.
	sc2 := mater.Scope{Tenant: ns, Application: "ev-chg-ceil", Subject: lp.SwarmID, Kind: mater.Obligation}
	ds2Dir := filepath.Join(t.TempDir(), "ds2")
	ds2, _ := ada.OpenDurableStore(ds2Dir, sc2, 100)
	ch2a, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds2, Manifest: ada.DefaultCommitmentManifest(sc2, "v1", nil), Receiver: rx, ExpectedIssuer: "ada-eventum", SlotCeiling: 50,
	})
	stop2a := a02RunHost(t, ch2a)
	_, _, _ = ch2a.Submit("op", "r2", in)
	a02Wait(t, "chg slot2", func() bool { return len(ds2.Slots()) == 1 })
	sl2 := ds2.Slots()[0]
	stop2a()
	ds2b, _ := ada.OpenDurableStore(ds2Dir, sc2, 100)
	ch2b, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds2b, Manifest: ada.DefaultCommitmentManifest(sc2, "v1", nil), Receiver: rx, ExpectedIssuer: "ada-eventum", SlotCeiling: 10,
	})
	dCeil, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch2b, Gate: gate, Proof: mater.NewPurposeProof(sc2, ada.PurposeFollowup, sl2.InputDigest),
		Duty: adaeventum.DutyCommitted, OperationID: sl2.OperationID,
		Envelope: a02Env(ns, principal, lp.SwarmID, sl2.OperationID, proj.Slot.SlotID, "ceil"), Authority: auth,
	})
	if err != nil || dCeil.Outcome != adaeventum.VetoRefuse || dCeil.Dispatched || dCeil.AdaReason != "ada_cost_exceeds_slot_ceiling" || ds2b.Budget().Available() != 100 {
		t.Fatalf("lowered ceiling = (%+v, %v) avail=%d", dCeil, err, ds2b.Budget().Available())
	}

	// (b) Nectere runtime authority revokes after Ada eligibility -> blocked, 0 dispatch.
	badPort := lp.NewUnauthorizedClient(t, "revoked-bearer")
	badAuth := adaeventum.NewPortAuthority(adaeventum.PortAuthorityConfig{Store: evStore, Port: badPort, RequireRepairCap: true})
	ch2c, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: ds2b, Manifest: ada.DefaultCommitmentManifest(sc2, "v1", nil), Receiver: rx, ExpectedIssuer: "ada-eventum", SlotCeiling: 50,
	})
	dRTRev, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch2c, Gate: gate, Proof: mater.NewPurposeProof(sc2, ada.PurposeFollowup, sl2.InputDigest),
		Duty: adaeventum.DutyCommitted, OperationID: sl2.OperationID,
		Envelope: a02Env(ns, principal, lp.SwarmID, sl2.OperationID, proj.Slot.SlotID, "rt-rev"), Authority: badAuth,
	})
	if err != nil || dRTRev.Outcome != adaeventum.VetoRefuse || dRTRev.Dispatched || cp.RepairCalls() != 0 {
		t.Fatalf("runtime revoke = (%+v, %v) repairs=%d", dRTRev, err, cp.RepairCalls())
	}

	// (c) Ownership fencing: no unilateral transfer on Ada or Eventum side, stale fence rejected.
	owner1, err := ds2b.BeginOwnership(sc2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ds2b.BeginOwnership(sc2); !errors.Is(err, ada.ErrOwnerBusy) {
		t.Fatalf("second BeginOwnership err = %v, want ErrOwnerBusy", err)
	}
	if err := ds2b.EndOwnership(mater.Owner{Scope: sc2, Epoch: owner1.Epoch + 1}); !errors.Is(err, ada.ErrOwnerMismatch) {
		t.Fatalf("wrong owner EndOwnership err = %v, want ErrOwnerMismatch", err)
	}
	staleFence := ds2b.Fence()
	if err := ds2b.EndOwnership(owner1); err != nil {
		t.Fatal(err)
	}
	owner2, err := ds2b.BeginOwnership(sc2)
	if err != nil || owner2.Epoch <= owner1.Epoch {
		t.Fatalf("owner2 = (%+v, %v), want epoch > %d", owner2, err, owner1.Epoch)
	}
	if _, err := ds2b.MarkSlotSending(sl2.OperationID, staleFence); err == nil {
		t.Fatal("MarkSlotSending with stale epoch fence succeeded, want error")
	}
	if err := ds2b.EndOwnership(owner2); err != nil {
		t.Fatal(err)
	}

	// Mismatched ExpectedOwnerIssuer fenced.
	if _, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch2c, Duty: adaeventum.DutyAdmission, Intake: &in, RepairTarget: &payload,
		Envelope: a02Env(ns, principal, lp.SwarmID, "op-x", proj.Slot.SlotID, "own"), ExpectedOwnerIssuer: "other-owner",
	}); !errors.Is(err, adaeventum.ErrAuthorityOwnershipFenced) {
		t.Fatalf("issuer fence err = %v, want ErrAuthorityOwnershipFenced", err)
	}

	// Pending repair intent in Eventum locks slot against a second operation ID (even after simulated timeout/crash).
	crashAfter := errors.New("simulated timeout after sent")
	rxCrash, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store: evStore, Port: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 15, ResolveTarget: resolve, Authority: auth,
		Faults: &adaeventum.Faults{AfterSentBeforeResolve: func(context.Context, string) error { return crashAfter }},
	})
	rawPayload, _ := json.Marshal(payload)
	if _, err := rxCrash.Send(ctx, ada.OutboxSlot{OperationID: "op-owner-1", Payload: string(rawPayload), Purpose: ada.PurposeFollowup, MaxCost: 15}); !errors.Is(err, crashAfter) {
		t.Fatalf("op-owner-1 err = %v, want crashAfter", err)
	}
	if _, err := rx.Send(ctx, ada.OutboxSlot{OperationID: "op-stealer-2", Payload: string(rawPayload), Purpose: ada.PurposeFollowup, MaxCost: 15}); !errors.Is(err, adaeventum.ErrRuntimeAuthorityDenied) {
		t.Fatalf("op-stealer-2 err = %v, want ErrRuntimeAuthorityDenied", err)
	}
	if why := rx.BlockedReason("op-stealer-2"); why != "eventum_duty_locked_by_pending_op" {
		t.Fatalf("op-stealer-2 reason = %q, want eventum_duty_locked_by_pending_op", why)
	}
	if dBlank, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch2c, Duty: adaeventum.DutyAdmission, Intake: &in, RepairTarget: &payload,
		Envelope: a02Env(ns, principal, lp.SwarmID, "", proj.Slot.SlotID, "blank-op"), Authority: auth,
	}); err != nil || dBlank.Outcome != adaeventum.VetoRefuse || dBlank.RuntimeReason != "eventum_duty_locked_by_pending_op" {
		t.Fatalf("blank-op admission fence = (%+v, %v), want refuse/eventum_duty_locked_by_pending_op", dBlank, err)
	}
	// Prior verified result still settles under op-owner-1 and preserves EffectKey.
	if lk, rcpt, err := rx.Lookup(ctx, "op-owner-1"); err != nil || lk != effect.Applied || rcpt.OperationID != "op-owner-1" {
		t.Fatalf("Lookup(op-owner-1) = (%q, %+v, %v)", lk, rcpt, err)
	}
	if cp.RepairCalls() != 1 {
		t.Fatalf("expected exactly 1 repair call, got %d", cp.RepairCalls())
	}

	// (d) Runtime staleness after Ada eligibility -> Hold (0 dispatch, staleness recorded),
	// and DutyInFlight on a SlotSending slot keeps its budget reservation durably held.
	staleSnap, err := cp.SnapshotReviews(ctx, evnectere.ReviewScope{Namespace: ns, SwarmID: lp.SwarmID, CallerPrincipal: principal})
	if err != nil {
		t.Fatal(err)
	}
	staleClk := adaptertest.NewFixedClock(staleSnap.CapturedAt.UTC().Add(5 * time.Second))
	staleAuth := adaeventum.NewPortAuthority(adaeventum.PortAuthorityConfig{
		Store: evStore, Port: &a02PinnedPort{ReviewPort: cp, capturedAt: staleSnap.CapturedAt.UTC()},
		Clock: staleClk, MaxAge: 5 * time.Second, RequireRepairCap: true,
	})
	dStale, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch2c, Gate: gate, Proof: mater.NewPurposeProof(sc2, ada.PurposeFollowup, sl2.InputDigest),
		Duty: adaeventum.DutyCommitted, OperationID: sl2.OperationID, Now: staleClk.Now(),
		Envelope: a02Env(ns, principal, lp.SwarmID, sl2.OperationID, proj.Slot.SlotID, "rt-stale"), Authority: staleAuth,
	})
	if err != nil || dStale.Outcome != adaeventum.VetoHold || dStale.Dispatched || !strings.Contains(dStale.RuntimeReason, "stale") {
		t.Fatalf("runtime stale = (%+v, %v)", dStale, err)
	}
	if _, err := ds2b.MarkSlotSending(sl2.OperationID, ds2b.Fence()); err != nil {
		t.Fatal(err)
	}
	// Blank/unknown duty on an in-flight sending slot must reject before evaluation and leave hold/status unchanged.
	var flyProbes atomic.Int64
	for _, badDuty := range []adaeventum.DutyType{"", "bogus"} {
		if _, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
			Host: ch2c, Gate: gate, Proof: mater.NewPurposeProof(sc2, ada.PurposeFollowup, sl2.InputDigest),
			Duty: badDuty, OperationID: sl2.OperationID, Now: staleClk.Now(),
			Envelope: a02Env(ns, principal, lp.SwarmID, sl2.OperationID, proj.Slot.SlotID, "bad-fly"),
			Authority: adaeventum.RuntimeAuthorityFunc(func(context.Context, adaeventum.AuthorityRequest) adaeventum.SideAssessment {
				flyProbes.Add(1)
				return adaeventum.SideAssessment{Verdict: adaeventum.VerdictMissing}
			}),
		}); !errors.Is(err, adaeventum.ErrInvalidDutyType) {
			t.Fatalf("bad duty %q on sending slot err = %v, want ErrInvalidDutyType", badDuty, err)
		}
		if cur, _ := ds2b.SlotByID(sl2.OperationID); cur.Status != ada.SlotSending || cur.HoldReleased || ds2b.Budget().Held() != 15 || flyProbes.Load() != 0 {
			t.Fatalf("bad duty %q mutated sending slot/hold: slot=%+v held=%d probes=%d", badDuty, cur, ds2b.Budget().Held(), flyProbes.Load())
		}
	}
	dFlyHold, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch2c, Gate: gate, Proof: mater.NewPurposeProof(sc2, ada.PurposeFollowup, sl2.InputDigest),
		Duty: adaeventum.DutyInFlight, OperationID: sl2.OperationID, Now: staleClk.Now(),
		Envelope: a02Env(ns, principal, lp.SwarmID, sl2.OperationID, proj.Slot.SlotID, "rt-fly-hold"), Authority: staleAuth,
	})
	if err != nil || dFlyHold.Outcome != adaeventum.VetoHold || !dFlyHold.KeepReservation {
		t.Fatalf("in-flight hold = (%+v, %v)", dFlyHold, err)
	}
	if cur, _ := ds2b.SlotByID(sl2.OperationID); cur.Status != ada.SlotHeld || cur.HoldReleased || ds2b.Budget().Held() != 15 {
		t.Fatalf("in-flight slot = %+v held=%d, want SlotHeld unreleased held=15", cur, ds2b.Budget().Held())
	}
	// Stale expected epoch on ReviewHost after op-owner-1 advanced epoch -> refused pre-dispatch with 0 mutations.
	if dEpoch, err := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: ch2c, Duty: adaeventum.DutyAdmission, Intake: &in, RepairTarget: &payload,
		Envelope: a02Env(ns, principal, lp.SwarmID, "op-stale-epoch", proj.Slot.SlotID, "epoch"), Authority: auth,
	}); err != nil || dEpoch.Outcome != adaeventum.VetoRefuse || !strings.Contains(dEpoch.RuntimeReason, "epoch_mismatch") || cp.RepairCalls() != 1 {
		t.Fatalf("epoch mismatch = (%+v, %v) repairs=%d", dEpoch, err, cp.RepairCalls())
	}
}

type a02NestedMetaAuth struct {
	Metadata any
	side     adaeventum.SideAssessment
	calls    *atomic.Int64
}

func (a a02NestedMetaAuth) CheckAuthority(context.Context, adaeventum.AuthorityRequest) adaeventum.SideAssessment {
	a.calls.Add(1)
	return a.side
}

func TestA02SendTimeAuthorityPropagationAndTargetBinding(t *testing.T) {
	ctx := t.Context()
	const (
		ns        = "tenant-bind"
		principal = "ada-ev-bind"
		bearer    = "ev-bind-token"
	)
	lp := adaptertest.StartLoopbackPort(t, principal, bearer)
	projA := lp.CreateRepairableSlot(t, "ev-bind-a", "deliv-a", "loss_a")
	projB := lp.CreateRepairableSlot(t, "ev-bind-b", "deliv-b", "loss_b")
	cp := adaptertest.NewCountingReviewPort(lp.Client)
	evStore, err := reviewwatch.OpenSQLite(ctx, filepath.Join(t.TempDir(), "ev-bind.db"), reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = evStore.Close() })
	targetA := a02PayloadFromProj(ns, lp.SwarmID, projA, "a")
	targetB := a02PayloadFromProj(ns, lp.SwarmID, projB, "b")
	gate := adaptertest.FinalizedGate(t)

	planOne := func(t *testing.T, label, cmtID string, ceiling int64, rx ada.Receiver, afterMark func(string) error) (*ada.DurableStore, *ada.CommitmentHost, *ada.CommitmentTelemetryRecorder, mater.Scope, mater.RequestKey, ada.OutboxSlot) {
		t.Helper()
		sc := mater.Scope{Tenant: ns, Application: "ev-bind-" + label, Subject: lp.SwarmID, Kind: mater.Obligation}
		ds, derr := ada.OpenDurableStore(filepath.Join(t.TempDir(), "ds-"+label), sc, 100)
		if derr != nil {
			t.Fatal(derr)
		}
		tel, terr := ada.NewCommitmentTelemetryRecorder("local integration", "ev-bind-"+label, ada.LegacyDecisionClassifierID, "ada.commitment.fari")
		if terr != nil {
			t.Fatal(terr)
		}
		var faults *ada.ObligationFaults
		if afterMark != nil {
			faults = &ada.ObligationFaults{AfterMarkSending: afterMark}
		}
		ch, herr := ada.NewCommitmentHost(ada.CommitmentConfig{
			Store: ds, Manifest: ada.DefaultCommitmentManifest(sc, "v1", nil),
			Receiver: rx, ExpectedIssuer: "ada-eventum", SlotCeiling: ceiling, Telemetry: tel, Faults: faults,
		})
		if herr != nil {
			t.Fatal(herr)
		}
		stop := a02RunHost(t, ch)
		t.Cleanup(stop)
		in := a02CommitmentIntake(cmtID, 15, 100, ceiling, kernel.SourceValid, true, false)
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

	resolveB := func(_ context.Context, sl ada.OutboxSlot) (adaeventum.RepairPayload, bool, error) {
		fr, ferr := adaeventum.DecodeFollowupRequest(sl)
		if ferr != nil {
			return adaeventum.RepairPayload{}, false, ferr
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
			reqAuth := adaeventum.RuntimeAuthorityFunc(func(context.Context, adaeventum.AuthorityRequest) adaeventum.SideAssessment {
				checks.Add(1)
				if !toggled.Load() {
					return adaeventum.SideAssessment{Verdict: adaeventum.VerdictAllow, Reason: "ok"}
				}
				if mode == "refuse" {
					return adaeventum.SideAssessment{Verdict: adaeventum.VerdictRefuse, Reason: "req_only_revoked"}
				}
				return adaeventum.SideAssessment{Verdict: adaeventum.VerdictStale, Reason: "req_only_stale"}
			})
			rx, rerr := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
				Store: evStore, Port: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
				CallerPrincipal: principal, DefaultCost: 15, ResolveTarget: resolveB, Authority: nil,
			})
			if rerr != nil {
				t.Fatal(rerr)
			}
			ds, ch, tel, sc, k, sl := planOne(t, "ro-"+mode, "cmt-b", 50, rx, func(string) error { toggled.Store(true); return nil })
			before := cp.RepairCalls()
			dec, derr := rx.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
				Host: ch, Gate: gate, Proof: mater.NewPurposeProof(sc, ada.PurposeFollowup, sl.InputDigest),
				Duty: adaeventum.DutyCommitted, OperationID: sl.OperationID, RequestKey: k,
				Envelope: a02Env(ns, principal, lp.SwarmID, sl.OperationID, projB.Slot.SlotID, "ro"), Authority: reqAuth,
			})
			if derr != nil || dec.Dispatched || checks.Load() != 2 || cp.RepairCalls() != before || rx.Executions(sl.OperationID) != 0 {
				t.Fatalf("req_only_%s: dec=%+v err=%v checks=%d repairs=%d execs=%d", mode, dec, derr, checks.Load(), cp.RepairCalls()-before, rx.Executions(sl.OperationID))
			}
			if _, found, _ := evStore.GetRepairIntent(ctx, sl.OperationID); found {
				t.Fatalf("req_only_%s wrote RepairIntent", mode)
			}
			if s := tel.Report().Sends; s == nil || *s != 0 {
				t.Fatalf("req_only_%s telemetry.sends=%v, want 0", mode, s)
			}
			cur, _ := ch.LookupSlot(sl.OperationID)
			if mode == "refuse" && (!cur.HoldReleased || ds.Budget().Held() != 0 || cur.Status != ada.SlotHeld) {
				t.Fatalf("req_only_refuse slot=%+v held=%d", cur, ds.Budget().Held())
			}
			if mode == "stale" && (cur.HoldReleased || ds.Budget().Held() != 15 || cur.Status != ada.SlotHeld) {
				t.Fatalf("req_only_stale slot=%+v held=%d", cur, ds.Budget().Held())
			}
		})
	}

	// (b) Receiver vs per-request intersection: req.Authority cannot weaken denying r.authority,
	// and allowing r.authority cannot bypass stricter req.Authority withdrawing in AfterMarkSending.
	denyAuth := adaeventum.RuntimeAuthorityFunc(func(context.Context, adaeventum.AuthorityRequest) adaeventum.SideAssessment {
		return adaeventum.SideAssessment{Verdict: adaeventum.VerdictRefuse, Reason: "rx_denied"}
	})
	allowAuth := adaeventum.RuntimeAuthorityFunc(func(context.Context, adaeventum.AuthorityRequest) adaeventum.SideAssessment {
		return adaeventum.SideAssessment{Verdict: adaeventum.VerdictAllow, Reason: "ok"}
	})
	rxDeny, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store: evStore, Port: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 15, ResolveTarget: resolveB, Authority: denyAuth,
	})
	_, chD, _, scD, kD, slD := planOne(t, "rxdeny", "cmt-b", 50, rxDeny, nil)
	if d, derr := rxDeny.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: chD, Gate: gate, Proof: mater.NewPurposeProof(scD, ada.PurposeFollowup, slD.InputDigest),
		Duty: adaeventum.DutyCommitted, OperationID: slD.OperationID, RequestKey: kD,
		Envelope: a02Env(ns, principal, lp.SwarmID, slD.OperationID, projB.Slot.SlotID, "rxd"), Authority: allowAuth,
	}); derr != nil || d.Dispatched || d.Outcome != adaeventum.VetoRefuse || cp.RepairCalls() != 0 {
		t.Fatalf("req.Authority bypassed denying r.authority: dec=%+v err=%v repairs=%d", d, derr, cp.RepairCalls())
	}

	var strictToggled atomic.Bool
	strictReq := adaeventum.RuntimeAuthorityFunc(func(context.Context, adaeventum.AuthorityRequest) adaeventum.SideAssessment {
		if strictToggled.Load() {
			return adaeventum.SideAssessment{Verdict: adaeventum.VerdictRefuse, Reason: "strict_revoked"}
		}
		return adaeventum.SideAssessment{Verdict: adaeventum.VerdictAllow, Reason: "ok"}
	})
	rxAllow, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store: evStore, Port: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 15, ResolveTarget: resolveB, Authority: allowAuth,
	})
	dsS, chS, _, scS, kS, slS := planOne(t, "strict", "cmt-b", 50, rxAllow, func(string) error { strictToggled.Store(true); return nil })
	if d, derr := rxAllow.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: chS, Gate: gate, Proof: mater.NewPurposeProof(scS, ada.PurposeFollowup, slS.InputDigest),
		Duty: adaeventum.DutyCommitted, OperationID: slS.OperationID, RequestKey: kS,
		Envelope: a02Env(ns, principal, lp.SwarmID, slS.OperationID, projB.Slot.SlotID, "st"), Authority: strictReq,
	}); derr != nil || d.Dispatched || d.Outcome != adaeventum.VetoRefuse || cp.RepairCalls() != 0 || dsS.Budget().Held() != 0 {
		t.Fatalf("allowing r.authority bypassed stricter req.Authority: dec=%+v err=%v repairs=%d held=%d", d, derr, cp.RepairCalls(), dsS.Budget().Held())
	}

	// (c) Target mismatch: RepairTarget A vs planned slot B (same namespace, r.authority == nil, allow A only).
	var probes atomic.Int64
	allowOnlyA := adaeventum.RuntimeAuthorityFunc(func(_ context.Context, req adaeventum.AuthorityRequest) adaeventum.SideAssessment {
		probes.Add(1)
		if req.Repair.Subject.TaskName == projA.Subject.TaskName && req.Repair.Slot.SlotID == projA.Slot.SlotID {
			return adaeventum.SideAssessment{Verdict: adaeventum.VerdictAllow, Reason: "allow_a"}
		}
		return adaeventum.SideAssessment{Verdict: adaeventum.VerdictRefuse, Reason: "deny_b"}
	})
	rxNil, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store: evStore, Port: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 15, ResolveTarget: resolveB, Authority: nil,
	})
	dsM, chM, _, scM, kM, slM := planOne(t, "mismatch", "cmt-b", 50, rxNil, nil)
	for _, envSlot := range []string{projA.Slot.SlotID, projB.Slot.SlotID, ""} {
		if d, derr := rxNil.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
			Host: chM, Gate: gate, Proof: mater.NewPurposeProof(scM, ada.PurposeFollowup, slM.InputDigest),
			Duty: adaeventum.DutyCommitted, OperationID: slM.OperationID, RequestKey: kM,
			RepairTarget: &targetA, Envelope: a02Env(ns, principal, lp.SwarmID, slM.OperationID, envSlot, "mm"),
			Authority: allowOnlyA,
		}); !errors.Is(derr, adaeventum.ErrTargetMismatch) || !errors.Is(derr, adaeventum.ErrInvalidAuthorityEnvelope) || d.Dispatched || d.Allowed {
			t.Fatalf("mismatch (envSlot=%q) = (%+v, %v), want ErrTargetMismatch", envSlot, d, derr)
		}
	}
	// Mismatched Envelope.SlotID and Envelope.OperationID also rejected before probing.
	if _, derr := rxNil.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: chM, Gate: gate, Proof: mater.NewPurposeProof(scM, ada.PurposeFollowup, slM.InputDigest),
		Duty: adaeventum.DutyCommitted, OperationID: slM.OperationID, RequestKey: kM,
		Envelope: a02Env(ns, principal, lp.SwarmID, slM.OperationID, "other-slot-id", "badslot"), Authority: allowOnlyA,
	}); !errors.Is(derr, adaeventum.ErrTargetMismatch) {
		t.Fatalf("mismatched Envelope.SlotID err=%v, want ErrTargetMismatch", derr)
	}
	if _, derr := rxNil.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: chM, Gate: gate, Proof: mater.NewPurposeProof(scM, ada.PurposeFollowup, slM.InputDigest),
		Duty: adaeventum.DutyCommitted, OperationID: slM.OperationID, RequestKey: kM,
		Envelope: a02Env(ns, principal, lp.SwarmID, "other-op", projB.Slot.SlotID, "badop"), Authority: allowOnlyA,
	}); !errors.Is(derr, adaeventum.ErrInvalidAuthorityEnvelope) {
		t.Fatalf("mismatched Envelope.OperationID err=%v, want ErrInvalidAuthorityEnvelope", derr)
	}
	if probes.Load() != 0 || cp.RepairCalls() != 0 || rxNil.Executions(slM.OperationID) != 0 {
		t.Fatalf("mismatch triggered effects: probes=%d repairs=%d execs=%d", probes.Load(), cp.RepairCalls(), rxNil.Executions(slM.OperationID))
	}
	if _, found, _ := evStore.GetRepairIntent(ctx, slM.OperationID); found {
		t.Fatal("mismatch wrote RepairIntent")
	}
	if cur, _ := dsM.SlotByID(slM.OperationID); cur.Status != ada.SlotPlanned || dsM.Budget().Held() != 0 || dsM.Budget().Spent() != 0 {
		t.Fatalf("mismatch mutated slot/budget: slot=%+v held=%d spent=%d", cur, dsM.Budget().Held(), dsM.Budget().Spent())
	}

	// Matching RepairTarget B reaches allowOnlyA cleanly (refused with 0 repairs, not ErrTargetMismatch).
	if d, derr := rxNil.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: chM, Gate: gate, Proof: mater.NewPurposeProof(scM, ada.PurposeFollowup, slM.InputDigest),
		Duty: adaeventum.DutyCommitted, OperationID: slM.OperationID, RequestKey: kM,
		RepairTarget: &targetB, Envelope: a02Env(ns, principal, lp.SwarmID, slM.OperationID, projB.Slot.SlotID, "okb"),
		Authority: allowOnlyA,
	}); derr != nil || d.Outcome != adaeventum.VetoRefuse || d.RuntimeReason != "deny_b" || cp.RepairCalls() != 0 {
		t.Fatalf("matching RepairTarget B = (%+v, %v), want refuse/deny_b", d, derr)
	}

	// (d) Send-time ResolveTarget drift (A -> B inside AfterMarkSending) with r.authority == nil.
	var drift atomic.Bool
	rxDrift, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store: evStore, Port: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID, CallerPrincipal: principal, DefaultCost: 15,
		ResolveTarget: func(context.Context, ada.OutboxSlot) (adaeventum.RepairPayload, bool, error) {
			if drift.Load() {
				return targetB, true, nil
			}
			return targetA, true, nil
		},
	})
	dsDr, chDr, _, scDr, kDr, slDr := planOne(t, "drift", "cmt-a", 50, rxDrift, func(string) error { drift.Store(true); return nil })
	if d, derr := rxDrift.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: chDr, Gate: gate, Proof: mater.NewPurposeProof(scDr, ada.PurposeFollowup, slDr.InputDigest),
		Duty: adaeventum.DutyCommitted, OperationID: slDr.OperationID, RequestKey: kDr,
		Envelope: a02Env(ns, principal, lp.SwarmID, slDr.OperationID, projA.Slot.SlotID, "dr"), Authority: allowOnlyA,
	}); !errors.Is(derr, adaeventum.ErrTargetMismatch) || d.Dispatched || cp.RepairCalls() != 0 {
		t.Fatalf("send-time drift = (%+v, %v) repairs=%d, want ErrTargetMismatch", d, derr, cp.RepairCalls())
	}
	if _, found, _ := evStore.GetRepairIntent(ctx, slDr.OperationID); found {
		t.Fatal("send-time drift wrote RepairIntent")
	}
	if cur, _ := dsDr.SlotByID(slDr.OperationID); !cur.HoldReleased || dsDr.Budget().Held() != 0 {
		t.Fatalf("send-time drift leaked hold: slot=%+v held=%d", cur, dsDr.Budget().Held())
	}

	// (e) AdaOverride=Allow cannot bypass lowered SlotCeiling on DutyCommitted.
	chLow, _ := ada.NewCommitmentHost(ada.CommitmentConfig{
		Store: dsM, Manifest: ada.DefaultCommitmentManifest(scM, "v1", nil), Receiver: rxAllow, ExpectedIssuer: "ada-eventum", SlotCeiling: 5,
	})
	overrideAllow := adaeventum.SideAssessment{Verdict: adaeventum.VerdictAllow, Reason: "forged"}
	if d, derr := rxAllow.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: chLow, Gate: gate, Proof: mater.NewPurposeProof(scM, ada.PurposeFollowup, slM.InputDigest),
		Duty: adaeventum.DutyCommitted, OperationID: slM.OperationID, RequestKey: kM,
		Envelope: a02Env(ns, principal, lp.SwarmID, slM.OperationID, projB.Slot.SlotID, "ov"), AdaOverride: &overrideAllow, Authority: allowAuth,
	}); derr != nil || d.Dispatched || d.Outcome != adaeventum.VetoRefuse || cp.RepairCalls() != 0 {
		t.Fatalf("AdaOverride bypassed live Ada ceiling refusal: dec=%+v err=%v", d, derr)
	}

	// (f) Value-receiver authorities holding uncomparable nested slices do not panic and both run.
	var metaRxCalls, metaReqCalls atomic.Int64
	rxMeta, _ := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store: evStore, Port: cp, Namespace: ns, DefaultSwarmID: lp.SwarmID, CallerPrincipal: principal, DefaultCost: 15, ResolveTarget: resolveB,
		Authority: a02NestedMetaAuth{Metadata: []string{"x"}, side: adaeventum.SideAssessment{Verdict: adaeventum.VerdictAllow, Reason: "rx_ok"}, calls: &metaRxCalls},
	})
	_, chMeta, _, scMeta, kMeta, slMeta := planOne(t, "meta", "cmt-b", 50, rxMeta, nil)
	if d, derr := rxMeta.DispatchWithVeto(ctx, adaeventum.DispatchVetoRequest{
		Host: chMeta, Gate: gate, Proof: mater.NewPurposeProof(scMeta, ada.PurposeFollowup, slMeta.InputDigest),
		Duty: adaeventum.DutyCommitted, OperationID: slMeta.OperationID, RequestKey: kMeta,
		Envelope:  a02Env(ns, principal, lp.SwarmID, slMeta.OperationID, projB.Slot.SlotID, "meta"),
		Authority: a02NestedMetaAuth{Metadata: []string{"x"}, side: adaeventum.SideAssessment{Verdict: adaeventum.VerdictRefuse, Reason: "meta_deny"}, calls: &metaReqCalls},
	}); derr != nil || d.Dispatched || d.Outcome != adaeventum.VetoRefuse || d.RuntimeReason != "meta_deny" || metaRxCalls.Load() != 1 || metaReqCalls.Load() != 1 || cp.RepairCalls() != 0 {
		t.Fatalf("nested slice authorities = (%+v, %v) calls=%d/%d repairs=%d", d, derr, metaRxCalls.Load(), metaReqCalls.Load(), cp.RepairCalls())
	}
}

func TestA02SendTimeFreshnessAndClockAdvance(t *testing.T) {
	ctx := t.Context()
	const (
		ns        = "tenant-fresh"
		principal = "ada-ev-fresh"
		bearer    = "ev-fresh-token"
	)
	lp := adaptertest.StartLoopbackPort(t, principal, bearer)
	proj := lp.CreateRepairableSlot(t, "ev-fresh-task", "deliv-f", "loss_f")
	cp := adaptertest.NewCountingReviewPort(lp.Client)
	evStore, err := reviewwatch.OpenSQLite(ctx, filepath.Join(t.TempDir(), "ev-fresh.db"), reviewwatch.SQLiteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = evStore.Close() })
	target := a02PayloadFromProj(ns, lp.SwarmID, proj, "f")
	gate := adaptertest.FinalizedGate(t)
	resolve := func(context.Context, ada.OutboxSlot) (adaeventum.RepairPayload, bool, error) {
		return target, true, nil
	}

	type tcSpec struct {
		name            string
		passNow         bool
		adaTTL          time.Duration
		adaOverride     func(t0 time.Time) *adaeventum.SideAssessment
		advanceInMark   bool
		checkFn         func(clk *adaptertest.FixedClock, t0 time.Time, call int64) adaeventum.SideAssessment
		wantChecks      int64
		wantAdaVerdict  adaeventum.AuthorityVerdict
		wantAdaReason   string
		wantRTVerdict   adaeventum.AuthorityVerdict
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
			checkFn: func(clk *adaptertest.FixedClock, _ time.Time, call int64) adaeventum.SideAssessment {
				if call == 1 {
					clk.Advance(2 * time.Second)
				}
				return adaeventum.SideAssessment{Verdict: adaeventum.VerdictAllow, Reason: "ok"}
			},
			wantChecks: 1, wantAdaVerdict: adaeventum.VerdictStale, wantAdaReason: "ada_authority_expired_at_boundary",
			wantRTVerdict: adaeventum.VerdictAllow, wantSlotStatus: ada.SlotPlanned, wantHeld: 0,
		},
		{
			name:    "ada_expires_first_check_explicit_now",
			passNow: true,
			adaTTL:  time.Second,
			checkFn: func(clk *adaptertest.FixedClock, _ time.Time, call int64) adaeventum.SideAssessment {
				if call == 1 {
					clk.Advance(2 * time.Second)
				}
				return adaeventum.SideAssessment{Verdict: adaeventum.VerdictAllow, Reason: "ok"}
			},
			wantChecks: 1, wantAdaVerdict: adaeventum.VerdictStale, wantAdaReason: "ada_authority_expired_at_boundary",
			wantRTVerdict: adaeventum.VerdictAllow, wantSlotStatus: ada.SlotPlanned, wantHeld: 0,
		},
		{
			name:    "ada_expires_second_check",
			passNow: true,
			adaTTL:  time.Second,
			checkFn: func(clk *adaptertest.FixedClock, _ time.Time, call int64) adaeventum.SideAssessment {
				if call == 2 {
					clk.Advance(2 * time.Second)
				}
				return adaeventum.SideAssessment{Verdict: adaeventum.VerdictAllow, Reason: "ok"}
			},
			wantChecks: 2, wantAdaVerdict: adaeventum.VerdictStale, wantAdaReason: "ada_authority_expired_at_boundary",
			wantRTVerdict: adaeventum.VerdictAllow, wantSlotStatus: ada.SlotHeld, wantHeld: 15,
		},
		{
			name:   "ada_override_maxage_expires_after_mark_sending",
			adaTTL: 10 * time.Second,
			adaOverride: func(t0 time.Time) *adaeventum.SideAssessment {
				return &adaeventum.SideAssessment{Verdict: adaeventum.VerdictAllow, Reason: "ov", ObservedAt: t0, MaxAge: time.Second}
			},
			advanceInMark: true,
			checkFn: func(*adaptertest.FixedClock, time.Time, int64) adaeventum.SideAssessment {
				return adaeventum.SideAssessment{Verdict: adaeventum.VerdictAllow, Reason: "ok"}
			},
			wantChecks: 2, wantAdaVerdict: adaeventum.VerdictStale, wantAdaReason: "ada_authority_stale_at_boundary",
			wantRTVerdict: adaeventum.VerdictAllow, wantSlotStatus: ada.SlotHeld, wantHeld: 15,
		},
		{
			name:   "runtime_expires_first_check",
			adaTTL: 10 * time.Second,
			checkFn: func(clk *adaptertest.FixedClock, t0 time.Time, call int64) adaeventum.SideAssessment {
				if call == 1 {
					clk.Advance(2 * time.Second)
				}
				return adaeventum.SideAssessment{Verdict: adaeventum.VerdictAllow, Reason: "ok", ExpiresAt: t0.Add(time.Second)}
			},
			wantChecks: 1, wantAdaVerdict: adaeventum.VerdictAllow,
			wantRTVerdict: adaeventum.VerdictStale, wantRTReason: "runtime_authority_expired_at_boundary",
			wantSlotStatus: ada.SlotPlanned, wantHeld: 0, wantLastRTStale: true,
		},
		{
			name:   "runtime_expires_second_check",
			adaTTL: 10 * time.Second,
			checkFn: func(clk *adaptertest.FixedClock, t0 time.Time, call int64) adaeventum.SideAssessment {
				if call == 2 {
					clk.Advance(2 * time.Second)
				}
				return adaeventum.SideAssessment{Verdict: adaeventum.VerdictAllow, Reason: "ok", ExpiresAt: t0.Add(time.Second)}
			},
			wantChecks: 2, wantAdaVerdict: adaeventum.VerdictAllow,
			wantRTVerdict: adaeventum.VerdictStale, wantRTReason: "runtime_authority_expired_at_boundary",
			wantSlotStatus: ada.SlotHeld, wantHeld: 15, wantLastRTStale: true,
		},
		{
			name:   "runtime_maxage_expires_second_check",
			adaTTL: 10 * time.Second,
			checkFn: func(clk *adaptertest.FixedClock, t0 time.Time, call int64) adaeventum.SideAssessment {
				if call == 2 {
					clk.Advance(2 * time.Second)
				}
				return adaeventum.SideAssessment{Verdict: adaeventum.VerdictAllow, Reason: "ok", ObservedAt: t0, MaxAge: time.Second}
			},
			wantChecks: 2, wantAdaVerdict: adaeventum.VerdictAllow,
			wantRTVerdict: adaeventum.VerdictStale, wantRTReason: "runtime_authority_stale_at_boundary",
			wantSlotStatus: ada.SlotHeld, wantHeld: 15, wantLastRTStale: true,
		},
		{
			name:   "ada_stale_and_runtime_refuse_second_check_keeps_hold",
			adaTTL: time.Second,
			checkFn: func(clk *adaptertest.FixedClock, _ time.Time, call int64) adaeventum.SideAssessment {
				if call == 2 {
					clk.Advance(2 * time.Second)
					return adaeventum.SideAssessment{Verdict: adaeventum.VerdictRefuse, Reason: "late_deny"}
				}
				return adaeventum.SideAssessment{Verdict: adaeventum.VerdictAllow, Reason: "ok"}
			},
			wantChecks: 2, wantAdaVerdict: adaeventum.VerdictStale, wantAdaReason: "ada_authority_expired_at_boundary",
			wantRTVerdict: adaeventum.VerdictRefuse, wantRTReason: "late_deny",
			wantSlotStatus: ada.SlotHeld, wantHeld: 15,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
			clk := adaptertest.NewFixedClock(t0)
			var checks atomic.Int64
			auth := adaeventum.RuntimeAuthorityFunc(func(context.Context, adaeventum.AuthorityRequest) adaeventum.SideAssessment {
				return tc.checkFn(clk, t0, checks.Add(1))
			})
			rx, rerr := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
				Store: evStore, Port: cp, Clock: clk, Namespace: ns, DefaultSwarmID: lp.SwarmID,
				CallerPrincipal: principal, DefaultCost: 15, ResolveTarget: resolve, Authority: nil,
			})
			if rerr != nil {
				t.Fatal(rerr)
			}
			sc := mater.Scope{Tenant: ns, Application: "ev-f-" + tc.name, Subject: lp.SwarmID, Kind: mater.Obligation}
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
				Receiver: rx, ExpectedIssuer: "ada-eventum", SlotCeiling: 50, Telemetry: tel, Faults: faults,
			})
			if herr != nil {
				t.Fatal(herr)
			}
			stop := a02RunHost(t, ch)
			defer stop()
			in := a02CommitmentIntake("cmt-"+tc.name, 15, 100, 50, kernel.SourceValid, true, false)
			k, _, _, berr := ch.BuildCommitmentRequest("op", "req-"+tc.name, in)
			if berr != nil {
				t.Fatal(berr)
			}
			if _, _, serr := ch.Submit("op", "req-"+tc.name, in); serr != nil {
				t.Fatal(serr)
			}
			a02Wait(t, "slot", func() bool { return len(ds.Slots()) == 1 })
			sl := ds.Slots()[0]

			req := adaeventum.DispatchVetoRequest{
				Host: ch, Gate: gate, Proof: mater.NewPurposeProof(sc, ada.PurposeFollowup, sl.InputDigest),
				Duty: adaeventum.DutyCommitted, OperationID: sl.OperationID, RequestKey: k,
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
			if err != nil || dec.Allowed || dec.Dispatched || dec.Outcome != adaeventum.VetoHold || !dec.KeepReservation {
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
			if _, found, _ := evStore.GetRepairIntent(ctx, sl.OperationID); found {
				t.Fatal("stale dispatch wrote RepairIntent")
			}
			if s := tel.Report().Sends; s == nil || *s != 0 {
				t.Fatalf("telemetry.sends=%v, want 0", s)
			}
			cur, _ := ds.SlotByID(sl.OperationID)
			if cur.Status != tc.wantSlotStatus || cur.HoldReleased || ds.Budget().Held() != tc.wantHeld {
				t.Fatalf("slot=%+v held=%d, want status=%s released=false held=%d", cur, ds.Budget().Held(), tc.wantSlotStatus, tc.wantHeld)
			}
			if tc.wantLastRTStale {
				if last, ok := rx.LastAuthority(sl.OperationID); !ok || last.Verdict != adaeventum.VerdictStale || last.Reason != tc.wantRTReason {
					t.Fatalf("LastAuthority=(%+v,%v), want stale/%s", last, ok, tc.wantRTReason)
				}
			}
		})
	}

	// Direct Send (no DispatchWithVeto guard) also resamples clock after r.authority.CheckAuthority.
	t0 := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	clk := adaptertest.NewFixedClock(t0)
	rxDir, rerr := adaeventum.NewReceiver(adaeventum.ReceiverConfig{
		Store: evStore, Port: cp, Clock: clk, Namespace: ns, DefaultSwarmID: lp.SwarmID,
		CallerPrincipal: principal, DefaultCost: 15, ResolveTarget: resolve,
		Authority: adaeventum.RuntimeAuthorityFunc(func(context.Context, adaeventum.AuthorityRequest) adaeventum.SideAssessment {
			clk.Advance(2 * time.Second)
			return adaeventum.SideAssessment{Verdict: adaeventum.VerdictAllow, Reason: "ok", ExpiresAt: t0.Add(time.Second)}
		}),
	})
	if rerr != nil {
		t.Fatal(rerr)
	}
	if _, serr := rxDir.Send(ctx, ada.OutboxSlot{OperationID: "op-direct-stale", Purpose: "repair", MaxCost: 15}); !errors.Is(serr, adaeventum.ErrRuntimeAuthorityUnavailable) {
		t.Fatalf("direct Send err=%v, want ErrRuntimeAuthorityUnavailable", serr)
	}
	if cp.RepairCalls() != 0 {
		t.Fatalf("direct Send performed %d repairs", cp.RepairCalls())
	}
	if _, found, _ := evStore.GetRepairIntent(ctx, "op-direct-stale"); found {
		t.Fatal("direct Send wrote RepairIntent")
	}
}
